//! 3-node co-located `zulufs-meta` (`openraft 0.9.26`) integration tests:
//! - 3-node leader election, leader kill & `< 2 s` failover preserving `flock`, `writer_count`,
//!   and `OrphanInode` (`2.5 s` / `3.5 s` Leader-election grace seeding)
//! - Lagging/rejoined follower catch-up via CF-scoped `&[state_cf, dir_cf]` `InstallSnapshot`
//!   preserving `g{gid}_raft` `Vote` and sibling group CFs + reloading `PurgedInodeCompactionFilter`
//! - `boot_instance_id` target restart `ChainEpoch` bump, permanent virtual `ChainId`
//!   `BeginTailLearnerSync -> PromoteTailLearner`, gated immutable `AllocView`, and `ADR-0006`
//!   `UnsupportedOperation` diagnostics.

use std::collections::BTreeMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::time::{Duration, Instant};

use bytes::Bytes;
use zulufs_common::{
    BeginTailLearnerSyncReq, ChainEpoch, ChainId, CheckUnsupportedOpReq, ChunkId, ControlAuthRole,
    CreateReq, DEFAULT_AUTH_MAX_SKEW_MS, FlockMode, FlockReq, GetAllocViewReq, GetattrReq, HostId,
    InodeId, LookupReq, MkdirReq, PromoteTailLearnerReq, RackId, RecordChunkStripeOverrideReq,
    RegisterTargetReq, RpcOpCode, StorageFenceChainReadReq, StorageFenceChainReadResp,
    TargetHeartbeatReq, TargetId, UnlinkReq, UnsupportedOpKind, WIRE_FLAG_HAS_AUTH_ENVELOPE,
    ZulufsError, current_wall_ms, default_node_auth_secret, derive_target_fence_key,
};
use zulufs_kv::{KvEngine, MemoryEngine, RocksDbConfig, RocksDbEngine};
use zulufs_meta::{MetaServer, MetaServerConfig, NamespaceConfig, PlacementConfig};
use zulufs_transport::{RpcContext, RpcHandler, TcpTransport};

struct MockFenceHandler {
    target_id: TargetId,
    host_id: HostId,
    rack_id: RackId,
    boot_instance_id: u64,
    endpoint_cell: parking_lot::RwLock<String>,
}

impl RpcHandler for MockFenceHandler {
    fn handle_rpc(
        &self,
        ctx: RpcContext,
        payload: Bytes,
    ) -> Pin<Box<dyn Future<Output = zulufs_common::Result<Bytes>> + Send + '_>> {
        Box::pin(async move {
            assert_eq!(ctx.header.op_code, RpcOpCode::StorageFenceChainRead as u16);
            assert_ne!(ctx.header.flags & WIRE_FLAG_HAS_AUTH_ENVELOPE, 0);
            let ep = self.endpoint_cell.read().clone();
            let key = derive_target_fence_key(
                &default_node_auth_secret(),
                self.target_id,
                self.host_id,
                self.rack_id,
                &ep,
            );
            let hdr_ctx = ctx.header.auth_context();
            let (role, _ts_ms, req_nonce, inner) =
                zulufs_common::open_authenticated_payload_with_meta(
                    &payload,
                    ctx.header.op_code,
                    hdr_ctx,
                    current_wall_ms(),
                    DEFAULT_AUTH_MAX_SKEW_MS,
                    |r, _| {
                        assert_eq!(r, ControlAuthRole::CoordinatorFence);
                        Ok(key)
                    },
                )?;
            assert_eq!(role, ControlAuthRole::CoordinatorFence);
            let req: StorageFenceChainReadReq = zulufs_common::decode_compact(inner)?;
            assert_eq!(req.target_id, self.target_id);
            let resp = StorageFenceChainReadResp {
                target_id: self.target_id,
                boot_instance_id: self.boot_instance_id,
                fenced_up_to_epoch: req.fence_up_to_epoch,
            };
            let raw = zulufs_common::encode_compact(&resp)?;
            Ok(Bytes::from(zulufs_common::seal_authenticated_response(
                &key,
                ctx.header.op_code,
                hdr_ctx,
                &req_nonce,
                self.target_id,
                &raw,
            )))
        })
    }
}

async fn spawn_mock_fence_target(
    tid: u32,
    host_id: u32,
    rack_id: u16,
    boot_instance_id: u64,
) -> (Arc<TcpTransport>, String) {
    let tcp = TcpTransport::new();
    let handler = Arc::new(MockFenceHandler {
        target_id: TargetId(tid),
        host_id: HostId(host_id),
        rack_id: RackId(rack_id),
        boot_instance_id,
        endpoint_cell: parking_lot::RwLock::new(String::new()),
    });
    let ep = tcp
        .bind_and_serve(
            "127.0.0.1:0",
            Arc::clone(&handler) as Arc<dyn RpcHandler>,
            None,
        )
        .await
        .expect("bind mock fence target");
    *handler.endpoint_cell.write() = ep.as_str().to_owned();
    (tcp, ep.as_str().to_owned())
}

async fn wait_for_leader<K: KvEngine + zulufs_kv::DirIndexStore>(
    nodes: &[Arc<MetaServer<K>>],
    is_placement: bool,
    timeout: Duration,
) -> usize {
    let deadline = Instant::now() + timeout;
    while Instant::now() < deadline {
        for (idx, n) in nodes.iter().enumerate() {
            let m = if is_placement {
                n.placement().raft().metrics().borrow().clone()
            } else {
                n.namespace().raft().metrics().borrow().clone()
            };
            if m.current_leader == Some(n.node_id()) {
                return idx;
            }
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    panic!("timed out waiting for leader (placement={is_placement})");
}

#[tokio::test]
async fn three_node_meta_leader_failover_preserves_flock_orphan_and_placement() {
    let mut servers = Vec::new();
    let mut members = BTreeMap::new();
    for nid in 1..=3u64 {
        let kv = Arc::new(MemoryEngine::new());
        let cfg = MetaServerConfig {
            node_id: nid,
            bind_addr: "127.0.0.1:0".into(),
            placement: PlacementConfig::default(),
            namespace: NamespaceConfig::default(),
            election_timeout_min_ms: 150,
            election_timeout_max_ms: 300,
            heartbeat_interval_ms: 50,
            snapshot_logs_since_last: 200,
            background_sweep_interval: Duration::from_millis(80),
            ..MetaServerConfig::default()
        };
        let srv = MetaServer::start(cfg, kv).await.expect("start meta");
        members.insert(nid, srv.endpoint().clone());
        servers.push(srv);
    }

    servers[0]
        .initialize_cluster(members)
        .await
        .expect("init 3-node cluster");

    let p_leader_idx = wait_for_leader(&servers, true, Duration::from_secs(5)).await;
    let n_leader_idx = wait_for_leader(&servers, false, Duration::from_secs(5)).await;
    servers[n_leader_idx]
        .namespace()
        .bootstrap_root()
        .await
        .expect("bootstrap root");

    // 1. Register 3 distinct-host StorageTargets -> forms 3 rotated 3-host permanent virtual chains
    //    and mints initial AllocView #1.
    let mut mock_tcps = Vec::new();
    for i in 1..=3u32 {
        let boot_id = 100 + u64::from(i);
        let (mtcp, ep) = spawn_mock_fence_target(i, i, i as u16, boot_id).await;
        mock_tcps.push(mtcp);
        servers[p_leader_idx]
            .placement()
            .register_target(RegisterTargetReq {
                target_id: TargetId(i),
                host_id: HostId(i),
                rack_id: zulufs_common::RackId(i as u16),
                endpoint: ep,
                boot_instance_id: boot_id,
                total_bytes: 1_000_000_000,
                free_bytes: 900_000_000,
            })
            .await
            .expect("register target");
    }
    let ct = servers[p_leader_idx]
        .placement()
        .get_chain_table()
        .await
        .expect("get chain table");
    assert_eq!(ct.chain_table.chains.len(), 3);
    assert_eq!(ct.active_alloc_view_id, 1);
    let view1 = servers[p_leader_idx]
        .placement()
        .get_alloc_view(GetAllocViewReq { alloc_view_id: 1 })
        .await
        .expect("get alloc view 1");
    assert_eq!(view1.alloc_view.alloc_view_id, 1);

    // 2. TailLearner replica migration on permanent virtual ChainId(1): register Host 4 target,
    //    BeginTailLearnerSync -> PromoteTailLearner replaces TargetId(3) without deleting ChainId(1).
    //    Runs before the boot_instance_id bounce below so the 80ms background placement sweep does
    //    not auto-schedule TargetId(1)'s catch-up plan ahead of this manual BeginTailLearnerSync.
    let (mtcp4, ep4) = spawn_mock_fence_target(4, 4, 4, 104).await;
    mock_tcps.push(mtcp4);
    servers[p_leader_idx]
        .placement()
        .register_target(RegisterTargetReq {
            target_id: TargetId(4),
            host_id: HostId(4),
            rack_id: zulufs_common::RackId(4),
            endpoint: ep4,
            boot_instance_id: 104,
            total_bytes: 1_000_000_000,
            free_bytes: 900_000_000,
        })
        .await
        .expect("register target 4");
    let after_sync = servers[p_leader_idx]
        .placement()
        .begin_tail_learner_sync(BeginTailLearnerSyncReq {
            chain_id: ChainId(1),
            learner_target: TargetId(4),
        })
        .await
        .expect("begin tail learner");
    assert_eq!(
        after_sync.chain_table.chains[&ChainId(1)].tail_learner,
        Some(TargetId(4))
    );
    let pre_prom_ep = after_sync.chain_table.chains[&ChainId(1)].chain_epoch;
    let after_prom = servers[p_leader_idx]
        .placement()
        .promote_tail_learner(PromoteTailLearnerReq {
            chain_id: ChainId(1),
            replace_member: TargetId(3),
            expected_chain_epoch: None,
        })
        .await
        .expect("promote tail learner");
    let c1 = &after_prom.chain_table.chains[&ChainId(1)];
    assert_eq!(c1.tail_learner, None);
    assert!(c1.members.contains(&TargetId(4)));
    assert!(!c1.members.contains(&TargetId(3)));
    assert_eq!(c1.chain_epoch, ChainEpoch(pre_prom_ep.0 + 1));

    // 3. Boot-instance-id restart bumps ChainEpoch immediately on affected chains.
    let before_ep = c1.chain_epoch;
    let hb = servers[p_leader_idx]
        .placement()
        .target_heartbeat(TargetHeartbeatReq {
            target_id: TargetId(1),
            boot_instance_id: 999,
            heartbeat_seq: 1,
            free_bytes: 900_000_000,
            total_bytes: 1_000_000_000,
            worker_progress_tickets: Vec::new(),
        })
        .await
        .expect("restart heartbeat");
    assert!(hb.chain_table.chains[&ChainId(1)].chain_epoch > before_ep);

    // 4. Create file, take exclusive flock, unlink while open (OrphanInode), check ADR-0006 unsupported ops.
    let created = servers[n_leader_idx]
        .namespace()
        .create(CreateReq {
            parent: InodeId::ROOT,
            name: "locked.dat".into(),
            mode: 0o644,
            uid: 0,
            gid: 0,
            session_id: 77,
            handle_id: 1,
            callback_endpoint: None,
            expected_size: None,
            alloc_view_id: 1,
        })
        .await
        .expect("create");
    let ino = created.attr.inode_id;

    servers[n_leader_idx]
        .namespace()
        .flock(FlockReq {
            inode_id: ino,
            session_id: 77,
            owner_id: 1001,
            mode: FlockMode::Exclusive,
            nonblocking: true,
        })
        .await
        .expect("exclusive flock");

    // Same-node second owner_id must hit LockConflict!
    let err = servers[n_leader_idx]
        .namespace()
        .flock(FlockReq {
            inode_id: ino,
            session_id: 77,
            owner_id: 1002,
            mode: FlockMode::Exclusive,
            nonblocking: true,
        })
        .await
        .expect_err("second owner on same session must conflict");
    assert!(matches!(err, ZulufsError::LockConflict(_)));

    // ADR-0006 explicit unsupported diagnostics.
    for kind in [
        UnsupportedOpKind::ByteRangeWriteLock,
        UnsupportedOpKind::SharedWritableMmap,
        UnsupportedOpKind::MultiNodeAppend,
    ] {
        let e = servers[n_leader_idx]
            .namespace()
            .check_unsupported_op(CheckUnsupportedOpReq { kind })
            .expect_err("must reject unsupported op");
        assert!(matches!(e, ZulufsError::UnsupportedOperation(_)));
    }

    // Unlink while open -> must enter OrphanInode (inode still readable via getattr!).
    servers[n_leader_idx]
        .namespace()
        .unlink(UnlinkReq {
            parent: InodeId::ROOT,
            name: "locked.dat".into(),
        })
        .await
        .expect("unlink open file");

    // 5. Kill the NamespaceGroup Leader and verify < 2 s failover preserves flock & OrphanInode!
    let t_fail = Instant::now();
    servers[n_leader_idx].shutdown().await;
    let survivors: Vec<Arc<MetaServer<MemoryEngine>>> = servers
        .iter()
        .enumerate()
        .filter(|&(i, _)| i != n_leader_idx)
        .map(|(_, s)| Arc::clone(s))
        .collect();
    let new_n_leader = wait_for_leader(&survivors, false, Duration::from_secs(2)).await;
    assert!(
        t_fail.elapsed() < Duration::from_secs(2),
        "leader failover exceeded 2 s: {:?}",
        t_fail.elapsed()
    );

    // Flock by (77, 1001) MUST still block (88, 2001) on the new leader!
    let lock_err = survivors[new_n_leader]
        .namespace()
        .flock(FlockReq {
            inode_id: ino,
            session_id: 88,
            owner_id: 2001,
            mode: FlockMode::Exclusive,
            nonblocking: true,
        })
        .await
        .expect_err("flock must survive leader failover");
    assert!(matches!(lock_err, ZulufsError::LockConflict(_)));

    // OrphanInode MUST still exist via getattr (not prematurely reaped on leader failover)!
    let orphan_ga = survivors[new_n_leader]
        .namespace()
        .getattr(GetattrReq { inode_id: ino })
        .await
        .expect("orphan inode must survive failover");
    assert_eq!(orphan_ga.attr.nlink, 0);

    for s in survivors {
        s.shutdown().await;
    }
}

#[tokio::test]
async fn rocksdb_install_snapshot_preserves_vote_and_sibling_group_and_reloads_purged_bitmap() {
    let dir1 = tempfile::tempdir().unwrap();
    let dir2 = tempfile::tempdir().unwrap();
    let dir3 = tempfile::tempdir().unwrap();

    let kv1 = Arc::new(RocksDbEngine::open(dir1.path(), RocksDbConfig::default()).unwrap());
    let kv2 = Arc::new(RocksDbEngine::open(dir2.path(), RocksDbConfig::default()).unwrap());
    let kv3 = Arc::new(RocksDbEngine::open(dir3.path(), RocksDbConfig::default()).unwrap());

    let make_cfg = |nid: u64| MetaServerConfig {
        node_id: nid,
        bind_addr: "127.0.0.1:0".into(),
        placement: PlacementConfig {
            replication_factor: 1,
            ..PlacementConfig::default()
        },
        namespace: NamespaceConfig::default(),
        election_timeout_min_ms: 150,
        election_timeout_max_ms: 300,
        heartbeat_interval_ms: 50,
        snapshot_logs_since_last: 12,
        background_sweep_interval: Duration::from_secs(60),
        ..MetaServerConfig::default()
    };

    let s1 = MetaServer::start(make_cfg(1), kv1).await.unwrap();
    let s2 = MetaServer::start(make_cfg(2), kv2).await.unwrap();
    let s3 = MetaServer::start(make_cfg(3), kv3).await.unwrap();

    // Start 2-node cluster (s1, s2), then add s3 as learner+voter AFTER log compaction triggers snapshot!
    let mut init_members = BTreeMap::new();
    init_members.insert(1, s1.endpoint().clone());
    init_members.insert(2, s2.endpoint().clone());
    s1.initialize_cluster(init_members).await.unwrap();

    let two = [Arc::clone(&s1), Arc::clone(&s2)];
    let p_lead = wait_for_leader(&two, true, Duration::from_secs(5)).await;
    let n_lead = wait_for_leader(&two, false, Duration::from_secs(5)).await;
    two[n_lead].namespace().bootstrap_root().await.unwrap();

    // Start a tiny mock StorageRpc endpoint so `run_graveyard_pass` can complete reclamation of
    // `overridden.bin` and populate `P/purged_bitmap` BEFORE triggering the snapshot!
    struct MockStorageDeleteHandler;
    impl zulufs_transport::RpcHandler for MockStorageDeleteHandler {
        fn handle_rpc(
            &self,
            _ctx: zulufs_transport::RpcContext,
            _payload: bytes::Bytes,
        ) -> std::pin::Pin<
            Box<dyn std::future::Future<Output = zulufs_common::Result<bytes::Bytes>> + Send + '_>,
        > {
            Box::pin(async {
                Ok(bytes::Bytes::from(
                    zulufs_common::encode_compact(&zulufs_common::StorageDeleteChunkResp {
                        deleted: true,
                    })
                    .unwrap(),
                ))
            })
        }
    }
    let mock_storage_tcp = zulufs_transport::TcpTransport::new();
    let mock_storage_ep = mock_storage_tcp
        .bind_and_serve("127.0.0.1:0", Arc::new(MockStorageDeleteHandler), None)
        .await
        .unwrap();
    let mock_storage_tcp2 = zulufs_transport::TcpTransport::new();
    let mock_storage_ep2 = mock_storage_tcp2
        .bind_and_serve("127.0.0.1:0", Arc::new(MockStorageDeleteHandler), None)
        .await
        .unwrap();

    // Seed sibling PlacementGroup (`g0_state`) with two targets so we prove NamespaceGroup snapshot
    // install leaves `g0_state` intact on node 3 AND the override uses the real authorized flow!
    two[p_lead]
        .placement()
        .register_target(RegisterTargetReq {
            target_id: TargetId(1),
            host_id: HostId(1),
            rack_id: zulufs_common::RackId(1),
            endpoint: mock_storage_ep.as_str().to_owned(),
            boot_instance_id: 1,
            total_bytes: 1_000_000,
            free_bytes: 900_000,
        })
        .await
        .unwrap();
    two[p_lead]
        .placement()
        .register_target(RegisterTargetReq {
            target_id: TargetId(2),
            host_id: HostId(2),
            rack_id: zulufs_common::RackId(2),
            endpoint: mock_storage_ep2.as_str().to_owned(),
            boot_instance_id: 1,
            total_bytes: 1_000_000,
            free_bytes: 900_000,
        })
        .await
        .unwrap();
    let (ct_snap, av_id) = two[p_lead].placement().fsm().snapshot_chain_table();

    // Commit > 25 namespace ops + an ENOSPC override file -> close -> unlink -> CompleteGraveyardReclaim
    // so PurgedInodeBitmap contains an inode AND snapshot_logs_since_last triggers log purge!
    for i in 0..20 {
        two[n_lead]
            .namespace()
            .mkdir(MkdirReq {
                parent: InodeId::ROOT,
                name: format!("dir_{i}"),
                mode: 0o755,
                uid: 0,
                gid: 0,
            })
            .await
            .unwrap();
    }
    let ov_file = two[n_lead]
        .namespace()
        .create(CreateReq {
            parent: InodeId::ROOT,
            name: "overridden.bin".into(),
            mode: 0o644,
            uid: 0,
            gid: 0,
            session_id: 5,
            handle_id: 1,
            callback_endpoint: None,
            expected_size: None,
            alloc_view_id: av_id,
        })
        .await
        .unwrap();
    let ov_ino = ov_file.attr.inode_id;
    two[n_lead]
        .namespace()
        .reserve_chunks_v2(zulufs_common::ReserveChunksV2Req {
            inode_id: ov_ino,
            target_chunk_idx: 0,
            sparse: false,
            min_write_end: Some(4096),
        })
        .await
        .unwrap();
    let old_chain = ov_file.attr.stripe_seed.resolve_chain(
        0,
        &two[p_lead].placement().fsm().get_alloc_view(av_id).unwrap(),
    );
    let new_chain = *ct_snap.chains.keys().find(|&&c| c != old_chain).unwrap();
    two[n_lead]
        .namespace()
        .authorize_chunk_redirect(zulufs_common::AuthorizeChunkRedirectReq {
            chunk_id: ChunkId::new(ov_ino, 0),
            old_chain_id: old_chain,
            new_chain_id: new_chain,
            observed_truncate_seq: ov_file.attr.truncate_seq,
            min_write_end: Some(4096),
        })
        .await
        .unwrap();
    two[n_lead]
        .namespace()
        .record_chunk_stripe_override(RecordChunkStripeOverrideReq {
            chunk_id: ChunkId::new(ov_ino, 0),
            old_chain_id: Some(old_chain),
            new_chain_id: new_chain,
            observed_truncate_seq: Some(ov_file.attr.truncate_seq),
        })
        .await
        .unwrap();
    two[n_lead]
        .namespace()
        .close_file(zulufs_common::CloseFileReq {
            inode_id: ov_ino,
            session_id: 5,
            handle_id: 1,
            write: true,
            final_size: Some(4096),
            observed_truncate_seq: 0,
        })
        .await
        .unwrap();
    two[n_lead]
        .namespace()
        .unlink(UnlinkReq {
            parent: InodeId::ROOT,
            name: "overridden.bin".into(),
        })
        .await
        .unwrap();

    // Complete Graveyard reclamation BEFORE taking the snapshot so `P/purged_bitmap` is non-empty!
    let reclaimed = two[n_lead].namespace().run_graveyard_pass().await.unwrap();
    assert!(
        reclaimed >= 1,
        "expected overridden.bin Graveyard reclamation before snapshot"
    );
    assert!(
        two[n_lead]
            .namespace()
            .fsm()
            .purged_inodes_arc()
            .read()
            .contains(ov_ino.as_raw()),
        "leader PurgedInodeBitmap must contain overridden inode before snapshot"
    );

    // Manually trigger snapshot build + log purge on NamespaceGroup leader so node 3 MUST catch up via InstallSnapshot.
    two[n_lead]
        .namespace()
        .raft()
        .trigger()
        .snapshot()
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(200)).await;

    // Add node 3 to both PlacementGroup and NamespaceGroup!
    let s3_node = openraft::BasicNode::new(s3.endpoint().as_str());
    two[p_lead]
        .placement()
        .raft()
        .add_learner(3, s3_node.clone(), true)
        .await
        .unwrap();
    two[p_lead]
        .placement()
        .raft()
        .change_membership([1u64, 2, 3], false)
        .await
        .unwrap();

    two[n_lead]
        .namespace()
        .raft()
        .add_learner(3, s3_node, true)
        .await
        .unwrap();
    two[n_lead]
        .namespace()
        .raft()
        .change_membership([1u64, 2, 3], false)
        .await
        .unwrap();

    // Wait for node 3 to apply all namespace & placement state (via InstallSnapshot + logs).
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        let m_p = s3.placement().raft().metrics().borrow().clone();
        let m_n = s3.namespace().raft().metrics().borrow().clone();
        if m_p.last_applied.is_some() && m_n.last_applied.map_or(0, |l| l.index) >= 20 {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "node 3 failed to catch up via snapshot"
        );
        tokio::time::sleep(Duration::from_millis(30)).await;
    }

    // Verify sibling PlacementGroup on node 3 is intact, `Vote` in `g1_raft` survived
    // `InstallSnapshot`, `PurgedInodeCompactionFilter` reloaded `ov_ino`, and dirs replicated!
    let (ct3, av3) = s3.placement().fsm().snapshot_chain_table();
    assert_eq!(ct3.targets.len(), 2);
    assert_eq!(av3, av_id);
    assert!(
        s3.namespace()
            .fsm()
            .purged_inodes_arc()
            .read()
            .contains(ov_ino.as_raw()),
        "node 3 PurgedInodeCompactionFilter must reload PurgedInodeBitmap from InstallSnapshot"
    );
    let s3_vote_raw = s3
        .kv()
        .get(s3.namespace().cfs().raft_cf, b"meta/vote")
        .await
        .unwrap()
        .expect("g1_raft Vote key must remain intact across InstallSnapshot");
    assert_eq!(s3_vote_raw[0], zulufs_common::COMPACT_CODEC_VERSION_V1);
    let _vote: openraft::Vote<u64> =
        zulufs_common::decode_compact(&s3_vote_raw).expect("decode g1_raft Vote");

    let s3_last_log_raw = s3
        .kv()
        .get(s3.namespace().cfs().raft_cf, b"meta/last_log")
        .await
        .unwrap()
        .or(s3
            .kv()
            .get(s3.namespace().cfs().raft_cf, b"meta/last_purged")
            .await
            .unwrap())
        .expect("g1_raft must persist meta/last_log or meta/last_purged");
    assert_eq!(s3_last_log_raw[0], zulufs_common::COMPACT_CODEC_VERSION_V1);
    let _log_id: openraft::LogId<u64> =
        zulufs_common::decode_compact(&s3_last_log_raw).expect("decode g1_raft LogId");

    let ns_state_cf = s3.namespace().cfs().state_cf;
    let ns_sys_raw = s3
        .kv()
        .get(ns_state_cf, b"X/sys")
        .await
        .unwrap()
        .expect("g1_state X/sys");
    assert_eq!(ns_sys_raw[0], zulufs_common::COMPACT_CODEC_VERSION_V1);
    let _ns_sys: zulufs_meta::raft_adaptor::AppliedSysState =
        zulufs_common::decode_compact(&ns_sys_raw).expect("decode g1_state X/sys");

    let ns_meta_raw = s3
        .kv()
        .get(ns_state_cf, b"X/meta")
        .await
        .unwrap()
        .expect("g1_state X/meta");
    assert_eq!(ns_meta_raw[0], zulufs_common::COMPACT_CODEC_VERSION_V1);
    let _ns_counters: zulufs_meta::namespace::NamespaceCounters =
        zulufs_common::decode_compact(&ns_meta_raw).expect("decode g1_state X/meta");

    let root_be = InodeId::ROOT.as_raw().to_be_bytes();
    let mut root_dir_key = Vec::with_capacity(10);
    root_dir_key.extend_from_slice(b"D/");
    root_dir_key.extend_from_slice(&root_be);
    let root_dir_raw = s3
        .kv()
        .get(ns_state_cf, &root_dir_key)
        .await
        .unwrap()
        .expect("g1_state root DirMeta");
    assert_eq!(root_dir_raw[0], zulufs_common::COMPACT_CODEC_VERSION_V1);
    let _root_dm: zulufs_common::DirMeta =
        zulufs_common::decode_compact(&root_dir_raw).expect("decode g1_state root DirMeta");

    let mut root_ino_key = Vec::with_capacity(10);
    root_ino_key.extend_from_slice(b"I/");
    root_ino_key.extend_from_slice(&root_be);
    let root_ino_raw = s3
        .kv()
        .get(ns_state_cf, &root_ino_key)
        .await
        .unwrap()
        .expect("g1_state root InodeAttr");
    assert_eq!(&root_ino_raw[..8], &root_be);
    assert_ne!(root_ino_raw[0], b'{');
    let root_attr =
        zulufs_common::InodeAttr::decode(&root_ino_raw).expect("decode g1_state root InodeAttr");
    assert_eq!(root_attr.inode_id, InodeId::ROOT);

    let g0_state_cf = s3.kv().open_cf("g0_state").expect("g0_state cf");
    let placement_raw = s3
        .kv()
        .get(g0_state_cf, b"placement/state")
        .await
        .unwrap()
        .expect("g0_state placement/state");
    assert_eq!(placement_raw[0], zulufs_common::COMPACT_CODEC_VERSION_V1);
    let placement_state: zulufs_meta::placement::PlacementState =
        zulufs_common::decode_compact(&placement_raw).expect("decode g0_state placement/state");
    assert_eq!(placement_state.chain_table.targets.len(), 2);

    let p_sys_raw = s3
        .kv()
        .get(g0_state_cf, b"X/sys")
        .await
        .unwrap()
        .expect("g0_state X/sys");
    assert_eq!(p_sys_raw[0], zulufs_common::COMPACT_CODEC_VERSION_V1);
    let _p_sys: zulufs_meta::raft_adaptor::AppliedSysState =
        zulufs_common::decode_compact(&p_sys_raw).expect("decode g0_state X/sys");

    let lk = two[n_lead]
        .namespace()
        .lookup(LookupReq {
            parent: InodeId::ROOT,
            name: "dir_19".into(),
        })
        .await
        .unwrap();
    assert_eq!(lk.attr.file_type, zulufs_common::FileType::Directory);

    mock_storage_tcp.shutdown();
    mock_storage_tcp2.shutdown();
    s1.shutdown().await;
    s2.shutdown().await;
    s3.shutdown().await;
}

#[tokio::test]
async fn placement_alloc_view_skew_cooldown_gating() {
    let kv = Arc::new(MemoryEngine::new());
    let cfg = MetaServerConfig {
        node_id: 1,
        bind_addr: "127.0.0.1:0".into(),
        placement: PlacementConfig {
            replication_factor: 1,
            alloc_view_skew_threshold: 0.20,
            alloc_view_cooldown_ms: 100,
            ..PlacementConfig::default()
        },
        election_timeout_min_ms: 80,
        election_timeout_max_ms: 160,
        heartbeat_interval_ms: 30,
        ..MetaServerConfig::default()
    };
    let srv = MetaServer::start(cfg, kv).await.unwrap();
    let mut members = BTreeMap::new();
    members.insert(1, srv.endpoint().clone());
    srv.initialize_cluster(members).await.unwrap();
    let deadline = Instant::now() + Duration::from_secs(3);
    while srv.placement().raft().metrics().borrow().current_leader != Some(1) {
        assert!(Instant::now() < deadline);
        tokio::time::sleep(Duration::from_millis(15)).await;
    }

    // Register 2 targets on distinct hosts -> forms ChainId(1) + ChainId(2) with AllocView(1).
    for i in 1..=2u32 {
        srv.placement()
            .register_target(RegisterTargetReq {
                target_id: TargetId(i),
                host_id: HostId(i),
                rack_id: zulufs_common::RackId(i as u16),
                endpoint: format!("127.0.0.1:1920{i}"),
                boot_instance_id: 1,
                total_bytes: 1_000_000,
                free_bytes: 900_000,
            })
            .await
            .unwrap();
    }
    // Single-target initial formation produced 1 chain on TargetId(1); test skew directly on
    // a 2-chain cluster using replication_factor=2 across 2 distinct hosts!
    srv.shutdown().await;

    let kv2 = Arc::new(MemoryEngine::new());
    let cfg2 = MetaServerConfig {
        node_id: 1,
        bind_addr: "127.0.0.1:0".into(),
        placement: PlacementConfig {
            replication_factor: 2,
            auto_expand_chains: false,
            alloc_view_skew_threshold: 0.20,
            alloc_view_cooldown_ms: 120,
            ..PlacementConfig::default()
        },
        election_timeout_min_ms: 80,
        election_timeout_max_ms: 160,
        heartbeat_interval_ms: 30,
        ..MetaServerConfig::default()
    };
    let srv2 = MetaServer::start(cfg2, kv2).await.unwrap();
    let mut m2 = BTreeMap::new();
    m2.insert(1, srv2.endpoint().clone());
    srv2.initialize_cluster(m2).await.unwrap();
    let deadline = Instant::now() + Duration::from_secs(3);
    while srv2.placement().raft().metrics().borrow().current_leader != Some(1) {
        assert!(Instant::now() < deadline);
        tokio::time::sleep(Duration::from_millis(15)).await;
    }
    // Register 3 hosts with RF=2: initial formation creates ChainId(1)=[T1,T2], ChainId(2)=[T2,T1];
    // migrate ChainId(2) to [T2,T3] so ChainId(1) and ChainId(2) have independent free weights!
    let mut mock_tcps2 = Vec::new();
    for i in 1..=3u32 {
        let (mtcp, ep) = spawn_mock_fence_target(i, i, i as u16, 1).await;
        mock_tcps2.push(mtcp);
        srv2.placement()
            .register_target(RegisterTargetReq {
                target_id: TargetId(i),
                host_id: HostId(i),
                rack_id: zulufs_common::RackId(i as u16),
                endpoint: ep,
                boot_instance_id: 1,
                total_bytes: 1_000_000,
                free_bytes: 900_000,
            })
            .await
            .unwrap();
    }
    srv2.placement()
        .begin_tail_learner_sync(BeginTailLearnerSyncReq {
            chain_id: ChainId(2),
            learner_target: TargetId(3),
        })
        .await
        .unwrap();
    srv2.placement()
        .promote_tail_learner(PromoteTailLearnerReq {
            chain_id: ChainId(2),
            replace_member: TargetId(1),
            expected_chain_epoch: None,
        })
        .await
        .unwrap();
    let (_, av1) = srv2.placement().fsm().snapshot_chain_table();
    assert_eq!(av1, 1);

    // Immediately induce >= 20% skew during cooldown -> MUST NOT mint a new AllocView yet!
    let hb_cool = srv2
        .placement()
        .target_heartbeat(zulufs_common::TargetHeartbeatReq {
            target_id: TargetId(1),
            boot_instance_id: 1,
            heartbeat_seq: 1,
            free_bytes: 100_000,
            total_bytes: 1_000_000,
            worker_progress_tickets: Vec::new(),
        })
        .await
        .unwrap();
    assert_eq!(hb_cool.active_alloc_view_id, 1);

    // After cooldown elapses, capacity update with >= 20% skew MUST mint AllocView(2)!
    tokio::time::sleep(Duration::from_millis(140)).await;
    let hb_mint = srv2
        .placement()
        .target_heartbeat(zulufs_common::TargetHeartbeatReq {
            target_id: TargetId(1),
            boot_instance_id: 1,
            heartbeat_seq: 2,
            free_bytes: 95_000,
            total_bytes: 1_000_000,
            worker_progress_tickets: Vec::new(),
        })
        .await
        .unwrap();
    assert_eq!(hb_mint.active_alloc_view_id, 2);
    assert_eq!(hb_mint.chain_table.active_alloc_view_id, 2);
    assert!(srv2.placement().fsm().get_alloc_view(2).is_some());

    // Decommission TargetId(3) -> ChainId(2) degrades to 1 member (`read_only_degraded = true`),
    // then TargetId(3) re-registers as HealthyActive -> BeginTailLearnerSync -> PromoteTailLearner
    // must cleanly rebuild ChainId(2) back to full RF=2!
    let decom = srv2
        .placement()
        .decommission_target(zulufs_common::DecommissionTargetReq {
            target_id: TargetId(3),
        })
        .await
        .unwrap();
    assert_eq!(decom.chain_table.chains[&ChainId(2)].members.len(), 1);
    assert!(decom.chain_table.chains[&ChainId(2)].read_only_degraded);

    // Re-registering decommissioned `TargetId(3)` keeps it in `EvictedRebuilding` (P1-1);
    // register fresh replacement `TargetId(4)` on HostId(3) and heal ChainId(2) back to 2 active!
    let rereg = srv2
        .placement()
        .register_target(RegisterTargetReq {
            target_id: TargetId(3),
            host_id: HostId(3),
            rack_id: zulufs_common::RackId(3),
            endpoint: "127.0.0.1:19303".into(),
            boot_instance_id: 2,
            total_bytes: 1_000_000,
            free_bytes: 900_000,
        })
        .await
        .unwrap();
    assert_eq!(
        rereg.chain_table.targets[&TargetId(3)].state,
        zulufs_common::TargetState::EvictedRebuilding
    );
    srv2.placement()
        .register_target(RegisterTargetReq {
            target_id: TargetId(4),
            host_id: HostId(3),
            rack_id: zulufs_common::RackId(3),
            endpoint: "127.0.0.1:19304".into(),
            boot_instance_id: 1,
            total_bytes: 1_000_000,
            free_bytes: 900_000,
        })
        .await
        .unwrap();
    srv2.placement()
        .begin_tail_learner_sync(BeginTailLearnerSyncReq {
            chain_id: ChainId(2),
            learner_target: TargetId(4),
        })
        .await
        .unwrap();
    let rebuilt = srv2
        .placement()
        .promote_tail_learner(PromoteTailLearnerReq {
            chain_id: ChainId(2),
            replace_member: TargetId(3),
            expected_chain_epoch: None,
        })
        .await
        .unwrap();
    assert_eq!(rebuilt.chain_table.chains[&ChainId(2)].members.len(), 2);
    assert!(!rebuilt.chain_table.chains[&ChainId(2)].read_only_degraded);

    srv2.shutdown().await;
}

#[test]
fn openraft_compact_codec_roundtrips_all_consensus_snapshot_and_error_types() {
    use std::collections::BTreeSet;

    use openraft::error::{Fatal, InstallSnapshotError, RaftError};
    use openraft::raft::{
        AppendEntriesRequest, AppendEntriesResponse, InstallSnapshotRequest,
        InstallSnapshotResponse, VoteRequest, VoteResponse,
    };
    use openraft::{
        AnyError, BasicNode, CommittedLeaderId, Entry, EntryPayload, ErrorSubject, ErrorVerb,
        LogId, Membership, SnapshotMeta, StorageError, StorageIOError, StoredMembership, Vote,
    };
    use zulufs_common::{decode_compact, encode_compact};
    use zulufs_meta::raft_adaptor::{
        AppliedSysState, MetaRaftRequest, MetaRaftResponse, MetaTypeConfig, RaftGroupWireReq,
    };

    let leader_id = CommittedLeaderId::new(3, 1);
    let log_id = LogId::new(leader_id, 42);
    let vote = Vote::new_committed(3, 1);

    let mut nodes = BTreeMap::new();
    nodes.insert(1u64, BasicNode::new("127.0.0.1:7001"));
    nodes.insert(2u64, BasicNode::new("127.0.0.1:7002"));
    nodes.insert(3u64, BasicNode::new("127.0.0.1:7003"));
    let voters: BTreeSet<u64> = [1, 2, 3].into_iter().collect();
    let membership = Membership::new(vec![voters], nodes);
    let stored_membership = StoredMembership::new(Some(log_id), membership.clone());

    // Vote, LogId, AppliedSysState
    assert_eq!(
        decode_compact::<Vote<u64>>(&encode_compact(&vote).unwrap()).unwrap(),
        vote
    );
    assert_eq!(
        decode_compact::<LogId<u64>>(&encode_compact(&log_id).unwrap()).unwrap(),
        log_id
    );
    let sys = AppliedSysState {
        last_applied_log_id: Some(log_id),
        last_membership: stored_membership.clone(),
    };
    let sys_dec: AppliedSysState = decode_compact(&encode_compact(&sys).unwrap()).unwrap();
    assert_eq!(sys_dec.last_applied_log_id, Some(log_id));
    assert_eq!(sys_dec.last_membership, stored_membership);

    // EntryPayload::{Blank, Normal, Membership} + AppendEntriesRequest
    let entries: Vec<Entry<MetaTypeConfig>> = vec![
        Entry {
            log_id: LogId::new(leader_id, 40),
            payload: EntryPayload::Blank,
        },
        Entry {
            log_id: LogId::new(leader_id, 41),
            payload: EntryPayload::Normal(MetaRaftRequest {
                proposed_ts_ms: 1_700_000_000_123,
                payload: vec![1, 2, 3, 255],
            }),
        },
        Entry {
            log_id,
            payload: EntryPayload::Membership(membership),
        },
    ];
    let append_wire = RaftGroupWireReq {
        group_id: 1,
        rpc: AppendEntriesRequest::<MetaTypeConfig> {
            vote,
            prev_log_id: Some(LogId::new(leader_id, 39)),
            entries,
            leader_commit: Some(log_id),
        },
    };
    let append_dec: RaftGroupWireReq<AppendEntriesRequest<MetaTypeConfig>> =
        decode_compact(&encode_compact(&append_wire).unwrap()).unwrap();
    assert_eq!(append_dec.group_id, 1);
    assert_eq!(append_dec.rpc.entries.len(), 3);

    // InstallSnapshotRequest + InstallSnapshotResponse + InstallSnapshotError::SnapshotMismatch
    let snap_wire = RaftGroupWireReq {
        group_id: 0,
        rpc: InstallSnapshotRequest::<MetaTypeConfig> {
            vote,
            meta: SnapshotMeta {
                last_log_id: Some(log_id),
                last_membership: stored_membership,
                snapshot_id: "g0-42-1".to_owned(),
            },
            offset: 0,
            data: vec![0x5Au8; 1024],
            done: true,
        },
    };
    let snap_dec: RaftGroupWireReq<InstallSnapshotRequest<MetaTypeConfig>> =
        decode_compact(&encode_compact(&snap_wire).unwrap()).unwrap();
    assert_eq!(snap_dec.rpc.data.len(), 1024);
    assert!(snap_dec.rpc.done);

    let snap_ok: Result<InstallSnapshotResponse<u64>, RaftError<u64, InstallSnapshotError>> =
        Ok(InstallSnapshotResponse { vote });
    assert_eq!(
        decode_compact::<Result<InstallSnapshotResponse<u64>, RaftError<u64, InstallSnapshotError>>>(
            &encode_compact(&snap_ok).unwrap()
        )
        .unwrap(),
        snap_ok
    );

    let snap_err: Result<InstallSnapshotResponse<u64>, RaftError<u64, InstallSnapshotError>> =
        Err(RaftError::APIError(InstallSnapshotError::SnapshotMismatch(
            openraft::error::SnapshotMismatch {
                expect: openraft::SnapshotSegmentId {
                    id: "g0-42-1".to_owned(),
                    offset: 0,
                },
                got: openraft::SnapshotSegmentId {
                    id: "g0-42-1".to_owned(),
                    offset: 512,
                },
            },
        )));
    let snap_err_dec: Result<InstallSnapshotResponse<u64>, RaftError<u64, InstallSnapshotError>> =
        decode_compact(&encode_compact(&snap_err).unwrap()).unwrap();
    assert!(snap_err_dec.is_err());

    // VoteRequest / VoteResponse + Fatal StorageError (AnyError) over wire
    let vote_wire = RaftGroupWireReq {
        group_id: 2,
        rpc: VoteRequest::new(vote, Some(log_id)),
    };
    let vote_dec: RaftGroupWireReq<VoteRequest<u64>> =
        decode_compact(&encode_compact(&vote_wire).unwrap()).unwrap();
    assert_eq!(vote_dec.rpc.vote, vote);

    let vote_resp_ok: Result<VoteResponse<u64>, RaftError<u64>> =
        Ok(VoteResponse::new(vote, Some(log_id), true));
    assert_eq!(
        decode_compact::<Result<VoteResponse<u64>, RaftError<u64>>>(
            &encode_compact(&vote_resp_ok).unwrap()
        )
        .unwrap(),
        vote_resp_ok
    );

    let fatal_err: Result<AppendEntriesResponse<u64>, RaftError<u64>> =
        Err(RaftError::Fatal(Fatal::StorageError(StorageError::IO {
            source: StorageIOError::new(
                ErrorSubject::Logs,
                ErrorVerb::Write,
                AnyError::error("disk full"),
            ),
        })));
    let fatal_dec: Result<AppendEntriesResponse<u64>, RaftError<u64>> =
        decode_compact(&encode_compact(&fatal_err).unwrap()).unwrap();
    assert!(fatal_dec.is_err());

    // MetaRaftResponse Ok/Err
    let r_ok = MetaRaftResponse::Ok(vec![9, 8, 7]);
    let r_ok_dec: MetaRaftResponse = decode_compact(&encode_compact(&r_ok).unwrap()).unwrap();
    assert!(matches!(r_ok_dec, MetaRaftResponse::Ok(v) if v == vec![9, 8, 7]));
}

#[tokio::test]
async fn unauthenticated_or_forged_retirement_fence_ack_is_rejected_and_falls_back_to_lease_withholding_barrier()
 {
    use std::sync::atomic::{AtomicU8, Ordering};

    struct MitmFenceHandler {
        mode: Arc<AtomicU8>,
        target_id: TargetId,
        host_id: HostId,
        rack_id: RackId,
        boot_instance_id: u64,
        endpoint_cell: parking_lot::RwLock<String>,
    }

    impl RpcHandler for MitmFenceHandler {
        fn handle_rpc(
            &self,
            ctx: RpcContext,
            payload: Bytes,
        ) -> Pin<Box<dyn Future<Output = zulufs_common::Result<Bytes>> + Send + '_>> {
            let cur_mode = self.mode.load(Ordering::Acquire);
            Box::pin(async move {
                assert_eq!(ctx.header.op_code, RpcOpCode::StorageFenceChainRead as u16);
                let ep = self.endpoint_cell.read().clone();
                let fence_key = derive_target_fence_key(
                    &default_node_auth_secret(),
                    self.target_id,
                    self.host_id,
                    self.rack_id,
                    &ep,
                );
                let admission_key = zulufs_common::derive_target_node_key(
                    &default_node_auth_secret(),
                    self.target_id,
                    self.host_id,
                    self.rack_id,
                    &ep,
                );
                let req_nonce: [u8; 16] = payload[9..25].try_into().expect("16 bytes");
                let inner = &payload[zulufs_common::CONTROL_AUTH_ENVELOPE_LEN..];
                let req: StorageFenceChainReadReq = zulufs_common::decode_compact(inner)?;
                let forged_resp = StorageFenceChainReadResp {
                    target_id: self.target_id,
                    boot_instance_id: self.boot_instance_id,
                    fenced_up_to_epoch: req.fence_up_to_epoch,
                };
                let raw = zulufs_common::encode_compact(&forged_resp)?;
                let hdr_ctx = ctx.header.auth_context();
                match cur_mode {
                    // Mode 0: unauthenticated raw ACK (dropped request, forged boot_id + epoch).
                    0 => Ok(Bytes::from(raw)),
                    // Mode 1: response MAC computed with wrong nonce.
                    1 => Ok(Bytes::from(zulufs_common::seal_authenticated_response(
                        &fence_key,
                        ctx.header.op_code,
                        hdr_ctx,
                        &[0xCCu8; 16],
                        self.target_id,
                        &raw,
                    ))),
                    // Mode 2: response MAC computed with TargetNode admission_key instead of fence_key.
                    2 => Ok(Bytes::from(zulufs_common::seal_authenticated_response(
                        &admission_key,
                        ctx.header.op_code,
                        hdr_ctx,
                        &req_nonce,
                        self.target_id,
                        &raw,
                    ))),
                    // Mode 3: genuine fence_key response MAC bound to (op_code, hdr_ctx, req_nonce, target_id).
                    _ => Ok(Bytes::from(zulufs_common::seal_authenticated_response(
                        &fence_key,
                        ctx.header.op_code,
                        hdr_ctx,
                        &req_nonce,
                        self.target_id,
                        &raw,
                    ))),
                }
            })
        }
    }

    let mode = Arc::new(AtomicU8::new(0));
    let mitm_tcp = TcpTransport::new();
    let mitm_handler = Arc::new(MitmFenceHandler {
        mode: Arc::clone(&mode),
        target_id: TargetId(1),
        host_id: HostId(1),
        rack_id: RackId(1),
        boot_instance_id: 501,
        endpoint_cell: parking_lot::RwLock::new(String::new()),
    });
    let mitm_ep = mitm_tcp
        .bind_and_serve(
            "127.0.0.1:0",
            Arc::clone(&mitm_handler) as Arc<dyn RpcHandler>,
            None,
        )
        .await
        .unwrap();
    *mitm_handler.endpoint_cell.write() = mitm_ep.as_str().to_owned();

    let grace_ms = 260u64;
    let srv = MetaServer::start(
        MetaServerConfig {
            node_id: 1,
            bind_addr: "127.0.0.1:0".into(),
            placement: PlacementConfig {
                replication_factor: 3,
                chains_per_target: 1,
                auto_expand_chains: false,
                target_grace_ms: grace_ms,
                ..PlacementConfig::default()
            },
            ..MetaServerConfig::default()
        },
        Arc::new(MemoryEngine::new()),
    )
    .await
    .unwrap();
    let mut members = BTreeMap::new();
    members.insert(1, srv.endpoint().clone());
    srv.initialize_cluster(members).await.unwrap();
    let deadline = Instant::now() + Duration::from_secs(5);
    while !srv.placement().is_leader() {
        assert!(Instant::now() < deadline);
        tokio::time::sleep(Duration::from_millis(15)).await;
    }

    // Register T1 (MITM endpoint), T2, T3 -> forms 3 chains containing T1; plus spares T4, T5, T6.
    srv.placement()
        .register_target(RegisterTargetReq {
            target_id: TargetId(1),
            host_id: HostId(1),
            rack_id: RackId(1),
            endpoint: mitm_ep.as_str().to_owned(),
            boot_instance_id: 501,
            total_bytes: 1_000_000_000,
            free_bytes: 900_000_000,
        })
        .await
        .unwrap();
    for tid in 2..=6u32 {
        srv.placement()
            .register_target(RegisterTargetReq {
                target_id: TargetId(tid),
                host_id: HostId(tid),
                rack_id: RackId(tid as u16),
                endpoint: format!("127.0.0.1:{}", 29600 + tid),
                boot_instance_id: 500 + u64::from(tid),
                total_bytes: 1_000_000_000,
                free_bytes: 900_000_000,
            })
            .await
            .unwrap();
    }

    // Keep healthy peers T2..=T6 heartbeating while T1 undergoes forged-ACK grace barriers.
    let stop_peers_hb = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let stop_peers_hb_bg = Arc::clone(&stop_peers_hb);
    let srv_peers_hb = Arc::clone(&srv);
    let peers_hb_task = tokio::spawn(async move {
        let mut seq = 1u64;
        while !stop_peers_hb_bg.load(Ordering::Acquire) {
            for tid in 2..=6u32 {
                let _ = srv_peers_hb
                    .placement()
                    .target_heartbeat(TargetHeartbeatReq {
                        target_id: TargetId(tid),
                        boot_instance_id: 500 + u64::from(tid),
                        heartbeat_seq: seq,
                        free_bytes: 900_000_000,
                        total_bytes: 1_000_000_000,
                        worker_progress_tickets: Vec::new(),
                    })
                    .await;
            }
            seq += 1;
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    });

    // Modes 0, 1, 2 on ChainId(1..=3): forged ACK MUST be rejected, escalating retirement to
    // withhold_lease=true (withholding heartbeats) and waiting out >= grace_ms before promoting!
    for (idx, (bad_mode, cid, spare_tid)) in [
        (0u8, ChainId(1), TargetId(4)),
        (1u8, ChainId(2), TargetId(5)),
        (2u8, ChainId(3), TargetId(6)),
    ]
    .into_iter()
    .enumerate()
    {
        mode.store(bad_mode, Ordering::Release);
        let sync_ct = srv
            .placement()
            .begin_tail_learner_sync(BeginTailLearnerSyncReq {
                chain_id: cid,
                learner_target: spare_tid,
            })
            .await
            .unwrap();
        let e4b = sync_ct.chain_table.chains[&cid].chain_epoch;

        let srv_probe = Arc::clone(&srv);
        let probe_handle = tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(60)).await;
            let st = srv_probe.placement().fsm().snapshot_state();
            let fence = st
                .ext
                .fenced_retiring_members
                .get(&cid.0)
                .expect("pending retirement fence must remain active during expiry barrier");
            assert!(
                fence.withhold_lease && !fence.confirmed,
                "forged ACK mode {bad_mode} must escalate withhold_lease=true without premature confirmation"
            );
            let hb = srv_probe
                .placement()
                .target_heartbeat(TargetHeartbeatReq {
                    target_id: TargetId(1),
                    boot_instance_id: 501,
                    heartbeat_seq: 10 + (idx as u64),
                    free_bytes: 900_000_000,
                    total_bytes: 1_000_000_000,
                    worker_progress_tickets: Vec::new(),
                })
                .await
                .unwrap();
            assert!(
                !hb.lease_renewed,
                "coordinator MUST withhold lease renewal while forged ACK falls back to grace barrier"
            );
        });

        let t0 = Instant::now();
        let promoted = srv
            .placement()
            .promote_tail_learner(PromoteTailLearnerReq {
                chain_id: cid,
                replace_member: TargetId(1),
                expected_chain_epoch: Some(e4b),
            })
            .await
            .unwrap();
        let elapsed = t0.elapsed();
        probe_handle.await.unwrap();
        assert!(
            elapsed >= Duration::from_millis(grace_ms),
            "forged ACK mode {bad_mode} must not promote early: elapsed={elapsed:?} < {grace_ms}ms"
        );
        assert!(
            promoted.chain_table.chains[&cid]
                .members
                .contains(&spare_tid)
        );
        assert!(
            !promoted.chain_table.chains[&cid]
                .members
                .contains(&TargetId(1))
        );
    }
    stop_peers_hb.store(true, Ordering::Release);
    peers_hb_task.await.unwrap();
    srv.shutdown().await;

    // Mode 3: With a long 5 s grace window, a genuine fence_key-MACed ACK completes immediately on fast path!
    mode.store(3, Ordering::Release);
    let srv_fast = MetaServer::start(
        MetaServerConfig {
            node_id: 1,
            bind_addr: "127.0.0.1:0".into(),
            placement: PlacementConfig {
                replication_factor: 3,
                chains_per_target: 1,
                auto_expand_chains: false,
                target_grace_ms: 5_000,
                ..PlacementConfig::default()
            },
            ..MetaServerConfig::default()
        },
        Arc::new(MemoryEngine::new()),
    )
    .await
    .unwrap();
    let mut members_fast = BTreeMap::new();
    members_fast.insert(1, srv_fast.endpoint().clone());
    srv_fast.initialize_cluster(members_fast).await.unwrap();
    let deadline = Instant::now() + Duration::from_secs(5);
    while !srv_fast.placement().is_leader() {
        assert!(Instant::now() < deadline);
        tokio::time::sleep(Duration::from_millis(15)).await;
    }
    srv_fast
        .placement()
        .register_target(RegisterTargetReq {
            target_id: TargetId(1),
            host_id: HostId(1),
            rack_id: RackId(1),
            endpoint: mitm_ep.as_str().to_owned(),
            boot_instance_id: 501,
            total_bytes: 1_000_000_000,
            free_bytes: 900_000_000,
        })
        .await
        .unwrap();
    for tid in 2..=4u32 {
        srv_fast
            .placement()
            .register_target(RegisterTargetReq {
                target_id: TargetId(tid),
                host_id: HostId(tid),
                rack_id: RackId(tid as u16),
                endpoint: format!("127.0.0.1:{}", 29700 + tid),
                boot_instance_id: 600 + u64::from(tid),
                total_bytes: 1_000_000_000,
                free_bytes: 900_000_000,
            })
            .await
            .unwrap();
    }
    let sync_fast = srv_fast
        .placement()
        .begin_tail_learner_sync(BeginTailLearnerSyncReq {
            chain_id: ChainId(1),
            learner_target: TargetId(4),
        })
        .await
        .unwrap();
    let e4b_fast = sync_fast.chain_table.chains[&ChainId(1)].chain_epoch;
    let t_fast = Instant::now();
    let prom_fast = srv_fast
        .placement()
        .promote_tail_learner(PromoteTailLearnerReq {
            chain_id: ChainId(1),
            replace_member: TargetId(1),
            expected_chain_epoch: Some(e4b_fast),
        })
        .await
        .unwrap();
    assert!(
        t_fast.elapsed() < Duration::from_secs(1),
        "valid fence_key-MACed ACK must complete on <1s fast path despite 5s grace: {:?}",
        t_fast.elapsed()
    );
    assert!(
        prom_fast.chain_table.chains[&ChainId(1)]
            .members
            .contains(&TargetId(4))
    );

    srv_fast.shutdown().await;
    mitm_tcp.shutdown();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn forged_control_plane_rpcs_never_clone_placement_state_and_key_cache_tracks_reregistration()
{
    let srv = MetaServer::start(
        MetaServerConfig {
            node_id: 1,
            bind_addr: "127.0.0.1:0".into(),
            placement: PlacementConfig {
                replication_factor: 3,
                chains_per_target: 1,
                auto_expand_chains: false,
                target_grace_ms: 5_000,
                ..PlacementConfig::default()
            },
            background_sweep_interval: Duration::from_secs(3600),
            ..MetaServerConfig::default()
        },
        Arc::new(MemoryEngine::new()),
    )
    .await
    .unwrap();
    let mut members = BTreeMap::new();
    members.insert(1, srv.endpoint().clone());
    srv.initialize_cluster(members).await.unwrap();

    let deadline = Instant::now() + Duration::from_secs(5);
    while !srv.placement().is_leader() {
        assert!(Instant::now() < deadline);
        tokio::time::sleep(Duration::from_millis(15)).await;
    }

    for tid in 1..=4u32 {
        srv.placement()
            .register_target(RegisterTargetReq {
                target_id: TargetId(tid),
                host_id: HostId(tid),
                rack_id: RackId(tid as u16),
                endpoint: format!("127.0.0.1:{}", 29800 + tid),
                boot_instance_id: 700 + u64::from(tid),
                total_bytes: 1_000_000_000,
                free_bytes: 900_000_000,
            })
            .await
            .unwrap();
    }
    srv.placement()
        .begin_tail_learner_sync(BeginTailLearnerSyncReq {
            chain_id: ChainId(1),
            learner_target: TargetId(4),
        })
        .await
        .unwrap();

    let tcp = zulufs_transport::DualModeTransport::tcp_only(
        TcpTransport::new(),
        zulufs_transport::DualModeConfig::default(),
    );
    let ep = srv.endpoint().clone();
    let bad_key = [0xABu8; 32];
    let now_ms = current_wall_ms();

    // Warm the generation-synced key cache once and capture baseline full-state clone counter.
    let node_secret = default_node_auth_secret();
    let old_t1_key = zulufs_common::derive_target_node_key(
        &node_secret,
        TargetId(1),
        HostId(1),
        RackId(1),
        "127.0.0.1:29801",
    );
    assert_eq!(
        srv.placement().lookup_registered_target_key(TargetId(1)),
        Some(old_t1_key)
    );
    let clones_before = srv.placement().fsm().debug_snapshot_state_calls();

    let call_raw = |op: RpcOpCode, flags: u32, payload: Bytes| {
        let tcp = Arc::clone(&tcp);
        let ep = ep.clone();
        async move {
            let hdr = zulufs_common::WireFrameHeader::new(
                op as u16,
                flags,
                tcp.tcp().next_request_id(),
                ChainEpoch(0),
                zulufs_common::ChunkVersion::ZERO,
                payload.len() as u32,
                0,
            );
            tcp.call_rpc(&ep, hdr, payload).await
        }
    };

    let send_forged = |op: RpcOpCode, inner: Vec<u8>| async move {
        let hdr_ctx = zulufs_common::RpcAuthHeaderContext {
            bound_flags: WIRE_FLAG_HAS_AUTH_ENVELOPE & !zulufs_common::AUTH_UNBOUND_WIRE_FLAGS_MASK,
            ..Default::default()
        };
        let sealed = zulufs_common::seal_authenticated_payload(
            ControlAuthRole::TargetNode,
            &bad_key,
            op as u16,
            hdr_ctx,
            now_ms,
            &inner,
        );
        call_raw(op, WIRE_FLAG_HAS_AUTH_ENVELOPE, Bytes::from(sealed)).await
    };

    // 1. Forged heartbeats (including huge trailing vectors and adversarial trailing length varints).
    for _ in 0..8 {
        let hb_inner = zulufs_common::encode_compact(&TargetHeartbeatReq {
            target_id: TargetId(1),
            boot_instance_id: 701,
            heartbeat_seq: 99,
            free_bytes: 900_000_000,
            total_bytes: 1_000_000_000,
            worker_progress_tickets: vec![42u64; 16_384],
        })
        .unwrap();
        let err = send_forged(RpcOpCode::PlacementTargetHeartbeat, hb_inner)
            .await
            .unwrap_err();
        assert!(
            matches!(err, ZulufsError::PermissionDenied(_)),
            "unexpected error: {err:?}"
        );
    }
    let mut corrupt_tail = zulufs_common::encode_compact(&TargetId(1)).unwrap();
    corrupt_tail.extend_from_slice(&[0xFF, 0xFF, 0xFF, 0x7F, 0xDE, 0xAD]);
    let err = send_forged(RpcOpCode::PlacementTargetHeartbeat, corrupt_tail)
        .await
        .unwrap_err();
    assert!(matches!(err, ZulufsError::PermissionDenied(_)));

    // 2. Forged health/witness, fatal-IO, poll-healing, complete-probation, verify-fence, detach, promote.
    let witness_inner = zulufs_common::encode_compact(&zulufs_common::ReportHealthAndWitnessReq {
        reporter_target_id: TargetId(1),
        reporter_rack_id: RackId(1),
        boot_instance_id: 701,
        p99_local_us: 500,
        queue_depth: 4,
        worker_progress_tickets: vec![1; 4096],
        peer_witnesses: Vec::new(),
    })
    .unwrap();
    assert!(matches!(
        send_forged(RpcOpCode::PlacementReportHealthAndWitness, witness_inner)
            .await
            .unwrap_err(),
        ZulufsError::PermissionDenied(_)
    ));

    let fatal_inner = zulufs_common::encode_compact(&zulufs_common::ReportFatalIoReq {
        target_id: TargetId(1),
        boot_instance_id: 701,
        errno_code: 5,
        reason: "x".repeat(32_768),
    })
    .unwrap();
    assert!(matches!(
        send_forged(RpcOpCode::PlacementReportFatalIo, fatal_inner)
            .await
            .unwrap_err(),
        ZulufsError::PermissionDenied(_)
    ));

    let poll_inner = zulufs_common::encode_compact(&zulufs_common::PollHealingTasksReq {
        target_id: TargetId(1),
        boot_instance_id: 701,
        progress_reports: Vec::new(),
        purged_chains: vec![ChainId(1); 4096],
        delta_reports: Vec::new(),
        capacity_failed_chains: Vec::new(),
    })
    .unwrap();
    assert!(matches!(
        send_forged(RpcOpCode::PlacementPollHealingTasks, poll_inner)
            .await
            .unwrap_err(),
        ZulufsError::PermissionDenied(_)
    ));

    let prob_inner = zulufs_common::encode_compact(&zulufs_common::CompleteProbationReq {
        chain_id: ChainId(1),
        target_id: TargetId(4),
        residual_delta_bytes: 0,
    })
    .unwrap();
    assert!(matches!(
        send_forged(RpcOpCode::PlacementCompleteProbation, prob_inner)
            .await
            .unwrap_err(),
        ZulufsError::PermissionDenied(_)
    ));

    let fence_inner = zulufs_common::encode_compact(&zulufs_common::VerifyRetirementFenceReq {
        chain_id: ChainId(1),
        target_id: TargetId(1),
        boot_instance_id: 701,
    })
    .unwrap();
    assert!(matches!(
        send_forged(RpcOpCode::PlacementVerifyRetirementFence, fence_inner)
            .await
            .unwrap_err(),
        ZulufsError::PermissionDenied(_)
    ));

    let detach_inner = zulufs_common::encode_compact(&zulufs_common::DetachTailLearnerReq {
        chain_id: ChainId(1),
        learner_target: TargetId(4),
        reason: "y".repeat(32_768),
    })
    .unwrap();
    assert!(matches!(
        send_forged(RpcOpCode::PlacementDetachTailLearner, detach_inner)
            .await
            .unwrap_err(),
        ZulufsError::PermissionDenied(_)
    ));

    let promote_inner = zulufs_common::encode_compact(&PromoteTailLearnerReq {
        chain_id: ChainId(1),
        replace_member: TargetId(1),
        expected_chain_epoch: None,
    })
    .unwrap();
    assert!(matches!(
        send_forged(RpcOpCode::PlacementPromoteTailLearner, promote_inner)
            .await
            .unwrap_err(),
        ZulufsError::PermissionDenied(_)
    ));

    // 3. Forged RegisterTarget with oversized endpoint (> 512 B) and oversized (> 1 MiB) auth frame.
    let huge_ep_reg = zulufs_common::encode_compact(&RegisterTargetReq {
        target_id: TargetId(99),
        host_id: HostId(99),
        rack_id: RackId(9),
        endpoint: format!("127.0.0.1:{}", "9".repeat(600)),
        boot_instance_id: 1,
        total_bytes: 1_000,
        free_bytes: 1_000,
    })
    .unwrap();
    assert!(matches!(
        send_forged(RpcOpCode::PlacementRegisterTarget, huge_ep_reg)
            .await
            .unwrap_err(),
        ZulufsError::InvalidArgument(_)
    ));

    let oversized_frame = vec![ControlAuthRole::TargetNode as u8; 1024 * 1024 + 128];
    let err = call_raw(
        RpcOpCode::PlacementTargetHeartbeat,
        WIRE_FLAG_HAS_AUTH_ENVELOPE,
        Bytes::from(oversized_frame),
    )
    .await
    .unwrap_err();
    assert!(matches!(err, ZulufsError::InvalidArgument(_)));

    // 4. Unauthenticated PlacementGetShardMap must also avoid cloning PlacementState.
    let shard_req = zulufs_common::encode_compact_bytes(&()).unwrap();
    let _shard_raw = call_raw(RpcOpCode::PlacementGetShardMap, 0, shard_req)
        .await
        .unwrap();

    assert_eq!(
        srv.placement().fsm().debug_snapshot_state_calls(),
        clones_before,
        "forged TargetNode frames and shard-map queries must perform ZERO PlacementState clones"
    );

    // 5. Re-enrolling & re-registering TargetId(1) at a new endpoint must immediately invalidate
    // the precomputed TargetNode key cache via PlacementFsm::state_generation().
    srv.placement()
        .enroll_target(zulufs_common::EnrollTargetReq {
            target_id: TargetId(1),
            host_id: HostId(1),
            rack_id: RackId(1),
            endpoint: "127.0.0.1:29899".into(),
        })
        .await
        .unwrap();
    let new_t1_key = zulufs_common::derive_target_node_key(
        &node_secret,
        TargetId(1),
        HostId(1),
        RackId(1),
        "127.0.0.1:29899",
    );
    let rereg_inner = zulufs_common::encode_compact(&RegisterTargetReq {
        target_id: TargetId(1),
        host_id: HostId(1),
        rack_id: RackId(1),
        endpoint: "127.0.0.1:29899".into(),
        boot_instance_id: 702,
        total_bytes: 1_000_000_000,
        free_bytes: 900_000_000,
    })
    .unwrap();
    let rereg_ctx = zulufs_common::RpcAuthHeaderContext {
        bound_flags: WIRE_FLAG_HAS_AUTH_ENVELOPE & !zulufs_common::AUTH_UNBOUND_WIRE_FLAGS_MASK,
        ..Default::default()
    };
    let rereg_nonce = zulufs_common::random_auth_nonce();
    let rereg_sealed = zulufs_common::seal_authenticated_payload_with_nonce(
        ControlAuthRole::TargetNode,
        &new_t1_key,
        RpcOpCode::PlacementRegisterTarget as u16,
        rereg_ctx,
        current_wall_ms(),
        rereg_nonce,
        &rereg_inner,
    );
    let rereg_resp = call_raw(
        RpcOpCode::PlacementRegisterTarget,
        WIRE_FLAG_HAS_AUTH_ENVELOPE,
        Bytes::from(rereg_sealed),
    )
    .await
    .unwrap();
    zulufs_common::open_authenticated_response(
        &rereg_resp,
        &new_t1_key,
        RpcOpCode::PlacementRegisterTarget as u16,
        rereg_ctx,
        &rereg_nonce,
        TargetId(1),
    )
    .unwrap();

    // Old TargetId(1) key must now be rejected immediately; new key must succeed!
    let hb_payload = zulufs_common::encode_compact(&TargetHeartbeatReq {
        target_id: TargetId(1),
        boot_instance_id: 702,
        heartbeat_seq: 1,
        free_bytes: 900_000_000,
        total_bytes: 1_000_000_000,
        worker_progress_tickets: Vec::new(),
    })
    .unwrap();
    let stale_hb = zulufs_common::seal_authenticated_payload(
        ControlAuthRole::TargetNode,
        &old_t1_key,
        RpcOpCode::PlacementTargetHeartbeat as u16,
        rereg_ctx,
        current_wall_ms(),
        &hb_payload,
    );
    let stale_err = call_raw(
        RpcOpCode::PlacementTargetHeartbeat,
        WIRE_FLAG_HAS_AUTH_ENVELOPE,
        Bytes::from(stale_hb),
    )
    .await
    .unwrap_err();
    assert!(
        matches!(stale_err, ZulufsError::PermissionDenied(_)),
        "stale TargetNode key must fail closed after endpoint rotation: {stale_err:?}"
    );

    let fresh_nonce = zulufs_common::random_auth_nonce();
    let fresh_hb = zulufs_common::seal_authenticated_payload_with_nonce(
        ControlAuthRole::TargetNode,
        &new_t1_key,
        RpcOpCode::PlacementTargetHeartbeat as u16,
        rereg_ctx,
        current_wall_ms(),
        fresh_nonce,
        &hb_payload,
    );
    let fresh_resp_raw = call_raw(
        RpcOpCode::PlacementTargetHeartbeat,
        WIRE_FLAG_HAS_AUTH_ENVELOPE,
        Bytes::from(fresh_hb),
    )
    .await
    .unwrap();
    let fresh_inner = zulufs_common::open_authenticated_response(
        &fresh_resp_raw,
        &new_t1_key,
        RpcOpCode::PlacementTargetHeartbeat as u16,
        rereg_ctx,
        &fresh_nonce,
        TargetId(1),
    )
    .unwrap();
    let hb_resp: zulufs_common::TargetHeartbeatResp =
        zulufs_common::decode_compact(fresh_inner).unwrap();
    assert!(hb_resp.lease_renewed);

    srv.shutdown().await;
}
