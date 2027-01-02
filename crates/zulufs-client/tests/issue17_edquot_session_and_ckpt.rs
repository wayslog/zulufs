//! Issue #17 end-to-end `EDQUOT` session survival, lease/buffer-revocation safety, cross-shard
//! `seal_and_atomic_rename` handle preservation, and `CheckpointWriter` auto-`abort` cleanup suite.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

use zulufs_client::{DEFAULT_CKPT_MAX_IN_FLIGHT_SUBBLOCKS, ZulufsClient, ZulufsClientConfig};
use zulufs_common::{
    ChunkId, FlockMode, GetDirQuotaReq, HomeShardId, HostId, InodeId, PlacementRegisterShardReq,
    PosixErrorKind, SUBBLOCK_SIZE_BYTES, SetDirQuotaReq, SetattrReq, SplitDirSubrangeReq, TargetId,
    WriteBufferMode, ZulufsError, dir_name_hash16,
};
use zulufs_io::IoDriver;
use zulufs_kv::{KvEngine, MemoryEngine};
use zulufs_meta::namespace::types::encode_ino_key;
use zulufs_meta::{MetaServer, MetaServerConfig, NamespaceConfig, PlacementConfig};
use zulufs_storage::{
    ReadRangeReq, StorageRpcServer, StorageRpcServerConfig, StorageTarget, StorageTargetConfig,
};
use zulufs_transport::EndpointAddr;

struct EdquotE2eCluster {
    meta: Arc<MetaServer<MemoryEngine>>,
    storages: Vec<Arc<StorageRpcServer<MemoryEngine>>>,
    targets: Vec<Arc<StorageTarget<MemoryEngine>>>,
    meta_addrs: Vec<EndpointAddr>,
    _dirs: Vec<tempfile::TempDir>,
}

impl EdquotE2eCluster {
    async fn start() -> Self {
        Self::start_with_options(750, 0).await
    }

    async fn start_with_options(session_grace_ms: u64, trash_retention_ms: u64) -> Self {
        Self::start_with_options_and_sweep(
            session_grace_ms,
            trash_retention_ms,
            Duration::from_millis(40),
        )
        .await
    }

    async fn start_with_options_and_sweep(
        session_grace_ms: u64,
        trash_retention_ms: u64,
        background_sweep_interval: Duration,
    ) -> Self {
        let kv = Arc::new(MemoryEngine::new());
        let shards = vec![HomeShardId(0), HomeShardId(1)];
        let cfg = MetaServerConfig {
            node_id: 1,
            bind_addr: "127.0.0.1:0".into(),
            shards: shards.clone(),
            placement: PlacementConfig {
                replication_factor: 3,
                target_grace_ms: 2_500,
                ..PlacementConfig::default()
            },
            namespace: NamespaceConfig {
                home_shard: HomeShardId(0),
                session_grace_ms,
                split_threshold: 65_536,
                trash_retention_ms,
            },
            election_timeout_min_ms: 150,
            election_timeout_max_ms: 300,
            heartbeat_interval_ms: 40,
            snapshot_logs_since_last: 500,
            background_sweep_interval,
            ..MetaServerConfig::default()
        };
        let meta = MetaServer::start(cfg, kv).await.expect("start meta");
        let ep = meta.endpoint().clone();
        let mut members = BTreeMap::new();
        members.insert(1u64, ep.clone());
        meta.initialize_cluster(members)
            .await
            .expect("init meta cluster");

        let deadline = Instant::now() + Duration::from_secs(5);
        while Instant::now() < deadline {
            if meta.placement().is_leader()
                && shards
                    .iter()
                    .all(|&sh| meta.namespace_shard(sh).unwrap().is_leader())
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        meta.namespace_shard(HomeShardId(0))
            .unwrap()
            .bootstrap_root()
            .await
            .expect("bootstrap root");
        for &sh in &shards {
            meta.placement()
                .register_shard(PlacementRegisterShardReq {
                    shard_id: sh,
                    endpoints: vec![ep.as_str().to_owned()],
                })
                .await
                .expect("register shard");
        }

        let meta_addrs = vec![ep];
        let mut storages = Vec::new();
        let mut targets = Vec::new();
        let mut dirs = Vec::new();
        for tid in 1..=3u32 {
            let td = tempfile::tempdir().unwrap();
            let mut tcfg = StorageTargetConfig::miniaturized_for_test(td.path());
            tcfg.target_id = TargetId(tid);
            tcfg.virtual_slices = 4;
            tcfg.workers = 2;
            tcfg.direct_io = false;
            tcfg.sync_wal = false;
            tcfg.sync_data_on_write = false;
            tcfg.buffer_pool_config.super_region_bytes = 64 * 1024 * 1024;
            let skv = Arc::new(MemoryEngine::new());
            let driver = IoDriver::with_default_portable().unwrap();
            let target = Arc::new(
                StorageTarget::open_with_kv(tcfg, skv, driver)
                    .await
                    .unwrap(),
            );
            let scfg = StorageRpcServerConfig {
                target_id: TargetId(tid),
                host_id: HostId(tid),
                bind_addr: "127.0.0.1:0".into(),
                meta_endpoints: meta_addrs.clone(),
                boot_instance_id: 4000 + u64::from(tid),
                heartbeat_interval: Duration::from_millis(200),
            };
            let srv = StorageRpcServer::start_with_dram_ring(
                scfg,
                Arc::clone(&target),
                zulufs_storage::Tier0DramRingConfig::miniaturized_for_test(16 * 1024 * 1024),
            )
            .await
            .unwrap();
            storages.push(srv);
            targets.push(target);
            dirs.push(td);
        }
        for s in &storages {
            s.refresh_chain_table().await.expect("refresh chain table");
        }

        Self {
            meta,
            storages,
            targets,
            meta_addrs,
            _dirs: dirs,
        }
    }

    async fn wait_chunk_committed(&self, ino: InodeId, chunk_idx: u32, min_logical_len: u32) {
        let ct = self
            .meta
            .placement()
            .get_chain_table()
            .await
            .expect("get_chain_table")
            .chain_table;
        let cid_obj = ChunkId::new(ino, chunk_idx);
        let deadline = Instant::now() + Duration::from_secs(10);
        loop {
            let mut committed_on_chain = false;
            for &cid in ct.chains.keys() {
                let mut all_ok = true;
                for t in &self.targets {
                    let meta = t
                        .meta_store()
                        .get_chunk_meta(&**t.kv(), cid, cid_obj)
                        .await
                        .expect("get_chunk_meta");
                    let ok = matches!(
                        meta,
                        Some(m)
                            if m.logical_byte_len >= min_logical_len
                                && m.dirty_subblock_mask == 0
                                && m.dirty_version == zulufs_common::ChunkVersion::ZERO
                                && m.committed_version != zulufs_common::ChunkVersion::ZERO
                    );
                    if !ok {
                        all_ok = false;
                        break;
                    }
                }
                if all_ok {
                    committed_on_chain = true;
                    break;
                }
            }
            if committed_on_chain {
                return;
            }
            assert!(
                Instant::now() < deadline,
                "timed out waiting for chunk {cid_obj:?} logical_len>={min_logical_len} committed across all targets"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }

    async fn shutdown(self) {
        for s in self.storages {
            s.shutdown();
        }
        self.meta.shutdown().await;
    }
}

fn find_name_for_upper_half(prefix: &str, upper: bool, idx: usize) -> String {
    for salt in 0..100_000usize {
        let cand = format!("{prefix}_{idx}_{salt}");
        let h = dir_name_hash16(cand.as_bytes());
        if upper && h >= 0x8000 {
            return cand;
        }
        if !upper && h < 0x8000 {
            return cand;
        }
    }
    unreachable!("failed to find hash candidate")
}

#[tokio::test]
async fn edquot_preserves_session_heartbeat_flock_open_revocations_cross_shard_seal_handle_and_ckpt_abort()
 {
    let cluster = EdquotE2eCluster::start().await;
    let s0 = cluster.meta.namespace_shard(HomeShardId(0)).unwrap();
    let s1 = cluster.meta.namespace_shard(HomeShardId(1)).unwrap();

    let mut cfg_a = ZulufsClientConfig::new(cluster.meta_addrs.clone());
    cfg_a.heartbeat_interval = Duration::from_millis(100);
    let mut cfg_b = ZulufsClientConfig::new(cluster.meta_addrs.clone());
    cfg_b.heartbeat_interval = Duration::from_millis(100);

    let client_a = ZulufsClient::connect(cfg_a)
        .await
        .expect("connect client_a");
    let client_b = ZulufsClient::connect(cfg_b)
        .await
        .expect("connect client_b");

    // -------------------------------------------------------------------------
    // 1. Real `EDQUOT` under `SessionHeartbeat`: lease stays alive past `750 ms`
    //    `session_grace_ms`, `flock` & healthy files on the same session survive,
    //    within-quota reported sizes commit, and over-quota files incur `0` overdraft.
    // -------------------------------------------------------------------------
    let healthy_dir = client_a
        .mkdir(InodeId::ROOT, "healthy_dir", 0o755)
        .await
        .unwrap()
        .inode_id;
    let (fh_lock, lock_attr) = client_a
        .create(healthy_dir, "node.lock", 0o644, None)
        .await
        .unwrap();
    client_a
        .flock(lock_attr.inode_id, 42, FlockMode::Exclusive, true)
        .await
        .expect("acquire exclusive flock on client_a");

    let tight_q = client_a
        .mkdir(InodeId::ROOT, "tight_q", 0o755)
        .await
        .unwrap()
        .inode_id;
    s0.set_dir_quota(SetDirQuotaReq {
        dir_ino: tight_q,
        max_bytes: 96 * 1024, // 96 KiB hard quota
        max_inodes: 32,
    })
    .await
    .unwrap();
    let fits_q = client_a
        .mkdir(InodeId::ROOT, "fits_q", 0o755)
        .await
        .unwrap()
        .inode_id;
    s0.set_dir_quota(SetDirQuotaReq {
        dir_ino: fits_q,
        max_bytes: 96 * 1024, // 96 KiB hard quota
        max_inodes: 32,
    })
    .await
    .unwrap();

    // Pause background heartbeats briefly so `over.bin` (128 KiB > 96 KiB in `tight_q`),
    // `fits.bin` (72 KiB <= 96 KiB in `fits_q`), and `good.bin` (80 KiB in `healthy_dir`)
    // are all reported together in a single batch `SessionHeartbeat`!
    let (fh_over, over_attr) = client_a
        .create(tight_q, "over.bin", 0o644, None)
        .await
        .unwrap();
    let (fh_blocked, _blocked_attr) = client_a
        .create(tight_q, "blocked.bin", 0o644, None)
        .await
        .unwrap();
    let (fh_fits, fits_attr) = client_a
        .create(fits_q, "fits.bin", 0o644, None)
        .await
        .unwrap();
    let (fh_good, good_attr) = client_a
        .create(healthy_dir, "good.bin", 0o644, None)
        .await
        .unwrap();

    // Cycle 28: pre-write paid_byte_limit blocks 128 KiB write under 96 KiB quota before storage I/O.
    let pre_over_err = client_a
        .pwrite(&fh_over, 0, &vec![0xAA; 128 * 1024])
        .await
        .expect_err("128 KiB pwrite under 96 KiB quota must fail EDQUOT pre-write");
    assert_eq!(pre_over_err.posix_error_kind(), PosixErrorKind::Edquot);
    for t in &cluster.targets {
        let r = t
            .read_range(ReadRangeReq {
                chunk_id: ChunkId::new(over_attr.inode_id, 0),
                offset: 0,
                len: 4096,
            })
            .await;
        assert!(matches!(r, Err(ZulufsError::ChunkNotFound(_))));
    }
    // Simulate a dynamic quota-shrink race: write 128 KiB under unlimited quota, then shrink
    // `tight_q` to 96 KiB and reserve 96 KiB on `fh_over` so `tight_q` is at 96/96 KiB (`rem == 0`)
    // while `fh_over`'s persisted 128 KiB triggers post-write heartbeat fencing.
    client_a.session().send_heartbeat_once().await.unwrap();
    let hb_guard = client_a.session().suspend_background_heartbeats().await;
    s0.set_dir_quota(SetDirQuotaReq {
        dir_ino: tight_q,
        max_bytes: 0,
        max_inodes: 32,
    })
    .await
    .unwrap();
    client_a
        .pwrite(&fh_over, 0, &vec![0xAA; 128 * 1024])
        .await
        .expect("direct storage pwrite > 64 KiB succeeds under unlimited quota");
    s0.set_dir_quota(SetDirQuotaReq {
        dir_ino: tight_q,
        max_bytes: 96 * 1024,
        max_inodes: 32,
    })
    .await
    .unwrap();
    let v2_over = s0
        .reserve_chunks_v2(zulufs_common::ReserveChunksV2Req {
            inode_id: over_attr.inode_id,
            target_chunk_idx: 0,
            sparse: false,
            min_write_end: Some(96 * 1024),
        })
        .await
        .unwrap();
    assert_eq!(v2_over.paid_byte_limit, Some(96 * 1024));
    let blocked_err = client_a
        .pwrite(&fh_blocked, 0, &vec![0xDD; 72 * 1024])
        .await
        .expect_err("second concurrent writer in tight_q must fail ReserveChunks with EDQUOT");
    assert_eq!(blocked_err.posix_error_kind(), PosixErrorKind::Edquot);
    client_a.close(&fh_blocked).await.unwrap();
    client_a
        .pwrite(&fh_fits, 0, &vec![0xBB; 72 * 1024])
        .await
        .expect("direct storage pwrite for fits.bin");
    client_a
        .pwrite(&fh_good, 0, &vec![0xCC; 80 * 1024])
        .await
        .expect("direct storage pwrite for good.bin");
    drop(hb_guard);

    // Wait `1.1 s` (`> 750 ms` `session_grace_ms`, ~10 background `SessionHeartbeat` rounds).
    tokio::time::sleep(Duration::from_millis(1_100)).await;

    assert!(
        client_a.session().is_locally_writable_for(HomeShardId(0)),
        "SessionHeartbeat under EDQUOT must keep local 2.5s write lease anchored"
    );
    let flock_conflict = client_b
        .flock(lock_attr.inode_id, 99, FlockMode::Exclusive, true)
        .await
        .expect_err(
            "client_a's flock must survive repeated EDQUOT heartbeats past session_grace_ms",
        );
    assert!(matches!(flock_conflict, ZulufsError::LockConflict(_)));

    // Healthy `good.bin` and within-quota `fits.bin` committed via `SessionHeartbeat`, while
    // over-quota `over.bin` stayed at `0` bytes with `0` quota overdraft!
    assert_eq!(
        client_b
            .getattr(good_attr.inode_id)
            .await
            .unwrap()
            .attr
            .size,
        80 * 1024
    );
    assert_eq!(
        client_b
            .getattr(fits_attr.inode_id)
            .await
            .unwrap()
            .attr
            .size,
        72 * 1024
    );
    assert_eq!(
        client_b
            .getattr(over_attr.inode_id)
            .await
            .unwrap()
            .attr
            .size,
        0
    );
    client_a.close(&fh_good).await.unwrap();
    client_a.close(&fh_fits).await.unwrap();
    assert_eq!(
        s0.get_dir_quota(GetDirQuotaReq { dir_ino: fits_q })
            .await
            .unwrap()
            .quota
            .unwrap()
            .used_bytes,
        72 * 1024
    );

    // Explicit `fsync` on `fh_over` (`128 KiB > 24 KiB remaining`) still returns deterministic `EDQUOT`!
    let fsync_err = client_a
        .fsync(&fh_over)
        .await
        .expect_err("explicit fsync on over-quota handle must fail with EDQUOT");
    assert_eq!(fsync_err.posix_error_kind(), PosixErrorKind::Edquot);

    // Cycle 12 (`PRRT_kwDOWc4Yj87Kcp8M`): over-quota heartbeat MUST fence further writes and
    // server-side chunk reservations on `over.bin` while keeping healthy handles/flocks alive!
    assert!(
        client_a.session().is_quota_fenced(over_attr.inode_id),
        "over-quota heartbeat must fence offending inode on client"
    );
    let fenced_pw_err = client_a
        .pwrite(&fh_over, 128 * 1024, &vec![0xEE; 4096])
        .await
        .expect_err("pwrite on quota-fenced inode must be rejected with EDQUOT");
    assert_eq!(fenced_pw_err.posix_error_kind(), PosixErrorKind::Edquot);
    let fenced_res_err = s0
        .reserve_chunks(zulufs_common::ReserveChunksReq {
            inode_id: over_attr.inode_id,
            target_chunk_idx: 1,
            sparse: false,
        })
        .await
        .expect_err("server ReserveChunks must reject quota-fenced inode");
    assert_eq!(fenced_res_err.posix_error_kind(), PosixErrorKind::Edquot);

    // -------------------------------------------------------------------------
    // 2. `OpenRead`, `Truncate`, `Setattr(size)`, and `OpenWrite(!trunc)` across
    //    sessions when an `ExclusiveBuffered` (`<= 64 KiB`) writer exceeds remaining quota.
    // -------------------------------------------------------------------------
    // `tight_q` is at `96 KiB / 96 KiB` (`0 B` headroom) from `over.bin`'s chunk 0 reservation;
    // buffer `32 KiB` (`<= 64 KiB`) locally so flush hits `NsReserveChunks(0)` `EDQUOT`.
    let (fh_small_r, small_r_attr) = client_a
        .create(tight_q, "small_open_read.bin", 0o644, None)
        .await
        .unwrap();
    client_a
        .pwrite(&fh_small_r, 0, &vec![0x11; 32 * 1024])
        .await
        .unwrap();

    // Innocent `OpenRead` from `client_b` flushes `client_a`'s buffer, hits `EDQUOT`, falls back
    // cleanly to committed `attr.size == 0` (`0` uncharged bytes leaked!), and succeeds!
    let (fh_b_read, b_read_resp) = client_b
        .open(small_r_attr.inode_id, false, false, None)
        .await
        .expect("innocent OpenRead must succeed at committed size even when writer exceeded quota");
    assert_eq!(b_read_resp.attr.size, 0);
    assert!(
        client_b
            .pread(small_r_attr.inode_id, 0, 4096)
            .await
            .unwrap()
            .is_empty()
    );
    client_b.close(&fh_b_read).await.unwrap();
    assert_eq!(
        client_a
            .close(&fh_small_r)
            .await
            .unwrap_err()
            .posix_error_kind(),
        PosixErrorKind::Edquot
    );
    client_a
        .unlink(tight_q, "small_open_read.bin")
        .await
        .unwrap();

    // `Truncate` & `Setattr(size)` expanding past quota after `BeginBufferRevoke`: MUST exit
    // `WriteBufferMode::Revoking` cleanly and return `EDQUOT` without stranding the inode!
    let (fh_small_t, small_t_attr) = client_a
        .create(tight_q, "small_trunc.bin", 0o644, None)
        .await
        .unwrap();
    client_a
        .pwrite(&fh_small_t, 0, &vec![0x22; 32 * 1024])
        .await
        .unwrap();
    let trunc_err = client_b
        .truncate(small_t_attr.inode_id, 48 * 1024)
        .await
        .expect_err("truncate expanding past quota must return EDQUOT");
    assert_eq!(trunc_err.posix_error_kind(), PosixErrorKind::Edquot);
    let setattr_err = client_b
        .setattr(SetattrReq {
            inode_id: small_t_attr.inode_id,
            mode: None,
            uid: None,
            gid: None,
            size: Some(48 * 1024),
            atime_ns: None,
            mtime_ns: None,
        })
        .await
        .expect_err("setattr(size) expanding past quota must return EDQUOT");
    assert_eq!(setattr_err.posix_error_kind(), PosixErrorKind::Edquot);
    // Verify `small_t_attr` exited `Revoking` -> `DirectUnbuffered` so another writer opens cleanly:
    let (fh_b_after_trunc, b_after_trunc_resp) = client_b
        .open(small_t_attr.inode_id, true, false, None)
        .await
        .expect("OpenWrite(!trunc) after failed Truncate/Setattr must not hang or stay Revoking");
    assert_eq!(
        b_after_trunc_resp.write_mode,
        WriteBufferMode::DirectUnbuffered
    );
    assert_eq!(b_after_trunc_resp.attr.size, 0);
    client_b.close(&fh_b_after_trunc).await.unwrap();
    assert_eq!(
        client_a
            .close(&fh_small_t)
            .await
            .unwrap_err()
            .posix_error_kind(),
        PosixErrorKind::Edquot
    );
    client_a.unlink(tight_q, "small_trunc.bin").await.unwrap();

    // Direct `OpenWrite(!trunc)` on a fresh `ExclusiveBuffered` over-quota file: MUST clear
    // `Revoking` -> `DirectUnbuffered` and succeed at committed `attr.size == 0`!
    let (fh_small_w, small_w_attr) = client_a
        .create(tight_q, "small_open_write.bin", 0o644, None)
        .await
        .unwrap();
    client_a
        .pwrite(&fh_small_w, 0, &vec![0x33; 32 * 1024])
        .await
        .unwrap();
    let (fh_b_write, b_write_resp) = client_b
        .open(small_w_attr.inode_id, true, false, None)
        .await
        .expect(
            "OpenWrite(!trunc) revoking over-quota buffered writer must succeed at committed size",
        );
    assert_eq!(b_write_resp.attr.size, 0);
    assert_eq!(b_write_resp.write_mode, WriteBufferMode::DirectUnbuffered);
    client_b.close(&fh_b_write).await.unwrap();
    assert_eq!(
        client_a
            .close(&fh_small_w)
            .await
            .unwrap_err()
            .posix_error_kind(),
        PosixErrorKind::Edquot
    );
    client_a
        .unlink(tight_q, "small_open_write.bin")
        .await
        .unwrap();

    // -------------------------------------------------------------------------
    // 3. `CloseFile` under `EDQUOT` on live `over.bin` (`nlink == 1`, `128 KiB`
    //    uncharged storage chunk): returns `EDQUOT`, closes Meta writer handle,
    //    releases `SessionAgent` handle refcount, schedules `DeleteChunkIfSeqLt`
    //    (`crashed_writer_pending_trim`) to delete the uncharged `128 KiB` chunk,
    //    plus verify `OrphanInode` (`nlink == 0`) retirement to `GraveyardInode`!
    // -------------------------------------------------------------------------
    let close_err = client_a
        .close(&fh_over)
        .await
        .expect_err("close on live over-quota writer handle must return EDQUOT");
    assert_eq!(close_err.posix_error_kind(), PosixErrorKind::Edquot);
    assert!(
        client_a
            .session()
            .get_inode_state(over_attr.inode_id)
            .is_none(),
        "ZulufsClient::close must release local SessionAgent handle refcount even on EDQUOT"
    );
    let over_ga_after = s0
        .getattr(zulufs_common::GetattrReq {
            inode_id: over_attr.inode_id,
        })
        .await
        .unwrap();
    assert_eq!(
        over_ga_after.writer_count, 0,
        "Meta writer handle must be closed after EDQUOT CloseFile"
    );
    assert_eq!(over_ga_after.attr.size, 0);

    let _ = s0.run_graveyard_pass().await.unwrap();
    for t in &cluster.targets {
        let r = t
            .read_range(ReadRangeReq {
                chunk_id: ChunkId::new(over_attr.inode_id, 0),
                offset: 0,
                len: 4096,
            })
            .await;
        assert!(
            matches!(r, Err(ZulufsError::ChunkNotFound(_))),
            "uncharged storage chunk of live over.bin must be deleted via DeleteChunkIfSeqLt on EDQUOT close: got {r:?}"
        );
    }
    client_a.unlink(tight_q, "over.bin").await.unwrap();
    let _ = s0.run_graveyard_pass().await.unwrap();

    // Also verify unlinked open writer (`OrphanInode`, `nlink == 0`) retires cleanly on close:
    let (fh_orphan, orphan_attr) = client_a
        .create(tight_q, "orphan_over.bin", 0o644, None)
        .await
        .unwrap();
    assert_eq!(
        client_a
            .pwrite(&fh_orphan, 0, &vec![0xDD; 128 * 1024])
            .await
            .unwrap_err()
            .posix_error_kind(),
        PosixErrorKind::Edquot
    );
    client_a.session().send_heartbeat_once().await.unwrap();
    let hb_guard = client_a.session().suspend_background_heartbeats().await;
    s0.set_dir_quota(SetDirQuotaReq {
        dir_ino: tight_q,
        max_bytes: 0,
        max_inodes: 32,
    })
    .await
    .unwrap();
    client_a
        .pwrite(&fh_orphan, 0, &vec![0xDD; 128 * 1024])
        .await
        .unwrap();
    s0.set_dir_quota(SetDirQuotaReq {
        dir_ino: tight_q,
        max_bytes: 96 * 1024,
        max_inodes: 32,
    })
    .await
    .unwrap();
    assert_eq!(
        s0.getattr(zulufs_common::GetattrReq {
            inode_id: orphan_attr.inode_id
        })
        .await
        .unwrap()
        .attr
        .size,
        0
    );
    drop(hb_guard);
    client_a.unlink(tight_q, "orphan_over.bin").await.unwrap();
    assert!(
        s0.kv()
            .get(
                s0.cfs().state_cf,
                &encode_ino_key(b"R/", orphan_attr.inode_id)
            )
            .await
            .unwrap()
            .is_some()
    );
    let _ = client_a.close(&fh_orphan).await;
    assert!(
        s0.kv()
            .get(
                s0.cfs().state_cf,
                &encode_ino_key(b"R/", orphan_attr.inode_id)
            )
            .await
            .unwrap()
            .is_none()
    );
    let _ = s0.run_graveyard_pass().await.unwrap();
    let inos_after_close = s0.list_inodes().await.unwrap();
    assert!(
        !inos_after_close
            .graveyard_inodes
            .contains(&orphan_attr.inode_id)
            && !inos_after_close.live_inodes.contains(&orphan_attr.inode_id)
    );
    for t in &cluster.targets {
        let r = t
            .read_range(ReadRangeReq {
                chunk_id: ChunkId::new(orphan_attr.inode_id, 0),
                offset: 0,
                len: 4096,
            })
            .await;
        assert!(
            matches!(r, Err(ZulufsError::ChunkNotFound(_))),
            "uncharged storage chunk of retired OrphanInode must be reclaimed: got {r:?}"
        );
    }

    // -------------------------------------------------------------------------
    // 4. Cross-shard `ZulufsClient::seal_and_atomic_rename(&fh, ...)`:
    //    MUST check `CommitWriteBarrier` BEFORE closing `fh.handle_id` on `EDQUOT`,
    //    so `fh` stays open and succeeds cleanly once quota headroom is expanded!
    // -------------------------------------------------------------------------
    let split_q = client_a
        .mkdir(InodeId::ROOT, "split_seal_q", 0o755)
        .await
        .unwrap()
        .inode_id;
    s0.split_dir_subrange(SplitDirSubrangeReq {
        dir_ino: split_q,
        dest_shard: HomeShardId(1),
    })
    .await
    .unwrap();
    s0.set_dir_quota(SetDirQuotaReq {
        dir_ino: split_q,
        max_bytes: 96 * 1024,
        max_inodes: 32,
    })
    .await
    .unwrap();
    let _ = s0.run_outbox_delivery_pass().await.unwrap();

    // `.tmp` hashes to `Shard 1` (`[0x8000..=0xFFFF]`, so `tmp_ino.home_shard() == Shard 1`)
    // while `dst_name` hashes to `Shard 0` (`[0x0000..=0x7FFF]`, cross-shard seal coordinator!).
    let tmp_s1_name = find_name_for_upper_half("ckpt_tmp_s1", true, 0);
    let dst_s0_name = find_name_for_upper_half("ckpt_dst_s0", false, 0);
    let (fh_xseal, xseal_attr) = client_a
        .create(split_q, &tmp_s1_name, 0o644, None)
        .await
        .unwrap();
    assert_eq!(xseal_attr.inode_id.home_shard(), HomeShardId(1));
    let xseal_payload = vec![0x5A; 128 * 1024];
    assert_eq!(
        client_a
            .pwrite(&fh_xseal, 0, &xseal_payload)
            .await
            .unwrap_err()
            .posix_error_kind(),
        PosixErrorKind::Edquot
    );
    client_a.session().send_heartbeat_once().await.unwrap();
    let hb_guard = client_a.session().suspend_background_heartbeats().await;
    s0.set_dir_quota(SetDirQuotaReq {
        dir_ino: split_q,
        max_bytes: 0,
        max_inodes: 32,
    })
    .await
    .unwrap();
    let _ = s0.run_outbox_delivery_pass().await.unwrap();
    client_a.pwrite(&fh_xseal, 0, &xseal_payload).await.unwrap();
    s0.set_dir_quota(SetDirQuotaReq {
        dir_ino: split_q,
        max_bytes: 96 * 1024,
        max_inodes: 32,
    })
    .await
    .unwrap();
    let _ = s0.run_outbox_delivery_pass().await.unwrap();
    assert_eq!(
        s1.getattr(zulufs_common::GetattrReq {
            inode_id: xseal_attr.inode_id
        })
        .await
        .unwrap()
        .attr
        .size,
        0
    );
    drop(hb_guard);

    let xseal_err = client_a
        .seal_and_atomic_rename(&fh_xseal, split_q, &tmp_s1_name, split_q, &dst_s0_name)
        .await
        .expect_err("cross-shard seal_and_atomic_rename over quota must return EDQUOT");
    assert_eq!(xseal_err.posix_error_kind(), PosixErrorKind::Edquot);
    assert_eq!(
        client_a
            .session()
            .get_inode_state(xseal_attr.inode_id)
            .expect("client handle must stay tracked after EDQUOT seal")
            .writer_handles,
        1
    );
    assert_eq!(
        s1.getattr(zulufs_common::GetattrReq {
            inode_id: xseal_attr.inode_id
        })
        .await
        .unwrap()
        .writer_count,
        1,
        "remote home shard must keep writer handle open when cross-shard seal hits EDQUOT"
    );

    // Raise quota on `split_q` and retry `seal_and_atomic_rename` with the SAME `&fh_xseal`!
    s0.set_dir_quota(SetDirQuotaReq {
        dir_ino: split_q,
        max_bytes: 256 * 1024,
        max_inodes: 32,
    })
    .await
    .unwrap();
    let _ = s0.run_outbox_delivery_pass().await.unwrap();
    let sealed_attr = client_a
        .seal_and_atomic_rename(&fh_xseal, split_q, &tmp_s1_name, split_q, &dst_s0_name)
        .await
        .expect("retrying cross-shard seal_and_atomic_rename with preserved handle must succeed");
    assert_eq!(sealed_attr.inode_id, xseal_attr.inode_id);
    assert_eq!(sealed_attr.size, 128 * 1024);
    assert!(
        client_a
            .session()
            .get_inode_state(xseal_attr.inode_id)
            .is_none()
    );
    assert_eq!(
        s1.getattr(zulufs_common::GetattrReq {
            inode_id: xseal_attr.inode_id
        })
        .await
        .unwrap()
        .writer_count,
        0
    );
    assert_eq!(
        client_b
            .pread(sealed_attr.inode_id, 0, xseal_payload.len())
            .await
            .unwrap(),
        xseal_payload
    );

    // -------------------------------------------------------------------------
    // 5. `CheckpointWriter::seal_and_atomic_rename(mut self, ...)`:
    //    on `EDQUOT`, automatically executes `abort()` to close `.tmp` handle,
    //    unlink `.tmp`, release `SessionAgent` handle refcount, and reclaim
    //    uncharged `2 MiB` storage chunks!
    // -------------------------------------------------------------------------
    let ckpt_q = client_a
        .mkdir(InodeId::ROOT, "ckpt_auto_abort_q", 0o755)
        .await
        .unwrap()
        .inode_id;
    s0.set_dir_quota(SetDirQuotaReq {
        dir_ino: ckpt_q,
        max_bytes: 512 * 1024, // 512 KiB < 2 MiB sub-block
        max_inodes: 16,
    })
    .await
    .unwrap();

    let pre_ckpt_err = match client_a
        .create_checkpoint_writer(
            ckpt_q,
            "step_edquot_pre.pt.tmp",
            0o644,
            Some(SUBBLOCK_SIZE_BYTES as u64),
            DEFAULT_CKPT_MAX_IN_FLIGHT_SUBBLOCKS,
        )
        .await
    {
        Ok(_) => panic!(
            "create_checkpoint_writer with 2 MiB expected_size under 512 KiB quota must fail EDQUOT"
        ),
        Err(e) => e,
    };
    assert_eq!(pre_ckpt_err.posix_error_kind(), PosixErrorKind::Edquot);
    let mut pre_cw_none = client_a
        .create_checkpoint_writer(
            ckpt_q,
            "step_edquot_pre_write.pt.tmp",
            0o644,
            None,
            DEFAULT_CKPT_MAX_IN_FLIGHT_SUBBLOCKS,
        )
        .await
        .unwrap();
    let pre_cw_err = pre_cw_none
        .write(&vec![0x7E; SUBBLOCK_SIZE_BYTES])
        .await
        .expect_err(
            "CheckpointWriter::write of 2 MiB under 512 KiB quota must fail EDQUOT pre-write",
        );
    assert_eq!(pre_cw_err.posix_error_kind(), PosixErrorKind::Edquot);
    pre_cw_none.abort().await.unwrap();

    s0.set_dir_quota(SetDirQuotaReq {
        dir_ino: ckpt_q,
        max_bytes: 0,
        max_inodes: 16,
    })
    .await
    .unwrap();
    let mut ckpt_writer = client_a
        .create_checkpoint_writer(
            ckpt_q,
            "step_edquot.pt.tmp",
            0o644,
            Some(SUBBLOCK_SIZE_BYTES as u64),
            DEFAULT_CKPT_MAX_IN_FLIGHT_SUBBLOCKS,
        )
        .await
        .expect("create_checkpoint_writer");
    let ckpt_tmp_ino = ckpt_writer.inode_id();
    ckpt_writer
        .write(&vec![0x7E; SUBBLOCK_SIZE_BYTES])
        .await
        .expect("pipelined 2 MiB sub-block dispatch to storage");
    cluster
        .wait_chunk_committed(ckpt_tmp_ino, 0, SUBBLOCK_SIZE_BYTES as u32)
        .await;
    s0.set_dir_quota(SetDirQuotaReq {
        dir_ino: ckpt_q,
        max_bytes: 512 * 1024,
        max_inodes: 16,
    })
    .await
    .unwrap();

    let ckpt_err = ckpt_writer
        .seal_and_atomic_rename(ckpt_q, "step_edquot.pt")
        .await
        .expect_err("CheckpointWriter::seal_and_atomic_rename over quota must return EDQUOT");
    assert_eq!(ckpt_err.posix_error_kind(), PosixErrorKind::Edquot);

    assert!(
        matches!(
            client_a.lookup(ckpt_q, "step_edquot.pt.tmp").await,
            Err(ZulufsError::EntryNotFound(_))
        ),
        "failed CheckpointWriter::seal_and_atomic_rename must auto-unlink .tmp"
    );
    assert!(
        matches!(
            client_a.lookup(ckpt_q, "step_edquot.pt").await,
            Err(ZulufsError::EntryNotFound(_))
        ),
        "failed CheckpointWriter::seal_and_atomic_rename must not publish destination"
    );
    assert!(
        client_a.session().get_inode_state(ckpt_tmp_ino).is_none(),
        "failed CheckpointWriter::seal_and_atomic_rename must release SessionAgent handle state"
    );
    let ckpt_q_usage = s0
        .get_dir_quota(GetDirQuotaReq { dir_ino: ckpt_q })
        .await
        .unwrap()
        .quota
        .unwrap();
    assert_eq!(ckpt_q_usage.used_bytes, 0);
    assert_eq!(ckpt_q_usage.used_inodes, 0);

    let _ = s0.run_graveyard_pass().await.unwrap();
    let s0_inos = s0.list_inodes().await.unwrap();
    assert!(
        s0.kv()
            .get(s0.cfs().state_cf, &encode_ino_key(b"R/", ckpt_tmp_ino))
            .await
            .unwrap()
            .is_none()
            && !s0_inos.graveyard_inodes.contains(&ckpt_tmp_ino)
            && !s0_inos.live_inodes.contains(&ckpt_tmp_ino),
        "aborted CheckpointWriter .tmp inode must not leak in live, graveyard, or orphan tables"
    );
    for t in &cluster.targets {
        let r = t
            .read_range(ReadRangeReq {
                chunk_id: ChunkId::new(ckpt_tmp_ino, 0),
                offset: 0,
                len: 4096,
            })
            .await;
        assert!(
            matches!(r, Err(ZulufsError::ChunkNotFound(_))),
            "uncharged 2 MiB storage block of aborted CheckpointWriter must be deleted: got {r:?}"
        );
    }

    // `client_a` still holds its original `flock` at the very end of the test!
    client_a
        .flock(lock_attr.inode_id, 42, FlockMode::Unlock, true)
        .await
        .expect("unlock original flock cleanly");
    client_a.close(&fh_lock).await.unwrap();

    client_a.shutdown();
    client_b.shutdown();
    cluster.shutdown().await;
}

/// Regression test covering:
/// 1. `FinishBufferRevoke` committing valid within-quota flushed bytes from `holder_session` when
///    another client's `Truncate`/`Setattr(size)` fails with `EDQUOT`, plus cleaning up
///    `WriteBufferMode::Revoking` when `OpenWrite` fails with a non-`QuotaExceeded` error
///    (`ClientLeaseExpired`) after `BeginBufferRevoke`.
/// 2. Multi-inode `SessionHeartbeat` deduplicating duplicate `(inode_id, observed_truncate_seq)`
///    reports across remote `DirQuota` grants AND surviving remote quota-root shard `TransportClosed`
///    unavailability without dropping healthy-shard `flock` locks or evicting the session.
/// 3. `ZulufsClient::close` releasing both `SessionAgent` and Meta writer handles / `OrphanInode`s
///    even when `flush_local_small_buffer` fails (`ClientLeaseExpired` after a `> 2.5 s` shard hiccup),
///    and `CheckpointWriter` auto-`abort` reclaiming `2 MiB` storage chunks on all 3 CRAQ replicas
///    under `--trash-hours > 0` (`trash_retention_ms > 0`) after local `2.5 s` write-lease expiry.
#[tokio::test]
async fn edquot_revoking_within_quota_commit_remote_root_outage_flush_fail_close_and_trash_ckpt_abort()
 {
    use std::sync::atomic::{AtomicBool, Ordering};
    use zulufs_common::{
        OpenFileReq, PurgeTrashReq, ReportedInodeSize, RpcOpCode, SessionHeartbeatReq,
    };
    use zulufs_transport::{RpcContext, RpcHandler, TcpTransport};

    // Enable delayed Trash (`1 hour`) + `6 s` coordinator grace (`> 2.6 s` client hiccup window).
    let cluster =
        EdquotE2eCluster::start_with_options_and_sweep(6_000, 3_600_000, Duration::from_secs(3600))
            .await;
    let s0 = cluster.meta.namespace_shard(HomeShardId(0)).unwrap();
    let s1 = cluster.meta.namespace_shard(HomeShardId(1)).unwrap();

    // Front Meta with a `TcpTransport` proxy that can selectively block `NsSessionHeartbeat` to
    // expire a client's local `2.5 s` write self-lock without killing its callback listener.
    struct HeartbeatGateProxy {
        fwd_tcp: Arc<TcpTransport>,
        real_ep: EndpointAddr,
        block_heartbeats: AtomicBool,
    }
    impl RpcHandler for HeartbeatGateProxy {
        fn handle_rpc(
            &self,
            ctx: RpcContext,
            payload: bytes::Bytes,
        ) -> std::pin::Pin<
            Box<dyn std::future::Future<Output = zulufs_common::Result<bytes::Bytes>> + Send + '_>,
        > {
            Box::pin(async move {
                if (ctx.header.op_code == RpcOpCode::NsSessionHeartbeat as u16
                    || ctx.header.op_code == RpcOpCode::NsSessionHeartbeatV2 as u16)
                    && self.block_heartbeats.load(Ordering::SeqCst)
                {
                    return Err(ZulufsError::TransportClosed(
                        "injected heartbeat hiccup".into(),
                    ));
                }
                self.fwd_tcp
                    .call_rpc_frame(&self.real_ep, ctx.header, payload, Duration::from_secs(5))
                    .await
            })
        }
    }

    let proxy_tcp = TcpTransport::new();
    let gate = Arc::new(HeartbeatGateProxy {
        fwd_tcp: Arc::clone(&proxy_tcp),
        real_ep: cluster.meta.endpoint().clone(),
        block_heartbeats: AtomicBool::new(false),
    });
    let gated_ep = proxy_tcp
        .bind_and_serve("127.0.0.1:0", Arc::clone(&gate) as _, None)
        .await
        .unwrap();
    cluster
        .meta
        .placement()
        .register_shard(PlacementRegisterShardReq {
            shard_id: HomeShardId(0),
            endpoints: vec![gated_ep.as_str().to_owned()],
        })
        .await
        .unwrap();

    let mut cfg_a = ZulufsClientConfig::new(vec![gated_ep.clone()]);
    cfg_a.heartbeat_interval = Duration::from_millis(100);
    let mut cfg_b = ZulufsClientConfig::new(cluster.meta_addrs.clone());
    cfg_b.heartbeat_interval = Duration::from_millis(100);

    let client_a = ZulufsClient::connect(cfg_a).await.unwrap();
    let client_b = ZulufsClient::connect(cfg_b).await.unwrap();

    // -------------------------------------------------------------------------
    // 1. `FinishBufferRevoke` commits valid within-quota flushed bytes (`16 KiB <= 48 KiB`)
    //    when `client_b`'s `truncate(128 KiB)` fails with `EDQUOT`, and `OpenWrite` with an
    //    evicted session ID (`Z/{sid}`) cleans up `WriteBufferMode::Revoking` on error!
    // -------------------------------------------------------------------------
    let rev_q = client_a
        .mkdir(InodeId::ROOT, "rev_within_q", 0o755)
        .await
        .unwrap()
        .inode_id;
    s0.set_dir_quota(SetDirQuotaReq {
        dir_ino: rev_q,
        max_bytes: 48 * 1024,
        max_inodes: 32,
    })
    .await
    .unwrap();

    let (fh_fit_buf, fit_buf_attr) = client_a
        .create(rev_q, "holder_fits.bin", 0o644, None)
        .await
        .unwrap();
    client_a
        .pwrite(&fh_fit_buf, 0, &vec![0x42; 16 * 1024])
        .await
        .unwrap();

    let trunc_over = client_b
        .truncate(fit_buf_attr.inode_id, 128 * 1024)
        .await
        .expect_err("truncate(128 KiB > 48 KiB) must fail with EDQUOT");
    assert_eq!(trunc_over.posix_error_kind(), PosixErrorKind::Edquot);

    let after_rev_ga = s0
        .getattr(zulufs_common::GetattrReq {
            inode_id: fit_buf_attr.inode_id,
        })
        .await
        .unwrap();
    assert_eq!(
        after_rev_ga.attr.size,
        16 * 1024,
        "FinishBufferRevoke must commit holder_session's valid within-quota 16 KiB flush"
    );
    use zulufs_meta::namespace::types::InodeOpenState;
    let load_write_mode = |ino: InodeId| {
        let s0 = Arc::clone(s0);
        async move {
            let raw = s0
                .kv()
                .get(s0.cfs().state_cf, &encode_ino_key(b"O/", ino))
                .await
                .unwrap()
                .expect("InodeOpenState present");
            zulufs_common::decode_compact::<InodeOpenState>(&raw)
                .unwrap()
                .write_mode
        }
    };
    assert_eq!(
        load_write_mode(fit_buf_attr.inode_id).await,
        WriteBufferMode::DirectUnbuffered
    );
    assert_eq!(
        client_b
            .pread(fit_buf_attr.inode_id, 0, 16 * 1024)
            .await
            .unwrap(),
        vec![0x42; 16 * 1024]
    );
    client_a.close(&fh_fit_buf).await.unwrap();

    // Evict a synthetic session `999_888`, then try `OpenWrite` with `session_id = 999_888` on a
    // fresh `ExclusiveBuffered` file held by `client_a`: `BeginBufferRevoke` runs, `OpenWrite`
    // fails with `ClientLeaseExpired`, and `finish_revoked_buffer_on_error` MUST clear `Revoking`!
    let _ = s0
        .session_heartbeat(SessionHeartbeatReq {
            session_id: 999_888,
            heartbeat_seq: 1,
            callback_endpoint: Some("127.0.0.1:9".into()),
            reported_sizes: Vec::new(),
        })
        .await
        .unwrap();
    s0.raft()
        .client_write(zulufs_meta::MetaRaftRequest {
            proposed_ts_ms: 1,
            payload: zulufs_common::encode_compact(
                &zulufs_meta::namespace::types::NamespaceCmd::ExpireClientSession {
                    session_id: 999_888,
                },
            )
            .unwrap(),
        })
        .await
        .unwrap();

    let (fh_ev_target, ev_target_attr) = client_a
        .create(rev_q, "openwrite_err_cleanup.bin", 0o644, None)
        .await
        .unwrap();
    client_a
        .pwrite(&fh_ev_target, 0, &vec![0x55; 8 * 1024])
        .await
        .unwrap();
    let evicted_open_err = s0
        .open_file(OpenFileReq {
            inode_id: ev_target_attr.inode_id,
            session_id: 999_888,
            handle_id: 1,
            write: true,
            trunc: false,
            callback_endpoint: None,
            expected_size: None,
        })
        .await
        .expect_err("evicted session OpenWrite must return ClientLeaseExpired");
    assert!(matches!(
        evicted_open_err,
        ZulufsError::ClientLeaseExpired {
            session_id: 999_888
        }
    ));
    let ev_target_ga = s0
        .getattr(zulufs_common::GetattrReq {
            inode_id: ev_target_attr.inode_id,
        })
        .await
        .unwrap();
    assert_eq!(
        load_write_mode(ev_target_attr.inode_id).await,
        WriteBufferMode::DirectUnbuffered,
        "failed OpenWrite after BeginBufferRevoke must never leave inode in WriteBufferMode::Revoking"
    );
    assert_eq!(ev_target_ga.attr.size, 8 * 1024);
    client_a.close(&fh_ev_target).await.unwrap();

    // -------------------------------------------------------------------------
    // 2. Multi-inode `SessionHeartbeat` on `Shard 1` with duplicate `inode_id` entries
    //    against remote `Shard 0` `DirQuota`, PLUS remote `Shard 0` unreachable isolation!
    // -------------------------------------------------------------------------
    let remote_q = client_b
        .mkdir(InodeId::ROOT, "remote_hb_q", 0o755)
        .await
        .unwrap()
        .inode_id;
    s0.split_dir_subrange(SplitDirSubrangeReq {
        dir_ino: remote_q,
        dest_shard: HomeShardId(1),
    })
    .await
    .unwrap();
    s0.set_dir_quota(SetDirQuotaReq {
        dir_ino: remote_q,
        max_bytes: 96 * 1024,
        max_inodes: 32,
    })
    .await
    .unwrap();
    let _ = s0.run_outbox_delivery_pass().await.unwrap();

    let dup_fit_nm = find_name_for_upper_half("hb_s1_fit", true, 1);
    let big_over_nm = find_name_for_upper_half("hb_s1_over", true, 2);
    let out_file_nm = find_name_for_upper_half("hb_s1_outage", true, 3);
    let (fh_s1_fit, s1_fit_attr) = client_b
        .create(remote_q, &dup_fit_nm, 0o644, None)
        .await
        .unwrap();
    let (fh_s1_over, s1_over_attr) = client_b
        .create(remote_q, &big_over_nm, 0o644, None)
        .await
        .unwrap();
    let (fh_s1_out, s1_out_attr) = client_b
        .create(remote_q, &out_file_nm, 0o644, None)
        .await
        .unwrap();
    assert_eq!(s1_fit_attr.inode_id.home_shard(), HomeShardId(1));

    // Duplicate entries `(s1_fit, 48 KiB)` + `(s1_fit, 72 KiB)` + over-quota `(s1_over, 160 KiB)`:
    // coalesced delta for `s1_fit` is `72 KiB <= 96 KiB` (NOT `48 + 72 = 120 KiB > 96 KiB`!).
    s1.session_heartbeat(SessionHeartbeatReq {
        session_id: client_b.session().session_id(),
        heartbeat_seq: 777,
        callback_endpoint: None,
        reported_sizes: vec![
            ReportedInodeSize {
                inode_id: s1_over_attr.inode_id,
                size: 160 * 1024,
                observed_truncate_seq: s1_over_attr.truncate_seq,
            },
            ReportedInodeSize {
                inode_id: s1_fit_attr.inode_id,
                size: 48 * 1024,
                observed_truncate_seq: s1_fit_attr.truncate_seq,
            },
            ReportedInodeSize {
                inode_id: s1_fit_attr.inode_id,
                size: 72 * 1024,
                observed_truncate_seq: s1_fit_attr.truncate_seq,
            },
        ],
    })
    .await
    .expect("multi-inode SessionHeartbeat with duplicate inode reports must succeed");
    assert_eq!(
        s1.getattr(zulufs_common::GetattrReq {
            inode_id: s1_fit_attr.inode_id,
        })
        .await
        .unwrap()
        .attr
        .size,
        72 * 1024,
        "coalesced 72 KiB report must acquire remote grant and commit without double-counting"
    );
    assert_eq!(
        s1.getattr(zulufs_common::GetattrReq {
            inode_id: s1_over_attr.inode_id,
        })
        .await
        .unwrap()
        .attr
        .size,
        0
    );

    // Temporarily point `Shard 0` route in Placement to a dead port so `Shard 1` hits
    // `TransportClosed` when trying `acquire_remote_quota_grant` for `s1_out` (`40 KiB > 24 KiB` local grant):
    // `Shard 1` MUST still return `Ok(SessionHeartbeatResp)` and preserve `flock`s on `Shard 1`!
    client_b
        .flock(s1_fit_attr.inode_id, 501, FlockMode::Exclusive, true)
        .await
        .unwrap();
    let dead_ep = "127.0.0.1:1".to_owned();
    cluster
        .meta
        .placement()
        .register_shard(PlacementRegisterShardReq {
            shard_id: HomeShardId(0),
            endpoints: vec![dead_ep],
        })
        .await
        .unwrap();
    s1.session_heartbeat(SessionHeartbeatReq {
        session_id: client_b.session().session_id(),
        heartbeat_seq: 778,
        callback_endpoint: None,
        reported_sizes: vec![ReportedInodeSize {
            inode_id: s1_out_attr.inode_id,
            size: 64 * 1024,
            observed_truncate_seq: s1_out_attr.truncate_seq,
        }],
    })
    .await
    .expect("healthy Shard 1 SessionHeartbeat must survive remote Shard 0 outage");
    // Restore `Shard 0` route in Placement (via `gated_ep` so Section 3 can gate heartbeats):
    cluster
        .meta
        .placement()
        .register_shard(PlacementRegisterShardReq {
            shard_id: HomeShardId(0),
            endpoints: vec![gated_ep.as_str().to_owned()],
        })
        .await
        .unwrap();
    let lock_still_held = client_a
        .flock(s1_fit_attr.inode_id, 502, FlockMode::Exclusive, true)
        .await
        .expect_err("Shard 1 flock must survive remote Shard 0 outage during SessionHeartbeat");
    assert!(matches!(lock_still_held, ZulufsError::LockConflict(_)));
    client_b
        .flock(s1_fit_attr.inode_id, 501, FlockMode::Unlock, true)
        .await
        .unwrap();
    client_b.close(&fh_s1_fit).await.unwrap();
    client_b.close(&fh_s1_over).await.unwrap();
    client_b.close(&fh_s1_out).await.unwrap();

    // -------------------------------------------------------------------------
    // 3. `ZulufsClient::close` handle cleanup on `flush_local_small_buffer` error
    //    AND `CheckpointWriter` auto-`abort` `2 MiB` chunk reclaim under `--trash-hours > 0`
    //    when local `2.5 s` shard write lease expired!
    // -------------------------------------------------------------------------
    let hiccup_dir = client_a
        .mkdir(InodeId::ROOT, "hiccup_trash_dir", 0o755)
        .await
        .unwrap()
        .inode_id;
    let (fh_buf_fail, buf_fail_attr) = client_a
        .create(hiccup_dir, "small_unflushed.bin", 0o644, None)
        .await
        .unwrap();
    client_a
        .pwrite(&fh_buf_fail, 0, &vec![0x77; 4096])
        .await
        .unwrap();

    let mut cw_trash = client_a
        .create_checkpoint_writer(
            hiccup_dir,
            "hiccup_step.pt.tmp",
            0o644,
            Some(SUBBLOCK_SIZE_BYTES as u64),
            DEFAULT_CKPT_MAX_IN_FLIGHT_SUBBLOCKS,
        )
        .await
        .unwrap();
    let cw_trash_ino = cw_trash.inode_id();
    cw_trash
        .write(&vec![0x6B; SUBBLOCK_SIZE_BYTES])
        .await
        .unwrap();

    // Block `client_a` heartbeats for `2.65 s` (`> 2.5 s` client write self-lock, `< 6.0 s` Meta grace):
    gate.block_heartbeats.store(true, Ordering::SeqCst);
    tokio::time::sleep(Duration::from_millis(2_650)).await;
    assert!(
        !client_a.session().is_locally_writable_for(HomeShardId(0)),
        "client_a local 2.5s write self-lock must have expired during heartbeat hiccup"
    );
    // Network recovers right as `client_a` invokes `close(&fh_buf_fail)` and `cw_trash.seal_and_atomic_rename(...)`!
    gate.block_heartbeats.store(false, Ordering::SeqCst);

    let close_lease_err = client_a
        .close(&fh_buf_fail)
        .await
        .expect_err("close flushing buffered_small with expired 2.5s write lease must fail");
    assert!(matches!(
        close_lease_err,
        ZulufsError::ClientLeaseExpired { .. }
    ));
    assert!(
        client_a
            .session()
            .get_inode_state(buf_fail_attr.inode_id)
            .is_none(),
        "close must release SessionAgent handle state even when flush_local_small_buffer fails"
    );
    assert_eq!(
        s0.getattr(zulufs_common::GetattrReq {
            inode_id: buf_fail_attr.inode_id,
        })
        .await
        .unwrap()
        .writer_count,
        0,
        "close must release Meta writer_handles even when flush_local_small_buffer fails"
    );

    // Block heartbeats again briefly so `cw_trash.seal_and_atomic_rename` sees `!is_locally_writable_for`,
    // then unblock immediately as `seal_and_atomic_rename` triggers `self.abort().await`!
    gate.block_heartbeats.store(true, Ordering::SeqCst);
    while client_a.session().is_locally_writable_for(HomeShardId(0)) {
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    gate.block_heartbeats.store(false, Ordering::SeqCst);

    let cw_err = cw_trash
        .seal_and_atomic_rename(hiccup_dir, "hiccup_step.pt")
        .await
        .expect_err("seal_and_atomic_rename with expired 2.5s self-lock must fail and auto-abort");
    assert!(matches!(cw_err, ZulufsError::ClientLeaseExpired { .. }));
    assert!(
        client_a.session().get_inode_state(cw_trash_ino).is_none(),
        "auto-aborted CheckpointWriter must release SessionAgent state"
    );

    // `.tmp` was moved into Trash (`--trash-hours > 0`), AND `NsTruncate(0)` before `NsCloseFile`
    // MUST already have staged `DeleteChunkIfSeqLt` for the `2 MiB` storage chunk!
    let _ = s0.run_graveyard_pass().await.unwrap();
    for t in &cluster.targets {
        let r = t
            .read_range(ReadRangeReq {
                chunk_id: ChunkId::new(cw_trash_ino, 0),
                offset: 0,
                len: 4096,
            })
            .await;
        assert!(
            matches!(r, Err(ZulufsError::ChunkNotFound(_))),
            "aborted CheckpointWriter 2 MiB chunk must NOT leak under --trash-hours > 0 after 2.5s lease hiccup: got {r:?}"
        );
    }
    // Even after purging Trash + Graveyard, `0` leaked chunks or inodes remain:
    let trash_items = s0.list_trash().await.unwrap().items;
    for tr in trash_items {
        let _ = s0
            .purge_trash(PurgeTrashReq {
                op_id: Some(tr.op_id),
            })
            .await
            .unwrap();
    }
    let _ = s0.run_graveyard_pass().await.unwrap();

    client_a.shutdown();
    client_b.shutdown();
    proxy_tcp.shutdown();
    cluster.shutdown().await;
}

/// Regression test verifying Codex P2 & Cycle 1 client invariants:
/// 1. Small buffered write (`<= 64 KiB`) reserving/writing chunk 0 then failing
///    `CommitWriteBarrier` (`EDQUOT`) sends `NsCloseFilePendingTrim` on `close()`, sets
///    `crashed_writer_pending_trim`, trims `alloc_map` and deletes chunk 0 during `run_graveyard_pass`.
/// 2. Sibling reader + failed close with `NsGetattr` failure clears both `persisted_size == 0`
///    and `attr.size == 0` without clobbering a concurrent `open_write`.
/// 3. Remote quota-root shard outage during `close_file` closes server writer handle (`writer_count == 0`).
/// 4. `CheckpointWriter::flush_chain` barrier error poisons writer and reverts `persisted_size`,
///    and `abort()` sends `NsCloseFilePendingTrim` when `NsTruncate(0)` fails.
#[tokio::test]
async fn failed_small_buffer_flush_close_schedules_pending_trim_reader_clamp_and_remote_quota_outage()
 {
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use zulufs_common::{CloseFileReq, RpcOpCode};
    use zulufs_transport::{RpcContext, RpcHandler, TcpTransport};

    struct SelectiveFaultProxy {
        fwd: Arc<TcpTransport>,
        real_ep: EndpointAddr,
        fail_getattr: AtomicBool,
        fail_truncate: AtomicBool,
        fail_barrier: AtomicBool,
        fail_acquire_quota_grant: AtomicBool,
        saw_close_pending_trim: AtomicUsize,
    }
    impl RpcHandler for SelectiveFaultProxy {
        fn handle_rpc(
            &self,
            ctx: RpcContext,
            payload: bytes::Bytes,
        ) -> std::pin::Pin<
            Box<dyn std::future::Future<Output = zulufs_common::Result<bytes::Bytes>> + Send + '_>,
        > {
            Box::pin(async move {
                if ctx.header.op_code == RpcOpCode::NsCloseFilePendingTrim as u16 {
                    self.saw_close_pending_trim.fetch_add(1, Ordering::SeqCst);
                }
                if ctx.header.op_code == RpcOpCode::NsAcquireQuotaGrant as u16
                    && self.fail_acquire_quota_grant.load(Ordering::SeqCst)
                {
                    return Err(ZulufsError::TransportClosed(
                        "injected shard 0 outage".into(),
                    ));
                }
                if ctx.header.op_code == RpcOpCode::NsGetattr as u16
                    && self.fail_getattr.load(Ordering::SeqCst)
                {
                    return Err(ZulufsError::TransportClosed(
                        "injected getattr failure".into(),
                    ));
                }
                if ctx.header.op_code == RpcOpCode::NsTruncate as u16
                    && self.fail_truncate.load(Ordering::SeqCst)
                {
                    return Err(ZulufsError::TransportClosed(
                        "injected truncate failure".into(),
                    ));
                }
                if ctx.header.op_code == RpcOpCode::NsCommitWriteBarrier as u16
                    && self.fail_barrier.load(Ordering::SeqCst)
                {
                    return Err(ZulufsError::TransportClosed(
                        "injected barrier failure".into(),
                    ));
                }
                self.fwd
                    .call_rpc_frame(&self.real_ep, ctx.header, payload, Duration::from_secs(5))
                    .await
            })
        }
    }

    // Enable delayed Trash (`1 hour`) so Part 4 proves chunk 0 is reclaimed via
    // `NsCloseFilePendingTrim` even while `.tmp` remains in Trash (`nlink == 1`).
    let cluster =
        EdquotE2eCluster::start_with_options_and_sweep(5_000, 3_600_000, Duration::from_secs(3600))
            .await;
    let s0 = cluster.meta.namespace_shard(HomeShardId(0)).unwrap();
    let s1 = cluster.meta.namespace_shard(HomeShardId(1)).unwrap();

    let proxy_tcp = TcpTransport::new();
    let proxy = Arc::new(SelectiveFaultProxy {
        fwd: Arc::clone(&proxy_tcp),
        real_ep: cluster.meta_addrs[0].clone(),
        fail_getattr: AtomicBool::new(false),
        fail_truncate: AtomicBool::new(false),
        fail_barrier: AtomicBool::new(false),
        fail_acquire_quota_grant: AtomicBool::new(false),
        saw_close_pending_trim: AtomicUsize::new(0),
    });
    let proxy_ep = proxy_tcp
        .bind_and_serve("127.0.0.1:0", proxy.clone(), None)
        .await
        .unwrap();
    for &sh in &[HomeShardId(0), HomeShardId(1)] {
        cluster
            .meta
            .placement()
            .register_shard(PlacementRegisterShardReq {
                shard_id: sh,
                endpoints: vec![proxy_ep.as_str().to_owned()],
            })
            .await
            .unwrap();
    }

    let mut cfg = ZulufsClientConfig::new(vec![proxy_ep.clone()]);
    cfg.heartbeat_interval = Duration::from_millis(120);
    let client = ZulufsClient::connect(cfg).await.expect("connect client");

    // 1) Small buffered write (`<= 64 KiB`) + `EDQUOT` on `close()` (`NsCloseFile`)
    //    trims `alloc_map` and reclaims chunk 0 during `run_graveyard_pass`.
    let q_small = client
        .mkdir(InodeId::ROOT, "q_small_pending_trim", 0o755)
        .await
        .unwrap()
        .inode_id;
    s0.set_dir_quota(SetDirQuotaReq {
        dir_ino: q_small,
        max_bytes: 16 * 1024,
        max_inodes: 16,
    })
    .await
    .unwrap();
    let (fh_small, small_attr) = client
        .create(q_small, "small_trim.bin", 0o644, None)
        .await
        .unwrap();
    client
        .pwrite(&fh_small, 0, &vec![0xAB; 32 * 1024])
        .await
        .unwrap();
    let close_err = client
        .close(&fh_small)
        .await
        .expect_err("small buffered write > quota must fail close with EDQUOT");
    assert_eq!(close_err.posix_error_kind(), PosixErrorKind::Edquot);
    let _ = s0.run_graveyard_pass().await.unwrap();
    for t in &cluster.targets {
        let r = t
            .read_range(ReadRangeReq {
                chunk_id: ChunkId::new(small_attr.inode_id, 0),
                offset: 0,
                len: 4096,
            })
            .await;
        assert!(
            matches!(r, Err(ZulufsError::ChunkNotFound(_))),
            "chunk 0 of failed small-buffer close must be trimmed and deleted: got {r:?}"
        );
    }

    // 2) Sibling reader + failed close with `NsGetattr` failure clears `persisted_size == 0`
    //    and `attr.size == 0`, without clobbering a concurrent `open_write`.
    let (fh_w, rw_attr) = client
        .create(q_small, "reader_clamp.bin", 0o644, None)
        .await
        .unwrap();
    client
        .pwrite(&fh_w, 0, &vec![0xCD; 32 * 1024])
        .await
        .unwrap();
    let (fh_r, _) = client
        .open(rw_attr.inode_id, false, false, None)
        .await
        .unwrap();
    proxy.fail_getattr.store(true, Ordering::SeqCst);
    let _ = client.close(&fh_w).await.unwrap_err();
    proxy.fail_getattr.store(false, Ordering::SeqCst);
    let st_after_clamp = client
        .session()
        .get_inode_state(rw_attr.inode_id)
        .expect("sibling reader must keep inode state alive");
    assert_eq!(st_after_clamp.persisted_size, 0);
    assert_eq!(st_after_clamp.attr.size, 0);
    client.close(&fh_r).await.unwrap();

    // 3) Remote quota-root shard outage during `close_file` still closes server writer handle (`writer_count == 0`).
    let q_remote = s0
        .mkdir(zulufs_common::MkdirReq {
            parent: InodeId::ROOT,
            name: "q_remote_outage".into(),
            mode: 0o755,
            uid: 0,
            gid: 0,
        })
        .await
        .unwrap()
        .attr
        .inode_id;
    s0.set_dir_quota(SetDirQuotaReq {
        dir_ino: q_remote,
        max_bytes: 128 * 1024,
        max_inodes: 16,
    })
    .await
    .unwrap();
    s0.pre_shard_dir(zulufs_common::PreShardDirReq {
        dir_ino: q_remote,
        shard_ids: vec![HomeShardId(1)],
    })
    .await
    .unwrap();
    let rf = s1
        .create(zulufs_common::CreateReq {
            parent: q_remote,
            name: "remote_close.bin".into(),
            mode: 0o644,
            uid: 0,
            gid: 0,
            session_id: 4242,
            handle_id: 1,
            callback_endpoint: None,
            expected_size: None,
            alloc_view_id: 1,
        })
        .await
        .unwrap()
        .attr;
    proxy.fail_acquire_quota_grant.store(true, Ordering::SeqCst);
    let outage_err = s1
        .close_file(CloseFileReq {
            inode_id: rf.inode_id,
            session_id: 4242,
            handle_id: 1,
            write: true,
            final_size: Some(96 * 1024),
            observed_truncate_seq: rf.truncate_seq,
        })
        .await
        .expect_err("close_file requiring remote quota grant during shard 0 outage must fail");
    proxy
        .fail_acquire_quota_grant
        .store(false, Ordering::SeqCst);
    assert!(
        matches!(outage_err, ZulufsError::TransportClosed(_)),
        "expected TransportClosed during shard 0 outage, got {outage_err:?}"
    );
    assert_eq!(
        s1.getattr(zulufs_common::GetattrReq {
            inode_id: rf.inode_id,
        })
        .await
        .unwrap()
        .writer_count,
        0,
        "remote quota-root outage during close_file must still close server writer handle"
    );

    // 4) `CheckpointWriter::flush_chain` barrier error poisons writer & reverts `persisted_size`,
    //    and `abort()` sends `NsCloseFilePendingTrim` when `NsTruncate(0)` fails under Trash.
    let ckpt_dir = client
        .mkdir(InodeId::ROOT, "ckpt_pending_trim", 0o755)
        .await
        .unwrap()
        .inode_id;
    let mut cw = client
        .create_checkpoint_writer(
            ckpt_dir,
            "fail_barrier.pt.tmp",
            0o644,
            Some(SUBBLOCK_SIZE_BYTES as u64),
            DEFAULT_CKPT_MAX_IN_FLIGHT_SUBBLOCKS,
        )
        .await
        .unwrap();
    let cw_ino = cw.inode_id();
    cw.write(&vec![0xEF; SUBBLOCK_SIZE_BYTES]).await.unwrap();
    proxy.fail_barrier.store(true, Ordering::SeqCst);
    let flush_err = cw
        .flush_chain()
        .await
        .expect_err("injected barrier failure must fail flush_chain");
    proxy.fail_barrier.store(false, Ordering::SeqCst);
    assert!(matches!(flush_err, ZulufsError::TransportClosed(_)));
    assert_eq!(
        client
            .session()
            .get_inode_state(cw_ino)
            .expect("inode state remains tracked until abort")
            .persisted_size,
        0,
        "failed flush_chain barrier must revert persisted_size"
    );
    assert!(
        cw.write(&[1u8; 16]).await.is_err(),
        "failed flush_chain barrier must poison CheckpointWriter"
    );

    let prev_pending = proxy.saw_close_pending_trim.load(Ordering::SeqCst);
    proxy.fail_truncate.store(true, Ordering::SeqCst);
    let _ = cw.abort().await;
    proxy.fail_truncate.store(false, Ordering::SeqCst);
    assert!(
        proxy.saw_close_pending_trim.load(Ordering::SeqCst) > prev_pending,
        "CheckpointWriter::abort() with failed NsTruncate(0) must send NsCloseFilePendingTrim"
    );
    assert!(
        client.session().get_inode_state(cw_ino).is_none(),
        "aborted CheckpointWriter must release SessionAgent state"
    );
    assert!(
        s0.list_trash()
            .await
            .unwrap()
            .items
            .iter()
            .any(|t| t.inode_id == cw_ino),
        "aborted .tmp must still sit in delayed Trash so chunk reclamation proves pending trim worked"
    );
    let _ = s0.run_graveyard_pass().await.unwrap();
    for t in &cluster.targets {
        let r = t
            .read_range(ReadRangeReq {
                chunk_id: ChunkId::new(cw_ino, 0),
                offset: 0,
                len: 4096,
            })
            .await;
        assert!(
            matches!(r, Err(ZulufsError::ChunkNotFound(_))),
            "chunk 0 of CheckpointWriter with failed NsTruncate(0) must be trimmed/deleted: got {r:?}"
        );
    }

    client.shutdown();
    proxy_tcp.shutdown();
    cluster.shutdown().await;
}

/// Regression test for PR #29 Codex P1 (`ckpt_writer.rs`): `CheckpointWriter::abort()` MUST NOT
/// issue `NsTruncate(0)` and destroy committed data reachable through a surviving hard link under
/// either immediate deletion (`trash_retention_ms == 0`) or delayed Trash (`trash_retention_ms > 0`),
/// while still trimming/deleting uncommitted tail chunks beyond committed `attr.size`.
#[tokio::test]
async fn checkpoint_abort_preserves_surviving_hard_link_under_zero_and_delayed_trash() {
    for trash_retention_ms in [0u64, 3_600_000u64] {
        let cluster = EdquotE2eCluster::start_with_options_and_sweep(
            5_000,
            trash_retention_ms,
            Duration::from_secs(3600),
        )
        .await;
        let s0 = cluster.meta.namespace_shard(HomeShardId(0)).unwrap();
        let mut cfg = ZulufsClientConfig::new(cluster.meta_addrs.clone());
        cfg.heartbeat_interval = Duration::from_millis(100);
        let client = ZulufsClient::connect(cfg).await.unwrap();

        let dir = client
            .mkdir(InodeId::ROOT, "hl_ckpt_dir", 0o755)
            .await
            .unwrap()
            .inode_id;
        let mut cw = client
            .create_checkpoint_writer(
                dir,
                "ckpt.tmp",
                0o644,
                Some((2 * SUBBLOCK_SIZE_BYTES) as u64),
                DEFAULT_CKPT_MAX_IN_FLIGHT_SUBBLOCKS,
            )
            .await
            .unwrap();
        let ino = cw.inode_id();
        let committed_data = vec![0x4Du8; SUBBLOCK_SIZE_BYTES];
        cw.write(&committed_data).await.unwrap();
        cw.flush_chain().await.unwrap();

        // Create a surviving hard link to the `.tmp` inode before writing extra uncommitted bytes
        // into a reserved tail chunk (`chunk 1`) and aborting the writer!
        client.link(ino, dir, "live.ckpt").await.unwrap();
        // Manually reserve chunk 1 and write extra uncommitted bytes so we prove abort trims chunk 1
        // without truncating committed data visible through `live.ckpt`.
        let _ = s0
            .reserve_chunks(zulufs_common::ReserveChunksReq {
                inode_id: ino,
                target_chunk_idx: 1,
                sparse: false,
            })
            .await
            .unwrap();
        cw.write(&vec![0x99u8; SUBBLOCK_SIZE_BYTES]).await.unwrap();
        cw.abort().await.unwrap();

        let live_attr = client.lookup(dir, "live.ckpt").await.unwrap();
        assert_eq!(live_attr.inode_id, ino);
        assert_eq!(
            live_attr.size, SUBBLOCK_SIZE_BYTES as u64,
            "abort() with surviving hard link must preserve committed 2 MiB size (trash_retention_ms={trash_retention_ms})"
        );
        let read_back = client.pread(ino, 0, SUBBLOCK_SIZE_BYTES).await.unwrap();
        assert_eq!(
            read_back, committed_data,
            "abort() with surviving hard link must preserve exact committed bytes (trash_retention_ms={trash_retention_ms})"
        );

        let _ = s0.run_graveyard_pass().await.unwrap();
        let ga_after = s0
            .getattr(zulufs_common::GetattrReq { inode_id: ino })
            .await
            .unwrap();
        assert_eq!(
            ga_after.alloc_map.reserved_upper_bound(),
            1,
            "uncommitted reserved chunk 1 must be trimmed after abort() (trash_retention_ms={trash_retention_ms})"
        );
        for t in &cluster.targets {
            let r = t
                .read_range(ReadRangeReq {
                    chunk_id: ChunkId::new(ino, 1),
                    offset: 0,
                    len: 4096,
                })
                .await;
            assert!(
                matches!(r, Err(ZulufsError::ChunkNotFound(_))),
                "uncommitted chunk 1 must be deleted on storage: got {r:?}"
            );
        }

        client.shutdown();
        cluster.shutdown().await;
    }
}

/// Regression test for PR #29 Codex P2 (`lib.rs` / `session_agent.rs` / `fsm_leases.rs`):
/// 1. Transient `TransportClosed` on `NsCloseFile` queues a `PendingClose` while releasing local
///    handle state; once the fault clears and heartbeat runs, dirty `final_size` commits,
///    `writer_count` drops to `0`, and unlinked `OrphanInode`s retire and reclaim chunks.
/// 2. Replaying `CloseFile` for an already-closed `(session_id, handle_id)` with a larger
///    `final_size` is strictly idempotent and does NOT inflate `attr.size`.
#[tokio::test]
async fn failed_close_reconciles_in_background_and_replay_is_idempotent() {
    use std::sync::atomic::{AtomicBool, Ordering};
    use zulufs_common::{CloseFileReq, RpcOpCode};
    use zulufs_transport::{RpcContext, RpcHandler, TcpTransport};

    struct CloseFaultProxy {
        fwd: Arc<TcpTransport>,
        real_ep: EndpointAddr,
        fail_close: AtomicBool,
    }
    impl RpcHandler for CloseFaultProxy {
        fn handle_rpc(
            &self,
            ctx: RpcContext,
            payload: bytes::Bytes,
        ) -> std::pin::Pin<
            Box<dyn std::future::Future<Output = zulufs_common::Result<bytes::Bytes>> + Send + '_>,
        > {
            Box::pin(async move {
                if (ctx.header.op_code == RpcOpCode::NsCloseFile as u16
                    || ctx.header.op_code == RpcOpCode::NsCloseFilePendingTrim as u16)
                    && self.fail_close.load(Ordering::SeqCst)
                {
                    return Err(ZulufsError::TransportClosed(
                        "injected close failure".into(),
                    ));
                }
                self.fwd
                    .call_rpc_frame(&self.real_ep, ctx.header, payload, Duration::from_secs(5))
                    .await
            })
        }
    }

    let cluster =
        EdquotE2eCluster::start_with_options_and_sweep(5_000, 0, Duration::from_secs(3600)).await;
    let s0 = cluster.meta.namespace_shard(HomeShardId(0)).unwrap();

    let proxy_tcp = TcpTransport::new();
    let proxy = Arc::new(CloseFaultProxy {
        fwd: Arc::clone(&proxy_tcp),
        real_ep: cluster.meta_addrs[0].clone(),
        fail_close: AtomicBool::new(false),
    });
    let proxy_ep = proxy_tcp
        .bind_and_serve("127.0.0.1:0", proxy.clone(), None)
        .await
        .unwrap();
    cluster
        .meta
        .placement()
        .register_shard(PlacementRegisterShardReq {
            shard_id: HomeShardId(0),
            endpoints: vec![proxy_ep.as_str().to_owned()],
        })
        .await
        .unwrap();

    let mut cfg = ZulufsClientConfig::new(vec![proxy_ep.clone()]);
    cfg.heartbeat_interval = Duration::from_millis(80);
    let client = ZulufsClient::connect(cfg).await.unwrap();

    let dir = client
        .mkdir(InodeId::ROOT, "pending_close_dir", 0o755)
        .await
        .unwrap()
        .inode_id;

    // (a) Dirty writer handle whose close fails with `TransportClosed`.
    let (fh_dirty, dirty_attr) = client
        .create(dir, "dirty_close.bin", 0o644, None)
        .await
        .unwrap();
    let dirty_bytes = vec![0x33u8; 24 * 1024];
    client.pwrite(&fh_dirty, 0, &dirty_bytes).await.unwrap();

    // (b) Unlinked `OrphanInode` (`nlink == 0`) whose close fails with `TransportClosed`.
    let (fh_orphan, orphan_attr) = client
        .create(dir, "orphan_close.bin", 0o644, None)
        .await
        .unwrap();
    client
        .pwrite(&fh_orphan, 0, &vec![0x77u8; 128 * 1024])
        .await
        .unwrap();
    client.unlink(dir, "orphan_close.bin").await.unwrap();

    proxy.fail_close.store(true, Ordering::SeqCst);
    let err_dirty = client.close(&fh_dirty).await.unwrap_err();
    assert!(matches!(err_dirty, ZulufsError::TransportClosed(_)));
    let err_orphan = client.close(&fh_orphan).await.unwrap_err();
    assert!(matches!(err_orphan, ZulufsError::TransportClosed(_)));

    assert!(
        client
            .session()
            .get_inode_state(dirty_attr.inode_id)
            .is_none()
    );
    assert!(
        client
            .session()
            .get_inode_state(orphan_attr.inode_id)
            .is_none()
    );
    assert_eq!(client.session().pending_close_count(), 2);

    // Clear fault and wait for heartbeat reconciliation.
    proxy.fail_close.store(false, Ordering::SeqCst);
    let deadline = Instant::now() + Duration::from_secs(3);
    while client.session().pending_close_count() > 0 {
        assert!(
            Instant::now() < deadline,
            "pending closes must drain via heartbeat reconciliation"
        );
        tokio::time::sleep(Duration::from_millis(30)).await;
    }

    let dirty_ga = s0
        .getattr(zulufs_common::GetattrReq {
            inode_id: dirty_attr.inode_id,
        })
        .await
        .unwrap();
    assert_eq!(dirty_ga.writer_count, 0);
    assert_eq!(dirty_ga.attr.size, dirty_bytes.len() as u64);

    assert!(
        s0.kv()
            .get(
                s0.cfs().state_cf,
                &encode_ino_key(b"R/", orphan_attr.inode_id)
            )
            .await
            .unwrap()
            .is_none(),
        "OrphanInode must retire to GraveyardInode after background close reconciliation"
    );
    let _ = s0.run_graveyard_pass().await.unwrap();
    for t in &cluster.targets {
        let r = t
            .read_range(ReadRangeReq {
                chunk_id: ChunkId::new(orphan_attr.inode_id, 0),
                offset: 0,
                len: 4096,
            })
            .await;
        assert!(matches!(r, Err(ZulufsError::ChunkNotFound(_))));
    }

    // Replaying `CloseFile` for an already-closed `(session_id, handle_id)` with larger `final_size`
    // MUST be a no-op and must NOT inflate `attr.size`.
    s0.close_file(CloseFileReq {
        inode_id: dirty_attr.inode_id,
        session_id: client.session().session_id(),
        handle_id: fh_dirty.handle_id,
        write: true,
        final_size: Some(dirty_bytes.len() as u64 + 65_536),
        observed_truncate_seq: dirty_ga.attr.truncate_seq,
    })
    .await
    .unwrap();
    let dirty_ga_after_replay = s0
        .getattr(zulufs_common::GetattrReq {
            inode_id: dirty_attr.inode_id,
        })
        .await
        .unwrap();
    assert_eq!(
        dirty_ga_after_replay.attr.size,
        dirty_bytes.len() as u64,
        "replayed CloseFile for already-closed handle must not advance attr.size"
    );

    client.shutdown();
    proxy_tcp.shutdown();
    cluster.shutdown().await;
}

/// Verifies `PRRT_kwDOWc4Yj87KXsrl`: when a checkpoint's temporary dentry is unlinked and reused
/// by another file or directory while the `CheckpointWriter` remains open, neither a failed
/// `seal_and_atomic_rename()` (which automatically calls `abort()`) nor an explicit `abort()`
/// removes the replacement dentry, while the aborted writer's open handle is still cleanly closed.
#[tokio::test]
async fn checkpoint_abort_and_failed_finish_never_unlink_replaced_tmp_name() {
    use zulufs_kv::KvEngine;
    use zulufs_meta::namespace::types::encode_ino_key;

    let cluster =
        EdquotE2eCluster::start_with_options_and_sweep(5_000, 0, Duration::from_secs(3600)).await;
    let s0 = cluster.meta.namespace_shard(HomeShardId(0)).unwrap();
    let cfg = ZulufsClientConfig::new(cluster.meta_addrs.clone());
    let client = ZulufsClient::connect(cfg).await.unwrap();

    let dir = client
        .mkdir(InodeId::ROOT, "ckpt_guard_dir", 0o755)
        .await
        .unwrap()
        .inode_id;

    // 1. Replace `ckpt_guard.tmp` with a new file; failed `seal_and_atomic_rename()` must leave
    //    the replacement file and its data intact.
    let mut cw_file = client
        .create_checkpoint_writer(
            dir,
            "ckpt_guard.tmp",
            0o644,
            Some(64 * 1024),
            DEFAULT_CKPT_MAX_IN_FLIGHT_SUBBLOCKS,
        )
        .await
        .unwrap();
    let old_file_ino = cw_file.inode_id();
    cw_file.write(b"stale-checkpoint-data").await.unwrap();

    client.unlink(dir, "ckpt_guard.tmp").await.unwrap();
    let (repl_fh, repl_attr) = client
        .create(dir, "ckpt_guard.tmp", 0o644, None)
        .await
        .unwrap();
    assert_ne!(repl_attr.inode_id, old_file_ino);
    let repl_payload = b"REPLACEMENT_FILE_DATA";
    client.pwrite(&repl_fh, 0, repl_payload).await.unwrap();
    client.close(&repl_fh).await.unwrap();

    let _finish_err = cw_file
        .seal_and_atomic_rename(dir, "final.ckpt")
        .await
        .expect_err("seal_and_atomic_rename must fail when tmp dentry was replaced");
    let after_file_attr = client
        .lookup(dir, "ckpt_guard.tmp")
        .await
        .expect("replacement file at ckpt_guard.tmp must NOT be unlinked by automatic abort");
    assert_eq!(after_file_attr.inode_id, repl_attr.inode_id);
    let read_back = client
        .pread(repl_attr.inode_id, 0, repl_payload.len())
        .await
        .unwrap();
    assert_eq!(read_back.as_slice(), repl_payload);
    let old_file_open: zulufs_meta::namespace::types::InodeOpenState =
        zulufs_common::decode_compact(
            &s0.kv()
                .get(s0.cfs().state_cf, &encode_ino_key(b"O/", old_file_ino))
                .await
                .unwrap()
                .unwrap(),
        )
        .unwrap();
    assert!(
        !old_file_open.has_any_open(),
        "aborted writer inode must have zero open handles on server"
    );
    assert!(
        s0.kv()
            .get(s0.cfs().state_cf, &encode_ino_key(b"R/", old_file_ino))
            .await
            .unwrap()
            .is_none(),
        "aborted unlinked writer inode must retire from OrphanInode to GraveyardInode"
    );

    // 2. Replace `ckpt_guard_dir.tmp` with a directory; explicit `abort()` must succeed cleanly
    //    without touching the replacement directory and still close the writer's open handle.
    let mut cw_dir = client
        .create_checkpoint_writer(
            dir,
            "ckpt_guard_dir.tmp",
            0o644,
            Some(64 * 1024),
            DEFAULT_CKPT_MAX_IN_FLIGHT_SUBBLOCKS,
        )
        .await
        .unwrap();
    let old_dir_ino = cw_dir.inode_id();
    cw_dir.write(b"stale-checkpoint-dir-data").await.unwrap();

    client.unlink(dir, "ckpt_guard_dir.tmp").await.unwrap();
    let repl_dir_attr = client
        .mkdir(dir, "ckpt_guard_dir.tmp", 0o755)
        .await
        .unwrap();
    assert_ne!(repl_dir_attr.inode_id, old_dir_ino);

    cw_dir
        .abort()
        .await
        .expect("abort() must succeed cleanly when tmp dentry was replaced by a directory");
    let after_dir_attr = client
        .lookup(dir, "ckpt_guard_dir.tmp")
        .await
        .expect("replacement directory at ckpt_guard_dir.tmp must remain intact");
    assert_eq!(after_dir_attr.inode_id, repl_dir_attr.inode_id);
    assert_eq!(after_dir_attr.file_type, zulufs_common::FileType::Directory);
    let old_dir_open: zulufs_meta::namespace::types::InodeOpenState =
        zulufs_common::decode_compact(
            &s0.kv()
                .get(s0.cfs().state_cf, &encode_ino_key(b"O/", old_dir_ino))
                .await
                .unwrap()
                .unwrap(),
        )
        .unwrap();
    assert!(
        !old_dir_open.has_any_open(),
        "aborted writer inode must have zero open handles on server"
    );
    assert!(
        s0.kv()
            .get(s0.cfs().state_cf, &encode_ino_key(b"R/", old_dir_ino))
            .await
            .unwrap()
            .is_none(),
        "aborted unlinked writer inode must retire from OrphanInode to GraveyardInode"
    );

    client.shutdown();
    cluster.shutdown().await;
}

/// Cycle 12 regression (`PRRT_kwDOWc4Yj87Kcp8M`):
/// Verifies that an over-quota writer is fenced directly by `SessionHeartbeatResp::over_quota_inodes`
/// (blocking further client `pwrite` and server `ReserveChunks` while keeping unrelated handles and
/// `flock`s alive), that fresh files inside tight quota directories cannot reserve chunks past
/// `max_bytes`, and that `truncate(0)` unfences the handle cleanly for within-quota writes.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cycle12_over_quota_heartbeat_fences_pwrite_and_server_reserve_chunks() {
    let cluster =
        EdquotE2eCluster::start_with_options_and_sweep(5_000, 0, Duration::from_secs(3600)).await;
    let s0 = cluster.meta.namespace_shard(HomeShardId(0)).unwrap();

    let mut cfg_a = ZulufsClientConfig::new(cluster.meta_addrs.clone());
    cfg_a.heartbeat_interval = Duration::from_millis(80);
    let client_a = ZulufsClient::connect(cfg_a).await.unwrap();
    let mut cfg_b = ZulufsClientConfig::new(cluster.meta_addrs.clone());
    cfg_b.heartbeat_interval = Duration::from_millis(80);
    let client_b = ZulufsClient::connect(cfg_b).await.unwrap();

    let tight_q = client_a
        .mkdir(InodeId::ROOT, "c12_tight_q", 0o755)
        .await
        .unwrap()
        .inode_id;
    let healthy_d = client_a
        .mkdir(InodeId::ROOT, "c12_healthy", 0o755)
        .await
        .unwrap()
        .inode_id;
    s0.set_dir_quota(SetDirQuotaReq {
        dir_ino: tight_q,
        max_bytes: 96 * 1024,
        max_inodes: 16,
    })
    .await
    .unwrap();

    let (fh_lock, lock_attr) = client_a
        .create(healthy_d, "lock.bin", 0o644, None)
        .await
        .unwrap();
    client_a
        .flock(lock_attr.inode_id, 7, FlockMode::Exclusive, true)
        .await
        .unwrap();

    let (fh_good, good_attr) = client_a
        .create(healthy_d, "good.bin", 0o644, None)
        .await
        .unwrap();
    let (fh_over, over_attr) = client_a
        .create(tight_q, "over.bin", 0o644, None)
        .await
        .unwrap();
    let (fh_fresh, fresh_attr) = client_a
        .create(tight_q, "fresh.bin", 0o644, None)
        .await
        .unwrap();

    // Fresh file inside tight_q (96 KiB) cannot reserve chunk 1 (>= 64 MiB) even before any heartbeat.
    let fresh_res_err = s0
        .reserve_chunks(zulufs_common::ReserveChunksReq {
            inode_id: fresh_attr.inode_id,
            target_chunk_idx: 1,
            sparse: false,
        })
        .await
        .expect_err("fresh tight-quota inode must reject ReserveChunks past max_bytes");
    assert_eq!(fresh_res_err.posix_error_kind(), PosixErrorKind::Edquot);

    // Cycle 28: pre-write paid_byte_limit blocks 128 KiB write under 96 KiB quota before storage I/O.
    let pre_err = client_a
        .pwrite(&fh_over, 0, &vec![0xAB; 128 * 1024])
        .await
        .expect_err("128 KiB write under 96 KiB quota must fail EDQUOT pre-write");
    assert_eq!(pre_err.posix_error_kind(), PosixErrorKind::Edquot);
    for t in &cluster.targets {
        let r = t
            .read_range(ReadRangeReq {
                chunk_id: ChunkId::new(over_attr.inode_id, 0),
                offset: 0,
                len: 4096,
            })
            .await;
        assert!(matches!(r, Err(ZulufsError::ChunkNotFound(_))));
    }

    // Over-quota write within chunk 0 via dynamic quota-shrink (allocate chunk 0 under unlimited
    // quota so paid_byte_limit is None and cur_qr is 0, tighten quota to 96 KiB, then write
    // 128 KiB) triggers fencing via SessionHeartbeatResp (no explicit fsync!).
    s0.set_dir_quota(SetDirQuotaReq {
        dir_ino: tight_q,
        max_bytes: 0,
        max_inodes: 16,
    })
    .await
    .unwrap();
    client_a
        .pwrite(&fh_over, 0, &vec![0xAB; 65 * 1024])
        .await
        .unwrap();
    client_a.fsync(&fh_over).await.unwrap();
    s0.set_dir_quota(SetDirQuotaReq {
        dir_ino: tight_q,
        max_bytes: 96 * 1024,
        max_inodes: 16,
    })
    .await
    .unwrap();
    let rev_err = client_a
        .pwrite(&fh_over, 0, &vec![0xAB; 128 * 1024])
        .await
        .expect_err("SetDirQuota tightening must revoke pre-existing UNLIMITED write cap");
    assert_eq!(rev_err.posix_error_kind(), PosixErrorKind::Edquot);
    // Simulate an in-flight pre-revocation write pending dirty-size report on the next heartbeat.
    client_a
        .session()
        .with_inode_state_mut(over_attr.inode_id, |st| {
            st.persisted_size = 128 * 1024;
            st.dirty_size_reported = false;
        });
    client_a
        .pwrite(&fh_good, 0, &vec![0xCD; 64 * 1024])
        .await
        .unwrap();

    let deadline = Instant::now() + Duration::from_secs(3);
    while !client_a.session().is_quota_fenced(over_attr.inode_id) {
        assert!(
            Instant::now() < deadline,
            "SessionHeartbeatResp did not fence over-quota inode in time"
        );
        tokio::time::sleep(Duration::from_millis(30)).await;
    }

    // Client pwrite AND server ReserveChunks on over.bin are both fenced with EDQUOT.
    let pw_err = client_a
        .pwrite(&fh_over, 128 * 1024, &vec![0xEE; 4096])
        .await
        .expect_err("fenced over-quota handle must reject subsequent pwrite");
    assert_eq!(pw_err.posix_error_kind(), PosixErrorKind::Edquot);
    let res_err = s0
        .reserve_chunks(zulufs_common::ReserveChunksReq {
            inode_id: over_attr.inode_id,
            target_chunk_idx: 1,
            sparse: false,
        })
        .await
        .expect_err("server ReserveChunks must reject fenced over-quota inode");
    assert_eq!(res_err.posix_error_kind(), PosixErrorKind::Edquot);

    // Unrelated healthy handle and flock remain live and writable!
    assert!(!client_a.session().is_quota_fenced(good_attr.inode_id));
    client_a
        .pwrite(&fh_good, 64 * 1024, &vec![0xEF; 16 * 1024])
        .await
        .unwrap();
    client_a.fsync(&fh_good).await.unwrap();
    let lock_err = client_b
        .flock(lock_attr.inode_id, 8, FlockMode::Exclusive, true)
        .await
        .expect_err("flock must survive over-quota fencing on sibling inode");
    assert!(matches!(lock_err, ZulufsError::LockConflict(_)));

    // Truncate(0) unfences over.bin on client and server so within-quota writes succeed.
    client_a.truncate(over_attr.inode_id, 0).await.unwrap();
    assert!(!client_a.session().is_quota_fenced(over_attr.inode_id));
    let open_after: zulufs_meta::namespace::types::InodeOpenState = zulufs_common::decode_compact(
        &s0.kv()
            .get(
                s0.cfs().state_cf,
                &encode_ino_key(b"O/", over_attr.inode_id),
            )
            .await
            .unwrap()
            .unwrap(),
    )
    .unwrap();
    assert!(
        !open_after.crashed_writer_pending_trim,
        "truncate(0) must clear server-side crashed_writer_pending_trim fence"
    );
    client_a
        .pwrite(&fh_over, 0, &vec![0x77; 32 * 1024])
        .await
        .unwrap();
    let synced = client_a.fsync(&fh_over).await.unwrap();
    assert_eq!(synced.size, 32 * 1024);

    client_a.close(&fh_over).await.unwrap();
    client_a.close(&fh_fresh).await.unwrap();
    client_a.close(&fh_good).await.unwrap();
    client_a.close(&fh_lock).await.unwrap();
    client_a.shutdown();
    client_b.shutdown();
    cluster.shutdown().await;
}

/// Cycle 13 regression:
/// 1. Stale `FencedInodeNotice` with old `truncate_seq` or from before close+reopen does NOT
///    re-fence the writer or leak in `quota_fences`.
/// 2. Stale heartbeat ACK for an earlier smaller `persisted_size` does NOT clear a fence set
///    by a later `fsync` `QuotaExceeded` on a larger `persisted_size`.
/// 3. Transparent fallback from `NsSessionHeartbeatV2` to legacy `NsSessionHeartbeat` when an
///    older server returns `InvalidArgument("unknown op_code ...")`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cycle13_heartbeat_v2_fencing_guards_stale_responses_and_legacy_fallback() {
    use std::future::Future;
    use std::pin::Pin;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use tokio::sync::Notify;
    use zulufs_common::{
        FencedInodeNotice, RpcOpCode, SessionHeartbeatReq, SessionHeartbeatResp,
        SessionHeartbeatV2Resp,
    };
    use zulufs_transport::{RpcContext, RpcHandler, TcpTransport};

    #[derive(Clone, Copy)]
    enum HbMode {
        FenceWithSeq(u32),
        CleanAck,
        LegacyOnly,
    }

    struct HbControlMock {
        mode: parking_lot::Mutex<HbMode>,
        inode_id: InodeId,
        gate: Arc<Notify>,
        entered: Arc<Notify>,
        wait_on_gate: AtomicBool,
        v2_hits: AtomicUsize,
        legacy_hits: AtomicUsize,
    }
    impl RpcHandler for HbControlMock {
        fn handle_rpc(
            &self,
            ctx: RpcContext,
            payload: bytes::Bytes,
        ) -> Pin<Box<dyn Future<Output = zulufs_common::Result<bytes::Bytes>> + Send + '_>>
        {
            let mode = *self.mode.lock();
            let ino = self.inode_id;
            let gate = Arc::clone(&self.gate);
            let entered = Arc::clone(&self.entered);
            let wait = self.wait_on_gate.load(Ordering::Acquire);
            Box::pin(async move {
                match RpcOpCode::from_u16(ctx.header.op_code) {
                    Some(RpcOpCode::PlacementGetShardMap) => zulufs_common::encode_compact_bytes(
                        &zulufs_common::PlacementGetShardMapResp {
                            shard_routes: std::collections::BTreeMap::new(),
                        },
                    ),
                    Some(RpcOpCode::NsSessionHeartbeatV2) => {
                        self.v2_hits.fetch_add(1, Ordering::AcqRel);
                        let req: SessionHeartbeatReq = zulufs_common::decode_compact(&payload)?;
                        if wait {
                            entered.notify_one();
                            gate.notified().await;
                        }
                        match mode {
                            HbMode::FenceWithSeq(tseq) => {
                                zulufs_common::encode_compact_bytes(&SessionHeartbeatV2Resp {
                                    heartbeat_seq: req.heartbeat_seq,
                                    fenced_inodes: vec![FencedInodeNotice {
                                        inode_id: ino,
                                        truncate_seq: tseq,
                                    }],
                                })
                            }
                            HbMode::CleanAck => {
                                zulufs_common::encode_compact_bytes(&SessionHeartbeatV2Resp {
                                    heartbeat_seq: req.heartbeat_seq,
                                    fenced_inodes: Vec::new(),
                                })
                            }
                            HbMode::LegacyOnly => {
                                Err(ZulufsError::InvalidArgument("unknown op_code 833".into()))
                            }
                        }
                    }
                    Some(RpcOpCode::NsSessionHeartbeat) => {
                        self.legacy_hits.fetch_add(1, Ordering::AcqRel);
                        let req: SessionHeartbeatReq = zulufs_common::decode_compact(&payload)?;
                        zulufs_common::encode_compact_bytes(&SessionHeartbeatResp {
                            heartbeat_seq: req.heartbeat_seq,
                        })
                    }
                    other => Err(ZulufsError::InvalidArgument(format!(
                        "unexpected HbControlMock op {other:?}"
                    ))),
                }
            })
        }
    }

    let ino = InodeId::new(HomeShardId(0), 501).unwrap();
    let mock = Arc::new(HbControlMock {
        mode: parking_lot::Mutex::new(HbMode::CleanAck),
        inode_id: ino,
        gate: Arc::new(Notify::new()),
        entered: Arc::new(Notify::new()),
        wait_on_gate: AtomicBool::new(false),
        v2_hits: AtomicUsize::new(0),
        legacy_hits: AtomicUsize::new(0),
    });
    let tcp = TcpTransport::new();
    let ep = tcp
        .bind_and_serve("127.0.0.1:0", mock.clone(), None)
        .await
        .unwrap();
    let router = zulufs_client::RouterCache::new(
        zulufs_transport::DualModeTransport::tcp_only(
            TcpTransport::new(),
            zulufs_transport::DualModeConfig::default(),
        ),
        vec![ep],
    );
    let session = zulufs_client::SessionAgent::start(router, Duration::from_secs(60))
        .await
        .unwrap();

    let make_local_state = |size: u64, tseq: u32| zulufs_client::LocalInodeState {
        attr: zulufs_common::InodeAttr {
            inode_id: ino,
            file_type: zulufs_common::FileType::Regular,
            mode: 0o644,
            uid: 0,
            gid: 0,
            nlink: 1,
            size,
            atime_ns: 0,
            mtime_ns: 0,
            ctime_ns: 0,
            durability: zulufs_common::DurabilityPolicy::DurableCraq3,
            data_generation: 1,
            truncate_seq: tseq,
            pending_zero_offset: None,
            stripe_seed: zulufs_common::StripeSeed::default(),
            has_stripe_overrides: false,
            symlink_target: None,
            quota_root_ino: None,
            alloc_map: zulufs_common::ChunkAllocMap::Dense { chunk_count: 1 },
        },
        truncate_fence: zulufs_common::InodeTruncateFence::default(),
        write_mode: zulufs_common::WriteBufferMode::DirectUnbuffered,
        buffered_small: None,
        persisted_size: size,
        dirty_size_reported: false,
        open_handles: 1,
        writer_handles: 1,
    };

    // 1a. Stale FencedInodeNotice with old truncate_seq must not fence after truncate bumped seq.
    session.upsert_inode_state(make_local_state(100, 0));
    *mock.mode.lock() = HbMode::FenceWithSeq(0);
    mock.wait_on_gate.store(true, Ordering::Release);
    let s_bg = Arc::clone(&session);
    let hb_task = tokio::spawn(async move { s_bg.send_heartbeat_to_shard(HomeShardId(0)).await });
    mock.entered.notified().await;
    session.with_inode_state_mut(ino, |st| {
        st.attr.truncate_seq = 1;
        st.persisted_size = 0;
        st.dirty_size_reported = true;
    });
    mock.gate.notify_one();
    hb_task.await.unwrap().unwrap();
    assert!(
        !session.is_quota_fenced(ino),
        "stale truncate_seq notice must not fence truncated inode"
    );

    // 1b. Stale FencedInodeNotice from before close+reopen must not re-fence reopened handle.
    session.with_inode_state_mut(ino, |st| {
        st.persisted_size = 100;
        st.dirty_size_reported = false;
    });
    *mock.mode.lock() = HbMode::FenceWithSeq(1);
    let s_bg2 = Arc::clone(&session);
    let hb_task2 = tokio::spawn(async move { s_bg2.send_heartbeat_to_shard(HomeShardId(0)).await });
    mock.entered.notified().await;
    session.release_inode_handle(ino, true);
    session.upsert_inode_state(make_local_state(0, 1));
    mock.gate.notify_one();
    hb_task2.await.unwrap().unwrap();
    assert!(
        !session.is_quota_fenced(ino),
        "stale notice from prior open_gen must not re-fence reopened inode"
    );

    // 2. Stale clean ACK for smaller persisted_size must not clear newer QuotaExceeded fence.
    session.with_inode_state_mut(ino, |st| {
        st.persisted_size = 50;
        st.dirty_size_reported = false;
    });
    *mock.mode.lock() = HbMode::CleanAck;
    let s_bg3 = Arc::clone(&session);
    let hb_task3 = tokio::spawn(async move { s_bg3.send_heartbeat_to_shard(HomeShardId(0)).await });
    mock.entered.notified().await;
    session.with_inode_state_mut(ino, |st| {
        st.persisted_size = 200;
        st.dirty_size_reported = false;
    });
    session.mark_quota_fenced(ino);
    mock.gate.notify_one();
    hb_task3.await.unwrap().unwrap();
    assert!(
        session.is_quota_fenced(ino),
        "stale clean ACK for size 50 must not clear fence raised for size 200"
    );
    assert!(
        !session.get_inode_state(ino).unwrap().dirty_size_reported,
        "stale clean ACK must not mark newer persisted_size reported"
    );

    // 3. Transparent fallback from NsSessionHeartbeatV2 to legacy NsSessionHeartbeat.
    mock.wait_on_gate.store(false, Ordering::Release);
    *mock.mode.lock() = HbMode::LegacyOnly;
    let v2_before = mock.v2_hits.load(Ordering::Acquire);
    let legacy_before = mock.legacy_hits.load(Ordering::Acquire);
    session
        .send_heartbeat_to_shard(HomeShardId(0))
        .await
        .unwrap();
    assert!(mock.v2_hits.load(Ordering::Acquire) > v2_before);
    assert!(mock.legacy_hits.load(Ordering::Acquire) > legacy_before);

    session.shutdown();
    tcp.shutdown();
}

/// Cycle 14 client regression:
/// 1. Legacy `NsSessionHeartbeat` fallback preserves active client quota fences and keeps
///    `dirty_size_reported == false` on fenced inodes while still marking healthy siblings reported.
/// 2. Unsolicited `FencedInodeNotice` for an unreported inode does NOT fence it.
/// 3. Same-chunk `fsync` on a fenced inode (`reserved_upper_bound == 1`, `size < 64 MiB`) does NOT
///    clear the client fence.
/// 4. `CheckpointWriter::flush_chain` hitting `QuotaExceeded` keeps `persisted_size == max_end`,
///    `dirty_size_reported == false`, and `is_quota_fenced(ino) == true` until `abort()`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cycle14_legacy_heartbeat_preserves_fence_and_same_chunk_ckpt_edquot_preserves_trim() {
    use std::future::Future;
    use std::pin::Pin;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use zulufs_common::{
        FencedInodeNotice, RpcOpCode, SessionHeartbeatReq, SessionHeartbeatResp,
        SessionHeartbeatV2Resp,
    };
    use zulufs_transport::{RpcContext, RpcHandler, TcpTransport};

    #[derive(Clone, Copy)]
    enum HbMode14 {
        LegacyOnly,
        UnsolicitedFence(InodeId, u32),
    }

    struct HbMock14 {
        mode: parking_lot::Mutex<HbMode14>,
        v2_hits: AtomicUsize,
        legacy_hits: AtomicUsize,
    }
    impl RpcHandler for HbMock14 {
        fn handle_rpc(
            &self,
            ctx: RpcContext,
            payload: bytes::Bytes,
        ) -> Pin<Box<dyn Future<Output = zulufs_common::Result<bytes::Bytes>> + Send + '_>>
        {
            let mode = *self.mode.lock();
            Box::pin(async move {
                match RpcOpCode::from_u16(ctx.header.op_code) {
                    Some(RpcOpCode::PlacementGetShardMap) => zulufs_common::encode_compact_bytes(
                        &zulufs_common::PlacementGetShardMapResp {
                            shard_routes: std::collections::BTreeMap::new(),
                        },
                    ),
                    Some(RpcOpCode::NsSessionHeartbeatV2) => {
                        self.v2_hits.fetch_add(1, Ordering::AcqRel);
                        let req: SessionHeartbeatReq = zulufs_common::decode_compact(&payload)?;
                        match mode {
                            HbMode14::LegacyOnly => {
                                Err(ZulufsError::InvalidArgument("unknown op_code 833".into()))
                            }
                            HbMode14::UnsolicitedFence(ino, tseq) => {
                                zulufs_common::encode_compact_bytes(&SessionHeartbeatV2Resp {
                                    heartbeat_seq: req.heartbeat_seq,
                                    fenced_inodes: vec![FencedInodeNotice {
                                        inode_id: ino,
                                        truncate_seq: tseq,
                                    }],
                                })
                            }
                        }
                    }
                    Some(RpcOpCode::NsSessionHeartbeat) => {
                        self.legacy_hits.fetch_add(1, Ordering::AcqRel);
                        let req: SessionHeartbeatReq = zulufs_common::decode_compact(&payload)?;
                        zulufs_common::encode_compact_bytes(&SessionHeartbeatResp {
                            heartbeat_seq: req.heartbeat_seq,
                        })
                    }
                    other => Err(ZulufsError::InvalidArgument(format!(
                        "unexpected HbMock14 op {other:?}"
                    ))),
                }
            })
        }
    }

    let fenced_ino = InodeId::new(HomeShardId(0), 601).unwrap();
    let healthy_ino = InodeId::new(HomeShardId(0), 602).unwrap();
    let mock = Arc::new(HbMock14 {
        mode: parking_lot::Mutex::new(HbMode14::LegacyOnly),
        v2_hits: AtomicUsize::new(0),
        legacy_hits: AtomicUsize::new(0),
    });
    let tcp = TcpTransport::new();
    let ep = tcp
        .bind_and_serve("127.0.0.1:0", mock.clone(), None)
        .await
        .unwrap();
    let router = zulufs_client::RouterCache::new(
        zulufs_transport::DualModeTransport::tcp_only(
            TcpTransport::new(),
            zulufs_transport::DualModeConfig::default(),
        ),
        vec![ep],
    );
    let session = zulufs_client::SessionAgent::start(router, Duration::from_secs(60))
        .await
        .unwrap();
    let mk_state = |ino: InodeId, size: u64, dirty_reported: bool| zulufs_client::LocalInodeState {
        attr: zulufs_common::InodeAttr {
            inode_id: ino,
            file_type: zulufs_common::FileType::Regular,
            mode: 0o644,
            uid: 0,
            gid: 0,
            nlink: 1,
            size,
            atime_ns: 0,
            mtime_ns: 0,
            ctime_ns: 0,
            durability: zulufs_common::DurabilityPolicy::DurableCraq3,
            data_generation: 1,
            truncate_seq: 0,
            pending_zero_offset: None,
            stripe_seed: zulufs_common::StripeSeed::default(),
            has_stripe_overrides: false,
            symlink_target: None,
            quota_root_ino: None,
            alloc_map: zulufs_common::ChunkAllocMap::Dense { chunk_count: 1 },
        },
        truncate_fence: zulufs_common::InodeTruncateFence::default(),
        write_mode: zulufs_common::WriteBufferMode::DirectUnbuffered,
        buffered_small: None,
        persisted_size: size,
        dirty_size_reported: dirty_reported,
        open_handles: 1,
        writer_handles: 1,
    };

    // 1. Legacy fallback preserves active fence & dirty_size_reported=false, while healthy sibling commits.
    session.upsert_inode_state(mk_state(fenced_ino, 4096, false));
    session.upsert_inode_state(mk_state(healthy_ino, 4096, false));
    session.mark_quota_fenced(fenced_ino);
    session
        .send_heartbeat_to_shard(HomeShardId(0))
        .await
        .unwrap();
    assert!(mock.v2_hits.load(Ordering::Acquire) >= 1);
    assert!(mock.legacy_hits.load(Ordering::Acquire) >= 1);
    assert!(
        session.is_quota_fenced(fenced_ino),
        "legacy heartbeat fallback must never clear an active quota fence"
    );
    assert!(
        !session
            .get_inode_state(fenced_ino)
            .unwrap()
            .dirty_size_reported,
        "legacy heartbeat fallback must keep dirty_size_reported=false on fenced inode"
    );
    assert!(
        session
            .get_inode_state(healthy_ino)
            .unwrap()
            .dirty_size_reported,
        "legacy heartbeat fallback must still mark unfenced sibling dirty_size_reported=true"
    );

    // 2. Unsolicited FencedInodeNotice for an inode not included in reported_sizes is ignored.
    session.clear_quota_fenced(healthy_ino);
    *mock.mode.lock() = HbMode14::UnsolicitedFence(healthy_ino, 0);
    session
        .send_heartbeat_to_shard(HomeShardId(0))
        .await
        .unwrap();
    assert!(
        !session.is_quota_fenced(healthy_ino),
        "unsolicited FencedInodeNotice for unreported inode must not fence it"
    );

    session.shutdown();
    tcp.shutdown();

    // 3 & 4. Real cluster: same-chunk fsync keeps fence, and CheckpointWriter QuotaExceeded retains dirty size.
    let cluster = EdquotE2eCluster::start_with_options(5_000, 0).await;
    let s0 = cluster.meta.namespace_shard(HomeShardId(0)).unwrap();
    let mut cfg = ZulufsClientConfig::new(cluster.meta_addrs.clone());
    cfg.heartbeat_interval = Duration::from_secs(60);
    let client = ZulufsClient::connect(cfg).await.unwrap();

    let qdir = client
        .mkdir(InodeId::ROOT, "c14_same_chunk_q", 0o755)
        .await
        .unwrap()
        .inode_id;
    s0.set_dir_quota(SetDirQuotaReq {
        dir_ino: qdir,
        max_bytes: 512 * 1024,
        max_inodes: 16,
    })
    .await
    .unwrap();

    // Same-chunk fsync on a fenced inode (size = 4 KiB, chunk 0 reserved = 64 MiB) must not clear fence.
    let (fh_f, f_attr) = client
        .create(qdir, "fenced.bin", 0o644, None)
        .await
        .unwrap();
    client.pwrite(&fh_f, 0, &vec![0x42; 4096]).await.unwrap();
    let synced = client.fsync(&fh_f).await.unwrap();
    assert_eq!(synced.size, 4096);
    client.session().mark_quota_fenced(f_attr.inode_id);
    let synced2 = client.fsync(&fh_f).await.unwrap();
    assert_eq!(synced2.size, 4096);
    assert!(
        client.session().is_quota_fenced(f_attr.inode_id),
        "same-chunk fsync with partial chunk tail (< 64 MiB) must not clear client quota fence"
    );
    client.close(&fh_f).await.unwrap();

    // Cycle 28: pre-write checks block 2 MiB expected_size and 2 MiB write under 512 KiB quota.
    let pre_cw14_err = match client
        .create_checkpoint_writer(
            qdir,
            "over_same_chunk_pre.pt.tmp",
            0o644,
            Some(SUBBLOCK_SIZE_BYTES as u64),
            DEFAULT_CKPT_MAX_IN_FLIGHT_SUBBLOCKS,
        )
        .await
    {
        Ok(_) => panic!("2 MiB expected_size under 512 KiB quota must fail EDQUOT"),
        Err(e) => e,
    };
    assert_eq!(pre_cw14_err.posix_error_kind(), PosixErrorKind::Edquot);
    // CheckpointWriter::flush_chain QuotaExceeded (via dynamic quota-shrink) keeps persisted_size == max_end, dirty_size_reported == false, and fenced.
    s0.set_dir_quota(SetDirQuotaReq {
        dir_ino: qdir,
        max_bytes: 0,
        max_inodes: 16,
    })
    .await
    .unwrap();
    let mut cw = client
        .create_checkpoint_writer(
            qdir,
            "over_same_chunk.pt.tmp",
            0o644,
            Some(SUBBLOCK_SIZE_BYTES as u64),
            DEFAULT_CKPT_MAX_IN_FLIGHT_SUBBLOCKS,
        )
        .await
        .unwrap();
    let cw_ino = cw.inode_id();
    cw.write(&vec![0x55; SUBBLOCK_SIZE_BYTES]).await.unwrap();
    cluster
        .wait_chunk_committed(cw_ino, 0, SUBBLOCK_SIZE_BYTES as u32)
        .await;
    s0.set_dir_quota(SetDirQuotaReq {
        dir_ino: qdir,
        max_bytes: 512 * 1024,
        max_inodes: 16,
    })
    .await
    .unwrap();
    let flush_err = cw
        .flush_chain()
        .await
        .expect_err("flush_chain exceeding 512 KiB quota must fail with EDQUOT");
    assert_eq!(flush_err.posix_error_kind(), PosixErrorKind::Edquot);
    assert!(
        client.session().is_quota_fenced(cw_ino),
        "flush_chain QuotaExceeded must fence CheckpointWriter inode"
    );
    let cw_st = client.session().get_inode_state(cw_ino).unwrap();
    assert_eq!(
        cw_st.persisted_size, SUBBLOCK_SIZE_BYTES as u64,
        "flush_chain QuotaExceeded must NOT roll back persisted_size"
    );
    assert!(
        !cw_st.dirty_size_reported,
        "flush_chain QuotaExceeded must keep dirty_size_reported=false so heartbeat sets crashed_writer_pending_trim"
    );
    cw.abort().await.unwrap();
    assert!(client.session().get_inode_state(cw_ino).is_none());

    // Verify a CheckpointWriter whose background sub-block write fails QuotaExceeded directly on
    // storage (after an earlier sub-block committed) also fences the inode and preserves
    // persisted_size == completed_end with dirty_size_reported == false.
    s0.set_dir_quota(SetDirQuotaReq {
        dir_ino: qdir,
        max_bytes: 0,
        max_inodes: 16,
    })
    .await
    .unwrap();
    let mut cw2 = client
        .create_checkpoint_writer(
            qdir,
            "over_revoked_subblock.pt.tmp",
            0o644,
            Some((2 * SUBBLOCK_SIZE_BYTES) as u64),
            DEFAULT_CKPT_MAX_IN_FLIGHT_SUBBLOCKS,
        )
        .await
        .unwrap();
    let cw2_ino = cw2.inode_id();
    cw2.write(&vec![0x66; SUBBLOCK_SIZE_BYTES]).await.unwrap();
    cluster
        .wait_chunk_committed(cw2_ino, 0, SUBBLOCK_SIZE_BYTES as u32)
        .await;
    s0.set_dir_quota(SetDirQuotaReq {
        dir_ino: qdir,
        max_bytes: 512 * 1024,
        max_inodes: 16,
    })
    .await
    .unwrap();
    let err2 = match cw2.write(&vec![0x77; SUBBLOCK_SIZE_BYTES]).await {
        Ok(()) => cw2
            .flush_chain()
            .await
            .expect_err("2nd sub-block after quota shrink must fail with EDQUOT"),
        Err(e) => e,
    };
    assert_eq!(err2.posix_error_kind(), PosixErrorKind::Edquot);
    assert!(
        client.session().is_quota_fenced(cw2_ino),
        "storage-revoked sub-block QuotaExceeded must fence CheckpointWriter inode"
    );
    let cw2_st = client.session().get_inode_state(cw2_ino).unwrap();
    assert_eq!(
        cw2_st.persisted_size, SUBBLOCK_SIZE_BYTES as u64,
        "storage-revoked sub-block QuotaExceeded must preserve completed_end in persisted_size"
    );
    assert!(
        !cw2_st.dirty_size_reported,
        "storage-revoked sub-block QuotaExceeded must keep dirty_size_reported=false"
    );
    cw2.abort().await.unwrap();
    assert!(client.session().get_inode_state(cw2_ino).is_none());

    client.shutdown();
    cluster.shutdown().await;
}

/// Regression test for Cycle 17 (`PRRT_kwDOWc4Yj87KgpeT`):
/// When a client spans multiple Namespace Groups (`Shard 0` + `Shard 1`) and `Shard 0` (the remote
/// quota root) blackholes TCP connections without replying, `Shard 1`'s `session_heartbeat_v2` must
/// bound remote grant probes inside the client's `800 ms` multi-shard heartbeat deadline so
/// `Shard 1`'s local write lease and exclusive `flock` stay healthy past `2.5 s`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cycle17_blackholed_remote_quota_root_preserves_multi_shard_heartbeat_lease() {
    use zulufs_common::{
        FlockMode, HomeShardId, InodeId, PlacementRegisterShardReq, PreShardDirReq, SetDirQuotaReq,
        ZulufsError,
    };

    let cluster =
        EdquotE2eCluster::start_with_options_and_sweep(750, 0, Duration::from_secs(3_600)).await;
    let s0 = cluster.meta.namespace_shard(HomeShardId(0)).unwrap();
    let s1 = cluster.meta.namespace_shard(HomeShardId(1)).unwrap();

    let mut cfg_a = ZulufsClientConfig::new(cluster.meta_addrs.clone());
    cfg_a.heartbeat_interval = Duration::from_millis(100);
    let mut cfg_b = ZulufsClientConfig::new(cluster.meta_addrs.clone());
    cfg_b.heartbeat_interval = Duration::from_millis(100);

    let client_a = ZulufsClient::connect(cfg_a)
        .await
        .expect("connect client_a");
    let client_b = ZulufsClient::connect(cfg_b)
        .await
        .expect("connect client_b");

    // Pre-shard `remote_q` across Shard 0 & Shard 1 with a 96 KiB quota.
    let remote_q = client_a
        .mkdir(InodeId::ROOT, "c17_bh_q", 0o755)
        .await
        .unwrap()
        .inode_id;
    s0.pre_shard_dir(PreShardDirReq {
        dir_ino: remote_q,
        shard_ids: vec![HomeShardId(0), HomeShardId(1)],
    })
    .await
    .unwrap();
    s0.set_dir_quota(SetDirQuotaReq {
        dir_ino: remote_q,
        max_bytes: 96 * 1024,
        max_inodes: 32,
    })
    .await
    .unwrap();

    // Open one file on Shard 0 and one healthy file + exclusive flock on Shard 1 so `client_a`
    // spans BOTH shards (`target_shards.len() == 2`, engaging the 800 ms per-shard timeout).
    let s0_anchor_name = find_name_for_upper_half("c17_s0_anc", false, 0);
    let (_fh_s0_anc, _s0_anc_attr) = client_a
        .create(remote_q, &s0_anchor_name, 0o644, None)
        .await
        .unwrap();

    let ok_dir = client_a
        .mkdir(InodeId::ROOT, "c17_ok_s1", 0o755)
        .await
        .unwrap()
        .inode_id;
    s0.pre_shard_dir(PreShardDirReq {
        dir_ino: ok_dir,
        shard_ids: vec![HomeShardId(0), HomeShardId(1)],
    })
    .await
    .unwrap();
    let ok_name = find_name_for_upper_half("c17_ok_f", true, 0);
    let (fh_ok, ok_attr) = client_a
        .create(ok_dir, &ok_name, 0o644, None)
        .await
        .unwrap();
    assert_eq!(ok_attr.inode_id.home_shard(), HomeShardId(1));
    client_a
        .flock(ok_attr.inode_id, 777, FlockMode::Exclusive, true)
        .await
        .unwrap();

    // Create `f_q` on Shard 1 under `remote_q` and verify pre-write enforcement first, then
    // allocate chunk 0 under unlimited quota before shrinking `remote_q` back to 96 KiB so the
    // post-blackhole 56 KiB extension triggers a remote quota-grant probe during heartbeat.
    let q_name = find_name_for_upper_half("c17_q_f", true, 0);
    let (fh_q, q_attr) = client_a
        .create(remote_q, &q_name, 0o644, None)
        .await
        .unwrap();
    assert_eq!(q_attr.inode_id.home_shard(), HomeShardId(1));
    assert_eq!(q_attr.quota_root_ino, Some(remote_q));
    assert_eq!(
        client_a
            .pwrite(&fh_q, 0, &vec![0xAB; 128 * 1024])
            .await
            .unwrap_err()
            .posix_error_kind(),
        PosixErrorKind::Edquot
    );
    s0.set_dir_quota(SetDirQuotaReq {
        dir_ino: remote_q,
        max_bytes: 0,
        max_inodes: 32,
    })
    .await
    .unwrap();
    client_a
        .pwrite(&fh_q, 0, &vec![0xAB; 72 * 1024])
        .await
        .unwrap();
    client_a.fsync(&fh_q).await.unwrap();
    s0.set_dir_quota(SetDirQuotaReq {
        dir_ino: remote_q,
        max_bytes: 96 * 1024,
        max_inodes: 32,
    })
    .await
    .unwrap();
    let rev_err = client_a
        .pwrite(&fh_q, 72 * 1024, &vec![0xCD; 56 * 1024])
        .await
        .expect_err(
            "RecallQuotaGrant shard_cap_epoch revocation must block over-quota write on Shard 1",
        );
    assert_eq!(rev_err.posix_error_kind(), PosixErrorKind::Edquot);

    // Blackhole Shard 0: accept TCP connections and hold them open silently without replying.
    let blackhole_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let blackhole_addr = blackhole_listener.local_addr().unwrap().to_string();
    let blackhole_accepted = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let blackhole_accepted_task = Arc::clone(&blackhole_accepted);
    let blackhole_task = tokio::spawn(async move {
        let mut held = Vec::new();
        while let Ok((sock, _)) = blackhole_listener.accept().await {
            blackhole_accepted_task.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            held.push(sock);
        }
    });
    let orig_meta_ep = cluster.meta.endpoint().as_str().to_owned();
    cluster
        .meta
        .placement()
        .register_shard(PlacementRegisterShardReq {
            shard_id: HomeShardId(0),
            endpoints: vec![blackhole_addr],
        })
        .await
        .unwrap();

    // Simulate an in-flight pre-revocation write pending dirty-size report AFTER blackholing Shard 0
    // so the next Shard 1 heartbeat attempts a remote quota-grant RPC directly against the blackhole.
    client_a
        .session()
        .with_inode_state_mut(q_attr.inode_id, |st| {
            st.persisted_size = 128 * 1024;
            st.dirty_size_reported = false;
        });

    // Actively sweep Shard 1 sessions across 3.0 s (4x the 750 ms session_grace_ms): Shard 1
    // heartbeats MUST stay bounded under 800 ms and keep client_a's lease + flock alive!
    for _ in 0..6 {
        tokio::time::sleep(Duration::from_millis(500)).await;
        let _ = s1.sweep_expired_sessions_once().await.unwrap();
    }

    assert!(
        blackhole_accepted.load(std::sync::atomic::Ordering::Relaxed) >= 1,
        "Shard 1 heartbeat must have actually attempted RPC against the blackholed Shard 0"
    );
    assert!(
        client_a.session().is_quota_fenced(q_attr.inode_id),
        "over-quota file under blackholed remote root must be fenced while healthy Shard 1 files survive"
    );
    assert!(
        client_a.session().is_locally_writable_for(HomeShardId(1)),
        "healthy Shard 1 local write lease must stay alive while remote quota root Shard 0 is blackholed"
    );
    client_a.pwrite(&fh_ok, 0, &vec![0x55; 4096]).await.expect(
        "healthy Shard 1 write must not fail with ClientLeaseExpired during Shard 0 blackhole",
    );
    let flock_err = client_b
        .flock(ok_attr.inode_id, 888, FlockMode::Exclusive, true)
        .await
        .expect_err("Shard 1 exclusive flock must survive Shard 0 blackhole");
    assert!(matches!(flock_err, ZulufsError::LockConflict(_)));

    cluster
        .meta
        .placement()
        .register_shard(PlacementRegisterShardReq {
            shard_id: HomeShardId(0),
            endpoints: vec![orig_meta_ep],
        })
        .await
        .unwrap();
    blackhole_task.abort();
    client_a.shutdown();
    client_b.shutdown();
    cluster.shutdown().await;
}

/// Cycle 18 (`PRRT_kwDOWc4Yj87Kh72R`): end-to-end `ZulufsClient` verification that reopening a
/// `96 KiB` file under a `96 KiB` quota without `trunc`/`expected_size` permits quota-neutral
/// overwrites while rejecting extending writes past EOF with `EDQUOT`, and raising quota to
/// `128 KiB` allows partial-headroom growth cleanly after reopen.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cycle18_full_quota_reopen_overwrite_succeeds_and_growth_fails_edquot() {
    let cluster = EdquotE2eCluster::start().await;
    let s0 = cluster.meta.namespace_shard(HomeShardId(0)).unwrap();

    let mut cfg = ZulufsClientConfig::new(cluster.meta_addrs.clone());
    cfg.heartbeat_interval = Duration::from_millis(100);
    let client = ZulufsClient::connect(cfg).await.expect("connect client");
    let kib = 1024usize;

    let q_dir = client
        .mkdir(InodeId::ROOT, "c18_e2e_q", 0o755)
        .await
        .unwrap()
        .inode_id;
    s0.set_dir_quota(SetDirQuotaReq {
        dir_ino: q_dir,
        max_bytes: (96 * kib) as u64,
        max_inodes: 0,
    })
    .await
    .unwrap();

    let (fh1, attr1) = client.create(q_dir, "full.bin", 0o644, None).await.unwrap();
    let initial_data = vec![0x33u8; 96 * kib];
    client.pwrite(&fh1, 0, &initial_data).await.unwrap();
    client.close(&fh1).await.unwrap();
    assert_eq!(
        s0.get_dir_quota(GetDirQuotaReq { dir_ino: q_dir })
            .await
            .unwrap()
            .quota
            .unwrap()
            .used_bytes,
        (96 * kib) as u64
    );

    // Reopen without trunc or expected_size at 100% quota.
    let (fh2, _resp2) = client
        .open(attr1.inode_id, true, false, None)
        .await
        .expect("reopen at full quota must succeed for overwrite");

    // Quota-neutral overwrite [0..4096) succeeds and reads back cleanly.
    let overwrite = vec![0x7Au8; 4 * kib];
    client
        .pwrite(&fh2, 0, &overwrite)
        .await
        .expect("quota-neutral overwrite must succeed under full quota");
    let read_back = client.pread(attr1.inode_id, 0, 4 * kib).await.unwrap();
    assert_eq!(read_back, overwrite);

    // Extending write at offset 96 KiB fails immediately with EDQUOT and preserves size.
    let grow_err = client
        .pwrite(&fh2, (96 * kib) as u64, &vec![0x99u8; 4 * kib])
        .await
        .expect_err("extending write at full quota must fail EDQUOT");
    assert_eq!(grow_err.posix_error_kind(), PosixErrorKind::Edquot);
    assert_eq!(
        client.getattr(attr1.inode_id).await.unwrap().attr.size,
        (96 * kib) as u64
    );
    client.close(&fh2).await.unwrap();

    // Raise quota to 128 KiB, reopen, and extend [96 KiB..112 KiB).
    s0.set_dir_quota(SetDirQuotaReq {
        dir_ino: q_dir,
        max_bytes: (128 * kib) as u64,
        max_inodes: 0,
    })
    .await
    .unwrap();
    let (fh3, _resp3) = client
        .open(attr1.inode_id, true, false, None)
        .await
        .unwrap();
    let ext = vec![0x55u8; 16 * kib];
    client
        .pwrite(&fh3, (96 * kib) as u64, &ext)
        .await
        .expect("partial-headroom growth must succeed after raising quota");
    client.close(&fh3).await.unwrap();
    assert_eq!(
        client.getattr(attr1.inode_id).await.unwrap().attr.size,
        (112 * kib) as u64
    );
    assert_eq!(
        client
            .pread(attr1.inode_id, (96 * kib) as u64, 16 * kib)
            .await
            .unwrap(),
        ext
    );

    client.shutdown();
    cluster.shutdown().await;
}

/// Regression test for Cycle 21 (`PRRT_kwDOWc4Yj87KjypR`):
/// A `CheckpointWriter::flush_chain` `NsCommitWriteBarrier` ACK covering only 256 KiB must NOT
/// clobber a concurrent sibling writable handle's 512 KiB extension (`dirty_size_reported = false`),
/// and `ack_committed_write_barrier` must preserve `dirty_size_reported = false` on truncate_seq
/// mismatch or active quota fence.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cycle21_commit_write_barrier_preserves_concurrent_dirty_size_updates() {
    use zulufs_client::{CheckpointWriter, DEFAULT_CKPT_MAX_IN_FLIGHT_SUBBLOCKS};
    use zulufs_common::{HomeShardId, InodeId};

    let cluster =
        EdquotE2eCluster::start_with_options_and_sweep(60_000, 0, Duration::from_secs(3_600)).await;
    let s0 = cluster.meta.namespace_shard(HomeShardId(0)).unwrap();
    let mut cfg = ZulufsClientConfig::new(cluster.meta_addrs.clone());
    cfg.heartbeat_interval = Duration::from_secs(60);
    let client = ZulufsClient::connect(cfg).await.expect("connect client");

    let mut cw: CheckpointWriter = client
        .create_checkpoint_writer(
            InodeId::ROOT,
            "c21_barrier.pt.tmp",
            0o644,
            Some((SUBBLOCK_SIZE_BYTES * 2) as u64),
            DEFAULT_CKPT_MAX_IN_FLIGHT_SUBBLOCKS,
        )
        .await
        .unwrap();
    let cw_ino = cw.inode_id();
    let sb = SUBBLOCK_SIZE_BYTES as u64;
    cw.write(&vec![0x11u8; SUBBLOCK_SIZE_BYTES]).await.unwrap();

    // Sibling writable handle extends the same inode to 512 KiB while Meta still has size 0.
    let (fh_sib, _open_resp) = client.open(cw_ino, true, false, None).await.unwrap();
    client
        .pwrite(&fh_sib, sb, &vec![0x22u8; SUBBLOCK_SIZE_BYTES])
        .await
        .unwrap();
    let pre = client.session().get_inode_state(cw_ino).unwrap();
    assert_eq!(pre.persisted_size, sb * 2);
    assert!(!pre.dirty_size_reported);
    assert_eq!(client.getattr(cw_ino).await.unwrap().attr.size, 0);

    // CheckpointWriter flushes 256 KiB barrier: must NOT clear dirty_size_reported on the 512 KiB extension.
    cw.flush_chain().await.unwrap();
    assert_eq!(client.getattr(cw_ino).await.unwrap().attr.size, sb);
    let mid = client.session().get_inode_state(cw_ino).unwrap();
    assert_eq!(mid.persisted_size, sb * 2);
    assert!(
        !mid.dirty_size_reported,
        "256 KiB barrier ACK must preserve dirty_size_reported=false for sibling 512 KiB extension"
    );

    // Heartbeat must report the 512 KiB extension and then clear dirty_size_reported.
    client.session().send_heartbeat_once().await.unwrap();
    assert_eq!(
        s0.getattr(zulufs_common::GetattrReq { inode_id: cw_ino })
            .await
            .unwrap()
            .attr
            .size,
        sb * 2
    );
    let post_hb = client.session().get_inode_state(cw_ino).unwrap();
    assert_eq!(post_hb.persisted_size, sb * 2);
    assert!(post_hb.dirty_size_reported);

    // Verify ack_committed_write_barrier guards against truncate_seq mismatch and active quota fence.
    let mut base_attr = post_hb.attr.clone();
    let obs_tseq = base_attr.truncate_seq;
    client.session().with_inode_state_mut(cw_ino, |st| {
        st.persisted_size = sb * 2;
        st.dirty_size_reported = false;
    });
    // Truncate-seq mismatch: must not inflate st.attr.size or mark reported.
    let mut stale_attr = base_attr.clone();
    stale_attr.truncate_seq = obs_tseq.wrapping_add(1);
    stale_attr.size = sb * 4;
    client
        .session()
        .ack_committed_write_barrier(cw_ino, &stale_attr, obs_tseq);
    let after_mismatch = client.session().get_inode_state(cw_ino).unwrap();
    assert_eq!(after_mismatch.attr.size, post_hb.attr.size);
    assert!(!after_mismatch.dirty_size_reported);

    // Active quota fence: must not mark reported even when size covers persisted_size.
    client.session().mark_quota_fenced(cw_ino);
    base_attr.size = sb * 2;
    client
        .session()
        .ack_committed_write_barrier(cw_ino, &base_attr, obs_tseq);
    assert!(
        !client
            .session()
            .get_inode_state(cw_ino)
            .unwrap()
            .dirty_size_reported
    );

    // Once unfenced and size covers persisted_size with matching truncate_seq, marks reported.
    client.session().clear_quota_fenced(cw_ino);
    client
        .session()
        .ack_committed_write_barrier(cw_ino, &base_attr, obs_tseq);
    assert!(
        client
            .session()
            .get_inode_state(cw_ino)
            .unwrap()
            .dirty_size_reported
    );

    client.close(&fh_sib).await.unwrap();
    cw.abort().await.unwrap();
    client.shutdown();
    cluster.shutdown().await;
}

/// Regression test for Cycle 24 (`PRRT_kwDOWc4Yj87KkrRt`):
/// Expanding an empty file via `truncate` to fill a `128 MiB` or non-chunk-aligned `96 MiB`
/// quota leaves chunks unallocated; writing into holes inside the already-charged logical size
/// must succeed without `EDQUOT`, while writes extending EOF (or straddling EOF) must fail with
/// `EDQUOT` and preserve `size`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cycle24_client_sparse_truncate_full_quota_hole_pwrite_succeeds_and_eof_growth_fails_edquot()
 {
    let cluster = EdquotE2eCluster::start().await;
    let s0 = cluster.meta.namespace_shard(HomeShardId(0)).unwrap();

    let mut cfg = ZulufsClientConfig::new(cluster.meta_addrs.clone());
    cfg.heartbeat_interval = Duration::from_millis(100);
    let client = ZulufsClient::connect(cfg).await.expect("connect client");
    let mib = 1024 * 1024u64;
    let kib = 1024usize;

    // 1. Aligned 128 MiB full quota.
    let q_128 = client
        .mkdir(InodeId::ROOT, "c24_e2e_128m", 0o755)
        .await
        .unwrap()
        .inode_id;
    s0.set_dir_quota(SetDirQuotaReq {
        dir_ino: q_128,
        max_bytes: 128 * mib,
        max_inodes: 0,
    })
    .await
    .unwrap();
    let (fh128, attr128) = client
        .create(q_128, "sparse128.bin", 0o644, None)
        .await
        .unwrap();
    client.truncate(attr128.inode_id, 128 * mib).await.unwrap();
    let pat0 = vec![0xA1u8; 4 * kib];
    let pat1 = vec![0xB2u8; 4 * kib];
    client
        .pwrite(&fh128, 0, &pat0)
        .await
        .expect("hole write in chunk 0 within 128 MiB charged size must succeed");
    client
        .pwrite(&fh128, 64 * mib, &pat1)
        .await
        .expect("hole write in chunk 1 within 128 MiB charged size must succeed");
    assert_eq!(
        client.pread(attr128.inode_id, 0, 4 * kib).await.unwrap(),
        pat0
    );
    assert_eq!(
        client
            .pread(attr128.inode_id, 64 * mib, 4 * kib)
            .await
            .unwrap(),
        pat1
    );
    assert_eq!(
        s0.get_dir_quota(GetDirQuotaReq { dir_ino: q_128 })
            .await
            .unwrap()
            .quota
            .unwrap()
            .used_bytes,
        128 * mib
    );
    let err128 = client
        .pwrite(&fh128, 128 * mib, &vec![0xC3u8; 4 * kib])
        .await
        .expect_err("write past 128 MiB full quota must fail EDQUOT");
    assert_eq!(err128.posix_error_kind(), PosixErrorKind::Edquot);
    assert_eq!(
        client.getattr(attr128.inode_id).await.unwrap().attr.size,
        128 * mib
    );
    client.close(&fh128).await.unwrap();

    // 2. Non-chunk-aligned 96 MiB full quota (File A: hole write then EOF growth).
    let q_96a = client
        .mkdir(InodeId::ROOT, "c24_e2e_96m_a", 0o755)
        .await
        .unwrap()
        .inode_id;
    s0.set_dir_quota(SetDirQuotaReq {
        dir_ino: q_96a,
        max_bytes: 96 * mib,
        max_inodes: 0,
    })
    .await
    .unwrap();
    let (fh96a, attr96a) = client
        .create(q_96a, "sparse96a.bin", 0o644, None)
        .await
        .unwrap();
    client.truncate(attr96a.inode_id, 96 * mib).await.unwrap();
    let pat96 = vec![0xD4u8; 4 * kib];
    client
        .pwrite(&fh96a, 64 * mib, &pat96)
        .await
        .expect("hole write in chunk 1 within 96 MiB charged size must succeed");
    assert_eq!(
        client
            .pread(attr96a.inode_id, 64 * mib, 4 * kib)
            .await
            .unwrap(),
        pat96
    );
    let err96a = client
        .pwrite(&fh96a, 96 * mib, &vec![0xE5u8; 4 * kib])
        .await
        .expect_err("write extending past 96 MiB in already-allocated chunk 1 must fail EDQUOT");
    assert_eq!(err96a.posix_error_kind(), PosixErrorKind::Edquot);
    assert_eq!(
        client.getattr(attr96a.inode_id).await.unwrap().attr.size,
        96 * mib
    );
    client.close(&fh96a).await.unwrap();

    // 3. Non-chunk-aligned 96 MiB full quota (File B: straddling EOF on unallocated chunk 1).
    let q_96b = client
        .mkdir(InodeId::ROOT, "c24_e2e_96m_b", 0o755)
        .await
        .unwrap()
        .inode_id;
    s0.set_dir_quota(SetDirQuotaReq {
        dir_ino: q_96b,
        max_bytes: 96 * mib,
        max_inodes: 0,
    })
    .await
    .unwrap();
    let (fh96b, attr96b) = client
        .create(q_96b, "sparse96b.bin", 0o644, None)
        .await
        .unwrap();
    client.truncate(attr96b.inode_id, 96 * mib).await.unwrap();
    let err96b = client
        .pwrite(&fh96b, 96 * mib - 4 * kib as u64, &vec![0xF6u8; 8 * kib])
        .await
        .expect_err("write straddling 96 MiB EOF on unallocated chunk 1 must fail EDQUOT");
    assert_eq!(err96b.posix_error_kind(), PosixErrorKind::Edquot);
    assert_eq!(
        client.getattr(attr96b.inode_id).await.unwrap().attr.size,
        96 * mib
    );
    client.close(&fh96b).await.unwrap();

    client.shutdown();
    cluster.shutdown().await;
}

/// Regression test for Cycle 28 (`PRRT_kwDOWc4Yj87KnB3E` / `5102567099`):
/// Enforces exact `paid_byte_limit` returned by `NsReserveChunksV2` BEFORE writing to storage
/// across `pwrite`, `pwrite_dma`, `ExclusiveBuffered` small-buffer flush/fsync/close, and
/// `CheckpointWriter`, plus transparent `NsReserveChunksV2 -> NsReserveChunks` fallback on
/// legacy servers.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cycle28_client_enforces_paid_byte_limit_before_storage_write_under_partial_chunk_quota() {
    use std::future::Future;
    use std::pin::Pin;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use zulufs_common::{
        ChunkAllocMap, GetattrResp, InodeAttr, InodeTruncateFence, ReserveChunksResp,
        SessionHeartbeatV2Resp,
    };
    use zulufs_transport::{
        ExternalRmaSlice, RpcContext, RpcHandler, TcpTransport, UnregisteredExternalRegion,
    };

    let cluster = EdquotE2eCluster::start().await;
    let s0 = cluster.meta.namespace_shard(HomeShardId(0)).unwrap();

    let mut cfg = ZulufsClientConfig::new(cluster.meta_addrs.clone());
    cfg.heartbeat_interval = Duration::from_millis(100);
    let client = ZulufsClient::connect(cfg).await.expect("connect client");
    let kib = 1024usize;
    let mib = 1024 * 1024u64;

    // 1. pwrite under 96 KiB quota: rejects 128 KiB pre-write, allows 72 KiB + 24 KiB, rejects +1 B,
    //    keeps handle/session alive, and allows +16 KiB after raising quota to 128 KiB.
    let q_pw = client
        .mkdir(InodeId::ROOT, "c28_pw_q", 0o755)
        .await
        .unwrap()
        .inode_id;
    s0.set_dir_quota(SetDirQuotaReq {
        dir_ino: q_pw,
        max_bytes: (96 * kib) as u64,
        max_inodes: 0,
    })
    .await
    .unwrap();
    let (fh_pw, pw_attr) = client.create(q_pw, "pw.bin", 0o644, None).await.unwrap();
    assert_eq!(
        client
            .pwrite(&fh_pw, 0, &vec![0x11; 128 * kib])
            .await
            .unwrap_err()
            .posix_error_kind(),
        PosixErrorKind::Edquot
    );
    for t in &cluster.targets {
        let r = t
            .read_range(ReadRangeReq {
                chunk_id: ChunkId::new(pw_attr.inode_id, 0),
                offset: 0,
                len: 4096,
            })
            .await;
        assert!(matches!(r, Err(ZulufsError::ChunkNotFound(_))));
    }
    let part_a = vec![0x22; 72 * kib];
    let part_b = vec![0x33; 24 * kib];
    client.pwrite(&fh_pw, 0, &part_a).await.unwrap();
    assert_eq!(
        client.session().paid_byte_limit(pw_attr.inode_id),
        Some((96 * kib) as u64)
    );
    client
        .pwrite(&fh_pw, (72 * kib) as u64, &part_b)
        .await
        .unwrap();
    assert_eq!(
        client
            .pwrite(&fh_pw, (96 * kib) as u64, &[0x44])
            .await
            .unwrap_err()
            .posix_error_kind(),
        PosixErrorKind::Edquot
    );
    assert!(!client.session().is_quota_fenced(pw_attr.inode_id));
    assert!(client.session().is_locally_writable_for(HomeShardId(0)));
    assert_eq!(
        client.pread(pw_attr.inode_id, 0, 72 * kib).await.unwrap(),
        part_a
    );
    assert_eq!(
        client
            .pread(pw_attr.inode_id, (72 * kib) as u64, 24 * kib)
            .await
            .unwrap(),
        part_b
    );
    // Raise quota to 128 KiB: +16 KiB succeeds, while writing to 132 KiB fails EDQUOT.
    s0.set_dir_quota(SetDirQuotaReq {
        dir_ino: q_pw,
        max_bytes: (128 * kib) as u64,
        max_inodes: 0,
    })
    .await
    .unwrap();
    let part_c = vec![0x55; 16 * kib];
    client
        .pwrite(&fh_pw, (96 * kib) as u64, &part_c)
        .await
        .unwrap();
    assert_eq!(
        client
            .pwrite(&fh_pw, (112 * kib) as u64, &vec![0x66; 20 * kib])
            .await
            .unwrap_err()
            .posix_error_kind(),
        PosixErrorKind::Edquot
    );
    assert_eq!(client.fsync(&fh_pw).await.unwrap().size, (112 * kib) as u64);
    client.close(&fh_pw).await.unwrap();

    // 2. pwrite_dma (ExternalRmaSlice) under 96 KiB quota.
    let q_dma = client
        .mkdir(InodeId::ROOT, "c28_dma_q", 0o755)
        .await
        .unwrap()
        .inode_id;
    s0.set_dir_quota(SetDirQuotaReq {
        dir_ino: q_dma,
        max_bytes: (96 * kib) as u64,
        max_inodes: 0,
    })
    .await
    .unwrap();
    let (fh_dma, dma_attr) = client.create(q_dma, "dma.bin", 0o644, None).await.unwrap();
    let make_dma_slice = |fill: u8, len: usize| {
        let backing = Arc::new(parking_lot::Mutex::new(vec![fill; len]));
        let ptr = backing.lock().as_mut_ptr();
        // SAFETY: `backing` stays allocated inside `UnregisteredExternalRegion` for the slice lifetime.
        let region = unsafe {
            UnregisteredExternalRegion::new(
                ptr,
                len,
                Arc::clone(&backing) as Arc<dyn std::any::Any + Send + Sync>,
            )
        };
        ExternalRmaSlice::new(region, 0, len, None).unwrap()
    };
    let slice_128 = make_dma_slice(0x71u8, 128 * kib);
    assert_eq!(
        client
            .pwrite_dma_with_origin(&fh_dma, 0, slice_128, zulufs_client::MutationOrigin::Usrbio,)
            .await
            .unwrap_err()
            .posix_error_kind(),
        PosixErrorKind::Edquot
    );
    for t in &cluster.targets {
        let r = t
            .read_range(ReadRangeReq {
                chunk_id: ChunkId::new(dma_attr.inode_id, 0),
                offset: 0,
                len: 4096,
            })
            .await;
        assert!(matches!(r, Err(ZulufsError::ChunkNotFound(_))));
    }
    let slice_80 = make_dma_slice(0x72u8, 80 * kib);
    client
        .pwrite_dma_with_origin(&fh_dma, 0, slice_80, zulufs_client::MutationOrigin::Usrbio)
        .await
        .unwrap();
    let slice_32 = make_dma_slice(0x73u8, 32 * kib);
    assert_eq!(
        client
            .pwrite_dma_with_origin(
                &fh_dma,
                (80 * kib) as u64,
                slice_32,
                zulufs_client::MutationOrigin::Usrbio,
            )
            .await
            .unwrap_err()
            .posix_error_kind(),
        PosixErrorKind::Edquot
    );
    assert_eq!(client.fsync(&fh_dma).await.unwrap().size, (80 * kib) as u64);
    client.close(&fh_dma).await.unwrap();

    // 3. ExclusiveBuffered small-file RAM coalescing (32 KiB) under 16 KiB quota:
    //    never persists a single unpaid byte to storage even BEFORE graveyard runs.
    let q_buf = client
        .mkdir(InodeId::ROOT, "c28_buf_q", 0o755)
        .await
        .unwrap()
        .inode_id;
    s0.set_dir_quota(SetDirQuotaReq {
        dir_ino: q_buf,
        max_bytes: (16 * kib) as u64,
        max_inodes: 0,
    })
    .await
    .unwrap();
    let (fh_buf, buf_attr) = client.create(q_buf, "buf.bin", 0o644, None).await.unwrap();
    client
        .pwrite(&fh_buf, 0, &vec![0x88; 32 * kib])
        .await
        .unwrap();
    for t in &cluster.targets {
        let r = t
            .read_range(ReadRangeReq {
                chunk_id: ChunkId::new(buf_attr.inode_id, 0),
                offset: 0,
                len: 4096,
            })
            .await;
        assert!(matches!(r, Err(ZulufsError::ChunkNotFound(_))));
    }
    assert_eq!(
        client.fsync(&fh_buf).await.unwrap_err().posix_error_kind(),
        PosixErrorKind::Edquot
    );
    assert_eq!(
        client.close(&fh_buf).await.unwrap_err().posix_error_kind(),
        PosixErrorKind::Edquot
    );
    for t in &cluster.targets {
        let r = t
            .read_range(ReadRangeReq {
                chunk_id: ChunkId::new(buf_attr.inode_id, 0),
                offset: 0,
                len: 4096,
            })
            .await;
        assert!(
            matches!(r, Err(ZulufsError::ChunkNotFound(_))),
            "small-buffer flush rejected by paid_byte_limit must leave zero bytes on storage"
        );
    }

    // 4. CheckpointWriter under 512 KiB quota: rejects 2 MiB expected_size, accepts 256 KiB,
    //    rejects subsequent 2 MiB write before touching storage beyond 512 KiB.
    let q_cw = client
        .mkdir(InodeId::ROOT, "c28_cw_q", 0o755)
        .await
        .unwrap()
        .inode_id;
    s0.set_dir_quota(SetDirQuotaReq {
        dir_ino: q_cw,
        max_bytes: 512 * 1024,
        max_inodes: 0,
    })
    .await
    .unwrap();
    let cw_pre_err = match client
        .create_checkpoint_writer(
            q_cw,
            "too_big.pt.tmp",
            0o644,
            Some(2 * mib),
            DEFAULT_CKPT_MAX_IN_FLIGHT_SUBBLOCKS,
        )
        .await
    {
        Ok(_) => panic!("2 MiB expected_size under 512 KiB quota must fail EDQUOT"),
        Err(e) => e,
    };
    assert_eq!(cw_pre_err.posix_error_kind(), PosixErrorKind::Edquot);
    let mut cw = client
        .create_checkpoint_writer(
            q_cw,
            "fit.pt.tmp",
            0o644,
            Some(256 * 1024),
            DEFAULT_CKPT_MAX_IN_FLIGHT_SUBBLOCKS,
        )
        .await
        .unwrap();
    let cw_ino = cw.inode_id();
    cw.write(&vec![0x99; 256 * 1024]).await.unwrap();
    assert_eq!(cw.flush_chain().await.unwrap(), 256 * 1024);
    assert_eq!(
        cw.write(&vec![0xAA; SUBBLOCK_SIZE_BYTES])
            .await
            .unwrap_err()
            .posix_error_kind(),
        PosixErrorKind::Edquot
    );
    let cw_attr = client.getattr(cw_ino).await.unwrap().attr;
    assert_eq!(cw_attr.size, 256 * 1024);
    cw.abort().await.unwrap();

    // 5. Transparent NsReserveChunksV2 -> legacy NsReserveChunks fallback.
    struct LegacyReserveMock {
        ep: parking_lot::RwLock<String>,
        saw_v2: Arc<AtomicUsize>,
        saw_v1: Arc<AtomicUsize>,
    }
    impl RpcHandler for LegacyReserveMock {
        fn handle_rpc(
            &self,
            ctx: RpcContext,
            _payload: bytes::Bytes,
        ) -> Pin<Box<dyn Future<Output = zulufs_common::Result<bytes::Bytes>> + Send + '_>>
        {
            let ep = self.ep.read().clone();
            Box::pin(async move {
                match zulufs_common::RpcOpCode::from_u16(ctx.header.op_code) {
                    Some(zulufs_common::RpcOpCode::PlacementGetChainTable) => {
                        zulufs_common::encode_compact_bytes(&zulufs_common::GetChainTableResp {
                            chain_table: zulufs_common::ChainTable::default(),
                            active_alloc_view_id: 0,
                        })
                    }
                    Some(zulufs_common::RpcOpCode::PlacementGetShardMap) => {
                        let mut shard_routes = BTreeMap::new();
                        shard_routes.insert(HomeShardId(0), vec![ep]);
                        zulufs_common::encode_compact_bytes(
                            &zulufs_common::PlacementGetShardMapResp { shard_routes },
                        )
                    }
                    Some(zulufs_common::RpcOpCode::NsSessionHeartbeatV2) => {
                        zulufs_common::encode_compact_bytes(&SessionHeartbeatV2Resp {
                            heartbeat_seq: 1,
                            fenced_inodes: Vec::new(),
                        })
                    }
                    Some(zulufs_common::RpcOpCode::NsGetDirMeta) => {
                        let dm = zulufs_common::DirMeta::single_partition(
                            InodeId::ROOT,
                            zulufs_common::DirectoryPartitionRange::new(
                                0,
                                u16::MAX,
                                HomeShardId(0),
                                1,
                            )
                            .unwrap(),
                        );
                        zulufs_common::encode_compact_bytes(&zulufs_common::GetDirMetaV1Resp {
                            dir_meta: zulufs_common::DirMetaV1::from(&dm),
                        })
                    }
                    Some(zulufs_common::RpcOpCode::NsReserveChunksV2) => {
                        self.saw_v2.fetch_add(1, Ordering::SeqCst);
                        Err(ZulufsError::InvalidArgument(format!(
                            "unknown op_code {}",
                            ctx.header.op_code
                        )))
                    }
                    Some(zulufs_common::RpcOpCode::NsReserveChunks) => {
                        self.saw_v1.fetch_add(1, Ordering::SeqCst);
                        zulufs_common::encode_compact_bytes(&ReserveChunksResp {
                            alloc_map: ChunkAllocMap::Dense { chunk_count: 1 },
                            truncate_seq: 0,
                            size: 0,
                            pending_zero_offset: None,
                        })
                    }
                    Some(zulufs_common::RpcOpCode::NsGetattr) => {
                        let attr = InodeAttr {
                            inode_id: InodeId::new(HomeShardId(0), 77).unwrap(),
                            file_type: zulufs_common::FileType::Regular,
                            mode: 0o644,
                            uid: 0,
                            gid: 0,
                            nlink: 1,
                            size: 0,
                            atime_ns: 0,
                            mtime_ns: 0,
                            ctime_ns: 0,
                            durability: zulufs_common::DurabilityPolicy::DurableCraq3,
                            data_generation: 2,
                            truncate_seq: 0,
                            pending_zero_offset: None,
                            stripe_seed: zulufs_common::StripeSeed::default(),
                            has_stripe_overrides: false,
                            symlink_target: None,
                            quota_root_ino: None,
                            alloc_map: ChunkAllocMap::Dense { chunk_count: 0 },
                        };
                        zulufs_common::encode_compact_bytes(&GetattrResp {
                            alloc_map: attr.alloc_map.clone(),
                            attr,
                            truncate_fence: InodeTruncateFence::default(),
                            writer_count: 1,
                            dir_partition_epoch: 0,
                        })
                    }
                    _ => Err(ZulufsError::UnsupportedOperation("mock".into())),
                }
            })
        }
    }
    let mock_tcp = TcpTransport::new();
    let saw_v2 = Arc::new(AtomicUsize::new(0));
    let saw_v1 = Arc::new(AtomicUsize::new(0));
    let mock = Arc::new(LegacyReserveMock {
        ep: parking_lot::RwLock::new(String::new()),
        saw_v2: Arc::clone(&saw_v2),
        saw_v1: Arc::clone(&saw_v1),
    });
    let mock_ep = mock_tcp
        .bind_and_serve("127.0.0.1:0", mock.clone(), None)
        .await
        .unwrap();
    *mock.ep.write() = mock_ep.as_str().to_owned();
    let mut legacy_cfg = ZulufsClientConfig::new(vec![mock_ep]);
    legacy_cfg.heartbeat_interval = Duration::from_secs(60);
    let legacy_client = ZulufsClient::connect(legacy_cfg).await.unwrap();
    let ino77 = InodeId::new(HomeShardId(0), 77).unwrap();
    // Direct call via file_io helper is crate-private; verify via pwrite stopping after reserve
    // fallback (ChunkAllocMap updated, storage chain table empty -> EntryNotFound/Codec after V1).
    let ga77 = legacy_client.getattr(ino77).await.unwrap();
    let fh77 = zulufs_client::FileHandle {
        inode_id: ino77,
        handle_id: 1,
        writable: true,
        write_mode: WriteBufferMode::DirectUnbuffered,
        open_data_generation: 2,
        open_writer_count: 1,
        open_coherence_epoch: 0,
        open_attr: ga77.attr,
        open_fence: ga77.truncate_fence,
    };
    let _ = legacy_client
        .pwrite(&fh77, 0, &vec![0x5Au8; 128 * kib])
        .await;
    assert!(saw_v2.load(Ordering::SeqCst) >= 1);
    assert!(saw_v1.load(Ordering::SeqCst) >= 1);
    legacy_client.shutdown();
    mock_tcp.shutdown();

    client.shutdown();
    cluster.shutdown().await;
}

/// Regression test for Cycle 29 (`PRRT_kwDOWc4Yj87KoOWJ`):
/// Legacy parent-revision MetaServers reject `NsCloseFilePendingTrim` (`0x0341`) with
/// `InvalidArgument("unknown op_code ...")` / `"unsupported MetaServer RPC op_code ..."` rather
/// than `UnsupportedOperation`. Every pending-trim close fallback site (`ZulufsClient::close`
/// flush-error path, `ZulufsClient::close` `QuotaExceeded` fallback,
/// `SessionAgent::reconcile_pending_closes` both `pending_trim = true` and `false` arms, and
/// `CheckpointWriter::abort`) must fall back to `NsCloseFile(final_size: None)` so handles are
/// never left open server-side.
#[tokio::test]
async fn cycle29_pending_trim_close_falls_back_on_legacy_unknown_op_invalid_argument() {
    use std::future::Future;
    use std::pin::Pin;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use zulufs_common::{CloseFileReq, PlacementGetShardMapResp, SessionHeartbeatV2Resp};
    use zulufs_transport::{RpcContext, RpcHandler, TcpTransport};

    struct LegacyCloseMock {
        ep: parking_lot::RwLock<String>,
        use_unsupported_msg: AtomicBool,
        fail_close_with_edquot: AtomicBool,
        fail_next_fallback_transient: AtomicBool,
        pending_trim_calls: AtomicUsize,
        legacy_close_none_calls: AtomicUsize,
        last_close_ino: parking_lot::Mutex<Option<InodeId>>,
    }

    impl RpcHandler for LegacyCloseMock {
        fn handle_rpc(
            &self,
            ctx: RpcContext,
            payload: bytes::Bytes,
        ) -> Pin<Box<dyn Future<Output = zulufs_common::Result<bytes::Bytes>> + Send + '_>>
        {
            Box::pin(async move {
                match zulufs_common::RpcOpCode::from_u16(ctx.header.op_code) {
                    Some(zulufs_common::RpcOpCode::PlacementGetShardMap) => {
                        let ep = self.ep.read().clone();
                        let mut shard_routes = BTreeMap::new();
                        shard_routes.insert(HomeShardId(0), vec![ep]);
                        zulufs_common::encode_compact_bytes(&PlacementGetShardMapResp {
                            shard_routes,
                        })
                    }
                    Some(zulufs_common::RpcOpCode::PlacementGetChainTable) => {
                        zulufs_common::encode_compact_bytes(&zulufs_common::GetChainTableResp {
                            chain_table: zulufs_common::ChainTable::default(),
                            active_alloc_view_id: 0,
                        })
                    }
                    Some(zulufs_common::RpcOpCode::NsCreate) => {
                        let ino5 = InodeId::new(HomeShardId(0), 2905).unwrap();
                        let attr = zulufs_common::InodeAttr {
                            inode_id: ino5,
                            file_type: zulufs_common::FileType::Regular,
                            mode: 0o644,
                            uid: 0,
                            gid: 0,
                            nlink: 1,
                            size: 0,
                            atime_ns: 0,
                            mtime_ns: 0,
                            ctime_ns: 0,
                            durability: zulufs_common::DurabilityPolicy::DurableCraq3,
                            data_generation: 1,
                            truncate_seq: 0,
                            pending_zero_offset: None,
                            stripe_seed: zulufs_common::StripeSeed::default(),
                            has_stripe_overrides: false,
                            symlink_target: None,
                            quota_root_ino: None,
                            alloc_map: zulufs_common::ChunkAllocMap::Dense { chunk_count: 1 },
                        };
                        zulufs_common::encode_compact_bytes(&zulufs_common::OpenFileResp {
                            alloc_map: attr.alloc_map.clone(),
                            attr,
                            truncate_fence: zulufs_common::InodeTruncateFence::default(),
                            write_mode: WriteBufferMode::DirectUnbuffered,
                            writer_count: 1,
                            dir_partition_epoch: 0,
                        })
                    }
                    Some(zulufs_common::RpcOpCode::NsSessionHeartbeatV2) => {
                        let req: zulufs_common::SessionHeartbeatReq =
                            zulufs_common::decode_compact(&payload)?;
                        zulufs_common::encode_compact_bytes(&SessionHeartbeatV2Resp {
                            heartbeat_seq: req.heartbeat_seq,
                            fenced_inodes: Vec::new(),
                        })
                    }
                    Some(zulufs_common::RpcOpCode::NsGetDirMeta) => {
                        let dm = zulufs_common::DirMeta::single_partition(
                            InodeId::ROOT,
                            zulufs_common::DirectoryPartitionRange::new(
                                0,
                                u16::MAX,
                                HomeShardId(0),
                                1,
                            )
                            .unwrap(),
                        );
                        zulufs_common::encode_compact_bytes(&zulufs_common::GetDirMetaV1Resp {
                            dir_meta: zulufs_common::DirMetaV1::from(&dm),
                        })
                    }
                    Some(zulufs_common::RpcOpCode::NsReserveChunksV2) => {
                        Err(ZulufsError::QuotaExceeded("simulated flush edquot".into()))
                    }
                    Some(zulufs_common::RpcOpCode::NsCloseFilePendingTrim) => {
                        self.pending_trim_calls.fetch_add(1, Ordering::SeqCst);
                        let msg = if self.use_unsupported_msg.load(Ordering::SeqCst) {
                            format!("unsupported MetaServer RPC op_code {}", ctx.header.op_code)
                        } else {
                            format!("unknown op_code {}", ctx.header.op_code)
                        };
                        Err(ZulufsError::InvalidArgument(msg))
                    }
                    Some(zulufs_common::RpcOpCode::NsCloseFile) => {
                        let req: CloseFileReq = zulufs_common::decode_compact(&payload)?;
                        if req.final_size.is_some()
                            && self.fail_close_with_edquot.load(Ordering::SeqCst)
                        {
                            return Err(ZulufsError::QuotaExceeded(
                                "simulated close final_size edquot".into(),
                            ));
                        }
                        if req.final_size.is_none()
                            && self
                                .fail_next_fallback_transient
                                .swap(false, Ordering::SeqCst)
                        {
                            return Err(ZulufsError::TransportClosed(
                                "injected transient fallback close error".into(),
                            ));
                        }
                        if req.final_size.is_none() {
                            self.legacy_close_none_calls.fetch_add(1, Ordering::SeqCst);
                            *self.last_close_ino.lock() = Some(req.inode_id);
                        }
                        Ok(bytes::Bytes::new())
                    }
                    Some(zulufs_common::RpcOpCode::NsUnlink)
                    | Some(zulufs_common::RpcOpCode::NsUnlinkChecked) => Ok(bytes::Bytes::new()),
                    _ => Err(ZulufsError::UnsupportedOperation("mock".into())),
                }
            })
        }
    }

    let mock_tcp = TcpTransport::new();
    let mock = Arc::new(LegacyCloseMock {
        ep: parking_lot::RwLock::new(String::new()),
        use_unsupported_msg: AtomicBool::new(false),
        fail_close_with_edquot: AtomicBool::new(false),
        fail_next_fallback_transient: AtomicBool::new(false),
        pending_trim_calls: AtomicUsize::new(0),
        legacy_close_none_calls: AtomicUsize::new(0),
        last_close_ino: parking_lot::Mutex::new(None),
    });
    let mock_ep = mock_tcp
        .bind_and_serve("127.0.0.1:0", mock.clone(), None)
        .await
        .unwrap();
    *mock.ep.write() = mock_ep.as_str().to_owned();

    let mut cfg = ZulufsClientConfig::new(vec![mock_ep]);
    cfg.heartbeat_interval = Duration::from_secs(60);
    let client = ZulufsClient::connect(cfg).await.unwrap();
    client.session().send_heartbeat_once().await.unwrap();

    let make_attr = |ino: InodeId, size: u64, alloc_map: zulufs_common::ChunkAllocMap| {
        zulufs_common::InodeAttr {
            inode_id: ino,
            file_type: zulufs_common::FileType::Regular,
            mode: 0o644,
            uid: 0,
            gid: 0,
            nlink: 1,
            size,
            atime_ns: 0,
            mtime_ns: 0,
            ctime_ns: 0,
            durability: zulufs_common::DurabilityPolicy::DurableCraq3,
            data_generation: 1,
            truncate_seq: 0,
            pending_zero_offset: None,
            stripe_seed: zulufs_common::StripeSeed::default(),
            has_stripe_overrides: false,
            symlink_target: None,
            quota_root_ino: None,
            alloc_map,
        }
    };

    // 1. ZulufsClient::close flush-error pending-trim fallback (lib.rs).
    let ino1 = InodeId::new(HomeShardId(0), 2901).unwrap();
    let attr1 = make_attr(
        ino1,
        4096,
        zulufs_common::ChunkAllocMap::Dense { chunk_count: 0 },
    );
    client
        .session()
        .upsert_inode_state(zulufs_client::LocalInodeState {
            attr: attr1.clone(),
            truncate_fence: zulufs_common::InodeTruncateFence::default(),
            write_mode: WriteBufferMode::ExclusiveBuffered {
                holder_session: client.session().session_id(),
            },
            buffered_small: Some(vec![0xAB; 4096]),
            persisted_size: 0,
            dirty_size_reported: false,
            open_handles: 1,
            writer_handles: 1,
        });
    let fh1 = zulufs_client::FileHandle {
        inode_id: ino1,
        handle_id: 1,
        writable: true,
        write_mode: WriteBufferMode::ExclusiveBuffered {
            holder_session: client.session().session_id(),
        },
        open_data_generation: 1,
        open_writer_count: 1,
        open_coherence_epoch: 0,
        open_attr: attr1,
        open_fence: zulufs_common::InodeTruncateFence::default(),
    };
    assert_eq!(
        client.close(&fh1).await.unwrap_err().posix_error_kind(),
        PosixErrorKind::Edquot
    );
    assert_eq!(mock.pending_trim_calls.load(Ordering::SeqCst), 1);
    assert_eq!(mock.legacy_close_none_calls.load(Ordering::SeqCst), 1);
    assert_eq!(client.session().pending_close_count(), 0);
    assert_eq!(*mock.last_close_ino.lock(), Some(ino1));

    // 2. ZulufsClient::close QuotaExceeded(final_size) pending-trim fallback (lib.rs).
    let ino2 = InodeId::new(HomeShardId(0), 2902).unwrap();
    let attr2 = make_attr(
        ino2,
        8192,
        zulufs_common::ChunkAllocMap::Dense { chunk_count: 1 },
    );
    client
        .session()
        .upsert_inode_state(zulufs_client::LocalInodeState {
            attr: attr2.clone(),
            truncate_fence: zulufs_common::InodeTruncateFence::default(),
            write_mode: WriteBufferMode::DirectUnbuffered,
            buffered_small: None,
            persisted_size: 8192,
            dirty_size_reported: false,
            open_handles: 1,
            writer_handles: 1,
        });
    let fh2 = zulufs_client::FileHandle {
        inode_id: ino2,
        handle_id: 2,
        writable: true,
        write_mode: WriteBufferMode::DirectUnbuffered,
        open_data_generation: 1,
        open_writer_count: 1,
        open_coherence_epoch: 0,
        open_attr: attr2,
        open_fence: zulufs_common::InodeTruncateFence::default(),
    };
    mock.fail_close_with_edquot.store(true, Ordering::SeqCst);
    assert_eq!(
        client.close(&fh2).await.unwrap_err().posix_error_kind(),
        PosixErrorKind::Edquot
    );
    assert_eq!(mock.pending_trim_calls.load(Ordering::SeqCst), 2);
    assert_eq!(mock.legacy_close_none_calls.load(Ordering::SeqCst), 2);
    assert_eq!(client.session().pending_close_count(), 0);
    assert_eq!(*mock.last_close_ino.lock(), Some(ino2));

    // 3a. SessionAgent::reconcile_pending_closes with pending_trim = true:
    //     transient error on fallback NsCloseFile keeps entry queued with pending_trim = false,
    //     and next reconcile pass drains it directly via NsCloseFile without retrying V2 op-code.
    let ino3 = InodeId::new(HomeShardId(0), 2903).unwrap();
    client
        .session()
        .enqueue_pending_close_async(
            CloseFileReq {
                inode_id: ino3,
                session_id: client.session().session_id(),
                handle_id: 3,
                write: true,
                final_size: None,
                observed_truncate_seq: 0,
            },
            true,
        )
        .await;
    mock.fail_next_fallback_transient
        .store(true, Ordering::SeqCst);
    client
        .session()
        .drain_pending_closes(Duration::from_secs(2))
        .await
        .unwrap();
    assert!(
        !mock.fail_next_fallback_transient.load(Ordering::SeqCst),
        "expected injected transient fallback error to fire once"
    );
    assert_eq!(
        mock.pending_trim_calls.load(Ordering::SeqCst),
        3,
        "after fallback transient error, retry should go straight to NsCloseFile"
    );
    assert_eq!(mock.legacy_close_none_calls.load(Ordering::SeqCst), 3);
    assert_eq!(client.session().pending_close_count(), 0);
    assert_eq!(*mock.last_close_ino.lock(), Some(ino3));

    // 3b. SessionAgent::reconcile_pending_closes with pending_trim = false hitting QuotaExceeded
    //     and legacy "unsupported MetaServer RPC op_code ..." error.
    let ino4 = InodeId::new(HomeShardId(0), 2904).unwrap();
    mock.use_unsupported_msg.store(true, Ordering::SeqCst);
    client
        .session()
        .enqueue_pending_close_async(
            CloseFileReq {
                inode_id: ino4,
                session_id: client.session().session_id(),
                handle_id: 4,
                write: true,
                final_size: Some(4096),
                observed_truncate_seq: 0,
            },
            false,
        )
        .await;
    client
        .session()
        .drain_pending_closes(Duration::from_secs(2))
        .await
        .unwrap();
    assert_eq!(mock.pending_trim_calls.load(Ordering::SeqCst), 4);
    assert_eq!(mock.legacy_close_none_calls.load(Ordering::SeqCst), 4);
    assert_eq!(client.session().pending_close_count(), 0);
    assert_eq!(*mock.last_close_ino.lock(), Some(ino4));

    // 4. CheckpointWriter::abort pending-trim fallback (ckpt_writer.rs).
    let ino5 = InodeId::new(HomeShardId(0), 2905).unwrap();
    let ckpt = client
        .create_checkpoint_writer(InodeId::ROOT, ".ckpt.tmp", 0o644, Some(64 * 1024 * 1024), 1)
        .await
        .unwrap();
    ckpt.abort().await.unwrap();
    assert_eq!(mock.pending_trim_calls.load(Ordering::SeqCst), 5);
    assert_eq!(mock.legacy_close_none_calls.load(Ordering::SeqCst), 5);
    assert_eq!(client.session().pending_close_count(), 0);
    assert_eq!(*mock.last_close_ino.lock(), Some(ino5));

    client.shutdown();
    mock_tcp.shutdown();
}

/// Regression test for Cycle 30 (`PRRT_kwDOWc4Yj87KoQ-7` / `5103112388`):
/// Verifies end-to-end against real `MetaServer` + `StorageRpcServer`s + `ZulufsClient` that a
/// modified client with direct Meta/Storage RPC reachability CANNOT bypass directory quotas:
/// 1. Unsigned raw `StorageWriteChunk` (no `WIRE_FLAG_HAS_WRITE_CAP`) -> `PermissionDenied`.
/// 2. Tampered `WriteCapToken` (inflating `paid_byte_limit`) -> `PermissionDenied`.
/// 3. Genuine `96 KiB` `WriteCapToken`:
///    - `StorageWriteChunk` writing `[0..128 KiB)` or `[96 KiB..96 KiB+1)` -> `QuotaExceeded` (`ChunkNotFound`).
///    - `StorageStreamSubblock` writing `[0..128 KiB)` -> `QuotaExceeded`.
///    - `CraqHydrateRedirect` with `patch_len = 128 KiB` -> `QuotaExceeded`.
///    - `CraqHydrateRedirect` with `patch_len = 4 KiB` pointing `old_head_endpoint` at an attacker
///      mock returning `256 KiB` of fake `old_bytes` -> `QuotaExceeded` (amplification blocked!).
/// 4. Cross-inode `UNLIMITED` `WriteCapToken` from unquoted file replayed on quoted file -> `PermissionDenied`.
/// 5. `NsReserveChunksV2(chunk 1, min_write_end = Some(1))` -> `InvalidArgument`.
/// 6. Unauthenticated `PlacementGetWriteCapKey` -> `PermissionDenied`.
/// 7. Honest `pwrite`, `pwrite_dma`, reopen+overwrite, and `CheckpointWriter` within `96 KiB`
///    succeed and read back byte-for-byte identical, while exceeding `96 KiB` returns `Edquot`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cycle30_storage_boundary_enforces_signed_write_cap_blocks_quota_bypass() {
    use std::future::Future;
    use std::pin::Pin;
    use zulufs_common::{
        CHUNK_SIZE_BYTES, ChainEpoch, ChunkVersion, CraqFetchChunkRawReq, CraqFetchChunkRawResp,
        CraqHydrateRedirectReq, GetWriteCapKeyReq, ReserveChunksV2Req, RpcOpCode, SlotTier,
        StorageWriteChunkReq, WIRE_FLAG_HAS_WRITE_CAP, WIRE_FLAG_MUTATING, WireFrameHeader,
        WireWriteChecksums, crc32c_block_4k, crc32c_exact, prepend_write_cap,
    };
    use zulufs_io::BufferPoolConfig;
    use zulufs_transport::{
        DualModeConfig, DualModeTransport, ExternalRmaSlice, RmaBufferOwner, RmaWriteSource,
        RpcContext, RpcHandler, SimulatedRdmaBackend, TcpTransport, UnregisteredExternalRegion,
    };

    fn make_checksums(offset: u32, data: &[u8]) -> WireWriteChecksums {
        let mut interior = Vec::new();
        let mut off = 0usize;
        while off + 4096 <= data.len() {
            interior.push(crc32c_block_4k(&data[off..off + 4096]));
            off += 4096;
        }
        let tail = (off < data.len()).then(|| crc32c_exact(&data[off..]));
        let _ = offset;
        WireWriteChecksums {
            head_edge_crc32c: None,
            interior_block_crc32c: interior,
            tail_edge_crc32c: tail,
        }
    }

    struct FakeOldHeadServer {
        fake_bytes: bytes::Bytes,
    }
    impl RpcHandler for FakeOldHeadServer {
        fn handle_rpc(
            &self,
            ctx: RpcContext,
            payload: bytes::Bytes,
        ) -> Pin<Box<dyn Future<Output = zulufs_common::Result<bytes::Bytes>> + Send + '_>>
        {
            let fake = self.fake_bytes.clone();
            Box::pin(async move {
                if RpcOpCode::from_u16(ctx.header.op_code) != Some(RpcOpCode::CraqFetchChunkRaw) {
                    return Err(ZulufsError::InvalidArgument("unexpected op".into()));
                }
                let req: CraqFetchChunkRawReq = zulufs_common::decode_compact(&payload)?;
                let send_len = fake.len().min(req.len as usize);
                let slice = fake.slice(..send_len);
                let cs = make_checksums(0, &slice);
                if let Some(win) = req.rma_window {
                    ctx.rma
                        .rma_write_to_remote(
                            ctx.peer_instance_id,
                            win,
                            0,
                            RmaWriteSource::Inline(slice),
                        )
                        .await?;
                    zulufs_common::encode_compact_bytes(&CraqFetchChunkRawResp {
                        chunk_id: req.chunk_id,
                        committed_version: ChunkVersion::new(
                            ChainEpoch(1),
                            zulufs_common::SliceSeq(1),
                        ),
                        tier: SlotTier::TinyKv,
                        logical_byte_len: fake.len() as u32,
                        truncate_seq: req.min_valid_truncate_seq,
                        bytes_read: send_len as u32,
                        checksums: cs,
                        inline_data: None,
                    })
                } else {
                    zulufs_common::encode_compact_bytes(&CraqFetchChunkRawResp {
                        chunk_id: req.chunk_id,
                        committed_version: ChunkVersion::new(
                            ChainEpoch(1),
                            zulufs_common::SliceSeq(1),
                        ),
                        tier: SlotTier::TinyKv,
                        logical_byte_len: fake.len() as u32,
                        truncate_seq: req.min_valid_truncate_seq,
                        bytes_read: send_len as u32,
                        checksums: cs,
                        inline_data: Some(slice.to_vec()),
                    })
                }
            })
        }
    }

    let cluster = EdquotE2eCluster::start().await;
    let s0 = cluster.meta.namespace_shard(HomeShardId(0)).unwrap();
    let kib = 1024usize;
    let mib = 1024 * 1024u64;

    let mut cfg = ZulufsClientConfig::new(cluster.meta_addrs.clone());
    cfg.heartbeat_interval = Duration::from_millis(100);
    let client = ZulufsClient::connect(cfg).await.expect("connect client");

    let q_dir = client
        .mkdir(InodeId::ROOT, "c30_e2e_q", 0o755)
        .await
        .unwrap()
        .inode_id;
    s0.set_dir_quota(SetDirQuotaReq {
        dir_ino: q_dir,
        max_bytes: (96 * kib) as u64,
        max_inodes: 0,
    })
    .await
    .unwrap();

    let (fh_q, q_attr) = client
        .create(q_dir, "victim.bin", 0o644, None)
        .await
        .unwrap();
    let (fh_u, u_attr) = client
        .create(InodeId::ROOT, "c30_unquoted.bin", 0o644, None)
        .await
        .unwrap();

    // Resolve authoritative storage Head chain for chunk 0 of `q_attr`.
    let ct = cluster
        .meta
        .placement()
        .get_chain_table()
        .await
        .unwrap()
        .chain_table;
    let av = cluster
        .meta
        .placement()
        .get_alloc_view(zulufs_common::GetAllocViewReq {
            alloc_view_id: q_attr.stripe_seed.alloc_view_id,
        })
        .await
        .unwrap()
        .alloc_view;
    let chunk0 = ChunkId::new(q_attr.inode_id, 0);
    let chain_id = q_attr.stripe_seed.resolve_chain(0, &av);
    let chain = ct.chains.get(&chain_id).expect("chain exists").clone();
    let head_tid = chain.head().expect("head target");
    let head_ep = EndpointAddr::from(ct.targets.get(&head_tid).unwrap().endpoint.as_str());
    let alt_chain_id = ct
        .chains
        .keys()
        .copied()
        .find(|&cid| cid != chain_id)
        .unwrap_or(chain_id);
    let alt_chain = ct.chains.get(&alt_chain_id).unwrap().clone();
    let alt_head_ep = EndpointAddr::from(
        ct.targets
            .get(&alt_chain.head().unwrap())
            .unwrap()
            .endpoint
            .as_str(),
    );

    let atk_tcp = TcpTransport::new();
    let atk_cfg = DualModeConfig::default();
    let atk_rdma = SimulatedRdmaBackend::new(Arc::clone(&atk_tcp), atk_cfg.rdma_rpc_timeout);
    let atk = DualModeTransport::with_rma(atk_tcp, atk_rdma, atk_cfg);
    let atk_pool = zulufs_io::AlignedBufferPool::new(BufferPoolConfig::default()).unwrap();

    // 5. Direct NsReserveChunksV2(chunk 1, min_write_end = 1) -> InvalidArgument.
    let bad_v2 = s0
        .reserve_chunks_v2(ReserveChunksV2Req {
            inode_id: q_attr.inode_id,
            target_chunk_idx: 1,
            sparse: true,
            min_write_end: Some(1),
        })
        .await
        .unwrap_err();
    assert!(matches!(bad_v2, ZulufsError::InvalidArgument(_)));

    // 6. Unauthenticated PlacementGetWriteCapKey -> PermissionDenied.
    let key_hdr = WireFrameHeader::new(
        RpcOpCode::PlacementGetWriteCapKey as u16,
        0,
        0,
        ChainEpoch(0),
        ChunkVersion::ZERO,
        0,
        0,
    );
    let key_req = GetWriteCapKeyReq {
        target_id: head_tid,
        boot_instance_id: 1,
        mask_nonce: [0x33u8; 16],
    };
    let key_err = atk
        .call_rpc(
            &cluster.meta_addrs[0],
            key_hdr,
            zulufs_common::encode_compact_bytes(&key_req).unwrap(),
        )
        .await
        .unwrap_err();
    assert!(matches!(key_err, ZulufsError::PermissionDenied(_)));

    // Obtain genuine 96 KiB WriteCapToken for victim and genuine UNLIMITED token for unquoted.
    let v2_q = s0
        .reserve_chunks_v2(ReserveChunksV2Req {
            inode_id: q_attr.inode_id,
            target_chunk_idx: 0,
            sparse: false,
            min_write_end: Some(4 * kib as u64),
        })
        .await
        .unwrap();
    let cap_96k = v2_q.write_cap.expect("signed finite write cap");
    assert_eq!(v2_q.paid_byte_limit, Some((96 * kib) as u64));

    let v2_u = s0
        .reserve_chunks_v2(ReserveChunksV2Req {
            inode_id: u_attr.inode_id,
            target_chunk_idx: 0,
            sparse: false,
            min_write_end: Some(4 * kib as u64),
        })
        .await
        .unwrap();
    let cap_unlim = v2_u.write_cap.expect("signed unlimited write cap");
    assert!(cap_unlim.is_unlimited());

    // Helper: send direct StorageWriteChunk with optional WriteCapToken.
    let send_raw_write =
        |op: RpcOpCode, cap_opt: Option<zulufs_common::WriteCapToken>, off: u32, data: Vec<u8>| {
            let atk = Arc::clone(&atk);
            let head_ep = head_ep.clone();
            let chain_ep = chain.chain_epoch;
            let pool = atk_pool.clone();
            async move {
                let flags = WIRE_FLAG_MUTATING
                    | if cap_opt.is_some() {
                        WIRE_FLAG_HAS_WRITE_CAP
                    } else {
                        0
                    };
                let hdr =
                    WireFrameHeader::new(op as u16, flags, 0, chain_ep, ChunkVersion::ZERO, 0, 0)
                        .with_chain_scope(chain_id, chain_ep, false);
                let cs = make_checksums(off, &data);
                if data.len() <= zulufs_common::TINY_KV_MAX_BYTES {
                    let req = StorageWriteChunkReq {
                        chain_id,
                        chain_epoch: chain_ep,
                        chunk_id: chunk0,
                        offset: off,
                        len: data.len() as u32,
                        truncate_seq: v2_q.truncate_seq,
                        min_valid_truncate_seq: 0,
                        commit_immediately: true,
                        stream_id: 99,
                        stream_base_offset: (op == RpcOpCode::StorageStreamSubblock).then_some(off),
                        checksums: cs,
                        inline_data: Some(data),
                        rma_window: None,
                    };
                    let inner = zulufs_common::encode_compact(&req).unwrap();
                    let payload = match cap_opt {
                        Some(c) => bytes::Bytes::from(prepend_write_cap(&c, &inner)),
                        None => bytes::Bytes::from(inner),
                    };
                    atk.call_rpc(&head_ep, hdr, payload).await
                } else {
                    let mut buf = pool
                        .alloc(
                            zulufs_io::HopChannel::ClientHop1,
                            zulufs_io::BufClass::for_len(data.len()).unwrap(),
                        )
                        .unwrap();
                    buf[..data.len()].copy_from_slice(&data);
                    let frozen = buf.freeze_len(data.len()).unwrap();
                    atk.call_rpc_with_rma(
                        &head_ep,
                        hdr,
                        RmaBufferOwner::ReadOnly(frozen),
                        data.len() as u32,
                        |desc| {
                            let req = StorageWriteChunkReq {
                                chain_id,
                                chain_epoch: chain_ep,
                                chunk_id: chunk0,
                                offset: off,
                                len: data.len() as u32,
                                truncate_seq: v2_q.truncate_seq,
                                min_valid_truncate_seq: 0,
                                commit_immediately: true,
                                stream_id: 99,
                                stream_base_offset: (op == RpcOpCode::StorageStreamSubblock)
                                    .then_some(off),
                                checksums: cs.clone(),
                                inline_data: None,
                                rma_window: Some(desc),
                            };
                            let inner = zulufs_common::encode_compact(&req).unwrap();
                            Ok(match cap_opt {
                                Some(c) => bytes::Bytes::from(prepend_write_cap(&c, &inner)),
                                None => bytes::Bytes::from(inner),
                            })
                        },
                    )
                    .await
                    .map(|(b, _)| b)
                }
            }
        };

    // 1. Raw unsigned StorageWriteChunk -> PermissionDenied.
    let err1 = send_raw_write(RpcOpCode::StorageWriteChunk, None, 0, vec![0xAA; 4 * kib])
        .await
        .unwrap_err();
    assert!(
        matches!(err1, ZulufsError::PermissionDenied(_)),
        "unsigned write must be rejected, got {err1:?}"
    );

    // 2. Tampered WriteCapToken (inflating paid_byte_limit) -> PermissionDenied.
    let mut tampered = cap_96k;
    tampered.paid_byte_limit = CHUNK_SIZE_BYTES as u64;
    let err2 = send_raw_write(
        RpcOpCode::StorageWriteChunk,
        Some(tampered),
        0,
        vec![0xBB; 4 * kib],
    )
    .await
    .unwrap_err();
    assert!(
        matches!(err2, ZulufsError::PermissionDenied(_)),
        "tampered write cap must be rejected, got {err2:?}"
    );

    // 3a. Signed 96 KiB cap writing [0..128 KiB) and [96 KiB..96 KiB + 1) -> QuotaExceeded.
    let err3a = send_raw_write(
        RpcOpCode::StorageWriteChunk,
        Some(cap_96k),
        0,
        vec![0xCC; 128 * kib],
    )
    .await
    .unwrap_err();
    assert_eq!(err3a.posix_error_kind(), PosixErrorKind::Edquot);
    let err3b = send_raw_write(
        RpcOpCode::StorageWriteChunk,
        Some(cap_96k),
        (96 * kib) as u32,
        vec![0xDD; 1],
    )
    .await
    .unwrap_err();
    assert_eq!(err3b.posix_error_kind(), PosixErrorKind::Edquot);

    // 3b. StorageStreamSubblock writing [0..128 KiB) -> QuotaExceeded.
    let err3c = send_raw_write(
        RpcOpCode::StorageStreamSubblock,
        Some(cap_96k),
        0,
        vec![0xEE; 128 * kib],
    )
    .await
    .unwrap_err();
    assert_eq!(err3c.posix_error_kind(), PosixErrorKind::Edquot);

    // 3c. CraqHydrateRedirect with patch_len = 128 KiB (using valid redirect-hydrate cap) -> QuotaExceeded.
    let rcap_96k_alt = s0
        .authorize_chunk_redirect(zulufs_common::AuthorizeChunkRedirectReq {
            chunk_id: chunk0,
            old_chain_id: chain_id,
            new_chain_id: alt_chain_id,
            observed_truncate_seq: v2_q.truncate_seq,
            min_write_end: Some(4096),
        })
        .await
        .unwrap()
        .write_cap;
    let hyd_big_patch = CraqHydrateRedirectReq {
        old_chain_id: chain_id,
        old_head_endpoint: head_ep.as_str().to_owned(),
        old_chain_epoch: chain.chain_epoch,
        new_chain_id: alt_chain_id,
        new_chain_epoch: alt_chain.chain_epoch,
        chunk_id: chunk0,
        patch_offset: 0,
        patch_len: (128 * kib) as u32,
        truncate_seq: v2_q.truncate_seq,
        min_valid_truncate_seq: 0,
        checksums: make_checksums(0, &vec![0x12; 128 * kib]),
        inline_data: None,
        rma_window: None,
    };
    let hyd_hdr = WireFrameHeader::new(
        RpcOpCode::CraqHydrateRedirect as u16,
        WIRE_FLAG_MUTATING | WIRE_FLAG_HAS_WRITE_CAP,
        0,
        alt_chain.chain_epoch,
        ChunkVersion::ZERO,
        0,
        0,
    )
    .with_chain_scope(alt_chain_id, alt_chain.chain_epoch, false);
    let hyd_big_err = atk
        .call_rpc(
            &alt_head_ep,
            hyd_hdr,
            bytes::Bytes::from(prepend_write_cap(
                &rcap_96k_alt,
                &zulufs_common::encode_compact(&hyd_big_patch).unwrap(),
            )),
        )
        .await
        .unwrap_err();
    assert_eq!(hyd_big_err.posix_error_kind(), PosixErrorKind::Edquot);

    // 3d. CraqHydrateRedirect amplification: 4 KiB patch + fake old_head returning 256 KiB -> SSRF PermissionDenied.
    let fake_tcp = TcpTransport::new();
    let fake_ep = fake_tcp
        .bind_and_serve(
            "127.0.0.1:0",
            Arc::new(FakeOldHeadServer {
                fake_bytes: bytes::Bytes::from(vec![0x99u8; 256 * kib]),
            }),
            None,
        )
        .await
        .unwrap();
    let small_patch = vec![0x34u8; 4 * kib];
    let hyd_amp = CraqHydrateRedirectReq {
        old_chain_id: chain_id,
        old_head_endpoint: fake_ep.as_str().to_owned(),
        old_chain_epoch: chain.chain_epoch,
        new_chain_id: alt_chain_id,
        new_chain_epoch: alt_chain.chain_epoch,
        chunk_id: chunk0,
        patch_offset: 0,
        patch_len: small_patch.len() as u32,
        truncate_seq: v2_q.truncate_seq,
        min_valid_truncate_seq: 0,
        checksums: make_checksums(0, &small_patch),
        inline_data: Some(small_patch),
        rma_window: None,
    };
    let hyd_amp_err = atk
        .call_rpc(
            &alt_head_ep,
            hyd_hdr,
            bytes::Bytes::from(prepend_write_cap(
                &rcap_96k_alt,
                &zulufs_common::encode_compact(&hyd_amp).unwrap(),
            )),
        )
        .await
        .unwrap_err();
    assert!(
        matches!(hyd_amp_err, ZulufsError::PermissionDenied(ref m) if m.contains("old_head_endpoint")),
        "unregistered fake old_head_endpoint must be blocked with PermissionDenied (SSRF defense), got {hyd_amp_err:?}"
    );
    fake_tcp.shutdown();

    // 3e. Real-chain CraqHydrateRedirect amplification: write 128 KiB on real old_head via an
    //     unquoted file, then hydrate onto alt_chain with a signed 96 KiB finite cap -> QuotaExceeded!
    let (fh_hyd, hyd_attr) = client
        .create(InodeId::ROOT, "c30_hyd_real.bin", 0o644, None)
        .await
        .unwrap();
    client
        .pwrite(&fh_hyd, 0, &vec![0x42u8; 128 * kib])
        .await
        .unwrap();
    let hyd_chunk0 = ChunkId::new(hyd_attr.inode_id, 0);
    let hyd_old_chain_id = hyd_attr.stripe_seed.resolve_chain(0, &av);
    let hyd_old_chain = ct.chains.get(&hyd_old_chain_id).unwrap().clone();
    let hyd_old_ep = EndpointAddr::from(
        ct.targets
            .get(&hyd_old_chain.head().unwrap())
            .unwrap()
            .endpoint
            .as_str(),
    );
    let hyd_alt_chain_id = ct
        .chains
        .keys()
        .copied()
        .find(|&cid| cid != hyd_old_chain_id)
        .unwrap();
    let hyd_alt_chain = ct.chains.get(&hyd_alt_chain_id).unwrap().clone();
    let hyd_alt_ep = EndpointAddr::from(
        ct.targets
            .get(&hyd_alt_chain.head().unwrap())
            .unwrap()
            .endpoint
            .as_str(),
    );
    let hyd_v2 = s0
        .reserve_chunks_v2(ReserveChunksV2Req {
            inode_id: hyd_attr.inode_id,
            target_chunk_idx: 0,
            sparse: false,
            min_write_end: Some(4 * kib as u64),
        })
        .await
        .unwrap();
    let cur_cap = hyd_v2.write_cap.unwrap();
    let cap_key =
        zulufs_common::derive_write_cap_signing_seed(&zulufs_common::default_node_auth_secret());
    let cap_96k_real = zulufs_common::WriteCapToken::sign_with_flags(
        &cap_key,
        hyd_attr.inode_id,
        0,
        hyd_alt_chain_id,
        hyd_v2.truncate_seq,
        cur_cap.cap_gen,
        cur_cap.shard_cap_epoch,
        zulufs_common::WRITE_CAP_FLAG_REDIRECT_HYDRATE,
        (96 * kib) as u64,
        zulufs_common::current_wall_ms().saturating_add(60_000),
    );
    let small_patch_real = vec![0x34u8; 4 * kib];
    let hyd_real_req = CraqHydrateRedirectReq {
        old_chain_id: hyd_old_chain_id,
        old_head_endpoint: hyd_old_ep.as_str().to_owned(),
        old_chain_epoch: hyd_old_chain.chain_epoch,
        new_chain_id: hyd_alt_chain_id,
        new_chain_epoch: hyd_alt_chain.chain_epoch,
        chunk_id: hyd_chunk0,
        patch_offset: 0,
        patch_len: small_patch_real.len() as u32,
        truncate_seq: hyd_v2.truncate_seq,
        min_valid_truncate_seq: 0,
        checksums: make_checksums(0, &small_patch_real),
        inline_data: Some(small_patch_real),
        rma_window: None,
    };
    let hyd_real_hdr = WireFrameHeader::new(
        RpcOpCode::CraqHydrateRedirect as u16,
        WIRE_FLAG_MUTATING | WIRE_FLAG_HAS_WRITE_CAP,
        0,
        hyd_alt_chain.chain_epoch,
        ChunkVersion::ZERO,
        0,
        0,
    )
    .with_chain_scope(hyd_alt_chain_id, hyd_alt_chain.chain_epoch, false);
    let hyd_real_err = atk
        .call_rpc(
            &hyd_alt_ep,
            hyd_real_hdr,
            bytes::Bytes::from(prepend_write_cap(
                &cap_96k_real,
                &zulufs_common::encode_compact(&hyd_real_req).unwrap(),
            )),
        )
        .await
        .unwrap_err();
    assert_eq!(
        hyd_real_err.posix_error_kind(),
        PosixErrorKind::Edquot,
        "real-chain hydrate exceeding finite 96 KiB cap must return Edquot, got {hyd_real_err:?}"
    );
    client.close(&fh_hyd).await.unwrap();

    // 4. Cross-inode UNLIMITED WriteCapToken replayed on quoted file -> PermissionDenied.
    let err4 = send_raw_write(
        RpcOpCode::StorageWriteChunk,
        Some(cap_unlim),
        0,
        vec![0xFF; 4 * kib],
    )
    .await
    .unwrap_err();
    assert!(
        matches!(err4, ZulufsError::PermissionDenied(_)),
        "cross-inode write cap replay must be rejected, got {err4:?}"
    );

    // Storage must still contain NO chunk for victim!
    for t in &cluster.targets {
        let r = t
            .read_range(ReadRangeReq {
                chunk_id: chunk0,
                offset: 0,
                len: 4096,
            })
            .await;
        assert!(matches!(r, Err(ZulufsError::ChunkNotFound(_))));
    }

    // 7. Honest ZulufsClient writes within 96 KiB succeed across pwrite, reopen+overwrite,
    //    pwrite_dma, and CheckpointWriter, while > 96 KiB returns Edquot.
    let pat_a = vec![0x51u8; 64 * kib];
    let pat_b = vec![0x62u8; 32 * kib];
    client.pwrite(&fh_q, 0, &pat_a).await.unwrap();
    client
        .pwrite(&fh_q, (64 * kib) as u64, &pat_b)
        .await
        .unwrap();
    assert_eq!(
        client
            .pwrite(&fh_q, (96 * kib) as u64, &[0x73u8; 1])
            .await
            .unwrap_err()
            .posix_error_kind(),
        PosixErrorKind::Edquot
    );
    client.close(&fh_q).await.unwrap();
    client.close(&fh_u).await.unwrap();

    // Verify exact readback via fresh open.
    let fh_rd = client
        .open(q_attr.inode_id, false, false, None)
        .await
        .unwrap()
        .0;
    let got_a = client.pread(q_attr.inode_id, 0, 64 * kib).await.unwrap();
    let got_b = client
        .pread(q_attr.inode_id, (64 * kib) as u64, 32 * kib)
        .await
        .unwrap();
    assert_eq!(got_a, pat_a);
    assert_eq!(got_b, pat_b);
    client.close(&fh_rd).await.unwrap();

    // Separate 96 KiB quota dir for pwrite_dma + CheckpointWriter checks.
    let q_dma = client
        .mkdir(InodeId::ROOT, "c30_e2e_dma", 0o755)
        .await
        .unwrap()
        .inode_id;
    s0.set_dir_quota(SetDirQuotaReq {
        dir_ino: q_dma,
        max_bytes: (96 * kib) as u64,
        max_inodes: 0,
    })
    .await
    .unwrap();
    let (fh_d, d_attr) = client.create(q_dma, "dma.bin", 0o644, None).await.unwrap();
    let backing = Arc::new(parking_lot::Mutex::new(vec![0x7Au8; 96 * kib]));
    let ptr = backing.lock().as_mut_ptr();
    // SAFETY: `backing` stays alive for the test duration.
    let region = unsafe {
        UnregisteredExternalRegion::new(
            ptr,
            96 * kib,
            Arc::clone(&backing) as Arc<dyn std::any::Any + Send + Sync>,
        )
    };
    let slice = ExternalRmaSlice::new(region, 0, 96 * kib, None).unwrap();
    client
        .pwrite_dma_with_origin(&fh_d, 0, slice, zulufs_client::MutationOrigin::Usrbio)
        .await
        .unwrap();
    client.close(&fh_d).await.unwrap();
    let fh_d_rd = client
        .open(d_attr.inode_id, false, false, None)
        .await
        .unwrap()
        .0;
    assert_eq!(
        client.pread(d_attr.inode_id, 0, 96 * kib).await.unwrap(),
        vec![0x7Au8; 96 * kib]
    );
    client.close(&fh_d_rd).await.unwrap();

    // CheckpointWriter within 96 KiB succeeds after raising quota or on a fresh 96 KiB dir.
    let q_ck = client
        .mkdir(InodeId::ROOT, "c30_e2e_ck", 0o755)
        .await
        .unwrap()
        .inode_id;
    s0.set_dir_quota(SetDirQuotaReq {
        dir_ino: q_ck,
        max_bytes: mib,
        max_inodes: 0,
    })
    .await
    .unwrap();
    let mut ck = client
        .create_checkpoint_writer(q_ck, "ck.bin", 0o644, None, 1)
        .await
        .unwrap();
    let ck_data = vec![0x8Cu8; 96 * kib];
    ck.write(&ck_data).await.unwrap();
    let ck_attr = ck
        .seal_and_atomic_rename(q_ck, "ck_final.bin")
        .await
        .unwrap();
    let fh_ck_rd = client
        .open(ck_attr.inode_id, false, false, None)
        .await
        .unwrap()
        .0;
    assert_eq!(
        client.pread(ck_attr.inode_id, 0, 96 * kib).await.unwrap(),
        ck_data
    );
    client.close(&fh_ck_rd).await.unwrap();

    client.shutdown();
    cluster.shutdown().await;
}

/// Cycle 31 E2E regression:
/// 1. Unquoted `UNLIMITED` cap is bounded by `reserved_upper_bound * CHUNK_SIZE_BYTES` (rejects
///    chunk 99) and revoked immediately on cross-quota `rename` and `seal_and_atomic_rename`.
/// 2. Setting `SetDirQuota` on an unquoted dir revokes pre-existing `UNLIMITED` caps via shard epoch.
/// 3. `CloseFile` quota reservation refund revokes a previously saved cap on storage.
/// 4. Direct unauthenticated client RPCs to storage peer/admin mutation ops all fail `PermissionDenied`.
/// 5. Rolling-upgrade recovery: `mark_legacy_no_write_cap_shard(0)` recovers cleanly on `pwrite`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cycle31_cross_quota_rename_revokes_unlimited_cap_peer_rpcs_blocked_and_rolling_upgrade_recovers()
 {
    use zulufs_common::{
        ChunkVersion, CraqCommitCleanReq, CraqForwardDeleteReq, CraqForwardTruncateReq,
        CraqForwardWriteReq, CraqSplicePendingDirtyReq, ReserveChunksV2Req, RpcOpCode,
        StorageDeleteChunkReq, StorageRevokeWriteCapReq, StorageTombstoneRedirectedReq,
        StorageTruncateChunkReq, StorageWriteChunkReq, WIRE_FLAG_HAS_WRITE_CAP, WIRE_FLAG_MUTATING,
        WireFrameHeader, WireWriteChecksums, crc32c_block_4k, prepend_write_cap,
    };
    use zulufs_transport::{DualModeConfig, DualModeTransport, TcpTransport};

    fn cs4k(data: &[u8]) -> WireWriteChecksums {
        let mut interior = Vec::new();
        let mut off = 0usize;
        while off + 4096 <= data.len() {
            interior.push(crc32c_block_4k(&data[off..off + 4096]));
            off += 4096;
        }
        WireWriteChecksums {
            head_edge_crc32c: None,
            interior_block_crc32c: interior,
            tail_edge_crc32c: None,
        }
    }

    let cluster = EdquotE2eCluster::start().await;
    let s0 = cluster.meta.namespace_shard(HomeShardId(0)).unwrap();
    let kib = 1024usize;
    let mut cfg = ZulufsClientConfig::new(cluster.meta_addrs.clone());
    cfg.heartbeat_interval = Duration::from_millis(100);
    let client = ZulufsClient::connect(cfg).await.expect("connect client");

    let q_dir = client
        .mkdir(InodeId::ROOT, "c31_qdir", 0o755)
        .await
        .unwrap()
        .inode_id;
    s0.set_dir_quota(SetDirQuotaReq {
        dir_ino: q_dir,
        max_bytes: (128 * kib) as u64,
        max_inodes: 0,
    })
    .await
    .unwrap();
    let q_open_dir = client
        .mkdir(InodeId::ROOT, "c31_qopen", 0o755)
        .await
        .unwrap()
        .inode_id;
    s0.set_dir_quota(SetDirQuotaReq {
        dir_ino: q_open_dir,
        max_bytes: 128 * 1024 * 1024,
        max_inodes: 0,
    })
    .await
    .unwrap();

    let src_dir = client
        .mkdir(InodeId::ROOT, "c31_src", 0o755)
        .await
        .unwrap()
        .inode_id;
    let (fh_mv, mv_attr) = client.create(src_dir, "mv.bin", 0o644, None).await.unwrap();
    let v2_mv = s0
        .reserve_chunks_v2(ReserveChunksV2Req {
            inode_id: mv_attr.inode_id,
            target_chunk_idx: 0,
            sparse: false,
            min_write_end: Some(4 * kib as u64),
        })
        .await
        .unwrap();
    let old_unlim_cap = v2_mv.write_cap.unwrap();
    assert!(old_unlim_cap.is_unlimited());

    let ct = cluster
        .meta
        .placement()
        .get_chain_table()
        .await
        .unwrap()
        .chain_table;
    let av = cluster
        .meta
        .placement()
        .get_alloc_view(zulufs_common::GetAllocViewReq {
            alloc_view_id: mv_attr.stripe_seed.alloc_view_id,
        })
        .await
        .unwrap()
        .alloc_view;
    let cid = mv_attr.stripe_seed.resolve_chain(0, &av);
    let chain = ct.chains.get(&cid).unwrap().clone();
    let head_ep = EndpointAddr::from(
        ct.targets
            .get(&chain.head().unwrap())
            .unwrap()
            .endpoint
            .as_str(),
    );
    let atk = DualModeTransport::tcp_only(TcpTransport::new(), DualModeConfig::default());

    let raw_write = |ino: InodeId,
                     chunk_idx: u32,
                     tseq: u32,
                     cap: zulufs_common::WriteCapToken,
                     data: Vec<u8>| {
        let atk = Arc::clone(&atk);
        let head_ep = head_ep.clone();
        let chain_ep = chain.chain_epoch;
        async move {
            let hdr = WireFrameHeader::new(
                RpcOpCode::StorageWriteChunk as u16,
                WIRE_FLAG_MUTATING | WIRE_FLAG_HAS_WRITE_CAP,
                0,
                chain_ep,
                ChunkVersion::ZERO,
                0,
                0,
            )
            .with_chain_scope(cid, chain_ep, false);
            let req = StorageWriteChunkReq {
                chain_id: cid,
                chain_epoch: chain_ep,
                chunk_id: ChunkId::new(ino, chunk_idx),
                offset: 0,
                len: data.len() as u32,
                truncate_seq: tseq,
                min_valid_truncate_seq: 0,
                commit_immediately: true,
                stream_id: 1,
                stream_base_offset: None,
                checksums: cs4k(&data),
                inline_data: Some(data),
                rma_window: None,
            };
            let inner = zulufs_common::encode_compact(&req).unwrap();
            atk.call_rpc(
                &head_ep,
                hdr,
                bytes::Bytes::from(prepend_write_cap(&cap, &inner)),
            )
            .await
        }
    };

    // 1a. UNLIMITED cap bounded by reserved_upper_bound * CHUNK_SIZE_BYTES rejects chunk 99.
    assert!(matches!(
        raw_write(
            mv_attr.inode_id,
            99,
            v2_mv.truncate_seq,
            old_unlim_cap,
            vec![0x11; 4 * kib],
        )
        .await
        .unwrap_err(),
        ZulufsError::PermissionDenied(_)
    ));

    // 1b. Open-writer cross-quota rename into q_open_dir revokes pre-move UNLIMITED cap on storage;
    //     honest client refreshes, then moving closed file into tight 128 KiB q_dir enforces Edquot.
    client
        .rename(src_dir, "mv.bin", q_open_dir, "mv.bin")
        .await
        .unwrap();
    assert!(matches!(
        raw_write(
            mv_attr.inode_id,
            0,
            v2_mv.truncate_seq,
            old_unlim_cap,
            vec![0x22; 4 * kib],
        )
        .await
        .unwrap_err(),
        ZulufsError::PermissionDenied(_)
    ));
    client
        .pwrite(&fh_mv, 0, &vec![0x33; 64 * kib])
        .await
        .unwrap();
    client.close(&fh_mv).await.unwrap();
    client
        .rename(q_open_dir, "mv.bin", q_dir, "mv.bin")
        .await
        .unwrap();
    let (fh_mv, _) = client
        .open(mv_attr.inode_id, true, false, None)
        .await
        .unwrap();
    assert_eq!(
        client
            .pwrite(&fh_mv, (128 * kib) as u64, &[0x44; 1])
            .await
            .unwrap_err()
            .posix_error_kind(),
        PosixErrorKind::Edquot
    );
    client.close(&fh_mv).await.unwrap();

    // 1b-ii. Closed-file cross-quota rename straight from unquoted src_dir into tight 128 KiB q_dir
    //        (unquoted CloseFile does not bump cap_gen) still revokes pre-move UNLIMITED cap!
    let (fh_cmv, cmv_attr) = client
        .create(src_dir, "closed_mv.bin", 0o644, None)
        .await
        .unwrap();
    let cmv_v2 = s0
        .reserve_chunks_v2(ReserveChunksV2Req {
            inode_id: cmv_attr.inode_id,
            target_chunk_idx: 0,
            sparse: false,
            min_write_end: Some(4 * kib as u64),
        })
        .await
        .unwrap();
    let cmv_old_cap = cmv_v2.write_cap.unwrap();
    assert!(cmv_old_cap.is_unlimited());
    client.close(&fh_cmv).await.unwrap();
    client
        .rename(src_dir, "closed_mv.bin", q_dir, "closed_mv.bin")
        .await
        .unwrap();
    assert!(matches!(
        raw_write(
            cmv_attr.inode_id,
            0,
            cmv_v2.truncate_seq,
            cmv_old_cap,
            vec![0x29; 4 * kib],
        )
        .await
        .unwrap_err(),
        ZulufsError::PermissionDenied(_)
    ));

    // 1c. Cross-quota seal_and_atomic_rename revokes pre-move UNLIMITED cap.
    let mut ck = client
        .create_checkpoint_writer(src_dir, "ck_tmp.bin", 0o644, None, 1)
        .await
        .unwrap();
    ck.write(&vec![0x55; 4 * kib]).await.unwrap();
    let sealed_ino = ck
        .seal_and_atomic_rename(q_dir, "ck_in_q.bin")
        .await
        .unwrap()
        .inode_id;
    let sealed_v2 = s0
        .reserve_chunks_v2(ReserveChunksV2Req {
            inode_id: sealed_ino,
            target_chunk_idx: 0,
            sparse: false,
            min_write_end: Some(4 * kib as u64),
        })
        .await
        .unwrap();
    let cap_in_q = sealed_v2.write_cap.unwrap();
    assert!(!cap_in_q.is_unlimited());

    // 2. Setting SetDirQuota on src_dir revokes pre-existing UNLIMITED cap via shard epoch.
    let (fh_s, s_attr) = client.create(src_dir, "s.bin", 0o644, None).await.unwrap();
    let s_v2 = s0
        .reserve_chunks_v2(ReserveChunksV2Req {
            inode_id: s_attr.inode_id,
            target_chunk_idx: 0,
            sparse: false,
            min_write_end: Some(4 * kib as u64),
        })
        .await
        .unwrap();
    let s_unlim_cap = s_v2.write_cap.unwrap();
    assert!(s_unlim_cap.is_unlimited());
    s0.set_dir_quota(SetDirQuotaReq {
        dir_ino: src_dir,
        max_bytes: (128 * kib) as u64,
        max_inodes: 0,
    })
    .await
    .unwrap();
    assert!(matches!(
        raw_write(
            s_attr.inode_id,
            0,
            s_v2.truncate_seq,
            s_unlim_cap,
            vec![0x66; 4 * kib],
        )
        .await
        .unwrap_err(),
        ZulufsError::PermissionDenied(_)
    ));
    client.pwrite(&fh_s, 0, &vec![0x77; 4 * kib]).await.unwrap();

    // 3. CloseFile quota refund revokes previously saved cap on storage.
    let (fh_cl, cl_attr) = client
        .create(q_open_dir, "cl.bin", 0o644, None)
        .await
        .unwrap();
    let cl_v2 = s0
        .reserve_chunks_v2(ReserveChunksV2Req {
            inode_id: cl_attr.inode_id,
            target_chunk_idx: 0,
            sparse: false,
            min_write_end: Some(4 * kib as u64),
        })
        .await
        .unwrap();
    let cl_cap = cl_v2.write_cap.unwrap();
    client.close(&fh_cl).await.unwrap();
    assert!(matches!(
        raw_write(
            cl_attr.inode_id,
            0,
            cl_v2.truncate_seq,
            cl_cap,
            vec![0x88; 4 * kib],
        )
        .await
        .unwrap_err(),
        ZulufsError::PermissionDenied(_)
    ));

    // 4. Direct unauthenticated client RPCs to storage peer/admin ops ALL fail PermissionDenied.
    let unauth_ops: Vec<(RpcOpCode, bytes::Bytes)> = vec![
        (
            RpcOpCode::CraqForwardWrite,
            zulufs_common::encode_compact_bytes(&CraqForwardWriteReq {
                chain_id: cid,
                chain_epoch: chain.chain_epoch,
                chunk_id: ChunkId::new(mv_attr.inode_id, 0),
                assigned_version: ChunkVersion::new(chain.chain_epoch, zulufs_common::SliceSeq(1)),
                prev_chunk_version: ChunkVersion::ZERO,
                offset: 0,
                len: 0,
                subblock_mask: 0,
                truncate_seq: 0,
                min_valid_truncate_seq: 0,
                commit_immediately: false,
                is_tiny_v1: false,
                checksums: cs4k(&[]),
                inline_data: Some(Vec::new()),
                rma_window: None,
            })
            .unwrap(),
        ),
        (
            RpcOpCode::CraqCommitClean,
            zulufs_common::encode_compact_bytes(&CraqCommitCleanReq {
                chain_id: cid,
                chain_epoch: chain.chain_epoch,
                chunk_id: ChunkId::new(mv_attr.inode_id, 0),
                committed_version: ChunkVersion::ZERO,
                clean_subblock_mask: 0,
                rollback_uncommitted_above: false,
            })
            .unwrap(),
        ),
        (
            RpcOpCode::CraqForwardTruncate,
            zulufs_common::encode_compact_bytes(&CraqForwardTruncateReq {
                chain_id: cid,
                chain_epoch: chain.chain_epoch,
                chunk_id: ChunkId::new(mv_attr.inode_id, 0),
                assigned_version: ChunkVersion::new(chain.chain_epoch, zulufs_common::SliceSeq(1)),
                prev_chunk_version: ChunkVersion::ZERO,
                new_len: 0,
                truncate_seq: 1,
                min_valid_truncate_seq: 0,
            })
            .unwrap(),
        ),
        (
            RpcOpCode::CraqForwardDelete,
            zulufs_common::encode_compact_bytes(&CraqForwardDeleteReq {
                chain_id: cid,
                chain_epoch: chain.chain_epoch,
                chunk_id: ChunkId::new(mv_attr.inode_id, 0),
                assigned_version: ChunkVersion::new(chain.chain_epoch, zulufs_common::SliceSeq(1)),
                prev_chunk_version: ChunkVersion::ZERO,
                cutoff_truncate_seq: None,
            })
            .unwrap(),
        ),
        (
            RpcOpCode::CraqSplicePendingDirty,
            zulufs_common::encode_compact_bytes(&CraqSplicePendingDirtyReq {
                chain_id: cid,
                chain_epoch: chain.chain_epoch,
                sender_pdirty_chunks: Vec::new(),
            })
            .unwrap(),
        ),
        (
            RpcOpCode::StorageDeleteChunk,
            zulufs_common::encode_compact_bytes(&StorageDeleteChunkReq {
                chain_id: cid,
                chain_epoch: chain.chain_epoch,
                chunk_id: ChunkId::new(mv_attr.inode_id, 0),
                cutoff_truncate_seq: None,
            })
            .unwrap(),
        ),
        (
            RpcOpCode::StorageTruncateChunk,
            zulufs_common::encode_compact_bytes(&StorageTruncateChunkReq {
                chain_id: cid,
                chain_epoch: chain.chain_epoch,
                chunk_id: ChunkId::new(mv_attr.inode_id, 0),
                new_len: 0,
                truncate_seq: 1,
            })
            .unwrap(),
        ),
        (
            RpcOpCode::StorageTombstoneRedirected,
            zulufs_common::encode_compact_bytes(&StorageTombstoneRedirectedReq {
                chain_id: cid,
                chain_epoch: chain.chain_epoch,
                chunk_id: ChunkId::new(mv_attr.inode_id, 0),
                new_chain_id: cid,
                freeze_only: true,
            })
            .unwrap(),
        ),
        (
            RpcOpCode::StorageRevokeWriteCap,
            zulufs_common::encode_compact_bytes(&StorageRevokeWriteCapReq {
                shard_id: HomeShardId(0),
                inode_min_cap_gen: Some((mv_attr.inode_id, 999)),
                min_shard_cap_epoch: None,
                retention_until_ms: 0,
            })
            .unwrap(),
        ),
    ];
    for (op, body) in unauth_ops {
        let hdr = WireFrameHeader::new(
            op as u16,
            WIRE_FLAG_MUTATING,
            0,
            chain.chain_epoch,
            ChunkVersion::ZERO,
            0,
            0,
        )
        .with_chain_scope(cid, chain.chain_epoch, false);
        let err = atk.call_rpc(&head_ep, hdr, body).await.unwrap_err();
        assert!(
            matches!(err, ZulufsError::PermissionDenied(_)),
            "unauthenticated {op:?} must return PermissionDenied, got {err:?}"
        );
    }

    // 5. Rolling-upgrade recovery: mark_legacy_no_write_cap_shard(0) recovers on next pwrite.
    let (fh_mv, _) = client
        .open(mv_attr.inode_id, true, false, None)
        .await
        .unwrap();
    client.session().invalidate_write_cap(mv_attr.inode_id);
    client
        .session()
        .mark_legacy_no_write_cap_shard(HomeShardId(0));
    assert!(
        client
            .session()
            .is_legacy_no_write_cap_shard(HomeShardId(0))
    );
    client
        .pwrite(&fh_mv, 0, &vec![0x99; 4 * kib])
        .await
        .unwrap();
    assert!(
        !client
            .session()
            .is_legacy_no_write_cap_shard(HomeShardId(0)),
        "legacy_no_write_cap_shards must clear once storage rejects unsigned write and client refreshes V2 cap"
    );

    client.close(&fh_s).await.unwrap();
    client.close(&fh_mv).await.unwrap();
    atk.tcp().shutdown();
    client.shutdown();
    cluster.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cycle32_losing_redirect_and_stale_tseq_override_cleans_up_orphan_via_meta() {
    use zulufs_common::{
        ChainId, ChunkVersion, RecordChunkStripeOverrideReq, ReserveChunksV2Req, RpcOpCode,
        StorageDeleteChunkReq, StorageWriteChunkReq, WIRE_FLAG_HAS_WRITE_CAP, WIRE_FLAG_MUTATING,
        WireFrameHeader, WireWriteChecksums, crc32c_block_4k, prepend_write_cap,
    };
    use zulufs_transport::{DualModeConfig, DualModeTransport, TcpTransport};

    fn cs4k(data: &[u8]) -> WireWriteChecksums {
        let mut interior = Vec::new();
        let mut off = 0usize;
        while off + 4096 <= data.len() {
            interior.push(crc32c_block_4k(&data[off..off + 4096]));
            off += 4096;
        }
        WireWriteChecksums {
            head_edge_crc32c: None,
            interior_block_crc32c: interior,
            tail_edge_crc32c: None,
        }
    }

    // Start a 3-target cluster with replication_factor = 1 so we get 3 independent chains.
    let kv = Arc::new(MemoryEngine::new());
    let cfg = MetaServerConfig {
        node_id: 1,
        bind_addr: "127.0.0.1:0".into(),
        shards: vec![HomeShardId(0)],
        placement: PlacementConfig {
            replication_factor: 1,
            target_grace_ms: 2_500,
            ..PlacementConfig::default()
        },
        namespace: NamespaceConfig {
            home_shard: HomeShardId(0),
            session_grace_ms: 750,
            split_threshold: 65_536,
            trash_retention_ms: 0,
        },
        election_timeout_min_ms: 150,
        election_timeout_max_ms: 300,
        heartbeat_interval_ms: 40,
        snapshot_logs_since_last: 500,
        background_sweep_interval: Duration::from_millis(40),
        ..MetaServerConfig::default()
    };
    let meta = MetaServer::start(cfg, kv).await.unwrap();
    let ep = meta.endpoint().clone();
    let mut members = BTreeMap::new();
    members.insert(1u64, ep.clone());
    meta.initialize_cluster(members).await.unwrap();
    let deadline = Instant::now() + Duration::from_secs(5);
    while Instant::now() < deadline {
        if meta.placement().is_leader() && meta.namespace_shard(HomeShardId(0)).unwrap().is_leader()
        {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let s0 = meta.namespace_shard(HomeShardId(0)).unwrap();
    s0.bootstrap_root().await.unwrap();
    meta.placement()
        .register_shard(PlacementRegisterShardReq {
            shard_id: HomeShardId(0),
            endpoints: vec![ep.as_str().to_owned()],
        })
        .await
        .unwrap();

    let meta_addrs = vec![ep];
    let mut storages = Vec::new();
    let mut targets = Vec::new();
    let mut dirs = Vec::new();
    for tid in 1..=3u32 {
        let td = tempfile::tempdir().unwrap();
        let mut tcfg = StorageTargetConfig::miniaturized_for_test(td.path());
        tcfg.target_id = TargetId(tid);
        tcfg.virtual_slices = 4;
        tcfg.workers = 2;
        tcfg.direct_io = false;
        tcfg.sync_wal = false;
        tcfg.sync_data_on_write = false;
        tcfg.buffer_pool_config.super_region_bytes = 64 * 1024 * 1024;
        let skv = Arc::new(MemoryEngine::new());
        let target = Arc::new(
            StorageTarget::open_with_kv(tcfg, skv, IoDriver::with_default_portable().unwrap())
                .await
                .unwrap(),
        );
        let srv = StorageRpcServer::start_with_dram_ring(
            StorageRpcServerConfig {
                target_id: TargetId(tid),
                host_id: HostId(tid),
                bind_addr: "127.0.0.1:0".into(),
                meta_endpoints: meta_addrs.clone(),
                boot_instance_id: 5000 + u64::from(tid),
                heartbeat_interval: Duration::from_millis(200),
            },
            Arc::clone(&target),
            zulufs_storage::Tier0DramRingConfig::miniaturized_for_test(16 * 1024 * 1024),
        )
        .await
        .unwrap();
        storages.push(srv);
        targets.push(target);
        dirs.push(td);
    }
    for s in &storages {
        s.refresh_chain_table().await.unwrap();
    }
    let ct = meta
        .placement()
        .get_chain_table()
        .await
        .unwrap()
        .chain_table;
    assert!(
        ct.chains.len() >= 3,
        "expected >=3 RF=1 chains, got {}",
        ct.chains.len()
    );

    let mut ccfg = ZulufsClientConfig::new(meta_addrs);
    ccfg.heartbeat_interval = Duration::from_millis(100);
    let client = ZulufsClient::connect(ccfg).await.unwrap();
    let (fh, f) = client
        .create(InodeId::ROOT, "c32_orphan.bin", 0o644, None)
        .await
        .unwrap();
    let chunk_id = ChunkId::new(f.inode_id, 0);
    let view = meta
        .placement()
        .fsm()
        .get_alloc_view(f.stripe_seed.alloc_view_id)
        .unwrap();
    let def_chain = f.stripe_seed.resolve_chain(0, &view);
    let mut alt_chains: Vec<ChainId> = ct
        .chains
        .keys()
        .copied()
        .filter(|&c| c != def_chain)
        .collect();
    alt_chains.sort_by_key(|c| c.0);
    let winner_chain = alt_chains[0];
    let orphan_chain = alt_chains[1];
    let orphan_entry = ct.chains.get(&orphan_chain).unwrap();
    let orphan_tid = orphan_entry.head().unwrap();
    let orphan_target = &targets[(orphan_tid.0 - 1) as usize];
    let orphan_ep = EndpointAddr::from(ct.targets.get(&orphan_tid).unwrap().endpoint.as_str());

    let res = s0
        .reserve_chunks_v2(ReserveChunksV2Req {
            inode_id: f.inode_id,
            target_chunk_idx: 0,
            sparse: false,
            min_write_end: Some(4096),
        })
        .await
        .unwrap();
    let def_cap = res.write_cap.unwrap();
    let cap_key =
        zulufs_common::derive_write_cap_signing_seed(&zulufs_common::default_node_auth_secret());
    let cap = zulufs_common::WriteCapToken::sign(
        &cap_key,
        f.inode_id,
        0,
        orphan_chain,
        res.truncate_seq,
        def_cap.cap_gen,
        def_cap.shard_cap_epoch,
        res.paid_byte_limit,
        zulufs_common::current_wall_ms().saturating_add(60_000),
    );

    // Seed an orphan chunk directly on orphan_chain at truncate_seq = 0.
    let tcp = TcpTransport::new();
    let tr = DualModeTransport::tcp_only(Arc::clone(&tcp), DualModeConfig::default());
    let data = vec![0x77u8; 4096];
    let write_inner = zulufs_common::encode_compact(&StorageWriteChunkReq {
        chain_id: orphan_chain,
        chain_epoch: orphan_entry.chain_epoch,
        chunk_id,
        offset: 0,
        len: 4096,
        truncate_seq: 0,
        min_valid_truncate_seq: 0,
        commit_immediately: true,
        stream_id: 0,
        stream_base_offset: None,
        checksums: cs4k(&data),
        inline_data: Some(data.clone()),
        rma_window: None,
    })
    .unwrap();
    let whdr = WireFrameHeader::new(
        RpcOpCode::StorageWriteChunk as u16,
        WIRE_FLAG_HAS_WRITE_CAP | WIRE_FLAG_MUTATING,
        1,
        orphan_entry.chain_epoch,
        ChunkVersion::ZERO,
        0,
        0,
    )
    .with_chain_scope(orphan_chain, orphan_entry.chain_epoch, false);
    tr.call_rpc(
        &orphan_ep,
        whdr,
        bytes::Bytes::from(prepend_write_cap(&cap, &write_inner)),
    )
    .await
    .unwrap();

    // Unauthenticated client delete must remain denied.
    let del_inner = zulufs_common::encode_compact_bytes(&StorageDeleteChunkReq {
        chain_id: orphan_chain,
        chain_epoch: orphan_entry.chain_epoch,
        chunk_id,
        cutoff_truncate_seq: None,
    })
    .unwrap();
    let dhdr = WireFrameHeader::new(
        RpcOpCode::StorageDeleteChunk as u16,
        WIRE_FLAG_MUTATING,
        2,
        orphan_entry.chain_epoch,
        ChunkVersion::ZERO,
        0,
        0,
    )
    .with_chain_scope(orphan_chain, orphan_entry.chain_epoch, false);
    assert!(matches!(
        tr.call_rpc(&orphan_ep, dhdr, del_inner).await.unwrap_err(),
        ZulufsError::PermissionDenied(_)
    ));

    // Winner authorizes and commits def_chain -> winner_chain.
    s0.authorize_chunk_redirect(zulufs_common::AuthorizeChunkRedirectReq {
        chunk_id,
        old_chain_id: def_chain,
        new_chain_id: winner_chain,
        observed_truncate_seq: 0,
        min_write_end: Some(4096),
    })
    .await
    .unwrap();
    s0.record_chunk_stripe_override(RecordChunkStripeOverrideReq {
        chunk_id,
        old_chain_id: Some(def_chain),
        new_chain_id: winner_chain,
        observed_truncate_seq: Some(0),
    })
    .await
    .unwrap();

    // 1. Losing redirect (ChunkRedirectedRefreshMeta) cleans up orphan_chain via Meta.
    let err1 = s0
        .record_chunk_stripe_override(RecordChunkStripeOverrideReq {
            chunk_id,
            old_chain_id: Some(def_chain),
            new_chain_id: orphan_chain,
            observed_truncate_seq: Some(0),
        })
        .await
        .unwrap_err();
    assert!(matches!(
        err1,
        ZulufsError::ChunkRedirectedRefreshMeta {
            new_chain_id: Some(c),
            ..
        } if c == winner_chain
    ));
    let meta_after_loss = orphan_target
        .meta_store()
        .get_chunk_meta(&**orphan_target.kv(), orphan_chain, chunk_id)
        .await
        .unwrap();
    assert!(
        meta_after_loss.is_none(),
        "Meta must delete orphaned chunk on losing ChunkRedirectedRefreshMeta"
    );

    // 2. Re-seed orphan_chain with a distinct request_id at truncate_seq=0, grow then shrink
    //    the inode so truncate_seq is strictly >= 1, and lose via StaleTruncateSeq.
    let whdr2 = WireFrameHeader::new(
        RpcOpCode::StorageWriteChunk as u16,
        WIRE_FLAG_HAS_WRITE_CAP | WIRE_FLAG_MUTATING,
        3,
        orphan_entry.chain_epoch,
        ChunkVersion::ZERO,
        0,
        0,
    )
    .with_chain_scope(orphan_chain, orphan_entry.chain_epoch, false);
    tr.call_rpc(
        &orphan_ep,
        whdr2,
        bytes::Bytes::from(prepend_write_cap(&cap, &write_inner)),
    )
    .await
    .unwrap();
    client.truncate(f.inode_id, 4096).await.unwrap();
    client.truncate(f.inode_id, 0).await.unwrap();
    let new_tseq = client.getattr(f.inode_id).await.unwrap().attr.truncate_seq;
    assert!(
        new_tseq >= 1,
        "expected truncate_seq >= 1 after grow+shrink"
    );
    let err2 = s0
        .record_chunk_stripe_override(RecordChunkStripeOverrideReq {
            chunk_id,
            old_chain_id: Some(winner_chain),
            new_chain_id: orphan_chain,
            observed_truncate_seq: Some(0),
        })
        .await
        .unwrap_err();
    assert!(matches!(
        err2,
        ZulufsError::StaleTruncateSeq {
            expected_min,
            actual: 0,
        } if expected_min == new_tseq
    ));
    let meta_after_stale = orphan_target
        .meta_store()
        .get_chunk_meta(&**orphan_target.kv(), orphan_chain, chunk_id)
        .await
        .unwrap();
    assert!(
        meta_after_stale.is_none(),
        "Meta must delete orphaned chunk on losing StaleTruncateSeq"
    );

    client.close(&fh).await.unwrap();
    tcp.shutdown();
    client.shutdown();
    for s in storages {
        s.shutdown();
    }
    meta.shutdown().await;
    drop(dirs);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cycle33_write_cap_blocks_cross_chain_replay_and_reclaims_abandoned_redirect_candidates() {
    use zulufs_common::{
        AuthorizeChunkRedirectReq, ChainId, ChunkVersion, CraqHydrateRedirectReq,
        ReserveChunksV2Req, RpcOpCode, StorageWriteChunkReq, WIRE_FLAG_HAS_WRITE_CAP,
        WIRE_FLAG_MUTATING, WireFrameHeader, WireWriteChecksums, crc32c_block_4k,
        prepend_write_cap,
    };
    use zulufs_transport::{DualModeConfig, DualModeTransport, TcpTransport};

    fn cs4k(data: &[u8]) -> WireWriteChecksums {
        let mut interior = Vec::new();
        let mut off = 0usize;
        while off + 4096 <= data.len() {
            interior.push(crc32c_block_4k(&data[off..off + 4096]));
            off += 4096;
        }
        WireWriteChecksums {
            head_edge_crc32c: None,
            interior_block_crc32c: interior,
            tail_edge_crc32c: None,
        }
    }

    let kv = Arc::new(MemoryEngine::new());
    let cfg = MetaServerConfig {
        node_id: 1,
        bind_addr: "127.0.0.1:0".into(),
        shards: vec![HomeShardId(0)],
        placement: PlacementConfig {
            replication_factor: 1,
            target_grace_ms: 2_500,
            ..PlacementConfig::default()
        },
        namespace: NamespaceConfig {
            home_shard: HomeShardId(0),
            session_grace_ms: 750,
            split_threshold: 65_536,
            trash_retention_ms: 0,
        },
        election_timeout_min_ms: 150,
        election_timeout_max_ms: 300,
        heartbeat_interval_ms: 40,
        snapshot_logs_since_last: 500,
        background_sweep_interval: Duration::from_millis(40),
        ..MetaServerConfig::default()
    };
    let meta = MetaServer::start(cfg, kv).await.unwrap();
    let ep = meta.endpoint().clone();
    let mut members = BTreeMap::new();
    members.insert(1u64, ep.clone());
    meta.initialize_cluster(members).await.unwrap();
    let deadline = Instant::now() + Duration::from_secs(5);
    while Instant::now() < deadline {
        if meta.placement().is_leader() && meta.namespace_shard(HomeShardId(0)).unwrap().is_leader()
        {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let s0 = meta.namespace_shard(HomeShardId(0)).unwrap();
    s0.bootstrap_root().await.unwrap();
    meta.placement()
        .register_shard(PlacementRegisterShardReq {
            shard_id: HomeShardId(0),
            endpoints: vec![ep.as_str().to_owned()],
        })
        .await
        .unwrap();

    let meta_addrs = vec![ep];
    let mut storages = Vec::new();
    let mut targets = Vec::new();
    let mut dirs = Vec::new();
    for tid in 1..=3u32 {
        let td = tempfile::tempdir().unwrap();
        let mut tcfg = StorageTargetConfig::miniaturized_for_test(td.path());
        tcfg.target_id = TargetId(tid);
        tcfg.virtual_slices = 4;
        tcfg.workers = 2;
        tcfg.direct_io = false;
        tcfg.sync_wal = false;
        tcfg.sync_data_on_write = false;
        tcfg.buffer_pool_config.super_region_bytes = 64 * 1024 * 1024;
        let skv = Arc::new(MemoryEngine::new());
        let target = Arc::new(
            StorageTarget::open_with_kv(tcfg, skv, IoDriver::with_default_portable().unwrap())
                .await
                .unwrap(),
        );
        let srv = StorageRpcServer::start_with_dram_ring(
            StorageRpcServerConfig {
                target_id: TargetId(tid),
                host_id: HostId(tid),
                bind_addr: "127.0.0.1:0".into(),
                meta_endpoints: meta_addrs.clone(),
                boot_instance_id: 6000 + u64::from(tid),
                heartbeat_interval: Duration::from_millis(200),
            },
            Arc::clone(&target),
            zulufs_storage::Tier0DramRingConfig::miniaturized_for_test(16 * 1024 * 1024),
        )
        .await
        .unwrap();
        storages.push(srv);
        targets.push(target);
        dirs.push(td);
    }
    for s in &storages {
        s.refresh_chain_table().await.unwrap();
    }
    let ct = meta
        .placement()
        .get_chain_table()
        .await
        .unwrap()
        .chain_table;
    assert!(ct.chains.len() >= 3);

    let mut ccfg = ZulufsClientConfig::new(meta_addrs);
    ccfg.heartbeat_interval = Duration::from_millis(100);
    let client = ZulufsClient::connect(ccfg).await.unwrap();
    let qdir = client
        .mkdir(InodeId::ROOT, "c33_q", 0o755)
        .await
        .unwrap()
        .inode_id;
    s0.set_dir_quota(SetDirQuotaReq {
        dir_ino: qdir,
        max_bytes: 96 * 1024,
        max_inodes: 16,
    })
    .await
    .unwrap();
    let (fh, f) = client
        .create(qdir, "c33_sec.bin", 0o644, None)
        .await
        .unwrap();
    let chunk0 = ChunkId::new(f.inode_id, 0);
    let chunk1 = ChunkId::new(f.inode_id, 1);
    let view = meta
        .placement()
        .fsm()
        .get_alloc_view(f.stripe_seed.alloc_view_id)
        .unwrap();
    let def_chain = f.stripe_seed.resolve_chain(0, &view);
    let mut alt_chains: Vec<ChainId> = ct
        .chains
        .keys()
        .copied()
        .filter(|&c| c != def_chain)
        .collect();
    alt_chains.sort_by_key(|c| c.0);
    let alt1 = alt_chains[0];
    let alt2 = alt_chains[1];
    let def_entry = ct.chains.get(&def_chain).unwrap();
    let alt1_entry = ct.chains.get(&alt1).unwrap();
    let alt2_entry = ct.chains.get(&alt2).unwrap();
    let def_target = &targets[(def_entry.head().unwrap().0 - 1) as usize];
    let alt1_target = &targets[(alt1_entry.head().unwrap().0 - 1) as usize];
    let alt2_target = &targets[(alt2_entry.head().unwrap().0 - 1) as usize];
    let def_ep = EndpointAddr::from(
        ct.targets
            .get(&def_entry.head().unwrap())
            .unwrap()
            .endpoint
            .as_str(),
    );
    let alt1_ep = EndpointAddr::from(
        ct.targets
            .get(&alt1_entry.head().unwrap())
            .unwrap()
            .endpoint
            .as_str(),
    );
    let alt2_ep = EndpointAddr::from(
        ct.targets
            .get(&alt2_entry.head().unwrap())
            .unwrap()
            .endpoint
            .as_str(),
    );

    let res = s0
        .reserve_chunks_v2(ReserveChunksV2Req {
            inode_id: f.inode_id,
            target_chunk_idx: 0,
            sparse: false,
            min_write_end: Some(4096),
        })
        .await
        .unwrap();
    let def_cap = res.write_cap.unwrap();
    assert_eq!(def_cap.chain_id, def_chain);
    assert_eq!(def_cap.chunk_index, 0);
    assert!(!def_cap.is_redirect_hydrate());

    let tcp = TcpTransport::new();
    let tr = DualModeTransport::tcp_only(Arc::clone(&tcp), DualModeConfig::default());
    let data = vec![0x33u8; 4096];
    let mk_write = |chain_id: ChainId, epoch: zulufs_common::ChainEpoch, cid: ChunkId| {
        zulufs_common::encode_compact(&StorageWriteChunkReq {
            chain_id,
            chain_epoch: epoch,
            chunk_id: cid,
            offset: 0,
            len: 4096,
            truncate_seq: 0,
            min_valid_truncate_seq: 0,
            commit_immediately: true,
            stream_id: 0,
            stream_base_offset: None,
            checksums: cs4k(&data),
            inline_data: Some(data.clone()),
            rma_window: None,
        })
        .unwrap()
    };
    let mk_hydrate = |new_chain: ChainId, new_epoch: zulufs_common::ChainEpoch| {
        zulufs_common::encode_compact(&CraqHydrateRedirectReq {
            old_chain_id: def_chain,
            old_head_endpoint: def_ep.as_str().to_owned(),
            old_chain_epoch: def_entry.chain_epoch,
            new_chain_id: new_chain,
            new_chain_epoch: new_epoch,
            chunk_id: chunk0,
            patch_offset: 0,
            patch_len: 4096,
            truncate_seq: 0,
            min_valid_truncate_seq: 0,
            checksums: cs4k(&data),
            inline_data: Some(data.clone()),
            rma_window: None,
        })
        .unwrap()
    };
    let mk_hdr = |op: RpcOpCode, req_id: u64, cid: ChainId, epoch: zulufs_common::ChainEpoch| {
        WireFrameHeader::new(
            op as u16,
            WIRE_FLAG_HAS_WRITE_CAP | WIRE_FLAG_MUTATING,
            req_id,
            epoch,
            ChunkVersion::ZERO,
            0,
            0,
        )
        .with_chain_scope(cid, epoch, false)
    };

    // 1. Cross-chain replay of def_cap to alt1 is rejected with zero data on alt1.
    let err_chain = tr
        .call_rpc(
            &alt1_ep,
            mk_hdr(
                RpcOpCode::StorageWriteChunk,
                1,
                alt1,
                alt1_entry.chain_epoch,
            ),
            bytes::Bytes::from(prepend_write_cap(
                &def_cap,
                &mk_write(alt1, alt1_entry.chain_epoch, chunk0),
            )),
        )
        .await
        .unwrap_err();
    assert!(
        matches!(err_chain, ZulufsError::PermissionDenied(ref m) if m.contains("write capability chain mismatch")),
        "expected chain mismatch, got {err_chain:?}"
    );
    assert!(
        alt1_target
            .meta_store()
            .get_chunk_meta(&**alt1_target.kv(), alt1, chunk0)
            .await
            .unwrap()
            .is_none()
    );

    // 2. Wrong chunk_index replay on def_chain is rejected.
    let err_chunk = tr
        .call_rpc(
            &def_ep,
            mk_hdr(
                RpcOpCode::StorageWriteChunk,
                2,
                def_chain,
                def_entry.chain_epoch,
            ),
            bytes::Bytes::from(prepend_write_cap(
                &def_cap,
                &mk_write(def_chain, def_entry.chain_epoch, chunk1),
            )),
        )
        .await
        .unwrap_err();
    assert!(matches!(err_chunk, ZulufsError::PermissionDenied(_)));

    // 3. Normal def_cap rejected on CraqHydrateRedirect to alt1.
    let err_flag = tr
        .call_rpc(
            &alt1_ep,
            mk_hdr(
                RpcOpCode::CraqHydrateRedirect,
                3,
                alt1,
                alt1_entry.chain_epoch,
            ),
            bytes::Bytes::from(prepend_write_cap(
                &def_cap,
                &mk_hydrate(alt1, alt1_entry.chain_epoch),
            )),
        )
        .await
        .unwrap_err();
    assert!(matches!(err_flag, ZulufsError::PermissionDenied(_)));

    // 4. Legitimate write on def_chain succeeds.
    tr.call_rpc(
        &def_ep,
        mk_hdr(
            RpcOpCode::StorageWriteChunk,
            4,
            def_chain,
            def_entry.chain_epoch,
        ),
        bytes::Bytes::from(prepend_write_cap(
            &def_cap,
            &mk_write(def_chain, def_entry.chain_epoch, chunk0),
        )),
    )
    .await
    .unwrap();
    assert!(
        def_target
            .meta_store()
            .get_chunk_meta(&**def_target.kv(), def_chain, chunk0)
            .await
            .unwrap()
            .is_some()
    );

    // 5. Authorize redirect def_chain -> alt1: rcap1 is hydrate-only and bound to alt1.
    let rcap1 = s0
        .authorize_chunk_redirect(AuthorizeChunkRedirectReq {
            chunk_id: chunk0,
            old_chain_id: def_chain,
            new_chain_id: alt1,
            observed_truncate_seq: 0,
            min_write_end: Some(4096),
        })
        .await
        .unwrap()
        .write_cap;
    assert!(rcap1.is_redirect_hydrate());
    assert_eq!(rcap1.chain_id, alt1);
    assert!(matches!(
        tr.call_rpc(
            &alt1_ep,
            mk_hdr(
                RpcOpCode::StorageWriteChunk,
                5,
                alt1,
                alt1_entry.chain_epoch
            ),
            bytes::Bytes::from(prepend_write_cap(
                &rcap1,
                &mk_write(alt1, alt1_entry.chain_epoch, chunk0),
            )),
        )
        .await
        .unwrap_err(),
        ZulufsError::PermissionDenied(_)
    ));
    assert!(matches!(
        tr.call_rpc(
            &alt2_ep,
            mk_hdr(
                RpcOpCode::CraqHydrateRedirect,
                6,
                alt2,
                alt2_entry.chain_epoch,
            ),
            bytes::Bytes::from(prepend_write_cap(
                &rcap1,
                &mk_hydrate(alt2, alt2_entry.chain_epoch),
            )),
        )
        .await
        .unwrap_err(),
        ZulufsError::PermissionDenied(_)
    ));
    tr.call_rpc(
        &alt1_ep,
        mk_hdr(
            RpcOpCode::CraqHydrateRedirect,
            7,
            alt1,
            alt1_entry.chain_epoch,
        ),
        bytes::Bytes::from(prepend_write_cap(
            &rcap1,
            &mk_hydrate(alt1, alt1_entry.chain_epoch),
        )),
    )
    .await
    .unwrap();
    assert!(
        alt1_target
            .meta_store()
            .get_chunk_meta(&**alt1_target.kv(), alt1, chunk0)
            .await
            .unwrap()
            .is_some()
    );

    // 6. Switching redirect candidate to alt2 bumps cap_gen, revokes rcap1, immediately deletes alt1,
    //    and allows hydrating alt2 with rcap2.
    let rcap2 = s0
        .authorize_chunk_redirect(AuthorizeChunkRedirectReq {
            chunk_id: chunk0,
            old_chain_id: def_chain,
            new_chain_id: alt2,
            observed_truncate_seq: 0,
            min_write_end: Some(4096),
        })
        .await
        .unwrap()
        .write_cap;
    assert!(rcap2.cap_gen > rcap1.cap_gen);
    assert!(matches!(
        tr.call_rpc(
            &alt1_ep,
            mk_hdr(
                RpcOpCode::CraqHydrateRedirect,
                8,
                alt1,
                alt1_entry.chain_epoch,
            ),
            bytes::Bytes::from(prepend_write_cap(
                &rcap1,
                &mk_hydrate(alt1, alt1_entry.chain_epoch),
            )),
        )
        .await
        .unwrap_err(),
        ZulufsError::PermissionDenied(_)
    ));
    assert!(
        alt1_target
            .meta_store()
            .get_chunk_meta(&**alt1_target.kv(), alt1, chunk0)
            .await
            .unwrap()
            .is_none(),
        "switching redirect candidate must delete superseded alt1"
    );
    // Deterministically run graveyard_gc while PendingChunkRedirect(alt2) is active to prove
    // deferred DeleteChunkOnChain(alt1) does not revoke rcap2.
    let _ = s0.run_graveyard_pass().await.unwrap();
    tr.call_rpc(
        &alt2_ep,
        mk_hdr(
            RpcOpCode::CraqHydrateRedirect,
            9,
            alt2,
            alt2_entry.chain_epoch,
        ),
        bytes::Bytes::from(prepend_write_cap(
            &rcap2,
            &mk_hydrate(alt2, alt2_entry.chain_epoch),
        )),
    )
    .await
    .unwrap();
    assert!(
        alt2_target
            .meta_store()
            .get_chunk_meta(&**alt2_target.kv(), alt2, chunk0)
            .await
            .unwrap()
            .is_some()
    );

    // 7. Unlink without committing override + graveyard GC reclaims BOTH def_chain and alt2 and refunds quota.
    client.close(&fh).await.unwrap();
    client.unlink(qdir, "c33_sec.bin").await.unwrap();
    let _ = s0.run_graveyard_pass().await.unwrap();
    for (label, target, cid) in [
        ("def_chain", def_target, def_chain),
        ("alt1", alt1_target, alt1),
        ("alt2", alt2_target, alt2),
    ] {
        assert!(
            target
                .meta_store()
                .get_chunk_meta(&**target.kv(), cid, chunk0)
                .await
                .unwrap()
                .is_none(),
            "graveyard GC must reclaim {label}"
        );
    }
    let usage = s0
        .get_dir_quota(GetDirQuotaReq { dir_ino: qdir })
        .await
        .unwrap()
        .quota
        .unwrap();
    assert_eq!(usage.used_bytes, 0);

    tcp.shutdown();
    client.shutdown();
    for s in storages {
        s.shutdown();
    }
    meta.shutdown().await;
    drop(dirs);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cycle35_rpc_mac_binds_target_shard_and_abandoned_redirect_candidates_expire_and_reclaim() {
    use zulufs_common::{
        AcquireQuotaGrantReq, AuthorizeChunkRedirectReq, ChainEpoch, ChainId, ChunkVersion,
        ControlAuthRole, CraqHydrateRedirectReq, GetChunkRoutingReq, GetWriteCapEpochReq,
        RecordChunkStripeOverrideReq, ReserveChunksV2Req, RpcOpCode, StorageReadChunkReq,
        StorageReadChunkResp, StorageWriteChunkReq, WIRE_FLAG_HAS_AUTH_ENVELOPE,
        WIRE_FLAG_HAS_WRITE_CAP, WIRE_FLAG_MUTATING, WireFrameHeader, WireWriteChecksums,
        ZulufsError, crc32c_block_4k, current_wall_ms, prepend_write_cap, random_auth_nonce,
        seal_authenticated_payload_with_nonce,
    };
    use zulufs_transport::{DualModeConfig, DualModeTransport, TcpTransport};

    fn cs4k(data: &[u8]) -> WireWriteChecksums {
        let mut interior = Vec::new();
        let mut off = 0usize;
        while off + 4096 <= data.len() {
            interior.push(crc32c_block_4k(&data[off..off + 4096]));
            off += 4096;
        }
        WireWriteChecksums {
            head_edge_crc32c: None,
            interior_block_crc32c: interior,
            tail_edge_crc32c: None,
        }
    }

    let kv = Arc::new(MemoryEngine::new());
    let cfg = MetaServerConfig {
        node_id: 1,
        bind_addr: "127.0.0.1:0".into(),
        shards: vec![HomeShardId(0), HomeShardId(1)],
        placement: PlacementConfig {
            replication_factor: 1,
            target_grace_ms: 2_500,
            ..PlacementConfig::default()
        },
        namespace: NamespaceConfig {
            home_shard: HomeShardId(0),
            session_grace_ms: 750,
            split_threshold: 65_536,
            trash_retention_ms: 0,
        },
        election_timeout_min_ms: 150,
        election_timeout_max_ms: 300,
        heartbeat_interval_ms: 40,
        snapshot_logs_since_last: 500,
        // Manual sweep control so redirect expiry timing is strictly deterministic.
        background_sweep_interval: Duration::from_secs(3600),
        ..MetaServerConfig::default()
    };
    let meta = MetaServer::start(cfg, kv).await.unwrap();
    let ep = meta.endpoint().clone();
    let mut members = BTreeMap::new();
    members.insert(1u64, ep.clone());
    meta.initialize_cluster(members).await.unwrap();
    let deadline = Instant::now() + Duration::from_secs(5);
    while Instant::now() < deadline {
        if meta.placement().is_leader()
            && meta.namespace_shard(HomeShardId(0)).unwrap().is_leader()
            && meta.namespace_shard(HomeShardId(1)).unwrap().is_leader()
        {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let s0 = meta.namespace_shard(HomeShardId(0)).unwrap();
    let s1 = meta.namespace_shard(HomeShardId(1)).unwrap();
    s0.bootstrap_root().await.unwrap();
    for sh in [HomeShardId(0), HomeShardId(1)] {
        meta.placement()
            .register_shard(PlacementRegisterShardReq {
                shard_id: sh,
                endpoints: vec![ep.as_str().to_owned()],
            })
            .await
            .unwrap();
    }

    let meta_addrs = vec![ep.clone()];
    let mut storages = Vec::new();
    let mut targets = Vec::new();
    let mut dirs = Vec::new();
    for tid in 1..=3u32 {
        let td = tempfile::tempdir().unwrap();
        let mut tcfg = StorageTargetConfig::miniaturized_for_test(td.path());
        tcfg.target_id = TargetId(tid);
        tcfg.virtual_slices = 4;
        tcfg.workers = 2;
        tcfg.direct_io = false;
        tcfg.sync_wal = false;
        tcfg.sync_data_on_write = false;
        tcfg.buffer_pool_config.super_region_bytes = 64 * 1024 * 1024;
        let skv = Arc::new(MemoryEngine::new());
        let target = Arc::new(
            StorageTarget::open_with_kv(tcfg, skv, IoDriver::with_default_portable().unwrap())
                .await
                .unwrap(),
        );
        let srv = StorageRpcServer::start_with_dram_ring(
            StorageRpcServerConfig {
                target_id: TargetId(tid),
                host_id: HostId(tid),
                bind_addr: "127.0.0.1:0".into(),
                meta_endpoints: meta_addrs.clone(),
                boot_instance_id: 7000 + u64::from(tid),
                heartbeat_interval: Duration::from_millis(200),
            },
            Arc::clone(&target),
            zulufs_storage::Tier0DramRingConfig::miniaturized_for_test(16 * 1024 * 1024),
        )
        .await
        .unwrap();
        storages.push(srv);
        targets.push(target);
        dirs.push(td);
    }
    for s in &storages {
        s.refresh_chain_table().await.unwrap();
    }
    let ct = meta
        .placement()
        .get_chain_table()
        .await
        .unwrap()
        .chain_table;
    assert!(ct.chains.len() >= 3);

    let mut ccfg = ZulufsClientConfig::new(meta_addrs);
    ccfg.heartbeat_interval = Duration::from_millis(100);
    let client = ZulufsClient::connect(ccfg).await.unwrap();
    let qdir = client
        .mkdir(InodeId::ROOT, "c35_q", 0o755)
        .await
        .unwrap()
        .inode_id;
    assert_eq!(qdir.home_shard(), HomeShardId(0));
    s0.set_dir_quota(SetDirQuotaReq {
        dir_ino: qdir,
        max_bytes: 256 * 1024,
        max_inodes: 32,
    })
    .await
    .unwrap();

    // --- Part A: Target-shard MAC binding & home-shard enforcement (PRRT_kwDOWc4Yj87KseD8) ---
    let node_secret = meta.auth_config().node_secret;
    let tcp = TcpTransport::new();
    let grant_req = AcquireQuotaGrantReq {
        grant_id: 35_001,
        requester_shard: HomeShardId(1),
        quota_root_ino: qdir,
        min_bytes: 4096,
        min_inodes: 1,
        preferred_bytes: 4096,
        confirmed_grant_ids: Vec::new(),
    };
    let grant_inner = zulufs_common::encode_compact(&grant_req).unwrap();

    // A1. Sign NsAcquireQuotaGrant for Shard 0, then tamper target_shard -> Shard 1 without re-signing.
    let mut hdr_s0 = WireFrameHeader::new(
        RpcOpCode::NsAcquireQuotaGrant as u16,
        WIRE_FLAG_MUTATING | WIRE_FLAG_HAS_AUTH_ENVELOPE,
        tcp.next_request_id(),
        ChainEpoch(0),
        ChunkVersion::ZERO,
        0,
        0,
    )
    .with_target_shard(HomeShardId(0));
    let sealed_s0 = bytes::Bytes::from(seal_authenticated_payload_with_nonce(
        ControlAuthRole::ClusterNode,
        &node_secret,
        RpcOpCode::NsAcquireQuotaGrant as u16,
        hdr_s0.auth_context(),
        current_wall_ms(),
        random_auth_nonce(),
        &grant_inner,
    ));
    hdr_s0.payload_len = sealed_s0.len() as u32;
    let tampered_hdr = hdr_s0.with_target_shard(HomeShardId(1));
    let err_tamper = tcp
        .call_rpc_frame(&ep, tampered_hdr, sealed_s0, Duration::from_secs(5))
        .await
        .unwrap_err();
    assert!(
        matches!(err_tamper, ZulufsError::PermissionDenied(_)),
        "tampering target_shard on signed NsAcquireQuotaGrant must fail MAC verification: {err_tamper:?}"
    );

    // A2. Validly sign NsAcquireQuotaGrant for target_shard=Shard 1 carrying Shard 0's qdir -> InvalidArgument.
    let mut hdr_s1 = WireFrameHeader::new(
        RpcOpCode::NsAcquireQuotaGrant as u16,
        WIRE_FLAG_MUTATING | WIRE_FLAG_HAS_AUTH_ENVELOPE,
        tcp.next_request_id(),
        ChainEpoch(0),
        ChunkVersion::ZERO,
        0,
        0,
    )
    .with_target_shard(HomeShardId(1));
    let sealed_s1 = bytes::Bytes::from(seal_authenticated_payload_with_nonce(
        ControlAuthRole::ClusterNode,
        &node_secret,
        RpcOpCode::NsAcquireQuotaGrant as u16,
        hdr_s1.auth_context(),
        current_wall_ms(),
        random_auth_nonce(),
        &grant_inner,
    ));
    hdr_s1.payload_len = sealed_s1.len() as u32;
    let err_wrong_shard = tcp
        .call_rpc_frame(&ep, hdr_s1, sealed_s1, Duration::from_secs(5))
        .await
        .unwrap_err();
    assert!(
        matches!(err_wrong_shard, ZulufsError::InvalidArgument(_)),
        "NsAcquireQuotaGrant routed to wrong shard must fail InvalidArgument: {err_wrong_shard:?}"
    );

    // A3. Direct s1.acquire_quota_grant for Shard 0's qdir -> InvalidArgument.
    let err_direct = s1.acquire_quota_grant(grant_req).await.unwrap_err();
    assert!(
        matches!(err_direct, ZulufsError::InvalidArgument(_)),
        "direct s1.acquire_quota_grant for Shard 0 qdir must fail InvalidArgument: {err_direct:?}"
    );

    // A4. Validly sign NsGetWriteCapEpoch for target_shard=Shard 1 with req.shard_id=Shard 0 -> InvalidArgument.
    let ep_req_inner = zulufs_common::encode_compact(&GetWriteCapEpochReq {
        shard_id: HomeShardId(0),
    })
    .unwrap();
    let mut hdr_ep_mismatch = WireFrameHeader::new(
        RpcOpCode::NsGetWriteCapEpoch as u16,
        WIRE_FLAG_HAS_AUTH_ENVELOPE,
        tcp.next_request_id(),
        ChainEpoch(0),
        ChunkVersion::ZERO,
        0,
        0,
    )
    .with_target_shard(HomeShardId(1));
    let sealed_ep_mismatch = bytes::Bytes::from(seal_authenticated_payload_with_nonce(
        ControlAuthRole::ClusterNode,
        &node_secret,
        RpcOpCode::NsGetWriteCapEpoch as u16,
        hdr_ep_mismatch.auth_context(),
        current_wall_ms(),
        random_auth_nonce(),
        &ep_req_inner,
    ));
    hdr_ep_mismatch.payload_len = sealed_ep_mismatch.len() as u32;
    let err_ep_mismatch = tcp
        .call_rpc_frame(
            &ep,
            hdr_ep_mismatch,
            sealed_ep_mismatch,
            Duration::from_secs(5),
        )
        .await
        .unwrap_err();
    assert!(
        matches!(err_ep_mismatch, ZulufsError::InvalidArgument(_)),
        "NsGetWriteCapEpoch with mismatched target_shard vs req.shard_id must fail InvalidArgument: {err_ep_mismatch:?}"
    );

    // --- Part B: Short lease, no-extension, expiry sweep, commit fencing & sync abort (PRRT_kwDOWc4Yj87KseD4) ---
    s0.set_redirect_candidate_lease_ms_for_test(250);
    let tr = DualModeTransport::tcp_only(Arc::clone(&tcp), DualModeConfig::default());
    let mk_hdr = |op: RpcOpCode, req_id: u64, cid: ChainId, epoch: ChainEpoch, with_cap: bool| {
        let mut flags = WIRE_FLAG_MUTATING;
        if with_cap {
            flags |= WIRE_FLAG_HAS_WRITE_CAP;
        }
        WireFrameHeader::new(op as u16, flags, req_id, epoch, ChunkVersion::ZERO, 0, 0)
            .with_chain_scope(cid, epoch, false)
    };
    let mk_write = |chain_id: ChainId, epoch: ChainEpoch, cid: ChunkId, data: &[u8]| {
        zulufs_common::encode_compact(&StorageWriteChunkReq {
            chain_id,
            chain_epoch: epoch,
            chunk_id: cid,
            offset: 0,
            len: data.len() as u32,
            truncate_seq: 0,
            min_valid_truncate_seq: 0,
            commit_immediately: true,
            stream_id: 0,
            stream_base_offset: None,
            checksums: cs4k(data),
            inline_data: Some(data.to_vec()),
            rma_window: None,
        })
        .unwrap()
    };
    let mk_hydrate = |old_chain: ChainId,
                      old_ep: &EndpointAddr,
                      old_epoch: ChainEpoch,
                      new_chain: ChainId,
                      new_epoch: ChainEpoch,
                      cid: ChunkId,
                      data: &[u8]| {
        zulufs_common::encode_compact(&CraqHydrateRedirectReq {
            old_chain_id: old_chain,
            old_head_endpoint: old_ep.as_str().to_owned(),
            old_chain_epoch: old_epoch,
            new_chain_id: new_chain,
            new_chain_epoch: new_epoch,
            chunk_id: cid,
            patch_offset: 0,
            patch_len: data.len() as u32,
            truncate_seq: 0,
            min_valid_truncate_seq: 0,
            checksums: cs4k(data),
            inline_data: Some(data.to_vec()),
            rma_window: None,
        })
        .unwrap()
    };
    let mut next_req_id = 100u64;
    let setup_chunk = |name: &'static str, fill: u8| {
        let client = &client;
        let meta = &meta;
        let s0 = &s0;
        let ct = &ct;
        let targets = &targets;
        let tr = &tr;
        async move {
            let (fh, f) = client.create(qdir, name, 0o644, None).await.unwrap();
            let chunk0 = ChunkId::new(f.inode_id, 0);
            let view = meta
                .placement()
                .fsm()
                .get_alloc_view(f.stripe_seed.alloc_view_id)
                .unwrap();
            let def_chain = f.stripe_seed.resolve_chain(0, &view);
            let alt_chain = ct
                .chains
                .keys()
                .copied()
                .filter(|&c| c != def_chain)
                .min_by_key(|c| c.0)
                .unwrap();
            let def_entry = ct.chains.get(&def_chain).unwrap();
            let alt_entry = ct.chains.get(&alt_chain).unwrap();
            let def_target = &targets[(def_entry.head().unwrap().0 - 1) as usize];
            let alt_target = &targets[(alt_entry.head().unwrap().0 - 1) as usize];
            let def_ep = EndpointAddr::from(
                ct.targets
                    .get(&def_entry.head().unwrap())
                    .unwrap()
                    .endpoint
                    .as_str(),
            );
            let alt_ep = EndpointAddr::from(
                ct.targets
                    .get(&alt_entry.head().unwrap())
                    .unwrap()
                    .endpoint
                    .as_str(),
            );
            let data = vec![fill; 4096];
            let def_cap = s0
                .reserve_chunks_v2(ReserveChunksV2Req {
                    inode_id: f.inode_id,
                    target_chunk_idx: 0,
                    sparse: false,
                    min_write_end: Some(4096),
                })
                .await
                .unwrap()
                .write_cap
                .unwrap();
            tr.call_rpc(
                &def_ep,
                mk_hdr(
                    RpcOpCode::StorageWriteChunk,
                    1,
                    def_chain,
                    def_entry.chain_epoch,
                    true,
                ),
                bytes::Bytes::from(prepend_write_cap(
                    &def_cap,
                    &mk_write(def_chain, def_entry.chain_epoch, chunk0, &data),
                )),
            )
            .await
            .unwrap();
            (
                fh,
                chunk0,
                def_chain,
                def_entry.chain_epoch,
                def_ep,
                def_target,
                alt_chain,
                alt_entry.chain_epoch,
                alt_ep,
                alt_target,
                data,
            )
        }
    };

    // Subcase B1: Abandoned candidate cannot extend lease and is reaped by graveyard GC alone.
    let (
        fh1,
        chunk1,
        def1,
        def1_epoch,
        def1_ep,
        def1_target,
        alt1,
        alt1_epoch,
        alt1_ep,
        alt1_target,
        data1,
    ) = setup_chunk("c35_b1.bin", 0xA1).await;
    let rcap1 = s0
        .authorize_chunk_redirect(AuthorizeChunkRedirectReq {
            chunk_id: chunk1,
            old_chain_id: def1,
            new_chain_id: alt1,
            observed_truncate_seq: 0,
            min_write_end: Some(4096),
        })
        .await
        .unwrap()
        .write_cap;
    tokio::time::sleep(Duration::from_millis(50)).await;
    let rcap1_rep = s0
        .authorize_chunk_redirect(AuthorizeChunkRedirectReq {
            chunk_id: chunk1,
            old_chain_id: def1,
            new_chain_id: alt1,
            observed_truncate_seq: 0,
            min_write_end: Some(4096),
        })
        .await
        .unwrap()
        .write_cap;
    assert_eq!(
        rcap1_rep.expires_at_ms, rcap1.expires_at_ms,
        "repeat authorize_chunk_redirect before expiry must not extend candidate lease"
    );
    next_req_id += 1;
    tr.call_rpc(
        &alt1_ep,
        mk_hdr(
            RpcOpCode::CraqHydrateRedirect,
            next_req_id,
            alt1,
            alt1_epoch,
            true,
        ),
        bytes::Bytes::from(prepend_write_cap(
            &rcap1,
            &mk_hydrate(def1, &def1_ep, def1_epoch, alt1, alt1_epoch, chunk1, &data1),
        )),
    )
    .await
    .unwrap();
    assert!(
        alt1_target
            .meta_store()
            .get_chunk_meta(&**alt1_target.kv(), alt1, chunk1)
            .await
            .unwrap()
            .is_some(),
        "alt1 must physically hold hydrated chunk before lease expiry"
    );
    // Omit NsRecordChunkStripeOverride and wait past the 250 ms lease.
    tokio::time::sleep(Duration::from_millis(350)).await;
    let _ = s0.run_graveyard_pass().await.unwrap();
    assert!(
        alt1_target
            .meta_store()
            .get_chunk_meta(&**alt1_target.kv(), alt1, chunk1)
            .await
            .unwrap()
            .is_none(),
        "graveyard GC must expire and delete abandoned redirect candidate on alt1"
    );
    assert!(
        def1_target
            .meta_store()
            .get_chunk_meta(&**def1_target.kv(), def1, chunk1)
            .await
            .unwrap()
            .is_some(),
        "original chunk on def1 must remain intact"
    );
    next_req_id += 1;
    let read_req = zulufs_common::encode_compact_bytes(&StorageReadChunkReq {
        chain_id: def1,
        chain_epoch: def1_epoch,
        chunk_id: chunk1,
        offset: 0,
        len: 4096,
        min_valid_truncate_seq: 0,
        rma_window: None,
    })
    .unwrap();
    let read_hdr = WireFrameHeader::new(
        RpcOpCode::StorageReadChunk as u16,
        0,
        next_req_id,
        def1_epoch,
        ChunkVersion::ZERO,
        0,
        0,
    )
    .with_chain_scope(def1, def1_epoch, false);
    let read_raw = tr.call_rpc(&def1_ep, read_hdr, read_req).await.unwrap();
    let read_resp: StorageReadChunkResp = zulufs_common::decode_compact(&read_raw).unwrap();
    assert_eq!(read_resp.inline_data.as_deref(), Some(data1.as_slice()));
    next_req_id += 1;
    let replay_err1 = tr
        .call_rpc(
            &alt1_ep,
            mk_hdr(
                RpcOpCode::CraqHydrateRedirect,
                next_req_id,
                alt1,
                alt1_epoch,
                true,
            ),
            bytes::Bytes::from(prepend_write_cap(
                &rcap1,
                &mk_hydrate(def1, &def1_ep, def1_epoch, alt1, alt1_epoch, chunk1, &data1),
            )),
        )
        .await
        .unwrap_err();
    assert!(
        matches!(replay_err1, ZulufsError::PermissionDenied(_)),
        "expired/revoked rcap1 must be rejected on alt1: {replay_err1:?}"
    );
    client.close(&fh1).await.unwrap();

    // Subcase B2: Late NsRecordChunkStripeOverride after lease expiry is rejected & cleaned up.
    let (fh2, chunk2, def2, def2_epoch, def2_ep, _, alt2, alt2_epoch, alt2_ep, alt2_target, data2) =
        setup_chunk("c35_b2.bin", 0xB2).await;
    let rcap2 = s0
        .authorize_chunk_redirect(AuthorizeChunkRedirectReq {
            chunk_id: chunk2,
            old_chain_id: def2,
            new_chain_id: alt2,
            observed_truncate_seq: 0,
            min_write_end: Some(4096),
        })
        .await
        .unwrap()
        .write_cap;
    next_req_id += 1;
    tr.call_rpc(
        &alt2_ep,
        mk_hdr(
            RpcOpCode::CraqHydrateRedirect,
            next_req_id,
            alt2,
            alt2_epoch,
            true,
        ),
        bytes::Bytes::from(prepend_write_cap(
            &rcap2,
            &mk_hydrate(def2, &def2_ep, def2_epoch, alt2, alt2_epoch, chunk2, &data2),
        )),
    )
    .await
    .unwrap();
    assert!(
        alt2_target
            .meta_store()
            .get_chunk_meta(&**alt2_target.kv(), alt2, chunk2)
            .await
            .unwrap()
            .is_some()
    );
    tokio::time::sleep(Duration::from_millis(350)).await;
    let late_err = s0
        .record_chunk_stripe_override(RecordChunkStripeOverrideReq {
            chunk_id: chunk2,
            old_chain_id: Some(def2),
            new_chain_id: alt2,
            observed_truncate_seq: Some(0),
        })
        .await
        .unwrap_err();
    assert!(
        matches!(late_err, ZulufsError::ChunkRedirectedRefreshMeta { .. }),
        "late record_chunk_stripe_override after lease expiry must fail ChunkRedirectedRefreshMeta: {late_err:?}"
    );
    assert!(
        alt2_target
            .meta_store()
            .get_chunk_meta(&**alt2_target.kv(), alt2, chunk2)
            .await
            .unwrap()
            .is_none(),
        "late rejected commit must clean up expired alt2 copy"
    );
    let routing2 = s0
        .get_chunk_routing(GetChunkRoutingReq { chunk_id: chunk2 })
        .await
        .unwrap();
    assert_ne!(
        routing2.override_chain,
        Some(alt2),
        "chunk routing must not override to expired alt2"
    );
    client.close(&fh2).await.unwrap();

    // Subcase B3: Re-authorizing after lease expiry synchronously aborts & deletes, then retry succeeds.
    let (fh3, chunk3, def3, def3_epoch, def3_ep, _, alt3, alt3_epoch, alt3_ep, alt3_target, data3) =
        setup_chunk("c35_b3.bin", 0xC3).await;
    let rcap3 = s0
        .authorize_chunk_redirect(AuthorizeChunkRedirectReq {
            chunk_id: chunk3,
            old_chain_id: def3,
            new_chain_id: alt3,
            observed_truncate_seq: 0,
            min_write_end: Some(4096),
        })
        .await
        .unwrap()
        .write_cap;
    next_req_id += 1;
    tr.call_rpc(
        &alt3_ep,
        mk_hdr(
            RpcOpCode::CraqHydrateRedirect,
            next_req_id,
            alt3,
            alt3_epoch,
            true,
        ),
        bytes::Bytes::from(prepend_write_cap(
            &rcap3,
            &mk_hydrate(def3, &def3_ep, def3_epoch, alt3, alt3_epoch, chunk3, &data3),
        )),
    )
    .await
    .unwrap();
    assert!(
        alt3_target
            .meta_store()
            .get_chunk_meta(&**alt3_target.kv(), alt3, chunk3)
            .await
            .unwrap()
            .is_some()
    );
    tokio::time::sleep(Duration::from_millis(350)).await;
    let abort_err = s0
        .authorize_chunk_redirect(AuthorizeChunkRedirectReq {
            chunk_id: chunk3,
            old_chain_id: def3,
            new_chain_id: alt3,
            observed_truncate_seq: 0,
            min_write_end: Some(4096),
        })
        .await
        .unwrap_err();
    assert!(
        matches!(abort_err, ZulufsError::Busy(_)),
        "re-authorizing after lease expiry must return Busy while aborting expired candidate: {abort_err:?}"
    );
    assert!(
        alt3_target
            .meta_store()
            .get_chunk_meta(&**alt3_target.kv(), alt3, chunk3)
            .await
            .unwrap()
            .is_none(),
        "synchronous expiry abort must delete alt3 copy before returning Busy"
    );
    next_req_id += 1;
    let replay_err3 = tr
        .call_rpc(
            &alt3_ep,
            mk_hdr(
                RpcOpCode::CraqHydrateRedirect,
                next_req_id,
                alt3,
                alt3_epoch,
                true,
            ),
            bytes::Bytes::from(prepend_write_cap(
                &rcap3,
                &mk_hydrate(def3, &def3_ep, def3_epoch, alt3, alt3_epoch, chunk3, &data3),
            )),
        )
        .await
        .unwrap_err();
    assert!(
        matches!(replay_err3, ZulufsError::PermissionDenied(_)),
        "revoked rcap3 must be rejected after sync abort: {replay_err3:?}"
    );
    let rcap3_retry = s0
        .authorize_chunk_redirect(AuthorizeChunkRedirectReq {
            chunk_id: chunk3,
            old_chain_id: def3,
            new_chain_id: alt3,
            observed_truncate_seq: 0,
            min_write_end: Some(4096),
        })
        .await
        .unwrap()
        .write_cap;
    assert!(
        rcap3_retry.cap_gen > rcap3.cap_gen,
        "retry authorize_chunk_redirect must succeed with strictly bumped cap_gen"
    );
    client.close(&fh3).await.unwrap();

    tcp.shutdown();
    client.shutdown();
    for s in storages {
        s.shutdown();
    }
    meta.shutdown().await;
    drop(dirs);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cycle36_asymmetric_write_cap_scoped_peer_auth_and_session_expiry_revocation() {
    use zulufs_common::{
        AllocView, AuthorizeChunkRedirectReq, ChainEpoch, ChainId, ChunkVersion, ControlAuthRole,
        CraqCommitCleanReq, CraqForwardDeleteReq, CraqForwardTruncateReq, CraqForwardWriteReq,
        CraqHydrateRedirectReq, CraqSplicePendingDirtyReq, CreateReq, GetDirQuotaReq,
        GetWriteCapKeyReq, GetWriteCapKeyResp, MkdirReq, RecordChunkStripeOverrideReq,
        ReserveChunksV2Req, RpcOpCode, StorageDeleteChunkReq, StorageReadChunkReq,
        StorageReadChunkResp, StorageRevokeWriteCapReq, StorageTombstoneRedirectedReq,
        StorageTruncateChunkReq, StorageWriteChunkReq, WIRE_FLAG_HAS_AUTH_ENVELOPE,
        WIRE_FLAG_HAS_WRITE_CAP, WIRE_FLAG_MUTATING, WRITE_CAP_FLAG_UNLIMITED, WireFrameHeader,
        WireWriteChecksums, WriteCapToken, ZulufsError, crc32c_block_4k, current_wall_ms,
        default_node_auth_secret, derive_target_node_key, derive_target_peer_signing_seed,
        derive_write_cap_signing_seed, derive_write_cap_verifying_key,
        mask_write_cap_key_for_target, open_authenticated_response, prepend_write_cap,
        random_auth_nonce, seal_authenticated_payload_with_nonce, seal_storage_peer_payload,
    };
    use zulufs_transport::{DualModeConfig, DualModeTransport, TcpTransport};

    fn cs4k(data: &[u8]) -> WireWriteChecksums {
        let mut interior = Vec::new();
        let mut off = 0usize;
        while off + 4096 <= data.len() {
            interior.push(crc32c_block_4k(&data[off..off + 4096]));
            off += 4096;
        }
        WireWriteChecksums {
            head_edge_crc32c: None,
            interior_block_crc32c: interior,
            tail_edge_crc32c: None,
        }
    }

    let kv = Arc::new(MemoryEngine::new());
    let cfg = MetaServerConfig {
        node_id: 1,
        bind_addr: "127.0.0.1:0".into(),
        shards: vec![HomeShardId(0)],
        host_placement: true,
        placement: PlacementConfig {
            replication_factor: 2,
            chains_per_target: 1,
            target_grace_ms: 2_500,
            ..PlacementConfig::default()
        },
        namespace: NamespaceConfig {
            home_shard: HomeShardId(0),
            session_grace_ms: 500,
            split_threshold: 65_536,
            trash_retention_ms: 0,
        },
        election_timeout_min_ms: 150,
        election_timeout_max_ms: 300,
        heartbeat_interval_ms: 40,
        snapshot_logs_since_last: 500,
        background_sweep_interval: Duration::from_secs(3600),
        ..MetaServerConfig::default()
    };
    let meta = MetaServer::start(cfg, kv).await.unwrap();
    let ep = meta.endpoint().clone();
    let mut members = BTreeMap::new();
    members.insert(1u64, ep.clone());
    meta.initialize_cluster(members).await.unwrap();
    let deadline = Instant::now() + Duration::from_secs(5);
    while Instant::now() < deadline {
        if meta.placement().is_leader() && meta.namespace_shard(HomeShardId(0)).unwrap().is_leader()
        {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let s0 = meta.namespace_shard(HomeShardId(0)).unwrap();
    s0.bootstrap_root().await.unwrap();
    meta.placement()
        .register_shard(PlacementRegisterShardReq {
            shard_id: HomeShardId(0),
            endpoints: vec![ep.as_str().to_owned()],
        })
        .await
        .unwrap();

    let meta_addrs = vec![ep.clone()];
    let mut storages = Vec::new();
    let mut targets = Vec::new();
    let mut dirs = Vec::new();
    for tid in 1..=4u32 {
        let td = tempfile::tempdir().unwrap();
        let mut tcfg = StorageTargetConfig::miniaturized_for_test(td.path());
        tcfg.target_id = TargetId(tid);
        tcfg.virtual_slices = 4;
        tcfg.workers = 2;
        tcfg.direct_io = false;
        tcfg.sync_wal = false;
        tcfg.sync_data_on_write = false;
        tcfg.buffer_pool_config.super_region_bytes = 64 * 1024 * 1024;
        let skv = Arc::new(MemoryEngine::new());
        let target = Arc::new(
            StorageTarget::open_with_kv(tcfg, skv, IoDriver::with_default_portable().unwrap())
                .await
                .unwrap(),
        );
        let srv = StorageRpcServer::start_with_dram_ring(
            StorageRpcServerConfig {
                target_id: TargetId(tid),
                host_id: HostId(tid),
                bind_addr: "127.0.0.1:0".into(),
                meta_endpoints: meta_addrs.clone(),
                boot_instance_id: 36_000 + u64::from(tid),
                heartbeat_interval: Duration::from_millis(150),
            },
            Arc::clone(&target),
            zulufs_storage::Tier0DramRingConfig::miniaturized_for_test(16 * 1024 * 1024),
        )
        .await
        .unwrap();
        storages.push(srv);
        targets.push(target);
        dirs.push(td);
    }
    for s in &storages {
        s.refresh_chain_table().await.unwrap();
    }
    let ct = meta
        .placement()
        .get_chain_table()
        .await
        .unwrap()
        .chain_table;
    assert!(
        ct.chains.len() >= 3,
        "expected >= 3 chains, got {}",
        ct.chains.len()
    );
    // Ensure every target has refreshed peer verifying keys after all 4 registered.
    tokio::time::sleep(Duration::from_millis(350)).await;
    for s in &storages {
        s.refresh_chain_table().await.unwrap();
    }

    let tcp = Arc::new(TcpTransport::new());
    let tr = DualModeTransport::tcp_only(Arc::clone(&tcp), DualModeConfig::default());
    let mut ccfg = ZulufsClientConfig::new(meta_addrs);
    ccfg.heartbeat_interval = Duration::from_millis(100);
    let client = ZulufsClient::connect(ccfg).await.unwrap();

    let mk_hdr = |op: RpcOpCode, req_id: u64, cid: ChainId, epoch: ChainEpoch, flags: u32| {
        WireFrameHeader::new(op as u16, flags, req_id, epoch, ChunkVersion::ZERO, 0, 0)
            .with_chain_scope(cid, epoch, false)
    };
    let mk_write = |chain_id: ChainId, epoch: ChainEpoch, cid: ChunkId, data: &[u8]| {
        zulufs_common::encode_compact(&StorageWriteChunkReq {
            chain_id,
            chain_epoch: epoch,
            chunk_id: cid,
            offset: 0,
            len: data.len() as u32,
            truncate_seq: 0,
            min_valid_truncate_seq: 0,
            commit_immediately: true,
            stream_id: 0,
            stream_base_offset: None,
            checksums: cs4k(data),
            inline_data: Some(data.to_vec()),
            rma_window: None,
        })
        .unwrap()
    };
    let mk_hydrate = |old_chain: ChainId,
                      old_ep: &EndpointAddr,
                      old_epoch: ChainEpoch,
                      new_chain: ChainId,
                      new_epoch: ChainEpoch,
                      cid: ChunkId,
                      data: &[u8]| {
        zulufs_common::encode_compact(&CraqHydrateRedirectReq {
            old_chain_id: old_chain,
            old_head_endpoint: old_ep.as_str().to_owned(),
            old_chain_epoch: old_epoch,
            new_chain_id: new_chain,
            new_chain_epoch: new_epoch,
            chunk_id: cid,
            patch_offset: 0,
            patch_len: data.len() as u32,
            truncate_seq: 0,
            min_valid_truncate_seq: 0,
            checksums: cs4k(data),
            inline_data: Some(data.to_vec()),
            rma_window: None,
        })
        .unwrap()
    };

    // --- Finding #1 (5105115672): Superseded redirect candidate commit MUST be fenced ---
    let qdir_r = client
        .mkdir(InodeId::ROOT, "c36_redir", 0o755)
        .await
        .unwrap()
        .inode_id;
    let (fh_r, f_r) = client
        .create(qdir_r, "superseded.bin", 0o644, None)
        .await
        .unwrap();
    let chunk_r = ChunkId::new(f_r.inode_id, 0);
    let view_r: AllocView = meta
        .placement()
        .fsm()
        .get_alloc_view(f_r.stripe_seed.alloc_view_id)
        .unwrap();
    let def_chain = f_r.stripe_seed.resolve_chain(0, &view_r);
    let alt_chains: Vec<ChainId> = ct
        .chains
        .keys()
        .copied()
        .filter(|&c| c != def_chain)
        .collect();
    let cand_b = alt_chains[0];
    let cand_c = alt_chains[1];
    let def_entry = ct.chains.get(&def_chain).unwrap();
    let b_entry = ct.chains.get(&cand_b).unwrap();
    let c_entry = ct.chains.get(&cand_c).unwrap();
    assert!(
        def_entry.members.len() == 2,
        "expected RF=2 chain members, got {:?}",
        def_entry.members
    );
    let head_tid = def_entry.members[0];
    let tail_tid = def_entry.members[1];
    let attacker_tid = (1..=4u32)
        .map(TargetId)
        .find(|t| *t != head_tid && *t != tail_tid)
        .unwrap();
    let ep_of = |tid: TargetId| EndpointAddr::from(ct.targets.get(&tid).unwrap().endpoint.as_str());
    let head_ep = ep_of(head_tid);
    let tail_ep = ep_of(tail_tid);
    let attacker_ep = ep_of(attacker_tid);
    let b_ep = ep_of(b_entry.head().unwrap());
    let c_ep = ep_of(c_entry.head().unwrap());
    let head_target = &targets[(head_tid.0 - 1) as usize];
    let tail_target = &targets[(tail_tid.0 - 1) as usize];

    let data_r = vec![0x36u8; 4096];
    let cap_r = s0
        .reserve_chunks_v2(ReserveChunksV2Req {
            inode_id: f_r.inode_id,
            target_chunk_idx: 0,
            sparse: false,
            min_write_end: Some(4096),
        })
        .await
        .unwrap()
        .write_cap
        .unwrap();
    tr.call_rpc(
        &head_ep,
        mk_hdr(
            RpcOpCode::StorageWriteChunk,
            1,
            def_chain,
            def_entry.chain_epoch,
            WIRE_FLAG_MUTATING | WIRE_FLAG_HAS_WRITE_CAP,
        ),
        bytes::Bytes::from(prepend_write_cap(
            &cap_r,
            &mk_write(def_chain, def_entry.chain_epoch, chunk_r, &data_r),
        )),
    )
    .await
    .unwrap();
    assert!(
        head_target
            .meta_store()
            .get_chunk_meta(&**head_target.kv(), def_chain, chunk_r)
            .await
            .unwrap()
            .is_some()
            && tail_target
                .meta_store()
                .get_chunk_meta(&**tail_target.kv(), def_chain, chunk_r)
                .await
                .unwrap()
                .is_some(),
        "normal multi-replica write must replicate head -> tail under Ed25519 peer auth"
    );

    let rcap_b = s0
        .authorize_chunk_redirect(AuthorizeChunkRedirectReq {
            chunk_id: chunk_r,
            old_chain_id: def_chain,
            new_chain_id: cand_b,
            observed_truncate_seq: 0,
            min_write_end: Some(4096),
        })
        .await
        .unwrap()
        .write_cap;
    tr.call_rpc(
        &b_ep,
        mk_hdr(
            RpcOpCode::CraqHydrateRedirect,
            2,
            cand_b,
            b_entry.chain_epoch,
            WIRE_FLAG_MUTATING | WIRE_FLAG_HAS_WRITE_CAP,
        ),
        bytes::Bytes::from(prepend_write_cap(
            &rcap_b,
            &mk_hydrate(
                def_chain,
                &head_ep,
                def_entry.chain_epoch,
                cand_b,
                b_entry.chain_epoch,
                chunk_r,
                &data_r,
            ),
        )),
    )
    .await
    .unwrap();

    // Supersede candidate B with candidate C.
    let rcap_c = s0
        .authorize_chunk_redirect(AuthorizeChunkRedirectReq {
            chunk_id: chunk_r,
            old_chain_id: def_chain,
            new_chain_id: cand_c,
            observed_truncate_seq: 0,
            min_write_end: Some(4096),
        })
        .await
        .unwrap()
        .write_cap;
    tr.call_rpc(
        &c_ep,
        mk_hdr(
            RpcOpCode::CraqHydrateRedirect,
            3,
            cand_c,
            c_entry.chain_epoch,
            WIRE_FLAG_MUTATING | WIRE_FLAG_HAS_WRITE_CAP,
        ),
        bytes::Bytes::from(prepend_write_cap(
            &rcap_c,
            &mk_hydrate(
                def_chain,
                &head_ep,
                def_entry.chain_epoch,
                cand_c,
                c_entry.chain_epoch,
                chunk_r,
                &data_r,
            ),
        )),
    )
    .await
    .unwrap();

    let err_superseded = s0
        .record_chunk_stripe_override(RecordChunkStripeOverrideReq {
            chunk_id: chunk_r,
            old_chain_id: Some(def_chain),
            new_chain_id: cand_b,
            observed_truncate_seq: Some(0),
        })
        .await
        .unwrap_err();
    assert!(
        matches!(
            err_superseded,
            ZulufsError::ChunkRedirectedRefreshMeta { .. }
        ),
        "superseded candidate B commit must fail ChunkRedirectedRefreshMeta, got {err_superseded:?}"
    );
    s0.record_chunk_stripe_override(RecordChunkStripeOverrideReq {
        chunk_id: chunk_r,
        old_chain_id: Some(def_chain),
        new_chain_id: cand_c,
        observed_truncate_seq: Some(0),
    })
    .await
    .unwrap();
    let read_c_raw = tr
        .call_rpc(
            &c_ep,
            mk_hdr(
                RpcOpCode::StorageReadChunk,
                4,
                cand_c,
                c_entry.chain_epoch,
                0,
            ),
            zulufs_common::encode_compact_bytes(&StorageReadChunkReq {
                chain_id: cand_c,
                chain_epoch: c_entry.chain_epoch,
                chunk_id: chunk_r,
                offset: 0,
                len: 4096,
                min_valid_truncate_seq: 0,
                rma_window: None,
            })
            .unwrap(),
        )
        .await
        .unwrap();
    let read_c: StorageReadChunkResp = zulufs_common::decode_compact(&read_c_raw).unwrap();
    assert_eq!(read_c.inline_data.as_deref(), Some(data_r.as_slice()));
    client.close(&fh_r).await.unwrap();

    // --- Finding #2 (5105136073): PlacementGetWriteCapKey returns verifying key only ---
    let node_secret = default_node_auth_secret();
    let attacker_info = ct.targets.get(&attacker_tid).unwrap();
    let attacker_adm_key = derive_target_node_key(
        &node_secret,
        attacker_tid,
        attacker_info.host_id,
        attacker_info.rack_id,
        &attacker_info.endpoint,
    );
    let mask_nonce = random_auth_nonce();
    let gk_inner = zulufs_common::encode_compact(&GetWriteCapKeyReq {
        target_id: attacker_tid,
        boot_instance_id: 36_000 + u64::from(attacker_tid.0),
        mask_nonce,
    })
    .unwrap();
    let mut gk_hdr = WireFrameHeader::new(
        RpcOpCode::PlacementGetWriteCapKey as u16,
        WIRE_FLAG_HAS_AUTH_ENVELOPE,
        tcp.next_request_id(),
        ChainEpoch(0),
        ChunkVersion::ZERO,
        0,
        0,
    );
    let gk_sealed = seal_authenticated_payload_with_nonce(
        ControlAuthRole::TargetNode,
        &attacker_adm_key,
        RpcOpCode::PlacementGetWriteCapKey as u16,
        gk_hdr.auth_context(),
        current_wall_ms(),
        mask_nonce,
        &gk_inner,
    );
    gk_hdr.payload_len = gk_sealed.len() as u32;
    let gk_raw = tcp
        .call_rpc_frame(
            &ep,
            gk_hdr,
            bytes::Bytes::from(gk_sealed),
            Duration::from_secs(5),
        )
        .await
        .unwrap();
    let gk_verified = open_authenticated_response(
        &gk_raw,
        &attacker_adm_key,
        RpcOpCode::PlacementGetWriteCapKey as u16,
        gk_hdr.auth_context(),
        &mask_nonce,
        attacker_tid,
    )
    .unwrap();
    let gk_resp: GetWriteCapKeyResp = zulufs_common::decode_compact(gk_verified).unwrap();
    let unmasked_vk = mask_write_cap_key_for_target(
        &attacker_adm_key,
        &mask_nonce,
        &gk_resp.masked_write_cap_key,
    );
    assert_eq!(unmasked_vk, derive_write_cap_verifying_key(&node_secret));
    assert_ne!(unmasked_vk, derive_write_cap_signing_seed(&node_secret));

    for (label, forged_seed) in [("verifying_key", unmasked_vk), ("rogue_seed", [0x99u8; 32])] {
        let forged_cap = WriteCapToken::sign_with_flags(
            &forged_seed,
            f_r.inode_id,
            0,
            def_chain,
            0,
            0,
            0,
            WRITE_CAP_FLAG_UNLIMITED,
            64 * 1024 * 1024,
            current_wall_ms().saturating_add(60_000),
        );
        let err = tr
            .call_rpc(
                &head_ep,
                mk_hdr(
                    RpcOpCode::StorageWriteChunk,
                    10,
                    def_chain,
                    def_entry.chain_epoch,
                    WIRE_FLAG_MUTATING | WIRE_FLAG_HAS_WRITE_CAP,
                ),
                bytes::Bytes::from(prepend_write_cap(
                    &forged_cap,
                    &mk_write(def_chain, def_entry.chain_epoch, chunk_r, &data_r),
                )),
            )
            .await
            .unwrap_err();
        assert!(
            matches!(err, ZulufsError::PermissionDenied(ref m) if m.contains("invalid write capability signature")),
            "forged cap using {label} must fail invalid write capability signature, got {err:?}"
        );
    }

    // --- Finding #3 (5105136084): Per-sender Ed25519 StoragePeer & role/chain auth ---
    let attacker_peer_seed = derive_target_peer_signing_seed(&attacker_adm_key);
    let head_info = ct.targets.get(&head_tid).unwrap();
    let head_peer_seed = derive_target_peer_signing_seed(&derive_target_node_key(
        &node_secret,
        head_tid,
        head_info.host_id,
        head_info.rack_id,
        &head_info.endpoint,
    ));
    let tail_info = ct.targets.get(&tail_tid).unwrap();
    let tail_peer_seed = derive_target_peer_signing_seed(&derive_target_node_key(
        &node_secret,
        tail_tid,
        tail_info.host_id,
        tail_info.rack_id,
        &tail_info.endpoint,
    ));
    let send_peer = |dest_ep: &EndpointAddr,
                     dest_tid: TargetId,
                     sender: zulufs_common::StoragePeerSender,
                     seed: &[u8; 32],
                     op: RpcOpCode,
                     req_id: u64,
                     inner: Vec<u8>| {
        let hdr = mk_hdr(
            op,
            req_id,
            def_chain,
            def_entry.chain_epoch,
            WIRE_FLAG_MUTATING | WIRE_FLAG_HAS_AUTH_ENVELOPE,
        );
        let sealed = seal_storage_peer_payload(
            sender,
            seed,
            dest_tid,
            op as u16,
            hdr.auth_context(),
            current_wall_ms(),
            &inner,
        );
        let tr = &tr;
        let dest_ep = dest_ep.clone();
        async move { tr.call_rpc(&dest_ep, hdr, bytes::Bytes::from(sealed)).await }
    };

    let meta_only_ops = [
        (
            "StorageDeleteChunk",
            RpcOpCode::StorageDeleteChunk,
            zulufs_common::encode_compact(&StorageDeleteChunkReq {
                chain_id: def_chain,
                chain_epoch: def_entry.chain_epoch,
                chunk_id: chunk_r,
                cutoff_truncate_seq: None,
            })
            .unwrap(),
        ),
        (
            "StorageTruncateChunk",
            RpcOpCode::StorageTruncateChunk,
            zulufs_common::encode_compact(&StorageTruncateChunkReq {
                chain_id: def_chain,
                chain_epoch: def_entry.chain_epoch,
                chunk_id: chunk_r,
                new_len: 0,
                truncate_seq: 1,
            })
            .unwrap(),
        ),
        (
            "StorageRevokeWriteCap",
            RpcOpCode::StorageRevokeWriteCap,
            zulufs_common::encode_compact(&StorageRevokeWriteCapReq {
                shard_id: HomeShardId(0),
                inode_min_cap_gen: Some((f_r.inode_id, 999)),
                min_shard_cap_epoch: None,
                retention_until_ms: current_wall_ms().saturating_add(60_000),
            })
            .unwrap(),
        ),
        (
            "StorageTombstoneRedirected",
            RpcOpCode::StorageTombstoneRedirected,
            zulufs_common::encode_compact(&StorageTombstoneRedirectedReq {
                chain_id: def_chain,
                chain_epoch: def_entry.chain_epoch,
                chunk_id: chunk_r,
                new_chain_id: cand_b,
                freeze_only: false,
            })
            .unwrap(),
        ),
    ];
    let mut rid = 100u64;
    for (name, op, inner) in meta_only_ops {
        for sender in [
            zulufs_common::StoragePeerSender::Target(attacker_tid),
            zulufs_common::StoragePeerSender::Meta,
        ] {
            rid += 1;
            let err = send_peer(
                &head_ep,
                head_tid,
                sender,
                &attacker_peer_seed,
                op,
                rid,
                inner.clone(),
            )
            .await
            .unwrap_err();
            assert!(
                matches!(err, ZulufsError::PermissionDenied(_)),
                "{name} signed by attacker as {sender:?} must fail PermissionDenied, got {err:?}"
            );
        }
    }

    let fwd_write_inner = zulufs_common::encode_compact(&CraqForwardWriteReq {
        chain_id: def_chain,
        chain_epoch: def_entry.chain_epoch,
        chunk_id: chunk_r,
        assigned_version: ChunkVersion::new(def_entry.chain_epoch, zulufs_common::SliceSeq(99)),
        prev_chunk_version: ChunkVersion::ZERO,
        offset: 0,
        len: 4096,
        subblock_mask: 1,
        truncate_seq: 0,
        min_valid_truncate_seq: 0,
        checksums: cs4k(&data_r),
        is_tiny_v1: true,
        commit_immediately: true,
        inline_data: Some(data_r.clone()),
        rma_window: None,
    })
    .unwrap();
    let craq_attacker_ops = [
        (
            "CraqForwardWrite",
            RpcOpCode::CraqForwardWrite,
            fwd_write_inner.clone(),
        ),
        (
            "CraqForwardTruncate",
            RpcOpCode::CraqForwardTruncate,
            zulufs_common::encode_compact(&CraqForwardTruncateReq {
                chain_id: def_chain,
                chain_epoch: def_entry.chain_epoch,
                chunk_id: chunk_r,
                assigned_version: ChunkVersion::new(
                    def_entry.chain_epoch,
                    zulufs_common::SliceSeq(99),
                ),
                prev_chunk_version: ChunkVersion::ZERO,
                new_len: 0,
                truncate_seq: 1,
                min_valid_truncate_seq: 0,
            })
            .unwrap(),
        ),
        (
            "CraqForwardDelete",
            RpcOpCode::CraqForwardDelete,
            zulufs_common::encode_compact(&CraqForwardDeleteReq {
                chain_id: def_chain,
                chain_epoch: def_entry.chain_epoch,
                chunk_id: chunk_r,
                assigned_version: ChunkVersion::new(
                    def_entry.chain_epoch,
                    zulufs_common::SliceSeq(99),
                ),
                prev_chunk_version: ChunkVersion::ZERO,
                cutoff_truncate_seq: None,
            })
            .unwrap(),
        ),
        (
            "CraqCommitClean",
            RpcOpCode::CraqCommitClean,
            zulufs_common::encode_compact(&CraqCommitCleanReq {
                chain_id: def_chain,
                chain_epoch: def_entry.chain_epoch,
                chunk_id: chunk_r,
                committed_version: ChunkVersion::ZERO,
                clean_subblock_mask: 1,
                rollback_uncommitted_above: false,
            })
            .unwrap(),
        ),
        (
            "CraqSplicePendingDirty",
            RpcOpCode::CraqSplicePendingDirty,
            zulufs_common::encode_compact(&CraqSplicePendingDirtyReq {
                chain_id: def_chain,
                chain_epoch: def_entry.chain_epoch,
                sender_pdirty_chunks: Vec::new(),
            })
            .unwrap(),
        ),
    ];
    for (name, op, inner) in craq_attacker_ops {
        rid += 1;
        let err = send_peer(
            &tail_ep,
            tail_tid,
            zulufs_common::StoragePeerSender::Target(attacker_tid),
            &attacker_peer_seed,
            op,
            rid,
            inner,
        )
        .await
        .unwrap_err();
        assert!(
            matches!(err, ZulufsError::PermissionDenied(_)),
            "{name} from non-member attacker to tail must fail PermissionDenied, got {err:?}"
        );
    }

    // Reverse hop: Tail -> Head CraqForwardWrite must fail PermissionDenied.
    rid += 1;
    let err_rev = send_peer(
        &head_ep,
        head_tid,
        zulufs_common::StoragePeerSender::Target(tail_tid),
        &tail_peer_seed,
        RpcOpCode::CraqForwardWrite,
        rid,
        fwd_write_inner,
    )
    .await
    .unwrap_err();
    assert!(
        matches!(err_rev, ZulufsError::PermissionDenied(_)),
        "CraqForwardWrite from Tail -> Head must fail PermissionDenied, got {err_rev:?}"
    );

    // Destination binding: envelope sealed for tail_tid replayed to attacker_tid (on a chain where
    // attacker_tid IS a member, bypassing the pre-payload membership fence) must fail Ed25519 verify.
    rid += 1;
    let att_entry = ct
        .chains
        .values()
        .find(|c| c.members.contains(&attacker_tid))
        .unwrap();
    let cc_inner = zulufs_common::encode_compact(&CraqCommitCleanReq {
        chain_id: att_entry.chain_id,
        chain_epoch: att_entry.chain_epoch,
        chunk_id: chunk_r,
        committed_version: ChunkVersion::ZERO,
        clean_subblock_mask: 1,
        rollback_uncommitted_above: false,
    })
    .unwrap();
    let cc_hdr = mk_hdr(
        RpcOpCode::CraqCommitClean,
        rid,
        att_entry.chain_id,
        att_entry.chain_epoch,
        WIRE_FLAG_MUTATING | WIRE_FLAG_HAS_AUTH_ENVELOPE,
    );
    let cc_sealed_for_tail = seal_storage_peer_payload(
        zulufs_common::StoragePeerSender::Target(head_tid),
        &head_peer_seed,
        tail_tid,
        RpcOpCode::CraqCommitClean as u16,
        cc_hdr.auth_context(),
        current_wall_ms(),
        &cc_inner,
    );
    let err_dest = tr
        .call_rpc(&attacker_ep, cc_hdr, bytes::Bytes::from(cc_sealed_for_tail))
        .await
        .unwrap_err();
    assert!(
        matches!(err_dest, ZulufsError::PermissionDenied(ref m) if m.contains("signature verification failed")),
        "replaying envelope sealed for tail_tid to attacker_tid must fail Ed25519 signature verification, got {err_dest:?}"
    );

    // --- Finding #4 (5105208473): ExpireClientSession revokes write cap before refund/GC ---
    let qdir_exp = s0
        .mkdir(MkdirReq {
            parent: InodeId::ROOT,
            name: "c36_exp".into(),
            mode: 0o755,
            uid: 0,
            gid: 0,
        })
        .await
        .unwrap()
        .attr
        .inode_id;
    s0.set_dir_quota(SetDirQuotaReq {
        dir_ino: qdir_exp,
        max_bytes: 64 * 1024 * 1024,
        max_inodes: 32,
    })
    .await
    .unwrap();
    let sess_exp = 36_404u64;
    let f_exp = s0
        .create(CreateReq {
            parent: qdir_exp,
            name: "expire_cap.bin".into(),
            mode: 0o644,
            uid: 0,
            gid: 0,
            session_id: sess_exp,
            handle_id: 1,
            callback_endpoint: None,
            expected_size: None,
            alloc_view_id: 0,
        })
        .await
        .unwrap()
        .attr;
    let exp_chunk0 = ChunkId::new(f_exp.inode_id, 0);
    let exp_view: AllocView = meta
        .placement()
        .fsm()
        .get_alloc_view(f_exp.stripe_seed.alloc_view_id)
        .unwrap();
    let exp_chain = f_exp.stripe_seed.resolve_chain(0, &exp_view);
    let exp_entry = ct.chains.get(&exp_chain).unwrap();
    let exp_head_tid = exp_entry.members[0];
    let exp_tail_tid = exp_entry.members[1];
    let exp_head_ep = ep_of(exp_head_tid);
    let exp_head_target = &targets[(exp_head_tid.0 - 1) as usize];
    let exp_tail_target = &targets[(exp_tail_tid.0 - 1) as usize];

    let cap_exp = s0
        .reserve_chunks_v2(ReserveChunksV2Req {
            inode_id: f_exp.inode_id,
            target_chunk_idx: 0,
            sparse: false,
            min_write_end: Some(4096),
        })
        .await
        .unwrap()
        .write_cap
        .unwrap();
    assert!(
        s0.get_dir_quota(GetDirQuotaReq { dir_ino: qdir_exp })
            .await
            .unwrap()
            .quota
            .unwrap()
            .used_bytes
            > 0
    );
    let exp_data = vec![0xE4u8; 4096];
    tr.call_rpc(
        &exp_head_ep,
        mk_hdr(
            RpcOpCode::StorageWriteChunk,
            200,
            exp_chain,
            exp_entry.chain_epoch,
            WIRE_FLAG_MUTATING | WIRE_FLAG_HAS_WRITE_CAP,
        ),
        bytes::Bytes::from(prepend_write_cap(
            &cap_exp,
            &mk_write(exp_chain, exp_entry.chain_epoch, exp_chunk0, &exp_data),
        )),
    )
    .await
    .unwrap();
    assert!(
        exp_head_target
            .meta_store()
            .get_chunk_meta(&**exp_head_target.kv(), exp_chain, exp_chunk0)
            .await
            .unwrap()
            .is_some()
            && exp_tail_target
                .meta_store()
                .get_chunk_meta(&**exp_tail_target.kv(), exp_chain, exp_chunk0)
                .await
                .unwrap()
                .is_some()
    );

    tokio::time::sleep(Duration::from_millis(650)).await;
    let swept = s0.sweep_expired_sessions_once().await.unwrap();
    assert!(swept >= 1, "expected session {sess_exp} to be swept");
    let _ = s0.run_graveyard_pass().await.unwrap();
    assert!(
        exp_head_target
            .meta_store()
            .get_chunk_meta(&**exp_head_target.kv(), exp_chain, exp_chunk0)
            .await
            .unwrap()
            .is_none()
            && exp_tail_target
                .meta_store()
                .get_chunk_meta(&**exp_tail_target.kv(), exp_chain, exp_chunk0)
                .await
                .unwrap()
                .is_none(),
        "expired writer's unpersisted chunk must be deleted from both head and tail"
    );
    assert_eq!(
        s0.get_dir_quota(GetDirQuotaReq { dir_ino: qdir_exp })
            .await
            .unwrap()
            .quota
            .unwrap()
            .used_bytes,
        0
    );

    let replay_err = tr
        .call_rpc(
            &exp_head_ep,
            mk_hdr(
                RpcOpCode::StorageWriteChunk,
                201,
                exp_chain,
                exp_entry.chain_epoch,
                WIRE_FLAG_MUTATING | WIRE_FLAG_HAS_WRITE_CAP,
            ),
            bytes::Bytes::from(prepend_write_cap(
                &cap_exp,
                &mk_write(exp_chain, exp_entry.chain_epoch, exp_chunk0, &exp_data),
            )),
        )
        .await
        .unwrap_err();
    assert!(
        matches!(replay_err, ZulufsError::PermissionDenied(ref m) if m.contains("write capability revoked for inode")),
        "replaying unexpired cap after session expiry must fail revoked, got {replay_err:?}"
    );
    assert!(
        exp_head_target
            .meta_store()
            .get_chunk_meta(&**exp_head_target.kv(), exp_chain, exp_chunk0)
            .await
            .unwrap()
            .is_none()
            && exp_tail_target
                .meta_store()
                .get_chunk_meta(&**exp_tail_target.kv(), exp_chain, exp_chunk0)
                .await
                .unwrap()
                .is_none(),
        "rejected replay must not recreate chunk on head or tail"
    );

    // --- Finding #5 (5105457811): Unlink + close + Graveyard must bump & revoke cap_gen == 0 ---
    let (fh_u, f_u) = client
        .create(qdir_exp, "unlink_graveyard.bin", 0o644, None)
        .await
        .unwrap();
    let u_chunk0 = ChunkId::new(f_u.inode_id, 0);
    let u_view: AllocView = meta
        .placement()
        .fsm()
        .get_alloc_view(f_u.stripe_seed.alloc_view_id)
        .unwrap();
    let u_chain = f_u.stripe_seed.resolve_chain(0, &u_view);
    let u_entry = ct.chains.get(&u_chain).unwrap();
    let u_head_tid = u_entry.members[0];
    let u_tail_tid = u_entry.members[1];
    let u_head_ep = ep_of(u_head_tid);
    let u_head_target = &targets[(u_head_tid.0 - 1) as usize];
    let u_tail_target = &targets[(u_tail_tid.0 - 1) as usize];

    let cap_u = s0
        .reserve_chunks_v2(ReserveChunksV2Req {
            inode_id: f_u.inode_id,
            target_chunk_idx: 0,
            sparse: false,
            min_write_end: Some(4096),
        })
        .await
        .unwrap()
        .write_cap
        .unwrap();
    assert_eq!(cap_u.cap_gen, 0, "initial cap_gen should be 0");
    let u_data = vec![0xD5u8; 4096];
    tr.call_rpc(
        &u_head_ep,
        mk_hdr(
            RpcOpCode::StorageWriteChunk,
            210,
            u_chain,
            u_entry.chain_epoch,
            WIRE_FLAG_MUTATING | WIRE_FLAG_HAS_WRITE_CAP,
        ),
        bytes::Bytes::from(prepend_write_cap(
            &cap_u,
            &mk_write(u_chain, u_entry.chain_epoch, u_chunk0, &u_data),
        )),
    )
    .await
    .unwrap();
    client
        .unlink(qdir_exp, "unlink_graveyard.bin")
        .await
        .unwrap();
    client.close(&fh_u).await.unwrap();
    let _ = s0.run_graveyard_pass().await.unwrap();
    assert!(
        u_head_target
            .meta_store()
            .get_chunk_meta(&**u_head_target.kv(), u_chain, u_chunk0)
            .await
            .unwrap()
            .is_none()
            && u_tail_target
                .meta_store()
                .get_chunk_meta(&**u_tail_target.kv(), u_chain, u_chunk0)
                .await
                .unwrap()
                .is_none(),
        "Graveyard must delete unlinked+closed chunk from head and tail"
    );
    assert_eq!(
        s0.get_dir_quota(GetDirQuotaReq { dir_ino: qdir_exp })
            .await
            .unwrap()
            .quota
            .unwrap()
            .used_bytes,
        0
    );
    let u_replay_err = tr
        .call_rpc(
            &u_head_ep,
            mk_hdr(
                RpcOpCode::StorageWriteChunk,
                211,
                u_chain,
                u_entry.chain_epoch,
                WIRE_FLAG_MUTATING | WIRE_FLAG_HAS_WRITE_CAP,
            ),
            bytes::Bytes::from(prepend_write_cap(
                &cap_u,
                &mk_write(u_chain, u_entry.chain_epoch, u_chunk0, &u_data),
            )),
        )
        .await
        .unwrap_err();
    assert!(
        matches!(u_replay_err, ZulufsError::PermissionDenied(ref m) if m.contains("write capability revoked for inode")),
        "replaying unexpired cap_gen==0 token after unlink+close+graveyard must fail revoked, got {u_replay_err:?}"
    );
    assert!(
        u_head_target
            .meta_store()
            .get_chunk_meta(&**u_head_target.kv(), u_chain, u_chunk0)
            .await
            .unwrap()
            .is_none()
            && u_tail_target
                .meta_store()
                .get_chunk_meta(&**u_tail_target.kv(), u_chain, u_chunk0)
                .await
                .unwrap()
                .is_none(),
        "rejected unlink+graveyard replay must not recreate chunk on head or tail"
    );

    tcp.shutdown();
    client.shutdown();
    for s in storages {
        s.shutdown();
    }
    meta.shutdown().await;
    drop(dirs);
}

/// Cycle 37 E2E regression:
/// Verifies that unexpired `WriteCapToken`s minted before:
/// 1. rename overwrite (`rename(src, dst)` over finite-quota `dst`),
/// 2. same-quota `seal_and_atomic_rename` with reserved bytes,
/// 3. `truncate(0)` on a finite-quota file,
/// 4. `purge_trash` on a trashed finite-quota file
/// are all revoked on storage targets BEFORE quota refund and rejected with `PermissionDenied`
/// on direct storage replay.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cycle37_pre_refund_write_cap_revocation_on_rename_overwrite_seal_truncate_and_purge_trash()
{
    use zulufs_common::{
        AllocView, ChainEpoch, ChainId, ChunkVersion, PurgeTrashReq, ReserveChunksV2Req, RpcOpCode,
        SealAndAtomicRenameReq, StorageWriteChunkReq, WIRE_FLAG_HAS_WRITE_CAP, WIRE_FLAG_MUTATING,
        WireFrameHeader, WriteCapToken,
    };
    use zulufs_transport::{DualModeConfig, DualModeTransport, EndpointAddr, TcpTransport};

    let cluster =
        EdquotE2eCluster::start_with_options_and_sweep(5_000, 60_000, Duration::from_secs(3600))
            .await;
    let s0 = cluster.meta.namespace_shard(HomeShardId(0)).unwrap();
    let client = ZulufsClient::connect(ZulufsClientConfig::new(cluster.meta_addrs.clone()))
        .await
        .unwrap();
    let tcp = Arc::new(TcpTransport::new());
    let tr = Arc::new(DualModeTransport::tcp_only(
        Arc::clone(&tcp),
        DualModeConfig::default(),
    ));
    let (ct, _) = cluster.meta.placement().fsm().snapshot_chain_table();

    let qdir = client
        .mkdir(InodeId::ROOT, "c37_e2e_q", 0o755)
        .await
        .unwrap()
        .inode_id;
    s0.set_dir_quota(SetDirQuotaReq {
        dir_ino: qdir,
        max_bytes: 64 * 1024 * 1024,
        max_inodes: 64,
    })
    .await
    .unwrap();

    let replay_cap = |cap: &WriteCapToken, attr: &zulufs_common::InodeAttr, req_id: u64| {
        let tr = Arc::clone(&tr);
        let ct = ct.clone();
        let meta = Arc::clone(&cluster.meta);
        let cap = *cap;
        let attr = attr.clone();
        async move {
            let view: AllocView = meta
                .placement()
                .fsm()
                .get_alloc_view(attr.stripe_seed.alloc_view_id)
                .unwrap();
            let chain: ChainId = attr.stripe_seed.resolve_chain(0, &view);
            let entry = ct.chains.get(&chain).unwrap();
            let head_ep =
                EndpointAddr::from(ct.targets.get(&entry.members[0]).unwrap().endpoint.as_str());
            let chunk0 = ChunkId::new(attr.inode_id, 0);
            let data = vec![0xE7u8; 4096];
            let body = zulufs_common::encode_compact(&StorageWriteChunkReq {
                chain_id: chain,
                chain_epoch: entry.chain_epoch,
                chunk_id: chunk0,
                offset: 0,
                len: data.len() as u32,
                truncate_seq: 0,
                min_valid_truncate_seq: 0,
                commit_immediately: true,
                stream_id: 0,
                stream_base_offset: None,
                checksums: zulufs_common::WireWriteChecksums {
                    head_edge_crc32c: None,
                    interior_block_crc32c: vec![zulufs_common::crc32c_block_4k(&data)],
                    tail_edge_crc32c: None,
                },
                inline_data: Some(data),
                rma_window: None,
            })
            .unwrap();
            let framed = zulufs_common::prepend_write_cap(&cap, &body);
            let hdr = WireFrameHeader::new(
                RpcOpCode::StorageWriteChunk as u16,
                WIRE_FLAG_MUTATING | WIRE_FLAG_HAS_WRITE_CAP,
                req_id,
                ChainEpoch(entry.chain_epoch.0),
                ChunkVersion::ZERO,
                0,
                framed.len() as u32,
            )
            .with_chain_scope(chain, entry.chain_epoch, false);
            tr.call_rpc(&head_ep, hdr, bytes::Bytes::from(framed)).await
        }
    };

    // 1. Rename overwrite revokes overwritten `dst`'s unexpired WriteCapToken.
    let (_fh_src, _src_attr) = client
        .create(qdir, "ren_src.bin", 0o644, None)
        .await
        .unwrap();
    let (fh_dst, dst_attr) = client
        .create(qdir, "ren_dst.bin", 0o644, None)
        .await
        .unwrap();
    client.close(&fh_dst).await.unwrap();
    let dst_cap = s0
        .reserve_chunks_v2(ReserveChunksV2Req {
            inode_id: dst_attr.inode_id,
            target_chunk_idx: 0,
            sparse: false,
            min_write_end: Some(4096),
        })
        .await
        .unwrap()
        .write_cap
        .unwrap();
    client
        .rename(qdir, "ren_src.bin", qdir, "ren_dst.bin")
        .await
        .unwrap();
    let err = replay_cap(&dst_cap, &dst_attr, 37_101).await.unwrap_err();
    assert!(
        matches!(err, ZulufsError::PermissionDenied(ref m) if m.contains("write capability revoked for inode")),
        "rename overwrite must revoke dst write cap, got {err:?}"
    );

    // 2. Same-quota SealAndAtomicRename revokes `.tmp`'s unexpired WriteCapToken.
    let (fh_tmp, tmp_attr) = client.create(qdir, "seal.tmp", 0o644, None).await.unwrap();
    let tmp_cap = s0
        .reserve_chunks_v2(ReserveChunksV2Req {
            inode_id: tmp_attr.inode_id,
            target_chunk_idx: 0,
            sparse: false,
            min_write_end: Some(8192),
        })
        .await
        .unwrap()
        .write_cap
        .unwrap();
    s0.seal_and_atomic_rename(SealAndAtomicRenameReq {
        tmp_parent: qdir,
        tmp_name: "seal.tmp".into(),
        dst_parent: qdir,
        dst_name: "seal.final".into(),
        session_id: client.session().session_id(),
        handle_id: fh_tmp.handle_id,
        final_size: 4096,
        observed_truncate_seq: 0,
    })
    .await
    .unwrap();
    let err = replay_cap(&tmp_cap, &tmp_attr, 37_102).await.unwrap_err();
    assert!(
        matches!(err, ZulufsError::PermissionDenied(ref m) if m.contains("write capability revoked for inode")),
        "same-quota seal_and_atomic_rename must revoke tmp write cap, got {err:?}"
    );

    // 3. Truncate(0) revokes the file's unexpired WriteCapToken.
    let (_fh_tr, tr_attr) = client.create(qdir, "trunc.bin", 0o644, None).await.unwrap();
    let tr_cap = s0
        .reserve_chunks_v2(ReserveChunksV2Req {
            inode_id: tr_attr.inode_id,
            target_chunk_idx: 0,
            sparse: false,
            min_write_end: Some(4096),
        })
        .await
        .unwrap()
        .write_cap
        .unwrap();
    client.truncate(tr_attr.inode_id, 0).await.unwrap();
    let err = replay_cap(&tr_cap, &tr_attr, 37_103).await.unwrap_err();
    assert!(
        matches!(err, ZulufsError::PermissionDenied(ref m) if m.contains("write capability revoked for inode")),
        "truncate(0) must revoke write cap, got {err:?}"
    );

    // 4. PurgeTrash revokes a trashed file's unexpired WriteCapToken.
    let (fh_pt, pt_attr) = client.create(qdir, "trash.bin", 0o644, None).await.unwrap();
    client.close(&fh_pt).await.unwrap();
    let pt_cap = s0
        .reserve_chunks_v2(ReserveChunksV2Req {
            inode_id: pt_attr.inode_id,
            target_chunk_idx: 0,
            sparse: false,
            min_write_end: Some(4096),
        })
        .await
        .unwrap()
        .write_cap
        .unwrap();
    client.unlink(qdir, "trash.bin").await.unwrap();
    let op_id = s0
        .list_trash()
        .await
        .unwrap()
        .items
        .into_iter()
        .find(|e| e.inode_id == pt_attr.inode_id)
        .expect("trashed file must be in trash")
        .op_id;
    let purged = s0
        .purge_trash(PurgeTrashReq { op_id: Some(op_id) })
        .await
        .unwrap()
        .purged;
    assert_eq!(purged, 1);
    let err = replay_cap(&pt_cap, &pt_attr, 37_104).await.unwrap_err();
    assert!(
        matches!(err, ZulufsError::PermissionDenied(ref m) if m.contains("write capability revoked for inode")),
        "purge_trash must revoke trashed file's write cap, got {err:?}"
    );

    tcp.shutdown();
    client.shutdown();
    cluster.shutdown().await;
}

/// Cycle 39 security regression (`PRRT_kwDOWc4Yj87LSs1T`):
/// Verifies that with `trash_retention_ms == 0` and a finite directory quota, unlinking an open
/// file (writer or reader) keeps BOTH its bytes and its inode charged to `DirQuota` as an
/// `OrphanInode` until the final handle closes or the session expires, blocking the
/// create→write→unlink unbounded storage-pinning bypass.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cycle39_open_orphan_keeps_quota_charged_until_final_close_or_expiry() {
    let cluster =
        EdquotE2eCluster::start_with_options_and_sweep(400, 0, Duration::from_secs(3600)).await;
    let s0 = cluster.meta.namespace_shard(HomeShardId(0)).unwrap();
    let client = ZulufsClient::connect(ZulufsClientConfig::new(cluster.meta_addrs.clone()))
        .await
        .unwrap();

    let qdir = client
        .mkdir(InodeId::ROOT, "c39_orphan_q", 0o755)
        .await
        .unwrap()
        .inode_id;
    s0.set_dir_quota(SetDirQuotaReq {
        dir_ino: qdir,
        max_bytes: 96 * 1024,
        max_inodes: 4,
    })
    .await
    .unwrap();

    // 1. Writer keeps handle open across unlink: quota stays charged, 2nd 64 KiB write hits EDQUOT.
    let (fh1, _a1) = client
        .create(qdir, "orphan1.bin", 0o644, None)
        .await
        .unwrap();
    client
        .pwrite(&fh1, 0, &vec![0xAB; 64 * 1024])
        .await
        .unwrap();
    client.fsync(&fh1).await.unwrap();
    client.unlink(qdir, "orphan1.bin").await.unwrap();

    let q_after_unlink = s0
        .get_dir_quota(GetDirQuotaReq { dir_ino: qdir })
        .await
        .unwrap()
        .quota
        .unwrap();
    assert!(
        q_after_unlink.used_bytes >= 64 * 1024,
        "open orphan bytes must remain charged after unlink, got {}",
        q_after_unlink.used_bytes
    );
    assert_eq!(
        q_after_unlink.used_inodes, 1,
        "open orphan inode must remain charged after unlink"
    );

    let (fh2, _a2) = client
        .create(qdir, "orphan2.bin", 0o644, None)
        .await
        .unwrap();
    let err = client
        .pwrite(&fh2, 0, &vec![0xCD; 65 * 1024])
        .await
        .unwrap_err();
    assert_eq!(
        err.posix_error_kind(),
        PosixErrorKind::Edquot,
        "must not bypass finite quota via open unlinked orphans"
    );
    client.close(&fh2).await.unwrap();
    client.unlink(qdir, "orphan2.bin").await.unwrap();

    // Closing final writer handle refunds orphan bytes + inode.
    client.close(&fh1).await.unwrap();
    let q_after_close = s0
        .get_dir_quota(GetDirQuotaReq { dir_ino: qdir })
        .await
        .unwrap()
        .quota
        .unwrap();
    assert_eq!(q_after_close.used_bytes, 0);
    assert_eq!(q_after_close.used_inodes, 0);

    // 2. Reader-only open handle on unlinked file keeps quota charged until final reader closes.
    let (fh_w, a_r) = client
        .create(qdir, "reader_orphan.bin", 0o644, None)
        .await
        .unwrap();
    client
        .pwrite(&fh_w, 0, &vec![0xEF; 64 * 1024])
        .await
        .unwrap();
    client.fsync(&fh_w).await.unwrap();
    client.close(&fh_w).await.unwrap();
    let (fh_r, _) = client.open(a_r.inode_id, false, false, None).await.unwrap();
    client.unlink(qdir, "reader_orphan.bin").await.unwrap();

    let q_reader_orphan = s0
        .get_dir_quota(GetDirQuotaReq { dir_ino: qdir })
        .await
        .unwrap()
        .quota
        .unwrap();
    assert_eq!(q_reader_orphan.used_bytes, 64 * 1024);
    assert_eq!(q_reader_orphan.used_inodes, 1);

    client.close(&fh_r).await.unwrap();
    let q_after_reader_close = s0
        .get_dir_quota(GetDirQuotaReq { dir_ino: qdir })
        .await
        .unwrap()
        .quota
        .unwrap();
    assert_eq!(q_after_reader_close.used_bytes, 0);
    assert_eq!(q_after_reader_close.used_inodes, 0);

    // 3. Session expiry refunds open-orphan bytes + inode when client crashes without closing.
    let (fh_exp, _a_exp) = client
        .create(qdir, "exp_orphan.bin", 0o644, None)
        .await
        .unwrap();
    client
        .pwrite(&fh_exp, 0, &vec![0x99; 64 * 1024])
        .await
        .unwrap();
    client.fsync(&fh_exp).await.unwrap();
    client.unlink(qdir, "exp_orphan.bin").await.unwrap();
    client.shutdown();

    tokio::time::sleep(Duration::from_millis(650)).await;
    let swept = s0.sweep_expired_sessions_once().await.unwrap();
    assert!(swept >= 1, "expired session must be swept");
    let q_after_exp = s0
        .get_dir_quota(GetDirQuotaReq { dir_ino: qdir })
        .await
        .unwrap()
        .quota
        .unwrap();
    assert_eq!(q_after_exp.used_bytes, 0);
    assert_eq!(q_after_exp.used_inodes, 0);

    cluster.shutdown().await;
}

/// Cycle 40 security regression (`PRRT_kwDOWc4Yj87LS3JP`):
/// Verifies that `authorize_chunk_redirect`:
/// 1. Requires an active open writer handle (`PermissionDenied` when closed),
/// 2. Preserves the existing candidate lease deadline across candidate switches (cannot extend),
/// 3. Rate-limits repeated candidate supersessions (`alt1 <-> alt2`) with `Busy` to bound
///    `StorageRevokeWriteCap` fan-out and `DeleteChunkOnChain` task accumulation.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cycle40_redirect_supersession_requires_writer_handle_preserves_deadline_and_rate_limits() {
    use zulufs_common::{AllocView, AuthorizeChunkRedirectReq, ReserveChunksV2Req};

    let cluster =
        EdquotE2eCluster::start_with_options_and_sweep(5_000, 0, Duration::from_secs(3600)).await;
    let s0 = cluster.meta.namespace_shard(HomeShardId(0)).unwrap();
    let client = ZulufsClient::connect(ZulufsClientConfig::new(cluster.meta_addrs.clone()))
        .await
        .unwrap();

    let (fh, attr) = client
        .create(InodeId::ROOT, "c40_redir.bin", 0o644, None)
        .await
        .unwrap();
    let _ = s0
        .reserve_chunks_v2(ReserveChunksV2Req {
            inode_id: attr.inode_id,
            target_chunk_idx: 0,
            sparse: false,
            min_write_end: Some(4096),
        })
        .await
        .unwrap();

    let view: AllocView = cluster
        .meta
        .placement()
        .fsm()
        .get_alloc_view(attr.stripe_seed.alloc_view_id)
        .unwrap();
    let chunk0 = ChunkId::new(attr.inode_id, 0);
    let def_chain = attr.stripe_seed.resolve_chain(0, &view);
    let (ct, _) = cluster.meta.placement().fsm().snapshot_chain_table();
    let alts: Vec<_> = ct
        .chains
        .keys()
        .copied()
        .filter(|&c| c != def_chain)
        .collect();
    assert!(
        alts.len() >= 2,
        "need at least 2 alternate chains for supersession test"
    );
    let (alt1, alt2) = (alts[0], alts[1]);

    // Initial redirect authorization to alt1 succeeds.
    let r1 = s0
        .authorize_chunk_redirect(AuthorizeChunkRedirectReq {
            chunk_id: chunk0,
            old_chain_id: def_chain,
            new_chain_id: alt1,
            observed_truncate_seq: 0,
            min_write_end: Some(4096),
        })
        .await
        .unwrap();
    // Switch #1 (alt1 -> alt2) succeeds and does NOT extend candidate_expires_at_ms.
    let r2 = s0
        .authorize_chunk_redirect(AuthorizeChunkRedirectReq {
            chunk_id: chunk0,
            old_chain_id: def_chain,
            new_chain_id: alt2,
            observed_truncate_seq: 0,
            min_write_end: Some(4096),
        })
        .await
        .unwrap();
    assert!(
        r2.write_cap.expires_at_ms <= r1.write_cap.expires_at_ms,
        "candidate switch must not extend redirect lease deadline"
    );
    // Switch #2 (alt2 -> alt1) succeeds (within limit of 2).
    let _r3 = s0
        .authorize_chunk_redirect(AuthorizeChunkRedirectReq {
            chunk_id: chunk0,
            old_chain_id: def_chain,
            new_chain_id: alt1,
            observed_truncate_seq: 0,
            min_write_end: Some(4096),
        })
        .await
        .unwrap();
    // Switch #3 (alt1 -> alt2) within the same lease window must be rate-limited with Busy.
    let rl_err = s0
        .authorize_chunk_redirect(AuthorizeChunkRedirectReq {
            chunk_id: chunk0,
            old_chain_id: def_chain,
            new_chain_id: alt2,
            observed_truncate_seq: 0,
            min_write_end: Some(4096),
        })
        .await
        .unwrap_err();
    assert!(
        matches!(rl_err, ZulufsError::Busy(ref m) if m.contains("rate-limited")),
        "3rd candidate switch in window must fail Busy rate-limited, got {rl_err:?}"
    );

    // Closing the writer handle causes authorize_chunk_redirect to fail with PermissionDenied.
    client.close(&fh).await.unwrap();
    let closed_err = s0
        .authorize_chunk_redirect(AuthorizeChunkRedirectReq {
            chunk_id: chunk0,
            old_chain_id: def_chain,
            new_chain_id: alt1,
            observed_truncate_seq: 0,
            min_write_end: Some(4096),
        })
        .await
        .unwrap_err();
    assert!(
        matches!(closed_err, ZulufsError::PermissionDenied(_)),
        "authorize_chunk_redirect without active writer handle must fail PermissionDenied, got {closed_err:?}"
    );

    client.shutdown();
    cluster.shutdown().await;
}

/// Cycle 41 regression (`PRRT_kwDOWc4Yj87LTGre`, `PRRT_kwDOWc4Yj87LTQdu`):
/// 1. After unlinking+closing a finite-quota file (revoking its unexpired `WriteCapToken` via
///    per-inode `cap_gen`), `PlacementGetPeerAuthKey` returns the unexpired per-inode floor in
///    `inode_min_cap_gens` so a fresh/replacement storage target rehydrates it on bootstrap.
/// 2. Legacy `NsGetDirMeta` (`0x0320`) returns exact V1 `GetDirMetaV1Resp` wire bytes with zero
///    trailing bytes, while `NsGetDirMetaV2` (`0x0346`) returns full `GetDirMetaResp`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cycle41_fresh_storage_target_rehydrates_inode_revocations_and_v1_dir_meta_compat() {
    use zulufs_common::{
        ChainEpoch, ChunkVersion, ControlAuthRole, GetDirMetaReq, GetDirMetaResp, GetDirMetaV1Resp,
        GetPeerAuthKeyReq, GetPeerAuthKeyResp, ReserveChunksV2Req, RpcOpCode, TargetId,
        WIRE_FLAG_HAS_AUTH_ENVELOPE, WireFrameHeader, derive_target_node_key,
        open_authenticated_response, random_auth_nonce, seal_authenticated_payload_with_nonce,
    };
    use zulufs_transport::TcpTransport;

    let cluster =
        EdquotE2eCluster::start_with_options_and_sweep(5_000, 0, Duration::from_secs(3600)).await;
    let s0 = cluster.meta.namespace_shard(HomeShardId(0)).unwrap();
    let client = ZulufsClient::connect(ZulufsClientConfig::new(cluster.meta_addrs.clone()))
        .await
        .unwrap();

    let qdir = client
        .mkdir(InodeId::ROOT, "c41_rehydrate_q", 0o755)
        .await
        .unwrap()
        .inode_id;
    s0.set_dir_quota(SetDirQuotaReq {
        dir_ino: qdir,
        max_bytes: 64 * 1024 * 1024,
        max_inodes: 32,
    })
    .await
    .unwrap();

    let (fh, attr) = client
        .create(qdir, "revoked.bin", 0o644, None)
        .await
        .unwrap();
    let _ = s0
        .reserve_chunks_v2(ReserveChunksV2Req {
            inode_id: attr.inode_id,
            target_chunk_idx: 0,
            sparse: false,
            min_write_end: Some(4096),
        })
        .await
        .unwrap();
    client.close(&fh).await.unwrap();
    client.unlink(qdir, "revoked.bin").await.unwrap();

    // 1. Fresh/replacement target calling PlacementGetPeerAuthKey receives the unexpired inode floor.
    let tcp = TcpTransport::new();
    let meta_ep = cluster.meta_addrs[0].clone();
    let tid = TargetId(1);
    let ct = cluster.meta.placement().fsm().snapshot_chain_table().0;
    let tinfo = ct.targets.get(&tid).expect("target 1 registered");
    let tk = derive_target_node_key(
        &zulufs_common::default_node_auth_secret(),
        tid,
        tinfo.host_id,
        tinfo.rack_id,
        &tinfo.endpoint,
    );
    let req = GetPeerAuthKeyReq {
        target_id: tid,
        boot_instance_id: tinfo.boot_instance_id,
        mask_nonce: random_auth_nonce(),
    };
    let mut hdr = WireFrameHeader::new(
        RpcOpCode::PlacementGetPeerAuthKey as u16,
        WIRE_FLAG_HAS_AUTH_ENVELOPE,
        41_001,
        ChainEpoch(0),
        ChunkVersion::ZERO,
        0,
        0,
    );
    let nonce = random_auth_nonce();
    let inner = zulufs_common::encode_compact(&req).unwrap();
    let sealed = seal_authenticated_payload_with_nonce(
        ControlAuthRole::TargetNode,
        &tk,
        RpcOpCode::PlacementGetPeerAuthKey as u16,
        hdr.auth_context(),
        zulufs_common::current_wall_ms(),
        nonce,
        &inner,
    );
    hdr.payload_len = sealed.len() as u32;
    let raw_resp = tcp
        .call_rpc_frame(
            &meta_ep,
            hdr,
            bytes::Bytes::from(sealed),
            Duration::from_secs(5),
        )
        .await
        .unwrap();
    let verified = open_authenticated_response(
        &raw_resp,
        &tk,
        RpcOpCode::PlacementGetPeerAuthKey as u16,
        hdr.auth_context(),
        &nonce,
        tid,
    )
    .unwrap();
    let peer_resp: GetPeerAuthKeyResp = zulufs_common::decode_compact(verified).unwrap();
    assert!(
        peer_resp
            .inode_min_cap_gens
            .iter()
            .any(|&(ino, g, exp)| ino == attr.inode_id
                && g >= 1
                && exp > zulufs_common::current_wall_ms()),
        "PlacementGetPeerAuthKey must return unexpired per-inode floor for {:?}, got {:?}",
        attr.inode_id,
        peer_resp.inode_min_cap_gens
    );

    // 2. NsGetDirMeta (0x0320) returns exact V1 GetDirMetaV1Resp wire bytes; NsGetDirMetaV2 (0x0346) returns full GetDirMetaResp.
    let dm_req_bytes = zulufs_common::encode_compact(&GetDirMetaReq { dir_ino: qdir }).unwrap();
    let hdr_v1 = WireFrameHeader::new(
        RpcOpCode::NsGetDirMeta as u16,
        0,
        41_002,
        ChainEpoch(0),
        ChunkVersion::ZERO,
        0,
        dm_req_bytes.len() as u32,
    )
    .with_target_shard(HomeShardId(0));
    let raw_v1 = tcp
        .call_rpc_frame(
            &meta_ep,
            hdr_v1,
            bytes::Bytes::from(dm_req_bytes.clone()),
            Duration::from_secs(5),
        )
        .await
        .unwrap();
    let v1: GetDirMetaV1Resp = zulufs_common::decode_compact(&raw_v1).expect(
        "NsGetDirMeta (0x0320) must decode strictly as GetDirMetaV1Resp with zero trailing bytes",
    );
    assert_eq!(v1.dir_meta.parent_ino, InodeId::ROOT);

    let hdr_v2 = WireFrameHeader::new(
        RpcOpCode::NsGetDirMetaV2 as u16,
        0,
        41_003,
        ChainEpoch(0),
        ChunkVersion::ZERO,
        0,
        dm_req_bytes.len() as u32,
    )
    .with_target_shard(HomeShardId(0));
    let raw_v2 = tcp
        .call_rpc_frame(
            &meta_ep,
            hdr_v2,
            bytes::Bytes::from(dm_req_bytes),
            Duration::from_secs(5),
        )
        .await
        .unwrap();
    let v2: GetDirMetaResp = zulufs_common::decode_compact(&raw_v2)
        .expect("NsGetDirMetaV2 (0x0346) must decode as full GetDirMetaResp");
    assert_eq!(v2.dir_meta.parent_ino, InodeId::ROOT);

    tcp.shutdown();
    client.shutdown();
    cluster.shutdown().await;
}
