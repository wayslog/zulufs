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
                // Tight `750 ms` coordinator session grace so any failed `SessionHeartbeat` under
                // `EDQUOT` would evict the session and drop `flock`s within `< 900 ms`!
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

    // Pause background heartbeats briefly so `over.bin` (128 KiB > 96 KiB in `tight_q`),
    // `fits.bin` (72 KiB <= 96 KiB in `tight_q`), and `good.bin` (80 KiB in `healthy_dir`)
    // are all reported together in a single batch `SessionHeartbeat`!
    let (fh_over, over_attr) = client_a
        .create(tight_q, "over.bin", 0o644, None)
        .await
        .unwrap();
    let (fh_fits, fits_attr) = client_a
        .create(tight_q, "fits.bin", 0o644, None)
        .await
        .unwrap();
    let (fh_good, good_attr) = client_a
        .create(healthy_dir, "good.bin", 0o644, None)
        .await
        .unwrap();

    client_a
        .pwrite(&fh_over, 0, &vec![0xAA; 128 * 1024])
        .await
        .expect("direct storage pwrite > 64 KiB succeeds locally before Meta quota barrier");
    client_a
        .pwrite(&fh_fits, 0, &vec![0xBB; 72 * 1024])
        .await
        .expect("direct storage pwrite for fits.bin");
    client_a
        .pwrite(&fh_good, 0, &vec![0xCC; 80 * 1024])
        .await
        .expect("direct storage pwrite for good.bin");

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
    assert_eq!(
        s0.get_dir_quota(GetDirQuotaReq { dir_ino: tight_q })
            .await
            .unwrap()
            .quota
            .unwrap()
            .used_bytes,
        72 * 1024
    );
    client_a.close(&fh_good).await.unwrap();
    client_a.close(&fh_fits).await.unwrap();

    // Explicit `fsync` on `fh_over` (`128 KiB > 24 KiB remaining`) still returns deterministic `EDQUOT`!
    let fsync_err = client_a
        .fsync(&fh_over)
        .await
        .expect_err("explicit fsync on over-quota handle must fail with EDQUOT");
    assert_eq!(fsync_err.posix_error_kind(), PosixErrorKind::Edquot);

    // -------------------------------------------------------------------------
    // 2. `OpenRead`, `Truncate`, `Setattr(size)`, and `OpenWrite(!trunc)` across
    //    sessions when an `ExclusiveBuffered` (`<= 64 KiB`) writer exceeds remaining quota.
    // -------------------------------------------------------------------------
    // Remaining headroom in `tight_q` is `96 KiB - 72 KiB = 24 KiB`; buffer `32 KiB` (`<= 64 KiB`).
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
    client_a
        .pwrite(&fh_orphan, 0, &vec![0xDD; 128 * 1024])
        .await
        .unwrap();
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
    client_a.pwrite(&fh_xseal, 0, &xseal_payload).await.unwrap();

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
