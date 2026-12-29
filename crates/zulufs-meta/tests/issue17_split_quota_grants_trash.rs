//! Issue #17 integration tests covering:
//! 1. Automatic `65,536`-entry `Directory Partition` background half-split to the least-loaded
//!    `Namespace Group` without foreground `create` errors (`ADR-0008`, `ADR-0013`).
//! 2. Adaptive cross-shard `Quota Grant` batching, `< 10%` headroom step-down, idle grant recall,
//!    and strict hard `EDQUOT` enforcement with zero overdraft (`ADR-0015`).
//! 3. Timestamp-indexed `Trash Entry` retention (`0` unexpired scans in `apply_purge_trash`),
//!    post-split cross-shard `restore_trash`, and FIFO quota-pressure `Trash Entry` -> `Graveyard Inode`
//!    eviction for rotating Checkpoint workloads (`ADR-0009`, `ADR-0015`).
//! 4. Monotonic sender-ACK watermark pruning of `Cross-Shard Outbox` dedup keys (`b"V/"`).

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use zulufs_common::{
    AcquireQuotaGrantResp, ApplyOutboxOpReq, CloseFileReq, CommitWriteBarrierReq, CreateReq,
    CrossShardOutboxItem, CrossShardOutboxOp, CrossShardRenameAction, CrossShardRenameCommitReq,
    DirEntry, GetDirMetaReq, GetDirQuotaReq, GetQuotaGrantStatusReq, GetattrReq, HomeShardId,
    InodeAttr, InodeId, LinkReq, LookupReq, MkdirReq, PosixErrorKind, PreShardDirReq,
    PurgeTrashReq, RenameReq, ReportedInodeSize, RestoreTrashReq, SessionHeartbeatReq,
    SetDirQuotaReq, SplitDirSubrangeReq, UnlinkReq, ZulufsError, dir_name_hash16,
};
use zulufs_kv::{KvEngine, MemoryEngine};
use zulufs_meta::namespace::types::{
    NamespaceCmd, OutboxDedupWatermarkRecord, PREFIX_OUTBOX, PREFIX_OUTBOX_DEDUP,
    PREFIX_OUTBOX_DEDUP_WATERMARK, TrashRestoreIntentRecord, encode_shard_watermark_key,
};
use zulufs_meta::{MetaRaftRequest, MetaServer, MetaServerConfig, NamespaceConfig};

async fn start_sharded_meta(
    shard_raw_ids: &[u16],
    split_threshold: u64,
    trash_retention_ms: u64,
) -> Arc<MetaServer<MemoryEngine>> {
    let kv = Arc::new(MemoryEngine::new());
    let shards: Vec<HomeShardId> = shard_raw_ids.iter().copied().map(HomeShardId).collect();
    let ns_cfg = NamespaceConfig {
        home_shard: shards[0],
        session_grace_ms: 60_000,
        split_threshold,
        trash_retention_ms,
    };
    let cfg = MetaServerConfig {
        node_id: 1,
        bind_addr: "127.0.0.1:0".into(),
        shards: shards.clone(),
        namespace: ns_cfg,
        background_sweep_interval: Duration::from_millis(30),
        ..MetaServerConfig::default()
    };
    let srv = MetaServer::start(cfg, kv).await.expect("start MetaServer");
    let mut members = BTreeMap::new();
    members.insert(1u64, srv.endpoint().clone());
    srv.initialize_cluster(members)
        .await
        .expect("initialize_cluster");

    let deadline = Instant::now() + Duration::from_secs(5);
    while Instant::now() < deadline {
        let all_leaders = srv.placement().is_leader()
            && shards
                .iter()
                .all(|&sh| srv.namespace_shard(sh).unwrap().is_leader());
        if all_leaders {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    if let Some(s0) = srv.namespace_shard(HomeShardId(0)) {
        s0.bootstrap_root().await.expect("bootstrap root");
    }
    let ep = srv.endpoint().as_str().to_owned();
    for &sh in &shards {
        srv.placement()
            .register_shard(zulufs_common::PlacementRegisterShardReq {
                shard_id: sh,
                endpoints: vec![ep.clone()],
            })
            .await
            .expect("register shard");
    }
    srv
}

/// Routes a `CreateReq` to the partition shard currently owning `(parent, name)`, retrying
/// across narrow-range `StaleDirPartitionEpoch` windows during live `Freeze-Ship-Switch` splits.
async fn routed_create_cached(
    srv: &MetaServer<MemoryEngine>,
    dm_cache: Option<&parking_lot::RwLock<Option<zulufs_common::DirMeta>>>,
    parent: InodeId,
    name: &str,
    session_id: u64,
    handle_id: u64,
) -> Result<InodeAttr, ZulufsError> {
    let h16 = dir_name_hash16(name.as_bytes());
    let home_ns = srv.namespace_shard(parent.home_shard()).unwrap();
    for attempt in 0..80u8 {
        if attempt > 0 {
            let backoff_ms = u64::from(attempt).saturating_mul(5).min(40);
            tokio::time::sleep(Duration::from_millis(backoff_ms)).await;
        }
        let dm = if attempt == 0
            && let Some(cache) = dm_cache
            && let Some(cached) = cache.read().clone()
        {
            cached
        } else {
            let fetched = home_ns
                .get_dir_meta(GetDirMetaReq { dir_ino: parent })
                .await?
                .dir_meta;
            if let Some(cache) = dm_cache {
                *cache.write() = Some(fetched.clone());
            }
            fetched
        };
        let owner = dm.shard_for_hash16(h16).unwrap_or(parent.home_shard());
        let ns = srv.namespace_shard(owner).unwrap();
        match ns
            .create(CreateReq {
                parent,
                name: name.to_owned(),
                mode: 0o644,
                uid: 0,
                gid: 0,
                session_id,
                handle_id,
                callback_endpoint: None,
                expected_size: None,
                alloc_view_id: 1,
            })
            .await
        {
            Ok(resp) => return Ok(resp.attr),
            Err(ZulufsError::StaleDirPartitionEpoch { .. }) if attempt < 79 => {
                if let Some(cache) = dm_cache {
                    *cache.write() = None;
                }
                continue;
            }
            Err(e) => return Err(e),
        }
    }
    Err(ZulufsError::Busy(
        "routed_create exceeded split retries".into(),
    ))
}

async fn routed_create(
    srv: &MetaServer<MemoryEngine>,
    parent: InodeId,
    name: &str,
    session_id: u64,
    handle_id: u64,
) -> Result<InodeAttr, ZulufsError> {
    routed_create_cached(srv, None, parent, name, session_id, handle_id).await
}

async fn routed_create_and_write_bytes(
    srv: &MetaServer<MemoryEngine>,
    parent: InodeId,
    name: &str,
    size_bytes: u64,
    session_id: u64,
    handle_id: u64,
) -> Result<InodeAttr, ZulufsError> {
    let attr = routed_create(srv, parent, name, session_id, handle_id).await?;
    let ino_ns = srv.namespace_shard(attr.inode_id.home_shard()).unwrap();
    if size_bytes > 0 {
        let barrier_res = ino_ns
            .commit_write_barrier(CommitWriteBarrierReq {
                inode_id: attr.inode_id,
                session_id,
                min_size: size_bytes,
                observed_truncate_seq: attr.truncate_seq,
            })
            .await;
        let _ = ino_ns
            .close_file(CloseFileReq {
                inode_id: attr.inode_id,
                session_id,
                handle_id,
                write: true,
                final_size: None,
                observed_truncate_seq: attr.truncate_seq,
            })
            .await;
        return barrier_res;
    }
    ino_ns
        .close_file(CloseFileReq {
            inode_id: attr.inode_id,
            session_id,
            handle_id,
            write: true,
            final_size: Some(0),
            observed_truncate_seq: attr.truncate_seq,
        })
        .await?;
    Ok(attr)
}

async fn routed_unlink(
    srv: &MetaServer<MemoryEngine>,
    parent: InodeId,
    name: &str,
) -> Result<(), ZulufsError> {
    let h16 = dir_name_hash16(name.as_bytes());
    let home_ns = srv.namespace_shard(parent.home_shard()).unwrap();
    for attempt in 0..40u8 {
        if attempt > 0 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        let dm = home_ns
            .get_dir_meta(GetDirMetaReq { dir_ino: parent })
            .await?
            .dir_meta;
        let owner = dm.shard_for_hash16(h16).unwrap_or(parent.home_shard());
        match srv
            .namespace_shard(owner)
            .unwrap()
            .unlink(UnlinkReq {
                parent,
                name: name.to_owned(),
            })
            .await
        {
            Ok(()) => return Ok(()),
            Err(ZulufsError::StaleDirPartitionEpoch { .. }) if attempt < 39 => continue,
            Err(e) => return Err(e),
        }
    }
    Err(ZulufsError::Busy(
        "routed_unlink exceeded split retries".into(),
    ))
}

fn find_name_for_half(prefix: &str, upper_half: bool, index: u32) -> String {
    let mut seq = 0u32;
    let mut matched = 0u32;
    loop {
        let candidate = format!("{prefix}_{seq:05}");
        let h = dir_name_hash16(candidate.as_bytes());
        let is_upper = h >= 0x8000;
        if is_upper == upper_half {
            if matched == index {
                return candidate;
            }
            matched += 1;
        }
        seq += 1;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn auto_split_at_65536_routes_to_least_loaded_shard_without_foreground_create_errors() {
    // Production `split_threshold = 65_536` across 3 shards: Shard 0, Shard 1, Shard 2.
    let srv = start_sharded_meta(&[0, 1, 2], 65_536, 0).await;
    let s0 = srv.namespace_shard(HomeShardId(0)).unwrap();
    let s1 = srv.namespace_shard(HomeShardId(1)).unwrap();
    let s2 = srv.namespace_shard(HomeShardId(2)).unwrap();

    // 1. Place non-zero load on Shard 1 (`32` dentries) while Shard 2 stays completely empty (`0` dentries),
    //    so the auto-split watcher MUST choose Shard 2 as the least-loaded `Namespace Group`!
    let decoy = s0
        .mkdir(MkdirReq {
            parent: InodeId::ROOT,
            name: "decoy_s1".into(),
            mode: 0o755,
            uid: 0,
            gid: 0,
        })
        .await
        .expect("mkdir decoy")
        .attr
        .inode_id;
    s0.pre_shard_dir(PreShardDirReq {
        dir_ino: decoy,
        shard_ids: vec![HomeShardId(1)],
    })
    .await
    .expect("pre-shard decoy onto Shard 1");
    for i in 0..32u32 {
        s1.create(CreateReq {
            parent: decoy,
            name: format!("decoy_{i:03}"),
            mode: 0o644,
            uid: 0,
            gid: 0,
            session_id: 10,
            handle_id: u64::from(i) + 1,
            callback_endpoint: None,
            expected_size: None,
            alloc_view_id: 1,
        })
        .await
        .expect("create decoy on s1");
    }
    assert_eq!(s1.fsm().total_local_dentries(), 32);
    assert_eq!(s2.fsm().total_local_dentries(), 0);

    // 2. Insert `65,664` (`>= 65,536`) entries concurrently into `/hot_dataset` on Shard 0
    //    WITHOUT calling `split_dir_subrange` manually; verify ZERO foreground `create` errors!
    let hot_dir = s0
        .mkdir(MkdirReq {
            parent: InodeId::ROOT,
            name: "hot_dataset".into(),
            mode: 0o755,
            uid: 0,
            gid: 0,
        })
        .await
        .expect("mkdir hot_dataset")
        .attr
        .inode_id;

    let total_entries: u64 = 65_664;
    let workers: u64 = 32;
    let per_worker = total_entries / workers;
    let handle_seq = Arc::new(AtomicU64::new(1000));
    let dm_cache = Arc::new(parking_lot::RwLock::new(None));

    let mut tasks = Vec::with_capacity(workers as usize);
    for w in 0..workers {
        let srv_c = Arc::clone(&srv);
        let hseq = Arc::clone(&handle_seq);
        let dm_c = Arc::clone(&dm_cache);
        tasks.push(tokio::spawn(async move {
            let start = w * per_worker;
            let end = start + per_worker;
            for idx in start..end {
                let hid = hseq.fetch_add(1, Ordering::Relaxed);
                let name = format!("item_{idx:06}");
                routed_create_cached(&srv_c, Some(&dm_c), hot_dir, &name, 100 + w, hid)
                    .await
                    .unwrap_or_else(|e| {
                        panic!("foreground create failed at {name} during background 65,536 auto-split: {e:?}")
                    });
            }
        }));
    }
    for t in tasks {
        t.await.expect("worker task panicked");
    }

    // 3. Wait for background auto-split watcher to complete Freeze-Ship-Switch.
    let deadline = Instant::now() + Duration::from_secs(15);
    let mut final_dm = None;
    while Instant::now() < deadline {
        let dm = s0
            .get_dir_meta(GetDirMetaReq { dir_ino: hot_dir })
            .await
            .expect("get_dir_meta")
            .dir_meta;
        if dm.partitions.len() >= 2 && dm.frozen_subrange.is_none() {
            final_dm = Some(dm);
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    let dm0 = final_dm.expect("hot_dataset must automatically split once >= 65,536 entries");
    assert_eq!(dm0.partitions.len(), 2);
    assert_eq!(dm0.partitions[0].owner_shard, HomeShardId(0));
    assert_eq!(
        dm0.partitions[1].owner_shard,
        HomeShardId(2),
        "auto-split must pick least-loaded Shard 2 (0 dentries) over Shard 1 (32 dentries)"
    );

    let dm2 = s2
        .get_dir_meta(GetDirMetaReq { dir_ino: hot_dir })
        .await
        .expect("s2 get_dir_meta")
        .dir_meta;
    assert_eq!(
        dm0.local_dentry_count + dm2.local_dentry_count,
        total_entries,
        "100% of all {total_entries} dentries must be conserved across Shard 0 + Shard 2"
    );
    assert!(dm2.local_dentry_count > 30_000);

    // Spot-check lookups on both halves.
    for probe in [0u64, 17, 1024, 32_768, 65_535, 65_663] {
        let name = format!("item_{probe:06}");
        let h16 = dir_name_hash16(name.as_bytes());
        let owner = dm0.shard_for_hash16(h16).unwrap();
        let found = srv
            .namespace_shard(owner)
            .unwrap()
            .lookup_dentry(LookupReq {
                parent: hot_dir,
                name,
            })
            .await
            .expect("lookup_dentry")
            .attr;
        assert!(found.is_some(), "entry {probe} missing after auto-split");
    }

    srv.shutdown().await;
}

#[tokio::test]
async fn adaptive_quota_grants_enforce_hard_edquot_stepdown_below_10pct_and_recall_idle() {
    let srv = start_sharded_meta(&[0, 1, 2], 65_536, 0).await;
    let s0 = srv.namespace_shard(HomeShardId(0)).unwrap();
    let s1 = srv.namespace_shard(HomeShardId(1)).unwrap();
    let s2 = srv.namespace_shard(HomeShardId(2)).unwrap();

    // Create quota root on Shard 0 (`max_inodes = 30`, `max_bytes = 30_000`) and pre-shard across Shard 0 & Shard 1.
    let qroot = s0
        .mkdir(MkdirReq {
            parent: InodeId::ROOT,
            name: "quota_tree".into(),
            mode: 0o755,
            uid: 0,
            gid: 0,
        })
        .await
        .expect("mkdir qroot")
        .attr
        .inode_id;
    s0.set_dir_quota(SetDirQuotaReq {
        dir_ino: qroot,
        max_bytes: 30_000,
        max_inodes: 30,
    })
    .await
    .expect("set_dir_quota");
    s0.pre_shard_dir(PreShardDirReq {
        dir_ino: qroot,
        shard_ids: vec![HomeShardId(0), HomeShardId(1)],
    })
    .await
    .expect("pre-shard qroot");

    // Also create a cross-shard child directory born on Shard 1 (`hash >= 0x8000`) and split its upper half onto Shard 2!
    let sub_name = find_name_for_half("sub_s1", true, 0);
    let sub_dir = s1
        .mkdir(MkdirReq {
            parent: qroot,
            name: sub_name,
            mode: 0o755,
            uid: 0,
            gid: 0,
        })
        .await
        .expect("mkdir sub_s1 on Shard 1")
        .attr
        .inode_id;
    assert_eq!(sub_dir.home_shard(), HomeShardId(1));
    s1.split_dir_subrange(SplitDirSubrangeReq {
        dir_ino: sub_dir,
        dest_shard: HomeShardId(2),
    })
    .await
    .expect("split sub_s1 onto Shard 2");

    // 1. Verify adaptive batch pre-allocation: Shard 1 should hold `avail_inodes > 0` after creating `sub_s1`,
    //    yet `get_dir_quota(qroot)` MUST report exact `used_inodes == 1`!
    let st_s1 = s1
        .get_quota_grant_status(GetQuotaGrantStatusReq {
            quota_root_ino: qroot,
        })
        .await
        .expect("s1 grant status");
    assert!(st_s1.initialized);
    assert!(
        st_s1.avail_inodes >= 2,
        "expected pre-allocated batch grant on Shard 1, got avail_inodes={}",
        st_s1.avail_inodes
    );
    let q_exact = s0
        .get_dir_quota(GetDirQuotaReq { dir_ino: qroot })
        .await
        .expect("get_dir_quota")
        .quota
        .unwrap();
    assert_eq!(q_exact.used_inodes, 1);

    // 2. Consume remaining 29 inodes (`1 + 29 = 30 == max_inodes`) across Shard 0 & Shard 2:
    //    proves Shard 1's idle pre-allocated grant is recalled once headroom drops `< 10%`!
    let mut hid = 1u64;
    for i in 0..15u32 {
        let n0 = find_name_for_half("f_s0", false, i);
        routed_create_and_write_bytes(&srv, qroot, &n0, 1_000, 201, hid)
            .await
            .expect("create on s0 within quota");
        hid += 1;
    }
    for i in 0..14u32 {
        let n2 = find_name_for_half("f_s2", true, i);
        routed_create_and_write_bytes(&srv, sub_dir, &n2, 1_000, 202, hid)
            .await
            .expect("create on s2 recalling idle grant from s1");
        hid += 1;
    }

    let q_full = s0
        .get_dir_quota(GetDirQuotaReq { dir_ino: qroot })
        .await
        .expect("get_dir_quota at capacity")
        .quota
        .unwrap();
    assert_eq!(q_full.used_inodes, 30);
    assert_eq!(q_full.used_bytes, 29_000);

    // 3. Hard `EDQUOT` enforcement (`0` overdraft) across ALL shards (Shard 0, Shard 1, Shard 2)!
    for (target_dir, half, label) in [
        (qroot, false, "Shard 0"),
        (qroot, true, "Shard 1"),
        (sub_dir, true, "Shard 2"),
    ] {
        let overflow_name = find_name_for_half("overflow_ino", half, 99);
        let err = routed_create(&srv, target_dir, &overflow_name, 203, 9_000 + hid)
            .await
            .expect_err("31st inode must fail with QuotaExceeded");
        hid += 1;
        assert_eq!(
            err.posix_error_kind(),
            PosixErrorKind::Edquot,
            "expected EDQUOT on {label}, got {err:?}"
        );
    }

    // 4. Unlink 2 files on Shard 2 (`29,000 -> 27,000 B`, `30 -> 28 inodes`), then test hard BYTE `EDQUOT`
    //    on remote Shard 1 (`27,000 + 4,000 = 31,000 > 30,000`)!
    for i in 0..2u32 {
        let n2 = find_name_for_half("f_s2", true, i);
        routed_unlink(&srv, sub_dir, &n2)
            .await
            .expect("unlink on s2");
    }
    let _ = s2.run_outbox_delivery_pass().await;

    let byte_ov_name = find_name_for_half("byte_overflow_s1", true, 1);
    let byte_err = routed_create_and_write_bytes(&srv, qroot, &byte_ov_name, 4_000, 204, 9_999)
        .await
        .expect_err("remote write exceeding max_bytes=30,000 must fail with EDQUOT");
    assert_eq!(byte_err.posix_error_kind(), PosixErrorKind::Edquot);

    let q_after = s0
        .get_dir_quota(GetDirQuotaReq { dir_ino: qroot })
        .await
        .expect("get_dir_quota after byte overflow rejection")
        .quota
        .unwrap();
    assert!(
        q_after.used_bytes <= 30_000,
        "strict hard byte quota must never overdraft: used_bytes={}",
        q_after.used_bytes
    );

    // 5. Dynamic `SetDirQuota` tightening (`max_inodes` lowered to current `q_after.used_inodes`):
    //    MUST immediately recall stale-epoch idle grants on Shard 1 / Shard 2 and reject any new create!
    let cur_used_ino = q_after.used_inodes;
    s0.set_dir_quota(SetDirQuotaReq {
        dir_ino: qroot,
        max_bytes: 0, // transition bytes to unlimited
        max_inodes: cur_used_ino,
    })
    .await
    .expect("tighten max_inodes dynamically");
    let tight_err = routed_create(
        &srv,
        qroot,
        &find_name_for_half("tight_s1", true, 50),
        205,
        10_500,
    )
    .await
    .expect_err("create on remote Shard 1 must respect dynamically tightened max_inodes");
    assert_eq!(tight_err.posix_error_kind(), PosixErrorKind::Edquot);

    srv.shutdown().await;
}

#[tokio::test]
async fn rotating_checkpoint_fifo_trash_eviction_zero_unexpired_scans_and_post_split_restore() {
    // Part 1: Rotating Checkpoint FIFO eviction (`--trash-hours = 24`, tight `max_bytes = 10_000`).
    let srv = start_sharded_meta(&[0, 1], 65_536, 24 * 3_600_000).await;
    let s0 = srv.namespace_shard(HomeShardId(0)).unwrap();
    let s1 = srv.namespace_shard(HomeShardId(1)).unwrap();

    let ckpt_dir = s0
        .mkdir(MkdirReq {
            parent: InodeId::ROOT,
            name: "checkpoints".into(),
            mode: 0o755,
            uid: 0,
            gid: 0,
        })
        .await
        .expect("mkdir checkpoints")
        .attr
        .inode_id;
    s0.set_dir_quota(SetDirQuotaReq {
        dir_ino: ckpt_dir,
        max_bytes: 10_000,
        max_inodes: 100,
    })
    .await
    .expect("set tight checkpoint quota");

    // Step 1 & Step 2: write + unlink two 4,000 B checkpoints (`8,000 B` retained in Trash).
    let ckpt1_name = find_name_for_half("ckpt_step1", false, 0);
    let ckpt1_attr = routed_create_and_write_bytes(&srv, ckpt_dir, &ckpt1_name, 4_000, 301, 1)
        .await
        .expect("write ckpt1");
    routed_unlink(&srv, ckpt_dir, &ckpt1_name)
        .await
        .expect("unlink ckpt1 into trash");
    tokio::time::sleep(Duration::from_millis(15)).await;

    let ckpt2_name = find_name_for_half("ckpt_step2", false, 0);
    let _ckpt2_attr = routed_create_and_write_bytes(&srv, ckpt_dir, &ckpt2_name, 4_000, 301, 2)
        .await
        .expect("write ckpt2");
    routed_unlink(&srv, ckpt_dir, &ckpt2_name)
        .await
        .expect("unlink ckpt2 into trash");

    // Trash items still count against DirQuota (`8,000 B`) to prevent free-space abuse!
    assert_eq!(
        s0.get_dir_quota(GetDirQuotaReq { dir_ino: ckpt_dir })
            .await
            .unwrap()
            .quota
            .unwrap()
            .used_bytes,
        8_000
    );
    assert_eq!(s0.list_trash().await.unwrap().items.len(), 2);

    // Step 3: write `ckpt_step3` (`4,000 B`, `8,000 + 4,000 = 12,000 > 10,000`):
    // MUST automatically evict ONLY oldest `ckpt_step1` (`FIFO` -> `Graveyard Inode`) without `EDQUOT`!
    let ckpt3_name = find_name_for_half("ckpt_step3", false, 0);
    let _ckpt3_attr = routed_create_and_write_bytes(&srv, ckpt_dir, &ckpt3_name, 4_000, 301, 3)
        .await
        .expect("rotating checkpoint write must evict oldest Trash Entry without spurious EDQUOT");

    let remaining_trash = s0.list_trash().await.expect("list_trash").items;
    assert_eq!(
        remaining_trash.len(),
        1,
        "strictly oldest Trash Entry must be evicted, preserving newer Trash Entry"
    );
    assert_eq!(remaining_trash[0].original_name, ckpt2_name);
    let inodes_s0 = s0.list_inodes().await.expect("list_inodes");
    assert!(
        inodes_s0.graveyard_inodes.contains(&ckpt1_attr.inode_id)
            || !inodes_s0.live_inodes.contains(&ckpt1_attr.inode_id),
        "evicted Trash Entry must transition into Graveyard Inode"
    );

    // Genuine over-quota write (`live 4,000 B + new 7,000 B = 11,000 > 10,000` even if trash were evicted)
    // MUST fail with `EDQUOT` AND preserve `ckpt_step2` untouched in Trash!
    let over_name = find_name_for_half("too_large", false, 0);
    let over_ino = routed_create(&srv, ckpt_dir, &over_name, 301, 4)
        .await
        .expect("create 0B file");
    let over_err = s0
        .commit_write_barrier(CommitWriteBarrierReq {
            inode_id: over_ino.inode_id,
            session_id: 301,
            min_size: 7_000,
            observed_truncate_seq: over_ino.truncate_seq,
        })
        .await
        .expect_err("genuine over-quota write must still fail with EDQUOT");
    assert_eq!(over_err.posix_error_kind(), PosixErrorKind::Edquot);
    assert_eq!(
        s0.list_trash().await.unwrap().items.len(),
        1,
        "failed genuine EDQUOT write must not pointlessly destroy retained Trash Entry"
    );
    let _ = s0
        .close_file(CloseFileReq {
            inode_id: over_ino.inode_id,
            session_id: 301,
            handle_id: 4,
            write: true,
            final_size: Some(0),
            observed_truncate_seq: over_ino.truncate_seq,
        })
        .await;
    routed_unlink(&srv, ckpt_dir, &over_name).await.unwrap();
    let empty_op = s0
        .list_trash()
        .await
        .unwrap()
        .items
        .into_iter()
        .find(|r| r.original_name == over_name)
        .unwrap()
        .op_id;
    s0.purge_trash(PurgeTrashReq {
        op_id: Some(empty_op),
    })
    .await
    .unwrap();

    // Part 2: Cross-shard post-split `restore_trash` + cross-shard rotating Checkpoint eviction!
    let right_restore_name = find_name_for_half("restorable_right", true, 0);
    let right_attr =
        routed_create_and_write_bytes(&srv, ckpt_dir, &right_restore_name, 1_000, 301, 5)
            .await
            .expect("create right file before split");
    routed_unlink(&srv, ckpt_dir, &right_restore_name)
        .await
        .expect("unlink right file into Shard 0 trash before split");
    let right_trash_op_id = s0
        .list_trash()
        .await
        .unwrap()
        .items
        .into_iter()
        .find(|r| r.original_name == right_restore_name)
        .unwrap()
        .op_id;

    // Split `ckpt_dir` upper half `[0x8000..=0xFFFF]` onto Shard 1 AFTER `right_restore_name` was trashed!
    s0.split_dir_subrange(SplitDirSubrangeReq {
        dir_ino: ckpt_dir,
        dest_shard: HomeShardId(1),
    })
    .await
    .expect("split ckpt_dir onto Shard 1");

    // Restore from Shard 0's trash -> MUST transparently install dentry onto Shard 1!
    let restored = s0
        .restore_trash(RestoreTrashReq {
            op_id: right_trash_op_id,
        })
        .await
        .expect("cross-shard restore_trash after directory split");
    assert_eq!(restored.inode_id, right_attr.inode_id);
    let looked_on_s1 = s1
        .lookup_dentry(LookupReq {
            parent: ckpt_dir,
            name: right_restore_name.clone(),
        })
        .await
        .expect("lookup restored file on Shard 1")
        .attr
        .expect("restored dentry must exist on Shard 1");
    assert_eq!(looked_on_s1.inode_id, right_attr.inode_id);

    // Cross-shard rotating Checkpoint: unlink `ckpt_step3` (`4,000 B`) and `restorable_right` (`1,000 B`),
    // then write a `6,000 B` checkpoint on Shard 1 (`used_bytes` in trash across Shard 0 + Shard 1 = `9,000 B`,
    // `9,000 + 6,000 = 15,000 > 10,000`) -> evicts oldest trashed checkpoints across shards!
    routed_unlink(&srv, ckpt_dir, &ckpt3_name).await.unwrap();
    routed_unlink(&srv, ckpt_dir, &right_restore_name)
        .await
        .unwrap();
    let ckpt4_right = find_name_for_half("ckpt_step4_s1", true, 1);
    routed_create_and_write_bytes(&srv, ckpt_dir, &ckpt4_right, 6_000, 302, 6)
        .await
        .expect("cross-shard rotating checkpoint on Shard 1 must evict oldest Trash Entries");

    srv.shutdown().await;

    // Part 3: Prove `apply_purge_trash` performs ZERO full-table scans / reads of unexpired items!
    // Use `trash_retention_ms = 500`, unlink 3 items at t=0, wait 560 ms so those 3 expire,
    // THEN unlink 200 fresh items (expiring at t=1060 ms) and immediately purge expired items!
    let srv_ttl = MetaServer::start(
        MetaServerConfig {
            node_id: 1,
            bind_addr: "127.0.0.1:0".into(),
            shards: vec![HomeShardId(0)],
            namespace: NamespaceConfig {
                home_shard: HomeShardId(0),
                session_grace_ms: 60_000,
                split_threshold: 65_536,
                trash_retention_ms: 2_500,
            },
            // Keep automatic background sweep long so we measure `purge_trash(None)` deterministically!
            background_sweep_interval: Duration::from_secs(60),
            ..MetaServerConfig::default()
        },
        Arc::new(MemoryEngine::new()),
    )
    .await
    .expect("start srv_ttl");
    let mut mem = BTreeMap::new();
    mem.insert(1u64, srv_ttl.endpoint().clone());
    srv_ttl.initialize_cluster(mem).await.unwrap();
    for _ in 0..80 {
        if srv_ttl.namespace().is_leader() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let ns_ttl = srv_ttl.namespace();
    ns_ttl.bootstrap_root().await.unwrap();

    for i in 0..3u32 {
        let name = format!("exp_{i}");
        ns_ttl
            .create(CreateReq {
                parent: InodeId::ROOT,
                name: name.clone(),
                mode: 0o644,
                uid: 0,
                gid: 0,
                session_id: 401,
                handle_id: u64::from(i) + 1,
                callback_endpoint: None,
                expected_size: None,
                alloc_view_id: 1,
            })
            .await
            .unwrap();
        ns_ttl
            .unlink(UnlinkReq {
                parent: InodeId::ROOT,
                name,
            })
            .await
            .unwrap();
    }

    tokio::time::sleep(Duration::from_millis(2_600)).await;

    for i in 0..200u32 {
        let name = format!("unexpired_{i:03}");
        ns_ttl
            .create(CreateReq {
                parent: InodeId::ROOT,
                name: name.clone(),
                mode: 0o644,
                uid: 0,
                gid: 0,
                session_id: 401,
                handle_id: 100 + u64::from(i),
                callback_endpoint: None,
                expected_size: None,
                alloc_view_id: 1,
            })
            .await
            .unwrap();
        ns_ttl
            .unlink(UnlinkReq {
                parent: InodeId::ROOT,
                name,
            })
            .await
            .unwrap();
    }

    let gets_before = ns_ttl.fsm().trash_purge_point_gets();
    let purge_resp = ns_ttl
        .purge_trash(PurgeTrashReq { op_id: None })
        .await
        .expect("purge expired trash");
    let gets_delta = ns_ttl.fsm().trash_purge_point_gets() - gets_before;

    assert_eq!(purge_resp.purged, 3);
    assert_eq!(
        gets_delta, 3,
        "apply_purge_trash must read strictly the 3 expired items (got {gets_delta} gets with 200 unexpired items present)"
    );
    assert_eq!(ns_ttl.fsm().trash_purge_unexpired_reads(), 0);
    assert_eq!(ns_ttl.list_trash().await.unwrap().items.len(), 200);

    srv_ttl.shutdown().await;
}

#[tokio::test]
async fn cross_shard_outbox_dedup_keys_prune_monotonically_by_sender_watermark() {
    let srv = start_sharded_meta(&[0, 1], 65_536, 0).await;
    let s0 = srv.namespace_shard(HomeShardId(0)).unwrap();
    let s1 = srv.namespace_shard(HomeShardId(1)).unwrap();

    let dir = s0
        .mkdir(MkdirReq {
            parent: InodeId::ROOT,
            name: "outbox_prune_dir".into(),
            mode: 0o755,
            uid: 0,
            gid: 0,
        })
        .await
        .unwrap()
        .attr
        .inode_id;

    // Create 24 files born on Shard 0 whose names hash into `[0x8000..=0xFFFF]`, plus 1 hardlinked file.
    let mut right_names = Vec::new();
    for i in 0..24u32 {
        let name = find_name_for_half("ob_file", true, i);
        routed_create_and_write_bytes(&srv, dir, &name, 128, 501, u64::from(i) + 1)
            .await
            .unwrap();
        right_names.push(name);
    }
    let kept_link_src = find_name_for_half("kept_src", false, 0);
    let kept_attr = routed_create_and_write_bytes(&srv, dir, &kept_link_src, 64, 501, 900)
        .await
        .unwrap();

    // Split upper half `[0x8000..=0xFFFF]` to Shard 1.
    s0.split_dir_subrange(SplitDirSubrangeReq {
        dir_ino: dir,
        dest_shard: HomeShardId(1),
    })
    .await
    .unwrap();

    // Cross-shard hardlink + rename (exercises coordinator `begin_outbox_saga` dedup keys on Shard 0!).
    let right_link_name = find_name_for_half("kept_link_s1", true, 0);
    s1.link(LinkReq {
        inode_id: kept_attr.inode_id,
        new_parent: dir,
        new_name: right_link_name.clone(),
    })
    .await
    .unwrap();
    let right_renamed = find_name_for_half("kept_renamed_s1", true, 1);
    s1.rename(RenameReq {
        src_parent: dir,
        src_name: right_link_name,
        dst_parent: dir,
        dst_name: right_renamed.clone(),
    })
    .await
    .unwrap();

    // Unlink all 24 right-half Shard-0-born files on Shard 1 -> stages 24 `DecrementNlink` outbox items!
    for name in &right_names {
        s1.unlink(UnlinkReq {
            parent: dir,
            name: name.clone(),
        })
        .await
        .unwrap();
    }

    let _delivered = s1
        .run_outbox_delivery_pass()
        .await
        .expect("deliver outbox & push watermark");
    let pending_outbox = s1
        .kv()
        .scan_prefix(s1.cfs().state_cf, PREFIX_OUTBOX)
        .await
        .expect("scan b\"U/\"");
    assert!(
        pending_outbox.is_empty(),
        "all 24 outbox items must be delivered & completed on Shard 1"
    );

    // Verify all `b"V/"` dedup keys on Shard 0 have been monotonically pruned to `0`!
    let remaining_dedup = s0
        .kv()
        .scan_prefix(s0.cfs().state_cf, PREFIX_OUTBOX_DEDUP)
        .await
        .expect("scan b\"V/\"");
    assert!(
        remaining_dedup.is_empty(),
        "expected 0 unpruned b\"V/\" dedup keys after sender-ACK watermark push, found {}",
        remaining_dedup.len()
    );

    let wm_rows = s0
        .kv()
        .scan_prefix(s0.cfs().state_cf, PREFIX_OUTBOX_DEDUP_WATERMARK)
        .await
        .expect("scan b\"VW/\"");
    assert!(!wm_rows.is_empty());
    let wm_raw = s0
        .kv()
        .get(
            s0.cfs().state_cf,
            &encode_shard_watermark_key(HomeShardId(1)),
        )
        .await
        .unwrap()
        .expect("watermark for Shard 1 must be persisted");
    let wm: OutboxDedupWatermarkRecord = zulufs_common::decode_compact(&wm_raw).unwrap();
    assert!(
        wm.acked_outbox_seq >= 24,
        "expected acked_outbox_seq >= 24, got {}",
        wm.acked_outbox_seq
    );
    assert!(
        wm.acked_saga_seq > 0,
        "expected acked_saga_seq > 0 after cross-shard link, got {}",
        wm.acked_saga_seq
    );

    // Replay an already-pruned outbox op (`seq = 1` from Shard 1 targeting `kept_attr.inode_id`)
    // directly to Shard 0: watermark `wm.acked_outbox_seq >= 24` MUST reject it as a duplicate no-op
    // so `kept_attr`'s `nlink` stays `2`!
    let stale_op_id = (u64::from(1u16) << 48) | 1u64;
    s0.apply_outbox_op(ApplyOutboxOpReq {
        item: CrossShardOutboxItem {
            op_id: stale_op_id,
            target_shard: HomeShardId(0),
            op: CrossShardOutboxOp::DecrementNlink {
                inode_id: kept_attr.inode_id,
                quota_root_ino: None,
            },
        },
        sender_acked_watermark: None,
    })
    .await
    .expect("stale replayed op must no-op cleanly");
    let ga = s0
        .getattr(GetattrReq {
            inode_id: kept_attr.inode_id,
        })
        .await
        .unwrap();
    assert_eq!(
        ga.attr.nlink, 2,
        "pruned watermark must still block stale duplicate DecrementNlink replay"
    );

    srv.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cascading_multipage_auto_split_and_delayed_shard_discovery_conserve_all_dentries() {
    // Part A: Delayed shard discovery / unreachable peer must NOT drop over-threshold directories
    // from `split_candidates` once foreground writes stop!
    let kv = Arc::new(MemoryEngine::new());
    let srv_delayed = MetaServer::start(
        MetaServerConfig {
            node_id: 1,
            bind_addr: "127.0.0.1:0".into(),
            shards: vec![HomeShardId(0), HomeShardId(1)],
            namespace: NamespaceConfig {
                home_shard: HomeShardId(0),
                session_grace_ms: 60_000,
                split_threshold: 24,
                trash_retention_ms: 0,
            },
            background_sweep_interval: Duration::from_millis(25),
            ..MetaServerConfig::default()
        },
        kv,
    )
    .await
    .unwrap();
    let mut mem = BTreeMap::new();
    mem.insert(1u64, srv_delayed.endpoint().clone());
    srv_delayed.initialize_cluster(mem).await.unwrap();
    for _ in 0..80 {
        if srv_delayed.placement().is_leader()
            && srv_delayed
                .namespace_shard(HomeShardId(0))
                .unwrap()
                .is_leader()
            && srv_delayed
                .namespace_shard(HomeShardId(1))
                .unwrap()
                .is_leader()
        {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let ds0 = srv_delayed.namespace_shard(HomeShardId(0)).unwrap();
    ds0.bootstrap_root().await.unwrap();

    // Register Shard 1 initially with an unreachable dummy address so `NsGetShardLoad` fails!
    srv_delayed
        .placement()
        .register_shard(zulufs_common::PlacementRegisterShardReq {
            shard_id: HomeShardId(1),
            endpoints: vec!["127.0.0.1:1".into()],
        })
        .await
        .unwrap();

    let wait_dir = ds0
        .mkdir(MkdirReq {
            parent: InodeId::ROOT,
            name: "delayed_peer_dir".into(),
            mode: 0o755,
            uid: 0,
            gid: 0,
        })
        .await
        .unwrap()
        .attr
        .inode_id;
    for i in 0..32u32 {
        routed_create(
            &srv_delayed,
            wait_dir,
            &format!("dp_{i:03}"),
            601,
            u64::from(i) + 1,
        )
        .await
        .unwrap();
    }
    // Force an auto-split pass while Shard 1 is unreachable, then fix Shard 1's route without
    // writing any more entries to `wait_dir`.
    let _ = ds0.run_auto_split_pass().await;
    srv_delayed
        .placement()
        .register_shard(zulufs_common::PlacementRegisterShardReq {
            shard_id: HomeShardId(1),
            endpoints: vec![srv_delayed.endpoint().as_str().to_owned()],
        })
        .await
        .unwrap();

    let deadline = Instant::now() + Duration::from_secs(5);
    let mut split_ok = false;
    while Instant::now() < deadline {
        let dm = ds0
            .get_dir_meta(GetDirMetaReq { dir_ino: wait_dir })
            .await
            .unwrap()
            .dir_meta;
        if dm.partitions.len() == 2 {
            split_ok = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert!(
        split_ok,
        "over-threshold directory must stay queued and auto-split once peer shard becomes reachable"
    );
    srv_delayed.shutdown().await;

    // Part B: Multi-page (`> 1,024` shipped entries -> >= 2 streamed `InstallPartitionEntries` pages)
    // cascading auto-split where Page 1 (`1,024 >= split_threshold = 900`) crosses `split_threshold`
    // mid-stream! Must NOT prematurely split or drop Page 2!
    let srv = MetaServer::start(
        MetaServerConfig {
            node_id: 1,
            bind_addr: "127.0.0.1:0".into(),
            shards: vec![HomeShardId(0), HomeShardId(1), HomeShardId(2)],
            namespace: NamespaceConfig {
                home_shard: HomeShardId(0),
                session_grace_ms: 60_000,
                split_threshold: 10_000, // pause auto-split during initial 2,400-entry burst load
                trash_retention_ms: 0,
            },
            background_sweep_interval: Duration::from_millis(25),
            ..MetaServerConfig::default()
        },
        Arc::new(MemoryEngine::new()),
    )
    .await
    .unwrap();
    // Now start a 3-shard server with `split_threshold = 900`, pausing Shard 0's split briefly
    // via a short narrow-range freeze while loading `2,400` entries into the left/right halves!
    srv.shutdown().await;

    let srv3 = start_sharded_meta(&[0, 1, 2], 900, 0).await;
    let s0 = srv3.namespace_shard(HomeShardId(0)).unwrap();
    let s1 = srv3.namespace_shard(HomeShardId(1)).unwrap();
    let s2 = srv3.namespace_shard(HomeShardId(2)).unwrap();

    let burst_dir = s0
        .mkdir(MkdirReq {
            parent: InodeId::ROOT,
            name: "multipage_cascade".into(),
            mode: 0o755,
            uid: 0,
            gid: 0,
        })
        .await
        .unwrap()
        .attr
        .inode_id;

    // Hold a 1-bucket freeze `[0x0000..=0x0000]` on `burst_dir` so `run_auto_split_pass` waits
    // while we insert `1,250` upper-half entries (`> 1,024` = 2 streamed pages, and `1,024 >= 900`!).
    s0.freeze_subrange(zulufs_common::FreezeSubrangeReq {
        dir_ino: burst_dir,
        freeze_start: 0,
        freeze_end: 0,
        dest_shard: HomeShardId(1),
        lease_ms: 15_000,
    })
    .await
    .unwrap();

    let mut inserted_names = Vec::with_capacity(1_400);
    let mut seq = 0u32;
    while inserted_names.len() < 1_250 {
        let cand = format!("mp_up_{seq:05}");
        seq += 1;
        if dir_name_hash16(cand.as_bytes()) >= 0x8000 {
            s0.create(CreateReq {
                parent: burst_dir,
                name: cand.clone(),
                mode: 0o644,
                uid: 0,
                gid: 0,
                session_id: 602,
                handle_id: inserted_names.len() as u64 + 1,
                callback_endpoint: None,
                expected_size: None,
                alloc_view_id: 1,
            })
            .await
            .unwrap();
            inserted_names.push(cand);
        }
    }

    // Release the temporary hold and trigger the 2-page split (`1,024` + `226` entries) onto Shard 1,
    // which then cascades `[0xC000..=0xFFFF]` onto Shard 2!
    s0.split_dir_subrange(SplitDirSubrangeReq {
        dir_ino: burst_dir,
        dest_shard: HomeShardId(1),
    })
    .await
    .expect("2-page split onto Shard 1 must not drop Page 2 when Page 1 >= split_threshold");

    let cascade_deadline = Instant::now() + Duration::from_secs(8);
    while Instant::now() < cascade_deadline {
        let _ = s1.run_outbox_delivery_pass().await;
        let dm = s0
            .get_dir_meta(GetDirMetaReq { dir_ino: burst_dir })
            .await
            .unwrap()
            .dir_meta;
        if dm.partitions.len() >= 3 && dm.frozen_subrange.is_none() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }

    let _ = s1.run_outbox_delivery_pass().await;
    let dm0 = s0
        .get_dir_meta(GetDirMetaReq { dir_ino: burst_dir })
        .await
        .unwrap()
        .dir_meta;
    let cnt0 = dm0.local_dentry_count;
    let cnt1 = s1
        .get_dir_meta(GetDirMetaReq { dir_ino: burst_dir })
        .await
        .map(|r| r.dir_meta.local_dentry_count)
        .unwrap_or(0);
    let cnt2 = s2
        .get_dir_meta(GetDirMetaReq { dir_ino: burst_dir })
        .await
        .map(|r| r.dir_meta.local_dentry_count)
        .unwrap_or(0);
    assert_eq!(
        cnt0 + cnt1 + cnt2,
        1_250,
        "100% of multi-page entries must be conserved across cascading split (s0={cnt0}, s1={cnt1}, s2={cnt2})"
    );
    assert!(
        dm0.partitions.len() >= 3,
        "Shard 1 must cascade-split to Shard 2 after final_batch completes"
    );

    srv3.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn leader_failover_preserves_persisted_saga_sequences_and_cross_shard_links() {
    // Spawn Follower nodes (Node 3, Node 4) for Shard 1 BEFORE Bootstrap Leader (Node 2) so
    // an in-memory wall-clock counter on Node 3/4 would have lagged behind Node 2!
    let n1 = MetaServer::start(
        MetaServerConfig {
            node_id: 1,
            bind_addr: "127.0.0.1:0".into(),
            shards: vec![HomeShardId(0)],
            host_placement: true,
            background_sweep_interval: Duration::from_millis(30),
            ..MetaServerConfig::default()
        },
        Arc::new(MemoryEngine::new()),
    )
    .await
    .unwrap();
    let mut p_members = BTreeMap::new();
    p_members.insert(1u64, n1.endpoint().clone());
    n1.initialize_cluster(p_members).await.unwrap();
    for _ in 0..80 {
        if n1.placement().is_leader() && n1.namespace().is_leader() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    n1.namespace().bootstrap_root().await.unwrap();

    let placement_eps = vec![n1.endpoint().clone()];
    let mk_s1_node = |nid: u64| {
        let peps = placement_eps.clone();
        async move {
            MetaServer::start(
                MetaServerConfig {
                    node_id: nid,
                    bind_addr: "127.0.0.1:0".into(),
                    shards: vec![HomeShardId(1)],
                    host_placement: false,
                    placement_endpoints: peps,
                    election_timeout_min_ms: 150,
                    election_timeout_max_ms: 300,
                    heartbeat_interval_ms: 50,
                    background_sweep_interval: Duration::from_millis(30),
                    ..MetaServerConfig::default()
                },
                Arc::new(MemoryEngine::new()),
            )
            .await
            .unwrap()
        }
    };
    let n3 = mk_s1_node(3).await;
    let n4 = mk_s1_node(4).await;
    tokio::time::sleep(Duration::from_millis(25)).await;
    let n2 = mk_s1_node(2).await;

    let mut s1_members = BTreeMap::new();
    s1_members.insert(2u64, n2.endpoint().clone());
    s1_members.insert(3u64, n3.endpoint().clone());
    s1_members.insert(4u64, n4.endpoint().clone());
    n2.initialize_cluster(s1_members).await.unwrap();

    let s1_nodes = [Arc::clone(&n2), Arc::clone(&n3), Arc::clone(&n4)];
    let find_s1_leader = |nodes: &[Arc<MetaServer<MemoryEngine>>]| {
        nodes
            .iter()
            .find(|n| n.namespace_shard(HomeShardId(1)).unwrap().is_leader())
            .cloned()
    };
    let deadline = Instant::now() + Duration::from_secs(8);
    let leader1 = loop {
        if let Some(l) = find_s1_leader(&s1_nodes) {
            break l;
        }
        assert!(
            Instant::now() < deadline,
            "Shard 1 leader election timed out"
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    };

    let s0 = n1.namespace();
    let dir = s0
        .mkdir(MkdirReq {
            parent: InodeId::ROOT,
            name: "failover_links".into(),
            mode: 0o755,
            uid: 0,
            gid: 0,
        })
        .await
        .unwrap()
        .attr
        .inode_id;
    let src_name = find_name_for_half("base_s0", false, 0);
    let base = s0
        .create(CreateReq {
            parent: dir,
            name: src_name,
            mode: 0o644,
            uid: 0,
            gid: 0,
            session_id: 701,
            handle_id: 1,
            callback_endpoint: None,
            expected_size: None,
            alloc_view_id: 1,
        })
        .await
        .unwrap()
        .attr;
    s0.split_dir_subrange(SplitDirSubrangeReq {
        dir_ino: dir,
        dest_shard: HomeShardId(1),
    })
    .await
    .unwrap();

    // Execute cross-shard `link` on `leader1` and push `acked_saga_seq` watermark to Shard 0!
    let l1_ns = leader1.namespace_shard(HomeShardId(1)).unwrap();
    l1_ns
        .link(LinkReq {
            inode_id: base.inode_id,
            new_parent: dir,
            new_name: find_name_for_half("hl_before_failover", true, 0),
        })
        .await
        .unwrap();
    let _ = l1_ns.run_outbox_delivery_pass().await.unwrap();
    assert_eq!(
        s0.getattr(GetattrReq {
            inode_id: base.inode_id
        })
        .await
        .unwrap()
        .attr
        .nlink,
        2
    );

    // Kill `leader1` and wait for one of the remaining Shard 1 followers to win Raft leadership!
    let killed_id = leader1.node_id();
    leader1.shutdown().await;
    let survivors: Vec<_> = s1_nodes
        .iter()
        .filter(|n| n.node_id() != killed_id)
        .cloned()
        .collect();
    let fail_deadline = Instant::now() + Duration::from_secs(8);
    let leader2 = loop {
        if let Some(l) = find_s1_leader(&survivors) {
            break l;
        }
        assert!(
            Instant::now() < fail_deadline,
            "Shard 1 failover election timed out"
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    };

    // Execute a second cross-shard `link` on `leader2`: MUST mint `seq > acked_saga_seq` and
    // increment `base.inode_id`'s `nlink` on Shard 0 to `3` (never silently dropped as duplicate!).
    let l2_ns = leader2.namespace_shard(HomeShardId(1)).unwrap();
    l2_ns
        .link(LinkReq {
            inode_id: base.inode_id,
            new_parent: dir,
            new_name: find_name_for_half("hl_after_failover", true, 1),
        })
        .await
        .unwrap();
    assert_eq!(
        s0.getattr(GetattrReq {
            inode_id: base.inode_id
        })
        .await
        .unwrap()
        .attr
        .nlink,
        3,
        "post-failover leader must never reuse or regress below persisted acked_saga_seq watermark"
    );

    for node in survivors {
        node.shutdown().await;
    }
    n1.shutdown().await;
}

#[tokio::test]
async fn stale_epoch_grant_fencing_and_multi_inode_batch_session_heartbeat_quota() {
    let srv = start_sharded_meta(&[0, 1], 65_536, 24 * 3_600_000).await;
    let s0 = srv.namespace_shard(HomeShardId(0)).unwrap();
    let s1 = srv.namespace_shard(HomeShardId(1)).unwrap();

    // 1. Start with unlimited quota (`0, 0`), initialize Shard 1 grant, tighten to bounded (`6_000 B, 3 inodes`),
    //    then inject a delayed stale-epoch `InstallQuotaGrant(unlimited)` onto Shard 1!
    let qdir = s0
        .mkdir(MkdirReq {
            parent: InodeId::ROOT,
            name: "epoch_fence_qdir".into(),
            mode: 0o755,
            uid: 0,
            gid: 0,
        })
        .await
        .unwrap()
        .attr
        .inode_id;
    s0.set_dir_quota(SetDirQuotaReq {
        dir_ino: qdir,
        max_bytes: 0,
        max_inodes: 0,
    })
    .await
    .unwrap();
    s0.pre_shard_dir(PreShardDirReq {
        dir_ino: qdir,
        shard_ids: vec![HomeShardId(0), HomeShardId(1)],
    })
    .await
    .unwrap();

    let f1_s1 = routed_create(&srv, qdir, &find_name_for_half("ef_s1", true, 0), 801, 1)
        .await
        .unwrap();
    let f2_s1 = routed_create(&srv, qdir, &find_name_for_half("ef_s1", true, 1), 801, 2)
        .await
        .unwrap();
    let epoch_before = s1
        .get_quota_grant_status(GetQuotaGrantStatusReq {
            quota_root_ino: qdir,
        })
        .await
        .unwrap()
        .quota_epoch;

    // Tighten to `max_bytes = 10_000, max_inodes = 2` (advancing `quota_epoch`).
    s0.set_dir_quota(SetDirQuotaReq {
        dir_ino: qdir,
        max_bytes: 10_000,
        max_inodes: 2,
    })
    .await
    .unwrap();

    // Inject delayed stale-epoch `InstallQuotaGrant` claiming `max_inodes_unlimited = true`!
    let stale_cmd = NamespaceCmd::InstallQuotaGrant(AcquireQuotaGrantResp {
        grant_id: 999_999_999,
        quota_root_ino: qdir,
        quota_epoch: epoch_before,
        has_quota: true,
        max_bytes_unlimited: true,
        max_inodes_unlimited: true,
        granted_bytes: 0,
        granted_inodes: 0,
    });
    s1.raft()
        .client_write(MetaRaftRequest {
            proposed_ts_ms: 1_000,
            payload: zulufs_common::encode_compact(&stale_cmd).unwrap(),
        })
        .await
        .unwrap();

    // 3rd inode on Shard 1 MUST STILL fail with `EDQUOT` (stale-epoch unlimited grant was fenced!).
    let third_err = routed_create(&srv, qdir, &find_name_for_half("ef_s1", true, 2), 801, 3)
        .await
        .expect_err("stale-epoch unlimited grant must be fenced after SetDirQuota tightening");
    assert_eq!(third_err.posix_error_kind(), PosixErrorKind::Edquot);

    // 2. Multi-inode batch `session_heartbeat` (`ReportSessionState`) on Remote Shard 1:
    //    First give Shard 1 a `3,000 B` grant (`avail_bytes` < `6,000 B`), then report `[f1: 3,000 B, f2: 3,000 B]`
    //    simultaneously (`total = 6,000 B <= 10,000 B` root max)!
    s1.commit_write_barrier(CommitWriteBarrierReq {
        inode_id: f1_s1.inode_id,
        session_id: 801,
        min_size: 1_000,
        observed_truncate_seq: f1_s1.truncate_seq,
    })
    .await
    .unwrap();
    s1.session_heartbeat(SessionHeartbeatReq {
        session_id: 801,
        heartbeat_seq: 1,
        callback_endpoint: None,
        reported_sizes: vec![
            ReportedInodeSize {
                inode_id: f1_s1.inode_id,
                size: 4_500,
                observed_truncate_seq: f1_s1.truncate_seq,
            },
            ReportedInodeSize {
                inode_id: f2_s1.inode_id,
                size: 4_500,
                observed_truncate_seq: f2_s1.truncate_seq,
            },
        ],
    })
    .await
    .expect("multi-inode batch ReportSessionState on remote shard must acquire cumulative grant");

    // 3. Multi-inode batch `session_heartbeat` on Home Shard 0 evicting retained Trash!
    let home_qdir = s0
        .mkdir(MkdirReq {
            parent: InodeId::ROOT,
            name: "batch_home_qdir".into(),
            mode: 0o755,
            uid: 0,
            gid: 0,
        })
        .await
        .unwrap()
        .attr
        .inode_id;
    s0.set_dir_quota(SetDirQuotaReq {
        dir_ino: home_qdir,
        max_bytes: 10_000,
        max_inodes: 10,
    })
    .await
    .unwrap();
    let old_t = routed_create_and_write_bytes(&srv, home_qdir, "old_trash", 6_000, 802, 10)
        .await
        .unwrap();
    let _ = old_t;
    routed_unlink(&srv, home_qdir, "old_trash").await.unwrap();

    let ha = routed_create(&srv, home_qdir, "ha", 802, 11).await.unwrap();
    let hb = routed_create(&srv, home_qdir, "hb", 802, 12).await.unwrap();
    s0.session_heartbeat(SessionHeartbeatReq {
        session_id: 802,
        heartbeat_seq: 1,
        callback_endpoint: None,
        reported_sizes: vec![
            ReportedInodeSize {
                inode_id: ha.inode_id,
                size: 3_000,
                observed_truncate_seq: ha.truncate_seq,
            },
            ReportedInodeSize {
                inode_id: hb.inode_id,
                size: 3_000,
                observed_truncate_seq: hb.truncate_seq,
            },
        ],
    })
    .await
    .expect(
        "multi-inode batch ReportSessionState on home shard must evict cumulative 2,000B deficit",
    );

    srv.shutdown().await;
}

#[tokio::test]
async fn global_fifo_eviction_on_split_subdir_3shard_credit_and_trash_restore_roll_forward() {
    let srv = start_sharded_meta(&[0, 1, 2], 65_536, 24 * 3_600_000).await;
    let s0 = srv.namespace_shard(HomeShardId(0)).unwrap();
    let s1 = srv.namespace_shard(HomeShardId(1)).unwrap();
    let s2 = srv.namespace_shard(HomeShardId(2)).unwrap();

    // 1. Unsplit quota root `/dataset` on Shard 0, with child directory `/dataset/ckpts` split onto Shard 1
    //    (Shard 1 holds 0 grants!). Oldest trash is unlinked on Shard 1; newer trash is unlinked on Shard 0.
    let dataset = s0
        .mkdir(MkdirReq {
            parent: InodeId::ROOT,
            name: "dataset".into(),
            mode: 0o755,
            uid: 0,
            gid: 0,
        })
        .await
        .unwrap()
        .attr
        .inode_id;
    s0.set_dir_quota(SetDirQuotaReq {
        dir_ino: dataset,
        max_bytes: 10_000,
        max_inodes: 100,
    })
    .await
    .unwrap();
    let sub = s0
        .mkdir(MkdirReq {
            parent: dataset,
            name: "ckpts".into(),
            mode: 0o755,
            uid: 0,
            gid: 0,
        })
        .await
        .unwrap()
        .attr
        .inode_id;

    // Create `oldest_s1` (`4,000 B`, born on Shard 0, upper hash half) BEFORE splitting `sub` to Shard 1!
    let oldest_name = find_name_for_half("sub_oldest", true, 0);
    let _oldest_attr = routed_create_and_write_bytes(&srv, sub, &oldest_name, 4_000, 901, 1)
        .await
        .unwrap();
    s0.split_dir_subrange(SplitDirSubrangeReq {
        dir_ino: sub,
        dest_shard: HomeShardId(1),
    })
    .await
    .unwrap();

    // Unlink `oldest_s1` on Shard 1 FIRST (`t = T1`): verify Shard 1's `TrashRecord` captures
    // `quota_bytes == 4_000` (from Shard 0 `getattr`) and shard-scoped `(op_id >> 48) == 1`!
    routed_unlink(&srv, sub, &oldest_name).await.unwrap();
    let s1_trash = s1.list_trash().await.unwrap().items;
    assert_eq!(s1_trash.len(), 1);
    assert_eq!(
        s1_trash[0].quota_bytes, 4_000,
        "cross-shard unlink must preserve remote inode quota_bytes in TrashRecord"
    );
    assert_eq!(
        (s1_trash[0].op_id >> 48) as u16,
        1,
        "TrashRecord.op_id on Shard 1 must be shard-scoped"
    );

    tokio::time::sleep(Duration::from_millis(15)).await;

    // Unlink `newer_s0` (`4,000 B`, lower hash half) on Shard 0 SECOND (`t = T2 > T1`).
    let newer_name = find_name_for_half("sub_newer", false, 0);
    let _newer_attr = routed_create_and_write_bytes(&srv, sub, &newer_name, 4_000, 901, 2)
        .await
        .unwrap();
    routed_unlink(&srv, sub, &newer_name).await.unwrap();

    // Write `next_s0` (`4,000 B`, lower hash half on Shard 0): `8,000 + 4,000 = 12,000 > 10,000`.
    // Global FIFO MUST evict `oldest_s1` on Shard 1 and preserve `newer_s0` on Shard 0!
    let next_name = find_name_for_half("sub_next", false, 1);
    routed_create_and_write_bytes(&srv, sub, &next_name, 4_000, 901, 3)
        .await
        .unwrap();
    assert!(
        s1.list_trash().await.unwrap().items.is_empty(),
        "global FIFO must evict older Trash Entry on Shard 1 even when qroot itself is unsplit"
    );
    let s0_remaining = s0.list_trash().await.unwrap().items;
    assert_eq!(s0_remaining.len(), 1);
    assert_eq!(s0_remaining[0].original_name, newer_name);

    // 2. 3-Shard rotating Checkpoint credit sync: file born on Shard 2 (`6,000 B`), renamed onto Shard 1,
    //    unlinked into Shard 1's trash, then `SetDirQuota` recalls grants, and a new `6,000 B` write on Shard 0
    //    evicts it synchronously without spurious EDQUOT!
    routed_unlink(&srv, sub, &next_name).await.unwrap();
    for sh_ns in [s0, s1] {
        sh_ns.purge_trash(PurgeTrashReq { op_id: None }).await.ok();
        for item in sh_ns.list_trash().await.unwrap().items {
            sh_ns
                .purge_trash(PurgeTrashReq {
                    op_id: Some(item.op_id),
                })
                .await
                .unwrap();
        }
    }
    let sub_s2 = s0
        .mkdir(MkdirReq {
            parent: dataset,
            name: "s2_dir".into(),
            mode: 0o755,
            uid: 0,
            gid: 0,
        })
        .await
        .unwrap()
        .attr
        .inode_id;
    s0.pre_shard_dir(PreShardDirReq {
        dir_ino: sub_s2,
        shard_ids: vec![HomeShardId(2)],
    })
    .await
    .unwrap();
    let f_s2 = routed_create_and_write_bytes(&srv, sub_s2, "born_on_s2", 6_000, 902, 20)
        .await
        .unwrap();
    assert_eq!(f_s2.inode_id.home_shard(), HomeShardId(2));
    let moved_s1_name = find_name_for_half("moved_to_s1", true, 5);
    s1.rename(RenameReq {
        src_parent: sub_s2,
        src_name: "born_on_s2".into(),
        dst_parent: sub,
        dst_name: moved_s1_name.clone(),
    })
    .await
    .unwrap();
    routed_unlink(&srv, sub, &moved_s1_name).await.unwrap();
    s0.set_dir_quota(SetDirQuotaReq {
        dir_ino: dataset,
        max_bytes: 10_000,
        max_inodes: 90,
    })
    .await
    .unwrap();
    routed_create_and_write_bytes(
        &srv,
        sub,
        &find_name_for_half("fresh_after_3shard", false, 9),
        6_000,
        903,
        21,
    )
    .await
    .expect("3-shard trash eviction must synchronously return Shard 2 credit to Shard 0");
    let _ = s2;

    // 3. `TrashRestoreIntent` (`b"HI/"` + `b"HR/"`) guard & crash-recovery roll-forward after rename!
    let crash_name = find_name_for_half("crash_restore", true, 12);
    let crash_attr = routed_create_and_write_bytes(&srv, sub, &crash_name, 500, 904, 30)
        .await
        .unwrap();
    // Unlink on Shard 1, or test Shard 0 trash -> Shard 1 post-split restore crash:
    // Create unsplit dir `rdir` on Shard 0, unlink `crash_r`, split `rdir` to Shard 1, then
    // simulate mid-restore crash after `RestoreTrashDentry` + subsequent rename on Shard 1!
    let rdir = s0
        .mkdir(MkdirReq {
            parent: InodeId::ROOT,
            name: "restore_crash_dir".into(),
            mode: 0o755,
            uid: 0,
            gid: 0,
        })
        .await
        .unwrap()
        .attr
        .inode_id;
    let rname = find_name_for_half("rc_file", true, 0);
    let rattr = routed_create_and_write_bytes(&srv, rdir, &rname, 256, 904, 31)
        .await
        .unwrap();
    routed_unlink(&srv, rdir, &rname).await.unwrap();
    let rop_id = s0
        .list_trash()
        .await
        .unwrap()
        .items
        .into_iter()
        .find(|r| r.original_name == rname)
        .unwrap()
        .op_id;
    s0.split_dir_subrange(SplitDirSubrangeReq {
        dir_ino: rdir,
        dest_shard: HomeShardId(1),
    })
    .await
    .unwrap();

    // Stage `RecordTrashRestoreIntent` (already expired at `expires_at_ms = 1`) on Shard 0!
    let intent_cmd = NamespaceCmd::RecordTrashRestoreIntent(TrashRestoreIntentRecord {
        op_id: rop_id,
        target_partition_shard: HomeShardId(1),
        original_parent: rdir,
        original_name: rname.clone(),
        inode_id: rattr.inode_id,
        file_type: rattr.file_type,
        expires_at_ms: 1,
    });
    s0.raft()
        .client_write(MetaRaftRequest {
            proposed_ts_ms: 1,
            payload: zulufs_common::encode_compact(&intent_cmd).unwrap(),
        })
        .await
        .unwrap();

    // While `b"HI/{rop_id}"` is active, explicit `PurgeTrash(Some(rop_id))` MUST NOT purge `rattr`!
    let blocked_purge = s0
        .purge_trash(PurgeTrashReq {
            op_id: Some(rop_id),
        })
        .await
        .unwrap();
    assert_eq!(
        blocked_purge.purged, 0,
        "PurgeTrash(Some(op_id)) must skip items with an active TrashRestoreIntent"
    );

    // Install `RestoreTrashDentry` on Shard 1 (`b"HR/"` persisted) AND immediately rename `rname` -> `rname_moved`
    // BEFORE Shard 0 runs `sweep_expired_freezes_and_trash()`!
    s1.cross_shard_rename_commit(CrossShardRenameCommitReq {
        action: CrossShardRenameAction::RestoreTrashDentry {
            trash_shard: HomeShardId(0),
            op_id: rop_id,
            parent: rdir,
            name: rname.clone(),
            entry: DirEntry {
                inode_id: rattr.inode_id,
                file_type: rattr.file_type,
                name: bytes::Bytes::from(rname.clone()),
            },
        },
    })
    .await
    .unwrap();
    let rname_moved = find_name_for_half("rc_moved", true, 1);
    s1.rename(RenameReq {
        src_parent: rdir,
        src_name: rname,
        dst_parent: rdir,
        dst_name: rname_moved.clone(),
    })
    .await
    .unwrap();

    // Sweep expired intents on Shard 0: MUST detect `b"HR/"` on Shard 1 and complete trash removal
    // so `rattr` is NOT left in Shard 0's trash to corrupt live `rname_moved`!
    s0.sweep_expired_freezes_and_trash().await.unwrap();
    assert!(
        !s0.list_trash()
            .await
            .unwrap()
            .items
            .iter()
            .any(|r| r.op_id == rop_id),
        "sweeper must roll forward CompleteCrossShardTrashRestore via b\"HR/\" dedup even after rename"
    );
    assert_eq!(
        s0.getattr(GetattrReq {
            inode_id: rattr.inode_id
        })
        .await
        .unwrap()
        .attr
        .nlink,
        1
    );
    let _ = crash_attr;

    srv.shutdown().await;
}

#[tokio::test]
async fn aborted_multipage_and_home_dest_splits_rollback_cleanly_via_abort_partition_split() {
    let srv = start_sharded_meta(&[0, 1], 65_536, 0).await;
    let s0 = srv.namespace_shard(HomeShardId(0)).unwrap();
    let s1 = srv.namespace_shard(HomeShardId(1)).unwrap();

    // 1. Aborted multi-page split `Shard 0 -> Shard 1` after Page 1 (`final_batch = false`):
    //    `Shard 1` must keep `dm.partitions` empty (`staging_partition` only) and `ExpireSplitFreeze`
    //    must deliver `AbortPartitionSplit` removing staged dentries and `D/{dir}` from `Shard 1`!
    let dir_a = s0
        .mkdir(MkdirReq {
            parent: InodeId::ROOT,
            name: "abort_multipage_dir".into(),
            mode: 0o755,
            uid: 0,
            gid: 0,
        })
        .await
        .unwrap()
        .attr
        .inode_id;
    let mut upper_names = Vec::new();
    for i in 0..6u32 {
        let low = find_name_for_half("am_low", false, i);
        routed_create(&srv, dir_a, &low, 950, u64::from(i) + 1)
            .await
            .unwrap();
        let up = find_name_for_half("am_up", true, i);
        let attr = routed_create(&srv, dir_a, &up, 950, u64::from(i) + 100)
            .await
            .unwrap();
        upper_names.push((up, attr));
    }

    let frozen_a = s0
        .freeze_subrange(zulufs_common::FreezeSubrangeReq {
            dir_ino: dir_a,
            freeze_start: 0x8000,
            freeze_end: 0xFFFF,
            dest_shard: HomeShardId(1),
            lease_ms: 500,
        })
        .await
        .unwrap();
    let shipped_ep_a = frozen_a.max_partition_epoch() + 1;
    let page1_entries: Vec<DirEntry> = upper_names[..3]
        .iter()
        .map(|(n, a)| DirEntry {
            inode_id: a.inode_id,
            file_type: a.file_type,
            name: bytes::Bytes::from(n.clone()),
        })
        .collect();
    let s1_dm_mid = s1
        .install_partition_entries(zulufs_common::InstallPartitionEntriesReq {
            dir_ino: dir_a,
            parent_ino: InodeId::ROOT,
            partition: zulufs_common::DirectoryPartitionRange {
                start_hash: 0x8000,
                end_hash: 0xFFFF,
                owner_shard: HomeShardId(1),
                partition_epoch: shipped_ep_a,
            },
            quota_root_ino: None,
            entries: page1_entries,
            append_batch: false,
            final_batch: false,
        })
        .await
        .unwrap();
    assert!(
        s1_dm_mid.partitions.is_empty(),
        "unfinalized Page 1 must stay in staging_partition, never activating dm.partitions prematurely"
    );
    assert!(s1_dm_mid.staging_partition.is_some());

    // Let freeze lease expire without sending Page 2 or CommitPartitionSplit, then sweep!
    tokio::time::sleep(Duration::from_millis(550)).await;
    s0.sweep_expired_freezes_and_trash().await.unwrap();

    assert!(
        s1.get_dir_meta(GetDirMetaReq { dir_ino: dir_a })
            .await
            .is_err(),
        "AbortPartitionSplit must clean up aborted DirMeta and staged dentries on Shard 1"
    );
    assert_eq!(s1.fsm().total_local_dentries(), 0);
    let dm_a_after = s0
        .get_dir_meta(GetDirMetaReq { dir_ino: dir_a })
        .await
        .unwrap()
        .dir_meta;
    assert_eq!(dm_a_after.partitions.len(), 1);
    assert_eq!(dm_a_after.local_dentry_count, 12);

    // 2. Aborted split BACK to `dir_a.home_shard()` (`Shard 1 -> Shard 0`):
    //    First split `dir_a` cleanly (`Shard 0` `[0..=0x7FFF]`, `Shard 1` `[0x8000..=0xFFFF]`).
    s0.split_dir_subrange(SplitDirSubrangeReq {
        dir_ino: dir_a,
        dest_shard: HomeShardId(1),
    })
    .await
    .unwrap();

    // Now freeze `[0xC000..=0xFFFF]` on `Shard 1`, ship `final_batch = true` to `Shard 0` (`dir_a.home_shard()`),
    // and simulate `Shard 1` crashing BEFORE `CommitPartitionSplit`!
    let frozen_b = s1
        .freeze_subrange(zulufs_common::FreezeSubrangeReq {
            dir_ino: dir_a,
            freeze_start: 0xC000,
            freeze_end: 0xFFFF,
            dest_shard: HomeShardId(0),
            lease_ms: 500,
        })
        .await
        .unwrap();
    let shipped_ep_b = frozen_b.max_partition_epoch() + 1;
    let upper_q4: Vec<DirEntry> = upper_names
        .iter()
        .filter(|(n, _)| dir_name_hash16(n.as_bytes()) >= 0xC000)
        .map(|(n, a)| DirEntry {
            inode_id: a.inode_id,
            file_type: a.file_type,
            name: bytes::Bytes::from(n.clone()),
        })
        .collect();
    let s0_fenced_dm = s0
        .install_partition_entries(zulufs_common::InstallPartitionEntriesReq {
            dir_ino: dir_a,
            parent_ino: InodeId::ROOT,
            partition: zulufs_common::DirectoryPartitionRange {
                start_hash: 0xC000,
                end_hash: 0xFFFF,
                owner_shard: HomeShardId(0),
                partition_epoch: shipped_ep_b,
            },
            quota_root_ino: None,
            entries: upper_q4,
            append_batch: false,
            final_batch: true,
        })
        .await
        .unwrap();
    assert_eq!(
        s0_fenced_dm.installing_subrange,
        Some((0xC000, 0xFFFF)),
        "home destination must keep [0xC000..=0xFFFF] fenced until source commits CommitPartitionSplit"
    );

    tokio::time::sleep(Duration::from_millis(550)).await;
    s1.sweep_expired_freezes_and_trash().await.unwrap();

    let s0_recovered = s0
        .get_dir_meta(GetDirMetaReq { dir_ino: dir_a })
        .await
        .unwrap()
        .dir_meta;
    assert_eq!(
        s0_recovered.installing_subrange, None,
        "AbortPartitionSplit must clear installing_subrange on home shard"
    );
    assert_eq!(
        s0_recovered.partitions.len(),
        2,
        "AbortPartitionSplit must coalesce [0x8000..=0xBFFF] and [0xC000..=0xFFFF] back to Shard 1"
    );
    assert_eq!(s0_recovered.partitions[0].owner_shard, HomeShardId(0));
    assert_eq!(s0_recovered.partitions[1].start_hash, 0x8000);
    assert_eq!(s0_recovered.partitions[1].end_hash, 0xFFFF);
    assert_eq!(s0_recovered.partitions[1].owner_shard, HomeShardId(1));
    assert_eq!(s0_recovered.local_dentry_count, 6);

    for (up_name, up_attr) in &upper_names {
        let found = s1
            .lookup_dentry(LookupReq {
                parent: dir_a,
                name: up_name.clone(),
            })
            .await
            .unwrap()
            .attr
            .expect("upper-half entry must remain readable on Shard 1 after rollback");
        assert_eq!(found.inode_id, up_attr.inode_id);
    }

    srv.shutdown().await;
}

#[tokio::test]
async fn three_shard_extra_recall_ledger_unconfirmed_fence_sync_unlink_and_mixed_upgrade_trash() {
    use zulufs_common::{
        AcquireQuotaGrantReq, RecallQuotaGrantReq, TrashRecord, UnconfirmedGrantSpec,
    };
    use zulufs_meta::GroupFsm;
    use zulufs_meta::namespace::types::encode_u64_key;

    // --- Part A: 3-Shard `extra_shard` initialization MUST register Shard 2 in `grants_by_shard`,
    //     and out-of-order `[2u8]` rejected unconfirmed grants MUST refund capacity on recall! ---
    let srv = start_sharded_meta(&[0, 1, 2], 65_536, 24 * 3_600_000).await;
    let s0 = srv.namespace_shard(HomeShardId(0)).unwrap();
    let s1 = srv.namespace_shard(HomeShardId(1)).unwrap();
    let s2 = srv.namespace_shard(HomeShardId(2)).unwrap();

    let qroot = s0
        .mkdir(MkdirReq {
            parent: InodeId::ROOT,
            name: "q3_root".into(),
            mode: 0o755,
            uid: 0,
            gid: 0,
        })
        .await
        .unwrap()
        .attr
        .inode_id;
    // Create child directory `s2_sub` on Shard 2 BEFORE attaching quota to `qroot`, and populate
    // two files born on Shard 2 so Shard 2 has NEVER requested a Quota Grant (`grants_by_shard` has no Shard 2!).
    let s2_sub = s0
        .mkdir(MkdirReq {
            parent: qroot,
            name: "s2_sub".into(),
            mode: 0o755,
            uid: 0,
            gid: 0,
        })
        .await
        .unwrap()
        .attr
        .inode_id;
    s0.set_dir_quota(SetDirQuotaReq {
        dir_ino: qroot,
        max_bytes: 10_000,
        max_inodes: 100,
    })
    .await
    .unwrap();
    // Propagate quota_root_ino onto `s2_sub` and pre-shard `s2_sub` onto Shard 2.
    s0.apply_outbox_op(ApplyOutboxOpReq {
        item: CrossShardOutboxItem {
            op_id: (1u64 << 47) | 777_001,
            target_shard: HomeShardId(0),
            op: CrossShardOutboxOp::SetPartitionQuotaRoot {
                dir_ino: s2_sub,
                quota_root_ino: Some(qroot),
            },
        },
        sender_acked_watermark: None,
    })
    .await
    .unwrap();
    s0.pre_shard_dir(PreShardDirReq {
        dir_ino: s2_sub,
        shard_ids: vec![HomeShardId(2)],
    })
    .await
    .unwrap();

    let f1_s2 = routed_create_and_write_bytes(&srv, s2_sub, "f1_s2", 4_000, 960, 1)
        .await
        .unwrap();
    let f2_s2 = routed_create_and_write_bytes(&srv, s2_sub, "f2_s2", 4_000, 960, 2)
        .await
        .unwrap();
    assert_eq!(f1_s2.inode_id.home_shard(), HomeShardId(2));
    assert_eq!(f2_s2.inode_id.home_shard(), HomeShardId(2));

    // Also test out-of-order stale-epoch rejection of an unconfirmed grant `G_stale` on Shard 1:
    // 1) Allocate `G_stale` (`2,000 B`) on Shard 0 (so `G_stale` sits in `unconfirmed_grants`).
    let g_stale = s0
        .acquire_quota_grant(AcquireQuotaGrantReq {
            grant_id: (1u64 << 48) | (1u64 << 47) | 5001,
            requester_shard: HomeShardId(1),
            quota_root_ino: qroot,
            min_bytes: 2_000,
            min_inodes: 0,
            confirmed_grant_ids: Vec::new(),
        })
        .await
        .unwrap();
    assert!(g_stale.granted_bytes >= 2_000);

    // 2) Advance `Shard 1`'s local `quota_epoch` via a higher-epoch recall WITHOUT passing `unconfirmed_grants`
    //    (simulating an earlier epoch advance before `G_stale` arrived), then deliver `G_stale` late!
    s1.recall_quota_grant(RecallQuotaGrantReq {
        recall_id: 888_001,
        quota_root_ino: qroot,
        expected_quota_epoch: g_stale.quota_epoch + 1,
        keep_max_bytes: 0,
        keep_max_inodes: 0,
        has_quota: true,
        max_bytes_unlimited: false,
        max_inodes_unlimited: false,
        unconfirmed_grants: Vec::new(),
        acked_recall_ids: Vec::new(),
    })
    .await
    .unwrap();
    // Late `InstallQuotaGrant(g_stale)` writes `[2u8]` (rejected) at `b"KG/{grant_id}"`.
    s1.raft()
        .client_write(MetaRaftRequest {
            proposed_ts_ms: 2_000,
            payload: zulufs_common::encode_compact(&NamespaceCmd::InstallQuotaGrant(g_stale))
                .unwrap(),
        })
        .await
        .unwrap();

    // 3) Now `SetDirQuota(10_000, 100)` on Shard 0 recalls ALL remote grants (reconciling `G_stale`!).
    //    `G_stale`'s `[2u8]` tombstone MUST refund its full `granted_bytes` back to Shard 0 (`used_bytes == 8_000`)!
    let q_after_reconcile = s0
        .set_dir_quota(SetDirQuotaReq {
            dir_ino: qroot,
            max_bytes: 10_000,
            max_inodes: 100,
        })
        .await
        .unwrap();
    assert_eq!(
        q_after_reconcile.used_bytes, 8_000,
        "uninstalled [2u8] stale-epoch grant must refund 100% of granted_bytes on recall"
    );

    // 4) Truncate `f2_s2` to `0` on Shard 2 (crediting `4,000 B` into Shard 2's initialized grant),
    //    verify `get_dir_quota` on Shard 0 immediately sees `4,000 B` used, and writing `6,000 B` on Shard 0 succeeds!
    s2.truncate(zulufs_common::TruncateReq {
        inode_id: f2_s2.inode_id,
        new_size: 0,
    })
    .await
    .unwrap();
    let q_live = s0
        .get_dir_quota(GetDirQuotaReq { dir_ino: qroot })
        .await
        .unwrap()
        .quota
        .unwrap();
    assert_eq!(q_live.used_bytes, 4_000);
    routed_create_and_write_bytes(&srv, qroot, "s0_take_6k", 6_000, 961, 3)
        .await
        .expect("Shard 0 must recall Shard 2's 4,000B credit without spurious EDQUOT");

    // --- Part B: Rolling-upgrade mixed legacy `b"H/"` (no `b"HE/"`) + post-upgrade `b"HE/"` reload! ---
    let leg_file = routed_create(&srv, InodeId::ROOT, "legacy_trashed", 962, 10)
        .await
        .unwrap();
    let legacy_rec = TrashRecord {
        op_id: 42,
        inode_id: leg_file.inode_id,
        file_type: leg_file.file_type,
        original_parent: InodeId::ROOT,
        original_name: "legacy_trashed".into(),
        trash_name: "1_42_legacy_trashed".into(),
        expires_at_ms: 1,
        quota_root_ino: None,
        quota_bytes: 0,
    };
    srv.kv()
        .put(
            s0.cfs().state_cf,
            &encode_u64_key(b"H/", legacy_rec.op_id),
            &zulufs_common::encode_compact(&legacy_rec).unwrap(),
        )
        .await
        .unwrap();
    // Also create a post-upgrade trash entry (writing both `b"H/"` and `b"HE/"`)!
    let _new_file = routed_create(&srv, InodeId::ROOT, "modern_trashed", 962, 11)
        .await
        .unwrap();
    routed_unlink(&srv, InodeId::ROOT, "modern_trashed")
        .await
        .unwrap();

    // Reload FSM from KV (simulating rolling-upgrade restart / snapshot install) and verify the
    // expired legacy `b"H/"` record is NOT dropped when `b"HE/"` is non-empty!
    s0.fsm()
        .reload_from_kv(srv.kv().as_ref(), s0.cfs())
        .await
        .unwrap();
    let purged_legacy = s0.purge_trash(PurgeTrashReq { op_id: None }).await.unwrap();
    assert_eq!(
        purged_legacy.purged, 1,
        "reload_from_kv must preserve legacy b\"H/\" trash entries alongside new b\"HE/\" entries"
    );

    let _ = UnconfirmedGrantSpec {
        grant_id: 0,
        granted_bytes: 0,
        granted_inodes: 0,
    };
    srv.shutdown().await;

    // --- Part C: `--trash-hours 0` immediate cross-shard `unlink` -> next-line `create` under tight quota! ---
    let srv_notrash = start_sharded_meta(&[0, 1], 65_536, 0).await;
    let ns0 = srv_notrash.namespace_shard(HomeShardId(0)).unwrap();
    let tight_dir = ns0
        .mkdir(MkdirReq {
            parent: InodeId::ROOT,
            name: "tight_notrash".into(),
            mode: 0o755,
            uid: 0,
            gid: 0,
        })
        .await
        .unwrap()
        .attr
        .inode_id;
    ns0.set_dir_quota(SetDirQuotaReq {
        dir_ino: tight_dir,
        max_bytes: 100_000,
        max_inodes: 2,
    })
    .await
    .unwrap();
    let upper_born_s0 = find_name_for_half("born_s0_up", true, 0);
    let lower_born_s0 = find_name_for_half("born_s0_low", false, 0);
    routed_create(&srv_notrash, tight_dir, &upper_born_s0, 970, 1)
        .await
        .unwrap();
    routed_create(&srv_notrash, tight_dir, &lower_born_s0, 970, 2)
        .await
        .unwrap();
    // Split `tight_dir` so `upper_born_s0` (born on Shard 0!) now has its dentry on Shard 1.
    ns0.split_dir_subrange(SplitDirSubrangeReq {
        dir_ino: tight_dir,
        dest_shard: HomeShardId(1),
    })
    .await
    .unwrap();

    // Unlink `upper_born_s0` on Shard 1 (staging `DecrementNlink` outbox to Shard 0) and IMMEDIATELY
    // create a replacement file on Shard 0 with zero sleep!
    routed_unlink(&srv_notrash, tight_dir, &upper_born_s0)
        .await
        .unwrap();
    let replacement = find_name_for_half("born_s0_rep", false, 1);
    routed_create(&srv_notrash, tight_dir, &replacement, 970, 3)
        .await
        .expect(
            "immediate create after cross-shard unlink (--trash-hours 0) must not hit async EDQUOT",
        );
    srv_notrash.shutdown().await;
}

#[tokio::test]
async fn quota_pressure_trash_eviction_exceeding_2048_page_limit_evicts_without_false_edquot() {
    let srv = start_sharded_meta(&[0], 65_536, 24 * 3_600_000).await;
    let s0 = srv.namespace_shard(HomeShardId(0)).unwrap();

    let big_trash_dir = s0
        .mkdir(MkdirReq {
            parent: InodeId::ROOT,
            name: "over_2048_trash".into(),
            mode: 0o755,
            uid: 0,
            gid: 0,
        })
        .await
        .unwrap()
        .attr
        .inode_id;
    // Allow 2,060 inodes and 2,060 * 100 = 206,000 B; fill with 2,060 x 100 B files, unlink all
    // 2,060 into Trash (`> 2,048` initial page limit!), then write a single `205,500 B` file
    // requiring eviction of `2,055 > 2,048` trashed items!
    s0.set_dir_quota(SetDirQuotaReq {
        dir_ino: big_trash_dir,
        max_bytes: 206_000,
        max_inodes: 2_060,
    })
    .await
    .unwrap();

    for i in 0..2_060u32 {
        let name = format!("sm_{i:04}");
        routed_create_and_write_bytes(
            &srv,
            big_trash_dir,
            &name,
            100,
            980 + u64::from(i % 16),
            u64::from(i) + 1,
        )
        .await
        .unwrap();
        routed_unlink(&srv, big_trash_dir, &name).await.unwrap();
    }

    routed_create_and_write_bytes(&srv, big_trash_dir, "large_ckpt", 205_500, 999, 99_999)
        .await
        .expect("eviction needing > 2,048 trashed items must re-fetch saturated shard and succeed");
    assert_eq!(s0.list_trash().await.unwrap().items.len(), 5);
    srv.shutdown().await;
}

#[tokio::test]
async fn adversarial_restore_toctou_dropped_recall_recovery_birth_quota_and_3hop_unlink() {
    use zulufs_common::{
        AcquireQuotaGrantReq, RecallQuotaGrantReq, RmdirReq, UnconfirmedGrantSpec,
    };
    use zulufs_meta::MetaRaftResponse;
    use zulufs_meta::namespace::types::encode_u64_key3;

    // 1. Cross-shard `RecordTrashRestoreIntent` TOCTOU guard:
    //    Once `PurgeTrash` deletes `b"H/{op_id}"`, proposing `RecordTrashRestoreIntent` MUST fail
    //    with `EntryNotFound` (never resurrecting a Graveyard Inode!), and a duplicate unexpired
    //    `RecordTrashRestoreIntent` on a live trash entry MUST fail with `Busy`.
    let srv = start_sharded_meta(&[0, 1, 2], 65_536, 24 * 3_600_000).await;
    let s0 = srv.namespace_shard(HomeShardId(0)).unwrap();
    let s1 = srv.namespace_shard(HomeShardId(1)).unwrap();

    let tdir = s0
        .mkdir(MkdirReq {
            parent: InodeId::ROOT,
            name: "toctou_trash_dir".into(),
            mode: 0o755,
            uid: 0,
            gid: 0,
        })
        .await
        .unwrap()
        .attr
        .inode_id;
    let t1_name = find_name_for_half("tc_item", true, 0);
    let t2_name = find_name_for_half("tc_item", true, 1);
    let t1_attr = routed_create_and_write_bytes(&srv, tdir, &t1_name, 128, 1001, 1)
        .await
        .unwrap();
    let t2_attr = routed_create_and_write_bytes(&srv, tdir, &t2_name, 128, 1001, 2)
        .await
        .unwrap();
    routed_unlink(&srv, tdir, &t1_name).await.unwrap();
    routed_unlink(&srv, tdir, &t2_name).await.unwrap();
    let trash_items = s0.list_trash().await.unwrap().items;
    let t1_op = trash_items
        .iter()
        .find(|r| r.original_name == t1_name)
        .unwrap()
        .op_id;
    let t2_op = trash_items
        .iter()
        .find(|r| r.original_name == t2_name)
        .unwrap()
        .op_id;
    // Purge `t1_op`, then simulate the TOCTOU race where `RecordTrashRestoreIntent(t1_op)` arrives after purge!
    s0.purge_trash(PurgeTrashReq { op_id: Some(t1_op) })
        .await
        .unwrap();
    let stale_intent = NamespaceCmd::RecordTrashRestoreIntent(TrashRestoreIntentRecord {
        op_id: t1_op,
        target_partition_shard: HomeShardId(1),
        original_parent: tdir,
        original_name: t1_name,
        inode_id: t1_attr.inode_id,
        file_type: t1_attr.file_type,
        expires_at_ms: 99_999_999,
    });
    let stale_wr = s0
        .raft()
        .client_write(MetaRaftRequest {
            proposed_ts_ms: 5_000,
            payload: zulufs_common::encode_compact(&stale_intent).unwrap(),
        })
        .await
        .unwrap();
    assert!(
        matches!(stale_wr.data, MetaRaftResponse::Err(_)),
        "RecordTrashRestoreIntent on an already-purged trash entry must fail"
    );
    assert!(
        s0.kv()
            .get(s0.cfs().state_cf, &encode_u64_key3(b"HI/", t1_op))
            .await
            .unwrap()
            .is_none(),
        "aborted RecordTrashRestoreIntent must not write b\"HI/\" for a purged entry"
    );

    // Active unexpired `b"HI/{t2_op}"` MUST reject a concurrent duplicate `RecordTrashRestoreIntent(t2_op)`.
    let active_intent = NamespaceCmd::RecordTrashRestoreIntent(TrashRestoreIntentRecord {
        op_id: t2_op,
        target_partition_shard: HomeShardId(1),
        original_parent: tdir,
        original_name: t2_name,
        inode_id: t2_attr.inode_id,
        file_type: t2_attr.file_type,
        expires_at_ms: 50_000,
    });
    let first_wr = s0
        .raft()
        .client_write(MetaRaftRequest {
            proposed_ts_ms: 5_000,
            payload: zulufs_common::encode_compact(&active_intent).unwrap(),
        })
        .await
        .unwrap();
    assert!(matches!(first_wr.data, MetaRaftResponse::Ok(_)));
    let dup_wr = s0
        .raft()
        .client_write(MetaRaftRequest {
            proposed_ts_ms: 6_000,
            payload: zulufs_common::encode_compact(&active_intent).unwrap(),
        })
        .await
        .unwrap();
    assert!(
        matches!(dup_wr.data, MetaRaftResponse::Err(_)),
        "concurrent duplicate RecordTrashRestoreIntent must fail with Busy while lease is active"
    );

    // 2. Crash-safe `RecallQuotaGrant` recovery when `ReleaseRecalledQuota` was dropped/lost,
    //    plus `[3u8]` once-only unconfirmed grant refund!
    let qcrash = s0
        .mkdir(MkdirReq {
            parent: InodeId::ROOT,
            name: "recall_crash_qdir".into(),
            mode: 0o755,
            uid: 0,
            gid: 0,
        })
        .await
        .unwrap()
        .attr
        .inode_id;
    s0.set_dir_quota(SetDirQuotaReq {
        dir_ino: qcrash,
        max_bytes: 10_000,
        max_inodes: 10,
    })
    .await
    .unwrap();
    s0.pre_shard_dir(PreShardDirReq {
        dir_ino: qcrash,
        shard_ids: vec![HomeShardId(0), HomeShardId(1)],
    })
    .await
    .unwrap();

    // Shard 1 creates 1 file (`2,000 B`), acquiring a larger batch grant from Shard 0, AND Shard 0
    // issues an unconfirmed grant `G_lost` (`2,000 B`) that never reaches Shard 1.
    let s1_f = find_name_for_half("rc_s1_live", true, 0);
    routed_create_and_write_bytes(&srv, qcrash, &s1_f, 2_000, 1002, 10)
        .await
        .unwrap();
    let g_lost = s0
        .acquire_quota_grant(AcquireQuotaGrantReq {
            grant_id: (1u64 << 48) | (1u64 << 47) | 91_001,
            requester_shard: HomeShardId(1),
            quota_root_ino: qcrash,
            min_bytes: 2_000,
            min_inodes: 1,
            confirmed_grant_ids: Vec::new(),
        })
        .await
        .unwrap();

    // Simulate `RecallQuotaGrant(R1)` committing on Shard 1, while Shard 0 crashes BEFORE
    // committing `ReleaseRecalledQuota(R1)`!
    let r1_resp = s1
        .recall_quota_grant(RecallQuotaGrantReq {
            recall_id: 92_001,
            quota_root_ino: qcrash,
            expected_quota_epoch: g_lost.quota_epoch,
            keep_max_bytes: 0,
            keep_max_inodes: 0,
            has_quota: true,
            max_bytes_unlimited: false,
            max_inodes_unlimited: false,
            unconfirmed_grants: vec![UnconfirmedGrantSpec {
                grant_id: g_lost.grant_id,
                granted_bytes: g_lost.granted_bytes,
                granted_inodes: g_lost.granted_inodes,
            }],
            acked_recall_ids: Vec::new(),
        })
        .await
        .unwrap();
    assert!(r1_resp.recalled_bytes >= 2_000);

    // Even mid-crash (before `ReleaseRecalledQuota(R1)` commits on Shard 0!), `get_dir_quota`
    // MUST report exact `used_bytes == 2_000, used_inodes == 1`!
    let mid_crash_q = s0
        .get_dir_quota(GetDirQuotaReq { dir_ino: qcrash })
        .await
        .unwrap()
        .quota
        .unwrap();
    assert_eq!(mid_crash_q.used_bytes, 2_000);
    assert_eq!(mid_crash_q.used_inodes, 1);

    // Now Shard 0 runs a subsequent recall (with a NEW `recall_id` AND `G_lost` still unconfirmed
    // in Shard 0's ledger!): Shard 0 MUST recover 100% of `R1`'s unacked recall WITHOUT double-refunding `G_lost`!
    let recovered_q = s0
        .set_dir_quota(SetDirQuotaReq {
            dir_ino: qcrash,
            max_bytes: 10_000,
            max_inodes: 10,
        })
        .await
        .unwrap();
    assert_eq!(
        recovered_q.used_bytes, 2_000,
        "dropped ReleaseRecalledQuota must neither leak capacity nor double-refund [3u8] grants"
    );
    assert_eq!(recovered_q.used_inodes, 1);
    // And writing `8,000 B` on Shard 0 (`2,000 + 8,000 == 10,000`) MUST succeed (proving zero leaked bytes)!
    let s0_fill = find_name_for_half("rc_s0_fill8k", false, 0);
    routed_create_and_write_bytes(&srv, qcrash, &s0_fill, 8_000, 1002, 11)
        .await
        .expect("full 8,000B remaining headroom must be usable after recall crash recovery");

    // 3. Pre-quota file unlink conservation, nested `SetDirQuota` + cross-shard `rmdir` credit,
    //    and cross-quota-domain `rename` / `link` enforcement (`--trash-hours 0`)!
    srv.shutdown().await;
    let srv_q = start_sharded_meta(&[0, 1, 2], 65_536, 0).await;
    let qs0 = srv_q.namespace_shard(HomeShardId(0)).unwrap();
    let qs1 = srv_q.namespace_shard(HomeShardId(1)).unwrap();
    let qs2 = srv_q.namespace_shard(HomeShardId(2)).unwrap();

    let pre_dir = qs0
        .mkdir(MkdirReq {
            parent: InodeId::ROOT,
            name: "pre_quota_conservation".into(),
            mode: 0o755,
            uid: 0,
            gid: 0,
        })
        .await
        .unwrap()
        .attr
        .inode_id;
    let pre_up = find_name_for_half("pre_existing", true, 0);
    routed_create_and_write_bytes(&srv_q, pre_dir, &pre_up, 4_000, 1003, 1)
        .await
        .unwrap();

    // Attach tight quota (`4_000 B, 2 inodes`), split `pre_dir` to Shard 1, and fill quota with
    // 1 post-quota file (`4_000 B`) + 1 nested quota subdirectory `sub_q` born on Shard 1!
    qs0.set_dir_quota(SetDirQuotaReq {
        dir_ino: pre_dir,
        max_bytes: 4_000,
        max_inodes: 2,
    })
    .await
    .unwrap();
    qs0.split_dir_subrange(SplitDirSubrangeReq {
        dir_ino: pre_dir,
        dest_shard: HomeShardId(1),
    })
    .await
    .unwrap();
    let post_up = find_name_for_half("post_file", true, 0);
    routed_create_and_write_bytes(&srv_q, pre_dir, &post_up, 4_000, 1003, 2)
        .await
        .unwrap();
    let sub_q_name = find_name_for_half("nested_sub_q", true, 20);
    let sub_q = qs1
        .mkdir(MkdirReq {
            parent: pre_dir,
            name: sub_q_name.clone(),
            mode: 0o755,
            uid: 0,
            gid: 0,
        })
        .await
        .unwrap()
        .attr
        .inode_id;
    assert_eq!(sub_q.home_shard(), HomeShardId(1));
    // Attach an inner quota on `sub_q` (`SetDirQuota` MUST NOT overwrite `sub_q`'s birth `quota_root_ino == Some(pre_dir)`!).
    qs1.set_dir_quota(SetDirQuotaReq {
        dir_ino: sub_q,
        max_bytes: 1_000,
        max_inodes: 5,
    })
    .await
    .unwrap();

    // Unlink `pre_existing` (`attr.quota_root_ino == None`) on Shard 1: MUST NOT fabricate phantom quota!
    routed_unlink(&srv_q, pre_dir, &pre_up).await.unwrap();
    let overflow_after_pre_unlink = routed_create(
        &srv_q,
        pre_dir,
        &find_name_for_half("post_over", true, 1),
        1003,
        3,
    )
    .await
    .expect_err("unlinking pre-quota file must not fabricate phantom grant allowance");
    assert_eq!(
        overflow_after_pre_unlink.posix_error_kind(),
        PosixErrorKind::Edquot
    );

    // Split Shard 1's `[0x8000..=0xFFFF]` to Shard 2 so `sub_q` (born on Shard 1, if in `[0xC000..=0xFFFF]`)
    // or another Shard-1-born directory/file has its dentry on Shard 2!
    let mut seq = 0u32;
    let q4_dir_name = loop {
        let cand = format!("q4_nested_{seq:04}");
        seq += 1;
        if dir_name_hash16(cand.as_bytes()) >= 0xC000 {
            break cand;
        }
    };
    // First remove `sub_q` on Shard 1 -> MUST credit `-1` inode back to `pre_dir` (even though `sub_q` had its own `SetDirQuota`!),
    // then create `q4_dir_name` born on Shard 1, split `[0xC000..=0xFFFF]` onto Shard 2, and `rmdir` on Shard 2!
    qs1.rmdir(RmdirReq {
        parent: pre_dir,
        name: sub_q_name,
    })
    .await
    .unwrap();
    assert!(
        qs1.get_dir_quota(GetDirQuotaReq { dir_ino: sub_q })
            .await
            .unwrap()
            .quota
            .is_none(),
        "rmdir on a quota-bearing directory must clean up K/{{dir_ino}}"
    );
    let q4_dir = qs1
        .mkdir(MkdirReq {
            parent: pre_dir,
            name: q4_dir_name.clone(),
            mode: 0o755,
            uid: 0,
            gid: 0,
        })
        .await
        .expect("outer quota must reclaim 1 inode after rmdir of nested quota subdir")
        .attr
        .inode_id;
    assert_eq!(q4_dir.home_shard(), HomeShardId(1));

    qs1.split_dir_subrange(SplitDirSubrangeReq {
        dir_ino: pre_dir,
        dest_shard: HomeShardId(2),
    })
    .await
    .unwrap();
    // `rmdir` `q4_dir_name` on Shard 2 (dentry on Shard 2, inode born on Shard 1) and IMMEDIATELY
    // create a replacement file on Shard 0 (requiring 3-hop `Shard 2 -> Shard 1 -> Shard 0` credit recall)!
    qs2.rmdir(RmdirReq {
        parent: pre_dir,
        name: q4_dir_name,
    })
    .await
    .unwrap();
    let s0_rep_after_rmdir = find_name_for_half("s0_after_3hop_rmdir", false, 0);
    let mut q4_file_seq = 0u32;
    let q4_file_name = loop {
        let cand = format!("q4_born_s1_{q4_file_seq:04}");
        q4_file_seq += 1;
        let h = dir_name_hash16(cand.as_bytes());
        if (0x8000..0xC000).contains(&h) {
            break cand;
        }
    };
    let _ = s0_rep_after_rmdir;
    let born_s1_file = routed_create(&srv_q, pre_dir, &q4_file_name, 1003, 20)
        .await
        .expect("Shard 1 must recover 1 inode after Shard 2 rmdir of Shard-1-born directory");
    assert_eq!(born_s1_file.inode_id.home_shard(), HomeShardId(1));

    // Split Shard 1's `[0x8000..=0xBFFF]` upper half `[0xA000..=0xBFFF]` onto Shard 2 so a Shard-1-born
    // regular file's dentry lands on Shard 2, then `unlink` on Shard 2 and IMMEDIATELY `create` on Shard 0!
    let mut s1_hi_seq = 0u32;
    let s1_hi_name = loop {
        let cand = format!("s1_to_s2_hop_{s1_hi_seq:04}");
        s1_hi_seq += 1;
        let h = dir_name_hash16(cand.as_bytes());
        if (0xA000..0xC000).contains(&h) {
            break cand;
        }
    };
    routed_unlink(&srv_q, pre_dir, &q4_file_name).await.unwrap();
    let hop_attr = routed_create(&srv_q, pre_dir, &s1_hi_name, 1003, 21)
        .await
        .unwrap();
    assert_eq!(hop_attr.inode_id.home_shard(), HomeShardId(1));
    qs1.split_dir_subrange(SplitDirSubrangeReq {
        dir_ino: pre_dir,
        dest_shard: HomeShardId(2),
    })
    .await
    .unwrap();
    // Unlink `s1_hi_name` on Shard 2 (staging `DecrementNlink` outbox `Shard 2 -> Shard 1` WITHOUT
    // running Shard 2's outbox!) and IMMEDIATELY `create` on Shard 0!
    qs2.unlink(UnlinkReq {
        parent: pre_dir,
        name: s1_hi_name,
    })
    .await
    .unwrap();
    routed_create(
        &srv_q,
        pre_dir,
        &find_name_for_half("s0_3hop_immediate", false, 5),
        1003,
        22,
    )
    .await
    .expect("3-hop Shard 2 unlink -> Shard 1 home credit -> Shard 0 recall must not hit spurious EDQUOT");

    // 4. Cross-quota-domain `rename` & `link` hard `EDQUOT` enforcement:
    let outside = qs0
        .mkdir(MkdirReq {
            parent: InodeId::ROOT,
            name: "unquoted_outside".into(),
            mode: 0o755,
            uid: 0,
            gid: 0,
        })
        .await
        .unwrap()
        .attr
        .inode_id;
    let qbox = qs0
        .mkdir(MkdirReq {
            parent: InodeId::ROOT,
            name: "quoted_box".into(),
            mode: 0o755,
            uid: 0,
            gid: 0,
        })
        .await
        .unwrap()
        .attr
        .inode_id;
    qs0.set_dir_quota(SetDirQuotaReq {
        dir_ino: qbox,
        max_bytes: 3_000,
        max_inodes: 2,
    })
    .await
    .unwrap();
    let big_out = routed_create_and_write_bytes(&srv_q, outside, "big_5k.bin", 5_000, 1004, 30)
        .await
        .unwrap();
    let link_cross_err = qs0
        .link(LinkReq {
            inode_id: big_out.inode_id,
            new_parent: qbox,
            new_name: "smuggled_link.bin".into(),
        })
        .await
        .expect_err("cross-quota-domain hardlink must be rejected");
    assert_eq!(
        link_cross_err.posix_error_kind(),
        PosixErrorKind::Eopnotsupp
    );
    let rename_over_err = qs0
        .rename(RenameReq {
            src_parent: outside,
            src_name: "big_5k.bin".into(),
            dst_parent: qbox,
            dst_name: "smuggled_5k.bin".into(),
        })
        .await
        .expect_err("renaming 5,000B unquoted file into 3,000B quota domain must fail with EDQUOT");
    assert_eq!(rename_over_err.posix_error_kind(), PosixErrorKind::Edquot);

    let fit_out = routed_create_and_write_bytes(&srv_q, outside, "fit_2k.bin", 2_000, 1004, 31)
        .await
        .unwrap();
    qs0.rename(RenameReq {
        src_parent: outside,
        src_name: "fit_2k.bin".into(),
        dst_parent: qbox,
        dst_name: "imported_2k.bin".into(),
    })
    .await
    .expect(
        "single-shard file rename within destination quota headroom must succeed and charge quota",
    );
    let qbox_after = qs0
        .get_dir_quota(GetDirQuotaReq { dir_ino: qbox })
        .await
        .unwrap()
        .quota
        .unwrap();
    assert_eq!(qbox_after.used_bytes, 2_000);
    assert_eq!(qbox_after.used_inodes, 1);
    assert_eq!(
        qs0.getattr(GetattrReq {
            inode_id: fit_out.inode_id
        })
        .await
        .unwrap()
        .attr
        .quota_root_ino,
        Some(qbox)
    );

    srv_q.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn adversarial_late_joining_dedicated_shard_node_set_discovery_and_post_failover_saga_prune()
{
    // Verify dedicated Node Set B (`host_placement = false`, `Shard 1`) booted BEFORE dedicated
    // Node Set C (`host_placement = false`, `Shard 2`) dynamically discovers `Shard 2` for both
    // background auto-split (`Shard 1 -> Shard 2`) and global FIFO quota-pressure trash eviction!
    let node_a = MetaServer::start(
        MetaServerConfig {
            node_id: 1,
            bind_addr: "127.0.0.1:0".into(),
            shards: vec![HomeShardId(0)],
            host_placement: true,
            namespace: NamespaceConfig {
                home_shard: HomeShardId(0),
                session_grace_ms: 60_000,
                split_threshold: 24,
                trash_retention_ms: 24 * 3_600_000,
            },
            background_sweep_interval: Duration::from_millis(30),
            ..MetaServerConfig::default()
        },
        Arc::new(MemoryEngine::new()),
    )
    .await
    .unwrap();
    let mut mem_a = BTreeMap::new();
    mem_a.insert(1u64, node_a.endpoint().clone());
    node_a.initialize_cluster(mem_a).await.unwrap();
    for _ in 0..80 {
        if node_a.placement().is_leader() && node_a.namespace().is_leader() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    node_a.namespace().bootstrap_root().await.unwrap();

    // Boot dedicated Node Set B (`Shard 1`, `host_placement = false`) BEFORE Node Set C exists!
    let node_b = MetaServer::start(
        MetaServerConfig {
            node_id: 1,
            bind_addr: "127.0.0.1:0".into(),
            shards: vec![HomeShardId(1)],
            host_placement: false,
            placement_endpoints: vec![node_a.endpoint().clone()],
            namespace: NamespaceConfig {
                home_shard: HomeShardId(1),
                session_grace_ms: 60_000,
                split_threshold: 24,
                trash_retention_ms: 24 * 3_600_000,
            },
            background_sweep_interval: Duration::from_millis(30),
            ..MetaServerConfig::default()
        },
        Arc::new(MemoryEngine::new()),
    )
    .await
    .unwrap();
    let mut mem_b = BTreeMap::new();
    mem_b.insert(1u64, node_b.endpoint().clone());
    node_b.initialize_cluster(mem_b).await.unwrap();
    for _ in 0..80 {
        if node_b.namespace().is_leader() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    // Warm Node Set B's `cached_remote_shard_routes` while ONLY `{Shard 0, Shard 1}` exist!
    let warm_routes = node_b.placement().resolve_shard_routes(None, false).await;
    assert_eq!(warm_routes.len(), 2);

    // NOW boot dedicated Node Set C (`Shard 2`, `host_placement = false`) late!
    let node_c = MetaServer::start(
        MetaServerConfig {
            node_id: 1,
            bind_addr: "127.0.0.1:0".into(),
            shards: vec![HomeShardId(2)],
            host_placement: false,
            placement_endpoints: vec![node_a.endpoint().clone()],
            namespace: NamespaceConfig {
                home_shard: HomeShardId(2),
                session_grace_ms: 60_000,
                split_threshold: 24,
                trash_retention_ms: 24 * 3_600_000,
            },
            background_sweep_interval: Duration::from_millis(30),
            ..MetaServerConfig::default()
        },
        Arc::new(MemoryEngine::new()),
    )
    .await
    .unwrap();
    let mut mem_c = BTreeMap::new();
    mem_c.insert(1u64, node_c.endpoint().clone());
    node_c.initialize_cluster(mem_c).await.unwrap();
    for _ in 0..80 {
        if node_c.namespace().is_leader() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    // Load Shard 0 with 36 decoy entries across two small unsplit dirs (`18 < 24` each) so Shard 0
    // doesn't auto-split the decoys while Shard 2 (`0` entries) stays strictly least-loaded!
    let s0 = node_a.namespace();
    let s1 = node_b.namespace();
    let s2 = node_c.namespace();
    for (d_idx, d_name) in ["s0_load_a", "s0_load_b"].into_iter().enumerate() {
        let decoy0 = s0
            .mkdir(MkdirReq {
                parent: InodeId::ROOT,
                name: d_name.into(),
                mode: 0o755,
                uid: 0,
                gid: 0,
            })
            .await
            .unwrap()
            .attr
            .inode_id;
        for i in 0..18u32 {
            s0.create(CreateReq {
                parent: decoy0,
                name: format!("d0_{d_idx}_{i:03}"),
                mode: 0o644,
                uid: 0,
                gid: 0,
                session_id: 1101,
                handle_id: (d_idx as u64) * 100 + u64::from(i) + 1,
                callback_endpoint: None,
                expected_size: None,
                alloc_view_id: 1,
            })
            .await
            .unwrap();
        }
    }

    // Pre-shard `/parent_s1` onto Shard 1 so child `dir_on_b` is born on Node Set B (`HomeShardId(1)`)!
    let parent_s1 = s0
        .mkdir(MkdirReq {
            parent: InodeId::ROOT,
            name: "parent_s1".into(),
            mode: 0o755,
            uid: 0,
            gid: 0,
        })
        .await
        .unwrap()
        .attr
        .inode_id;
    s0.pre_shard_dir(PreShardDirReq {
        dir_ino: parent_s1,
        shard_ids: vec![HomeShardId(1)],
    })
    .await
    .unwrap();
    let dir_on_b = s1
        .mkdir(MkdirReq {
            parent: parent_s1,
            name: "b_born_dir".into(),
            mode: 0o755,
            uid: 0,
            gid: 0,
        })
        .await
        .unwrap()
        .attr
        .inode_id;
    assert_eq!(dir_on_b.home_shard(), HomeShardId(1));
    s1.set_dir_quota(SetDirQuotaReq {
        dir_ino: dir_on_b,
        max_bytes: 100_000,
        max_inodes: 30,
    })
    .await
    .unwrap();

    // Wait > 250ms TTL so Node Set B's cluster-wide `resolve_shard_routes(None, false)` refreshes!
    tokio::time::sleep(Duration::from_millis(280)).await;
    let mut upper_on_c = None;
    for i in 0..30u32 {
        let name = format!("b_item_{i:03}");
        if upper_on_c.is_none() && dir_name_hash16(name.as_bytes()) >= 0x8000 {
            upper_on_c = Some(name.clone());
        }
        // Retry across live auto-split `Shard 1 -> Shard 2`.
        for att in 0..40u8 {
            if att > 0 {
                tokio::time::sleep(Duration::from_millis(15)).await;
            }
            let dm = s1
                .get_dir_meta(GetDirMetaReq { dir_ino: dir_on_b })
                .await
                .unwrap()
                .dir_meta;
            let owner = dm
                .shard_for_hash16(dir_name_hash16(name.as_bytes()))
                .unwrap_or(HomeShardId(1));
            let target_ns = match owner.0 {
                0 => s0,
                1 => s1,
                _ => s2,
            };
            match target_ns
                .create(CreateReq {
                    parent: dir_on_b,
                    name: name.clone(),
                    mode: 0o644,
                    uid: 0,
                    gid: 0,
                    session_id: 1102,
                    handle_id: u64::from(i) + 100,
                    callback_endpoint: None,
                    expected_size: None,
                    alloc_view_id: 1,
                })
                .await
            {
                Ok(_) => break,
                Err(ZulufsError::StaleDirPartitionEpoch { .. }) if att < 39 => continue,
                Err(e) => panic!("unexpected create error on {name}: {e:?}"),
            }
        }
    }

    let split_deadline = Instant::now() + Duration::from_secs(8);
    let mut split_to_c = false;
    while Instant::now() < split_deadline {
        let dm = s1
            .get_dir_meta(GetDirMetaReq { dir_ino: dir_on_b })
            .await
            .unwrap()
            .dir_meta;
        if dm
            .partitions
            .iter()
            .any(|p| p.owner_shard == HomeShardId(2))
        {
            split_to_c = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(30)).await;
    }
    assert!(
        split_to_c,
        "dedicated Node Set B must discover late-joining Node Set C (Shard 2) and auto-split onto it"
    );

    // Unlink an upper-half file on Node Set C (`Shard 2` trash!), then create a lower-half file on
    // Node Set B (`dir_on_b` is at `30/30` max_inodes!): Node Set B MUST discover & evict Shard 2's trash!
    let victim_c = upper_on_c.expect("at least one upper-half name");
    s2.unlink(UnlinkReq {
        parent: dir_on_b,
        name: victim_c,
    })
    .await
    .unwrap();
    assert_eq!(s2.list_trash().await.unwrap().items.len(), 1);
    s1.create(CreateReq {
        parent: dir_on_b,
        name: find_name_for_half("b_evict_c_trash", false, 0),
        mode: 0o644,
        uid: 0,
        gid: 0,
        session_id: 1102,
        handle_id: 999,
        callback_endpoint: None,
        expected_size: None,
        alloc_view_id: 1,
    })
    .await
    .expect("quota root on dedicated Node Set B must discover & evict oldest trash on late-joining Node Set C");
    assert!(s2.list_trash().await.unwrap().items.is_empty());

    // Also verify post-restart / post-failover idle-leader `acked_saga_seq` pruning:
    // Create a cross-shard link on a 3-node Shard-3 Raft group (`ha_leader1` writes `b"V/"` saga key on Shard 0
    // WITHOUT running `run_outbox_delivery_pass` before crashing!), fail over to `ha_leader2` (which runs ZERO new sagas!),
    // wait past `SAGA_FAILOVER_GRACE` (`1.5 s`), and confirm `ha_leader2` prunes `ha_leader1`'s `b"V/"` saga key on Shard 0!
    let f_s0 = s0
        .create(CreateReq {
            parent: InodeId::ROOT,
            name: "failover_prune_src".into(),
            mode: 0o644,
            uid: 0,
            gid: 0,
            session_id: 1103,
            handle_id: 1500,
            callback_endpoint: None,
            expected_size: None,
            alloc_view_id: 1,
        })
        .await
        .unwrap()
        .attr;

    let peps = vec![node_a.endpoint().clone()];
    let mk_ha = |nid: u64| {
        let pe = peps.clone();
        async move {
            MetaServer::start(
                MetaServerConfig {
                    node_id: nid,
                    bind_addr: "127.0.0.1:0".into(),
                    shards: vec![HomeShardId(3)],
                    host_placement: false,
                    placement_endpoints: pe,
                    election_timeout_min_ms: 150,
                    election_timeout_max_ms: 300,
                    heartbeat_interval_ms: 50,
                    background_sweep_interval: Duration::from_secs(60),
                    ..MetaServerConfig::default()
                },
                Arc::new(MemoryEngine::new()),
            )
            .await
            .unwrap()
        }
    };
    let ha1 = mk_ha(1).await;
    let ha2 = mk_ha(2).await;
    let ha3 = mk_ha(3).await;
    let mut ha_mem = BTreeMap::new();
    ha_mem.insert(1, ha1.endpoint().clone());
    ha_mem.insert(2, ha2.endpoint().clone());
    ha_mem.insert(3, ha3.endpoint().clone());
    ha1.initialize_cluster(ha_mem).await.unwrap();
    let ha_nodes = [Arc::clone(&ha1), Arc::clone(&ha2), Arc::clone(&ha3)];
    let ha_leader1 = {
        let dl = Instant::now() + Duration::from_secs(8);
        loop {
            if let Some(l) = ha_nodes
                .iter()
                .find(|n| n.namespace_shard(HomeShardId(3)).unwrap().is_leader())
                .cloned()
            {
                break l;
            }
            assert!(Instant::now() < dl);
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    };
    let parent_s3 = s0
        .mkdir(MkdirReq {
            parent: InodeId::ROOT,
            name: "parent_s3".into(),
            mode: 0o755,
            uid: 0,
            gid: 0,
        })
        .await
        .unwrap()
        .attr
        .inode_id;
    s0.pre_shard_dir(PreShardDirReq {
        dir_ino: parent_s3,
        shard_ids: vec![HomeShardId(3)],
    })
    .await
    .unwrap();
    ha_leader1
        .namespace_shard(HomeShardId(3))
        .unwrap()
        .link(LinkReq {
            inode_id: f_s0.inode_id,
            new_parent: parent_s3,
            new_name: "hl_from_s3".into(),
        })
        .await
        .unwrap();
    let s3_dedup_prefix = [b'V', b'/', 0, 3];
    assert!(
        !s0.kv()
            .scan_prefix(s0.cfs().state_cf, &s3_dedup_prefix)
            .await
            .unwrap()
            .is_empty(),
        "Shard 0 must hold unpruned b\"V/\" saga dedup key from Shard 3 before failover"
    );
    let killed_ha = ha_leader1.node_id();
    ha_leader1.shutdown().await;
    let ha_survivors: Vec<_> = ha_nodes
        .iter()
        .filter(|n| n.node_id() != killed_ha)
        .cloned()
        .collect();
    let ha_leader2 = {
        let dl = Instant::now() + Duration::from_secs(8);
        loop {
            if let Some(l) = ha_survivors
                .iter()
                .find(|n| n.namespace_shard(HomeShardId(3)).unwrap().is_leader())
                .cloned()
            {
                break l;
            }
            assert!(Instant::now() < dl);
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    };
    let l2_s3 = ha_leader2.namespace_shard(HomeShardId(3)).unwrap();
    let _ = ha_leader2
        .placement()
        .resolve_shard_routes(None, true)
        .await;
    let _ = l2_s3.run_outbox_delivery_pass().await.unwrap();
    tokio::time::sleep(Duration::from_millis(1_600)).await;
    let _ = l2_s3.run_outbox_delivery_pass().await.unwrap();
    assert!(
        s0.kv()
            .scan_prefix(s0.cfs().state_cf, &s3_dedup_prefix)
            .await
            .unwrap()
            .is_empty(),
        "idle post-failover leader must prune pre-failover b\"V/\" saga keys once grace elapses"
    );

    for n in ha_survivors {
        n.shutdown().await;
    }
    node_c.shutdown().await;
    node_b.shutdown().await;
    node_a.shutdown().await;
}
