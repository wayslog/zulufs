//! Issue #17 integration tests covering:
//! 1. Automatic `65,536`-entry `Directory Partition` background half-split to the least-loaded
//!    `Namespace Group` without foreground `create` errors (`ADR-0008`, `ADR-0013`).
//! 2. Adaptive cross-shard `Quota Grant` batching, `< 10%` headroom step-down, idle grant recall,
//!    and strict hard `EDQUOT` enforcement with zero overdraft (`ADR-0016`).
//! 3. Timestamp-indexed `Trash Entry` retention (`0` unexpired scans in `apply_purge_trash`),
//!    post-split cross-shard `restore_trash`, and FIFO quota-pressure `Trash Entry` -> `Graveyard Inode`
//!    eviction for rotating Checkpoint workloads (`ADR-0009`, `ADR-0016`).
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

fn strip_auth_envelope<'a>(hdr: &zulufs_common::WireFrameHeader, payload: &'a [u8]) -> &'a [u8] {
    if (hdr.flags & zulufs_common::WIRE_FLAG_HAS_AUTH_ENVELOPE) != 0
        && payload.len() >= zulufs_common::CONTROL_AUTH_ENVELOPE_LEN
    {
        &payload[zulufs_common::CONTROL_AUTH_ENVELOPE_LEN..]
    } else {
        payload
    }
}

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

    // Release the temporary hold and trigger the 2-page auto-split (`1,024` + `226` entries) onto
    // Shard 1, which then cascades `[0xC000..=0xFFFF]` onto Shard 2!
    s0.raft()
        .client_write(MetaRaftRequest {
            proposed_ts_ms: u64::MAX / 2,
            payload: zulufs_common::encode_compact(&NamespaceCmd::ExpireSplitFreeze {
                dir_ino: burst_dir,
            })
            .unwrap(),
        })
        .await
        .unwrap();
    let _ = s0.run_outbox_delivery_pass().await.unwrap();
    let _ = s0.run_auto_split_pass().await.unwrap();

    let cascade_deadline = Instant::now() + Duration::from_secs(8);
    while Instant::now() < cascade_deadline {
        let _ = s0.run_auto_split_pass().await;
        let _ = s1.run_auto_split_pass().await;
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
        intent_id: 0,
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
            intent_id: 0,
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
        intent_id: 0,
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
        intent_id: 0,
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

/// Regression test for Review Blocking 1 & Additional Finding 6B:
/// 1. `apply_set_dir_quota` persists `SetPartitionQuotaRoot` inside the same Raft `Cross-Shard Outbox`
///    transaction (`b"U/"`), `NamespaceService::set_dir_quota` surfaces errors when a remote shard is
///    unreachable (never silently swallowing!), and background `run_outbox_delivery_pass` +
///    `run_quota_epoch_sync_pass` converge `QuotaRootLedger.synced_epoch_by_shard` once recovered.
/// 2. `bounded <-> unlimited` quota switches maintain exact `get_dir_quota` conservation BOTH before
///    and after compensatory remote grant recall.
/// 3. `SetDirQuota` concurrent with `FreezeSubrange` -> `InstallPartitionEntries(quota_root_ino: None)` ->
///    `CommitPartitionSplit` (including cascading 3-shard `UpdateDirPartitionTable`) durably propagates
///    `quota_root_ino` to `dest_shard` and enforces hard `EDQUOT`.
/// 4. `QuotaRootLedger.issued_grants` evicts in true FIFO order (`issued_grant_order`) preferring
///    confirmed grants rather than `BTreeMap::pop_first()` on shard-prefixed `grant_id`s.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn set_dir_quota_durable_outbox_concurrent_split_bounded_unlimited_switch_and_fifo_issued_grants()
 {
    use zulufs_common::{
        AcquireQuotaGrantReq, CommitPartitionSplitReq, DirectoryPartitionRange, FreezeSubrangeReq,
        InstallPartitionEntriesReq,
    };
    use zulufs_meta::MetaRaftResponse;
    use zulufs_meta::namespace::types::{
        PREFIX_QUOTA_LEDGER, QuotaRootLedger, encode_ino_key, encode_ino_key3,
    };

    // --- Part A: Unreachable remote shard during `set_dir_quota`, durable `b"U/"` outbox,
    //             `bounded <-> unlimited` conservation before & after recall, and background sync! ---
    let node0 = MetaServer::start(
        MetaServerConfig {
            node_id: 1,
            bind_addr: "127.0.0.1:0".into(),
            shards: vec![HomeShardId(0)],
            host_placement: true,
            // Long sweep interval so we can assert pre-recall vs post-recall states deterministically!
            background_sweep_interval: Duration::from_secs(60),
            ..MetaServerConfig::default()
        },
        Arc::new(MemoryEngine::new()),
    )
    .await
    .unwrap();
    let mut m0 = BTreeMap::new();
    m0.insert(1, node0.endpoint().clone());
    node0.initialize_cluster(m0).await.unwrap();
    while !node0.placement().is_leader()
        || !node0.namespace_shard(HomeShardId(0)).unwrap().is_leader()
    {
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let s0 = node0.namespace_shard(HomeShardId(0)).unwrap();
    s0.bootstrap_root().await.unwrap();
    node0
        .placement()
        .register_shard(zulufs_common::PlacementRegisterShardReq {
            shard_id: HomeShardId(0),
            endpoints: vec![node0.endpoint().as_str().to_owned()],
        })
        .await
        .unwrap();

    let node1 = MetaServer::start(
        MetaServerConfig {
            node_id: 1,
            bind_addr: "127.0.0.1:0".into(),
            shards: vec![HomeShardId(1)],
            host_placement: false,
            placement_endpoints: vec![node0.endpoint().clone()],
            background_sweep_interval: Duration::from_secs(60),
            ..MetaServerConfig::default()
        },
        Arc::new(MemoryEngine::new()),
    )
    .await
    .unwrap();
    let mut m1 = BTreeMap::new();
    m1.insert(1, node1.endpoint().clone());
    node1.initialize_cluster(m1).await.unwrap();
    while !node1.namespace_shard(HomeShardId(1)).unwrap().is_leader() {
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let s1 = node1.namespace_shard(HomeShardId(1)).unwrap();

    // 1) Create `qdir` on Shard 0, split `[0x8000..=0xFFFF]` to Shard 1 BEFORE attaching quota,
    //    then shut down Shard 1? First let's test `set_dir_quota` while Shard 1 is unreachable by
    //    temporarily registering a dead endpoint for Shard 1 in `PlacementGroup`!
    let qdir = s0
        .mkdir(MkdirReq {
            parent: InodeId::ROOT,
            name: "qdir_outbox_sync".into(),
            mode: 0o755,
            uid: 0,
            gid: 0,
        })
        .await
        .unwrap()
        .attr
        .inode_id;
    s0.split_dir_subrange(SplitDirSubrangeReq {
        dir_ino: qdir,
        dest_shard: HomeShardId(1),
    })
    .await
    .unwrap();
    assert_eq!(
        zulufs_common::decode_compact::<zulufs_common::DirMeta>(
            &node1
                .kv()
                .get(s1.cfs().state_cf, &encode_ino_key(b"D/", qdir))
                .await
                .unwrap()
                .unwrap()
        )
        .unwrap()
        .quota_root_ino,
        None
    );

    let dead_s1_addr = {
        let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let a = l.local_addr().unwrap().to_string();
        drop(l);
        a
    };
    node0
        .placement()
        .register_shard(zulufs_common::PlacementRegisterShardReq {
            shard_id: HomeShardId(1),
            endpoints: vec![dead_s1_addr],
        })
        .await
        .unwrap();

    // Calling `s0.set_dir_quota(max_bytes = 0 [unlimited], max_inodes = 10)` while Shard 1 is
    // unreachable MUST return `Err(...)` (never swallow!), while atomically persisting
    // `SetPartitionQuotaRoot` in `b"U/"` and tracking `synced_epoch_by_shard < quota_epoch`!
    let unreachable_err = s0
        .set_dir_quota(SetDirQuotaReq {
            dir_ino: qdir,
            max_bytes: 0,
            max_inodes: 10,
        })
        .await
        .expect_err("set_dir_quota must not swallow unreachable remote shard errors");
    assert!(matches!(unreachable_err, ZulufsError::TransportClosed(_)));

    let outbox_rows = node0
        .kv()
        .scan_prefix(s0.cfs().state_cf, PREFIX_OUTBOX)
        .await
        .unwrap();
    assert!(
        outbox_rows.iter().any(|(_k, v)| {
            zulufs_common::decode_compact::<CrossShardOutboxItem>(v).is_ok_and(|it| {
                it.target_shard == HomeShardId(1)
                    && it.op
                        == CrossShardOutboxOp::SetPartitionQuotaRoot {
                            dir_ino: qdir,
                            quota_root_ino: Some(qdir),
                        }
            })
        }),
        "apply_set_dir_quota must durably persist SetPartitionQuotaRoot in b\"U/\""
    );
    let ledger_raw = node0
        .kv()
        .get(s0.cfs().state_cf, &encode_ino_key3(b"KL/", qdir))
        .await
        .unwrap()
        .unwrap();
    let ledger_unrecalled: QuotaRootLedger = zulufs_common::decode_compact(&ledger_raw).unwrap();
    assert!(
        ledger_unrecalled
            .synced_epoch_by_shard
            .get(&HomeShardId(1))
            .copied()
            .unwrap_or(0)
            < ledger_unrecalled.quota_epoch
    );

    // Restore Shard 1's live route and run background compensatory passes (`run_outbox_delivery_pass`
    // + `run_quota_epoch_sync_pass`): Shard 1 MUST receive `quota_root_ino = Some(qdir)` and sync epoch!
    node0
        .placement()
        .register_shard(zulufs_common::PlacementRegisterShardReq {
            shard_id: HomeShardId(1),
            endpoints: vec![node1.endpoint().as_str().to_owned()],
        })
        .await
        .unwrap();
    let _ = s0.run_outbox_delivery_pass().await.unwrap();
    let synced_cnt = s0.run_quota_epoch_sync_pass().await.unwrap();
    assert_eq!(synced_cnt, 1);
    assert_eq!(
        zulufs_common::decode_compact::<zulufs_common::DirMeta>(
            &node1
                .kv()
                .get(s1.cfs().state_cf, &encode_ino_key(b"D/", qdir))
                .await
                .unwrap()
                .unwrap()
        )
        .unwrap()
        .quota_root_ino,
        Some(qdir)
    );
    let ledger_synced: QuotaRootLedger = zulufs_common::decode_compact(
        &node0
            .kv()
            .get(s0.cfs().state_cf, &encode_ino_key3(b"KL/", qdir))
            .await
            .unwrap()
            .unwrap(),
    )
    .unwrap();
    assert_eq!(
        ledger_synced.synced_epoch_by_shard.get(&HomeShardId(1)),
        Some(&ledger_synced.quota_epoch)
    );

    // 2) Verify `unlimited -> bounded` AND `bounded -> unlimited` transitions conserve `get_dir_quota`
    //    BOTH before compensatory recall runs AND after `run_quota_epoch_sync_pass` completes!
    let u_name_1 = (0u32..)
        .map(|i| format!("ub_s1_{i}"))
        .find(|n| dir_name_hash16(n.as_bytes()) >= 0x8000)
        .unwrap();
    let f1 = s1
        .create(CreateReq {
            parent: qdir,
            name: u_name_1,
            mode: 0o644,
            uid: 0,
            gid: 0,
            session_id: 2101,
            handle_id: 1,
            callback_endpoint: None,
            expected_size: None,
            alloc_view_id: 1,
        })
        .await
        .unwrap()
        .attr;
    s1.commit_write_barrier(CommitWriteBarrierReq {
        inode_id: f1.inode_id,
        session_id: 2101,
        min_size: 4_000,
        observed_truncate_seq: f1.truncate_seq,
    })
    .await
    .unwrap();
    s1.close_file(CloseFileReq {
        inode_id: f1.inode_id,
        session_id: 2101,
        handle_id: 1,
        write: true,
        final_size: Some(4_000),
        observed_truncate_seq: f1.truncate_seq,
    })
    .await
    .unwrap();

    // Commit `NamespaceCmd::SetDirQuota(max_bytes = 10_000)` (`unlimited -> bounded`) directly to Raft
    // on Shard 0 (simulating leader crash right after Raft commit BEFORE recall runs!):
    s0.raft()
        .client_write(MetaRaftRequest {
            proposed_ts_ms: 10_000,
            payload: zulufs_common::encode_compact(&NamespaceCmd::SetDirQuota(SetDirQuotaReq {
                dir_ino: qdir,
                max_bytes: 10_000,
                max_inodes: 10,
            }))
            .unwrap(),
        })
        .await
        .unwrap();
    // Even BEFORE recall runs, `get_dir_quota` MUST still report `used_bytes == 4_000` (not `0`!)!
    let q_pre_recall_ub = s0
        .get_dir_quota(GetDirQuotaReq { dir_ino: qdir })
        .await
        .unwrap()
        .quota
        .unwrap();
    assert_eq!(
        q_pre_recall_ub.used_bytes, 4_000,
        "unlimited -> bounded switch before recall must not lose Shard 1's net_used_bytes in get_dir_quota"
    );
    // Now run compensatory `run_quota_epoch_sync_pass`: Shard 1's `+4,000` is flushed into Shard 0's
    // `DirQuota.used_bytes` and Shard 1 transitions to `max_bytes_unlimited == false`!
    let _ = s0.run_outbox_delivery_pass().await.unwrap();
    assert_eq!(s0.run_quota_epoch_sync_pass().await.unwrap(), 1);
    let st_s1_bounded = s1
        .get_quota_grant_status(GetQuotaGrantStatusReq {
            quota_root_ino: qdir,
        })
        .await
        .unwrap();
    assert_eq!(st_s1_bounded.net_used_bytes, 0);

    // Write another `1,000 B` file on Shard 1 so Shard 1 acquires a bounded byte grant (holding unused
    // `avail_bytes > 0` out of remaining `6,000 B` headroom; true used bytes = `5,000 B`)!
    let u_name_2 = (0u32..)
        .map(|i| format!("bu_s1_{i}"))
        .find(|n| dir_name_hash16(n.as_bytes()) >= 0x8000)
        .unwrap();
    let f2 = s1
        .create(CreateReq {
            parent: qdir,
            name: u_name_2,
            mode: 0o644,
            uid: 0,
            gid: 0,
            session_id: 2102,
            handle_id: 2,
            callback_endpoint: None,
            expected_size: None,
            alloc_view_id: 1,
        })
        .await
        .unwrap()
        .attr;
    s1.commit_write_barrier(CommitWriteBarrierReq {
        inode_id: f2.inode_id,
        session_id: 2102,
        min_size: 1_000,
        observed_truncate_seq: f2.truncate_seq,
    })
    .await
    .unwrap();
    s1.close_file(CloseFileReq {
        inode_id: f2.inode_id,
        session_id: 2102,
        handle_id: 2,
        write: true,
        final_size: Some(1_000),
        observed_truncate_seq: f2.truncate_seq,
    })
    .await
    .unwrap();
    assert!(
        s1.get_quota_grant_status(GetQuotaGrantStatusReq {
            quota_root_ino: qdir
        })
        .await
        .unwrap()
        .avail_bytes
            > 0
    );

    // Now switch `max_bytes: 10_000 -> 0` (`bounded -> unlimited`) via direct Raft write BEFORE recall:
    s0.raft()
        .client_write(MetaRaftRequest {
            proposed_ts_ms: 20_000,
            payload: zulufs_common::encode_compact(&NamespaceCmd::SetDirQuota(SetDirQuotaReq {
                dir_ino: qdir,
                max_bytes: 0,
                max_inodes: 10,
            }))
            .unwrap(),
        })
        .await
        .unwrap();
    let q_pre_recall_bu = s0
        .get_dir_quota(GetDirQuotaReq { dir_ino: qdir })
        .await
        .unwrap()
        .quota
        .unwrap();
    assert_eq!(
        q_pre_recall_bu.used_bytes, 5_000,
        "bounded -> unlimited switch before recall must still subtract Shard 1's unused avail_bytes"
    );
    let _ = s0.run_outbox_delivery_pass().await.unwrap();
    assert_eq!(s0.run_quota_epoch_sync_pass().await.unwrap(), 1);
    let q_post_recall_bu = s0
        .get_dir_quota(GetDirQuotaReq { dir_ino: qdir })
        .await
        .unwrap()
        .quota
        .unwrap();
    assert_eq!(q_post_recall_bu.used_bytes, 5_000);

    node1.shutdown().await;
    node0.shutdown().await;

    // --- Part B: Concurrent `SetDirQuota` + `FreezeSubrange`/`InstallPartitionEntries(None)`/`CommitPartitionSplit`
    //             (plus cascading 3-shard `UpdateDirPartitionTable`) AND `issued_grants` FIFO order! ---
    let srv = start_sharded_meta(&[0, 1, 2], 0, 0).await;
    let ms0 = srv.namespace_shard(HomeShardId(0)).unwrap();
    let ms1 = srv.namespace_shard(HomeShardId(1)).unwrap();
    let ms2 = srv.namespace_shard(HomeShardId(2)).unwrap();

    let cdir = ms0
        .mkdir(MkdirReq {
            parent: InodeId::ROOT,
            name: "concurrent_split_qdir".into(),
            mode: 0o755,
            uid: 0,
            gid: 0,
        })
        .await
        .unwrap()
        .attr
        .inode_id;
    // Step 1: Freeze `[0x8000..=0xFFFF]` on Shard 0 before any quota exists (`quota_root_ino == None`).
    let frozen = ms0
        .freeze_subrange(FreezeSubrangeReq {
            dir_ino: cdir,
            freeze_start: 0x8000,
            freeze_end: 0xFFFF,
            dest_shard: HomeShardId(1),
            lease_ms: 20_000,
        })
        .await
        .unwrap();
    let ep2 = frozen.max_partition_epoch() + 1;
    let left_p = DirectoryPartitionRange::new(0x0000, 0x7FFF, HomeShardId(0), ep2).unwrap();
    let right_p = DirectoryPartitionRange::new(0x8000, 0xFFFF, HomeShardId(1), ep2).unwrap();

    // Step 2: `InstallPartitionEntries` arrives on Shard 1 with stale `quota_root_ino: None`!
    ms1.install_partition_entries(InstallPartitionEntriesReq {
        dir_ino: cdir,
        parent_ino: InodeId::ROOT,
        partition: right_p,
        quota_root_ino: None,
        entries: Vec::new(),
        append_batch: false,
        final_batch: true,
    })
    .await
    .unwrap();

    // Concurrent `SetDirQuota(max_inodes = 1)` commits on Shard 0 BEFORE `CommitPartitionSplit`!
    ms0.set_dir_quota(SetDirQuotaReq {
        dir_ino: cdir,
        max_bytes: 1024 * 1024,
        max_inodes: 1,
    })
    .await
    .unwrap();

    // Step 3: `CommitPartitionSplit` commits on Shard 0 and delivers outbox!
    ms0.commit_partition_split(CommitPartitionSplitReq {
        dir_ino: cdir,
        new_local_partition: left_p,
        shipped_partition: right_p,
        migrated_names: Vec::new(),
        delete_by_shipped_range: true,
    })
    .await
    .unwrap();
    let _ = ms0.run_outbox_delivery_pass().await.unwrap();

    assert_eq!(
        zulufs_common::decode_compact::<zulufs_common::DirMeta>(
            &srv.kv()
                .get(ms1.cfs().state_cf, &encode_ino_key(b"D/", cdir))
                .await
                .unwrap()
                .unwrap()
        )
        .unwrap()
        .quota_root_ino,
        Some(cdir),
        "concurrent SetDirQuota during split must propagate quota_root_ino = Some(cdir) to Shard 1"
    );

    // Also test cascading split on Shard 1 -> Shard 2 (`0xC000..=0xFFFF`) where Shard 2 initially
    // received `quota_root_ino: None` before `UpdateDirPartitionTable` applied on Shard 0:
    let cdir2 = ms0
        .mkdir(MkdirReq {
            parent: InodeId::ROOT,
            name: "cascading_split_qdir".into(),
            mode: 0o755,
            uid: 0,
            gid: 0,
        })
        .await
        .unwrap()
        .attr
        .inode_id;
    ms0.split_dir_subrange(SplitDirSubrangeReq {
        dir_ino: cdir2,
        dest_shard: HomeShardId(1),
    })
    .await
    .unwrap();
    let frozen_s1 = ms1
        .freeze_subrange(FreezeSubrangeReq {
            dir_ino: cdir2,
            freeze_start: 0xC000,
            freeze_end: 0xFFFF,
            dest_shard: HomeShardId(2),
            lease_ms: 20_000,
        })
        .await
        .unwrap();
    let ep3 = frozen_s1.max_partition_epoch() + 1;
    let s1_left = DirectoryPartitionRange::new(0x8000, 0xBFFF, HomeShardId(1), ep3).unwrap();
    let s2_right = DirectoryPartitionRange::new(0xC000, 0xFFFF, HomeShardId(2), ep3).unwrap();
    ms2.install_partition_entries(InstallPartitionEntriesReq {
        dir_ino: cdir2,
        parent_ino: InodeId::ROOT,
        partition: s2_right,
        quota_root_ino: None,
        entries: Vec::new(),
        append_batch: false,
        final_batch: true,
    })
    .await
    .unwrap();
    // `SetDirQuota` runs on Shard 0 BEFORE Shard 1 commits `CommitPartitionSplit` (so Shard 0's
    // `dm.partitions` only knows `{Shard 0, Shard 1}` when `SetDirQuota` commits!).
    ms0.set_dir_quota(SetDirQuotaReq {
        dir_ino: cdir2,
        max_bytes: 1024 * 1024,
        max_inodes: 1,
    })
    .await
    .unwrap();
    // Now Shard 1 commits `CommitPartitionSplit` -> delivers `UpdateDirPartitionTable` to Shard 0 ->
    // Shard 0 atomically stages `SetPartitionQuotaRoot` to Shard 2!
    ms1.commit_partition_split(CommitPartitionSplitReq {
        dir_ino: cdir2,
        new_local_partition: s1_left,
        shipped_partition: s2_right,
        migrated_names: Vec::new(),
        delete_by_shipped_range: true,
    })
    .await
    .unwrap();
    let _ = ms1.run_outbox_delivery_pass().await.unwrap();
    let _ = ms0.run_outbox_delivery_pass().await.unwrap();
    assert_eq!(
        zulufs_common::decode_compact::<zulufs_common::DirMeta>(
            &srv.kv()
                .get(ms2.cfs().state_cf, &encode_ino_key(b"D/", cdir2))
                .await
                .unwrap()
                .unwrap()
        )
        .unwrap()
        .quota_root_ino,
        Some(cdir2),
        "UpdateDirPartitionTable on home shard must propagate quota_root_ino to cascading Shard 2"
    );
    // Verify hard `EDQUOT` on Shard 2 (`max_inodes = 1`): 1st create succeeds, 2nd fails with `Edquot`!
    let s2_n1 = (0u32..)
        .map(|i| format!("c2_f_{i}"))
        .find(|n| dir_name_hash16(n.as_bytes()) >= 0xC000)
        .unwrap();
    let s2_n2 = (0u32..)
        .map(|i| format!("c2_overflow_{i}"))
        .find(|n| dir_name_hash16(n.as_bytes()) >= 0xC000 && n != &s2_n1)
        .unwrap();
    let _ = routed_create(&srv, cdir2, &s2_n1, 2201, 1).await.unwrap();
    let s2_err = routed_create(&srv, cdir2, &s2_n2, 2201, 2)
        .await
        .expect_err("2nd file on cascading Shard 2 must hit hard EDQUOT");
    assert_eq!(s2_err.posix_error_kind(), PosixErrorKind::Edquot);

    // --- Part C: `QuotaRootLedger.issued_grants` FIFO eviction (`Additional Finding 6B`) ---
    let fifo_qdir = ms0
        .mkdir(MkdirReq {
            parent: InodeId::ROOT,
            name: "fifo_issued_grants_qdir".into(),
            mode: 0o755,
            uid: 0,
            gid: 0,
        })
        .await
        .unwrap()
        .attr
        .inode_id;
    ms0.set_dir_quota(SetDirQuotaReq {
        dir_ino: fifo_qdir,
        max_bytes: 500_000_000_000,
        max_inodes: 1_000_000,
    })
    .await
    .unwrap();

    // Allocate an UNCONFIRMED grant `g_s1` from `HomeShardId(1)` (`grant_id` high 16 bits = `1`).
    let g_s1_id = (1u64 << 48) | (1u64 << 47) | 1;
    let g_s1_req = AcquireQuotaGrantReq {
        grant_id: g_s1_id,
        requester_shard: HomeShardId(1),
        quota_root_ino: fifo_qdir,
        min_bytes: 1_000,
        min_inodes: 2,
        confirmed_grant_ids: Vec::new(),
    };
    let wr_s1 = ms0
        .raft()
        .client_write(MetaRaftRequest {
            proposed_ts_ms: 30_000,
            payload: zulufs_common::encode_compact(&NamespaceCmd::AllocateQuotaGrant {
                req: g_s1_req.clone(),
                active_shard_count: 3,
            })
            .unwrap(),
        })
        .await
        .unwrap();
    let MetaRaftResponse::Ok(raw_s1_first) = wr_s1.data else {
        panic!("expected Ok on first g_s1 allocation");
    };
    let resp_s1_first: AcquireQuotaGrantResp =
        zulufs_common::decode_compact(&raw_s1_first).unwrap();

    // Now issue `300` confirmed grants from `HomeShardId(2)` (`grant_id` high 16 bits = `2 > 1`!),
    // confirming each previous Shard 2 grant on the next request.
    let mut prev_s2: Option<u64> = None;
    for seq in 1..=300u64 {
        let gid2 = (2u64 << 48) | (1u64 << 47) | seq;
        let confirmed = prev_s2.into_iter().collect();
        let req2 = AcquireQuotaGrantReq {
            grant_id: gid2,
            requester_shard: HomeShardId(2),
            quota_root_ino: fifo_qdir,
            min_bytes: 100,
            min_inodes: 1,
            confirmed_grant_ids: confirmed,
        };
        let wr2 = ms0
            .raft()
            .client_write(MetaRaftRequest {
                proposed_ts_ms: 30_000 + seq,
                payload: zulufs_common::encode_compact(&NamespaceCmd::AllocateQuotaGrant {
                    req: req2,
                    active_shard_count: 3,
                })
                .unwrap(),
            })
            .await
            .unwrap();
        assert!(
            matches!(wr2.data, MetaRaftResponse::Ok(_)),
            "Shard 2 grant #{seq} must succeed to drive FIFO eviction past 256 entries"
        );
        prev_s2 = Some(gid2);
    }

    let quota_before_retry = ms0
        .kv()
        .get(
            ms0.cfs().state_cf,
            &zulufs_meta::namespace::types::encode_ino_key(b"K/", fifo_qdir),
        )
        .await
        .unwrap()
        .unwrap();
    let dq_before: zulufs_common::DirQuota =
        zulufs_common::decode_compact(&quota_before_retry).unwrap();

    // Retry `g_s1_req` from `HomeShardId(1)`: MUST hit `issued_grants` dedup cache (`resp_s1_first`)
    // and MUST NOT double-charge `DirQuota`!
    let wr_s1_retry = ms0
        .raft()
        .client_write(MetaRaftRequest {
            proposed_ts_ms: 31_000,
            payload: zulufs_common::encode_compact(&NamespaceCmd::AllocateQuotaGrant {
                req: g_s1_req,
                active_shard_count: 3,
            })
            .unwrap(),
        })
        .await
        .unwrap();
    let MetaRaftResponse::Ok(raw_s1_retry) = wr_s1_retry.data else {
        panic!("expected Ok on g_s1 retry");
    };
    let resp_s1_retry: AcquireQuotaGrantResp =
        zulufs_common::decode_compact(&raw_s1_retry).unwrap();
    assert_eq!(resp_s1_retry, resp_s1_first);

    let quota_after_retry = ms0
        .kv()
        .get(
            ms0.cfs().state_cf,
            &zulufs_meta::namespace::types::encode_ino_key(b"K/", fifo_qdir),
        )
        .await
        .unwrap()
        .unwrap();
    let dq_after: zulufs_common::DirQuota =
        zulufs_common::decode_compact(&quota_after_retry).unwrap();
    assert_eq!(
        dq_after.used_bytes, dq_before.used_bytes,
        "retrying unconfirmed Shard 1 grant after 300 Shard 2 grants must not double-allocate bytes"
    );
    assert_eq!(
        dq_after.used_inodes, dq_before.used_inodes,
        "retrying unconfirmed Shard 1 grant after 300 Shard 2 grants must not double-allocate inodes"
    );
    let led_cnt = ms0
        .kv()
        .scan_prefix(ms0.cfs().state_cf, PREFIX_QUOTA_LEDGER)
        .await
        .unwrap()
        .len();
    assert!(led_cnt >= 3);

    srv.shutdown().await;
}

/// Regression test for Review Blocking 2, Blocking 3, and Additional Findings 6A & 6C:
/// 1. Post-split `rmdir` on stale old shard AND non-home shard `rmdir` / `unlink` / `RmdirSplitDir`
///    when `dm.is_none()` return `StaleDirPartitionEpoch` (never `EntryNotFound`).
/// 2. `NamespaceCmd::Unlink` carries deterministic `trash_retention_ms` from the Raft leader so a
///    follower node started with a mismatched `trash_retention_ms` applies the exact same `TrashRecord`
///    state transition without FSM divergence.
/// 3. `CrossShardRenameAction::RemoveSrc` validates `src_parent` partition writability (`StaleDirPartitionEpoch`
///    when frozen or split away), and cross-shard `rename` / expired `RenameIntentRecord` recovery
///    re-routes `RemoveSrc` to the post-split owner shard leaving zero phantom dentries.
/// 4. `NamespaceService::link` pre-reserves its compensating `DecrementNlink` saga ID so losing Raft
///    leadership right after `IncrementNlink` still rolls back `nlink` on the new leader!
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn post_split_rmdir_nonhome_unlink_deterministic_trash_concurrent_rename_removesrc_and_link_failover()
 {
    use zulufs_common::{FreezeSubrangeReq, RmdirReq};
    use zulufs_meta::MetaRaftResponse;
    use zulufs_meta::namespace::types::{PREFIX_TRASH, PREFIX_TRASH_EXPIRY, RenameIntentRecord};

    // --- Part 1: Blocking 2 (`rmdir` & non-home `unlink` / `RmdirSplitDir` -> `StaleDirPartitionEpoch`)
    //             + Additional 6A (`RemoveSrc` partition writability & post-split re-routing) ---
    let srv = start_sharded_meta(&[0, 1, 2], 0, 0).await;
    let s0 = srv.namespace_shard(HomeShardId(0)).unwrap();
    let s1 = srv.namespace_shard(HomeShardId(1)).unwrap();
    let s2 = srv.namespace_shard(HomeShardId(2)).unwrap();

    let pdir = s0
        .mkdir(MkdirReq {
            parent: InodeId::ROOT,
            name: "pdir_split_rmdir".into(),
            mode: 0o755,
            uid: 0,
            gid: 0,
        })
        .await
        .unwrap()
        .attr
        .inode_id;
    let upper_sub_name = (0u32..)
        .map(|i| format!("sub_up_{i}"))
        .find(|n| dir_name_hash16(n.as_bytes()) >= 0x8000)
        .unwrap();
    let upper_sub_ino = s0
        .mkdir(MkdirReq {
            parent: pdir,
            name: upper_sub_name.clone(),
            mode: 0o755,
            uid: 0,
            gid: 0,
        })
        .await
        .unwrap()
        .attr
        .inode_id;

    // Split `pdir` `[0x8000..=0xFFFF]` from Shard 0 -> Shard 1.
    s0.split_dir_subrange(SplitDirSubrangeReq {
        dir_ino: pdir,
        dest_shard: HomeShardId(1),
    })
    .await
    .unwrap();

    // 1a) `s0.rmdir(pdir, upper_sub_name)` on stale Shard 0 MUST return `StaleDirPartitionEpoch`!
    let stale_s0_rmdir = s0
        .rmdir(RmdirReq {
            parent: pdir,
            name: upper_sub_name.clone(),
        })
        .await
        .expect_err("stale Shard 0 rmdir after split must fail");
    assert!(
        matches!(stale_s0_rmdir, ZulufsError::StaleDirPartitionEpoch { .. }),
        "expected StaleDirPartitionEpoch from s0.rmdir, got {stale_s0_rmdir:?}"
    );
    // Direct `NamespaceCmd::Rmdir` on stale Shard 0 MUST ALSO return `StaleDirPartitionEpoch`!
    let raw_s0_cmd_rmdir = s0
        .raft()
        .client_write(MetaRaftRequest {
            proposed_ts_ms: 1_000,
            payload: zulufs_common::encode_compact(&NamespaceCmd::Rmdir(RmdirReq {
                parent: pdir,
                name: upper_sub_name.clone(),
            }))
            .unwrap(),
        })
        .await
        .unwrap();
    match raw_s0_cmd_rmdir.data {
        MetaRaftResponse::Err(werr) => assert!(matches!(
            ZulufsError::from(werr),
            ZulufsError::StaleDirPartitionEpoch { .. }
        )),
        other => panic!("expected StaleDirPartitionEpoch from NamespaceCmd::Rmdir, got {other:?}"),
    }

    // 1b) Non-home Shard 2 (where `pdir.home_shard() == Shard 0` and `dm.is_none()` on Shard 2):
    //     `rmdir`, `unlink`, AND `RmdirSplitDir` MUST ALL return `StaleDirPartitionEpoch`!
    let nonhome_rmdir = s2
        .rmdir(RmdirReq {
            parent: pdir,
            name: upper_sub_name.clone(),
        })
        .await
        .expect_err("non-home shard without DirMeta must reject rmdir with StaleDirPartitionEpoch");
    assert!(matches!(
        nonhome_rmdir,
        ZulufsError::StaleDirPartitionEpoch { .. }
    ));

    let nonhome_unlink = s2
        .unlink(UnlinkReq {
            parent: pdir,
            name: "any_file".into(),
        })
        .await
        .expect_err(
            "non-home shard without DirMeta must reject unlink with StaleDirPartitionEpoch",
        );
    assert!(matches!(
        nonhome_unlink,
        ZulufsError::StaleDirPartitionEpoch { .. }
    ));

    let nonhome_split_rmdir = s2
        .raft()
        .client_write(MetaRaftRequest {
            proposed_ts_ms: 1_000,
            payload: zulufs_common::encode_compact(&NamespaceCmd::RmdirSplitDir {
                parent: pdir,
                name: upper_sub_name.clone(),
                target_dir_ino: upper_sub_ino,
                partition_shards: vec![HomeShardId(0)],
                expected_partitions: Vec::new(),
                freeze_expires_at_ms: u64::MAX,
            })
            .unwrap(),
        })
        .await
        .unwrap();
    match nonhome_split_rmdir.data {
        MetaRaftResponse::Err(werr) => assert!(matches!(
            ZulufsError::from(werr),
            ZulufsError::StaleDirPartitionEpoch { .. }
        )),
        other => {
            panic!("expected StaleDirPartitionEpoch from non-home RmdirSplitDir, got {other:?}")
        }
    }

    // Re-routed `s1.rmdir(pdir, upper_sub_name)` on Shard 1 succeeds!
    s1.rmdir(RmdirReq {
        parent: pdir,
        name: upper_sub_name,
    })
    .await
    .expect("rmdir on new partition owner Shard 1 must succeed");

    // 1c) `CrossShardRenameAction::RemoveSrc` during `FreezeSubrange` and post-split!
    let rsrc_dir = s0
        .mkdir(MkdirReq {
            parent: InodeId::ROOT,
            name: "rsrc_split_dir".into(),
            mode: 0o755,
            uid: 0,
            gid: 0,
        })
        .await
        .unwrap()
        .attr
        .inode_id;
    let rdst_dir = s0
        .mkdir(MkdirReq {
            parent: InodeId::ROOT,
            name: "rdst_s2_dir".into(),
            mode: 0o755,
            uid: 0,
            gid: 0,
        })
        .await
        .unwrap()
        .attr
        .inode_id;
    s0.pre_shard_dir(PreShardDirReq {
        dir_ino: rdst_dir,
        shard_ids: vec![HomeShardId(2)],
    })
    .await
    .unwrap();
    let mv_name = (0u32..)
        .map(|i| format!("mv_upper_{i}"))
        .find(|n| dir_name_hash16(n.as_bytes()) >= 0x8000)
        .unwrap();
    let mv_attr = routed_create(&srv, rsrc_dir, &mv_name, 3101, 1)
        .await
        .unwrap();

    // Freeze `[0x8000..=0xFFFF]` on `rsrc_dir`: `RemoveSrc` on Shard 0 MUST fail with
    // `StaleDirPartitionEpoch` instead of deleting behind the active freeze!
    s0.freeze_subrange(FreezeSubrangeReq {
        dir_ino: rsrc_dir,
        freeze_start: 0x8000,
        freeze_end: 0xFFFF,
        dest_shard: HomeShardId(1),
        lease_ms: 2_000,
    })
    .await
    .unwrap();
    let frozen_rm_err = s0
        .cross_shard_rename_commit(CrossShardRenameCommitReq {
            action: CrossShardRenameAction::RemoveSrc {
                intent_id: 900_001,
                src_parent: rsrc_dir,
                src_name: mv_name.clone(),
                expected_inode: mv_attr.inode_id,
                dir_lock_expires_at_ms: None,
            },
        })
        .await
        .expect_err("RemoveSrc during FreezeSubrange must return StaleDirPartitionEpoch");
    assert!(matches!(
        frozen_rm_err,
        ZulufsError::StaleDirPartitionEpoch { .. }
    ));

    // Expire that test freeze and execute a real split of `rsrc_dir` `[0x8000..=0xFFFF]` to Shard 1!
    s0.raft()
        .client_write(MetaRaftRequest {
            proposed_ts_ms: u64::MAX / 2,
            payload: zulufs_common::encode_compact(&NamespaceCmd::ExpireSplitFreeze {
                dir_ino: rsrc_dir,
            })
            .unwrap(),
        })
        .await
        .unwrap();
    let _ = s0.run_outbox_delivery_pass().await.unwrap();
    s0.split_dir_subrange(SplitDirSubrangeReq {
        dir_ino: rsrc_dir,
        dest_shard: HomeShardId(1),
    })
    .await
    .unwrap();

    // Stale `RemoveSrc` sent to Shard 0 after split MUST ALSO return `StaleDirPartitionEpoch`!
    let post_split_rm_err = s0
        .cross_shard_rename_commit(CrossShardRenameCommitReq {
            action: CrossShardRenameAction::RemoveSrc {
                intent_id: 900_002,
                src_parent: rsrc_dir,
                src_name: mv_name.clone(),
                expected_inode: mv_attr.inode_id,
                dir_lock_expires_at_ms: None,
            },
        })
        .await
        .expect_err("RemoveSrc on stale old shard after split must return StaleDirPartitionEpoch");
    assert!(matches!(
        post_split_rm_err,
        ZulufsError::StaleDirPartitionEpoch { .. }
    ));

    // And an expired `RenameIntentRecord` recorded with stale `src_partition_shard = HomeShardId(0)`
    // after `InstallDst` already ran on Shard 2 MUST re-resolve `rsrc_dir`'s current owner (`Shard 1`)
    // during `sweep_expired_freezes_and_trash` and remove `mv_name` from Shard 1 cleanly!
    s2.cross_shard_rename_commit(CrossShardRenameCommitReq {
        action: CrossShardRenameAction::InstallDst {
            intent_id: 900_003,
            dst_parent: rdst_dir,
            dst_name: "moved_into_s2".into(),
            entry: DirEntry {
                inode_id: mv_attr.inode_id,
                file_type: mv_attr.file_type,
                name: bytes::Bytes::from_static(b"moved_into_s2"),
            },
            overwritten_dir_freeze: None,
            dir_lock_expires_at_ms: None,
        },
    })
    .await
    .unwrap();
    s2.raft()
        .client_write(MetaRaftRequest {
            proposed_ts_ms: 1,
            payload: zulufs_common::encode_compact(&NamespaceCmd::RecordRenameIntent(
                RenameIntentRecord {
                    intent_id: 900_003,
                    src_parent: rsrc_dir,
                    src_name: mv_name.clone(),
                    src_partition_shard: HomeShardId(0), // stale pre-split shard!
                    dst_parent: rdst_dir,
                    dst_name: "moved_into_s2".into(),
                    dst_partition_shard: HomeShardId(2),
                    moved_inode: mv_attr.inode_id,
                    moved_file_type: mv_attr.file_type,
                    expires_at_ms: 1,
                    observed_parent: None,
                    observed_parent_gen: None,
                    locked_dirs: Vec::new(),
                },
            ))
            .unwrap(),
        })
        .await
        .unwrap();
    let swept = s2.sweep_expired_freezes_and_trash().await.unwrap();
    assert!(swept >= 1);
    assert!(
        s1.lookup_dentry(LookupReq {
            parent: rsrc_dir,
            name: mv_name,
        })
        .await
        .unwrap()
        .attr
        .is_none(),
        "expired RenameIntent sweep must re-route RemoveSrc to Shard 1 and leave zero phantom dentry"
    );

    srv.shutdown().await;

    // --- Part 2: Blocking 3 (Deterministic `trash_retention_ms` in `NamespaceCmd::Unlink`)
    //             + Additional 6C (`NamespaceService::link` rollback after leader loss) ---
    let mk_ha_s0 = |nid: u64, trash_ms: u64| async move {
        MetaServer::start(
            MetaServerConfig {
                node_id: nid,
                bind_addr: "127.0.0.1:0".into(),
                shards: vec![HomeShardId(0)],
                host_placement: true,
                namespace: NamespaceConfig {
                    home_shard: HomeShardId(0),
                    session_grace_ms: 60_000,
                    split_threshold: 0,
                    trash_retention_ms: trash_ms,
                },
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
    };
    // Intentionally configure Node 1 with `trash_retention_ms = 3_600_000` and Node 2 & 3 with `0`
    // to prove `apply_unlink` is 100% deterministic from the Raft log entry!
    let n1 = mk_ha_s0(1, 3_600_000).await;
    let n2 = mk_ha_s0(2, 0).await;
    let n3 = mk_ha_s0(3, 0).await;
    let mut mem0 = BTreeMap::new();
    mem0.insert(1, n1.endpoint().clone());
    mem0.insert(2, n2.endpoint().clone());
    mem0.insert(3, n3.endpoint().clone());
    n1.initialize_cluster(mem0).await.unwrap();
    let ha0 = [Arc::clone(&n1), Arc::clone(&n2), Arc::clone(&n3)];

    // Ensure `n1` (`trash_retention_ms = 3_600_000`) is deterministically elected Leader of Shard 0
    // without competing election triggers on `n2`/`n3`!
    for peer in [&n2, &n3] {
        peer.namespace_shard(HomeShardId(0))
            .unwrap()
            .raft()
            .runtime_config()
            .elect(false);
        peer.placement().raft().runtime_config().elect(false);
    }
    let _ = n1
        .namespace_shard(HomeShardId(0))
        .unwrap()
        .raft()
        .trigger()
        .elect()
        .await;
    let _ = n1.placement().raft().trigger().elect().await;
    let mut last_n1_elect = Instant::now();
    let dl_n1 = Instant::now() + Duration::from_secs(8);
    while !n1.namespace_shard(HomeShardId(0)).unwrap().is_leader() || !n1.placement().is_leader() {
        assert!(Instant::now() < dl_n1);
        if last_n1_elect.elapsed() >= Duration::from_millis(350) {
            if !n1.namespace_shard(HomeShardId(0)).unwrap().is_leader() {
                let _ = n1
                    .namespace_shard(HomeShardId(0))
                    .unwrap()
                    .raft()
                    .trigger()
                    .elect()
                    .await;
            }
            if !n1.placement().is_leader() {
                let _ = n1.placement().raft().trigger().elect().await;
            }
            last_n1_elect = Instant::now();
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    let ns1_0 = n1.namespace_shard(HomeShardId(0)).unwrap();
    ns1_0.bootstrap_root().await.unwrap();
    n1.placement()
        .register_shard(zulufs_common::PlacementRegisterShardReq {
            shard_id: HomeShardId(0),
            endpoints: ha0
                .iter()
                .map(|n| n.endpoint().as_str().to_owned())
                .collect(),
        })
        .await
        .unwrap();

    let det_file = ns1_0
        .create(CreateReq {
            parent: InodeId::ROOT,
            name: "det_trash.bin".into(),
            mode: 0o644,
            uid: 0,
            gid: 0,
            session_id: 4101,
            handle_id: 1,
            callback_endpoint: None,
            expected_size: None,
            alloc_view_id: 1,
        })
        .await
        .unwrap()
        .attr;
    ns1_0
        .close_file(CloseFileReq {
            inode_id: det_file.inode_id,
            session_id: 4101,
            handle_id: 1,
            write: true,
            final_size: Some(0),
            observed_truncate_seq: det_file.truncate_seq,
        })
        .await
        .unwrap();
    ns1_0
        .unlink(UnlinkReq {
            parent: InodeId::ROOT,
            name: "det_trash.bin".into(),
        })
        .await
        .unwrap();

    // Wait for replication to `n2` (whose local config has `trash_retention_ms = 0`!) and verify
    // `n1` and `n2` have IDENTICAL `b"H/"` + `b"HE/"` trash entries and live `InodeAttr`!
    let dl_rep = Instant::now() + Duration::from_secs(5);
    loop {
        let n2_trash = n2
            .kv()
            .scan_prefix(
                n2.namespace_shard(HomeShardId(0)).unwrap().cfs().state_cf,
                PREFIX_TRASH,
            )
            .await
            .unwrap();
        if n2_trash.len() == 1 {
            break;
        }
        assert!(
            Instant::now() < dl_rep,
            "follower n2 with trash_retention_ms=0 must deterministically replicate leader's TrashRecord"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let n1_he = n1
        .kv()
        .scan_prefix(ns1_0.cfs().state_cf, PREFIX_TRASH_EXPIRY)
        .await
        .unwrap();
    let n2_he = n2
        .kv()
        .scan_prefix(
            n2.namespace_shard(HomeShardId(0)).unwrap().cfs().state_cf,
            PREFIX_TRASH_EXPIRY,
        )
        .await
        .unwrap();
    assert_eq!(n1_he, n2_he);
    assert!(
        n2.kv()
            .get(
                n2.namespace_shard(HomeShardId(0)).unwrap().cfs().state_cf,
                &zulufs_meta::namespace::types::encode_ino_key(b"I/", det_file.inode_id)
            )
            .await
            .unwrap()
            .is_some(),
        "follower n2 must retain trashed InodeAttr identically to leader n1"
    );

    // 2b) Deterministic leader-loss rollback during `NamespaceService::link` (`Additional 6C`):
    //     Start a real `node_s1` Shard 1 server holding `remote_link_dir` where `"aborted_hl.bin"`
    //     already exists, and front `Shard 1` with a 1-shot `trap_listener` that deterministically
    //     disables `n1` heartbeats/elections on Shard 0, elects `n2` as the new Shard 0 leader,
    //     and restores `node_s1`'s real route right after `n1` committed `IncrementNlink`!
    let node_s1 = MetaServer::start(
        MetaServerConfig {
            node_id: 1,
            bind_addr: "127.0.0.1:0".into(),
            shards: vec![HomeShardId(1)],
            host_placement: false,
            placement_endpoints: ha0.iter().map(|n| n.endpoint().clone()).collect(),
            background_sweep_interval: Duration::from_secs(60),
            ..MetaServerConfig::default()
        },
        Arc::new(MemoryEngine::new()),
    )
    .await
    .unwrap();
    let mut mem_s1 = BTreeMap::new();
    mem_s1.insert(1, node_s1.endpoint().clone());
    node_s1.initialize_cluster(mem_s1).await.unwrap();
    while !node_s1.namespace_shard(HomeShardId(1)).unwrap().is_leader() {
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let ns_s1 = node_s1.namespace_shard(HomeShardId(1)).unwrap();

    let link_target = ns1_0
        .create(CreateReq {
            parent: InodeId::ROOT,
            name: "link_failover_src.bin".into(),
            mode: 0o644,
            uid: 0,
            gid: 0,
            session_id: 4102,
            handle_id: 2,
            callback_endpoint: None,
            expected_size: None,
            alloc_view_id: 1,
        })
        .await
        .unwrap()
        .attr;
    ns1_0
        .close_file(CloseFileReq {
            inode_id: link_target.inode_id,
            session_id: 4102,
            handle_id: 2,
            write: true,
            final_size: Some(0),
            observed_truncate_seq: link_target.truncate_seq,
        })
        .await
        .unwrap();
    let remote_link_dir = ns1_0
        .mkdir(MkdirReq {
            parent: InodeId::ROOT,
            name: "remote_link_dir".into(),
            mode: 0o755,
            uid: 0,
            gid: 0,
        })
        .await
        .unwrap()
        .attr
        .inode_id;
    ns1_0
        .pre_shard_dir(PreShardDirReq {
            dir_ino: remote_link_dir,
            shard_ids: vec![HomeShardId(1)],
        })
        .await
        .unwrap();
    let blocking_existing = ns_s1
        .create(CreateReq {
            parent: remote_link_dir,
            name: "aborted_hl.bin".into(),
            mode: 0o644,
            uid: 0,
            gid: 0,
            session_id: 4103,
            handle_id: 3,
            callback_endpoint: None,
            expected_size: None,
            alloc_view_id: 1,
        })
        .await
        .unwrap()
        .attr;
    ns_s1
        .close_file(CloseFileReq {
            inode_id: blocking_existing.inode_id,
            session_id: 4103,
            handle_id: 3,
            write: true,
            final_size: Some(0),
            observed_truncate_seq: blocking_existing.truncate_seq,
        })
        .await
        .unwrap();

    struct StepDownBeforeInsertLinkProxy {
        fwd_tcp: Arc<zulufs_transport::TcpTransport>,
        real_s1: zulufs_transport::EndpointAddr,
        n1_chk: Arc<MetaServer<MemoryEngine>>,
        n2_elect: Arc<MetaServer<MemoryEngine>>,
        link_ino: InodeId,
        stepped_down: std::sync::atomic::AtomicBool,
    }
    impl zulufs_transport::RpcHandler for StepDownBeforeInsertLinkProxy {
        fn handle_rpc(
            &self,
            ctx: zulufs_transport::RpcContext,
            payload: bytes::Bytes,
        ) -> std::pin::Pin<
            Box<dyn std::future::Future<Output = zulufs_common::Result<bytes::Bytes>> + Send + '_>,
        > {
            Box::pin(async move {
                if ctx.header.op_code == zulufs_common::RpcOpCode::NsCrossShardRenameCommit as u16
                    && zulufs_common::decode_compact::<CrossShardRenameCommitReq>(
                        strip_auth_envelope(&ctx.header, &payload),
                    )
                    .is_ok_and(|r| matches!(r.action, CrossShardRenameAction::InsertLink { .. }))
                    && !self.stepped_down.swap(true, Ordering::SeqCst)
                {
                    let mid_attr = self
                        .n1_chk
                        .namespace_shard(HomeShardId(0))
                        .unwrap()
                        .getattr(GetattrReq {
                            inode_id: self.link_ino,
                        })
                        .await
                        .unwrap()
                        .attr;
                    assert_eq!(
                        mid_attr.nlink, 2,
                        "IncrementNlink must have committed nlink=2 before InsertLink interceptor fires"
                    );
                    let r1 = self.n1_chk.namespace_shard(HomeShardId(0)).unwrap().raft();
                    let r2 = self
                        .n2_elect
                        .namespace_shard(HomeShardId(0))
                        .unwrap()
                        .raft();
                    r1.runtime_config().heartbeat(false);
                    r1.runtime_config().elect(false);
                    tokio::time::sleep(Duration::from_millis(180)).await;
                    r2.runtime_config().elect(true);
                    let _ = r2.trigger().elect().await;
                    let mut last_elect = Instant::now();
                    let dl = Instant::now() + Duration::from_secs(4);
                    while !self
                        .n2_elect
                        .namespace_shard(HomeShardId(0))
                        .unwrap()
                        .is_leader()
                        || self
                            .n1_chk
                            .namespace_shard(HomeShardId(0))
                            .unwrap()
                            .is_leader()
                    {
                        if last_elect.elapsed() >= Duration::from_millis(350) {
                            let _ = r2.trigger().elect().await;
                            last_elect = Instant::now();
                        }
                        assert!(Instant::now() < dl, "timed out electing n2 on Shard 0");
                        tokio::time::sleep(Duration::from_millis(20)).await;
                    }
                }
                self.fwd_tcp
                    .call_rpc_frame(&self.real_s1, ctx.header, payload, Duration::from_secs(3))
                    .await
            })
        }
    }
    let trap_tcp = zulufs_transport::TcpTransport::new();
    let trap_handler = Arc::new(StepDownBeforeInsertLinkProxy {
        fwd_tcp: Arc::clone(&trap_tcp),
        real_s1: node_s1.endpoint().clone(),
        n1_chk: Arc::clone(&n1),
        n2_elect: Arc::clone(&n2),
        link_ino: link_target.inode_id,
        stepped_down: std::sync::atomic::AtomicBool::new(false),
    });
    let trap_ep = trap_tcp
        .bind_and_serve("127.0.0.1:0", trap_handler, None)
        .await
        .unwrap();
    n1.placement()
        .register_shard(zulufs_common::PlacementRegisterShardReq {
            shard_id: HomeShardId(1),
            endpoints: vec![trap_ep.as_str().to_owned()],
        })
        .await
        .unwrap();

    let link_err = ns1_0
        .link(LinkReq {
            inode_id: link_target.inode_id,
            new_parent: remote_link_dir,
            new_name: "aborted_hl.bin".into(),
        })
        .await
        .expect_err("link must fail with AlreadyExists after leader step-down");
    trap_tcp.shutdown();
    assert!(
        matches!(link_err, ZulufsError::AlreadyExists(_)),
        "expected AlreadyExists from live Shard 1 after route refresh, got {link_err:?}"
    );
    assert!(
        !ns1_0.is_leader(),
        "n1 must have lost Shard 0 leadership before executing link rollback"
    );

    // Query the NEW Shard 0 leader (`n2` or `n3`): `link_target.nlink` MUST have rolled back to `1`!
    let new_s0_leader = ha0
        .iter()
        .find(|n| n.namespace_shard(HomeShardId(0)).unwrap().is_leader())
        .expect("new Shard 0 leader elected");
    let post_rb_attr = new_s0_leader
        .namespace_shard(HomeShardId(0))
        .unwrap()
        .getattr(GetattrReq {
            inode_id: link_target.inode_id,
        })
        .await
        .unwrap()
        .attr;
    assert_eq!(
        post_rb_attr.nlink, 1,
        "pre-reserved RollbackIncrementNlink saga must roll back nlink to 1 on new leader after coordinator step-down"
    );

    node_s1.shutdown().await;
    for n in ha0 {
        n.shutdown().await;
    }
}

/// Adversarial regression suite covering:
/// 1. `SetPartitionQuotaRoot` outbox item arriving on `dest_shard` BEFORE `InstallPartitionEntries(quota_root_ino: None)`
///    (`b"DQ/"` pending marker preserves `Some(qroot)` and enforces hard `EDQUOT`).
/// 2. Multi-hop `bounded -> unlimited -> bounded` `SetDirQuota` + stale-epoch `RecallQuotaGrant`
///    fencing (`expected_quota_epoch < grant.quota_epoch` never drains newer-epoch grants!) +
///    `acked_recalls_by_shard` and `b"KRR/"` pruning to `0` when `pending_recalls` drains empty.
/// 3. Cross-shard `link` crash/retry invariants:
///    - `InsertLink` `b"NL/{intent_id}"` idempotency (retry returns `Ok`, never false `AlreadyExists`),
///    - Committed `InsertLink` followed by dropped TCP response (`TransportClosed`) preserves `nlink == 2`
///      via `AbortLink` (`overwritten.is_some()`, zero false `DecrementNlink` data corruption),
///    - Simulated `SIGKILL` coordinator crash (`LinkIntentRecord` in `b"ML/"`) swept by
///      `sweep_expired_freezes_and_trash` fences `b"NL/{intent_id}" = [2u8]` and rolls back `nlink`,
///    - `IncrementNlink` rejects `nlink == 0` orphan inodes with `EntryNotFound`.
/// 4. Post-split `NamespaceCmd::SealAndAtomicRename`, non-home `NamespaceService::readdir`, and
///    frozen remote-source cross-shard `NamespaceService::rename` returning `StaleDirPartitionEpoch`
///    (never `EntryNotFound`, `NotADirectory`, or dual-dentry `Busy`).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn adversarial_outbox_dq_ordering_stale_recall_fence_link_idempotency_and_post_split_seal_readdir()
 {
    use std::sync::atomic::AtomicU32;
    use zulufs_common::{
        DirectoryPartitionRange, FreezeSubrangeReq, InstallPartitionEntriesReq, ReaddirReq,
        RecallQuotaGrantReq, SealAndAtomicRenameReq,
    };
    use zulufs_meta::MetaRaftResponse;
    use zulufs_meta::namespace::types::{LinkIntentRecord, QuotaRootLedger, encode_ino_key3};

    let srv = start_sharded_meta(&[0, 1, 2], 0, 0).await;
    let s0 = srv.namespace_shard(HomeShardId(0)).unwrap();
    let s1 = srv.namespace_shard(HomeShardId(1)).unwrap();
    let s2 = srv.namespace_shard(HomeShardId(2)).unwrap();

    // --- 1. `SetPartitionQuotaRoot` arriving BEFORE `InstallPartitionEntries(quota_root_ino: None)` ---
    let dq_dir = s0
        .mkdir(MkdirReq {
            parent: InodeId::ROOT,
            name: "dq_race_dir".into(),
            mode: 0o755,
            uid: 0,
            gid: 0,
        })
        .await
        .unwrap()
        .attr
        .inode_id;
    s0.set_dir_quota(SetDirQuotaReq {
        dir_ino: dq_dir,
        max_bytes: 1024 * 1024,
        max_inodes: 1,
    })
    .await
    .unwrap();
    // Deliver `SetPartitionQuotaRoot` to Shard 1 BEFORE Shard 1 has any `b"D/{dq_dir}"` record!
    s1.apply_outbox_op(ApplyOutboxOpReq {
        item: CrossShardOutboxItem {
            op_id: (1u64 << 47) | 777_001,
            target_shard: HomeShardId(1),
            op: CrossShardOutboxOp::SetPartitionQuotaRoot {
                dir_ino: dq_dir,
                quota_root_ino: Some(dq_dir),
            },
        },
        sender_acked_watermark: None,
    })
    .await
    .unwrap();
    // Now late `InstallPartitionEntries(quota_root_ino: None)` arrives on Shard 1:
    let dq_part = DirectoryPartitionRange::new(0x0000, 0xFFFF, HomeShardId(1), 2).unwrap();
    let installed_dm = s1
        .install_partition_entries(InstallPartitionEntriesReq {
            dir_ino: dq_dir,
            parent_ino: InodeId::ROOT,
            partition: dq_part,
            quota_root_ino: None,
            entries: Vec::new(),
            append_batch: false,
            final_batch: true,
        })
        .await
        .unwrap();
    assert_eq!(
        installed_dm.quota_root_ino,
        Some(dq_dir),
        "b\"DQ/\" pending marker must preserve quota_root_ino when SetPartitionQuotaRoot arrives before InstallPartitionEntries"
    );
    assert!(
        srv.kv()
            .get(s1.cfs().state_cf, &encode_ino_key3(b"DQ/", dq_dir))
            .await
            .unwrap()
            .is_none(),
        "b\"DQ/\" marker must be consumed upon InstallPartitionEntries"
    );
    let pre_confirm_err = s1
        .create(CreateReq {
            parent: dq_dir,
            name: "pre_confirm_blocked.bin".into(),
            mode: 0o644,
            uid: 0,
            gid: 0,
            session_id: 5101,
            handle_id: 99,
            callback_endpoint: None,
            expected_size: None,
            alloc_view_id: 1,
        })
        .await
        .expect_err("Shard 1 must remain fenced until ConfirmPartitionSplit commits");
    assert!(matches!(
        pre_confirm_err,
        ZulufsError::StaleDirPartitionEpoch { .. }
    ));
    s1.confirm_partition_split(zulufs_common::ConfirmPartitionSplitReq {
        dir_ino: dq_dir,
        partition: dq_part,
    })
    .await
    .unwrap();
    let _ = s1
        .create(CreateReq {
            parent: dq_dir,
            name: "first_ok.bin".into(),
            mode: 0o644,
            uid: 0,
            gid: 0,
            session_id: 5101,
            handle_id: 1,
            callback_endpoint: None,
            expected_size: None,
            alloc_view_id: 1,
        })
        .await
        .unwrap();
    let second_err = s1
        .create(CreateReq {
            parent: dq_dir,
            name: "second_edquot.bin".into(),
            mode: 0o644,
            uid: 0,
            gid: 0,
            session_id: 5101,
            handle_id: 2,
            callback_endpoint: None,
            expected_size: None,
            alloc_view_id: 1,
        })
        .await
        .expect_err("Shard 1 must enforce hard EDQUOT via preserved quota_root_ino");
    assert_eq!(second_err.posix_error_kind(), PosixErrorKind::Edquot);

    // --- 2. Multi-hop `bounded -> unlimited -> bounded` + Stale-Epoch `RecallQuotaGrant` Fence
    //        + `acked_recalls_by_shard` & `b"KRR/"` Zero-Leak Pruning ---
    let hop_dir = s0
        .mkdir(MkdirReq {
            parent: InodeId::ROOT,
            name: "multihop_recall_dir".into(),
            mode: 0o755,
            uid: 0,
            gid: 0,
        })
        .await
        .unwrap()
        .attr
        .inode_id;
    s0.set_dir_quota(SetDirQuotaReq {
        dir_ino: hop_dir,
        max_bytes: 50_000,
        max_inodes: 50,
    })
    .await
    .unwrap();
    s0.pre_shard_dir(PreShardDirReq {
        dir_ino: hop_dir,
        shard_ids: vec![HomeShardId(0), HomeShardId(1)],
    })
    .await
    .unwrap();
    let s1_hop_name = find_name_for_half("hop_f", true, 0);
    let _ = routed_create_and_write_bytes(&srv, hop_dir, &s1_hop_name, 2_000, 5201, 1)
        .await
        .unwrap();
    // Switch `bounded -> unlimited -> bounded` across 2 epochs:
    s0.set_dir_quota(SetDirQuotaReq {
        dir_ino: hop_dir,
        max_bytes: 0,
        max_inodes: 0,
    })
    .await
    .unwrap();
    let s1_hop_name2 = find_name_for_half("hop_u", true, 1);
    let _ = routed_create_and_write_bytes(&srv, hop_dir, &s1_hop_name2, 3_000, 5201, 2)
        .await
        .unwrap();
    s0.set_dir_quota(SetDirQuotaReq {
        dir_ino: hop_dir,
        max_bytes: 40_000,
        max_inodes: 40,
    })
    .await
    .unwrap();
    assert_eq!(
        s0.get_dir_quota(GetDirQuotaReq { dir_ino: hop_dir })
            .await
            .unwrap()
            .quota
            .unwrap()
            .used_bytes,
        5_000
    );

    // Acquire a fresh grant at the NEW bounded epoch on Shard 1:
    let s1_hop_name3 = find_name_for_half("hop_b", true, 2);
    let _ = routed_create_and_write_bytes(&srv, hop_dir, &s1_hop_name3, 1_000, 5201, 3)
        .await
        .unwrap();
    let st_before_stale = s1
        .get_quota_grant_status(GetQuotaGrantStatusReq {
            quota_root_ino: hop_dir,
        })
        .await
        .unwrap();
    assert!(st_before_stale.avail_bytes > 0);

    // Inject a STALE-EPOCH `RecallQuotaGrantReq` (`expected_quota_epoch = 1 < st_before_stale.quota_epoch`):
    // MUST NOT drain Shard 1's fresh `avail_bytes`!
    let stale_recall_resp = s1
        .recall_quota_grant(RecallQuotaGrantReq {
            recall_id: 888_111,
            quota_root_ino: hop_dir,
            expected_quota_epoch: 1,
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
    assert_eq!(stale_recall_resp.recalled_bytes, 0);
    let st_after_stale = s1
        .get_quota_grant_status(GetQuotaGrantStatusReq {
            quota_root_ino: hop_dir,
        })
        .await
        .unwrap();
    assert_eq!(
        st_after_stale.avail_bytes, st_before_stale.avail_bytes,
        "stale-epoch RecallQuotaGrant must not drain newer-epoch avail_bytes"
    );

    // Trigger one more `set_dir_quota` (which recalls Shard 1's `avail_bytes` -> non-empty `pending_recalls`)
    // followed by a second `set_dir_quota` (which sends `acked_recall_ids` while recalling `0` bytes ->
    // `pending_recalls` drains empty!) and verify `acked_recalls_by_shard` + `b"KRR/"` prune to `0`!
    s0.set_dir_quota(SetDirQuotaReq {
        dir_ino: hop_dir,
        max_bytes: 35_000,
        max_inodes: 35,
    })
    .await
    .unwrap();
    s0.set_dir_quota(SetDirQuotaReq {
        dir_ino: hop_dir,
        max_bytes: 30_000,
        max_inodes: 30,
    })
    .await
    .unwrap();
    let hop_ledger: QuotaRootLedger = zulufs_common::decode_compact(
        &srv.kv()
            .get(s0.cfs().state_cf, &encode_ino_key3(b"KL/", hop_dir))
            .await
            .unwrap()
            .unwrap(),
    )
    .unwrap();
    assert!(
        hop_ledger
            .acked_recalls_by_shard
            .get(&HomeShardId(1))
            .is_none_or(Vec::is_empty),
        "acked_recalls_by_shard must prune completely empty once remote pending_recalls drains"
    );
    assert!(
        srv.kv()
            .scan_prefix(s0.cfs().state_cf, b"KRR/")
            .await
            .unwrap()
            .is_empty(),
        "b\"KRR/\" recall dedup keys must prune to 0 once remote pending_recalls drains"
    );

    // --- 3. Cross-Shard `InsertLink` Idempotency, Orphan `nlink == 0` Guard & `SIGKILL` `LinkIntent` Sweep ---
    let hl_dir_s2 = s0
        .mkdir(MkdirReq {
            parent: InodeId::ROOT,
            name: "hl_dir_s2".into(),
            mode: 0o755,
            uid: 0,
            gid: 0,
        })
        .await
        .unwrap()
        .attr
        .inode_id;
    s0.pre_shard_dir(PreShardDirReq {
        dir_ino: hl_dir_s2,
        shard_ids: vec![HomeShardId(2)],
    })
    .await
    .unwrap();

    // 3a) `InsertLink` retry with identical `intent_id` MUST return `Ok` (never `AlreadyExists`)!
    let hl_src = routed_create_and_write_bytes(&srv, InodeId::ROOT, "hl_idem_src.bin", 64, 5301, 1)
        .await
        .unwrap();
    let idem_action = CrossShardRenameCommitReq {
        action: CrossShardRenameAction::InsertLink {
            intent_id: 991_001,
            dst_parent: hl_dir_s2,
            dst_name: "idem_link.bin".into(),
            entry: DirEntry {
                inode_id: hl_src.inode_id,
                file_type: hl_src.file_type,
                name: bytes::Bytes::from_static(b"idem_link.bin"),
            },
        },
    };
    s2.cross_shard_rename_commit(idem_action.clone())
        .await
        .unwrap();
    s2.cross_shard_rename_commit(idem_action)
        .await
        .expect("retrying InsertLink with same intent_id must be idempotent Ok");
    // Adjust `hl_src.nlink` on s0 for the installed link above:
    s0.apply_outbox_op(ApplyOutboxOpReq {
        item: CrossShardOutboxItem {
            op_id: (1u64 << 47) | 991_002,
            target_shard: HomeShardId(0),
            op: CrossShardOutboxOp::IncrementNlink {
                inode_id: hl_src.inode_id,
            },
        },
        sender_acked_watermark: None,
    })
    .await
    .unwrap();

    // 3b) `IncrementNlink` on an `nlink == 0` orphan inode MUST fail with `EntryNotFound`!
    let orphan_open = s0
        .create(CreateReq {
            parent: InodeId::ROOT,
            name: "orphan_no_link.bin".into(),
            mode: 0o644,
            uid: 0,
            gid: 0,
            session_id: 5302,
            handle_id: 1,
            callback_endpoint: None,
            expected_size: None,
            alloc_view_id: 1,
        })
        .await
        .unwrap()
        .attr;
    s0.unlink(UnlinkReq {
        parent: InodeId::ROOT,
        name: "orphan_no_link.bin".into(),
    })
    .await
    .unwrap();
    let orphan_inc_err = s0
        .apply_outbox_op(ApplyOutboxOpReq {
            item: CrossShardOutboxItem {
                op_id: (1u64 << 47) | 991_003,
                target_shard: HomeShardId(0),
                op: CrossShardOutboxOp::IncrementNlink {
                    inode_id: orphan_open.inode_id,
                },
            },
            sender_acked_watermark: None,
        })
        .await
        .expect_err("IncrementNlink on nlink==0 orphan must fail with EntryNotFound");
    assert!(matches!(orphan_inc_err, ZulufsError::EntryNotFound(_)));
    s0.close_file(CloseFileReq {
        inode_id: orphan_open.inode_id,
        session_id: 5302,
        handle_id: 1,
        write: true,
        final_size: Some(0),
        observed_truncate_seq: orphan_open.truncate_seq,
    })
    .await
    .unwrap();

    // 3c) Simulated `SIGKILL` crash after `RecordLinkIntent` + `IncrementNlink` (`nlink: 2 -> 3`):
    //     `sweep_expired_freezes_and_trash` MUST fence `b"NL/{intent_id}" = [2u8]` on Shard 2 and
    //     roll `hl_src.nlink` back `3 -> 2` via `RollbackIncrementNlink`!
    let crash_inc_op = (2u64 << 48) | (1u64 << 47) | 991_010;
    let crash_dec_op = (2u64 << 48) | (1u64 << 47) | 991_011;
    let crash_intent_id = (2u64 << 48) | (1u64 << 47) | 991_012;
    s0.apply_outbox_op(ApplyOutboxOpReq {
        item: CrossShardOutboxItem {
            op_id: crash_inc_op,
            target_shard: HomeShardId(0),
            op: CrossShardOutboxOp::IncrementNlink {
                inode_id: hl_src.inode_id,
            },
        },
        sender_acked_watermark: None,
    })
    .await
    .unwrap();
    assert_eq!(
        s0.getattr(GetattrReq {
            inode_id: hl_src.inode_id
        })
        .await
        .unwrap()
        .attr
        .nlink,
        3
    );
    s2.raft()
        .client_write(MetaRaftRequest {
            proposed_ts_ms: 1,
            payload: zulufs_common::encode_compact(&NamespaceCmd::RecordLinkIntent(
                LinkIntentRecord {
                    intent_id: crash_intent_id,
                    inc_op_id: crash_inc_op,
                    dec_op_id: crash_dec_op,
                    inode_id: hl_src.inode_id,
                    quota_root_ino: None,
                    new_parent: hl_dir_s2,
                    new_name: "crashed_never_inserted.bin".into(),
                    dst_partition_shard: HomeShardId(2),
                    tried_dst_shards: vec![HomeShardId(2)],
                    expires_at_ms: 1,
                },
            ))
            .unwrap(),
        })
        .await
        .unwrap();
    let swept_link = s2.sweep_expired_freezes_and_trash().await.unwrap();
    assert!(swept_link >= 1);
    let _ = s2.run_outbox_delivery_pass().await.unwrap();
    assert_eq!(
        s0.getattr(GetattrReq {
            inode_id: hl_src.inode_id
        })
        .await
        .unwrap()
        .attr
        .nlink,
        2,
        "expired LinkIntent sweep must roll back nlink after simulated SIGKILL crash"
    );
    // Late zombie `InsertLink` for `crash_intent_id` MUST now be rejected by `b"NL/{intent_id}" = [2u8]`!
    let zombie_ins = s2
        .cross_shard_rename_commit(CrossShardRenameCommitReq {
            action: CrossShardRenameAction::InsertLink {
                intent_id: crash_intent_id,
                dst_parent: hl_dir_s2,
                dst_name: "crashed_never_inserted.bin".into(),
                entry: DirEntry {
                    inode_id: hl_src.inode_id,
                    file_type: hl_src.file_type,
                    name: bytes::Bytes::from_static(b"crashed_never_inserted.bin"),
                },
            },
        })
        .await
        .expect_err("fenced LinkIntent must reject late zombie InsertLink");
    assert!(matches!(zombie_ins, ZulufsError::StaleHandle(_)));

    // --- 4. Post-split `NamespaceCmd::SealAndAtomicRename`, non-home `readdir`, and frozen remote `rename` ---
    let seal_dir = s0
        .mkdir(MkdirReq {
            parent: InodeId::ROOT,
            name: "seal_split_dir".into(),
            mode: 0o755,
            uid: 0,
            gid: 0,
        })
        .await
        .unwrap()
        .attr
        .inode_id;
    // Non-home `s2.readdir(seal_dir)` where `b"D/{seal_dir}"` is `None` MUST return `StaleDirPartitionEpoch`!
    let nonhome_rd_err = s2
        .readdir(ReaddirReq {
            parent: seal_dir,
            partition_epoch: None,
            cursor: None,
            limit: 64,
            hash_range: None,
        })
        .await
        .expect_err("non-home readdir without DirMeta must return StaleDirPartitionEpoch");
    assert!(
        matches!(nonhome_rd_err, ZulufsError::StaleDirPartitionEpoch { .. }),
        "expected StaleDirPartitionEpoch from non-home readdir, got {nonhome_rd_err:?}"
    );

    let upper_tmp = find_name_for_half("ckpt_seal.tmp", true, 0);
    let upper_dst = find_name_for_half("ckpt_seal.final", true, 1);
    let _tmp_open = s0
        .create(CreateReq {
            parent: seal_dir,
            name: upper_tmp.clone(),
            mode: 0o644,
            uid: 0,
            gid: 0,
            session_id: 5401,
            handle_id: 1,
            callback_endpoint: None,
            expected_size: None,
            alloc_view_id: 1,
        })
        .await
        .unwrap();
    s0.split_dir_subrange(SplitDirSubrangeReq {
        dir_ino: seal_dir,
        dest_shard: HomeShardId(1),
    })
    .await
    .unwrap();
    // Direct `NamespaceCmd::SealAndAtomicRename` on stale Shard 0 MUST return `StaleDirPartitionEpoch` (NEVER `EntryNotFound`!)
    let stale_seal_wr = s0
        .raft()
        .client_write(MetaRaftRequest {
            proposed_ts_ms: 60_000,
            payload: zulufs_common::encode_compact(&NamespaceCmd::SealAndAtomicRename(
                SealAndAtomicRenameReq {
                    session_id: 5401,
                    handle_id: 1,
                    tmp_parent: seal_dir,
                    tmp_name: upper_tmp.clone(),
                    dst_parent: seal_dir,
                    dst_name: upper_dst.clone(),
                    final_size: 0,
                    observed_truncate_seq: 0,
                },
            ))
            .unwrap(),
        })
        .await
        .unwrap();
    match stale_seal_wr.data {
        MetaRaftResponse::Err(werr) => assert!(
            matches!(
                ZulufsError::from(werr),
                ZulufsError::StaleDirPartitionEpoch { .. }
            ),
            "stale SealAndAtomicRename must return StaleDirPartitionEpoch"
        ),
        other => panic!("expected StaleDirPartitionEpoch, got {other:?}"),
    }

    // Freeze `[0xC000..=0xFFFF]` on Shard 1 (`seal_dir`) and attempt cross-shard `s2.rename` from
    // frozen `seal_dir` (Shard 1) into `hl_dir_s2` (Shard 2): MUST fail BEFORE `InstallDst` with
    // `StaleDirPartitionEpoch`, leaving ZERO destination dentry in `hl_dir_s2`!
    let high_q_name = (0u32..)
        .map(|i| format!("high_q_{i}"))
        .find(|n| dir_name_hash16(n.as_bytes()) >= 0xC000)
        .unwrap();
    let _ = routed_create_and_write_bytes(&srv, seal_dir, &high_q_name, 32, 5402, 1)
        .await
        .unwrap();
    s1.freeze_subrange(FreezeSubrangeReq {
        dir_ino: seal_dir,
        freeze_start: 0xC000,
        freeze_end: 0xFFFF,
        dest_shard: HomeShardId(2),
        lease_ms: 5_000,
    })
    .await
    .unwrap();
    let frozen_xrename_err = s2
        .rename(RenameReq {
            src_parent: seal_dir,
            src_name: high_q_name,
            dst_parent: hl_dir_s2,
            dst_name: "must_not_install_dst.bin".into(),
        })
        .await
        .expect_err("cross-shard rename from frozen remote source must fail early with StaleDirPartitionEpoch");
    assert!(matches!(
        frozen_xrename_err,
        ZulufsError::StaleDirPartitionEpoch { .. }
    ));
    assert!(
        s2.lookup_dentry(LookupReq {
            parent: hl_dir_s2,
            name: "must_not_install_dst.bin".into(),
        })
        .await
        .unwrap()
        .attr
        .is_none(),
        "pre-InstallDst freeze check must prevent dual-dentry installation on dst_part_shard"
    );

    // --- 5. Committed `InsertLink` + 4x Dropped Response (`TransportClosed`) Reconciles via `AbortLink` (`nlink == 2`) ---
    // Start an isolated `srv_s3` hosting `HomeShardId(3)` with a 60s background sweep interval
    // so `srv.placement()` routes `HomeShardId(3)` exclusively through `DropCommittedInsertLinkRespProxy`.
    // The proxy forwards the 1st `InsertLink` RPC to `srv_s3` (committing `b"NL/{intent_id}" = [1u8]`),
    // fails all 4 `InsertLink` attempts with `TransportClosed`, and then forwards `AbortLink` to
    // `srv_s3`, verifying `s0.link` observes `aborted.overwritten.is_some()`, clears `b"ML/"`
    // without rolling back `nlink`, and returns `Ok` with `nlink == 2`!
    let srv_s3 = MetaServer::start(
        MetaServerConfig {
            node_id: 1,
            bind_addr: "127.0.0.1:0".into(),
            shards: vec![HomeShardId(3)],
            host_placement: false,
            placement_endpoints: vec![srv.endpoint().clone()],
            background_sweep_interval: Duration::from_secs(60),
            ..MetaServerConfig::default()
        },
        Arc::new(MemoryEngine::new()),
    )
    .await
    .unwrap();
    let mut mem_s3 = BTreeMap::new();
    mem_s3.insert(1, srv_s3.endpoint().clone());
    srv_s3.initialize_cluster(mem_s3).await.unwrap();
    while !srv_s3.namespace_shard(HomeShardId(3)).unwrap().is_leader() {
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let s3 = srv_s3.namespace_shard(HomeShardId(3)).unwrap();

    struct DropCommittedInsertLinkRespProxy {
        fwd_tcp: Arc<zulufs_transport::TcpTransport>,
        real_ep: zulufs_transport::EndpointAddr,
        insert_attempts: AtomicU32,
        abort_attempts: AtomicU32,
    }
    impl zulufs_transport::RpcHandler for DropCommittedInsertLinkRespProxy {
        fn handle_rpc(
            &self,
            ctx: zulufs_transport::RpcContext,
            payload: bytes::Bytes,
        ) -> std::pin::Pin<
            Box<dyn std::future::Future<Output = zulufs_common::Result<bytes::Bytes>> + Send + '_>,
        > {
            Box::pin(async move {
                if ctx.header.op_code == zulufs_common::RpcOpCode::NsCrossShardRenameCommit as u16 {
                    let req: CrossShardRenameCommitReq =
                        zulufs_common::decode_compact(strip_auth_envelope(&ctx.header, &payload))?;
                    if matches!(req.action, CrossShardRenameAction::InsertLink { .. }) {
                        let attempt = self.insert_attempts.fetch_add(1, Ordering::SeqCst);
                        if attempt == 0 {
                            let _ = self
                                .fwd_tcp
                                .call_rpc_frame(
                                    &self.real_ep,
                                    ctx.header,
                                    payload,
                                    Duration::from_secs(3),
                                )
                                .await?;
                        }
                        return Err(ZulufsError::TransportClosed(
                            "simulated post-commit InsertLink response drop".into(),
                        ));
                    }
                    self.abort_attempts.fetch_add(1, Ordering::SeqCst);
                }
                self.fwd_tcp
                    .call_rpc_frame(&self.real_ep, ctx.header, payload, Duration::from_secs(3))
                    .await
            })
        }
    }
    let proxy_tcp = zulufs_transport::TcpTransport::new();
    let proxy_handler = Arc::new(DropCommittedInsertLinkRespProxy {
        fwd_tcp: Arc::clone(&proxy_tcp),
        real_ep: srv_s3.endpoint().clone(),
        insert_attempts: AtomicU32::new(0),
        abort_attempts: AtomicU32::new(0),
    });
    let proxy_ep = proxy_tcp
        .bind_and_serve("127.0.0.1:0", Arc::clone(&proxy_handler) as _, None)
        .await
        .unwrap();
    srv.placement()
        .register_shard(zulufs_common::PlacementRegisterShardReq {
            shard_id: HomeShardId(3),
            endpoints: vec![proxy_ep.as_str().to_owned()],
        })
        .await
        .unwrap();
    let hl_dir_s3 = s0
        .mkdir(MkdirReq {
            parent: InodeId::ROOT,
            name: "hl_dir_s3".into(),
            mode: 0o755,
            uid: 0,
            gid: 0,
        })
        .await
        .unwrap()
        .attr
        .inode_id;
    s0.pre_shard_dir(PreShardDirReq {
        dir_ino: hl_dir_s3,
        shard_ids: vec![HomeShardId(3)],
    })
    .await
    .unwrap();

    let drop_src =
        routed_create_and_write_bytes(&srv, InodeId::ROOT, "drop_resp_src.bin", 16, 5501, 1)
            .await
            .unwrap();
    let linked_attr = s0
        .link(LinkReq {
            inode_id: drop_src.inode_id,
            new_parent: hl_dir_s3,
            new_name: "committed_before_drop.bin".into(),
        })
        .await
        .expect(
            "committed InsertLink followed by dropped TCP response must recover Ok via b\"NL/\"",
        );
    proxy_tcp.shutdown();
    assert_eq!(
        proxy_handler.insert_attempts.load(Ordering::SeqCst),
        4,
        "all 4 call_remote_shard InsertLink attempts must have hit TransportClosed before AbortLink reconciled"
    );
    assert_eq!(
        proxy_handler.abort_attempts.load(Ordering::SeqCst),
        1,
        "AbortLink must have queried Shard 3 and observed b\"NL/\" == [1u8]"
    );
    assert!(
        srv.kv()
            .scan_prefix(s0.cfs().state_cf, b"ML/")
            .await
            .unwrap()
            .is_empty(),
        "AbortLink reconciliation must clear LinkIntentRecord b\"ML/\""
    );
    assert_eq!(linked_attr.nlink, 2);
    assert_eq!(
        s0.getattr(GetattrReq {
            inode_id: drop_src.inode_id
        })
        .await
        .unwrap()
        .attr
        .nlink,
        2,
        "dropped InsertLink response after commit must NEVER falsely decrement nlink back to 1"
    );
    assert!(
        s3.lookup_dentry(LookupReq {
            parent: hl_dir_s3,
            name: "committed_before_drop.bin".into(),
        })
        .await
        .unwrap()
        .attr
        .is_some()
    );

    srv_s3.shutdown().await;
    srv.shutdown().await;
}

/// Regression #1 + #5:
/// 1. Under `< 10%` root headroom with an evictable `Trash Entry`, `acquire_quota_grant` MUST NOT
///    strip `requester_shard`'s already-installed `avail_bytes` / `avail_inodes` (which previously
///    masked the deficit, skipped `Trash Entry` eviction, and oscillated `8x` into false `EDQUOT`),
///    nor ping-pong across 2-D `(bytes, inodes)` shortfalls.
/// 2. `retire_deleted_directory` deletes remote `b"KQ/{dir_ino}"` when a split quota-root directory
///    is removed via `rmdir` (`DropEmptyPartition`).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn requester_grant_preserved_below_10pct_headroom_with_trash_eviction_2d_shortfall_and_remote_kq_cleanup()
 {
    use zulufs_common::RmdirReq;
    use zulufs_meta::namespace::types::encode_ino_key3;

    let srv = start_sharded_meta(&[0, 1, 2], 0, 3_600_000).await;
    let s0 = srv.namespace_shard(HomeShardId(0)).unwrap();
    let s1 = srv.namespace_shard(HomeShardId(1)).unwrap();

    let qdir = s0
        .mkdir(MkdirReq {
            parent: InodeId::ROOT,
            name: "oscillation_qdir".into(),
            mode: 0o755,
            uid: 0,
            gid: 0,
        })
        .await
        .unwrap()
        .attr
        .inode_id;
    s0.split_dir_subrange(SplitDirSubrangeReq {
        dir_ino: qdir,
        dest_shard: HomeShardId(1),
    })
    .await
    .unwrap();
    s0.set_dir_quota(SetDirQuotaReq {
        dir_ino: qdir,
        max_bytes: 1_000,
        max_inodes: 10,
    })
    .await
    .unwrap();
    let _ = s0.run_outbox_delivery_pass().await.unwrap();

    let lower_name = |tag: &str| {
        (0u32..)
            .map(|i| format!("{tag}_l_{i}"))
            .find(|n| dir_name_hash16(n.as_bytes()) <= 0x7FFF)
            .unwrap()
    };
    let upper_name = |tag: &str| {
        (0u32..)
            .map(|i| format!("{tag}_u_{i}"))
            .find(|n| dir_name_hash16(n.as_bytes()) >= 0x8000)
            .unwrap()
    };

    // 1. Create a `200 B` file on Shard 0 and unlink it into delayed Trash (`used_bytes = 200`).
    let trash_f = lower_name("trash200");
    let _ = routed_create_and_write_bytes(&srv, qdir, &trash_f, 200, 6101, 1)
        .await
        .unwrap();
    s0.unlink(UnlinkReq {
        parent: qdir,
        name: trash_f,
    })
    .await
    .unwrap();
    assert_eq!(s0.list_trash().await.unwrap().items.len(), 1);

    // 2. Seed Shard 1 with a pre-existing `60 B` grant + extra inodes:
    //    First write `720 B` on Shard 0 (`used_bytes = 920`, `< 10%` headroom = `80 B` left!).
    let live_s0 = lower_name("live720");
    let _ = routed_create_and_write_bytes(&srv, qdir, &live_s0, 720, 6102, 1)
        .await
        .unwrap();

    //    Create two empty files on Shard 1 (`used_inodes` advances) and open a target file `f_s1`,
    //    giving Shard 1 an exact `60 B` installed byte grant by writing `60 B` then truncating/unlinking?
    //    Even simpler: create `seed60` on Shard 1, write `60 B` (acquires exact `60 B` grant under `< 10%`
    //    headroom -> `used_bytes = 980 / 1000`, `rem_b = 20 B < 10%`!), then unlink `seed60` with
    //    trash disabled? No, trash is enabled on `s1`, so instead pre-install a real `60 B` + `2 inode`
    //    grant via `AcquireQuotaGrant` + `InstallQuotaGrant` from Shard 0 -> Shard 1!
    let pre_grant = s0
        .acquire_quota_grant(zulufs_common::AcquireQuotaGrantReq {
            grant_id: (1u64 << 47) | 610_001,
            requester_shard: HomeShardId(1),
            quota_root_ino: qdir,
            min_bytes: 60,
            min_inodes: 2,
            confirmed_grant_ids: Vec::new(),
        })
        .await
        .unwrap();
    assert_eq!(
        pre_grant.granted_bytes, 60,
        "at 8% headroom (80/1000), Shard 0 steps down grant to exact 60 B"
    );
    assert!(pre_grant.granted_inodes >= 2);
    s1.raft()
        .client_write(MetaRaftRequest {
            proposed_ts_ms: 1_000,
            payload: zulufs_common::encode_compact(&NamespaceCmd::InstallQuotaGrant(pre_grant))
                .unwrap(),
        })
        .await
        .unwrap();

    // Verify precondition: Shard 0 `DirQuota` has `used_bytes == 980` (`rem_b == 20 B`),
    // Shard 1 holds `avail_bytes == 60, avail_inodes >= 2`, and Trash holds `200 B`!
    let st_before = s1
        .get_quota_grant_status(GetQuotaGrantStatusReq {
            quota_root_ino: qdir,
        })
        .await
        .unwrap();
    assert_eq!(st_before.avail_bytes, 60);
    assert!(st_before.avail_inodes >= 2);

    // 3. Now create & write `100 B` on Shard 1 (`avail_inodes >= 2` covers the 1 inode locally so
    //    `min_inodes = 0`, while `need_bytes = 100 > avail_bytes (60)` requests `min_bytes = 40 > rem_b (20)`!).
    //    Must NOT recall Shard 1's `60 B` or `avail_inodes`; MUST evict the `200 B` Trash Entry and SUCCEED!
    let target_s1 = upper_name("need100");
    let attr_100 = routed_create_and_write_bytes(&srv, qdir, &target_s1, 100, 6103, 1)
        .await
        .expect("100 B write on Shard 1 with 60 B local grant + 20 B root headroom + 200 B trash must evict trash and succeed without self-recall oscillation");
    assert_eq!(attr_100.size, 100);
    assert!(
        s0.list_trash().await.unwrap().items.is_empty(),
        "200 B Trash Entry must have been FIFO-evicted to satisfy the true 20 B shortfall"
    );
    let st_after = s1
        .get_quota_grant_status(GetQuotaGrantStatusReq {
            quota_root_ino: qdir,
        })
        .await
        .unwrap();
    assert!(
        st_after.avail_inodes >= 1,
        "Shard 1's pre-existing unused avail_inodes must NOT have been stripped during byte-deficit grant acquisition"
    );

    // 4. 2-D `(bytes, inodes)` check: tighten `max_inodes = 3` (currently 2 live files: `live720` + `need100`)
    //    while `max_bytes = 1_000` (`820 B` used). Put 1 unlinked file in Trash (`used_inodes = 3/3`),
    //    give Shard 1 `avail_bytes = 100, avail_inodes = 0`, and run a multi-op `SessionHeartbeat` / create+write!
    let trash_i = lower_name("trashi");
    let _ = routed_create_and_write_bytes(&srv, qdir, &trash_i, 10, 6104, 1)
        .await
        .unwrap();
    s0.unlink(UnlinkReq {
        parent: qdir,
        name: trash_i,
    })
    .await
    .unwrap();
    s0.set_dir_quota(SetDirQuotaReq {
        dir_ino: qdir,
        max_bytes: 1_000,
        max_inodes: 3,
    })
    .await
    .unwrap();
    let _ = s0.run_outbox_delivery_pass().await.unwrap();
    // Pre-grant `80 B, 0 inodes` on Shard 1 (`rem_i == 0` due to trash item, `rem_b == 170`).
    let g_bytes_only = s0
        .acquire_quota_grant(zulufs_common::AcquireQuotaGrantReq {
            grant_id: (1u64 << 47) | 610_002,
            requester_shard: HomeShardId(1),
            quota_root_ino: qdir,
            min_bytes: 80,
            min_inodes: 0,
            confirmed_grant_ids: Vec::new(),
        })
        .await
        .unwrap();
    s1.raft()
        .client_write(MetaRaftRequest {
            proposed_ts_ms: 2_000,
            payload: zulufs_common::encode_compact(&NamespaceCmd::InstallQuotaGrant(g_bytes_only))
                .unwrap(),
        })
        .await
        .unwrap();
    // Creating & writing `80 B` on Shard 1 needs `1 inode` (`def_i = 1` -> evicts `trashi`!) and `80 B`
    // (already held in Shard 1's `avail_bytes = 80`!). Must preserve Shard 1's `80 B` while acquiring `1 inode`!
    let two_d_file = upper_name("twod80");
    let attr_2d = routed_create_and_write_bytes(&srv, qdir, &two_d_file, 80, 6105, 1)
        .await
        .expect("inode-deficit grant acquisition must evict trash without stripping Shard 1's 80 B byte grant");
    assert_eq!(attr_2d.size, 80);
    let q_reconciled = s0
        .get_dir_quota(GetDirQuotaReq { dir_ino: qdir })
        .await
        .unwrap()
        .quota
        .unwrap();
    assert_eq!(q_reconciled.used_bytes, 720 + 100 + 80);
    assert_eq!(q_reconciled.used_inodes, 3);

    // 4b. Remote-home `Trash Entry` eviction (`it.inode_id.home_shard() != qdir.home_shard()`,
    //     born on BOTH peer Shard 2 and requester Shard 1) under `< 10%` root headroom MUST NOT
    //     strip `requester_shard` (Shard 1)'s pre-existing `(avail_bytes, avail_inodes)` inside
    //     `reclaim_quota_pressure_trash_locked`!
    let s2 = srv.namespace_shard(HomeShardId(2)).unwrap();
    let rhome_qdir = s0
        .mkdir(MkdirReq {
            parent: InodeId::ROOT,
            name: "remote_home_trash_qdir".into(),
            mode: 0o755,
            uid: 0,
            gid: 0,
        })
        .await
        .unwrap()
        .attr
        .inode_id;
    s0.split_dir_subrange(SplitDirSubrangeReq {
        dir_ino: rhome_qdir,
        dest_shard: HomeShardId(1),
    })
    .await
    .unwrap();
    let sub_s2_name = upper_name("sub_on_s2");
    let sub_s2 = s1
        .mkdir(MkdirReq {
            parent: rhome_qdir,
            name: sub_s2_name.clone(),
            mode: 0o755,
            uid: 0,
            gid: 0,
        })
        .await
        .unwrap()
        .attr
        .inode_id;
    s1.pre_shard_dir(PreShardDirReq {
        dir_ino: sub_s2,
        shard_ids: vec![HomeShardId(2)],
    })
    .await
    .unwrap();
    s0.set_dir_quota(SetDirQuotaReq {
        dir_ino: rhome_qdir,
        max_bytes: 2_000,
        max_inodes: 20,
    })
    .await
    .unwrap();
    let _ = s0.run_outbox_delivery_pass().await.unwrap();
    let _ = s1.run_outbox_delivery_pass().await.unwrap();

    // Put a `120 B` file born on Shard 2 AND a `120 B` file born on Shard 1 into Trash (`240 B`),
    // plus a `1,680 B` live file on Shard 0 (`used_bytes = 1,920 / 2,000`, `rem_b = 80 B = 4% < 10%`).
    let f_born_s2 = routed_create_and_write_bytes(&srv, sub_s2, "born_s2_trash.bin", 120, 6110, 1)
        .await
        .unwrap();
    assert_eq!(f_born_s2.inode_id.home_shard(), HomeShardId(2));
    s2.unlink(UnlinkReq {
        parent: sub_s2,
        name: "born_s2_trash.bin".into(),
    })
    .await
    .unwrap();
    tokio::time::sleep(Duration::from_millis(5)).await;
    let f_born_s1_name = upper_name("born_s1_trash");
    let f_born_s1 = routed_create_and_write_bytes(&srv, rhome_qdir, &f_born_s1_name, 120, 6111, 1)
        .await
        .unwrap();
    assert_eq!(f_born_s1.inode_id.home_shard(), HomeShardId(1));
    s1.unlink(UnlinkReq {
        parent: rhome_qdir,
        name: f_born_s1_name,
    })
    .await
    .unwrap();
    let live_fill_s0 = lower_name("fill1680");
    let _ = routed_create_and_write_bytes(&srv, rhome_qdir, &live_fill_s0, 1_680, 6112, 1)
        .await
        .unwrap();
    // Recall any leftover batch grants first so Shard 0 sits at exact `1,920 / 2,000` (`rem_b = 80 B`),
    // then pre-install `(avail_bytes = 60, avail_inodes = 3)` onto Shard 1 (`rem_b = 20 B = 1% < 10%`).
    s1.recall_quota_grant(zulufs_common::RecallQuotaGrantReq {
        recall_id: (1u64 << 47) | 611_000,
        quota_root_ino: rhome_qdir,
        expected_quota_epoch: 0,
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
    // Use `set_dir_quota` with identical `(2_000, 20)` to cleanly recall Shard 1 & Shard 2 to `(0, 0)` on ledger:
    s0.set_dir_quota(SetDirQuotaReq {
        dir_ino: rhome_qdir,
        max_bytes: 2_000,
        max_inodes: 20,
    })
    .await
    .unwrap();
    let pre_g_rhome = s0
        .acquire_quota_grant(zulufs_common::AcquireQuotaGrantReq {
            grant_id: (1u64 << 47) | 611_001,
            requester_shard: HomeShardId(1),
            quota_root_ino: rhome_qdir,
            min_bytes: 60,
            min_inodes: 3,
            confirmed_grant_ids: Vec::new(),
        })
        .await
        .unwrap();
    assert_eq!(pre_g_rhome.granted_bytes, 60);
    s1.raft()
        .client_write(MetaRaftRequest {
            proposed_ts_ms: 3_000,
            payload: zulufs_common::encode_compact(&NamespaceCmd::InstallQuotaGrant(pre_g_rhome))
                .unwrap(),
        })
        .await
        .unwrap();
    // Now Shard 0 has `rem_b = 20 B`, Shard 1 holds `(60 B, >= 3 inodes)`, and Shard 1 requests
    // `min_bytes = 180, min_inodes = 0` (needing `240 B` total -> evicts BOTH Shard-2-born AND
    // Shard-1-born Trash Entries!). Must succeed in 1 `acquire_quota_grant` RPC AND preserve
    // Shard 1's `(60 B, >= 3 inodes)`!
    let direct_g = s0
        .acquire_quota_grant(zulufs_common::AcquireQuotaGrantReq {
            grant_id: (1u64 << 47) | 611_002,
            requester_shard: HomeShardId(1),
            quota_root_ino: rhome_qdir,
            min_bytes: 180,
            min_inodes: 0,
            confirmed_grant_ids: vec![(1u64 << 47) | 611_001],
        })
        .await
        .expect("remote-home trash eviction must preserve requester floor and grant min_bytes=180 in 1 RPC");
    assert_eq!(direct_g.granted_bytes, 180);
    s1.raft()
        .client_write(MetaRaftRequest {
            proposed_ts_ms: 3_001,
            payload: zulufs_common::encode_compact(&NamespaceCmd::InstallQuotaGrant(direct_g))
                .unwrap(),
        })
        .await
        .unwrap();
    let st_rhome = s1
        .get_quota_grant_status(GetQuotaGrantStatusReq {
            quota_root_ino: rhome_qdir,
        })
        .await
        .unwrap();
    assert_eq!(
        st_rhome.avail_bytes,
        60 + 180,
        "Shard 1's pre-existing 60 B grant must be preserved across Shard-2 & Shard-1 remote-home trash eviction"
    );
    assert!(
        st_rhome.avail_inodes >= 3,
        "Shard 1's pre-existing 3 avail_inodes must NOT be stripped by remote-home trash eviction"
    );
    assert!(
        srv.kv()
            .get(s2.cfs().state_cf, &encode_ino_key3(b"KQ/", rhome_qdir))
            .await
            .unwrap()
            .is_some(),
        "Shard 2 must hold b\"KQ/{{rhome_qdir}}\" from child subdirectory grant"
    );
    s1.rmdir(RmdirReq {
        parent: rhome_qdir,
        name: sub_s2_name,
    })
    .await
    .unwrap();
    let _ = s1.run_outbox_delivery_pass().await.unwrap();
    s0.unlink(UnlinkReq {
        parent: rhome_qdir,
        name: live_fill_s0,
    })
    .await
    .unwrap();
    for item in s0.list_trash().await.unwrap().items {
        s0.purge_trash(PurgeTrashReq {
            op_id: Some(item.op_id),
        })
        .await
        .unwrap();
    }
    s0.rmdir(RmdirReq {
        parent: InodeId::ROOT,
        name: "remote_home_trash_qdir".into(),
    })
    .await
    .unwrap();
    let _ = s0.run_outbox_delivery_pass().await.unwrap();
    assert!(
        srv.kv()
            .get(s2.cfs().state_cf, &encode_ino_key3(b"KQ/", rhome_qdir))
            .await
            .unwrap()
            .is_none(),
        "rmdir of quota root must also clean up b\"KQ/\" on child-subdirectory grant shard (Shard 2)"
    );

    // 5. Verify `retire_deleted_directory` cleans up remote `b"KQ/{rm_qdir}"` on `DropEmptyPartition`!
    let rm_qdir = s0
        .mkdir(MkdirReq {
            parent: InodeId::ROOT,
            name: "rm_split_qdir".into(),
            mode: 0o755,
            uid: 0,
            gid: 0,
        })
        .await
        .unwrap()
        .attr
        .inode_id;
    s0.split_dir_subrange(SplitDirSubrangeReq {
        dir_ino: rm_qdir,
        dest_shard: HomeShardId(1),
    })
    .await
    .unwrap();
    s0.set_dir_quota(SetDirQuotaReq {
        dir_ino: rm_qdir,
        max_bytes: 4096,
        max_inodes: 4,
    })
    .await
    .unwrap();
    let _ = s0.run_outbox_delivery_pass().await.unwrap();
    let tmp_u = upper_name("rm_tmp");
    let _ = routed_create_and_write_bytes(&srv, rm_qdir, &tmp_u, 64, 6106, 1)
        .await
        .unwrap();
    assert!(
        srv.kv()
            .get(s1.cfs().state_cf, &encode_ino_key3(b"KQ/", rm_qdir))
            .await
            .unwrap()
            .is_some(),
        "Shard 1 must hold b\"KQ/{{rm_qdir}}\" after remote quota grant installation"
    );
    s1.unlink(UnlinkReq {
        parent: rm_qdir,
        name: tmp_u,
    })
    .await
    .unwrap();
    for item in s1.list_trash().await.unwrap().items {
        s1.purge_trash(PurgeTrashReq {
            op_id: Some(item.op_id),
        })
        .await
        .unwrap();
    }
    s0.rmdir(RmdirReq {
        parent: InodeId::ROOT,
        name: "rm_split_qdir".into(),
    })
    .await
    .unwrap();
    let _ = s0.run_outbox_delivery_pass().await.unwrap();
    assert!(
        srv.kv()
            .get(s1.cfs().state_cf, &encode_ino_key3(b"KQ/", rm_qdir))
            .await
            .unwrap()
            .is_none(),
        "DropEmptyPartition -> retire_deleted_directory must delete remote b\"KQ/{{rm_qdir}}\" on Shard 1"
    );

    srv.shutdown().await;
}

/// Regression #2:
/// 1. `apply_freeze_subrange` enforces strict mutual exclusion (`Busy`) against active
///    `frozen_subrange`, `installing_subrange`, and unexpired `b"W/{dir_ino}"`, and validates
///    `dm.partitions` ownership (`StaleDirPartitionEpoch`).
/// 2. Overwriting an unswept expired `b"W/{dir_ino}"` atomically stages `AbortPartitionSplit` in
///    the SAME `KvWriteBatch` and bumps `shipped_epoch` strictly above the aborted epoch.
/// 3. `apply_commit_partition_split` validates `b"W/{dir_ino}"` (`expires_at_ms`, `freeze_start/end`,
///    `dest_shard`, `shipped_epoch`, and `(old_start, old_end)` in `dm.partitions`), preventing ABA commits.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn freeze_subrange_mutual_exclusion_aba_commit_rejection_and_unswept_expired_intent_abort_outbox()
 {
    use zulufs_common::{
        CommitPartitionSplitReq, DirectoryPartitionRange, FreezeSubrangeReq,
        InstallPartitionEntriesReq, ReaddirReq,
    };

    let kv = Arc::new(MemoryEngine::new());
    let srv = MetaServer::start(
        MetaServerConfig {
            node_id: 1,
            bind_addr: "127.0.0.1:0".into(),
            shards: vec![HomeShardId(0), HomeShardId(1), HomeShardId(2)],
            namespace: NamespaceConfig {
                home_shard: HomeShardId(0),
                session_grace_ms: 60_000,
                split_threshold: 0,
                trash_retention_ms: 0,
            },
            // Disable background 30ms sweep so unswept expired `b"W/"` is tested deterministically!
            background_sweep_interval: Duration::from_secs(60),
            ..MetaServerConfig::default()
        },
        kv,
    )
    .await
    .unwrap();
    let mut members = BTreeMap::new();
    members.insert(1, srv.endpoint().clone());
    srv.initialize_cluster(members).await.unwrap();
    while !(srv.placement().is_leader()
        && srv.namespace_shard(HomeShardId(0)).unwrap().is_leader()
        && srv.namespace_shard(HomeShardId(1)).unwrap().is_leader()
        && srv.namespace_shard(HomeShardId(2)).unwrap().is_leader())
    {
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let ep = srv.endpoint().as_str().to_owned();
    for sh in [HomeShardId(0), HomeShardId(1), HomeShardId(2)] {
        srv.placement()
            .register_shard(zulufs_common::PlacementRegisterShardReq {
                shard_id: sh,
                endpoints: vec![ep.clone()],
            })
            .await
            .unwrap();
    }
    let s0 = srv.namespace_shard(HomeShardId(0)).unwrap();
    let s1 = srv.namespace_shard(HomeShardId(1)).unwrap();
    let s2 = srv.namespace_shard(HomeShardId(2)).unwrap();
    s0.bootstrap_root().await.unwrap();

    let dir = s0
        .mkdir(MkdirReq {
            parent: InodeId::ROOT,
            name: "aba_split_dir".into(),
            mode: 0o755,
            uid: 0,
            gid: 0,
        })
        .await
        .unwrap()
        .attr
        .inode_id;

    let mut upper_entries = Vec::new();
    for i in 0..8u32 {
        let up = (i * 100..)
            .map(|k| format!("aba_up_{k}"))
            .find(|n| dir_name_hash16(n.as_bytes()) >= 0x8000)
            .unwrap();
        let attr = routed_create(&srv, dir, &up, 6200, u64::from(i) + 1)
            .await
            .unwrap();
        upper_entries.push(DirEntry {
            inode_id: attr.inode_id,
            file_type: attr.file_type,
            name: bytes::Bytes::from(up),
        });
    }

    // 1. Non-owner shard (`s1`) attempting `freeze_subrange` MUST fail with `StaleDirPartitionEpoch`!
    //    First give `s1` a stale/partial DirMeta via `split` of another dir, and also test on `dir` after split.
    //    Start Attempt A on `s0`: freeze `[0x8000..=0xFFFF] -> Shard 1` with `500 ms` lease.
    let frozen_a = s0
        .freeze_subrange(FreezeSubrangeReq {
            dir_ino: dir,
            freeze_start: 0x8000,
            freeze_end: 0xFFFF,
            dest_shard: HomeShardId(1),
            lease_ms: 500,
        })
        .await
        .unwrap();
    let ep_a = frozen_a.max_partition_epoch() + 1;

    // 2. Active `frozen_subrange` / `b"W/"` mutual exclusion: second `freeze_subrange` (same or different
    //    range/dest) and conflicting `split_dir_subrange(dest_shard: Shard 2)` MUST fail with `Busy`!
    let dup_freeze_err = s0
        .freeze_subrange(FreezeSubrangeReq {
            dir_ino: dir,
            freeze_start: 0x8000,
            freeze_end: 0xFFFF,
            dest_shard: HomeShardId(1),
            lease_ms: 5_000,
        })
        .await
        .expect_err("concurrent freeze_subrange during active freeze must return Busy");
    assert!(matches!(dup_freeze_err, ZulufsError::Busy(_)));

    let conflict_split_err = s0
        .split_dir_subrange(SplitDirSubrangeReq {
            dir_ino: dir,
            dest_shard: HomeShardId(2),
        })
        .await
        .expect_err("split_dir_subrange to Shard 2 while frozen for Shard 1 must return Busy");
    assert!(matches!(conflict_split_err, ZulufsError::Busy(_)));

    // Ship unfinalized Page 1 to Shard 1 at `ep_a` (activates `installing_subrange` on Shard 1!).
    let right_a = DirectoryPartitionRange::new(0x8000, 0xFFFF, HomeShardId(1), ep_a).unwrap();
    s1.install_partition_entries(InstallPartitionEntriesReq {
        dir_ino: dir,
        parent_ino: InodeId::ROOT,
        partition: right_a,
        quota_root_ino: None,
        entries: upper_entries[..4].to_vec(),
        append_batch: false,
        final_batch: false,
    })
    .await
    .unwrap();
    // `freeze_subrange` on Shard 1 while `installing_subrange` is active MUST return `Busy`!
    let installing_busy = s1
        .freeze_subrange(FreezeSubrangeReq {
            dir_ino: dir,
            freeze_start: 0xC000,
            freeze_end: 0xFFFF,
            dest_shard: HomeShardId(2),
            lease_ms: 5_000,
        })
        .await
        .expect_err("freeze_subrange while installing_subrange is active must return Busy");
    assert!(matches!(installing_busy, ZulufsError::Busy(_)));

    // 3. Let Attempt A's `500 ms` freeze expire WITHOUT running `sweep_expired_freezes_and_trash`!
    tokio::time::sleep(Duration::from_millis(560)).await;
    assert!(
        srv.kv()
            .get(
                s0.cfs().state_cf,
                &zulufs_meta::namespace::types::encode_ino_key(b"W/", dir)
            )
            .await
            .unwrap()
            .is_some(),
        "unswept expired b\"W/\" must still exist in state_cf before Attempt B"
    );

    // 4. Attempt B overwrites unswept expired `b"W/"` targeting `Shard 2`: MUST atomically stage
    //    `AbortPartitionSplit(dest_shard = Shard 1, shipped_epoch = ep_a)` in `b"U/"`!
    let frozen_b = s0
        .freeze_subrange(FreezeSubrangeReq {
            dir_ino: dir,
            freeze_start: 0x8000,
            freeze_end: 0xFFFF,
            dest_shard: HomeShardId(2),
            lease_ms: 20_000,
        })
        .await
        .expect(
            "freeze_subrange after prior lease expired must succeed and stage AbortPartitionSplit",
        );
    let ep_b = frozen_b.max_partition_epoch() + 1;
    assert!(
        ep_b > ep_a,
        "new shipped_epoch ({ep_b}) must strictly exceed aborted epoch ({ep_a})"
    );

    let outbox_rows = srv
        .kv()
        .scan_prefix(s0.cfs().state_cf, PREFIX_OUTBOX)
        .await
        .unwrap();
    let saw_abort_for_s1 = outbox_rows.iter().any(|(_k, v)| {
        zulufs_common::decode_compact::<CrossShardOutboxItem>(v).is_ok_and(|it| {
            it.target_shard == HomeShardId(1)
                && matches!(
                    it.op,
                    CrossShardOutboxOp::AbortPartitionSplit {
                        dir_ino: d,
                        start_hash: 0x8000,
                        end_hash: 0xFFFF,
                        shipped_epoch,
                        ..
                    } if d == dir && shipped_epoch == ep_a
                )
        })
    });
    assert!(
        saw_abort_for_s1,
        "overwriting unswept expired b\"W/\" must stage AbortPartitionSplit for Shard 1 in the same KvWriteBatch"
    );

    // 5. ABA `CommitPartitionSplit` attacks:
    //    5a) Delayed `CommitPartitionSplit` from Attempt A (`dest_shard = Shard 1, epoch = ep_a`) MUST fail!
    let left_a = DirectoryPartitionRange::new(0x0000, 0x7FFF, HomeShardId(0), ep_a).unwrap();
    let stale_commit_a = s0
        .commit_partition_split(CommitPartitionSplitReq {
            dir_ino: dir,
            new_local_partition: left_a,
            shipped_partition: right_a,
            migrated_names: Vec::new(),
            delete_by_shipped_range: true,
        })
        .await
        .expect_err("ABA CommitPartitionSplit from expired Attempt A (Shard 1) must be rejected");
    assert!(matches!(stale_commit_a, ZulufsError::Busy(_)));

    //    5b) Same-shard stale-epoch `CommitPartitionSplit` (`dest_shard = Shard 2`, but `epoch = ep_a != ep_b`) MUST ALSO fail!
    let forged_right_old_ep =
        DirectoryPartitionRange::new(0x8000, 0xFFFF, HomeShardId(2), ep_a).unwrap();
    let stale_ep_commit = s0
        .commit_partition_split(CommitPartitionSplitReq {
            dir_ino: dir,
            new_local_partition: left_a,
            shipped_partition: forged_right_old_ep,
            migrated_names: Vec::new(),
            delete_by_shipped_range: true,
        })
        .await
        .expect_err("ABA CommitPartitionSplit with stale shipped_epoch must be rejected");
    assert!(matches!(stale_ep_commit, ZulufsError::Busy(_)));

    // 6. Deliver outbox (cleans up Shard 1's aborted staging!) and complete Attempt B onto Shard 2!
    let _ = s0.run_outbox_delivery_pass().await.unwrap();
    assert!(
        s1.get_dir_meta(GetDirMetaReq { dir_ino: dir })
            .await
            .is_err(),
        "staged AbortPartitionSplit from overwritten expired b\"W/\" must clean up Shard 1"
    );
    // 6a) Delayed pre-abort `InstallPartitionEntries(right_a, ep_a)` arriving at Shard 1 AFTER
    //     `AbortPartitionSplit` deleted Shard 1's `b"D/{dir}"` MUST be fenced by `b"DA/{dir}"`!
    let late_aborted_install = s1
        .install_partition_entries(InstallPartitionEntriesReq {
            dir_ino: dir,
            parent_ino: InodeId::ROOT,
            partition: right_a,
            quota_root_ino: None,
            entries: upper_entries.clone(),
            append_batch: false,
            final_batch: true,
        })
        .await
        .expect_err(
            "delayed InstallPartitionEntries at aborted ep_a must be rejected by b\"DA/\" fence",
        );
    assert!(matches!(
        late_aborted_install,
        ZulufsError::StaleDirPartitionEpoch { .. }
    ));
    assert!(
        s1.get_dir_meta(GetDirMetaReq { dir_ino: dir })
            .await
            .is_err(),
        "Shard 1 must remain completely clean after rejecting late pre-abort InstallPartitionEntries"
    );

    let left_b = DirectoryPartitionRange::new(0x0000, 0x7FFF, HomeShardId(0), ep_b).unwrap();
    let right_b = DirectoryPartitionRange::new(0x8000, 0xFFFF, HomeShardId(2), ep_b).unwrap();
    // Install Attempt B on Shard 2 as a 2-page transfer (`final_batch: false` then `append_batch: true, final_batch: true`):
    s2.install_partition_entries(InstallPartitionEntriesReq {
        dir_ino: dir,
        parent_ino: InodeId::ROOT,
        partition: right_b,
        quota_root_ino: None,
        entries: upper_entries[..4].to_vec(),
        append_batch: false,
        final_batch: false,
    })
    .await
    .unwrap();
    s2.install_partition_entries(InstallPartitionEntriesReq {
        dir_ino: dir,
        parent_ino: InodeId::ROOT,
        partition: right_b,
        quota_root_ino: None,
        entries: upper_entries[4..].to_vec(),
        append_batch: true,
        final_batch: true,
    })
    .await
    .unwrap();
    s0.commit_partition_split(CommitPartitionSplitReq {
        dir_ino: dir,
        new_local_partition: left_b,
        shipped_partition: right_b,
        migrated_names: Vec::new(),
        delete_by_shipped_range: true,
    })
    .await
    .expect("matching CommitPartitionSplit for Attempt B must commit cleanly");

    // 6b) Once `right_b` is live on Shard 2, unlink one Page-2 entry and replay a delayed/duplicate
    //     `append_batch: true` page at `ep_b`: MUST be a pure read-only no-op and NEVER resurrect
    //     the unlinked live dentry or inflate `local_dentry_count`!
    let unlinked_live_name = std::str::from_utf8(&upper_entries[5].name)
        .unwrap()
        .to_owned();
    let pre_confirm_err = s2
        .unlink(UnlinkReq {
            parent: dir,
            name: unlinked_live_name.clone(),
        })
        .await
        .expect_err("Shard 2 must remain fenced until Shard 0 delivers ConfirmPartitionSplit");
    assert!(matches!(
        pre_confirm_err,
        ZulufsError::StaleDirPartitionEpoch { .. }
    ));
    let _ = s0.run_outbox_delivery_pass().await.unwrap();
    s2.unlink(UnlinkReq {
        parent: dir,
        name: unlinked_live_name.clone(),
    })
    .await
    .unwrap();
    s2.install_partition_entries(InstallPartitionEntriesReq {
        dir_ino: dir,
        parent_ino: InodeId::ROOT,
        partition: right_b,
        quota_root_ino: None,
        entries: upper_entries[4..].to_vec(),
        append_batch: true,
        final_batch: true,
    })
    .await
    .unwrap();
    assert!(
        s2.lookup_dentry(LookupReq {
            parent: dir,
            name: unlinked_live_name.clone(),
        })
        .await
        .unwrap()
        .attr
        .is_none(),
        "duplicate append_batch replay on an active partition must NEVER resurrect an unlinked dentry"
    );
    // Re-create it so `rd2.entries.len() == 8` below still holds:
    let _ = routed_create(&srv, dir, &unlinked_live_name, 6299, 1)
        .await
        .unwrap();

    // Non-owner `s0` attempting to freeze `[0x8000..=0xFFFF]` AFTER ownership moved to Shard 2
    // MUST now return `StaleDirPartitionEpoch`!
    let non_owner_err = s0
        .freeze_subrange(FreezeSubrangeReq {
            dir_ino: dir,
            freeze_start: 0x8000,
            freeze_end: 0xFFFF,
            dest_shard: HomeShardId(1),
            lease_ms: 5_000,
        })
        .await
        .expect_err("freeze_subrange on range no longer owned by self_shard must return StaleDirPartitionEpoch");
    assert!(matches!(
        non_owner_err,
        ZulufsError::StaleDirPartitionEpoch { .. }
    ));

    let rd2 = s2
        .readdir(ReaddirReq {
            parent: dir,
            partition_epoch: None,
            cursor: None,
            limit: 100,
            hash_range: None,
        })
        .await
        .unwrap();
    assert_eq!(rd2.entries.len(), 8);

    // 7. Concurrent `split_dir_subrange` + `run_auto_split_pass` serialize cleanly under `auto_split_lock`!
    let conc_dir = s0
        .mkdir(MkdirReq {
            parent: InodeId::ROOT,
            name: "conc_lock_dir".into(),
            mode: 0o755,
            uid: 0,
            gid: 0,
        })
        .await
        .unwrap()
        .attr
        .inode_id;
    for i in 0..16u32 {
        let _ = routed_create(&srv, conc_dir, &format!("cl_{i}"), 6201, u64::from(i) + 1)
            .await
            .unwrap();
    }
    let s0_a = Arc::clone(s0);
    let s0_b = Arc::clone(s0);
    let (res_split, res_auto) = tokio::join!(
        s0_a.split_dir_subrange(SplitDirSubrangeReq {
            dir_ino: conc_dir,
            dest_shard: HomeShardId(1),
        }),
        s0_b.run_auto_split_pass()
    );
    assert!(res_split.is_ok() && res_auto.is_ok());

    srv.shutdown().await;
}

/// Regression #3:
/// 1. `restore_trash` and `rename` preserve `b"HI/{op_id}"` / `b"M/{intent_id}"` when remote
///    `RestoreTrashDentry` / `InstallDst` commits on the destination shard before dropping the RPC
///    response (`TransportClosed`), protecting restored live inodes from `purge_trash` / quota
///    eviction and rolling forward `RemoveSrc` cleanly on sweep.
/// 2. `sweep_expired_freezes_and_trash` retains `b"M/{intent_id}"` on `StaleDirPartitionEpoch` or
///    `TransportClosed` from `NsLookupDentry` instead of folding errors to `dst_installed = false`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn post_commit_dropped_response_preserves_restore_and_rename_intents_and_sweep_retains_on_stale_epoch()
 {
    use std::sync::atomic::{AtomicBool, AtomicU32};
    use zulufs_common::{DirectoryPartitionRange, InstallPartitionEntriesReq};
    use zulufs_meta::namespace::types::{
        PREFIX_RENAME_INTENT, PREFIX_TRASH_RESTORE_INTENT, RenameIntentRecord, encode_u64_key3,
    };

    let srv = MetaServer::start(
        MetaServerConfig {
            node_id: 1,
            bind_addr: "127.0.0.1:0".into(),
            shards: vec![HomeShardId(0), HomeShardId(1)],
            namespace: NamespaceConfig {
                home_shard: HomeShardId(0),
                session_grace_ms: 60_000,
                split_threshold: 0,
                trash_retention_ms: 3_600_000,
            },
            background_sweep_interval: Duration::from_secs(60),
            ..MetaServerConfig::default()
        },
        Arc::new(MemoryEngine::new()),
    )
    .await
    .unwrap();
    let mut mem = BTreeMap::new();
    mem.insert(1, srv.endpoint().clone());
    srv.initialize_cluster(mem).await.unwrap();
    while !(srv.placement().is_leader()
        && srv.namespace_shard(HomeShardId(0)).unwrap().is_leader()
        && srv.namespace_shard(HomeShardId(1)).unwrap().is_leader())
    {
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let ep = srv.endpoint().as_str().to_owned();
    for sh in [HomeShardId(0), HomeShardId(1)] {
        srv.placement()
            .register_shard(zulufs_common::PlacementRegisterShardReq {
                shard_id: sh,
                endpoints: vec![ep.clone()],
            })
            .await
            .unwrap();
    }
    let s0 = srv.namespace_shard(HomeShardId(0)).unwrap();
    s0.bootstrap_root().await.unwrap();

    let srv_s3 = MetaServer::start(
        MetaServerConfig {
            node_id: 1,
            bind_addr: "127.0.0.1:0".into(),
            shards: vec![HomeShardId(3)],
            host_placement: false,
            placement_endpoints: vec![srv.endpoint().clone()],
            background_sweep_interval: Duration::from_secs(60),
            ..MetaServerConfig::default()
        },
        Arc::new(MemoryEngine::new()),
    )
    .await
    .unwrap();
    let mut mem_s3 = BTreeMap::new();
    mem_s3.insert(1, srv_s3.endpoint().clone());
    srv_s3.initialize_cluster(mem_s3).await.unwrap();
    while !srv_s3.namespace_shard(HomeShardId(3)).unwrap().is_leader() {
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let s3 = srv_s3.namespace_shard(HomeShardId(3)).unwrap();

    struct AmbiguousDentryCommitProxy {
        fwd_tcp: Arc<zulufs_transport::TcpTransport>,
        real_ep: zulufs_transport::EndpointAddr,
        drop_restore_resp: AtomicBool,
        restore_attempts: AtomicU32,
        drop_install_dst_resp: AtomicBool,
        fail_install_dst_domain: AtomicBool,
        install_dst_attempts: AtomicU32,
        fail_lookup_transport: AtomicBool,
        fail_lookup_stale_epoch: AtomicBool,
    }
    impl zulufs_transport::RpcHandler for AmbiguousDentryCommitProxy {
        fn handle_rpc(
            &self,
            ctx: zulufs_transport::RpcContext,
            payload: bytes::Bytes,
        ) -> std::pin::Pin<
            Box<dyn std::future::Future<Output = zulufs_common::Result<bytes::Bytes>> + Send + '_>,
        > {
            Box::pin(async move {
                if ctx.header.op_code == zulufs_common::RpcOpCode::NsLookupDentry as u16 {
                    if self.fail_lookup_transport.load(Ordering::SeqCst) {
                        return Err(ZulufsError::TransportClosed(
                            "simulated LookupDentry transport drop during sweep".into(),
                        ));
                    }
                    if self.fail_lookup_stale_epoch.load(Ordering::SeqCst) {
                        return Err(ZulufsError::StaleDirPartitionEpoch {
                            expected: 99,
                            actual: 1,
                        });
                    }
                }
                if ctx.header.op_code == zulufs_common::RpcOpCode::NsCrossShardRenameCommit as u16 {
                    let req: CrossShardRenameCommitReq =
                        zulufs_common::decode_compact(strip_auth_envelope(&ctx.header, &payload))?;
                    match req.action {
                        CrossShardRenameAction::RestoreTrashDentry { .. }
                            if self.drop_restore_resp.load(Ordering::SeqCst) =>
                        {
                            let n = self.restore_attempts.fetch_add(1, Ordering::SeqCst);
                            if n == 0 {
                                let _ = self
                                    .fwd_tcp
                                    .call_rpc_frame(
                                        &self.real_ep,
                                        ctx.header,
                                        payload,
                                        Duration::from_secs(3),
                                    )
                                    .await?;
                            }
                            return Err(ZulufsError::TransportClosed(
                                "simulated post-commit RestoreTrashDentry response drop".into(),
                            ));
                        }
                        CrossShardRenameAction::InstallDst { .. }
                            if self.fail_install_dst_domain.load(Ordering::SeqCst) =>
                        {
                            return Err(ZulufsError::DirectoryNotEmpty(
                                "concurrently populated target directory".into(),
                            ));
                        }
                        CrossShardRenameAction::InstallDst { .. }
                            if self.drop_install_dst_resp.load(Ordering::SeqCst) =>
                        {
                            let n = self.install_dst_attempts.fetch_add(1, Ordering::SeqCst);
                            if n == 0 {
                                let _ = self
                                    .fwd_tcp
                                    .call_rpc_frame(
                                        &self.real_ep,
                                        ctx.header,
                                        payload,
                                        Duration::from_secs(3),
                                    )
                                    .await?;
                            }
                            return Err(ZulufsError::TransportClosed(
                                "simulated post-commit InstallDst response drop".into(),
                            ));
                        }
                        _ => {}
                    }
                }
                self.fwd_tcp
                    .call_rpc_frame(&self.real_ep, ctx.header, payload, Duration::from_secs(3))
                    .await
            })
        }
    }

    let proxy_tcp = zulufs_transport::TcpTransport::new();
    let proxy = Arc::new(AmbiguousDentryCommitProxy {
        fwd_tcp: Arc::clone(&proxy_tcp),
        real_ep: srv_s3.endpoint().clone(),
        drop_restore_resp: AtomicBool::new(true),
        restore_attempts: AtomicU32::new(0),
        drop_install_dst_resp: AtomicBool::new(false),
        fail_install_dst_domain: AtomicBool::new(false),
        install_dst_attempts: AtomicU32::new(0),
        fail_lookup_transport: AtomicBool::new(false),
        fail_lookup_stale_epoch: AtomicBool::new(false),
    });
    let proxy_ep = proxy_tcp
        .bind_and_serve("127.0.0.1:0", Arc::clone(&proxy) as _, None)
        .await
        .unwrap();
    srv.placement()
        .register_shard(zulufs_common::PlacementRegisterShardReq {
            shard_id: HomeShardId(3),
            endpoints: vec![proxy_ep.as_str().to_owned()],
        })
        .await
        .unwrap();

    // --- Part A: `restore_trash` post-commit `TransportClosed` preserves `b"HI/{op_id}"` ---
    let tdir = s0
        .mkdir(MkdirReq {
            parent: InodeId::ROOT,
            name: "post_split_trash_dir".into(),
            mode: 0o755,
            uid: 0,
            gid: 0,
        })
        .await
        .unwrap()
        .attr
        .inode_id;
    let upper_f = (0u32..)
        .map(|i| format!("rest_up_{i}"))
        .find(|n| dir_name_hash16(n.as_bytes()) >= 0x8000)
        .unwrap();
    let f_attr = routed_create_and_write_bytes(&srv, tdir, &upper_f, 128, 6301, 1)
        .await
        .unwrap();
    s0.unlink(UnlinkReq {
        parent: tdir,
        name: upper_f.clone(),
    })
    .await
    .unwrap();
    let op_id = s0.list_trash().await.unwrap().items[0].op_id;

    // Split `tdir` `[0x8000..=0xFFFF]` onto Shard 3!
    s0.split_dir_subrange(SplitDirSubrangeReq {
        dir_ino: tdir,
        dest_shard: HomeShardId(3),
    })
    .await
    .unwrap();

    let restore_err = s0
        .restore_trash(RestoreTrashReq { op_id })
        .await
        .expect_err("proxy dropped RestoreTrashDentry response with TransportClosed");
    assert!(matches!(restore_err, ZulufsError::TransportClosed(_)));
    assert_eq!(proxy.restore_attempts.load(Ordering::SeqCst), 4);

    // Dentry WAS committed on Shard 3, AND `b"HI/{op_id}"` MUST still exist on Shard 0!
    assert!(
        s3.lookup_dentry(LookupReq {
            parent: tdir,
            name: upper_f.clone(),
        })
        .await
        .unwrap()
        .attr
        .is_some(),
        "Shard 3 committed RestoreTrashDentry before response dropped"
    );
    let hi_raw = srv
        .kv()
        .get(s0.cfs().state_cf, &encode_u64_key3(b"HI/", op_id))
        .await
        .unwrap()
        .expect("b\"HI/{op_id}\" MUST NOT be cleared on ambiguous TransportClosed");

    // `purge_trash` MUST be blocked by `b"HI/{op_id}"` so the live restored file is NEVER destroyed!
    let purge_attempt = s0
        .purge_trash(PurgeTrashReq { op_id: Some(op_id) })
        .await
        .unwrap();
    assert_eq!(
        purge_attempt.purged, 0,
        "retained b\"HI/\" must protect already-restored inode from purge_trash"
    );
    assert_eq!(
        s0.getattr(GetattrReq {
            inode_id: f_attr.inode_id,
        })
        .await
        .unwrap()
        .attr
        .nlink,
        1
    );

    // Expire `b"HI/{op_id}"` and recover proxy: sweep MUST roll forward via `b"HR/"` and complete!
    proxy.drop_restore_resp.store(false, Ordering::SeqCst);
    let mut hi_rec: TrashRestoreIntentRecord = zulufs_common::decode_compact(&hi_raw).unwrap();
    hi_rec.expires_at_ms = 1;
    s0.raft()
        .client_write(MetaRaftRequest {
            proposed_ts_ms: u64::MAX / 2,
            payload: zulufs_common::encode_compact(&NamespaceCmd::RecordTrashRestoreIntent(hi_rec))
                .unwrap(),
        })
        .await
        .unwrap();

    let swept_a = s0.sweep_expired_freezes_and_trash().await.unwrap();
    assert!(swept_a >= 1);
    assert!(s0.list_trash().await.unwrap().items.is_empty());
    assert!(
        srv.kv()
            .scan_prefix(s0.cfs().state_cf, PREFIX_TRASH_RESTORE_INTENT)
            .await
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        s0.getattr(GetattrReq {
            inode_id: f_attr.inode_id,
        })
        .await
        .unwrap()
        .attr
        .nlink,
        1
    );

    // --- Part B: `rename` post-commit `TransportClosed` preserves `b"M/{intent_id}"`, and sweep
    //             retains `b"M/{intent_id}"` across `TransportClosed` & `StaleDirPartitionEpoch` ---
    let rdst_s3 = s0
        .mkdir(MkdirReq {
            parent: InodeId::ROOT,
            name: "rename_dst_s3".into(),
            mode: 0o755,
            uid: 0,
            gid: 0,
        })
        .await
        .unwrap()
        .attr
        .inode_id;
    s0.pre_shard_dir(PreShardDirReq {
        dir_ino: rdst_s3,
        shard_ids: vec![HomeShardId(3)],
    })
    .await
    .unwrap();
    let mv_src =
        routed_create_and_write_bytes(&srv, InodeId::ROOT, "mv_ambig_src.bin", 64, 6302, 1)
            .await
            .unwrap();

    proxy.drop_install_dst_resp.store(true, Ordering::SeqCst);
    let rn_err = s0
        .rename(RenameReq {
            src_parent: InodeId::ROOT,
            src_name: "mv_ambig_src.bin".into(),
            dst_parent: rdst_s3,
            dst_name: "mv_ambig_dst.bin".into(),
        })
        .await
        .expect_err("proxy dropped InstallDst response with TransportClosed");
    assert!(matches!(rn_err, ZulufsError::TransportClosed(_)));
    assert_eq!(proxy.install_dst_attempts.load(Ordering::SeqCst), 4);
    proxy.drop_install_dst_resp.store(false, Ordering::SeqCst);

    let m_rows = srv
        .kv()
        .scan_prefix(s0.cfs().state_cf, PREFIX_RENAME_INTENT)
        .await
        .unwrap();
    assert_eq!(
        m_rows.len(),
        1,
        "b\"M/{{intent_id}}\" MUST be preserved on ambiguous InstallDst TransportClosed"
    );
    let mut m_rec: RenameIntentRecord = zulufs_common::decode_compact(&m_rows[0].1).unwrap();
    m_rec.expires_at_ms = 1;
    s0.raft()
        .client_write(MetaRaftRequest {
            proposed_ts_ms: 1,
            payload: zulufs_common::encode_compact(&NamespaceCmd::RecordRenameIntent(m_rec))
                .unwrap(),
        })
        .await
        .unwrap();

    // 1) Sweep while `NsLookupDentry` fails with `TransportClosed`: MUST retain `b"M/"`!
    proxy.fail_lookup_transport.store(true, Ordering::SeqCst);
    let _ = s0.sweep_expired_freezes_and_trash().await.unwrap();
    proxy.fail_lookup_transport.store(false, Ordering::SeqCst);
    assert_eq!(
        srv.kv()
            .scan_prefix(s0.cfs().state_cf, PREFIX_RENAME_INTENT)
            .await
            .unwrap()
            .len(),
        1,
        "sweep MUST retain b\"M/\" when LookupDentry returns TransportClosed"
    );

    // 2) Sweep while `NsLookupDentry` fails with `StaleDirPartitionEpoch` (both via proxy AND real
    //    `installing_subrange` on Shard 3!): MUST retain `b"M/"`!
    proxy.fail_lookup_stale_epoch.store(true, Ordering::SeqCst);
    let _ = s0.sweep_expired_freezes_and_trash().await.unwrap();
    proxy.fail_lookup_stale_epoch.store(false, Ordering::SeqCst);
    assert_eq!(
        srv.kv()
            .scan_prefix(s0.cfs().state_cf, PREFIX_RENAME_INTENT)
            .await
            .unwrap()
            .len(),
        1,
        "sweep MUST retain b\"M/\" when LookupDentry returns StaleDirPartitionEpoch"
    );

    // Also test a REAL unfinalized multi-page split (`installing_subrange` active, zero proxy fault
    // injection!) on `Shard 1`: pre-shard `rdst_s1` to `Shard 1`, wipe `Shard 1`'s local `DirMeta`
    // via `AbortPartitionSplit` (or stage Page 1 `final_batch: false` before `Shard 1` activates
    // `dm.partitions`) so `Shard 0` routes `eff_dst_shard = Shard 1` while `Shard 1`'s real
    // `lookup_dentry` returns `Err(ZulufsError::StaleDirPartitionEpoch)`!
    let s1 = srv.namespace_shard(HomeShardId(1)).unwrap();
    s1.apply_outbox_op(ApplyOutboxOpReq {
        item: CrossShardOutboxItem {
            op_id: (1u64 << 47) | 630_901,
            target_shard: HomeShardId(1),
            op: CrossShardOutboxOp::AbortPartitionSplit {
                dir_ino: rdst_s3,
                start_hash: 0,
                end_hash: u16::MAX,
                shipped_epoch: 10,
                restore_owner_shard: HomeShardId(3),
            },
        },
        sender_acked_watermark: None,
    })
    .await
    .unwrap();
    // Install Page 1 (`final_batch: false`) of `rdst_s3` onto `Shard 1` (sets `installing_subrange`
    // with `dm.partitions` still empty on `Shard 1`), and temporarily point `rdst_s3` on `Shard 0`
    // to `Shard 1`? Better yet: create a dedicated `rdst_real_s1` on `Shard 0`, commit its split
    // table to `Shard 1` on `Shard 0` while `Shard 1` only has Page 1 (`final_batch: false`)!
    let rdst_real_s1 = s0
        .mkdir(MkdirReq {
            parent: InodeId::ROOT,
            name: "rename_dst_real_installing_s1".into(),
            mode: 0o755,
            uid: 0,
            gid: 0,
        })
        .await
        .unwrap()
        .attr
        .inode_id;
    s0.pre_shard_dir(PreShardDirReq {
        dir_ino: rdst_real_s1,
        shard_ids: vec![HomeShardId(1)],
    })
    .await
    .unwrap();
    s1.apply_outbox_op(ApplyOutboxOpReq {
        item: CrossShardOutboxItem {
            op_id: (1u64 << 47) | 630_903,
            target_shard: HomeShardId(1),
            op: CrossShardOutboxOp::AbortPartitionSplit {
                dir_ino: rdst_real_s1,
                start_hash: 0,
                end_hash: u16::MAX,
                shipped_epoch: 3,
                restore_owner_shard: HomeShardId(0),
            },
        },
        sender_acked_watermark: None,
    })
    .await
    .unwrap();
    let mv_src2 =
        routed_create_and_write_bytes(&srv, InodeId::ROOT, "mv_real_inst_src.bin", 32, 6303, 1)
            .await
            .unwrap();
    // Stage Page 1 (`final_batch: false`) on `Shard 1` (`installing_subrange = [0..=0xFFFF]`):
    let part_s1 = DirectoryPartitionRange::new(0, u16::MAX, HomeShardId(1), 5).unwrap();
    s1.install_partition_entries(InstallPartitionEntriesReq {
        dir_ino: rdst_real_s1,
        parent_ino: InodeId::ROOT,
        partition: part_s1,
        quota_root_ino: None,
        entries: vec![DirEntry {
            inode_id: mv_src2.inode_id,
            file_type: mv_src2.file_type,
            name: bytes::Bytes::from_static(b"mv_real_inst_dst.bin"),
        }],
        append_batch: false,
        final_batch: false,
    })
    .await
    .unwrap();
    // Update `Shard 0`'s partition table for `rdst_real_s1` to route to `Shard 1`:
    s0.apply_outbox_op(ApplyOutboxOpReq {
        item: CrossShardOutboxItem {
            op_id: (1u64 << 47) | 630_902,
            target_shard: HomeShardId(0),
            op: CrossShardOutboxOp::UpdateDirPartitionTable {
                dir_ino: rdst_real_s1,
                old_range_start: 0,
                old_range_end: u16::MAX,
                new_left: DirectoryPartitionRange::new(0, 0, HomeShardId(1), 5).unwrap(),
                new_right: DirectoryPartitionRange::new(1, u16::MAX, HomeShardId(1), 5).unwrap(),
            },
        },
        sender_acked_watermark: None,
    })
    .await
    .unwrap();
    s1.kv()
        .put(
            s1.cfs().state_cf,
            &zulufs_meta::namespace::types::encode_u64_key3(b"NI/", 630_999),
            &[1u8],
        )
        .await
        .unwrap();
    s0.raft()
        .client_write(MetaRaftRequest {
            proposed_ts_ms: 1,
            payload: zulufs_common::encode_compact(&NamespaceCmd::RecordRenameIntent(
                RenameIntentRecord {
                    intent_id: 630_999,
                    src_parent: InodeId::ROOT,
                    src_name: "mv_real_inst_src.bin".into(),
                    src_partition_shard: HomeShardId(0),
                    dst_parent: rdst_real_s1,
                    dst_name: "mv_real_inst_dst.bin".into(),
                    dst_partition_shard: HomeShardId(1),
                    moved_inode: mv_src2.inode_id,
                    moved_file_type: mv_src2.file_type,
                    expires_at_ms: 1,
                    observed_parent: None,
                    observed_parent_gen: None,
                    locked_dirs: Vec::new(),
                },
            ))
            .unwrap(),
        })
        .await
        .unwrap();

    // Now sweep: `rdst_s3` (healthy via proxy!) rolls forward `RemoveSrc` and clears its `b"M/"`,
    // WHILE `rdst_real_s1` (still `installing_subrange` on `Shard 1` -> real `StaleDirPartitionEpoch`!)
    // MUST retain `b"M/630_999"`!
    let swept_b = s0.sweep_expired_freezes_and_trash().await.unwrap();
    assert!(swept_b >= 1);
    assert_eq!(
        srv.kv()
            .scan_prefix(s0.cfs().state_cf, PREFIX_RENAME_INTENT)
            .await
            .unwrap()
            .len(),
        1,
        "real active installing_subrange on Shard 1 must retain b\"M/630_999\" while healthy rdst_s3 clears"
    );
    assert!(
        s0.lookup_dentry(LookupReq {
            parent: InodeId::ROOT,
            name: "mv_ambig_src.bin".into(),
        })
        .await
        .unwrap()
        .attr
        .is_none(),
        "source dentry for healthy rdst_s3 must be removed after sweep roll-forward"
    );
    assert_eq!(
        s3.lookup_dentry(LookupReq {
            parent: rdst_s3,
            name: "mv_ambig_dst.bin".into(),
        })
        .await
        .unwrap()
        .attr
        .unwrap()
        .inode_id,
        mv_src.inode_id
    );

    // Finalize Page 2 (`append_batch: true, final_batch: true`) on `Shard 1` and sweep again:
    // NOW `b"M/630_999"` rolls forward `RemoveSrc("mv_real_inst_src.bin")` and clears `b"M/"`!
    s1.install_partition_entries(InstallPartitionEntriesReq {
        dir_ino: rdst_real_s1,
        parent_ino: InodeId::ROOT,
        partition: part_s1,
        quota_root_ino: None,
        entries: Vec::new(),
        append_batch: true,
        final_batch: true,
    })
    .await
    .unwrap();
    let swept_unconfirmed = s0.sweep_expired_freezes_and_trash().await.unwrap();
    assert_eq!(
        swept_unconfirmed, 0,
        "unconfirmed final_batch on Shard 1 must stay fenced until ConfirmPartitionSplit commits"
    );
    s1.confirm_partition_split(zulufs_common::ConfirmPartitionSplitReq {
        dir_ino: rdst_real_s1,
        partition: part_s1,
    })
    .await
    .unwrap();
    let swept_c = s0.sweep_expired_freezes_and_trash().await.unwrap();
    assert!(swept_c >= 1);
    assert!(
        srv.kv()
            .scan_prefix(s0.cfs().state_cf, PREFIX_RENAME_INTENT)
            .await
            .unwrap()
            .is_empty(),
        "after final_batch clears installing_subrange on Shard 1, sweep must roll forward and clear b\"M/\""
    );
    assert!(
        s0.lookup_dentry(LookupReq {
            parent: InodeId::ROOT,
            name: "mv_real_inst_src.bin".into(),
        })
        .await
        .unwrap()
        .attr
        .is_none()
    );

    // 3) Post-commit `InstallDst` response drop followed by `unlink(dst_name)` BEFORE sweep:
    //    `NsLookupDentry` sees `None`, so sweep MUST detect `b"NI/{intent_id}" == [1u8]` via
    //    `AbortRenameInstall` and still roll forward `RemoveSrc` (zero dangling source dentries!),
    //    AND for an uncommitted expired `RenameIntentRecord`, `AbortRenameInstall` writes `[2u8]`
    //    so a late in-flight `InstallDst` is strictly rejected with `StaleHandle`!
    let mv_unlinked_src = routed_create_and_write_bytes(
        &srv,
        InodeId::ROOT,
        "mv_unlinked_before_sweep_src.bin",
        32,
        6304,
        1,
    )
    .await
    .unwrap();
    proxy.install_dst_attempts.store(0, Ordering::SeqCst);
    proxy.drop_install_dst_resp.store(true, Ordering::SeqCst);
    let rn_drop2 = s0
        .rename(RenameReq {
            src_parent: InodeId::ROOT,
            src_name: "mv_unlinked_before_sweep_src.bin".into(),
            dst_parent: rdst_s3,
            dst_name: "mv_unlinked_before_sweep_dst.bin".into(),
        })
        .await
        .expect_err("proxy dropped post-commit InstallDst response");
    assert!(matches!(rn_drop2, ZulufsError::TransportClosed(_)));
    proxy.drop_install_dst_resp.store(false, Ordering::SeqCst);
    // Unlink `dst_name` on Shard 3 BEFORE sweep runs!
    s3.unlink(UnlinkReq {
        parent: rdst_s3,
        name: "mv_unlinked_before_sweep_dst.bin".into(),
    })
    .await
    .unwrap();
    let m_rows2 = srv
        .kv()
        .scan_prefix(s0.cfs().state_cf, PREFIX_RENAME_INTENT)
        .await
        .unwrap();
    assert_eq!(m_rows2.len(), 1);
    let mut m_rec2: RenameIntentRecord = zulufs_common::decode_compact(&m_rows2[0].1).unwrap();
    m_rec2.expires_at_ms = 1;
    s0.raft()
        .client_write(MetaRaftRequest {
            proposed_ts_ms: 1,
            payload: zulufs_common::encode_compact(&NamespaceCmd::RecordRenameIntent(m_rec2))
                .unwrap(),
        })
        .await
        .unwrap();
    let _ = s0.sweep_expired_freezes_and_trash().await.unwrap();
    assert!(
        srv.kv()
            .scan_prefix(s0.cfs().state_cf, PREFIX_RENAME_INTENT)
            .await
            .unwrap()
            .is_empty()
    );
    assert!(
        s0.lookup_dentry(LookupReq {
            parent: InodeId::ROOT,
            name: "mv_unlinked_before_sweep_src.bin".into(),
        })
        .await
        .unwrap()
        .attr
        .is_none(),
        "AbortRenameInstall probe of b\"NI/\" must roll forward RemoveSrc even after dst_name was unlinked!"
    );

    // Pre-commit expired intent fencing (`b"NI/{late_intent_id}" = [2u8]`):
    let late_intent_id: u64 = (1u64 << 47) | 630_888;
    s0.raft()
        .client_write(MetaRaftRequest {
            proposed_ts_ms: 1,
            payload: zulufs_common::encode_compact(&NamespaceCmd::RecordRenameIntent(
                RenameIntentRecord {
                    intent_id: late_intent_id,
                    src_parent: InodeId::ROOT,
                    src_name: "never_sent_src.bin".into(),
                    src_partition_shard: HomeShardId(0),
                    dst_parent: rdst_s3,
                    dst_name: "late_fenced_dst.bin".into(),
                    dst_partition_shard: HomeShardId(3),
                    moved_inode: mv_unlinked_src.inode_id,
                    moved_file_type: zulufs_common::FileType::Regular,
                    expires_at_ms: 1,
                    observed_parent: None,
                    observed_parent_gen: None,
                    locked_dirs: Vec::new(),
                },
            ))
            .unwrap(),
        })
        .await
        .unwrap();
    let _ = s0.sweep_expired_freezes_and_trash().await.unwrap();
    let late_install_err = s3
        .cross_shard_rename_commit(CrossShardRenameCommitReq {
            action: CrossShardRenameAction::InstallDst {
                intent_id: late_intent_id,
                dst_parent: rdst_s3,
                dst_name: "late_fenced_dst.bin".into(),
                entry: DirEntry {
                    inode_id: mv_unlinked_src.inode_id,
                    file_type: zulufs_common::FileType::Regular,
                    name: bytes::Bytes::from_static(b"late_fenced_dst.bin"),
                },
                overwritten_dir_freeze: None,
                dir_lock_expires_at_ms: None,
            },
        })
        .await
        .expect_err(
            "delayed InstallDst after sweep fenced b\"NI/\" = [2u8] must return StaleHandle",
        );
    assert!(matches!(late_install_err, ZulufsError::StaleHandle(_)));

    // --- Part C: Authoritative domain rejections DO clear `b"HI/"` and `b"M/"` immediately ---
    // 1) `restore_trash` hitting `AlreadyExists` on Shard 3 immediately clears `b"HI/{op_id}"`:
    let dup_name = (0u32..)
        .map(|i| format!("rest_dup_{i}"))
        .find(|n| dir_name_hash16(n.as_bytes()) >= 0x8000)
        .unwrap();
    let tdir2 = s0
        .mkdir(MkdirReq {
            parent: InodeId::ROOT,
            name: "post_split_auth_err_dir".into(),
            mode: 0o755,
            uid: 0,
            gid: 0,
        })
        .await
        .unwrap()
        .attr
        .inode_id;
    let _ = routed_create_and_write_bytes(&srv, tdir2, &dup_name, 16, 6305, 1)
        .await
        .unwrap();
    s0.unlink(UnlinkReq {
        parent: tdir2,
        name: dup_name.clone(),
    })
    .await
    .unwrap();
    let dup_op_id = s0.list_trash().await.unwrap().items[0].op_id;
    s0.split_dir_subrange(SplitDirSubrangeReq {
        dir_ino: tdir2,
        dest_shard: HomeShardId(3),
    })
    .await
    .unwrap();
    // Occupy `dup_name` on Shard 3 so `RestoreTrashDentry` returns authoritative `AlreadyExists`:
    let _ = s3
        .create(CreateReq {
            parent: tdir2,
            name: dup_name.clone(),
            mode: 0o644,
            uid: 0,
            gid: 0,
            session_id: 6306,
            handle_id: 1,
            callback_endpoint: None,
            expected_size: None,
            alloc_view_id: 1,
        })
        .await
        .unwrap();
    let auth_rest_err = s0
        .restore_trash(RestoreTrashReq { op_id: dup_op_id })
        .await
        .expect_err("RestoreTrashDentry must fail with AlreadyExists");
    assert!(matches!(auth_rest_err, ZulufsError::AlreadyExists(_)));
    assert!(
        srv.kv()
            .scan_prefix(s0.cfs().state_cf, PREFIX_TRASH_RESTORE_INTENT)
            .await
            .unwrap()
            .is_empty(),
        "authoritative AlreadyExists must clear b\"HI/\" immediately"
    );

    // 2) `rename` hitting authoritative `DirectoryNotEmpty` from `InstallDst` (after `RecordRenameIntent`
    //    persisted `b"M/{intent_id}"`!) immediately clears `b"M/{intent_id}"`:
    let _ = routed_create_and_write_bytes(&srv, InodeId::ROOT, "auth_rn_src.bin", 16, 6307, 1)
        .await
        .unwrap();
    proxy.fail_install_dst_domain.store(true, Ordering::SeqCst);
    let auth_rn_err = s0
        .rename(RenameReq {
            src_parent: InodeId::ROOT,
            src_name: "auth_rn_src.bin".into(),
            dst_parent: rdst_s3,
            dst_name: "auth_rn_dst.bin".into(),
        })
        .await
        .expect_err("InstallDst must fail with DirectoryNotEmpty");
    proxy.fail_install_dst_domain.store(false, Ordering::SeqCst);
    assert!(matches!(auth_rn_err, ZulufsError::DirectoryNotEmpty(_)));
    assert!(
        srv.kv()
            .scan_prefix(s0.cfs().state_cf, PREFIX_RENAME_INTENT)
            .await
            .unwrap()
            .is_empty(),
        "authoritative InstallDst rejection must clear b\"M/\" immediately"
    );

    proxy_tcp.shutdown();
    srv_s3.shutdown().await;
    srv.shutdown().await;
}

/// Regression #4:
/// 1. `current_sender_ack_watermark()` clamps `acked_saga_seq` below any `inc_op_id` referenced by
///    a pending `CrossShardOutboxOp::RollbackIncrementNlink { inc_op_id }` in `PREFIX_OUTBOX`
///    (even after `b"ML/{intent_id}"` has been cleared), preventing preceding outbox ops from
///    pruning `b"V/{inc_op_id}" = [1u8]` before rollback decrements `nlink`.
/// 2. `apply_outbox_op` executes `req.item.op` BEFORE pruning `req.sender_acked_watermark` and
///    cleans up any newly touched `[3u8]`/`[2u8]`/`[1u8]` dedup keys already covered by `final_wm`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn pending_outbox_rollback_increment_nlink_clamps_sender_watermark_and_apply_outbox_op_prune_order()
 {
    use zulufs_common::OutboxAckWatermark;
    use zulufs_meta::namespace::types::{LinkIntentRecord, encode_u64_key};

    let kv = Arc::new(MemoryEngine::new());
    let srv = MetaServer::start(
        MetaServerConfig {
            node_id: 1,
            bind_addr: "127.0.0.1:0".into(),
            shards: vec![HomeShardId(0), HomeShardId(1)],
            namespace: NamespaceConfig {
                home_shard: HomeShardId(0),
                session_grace_ms: 60_000,
                split_threshold: 0,
                trash_retention_ms: 0,
            },
            background_sweep_interval: Duration::from_secs(60),
            ..MetaServerConfig::default()
        },
        kv,
    )
    .await
    .unwrap();
    let mut mem = BTreeMap::new();
    mem.insert(1, srv.endpoint().clone());
    srv.initialize_cluster(mem).await.unwrap();
    while !(srv.placement().is_leader()
        && srv.namespace_shard(HomeShardId(0)).unwrap().is_leader()
        && srv.namespace_shard(HomeShardId(1)).unwrap().is_leader())
    {
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let ep = srv.endpoint().as_str().to_owned();
    for sh in [HomeShardId(0), HomeShardId(1)] {
        srv.placement()
            .register_shard(zulufs_common::PlacementRegisterShardReq {
                shard_id: sh,
                endpoints: vec![ep.clone()],
            })
            .await
            .unwrap();
    }
    let s0 = srv.namespace_shard(HomeShardId(0)).unwrap();
    let s1 = srv.namespace_shard(HomeShardId(1)).unwrap();
    s0.bootstrap_root().await.unwrap();

    // Create a directory pre-sharded to Shard 1 so files created in it are born on `HomeShardId(1)`.
    let s1_dir = s0
        .mkdir(MkdirReq {
            parent: InodeId::ROOT,
            name: "s1_born_dir".into(),
            mode: 0o755,
            uid: 0,
            gid: 0,
        })
        .await
        .unwrap()
        .attr
        .inode_id;
    s0.pre_shard_dir(PreShardDirReq {
        dir_ino: s1_dir,
        shard_ids: vec![HomeShardId(1)],
    })
    .await
    .unwrap();
    let target_attr = routed_create_and_write_bytes(&srv, s1_dir, "born_on_s1.bin", 64, 6401, 1)
        .await
        .unwrap();
    assert_eq!(target_attr.inode_id.home_shard(), HomeShardId(1));
    assert_eq!(target_attr.nlink, 1);

    // --- Part A: Pending `b"U/"` (`RollbackIncrementNlink`) after `b"ML/"` cleared ---
    // 1) FIRST commit `IncrementNlink(inc_op_early = saga seq 1)` on Shard 1 (`nlink: 1 -> 2`,
    //    `b"V/{inc_op_early}" = [1u8]`) AND commit `ClearLinkIntent { stage_rollback_outbox: true }`
    //    on Shard 0 (deleting `b"ML/"` and placing `RollbackIncrementNlink { inc_op_id: inc_op_early }`
    //    into Shard 0's `b"U/"`!).
    let inc_op_early: u64 = (1u64 << 47) | 1;
    let dec_op_early: u64 = (1u64 << 47) | 2;
    s1.apply_outbox_op(ApplyOutboxOpReq {
        item: CrossShardOutboxItem {
            op_id: inc_op_early,
            target_shard: HomeShardId(1),
            op: CrossShardOutboxOp::IncrementNlink {
                inode_id: target_attr.inode_id,
            },
        },
        sender_acked_watermark: None,
    })
    .await
    .unwrap();
    assert_eq!(
        srv.kv()
            .get(s1.cfs().state_cf, &encode_u64_key(b"V/", inc_op_early))
            .await
            .unwrap()
            .as_deref(),
        Some(&[1u8][..])
    );

    s0.raft()
        .client_write(MetaRaftRequest {
            proposed_ts_ms: 1_000,
            payload: zulufs_common::encode_compact(&NamespaceCmd::RecordLinkIntent(
                LinkIntentRecord {
                    intent_id: (1u64 << 47) | 500,
                    inc_op_id: inc_op_early,
                    dec_op_id: dec_op_early,
                    inode_id: target_attr.inode_id,
                    quota_root_ino: None,
                    new_parent: InodeId::ROOT,
                    new_name: "aborted_link.bin".into(),
                    dst_partition_shard: HomeShardId(0),
                    tried_dst_shards: vec![HomeShardId(0)],
                    expires_at_ms: 1_000,
                },
            ))
            .unwrap(),
        })
        .await
        .unwrap();
    s0.raft()
        .client_write(MetaRaftRequest {
            proposed_ts_ms: 1_001,
            payload: zulufs_common::encode_compact(&NamespaceCmd::ClearLinkIntent {
                intent_id: (1u64 << 47) | 500,
                stage_rollback_outbox: true,
                required_fenced_shards: None,
            })
            .unwrap(),
        })
        .await
        .unwrap();
    assert!(
        srv.kv()
            .scan_prefix(s0.cfs().state_cf, b"ML/")
            .await
            .unwrap()
            .is_empty(),
        "b\"ML/\" is empty while RollbackIncrementNlink(inc_op_early = seq 1) sits in b\"U/\""
    );

    // 2) NOW perform 5 live cross-shard `s0.link` + `s0.unlink` operations (allocating saga seqs
    //    well past `1` and sending piggybacked `sender_acked_watermark` on every `IncrementNlink`
    //    RPC to Shard 1!). Because `RollbackIncrementNlink { inc_op_id: seq 1 }` is still pending
    //    in `s0`'s `b"U/"`, `current_sender_ack_watermark()` MUST clamp `acked_saga_seq == 0` so
    //    `b"V/{inc_op_early}" = [1u8]` on Shard 1 is NEVER pruned prematurely!
    for idx in 0..5u32 {
        let nm = format!("bump_saga_{idx}.bin");
        let _ = s0
            .link(LinkReq {
                inode_id: target_attr.inode_id,
                new_parent: InodeId::ROOT,
                new_name: nm.clone(),
            })
            .await
            .unwrap();
        s0.unlink(UnlinkReq {
            parent: InodeId::ROOT,
            name: nm,
        })
        .await
        .unwrap();
    }
    assert_eq!(
        srv.kv()
            .get(s1.cfs().state_cf, &encode_u64_key(b"V/", inc_op_early))
            .await
            .unwrap()
            .as_deref(),
        Some(&[1u8][..]),
        "live cross-shard links MUST NOT prune b\"V/{{inc_op_early}}\" while RollbackIncrementNlink is pending in b\"U/\""
    );

    // 3) Run `s0.run_outbox_delivery_pass()`:
    //    - `RollbackIncrementNlink` sees unpruned `[1u8]` and decrements `nlink`!
    //    - All 5 `DecrementNlink` items also decrement `nlink` back to `1`!
    //    - `post_wm` then advances past all completed sagas/outbox items and prunes `b"V/"` to `0`!
    let delivered = s0.run_outbox_delivery_pass().await.unwrap();
    assert!(delivered >= 6);
    assert_eq!(
        s1.getattr(GetattrReq {
            inode_id: target_attr.inode_id,
        })
        .await
        .unwrap()
        .attr
        .nlink,
        1,
        "RollbackIncrementNlink must see unpruned b\"V/{{inc_op_early}}\" == [1u8] and restore nlink == 1"
    );
    assert!(
        srv.kv()
            .scan_prefix(s1.cfs().state_cf, PREFIX_OUTBOX_DEDUP)
            .await
            .unwrap()
            .is_empty(),
        "post-delivery watermark push must prune all acknowledged b\"V/\" keys to 0"
    );

    // --- Part B: Direct `apply_outbox_op` ordering when `sender_acked_watermark` covers `inc_op_id` ---
    // 1) `b"V/{inc_direct}" == [1u8]` (`nlink == 2`) + piggybacked `acked_saga_seq` covering `inc_direct`:
    //    MUST decrement `nlink` (`2 -> 1`) AND leave ZERO sub-watermark `[3u8]` residue!
    let inc_direct: u64 = (1u64 << 47) | 200;
    let rb_direct: u64 = (1u64 << 47) | 201;
    s1.apply_outbox_op(ApplyOutboxOpReq {
        item: CrossShardOutboxItem {
            op_id: inc_direct,
            target_shard: HomeShardId(1),
            op: CrossShardOutboxOp::IncrementNlink {
                inode_id: target_attr.inode_id,
            },
        },
        sender_acked_watermark: None,
    })
    .await
    .unwrap();
    assert_eq!(
        s1.getattr(GetattrReq {
            inode_id: target_attr.inode_id,
        })
        .await
        .unwrap()
        .attr
        .nlink,
        2
    );

    s1.apply_outbox_op(ApplyOutboxOpReq {
        item: CrossShardOutboxItem {
            op_id: rb_direct,
            target_shard: HomeShardId(1),
            op: CrossShardOutboxOp::RollbackIncrementNlink {
                inode_id: target_attr.inode_id,
                inc_op_id: inc_direct,
                quota_root_ino: None,
            },
        },
        sender_acked_watermark: Some(OutboxAckWatermark {
            sender_shard: HomeShardId(0),
            acked_outbox_seq: 0,
            acked_saga_seq: 200, // covers `inc_direct` (200), not `rb_direct` (201)
        }),
    })
    .await
    .unwrap();
    assert_eq!(
        s1.getattr(GetattrReq {
            inode_id: target_attr.inode_id,
        })
        .await
        .unwrap()
        .attr
        .nlink,
        1,
        "apply_outbox_op must execute RollbackIncrementNlink BEFORE pruning b\"V/{{inc_direct}}\""
    );
    assert!(
        srv.kv()
            .get(s1.cfs().state_cf, &encode_u64_key(b"V/", inc_direct))
            .await
            .unwrap()
            .is_none(),
        "b\"V/{{inc_direct}}\" = [3u8] must NOT remain stranded below acked_saga_seq = 200"
    );

    // 2) `b"V/{inc_never}" == None` + piggybacked `acked_saga_seq` covering `inc_never`:
    //    MUST NOT leave `[2u8]` stranded below `acked_saga_seq = 202`, AND late `IncrementNlink(inc_never)`
    //    must still be fenced as a no-op by `acked_saga_seq`!
    let inc_never: u64 = (1u64 << 47) | 202;
    let rb_never: u64 = (1u64 << 47) | 203;
    s1.apply_outbox_op(ApplyOutboxOpReq {
        item: CrossShardOutboxItem {
            op_id: rb_never,
            target_shard: HomeShardId(1),
            op: CrossShardOutboxOp::RollbackIncrementNlink {
                inode_id: target_attr.inode_id,
                inc_op_id: inc_never,
                quota_root_ino: None,
            },
        },
        sender_acked_watermark: Some(OutboxAckWatermark {
            sender_shard: HomeShardId(0),
            acked_outbox_seq: 0,
            acked_saga_seq: 202,
        }),
    })
    .await
    .unwrap();
    assert!(
        srv.kv()
            .get(s1.cfs().state_cf, &encode_u64_key(b"V/", inc_never))
            .await
            .unwrap()
            .is_none(),
        "b\"V/{{inc_never}}\" = [2u8] must NOT remain stranded below acked_saga_seq = 202"
    );
    s1.apply_outbox_op(ApplyOutboxOpReq {
        item: CrossShardOutboxItem {
            op_id: inc_never,
            target_shard: HomeShardId(1),
            op: CrossShardOutboxOp::IncrementNlink {
                inode_id: target_attr.inode_id,
            },
        },
        sender_acked_watermark: None,
    })
    .await
    .unwrap();
    assert_eq!(
        s1.getattr(GetattrReq {
            inode_id: target_attr.inode_id,
        })
        .await
        .unwrap()
        .attr
        .nlink,
        1,
        "late IncrementNlink below acked_saga_seq must be no-op fenced without bumping nlink"
    );

    srv.shutdown().await;
}

async fn start_manual_sweep_meta(
    shard_raw_ids: &[u16],
    split_threshold: u64,
    trash_retention_ms: u64,
) -> Arc<MetaServer<MemoryEngine>> {
    let kv = Arc::new(MemoryEngine::new());
    let shards: Vec<HomeShardId> = shard_raw_ids.iter().copied().map(HomeShardId).collect();
    let cfg = MetaServerConfig {
        node_id: 1,
        bind_addr: "127.0.0.1:0".into(),
        shards: shards.clone(),
        namespace: NamespaceConfig {
            home_shard: shards[0],
            session_grace_ms: 60_000,
            split_threshold,
            trash_retention_ms,
        },
        background_sweep_interval: Duration::from_secs(3600),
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

fn find_name_in_range(prefix: &str, lo: u16, hi: u16, idx: usize) -> String {
    let mut found = 0usize;
    for seq in 0u64.. {
        let cand = format!("{prefix}_{seq}");
        let h = dir_name_hash16(cand.as_bytes());
        if h >= lo && h <= hi {
            if found == idx {
                return cand;
            }
            found += 1;
        }
    }
    unreachable!()
}

/// R5 Blocking 1 regression:
/// 1. Expired `final_batch: true` split retry arriving on `dest_shard` BEFORE delayed
///    `AbortPartitionSplit(old_epoch)` installs the new epoch + dentries so the delayed abort
///    NEVER wipes active partition data, and rejected stale requests NEVER consume `b"DQ/{dir}"`.
/// 2. Partial-overlap `AbortPartitionSplit` (on both non-home and home shards) + overwriting an
///    older wider installation cleans only uncovered ghost dentries/subranges and fences uncovered
///    subranges in `b"DA/{dir}"` while preserving higher-epoch subranges.
/// 3. Stale Page-1 vs `staging_partition` and `!final_batch` on an already-activated partition
///    return `StaleDirPartitionEpoch`.
/// 4. Disjoint concurrent splits targeting the same `dest_shard` return `Busy` without clobbering
///    active `staging_partition` / `installing_subrange`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn install_partition_entries_retry_before_abort_partial_overlap_stale_page1_and_disjoint_busy()
 {
    use zulufs_common::{
        CommitPartitionSplitReq, DirectoryPartitionRange, FileType, FreezeSubrangeReq,
        InstallPartitionEntriesReq, ReaddirReq,
    };
    use zulufs_meta::MetaRaftResponse;
    use zulufs_meta::namespace::types::encode_ino_key3;

    let srv = start_manual_sweep_meta(&[0, 1, 2], 0, 0).await;
    let s0 = srv.namespace_shard(HomeShardId(0)).unwrap();
    let s1 = srv.namespace_shard(HomeShardId(1)).unwrap();
    let s2 = srv.namespace_shard(HomeShardId(2)).unwrap();

    // --- 1a) `final_batch: true` retry arriving BEFORE `AbortPartitionSplit(ep1)` ---
    let dir1 = s0
        .mkdir(MkdirReq {
            parent: InodeId::ROOT,
            name: "b1_retry_before_abort".into(),
            mode: 0o755,
            uid: 0,
            gid: 0,
        })
        .await
        .unwrap()
        .attr
        .inode_id;
    let mut upper_entries_v1 = Vec::new();
    for i in 0..4 {
        let nm = find_name_in_range("b1_up", 0x8000, 0xFFFF, i);
        let attr = routed_create_cached(&srv, None, dir1, &nm, 8100, (i + 1) as u64)
            .await
            .unwrap();
        upper_entries_v1.push(DirEntry {
            inode_id: attr.inode_id,
            file_type: FileType::Regular,
            name: bytes::Bytes::from(nm),
        });
    }

    // Attempt 1 freezes `[0x8000..=0xFFFF]` on Shard 0 (`lease_ms = 500`) and installs `final_batch: true` on Shard 1:
    let fdm1 = s0
        .freeze_subrange(FreezeSubrangeReq {
            dir_ino: dir1,
            freeze_start: 0x8000,
            freeze_end: 0xFFFF,
            dest_shard: HomeShardId(1),
            lease_ms: 500,
        })
        .await
        .unwrap();
    let ep1 = fdm1.max_partition_epoch() + 1;
    let part_ep1 = DirectoryPartitionRange::new(0x8000, 0xFFFF, HomeShardId(1), ep1).unwrap();
    s1.install_partition_entries(InstallPartitionEntriesReq {
        dir_ino: dir1,
        parent_ino: InodeId::ROOT,
        partition: part_ep1,
        quota_root_ino: None,
        entries: upper_entries_v1.clone(),
        append_batch: false,
        final_batch: true,
    })
    .await
    .unwrap();

    // Let Attempt 1's freeze expire on Shard 0 and run `ExpireSplitFreeze` (queuing
    // `AbortPartitionSplit(ep1)` in Shard 0's outbox WITHOUT delivering it yet!).
    tokio::time::sleep(Duration::from_millis(550)).await;
    let exp_wr = s0
        .raft()
        .client_write(MetaRaftRequest {
            proposed_ts_ms: u64::MAX / 4,
            payload: zulufs_common::encode_compact(&NamespaceCmd::ExpireSplitFreeze {
                dir_ino: dir1,
            })
            .unwrap(),
        })
        .await
        .unwrap();
    assert!(matches!(exp_wr.data, MetaRaftResponse::Ok(_)));

    // Create 2 more upper-half files on Shard 0 before Attempt 2 freezes `[0x8000..=0xFFFF]`:
    let mut upper_entries_v2 = upper_entries_v1.clone();
    for i in 4..6 {
        let nm = find_name_in_range("b1_up", 0x8000, 0xFFFF, i);
        let attr = routed_create_cached(&srv, None, dir1, &nm, 8100, (i + 1) as u64)
            .await
            .unwrap();
        upper_entries_v2.push(DirEntry {
            inode_id: attr.inode_id,
            file_type: FileType::Regular,
            name: bytes::Bytes::from(nm),
        });
    }

    let fdm2 = s0
        .freeze_subrange(FreezeSubrangeReq {
            dir_ino: dir1,
            freeze_start: 0x8000,
            freeze_end: 0xFFFF,
            dest_shard: HomeShardId(1),
            lease_ms: 10_000,
        })
        .await
        .unwrap();
    let ep2 = fdm2.max_partition_epoch() + 1;
    assert!(ep2 > ep1);
    let left_ep2 = DirectoryPartitionRange::new(0x0000, 0x7FFF, HomeShardId(0), ep2).unwrap();
    let right_ep2 = DirectoryPartitionRange::new(0x8000, 0xFFFF, HomeShardId(1), ep2).unwrap();

    // Install Attempt 2 (`final_batch: true`, `ep2 > ep1`) on Shard 1 BEFORE `AbortPartitionSplit(ep1)` is delivered!
    let installed_dm2 = s1
        .install_partition_entries(InstallPartitionEntriesReq {
            dir_ino: dir1,
            parent_ino: InodeId::ROOT,
            partition: right_ep2,
            quota_root_ino: None,
            entries: upper_entries_v2.clone(),
            append_batch: false,
            final_batch: true,
        })
        .await
        .unwrap();
    assert_eq!(installed_dm2.partitions, vec![right_ep2]);
    assert_eq!(installed_dm2.local_dentry_count, 6);

    s0.commit_partition_split(CommitPartitionSplitReq {
        dir_ino: dir1,
        new_local_partition: left_ep2,
        shipped_partition: right_ep2,
        migrated_names: Vec::new(),
        delete_by_shipped_range: true,
    })
    .await
    .unwrap();

    // NOW deliver Shard 0's pending `AbortPartitionSplit(ep1)` outbox item to Shard 1!
    let delivered = s0.run_outbox_delivery_pass().await.unwrap();
    assert!(delivered >= 1);

    let dm_s1_after = s1
        .get_dir_meta(GetDirMetaReq { dir_ino: dir1 })
        .await
        .unwrap()
        .dir_meta;
    assert_eq!(
        dm_s1_after.partitions,
        vec![right_ep2],
        "delayed AbortPartitionSplit(ep1) MUST NOT wipe partition upgraded to ep2"
    );
    assert_eq!(dm_s1_after.local_dentry_count, 6);
    let rd_s1 = s1
        .readdir(ReaddirReq {
            parent: dir1,
            partition_epoch: Some(ep2),
            cursor: None,
            limit: 64,
            hash_range: Some((0x8000, 0xFFFF)),
        })
        .await
        .unwrap();
    assert_eq!(rd_s1.entries.len(), 6);

    // Stage `b"DQ/{dir1}"` on Shard 1 (`SetPartitionQuotaRoot` before `DirMeta` or pending qroot):
    // a rejected stale `InstallPartitionEntries(ep1)` MUST NOT consume `b"DQ/{dir1}"`, whereas an
    // exact idempotent retry of `right_ep2` DOES consume & merge `b"DQ/{dir1}"`!
    let dq_key = encode_ino_key3(b"DQ/", dir1);
    srv.kv()
        .put(
            s1.cfs().state_cf,
            &dq_key,
            &zulufs_common::encode_compact(&Some(dir1)).unwrap(),
        )
        .await
        .unwrap();
    let stale_err = s1
        .install_partition_entries(InstallPartitionEntriesReq {
            dir_ino: dir1,
            parent_ino: InodeId::ROOT,
            partition: part_ep1,
            quota_root_ino: None,
            entries: Vec::new(),
            append_batch: false,
            final_batch: true,
        })
        .await
        .expect_err("stale ep1 must fail with StaleDirPartitionEpoch");
    assert!(matches!(
        stale_err,
        ZulufsError::StaleDirPartitionEpoch { .. }
    ));
    assert!(
        srv.kv()
            .get(s1.cfs().state_cf, &dq_key)
            .await
            .unwrap()
            .is_some(),
        "rejected stale InstallPartitionEntries must NOT consume b\"DQ/\""
    );
    let idem_dm = s1
        .install_partition_entries(InstallPartitionEntriesReq {
            dir_ino: dir1,
            parent_ino: InodeId::ROOT,
            partition: right_ep2,
            quota_root_ino: None,
            entries: Vec::new(),
            append_batch: false,
            final_batch: true,
        })
        .await
        .unwrap();
    assert_eq!(idem_dm.quota_root_ino, Some(dir1));
    assert!(
        srv.kv()
            .get(s1.cfs().state_cf, &dq_key)
            .await
            .unwrap()
            .is_none()
    );

    // --- 1b) Partial-overlap `AbortPartitionSplit` & narrower higher-epoch overwrite ---
    let dir2 = s0
        .mkdir(MkdirReq {
            parent: InodeId::ROOT,
            name: "b1_partial_overlap".into(),
            mode: 0o755,
            uid: 0,
            gid: 0,
        })
        .await
        .unwrap()
        .attr
        .inode_id;
    let mid_ghost = find_name_in_range("b1_mid", 0x8000, 0xBFFF, 0);
    let hi_old = find_name_in_range("b1_hi_old", 0xC000, 0xFFFF, 0);
    let hi_new = find_name_in_range("b1_hi_new", 0xC000, 0xFFFF, 1);
    let dummy_ino = upper_entries_v2[0].inode_id;
    let wide_ep3 = DirectoryPartitionRange::new(0x8000, 0xFFFF, HomeShardId(1), 3).unwrap();
    s1.install_partition_entries(InstallPartitionEntriesReq {
        dir_ino: dir2,
        parent_ino: InodeId::ROOT,
        partition: wide_ep3,
        quota_root_ino: None,
        entries: vec![
            DirEntry {
                inode_id: dummy_ino,
                file_type: FileType::Regular,
                name: bytes::Bytes::from(mid_ghost.clone()),
            },
            DirEntry {
                inode_id: dummy_ino,
                file_type: FileType::Regular,
                name: bytes::Bytes::from(hi_old.clone()),
            },
        ],
        append_batch: false,
        final_batch: true,
    })
    .await
    .unwrap();

    // Narrower retry `[0xC000..=0xFFFF, ep=5]` overwrites `wide_ep3` before `AbortPartitionSplit([0x8000..=0xFFFF], ep=3)`:
    let narrow_ep5 = DirectoryPartitionRange::new(0xC000, 0xFFFF, HomeShardId(1), 5).unwrap();
    let dm_narrow = s1
        .install_partition_entries(InstallPartitionEntriesReq {
            dir_ino: dir2,
            parent_ino: InodeId::ROOT,
            partition: narrow_ep5,
            quota_root_ino: None,
            entries: vec![DirEntry {
                inode_id: dummy_ino,
                file_type: FileType::Regular,
                name: bytes::Bytes::from(hi_new.clone()),
            }],
            append_batch: false,
            final_batch: true,
        })
        .await
        .unwrap();
    assert_eq!(
        dm_narrow.partitions,
        vec![narrow_ep5],
        "narrower higher-epoch retry must prune uncommitted uncovered [0x8000..=0xBFFF] subrange"
    );
    assert_eq!(dm_narrow.local_dentry_count, 1);

    // Also install a separate `[0x8000..=0xBFFF, ep=3]` partition on Shard 1 so `AbortPartitionSplit([0x8000..=0xFFFF], ep=3)`
    // tests partial-overlap subtraction (`[0x8000..=0xFFFF] \ [0xC000..=0xFFFF] = [0x8000..=0xBFFF]`):
    // While `narrow_ep5` is still unconfirmed (`installing_subrange == Some((0xC000, 0xFFFF))`),
    // a disjoint install MUST be rejected with `Busy`; after confirming `narrow_ep5`, proceed!
    let left_sub_ep3 = DirectoryPartitionRange::new(0x8000, 0xBFFF, HomeShardId(1), 3).unwrap();
    let disjoint_unconfirmed_err = s1
        .install_partition_entries(InstallPartitionEntriesReq {
            dir_ino: dir2,
            parent_ino: InodeId::ROOT,
            partition: left_sub_ep3,
            quota_root_ino: None,
            entries: vec![DirEntry {
                inode_id: dummy_ino,
                file_type: FileType::Regular,
                name: bytes::Bytes::from(mid_ghost.clone()),
            }],
            append_batch: false,
            final_batch: true,
        })
        .await
        .expect_err("disjoint install while narrow_ep5 is unconfirmed must return Busy");
    assert!(matches!(disjoint_unconfirmed_err, ZulufsError::Busy(_)));
    s1.confirm_partition_split(zulufs_common::ConfirmPartitionSplitReq {
        dir_ino: dir2,
        partition: narrow_ep5,
    })
    .await
    .unwrap();
    s1.install_partition_entries(InstallPartitionEntriesReq {
        dir_ino: dir2,
        parent_ino: InodeId::ROOT,
        partition: left_sub_ep3,
        quota_root_ino: None,
        entries: vec![DirEntry {
            inode_id: dummy_ino,
            file_type: FileType::Regular,
            name: bytes::Bytes::from(mid_ghost.clone()),
        }],
        append_batch: false,
        final_batch: true,
    })
    .await
    .unwrap();
    assert_eq!(
        s1.get_dir_meta(GetDirMetaReq { dir_ino: dir2 })
            .await
            .unwrap()
            .dir_meta
            .local_dentry_count,
        2
    );

    s1.apply_outbox_op(ApplyOutboxOpReq {
        item: CrossShardOutboxItem {
            op_id: (1u64 << 47) | 810_001,
            target_shard: HomeShardId(1),
            op: CrossShardOutboxOp::AbortPartitionSplit {
                dir_ino: dir2,
                start_hash: 0x8000,
                end_hash: 0xFFFF,
                shipped_epoch: 3,
                restore_owner_shard: HomeShardId(0),
            },
        },
        sender_acked_watermark: None,
    })
    .await
    .unwrap();

    let dm2_after = s1
        .get_dir_meta(GetDirMetaReq { dir_ino: dir2 })
        .await
        .unwrap()
        .dir_meta;
    assert_eq!(
        dm2_after.partitions,
        vec![narrow_ep5],
        "partial-overlap AbortPartitionSplit must remove [0x8000..=0xBFFF, ep=3] and preserve [0xC000..=0xFFFF, ep=5]"
    );
    assert_eq!(dm2_after.local_dentry_count, 1);
    assert!(
        s1.lookup_dentry(LookupReq {
            parent: dir2,
            name: hi_new,
        })
        .await
        .unwrap()
        .attr
        .is_some()
    );
    // Uncovered subrange `[0x8000..=0xBFFF]` MUST be fenced in `b"DA/{dir2}"` at `ep <= 3`!
    let replay_uncovered = s1
        .install_partition_entries(InstallPartitionEntriesReq {
            dir_ino: dir2,
            parent_ino: InodeId::ROOT,
            partition: left_sub_ep3,
            quota_root_ino: None,
            entries: Vec::new(),
            append_batch: false,
            final_batch: true,
        })
        .await
        .expect_err("uncovered [0x8000..=0xBFFF] subrange must be fenced in b\"DA/\" at ep <= 3");
    assert!(matches!(
        replay_uncovered,
        ZulufsError::StaleDirPartitionEpoch { .. }
    ));

    // --- 1c & 1d) Stale Page-1 vs `staging_partition`, `!final_batch` on active partition, & disjoint `Busy` ---
    let dir3 = s0
        .mkdir(MkdirReq {
            parent: InodeId::ROOT,
            name: "b1_staging_and_disjoint".into(),
            mode: 0o755,
            uid: 0,
            gid: 0,
        })
        .await
        .unwrap()
        .attr
        .inode_id;
    let stage_p = DirectoryPartitionRange::new(0x4000, 0x7FFF, HomeShardId(2), 5).unwrap();
    s2.install_partition_entries(InstallPartitionEntriesReq {
        dir_ino: dir3,
        parent_ino: InodeId::ROOT,
        partition: stage_p,
        quota_root_ino: None,
        entries: Vec::new(),
        append_batch: false,
        final_batch: false,
    })
    .await
    .unwrap();

    // Stale Page-1 (`ep = 4 < 5`) against `staging_partition` -> `StaleDirPartitionEpoch`!
    let stale_p1 = DirectoryPartitionRange::new(0x4000, 0x7FFF, HomeShardId(2), 4).unwrap();
    for fb in [false, true] {
        let err = s2
            .install_partition_entries(InstallPartitionEntriesReq {
                dir_ino: dir3,
                parent_ino: InodeId::ROOT,
                partition: stale_p1,
                quota_root_ino: None,
                entries: Vec::new(),
                append_batch: false,
                final_batch: fb,
            })
            .await
            .expect_err("stale Page-1 against higher staging_partition must fail");
        assert!(matches!(err, ZulufsError::StaleDirPartitionEpoch { .. }));
    }

    // Disjoint concurrent split `[0xC000..=0xFFFF, ep = 6]` targeting the same `Shard 2` while
    // `stage_p` is unexpired -> `Busy`!
    let disjoint_p = DirectoryPartitionRange::new(0xC000, 0xFFFF, HomeShardId(2), 6).unwrap();
    let busy_err = s2
        .install_partition_entries(InstallPartitionEntriesReq {
            dir_ino: dir3,
            parent_ino: InodeId::ROOT,
            partition: disjoint_p,
            quota_root_ino: None,
            entries: Vec::new(),
            append_batch: false,
            final_batch: true,
        })
        .await
        .expect_err("disjoint concurrent split on same dest_shard must fail with Busy");
    assert!(matches!(busy_err, ZulufsError::Busy(_)));

    // Finalize `stage_p` (`append_batch: true, final_batch: true`), then verify `!final_batch` on
    // the activated partition returns `StaleDirPartitionEpoch`:
    s2.install_partition_entries(InstallPartitionEntriesReq {
        dir_ino: dir3,
        parent_ino: InodeId::ROOT,
        partition: stage_p,
        quota_root_ino: None,
        entries: Vec::new(),
        append_batch: true,
        final_batch: true,
    })
    .await
    .unwrap();
    for ab in [false, true] {
        let err = s2
            .install_partition_entries(InstallPartitionEntriesReq {
                dir_ino: dir3,
                parent_ino: InodeId::ROOT,
                partition: stage_p,
                quota_root_ino: None,
                entries: Vec::new(),
                append_batch: ab,
                final_batch: false,
            })
            .await
            .expect_err("non-final batch on already-activated partition must fail");
        assert!(matches!(err, ZulufsError::StaleDirPartitionEpoch { .. }));
    }

    srv.shutdown().await;
}

/// R5 Blocking 2 regression:
/// 1. Non-home `dest_shard` reaching `local_dentry_count >= split_threshold` after Step-2
///    `InstallPartitionEntries` does NOT trigger a cascading auto-split before `dir_ino.home_shard()`'s
///    `DirMeta.partitions` assigns that subrange to `dest_shard`.
/// 2. `UpdateDirPartitionTable` strictly rejects stale/uncommitted/mismatched-owner updates so
///    `dm.partitions` NEVER contains overlapping intervals.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cascading_auto_split_waits_for_upstream_commit_and_update_partition_table_rejects_overlap()
{
    use zulufs_common::{
        CommitPartitionSplitReq, DirectoryPartitionRange, FileType, FreezeSubrangeReq,
        InstallPartitionEntriesReq,
    };

    let srv = start_manual_sweep_meta(&[0, 1, 2], 4, 0).await;
    let s0 = srv.namespace_shard(HomeShardId(0)).unwrap();
    let s1 = srv.namespace_shard(HomeShardId(1)).unwrap();

    let cdir = s0
        .mkdir(MkdirReq {
            parent: InodeId::ROOT,
            name: "b2_cascading_guard".into(),
            mode: 0o755,
            uid: 0,
            gid: 0,
        })
        .await
        .unwrap()
        .attr
        .inode_id;

    let seed_attr = routed_create_cached(&srv, None, InodeId::ROOT, "b2_seed.bin", 8200, 1)
        .await
        .unwrap();
    let mut upper_entries = Vec::new();
    for i in 0..3 {
        let nm = find_name_in_range("b2_q2", 0x8000, 0xBFFF, i);
        upper_entries.push(DirEntry {
            inode_id: seed_attr.inode_id,
            file_type: FileType::Regular,
            name: bytes::Bytes::from(nm),
        });
    }
    for i in 0..3 {
        let nm = find_name_in_range("b2_q3", 0xC000, 0xFFFF, i);
        upper_entries.push(DirEntry {
            inode_id: seed_attr.inode_id,
            file_type: FileType::Regular,
            name: bytes::Bytes::from(nm),
        });
    }

    // Step 1 & Step 2 of upstream split on Shard 0 -> Shard 1 (WITHOUT Step 3 `CommitPartitionSplit` yet!):
    let fdm = s0
        .freeze_subrange(FreezeSubrangeReq {
            dir_ino: cdir,
            freeze_start: 0x8000,
            freeze_end: 0xFFFF,
            dest_shard: HomeShardId(1),
            lease_ms: 15_000,
        })
        .await
        .unwrap();
    let ep_up = fdm.max_partition_epoch() + 1;
    let left_s0 = DirectoryPartitionRange::new(0x0000, 0x7FFF, HomeShardId(0), ep_up).unwrap();
    let right_s1 = DirectoryPartitionRange::new(0x8000, 0xFFFF, HomeShardId(1), ep_up).unwrap();
    s1.install_partition_entries(InstallPartitionEntriesReq {
        dir_ino: cdir,
        parent_ino: InodeId::ROOT,
        partition: right_s1,
        quota_root_ino: None,
        entries: upper_entries,
        append_batch: false,
        final_batch: true,
    })
    .await
    .unwrap();

    // Shard 1 now has `6 >= split_threshold (4)` entries, while Shard 0's `DirMeta.partitions`
    // STILL maps `[0x0000..=0xFFFF]` to `Shard 0`! Wait for Shard 1's background `notify` wakeup
    // to finish its check, then verify neither background nor explicit `run_auto_split_pass` split!
    let s2 = srv.namespace_shard(HomeShardId(2)).unwrap();
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert_eq!(
        s1.run_auto_split_pass().await.unwrap(),
        0,
        "Shard 1 MUST NOT initiate a cascading split before Shard 0 commits upstream ownership"
    );
    assert!(
        s2.get_dir_meta(GetDirMetaReq { dir_ino: cdir })
            .await
            .is_err(),
        "Shard 2 must have no partition installed before upstream CommitPartitionSplit"
    );
    assert_eq!(
        s1.get_dir_meta(GetDirMetaReq { dir_ino: cdir })
            .await
            .unwrap()
            .dir_meta
            .local_dentry_count,
        6
    );

    // Injecting a rogue `UpdateDirPartitionTable` for `[0x8000..=0xFFFF]` on Shard 0 while Shard 0
    // still owns `[0x0000..=0xFFFF]` MUST be ignored (NEVER creating overlapping partitions!):
    s0.apply_outbox_op(ApplyOutboxOpReq {
        item: CrossShardOutboxItem {
            op_id: (1u64 << 47) | 820_001,
            target_shard: HomeShardId(0),
            op: CrossShardOutboxOp::UpdateDirPartitionTable {
                dir_ino: cdir,
                old_range_start: 0x8000,
                old_range_end: 0xFFFF,
                new_left: DirectoryPartitionRange::new(0x8000, 0xBFFF, HomeShardId(1), ep_up + 2)
                    .unwrap(),
                new_right: DirectoryPartitionRange::new(0xC000, 0xFFFF, HomeShardId(2), ep_up + 2)
                    .unwrap(),
            },
        },
        sender_acked_watermark: None,
    })
    .await
    .unwrap();
    let dm0_before = s0
        .get_dir_meta(GetDirMetaReq { dir_ino: cdir })
        .await
        .unwrap()
        .dir_meta;
    assert_eq!(
        dm0_before.partitions.len(),
        1,
        "UpdateDirPartitionTable must reject overlapping subrange replacement"
    );
    assert_eq!(dm0_before.partitions[0].owner_shard, HomeShardId(0));

    // Now commit upstream split on Shard 0, let Shard 1's 200ms backoff elapse, and run `s1.run_auto_split_pass()`:
    s0.commit_partition_split(CommitPartitionSplitReq {
        dir_ino: cdir,
        new_local_partition: left_s0,
        shipped_partition: right_s1,
        migrated_names: Vec::new(),
        delete_by_shipped_range: true,
    })
    .await
    .unwrap();

    tokio::time::sleep(Duration::from_millis(230)).await;
    assert_eq!(
        s1.run_auto_split_pass().await.unwrap(),
        0,
        "Shard 1 must remain fenced until Shard 0 delivers ConfirmPartitionSplit"
    );
    let _ = s0.run_outbox_delivery_pass().await.unwrap();
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        let _ = s1.run_auto_split_pass().await.unwrap();
        let _ = s1.run_outbox_delivery_pass().await.unwrap();
        let dm0_now = s0
            .get_dir_meta(GetDirMetaReq { dir_ino: cdir })
            .await
            .unwrap()
            .dir_meta;
        if dm0_now.partitions.len() == 3 {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "Shard 1 must execute cascading split to Shard 2 once Shard 0 confirms ownership"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let dm0_after = s0
        .get_dir_meta(GetDirMetaReq { dir_ino: cdir })
        .await
        .unwrap()
        .dir_meta;
    assert_eq!(dm0_after.partitions.len(), 3);
    assert_eq!(dm0_after.partitions[0].start_hash, 0x0000);
    for w in dm0_after.partitions.windows(2) {
        assert_eq!(
            w[0].end_hash + 1,
            w[1].start_hash,
            "partitions must be strictly contiguous and non-overlapping: {:?}",
            dm0_after.partitions
        );
    }
    assert_eq!(dm0_after.partitions.last().unwrap().end_hash, 0xFFFF);

    srv.shutdown().await;
}

/// R5 Blocking 3 regression:
/// 1. Active `installing_subrange` blocks both `NamespaceCmd::Rmdir` and `FreezeEmptyPartition` (`Busy`).
/// 2. `FreezeEmptyPartitionReq.expected_partitions` rejects stale partition layouts on remote shards
///    even before `UpdateDirPartitionTable` reaches `home_shard`, and `RmdirSplitDir` / `rmdir`
///    detects lower-epoch sibling splits where scalar `max_partition_epoch()` did not change!
/// 3. `RmdirSplitDir` rejects Raft commits arriving at `ts_ms >= freeze_expires_at_ms` (`Busy`).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn split_rmdir_fences_lower_epoch_sibling_split_installing_subrange_and_expired_freeze_commit()
 {
    use zulufs_common::{
        CommitPartitionSplitReq, DirectoryPartitionRange, FreezeEmptyPartitionReq,
        FreezeSubrangeReq, InstallPartitionEntriesReq, RmdirReq,
    };
    use zulufs_meta::MetaRaftResponse;

    let srv = start_manual_sweep_meta(&[0, 1, 2, 3], 0, 0).await;
    let s0 = srv.namespace_shard(HomeShardId(0)).unwrap();
    let s1 = srv.namespace_shard(HomeShardId(1)).unwrap();
    let s2 = srv.namespace_shard(HomeShardId(2)).unwrap();
    let s3 = srv.namespace_shard(HomeShardId(3)).unwrap();

    // --- 3a) `installing_subrange` blocks `NamespaceCmd::Rmdir` and `FreezeEmptyPartition` ---
    let inst_dir = s0
        .mkdir(MkdirReq {
            parent: InodeId::ROOT,
            name: "b3_installing_dir".into(),
            mode: 0o755,
            uid: 0,
            gid: 0,
        })
        .await
        .unwrap()
        .attr
        .inode_id;
    let stage_home = DirectoryPartitionRange::new(0x8000, 0xFFFF, HomeShardId(0), 2).unwrap();
    s0.install_partition_entries(InstallPartitionEntriesReq {
        dir_ino: inst_dir,
        parent_ino: InodeId::ROOT,
        partition: stage_home,
        quota_root_ino: None,
        entries: Vec::new(),
        append_batch: false,
        final_batch: false,
    })
    .await
    .unwrap();
    let rmdir_inst_err = s0
        .rmdir(RmdirReq {
            parent: InodeId::ROOT,
            name: "b3_installing_dir".into(),
        })
        .await
        .expect_err("Rmdir during active installing_subrange must return Busy");
    assert!(matches!(rmdir_inst_err, ZulufsError::Busy(_)));
    let freeze_inst_err = s0
        .freeze_empty_partition(FreezeEmptyPartitionReq {
            dir_ino: inst_dir,
            lease_ms: 3_000,
            expected_partitions: Vec::new(),
        })
        .await
        .expect_err("FreezeEmptyPartition during active installing_subrange must return Busy");
    assert!(matches!(freeze_inst_err, ZulufsError::Busy(_)));

    // --- 3b) Lower-epoch sibling split (`max_partition_epoch` unchanged!) + `expected_partitions` ---
    let sdir = s0
        .mkdir(MkdirReq {
            parent: InodeId::ROOT,
            name: "b3_lower_epoch_sibling".into(),
            mode: 0o755,
            uid: 0,
            gid: 0,
        })
        .await
        .unwrap()
        .attr
        .inode_id;
    // Split `[0x8000..=0xFFFF]` -> `Shard 1` (`epoch = 3`), then split `[0x4000..=0x7FFF]` -> `Shard 2`
    // and bump `[0x0000..=0x3FFF]` <-> `Shard 2` so `Shard 0`'s `max_partition_epoch == 9` while
    // `Shard 1`'s local `DirMeta` is still at `epoch = 3`!
    s0.split_dir_subrange(SplitDirSubrangeReq {
        dir_ino: sdir,
        dest_shard: HomeShardId(1),
    })
    .await
    .unwrap();
    s0.split_dir_subrange(SplitDirSubrangeReq {
        dir_ino: sdir,
        dest_shard: HomeShardId(2),
    })
    .await
    .unwrap();
    s0.split_dir_subrange(SplitDirSubrangeReq {
        dir_ino: sdir,
        dest_shard: HomeShardId(2),
    })
    .await
    .unwrap();
    s0.split_dir_subrange(SplitDirSubrangeReq {
        dir_ino: sdir,
        dest_shard: HomeShardId(2),
    })
    .await
    .unwrap();

    let dm_before_s1_split = s0
        .get_dir_meta(GetDirMetaReq { dir_ino: sdir })
        .await
        .unwrap()
        .dir_meta;
    let max_ep_before = dm_before_s1_split.max_partition_epoch();
    assert!(
        max_ep_before >= 9,
        "Shard 0 max_partition_epoch should be >= 9, got {max_ep_before}"
    );
    let stale_s1_expected: Vec<DirectoryPartitionRange> = dm_before_s1_split
        .partitions
        .iter()
        .copied()
        .filter(|p| p.owner_shard == HomeShardId(1))
        .collect();
    assert_eq!(stale_s1_expected.len(), 1);
    assert_eq!(stale_s1_expected[0].partition_epoch, 3);

    // Create a file in `[0xC000..=0xFFFF]` on `Shard 1`, then manually split `Shard 1` (`[0x8000..=0xFFFF, ep=3]`)
    // -> `Shard 3` (`[0xC000..=0xFFFF, ep=5 < max_ep_before]`!) WITHOUT delivering `Shard 1`'s outbox yet!
    let s3_live_name = find_name_in_range("b3_live_s3", 0xC000, 0xFFFF, 0);
    let live_attr = s1
        .create(CreateReq {
            parent: sdir,
            name: s3_live_name.clone(),
            mode: 0o644,
            uid: 0,
            gid: 0,
            session_id: 8300,
            handle_id: 1,
            callback_endpoint: None,
            expected_size: None,
            alloc_view_id: 1,
        })
        .await
        .unwrap()
        .attr;
    let fdm_s1 = s1
        .freeze_subrange(FreezeSubrangeReq {
            dir_ino: sdir,
            freeze_start: 0xC000,
            freeze_end: 0xFFFF,
            dest_shard: HomeShardId(3),
            lease_ms: 10_000,
        })
        .await
        .unwrap();
    let ep_s1_split = fdm_s1.max_partition_epoch() + 1;
    assert!(
        ep_s1_split < max_ep_before,
        "sibling split epoch {ep_s1_split} must be < directory max_partition_epoch {max_ep_before}"
    );
    let s1_left =
        DirectoryPartitionRange::new(0x8000, 0xBFFF, HomeShardId(1), ep_s1_split).unwrap();
    let s3_right =
        DirectoryPartitionRange::new(0xC000, 0xFFFF, HomeShardId(3), ep_s1_split).unwrap();
    s3.install_partition_entries(InstallPartitionEntriesReq {
        dir_ino: sdir,
        parent_ino: InodeId::ROOT,
        partition: s3_right,
        quota_root_ino: None,
        entries: vec![DirEntry {
            inode_id: live_attr.inode_id,
            file_type: live_attr.file_type,
            name: bytes::Bytes::from(s3_live_name.clone()),
        }],
        append_batch: false,
        final_batch: true,
    })
    .await
    .unwrap();
    s1.commit_partition_split(CommitPartitionSplitReq {
        dir_ino: sdir,
        new_local_partition: s1_left,
        shipped_partition: s3_right,
        migrated_names: Vec::new(),
        delete_by_shipped_range: true,
    })
    .await
    .unwrap();

    // Even BEFORE `Shard 1` delivers `UpdateDirPartitionTable` to `Shard 0` (and even though `Shard 1`'s
    // `[0x8000..=0xBFFF]` has `0` local dentries!), `s0.rmdir(sdir)` MUST fail with `StaleDirPartitionEpoch`
    // because `FreezeEmptyPartitionReq.expected_partitions` mismatches `Shard 1`'s shrunk partition!
    let rmdir_pre_outbox = s0
        .rmdir(RmdirReq {
            parent: InodeId::ROOT,
            name: "b3_lower_epoch_sibling".into(),
        })
        .await
        .expect_err("FreezeEmptyPartition on Shard 1 must reject stale expected_partitions");
    assert!(matches!(
        rmdir_pre_outbox,
        ZulufsError::StaleDirPartitionEpoch { .. }
    ));

    // Now deliver `Shard 1`'s `UpdateDirPartitionTable` to `Shard 0`: verify `max_partition_epoch`
    // on `Shard 0` is STILL `max_ep_before`, yet `RmdirSplitDir` with `dm_before_s1_split.partitions`
    // rejects with `StaleDirPartitionEpoch`!
    let _ = s1.run_outbox_delivery_pass().await.unwrap();
    let dm_after_s1_split = s0
        .get_dir_meta(GetDirMetaReq { dir_ino: sdir })
        .await
        .unwrap()
        .dir_meta;
    assert_eq!(dm_after_s1_split.max_partition_epoch(), max_ep_before);
    assert_ne!(dm_after_s1_split.partitions, dm_before_s1_split.partitions);

    let stale_split_rmdir = s0
        .raft()
        .client_write(MetaRaftRequest {
            proposed_ts_ms: 5_000,
            payload: zulufs_common::encode_compact(&NamespaceCmd::RmdirSplitDir {
                parent: InodeId::ROOT,
                name: "b3_lower_epoch_sibling".into(),
                target_dir_ino: sdir,
                partition_shards: vec![HomeShardId(0), HomeShardId(1), HomeShardId(2)],
                expected_partitions: dm_before_s1_split.partitions,
                freeze_expires_at_ms: 100_000,
            })
            .unwrap(),
        })
        .await
        .unwrap();
    match stale_split_rmdir.data {
        MetaRaftResponse::Err(werr) => assert!(matches!(
            ZulufsError::from(werr),
            ZulufsError::StaleDirPartitionEpoch { .. }
        )),
        other => {
            panic!("expected StaleDirPartitionEpoch on lower-epoch sibling split, got {other:?}")
        }
    }

    // --- 3c) `freeze_expires_at_ms` expiration before Raft commit -> `Busy` ---
    s3.unlink(UnlinkReq {
        parent: sdir,
        name: s3_live_name,
    })
    .await
    .unwrap();
    let _ = s3.run_outbox_delivery_pass().await.unwrap();
    let expired_commit = s0
        .raft()
        .client_write(MetaRaftRequest {
            proposed_ts_ms: 10_000,
            payload: zulufs_common::encode_compact(&NamespaceCmd::RmdirSplitDir {
                parent: InodeId::ROOT,
                name: "b3_lower_epoch_sibling".into(),
                target_dir_ino: sdir,
                partition_shards: vec![
                    HomeShardId(0),
                    HomeShardId(1),
                    HomeShardId(2),
                    HomeShardId(3),
                ],
                expected_partitions: dm_after_s1_split.partitions.clone(),
                freeze_expires_at_ms: 10_000,
            })
            .unwrap(),
        })
        .await
        .unwrap();
    match expired_commit.data {
        MetaRaftResponse::Err(werr) => {
            assert!(matches!(ZulufsError::from(werr), ZulufsError::Busy(_)))
        }
        other => panic!("expected Busy when ts_ms >= freeze_expires_at_ms, got {other:?}"),
    }
    // Normal `s0.rmdir` on the now-empty 4-shard directory succeeds cleanly!
    s0.rmdir(RmdirReq {
        parent: InodeId::ROOT,
        name: "b3_lower_epoch_sibling".into(),
    })
    .await
    .unwrap();
    let _ = s2.get_dir_meta(GetDirMetaReq { dir_ino: sdir }).await;
    let _ = s0.run_outbox_delivery_pass().await.unwrap();
    assert!(
        s3.get_dir_meta(GetDirMetaReq { dir_ino: sdir })
            .await
            .is_err()
    );

    srv.shutdown().await;
}

/// R5 Blocking 4 regression:
/// 1. `restore_trash` and `sweep_expired_freezes_and_trash` probe & write `[2u8]` to `b"HR/"`
///    via `AbortTrashRestore` before clearing `b"HI/{op_id}"`, rejecting delayed `RestoreTrashDentry`
///    packets with `StaleHandle` while per-attempt `intent_id` lets subsequent retries succeed.
/// 2. `rename` probes & fences `b"NI/{intent_id}" = [2u8]` via `AbortRenameInstall` before clearing
///    `b"M/{intent_id}"` on `InstallDst` errors, rolls forward `RemoveSrc` when `[1u8]` already
///    committed, and retains `b"M/{intent_id}"` when the fence RPC itself fails.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn abort_trash_restore_and_abort_rename_install_fence_delayed_commits_and_roll_forward() {
    use std::sync::atomic::AtomicBool;
    use zulufs_common::FileType;
    use zulufs_meta::namespace::types::{
        PREFIX_RENAME_INTENT, PREFIX_TRASH_RESTORE_DEDUP, PREFIX_TRASH_RESTORE_INTENT,
        RenameIntentRecord,
    };

    let srv = start_manual_sweep_meta(&[0], 0, 3_600_000).await;
    let s0 = srv.namespace_shard(HomeShardId(0)).unwrap();

    let srv_s1 = MetaServer::start(
        MetaServerConfig {
            node_id: 1,
            bind_addr: "127.0.0.1:0".into(),
            shards: vec![HomeShardId(1)],
            host_placement: false,
            placement_endpoints: vec![srv.endpoint().clone()],
            namespace: NamespaceConfig {
                home_shard: HomeShardId(1),
                session_grace_ms: 60_000,
                split_threshold: 0,
                trash_retention_ms: 3_600_000,
            },
            background_sweep_interval: Duration::from_secs(3600),
            ..MetaServerConfig::default()
        },
        Arc::new(MemoryEngine::new()),
    )
    .await
    .unwrap();
    let mut mem_s1 = BTreeMap::new();
    mem_s1.insert(1, srv_s1.endpoint().clone());
    srv_s1.initialize_cluster(mem_s1).await.unwrap();
    while !srv_s1.namespace_shard(HomeShardId(1)).unwrap().is_leader() {
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let s1 = srv_s1.namespace_shard(HomeShardId(1)).unwrap();

    struct FenceTestProxy {
        fwd_tcp: Arc<zulufs_transport::TcpTransport>,
        real_ep: zulufs_transport::EndpointAddr,
        fail_install_dst_domain: AtomicBool,
        commit_then_domain_err_install_dst: AtomicBool,
        fail_abort_rename: AtomicBool,
        last_restore_intent_id: AtomicU64,
        last_rename_intent_id: AtomicU64,
    }
    impl zulufs_transport::RpcHandler for FenceTestProxy {
        fn handle_rpc(
            &self,
            ctx: zulufs_transport::RpcContext,
            payload: bytes::Bytes,
        ) -> std::pin::Pin<
            Box<dyn std::future::Future<Output = zulufs_common::Result<bytes::Bytes>> + Send + '_>,
        > {
            Box::pin(async move {
                if ctx.header.op_code == zulufs_common::RpcOpCode::NsCrossShardRenameCommit as u16 {
                    let req: CrossShardRenameCommitReq =
                        zulufs_common::decode_compact(strip_auth_envelope(&ctx.header, &payload))?;
                    match req.action {
                        CrossShardRenameAction::RestoreTrashDentry { intent_id, .. } => {
                            self.last_restore_intent_id
                                .store(intent_id, Ordering::SeqCst);
                        }
                        CrossShardRenameAction::InstallDst { intent_id, .. } => {
                            self.last_rename_intent_id
                                .store(intent_id, Ordering::SeqCst);
                            if self.fail_install_dst_domain.load(Ordering::SeqCst) {
                                return Err(ZulufsError::DirectoryNotEmpty(
                                    "concurrently populated target directory".into(),
                                ));
                            }
                            if self
                                .commit_then_domain_err_install_dst
                                .swap(false, Ordering::SeqCst)
                            {
                                let _ = self
                                    .fwd_tcp
                                    .call_rpc_frame(
                                        &self.real_ep,
                                        ctx.header,
                                        payload,
                                        Duration::from_secs(3),
                                    )
                                    .await?;
                                return Err(ZulufsError::Busy(
                                    "simulated retry Busy after earlier packet committed [1u8]"
                                        .into(),
                                ));
                            }
                        }
                        CrossShardRenameAction::AbortRenameInstall { .. }
                            if self.fail_abort_rename.load(Ordering::SeqCst) =>
                        {
                            return Err(ZulufsError::TransportClosed(
                                "simulated AbortRenameInstall transport failure".into(),
                            ));
                        }
                        _ => {}
                    }
                }
                self.fwd_tcp
                    .call_rpc_frame(&self.real_ep, ctx.header, payload, Duration::from_secs(3))
                    .await
            })
        }
    }

    let proxy_tcp = zulufs_transport::TcpTransport::new();
    let proxy = Arc::new(FenceTestProxy {
        fwd_tcp: Arc::clone(&proxy_tcp),
        real_ep: srv_s1.endpoint().clone(),
        fail_install_dst_domain: AtomicBool::new(false),
        commit_then_domain_err_install_dst: AtomicBool::new(false),
        fail_abort_rename: AtomicBool::new(false),
        last_restore_intent_id: AtomicU64::new(0),
        last_rename_intent_id: AtomicU64::new(0),
    });
    let proxy_ep = proxy_tcp
        .bind_and_serve("127.0.0.1:0", Arc::clone(&proxy) as _, None)
        .await
        .unwrap();
    srv.placement()
        .register_shard(zulufs_common::PlacementRegisterShardReq {
            shard_id: HomeShardId(1),
            endpoints: vec![proxy_ep.as_str().to_owned()],
        })
        .await
        .unwrap();

    // --- 4a) `restore_trash` domain failure writes `[2u8]` to `b"HR/"`, fencing delayed packet,
    //         while a subsequent retry with a fresh `intent_id` succeeds! ---
    let tdir = s0
        .mkdir(MkdirReq {
            parent: InodeId::ROOT,
            name: "b4_trash_dir".into(),
            mode: 0o755,
            uid: 0,
            gid: 0,
        })
        .await
        .unwrap()
        .attr
        .inode_id;
    let rname = find_name_in_range("b4_rest", 0x8000, 0xFFFF, 0);
    let orig_attr = s0
        .create(CreateReq {
            parent: tdir,
            name: rname.clone(),
            mode: 0o644,
            uid: 0,
            gid: 0,
            session_id: 8400,
            handle_id: 1,
            callback_endpoint: None,
            expected_size: None,
            alloc_view_id: 1,
        })
        .await
        .unwrap()
        .attr;
    s0.unlink(UnlinkReq {
        parent: tdir,
        name: rname.clone(),
    })
    .await
    .unwrap();
    let op_id = s0.list_trash().await.unwrap().items[0].op_id;
    s0.split_dir_subrange(SplitDirSubrangeReq {
        dir_ino: tdir,
        dest_shard: HomeShardId(1),
    })
    .await
    .unwrap();

    // Occupy `rname` on Shard 1 so Attempt 1 of `restore_trash` fails with `AlreadyExists`:
    let _blocker = s1
        .create(CreateReq {
            parent: tdir,
            name: rname.clone(),
            mode: 0o644,
            uid: 0,
            gid: 0,
            session_id: 8401,
            handle_id: 1,
            callback_endpoint: None,
            expected_size: None,
            alloc_view_id: 1,
        })
        .await
        .unwrap();
    let err1 = s0
        .restore_trash(RestoreTrashReq { op_id })
        .await
        .expect_err("restore_trash must fail with AlreadyExists");
    assert!(matches!(err1, ZulufsError::AlreadyExists(_)));
    let attempt1_id = proxy.last_restore_intent_id.load(Ordering::SeqCst);
    assert!(attempt1_id > 0);
    assert!(
        srv.kv()
            .scan_prefix(s0.cfs().state_cf, PREFIX_TRASH_RESTORE_INTENT)
            .await
            .unwrap()
            .is_empty(),
        "b\"HI/\" must be cleared after AbortTrashRestore succeeded"
    );

    // Unlink blocker on Shard 1, then inject a delayed duplicate packet from Attempt 1 (`attempt1_id`):
    // MUST be rejected with `StaleHandle` by `b"HR/{0}{attempt1_id}" == [2u8]`!
    s1.unlink(UnlinkReq {
        parent: tdir,
        name: rname.clone(),
    })
    .await
    .unwrap();
    let delayed_restore = s1
        .cross_shard_rename_commit(CrossShardRenameCommitReq {
            action: CrossShardRenameAction::RestoreTrashDentry {
                trash_shard: HomeShardId(0),
                op_id,
                intent_id: attempt1_id,
                parent: tdir,
                name: rname.clone(),
                entry: DirEntry {
                    inode_id: orig_attr.inode_id,
                    file_type: FileType::Regular,
                    name: bytes::Bytes::from(rname.clone()),
                },
            },
        })
        .await
        .expect_err("delayed RestoreTrashDentry for aborted intent_id must return StaleHandle");
    assert!(matches!(delayed_restore, ZulufsError::StaleHandle(_)));

    // Now retry `s0.restore_trash(op_id)`: allocates a NEW `intent_id != attempt1_id` and succeeds!
    let restored = s0.restore_trash(RestoreTrashReq { op_id }).await.unwrap();
    let attempt2_id = proxy.last_restore_intent_id.load(Ordering::SeqCst);
    assert_ne!(attempt2_id, attempt1_id);
    assert_eq!(restored.inode_id, orig_attr.inode_id);

    // --- 4b) Uncommitted expired `b"HI/"` swept by `sweep_expired_freezes_and_trash` fences `[2u8]` ---
    s1.unlink(UnlinkReq {
        parent: tdir,
        name: rname.clone(),
    })
    .await
    .unwrap();
    let op_s1_blocker_list = s1.list_trash().await.unwrap().items;
    assert!(!op_s1_blocker_list.is_empty());
    let uncomm_intent_id = 840_777u64;
    s0.raft()
        .client_write(MetaRaftRequest {
            proposed_ts_ms: 1,
            payload: zulufs_common::encode_compact(&NamespaceCmd::RecordTrashRestoreIntent(
                TrashRestoreIntentRecord {
                    op_id: op_s1_blocker_list[0].op_id, // rejected unless in s0 trash; create real s0 trash item below!
                    intent_id: uncomm_intent_id,
                    target_partition_shard: HomeShardId(1),
                    original_parent: tdir,
                    original_name: rname.clone(),
                    inode_id: orig_attr.inode_id,
                    file_type: FileType::Regular,
                    expires_at_ms: 1,
                },
            ))
            .unwrap(),
        })
        .await
        .unwrap();
    // Create a real s0 trash item (`low_name` in `[0..=0x7FFF]` on Shard 0):
    let low_name = find_name_in_range("b4_low", 0x0000, 0x7FFF, 0);
    let low_attr = s0
        .create(CreateReq {
            parent: tdir,
            name: low_name.clone(),
            mode: 0o644,
            uid: 0,
            gid: 0,
            session_id: 8402,
            handle_id: 1,
            callback_endpoint: None,
            expected_size: None,
            alloc_view_id: 1,
        })
        .await
        .unwrap()
        .attr;
    s0.unlink(UnlinkReq {
        parent: tdir,
        name: low_name,
    })
    .await
    .unwrap();
    let s0_op2 = s0.list_trash().await.unwrap().items[0].op_id;
    s0.raft()
        .client_write(MetaRaftRequest {
            proposed_ts_ms: 1,
            payload: zulufs_common::encode_compact(&NamespaceCmd::RecordTrashRestoreIntent(
                TrashRestoreIntentRecord {
                    op_id: s0_op2,
                    intent_id: uncomm_intent_id,
                    target_partition_shard: HomeShardId(1),
                    original_parent: tdir,
                    original_name: rname.clone(),
                    inode_id: low_attr.inode_id,
                    file_type: FileType::Regular,
                    expires_at_ms: 1,
                },
            ))
            .unwrap(),
        })
        .await
        .unwrap();
    let _ = s0.sweep_expired_freezes_and_trash().await.unwrap();
    assert!(
        s0.list_trash()
            .await
            .unwrap()
            .items
            .iter()
            .any(|it| it.op_id == s0_op2),
        "uncommitted expired TrashRestoreIntent must NOT resurrect trash item 5s later"
    );
    let late_swept_err = s1
        .cross_shard_rename_commit(CrossShardRenameCommitReq {
            action: CrossShardRenameAction::RestoreTrashDentry {
                trash_shard: HomeShardId(0),
                op_id: s0_op2,
                intent_id: uncomm_intent_id,
                parent: tdir,
                name: rname.clone(),
                entry: DirEntry {
                    inode_id: low_attr.inode_id,
                    file_type: FileType::Regular,
                    name: bytes::Bytes::from(rname.clone()),
                },
            },
        })
        .await
        .expect_err("swept uncommitted TrashRestoreIntent must write [2u8] fence on Shard 1");
    assert!(matches!(late_swept_err, ZulufsError::StaleHandle(_)));
    assert!(
        !srv_s1
            .kv()
            .scan_prefix(s1.cfs().state_cf, PREFIX_TRASH_RESTORE_DEDUP)
            .await
            .unwrap()
            .is_empty()
    );

    // --- 4c) `rename` fences `[2u8]` on `InstallDst` error, rolls forward when `[1u8]` already
    //         committed, and retains `b"M/{intent_id}"` if `AbortRenameInstall` fails ---
    let rdst = s0
        .mkdir(MkdirReq {
            parent: InodeId::ROOT,
            name: "b4_rename_dst".into(),
            mode: 0o755,
            uid: 0,
            gid: 0,
        })
        .await
        .unwrap()
        .attr
        .inode_id;
    s0.pre_shard_dir(PreShardDirReq {
        dir_ino: rdst,
        shard_ids: vec![HomeShardId(1)],
    })
    .await
    .unwrap();
    // Create non-empty target directory `"occ_dir"` on Shard 1 so `InstallDst` returns `DirectoryNotEmpty`:
    let occ_dir = s1
        .mkdir(MkdirReq {
            parent: rdst,
            name: "occ_dir".into(),
            mode: 0o755,
            uid: 0,
            gid: 0,
        })
        .await
        .unwrap()
        .attr
        .inode_id;
    let _ = s1
        .create(CreateReq {
            parent: occ_dir,
            name: "inner".into(),
            mode: 0o644,
            uid: 0,
            gid: 0,
            session_id: 8403,
            handle_id: 1,
            callback_endpoint: None,
            expected_size: None,
            alloc_view_id: 1,
        })
        .await
        .unwrap();
    let src_dir = s0
        .mkdir(MkdirReq {
            parent: InodeId::ROOT,
            name: "b4_rn_src_dir".into(),
            mode: 0o755,
            uid: 0,
            gid: 0,
        })
        .await
        .unwrap()
        .attr
        .inode_id;

    // 4c-i) `InstallDst` returns `DirectoryNotEmpty` (after `RecordRenameIntent`) while
    //       `AbortRenameInstall` fails -> `b"M/{intent_id}"` MUST be retained!
    proxy.fail_install_dst_domain.store(true, Ordering::SeqCst);
    proxy.fail_abort_rename.store(true, Ordering::SeqCst);
    let rn_keep_err = s0
        .rename(RenameReq {
            src_parent: InodeId::ROOT,
            src_name: "b4_rn_src_dir".into(),
            dst_parent: rdst,
            dst_name: "fresh_dst_dir_1".into(),
        })
        .await
        .expect_err("InstallDst domain error must fail");
    proxy.fail_abort_rename.store(false, Ordering::SeqCst);
    assert!(matches!(rn_keep_err, ZulufsError::DirectoryNotEmpty(_)));
    let kept_m = srv
        .kv()
        .scan_prefix(s0.cfs().state_cf, PREFIX_RENAME_INTENT)
        .await
        .unwrap();
    assert_eq!(
        kept_m.len(),
        1,
        "b\"M/\" must be retained when AbortRenameInstall RPC fails"
    );
    // Expire & sweep `kept_m` cleanly:
    let mut kept_rec: RenameIntentRecord = zulufs_common::decode_compact(&kept_m[0].1).unwrap();
    kept_rec.expires_at_ms = 1;
    s0.raft()
        .client_write(MetaRaftRequest {
            proposed_ts_ms: 1,
            payload: zulufs_common::encode_compact(&NamespaceCmd::RecordRenameIntent(kept_rec))
                .unwrap(),
        })
        .await
        .unwrap();
    let _ = s0.sweep_expired_freezes_and_trash().await.unwrap();

    // 4c-ii) `AbortRenameInstall` succeeds -> clears `b"M/"` AND writes `[2u8]` on Shard 1!
    let rn_fence_err = s0
        .rename(RenameReq {
            src_parent: InodeId::ROOT,
            src_name: "b4_rn_src_dir".into(),
            dst_parent: rdst,
            dst_name: "fresh_dst_dir_2".into(),
        })
        .await
        .expect_err("InstallDst domain error must fail");
    proxy.fail_install_dst_domain.store(false, Ordering::SeqCst);
    assert!(matches!(rn_fence_err, ZulufsError::DirectoryNotEmpty(_)));
    let fenced_rn_id = proxy.last_rename_intent_id.load(Ordering::SeqCst);
    assert!(
        srv.kv()
            .scan_prefix(s0.cfs().state_cf, PREFIX_RENAME_INTENT)
            .await
            .unwrap()
            .is_empty()
    );
    let late_install = s1
        .cross_shard_rename_commit(CrossShardRenameCommitReq {
            action: CrossShardRenameAction::InstallDst {
                intent_id: fenced_rn_id,
                dst_parent: rdst,
                dst_name: "free_after_abort".into(),
                entry: DirEntry {
                    inode_id: src_dir,
                    file_type: FileType::Directory,
                    name: bytes::Bytes::from_static(b"free_after_abort"),
                },
                overwritten_dir_freeze: None,
                dir_lock_expires_at_ms: None,
            },
        })
        .await
        .expect_err("delayed InstallDst after rename error fence must return StaleHandle");
    assert!(matches!(late_install, ZulufsError::StaleHandle(_)));

    // 4c-iii) `InstallDst` commits `[1u8]` on earlier packet before returning `Busy`, and
    //         `AbortRenameInstall` detects `[1u8]` (`overwritten.is_some()`) -> rolls forward `RemoveSrc`!
    let rf_src = s0
        .create(CreateReq {
            parent: InodeId::ROOT,
            name: "b4_rf_src.bin".into(),
            mode: 0o644,
            uid: 0,
            gid: 0,
            session_id: 8404,
            handle_id: 1,
            callback_endpoint: None,
            expected_size: None,
            alloc_view_id: 1,
        })
        .await
        .unwrap()
        .attr;
    proxy
        .commit_then_domain_err_install_dst
        .store(true, Ordering::SeqCst);
    s0.rename(RenameReq {
        src_parent: InodeId::ROOT,
        src_name: "b4_rf_src.bin".into(),
        dst_parent: rdst,
        dst_name: "b4_rf_dst.bin".into(),
    })
    .await
    .expect("AbortRenameInstall seeing [1u8] must roll forward RemoveSrc and succeed");
    assert!(
        s0.lookup_dentry(LookupReq {
            parent: InodeId::ROOT,
            name: "b4_rf_src.bin".into(),
        })
        .await
        .unwrap()
        .attr
        .is_none()
    );
    assert_eq!(
        s1.lookup_dentry(LookupReq {
            parent: rdst,
            name: "b4_rf_dst.bin".into(),
        })
        .await
        .unwrap()
        .attr
        .unwrap()
        .inode_id,
        rf_src.inode_id
    );

    proxy_tcp.shutdown();
    srv_s1.shutdown().await;
    srv.shutdown().await;
}

/// R5 Blocking 5 + Non-Blocking 7 regression:
/// 1. `reclaim_quota_pressure_trash_locked` filters out partially-unlinked multi-hardlink trash
///    items (`total_trashed_links < nlink`) so live hardlinked files never have their trashed link
///    pointlessly destroyed, while evicting single-link / fully-unlinked items cleanly.
/// 2. When concurrent writes on `requester_shard` consume part of `requester_floor` during remote
///    trash eviction (so `recall_remote_grants_targets_locked` returns `rec_b < fb`), eviction uses
///    actual `(rec_b, rec_i)` + `DirQuota` headroom to continue FIFO eviction instead of failing
///    prematurely with `EDQUOT`.
/// 3. Remote `b"KG/{grant_id}"` dedup keys and `pending_confirm_grant_ids` prune in bounded FIFO
///    order without evicting `pending_ack_recalls`-referenced IDs, and `retire_deleted_directory`
///    deletes all tracked `b"KG/"` keys.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn quota_pressure_trash_eviction_handles_concurrent_floor_consumption_filters_live_hardlinks_and_bounds_kg_dedup()
 {
    use std::sync::atomic::AtomicBool;
    use zulufs_common::{
        AcquireQuotaGrantReq, RecallQuotaGrantReq, RmdirReq, UnconfirmedGrantSpec,
    };
    use zulufs_meta::namespace::types::{QuotaGrantRecord, encode_ino_key3, encode_u64_key3};

    let srv = start_manual_sweep_meta(&[0], 0, 3_600_000).await;
    let s0 = srv.namespace_shard(HomeShardId(0)).unwrap();

    let srv_s1 = MetaServer::start(
        MetaServerConfig {
            node_id: 1,
            bind_addr: "127.0.0.1:0".into(),
            shards: vec![HomeShardId(1)],
            host_placement: false,
            placement_endpoints: vec![srv.endpoint().clone()],
            namespace: NamespaceConfig {
                home_shard: HomeShardId(1),
                session_grace_ms: 60_000,
                split_threshold: 0,
                trash_retention_ms: 3_600_000,
            },
            background_sweep_interval: Duration::from_secs(3600),
            ..MetaServerConfig::default()
        },
        Arc::new(MemoryEngine::new()),
    )
    .await
    .unwrap();
    let mut mem_s1 = BTreeMap::new();
    mem_s1.insert(1, srv_s1.endpoint().clone());
    srv_s1.initialize_cluster(mem_s1).await.unwrap();
    while !srv_s1.namespace_shard(HomeShardId(1)).unwrap().is_leader() {
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let s1 = srv_s1.namespace_shard(HomeShardId(1)).unwrap();

    // --- 5a) Filter partially-unlinked multi-hardlink (`total_trashed_links < nlink`) ---
    let qdir_hl = s0
        .mkdir(MkdirReq {
            parent: InodeId::ROOT,
            name: "b5_hardlink_qdir".into(),
            mode: 0o755,
            uid: 0,
            gid: 0,
        })
        .await
        .unwrap()
        .attr
        .inode_id;
    s0.set_dir_quota(SetDirQuotaReq {
        dir_ino: qdir_hl,
        max_bytes: 12_000,
        max_inodes: 16,
    })
    .await
    .unwrap();

    let hl_attr = routed_create_and_write_bytes(&srv, qdir_hl, "hl_keep_live.bin", 4_000, 8500, 1)
        .await
        .unwrap();
    s0.link(LinkReq {
        inode_id: hl_attr.inode_id,
        new_parent: qdir_hl,
        new_name: "hl_trashed_link.bin".into(),
    })
    .await
    .unwrap();
    // Unlink ONLY 1 of the 2 links (`hl_trashed_link.bin` is now the OLDEST trash item, `1 < nlink(2)`!):
    s0.unlink(UnlinkReq {
        parent: qdir_hl,
        name: "hl_trashed_link.bin".into(),
    })
    .await
    .unwrap();
    let hl_trash_op = s0.list_trash().await.unwrap().items[0].op_id;

    tokio::time::sleep(Duration::from_millis(5)).await;
    let _ = routed_create_and_write_bytes(&srv, qdir_hl, "evictable_single.bin", 4_000, 8501, 1)
        .await
        .unwrap();
    s0.unlink(UnlinkReq {
        parent: qdir_hl,
        name: "evictable_single.bin".into(),
    })
    .await
    .unwrap();
    let _ = routed_create_and_write_bytes(&srv, qdir_hl, "live_fill.bin", 4_000, 8502, 1)
        .await
        .unwrap();

    // Quota is now `12_000 / 12_000` (`4_000` live hardlink + `4_000` evictable trash + `4_000` live fill).
    // Writing another `4_000`-byte file MUST skip `hl_trashed_link.bin` and evict `evictable_single.bin`!
    let _ = routed_create_and_write_bytes(&srv, qdir_hl, "new_after_evict.bin", 4_000, 8503, 1)
        .await
        .unwrap();
    let remaining_trash = s0.list_trash().await.unwrap().items;
    assert_eq!(remaining_trash.len(), 1);
    assert_eq!(
        remaining_trash[0].op_id, hl_trash_op,
        "partially-trashed multi-hardlink item (total_trashed_links < nlink) MUST NOT be evicted"
    );

    // --- 5b) Concurrent write on `requester_shard` consuming `requester_floor` mid-eviction ---
    let qdir_conc = s0
        .mkdir(MkdirReq {
            parent: InodeId::ROOT,
            name: "b5_concurrent_floor_qdir".into(),
            mode: 0o755,
            uid: 0,
            gid: 0,
        })
        .await
        .unwrap()
        .attr
        .inode_id;
    s0.pre_shard_dir(PreShardDirReq {
        dir_ino: qdir_conc,
        shard_ids: vec![HomeShardId(1)],
    })
    .await
    .unwrap();
    s0.set_dir_quota(SetDirQuotaReq {
        dir_ino: qdir_conc,
        max_bytes: 10_000,
        max_inodes: 32,
    })
    .await
    .unwrap();
    let _ = s0.run_outbox_delivery_pass().await.unwrap();

    struct ConcurrentFloorConsumeProxy {
        fwd_tcp: Arc<zulufs_transport::TcpTransport>,
        real_ep: zulufs_transport::EndpointAddr,
        s1_ns: Arc<zulufs_meta::NamespaceService<MemoryEngine>>,
        qdir: InodeId,
        consume_on_first_purge: AtomicBool,
    }
    impl zulufs_transport::RpcHandler for ConcurrentFloorConsumeProxy {
        fn handle_rpc(
            &self,
            ctx: zulufs_transport::RpcContext,
            payload: bytes::Bytes,
        ) -> std::pin::Pin<
            Box<dyn std::future::Future<Output = zulufs_common::Result<bytes::Bytes>> + Send + '_>,
        > {
            Box::pin(async move {
                let res = self
                    .fwd_tcp
                    .call_rpc_frame(&self.real_ep, ctx.header, payload, Duration::from_secs(3))
                    .await?;
                if ctx.header.op_code == zulufs_common::RpcOpCode::NsPurgeTrash as u16
                    && self.consume_on_first_purge.swap(false, Ordering::SeqCst)
                {
                    // Simulate a concurrent writer on Shard 1 consuming `1_500` bytes of Shard 1's
                    // `2_000`-byte `requester_floor` right before `NsRecallQuotaGrant` runs!
                    let conc_attr = self
                        .s1_ns
                        .create(CreateReq {
                            parent: self.qdir,
                            name: "conc_floor_eater.bin".into(),
                            mode: 0o644,
                            uid: 0,
                            gid: 0,
                            session_id: 8510,
                            handle_id: 1,
                            callback_endpoint: None,
                            expected_size: None,
                            alloc_view_id: 1,
                        })
                        .await?
                        .attr;
                    let _ = self
                        .s1_ns
                        .commit_write_barrier(CommitWriteBarrierReq {
                            inode_id: conc_attr.inode_id,
                            session_id: 8510,
                            min_size: 1_500,
                            observed_truncate_seq: conc_attr.truncate_seq,
                        })
                        .await?;
                    self.s1_ns
                        .close_file(CloseFileReq {
                            inode_id: conc_attr.inode_id,
                            session_id: 8510,
                            handle_id: 1,
                            write: true,
                            final_size: None,
                            observed_truncate_seq: conc_attr.truncate_seq,
                        })
                        .await?;
                }
                Ok(res)
            })
        }
    }

    let proxy_tcp = zulufs_transport::TcpTransport::new();
    let proxy = Arc::new(ConcurrentFloorConsumeProxy {
        fwd_tcp: Arc::clone(&proxy_tcp),
        real_ep: srv_s1.endpoint().clone(),
        s1_ns: Arc::clone(s1),
        qdir: qdir_conc,
        consume_on_first_purge: AtomicBool::new(false),
    });
    let proxy_ep = proxy_tcp
        .bind_and_serve("127.0.0.1:0", Arc::clone(&proxy) as _, None)
        .await
        .unwrap();
    srv.placement()
        .register_shard(zulufs_common::PlacementRegisterShardReq {
            shard_id: HomeShardId(1),
            endpoints: vec![proxy_ep.as_str().to_owned()],
        })
        .await
        .unwrap();

    // Create & unlink two `4_000`-byte files on Shard 1 (`8_000` bytes in Shard 1 trash), then
    // allocate exactly the remaining `2_000` bytes into Shard 1's `avail_bytes` (`requester_floor = 2_000`)!
    for (idx, nm) in ["t1_remote.bin", "t2_remote.bin"].into_iter().enumerate() {
        let a = s1
            .create(CreateReq {
                parent: qdir_conc,
                name: nm.into(),
                mode: 0o644,
                uid: 0,
                gid: 0,
                session_id: 8520 + idx as u64,
                handle_id: 1,
                callback_endpoint: None,
                expected_size: None,
                alloc_view_id: 1,
            })
            .await
            .unwrap()
            .attr;
        s1.commit_write_barrier(CommitWriteBarrierReq {
            inode_id: a.inode_id,
            session_id: 8520 + idx as u64,
            min_size: 4_000,
            observed_truncate_seq: a.truncate_seq,
        })
        .await
        .unwrap();
        s1.close_file(CloseFileReq {
            inode_id: a.inode_id,
            session_id: 8520 + idx as u64,
            handle_id: 1,
            write: true,
            final_size: None,
            observed_truncate_seq: a.truncate_seq,
        })
        .await
        .unwrap();
        s1.unlink(UnlinkReq {
            parent: qdir_conc,
            name: nm.into(),
        })
        .await
        .unwrap();
        tokio::time::sleep(Duration::from_millis(5)).await;
    }

    // Drain any excess grant on Shard 1 down to `(2_000, 4)`, then verify root `used_bytes == 10_000`:
    let st_before = s1
        .get_quota_grant_status(GetQuotaGrantStatusReq {
            quota_root_ino: qdir_conc,
        })
        .await
        .unwrap();
    if st_before.avail_bytes < 2_000 {
        let topup = s0
            .acquire_quota_grant(AcquireQuotaGrantReq {
                grant_id: (1u64 << 48) | (1u64 << 47) | 850_100,
                requester_shard: HomeShardId(1),
                quota_root_ino: qdir_conc,
                min_bytes: 2_000 - st_before.avail_bytes,
                min_inodes: 2,
                confirmed_grant_ids: Vec::new(),
            })
            .await
            .unwrap();
        s1.raft()
            .client_write(MetaRaftRequest {
                proposed_ts_ms: 1_000,
                payload: zulufs_common::encode_compact(&NamespaceCmd::InstallQuotaGrant(topup))
                    .unwrap(),
            })
            .await
            .unwrap();
    }

    // Enable concurrent `1_500`-byte `requester_floor` consumption during first `PurgeTrash`, and
    // request `min_bytes = 4_000` (`> 2_500` recalled from `t1_remote.bin`): MUST evict BOTH
    // `t1_remote.bin` AND `t2_remote.bin` and succeed without `QuotaExceeded`!
    proxy.consume_on_first_purge.store(true, Ordering::SeqCst);
    let granted = s0
        .acquire_quota_grant(AcquireQuotaGrantReq {
            grant_id: (1u64 << 48) | (1u64 << 47) | 850_101,
            requester_shard: HomeShardId(1),
            quota_root_ino: qdir_conc,
            min_bytes: 4_000,
            min_inodes: 1,
            confirmed_grant_ids: Vec::new(),
        })
        .await
        .expect(
            "reclaim_quota_pressure_trash_locked must continue FIFO eviction past consumed floor",
        );
    assert!(granted.granted_bytes >= 4_000);
    assert!(
        s1.list_trash().await.unwrap().items.is_empty(),
        "both t1_remote and t2_remote must have been evicted to cover concurrent floor consumption"
    );

    // --- 5c) Non-Blocking 7: Bounded FIFO `b"KG/"` + `pending_confirm_grant_ids` + `pending_ack_recalls` ---
    let qdir_kg = s0
        .mkdir(MkdirReq {
            parent: InodeId::ROOT,
            name: "nb7_kg_fifo_qdir".into(),
            mode: 0o755,
            uid: 0,
            gid: 0,
        })
        .await
        .unwrap()
        .attr
        .inode_id;
    s0.pre_shard_dir(PreShardDirReq {
        dir_ino: qdir_kg,
        shard_ids: vec![HomeShardId(1)],
    })
    .await
    .unwrap();
    s0.set_dir_quota(SetDirQuotaReq {
        dir_ino: qdir_kg,
        max_bytes: 1_000_000,
        max_inodes: 10_000,
    })
    .await
    .unwrap();
    let _ = s0.run_outbox_delivery_pass().await.unwrap();

    // Seed an unacknowledged `RecallQuotaGrant` refunding `pinned_refund_gid` (`b"KG/" = [3u8]`):
    let pinned_refund_gid = (1u64 << 48) | (1u64 << 47) | 870_000;
    let pin_recall_id = 870_001u64;
    s1.raft()
        .client_write(MetaRaftRequest {
            proposed_ts_ms: 1_000,
            payload: zulufs_common::encode_compact(&NamespaceCmd::RecallQuotaGrant(
                RecallQuotaGrantReq {
                    recall_id: pin_recall_id,
                    quota_root_ino: qdir_kg,
                    expected_quota_epoch: 2,
                    keep_max_bytes: 0,
                    keep_max_inodes: 0,
                    has_quota: true,
                    max_bytes_unlimited: false,
                    max_inodes_unlimited: false,
                    unconfirmed_grants: vec![UnconfirmedGrantSpec {
                        grant_id: pinned_refund_gid,
                        granted_bytes: 64,
                        granted_inodes: 1,
                    }],
                    acked_recall_ids: Vec::new(),
                },
            ))
            .unwrap(),
        })
        .await
        .unwrap();

    // Install `320` confirmed grants on Shard 1 (confirming each previous grant ID!):
    let mut prev_confirmed: Vec<u64> = Vec::new();
    for seq in 1..=320u64 {
        let gid = (1u64 << 48) | (1u64 << 47) | (871_000 + seq);
        s1.raft()
            .client_write(MetaRaftRequest {
                proposed_ts_ms: 2_000 + seq,
                payload: zulufs_common::encode_compact(&NamespaceCmd::InstallQuotaGrantConfirmed {
                    resp: AcquireQuotaGrantResp {
                        grant_id: gid,
                        quota_root_ino: qdir_kg,
                        quota_epoch: 2,
                        has_quota: true,
                        max_bytes_unlimited: false,
                        max_inodes_unlimited: false,
                        granted_bytes: 16,
                        granted_inodes: 0,
                    },
                    confirmed_grant_ids: prev_confirmed,
                })
                .unwrap(),
            })
            .await
            .unwrap();
        prev_confirmed = vec![gid];
    }

    let raw_kq = srv_s1
        .kv()
        .get(s1.cfs().state_cf, &encode_ino_key3(b"KQ/", qdir_kg))
        .await
        .unwrap()
        .unwrap();
    let kq_rec: QuotaGrantRecord = zulufs_common::decode_compact(&raw_kq).unwrap();
    assert_eq!(
        kq_rec.pending_confirm_grant_ids.len(),
        1,
        "confirmed grant IDs must be cleared from pending_confirm_grant_ids"
    );
    assert!(
        kq_rec.tracked_grant_dedup_ids.len() <= 256,
        "tracked_grant_dedup_ids must be bounded <= 256, got {}",
        kq_rec.tracked_grant_dedup_ids.len()
    );
    assert_eq!(
        srv_s1
            .kv()
            .get(
                s1.cfs().state_cf,
                &encode_u64_key3(b"KG/", pinned_refund_gid)
            )
            .await
            .unwrap()
            .as_deref(),
        Some(&[3u8][..]),
        "b\"KG/\" referenced by unacknowledged pending_ack_recalls MUST NOT be prematurely evicted"
    );
    assert!(
        srv_s1
            .kv()
            .get(
                s1.cfs().state_cf,
                &encode_u64_key3(b"KG/", (1u64 << 48) | (1u64 << 47) | 871_001),
            )
            .await
            .unwrap()
            .is_none(),
        "oldest unreferenced b\"KG/\" keys beyond 256 cap must be pruned from state_cf"
    );

    // Retire `qdir_kg` via `rmdir` + outbox `DropEmptyPartition`: MUST delete 100% of `qdir_kg`'s `b"KG/"` keys!
    let before_kg_for_qdir = kq_rec.tracked_grant_dedup_ids.clone();
    s0.rmdir(RmdirReq {
        parent: InodeId::ROOT,
        name: "nb7_kg_fifo_qdir".into(),
    })
    .await
    .unwrap();
    let _ = s0.run_outbox_delivery_pass().await.unwrap();
    for gid in before_kg_for_qdir {
        assert!(
            srv_s1
                .kv()
                .get(s1.cfs().state_cf, &encode_u64_key3(b"KG/", gid))
                .await
                .unwrap()
                .is_none(),
            "retire_deleted_directory must delete all tracked b\"KG/\" keys (leaked {gid})"
        );
    }

    proxy_tcp.shutdown();
    srv_s1.shutdown().await;
    srv.shutdown().await;
}

/// Regression test covering cascading split back onto `dir_ino.home_shard()` superseded by a
/// narrower multi-page split before out-of-order `UpdateDirPartitionTable` and `AbortPartitionSplit`,
/// un-expired `restore_trash` retries + `ClearTrashRestoreIntent` CAS fencing, cross-shard `2`-of-`2`
/// multi-hardlink trash eviction alongside `1`-of-`2` live hardlinks, and unretired `b"W/"` `rmdir` fencing.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn home_shard_cascading_split_revert_unexpired_trash_restore_retry_and_cross_shard_hardlink_eviction()
 {
    use std::sync::atomic::AtomicBool;
    use zulufs_common::{
        DirectoryPartitionRange, FileType, FreezeSubrangeReq, InstallPartitionEntriesReq, RmdirReq,
    };
    use zulufs_meta::MetaRaftResponse;
    use zulufs_meta::namespace::types::{
        TrashRestoreIntentRecord, encode_ino_key, encode_u64_key3,
    };

    let srv = start_manual_sweep_meta(&[0, 2], 0, 3_600_000).await;
    let s0 = srv.namespace_shard(HomeShardId(0)).unwrap();
    let s2 = srv.namespace_shard(HomeShardId(2)).unwrap();

    let srv_s1 = MetaServer::start(
        MetaServerConfig {
            node_id: 1,
            bind_addr: "127.0.0.1:0".into(),
            shards: vec![HomeShardId(1)],
            host_placement: false,
            placement_endpoints: vec![srv.endpoint().clone()],
            namespace: NamespaceConfig {
                home_shard: HomeShardId(1),
                session_grace_ms: 60_000,
                split_threshold: 0,
                trash_retention_ms: 3_600_000,
            },
            background_sweep_interval: Duration::from_secs(3600),
            ..MetaServerConfig::default()
        },
        Arc::new(MemoryEngine::new()),
    )
    .await
    .unwrap();
    let mut mem_s1 = BTreeMap::new();
    mem_s1.insert(1, srv_s1.endpoint().clone());
    srv_s1.initialize_cluster(mem_s1).await.unwrap();
    while !srv_s1.namespace_shard(HomeShardId(1)).unwrap().is_leader() {
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let s1 = srv_s1.namespace_shard(HomeShardId(1)).unwrap();

    struct RestoreRetryProxy {
        fwd_tcp: Arc<zulufs_transport::TcpTransport>,
        real_ep: zulufs_transport::EndpointAddr,
        drop_restore_resp: AtomicBool,
        forwarded_restore_once: AtomicBool,
        fail_abort_trash_restore: AtomicBool,
    }
    impl zulufs_transport::RpcHandler for RestoreRetryProxy {
        fn handle_rpc(
            &self,
            ctx: zulufs_transport::RpcContext,
            payload: bytes::Bytes,
        ) -> std::pin::Pin<
            Box<dyn std::future::Future<Output = zulufs_common::Result<bytes::Bytes>> + Send + '_>,
        > {
            Box::pin(async move {
                if ctx.header.op_code == zulufs_common::RpcOpCode::NsCrossShardRenameCommit as u16 {
                    let req: CrossShardRenameCommitReq =
                        zulufs_common::decode_compact(strip_auth_envelope(&ctx.header, &payload))?;
                    match req.action {
                        CrossShardRenameAction::RestoreTrashDentry { .. }
                            if self.drop_restore_resp.load(Ordering::SeqCst) =>
                        {
                            if !self.forwarded_restore_once.swap(true, Ordering::SeqCst) {
                                let _ = self
                                    .fwd_tcp
                                    .call_rpc_frame(
                                        &self.real_ep,
                                        ctx.header,
                                        payload,
                                        Duration::from_secs(3),
                                    )
                                    .await?;
                            }
                            return Err(ZulufsError::TransportClosed(
                                "simulated socket drop after RestoreTrashDentry committed [1u8]"
                                    .into(),
                            ));
                        }
                        CrossShardRenameAction::AbortTrashRestore { .. }
                            if self.fail_abort_trash_restore.load(Ordering::SeqCst) =>
                        {
                            return Err(ZulufsError::TransportClosed(
                                "simulated unreachable target shard during AbortTrashRestore"
                                    .into(),
                            ));
                        }
                        _ => {}
                    }
                }
                self.fwd_tcp
                    .call_rpc_frame(&self.real_ep, ctx.header, payload, Duration::from_secs(3))
                    .await
            })
        }
    }

    let proxy_tcp = zulufs_transport::TcpTransport::new();
    let proxy = Arc::new(RestoreRetryProxy {
        fwd_tcp: Arc::clone(&proxy_tcp),
        real_ep: srv_s1.endpoint().clone(),
        drop_restore_resp: AtomicBool::new(false),
        forwarded_restore_once: AtomicBool::new(false),
        fail_abort_trash_restore: AtomicBool::new(false),
    });
    let proxy_ep = proxy_tcp
        .bind_and_serve("127.0.0.1:0", Arc::clone(&proxy) as _, None)
        .await
        .unwrap();
    srv.placement()
        .register_shard(zulufs_common::PlacementRegisterShardReq {
            shard_id: HomeShardId(1),
            endpoints: vec![proxy_ep.as_str().to_owned()],
        })
        .await
        .unwrap();

    // --- 1) Cascading split back onto `dir_ino.home_shard()` (`Shard 0`):
    //        Attempt 1 (`[0xC000..=0xFFFF, ep=4, final_batch=true]`) aborts, and Attempt 2
    //        (`[0xE000..=0xFFFF, ep=6, final_batch=false]` multi-page) arrives BEFORE
    //        `UpdateDirPartitionTable` and `AbortPartitionSplit` arrive out of order! ---
    let hdir = s0
        .mkdir(MkdirReq {
            parent: InodeId::ROOT,
            name: "home_cascade_revert_dir".into(),
            mode: 0o755,
            uid: 0,
            gid: 0,
        })
        .await
        .unwrap()
        .attr
        .inode_id;
    let s0_low_name = find_name_in_range("hc_low", 0x0000, 0x7FFF, 0);
    let s1_mid_name = find_name_in_range("hc_mid", 0xC000, 0xDFFF, 0);
    let s1_hi_p1 = find_name_in_range("hc_hi_p1", 0xE000, 0xFFFF, 0);
    let s1_hi_p2 = find_name_in_range("hc_hi_p2", 0xE000, 0xFFFF, 1);

    let low_attr = s0
        .create(CreateReq {
            parent: hdir,
            name: s0_low_name.clone(),
            mode: 0o644,
            uid: 0,
            gid: 0,
            session_id: 9100,
            handle_id: 1,
            callback_endpoint: None,
            expected_size: None,
            alloc_view_id: 1,
        })
        .await
        .unwrap()
        .attr;
    let mid_attr = s0
        .create(CreateReq {
            parent: hdir,
            name: s1_mid_name.clone(),
            mode: 0o644,
            uid: 0,
            gid: 0,
            session_id: 9101,
            handle_id: 1,
            callback_endpoint: None,
            expected_size: None,
            alloc_view_id: 1,
        })
        .await
        .unwrap()
        .attr;

    // Split `[0x8000..=0xFFFF]` -> `Shard 1`:
    s0.split_dir_subrange(SplitDirSubrangeReq {
        dir_ino: hdir,
        dest_shard: HomeShardId(1),
    })
    .await
    .unwrap();

    // Attempt 1 from Shard 1 -> Shard 0 installs `[0xC000..=0xFFFF, owner=Shard 0, ep=4]` (`final_batch=true`) and aborts:
    let att1_part = DirectoryPartitionRange::new(0xC000, 0xFFFF, HomeShardId(0), 4).unwrap();
    s0.install_partition_entries(InstallPartitionEntriesReq {
        dir_ino: hdir,
        parent_ino: InodeId::ROOT,
        partition: att1_part,
        quota_root_ino: None,
        entries: vec![DirEntry {
            inode_id: mid_attr.inode_id,
            file_type: FileType::Regular,
            name: bytes::Bytes::from(s1_mid_name.clone()),
        }],
        append_batch: false,
        final_batch: true,
    })
    .await
    .unwrap();

    // Attempt 2 from Shard 1 -> Shard 0 installs narrower `[0xE000..=0xFFFF, owner=Shard 0, ep=6]`
    // multi-page (`Page 1: final_batch=false`) BEFORE `AbortPartitionSplit(ep=4)` arrives!
    let att2_part = DirectoryPartitionRange::new(0xE000, 0xFFFF, HomeShardId(0), 6).unwrap();
    let dm_after_p1 = s0
        .install_partition_entries(InstallPartitionEntriesReq {
            dir_ino: hdir,
            parent_ino: InodeId::ROOT,
            partition: att2_part,
            quota_root_ino: None,
            entries: vec![DirEntry {
                inode_id: low_attr.inode_id,
                file_type: FileType::Regular,
                name: bytes::Bytes::from(s1_hi_p1.clone()),
            }],
            append_batch: false,
            final_batch: false,
        })
        .await
        .unwrap();
    // `[0xC000..=0xDFFF]` (and `[0xE000..=0xFFFF]` while staged) MUST immediately revert to `Shard 1`
    // in `Shard 0`'s `dm.partitions`, `installing_subrange` must only fence `(0xE000, 0xFFFF)`, and
    // `Shard 0`'s live `s0_low_name` MUST remain intact!
    assert_eq!(dm_after_p1.installing_subrange, Some((0xE000, 0xFFFF)));
    assert_eq!(
        dm_after_p1.shard_for_hash16(dir_name_hash16(s1_mid_name.as_bytes())),
        Some(HomeShardId(1)),
        "uncovered [0xC000..=0xDFFF] must immediately route back to Shard 1 instead of stalling on Shard 0"
    );
    assert!(
        s0.lookup_dentry(LookupReq {
            parent: hdir,
            name: s0_low_name.clone(),
        })
        .await
        .unwrap()
        .attr
        .is_some(),
        "Shard 0's committed [0x0000..=0x7FFF] dentry must never be touched"
    );
    assert!(
        s1.lookup_dentry(LookupReq {
            parent: hdir,
            name: s1_mid_name.clone(),
        })
        .await
        .unwrap()
        .attr
        .is_some()
    );

    // Deliver Page 2 (`append_batch=true, final_batch=true`), then deliver `UpdateDirPartitionTable(ep=6)`
    // OUT OF ORDER BEFORE `AbortPartitionSplit(0xC000..=0xFFFF, ep=4)`!
    s0.install_partition_entries(InstallPartitionEntriesReq {
        dir_ino: hdir,
        parent_ino: InodeId::ROOT,
        partition: att2_part,
        quota_root_ino: None,
        entries: vec![DirEntry {
            inode_id: mid_attr.inode_id,
            file_type: FileType::Regular,
            name: bytes::Bytes::from(s1_hi_p2.clone()),
        }],
        append_batch: true,
        final_batch: true,
    })
    .await
    .unwrap();
    let att2_left = DirectoryPartitionRange::new(0x8000, 0xDFFF, HomeShardId(1), 6).unwrap();
    s0.apply_outbox_op(ApplyOutboxOpReq {
        item: CrossShardOutboxItem {
            op_id: (1u64 << 48) | 910_001,
            target_shard: HomeShardId(0),
            op: CrossShardOutboxOp::UpdateDirPartitionTable {
                dir_ino: hdir,
                old_range_start: 0x8000,
                old_range_end: 0xFFFF,
                new_left: att2_left,
                new_right: att2_part,
            },
        },
        sender_acked_watermark: None,
    })
    .await
    .unwrap();
    s0.apply_outbox_op(ApplyOutboxOpReq {
        item: CrossShardOutboxItem {
            op_id: (1u64 << 48) | 910_002,
            target_shard: HomeShardId(0),
            op: CrossShardOutboxOp::AbortPartitionSplit {
                dir_ino: hdir,
                start_hash: 0xC000,
                end_hash: 0xFFFF,
                shipped_epoch: 4,
                restore_owner_shard: HomeShardId(1),
            },
        },
        sender_acked_watermark: None,
    })
    .await
    .unwrap();

    let hdm_final = s0
        .get_dir_meta(GetDirMetaReq { dir_ino: hdir })
        .await
        .unwrap()
        .dir_meta;
    assert_eq!(hdm_final.installing_subrange, None);
    assert_eq!(hdm_final.local_dentry_count, 3);
    assert_eq!(hdm_final.partitions.len(), 3);
    assert_eq!(hdm_final.partitions[1], att2_left);
    assert_eq!(hdm_final.partitions[2], att2_part);
    for nm in [&s0_low_name, &s1_hi_p1, &s1_hi_p2] {
        assert!(
            s0.lookup_dentry(LookupReq {
                parent: hdir,
                name: (*nm).clone(),
            })
            .await
            .unwrap()
            .attr
            .is_some()
        );
    }

    // --- 2) `restore_trash` un-expired retry after post-commit `TransportClosed`, `AbortTrashRestore`
    //        failure preserving `prev.intent_id`, and `ClearTrashRestoreIntent` CAS protection ---
    let rdir = s0
        .mkdir(MkdirReq {
            parent: InodeId::ROOT,
            name: "unexpired_restore_retry_dir".into(),
            mode: 0o755,
            uid: 0,
            gid: 0,
        })
        .await
        .unwrap()
        .attr
        .inode_id;
    let rfile = find_name_in_range("urr_file", 0x8000, 0xFFFF, 0);
    let rfile_attr = s0
        .create(CreateReq {
            parent: rdir,
            name: rfile.clone(),
            mode: 0o644,
            uid: 0,
            gid: 0,
            session_id: 9110,
            handle_id: 1,
            callback_endpoint: None,
            expected_size: None,
            alloc_view_id: 1,
        })
        .await
        .unwrap()
        .attr;
    s0.unlink(UnlinkReq {
        parent: rdir,
        name: rfile.clone(),
    })
    .await
    .unwrap();
    let rop_id = s0.list_trash().await.unwrap().items[0].op_id;
    s0.split_dir_subrange(SplitDirSubrangeReq {
        dir_ino: rdir,
        dest_shard: HomeShardId(1),
    })
    .await
    .unwrap();

    // Attempt 0 commits `[1u8]` on Shard 1, then drops response with `TransportClosed` (leaving
    // un-expired `b"HI/{rop_id}"` with `expires_at_ms = now + 5000ms`!):
    proxy.drop_restore_resp.store(true, Ordering::SeqCst);
    let err0 = s0
        .restore_trash(RestoreTrashReq { op_id: rop_id })
        .await
        .expect_err("simulated socket drop must fail Attempt 0");
    proxy.drop_restore_resp.store(false, Ordering::SeqCst);
    assert!(matches!(err0, ZulufsError::TransportClosed(_)));
    let hi_before: TrashRestoreIntentRecord = zulufs_common::decode_compact(
        &srv.kv()
            .get(s0.cfs().state_cf, &encode_u64_key3(b"HI/", rop_id))
            .await
            .unwrap()
            .expect("b\"HI/\" must remain persisted"),
    )
    .unwrap();
    assert!(hi_before.intent_id > 0);

    // Stale `ClearTrashRestoreIntent` with a mismatched `expected_intent_id` MUST NOT delete `b"HI/{rop_id}"`!
    s0.raft()
        .client_write(MetaRaftRequest {
            proposed_ts_ms: 10_000,
            payload: zulufs_common::encode_compact(&NamespaceCmd::ClearTrashRestoreIntent {
                op_id: rop_id,
                expected_intent_id: Some(hi_before.intent_id + 999),
            })
            .unwrap(),
        })
        .await
        .unwrap();
    assert!(
        srv.kv()
            .get(s0.cfs().state_cf, &encode_u64_key3(b"HI/", rop_id))
            .await
            .unwrap()
            .is_some(),
        "ClearTrashRestoreIntent with mismatched expected_intent_id must not clobber active intent"
    );

    // Even if `ts_ms >= expires_at_ms`, `RecordTrashRestoreIntent` with a DIFFERENT `intent_id` MUST
    // reject with `Busy` until `b"HI/{rop_id}"` is explicitly fenced & cleared!
    let mut overwrite_attempt = hi_before.clone();
    overwrite_attempt.intent_id = hi_before.intent_id + 555;
    let ow_res = s0
        .raft()
        .client_write(MetaRaftRequest {
            proposed_ts_ms: u64::MAX / 2,
            payload: zulufs_common::encode_compact(&NamespaceCmd::RecordTrashRestoreIntent(
                overwrite_attempt,
            ))
            .unwrap(),
        })
        .await
        .unwrap();
    assert!(
        matches!(ow_res.data, MetaRaftResponse::Err(_)),
        "RecordTrashRestoreIntent must never overwrite an unfenced different intent_id"
    );

    // Immediate foreground retry while Shard 1 is unreachable (`AbortTrashRestore` fails):
    // MUST fail cleanly AND preserve original `hi_before.intent_id` in `b"HI/{rop_id}"`!
    proxy.fail_abort_trash_restore.store(true, Ordering::SeqCst);
    let err_unreachable = s0
        .restore_trash(RestoreTrashReq { op_id: rop_id })
        .await
        .expect_err("retry while target shard unreachable must return error");
    assert!(matches!(err_unreachable, ZulufsError::TransportClosed(_)));
    proxy
        .fail_abort_trash_restore
        .store(false, Ordering::SeqCst);
    let hi_preserved: TrashRestoreIntentRecord = zulufs_common::decode_compact(
        &srv.kv()
            .get(s0.cfs().state_cf, &encode_u64_key3(b"HI/", rop_id))
            .await
            .unwrap()
            .expect("b\"HI/\" must still exist after failed AbortTrashRestore"),
    )
    .unwrap();
    assert_eq!(hi_preserved.intent_id, hi_before.intent_id);

    // Immediate foreground retry (STILL within the 5s un-expired window!) once Shard 1 recovers:
    // MUST probe `AbortTrashRestore(hi_before.intent_id)`, detect `[1u8]`, roll forward
    // `CompleteCrossShardTrashRestore`, and succeed immediately without false `AlreadyExists` or `Busy`!
    let restored_rec = s0
        .restore_trash(RestoreTrashReq { op_id: rop_id })
        .await
        .expect("immediate retry within 5s lease must reconcile [1u8] via AbortTrashRestore and succeed");
    assert_eq!(restored_rec.inode_id, rfile_attr.inode_id);
    assert!(s0.list_trash().await.unwrap().items.is_empty());
    assert!(
        srv.kv()
            .get(s0.cfs().state_cf, &encode_u64_key3(b"HI/", rop_id))
            .await
            .unwrap()
            .is_none()
    );

    // --- 3) Cross-shard `2`-of-`2` trashed multi-hardlink eviction alongside `1`-of-`2` partially
    //        trashed hardlink (`Untested Edge Case #3`) ---
    let qdir_xhl = s0
        .mkdir(MkdirReq {
            parent: InodeId::ROOT,
            name: "cross_shard_2of2_hardlink_qdir".into(),
            mode: 0o755,
            uid: 0,
            gid: 0,
        })
        .await
        .unwrap()
        .attr
        .inode_id;
    s0.split_dir_subrange(SplitDirSubrangeReq {
        dir_ino: qdir_xhl,
        dest_shard: HomeShardId(1),
    })
    .await
    .unwrap();
    s0.set_dir_quota(SetDirQuotaReq {
        dir_ino: qdir_xhl,
        max_bytes: 10_000,
        max_inodes: 32,
    })
    .await
    .unwrap();
    let _ = s0.run_outbox_delivery_pass().await.unwrap();

    // 1-of-2 partially trashed hardlink (`4_000` bytes, oldest trash item -> MUST be skipped!):
    let partial_keep = find_name_in_range("xhl_keep", 0x0000, 0x7FFF, 0);
    let partial_trash = find_name_in_range("xhl_partial_tr", 0x0000, 0x7FFF, 1);
    let partial_attr = s0
        .create(CreateReq {
            parent: qdir_xhl,
            name: partial_keep,
            mode: 0o644,
            uid: 0,
            gid: 0,
            session_id: 9120,
            handle_id: 1,
            callback_endpoint: None,
            expected_size: None,
            alloc_view_id: 1,
        })
        .await
        .unwrap()
        .attr;
    s0.commit_write_barrier(CommitWriteBarrierReq {
        inode_id: partial_attr.inode_id,
        session_id: 9120,
        min_size: 4_000,
        observed_truncate_seq: partial_attr.truncate_seq,
    })
    .await
    .unwrap();
    s0.close_file(CloseFileReq {
        inode_id: partial_attr.inode_id,
        session_id: 9120,
        handle_id: 1,
        write: true,
        final_size: None,
        observed_truncate_seq: partial_attr.truncate_seq,
    })
    .await
    .unwrap();
    s0.link(LinkReq {
        inode_id: partial_attr.inode_id,
        new_parent: qdir_xhl,
        new_name: partial_trash.clone(),
    })
    .await
    .unwrap();
    s0.unlink(UnlinkReq {
        parent: qdir_xhl,
        name: partial_trash,
    })
    .await
    .unwrap();
    let partial_trash_op = s0.list_trash().await.unwrap().items[0].op_id;
    tokio::time::sleep(Duration::from_millis(5)).await;

    // 2-of-2 fully trashed multi-hardlink (`6_000` bytes, born on Shard 1, Link 1 on Shard 0 & Link 2 on Shard 1!):
    let full_s1_name = find_name_in_range("xhl_full_s1", 0x8000, 0xFFFF, 0);
    let full_s0_name = find_name_in_range("xhl_full_s0", 0x0000, 0x7FFF, 2);
    let full_attr = s1
        .create(CreateReq {
            parent: qdir_xhl,
            name: full_s1_name.clone(),
            mode: 0o644,
            uid: 0,
            gid: 0,
            session_id: 9121,
            handle_id: 1,
            callback_endpoint: None,
            expected_size: None,
            alloc_view_id: 1,
        })
        .await
        .unwrap()
        .attr;
    s1.commit_write_barrier(CommitWriteBarrierReq {
        inode_id: full_attr.inode_id,
        session_id: 9121,
        min_size: 6_000,
        observed_truncate_seq: full_attr.truncate_seq,
    })
    .await
    .unwrap();
    s1.close_file(CloseFileReq {
        inode_id: full_attr.inode_id,
        session_id: 9121,
        handle_id: 1,
        write: true,
        final_size: None,
        observed_truncate_seq: full_attr.truncate_seq,
    })
    .await
    .unwrap();
    s0.link(LinkReq {
        inode_id: full_attr.inode_id,
        new_parent: qdir_xhl,
        new_name: full_s0_name.clone(),
    })
    .await
    .unwrap();
    s0.unlink(UnlinkReq {
        parent: qdir_xhl,
        name: full_s0_name,
    })
    .await
    .unwrap();
    tokio::time::sleep(Duration::from_millis(5)).await;
    s1.unlink(UnlinkReq {
        parent: qdir_xhl,
        name: full_s1_name,
    })
    .await
    .unwrap();

    // Writing a new `6_000`-byte file on Shard 0 (`4_000 + 6_000 = 10_000`) MUST evict BOTH cross-shard
    // trashed links of `full_attr` (`Shard 0` + `Shard 1`), recall `6_000` bytes from `Shard 1`, and
    // preserve `partial_trash_op`!
    let new_s0_name = find_name_in_range("xhl_new_s0", 0x0000, 0x7FFF, 3);
    let new_s0_attr = s0
        .create(CreateReq {
            parent: qdir_xhl,
            name: new_s0_name,
            mode: 0o644,
            uid: 0,
            gid: 0,
            session_id: 9122,
            handle_id: 1,
            callback_endpoint: None,
            expected_size: None,
            alloc_view_id: 1,
        })
        .await
        .unwrap()
        .attr;
    s0.commit_write_barrier(CommitWriteBarrierReq {
        inode_id: new_s0_attr.inode_id,
        session_id: 9122,
        min_size: 6_000,
        observed_truncate_seq: new_s0_attr.truncate_seq,
    })
    .await
    .expect("2-of-2 cross-shard trashed hardlinks must be evicted and recalled without EDQUOT");
    s0.close_file(CloseFileReq {
        inode_id: new_s0_attr.inode_id,
        session_id: 9122,
        handle_id: 1,
        write: true,
        final_size: None,
        observed_truncate_seq: new_s0_attr.truncate_seq,
    })
    .await
    .unwrap();
    assert!(s1.list_trash().await.unwrap().items.is_empty());
    let s0_rem_trash = s0.list_trash().await.unwrap().items;
    assert_eq!(s0_rem_trash.len(), 1);
    assert_eq!(s0_rem_trash[0].op_id, partial_trash_op);

    // --- 4) Unretired expired `SplitIntentRecord` (`b"W/"`) blocks `rmdir` (`Busy`) until
    //        `ExpireSplitFreeze` stages `AbortPartitionSplit` to clean uncommitted `dest_shard` ---
    let wdir = s0
        .mkdir(MkdirReq {
            parent: InodeId::ROOT,
            name: "unretired_split_intent_rmdir".into(),
            mode: 0o755,
            uid: 0,
            gid: 0,
        })
        .await
        .unwrap()
        .attr
        .inode_id;
    let fdm_w = s0
        .freeze_subrange(FreezeSubrangeReq {
            dir_ino: wdir,
            freeze_start: 0x8000,
            freeze_end: 0xFFFF,
            dest_shard: HomeShardId(2),
            lease_ms: 500,
        })
        .await
        .unwrap();
    let ep_w = fdm_w.max_partition_epoch() + 1;
    s2.install_partition_entries(InstallPartitionEntriesReq {
        dir_ino: wdir,
        parent_ino: InodeId::ROOT,
        partition: DirectoryPartitionRange::new(0x8000, 0xFFFF, HomeShardId(2), ep_w).unwrap(),
        quota_root_ino: None,
        entries: Vec::new(),
        append_batch: false,
        final_batch: true,
    })
    .await
    .unwrap();
    tokio::time::sleep(Duration::from_millis(550)).await;
    // Freeze timestamp expired, but `b"W/{wdir}"` has NOT been swept yet: `rmdir` MUST reject with `Busy`!
    let rmdir_unretired = s0
        .rmdir(RmdirReq {
            parent: InodeId::ROOT,
            name: "unretired_split_intent_rmdir".into(),
        })
        .await
        .expect_err("rmdir with unretired b\"W/\" split intent must return Busy");
    assert!(matches!(rmdir_unretired, ZulufsError::Busy(_)));
    assert!(
        srv.kv()
            .get(s0.cfs().state_cf, &encode_ino_key(b"W/", wdir))
            .await
            .unwrap()
            .is_some()
    );
    // Sweep `ExpireSplitFreeze` -> delivers `AbortPartitionSplit` removing `Shard 2`'s orphaned `DirMeta`,
    // after which `rmdir` succeeds cleanly!
    let _ = s0.sweep_expired_freezes_and_trash().await.unwrap();
    assert!(
        s2.get_dir_meta(GetDirMetaReq { dir_ino: wdir })
            .await
            .is_err(),
        "ExpireSplitFreeze + AbortPartitionSplit must clean uncommitted DirMeta on Shard 2"
    );
    s0.rmdir(RmdirReq {
        parent: InodeId::ROOT,
        name: "unretired_split_intent_rmdir".into(),
    })
    .await
    .unwrap();

    proxy_tcp.shutdown();
    srv_s1.shutdown().await;
    srv.shutdown().await;
}

/// R7 Blocking 2 regression:
/// Concurrent TTL/manual `purge_trash` racing with `reclaim_quota_pressure_trash_locked` across all
/// three timing windows (`Window B` before `NsListQuotaTrash`, `Window A` between `NsListQuotaTrash`
/// and `NsGetattr`, and `Window C` between `NsGetattr` and `NsPurgeTrash`) flushes pending
/// `DecrementNlink` outboxes, recalls remote `Quota Grant` credits (preserving `requester_floor`),
/// and NEVER returns a spurious `EDQUOT`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_purge_trash_races_across_list_getattr_and_purge_windows_never_false_edquot() {
    use std::sync::atomic::AtomicBool;
    use zulufs_common::AcquireQuotaGrantReq;

    let srv = start_manual_sweep_meta(&[0], 0, 3_600_000).await;
    let s0 = srv.namespace_shard(HomeShardId(0)).unwrap();

    let srv_s1 = MetaServer::start(
        MetaServerConfig {
            node_id: 1,
            bind_addr: "127.0.0.1:0".into(),
            shards: vec![HomeShardId(1)],
            host_placement: false,
            placement_endpoints: vec![srv.endpoint().clone()],
            namespace: NamespaceConfig {
                home_shard: HomeShardId(1),
                session_grace_ms: 60_000,
                split_threshold: 0,
                trash_retention_ms: 3_600_000,
            },
            background_sweep_interval: Duration::from_secs(3600),
            ..MetaServerConfig::default()
        },
        Arc::new(MemoryEngine::new()),
    )
    .await
    .unwrap();
    let mut mem_s1 = BTreeMap::new();
    mem_s1.insert(1, srv_s1.endpoint().clone());
    srv_s1.initialize_cluster(mem_s1).await.unwrap();
    while !srv_s1.namespace_shard(HomeShardId(1)).unwrap().is_leader() {
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let s1 = srv_s1.namespace_shard(HomeShardId(1)).unwrap();

    let srv_s2 = MetaServer::start(
        MetaServerConfig {
            node_id: 1,
            bind_addr: "127.0.0.1:0".into(),
            shards: vec![HomeShardId(2)],
            host_placement: false,
            placement_endpoints: vec![srv.endpoint().clone()],
            namespace: NamespaceConfig {
                home_shard: HomeShardId(2),
                session_grace_ms: 60_000,
                split_threshold: 0,
                trash_retention_ms: 3_600_000,
            },
            background_sweep_interval: Duration::from_secs(3600),
            ..MetaServerConfig::default()
        },
        Arc::new(MemoryEngine::new()),
    )
    .await
    .unwrap();
    let mut mem_s2 = BTreeMap::new();
    mem_s2.insert(1, srv_s2.endpoint().clone());
    srv_s2.initialize_cluster(mem_s2).await.unwrap();
    while !srv_s2.namespace_shard(HomeShardId(2)).unwrap().is_leader() {
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let s2 = srv_s2.namespace_shard(HomeShardId(2)).unwrap();

    struct QuotaWindowRaceProxy {
        fwd_tcp: Arc<zulufs_transport::TcpTransport>,
        real_ep: zulufs_transport::EndpointAddr,
        s2_ns: Arc<zulufs_meta::NamespaceService<MemoryEngine>>,
        purge_before_list: AtomicBool,
        purge_before_getattr: AtomicBool,
        purge_before_purge_rpc: AtomicBool,
        target_purge_op: AtomicU64,
    }
    impl zulufs_transport::RpcHandler for QuotaWindowRaceProxy {
        fn handle_rpc(
            &self,
            ctx: zulufs_transport::RpcContext,
            payload: bytes::Bytes,
        ) -> std::pin::Pin<
            Box<dyn std::future::Future<Output = zulufs_common::Result<bytes::Bytes>> + Send + '_>,
        > {
            Box::pin(async move {
                let op = ctx.header.op_code;
                if (op == zulufs_common::RpcOpCode::NsListQuotaTrash as u16
                    && self.purge_before_list.swap(false, Ordering::SeqCst))
                    || (op == zulufs_common::RpcOpCode::NsGetattr as u16
                        && self.purge_before_getattr.swap(false, Ordering::SeqCst))
                    || (op == zulufs_common::RpcOpCode::NsPurgeTrash as u16
                        && self.purge_before_purge_rpc.swap(false, Ordering::SeqCst))
                {
                    let op_id = self.target_purge_op.load(Ordering::SeqCst);
                    let preq = PurgeTrashReq {
                        op_id: (op_id > 0).then_some(op_id),
                    };
                    let _ = self.s2_ns.purge_trash(preq).await?;
                }
                self.fwd_tcp
                    .call_rpc_frame(&self.real_ep, ctx.header, payload, Duration::from_secs(3))
                    .await
            })
        }
    }

    let proxy_tcp = zulufs_transport::TcpTransport::new();
    let proxy_s1 = Arc::new(QuotaWindowRaceProxy {
        fwd_tcp: Arc::clone(&proxy_tcp),
        real_ep: srv_s1.endpoint().clone(),
        s2_ns: Arc::clone(s2),
        purge_before_list: AtomicBool::new(false),
        purge_before_getattr: AtomicBool::new(false),
        purge_before_purge_rpc: AtomicBool::new(false),
        target_purge_op: AtomicU64::new(0),
    });
    let proxy_s1_ep = proxy_tcp
        .bind_and_serve("127.0.0.1:0", Arc::clone(&proxy_s1) as _, None)
        .await
        .unwrap();
    let proxy_s2 = Arc::new(QuotaWindowRaceProxy {
        fwd_tcp: Arc::clone(&proxy_tcp),
        real_ep: srv_s2.endpoint().clone(),
        s2_ns: Arc::clone(s2),
        purge_before_list: AtomicBool::new(false),
        purge_before_getattr: AtomicBool::new(false),
        purge_before_purge_rpc: AtomicBool::new(false),
        target_purge_op: AtomicU64::new(0),
    });
    let proxy_s2_ep = proxy_tcp
        .bind_and_serve("127.0.0.1:0", Arc::clone(&proxy_s2) as _, None)
        .await
        .unwrap();

    for (sh, ep) in [
        (HomeShardId(1), proxy_s1_ep.as_str().to_owned()),
        (HomeShardId(2), proxy_s2_ep.as_str().to_owned()),
    ] {
        for p in [srv.placement(), srv_s1.placement(), srv_s2.placement()] {
            let _ = p
                .register_shard(zulufs_common::PlacementRegisterShardReq {
                    shard_id: sh,
                    endpoints: vec![ep.clone()],
                })
                .await;
        }
    }

    // Helper: creates an inode born on `Shard 1` (`inode_id.home_shard() == Shard 1`), hard-links
    // it into `Shard 2`'s `[0x8000..=0xFFFF]` partition, retires the initial `Shard 1` link, and
    // unlinks the `Shard 2` link so `Shard 2` owns the sole `TrashRecord` while `Shard 2`'s
    // `PurgeTrash` must deliver `DecrementNlink` via outbox to `Shard 1`'s `QuotaGrantRecord`!
    let make_s1_inode_trashed_on_s2 = |qdir: InodeId, tag: usize, bytes: u64, sess: u64| {
        let s1 = Arc::clone(s1);
        let s2 = Arc::clone(s2);
        async move {
            let nm_s1 = find_name_in_range("w_s1", 0x0000, 0x7FFF, tag);
            let nm_s2 = find_name_in_range("w_s2", 0x8000, 0xFFFF, tag);
            let attr = s1
                .create(CreateReq {
                    parent: qdir,
                    name: nm_s1.clone(),
                    mode: 0o644,
                    uid: 0,
                    gid: 0,
                    session_id: sess,
                    handle_id: 1,
                    callback_endpoint: None,
                    expected_size: None,
                    alloc_view_id: 1,
                })
                .await
                .unwrap()
                .attr;
            assert_eq!(attr.inode_id.home_shard(), HomeShardId(1));
            s1.commit_write_barrier(CommitWriteBarrierReq {
                inode_id: attr.inode_id,
                session_id: sess,
                min_size: bytes,
                observed_truncate_seq: attr.truncate_seq,
            })
            .await
            .unwrap();
            s1.close_file(CloseFileReq {
                inode_id: attr.inode_id,
                session_id: sess,
                handle_id: 1,
                write: true,
                final_size: None,
                observed_truncate_seq: attr.truncate_seq,
            })
            .await
            .unwrap();
            s1.link(LinkReq {
                inode_id: attr.inode_id,
                new_parent: qdir,
                new_name: nm_s2.clone(),
            })
            .await
            .unwrap();
            s1.unlink(UnlinkReq {
                parent: qdir,
                name: nm_s1,
            })
            .await
            .unwrap();
            let op_s1 = s1
                .list_trash()
                .await
                .unwrap()
                .items
                .into_iter()
                .find(|r| r.inode_id == attr.inode_id)
                .unwrap()
                .op_id;
            s1.purge_trash(PurgeTrashReq { op_id: Some(op_s1) })
                .await
                .unwrap();
            s2.unlink(UnlinkReq {
                parent: qdir,
                name: nm_s2,
            })
            .await
            .unwrap();
            let op_s2 = s2
                .list_trash()
                .await
                .unwrap()
                .items
                .into_iter()
                .find(|r| r.inode_id == attr.inode_id)
                .unwrap()
                .op_id;
            (attr.inode_id, op_s2)
        }
    };

    // --- 1) Window B: concurrent `purge_trash` BEFORE `NsListQuotaTrash` (`all_items.is_empty()`)
    //        with `preserve_requester` (`Shard 1` holding `requester_floor = 2_000`) ---
    let qdir_b = s0
        .mkdir(MkdirReq {
            parent: InodeId::ROOT,
            name: "r7_window_b_qdir".into(),
            mode: 0o755,
            uid: 0,
            gid: 0,
        })
        .await
        .unwrap()
        .attr
        .inode_id;
    s0.pre_shard_dir(PreShardDirReq {
        dir_ino: qdir_b,
        shard_ids: vec![HomeShardId(1), HomeShardId(2)],
    })
    .await
    .unwrap();
    s0.set_dir_quota(SetDirQuotaReq {
        dir_ino: qdir_b,
        max_bytes: 10_000,
        max_inodes: 64,
    })
    .await
    .unwrap();
    let _ = s0.run_outbox_delivery_pass().await.unwrap();

    let (_ino_b, op_b) = make_s1_inode_trashed_on_s2(qdir_b, 0, 6_000, 9401).await;
    // Live `2_000`-byte file on `Shard 1` + `2_000` bytes `requester_floor` (`used_bytes == 10_000`):
    let live_b_nm = find_name_in_range("live_b", 0x0000, 0x7FFF, 0);
    let live_b = s1
        .create(CreateReq {
            parent: qdir_b,
            name: live_b_nm,
            mode: 0o644,
            uid: 0,
            gid: 0,
            session_id: 9402,
            handle_id: 1,
            callback_endpoint: None,
            expected_size: None,
            alloc_view_id: 1,
        })
        .await
        .unwrap()
        .attr;
    s1.commit_write_barrier(CommitWriteBarrierReq {
        inode_id: live_b.inode_id,
        session_id: 9402,
        min_size: 2_000,
        observed_truncate_seq: live_b.truncate_seq,
    })
    .await
    .unwrap();
    s1.close_file(CloseFileReq {
        inode_id: live_b.inode_id,
        session_id: 9402,
        handle_id: 1,
        write: true,
        final_size: None,
        observed_truncate_seq: live_b.truncate_seq,
    })
    .await
    .unwrap();

    let st_b = s1
        .get_quota_grant_status(GetQuotaGrantStatusReq {
            quota_root_ino: qdir_b,
        })
        .await
        .unwrap();
    if st_b.avail_bytes < 2_000 {
        let topup = s0
            .acquire_quota_grant(AcquireQuotaGrantReq {
                grant_id: (1u64 << 47) | 940_100,
                requester_shard: HomeShardId(1),
                quota_root_ino: qdir_b,
                min_bytes: 2_000 - st_b.avail_bytes,
                min_inodes: 2,
                confirmed_grant_ids: Vec::new(),
            })
            .await
            .unwrap();
        s1.raft()
            .client_write(MetaRaftRequest {
                proposed_ts_ms: 1_000,
                payload: zulufs_common::encode_compact(&NamespaceCmd::InstallQuotaGrant(topup))
                    .unwrap(),
            })
            .await
            .unwrap();
    }
    assert_eq!(
        s1.get_quota_grant_status(GetQuotaGrantStatusReq {
            quota_root_ino: qdir_b
        })
        .await
        .unwrap()
        .avail_bytes,
        2_000
    );

    // Arm Window B: purge `op_b` right BEFORE `NsListQuotaTrash` reaches `Shard 2` (`all_items` empty!),
    // while `Shard 1` writes `8_000` bytes (`2_000` floor + `6_000` recalled from `Shard 1` surplus)!
    proxy_s2.target_purge_op.store(op_b, Ordering::SeqCst);
    proxy_s2.purge_before_list.store(true, Ordering::SeqCst);
    let write_b_nm = find_name_in_range("write_b", 0x0000, 0x7FFF, 0);
    let write_b = s1
        .create(CreateReq {
            parent: qdir_b,
            name: write_b_nm,
            mode: 0o644,
            uid: 0,
            gid: 0,
            session_id: 9403,
            handle_id: 1,
            callback_endpoint: None,
            expected_size: None,
            alloc_view_id: 1,
        })
        .await
        .unwrap()
        .attr;
    s1.commit_write_barrier(CommitWriteBarrierReq {
        inode_id: write_b.inode_id,
        session_id: 9403,
        min_size: 8_000,
        observed_truncate_seq: write_b.truncate_seq,
    })
    .await
    .expect("Window B concurrent purge before NsListQuotaTrash must recall surplus without EDQUOT");
    s1.close_file(CloseFileReq {
        inode_id: write_b.inode_id,
        session_id: 9403,
        handle_id: 1,
        write: true,
        final_size: None,
        observed_truncate_seq: write_b.truncate_seq,
    })
    .await
    .unwrap();

    // --- 2) Window A: concurrent `purge_trash` right BEFORE `NsGetattr` (both full deficit
    //        satisfaction AND partial deficit reduction + remaining trash eviction) ---
    let qdir_a = s0
        .mkdir(MkdirReq {
            parent: InodeId::ROOT,
            name: "r7_window_a_qdir".into(),
            mode: 0o755,
            uid: 0,
            gid: 0,
        })
        .await
        .unwrap()
        .attr
        .inode_id;
    s0.split_dir_subrange(SplitDirSubrangeReq {
        dir_ino: qdir_a,
        dest_shard: HomeShardId(1),
    })
    .await
    .unwrap();
    s1.split_dir_subrange(SplitDirSubrangeReq {
        dir_ino: qdir_a,
        dest_shard: HomeShardId(2),
    })
    .await
    .unwrap();
    s0.set_dir_quota(SetDirQuotaReq {
        dir_ino: qdir_a,
        max_bytes: 10_000,
        max_inodes: 64,
    })
    .await
    .unwrap();
    let _ = s0.run_outbox_delivery_pass().await.unwrap();

    // Helper for `[0x8000..=0xBFFF]` (`Shard 1`) -> `[0xC000..=0xFFFF]` (`Shard 2`):
    let make_s1_trashed_on_s2_quarter = |qdir: InodeId, tag: usize, bytes: u64, sess: u64| {
        let s1 = Arc::clone(s1);
        let s2 = Arc::clone(s2);
        async move {
            let nm_s1 = find_name_in_range("qa_s1", 0x8000, 0xBFFF, tag);
            let nm_s2 = find_name_in_range("qa_s2", 0xC000, 0xFFFF, tag);
            let attr = s1
                .create(CreateReq {
                    parent: qdir,
                    name: nm_s1.clone(),
                    mode: 0o644,
                    uid: 0,
                    gid: 0,
                    session_id: sess,
                    handle_id: 1,
                    callback_endpoint: None,
                    expected_size: None,
                    alloc_view_id: 1,
                })
                .await
                .unwrap()
                .attr;
            s1.commit_write_barrier(CommitWriteBarrierReq {
                inode_id: attr.inode_id,
                session_id: sess,
                min_size: bytes,
                observed_truncate_seq: attr.truncate_seq,
            })
            .await
            .unwrap();
            s1.close_file(CloseFileReq {
                inode_id: attr.inode_id,
                session_id: sess,
                handle_id: 1,
                write: true,
                final_size: None,
                observed_truncate_seq: attr.truncate_seq,
            })
            .await
            .unwrap();
            s1.link(LinkReq {
                inode_id: attr.inode_id,
                new_parent: qdir,
                new_name: nm_s2.clone(),
            })
            .await
            .unwrap();
            s1.unlink(UnlinkReq {
                parent: qdir,
                name: nm_s1,
            })
            .await
            .unwrap();
            let op_s1 = s1
                .list_trash()
                .await
                .unwrap()
                .items
                .into_iter()
                .find(|r| r.inode_id == attr.inode_id)
                .unwrap()
                .op_id;
            s1.purge_trash(PurgeTrashReq { op_id: Some(op_s1) })
                .await
                .unwrap();
            s2.unlink(UnlinkReq {
                parent: qdir,
                name: nm_s2,
            })
            .await
            .unwrap();
            let op_s2 = s2
                .list_trash()
                .await
                .unwrap()
                .items
                .into_iter()
                .find(|r| r.inode_id == attr.inode_id)
                .unwrap()
                .op_id;
            (attr.inode_id, op_s2)
        }
    };

    // Older `4_000`-byte trash item (`Shard 1` inode trashed on `Shard 2`) + newer `3_000`-byte
    // trash item on `Shard 0` + `3_000`-byte live file on `Shard 0` (`4_000 + 3_000 + 3_000 = 10_000`):
    let (_ino_a1, op_a1) = make_s1_trashed_on_s2_quarter(qdir_a, 0, 4_000, 9410).await;
    tokio::time::sleep(Duration::from_millis(5)).await;
    let s0_trash_nm = find_name_in_range("qa_s0_tr", 0x0000, 0x7FFF, 0);
    let a_s0_tr = s0
        .create(CreateReq {
            parent: qdir_a,
            name: s0_trash_nm.clone(),
            mode: 0o644,
            uid: 0,
            gid: 0,
            session_id: 9411,
            handle_id: 1,
            callback_endpoint: None,
            expected_size: None,
            alloc_view_id: 1,
        })
        .await
        .unwrap()
        .attr;
    s0.commit_write_barrier(CommitWriteBarrierReq {
        inode_id: a_s0_tr.inode_id,
        session_id: 9411,
        min_size: 3_000,
        observed_truncate_seq: a_s0_tr.truncate_seq,
    })
    .await
    .unwrap();
    s0.close_file(CloseFileReq {
        inode_id: a_s0_tr.inode_id,
        session_id: 9411,
        handle_id: 1,
        write: true,
        final_size: None,
        observed_truncate_seq: a_s0_tr.truncate_seq,
    })
    .await
    .unwrap();
    s0.unlink(UnlinkReq {
        parent: qdir_a,
        name: s0_trash_nm,
    })
    .await
    .unwrap();

    let s0_live_nm = find_name_in_range("qa_s0_live", 0x0000, 0x7FFF, 0);
    let a_s0_live = s0
        .create(CreateReq {
            parent: qdir_a,
            name: s0_live_nm,
            mode: 0o644,
            uid: 0,
            gid: 0,
            session_id: 9412,
            handle_id: 1,
            callback_endpoint: None,
            expected_size: None,
            alloc_view_id: 1,
        })
        .await
        .unwrap()
        .attr;
    s0.commit_write_barrier(CommitWriteBarrierReq {
        inode_id: a_s0_live.inode_id,
        session_id: 9412,
        min_size: 3_000,
        observed_truncate_seq: a_s0_live.truncate_seq,
    })
    .await
    .unwrap();
    s0.close_file(CloseFileReq {
        inode_id: a_s0_live.inode_id,
        session_id: 9412,
        handle_id: 1,
        write: true,
        final_size: None,
        observed_truncate_seq: a_s0_live.truncate_seq,
    })
    .await
    .unwrap();

    // Arm Window A: purge `op_a1` (`4_000` bytes) right BEFORE `NsGetattr` on `Shard 1`, while
    // writing a `7_000`-byte file on `Shard 0` (`def_bytes = 7_000 > max_free_b = 3_000`!
    // Fallback recall reclaims `4_000` bytes from `Shard 1`, shrinking `def_bytes` to `3_000 <= max_free_b`,
    // and `evict_plan` then evicts `Shard 0`'s `3_000`-byte trash item without `EDQUOT`!).
    proxy_s1.target_purge_op.store(op_a1, Ordering::SeqCst);
    proxy_s1.purge_before_getattr.store(true, Ordering::SeqCst);
    let s0_big_nm = find_name_in_range("qa_s0_big", 0x0000, 0x7FFF, 0);
    let a_s0_big = s0
        .create(CreateReq {
            parent: qdir_a,
            name: s0_big_nm,
            mode: 0o644,
            uid: 0,
            gid: 0,
            session_id: 9413,
            handle_id: 1,
            callback_endpoint: None,
            expected_size: None,
            alloc_view_id: 1,
        })
        .await
        .unwrap()
        .attr;
    s0.commit_write_barrier(CommitWriteBarrierReq {
        inode_id: a_s0_big.inode_id,
        session_id: 9413,
        min_size: 7_000,
        observed_truncate_seq: a_s0_big.truncate_seq,
    })
    .await
    .expect("Window A concurrent purge before NsGetattr must fallback-recall and evict remainder without EDQUOT");
    s0.close_file(CloseFileReq {
        inode_id: a_s0_big.inode_id,
        session_id: 9413,
        handle_id: 1,
        write: true,
        final_size: None,
        observed_truncate_seq: a_s0_big.truncate_seq,
    })
    .await
    .unwrap();
    assert!(s0.list_trash().await.unwrap().items.is_empty());

    // Window A2: full deficit satisfaction (`def_bytes` drops to `0` on fallback recall!)
    // MUST return `Ok(true)` WITHOUT evicting a newer unexpired `2_000`-byte trash item on `Shard 0`!
    let qdir_a_full = s0
        .mkdir(MkdirReq {
            parent: InodeId::ROOT,
            name: "r7_window_a_full_qdir".into(),
            mode: 0o755,
            uid: 0,
            gid: 0,
        })
        .await
        .unwrap()
        .attr
        .inode_id;
    s0.split_dir_subrange(SplitDirSubrangeReq {
        dir_ino: qdir_a_full,
        dest_shard: HomeShardId(1),
    })
    .await
    .unwrap();
    s1.split_dir_subrange(SplitDirSubrangeReq {
        dir_ino: qdir_a_full,
        dest_shard: HomeShardId(2),
    })
    .await
    .unwrap();
    s0.set_dir_quota(SetDirQuotaReq {
        dir_ino: qdir_a_full,
        max_bytes: 10_000,
        max_inodes: 64,
    })
    .await
    .unwrap();
    let _ = s0.run_outbox_delivery_pass().await.unwrap();

    let (_ino_af, op_af) = make_s1_trashed_on_s2_quarter(qdir_a_full, 1, 6_000, 9414).await;
    tokio::time::sleep(Duration::from_millis(5)).await;
    let keep_tr_nm = find_name_in_range("qa_keep_tr", 0x0000, 0x7FFF, 0);
    let keep_tr = s0
        .create(CreateReq {
            parent: qdir_a_full,
            name: keep_tr_nm.clone(),
            mode: 0o644,
            uid: 0,
            gid: 0,
            session_id: 9415,
            handle_id: 1,
            callback_endpoint: None,
            expected_size: None,
            alloc_view_id: 1,
        })
        .await
        .unwrap()
        .attr;
    s0.commit_write_barrier(CommitWriteBarrierReq {
        inode_id: keep_tr.inode_id,
        session_id: 9415,
        min_size: 2_000,
        observed_truncate_seq: keep_tr.truncate_seq,
    })
    .await
    .unwrap();
    s0.close_file(CloseFileReq {
        inode_id: keep_tr.inode_id,
        session_id: 9415,
        handle_id: 1,
        write: true,
        final_size: None,
        observed_truncate_seq: keep_tr.truncate_seq,
    })
    .await
    .unwrap();
    s0.unlink(UnlinkReq {
        parent: qdir_a_full,
        name: keep_tr_nm,
    })
    .await
    .unwrap();
    let keep_live_nm = find_name_in_range("qa_keep_live", 0x0000, 0x7FFF, 0);
    let keep_live = s0
        .create(CreateReq {
            parent: qdir_a_full,
            name: keep_live_nm,
            mode: 0o644,
            uid: 0,
            gid: 0,
            session_id: 9416,
            handle_id: 1,
            callback_endpoint: None,
            expected_size: None,
            alloc_view_id: 1,
        })
        .await
        .unwrap()
        .attr;
    s0.commit_write_barrier(CommitWriteBarrierReq {
        inode_id: keep_live.inode_id,
        session_id: 9416,
        min_size: 2_000,
        observed_truncate_seq: keep_live.truncate_seq,
    })
    .await
    .unwrap();
    s0.close_file(CloseFileReq {
        inode_id: keep_live.inode_id,
        session_id: 9416,
        handle_id: 1,
        write: true,
        final_size: None,
        observed_truncate_seq: keep_live.truncate_seq,
    })
    .await
    .unwrap();

    proxy_s1.target_purge_op.store(op_af, Ordering::SeqCst);
    proxy_s1.purge_before_getattr.store(true, Ordering::SeqCst);
    let af_write_nm = find_name_in_range("qa_full_write", 0x0000, 0x7FFF, 0);
    let af_write = s0
        .create(CreateReq {
            parent: qdir_a_full,
            name: af_write_nm,
            mode: 0o644,
            uid: 0,
            gid: 0,
            session_id: 9417,
            handle_id: 1,
            callback_endpoint: None,
            expected_size: None,
            alloc_view_id: 1,
        })
        .await
        .unwrap()
        .attr;
    s0.commit_write_barrier(CommitWriteBarrierReq {
        inode_id: af_write.inode_id,
        session_id: 9417,
        min_size: 5_000,
        observed_truncate_seq: af_write.truncate_seq,
    })
    .await
    .expect("Window A full recall satisfaction must succeed without EDQUOT");
    s0.close_file(CloseFileReq {
        inode_id: af_write.inode_id,
        session_id: 9417,
        handle_id: 1,
        write: true,
        final_size: None,
        observed_truncate_seq: af_write.truncate_seq,
    })
    .await
    .unwrap();
    assert_eq!(
        s0.list_trash().await.unwrap().items.len(),
        1,
        "newer unexpired trash item must NOT be evicted when Window A fallback recall satisfies deficit"
    );

    // --- 3) Window C: concurrent `purge_trash` right BEFORE `NsPurgeTrash(Some(op_id))` ---
    let qdir_c = s0
        .mkdir(MkdirReq {
            parent: InodeId::ROOT,
            name: "r7_window_c_qdir".into(),
            mode: 0o755,
            uid: 0,
            gid: 0,
        })
        .await
        .unwrap()
        .attr
        .inode_id;
    s0.pre_shard_dir(PreShardDirReq {
        dir_ino: qdir_c,
        shard_ids: vec![HomeShardId(1), HomeShardId(2)],
    })
    .await
    .unwrap();
    s0.set_dir_quota(SetDirQuotaReq {
        dir_ino: qdir_c,
        max_bytes: 10_000,
        max_inodes: 64,
    })
    .await
    .unwrap();
    let _ = s0.run_outbox_delivery_pass().await.unwrap();

    let (_ino_c, op_c) = make_s1_inode_trashed_on_s2(qdir_c, 1, 6_000, 9420).await;
    let live_c_nm = find_name_in_range("live_c", 0x0000, 0x7FFF, 0);
    let live_c = s1
        .create(CreateReq {
            parent: qdir_c,
            name: live_c_nm,
            mode: 0o644,
            uid: 0,
            gid: 0,
            session_id: 9421,
            handle_id: 1,
            callback_endpoint: None,
            expected_size: None,
            alloc_view_id: 1,
        })
        .await
        .unwrap()
        .attr;
    s1.commit_write_barrier(CommitWriteBarrierReq {
        inode_id: live_c.inode_id,
        session_id: 9421,
        min_size: 4_000,
        observed_truncate_seq: live_c.truncate_seq,
    })
    .await
    .unwrap();
    s1.close_file(CloseFileReq {
        inode_id: live_c.inode_id,
        session_id: 9421,
        handle_id: 1,
        write: true,
        final_size: None,
        observed_truncate_seq: live_c.truncate_seq,
    })
    .await
    .unwrap();

    // Arm Window C: right BEFORE `NsPurgeTrash(Some(op_c))` executes on `Shard 2`, concurrently
    // run `s2.purge_trash(Some(op_c))` so `NsPurgeTrash` sees `purged == 0`, flushes `DecrementNlink`
    // to `Shard 1`, and `reclaim_quota_pressure_trash_locked` recalls `Shard 1` despite `!purged_ok`!
    proxy_s2.target_purge_op.store(op_c, Ordering::SeqCst);
    proxy_s2
        .purge_before_purge_rpc
        .store(true, Ordering::SeqCst);
    let write_c_nm = find_name_in_range("write_c", 0x0000, 0x7FFF, 0);
    let write_c = s1
        .create(CreateReq {
            parent: qdir_c,
            name: write_c_nm,
            mode: 0o644,
            uid: 0,
            gid: 0,
            session_id: 9422,
            handle_id: 1,
            callback_endpoint: None,
            expected_size: None,
            alloc_view_id: 1,
        })
        .await
        .unwrap()
        .attr;
    s1.commit_write_barrier(CommitWriteBarrierReq {
        inode_id: write_c.inode_id,
        session_id: 9422,
        min_size: 6_000,
        observed_truncate_seq: write_c.truncate_seq,
    })
    .await
    .expect(
        "Window C concurrent purge before NsPurgeTrash must flush outbox and recall without EDQUOT",
    );
    s1.close_file(CloseFileReq {
        inode_id: write_c.inode_id,
        session_id: 9422,
        handle_id: 1,
        write: true,
        final_size: None,
        observed_truncate_seq: write_c.truncate_seq,
    })
    .await
    .unwrap();

    proxy_tcp.shutdown();
    srv_s2.shutdown().await;
    srv_s1.shutdown().await;
    srv.shutdown().await;
}

/// R7 Important 3/4/5 + Nit 6 + Blocking 1 late-abort regression:
/// 1. Secondary directory move (`A -> B -> C`) before expired `RenameIntent(A -> B)` sweep cleans
///    stale `A/sub` via `RemoveSrc` while preserving `DirMeta.parent_ino == C`.
/// 2. `run_outbox_delivery_pass` enforces strict per-`target_shard` FIFO ordering when an earlier
///    item fails transiently without head-of-line blocking healthy peer shards.
/// 3. Foreground `NamespaceService::link` authoritative failures (`AlreadyExists`) durably persist
///    `b"NL/{intent_id}" = [2u8]` fences across `recorded_dst_shards` before rolling back `nlink`.
/// 4. Multi-page `InstallPartitionEntries(append_batch = true)` on `dir_ino.home_shard()` preserves
///    the union of active `dm.installing_subrange`, and delayed `AbortPartitionSplit` on `home_shard`
///    after `UpdateDirPartitionTable` advanced epoch never pollutes `b"DA/{dir_ino}"`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn chained_dir_rename_sweep_outbox_per_target_fifo_link_abort_fence_and_home_append_union() {
    use parking_lot::Mutex;
    use std::sync::atomic::AtomicBool;
    use zulufs_common::{DirectoryPartitionRange, FileType, InstallPartitionEntriesReq};
    use zulufs_kv::KvWriteBatch;
    use zulufs_meta::namespace::types::{
        PREFIX_LINK_INTENT, PREFIX_RENAME_INTENT, RenameIntentRecord, encode_ino_key3,
        encode_u64_key,
    };

    let srv = start_manual_sweep_meta(&[0, 2], 0, 0).await;
    let s0 = srv.namespace_shard(HomeShardId(0)).unwrap();
    let _s2 = srv.namespace_shard(HomeShardId(2)).unwrap();

    let srv_s1 = MetaServer::start(
        MetaServerConfig {
            node_id: 1,
            bind_addr: "127.0.0.1:0".into(),
            shards: vec![HomeShardId(1)],
            host_placement: false,
            placement_endpoints: vec![srv.endpoint().clone()],
            namespace: NamespaceConfig {
                home_shard: HomeShardId(1),
                session_grace_ms: 60_000,
                split_threshold: 0,
                trash_retention_ms: 0,
            },
            background_sweep_interval: Duration::from_secs(3600),
            ..MetaServerConfig::default()
        },
        Arc::new(MemoryEngine::new()),
    )
    .await
    .unwrap();
    let mut mem_s1 = BTreeMap::new();
    mem_s1.insert(1, srv_s1.endpoint().clone());
    srv_s1.initialize_cluster(mem_s1).await.unwrap();
    while !srv_s1.namespace_shard(HomeShardId(1)).unwrap().is_leader() {
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let s1 = srv_s1.namespace_shard(HomeShardId(1)).unwrap();

    struct OutboxFifoProxy {
        fwd_tcp: Arc<zulufs_transport::TcpTransport>,
        real_ep: zulufs_transport::EndpointAddr,
        fail_for_op_id: AtomicU64,
        stale_epoch_next_insert_link: AtomicBool,
        s1_ns: Arc<zulufs_meta::NamespaceService<MemoryEngine>>,
        split_on_stale_dir: AtomicU64,
        attempted_outbox_ops: Mutex<Vec<u64>>,
        delivered_outbox_ops: Mutex<Vec<u64>>,
    }
    impl zulufs_transport::RpcHandler for OutboxFifoProxy {
        fn handle_rpc(
            &self,
            ctx: zulufs_transport::RpcContext,
            payload: bytes::Bytes,
        ) -> std::pin::Pin<
            Box<dyn std::future::Future<Output = zulufs_common::Result<bytes::Bytes>> + Send + '_>,
        > {
            Box::pin(async move {
                if ctx.header.op_code == zulufs_common::RpcOpCode::NsApplyOutboxOp as u16 {
                    let req: ApplyOutboxOpReq =
                        zulufs_common::decode_compact(strip_auth_envelope(&ctx.header, &payload))?;
                    self.attempted_outbox_ops.lock().push(req.item.op_id);
                    let blocked = self.fail_for_op_id.load(Ordering::SeqCst);
                    if blocked != 0 && req.item.op_id == blocked {
                        return Err(ZulufsError::TransportClosed(
                            "simulated transient NsApplyOutboxOp drop".into(),
                        ));
                    }
                    let res = self
                        .fwd_tcp
                        .call_rpc_frame(&self.real_ep, ctx.header, payload, Duration::from_secs(3))
                        .await?;
                    self.delivered_outbox_ops.lock().push(req.item.op_id);
                    return Ok(res);
                }
                if ctx.header.op_code == zulufs_common::RpcOpCode::NsCrossShardRenameCommit as u16
                    && self.stale_epoch_next_insert_link.load(Ordering::SeqCst)
                {
                    let req: CrossShardRenameCommitReq =
                        zulufs_common::decode_compact(strip_auth_envelope(&ctx.header, &payload))?;
                    if matches!(req.action, CrossShardRenameAction::InsertLink { .. })
                        && self
                            .stale_epoch_next_insert_link
                            .swap(false, Ordering::SeqCst)
                    {
                        let target_dir =
                            InodeId::from_raw(self.split_on_stale_dir.load(Ordering::SeqCst));
                        self.s1_ns
                            .split_dir_subrange(SplitDirSubrangeReq {
                                dir_ino: target_dir,
                                dest_shard: HomeShardId(2),
                            })
                            .await?;
                    }
                }
                self.fwd_tcp
                    .call_rpc_frame(&self.real_ep, ctx.header, payload, Duration::from_secs(3))
                    .await
            })
        }
    }

    let proxy_tcp = zulufs_transport::TcpTransport::new();
    let fifo_proxy = Arc::new(OutboxFifoProxy {
        fwd_tcp: Arc::clone(&proxy_tcp),
        real_ep: srv_s1.endpoint().clone(),
        fail_for_op_id: AtomicU64::new(0),
        stale_epoch_next_insert_link: AtomicBool::new(false),
        s1_ns: Arc::clone(s1),
        split_on_stale_dir: AtomicU64::new(0),
        attempted_outbox_ops: Mutex::new(Vec::new()),
        delivered_outbox_ops: Mutex::new(Vec::new()),
    });
    let fifo_ep = proxy_tcp
        .bind_and_serve("127.0.0.1:0", Arc::clone(&fifo_proxy) as _, None)
        .await
        .unwrap();
    for p in [srv.placement(), srv_s1.placement()] {
        let _ = p
            .register_shard(zulufs_common::PlacementRegisterShardReq {
                shard_id: HomeShardId(1),
                endpoints: vec![fifo_ep.as_str().to_owned()],
            })
            .await;
    }

    // --- 1) Important 3: `A -> B -> C` secondary directory move before expired `RenameIntent` sweep ---
    let dir_a = s0
        .mkdir(MkdirReq {
            parent: InodeId::ROOT,
            name: "rn_chain_a".into(),
            mode: 0o755,
            uid: 0,
            gid: 0,
        })
        .await
        .unwrap()
        .attr
        .inode_id;
    let dir_b = s0
        .mkdir(MkdirReq {
            parent: InodeId::ROOT,
            name: "rn_chain_b".into(),
            mode: 0o755,
            uid: 0,
            gid: 0,
        })
        .await
        .unwrap()
        .attr
        .inode_id;
    s0.pre_shard_dir(PreShardDirReq {
        dir_ino: dir_b,
        shard_ids: vec![HomeShardId(1)],
    })
    .await
    .unwrap();
    let dir_c = s0
        .mkdir(MkdirReq {
            parent: InodeId::ROOT,
            name: "rn_chain_c".into(),
            mode: 0o755,
            uid: 0,
            gid: 0,
        })
        .await
        .unwrap()
        .attr
        .inode_id;

    let moving_dir = s0
        .mkdir(MkdirReq {
            parent: dir_a,
            name: "sub_ab".into(),
            mode: 0o755,
            uid: 0,
            gid: 0,
        })
        .await
        .unwrap()
        .attr
        .inode_id;
    let moving_home_ns = srv
        .namespace_shard(moving_dir.home_shard())
        .unwrap_or_else(|| srv_s1.namespace_shard(moving_dir.home_shard()).unwrap());

    // Simulate crashed Rename 1 (`A/sub_ab -> B/sub_bc`): `RecordRenameIntent` + `InstallDst` on
    // `Shard 1` committed, leaving stale `A/sub_ab` unremoved and `b"M/{intent_ab}"` expired!
    let intent_ab_id: u64 = (1u64 << 47) | 950_001;
    s0.raft()
        .client_write(MetaRaftRequest {
            proposed_ts_ms: 1,
            payload: zulufs_common::encode_compact(&NamespaceCmd::RecordRenameIntent(
                RenameIntentRecord {
                    intent_id: intent_ab_id,
                    src_parent: dir_a,
                    src_name: "sub_ab".into(),
                    src_partition_shard: HomeShardId(0),
                    dst_parent: dir_b,
                    dst_name: "sub_bc".into(),
                    dst_partition_shard: HomeShardId(1),
                    moved_inode: moving_dir,
                    moved_file_type: FileType::Directory,
                    expires_at_ms: 1,
                    observed_parent: Some(dir_a),
                    observed_parent_gen: Some(0),
                    locked_dirs: Vec::new(),
                },
            ))
            .unwrap(),
        })
        .await
        .unwrap();
    s1.cross_shard_rename_commit(CrossShardRenameCommitReq {
        action: CrossShardRenameAction::InstallDst {
            intent_id: intent_ab_id,
            dst_parent: dir_b,
            dst_name: "sub_bc".into(),
            entry: DirEntry {
                inode_id: moving_dir,
                file_type: FileType::Directory,
                name: bytes::Bytes::from_static(b"sub_bc"),
            },
            overwritten_dir_freeze: None,
            dir_lock_expires_at_ms: None,
        },
    })
    .await
    .unwrap();

    // Foreground Rename 2 moves `B/sub_bc -> C/sub_final` (`parent_ino` updated to `dir_c`)!
    s1.rename(RenameReq {
        src_parent: dir_b,
        src_name: "sub_bc".into(),
        dst_parent: dir_c,
        dst_name: "sub_final".into(),
    })
    .await
    .unwrap();
    assert_eq!(
        moving_home_ns
            .get_dir_meta(GetDirMetaReq {
                dir_ino: moving_dir
            })
            .await
            .unwrap()
            .dir_meta
            .parent_ino,
        dir_c
    );

    // Sweeping expired `intent_ab_id` MUST remove stale `A/sub_ab` via `RemoveSrc`, clear `b"M/"`,
    // and NEVER clobber `moving_dir`'s `DirMeta.parent_ino` from `dir_c` back to `dir_b`!
    let _ = s0.sweep_expired_freezes_and_trash().await.unwrap();
    assert!(
        srv.kv()
            .scan_prefix(s0.cfs().state_cf, PREFIX_RENAME_INTENT)
            .await
            .unwrap()
            .is_empty()
    );
    assert!(
        s0.lookup(LookupReq {
            parent: dir_a,
            name: "sub_ab".into()
        })
        .await
        .is_err(),
        "stale A/sub_ab dentry must still be removed on post-commit secondary move"
    );
    assert_eq!(
        s0.lookup(LookupReq {
            parent: dir_c,
            name: "sub_final".into()
        })
        .await
        .unwrap()
        .attr
        .inode_id,
        moving_dir
    );
    assert_eq!(
        moving_home_ns
            .get_dir_meta(GetDirMetaReq {
                dir_ino: moving_dir
            })
            .await
            .unwrap()
            .dir_meta
            .parent_ino,
        dir_c,
        "expired RenameIntent(A -> B) sweep must preserve secondary move parent_ino == C"
    );

    // --- 2) Important 4: `run_outbox_delivery_pass` per-`target_shard` FIFO ordering ---
    let fifo_file_s1 = s1
        .create(CreateReq {
            parent: dir_b,
            name: "fifo_target_s1.bin".into(),
            mode: 0o644,
            uid: 0,
            gid: 0,
            session_id: 9501,
            handle_id: 1,
            callback_endpoint: None,
            expected_size: None,
            alloc_view_id: 1,
        })
        .await
        .unwrap()
        .attr;
    s1.close_file(CloseFileReq {
        inode_id: fifo_file_s1.inode_id,
        session_id: 9501,
        handle_id: 1,
        write: true,
        final_size: None,
        observed_truncate_seq: fifo_file_s1.truncate_seq,
    })
    .await
    .unwrap();

    let dir_s2_fifo = s0
        .mkdir(MkdirReq {
            parent: InodeId::ROOT,
            name: "fifo_target_s2_dir".into(),
            mode: 0o755,
            uid: 0,
            gid: 0,
        })
        .await
        .unwrap()
        .attr
        .inode_id;
    s0.pre_shard_dir(PreShardDirReq {
        dir_ino: dir_s2_fifo,
        shard_ids: vec![HomeShardId(2)],
    })
    .await
    .unwrap();

    let op_s1_first: u64 = 950_101;
    let op_s1_second: u64 = 950_102;
    let op_s2_indep: u64 = 950_103;
    // Stage `[op_s1_first (IncrementNlink), op_s1_second (DecrementNlink), op_s2_indep]` into `Shard 0` outbox:
    // If `op_s1_second` were illegally delivered ahead of `op_s1_first`, `fifo_file_s1`'s `nlink` would
    // drop `1 -> 0` (retiring the live inode to graveyard!) before `IncrementNlink` arrived!
    {
        let mut batch = srv.kv().write_batch();
        for item in [
            CrossShardOutboxItem {
                op_id: op_s1_first,
                target_shard: HomeShardId(1),
                op: CrossShardOutboxOp::IncrementNlink {
                    inode_id: fifo_file_s1.inode_id,
                },
            },
            CrossShardOutboxItem {
                op_id: op_s1_second,
                target_shard: HomeShardId(1),
                op: CrossShardOutboxOp::DecrementNlink {
                    inode_id: fifo_file_s1.inode_id,
                    quota_root_ino: None,
                },
            },
            CrossShardOutboxItem {
                op_id: op_s2_indep,
                target_shard: HomeShardId(2),
                op: CrossShardOutboxOp::SetPartitionQuotaRoot {
                    dir_ino: dir_s2_fifo,
                    quota_root_ino: None,
                },
            },
        ] {
            batch.put(
                s0.cfs().state_cf,
                &encode_u64_key(b"U/", item.op_id),
                &zulufs_common::encode_compact(&item).unwrap(),
            );
        }
        srv.kv().commit_batch(batch, false).await.unwrap();
    }

    fifo_proxy.attempted_outbox_ops.lock().clear();
    fifo_proxy.delivered_outbox_ops.lock().clear();
    fifo_proxy
        .fail_for_op_id
        .store(op_s1_first, Ordering::SeqCst);

    let pass1_delivered = s0.run_outbox_delivery_pass().await.unwrap();
    assert_eq!(
        pass1_delivered, 1,
        "independent Shard 2 outbox op must deliver while Shard 1 is quarantined on first failure"
    );
    assert!(
        fifo_proxy
            .attempted_outbox_ops
            .lock()
            .iter()
            .all(|&id| id == op_s1_first),
        "run_outbox_delivery_pass must NEVER attempt op_s1_second after op_s1_first fails"
    );
    assert!(fifo_proxy.delivered_outbox_ops.lock().is_empty());
    assert_eq!(
        s1.getattr(GetattrReq {
            inode_id: fifo_file_s1.inode_id
        })
        .await
        .unwrap()
        .attr
        .nlink,
        1,
        "fifo_file_s1 must remain live with nlink == 1 (DecrementNlink never delivered ahead of IncrementNlink)"
    );

    // Pass 2 succeeds and delivers `[op_s1_first, op_s1_second]` in strict FIFO order!
    fifo_proxy.fail_for_op_id.store(0, Ordering::SeqCst);
    let pass2_delivered = s0.run_outbox_delivery_pass().await.unwrap();
    assert_eq!(pass2_delivered, 2);
    assert_eq!(
        *fifo_proxy.delivered_outbox_ops.lock(),
        vec![op_s1_first, op_s1_second]
    );
    assert_eq!(
        s1.getattr(GetattrReq {
            inode_id: fifo_file_s1.inode_id
        })
        .await
        .unwrap()
        .attr
        .nlink,
        1
    );

    // --- 3) Important 5: Foreground `link` authoritative failure writes `b"NL/{intent_id}" = [2u8]` ---
    let existing_conflict = s1
        .create(CreateReq {
            parent: dir_b,
            name: "link_conflict.bin".into(),
            mode: 0o644,
            uid: 0,
            gid: 0,
            session_id: 9502,
            handle_id: 1,
            callback_endpoint: None,
            expected_size: None,
            alloc_view_id: 1,
        })
        .await
        .unwrap()
        .attr;
    s1.close_file(CloseFileReq {
        inode_id: existing_conflict.inode_id,
        session_id: 9502,
        handle_id: 1,
        write: true,
        final_size: None,
        observed_truncate_seq: existing_conflict.truncate_seq,
    })
    .await
    .unwrap();

    let nl_before = srv_s1
        .kv()
        .scan_prefix(s1.cfs().state_cf, b"NL/")
        .await
        .unwrap();
    let link_err = s0
        .link(LinkReq {
            inode_id: fifo_file_s1.inode_id,
            new_parent: dir_b,
            new_name: "link_conflict.bin".into(),
        })
        .await
        .expect_err("link onto existing dentry must return AlreadyExists");
    assert!(matches!(link_err, ZulufsError::AlreadyExists(_)));
    assert_eq!(
        s1.getattr(GetattrReq {
            inode_id: fifo_file_s1.inode_id
        })
        .await
        .unwrap()
        .attr
        .nlink,
        1
    );
    assert!(
        srv.kv()
            .scan_prefix(s0.cfs().state_cf, PREFIX_LINK_INTENT)
            .await
            .unwrap()
            .is_empty()
    );
    let nl_after = srv_s1
        .kv()
        .scan_prefix(s1.cfs().state_cf, b"NL/")
        .await
        .unwrap();
    let new_fence = nl_after
        .into_iter()
        .find(|(k, _)| !nl_before.iter().any(|(bk, _)| bk == k))
        .expect("authoritative link failure must persist b\"NL/{intent_id}\" fence on destination shard");
    assert_eq!(new_fence.1.as_ref(), &[2u8]);
    let fenced_intent_id = u64::from_be_bytes(new_fence.0[3..11].try_into().unwrap());

    // Even after unlinking `link_conflict.bin`, a delayed `InsertLink` replay for `fenced_intent_id`
    // MUST be rejected by `b"NL/{intent_id}" == [2u8]` with `StaleHandle`!
    s1.unlink(UnlinkReq {
        parent: dir_b,
        name: "link_conflict.bin".into(),
    })
    .await
    .unwrap();
    let delayed_ins_err = s1
        .cross_shard_rename_commit(CrossShardRenameCommitReq {
            action: CrossShardRenameAction::InsertLink {
                intent_id: fenced_intent_id,
                dst_parent: dir_b,
                dst_name: "link_conflict.bin".into(),
                entry: DirEntry {
                    inode_id: fifo_file_s1.inode_id,
                    file_type: FileType::Regular,
                    name: bytes::Bytes::from_static(b"link_conflict.bin"),
                },
            },
        })
        .await
        .expect_err("delayed InsertLink after authoritative link rollback must hit [2u8] fence");
    assert!(matches!(delayed_ins_err, ZulufsError::StaleHandle(_)));

    // Also verify multi-shard `recorded_dst_shards` (`[Shard 1, Shard 2]`): when `InsertLink`
    // hits `StaleDirPartitionEpoch` on `Shard 1` (after `link_split_dir` splits `[0x8000..=0xFFFF]`
    // to `Shard 2`) and then hits `AlreadyExists` on `Shard 2`, BOTH `Shard 1` AND `Shard 2`
    // receive `b"NL/{intent_id}" == [2u8]`!
    let link_split_dir = s0
        .mkdir(MkdirReq {
            parent: InodeId::ROOT,
            name: "link_multishard_abort_dir".into(),
            mode: 0o755,
            uid: 0,
            gid: 0,
        })
        .await
        .unwrap()
        .attr
        .inode_id;
    s0.pre_shard_dir(PreShardDirReq {
        dir_ino: link_split_dir,
        shard_ids: vec![HomeShardId(1)],
    })
    .await
    .unwrap();
    let split_dup_nm = find_name_in_range("split_dup", 0x8000, 0xFFFF, 0);
    let split_dup = s1
        .create(CreateReq {
            parent: link_split_dir,
            name: split_dup_nm.clone(),
            mode: 0o644,
            uid: 0,
            gid: 0,
            session_id: 9503,
            handle_id: 1,
            callback_endpoint: None,
            expected_size: None,
            alloc_view_id: 1,
        })
        .await
        .unwrap()
        .attr;
    s1.close_file(CloseFileReq {
        inode_id: split_dup.inode_id,
        session_id: 9503,
        handle_id: 1,
        write: true,
        final_size: None,
        observed_truncate_seq: split_dup.truncate_seq,
    })
    .await
    .unwrap();
    let nl_s1_pre = srv_s1
        .kv()
        .scan_prefix(s1.cfs().state_cf, b"NL/")
        .await
        .unwrap();
    let nl_s2_pre = srv
        .kv()
        .scan_prefix(_s2.cfs().state_cf, b"NL/")
        .await
        .unwrap();
    fifo_proxy
        .split_on_stale_dir
        .store(link_split_dir.as_raw(), Ordering::SeqCst);
    fifo_proxy
        .stale_epoch_next_insert_link
        .store(true, Ordering::SeqCst);
    let ms_link_err = s0
        .link(LinkReq {
            inode_id: fifo_file_s1.inode_id,
            new_parent: link_split_dir,
            new_name: split_dup_nm,
        })
        .await
        .expect_err("post-split link onto existing dentry on Shard 2 must return AlreadyExists");
    assert!(matches!(ms_link_err, ZulufsError::AlreadyExists(_)));
    let nl_s1_new = srv_s1
        .kv()
        .scan_prefix(s1.cfs().state_cf, b"NL/")
        .await
        .unwrap()
        .into_iter()
        .find(|(k, _)| !nl_s1_pre.iter().any(|(bk, _)| bk == k))
        .expect("Shard 1 in recorded_dst_shards must also be fenced with b\"NL/\" = [2u8]");
    let nl_s2_new = srv
        .kv()
        .scan_prefix(_s2.cfs().state_cf, b"NL/")
        .await
        .unwrap()
        .into_iter()
        .find(|(k, _)| !nl_s2_pre.iter().any(|(bk, _)| bk == k))
        .expect("Shard 2 in recorded_dst_shards must also be fenced with b\"NL/\" = [2u8]");
    assert_eq!(nl_s1_new.0, nl_s2_new.0);
    assert_eq!(nl_s1_new.1.as_ref(), &[2u8]);
    assert_eq!(nl_s2_new.1.as_ref(), &[2u8]);

    // --- 4) Nit 6 (`append_batch == true && is_dir_home` union) + Blocking 1 late abort guard ---
    let union_dir = s0
        .mkdir(MkdirReq {
            parent: InodeId::ROOT,
            name: "home_append_union_dir".into(),
            mode: 0o755,
            uid: 0,
            gid: 0,
        })
        .await
        .unwrap()
        .attr
        .inode_id;
    assert_eq!(union_dir.home_shard(), HomeShardId(0));
    // Pre-install `[0x8000..=0xFFFF]` on `Shard 0` (`is_dir_home`) at `epoch = 4` (sole owner `Shard 0`,
    // so `neighbor == None`!) leaving `installing_subrange == Some((0x8000, 0xFFFF))`.
    s0.install_partition_entries(InstallPartitionEntriesReq {
        dir_ino: union_dir,
        parent_ino: InodeId::ROOT,
        partition: DirectoryPartitionRange::new(0x8000, 0xFFFF, HomeShardId(0), 4).unwrap(),
        quota_root_ino: None,
        entries: Vec::new(),
        append_batch: false,
        final_batch: true,
    })
    .await
    .unwrap();
    // Multi-page retry for narrower `[0xC000..=0xFFFF]` at `epoch = 6`:
    // Page 1 (`append_batch = false, final_batch = false`) computes `fence_bounds = (0x8000, 0xFFFF)`;
    // Page 2 (`append_batch = true, final_batch = true`) MUST preserve `(0x8000, 0xFFFF)` union!
    let dm_p1 = s0
        .install_partition_entries(InstallPartitionEntriesReq {
            dir_ino: union_dir,
            parent_ino: InodeId::ROOT,
            partition: DirectoryPartitionRange::new(0xC000, 0xFFFF, HomeShardId(0), 6).unwrap(),
            quota_root_ino: None,
            entries: Vec::new(),
            append_batch: false,
            final_batch: false,
        })
        .await
        .unwrap();
    assert_eq!(dm_p1.installing_subrange, Some((0x8000, 0xFFFF)));
    let dm_p2 = s0
        .install_partition_entries(InstallPartitionEntriesReq {
            dir_ino: union_dir,
            parent_ino: InodeId::ROOT,
            partition: DirectoryPartitionRange::new(0xC000, 0xFFFF, HomeShardId(0), 6).unwrap(),
            quota_root_ino: None,
            entries: Vec::new(),
            append_batch: true,
            final_batch: true,
        })
        .await
        .unwrap();
    assert_eq!(
        dm_p2.installing_subrange,
        Some((0x8000, 0xFFFF)),
        "append_batch on dir_ino.home_shard() must preserve wider active installing_subrange union"
    );

    // Blocking 1 late-abort guard: on a split directory where `Shard 1 -> Shard 2` already
    // committed `UpdateDirPartitionTable` on `Shard 0` (`epoch >= 3`), a late out-of-order
    // `AbortPartitionSplit(shipped_epoch = 2)` arriving on `Shard 0` MUST NOT write `b"DA/"`!
    let late_dir = s0
        .mkdir(MkdirReq {
            parent: InodeId::ROOT,
            name: "late_abort_home_guard".into(),
            mode: 0o755,
            uid: 0,
            gid: 0,
        })
        .await
        .unwrap()
        .attr
        .inode_id;
    s0.split_dir_subrange(SplitDirSubrangeReq {
        dir_ino: late_dir,
        dest_shard: HomeShardId(1),
    })
    .await
    .unwrap();
    s1.split_dir_subrange(SplitDirSubrangeReq {
        dir_ino: late_dir,
        dest_shard: HomeShardId(2),
    })
    .await
    .unwrap();
    let dm_before_late = s0
        .get_dir_meta(GetDirMetaReq { dir_ino: late_dir })
        .await
        .unwrap()
        .dir_meta;
    s0.apply_outbox_op(ApplyOutboxOpReq {
        item: CrossShardOutboxItem {
            op_id: (1u64 << 48) | 950_999,
            target_shard: HomeShardId(0),
            op: CrossShardOutboxOp::AbortPartitionSplit {
                dir_ino: late_dir,
                start_hash: 0xC000,
                end_hash: 0xFFFF,
                shipped_epoch: 2,
                restore_owner_shard: HomeShardId(1),
            },
        },
        sender_acked_watermark: None,
    })
    .await
    .unwrap();
    assert!(
        srv.kv()
            .get(s0.cfs().state_cf, &encode_ino_key3(b"DA/", late_dir))
            .await
            .unwrap()
            .is_none(),
        "late AbortPartitionSplit below committed remote partition_epoch on home_shard must not pollute b\"DA/\""
    );
    assert_eq!(
        s0.get_dir_meta(GetDirMetaReq { dir_ino: late_dir })
            .await
            .unwrap()
            .dir_meta,
        dm_before_late
    );

    // Blocking 1 `dm == None` `else if intent_expired` branch in `apply_expire_split_freeze`:
    // When non-home `Shard 1` holds an expired `b"W/{orphan_intent_dir}"` (`dest_shard = Shard 2`)
    // without a local `DirMeta`, `ExpireSplitFreeze` on `Shard 1` STILL notifies BOTH `Shard 2`
    // AND `dir.home_shard()` (`Shard 0`) to advance `Shard 1`'s partition epoch!
    let orphan_intent_dir = s0
        .mkdir(MkdirReq {
            parent: InodeId::ROOT,
            name: "orphan_intent_epoch_sync".into(),
            mode: 0o755,
            uid: 0,
            gid: 0,
        })
        .await
        .unwrap()
        .attr
        .inode_id;
    s0.split_dir_subrange(SplitDirSubrangeReq {
        dir_ino: orphan_intent_dir,
        dest_shard: HomeShardId(1),
    })
    .await
    .unwrap();
    {
        use zulufs_meta::namespace::types::{SplitIntentRecord, encode_ino_key};
        let mut b = srv_s1.kv().write_batch();
        b.delete(s1.cfs().state_cf, &encode_ino_key(b"D/", orphan_intent_dir));
        let rec = SplitIntentRecord {
            dir_ino: orphan_intent_dir,
            freeze_start: 0xC000,
            freeze_end: 0xFFFF,
            dest_shard: HomeShardId(2),
            expires_at_ms: 1,
            shipped_epoch: 9,
        };
        b.put(
            s1.cfs().state_cf,
            &encode_ino_key(b"W/", orphan_intent_dir),
            &zulufs_common::encode_compact(&rec).unwrap(),
        );
        srv_s1.kv().commit_batch(b, false).await.unwrap();
    }
    let _ = s1.sweep_expired_freezes_and_trash().await.unwrap();
    let dm_orphan_home = s0
        .get_dir_meta(GetDirMetaReq {
            dir_ino: orphan_intent_dir,
        })
        .await
        .unwrap()
        .dir_meta;
    assert_eq!(
        dm_orphan_home
            .partitions
            .iter()
            .find(|p| p.owner_shard == HomeShardId(1))
            .unwrap()
            .partition_epoch,
        9,
        "dm == None intent_expired branch on non-home shard must still advance home_shard partition_epoch"
    );
    assert!(
        srv.kv()
            .get(
                _s2.cfs().state_cf,
                &encode_ino_key3(b"DA/", orphan_intent_dir)
            )
            .await
            .unwrap()
            .is_some(),
        "dm == None intent_expired branch must also fence dest_shard b\"DA/\""
    );

    proxy_tcp.shutdown();
    srv_s1.shutdown().await;
    srv.shutdown().await;
}

/// Regression coverage for:
/// 1. `dir_ino.home_shard()` displaced-owner tracking (`b"DP/"`) when a full remote partition
///    `[0x8000..=0xFFFF]` (`Shard 1`) is pre-installed onto `Shard 0` next to an adjacent `[0x4000..=0x7FFF]`
///    owned by `Shard 2`, and then superseded by a narrower retry `[0xC000..=0xFFFF]` (reverting
///    `[0x8000..=0xBFFF]` back to `Shard 1`, NEVER neighbor `Shard 2`).
/// 2. Crashed cross-shard directory rename `A/d -> B/d1` followed by intra-directory `B/d1 -> B/d2`
///    (both `d` born on `Shard 1` and `d` born on `Shard 0`) + expired `RenameIntent` sweep +
///    cycle detection + `UpdateDirParent` `expected_old_parent` CAS.
/// 3. Renaming and overwriting remote-home files inside local-partition directories without false
///    `EntryNotFound` and with immediate `DirQuota` reclamation.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn displaced_home_partition_revert_intradir_rename_parent_cas_and_remote_home_local_rename() {
    use zulufs_common::{DirectoryPartitionRange, FileType, InstallPartitionEntriesReq};
    use zulufs_meta::namespace::types::{
        PREFIX_RENAME_INTENT, RenameIntentRecord, encode_ino_key3,
    };

    let srv = start_manual_sweep_meta(&[0, 1, 2], 0, 0).await;
    let s0 = srv.namespace_shard(HomeShardId(0)).unwrap();
    let s1 = srv.namespace_shard(HomeShardId(1)).unwrap();
    let _s2 = srv.namespace_shard(HomeShardId(2)).unwrap();

    // --- 1) Displaced home partition (`b"DP/"`) revert preserves exact remote owner (`Shard 1`, NOT `Shard 2`) ---
    let dp_dir = s0
        .mkdir(MkdirReq {
            parent: InodeId::ROOT,
            name: "displaced_home_owner_dir".into(),
            mode: 0o755,
            uid: 0,
            gid: 0,
        })
        .await
        .unwrap()
        .attr
        .inode_id;
    // `[0x8000..=0xFFFF]` -> `Shard 1`, `[0x4000..=0x7FFF]` -> `Shard 2`:
    s0.split_dir_subrange(SplitDirSubrangeReq {
        dir_ino: dp_dir,
        dest_shard: HomeShardId(1),
    })
    .await
    .unwrap();
    s0.split_dir_subrange(SplitDirSubrangeReq {
        dir_ino: dp_dir,
        dest_shard: HomeShardId(2),
    })
    .await
    .unwrap();

    // Pre-install full `[0x8000..=0xFFFF]` (`owner = Shard 0, ep = 6, final_batch = true`) onto `Shard 0`,
    // then supersede with narrower `[0xC000..=0xFFFF]` (`ep = 8, final_batch = true`):
    s0.install_partition_entries(InstallPartitionEntriesReq {
        dir_ino: dp_dir,
        parent_ino: InodeId::ROOT,
        partition: DirectoryPartitionRange::new(0x8000, 0xFFFF, HomeShardId(0), 6).unwrap(),
        quota_root_ino: None,
        entries: Vec::new(),
        append_batch: false,
        final_batch: true,
    })
    .await
    .unwrap();
    assert!(
        srv.kv()
            .get(s0.cfs().state_cf, &encode_ino_key3(b"DP/", dp_dir))
            .await
            .unwrap()
            .is_some()
    );
    let dm_reverted = s0
        .install_partition_entries(InstallPartitionEntriesReq {
            dir_ino: dp_dir,
            parent_ino: InodeId::ROOT,
            partition: DirectoryPartitionRange::new(0xC000, 0xFFFF, HomeShardId(0), 8).unwrap(),
            quota_root_ino: None,
            entries: Vec::new(),
            append_batch: false,
            final_batch: true,
        })
        .await
        .unwrap();
    let mid_part = dm_reverted
        .partitions
        .iter()
        .find(|p| p.start_hash == 0x8000 && p.end_hash == 0xBFFF)
        .copied()
        .expect("[0x8000..=0xBFFF] must be restored as its own partition");
    assert_eq!(
        mid_part.owner_shard,
        HomeShardId(1),
        "superseded pre-install must restore [0x8000..=0xBFFF] to displaced owner Shard 1, NOT neighbor Shard 2"
    );
    assert!(
        dm_reverted.partitions.iter().any(|p| {
            p.start_hash == 0x4000 && p.end_hash == 0x7FFF && p.owner_shard == HomeShardId(2)
        }),
        "[0x4000..=0x7FFF] owned by Shard 2 must remain untouched"
    );

    // --- 2) Crashed `A/d -> B/d1` followed by intra-directory `B/d1 -> B/d2` + sweep + cycle guard
    //        (for BOTH `d` born on `Shard 1` AND `d` born on `Shard 0`) + `UpdateDirParent` CAS ---
    let root_s1_host = s0
        .mkdir(MkdirReq {
            parent: InodeId::ROOT,
            name: "s1_birth_host".into(),
            mode: 0o755,
            uid: 0,
            gid: 0,
        })
        .await
        .unwrap()
        .attr
        .inode_id;
    s0.pre_shard_dir(PreShardDirReq {
        dir_ino: root_s1_host,
        shard_ids: vec![HomeShardId(1)],
    })
    .await
    .unwrap();

    for (case_idx, birth_on_s1) in [(0usize, true), (1usize, false)] {
        let dir_a = s0
            .mkdir(MkdirReq {
                parent: InodeId::ROOT,
                name: format!("intra_rn_a_{case_idx}"),
                mode: 0o755,
                uid: 0,
                gid: 0,
            })
            .await
            .unwrap()
            .attr
            .inode_id;
        // `dir_b` is born on `Shard 1` (`dir_b.home_shard() == Shard 1`, unsplit on `Shard 1`!):
        let dir_b = s1
            .mkdir(MkdirReq {
                parent: root_s1_host,
                name: format!("intra_rn_b_{case_idx}"),
                mode: 0o755,
                uid: 0,
                gid: 0,
            })
            .await
            .unwrap()
            .attr
            .inode_id;
        assert_eq!(dir_b.home_shard(), HomeShardId(1));

        let moving_d = if birth_on_s1 {
            let d = s1
                .mkdir(MkdirReq {
                    parent: root_s1_host,
                    name: format!("d_born_s1_{case_idx}"),
                    mode: 0o755,
                    uid: 0,
                    gid: 0,
                })
                .await
                .unwrap()
                .attr
                .inode_id;
            s1.rename(RenameReq {
                src_parent: root_s1_host,
                src_name: format!("d_born_s1_{case_idx}"),
                dst_parent: dir_a,
                dst_name: "d".into(),
            })
            .await
            .unwrap();
            assert_eq!(d.home_shard(), HomeShardId(1));
            d
        } else {
            let d = s0
                .mkdir(MkdirReq {
                    parent: dir_a,
                    name: "d".into(),
                    mode: 0o755,
                    uid: 0,
                    gid: 0,
                })
                .await
                .unwrap()
                .attr
                .inode_id;
            assert_eq!(d.home_shard(), HomeShardId(0));
            d
        };
        let d_home_ns = srv.namespace_shard(moving_d.home_shard()).unwrap();
        assert_eq!(
            d_home_ns
                .get_dir_meta(GetDirMetaReq { dir_ino: moving_d })
                .await
                .unwrap()
                .dir_meta
                .parent_ino,
            dir_a
        );

        // Simulate crashed Rename 1 (`A/d -> B/d1`): `InstallDst` committed on `Shard 1`, crashed
        // before `RemoveSrc` and before `UpdateDirParent` (`moving_d.parent_ino` is STILL `dir_a`!).
        let crashed_intent_id = (1u64 << 47) | (960_100 + case_idx as u64);
        s0.raft()
            .client_write(MetaRaftRequest {
                proposed_ts_ms: 1,
                payload: zulufs_common::encode_compact(&NamespaceCmd::RecordRenameIntent(
                    RenameIntentRecord {
                        intent_id: crashed_intent_id,
                        src_parent: dir_a,
                        src_name: "d".into(),
                        src_partition_shard: HomeShardId(0),
                        dst_parent: dir_b,
                        dst_name: "d1".into(),
                        dst_partition_shard: HomeShardId(1),
                        moved_inode: moving_d,
                        moved_file_type: FileType::Directory,
                        expires_at_ms: 1,
                        observed_parent: Some(dir_a),
                        observed_parent_gen: Some(0),
                        locked_dirs: Vec::new(),
                    },
                ))
                .unwrap(),
            })
            .await
            .unwrap();
        s1.cross_shard_rename_commit(CrossShardRenameCommitReq {
            action: CrossShardRenameAction::InstallDst {
                intent_id: crashed_intent_id,
                dst_parent: dir_b,
                dst_name: "d1".into(),
                entry: DirEntry {
                    inode_id: moving_d,
                    file_type: FileType::Directory,
                    name: bytes::Bytes::from_static(b"d1"),
                },
                overwritten_dir_freeze: None,
                dir_lock_expires_at_ms: None,
            },
        })
        .await
        .unwrap();

        // Foreground intra-directory Rename 2 (`B/d1 -> B/d2`) on `Shard 1`:
        s1.rename(RenameReq {
            src_parent: dir_b,
            src_name: "d1".into(),
            dst_parent: dir_b,
            dst_name: "d2".into(),
        })
        .await
        .expect(
            "intra-directory rename B/d1 -> B/d2 must succeed for both local and remote-home dirs",
        );

        // Sweep expired `crashed_intent_id` on `Shard 0`:
        let _ = s0.sweep_expired_freezes_and_trash().await.unwrap();
        assert!(
            srv.kv()
                .scan_prefix(s0.cfs().state_cf, PREFIX_RENAME_INTENT)
                .await
                .unwrap()
                .is_empty()
        );
        assert_eq!(
            d_home_ns
                .get_dir_meta(GetDirMetaReq { dir_ino: moving_d })
                .await
                .unwrap()
                .dir_meta
                .parent_ino,
            dir_b,
            "moving_d.parent_ino must converge to dir_b after A/d -> B/d1 crash + B/d1 -> B/d2 + sweep"
        );

        // Attempting to move `dir_b` inside its own child `moving_d` MUST be rejected as a cycle!
        let cycle_err = s1
            .rename(RenameReq {
                src_parent: root_s1_host,
                src_name: format!("intra_rn_b_{case_idx}"),
                dst_parent: moving_d,
                dst_name: "illegal_cycle".into(),
            })
            .await
            .expect_err("renaming B into B/d2/illegal_cycle must be rejected by cycle check");
        assert!(matches!(cycle_err, ZulufsError::InvalidArgument(_)));

        // Direct `UpdateDirParent` CAS (`expected_old_parent: Some(dir_a)`) must be a no-op now that
        // `parent_ino == dir_b != dir_a`!
        let fake_c = s0
            .mkdir(MkdirReq {
                parent: InodeId::ROOT,
                name: format!("cas_guard_c_{case_idx}"),
                mode: 0o755,
                uid: 0,
                gid: 0,
            })
            .await
            .unwrap()
            .attr
            .inode_id;
        d_home_ns
            .apply_outbox_op(ApplyOutboxOpReq {
                item: CrossShardOutboxItem {
                    op_id: (1u64 << 48) | (960_500 + case_idx as u64),
                    target_shard: moving_d.home_shard(),
                    op: CrossShardOutboxOp::UpdateDirParent {
                        dir_ino: moving_d,
                        new_parent: fake_c,
                        expected_old_parent: Some(dir_a),
                        src_parent: Some(dir_a),
                        observed_parent_gen: Some(0),
                        lock_intent_id: None,
                        dir_lock_expires_at_ms: None,
                    },
                },
                sender_acked_watermark: None,
            })
            .await
            .unwrap();
        assert_eq!(
            d_home_ns
                .get_dir_meta(GetDirMetaReq { dir_ino: moving_d })
                .await
                .unwrap()
                .dir_meta
                .parent_ino,
            dir_b,
            "UpdateDirParent with mismatched expected_old_parent CAS must not clobber parent_ino"
        );
    }

    // --- 3) Remote-home regular file renamed & overwritten inside local-partition directories under `DirQuota` ---
    let qroot_rn = s0
        .mkdir(MkdirReq {
            parent: InodeId::ROOT,
            name: "remote_home_local_rn_qroot".into(),
            mode: 0o755,
            uid: 0,
            gid: 0,
        })
        .await
        .unwrap()
        .attr
        .inode_id;
    s0.set_dir_quota(SetDirQuotaReq {
        dir_ino: qroot_rn,
        max_bytes: 10_000,
        max_inodes: 32,
    })
    .await
    .unwrap();
    let s1_sub = s0
        .mkdir(MkdirReq {
            parent: qroot_rn,
            name: "s1_sub".into(),
            mode: 0o755,
            uid: 0,
            gid: 0,
        })
        .await
        .unwrap()
        .attr
        .inode_id;
    s0.pre_shard_dir(PreShardDirReq {
        dir_ino: s1_sub,
        shard_ids: vec![HomeShardId(1)],
    })
    .await
    .unwrap();
    let _ = s0.run_outbox_delivery_pass().await.unwrap();
    let local_a = s0
        .mkdir(MkdirReq {
            parent: qroot_rn,
            name: "local_a".into(),
            mode: 0o755,
            uid: 0,
            gid: 0,
        })
        .await
        .unwrap()
        .attr
        .inode_id;
    let local_c = s0
        .mkdir(MkdirReq {
            parent: qroot_rn,
            name: "local_c".into(),
            mode: 0o755,
            uid: 0,
            gid: 0,
        })
        .await
        .unwrap()
        .attr
        .inode_id;

    // Create `remote_f` (`6_000` bytes) born on `Shard 1`, move into `local_a` (`Shard 0`):
    let remote_f = s1
        .create(CreateReq {
            parent: s1_sub,
            name: "born_s1.bin".into(),
            mode: 0o644,
            uid: 0,
            gid: 0,
            session_id: 9610,
            handle_id: 1,
            callback_endpoint: None,
            expected_size: None,
            alloc_view_id: 1,
        })
        .await
        .unwrap()
        .attr;
    assert_eq!(remote_f.inode_id.home_shard(), HomeShardId(1));
    s1.commit_write_barrier(CommitWriteBarrierReq {
        inode_id: remote_f.inode_id,
        session_id: 9610,
        min_size: 6_000,
        observed_truncate_seq: remote_f.truncate_seq,
    })
    .await
    .unwrap();
    s1.close_file(CloseFileReq {
        inode_id: remote_f.inode_id,
        session_id: 9610,
        handle_id: 1,
        write: true,
        final_size: None,
        observed_truncate_seq: remote_f.truncate_seq,
    })
    .await
    .unwrap();
    s1.rename(RenameReq {
        src_parent: s1_sub,
        src_name: "born_s1.bin".into(),
        dst_parent: local_a,
        dst_name: "remote_f.bin".into(),
    })
    .await
    .unwrap();

    // Rename `local_a/remote_f.bin -> local_a/remote_f2.bin -> local_c/remote_f2.bin` on `Shard 0`:
    s0.rename(RenameReq {
        src_parent: local_a,
        src_name: "remote_f.bin".into(),
        dst_parent: local_a,
        dst_name: "remote_f2.bin".into(),
    })
    .await
    .expect("renaming remote-home file within Shard 0 directory must succeed");
    s0.rename(RenameReq {
        src_parent: local_a,
        src_name: "remote_f2.bin".into(),
        dst_parent: local_c,
        dst_name: "remote_f2.bin".into(),
    })
    .await
    .expect("renaming remote-home file across Shard 0 directories must succeed");

    // Create `local_c/replacement.bin` (`4_000` bytes on `Shard 0`), overwrite `local_c/remote_f2.bin`,
    // and verify `6_000` bytes from `remote_f` are freed so a subsequent `5_000`-byte write fits in `10_000`!
    let repl_f = s0
        .create(CreateReq {
            parent: local_c,
            name: "replacement.bin".into(),
            mode: 0o644,
            uid: 0,
            gid: 0,
            session_id: 9611,
            handle_id: 1,
            callback_endpoint: None,
            expected_size: None,
            alloc_view_id: 1,
        })
        .await
        .unwrap()
        .attr;
    s0.commit_write_barrier(CommitWriteBarrierReq {
        inode_id: repl_f.inode_id,
        session_id: 9611,
        min_size: 4_000,
        observed_truncate_seq: repl_f.truncate_seq,
    })
    .await
    .unwrap();
    s0.close_file(CloseFileReq {
        inode_id: repl_f.inode_id,
        session_id: 9611,
        handle_id: 1,
        write: true,
        final_size: None,
        observed_truncate_seq: repl_f.truncate_seq,
    })
    .await
    .unwrap();

    s0.rename(RenameReq {
        src_parent: local_c,
        src_name: "replacement.bin".into(),
        dst_parent: local_c,
        dst_name: "remote_f2.bin".into(),
    })
    .await
    .expect("overwriting remote-home destination file inside Shard 0 directory must succeed");

    let after_ow = s0
        .create(CreateReq {
            parent: local_c,
            name: "post_overwrite_fit.bin".into(),
            mode: 0o644,
            uid: 0,
            gid: 0,
            session_id: 9612,
            handle_id: 1,
            callback_endpoint: None,
            expected_size: None,
            alloc_view_id: 1,
        })
        .await
        .unwrap()
        .attr;
    s0.commit_write_barrier(CommitWriteBarrierReq {
        inode_id: after_ow.inode_id,
        session_id: 9612,
        min_size: 5_000,
        observed_truncate_seq: after_ow.truncate_seq,
    })
    .await
    .expect("overwritten remote-home file quota must be reclaimed without EDQUOT");
    s0.close_file(CloseFileReq {
        inode_id: after_ow.inode_id,
        session_id: 9612,
        handle_id: 1,
        write: true,
        final_size: None,
        observed_truncate_seq: after_ow.truncate_seq,
    })
    .await
    .unwrap();

    srv.shutdown().await;
}

/// Regression covering:
/// 1. `seal_and_atomic_rename` name validation, `NamespaceCmd::SealAndAtomicRename` remote-home
///    `.tmp` `StaleDirPartitionEpoch` fallback, overwriting remote-home files & sealing remote-home
///    `.tmp` inside local-partition directories, and pre-`CloseFile` rejections preserving active
///    writer `handle_id`s.
/// 2. `NamespaceCmd::Unlink` `resolved_for_inode` binding under delayed Trash (`--trash-hours > 0`).
/// 3. `apply_pre_shard_dir` rejecting already `k=1` remote pre-sharded directories, frozen/deleting
///    directories (`Busy`), non-home proposals, and non-directory inodes.
/// 4. Cross-shard directory `rename` + `rmdir` maintaining live parent `nlink >= 2`, and local
///    `apply_restore_trash` updating `original_parent` `mtime_ns`/`ctime_ns`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn seal_and_atomic_rename_remote_home_pre_close_guards_unlink_binding_preshard_and_nlink() {
    use zulufs_common::{
        FreezeEmptyPartitionReq, FreezeSubrangeReq, RmdirReq, SealAndAtomicRenameReq, SymlinkReq,
        UnfreezePartitionReq,
    };
    use zulufs_meta::MetaRaftResponse;
    use zulufs_meta::namespace::types::{InodeOpenState, encode_ino_key};

    let srv = start_manual_sweep_meta(&[0, 1], 0, 3_600_000).await;
    let s0 = srv.namespace_shard(HomeShardId(0)).unwrap();
    let s1 = srv.namespace_shard(HomeShardId(1)).unwrap();

    let writer_handle_count = |shard_ns: &zulufs_meta::NamespaceService<MemoryEngine>,
                               ino: InodeId| {
        let kv = Arc::clone(srv.kv());
        let state_cf = shard_ns.cfs().state_cf;
        async move {
            kv.get(state_cf, &encode_ino_key(b"O/", ino))
                .await
                .unwrap()
                .map(|raw| {
                    zulufs_common::decode_compact::<InodeOpenState>(&raw)
                        .unwrap()
                        .total_writer_handles()
                })
                .unwrap_or(0)
        }
    };

    // --- 1) `seal_and_atomic_rename`: name validation, remote-home `.tmp`, remote-home overwrite,
    //        and pre-`CloseFile` rejections keeping writer handle open ---
    let qdir_a = s0
        .mkdir(MkdirReq {
            parent: InodeId::ROOT,
            name: "seal_qdir_a".into(),
            mode: 0o755,
            uid: 0,
            gid: 0,
        })
        .await
        .unwrap()
        .attr
        .inode_id;
    s0.set_dir_quota(SetDirQuotaReq {
        dir_ino: qdir_a,
        max_bytes: 10_000,
        max_inodes: 32,
    })
    .await
    .unwrap();
    let s1_birth_dir = s0
        .mkdir(MkdirReq {
            parent: qdir_a,
            name: "s1_birth_dir".into(),
            mode: 0o755,
            uid: 0,
            gid: 0,
        })
        .await
        .unwrap()
        .attr
        .inode_id;
    s0.pre_shard_dir(PreShardDirReq {
        dir_ino: s1_birth_dir,
        shard_ids: vec![HomeShardId(1)],
    })
    .await
    .unwrap();

    // 1a) Remote-home `.tmp` born on `Shard 1` with open writer handle, moved into `qdir_a` (`Shard 0`):
    let remote_tmp = s1
        .create(CreateReq {
            parent: s1_birth_dir,
            name: "born_on_s1.tmp".into(),
            mode: 0o644,
            uid: 0,
            gid: 0,
            session_id: 9701,
            handle_id: 11,
            callback_endpoint: None,
            expected_size: None,
            alloc_view_id: 1,
        })
        .await
        .unwrap()
        .attr;
    assert_eq!(remote_tmp.inode_id.home_shard(), HomeShardId(1));
    s1.rename(RenameReq {
        src_parent: s1_birth_dir,
        src_name: "born_on_s1.tmp".into(),
        dst_parent: qdir_a,
        dst_name: "remote_ckpt.tmp".into(),
    })
    .await
    .unwrap();
    assert_eq!(writer_handle_count(s1, remote_tmp.inode_id).await, 1);

    // Entry name validation rejects `""` / `".."` / `"a/b"` without closing `handle_id = 11`:
    for (bad_tmp, bad_dst) in [
        ("", "valid.pt"),
        ("..", "valid.pt"),
        ("a/b", "valid.pt"),
        ("remote_ckpt.tmp", ""),
        ("remote_ckpt.tmp", "."),
    ] {
        let err = s0
            .seal_and_atomic_rename(SealAndAtomicRenameReq {
                session_id: 9701,
                handle_id: 11,
                tmp_parent: qdir_a,
                tmp_name: bad_tmp.into(),
                dst_parent: qdir_a,
                dst_name: bad_dst.into(),
                final_size: 3_000,
                observed_truncate_seq: remote_tmp.truncate_seq,
            })
            .await
            .expect_err("invalid tmp_name or dst_name must return InvalidArgument");
        assert!(matches!(err, ZulufsError::InvalidArgument(_)));
    }
    assert_eq!(writer_handle_count(s1, remote_tmp.inode_id).await, 1);

    // Direct `NamespaceCmd::SealAndAtomicRename` on `Shard 0` for remote-home `remote_ckpt.tmp`
    // MUST return `StaleDirPartitionEpoch` (NOT `EntryNotFound`!):
    let now_ms = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as u64;
    let direct_cmd_res = s0
        .raft()
        .client_write(MetaRaftRequest {
            proposed_ts_ms: now_ms,
            payload: zulufs_common::encode_compact(&NamespaceCmd::SealAndAtomicRename(
                SealAndAtomicRenameReq {
                    session_id: 9701,
                    handle_id: 11,
                    tmp_parent: qdir_a,
                    tmp_name: "remote_ckpt.tmp".into(),
                    dst_parent: qdir_a,
                    dst_name: "direct_should_fallback.pt".into(),
                    final_size: 3_000,
                    observed_truncate_seq: remote_tmp.truncate_seq,
                },
            ))
            .unwrap(),
        })
        .await
        .unwrap()
        .data;
    assert!(
        matches!(
            direct_cmd_res,
            MetaRaftResponse::Err(zulufs_common::WireRpcError::StaleDirPartitionEpoch { .. })
        ),
        "NamespaceCmd::SealAndAtomicRename on remote-home .tmp must return StaleDirPartitionEpoch, got {:?}",
        direct_cmd_res
    );

    // Pre-`CloseFile` rejections MUST keep `handle_id = 11` open on `Shard 1`!
    // (i) Distinct quota domain -> `UnsupportedOperation`:
    let other_qdir = s0
        .mkdir(MkdirReq {
            parent: InodeId::ROOT,
            name: "seal_other_qdir".into(),
            mode: 0o755,
            uid: 0,
            gid: 0,
        })
        .await
        .unwrap()
        .attr
        .inode_id;
    s0.set_dir_quota(SetDirQuotaReq {
        dir_ino: other_qdir,
        max_bytes: 10_000,
        max_inodes: 32,
    })
    .await
    .unwrap();
    let cross_q_err = s0
        .seal_and_atomic_rename(SealAndAtomicRenameReq {
            session_id: 9701,
            handle_id: 11,
            tmp_parent: qdir_a,
            tmp_name: "remote_ckpt.tmp".into(),
            dst_parent: other_qdir,
            dst_name: "forbidden_cross_q.pt".into(),
            final_size: 3_000,
            observed_truncate_seq: remote_tmp.truncate_seq,
        })
        .await
        .expect_err("cross-quota-domain seal_and_atomic_rename must fail before CloseFile");
    assert!(matches!(cross_q_err, ZulufsError::UnsupportedOperation(_)));
    assert_eq!(
        writer_handle_count(s1, remote_tmp.inode_id).await,
        1,
        "UnsupportedOperation must NOT close writer handle_id"
    );

    // (ii) Existing `Directory` at destination -> `IsADirectory` before `CloseFile`:
    let existing_subdir = s0
        .mkdir(MkdirReq {
            parent: qdir_a,
            name: "occupied_subdir".into(),
            mode: 0o755,
            uid: 0,
            gid: 0,
        })
        .await
        .unwrap()
        .attr
        .inode_id;
    let dst_dir_err = s0
        .seal_and_atomic_rename(SealAndAtomicRenameReq {
            session_id: 9701,
            handle_id: 11,
            tmp_parent: qdir_a,
            tmp_name: "remote_ckpt.tmp".into(),
            dst_parent: qdir_a,
            dst_name: "occupied_subdir".into(),
            final_size: 3_000,
            observed_truncate_seq: remote_tmp.truncate_seq,
        })
        .await
        .expect_err("sealing onto an existing directory must fail with IsADirectory");
    assert!(matches!(dst_dir_err, ZulufsError::IsADirectory(_)));
    assert_eq!(
        writer_handle_count(s1, remote_tmp.inode_id).await,
        1,
        "IsADirectory at dst must NOT close writer handle_id"
    );

    // Non-regular `tmp_name` (symlink) -> `InvalidArgument` before `CloseFile` (per `b86bfa7`):
    s1.symlink(SymlinkReq {
        parent: s1_birth_dir,
        name: "not_regular.tmp".into(),
        target_path: "/dev/null".into(),
        uid: 0,
        gid: 0,
    })
    .await
    .unwrap();
    let non_reg_err = s0
        .seal_and_atomic_rename(SealAndAtomicRenameReq {
            session_id: 9701,
            handle_id: 11,
            tmp_parent: s1_birth_dir,
            tmp_name: "not_regular.tmp".into(),
            dst_parent: qdir_a,
            dst_name: "never_created.pt".into(),
            final_size: 16,
            observed_truncate_seq: 0,
        })
        .await
        .expect_err("non-regular tmp_name must fail with InvalidArgument");
    assert!(matches!(non_reg_err, ZulufsError::InvalidArgument(_)));
    assert_eq!(writer_handle_count(s1, remote_tmp.inode_id).await, 1);

    // (iii) Frozen `dst_part_dm` (`FreezeSubrange` on `s1_birth_dir`) -> `StaleDirPartitionEpoch`
    //       WITHOUT closing `handle_id = 11`!
    s1.freeze_subrange(FreezeSubrangeReq {
        dir_ino: s1_birth_dir,
        freeze_start: 0,
        freeze_end: u16::MAX,
        dest_shard: HomeShardId(0),
        lease_ms: 1_000,
    })
    .await
    .unwrap();
    let frozen_err = s0
        .seal_and_atomic_rename(SealAndAtomicRenameReq {
            session_id: 9701,
            handle_id: 11,
            tmp_parent: qdir_a,
            tmp_name: "remote_ckpt.tmp".into(),
            dst_parent: s1_birth_dir,
            dst_name: "into_frozen.pt".into(),
            final_size: 3_000,
            observed_truncate_seq: remote_tmp.truncate_seq,
        })
        .await
        .expect_err("frozen dst partition must return StaleDirPartitionEpoch before CloseFile");
    assert!(matches!(
        frozen_err,
        ZulufsError::StaleDirPartitionEpoch { .. }
    ));
    assert_eq!(
        writer_handle_count(s1, remote_tmp.inode_id).await,
        1,
        "StaleDirPartitionEpoch must NOT close writer handle_id"
    );
    tokio::time::sleep(Duration::from_millis(1_050)).await;
    let _ = s1.sweep_expired_freezes_and_trash().await.unwrap();
    let _ = s1.run_outbox_delivery_pass().await.unwrap();
    let _ = s0.run_outbox_delivery_pass().await.unwrap();

    // Now prepare a `5_500`-byte remote-home existing target file `qdir_a/ckpt_final.pt` (born on `Shard 1`),
    // seal `remote_ckpt.tmp` (`3_000` bytes, ALSO born on `Shard 1`) onto `qdir_a/ckpt_final.pt`,
    // and verify:
    //  - `seal_and_atomic_rename` succeeds cleanly via the cross-shard fallback,
    //  - `remote_tmp`'s writer handle on `Shard 1` is now closed (`0`) and `size == 3_000`,
    //  - overwritten remote-home `ckpt_final.pt`'s `5_500` bytes are reclaimed (when trash == 0,
    //    or via `DecrementNlink` outbox in `InstallDst`)!
    let old_remote_dst = s1
        .create(CreateReq {
            parent: s1_birth_dir,
            name: "old_dst_s1.bin".into(),
            mode: 0o644,
            uid: 0,
            gid: 0,
            session_id: 9702,
            handle_id: 1,
            callback_endpoint: None,
            expected_size: None,
            alloc_view_id: 1,
        })
        .await
        .unwrap()
        .attr;
    s1.commit_write_barrier(CommitWriteBarrierReq {
        inode_id: old_remote_dst.inode_id,
        session_id: 9702,
        min_size: 5_500,
        observed_truncate_seq: old_remote_dst.truncate_seq,
    })
    .await
    .unwrap();
    s1.close_file(CloseFileReq {
        inode_id: old_remote_dst.inode_id,
        session_id: 9702,
        handle_id: 1,
        write: true,
        final_size: None,
        observed_truncate_seq: old_remote_dst.truncate_seq,
    })
    .await
    .unwrap();
    s1.rename(RenameReq {
        src_parent: s1_birth_dir,
        src_name: "old_dst_s1.bin".into(),
        dst_parent: qdir_a,
        dst_name: "ckpt_final.pt".into(),
    })
    .await
    .unwrap();

    // First seal `remote_ckpt.tmp` (remote-home `.tmp`) -> `qdir_a/remote_sealed.pt`:
    let sealed_remote_tmp = s0
        .seal_and_atomic_rename(SealAndAtomicRenameReq {
            session_id: 9701,
            handle_id: 11,
            tmp_parent: qdir_a,
            tmp_name: "remote_ckpt.tmp".into(),
            dst_parent: qdir_a,
            dst_name: "remote_sealed.pt".into(),
            final_size: 3_000,
            observed_truncate_seq: remote_tmp.truncate_seq,
        })
        .await
        .expect("seal_and_atomic_rename on remote-home .tmp in local dir must succeed");
    assert_eq!(sealed_remote_tmp.inode_id, remote_tmp.inode_id);
    assert_eq!(sealed_remote_tmp.size, 3_000);
    assert_eq!(writer_handle_count(s1, remote_tmp.inode_id).await, 0);

    // Next create a local-home `.tmp` (`1_000` bytes, so `3_000 + 5_500 + 1_000 = 9_500 <= 10_000`
    // while `.tmp` and `ckpt_final.pt` coexist!) in `qdir_a` and `seal_and_atomic_rename`
    // overwriting remote-home `qdir_a/ckpt_final.pt` (`5_500` bytes), then write `5_000` more bytes
    // (`3_000 + 1_000 + 5_000 = 9_000 <= 10_000`, whereas without freeing `5_500` it would be `14_500`)!
    let local_tmp = s0
        .create(CreateReq {
            parent: qdir_a,
            name: "local_ckpt.tmp".into(),
            mode: 0o644,
            uid: 0,
            gid: 0,
            session_id: 9703,
            handle_id: 1,
            callback_endpoint: None,
            expected_size: None,
            alloc_view_id: 1,
        })
        .await
        .unwrap()
        .attr;
    let sealed_over_remote = s0
        .seal_and_atomic_rename(SealAndAtomicRenameReq {
            session_id: 9703,
            handle_id: 1,
            tmp_parent: qdir_a,
            tmp_name: "local_ckpt.tmp".into(),
            dst_parent: qdir_a,
            dst_name: "ckpt_final.pt".into(),
            final_size: 1_000,
            observed_truncate_seq: local_tmp.truncate_seq,
        })
        .await
        .expect("seal_and_atomic_rename overwriting remote-home file must succeed");
    assert_eq!(sealed_over_remote.inode_id, local_tmp.inode_id);
    assert_eq!(sealed_over_remote.size, 1_000);
    let _ = s0.run_outbox_delivery_pass().await.unwrap();
    let _ = s1.run_outbox_delivery_pass().await.unwrap();

    let fit_after = s0
        .create(CreateReq {
            parent: qdir_a,
            name: "fit_after_seal_ow.bin".into(),
            mode: 0o644,
            uid: 0,
            gid: 0,
            session_id: 9704,
            handle_id: 1,
            callback_endpoint: None,
            expected_size: None,
            alloc_view_id: 1,
        })
        .await
        .unwrap()
        .attr;
    s0.commit_write_barrier(CommitWriteBarrierReq {
        inode_id: fit_after.inode_id,
        session_id: 9704,
        min_size: 5_000,
        observed_truncate_seq: fit_after.truncate_seq,
    })
    .await
    .expect("overwritten remote-home file quota must be freed by seal_and_atomic_rename");
    s0.close_file(CloseFileReq {
        inode_id: fit_after.inode_id,
        session_id: 9704,
        handle_id: 1,
        write: true,
        final_size: None,
        observed_truncate_seq: fit_after.truncate_seq,
    })
    .await
    .unwrap();

    // --- 2) `NamespaceCmd::Unlink` `resolved_for_inode` binding under delayed Trash ---
    // (a) Normal `s0.unlink` on remote-home `qdir_a/remote_sealed.pt` (`3_000` bytes) binds exact inode:
    s0.unlink(UnlinkReq {
        parent: qdir_a,
        name: "remote_sealed.pt".into(),
    })
    .await
    .unwrap();
    let trash_items_a = s0.list_trash().await.unwrap().items;
    let rec_a = trash_items_a
        .iter()
        .find(|r| r.inode_id == remote_tmp.inode_id)
        .expect("remote_sealed.pt must be in Shard 0 trash");
    assert_eq!(rec_a.quota_root_ino, Some(qdir_a));
    assert_eq!(rec_a.quota_bytes, 3_000);

    // (b) Concurrent replacement before Raft apply: `resolved_for_inode` points to a stale inode
    //     while `(qdir_a, "swapped_remote.bin")` actually points to `swapped_actual` (born on `Shard 1`).
    let swapped_actual = s1
        .create(CreateReq {
            parent: s1_birth_dir,
            name: "swapped_born_s1.bin".into(),
            mode: 0o644,
            uid: 0,
            gid: 0,
            session_id: 9705,
            handle_id: 1,
            callback_endpoint: None,
            expected_size: None,
            alloc_view_id: 1,
        })
        .await
        .unwrap()
        .attr;
    s1.close_file(CloseFileReq {
        inode_id: swapped_actual.inode_id,
        session_id: 9705,
        handle_id: 1,
        write: true,
        final_size: Some(128),
        observed_truncate_seq: swapped_actual.truncate_seq,
    })
    .await
    .unwrap();
    s1.rename(RenameReq {
        src_parent: s1_birth_dir,
        src_name: "swapped_born_s1.bin".into(),
        dst_parent: qdir_a,
        dst_name: "swapped_remote.bin".into(),
    })
    .await
    .unwrap();

    let stale_other_ino = InodeId::new(HomeShardId(1), 999_999).unwrap();
    let swapped_unlink_resp = s0
        .raft()
        .client_write(MetaRaftRequest {
            proposed_ts_ms: now_ms + 50,
            payload: zulufs_common::encode_compact(&NamespaceCmd::Unlink {
                req: UnlinkReq {
                    parent: qdir_a,
                    name: "swapped_remote.bin".into(),
                },
                trash_retention_ms: 3_600_000,
                resolved_for_inode: Some(stale_other_ino),
                resolved_quota_root_ino: Some(other_qdir),
                resolved_quota_bytes: Some(888_888),
            })
            .unwrap(),
        })
        .await
        .unwrap()
        .data;
    assert!(matches!(swapped_unlink_resp, MetaRaftResponse::Ok(_)));
    let trash_items_b = s0.list_trash().await.unwrap().items;
    let rec_b = trash_items_b
        .iter()
        .find(|r| r.inode_id == swapped_actual.inode_id)
        .expect("swapped_remote.bin must be in Shard 0 trash");
    assert_eq!(
        rec_b.quota_root_ino,
        Some(qdir_a),
        "mismatched resolved_for_inode must fall back to parent_dm.quota_root_ino"
    );
    assert_eq!(
        rec_b.quota_bytes, 0,
        "mismatched resolved_for_inode must fall back to 0 quota_bytes instead of stale 888_888"
    );

    // --- 3) Local `apply_restore_trash` updates `original_parent` `mtime_ns`/`ctime_ns` ---
    let pre_restore_parent = s0
        .getattr(GetattrReq { inode_id: qdir_a })
        .await
        .unwrap()
        .attr;
    tokio::time::sleep(Duration::from_millis(2)).await;
    s0.restore_trash(RestoreTrashReq { op_id: rec_a.op_id })
        .await
        .unwrap();
    let post_restore_parent = s0
        .getattr(GetattrReq { inode_id: qdir_a })
        .await
        .unwrap()
        .attr;
    assert!(
        post_restore_parent.mtime_ns > pre_restore_parent.mtime_ns
            && post_restore_parent.ctime_ns > pre_restore_parent.ctime_ns,
        "local restore_trash must advance original_parent mtime_ns/ctime_ns"
    );

    // --- 4) `apply_pre_shard_dir` guards ---
    // (a) Reject already `k=1` remote pre-sharded directory (`s1_birth_dir` has `local_dentry_count == 0` on Shard 0!):
    let re_preshard_err = s0
        .pre_shard_dir(PreShardDirReq {
            dir_ino: s1_birth_dir,
            shard_ids: vec![HomeShardId(0), HomeShardId(1)],
        })
        .await
        .expect_err("re-pre-sharding an already k=1 remote pre-sharded directory must fail");
    assert!(matches!(re_preshard_err, ZulufsError::InvalidArgument(_)));

    // (b) Reject `pre_shard_dir` on a directory frozen by `FreezeEmptyPartition` (`Busy`):
    s0.freeze_empty_partition(FreezeEmptyPartitionReq {
        dir_ino: existing_subdir,
        lease_ms: 3_000,
        expected_partitions: Vec::new(),
    })
    .await
    .unwrap();
    let frozen_preshard_err = s0
        .pre_shard_dir(PreShardDirReq {
            dir_ino: existing_subdir,
            shard_ids: vec![HomeShardId(1)],
        })
        .await
        .expect_err("pre_shard_dir on FreezeEmptyPartition-frozen dir must return Busy");
    assert!(matches!(frozen_preshard_err, ZulufsError::Busy(_)));
    s0.unfreeze_partition(UnfreezePartitionReq {
        dir_ino: existing_subdir,
        expected_frozen_until_ms: None,
    })
    .await
    .unwrap();

    // (c) Reject `NamespaceCmd::PreShardDir` proposed on non-home shard (`Shard 1` for `Shard 0` dir)
    //     and on a regular file inode (`NotADirectory`):
    let wrong_home_res = s1
        .raft()
        .client_write(MetaRaftRequest {
            proposed_ts_ms: now_ms + 100,
            payload: zulufs_common::encode_compact(&NamespaceCmd::PreShardDir(PreShardDirReq {
                dir_ino: existing_subdir,
                shard_ids: vec![HomeShardId(1)],
            }))
            .unwrap(),
        })
        .await
        .unwrap()
        .data;
    assert!(matches!(
        wrong_home_res,
        MetaRaftResponse::Err(zulufs_common::WireRpcError::InvalidArgument(_))
    ));
    let reg_file_preshard = s0
        .pre_shard_dir(PreShardDirReq {
            dir_ino: fit_after.inode_id,
            shard_ids: vec![HomeShardId(1)],
        })
        .await
        .expect_err("pre_shard_dir on regular file must return NotADirectory");
    assert!(matches!(reg_file_preshard, ZulufsError::NotADirectory(_)));

    // --- 5) Cross-shard subdirectory `rename` + `rmdir` keeps live parent `nlink >= 2` ---
    let p_s0 = s0
        .mkdir(MkdirReq {
            parent: qdir_a,
            name: "nlink_p_s0".into(),
            mode: 0o755,
            uid: 0,
            gid: 0,
        })
        .await
        .unwrap()
        .attr
        .inode_id;
    let p_s1 = s1
        .mkdir(MkdirReq {
            parent: s1_birth_dir,
            name: "nlink_p_s1".into(),
            mode: 0o755,
            uid: 0,
            gid: 0,
        })
        .await
        .unwrap()
        .attr
        .inode_id;
    assert_eq!(
        s0.getattr(GetattrReq { inode_id: p_s0 })
            .await
            .unwrap()
            .attr
            .nlink,
        2
    );
    assert_eq!(
        s1.getattr(GetattrReq { inode_id: p_s1 })
            .await
            .unwrap()
            .attr
            .nlink,
        2
    );

    let _ = s0
        .mkdir(MkdirReq {
            parent: p_s0,
            name: "moving_child".into(),
            mode: 0o755,
            uid: 0,
            gid: 0,
        })
        .await
        .unwrap();
    assert_eq!(
        s0.getattr(GetattrReq { inode_id: p_s0 })
            .await
            .unwrap()
            .attr
            .nlink,
        3
    );

    s0.rename(RenameReq {
        src_parent: p_s0,
        src_name: "moving_child".into(),
        dst_parent: p_s1,
        dst_name: "moving_child".into(),
    })
    .await
    .unwrap();
    assert_eq!(
        s0.getattr(GetattrReq { inode_id: p_s0 })
            .await
            .unwrap()
            .attr
            .nlink,
        2,
        "RemoveSrc of directory must decrement src_parent.nlink back to 2"
    );
    assert_eq!(
        s1.getattr(GetattrReq { inode_id: p_s1 })
            .await
            .unwrap()
            .attr
            .nlink,
        3,
        "InstallDst of directory must increment dst_parent.nlink to 3"
    );
    s1.rmdir(RmdirReq {
        parent: p_s1,
        name: "moving_child".into(),
    })
    .await
    .unwrap();
    assert_eq!(
        s1.getattr(GetattrReq { inode_id: p_s1 })
            .await
            .unwrap()
            .attr
            .nlink,
        2,
        "rmdir after cross-shard directory rename must keep parent.nlink == 2 (>= 2)"
    );

    // Split-parent `.max(2)` clamp: `split_p` born on `Shard 0` (`nlink == 2`), pre-sharded across
    // `[Shard 0, Shard 1]`, subdir created on `Shard 1` partition (so `Shard 0` `split_p.nlink`
    // remained `2`), then moved out from `Shard 0` partition -> `split_p.nlink` MUST clamp at `2`!
    let split_p = s0
        .mkdir(MkdirReq {
            parent: InodeId::ROOT,
            name: "nlink_split_p".into(),
            mode: 0o755,
            uid: 0,
            gid: 0,
        })
        .await
        .unwrap()
        .attr
        .inode_id;
    s0.pre_shard_dir(PreShardDirReq {
        dir_ino: split_p,
        shard_ids: vec![HomeShardId(0), HomeShardId(1)],
    })
    .await
    .unwrap();
    let upper_sub = (0..1000u32)
        .map(|i| format!("usub_{i}"))
        .find(|n| dir_name_hash16(n.as_bytes()) >= 32_768)
        .unwrap();
    let _ = s1
        .mkdir(MkdirReq {
            parent: split_p,
            name: upper_sub.clone(),
            mode: 0o755,
            uid: 0,
            gid: 0,
        })
        .await
        .unwrap();
    // Move `upper_sub` (on `Shard 1`) -> `lower_sub` (on `Shard 0`), which increments `split_p.nlink`
    // to `3`, and also force `split_p` test with another upper->lower or direct `rmdir`:
    // First remove `upper_sub` via `p_s1` (`RemoveSrc` on `Shard 1`, then move back into `lower_sub` and `rmdir`):
    // Even more directly: create `upper_sub_2` on `Shard 1` (`split_p.nlink` on `Shard 0` == 2),
    // pre-shard `upper_sub_2`? Wait: `upper_sub` is on `Shard 1`; if we split/rename or test `lower_sub` after
    // setting up `split_p`: when `upper_sub` (`Shard 1`) is renamed to `p_s1/"taken"`, `Shard 1` doesn't touch
    // `Shard 0`'s `I/{split_p}`. And if `lower_sub` was installed via `InstallPartitionEntries` (from a split!),
    // `split_p.nlink` on `Shard 0` could be `2` while holding a local subdir! Let's test THAT exact real scenario:
    let pre_split_p2 = s0
        .mkdir(MkdirReq {
            parent: InodeId::ROOT,
            name: "nlink_clamp_host".into(),
            mode: 0o755,
            uid: 0,
            gid: 0,
        })
        .await
        .unwrap()
        .attr
        .inode_id;
    s0.pre_shard_dir(PreShardDirReq {
        dir_ino: pre_split_p2,
        shard_ids: vec![HomeShardId(1)],
    })
    .await
    .unwrap();
    // Create subdir on `Shard 1` (`I/{pre_split_p2}` on `Shard 0` still has `nlink == 2`), then split
    // `pre_split_p2` back onto `Shard 0` so the subdir lands on `Shard 0` while `pre_split_p2.nlink == 2`!
    let migrated_sub = upper_sub.clone();
    let _ = s1
        .mkdir(MkdirReq {
            parent: pre_split_p2,
            name: migrated_sub.clone(),
            mode: 0o755,
            uid: 0,
            gid: 0,
        })
        .await
        .unwrap();
    s1.split_dir_subrange(SplitDirSubrangeReq {
        dir_ino: pre_split_p2,
        dest_shard: HomeShardId(0),
    })
    .await
    .unwrap();
    let _ = s1.run_outbox_delivery_pass().await.unwrap();
    assert_eq!(
        s0.getattr(GetattrReq {
            inode_id: pre_split_p2
        })
        .await
        .unwrap()
        .attr
        .nlink,
        2
    );
    s0.rmdir(RmdirReq {
        parent: pre_split_p2,
        name: migrated_sub,
    })
    .await
    .unwrap();
    assert_eq!(
        s0.getattr(GetattrReq {
            inode_id: pre_split_p2
        })
        .await
        .unwrap()
        .attr
        .nlink,
        2,
        "rmdir on migrated subdir must clamp live parent nlink at >= 2"
    );

    srv.shutdown().await;
}

/// Regression covering:
/// 1. Directory-overwriting `rename` (`FreezeEmptyPartition` fencing across all partition shards
///    and `ov_ino.home_shard()`):
///    - Rejects non-empty `k=1` remote pre-sharded target directory with `DirectoryNotEmpty`
///      on both single-shard-parent and cross-shard-parent paths.
///    - Active `FreezeEmptyPartition` blocks concurrent `create` inside `ov_dir` with `Busy`.
///    - Atomically overwrites an emptied `K = 2` split directory and retires all partitions.
///    - Never unfreezes `ov_dir` on ambiguous `InstallDst` `TransportClosed` or failed
///      `AbortRenameInstall` before `[2u8]` is durably persisted on `dst_part_shard`, and
///      retries cleanly without leaking `StaleHandle` on concurrent `expected_ov_ino` swap.
/// 2. Single-shard directory `rename` ancestor cycle detection across cross-shard intermediate
///    ancestors (`ROOT -> anc_a (S0) -> mid_s1 (S1) -> leaf_s0 (S0)`).
/// 3. Foreground & recovery cross-shard directory `rename` `UpdateDirParent` durable `b"U/"`
///    (`is_saga == false`) outbox staging in `ClearRenameIntent`, `b"V/"` watermark pruning to `0`,
///    monotonic `parent_gen` (`b"PG/"`) CAS across `A -> B` vs `B -> C` and `A -> B -> A` ABA,
///    and `b"PG/"` cleanup in `retire_deleted_directory`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn dir_overwrite_rename_freeze_fence_cycle_check_and_durable_parent_gen_cas() {
    use std::sync::atomic::AtomicBool;
    use zulufs_common::{FileType, FreezeEmptyPartitionReq, RmdirReq, UnfreezePartitionReq};
    use zulufs_meta::namespace::types::{
        PREFIX_DIR_PARENT_GEN, PREFIX_RENAME_INTENT, RenameIntentRecord, encode_ino_key3,
    };

    let srv = start_manual_sweep_meta(&[0, 2], 0, 0).await;
    let s0 = srv.namespace_shard(HomeShardId(0)).unwrap();
    let s2 = srv.namespace_shard(HomeShardId(2)).unwrap();

    let srv_s1 = MetaServer::start(
        MetaServerConfig {
            node_id: 1,
            bind_addr: "127.0.0.1:0".into(),
            shards: vec![HomeShardId(1)],
            host_placement: false,
            placement_endpoints: vec![srv.endpoint().clone()],
            namespace: NamespaceConfig {
                home_shard: HomeShardId(1),
                session_grace_ms: 60_000,
                split_threshold: 0,
                trash_retention_ms: 0,
            },
            background_sweep_interval: Duration::from_secs(3600),
            ..MetaServerConfig::default()
        },
        Arc::new(MemoryEngine::new()),
    )
    .await
    .unwrap();
    let mut mem_s1 = BTreeMap::new();
    mem_s1.insert(1, srv_s1.endpoint().clone());
    srv_s1.initialize_cluster(mem_s1).await.unwrap();
    while !srv_s1.namespace_shard(HomeShardId(1)).unwrap().is_leader() {
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let s1 = srv_s1.namespace_shard(HomeShardId(1)).unwrap();

    struct OverwriteRenameProxy {
        fwd_tcp: Arc<zulufs_transport::TcpTransport>,
        real_ep: zulufs_transport::EndpointAddr,
        s1_ns: Arc<zulufs_meta::NamespaceService<MemoryEngine>>,
        drop_install_dst_transport: AtomicBool,
        fail_install_dst_domain: AtomicBool,
        fail_abort_rename: AtomicBool,
        swap_dst_once_parent: AtomicU64,
        swap_dst_once_active: AtomicBool,
    }
    impl zulufs_transport::RpcHandler for OverwriteRenameProxy {
        fn handle_rpc(
            &self,
            ctx: zulufs_transport::RpcContext,
            payload: bytes::Bytes,
        ) -> std::pin::Pin<
            Box<dyn std::future::Future<Output = zulufs_common::Result<bytes::Bytes>> + Send + '_>,
        > {
            Box::pin(async move {
                if ctx.header.op_code == zulufs_common::RpcOpCode::NsCrossShardRenameCommit as u16 {
                    let req: CrossShardRenameCommitReq =
                        zulufs_common::decode_compact(strip_auth_envelope(&ctx.header, &payload))?;
                    match req.action {
                        CrossShardRenameAction::InstallDst {
                            dst_parent,
                            ref dst_name,
                            ..
                        } => {
                            if self.drop_install_dst_transport.load(Ordering::SeqCst) {
                                return Err(ZulufsError::TransportClosed(
                                    "simulated ambiguous InstallDst timeout before dst commit"
                                        .into(),
                                ));
                            }
                            if self.fail_install_dst_domain.load(Ordering::SeqCst) {
                                return Err(ZulufsError::Busy(
                                    "simulated pre-commit domain Busy on InstallDst".into(),
                                ));
                            }
                            if self.swap_dst_once_active.swap(false, Ordering::SeqCst)
                                && dst_parent.as_raw()
                                    == self.swap_dst_once_parent.load(Ordering::SeqCst)
                            {
                                // Concurrently move the old frozen target directory aside and
                                // `mkdir` a brand-new empty directory at `(dst_parent, dst_name)`!
                                self.s1_ns
                                    .rename(RenameReq {
                                        src_parent: dst_parent,
                                        src_name: dst_name.clone(),
                                        dst_parent,
                                        dst_name: "swapped_aside_survivor".into(),
                                    })
                                    .await?;
                                let _ = self
                                    .s1_ns
                                    .mkdir(MkdirReq {
                                        parent: dst_parent,
                                        name: dst_name.clone(),
                                        mode: 0o755,
                                        uid: 0,
                                        gid: 0,
                                    })
                                    .await?;
                            }
                        }
                        CrossShardRenameAction::AbortRenameInstall { .. }
                            if self.fail_abort_rename.load(Ordering::SeqCst) =>
                        {
                            return Err(ZulufsError::TransportClosed(
                                "simulated AbortRenameInstall failure".into(),
                            ));
                        }
                        _ => {}
                    }
                }
                self.fwd_tcp
                    .call_rpc_frame(&self.real_ep, ctx.header, payload, Duration::from_secs(3))
                    .await
            })
        }
    }

    let proxy_tcp = zulufs_transport::TcpTransport::new();
    let proxy = Arc::new(OverwriteRenameProxy {
        fwd_tcp: Arc::clone(&proxy_tcp),
        real_ep: srv_s1.endpoint().clone(),
        s1_ns: Arc::clone(s1),
        drop_install_dst_transport: AtomicBool::new(false),
        fail_install_dst_domain: AtomicBool::new(false),
        fail_abort_rename: AtomicBool::new(false),
        swap_dst_once_parent: AtomicU64::new(0),
        swap_dst_once_active: AtomicBool::new(false),
    });
    let proxy_ep = proxy_tcp
        .bind_and_serve("127.0.0.1:0", Arc::clone(&proxy) as _, None)
        .await
        .unwrap();
    srv.placement()
        .register_shard(zulufs_common::PlacementRegisterShardReq {
            shard_id: HomeShardId(1),
            endpoints: vec![proxy_ep.as_str().to_owned()],
        })
        .await
        .unwrap();

    // --- 1a) Non-empty `k=1` remote pre-sharded target directory MUST reject overwrite `rename` ---
    let ov_k1_nonempty = s0
        .mkdir(MkdirReq {
            parent: InodeId::ROOT,
            name: "ov_k1_nonempty".into(),
            mode: 0o755,
            uid: 0,
            gid: 0,
        })
        .await
        .unwrap()
        .attr
        .inode_id;
    s0.pre_shard_dir(PreShardDirReq {
        dir_ino: ov_k1_nonempty,
        shard_ids: vec![HomeShardId(1)],
    })
    .await
    .unwrap();
    let _ = s1
        .create(CreateReq {
            parent: ov_k1_nonempty,
            name: "child_on_s1.txt".into(),
            mode: 0o644,
            uid: 0,
            gid: 0,
            session_id: 9801,
            handle_id: 1,
            callback_endpoint: None,
            expected_size: None,
            alloc_view_id: 1,
        })
        .await
        .unwrap();
    // Note: on `Shard 0` (home of `ov_k1_nonempty`), `local_dentry_count == 0` and `partitions.len() == 1`!
    assert_eq!(
        s0.get_dir_meta(GetDirMetaReq {
            dir_ino: ov_k1_nonempty
        })
        .await
        .unwrap()
        .dir_meta
        .local_dentry_count,
        0
    );
    let src_repl = s0
        .mkdir(MkdirReq {
            parent: InodeId::ROOT,
            name: "src_repl_dir".into(),
            mode: 0o755,
            uid: 0,
            gid: 0,
        })
        .await
        .unwrap()
        .attr
        .inode_id;
    let nonempty_err = s0
        .rename(RenameReq {
            src_parent: InodeId::ROOT,
            src_name: "src_repl_dir".into(),
            dst_parent: InodeId::ROOT,
            dst_name: "ov_k1_nonempty".into(),
        })
        .await
        .expect_err("overwriting non-empty k=1 remote pre-sharded directory must fail");
    assert!(matches!(nonempty_err, ZulufsError::DirectoryNotEmpty(_)));
    assert!(
        !s0.get_dir_meta(GetDirMetaReq {
            dir_ino: ov_k1_nonempty
        })
        .await
        .unwrap()
        .dir_meta
        .deleting,
        "failed FreezeEmptyPartition must unfreeze home shard DirMeta"
    );
    assert!(
        s1.lookup(LookupReq {
            parent: ov_k1_nonempty,
            name: "child_on_s1.txt".into(),
        })
        .await
        .is_ok()
    );

    // --- 1b) `FreezeEmptyPartition` blocks concurrent `create` inside target directory (`Busy`) ---
    let freeze_blk_dir = s0
        .mkdir(MkdirReq {
            parent: InodeId::ROOT,
            name: "freeze_blk_dir".into(),
            mode: 0o755,
            uid: 0,
            gid: 0,
        })
        .await
        .unwrap()
        .attr
        .inode_id;
    s0.pre_shard_dir(PreShardDirReq {
        dir_ino: freeze_blk_dir,
        shard_ids: vec![HomeShardId(1)],
    })
    .await
    .unwrap();
    s1.freeze_empty_partition(FreezeEmptyPartitionReq {
        dir_ino: freeze_blk_dir,
        lease_ms: 3_000,
        expected_partitions: Vec::new(),
    })
    .await
    .unwrap();
    let concurrent_create_err = s1
        .create(CreateReq {
            parent: freeze_blk_dir,
            name: "sneaky_file".into(),
            mode: 0o644,
            uid: 0,
            gid: 0,
            session_id: 9802,
            handle_id: 1,
            callback_endpoint: None,
            expected_size: None,
            alloc_view_id: 1,
        })
        .await
        .expect_err("FreezeEmptyPartition must block concurrent create with Busy");
    assert!(matches!(concurrent_create_err, ZulufsError::Busy(_)));
    s1.unfreeze_partition(UnfreezePartitionReq {
        dir_ino: freeze_blk_dir,
        expected_frozen_until_ms: None,
    })
    .await
    .unwrap();

    // --- 1c) Atomically overwrite an emptied `K = 2` split directory under `DirQuota` ---
    let q_ov_host = s0
        .mkdir(MkdirReq {
            parent: InodeId::ROOT,
            name: "q_ov_host".into(),
            mode: 0o755,
            uid: 0,
            gid: 0,
        })
        .await
        .unwrap()
        .attr
        .inode_id;
    s0.set_dir_quota(SetDirQuotaReq {
        dir_ino: q_ov_host,
        max_bytes: 100_000,
        max_inodes: 16,
    })
    .await
    .unwrap();
    let ov_k2 = s0
        .mkdir(MkdirReq {
            parent: q_ov_host,
            name: "ov_k2_target".into(),
            mode: 0o755,
            uid: 0,
            gid: 0,
        })
        .await
        .unwrap()
        .attr
        .inode_id;
    s0.pre_shard_dir(PreShardDirReq {
        dir_ino: ov_k2,
        shard_ids: vec![HomeShardId(0), HomeShardId(1)],
    })
    .await
    .unwrap();
    let low_f = (0..1000u32)
        .map(|i| format!("lf_{i}"))
        .find(|n| dir_name_hash16(n.as_bytes()) < 32_768)
        .unwrap();
    let high_f = (0..1000u32)
        .map(|i| format!("hf_{i}"))
        .find(|n| dir_name_hash16(n.as_bytes()) >= 32_768)
        .unwrap();
    let _ = s0
        .create(CreateReq {
            parent: ov_k2,
            name: low_f.clone(),
            mode: 0o644,
            uid: 0,
            gid: 0,
            session_id: 9803,
            handle_id: 1,
            callback_endpoint: None,
            expected_size: None,
            alloc_view_id: 1,
        })
        .await
        .unwrap();
    let _ = s1
        .create(CreateReq {
            parent: ov_k2,
            name: high_f.clone(),
            mode: 0o644,
            uid: 0,
            gid: 0,
            session_id: 9804,
            handle_id: 1,
            callback_endpoint: None,
            expected_size: None,
            alloc_view_id: 1,
        })
        .await
        .unwrap();
    s0.unlink(UnlinkReq {
        parent: ov_k2,
        name: low_f,
    })
    .await
    .unwrap();
    s1.unlink(UnlinkReq {
        parent: ov_k2,
        name: high_f,
    })
    .await
    .unwrap();
    let repl_k2_src = s0
        .mkdir(MkdirReq {
            parent: q_ov_host,
            name: "repl_k2_src".into(),
            mode: 0o755,
            uid: 0,
            gid: 0,
        })
        .await
        .unwrap()
        .attr
        .inode_id;
    assert_eq!(
        s0.getattr(GetattrReq {
            inode_id: q_ov_host
        })
        .await
        .unwrap()
        .attr
        .nlink,
        4
    );
    s0.rename(RenameReq {
        src_parent: q_ov_host,
        src_name: "repl_k2_src".into(),
        dst_parent: q_ov_host,
        dst_name: "ov_k2_target".into(),
    })
    .await
    .expect("overwriting emptied K=2 split directory must succeed via FreezeEmptyPartition");
    let _ = s0.run_outbox_delivery_pass().await.unwrap();
    let _ = s1.run_outbox_delivery_pass().await.unwrap();
    assert_eq!(
        s0.lookup(LookupReq {
            parent: q_ov_host,
            name: "ov_k2_target".into(),
        })
        .await
        .unwrap()
        .attr
        .inode_id,
        repl_k2_src
    );
    assert!(
        s0.get_dir_meta(GetDirMetaReq { dir_ino: ov_k2 })
            .await
            .is_err()
    );
    assert!(
        s1.get_dir_meta(GetDirMetaReq { dir_ino: ov_k2 })
            .await
            .is_err()
    );
    assert_eq!(
        s0.getattr(GetattrReq {
            inode_id: q_ov_host
        })
        .await
        .unwrap()
        .attr
        .nlink,
        3,
        "overwriting subdir within same parent must decrement parent nlink from 4 to 3"
    );

    // --- 1d) Strict `[2u8]`-before-`unfreeze` safety ordering & concurrent `expected_ov_ino` swap ---
    let rdst_s1 = s0
        .mkdir(MkdirReq {
            parent: InodeId::ROOT,
            name: "rdst_s1_ov_host".into(),
            mode: 0o755,
            uid: 0,
            gid: 0,
        })
        .await
        .unwrap()
        .attr
        .inode_id;
    s0.pre_shard_dir(PreShardDirReq {
        dir_ino: rdst_s1,
        shard_ids: vec![HomeShardId(1)],
    })
    .await
    .unwrap();
    let ov_target_ambig = s1
        .mkdir(MkdirReq {
            parent: rdst_s1,
            name: "ov_ambig".into(),
            mode: 0o755,
            uid: 0,
            gid: 0,
        })
        .await
        .unwrap()
        .attr
        .inode_id;

    // (i) Ambiguous `TransportClosed` on `InstallDst` MUST NOT unfreeze `ov_target_ambig`!
    proxy
        .drop_install_dst_transport
        .store(true, Ordering::SeqCst);
    let ambig_err = s0
        .rename(RenameReq {
            src_parent: InodeId::ROOT,
            src_name: "src_repl_dir".into(),
            dst_parent: rdst_s1,
            dst_name: "ov_ambig".into(),
        })
        .await
        .expect_err("proxy dropped InstallDst with TransportClosed");
    proxy
        .drop_install_dst_transport
        .store(false, Ordering::SeqCst);
    assert!(matches!(ambig_err, ZulufsError::TransportClosed(_)));
    assert_eq!(
        srv.kv()
            .scan_prefix(s0.cfs().state_cf, PREFIX_RENAME_INTENT)
            .await
            .unwrap()
            .len(),
        1,
        "ambiguous InstallDst error must retain b\"M/{{intent_id}}\""
    );
    assert!(
        s1.get_dir_meta(GetDirMetaReq {
            dir_ino: ov_target_ambig
        })
        .await
        .unwrap()
        .dir_meta
        .deleting,
        "ambiguous InstallDst error MUST NOT unfreeze ov_dir before [2u8] fence!"
    );
    let create_during_ambig = s1
        .create(CreateReq {
            parent: ov_target_ambig,
            name: "blocked_before_fence".into(),
            mode: 0o644,
            uid: 0,
            gid: 0,
            session_id: 9805,
            handle_id: 1,
            callback_endpoint: None,
            expected_size: None,
            alloc_view_id: 1,
        })
        .await
        .expect_err("create inside ov_ambig must remain blocked until freeze lease expires");
    assert!(matches!(create_during_ambig, ZulufsError::Busy(_)));
    // Expire & sweep the retained intent and manually unfreeze `ov_target_ambig` for clean state:
    let m_rows = srv
        .kv()
        .scan_prefix(s0.cfs().state_cf, PREFIX_RENAME_INTENT)
        .await
        .unwrap();
    let mut m_rec: RenameIntentRecord = zulufs_common::decode_compact(&m_rows[0].1).unwrap();
    m_rec.expires_at_ms = 1;
    s0.raft()
        .client_write(MetaRaftRequest {
            proposed_ts_ms: 1,
            payload: zulufs_common::encode_compact(&NamespaceCmd::RecordRenameIntent(m_rec))
                .unwrap(),
        })
        .await
        .unwrap();
    let _ = s0.sweep_expired_freezes_and_trash().await.unwrap();
    s1.unfreeze_partition(UnfreezePartitionReq {
        dir_ino: ov_target_ambig,
        expected_frozen_until_ms: None,
    })
    .await
    .unwrap();

    // (ii) Authoritative `InstallDst` error when `AbortRenameInstall` ALSO fails MUST NOT unfreeze,
    //      whereas when `AbortRenameInstall` succeeds (`[2u8]` durable), it immediately unfreezes!
    let ov_abort_test = s1
        .mkdir(MkdirReq {
            parent: rdst_s1,
            name: "ov_abort_test".into(),
            mode: 0o755,
            uid: 0,
            gid: 0,
        })
        .await
        .unwrap()
        .attr
        .inode_id;
    proxy.fail_install_dst_domain.store(true, Ordering::SeqCst);
    proxy.fail_abort_rename.store(true, Ordering::SeqCst);
    let _ = s0
        .rename(RenameReq {
            src_parent: InodeId::ROOT,
            src_name: "src_repl_dir".into(),
            dst_parent: rdst_s1,
            dst_name: "ov_abort_test".into(),
        })
        .await
        .unwrap_err();
    proxy.fail_abort_rename.store(false, Ordering::SeqCst);
    assert!(
        s1.get_dir_meta(GetDirMetaReq {
            dir_ino: ov_abort_test
        })
        .await
        .unwrap()
        .dir_meta
        .deleting,
        "failed AbortRenameInstall must NOT unfreeze ov_dir before [2u8] fence"
    );
    // Unfreeze `ov_abort_test`, sweep retained intent, then verify succeeding `AbortRenameInstall` DOES unfreeze!
    let m_rows2 = srv
        .kv()
        .scan_prefix(s0.cfs().state_cf, PREFIX_RENAME_INTENT)
        .await
        .unwrap();
    let mut m_rec2: RenameIntentRecord = zulufs_common::decode_compact(&m_rows2[0].1).unwrap();
    m_rec2.expires_at_ms = 1;
    s0.raft()
        .client_write(MetaRaftRequest {
            proposed_ts_ms: 1,
            payload: zulufs_common::encode_compact(&NamespaceCmd::RecordRenameIntent(m_rec2))
                .unwrap(),
        })
        .await
        .unwrap();
    let _ = s0.sweep_expired_freezes_and_trash().await.unwrap();
    s1.unfreeze_partition(UnfreezePartitionReq {
        dir_ino: ov_abort_test,
        expected_frozen_until_ms: None,
    })
    .await
    .unwrap();

    let _ = s0
        .rename(RenameReq {
            src_parent: InodeId::ROOT,
            src_name: "src_repl_dir".into(),
            dst_parent: rdst_s1,
            dst_name: "ov_abort_test".into(),
        })
        .await
        .unwrap_err();
    proxy.fail_install_dst_domain.store(false, Ordering::SeqCst);
    assert!(
        !s1.get_dir_meta(GetDirMetaReq {
            dir_ino: ov_abort_test
        })
        .await
        .unwrap()
        .dir_meta
        .deleting,
        "successful AbortRenameInstall ([2u8] persisted) must unfreeze ov_dir immediately"
    );

    // (iii) Concurrent `expected_ov_ino` swap right before `InstallDst`: coordinator fences old
    //       `intent_id`, unfreezes `ov_abort_test` (moved aside to `"swapped_aside_survivor"`),
    //       retries in bounded loop, freezes & overwrites the new directory, and returns `Ok(())`!
    proxy
        .swap_dst_once_parent
        .store(rdst_s1.as_raw(), Ordering::SeqCst);
    proxy.swap_dst_once_active.store(true, Ordering::SeqCst);
    s0.rename(RenameReq {
        src_parent: InodeId::ROOT,
        src_name: "src_repl_dir".into(),
        dst_parent: rdst_s1,
        dst_name: "ov_abort_test".into(),
    })
    .await
    .expect("concurrently swapped target directory must retry cleanly without leaking StaleHandle");
    assert_eq!(
        s1.lookup(LookupReq {
            parent: rdst_s1,
            name: "ov_abort_test".into(),
        })
        .await
        .unwrap()
        .attr
        .inode_id,
        src_repl
    );
    assert!(
        !s1.get_dir_meta(GetDirMetaReq {
            dir_ino: ov_abort_test
        })
        .await
        .unwrap()
        .dir_meta
        .deleting,
        "swapped-aside survivor directory must be unfrozen after retry"
    );

    // --- 2) Cross-shard intermediate ancestor cycle detection in single-shard `rename` ---
    // Build `ROOT -> anc_a (Shard 0) -> mid_s1 (born on Shard 1!) -> leaf_s0 (born on Shard 0!)`
    let anc_a = s0
        .mkdir(MkdirReq {
            parent: InodeId::ROOT,
            name: "cycle_anc_a".into(),
            mode: 0o755,
            uid: 0,
            gid: 0,
        })
        .await
        .unwrap()
        .attr
        .inode_id;
    let mid_s1 = s1
        .mkdir(MkdirReq {
            parent: rdst_s1,
            name: "mid_born_s1".into(),
            mode: 0o755,
            uid: 0,
            gid: 0,
        })
        .await
        .unwrap()
        .attr
        .inode_id;
    assert_eq!(mid_s1.home_shard(), HomeShardId(1));
    s1.rename(RenameReq {
        src_parent: rdst_s1,
        src_name: "mid_born_s1".into(),
        dst_parent: anc_a,
        dst_name: "mid_s1".into(),
    })
    .await
    .unwrap();
    let leaf_s0 = s0
        .mkdir(MkdirReq {
            parent: InodeId::ROOT,
            name: "leaf_born_s0".into(),
            mode: 0o755,
            uid: 0,
            gid: 0,
        })
        .await
        .unwrap()
        .attr
        .inode_id;
    assert_eq!(leaf_s0.home_shard(), HomeShardId(0));
    s0.rename(RenameReq {
        src_parent: InodeId::ROOT,
        src_name: "leaf_born_s0".into(),
        dst_parent: mid_s1,
        dst_name: "leaf_s0".into(),
    })
    .await
    .unwrap();

    // All 4 endpoints of `s0.rename(ROOT/"cycle_anc_a" -> leaf_s0/"boom")` live on `Shard 0`!
    // `apply_rename_with_state` MUST hit `cursor == mid_s1` (`home_shard == Shard 1 != Shard 0`),
    // fall back via `StaleDirPartitionEpoch` to the cross-shard coordinator, and reject the cycle!
    let mid_cycle_err = s0
        .rename(RenameReq {
            src_parent: InodeId::ROOT,
            src_name: "cycle_anc_a".into(),
            dst_parent: leaf_s0,
            dst_name: "boom".into(),
        })
        .await
        .expect_err("renaming anc_a into anc_a/mid_s1/leaf_s0/boom must be rejected as a cycle");
    assert!(matches!(mid_cycle_err, ZulufsError::InvalidArgument(_)));

    // And a valid non-cyclic directory rename into `leaf_s0` across `mid_s1` MUST succeed!
    let valid_sib = s0
        .mkdir(MkdirReq {
            parent: InodeId::ROOT,
            name: "valid_sib_s0".into(),
            mode: 0o755,
            uid: 0,
            gid: 0,
        })
        .await
        .unwrap()
        .attr
        .inode_id;
    s0.rename(RenameReq {
        src_parent: InodeId::ROOT,
        src_name: "valid_sib_s0".into(),
        dst_parent: leaf_s0,
        dst_name: "valid_child".into(),
    })
    .await
    .expect("non-cyclic rename into leaf_s0 with remote-home ancestor mid_s1 must succeed");
    assert_eq!(
        s0.get_dir_meta(GetDirMetaReq { dir_ino: valid_sib })
            .await
            .unwrap()
            .dir_meta
            .parent_ino,
        leaf_s0
    );

    // --- 3) `parent_gen` (`b"PG/"`) CAS (`A->B` vs `B->C` and `A->B->A` ABA) + durable `b"U/"`
    //        (`is_saga == false`) + `b"V/"` watermark pruning to zero + `b"PG/"` retirement ---
    let s2_host = s0
        .mkdir(MkdirReq {
            parent: InodeId::ROOT,
            name: "pg_s2_host".into(),
            mode: 0o755,
            uid: 0,
            gid: 0,
        })
        .await
        .unwrap()
        .attr
        .inode_id;
    s0.pre_shard_dir(PreShardDirReq {
        dir_ino: s2_host,
        shard_ids: vec![HomeShardId(2)],
    })
    .await
    .unwrap();
    let dir_a = s0
        .mkdir(MkdirReq {
            parent: InodeId::ROOT,
            name: "pg_dir_a".into(),
            mode: 0o755,
            uid: 0,
            gid: 0,
        })
        .await
        .unwrap()
        .attr
        .inode_id;
    let dir_b = rdst_s1;
    let dir_c = s0
        .mkdir(MkdirReq {
            parent: InodeId::ROOT,
            name: "pg_dir_c".into(),
            mode: 0o755,
            uid: 0,
            gid: 0,
        })
        .await
        .unwrap()
        .attr
        .inode_id;
    let dir_d = s2
        .mkdir(MkdirReq {
            parent: s2_host,
            name: "d_born_s2".into(),
            mode: 0o755,
            uid: 0,
            gid: 0,
        })
        .await
        .unwrap()
        .attr
        .inode_id;
    assert_eq!(dir_d.home_shard(), HomeShardId(2));

    // Move `dir_d` into `dir_a` (`s2_host -> dir_a`):
    s2.rename(RenameReq {
        src_parent: s2_host,
        src_name: "d_born_s2".into(),
        dst_parent: dir_a,
        dst_name: "d".into(),
    })
    .await
    .unwrap();
    let g_in_a = s2
        .get_dir_meta(GetDirMetaReq { dir_ino: dir_d })
        .await
        .unwrap();
    assert_eq!(g_in_a.dir_meta.parent_ino, dir_a);
    assert_eq!(g_in_a.parent_gen, 1);

    // 3a) Verify `ClearRenameIntent { stage_parent_update_outbox: true }` persists `UpdateDirParent`
    //     into `b"U/"` with `is_saga == false` (surviving failover/withheld foreground flush),
    //     and `run_outbox_delivery_pass()` delivers it and prunes `b"V/"` on `Shard 2` to `0`!
    let manual_intent_id: u64 = (1u64 << 47) | 980_111;
    let now_ms = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as u64;
    s0.raft()
        .client_write(MetaRaftRequest {
            proposed_ts_ms: now_ms,
            payload: zulufs_common::encode_compact(&NamespaceCmd::RecordRenameIntent(
                RenameIntentRecord {
                    intent_id: manual_intent_id,
                    src_parent: dir_a,
                    src_name: "d".into(),
                    src_partition_shard: HomeShardId(0),
                    dst_parent: dir_b,
                    dst_name: "d_in_b".into(),
                    dst_partition_shard: HomeShardId(1),
                    moved_inode: dir_d,
                    moved_file_type: FileType::Directory,
                    expires_at_ms: now_ms + 60_000,
                    observed_parent: Some(dir_a),
                    observed_parent_gen: Some(1),
                    locked_dirs: Vec::new(),
                },
            ))
            .unwrap(),
        })
        .await
        .unwrap();
    s1.cross_shard_rename_commit(CrossShardRenameCommitReq {
        action: CrossShardRenameAction::InstallDst {
            intent_id: manual_intent_id,
            dst_parent: dir_b,
            dst_name: "d_in_b".into(),
            entry: DirEntry {
                inode_id: dir_d,
                file_type: FileType::Directory,
                name: bytes::Bytes::from_static(b"d_in_b"),
            },
            overwritten_dir_freeze: None,
            dir_lock_expires_at_ms: None,
        },
    })
    .await
    .unwrap();
    s0.cross_shard_rename_commit(CrossShardRenameCommitReq {
        action: CrossShardRenameAction::RemoveSrc {
            intent_id: manual_intent_id,
            src_parent: dir_a,
            src_name: "d".into(),
            expected_inode: dir_d,
            dir_lock_expires_at_ms: None,
        },
    })
    .await
    .unwrap();
    s0.raft()
        .client_write(MetaRaftRequest {
            proposed_ts_ms: now_ms + 1,
            payload: zulufs_common::encode_compact(&NamespaceCmd::ClearRenameIntent {
                intent_id: manual_intent_id,
                stage_parent_update_outbox: true,
            })
            .unwrap(),
        })
        .await
        .unwrap();

    // Before outbox delivery pass: `b"M/"` is empty AND `b"U/"` holds `UpdateDirParent` (`is_saga == false`)!
    assert!(
        srv.kv()
            .scan_prefix(s0.cfs().state_cf, PREFIX_RENAME_INTENT)
            .await
            .unwrap()
            .is_empty()
    );
    let u_rows = srv
        .kv()
        .scan_prefix(s0.cfs().state_cf, PREFIX_OUTBOX)
        .await
        .unwrap();
    let upd_item = u_rows
        .iter()
        .filter_map(|(_k, v)| zulufs_common::decode_compact::<CrossShardOutboxItem>(v).ok())
        .find(|it| matches!(it.op, CrossShardOutboxOp::UpdateDirParent { dir_ino, .. } if dir_ino == dir_d))
        .expect("ClearRenameIntent must durably stage UpdateDirParent in b\"U/\"");
    assert_eq!(
        (upd_item.op_id >> 47) & 1,
        0,
        "staged UpdateDirParent op_id must use persisted outbox sequence (is_saga == false)"
    );

    // Deliver outbox on `Shard 0` -> `Shard 2` updates `(parent_ino = dir_b, parent_gen = 2)`,
    // `b"U/"` drains to `0`, and `b"V/"` on `Shard 2` prunes to `0`!
    let _ = s0.run_outbox_delivery_pass().await.unwrap();
    let _ = s0.run_outbox_delivery_pass().await.unwrap();
    assert!(
        srv.kv()
            .scan_prefix(s0.cfs().state_cf, PREFIX_OUTBOX)
            .await
            .unwrap()
            .is_empty(),
        "Shard 0 b\"U/\" must drain completely"
    );
    assert!(
        srv.kv()
            .scan_prefix(s2.cfs().state_cf, PREFIX_OUTBOX_DEDUP)
            .await
            .unwrap()
            .is_empty(),
        "Shard 2 b\"V/\" dedup keys must prune to 0 via monotonic sender-ACK watermark"
    );
    let g_in_b = s2
        .get_dir_meta(GetDirMetaReq { dir_ino: dir_d })
        .await
        .unwrap();
    assert_eq!(g_in_b.dir_meta.parent_ino, dir_b);
    assert_eq!(g_in_b.parent_gen, 2);

    // 3b) `A -> B -> A` ABA race & `A -> B` vs `B -> C` out-of-order `UpdateDirParent` CAS:
    // Move `B/d_in_b -> A/d` (`parent_gen = 3`), then verify a stale `A -> B` (`obs_gen = 1, obs_parent = A`)
    // is REJECTED even though `dm.parent_ino == dir_a == obs_parent`!
    s1.rename(RenameReq {
        src_parent: dir_b,
        src_name: "d_in_b".into(),
        dst_parent: dir_a,
        dst_name: "d".into(),
    })
    .await
    .unwrap();
    let g_aba = s2
        .get_dir_meta(GetDirMetaReq { dir_ino: dir_d })
        .await
        .unwrap();
    assert_eq!(g_aba.dir_meta.parent_ino, dir_a);
    assert_eq!(g_aba.parent_gen, 3);

    s2.apply_outbox_op(ApplyOutboxOpReq {
        item: CrossShardOutboxItem {
            op_id: (1u64 << 47) | 980_201,
            target_shard: HomeShardId(2),
            op: CrossShardOutboxOp::UpdateDirParent {
                dir_ino: dir_d,
                new_parent: dir_b,
                expected_old_parent: Some(dir_a),
                src_parent: Some(dir_a),
                observed_parent_gen: Some(1),
                lock_intent_id: None,
                dir_lock_expires_at_ms: None,
            },
        },
        sender_acked_watermark: None,
    })
    .await
    .unwrap();
    let after_stale_aba = s2
        .get_dir_meta(GetDirMetaReq { dir_ino: dir_d })
        .await
        .unwrap();
    assert_eq!(
        after_stale_aba.dir_meta.parent_ino, dir_a,
        "A->B->A ABA stale UpdateDirParent (obs_gen=1 < cur_gen=3) must NOT clobber parent_ino"
    );
    assert_eq!(after_stale_aba.parent_gen, 3);

    // Test pipelined `A -> B` (`obs_p = A, obs_g = 3`) vs `B -> A` (`src = B, new = A, obs_p = A, obs_g = 3`)
    // where `B -> A` arrives FIRST (bumping `gen` to `4` while keeping `parent_ino = A`) and delayed
    // `A -> B` arrives SECOND (must be rejected!):
    s2.apply_outbox_op(ApplyOutboxOpReq {
        item: CrossShardOutboxItem {
            op_id: (1u64 << 47) | 980_202,
            target_shard: HomeShardId(2),
            op: CrossShardOutboxOp::UpdateDirParent {
                dir_ino: dir_d,
                new_parent: dir_a,
                expected_old_parent: Some(dir_a),
                src_parent: Some(dir_b),
                observed_parent_gen: Some(3),
                lock_intent_id: None,
                dir_lock_expires_at_ms: None,
            },
        },
        sender_acked_watermark: None,
    })
    .await
    .unwrap();
    assert_eq!(
        s2.get_dir_meta(GetDirMetaReq { dir_ino: dir_d })
            .await
            .unwrap()
            .parent_gen,
        4,
        "B->A arriving first must still bump parent_gen from 3 to 4"
    );
    s2.apply_outbox_op(ApplyOutboxOpReq {
        item: CrossShardOutboxItem {
            op_id: (1u64 << 47) | 980_203,
            target_shard: HomeShardId(2),
            op: CrossShardOutboxOp::UpdateDirParent {
                dir_ino: dir_d,
                new_parent: dir_b,
                expected_old_parent: Some(dir_a),
                src_parent: Some(dir_a),
                observed_parent_gen: Some(3),
                lock_intent_id: None,
                dir_lock_expires_at_ms: None,
            },
        },
        sender_acked_watermark: None,
    })
    .await
    .unwrap();
    assert_eq!(
        s2.get_dir_meta(GetDirMetaReq { dir_ino: dir_d })
            .await
            .unwrap()
            .dir_meta
            .parent_ino,
        dir_a,
        "delayed A->B arriving after pipelined B->A must be fenced out by bumped parent_gen=4"
    );

    // Test pipelined `A -> B` (`obs_p = A, obs_g = 4`) vs `B -> C` (`src = B, new = C, obs_p = A, obs_g = 4`)
    // in BOTH orders:
    // Order 1: `A -> B` arrives first (`(B, gen=5)`), then `B -> C` arrives second -> converges to `(C, gen=6)`!
    s2.apply_outbox_op(ApplyOutboxOpReq {
        item: CrossShardOutboxItem {
            op_id: (1u64 << 47) | 980_204,
            target_shard: HomeShardId(2),
            op: CrossShardOutboxOp::UpdateDirParent {
                dir_ino: dir_d,
                new_parent: dir_b,
                expected_old_parent: Some(dir_a),
                src_parent: Some(dir_a),
                observed_parent_gen: Some(4),
                lock_intent_id: None,
                dir_lock_expires_at_ms: None,
            },
        },
        sender_acked_watermark: None,
    })
    .await
    .unwrap();
    s2.apply_outbox_op(ApplyOutboxOpReq {
        item: CrossShardOutboxItem {
            op_id: (1u64 << 47) | 980_205,
            target_shard: HomeShardId(2),
            op: CrossShardOutboxOp::UpdateDirParent {
                dir_ino: dir_d,
                new_parent: dir_c,
                expected_old_parent: Some(dir_a),
                src_parent: Some(dir_b),
                observed_parent_gen: Some(4),
                lock_intent_id: None,
                dir_lock_expires_at_ms: None,
            },
        },
        sender_acked_watermark: None,
    })
    .await
    .unwrap();
    let after_ab_bc = s2
        .get_dir_meta(GetDirMetaReq { dir_ino: dir_d })
        .await
        .unwrap();
    assert_eq!(after_ab_bc.dir_meta.parent_ino, dir_c);
    assert_eq!(after_ab_bc.parent_gen, 6);

    // Order 2: From `(C, gen=6)`, `C -> B` (`obs_p = C, obs_g = 6`) vs `B -> A` (`src = B, new = A, obs_p = C, obs_g = 6`):
    // `B -> A` arrives FIRST (`(A, gen=7)`), then delayed `C -> B` arrives SECOND -> stays `(A, gen=7)`!
    s2.apply_outbox_op(ApplyOutboxOpReq {
        item: CrossShardOutboxItem {
            op_id: (1u64 << 47) | 980_206,
            target_shard: HomeShardId(2),
            op: CrossShardOutboxOp::UpdateDirParent {
                dir_ino: dir_d,
                new_parent: dir_a,
                expected_old_parent: Some(dir_c),
                src_parent: Some(dir_b),
                observed_parent_gen: Some(6),
                lock_intent_id: None,
                dir_lock_expires_at_ms: None,
            },
        },
        sender_acked_watermark: None,
    })
    .await
    .unwrap();
    s2.apply_outbox_op(ApplyOutboxOpReq {
        item: CrossShardOutboxItem {
            op_id: (1u64 << 47) | 980_207,
            target_shard: HomeShardId(2),
            op: CrossShardOutboxOp::UpdateDirParent {
                dir_ino: dir_d,
                new_parent: dir_b,
                expected_old_parent: Some(dir_c),
                src_parent: Some(dir_c),
                observed_parent_gen: Some(6),
                lock_intent_id: None,
                dir_lock_expires_at_ms: None,
            },
        },
        sender_acked_watermark: None,
    })
    .await
    .unwrap();
    let after_ba_cb = s2
        .get_dir_meta(GetDirMetaReq { dir_ino: dir_d })
        .await
        .unwrap();
    assert_eq!(after_ba_cb.dir_meta.parent_ino, dir_a);
    assert_eq!(after_ba_cb.parent_gen, 7);

    // 3c) `rmdir(dir_a, "d")` retires `dir_d` and cleans up `b"PG/{dir_d}"` on `Shard 2`!
    assert!(
        srv.kv()
            .get(s2.cfs().state_cf, &encode_ino_key3(b"PG/", dir_d))
            .await
            .unwrap()
            .is_some()
    );
    s0.rmdir(RmdirReq {
        parent: dir_a,
        name: "d".into(),
    })
    .await
    .unwrap();
    let _ = s0.run_outbox_delivery_pass().await.unwrap();
    assert!(
        srv.kv()
            .get(s2.cfs().state_cf, &encode_ino_key3(b"PG/", dir_d))
            .await
            .unwrap()
            .is_none(),
        "retire_deleted_directory must delete b\"PG/{{dir_ino}}\""
    );
    assert!(
        srv.kv()
            .scan_prefix(s2.cfs().state_cf, PREFIX_DIR_PARENT_GEN)
            .await
            .unwrap()
            .iter()
            .all(|(k, _)| k.as_ref() != encode_ino_key3(b"PG/", dir_d))
    );

    proxy_tcp.shutdown();
    srv_s1.shutdown().await;
    srv.shutdown().await;
}

/// Regression covering:
/// 1. Shared `DirMeta.freeze_lease_expires_ms` hygiene across natural lease expiry:
///    - After an ambiguous `FreezeEmptyPartition` lease expires naturally without `unfreeze_partition`
///      (`dm.deleting == true && ts_ms >= dm.freeze_lease_expires_ms`), a subsequent `FreezeSubrange`
///      / `split_dir_subrange` MUST clear `dm.deleting = false` instead of resurrecting a whole-dir
///      `rmdir` freeze that blocks writes to the unfrozen lower hash subrange `[0..=32767]`.
///    - Conversely, `FreezeEmptyPartition` clears any expired `dm.frozen_subrange` so post-freeze
///      `split_in_flight` checks never spuriously abort `rmdir` / directory-overwrite `rename`.
/// 2. Concurrent `rmdir(dst_parent, dst_name)` retiring `ov_ino` between `NamespaceService::rename`'s
///    `existing_dst` lookup and `FreezeEmptyPartition`: `rename` retries `ov_attempt` and succeeds
///    instead of failing with spurious `EntryNotFound` (`ENOENT`).
/// 3. `NamespaceService::lookup_dentry` returning `Ok(LookupDentryResp { attr: None, .. })` (not
///    `Err(EntryNotFound)`) when a remote-home dentry's inode was retired concurrently.
/// 4. Non-home partition-shard `expected_partitions` epoch verification in `InstallDst`, plus
///    `NamespaceCmd::Rmdir` / `NamespaceService::rmdir` `StaleDirPartitionEpoch` fallback and
///    immediate `DropEmptyPartition` outbox flush on home-born `K >= 2` split directories.
/// 5. Directory-overwrite `rename` where `dst_part_shard != ov_ino.home_shard()` for an emptied
///    `K = 2` split target directory while an unrelated sibling subrange `[32768..=65535]` of
///    `dst_parent` is actively frozen (`FreezeSubrange`).
/// 6. `seal_and_atomic_rename` retry idempotency when `CloseFile` (`Step 2`) commits on remote
///    `tmp_ino.home_shard()` and `Step 3` (`rename`) hits a mid-flight `StaleDirPartitionEpoch`:
///    retrying with the now-closed `handle_id` succeeds with single quota charge and single
///    `data_generation` bump.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn shared_freeze_lease_resurrection_rmdir_fallback_lookup_race_and_seal_retry_idempotency() {
    use std::sync::atomic::AtomicBool;
    use zulufs_common::{
        DirectoryPartitionRange, FileType, FreezeEmptyPartitionReq, FreezeSubrangeReq,
        OverwrittenDirFreeze, RmdirReq, SealAndAtomicRenameReq,
    };
    use zulufs_kv::KvWriteBatch;
    use zulufs_meta::MetaRaftResponse;
    use zulufs_meta::namespace::types::encode_ino_key;

    let srv = start_manual_sweep_meta(&[0, 2], 0, 0).await;
    let s0 = srv.namespace_shard(HomeShardId(0)).unwrap();
    let s2 = srv.namespace_shard(HomeShardId(2)).unwrap();

    let srv_s1 = MetaServer::start(
        MetaServerConfig {
            node_id: 1,
            bind_addr: "127.0.0.1:0".into(),
            shards: vec![HomeShardId(1)],
            host_placement: false,
            placement_endpoints: vec![srv.endpoint().clone()],
            namespace: NamespaceConfig {
                home_shard: HomeShardId(1),
                session_grace_ms: 60_000,
                split_threshold: 0,
                trash_retention_ms: 0,
            },
            background_sweep_interval: Duration::from_secs(3600),
            ..MetaServerConfig::default()
        },
        Arc::new(MemoryEngine::new()),
    )
    .await
    .unwrap();
    let mut mem_s1 = BTreeMap::new();
    mem_s1.insert(1, srv_s1.endpoint().clone());
    srv_s1.initialize_cluster(mem_s1).await.unwrap();
    while !srv_s1.namespace_shard(HomeShardId(1)).unwrap().is_leader() {
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let s1 = srv_s1.namespace_shard(HomeShardId(1)).unwrap();

    struct ReviewEdgeProxy {
        fwd_tcp: Arc<zulufs_transport::TcpTransport>,
        real_ep: zulufs_transport::EndpointAddr,
        s1_ns: Arc<zulufs_meta::NamespaceService<MemoryEngine>>,
        rmdir_before_freeze_parent: AtomicU64,
        rmdir_before_freeze_name: parking_lot::Mutex<String>,
        rmdir_before_freeze_once: AtomicBool,
        stale_epoch_on_install_dst_once: AtomicBool,
    }
    impl zulufs_transport::RpcHandler for ReviewEdgeProxy {
        fn handle_rpc(
            &self,
            ctx: zulufs_transport::RpcContext,
            payload: bytes::Bytes,
        ) -> std::pin::Pin<
            Box<dyn std::future::Future<Output = zulufs_common::Result<bytes::Bytes>> + Send + '_>,
        > {
            Box::pin(async move {
                if ctx.header.op_code == zulufs_common::RpcOpCode::NsFreezeEmptyPartition as u16
                    && self.rmdir_before_freeze_once.swap(false, Ordering::SeqCst)
                {
                    let parent =
                        InodeId::from_raw(self.rmdir_before_freeze_parent.load(Ordering::SeqCst));
                    let name = self.rmdir_before_freeze_name.lock().clone();
                    // Concurrently retire `ov_ino` via `rmdir` right after coordinator resolved
                    // `existing_dst` and right before `NsFreezeEmptyPartition` executes!
                    self.s1_ns.rmdir(RmdirReq { parent, name }).await?;
                }
                if ctx.header.op_code == zulufs_common::RpcOpCode::NsCrossShardRenameCommit as u16 {
                    let req: CrossShardRenameCommitReq =
                        zulufs_common::decode_compact(strip_auth_envelope(&ctx.header, &payload))?;
                    if matches!(req.action, CrossShardRenameAction::InstallDst { .. })
                        && self
                            .stale_epoch_on_install_dst_once
                            .swap(false, Ordering::SeqCst)
                    {
                        return Err(ZulufsError::StaleDirPartitionEpoch {
                            expected: 99,
                            actual: 1,
                        });
                    }
                }
                self.fwd_tcp
                    .call_rpc_frame(&self.real_ep, ctx.header, payload, Duration::from_secs(3))
                    .await
            })
        }
    }

    let proxy_tcp = zulufs_transport::TcpTransport::new();
    let proxy = Arc::new(ReviewEdgeProxy {
        fwd_tcp: Arc::clone(&proxy_tcp),
        real_ep: srv_s1.endpoint().clone(),
        s1_ns: Arc::clone(s1),
        rmdir_before_freeze_parent: AtomicU64::new(0),
        rmdir_before_freeze_name: parking_lot::Mutex::new(String::new()),
        rmdir_before_freeze_once: AtomicBool::new(false),
        stale_epoch_on_install_dst_once: AtomicBool::new(false),
    });
    let proxy_ep = proxy_tcp
        .bind_and_serve("127.0.0.1:0", Arc::clone(&proxy) as _, None)
        .await
        .unwrap();
    srv.placement()
        .register_shard(zulufs_common::PlacementRegisterShardReq {
            shard_id: HomeShardId(1),
            endpoints: vec![proxy_ep.as_str().to_owned()],
        })
        .await
        .unwrap();

    let low_name = |prefix: &str| -> String {
        (0..2000u32)
            .map(|i| format!("{prefix}_{i}"))
            .find(|n| dir_name_hash16(n.as_bytes()) < 32_768)
            .unwrap()
    };
    let high_name = |prefix: &str| -> String {
        (0..2000u32)
            .map(|i| format!("{prefix}_{i}"))
            .find(|n| dir_name_hash16(n.as_bytes()) >= 32_768)
            .unwrap()
    };

    // --- 1) Expired `FreezeEmptyPartition` (`dm.deleting == true`) MUST NOT resurrect on `FreezeSubrange` ---
    let ov_survivor = s0
        .mkdir(MkdirReq {
            parent: InodeId::ROOT,
            name: "ov_survivor_split".into(),
            mode: 0o755,
            uid: 0,
            gid: 0,
        })
        .await
        .unwrap()
        .attr
        .inode_id;
    s0.freeze_empty_partition(FreezeEmptyPartitionReq {
        dir_ino: ov_survivor,
        lease_ms: 1_000,
        expected_partitions: Vec::new(),
    })
    .await
    .unwrap();
    assert!(
        s0.get_dir_meta(GetDirMetaReq {
            dir_ino: ov_survivor
        })
        .await
        .unwrap()
        .dir_meta
        .deleting
    );
    // Let the 1s `FreezeEmptyPartition` lease expire naturally WITHOUT calling `unfreeze_partition`!
    tokio::time::sleep(Duration::from_millis(1_060)).await;
    let l_pre = low_name("low_pre");
    let h_pre = high_name("high_pre");
    let _ = s0
        .create(CreateReq {
            parent: ov_survivor,
            name: l_pre,
            mode: 0o644,
            uid: 0,
            gid: 0,
            session_id: 9901,
            handle_id: 1,
            callback_endpoint: None,
            expected_size: None,
            alloc_view_id: 1,
        })
        .await
        .unwrap();
    let _ = s0
        .create(CreateReq {
            parent: ov_survivor,
            name: h_pre,
            mode: 0o644,
            uid: 0,
            gid: 0,
            session_id: 9902,
            handle_id: 1,
            callback_endpoint: None,
            expected_size: None,
            alloc_view_id: 1,
        })
        .await
        .unwrap();

    // Freeze upper half `[32768..=65535]` for 15s: MUST clear stale `dm.deleting = false` so writes
    // to the unfrozen lower half `[0..=32767]` SUCCEED and `split_dir_subrange` completes!
    s0.freeze_subrange(FreezeSubrangeReq {
        dir_ino: ov_survivor,
        freeze_start: 32_768,
        freeze_end: u16::MAX,
        dest_shard: HomeShardId(2),
        lease_ms: 15_000,
    })
    .await
    .unwrap();
    let after_subrange_dm = s0
        .get_dir_meta(GetDirMetaReq {
            dir_ino: ov_survivor,
        })
        .await
        .unwrap()
        .dir_meta;
    assert!(
        !after_subrange_dm.deleting,
        "FreezeSubrange must clear expired dm.deleting so narrow-range freeze does not become whole-dir Busy"
    );
    let l_during = low_name("low_during_split");
    s0.create(CreateReq {
        parent: ov_survivor,
        name: l_during,
        mode: 0o644,
        uid: 0,
        gid: 0,
        session_id: 9903,
        handle_id: 1,
        callback_endpoint: None,
        expected_size: None,
        alloc_view_id: 1,
    })
    .await
    .expect("foreground create in unfrozen lower subrange [0..=32767] must succeed during split");
    s0.split_dir_subrange(SplitDirSubrangeReq {
        dir_ino: ov_survivor,
        dest_shard: HomeShardId(2),
    })
    .await
    .expect("split_dir_subrange must resume and complete cleanly after expired deleting lease");

    // Mirror check: expired `dm.frozen_subrange` (after `b"W/"` is absent) is cleared by
    // `FreezeEmptyPartition` so `rmdir` does not trip `split_in_flight`!
    let mirror_dir = s0
        .mkdir(MkdirReq {
            parent: InodeId::ROOT,
            name: "mirror_expired_subrange".into(),
            mode: 0o755,
            uid: 0,
            gid: 0,
        })
        .await
        .unwrap()
        .attr
        .inode_id;
    s0.freeze_subrange(FreezeSubrangeReq {
        dir_ino: mirror_dir,
        freeze_start: 32_768,
        freeze_end: u16::MAX,
        dest_shard: HomeShardId(2),
        lease_ms: 500,
    })
    .await
    .unwrap();
    tokio::time::sleep(Duration::from_millis(560)).await;
    let mut wb = srv.kv().write_batch();
    wb.delete(s0.cfs().state_cf, &encode_ino_key(b"W/", mirror_dir));
    srv.kv().commit_batch(wb, true).await.unwrap();
    let mirror_f_dm = s0
        .get_dir_meta(GetDirMetaReq {
            dir_ino: mirror_dir,
        })
        .await
        .unwrap()
        .dir_meta;
    assert!(mirror_f_dm.frozen_subrange.is_some());
    s0.freeze_empty_partition(FreezeEmptyPartitionReq {
        dir_ino: mirror_dir,
        lease_ms: 2_000,
        expected_partitions: Vec::new(),
    })
    .await
    .unwrap();
    assert!(
        s0.get_dir_meta(GetDirMetaReq {
            dir_ino: mirror_dir
        })
        .await
        .unwrap()
        .dir_meta
        .frozen_subrange
        .is_none(),
        "FreezeEmptyPartition must clear expired dm.frozen_subrange"
    );
    s0.unfreeze_partition(zulufs_common::UnfreezePartitionReq {
        dir_ino: mirror_dir,
        expected_frozen_until_ms: None,
    })
    .await
    .unwrap();
    s0.rmdir(RmdirReq {
        parent: InodeId::ROOT,
        name: "mirror_expired_subrange".into(),
    })
    .await
    .unwrap();

    // --- 2) Concurrent `rmdir(dst_parent, dst_name)` retiring `ov_ino` before `FreezeEmptyPartition` ---
    let s1_host = s0
        .mkdir(MkdirReq {
            parent: InodeId::ROOT,
            name: "s1_host_race".into(),
            mode: 0o755,
            uid: 0,
            gid: 0,
        })
        .await
        .unwrap()
        .attr
        .inode_id;
    s0.pre_shard_dir(PreShardDirReq {
        dir_ino: s1_host,
        shard_ids: vec![HomeShardId(1)],
    })
    .await
    .unwrap();
    let _vanishing_ov = s1
        .mkdir(MkdirReq {
            parent: s1_host,
            name: "vanishing_ov".into(),
            mode: 0o755,
            uid: 0,
            gid: 0,
        })
        .await
        .unwrap()
        .attr
        .inode_id;
    let src_for_vanishing = s0
        .mkdir(MkdirReq {
            parent: InodeId::ROOT,
            name: "src_for_vanishing".into(),
            mode: 0o755,
            uid: 0,
            gid: 0,
        })
        .await
        .unwrap()
        .attr
        .inode_id;
    proxy
        .rmdir_before_freeze_parent
        .store(s1_host.as_raw(), Ordering::SeqCst);
    *proxy.rmdir_before_freeze_name.lock() = "vanishing_ov".into();
    proxy.rmdir_before_freeze_once.store(true, Ordering::SeqCst);
    s0.rename(RenameReq {
        src_parent: InodeId::ROOT,
        src_name: "src_for_vanishing".into(),
        dst_parent: s1_host,
        dst_name: "vanishing_ov".into(),
    })
    .await
    .expect("concurrent rmdir of target directory during rename pre-freeze must retry and succeed");
    assert_eq!(
        s1.lookup(LookupReq {
            parent: s1_host,
            name: "vanishing_ov".into(),
        })
        .await
        .unwrap()
        .attr
        .inode_id,
        src_for_vanishing
    );

    // --- 3) `lookup_dentry` on a remote-home dentry whose inode was retired concurrently ---
    let orphan_dentry_file = s1
        .create(CreateReq {
            parent: s1_host,
            name: "temp_born_s1.bin".into(),
            mode: 0o644,
            uid: 0,
            gid: 0,
            session_id: 9904,
            handle_id: 1,
            callback_endpoint: None,
            expected_size: None,
            alloc_view_id: 1,
        })
        .await
        .unwrap()
        .attr;
    s1.close_file(CloseFileReq {
        inode_id: orphan_dentry_file.inode_id,
        session_id: 9904,
        handle_id: 1,
        write: true,
        final_size: Some(0),
        observed_truncate_seq: orphan_dentry_file.truncate_seq,
    })
    .await
    .unwrap();
    s1.rename(RenameReq {
        src_parent: s1_host,
        src_name: "temp_born_s1.bin".into(),
        dst_parent: InodeId::ROOT,
        dst_name: "remote_on_s0.bin".into(),
    })
    .await
    .unwrap();
    // Simulate the mid-unlink race window where `I/{ino}` on `Shard 1` was already retired right
    // before `s0.lookup_dentry(ROOT, "remote_on_s0.bin")` sends `NsGetattr` to `Shard 1`:
    let mut wb_retire = srv_s1.kv().write_batch();
    wb_retire.delete(
        s1.cfs().state_cf,
        &encode_ino_key(b"I/", orphan_dentry_file.inode_id),
    );
    srv_s1.kv().commit_batch(wb_retire, true).await.unwrap();
    let ld_resp = s0
        .lookup_dentry(LookupReq {
            parent: InodeId::ROOT,
            name: "remote_on_s0.bin".into(),
        })
        .await
        .expect("lookup_dentry must return Ok(attr: None) on retired remote inode");
    assert!(ld_resp.attr.is_none());
    assert!(
        matches!(
            s0.lookup(LookupReq {
                parent: InodeId::ROOT,
                name: "remote_on_s0.bin".into(),
            })
            .await,
            Err(ZulufsError::EntryNotFound(_))
        ),
        "lookup() must still map attr == None to EntryNotFound"
    );
    s0.unlink(UnlinkReq {
        parent: InodeId::ROOT,
        name: "remote_on_s0.bin".into(),
    })
    .await
    .unwrap();

    // --- 4) `NamespaceCmd::Rmdir` split/remote-home `StaleDirPartitionEpoch` + immediate `K=2` flush
    //        + non-home partition-shard `InstallDst` `expected_partitions` epoch verification ---
    let k2_rmdir_dir = s0
        .mkdir(MkdirReq {
            parent: InodeId::ROOT,
            name: "k2_home_rmdir_dir".into(),
            mode: 0o755,
            uid: 0,
            gid: 0,
        })
        .await
        .unwrap()
        .attr
        .inode_id;
    s0.pre_shard_dir(PreShardDirReq {
        dir_ino: k2_rmdir_dir,
        shard_ids: vec![HomeShardId(0), HomeShardId(2)],
    })
    .await
    .unwrap();
    let now_ms = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as u64;
    let direct_rmdir_k2 = s0
        .raft()
        .client_write(MetaRaftRequest {
            proposed_ts_ms: now_ms,
            payload: zulufs_common::encode_compact(&NamespaceCmd::Rmdir(RmdirReq {
                parent: InodeId::ROOT,
                name: "k2_home_rmdir_dir".into(),
            }))
            .unwrap(),
        })
        .await
        .unwrap()
        .data;
    assert!(
        matches!(
            direct_rmdir_k2,
            MetaRaftResponse::Err(zulufs_common::WireRpcError::StaleDirPartitionEpoch { .. })
        ),
        "NamespaceCmd::Rmdir on empty split directory must return StaleDirPartitionEpoch (not DirectoryNotEmpty), got {:?}",
        direct_rmdir_k2
    );
    // `s0.rmdir` on home-born `K=2` split directory MUST flush `DropEmptyPartition` to `Shard 2` immediately!
    s0.rmdir(RmdirReq {
        parent: InodeId::ROOT,
        name: "k2_home_rmdir_dir".into(),
    })
    .await
    .unwrap();
    assert!(
        s2.get_dir_meta(GetDirMetaReq {
            dir_ino: k2_rmdir_dir
        })
        .await
        .is_err(),
        "home-born K=2 split rmdir must immediately flush DropEmptyPartition outbox to remote partition shards"
    );

    // --- 5) Edge Case 1: Directory-overwrite `rename` where `dst_part_shard != ov_ino.home_shard()`
    //        for an emptied `K = 2` split directory while an unrelated sibling subrange of `dst_parent`
    //        is actively frozen via `FreezeSubrange` (+ non-home `InstallDst` stale epoch check) ---
    let ov_s0_on_s1_name = low_name("ov_k2_in_low_range");
    let ov_s0_born = s0
        .mkdir(MkdirReq {
            parent: InodeId::ROOT,
            name: "ov_s0_born_tmp".into(),
            mode: 0o755,
            uid: 0,
            gid: 0,
        })
        .await
        .unwrap()
        .attr
        .inode_id;
    assert_eq!(ov_s0_born.home_shard(), HomeShardId(0));
    s0.pre_shard_dir(PreShardDirReq {
        dir_ino: ov_s0_born,
        shard_ids: vec![HomeShardId(1), HomeShardId(2)],
    })
    .await
    .unwrap();
    s0.rename(RenameReq {
        src_parent: InodeId::ROOT,
        src_name: "ov_s0_born_tmp".into(),
        dst_parent: s1_host,
        dst_name: ov_s0_on_s1_name.clone(),
    })
    .await
    .unwrap();

    // Non-home partition shard (`Shard 1`) `InstallDst` MUST reject stale `expected_partitions` epoch!
    s1.freeze_empty_partition(FreezeEmptyPartitionReq {
        dir_ino: ov_s0_born,
        lease_ms: 3_000,
        expected_partitions: Vec::new(),
    })
    .await
    .unwrap();
    let stale_nonhome_install = s1
        .cross_shard_rename_commit(CrossShardRenameCommitReq {
            action: CrossShardRenameAction::InstallDst {
                intent_id: (1u64 << 47) | 991_111,
                dst_parent: s1_host,
                dst_name: ov_s0_on_s1_name.clone(),
                entry: DirEntry {
                    inode_id: src_for_vanishing,
                    file_type: FileType::Directory,
                    name: bytes::Bytes::from(ov_s0_on_s1_name.clone()),
                },
                overwritten_dir_freeze: Some(OverwrittenDirFreeze {
                    ov_ino: ov_s0_born,
                    partition_shards: vec![HomeShardId(0), HomeShardId(1), HomeShardId(2)],
                    expected_partitions: vec![
                        DirectoryPartitionRange {
                            start_hash: 0,
                            end_hash: 32_767,
                            owner_shard: HomeShardId(1),
                            partition_epoch: 999, // Stale/mismatched epoch on non-home Shard 1!
                        },
                        DirectoryPartitionRange {
                            start_hash: 32_768,
                            end_hash: u16::MAX,
                            owner_shard: HomeShardId(2),
                            partition_epoch: 999,
                        },
                    ],
                    freeze_expires_at_ms: u64::MAX,
                }),
                dir_lock_expires_at_ms: None,
            },
        })
        .await
        .expect_err(
            "non-home partition shard InstallDst must reject mismatched expected_partitions",
        );
    assert!(matches!(
        stale_nonhome_install,
        ZulufsError::StaleDirPartitionEpoch { .. }
    ));
    s1.unfreeze_partition(zulufs_common::UnfreezePartitionReq {
        dir_ino: ov_s0_born,
        expected_frozen_until_ms: None,
    })
    .await
    .unwrap();

    // Freeze unrelated sibling subrange `[32_768..=65_535]` of `s1_host` on `Shard 1` while
    // `ov_s0_on_s1_name` lives in `[0..=32_767]`, and overwrite `ov_s0_born` (`home == Shard 0`,
    // partitions on `[Shard 1, Shard 2]`, hosted on `dst_part_shard == Shard 1 != Shard 0`)!
    s1.freeze_subrange(FreezeSubrangeReq {
        dir_ino: s1_host,
        freeze_start: 32_768,
        freeze_end: u16::MAX,
        dest_shard: HomeShardId(2),
        lease_ms: 10_000,
    })
    .await
    .unwrap();
    let repl_from_s2 = s2
        .mkdir(MkdirReq {
            parent: ov_survivor,
            name: high_name("repl_born_s2"),
            mode: 0o755,
            uid: 0,
            gid: 0,
        })
        .await
        .unwrap()
        .attr;
    let repl_s2_name = high_name("repl_born_s2");
    s2.rename(RenameReq {
        src_parent: ov_survivor,
        src_name: repl_s2_name,
        dst_parent: s1_host,
        dst_name: ov_s0_on_s1_name.clone(),
    })
    .await
    .expect("directory-overwrite rename into unfrozen lower subrange must succeed while upper sibling subrange is frozen");
    let _ = s1.run_outbox_delivery_pass().await.unwrap();
    let _ = s0.run_outbox_delivery_pass().await.unwrap();
    let _ = s2.run_outbox_delivery_pass().await.unwrap();
    assert_eq!(
        s1.lookup(LookupReq {
            parent: s1_host,
            name: ov_s0_on_s1_name,
        })
        .await
        .unwrap()
        .attr
        .inode_id,
        repl_from_s2.inode_id
    );
    assert!(
        s0.get_dir_meta(GetDirMetaReq {
            dir_ino: ov_s0_born
        })
        .await
        .is_err(),
        "ov_s0_born home shard (Shard 0) must be retired via DropEmptyPartition from dst_part_shard (Shard 1)"
    );
    assert!(
        s1.get_dir_meta(GetDirMetaReq {
            dir_ino: ov_s0_born
        })
        .await
        .is_err()
    );
    assert!(
        s2.get_dir_meta(GetDirMetaReq {
            dir_ino: ov_s0_born
        })
        .await
        .is_err()
    );

    // --- 6) Edge Case 2: `seal_and_atomic_rename` retry idempotency after `CloseFile` (`Step 2`)
    //        commits on remote `tmp_ino.home_shard()` and `Step 3` (`rename`) hits `StaleDirPartitionEpoch` ---
    let q_seal_retry = s0
        .mkdir(MkdirReq {
            parent: InodeId::ROOT,
            name: "q_seal_retry_idemp".into(),
            mode: 0o755,
            uid: 0,
            gid: 0,
        })
        .await
        .unwrap()
        .attr
        .inode_id;
    s0.set_dir_quota(SetDirQuotaReq {
        dir_ino: q_seal_retry,
        max_bytes: 5_000, // Tight quota: double-charging `4_000` bytes on retry would hit `EDQUOT` (`8_000 > 5_000`)!
        max_inodes: 16,
    })
    .await
    .unwrap();
    let s1_ckpt_dst = s0
        .mkdir(MkdirReq {
            parent: q_seal_retry,
            name: "s1_ckpt_dst".into(),
            mode: 0o755,
            uid: 0,
            gid: 0,
        })
        .await
        .unwrap()
        .attr
        .inode_id;
    s0.pre_shard_dir(PreShardDirReq {
        dir_ino: s1_ckpt_dst,
        shard_ids: vec![HomeShardId(1)],
    })
    .await
    .unwrap();
    let dst_low_ckpt = low_name("final_ckpt");
    let tmp_low_ckpt = low_name("tmp_ckpt");
    let remote_writer_tmp = s1
        .create(CreateReq {
            parent: s1_ckpt_dst,
            name: tmp_low_ckpt.clone(),
            mode: 0o644,
            uid: 0,
            gid: 0,
            session_id: 9905,
            handle_id: 77,
            callback_endpoint: None,
            expected_size: None,
            alloc_view_id: 1,
        })
        .await
        .unwrap()
        .attr;
    let init_gen = remote_writer_tmp.data_generation;

    // Attempt 1 on `s0`: `Step 2` (`NsCloseFile` on `Shard 1`) SUCCEEDS (charging `4_000` bytes and
    // bumping `data_generation` to `init_gen + 1`), then `Step 3` (`InstallDst` on `Shard 1`) hits
    // mid-flight `StaleDirPartitionEpoch`!
    proxy
        .stale_epoch_on_install_dst_once
        .store(true, Ordering::SeqCst);
    let seal_req = SealAndAtomicRenameReq {
        session_id: 9905,
        handle_id: 77,
        tmp_parent: s1_ckpt_dst,
        tmp_name: tmp_low_ckpt,
        dst_parent: s1_ckpt_dst,
        dst_name: dst_low_ckpt.clone(),
        final_size: 4_000,
        observed_truncate_seq: remote_writer_tmp.truncate_seq,
    };
    let mid_split_err = s0
        .seal_and_atomic_rename(seal_req.clone())
        .await
        .expect_err("injected mid-flight StaleDirPartitionEpoch in Step 3 rename");
    assert!(matches!(
        mid_split_err,
        ZulufsError::StaleDirPartitionEpoch { .. }
    ));

    // Attempt 2 (retry with the SAME now-closed `handle_id = 77` and `final_size = 4_000`):
    // MUST succeed idempotently without `EDQUOT` (no double `4_000`-byte charge) and without
    // double-bumping `data_generation`!
    let sealed_retry_attr = s0.seal_and_atomic_rename(seal_req).await.expect(
        "retrying seal_and_atomic_rename after Step-2 CloseFile commit must succeed idempotently",
    );
    assert_eq!(sealed_retry_attr.inode_id, remote_writer_tmp.inode_id);
    assert_eq!(sealed_retry_attr.size, 4_000);
    assert_eq!(
        sealed_retry_attr.data_generation,
        init_gen + 1,
        "idempotent CloseFile retry must bump data_generation exactly once"
    );
    assert_eq!(
        s1.lookup(LookupReq {
            parent: s1_ckpt_dst,
            name: dst_low_ckpt,
        })
        .await
        .unwrap()
        .attr
        .size,
        4_000
    );

    proxy_tcp.shutdown();
    srv_s1.shutdown().await;
    srv.shutdown().await;
}

/// Regression for Blocking 1:
/// 1. `--trash-hours > 0`: `/qdir` on `Shard 0` has a `DirQuota` and is split/pre-sharded onto
///    `Shard 1`. An open file `fh` on `Shard 1` is `unlink`ed into Trash (retaining
///    `InodeAttr.quota_root_ino = Some(qdir)`), and `/qdir` is deleted via `rmdir("/qdir")`.
///    Subsequent `SessionHeartbeat` (`reported_sizes`), `fsync` (`commit_write_barrier`),
///    `ftruncate` (`truncate`), and `close_file` on `fh` MUST succeed with zero `EDQUOT`, keep
///    `ClientSessionLease` healthy across `sweep_expired_sessions_once`, and leave ZERO zombie
///    `b"KL/"`, `b"KQ/"`, `b"KG/"`, `b"KR/"`, or `b"KRR/"` keys after `purge_trash`.
/// 2. A still-existing unquoted directory (`load_dir_quota == None`, `has_quota == false`) on
///    `Shard 0` mirrors home-shard no-op quota semantics on remote shards without looping on
///    `QUOTA_GRANT_NEEDED`, and a subsequent `SetDirQuota` on that directory advances
///    `quota_epoch`, recalls remote shards, and enforces bounded `EDQUOT` limits immediately.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn deleted_and_unquoted_remote_quota_grant_no_edquot_loop_healthy_lease_and_zero_zombie_keys()
{
    use zulufs_common::{RmdirReq, TruncateReq};
    use zulufs_meta::namespace::types::encode_u64_key;

    let kv = Arc::new(MemoryEngine::new());
    let shards = vec![HomeShardId(0), HomeShardId(1)];
    let cfg = MetaServerConfig {
        node_id: 1,
        bind_addr: "127.0.0.1:0".into(),
        shards: shards.clone(),
        namespace: NamespaceConfig {
            home_shard: HomeShardId(0),
            session_grace_ms: 1_200,
            split_threshold: 0,
            trash_retention_ms: 3_600_000,
        },
        background_sweep_interval: Duration::from_secs(3600),
        ..MetaServerConfig::default()
    };
    let srv = MetaServer::start(cfg, Arc::clone(&kv))
        .await
        .expect("start MetaServer");
    let mut members = BTreeMap::new();
    members.insert(1u64, srv.endpoint().clone());
    srv.initialize_cluster(members).await.unwrap();
    while !srv.placement().is_leader()
        || !srv.namespace_shard(HomeShardId(0)).unwrap().is_leader()
        || !srv.namespace_shard(HomeShardId(1)).unwrap().is_leader()
    {
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let s0 = srv.namespace_shard(HomeShardId(0)).unwrap();
    let s1 = srv.namespace_shard(HomeShardId(1)).unwrap();
    s0.bootstrap_root().await.unwrap();
    let ep = srv.endpoint().as_str().to_owned();
    for &sh in &shards {
        srv.placement()
            .register_shard(zulufs_common::PlacementRegisterShardReq {
                shard_id: sh,
                endpoints: vec![ep.clone()],
            })
            .await
            .unwrap();
    }

    // --- Part 1: Deleted quota root (`/qdir`) with open file in Trash on remote `Shard 1` ---
    let qdir = s0
        .mkdir(MkdirReq {
            parent: InodeId::ROOT,
            name: "qdir_deleted_grant".into(),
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
        max_bytes: 64_000,
        max_inodes: 16,
    })
    .await
    .unwrap();
    s0.pre_shard_dir(PreShardDirReq {
        dir_ino: qdir,
        shard_ids: vec![HomeShardId(1)],
    })
    .await
    .unwrap();

    // Create an untouched trashed sibling file `f_idle` (closed before `rmdir`) and an actively
    // written open file `f_open` (`session_id = 5150, handle_id = 1`) on `Shard 1`.
    let idle_attr = s1
        .create(CreateReq {
            parent: qdir,
            name: "idle_trashed.bin".into(),
            mode: 0o644,
            uid: 0,
            gid: 0,
            session_id: 5150,
            handle_id: 2,
            callback_endpoint: None,
            expected_size: None,
            alloc_view_id: 1,
        })
        .await
        .unwrap()
        .attr;
    s1.close_file(CloseFileReq {
        inode_id: idle_attr.inode_id,
        session_id: 5150,
        handle_id: 2,
        write: true,
        final_size: Some(2_048),
        observed_truncate_seq: idle_attr.truncate_seq,
    })
    .await
    .unwrap();
    s1.unlink(UnlinkReq {
        parent: qdir,
        name: "idle_trashed.bin".into(),
    })
    .await
    .unwrap();

    let open_attr = s1
        .create(CreateReq {
            parent: qdir,
            name: "open_trashed.bin".into(),
            mode: 0o644,
            uid: 0,
            gid: 0,
            session_id: 5150,
            handle_id: 1,
            callback_endpoint: None,
            expected_size: None,
            alloc_view_id: 1,
        })
        .await
        .unwrap()
        .attr;
    assert_eq!(open_attr.quota_root_ino, Some(qdir));

    // Unlink `open_trashed.bin` into Trash while `handle_id = 1` stays open, then `rmdir("/qdir")`!
    s1.unlink(UnlinkReq {
        parent: qdir,
        name: "open_trashed.bin".into(),
    })
    .await
    .unwrap();
    s0.rmdir(RmdirReq {
        parent: InodeId::ROOT,
        name: "qdir_deleted_grant".into(),
    })
    .await
    .unwrap();
    let _ = s0.run_outbox_delivery_pass().await.unwrap();
    let _ = s1.run_outbox_delivery_pass().await.unwrap();

    struct ClientCbStub;
    impl zulufs_transport::RpcHandler for ClientCbStub {
        fn handle_rpc(
            &self,
            ctx: zulufs_transport::RpcContext,
            payload: bytes::Bytes,
        ) -> std::pin::Pin<
            Box<dyn std::future::Future<Output = zulufs_common::Result<bytes::Bytes>> + Send + '_>,
        > {
            Box::pin(async move {
                if ctx.header.op_code == zulufs_common::RpcOpCode::ClientRevokeWriteBuffer as u16 {
                    let req: zulufs_common::RevokeWriteBufferReq =
                        zulufs_common::decode_compact(&payload)?;
                    let resp = zulufs_common::RevokeWriteBufferResp {
                        inode_id: req.inode_id,
                        flushed_size: 12_288,
                        observed_truncate_seq: 0,
                    };
                    Ok(bytes::Bytes::from(zulufs_common::encode_compact(&resp)?))
                } else {
                    let req: zulufs_common::FlushWriteBufferReq =
                        zulufs_common::decode_compact(&payload)?;
                    let resp = zulufs_common::FlushWriteBufferResp {
                        inode_id: req.inode_id,
                        flushed_size: 12_288,
                        observed_truncate_seq: 0,
                    };
                    Ok(bytes::Bytes::from(zulufs_common::encode_compact(&resp)?))
                }
            })
        }
    }
    let cb_tcp = zulufs_transport::TcpTransport::new();
    let cb_ep = cb_tcp
        .bind_and_serve("127.0.0.1:0", Arc::new(ClientCbStub), None)
        .await
        .unwrap();

    // 1) `SessionHeartbeat` reporting written size growth on `f_open` MUST succeed with zero
    //    `EDQUOT` and keep `session_id = 5150`'s `ClientSessionLease` alive past `session_grace_ms`!
    s1.session_heartbeat(SessionHeartbeatReq {
        session_id: 5150,
        heartbeat_seq: 1,
        callback_endpoint: Some(cb_ep.as_str().to_owned()),
        reported_sizes: vec![ReportedInodeSize {
            inode_id: open_attr.inode_id,
            size: 4_096,
            observed_truncate_seq: open_attr.truncate_seq,
        }],
    })
    .await
    .expect("SessionHeartbeat on unlinked open file after rmdir(qdir) must not hit EDQUOT");

    tokio::time::sleep(Duration::from_millis(700)).await;
    s1.session_heartbeat(SessionHeartbeatReq {
        session_id: 5150,
        heartbeat_seq: 2,
        callback_endpoint: None,
        reported_sizes: vec![ReportedInodeSize {
            inode_id: open_attr.inode_id,
            size: 8_192,
            observed_truncate_seq: open_attr.truncate_seq,
        }],
    })
    .await
    .expect("second SessionHeartbeat must renew lease cleanly");
    tokio::time::sleep(Duration::from_millis(700)).await;
    // Total elapsed `1,400 ms > session_grace_ms (1,200 ms)`, yet renewed `700 ms` ago:
    let evicted = s1.sweep_expired_sessions_once().await.unwrap();
    assert_eq!(
        evicted, 0,
        "ClientSessionLease must remain healthy and un-evicted"
    );
    assert!(
        kv.get(s1.cfs().state_cf, &encode_u64_key(b"Z/", 5150))
            .await
            .unwrap()
            .is_none(),
        "session 5150 must not have an eviction tombstone b\"Z/5150\""
    );

    // 2) `fsync` (`commit_write_barrier`), `ftruncate` (`truncate`), and `close_file` expanding size
    //    MUST all succeed with zero `EDQUOT`!
    let after_fsync = s1
        .commit_write_barrier(CommitWriteBarrierReq {
            inode_id: open_attr.inode_id,
            session_id: 5150,
            min_size: 12_288,
            observed_truncate_seq: open_attr.truncate_seq,
        })
        .await
        .expect("fsync after rmdir(qdir) must not fail with EDQUOT");
    assert_eq!(after_fsync.size, 12_288);

    let after_trunc = s1
        .truncate(TruncateReq {
            inode_id: open_attr.inode_id,
            new_size: 16_384,
        })
        .await
        .expect("ftruncate after rmdir(qdir) must not fail with EDQUOT");
    assert_eq!(after_trunc.size, 16_384);

    s1.close_file(CloseFileReq {
        inode_id: open_attr.inode_id,
        session_id: 5150,
        handle_id: 1,
        write: true,
        final_size: Some(20_480),
        observed_truncate_seq: after_trunc.truncate_seq,
    })
    .await
    .expect("close_file after rmdir(qdir) must not fail with EDQUOT");

    // 3) Purge all Trash entries on `Shard 1` and drain outboxes: ZERO zombie `KL/`, `KQ/`, `KG/`,
    //    `KR/`, or `KRR/` keys may remain on any shard!
    let trash_items = s1.list_trash().await.unwrap().items;
    assert_eq!(trash_items.len(), 2);
    s1.purge_trash(PurgeTrashReq {
        op_id: Some(trash_items[0].op_id),
    })
    .await
    .unwrap();
    s1.raft()
        .client_write(MetaRaftRequest {
            proposed_ts_ms: u64::MAX / 2,
            payload: zulufs_common::encode_compact(&NamespaceCmd::PurgeTrash(PurgeTrashReq {
                op_id: None,
            }))
            .unwrap(),
        })
        .await
        .unwrap();
    let _ = s1.run_outbox_delivery_pass().await.unwrap();
    let _ = s0.run_outbox_delivery_pass().await.unwrap();

    for (label, ns) in [("Shard 0", &s0), ("Shard 1", &s1)] {
        for prefix in [
            &b"KL/"[..],
            &b"KQ/"[..],
            &b"KG/"[..],
            &b"KR/"[..],
            &b"KRR/"[..],
        ] {
            let leaked = kv.scan_prefix(ns.cfs().state_cf, prefix).await.unwrap();
            assert!(
                leaked.is_empty(),
                "{label} leaked {} zombie key(s) under prefix {:?} after rmdir(qdir) + purge_trash",
                leaked.len(),
                std::str::from_utf8(prefix).unwrap_or("?")
            );
        }
    }

    // --- Part 2: Live unquoted directory (`has_quota == false`) followed by `SetDirQuota` ---
    let live_plain = s0
        .mkdir(MkdirReq {
            parent: InodeId::ROOT,
            name: "live_unquoted_then_quoted".into(),
            mode: 0o755,
            uid: 0,
            gid: 0,
        })
        .await
        .unwrap()
        .attr
        .inode_id;
    s0.pre_shard_dir(PreShardDirReq {
        dir_ino: live_plain,
        shard_ids: vec![HomeShardId(1)],
    })
    .await
    .unwrap();

    // Attach `quota_root_ino = Some(live_plain)` to `Shard 1`'s partition BEFORE any `SetDirQuota`
    // has been configured on `live_plain` (`load_dir_quota == None` on `Shard 0`), then execute
    // both `create` (+1 inode) and `commit_write_barrier` (+9,000 B) on `Shard 1`!
    s1.raft()
        .client_write(MetaRaftRequest {
            proposed_ts_ms: 1_000,
            payload: zulufs_common::encode_compact(&NamespaceCmd::ApplyOutboxOp(
                ApplyOutboxOpReq {
                    item: CrossShardOutboxItem {
                        op_id: (99u64 << 48) | 1,
                        target_shard: HomeShardId(1),
                        op: CrossShardOutboxOp::SetPartitionQuotaRoot {
                            dir_ino: live_plain,
                            quota_root_ino: Some(live_plain),
                        },
                    },
                    sender_acked_watermark: None,
                },
            ))
            .unwrap(),
        })
        .await
        .unwrap();
    let pre_file = s1
        .create(CreateReq {
            parent: live_plain,
            name: "pre_quota.bin".into(),
            mode: 0o644,
            uid: 0,
            gid: 0,
            session_id: 5151,
            handle_id: 1,
            callback_endpoint: None,
            expected_size: None,
            alloc_view_id: 1,
        })
        .await
        .expect("remote create on live unquoted directory must not loop on QUOTA_GRANT_NEEDED")
        .attr;

    // Expanding `pre_file` on `Shard 1` triggers `NsAcquireQuotaGrant` against `Shard 0` while
    // `load_dir_quota(live_plain) == None` (`has_quota == false, quota_epoch >= 1`): MUST succeed
    // cleanly without `QUOTA_GRANT_NEEDED` retry exhaustion!
    let pre_grown = s1
        .commit_write_barrier(CommitWriteBarrierReq {
            inode_id: pre_file.inode_id,
            session_id: 5151,
            min_size: 9_000,
            observed_truncate_seq: pre_file.truncate_seq,
        })
        .await
        .expect("remote write on live unquoted directory must mirror home no-op quota semantics");
    assert_eq!(pre_grown.size, 9_000);
    s1.close_file(CloseFileReq {
        inode_id: pre_file.inode_id,
        session_id: 5151,
        handle_id: 1,
        write: true,
        final_size: Some(9_000),
        observed_truncate_seq: pre_grown.truncate_seq,
    })
    .await
    .unwrap();
    let st_unquoted = s1
        .get_quota_grant_status(GetQuotaGrantStatusReq {
            quota_root_ino: live_plain,
        })
        .await
        .unwrap();
    assert!(st_unquoted.initialized);
    assert!(st_unquoted.quota_epoch >= 1);

    // Now configure `SetDirQuota(max_bytes = 6_000, max_inodes = 2)` on `live_plain`:
    // MUST bump `quota_epoch`, recall `Shard 1` out of `unquoted` mode, and strictly enforce
    // `max_inodes = 2` and `max_bytes = 6_000` on new `Shard 1` writes!
    s0.set_dir_quota(SetDirQuotaReq {
        dir_ino: live_plain,
        max_bytes: 6_000,
        max_inodes: 2,
    })
    .await
    .unwrap();
    let st_quoted = s1
        .get_quota_grant_status(GetQuotaGrantStatusReq {
            quota_root_ino: live_plain,
        })
        .await
        .unwrap();
    assert!(st_quoted.quota_epoch > st_unquoted.quota_epoch);

    let qf1 = s1
        .create(CreateReq {
            parent: live_plain,
            name: "post_q1.bin".into(),
            mode: 0o644,
            uid: 0,
            gid: 0,
            session_id: 5151,
            handle_id: 10,
            callback_endpoint: None,
            expected_size: None,
            alloc_view_id: 1,
        })
        .await
        .unwrap()
        .attr;
    s1.close_file(CloseFileReq {
        inode_id: qf1.inode_id,
        session_id: 5151,
        handle_id: 10,
        write: true,
        final_size: Some(4_000),
        observed_truncate_seq: qf1.truncate_seq,
    })
    .await
    .unwrap();

    let qf2 = s1
        .create(CreateReq {
            parent: live_plain,
            name: "post_q2.bin".into(),
            mode: 0o644,
            uid: 0,
            gid: 0,
            session_id: 5151,
            handle_id: 11,
            callback_endpoint: None,
            expected_size: None,
            alloc_view_id: 1,
        })
        .await
        .unwrap()
        .attr;
    let byte_overflow = s1
        .commit_write_barrier(CommitWriteBarrierReq {
            inode_id: qf2.inode_id,
            session_id: 5151,
            min_size: 3_000, // `4_000 + 3_000 = 7_000 > 6_000`
            observed_truncate_seq: qf2.truncate_seq,
        })
        .await
        .expect_err("SetDirQuota after unquoted grant must enforce bounded max_bytes on Shard 1");
    assert_eq!(byte_overflow.posix_error_kind(), PosixErrorKind::Edquot);

    let inode_overflow = s1
        .create(CreateReq {
            parent: live_plain,
            name: "post_q3.bin".into(),
            mode: 0o644,
            uid: 0,
            gid: 0,
            session_id: 5151,
            handle_id: 12,
            callback_endpoint: None,
            expected_size: None,
            alloc_view_id: 1,
        })
        .await
        .expect_err("SetDirQuota after unquoted grant must enforce bounded max_inodes on Shard 1");
    assert_eq!(inode_overflow.posix_error_kind(), PosixErrorKind::Edquot);

    // Issue 270 zero-delta `RecallQuotaGrant`s on `Shard 1` for `live_plain` to verify `b"KR/"`
    // recall dedup keys stay strictly FIFO-bounded (`<= 256`), then retire `live_plain` and verify
    // ZERO zombie `KL/`, `KQ/`, `KG/`, `KR/`, or `KRR/` keys remain!
    for r_idx in 0..270u64 {
        s1.recall_quota_grant(zulufs_common::RecallQuotaGrantReq {
            recall_id: (1u64 << 47) | (910_000 + r_idx),
            quota_root_ino: live_plain,
            expected_quota_epoch: st_quoted.quota_epoch,
            keep_max_bytes: u64::MAX,
            keep_max_inodes: u64::MAX,
            has_quota: true,
            max_bytes_unlimited: false,
            max_inodes_unlimited: false,
            unconfirmed_grants: Vec::new(),
            acked_recall_ids: Vec::new(),
        })
        .await
        .unwrap();
    }
    let kr_during_live = kv
        .scan_prefix(s1.cfs().state_cf, &b"KR/"[..])
        .await
        .unwrap();
    assert!(
        kr_during_live.len() <= 256,
        "steady-state zero-delta RecallQuotaGrant b\"KR/\" keys must be bounded <= 256, got {}",
        kr_during_live.len()
    );

    s1.close_file(CloseFileReq {
        inode_id: qf2.inode_id,
        session_id: 5151,
        handle_id: 11,
        write: true,
        final_size: Some(0),
        observed_truncate_seq: qf2.truncate_seq,
    })
    .await
    .unwrap();
    for fname in ["pre_quota.bin", "post_q1.bin", "post_q2.bin"] {
        s1.unlink(UnlinkReq {
            parent: live_plain,
            name: fname.into(),
        })
        .await
        .unwrap();
    }
    for item in s1.list_trash().await.unwrap().items {
        s1.purge_trash(PurgeTrashReq {
            op_id: Some(item.op_id),
        })
        .await
        .unwrap();
    }
    let _ = s1.run_outbox_delivery_pass().await.unwrap();
    s0.rmdir(RmdirReq {
        parent: InodeId::ROOT,
        name: "live_unquoted_then_quoted".into(),
    })
    .await
    .unwrap();
    let _ = s0.run_outbox_delivery_pass().await.unwrap();
    let _ = s1.run_outbox_delivery_pass().await.unwrap();

    for (label, ns) in [("Shard 0", &s0), ("Shard 1", &s1)] {
        for prefix in [
            &b"KL/"[..],
            &b"KQ/"[..],
            &b"KG/"[..],
            &b"KR/"[..],
            &b"KRR/"[..],
        ] {
            let leaked = kv.scan_prefix(ns.cfs().state_cf, prefix).await.unwrap();
            assert!(
                leaked.is_empty(),
                "{label} leaked {} zombie key(s) under prefix {:?} after live_plain rmdir + purge_trash",
                leaked.len(),
                std::str::from_utf8(prefix).unwrap_or("?")
            );
        }
    }

    // --- Part 3: Out-of-order race where `DropEmptyPartition` stays queued in `Shard 0`'s outbox
    //     while `Shard 1` holds non-zero `quota_epoch >= 3` + `b"KR/"` when `DetachDeletedQuotaRoot`
    //     arrives, followed later by delayed `DropEmptyPartition` delivery ---
    let qdir_race = s0
        .mkdir(MkdirReq {
            parent: InodeId::ROOT,
            name: "qdir_delayed_drop_race".into(),
            mode: 0o755,
            uid: 0,
            gid: 0,
        })
        .await
        .unwrap()
        .attr
        .inode_id;
    s0.set_dir_quota(SetDirQuotaReq {
        dir_ino: qdir_race,
        max_bytes: 32_000,
        max_inodes: 8,
    })
    .await
    .unwrap();
    let sub_race = s0
        .mkdir(MkdirReq {
            parent: qdir_race,
            name: "sub_race".into(),
            mode: 0o755,
            uid: 0,
            gid: 0,
        })
        .await
        .unwrap()
        .attr
        .inode_id;
    s0.pre_shard_dir(PreShardDirReq {
        dir_ino: sub_race,
        shard_ids: vec![HomeShardId(1)],
    })
    .await
    .unwrap();
    let race_open = s1
        .create(CreateReq {
            parent: sub_race,
            name: "race_open.bin".into(),
            mode: 0o644,
            uid: 0,
            gid: 0,
            session_id: 5152,
            handle_id: 1,
            callback_endpoint: Some(cb_ep.as_str().to_owned()),
            expected_size: None,
            alloc_view_id: 1,
        })
        .await
        .unwrap()
        .attr;
    // Re-apply `SetDirQuota` so `Shard 1` holds `b"KQ/{qdir_race}"` at `quota_epoch >= 3` with
    // `avail_bytes = 0` AND a persisted `b"KR/"` recall dedup key.
    s0.set_dir_quota(SetDirQuotaReq {
        dir_ino: qdir_race,
        max_bytes: 32_000,
        max_inodes: 8,
    })
    .await
    .unwrap();
    s1.unlink(UnlinkReq {
        parent: sub_race,
        name: "race_open.bin".into(),
    })
    .await
    .unwrap();
    s0.rmdir(RmdirReq {
        parent: qdir_race,
        name: "sub_race".into(),
    })
    .await
    .unwrap();
    let _ = s0.run_outbox_delivery_pass().await.unwrap();
    // Single-partition `rmdir(qdir_race)` commits on `Shard 0` and stages `DropEmptyPartition`
    // for child-grant holder `Shard 1` in `Shard 0`'s `b"U/"` WITHOUT synchronous outbox drain!
    s0.rmdir(RmdirReq {
        parent: InodeId::ROOT,
        name: "qdir_delayed_drop_race".into(),
    })
    .await
    .unwrap();
    let st_before_detach = s1
        .get_quota_grant_status(GetQuotaGrantStatusReq {
            quota_root_ino: qdir_race,
        })
        .await
        .unwrap();
    assert!(st_before_detach.initialized && st_before_detach.quota_epoch >= 3);

    let race_grown = s1
        .commit_write_barrier(CommitWriteBarrierReq {
            inode_id: race_open.inode_id,
            session_id: 5152,
            min_size: 4_096,
            observed_truncate_seq: race_open.truncate_seq,
        })
        .await
        .expect("DetachDeletedQuotaRoot must override non-zero remote quota_epoch before DropEmptyPartition arrives");
    assert_eq!(race_grown.size, 4_096);
    assert!(
        kv.get(
            s1.cfs().state_cf,
            &zulufs_meta::namespace::types::encode_ino_key3(b"KQ/", qdir_race)
        )
        .await
        .unwrap()
        .is_none(),
        "DetachDeletedQuotaRoot must immediately purge b\"KQ/{{qdir_race}}\""
    );
    // Now deliver the delayed `DropEmptyPartition` from `Shard 0`'s outbox, close, and purge Trash!
    let _ = s0.run_outbox_delivery_pass().await.unwrap();
    s1.close_file(CloseFileReq {
        inode_id: race_open.inode_id,
        session_id: 5152,
        handle_id: 1,
        write: true,
        final_size: Some(8_192),
        observed_truncate_seq: race_grown.truncate_seq,
    })
    .await
    .unwrap();
    for item in s1.list_trash().await.unwrap().items {
        s1.purge_trash(PurgeTrashReq {
            op_id: Some(item.op_id),
        })
        .await
        .unwrap();
    }
    let _ = s1.run_outbox_delivery_pass().await.unwrap();
    let _ = s0.run_outbox_delivery_pass().await.unwrap();

    // --- Part 4: Single `SessionHeartbeat` batch reporting size growth across `10` (`> 8`)
    //     distinct deleted remote quota roots (`qdir_batch_0..qdir_batch_9`) ---
    let mut batch_open_files = Vec::new();
    for b_idx in 0..10usize {
        let qd_name = format!("qdir_hb_batch_{b_idx}");
        let qd_ino = s0
            .mkdir(MkdirReq {
                parent: InodeId::ROOT,
                name: qd_name.clone(),
                mode: 0o755,
                uid: 0,
                gid: 0,
            })
            .await
            .unwrap()
            .attr
            .inode_id;
        s0.set_dir_quota(SetDirQuotaReq {
            dir_ino: qd_ino,
            max_bytes: 32_000,
            max_inodes: 8,
        })
        .await
        .unwrap();
        s0.pre_shard_dir(PreShardDirReq {
            dir_ino: qd_ino,
            shard_ids: vec![HomeShardId(1)],
        })
        .await
        .unwrap();
        let f_attr = s1
            .create(CreateReq {
                parent: qd_ino,
                name: format!("hb_open_{b_idx}.bin"),
                mode: 0o644,
                uid: 0,
                gid: 0,
                session_id: 5153,
                handle_id: (b_idx + 1) as u64,
                callback_endpoint: Some(cb_ep.as_str().to_owned()),
                expected_size: None,
                alloc_view_id: 1,
            })
            .await
            .unwrap()
            .attr;
        s1.unlink(UnlinkReq {
            parent: qd_ino,
            name: format!("hb_open_{b_idx}.bin"),
        })
        .await
        .unwrap();
        s0.rmdir(RmdirReq {
            parent: InodeId::ROOT,
            name: qd_name,
        })
        .await
        .unwrap();
        batch_open_files.push(f_attr);
    }
    let _ = s0.run_outbox_delivery_pass().await.unwrap();

    let batch_reports: Vec<ReportedInodeSize> = batch_open_files
        .iter()
        .map(|a| ReportedInodeSize {
            inode_id: a.inode_id,
            size: 4_096,
            observed_truncate_seq: a.truncate_seq,
        })
        .collect();
    s1.session_heartbeat(SessionHeartbeatReq {
        session_id: 5153,
        heartbeat_seq: 1,
        callback_endpoint: None,
        reported_sizes: batch_reports,
    })
    .await
    .expect(
        "SessionHeartbeat across 10 distinct deleted remote quota roots must not hit 8-attempt cap",
    );

    for (b_idx, a) in batch_open_files.iter().enumerate() {
        let ga = s1
            .getattr(GetattrReq {
                inode_id: a.inode_id,
            })
            .await
            .unwrap()
            .attr;
        assert_eq!(ga.size, 4_096);
        assert_eq!(ga.quota_root_ino, None);
        s1.close_file(CloseFileReq {
            inode_id: a.inode_id,
            session_id: 5153,
            handle_id: (b_idx + 1) as u64,
            write: true,
            final_size: Some(4_096),
            observed_truncate_seq: a.truncate_seq,
        })
        .await
        .unwrap();
    }
    for item in s1.list_trash().await.unwrap().items {
        s1.purge_trash(PurgeTrashReq {
            op_id: Some(item.op_id),
        })
        .await
        .unwrap();
    }
    let _ = s1.run_outbox_delivery_pass().await.unwrap();
    let _ = s0.run_outbox_delivery_pass().await.unwrap();

    for (label, ns) in [("Shard 0", &s0), ("Shard 1", &s1)] {
        for prefix in [
            &b"KL/"[..],
            &b"KQ/"[..],
            &b"KG/"[..],
            &b"KR/"[..],
            &b"KRR/"[..],
        ] {
            let leaked = kv.scan_prefix(ns.cfs().state_cf, prefix).await.unwrap();
            assert!(
                leaked.is_empty(),
                "{label} leaked {} zombie key(s) under prefix {:?} after Parts 3 & 4 cleanup",
                leaked.len(),
                std::str::from_utf8(prefix).unwrap_or("?")
            );
        }
    }

    cb_tcp.shutdown();
    srv.shutdown().await;
}

/// Regression for Important 2:
/// When a shard owns `K_local = 2` disjoint partitions (`P_1 = [0..=16383]`, `P_2 = [32768..=49151]`)
/// of a directory whose total `local_dentry_count >= split_threshold` while each individual
/// partition is below `split_threshold`, `split_backoff` MUST gate on the monotonic per-directory
/// positive mutation sequence rather than net `dm.local_dentry_count`:
/// 1. Sibling `unlink`s in `P_2` paired with `create` in `P_1` crossing `split_threshold` trigger
///    immediate auto-split even though net `local_dentry_count` decreased below the prior total.
/// 2. Intra-directory `rename` from `P_2` into `P_1` crossing `split_threshold` triggers immediate
///    auto-split even though net `local_dentry_count` changed by `0`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn multi_partition_split_backoff_not_suppressed_by_sibling_unlinks_or_intradir_renames() {
    let split_threshold = 6u64;
    let srv = start_manual_sweep_meta(&[0, 1], split_threshold, 0).await;
    let s0 = srv.namespace_shard(HomeShardId(0)).unwrap();
    let s1 = srv.namespace_shard(HomeShardId(1)).unwrap();

    // --- Case 1: `P_2` `unlink`s + `P_1` `create` crossing `split_threshold` ---
    let dir_mix = s0
        .mkdir(MkdirReq {
            parent: InodeId::ROOT,
            name: "multipart_unlink_create".into(),
            mode: 0o755,
            uid: 0,
            gid: 0,
        })
        .await
        .unwrap()
        .attr
        .inode_id;
    s0.pre_shard_dir(PreShardDirReq {
        dir_ino: dir_mix,
        shard_ids: vec![
            HomeShardId(0), // P_1: [0..=16383]
            HomeShardId(1), //      [16384..=32767]
            HomeShardId(0), // P_2: [32768..=49151]
            HomeShardId(1), //      [49152..=65535]
        ],
    })
    .await
    .unwrap();

    let mut p1_names = Vec::new();
    for i in 0..5usize {
        let name = find_name_in_range("mix_p1", 100, 16_000, i);
        s0.create(CreateReq {
            parent: dir_mix,
            name: name.clone(),
            mode: 0o644,
            uid: 0,
            gid: 0,
            session_id: 6101,
            handle_id: (i + 1) as u64,
            callback_endpoint: None,
            expected_size: None,
            alloc_view_id: 1,
        })
        .await
        .unwrap();
        p1_names.push(name);
    }
    let mut p2_names = Vec::new();
    for i in 0..4usize {
        let name = find_name_in_range("mix_p2", 33_000, 49_000, i);
        s0.create(CreateReq {
            parent: dir_mix,
            name: name.clone(),
            mode: 0o644,
            uid: 0,
            gid: 0,
            session_id: 6101,
            handle_id: (100 + i) as u64,
            callback_endpoint: None,
            expected_size: None,
            alloc_view_id: 1,
        })
        .await
        .unwrap();
        p2_names.push(name);
    }

    // Wait briefly for any background `notify` pass and ensure `split_backoff` is armed at
    // `(P_1 = 5, P_2 = 4, local_dentry_count = 9, needed_growth = 1)`.
    tokio::time::sleep(Duration::from_millis(40)).await;
    assert_eq!(s0.run_auto_split_pass().await.unwrap(), 0);
    assert_eq!(
        s0.get_dir_meta(GetDirMetaReq { dir_ino: dir_mix })
            .await
            .unwrap()
            .dir_meta
            .partitions
            .len(),
        4
    );

    // Unlink `3` entries from `P_2` (`local_dentry_count: 9 -> 6`), then create `1` entry in `P_1`
    // (`P_1: 5 -> 6 == split_threshold`, while `local_dentry_count = 7 < 9 + 1 = 10`!).
    for victim in p2_names.iter().take(3) {
        s0.unlink(UnlinkReq {
            parent: dir_mix,
            name: victim.clone(),
        })
        .await
        .unwrap();
    }
    let trigger_p1 = find_name_in_range("mix_p1", 100, 16_000, 5);
    s0.create(CreateReq {
        parent: dir_mix,
        name: trigger_p1.clone(),
        mode: 0o644,
        uid: 0,
        gid: 0,
        session_id: 6101,
        handle_id: 200,
        callback_endpoint: None,
        expected_size: None,
        alloc_view_id: 1,
    })
    .await
    .unwrap();
    p1_names.push(trigger_p1);

    let split_deadline = Instant::now() + Duration::from_secs(3);
    loop {
        let _ = s0.run_auto_split_pass().await.unwrap();
        let _ = s0.run_outbox_delivery_pass().await.unwrap();
        let dm = s0
            .get_dir_meta(GetDirMetaReq { dir_ino: dir_mix })
            .await
            .unwrap()
            .dir_meta;
        if dm.partitions.len() == 5 {
            break;
        }
        assert!(
            Instant::now() < split_deadline,
            "P_1 must immediately auto-split across threshold despite sibling P_2 unlinks (partitions={:?})",
            dm.partitions
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    // Verify all `6` `P_1` files + `1` remaining `P_2` file remain routable across Shard 0 & Shard 1.
    let lookup_deadline = Instant::now() + Duration::from_secs(3);
    for name in p1_names.iter().chain(p2_names.iter().skip(3)) {
        loop {
            let dm_cur = s0
                .get_dir_meta(GetDirMetaReq { dir_ino: dir_mix })
                .await
                .unwrap()
                .dir_meta;
            let owner = dm_cur
                .shard_for_hash16(dir_name_hash16(name.as_bytes()))
                .unwrap();
            let ns = if owner == HomeShardId(0) { &s0 } else { &s1 };
            match ns
                .lookup(LookupReq {
                    parent: dir_mix,
                    name: name.clone(),
                })
                .await
            {
                Ok(_) => break,
                Err(ZulufsError::StaleDirPartitionEpoch { .. })
                    if Instant::now() < lookup_deadline =>
                {
                    let _ = s0.run_outbox_delivery_pass().await.unwrap();
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
                Err(err) => panic!("all post-split dentries must resolve cleanly: {err:?}"),
            }
        }
    }

    // --- Case 2: Intra-directory `rename` from `P_2` into `P_1` (`new_cnt == prev`) ---
    let dir_ren = s0
        .mkdir(MkdirReq {
            parent: InodeId::ROOT,
            name: "multipart_intradir_rename".into(),
            mode: 0o755,
            uid: 0,
            gid: 0,
        })
        .await
        .unwrap()
        .attr
        .inode_id;
    s0.pre_shard_dir(PreShardDirReq {
        dir_ino: dir_ren,
        shard_ids: vec![
            HomeShardId(0), // P_1: [0..=16383]
            HomeShardId(1),
            HomeShardId(0), // P_2: [32768..=49151]
            HomeShardId(1),
        ],
    })
    .await
    .unwrap();

    for i in 0..5usize {
        s0.create(CreateReq {
            parent: dir_ren,
            name: find_name_in_range("ren_p1", 100, 16_000, i),
            mode: 0o644,
            uid: 0,
            gid: 0,
            session_id: 6102,
            handle_id: (i + 1) as u64,
            callback_endpoint: None,
            expected_size: None,
            alloc_view_id: 1,
        })
        .await
        .unwrap();
    }
    let mut ren_p2 = Vec::new();
    for i in 0..3usize {
        let name = find_name_in_range("ren_p2", 33_000, 49_000, i);
        s0.create(CreateReq {
            parent: dir_ren,
            name: name.clone(),
            mode: 0o644,
            uid: 0,
            gid: 0,
            session_id: 6102,
            handle_id: (100 + i) as u64,
            callback_endpoint: None,
            expected_size: None,
            alloc_view_id: 1,
        })
        .await
        .unwrap();
        ren_p2.push(name);
    }

    tokio::time::sleep(Duration::from_millis(40)).await;
    assert_eq!(s0.run_auto_split_pass().await.unwrap(), 0);

    // Move 1 entry within `dir_ren` from `P_2` (`[32768..=49151]`) into `P_1` (`[0..=16383]`):
    // `P_1` grows `5 -> 6 == split_threshold` while `dm.local_dentry_count` stays `8` (`delta = 0`)!
    let moved_into_p1 = find_name_in_range("ren_into_p1", 100, 16_000, 99);
    s0.rename(RenameReq {
        src_parent: dir_ren,
        src_name: ren_p2[0].clone(),
        dst_parent: dir_ren,
        dst_name: moved_into_p1.clone(),
    })
    .await
    .unwrap();

    let ren_deadline = Instant::now() + Duration::from_secs(3);
    loop {
        let _ = s0.run_auto_split_pass().await.unwrap();
        let _ = s0.run_outbox_delivery_pass().await.unwrap();
        let dm = s0
            .get_dir_meta(GetDirMetaReq { dir_ino: dir_ren })
            .await
            .unwrap()
            .dir_meta;
        if dm.partitions.len() == 5 {
            let owner = dm
                .shard_for_hash16(dir_name_hash16(moved_into_p1.as_bytes()))
                .unwrap();
            let ns = if owner == HomeShardId(0) { &s0 } else { &s1 };
            match ns
                .lookup(LookupReq {
                    parent: dir_ren,
                    name: moved_into_p1.clone(),
                })
                .await
            {
                Ok(_) => break,
                Err(ZulufsError::StaleDirPartitionEpoch { .. })
                    if Instant::now() < ren_deadline =>
                {
                    tokio::time::sleep(Duration::from_millis(20)).await;
                    continue;
                }
                Err(err) => panic!("renamed entry in split P_1 must resolve cleanly: {err:?}"),
            }
        }
        assert!(
            Instant::now() < ren_deadline,
            "intra-directory rename pushing P_1 to split_threshold must immediately auto-split"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    // --- Case 3: Snapshot reload (`reload_from_kv`) while `split_backoff` is armed, followed by
    //     `P_2` `unlink`s + `P_1` `create` crossing `split_threshold` ---
    let dir_snap = s0
        .mkdir(MkdirReq {
            parent: InodeId::ROOT,
            name: "multipart_reload_backoff".into(),
            mode: 0o755,
            uid: 0,
            gid: 0,
        })
        .await
        .unwrap()
        .attr
        .inode_id;
    s0.pre_shard_dir(PreShardDirReq {
        dir_ino: dir_snap,
        shard_ids: vec![
            HomeShardId(0), // P_1: [0..=16383]
            HomeShardId(1),
            HomeShardId(0), // P_2: [32768..=49151]
            HomeShardId(1),
        ],
    })
    .await
    .unwrap();
    for i in 0..5usize {
        s0.create(CreateReq {
            parent: dir_snap,
            name: find_name_in_range("snap_p1", 100, 16_000, i),
            mode: 0o644,
            uid: 0,
            gid: 0,
            session_id: 6103,
            handle_id: (i + 1) as u64,
            callback_endpoint: None,
            expected_size: None,
            alloc_view_id: 1,
        })
        .await
        .unwrap();
    }
    let mut snap_p2 = Vec::new();
    for i in 0..4usize {
        let name = find_name_in_range("snap_p2", 33_000, 49_000, i);
        s0.create(CreateReq {
            parent: dir_snap,
            name: name.clone(),
            mode: 0o644,
            uid: 0,
            gid: 0,
            session_id: 6103,
            handle_id: (100 + i) as u64,
            callback_endpoint: None,
            expected_size: None,
            alloc_view_id: 1,
        })
        .await
        .unwrap();
        snap_p2.push(name);
    }
    tokio::time::sleep(Duration::from_millis(40)).await;
    assert_eq!(s0.run_auto_split_pass().await.unwrap(), 0);

    // Simulate Raft snapshot installation (`reload_from_kv`), then re-arm or exercise mixed
    // `unlink` + `create` across `reload_gen`:
    zulufs_meta::GroupFsm::reload_from_kv(s0.fsm().as_ref(), srv.kv().as_ref(), s0.cfs())
        .await
        .unwrap();
    for victim in snap_p2.iter().take(3) {
        s0.unlink(UnlinkReq {
            parent: dir_snap,
            name: victim.clone(),
        })
        .await
        .unwrap();
    }
    s0.create(CreateReq {
        parent: dir_snap,
        name: find_name_in_range("snap_p1", 100, 16_000, 5),
        mode: 0o644,
        uid: 0,
        gid: 0,
        session_id: 6103,
        handle_id: 200,
        callback_endpoint: None,
        expected_size: None,
        alloc_view_id: 1,
    })
    .await
    .unwrap();

    let snap_deadline = Instant::now() + Duration::from_secs(3);
    loop {
        let _ = s0.run_auto_split_pass().await.unwrap();
        let _ = s0.run_outbox_delivery_pass().await.unwrap();
        let dm = s0
            .get_dir_meta(GetDirMetaReq { dir_ino: dir_snap })
            .await
            .unwrap()
            .dir_meta;
        if dm.partitions.len() == 5 {
            break;
        }
        assert!(
            Instant::now() < snap_deadline,
            "snapshot reload_from_kv must not leave stale SplitBackoffEntry suppressing P_1 split"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    srv.shutdown().await;
}

/// Regression for Minor–Important 3:
/// When `run_auto_split_pass` drains multiple hot directories `[d1, d2, d3]` from
/// `split_candidates` and transiently loses Raft leadership mid-pass (while processing `d1`),
/// EVERY remaining directory in `candidates` (`d1`, `d2`, AND `d3`) MUST be requeued rather than
/// breaking out after `d2` and silently dropping `d3`. Once the node regains leadership (with zero
/// new foreground writes to `d1`, `d2`, or `d3`), `run_auto_split_pass` splits all 3 directories.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn auto_split_pass_transient_leadership_loss_preserves_all_remaining_split_candidates() {
    use std::sync::atomic::AtomicBool;

    let p_srv = MetaServer::start(
        MetaServerConfig {
            node_id: 10,
            bind_addr: "127.0.0.1:0".into(),
            shards: Vec::new(),
            host_placement: true,
            background_sweep_interval: Duration::from_secs(3600),
            ..MetaServerConfig::default()
        },
        Arc::new(MemoryEngine::new()),
    )
    .await
    .unwrap();
    let mut p_members = BTreeMap::new();
    p_members.insert(10u64, p_srv.endpoint().clone());
    p_srv.initialize_cluster(p_members).await.unwrap();
    while !p_srv.placement().is_leader() {
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    let placement_eps = vec![p_srv.endpoint().clone()];
    let mk_s0_node = |nid: u64| {
        let peps = placement_eps.clone();
        async move {
            MetaServer::start(
                MetaServerConfig {
                    node_id: nid,
                    bind_addr: "127.0.0.1:0".into(),
                    shards: vec![HomeShardId(0)],
                    host_placement: false,
                    placement_endpoints: peps,
                    namespace: NamespaceConfig {
                        home_shard: HomeShardId(0),
                        session_grace_ms: 60_000,
                        split_threshold: 4,
                        trash_retention_ms: 0,
                    },
                    election_timeout_min_ms: 150,
                    election_timeout_max_ms: 300,
                    heartbeat_interval_ms: 50,
                    background_sweep_interval: Duration::from_secs(3600),
                    ..MetaServerConfig::default()
                },
                Arc::new(MemoryEngine::new()),
            )
            .await
            .unwrap()
        }
    };
    let n1 = mk_s0_node(1).await;
    let n2 = mk_s0_node(2).await;
    let n3 = mk_s0_node(3).await;
    let mut s0_members = BTreeMap::new();
    s0_members.insert(1u64, n1.endpoint().clone());
    s0_members.insert(2u64, n2.endpoint().clone());
    s0_members.insert(3u64, n3.endpoint().clone());
    n1.initialize_cluster(s0_members).await.unwrap();

    let s0_nodes = [Arc::clone(&n1), Arc::clone(&n2), Arc::clone(&n3)];
    let deadline = Instant::now() + Duration::from_secs(8);
    let leader_a_srv = loop {
        if let Some(l) = s0_nodes
            .iter()
            .find(|n| n.namespace_shard(HomeShardId(0)).unwrap().is_leader())
            .cloned()
        {
            break l;
        }
        assert!(
            Instant::now() < deadline,
            "Shard 0 leader election timed out"
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    };
    let follower_b_srv = s0_nodes
        .iter()
        .find(|n| n.node_id() != leader_a_srv.node_id())
        .cloned()
        .unwrap();
    let follower_c_srv = s0_nodes
        .iter()
        .find(|n| n.node_id() != leader_a_srv.node_id() && n.node_id() != follower_b_srv.node_id())
        .cloned()
        .unwrap();
    let leader_a = leader_a_srv.namespace_shard(HomeShardId(0)).unwrap();
    let follower_b = follower_b_srv.namespace_shard(HomeShardId(0)).unwrap();
    let follower_c = follower_c_srv.namespace_shard(HomeShardId(0)).unwrap();
    follower_c.raft().runtime_config().elect(false);

    leader_a.bootstrap_root().await.unwrap();
    p_srv
        .placement()
        .register_shard(zulufs_common::PlacementRegisterShardReq {
            shard_id: HomeShardId(0),
            endpoints: vec![
                n1.endpoint().as_str().to_owned(),
                n2.endpoint().as_str().to_owned(),
                n3.endpoint().as_str().to_owned(),
            ],
        })
        .await
        .unwrap();

    // Populate 3 hot directories `[d1, d2, d3]` (`4` entries each `>= split_threshold = 4`)
    // BEFORE registering `Shard 1` so all 3 directories sit queued in `leader_a`'s `split_candidates`.
    let mut hot_dirs = Vec::new();
    for d_idx in 0..3usize {
        let dir_ino = leader_a
            .mkdir(MkdirReq {
                parent: InodeId::ROOT,
                name: format!("stepdown_cand_{d_idx}"),
                mode: 0o755,
                uid: 0,
                gid: 0,
            })
            .await
            .unwrap()
            .attr
            .inode_id;
        for f_idx in 0..4usize {
            let fname = if f_idx < 2 {
                find_name_in_range(&format!("lo_{d_idx}"), 100, 30_000, f_idx)
            } else {
                find_name_in_range(&format!("hi_{d_idx}"), 35_000, 65_000, f_idx)
            };
            leader_a
                .create(CreateReq {
                    parent: dir_ino,
                    name: fname,
                    mode: 0o644,
                    uid: 0,
                    gid: 0,
                    session_id: 7200 + d_idx as u64,
                    handle_id: (f_idx + 1) as u64,
                    callback_endpoint: None,
                    expected_size: None,
                    alloc_view_id: 1,
                })
                .await
                .unwrap();
        }
        hot_dirs.push(dir_ino);
    }

    // Let the initial `notify` wake finish (`other_shards.is_empty()` requeues all 3 with 200ms retry).
    tokio::time::sleep(Duration::from_millis(260)).await;

    // Start `Shard 1` behind an RPC proxy that forces `leader_a` to lose Raft leadership to
    // `follower_b` mid-pass when `NsGetShardLoad` fires for the very first candidate (`d1`)!
    let srv_s1 = MetaServer::start(
        MetaServerConfig {
            node_id: 20,
            bind_addr: "127.0.0.1:0".into(),
            shards: vec![HomeShardId(1)],
            host_placement: false,
            placement_endpoints: placement_eps,
            namespace: NamespaceConfig {
                home_shard: HomeShardId(1),
                session_grace_ms: 60_000,
                split_threshold: 0,
                trash_retention_ms: 0,
            },
            background_sweep_interval: Duration::from_secs(3600),
            ..MetaServerConfig::default()
        },
        Arc::new(MemoryEngine::new()),
    )
    .await
    .unwrap();
    let mut s1_members = BTreeMap::new();
    s1_members.insert(20u64, srv_s1.endpoint().clone());
    srv_s1.initialize_cluster(s1_members).await.unwrap();
    while !srv_s1.namespace_shard(HomeShardId(1)).unwrap().is_leader() {
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    struct StepdownOnLoadProxy {
        fwd_tcp: Arc<zulufs_transport::TcpTransport>,
        real_ep: zulufs_transport::EndpointAddr,
        leader_a: Arc<zulufs_meta::NamespaceService<MemoryEngine>>,
        follower_b: Arc<zulufs_meta::NamespaceService<MemoryEngine>>,
        trigger_stepdown_once: AtomicBool,
    }
    impl zulufs_transport::RpcHandler for StepdownOnLoadProxy {
        fn handle_rpc(
            &self,
            ctx: zulufs_transport::RpcContext,
            payload: bytes::Bytes,
        ) -> std::pin::Pin<
            Box<dyn std::future::Future<Output = zulufs_common::Result<bytes::Bytes>> + Send + '_>,
        > {
            Box::pin(async move {
                if ctx.header.op_code == zulufs_common::RpcOpCode::NsGetShardLoad as u16
                    && self.trigger_stepdown_once.swap(false, Ordering::SeqCst)
                {
                    self.leader_a.raft().runtime_config().heartbeat(false);
                    self.leader_a.raft().runtime_config().elect(false);
                    tokio::time::sleep(Duration::from_millis(180)).await;
                    let _ = self.follower_b.raft().trigger().elect().await;
                    let step_deadline = Instant::now() + Duration::from_secs(5);
                    while self.leader_a.is_leader() || !self.follower_b.is_leader() {
                        assert!(
                            Instant::now() < step_deadline,
                            "timed out waiting for leader_a transient stepdown"
                        );
                        tokio::time::sleep(Duration::from_millis(15)).await;
                    }
                }
                self.fwd_tcp
                    .call_rpc_frame(&self.real_ep, ctx.header, payload, Duration::from_secs(3))
                    .await
            })
        }
    }

    let proxy_tcp = zulufs_transport::TcpTransport::new();
    let proxy = Arc::new(StepdownOnLoadProxy {
        fwd_tcp: Arc::clone(&proxy_tcp),
        real_ep: srv_s1.endpoint().clone(),
        leader_a: Arc::clone(leader_a),
        follower_b: Arc::clone(follower_b),
        trigger_stepdown_once: AtomicBool::new(true),
    });
    let proxy_ep = proxy_tcp
        .bind_and_serve("127.0.0.1:0", Arc::clone(&proxy) as _, None)
        .await
        .unwrap();
    p_srv
        .placement()
        .register_shard(zulufs_common::PlacementRegisterShardReq {
            shard_id: HomeShardId(1),
            endpoints: vec![proxy_ep.as_str().to_owned()],
        })
        .await
        .unwrap();

    // Run `leader_a.run_auto_split_pass()`: during `d1`, `leader_a` steps down, requeues `d1` on
    // `Err`, and MUST requeue BOTH `d2` AND `d3` via `if !self.is_leader() { ... continue; }`!
    let executed_during_stepdown = leader_a.run_auto_split_pass().await.unwrap();
    assert_eq!(executed_during_stepdown, 0);

    // Re-elect `leader_a` without issuing ANY new foreground writes to `d1`, `d2`, or `d3`!
    follower_b.raft().runtime_config().heartbeat(false);
    follower_b.raft().runtime_config().elect(false);
    leader_a.raft().runtime_config().heartbeat(true);
    leader_a.raft().runtime_config().elect(true);
    tokio::time::sleep(Duration::from_millis(180)).await;
    let _ = leader_a.raft().trigger().elect().await;
    let reelect_deadline = Instant::now() + Duration::from_secs(5);
    while !leader_a.is_leader() {
        assert!(
            Instant::now() < reelect_deadline,
            "timed out waiting for leader_a re-election"
        );
        tokio::time::sleep(Duration::from_millis(15)).await;
    }

    let executed_after_reelect = leader_a.run_auto_split_pass().await.unwrap();
    assert_eq!(
        executed_after_reelect, 3,
        "all 3 queued split_candidates [d1, d2, d3] must survive transient leadership loss and split"
    );
    let _ = leader_a.run_outbox_delivery_pass().await.unwrap();
    for &dir_ino in &hot_dirs {
        let dm = leader_a
            .get_dir_meta(GetDirMetaReq { dir_ino })
            .await
            .unwrap()
            .dir_meta;
        assert_eq!(
            dm.partitions.len(),
            2,
            "directory {dir_ino:?} must be half-split across Shard 0 and Shard 1"
        );
    }

    proxy_tcp.shutdown();
    srv_s1.shutdown().await;
    for n in s0_nodes {
        n.shutdown().await;
    }
    p_srv.shutdown().await;
}

/// Verifies over real `TcpTransport` across 3 independent `MetaServer` shards (`Shard 0`, `Shard 1`,
/// `Shard 2`) fronted by counting/fault-injecting RPC proxies:
/// 1. `QuotaTrashSummary::verified_nlink` eliminates `100%` of `NsGetattr` RPCs for entries trashed
///    on their own `home_shard`, `home == self_shard` resolves locally with `0` `NsGetattr` RPCs,
///    and remote-home items (`verified_nlink == None && home != self_shard`) issue `NsGetattr`
///    strictly lazily up to the FIFO deficit frontier (`0` eager `NsGetattr`s for items behind it).
/// 2. `NsListQuotaTrash` cursor pagination (`after: Option<(u64, u64)>`, `limit <= 2,048`) evicts
///    `> 2,048` trashed items over real `TcpTransport`, groups `2`-hardlink files split across
///    Page 1 (`#0`) and Page 2 (`#2,056`) via `pending_hardlinks`, survives a 1-shot transient
///    Page-2 RPC error, and NEVER discards Page-1 items even when Page 2 fails permanently!
#[tokio::test]
async fn paginated_quota_trash_over_tcp_lazy_getattr_cross_page_hardlinks_and_page2_fault_resilience()
 {
    use std::sync::atomic::AtomicBool;
    use zulufs_common::{ListQuotaTrashReq, MAX_QUOTA_TRASH_PAGE_LIMIT};

    let srv_s0 = start_manual_sweep_meta(&[0], 0, 24 * 3_600_000).await;
    let s0 = srv_s0.namespace_shard(HomeShardId(0)).unwrap();

    let srv_s1 = MetaServer::start(
        MetaServerConfig {
            node_id: 1,
            bind_addr: "127.0.0.1:0".into(),
            shards: vec![HomeShardId(1)],
            host_placement: false,
            placement_endpoints: vec![srv_s0.endpoint().clone()],
            namespace: NamespaceConfig {
                home_shard: HomeShardId(1),
                session_grace_ms: 60_000,
                split_threshold: 0,
                trash_retention_ms: 24 * 3_600_000,
            },
            background_sweep_interval: Duration::from_secs(3600),
            ..MetaServerConfig::default()
        },
        Arc::new(MemoryEngine::new()),
    )
    .await
    .unwrap();
    let mut mem_s1 = BTreeMap::new();
    mem_s1.insert(1, srv_s1.endpoint().clone());
    srv_s1.initialize_cluster(mem_s1).await.unwrap();
    while !srv_s1.namespace_shard(HomeShardId(1)).unwrap().is_leader() {
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let s1 = srv_s1.namespace_shard(HomeShardId(1)).unwrap();

    let srv_s2 = MetaServer::start(
        MetaServerConfig {
            node_id: 1,
            bind_addr: "127.0.0.1:0".into(),
            shards: vec![HomeShardId(2)],
            host_placement: false,
            placement_endpoints: vec![srv_s0.endpoint().clone()],
            namespace: NamespaceConfig {
                home_shard: HomeShardId(2),
                session_grace_ms: 60_000,
                split_threshold: 0,
                trash_retention_ms: 24 * 3_600_000,
            },
            background_sweep_interval: Duration::from_secs(3600),
            ..MetaServerConfig::default()
        },
        Arc::new(MemoryEngine::new()),
    )
    .await
    .unwrap();
    let mut mem_s2 = BTreeMap::new();
    mem_s2.insert(1, srv_s2.endpoint().clone());
    srv_s2.initialize_cluster(mem_s2).await.unwrap();
    while !srv_s2.namespace_shard(HomeShardId(2)).unwrap().is_leader() {
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let s2 = srv_s2.namespace_shard(HomeShardId(2)).unwrap();

    struct PaginatedTrashCountingProxy {
        fwd_tcp: Arc<zulufs_transport::TcpTransport>,
        real_ep: zulufs_transport::EndpointAddr,
        shard_ns: Arc<zulufs_meta::NamespaceService<MemoryEngine>>,
        ns_getattr_calls: AtomicU64,
        list_page1_calls: AtomicU64,
        list_page2_plus_calls: AtomicU64,
        max_seen_limit: AtomicU64,
        fail_page2_once: AtomicBool,
        fail_page2_always: AtomicBool,
        purge_on_page2_op_ids: parking_lot::Mutex<Vec<u64>>,
    }
    impl zulufs_transport::RpcHandler for PaginatedTrashCountingProxy {
        fn handle_rpc(
            &self,
            ctx: zulufs_transport::RpcContext,
            payload: bytes::Bytes,
        ) -> std::pin::Pin<
            Box<dyn std::future::Future<Output = zulufs_common::Result<bytes::Bytes>> + Send + '_>,
        > {
            Box::pin(async move {
                let op = ctx.header.op_code;
                if op == zulufs_common::RpcOpCode::NsGetattr as u16 {
                    self.ns_getattr_calls.fetch_add(1, Ordering::SeqCst);
                } else if op == zulufs_common::RpcOpCode::NsListQuotaTrash as u16 {
                    let req: ListQuotaTrashReq =
                        zulufs_common::decode_compact(strip_auth_envelope(&ctx.header, &payload))
                            .expect("decode ListQuotaTrashReq");
                    self.max_seen_limit
                        .fetch_max(req.limit as u64, Ordering::SeqCst);
                    assert!(
                        req.limit <= MAX_QUOTA_TRASH_PAGE_LIMIT,
                        "NsListQuotaTrash limit {} exceeded MAX_QUOTA_TRASH_PAGE_LIMIT ({})",
                        req.limit,
                        MAX_QUOTA_TRASH_PAGE_LIMIT
                    );
                    if req.after.is_some() {
                        self.list_page2_plus_calls.fetch_add(1, Ordering::SeqCst);
                        let ops_to_purge: Vec<u64> =
                            std::mem::take(&mut *self.purge_on_page2_op_ids.lock());
                        for pid in ops_to_purge {
                            let _ = self
                                .shard_ns
                                .purge_trash(PurgeTrashReq { op_id: Some(pid) })
                                .await;
                        }
                        if self.fail_page2_always.load(Ordering::SeqCst)
                            || self.fail_page2_once.swap(false, Ordering::SeqCst)
                        {
                            return Err(ZulufsError::Busy(
                                "injected transient NsListQuotaTrash page-2 error".into(),
                            ));
                        }
                    } else {
                        self.list_page1_calls.fetch_add(1, Ordering::SeqCst);
                    }
                }
                self.fwd_tcp
                    .call_rpc_frame(&self.real_ep, ctx.header, payload, Duration::from_secs(5))
                    .await
            })
        }
    }

    let proxy_tcp = zulufs_transport::TcpTransport::new();
    let proxy_s1 = Arc::new(PaginatedTrashCountingProxy {
        fwd_tcp: Arc::clone(&proxy_tcp),
        real_ep: srv_s1.endpoint().clone(),
        shard_ns: Arc::clone(s1),
        ns_getattr_calls: AtomicU64::new(0),
        list_page1_calls: AtomicU64::new(0),
        list_page2_plus_calls: AtomicU64::new(0),
        max_seen_limit: AtomicU64::new(0),
        fail_page2_once: AtomicBool::new(false),
        fail_page2_always: AtomicBool::new(false),
        purge_on_page2_op_ids: parking_lot::Mutex::new(Vec::new()),
    });
    let proxy_s1_ep = proxy_tcp
        .bind_and_serve("127.0.0.1:0", Arc::clone(&proxy_s1) as _, None)
        .await
        .unwrap();
    let proxy_s2 = Arc::new(PaginatedTrashCountingProxy {
        fwd_tcp: Arc::clone(&proxy_tcp),
        real_ep: srv_s2.endpoint().clone(),
        shard_ns: Arc::clone(s2),
        ns_getattr_calls: AtomicU64::new(0),
        list_page1_calls: AtomicU64::new(0),
        list_page2_plus_calls: AtomicU64::new(0),
        max_seen_limit: AtomicU64::new(0),
        fail_page2_once: AtomicBool::new(false),
        fail_page2_always: AtomicBool::new(false),
        purge_on_page2_op_ids: parking_lot::Mutex::new(Vec::new()),
    });
    let proxy_s2_ep = proxy_tcp
        .bind_and_serve("127.0.0.1:0", Arc::clone(&proxy_s2) as _, None)
        .await
        .unwrap();

    for (sh, ep) in [
        (HomeShardId(1), proxy_s1_ep.as_str().to_owned()),
        (HomeShardId(2), proxy_s2_ep.as_str().to_owned()),
    ] {
        srv_s0
            .placement()
            .register_shard(zulufs_common::PlacementRegisterShardReq {
                shard_id: sh,
                endpoints: vec![ep],
            })
            .await
            .unwrap();
    }

    // -------------------------------------------------------------------------
    // Part A: Zero redundant / lazy `NsGetattr` verification
    // -------------------------------------------------------------------------
    let qdir_lazy = s0
        .mkdir(MkdirReq {
            parent: InodeId::ROOT,
            name: "qdir_lazy_getattr".into(),
            mode: 0o755,
            uid: 0,
            gid: 0,
        })
        .await
        .unwrap()
        .attr
        .inode_id;
    // Split `[0x0000..=0x7FFF]` (Shard 0), `[0x8000..=0xBFFF]` (Shard 1), `[0xC000..=0xFFFF]` (Shard 2).
    s0.split_dir_subrange(SplitDirSubrangeReq {
        dir_ino: qdir_lazy,
        dest_shard: HomeShardId(1),
    })
    .await
    .unwrap();
    s1.split_dir_subrange(SplitDirSubrangeReq {
        dir_ino: qdir_lazy,
        dest_shard: HomeShardId(2),
    })
    .await
    .unwrap();
    s0.set_dir_quota(SetDirQuotaReq {
        dir_ino: qdir_lazy,
        max_bytes: 20_000,
        max_inodes: 128,
    })
    .await
    .unwrap();
    let _ = s0.run_outbox_delivery_pass().await.unwrap();

    // Helper creating an inode on `born_ns` (`born_range`), moving/unlinking it on `Shard 1` so the
    // `TrashRecord` lives on `Shard 1` while `inode_id.home_shard() == born_shard`.
    let create_and_trash_on_s1 = |born_ns: Arc<zulufs_meta::NamespaceService<MemoryEngine>>,
                                  born_lo: u16,
                                  born_hi: u16,
                                  tag: usize,
                                  bytes: u64,
                                  sess: u64| {
        let s1 = Arc::clone(s1);
        async move {
            let born_nm = find_name_in_range("lazy_born", born_lo, born_hi, tag);
            let a = born_ns
                .create(CreateReq {
                    parent: qdir_lazy,
                    name: born_nm.clone(),
                    mode: 0o644,
                    uid: 0,
                    gid: 0,
                    session_id: sess,
                    handle_id: 1,
                    callback_endpoint: None,
                    expected_size: None,
                    alloc_view_id: 1,
                })
                .await
                .unwrap()
                .attr;
            born_ns
                .commit_write_barrier(CommitWriteBarrierReq {
                    inode_id: a.inode_id,
                    session_id: sess,
                    min_size: bytes,
                    observed_truncate_seq: a.truncate_seq,
                })
                .await
                .unwrap();
            born_ns
                .close_file(CloseFileReq {
                    inode_id: a.inode_id,
                    session_id: sess,
                    handle_id: 1,
                    write: true,
                    final_size: None,
                    observed_truncate_seq: a.truncate_seq,
                })
                .await
                .unwrap();
            if born_ns.fsm().config().home_shard != HomeShardId(1) {
                let s1_nm = find_name_in_range("lazy_on_s1", 0x8000, 0xBFFF, tag);
                born_ns
                    .link(LinkReq {
                        inode_id: a.inode_id,
                        new_parent: qdir_lazy,
                        new_name: s1_nm.clone(),
                    })
                    .await
                    .unwrap();
                born_ns
                    .unlink(UnlinkReq {
                        parent: qdir_lazy,
                        name: born_nm,
                    })
                    .await
                    .unwrap();
                let born_op = born_ns
                    .list_trash()
                    .await
                    .unwrap()
                    .items
                    .into_iter()
                    .find(|r| r.inode_id == a.inode_id)
                    .unwrap()
                    .op_id;
                born_ns
                    .purge_trash(PurgeTrashReq {
                        op_id: Some(born_op),
                    })
                    .await
                    .unwrap();
                s1.unlink(UnlinkReq {
                    parent: qdir_lazy,
                    name: s1_nm,
                })
                .await
                .unwrap();
            } else {
                s1.unlink(UnlinkReq {
                    parent: qdir_lazy,
                    name: born_nm,
                })
                .await
                .unwrap();
            }
            a.inode_id
        }
    };

    // #1 (oldest): `Shard 1` local-home (`verified_nlink == Some(1)`, `1,000 B` -> `0` NsGetattr).
    let _ino1 = create_and_trash_on_s1(Arc::clone(s1), 0x8000, 0xBFFF, 1, 1_000, 12_001).await;
    tokio::time::sleep(Duration::from_millis(3)).await;
    // #2: `Shard 0` home trashed on `Shard 1` (`home == self_shard` -> direct local KV load, `0` NsGetattr).
    let _ino2 = create_and_trash_on_s1(Arc::clone(s0), 0x0000, 0x7FFF, 2, 1_000, 12_002).await;
    tokio::time::sleep(Duration::from_millis(3)).await;
    // #3: `Shard 2` home trashed on `Shard 1` (`home == Shard 2 != self_shard` -> `1` lazy NsGetattr!).
    let _ino3 = create_and_trash_on_s1(Arc::clone(s2), 0xC000, 0xFFFF, 3, 1_000, 12_003).await;
    tokio::time::sleep(Duration::from_millis(3)).await;
    // #4..=#11 (`8` newer `Shard 2`-home items trashed on `Shard 1` BEHIND the `3,000 B` FIFO prefix!):
    for idx in 4..=11usize {
        let _ = create_and_trash_on_s1(
            Arc::clone(s2),
            0xC000,
            0xFFFF,
            idx,
            1_000,
            12_000 + idx as u64,
        )
        .await;
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
    // Fill remaining `9,000 B` (`11,000 B` trash + `9,000 B` live = `20,000 B` full quota):
    let fill_nm = find_name_in_range("lazy_fill", 0x0000, 0x7FFF, 0);
    let fill_a = s0
        .create(CreateReq {
            parent: qdir_lazy,
            name: fill_nm,
            mode: 0o644,
            uid: 0,
            gid: 0,
            session_id: 12_050,
            handle_id: 1,
            callback_endpoint: None,
            expected_size: None,
            alloc_view_id: 1,
        })
        .await
        .unwrap()
        .attr;
    s0.commit_write_barrier(CommitWriteBarrierReq {
        inode_id: fill_a.inode_id,
        session_id: 12_050,
        min_size: 9_000,
        observed_truncate_seq: fill_a.truncate_seq,
    })
    .await
    .unwrap();
    s0.close_file(CloseFileReq {
        inode_id: fill_a.inode_id,
        session_id: 12_050,
        handle_id: 1,
        write: true,
        final_size: None,
        observed_truncate_seq: fill_a.truncate_seq,
    })
    .await
    .unwrap();

    // Reset proxy `NsGetattr` counters right before triggering a `3,000 B` quota-pressure write!
    proxy_s1.ns_getattr_calls.store(0, Ordering::SeqCst);
    proxy_s2.ns_getattr_calls.store(0, Ordering::SeqCst);

    let trig_nm = find_name_in_range("lazy_trigger", 0x0000, 0x7FFF, 0);
    let trig_a = s0
        .create(CreateReq {
            parent: qdir_lazy,
            name: trig_nm,
            mode: 0o644,
            uid: 0,
            gid: 0,
            session_id: 12_051,
            handle_id: 1,
            callback_endpoint: None,
            expected_size: None,
            alloc_view_id: 1,
        })
        .await
        .unwrap()
        .attr;
    s0.commit_write_barrier(CommitWriteBarrierReq {
        inode_id: trig_a.inode_id,
        session_id: 12_051,
        min_size: 3_000,
        observed_truncate_seq: trig_a.truncate_seq,
    })
    .await
    .expect("3,000 B write must evict strictly the oldest 3 FIFO trash items");
    s0.close_file(CloseFileReq {
        inode_id: trig_a.inode_id,
        session_id: 12_051,
        handle_id: 1,
        write: true,
        final_size: None,
        observed_truncate_seq: trig_a.truncate_seq,
    })
    .await
    .unwrap();

    assert_eq!(
        proxy_s1.ns_getattr_calls.load(Ordering::SeqCst),
        0,
        "verified_nlink must eliminate 100% of NsGetattr calls to Shard 1"
    );
    assert_eq!(
        proxy_s2.ns_getattr_calls.load(Ordering::SeqCst),
        1,
        "lazy FIFO resolution must issue NsGetattr ONLY for item #3 and 0 for the 8 newer Shard-2 items"
    );
    assert_eq!(
        s1.list_trash().await.unwrap().items.len(),
        8,
        "the 8 newer Shard-2 items on Shard 1 must remain un-evicted"
    );

    // -------------------------------------------------------------------------
    // Part B: `> 2,048` cursor-paginated `NsListQuotaTrash` over `TcpTransport` +
    //         cross-page `2`-hardlink group eviction + 1-shot Page-2 transient error
    // -------------------------------------------------------------------------
    let qdir_paged = s0
        .mkdir(MkdirReq {
            parent: InodeId::ROOT,
            name: "qdir_paged_2048_tcp".into(),
            mode: 0o755,
            uid: 0,
            gid: 0,
        })
        .await
        .unwrap()
        .attr
        .inode_id;
    s0.split_dir_subrange(SplitDirSubrangeReq {
        dir_ino: qdir_paged,
        dest_shard: HomeShardId(1),
    })
    .await
    .unwrap();
    // Total capacity: `2,055 * 100 B + 2,000 B (2-hardlink) = 207,500 B`, `2,057` inodes.
    s0.set_dir_quota(SetDirQuotaReq {
        dir_ino: qdir_paged,
        max_bytes: 207_500,
        max_inodes: 2_100,
    })
    .await
    .unwrap();
    let _ = s0.run_outbox_delivery_pass().await.unwrap();

    // 1) Create `2`-hardlink file (`2,000 B`) on `Shard 1` and unlink Link 1 FIRST (`position #0`, Page 1)!
    let hl_early_nm = find_name_in_range("hl_p1", 0x8000, 0xFFFF, 0);
    let hl_late_nm = find_name_in_range("hl_p2", 0x8000, 0xFFFF, 1);
    let hl_attr = s1
        .create(CreateReq {
            parent: qdir_paged,
            name: hl_early_nm.clone(),
            mode: 0o644,
            uid: 0,
            gid: 0,
            session_id: 13_000,
            handle_id: 1,
            callback_endpoint: None,
            expected_size: None,
            alloc_view_id: 1,
        })
        .await
        .unwrap()
        .attr;
    s1.commit_write_barrier(CommitWriteBarrierReq {
        inode_id: hl_attr.inode_id,
        session_id: 13_000,
        min_size: 2_000,
        observed_truncate_seq: hl_attr.truncate_seq,
    })
    .await
    .unwrap();
    s1.close_file(CloseFileReq {
        inode_id: hl_attr.inode_id,
        session_id: 13_000,
        handle_id: 1,
        write: true,
        final_size: None,
        observed_truncate_seq: hl_attr.truncate_seq,
    })
    .await
    .unwrap();
    s1.link(LinkReq {
        inode_id: hl_attr.inode_id,
        new_parent: qdir_paged,
        new_name: hl_late_nm.clone(),
    })
    .await
    .unwrap();
    s1.unlink(UnlinkReq {
        parent: qdir_paged,
        name: hl_early_nm,
    })
    .await
    .unwrap();

    // 2) Create & unlink `2,055` single-link `100 B` files on `Shard 1` (`positions #1..=#2,055`).
    for i in 0..2_055usize {
        let nm = find_name_in_range("pg_item", 0x8000, 0xFFFF, i + 10);
        let a = s1
            .create(CreateReq {
                parent: qdir_paged,
                name: nm.clone(),
                mode: 0o644,
                uid: 0,
                gid: 0,
                session_id: 13_100 + (i % 16) as u64,
                handle_id: (i + 1) as u64,
                callback_endpoint: None,
                expected_size: None,
                alloc_view_id: 1,
            })
            .await
            .unwrap()
            .attr;
        s1.commit_write_barrier(CommitWriteBarrierReq {
            inode_id: a.inode_id,
            session_id: 13_100 + (i % 16) as u64,
            min_size: 100,
            observed_truncate_seq: a.truncate_seq,
        })
        .await
        .unwrap();
        s1.close_file(CloseFileReq {
            inode_id: a.inode_id,
            session_id: 13_100 + (i % 16) as u64,
            handle_id: (i + 1) as u64,
            write: true,
            final_size: None,
            observed_truncate_seq: a.truncate_seq,
        })
        .await
        .unwrap();
        s1.unlink(UnlinkReq {
            parent: qdir_paged,
            name: nm,
        })
        .await
        .unwrap();
    }

    // 3) Unlink Link 2 LAST so it lands at `position #2,056` on Page 2 (`2,057` total trash entries)!
    s1.unlink(UnlinkReq {
        parent: qdir_paged,
        name: hl_late_nm,
    })
    .await
    .unwrap();
    assert_eq!(
        s1.list_trash()
            .await
            .unwrap()
            .items
            .iter()
            .filter(|r| r.original_parent == qdir_paged)
            .count(),
        2_057
    );

    proxy_s1.ns_getattr_calls.store(0, Ordering::SeqCst);
    proxy_s1.list_page1_calls.store(0, Ordering::SeqCst);
    proxy_s1.list_page2_plus_calls.store(0, Ordering::SeqCst);
    proxy_s1.fail_page2_once.store(true, Ordering::SeqCst);

    // 4) Write `207,500 B` on `Shard 0`: requires ALL `2,055` single-link files PLUS the cross-page
    //    `2`-hardlink group (`#0` on Page 1 + `#2,056` on Page 2), surviving the 1-shot Page-2 error!
    let big_nm = find_name_in_range("big_after_2057", 0x0000, 0x7FFF, 0);
    let big_a = s0
        .create(CreateReq {
            parent: qdir_paged,
            name: big_nm,
            mode: 0o644,
            uid: 0,
            gid: 0,
            session_id: 13_999,
            handle_id: 1,
            callback_endpoint: None,
            expected_size: None,
            alloc_view_id: 1,
        })
        .await
        .unwrap()
        .attr;
    s0.commit_write_barrier(CommitWriteBarrierReq {
        inode_id: big_a.inode_id,
        session_id: 13_999,
        min_size: 207_500,
        observed_truncate_seq: big_a.truncate_seq,
    })
    .await
    .expect("cursor-paginated eviction must pair cross-page 2-hardlinks and survive 1-shot Page-2 fault");
    s0.close_file(CloseFileReq {
        inode_id: big_a.inode_id,
        session_id: 13_999,
        handle_id: 1,
        write: true,
        final_size: None,
        observed_truncate_seq: big_a.truncate_seq,
    })
    .await
    .unwrap();

    assert!(
        proxy_s1.max_seen_limit.load(Ordering::SeqCst) <= MAX_QUOTA_TRASH_PAGE_LIMIT as u64,
        "every NsListQuotaTrash call must clamp limit <= 2,048"
    );
    assert_eq!(
        proxy_s1.list_page1_calls.load(Ordering::SeqCst),
        1,
        "Page 1 must not be re-fetched or discarded when Page 2 hits a transient error"
    );
    assert!(
        proxy_s1.list_page2_plus_calls.load(Ordering::SeqCst) >= 2,
        "Page 2 must be retried with cursor after 1-shot transient failure"
    );
    assert_eq!(
        proxy_s1.ns_getattr_calls.load(Ordering::SeqCst),
        0,
        "0 NsGetattr calls should be issued for 2,057 verified_nlink Shard-1 items"
    );
    assert_eq!(
        s1.list_trash()
            .await
            .unwrap()
            .items
            .iter()
            .filter(|r| r.original_parent == qdir_paged)
            .count(),
        0
    );
    assert_eq!(
        s1.list_trash()
            .await
            .unwrap()
            .items
            .iter()
            .filter(|r| r.original_parent == qdir_lazy)
            .count(),
        8,
        "evicting qdir_paged's 2,057 items must leave qdir_lazy's 8 items untouched"
    );

    // -------------------------------------------------------------------------
    // Part C: Permanent Page-2 failure NEVER discards already-fetched Page 1 (`2,048` items)
    // -------------------------------------------------------------------------
    let qdir_p2_down = s0
        .mkdir(MkdirReq {
            parent: InodeId::ROOT,
            name: "qdir_page2_permanent_fault".into(),
            mode: 0o755,
            uid: 0,
            gid: 0,
        })
        .await
        .unwrap()
        .attr
        .inode_id;
    s0.split_dir_subrange(SplitDirSubrangeReq {
        dir_ino: qdir_p2_down,
        dest_shard: HomeShardId(1),
    })
    .await
    .unwrap();
    // `2,060 x 100 B` on Shard 1 (`206,000 B`; Page 1 = `204,800 B`, Page 2 = `1,200 B`) +
    // `100 x 100 B` newer items on Shard 0 (`10,000 B`) = `216,000 B` total.
    s0.set_dir_quota(SetDirQuotaReq {
        dir_ino: qdir_p2_down,
        max_bytes: 216_000,
        max_inodes: 2_200,
    })
    .await
    .unwrap();
    let _ = s0.run_outbox_delivery_pass().await.unwrap();

    for i in 0..2_060usize {
        let nm = find_name_in_range("p2f_s1", 0x8000, 0xFFFF, i);
        let a = s1
            .create(CreateReq {
                parent: qdir_p2_down,
                name: nm.clone(),
                mode: 0o644,
                uid: 0,
                gid: 0,
                session_id: 14_100 + (i % 16) as u64,
                handle_id: (i + 1) as u64,
                callback_endpoint: None,
                expected_size: None,
                alloc_view_id: 1,
            })
            .await
            .unwrap()
            .attr;
        s1.commit_write_barrier(CommitWriteBarrierReq {
            inode_id: a.inode_id,
            session_id: 14_100 + (i % 16) as u64,
            min_size: 100,
            observed_truncate_seq: a.truncate_seq,
        })
        .await
        .unwrap();
        s1.close_file(CloseFileReq {
            inode_id: a.inode_id,
            session_id: 14_100 + (i % 16) as u64,
            handle_id: (i + 1) as u64,
            write: true,
            final_size: None,
            observed_truncate_seq: a.truncate_seq,
        })
        .await
        .unwrap();
        s1.unlink(UnlinkReq {
            parent: qdir_p2_down,
            name: nm,
        })
        .await
        .unwrap();
    }
    tokio::time::sleep(Duration::from_millis(5)).await;
    for i in 0..100usize {
        let nm = find_name_in_range("p2f_s0", 0x0000, 0x7FFF, i);
        let a = s0
            .create(CreateReq {
                parent: qdir_p2_down,
                name: nm.clone(),
                mode: 0o644,
                uid: 0,
                gid: 0,
                session_id: 14_200 + (i % 16) as u64,
                handle_id: (i + 1) as u64,
                callback_endpoint: None,
                expected_size: None,
                alloc_view_id: 1,
            })
            .await
            .unwrap()
            .attr;
        s0.commit_write_barrier(CommitWriteBarrierReq {
            inode_id: a.inode_id,
            session_id: 14_200 + (i % 16) as u64,
            min_size: 100,
            observed_truncate_seq: a.truncate_seq,
        })
        .await
        .unwrap();
        s0.close_file(CloseFileReq {
            inode_id: a.inode_id,
            session_id: 14_200 + (i % 16) as u64,
            handle_id: (i + 1) as u64,
            write: true,
            final_size: None,
            observed_truncate_seq: a.truncate_seq,
        })
        .await
        .unwrap();
        s0.unlink(UnlinkReq {
            parent: qdir_p2_down,
            name: nm,
        })
        .await
        .unwrap();
    }

    // Fail EVERY Page-2 request (`req.after.is_some()`) to `Shard 1`!
    // Writing `210,000 B` (`> 204,800 B` of Shard 1 Page 1 AND `> 10,000 B` of Shard 0) can ONLY
    // succeed if Shard 1's `2,048` Page-1 items are retained (`204,800 B`) + `52` items from Shard 0 (`5,200 B`)!
    proxy_s1.fail_page2_always.store(true, Ordering::SeqCst);
    let p2_write_nm = find_name_in_range("p2f_survivor", 0x0000, 0x7FFF, 999);
    let p2_write_a = s0
        .create(CreateReq {
            parent: qdir_p2_down,
            name: p2_write_nm,
            mode: 0o644,
            uid: 0,
            gid: 0,
            session_id: 14_999,
            handle_id: 1,
            callback_endpoint: None,
            expected_size: None,
            alloc_view_id: 1,
        })
        .await
        .unwrap()
        .attr;
    s0.commit_write_barrier(CommitWriteBarrierReq {
        inode_id: p2_write_a.inode_id,
        session_id: 14_999,
        min_size: 210_000,
        observed_truncate_seq: p2_write_a.truncate_seq,
    })
    .await
    .expect("Page-2 RPC failure must NEVER discard Shard 1's already-fetched 2,048 Page-1 items");
    s0.close_file(CloseFileReq {
        inode_id: p2_write_a.inode_id,
        session_id: 14_999,
        handle_id: 1,
        write: true,
        final_size: None,
        observed_truncate_seq: p2_write_a.truncate_seq,
    })
    .await
    .unwrap();

    assert_eq!(
        s1.list_trash()
            .await
            .unwrap()
            .items
            .iter()
            .filter(|r| r.original_parent == qdir_p2_down)
            .count(),
        12,
        "Shard 1's 2,048 Page-1 items must be evicted while 12 unreached Page-2 items remain"
    );
    assert_eq!(
        s0.list_trash()
            .await
            .unwrap()
            .items
            .iter()
            .filter(|r| r.original_parent == qdir_p2_down)
            .count(),
        48,
        "Shard 0 must supply the remaining 52 items (leaving 48 of 100)"
    );
    proxy_s1.fail_page2_always.store(false, Ordering::SeqCst);

    // -------------------------------------------------------------------------
    // Part D: Cross-shard `3`-hardlink & `2`-hardlink `pending_hardlinks` across `> 2,048`
    //         cursor pages when concurrent `purge_trash` purges a sibling link mid-pagination!
    // -------------------------------------------------------------------------
    let qdir_hl_race = s0
        .mkdir(MkdirReq {
            parent: InodeId::ROOT,
            name: "qdir_cross_page_hl_purge_race".into(),
            mode: 0o755,
            uid: 0,
            gid: 0,
        })
        .await
        .unwrap()
        .attr
        .inode_id;
    // `[0x0000..=0x7FFF]` (Shard 0), `[0x8000..=0xBFFF]` (Shard 1), `[0xC000..=0xFFFF]` (Shard 2).
    s0.split_dir_subrange(SplitDirSubrangeReq {
        dir_ino: qdir_hl_race,
        dest_shard: HomeShardId(1),
    })
    .await
    .unwrap();
    s1.split_dir_subrange(SplitDirSubrangeReq {
        dir_ino: qdir_hl_race,
        dest_shard: HomeShardId(2),
    })
    .await
    .unwrap();
    // Quota = `3,000 B (3-hardlink) + 2,000 B (2-hardlink) + 2,050 * 100 B = 210,000 B`.
    s0.set_dir_quota(SetDirQuotaReq {
        dir_ino: qdir_hl_race,
        max_bytes: 210_000,
        max_inodes: 2_200,
    })
    .await
    .unwrap();
    let _ = s0.run_outbox_delivery_pass().await.unwrap();

    // 1) `3`-hardlink file (`3,000 B`, born on `Shard 1`):
    //    - Link A trashed on `Shard 2` (`verified_nlink == None`, oldest `#0`, caches `nlink = 3`),
    //    - Link B & Link C trashed on `Shard 1` Page 2 (`#2,052` & `#2,053`), where Link C is
    //      concurrently purged right before `Shard 1` Page 2 `NsListQuotaTrash` runs so Link B
    //      arrives with fresher `verified_nlink == Some(2)`!
    let hl3_s1_b = find_name_in_range("hl3_b_s1", 0x8000, 0xBFFF, 0);
    let hl3_s1_c = find_name_in_range("hl3_c_s1", 0x8000, 0xBFFF, 1);
    let hl3_s2_a = find_name_in_range("hl3_a_s2", 0xC000, 0xFFFF, 0);
    let hl3_attr = s1
        .create(CreateReq {
            parent: qdir_hl_race,
            name: hl3_s1_b.clone(),
            mode: 0o644,
            uid: 0,
            gid: 0,
            session_id: 15_001,
            handle_id: 1,
            callback_endpoint: None,
            expected_size: None,
            alloc_view_id: 1,
        })
        .await
        .unwrap()
        .attr;
    s1.commit_write_barrier(CommitWriteBarrierReq {
        inode_id: hl3_attr.inode_id,
        session_id: 15_001,
        min_size: 3_000,
        observed_truncate_seq: hl3_attr.truncate_seq,
    })
    .await
    .unwrap();
    s1.close_file(CloseFileReq {
        inode_id: hl3_attr.inode_id,
        session_id: 15_001,
        handle_id: 1,
        write: true,
        final_size: None,
        observed_truncate_seq: hl3_attr.truncate_seq,
    })
    .await
    .unwrap();
    s1.link(LinkReq {
        inode_id: hl3_attr.inode_id,
        new_parent: qdir_hl_race,
        new_name: hl3_s1_c.clone(),
    })
    .await
    .unwrap();
    s1.link(LinkReq {
        inode_id: hl3_attr.inode_id,
        new_parent: qdir_hl_race,
        new_name: hl3_s2_a.clone(),
    })
    .await
    .unwrap();
    // Unlink Link A on `Shard 2` FIRST!
    s2.unlink(UnlinkReq {
        parent: qdir_hl_race,
        name: hl3_s2_a,
    })
    .await
    .unwrap();

    // 2) `2`-hardlink file (`2,000 B`, born on `Shard 1`):
    //    - Link 1 trashed on `Shard 1` Page 1 (`#0`, `verified_nlink == Some(2)`),
    //    - Link 2 trashed on `Shard 1` Page 2 (`#2,054`), concurrently purged right before Page 2
    //      `NsListQuotaTrash` runs so Link 2 is absent from Page 2 (`pending_hardlinks` holds only
    //      `[Link 1]` at stream exhaustion and MUST re-verify live `attr.nlink == 1` to evict!).
    let hl2_p1 = find_name_in_range("hl2_p1_s1", 0x8000, 0xBFFF, 0);
    let hl2_p2 = find_name_in_range("hl2_p2_s1", 0x8000, 0xBFFF, 1);
    let hl2_attr = s1
        .create(CreateReq {
            parent: qdir_hl_race,
            name: hl2_p1.clone(),
            mode: 0o644,
            uid: 0,
            gid: 0,
            session_id: 15_002,
            handle_id: 1,
            callback_endpoint: None,
            expected_size: None,
            alloc_view_id: 1,
        })
        .await
        .unwrap()
        .attr;
    s1.commit_write_barrier(CommitWriteBarrierReq {
        inode_id: hl2_attr.inode_id,
        session_id: 15_002,
        min_size: 2_000,
        observed_truncate_seq: hl2_attr.truncate_seq,
    })
    .await
    .unwrap();
    s1.close_file(CloseFileReq {
        inode_id: hl2_attr.inode_id,
        session_id: 15_002,
        handle_id: 1,
        write: true,
        final_size: None,
        observed_truncate_seq: hl2_attr.truncate_seq,
    })
    .await
    .unwrap();
    s1.link(LinkReq {
        inode_id: hl2_attr.inode_id,
        new_parent: qdir_hl_race,
        new_name: hl2_p2.clone(),
    })
    .await
    .unwrap();
    s1.unlink(UnlinkReq {
        parent: qdir_hl_race,
        name: hl2_p1,
    })
    .await
    .unwrap();

    // 3) `2,050` single-link `100 B` files on `Shard 1` pushing remaining links onto Page 2!
    for i in 0..2_050usize {
        let nm = find_name_in_range("hl_race_pg", 0x8000, 0xBFFF, i + 10);
        let a = s1
            .create(CreateReq {
                parent: qdir_hl_race,
                name: nm.clone(),
                mode: 0o644,
                uid: 0,
                gid: 0,
                session_id: 15_100 + (i % 16) as u64,
                handle_id: (i + 1) as u64,
                callback_endpoint: None,
                expected_size: None,
                alloc_view_id: 1,
            })
            .await
            .unwrap()
            .attr;
        s1.commit_write_barrier(CommitWriteBarrierReq {
            inode_id: a.inode_id,
            session_id: 15_100 + (i % 16) as u64,
            min_size: 100,
            observed_truncate_seq: a.truncate_seq,
        })
        .await
        .unwrap();
        s1.close_file(CloseFileReq {
            inode_id: a.inode_id,
            session_id: 15_100 + (i % 16) as u64,
            handle_id: (i + 1) as u64,
            write: true,
            final_size: None,
            observed_truncate_seq: a.truncate_seq,
        })
        .await
        .unwrap();
        s1.unlink(UnlinkReq {
            parent: qdir_hl_race,
            name: nm,
        })
        .await
        .unwrap();
    }

    // 4) Unlink `hl3_s1_b`, `hl3_s1_c`, and `hl2_p2` onto `Shard 1` Page 2, and schedule
    //    `hl3_s1_c` + `hl2_p2` to be concurrently purged right as Page 2 is fetched!
    s1.unlink(UnlinkReq {
        parent: qdir_hl_race,
        name: hl3_s1_b.clone(),
    })
    .await
    .unwrap();
    s1.unlink(UnlinkReq {
        parent: qdir_hl_race,
        name: hl3_s1_c.clone(),
    })
    .await
    .unwrap();
    s1.unlink(UnlinkReq {
        parent: qdir_hl_race,
        name: hl2_p2.clone(),
    })
    .await
    .unwrap();
    let s1_trash_before = s1.list_trash().await.unwrap().items;
    let op_hl3_c = s1_trash_before
        .iter()
        .find(|r| r.original_parent == qdir_hl_race && r.original_name == hl3_s1_c)
        .unwrap()
        .op_id;
    let op_hl2_p2 = s1_trash_before
        .iter()
        .find(|r| r.original_parent == qdir_hl_race && r.original_name == hl2_p2)
        .unwrap()
        .op_id;
    *proxy_s1.purge_on_page2_op_ids.lock() = vec![op_hl3_c, op_hl2_p2];

    let race_nm = find_name_in_range("hl_race_full_reclaim", 0x0000, 0x7FFF, 0);
    let race_a = s0
        .create(CreateReq {
            parent: qdir_hl_race,
            name: race_nm,
            mode: 0o644,
            uid: 0,
            gid: 0,
            session_id: 15_999,
            handle_id: 1,
            callback_endpoint: None,
            expected_size: None,
            alloc_view_id: 1,
        })
        .await
        .unwrap()
        .attr;
    s0.commit_write_barrier(CommitWriteBarrierReq {
        inode_id: race_a.inode_id,
        session_id: 15_999,
        min_size: 210_000,
        observed_truncate_seq: race_a.truncate_seq,
    })
    .await
    .expect("concurrent mid-pagination purge_trash on cross-page 3-hardlink & 2-hardlink groups must not trigger spurious EDQUOT");
    s0.close_file(CloseFileReq {
        inode_id: race_a.inode_id,
        session_id: 15_999,
        handle_id: 1,
        write: true,
        final_size: None,
        observed_truncate_seq: race_a.truncate_seq,
    })
    .await
    .unwrap();
    assert_eq!(
        s1.list_trash()
            .await
            .unwrap()
            .items
            .iter()
            .filter(|r| r.original_parent == qdir_hl_race)
            .count(),
        0
    );
    assert_eq!(
        s2.list_trash()
            .await
            .unwrap()
            .items
            .iter()
            .filter(|r| r.original_parent == qdir_hl_race)
            .count(),
        0
    );

    proxy_tcp.shutdown();
    srv_s2.shutdown().await;
    srv_s1.shutdown().await;
    srv_s0.shutdown().await;
}

/// Regression test verifying exact `41e22f6a` V1 compact-binary compatibility for persisted
/// RocksDB records (including `TrashRecordV1` without `HE/` rebuilding `by_quota_root` on reload)
/// and V1 `NamespaceCmd` Raft log replay across all upgraded variants and indices `0..=39`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn v1_41e22f6a_rocksdb_and_raft_log_upgrade_compat() {
    use serde::Serialize;
    use zulufs_common::{
        CommitWriteBarrierReq, DirectoryPartitionRange, FileType, FlockReq,
        RecordChunkStripeOverrideReq, ReserveChunksReq, SealAndAtomicRenameReq, SetattrReq,
        SymlinkReq, TruncateReq, encode_compact,
    };
    use zulufs_meta::namespace::types::{
        KEY_NS_COUNTERS, PREFIX_DIR_META, PREFIX_RENAME_INTENT, PREFIX_SPLIT_INTENT, PREFIX_TRASH,
        encode_ino_key, encode_u64_key,
    };

    #[derive(Serialize)]
    struct DirMetaV1 {
        parent_ino: InodeId,
        local_dentry_count: u64,
        partitions: Vec<DirectoryPartitionRange>,
        quota_root_ino: Option<InodeId>,
        frozen_subrange: Option<(u16, u16)>,
        deleting: bool,
        freeze_lease_expires_ms: u64,
    }
    #[derive(Serialize)]
    struct NamespaceCountersV1 {
        next_local_seq: u64,
        next_reclaim_task_id: u64,
        next_outbox_op_id: u64,
    }
    #[derive(Serialize)]
    struct TrashRecordV1 {
        op_id: u64,
        inode_id: InodeId,
        file_type: FileType,
        original_parent: InodeId,
        original_name: String,
        trash_name: String,
        expires_at_ms: u64,
    }
    #[derive(Serialize)]
    struct SplitIntentRecordV1 {
        dir_ino: InodeId,
        freeze_start: u16,
        freeze_end: u16,
        dest_shard: HomeShardId,
        expires_at_ms: u64,
    }
    #[derive(Serialize)]
    struct RenameIntentRecordV1 {
        intent_id: u64,
        src_parent: InodeId,
        src_name: String,
        src_partition_shard: HomeShardId,
        dst_parent: InodeId,
        dst_name: String,
        dst_partition_shard: HomeShardId,
        moved_inode: InodeId,
        moved_file_type: FileType,
        expires_at_ms: u64,
    }
    #[derive(Serialize)]
    #[allow(dead_code)]
    enum CrossShardOutboxOpV1 {
        DecrementNlink {
            inode_id: InodeId,
            quota_root_ino: Option<InodeId>,
        },
        IncrementNlink {
            inode_id: InodeId,
        },
        UpdateDirParent {
            dir_ino: InodeId,
            new_parent: InodeId,
        },
        UpdateDirPartitionTable {
            dir_ino: InodeId,
            old_range_start: u16,
            old_range_end: u16,
            new_left: DirectoryPartitionRange,
            new_right: DirectoryPartitionRange,
        },
        DropEmptyPartition {
            dir_ino: InodeId,
        },
        AdjustQuota {
            quota_root_ino: InodeId,
            delta_bytes: i64,
            delta_inodes: i64,
        },
        SetPartitionQuotaRoot {
            dir_ino: InodeId,
            quota_root_ino: Option<InodeId>,
        },
    }
    #[derive(Serialize)]
    struct CrossShardOutboxItemV1 {
        op_id: u64,
        target_shard: HomeShardId,
        op: CrossShardOutboxOpV1,
    }
    #[derive(Serialize)]
    struct InstallPartitionEntriesReqV1 {
        dir_ino: InodeId,
        parent_ino: InodeId,
        partition: DirectoryPartitionRange,
        quota_root_ino: Option<InodeId>,
        entries: Vec<DirEntry>,
    }
    #[derive(Serialize)]
    struct CommitPartitionSplitReqV1 {
        dir_ino: InodeId,
        new_local_partition: DirectoryPartitionRange,
        shipped_partition: DirectoryPartitionRange,
        migrated_names: Vec<String>,
    }
    #[derive(Serialize)]
    struct ApplyOutboxOpReqV1 {
        item: CrossShardOutboxItemV1,
    }
    #[derive(Serialize)]
    struct FreezeEmptyPartitionReqV1 {
        dir_ino: InodeId,
        lease_ms: u64,
    }
    #[derive(Serialize)]
    struct UnfreezePartitionReqV1 {
        dir_ino: InodeId,
    }
    #[derive(Serialize)]
    #[allow(dead_code)]
    enum CrossShardRenameActionV1 {
        InstallDst {
            intent_id: u64,
            dst_parent: InodeId,
            dst_name: String,
            entry: DirEntry,
        },
        RemoveSrc {
            intent_id: u64,
            src_parent: InodeId,
            src_name: String,
            expected_inode: InodeId,
        },
        InsertLink {
            dst_parent: InodeId,
            dst_name: String,
            entry: DirEntry,
        },
        InstallDstChecked {
            intent_id: u64,
            dst_parent: InodeId,
            dst_name: String,
            entry: DirEntry,
            caller_uid: u32,
            expected_dst: zulufs_common::ExpectedDentry,
        },
        RemoveSrcChecked {
            intent_id: u64,
            src_parent: InodeId,
            src_name: String,
            expected_inode: InodeId,
            caller_uid: u32,
        },
        AuthorizeSrcChecked {
            intent_id: u64,
            src_parent: InodeId,
            src_name: String,
            expected_inode: InodeId,
            caller_uid: u32,
        },
    }
    #[derive(Serialize)]
    struct CrossShardRenameCommitReqV1 {
        action: CrossShardRenameActionV1,
    }
    #[derive(Serialize)]
    #[allow(dead_code)]
    enum NamespaceCmdV1 {
        BootstrapRoot,
        Mkdir(MkdirReq),
        Create(CreateReq),
        OpenRead {
            inode_id: InodeId,
            session_id: u64,
            handle_id: u64,
            callback_endpoint: Option<String>,
            flushed_barrier: Option<(u64, u32)>,
        },
        BeginBufferRevoke {
            inode_id: InodeId,
            holder_session: u64,
        },
        OpenWrite {
            inode_id: InodeId,
            session_id: u64,
            handle_id: u64,
            trunc: bool,
            callback_endpoint: Option<String>,
            expected_size: Option<u64>,
            revoked_flushed: Option<(u64, u32)>,
            revoked_holder: Option<u64>,
        },
        CloseFile(CloseFileReq),
        Setattr {
            req: SetattrReq,
            revoked_flushed: Option<(u64, u32)>,
            revoked_holder: Option<u64>,
        },
        Unlink(UnlinkReq),
        Rmdir(zulufs_common::RmdirReq),
        Truncate {
            req: TruncateReq,
            revoked_flushed: Option<(u64, u32)>,
            revoked_holder: Option<u64>,
        },
        ClearPendingZero {
            inode_id: InodeId,
            expected_truncate_seq: u32,
        },
        Rename(RenameReq),
        Symlink(SymlinkReq),
        Link(LinkReq),
        ReserveChunks(ReserveChunksReq),
        RecordChunkStripeOverride(RecordChunkStripeOverrideReq),
        CommitWriteBarrier(CommitWriteBarrierReq),
        SealAndAtomicRename(SealAndAtomicRenameReq),
        ReportSessionState {
            session_id: u64,
            callback_endpoint: Option<String>,
            reported_sizes: Vec<ReportedInodeSize>,
        },
        Flock(FlockReq),
        ExpireClientSession {
            session_id: u64,
        },
        CompleteGraveyardReclaim {
            inode_id: InodeId,
        },
        CompleteDeferredTask {
            task_id: u64,
            prune_cutoff: Option<(InodeId, u32, u32)>,
        },
        PreShardDir(PreShardDirReq),
        FreezeSubrange(zulufs_common::FreezeSubrangeReq),
        InstallPartitionEntries(InstallPartitionEntriesReqV1),
        CommitPartitionSplit(CommitPartitionSplitReqV1),
        ExpireSplitFreeze {
            dir_ino: InodeId,
        },
        ApplyOutboxOp(ApplyOutboxOpReqV1),
        CompleteOutboxItem {
            op_id: u64,
        },
        FreezeEmptyPartition(FreezeEmptyPartitionReqV1),
        UnfreezePartition(UnfreezePartitionReqV1),
        SetDirQuota(SetDirQuotaReq),
        RestoreTrash(RestoreTrashReq),
        PurgeTrash(PurgeTrashReq),
        CrossShardRenameCommit(CrossShardRenameCommitReqV1),
        RecordRenameIntent(RenameIntentRecordV1),
        ClearRenameIntent {
            intent_id: u64,
        },
        RmdirSplitDir {
            parent: InodeId,
            name: String,
            target_dir_ino: InodeId,
            partition_shards: Vec<HomeShardId>,
            expected_partition_epoch: u64,
        },
        UnlinkChecked {
            req: zulufs_common::CheckedUnlinkReq,
            remote_target_uid: Option<(InodeId, u32)>,
        },
        RmdirChecked {
            req: zulufs_common::CheckedRmdirReq,
            remote_target_uid: Option<(InodeId, u32)>,
        },
        RmdirSplitDirChecked {
            parent: InodeId,
            name: String,
            target_dir_ino: InodeId,
            partition_shards: Vec<HomeShardId>,
            expected_partition_epoch: u64,
            caller_uid: u32,
            remote_target_uid: Option<(InodeId, u32)>,
        },
        RenameChecked {
            req: zulufs_common::CheckedRenameReq,
            remote_src_uid: Option<(InodeId, u32)>,
            remote_dst_uid: Option<(InodeId, u32)>,
        },
        SealAndAtomicRenameChecked {
            req: zulufs_common::CheckedSealAndAtomicRenameReq,
            remote_tmp_uid: Option<(InodeId, u32)>,
            remote_dst_uid: Option<(InodeId, u32)>,
        },
        SyncDirOwnerMode(zulufs_common::SyncDirOwnerModeReq),
        CrossShardRenameCommitChecked {
            req: CrossShardRenameCommitReqV1,
            remote_target_uid: Option<(InodeId, u32)>,
        },
        ClearRenameSrcAuth {
            intent_id: u64,
        },
    }

    let kv = Arc::new(MemoryEngine::new());
    let start_on = |kv_eng: Arc<MemoryEngine>, init: bool| async move {
        let shards = vec![HomeShardId(0), HomeShardId(1)];
        let cfg = MetaServerConfig {
            node_id: 1,
            bind_addr: "127.0.0.1:0".into(),
            shards: shards.clone(),
            namespace: NamespaceConfig {
                home_shard: HomeShardId(0),
                session_grace_ms: 60_000,
                split_threshold: 0,
                trash_retention_ms: 3_600_000,
            },
            background_sweep_interval: Duration::from_secs(3600),
            ..MetaServerConfig::default()
        };
        let srv = MetaServer::start(cfg, kv_eng).await.unwrap();
        if init {
            let mut members = BTreeMap::new();
            members.insert(1u64, srv.endpoint().clone());
            srv.initialize_cluster(members).await.unwrap();
        }
        let deadline = Instant::now() + Duration::from_secs(5);
        while Instant::now() < deadline {
            if srv.placement().is_leader()
                && shards
                    .iter()
                    .all(|&sh| srv.namespace_shard(sh).unwrap().is_leader())
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        if init {
            srv.namespace_shard(HomeShardId(0))
                .unwrap()
                .bootstrap_root()
                .await
                .unwrap();
            let ep = srv.endpoint().as_str().to_owned();
            for &sh in &shards {
                srv.placement()
                    .register_shard(zulufs_common::PlacementRegisterShardReq {
                        shard_id: sh,
                        endpoints: vec![ep.clone()],
                    })
                    .await
                    .unwrap();
            }
        }
        srv
    };

    let srv = start_on(Arc::clone(&kv), true).await;
    let s0 = srv.namespace_shard(HomeShardId(0)).unwrap();
    let s1 = srv.namespace_shard(HomeShardId(1)).unwrap();

    let qdir = s0
        .mkdir(MkdirReq {
            parent: InodeId::ROOT,
            name: "v1_qdir".into(),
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
        max_bytes: 65_536,
        max_inodes: 16,
    })
    .await
    .unwrap();
    let target_dir = s0
        .mkdir(MkdirReq {
            parent: InodeId::ROOT,
            name: "v1_parent_dst".into(),
            mode: 0o755,
            uid: 0,
            gid: 0,
        })
        .await
        .unwrap()
        .attr
        .inode_id;
    let moved_dir = s0
        .mkdir(MkdirReq {
            parent: qdir,
            name: "v1_moved_dir".into(),
            mode: 0o755,
            uid: 0,
            gid: 0,
        })
        .await
        .unwrap()
        .attr
        .inode_id;
    let trashed_f = s0
        .create(CreateReq {
            parent: qdir,
            name: "v1_trashed.bin".into(),
            mode: 0o644,
            uid: 0,
            gid: 0,
            session_id: 700,
            handle_id: 1,
            callback_endpoint: None,
            expected_size: None,
            alloc_view_id: 1,
        })
        .await
        .unwrap()
        .attr;
    s0.close_file(CloseFileReq {
        inode_id: trashed_f.inode_id,
        session_id: 700,
        handle_id: 1,
        write: true,
        final_size: Some(1_024),
        observed_truncate_seq: trashed_f.truncate_seq,
    })
    .await
    .unwrap();

    let v1_dir = s0
        .mkdir(MkdirReq {
            parent: InodeId::ROOT,
            name: "v1_dir_meta".into(),
            mode: 0o755,
            uid: 0,
            gid: 0,
        })
        .await
        .unwrap()
        .attr
        .inode_id;

    // Seed raw V1 RocksDB records (no HE/ index for TrashRecordV1).
    let mut wb = kv.write_batch();
    let dm_v1 = DirMetaV1 {
        parent_ino: InodeId::ROOT,
        local_dentry_count: 0,
        partitions: vec![DirectoryPartitionRange {
            start_hash: 0,
            end_hash: u16::MAX,
            owner_shard: HomeShardId(0),
            partition_epoch: 0,
        }],
        quota_root_ino: None,
        frozen_subrange: None,
        deleting: false,
        freeze_lease_expires_ms: 0,
    };
    {
        use zulufs_kv::KvWriteBatch;
        wb.put(
            s0.cfs().state_cf,
            &encode_ino_key(PREFIX_DIR_META.try_into().unwrap(), v1_dir),
            &encode_compact(&dm_v1).unwrap(),
        );
        wb.put(
            s0.cfs().state_cf,
            KEY_NS_COUNTERS,
            &encode_compact(&NamespaceCountersV1 {
                next_local_seq: 500,
                next_reclaim_task_id: 10,
                next_outbox_op_id: 20,
            })
            .unwrap(),
        );
        let v1_trash_op = 777_001u64;
        wb.put(
            s0.cfs().state_cf,
            &encode_u64_key(PREFIX_TRASH.try_into().unwrap(), v1_trash_op),
            &encode_compact(&TrashRecordV1 {
                op_id: v1_trash_op,
                inode_id: trashed_f.inode_id,
                file_type: FileType::Regular,
                original_parent: qdir,
                original_name: "v1_trashed.bin".into(),
                trash_name: "v1_trashed.bin.777001".into(),
                expires_at_ms: 1,
            })
            .unwrap(),
        );
        wb.put(
            s0.cfs().state_cf,
            &encode_ino_key(PREFIX_SPLIT_INTENT.try_into().unwrap(), v1_dir),
            &encode_compact(&SplitIntentRecordV1 {
                dir_ino: v1_dir,
                freeze_start: 0x8000,
                freeze_end: u16::MAX,
                dest_shard: HomeShardId(1),
                expires_at_ms: 1,
            })
            .unwrap(),
        );
        let v1_ri_id = 888_001u64;
        wb.put(
            s0.cfs().state_cf,
            &encode_u64_key(PREFIX_RENAME_INTENT.try_into().unwrap(), v1_ri_id),
            &encode_compact(&RenameIntentRecordV1 {
                intent_id: v1_ri_id,
                src_parent: qdir,
                src_name: "v1_moved_dir".into(),
                src_partition_shard: HomeShardId(0),
                dst_parent: target_dir,
                dst_name: "v1_moved_dir".into(),
                dst_partition_shard: HomeShardId(0),
                moved_inode: moved_dir,
                moved_file_type: FileType::Directory,
                expires_at_ms: 1,
            })
            .unwrap(),
        );
        let v1_ob_id = 999_001u64;
        wb.put(
            s0.cfs().state_cf,
            &encode_u64_key(PREFIX_OUTBOX.try_into().unwrap(), v1_ob_id),
            &encode_compact(&CrossShardOutboxItemV1 {
                op_id: v1_ob_id,
                target_shard: HomeShardId(0),
                op: CrossShardOutboxOpV1::UpdateDirParent {
                    dir_ino: moved_dir,
                    new_parent: target_dir,
                },
            })
            .unwrap(),
        );
    }
    let v1_trash_op = 777_001u64;
    kv.commit_batch(wb, false).await.unwrap();

    // Also replay V1 Raft log commands covering indices 0..=39 directly on s0 & s1.
    let write_v1 = |ns: &Arc<zulufs_meta::namespace::NamespaceService<MemoryEngine>>,
                    cmd: NamespaceCmdV1| {
        let ns = Arc::clone(ns);
        async move {
            let wr = ns
                .raft()
                .client_write(MetaRaftRequest {
                    proposed_ts_ms: 10_000,
                    payload: encode_compact(&cmd).unwrap(),
                })
                .await?;
            assert!(
                matches!(wr.data, zulufs_meta::MetaRaftResponse::Ok(_)),
                "V1 NamespaceCmd must decode and apply cleanly, got {:?}",
                wr.data
            );
            Ok::<_, Box<dyn std::error::Error + Send + Sync>>(wr)
        }
    };

    let f_replay = s0
        .create(CreateReq {
            parent: InodeId::ROOT,
            name: "v1_replay.bin".into(),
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
    write_v1(
        s0,
        NamespaceCmdV1::CloseFile(CloseFileReq {
            inode_id: f_replay.inode_id,
            session_id: 701,
            handle_id: 1,
            write: true,
            final_size: Some(64),
            observed_truncate_seq: f_replay.truncate_seq,
        }),
    )
    .await
    .unwrap();
    write_v1(
        s0,
        NamespaceCmdV1::OpenRead {
            inode_id: f_replay.inode_id,
            session_id: 701,
            handle_id: 2,
            callback_endpoint: None,
            flushed_barrier: None,
        },
    )
    .await
    .unwrap();
    write_v1(
        s0,
        NamespaceCmdV1::OpenWrite {
            inode_id: f_replay.inode_id,
            session_id: 701,
            handle_id: 3,
            trunc: false,
            callback_endpoint: None,
            expected_size: None,
            revoked_flushed: None,
            revoked_holder: None,
        },
    )
    .await
    .unwrap();
    write_v1(
        s0,
        NamespaceCmdV1::ReportSessionState {
            session_id: 701,
            callback_endpoint: None,
            reported_sizes: vec![ReportedInodeSize {
                inode_id: f_replay.inode_id,
                size: 128,
                observed_truncate_seq: f_replay.truncate_seq,
            }],
        },
    )
    .await
    .unwrap();
    write_v1(
        s0,
        NamespaceCmdV1::CloseFile(CloseFileReq {
            inode_id: f_replay.inode_id,
            session_id: 701,
            handle_id: 2,
            write: false,
            final_size: None,
            observed_truncate_seq: f_replay.truncate_seq,
        }),
    )
    .await
    .unwrap();
    write_v1(
        s0,
        NamespaceCmdV1::CloseFile(CloseFileReq {
            inode_id: f_replay.inode_id,
            session_id: 701,
            handle_id: 3,
            write: true,
            final_size: Some(128),
            observed_truncate_seq: f_replay.truncate_seq,
        }),
    )
    .await
    .unwrap();
    write_v1(
        s0,
        NamespaceCmdV1::Unlink(UnlinkReq {
            parent: InodeId::ROOT,
            name: "v1_replay.bin".into(),
        }),
    )
    .await
    .unwrap();
    // Index 21 = ExpireClientSession vs index 22 = CompleteGraveyardReclaim.
    write_v1(s0, NamespaceCmdV1::ExpireClientSession { session_id: 701 })
        .await
        .unwrap();
    assert!(
        kv.get(s0.cfs().state_cf, &encode_u64_key(b"Z/", 701))
            .await
            .unwrap()
            .is_some(),
        "V1 index 21 must dispatch ExpireClientSession"
    );
    write_v1(
        s0,
        NamespaceCmdV1::CompleteGraveyardReclaim {
            inode_id: InodeId::from_raw(9_999_999),
        },
    )
    .await
    .unwrap();

    // V1 InstallPartitionEntries, CommitPartitionSplit, ApplyOutboxOp, Freeze/Unfreeze,
    // CrossShardRenameCommit (InstallDst + InsertLink), Record/ClearRenameIntent, RmdirSplitDir.
    let v1_part_dir = s0
        .mkdir(MkdirReq {
            parent: InodeId::ROOT,
            name: "v1_part_dir".into(),
            mode: 0o755,
            uid: 0,
            gid: 0,
        })
        .await
        .unwrap()
        .attr
        .inode_id;
    write_v1(
        s0,
        NamespaceCmdV1::FreezeSubrange(zulufs_common::FreezeSubrangeReq {
            dir_ino: v1_part_dir,
            freeze_start: 0x8000,
            freeze_end: u16::MAX,
            dest_shard: HomeShardId(1),
            lease_ms: 5_000,
        }),
    )
    .await
    .unwrap();
    let v1_si: zulufs_meta::namespace::types::SplitIntentRecord = zulufs_common::decode_compact(
        &kv.get(
            s0.cfs().state_cf,
            &encode_ino_key(PREFIX_SPLIT_INTENT.try_into().unwrap(), v1_part_dir),
        )
        .await
        .unwrap()
        .unwrap(),
    )
    .unwrap();
    let p_right = DirectoryPartitionRange {
        start_hash: 0x8000,
        end_hash: u16::MAX,
        owner_shard: HomeShardId(1),
        partition_epoch: v1_si.shipped_epoch,
    };
    let p_left = DirectoryPartitionRange {
        start_hash: 0,
        end_hash: 0x7FFF,
        owner_shard: HomeShardId(0),
        partition_epoch: v1_si.shipped_epoch,
    };
    write_v1(
        s1,
        NamespaceCmdV1::InstallPartitionEntries(InstallPartitionEntriesReqV1 {
            dir_ino: v1_part_dir,
            parent_ino: InodeId::ROOT,
            partition: p_right,
            quota_root_ino: None,
            entries: vec![],
        }),
    )
    .await
    .unwrap();
    write_v1(
        s0,
        NamespaceCmdV1::CommitPartitionSplit(CommitPartitionSplitReqV1 {
            dir_ino: v1_part_dir,
            new_local_partition: p_left,
            shipped_partition: p_right,
            migrated_names: vec![],
        }),
    )
    .await
    .unwrap();
    write_v1(
        s1,
        NamespaceCmdV1::ApplyOutboxOp(ApplyOutboxOpReqV1 {
            item: CrossShardOutboxItemV1 {
                op_id: (42u64 << 47) | 1,
                target_shard: HomeShardId(1),
                op: CrossShardOutboxOpV1::SetPartitionQuotaRoot {
                    dir_ino: v1_part_dir,
                    quota_root_ino: None,
                },
            },
        }),
    )
    .await
    .unwrap();
    write_v1(
        s0,
        NamespaceCmdV1::FreezeEmptyPartition(FreezeEmptyPartitionReqV1 {
            dir_ino: v1_part_dir,
            lease_ms: 5_000,
        }),
    )
    .await
    .unwrap();
    write_v1(
        s0,
        NamespaceCmdV1::UnfreezePartition(UnfreezePartitionReqV1 {
            dir_ino: v1_part_dir,
        }),
    )
    .await
    .unwrap();
    let v1_rm_dir = s0
        .mkdir(MkdirReq {
            parent: InodeId::ROOT,
            name: "v1_rm_split_target".into(),
            mode: 0o755,
            uid: 0,
            gid: 0,
        })
        .await
        .unwrap()
        .attr
        .inode_id;
    write_v1(
        s0,
        NamespaceCmdV1::FreezeEmptyPartition(FreezeEmptyPartitionReqV1 {
            dir_ino: v1_rm_dir,
            lease_ms: 5_000,
        }),
    )
    .await
    .unwrap();
    write_v1(
        s0,
        NamespaceCmdV1::RmdirSplitDir {
            parent: InodeId::ROOT,
            name: "v1_rm_split_target".into(),
            target_dir_ino: v1_rm_dir,
            partition_shards: vec![HomeShardId(0)],
            expected_partition_epoch: 0,
        },
    )
    .await
    .unwrap();
    let v1_ren_f = s0
        .create(CreateReq {
            parent: InodeId::ROOT,
            name: "v1_ren_src".into(),
            mode: 0o644,
            uid: 0,
            gid: 0,
            session_id: 702,
            handle_id: 1,
            callback_endpoint: None,
            expected_size: None,
            alloc_view_id: 1,
        })
        .await
        .unwrap()
        .attr;
    write_v1(
        s0,
        NamespaceCmdV1::RecordRenameIntent(RenameIntentRecordV1 {
            intent_id: 702_001,
            src_parent: InodeId::ROOT,
            src_name: "v1_ren_src".into(),
            src_partition_shard: HomeShardId(0),
            dst_parent: InodeId::ROOT,
            dst_name: "v1_ren_dst".into(),
            dst_partition_shard: HomeShardId(0),
            moved_inode: v1_ren_f.inode_id,
            moved_file_type: FileType::Regular,
            expires_at_ms: 60_000,
        }),
    )
    .await
    .unwrap();
    write_v1(
        s0,
        NamespaceCmdV1::CrossShardRenameCommit(CrossShardRenameCommitReqV1 {
            action: CrossShardRenameActionV1::InstallDst {
                intent_id: 702_001,
                dst_parent: InodeId::ROOT,
                dst_name: "v1_ren_dst".into(),
                entry: DirEntry {
                    inode_id: v1_ren_f.inode_id,
                    file_type: FileType::Regular,
                    name: bytes::Bytes::from_static(b"v1_ren_dst"),
                },
            },
        }),
    )
    .await
    .unwrap();
    write_v1(
        s0,
        NamespaceCmdV1::CrossShardRenameCommit(CrossShardRenameCommitReqV1 {
            action: CrossShardRenameActionV1::InsertLink {
                dst_parent: InodeId::ROOT,
                dst_name: "v1_ren_link".into(),
                entry: DirEntry {
                    inode_id: v1_ren_f.inode_id,
                    file_type: FileType::Regular,
                    name: bytes::Bytes::from_static(b"v1_ren_link"),
                },
            },
        }),
    )
    .await
    .unwrap();
    write_v1(s0, NamespaceCmdV1::ClearRenameIntent { intent_id: 702_001 })
        .await
        .unwrap();
    s0.close_file(CloseFileReq {
        inode_id: v1_ren_f.inode_id,
        session_id: 702,
        handle_id: 1,
        write: true,
        final_size: Some(0),
        observed_truncate_seq: v1_ren_f.truncate_seq,
    })
    .await
    .unwrap();

    // Also replay `b86bfa7` V1 checked variants (`40`, `42`, `46` with `InstallDstChecked` index `3`)
    // verifying positional upgrade compatibility into PR #29's merged `NamespaceCmd` layout.
    let v1_chk_f = s0
        .create(CreateReq {
            parent: InodeId::ROOT,
            name: "v1_chk_unlink".into(),
            mode: 0o644,
            uid: 0,
            gid: 0,
            session_id: 703,
            handle_id: 1,
            callback_endpoint: None,
            expected_size: None,
            alloc_view_id: 1,
        })
        .await
        .unwrap()
        .attr;
    s0.close_file(CloseFileReq {
        inode_id: v1_chk_f.inode_id,
        session_id: 703,
        handle_id: 1,
        write: true,
        final_size: Some(0),
        observed_truncate_seq: v1_chk_f.truncate_seq,
    })
    .await
    .unwrap();
    write_v1(
        s0,
        NamespaceCmdV1::UnlinkChecked {
            req: zulufs_common::CheckedUnlinkReq {
                req: UnlinkReq {
                    parent: InodeId::ROOT,
                    name: "v1_chk_unlink".into(),
                },
                caller_uid: 0,
                expected_inode: v1_chk_f.inode_id,
            },
            remote_target_uid: None,
        },
    )
    .await
    .unwrap();
    let v1_chk_rm_dir = s0
        .mkdir(MkdirReq {
            parent: InodeId::ROOT,
            name: "v1_chk_rm_dir".into(),
            mode: 0o755,
            uid: 0,
            gid: 0,
        })
        .await
        .unwrap()
        .attr
        .inode_id;
    write_v1(
        s0,
        NamespaceCmdV1::FreezeEmptyPartition(FreezeEmptyPartitionReqV1 {
            dir_ino: v1_chk_rm_dir,
            lease_ms: 5_000,
        }),
    )
    .await
    .unwrap();
    write_v1(
        s0,
        NamespaceCmdV1::RmdirSplitDirChecked {
            parent: InodeId::ROOT,
            name: "v1_chk_rm_dir".into(),
            target_dir_ino: v1_chk_rm_dir,
            partition_shards: vec![HomeShardId(0)],
            expected_partition_epoch: 0,
            caller_uid: 0,
            remote_target_uid: None,
        },
    )
    .await
    .unwrap();
    write_v1(
        s0,
        NamespaceCmdV1::CrossShardRenameCommitChecked {
            req: CrossShardRenameCommitReqV1 {
                action: CrossShardRenameActionV1::InstallDstChecked {
                    intent_id: 703_001,
                    dst_parent: InodeId::ROOT,
                    dst_name: "v1_chk_inst_dst".into(),
                    entry: DirEntry {
                        inode_id: v1_ren_f.inode_id,
                        file_type: FileType::Regular,
                        name: bytes::Bytes::from_static(b"v1_chk_inst_dst"),
                    },
                    caller_uid: 0,
                    expected_dst: zulufs_common::ExpectedDentry::Absent,
                },
            },
            remote_target_uid: None,
        },
    )
    .await
    .unwrap();

    // Re-seed `KEY_NS_COUNTERS` with V1 layout right before restart so post-restart `load_counters`
    // also exercises the V1 fallback after the V1 Raft writes above.
    kv.put(
        s0.cfs().state_cf,
        KEY_NS_COUNTERS,
        &encode_compact(&NamespaceCountersV1 {
            next_local_seq: 600,
            next_reclaim_task_id: 12,
            next_outbox_op_id: 25,
        })
        .unwrap(),
    )
    .await
    .unwrap();

    // Restart MetaServer on the same `kv` to run `reload_from_kv` over the raw V1 records!
    srv.shutdown().await;
    let srv2 = start_on(Arc::clone(&kv), false).await;
    let s0_2 = srv2.namespace_shard(HomeShardId(0)).unwrap();

    assert!(
        s0_2.get_dir_meta(GetDirMetaReq { dir_ino: v1_dir })
            .await
            .is_ok(),
        "V1 DirMeta must decode cleanly after restart"
    );
    let trash_all = s0_2.list_trash().await.unwrap().items;
    assert!(
        trash_all.iter().any(|t| t.op_id == v1_trash_op),
        "V1 TrashRecord without HE/ index must remain visible after reload"
    );
    assert!(
        trash_all.iter().any(|t| t.inode_id == v1_chk_f.inode_id),
        "V1 UnlinkChecked must move entry into Trash using default trash retention"
    );
    assert!(
        s0_2.lookup_dentry(LookupReq {
            parent: InodeId::ROOT,
            name: "v1_chk_rm_dir".into(),
        })
        .await
        .unwrap()
        .attr
        .is_none(),
        "V1 RmdirSplitDirChecked must remove the empty frozen directory"
    );
    assert_eq!(
        s0_2.lookup_dentry(LookupReq {
            parent: InodeId::ROOT,
            name: "v1_chk_inst_dst".into(),
        })
        .await
        .unwrap()
        .attr
        .map(|a| a.inode_id),
        Some(v1_ren_f.inode_id),
        "V1 InstallDstChecked must install the destination dentry"
    );
    // Verify `by_quota_root` was rebuilt on reload via quota-pressure trash eviction on `qdir`!
    let ev_f = s0_2
        .create(CreateReq {
            parent: qdir,
            name: "trigger_evict.bin".into(),
            mode: 0o644,
            uid: 0,
            gid: 0,
            session_id: 703,
            handle_id: 1,
            callback_endpoint: None,
            expected_size: None,
            alloc_view_id: 1,
        })
        .await
        .unwrap()
        .attr;
    s0_2.commit_write_barrier(CommitWriteBarrierReq {
        inode_id: ev_f.inode_id,
        session_id: 703,
        min_size: 65_000,
        observed_truncate_seq: ev_f.truncate_seq,
    })
    .await
    .expect("rebuilt by_quota_root index from V1 TrashRecord must allow quota-pressure eviction");
    assert!(
        !s0_2
            .list_trash()
            .await
            .unwrap()
            .items
            .iter()
            .any(|t| t.op_id == v1_trash_op),
        "v1_trash_op must have been evicted under quota pressure using rebuilt by_quota_root"
    );
    s0_2.close_file(CloseFileReq {
        inode_id: ev_f.inode_id,
        session_id: 703,
        handle_id: 1,
        write: true,
        final_size: Some(65_000),
        observed_truncate_seq: ev_f.truncate_seq,
    })
    .await
    .unwrap();
    let _ = s0_2.sweep_expired_freezes_and_trash().await.unwrap();
    let _ = s0_2.run_outbox_delivery_pass().await.unwrap();
    let moved_dm = s0_2
        .get_dir_meta(GetDirMetaReq { dir_ino: moved_dir })
        .await
        .unwrap()
        .dir_meta;
    assert_eq!(moved_dm.parent_ino, target_dir);
    srv2.shutdown().await;
}

/// Regression test verifying monotonic `frozen_until_ms` in `FreezeEmptyPartition`,
/// CAS-fenced `UnfreezePartition` (`expected_frozen_until_ms`), and `RmdirSplitDir` rejecting
/// `!deleting` with `Busy` while preserving `StaleDirPartitionEpoch` on partition mismatch.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn fenced_unfreeze_partition_and_rmdir_split_dir_deleting_guard() {
    use zulufs_common::{DirectoryPartitionRange, FreezeEmptyPartitionReq, UnfreezePartitionReq};

    let srv = start_sharded_meta(&[0, 1], 0, 0).await;
    let s0 = srv.namespace_shard(HomeShardId(0)).unwrap();
    let d = s0
        .mkdir(MkdirReq {
            parent: InodeId::ROOT,
            name: "fenced_unfreeze_dir".into(),
            mode: 0o755,
            uid: 0,
            gid: 0,
        })
        .await
        .unwrap()
        .attr
        .inode_id;
    let dm0 = s0
        .get_dir_meta(GetDirMetaReq { dir_ino: d })
        .await
        .unwrap()
        .dir_meta;

    let freeze_at = |ts_ms: u64, lease_ms: u64| {
        let s0 = Arc::clone(s0);
        let parts = dm0.partitions.clone();
        async move {
            s0.raft()
                .client_write(MetaRaftRequest {
                    proposed_ts_ms: ts_ms,
                    payload: zulufs_common::encode_compact(&NamespaceCmd::FreezeEmptyPartition(
                        FreezeEmptyPartitionReq {
                            dir_ino: d,
                            lease_ms,
                            expected_partitions: parts,
                        },
                    ))
                    .unwrap(),
                })
                .await
                .unwrap()
                .data
        }
    };

    let f1: zulufs_common::FreezeEmptyPartitionResp = match freeze_at(10_000, 8_000).await {
        zulufs_meta::MetaRaftResponse::Ok(raw) => zulufs_common::decode_compact(&raw).unwrap(),
        other => panic!("expected Ok(FreezeEmptyPartitionResp), got {other:?}"),
    };
    assert_eq!(f1.frozen_until_ms, 18_000);

    // A concurrent freeze while the lease is still active (`ts = 12_000 < 18_000`) returns `Busy`.
    assert!(
        matches!(
            freeze_at(12_000, 1_000).await,
            zulufs_meta::MetaRaftResponse::Err(zulufs_common::WireRpcError::Busy(_))
        ),
        "concurrent FreezeEmptyPartition during active lease must return Busy"
    );

    // After lease expiry (`ts = 18_000`), a shorter lease MUST still advance `frozen_until_ms` monotonically.
    let f2: zulufs_common::FreezeEmptyPartitionResp = match freeze_at(18_000, 1_000).await {
        zulufs_meta::MetaRaftResponse::Ok(raw) => zulufs_common::decode_compact(&raw).unwrap(),
        other => panic!("expected Ok(FreezeEmptyPartitionResp) after expiry, got {other:?}"),
    };
    assert!(
        f2.frozen_until_ms > f1.frozen_until_ms,
        "FreezeEmptyPartition must advance frozen_until_ms monotonically"
    );
    assert_eq!(f2.frozen_until_ms, 19_000);

    // Stale `expected_frozen_until_ms` must NOT unfreeze `d`.
    s0.unfreeze_partition(UnfreezePartitionReq {
        dir_ino: d,
        expected_frozen_until_ms: Some(f1.frozen_until_ms),
    })
    .await
    .unwrap();
    let dm_still = s0
        .get_dir_meta(GetDirMetaReq { dir_ino: d })
        .await
        .unwrap()
        .dir_meta;
    assert!(dm_still.deleting);
    assert_eq!(dm_still.freeze_lease_expires_ms, f2.frozen_until_ms);

    // Matching `expected_frozen_until_ms` releases `deleting`.
    s0.unfreeze_partition(UnfreezePartitionReq {
        dir_ino: d,
        expected_frozen_until_ms: Some(f2.frozen_until_ms),
    })
    .await
    .unwrap();
    let dm_unfrozen = s0
        .get_dir_meta(GetDirMetaReq { dir_ino: d })
        .await
        .unwrap()
        .dir_meta;
    assert!(!dm_unfrozen.deleting);

    // `RmdirSplitDir` with mismatched `expected_partitions` must return `StaleDirPartitionEpoch`.
    let bad_parts = vec![DirectoryPartitionRange {
        start_hash: 0,
        end_hash: u16::MAX,
        owner_shard: HomeShardId(0),
        partition_epoch: 99,
    }];
    let stale_wr = s0
        .raft()
        .client_write(MetaRaftRequest {
            proposed_ts_ms: 1_000,
            payload: zulufs_common::encode_compact(&NamespaceCmd::RmdirSplitDir {
                parent: InodeId::ROOT,
                name: "fenced_unfreeze_dir".into(),
                target_dir_ino: d,
                partition_shards: vec![HomeShardId(0)],
                expected_partitions: bad_parts,
                freeze_expires_at_ms: 60_000,
            })
            .unwrap(),
        })
        .await
        .unwrap();
    assert!(
        matches!(
            stale_wr.data,
            zulufs_meta::MetaRaftResponse::Err(
                zulufs_common::WireRpcError::StaleDirPartitionEpoch { .. }
            )
        ),
        "mismatched expected_partitions must return StaleDirPartitionEpoch, got {:?}",
        stale_wr.data
    );

    // `RmdirSplitDir` on unfrozen (`!deleting`) directory with matching partitions must return `Busy`.
    let busy_wr = s0
        .raft()
        .client_write(MetaRaftRequest {
            proposed_ts_ms: 1_000,
            payload: zulufs_common::encode_compact(&NamespaceCmd::RmdirSplitDir {
                parent: InodeId::ROOT,
                name: "fenced_unfreeze_dir".into(),
                target_dir_ino: d,
                partition_shards: vec![HomeShardId(0)],
                expected_partitions: dm_unfrozen.partitions.clone(),
                freeze_expires_at_ms: 60_000,
            })
            .unwrap(),
        })
        .await
        .unwrap();
    assert!(
        matches!(
            busy_wr.data,
            zulufs_meta::MetaRaftResponse::Err(zulufs_common::WireRpcError::Busy(_))
        ),
        "RmdirSplitDir on !deleting dir must return Busy, got {:?}",
        busy_wr.data
    );

    srv.shutdown().await;
}

/// Regression test verifying:
/// 1. Non-home `InstallPartitionEntries(final_batch: true)` stays fenced even after
///    `installing_expires_ms` is backdated to `1`.
/// 2. Explicit `split_dir_subrange` rejects unconfirmed non-home shards with `Busy`.
/// 3. Delayed `AbortPartitionSplit` cleans ghost uncommitted staging without data loss.
/// 4. `ConfirmPartitionSplit` lifts the fence cleanly.
/// 5. `pre_shard_dir` with repeated `[S0, S1, S0, S1]` makes all partitions immediately readable/writable.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn uncommitted_install_partition_entries_fencing_confirm_delayed_abort_and_multirange_preshard()
 {
    use zulufs_common::{
        ConfirmPartitionSplitReq, DirectoryPartitionRange, InstallPartitionEntriesReq,
    };
    use zulufs_meta::namespace::types::{PREFIX_DIR_META, encode_ino_key};

    let srv = start_sharded_meta(&[0, 1], 0, 0).await;
    let s0 = srv.namespace_shard(HomeShardId(0)).unwrap();
    let s1 = srv.namespace_shard(HomeShardId(1)).unwrap();

    let d = s0
        .mkdir(MkdirReq {
            parent: InodeId::ROOT,
            name: "unconfirmed_install_dir".into(),
            mode: 0o755,
            uid: 0,
            gid: 0,
        })
        .await
        .unwrap()
        .attr
        .inode_id;
    let right = DirectoryPartitionRange {
        start_hash: 0x8000,
        end_hash: u16::MAX,
        owner_shard: HomeShardId(1),
        partition_epoch: 1,
    };
    let nm_hi = find_name_for_half("ghost_entry", true, 0);
    s1.install_partition_entries(InstallPartitionEntriesReq {
        dir_ino: d,
        parent_ino: InodeId::ROOT,
        partition: right,
        quota_root_ino: None,
        entries: vec![DirEntry {
            inode_id: InodeId::from_raw(9_001),
            file_type: zulufs_common::FileType::Regular,
            name: bytes::Bytes::from(nm_hi.clone()),
        }],
        append_batch: false,
        final_batch: true,
    })
    .await
    .unwrap();

    // Backdate `installing_expires_ms = 1` on `s1`: fence MUST stay active until commit/confirm!
    let d_key = encode_ino_key(PREFIX_DIR_META.try_into().unwrap(), d);
    let raw_dm = s1
        .kv()
        .get(s1.cfs().state_cf, &d_key)
        .await
        .unwrap()
        .unwrap();
    let mut dm1: zulufs_common::DirMeta = zulufs_common::decode_compact(&raw_dm).unwrap();
    assert!(dm1.installing_subrange.is_some());
    dm1.installing_expires_ms = 1;
    s1.kv()
        .put(
            s1.cfs().state_cf,
            &d_key,
            &zulufs_common::encode_compact(&dm1).unwrap(),
        )
        .await
        .unwrap();

    assert!(
        matches!(
            s1.lookup(LookupReq {
                parent: d,
                name: nm_hi.clone(),
            })
            .await,
            Err(ZulufsError::StaleDirPartitionEpoch { .. } | ZulufsError::Busy(_))
        ),
        "backdated installing_expires_ms must NOT un-fence reads before ConfirmPartitionSplit"
    );
    assert!(
        matches!(
            s1.create(CreateReq {
                parent: d,
                name: find_name_for_half("blocked_wr", true, 0),
                mode: 0o644,
                uid: 0,
                gid: 0,
                session_id: 801,
                handle_id: 1,
                callback_endpoint: None,
                expected_size: None,
                alloc_view_id: 1,
            })
            .await,
            Err(ZulufsError::StaleDirPartitionEpoch { .. } | ZulufsError::Busy(_))
        ),
        "backdated installing_expires_ms must NOT un-fence writes before ConfirmPartitionSplit"
    );
    assert!(
        matches!(
            s1.split_dir_subrange(SplitDirSubrangeReq {
                dir_ino: d,
                dest_shard: HomeShardId(0),
            })
            .await,
            Err(ZulufsError::Busy(_))
        ),
        "split_dir_subrange must reject unconfirmed non-home shard with Busy"
    );

    // Delayed `AbortPartitionSplit` cleans uncommitted ghost state on `s1`.
    s1.raft()
        .client_write(MetaRaftRequest {
            proposed_ts_ms: 5_000,
            payload: zulufs_common::encode_compact(&NamespaceCmd::ApplyOutboxOp(
                ApplyOutboxOpReq {
                    item: CrossShardOutboxItem {
                        op_id: (55u64 << 47) | 1,
                        target_shard: HomeShardId(1),
                        op: CrossShardOutboxOp::AbortPartitionSplit {
                            dir_ino: d,
                            start_hash: right.start_hash,
                            end_hash: right.end_hash,
                            shipped_epoch: right.partition_epoch,
                            restore_owner_shard: HomeShardId(0),
                        },
                    },
                    sender_acked_watermark: None,
                },
            ))
            .unwrap(),
        })
        .await
        .unwrap();
    assert!(
        s1.get_dir_meta(GetDirMetaReq { dir_ino: d }).await.is_err(),
        "AbortPartitionSplit must remove ghost uncommitted partition state on s1"
    );

    // Re-install at a strictly higher epoch (`partition_epoch: 2` after abort watermark `1`)
    // and confirm via `ConfirmPartitionSplit`: fence lifts cleanly!
    let right_v2 = DirectoryPartitionRange {
        partition_epoch: 2,
        ..right
    };
    s1.install_partition_entries(InstallPartitionEntriesReq {
        dir_ino: d,
        parent_ino: InodeId::ROOT,
        partition: right_v2,
        quota_root_ino: None,
        entries: vec![],
        append_batch: false,
        final_batch: true,
    })
    .await
    .unwrap();
    s1.confirm_partition_split(ConfirmPartitionSplitReq {
        dir_ino: d,
        partition: right_v2,
    })
    .await
    .unwrap();
    let dm_confirmed = s1
        .get_dir_meta(GetDirMetaReq { dir_ino: d })
        .await
        .unwrap()
        .dir_meta;
    assert!(dm_confirmed.installing_subrange.is_none());
    let f_ok = s1
        .create(CreateReq {
            parent: d,
            name: find_name_for_half("after_confirm", true, 0),
            mode: 0o644,
            uid: 0,
            gid: 0,
            session_id: 802,
            handle_id: 1,
            callback_endpoint: None,
            expected_size: None,
            alloc_view_id: 1,
        })
        .await
        .unwrap()
        .attr;
    s1.close_file(CloseFileReq {
        inode_id: f_ok.inode_id,
        session_id: 802,
        handle_id: 1,
        write: true,
        final_size: Some(0),
        observed_truncate_seq: f_ok.truncate_seq,
    })
    .await
    .unwrap();

    // Multi-range `pre_shard_dir` with repeated `[S0, S1, S0, S1]`: all 4 ranges readable/writable!
    let mp = s0
        .mkdir(MkdirReq {
            parent: InodeId::ROOT,
            name: "multirange_preshard".into(),
            mode: 0o755,
            uid: 0,
            gid: 0,
        })
        .await
        .unwrap()
        .attr
        .inode_id;
    s0.pre_shard_dir(PreShardDirReq {
        dir_ino: mp,
        shard_ids: vec![
            HomeShardId(0),
            HomeShardId(1),
            HomeShardId(0),
            HomeShardId(1),
        ],
    })
    .await
    .unwrap();
    let mp_dm = s0
        .get_dir_meta(GetDirMetaReq { dir_ino: mp })
        .await
        .unwrap()
        .dir_meta;
    assert_eq!(mp_dm.partitions.len(), 4);
    for (idx, p) in mp_dm.partitions.iter().enumerate() {
        let nm = find_name_in_range("mp_f", p.start_hash, p.end_hash, idx);
        let owner_ns = srv.namespace_shard(p.owner_shard).unwrap();
        let attr = owner_ns
            .create(CreateReq {
                parent: mp,
                name: nm.clone(),
                mode: 0o644,
                uid: 0,
                gid: 0,
                session_id: 803,
                handle_id: idx as u64 + 1,
                callback_endpoint: None,
                expected_size: None,
                alloc_view_id: 1,
            })
            .await
            .unwrap()
            .attr;
        assert_eq!(
            owner_ns
                .lookup(LookupReq {
                    parent: mp,
                    name: nm,
                })
                .await
                .unwrap()
                .attr
                .inode_id,
            attr.inode_id
        );
        owner_ns
            .close_file(CloseFileReq {
                inode_id: attr.inode_id,
                session_id: 803,
                handle_id: idx as u64 + 1,
                write: true,
                final_size: Some(0),
                observed_truncate_seq: attr.truncate_seq,
            })
            .await
            .unwrap();
    }

    srv.shutdown().await;
}

/// Regression test verifying:
/// 1. Evicting `> 256` `b"KG/"` entries advances `evicted_grant_watermark` monotonically and
///    rejects delayed refunded `InstallQuotaGrant` at the same `quota_epoch`.
/// 2. `> 1024` unconfirmed grant IDs are retained in `pending_confirm_grant_ids` without silent
///    drop and confirmed in `<= 1024`-sized RPC batches.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn quota_grant_evicted_watermark_anti_resurrection_and_chunked_confirm_ids() {
    use std::sync::atomic::AtomicUsize;
    use zulufs_common::{AcquireQuotaGrantReq, RpcOpCode};
    use zulufs_meta::namespace::types::{QuotaGrantRecord, encode_ino_key3};
    use zulufs_transport::{RpcContext, RpcHandler, TcpTransport};

    struct ConfirmCapProxy {
        fwd: Arc<TcpTransport>,
        real_ep: zulufs_transport::EndpointAddr,
        max_confirmed_seen: AtomicUsize,
        saw_confirm_rpc: AtomicUsize,
    }
    impl RpcHandler for ConfirmCapProxy {
        fn handle_rpc(
            &self,
            ctx: RpcContext,
            payload: bytes::Bytes,
        ) -> std::pin::Pin<
            Box<dyn std::future::Future<Output = zulufs_common::Result<bytes::Bytes>> + Send + '_>,
        > {
            Box::pin(async move {
                if ctx.header.op_code == RpcOpCode::NsAcquireQuotaGrant as u16 {
                    let req: AcquireQuotaGrantReq =
                        zulufs_common::decode_compact(strip_auth_envelope(&ctx.header, &payload))?;
                    self.saw_confirm_rpc.fetch_add(1, Ordering::SeqCst);
                    self.max_confirmed_seen
                        .fetch_max(req.confirmed_grant_ids.len(), Ordering::SeqCst);
                }
                self.fwd
                    .call_rpc_frame(&self.real_ep, ctx.header, payload, Duration::from_secs(10))
                    .await
            })
        }
    }

    let srv = start_manual_sweep_meta(&[0, 1], 0, 0).await;
    let s0 = srv.namespace_shard(HomeShardId(0)).unwrap();
    let s1 = srv.namespace_shard(HomeShardId(1)).unwrap();

    let proxy_tcp = TcpTransport::new();
    let proxy = Arc::new(ConfirmCapProxy {
        fwd: Arc::clone(&proxy_tcp),
        real_ep: srv.endpoint().clone(),
        max_confirmed_seen: AtomicUsize::new(0),
        saw_confirm_rpc: AtomicUsize::new(0),
    });
    let proxy_ep = proxy_tcp
        .bind_and_serve("127.0.0.1:0", proxy.clone(), None)
        .await
        .unwrap();
    srv.placement()
        .register_shard(zulufs_common::PlacementRegisterShardReq {
            shard_id: HomeShardId(0),
            endpoints: vec![proxy_ep.as_str().to_owned()],
        })
        .await
        .unwrap();

    let qdir = s0
        .mkdir(MkdirReq {
            parent: InodeId::ROOT,
            name: "q_watermark_test".into(),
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
        max_bytes: 1_000_000,
        max_inodes: 10_000,
    })
    .await
    .unwrap();
    s0.pre_shard_dir(PreShardDirReq {
        dir_ino: qdir,
        shard_ids: vec![HomeShardId(1)],
    })
    .await
    .unwrap();

    // Install and confirm 270 grant IDs so >256 `b"KG/"` entries are evicted and watermark advances.
    let base_gid = (1u64 << 47) | 100;
    for i in 0..270u64 {
        let gid = base_gid + i;
        let prev = if i == 0 { vec![] } else { vec![gid - 1] };
        s1.raft()
            .client_write(MetaRaftRequest {
                proposed_ts_ms: 1_000 + i,
                payload: zulufs_common::encode_compact(&NamespaceCmd::InstallQuotaGrantConfirmed {
                    resp: AcquireQuotaGrantResp {
                        grant_id: gid,
                        quota_root_ino: qdir,
                        quota_epoch: 1,
                        has_quota: true,
                        max_bytes_unlimited: false,
                        max_inodes_unlimited: false,
                        granted_bytes: 10,
                        granted_inodes: 1,
                    },
                    confirmed_grant_ids: prev,
                })
                .unwrap(),
            })
            .await
            .unwrap();
    }
    let kq_key = encode_ino_key3(b"KQ/", qdir);
    let rec_after_evict: QuotaGrantRecord = zulufs_common::decode_compact(
        &s1.kv()
            .get(s1.cfs().state_cf, &kq_key)
            .await
            .unwrap()
            .unwrap(),
    )
    .unwrap();
    assert!(
        rec_after_evict.evicted_grant_watermark >= base_gid,
        "evicting >256 b\"KG/\" entries must advance evicted_grant_watermark"
    );
    let avail_before_replay = rec_after_evict.avail_bytes;
    // Replay evicted grant `base_gid` at the SAME `quota_epoch == 1`: MUST be rejected!
    s1.raft()
        .client_write(MetaRaftRequest {
            proposed_ts_ms: 5_000,
            payload: zulufs_common::encode_compact(&NamespaceCmd::InstallQuotaGrant(
                AcquireQuotaGrantResp {
                    grant_id: base_gid,
                    quota_root_ino: qdir,
                    quota_epoch: 1,
                    has_quota: true,
                    max_bytes_unlimited: false,
                    max_inodes_unlimited: false,
                    granted_bytes: 99_999,
                    granted_inodes: 500,
                },
            ))
            .unwrap(),
        })
        .await
        .unwrap();
    let rec_after_replay: QuotaGrantRecord = zulufs_common::decode_compact(
        &s1.kv()
            .get(s1.cfs().state_cf, &kq_key)
            .await
            .unwrap()
            .unwrap(),
    )
    .unwrap();
    assert_eq!(
        rec_after_replay.avail_bytes, avail_before_replay,
        "delayed grant_id <= evicted_grant_watermark must not resurrect at same epoch"
    );

    // Seed 1,100 unconfirmed grant IDs (zero silent drops) and trigger a remote grant RPC on s1.
    let mut big_rec = rec_after_replay;
    let seed_base = (1u64 << 47) | 50_000;
    big_rec.pending_confirm_grant_ids = (0..1_100u64).map(|i| seed_base + i).collect();
    big_rec.avail_bytes = 0;
    s1.kv()
        .put(
            s1.cfs().state_cf,
            &kq_key,
            &zulufs_common::encode_compact(&big_rec).unwrap(),
        )
        .await
        .unwrap();

    // Force `s1` to send `NsAcquireQuotaGrant` through `proxy`.
    let f = s1
        .create(CreateReq {
            parent: qdir,
            name: "chunked_confirm.bin".into(),
            mode: 0o644,
            uid: 0,
            gid: 0,
            session_id: 901,
            handle_id: 1,
            callback_endpoint: None,
            expected_size: None,
            alloc_view_id: 1,
        })
        .await
        .unwrap()
        .attr;
    s1.commit_write_barrier(CommitWriteBarrierReq {
        inode_id: f.inode_id,
        session_id: 901,
        min_size: 4_096,
        observed_truncate_seq: f.truncate_seq,
    })
    .await
    .unwrap();
    assert!(proxy.saw_confirm_rpc.load(Ordering::SeqCst) >= 1);
    assert!(
        proxy.max_confirmed_seen.load(Ordering::SeqCst) <= 1024,
        "confirmed_grant_ids per RPC must be capped at <= 1024"
    );
    let after_batch: QuotaGrantRecord = zulufs_common::decode_compact(
        &s1.kv()
            .get(s1.cfs().state_cf, &kq_key)
            .await
            .unwrap()
            .unwrap(),
    )
    .unwrap();
    assert!(
        after_batch
            .pending_confirm_grant_ids
            .contains(&(seed_base + 1_099)),
        "excess unconfirmed grant IDs beyond 1024 must remain retained until confirmed"
    );
    s1.close_file(CloseFileReq {
        inode_id: f.inode_id,
        session_id: 901,
        handle_id: 1,
        write: true,
        final_size: Some(4_096),
        observed_truncate_seq: f.truncate_seq,
    })
    .await
    .unwrap();

    proxy_tcp.shutdown();
    srv.shutdown().await;
}

/// Regression test verifying cross-shard directory rename intent locks (`b"DL/"`):
/// 1. Concurrent `mv /a /b/a` vs `mv /b /a/b` across shards cannot form a cycle.
/// 2. Same-shard rename rejects a locked ancestor with `Busy`.
/// 3. Back-to-back cross-shard directory moves preserve the final `parent_ino`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cross_shard_dir_rename_locks_prevent_cycles_and_preserve_parent_updates() {
    use zulufs_common::{DirRenameLockAction, DirRenameLockReq};

    let srv = start_sharded_meta(&[0, 1], 0, 0).await;
    let s0 = srv.namespace_shard(HomeShardId(0)).unwrap();
    let s1 = srv.namespace_shard(HomeShardId(1)).unwrap();

    s0.pre_shard_dir(PreShardDirReq {
        dir_ino: InodeId::ROOT,
        shard_ids: vec![HomeShardId(0), HomeShardId(1)],
    })
    .await
    .unwrap();
    let a_name = find_name_for_half("dir_a", false, 0);
    let b_name = find_name_for_half("dir_b", true, 0);
    let a = s0
        .mkdir(MkdirReq {
            parent: InodeId::ROOT,
            name: a_name.clone(),
            mode: 0o755,
            uid: 0,
            gid: 0,
        })
        .await
        .unwrap()
        .attr
        .inode_id;
    let b = s1
        .mkdir(MkdirReq {
            parent: InodeId::ROOT,
            name: b_name.clone(),
            mode: 0o755,
            uid: 0,
            gid: 0,
        })
        .await
        .unwrap()
        .attr
        .inode_id;

    // 1) Same-shard rename rejects locked ancestor with `Busy`.
    let sub_a = s0
        .mkdir(MkdirReq {
            parent: a,
            name: "sub_a".into(),
            mode: 0o755,
            uid: 0,
            gid: 0,
        })
        .await
        .unwrap()
        .attr
        .inode_id;
    let sub_dst = s0
        .mkdir(MkdirReq {
            parent: InodeId::ROOT,
            name: find_name_for_half("sub_dst", false, 1),
            mode: 0o755,
            uid: 0,
            gid: 0,
        })
        .await
        .unwrap()
        .attr
        .inode_id;
    // 1a) Same-shard rename rejects locked moved directory (`sub_a`) with `Busy`.
    s0.dir_rename_lock(DirRenameLockReq {
        dir_ino: sub_a,
        intent_id: 42_001,
        action: DirRenameLockAction::Acquire { lease_ms: 5_000 },
    })
    .await
    .unwrap();
    let locked_src_err = s0
        .rename(RenameReq {
            src_parent: a,
            src_name: "sub_a".into(),
            dst_parent: sub_dst,
            dst_name: "sub_a_moved".into(),
        })
        .await
        .expect_err("same-shard rename must reject locked moved directory with Busy");
    assert!(matches!(locked_src_err, ZulufsError::Busy(_)));
    s0.dir_rename_lock(DirRenameLockReq {
        dir_ino: sub_a,
        intent_id: 42_001,
        action: DirRenameLockAction::Release,
    })
    .await
    .unwrap();

    // 1b) Same-shard rename rejects locked destination ancestor (`sub_dst`) with `Busy`.
    s0.dir_rename_lock(DirRenameLockReq {
        dir_ino: sub_dst,
        intent_id: 42_002,
        action: DirRenameLockAction::Acquire { lease_ms: 5_000 },
    })
    .await
    .unwrap();
    let locked_dst_err = s0
        .rename(RenameReq {
            src_parent: a,
            src_name: "sub_a".into(),
            dst_parent: sub_dst,
            dst_name: "sub_a_moved".into(),
        })
        .await
        .expect_err("same-shard rename must reject locked dst ancestor with Busy");
    assert!(matches!(locked_dst_err, ZulufsError::Busy(_)));
    s0.dir_rename_lock(DirRenameLockReq {
        dir_ino: sub_dst,
        intent_id: 42_002,
        action: DirRenameLockAction::Release,
    })
    .await
    .unwrap();

    // 2) Concurrent opposing cross-shard moves `mv /a /b/a` and `mv /b /a/b` must NOT form a cycle!
    s0.rmdir(zulufs_common::RmdirReq {
        parent: a,
        name: "sub_a".into(),
    })
    .await
    .unwrap();
    s0.pre_shard_dir(PreShardDirReq {
        dir_ino: a,
        shard_ids: vec![HomeShardId(1)],
    })
    .await
    .unwrap();
    s1.pre_shard_dir(PreShardDirReq {
        dir_ino: b,
        shard_ids: vec![HomeShardId(0)],
    })
    .await
    .unwrap();
    let s0_c = Arc::clone(s0);
    let s1_c = Arc::clone(s1);
    let a_n = a_name.clone();
    let b_n = b_name.clone();
    let (r1, r2) = tokio::join!(
        s0_c.rename(RenameReq {
            src_parent: InodeId::ROOT,
            src_name: a_n.clone(),
            dst_parent: b,
            dst_name: "moved_a".into(),
        }),
        s1_c.rename(RenameReq {
            src_parent: InodeId::ROOT,
            src_name: b_n.clone(),
            dst_parent: a,
            dst_name: "moved_b".into(),
        }),
    );
    assert!(
        !(r1.is_ok() && r2.is_ok()),
        "concurrent opposing cross-shard directory moves must not both succeed"
    );
    let _ = s0.run_outbox_delivery_pass().await.unwrap();
    let _ = s1.run_outbox_delivery_pass().await.unwrap();

    // Verify parent chains for both `a` and `b` terminate at `ROOT` without cycles.
    for start in [a, b] {
        let mut cur = start;
        let mut steps = 0;
        while cur != InodeId::ROOT {
            let ns = srv.namespace_shard(cur.home_shard()).unwrap();
            let dm = ns
                .get_dir_meta(GetDirMetaReq { dir_ino: cur })
                .await
                .unwrap()
                .dir_meta;
            cur = dm.parent_ino;
            steps += 1;
            assert!(
                steps < 8,
                "directory parent cycle detected starting at {start:?}"
            );
        }
    }

    // 3) Back-to-back cross-shard moves preserve final `parent_ino`.
    let hop1 = s0
        .mkdir(MkdirReq {
            parent: InodeId::ROOT,
            name: find_name_for_half("hop1", false, 2),
            mode: 0o755,
            uid: 0,
            gid: 0,
        })
        .await
        .unwrap()
        .attr
        .inode_id;
    let hop2 = s1
        .mkdir(MkdirReq {
            parent: InodeId::ROOT,
            name: find_name_for_half("hop2", true, 2),
            mode: 0o755,
            uid: 0,
            gid: 0,
        })
        .await
        .unwrap()
        .attr
        .inode_id;
    let mover_name = find_name_for_half("mover", false, 3);
    let mover = s0
        .mkdir(MkdirReq {
            parent: InodeId::ROOT,
            name: mover_name.clone(),
            mode: 0o755,
            uid: 0,
            gid: 0,
        })
        .await
        .unwrap()
        .attr
        .inode_id;
    s0.rename(RenameReq {
        src_parent: InodeId::ROOT,
        src_name: mover_name,
        dst_parent: hop2,
        dst_name: "m1".into(),
    })
    .await
    .unwrap();
    let _ = s0.run_outbox_delivery_pass().await.unwrap();
    s1.rename(RenameReq {
        src_parent: hop2,
        src_name: "m1".into(),
        dst_parent: hop1,
        dst_name: "m2".into(),
    })
    .await
    .unwrap();
    let _ = s1.run_outbox_delivery_pass().await.unwrap();
    assert_eq!(
        s0.get_dir_meta(GetDirMetaReq { dir_ino: mover })
            .await
            .unwrap()
            .dir_meta
            .parent_ino,
        hop1
    );

    srv.shutdown().await;
}

/// Regression test verifying:
/// 1. Cross-shard `seal_and_atomic_rename` onto an existing directory fails with `IsADirectory`
///    while keeping the writer handle open in `O/{tmp_ino}`.
/// 2. Duplicate filenames in `InstallPartitionEntries(append_batch: true)` do not double-count
///    `local_dentry_count`.
/// 3. `get_dir_quota` accumulates signed multi-shard adjustments in `i128` before clamping once.
/// 4. `apply_purge_trash` on an `nlink == 0` inode does not double-credit quota.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cross_shard_seal_and_atomic_rename_failure_preserves_writer_handle_and_p3_invariants() {
    use zulufs_common::{
        DirectoryPartitionRange, InstallPartitionEntriesReq, SealAndAtomicRenameReq,
    };
    use zulufs_meta::namespace::types::{
        QuotaGrantRecord, QuotaRootLedger, encode_ino_key, encode_ino_key3,
    };

    let srv = start_sharded_meta(&[0, 1, 2], 0, 3_600_000).await;
    let s0 = srv.namespace_shard(HomeShardId(0)).unwrap();
    let s1 = srv.namespace_shard(HomeShardId(1)).unwrap();
    let s2 = srv.namespace_shard(HomeShardId(2)).unwrap();

    // 1) Cross-shard `seal_and_atomic_rename` onto existing directory fails with `IsADirectory`,
    //    keeping `tmp_ino` writer handle open!
    let p_dir = s0
        .mkdir(MkdirReq {
            parent: InodeId::ROOT,
            name: "seal_isadir_parent".into(),
            mode: 0o755,
            uid: 0,
            gid: 0,
        })
        .await
        .unwrap()
        .attr
        .inode_id;
    s0.pre_shard_dir(PreShardDirReq {
        dir_ino: p_dir,
        shard_ids: vec![HomeShardId(0), HomeShardId(1)],
    })
    .await
    .unwrap();
    let tmp_name = find_name_for_half("tmp_isadir", true, 0);
    let dst_dir_name = find_name_for_half("dst_is_dir", false, 0);
    let _existing_dir = s0
        .mkdir(MkdirReq {
            parent: p_dir,
            name: dst_dir_name.clone(),
            mode: 0o755,
            uid: 0,
            gid: 0,
        })
        .await
        .unwrap();
    let tmp_attr = s1
        .create(CreateReq {
            parent: p_dir,
            name: tmp_name.clone(),
            mode: 0o644,
            uid: 0,
            gid: 0,
            session_id: 950,
            handle_id: 7,
            callback_endpoint: None,
            expected_size: None,
            alloc_view_id: 1,
        })
        .await
        .unwrap()
        .attr;
    let seal_err = s0
        .seal_and_atomic_rename(SealAndAtomicRenameReq {
            session_id: 950,
            handle_id: 7,
            tmp_parent: p_dir,
            tmp_name,
            dst_parent: p_dir,
            dst_name: dst_dir_name,
            final_size: 128,
            observed_truncate_seq: tmp_attr.truncate_seq,
        })
        .await
        .expect_err("cross-shard seal onto existing directory must fail with IsADirectory");
    assert!(matches!(seal_err, ZulufsError::IsADirectory(_)));
    assert_eq!(
        s1.getattr(GetattrReq {
            inode_id: tmp_attr.inode_id,
        })
        .await
        .unwrap()
        .writer_count,
        1,
        "failed cross-shard seal_and_atomic_rename must keep writer handle open"
    );
    s1.close_file(CloseFileReq {
        inode_id: tmp_attr.inode_id,
        session_id: 950,
        handle_id: 7,
        write: true,
        final_size: Some(0),
        observed_truncate_seq: tmp_attr.truncate_seq,
    })
    .await
    .unwrap();

    // 2) Duplicate filenames in `InstallPartitionEntries(append_batch: true)` must not double-count.
    let dup_dir = s0
        .mkdir(MkdirReq {
            parent: InodeId::ROOT,
            name: "dup_append_dir".into(),
            mode: 0o755,
            uid: 0,
            gid: 0,
        })
        .await
        .unwrap()
        .attr
        .inode_id;
    let dup_part = DirectoryPartitionRange {
        start_hash: 0x8000,
        end_hash: u16::MAX,
        owner_shard: HomeShardId(1),
        partition_epoch: 1,
    };
    let dup_nm = find_name_for_half("dup_item", true, 0);
    let e_dup = DirEntry {
        inode_id: InodeId::from_raw(555_001),
        file_type: zulufs_common::FileType::Regular,
        name: bytes::Bytes::from(dup_nm),
    };
    s1.install_partition_entries(InstallPartitionEntriesReq {
        dir_ino: dup_dir,
        parent_ino: InodeId::ROOT,
        partition: dup_part,
        quota_root_ino: None,
        entries: vec![e_dup.clone(), e_dup.clone()],
        append_batch: false,
        final_batch: false,
    })
    .await
    .unwrap();
    s1.install_partition_entries(InstallPartitionEntriesReq {
        dir_ino: dup_dir,
        parent_ino: InodeId::ROOT,
        partition: dup_part,
        quota_root_ino: None,
        entries: vec![e_dup],
        append_batch: true,
        final_batch: true,
    })
    .await
    .unwrap();
    assert_eq!(
        s1.get_dir_meta(GetDirMetaReq { dir_ino: dup_dir })
            .await
            .unwrap()
            .dir_meta
            .local_dentry_count,
        1,
        "duplicate filenames across append_batch must not double-count local_dentry_count"
    );

    // 3) `get_dir_quota` accumulates signed multi-shard adjustments in `i128` before clamping once.
    let q_i128 = s0
        .mkdir(MkdirReq {
            parent: InodeId::ROOT,
            name: "q_signed_i128".into(),
            mode: 0o755,
            uid: 0,
            gid: 0,
        })
        .await
        .unwrap()
        .attr
        .inode_id;
    s0.set_dir_quota(SetDirQuotaReq {
        dir_ino: q_i128,
        max_bytes: 100_000,
        max_inodes: 100,
    })
    .await
    .unwrap();
    let f_root = s0
        .create(CreateReq {
            parent: q_i128,
            name: "root_f.bin".into(),
            mode: 0o644,
            uid: 0,
            gid: 0,
            session_id: 951,
            handle_id: 1,
            callback_endpoint: None,
            expected_size: None,
            alloc_view_id: 1,
        })
        .await
        .unwrap()
        .attr;
    s0.close_file(CloseFileReq {
        inode_id: f_root.inode_id,
        session_id: 951,
        handle_id: 1,
        write: true,
        final_size: Some(1_000),
        observed_truncate_seq: f_root.truncate_seq,
    })
    .await
    .unwrap();
    let mut ledger = QuotaRootLedger {
        quota_epoch: 1,
        ..QuotaRootLedger::default()
    };
    ledger.grants_by_shard.insert(HomeShardId(1), (0, 0));
    ledger.grants_by_shard.insert(HomeShardId(2), (0, 0));
    s0.kv()
        .put(
            s0.cfs().state_cf,
            &encode_ino_key3(b"KL/", q_i128),
            &zulufs_common::encode_compact(&ledger).unwrap(),
        )
        .await
        .unwrap();
    let kq_key = encode_ino_key3(b"KQ/", q_i128);
    for (ns, delta_b) in [(&s1, -5_000i64), (&s2, 8_000i64)] {
        let g = QuotaGrantRecord {
            quota_root_ino: q_i128,
            initialized: true,
            quota_epoch: 1,
            net_used_bytes: delta_b,
            ..QuotaGrantRecord::default()
        };
        ns.kv()
            .put(
                ns.cfs().state_cf,
                &kq_key,
                &zulufs_common::encode_compact(&g).unwrap(),
            )
            .await
            .unwrap();
    }
    let q_res = s0
        .get_dir_quota(GetDirQuotaReq { dir_ino: q_i128 })
        .await
        .unwrap()
        .quota
        .unwrap();
    assert_eq!(
        q_res.used_bytes, 4_000,
        "signed multi-shard net adjustments (1000 - 5000 + 8000) must sum in i128 to 4000"
    );

    // 4) `apply_purge_trash` on `nlink == 0` inode must not double-credit quota.
    let q_purge = s0
        .mkdir(MkdirReq {
            parent: InodeId::ROOT,
            name: "q_purge_nlink0".into(),
            mode: 0o755,
            uid: 0,
            gid: 0,
        })
        .await
        .unwrap()
        .attr
        .inode_id;
    s0.set_dir_quota(SetDirQuotaReq {
        dir_ino: q_purge,
        max_bytes: 100_000,
        max_inodes: 100,
    })
    .await
    .unwrap();
    let fp = s0
        .create(CreateReq {
            parent: q_purge,
            name: "fp.bin".into(),
            mode: 0o644,
            uid: 0,
            gid: 0,
            session_id: 952,
            handle_id: 1,
            callback_endpoint: None,
            expected_size: None,
            alloc_view_id: 1,
        })
        .await
        .unwrap()
        .attr;
    s0.close_file(CloseFileReq {
        inode_id: fp.inode_id,
        session_id: 952,
        handle_id: 1,
        write: true,
        final_size: Some(2_000),
        observed_truncate_seq: fp.truncate_seq,
    })
    .await
    .unwrap();
    let fb = s0
        .create(CreateReq {
            parent: q_purge,
            name: "fb.bin".into(),
            mode: 0o644,
            uid: 0,
            gid: 0,
            session_id: 952,
            handle_id: 2,
            callback_endpoint: None,
            expected_size: None,
            alloc_view_id: 1,
        })
        .await
        .unwrap()
        .attr;
    s0.close_file(CloseFileReq {
        inode_id: fb.inode_id,
        session_id: 952,
        handle_id: 2,
        write: true,
        final_size: Some(5_000),
        observed_truncate_seq: fb.truncate_seq,
    })
    .await
    .unwrap();
    s0.unlink(UnlinkReq {
        parent: q_purge,
        name: "fp.bin".into(),
    })
    .await
    .unwrap();
    // Simulate corrupted/already-zero `nlink == 0` inode before purging trash item.
    let ino_key = encode_ino_key(b"I/", fp.inode_id);
    let mut fp_attr = InodeAttr::decode(
        &s0.kv()
            .get(s0.cfs().state_cf, &ino_key)
            .await
            .unwrap()
            .unwrap(),
    )
    .unwrap();
    fp_attr.nlink = 0;
    s0.kv()
        .put(s0.cfs().state_cf, &ino_key, &fp_attr.encode().unwrap())
        .await
        .unwrap();
    let op_fp = s0
        .list_trash()
        .await
        .unwrap()
        .items
        .into_iter()
        .find(|t| t.inode_id == fp.inode_id)
        .unwrap()
        .op_id;
    s0.purge_trash(PurgeTrashReq { op_id: Some(op_fp) })
        .await
        .unwrap();
    let q_after = s0
        .get_dir_quota(GetDirQuotaReq { dir_ino: q_purge })
        .await
        .unwrap()
        .quota
        .unwrap();
    assert_eq!(
        q_after.used_bytes, 7_000,
        "purging an nlink == 0 trash inode must not double-credit quota (5000 baseline + 2000 un-credited)"
    );

    srv.shutdown().await;
}

/// Regression test covering Cycle 2 independent review findings:
/// 1. `apply_recall_quota_grant` pins installed `[1u8]` grants in `pending_ack_recalls` until
///    `ReleaseRecalledQuota` acks `recall_id`, prevents FIFO eviction past `> 256` subsequent
///    grants (no double-refund), and never clears concurrent unconfirmed grants omitted from
///    `req.unconfirmed_grants`.
/// 2. `CrossShardOutboxOp::DropEmptyPartition` skips retiring a directory whose local partition
///    still holds a live dentry, leaving the child intact and completing the outbox item.
/// 3. Cross-shard `InstallDst` hitting a same-inode hard link writes `b"NI/" = [3u8]`, returns
///    `overwritten: Some(ov)` with matching `inode_id`, and neither `rename` nor
///    `sweep_expired_freezes_and_trash` removes the source link.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cycle2_quota_grant_pin_drop_empty_guard_and_same_inode_rename_noop() {
    use zulufs_common::{
        AcquireQuotaGrantResp, CrossShardOutboxItem, CrossShardOutboxOp, CrossShardRenameAction,
        CrossShardRenameCommitReq, CrossShardRenameCommitResp, FileType, RecallQuotaGrantReq,
        RecallQuotaGrantResp, UnconfirmedGrantSpec,
    };
    use zulufs_meta::namespace::types::{
        PREFIX_RENAME_INTENT, QuotaGrantRecord, RenameIntentRecord, encode_ino_key3,
        encode_u64_key, encode_u64_key3,
    };

    let srv = start_sharded_meta(&[0, 1], 0, 0).await;
    let s0 = srv.namespace_shard(HomeShardId(0)).unwrap();
    let s1 = srv.namespace_shard(HomeShardId(1)).unwrap();

    // -------------------------------------------------------------------------
    // 1. Quota Grant `[1u8]` pinning & concurrent `pending_confirm_grant_ids`
    // -------------------------------------------------------------------------
    let qdir = s0
        .mkdir(MkdirReq {
            parent: InodeId::ROOT,
            name: "c2_quota_pin_dir".into(),
            mode: 0o755,
            uid: 0,
            gid: 0,
        })
        .await
        .unwrap()
        .attr
        .inode_id;
    s0.pre_shard_dir(PreShardDirReq {
        dir_ino: qdir,
        shard_ids: vec![HomeShardId(1)],
    })
    .await
    .unwrap();
    s0.set_dir_quota(SetDirQuotaReq {
        dir_ino: qdir,
        max_bytes: 1_000_000,
        max_inodes: 10_000,
    })
    .await
    .unwrap();
    let _ = s0.run_outbox_delivery_pass().await.unwrap();

    let gid_0 = (1u64 << 48) | (1u64 << 47) | 910_000;
    let gid_conc = (1u64 << 48) | (1u64 << 47) | 910_001;
    let r1_id = 920_001u64;
    let r2_id = 920_002u64;
    let r3_id = 920_003u64;

    // Install `gid_0` and concurrent `gid_conc` on `s1`.
    for (idx, gid) in [gid_0, gid_conc].into_iter().enumerate() {
        s1.raft()
            .client_write(MetaRaftRequest {
                proposed_ts_ms: 1_000 + idx as u64,
                payload: zulufs_common::encode_compact(&NamespaceCmd::InstallQuotaGrantConfirmed {
                    resp: AcquireQuotaGrantResp {
                        grant_id: gid,
                        quota_root_ino: qdir,
                        quota_epoch: 2,
                        has_quota: true,
                        max_bytes_unlimited: false,
                        max_inodes_unlimited: false,
                        granted_bytes: 4_096,
                        granted_inodes: 1,
                    },
                    confirmed_grant_ids: Vec::new(),
                })
                .unwrap(),
            })
            .await
            .unwrap();
    }
    // Spend `avail_bytes` to 0 so `R1` does not recall idle balance.
    let kq_key = encode_ino_key3(b"KQ/", qdir);
    let mut kq_spent: QuotaGrantRecord = zulufs_common::decode_compact(
        &s1.kv()
            .get(s1.cfs().state_cf, &kq_key)
            .await
            .unwrap()
            .unwrap(),
    )
    .unwrap();
    kq_spent.avail_bytes = 0;
    kq_spent.avail_inodes = 0;
    s1.kv()
        .put(
            s1.cfs().state_cf,
            &kq_key,
            &zulufs_common::encode_compact(&kq_spent).unwrap(),
        )
        .await
        .unwrap();

    // Run `RecallQuotaGrant(R1)` with ONLY `gid_0` in `unconfirmed_grants` and drop response.
    let r1_wr = s1
        .raft()
        .client_write(MetaRaftRequest {
            proposed_ts_ms: 1_100,
            payload: zulufs_common::encode_compact(&NamespaceCmd::RecallQuotaGrant(
                RecallQuotaGrantReq {
                    recall_id: r1_id,
                    quota_root_ino: qdir,
                    expected_quota_epoch: 2,
                    keep_max_bytes: 0,
                    keep_max_inodes: 0,
                    has_quota: true,
                    max_bytes_unlimited: false,
                    max_inodes_unlimited: false,
                    unconfirmed_grants: vec![UnconfirmedGrantSpec {
                        grant_id: gid_0,
                        granted_bytes: 4_096,
                        granted_inodes: 1,
                    }],
                    acked_recall_ids: Vec::new(),
                },
            ))
            .unwrap(),
        })
        .await
        .unwrap();
    let r1_resp: RecallQuotaGrantResp = match r1_wr.data {
        zulufs_meta::MetaRaftResponse::Ok(b) => zulufs_common::decode_compact(&b).unwrap(),
        other => panic!("unexpected R1 response: {other:?}"),
    };
    assert_eq!(r1_resp.recalled_bytes, 0);

    let kq_after_r1: QuotaGrantRecord = zulufs_common::decode_compact(
        &s1.kv()
            .get(s1.cfs().state_cf, &kq_key)
            .await
            .unwrap()
            .unwrap(),
    )
    .unwrap();
    assert!(
        kq_after_r1.pending_confirm_grant_ids.contains(&gid_conc),
        "concurrent grant omitted from R1.unconfirmed_grants must stay in pending_confirm_grant_ids"
    );
    assert!(
        kq_after_r1
            .pending_ack_recalls
            .get(&r1_id)
            .is_some_and(|d| d.refunded_grant_ids.contains(&gid_0)),
        "installed [1u8] grant gid_0 must be pinned in pending_ack_recalls until R1 is acked"
    );

    // Install & confirm 300 (> 256) newer grants on `s1`.
    let mut prev_confirmed = Vec::new();
    for seq in 1..=300u64 {
        let gid = (1u64 << 48) | (1u64 << 47) | (911_000 + seq);
        s1.raft()
            .client_write(MetaRaftRequest {
                proposed_ts_ms: 2_000 + seq,
                payload: zulufs_common::encode_compact(&NamespaceCmd::InstallQuotaGrantConfirmed {
                    resp: AcquireQuotaGrantResp {
                        grant_id: gid,
                        quota_root_ino: qdir,
                        quota_epoch: 2,
                        has_quota: true,
                        max_bytes_unlimited: false,
                        max_inodes_unlimited: false,
                        granted_bytes: 16,
                        granted_inodes: 0,
                    },
                    confirmed_grant_ids: prev_confirmed,
                })
                .unwrap(),
            })
            .await
            .unwrap();
        prev_confirmed = vec![gid];
    }
    assert_eq!(
        s1.kv()
            .get(s1.cfs().state_cf, &encode_u64_key3(b"KG/", gid_0))
            .await
            .unwrap()
            .as_deref(),
        Some(&[1u8][..]),
        "pinned b\"KG/{gid_0}\" must survive >256 newer grants while R1 is unacked"
    );

    // Retry `RecallQuotaGrant(R2)` with `gid_0` in `unconfirmed_grants`: MUST NOT double-refund!
    let r2_wr = s1
        .raft()
        .client_write(MetaRaftRequest {
            proposed_ts_ms: 3_000,
            payload: zulufs_common::encode_compact(&NamespaceCmd::RecallQuotaGrant(
                RecallQuotaGrantReq {
                    recall_id: r2_id,
                    quota_root_ino: qdir,
                    expected_quota_epoch: 2,
                    keep_max_bytes: 0,
                    keep_max_inodes: 0,
                    has_quota: true,
                    max_bytes_unlimited: false,
                    max_inodes_unlimited: false,
                    unconfirmed_grants: vec![UnconfirmedGrantSpec {
                        grant_id: gid_0,
                        granted_bytes: 4_096,
                        granted_inodes: 1,
                    }],
                    acked_recall_ids: Vec::new(),
                },
            ))
            .unwrap(),
        })
        .await
        .unwrap();
    let r2_resp: RecallQuotaGrantResp = match r2_wr.data {
        zulufs_meta::MetaRaftResponse::Ok(b) => zulufs_common::decode_compact(&b).unwrap(),
        other => panic!("unexpected R2 response: {other:?}"),
    };
    assert_eq!(
        r2_resp.recalled_bytes,
        300 * 16,
        "retried RecallQuotaGrant must recall only the 300*16 idle bytes and never double-refund installed gid_0 (4096)"
    );
    assert_eq!(
        r2_resp.recalled_inodes, 0,
        "retried RecallQuotaGrant must never double-refund installed gid_0's inode grant"
    );

    // Ack `R1` in `R3`: `gid_0` unpins cleanly and is evicted on next install.
    s1.raft()
        .client_write(MetaRaftRequest {
            proposed_ts_ms: 3_100,
            payload: zulufs_common::encode_compact(&NamespaceCmd::RecallQuotaGrant(
                RecallQuotaGrantReq {
                    recall_id: r3_id,
                    quota_root_ino: qdir,
                    expected_quota_epoch: 2,
                    keep_max_bytes: 0,
                    keep_max_inodes: 0,
                    has_quota: true,
                    max_bytes_unlimited: false,
                    max_inodes_unlimited: false,
                    unconfirmed_grants: Vec::new(),
                    acked_recall_ids: vec![r1_id],
                },
            ))
            .unwrap(),
        })
        .await
        .unwrap();
    let gid_final = (1u64 << 48) | (1u64 << 47) | 912_000;
    s1.raft()
        .client_write(MetaRaftRequest {
            proposed_ts_ms: 3_200,
            payload: zulufs_common::encode_compact(&NamespaceCmd::InstallQuotaGrantConfirmed {
                resp: AcquireQuotaGrantResp {
                    grant_id: gid_final,
                    quota_root_ino: qdir,
                    quota_epoch: 2,
                    has_quota: true,
                    max_bytes_unlimited: false,
                    max_inodes_unlimited: false,
                    granted_bytes: 16,
                    granted_inodes: 0,
                },
                confirmed_grant_ids: prev_confirmed,
            })
            .unwrap(),
        })
        .await
        .unwrap();
    let kq_after_ack: QuotaGrantRecord = zulufs_common::decode_compact(
        &s1.kv()
            .get(s1.cfs().state_cf, &kq_key)
            .await
            .unwrap()
            .unwrap(),
    )
    .unwrap();
    assert!(!kq_after_ack.pending_ack_recalls.contains_key(&r1_id));
    assert!(
        s1.kv()
            .get(s1.cfs().state_cf, &encode_u64_key3(b"KG/", gid_0))
            .await
            .unwrap()
            .is_none(),
        "once R1 is acked, gid_0 must unpin and be eligible for FIFO eviction"
    );

    // -------------------------------------------------------------------------
    // 2. `DropEmptyPartition` skips non-empty partition without stalling outbox
    // -------------------------------------------------------------------------
    let non_empty_dir = s0
        .mkdir(MkdirReq {
            parent: InodeId::ROOT,
            name: "c2_non_empty_drop".into(),
            mode: 0o755,
            uid: 0,
            gid: 0,
        })
        .await
        .unwrap()
        .attr
        .inode_id;
    s0.pre_shard_dir(PreShardDirReq {
        dir_ino: non_empty_dir,
        shard_ids: vec![HomeShardId(0), HomeShardId(1)],
    })
    .await
    .unwrap();
    let upper_child = find_name_for_half("live_child", true, 0);
    s1.create(CreateReq {
        parent: non_empty_dir,
        name: upper_child.clone(),
        mode: 0o644,
        uid: 0,
        gid: 0,
        session_id: 970,
        handle_id: 1,
        callback_endpoint: None,
        expected_size: None,
        alloc_view_id: 1,
    })
    .await
    .unwrap();
    s1.apply_outbox_op(ApplyOutboxOpReq {
        item: CrossShardOutboxItem {
            op_id: 930_001,
            target_shard: HomeShardId(1),
            op: CrossShardOutboxOp::DropEmptyPartition {
                dir_ino: non_empty_dir,
            },
        },
        sender_acked_watermark: None,
    })
    .await
    .unwrap();
    assert!(
        s1.lookup(LookupReq {
            parent: non_empty_dir,
            name: upper_child,
        })
        .await
        .is_ok(),
        "DropEmptyPartition must NOT retire a non-empty partition"
    );

    // -------------------------------------------------------------------------
    // 3. Cross-shard same-inode `InstallDst` writes `[3u8]`, returns `Some(ov)`,
    //    and neither `rename` nor `sweep_expired_freezes_and_trash` removes `src`
    // -------------------------------------------------------------------------
    let ren_dir = s0
        .mkdir(MkdirReq {
            parent: InodeId::ROOT,
            name: "c2_same_ino_ren".into(),
            mode: 0o755,
            uid: 0,
            gid: 0,
        })
        .await
        .unwrap()
        .attr
        .inode_id;
    s0.pre_shard_dir(PreShardDirReq {
        dir_ino: ren_dir,
        shard_ids: vec![HomeShardId(0), HomeShardId(1)],
    })
    .await
    .unwrap();
    let src_name = find_name_for_half("src_link", false, 0);
    let dst_name = find_name_for_half("dst_link", true, 0);
    let file_attr = s0
        .create(CreateReq {
            parent: ren_dir,
            name: src_name.clone(),
            mode: 0o644,
            uid: 0,
            gid: 0,
            session_id: 971,
            handle_id: 1,
            callback_endpoint: None,
            expected_size: None,
            alloc_view_id: 1,
        })
        .await
        .unwrap()
        .attr;
    s0.close_file(CloseFileReq {
        inode_id: file_attr.inode_id,
        session_id: 971,
        handle_id: 1,
        write: true,
        final_size: Some(0),
        observed_truncate_seq: file_attr.truncate_seq,
    })
    .await
    .unwrap();
    s0.link(LinkReq {
        inode_id: file_attr.inode_id,
        new_parent: ren_dir,
        new_name: dst_name.clone(),
    })
    .await
    .unwrap();

    // Direct `InstallDst` encountering the same-inode hard link MUST write `[3u8]` and return `Some(ov)`.
    let same_intent_id = 940_001u64;
    let inst_resp: CrossShardRenameCommitResp = s1
        .cross_shard_rename_commit(CrossShardRenameCommitReq {
            action: CrossShardRenameAction::InstallDst {
                intent_id: same_intent_id,
                dst_parent: ren_dir,
                dst_name: dst_name.clone(),
                entry: DirEntry {
                    inode_id: file_attr.inode_id,
                    file_type: FileType::Regular,
                    name: bytes::Bytes::from(src_name.clone()),
                },
                overwritten_dir_freeze: None,
                dir_lock_expires_at_ms: None,
            },
        })
        .await
        .unwrap();
    assert_eq!(
        inst_resp.overwritten.as_ref().map(|ov| ov.inode_id),
        Some(file_attr.inode_id)
    );
    let mut ni_key = [0u8; 11];
    ni_key[0..3].copy_from_slice(b"NI/");
    ni_key[3..11].copy_from_slice(&same_intent_id.to_be_bytes());
    assert_eq!(
        s1.kv()
            .get(s1.cfs().state_cf, &ni_key)
            .await
            .unwrap()
            .as_deref(),
        Some(&[3u8][..]),
        "same-inode InstallDst must record [3u8]"
    );

    // Seed expired `RenameIntentRecord` for `same_intent_id` AND run `sweep_expired_freezes_and_trash`:
    // `AbortRenameInstall` must preserve `[3u8]` and return `None`, so `src_name` is NEVER deleted!
    s0.kv()
        .put(
            s0.cfs().state_cf,
            &encode_u64_key(PREFIX_RENAME_INTENT.try_into().unwrap(), same_intent_id),
            &zulufs_common::encode_compact(&RenameIntentRecord {
                intent_id: same_intent_id,
                src_parent: ren_dir,
                src_name: src_name.clone(),
                src_partition_shard: HomeShardId(0),
                dst_parent: ren_dir,
                dst_name: dst_name.clone(),
                dst_partition_shard: HomeShardId(1),
                moved_inode: file_attr.inode_id,
                moved_file_type: FileType::Regular,
                expires_at_ms: 1,
                observed_parent: Some(ren_dir),
                observed_parent_gen: Some(1),
                locked_dirs: Vec::new(),
            })
            .unwrap(),
        )
        .await
        .unwrap();
    let _ = s0.sweep_expired_freezes_and_trash().await.unwrap();
    assert!(
        s0.lookup(LookupReq {
            parent: ren_dir,
            name: src_name.clone(),
        })
        .await
        .is_ok(),
        "sweep must NOT delete source hard link for same-inode [3u8] rename no-op"
    );

    // Full cross-shard `rename(src_name, dst_name)` on hard links to the same inode is also a no-op!
    s0.rename(RenameReq {
        src_parent: ren_dir,
        src_name: src_name.clone(),
        dst_parent: ren_dir,
        dst_name: dst_name.clone(),
    })
    .await
    .unwrap();
    assert!(
        s0.lookup(LookupReq {
            parent: ren_dir,
            name: src_name,
        })
        .await
        .is_ok(),
        "cross-shard rename of hard link onto same inode must keep source link intact"
    );
    assert!(
        s1.lookup(LookupReq {
            parent: ren_dir,
            name: dst_name,
        })
        .await
        .is_ok(),
        "cross-shard rename of hard link onto same inode must keep destination link intact"
    );

    srv.shutdown().await;
}

/// Regression test for Cycle 3 P1:
/// 1. Same-slot cross-shard `rename(d/f, d/f)` / `rename(d/sub, d/sub)` on `nlink == 1` file and
///    directory hashing to a remote shard (`Shard 1 != coordinator Shard 0`) returns `Ok(())`
///    without creating any `b"M/"` intent; `rename(d/missing, d/missing)` returns `EntryNotFound`;
///    `rename_checked` honors `expected_dst`.
/// 2. Even if expired same-slot `RenameIntentRecord`s reach `sweep_expired_freezes_and_trash`
///    (with `b"NI/" = [3u8]` on `nlink == 1` file or absent `b"NI/"` on a non-empty directory),
///    sweep always probes/fences `b"NI/"` first and NEVER deletes the sole dentry.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cross_shard_same_slot_rename_noop_and_sweep_never_deletes_sole_dentry() {
    use zulufs_common::{CheckedRenameReq, ExpectedDentry, FileType};
    use zulufs_meta::namespace::types::{PREFIX_RENAME_INTENT, RenameIntentRecord, encode_u64_key};

    let srv = start_sharded_meta(&[0, 1], 0, 0).await;
    let s0 = srv.namespace_shard(HomeShardId(0)).unwrap();
    let s1 = srv.namespace_shard(HomeShardId(1)).unwrap();

    let dir = s0
        .mkdir(MkdirReq {
            parent: InodeId::ROOT,
            name: "c3_same_slot".into(),
            mode: 0o755,
            uid: 0,
            gid: 0,
        })
        .await
        .unwrap()
        .attr
        .inode_id;
    s0.pre_shard_dir(PreShardDirReq {
        dir_ino: dir,
        shard_ids: vec![HomeShardId(0), HomeShardId(1)],
    })
    .await
    .unwrap();

    let f_name = find_name_for_half("c3_file", true, 0);
    let sub_name = find_name_for_half("c3_sub", true, 0);
    let missing_name = find_name_for_half("c3_missing", true, 0);

    let f_attr = s1
        .create(CreateReq {
            parent: dir,
            name: f_name.clone(),
            mode: 0o644,
            uid: 0,
            gid: 0,
            session_id: 981,
            handle_id: 1,
            callback_endpoint: None,
            expected_size: None,
            alloc_view_id: 1,
        })
        .await
        .unwrap()
        .attr;
    s1.close_file(CloseFileReq {
        inode_id: f_attr.inode_id,
        session_id: 981,
        handle_id: 1,
        write: true,
        final_size: Some(0),
        observed_truncate_seq: f_attr.truncate_seq,
    })
    .await
    .unwrap();
    assert_eq!(f_attr.nlink, 1);

    let sub_attr = s1
        .mkdir(MkdirReq {
            parent: dir,
            name: sub_name.clone(),
            mode: 0o755,
            uid: 0,
            gid: 0,
        })
        .await
        .unwrap()
        .attr;
    let child_attr = s1
        .create(CreateReq {
            parent: sub_attr.inode_id,
            name: "child.bin".into(),
            mode: 0o644,
            uid: 0,
            gid: 0,
            session_id: 981,
            handle_id: 2,
            callback_endpoint: None,
            expected_size: None,
            alloc_view_id: 1,
        })
        .await
        .unwrap()
        .attr;
    s1.close_file(CloseFileReq {
        inode_id: child_attr.inode_id,
        session_id: 981,
        handle_id: 2,
        write: true,
        final_size: Some(0),
        observed_truncate_seq: child_attr.truncate_seq,
    })
    .await
    .unwrap();

    // 1. Same-slot renames via coordinator Shard 0 (where `src_part_shard == dst_part_shard == 1`).
    s0.rename(RenameReq {
        src_parent: dir,
        src_name: f_name.clone(),
        dst_parent: dir,
        dst_name: f_name.clone(),
    })
    .await
    .unwrap();
    s0.rename(RenameReq {
        src_parent: dir,
        src_name: sub_name.clone(),
        dst_parent: dir,
        dst_name: sub_name.clone(),
    })
    .await
    .unwrap();
    assert!(matches!(
        s0.rename(RenameReq {
            src_parent: dir,
            src_name: missing_name.clone(),
            dst_parent: dir,
            dst_name: missing_name,
        })
        .await,
        Err(ZulufsError::EntryNotFound(_))
    ));
    s0.rename_checked(CheckedRenameReq {
        req: RenameReq {
            src_parent: dir,
            src_name: f_name.clone(),
            dst_parent: dir,
            dst_name: f_name.clone(),
        },
        caller_uid: 0,
        expected_src_inode: f_attr.inode_id,
        expected_dst: ExpectedDentry::Inode(f_attr.inode_id),
    })
    .await
    .unwrap();
    assert!(matches!(
        s0.rename_checked(CheckedRenameReq {
            req: RenameReq {
                src_parent: dir,
                src_name: f_name.clone(),
                dst_parent: dir,
                dst_name: f_name.clone(),
            },
            caller_uid: 0,
            expected_src_inode: f_attr.inode_id,
            expected_dst: ExpectedDentry::Absent,
        })
        .await,
        Err(ZulufsError::LockConflict(_))
    ));
    assert!(
        s0.kv()
            .scan_prefix(s0.cfs().state_cf, PREFIX_RENAME_INTENT)
            .await
            .unwrap()
            .is_empty(),
        "same-slot cross-shard rename must not record any b\"M/\" intent"
    );

    // 2. Synthetic expired same-slot RenameIntentRecords reaching sweep:
    //    (a) nlink == 1 file with b"NI/" = [3u8] on Shard 1
    //    (b) non-empty directory with absent b"NI/" on Shard 1
    let file_intent_id = 950_001u64;
    let dir_intent_id = 950_002u64;
    let mut ni_file_key = [0u8; 11];
    ni_file_key[0..3].copy_from_slice(b"NI/");
    ni_file_key[3..11].copy_from_slice(&file_intent_id.to_be_bytes());
    s1.kv()
        .put(s1.cfs().state_cf, &ni_file_key, &[3u8])
        .await
        .unwrap();

    s0.kv()
        .put(
            s0.cfs().state_cf,
            &encode_u64_key(PREFIX_RENAME_INTENT.try_into().unwrap(), file_intent_id),
            &zulufs_common::encode_compact(&RenameIntentRecord {
                intent_id: file_intent_id,
                src_parent: dir,
                src_name: f_name.clone(),
                src_partition_shard: HomeShardId(1),
                dst_parent: dir,
                dst_name: f_name.clone(),
                dst_partition_shard: HomeShardId(1),
                moved_inode: f_attr.inode_id,
                moved_file_type: FileType::Regular,
                expires_at_ms: 1,
                observed_parent: Some(dir),
                observed_parent_gen: Some(1),
                locked_dirs: Vec::new(),
            })
            .unwrap(),
        )
        .await
        .unwrap();
    s0.kv()
        .put(
            s0.cfs().state_cf,
            &encode_u64_key(PREFIX_RENAME_INTENT.try_into().unwrap(), dir_intent_id),
            &zulufs_common::encode_compact(&RenameIntentRecord {
                intent_id: dir_intent_id,
                src_parent: dir,
                src_name: sub_name.clone(),
                src_partition_shard: HomeShardId(1),
                dst_parent: dir,
                dst_name: sub_name.clone(),
                dst_partition_shard: HomeShardId(1),
                moved_inode: sub_attr.inode_id,
                moved_file_type: FileType::Directory,
                expires_at_ms: 1,
                observed_parent: Some(dir),
                observed_parent_gen: Some(1),
                locked_dirs: Vec::new(),
            })
            .unwrap(),
        )
        .await
        .unwrap();

    let _ = s0.sweep_expired_freezes_and_trash().await.unwrap();
    assert!(
        s0.kv()
            .scan_prefix(s0.cfs().state_cf, PREFIX_RENAME_INTENT)
            .await
            .unwrap()
            .is_empty(),
        "sweep must clear both synthetic same-slot intents after fencing NI/"
    );
    assert_eq!(
        s1.lookup(LookupReq {
            parent: dir,
            name: f_name,
        })
        .await
        .unwrap()
        .attr
        .inode_id,
        f_attr.inode_id,
        "sweep must NEVER delete sole nlink==1 dentry for same-slot intent"
    );
    assert_eq!(
        s1.lookup(LookupReq {
            parent: dir,
            name: sub_name,
        })
        .await
        .unwrap()
        .attr
        .inode_id,
        sub_attr.inode_id,
        "sweep must NEVER delete directory dentry for same-slot intent"
    );
    assert_eq!(
        s1.lookup(LookupReq {
            parent: sub_attr.inode_id,
            name: "child.bin".into(),
        })
        .await
        .unwrap()
        .attr
        .inode_id,
        child_attr.inode_id,
        "directory subtree must remain intact after same-slot intent sweep"
    );

    srv.shutdown().await;
}

/// Regression test for Codex Security Review (`PRRT_kwDOWc4Yj87KWAj9`):
/// 1. Provably impossible sparse expansion (`truncate > max_bytes`) on both root and remote shards
///    is rejected with `QuotaExceeded` and `0` `NsListQuotaTrash` RPCs, leaving retained trash intact.
/// 2. Deficit `<= max_bytes` that exceeds retained trash rejects with `QuotaExceeded` while keeping
///    retained trash intact and bounding total `NsListQuotaTrash` page RPCs.
/// 3. Operations on an unrelated quota root (`qroot_b`) succeed cleanly alongside `qroot` pressure.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn quota_pressure_rejects_impossible_expansion_without_trash_scan_and_bounds_scan_budget() {
    use std::sync::atomic::{AtomicU64, Ordering};
    use zulufs_common::{PlacementRegisterShardReq, RpcOpCode, TruncateReq};

    let srv_s0 = start_manual_sweep_meta(&[0], 0, 3_600_000).await;
    let s0 = srv_s0.namespace_shard(HomeShardId(0)).unwrap();

    let srv_s1 = MetaServer::start(
        MetaServerConfig {
            node_id: 1,
            bind_addr: "127.0.0.1:0".into(),
            shards: vec![HomeShardId(1)],
            host_placement: false,
            placement_endpoints: vec![srv_s0.endpoint().clone()],
            namespace: NamespaceConfig {
                home_shard: HomeShardId(1),
                session_grace_ms: 60_000,
                split_threshold: 0,
                trash_retention_ms: 3_600_000,
            },
            background_sweep_interval: Duration::from_secs(3600),
            ..MetaServerConfig::default()
        },
        Arc::new(MemoryEngine::new()),
    )
    .await
    .unwrap();
    let mut mem_s1 = BTreeMap::new();
    mem_s1.insert(1, srv_s1.endpoint().clone());
    srv_s1.initialize_cluster(mem_s1).await.unwrap();
    while !srv_s1.namespace_shard(HomeShardId(1)).unwrap().is_leader() {
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let s1 = srv_s1.namespace_shard(HomeShardId(1)).unwrap();

    struct TrashCallCounterProxy {
        fwd_tcp: Arc<zulufs_transport::TcpTransport>,
        real_ep: zulufs_transport::EndpointAddr,
        list_trash_calls: AtomicU64,
    }
    impl zulufs_transport::RpcHandler for TrashCallCounterProxy {
        fn handle_rpc(
            &self,
            ctx: zulufs_transport::RpcContext,
            payload: bytes::Bytes,
        ) -> std::pin::Pin<
            Box<dyn std::future::Future<Output = zulufs_common::Result<bytes::Bytes>> + Send + '_>,
        > {
            Box::pin(async move {
                if ctx.header.op_code == RpcOpCode::NsListQuotaTrash as u16 {
                    self.list_trash_calls.fetch_add(1, Ordering::SeqCst);
                }
                self.fwd_tcp
                    .call_rpc_frame(&self.real_ep, ctx.header, payload, Duration::from_secs(5))
                    .await
            })
        }
    }

    let proxy_tcp = zulufs_transport::TcpTransport::new();
    let proxy = Arc::new(TrashCallCounterProxy {
        fwd_tcp: Arc::clone(&proxy_tcp),
        real_ep: srv_s1.endpoint().clone(),
        list_trash_calls: AtomicU64::new(0),
    });
    let proxy_ep = proxy_tcp
        .bind_and_serve("127.0.0.1:0", Arc::clone(&proxy) as _, None)
        .await
        .unwrap();
    srv_s0
        .placement()
        .register_shard(PlacementRegisterShardReq {
            shard_id: HomeShardId(1),
            endpoints: vec![proxy_ep.as_str().to_owned()],
        })
        .await
        .unwrap();

    let qroot = s0
        .mkdir(MkdirReq {
            parent: InodeId::ROOT,
            name: "qroot_bounded".into(),
            mode: 0o755,
            uid: 0,
            gid: 0,
        })
        .await
        .unwrap()
        .attr
        .inode_id;
    s0.pre_shard_dir(PreShardDirReq {
        dir_ino: qroot,
        shard_ids: vec![HomeShardId(0), HomeShardId(1)],
    })
    .await
    .unwrap();
    s0.set_dir_quota(SetDirQuotaReq {
        dir_ino: qroot,
        max_bytes: 200_000,
        max_inodes: 4_096,
    })
    .await
    .unwrap();
    let _ = s0.run_outbox_delivery_pass().await.unwrap();

    // Populate retained trash on Shard 1 (4 files * 10,000 B = 40,000 B total).
    for i in 0..4u32 {
        let nm = find_name_for_half("qtrash", true, i);
        let a = s1
            .create(CreateReq {
                parent: qroot,
                name: nm.clone(),
                mode: 0o644,
                uid: 0,
                gid: 0,
                session_id: 990,
                handle_id: (i + 1) as u64,
                callback_endpoint: None,
                expected_size: None,
                alloc_view_id: 1,
            })
            .await
            .unwrap()
            .attr;
        s1.close_file(CloseFileReq {
            inode_id: a.inode_id,
            session_id: 990,
            handle_id: (i + 1) as u64,
            write: true,
            final_size: None,
            observed_truncate_seq: a.truncate_seq,
        })
        .await
        .unwrap();
        s1.truncate(TruncateReq {
            inode_id: a.inode_id,
            new_size: 10_000,
        })
        .await
        .unwrap();
        s1.unlink(UnlinkReq {
            parent: qroot,
            name: nm,
        })
        .await
        .unwrap();
    }
    let _ = s1.run_outbox_delivery_pass().await.unwrap();
    let initial_trash_count = s1
        .list_trash()
        .await
        .unwrap()
        .items
        .iter()
        .filter(|r| r.original_parent == qroot)
        .count();
    assert_eq!(initial_trash_count, 4);

    // Live files on Shard 0 and Shard 1.
    let f0_nm = find_name_for_half("qlive_s0", false, 0);
    let f0_a = s0
        .create(CreateReq {
            parent: qroot,
            name: f0_nm,
            mode: 0o644,
            uid: 0,
            gid: 0,
            session_id: 991,
            handle_id: 1,
            callback_endpoint: None,
            expected_size: None,
            alloc_view_id: 1,
        })
        .await
        .unwrap()
        .attr;
    s0.close_file(CloseFileReq {
        inode_id: f0_a.inode_id,
        session_id: 991,
        handle_id: 1,
        write: true,
        final_size: None,
        observed_truncate_seq: f0_a.truncate_seq,
    })
    .await
    .unwrap();

    let f1_nm = find_name_for_half("qlive_s1", true, 0);
    let f1_a = s1
        .create(CreateReq {
            parent: qroot,
            name: f1_nm,
            mode: 0o644,
            uid: 0,
            gid: 0,
            session_id: 992,
            handle_id: 1,
            callback_endpoint: None,
            expected_size: None,
            alloc_view_id: 1,
        })
        .await
        .unwrap()
        .attr;
    s1.close_file(CloseFileReq {
        inode_id: f1_a.inode_id,
        session_id: 992,
        handle_id: 1,
        write: true,
        final_size: None,
        observed_truncate_seq: f1_a.truncate_seq,
    })
    .await
    .unwrap();

    // Part A: Provably impossible sparse expansion (> max_bytes) performs 0 NsListQuotaTrash RPCs!
    proxy.list_trash_calls.store(0, Ordering::SeqCst);
    assert!(matches!(
        s0.truncate(TruncateReq {
            inode_id: f0_a.inode_id,
            new_size: 500_000,
        })
        .await,
        Err(ZulufsError::QuotaExceeded(_))
    ));
    assert!(matches!(
        s1.truncate(TruncateReq {
            inode_id: f1_a.inode_id,
            new_size: 500_000,
        })
        .await,
        Err(ZulufsError::QuotaExceeded(_))
    ));
    assert_eq!(
        proxy.list_trash_calls.load(Ordering::SeqCst),
        0,
        "provably impossible expansion (> max_bytes) must not scan retained trash"
    );
    assert_eq!(
        s1.list_trash()
            .await
            .unwrap()
            .items
            .iter()
            .filter(|r| r.original_parent == qroot)
            .count(),
        4
    );

    // Part B: Deficit <= max_bytes that exceeds retained trash (< 50,000 B) fails cleanly,
    // preserves retained trash, and keeps page RPC count strictly bounded.
    s0.truncate(TruncateReq {
        inode_id: f0_a.inode_id,
        new_size: 150_000,
    })
    .await
    .unwrap();
    let f0_second_nm = find_name_for_half("qlive_s0_b", false, 1);
    let f0_b_a = s0
        .create(CreateReq {
            parent: qroot,
            name: f0_second_nm,
            mode: 0o644,
            uid: 0,
            gid: 0,
            session_id: 993,
            handle_id: 1,
            callback_endpoint: None,
            expected_size: None,
            alloc_view_id: 1,
        })
        .await
        .unwrap()
        .attr;
    s0.close_file(CloseFileReq {
        inode_id: f0_b_a.inode_id,
        session_id: 993,
        handle_id: 1,
        write: true,
        final_size: None,
        observed_truncate_seq: f0_b_a.truncate_seq,
    })
    .await
    .unwrap();
    proxy.list_trash_calls.store(0, Ordering::SeqCst);
    assert!(matches!(
        s0.truncate(TruncateReq {
            inode_id: f0_b_a.inode_id,
            new_size: 120_000,
        })
        .await,
        Err(ZulufsError::QuotaExceeded(_))
    ));
    let calls_b = proxy.list_trash_calls.load(Ordering::SeqCst);
    assert!(
        calls_b <= 16,
        "expected bounded NsListQuotaTrash calls, got {calls_b}"
    );
    assert_eq!(
        s1.list_trash()
            .await
            .unwrap()
            .items
            .iter()
            .filter(|r| r.original_parent == qroot)
            .count(),
        4,
        "unreclaimable quota deficit must leave retained trash untouched"
    );

    // Part C: Unrelated quota root operates cleanly under its own per-root lock.
    let qroot_b = s0
        .mkdir(MkdirReq {
            parent: InodeId::ROOT,
            name: "qroot_unrelated".into(),
            mode: 0o755,
            uid: 0,
            gid: 0,
        })
        .await
        .unwrap()
        .attr
        .inode_id;
    s0.set_dir_quota(SetDirQuotaReq {
        dir_ino: qroot_b,
        max_bytes: 100_000,
        max_inodes: 100,
    })
    .await
    .unwrap();
    let fb = s0
        .create(CreateReq {
            parent: qroot_b,
            name: "ok.bin".into(),
            mode: 0o644,
            uid: 0,
            gid: 0,
            session_id: 994,
            handle_id: 1,
            callback_endpoint: None,
            expected_size: None,
            alloc_view_id: 1,
        })
        .await
        .unwrap()
        .attr;
    s0.close_file(CloseFileReq {
        inode_id: fb.inode_id,
        session_id: 994,
        handle_id: 1,
        write: true,
        final_size: None,
        observed_truncate_seq: fb.truncate_seq,
    })
    .await
    .unwrap();
    s0.truncate(TruncateReq {
        inode_id: fb.inode_id,
        new_size: 40_000,
    })
    .await
    .unwrap();

    proxy_tcp.shutdown();
    srv_s1.shutdown().await;
    srv_s0.shutdown().await;
}

/// Regression test for Cycle 4 Codex Code Review findings:
/// 1. `PRRT_kwDOWc4Yj87KWnEV` (P2): Delayed `RecallQuotaGrant` for an evicted `grant_id <=
///    evicted_grant_watermark` must NOT refund missing `b"KG/"` records or pin into `pending_ack_recalls`.
/// 2. `PRRT_kwDOWc4Yj87KWnEc` (P1): Disjoint `InstallPartitionEntries` onto a home shard with a
///    finalized-but-unconfirmed `installing_subrange` must still return `Busy` even after
///    `installing_expires_ms` elapses, until `ConfirmPartitionSplit` clears the old fence.
/// 3. `PRRT_kwDOWc4Yj87KWnEf` (P1): `UpdateLinkIntentDst` rejects expired/cleared intents without
///    resurrecting `b"ML/"`, and `ClearLinkIntent` with `required_fenced_shards` rejects rollback
///    if the destination set grew during sweep.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cycle4_evicted_grant_recall_disjoint_unconfirmed_fence_and_link_intent_reroute_fencing() {
    use zulufs_common::{
        AcquireQuotaGrantResp, ConfirmPartitionSplitReq, DirectoryPartitionRange,
        InstallPartitionEntriesReq, RecallQuotaGrantReq, RecallQuotaGrantResp,
        UnconfirmedGrantSpec,
    };
    use zulufs_meta::namespace::types::{
        LinkIntentRecord, PREFIX_DIR_META, PREFIX_LINK_INTENT, QuotaGrantRecord, encode_ino_key,
        encode_ino_key3, encode_u64_key3,
    };

    let srv = start_manual_sweep_meta(&[0, 1, 2], 0, 0).await;
    let s0 = srv.namespace_shard(HomeShardId(0)).unwrap();
    let s1 = srv.namespace_shard(HomeShardId(1)).unwrap();

    // -------------------------------------------------------------------------
    // Part A: Evicted grant ID <= evicted_grant_watermark is never refunded
    // -------------------------------------------------------------------------
    let qdir = s0
        .mkdir(MkdirReq {
            parent: InodeId::ROOT,
            name: "c4_evicted_grant".into(),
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
        max_bytes: 1_000_000,
        max_inodes: 10_000,
    })
    .await
    .unwrap();
    s0.pre_shard_dir(PreShardDirReq {
        dir_ino: qdir,
        shard_ids: vec![HomeShardId(1)],
    })
    .await
    .unwrap();

    let base_gid = (1u64 << 47) | 500;
    let g1_id = base_gid;
    s1.raft()
        .client_write(MetaRaftRequest {
            proposed_ts_ms: 1_000,
            payload: zulufs_common::encode_compact(&NamespaceCmd::InstallQuotaGrantConfirmed {
                resp: AcquireQuotaGrantResp {
                    grant_id: g1_id,
                    quota_root_ino: qdir,
                    quota_epoch: 1,
                    has_quota: true,
                    max_bytes_unlimited: false,
                    max_inodes_unlimited: false,
                    granted_bytes: 10_000,
                    granted_inodes: 1,
                },
                confirmed_grant_ids: Vec::new(),
            })
            .unwrap(),
        })
        .await
        .unwrap();

    let r1_id = (1u64 << 47) | 9_001;
    let r1_ack_id = (1u64 << 47) | 9_002;
    let _ = s1
        .raft()
        .client_write(MetaRaftRequest {
            proposed_ts_ms: 1_010,
            payload: zulufs_common::encode_compact(&NamespaceCmd::RecallQuotaGrant(
                RecallQuotaGrantReq {
                    recall_id: r1_id,
                    quota_root_ino: qdir,
                    expected_quota_epoch: 1,
                    keep_max_bytes: 0,
                    keep_max_inodes: 0,
                    has_quota: true,
                    max_bytes_unlimited: false,
                    max_inodes_unlimited: false,
                    unconfirmed_grants: vec![UnconfirmedGrantSpec {
                        grant_id: g1_id,
                        granted_bytes: 10_000,
                        granted_inodes: 1,
                    }],
                    acked_recall_ids: Vec::new(),
                },
            ))
            .unwrap(),
        })
        .await
        .unwrap();
    let _ = s1
        .raft()
        .client_write(MetaRaftRequest {
            proposed_ts_ms: 1_020,
            payload: zulufs_common::encode_compact(&NamespaceCmd::RecallQuotaGrant(
                RecallQuotaGrantReq {
                    recall_id: r1_ack_id,
                    quota_root_ino: qdir,
                    expected_quota_epoch: 1,
                    keep_max_bytes: 0,
                    keep_max_inodes: 0,
                    has_quota: true,
                    max_bytes_unlimited: false,
                    max_inodes_unlimited: false,
                    unconfirmed_grants: Vec::new(),
                    acked_recall_ids: vec![r1_id],
                },
            ))
            .unwrap(),
        })
        .await
        .unwrap();

    for i in 1..=265u64 {
        let gid = base_gid + i;
        s1.raft()
            .client_write(MetaRaftRequest {
                proposed_ts_ms: 1_100 + i,
                payload: zulufs_common::encode_compact(&NamespaceCmd::InstallQuotaGrantConfirmed {
                    resp: AcquireQuotaGrantResp {
                        grant_id: gid,
                        quota_root_ino: qdir,
                        quota_epoch: 1,
                        has_quota: true,
                        max_bytes_unlimited: false,
                        max_inodes_unlimited: false,
                        granted_bytes: 10,
                        granted_inodes: 1,
                    },
                    confirmed_grant_ids: vec![gid - 1],
                })
                .unwrap(),
            })
            .await
            .unwrap();
    }
    let kq_key = encode_ino_key3(b"KQ/", qdir);
    let kq_ev: QuotaGrantRecord = zulufs_common::decode_compact(
        &s1.kv()
            .get(s1.cfs().state_cf, &kq_key)
            .await
            .unwrap()
            .unwrap(),
    )
    .unwrap();
    assert!(kq_ev.evicted_grant_watermark >= g1_id);
    assert!(
        s1.kv()
            .get(s1.cfs().state_cf, &encode_u64_key3(b"KG/", g1_id))
            .await
            .unwrap()
            .is_none()
    );

    let replay_raw = s1
        .raft()
        .client_write(MetaRaftRequest {
            proposed_ts_ms: 2_000,
            payload: zulufs_common::encode_compact(&NamespaceCmd::RecallQuotaGrant(
                RecallQuotaGrantReq {
                    recall_id: r1_id,
                    quota_root_ino: qdir,
                    expected_quota_epoch: 1,
                    keep_max_bytes: u64::MAX,
                    keep_max_inodes: u64::MAX,
                    has_quota: true,
                    max_bytes_unlimited: false,
                    max_inodes_unlimited: false,
                    unconfirmed_grants: vec![UnconfirmedGrantSpec {
                        grant_id: g1_id,
                        granted_bytes: 10_000,
                        granted_inodes: 1,
                    }],
                    acked_recall_ids: vec![r1_ack_id],
                },
            ))
            .unwrap(),
        })
        .await
        .unwrap()
        .data;
    let replay_resp: RecallQuotaGrantResp = match replay_raw {
        zulufs_meta::MetaRaftResponse::Ok(b) => zulufs_common::decode_compact(&b).unwrap(),
        other => panic!("unexpected replay response: {other:?}"),
    };
    assert_eq!(replay_resp.recalled_bytes, 0);
    assert_eq!(replay_resp.recalled_inodes, 0);
    assert!(replay_resp.pending_recalls.is_empty());
    assert!(
        s1.kv()
            .get(s1.cfs().state_cf, &encode_u64_key3(b"KG/", g1_id))
            .await
            .unwrap()
            .is_none(),
        "evicted grant_id must not be resurrected as [3u8]"
    );

    // -------------------------------------------------------------------------
    // Part B: Finalized-but-unconfirmed installing_subrange stays fenced on
    //         disjoint installations even after installing_expires_ms elapses
    // -------------------------------------------------------------------------
    let pdir = s0
        .mkdir(MkdirReq {
            parent: InodeId::ROOT,
            name: "c4_disjoint_fence".into(),
            mode: 0o755,
            uid: 0,
            gid: 0,
        })
        .await
        .unwrap()
        .attr
        .inode_id;
    s0.pre_shard_dir(PreShardDirReq {
        dir_ino: pdir,
        shard_ids: vec![
            HomeShardId(0),
            HomeShardId(1),
            HomeShardId(2),
            HomeShardId(0),
        ],
    })
    .await
    .unwrap();
    let d_key = encode_ino_key(PREFIX_DIR_META.try_into().unwrap(), pdir);
    let dm0_init: zulufs_common::DirMeta = zulufs_common::decode_compact(
        &s0.kv()
            .get(s0.cfs().state_cf, &d_key)
            .await
            .unwrap()
            .unwrap(),
    )
    .unwrap();
    let p_s1 = dm0_init
        .partitions
        .iter()
        .find(|p| p.owner_shard == HomeShardId(1))
        .copied()
        .expect("s1 partition");
    let p_s2 = dm0_init
        .partitions
        .iter()
        .find(|p| p.owner_shard == HomeShardId(2))
        .copied()
        .expect("s2 partition");
    let sub_from_s1 = DirectoryPartitionRange::new(
        p_s1.start_hash,
        p_s1.start_hash + (p_s1.end_hash - p_s1.start_hash) / 2,
        HomeShardId(0),
        p_s1.partition_epoch + 1,
    )
    .unwrap();
    let sub_from_s2 = DirectoryPartitionRange::new(
        p_s2.start_hash,
        p_s2.start_hash + (p_s2.end_hash - p_s2.start_hash) / 2,
        HomeShardId(0),
        p_s2.partition_epoch + 1,
    )
    .unwrap();
    assert!(sub_from_s1.end_hash < sub_from_s2.start_hash);

    s0.install_partition_entries(InstallPartitionEntriesReq {
        dir_ino: pdir,
        parent_ino: InodeId::ROOT,
        partition: sub_from_s1,
        quota_root_ino: None,
        entries: Vec::new(),
        append_batch: false,
        final_batch: true,
    })
    .await
    .unwrap();

    // Backdate installing_expires_ms = 1 on home s0.
    let mut dm0_exp: zulufs_common::DirMeta = zulufs_common::decode_compact(
        &s0.kv()
            .get(s0.cfs().state_cf, &d_key)
            .await
            .unwrap()
            .unwrap(),
    )
    .unwrap();
    assert_eq!(
        dm0_exp.installing_subrange,
        Some((sub_from_s1.start_hash, sub_from_s1.end_hash))
    );
    dm0_exp.installing_expires_ms = 1;
    s0.kv()
        .put(
            s0.cfs().state_cf,
            &d_key,
            &zulufs_common::encode_compact(&dm0_exp).unwrap(),
        )
        .await
        .unwrap();

    let disjoint_err = s0
        .install_partition_entries(InstallPartitionEntriesReq {
            dir_ino: pdir,
            parent_ino: InodeId::ROOT,
            partition: sub_from_s2,
            quota_root_ino: None,
            entries: Vec::new(),
            append_batch: false,
            final_batch: true,
        })
        .await
        .expect_err("disjoint install must stay Busy while old finalized fence is unconfirmed");
    assert!(matches!(disjoint_err, ZulufsError::Busy(_)));
    let dm0_after_reject: zulufs_common::DirMeta = zulufs_common::decode_compact(
        &s0.kv()
            .get(s0.cfs().state_cf, &d_key)
            .await
            .unwrap()
            .unwrap(),
    )
    .unwrap();
    assert_eq!(
        dm0_after_reject.installing_subrange,
        Some((sub_from_s1.start_hash, sub_from_s1.end_hash))
    );

    s0.confirm_partition_split(ConfirmPartitionSplitReq {
        dir_ino: pdir,
        partition: sub_from_s1,
    })
    .await
    .unwrap();
    s0.install_partition_entries(InstallPartitionEntriesReq {
        dir_ino: pdir,
        parent_ino: InodeId::ROOT,
        partition: sub_from_s2,
        quota_root_ino: None,
        entries: Vec::new(),
        append_batch: false,
        final_batch: true,
    })
    .await
    .expect("disjoint install must succeed after ConfirmPartitionSplit clears old fence");

    // -------------------------------------------------------------------------
    // Part C: Conditional UpdateLinkIntentDst and ClearLinkIntent fencing
    // -------------------------------------------------------------------------
    let exp_intent_id = (1u64 << 47) | 99_001;
    let dummy_ino = InodeId::from_raw(42);
    let r = s0
        .raft()
        .client_write(MetaRaftRequest {
            proposed_ts_ms: 1_000,
            payload: zulufs_common::encode_compact(&NamespaceCmd::RecordLinkIntent(
                LinkIntentRecord {
                    intent_id: exp_intent_id,
                    inc_op_id: (1u64 << 47) | 99_002,
                    dec_op_id: (1u64 << 47) | 99_003,
                    inode_id: dummy_ino,
                    quota_root_ino: None,
                    new_parent: InodeId::ROOT,
                    new_name: "exp_hl".into(),
                    dst_partition_shard: HomeShardId(1),
                    tried_dst_shards: vec![HomeShardId(1)],
                    expires_at_ms: 1,
                },
            ))
            .unwrap(),
        })
        .await
        .unwrap();
    assert!(matches!(r.data, zulufs_meta::MetaRaftResponse::Ok(_)));
    let exp_upd = s0
        .raft()
        .client_write(MetaRaftRequest {
            proposed_ts_ms: 2_000,
            payload: zulufs_common::encode_compact(&NamespaceCmd::UpdateLinkIntentDst {
                intent_id: exp_intent_id,
                dst_partition_shard: HomeShardId(2),
            })
            .unwrap(),
        })
        .await
        .unwrap();
    assert!(
        matches!(exp_upd.data, zulufs_meta::MetaRaftResponse::Err(ref e) if format!("{e:?}").contains("expired")),
        "expected expired error, got {:?}",
        exp_upd.data
    );

    let live_intent_id = (1u64 << 47) | 99_010;
    let r2 = s0
        .raft()
        .client_write(MetaRaftRequest {
            proposed_ts_ms: 1_000,
            payload: zulufs_common::encode_compact(&NamespaceCmd::RecordLinkIntent(
                LinkIntentRecord {
                    intent_id: live_intent_id,
                    inc_op_id: (1u64 << 47) | 99_011,
                    dec_op_id: (1u64 << 47) | 99_012,
                    inode_id: dummy_ino,
                    quota_root_ino: None,
                    new_parent: InodeId::ROOT,
                    new_name: "live_hl".into(),
                    dst_partition_shard: HomeShardId(1),
                    tried_dst_shards: vec![HomeShardId(1)],
                    expires_at_ms: 10_000,
                },
            ))
            .unwrap(),
        })
        .await
        .unwrap();
    assert!(matches!(r2.data, zulufs_meta::MetaRaftResponse::Ok(_)));
    let upd_ok = s0
        .raft()
        .client_write(MetaRaftRequest {
            proposed_ts_ms: 2_000,
            payload: zulufs_common::encode_compact(&NamespaceCmd::UpdateLinkIntentDst {
                intent_id: live_intent_id,
                dst_partition_shard: HomeShardId(2),
            })
            .unwrap(),
        })
        .await
        .unwrap();
    assert!(matches!(upd_ok.data, zulufs_meta::MetaRaftResponse::Ok(_)));

    // Sweeper holding only `[Shard 1]` MUST fail to clear after reroute added `Shard 2`.
    let partial_clear = s0
        .raft()
        .client_write(MetaRaftRequest {
            proposed_ts_ms: 12_000,
            payload: zulufs_common::encode_compact(&NamespaceCmd::ClearLinkIntent {
                intent_id: live_intent_id,
                stage_rollback_outbox: true,
                required_fenced_shards: Some(vec![HomeShardId(1)]),
            })
            .unwrap(),
        })
        .await
        .unwrap();
    assert!(
        matches!(partial_clear.data, zulufs_meta::MetaRaftResponse::Err(_)),
        "expected partial ClearLinkIntent rejection, got {:?}",
        partial_clear.data
    );
    assert!(
        s0.kv()
            .get(
                s0.cfs().state_cf,
                &encode_u64_key3(PREFIX_LINK_INTENT.try_into().unwrap(), live_intent_id)
            )
            .await
            .unwrap()
            .is_some(),
        "partial ClearLinkIntent must retain b\"ML/\" intent"
    );

    // Sweeper fencing `[Shard 1, Shard 2]` clears `b"ML/"` and stages RollbackIncrementNlink.
    let full_clear = s0
        .raft()
        .client_write(MetaRaftRequest {
            proposed_ts_ms: 12_000,
            payload: zulufs_common::encode_compact(&NamespaceCmd::ClearLinkIntent {
                intent_id: live_intent_id,
                stage_rollback_outbox: true,
                required_fenced_shards: Some(vec![HomeShardId(1), HomeShardId(2)]),
            })
            .unwrap(),
        })
        .await
        .unwrap();
    assert!(matches!(
        full_clear.data,
        zulufs_meta::MetaRaftResponse::Ok(_)
    ));
    assert!(
        s0.kv()
            .get(
                s0.cfs().state_cf,
                &encode_u64_key3(PREFIX_LINK_INTENT.try_into().unwrap(), live_intent_id)
            )
            .await
            .unwrap()
            .is_none()
    );
    assert!(
        !s0.kv()
            .scan_prefix(s0.cfs().state_cf, b"U/")
            .await
            .unwrap()
            .is_empty(),
        "fenced ClearLinkIntent must stage RollbackIncrementNlink into b\"U/\""
    );

    // Subsequent UpdateLinkIntentDst after ClearLinkIntent must fail and never resurrect `b"ML/"`.
    let post_clear_upd = s0
        .raft()
        .client_write(MetaRaftRequest {
            proposed_ts_ms: 12_100,
            payload: zulufs_common::encode_compact(&NamespaceCmd::UpdateLinkIntentDst {
                intent_id: live_intent_id,
                dst_partition_shard: HomeShardId(0),
            })
            .unwrap(),
        })
        .await
        .unwrap();
    assert!(
        matches!(post_clear_upd.data, zulufs_meta::MetaRaftResponse::Err(_)),
        "expected UpdateLinkIntentDst after clear to fail, got {:?}",
        post_clear_upd.data
    );
    assert!(
        s0.kv()
            .get(
                s0.cfs().state_cf,
                &encode_u64_key3(PREFIX_LINK_INTENT.try_into().unwrap(), live_intent_id)
            )
            .await
            .unwrap()
            .is_none()
    );

    srv.shutdown().await;
}

/// Verifies all Cycle 5 fixes:
/// 1. `pre_shard_dir` persists durable `InstallPreShardedPartition` outbox ops that recover
///    after a remote shard outage and lift pre-existing `installing_subrange` fences.
/// 2. Non-home split sources do NOT emit `SetPartitionQuotaRoot`, and delayed stale ancestor
///    `SetPartitionQuotaRoot` / `InstallPartitionEntries` never overwrite `Some(dir_ino)`.
/// 3. Bounded quota-pressure trash eviction preserves FIFO progress across multiple passes when
///    more entries than the per-pass scan budget must be evicted (both home & remote grant paths).
/// 4. Skipped unconfirmed grants for `requester_shard` are reconciled before a newer grant is
///    issued (no leak across watermark eviction), stale shard-scoped `grant_id`s are rejected, and
///    `self_acked` `RecallQuotaGrant` on a `b"KR/"` cache miss does not re-drain `avail_bytes`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cycle5_pre_shard_recovery_qroot_authority_multipass_trash_and_skipped_grant_reconcile() {
    use std::sync::atomic::{AtomicBool, Ordering};
    use zulufs_common::{
        AcquireQuotaGrantReq, ApplyOutboxOpReq, CrossShardOutboxItem, CrossShardOutboxOp, DirMeta,
        InstallPartitionEntriesReq, PlacementRegisterShardReq, RecallQuotaGrantReq,
        RecallQuotaGrantResp, RpcOpCode, TruncateReq,
    };
    use zulufs_meta::namespace::types::{
        QuotaGrantRecord, QuotaRootLedger, encode_ino_key, encode_ino_key3, encode_u64_key3,
    };
    use zulufs_transport::{EndpointAddr, RpcContext, RpcHandler, TcpTransport};

    struct BlockPreShardProxy {
        fwd: Arc<TcpTransport>,
        real_ep: EndpointAddr,
        block_outbox: AtomicBool,
    }
    impl RpcHandler for BlockPreShardProxy {
        fn handle_rpc(
            &self,
            ctx: RpcContext,
            payload: bytes::Bytes,
        ) -> std::pin::Pin<
            Box<dyn std::future::Future<Output = zulufs_common::Result<bytes::Bytes>> + Send + '_>,
        > {
            Box::pin(async move {
                if ctx.header.op_code == RpcOpCode::NsApplyOutboxOp as u16
                    && self.block_outbox.load(Ordering::SeqCst)
                {
                    return Err(ZulufsError::TransportClosed(
                        "injected outbox outage for pre_shard_dir test".into(),
                    ));
                }
                self.fwd
                    .call_rpc_frame(&self.real_ep, ctx.header, payload, Duration::from_secs(5))
                    .await
            })
        }
    }

    // -------------------------------------------------------------------------
    // Part 1: Durable `pre_shard_dir` outbox recovery & fence lifting
    // -------------------------------------------------------------------------
    let srv_s0 = start_manual_sweep_meta(&[0], 0, 3_600_000).await;
    let s0 = srv_s0.namespace_shard(HomeShardId(0)).unwrap();

    let srv_s1 = MetaServer::start(
        MetaServerConfig {
            node_id: 1,
            bind_addr: "127.0.0.1:0".into(),
            shards: vec![HomeShardId(1)],
            host_placement: false,
            placement_endpoints: vec![srv_s0.endpoint().clone()],
            namespace: NamespaceConfig {
                home_shard: HomeShardId(1),
                session_grace_ms: 60_000,
                split_threshold: 0,
                trash_retention_ms: 3_600_000,
            },
            background_sweep_interval: Duration::from_secs(3600),
            ..MetaServerConfig::default()
        },
        Arc::new(MemoryEngine::new()),
    )
    .await
    .unwrap();
    let mut mem_s1 = BTreeMap::new();
    mem_s1.insert(1, srv_s1.endpoint().clone());
    srv_s1.initialize_cluster(mem_s1).await.unwrap();
    while !srv_s1.namespace_shard(HomeShardId(1)).unwrap().is_leader() {
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let s1 = srv_s1.namespace_shard(HomeShardId(1)).unwrap();

    let srv_s2 = MetaServer::start(
        MetaServerConfig {
            node_id: 2,
            bind_addr: "127.0.0.1:0".into(),
            shards: vec![HomeShardId(2)],
            host_placement: false,
            placement_endpoints: vec![srv_s0.endpoint().clone()],
            namespace: NamespaceConfig {
                home_shard: HomeShardId(2),
                session_grace_ms: 60_000,
                split_threshold: 0,
                trash_retention_ms: 3_600_000,
            },
            background_sweep_interval: Duration::from_secs(3600),
            ..MetaServerConfig::default()
        },
        Arc::new(MemoryEngine::new()),
    )
    .await
    .unwrap();
    let mut mem_s2 = BTreeMap::new();
    mem_s2.insert(2, srv_s2.endpoint().clone());
    srv_s2.initialize_cluster(mem_s2).await.unwrap();
    while !srv_s2.namespace_shard(HomeShardId(2)).unwrap().is_leader() {
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let s2 = srv_s2.namespace_shard(HomeShardId(2)).unwrap();

    let proxy_tcp = TcpTransport::new();
    let proxy = Arc::new(BlockPreShardProxy {
        fwd: Arc::clone(&proxy_tcp),
        real_ep: srv_s1.endpoint().clone(),
        block_outbox: AtomicBool::new(true),
    });
    let proxy_ep = proxy_tcp
        .bind_and_serve("127.0.0.1:0", Arc::clone(&proxy) as _, None)
        .await
        .unwrap();
    srv_s0
        .placement()
        .register_shard(PlacementRegisterShardReq {
            shard_id: HomeShardId(1),
            endpoints: vec![proxy_ep.as_str().to_owned()],
        })
        .await
        .unwrap();

    let ps_dir = s0
        .mkdir(MkdirReq {
            parent: InodeId::ROOT,
            name: "c5_preshard_recover".into(),
            mode: 0o755,
            uid: 0,
            gid: 0,
        })
        .await
        .unwrap()
        .attr
        .inode_id;
    let ps_err = s0
        .pre_shard_dir(PreShardDirReq {
            dir_ino: ps_dir,
            shard_ids: vec![
                HomeShardId(0),
                HomeShardId(1),
                HomeShardId(0),
                HomeShardId(1),
            ],
        })
        .await
        .expect_err("pre_shard_dir must report pending delivery while remote shard is blocked");
    assert!(matches!(ps_err, ZulufsError::TransportClosed(_)));

    let outbox_rows = s0.kv().scan_prefix(s0.cfs().state_cf, b"U/").await.unwrap();
    let pre_shard_items: Vec<CrossShardOutboxItem> = outbox_rows
        .iter()
        .filter_map(|(_, v)| zulufs_common::decode_compact::<CrossShardOutboxItem>(v).ok())
        .filter(|it| {
            matches!(
                it.op,
                CrossShardOutboxOp::InstallPreShardedPartition { dir_ino, .. } if dir_ino == ps_dir
            )
        })
        .collect();
    assert_eq!(
        pre_shard_items.len(),
        2,
        "both remote partitions must be durably staged in b\"U/\""
    );

    // Simulate the first remote partition having been installed earlier with an unconfirmed fence.
    let first_part = match pre_shard_items[0].op {
        CrossShardOutboxOp::InstallPreShardedPartition { partition, .. } => partition,
        _ => unreachable!(),
    };
    s1.raft()
        .client_write(MetaRaftRequest {
            proposed_ts_ms: 1_000,
            payload: zulufs_common::encode_compact(&NamespaceCmd::InstallPartitionEntries(
                InstallPartitionEntriesReq {
                    dir_ino: ps_dir,
                    parent_ino: InodeId::ROOT,
                    partition: first_part,
                    quota_root_ino: None,
                    entries: Vec::new(),
                    append_batch: false,
                    final_batch: true,
                },
            ))
            .unwrap(),
        })
        .await
        .unwrap();
    let fenced_dm: DirMeta = zulufs_common::decode_compact(
        &s1.kv()
            .get(s1.cfs().state_cf, &encode_ino_key(b"D/", ps_dir))
            .await
            .unwrap()
            .unwrap(),
    )
    .unwrap();
    assert!(fenced_dm.installing_subrange.is_some());

    // Recover connectivity and flush outbox: BOTH partitions install cleanly & fence lifts!
    proxy.block_outbox.store(false, Ordering::SeqCst);
    let _ = s0.run_outbox_delivery_pass().await.unwrap();
    let recovered_dm: DirMeta = zulufs_common::decode_compact(
        &s1.kv()
            .get(s1.cfs().state_cf, &encode_ino_key(b"D/", ps_dir))
            .await
            .unwrap()
            .unwrap(),
    )
    .unwrap();
    assert_eq!(recovered_dm.installing_subrange, None);
    assert_eq!(recovered_dm.partitions.len(), 2);

    // All 4 ranges accept creates immediately (check one name in each quarter of u16).
    for (quarter, owner_is_s1) in [(0u16, false), (1u16, true), (2u16, false), (3u16, true)] {
        let mut nm = String::new();
        for idx in 0..10_000u32 {
            let cand = format!("q{quarter}_{idx}");
            let h = zulufs_common::dir_name_hash16(cand.as_bytes());
            if h / 16_384 == quarter {
                nm = cand;
                break;
            }
        }
        assert!(!nm.is_empty());
        let target = if owner_is_s1 { &s1 } else { &s0 };
        let res = target
            .create(CreateReq {
                parent: ps_dir,
                name: nm,
                mode: 0o644,
                uid: 0,
                gid: 0,
                session_id: 500 + quarter as u64,
                handle_id: 1,
                callback_endpoint: None,
                expected_size: None,
                alloc_view_id: 1,
            })
            .await
            .expect("all 4 pre-sharded ranges must accept creates after recovery");
        target
            .close_file(CloseFileReq {
                inode_id: res.attr.inode_id,
                session_id: 500 + quarter as u64,
                handle_id: 1,
                write: true,
                final_size: None,
                observed_truncate_seq: res.attr.truncate_seq,
            })
            .await
            .unwrap();
    }

    // Restore direct s1 route on s0 for subsequent parts.
    srv_s0
        .placement()
        .register_shard(PlacementRegisterShardReq {
            shard_id: HomeShardId(1),
            endpoints: vec![srv_s1.endpoint().as_str().to_owned()],
        })
        .await
        .unwrap();

    // -------------------------------------------------------------------------
    // Part 2: Home-authoritative & monotonic `SetPartitionQuotaRoot`
    // -------------------------------------------------------------------------
    let anc = s0
        .mkdir(MkdirReq {
            parent: InodeId::ROOT,
            name: "c5_anc_qroot".into(),
            mode: 0o755,
            uid: 0,
            gid: 0,
        })
        .await
        .unwrap()
        .attr
        .inode_id;
    s0.set_dir_quota(SetDirQuotaReq {
        dir_ino: anc,
        max_bytes: 500_000,
        max_inodes: 1_000,
    })
    .await
    .unwrap();
    let child = s0
        .mkdir(MkdirReq {
            parent: anc,
            name: "child_qroot".into(),
            mode: 0o755,
            uid: 0,
            gid: 0,
        })
        .await
        .unwrap()
        .attr
        .inode_id;
    s0.pre_shard_dir(PreShardDirReq {
        dir_ino: child,
        shard_ids: vec![HomeShardId(0), HomeShardId(1)],
    })
    .await
    .unwrap();
    // Apply own `SetDirQuota(child)` directly on s0 without flushing to s1 so s1 still holds stale `Some(anc)`.
    s0.raft()
        .client_write(MetaRaftRequest {
            proposed_ts_ms: 2_000,
            payload: zulufs_common::encode_compact(&NamespaceCmd::SetDirQuota(SetDirQuotaReq {
                dir_ino: child,
                max_bytes: 120_000,
                max_inodes: 500,
            }))
            .unwrap(),
        })
        .await
        .unwrap();
    // Cascading split from s1 -> s2 while s1 still sees stale `Some(anc)`.
    s1.split_dir_subrange(zulufs_common::SplitDirSubrangeReq {
        dir_ino: child,
        dest_shard: HomeShardId(2),
    })
    .await
    .unwrap();
    let s1_qroot_outbox: Vec<CrossShardOutboxItem> = s1
        .kv()
        .scan_prefix(s1.cfs().state_cf, b"U/")
        .await
        .unwrap()
        .into_iter()
        .filter_map(|(_, v)| zulufs_common::decode_compact::<CrossShardOutboxItem>(&v).ok())
        .filter(|it| {
            matches!(
                it.op,
                CrossShardOutboxOp::SetPartitionQuotaRoot { dir_ino, .. } if dir_ino == child
            )
        })
        .collect();
    assert!(
        s1_qroot_outbox.is_empty(),
        "non-home split source s1 must never emit SetPartitionQuotaRoot"
    );

    // Flush s1 then s0 so s0 propagates authoritative `Some(child)` to s2.
    let _ = s1.run_outbox_delivery_pass().await.unwrap();
    let _ = s0.run_outbox_delivery_pass().await.unwrap();
    let s2_dm_after_home: DirMeta = zulufs_common::decode_compact(
        &s2.kv()
            .get(s2.cfs().state_cf, &encode_ino_key(b"D/", child))
            .await
            .unwrap()
            .unwrap(),
    )
    .unwrap();
    assert_eq!(s2_dm_after_home.quota_root_ino, Some(child));

    // Inject delayed stale `SetPartitionQuotaRoot(Some(anc))` AND stale `InstallPartitionEntries(Some(anc))` on s2.
    s2.apply_outbox_op(ApplyOutboxOpReq {
        item: CrossShardOutboxItem {
            op_id: (1u64 << 48) | 999_001,
            target_shard: HomeShardId(2),
            op: CrossShardOutboxOp::SetPartitionQuotaRoot {
                dir_ino: child,
                quota_root_ino: Some(anc),
            },
        },
        sender_acked_watermark: None,
    })
    .await
    .unwrap();
    let s2_part = s2_dm_after_home
        .partitions
        .iter()
        .copied()
        .find(|p| p.owner_shard == HomeShardId(2))
        .unwrap();
    s2.raft()
        .client_write(MetaRaftRequest {
            proposed_ts_ms: 2_500,
            payload: zulufs_common::encode_compact(&NamespaceCmd::InstallPartitionEntries(
                InstallPartitionEntriesReq {
                    dir_ino: child,
                    parent_ino: anc,
                    partition: s2_part,
                    quota_root_ino: Some(anc),
                    entries: Vec::new(),
                    append_batch: false,
                    final_batch: true,
                },
            ))
            .unwrap(),
        })
        .await
        .unwrap();
    let s2_dm_final: DirMeta = zulufs_common::decode_compact(
        &s2.kv()
            .get(s2.cfs().state_cf, &encode_ino_key(b"D/", child))
            .await
            .unwrap()
            .unwrap(),
    )
    .unwrap();
    assert_eq!(
        s2_dm_final.quota_root_ino,
        Some(child),
        "delayed stale ancestor quota root must never overwrite Some(child)"
    );
    let s2_charge_nm = find_name_in_range("c5_s2_charge", s2_part.start_hash, s2_part.end_hash, 0);
    let s2_charge_attr = s2
        .create(CreateReq {
            parent: child,
            name: s2_charge_nm,
            mode: 0o644,
            uid: 0,
            gid: 0,
            session_id: 600,
            handle_id: 1,
            callback_endpoint: None,
            expected_size: None,
            alloc_view_id: 1,
        })
        .await
        .unwrap()
        .attr;
    assert_eq!(
        s2_charge_attr.quota_root_ino,
        Some(child),
        "creates on s2 must inherit and charge child's quota root, not ancestor"
    );
    s2.close_file(CloseFileReq {
        inode_id: s2_charge_attr.inode_id,
        session_id: 600,
        handle_id: 1,
        write: true,
        final_size: None,
        observed_truncate_seq: s2_charge_attr.truncate_seq,
    })
    .await
    .unwrap();

    // -------------------------------------------------------------------------
    // Part 3: Multi-pass bounded trash eviction progress (home & remote grant)
    // -------------------------------------------------------------------------
    s0.set_quota_trash_scan_item_budget(4);
    let mp_qroot = s0
        .mkdir(MkdirReq {
            parent: InodeId::ROOT,
            name: "c5_multipass_trash".into(),
            mode: 0o755,
            uid: 0,
            gid: 0,
        })
        .await
        .unwrap()
        .attr
        .inode_id;
    s0.pre_shard_dir(PreShardDirReq {
        dir_ino: mp_qroot,
        shard_ids: vec![HomeShardId(0), HomeShardId(1)],
    })
    .await
    .unwrap();
    s0.set_dir_quota(SetDirQuotaReq {
        dir_ino: mp_qroot,
        max_bytes: 200_000,
        max_inodes: 1_000,
    })
    .await
    .unwrap();
    let _ = s0.run_outbox_delivery_pass().await.unwrap();

    // Create 10 * 10,000 B Trash Entries (total 100,000 B) in deterministic FIFO order on s0.
    let mut trash_names = Vec::new();
    for i in 0..10u32 {
        let nm = find_name_for_half("c5mp", false, i);
        let a = s0
            .create(CreateReq {
                parent: mp_qroot,
                name: nm.clone(),
                mode: 0o644,
                uid: 0,
                gid: 0,
                session_id: 700,
                handle_id: (i + 1) as u64,
                callback_endpoint: None,
                expected_size: None,
                alloc_view_id: 1,
            })
            .await
            .unwrap()
            .attr;
        s0.close_file(CloseFileReq {
            inode_id: a.inode_id,
            session_id: 700,
            handle_id: (i + 1) as u64,
            write: true,
            final_size: None,
            observed_truncate_seq: a.truncate_seq,
        })
        .await
        .unwrap();
        s0.truncate(TruncateReq {
            inode_id: a.inode_id,
            new_size: 10_000,
        })
        .await
        .unwrap();
        s0.unlink(UnlinkReq {
            parent: mp_qroot,
            name: nm.clone(),
        })
        .await
        .unwrap();
        trash_names.push(nm);
        tokio::time::sleep(Duration::from_millis(2)).await;
    }

    // Create a live 100,000 B file on s0 -> used = 200,000 / 200,000 (full).
    let live_nm = find_name_for_half("c5live", false, 0);
    let live_a = s0
        .create(CreateReq {
            parent: mp_qroot,
            name: live_nm,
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
    s0.close_file(CloseFileReq {
        inode_id: live_a.inode_id,
        session_id: 701,
        handle_id: 1,
        write: true,
        final_size: None,
        observed_truncate_seq: live_a.truncate_seq,
    })
    .await
    .unwrap();
    s0.truncate(TruncateReq {
        inode_id: live_a.inode_id,
        new_size: 100_000,
    })
    .await
    .unwrap();
    // Expand to 190,000 B (+90,000 B -> needs 9 entries > per-pass budget 4!): MUST succeed in FIFO order!
    s0.truncate(TruncateReq {
        inode_id: live_a.inode_id,
        new_size: 190_000,
    })
    .await
    .expect("home multi-pass trash eviction must satisfy 90 KB deficit with budget=4");
    let left_home: Vec<String> = s0
        .list_trash()
        .await
        .unwrap()
        .items
        .into_iter()
        .filter(|r| r.original_parent == mp_qroot)
        .map(|r| r.original_name)
        .collect();
    assert_eq!(left_home, vec![trash_names[9].clone()]);

    // Now test the same multi-pass budget via remote `acquire_quota_grant`:
    // Reset with 10 * 5,000 B trash items on s0, fill quota to 250,000 / 250,000, request 45,000 B from s1.
    s0.set_dir_quota(SetDirQuotaReq {
        dir_ino: mp_qroot,
        max_bytes: 250_000,
        max_inodes: 1_000,
    })
    .await
    .unwrap();
    let _ = s0.run_outbox_delivery_pass().await.unwrap();
    let mut rtrash_names = Vec::new();
    for i in 0..10u32 {
        let nm = find_name_for_half("c5rmp", false, i);
        let a = s0
            .create(CreateReq {
                parent: mp_qroot,
                name: nm.clone(),
                mode: 0o644,
                uid: 0,
                gid: 0,
                session_id: 702,
                handle_id: (i + 1) as u64,
                callback_endpoint: None,
                expected_size: None,
                alloc_view_id: 1,
            })
            .await
            .unwrap()
            .attr;
        s0.close_file(CloseFileReq {
            inode_id: a.inode_id,
            session_id: 702,
            handle_id: (i + 1) as u64,
            write: true,
            final_size: None,
            observed_truncate_seq: a.truncate_seq,
        })
        .await
        .unwrap();
        s0.truncate(TruncateReq {
            inode_id: a.inode_id,
            new_size: 5_000,
        })
        .await
        .unwrap();
        s0.unlink(UnlinkReq {
            parent: mp_qroot,
            name: nm.clone(),
        })
        .await
        .unwrap();
        rtrash_names.push(nm);
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
    let g_remote_mp = s0
        .acquire_quota_grant(AcquireQuotaGrantReq {
            grant_id: (1u64 << 48) | (1u64 << 47) | 10,
            requester_shard: HomeShardId(1),
            quota_root_ino: mp_qroot,
            min_bytes: 45_000,
            min_inodes: 0,
            confirmed_grant_ids: Vec::new(),
        })
        .await
        .expect("remote grant multi-pass trash eviction must satisfy 45 KB deficit with budget=4");
    assert!(g_remote_mp.granted_bytes >= 45_000);
    let left_remote: Vec<String> = s0
        .list_trash()
        .await
        .unwrap()
        .items
        .into_iter()
        .filter(|r| r.original_parent == mp_qroot)
        .map(|r| r.original_name)
        .collect();
    assert_eq!(
        left_remote,
        vec![
            rtrash_names[7].clone(),
            rtrash_names[8].clone(),
            rtrash_names[9].clone(),
        ],
        "global FIFO must evict older 10 KB trash_names[9] + 7x5 KB rtrash_names[0..7] = 45 KB exact"
    );
    s0.set_quota_trash_scan_item_budget(8_192);

    // -------------------------------------------------------------------------
    // Part 4: Skipped unconfirmed grant reconcile, stale grant fence, self_acked KR/ miss
    // -------------------------------------------------------------------------
    let gdir = s0
        .mkdir(MkdirReq {
            parent: InodeId::ROOT,
            name: "c5_grant_fencing".into(),
            mode: 0o755,
            uid: 0,
            gid: 0,
        })
        .await
        .unwrap()
        .attr
        .inode_id;
    s0.pre_shard_dir(PreShardDirReq {
        dir_ino: gdir,
        shard_ids: vec![HomeShardId(0), HomeShardId(1)],
    })
    .await
    .unwrap();
    s0.set_dir_quota(SetDirQuotaReq {
        dir_ino: gdir,
        max_bytes: 500_000,
        max_inodes: 1_000,
    })
    .await
    .unwrap();
    let _ = s0.run_outbox_delivery_pass().await.unwrap();

    // First grant g1 is installed on s1 and kept healthy; g_skipped is NEVER installed on s1.
    let gid1 = (1u64 << 48) | (1u64 << 47) | 100;
    let g1 = s0
        .acquire_quota_grant(AcquireQuotaGrantReq {
            grant_id: gid1,
            requester_shard: HomeShardId(1),
            quota_root_ino: gdir,
            min_bytes: 10_000,
            min_inodes: 1,
            confirmed_grant_ids: Vec::new(),
        })
        .await
        .unwrap();
    s1.raft()
        .client_write(MetaRaftRequest {
            proposed_ts_ms: 4_000,
            payload: zulufs_common::encode_compact(&NamespaceCmd::InstallQuotaGrantConfirmed {
                resp: g1,
                confirmed_grant_ids: Vec::new(),
            })
            .unwrap(),
        })
        .await
        .unwrap();
    let gid_skipped = (1u64 << 48) | (1u64 << 47) | 101;
    let _g_skipped = s0
        .acquire_quota_grant(AcquireQuotaGrantReq {
            grant_id: gid_skipped,
            requester_shard: HomeShardId(1),
            quota_root_ino: gdir,
            min_bytes: 20_000,
            min_inodes: 2,
            confirmed_grant_ids: vec![gid1],
        })
        .await
        .unwrap();
    // Do NOT install gid_skipped on s1! Issue gid_next confirming only empty vec.
    let gid_next = (1u64 << 48) | (1u64 << 47) | 102;
    let g_next = s0
        .acquire_quota_grant(AcquireQuotaGrantReq {
            grant_id: gid_next,
            requester_shard: HomeShardId(1),
            quota_root_ino: gdir,
            min_bytes: 5_000,
            min_inodes: 1,
            confirmed_grant_ids: Vec::new(),
        })
        .await
        .unwrap();
    let ledger_after: QuotaRootLedger = zulufs_common::decode_compact(
        &s0.kv()
            .get(s0.cfs().state_cf, &encode_ino_key3(b"KL/", gdir))
            .await
            .unwrap()
            .unwrap(),
    )
    .unwrap();
    assert!(
        !ledger_after.unconfirmed_grants.contains_key(&gid_skipped),
        "dropped prior unconfirmed grant must be reconciled before issuing newer grant"
    );
    assert_eq!(
        s1.kv()
            .get(s1.cfs().state_cf, &encode_u64_key3(b"KG/", gid_skipped))
            .await
            .unwrap()
            .as_deref(),
        Some(&[3u8][..]),
        "skipped grant must be tombstoned as refunded ([3u8]) on remote shard"
    );
    let raw_q_after: zulufs_common::DirQuota = zulufs_common::decode_compact(
        &s0.kv()
            .get(s0.cfs().state_cf, &encode_ino_key(b"K/", gdir))
            .await
            .unwrap()
            .unwrap(),
    )
    .unwrap();
    assert_eq!(
        raw_q_after.used_bytes,
        g1.granted_bytes + g_next.granted_bytes,
        "reconciled skipped grant must refund 100% of its bytes from raw DirQuota ledger while preserving healthy g1"
    );
    let q_used_after = s0
        .get_dir_quota(GetDirQuotaReq { dir_ino: gdir })
        .await
        .unwrap()
        .quota
        .unwrap()
        .used_bytes;
    assert_eq!(
        q_used_after, g_next.granted_bytes,
        "get_dir_quota subtracts s1's preserved idle g1 allowance, leaving only un-installed g_next"
    );

    // Out-of-order stale shard-scoped grant_id < max_grant_id_by_shard must be rejected with StaleHandle.
    let stale_err = s0
        .acquire_quota_grant(AcquireQuotaGrantReq {
            grant_id: (1u64 << 48) | (1u64 << 47) | 50,
            requester_shard: HomeShardId(1),
            quota_root_ino: gdir,
            min_bytes: 1_000,
            min_inodes: 0,
            confirmed_grant_ids: Vec::new(),
        })
        .await
        .expect_err("stale out-of-order shard-scoped grant_id must be rejected");
    assert!(matches!(stale_err, ZulufsError::StaleHandle(_)));

    // `self_acked` RecallQuotaGrant on a missing `b"KR/{recall_id}"` must NOT drain avail_bytes or write `KR/`.
    let s1_grant_before: QuotaGrantRecord = zulufs_common::decode_compact(
        &s1.kv()
            .get(s1.cfs().state_cf, &encode_ino_key3(b"KQ/", gdir))
            .await
            .unwrap()
            .unwrap(),
    )
    .unwrap();
    assert!(s1_grant_before.avail_bytes > 0);
    let miss_rid = 777_999_111u64;
    let miss_resp: RecallQuotaGrantResp = s1
        .recall_quota_grant(RecallQuotaGrantReq {
            recall_id: miss_rid,
            quota_root_ino: gdir,
            expected_quota_epoch: s1_grant_before.quota_epoch,
            keep_max_bytes: 0,
            keep_max_inodes: 0,
            has_quota: true,
            max_bytes_unlimited: false,
            max_inodes_unlimited: false,
            unconfirmed_grants: Vec::new(),
            acked_recall_ids: vec![miss_rid],
        })
        .await
        .unwrap();
    assert_eq!(miss_resp.recalled_bytes, 0);
    assert_eq!(miss_resp.recalled_inodes, 0);
    assert!(
        s1.kv()
            .get(s1.cfs().state_cf, &encode_u64_key3(b"KR/", miss_rid))
            .await
            .unwrap()
            .is_none(),
        "self_acked cache miss must not recreate b\"KR/\""
    );
    let s1_grant_after: QuotaGrantRecord = zulufs_common::decode_compact(
        &s1.kv()
            .get(s1.cfs().state_cf, &encode_ino_key3(b"KQ/", gdir))
            .await
            .unwrap()
            .unwrap(),
    )
    .unwrap();
    assert_eq!(
        s1_grant_after.avail_bytes, s1_grant_before.avail_bytes,
        "self_acked cache miss must not drain avail_bytes"
    );

    srv_s2.shutdown().await;
    srv_s1.shutdown().await;
    srv_s0.shutdown().await;
}

/// Cycle 7 regression test for Codex Security Review (`PRRT_kwDOWc4Yj87KX90S`):
/// 1. Strict `DirRenameLockAction::Renew` extends active locks and rejects missing, expired, or
///    wrong-intent locks with `Busy`.
/// 2. `InstallDst` with expired `dir_lock_expires_at_ms` or missing/wrong co-located `b"DL/"` lock
///    is atomically rejected with `Busy` without installing the destination dentry.
/// 3. Cross-shard `mv /a /b/a` stalling on `RemoveSrc` past `DIR_RENAME_LOCK_RENEW_INTERVAL` (2.5s)
///    sends `Renew` RPCs, extends `b"DL/"` leases, blocks concurrent `mv /b /a/b` with `Busy`, and
///    completes with `a.parent_ino == b` and all `b"DL/"` locks released.
/// 4. Post-`InstallDst` lock expiry + concurrent `mv /b /a/b` causes strict `Renew` to fail,
///    re-verify to detect the `B -> A` cycle, revert `b/a`, clear intent without `UpdateDirParent`,
///    return `InvalidArgument`, and preserve an acyclic tree (`a.parent_ino == ROOT`, `b.parent_ino == a`).
/// 5. Both `run_outbox_delivery_pass` on a stale cyclic `UpdateDirParent(a -> b)` (matching `a`'s
///    CAS) and `sweep_expired_freezes_and_trash` on an expired cyclic `RenameIntentRecord` refuse
///    to mutate `a.parent_ino` (and sweep reverts `b/a`).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cycle7_rename_lock_strict_renewal_expiry_fencing_and_post_expiry_cycle_abort() {
    use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
    use zulufs_common::{
        CrossShardOutboxItem, CrossShardOutboxOp, CrossShardRenameAction,
        CrossShardRenameCommitReq, DirEntry, DirRenameLockAction, DirRenameLockReq, FileType,
        PlacementRegisterShardReq, RpcOpCode,
    };
    use zulufs_meta::namespace::types::{
        DirRenameLockRecord, PREFIX_OUTBOX, PREFIX_RENAME_INTENT, RenameIntentRecord,
        encode_ino_key3, encode_u64_key,
    };
    use zulufs_transport::{EndpointAddr, RpcContext, RpcHandler, TcpTransport};

    let srv_s0 = start_manual_sweep_meta(&[0], 0, 0).await;
    let s0 = srv_s0.namespace_shard(HomeShardId(0)).unwrap();

    let srv_s1 = MetaServer::start(
        MetaServerConfig {
            node_id: 1,
            bind_addr: "127.0.0.1:0".into(),
            shards: vec![HomeShardId(1)],
            host_placement: false,
            placement_endpoints: vec![srv_s0.endpoint().clone()],
            namespace: NamespaceConfig {
                home_shard: HomeShardId(1),
                session_grace_ms: 60_000,
                split_threshold: 0,
                trash_retention_ms: 0,
            },
            background_sweep_interval: Duration::from_secs(3600),
            ..MetaServerConfig::default()
        },
        Arc::new(MemoryEngine::new()),
    )
    .await
    .unwrap();
    let mut mem_s1 = BTreeMap::new();
    mem_s1.insert(1, srv_s1.endpoint().clone());
    srv_s1.initialize_cluster(mem_s1).await.unwrap();
    while !srv_s1.namespace_shard(HomeShardId(1)).unwrap().is_leader() {
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let s1 = srv_s1.namespace_shard(HomeShardId(1)).unwrap();

    s0.bootstrap_root().await.unwrap();
    s0.pre_shard_dir(PreShardDirReq {
        dir_ino: InodeId::ROOT,
        shard_ids: vec![HomeShardId(0), HomeShardId(1)],
    })
    .await
    .unwrap();

    // -------------------------------------------------------------------------
    // Scenario 1: Strict `DirRenameLockAction::Renew` semantics
    // -------------------------------------------------------------------------
    let lock_dir = s0
        .mkdir(MkdirReq {
            parent: InodeId::ROOT,
            name: find_name_for_half("c7_lk_dir", false, 0),
            mode: 0o755,
            uid: 0,
            gid: 0,
        })
        .await
        .unwrap()
        .attr
        .inode_id;
    let lk_key = encode_ino_key3(b"DL/", lock_dir);
    // Missing lock -> Busy.
    let err = s0
        .dir_rename_lock(DirRenameLockReq {
            dir_ino: lock_dir,
            intent_id: 700_001,
            action: DirRenameLockAction::Renew { lease_ms: 5_000 },
        })
        .await
        .expect_err("Renew on missing lock must fail with Busy");
    assert!(matches!(err, ZulufsError::Busy(_)), "got {err:?}");

    // Acquire and verify Renew extends expires_at_ms.
    s0.dir_rename_lock(DirRenameLockReq {
        dir_ino: lock_dir,
        intent_id: 700_001,
        action: DirRenameLockAction::Acquire { lease_ms: 2_000 },
    })
    .await
    .unwrap();
    let rec_before: DirRenameLockRecord = zulufs_common::decode_compact(
        &s0.kv()
            .get(s0.cfs().state_cf, &lk_key)
            .await
            .unwrap()
            .unwrap(),
    )
    .unwrap();
    s0.dir_rename_lock(DirRenameLockReq {
        dir_ino: lock_dir,
        intent_id: 700_001,
        action: DirRenameLockAction::Renew { lease_ms: 10_000 },
    })
    .await
    .unwrap();
    let rec_after: DirRenameLockRecord = zulufs_common::decode_compact(
        &s0.kv()
            .get(s0.cfs().state_cf, &lk_key)
            .await
            .unwrap()
            .unwrap(),
    )
    .unwrap();
    assert!(
        rec_after.expires_at_ms > rec_before.expires_at_ms,
        "Renew must extend expires_at_ms ({} -> {})",
        rec_before.expires_at_ms,
        rec_after.expires_at_ms
    );

    // Wrong intent_id -> Busy.
    let err = s0
        .dir_rename_lock(DirRenameLockReq {
            dir_ino: lock_dir,
            intent_id: 700_002,
            action: DirRenameLockAction::Renew { lease_ms: 5_000 },
        })
        .await
        .expect_err("Renew with wrong intent_id must fail with Busy");
    assert!(matches!(err, ZulufsError::Busy(_)), "got {err:?}");

    // Expired lock -> Busy.
    s0.kv()
        .put(
            s0.cfs().state_cf,
            &lk_key,
            &zulufs_common::encode_compact(&DirRenameLockRecord {
                intent_id: 700_001,
                expires_at_ms: 1,
            })
            .unwrap(),
        )
        .await
        .unwrap();
    let err = s0
        .dir_rename_lock(DirRenameLockReq {
            dir_ino: lock_dir,
            intent_id: 700_001,
            action: DirRenameLockAction::Renew { lease_ms: 5_000 },
        })
        .await
        .expect_err("Renew on expired lock must fail with Busy");
    assert!(matches!(err, ZulufsError::Busy(_)), "got {err:?}");

    // Released lock -> Busy.
    s0.dir_rename_lock(DirRenameLockReq {
        dir_ino: lock_dir,
        intent_id: 700_001,
        action: DirRenameLockAction::Release,
    })
    .await
    .unwrap();
    let err = s0
        .dir_rename_lock(DirRenameLockReq {
            dir_ino: lock_dir,
            intent_id: 700_001,
            action: DirRenameLockAction::Renew { lease_ms: 5_000 },
        })
        .await
        .expect_err("Renew on released lock must fail with Busy");
    assert!(matches!(err, ZulufsError::Busy(_)), "got {err:?}");

    // -------------------------------------------------------------------------
    // Scenario 2: `InstallDst` lock fencing (expired timestamp & missing/wrong co-located DL/)
    // -------------------------------------------------------------------------
    let fence_dst = s0
        .mkdir(MkdirReq {
            parent: InodeId::ROOT,
            name: find_name_for_half("c7_fence_dst", false, 0),
            mode: 0o755,
            uid: 0,
            gid: 0,
        })
        .await
        .unwrap()
        .attr
        .inode_id;
    let fence_moved = s1
        .mkdir(MkdirReq {
            parent: InodeId::ROOT,
            name: find_name_for_half("c7_fence_mv", true, 0),
            mode: 0o755,
            uid: 0,
            gid: 0,
        })
        .await
        .unwrap()
        .attr
        .inode_id;
    // Expired `dir_lock_expires_at_ms`.
    let err = s0
        .cross_shard_rename_commit(CrossShardRenameCommitReq {
            action: CrossShardRenameAction::InstallDst {
                intent_id: 700_100,
                dst_parent: fence_dst,
                dst_name: "blocked_exp".into(),
                entry: DirEntry {
                    inode_id: fence_moved,
                    file_type: FileType::Directory,
                    name: bytes::Bytes::from_static(b"blocked_exp"),
                },
                overwritten_dir_freeze: None,
                dir_lock_expires_at_ms: Some(1),
            },
        })
        .await
        .expect_err("InstallDst with expired dir_lock_expires_at_ms must fail with Busy");
    assert!(matches!(err, ZulufsError::Busy(_)), "got {err:?}");

    // Missing co-located `b"DL/{fence_dst}"`.
    let future_ms = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as u64
        + 30_000;
    let err = s0
        .cross_shard_rename_commit(CrossShardRenameCommitReq {
            action: CrossShardRenameAction::InstallDst {
                intent_id: 700_101,
                dst_parent: fence_dst,
                dst_name: "blocked_missing".into(),
                entry: DirEntry {
                    inode_id: fence_moved,
                    file_type: FileType::Directory,
                    name: bytes::Bytes::from_static(b"blocked_missing"),
                },
                overwritten_dir_freeze: None,
                dir_lock_expires_at_ms: Some(future_ms),
            },
        })
        .await
        .expect_err("InstallDst without co-located b\"DL/\" lock must fail with Busy");
    assert!(matches!(err, ZulufsError::Busy(_)), "got {err:?}");

    // Wrong intent holding co-located `b"DL/{fence_dst}"`.
    s0.dir_rename_lock(DirRenameLockReq {
        dir_ino: fence_dst,
        intent_id: 700_999,
        action: DirRenameLockAction::Acquire { lease_ms: 10_000 },
    })
    .await
    .unwrap();
    let err = s0
        .cross_shard_rename_commit(CrossShardRenameCommitReq {
            action: CrossShardRenameAction::InstallDst {
                intent_id: 700_102,
                dst_parent: fence_dst,
                dst_name: "blocked_wrong".into(),
                entry: DirEntry {
                    inode_id: fence_moved,
                    file_type: FileType::Directory,
                    name: bytes::Bytes::from_static(b"blocked_wrong"),
                },
                overwritten_dir_freeze: None,
                dir_lock_expires_at_ms: Some(future_ms),
            },
        })
        .await
        .expect_err("InstallDst with wrong co-located b\"DL/\" owner must fail with Busy");
    assert!(matches!(err, ZulufsError::Busy(_)), "got {err:?}");
    s0.dir_rename_lock(DirRenameLockReq {
        dir_ino: fence_dst,
        intent_id: 700_999,
        action: DirRenameLockAction::Release,
    })
    .await
    .unwrap();
    for blocked in ["blocked_exp", "blocked_missing", "blocked_wrong"] {
        assert!(
            s0.lookup_dentry(LookupReq {
                parent: fence_dst,
                name: blocked.into(),
            })
            .await
            .unwrap()
            .attr
            .is_none(),
            "{blocked} must not have been installed"
        );
    }

    // -------------------------------------------------------------------------
    // Shared proxy setup for Scenarios 3 & 4 (`a` on Shard 1, `b` on Shard 0)
    // -------------------------------------------------------------------------
    struct RenameStallProxy {
        fwd: Arc<TcpTransport>,
        real_ep: EndpointAddr,
        s0: Arc<zulufs_meta::NamespaceService<MemoryEngine>>,
        s1: Arc<zulufs_meta::NamespaceService<MemoryEngine>>,
        stall_rm_until_ms: AtomicU64,
        renew_count: AtomicUsize,
        first_a_exp_ms: AtomicU64,
        latest_a_exp_ms: AtomicU64,
        expire_and_reverse_on_renew: AtomicBool,
        reversed_once: AtomicBool,
        dir_a: InodeId,
        dir_b: InodeId,
        b_name: String,
        b_in_a_name: String,
        saw_concurrent_busy: AtomicBool,
        check_concurrent_busy: AtomicBool,
    }
    impl RpcHandler for RenameStallProxy {
        fn handle_rpc(
            &self,
            ctx: RpcContext,
            payload: bytes::Bytes,
        ) -> std::pin::Pin<
            Box<dyn std::future::Future<Output = zulufs_common::Result<bytes::Bytes>> + Send + '_>,
        > {
            Box::pin(async move {
                let now_ms = std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .unwrap()
                    .as_millis() as u64;
                if ctx.header.op_code == RpcOpCode::NsCrossShardRenameCommit as u16
                    && let Ok(req) = zulufs_common::decode_compact::<CrossShardRenameCommitReq>(
                        strip_auth_envelope(&ctx.header, &payload),
                    )
                    && matches!(req.action, CrossShardRenameAction::RemoveSrc { .. })
                    && now_ms < self.stall_rm_until_ms.load(Ordering::SeqCst)
                {
                    return Err(ZulufsError::StaleDirPartitionEpoch {
                        expected: 2,
                        actual: 1,
                    });
                }
                if ctx.header.op_code == RpcOpCode::NsDirRenameLock as u16
                    && let Ok(lreq) = zulufs_common::decode_compact::<DirRenameLockReq>(
                        strip_auth_envelope(&ctx.header, &payload),
                    )
                    && matches!(lreq.action, DirRenameLockAction::Renew { .. })
                    && lreq.dir_ino == self.dir_a
                {
                    let n = self.renew_count.fetch_add(1, Ordering::SeqCst);
                    if self.expire_and_reverse_on_renew.load(Ordering::SeqCst)
                        && n >= 1
                        && !self.reversed_once.swap(true, Ordering::SeqCst)
                    {
                        // Expire BOTH `b"DL/{a}"` on s1 and `b"DL/{b}"` on s0 and commit `mv /b /a/b`
                        // before forwarding `Renew` (so strict `Renew` MUST fail with `Busy`)!
                        for (ns, ino) in [(&self.s1, self.dir_a), (&self.s0, self.dir_b)] {
                            ns.kv()
                                .put(
                                    ns.cfs().state_cf,
                                    &encode_ino_key3(b"DL/", ino),
                                    &zulufs_common::encode_compact(&DirRenameLockRecord {
                                        intent_id: lreq.intent_id,
                                        expires_at_ms: 1,
                                    })
                                    .unwrap(),
                                )
                                .await
                                .unwrap();
                        }
                        self.s0
                            .rename(RenameReq {
                                src_parent: InodeId::ROOT,
                                src_name: self.b_name.clone(),
                                dst_parent: self.dir_a,
                                dst_name: self.b_in_a_name.clone(),
                            })
                            .await
                            .unwrap();
                        return self
                            .fwd
                            .call_rpc_frame(
                                &self.real_ep,
                                ctx.header,
                                payload,
                                Duration::from_secs(5),
                            )
                            .await;
                    }
                    let resp = self
                        .fwd
                        .call_rpc_frame(&self.real_ep, ctx.header, payload, Duration::from_secs(5))
                        .await?;
                    if let Ok(Some(raw)) = self
                        .s1
                        .kv()
                        .get(self.s1.cfs().state_cf, &encode_ino_key3(b"DL/", self.dir_a))
                        .await
                        && let Ok(rec) = zulufs_common::decode_compact::<DirRenameLockRecord>(&raw)
                    {
                        let _ = self.first_a_exp_ms.compare_exchange(
                            0,
                            rec.expires_at_ms,
                            Ordering::SeqCst,
                            Ordering::SeqCst,
                        );
                        self.latest_a_exp_ms
                            .store(rec.expires_at_ms, Ordering::SeqCst);
                    }
                    if self.check_concurrent_busy.swap(false, Ordering::SeqCst) {
                        let rev = self
                            .s0
                            .rename(RenameReq {
                                src_parent: InodeId::ROOT,
                                src_name: self.b_name.clone(),
                                dst_parent: self.dir_a,
                                dst_name: self.b_in_a_name.clone(),
                            })
                            .await;
                        if matches!(rev, Err(ZulufsError::Busy(_))) {
                            self.saw_concurrent_busy.store(true, Ordering::SeqCst);
                        }
                    }
                    return Ok(resp);
                }
                self.fwd
                    .call_rpc_frame(&self.real_ep, ctx.header, payload, Duration::from_secs(5))
                    .await
            })
        }
    }

    // -------------------------------------------------------------------------
    // Scenario 3: Live `Renew` during 3.2s `RemoveSrc` stall blocks `mv /b /a/b` & succeeds cleanly
    // -------------------------------------------------------------------------
    let a_name = find_name_for_half("c7_a", true, 0);
    let b_name = find_name_for_half("c7_b", false, 0);
    let a_in_b_name = find_name_for_half("c7_a_in_b", false, 1);
    let b_in_a_name = find_name_for_half("c7_b_in_a", false, 2);
    let dir_a = s1
        .mkdir(MkdirReq {
            parent: InodeId::ROOT,
            name: a_name.clone(),
            mode: 0o755,
            uid: 0,
            gid: 0,
        })
        .await
        .unwrap()
        .attr
        .inode_id;
    let dir_b = s0
        .mkdir(MkdirReq {
            parent: InodeId::ROOT,
            name: b_name.clone(),
            mode: 0o755,
            uid: 0,
            gid: 0,
        })
        .await
        .unwrap()
        .attr
        .inode_id;
    s1.pre_shard_dir(PreShardDirReq {
        dir_ino: dir_a,
        shard_ids: vec![HomeShardId(0)],
    })
    .await
    .unwrap();
    s0.pre_shard_dir(PreShardDirReq {
        dir_ino: dir_b,
        shard_ids: vec![HomeShardId(0)],
    })
    .await
    .unwrap();

    let proxy_tcp = TcpTransport::new();
    let now_s3 = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as u64;
    let proxy = Arc::new(RenameStallProxy {
        fwd: Arc::clone(&proxy_tcp),
        real_ep: srv_s1.endpoint().clone(),
        s0: Arc::clone(s0),
        s1: Arc::clone(s1),
        stall_rm_until_ms: AtomicU64::new(now_s3 + 3_200),
        renew_count: AtomicUsize::new(0),
        first_a_exp_ms: AtomicU64::new(0),
        latest_a_exp_ms: AtomicU64::new(0),
        expire_and_reverse_on_renew: AtomicBool::new(false),
        reversed_once: AtomicBool::new(false),
        dir_a,
        dir_b,
        b_name: b_name.clone(),
        b_in_a_name: b_in_a_name.clone(),
        saw_concurrent_busy: AtomicBool::new(false),
        check_concurrent_busy: AtomicBool::new(false),
    });
    let proxy_ep = proxy_tcp
        .bind_and_serve("127.0.0.1:0", Arc::clone(&proxy) as _, None)
        .await
        .unwrap();
    srv_s0
        .placement()
        .register_shard(PlacementRegisterShardReq {
            shard_id: HomeShardId(1),
            endpoints: vec![proxy_ep.as_str().to_owned()],
        })
        .await
        .unwrap();

    // Flip `check_concurrent_busy` on the 2nd Renew (which fires inside `RemoveSrc` after 2.5s).
    let proxy_bg = Arc::clone(&proxy);
    let busy_arm = tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(2_000)).await;
        proxy_bg.check_concurrent_busy.store(true, Ordering::SeqCst);
    });
    s0.rename(RenameReq {
        src_parent: InodeId::ROOT,
        src_name: a_name.clone(),
        dst_parent: dir_b,
        dst_name: a_in_b_name.clone(),
    })
    .await
    .unwrap();
    busy_arm.await.unwrap();
    assert!(
        proxy.renew_count.load(Ordering::SeqCst) >= 2,
        "expected >=2 Renew RPCs (pre-commit + RemoveSrc stall), got {}",
        proxy.renew_count.load(Ordering::SeqCst)
    );
    assert!(
        proxy.latest_a_exp_ms.load(Ordering::SeqCst) > proxy.first_a_exp_ms.load(Ordering::SeqCst),
        "expected Renew to extend b\"DL/{{a}}\" expires_at_ms ({} -> {})",
        proxy.first_a_exp_ms.load(Ordering::SeqCst),
        proxy.latest_a_exp_ms.load(Ordering::SeqCst)
    );
    assert!(
        proxy.saw_concurrent_busy.load(Ordering::SeqCst),
        "concurrent mv /b /a/b must be rejected with Busy while Renew keeps locks alive"
    );
    assert_eq!(
        s1.get_dir_meta(GetDirMetaReq { dir_ino: dir_a })
            .await
            .unwrap()
            .dir_meta
            .parent_ino,
        dir_b
    );
    for (ns, ino) in [(s1, dir_a), (s0, dir_b)] {
        assert!(
            ns.kv()
                .get(ns.cfs().state_cf, &encode_ino_key3(b"DL/", ino))
                .await
                .unwrap()
                .is_none(),
            "b\"DL/\" lock on {ino:?} must be released after rename completion"
        );
    }

    // -------------------------------------------------------------------------
    // Scenario 4: Post-InstallDst lock expiry + concurrent `mv /b /a/b` aborts cycle cleanly
    // -------------------------------------------------------------------------
    let a4_name = find_name_for_half("c7_a4", true, 3);
    let b4_name = find_name_for_half("c7_b4", false, 3);
    let a4_in_b4 = find_name_for_half("c7_a4_in_b4", false, 4);
    let b4_in_a4 = find_name_for_half("c7_b4_in_a4", false, 5);
    let a4 = s1
        .mkdir(MkdirReq {
            parent: InodeId::ROOT,
            name: a4_name.clone(),
            mode: 0o755,
            uid: 0,
            gid: 0,
        })
        .await
        .unwrap()
        .attr
        .inode_id;
    let b4 = s0
        .mkdir(MkdirReq {
            parent: InodeId::ROOT,
            name: b4_name.clone(),
            mode: 0o755,
            uid: 0,
            gid: 0,
        })
        .await
        .unwrap()
        .attr
        .inode_id;
    s1.pre_shard_dir(PreShardDirReq {
        dir_ino: a4,
        shard_ids: vec![HomeShardId(0)],
    })
    .await
    .unwrap();
    s0.pre_shard_dir(PreShardDirReq {
        dir_ino: b4,
        shard_ids: vec![HomeShardId(0)],
    })
    .await
    .unwrap();

    proxy_tcp.shutdown();
    let proxy4_tcp = TcpTransport::new();
    let now_s4 = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as u64;
    let proxy4 = Arc::new(RenameStallProxy {
        fwd: Arc::clone(&proxy4_tcp),
        real_ep: srv_s1.endpoint().clone(),
        s0: Arc::clone(s0),
        s1: Arc::clone(s1),
        stall_rm_until_ms: AtomicU64::new(now_s4 + 2_700),
        renew_count: AtomicUsize::new(0),
        first_a_exp_ms: AtomicU64::new(0),
        latest_a_exp_ms: AtomicU64::new(0),
        expire_and_reverse_on_renew: AtomicBool::new(true),
        reversed_once: AtomicBool::new(false),
        dir_a: a4,
        dir_b: b4,
        b_name: b4_name.clone(),
        b_in_a_name: b4_in_a4.clone(),
        saw_concurrent_busy: AtomicBool::new(false),
        check_concurrent_busy: AtomicBool::new(false),
    });
    let proxy4_ep = proxy4_tcp
        .bind_and_serve("127.0.0.1:0", Arc::clone(&proxy4) as _, None)
        .await
        .unwrap();
    srv_s0
        .placement()
        .register_shard(PlacementRegisterShardReq {
            shard_id: HomeShardId(1),
            endpoints: vec![proxy4_ep.as_str().to_owned()],
        })
        .await
        .unwrap();

    let cyc_err = s0
        .rename(RenameReq {
            src_parent: InodeId::ROOT,
            src_name: a4_name.clone(),
            dst_parent: b4,
            dst_name: a4_in_b4.clone(),
        })
        .await
        .expect_err("post-expiry cycle must abort with InvalidArgument");
    assert!(
        matches!(cyc_err, ZulufsError::InvalidArgument(_)),
        "expected InvalidArgument for post-expiry cycle abort, got {cyc_err:?}"
    );
    assert!(proxy4.reversed_once.load(Ordering::SeqCst));
    assert_eq!(
        s1.get_dir_meta(GetDirMetaReq { dir_ino: a4 })
            .await
            .unwrap()
            .dir_meta
            .parent_ino,
        InodeId::ROOT
    );
    assert_eq!(
        s0.get_dir_meta(GetDirMetaReq { dir_ino: b4 })
            .await
            .unwrap()
            .dir_meta
            .parent_ino,
        a4
    );
    assert!(
        s1.lookup_dentry(LookupReq {
            parent: InodeId::ROOT,
            name: a4_name.clone(),
        })
        .await
        .unwrap()
        .attr
        .is_some()
    );
    assert!(
        s0.lookup_dentry(LookupReq {
            parent: a4,
            name: b4_in_a4.clone(),
        })
        .await
        .unwrap()
        .attr
        .is_some()
    );
    assert!(
        s0.lookup_dentry(LookupReq {
            parent: b4,
            name: a4_in_b4.clone(),
        })
        .await
        .unwrap()
        .attr
        .is_none(),
        "cyclic destination b4/a4 must be reverted"
    );
    assert!(
        s0.kv()
            .scan_prefix(s0.cfs().state_cf, PREFIX_RENAME_INTENT)
            .await
            .unwrap()
            .is_empty(),
        "rename intent must be cleared after cyclic revert"
    );
    assert!(
        s0.kv()
            .scan_prefix(s0.cfs().state_cf, PREFIX_OUTBOX)
            .await
            .unwrap()
            .is_empty(),
        "cyclic abort must not leave an UpdateDirParent outbox item"
    );

    // Restore direct Shard 1 endpoint for Scenario 5.
    proxy4_tcp.shutdown();
    srv_s0
        .placement()
        .register_shard(PlacementRegisterShardReq {
            shard_id: HomeShardId(1),
            endpoints: vec![srv_s1.endpoint().as_str().to_owned()],
        })
        .await
        .unwrap();

    // -------------------------------------------------------------------------
    // Scenario 5: Outbox delivery & sweep reject stale cyclic UpdateDirParent / RenameIntent
    // -------------------------------------------------------------------------
    let a4_meta = s1
        .get_dir_meta(GetDirMetaReq { dir_ino: a4 })
        .await
        .unwrap();
    assert_eq!(a4_meta.dir_meta.parent_ino, InodeId::ROOT);
    let cyc_op_id = 700_500_001u64;
    s0.kv()
        .put(
            s0.cfs().state_cf,
            &encode_u64_key(b"U/", cyc_op_id),
            &zulufs_common::encode_compact(&CrossShardOutboxItem {
                op_id: cyc_op_id,
                target_shard: HomeShardId(1),
                op: CrossShardOutboxOp::UpdateDirParent {
                    dir_ino: a4,
                    new_parent: b4,
                    expected_old_parent: Some(InodeId::ROOT),
                    src_parent: Some(InodeId::ROOT),
                    observed_parent_gen: Some(a4_meta.parent_gen),
                    lock_intent_id: None,
                    dir_lock_expires_at_ms: None,
                },
            })
            .unwrap(),
        )
        .await
        .unwrap();
    let _ = s0.run_outbox_delivery_pass().await.unwrap();
    assert_eq!(
        s1.get_dir_meta(GetDirMetaReq { dir_ino: a4 })
            .await
            .unwrap()
            .dir_meta
            .parent_ino,
        InodeId::ROOT,
        "run_outbox_delivery_pass must drop cyclic UpdateDirParent even when CAS matches"
    );
    assert!(
        s0.kv()
            .get(s0.cfs().state_cf, &encode_u64_key(b"U/", cyc_op_id))
            .await
            .unwrap()
            .is_none(),
        "stale cyclic UpdateDirParent outbox item must be completed/dropped"
    );

    // Seed stale cyclic `b4/a4 -> a4` + expired `RenameIntentRecord` and run sweep:
    let sweep_intent_id = 700_500_002u64;
    s0.cross_shard_rename_commit(CrossShardRenameCommitReq {
        action: CrossShardRenameAction::InstallDst {
            intent_id: sweep_intent_id,
            dst_parent: b4,
            dst_name: a4_in_b4.clone(),
            entry: DirEntry {
                inode_id: a4,
                file_type: FileType::Directory,
                name: bytes::Bytes::from(a4_in_b4.clone()),
            },
            overwritten_dir_freeze: None,
            dir_lock_expires_at_ms: None,
        },
    })
    .await
    .unwrap();
    s0.kv()
        .put(
            s0.cfs().state_cf,
            &encode_u64_key(b"M/", sweep_intent_id),
            &zulufs_common::encode_compact(&RenameIntentRecord {
                intent_id: sweep_intent_id,
                src_parent: InodeId::ROOT,
                src_name: a4_name.clone(),
                src_partition_shard: HomeShardId(1),
                dst_parent: b4,
                dst_name: a4_in_b4.clone(),
                dst_partition_shard: HomeShardId(0),
                moved_inode: a4,
                moved_file_type: FileType::Directory,
                expires_at_ms: 1,
                observed_parent: Some(InodeId::ROOT),
                observed_parent_gen: Some(a4_meta.parent_gen),
                locked_dirs: Vec::new(),
            })
            .unwrap(),
        )
        .await
        .unwrap();
    let _ = s0.sweep_expired_freezes_and_trash().await.unwrap();
    assert_eq!(
        s1.get_dir_meta(GetDirMetaReq { dir_ino: a4 })
            .await
            .unwrap()
            .dir_meta
            .parent_ino,
        InodeId::ROOT,
        "sweep must not update a4.parent_ino to b4 when b4 is under a4"
    );
    assert_eq!(
        s0.get_dir_meta(GetDirMetaReq { dir_ino: b4 })
            .await
            .unwrap()
            .dir_meta
            .parent_ino,
        a4
    );
    assert!(
        s0.lookup_dentry(LookupReq {
            parent: b4,
            name: a4_in_b4,
        })
        .await
        .unwrap()
        .attr
        .is_none(),
        "sweep must revert cyclic b4/a4 destination"
    );
    assert!(
        s0.kv()
            .get(s0.cfs().state_cf, &encode_u64_key(b"M/", sweep_intent_id))
            .await
            .unwrap()
            .is_none(),
        "sweep must clear expired cyclic RenameIntentRecord"
    );

    srv_s1.shutdown().await;
    srv_s0.shutdown().await;
}

/// Cycle 8 regression test covering all 4 blocking findings from Cycle 7 `pro` Branch Reviewer:
/// 1. Sweep cycle-abort writes `b"NR/{intent_id}" = [2u8]` (`AbortRenameSrc`) before reverting
///    `/b/a` & clearing `b"M/"`, and a delayed `RemoveSrc(intent_id)` is rejected with `StaleHandle`
///    leaving `/a` intact.
/// 2. Atomic `NamespaceCmd::RenewRenameIntent` extends a live `b"M/{intent_id}"` and is a strict
///    no-op (never resurrects!) after `ClearRenameIntent`.
/// 3. `RemoveSrc` rejects expired `dir_lock_expires_at_ms` and missing/wrong-owner co-located
///    `b"DL/{expected_inode}"` with `Busy` without deleting `/a`, and succeeds once the lock is valid.
/// 4. `run_outbox_delivery_pass` with `lock_intent_id = Some(lid)` where the first sorted dir's
///    `b"DL/"` is active under `lid` and the second dir's `b"DL/"` is expired/missing releases `lid`,
///    re-acquires under `temp_id`, delivers `UpdateDirParent` in a single pass without livelock,
///    and leaves all `b"DL/"` locks released.
/// 5. `ApplyOutboxOp(UpdateDirParent)` rejects expired `dir_lock_expires_at_ms` and
///    missing/wrong-owner co-located `b"DL/{dir_ino}"` with `Busy` without mutating `parent_ino`
///    and without writing `b"V/{op_id}"`, and succeeds once `b"DL/{dir_ino}"` is held by `lock_intent_id`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cycle8_fenced_remove_src_abort_intent_renew_outbox_livelock_and_parent_update_fence() {
    use zulufs_common::{
        ApplyOutboxOpReq, CrossShardOutboxItem, CrossShardOutboxOp, CrossShardRenameAction,
        CrossShardRenameCommitReq, DirEntry, DirRenameLockAction, DirRenameLockReq, FileType,
    };
    use zulufs_meta::namespace::types::{
        DirRenameLockRecord, RenameIntentRecord, encode_ino_key3, encode_u64_key, encode_u64_key3,
    };

    let srv_s0 = start_manual_sweep_meta(&[0], 0, 0).await;
    let s0 = srv_s0.namespace_shard(HomeShardId(0)).unwrap();

    let srv_s1 = MetaServer::start(
        MetaServerConfig {
            node_id: 1,
            bind_addr: "127.0.0.1:0".into(),
            shards: vec![HomeShardId(1)],
            host_placement: false,
            placement_endpoints: vec![srv_s0.endpoint().clone()],
            namespace: NamespaceConfig {
                home_shard: HomeShardId(1),
                session_grace_ms: 60_000,
                split_threshold: 0,
                trash_retention_ms: 0,
            },
            background_sweep_interval: Duration::from_secs(3600),
            ..MetaServerConfig::default()
        },
        Arc::new(MemoryEngine::new()),
    )
    .await
    .unwrap();
    let mut mem_s1 = BTreeMap::new();
    mem_s1.insert(1, srv_s1.endpoint().clone());
    srv_s1.initialize_cluster(mem_s1).await.unwrap();
    while !srv_s1.namespace_shard(HomeShardId(1)).unwrap().is_leader() {
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let s1 = srv_s1.namespace_shard(HomeShardId(1)).unwrap();

    s0.bootstrap_root().await.unwrap();
    s0.pre_shard_dir(PreShardDirReq {
        dir_ino: InodeId::ROOT,
        shard_ids: vec![HomeShardId(0), HomeShardId(1)],
    })
    .await
    .unwrap();

    let now_ms = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as u64;
    let future_ms = now_ms + 30_000;

    // -------------------------------------------------------------------------
    // Scenario 1: Sweep cycle-abort writes `b"NR/{intent_id}" = [2u8]` and blocks delayed RemoveSrc
    // -------------------------------------------------------------------------
    let a_name = find_name_for_half("c8_a", true, 0);
    let b_name = find_name_for_half("c8_b", false, 0);
    let a_in_b = find_name_for_half("c8_a_in_b", false, 1);
    let b_in_a = find_name_for_half("c8_b_in_a", false, 2);
    let dir_a = s1
        .mkdir(MkdirReq {
            parent: InodeId::ROOT,
            name: a_name.clone(),
            mode: 0o755,
            uid: 0,
            gid: 0,
        })
        .await
        .unwrap()
        .attr
        .inode_id;
    let dir_b = s0
        .mkdir(MkdirReq {
            parent: InodeId::ROOT,
            name: b_name.clone(),
            mode: 0o755,
            uid: 0,
            gid: 0,
        })
        .await
        .unwrap()
        .attr
        .inode_id;
    s1.pre_shard_dir(PreShardDirReq {
        dir_ino: dir_a,
        shard_ids: vec![HomeShardId(0)],
    })
    .await
    .unwrap();
    s0.pre_shard_dir(PreShardDirReq {
        dir_ino: dir_b,
        shard_ids: vec![HomeShardId(0)],
    })
    .await
    .unwrap();

    // Create cyclic state: `b/a -> a`, `a/b -> b` (`b.parent_ino = a`, `a.parent_ino = ROOT`),
    // while `ROOT/a_name -> a` is still present.
    s0.rename(RenameReq {
        src_parent: InodeId::ROOT,
        src_name: b_name.clone(),
        dst_parent: dir_a,
        dst_name: b_in_a.clone(),
    })
    .await
    .unwrap();
    let sw_intent = 800_001_001u64;
    s0.cross_shard_rename_commit(CrossShardRenameCommitReq {
        action: CrossShardRenameAction::InstallDst {
            intent_id: sw_intent,
            dst_parent: dir_b,
            dst_name: a_in_b.clone(),
            entry: DirEntry {
                inode_id: dir_a,
                file_type: FileType::Directory,
                name: bytes::Bytes::from(a_in_b.clone()),
            },
            overwritten_dir_freeze: None,
            dir_lock_expires_at_ms: None,
        },
    })
    .await
    .unwrap();
    let a_meta = s1
        .get_dir_meta(GetDirMetaReq { dir_ino: dir_a })
        .await
        .unwrap();
    s0.kv()
        .put(
            s0.cfs().state_cf,
            &encode_u64_key(b"M/", sw_intent),
            &zulufs_common::encode_compact(&RenameIntentRecord {
                intent_id: sw_intent,
                src_parent: InodeId::ROOT,
                src_name: a_name.clone(),
                src_partition_shard: HomeShardId(1),
                dst_parent: dir_b,
                dst_name: a_in_b.clone(),
                dst_partition_shard: HomeShardId(0),
                moved_inode: dir_a,
                moved_file_type: FileType::Directory,
                expires_at_ms: 1,
                observed_parent: Some(InodeId::ROOT),
                observed_parent_gen: Some(a_meta.parent_gen),
                locked_dirs: Vec::new(),
            })
            .unwrap(),
        )
        .await
        .unwrap();

    let _ = s0.sweep_expired_freezes_and_trash().await.unwrap();
    assert_eq!(
        s1.kv()
            .get(s1.cfs().state_cf, &encode_u64_key3(b"NR/", sw_intent))
            .await
            .unwrap()
            .as_deref(),
        Some([2u8].as_slice()),
        "sweep cycle-abort must persist b\"NR/{{intent_id}}\" = [2u8] BEFORE clearing intent"
    );
    assert!(
        s0.lookup_dentry(LookupReq {
            parent: dir_b,
            name: a_in_b.clone(),
        })
        .await
        .unwrap()
        .attr
        .is_none(),
        "sweep cycle-abort must revert cyclic b/a"
    );
    assert!(
        s0.kv()
            .get(s0.cfs().state_cf, &encode_u64_key(b"M/", sw_intent))
            .await
            .unwrap()
            .is_none(),
        "sweep cycle-abort must clear b\"M/\""
    );
    let delayed_err = s1
        .cross_shard_rename_commit(CrossShardRenameCommitReq {
            action: CrossShardRenameAction::RemoveSrc {
                intent_id: sw_intent,
                src_parent: InodeId::ROOT,
                src_name: a_name.clone(),
                expected_inode: dir_a,
                dir_lock_expires_at_ms: None,
            },
        })
        .await
        .expect_err("delayed RemoveSrc after AbortRenameSrc must fail with StaleHandle");
    assert!(
        matches!(delayed_err, ZulufsError::StaleHandle(_)),
        "expected StaleHandle, got {delayed_err:?}"
    );
    assert!(
        s1.lookup_dentry(LookupReq {
            parent: InodeId::ROOT,
            name: a_name.clone(),
        })
        .await
        .unwrap()
        .attr
        .is_some(),
        "ROOT/a must remain intact after fenced delayed RemoveSrc"
    );
    let delayed_checked_err = s1
        .cross_shard_rename_commit(CrossShardRenameCommitReq {
            action: CrossShardRenameAction::RemoveSrcChecked {
                intent_id: sw_intent,
                src_parent: InodeId::ROOT,
                src_name: a_name.clone(),
                expected_inode: dir_a,
                caller_uid: 0,
                dir_lock_expires_at_ms: None,
            },
        })
        .await
        .expect_err("delayed RemoveSrcChecked after AbortRenameSrc must fail with StaleHandle");
    assert!(
        matches!(delayed_checked_err, ZulufsError::StaleHandle(_)),
        "expected StaleHandle, got {delayed_checked_err:?}"
    );
    assert!(
        s1.lookup_dentry(LookupReq {
            parent: InodeId::ROOT,
            name: a_name.clone(),
        })
        .await
        .unwrap()
        .attr
        .is_some(),
        "ROOT/a must remain intact after fenced delayed RemoveSrcChecked"
    );
    let delayed_auth_err = s1
        .cross_shard_rename_commit(CrossShardRenameCommitReq {
            action: CrossShardRenameAction::AuthorizeSrcChecked {
                intent_id: sw_intent,
                src_parent: InodeId::ROOT,
                src_name: a_name.clone(),
                expected_inode: dir_a,
                caller_uid: 0,
            },
        })
        .await
        .expect_err("delayed AuthorizeSrcChecked after AbortRenameSrc must fail with StaleHandle");
    assert!(
        matches!(delayed_auth_err, ZulufsError::StaleHandle(_)),
        "expected StaleHandle, got {delayed_auth_err:?}"
    );

    // -------------------------------------------------------------------------
    // Scenario 2: Atomic `RenewRenameIntent` extends live intent & never resurrects cleared intent
    // -------------------------------------------------------------------------
    let ren_intent = 800_002_001u64;
    let init_rec = RenameIntentRecord {
        intent_id: ren_intent,
        src_parent: InodeId::ROOT,
        src_name: a_name.clone(),
        src_partition_shard: HomeShardId(1),
        dst_parent: dir_b,
        dst_name: a_in_b.clone(),
        dst_partition_shard: HomeShardId(0),
        moved_inode: dir_a,
        moved_file_type: FileType::Directory,
        expires_at_ms: now_ms + 1_000,
        observed_parent: Some(InodeId::ROOT),
        observed_parent_gen: Some(a_meta.parent_gen),
        locked_dirs: vec![dir_a],
    };
    s0.raft()
        .client_write(MetaRaftRequest {
            proposed_ts_ms: now_ms,
            payload: zulufs_common::encode_compact(&NamespaceCmd::RecordRenameIntent(init_rec))
                .unwrap(),
        })
        .await
        .unwrap();
    let extended_ms = now_ms + 20_000;
    s0.raft()
        .client_write(MetaRaftRequest {
            proposed_ts_ms: now_ms,
            payload: zulufs_common::encode_compact(&NamespaceCmd::RenewRenameIntent {
                intent_id: ren_intent,
                new_expires_at_ms: extended_ms,
                locked_dirs: Some(vec![dir_a, dir_b]),
            })
            .unwrap(),
        })
        .await
        .unwrap();
    let live_after: RenameIntentRecord = zulufs_common::decode_compact(
        &s0.kv()
            .get(s0.cfs().state_cf, &encode_u64_key(b"M/", ren_intent))
            .await
            .unwrap()
            .unwrap(),
    )
    .unwrap();
    assert_eq!(live_after.expires_at_ms, extended_ms);
    let mut expected_locked = vec![dir_a, dir_b];
    expected_locked.sort_by_key(|ino| ino.as_raw());
    assert_eq!(live_after.locked_dirs, expected_locked);

    s0.raft()
        .client_write(MetaRaftRequest {
            proposed_ts_ms: now_ms,
            payload: zulufs_common::encode_compact(&NamespaceCmd::RenewRenameIntent {
                intent_id: ren_intent,
                new_expires_at_ms: now_ms + 500,
                locked_dirs: Some(vec![dir_a]),
            })
            .unwrap(),
        })
        .await
        .unwrap();
    let live_monotonic: RenameIntentRecord = zulufs_common::decode_compact(
        &s0.kv()
            .get(s0.cfs().state_cf, &encode_u64_key(b"M/", ren_intent))
            .await
            .unwrap()
            .unwrap(),
    )
    .unwrap();
    assert_eq!(
        live_monotonic.expires_at_ms, extended_ms,
        "RenewRenameIntent must be monotonic and never shrink expires_at_ms"
    );
    assert_eq!(
        live_monotonic.locked_dirs, expected_locked,
        "RenewRenameIntent must union locked_dirs and never drop prior entries"
    );

    s0.raft()
        .client_write(MetaRaftRequest {
            proposed_ts_ms: now_ms,
            payload: zulufs_common::encode_compact(&NamespaceCmd::ClearRenameIntent {
                intent_id: ren_intent,
                stage_parent_update_outbox: false,
            })
            .unwrap(),
        })
        .await
        .unwrap();
    s0.raft()
        .client_write(MetaRaftRequest {
            proposed_ts_ms: now_ms,
            payload: zulufs_common::encode_compact(&NamespaceCmd::RenewRenameIntent {
                intent_id: ren_intent,
                new_expires_at_ms: extended_ms + 30_000,
                locked_dirs: Some(vec![dir_a, dir_b]),
            })
            .unwrap(),
        })
        .await
        .unwrap();
    assert!(
        s0.kv()
            .get(s0.cfs().state_cf, &encode_u64_key(b"M/", ren_intent))
            .await
            .unwrap()
            .is_none(),
        "RenewRenameIntent must NEVER resurrect a cleared RenameIntentRecord"
    );

    // -------------------------------------------------------------------------
    // Scenario 3: `RemoveSrc` rejects expired lease & missing/wrong co-located `b"DL/"`
    // -------------------------------------------------------------------------
    let rm_name = find_name_for_half("c8_rm", true, 3);
    let rm_dir = s1
        .mkdir(MkdirReq {
            parent: InodeId::ROOT,
            name: rm_name.clone(),
            mode: 0o755,
            uid: 0,
            gid: 0,
        })
        .await
        .unwrap()
        .attr
        .inode_id;
    let rm_intent = 800_003_001u64;
    // Expired timestamp -> Busy.
    let err = s1
        .cross_shard_rename_commit(CrossShardRenameCommitReq {
            action: CrossShardRenameAction::RemoveSrc {
                intent_id: rm_intent,
                src_parent: InodeId::ROOT,
                src_name: rm_name.clone(),
                expected_inode: rm_dir,
                dir_lock_expires_at_ms: Some(1),
            },
        })
        .await
        .expect_err("RemoveSrc with expired dir_lock_expires_at_ms must fail with Busy");
    assert!(matches!(err, ZulufsError::Busy(_)), "got {err:?}");

    // Missing lock -> Busy.
    let err = s1
        .cross_shard_rename_commit(CrossShardRenameCommitReq {
            action: CrossShardRenameAction::RemoveSrc {
                intent_id: rm_intent,
                src_parent: InodeId::ROOT,
                src_name: rm_name.clone(),
                expected_inode: rm_dir,
                dir_lock_expires_at_ms: Some(future_ms),
            },
        })
        .await
        .expect_err("RemoveSrc without co-located b\"DL/\" lock must fail with Busy");
    assert!(matches!(err, ZulufsError::Busy(_)), "got {err:?}");

    // Wrong owner lock -> Busy.
    s1.dir_rename_lock(DirRenameLockReq {
        dir_ino: rm_dir,
        intent_id: 800_003_999,
        action: DirRenameLockAction::Acquire { lease_ms: 10_000 },
    })
    .await
    .unwrap();
    let err = s1
        .cross_shard_rename_commit(CrossShardRenameCommitReq {
            action: CrossShardRenameAction::RemoveSrc {
                intent_id: rm_intent,
                src_parent: InodeId::ROOT,
                src_name: rm_name.clone(),
                expected_inode: rm_dir,
                dir_lock_expires_at_ms: Some(future_ms),
            },
        })
        .await
        .expect_err("RemoveSrc with wrong-owner b\"DL/\" lock must fail with Busy");
    assert!(matches!(err, ZulufsError::Busy(_)), "got {err:?}");
    s1.dir_rename_lock(DirRenameLockReq {
        dir_ino: rm_dir,
        intent_id: 800_003_999,
        action: DirRenameLockAction::Release,
    })
    .await
    .unwrap();
    assert!(
        s1.lookup_dentry(LookupReq {
            parent: InodeId::ROOT,
            name: rm_name.clone(),
        })
        .await
        .unwrap()
        .attr
        .is_some(),
        "rm_dir must still exist after rejected RemoveSrc attempts"
    );

    // Valid lock -> succeeds!
    s1.dir_rename_lock(DirRenameLockReq {
        dir_ino: rm_dir,
        intent_id: rm_intent,
        action: DirRenameLockAction::Acquire { lease_ms: 10_000 },
    })
    .await
    .unwrap();
    s1.cross_shard_rename_commit(CrossShardRenameCommitReq {
        action: CrossShardRenameAction::RemoveSrc {
            intent_id: rm_intent,
            src_parent: InodeId::ROOT,
            src_name: rm_name.clone(),
            expected_inode: rm_dir,
            dir_lock_expires_at_ms: Some(future_ms),
        },
    })
    .await
    .unwrap();
    assert!(
        s1.lookup_dentry(LookupReq {
            parent: InodeId::ROOT,
            name: rm_name,
        })
        .await
        .unwrap()
        .attr
        .is_none()
    );
    s1.dir_rename_lock(DirRenameLockReq {
        dir_ino: rm_dir,
        intent_id: rm_intent,
        action: DirRenameLockAction::Release,
    })
    .await
    .unwrap();

    // -------------------------------------------------------------------------
    // Scenario 4: `run_outbox_delivery_pass` partial `renew` failure avoids livelock
    // -------------------------------------------------------------------------
    let p_dir = s0
        .mkdir(MkdirReq {
            parent: InodeId::ROOT,
            name: find_name_for_half("c8_p_dst", false, 4),
            mode: 0o755,
            uid: 0,
            gid: 0,
        })
        .await
        .unwrap()
        .attr
        .inode_id;
    let m_dir = s1
        .mkdir(MkdirReq {
            parent: InodeId::ROOT,
            name: find_name_for_half("c8_p_mv", true, 4),
            mode: 0o755,
            uid: 0,
            gid: 0,
        })
        .await
        .unwrap()
        .attr
        .inode_id;
    let m_meta = s1
        .get_dir_meta(GetDirMetaReq { dir_ino: m_dir })
        .await
        .unwrap();
    let partial_lid = 800_004_001u64;
    let mut sorted_pair = [p_dir, m_dir];
    sorted_pair.sort_by_key(|ino| ino.as_raw());
    let (first_ino, second_ino) = (sorted_pair[0], sorted_pair[1]);
    let (first_ns, second_ns) = if first_ino.home_shard() == HomeShardId(0) {
        (s0, s1)
    } else {
        (s1, s0)
    };
    first_ns
        .dir_rename_lock(DirRenameLockReq {
            dir_ino: first_ino,
            intent_id: partial_lid,
            action: DirRenameLockAction::Acquire { lease_ms: 10_000 },
        })
        .await
        .unwrap();
    second_ns
        .kv()
        .put(
            second_ns.cfs().state_cf,
            &encode_ino_key3(b"DL/", second_ino),
            &zulufs_common::encode_compact(&DirRenameLockRecord {
                intent_id: partial_lid,
                expires_at_ms: 1,
            })
            .unwrap(),
        )
        .await
        .unwrap();

    let live_op_id = 800_004_100u64;
    s0.kv()
        .put(
            s0.cfs().state_cf,
            &encode_u64_key(b"U/", live_op_id),
            &zulufs_common::encode_compact(&CrossShardOutboxItem {
                op_id: live_op_id,
                target_shard: HomeShardId(1),
                op: CrossShardOutboxOp::UpdateDirParent {
                    dir_ino: m_dir,
                    new_parent: p_dir,
                    expected_old_parent: Some(InodeId::ROOT),
                    src_parent: Some(InodeId::ROOT),
                    observed_parent_gen: Some(m_meta.parent_gen),
                    lock_intent_id: Some(partial_lid),
                    dir_lock_expires_at_ms: None,
                },
            })
            .unwrap(),
        )
        .await
        .unwrap();
    let delivered = s0.run_outbox_delivery_pass().await.unwrap();
    assert_eq!(
        delivered, 1,
        "partial renew failure must release lid and deliver via temp_id in a single pass"
    );
    assert_eq!(
        s1.get_dir_meta(GetDirMetaReq { dir_ino: m_dir })
            .await
            .unwrap()
            .dir_meta
            .parent_ino,
        p_dir
    );
    for (ns, ino) in [(s0, p_dir), (s1, m_dir)] {
        assert!(
            ns.kv()
                .get(ns.cfs().state_cf, &encode_ino_key3(b"DL/", ino))
                .await
                .unwrap()
                .is_none(),
            "all b\"DL/\" locks must be released after outbox delivery"
        );
    }

    // -------------------------------------------------------------------------
    // Scenario 5: `ApplyOutboxOp(UpdateDirParent)` enforces lock expiry & co-located b"DL/"
    // -------------------------------------------------------------------------
    let m2_dir = s1
        .mkdir(MkdirReq {
            parent: InodeId::ROOT,
            name: find_name_for_half("c8_p2_mv", true, 5),
            mode: 0o755,
            uid: 0,
            gid: 0,
        })
        .await
        .unwrap()
        .attr
        .inode_id;
    let m2_meta = s1
        .get_dir_meta(GetDirMetaReq { dir_ino: m2_dir })
        .await
        .unwrap();
    let fence_op_id = 800_005_001u64;
    let fence_intent = 800_005_002u64;
    // Expired timestamp -> Busy, no V/ dedup key written.
    let err = s1
        .apply_outbox_op(ApplyOutboxOpReq {
            item: CrossShardOutboxItem {
                op_id: fence_op_id,
                target_shard: HomeShardId(1),
                op: CrossShardOutboxOp::UpdateDirParent {
                    dir_ino: m2_dir,
                    new_parent: p_dir,
                    expected_old_parent: Some(InodeId::ROOT),
                    src_parent: Some(InodeId::ROOT),
                    observed_parent_gen: Some(m2_meta.parent_gen),
                    lock_intent_id: Some(fence_intent),
                    dir_lock_expires_at_ms: Some(1),
                },
            },
            sender_acked_watermark: None,
        })
        .await
        .expect_err("UpdateDirParent with expired lease must fail with Busy");
    assert!(matches!(err, ZulufsError::Busy(_)), "got {err:?}");

    // Missing lock -> Busy.
    let err = s1
        .apply_outbox_op(ApplyOutboxOpReq {
            item: CrossShardOutboxItem {
                op_id: fence_op_id,
                target_shard: HomeShardId(1),
                op: CrossShardOutboxOp::UpdateDirParent {
                    dir_ino: m2_dir,
                    new_parent: p_dir,
                    expected_old_parent: Some(InodeId::ROOT),
                    src_parent: Some(InodeId::ROOT),
                    observed_parent_gen: Some(m2_meta.parent_gen),
                    lock_intent_id: Some(fence_intent),
                    dir_lock_expires_at_ms: Some(future_ms),
                },
            },
            sender_acked_watermark: None,
        })
        .await
        .expect_err("UpdateDirParent without co-located b\"DL/\" lock must fail with Busy");
    assert!(matches!(err, ZulufsError::Busy(_)), "got {err:?}");

    // Wrong owner lock -> Busy.
    s1.dir_rename_lock(DirRenameLockReq {
        dir_ino: m2_dir,
        intent_id: 800_005_999,
        action: DirRenameLockAction::Acquire { lease_ms: 10_000 },
    })
    .await
    .unwrap();
    let err = s1
        .apply_outbox_op(ApplyOutboxOpReq {
            item: CrossShardOutboxItem {
                op_id: fence_op_id,
                target_shard: HomeShardId(1),
                op: CrossShardOutboxOp::UpdateDirParent {
                    dir_ino: m2_dir,
                    new_parent: p_dir,
                    expected_old_parent: Some(InodeId::ROOT),
                    src_parent: Some(InodeId::ROOT),
                    observed_parent_gen: Some(m2_meta.parent_gen),
                    lock_intent_id: Some(fence_intent),
                    dir_lock_expires_at_ms: Some(future_ms),
                },
            },
            sender_acked_watermark: None,
        })
        .await
        .expect_err("UpdateDirParent with wrong-owner b\"DL/\" lock must fail with Busy");
    assert!(matches!(err, ZulufsError::Busy(_)), "got {err:?}");
    assert_eq!(
        s1.get_dir_meta(GetDirMetaReq { dir_ino: m2_dir })
            .await
            .unwrap()
            .dir_meta
            .parent_ino,
        InodeId::ROOT
    );
    assert!(
        s1.kv()
            .get(s1.cfs().state_cf, &encode_u64_key(b"V/", fence_op_id))
            .await
            .unwrap()
            .is_none(),
        "rejected UpdateDirParent must NOT write b\"V/\" dedup key"
    );
    s1.dir_rename_lock(DirRenameLockReq {
        dir_ino: m2_dir,
        intent_id: 800_005_999,
        action: DirRenameLockAction::Release,
    })
    .await
    .unwrap();

    // Valid lock -> succeeds!
    s1.dir_rename_lock(DirRenameLockReq {
        dir_ino: m2_dir,
        intent_id: fence_intent,
        action: DirRenameLockAction::Acquire { lease_ms: 10_000 },
    })
    .await
    .unwrap();
    s1.apply_outbox_op(ApplyOutboxOpReq {
        item: CrossShardOutboxItem {
            op_id: fence_op_id,
            target_shard: HomeShardId(1),
            op: CrossShardOutboxOp::UpdateDirParent {
                dir_ino: m2_dir,
                new_parent: p_dir,
                expected_old_parent: Some(InodeId::ROOT),
                src_parent: Some(InodeId::ROOT),
                observed_parent_gen: Some(m2_meta.parent_gen),
                lock_intent_id: Some(fence_intent),
                dir_lock_expires_at_ms: Some(future_ms),
            },
        },
        sender_acked_watermark: None,
    })
    .await
    .unwrap();
    assert_eq!(
        s1.get_dir_meta(GetDirMetaReq { dir_ino: m2_dir })
            .await
            .unwrap()
            .dir_meta
            .parent_ino,
        p_dir
    );
    s1.dir_rename_lock(DirRenameLockReq {
        dir_ino: m2_dir,
        intent_id: fence_intent,
        action: DirRenameLockAction::Release,
    })
    .await
    .unwrap();

    srv_s1.shutdown().await;
    srv_s0.shutdown().await;
}

/// Regression tests for Cycle 9 review findings:
/// 1. Sweep `RemoveSrc` returning `Err(StaleHandle)` after partial cycle-abort clears `b"M/"`
///    without leaking (both when `dst` was already reverted and when duplicate `dst` remains).
/// 2. Sweep `RemoveSrc` probes `intent.src_partition_shard` when `src_parent` split after
///    `AbortRenameSrc` wrote `b"NR/" = [2u8]` so the post-split shard never deletes `src/a`.
/// 3. Cycle-abort probes `orig_src_shard` when `src_parent` was rmdir'd or split after
///    `RemoveSrc` committed `b"NR/" = [1u8]` so `dst/a` (the sole link) is never reverted.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cycle9_sweep_stale_handle_recovery_and_abort_src_probe_after_rmdir_or_split() {
    use zulufs_common::{
        CrossShardRenameAction, CrossShardRenameCommitReq, DirEntry, DirRenameLockAction,
        DirRenameLockReq, FileType, RmdirReq, SplitDirSubrangeReq,
    };
    use zulufs_meta::namespace::types::{
        RenameIntentRecord, encode_ino_key3, encode_u64_key, encode_u64_key3,
    };

    let srv_s0 = start_manual_sweep_meta(&[0], 0, 0).await;
    let s0 = srv_s0.namespace_shard(HomeShardId(0)).unwrap();

    let srv_s1 = MetaServer::start(
        MetaServerConfig {
            node_id: 1,
            bind_addr: "127.0.0.1:0".into(),
            shards: vec![HomeShardId(1)],
            host_placement: false,
            placement_endpoints: vec![srv_s0.endpoint().clone()],
            namespace: NamespaceConfig {
                home_shard: HomeShardId(1),
                session_grace_ms: 60_000,
                split_threshold: 0,
                trash_retention_ms: 0,
            },
            background_sweep_interval: Duration::from_secs(3600),
            ..MetaServerConfig::default()
        },
        Arc::new(MemoryEngine::new()),
    )
    .await
    .unwrap();
    let mut mem_s1 = BTreeMap::new();
    mem_s1.insert(1, srv_s1.endpoint().clone());
    srv_s1.initialize_cluster(mem_s1).await.unwrap();
    while !srv_s1.namespace_shard(HomeShardId(1)).unwrap().is_leader() {
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let s1 = srv_s1.namespace_shard(HomeShardId(1)).unwrap();

    s0.bootstrap_root().await.unwrap();
    s0.pre_shard_dir(PreShardDirReq {
        dir_ino: InodeId::ROOT,
        shard_ids: vec![HomeShardId(0), HomeShardId(1)],
    })
    .await
    .unwrap();

    // -------------------------------------------------------------------------
    // Case 1: Sweep `StaleHandle` Variant A — `dst` already reverted, `b"NR/" = [2u8]`
    // -------------------------------------------------------------------------
    let c1_src_name = find_name_for_half("c9_c1_src", true, 1);
    let c1_dst_name = find_name_for_half("c9_c1_dst", false, 1);
    let c1_dst_child = find_name_for_half("c9_c1_mv", false, 2);
    let c1_src_dir = s1
        .mkdir(MkdirReq {
            parent: InodeId::ROOT,
            name: c1_src_name.clone(),
            mode: 0o755,
            uid: 0,
            gid: 0,
        })
        .await
        .unwrap()
        .attr
        .inode_id;
    let c1_dst_dir = s0
        .mkdir(MkdirReq {
            parent: InodeId::ROOT,
            name: c1_dst_name.clone(),
            mode: 0o755,
            uid: 0,
            gid: 0,
        })
        .await
        .unwrap()
        .attr
        .inode_id;
    let c1_meta = s1
        .get_dir_meta(GetDirMetaReq {
            dir_ino: c1_src_dir,
        })
        .await
        .unwrap();
    let c1_intent = 900_001_001u64;
    s0.kv()
        .put(
            s0.cfs().state_cf,
            &encode_u64_key3(b"NI/", c1_intent),
            &[1u8],
        )
        .await
        .unwrap();
    s1.kv()
        .put(
            s1.cfs().state_cf,
            &encode_u64_key3(b"NR/", c1_intent),
            &[2u8],
        )
        .await
        .unwrap();
    s0.kv()
        .put(
            s0.cfs().state_cf,
            &encode_u64_key(b"M/", c1_intent),
            &zulufs_common::encode_compact(&RenameIntentRecord {
                intent_id: c1_intent,
                src_parent: InodeId::ROOT,
                src_name: c1_src_name.clone(),
                src_partition_shard: HomeShardId(1),
                dst_parent: c1_dst_dir,
                dst_name: c1_dst_child.clone(),
                dst_partition_shard: HomeShardId(0),
                moved_inode: c1_src_dir,
                moved_file_type: FileType::Directory,
                expires_at_ms: 1,
                observed_parent: Some(InodeId::ROOT),
                observed_parent_gen: Some(c1_meta.parent_gen),
                locked_dirs: Vec::new(),
            })
            .unwrap(),
        )
        .await
        .unwrap();

    let swept1 = s0.sweep_expired_freezes_and_trash().await.unwrap();
    assert!(
        swept1 >= 1,
        "sweep Variant A must clear previously aborted intent"
    );
    assert!(
        s0.kv()
            .get(s0.cfs().state_cf, &encode_u64_key(b"M/", c1_intent))
            .await
            .unwrap()
            .is_none(),
        "Variant A must clear b\"M/\" without leaking"
    );
    assert!(
        s1.lookup_dentry(LookupReq {
            parent: InodeId::ROOT,
            name: c1_src_name,
        })
        .await
        .unwrap()
        .attr
        .is_some(),
        "Variant A must keep source intact"
    );
    assert_eq!(
        s1.get_dir_meta(GetDirMetaReq {
            dir_ino: c1_src_dir
        })
        .await
        .unwrap()
        .dir_meta
        .parent_ino,
        InodeId::ROOT,
        "Variant A must NOT update parent_ino"
    );

    // -------------------------------------------------------------------------
    // Case 2: Sweep `StaleHandle` Variant B — duplicate `dst` remains, `b"NR/" = [2u8]`, acyclic
    // -------------------------------------------------------------------------
    let c2_src_name = find_name_for_half("c9_c2_src", true, 3);
    let c2_dst_name = find_name_for_half("c9_c2_dst", false, 3);
    let c2_dst_child = find_name_for_half("c9_c2_mv", false, 4);
    let c2_src_dir = s1
        .mkdir(MkdirReq {
            parent: InodeId::ROOT,
            name: c2_src_name.clone(),
            mode: 0o755,
            uid: 0,
            gid: 0,
        })
        .await
        .unwrap()
        .attr
        .inode_id;
    let c2_dst_dir = s0
        .mkdir(MkdirReq {
            parent: InodeId::ROOT,
            name: c2_dst_name.clone(),
            mode: 0o755,
            uid: 0,
            gid: 0,
        })
        .await
        .unwrap()
        .attr
        .inode_id;
    let c2_meta = s1
        .get_dir_meta(GetDirMetaReq {
            dir_ino: c2_src_dir,
        })
        .await
        .unwrap();
    let c2_intent = 900_002_001u64;
    s0.cross_shard_rename_commit(CrossShardRenameCommitReq {
        action: CrossShardRenameAction::InstallDst {
            intent_id: c2_intent,
            dst_parent: c2_dst_dir,
            dst_name: c2_dst_child.clone(),
            entry: DirEntry {
                inode_id: c2_src_dir,
                file_type: FileType::Directory,
                name: bytes::Bytes::from(c2_dst_child.clone()),
            },
            overwritten_dir_freeze: None,
            dir_lock_expires_at_ms: None,
        },
    })
    .await
    .unwrap();
    s1.kv()
        .put(
            s1.cfs().state_cf,
            &encode_u64_key3(b"NR/", c2_intent),
            &[2u8],
        )
        .await
        .unwrap();
    s1.dir_rename_lock(DirRenameLockReq {
        dir_ino: c2_src_dir,
        intent_id: c2_intent,
        action: DirRenameLockAction::Acquire { lease_ms: 10_000 },
    })
    .await
    .unwrap();
    s0.kv()
        .put(
            s0.cfs().state_cf,
            &encode_u64_key(b"M/", c2_intent),
            &zulufs_common::encode_compact(&RenameIntentRecord {
                intent_id: c2_intent,
                src_parent: InodeId::ROOT,
                src_name: c2_src_name.clone(),
                src_partition_shard: HomeShardId(1),
                dst_parent: c2_dst_dir,
                dst_name: c2_dst_child.clone(),
                dst_partition_shard: HomeShardId(0),
                moved_inode: c2_src_dir,
                moved_file_type: FileType::Directory,
                expires_at_ms: 1,
                observed_parent: Some(InodeId::ROOT),
                observed_parent_gen: Some(c2_meta.parent_gen),
                locked_dirs: vec![c2_src_dir],
            })
            .unwrap(),
        )
        .await
        .unwrap();

    let swept2 = s0.sweep_expired_freezes_and_trash().await.unwrap();
    assert!(
        swept2 >= 1,
        "sweep Variant B must revert duplicate dst and clear intent"
    );
    assert!(
        s0.lookup_dentry(LookupReq {
            parent: c2_dst_dir,
            name: c2_dst_child,
        })
        .await
        .unwrap()
        .attr
        .is_none(),
        "Variant B must revert duplicate dst dentry"
    );
    assert!(
        s0.kv()
            .get(s0.cfs().state_cf, &encode_u64_key(b"M/", c2_intent))
            .await
            .unwrap()
            .is_none(),
        "Variant B must clear b\"M/\""
    );
    assert!(
        s1.lookup_dentry(LookupReq {
            parent: InodeId::ROOT,
            name: c2_src_name,
        })
        .await
        .unwrap()
        .attr
        .is_some(),
        "Variant B must keep source intact"
    );
    for (ns, ino) in [(s0, c2_dst_dir), (s1, c2_src_dir)] {
        assert!(
            ns.kv()
                .get(ns.cfs().state_cf, &encode_ino_key3(b"DL/", ino))
                .await
                .unwrap()
                .is_none(),
            "Variant B must release b\"DL/\" locks"
        );
    }
    assert_eq!(
        s1.get_dir_meta(GetDirMetaReq {
            dir_ino: c2_src_dir
        })
        .await
        .unwrap()
        .dir_meta
        .parent_ino,
        InodeId::ROOT,
        "Variant B must NOT update parent_ino"
    );

    // -------------------------------------------------------------------------
    // Case 3: `b"NR/" = [2u8]` on `s0`, `dst` reverted, then `src_parent` splits `s0 -> s1`
    // -------------------------------------------------------------------------
    let c3_src_parent = s0
        .mkdir(MkdirReq {
            parent: InodeId::ROOT,
            name: find_name_for_half("c9_c3_sp", false, 5),
            mode: 0o755,
            uid: 0,
            gid: 0,
        })
        .await
        .unwrap()
        .attr
        .inode_id;
    let _c3_keep = s0
        .mkdir(MkdirReq {
            parent: c3_src_parent,
            name: find_name_for_half("c9_c3_keep", false, 6),
            mode: 0o755,
            uid: 0,
            gid: 0,
        })
        .await
        .unwrap();
    let c3_child_name = find_name_for_half("c9_c3_hi", true, 6);
    let c3_child_dir = s0
        .mkdir(MkdirReq {
            parent: c3_src_parent,
            name: c3_child_name.clone(),
            mode: 0o755,
            uid: 0,
            gid: 0,
        })
        .await
        .unwrap()
        .attr
        .inode_id;
    let c3_dst_dir = s0
        .mkdir(MkdirReq {
            parent: InodeId::ROOT,
            name: find_name_for_half("c9_c3_dst", false, 7),
            mode: 0o755,
            uid: 0,
            gid: 0,
        })
        .await
        .unwrap()
        .attr
        .inode_id;
    let c3_meta = s0
        .get_dir_meta(GetDirMetaReq {
            dir_ino: c3_child_dir,
        })
        .await
        .unwrap();
    let c3_intent = 900_003_001u64;
    s0.kv()
        .put(
            s0.cfs().state_cf,
            &encode_u64_key3(b"NI/", c3_intent),
            &[1u8],
        )
        .await
        .unwrap();
    s0.kv()
        .put(
            s0.cfs().state_cf,
            &encode_u64_key3(b"NR/", c3_intent),
            &[2u8],
        )
        .await
        .unwrap();
    s0.kv()
        .put(
            s0.cfs().state_cf,
            &encode_u64_key(b"M/", c3_intent),
            &zulufs_common::encode_compact(&RenameIntentRecord {
                intent_id: c3_intent,
                src_parent: c3_src_parent,
                src_name: c3_child_name.clone(),
                src_partition_shard: HomeShardId(0),
                dst_parent: c3_dst_dir,
                dst_name: find_name_for_half("c9_c3_dname", false, 8),
                dst_partition_shard: HomeShardId(0),
                moved_inode: c3_child_dir,
                moved_file_type: FileType::Directory,
                expires_at_ms: 1,
                observed_parent: Some(c3_src_parent),
                observed_parent_gen: Some(c3_meta.parent_gen),
                locked_dirs: Vec::new(),
            })
            .unwrap(),
        )
        .await
        .unwrap();
    s0.split_dir_subrange(SplitDirSubrangeReq {
        dir_ino: c3_src_parent,
        dest_shard: HomeShardId(1),
    })
    .await
    .unwrap();
    assert!(
        s1.lookup_dentry(LookupReq {
            parent: c3_src_parent,
            name: c3_child_name.clone(),
        })
        .await
        .unwrap()
        .attr
        .is_some(),
        "split must migrate upper-half child_a to s1"
    );

    let _ = s0.sweep_expired_freezes_and_trash().await.unwrap();
    assert!(
        s0.kv()
            .get(s0.cfs().state_cf, &encode_u64_key(b"M/", c3_intent))
            .await
            .unwrap()
            .is_none(),
        "Case 3 must clear b\"M/\" after probing original shard s0"
    );
    assert_eq!(
        s1.lookup_dentry(LookupReq {
            parent: c3_src_parent,
            name: c3_child_name,
        })
        .await
        .unwrap()
        .attr
        .map(|a| a.inode_id),
        Some(c3_child_dir),
        "Case 3 must NOT delete split_src/child_a on s1 after s0 already aborted"
    );

    // -------------------------------------------------------------------------
    // Case 4a: Cycle-abort probes `orig_src_shard` after `RemoveSrc` [1u8] + `rmdir(src_parent)`
    // -------------------------------------------------------------------------
    let c4a_ephem_name = find_name_for_half("c9_c4a_ephem", true, 9);
    let c4a_ephem = s1
        .mkdir(MkdirReq {
            parent: InodeId::ROOT,
            name: c4a_ephem_name.clone(),
            mode: 0o755,
            uid: 0,
            gid: 0,
        })
        .await
        .unwrap()
        .attr
        .inode_id;
    let c4a_mv_name = "mv_d".to_owned();
    let c4a_mv = s1
        .mkdir(MkdirReq {
            parent: c4a_ephem,
            name: c4a_mv_name.clone(),
            mode: 0o755,
            uid: 0,
            gid: 0,
        })
        .await
        .unwrap()
        .attr
        .inode_id;
    let c4a_dst_b_name = find_name_for_half("c9_c4a_b", false, 9);
    let c4a_dst_b = s0
        .mkdir(MkdirReq {
            parent: InodeId::ROOT,
            name: c4a_dst_b_name.clone(),
            mode: 0o755,
            uid: 0,
            gid: 0,
        })
        .await
        .unwrap()
        .attr
        .inode_id;
    s1.pre_shard_dir(PreShardDirReq {
        dir_ino: c4a_mv,
        shard_ids: vec![HomeShardId(0)],
    })
    .await
    .unwrap();
    s0.pre_shard_dir(PreShardDirReq {
        dir_ino: c4a_dst_b,
        shard_ids: vec![HomeShardId(0)],
    })
    .await
    .unwrap();
    let c4a_b_in_mv = find_name_for_half("c9_c4a_b_in_mv", false, 10);
    s0.rename(RenameReq {
        src_parent: InodeId::ROOT,
        src_name: c4a_dst_b_name.clone(),
        dst_parent: c4a_mv,
        dst_name: c4a_b_in_mv.clone(),
    })
    .await
    .unwrap();
    let _ = s0.run_outbox_delivery_pass().await.unwrap();
    let _ = s1.run_outbox_delivery_pass().await.unwrap();
    assert_eq!(
        s0.get_dir_meta(GetDirMetaReq { dir_ino: c4a_dst_b })
            .await
            .unwrap()
            .dir_meta
            .parent_ino,
        c4a_mv,
        "Case 4a cycle setup requires dst_b.parent_ino == mv_d"
    );

    let c4a_intent = 900_004_001u64;
    let c4a_mv_in_b = find_name_for_half("c9_c4a_mv_in_b", false, 11);
    s0.cross_shard_rename_commit(CrossShardRenameCommitReq {
        action: CrossShardRenameAction::InstallDst {
            intent_id: c4a_intent,
            dst_parent: c4a_dst_b,
            dst_name: c4a_mv_in_b.clone(),
            entry: DirEntry {
                inode_id: c4a_mv,
                file_type: FileType::Directory,
                name: bytes::Bytes::from(c4a_mv_in_b.clone()),
            },
            overwritten_dir_freeze: None,
            dir_lock_expires_at_ms: None,
        },
    })
    .await
    .unwrap();
    let c4a_mv_meta = s1
        .get_dir_meta(GetDirMetaReq { dir_ino: c4a_mv })
        .await
        .unwrap();
    s1.cross_shard_rename_commit(CrossShardRenameCommitReq {
        action: CrossShardRenameAction::RemoveSrc {
            intent_id: c4a_intent,
            src_parent: c4a_ephem,
            src_name: c4a_mv_name.clone(),
            expected_inode: c4a_mv,
            dir_lock_expires_at_ms: None,
        },
    })
    .await
    .unwrap();
    s1.rmdir(RmdirReq {
        parent: InodeId::ROOT,
        name: c4a_ephem_name,
    })
    .await
    .unwrap();
    s0.kv()
        .put(
            s0.cfs().state_cf,
            &encode_u64_key(b"M/", c4a_intent),
            &zulufs_common::encode_compact(&RenameIntentRecord {
                intent_id: c4a_intent,
                src_parent: c4a_ephem,
                src_name: c4a_mv_name,
                src_partition_shard: HomeShardId(1),
                dst_parent: c4a_dst_b,
                dst_name: c4a_mv_in_b.clone(),
                dst_partition_shard: HomeShardId(0),
                moved_inode: c4a_mv,
                moved_file_type: FileType::Directory,
                expires_at_ms: 1,
                observed_parent: Some(c4a_ephem),
                observed_parent_gen: Some(c4a_mv_meta.parent_gen),
                locked_dirs: Vec::new(),
            })
            .unwrap(),
        )
        .await
        .unwrap();

    // Sweep 1 while cyclic & `ephem_src` is gone: must NOT revert `dst_b/mv_d` AND must keep `b"M/"` durable!
    let _ = s0.sweep_expired_freezes_and_trash().await.unwrap();
    assert!(
        s0.kv()
            .get(s0.cfs().state_cf, &encode_u64_key(b"M/", c4a_intent))
            .await
            .unwrap()
            .is_some(),
        "Case 4a must retain durable b\"M/\" while cyclic and uncompensatable"
    );
    assert_eq!(
        s0.lookup_dentry(LookupReq {
            parent: c4a_dst_b,
            name: c4a_mv_in_b.clone(),
        })
        .await
        .unwrap()
        .attr
        .map(|a| a.inode_id),
        Some(c4a_mv),
        "Case 4a must NOT revert sole remaining dst_b/mv_d after RemoveSrc [1u8] + rmdir"
    );

    // Break the cycle (`mv_d/b -> ROOT/b`), then sweep + deliver outbox: `b"M/"` clears & `mv_d.parent_ino == dst_b`.
    s0.rename(RenameReq {
        src_parent: c4a_mv,
        src_name: c4a_b_in_mv,
        dst_parent: InodeId::ROOT,
        dst_name: c4a_dst_b_name,
    })
    .await
    .unwrap();
    let _ = s0.run_outbox_delivery_pass().await.unwrap();
    let _ = s0.sweep_expired_freezes_and_trash().await.unwrap();
    let _ = s0.run_outbox_delivery_pass().await.unwrap();
    assert!(
        s0.kv()
            .get(s0.cfs().state_cf, &encode_u64_key(b"M/", c4a_intent))
            .await
            .unwrap()
            .is_none(),
        "Case 4a must clear b\"M/\" once cycle breaks"
    );
    assert_eq!(
        s0.lookup_dentry(LookupReq {
            parent: c4a_dst_b,
            name: c4a_mv_in_b,
        })
        .await
        .unwrap()
        .attr
        .map(|a| a.inode_id),
        Some(c4a_mv)
    );
    assert_eq!(
        s1.get_dir_meta(GetDirMetaReq { dir_ino: c4a_mv })
            .await
            .unwrap()
            .dir_meta
            .parent_ino,
        c4a_dst_b,
        "Case 4a must roll forward UpdateDirParent once cycle breaks"
    );

    // -------------------------------------------------------------------------
    // Case 4b: Cycle-abort probes `orig_src_shard` after `RemoveSrc` [1u8] + `split(src_parent)`
    //          and atomically compensates `mv_d2` back to `split_src2` on `s1`
    // -------------------------------------------------------------------------
    let c4b_sp = s0
        .mkdir(MkdirReq {
            parent: InodeId::ROOT,
            name: find_name_for_half("c9_c4b_sp", false, 12),
            mode: 0o755,
            uid: 0,
            gid: 0,
        })
        .await
        .unwrap()
        .attr
        .inode_id;
    let _c4b_keep = s0
        .mkdir(MkdirReq {
            parent: c4b_sp,
            name: find_name_for_half("c9_c4b_keep", false, 12),
            mode: 0o755,
            uid: 0,
            gid: 0,
        })
        .await
        .unwrap();
    let c4b_mv_name = find_name_for_half("c9_c4b_mv", true, 12);
    let c4b_mv = s0
        .mkdir(MkdirReq {
            parent: c4b_sp,
            name: c4b_mv_name.clone(),
            mode: 0o755,
            uid: 0,
            gid: 0,
        })
        .await
        .unwrap()
        .attr
        .inode_id;
    let c4b_dst_b_name = find_name_for_half("c9_c4b_b", false, 13);
    let c4b_dst_b = s0
        .mkdir(MkdirReq {
            parent: InodeId::ROOT,
            name: c4b_dst_b_name.clone(),
            mode: 0o755,
            uid: 0,
            gid: 0,
        })
        .await
        .unwrap()
        .attr
        .inode_id;
    s0.pre_shard_dir(PreShardDirReq {
        dir_ino: c4b_mv,
        shard_ids: vec![HomeShardId(0)],
    })
    .await
    .unwrap();
    s0.pre_shard_dir(PreShardDirReq {
        dir_ino: c4b_dst_b,
        shard_ids: vec![HomeShardId(0)],
    })
    .await
    .unwrap();
    let c4b_b_in_mv = find_name_for_half("c9_c4b_b_in_mv", false, 14);
    s0.rename(RenameReq {
        src_parent: InodeId::ROOT,
        src_name: c4b_dst_b_name,
        dst_parent: c4b_mv,
        dst_name: c4b_b_in_mv.clone(),
    })
    .await
    .unwrap();
    let _ = s0.run_outbox_delivery_pass().await.unwrap();
    assert_eq!(
        s0.get_dir_meta(GetDirMetaReq { dir_ino: c4b_dst_b })
            .await
            .unwrap()
            .dir_meta
            .parent_ino,
        c4b_mv,
        "Case 4b cycle setup requires dst_b2.parent_ino == mv_d2"
    );

    let c4b_intent = 900_004_002u64;
    let c4b_mv_in_b = find_name_for_half("c9_c4b_mv_in_b", false, 15);
    s0.cross_shard_rename_commit(CrossShardRenameCommitReq {
        action: CrossShardRenameAction::InstallDst {
            intent_id: c4b_intent,
            dst_parent: c4b_dst_b,
            dst_name: c4b_mv_in_b.clone(),
            entry: DirEntry {
                inode_id: c4b_mv,
                file_type: FileType::Directory,
                name: bytes::Bytes::from(c4b_mv_in_b.clone()),
            },
            overwritten_dir_freeze: None,
            dir_lock_expires_at_ms: None,
        },
    })
    .await
    .unwrap();
    let c4b_mv_meta = s0
        .get_dir_meta(GetDirMetaReq { dir_ino: c4b_mv })
        .await
        .unwrap();
    s0.cross_shard_rename_commit(CrossShardRenameCommitReq {
        action: CrossShardRenameAction::RemoveSrc {
            intent_id: c4b_intent,
            src_parent: c4b_sp,
            src_name: c4b_mv_name.clone(),
            expected_inode: c4b_mv,
            dir_lock_expires_at_ms: None,
        },
    })
    .await
    .unwrap();
    s0.split_dir_subrange(SplitDirSubrangeReq {
        dir_ino: c4b_sp,
        dest_shard: HomeShardId(1),
    })
    .await
    .unwrap();
    s0.kv()
        .put(
            s0.cfs().state_cf,
            &encode_u64_key(b"M/", c4b_intent),
            &zulufs_common::encode_compact(&RenameIntentRecord {
                intent_id: c4b_intent,
                src_parent: c4b_sp,
                src_name: c4b_mv_name.clone(),
                src_partition_shard: HomeShardId(0),
                dst_parent: c4b_dst_b,
                dst_name: c4b_mv_in_b.clone(),
                dst_partition_shard: HomeShardId(0),
                moved_inode: c4b_mv,
                moved_file_type: FileType::Directory,
                expires_at_ms: 1,
                observed_parent: Some(c4b_sp),
                observed_parent_gen: Some(c4b_mv_meta.parent_gen),
                locked_dirs: Vec::new(),
            })
            .unwrap(),
        )
        .await
        .unwrap();

    let _ = s0.sweep_expired_freezes_and_trash().await.unwrap();
    assert!(
        s0.kv()
            .get(s0.cfs().state_cf, &encode_u64_key(b"M/", c4b_intent))
            .await
            .unwrap()
            .is_none(),
        "Case 4b must clear b\"M/\" after atomic compensation"
    );
    assert_eq!(
        s1.lookup_dentry(LookupReq {
            parent: c4b_sp,
            name: c4b_mv_name,
        })
        .await
        .unwrap()
        .attr
        .map(|a| a.inode_id),
        Some(c4b_mv),
        "Case 4b must re-attach split_src2/mv_d2 on s1"
    );
    assert!(
        s0.lookup_dentry(LookupReq {
            parent: c4b_dst_b,
            name: c4b_mv_in_b,
        })
        .await
        .unwrap()
        .attr
        .is_none(),
        "Case 4b must revert cyclic dst_b2/mv_d2 after re-attaching source"
    );
    assert_eq!(
        s0.lookup_dentry(LookupReq {
            parent: c4b_mv,
            name: c4b_b_in_mv,
        })
        .await
        .unwrap()
        .attr
        .map(|a| a.inode_id),
        Some(c4b_dst_b),
        "Case 4b must keep dst_b2 reachable under mv_d2"
    );
    assert_eq!(
        s0.get_dir_meta(GetDirMetaReq { dir_ino: c4b_mv })
            .await
            .unwrap()
            .dir_meta
            .parent_ino,
        c4b_sp,
        "Case 4b must keep mv_d2.parent_ino == split_src2"
    );

    srv_s1.shutdown().await;
    srv_s0.shutdown().await;
}

/// Regression test for Codex Code Review P2 (`PRRT_kwDOWc4Yj87KaBO3`):
/// When more than `quota_trash_scan_item_budget` oldest Trash Entries belong to inodes with live
/// hardlinks (`nlink >= 2`, non-evictable), quota-pressure eviction MUST persist resumable scan
/// progress across bounded passes and evict younger single-link entries without spurious `EDQUOT`.
/// When all Trash Entries are non-evictable, it terminates with `QuotaExceeded` and clears the
/// checkpoint so subsequent writes immediately evict an entry once its live hardlink is unlinked.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cycle10_resumable_quota_trash_scan_past_non_evictable_hardlink_prefix() {
    use zulufs_common::{LinkReq, TruncateReq};

    let srv = start_manual_sweep_meta(&[0, 1], 0, 0).await;
    let s0 = srv.namespace_shard(HomeShardId(0)).unwrap();
    let s1 = srv.namespace_shard(HomeShardId(1)).unwrap();

    // Part A: home `reclaim_home_quota_headroom` resumes past 10 non-evictable hardlinks (budget 4)
    // and evicts entry #11.
    s0.set_quota_trash_scan_item_budget(4);
    let qroot = s0
        .mkdir(MkdirReq {
            parent: InodeId::ROOT,
            name: "c10_hl_qroot".into(),
            mode: 0o755,
            uid: 0,
            gid: 0,
        })
        .await
        .unwrap()
        .attr
        .inode_id;
    s0.pre_shard_dir(PreShardDirReq {
        dir_ino: qroot,
        shard_ids: vec![HomeShardId(0), HomeShardId(1)],
    })
    .await
    .unwrap();
    // 10 files (100_000 B) + 1 evictable file (20_000 B) = 120_000 B total.
    s0.set_dir_quota(SetDirQuotaReq {
        dir_ino: qroot,
        max_bytes: 120_000,
        max_inodes: 1_000,
    })
    .await
    .unwrap();
    let _ = s0.run_outbox_delivery_pass().await.unwrap();

    let mut live_names = Vec::new();
    for i in 0..10u32 {
        let nm = find_name_for_half("c10hl", false, i);
        let live_nm = find_name_for_half("c10lv", false, i);
        let a = s0
            .create(CreateReq {
                parent: qroot,
                name: nm.clone(),
                mode: 0o644,
                uid: 0,
                gid: 0,
                session_id: 901,
                handle_id: (i + 1) as u64,
                callback_endpoint: None,
                expected_size: None,
                alloc_view_id: 1,
            })
            .await
            .unwrap()
            .attr;
        s0.close_file(CloseFileReq {
            inode_id: a.inode_id,
            session_id: 901,
            handle_id: (i + 1) as u64,
            write: true,
            final_size: None,
            observed_truncate_seq: a.truncate_seq,
        })
        .await
        .unwrap();
        s0.truncate(TruncateReq {
            inode_id: a.inode_id,
            new_size: 10_000,
        })
        .await
        .unwrap();
        s0.link(LinkReq {
            inode_id: a.inode_id,
            new_parent: qroot,
            new_name: live_nm.clone(),
        })
        .await
        .unwrap();
        s0.unlink(UnlinkReq {
            parent: qroot,
            name: nm,
        })
        .await
        .unwrap();
        live_names.push(live_nm);
        tokio::time::sleep(Duration::from_millis(2)).await;
    }

    // Create 1 younger evictable entry (entry #11, nlink == 1, 20_000 B).
    let ev_name = find_name_for_half("c10evict", false, 99);
    let ev_attr = s0
        .create(CreateReq {
            parent: qroot,
            name: ev_name.clone(),
            mode: 0o644,
            uid: 0,
            gid: 0,
            session_id: 901,
            handle_id: 50,
            callback_endpoint: None,
            expected_size: None,
            alloc_view_id: 1,
        })
        .await
        .unwrap()
        .attr;
    s0.close_file(CloseFileReq {
        inode_id: ev_attr.inode_id,
        session_id: 901,
        handle_id: 50,
        write: true,
        final_size: None,
        observed_truncate_seq: ev_attr.truncate_seq,
    })
    .await
    .unwrap();
    s0.truncate(TruncateReq {
        inode_id: ev_attr.inode_id,
        new_size: 20_000,
    })
    .await
    .unwrap();
    s0.unlink(UnlinkReq {
        parent: qroot,
        name: ev_name,
    })
    .await
    .unwrap();

    // Local write needing 15_000 B MUST resume past the 10 hardlinks (budget 4 -> 3 passes) and evict entry #11!
    let w_attr = s0
        .create(CreateReq {
            parent: qroot,
            name: find_name_for_half("c10w", false, 1),
            mode: 0o644,
            uid: 0,
            gid: 0,
            session_id: 901,
            handle_id: 60,
            callback_endpoint: None,
            expected_size: None,
            alloc_view_id: 1,
        })
        .await
        .unwrap()
        .attr;
    s0.close_file(CloseFileReq {
        inode_id: w_attr.inode_id,
        session_id: 901,
        handle_id: 60,
        write: true,
        final_size: None,
        observed_truncate_seq: w_attr.truncate_seq,
    })
    .await
    .unwrap();
    s0.truncate(TruncateReq {
        inode_id: w_attr.inode_id,
        new_size: 15_000,
    })
    .await
    .expect("home reclaim must resume past non-evictable hardlink prefix and evict entry #11");
    assert!(
        !s0.list_trash()
            .await
            .unwrap()
            .items
            .iter()
            .any(|t| t.inode_id == ev_attr.inode_id),
        "evictable entry #11 must have been purged"
    );

    // Part B: Remote `allocate_quota_grant` also resumes past the 10 non-evictable hardlinks!
    let ev2_name = find_name_for_half("c10evict2", false, 100);
    let ev2_attr = s0
        .create(CreateReq {
            parent: qroot,
            name: ev2_name.clone(),
            mode: 0o644,
            uid: 0,
            gid: 0,
            session_id: 901,
            handle_id: 61,
            callback_endpoint: None,
            expected_size: None,
            alloc_view_id: 1,
        })
        .await
        .unwrap()
        .attr;
    s0.close_file(CloseFileReq {
        inode_id: ev2_attr.inode_id,
        session_id: 901,
        handle_id: 61,
        write: true,
        final_size: None,
        observed_truncate_seq: ev2_attr.truncate_seq,
    })
    .await
    .unwrap();
    s0.truncate(TruncateReq {
        inode_id: ev2_attr.inode_id,
        new_size: 5_000,
    })
    .await
    .unwrap();
    s0.unlink(UnlinkReq {
        parent: qroot,
        name: ev2_name,
    })
    .await
    .unwrap();
    // Remote create/write on s1 requiring 5_000 B (used = 120_000 == max_bytes).
    let rw_attr = s1
        .create(CreateReq {
            parent: qroot,
            name: find_name_for_half("c10rw", true, 1),
            mode: 0o644,
            uid: 0,
            gid: 0,
            session_id: 902,
            handle_id: 1,
            callback_endpoint: None,
            expected_size: None,
            alloc_view_id: 1,
        })
        .await
        .unwrap()
        .attr;
    s1.close_file(CloseFileReq {
        inode_id: rw_attr.inode_id,
        session_id: 902,
        handle_id: 1,
        write: true,
        final_size: None,
        observed_truncate_seq: rw_attr.truncate_seq,
    })
    .await
    .unwrap();
    s1.truncate(TruncateReq {
        inode_id: rw_attr.inode_id,
        new_size: 5_000,
    })
    .await
    .expect("remote grant reclaim must resume past non-evictable hardlink prefix");
    assert!(
        !s0.list_trash()
            .await
            .unwrap()
            .items
            .iter()
            .any(|t| t.inode_id == ev2_attr.inode_id),
        "evictable entry for remote grant must have been purged"
    );

    // Part C: All 10 remaining Trash Entries are non-evictable -> returns QuotaExceeded AND clears
    // checkpoint so once live_names[0] is unlinked, the very next write immediately evicts entry #0!
    let err = s0
        .truncate(TruncateReq {
            inode_id: w_attr.inode_id,
            new_size: 25_000,
        })
        .await
        .expect_err("all-non-evictable trash must return QuotaExceeded");
    assert!(matches!(err, ZulufsError::QuotaExceeded(_)), "got {err:?}");
    s0.unlink(UnlinkReq {
        parent: qroot,
        name: live_names[0].clone(),
    })
    .await
    .unwrap();
    s0.truncate(TruncateReq {
        inode_id: w_attr.inode_id,
        new_size: 25_000,
    })
    .await
    .expect("clearing checkpoint on exhaustion must let next write immediately evict entry #0");

    s0.set_quota_trash_scan_item_budget(8_192);
    srv.shutdown().await;
}

/// Regression test for Cycle 9 `pro` reviewer Findings 1, 3, 4, 5 and Codex Security P2:
/// 1. Multi-hop split (`s0 -> s1 -> s2`) with `b"NR/" = [2u8]` on intermediate shard `s1`:
///    sweep uses read-only `NsProbeRenameSrcState` across `[s0, s1]`, fences `RemoveSrc`,
///    clears `b"M/"`, and leaves `src_parent/s` intact on `s2`.
/// 2. `probe_rename_src_state` on an `Absent` shard never writes `b"NR/" = [2u8]` (split-back safe).
/// 3. Same-parent directory `sweep` always fences `b"NI/" = [2u8]` even for distinct slots, so
///    delayed `InstallDst` cannot create duplicate directory dentries after a later rename.
/// 4. Post-`RemoveSrc` late cycle with occupied `src_name` preserves durable `b"M/"` until the
///    cycle breaks and rolls forward `UpdateDirParent`; local `InsertLink` for a directory
///    increments `dst_parent.nlink`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cycle10_read_only_src_probe_multihop_split_splitback_same_parent_fence_and_post_removesrc_cycle()
 {
    use zulufs_common::{
        CrossShardRenameAction, CrossShardRenameCommitReq, DirEntry, FileType,
        ProbeRenameSrcStateReq, RenameSrcDedupState, SplitDirSubrangeReq,
    };
    use zulufs_meta::namespace::types::{RenameIntentRecord, encode_u64_key, encode_u64_key3};

    let srv = start_manual_sweep_meta(&[0, 1, 2], 0, 0).await;
    let s0 = srv.namespace_shard(HomeShardId(0)).unwrap();
    let s1 = srv.namespace_shard(HomeShardId(1)).unwrap();
    let s2 = srv.namespace_shard(HomeShardId(2)).unwrap();

    // -------------------------------------------------------------------------
    // Subtest A: 3-shard multi-hop split `s0 -> s1 -> s2` & read-only probe
    // -------------------------------------------------------------------------
    let find_name_ge = |prefix: &str, min_h: u16| -> String {
        for i in 0..200_000u32 {
            let nm = format!("{prefix}_{i}");
            if zulufs_common::dir_name_hash16(nm.as_bytes()) >= min_h {
                return nm;
            }
        }
        panic!("could not find name with hash16 >= {min_h}");
    };
    let mh_sp = s0
        .mkdir(MkdirReq {
            parent: InodeId::ROOT,
            name: "c10_mh_sp".into(),
            mode: 0o755,
            uid: 0,
            gid: 0,
        })
        .await
        .unwrap()
        .attr
        .inode_id;
    let mh_name = find_name_ge("c10_mh_hi", 49_152);
    let mh_child = s0
        .mkdir(MkdirReq {
            parent: mh_sp,
            name: mh_name.clone(),
            mode: 0o755,
            uid: 0,
            gid: 0,
        })
        .await
        .unwrap()
        .attr
        .inode_id;
    let mh_dst = s0
        .mkdir(MkdirReq {
            parent: InodeId::ROOT,
            name: "c10_mh_dst".into(),
            mode: 0o755,
            uid: 0,
            gid: 0,
        })
        .await
        .unwrap()
        .attr
        .inode_id;
    // Split 1: s0 -> s1 ([32768..=65535] moves to s1).
    s0.split_dir_subrange(SplitDirSubrangeReq {
        dir_ino: mh_sp,
        dest_shard: HomeShardId(1),
    })
    .await
    .unwrap();
    let mh_intent = 1_000_001_001u64;
    // Record abort tombstone `[2u8]` ONLY on intermediate shard `s1` (not `s0`, not `s2`).
    s1.kv()
        .put(
            s1.cfs().state_cf,
            &encode_u64_key3(b"NR/", mh_intent),
            &[2u8],
        )
        .await
        .unwrap();
    // Split 2: s1 -> s2 ([49152..=65535] moves to s2, carrying `mh_name` to `s2`).
    s1.split_dir_subrange(SplitDirSubrangeReq {
        dir_ino: mh_sp,
        dest_shard: HomeShardId(2),
    })
    .await
    .unwrap();
    assert_eq!(
        s2.lookup_dentry(LookupReq {
            parent: mh_sp,
            name: mh_name.clone(),
        })
        .await
        .unwrap()
        .attr
        .map(|a| a.inode_id),
        Some(mh_child),
        "multi-hop split must move mh_child to s2"
    );
    // Read-only probe on `s0` (Absent) must return Absent and NEVER write `b"NR/"`.
    assert_eq!(
        s0.probe_rename_src_state(ProbeRenameSrcStateReq {
            intent_id: mh_intent
        })
        .await
        .unwrap()
        .state,
        RenameSrcDedupState::Absent
    );
    assert!(
        s0.kv()
            .get(s0.cfs().state_cf, &encode_u64_key3(b"NR/", mh_intent))
            .await
            .unwrap()
            .is_none(),
        "read-only probe_rename_src_state must NEVER write b\"NR/\" on an Absent shard"
    );
    let mh_meta = s0
        .get_dir_meta(GetDirMetaReq { dir_ino: mh_child })
        .await
        .unwrap();
    s0.kv()
        .put(
            s0.cfs().state_cf,
            &encode_u64_key3(b"NI/", mh_intent),
            &[1u8],
        )
        .await
        .unwrap();
    s0.kv()
        .put(
            s0.cfs().state_cf,
            &encode_u64_key(b"M/", mh_intent),
            &zulufs_common::encode_compact(&RenameIntentRecord {
                intent_id: mh_intent,
                src_parent: mh_sp,
                src_name: mh_name.clone(),
                src_partition_shard: HomeShardId(0),
                dst_parent: mh_dst,
                dst_name: "mh_dst_name".into(),
                dst_partition_shard: HomeShardId(0),
                moved_inode: mh_child,
                moved_file_type: FileType::Directory,
                expires_at_ms: 1,
                observed_parent: Some(mh_sp),
                observed_parent_gen: Some(mh_meta.parent_gen),
                locked_dirs: Vec::new(),
            })
            .unwrap(),
        )
        .await
        .unwrap();

    let _ = s0.sweep_expired_freezes_and_trash().await.unwrap();
    assert!(
        s0.kv()
            .get(s0.cfs().state_cf, &encode_u64_key(b"M/", mh_intent))
            .await
            .unwrap()
            .is_none(),
        "Subtest A must detect s1's [2u8] across multi-hop split and clear b\"M/\""
    );
    assert_eq!(
        s2.lookup_dentry(LookupReq {
            parent: mh_sp,
            name: mh_name,
        })
        .await
        .unwrap()
        .attr
        .map(|a| a.inode_id),
        Some(mh_child),
        "Subtest A must NOT delete mh_child on s2 after s1 aborted"
    );

    // -------------------------------------------------------------------------
    // Subtest B: Same-parent directory `sweep` always fences `b"NI/" = [2u8]`
    // -------------------------------------------------------------------------
    let sp_p = s0
        .mkdir(MkdirReq {
            parent: InodeId::ROOT,
            name: "c10_sp_parent".into(),
            mode: 0o755,
            uid: 0,
            gid: 0,
        })
        .await
        .unwrap()
        .attr
        .inode_id;
    let sp_other = s0
        .mkdir(MkdirReq {
            parent: InodeId::ROOT,
            name: "c10_sp_other".into(),
            mode: 0o755,
            uid: 0,
            gid: 0,
        })
        .await
        .unwrap()
        .attr
        .inode_id;
    let sp_d = s0
        .mkdir(MkdirReq {
            parent: sp_p,
            name: "a".into(),
            mode: 0o755,
            uid: 0,
            gid: 0,
        })
        .await
        .unwrap()
        .attr
        .inode_id;
    s0.rename(RenameReq {
        src_parent: sp_p,
        src_name: "a".into(),
        dst_parent: sp_p,
        dst_name: "b".into(),
    })
    .await
    .unwrap();
    let r1_intent = 1_000_002_001u64;
    let sp_meta = s0
        .get_dir_meta(GetDirMetaReq { dir_ino: sp_d })
        .await
        .unwrap();
    s0.kv()
        .put(
            s0.cfs().state_cf,
            &encode_u64_key(b"M/", r1_intent),
            &zulufs_common::encode_compact(&RenameIntentRecord {
                intent_id: r1_intent,
                src_parent: sp_p,
                src_name: "a".into(),
                src_partition_shard: HomeShardId(0),
                dst_parent: sp_p,
                dst_name: "b".into(),
                dst_partition_shard: HomeShardId(0),
                moved_inode: sp_d,
                moved_file_type: FileType::Directory,
                expires_at_ms: 1,
                observed_parent: Some(sp_p),
                observed_parent_gen: Some(sp_meta.parent_gen),
                locked_dirs: Vec::new(),
            })
            .unwrap(),
        )
        .await
        .unwrap();
    let _ = s0.sweep_expired_freezes_and_trash().await.unwrap();
    assert_eq!(
        s0.kv()
            .get(s0.cfs().state_cf, &encode_u64_key3(b"NI/", r1_intent))
            .await
            .unwrap()
            .as_deref(),
        Some([2u8].as_slice()),
        "Subtest B must fence b\"NI/\" = [2u8] even when same-parent dst slot already matches"
    );
    s0.rename(RenameReq {
        src_parent: sp_p,
        src_name: "b".into(),
        dst_parent: sp_other,
        dst_name: "x".into(),
    })
    .await
    .unwrap();
    let late_err = s0
        .cross_shard_rename_commit(CrossShardRenameCommitReq {
            action: CrossShardRenameAction::InstallDst {
                intent_id: r1_intent,
                dst_parent: sp_p,
                dst_name: "b".into(),
                entry: DirEntry {
                    inode_id: sp_d,
                    file_type: FileType::Directory,
                    name: bytes::Bytes::from_static(b"b"),
                },
                overwritten_dir_freeze: None,
                dir_lock_expires_at_ms: None,
            },
        })
        .await
        .expect_err("delayed InstallDst after sweep fence must fail with StaleHandle");
    assert!(
        matches!(late_err, ZulufsError::StaleHandle(_)),
        "got {late_err:?}"
    );

    // -------------------------------------------------------------------------
    // Subtest C: Occupied `src_name` after `RemoveSrc` [1u8] + cycle preserves durable `b"M/"`,
    //            and local `InsertLink` for a directory increments parent `nlink`.
    // -------------------------------------------------------------------------
    let c_src = s0
        .mkdir(MkdirReq {
            parent: InodeId::ROOT,
            name: "c10_c_src".into(),
            mode: 0o755,
            uid: 0,
            gid: 0,
        })
        .await
        .unwrap()
        .attr
        .inode_id;
    let c_mv = s0
        .mkdir(MkdirReq {
            parent: c_src,
            name: "mv".into(),
            mode: 0o755,
            uid: 0,
            gid: 0,
        })
        .await
        .unwrap()
        .attr
        .inode_id;
    let c_dst = s0
        .mkdir(MkdirReq {
            parent: InodeId::ROOT,
            name: "c10_c_dst".into(),
            mode: 0o755,
            uid: 0,
            gid: 0,
        })
        .await
        .unwrap()
        .attr
        .inode_id;
    s0.rename(RenameReq {
        src_parent: InodeId::ROOT,
        src_name: "c10_c_dst".into(),
        dst_parent: c_mv,
        dst_name: "b_in_mv".into(),
    })
    .await
    .unwrap();
    let c_intent = 1_000_003_001u64;
    s0.cross_shard_rename_commit(CrossShardRenameCommitReq {
        action: CrossShardRenameAction::InstallDst {
            intent_id: c_intent,
            dst_parent: c_dst,
            dst_name: "mv_in_dst".into(),
            entry: DirEntry {
                inode_id: c_mv,
                file_type: FileType::Directory,
                name: bytes::Bytes::from_static(b"mv_in_dst"),
            },
            overwritten_dir_freeze: None,
            dir_lock_expires_at_ms: None,
        },
    })
    .await
    .unwrap();
    let c_mv_meta = s0
        .get_dir_meta(GetDirMetaReq { dir_ino: c_mv })
        .await
        .unwrap();
    s0.cross_shard_rename_commit(CrossShardRenameCommitReq {
        action: CrossShardRenameAction::RemoveSrc {
            intent_id: c_intent,
            src_parent: c_src,
            src_name: "mv".into(),
            expected_inode: c_mv,
            dir_lock_expires_at_ms: None,
        },
    })
    .await
    .unwrap();
    // Occupy `c_src/mv` with an unrelated directory so re-attach compensation fails.
    let _blocker = s0
        .mkdir(MkdirReq {
            parent: c_src,
            name: "mv".into(),
            mode: 0o755,
            uid: 0,
            gid: 0,
        })
        .await
        .unwrap();
    s0.kv()
        .put(
            s0.cfs().state_cf,
            &encode_u64_key(b"M/", c_intent),
            &zulufs_common::encode_compact(&RenameIntentRecord {
                intent_id: c_intent,
                src_parent: c_src,
                src_name: "mv".into(),
                src_partition_shard: HomeShardId(0),
                dst_parent: c_dst,
                dst_name: "mv_in_dst".into(),
                dst_partition_shard: HomeShardId(0),
                moved_inode: c_mv,
                moved_file_type: FileType::Directory,
                expires_at_ms: 1,
                observed_parent: Some(c_src),
                observed_parent_gen: Some(c_mv_meta.parent_gen),
                locked_dirs: Vec::new(),
            })
            .unwrap(),
        )
        .await
        .unwrap();
    let _ = s0.sweep_expired_freezes_and_trash().await.unwrap();
    assert!(
        s0.kv()
            .get(s0.cfs().state_cf, &encode_u64_key(b"M/", c_intent))
            .await
            .unwrap()
            .is_some(),
        "Subtest C must preserve durable b\"M/\" when src slot is occupied and cycle prevents forward update"
    );
    assert_eq!(
        s0.lookup_dentry(LookupReq {
            parent: c_dst,
            name: "mv_in_dst".into(),
        })
        .await
        .unwrap()
        .attr
        .map(|a| a.inode_id),
        Some(c_mv)
    );
    // Break cycle, sweep + flush outbox -> `b"M/"` clears and `c_mv.parent_ino == c_dst`.
    s0.rename(RenameReq {
        src_parent: c_mv,
        src_name: "b_in_mv".into(),
        dst_parent: InodeId::ROOT,
        dst_name: "c10_c_dst_out".into(),
    })
    .await
    .unwrap();
    let _ = s0.sweep_expired_freezes_and_trash().await.unwrap();
    let _ = s0.run_outbox_delivery_pass().await.unwrap();
    assert!(
        s0.kv()
            .get(s0.cfs().state_cf, &encode_u64_key(b"M/", c_intent))
            .await
            .unwrap()
            .is_none(),
        "Subtest C must clear b\"M/\" once cycle breaks"
    );
    assert_eq!(
        s0.get_dir_meta(GetDirMetaReq { dir_ino: c_mv })
            .await
            .unwrap()
            .dir_meta
            .parent_ino,
        c_dst
    );

    // Local `InsertLink` for a directory increments `dst_parent.nlink`.
    let nlink_before = s0
        .getattr(GetattrReq { inode_id: c_src })
        .await
        .unwrap()
        .attr
        .nlink;
    s0.cross_shard_rename_commit(CrossShardRenameCommitReq {
        action: CrossShardRenameAction::InsertLink {
            intent_id: 1_000_003_999,
            dst_parent: c_src,
            dst_name: "relinked_dir".into(),
            entry: DirEntry {
                inode_id: c_mv,
                file_type: FileType::Directory,
                name: bytes::Bytes::from_static(b"relinked_dir"),
            },
        },
    })
    .await
    .unwrap();
    let nlink_after = s0
        .getattr(GetattrReq { inode_id: c_src })
        .await
        .unwrap()
        .attr
        .nlink;
    assert_eq!(
        nlink_after,
        nlink_before + 1,
        "local InsertLink for a directory must increment parent nlink"
    );

    srv.shutdown().await;
}

/// Cycle 11 regression (`PRRT_kwDOWc4Yj87Ka-f_`):
/// Rejects `size > i64::MAX` on truncate/open/close/barrier/seal and ensures a corrupted oversized
/// legacy inode cannot wrap negative on cross-quota-domain `rename` to bypass destination quota.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cycle11_oversized_file_rejected_and_cross_quota_rename_cannot_wrap_negative() {
    use zulufs_common::{OpenFileReq, SealAndAtomicRenameReq, TruncateReq};
    use zulufs_meta::namespace::types::encode_ino_key;

    let srv = start_manual_sweep_meta(&[0, 1], 0, 0).await;
    let s0 = srv.namespace_shard(HomeShardId(0)).unwrap();
    let s1 = srv.namespace_shard(HomeShardId(1)).unwrap();

    let q_src = s0
        .mkdir(MkdirReq {
            parent: InodeId::ROOT,
            name: "c11_q_src".into(),
            mode: 0o755,
            uid: 0,
            gid: 0,
        })
        .await
        .unwrap()
        .attr
        .inode_id;
    let q_dst = s0
        .mkdir(MkdirReq {
            parent: InodeId::ROOT,
            name: "c11_q_dst".into(),
            mode: 0o755,
            uid: 0,
            gid: 0,
        })
        .await
        .unwrap()
        .attr
        .inode_id;
    s0.set_dir_quota(SetDirQuotaReq {
        dir_ino: q_dst,
        max_bytes: 1_000_000,
        max_inodes: 100,
    })
    .await
    .unwrap();

    let oversized = i64::MAX as u64 + 2;
    let f_attr = s0
        .create(CreateReq {
            parent: q_src,
            name: "big".into(),
            mode: 0o644,
            uid: 0,
            gid: 0,
            session_id: 1101,
            handle_id: 1,
            callback_endpoint: None,
            expected_size: None,
            alloc_view_id: 1,
        })
        .await
        .unwrap()
        .attr;
    let f_ino = f_attr.inode_id;

    // Oversized truncate (local and remote shard).
    let err = s0
        .truncate(TruncateReq {
            inode_id: f_ino,
            new_size: oversized,
        })
        .await
        .expect_err("oversized local truncate must fail");
    assert!(
        matches!(err, ZulufsError::InvalidArgument(_)),
        "got {err:?}"
    );

    let d1 = s0
        .mkdir(MkdirReq {
            parent: InodeId::ROOT,
            name: "c11_s1_dir".into(),
            mode: 0o755,
            uid: 0,
            gid: 0,
        })
        .await
        .unwrap()
        .attr
        .inode_id;
    s0.pre_shard_dir(PreShardDirReq {
        dir_ino: d1,
        shard_ids: vec![HomeShardId(0), HomeShardId(1)],
    })
    .await
    .unwrap();
    let f1_attr = s1
        .create(CreateReq {
            parent: d1,
            name: find_name_for_half("c11f1", true, 0),
            mode: 0o644,
            uid: 0,
            gid: 0,
            session_id: 1102,
            handle_id: 1,
            callback_endpoint: None,
            expected_size: None,
            alloc_view_id: 1,
        })
        .await
        .unwrap()
        .attr;
    let err_x = s0
        .truncate(TruncateReq {
            inode_id: f1_attr.inode_id,
            new_size: oversized,
        })
        .await
        .expect_err("oversized cross-shard truncate must fail");
    assert!(
        matches!(err_x, ZulufsError::InvalidArgument(_)),
        "got {err_x:?}"
    );

    // Oversized OpenWrite / CloseFile / CommitWriteBarrier / SealAndAtomicRename.
    let err_open = s0
        .open_file(OpenFileReq {
            inode_id: f_ino,
            session_id: 1101,
            handle_id: 2,
            write: true,
            trunc: false,
            callback_endpoint: None,
            expected_size: Some(oversized),
        })
        .await
        .expect_err("oversized OpenWrite must fail");
    assert!(
        matches!(err_open, ZulufsError::InvalidArgument(_)),
        "got {err_open:?}"
    );

    let err_barrier = s0
        .commit_write_barrier(CommitWriteBarrierReq {
            inode_id: f_ino,
            session_id: 1101,
            min_size: oversized,
            observed_truncate_seq: f_attr.truncate_seq,
        })
        .await
        .expect_err("oversized CommitWriteBarrier must fail");
    assert!(
        matches!(err_barrier, ZulufsError::InvalidArgument(_)),
        "got {err_barrier:?}"
    );

    let err_seal = s0
        .seal_and_atomic_rename(SealAndAtomicRenameReq {
            session_id: 1101,
            handle_id: 1,
            tmp_parent: q_src,
            tmp_name: "big".into(),
            dst_parent: q_dst,
            dst_name: "sealed_big".into(),
            final_size: oversized,
            observed_truncate_seq: f_attr.truncate_seq,
        })
        .await
        .expect_err("oversized SealAndAtomicRename must fail");
    assert!(
        matches!(err_seal, ZulufsError::InvalidArgument(_)),
        "got {err_seal:?}"
    );

    // `close_file` is single-shot: it rejects `final_size > i64::MAX` while still closing handle 1.
    let err_close = s0
        .close_file(CloseFileReq {
            inode_id: f_ino,
            session_id: 1101,
            handle_id: 1,
            write: true,
            final_size: Some(oversized),
            observed_truncate_seq: f_attr.truncate_seq,
        })
        .await
        .expect_err("oversized CloseFile must fail");
    assert!(
        matches!(err_close, ZulufsError::InvalidArgument(_)),
        "got {err_close:?}"
    );

    // Inject a legacy/corrupted inode with `size = i64::MAX as u64 + 2` directly into KV and
    // verify cross-quota-domain rename fails closed instead of wrapping negative.
    let ikey = encode_ino_key(b"I/", f_ino);
    let raw = s0
        .kv()
        .get(s0.cfs().state_cf, &ikey)
        .await
        .unwrap()
        .unwrap();
    let mut corrupt = InodeAttr::decode(&raw).unwrap();
    corrupt.size = oversized;
    s0.kv()
        .put(s0.cfs().state_cf, &ikey, &corrupt.encode().unwrap())
        .await
        .unwrap();

    let err_ren = s0
        .rename(RenameReq {
            src_parent: q_src,
            src_name: "big".into(),
            dst_parent: q_dst,
            dst_name: "wrapped".into(),
        })
        .await
        .expect_err("cross-quota rename of oversized inode must fail closed");
    assert!(
        matches!(err_ren, ZulufsError::InvalidArgument(_)),
        "got {err_ren:?}"
    );
    let q_after = s0
        .get_dir_quota(GetDirQuotaReq { dir_ino: q_dst })
        .await
        .unwrap()
        .quota
        .unwrap();
    assert_eq!(
        q_after.used_bytes, 0,
        "destination quota must remain untouched"
    );
    assert_eq!(
        q_after.used_inodes, 0,
        "destination inode count must remain untouched"
    );

    srv.shutdown().await;
}

/// Cycle 11 regression (Finding 1 [P1] & Finding 3 [P3]):
/// Verifies `b"DL/"` locks fence concurrent local rename/rmdir/freeze, `ReattachDirLink` and
/// `RevertDirDst` require matching unexpired `b"DL/"` locks, post-`RemoveSrc` cycle compensation
/// restores `src` and removes `dst` without duplicates and releases locks, and `apply_rename`
/// rejects renaming a directory whose `DirMeta.parent_ino != req.src_parent`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cycle11_locked_fenced_post_removesrc_compensation_blocks_concurrent_rename_and_rmdir() {
    use zulufs_common::{
        DirMeta, DirRenameLockAction, DirRenameLockReq, FileType, FreezeEmptyPartitionReq, RmdirReq,
    };
    use zulufs_meta::namespace::types::{
        RenameIntentRecord, encode_ino_key, encode_ino_key3, encode_u64_key,
    };

    let srv = start_manual_sweep_meta(&[0], 0, 0).await;
    let s0 = srv.namespace_shard(HomeShardId(0)).unwrap();

    let src = s0
        .mkdir(MkdirReq {
            parent: InodeId::ROOT,
            name: "c11_src".into(),
            mode: 0o755,
            uid: 0,
            gid: 0,
        })
        .await
        .unwrap()
        .attr
        .inode_id;
    let dst = s0
        .mkdir(MkdirReq {
            parent: InodeId::ROOT,
            name: "c11_dst".into(),
            mode: 0o755,
            uid: 0,
            gid: 0,
        })
        .await
        .unwrap()
        .attr
        .inode_id;
    let mv = s0
        .mkdir(MkdirReq {
            parent: src,
            name: "mv".into(),
            mode: 0o755,
            uid: 0,
            gid: 0,
        })
        .await
        .unwrap()
        .attr
        .inode_id;
    let mv_dm = s0
        .get_dir_meta(GetDirMetaReq { dir_ino: mv })
        .await
        .unwrap();

    // 1) Active `b"DL/"` lock fences local rename, rmdir, and freeze_empty_partition.
    let lock_id = 777_001u64;
    s0.dir_rename_lock(DirRenameLockReq {
        dir_ino: mv,
        intent_id: lock_id,
        action: DirRenameLockAction::Acquire { lease_ms: 5_000 },
    })
    .await
    .unwrap();

    let ren_err = s0
        .rename(RenameReq {
            src_parent: src,
            src_name: "mv".into(),
            dst_parent: dst,
            dst_name: "mv_moved".into(),
        })
        .await
        .expect_err("rename of locked dir must fail with Busy");
    assert!(matches!(ren_err, ZulufsError::Busy(_)), "got {ren_err:?}");

    let rmdir_err = s0
        .rmdir(RmdirReq {
            parent: src,
            name: "mv".into(),
        })
        .await
        .expect_err("rmdir of locked dir must fail with Busy");
    assert!(
        matches!(rmdir_err, ZulufsError::Busy(_)),
        "got {rmdir_err:?}"
    );

    let frz_err = s0
        .freeze_empty_partition(FreezeEmptyPartitionReq {
            dir_ino: mv,
            lease_ms: 3_000,
            expected_partitions: mv_dm.dir_meta.partitions.clone(),
        })
        .await
        .expect_err("freeze_empty_partition on locked dir must fail with Busy");
    assert!(matches!(frz_err, ZulufsError::Busy(_)), "got {frz_err:?}");

    // 2) `ReattachDirLink` and `RevertDirDst` require matching unexpired `b"DL/"` lock.
    let now_ms = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as u64;
    let far_exp = now_ms + 5_000;
    let bad_reattach_owner = s0
        .cross_shard_rename_commit(CrossShardRenameCommitReq {
            action: CrossShardRenameAction::ReattachDirLink {
                intent_id: 777_100,
                lock_intent_id: lock_id + 99,
                dst_parent: src,
                dst_name: "mv_re".into(),
                entry: DirEntry {
                    inode_id: mv,
                    file_type: FileType::Directory,
                    name: bytes::Bytes::from_static(b"mv_re"),
                },
                dir_lock_expires_at_ms: far_exp,
            },
        })
        .await
        .expect_err("ReattachDirLink with wrong lock owner must fail with Busy");
    assert!(
        matches!(bad_reattach_owner, ZulufsError::Busy(_)),
        "got {bad_reattach_owner:?}"
    );

    let bad_reattach_exp = s0
        .cross_shard_rename_commit(CrossShardRenameCommitReq {
            action: CrossShardRenameAction::ReattachDirLink {
                intent_id: 777_101,
                lock_intent_id: lock_id,
                dst_parent: src,
                dst_name: "mv_re".into(),
                entry: DirEntry {
                    inode_id: mv,
                    file_type: FileType::Directory,
                    name: bytes::Bytes::from_static(b"mv_re"),
                },
                dir_lock_expires_at_ms: 1,
            },
        })
        .await
        .expect_err("ReattachDirLink with expired lease must fail with Busy");
    assert!(
        matches!(bad_reattach_exp, ZulufsError::Busy(_)),
        "got {bad_reattach_exp:?}"
    );

    let bad_revert_owner = s0
        .cross_shard_rename_commit(CrossShardRenameCommitReq {
            action: CrossShardRenameAction::RevertDirDst {
                intent_id: 777_102,
                lock_intent_id: lock_id + 99,
                src_parent: src,
                src_name: "mv".into(),
                expected_inode: mv,
                dir_lock_expires_at_ms: far_exp,
            },
        })
        .await
        .expect_err("RevertDirDst with wrong lock owner must fail with Busy");
    assert!(
        matches!(bad_revert_owner, ZulufsError::Busy(_)),
        "got {bad_revert_owner:?}"
    );

    s0.dir_rename_lock(DirRenameLockReq {
        dir_ino: mv,
        intent_id: lock_id,
        action: DirRenameLockAction::Release,
    })
    .await
    .unwrap();

    let bad_reattach_missing = s0
        .cross_shard_rename_commit(CrossShardRenameCommitReq {
            action: CrossShardRenameAction::ReattachDirLink {
                intent_id: 777_103,
                lock_intent_id: lock_id,
                dst_parent: src,
                dst_name: "mv_re".into(),
                entry: DirEntry {
                    inode_id: mv,
                    file_type: FileType::Directory,
                    name: bytes::Bytes::from_static(b"mv_re"),
                },
                dir_lock_expires_at_ms: far_exp,
            },
        })
        .await
        .expect_err("ReattachDirLink with missing lock must fail with Busy");
    assert!(
        matches!(bad_reattach_missing, ZulufsError::Busy(_)),
        "got {bad_reattach_missing:?}"
    );

    // 3) `try_compensate_post_remove_src_cycle` refuses to compensate when `mv_dm.parent_ino != src_parent`
    //    (e.g. a pipelined Rename 2 superseded `src_parent`), leaving `src/mv` absent and `b"M/"` intact.
    s0.rename(RenameReq {
        src_parent: InodeId::ROOT,
        src_name: "c11_dst".into(),
        dst_parent: mv,
        dst_name: "dst_in_mv".into(),
    })
    .await
    .unwrap();
    let comp_intent = 777_200u64;
    s0.cross_shard_rename_commit(CrossShardRenameCommitReq {
        action: CrossShardRenameAction::InstallDst {
            intent_id: comp_intent,
            dst_parent: dst,
            dst_name: "mv_in_dst".into(),
            entry: DirEntry {
                inode_id: mv,
                file_type: FileType::Directory,
                name: bytes::Bytes::from_static(b"mv_in_dst"),
            },
            overwritten_dir_freeze: None,
            dir_lock_expires_at_ms: None,
        },
    })
    .await
    .unwrap();
    let mv_meta_after = s0
        .get_dir_meta(GetDirMetaReq { dir_ino: mv })
        .await
        .unwrap();
    s0.cross_shard_rename_commit(CrossShardRenameCommitReq {
        action: CrossShardRenameAction::RemoveSrc {
            intent_id: comp_intent,
            src_parent: src,
            src_name: "mv".into(),
            expected_inode: mv,
            dir_lock_expires_at_ms: None,
        },
    })
    .await
    .unwrap();
    s0.kv()
        .put(
            s0.cfs().state_cf,
            &encode_u64_key(b"M/", comp_intent),
            &zulufs_common::encode_compact(&RenameIntentRecord {
                intent_id: comp_intent,
                src_parent: src,
                src_name: "mv".into(),
                src_partition_shard: HomeShardId(0),
                dst_parent: dst,
                dst_name: "mv_in_dst".into(),
                dst_partition_shard: HomeShardId(0),
                moved_inode: mv,
                moved_file_type: FileType::Directory,
                expires_at_ms: 1,
                observed_parent: Some(src),
                observed_parent_gen: Some(mv_meta_after.parent_gen),
                locked_dirs: Vec::new(),
            })
            .unwrap(),
        )
        .await
        .unwrap();

    let dm_key = encode_ino_key(b"D/", mv);
    let raw_dm = s0
        .kv()
        .get(s0.cfs().state_cf, &dm_key)
        .await
        .unwrap()
        .unwrap();
    let orig_dm: DirMeta = zulufs_common::decode_compact(&raw_dm).unwrap();
    let mut wrong_dm = orig_dm.clone();
    wrong_dm.parent_ino = dst;
    s0.kv()
        .put(
            s0.cfs().state_cf,
            &dm_key,
            &zulufs_common::encode_compact(&wrong_dm).unwrap(),
        )
        .await
        .unwrap();
    let _ = s0.sweep_expired_freezes_and_trash().await.unwrap();
    assert!(
        s0.lookup_dentry(LookupReq {
            parent: src,
            name: "mv".into(),
        })
        .await
        .unwrap()
        .attr
        .is_none(),
        "compensation must NOT reattach src/mv when moved_dm.parent_ino != src_parent"
    );
    assert!(
        s0.kv()
            .get(s0.cfs().state_cf, &encode_u64_key(b"M/", comp_intent))
            .await
            .unwrap()
            .is_some(),
        "b\"M/\" intent must remain durable when compensation refuses mismatched parent_ino"
    );
    s0.kv()
        .put(s0.cfs().state_cf, &dm_key, &raw_dm)
        .await
        .unwrap();

    // 4) Full locked/fenced post-`RemoveSrc` cycle compensation restores `src/mv`, removes
    //    `dst/mv_in_dst`, clears `b"M/"`, and releases all `b"DL/"` locks.

    let _ = s0.sweep_expired_freezes_and_trash().await.unwrap();
    assert_eq!(
        s0.lookup_dentry(LookupReq {
            parent: src,
            name: "mv".into(),
        })
        .await
        .unwrap()
        .attr
        .map(|a| a.inode_id),
        Some(mv),
        "compensated directory must be restored at src/mv"
    );
    assert!(
        s0.lookup_dentry(LookupReq {
            parent: dst,
            name: "mv_in_dst".into(),
        })
        .await
        .unwrap()
        .attr
        .is_none(),
        "compensated destination dentry dst/mv_in_dst must be removed"
    );
    assert!(
        s0.kv()
            .get(s0.cfs().state_cf, &encode_u64_key(b"M/", comp_intent))
            .await
            .unwrap()
            .is_none(),
        "b\"M/\" intent must be cleared after compensation"
    );
    for ino in [src, dst, mv] {
        assert!(
            s0.kv()
                .get(s0.cfs().state_cf, &encode_ino_key3(b"DL/", ino))
                .await
                .unwrap()
                .is_none(),
            "b\"DL/\" lock for {ino:?} must be released after compensation"
        );
    }
    assert_eq!(
        s0.get_dir_meta(GetDirMetaReq { dir_ino: mv })
            .await
            .unwrap()
            .dir_meta
            .parent_ino,
        src
    );

    srv.shutdown().await;
}

/// Cycle 11 regression (`PRRT_kwDOWc4Yj87Ka3Ob` + Cycle 10 Findings 2a/2b/2c):
/// - Subtest A: 40-hardlink inode with budget 16 spills `inline_links` without truncating
///   `count`/`shard_ranges` and still reclaims all 40 links across passes (zero `EDQUOT` loop).
/// - Subtest B: Checkpointed partial hardlink group re-validates live trash state after
///   `restore_trash`, preserving the remaining trashed links while evicting an unrelated entry.
/// - Subtest C: Transient `NsGetattr` failure on remote `home_shard` fails closed instead of
///   assuming `nlink == 1` and destroying an unverified trashed hardlink.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cycle11_quota_trash_checkpoint_spilled_hardlinks_restore_validation_and_err_fail_closed() {
    use zulufs_common::{PlacementRegisterShardReq, TruncateReq};

    // --- Subtest A: Spilled hardlinks (> 2x budget) ---
    let srv = start_manual_sweep_meta(&[0], 0, 3_600_000).await;
    let s0 = srv.namespace_shard(HomeShardId(0)).unwrap();
    s0.set_quota_trash_scan_item_budget(16);

    let qroot_a = s0
        .mkdir(MkdirReq {
            parent: InodeId::ROOT,
            name: "c11_qa".into(),
            mode: 0o755,
            uid: 0,
            gid: 0,
        })
        .await
        .unwrap()
        .attr
        .inode_id;
    s0.set_dir_quota(SetDirQuotaReq {
        dir_ino: qroot_a,
        max_bytes: 60_000,
        max_inodes: 1_000,
    })
    .await
    .unwrap();
    let f_a = s0
        .create(CreateReq {
            parent: qroot_a,
            name: "hl_0".into(),
            mode: 0o644,
            uid: 0,
            gid: 0,
            session_id: 1201,
            handle_id: 1,
            callback_endpoint: None,
            expected_size: None,
            alloc_view_id: 1,
        })
        .await
        .unwrap()
        .attr;
    s0.close_file(CloseFileReq {
        inode_id: f_a.inode_id,
        session_id: 1201,
        handle_id: 1,
        write: true,
        final_size: None,
        observed_truncate_seq: f_a.truncate_seq,
    })
    .await
    .unwrap();
    s0.truncate(TruncateReq {
        inode_id: f_a.inode_id,
        new_size: 50_000,
    })
    .await
    .unwrap();
    for i in 1..40u32 {
        s0.link(LinkReq {
            inode_id: f_a.inode_id,
            new_parent: qroot_a,
            new_name: format!("hl_{i}"),
        })
        .await
        .unwrap();
    }
    for i in 0..40u32 {
        s0.unlink(UnlinkReq {
            parent: qroot_a,
            name: format!("hl_{i}"),
        })
        .await
        .unwrap();
    }
    // Needs 20_000 B while 50_000 B is held by the 40-hardlink trashed inode (> 2 * 16 budget).
    let new_a = s0
        .create(CreateReq {
            parent: qroot_a,
            name: "after_spill".into(),
            mode: 0o644,
            uid: 0,
            gid: 0,
            session_id: 1201,
            handle_id: 2,
            callback_endpoint: None,
            expected_size: None,
            alloc_view_id: 1,
        })
        .await
        .unwrap()
        .attr;
    s0.close_file(CloseFileReq {
        inode_id: new_a.inode_id,
        session_id: 1201,
        handle_id: 2,
        write: true,
        final_size: None,
        observed_truncate_seq: new_a.truncate_seq,
    })
    .await
    .unwrap();
    s0.truncate(TruncateReq {
        inode_id: new_a.inode_id,
        new_size: 20_000,
    })
    .await
    .expect("spilled 40-hardlink trash group must reclaim across passes without EDQUOT loop");
    assert!(
        s0.list_trash().await.unwrap().items.is_empty(),
        "all 40 hardlinks of spilled inode must be purged"
    );

    // --- Subtest B: Checkpointed partial hardlink stale after restore_trash ---
    s0.set_quota_trash_scan_item_budget(4);
    let qroot_b = s0
        .mkdir(MkdirReq {
            parent: InodeId::ROOT,
            name: "c11_qb".into(),
            mode: 0o755,
            uid: 0,
            gid: 0,
        })
        .await
        .unwrap()
        .attr
        .inode_id;
    s0.set_dir_quota(SetDirQuotaReq {
        dir_ino: qroot_b,
        max_bytes: 100_000,
        max_inodes: 1_000,
    })
    .await
    .unwrap();

    // `ino_a` = 60_000 B with 3 hardlinks (`a1, a2, a3`).
    let ino_a_attr = s0
        .create(CreateReq {
            parent: qroot_b,
            name: "a1".into(),
            mode: 0o644,
            uid: 0,
            gid: 0,
            session_id: 1202,
            handle_id: 1,
            callback_endpoint: None,
            expected_size: None,
            alloc_view_id: 1,
        })
        .await
        .unwrap()
        .attr;
    s0.close_file(CloseFileReq {
        inode_id: ino_a_attr.inode_id,
        session_id: 1202,
        handle_id: 1,
        write: true,
        final_size: None,
        observed_truncate_seq: ino_a_attr.truncate_seq,
    })
    .await
    .unwrap();
    s0.truncate(TruncateReq {
        inode_id: ino_a_attr.inode_id,
        new_size: 60_000,
    })
    .await
    .unwrap();
    for nm in ["a2", "a3"] {
        s0.link(LinkReq {
            inode_id: ino_a_attr.inode_id,
            new_parent: qroot_b,
            new_name: nm.into(),
        })
        .await
        .unwrap();
    }

    // `dummy` = 1_000 B with 33 hardlinks (keep `d_live` live so 8*4=32 scans stop checkpointed).
    let d_attr = s0
        .create(CreateReq {
            parent: qroot_b,
            name: "d_live".into(),
            mode: 0o644,
            uid: 0,
            gid: 0,
            session_id: 1202,
            handle_id: 2,
            callback_endpoint: None,
            expected_size: None,
            alloc_view_id: 1,
        })
        .await
        .unwrap()
        .attr;
    s0.close_file(CloseFileReq {
        inode_id: d_attr.inode_id,
        session_id: 1202,
        handle_id: 2,
        write: true,
        final_size: None,
        observed_truncate_seq: d_attr.truncate_seq,
    })
    .await
    .unwrap();
    s0.truncate(TruncateReq {
        inode_id: d_attr.inode_id,
        new_size: 1_000,
    })
    .await
    .unwrap();
    for i in 0..32u32 {
        s0.link(LinkReq {
            inode_id: d_attr.inode_id,
            new_parent: qroot_b,
            new_name: format!("d_{i}"),
        })
        .await
        .unwrap();
    }

    // `ev` = 30_000 B evictable single-link file placed after `a3`.
    let ev_attr = s0
        .create(CreateReq {
            parent: qroot_b,
            name: "ev".into(),
            mode: 0o644,
            uid: 0,
            gid: 0,
            session_id: 1202,
            handle_id: 3,
            callback_endpoint: None,
            expected_size: None,
            alloc_view_id: 1,
        })
        .await
        .unwrap()
        .attr;
    s0.close_file(CloseFileReq {
        inode_id: ev_attr.inode_id,
        session_id: 1202,
        handle_id: 3,
        write: true,
        final_size: None,
        observed_truncate_seq: ev_attr.truncate_seq,
    })
    .await
    .unwrap();
    s0.truncate(TruncateReq {
        inode_id: ev_attr.inode_id,
        new_size: 30_000,
    })
    .await
    .unwrap();

    // Unlink `a1`, `a2`, then 32 dummies, so Pass 1..8 (budget 4) checkpoint `ino_a: [a1, a2]`.
    s0.unlink(UnlinkReq {
        parent: qroot_b,
        name: "a1".into(),
    })
    .await
    .unwrap();
    tokio::time::sleep(Duration::from_millis(2)).await;
    s0.unlink(UnlinkReq {
        parent: qroot_b,
        name: "a2".into(),
    })
    .await
    .unwrap();
    tokio::time::sleep(Duration::from_millis(2)).await;
    for i in 0..32u32 {
        s0.unlink(UnlinkReq {
            parent: qroot_b,
            name: format!("d_{i}"),
        })
        .await
        .unwrap();
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
    let a1_op_id = s0
        .list_trash()
        .await
        .unwrap()
        .items
        .into_iter()
        .find(|t| t.inode_id == ino_a_attr.inode_id && t.original_name == "a1")
        .expect("a1 trash record")
        .op_id;
    let trigger_cp = s0
        .create(CreateReq {
            parent: qroot_b,
            name: "trigger_cp".into(),
            mode: 0o644,
            uid: 0,
            gid: 0,
            session_id: 1202,
            handle_id: 4,
            callback_endpoint: None,
            expected_size: None,
            alloc_view_id: 1,
        })
        .await
        .unwrap()
        .attr;
    s0.close_file(CloseFileReq {
        inode_id: trigger_cp.inode_id,
        session_id: 1202,
        handle_id: 4,
        write: true,
        final_size: None,
        observed_truncate_seq: trigger_cp.truncate_seq,
    })
    .await
    .unwrap();
    let first_err = s0
        .truncate(TruncateReq {
            inode_id: trigger_cp.inode_id,
            new_size: 25_000,
        })
        .await
        .expect_err("first reclaim must stop at 8*4=32 prefix with checkpoint saved");
    assert!(
        matches!(first_err, ZulufsError::QuotaExceeded(_)),
        "got {first_err:?}"
    );

    // Restore `a1` while `ino_a` is partially checkpointed, then unlink `a3` and `ev`.
    s0.restore_trash(RestoreTrashReq { op_id: a1_op_id })
        .await
        .unwrap();
    s0.unlink(UnlinkReq {
        parent: qroot_b,
        name: "a3".into(),
    })
    .await
    .unwrap();
    tokio::time::sleep(Duration::from_millis(2)).await;
    s0.unlink(UnlinkReq {
        parent: qroot_b,
        name: "ev".into(),
    })
    .await
    .unwrap();

    // Resumed scan sees `a3`, re-verifies `ino_a` against live trash (detects restored `a1`),
    // preserves `a2`/`a3`, and evicts `ev` to satisfy the 25_000 B write.
    let _ok_b = s0
        .truncate(TruncateReq {
            inode_id: trigger_cp.inode_id,
            new_size: 25_000,
        })
        .await
        .expect("reclaim must skip restored ino_a and evict ev");
    assert_eq!(
        s0.lookup_dentry(LookupReq {
            parent: qroot_b,
            name: "a1".into(),
        })
        .await
        .unwrap()
        .attr
        .map(|a| a.inode_id),
        Some(ino_a_attr.inode_id),
        "restored a1 must remain live"
    );
    let trash_after_b = s0.list_trash().await.unwrap().items;
    assert!(
        trash_after_b.iter().any(|t| t.original_name == "a2")
            && trash_after_b.iter().any(|t| t.original_name == "a3"),
        "ino_a remaining trashed links a2/a3 must NOT be destroyed after a1 restore"
    );
    assert!(
        !trash_after_b.iter().any(|t| t.original_name == "ev"),
        "unrelated evictable file ev must be purged"
    );
    s0.set_quota_trash_scan_item_budget(8_192);
    srv.shutdown().await;

    // --- Subtest C: Transient remote NsGetattr error fails closed ---
    let srv2 = start_manual_sweep_meta(&[0, 1], 0, 3_600_000).await;
    let ns0 = srv2.namespace_shard(HomeShardId(0)).unwrap();
    let ns1 = srv2.namespace_shard(HomeShardId(1)).unwrap();

    let qroot_c = ns0
        .mkdir(MkdirReq {
            parent: InodeId::ROOT,
            name: "c11_qc".into(),
            mode: 0o755,
            uid: 0,
            gid: 0,
        })
        .await
        .unwrap()
        .attr
        .inode_id;
    ns0.pre_shard_dir(PreShardDirReq {
        dir_ino: qroot_c,
        shard_ids: vec![HomeShardId(0), HomeShardId(1)],
    })
    .await
    .unwrap();
    ns0.set_dir_quota(SetDirQuotaReq {
        dir_ino: qroot_c,
        max_bytes: 50_000,
        max_inodes: 1_000,
    })
    .await
    .unwrap();
    let _ = ns0.run_outbox_delivery_pass().await.unwrap();

    let s1_name = find_name_for_half("c11c1", true, 0);
    let s0_link_name = find_name_for_half("c11c0", false, 0);
    let s0_new_name = find_name_for_half("c11cnew", false, 0);
    let f_s1 = ns1
        .create(CreateReq {
            parent: qroot_c,
            name: s1_name.clone(),
            mode: 0o644,
            uid: 0,
            gid: 0,
            session_id: 1203,
            handle_id: 1,
            callback_endpoint: None,
            expected_size: None,
            alloc_view_id: 1,
        })
        .await
        .unwrap()
        .attr;
    ns1.close_file(CloseFileReq {
        inode_id: f_s1.inode_id,
        session_id: 1203,
        handle_id: 1,
        write: true,
        final_size: None,
        observed_truncate_seq: f_s1.truncate_seq,
    })
    .await
    .unwrap();
    ns1.truncate(TruncateReq {
        inode_id: f_s1.inode_id,
        new_size: 30_000,
    })
    .await
    .unwrap();
    ns0.link(LinkReq {
        inode_id: f_s1.inode_id,
        new_parent: qroot_c,
        new_name: s0_link_name.clone(),
    })
    .await
    .unwrap();
    ns0.unlink(UnlinkReq {
        parent: qroot_c,
        name: s0_link_name,
    })
    .await
    .unwrap();
    let trash_c_before = ns0.list_trash().await.unwrap().items;
    assert_eq!(trash_c_before.len(), 1);
    let c_op_id = trash_c_before[0].op_id;

    let s0_new = ns0
        .create(CreateReq {
            parent: qroot_c,
            name: s0_new_name,
            mode: 0o644,
            uid: 0,
            gid: 0,
            session_id: 1203,
            handle_id: 2,
            callback_endpoint: None,
            expected_size: None,
            alloc_view_id: 1,
        })
        .await
        .unwrap()
        .attr;
    ns0.close_file(CloseFileReq {
        inode_id: s0_new.inode_id,
        session_id: 1203,
        handle_id: 2,
        write: true,
        final_size: None,
        observed_truncate_seq: s0_new.truncate_seq,
    })
    .await
    .unwrap();

    // Make shard 1 unreachable from shard 0 so `NsGetattr` fails with a transient transport error.
    srv2.placement()
        .register_shard(PlacementRegisterShardReq {
            shard_id: HomeShardId(1),
            endpoints: vec!["127.0.0.1:1".into()],
        })
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(300)).await;

    let fail_closed_err = ns0
        .truncate(TruncateReq {
            inode_id: s0_new.inode_id,
            new_size: 30_000,
        })
        .await
        .expect_err("reclaim must fail closed when remote inode home_shard is unreachable");
    assert!(
        matches!(
            fail_closed_err,
            ZulufsError::QuotaExceeded(_) | ZulufsError::TransportClosed(_) | ZulufsError::Busy(_)
        ),
        "got {fail_closed_err:?}"
    );
    let trash_c_after = ns0.list_trash().await.unwrap().items;
    assert!(
        trash_c_after.iter().any(|t| t.op_id == c_op_id),
        "trashed hardlink on shard 0 must NOT be purged when home_shard 1 NsGetattr errors"
    );

    srv2.shutdown().await;
}

/// Cycle 12 regression:
/// - `Create` and `OpenWrite` reject oversized `expected_size` before mutating state or creating
///   `Dense { chunk_count: u32::MAX }`.
/// - `ReserveChunks` rejects `u32::MAX` and promotes large non-sparse jumps to `Sparse`.
/// - `Setattr` validates `req.size` before revoking active buffer holders, and both `Setattr` and
///   `Truncate` validate `revoked_flushed` size before mutating `attr.size` or `truncate_seq`.
/// - Truncating a dense multi-chunk reservation stages a single `DeleteChunkRangeIfSeqLt` task
///   (no per-chunk KV batch / `Vec<u32>` expansion) and cleans up cleanly via `run_graveyard_pass`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cycle12_bounded_dense_reservation_flushed_size_validation_and_range_reclaim() {
    use zulufs_common::{
        ChunkAllocMap, OpenFileReq, ReserveChunksReq, SetattrReq, TruncateReq, WriteBufferMode,
    };
    use zulufs_meta::namespace::types::{DeferredReclaimTask, PREFIX_RECLAIM_TASK};
    use zulufs_meta::raft_adaptor::MetaRaftResponse;

    let srv = start_manual_sweep_meta(&[0], 0, 0).await;
    let s0 = srv.namespace_shard(HomeShardId(0)).unwrap();

    // 1. Create rejects both u64::MAX and i64::MAX (exceeds MAX_DENSE_RESERVATION_CHUNKS).
    for bad_exp in [u64::MAX, i64::MAX as u64, (4_097u64) * 64 * 1024 * 1024] {
        let err = s0
            .create(CreateReq {
                parent: InodeId::ROOT,
                name: "bad_create".into(),
                mode: 0o644,
                uid: 0,
                gid: 0,
                session_id: 1201,
                handle_id: 1,
                callback_endpoint: None,
                expected_size: Some(bad_exp),
                alloc_view_id: 1,
            })
            .await
            .expect_err("Create must reject oversized expected_size");
        assert!(
            matches!(err, ZulufsError::InvalidArgument(_)),
            "expected InvalidArgument for expected_size={bad_exp}, got {err:?}"
        );
    }

    // 2. Valid create (64-chunk = 4 GiB dense reservation) succeeds.
    let dense_ino = s0
        .create(CreateReq {
            parent: InodeId::ROOT,
            name: "dense_64".into(),
            mode: 0o644,
            uid: 0,
            gid: 0,
            session_id: 1201,
            handle_id: 2,
            callback_endpoint: None,
            expected_size: Some(64 * 64 * 1024 * 1024),
            alloc_view_id: 1,
        })
        .await
        .unwrap()
        .attr
        .inode_id;
    let attr_before = s0
        .getattr(GetattrReq {
            inode_id: dense_ino,
        })
        .await
        .unwrap()
        .attr;
    assert_eq!(
        attr_before.alloc_map,
        ChunkAllocMap::Dense { chunk_count: 64 }
    );

    // 3. OpenWrite rejects expected_size = i64::MAX (exceeds MAX_DENSE_RESERVATION_CHUNKS).
    let ow_err = s0
        .open_file(OpenFileReq {
            inode_id: dense_ino,
            session_id: 1201,
            handle_id: 3,
            write: true,
            trunc: false,
            callback_endpoint: None,
            expected_size: Some(i64::MAX as u64),
        })
        .await
        .expect_err("OpenWrite must reject expected_size exceeding dense limit");
    assert!(matches!(ow_err, ZulufsError::InvalidArgument(_)));

    // 4. Close the unclosed buffered handle (avoids waiting 60s session_grace_ms on revoke),
    //    re-reserve 64 dense chunks, and verify Truncate(0) stages ONE DeleteChunkRangeIfSeqLt [0..64).
    s0.close_file(CloseFileReq {
        inode_id: dense_ino,
        session_id: 1201,
        handle_id: 2,
        write: true,
        final_size: Some(0),
        observed_truncate_seq: attr_before.truncate_seq,
    })
    .await
    .unwrap();
    let res64 = s0
        .reserve_chunks(ReserveChunksReq {
            inode_id: dense_ino,
            target_chunk_idx: 63,
            sparse: false,
        })
        .await
        .unwrap();
    assert_eq!(res64.alloc_map, ChunkAllocMap::Dense { chunk_count: 64 });
    s0.truncate(TruncateReq {
        inode_id: dense_ino,
        new_size: 0,
    })
    .await
    .unwrap();
    let tasks = s0
        .kv()
        .scan_prefix(s0.cfs().state_cf, PREFIX_RECLAIM_TASK)
        .await
        .unwrap();
    assert_eq!(
        tasks.len(),
        1,
        "dense truncate must stage a single range task instead of 64 per-chunk tasks"
    );
    let task: DeferredReclaimTask = zulufs_common::decode_compact(&tasks[0].1).unwrap();
    assert!(matches!(
        task,
        DeferredReclaimTask::DeleteChunkRangeIfSeqLt {
            inode_id,
            start_chunk_idx: 0,
            end_chunk_idx_exclusive: 64,
            ..
        } if inode_id == dense_ino
    ));
    let _ = s0.run_graveyard_pass().await.unwrap();

    // 5. ReserveChunks rejects u32::MAX (sparse and non-sparse) and promotes large jumps to Sparse.
    let sparse_attr = s0
        .create(CreateReq {
            parent: InodeId::ROOT,
            name: "sparse_jump".into(),
            mode: 0o644,
            uid: 0,
            gid: 0,
            session_id: 1202,
            handle_id: 1,
            callback_endpoint: None,
            expected_size: None,
            alloc_view_id: 1,
        })
        .await
        .unwrap()
        .attr;
    let sparse_ino = sparse_attr.inode_id;
    s0.close_file(CloseFileReq {
        inode_id: sparse_ino,
        session_id: 1202,
        handle_id: 1,
        write: true,
        final_size: Some(0),
        observed_truncate_seq: sparse_attr.truncate_seq,
    })
    .await
    .unwrap();
    for sparse in [false, true] {
        let err = s0
            .reserve_chunks(ReserveChunksReq {
                inode_id: sparse_ino,
                target_chunk_idx: u32::MAX,
                sparse,
            })
            .await
            .expect_err("ReserveChunks must reject target_chunk_idx u32::MAX");
        assert!(matches!(err, ZulufsError::InvalidArgument(_)));
    }
    let jump_resp = s0
        .reserve_chunks(ReserveChunksReq {
            inode_id: sparse_ino,
            target_chunk_idx: 100_000,
            sparse: false,
        })
        .await
        .unwrap();
    match jump_resp.alloc_map {
        ChunkAllocMap::Sparse(bm) => {
            assert_eq!(bm.len(), 1);
            assert!(bm.contains(100_000));
        }
        other => panic!("expected Sparse promotion on large jump, got {other:?}"),
    }
    // Truncate(0) completes instantaneously without enumerating 100,000 dense entries.
    s0.truncate(TruncateReq {
        inode_id: sparse_ino,
        new_size: 0,
    })
    .await
    .unwrap();

    // 6. Setattr rejects oversized size BEFORE revoking active ExclusiveBuffered holder, and both
    //    Setattr and Truncate reject oversized revoked_flushed without bumping truncate_seq.
    let held_ino = s0
        .create(CreateReq {
            parent: InodeId::ROOT,
            name: "held".into(),
            mode: 0o644,
            uid: 0,
            gid: 0,
            session_id: 1203,
            handle_id: 1,
            callback_endpoint: None,
            expected_size: None,
            alloc_view_id: 1,
        })
        .await
        .unwrap()
        .attr
        .inode_id;
    use zulufs_meta::namespace::types::{InodeOpenState, encode_ino_key};
    let open_before: InodeOpenState = zulufs_common::decode_compact(
        &s0.kv()
            .get(s0.cfs().state_cf, &encode_ino_key(b"O/", held_ino))
            .await
            .unwrap()
            .unwrap(),
    )
    .unwrap();
    assert_eq!(
        open_before.write_mode,
        WriteBufferMode::ExclusiveBuffered {
            holder_session: 1203
        }
    );
    let oversized = i64::MAX as u64 + 2;
    let sa_err = s0
        .setattr(SetattrReq {
            inode_id: held_ino,
            mode: None,
            uid: None,
            gid: None,
            size: Some(oversized),
            atime_ns: None,
            mtime_ns: None,
        })
        .await
        .expect_err("Setattr must reject oversized size");
    assert!(matches!(sa_err, ZulufsError::InvalidArgument(_)));
    let open_after: InodeOpenState = zulufs_common::decode_compact(
        &s0.kv()
            .get(s0.cfs().state_cf, &encode_ino_key(b"O/", held_ino))
            .await
            .unwrap()
            .unwrap(),
    )
    .unwrap();
    assert_eq!(
        open_after.write_mode,
        WriteBufferMode::ExclusiveBuffered {
            holder_session: 1203
        },
        "oversized Setattr must fail before revoking ExclusiveBuffered holder"
    );

    let seq_before = s0
        .getattr(GetattrReq { inode_id: held_ino })
        .await
        .unwrap()
        .attr
        .truncate_seq;
    for raw_cmd in [
        NamespaceCmd::Setattr {
            req: SetattrReq {
                inode_id: held_ino,
                mode: None,
                uid: None,
                gid: None,
                size: Some(0),
                atime_ns: None,
                mtime_ns: None,
            },
            revoked_flushed: Some((oversized, seq_before)),
            revoked_holder: Some(1203),
        },
        NamespaceCmd::Truncate {
            req: TruncateReq {
                inode_id: held_ino,
                new_size: 0,
            },
            revoked_flushed: Some((oversized, seq_before)),
            revoked_holder: Some(1203),
        },
    ] {
        let wr = s0
            .raft()
            .client_write(MetaRaftRequest {
                proposed_ts_ms: 1_000,
                payload: zulufs_common::encode_compact(&raw_cmd).unwrap(),
            })
            .await
            .unwrap();
        match wr.data {
            MetaRaftResponse::Err(werr) => {
                assert!(matches!(
                    ZulufsError::from(werr),
                    ZulufsError::InvalidArgument(_)
                ));
            }
            MetaRaftResponse::Ok(_) => {
                panic!("oversized revoked_flushed must be rejected")
            }
        }
    }
    let attr_after = s0
        .getattr(GetattrReq { inode_id: held_ino })
        .await
        .unwrap()
        .attr;
    assert_eq!(attr_after.truncate_seq, seq_before);
    assert_eq!(attr_after.size, 0);

    srv.shutdown().await;
}

/// Cycle 12 regression:
/// Unauthenticated `NotLeader` hints never poison `remote_leader_hint`, invalid-auth responses
/// invalidate the existing hint, and redirect chasing is strictly bounded by hop cap.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cycle12_placement_redirect_hints_require_auth_and_are_bounded() {
    use std::future::Future;
    use std::pin::Pin;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use zulufs_common::PlacementRegisterShardReq;
    use zulufs_meta::{MetaServer, MetaServerConfig};
    use zulufs_transport::{RpcContext, RpcHandler, TcpTransport};

    struct RedirectStub {
        next_addr: parking_lot::RwLock<Option<String>>,
        hits: Arc<AtomicUsize>,
        return_bad_auth_ok: bool,
    }
    impl RpcHandler for RedirectStub {
        fn handle_rpc(
            &self,
            _ctx: RpcContext,
            _payload: bytes::Bytes,
        ) -> Pin<Box<dyn Future<Output = zulufs_common::Result<bytes::Bytes>> + Send + '_>>
        {
            self.hits.fetch_add(1, Ordering::Relaxed);
            let next = self.next_addr.read().clone();
            let bad_ok = self.return_bad_auth_ok;
            Box::pin(async move {
                if bad_ok {
                    return Ok(bytes::Bytes::from_static(b"unauthenticated-bogus-ok"));
                }
                Err(ZulufsError::NotLeader {
                    group_id: 0,
                    leader_id: Some(99),
                    leader_addr: next,
                })
            })
        }
    }

    // Build a 10-node redirect chain (longer than MAX_PLACEMENT_REDIRECT_HOPS = 4).
    let mut transports = Vec::new();
    let mut endpoints = Vec::new();
    let mut stubs = Vec::new();
    let total_hits = Arc::new(AtomicUsize::new(0));
    for _ in 0..10 {
        let tcp = TcpTransport::new();
        let stub = Arc::new(RedirectStub {
            next_addr: parking_lot::RwLock::new(None),
            hits: Arc::clone(&total_hits),
            return_bad_auth_ok: false,
        });
        let ep = tcp
            .bind_and_serve("127.0.0.1:0", stub.clone(), None)
            .await
            .unwrap();
        transports.push(tcp);
        endpoints.push(ep);
        stubs.push(stub);
    }
    for i in 0..9 {
        *stubs[i].next_addr.write() = Some(endpoints[i + 1].as_str().to_owned());
    }

    let bad_tcp = TcpTransport::new();
    let bad_hits = Arc::new(AtomicUsize::new(0));
    let bad_ep = bad_tcp
        .bind_and_serve(
            "127.0.0.1:0",
            Arc::new(RedirectStub {
                next_addr: parking_lot::RwLock::new(None),
                hits: Arc::clone(&bad_hits),
                return_bad_auth_ok: true,
            }),
            None,
        )
        .await
        .unwrap();

    let kv = Arc::new(MemoryEngine::new());
    let shard_only = MetaServer::start(
        MetaServerConfig {
            node_id: 50,
            bind_addr: "127.0.0.1:0".into(),
            host_placement: false,
            placement_endpoints: vec![endpoints[0].clone()],
            shards: vec![HomeShardId(0)],
            background_sweep_interval: Duration::from_secs(3600),
            ..MetaServerConfig::default()
        },
        kv,
    )
    .await
    .unwrap();

    let reg_err = shard_only
        .placement()
        .register_shard_anywhere(
            PlacementRegisterShardReq {
                shard_id: HomeShardId(0),
                endpoints: vec!["127.0.0.1:1".into()],
            },
            1,
        )
        .await
        .expect_err("unauthenticated redirect chain must not succeed");
    let _ = reg_err;
    let hits = total_hits.load(Ordering::Relaxed);
    assert!(
        hits <= 5,
        "redirect chain must stop at 1 seed + MAX_PLACEMENT_REDIRECT_HOPS (4) = 5 hits, got {hits}"
    );
    let cands_after_redirect = shard_only.placement().placement_rpc_candidates();
    assert_eq!(
        cands_after_redirect,
        vec![endpoints[0].clone()],
        "unauthenticated NotLeader hints must not poison remote_leader_hint: {cands_after_redirect:?}"
    );

    // Seed a bogus remote_leader_hint pointing at `bad_ep`, verify invalid-auth Ok clears it.
    shard_only
        .placement()
        .observe_remote_leader(bad_ep.as_str());
    assert!(
        shard_only
            .placement()
            .placement_rpc_candidates()
            .contains(&bad_ep)
    );
    let _ = shard_only
        .placement()
        .register_shard_anywhere(
            PlacementRegisterShardReq {
                shard_id: HomeShardId(0),
                endpoints: vec!["127.0.0.1:1".into()],
            },
            1,
        )
        .await;
    assert!(
        bad_hits.load(Ordering::Relaxed) >= 1,
        "seeded bad_ep should have been dialed"
    );
    assert!(
        !shard_only
            .placement()
            .placement_rpc_candidates()
            .contains(&bad_ep),
        "invalid-auth Ok response must invalidate remote_leader_hint"
    );

    shard_only.shutdown().await;
    bad_tcp.shutdown();
    for tcp in transports {
        tcp.shutdown();
    }
}

/// Cycle 13 regression:
/// 1. `ReserveChunks` promotes to `Sparse` past `MAX_DENSE_RESERVATION_CHUNKS (4096)` before
///    clamping so sequential chunks `4096..=4352` are never dropped from `alloc_map`.
/// 2. `FinishBufferRevoke` with `revoked_flushed > MAX_QUOTA_FILE_SIZE_BYTES` downgrades
///    `WriteBufferMode::Revoking` cleanly instead of wedging the inode.
/// 3. `session_heartbeat_v2` keeps `FencedInodeNotice` aligned with server
///    `crashed_writer_pending_trim`, expanding `truncate` unfences once reserved chunks are
///    charged, and legacy `session_heartbeat` retains its ADR-0014 response layout.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cycle13_reserve_chunks_promotes_past_dense_ceiling_and_finish_revoke_handles_oversized() {
    use std::future::Future;
    use std::pin::Pin;
    use zulufs_common::{
        ChunkAllocMap, FencedInodeNotice, FlushWriteBufferResp, ReportedInodeSize,
        ReserveChunksReq, SessionHeartbeatReq, SetattrReq, TruncateReq, WriteBufferMode,
    };
    use zulufs_meta::namespace::types::{InodeOpenState, encode_ino_key};
    use zulufs_meta::raft_adaptor::MetaRaftResponse;
    use zulufs_transport::{RpcContext, RpcHandler, TcpTransport};

    let srv = start_manual_sweep_meta(&[0], 0, 0).await;
    let s0 = srv.namespace_shard(HomeShardId(0)).unwrap();

    // 1a. Dense { 4096 } -> sequential reserve_chunks(4096) and 4097 promote to Sparse cleanly.
    let ino_full = s0
        .create(CreateReq {
            parent: InodeId::ROOT,
            name: "dense_4096".into(),
            mode: 0o644,
            uid: 0,
            gid: 0,
            session_id: 1301,
            handle_id: 1,
            callback_endpoint: None,
            expected_size: Some(4_096u64 * 64 * 1024 * 1024),
            alloc_view_id: 1,
        })
        .await
        .unwrap()
        .attr
        .inode_id;
    let attr_full = s0
        .getattr(GetattrReq { inode_id: ino_full })
        .await
        .unwrap()
        .attr;
    assert_eq!(
        attr_full.alloc_map,
        ChunkAllocMap::Dense { chunk_count: 4_096 }
    );
    let r4096 = s0
        .reserve_chunks(ReserveChunksReq {
            inode_id: ino_full,
            target_chunk_idx: 4_096,
            sparse: false,
        })
        .await
        .unwrap();
    assert!(
        matches!(r4096.alloc_map, ChunkAllocMap::Sparse(_)),
        "expected Sparse promotion at chunk 4096, got {:?}",
        r4096.alloc_map
    );
    assert!(r4096.alloc_map.is_allocated(4_095));
    assert!(r4096.alloc_map.is_allocated(4_096));

    let r4097 = s0
        .reserve_chunks(ReserveChunksReq {
            inode_id: ino_full,
            target_chunk_idx: 4_097,
            sparse: false,
        })
        .await
        .unwrap();
    assert!(r4097.alloc_map.is_allocated(4_096));
    assert!(r4097.alloc_map.is_allocated(4_097));

    // 1b. Dense { 3900 } -> 4095 stays Dense { 4096 }, then 4096 promotes to Sparse with both set.
    let ino_3900 = s0
        .create(CreateReq {
            parent: InodeId::ROOT,
            name: "dense_3900".into(),
            mode: 0o644,
            uid: 0,
            gid: 0,
            session_id: 1301,
            handle_id: 2,
            callback_endpoint: None,
            expected_size: Some(3_900u64 * 64 * 1024 * 1024),
            alloc_view_id: 1,
        })
        .await
        .unwrap()
        .attr
        .inode_id;
    let r_edge = s0
        .reserve_chunks(ReserveChunksReq {
            inode_id: ino_3900,
            target_chunk_idx: 4_095,
            sparse: false,
        })
        .await
        .unwrap();
    assert_eq!(
        r_edge.alloc_map,
        ChunkAllocMap::Dense { chunk_count: 4_096 }
    );
    let r_cross = s0
        .reserve_chunks(ReserveChunksReq {
            inode_id: ino_3900,
            target_chunk_idx: 4_096,
            sparse: false,
        })
        .await
        .unwrap();
    assert!(matches!(r_cross.alloc_map, ChunkAllocMap::Sparse(_)));
    assert!(r_cross.alloc_map.is_allocated(4_095));
    assert!(r_cross.alloc_map.is_allocated(4_096));

    // Close handles on dense test files before moving to revoke tests.
    for (ino, hid, seq) in [
        (ino_full, 1, r4097.truncate_seq),
        (ino_3900, 2, r_cross.truncate_seq),
    ] {
        s0.close_file(CloseFileReq {
            inode_id: ino,
            session_id: 1301,
            handle_id: hid,
            write: true,
            final_size: Some(0),
            observed_truncate_seq: seq,
        })
        .await
        .unwrap();
    }

    // 2. FinishBufferRevoke with oversized revoked_flushed downgrades Revoking cleanly.
    let oversized = i64::MAX as u64 + 2;
    struct OversizedRevokeStub {
        seq: u32,
        flushed: u64,
    }
    impl RpcHandler for OversizedRevokeStub {
        fn handle_rpc(
            &self,
            _ctx: RpcContext,
            payload: bytes::Bytes,
        ) -> Pin<Box<dyn Future<Output = zulufs_common::Result<bytes::Bytes>> + Send + '_>>
        {
            let flushed_size = self.flushed;
            let observed_truncate_seq = self.seq;
            Box::pin(async move {
                let req: zulufs_common::RevokeWriteBufferReq =
                    zulufs_common::decode_compact(&payload)?;
                let resp = FlushWriteBufferResp {
                    inode_id: req.inode_id,
                    flushed_size,
                    observed_truncate_seq,
                };
                zulufs_common::encode_compact_bytes(&resp)
            })
        }
    }
    let cb_tcp = TcpTransport::new();
    let cb_ep = cb_tcp
        .bind_and_serve(
            "127.0.0.1:0",
            Arc::new(OversizedRevokeStub {
                seq: 0,
                flushed: oversized,
            }),
            None,
        )
        .await
        .unwrap();
    let revoke_ino = s0
        .create(CreateReq {
            parent: InodeId::ROOT,
            name: "oversized_revoke".into(),
            mode: 0o644,
            uid: 0,
            gid: 0,
            session_id: 1302,
            handle_id: 1,
            callback_endpoint: Some(cb_ep.as_str().to_owned()),
            expected_size: None,
            alloc_view_id: 1,
        })
        .await
        .unwrap()
        .attr
        .inode_id;
    let t_err = s0
        .truncate(TruncateReq {
            inode_id: revoke_ino,
            new_size: 0,
        })
        .await
        .expect_err("truncate must reject oversized revoked_flushed");
    assert!(matches!(t_err, ZulufsError::InvalidArgument(_)));
    let open_after_revoke: InodeOpenState = zulufs_common::decode_compact(
        &s0.kv()
            .get(s0.cfs().state_cf, &encode_ino_key(b"O/", revoke_ino))
            .await
            .unwrap()
            .unwrap(),
    )
    .unwrap();
    assert_eq!(
        open_after_revoke.write_mode,
        WriteBufferMode::DirectUnbuffered,
        "oversized FinishBufferRevoke must not leave inode stuck in Revoking"
    );
    assert!(open_after_revoke.crashed_writer_pending_trim);
    // Subsequent truncate(0) succeeds immediately instead of wedging on Revoking.
    s0.truncate(TruncateReq {
        inode_id: revoke_ino,
        new_size: 0,
    })
    .await
    .unwrap();

    // Repeat via Setattr + direct FinishBufferRevoke check.
    let revoke_ino2 = s0
        .create(CreateReq {
            parent: InodeId::ROOT,
            name: "oversized_revoke_setattr".into(),
            mode: 0o644,
            uid: 0,
            gid: 0,
            session_id: 1303,
            handle_id: 1,
            callback_endpoint: Some(cb_ep.as_str().to_owned()),
            expected_size: None,
            alloc_view_id: 1,
        })
        .await
        .unwrap()
        .attr
        .inode_id;
    let s_err = s0
        .setattr(SetattrReq {
            inode_id: revoke_ino2,
            mode: None,
            uid: None,
            gid: None,
            size: Some(0),
            atime_ns: None,
            mtime_ns: None,
        })
        .await
        .expect_err("setattr must reject oversized revoked_flushed");
    assert!(matches!(s_err, ZulufsError::InvalidArgument(_)));
    let open_after_sa: InodeOpenState = zulufs_common::decode_compact(
        &s0.kv()
            .get(s0.cfs().state_cf, &encode_ino_key(b"O/", revoke_ino2))
            .await
            .unwrap()
            .unwrap(),
    )
    .unwrap();
    assert_eq!(open_after_sa.write_mode, WriteBufferMode::DirectUnbuffered);
    s0.setattr(SetattrReq {
        inode_id: revoke_ino2,
        mode: None,
        uid: None,
        gid: None,
        size: Some(0),
        atime_ns: None,
        mtime_ns: None,
    })
    .await
    .unwrap();

    // Also verify skip_over_quota=false still returns InvalidArgument cleanly.
    let seq2 = s0
        .getattr(GetattrReq {
            inode_id: revoke_ino2,
        })
        .await
        .unwrap()
        .attr
        .truncate_seq;
    let wr = s0
        .raft()
        .client_write(MetaRaftRequest {
            proposed_ts_ms: 1_000,
            payload: zulufs_common::encode_compact(&NamespaceCmd::FinishBufferRevoke {
                inode_id: revoke_ino2,
                holder_session: 1303,
                revoked_flushed: Some((oversized, seq2)),
                skip_over_quota: false,
            })
            .unwrap(),
        })
        .await
        .unwrap();
    assert!(matches!(wr.data, MetaRaftResponse::Err(_)));

    // 3. Server-side fencing/unfencing parity across heartbeat_v2, quota raise, and expanding truncate.
    let qdir = s0
        .mkdir(MkdirReq {
            parent: InodeId::ROOT,
            name: "cycle13_qdir".into(),
            mode: 0o755,
            uid: 0,
            gid: 0,
        })
        .await
        .unwrap()
        .attr
        .inode_id;
    let mib = 1024u64 * 1024;
    s0.set_dir_quota(SetDirQuotaReq {
        dir_ino: qdir,
        max_bytes: 64 * mib,
        max_inodes: 16,
    })
    .await
    .unwrap();
    let clean_cb_tcp = TcpTransport::new();
    let clean_cb_ep = clean_cb_tcp
        .bind_and_serve(
            "127.0.0.1:0",
            Arc::new(OversizedRevokeStub { seq: 0, flushed: 0 }),
            None,
        )
        .await
        .unwrap();
    let f_attr = s0
        .create(CreateReq {
            parent: qdir,
            name: "f.bin".into(),
            mode: 0o644,
            uid: 0,
            gid: 0,
            session_id: 1304,
            handle_id: 1,
            callback_endpoint: Some(clean_cb_ep.as_str().to_owned()),
            expected_size: Some(4 * 64 * mib),
            alloc_view_id: 1,
        })
        .await
        .unwrap()
        .attr;
    let f_ino = f_attr.inode_id;
    assert_eq!(f_attr.alloc_map, ChunkAllocMap::Dense { chunk_count: 4 });

    let hb1 = s0
        .session_heartbeat_v2(SessionHeartbeatReq {
            session_id: 1304,
            heartbeat_seq: 1,
            callback_endpoint: None,
            reported_sizes: vec![ReportedInodeSize {
                inode_id: f_ino,
                size: 100 * mib,
                observed_truncate_seq: f_attr.truncate_seq,
            }],
        })
        .await
        .unwrap();
    assert_eq!(
        hb1.fenced_inodes,
        vec![FencedInodeNotice {
            inode_id: f_ino,
            truncate_seq: f_attr.truncate_seq,
        }]
    );

    // Raise quota to 300 MiB and send heartbeat_v2(100 MiB): size commits, but reserved (4 chunks)
    // still exceeds ceil(100 MiB / 64 MiB) = 2, so server keeps crashed_writer_pending_trim=true
    // AND returns FencedInodeNotice so client does not prematurely unfence.
    s0.set_dir_quota(SetDirQuotaReq {
        dir_ino: qdir,
        max_bytes: 300 * mib,
        max_inodes: 16,
    })
    .await
    .unwrap();
    let hb2 = s0
        .session_heartbeat_v2(SessionHeartbeatReq {
            session_id: 1304,
            heartbeat_seq: 2,
            callback_endpoint: None,
            reported_sizes: vec![ReportedInodeSize {
                inode_id: f_ino,
                size: 100 * mib,
                observed_truncate_seq: f_attr.truncate_seq,
            }],
        })
        .await
        .unwrap();
    assert_eq!(
        s0.getattr(GetattrReq { inode_id: f_ino })
            .await
            .unwrap()
            .attr
            .size,
        100 * mib
    );
    assert_eq!(
        hb2.fenced_inodes,
        vec![FencedInodeNotice {
            inode_id: f_ino,
            truncate_seq: f_attr.truncate_seq,
        }],
        "heartbeat_v2 must keep reporting fenced inode while reserved_upper_bound > aligned_chunks_ceil(size)"
    );
    let open_mid: InodeOpenState = zulufs_common::decode_compact(
        &s0.kv()
            .get(s0.cfs().state_cf, &encode_ino_key(b"O/", f_ino))
            .await
            .unwrap()
            .unwrap(),
    )
    .unwrap();
    assert!(open_mid.crashed_writer_pending_trim);

    // Expanding truncate(256 MiB) charges all 4 reserved chunks and clears the fence.
    s0.truncate(TruncateReq {
        inode_id: f_ino,
        new_size: 256 * mib,
    })
    .await
    .unwrap();
    let open_unfenced: InodeOpenState = zulufs_common::decode_compact(
        &s0.kv()
            .get(s0.cfs().state_cf, &encode_ino_key(b"O/", f_ino))
            .await
            .unwrap()
            .unwrap(),
    )
    .unwrap();
    assert!(!open_unfenced.crashed_writer_pending_trim);
    let r_after = s0
        .reserve_chunks(ReserveChunksReq {
            inode_id: f_ino,
            target_chunk_idx: 4,
            sparse: false,
        })
        .await
        .unwrap();
    assert!(r_after.alloc_map.is_allocated(4));

    // Legacy session_heartbeat preserves ADR-0014 single-field SessionHeartbeatResp.
    let legacy = s0
        .session_heartbeat(SessionHeartbeatReq {
            session_id: 1304,
            heartbeat_seq: 42,
            callback_endpoint: None,
            reported_sizes: Vec::new(),
        })
        .await
        .unwrap();
    assert_eq!(legacy.heartbeat_seq, 42);

    clean_cb_tcp.shutdown();
    cb_tcp.shutdown();
    srv.shutdown().await;
}

/// Cycle 14 meta regression:
/// (a) Durable `applied_recall_seq_by_shard` & `last_release_seq_by_shard` fence stale/pruned
///     `ReleaseRecalledQuota` replays even after `b"KRR/"` pruning (`PRRT_kwDOWc4Yj87KefnY`).
/// (b) Wave-based overflow checkpointing retains scan coverage for hardlink groups beyond the
///     checkpoint cap and guarantees termination on all-non-evictable prefixes (`PRRT_kwDOWc4Yj87Kefnd`).
/// (c) `ReserveChunks` detaches orphaned remote `quota_root_ino` when the quota root is deleted.
/// (d) Same-chunk partial-tail fencing refuses to clear `crashed_writer_pending_trim` until
///     `reserved_upper_bound * 64 MiB <= attr.size` (or truncate/close), oversized heartbeat sizes
///     do not fail the batch, and `OpenWrite(trunc=true)` clears a fenced 0-byte 0-reserved inode.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cycle14_recall_seq_fences_pruned_replay_overflow_hardlink_wave_and_reserve_detach() {
    use zulufs_common::{
        ChunkAllocMap, CloseFileReq, CommitWriteBarrierReq, CreateReq, FencedInodeNotice,
        GetDirQuotaReq, GetattrReq, LinkReq, MkdirReq, OpenFileReq, PendingRecalledDelta,
        PreShardDirReq, ReportedInodeSize, ReserveChunksReq, SessionHeartbeatReq, SetDirQuotaReq,
        TruncateReq, UnlinkReq,
    };
    use zulufs_meta::namespace::types::{
        InodeOpenState, NamespaceCmd, QuotaRootLedger, encode_ino_key, encode_ino_key3,
    };
    use zulufs_meta::{MetaRaftRequest, MetaRaftResponse};

    let srv = start_manual_sweep_meta(&[0, 1], 0, 3_600_000).await;
    let s0 = srv.namespace_shard(HomeShardId(0)).unwrap();
    let s1 = srv.namespace_shard(HomeShardId(1)).unwrap();

    // -------------------------------------------------------------------------
    // (a) Recall-sequence fence survives KRR/ pruning.
    // -------------------------------------------------------------------------
    let qrec = s0
        .mkdir(MkdirReq {
            parent: InodeId::ROOT,
            name: "c14_qrec".into(),
            mode: 0o755,
            uid: 0,
            gid: 0,
        })
        .await
        .unwrap()
        .attr
        .inode_id;
    s0.pre_shard_dir(PreShardDirReq {
        dir_ino: qrec,
        shard_ids: vec![HomeShardId(0), HomeShardId(1)],
    })
    .await
    .unwrap();
    s0.set_dir_quota(SetDirQuotaReq {
        dir_ino: qrec,
        max_bytes: 100_000,
        max_inodes: 100,
    })
    .await
    .unwrap();
    let _ = s0.run_outbox_delivery_pass().await.unwrap();

    let s1_rec_file = find_name_for_half("c14_rec_s1", true, 0);
    let rf = s1
        .create(CreateReq {
            parent: qrec,
            name: s1_rec_file,
            mode: 0o644,
            uid: 0,
            gid: 0,
            session_id: 1401,
            handle_id: 1,
            callback_endpoint: None,
            expected_size: None,
            alloc_view_id: 1,
        })
        .await
        .unwrap()
        .attr;
    s1.close_file(CloseFileReq {
        inode_id: rf.inode_id,
        session_id: 1401,
        handle_id: 1,
        write: true,
        final_size: None,
        observed_truncate_seq: rf.truncate_seq,
    })
    .await
    .unwrap();
    s1.truncate(TruncateReq {
        inode_id: rf.inode_id,
        new_size: 4_000,
    })
    .await
    .unwrap();

    // Two recall rounds ensure ACK + KRR/ pruning completes cleanly.
    s0.set_dir_quota(SetDirQuotaReq {
        dir_ino: qrec,
        max_bytes: 100_000,
        max_inodes: 100,
    })
    .await
    .unwrap();
    s0.set_dir_quota(SetDirQuotaReq {
        dir_ino: qrec,
        max_bytes: 100_000,
        max_inodes: 100,
    })
    .await
    .unwrap();
    assert!(
        s0.kv()
            .scan_prefix(s0.cfs().state_cf, b"KRR/")
            .await
            .unwrap()
            .is_empty(),
        "steady-state KRR/ dedup keys must be pruned to 0"
    );
    let ledger_before: QuotaRootLedger = zulufs_common::decode_compact(
        &s0.kv()
            .get(s0.cfs().state_cf, &encode_ino_key3(b"KL/", qrec))
            .await
            .unwrap()
            .unwrap(),
    )
    .unwrap();
    let q_before = s0
        .get_dir_quota(GetDirQuotaReq { dir_ino: qrec })
        .await
        .unwrap()
        .quota
        .unwrap();
    let last_rel = ledger_before
        .last_release_seq_by_shard
        .get(&HomeShardId(1))
        .copied()
        .unwrap_or(0);
    let applied_seq = ledger_before
        .applied_recall_seq_by_shard
        .get(&HomeShardId(1))
        .copied()
        .unwrap_or(0);
    assert!(last_rel > 0, "expected last_release_seq_by_shard > 0");
    assert!(applied_seq > 0, "expected applied_recall_seq_by_shard > 0");

    // Stale response_seq replay must be ignored completely.
    let stale_rid = (1u64 << 47) | 999_001;
    let wr_stale = s0
        .raft()
        .client_write(MetaRaftRequest {
            proposed_ts_ms: 1_000,
            payload: zulufs_common::encode_compact(&NamespaceCmd::ReleaseRecalledQuota {
                recall_id: stale_rid,
                shard_id: HomeShardId(1),
                quota_root_ino: qrec,
                quota_epoch: ledger_before.quota_epoch,
                recalled_bytes: 3_000,
                recalled_inodes: 1,
                flushed_unlimited_bytes: 0,
                flushed_unlimited_inodes: 0,
                uninstalled_grant_ids: Vec::new(),
                pending_recalls: vec![PendingRecalledDelta {
                    recall_id: stale_rid,
                    recalled_bytes: 3_000,
                    recalled_inodes: 1,
                    net_unlimited_bytes: 0,
                    net_unlimited_inodes: 0,
                    refunded_grant_ids: Vec::new(),
                    recall_seq: applied_seq + 5,
                }],
                response_seq: last_rel,
            })
            .unwrap(),
        })
        .await
        .unwrap();
    assert!(matches!(wr_stale.data, MetaRaftResponse::Ok(_)));

    // Newer response_seq carrying an already-applied delta.recall_seq must also be fenced.
    let pruned_rid = (1u64 << 47) | 999_002;
    let wr_pruned = s0
        .raft()
        .client_write(MetaRaftRequest {
            proposed_ts_ms: 1_001,
            payload: zulufs_common::encode_compact(&NamespaceCmd::ReleaseRecalledQuota {
                recall_id: pruned_rid,
                shard_id: HomeShardId(1),
                quota_root_ino: qrec,
                quota_epoch: ledger_before.quota_epoch,
                recalled_bytes: 3_000,
                recalled_inodes: 1,
                flushed_unlimited_bytes: 0,
                flushed_unlimited_inodes: 0,
                uninstalled_grant_ids: Vec::new(),
                pending_recalls: vec![PendingRecalledDelta {
                    recall_id: pruned_rid,
                    recalled_bytes: 3_000,
                    recalled_inodes: 1,
                    net_unlimited_bytes: 0,
                    net_unlimited_inodes: 0,
                    refunded_grant_ids: Vec::new(),
                    recall_seq: applied_seq,
                }],
                response_seq: last_rel + 10,
            })
            .unwrap(),
        })
        .await
        .unwrap();
    assert!(matches!(wr_pruned.data, MetaRaftResponse::Ok(_)));

    let q_after = s0
        .get_dir_quota(GetDirQuotaReq { dir_ino: qrec })
        .await
        .unwrap()
        .quota
        .unwrap();
    let ledger_after: QuotaRootLedger = zulufs_common::decode_compact(
        &s0.kv()
            .get(s0.cfs().state_cf, &encode_ino_key3(b"KL/", qrec))
            .await
            .unwrap()
            .unwrap(),
    )
    .unwrap();
    assert_eq!(q_after.used_bytes, q_before.used_bytes);
    assert_eq!(q_after.used_inodes, q_before.used_inodes);
    assert_eq!(
        ledger_after.grants_by_shard.get(&HomeShardId(1)),
        ledger_before.grants_by_shard.get(&HomeShardId(1))
    );

    // -------------------------------------------------------------------------
    // (b) Wave-based overflow hardlink checkpointing.
    // -------------------------------------------------------------------------
    let qwave = s0
        .mkdir(MkdirReq {
            parent: InodeId::ROOT,
            name: "c14_qwave".into(),
            mode: 0o755,
            uid: 0,
            gid: 0,
        })
        .await
        .unwrap()
        .attr
        .inode_id;
    s0.pre_shard_dir(PreShardDirReq {
        dir_ino: qwave,
        shard_ids: vec![HomeShardId(0), HomeShardId(1)],
    })
    .await
    .unwrap();
    s0.set_dir_quota(SetDirQuotaReq {
        dir_ino: qwave,
        max_bytes: 60_000,
        max_inodes: 1_000,
    })
    .await
    .unwrap();
    let _ = s0.run_outbox_delivery_pass().await.unwrap();
    let live_hold_name = find_name_for_half("c14_live_hold", false, 0);
    let live_hold = s0
        .mkdir(MkdirReq {
            parent: qwave,
            name: live_hold_name,
            mode: 0o755,
            uid: 0,
            gid: 0,
        })
        .await
        .unwrap()
        .attr
        .inode_id;

    // Helper closure-style macro for creating a 1 KiB non-evictable hardlink pair.
    let mut h_names = Vec::new();
    for idx in 0..6usize {
        let name = find_name_for_half("c14_hl", false, idx as u32);
        let f = s0
            .create(CreateReq {
                parent: qwave,
                name: name.clone(),
                mode: 0o644,
                uid: 0,
                gid: 0,
                session_id: 1402,
                handle_id: idx as u64 + 1,
                callback_endpoint: None,
                expected_size: None,
                alloc_view_id: 1,
            })
            .await
            .unwrap()
            .attr;
        s0.close_file(CloseFileReq {
            inode_id: f.inode_id,
            session_id: 1402,
            handle_id: idx as u64 + 1,
            write: true,
            final_size: None,
            observed_truncate_seq: f.truncate_seq,
        })
        .await
        .unwrap();
        s0.truncate(TruncateReq {
            inode_id: f.inode_id,
            new_size: 1_000,
        })
        .await
        .unwrap();
        s0.link(LinkReq {
            inode_id: f.inode_id,
            new_parent: live_hold,
            new_name: format!("keep_{idx}"),
        })
        .await
        .unwrap();
        h_names.push(name);
    }

    // Evictable cross-shard hardlink E (40 KiB): link1 on Shard 0, link2 on Shard 1.
    let e_s0_name = find_name_for_half("c14_ev0", false, 0);
    let e_s1_name = find_name_for_half("c14_ev1", true, 0);
    let e_attr = s0
        .create(CreateReq {
            parent: qwave,
            name: e_s0_name.clone(),
            mode: 0o644,
            uid: 0,
            gid: 0,
            session_id: 1403,
            handle_id: 1,
            callback_endpoint: None,
            expected_size: None,
            alloc_view_id: 1,
        })
        .await
        .unwrap()
        .attr;
    s0.close_file(CloseFileReq {
        inode_id: e_attr.inode_id,
        session_id: 1403,
        handle_id: 1,
        write: true,
        final_size: None,
        observed_truncate_seq: e_attr.truncate_seq,
    })
    .await
    .unwrap();
    s0.truncate(TruncateReq {
        inode_id: e_attr.inode_id,
        new_size: 40_000,
    })
    .await
    .unwrap();
    s1.link(LinkReq {
        inode_id: e_attr.inode_id,
        new_parent: qwave,
        new_name: e_s1_name.clone(),
    })
    .await
    .unwrap();

    // Unlink order with monotonic timestamps: H0, H1, H2, E.link1, H3, H4, H5, E.link2.
    for name in &h_names[0..3] {
        s0.unlink(UnlinkReq {
            parent: qwave,
            name: name.clone(),
        })
        .await
        .unwrap();
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
    s0.unlink(UnlinkReq {
        parent: qwave,
        name: e_s0_name,
    })
    .await
    .unwrap();
    tokio::time::sleep(Duration::from_millis(2)).await;
    for name in &h_names[3..6] {
        s0.unlink(UnlinkReq {
            parent: qwave,
            name: name.clone(),
        })
        .await
        .unwrap();
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
    s1.unlink(UnlinkReq {
        parent: qwave,
        name: e_s1_name,
    })
    .await
    .unwrap();
    let _ = s1.run_outbox_delivery_pass().await.unwrap();

    let wave_new_name = find_name_for_half("c14_trigger", false, 0);
    let wave_new = s0
        .create(CreateReq {
            parent: qwave,
            name: wave_new_name,
            mode: 0o644,
            uid: 0,
            gid: 0,
            session_id: 1404,
            handle_id: 1,
            callback_endpoint: None,
            expected_size: None,
            alloc_view_id: 1,
        })
        .await
        .unwrap()
        .attr;
    s0.close_file(CloseFileReq {
        inode_id: wave_new.inode_id,
        session_id: 1404,
        handle_id: 1,
        write: true,
        final_size: None,
        observed_truncate_seq: wave_new.truncate_seq,
    })
    .await
    .unwrap();

    s0.set_quota_trash_scan_item_budget(4);
    s0.set_quota_trash_checkpoint_hardlink_cap_for_test(2);
    s0.truncate(TruncateReq {
        inode_id: wave_new.inode_id,
        new_size: 20_000,
    })
    .await
    .expect("wave-based overflow checkpointing must evict cross-shard hardlink E past cap");
    assert!(
        s0.list_trash()
            .await
            .unwrap()
            .items
            .iter()
            .all(|t| t.inode_id != e_attr.inode_id)
            && s1
                .list_trash()
                .await
                .unwrap()
                .items
                .iter()
                .all(|t| t.inode_id != e_attr.inode_id),
        "both links of E must be evicted across Wave 1 -> Wave 2"
    );

    // All-non-evictable >cap prefix must terminate cleanly with QuotaExceeded.
    let ex_err = s0
        .truncate(TruncateReq {
            inode_id: wave_new.inode_id,
            new_size: 60_000,
        })
        .await
        .expect_err("all-non-evictable >cap prefix must return EDQUOT cleanly");
    assert!(matches!(ex_err, ZulufsError::QuotaExceeded(_)));
    s0.set_quota_trash_scan_item_budget(8_192);
    s0.set_quota_trash_checkpoint_hardlink_cap_for_test(65_536);

    // -------------------------------------------------------------------------
    // (c) ReserveChunks detaches orphaned remote quota_root_ino.
    // -------------------------------------------------------------------------
    let mib = 1024u64 * 1024;
    let qdel = s0
        .mkdir(MkdirReq {
            parent: InodeId::ROOT,
            name: "c14_qdel".into(),
            mode: 0o755,
            uid: 0,
            gid: 0,
        })
        .await
        .unwrap()
        .attr
        .inode_id;
    s0.pre_shard_dir(PreShardDirReq {
        dir_ino: qdel,
        shard_ids: vec![HomeShardId(0), HomeShardId(1)],
    })
    .await
    .unwrap();
    s0.set_dir_quota(SetDirQuotaReq {
        dir_ino: qdel,
        max_bytes: 64 * mib - 1,
        max_inodes: 16,
    })
    .await
    .unwrap();
    let _ = s0.run_outbox_delivery_pass().await.unwrap();

    let f_del_name = find_name_for_half("c14_rdel", true, 0);
    let f_del = s1
        .create(CreateReq {
            parent: qdel,
            name: f_del_name,
            mode: 0o644,
            uid: 0,
            gid: 0,
            session_id: 1405,
            handle_id: 1,
            callback_endpoint: None,
            expected_size: None,
            alloc_view_id: 1,
        })
        .await
        .unwrap()
        .attr;
    assert_eq!(f_del.quota_root_ino, Some(qdel));

    // Simulate quota root deleted on Shard 0.
    s0.kv()
        .delete(s0.cfs().state_cf, &encode_ino_key(b"K/", qdel))
        .await
        .unwrap();
    s0.kv()
        .delete(s0.cfs().state_cf, &encode_ino_key(b"I/", qdel))
        .await
        .unwrap();

    let r_del = s1
        .reserve_chunks(ReserveChunksReq {
            inode_id: f_del.inode_id,
            target_chunk_idx: 1,
            sparse: false,
        })
        .await
        .expect("ReserveChunks must detach deleted remote quota root and succeed");
    assert!(r_del.alloc_map.is_allocated(1));
    assert!(
        s1.getattr(GetattrReq {
            inode_id: f_del.inode_id,
        })
        .await
        .unwrap()
        .attr
        .quota_root_ino
        .is_none(),
        "ReserveChunks must clear orphaned quota_root_ino"
    );

    // -------------------------------------------------------------------------
    // (d) Same-chunk partial-tail fencing, oversized heartbeat, and OpenWrite(trunc=true).
    // -------------------------------------------------------------------------
    let qtail = s0
        .mkdir(MkdirReq {
            parent: InodeId::ROOT,
            name: "c14_qtail".into(),
            mode: 0o755,
            uid: 0,
            gid: 0,
        })
        .await
        .unwrap()
        .attr
        .inode_id;
    s0.set_dir_quota(SetDirQuotaReq {
        dir_ino: qtail,
        max_bytes: 32 * mib,
        max_inodes: 16,
    })
    .await
    .unwrap();
    use std::future::Future;
    use std::pin::Pin;
    use zulufs_common::FlushWriteBufferResp;
    use zulufs_transport::{RpcContext, RpcHandler, TcpTransport};
    let cb_tcp14 = TcpTransport::new();
    let cb_ep14 = cb_tcp14
        .bind_and_serve("127.0.0.1:0", Arc::new(CleanRevokeStub14), None)
        .await
        .unwrap();
    struct CleanRevokeStub14;
    impl RpcHandler for CleanRevokeStub14 {
        fn handle_rpc(
            &self,
            _ctx: RpcContext,
            payload: bytes::Bytes,
        ) -> Pin<Box<dyn Future<Output = zulufs_common::Result<bytes::Bytes>> + Send + '_>>
        {
            Box::pin(async move {
                let req: zulufs_common::RevokeWriteBufferReq =
                    zulufs_common::decode_compact(&payload)?;
                let resp = FlushWriteBufferResp {
                    inode_id: req.inode_id,
                    flushed_size: 0,
                    observed_truncate_seq: 0,
                };
                zulufs_common::encode_compact_bytes(&resp)
            })
        }
    }
    let ftail = s0
        .create(CreateReq {
            parent: qtail,
            name: "partial_tail.bin".into(),
            mode: 0o644,
            uid: 0,
            gid: 0,
            session_id: 1406,
            handle_id: 1,
            callback_endpoint: Some(cb_ep14.as_str().to_owned()),
            expected_size: Some(64 * mib),
            alloc_view_id: 1,
        })
        .await
        .unwrap()
        .attr;
    let ft_ino = ftail.inode_id;
    assert_eq!(ftail.alloc_map, ChunkAllocMap::Dense { chunk_count: 1 });
    let ft_seq = s0
        .truncate(TruncateReq {
            inode_id: ft_ino,
            new_size: 4_096,
        })
        .await
        .unwrap()
        .truncate_seq;

    let hb_over = s0
        .session_heartbeat_v2(SessionHeartbeatReq {
            session_id: 1406,
            heartbeat_seq: 1,
            callback_endpoint: None,
            reported_sizes: vec![ReportedInodeSize {
                inode_id: ft_ino,
                size: 50 * mib,
                observed_truncate_seq: ft_seq,
            }],
        })
        .await
        .unwrap();
    assert_eq!(
        hb_over.fenced_inodes,
        vec![FencedInodeNotice {
            inode_id: ft_ino,
            truncate_seq: ft_seq,
        }]
    );

    // Same-chunk heartbeat(4 KiB) & commit_write_barrier(4 KiB) keep fence set.
    let hb_same4 = s0
        .session_heartbeat_v2(SessionHeartbeatReq {
            session_id: 1406,
            heartbeat_seq: 2,
            callback_endpoint: None,
            reported_sizes: vec![ReportedInodeSize {
                inode_id: ft_ino,
                size: 4_096,
                observed_truncate_seq: ft_seq,
            }],
        })
        .await
        .unwrap();
    assert_eq!(hb_same4.fenced_inodes.len(), 1);
    let _ = s0
        .commit_write_barrier(CommitWriteBarrierReq {
            inode_id: ft_ino,
            session_id: 1406,
            min_size: 4_096,
            observed_truncate_seq: ft_seq,
        })
        .await
        .unwrap();
    let open_after_4k: InodeOpenState = zulufs_common::decode_compact(
        &s0.kv()
            .get(s0.cfs().state_cf, &encode_ino_key(b"O/", ft_ino))
            .await
            .unwrap()
            .unwrap(),
    )
    .unwrap();
    assert!(open_after_4k.crashed_writer_pending_trim);

    // Advancing to 8 KiB (< 64 MiB chunk) via heartbeat or barrier still keeps fence set.
    s0.set_dir_quota(SetDirQuotaReq {
        dir_ino: qtail,
        max_bytes: 40 * mib,
        max_inodes: 16,
    })
    .await
    .unwrap();
    let hb_same8 = s0
        .session_heartbeat_v2(SessionHeartbeatReq {
            session_id: 1406,
            heartbeat_seq: 3,
            callback_endpoint: None,
            reported_sizes: vec![ReportedInodeSize {
                inode_id: ft_ino,
                size: 8_192,
                observed_truncate_seq: ft_seq,
            }],
        })
        .await
        .unwrap();
    assert_eq!(hb_same8.fenced_inodes.len(), 1);
    let _ = s0
        .commit_write_barrier(CommitWriteBarrierReq {
            inode_id: ft_ino,
            session_id: 1406,
            min_size: 8_192,
            observed_truncate_seq: ft_seq,
        })
        .await
        .unwrap();
    let open_after_8k: InodeOpenState = zulufs_common::decode_compact(
        &s0.kv()
            .get(s0.cfs().state_cf, &encode_ino_key(b"O/", ft_ino))
            .await
            .unwrap()
            .unwrap(),
    )
    .unwrap();
    assert!(
        open_after_8k.crashed_writer_pending_trim,
        "same-chunk advance to 8 KiB must keep crashed_writer_pending_trim until full chunk or trim"
    );

    // Oversized reported size does not abort the heartbeat batch.
    let hb_huge = s0
        .session_heartbeat_v2(SessionHeartbeatReq {
            session_id: 1406,
            heartbeat_seq: 4,
            callback_endpoint: None,
            reported_sizes: vec![ReportedInodeSize {
                inode_id: ft_ino,
                size: i64::MAX as u64 + 2,
                observed_truncate_seq: ft_seq,
            }],
        })
        .await
        .expect("oversized heartbeat size must not fail entire SessionHeartbeatV2 batch");
    assert_eq!(hb_huge.fenced_inodes.len(), 1);

    // Closing the last writer schedules TruncateBoundaryChunk (`pending_zero_offset == Some(8192)`).
    s0.close_file(CloseFileReq {
        inode_id: ft_ino,
        session_id: 1406,
        handle_id: 1,
        write: true,
        final_size: None,
        observed_truncate_seq: ft_seq,
    })
    .await
    .unwrap();
    // Closing the last writer advances truncate_seq and schedules TruncateBoundaryChunk
    // preserving min(prev_pz = 4096, attr.size = 8192) == Some(4096).
    let ga_closed = s0
        .getattr(GetattrReq { inode_id: ft_ino })
        .await
        .unwrap()
        .attr;
    assert!(
        ga_closed.truncate_seq > ft_seq,
        "CloseFile on fenced partial-tail inode must advance truncate_seq to schedule tail trim"
    );
    assert_eq!(ga_closed.pending_zero_offset, Some(4_096));

    // OpenWrite(trunc=true) clears crashed_writer_pending_trim on a 0-byte 0-reserved inode.
    let fzero = s0
        .create(CreateReq {
            parent: qtail,
            name: "fzero.bin".into(),
            mode: 0o644,
            uid: 0,
            gid: 0,
            session_id: 1407,
            handle_id: 1,
            callback_endpoint: None,
            expected_size: None,
            alloc_view_id: 1,
        })
        .await
        .unwrap()
        .attr;
    let fz_ino = fzero.inode_id;
    let mut fz_open: InodeOpenState = zulufs_common::decode_compact(
        &s0.kv()
            .get(s0.cfs().state_cf, &encode_ino_key(b"O/", fz_ino))
            .await
            .unwrap()
            .unwrap(),
    )
    .unwrap();
    fz_open.crashed_writer_pending_trim = true;
    s0.kv()
        .put(
            s0.cfs().state_cf,
            &encode_ino_key(b"O/", fz_ino),
            &zulufs_common::encode_compact(&fz_open).unwrap(),
        )
        .await
        .unwrap();
    s0.open_file(OpenFileReq {
        inode_id: fz_ino,
        session_id: 1407,
        handle_id: 2,
        write: true,
        trunc: true,
        callback_endpoint: None,
        expected_size: None,
    })
    .await
    .unwrap();
    let fz_open_after: InodeOpenState = zulufs_common::decode_compact(
        &s0.kv()
            .get(s0.cfs().state_cf, &encode_ino_key(b"O/", fz_ino))
            .await
            .unwrap()
            .unwrap(),
    )
    .unwrap();
    assert!(
        !fz_open_after.crashed_writer_pending_trim,
        "OpenWrite(trunc=true) must clear crashed_writer_pending_trim even at size=0, reserved=0"
    );

    cb_tcp14.shutdown();
    srv.shutdown().await;
}

/// Cycle 14 security regression (`PRRT_kwDOWc4Yj87Keqtd`, `ADR-0015`):
/// 1. Unauthenticated `NsPruneOutboxDedup` and `NsApplyOutboxOp` frames are rejected with `PermissionDenied`.
/// 2. `NsPruneOutboxDedup` signed with `OperatorAdmin` role or wrong `ClusterNode` secret is rejected.
/// 3. Replaying a valid `ClusterNode`-signed `NsPruneOutboxDedup` frame (same nonce) is rejected.
/// 4. Authenticated `NsPruneOutboxDedup` with `u64::MAX` watermarks is rejected with `InvalidArgument`.
/// 5. Authenticated `NsPruneOutboxDedup` with `MAX_SCOPED_OP_SEQ` is clamped strictly to receiver-observed
///    `(max_seen_outbox_seq, max_seen_saga_seq)`, so subsequent cross-shard `link()` (`IncrementNlink`)
///    still executes (`nlink == 2`) and unlinking the original preserves the surviving link (`nlink == 1`).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cycle14_cluster_node_auth_and_outbox_watermark_bounds_security_regression() {
    use bytes::Bytes;
    use zulufs_common::{
        ChainEpoch, ChunkVersion, ControlAuthRole, CreateReq, CrossShardOutboxItem,
        CrossShardOutboxOp, GetattrReq, LinkReq, MkdirReq, OutboxAckWatermark, PreShardDirReq,
        PruneOutboxDedupReq, RpcOpCode, UnlinkReq, WIRE_FLAG_HAS_AUTH_ENVELOPE, WIRE_FLAG_MUTATING,
        WireFrameHeader, ZulufsError, current_wall_ms, random_auth_nonce,
        seal_authenticated_payload_with_nonce,
    };
    use zulufs_transport::TcpTransport;

    const MAX_SCOPED_OP_SEQ: u64 = 0x0000_7FFF_FFFF_FFFF;

    let srv = start_manual_sweep_meta(&[0, 1], 0, 0).await;
    let s0 = srv.namespace_shard(HomeShardId(0)).unwrap();
    let s1 = srv.namespace_shard(HomeShardId(1)).unwrap();
    let ep = srv.endpoint().clone();
    let node_secret = srv.auth_config().node_secret;
    let admin_secret = srv.auth_config().admin_secret;
    let raw_tcp = TcpTransport::new();

    let send_raw = |op: RpcOpCode, target_shard: HomeShardId, flags: u32, payload: Bytes| {
        let raw_tcp = Arc::clone(&raw_tcp);
        let ep = ep.clone();
        async move {
            let hdr = WireFrameHeader::new(
                op as u16,
                flags | WIRE_FLAG_MUTATING,
                raw_tcp.next_request_id(),
                ChainEpoch(0),
                ChunkVersion::ZERO,
                payload.len() as u32,
                0,
            )
            .with_target_shard(target_shard);
            raw_tcp
                .call_rpc_frame(&ep, hdr, payload, Duration::from_secs(5))
                .await
        }
    };

    // 1. Unauthenticated NsPruneOutboxDedup with u64::MAX is rejected and leaves VW/ empty.
    let huge_prune = zulufs_common::encode_compact(&PruneOutboxDedupReq {
        watermark: OutboxAckWatermark {
            sender_shard: HomeShardId(1),
            acked_outbox_seq: u64::MAX,
            acked_saga_seq: u64::MAX,
        },
    })
    .unwrap();
    let err_unauth = send_raw(
        RpcOpCode::NsPruneOutboxDedup,
        HomeShardId(0),
        0,
        Bytes::from(huge_prune.clone()),
    )
    .await
    .expect_err("unauthenticated NsPruneOutboxDedup must be rejected");
    assert!(matches!(err_unauth, ZulufsError::PermissionDenied(_)));
    assert!(
        s0.kv()
            .get(
                s0.cfs().state_cf,
                &encode_shard_watermark_key(HomeShardId(1)),
            )
            .await
            .unwrap()
            .is_none()
    );

    // 2. OperatorAdmin role and wrong ClusterNode secret are rejected.
    let admin_env = seal_authenticated_payload_with_nonce(
        ControlAuthRole::OperatorAdmin,
        &admin_secret,
        RpcOpCode::NsPruneOutboxDedup as u16,
        current_wall_ms(),
        random_auth_nonce(),
        &huge_prune,
    );
    let err_admin = send_raw(
        RpcOpCode::NsPruneOutboxDedup,
        HomeShardId(0),
        WIRE_FLAG_HAS_AUTH_ENVELOPE,
        Bytes::from(admin_env),
    )
    .await
    .expect_err("OperatorAdmin must be rejected for NsPruneOutboxDedup");
    assert!(matches!(err_admin, ZulufsError::PermissionDenied(_)));

    let wrong_secret = [0xABu8; 32];
    let wrong_env = seal_authenticated_payload_with_nonce(
        ControlAuthRole::ClusterNode,
        &wrong_secret,
        RpcOpCode::NsPruneOutboxDedup as u16,
        current_wall_ms(),
        random_auth_nonce(),
        &huge_prune,
    );
    let err_wrong = send_raw(
        RpcOpCode::NsPruneOutboxDedup,
        HomeShardId(0),
        WIRE_FLAG_HAS_AUTH_ENVELOPE,
        Bytes::from(wrong_env),
    )
    .await
    .expect_err("wrong ClusterNode secret must be rejected for NsPruneOutboxDedup");
    assert!(matches!(err_wrong, ZulufsError::PermissionDenied(_)));

    // 3. Replaying a valid ClusterNode-signed NsPruneOutboxDedup frame is rejected.
    let bounded_prune = zulufs_common::encode_compact(&PruneOutboxDedupReq {
        watermark: OutboxAckWatermark {
            sender_shard: HomeShardId(1),
            acked_outbox_seq: MAX_SCOPED_OP_SEQ,
            acked_saga_seq: MAX_SCOPED_OP_SEQ,
        },
    })
    .unwrap();
    let replay_nonce = random_auth_nonce();
    let valid_env = Bytes::from(seal_authenticated_payload_with_nonce(
        ControlAuthRole::ClusterNode,
        &node_secret,
        RpcOpCode::NsPruneOutboxDedup as u16,
        current_wall_ms(),
        replay_nonce,
        &bounded_prune,
    ));
    let _ = send_raw(
        RpcOpCode::NsPruneOutboxDedup,
        HomeShardId(0),
        WIRE_FLAG_HAS_AUTH_ENVELOPE,
        valid_env.clone(),
    )
    .await
    .expect("valid ClusterNode-signed NsPruneOutboxDedup must succeed");
    let err_replay = send_raw(
        RpcOpCode::NsPruneOutboxDedup,
        HomeShardId(0),
        WIRE_FLAG_HAS_AUTH_ENVELOPE,
        valid_env,
    )
    .await
    .expect_err("replayed ClusterNode auth nonce must be rejected");
    assert!(matches!(err_replay, ZulufsError::PermissionDenied(_)));

    // 4. Unauthenticated NsApplyOutboxOp carrying u64::MAX watermark is rejected.
    let spoof_outbox = zulufs_common::encode_compact(&ApplyOutboxOpReq {
        item: CrossShardOutboxItem {
            op_id: (1u64 << 48) | 1,
            target_shard: HomeShardId(0),
            op: CrossShardOutboxOp::DecrementNlink {
                inode_id: InodeId::ROOT,
                quota_root_ino: None,
            },
        },
        sender_acked_watermark: Some(OutboxAckWatermark {
            sender_shard: HomeShardId(1),
            acked_outbox_seq: u64::MAX,
            acked_saga_seq: u64::MAX,
        }),
    })
    .unwrap();
    let err_outbox = send_raw(
        RpcOpCode::NsApplyOutboxOp,
        HomeShardId(0),
        0,
        Bytes::from(spoof_outbox),
    )
    .await
    .expect_err("unauthenticated NsApplyOutboxOp must be rejected");
    assert!(matches!(err_outbox, ZulufsError::PermissionDenied(_)));

    // 5. Authenticated NsPruneOutboxDedup with u64::MAX is rejected with InvalidArgument.
    let huge_signed = seal_authenticated_payload_with_nonce(
        ControlAuthRole::ClusterNode,
        &node_secret,
        RpcOpCode::NsPruneOutboxDedup as u16,
        current_wall_ms(),
        random_auth_nonce(),
        &huge_prune,
    );
    let err_huge = send_raw(
        RpcOpCode::NsPruneOutboxDedup,
        HomeShardId(0),
        WIRE_FLAG_HAS_AUTH_ENVELOPE,
        Bytes::from(huge_signed),
    )
    .await
    .expect_err("u64::MAX outbox watermark must be rejected even with ClusterNode auth");
    assert!(matches!(err_huge, ZulufsError::InvalidArgument(_)));

    // 6. Verify step 3's MAX_SCOPED_OP_SEQ prune was clamped to max_seen=(0, 0), so a subsequent
    //    cross-shard hard link still executes IncrementNlink (nlink == 2) and survives unlink!
    assert!(
        s0.kv()
            .get(
                s0.cfs().state_cf,
                &encode_shard_watermark_key(HomeShardId(1)),
            )
            .await
            .unwrap()
            .is_none(),
        "MAX_SCOPED_OP_SEQ prune before any seen ops must not advance VW/"
    );
    let sdir = s0
        .mkdir(MkdirReq {
            parent: InodeId::ROOT,
            name: "c14_sec_dir".into(),
            mode: 0o755,
            uid: 0,
            gid: 0,
        })
        .await
        .unwrap()
        .attr
        .inode_id;
    s0.pre_shard_dir(PreShardDirReq {
        dir_ino: sdir,
        shard_ids: vec![HomeShardId(0), HomeShardId(1)],
    })
    .await
    .unwrap();
    let _ = s0.run_outbox_delivery_pass().await.unwrap();

    let src_name = find_name_for_half("c14_sec_src", false, 0);
    let lnk_name = find_name_for_half("c14_sec_lnk", true, 0);
    let src = s0
        .create(CreateReq {
            parent: sdir,
            name: src_name.clone(),
            mode: 0o644,
            uid: 0,
            gid: 0,
            session_id: 1410,
            handle_id: 1,
            callback_endpoint: None,
            expected_size: None,
            alloc_view_id: 1,
        })
        .await
        .unwrap()
        .attr;
    s0.close_file(CloseFileReq {
        inode_id: src.inode_id,
        session_id: 1410,
        handle_id: 1,
        write: true,
        final_size: None,
        observed_truncate_seq: src.truncate_seq,
    })
    .await
    .unwrap();
    s1.link(LinkReq {
        inode_id: src.inode_id,
        new_parent: sdir,
        new_name: lnk_name,
    })
    .await
    .unwrap();
    let _ = s1.run_outbox_delivery_pass().await.unwrap();
    assert_eq!(
        s0.getattr(GetattrReq {
            inode_id: src.inode_id,
        })
        .await
        .unwrap()
        .attr
        .nlink,
        2,
        "cross-shard IncrementNlink must execute instead of being skipped by spoofed/clamped watermark"
    );
    s0.unlink(UnlinkReq {
        parent: sdir,
        name: src_name,
    })
    .await
    .unwrap();
    assert_eq!(
        s0.getattr(GetattrReq {
            inode_id: src.inode_id,
        })
        .await
        .unwrap()
        .attr
        .nlink,
        1,
        "unlinking original name must leave hard-linked inode live with nlink == 1"
    );

    raw_tcp.shutdown();
    srv.shutdown().await;
}
