//! Integration tests for Issue #14:
//! - `W` core-pinned single-threaded slice workers owning `V = 16` virtual slices `M:1` without
//!   cross-core `SliceState` lock contention.
//! - `1x` partitioned `AlignedBufferPool` Super-Region registration across `W` per-worker
//!   Linux `io_uring` `FixedBuffers` reactors.
//! - Fail-fast `ZulufsError::UringUnavailable` diagnostics without silent degradation to
//!   `PortableIoDriver`, unless explicit `IoDriverMode::Portable` is requested.
//! - Resizing `--workers` across restarts (`4 -> 2 -> 8 -> 1`) recovering all `V = 16` slices
//!   with zero data migration (`ADR-0010`).

use std::collections::{HashMap, HashSet};
use std::hash::{Hash, Hasher};
use std::sync::Arc;

use tempfile::tempdir;
use zulufs_common::{ChainEpoch, ChainId, ChunkId, ChunkVersion, InodeId, SliceId, ZulufsError};
use zulufs_io::{BufClass, HopChannel};
#[cfg(all(target_os = "linux", feature = "linux-uring"))]
use zulufs_io::{BufferPoolConfig, ChannelQuotas};
use zulufs_kv::MemoryEngine;
use zulufs_storage::{
    ActiveIoBackend, DurableWriteReq, IoDriverMode, ReadRangeReq, StorageTarget,
    StorageTargetConfig,
};

fn current_thread_hash() -> u64 {
    let mut hasher = std::collections::hash_map::DefaultHasher::new();
    std::thread::current().id().hash(&mut hasher);
    hasher.finish()
}

/// Finds one `ChunkId` deterministically routing to each virtual slice `0..virtual_slices`.
fn chunk_ids_covering_all_slices(virtual_slices: u8) -> Vec<(SliceId, ChunkId)> {
    let mut found: HashMap<u8, ChunkId> = HashMap::new();
    for ino in 1u64..100_000 {
        let cid = ChunkId::new(InodeId::from_raw(ino), 0);
        let sid = cid.virtual_slice(virtual_slices).0;
        found.entry(sid).or_insert(cid);
        if found.len() == usize::from(virtual_slices) {
            break;
        }
    }
    assert_eq!(found.len(), usize::from(virtual_slices));
    (0..virtual_slices)
        .map(|s| (SliceId(s), found[&s]))
        .collect()
}

#[tokio::test]
async fn pinned_slice_workers_own_virtual_slices_m_to_1_exclusively() {
    let dir = tempdir().expect("tempdir");
    let mut cfg = StorageTargetConfig::miniaturized_for_test(dir.path());
    cfg.virtual_slices = 16;
    cfg.workers = 4;
    cfg.io_driver_mode = IoDriverMode::Portable;

    let target = Arc::new(
        StorageTarget::open_with_kv_configured(cfg, Arc::new(MemoryEngine::new()))
            .await
            .expect("open target with 4 pinned workers"),
    );

    assert_eq!(target.io_backend(), ActiveIoBackend::Portable);
    assert_eq!(target.total_registered_memlock_bytes(), 0);

    // Verify worker_infos() reports exact disjoint M:1 partitioning across W = 4 workers.
    let infos = target.worker_infos();
    assert_eq!(infos.len(), 4);
    let mut seen_slices = HashSet::new();
    for (w, info) in infos.iter().enumerate() {
        assert_eq!(info.worker_id, w);
        assert_eq!(info.owned_slices.len(), 4);
        for &sid in &info.owned_slices {
            assert_eq!(usize::from(sid.0) % 4, w);
            assert!(seen_slices.insert(sid));
        }
    }
    assert_eq!(seen_slices.len(), 16);

    // Probe every slice's live execution OS thread:
    // - All slices with `slice_id % 4 == w` MUST run on the EXACT same dedicated worker OS thread.
    // - Distinct workers MUST run on 4 distinct OS threads, none equal to the caller thread.
    let caller_tid = current_thread_hash();
    let mut thread_by_worker: HashMap<usize, u64> = HashMap::new();
    for s in 0..16u8 {
        let sid = SliceId(s);
        let own = target
            .probe_slice_worker_ownership(sid)
            .await
            .expect("probe slice ownership");
        let expected_w = usize::from(s) % 4;
        assert_eq!(own.slice_id, sid);
        assert_eq!(own.worker_id, expected_w);
        assert_eq!(own.thread_worker_id, expected_w);
        assert_ne!(
            own.thread_id_hash, caller_tid,
            "slice work must execute on dedicated pinned worker thread, not caller thread"
        );
        if let Some(&prev_tid) = thread_by_worker.get(&expected_w) {
            assert_eq!(
                prev_tid, own.thread_id_hash,
                "all M:1 slices on worker {expected_w} must share one dedicated OS thread"
            );
        } else {
            thread_by_worker.insert(expected_w, own.thread_id_hash);
        }
    }
    let unique_worker_threads: HashSet<u64> = thread_by_worker.values().copied().collect();
    assert_eq!(
        unique_worker_threads.len(),
        4,
        "4 workers must execute on 4 distinct OS threads"
    );

    // Concurrent writes & reads across all 16 virtual slices fan out cleanly by `slice_id % W`.
    let pairs = chunk_ids_covering_all_slices(16);
    let mut join_set = tokio::task::JoinSet::new();
    for (sid, cid) in pairs.clone() {
        let t = Arc::clone(&target);
        join_set.spawn(async move {
            let payload = vec![sid.0.wrapping_add(0x30); 80_000];
            t.write_durable(DurableWriteReq::new(cid, ChainEpoch(1), 0, payload.clone()))
                .await
                .expect("concurrent write");
            let rd = t
                .read_range(ReadRangeReq {
                    chunk_id: cid,
                    offset: 0,
                    len: payload.len() as u32,
                })
                .await
                .expect("concurrent read");
            assert_eq!(&rd.data[..], &payload[..]);
        });
    }
    while let Some(res) = join_set.join_next().await {
        res.expect("slice task join");
    }

    let report = target
        .verify_bitmaps_online()
        .await
        .expect("verify bitmaps");
    assert!(
        report.is_consistent(),
        "bitmap mismatches: {:?}",
        report.mismatches
    );
    assert_eq!(report.chunks_checked, 16);

    // Concurrent liveness probe advances all 4 workers.
    let before = target.worker_progress_tickets();
    let after = target.probe_workers_liveness().await;
    assert_eq!(before.len(), 4);
    assert_eq!(after.len(), 4);
    for w in 0..4 {
        assert!(
            after[w] > before[w],
            "worker {w} liveness ticket did not advance"
        );
    }
}

#[tokio::test]
async fn workers_resize_across_restarts_preserves_all_16_virtual_slices_zero_migration() {
    let dir = tempdir().expect("tempdir");
    let pairs = chunk_ids_covering_all_slices(16);

    // 1. Write 16 chunks (covering all V = 16 virtual slices) under W = 4 workers.
    {
        let mut cfg = StorageTargetConfig::miniaturized_for_test(dir.path());
        cfg.virtual_slices = 16;
        cfg.workers = 4;
        cfg.sync_wal = true;
        cfg.sync_data_on_write = true;
        cfg.io_driver_mode = IoDriverMode::Portable;

        let target = StorageTarget::open_rocksdb(cfg).await.expect("open w=4");
        for (sid, cid) in &pairs {
            // Mix TinyKV (even slices) and SubSlot256K (odd slices) across all 16 slices.
            let len = if sid.0 % 2 == 0 { 4_096 } else { 80_000 };
            let data = vec![sid.0.wrapping_add(0x41); len];
            target
                .write_durable(DurableWriteReq::new(*cid, ChainEpoch(7), 0, data))
                .await
                .expect("write initial chunk");
        }
        assert!(
            target
                .verify_bitmaps_online()
                .await
                .unwrap()
                .is_consistent()
        );
    }

    // 2. Restart across W = 2, W = 8, and W = 1 with ZERO data migration.
    for workers in [2usize, 8, 1] {
        let mut cfg = StorageTargetConfig::miniaturized_for_test(dir.path());
        cfg.virtual_slices = 16;
        cfg.workers = workers;
        cfg.sync_wal = true;
        cfg.io_driver_mode = IoDriverMode::Portable;

        let reopened = StorageTarget::open_rocksdb(cfg)
            .await
            .expect("reopen after worker resize");

        let mut unique_threads = HashSet::new();
        for s in 0..16u8 {
            let sid = SliceId(s);
            assert_eq!(reopened.worker_for_slice(sid), usize::from(s) % workers);
            let own = reopened
                .probe_slice_worker_ownership(sid)
                .await
                .expect("probe ownership");
            assert_eq!(own.worker_id, usize::from(s) % workers);
            unique_threads.insert(own.thread_id_hash);
        }
        assert_eq!(unique_threads.len(), workers);

        let verify = reopened
            .verify_bitmaps_online()
            .await
            .expect("verify bitmaps");
        assert!(
            verify.is_consistent(),
            "mismatches at W={workers}: {:?}",
            verify.mismatches
        );
        assert_eq!(verify.chunks_checked, 16);

        for (sid, cid) in &pairs {
            let len = if sid.0 % 2 == 0 { 4_096 } else { 80_000 };
            let expected = vec![sid.0.wrapping_add(0x41); len];
            let rd = reopened
                .read_range(ReadRangeReq {
                    chunk_id: *cid,
                    offset: 0,
                    len: len as u32,
                })
                .await
                .expect("read recovered chunk");
            assert_eq!(&rd.data[..], &expected[..]);
        }
    }
}

#[tokio::test]
async fn explicit_linux_uring_mode_fails_fast_without_silent_downgrade_when_unavailable() {
    let dir = tempdir().expect("tempdir");
    let mut cfg = StorageTargetConfig::miniaturized_for_test(dir.path());
    cfg.virtual_slices = 8;
    cfg.workers = 2;
    cfg.io_driver_mode = IoDriverMode::LinuxUring;

    #[cfg(not(all(target_os = "linux", feature = "linux-uring")))]
    {
        let err = match StorageTarget::open_with_kv_configured(cfg, Arc::new(MemoryEngine::new()))
            .await
        {
            Ok(_) => {
                panic!("LinuxUring mode must fail fast without silently degrading to Portable")
            }
            Err(err) => err,
        };
        let msg = err.to_string();
        assert!(
            matches!(err, ZulufsError::UringUnavailable(_)),
            "expected UringUnavailable, got {err:?}"
        );
        assert!(
            msg.contains("--portable-io"),
            "diagnostic should suggest explicit --portable-io fallback: {msg}"
        );
    }

    #[cfg(all(target_os = "linux", feature = "linux-uring"))]
    {
        // Keep total pool small (4 MiB across 2 workers -> 2 MiB/ring, 4 MiB 1x total) so the
        // test works even under default 8 MiB RLIMIT_MEMLOCK on unprivileged Linux runners.
        cfg.buffer_pool_config = BufferPoolConfig {
            super_region_bytes: 4 * 1024 * 1024,
            super_region_count: 1,
            num_cores: 2,
            quotas: Some(ChannelQuotas {
                client_hop1_pages: 1,
                chain_hop2_pages: 0,
                tail_hop3_pages: 0,
                read_staging_pages: 1,
                admin_bg_pages: 0,
            }),
        };
        // Avoid false failures on Linux containers whose `/tmp` is `tmpfs` (rejecting `O_DIRECT`).
        let probe_path = dir.path().join(".odirect_probe");
        let odirect_ok = zulufs_io::DirectFile::open_segment(&probe_path, 4096, true).is_ok();
        let _ = std::fs::remove_file(&probe_path);
        cfg.direct_io = odirect_ok;

        match StorageTarget::open_with_kv_configured(cfg, Arc::new(MemoryEngine::new())).await {
            Ok(target) => {
                assert_eq!(target.io_backend(), ActiveIoBackend::LinuxUringFixedBuffers);
                assert_eq!(
                    target.total_registered_memlock_bytes(),
                    target.pool().total_bytes(),
                    "total registered memlock across W workers must stay exact 1x pool size"
                );
                let infos = target.worker_infos();
                assert_eq!(infos.len(), 2);
                for info in &infos {
                    assert_eq!(info.io_backend, ActiveIoBackend::LinuxUringFixedBuffers);
                    assert_eq!(info.registered_memlock_bytes, 2 * 1024 * 1024);
                    assert_eq!(info.registered_iovec_count, 1);
                }

                // Exercise real per-worker io_uring FixedBuffers durable write + read roundtrip
                // across BOTH disjoint worker rings (worker 0 and worker 1).
                let pairs = chunk_ids_covering_all_slices(8);
                let (sid_w0, cid_w0) = pairs[0]; // slice 0 -> worker 0
                let (sid_w1, cid_w1) = pairs[1]; // slice 1 -> worker 1
                assert_eq!(target.worker_for_slice(sid_w0), 0);
                assert_eq!(target.worker_for_slice(sid_w1), 1);
                assert_eq!(
                    target.pool_for_slice(sid_w0).unwrap().bound_partition(),
                    Some(0)
                );
                assert_eq!(
                    target.pool_for_slice(sid_w1).unwrap().bound_partition(),
                    Some(1)
                );

                for (tag, cid) in [(0x7Eu8, cid_w0), (0x53u8, cid_w1)] {
                    let payload = vec![tag; 80_000];
                    target
                        .write_durable(DurableWriteReq::new(cid, ChainEpoch(1), 0, payload.clone()))
                        .await
                        .expect("uring write_durable");
                    let rd = target
                        .read_range(ReadRangeReq {
                            chunk_id: cid,
                            offset: 0,
                            len: payload.len() as u32,
                        })
                        .await
                        .expect("uring read_range");
                    assert_eq!(&rd.data[..], &payload[..]);
                }
            }
            Err(ZulufsError::UringUnavailable(msg)) => {
                // Container seccomp or RLIMIT_MEMLOCK blocked io_uring -> MUST have failed fast
                // with an actionable diagnostic rather than silently falling back to Portable!
                assert!(
                    msg.contains("RLIMIT_MEMLOCK")
                        || msg.contains("CAP_IPC_LOCK")
                        || msg.contains("seccomp"),
                    "expected actionable io_uring diagnostic, got: {msg}"
                );
                assert!(msg.contains("--portable-io"));
            }
            Err(other) => panic!("unexpected error in LinuxUring mode: {other:?}"),
        }
    }
}

#[tokio::test]
async fn workers_exceeding_virtual_slices_pass_liveness_and_dispatch_cancel_safety() {
    let dir = tempdir().expect("tempdir");
    let mut cfg = StorageTargetConfig::miniaturized_for_test(dir.path());
    cfg.virtual_slices = 4;
    cfg.workers = 6; // W > V: workers 4 and 5 own 0 virtual slices!
    cfg.io_driver_mode = IoDriverMode::Portable;

    let target = Arc::new(
        StorageTarget::open_with_kv_configured(cfg, Arc::new(MemoryEngine::new()))
            .await
            .expect("open target with W > V"),
    );

    // Every worker (including idle slice-less workers 4 and 5) MUST advance its liveness ticket
    // so PlacementGroup never falsely self-fences a healthy node with W > V.
    let before = target.worker_progress_tickets();
    let after = target.probe_workers_liveness().await;
    assert_eq!(before.len(), 6);
    assert_eq!(after.len(), 6);
    for w in 0..6 {
        assert!(
            after[w] > before[w],
            "worker {w} (owned_slices={}) liveness ticket did not advance",
            target.worker_infos()[w].owned_slices.len()
        );
    }

    // Verify `pool_for_slice` returns the partition-scoped handle matching the owning worker.
    for s in 0..4u8 {
        let sid = SliceId(s);
        let p = target.pool_for_slice(sid).expect("pool_for_slice");
        assert_eq!(p.bound_partition(), Some(usize::from(s)));
    }

    // Cancellation safety: drop caller futures awaiting `write_durable` mid-flight and verify
    // the owning worker's LocalAsyncMutex remains unlocked, consistent, and responsive.
    let pairs = chunk_ids_covering_all_slices(4);
    let (sid, cid) = pairs[0];
    // Find a second distinct chunk routing to the exact same virtual slice `sid`.
    let cid_same_slice = (100_000u64..200_000)
        .map(|ino| ChunkId::new(InodeId::from_raw(ino), 0))
        .find(|c| c.virtual_slice(4) == sid && *c != cid)
        .expect("find second chunk on same slice");

    let payload_a = vec![0xAAu8; 96_000];
    let fut = target.write_durable(DurableWriteReq::new(
        cid,
        ChainEpoch(1),
        0,
        payload_a.clone(),
    ));
    drop(fut); // Dropped before polling.

    let t_clone = Arc::clone(&target);
    let payload_b = vec![0xBBu8; 96_000];
    let handle = tokio::spawn(async move {
        let _ = t_clone
            .write_durable(DurableWriteReq::new(cid, ChainEpoch(1), 0, payload_b))
            .await;
    });
    tokio::task::yield_now().await;
    handle.abort();
    let _ = handle.await;

    // Subsequent write + read on the exact same slice must succeed without deadlock or corruption.
    let payload_final = vec![0xCCu8; 96_000];
    target
        .write_durable(DurableWriteReq::new(
            cid_same_slice,
            ChainEpoch(2),
            0,
            payload_final.clone(),
        ))
        .await
        .expect("post-cancel write on same slice must succeed without deadlock");
    let rd = target
        .read_range(ReadRangeReq {
            chunk_id: cid_same_slice,
            offset: 0,
            len: payload_final.len() as u32,
        })
        .await
        .expect("post-cancel read must succeed");
    assert_eq!(&rd.data[..], &payload_final[..]);

    let verify = target
        .verify_bitmaps_online()
        .await
        .expect("verify bitmaps");
    assert!(
        verify.is_consistent(),
        "bitmap mismatches after cancelled dispatch: {:?}",
        verify.mismatches
    );
}

#[tokio::test]
async fn post_restart_admin_bg_repair_snapshot_truncate_and_foreground_non_starvation() {
    let dir = tempdir().expect("tempdir");
    let pairs = chunk_ids_covering_all_slices(16);
    let (sid_a, cid_sub) = pairs[0]; // worker 0
    // Pick two additional chunks routing to the exact same slice `sid_a` (worker 0).
    let mut same_slice_iter = (100_000u64..200_000)
        .map(|ino| ChunkId::new(InodeId::from_raw(ino), 0))
        .filter(|c| c.virtual_slice(16) == sid_a && *c != cid_sub);
    let cid_med = same_slice_iter
        .next()
        .expect("find second chunk on slice 0");
    let cid_tiny = same_slice_iter.next().expect("find third chunk on slice 0");
    let (sid_fg, cid_fg) = pairs[1]; // worker 1

    let make_cfg = || {
        let mut cfg = StorageTargetConfig::miniaturized_for_test(dir.path());
        cfg.virtual_slices = 16;
        cfg.workers = 4; // Default W = 4 -> 8 pages/worker -> pq.admin_bg_pages == 1!
        cfg.sync_wal = true;
        cfg.sync_data_on_write = true;
        cfg.io_driver_mode = IoDriverMode::Portable;
        cfg
    };

    let init_tiny = vec![0x19u8; 16_000];
    let init_sub = vec![0x21u8; 80_000];
    let init_med = vec![0x34u8; 3 * 1024 * 1024];
    let init_fg = vec![0x56u8; 96_000];

    let (tiny_ver, sub_ver, med_ver) = {
        let target = StorageTarget::open_rocksdb(make_cfg())
            .await
            .expect("open initial W=4 target");
        let r_tiny = target
            .write_durable(DurableWriteReq::new(
                cid_tiny,
                ChainEpoch(1),
                0,
                init_tiny.clone(),
            ))
            .await
            .expect("seed TinyKv");
        let r_sub = target
            .write_durable(DurableWriteReq::new(
                cid_sub,
                ChainEpoch(1),
                0,
                init_sub.clone(),
            ))
            .await
            .expect("seed SubSlot256K");
        let r_med = target
            .write_durable(DurableWriteReq::new(
                cid_med,
                ChainEpoch(1),
                0,
                init_med.clone(),
            ))
            .await
            .expect("seed Medium2M");
        target
            .write_durable(DurableWriteReq::new(
                cid_fg,
                ChainEpoch(1),
                0,
                init_fg.clone(),
            ))
            .await
            .expect("seed foreground chunk");
        (r_tiny.version, r_sub.version, r_med.version)
    };

    // 1. Restart W = 4 (`state.segments` empty!) and run `repair_chunk_in_place_scoped`
    //    (which uses `HopChannel::AdminBg` with `pq.admin_bg_pages == 1`) on existing segments.
    {
        let reopened = StorageTarget::open_rocksdb(make_cfg())
            .await
            .expect("reopen for repair");
        assert!(
            reopened
                .repair_chunk_in_place_scoped(ChainId(0), cid_sub, sub_ver, &init_sub)
                .await
                .expect("post-restart AdminBg repair SubSlot256K must not exhaust admin_bg")
        );
        assert!(
            reopened
                .repair_chunk_in_place_scoped(ChainId(0), cid_med, med_ver, &init_med)
                .await
                .expect("post-restart AdminBg repair Medium2M must not exhaust admin_bg")
        );
    }

    // 2. Restart W = 4 again and run `install_full_chunk_snapshot_scoped(..., HopChannel::AdminBg)`
    //    on existing segments for both `SubSlot256K` and `Medium2M`.
    let snap_sub = vec![0x71u8; 100_000];
    let snap_med = vec![0x82u8; 2_500_000];
    {
        let reopened = StorageTarget::open_rocksdb(make_cfg())
            .await
            .expect("reopen for snapshot install");
        reopened
            .install_full_chunk_snapshot_scoped(
                ChainId(0),
                cid_sub,
                ChunkVersion::new(ChainEpoch(2), zulufs_common::SliceSeq(10)),
                1,
                &snap_sub,
                HopChannel::AdminBg,
            )
            .await
            .expect("post-restart AdminBg snapshot SubSlot256K must succeed");
        reopened
            .install_full_chunk_snapshot_scoped(
                ChainId(0),
                cid_med,
                ChunkVersion::new(ChainEpoch(2), zulufs_common::SliceSeq(11)),
                1,
                &snap_med,
                HopChannel::AdminBg,
            )
            .await
            .expect("post-restart AdminBg snapshot Medium2M must succeed");
    }

    // 3. Restart W = 4 again and run unaligned `apply_truncate_in_batch` strictly on
    //    `HopChannel::AdminBg` (`pq.admin_bg_pages == 1`) via staged dirty truncate + commit
    //    on existing segments across ALL three arms (`TinyKv`, `SubSlot256K`, and `Medium2M`).
    {
        let reopened = StorageTarget::open_rocksdb(make_cfg())
            .await
            .expect("reopen for AdminBg truncate");
        let v_tiny_trunc = ChunkVersion::new(ChainEpoch(3), zulufs_common::SliceSeq(20));
        reopened
            .stage_dirty_truncate_scoped(ChainId(0), cid_tiny, v_tiny_trunc, tiny_ver, 5_123, 2, 0)
            .await
            .expect("stage dirty truncate TinyKv");
        reopened
            .commit_clean_up_to_scoped(ChainId(0), cid_tiny, v_tiny_trunc, HopChannel::AdminBg)
            .await
            .expect("post-restart AdminBg truncate TinyKv must not exhaust admin_bg");

        let v_sub_prev = ChunkVersion::new(ChainEpoch(2), zulufs_common::SliceSeq(10));
        let v_sub_trunc = ChunkVersion::new(ChainEpoch(3), zulufs_common::SliceSeq(21));
        reopened
            .stage_dirty_truncate_scoped(ChainId(0), cid_sub, v_sub_trunc, v_sub_prev, 50_123, 2, 0)
            .await
            .expect("stage dirty truncate SubSlot256K");
        reopened
            .commit_clean_up_to_scoped(ChainId(0), cid_sub, v_sub_trunc, HopChannel::AdminBg)
            .await
            .expect("post-restart AdminBg truncate SubSlot256K must not exhaust admin_bg");

        let v_med_prev = ChunkVersion::new(ChainEpoch(2), zulufs_common::SliceSeq(11));
        let v_med_trunc = ChunkVersion::new(ChainEpoch(3), zulufs_common::SliceSeq(22));
        reopened
            .stage_dirty_truncate_scoped(
                ChainId(0),
                cid_med,
                v_med_trunc,
                v_med_prev,
                2_100_123,
                2,
                0,
            )
            .await
            .expect("stage dirty truncate Medium2M");
        reopened
            .commit_clean_up_to_scoped(ChainId(0), cid_med, v_med_trunc, HopChannel::AdminBg)
            .await
            .expect("post-restart AdminBg truncate Medium2M must not exhaust admin_bg");

        let rd_tiny = reopened
            .read_range(ReadRangeReq {
                chunk_id: cid_tiny,
                offset: 0,
                len: 5_123,
            })
            .await
            .expect("read truncated TinyKv");
        assert_eq!(&rd_tiny.data[..], &init_tiny[..5_123]);

        let rd_sub = reopened
            .read_range(ReadRangeReq {
                chunk_id: cid_sub,
                offset: 0,
                len: 50_123,
            })
            .await
            .expect("read truncated SubSlot256K");
        assert_eq!(&rd_sub.data[..], &snap_sub[..50_123]);

        let rd_med = reopened
            .read_range(ReadRangeReq {
                chunk_id: cid_med,
                offset: 0,
                len: 2_100_123,
            })
            .await
            .expect("read truncated Medium2M");
        assert_eq!(&rd_med.data[..], &snap_med[..2_100_123]);
    }

    // 4. Restart W = 4 again, saturate worker 1's single `AdminBg` page, and verify foreground
    //    `ReadStaging` / `ClientHop1` lazy segment opens are NEVER starved by `AdminBg` pressure.
    {
        let reopened = StorageTarget::open_rocksdb(make_cfg())
            .await
            .expect("reopen for foreground non-starvation check");
        let w1_pool = reopened.pool_for_slice(sid_fg).expect("worker 1 pool");
        let _held_admin = w1_pool
            .alloc(HopChannel::AdminBg, BufClass::Size2M)
            .expect("occupy worker 1's sole AdminBg page");
        assert!(
            matches!(
                w1_pool.alloc(HopChannel::AdminBg, BufClass::Size2M),
                Err(ZulufsError::BufferPoolExhausted {
                    channel: "admin_bg"
                })
            ),
            "worker 1 AdminBg quota must be saturated before foreground lazy segment open"
        );

        let rd_fg = reopened
            .read_range(ReadRangeReq {
                chunk_id: cid_fg,
                offset: 0,
                len: init_fg.len() as u32,
            })
            .await
            .expect("foreground ReadStaging lazy open must not starve when AdminBg is saturated");
        assert_eq!(&rd_fg.data[..], &init_fg[..]);

        let fg_overwrite = vec![0x9Au8; 96_000];
        reopened
            .write_durable(DurableWriteReq::new(
                cid_fg,
                ChainEpoch(4),
                0,
                fg_overwrite.clone(),
            ))
            .await
            .expect("foreground ClientHop1 write must not starve when AdminBg is saturated");
        drop(_held_admin);

        let verify = reopened
            .verify_bitmaps_online()
            .await
            .expect("verify bitmaps");
        assert!(
            verify.is_consistent(),
            "bitmap mismatches: {:?}",
            verify.mismatches
        );
    }
}

#[tokio::test]
async fn single_page_cow_hydration_and_per_partition_channel_isolation_across_worker_counts() {
    // Part A: W = 4 `AdminBg` (`pq.admin_bg_pages == 1`, exact `4b. TailSyncing` learner path)
    // partial CoW hydration for BOTH cross-`BufClass` `SubSlot256K` growth and `Medium2M`.
    {
        let dir = tempdir().expect("tempdir w=4");
        let mut cfg = StorageTargetConfig::miniaturized_for_test(dir.path());
        cfg.virtual_slices = 16;
        cfg.workers = 4;
        cfg.io_driver_mode = IoDriverMode::Portable;

        let target = StorageTarget::open_with_kv_configured(cfg, Arc::new(MemoryEngine::new()))
            .await
            .expect("open W=4 target");

        let cid_sub = ChunkId::new(InodeId::from_raw(701), 0);
        // v=1: 16 KiB TinyKV -> v=2: promotes to SubSlot256K (`Size16K` class, 16 KiB on disk).
        let v1_bytes = vec![0x11u8; 16_000];
        let mut req1 = DurableWriteReq::new(cid_sub, ChainEpoch(1), 0, v1_bytes.clone());
        req1.hop_channel = HopChannel::AdminBg;
        target.write_durable(req1).await.expect("v=1 TinyKV write");

        let v2_bytes = vec![0x22u8; 16_000];
        let mut req2 = DurableWriteReq::new(cid_sub, ChainEpoch(1), 0, v2_bytes.clone());
        req2.hop_channel = HopChannel::AdminBg;
        target
            .write_durable(req2)
            .await
            .expect("v=2 SubSlot256K promotion");

        // v=3: Cross-BufClass SubSlot256K growth (`16 KiB` Size16K -> `100 KiB` Size256K) on
        // `HopChannel::AdminBg` (1 page quota) — must hydrate existing 16 KiB directly into `buf`!
        let v3_tail = vec![0x33u8; 40_000];
        let mut req3 = DurableWriteReq::new(cid_sub, ChainEpoch(1), 60_000, v3_tail.clone());
        req3.hop_channel = HopChannel::AdminBg;
        target
            .write_durable(req3)
            .await
            .expect("W=4 AdminBg cross-class SubSlot256K CoW must fit in 1 base page");

        let rd_sub = target
            .read_range(ReadRangeReq {
                chunk_id: cid_sub,
                offset: 0,
                len: 100_000,
            })
            .await
            .expect("read cross-class SubSlot256K");
        assert_eq!(&rd_sub.data[..16_000], &v2_bytes[..]);
        assert!(rd_sub.data[16_000..60_000].iter().all(|&b| b == 0));
        assert_eq!(&rd_sub.data[60_000..100_000], &v3_tail[..]);

        // Medium2M partial CoW overwrite on `HopChannel::AdminBg` (1 page quota).
        let cid_med = ChunkId::new(InodeId::from_raw(702), 0);
        let mut expected_med = vec![0x44u8; 2_600_000];
        let mut m1 = DurableWriteReq::new(cid_med, ChainEpoch(1), 0, expected_med.clone());
        m1.hop_channel = HopChannel::AdminBg;
        target
            .write_durable(m1)
            .await
            .expect("W=4 AdminBg initial Medium2M write");

        let patch0 = vec![0x55u8; 8_192];
        let mut m2 = DurableWriteReq::new(cid_med, ChainEpoch(1), 4_096, patch0.clone());
        m2.hop_channel = HopChannel::AdminBg;
        target
            .write_durable(m2)
            .await
            .expect("W=4 AdminBg Medium2M sb0 partial CoW must fit in 1 base page");
        expected_med[4_096..4_096 + 8_192].copy_from_slice(&patch0);

        let sb1_off = 2 * 1024 * 1024 + 4_096;
        let patch1 = vec![0x66u8; 8_192];
        let mut m3 = DurableWriteReq::new(cid_med, ChainEpoch(1), sb1_off as u32, patch1.clone());
        m3.hop_channel = HopChannel::AdminBg;
        target
            .write_durable(m3)
            .await
            .expect("W=4 AdminBg Medium2M sb1 partial CoW must fit in 1 base page");
        expected_med[sb1_off..sb1_off + 8_192].copy_from_slice(&patch1);

        let rd_med = target
            .read_range(ReadRangeReq {
                chunk_id: cid_med,
                offset: 0,
                len: expected_med.len() as u32,
            })
            .await
            .expect("read Medium2M after AdminBg partial CoW");
        assert_eq!(&rd_med.data[..], &expected_med[..]);
    }

    // Part B: Scaled worker counts (`W = 6` and `W = 8`) auto-size default buffer pools so
    // partial CoW succeeds AND per-partition CRAQ `HopChannel` isolation stays active at `W = 8`.
    for workers in [6usize, 8] {
        let dir = tempdir().expect("tempdir scaled");
        let mut cfg = StorageTargetConfig::miniaturized_for_test(dir.path());
        cfg.virtual_slices = 16;
        cfg.workers = workers;
        cfg.io_driver_mode = IoDriverMode::Portable;

        let target = StorageTarget::open_with_kv_configured(cfg, Arc::new(MemoryEngine::new()))
            .await
            .expect("open scaled target");
        assert_eq!(target.pool().partition_count(), workers);

        let cid = ChunkId::new(InodeId::from_raw(800 + workers as u64), 0);
        let base = vec![0x77u8; 2_500_000];
        target
            .write_durable(DurableWriteReq::new(cid, ChainEpoch(1), 0, base.clone()))
            .await
            .expect("scaled initial Medium2M write");
        let patch = vec![0x88u8; 16_384];
        target
            .write_durable(DurableWriteReq::new(
                cid,
                ChainEpoch(1),
                8_192,
                patch.clone(),
            ))
            .await
            .expect("scaled partial CoW write");

        let rd = target
            .read_range(ReadRangeReq {
                chunk_id: cid,
                offset: 0,
                len: 32_768,
            })
            .await
            .expect("read scaled partial CoW");
        assert_eq!(&rd.data[..8_192], &base[..8_192]);
        assert_eq!(&rd.data[8_192..8_192 + 16_384], &patch[..]);
        assert_eq!(
            &rd.data[8_192 + 16_384..32_768],
            &base[8_192 + 16_384..32_768]
        );

        if workers == 8 {
            let p0 = target.pool_for_slice(SliceId(0)).expect("worker 0 pool");
            let p1 = target.pool_for_slice(SliceId(1)).expect("worker 1 pool");
            let p0_pages = p0.partition_bytes(0).expect("p0 bytes") / zulufs_io::BASE_PAGE_BYTES;
            assert!(
                p0_pages >= 6,
                "W=8 default pool auto-sizing must give each worker >= 6 pages, got {p0_pages}"
            );

            // Exhaust `ClientHop1` on worker 0's partition and verify:
            // 1. Per-partition quota caps `ClientHop1` strictly below `p0_pages` (`>= 2` pages).
            // 2. `ChainHop2`, `TailHop3`, `ReadStaging`, and `AdminBg` on worker 0 remain unstarved.
            // 3. Worker 1's `ClientHop1` remains unstarved.
            let mut held_hop1 = Vec::new();
            loop {
                match p0.alloc(HopChannel::ClientHop1, BufClass::Size2M) {
                    Ok(buf) => held_hop1.push(buf),
                    Err(ZulufsError::BufferPoolExhausted {
                        channel: "client_hop1",
                    }) => break,
                    Err(other) => panic!("unexpected error draining ClientHop1: {other:?}"),
                }
            }
            assert!(
                held_hop1.len() >= 2 && held_hop1.len() < p0_pages,
                "expected active per-partition ClientHop1 quota in 2..{p0_pages}, got {}",
                held_hop1.len()
            );

            let _h2 = p0
                .alloc(HopChannel::ChainHop2, BufClass::Size2M)
                .expect("ChainHop2 isolated from ClientHop1 exhaustion on W=8");
            let _h3 = p0
                .alloc(HopChannel::TailHop3, BufClass::Size2M)
                .expect("TailHop3 isolated from ClientHop1 exhaustion on W=8");
            let _rd = p0
                .alloc(HopChannel::ReadStaging, BufClass::Size2M)
                .expect("ReadStaging isolated from ClientHop1 exhaustion on W=8");
            let _bg = p0
                .alloc(HopChannel::AdminBg, BufClass::Size2M)
                .expect("AdminBg isolated from ClientHop1 exhaustion on W=8");
            let _w1_h1 = p1
                .alloc(HopChannel::ClientHop1, BufClass::Size2M)
                .expect("worker 1 ClientHop1 isolated from worker 0");
        }
    }

    // Part C: Invalid `super_region_count == 0` must still be rejected rather than silently
    // overwritten by default pool auto-sizing.
    {
        let dir = tempdir().expect("tempdir invalid pool");
        let mut cfg = StorageTargetConfig::miniaturized_for_test(dir.path());
        cfg.workers = 4;
        cfg.io_driver_mode = IoDriverMode::Portable;
        cfg.buffer_pool_config.super_region_count = 0;
        let err = match StorageTarget::open_with_kv_configured(cfg, Arc::new(MemoryEngine::new()))
            .await
        {
            Ok(_) => panic!("super_region_count == 0 must fail validation"),
            Err(err) => err,
        };
        assert!(
            matches!(err, ZulufsError::InvalidArgument(_)),
            "expected InvalidArgument for super_region_count == 0, got {err:?}"
        );
    }
}
