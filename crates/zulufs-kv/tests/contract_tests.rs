//! Shared parametric contract test suite executing identically against both
//! [`MemoryEngine`] and [`RocksDbEngine`], plus RocksDB-specific fast-path, cold-SST pool,
//! crash-reopen, and SST-ingest verification tests.

use std::collections::{BTreeMap, BTreeSet};
use std::future::Future;
use std::io::Cursor;
use std::pin::pin;
use std::sync::Arc;
use std::task::{Context, Poll, Waker};
use std::time::Instant;

use bytes::Bytes;
use parking_lot::RwLock;
use roaring::RoaringTreemap;
use tempfile::TempDir;
use zulufs_common::{
    ChunkId, DirCursor, DirEntry, FileType, HomeShardId, InodeId, SegmentRole, ZulufsError,
    dir_name_hash16,
};
use zulufs_kv::{
    CHUNK_STRIPE_KEY_TAG, CfOptions, DEFAULT_MERGE_CHECKPOINT_INTERVAL, DirIndexStore, KvEngine,
    KvWriteBatch, MemoryEngine, PurgedInodeCompactionFilter, PurgedInodeDelta, RmwOp,
    RocksDbConfig, RocksDbEngine, SliceSegMeta, SliceSegMetaDelta, SnapshotStreamDecoder,
    decode_purged_inode_bitmap, encode_chunk_stripe_key, encode_snapshot_stream,
};

fn noop_context() -> Context<'static> {
    Context::from_waker(Waker::noop())
}

fn make_dentry(shard: u16, seq: u64, file_type: FileType, name: impl Into<Bytes>) -> DirEntry {
    DirEntry {
        inode_id: InodeId::new(HomeShardId(shard), seq).expect("ino"),
        file_type,
        name: name.into(),
    }
}

// ============================================================================
// Parametric contract test helpers (run identically on MemoryEngine & RocksDbEngine)
// ============================================================================

async fn contract_dynamic_cf_lifecycle<E: KvEngine>(engine: &E) {
    let cf_meta = engine
        .create_cf("chunk_meta", CfOptions::point_meta())
        .await
        .expect("create chunk_meta");
    let cf_tiny = engine
        .create_cf("tiny_kv", CfOptions::isolated_payload())
        .await
        .expect("create tiny_kv");
    let cf_ephem = engine
        .create_cf("ephemeral_meta", CfOptions::ephemeral())
        .await
        .expect("create ephemeral_meta");

    assert_eq!(engine.open_cf("chunk_meta"), Some(cf_meta));
    assert_eq!(engine.open_cf("tiny_kv"), Some(cf_tiny));
    assert_eq!(engine.open_cf("ephemeral_meta"), Some(cf_ephem));
    assert_eq!(engine.open_cf("nonexistent"), None);

    // Idempotent create_cf with identical CfOptions returns the same CfId.
    let cf_meta_again = engine
        .create_cf("chunk_meta", CfOptions::point_meta())
        .await
        .expect("idempotent create_cf");
    assert_eq!(cf_meta_again, cf_meta);

    // Mismatched CfOptions must fail.
    let err = engine
        .create_cf("chunk_meta", CfOptions::dir_index())
        .await
        .expect_err("mismatched options must error");
    assert!(matches!(err, ZulufsError::InvalidArgument(_)));

    // Rate limit validation.
    engine
        .set_compaction_rate_limit_bytes_per_sec(64 * 1024 * 1024)
        .expect("set valid rate limit");
    assert!(matches!(
        engine.set_compaction_rate_limit_bytes_per_sec(-1),
        Err(ZulufsError::InvalidArgument(_))
    ));

    let seq_before = engine.latest_sequence_number();
    engine.put(cf_meta, b"k1", b"v1").await.expect("put meta");
    engine
        .put(cf_tiny, b"t1", b"payload")
        .await
        .expect("put tiny");
    engine
        .put(cf_ephem, b"e1", b"soft_state")
        .await
        .expect("put ephem");
    assert!(engine.latest_sequence_number() > seq_before);

    assert_eq!(
        engine.get(cf_ephem, b"e1").await.expect("get ephem"),
        Some(Bytes::from_static(b"soft_state"))
    );

    // O(1) truncate_cf clears ONLY target CF and completes quickly.
    for i in 0u32..200 {
        engine
            .put(cf_tiny, format!("tiny_{i:04}").as_bytes(), &[0xAB; 256])
            .await
            .expect("seed tiny");
    }
    let trunc_start = Instant::now();
    engine.truncate_cf(cf_tiny).await.expect("truncate tiny_kv");
    let trunc_elapsed = trunc_start.elapsed();
    // Allow generous margin for parallel APFS fsync contention during multi-threaded `cargo test`.
    assert!(
        trunc_elapsed.as_millis() < 1000,
        "truncate_cf unexpectedly slow: {trunc_elapsed:?}"
    );
    assert_eq!(
        engine
            .get(cf_tiny, b"t1")
            .await
            .expect("get tiny after truncate"),
        None
    );
    assert_eq!(
        engine
            .get(cf_meta, b"k1")
            .await
            .expect("sibling chunk_meta intact"),
        Some(Bytes::from_static(b"v1"))
    );
    assert_eq!(
        engine
            .get(cf_ephem, b"e1")
            .await
            .expect("sibling ephem intact"),
        Some(Bytes::from_static(b"soft_state"))
    );

    // CF remains usable after truncate_cf.
    engine
        .put(cf_tiny, b"t_new", b"fresh")
        .await
        .expect("put after truncate");
    assert_eq!(
        engine
            .get(cf_tiny, b"t_new")
            .await
            .expect("get after truncate"),
        Some(Bytes::from_static(b"fresh"))
    );

    // drop_cf removes target CF without affecting siblings.
    engine.drop_cf(cf_ephem).await.expect("drop ephemeral_meta");
    assert_eq!(engine.open_cf("ephemeral_meta"), None);
    assert!(matches!(
        engine.get(cf_ephem, b"e1").await,
        Err(ZulufsError::ColumnFamilyNotFound(_))
    ));
    assert_eq!(
        engine
            .get(cf_meta, b"k1")
            .await
            .expect("chunk_meta still intact"),
        Some(Bytes::from_static(b"v1"))
    );
}

async fn contract_slice_seg_meta_rmw_and_prefix_recovery<E: KvEngine>(
    engine: Arc<E>,
    checkpoint_count: impl Fn(&E) -> u64,
) {
    // 1. Validate exact 12-Byte SliceSegMetaDelta encoding/decoding for all 8 variants.
    let all_deltas = [
        SliceSegMetaDelta::SetBit256K(65_535),
        SliceSegMetaDelta::ClearBit256K(65_535),
        SliceSegMetaDelta::SetBit2M(8_191),
        SliceSegMetaDelta::ClearBit2M(8_191),
        SliceSegMetaDelta::SetBit64M(255),
        SliceSegMetaDelta::ClearBit64M(255),
        SliceSegMetaDelta::AdvanceZeroFrontier(16 * 1024 * 1024 * 1024),
        SliceSegMetaDelta::SetSegmentRole(SegmentRole::Ephemeral),
    ];
    for d in all_deltas {
        let raw = d.encode();
        assert_eq!(raw.len(), 12);
        assert_eq!(SliceSegMetaDelta::decode(&raw).expect("decode delta"), d);
    }

    let cf = engine
        .create_cf("chunk_meta", CfOptions::point_meta())
        .await
        .expect("create chunk_meta");

    // Seed initial base SliceSegMeta for segment 0.
    let seg0_key = b"seg_meta/0000".to_vec();
    let base = SliceSegMeta::new(0, SegmentRole::Durable);
    engine
        .put(cf, &seg0_key, &base.encode())
        .await
        .expect("put seg0 base");

    // 2. Concurrent 12-Byte RMW exceeding DEFAULT_MERGE_CHECKPOINT_INTERVAL (4,096) deltas!
    // 8 tasks x 560 deltas = 4,480 deltas (> 4,096) on disjoint bit ranges + monotonic frontiers.
    let task_count = 8u32;
    let ops_per_task = 560u32;
    assert!(task_count * ops_per_task > DEFAULT_MERGE_CHECKPOINT_INTERVAL);

    let mut handles = Vec::new();
    for t in 0..task_count {
        let eng = Arc::clone(&engine);
        let key = seg0_key.clone();
        handles.push(tokio::spawn(async move {
            for i in 0..ops_per_task {
                let bit_256k = t * 1000 + i;
                let d = SliceSegMetaDelta::SetBit256K(bit_256k).encode();
                eng.rmw(cf, &key, RmwOp::SliceSegMetaDelta, &d)
                    .await
                    .expect("rmw set 256k");
            }
            // Clear every 4th bit in this task's range + set a 2M & 64M bit + advance frontier.
            for i in (0..ops_per_task).step_by(4) {
                let bit_256k = t * 1000 + i;
                let d = SliceSegMetaDelta::ClearBit256K(bit_256k).encode();
                eng.rmw(cf, &key, RmwOp::SliceSegMetaDelta, &d)
                    .await
                    .expect("rmw clear 256k");
            }
            let d2m = SliceSegMetaDelta::SetBit2M(t * 10 + 3).encode();
            eng.rmw(cf, &key, RmwOp::SliceSegMetaDelta, &d2m)
                .await
                .expect("rmw set 2m");
            let d64m = SliceSegMetaDelta::SetBit64M(t * 2 + 1).encode();
            eng.rmw(cf, &key, RmwOp::SliceSegMetaDelta, &d64m)
                .await
                .expect("rmw set 64m");
            let df = SliceSegMetaDelta::AdvanceZeroFrontier(u64::from(t + 1) * 1_048_576).encode();
            eng.rmw(cf, &key, RmwOp::SliceSegMetaDelta, &df)
                .await
                .expect("rmw advance frontier");
        }));
    }
    for h in handles {
        h.await.expect("join rmw worker");
    }

    // Trigger compaction to exercise PartialMergeMulti as well.
    engine.compact_cf(cf).await.expect("compact chunk_meta");

    assert!(
        checkpoint_count(&engine) >= 1,
        "expected >= 1 automatic 4096-delta base-Put checkpoint, got {}",
        checkpoint_count(&engine)
    );

    let raw_seg0 = engine
        .get(cf, &seg0_key)
        .await
        .expect("get seg0")
        .expect("seg0 exists");
    let seg0 = SliceSegMeta::decode(&raw_seg0).expect("decode seg0");
    assert_eq!(seg0.segment_id, 0);
    assert_eq!(seg0.role, SegmentRole::Durable);
    assert_eq!(seg0.zero_warmed_frontier, u64::from(task_count) * 1_048_576);
    assert_eq!(seg0.popcount_64m(), task_count);
    assert_eq!(seg0.popcount_2m(), task_count);
    let expected_256k_per_task = ops_per_task - ops_per_task / 4;
    assert_eq!(seg0.popcount_256k(), task_count * expected_256k_per_task);
    for t in 0..task_count {
        assert!(seg0.is_bit_64m_set(t * 2 + 1));
        assert!(seg0.is_bit_2m_set(t * 10 + 3));
        for i in 0..ops_per_task {
            let bit = t * 1000 + i;
            assert_eq!(seg0.is_bit_256k_set(bit), i % 4 != 0);
        }
    }

    // 3. PurgedInodeDelta RMW accumulation into RoaringTreemap.
    let purged_key = b"sys/purged_inodes";
    let ino_a = InodeId::new(HomeShardId(1), 42).expect("ino_a");
    let ino_b = InodeId::new(HomeShardId(7), 999_999).expect("ino_b");
    let ino_c = InodeId::new(HomeShardId(65_535), 123_456).expect("ino_c");
    engine
        .rmw(
            cf,
            purged_key,
            RmwOp::PurgedInodeDelta,
            &PurgedInodeDelta::single(ino_a).encode(),
        )
        .await
        .expect("rmw purged a");
    engine
        .rmw(
            cf,
            purged_key,
            RmwOp::PurgedInodeDelta,
            &PurgedInodeDelta::from_inodes([ino_b, ino_c, ino_a]).encode(),
        )
        .await
        .expect("rmw purged b+c");
    engine.compact_cf(cf).await.expect("compact purged");
    let raw_purged = engine
        .get(cf, purged_key)
        .await
        .expect("get purged")
        .expect("purged exists");
    let bitmap = decode_purged_inode_bitmap(&raw_purged).expect("decode bitmap");
    assert_eq!(bitmap.len(), 3);
    assert!(bitmap.contains(ino_a.as_raw()));
    assert!(bitmap.contains(ino_b.as_raw()));
    assert!(bitmap.contains(ino_c.as_raw()));

    // 4. Bounded prefix startup recovery (`seg_meta/`) across 16 segments in < 15 ms.
    for seg_id in 1u32..16 {
        let key = format!("seg_meta/{seg_id:04}");
        let mut meta = SliceSegMeta::new(seg_id, SegmentRole::Durable);
        meta.apply_delta(SliceSegMetaDelta::SetBit64M(seg_id))
            .expect("apply");
        engine
            .put(cf, key.as_bytes(), &meta.encode())
            .await
            .expect("put seg");
        engine
            .rmw(
                cf,
                key.as_bytes(),
                RmwOp::SliceSegMetaDelta,
                &SliceSegMetaDelta::AdvanceZeroFrontier(u64::from(seg_id) * 65_536).encode(),
            )
            .await
            .expect("rmw seg");
    }
    // Add unrelated keys outside `seg_meta/` to verify prefix filtering.
    engine
        .put(cf, b"chunk_0001", b"unrelated")
        .await
        .expect("put unrelated");

    let start = Instant::now();
    let recovered = engine
        .scan_prefix(cf, b"seg_meta/")
        .await
        .expect("scan_prefix seg_meta/");
    let elapsed = start.elapsed();
    assert_eq!(recovered.len(), 16);
    assert!(
        elapsed.as_millis() < 15,
        "seg_meta/ prefix recovery took {elapsed:?} (>= 15 ms)"
    );
    for (idx, (k, v)) in recovered.iter().enumerate() {
        assert_eq!(k.as_ref(), format!("seg_meta/{idx:04}").as_bytes());
        let decoded = SliceSegMeta::decode(v).expect("decode recovered seg");
        assert_eq!(decoded.segment_id, idx as u32);
    }
}

async fn contract_cross_cf_atomic_batch<E: KvEngine + DirIndexStore>(engine: &E) {
    let cf_raft = engine
        .create_cf("g0_raft", CfOptions::point_meta())
        .await
        .expect("create g0_raft");
    let cf_state = engine
        .create_cf("g0_state", CfOptions::point_meta())
        .await
        .expect("create g0_state");
    let cf_dir = engine
        .create_cf("g0_dir", CfOptions::dir_index())
        .await
        .expect("create g0_dir");

    let parent = InodeId::ROOT_INODE;
    let dentry = make_dentry(
        0,
        100,
        FileType::Regular,
        Bytes::from_static(b"checkpoint_0001.pt"),
    );
    let hash16 = dir_name_hash16(&dentry.name);

    let mut batch = engine.write_batch();
    batch.put(cf_raft, b"log/00000001", b"raft_entry_1");
    batch.put(cf_state, b"inode/100", b"attr_bytes");
    batch.rmw(
        cf_state,
        b"purged",
        RmwOp::PurgedInodeDelta,
        &PurgedInodeDelta::single(InodeId::from_raw(777)).encode(),
    );
    batch.put_dentry(cf_dir, parent, hash16, &dentry.name, &dentry);
    engine
        .commit_batch(batch, true)
        .await
        .expect("commit atomic cross-CF batch");

    assert_eq!(
        engine
            .get(cf_raft, b"log/00000001")
            .await
            .expect("get raft"),
        Some(Bytes::from_static(b"raft_entry_1"))
    );
    assert_eq!(
        engine.get(cf_state, b"inode/100").await.expect("get state"),
        Some(Bytes::from_static(b"attr_bytes"))
    );
    assert_eq!(
        engine
            .get_dentry(cf_dir, parent, hash16, &dentry.name)
            .await
            .expect("get dentry"),
        Some(dentry.clone())
    );

    // Atomic unlink_dentry + state delete in one batch.
    let mut del_batch = engine.write_batch();
    del_batch.unlink_dentry(cf_dir, parent, hash16, &dentry.name);
    del_batch.delete(cf_state, b"inode/100");
    engine
        .commit_batch(del_batch, true)
        .await
        .expect("commit unlink batch");

    assert_eq!(
        engine
            .get_dentry(cf_dir, parent, hash16, &dentry.name)
            .await
            .expect("dentry unlinked"),
        None
    );
    assert_eq!(
        engine
            .get(cf_state, b"inode/100")
            .await
            .expect("state deleted"),
        None
    );

    // Failing batch (invalid RMW operand) commits NOTHING across any CF.
    let mut bad_batch = engine.write_batch();
    bad_batch.put(cf_raft, b"log/00000002", b"should_not_commit");
    bad_batch.rmw(cf_state, b"seg/0", RmwOp::SliceSegMetaDelta, b"bad_len");
    assert!(engine.commit_batch(bad_batch, false).await.is_err());
    assert_eq!(
        engine
            .get(cf_raft, b"log/00000002")
            .await
            .expect("get aborted key"),
        None
    );
}

async fn list_all_in_range<E: DirIndexStore>(
    engine: &E,
    dir_cf: zulufs_kv::CfId,
    parent: InodeId,
    range: std::ops::RangeInclusive<u16>,
    page_size: usize,
) -> Vec<DirEntry> {
    let mut cursor = 0u64;
    let mut out = Vec::new();
    let mut seen_cursors = BTreeSet::new();
    loop {
        let page = engine
            .list_dir(dir_cf, parent, range.clone(), cursor, page_size)
            .await
            .expect("list_dir");
        out.extend(page.entries);
        match page.next_cursor {
            Some(next) => {
                assert_eq!(next >> 63, 0, "DirCursor must stay signed-safe 63-bit");
                assert!(
                    DirCursor::from_raw(next).is_ok(),
                    "DirCursor::from_raw must accept next_cursor"
                );
                assert!(
                    seen_cursors.insert(next),
                    "cursor loop detected at {next:#x}"
                );
                cursor = next;
            }
            None => break,
        }
    }
    out
}

async fn contract_dir_index_hash_range_and_concurrent_mutations<E: KvEngine + DirIndexStore>(
    engine: &E,
) {
    let dir_cf = engine
        .create_cf("g0_dir", CfOptions::dir_index())
        .await
        .expect("create g0_dir");

    let parent = InodeId::new(HomeShardId(0), 10).expect("parent");
    let other_parent = InodeId::new(HomeShardId(0), 11).expect("other_parent");

    // Populate a rich directory including short (< 4B) names, shared-prefix names, and sibling parent entries.
    let mut expected = BTreeMap::<(u16, Vec<u8>), DirEntry>::new();
    let mut names: Vec<String> = vec![
        "a".to_owned(),
        "ab".to_owned(),
        "abc".to_owned(),
        "abcd".to_owned(),
        "z".to_owned(),
    ];
    for i in 0..320 {
        names.push(format!("rank_{i:05}.distcp"));
    }
    for i in 0..60 {
        names.push(format!("file_{i:04}.bin"));
    }

    let mut batch = engine.write_batch();
    for (idx, name) in names.iter().enumerate() {
        let entry = make_dentry(
            0,
            1000 + idx as u64,
            if idx % 10 == 0 {
                FileType::Directory
            } else {
                FileType::Regular
            },
            name.clone(),
        );
        let hash16 = dir_name_hash16(name.as_bytes());
        batch.put_dentry(dir_cf, parent, hash16, name.as_bytes(), &entry);
        expected.insert((hash16, name.as_bytes().to_vec()), entry);
    }

    // Add entries under `other_parent` to verify strict prefix isolation.
    for i in 0..40 {
        let name = format!("other_{i:03}");
        let entry = make_dentry(1, i as u64 + 1, FileType::Regular, name.clone());
        batch.put_dentry(
            dir_cf,
            other_parent,
            dir_name_hash16(name.as_bytes()),
            name.as_bytes(),
            &entry,
        );
    }
    engine
        .commit_batch(batch, false)
        .await
        .expect("commit dir seed");

    // 1. Full paginated scan across [0x0000..=0xFFFF] with small page_size = 7.
    let full = list_all_in_range(engine, dir_cf, parent, 0x0000..=0xFFFF, 7).await;
    let expected_vec: Vec<DirEntry> = expected.values().cloned().collect();
    assert_eq!(full, expected_vec);

    // 2. Simulated narrow-range half-split: [0x0000..=0x7FFF] + [0x8000..=0xFFFF].
    let left = list_all_in_range(engine, dir_cf, parent, 0x0000..=0x7FFF, 9).await;
    let right = list_all_in_range(engine, dir_cf, parent, 0x8000..=0xFFFF, 11).await;
    assert!(left.iter().all(|e| dir_name_hash16(&e.name) <= 0x7FFF));
    assert!(right.iter().all(|e| dir_name_hash16(&e.name) >= 0x8000));
    let mut combined = left;
    combined.extend(right);
    assert_eq!(combined, full);

    // 3. Reject bit-63-set invalid cursor.
    let err = engine
        .list_dir(dir_cf, parent, 0x0000..=0xFFFF, 1u64 << 63, 10)
        .await
        .expect_err("bit 63 set must error");
    assert!(matches!(err, ZulufsError::InvalidArgument(_)));

    // 4. Paginated listing under interleaved concurrent insertions & deletions:
    // Every surviving entry must be observed with 0 duplicates and 0 missed entries.
    let surviving_parent = InodeId::new(HomeShardId(0), 20).expect("surviving_parent");
    let mut survivors = BTreeSet::<Bytes>::new();
    let mut mut_batch = engine.write_batch();
    for i in 0..120 {
        let name = format!("surv_{i:04}");
        let entry = make_dentry(0, 5000 + i as u64, FileType::Regular, name.clone());
        mut_batch.put_dentry(
            dir_cf,
            surviving_parent,
            dir_name_hash16(name.as_bytes()),
            name.as_bytes(),
            &entry,
        );
        survivors.insert(Bytes::from(name));
    }
    for i in 0..60 {
        let name = format!("temp_{i:04}");
        let entry = make_dentry(0, 6000 + i as u64, FileType::Regular, name.clone());
        mut_batch.put_dentry(
            dir_cf,
            surviving_parent,
            dir_name_hash16(name.as_bytes()),
            name.as_bytes(),
            &entry,
        );
    }
    engine.commit_batch(mut_batch, false).await.expect("seed");

    let mut cursor = 0u64;
    let mut seen_survivors = BTreeSet::<Bytes>::new();
    let mut step = 0usize;
    loop {
        let page = engine
            .list_dir(dir_cf, surviving_parent, 0x0000..=0xFFFF, cursor, 13)
            .await
            .expect("list_dir under churn");
        for e in page.entries {
            if survivors.contains(&e.name) {
                assert!(
                    seen_survivors.insert(e.name.clone()),
                    "surviving entry {:?} duplicated during concurrent churn",
                    e.name
                );
            }
        }
        // Interleave deletions of temp entries and insertions of new volatile entries between pages.
        let mut churn = engine.write_batch();
        if step < 60 {
            let del_name = format!("temp_{step:04}");
            churn.unlink_dentry(
                dir_cf,
                surviving_parent,
                dir_name_hash16(del_name.as_bytes()),
                del_name.as_bytes(),
            );
        }
        let ins_name = format!("newx_{step:04}");
        let ins_entry = DirEntry {
            inode_id: InodeId::new(HomeShardId(0), 7000 + step as u64).expect("ins ino"),
            file_type: FileType::Regular,
            name: Bytes::from(ins_name.clone()),
        };
        churn.put_dentry(
            dir_cf,
            surviving_parent,
            dir_name_hash16(ins_name.as_bytes()),
            ins_name.as_bytes(),
            &ins_entry,
        );
        engine
            .commit_batch(churn, false)
            .await
            .expect("commit churn");
        step += 1;

        match page.next_cursor {
            Some(next) => cursor = next,
            None => break,
        }
    }
    assert_eq!(
        seen_survivors, survivors,
        "every surviving entry must be returned exactly once"
    );
}

async fn contract_purged_inode_compaction_filter<E: KvEngine>(engine: &E) {
    let cf_state = engine
        .create_cf("g0_state", CfOptions::point_meta())
        .await
        .expect("create g0_state");
    let cf_raft = engine
        .create_cf("g0_raft", CfOptions::point_meta())
        .await
        .expect("create g0_raft");

    let purged_bitmap = Arc::new(RwLock::new(RoaringTreemap::new()));
    let filter = Arc::new(PurgedInodeCompactionFilter::with_default_tag(Arc::clone(
        &purged_bitmap,
    )));
    engine.register_compaction_filter(cf_state, filter);

    let purged_ino = InodeId::new(HomeShardId(2), 500).expect("purged_ino");
    let live_ino = InodeId::new(HomeShardId(2), 501).expect("live_ino");

    let mut batch = engine.write_batch();
    for chunk_idx in 0..8u32 {
        let k_purged =
            encode_chunk_stripe_key(CHUNK_STRIPE_KEY_TAG, ChunkId::new(purged_ino, chunk_idx));
        let k_live =
            encode_chunk_stripe_key(CHUNK_STRIPE_KEY_TAG, ChunkId::new(live_ino, chunk_idx));
        batch.put(cf_state, &k_purged, b"override_chain_9");
        batch.put(cf_state, &k_live, b"override_chain_3");
    }
    // Non-ChunkStripe key in the same CF (e.g. InodeAttr tag b'I') must NOT be removed.
    let mut non_stripe_key = [0u8; 9];
    non_stripe_key[0] = b'I';
    non_stripe_key[1..9].copy_from_slice(&purged_ino.as_raw().to_be_bytes());
    batch.put(cf_state, &non_stripe_key, b"inode_attr_record");
    // Same ChunkStripe key bytes in a sibling CF (`g0_raft`) must NOT be removed.
    let sibling_key = encode_chunk_stripe_key(CHUNK_STRIPE_KEY_TAG, ChunkId::new(purged_ino, 0));
    batch.put(cf_raft, &sibling_key, b"raft_sibling_intact");
    engine.commit_batch(batch, true).await.expect("seed");

    // Before marking purged, compaction preserves everything.
    engine
        .compact_cf(cf_state)
        .await
        .expect("compact before purge");
    assert!(
        engine
            .get(
                cf_state,
                &encode_chunk_stripe_key(CHUNK_STRIPE_KEY_TAG, ChunkId::new(purged_ino, 0))
            )
            .await
            .expect("get before purge")
            .is_some()
    );

    // Stage 2 graveyard completion: insert purged_ino into persisted PurgedInodeBitmap.
    purged_bitmap.write().insert(purged_ino.as_raw());
    engine
        .compact_cf(cf_state)
        .await
        .expect("compact after purge");

    for chunk_idx in 0..8u32 {
        let k_purged =
            encode_chunk_stripe_key(CHUNK_STRIPE_KEY_TAG, ChunkId::new(purged_ino, chunk_idx));
        let k_live =
            encode_chunk_stripe_key(CHUNK_STRIPE_KEY_TAG, ChunkId::new(live_ino, chunk_idx));
        assert_eq!(
            engine.get(cf_state, &k_purged).await.expect("get purged"),
            None,
            "purged ChunkStripe chunk {chunk_idx} must be dropped on compaction"
        );
        assert_eq!(
            engine.get(cf_state, &k_live).await.expect("get live"),
            Some(Bytes::from_static(b"override_chain_3")),
            "live ChunkStripe chunk {chunk_idx} must survive compaction"
        );
    }
    assert_eq!(
        engine
            .get(cf_state, &non_stripe_key)
            .await
            .expect("get non-stripe"),
        Some(Bytes::from_static(b"inode_attr_record"))
    );
    assert_eq!(
        engine
            .get(cf_raft, &sibling_key)
            .await
            .expect("get sibling raft"),
        Some(Bytes::from_static(b"raft_sibling_intact"))
    );

    // Truncate CF (drop + recreate) and verify the registered compaction filter still runs.
    engine.truncate_cf(cf_state).await.expect("truncate");
    let k = encode_chunk_stripe_key(CHUNK_STRIPE_KEY_TAG, ChunkId::new(purged_ino, 0));
    engine.put(cf_state, &k, b"should_drop").await.expect("put");
    engine.compact_cf(cf_state).await.expect("compact");
    assert_eq!(engine.get(cf_state, &k).await.expect("get"), None);
}

async fn contract_cf_scoped_snapshot_export_import<E: KvEngine + DirIndexStore>(src: &E, dst: &E) {
    // Source CFs (created in order: raft, state, dir, empty).
    let src_raft = src
        .create_cf("g0_raft", CfOptions::point_meta())
        .await
        .expect("src raft");
    let src_state = src
        .create_cf("g0_state", CfOptions::point_meta())
        .await
        .expect("src state");
    let src_dir = src
        .create_cf("g0_dir", CfOptions::dir_index())
        .await
        .expect("src dir");
    let src_empty = src
        .create_cf("g0_empty", CfOptions::point_meta())
        .await
        .expect("src empty");

    src.put(src_raft, b"vote", b"src_term_9")
        .await
        .expect("src vote");
    let mut src_batch = src.write_batch();
    for i in 0..100u32 {
        src_batch.put(
            src_state,
            format!("inode/{i:04}").as_bytes(),
            format!("attr_val_{i:04}").as_bytes(),
        );
    }
    let parent = InodeId::ROOT_INODE;
    for i in 0..50u32 {
        let name = format!("snap_file_{i:03}");
        let entry = make_dentry(0, 200 + u64::from(i), FileType::Regular, name.clone());
        src_batch.put_dentry(
            src_dir,
            parent,
            dir_name_hash16(name.as_bytes()),
            name.as_bytes(),
            &entry,
        );
    }
    src.commit_batch(src_batch, true).await.expect("commit src");
    // `src_empty` deliberately stays empty (0 records!).

    // Destination CFs created in a DIFFERENT order so numeric CfIds are permuted!
    let dst_empty = dst
        .create_cf("g0_empty", CfOptions::point_meta())
        .await
        .expect("dst empty");
    let dst_dir = dst
        .create_cf("g0_dir", CfOptions::dir_index())
        .await
        .expect("dst dir");
    let dst_state = dst
        .create_cf("g0_state", CfOptions::point_meta())
        .await
        .expect("dst state");
    let dst_raft = dst
        .create_cf("g0_raft", CfOptions::point_meta())
        .await
        .expect("dst raft");

    // Seed destination with live Raft vote AND stale state/dir/empty entries.
    dst.put(dst_raft, b"vote", b"dst_term_12_MUST_SURVIVE")
        .await
        .expect("dst vote");
    dst.put(dst_state, b"stale_key", b"stale_val")
        .await
        .expect("dst stale state");
    dst.put(dst_empty, b"stale_empty_key", b"must_be_wiped")
        .await
        .expect("dst stale empty");
    let mut dst_stale = dst.write_batch();
    let stale_entry = DirEntry {
        inode_id: InodeId::from_raw(9999),
        file_type: FileType::Regular,
        name: Bytes::from_static(b"stale_dentry"),
    };
    dst_stale.put_dentry(
        dst_dir,
        parent,
        dir_name_hash16(b"stale_dentry"),
        b"stale_dentry",
        &stale_entry,
    );
    dst.commit_batch(dst_stale, true)
        .await
        .expect("dst stale dir");

    // Export strictly &[src_state, src_dir, src_empty] through LZ4 + CRC32C streaming codec.
    let iter = src
        .export_cfs_snapshot(&[src_state, src_dir, src_empty])
        .expect("export snapshot");
    let (wire_buf, count) =
        encode_snapshot_stream(iter, Vec::new()).expect("encode LZ4+CRC32C snapshot");
    assert_eq!(count, 150);

    // Verify corrupted snapshot stream fails CRC32C BEFORE mutating live destination CFs!
    let mut corrupted = wire_buf.clone();
    let mid = corrupted.len() / 2;
    corrupted[mid] ^= 0xFF;
    let mut bad_decoder =
        SnapshotStreamDecoder::new(Cursor::new(corrupted)).expect("open bad decoder");
    let bad_res = dst.import_cfs_snapshot(&[dst_state, dst_dir, dst_empty], &mut bad_decoder);
    assert!(
        matches!(bad_res, Err(ZulufsError::ChecksumMismatch { .. })),
        "corrupted stream must fail with ChecksumMismatch, got {bad_res:?}"
    );
    // Live destination state must remain untouched after failed import!
    assert_eq!(
        dst.get(dst_state, b"stale_key")
            .await
            .expect("stale still present"),
        Some(Bytes::from_static(b"stale_val"))
    );

    // Now import the valid snapshot stream into &[dst_state, dst_dir, dst_empty].
    let mut decoder =
        SnapshotStreamDecoder::new(Cursor::new(wire_buf)).expect("open valid decoder");
    dst.import_cfs_snapshot(&[dst_state, dst_dir, dst_empty], &mut decoder)
        .expect("import valid snapshot");

    // 1. Untouched sibling `g0_raft` MUST survive completely intact!
    assert_eq!(
        dst.get(dst_raft, b"vote").await.expect("dst vote"),
        Some(Bytes::from_static(b"dst_term_12_MUST_SURVIVE"))
    );

    // 2. Stale entries wiped; exported state records all present.
    assert_eq!(
        dst.get(dst_state, b"stale_key").await.expect("stale wiped"),
        None
    );
    for i in 0..100u32 {
        assert_eq!(
            dst.get(dst_state, format!("inode/{i:04}").as_bytes())
                .await
                .expect("get imported state"),
            Some(Bytes::from(format!("attr_val_{i:04}")))
        );
    }

    // 3. Empty CF was truncated cleanly without empty-SST error.
    assert_eq!(
        dst.get(dst_empty, b"stale_empty_key")
            .await
            .expect("empty wiped"),
        None
    );

    // 4. Imported dir entries are queryable via DirIndexStore (both get_dentry & list_dir).
    assert_eq!(
        dst.get_dentry(
            dst_dir,
            parent,
            dir_name_hash16(b"stale_dentry"),
            b"stale_dentry"
        )
        .await
        .expect("stale dentry gone"),
        None
    );
    let listed = list_all_in_range(dst, dst_dir, parent, 0x0000..=0xFFFF, 10).await;
    assert_eq!(listed.len(), 50);
}

macro_rules! dual_engine_tests {
    ($($mem:ident, $rdb:ident => $fn:ident;)*) => {
        $(
            #[tokio::test]
            async fn $mem() {
                let engine = MemoryEngine::new();
                $fn(&engine).await;
            }

            #[tokio::test]
            async fn $rdb() {
                let dir = TempDir::new().expect("tempdir");
                let engine = RocksDbEngine::open_default(dir.path()).expect("open rocksdb");
                $fn(&engine).await;
            }
        )*
    };
}

dual_engine_tests! {
    memory_dynamic_cf_lifecycle, rocksdb_dynamic_cf_lifecycle => contract_dynamic_cf_lifecycle;
    memory_cross_cf_atomic_batch, rocksdb_cross_cf_atomic_batch => contract_cross_cf_atomic_batch;
    memory_dir_index_hash_range_and_concurrent_mutations, rocksdb_dir_index_hash_range_and_concurrent_mutations => contract_dir_index_hash_range_and_concurrent_mutations;
    memory_purged_inode_compaction_filter, rocksdb_purged_inode_compaction_filter => contract_purged_inode_compaction_filter;
}

#[tokio::test]
async fn memory_slice_seg_meta_rmw_and_prefix_recovery() {
    let engine = Arc::new(MemoryEngine::new());
    contract_slice_seg_meta_rmw_and_prefix_recovery(engine, |e| e.merge_checkpoint_count()).await;
}

#[tokio::test]
async fn rocksdb_slice_seg_meta_rmw_and_prefix_recovery() {
    let dir = TempDir::new().expect("tempdir");
    let engine = Arc::new(RocksDbEngine::open_default(dir.path()).expect("open rocksdb"));
    contract_slice_seg_meta_rmw_and_prefix_recovery(engine, |e| e.merge_checkpoint_count()).await;
}

#[tokio::test]
async fn memory_cf_scoped_snapshot_export_import() {
    let src = MemoryEngine::new();
    let dst = MemoryEngine::new();
    contract_cf_scoped_snapshot_export_import(&src, &dst).await;
}

#[tokio::test]
async fn rocksdb_cf_scoped_snapshot_export_import() {
    let src_dir = TempDir::new().expect("src tempdir");
    let dst_dir = TempDir::new().expect("dst tempdir");
    let src = RocksDbEngine::open_default(src_dir.path()).expect("open src rocksdb");
    let dst = RocksDbEngine::open_default(dst_dir.path()).expect("open dst rocksdb");
    contract_cf_scoped_snapshot_export_import(&src, &dst).await;
}

// ============================================================================
// RocksDB-specific architecture contract tests (ADR-0001)
// ============================================================================

#[tokio::test]
async fn rocksdb_sync_poll_ready_fast_path_and_cold_sst_pool_fallback() {
    let dir = TempDir::new().expect("tempdir");
    let config = RocksDbConfig {
        sst_reader_threads: 4,
        sst_reader_queue_capacity: 64,
        ..RocksDbConfig::default()
    };
    let engine = Arc::new(RocksDbEngine::open(dir.path(), config).expect("open rocksdb"));
    let cf = engine
        .create_cf("chunk_meta", CfOptions::point_meta())
        .await
        .expect("create chunk_meta");

    // 1. Warm MemTable hit MUST return Poll::Ready on the very first poll (0 runtime yield).
    let key = b"chunk/warm_0001";
    let val = Bytes::from(vec![0x5Au8; 64]);
    engine.put(cf, key, &val).await.expect("put warm");

    let mut cx = noop_context();
    {
        let mut warm_fut = pin!(engine.get(cf, key));
        match warm_fut.as_mut().poll(&mut cx) {
            Poll::Ready(Ok(Some(got))) => assert_eq!(got, val),
            other => panic!("expected synchronous Poll::Ready hit on warm MemTable, got {other:?}"),
        }
    }
    assert_eq!(engine.cold_sst_offloads(), 0);
    assert!(engine.fast_path_hits() >= 1);

    // 2. Warm miss MUST also return Poll::Ready(Ok(None)) synchronously.
    {
        let mut miss_fut = pin!(engine.get(cf, b"chunk/does_not_exist"));
        match miss_fut.as_mut().poll(&mut cx) {
            Poll::Ready(Ok(None)) => {}
            other => panic!("expected synchronous Poll::Ready(Ok(None)), got {other:?}"),
        }
    }
    assert_eq!(engine.cold_sst_offloads(), 0);

    // 3. Flush to SST + clear LRU BlockCache -> MUST offload to dedicated bounded SST reader pool.
    for i in 0..32u32 {
        let k = format!("chunk/cold_{i:04}");
        let v = vec![(i as u8).wrapping_add(1); 128];
        engine.put(cf, k.as_bytes(), &v).await.expect("put cold");
    }
    engine.flush_cf(cf).await.expect("flush_cf");
    engine.clear_block_cache();

    let offloads_before = engine.cold_sst_offloads();
    let cold_key = b"chunk/cold_0007";
    let got_cold = engine
        .get(cf, cold_key)
        .await
        .expect("cold SST read via reader pool")
        .expect("cold key exists");
    assert_eq!(got_cold.as_ref(), &[8u8; 128]);
    assert!(
        engine.cold_sst_offloads() > offloads_before,
        "expected cold SST offload after flush_cf + clear_block_cache"
    );

    // 4. Subsequent read of the exact same key MUST now hit warm BlockCache synchronously!
    let offloads_after_warm = engine.cold_sst_offloads();
    {
        let mut rewarmed_fut = pin!(engine.get(cf, cold_key));
        match rewarmed_fut.as_mut().poll(&mut cx) {
            Poll::Ready(Ok(Some(got))) => assert_eq!(got.as_ref(), &[8u8; 128]),
            other => {
                panic!("expected synchronous Poll::Ready after BlockCache warm, got {other:?}")
            }
        }
    }
    assert_eq!(engine.cold_sst_offloads(), offloads_after_warm);

    // 5. Concurrent cold SST reads across multiple keys exercise the 4-thread bounded pool.
    engine.clear_block_cache();
    let mut tasks = Vec::new();
    for i in 0..32u32 {
        let eng = Arc::clone(&engine);
        tasks.push(tokio::spawn(async move {
            let k = format!("chunk/cold_{i:04}");
            let got = eng.get(cf, k.as_bytes()).await.expect("get").expect("some");
            assert_eq!(got.as_ref(), &[(i as u8).wrapping_add(1); 128]);
        }));
    }
    for t in tasks {
        t.await.expect("join cold reader");
    }
}

#[tokio::test]
async fn rocksdb_cross_cf_batch_reopen_crash_recovery() {
    let dir = TempDir::new().expect("tempdir");
    let parent = InodeId::new(HomeShardId(0), 42).expect("parent");
    let dentry = make_dentry(
        0,
        9001,
        FileType::Regular,
        Bytes::from_static(b"durable_model.safetensors"),
    );
    let hash16 = dir_name_hash16(&dentry.name);

    {
        let engine = RocksDbEngine::open_default(dir.path()).expect("open 1");
        let cf_raft = engine
            .create_cf("g0_raft", CfOptions::point_meta())
            .await
            .expect("raft");
        let cf_state = engine
            .create_cf("g0_state", CfOptions::point_meta())
            .await
            .expect("state");
        let cf_dir = engine
            .create_cf("g0_dir", CfOptions::dir_index())
            .await
            .expect("dir");

        let mut batch = engine.write_batch();
        batch.put(cf_raft, b"vote", b"term_5_node_2");
        batch.put(
            cf_state,
            b"seg_meta/0000",
            &SliceSegMeta::new(0, SegmentRole::Durable).encode(),
        );
        batch.rmw(
            cf_state,
            b"seg_meta/0000",
            RmwOp::SliceSegMetaDelta,
            &SliceSegMetaDelta::SetBit64M(19).encode(),
        );
        batch.put_dentry(cf_dir, parent, hash16, &dentry.name, &dentry);
        engine
            .commit_batch(batch, true)
            .await
            .expect("sync WAL commit");
    }

    // Reopen fresh instance from disk (simulating crash recovery with cold BlockCache).
    let reopened = RocksDbEngine::open_default(dir.path()).expect("reopen");
    let cf_raft = reopened.open_cf("g0_raft").expect("reopen raft");
    let cf_state = reopened.open_cf("g0_state").expect("reopen state");
    let cf_dir = reopened.open_cf("g0_dir").expect("reopen dir");

    assert_eq!(
        reopened.get(cf_raft, b"vote").await.expect("get vote"),
        Some(Bytes::from_static(b"term_5_node_2"))
    );
    let seg_raw = reopened
        .get(cf_state, b"seg_meta/0000")
        .await
        .expect("get seg")
        .expect("seg present");
    let seg = SliceSegMeta::decode(&seg_raw).expect("decode seg");
    assert!(seg.is_bit_64m_set(19));

    assert_eq!(
        reopened
            .get_dentry(cf_dir, parent, hash16, &dentry.name)
            .await
            .expect("get dentry"),
        Some(dentry.clone())
    );
    let page = reopened
        .list_dir(cf_dir, parent, 0x0000..=0xFFFF, 0, 16)
        .await
        .expect("list_dir after reopen");
    assert_eq!(page.entries, vec![dentry]);
    assert_eq!(page.next_cursor, None);
}

#[tokio::test]
async fn snapshot_stream_multiframe_empty_and_truncation_guards() {
    use zulufs_kv::{CfId, SnapshotRecord, SnapshotStreamEncoder};

    // 1. Empty stream (0 records) round-trips cleanly.
    let encoder = SnapshotStreamEncoder::new(Vec::new()).expect("empty encoder");
    let (empty_wire, count) = encoder.finish().expect("finish empty");
    assert_eq!(count, 0);
    let decoded: Vec<_> = SnapshotStreamDecoder::new(Cursor::new(empty_wire))
        .expect("decode empty")
        .collect::<Result<Vec<_>, _>>()
        .expect("collect empty");
    assert!(decoded.is_empty());

    // 2. Multi-frame LZ4 compression + CRC32C round-trip with small 1 KiB frame threshold.
    let mut encoder =
        SnapshotStreamEncoder::with_frame_size(Vec::new(), 1024).expect("multiframe encoder");
    let mut expected = Vec::new();
    for i in 0..80u32 {
        let rec = SnapshotRecord {
            cf_name: "g0_state".to_owned(),
            cf_id: CfId(2),
            key: Bytes::from(format!("key/{i:06}")),
            value: Bytes::from(vec![(i % 251) as u8; 128]),
        };
        encoder.write_record(&rec).expect("write record");
        expected.push(rec);
    }
    let (wire, total) = encoder.finish().expect("finish multiframe");
    assert_eq!(total, 80);

    let decoded: Vec<_> = SnapshotStreamDecoder::new(Cursor::new(wire.clone()))
        .expect("open multiframe decoder")
        .collect::<Result<Vec<_>, _>>()
        .expect("decode multiframe");
    assert_eq!(decoded, expected);

    // 3. Truncated stream (missing EOF trailer) MUST yield an error.
    let truncated = &wire[..wire.len() - 6];
    let res: Result<Vec<_>, _> = SnapshotStreamDecoder::new(Cursor::new(truncated))
        .expect("open truncated decoder")
        .collect();
    assert!(matches!(res, Err(ZulufsError::Codec(_))));

    // 4. Oversized compressed_len or uncompressed_len headers MUST be rejected without OOM.
    for (uncomp, comp) in [(128 * 1024 * 1024u32, 16u32), (16u32, 128 * 1024 * 1024u32)] {
        let mut crafted = Vec::new();
        crafted.extend_from_slice(b"ZSNP");
        crafted.extend_from_slice(&1u16.to_le_bytes());
        crafted.extend_from_slice(&0u16.to_le_bytes());
        crafted.push(1u8); // FRAME_TYPE_DATA
        crafted.extend_from_slice(&uncomp.to_le_bytes());
        crafted.extend_from_slice(&comp.to_le_bytes());
        crafted.extend_from_slice(&0u32.to_le_bytes());
        let res: Result<Vec<_>, _> = SnapshotStreamDecoder::new(Cursor::new(crafted))
            .expect("open oversized decoder")
            .collect();
        assert!(matches!(res, Err(ZulufsError::Codec(_))));
    }
}

#[tokio::test]
async fn rocksdb_concurrent_rmw_checkpoint_vs_put_delete_and_truncate() {
    let dir = TempDir::new().expect("tempdir");
    let config = RocksDbConfig {
        merge_checkpoint_interval: 16,
        ..RocksDbConfig::default()
    };
    let engine = Arc::new(RocksDbEngine::open(dir.path(), config).expect("open rocksdb"));
    let cf = engine
        .create_cf("stress_cf", CfOptions::point_meta())
        .await
        .expect("create stress_cf");

    let key = b"seg_meta/0000".to_vec();
    engine
        .put(
            cf,
            &key,
            &SliceSegMeta::new(0, SegmentRole::Durable).encode(),
        )
        .await
        .expect("seed");

    let e1 = Arc::clone(&engine);
    let k1 = key.clone();
    let t_rmw = tokio::spawn(async move {
        for bit in 0..80u32 {
            let d = SliceSegMetaDelta::SetBit256K(bit).encode();
            let _ = e1.rmw(cf, &k1, RmwOp::SliceSegMetaDelta, &d).await;
        }
    });

    let e2 = Arc::clone(&engine);
    let k2 = key.clone();
    let t_put_del = tokio::spawn(async move {
        for i in 0..20u32 {
            let mut m = SliceSegMeta::new(0, SegmentRole::Durable);
            let _ = m.apply_delta(SliceSegMetaDelta::SetBit64M(i % 4));
            let _ = e2.put(cf, &k2, &m.encode()).await;
            if i % 5 == 0 {
                let _ = e2.delete(cf, b"untracked_key").await;
                let _ = e2.put(cf, b"untracked_key", b"v").await;
            }
        }
    });

    let e3 = Arc::clone(&engine);
    let t_trunc = tokio::spawn(async move {
        for _ in 0..3 {
            tokio::task::yield_now().await;
            e3.truncate_cf(cf).await.expect("concurrent truncate_cf");
        }
    });

    t_rmw.await.expect("join rmw");
    t_put_del.await.expect("join put_del");
    t_trunc.await.expect("join trunc");

    // Engine and CF remain completely healthy after concurrent stress.
    engine
        .put(cf, b"after_stress", b"ok")
        .await
        .expect("put after stress");
    assert_eq!(
        engine
            .get(cf, b"after_stress")
            .await
            .expect("get after stress"),
        Some(Bytes::from_static(b"ok"))
    );

    // Regression (M1 R3 P1): drop_cf + create_cf with the SAME name must isolate stale CfId.
    let stale_cf = engine
        .create_cf("reuse_name", CfOptions::point_meta())
        .await
        .expect("create reuse_name");
    engine.put(stale_cf, b"k", b"old").await.expect("put old");
    engine.drop_cf(stale_cf).await.expect("drop reuse_name");
    let fresh_cf = engine
        .create_cf("reuse_name", CfOptions::point_meta())
        .await
        .expect("recreate reuse_name");
    assert_ne!(stale_cf, fresh_cf);
    engine.put(fresh_cf, b"k", b"new").await.expect("put new");
    assert!(matches!(
        engine.get(stale_cf, b"k").await,
        Err(ZulufsError::ColumnFamilyNotFound(_))
    ));
    assert_eq!(
        engine.get(fresh_cf, b"k").await.expect("get new"),
        Some(Bytes::from_static(b"new"))
    );

    // Regression (M1 R3 P1): duplicate CfIds passed to import_cfs_snapshot must NOT wipe data.
    let iter = engine
        .export_cfs_snapshot(&[fresh_cf])
        .expect("export fresh_cf");
    let (wire, _) = encode_snapshot_stream(iter, Vec::new()).expect("encode");
    let mut dec = SnapshotStreamDecoder::new(Cursor::new(wire)).expect("decode");
    engine
        .import_cfs_snapshot(&[fresh_cf, fresh_cf], &mut dec)
        .expect("import with duplicate cf id");
    assert_eq!(
        engine
            .get(fresh_cf, b"k")
            .await
            .expect("get after dup import"),
        Some(Bytes::from_static(b"new"))
    );
}
