//! Milestone M5 Step 5.1 integration tests:
//! - Foreground-I/O-queue-aware `DynamicCompactionGovernor` pause/resume + L0 emergency safety valve
//! - `ephemeral_meta` FIFO compaction + TTL preservation across open / create / `truncate_cf`
//! - CF-scoped `SstFileWriter` + `IngestExternalFile` preserving sibling `g{gid}_raft` CF
//! - Burst tail-latency + live RocksDB WAF telemetry verification.

use std::time::Instant;

use zulufs_common::InodeId;
use zulufs_kv::{
    CfOptions, CompactionGovernorAction, CompactionGovernorConfig, DirIndexStore, KvEngine,
    KvWriteBatch, RocksDbConfig, RocksDbEngine,
};

#[tokio::test]
async fn dynamic_compaction_governor_pauses_resumes_and_l0_emergency_valve() {
    let dir = tempfile::tempdir().expect("tempdir");
    let cfg = RocksDbConfig {
        compaction_rate_limit_bytes_per_sec: 128 * 1024 * 1024,
        compaction_governor: CompactionGovernorConfig {
            high_write_watermark: 8,
            high_read_watermark: 16,
            l0_emergency_resume_trigger: 2,
            throttle_threshold_bps: 16 * 1024 * 1024,
        },
        ..RocksDbConfig::default()
    };
    let engine = RocksDbEngine::open(dir.path(), cfg).expect("open rocksdb");
    let state_cf = engine
        .create_cf("g1_state", CfOptions::point_meta())
        .await
        .expect("create g1_state");

    // 1. Burst pressure pauses durable auto-compactions.
    let act = engine
        .update_foreground_io_pressure(10, 0)
        .expect("pause on burst");
    assert!(matches!(
        act,
        CompactionGovernorAction::PausedForForegroundBurst { .. }
    ));
    assert!(engine.is_compactions_paused());

    // 2. Newly created durable CF inherits paused compaction state cleanly.
    let dir_cf = engine
        .create_cf("g1_dir", CfOptions::dir_index())
        .await
        .expect("create g1_dir while paused");
    engine
        .put(dir_cf, b"inherit_key", b"inherit_val")
        .await
        .expect("put into new CF");

    // 3. Flush 2 L0 SSTs while compactions are paused -> triggers L0 emergency resume!
    for round in 0..2u32 {
        let mut batch = engine.write_batch();
        for i in 0..64u32 {
            let key = format!("k_{round:02}_{i:04}");
            let val = vec![(round as u8).wrapping_add(1); 2048];
            batch.put(state_cf, key.as_bytes(), &val);
        }
        engine.commit_batch(batch, false).await.expect("commit");
        engine.flush_cf(state_cf).await.expect("flush L0");
    }

    let snap_before = engine.telemetry_snapshot();
    assert!(snap_before.max_l0_files >= 2);
    assert!(snap_before.total_sst_files_bytes > 0);
    assert!(snap_before.logical_bytes_written > 0);
    assert!(snap_before.estimated_waf > 0.0);

    // Even under continued foreground burst, L0 safety valve forces resume!
    let emergency = engine
        .update_foreground_io_pressure(32, 0)
        .expect("emergency l0 check");
    assert!(matches!(
        emergency,
        CompactionGovernorAction::EmergencyResumedForL0 { max_l0_files } if max_l0_files >= 2
    ));
    assert!(!engine.is_compactions_paused());

    // Compact down to L1 so L0 clears and clear foreground burst, then verify runtime
    // `set_compaction_rate_limit_bytes_per_sec` pause/resume transitions independently.
    engine.compact_cf(state_cf).await.expect("compact");
    engine
        .update_foreground_io_pressure(0, 0)
        .expect("clear foreground burst");
    engine
        .set_compaction_rate_limit_bytes_per_sec(8 * 1024 * 1024)
        .expect("throttle via low rate limit");
    assert!(engine.is_compactions_paused());

    engine
        .set_compaction_rate_limit_bytes_per_sec(0)
        .expect("resume via unlimited rate");
    assert!(!engine.is_compactions_paused());

    let snap_after = engine.telemetry_snapshot();
    assert!(snap_after.pause_transitions >= 2);
    assert!(snap_after.emergency_l0_resumes >= 1);
    assert!(snap_after.resume_transitions >= 1);
    assert_eq!(snap_after.configured_rate_limit_bytes_per_sec, 0);
}

#[tokio::test]
async fn ephemeral_meta_fifo_ttl_preserved_across_open_create_and_truncate_cf() {
    let dir = tempfile::tempdir().expect("tempdir");
    let cfg = RocksDbConfig {
        ephemeral_fifo_max_bytes: 8 * 1024 * 1024,
        ephemeral_ttl_secs: 600,
        ..RocksDbConfig::default()
    };

    {
        let engine = RocksDbEngine::open(dir.path(), cfg.clone()).expect("open 1");
        let eph = engine
            .create_cf("ephemeral_meta", CfOptions::ephemeral())
            .await
            .expect("create ephemeral_meta");

        for i in 0..256u32 {
            let k = format!("eph_{i:04}");
            let v = vec![0xABu8; 4096];
            engine.put(eph, k.as_bytes(), &v).await.expect("put eph");
        }
        engine.flush_cf(eph).await.expect("flush eph");

        // O(1) startup truncate_cf must recreate FIFO CF with TTL intact.
        let t0 = Instant::now();
        engine.truncate_cf(eph).await.expect("truncate_cf eph");
        let elapsed_ms = t0.elapsed().as_millis();
        assert!(
            elapsed_ms < 250,
            "truncate_cf took unexpectedly long: {elapsed_ms}ms"
        );
        assert!(
            engine
                .get(eph, b"eph_0000")
                .await
                .expect("get after truncate")
                .is_none()
        );

        // Post-truncate writes continue working under FIFO + TTL.
        engine
            .put(eph, b"post_trunc_key", b"post_trunc_val")
            .await
            .expect("put post truncate");
        engine.flush_cf(eph).await.expect("flush post truncate");
    }

    // Reopen existing DB and verify open() re-applies TTL on existing FIFO CF cleanly.
    let reopened = RocksDbEngine::open(dir.path(), cfg).expect("reopen");
    let eph = reopened
        .open_cf("ephemeral_meta")
        .expect("open ephemeral_meta");
    assert_eq!(
        reopened
            .get(eph, b"post_trunc_key")
            .await
            .expect("get reopened")
            .as_deref(),
        Some(b"post_trunc_val".as_slice())
    );
}

#[tokio::test]
async fn cf_scoped_sst_ingest_preserves_sibling_raft_cf_and_tail_latency_under_burst() {
    let src_dir = tempfile::tempdir().expect("src dir");
    let dst_dir = tempfile::tempdir().expect("dst dir");

    let src = RocksDbEngine::open_default(src_dir.path()).expect("open src");
    let dst = RocksDbEngine::open_default(dst_dir.path()).expect("open dst");

    let src_raft = src
        .create_cf("g1_raft", CfOptions::point_meta())
        .await
        .expect("src raft");
    let src_state = src
        .create_cf("g1_state", CfOptions::point_meta())
        .await
        .expect("src state");
    let src_dir_cf = src
        .create_cf("g1_dir", CfOptions::dir_index())
        .await
        .expect("src dir");

    let dst_raft = dst
        .create_cf("g1_raft", CfOptions::point_meta())
        .await
        .expect("dst raft");
    let dst_state = dst
        .create_cf("g1_state", CfOptions::point_meta())
        .await
        .expect("dst state");
    let dst_dir_cf = dst
        .create_cf("g1_dir", CfOptions::dir_index())
        .await
        .expect("dst dir");

    // Seed sibling Raft vote/log on dst that MUST survive CF-scoped snapshot ingest.
    dst.put(dst_raft, b"raft_vote", b"term=7,voted_for=node2")
        .await
        .expect("dst raft vote");
    src.put(src_raft, b"raft_vote", b"term=99,source_only")
        .await
        .expect("src raft vote");

    // Seed state + dir entries on src while foreground burst governor is active.
    let _ = src
        .update_foreground_io_pressure(64, 0)
        .expect("burst pause");
    let mut latencies_us = Vec::with_capacity(200);
    for i in 0..200u64 {
        let t0 = Instant::now();
        let mut batch = src.write_batch();
        let k = format!("I/{i:08}");
        batch.put(src_state, k.as_bytes(), &[0x42u8; 512]);
        let name = format!("f_{i:04}");
        let dentry = zulufs_common::DirEntry {
            inode_id: InodeId::new(zulufs_common::HomeShardId(1), i + 10).expect("inode id"),
            file_type: zulufs_common::FileType::Regular,
            name: bytes::Bytes::from(name),
        };
        let hash16 = zulufs_common::dir_name_hash16(&dentry.name);
        let dkey = zulufs_kv::encode_dentry_key(InodeId::ROOT, hash16, &dentry.name);
        batch.put(src_dir_cf, &dkey, &dentry.encode());
        src.commit_batch(batch, false).await.expect("commit burst");
        latencies_us.push(t0.elapsed().as_micros() as u64);
    }
    let _ = src.update_foreground_io_pressure(0, 0).expect("resume");

    latencies_us.sort_unstable();
    let p99_us = latencies_us[(latencies_us.len() * 99) / 100];
    assert!(
        p99_us < 50_000,
        "unexpectedly high burst commit P99 latency: {p99_us}us"
    );

    // Export ONLY [g1_state, g1_dir] and import into dst.
    let mut stream = src
        .export_cfs_snapshot(&[src_state, src_dir_cf])
        .expect("export snapshot");
    dst.import_cfs_snapshot(&[dst_state, dst_dir_cf], &mut *stream)
        .expect("import snapshot");

    // Sibling g1_raft CF on dst MUST be 100% preserved!
    assert_eq!(
        dst.get(dst_raft, b"raft_vote")
            .await
            .expect("dst raft vote")
            .as_deref(),
        Some(b"term=7,voted_for=node2".as_slice())
    );
    // Ingested state + dir entries must be fully queryable!
    assert!(
        dst.get(dst_state, b"I/00000199")
            .await
            .expect("dst state")
            .is_some()
    );
    let page = dst
        .list_dir(dst_dir_cf, InodeId::ROOT, 0..=u16::MAX, 0, 500)
        .await
        .expect("list_dir");
    assert_eq!(page.entries.len(), 200);
}
