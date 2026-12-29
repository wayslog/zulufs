//! Milestone M3 (Issue `#4`) Storage-Layer CRAQ Chaos, Pipelining, Silent Bit-Rot Scrubber,
//! `Splice Handshake`, `4a/4b` Catch-Up, and `CraqHydrateRedirect` Verification Suite.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

use bytes::Bytes;
use zulufs_common::{
    CHUNK_STATE_DIRTY, ChainEntry, ChainEpoch, ChainId, ChainTable, ChunkId, ChunkVersion,
    CraqFetchChunkDigestReq, CraqFetchChunkDigestResp, CraqFetchMutationLogReq,
    CraqFetchMutationLogResp, CraqHydrateRedirectReq, CraqHydrateRedirectResp, HomeShardId, HostId,
    InodeId, RackId, RpcOpCode, SUBBLOCK_SIZE_BYTES, SlotTier, StorageDeleteChunkReq,
    StorageDeleteChunkResp, StorageReadChunkReq, StorageReadChunkResp, StorageTruncateChunkReq,
    StorageWriteChunkReq, StorageWriteChunkResp, TINY_KV_MAX_BYTES, TargetId, TargetInfo,
    TargetState, WIRE_FLAG_MUTATING, WireFrameHeader, WireWriteChecksums, ZulufsError,
};
use zulufs_io::{AlignedBufferPool, BufClass, BufferPoolConfig, HopChannel, IoDriver};
use zulufs_kv::{KvEngine, MemoryEngine};
use zulufs_storage::{
    BackgroundScrubber, DurableWriteReq, ReadRangeReq, StorageRpcServer, StorageRpcServerConfig,
    StorageTarget, StorageTargetConfig, WriteChecksums,
};
use zulufs_transport::{
    DualModeConfig, DualModeTransport, EndpointAddr, RmaBufferOwner, TcpTransport,
};

fn wire_cs(offset: u32, data: &[u8]) -> WireWriteChecksums {
    let cs = WriteChecksums::compute(offset, data);
    WireWriteChecksums {
        head_edge_crc32c: cs.head_edge_crc32c,
        interior_block_crc32c: cs.interior_block_crc32c,
        tail_edge_crc32c: cs.tail_edge_crc32c,
    }
}

struct TestReplica {
    srv: Arc<StorageRpcServer<MemoryEngine>>,
    _dir: tempfile::TempDir,
}

async fn spawn_replica(tid: u32) -> TestReplica {
    let td = tempfile::tempdir().unwrap();
    let mut tcfg = StorageTargetConfig::miniaturized_for_test(td.path());
    tcfg.target_id = TargetId(tid);
    tcfg.virtual_slices = 4;
    tcfg.workers = 2;
    tcfg.direct_io = false;
    tcfg.sync_wal = false;
    tcfg.sync_data_on_write = false;
    tcfg.buffer_pool_config.super_region_bytes = 64 * 1024 * 1024;
    let kv = Arc::new(MemoryEngine::new());
    let driver = IoDriver::with_default_portable().unwrap();
    let target = Arc::new(StorageTarget::open_with_kv(tcfg, kv, driver).await.unwrap());
    let scfg = StorageRpcServerConfig {
        target_id: TargetId(tid),
        host_id: HostId(tid),
        bind_addr: "127.0.0.1:0".into(),
        meta_endpoints: Vec::new(),
        boot_instance_id: 2000 + u64::from(tid),
        heartbeat_interval: Duration::from_secs(60),
    };
    let srv = StorageRpcServer::start_with_dram_ring(
        scfg,
        target,
        zulufs_storage::Tier0DramRingConfig::miniaturized_for_test(16 * 1024 * 1024),
    )
    .await
    .unwrap();
    TestReplica { srv, _dir: td }
}

type ChainSpec = (ChainId, ChainEpoch, Vec<TargetId>, Option<TargetId>, bool);

fn build_chain_table(
    table_epoch: u64,
    replicas: &[&TestReplica],
    chains: Vec<ChainSpec>,
) -> ChainTable {
    let mut ct = ChainTable {
        table_epoch,
        ..ChainTable::default()
    };
    for r in replicas {
        let tid = r.srv.target_id();
        ct.targets.insert(
            tid,
            TargetInfo {
                target_id: tid,
                host_id: HostId(tid.0),
                rack_id: RackId(tid.0 as u16),
                endpoint: r.srv.endpoint().as_str().to_owned(),
                state: TargetState::HealthyActive,
                capacity_bytes: 1_000_000_000,
                free_bytes: 900_000_000,
                boot_instance_id: 2000 + u64::from(tid.0),
            },
        );
    }
    for (cid, ep, members, learner, ro_deg) in chains {
        ct.chains.insert(
            cid,
            ChainEntry {
                chain_id: cid,
                chain_epoch: ep,
                last_serving: members.clone(),
                members,
                tail_learner: learner,
                read_only_degraded: ro_deg,
            },
        );
    }
    ct
}

fn install_table(replicas: &[&TestReplica], ct: &ChainTable) {
    for r in replicas {
        r.srv.set_test_lease_and_table(ct.clone());
    }
}

#[allow(clippy::too_many_arguments)]
async fn rpc_write(
    client: &Arc<DualModeTransport>,
    pool: &AlignedBufferPool,
    ep: &EndpointAddr,
    chain_id: ChainId,
    chain_epoch: ChainEpoch,
    chunk_id: ChunkId,
    offset: u32,
    data: &[u8],
    truncate_seq: u32,
    min_valid_truncate_seq: u32,
) -> zulufs_common::Result<StorageWriteChunkResp> {
    let cs = wire_cs(offset, data);
    let hdr = WireFrameHeader::new(
        RpcOpCode::StorageWriteChunk as u16,
        WIRE_FLAG_MUTATING,
        0,
        chain_epoch,
        ChunkVersion::ZERO,
        0,
        0,
    )
    .with_chain_scope(chain_id, chain_epoch, false);

    let resp_bytes = if data.len() <= TINY_KV_MAX_BYTES {
        let req = StorageWriteChunkReq {
            chain_id,
            chain_epoch,
            chunk_id,
            offset,
            len: data.len() as u32,
            truncate_seq,
            min_valid_truncate_seq,
            commit_immediately: true,
            stream_id: 0,
            stream_base_offset: None,
            checksums: cs,
            inline_data: Some(data.to_vec()),
            rma_window: None,
        };
        let payload = Bytes::from(zulufs_common::encode_compact(&req).unwrap());
        client.call_rpc(ep, hdr, payload).await?
    } else {
        let mut buf = pool
            .alloc(HopChannel::ClientHop1, BufClass::for_len(data.len())?)
            .unwrap();
        buf[..data.len()].copy_from_slice(data);
        let frozen = buf.freeze_len(data.len()).unwrap();
        let (raw, _owner) = client
            .call_rpc_with_rma(
                ep,
                hdr,
                RmaBufferOwner::ReadOnly(frozen),
                data.len() as u32,
                |win| {
                    let req = StorageWriteChunkReq {
                        chain_id,
                        chain_epoch,
                        chunk_id,
                        offset,
                        len: data.len() as u32,
                        truncate_seq,
                        min_valid_truncate_seq,
                        commit_immediately: true,
                        stream_id: 0,
                        stream_base_offset: None,
                        checksums: cs.clone(),
                        inline_data: None,
                        rma_window: Some(win),
                    };
                    Ok(Bytes::from(zulufs_common::encode_compact(&req).unwrap()))
                },
            )
            .await?;
        raw
    };
    Ok(zulufs_common::decode_compact(&resp_bytes).unwrap())
}

#[allow(clippy::too_many_arguments)]
async fn rpc_read(
    client: &Arc<DualModeTransport>,
    pool: &AlignedBufferPool,
    ep: &EndpointAddr,
    chain_id: ChainId,
    chain_epoch: ChainEpoch,
    chunk_id: ChunkId,
    offset: u32,
    len: u32,
    min_valid_truncate_seq: u32,
) -> zulufs_common::Result<(StorageReadChunkResp, Vec<u8>)> {
    let hdr = WireFrameHeader::new(
        RpcOpCode::StorageReadChunk as u16,
        0,
        0,
        chain_epoch,
        ChunkVersion::ZERO,
        0,
        0,
    )
    .with_chain_scope(chain_id, chain_epoch, true);
    if len as usize <= TINY_KV_MAX_BYTES {
        let req = StorageReadChunkReq {
            chain_id,
            chain_epoch,
            chunk_id,
            offset,
            len,
            min_valid_truncate_seq,
            rma_window: None,
        };
        let raw = client
            .call_rpc(
                ep,
                hdr,
                Bytes::from(zulufs_common::encode_compact(&req).unwrap()),
            )
            .await?;
        let resp: StorageReadChunkResp = zulufs_common::decode_compact(&raw).unwrap();
        let bytes = resp.inline_data.clone().unwrap_or_default();
        Ok((resp, bytes))
    } else {
        let rbuf = pool
            .alloc(HopChannel::ReadStaging, BufClass::for_len(len as usize)?)
            .unwrap();
        let (raw, owner) = client
            .call_rpc_with_rma(ep, hdr, RmaBufferOwner::WriteOnly(rbuf), len, |win| {
                let req = StorageReadChunkReq {
                    chain_id,
                    chain_epoch,
                    chunk_id,
                    offset,
                    len,
                    min_valid_truncate_seq,
                    rma_window: Some(win),
                };
                Ok(Bytes::from(zulufs_common::encode_compact(&req).unwrap()))
            })
            .await?;
        let resp: StorageReadChunkResp = zulufs_common::decode_compact(&raw).unwrap();
        let RmaBufferOwner::WriteOnly(filled) = owner else {
            unreachable!();
        };
        let bytes = filled[..resp.bytes_read as usize].to_vec();
        Ok((resp, bytes))
    }
}

async fn rpc_truncate(
    client: &Arc<DualModeTransport>,
    ep: &EndpointAddr,
    chain_id: ChainId,
    chain_epoch: ChainEpoch,
    chunk_id: ChunkId,
    new_len: u32,
    truncate_seq: u32,
) -> zulufs_common::Result<()> {
    let req = StorageTruncateChunkReq {
        chain_id,
        chain_epoch,
        chunk_id,
        new_len,
        truncate_seq,
    };
    let hdr = WireFrameHeader::new(
        RpcOpCode::StorageTruncateChunk as u16,
        0,
        0,
        chain_epoch,
        ChunkVersion::ZERO,
        0,
        0,
    )
    .with_chain_scope(chain_id, chain_epoch, false);
    let _ = client
        .call_rpc(
            ep,
            hdr,
            Bytes::from(zulufs_common::encode_compact(&req).unwrap()),
        )
        .await?;
    Ok(())
}

async fn rpc_delete(
    client: &Arc<DualModeTransport>,
    ep: &EndpointAddr,
    chain_id: ChainId,
    chain_epoch: ChainEpoch,
    chunk_id: ChunkId,
    cutoff_truncate_seq: Option<u32>,
) -> zulufs_common::Result<StorageDeleteChunkResp> {
    let req = StorageDeleteChunkReq {
        chain_id,
        chain_epoch,
        chunk_id,
        cutoff_truncate_seq,
    };
    let hdr = WireFrameHeader::new(
        RpcOpCode::StorageDeleteChunk as u16,
        0,
        0,
        chain_epoch,
        ChunkVersion::ZERO,
        0,
        0,
    )
    .with_chain_scope(chain_id, chain_epoch, false);
    let raw = client
        .call_rpc(
            ep,
            hdr,
            Bytes::from(zulufs_common::encode_compact(&req).unwrap()),
        )
        .await?;
    Ok(zulufs_common::decode_compact(&raw).unwrap())
}

#[tokio::test]
async fn craq_disjoint_2m_parallel_pipeline_post_crc_stamping_and_hop_isolation() {
    let r1 = spawn_replica(1).await;
    let r2 = spawn_replica(2).await;
    let r3 = spawn_replica(3).await;
    let reps = [&r1, &r2, &r3];
    let ct = build_chain_table(
        1,
        &reps,
        vec![(
            ChainId(1),
            ChainEpoch(1),
            vec![TargetId(1), TargetId(2), TargetId(3)],
            None,
            false,
        )],
    );
    install_table(&reps, &ct);

    let client = DualModeTransport::tcp_only(TcpTransport::new(), DualModeConfig::default());
    let pool = Arc::new(AlignedBufferPool::new(BufferPoolConfig::default()).unwrap());
    let ino = InodeId::new(HomeShardId(0), 1001).unwrap();
    let cid = ChunkId::new(ino, 0);

    // 1. Post-CRC version stamping (`0` version holes on corrupted client write):
    //    Send a write with intentionally bogus CRC32C -> MUST fail BEFORE stamping any SliceSeq!
    let seq_before = r1
        .srv
        .target()
        .slice_stats(r1.srv.target().slice_for_chunk(cid))
        .await
        .unwrap()
        .next_seq;
    let bad_req = StorageWriteChunkReq {
        chain_id: ChainId(1),
        chain_epoch: ChainEpoch(1),
        chunk_id: cid,
        offset: 0,
        len: 4096,
        truncate_seq: 0,
        min_valid_truncate_seq: 0,
        commit_immediately: true,
        stream_id: 0,
        stream_base_offset: None,
        checksums: WireWriteChecksums {
            head_edge_crc32c: None,
            interior_block_crc32c: vec![0xDEAD_BEEF],
            tail_edge_crc32c: None,
        },
        inline_data: Some(vec![0x11u8; 4096]),
        rma_window: None,
    };
    let bad_hdr = WireFrameHeader::new(
        RpcOpCode::StorageWriteChunk as u16,
        WIRE_FLAG_MUTATING,
        0,
        ChainEpoch(1),
        ChunkVersion::ZERO,
        0,
        0,
    )
    .with_chain_scope(ChainId(1), ChainEpoch(1), false);
    let err = client
        .call_rpc(
            r1.srv.endpoint(),
            bad_hdr,
            Bytes::from(zulufs_common::encode_compact(&bad_req).unwrap()),
        )
        .await
        .expect_err("corrupted CRC write must fail before stamping");
    assert!(matches!(err, ZulufsError::ChecksumMismatch { .. }));
    let seq_after_bad = r1
        .srv
        .target()
        .slice_stats(r1.srv.target().slice_for_chunk(cid))
        .await
        .unwrap()
        .next_seq;
    assert_eq!(
        seq_after_bad, seq_before,
        "rejected bad-CRC write must allocate ZERO SliceSeq version holes"
    );

    // 2. Concurrent disjoint `2 MiB` sub-block pipelining (`sb 0..4` on the SAME chunk in parallel!):
    //    Exercises parallel NVMe I/O + strict ascending prefix-complete CommitClean + Hop-1/2/3 isolation.
    let t_pipe = Instant::now();
    let mut handles = Vec::new();
    for sb in 0..4u32 {
        let c = Arc::clone(&client);
        let p = Arc::clone(&pool);
        let ep = r1.srv.endpoint().clone();
        handles.push(tokio::spawn(async move {
            let payload = vec![0x20u8 + sb as u8; SUBBLOCK_SIZE_BYTES];
            rpc_write(
                &c,
                &p,
                &ep,
                ChainId(1),
                ChainEpoch(1),
                cid,
                sb * SUBBLOCK_SIZE_BYTES as u32,
                &payload,
                0,
                0,
            )
            .await
            .unwrap()
        }));
    }
    let mut versions = Vec::new();
    for h in handles {
        let resp = h.await.unwrap();
        assert!(resp.committed);
        versions.push(resp.version);
    }
    let _pipe_elapsed = t_pipe.elapsed();

    // Every replica (`Head`, `Mid`, `Tail`) MUST have clean state (`dirty_subblock_mask == 0`,
    // `logical_byte_len == 8 MiB`, `subblock_valid_bitmap == 0xF`) and bit-exact bytes!
    for r in &reps {
        let meta = r
            .srv
            .target()
            .meta_store()
            .get_chunk_meta(&**r.srv.target().kv(), ChainId(1), cid)
            .await
            .unwrap()
            .expect("chunk meta persisted on replica");
        assert_eq!(meta.logical_byte_len, 4 * SUBBLOCK_SIZE_BYTES as u32);
        assert_eq!(meta.subblock_valid_bitmap, 0b1111);
        assert_eq!(meta.dirty_subblock_mask, 0);
        assert_eq!(meta.state_flags & CHUNK_STATE_DIRTY, 0);
        assert_eq!(meta.tier, SlotTier::Medium2M);
        let dsh = r
            .srv
            .target()
            .meta_store()
            .scan_dirty_shadows_for_chunk(&**r.srv.target().kv(), ChainId(1), cid)
            .await
            .unwrap();
        assert!(
            dsh.is_empty(),
            "all dsh/ shadows must be retired after CommitClean"
        );

        for sb in 0..4u32 {
            let (resp, bytes) = rpc_read(
                &client,
                &pool,
                r.srv.endpoint(),
                ChainId(1),
                ChainEpoch(1),
                cid,
                sb * SUBBLOCK_SIZE_BYTES as u32,
                SUBBLOCK_SIZE_BYTES as u32,
                0,
            )
            .await
            .unwrap();
            assert_eq!(resp.bytes_read, SUBBLOCK_SIZE_BYTES as u32);
            assert!(bytes.iter().all(|&b| b == 0x20 + sb as u8));
        }
    }

    for r in reps {
        r.srv.shutdown();
    }
}

#[tokio::test]
async fn craq_silent_bitrot_failover_and_background_scrubber_under_dma_pins() {
    let r1 = spawn_replica(1).await;
    let r2 = spawn_replica(2).await;
    let r3 = spawn_replica(3).await;
    let reps = [&r1, &r2, &r3];
    let ct = build_chain_table(
        1,
        &reps,
        vec![(
            ChainId(1),
            ChainEpoch(1),
            vec![TargetId(1), TargetId(2), TargetId(3)],
            None,
            false,
        )],
    );
    install_table(&reps, &ct);

    let client = DualModeTransport::tcp_only(TcpTransport::new(), DualModeConfig::default());
    let pool = Arc::new(AlignedBufferPool::new(BufferPoolConfig::default()).unwrap());

    // 1. Write a `<= 64 KiB` `v == 1` `TinyKV` chunk AND a `128 KiB` `SubSlot256K` chunk.
    let cid_tiny = ChunkId::new(InodeId::new(HomeShardId(0), 2001).unwrap(), 0);
    let tiny_data = vec![0x5Au8; 16 * 1024];
    let w_tiny = rpc_write(
        &client,
        &pool,
        r1.srv.endpoint(),
        ChainId(1),
        ChainEpoch(1),
        cid_tiny,
        0,
        &tiny_data,
        0,
        0,
    )
    .await
    .unwrap();
    assert_eq!(w_tiny.tier, SlotTier::TinyKv);

    let cid_256k = ChunkId::new(InodeId::new(HomeShardId(0), 2002).unwrap(), 0);
    let data_256k = vec![0xA5u8; 128 * 1024];
    let w_256k = rpc_write(
        &client,
        &pool,
        r1.srv.endpoint(),
        ChainId(1),
        ChainEpoch(1),
        cid_256k,
        0,
        &data_256k,
        0,
        0,
    )
    .await
    .unwrap();
    assert_eq!(w_256k.tier, SlotTier::SubSlot256K);

    // 2. Corrupt `cid_tiny` payload in `r2`'s `tiny_kv` CF directly (simulating silent bit-rot!).
    let r2_tiny_meta = r2
        .srv
        .target()
        .meta_store()
        .get_chunk_meta(&**r2.srv.target().kv(), ChainId(1), cid_tiny)
        .await
        .unwrap()
        .unwrap();
    let tiny_key = zulufs_storage::engine::tiny_kv_store::encode_tiny_kv_key(
        ChainId(1),
        cid_tiny,
        r2_tiny_meta.committed_version,
    );
    let tiny_cf = r2.srv.target().meta_store().cfs().tiny_kv;
    let mut raw_tiny = r2
        .srv
        .target()
        .kv()
        .get(tiny_cf, &tiny_key)
        .await
        .unwrap()
        .unwrap()
        .to_vec();
    let flip_idx = raw_tiny.len() - 1;
    raw_tiny[flip_idx] ^= 0xFF;
    r2.srv
        .target()
        .kv()
        .put(tiny_cf, &tiny_key, &raw_tiny)
        .await
        .unwrap();

    // Direct local read on r2 MUST detect `ChecksumMismatch`!
    let err_r2 = r2
        .srv
        .target()
        .read_range_scoped(
            ChainId(1),
            ReadRangeReq {
                chunk_id: cid_tiny,
                offset: 0,
                len: tiny_data.len() as u32,
            },
            0,
        )
        .await
        .expect_err("corrupted TinyKV must trigger ChecksumMismatch");
    assert!(matches!(err_r2, ZulufsError::ChecksumMismatch { .. }));

    // Client RPC `StorageReadChunk` to r2 MUST seamlessly fail over to healthy peer AND repair
    // `cid_tiny` in place while preserving exact `committed_version` and `SlotTier::TinyKv`!
    let (_resp, repaired_bytes) = rpc_read(
        &client,
        &pool,
        r2.srv.endpoint(),
        ChainId(1),
        ChainEpoch(1),
        cid_tiny,
        0,
        tiny_data.len() as u32,
        0,
    )
    .await
    .unwrap();
    assert_eq!(repaired_bytes, tiny_data);

    let r2_meta_after = r2
        .srv
        .target()
        .meta_store()
        .get_chunk_meta(&**r2.srv.target().kv(), ChainId(1), cid_tiny)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        r2_meta_after.committed_version,
        r2_tiny_meta.committed_version
    );
    assert_eq!(
        r2_meta_after.tier,
        SlotTier::TinyKv,
        "in-place TinyKV bit-rot repair must preserve v=1 TinyKV tier without promoting"
    );
    let rd_local_after = r2
        .srv
        .target()
        .read_range_scoped(
            ChainId(1),
            ReadRangeReq {
                chunk_id: cid_tiny,
                offset: 0,
                len: tiny_data.len() as u32,
            },
            0,
        )
        .await
        .unwrap();
    assert_eq!(rd_local_after.data.as_ref(), tiny_data.as_slice());

    // 3. Corrupt `cid_256k` on disk in `r3`'s segment file (leaving CRC header intact -> silent bit-rot!)
    //    AND hold a live `ChunkDmaReadLease` pin during `BackgroundScrubber` snapshot verification!
    let r3_meta_before = r3
        .srv
        .target()
        .meta_store()
        .get_chunk_meta(&**r3.srv.target().kv(), ChainId(1), cid_256k)
        .await
        .unwrap()
        .unwrap();
    let addr = r3_meta_before.single_slot_addr.unwrap();
    let slice_id = r3.srv.target().slice_for_chunk(cid_256k);
    let seg_path = r3
        .srv
        .target()
        .config()
        .durable_segment_path(slice_id, addr.segment_id);
    let layout = r3.srv.target().config().segment_layout().unwrap();
    let data_off = (addr.unit_index as u64) * (zulufs_common::SUBSLOT_256K_BYTES as u64);
    let file_off = layout.data_file_offset(data_off);
    {
        use std::io::{Seek, SeekFrom, Write};
        let mut f = std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .open(&seg_path)
            .unwrap();
        f.seek(SeekFrom::Start(file_off)).unwrap();
        f.write_all(&[0x00u8; 64]).unwrap();
        f.sync_all().unwrap();
    }

    // Hold a live DMA pin on `cid_tiny` while running `r3.srv.run_scrubber_pass`:
    let (_pin_meta, _dma_lease) = r3
        .srv
        .target()
        .acquire_dma_read_lease_scoped(ChainId(1), cid_tiny)
        .await
        .unwrap();
    let scrub_report = r3.srv.run_scrubber_pass(Duration::ZERO).await.unwrap();
    assert!(
        scrub_report.bitmap_report.mismatches.is_empty(),
        "snapshot bitmap verification must have 0 mismatches under live DMA pins: {:?}",
        scrub_report.bitmap_report.mismatches
    );
    assert_eq!(scrub_report.corrupt_chunks_detected, 1);
    assert_eq!(scrub_report.chunks_repaired, 1);
    assert!(scrub_report.repair_errors.is_empty());

    // Verify `r3` repaired `cid_256k` in place with preserved `committed_version` and valid data!
    let r3_meta_after = r3
        .srv
        .target()
        .meta_store()
        .get_chunk_meta(&**r3.srv.target().kv(), ChainId(1), cid_256k)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        r3_meta_after.committed_version,
        r3_meta_before.committed_version
    );
    let r3_rd_after = r3
        .srv
        .target()
        .read_range_scoped(
            ChainId(1),
            ReadRangeReq {
                chunk_id: cid_256k,
                offset: 0,
                len: data_256k.len() as u32,
            },
            0,
        )
        .await
        .unwrap();
    assert_eq!(r3_rd_after.data.as_ref(), data_256k.as_slice());

    // Also verify `BackgroundScrubber::verify_snapshot_bitmaps` directly while a pending CoW
    // reclaim is pinned and then dropped!
    let cid_pin = ChunkId::new(InodeId::new(HomeShardId(0), 2003).unwrap(), 0);
    let _ = rpc_write(
        &client,
        &pool,
        r1.srv.endpoint(),
        ChainId(1),
        ChainEpoch(1),
        cid_pin,
        0,
        &vec![0x11u8; 128 * 1024],
        0,
        0,
    )
    .await
    .unwrap();
    let (_, pin_guard) = r1
        .srv
        .target()
        .acquire_dma_read_lease_scoped(ChainId(1), cid_pin)
        .await
        .unwrap();
    // CoW overwrite while pinned -> old SubSlot256K enters `pending_reclaims`!
    let _ = rpc_write(
        &client,
        &pool,
        r1.srv.endpoint(),
        ChainId(1),
        ChainEpoch(1),
        cid_pin,
        0,
        &vec![0x22u8; 128 * 1024],
        0,
        0,
    )
    .await
    .unwrap();
    let scrubber = BackgroundScrubber::new(Arc::clone(r1.srv.target()), Duration::ZERO);
    let bmp_while_pinned = scrubber.verify_snapshot_bitmaps().await.unwrap();
    assert!(
        bmp_while_pinned.mismatches.is_empty(),
        "pinned pending_reclaims must cause ZERO false-positive bitmap mismatches: {:?}",
        bmp_while_pinned.mismatches
    );
    drop(pin_guard);
    r1.srv.target().reap_all_unpinned_reclaims().await.unwrap();
    let bmp_after_reap = scrubber.verify_snapshot_bitmaps().await.unwrap();
    assert!(bmp_after_reap.mismatches.is_empty());

    for r in reps {
        r.srv.shutdown();
    }
}

#[tokio::test]
async fn craq_chaos_linearizability_splice_tail_delete_non_resurrection_and_4a_4b_digest() {
    let r1 = spawn_replica(1).await;
    let r2 = spawn_replica(2).await;
    let r3 = spawn_replica(3).await;
    let r4 = spawn_replica(4).await;

    let reps_3 = [&r1, &r2, &r3];
    let ct1 = build_chain_table(
        1,
        &reps_3,
        vec![(
            ChainId(1),
            ChainEpoch(1),
            vec![TargetId(1), TargetId(2), TargetId(3)],
            None,
            false,
        )],
    );
    install_table(&reps_3, &ct1);

    let client = DualModeTransport::tcp_only(TcpTransport::new(), DualModeConfig::default());
    let pool = Arc::new(AlignedBufferPool::new(BufferPoolConfig::default()).unwrap());

    // Deterministic oracle tracking authoritative committed bytes per chunk on `ChainId(1)`.
    let mut oracle: BTreeMap<ChunkId, Vec<u8>> = BTreeMap::new();
    let cid_a = ChunkId::new(InodeId::new(HomeShardId(0), 3001).unwrap(), 0);
    let cid_b = ChunkId::new(InodeId::new(HomeShardId(0), 3002).unwrap(), 0);
    let cid_del = ChunkId::new(InodeId::new(HomeShardId(0), 3003).unwrap(), 0);

    // 1. Mixed `< 4 KiB` unaligned, `256 KiB`, `2 MiB` overwrites, and `truncate` + re-grow!
    let small_v1 = b"unaligned-333-bytes-prefix".repeat(10);
    rpc_write(
        &client,
        &pool,
        r1.srv.endpoint(),
        ChainId(1),
        ChainEpoch(1),
        cid_a,
        0,
        &small_v1,
        0,
        0,
    )
    .await
    .unwrap();
    oracle.insert(cid_a, small_v1.clone());

    // Unaligned overwrite at offset 123 (promoting TinyKV -> SubSlot256K).
    let patch_unaligned = vec![0x99u8; 517];
    rpc_write(
        &client,
        &pool,
        r1.srv.endpoint(),
        ChainId(1),
        ChainEpoch(1),
        cid_a,
        123,
        &patch_unaligned,
        0,
        0,
    )
    .await
    .unwrap();
    {
        let buf = oracle.get_mut(&cid_a).unwrap();
        if buf.len() < 123 + patch_unaligned.len() {
            buf.resize(123 + patch_unaligned.len(), 0);
        }
        buf[123..123 + patch_unaligned.len()].copy_from_slice(&patch_unaligned);
    }

    // Grow into Medium2M (`2 MiB`), truncate to `6000` (unaligned 4 KiB sector CoW), then re-grow!
    let two_m = vec![0x44u8; SUBBLOCK_SIZE_BYTES];
    rpc_write(
        &client,
        &pool,
        r1.srv.endpoint(),
        ChainId(1),
        ChainEpoch(1),
        cid_b,
        0,
        &two_m,
        0,
        0,
    )
    .await
    .unwrap();
    rpc_truncate(
        &client,
        r1.srv.endpoint(),
        ChainId(1),
        ChainEpoch(1),
        cid_b,
        6000,
        1,
    )
    .await
    .unwrap();
    let regrow = vec![0x77u8; 4096];
    rpc_write(
        &client,
        &pool,
        r1.srv.endpoint(),
        ChainId(1),
        ChainEpoch(1),
        cid_b,
        8192,
        &regrow,
        1,
        0,
    )
    .await
    .unwrap();
    {
        let mut expected_b = vec![0u8; 8192 + 4096];
        expected_b[..6000].fill(0x44);
        expected_b[8192..8192 + 4096].fill(0x77);
        oracle.insert(cid_b, expected_b);
    }

    // Write `cid_del` on all 3 replicas.
    rpc_write(
        &client,
        &pool,
        r1.srv.endpoint(),
        ChainId(1),
        ChainEpoch(1),
        cid_del,
        0,
        &vec![0xCCu8; 8192],
        0,
        0,
    )
    .await
    .unwrap();
    oracle.insert(cid_del, vec![0xCCu8; 8192]);

    // 2. Simulate Mid/Head partial failure BEFORE `Epoch 1 -> Epoch 2` Splice Handshake:
    //    - Stage an UNCOMMITTED dirty write on `Head (r1)` strictly above `Tail (r3)` committed version
    //      (simulating a mid-flight client write when `Mid (r2)` crashed).
    //    - Commit a `Delete` of `cid_del` on `Tail (r3)` while `Head (r1)` still has stale `cid_del`
    //      with a pending dirty delete shadow (testing `R4 P0-1`: `SpliceChunkState::Absent` non-resurrection!).
    let r1_a_meta = r1
        .srv
        .target()
        .meta_store()
        .get_chunk_meta(&**r1.srv.target().kv(), ChainId(1), cid_a)
        .await
        .unwrap()
        .unwrap();
    let torn_ver = ChunkVersion::new(
        ChainEpoch(1),
        zulufs_common::SliceSeq(r1_a_meta.committed_version.seq.0 + 50),
    );
    let torn_bytes = Bytes::from(vec![0xEEu8; 4096]);
    r1.srv
        .target()
        .write_durable(DurableWriteReq {
            chain_id: ChainId(1),
            chunk_id: cid_a,
            chain_epoch: ChainEpoch(1),
            offset: 0,
            data: torn_bytes.clone(),
            truncate_seq: 0,
            min_valid_truncate_seq: 0,
            checksums: WriteChecksums::compute(0, &torn_bytes),
            commit_immediately: false,
            hop_channel: HopChannel::ClientHop1,
            assigned_version: Some((torn_ver, r1_a_meta.committed_version)),
        })
        .await
        .unwrap();

    // Tail commits delete of `cid_del`; Head only staged dirty delete (not yet CommitClean!).
    let r1_del_meta = r1
        .srv
        .target()
        .meta_store()
        .get_chunk_meta(&**r1.srv.target().kv(), ChainId(1), cid_del)
        .await
        .unwrap()
        .unwrap();
    let del_ver = ChunkVersion::new(
        ChainEpoch(1),
        zulufs_common::SliceSeq(r1_del_meta.committed_version.seq.0 + 10),
    );
    r1.srv
        .target()
        .stage_dirty_delete_scoped(
            ChainId(1),
            cid_del,
            del_ver,
            r1_del_meta.committed_version,
            None,
        )
        .await
        .unwrap();
    r3.srv
        .target()
        .delete_chunk_if_seq_lt_scoped(ChainId(1), cid_del, None)
        .await
        .unwrap();
    oracle.remove(&cid_del);

    // 3. Crash `r2` (`Mid`) and advance `ChainId(1)` to `Epoch 2: [T1, T3]`!
    r2.srv.shutdown();
    let reps_2 = [&r1, &r3];
    let ct2 = build_chain_table(
        2,
        &reps_2,
        vec![(
            ChainId(1),
            ChainEpoch(2),
            vec![TargetId(1), TargetId(3)],
            None,
            false,
        )],
    );
    install_table(&reps_2, &ct2);

    // Trigger `Epoch 2` write on a new chunk `cid_c` (which MUST run `Splice Handshake` first!)
    // AND concurrently run `Read-Any` on `cid_a` (verifying `VersionArbiter` + `SpliceGate`!).
    let cid_c = ChunkId::new(InodeId::new(HomeShardId(0), 3004).unwrap(), 0);
    let data_c = vec![0x33u8; 32 * 1024];
    let (w_c_res, rd_a_res) = tokio::join!(
        rpc_write(
            &client,
            &pool,
            r1.srv.endpoint(),
            ChainId(1),
            ChainEpoch(2),
            cid_c,
            0,
            &data_c,
            0,
            0,
        ),
        rpc_read(
            &client,
            &pool,
            r1.srv.endpoint(),
            ChainId(1),
            ChainEpoch(2),
            cid_a,
            0,
            oracle[&cid_a].len() as u32,
            0,
        )
    );
    w_c_res.unwrap();
    let (_ra_resp, ra_bytes) = rd_a_res.unwrap();
    assert_eq!(
        ra_bytes, oracle[&cid_a],
        "Splice Handshake must roll back torn Head dirty write and serve exact linearizable bytes"
    );
    oracle.insert(cid_c, data_c);

    // Verify `cid_del` was NOT resurrected on `r1` (deleted cleanly via `SpliceChunkState::Absent`)!
    assert!(
        r1.srv
            .target()
            .meta_store()
            .get_chunk_meta(&**r1.srv.target().kv(), ChainId(1), cid_del)
            .await
            .unwrap()
            .is_none(),
        "Tail-committed Delete MUST NOT resurrect on Head after Splice Handshake"
    );

    // Verify ALL oracle chunks match bit-for-bit across BOTH `r1` and `r3`!
    for (cid, expected) in &oracle {
        for r in &reps_2 {
            let (_resp, got) = rpc_read(
                &client,
                &pool,
                r.srv.endpoint(),
                ChainId(1),
                ChainEpoch(2),
                *cid,
                0,
                expected.len() as u32,
                0,
            )
            .await
            .unwrap();
            assert_eq!(
                &got,
                expected,
                "replica {:?} diverged on {:?}",
                r.srv.target_id(),
                cid
            );
        }
    }

    // 4. Verify `CraqFetchMutationLog` (`clog/` + `e4b_cut_seq`) AND `CraqFetchChunkDigest`
    //    (chain-scoped diff preserving sibling `ChainId(99)` on `r4`)!
    let sibling_cid = ChunkId::new(InodeId::new(HomeShardId(0), 9999).unwrap(), 0);
    let sibling_bytes = Bytes::from(vec![0xABu8; 4096]);
    r4.srv
        .target()
        .write_durable(DurableWriteReq {
            chain_id: ChainId(99),
            chunk_id: sibling_cid,
            chain_epoch: ChainEpoch(1),
            offset: 0,
            data: sibling_bytes.clone(),
            truncate_seq: 0,
            min_valid_truncate_seq: 0,
            checksums: WriteChecksums::compute(0, &sibling_bytes),
            commit_immediately: true,
            hop_channel: HopChannel::AdminBg,
            assigned_version: None,
        })
        .await
        .unwrap();

    // Query `CraqFetchChunkDigest` from Tail (`r3`) for `ChainId(1)`.
    let dig_hdr = WireFrameHeader::new(
        RpcOpCode::CraqFetchChunkDigest as u16,
        0,
        0,
        ChainEpoch(2),
        ChunkVersion::ZERO,
        0,
        0,
    )
    .with_chain_scope(ChainId(1), ChainEpoch(2), true);
    let dig_raw = client
        .call_rpc(
            r3.srv.endpoint(),
            dig_hdr,
            Bytes::from(
                zulufs_common::encode_compact(&CraqFetchChunkDigestReq {
                    chain_id: ChainId(1),
                    chain_epoch: ChainEpoch(2),
                })
                .unwrap(),
            ),
        )
        .await
        .unwrap();
    let dig: CraqFetchChunkDigestResp = zulufs_common::decode_compact(&dig_raw).unwrap();
    assert_eq!(dig.entries.len(), oracle.len());
    assert!(dig.digest_base_seq >= oracle.len() as u64);

    // Query `CraqFetchMutationLog` with `required_chain_epoch = Some(ChainEpoch(2))` -> returns `e4b_cut_seq`!
    let log_hdr = WireFrameHeader::new(
        RpcOpCode::CraqFetchMutationLog as u16,
        0,
        0,
        ChainEpoch(2),
        ChunkVersion::ZERO,
        0,
        0,
    )
    .with_chain_scope(ChainId(1), ChainEpoch(2), false);
    let log_raw = client
        .call_rpc(
            r3.srv.endpoint(),
            log_hdr,
            Bytes::from(
                zulufs_common::encode_compact(&CraqFetchMutationLogReq {
                    chain_id: ChainId(1),
                    chain_epoch: ChainEpoch(2),
                    from_seq: 1,
                    max_entries: 64,
                    required_chain_epoch: Some(ChainEpoch(2)),
                })
                .unwrap(),
            ),
        )
        .await
        .unwrap();
    let log_resp: CraqFetchMutationLogResp = zulufs_common::decode_compact(&log_raw).unwrap();
    assert!(!log_resp.log_expired);
    assert!(log_resp.e4b_cut_seq.is_some());
    assert!(!log_resp.entries.is_empty());

    // 5. Verify server-driven destination-`Head` `CraqHydrateRedirect` (`0x050F`) + existing-chunk
    //    CAS refusal (`R3 P0-3`): hydrate `cid_a` from `ChainId(1)` (Head `r1`) onto `ChainId(2)` (Head `r4`)!
    let reps_all = [&r1, &r3, &r4];
    let ct3 = build_chain_table(
        3,
        &reps_all,
        vec![
            (
                ChainId(1),
                ChainEpoch(2),
                vec![TargetId(1), TargetId(3)],
                None,
                true, // ReadOnlyDegraded old chain!
            ),
            (ChainId(2), ChainEpoch(1), vec![TargetId(4)], None, false),
        ],
    );
    install_table(&reps_all, &ct3);

    let patch = b"-redirect-patch".to_vec();
    let patch_off = oracle[&cid_a].len() as u32;
    let hyd_req = CraqHydrateRedirectReq {
        old_chain_id: ChainId(1),
        old_head_endpoint: r1.srv.endpoint().as_str().to_owned(),
        old_chain_epoch: ChainEpoch(2),
        new_chain_id: ChainId(2),
        new_chain_epoch: ChainEpoch(1),
        chunk_id: cid_a,
        patch_offset: patch_off,
        patch_len: patch.len() as u32,
        truncate_seq: 0,
        min_valid_truncate_seq: 0,
        checksums: wire_cs(patch_off, &patch),
        inline_data: Some(patch.clone()),
        rma_window: None,
    };
    let hyd_hdr = WireFrameHeader::new(
        RpcOpCode::CraqHydrateRedirect as u16,
        WIRE_FLAG_MUTATING,
        0,
        ChainEpoch(1),
        ChunkVersion::ZERO,
        0,
        0,
    )
    .with_chain_scope(ChainId(2), ChainEpoch(1), false);
    let hyd_raw = client
        .call_rpc(
            r4.srv.endpoint(),
            hyd_hdr,
            Bytes::from(zulufs_common::encode_compact(&hyd_req).unwrap()),
        )
        .await
        .unwrap();
    let hyd_resp: CraqHydrateRedirectResp = zulufs_common::decode_compact(&hyd_raw).unwrap();
    assert!(hyd_resp.committed);
    assert_eq!(hyd_resp.logical_byte_len, patch_off + patch.len() as u32);

    // Second concurrent `CraqHydrateRedirect` for the SAME `(ChainId(2), cid_a)` MUST be refused
    // with `ChunkRedirectedRefreshMeta` so a losing writer never clobbers the winner (`R3 P0-3`)!
    let dup_err = client
        .call_rpc(
            r4.srv.endpoint(),
            hyd_hdr,
            Bytes::from(zulufs_common::encode_compact(&hyd_req).unwrap()),
        )
        .await
        .expect_err("duplicate CraqHydrateRedirect must be refused once chunk exists");
    assert!(matches!(
        dup_err,
        ZulufsError::ChunkRedirectedRefreshMeta {
            new_chain_id: Some(ChainId(2)),
            ..
        }
    ));

    // Verify hydrated bytes on `ChainId(2)` AND verify `ChainId(99)` sibling on `r4` is untouched!
    let (_, hyd_got) = rpc_read(
        &client,
        &pool,
        r4.srv.endpoint(),
        ChainId(2),
        ChainEpoch(1),
        cid_a,
        0,
        hyd_resp.logical_byte_len,
        0,
    )
    .await
    .unwrap();
    let mut expected_hyd = oracle[&cid_a].clone();
    expected_hyd.extend_from_slice(&patch);
    assert_eq!(hyd_got, expected_hyd);

    let sib_rd = r4
        .srv
        .target()
        .read_range_scoped(
            ChainId(99),
            ReadRangeReq {
                chunk_id: sibling_cid,
                offset: 0,
                len: 4096,
            },
            0,
        )
        .await
        .unwrap();
    assert_eq!(sib_rd.data.as_ref(), sibling_bytes.as_ref());

    // Verify delete succeeds on `ReadOnlyDegraded` surviving Head (unconditional Graveyard GC!).
    let del_deg = rpc_delete(
        &client,
        r1.srv.endpoint(),
        ChainId(1),
        ChainEpoch(2),
        cid_c,
        None,
    )
    .await
    .unwrap();
    assert!(del_deg.deleted);

    for r in reps_all {
        r.srv.shutdown();
    }
}

#[tokio::test]
async fn craq_mid_stream_head_and_tail_kill_lease_expiry_and_otrunc_superseding_dirty() {
    let r1 = spawn_replica(1).await;
    let r2 = spawn_replica(2).await;
    let r3 = spawn_replica(3).await;
    let all = [&r1, &r2, &r3];

    let ct1 = build_chain_table(
        1,
        &all,
        vec![(
            ChainId(1),
            ChainEpoch(1),
            vec![TargetId(1), TargetId(2), TargetId(3)],
            None,
            false,
        )],
    );
    install_table(&all, &ct1);

    let client = DualModeTransport::tcp_only(TcpTransport::new(), DualModeConfig::default());
    let pool = AlignedBufferPool::new(BufferPoolConfig {
        super_region_bytes: 32 * 1024 * 1024,
        ..BufferPoolConfig::default()
    })
    .unwrap();
    let cid = ChunkId::new(InodeId::new(HomeShardId(0), 4101).unwrap(), 0);

    // 1. Write 2 MiB sub-block 0 across [T1, T2, T3].
    let sb0 = vec![0x11u8; SUBBLOCK_SIZE_BYTES];
    rpc_write(
        &client,
        &pool,
        r1.srv.endpoint(),
        ChainId(1),
        ChainEpoch(1),
        cid,
        0,
        &sb0,
        1,
        1,
    )
    .await
    .unwrap();

    // 2. Stage an uncommitted dirty shadow on `r2` (Mid) at `truncate_seq = 1`, then kill `Head (r1)`
    //    and advance `ChainId(1)` to `Epoch 2: [T2, T3]`.
    let r2_meta = r2
        .srv
        .target()
        .meta_store()
        .get_chunk_meta(&**r2.srv.target().kv(), ChainId(1), cid)
        .await
        .unwrap()
        .unwrap();
    let torn_v = ChunkVersion::new(
        ChainEpoch(1),
        zulufs_common::SliceSeq(r2_meta.committed_version.seq.0 + 7),
    );
    let torn_sb1 = Bytes::from(vec![0x99u8; SUBBLOCK_SIZE_BYTES]);
    r2.srv
        .target()
        .write_durable(DurableWriteReq {
            chain_id: ChainId(1),
            chunk_id: cid,
            chain_epoch: ChainEpoch(1),
            offset: SUBBLOCK_SIZE_BYTES as u32,
            data: torn_sb1.clone(),
            truncate_seq: 1,
            min_valid_truncate_seq: 1,
            checksums: WriteChecksums::compute(SUBBLOCK_SIZE_BYTES as u32, &torn_sb1),
            commit_immediately: false,
            hop_channel: HopChannel::ChainHop2,
            assigned_version: Some((torn_v, r2_meta.committed_version)),
        })
        .await
        .unwrap();

    // Kill `Head (r1)` -> verify shut-down replica immediately clears lease (`TargetLeaseExpired`)!
    r1.srv.shutdown();
    let ep_r1 = r1.srv.endpoint().clone();
    assert!(
        !r1.srv.is_locally_readable(),
        "shutdown Head must immediately clear local TargetLeaseAnchor"
    );
    let stale_rd = rpc_read(
        &client,
        &pool,
        &ep_r1,
        ChainId(1),
        ChainEpoch(1),
        cid,
        0,
        4096,
        1,
    )
    .await;
    assert!(
        stale_rd.is_err(),
        "killed Head must not serve stale Read-Any"
    );

    let reps2 = [&r2, &r3];
    let ct2 = build_chain_table(
        2,
        &reps2,
        vec![(
            ChainId(1),
            ChainEpoch(2),
            vec![TargetId(2), TargetId(3)],
            None,
            false,
        )],
    );
    install_table(&reps2, &ct2);

    // 3. `O_TRUNC` (`truncate_seq = 2`, `min_valid_truncate_seq = 2`) writing a fresh small
    //    `TinyKV v=1` payload onto new `Head (r2)` MUST supersede any prior data/shadows cleanly (`P0-4`)!
    let fresh_small = b"post-head-kill-otrunc-tinykv".to_vec();
    let w_trunc = rpc_write(
        &client,
        &pool,
        r2.srv.endpoint(),
        ChainId(1),
        ChainEpoch(2),
        cid,
        0,
        &fresh_small,
        2,
        2,
    )
    .await
    .unwrap();
    assert!(w_trunc.committed);
    assert_eq!(w_trunc.tier, SlotTier::TinyKv);
    assert_eq!(w_trunc.logical_byte_len, fresh_small.len() as u32);

    for r in &reps2 {
        let (_, got) = rpc_read(
            &client,
            &pool,
            r.srv.endpoint(),
            ChainId(1),
            ChainEpoch(2),
            cid,
            0,
            fresh_small.len() as u32,
            2,
        )
        .await
        .unwrap();
        assert_eq!(got, fresh_small);
    }

    // 4. Now kill `Tail (r3)` and promote `r2` to surviving `[T2]` (`Epoch 3`, writable with `read_only_degraded = false`
    //    for single-node splice test): Splice Handshake on new `Tail (r2)` completes and reads succeed!
    r3.srv.shutdown();
    let reps3 = [&r2];
    let ct3 = build_chain_table(
        3,
        &reps3,
        vec![(ChainId(1), ChainEpoch(3), vec![TargetId(2)], None, false)],
    );
    install_table(&reps3, &ct3);

    let post_tail_kill = b"post-tail-kill-surviving-data".to_vec();
    let w3 = rpc_write(
        &client,
        &pool,
        r2.srv.endpoint(),
        ChainId(1),
        ChainEpoch(3),
        cid,
        0,
        &post_tail_kill,
        2,
        2,
    )
    .await
    .unwrap();
    assert!(w3.committed);
    let (_, got3) = rpc_read(
        &client,
        &pool,
        r2.srv.endpoint(),
        ChainId(1),
        ChainEpoch(3),
        cid,
        0,
        post_tail_kill.len() as u32,
        2,
    )
    .await
    .unwrap();
    assert_eq!(got3, post_tail_kill);

    r2.srv.shutdown();
}

#[tokio::test]
async fn craq_4b_slow_learner_250ms_cb_detach_without_blocking_foreground() {
    use std::future::Future;
    use std::pin::Pin;
    use zulufs_transport::{RpcContext, RpcHandler};

    struct SlowLearnerHandler;
    impl RpcHandler for SlowLearnerHandler {
        fn handle_rpc(
            &self,
            _ctx: RpcContext,
            _payload: Bytes,
        ) -> Pin<Box<dyn Future<Output = zulufs_common::Result<Bytes>> + Send + '_>> {
            Box::pin(async move {
                // Exceed the 250 ms `TAIL_LEARNER_CB_TIMEOUT`!
                tokio::time::sleep(Duration::from_millis(450)).await;
                Ok(Bytes::new())
            })
        }
    }

    let r1 = spawn_replica(1).await;
    let r2 = spawn_replica(2).await;
    let slow_tcp = TcpTransport::new();
    let slow_ep = slow_tcp
        .bind_and_serve("127.0.0.1:0", Arc::new(SlowLearnerHandler), None)
        .await
        .unwrap();

    let reps = [&r1, &r2];
    let mut ct = build_chain_table(
        1,
        &reps,
        vec![(
            ChainId(1),
            ChainEpoch(1),
            vec![TargetId(1), TargetId(2)],
            Some(TargetId(99)),
            false,
        )],
    );
    ct.targets.insert(
        TargetId(99),
        TargetInfo {
            target_id: TargetId(99),
            host_id: HostId(99),
            rack_id: RackId(9),
            endpoint: slow_ep.as_str().to_owned(),
            state: TargetState::ProbationCatchUp,
            capacity_bytes: 1_000_000,
            free_bytes: 900_000,
            boot_instance_id: 99,
        },
    );
    install_table(&reps, &ct);

    let client = DualModeTransport::tcp_only(TcpTransport::new(), DualModeConfig::default());
    let pool = AlignedBufferPool::new(BufferPoolConfig {
        super_region_bytes: 32 * 1024 * 1024,
        ..BufferPoolConfig::default()
    })
    .unwrap();
    let cid = ChunkId::new(InodeId::new(HomeShardId(0), 4201).unwrap(), 0);

    // First write trips the 250 ms circuit breaker and marks `T99` detached asynchronously!
    let t0 = std::time::Instant::now();
    rpc_write(
        &client,
        &pool,
        r1.srv.endpoint(),
        ChainId(1),
        ChainEpoch(1),
        cid,
        0,
        b"cb-trip-1",
        0,
        0,
    )
    .await
    .unwrap();
    let first_elapsed = t0.elapsed();
    assert!(
        first_elapsed < Duration::from_millis(600),
        "first write must trip 250ms CB without hanging for full learner delay: {first_elapsed:?}"
    );

    // Subsequent 4 foreground writes MUST short-circuit the detached slow learner immediately!
    let t1 = std::time::Instant::now();
    for i in 2..=5u8 {
        let payload = vec![i; 4096];
        rpc_write(
            &client,
            &pool,
            r1.srv.endpoint(),
            ChainId(1),
            ChainEpoch(1),
            cid,
            0,
            &payload,
            0,
            0,
        )
        .await
        .unwrap();
    }
    let burst_elapsed = t1.elapsed();
    assert!(
        burst_elapsed < Duration::from_millis(200),
        "post-CB foreground writes must never block on detached 4b learner: {burst_elapsed:?}"
    );

    // B-P0-3: Once `4b` CB trips locally on `Tail (r2)`, `CraqFetchMutationLog(Some(E_4b))`
    // MUST return `log_expired: true, e4b_cut_seq: None` so the slow learner can never promote!
    let log_hdr = WireFrameHeader::new(
        RpcOpCode::CraqFetchMutationLog as u16,
        0,
        0,
        ChainEpoch(1),
        ChunkVersion::ZERO,
        0,
        0,
    )
    .with_chain_scope(ChainId(1), ChainEpoch(1), false);
    let log_raw = client
        .call_rpc(
            r2.srv.endpoint(),
            log_hdr,
            Bytes::from(
                zulufs_common::encode_compact(&CraqFetchMutationLogReq {
                    chain_id: ChainId(1),
                    chain_epoch: ChainEpoch(1),
                    from_seq: 1,
                    max_entries: 16,
                    required_chain_epoch: Some(ChainEpoch(1)),
                })
                .unwrap(),
            ),
        )
        .await
        .unwrap();
    let log_resp: CraqFetchMutationLogResp = zulufs_common::decode_compact(&log_raw).unwrap();
    assert!(
        log_resp.log_expired && log_resp.e4b_cut_seq.is_none(),
        "locally detached 4b learner must be fenced from promotion via log_expired=true"
    );

    slow_tcp.shutdown();
    r1.srv.shutdown();
    r2.srv.shutdown();
}

#[tokio::test]
async fn craq_multihop_overwrite_subslot256k_mid_splice_and_post_delete_recreate() {
    let r1 = spawn_replica(1).await;
    let r2 = spawn_replica(2).await;
    let r3 = spawn_replica(3).await;
    let all = [&r1, &r2, &r3];

    let ct1 = build_chain_table(
        1,
        &all,
        vec![(
            ChainId(1),
            ChainEpoch(1),
            vec![TargetId(1), TargetId(2), TargetId(3)],
            None,
            false,
        )],
    );
    install_table(&all, &ct1);

    let client = DualModeTransport::tcp_only(TcpTransport::new(), DualModeConfig::default());
    let pool = AlignedBufferPool::new(BufferPoolConfig {
        super_region_bytes: 32 * 1024 * 1024,
        ..BufferPoolConfig::default()
    })
    .unwrap();
    let cid = ChunkId::new(InodeId::new(HomeShardId(0), 4301).unwrap(), 0);

    // 1. B-P0-1: Create a 100 KiB `SubSlot256K` chunk, then overwrite/grow it with a `4 MiB`
    //    multi-hop write via `StorageStreamSubblock` -> ALL 3 replicas (`Head`, `Mid`, `Tail`)
    //    must hold 100% bit-exact `4 MiB` data (zero stale `v0` hydration on `Head`!).
    let init_100k = vec![0xAAu8; 100 * 1024];
    rpc_write(
        &client,
        &pool,
        r1.srv.endpoint(),
        ChainId(1),
        ChainEpoch(1),
        cid,
        0,
        &init_100k,
        0,
        0,
    )
    .await
    .unwrap();

    let mut full_4m = vec![0u8; 2 * SUBBLOCK_SIZE_BYTES];
    full_4m[..SUBBLOCK_SIZE_BYTES].fill(0x55);
    full_4m[SUBBLOCK_SIZE_BYTES..].fill(0x66);
    for (hop_idx, chunk_slice) in full_4m.chunks(SUBBLOCK_SIZE_BYTES).enumerate() {
        let is_last = hop_idx == 1;
        let off = (hop_idx * SUBBLOCK_SIZE_BYTES) as u32;
        let mut pbuf = pool
            .alloc(HopChannel::ClientHop1, BufClass::Size2M)
            .unwrap();
        pbuf[..chunk_slice.len()].copy_from_slice(chunk_slice);
        let frozen = pbuf.freeze_len(chunk_slice.len()).unwrap();
        let hdr = WireFrameHeader::new(
            RpcOpCode::StorageStreamSubblock as u16,
            WIRE_FLAG_MUTATING,
            0,
            ChainEpoch(1),
            ChunkVersion::ZERO,
            0,
            0,
        )
        .with_chain_scope(ChainId(1), ChainEpoch(1), false);
        let _ = client
            .call_rpc_with_rma(
                r1.srv.endpoint(),
                hdr,
                RmaBufferOwner::ReadOnly(frozen),
                chunk_slice.len() as u32,
                |win| {
                    let req = StorageWriteChunkReq {
                        chain_id: ChainId(1),
                        chain_epoch: ChainEpoch(1),
                        chunk_id: cid,
                        offset: off,
                        len: chunk_slice.len() as u32,
                        truncate_seq: 0,
                        min_valid_truncate_seq: 0,
                        commit_immediately: is_last,
                        stream_id: 77,
                        stream_base_offset: Some(0),
                        checksums: wire_cs(off, chunk_slice),
                        inline_data: None,
                        rma_window: Some(win),
                    };
                    Ok(Bytes::from(zulufs_common::encode_compact(&req).unwrap()))
                },
            )
            .await
            .unwrap();
    }

    for r in &all {
        let rd = r
            .srv
            .target()
            .read_range_scoped(
                ChainId(1),
                ReadRangeReq {
                    chunk_id: cid,
                    offset: 0,
                    len: full_4m.len() as u32,
                },
                0,
            )
            .await
            .unwrap();
        assert_eq!(
            rd.data.as_ref(),
            full_4m.as_slice(),
            "replica {:?} must hold bit-exact 4 MiB after multi-hop overwrite of SubSlot256K",
            r.srv.target_id()
        );
    }

    // 2. B-P0-3: Delete chunk and immediately recreate on the SAME epoch (must NOT hang 5 s on
    //    stale `TailCommitQueue.last_committed`)!
    let del_resp = rpc_delete(
        &client,
        r1.srv.endpoint(),
        ChainId(1),
        ChainEpoch(1),
        cid,
        None,
    )
    .await
    .unwrap();
    assert!(del_resp.deleted);

    let t_rec = Instant::now();
    let recreated = b"recreated-fast-after-delete".to_vec();
    let w_rec = rpc_write(
        &client,
        &pool,
        r1.srv.endpoint(),
        ChainId(1),
        ChainEpoch(1),
        cid,
        0,
        &recreated,
        0,
        0,
    )
    .await
    .unwrap();
    assert!(w_rec.committed);
    assert!(
        t_rec.elapsed() < Duration::from_secs(1),
        "post-Delete recreate must commit immediately without TailCommitQueue hang"
    );

    // 3. B-P0-5: Plant an orphaned `Epoch 1` dirty shadow on `Mid (r2)`, bump to `Epoch 2`, and
    //    write a new `Epoch 2` payload -> `Mid` MUST splice before accepting `Epoch 2` writes!
    let r2_meta = r2
        .srv
        .target()
        .meta_store()
        .get_chunk_meta(&**r2.srv.target().kv(), ChainId(1), cid)
        .await
        .unwrap()
        .unwrap();
    let orphan_v = ChunkVersion::new(
        ChainEpoch(1),
        zulufs_common::SliceSeq(r2_meta.committed_version.seq.0 + 1),
    );
    let ghost = Bytes::from(b"ghost-epoch1-mid-shadow".to_vec());
    r2.srv
        .target()
        .write_durable(DurableWriteReq {
            chain_id: ChainId(1),
            chunk_id: cid,
            chain_epoch: ChainEpoch(1),
            offset: 0,
            data: ghost.clone(),
            truncate_seq: 0,
            min_valid_truncate_seq: 0,
            checksums: WriteChecksums::compute(0, &ghost),
            commit_immediately: false,
            hop_channel: HopChannel::ChainHop2,
            assigned_version: Some((orphan_v, r2_meta.committed_version)),
        })
        .await
        .unwrap();

    let ct2 = build_chain_table(
        2,
        &all,
        vec![(
            ChainId(1),
            ChainEpoch(2),
            vec![TargetId(1), TargetId(2), TargetId(3)],
            None,
            false,
        )],
    );
    install_table(&all, &ct2);

    let ep2_data = b"clean-epoch2-after-mid-splice".to_vec();
    let w_ep2 = rpc_write(
        &client,
        &pool,
        r1.srv.endpoint(),
        ChainId(1),
        ChainEpoch(2),
        cid,
        0,
        &ep2_data,
        0,
        0,
    )
    .await
    .unwrap();
    assert!(w_ep2.committed);

    for r in &all {
        let (_, got) = rpc_read(
            &client,
            &pool,
            r.srv.endpoint(),
            ChainId(1),
            ChainEpoch(2),
            cid,
            0,
            ep2_data.len() as u32,
            0,
        )
        .await
        .unwrap();
        assert_eq!(
            got, ep2_data,
            "Mid (r2) must splice Epoch 1 orphan before Epoch 2 write so zero ghost data commits"
        );
    }

    for r in &all {
        r.srv.shutdown();
    }
}

#[tokio::test]
async fn craq_r4_predecessor_gap_delete_truncate_dup_phase2c_and_torn_multihop_hydrate() {
    let r1 = spawn_replica(1).await;
    let r2 = spawn_replica(2).await;
    let r3 = spawn_replica(3).await;
    let all = [&r1, &r2, &r3];

    let ct1 = build_chain_table(
        1,
        &all,
        vec![(
            ChainId(1),
            ChainEpoch(1),
            vec![TargetId(1), TargetId(2), TargetId(3)],
            None,
            false,
        )],
    );
    install_table(&all, &ct1);

    let client = DualModeTransport::tcp_only(TcpTransport::new(), DualModeConfig::default());
    let pool = AlignedBufferPool::new(BufferPoolConfig {
        super_region_bytes: 32 * 1024 * 1024,
        ..BufferPoolConfig::default()
    })
    .unwrap();

    // 1. B-P0-1: Plant an orphaned uncommitted dirty shadow `v2` ONLY on `Head (r1)` (simulating
    //    an earlier transport-aborted write), then run `Truncate` and `Delete` through `Head` ->
    //    `Head` must reconcile `v2` against `Tail` first, and all 3 replicas must stay 100% in sync!
    let cid_gap = ChunkId::new(InodeId::new(HomeShardId(0), 4401).unwrap(), 0);
    let init = vec![0x12u8; 16 * 1024];
    rpc_write(
        &client,
        &pool,
        r1.srv.endpoint(),
        ChainId(1),
        ChainEpoch(1),
        cid_gap,
        0,
        &init,
        0,
        0,
    )
    .await
    .unwrap();

    let r1_m = r1
        .srv
        .target()
        .meta_store()
        .get_chunk_meta(&**r1.srv.target().kv(), ChainId(1), cid_gap)
        .await
        .unwrap()
        .unwrap();
    let orphan_v = ChunkVersion::new(
        ChainEpoch(1),
        zulufs_common::SliceSeq(r1_m.committed_version.seq.0 + 5),
    );
    let orphan_bytes = Bytes::from(vec![0x99u8; 8 * 1024]);
    r1.srv
        .target()
        .write_durable(DurableWriteReq {
            chain_id: ChainId(1),
            chunk_id: cid_gap,
            chain_epoch: ChainEpoch(1),
            offset: 0,
            data: orphan_bytes.clone(),
            truncate_seq: 0,
            min_valid_truncate_seq: 0,
            checksums: WriteChecksums::compute(0, &orphan_bytes),
            commit_immediately: false,
            hop_channel: HopChannel::ClientHop1,
            assigned_version: Some((orphan_v, r1_m.committed_version)),
        })
        .await
        .unwrap();

    // Truncate to 4096 must succeed cleanly across all 3 replicas (zero split-brain!).
    rpc_truncate(
        &client,
        r1.srv.endpoint(),
        ChainId(1),
        ChainEpoch(1),
        cid_gap,
        4096,
        1,
    )
    .await
    .unwrap();
    for r in &all {
        let (_, got) = rpc_read(
            &client,
            &pool,
            r.srv.endpoint(),
            ChainId(1),
            ChainEpoch(1),
            cid_gap,
            0,
            4096,
            1,
        )
        .await
        .unwrap();
        assert_eq!(got, vec![0x12u8; 4096]);
    }

    // Plant another orphaned Head shadow, then Delete -> ALL 3 replicas must delete cleanly!
    let r1_m2 = r1
        .srv
        .target()
        .meta_store()
        .get_chunk_meta(&**r1.srv.target().kv(), ChainId(1), cid_gap)
        .await
        .unwrap()
        .unwrap();
    let orphan_v2 = ChunkVersion::new(
        ChainEpoch(1),
        zulufs_common::SliceSeq(r1_m2.committed_version.seq.0 + 5),
    );
    r1.srv
        .target()
        .write_durable(DurableWriteReq {
            chain_id: ChainId(1),
            chunk_id: cid_gap,
            chain_epoch: ChainEpoch(1),
            offset: 0,
            data: orphan_bytes.clone(),
            truncate_seq: 1,
            min_valid_truncate_seq: 1,
            checksums: WriteChecksums::compute(0, &orphan_bytes),
            commit_immediately: false,
            hop_channel: HopChannel::ClientHop1,
            assigned_version: Some((orphan_v2, r1_m2.committed_version)),
        })
        .await
        .unwrap();
    let del = rpc_delete(
        &client,
        r1.srv.endpoint(),
        ChainId(1),
        ChainEpoch(1),
        cid_gap,
        None,
    )
    .await
    .unwrap();
    assert!(del.deleted);
    for r in &all {
        assert!(
            r.srv
                .target()
                .meta_store()
                .get_chunk_meta(&**r.srv.target().kv(), ChainId(1), cid_gap)
                .await
                .unwrap()
                .is_none(),
            "replica {:?} must delete cleanly with zero split-brain",
            r.srv.target_id()
        );
    }

    // 2. B-P0-3: Concurrent duplicate `write_durable` with identical `assigned_version = nv`
    //    overlapping in Phase 2b must leak ZERO physical slots!
    let cid_dup = ChunkId::new(InodeId::new(HomeShardId(0), 4402).unwrap(), 0);
    let dup_payload = Bytes::from(vec![0x5Au8; 128 * 1024]);
    let dup_ver = ChunkVersion::new(ChainEpoch(1), zulufs_common::SliceSeq(900));
    let mk_dup = || DurableWriteReq {
        chain_id: ChainId(1),
        chunk_id: cid_dup,
        chain_epoch: ChainEpoch(1),
        offset: 0,
        data: dup_payload.clone(),
        truncate_seq: 0,
        min_valid_truncate_seq: 0,
        checksums: WriteChecksums::compute(0, &dup_payload),
        commit_immediately: false,
        hop_channel: HopChannel::ChainHop2,
        assigned_version: Some((dup_ver, ChunkVersion::ZERO)),
    };
    let (res_a, res_b) = tokio::join!(
        r2.srv.target().write_durable(mk_dup()),
        r2.srv.target().write_durable(mk_dup())
    );
    res_a.unwrap();
    res_b.unwrap();
    let scrubber = BackgroundScrubber::new(Arc::clone(r2.srv.target()), Duration::ZERO);
    let bmp_dup = scrubber.verify_snapshot_bitmaps().await.unwrap();
    assert!(
        bmp_dup.mismatches.is_empty(),
        "concurrent duplicate CraqForwardWrite must leak 0 physical slots: {:?}",
        bmp_dup.mismatches
    );

    // 3. B-P1-1: Torn multi-hop `CraqHydrateRedirect` leaving a partial Hop 1 + self-hint
    //    (`rhnt == new_chain_id`) on `ChainId(2)` MUST be cleaned up and re-hydrated on retry!
    let cid_hyd = ChunkId::new(InodeId::new(HomeShardId(0), 4403).unwrap(), 0);
    let old_3m = vec![0x31u8; 3 * 1024 * 1024];
    rpc_write(
        &client,
        &pool,
        r1.srv.endpoint(),
        ChainId(1),
        ChainEpoch(1),
        cid_hyd,
        0,
        &old_3m[..SUBBLOCK_SIZE_BYTES],
        0,
        0,
    )
    .await
    .unwrap();
    rpc_write(
        &client,
        &pool,
        r1.srv.endpoint(),
        ChainId(1),
        ChainEpoch(1),
        cid_hyd,
        SUBBLOCK_SIZE_BYTES as u32,
        &old_3m[SUBBLOCK_SIZE_BYTES..],
        0,
        0,
    )
    .await
    .unwrap();
    let ct_hyd = build_chain_table(
        2,
        &all,
        vec![
            (
                ChainId(1),
                ChainEpoch(1),
                vec![TargetId(1), TargetId(2), TargetId(3)],
                None,
                true,
            ),
            (ChainId(2), ChainEpoch(1), vec![TargetId(3)], None, false),
        ],
    );
    install_table(&all, &ct_hyd);

    // Simulate crashed multi-hop hydration on `ChainId(2)`: partial 2 MiB Hop 1 + self-hint!
    let partial_hop1 = Bytes::from(vec![0xFFu8; SUBBLOCK_SIZE_BYTES]);
    r3.srv
        .target()
        .write_durable(DurableWriteReq {
            chain_id: ChainId(2),
            chunk_id: cid_hyd,
            chain_epoch: ChainEpoch(1),
            offset: 0,
            data: partial_hop1.clone(),
            truncate_seq: 0,
            min_valid_truncate_seq: 0,
            checksums: WriteChecksums::compute(0, &partial_hop1),
            commit_immediately: true,
            hop_channel: HopChannel::ClientHop1,
            assigned_version: None,
        })
        .await
        .unwrap();
    r3.srv
        .target()
        .meta_store()
        .put_redirect_hint_direct(
            &**r3.srv.target().kv(),
            ChainId(2),
            cid_hyd,
            ChainId(2),
            false,
        )
        .await
        .unwrap();

    let patch_tail = vec![0x77u8; 4096];
    let hyd_req = CraqHydrateRedirectReq {
        old_chain_id: ChainId(1),
        old_head_endpoint: r1.srv.endpoint().as_str().to_owned(),
        old_chain_epoch: ChainEpoch(1),
        new_chain_id: ChainId(2),
        new_chain_epoch: ChainEpoch(1),
        chunk_id: cid_hyd,
        patch_offset: old_3m.len() as u32,
        patch_len: patch_tail.len() as u32,
        truncate_seq: 0,
        min_valid_truncate_seq: 0,
        checksums: wire_cs(old_3m.len() as u32, &patch_tail),
        inline_data: Some(patch_tail.clone()),
        rma_window: None,
    };
    let hyd_hdr = WireFrameHeader::new(
        RpcOpCode::CraqHydrateRedirect as u16,
        WIRE_FLAG_MUTATING,
        0,
        ChainEpoch(1),
        ChunkVersion::ZERO,
        0,
        0,
    )
    .with_chain_scope(ChainId(2), ChainEpoch(1), false);
    let hyd_raw = client
        .call_rpc(
            r3.srv.endpoint(),
            hyd_hdr,
            Bytes::from(zulufs_common::encode_compact(&hyd_req).unwrap()),
        )
        .await
        .expect("retry after torn multi-hop hydration must recover cleanly instead of livelocking");
    let hyd_resp: CraqHydrateRedirectResp = zulufs_common::decode_compact(&hyd_raw).unwrap();
    assert!(hyd_resp.committed);
    assert_eq!(
        hyd_resp.logical_byte_len,
        (old_3m.len() + patch_tail.len()) as u32
    );

    let (_, recovered_tail) = rpc_read(
        &client,
        &pool,
        r3.srv.endpoint(),
        ChainId(2),
        ChainEpoch(1),
        cid_hyd,
        old_3m.len() as u32,
        patch_tail.len() as u32,
        0,
    )
    .await
    .unwrap();
    assert_eq!(recovered_tail, patch_tail);
    assert_eq!(
        r3.srv
            .target()
            .meta_store()
            .get_redirect_hint(&**r3.srv.target().kv(), ChainId(2), cid_hyd)
            .await
            .unwrap(),
        None,
        "completed multi-hop hydration must clear self-hint marker"
    );

    for r in &all {
        r.srv.shutdown();
    }
}

#[tokio::test]
async fn craq_head_write_cancellation_leaves_no_abandoned_dirty_shadow_and_subsequent_write_commits()
 {
    let r1 = spawn_replica(1).await;
    let r2 = spawn_replica(2).await;
    let r3 = spawn_replica(3).await;
    let all = [&r1, &r2, &r3];
    let ct = build_chain_table(
        1,
        &all,
        vec![(
            ChainId(1),
            ChainEpoch(1),
            vec![TargetId(1), TargetId(2), TargetId(3)],
            None,
            false,
        )],
    );
    install_table(&all, &ct);

    let pool = Arc::new(
        AlignedBufferPool::new(BufferPoolConfig {
            super_region_bytes: 16 * 1024 * 1024,
            super_region_count: 1,
            num_cores: 2,
            quotas: None,
        })
        .unwrap(),
    );
    let client = DualModeTransport::tcp_only(TcpTransport::new(), DualModeConfig::default());

    let chunk_id = ChunkId::new(InodeId::from_raw(77_701), 0);
    let v1_data = vec![0x11u8; 96_000];
    let v1_resp = rpc_write(
        &client,
        &pool,
        r1.srv.endpoint(),
        ChainId(1),
        ChainEpoch(1),
        chunk_id,
        0,
        &v1_data,
        1,
        0,
    )
    .await
    .expect("initial v1 commit");
    assert!(v1_resp.committed);

    // Issue a Head write concurrently and cancel it rapidly via JoinHandle::abort().
    let v2_cancelled = vec![0x22u8; 96_000];
    let ep_head = r1.srv.endpoint().clone();
    let c_cancel = client.clone();
    let p_cancel = Arc::clone(&pool);
    let cancel_handle = tokio::spawn(async move {
        let _ = rpc_write(
            &c_cancel,
            &p_cancel,
            &ep_head,
            ChainId(1),
            ChainEpoch(1),
            chunk_id,
            0,
            &v2_cancelled,
            1,
            0,
        )
        .await;
    });
    tokio::task::yield_now().await;
    cancel_handle.abort();
    let _ = cancel_handle.await;

    // Wait briefly for any in-flight cancelled Head request / reconciliation to settle.
    tokio::time::sleep(Duration::from_millis(100)).await;
    let _ = r1.srv.target().probe_workers_liveness().await;

    let head_dsh = r1
        .srv
        .target()
        .meta_store()
        .scan_dirty_shadows_for_chunk(&**r1.srv.target().kv(), ChainId(1), chunk_id)
        .await
        .expect("scan Head dsh");
    assert!(
        head_dsh.is_empty(),
        "Head must not retain abandoned Dirty shadows after cancelled write: {head_dsh:?}"
    );
    let verify = r1.srv.target().verify_bitmaps_online().await.unwrap();
    assert!(
        verify.is_consistent(),
        "Head bitmap mismatch after cancelled write: {:?}",
        verify.mismatches
    );

    // Subsequent 3-replica write MUST commit cleanly across Head, Mid, and Tail.
    let v3_data = vec![0x33u8; 96_000];
    let v3_resp = rpc_write(
        &client,
        &pool,
        r1.srv.endpoint(),
        ChainId(1),
        ChainEpoch(1),
        chunk_id,
        0,
        &v3_data,
        1,
        0,
    )
    .await
    .expect("subsequent 3-replica write after Head cancellation must commit cleanly");
    assert!(v3_resp.committed);

    for replica in &all {
        let (rresp, bytes) = rpc_read(
            &client,
            &pool,
            replica.srv.endpoint(),
            ChainId(1),
            ChainEpoch(1),
            chunk_id,
            0,
            v3_data.len() as u32,
            0,
        )
        .await
        .expect("read from replica");
        assert!(
            rresp.committed_version >= v3_resp.version,
            "replica {:?} version {:?} < {:?}",
            replica.srv.target_id(),
            rresp.committed_version,
            v3_resp.version
        );
        assert_eq!(bytes, v3_data);
    }

    for r in &all {
        r.srv.shutdown();
    }
}
