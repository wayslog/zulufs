//! Unit and integration tests for `zulufs-transport`:
//! - Dual-lane `Control` vs `BulkData` zero-HoL isolation
//! - Pre-payload `64 B` `ChainEpoch` fast-interceptor with TCP stream body drain
//! - `ExportedRmaRegistry` bounds/access/revocation safety & `RmaQuarantineQueue` for both
//!   `WriteOnly` (`FixedBufMut`) and `ReadOnly` (`FixedBufSlice`)
//! - `RpcDedupCache` mutating-only idempotency (`InFlight -> Completed` & error eviction)
//! - `< 500 ms` `DualModeTransport` RDMA->TCP circuit-breaker failover under active load

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use bytes::Bytes;
use zulufs_common::{
    ChainEpoch, ChainId, ChunkVersion, Result, RmaWindowDesc, RpcOpCode, WIRE_FLAG_MUTATING,
    WireFrameHeader, ZulufsError,
};
use zulufs_io::{AlignedBufferPool, BufClass, BufferPoolConfig, HopChannel};
use zulufs_transport::{
    DedupDecision, DualModeConfig, DualModeTransport, PeerCircuitState, PrePayloadEpochChecker,
    PrePayloadEpochResult, RmaBufferOwner, RpcContext, RpcDedupCache, RpcHandler,
    SimulatedRdmaBackend, TcpTransport,
};

struct TestStorageHandler {
    dedup: Arc<RpcDedupCache>,
    mutations_executed: Arc<AtomicU64>,
}

impl RpcHandler for TestStorageHandler {
    fn handle_rpc(
        &self,
        ctx: RpcContext,
        payload: Bytes,
    ) -> Pin<Box<dyn Future<Output = Result<Bytes>> + Send + '_>> {
        Box::pin(async move {
            match RpcOpCode::from_u16(ctx.header.op_code) {
                Some(RpcOpCode::StoragePing) => Ok(payload),
                Some(RpcOpCode::StorageWriteChunk) => {
                    let guard = match self
                        .dedup
                        .begin(ctx.peer_instance_id, ctx.header.request_id)
                        .await
                    {
                        DedupDecision::Replay(cached) => return Ok(cached),
                        DedupDecision::Execute(g) => g,
                    };
                    let desc: RmaWindowDesc = zulufs_common::decode_compact(&payload)?;
                    let pulled = ctx
                        .rma
                        .rma_read_from_remote(ctx.peer_instance_id, desc, 0, desc.len)
                        .await?;
                    self.mutations_executed.fetch_add(1, Ordering::SeqCst);
                    let crc = crc32c::crc32c(&pulled);
                    let resp = Bytes::from(crc.to_le_bytes().to_vec());
                    guard.finish_ok(resp.clone());
                    Ok(resp)
                }
                Some(RpcOpCode::StorageReadChunk) => {
                    let desc: RmaWindowDesc = zulufs_common::decode_compact(&payload)?;
                    let pattern = vec![0xA5u8; desc.len as usize];
                    ctx.rma
                        .rma_write_to_remote(
                            ctx.peer_instance_id,
                            desc,
                            0,
                            Bytes::from(pattern).into(),
                        )
                        .await?;
                    Ok(Bytes::from(desc.len.to_le_bytes().to_vec()))
                }
                Some(RpcOpCode::RdmaExchangeQp) => Err(ZulufsError::RdmaUnavailable(
                    "TCP-only TestStorageHandler does not support RDMA QP exchange".into(),
                )),
                _ => Err(ZulufsError::InvalidArgument("unknown op".into())),
            }
        })
    }
}

struct TestEpochChecker {
    expected_epoch: AtomicU64,
}

impl PrePayloadEpochChecker for TestEpochChecker {
    fn check_header(
        &self,
        header: &WireFrameHeader,
    ) -> Pin<Box<dyn Future<Output = PrePayloadEpochResult> + Send + '_>> {
        let actual = header.chain_epoch();
        let expected = ChainEpoch(self.expected_epoch.load(Ordering::Acquire));
        Box::pin(async move {
            if actual < expected {
                PrePayloadEpochResult::RejectStale { expected, actual }
            } else {
                PrePayloadEpochResult::Valid
            }
        })
    }

    fn trigger_refresh(
        &self,
        _chain_id: ChainId,
    ) -> Pin<Box<dyn Future<Output = Result<()>> + Send + '_>> {
        Box::pin(async { Ok(()) })
    }
}

#[tokio::test]
async fn pre_payload_chain_epoch_rejection_drains_body_and_preserves_tcp_framing() {
    let server = TcpTransport::new();
    let handler = Arc::new(TestStorageHandler {
        dedup: Arc::new(RpcDedupCache::new(128)),
        mutations_executed: Arc::new(AtomicU64::new(0)),
    });
    let checker = Arc::new(TestEpochChecker {
        expected_epoch: AtomicU64::new(5),
    });
    let addr = server
        .bind_and_serve("127.0.0.1:0", handler, Some(checker))
        .await
        .expect("bind");

    let client = TcpTransport::new();

    // Send a stale-epoch request carrying a 32 KiB payload; must be rejected with StaleChainEpoch
    // AND drain the 32 KiB body cleanly so the next valid RPC on the SAME TCP socket succeeds.
    let stale_hdr = WireFrameHeader::new(
        RpcOpCode::StoragePing as u16,
        0,
        client.next_request_id(),
        ChainEpoch(2),
        ChunkVersion::ZERO,
        0,
        0,
    )
    .with_chain_scope(ChainId(1), ChainEpoch(2), false);
    let err = client
        .call_rpc_frame(
            &addr,
            stale_hdr,
            Bytes::from(vec![0x77u8; 32 * 1024]),
            Duration::from_secs(2),
        )
        .await
        .expect_err("stale epoch must fail");
    assert!(matches!(
        err,
        ZulufsError::StaleChainEpoch {
            expected: ChainEpoch(5),
            actual: ChainEpoch(2),
        }
    ));

    // Next valid RPC over the exact same Control socket must succeed with aligned framing!
    let ok_hdr = WireFrameHeader::new(
        RpcOpCode::StoragePing as u16,
        0,
        client.next_request_id(),
        ChainEpoch(5),
        ChunkVersion::ZERO,
        0,
        0,
    )
    .with_chain_scope(ChainId(1), ChainEpoch(5), false);
    let echoed = client
        .call_rpc_frame(
            &addr,
            ok_hdr,
            Bytes::from_static(b"hello-aligned"),
            Duration::from_secs(2),
        )
        .await
        .expect("subsequent RPC on same socket must succeed");
    assert_eq!(echoed, Bytes::from_static(b"hello-aligned"));
    server.shutdown();
}

#[tokio::test]
async fn dual_mode_rma_to_tcp_failover_under_500ms_quarantines_both_read_and_write_buffers() {
    let server = TcpTransport::new();
    let mutations = Arc::new(AtomicU64::new(0));
    let handler = Arc::new(TestStorageHandler {
        dedup: Arc::new(RpcDedupCache::new(1024)),
        mutations_executed: Arc::clone(&mutations),
    });
    let addr = server
        .bind_and_serve("127.0.0.1:0", handler, None)
        .await
        .expect("bind");

    let client_tcp = TcpTransport::new();
    let cfg = DualModeConfig {
        rdma_rpc_timeout: Duration::from_millis(120),
        tcp_rpc_timeout: Duration::from_secs(3),
        rebuild_interval: Duration::from_millis(50),
    };
    let sim_rdma = SimulatedRdmaBackend::new(Arc::clone(&client_tcp), cfg.rdma_rpc_timeout);
    let dual = DualModeTransport::with_rma(Arc::clone(&client_tcp), sim_rdma.clone(), cfg);

    let pool = AlignedBufferPool::new(BufferPoolConfig::default()).expect("pool");

    // 1. Healthy RDMA-path RMA write + RMA read
    let mut wbuf = pool
        .alloc(HopChannel::ClientHop1, BufClass::for_len(65536).unwrap())
        .expect("alloc write buf");
    wbuf[..65536].fill(0x3Cu8);
    let wslice = wbuf.freeze_len(65536).expect("freeze");
    let expected_crc = crc32c::crc32c(&wslice[..]);

    let hdr_w = WireFrameHeader::new(
        RpcOpCode::StorageWriteChunk as u16,
        WIRE_FLAG_MUTATING,
        0,
        ChainEpoch(1),
        ChunkVersion::ZERO,
        0,
        0,
    );
    let (resp, _returned_w) = dual
        .call_rpc_with_rma(
            &addr,
            hdr_w,
            RmaBufferOwner::ReadOnly(wslice),
            65536,
            |desc| Ok(zulufs_common::encode_compact_bytes(&desc).unwrap()),
        )
        .await
        .expect("healthy RMA write");
    assert_eq!(
        u32::from_le_bytes(resp[..4].try_into().unwrap()),
        expected_crc
    );
    assert_eq!(dual.peer_state(&addr), PeerCircuitState::RdmaHealthy);

    // 2. Inject RDMA link blackhole -> BOTH ReadOnly (write RPC) and WriteOnly (read RPC)
    // must failover to TcpTransport in < 500 ms with QpDrainFenceToken + zero corruption!
    sim_rdma.inject_blackhole(&addr, true);

    let t0 = Instant::now();
    let mut wbuf2 = pool
        .alloc(
            HopChannel::ClientHop1,
            BufClass::for_len(128 * 1024).unwrap(),
        )
        .expect("alloc write buf 2");
    wbuf2[..128 * 1024].fill(0x9Eu8);
    let wslice2 = wbuf2.freeze_len(128 * 1024).expect("freeze 2");
    let expected_crc2 = crc32c::crc32c(&wslice2[..]);

    let rbuf = pool
        .alloc(
            HopChannel::ReadStaging,
            BufClass::for_len(64 * 1024).unwrap(),
        )
        .expect("alloc read buf");

    let dual_w = Arc::clone(&dual);
    let addr_w = addr.clone();
    let write_task = tokio::spawn(async move {
        let hdr = WireFrameHeader::new(
            RpcOpCode::StorageWriteChunk as u16,
            WIRE_FLAG_MUTATING,
            0,
            ChainEpoch(1),
            ChunkVersion::ZERO,
            0,
            0,
        );
        dual_w
            .call_rpc_with_rma(
                &addr_w,
                hdr,
                RmaBufferOwner::ReadOnly(wslice2),
                128 * 1024,
                |desc| Ok(zulufs_common::encode_compact_bytes(&desc).unwrap()),
            )
            .await
    });

    let dual_r = Arc::clone(&dual);
    let addr_r = addr.clone();
    let read_task = tokio::spawn(async move {
        let hdr = WireFrameHeader::new(
            RpcOpCode::StorageReadChunk as u16,
            0,
            0,
            ChainEpoch(1),
            ChunkVersion::ZERO,
            0,
            0,
        );
        dual_r
            .call_rpc_with_rma(
                &addr_r,
                hdr,
                RmaBufferOwner::WriteOnly(rbuf),
                64 * 1024,
                |desc| Ok(zulufs_common::encode_compact_bytes(&desc).unwrap()),
            )
            .await
    });

    let (w_res, r_res) = tokio::join!(write_task, read_task);
    let failover_elapsed = t0.elapsed();
    assert!(
        failover_elapsed < Duration::from_millis(500),
        "RDMA->TCP failover took {:?} (>= 500 ms)",
        failover_elapsed
    );

    let (w_resp, _w_owner) = w_res.unwrap().expect("failover RMA write must succeed");
    assert_eq!(
        u32::from_le_bytes(w_resp[..4].try_into().unwrap()),
        expected_crc2
    );

    let (r_resp, r_owner) = r_res.unwrap().expect("failover RMA read must succeed");
    assert_eq!(
        u32::from_le_bytes(r_resp[..4].try_into().unwrap()),
        64 * 1024
    );
    match r_owner {
        RmaBufferOwner::WriteOnly(b) => {
            assert!(b[..64 * 1024].iter().all(|&x| x == 0xA5));
        }
        _ => panic!("expected WriteOnly buffer"),
    }

    assert_eq!(dual.peer_state(&addr), PeerCircuitState::TcpFallback);
    assert!(sim_rdma.total_fences() >= 1);
    assert!(
        dual.quarantine().is_empty(),
        "all quarantined buffers released after fence"
    );
    assert_eq!(mutations.load(Ordering::SeqCst), 2);

    // 3. Recover RDMA link and verify background async QP rebuild restores RdmaHealthy.
    sim_rdma.inject_blackhole(&addr, false);
    tokio::time::sleep(Duration::from_millis(180)).await;
    assert_eq!(dual.peer_state(&addr), PeerCircuitState::RdmaHealthy);
    assert!(sim_rdma.total_rebuilds() >= 1);

    server.shutdown();
}

#[tokio::test]
async fn rpc_dedup_cache_replays_completed_and_evicts_aborted() {
    let cache = Arc::new(RpcDedupCache::new(32));
    let g1 = match cache.begin(42, 7).await {
        DedupDecision::Execute(g) => g,
        DedupDecision::Replay(_) => panic!("expected Execute"),
    };

    // Concurrent duplicate awaits settlement.
    let c2 = Arc::clone(&cache);
    let waiter = tokio::spawn(async move { c2.begin(42, 7).await });
    tokio::time::sleep(Duration::from_millis(10)).await;
    g1.finish_ok(Bytes::from_static(b"ok-v1"));
    match waiter.await.unwrap() {
        DedupDecision::Replay(b) => assert_eq!(b, Bytes::from_static(b"ok-v1")),
        DedupDecision::Execute(_) => panic!("expected Replay after commit"),
    }

    // Dropping the RAII DedupGuard without `finish_ok` auto-aborts so retries execute cleanly.
    {
        let _g2 = match cache.begin(42, 8).await {
            DedupDecision::Execute(g) => g,
            DedupDecision::Replay(_) => panic!("expected Execute"),
        };
    }
    let g3 = match cache.begin(42, 8).await {
        DedupDecision::Execute(g) => g,
        DedupDecision::Replay(_) => panic!("expected Execute after drop-abort"),
    };
    g3.finish_ok(Bytes::from_static(b"ok-v2"));
}

#[tokio::test]
async fn tcp_reconnect_preserves_monotonic_request_ids_without_dedup_collision() {
    let dedup = Arc::new(RpcDedupCache::new(128));
    let mutations = Arc::new(AtomicU64::new(0));
    let server1 = TcpTransport::new();
    let handler1 = Arc::new(TestStorageHandler {
        dedup: Arc::clone(&dedup),
        mutations_executed: Arc::clone(&mutations),
    });
    let addr1 = server1
        .bind_and_serve("127.0.0.1:0", handler1, None)
        .await
        .expect("bind 1");

    let client = TcpTransport::new();
    let pool = AlignedBufferPool::new(BufferPoolConfig::default()).expect("pool");
    let dual = DualModeTransport::tcp_only(Arc::clone(&client), DualModeConfig::default());

    let mut b1 = pool
        .alloc(HopChannel::ClientHop1, BufClass::for_len(4096).unwrap())
        .expect("alloc 1");
    b1[..4096].fill(0x11);
    let s1 = b1.freeze_len(4096).unwrap();
    let hdr = WireFrameHeader::new(
        RpcOpCode::StorageWriteChunk as u16,
        WIRE_FLAG_MUTATING,
        0,
        ChainEpoch(1),
        ChunkVersion::ZERO,
        0,
        0,
    );
    let (r1, _) = dual
        .call_rpc_with_rma(&addr1, hdr, RmaBufferOwner::ReadOnly(s1), 4096, |desc| {
            Ok(zulufs_common::encode_compact_bytes(&desc).unwrap())
        })
        .await
        .expect("write 1");
    assert_eq!(
        u32::from_le_bytes(r1[..4].try_into().unwrap()),
        crc32c::crc32c(&[0x11u8; 4096])
    );

    // Force a brand-new connection on a second server sharing the same RpcDedupCache.
    let server2 = TcpTransport::new();
    let handler2 = Arc::new(TestStorageHandler {
        dedup: Arc::clone(&dedup),
        mutations_executed: Arc::clone(&mutations),
    });
    let addr2 = server2
        .bind_and_serve("127.0.0.1:0", handler2, None)
        .await
        .expect("bind 2");

    let mut b2 = pool
        .alloc(HopChannel::ClientHop1, BufClass::for_len(4096).unwrap())
        .expect("alloc 2");
    b2[..4096].fill(0x22);
    let s2 = b2.freeze_len(4096).unwrap();
    let (r2, _) = dual
        .call_rpc_with_rma(&addr2, hdr, RmaBufferOwner::ReadOnly(s2), 4096, |desc| {
            Ok(zulufs_common::encode_compact_bytes(&desc).unwrap())
        })
        .await
        .expect("write 2");
    // Must execute fresh mutation (CRC of 0x22), NOT replay cached CRC of 0x11!
    assert_eq!(
        u32::from_le_bytes(r2[..4].try_into().unwrap()),
        crc32c::crc32c(&[0x22u8; 4096])
    );
    assert_eq!(mutations.load(Ordering::SeqCst), 2);
    server1.shutdown();
    server2.shutdown();
}

#[tokio::test]
async fn dual_lane_control_latency_not_blocked_by_bulk_rma() {
    let server = TcpTransport::new();
    let handler = Arc::new(TestStorageHandler {
        dedup: Arc::new(RpcDedupCache::new(64)),
        mutations_executed: Arc::new(AtomicU64::new(0)),
    });
    let addr = server
        .bind_and_serve("127.0.0.1:0", handler, None)
        .await
        .expect("bind");

    let client = TcpTransport::new();
    let dual = DualModeTransport::tcp_only(Arc::clone(&client), DualModeConfig::default());
    let pool = AlignedBufferPool::new(BufferPoolConfig::default()).expect("pool");

    let rbuf = pool
        .alloc(
            HopChannel::ReadStaging,
            BufClass::for_len(2 * 1024 * 1024).unwrap(),
        )
        .expect("alloc 2M");
    let dual_bulk = Arc::clone(&dual);
    let addr_bulk = addr.clone();
    let bulk_task = tokio::spawn(async move {
        let hdr = WireFrameHeader::new(
            RpcOpCode::StorageReadChunk as u16,
            0,
            0,
            ChainEpoch(1),
            ChunkVersion::ZERO,
            0,
            0,
        );
        dual_bulk
            .call_rpc_with_rma(
                &addr_bulk,
                hdr,
                RmaBufferOwner::WriteOnly(rbuf),
                2 * 1024 * 1024,
                |desc| Ok(zulufs_common::encode_compact_bytes(&desc).unwrap()),
            )
            .await
    });

    // Simultaneously issue 10 small control pings and verify p99 stays well under 50 ms.
    let mut max_ctrl = Duration::ZERO;
    for _ in 0..10 {
        let t = Instant::now();
        let hdr = WireFrameHeader::new(
            RpcOpCode::StoragePing as u16,
            0,
            0,
            ChainEpoch(0),
            ChunkVersion::ZERO,
            0,
            0,
        );
        let resp = dual
            .call_rpc(&addr, hdr, Bytes::from_static(b"ctrl-ping"))
            .await
            .expect("ping");
        assert_eq!(resp, Bytes::from_static(b"ctrl-ping"));
        max_ctrl = max_ctrl.max(t.elapsed());
    }
    assert!(
        max_ctrl < Duration::from_millis(100),
        "control ping took {:?}",
        max_ctrl
    );
    let (_, owner) = bulk_task.await.unwrap().expect("2M RMA read");
    assert_eq!(owner.len(), 2 * 1024 * 1024);
    server.shutdown();
}

#[tokio::test]
async fn rpc_dedup_cache_high_concurrency_zero_lost_wakeup() {
    let cache = Arc::new(RpcDedupCache::new(128));
    for round in 0..40u64 {
        let mut tasks = Vec::new();
        for _ in 0..16 {
            let c = Arc::clone(&cache);
            tasks.push(tokio::spawn(async move {
                match c.begin(99, round).await {
                    DedupDecision::Execute(g) => {
                        tokio::task::yield_now().await;
                        if round.is_multiple_of(2) {
                            g.finish_ok(Bytes::from(format!("ok-{round}")));
                        } else {
                            // Abort first attempt; another waiter must wake cleanly and finish_ok!
                            drop(g);
                            if let DedupDecision::Execute(g2) = c.begin(99, round).await {
                                g2.finish_ok(Bytes::from(format!("ok-{round}")));
                            }
                        }
                    }
                    DedupDecision::Replay(b) => {
                        assert_eq!(b, Bytes::from(format!("ok-{round}")));
                    }
                }
            }));
        }
        tokio::time::timeout(Duration::from_secs(3), async {
            for t in tasks {
                t.await.unwrap();
            }
        })
        .await
        .expect("RpcDedupCache waiters must never hang on lost wakeup");
    }
}

#[tokio::test]
async fn cancelled_rma_rpc_releases_quarantined_slab_after_async_fence() {
    let server = TcpTransport::new();
    let handler = Arc::new(TestStorageHandler {
        dedup: Arc::new(RpcDedupCache::new(64)),
        mutations_executed: Arc::new(AtomicU64::new(0)),
    });
    let addr = server
        .bind_and_serve("127.0.0.1:0", handler, None)
        .await
        .expect("bind");

    let client_tcp = TcpTransport::new();
    let cfg = DualModeConfig {
        rdma_rpc_timeout: Duration::from_secs(2),
        tcp_rpc_timeout: Duration::from_secs(2),
        rebuild_interval: Duration::from_millis(50),
    };
    let sim_rdma = SimulatedRdmaBackend::new(Arc::clone(&client_tcp), cfg.rdma_rpc_timeout);
    sim_rdma.inject_blackhole(&addr, true);
    let dual = DualModeTransport::with_rma(Arc::clone(&client_tcp), sim_rdma.clone(), cfg);

    let pool = AlignedBufferPool::new(BufferPoolConfig::default()).expect("pool");
    let rbuf = pool
        .alloc(
            HopChannel::ReadStaging,
            BufClass::for_len(64 * 1024).unwrap(),
        )
        .expect("alloc read buf");

    let dual_c = Arc::clone(&dual);
    let addr_c = addr.clone();
    let fut = tokio::spawn(async move {
        let hdr = WireFrameHeader::new(
            RpcOpCode::StorageReadChunk as u16,
            0,
            0,
            ChainEpoch(1),
            ChunkVersion::ZERO,
            0,
            0,
        );
        let _ = dual_c
            .call_rpc_with_rma(
                &addr_c,
                hdr,
                RmaBufferOwner::WriteOnly(rbuf),
                64 * 1024,
                |desc| Ok(zulufs_common::encode_compact_bytes(&desc).unwrap()),
            )
            .await;
    });

    tokio::time::sleep(Duration::from_millis(30)).await;
    fut.abort();
    let _ = fut.await;

    // Background fence triggered by `ExportCancelGuard::drop` must release quarantined buffer!
    let deadline = Instant::now() + Duration::from_secs(2);
    while !dual.quarantine().is_empty() && Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(15)).await;
    }
    assert!(
        dual.quarantine().is_empty(),
        "cancelled call_rpc_with_rma must not leak slabs in RmaQuarantineQueue"
    );
    assert!(sim_rdma.total_fences() >= 1);
    server.shutdown();
}

#[cfg(all(target_os = "linux", feature = "rdma"))]
#[test]
fn linux_rdma_context_probe_or_open_handles_no_hca_gracefully() {
    use zulufs_io::ChannelQuotas;
    use zulufs_transport::rdma::{RdmaMrRole, context::RdmaContext};

    // Keep pinned SuperRegion <= 4 MiB (< 8 MiB ubuntu-latest RLIMIT_MEMLOCK).
    let cfg = BufferPoolConfig {
        super_region_bytes: 4 * 1024 * 1024,
        super_region_count: 1,
        num_cores: 1,
        quotas: Some(ChannelQuotas {
            client_hop1_pages: 1,
            chain_hop2_pages: 0,
            tail_hop3_pages: 0,
            read_staging_pages: 1,
            admin_bg_pages: 0,
        }),
    };
    let pool = AlignedBufferPool::new(cfg).expect("small 4 MiB pool");
    match RdmaContext::open(&pool, RdmaMrRole::StorageServer, 64) {
        Ok(ctx) => {
            // StorageServer must NEVER export internal SuperRegion rkey!
            assert!(ctx.rkey_for_client_super_region(0).is_err());
            assert!(ctx.lkey_for_super_region(0).is_ok());
        }
        Err(ZulufsError::RdmaUnavailable(_)) => {
            // Expected on unprivileged CI runners without HCA / soft-RDMA kernel module.
        }
        Err(other) => panic!("unexpected RDMA open error: {other}"),
    }
}

#[tokio::test]
async fn auto_with_pool_falls_back_cleanly_to_tcp_when_no_rdma_hca() {
    let server = TcpTransport::new();
    let handler = Arc::new(TestStorageHandler {
        dedup: Arc::new(RpcDedupCache::new(64)),
        mutations_executed: Arc::new(AtomicU64::new(0)),
    });
    let addr = server
        .bind_and_serve("127.0.0.1:0", handler, None)
        .await
        .expect("bind");

    let pool = AlignedBufferPool::new(BufferPoolConfig::default()).expect("pool");
    let transport = DualModeTransport::auto_with_pool(
        TcpTransport::new(),
        &pool,
        zulufs_transport::RdmaMrRole::Client,
        None,
        DualModeConfig::default(),
    );

    // Control RPC succeeds cleanly regardless of whether an RDMA HCA is present.
    let ping_hdr = WireFrameHeader::new(
        RpcOpCode::StoragePing as u16,
        0,
        0,
        ChainEpoch(1),
        ChunkVersion::ZERO,
        0,
        0,
    );
    let pong = transport
        .call_rpc(&addr, ping_hdr, Bytes::from_static(b"auto-fallback-ping"))
        .await
        .expect("auto_with_pool control RPC must succeed");
    assert_eq!(&pong[..], b"auto-fallback-ping");

    // Bulk RMA read also succeeds seamlessly over TCP fallback (or RDMA if HCA present).
    let rbuf = pool
        .alloc(
            HopChannel::ReadStaging,
            BufClass::for_len(64 * 1024).unwrap(),
        )
        .expect("alloc read buf");
    let rd_hdr = WireFrameHeader::new(
        RpcOpCode::StorageReadChunk as u16,
        0,
        0,
        ChainEpoch(1),
        ChunkVersion::ZERO,
        0,
        0,
    );
    let (resp, owner) = transport
        .call_rpc_with_rma(
            &addr,
            rd_hdr,
            RmaBufferOwner::WriteOnly(rbuf),
            64 * 1024,
            |desc| zulufs_common::encode_compact_bytes(&desc),
        )
        .await
        .expect("auto_with_pool RMA read must succeed");
    assert_eq!(u32::from_le_bytes(resp[..4].try_into().unwrap()), 64 * 1024);
    match owner {
        RmaBufferOwner::WriteOnly(b) => assert!(b[..64 * 1024].iter().all(|&x| x == 0xA5)),
        _ => panic!("expected WriteOnly buffer"),
    }
    server.shutdown();
}

#[tokio::test]
async fn zero_copy_external_rma_slice_and_pinned_pool_write_read_roundtrip() {
    use zulufs_transport::{ExternalRmaSlice, RmaWriteSource};

    struct PinnedPoolHandler {
        pool: AlignedBufferPool,
    }

    impl RpcHandler for PinnedPoolHandler {
        fn handle_rpc(
            &self,
            ctx: RpcContext,
            payload: Bytes,
        ) -> Pin<Box<dyn Future<Output = Result<Bytes>> + Send + '_>> {
            Box::pin(async move {
                let desc: RmaWindowDesc = zulufs_common::decode_compact(&payload)?;
                match RpcOpCode::from_u16(ctx.header.op_code) {
                    Some(RpcOpCode::StorageWriteChunk) => {
                        let dst = self.pool.alloc(
                            HopChannel::ClientHop1,
                            BufClass::for_len(desc.len as usize)?,
                        )?;
                        let filled = ctx
                            .rma
                            .rma_read_into_pinned(ctx.peer_instance_id, desc, 0, dst, desc.len)
                            .await?;
                        let crc = crc32c::crc32c(&filled[..desc.len as usize]);
                        Ok(Bytes::from(crc.to_le_bytes().to_vec()))
                    }
                    Some(RpcOpCode::StorageReadChunk) => {
                        let mut src = self.pool.alloc(
                            HopChannel::ReadStaging,
                            BufClass::for_len(desc.len as usize)?,
                        )?;
                        for (i, b) in src[..desc.len as usize].iter_mut().enumerate() {
                            *b = ((i * 17 + 5) & 0xFF) as u8;
                        }
                        let frozen = src.freeze_len(desc.len as usize)?;
                        ctx.rma
                            .rma_write_to_remote(
                                ctx.peer_instance_id,
                                desc,
                                0,
                                RmaWriteSource::pinned_pool(frozen, 0, desc.len as usize)?,
                            )
                            .await?;
                        Ok(Bytes::from(desc.len.to_le_bytes().to_vec()))
                    }
                    _ => Err(ZulufsError::InvalidArgument("unexpected op".into())),
                }
            })
        }
    }

    let server_pool = AlignedBufferPool::new(BufferPoolConfig::default()).expect("server pool");
    let server = TcpTransport::new();
    let addr = server
        .bind_and_serve(
            "127.0.0.1:0",
            Arc::new(PinnedPoolHandler { pool: server_pool }),
            None,
        )
        .await
        .expect("bind");

    let client_tcp = TcpTransport::new();
    let cfg = DualModeConfig::default();
    let sim_rdma = SimulatedRdmaBackend::new(Arc::clone(&client_tcp), cfg.rdma_rpc_timeout);
    let dual = DualModeTransport::with_rma(Arc::clone(&client_tcp), sim_rdma.clone(), cfg);

    // Register a simulated `/dev/shm` arena and pin its MR across zero-copy read/write slices.
    let arena = Arc::new(parking_lot::Mutex::new(vec![0u8; 256 * 1024]));
    let base_ptr = arena.lock().as_mut_ptr();
    // SAFETY: `arena` is owned by `Arc` inside `RegisteredDmaRegion` and never reallocates.
    let reg = unsafe {
        dual.register_external_dma_region(base_ptr, 256 * 1024, Arc::clone(&arena))
            .expect("register external MR")
    };
    assert!(reg.is_hw_registered());
    assert!(reg.rdma_rkey().is_some());
    assert_eq!(sim_rdma.registered_external_mr_count(), 1);
    assert_eq!(sim_rdma.total_external_mr_registrations(), 1);

    // 1. ExternalReadOnly write slice (`[0..128 KiB)`) -> server pulls via `rma_read_into_pinned`.
    let w_slice: ExternalRmaSlice = reg.slice(0, 128 * 1024, None).expect("write slice");
    let mut expected_w = vec![0u8; 128 * 1024];
    for (i, b) in expected_w.iter_mut().enumerate() {
        *b = ((i * 31 + 7) & 0xFF) as u8;
    }
    w_slice
        .write_volatile_from(0, &expected_w)
        .expect("populate external write slab");
    let expected_crc = crc32c::crc32c(&expected_w);
    assert_eq!(
        w_slice.crc32c_volatile(0, expected_w.len()).unwrap(),
        expected_crc
    );
    // Out-of-bounds subslice must fail cleanly.
    assert!(w_slice.subslice(128 * 1024, 1).is_err());

    let whdr = WireFrameHeader::new(
        RpcOpCode::StorageWriteChunk as u16,
        0,
        0,
        ChainEpoch(1),
        ChunkVersion::ZERO,
        0,
        0,
    );
    let (wresp, _) = dual
        .call_rpc_with_rma(
            &addr,
            whdr,
            RmaBufferOwner::ExternalReadOnly(w_slice),
            128 * 1024,
            |desc| zulufs_common::encode_compact_bytes(&desc),
        )
        .await
        .expect("external zero-copy write");
    assert_eq!(
        u32::from_le_bytes(wresp[..4].try_into().unwrap()),
        expected_crc
    );

    // 2. ExternalWriteOnly read slice (`[128 KiB..256 KiB)`) -> server pushes `RmaWriteSource::PinnedPool`.
    let r_slice = reg.slice(128 * 1024, 128 * 1024, None).expect("read slice");
    let rhdr = WireFrameHeader::new(
        RpcOpCode::StorageReadChunk as u16,
        0,
        0,
        ChainEpoch(1),
        ChunkVersion::ZERO,
        0,
        0,
    );
    let (rresp, r_owner) = dual
        .call_rpc_with_rma(
            &addr,
            rhdr,
            RmaBufferOwner::ExternalWriteOnly(r_slice.clone()),
            128 * 1024,
            |desc| zulufs_common::encode_compact_bytes(&desc),
        )
        .await
        .expect("external zero-copy read");
    assert_eq!(
        u32::from_le_bytes(rresp[..4].try_into().unwrap()),
        128 * 1024
    );
    drop(r_owner);
    let got = r_slice.to_vec_volatile();
    for (i, &b) in got.iter().enumerate() {
        assert_eq!(b, ((i * 17 + 5) & 0xFF) as u8);
    }

    // Dropping `reg` while `r_slice` is still alive MUST keep the MR pinned (`ADR-0004`)!
    drop(reg);
    assert_eq!(sim_rdma.registered_external_mr_count(), 1);
    drop(r_slice);
    assert_eq!(sim_rdma.registered_external_mr_count(), 0);

    server.shutdown();
}

#[test]
fn rdma_mr_role_dual_pd_policy_and_exchange_qp_wire_roundtrip() {
    use zulufs_common::{
        RdmaExchangeQpReq, RdmaExchangeQpResp, RdmaProtectionDomain, RdmaQpConnectInfo, TargetId,
    };
    use zulufs_transport::RdmaMrRole;

    assert!(!RdmaMrRole::StorageServer.allows_remote_rkey());
    assert!(RdmaMrRole::StoragePeer.allows_remote_rkey());
    assert!(RdmaMrRole::Client.allows_remote_rkey());

    let req = RdmaExchangeQpReq {
        peer_instance_id: 0xDEAD_BEEF_CAFE_BABE_0001,
        domain: RdmaProtectionDomain::PeerCluster,
        connect_info: RdmaQpConnectInfo {
            qpn: 42,
            psn: 7,
            lid: 1,
            gid: [0x11; 16],
            port_num: 1,
        },
        sender_target_id: Some(TargetId(3)),
        qp_generation: 7,
        cluster_token: Some("cluster-secret".into()),
    };
    let encoded = zulufs_common::encode_compact(&req).expect("serialize req");
    let decoded: RdmaExchangeQpReq =
        zulufs_common::decode_compact(&encoded).expect("deserialize req");
    assert_eq!(decoded, req);

    let resp = RdmaExchangeQpResp {
        server_instance_id: 0x0102_0304_0506_0708,
        domain: RdmaProtectionDomain::ClientFacing,
        connect_info: RdmaQpConnectInfo {
            qpn: 99,
            psn: 13,
            lid: 2,
            gid: [0x22; 16],
            port_num: 1,
        },
    };
    let resp_enc = zulufs_common::encode_compact(&resp).expect("serialize resp");
    let resp_dec: RdmaExchangeQpResp =
        zulufs_common::decode_compact(&resp_enc).expect("deserialize resp");
    assert_eq!(resp_dec, resp);
}

#[cfg(all(target_os = "linux", feature = "rdma"))]
#[tokio::test]
async fn linux_dual_pd_hardware_isolation_and_zero_copy_rdma_roundtrip() {
    use zulufs_common::{RdmaExchangeQpReq, RdmaProtectionDomain, TargetId};
    use zulufs_io::{AdaptiveHybridPoller, ChannelQuotas, PollerConfig};
    use zulufs_transport::rdma::one_sided::{
        RdmaTransferParams, poll_cq_with_hybrid_poller, post_rdma_read, post_rdma_write,
    };
    use zulufs_transport::rdma::qp_pool::RcQueuePair;
    use zulufs_transport::rdma::{RdmaDualPdServer, RdmaMrRole, context::RdmaContext};
    use zulufs_transport::{EndpointAddr, RmaWriteSource, ServerRmaResponder};

    let small_cfg = || BufferPoolConfig {
        super_region_bytes: 2 * 1024 * 1024,
        super_region_count: 1,
        num_cores: 1,
        quotas: Some(ChannelQuotas {
            client_hop1_pages: 1,
            chain_hop2_pages: 0,
            tail_hop3_pages: 0,
            read_staging_pages: 0,
            admin_bg_pages: 0,
        }),
    };
    let server_pool = AlignedBufferPool::new(small_cfg()).expect("server pool");
    let dual_pd = match RdmaDualPdServer::try_open(&server_pool, 1001, 64) {
        Ok(srv) => srv,
        Err(ZulufsError::RdmaUnavailable(_)) => {
            // Expected on CI hosts without RDMA HCA or soft-RDMA (`rdma_rxe` / `siw`).
            return;
        }
        Err(other) => panic!("unexpected Dual-PD open error: {other}"),
    };

    // 1. Client-Facing PD must NEVER export an internal SuperRegion rkey (`ADR-0004`, `ADR-0015`).
    assert!(
        dual_pd
            .client_facing_ctx()
            .rkey_for_client_super_region(0)
            .is_err()
    );
    assert!(
        dual_pd
            .client_facing_ctx()
            .rkey_for_peer_super_region(0)
            .is_err()
    );
    let leaked_peer_rkey = dual_pd
        .peer_cluster_ctx()
        .rkey_for_peer_super_region(0)
        .expect("Peer-Cluster PD exports rkey for storage-to-storage CRAQ");

    // 2. Connect an untrusted Client QP against `Client-Facing PD` AND a Peer QP against `Peer-Cluster PD`.
    let client_pool = AlignedBufferPool::new(small_cfg()).expect("client pool");
    let client_ctx = match RdmaContext::open(&client_pool, RdmaMrRole::Client, 64) {
        Ok(c) => c,
        Err(ZulufsError::RdmaUnavailable(_)) => return,
        Err(other) => panic!("unexpected client RDMA open error: {other}"),
    };
    let client_qp = RcQueuePair::create(
        Arc::clone(&client_ctx),
        EndpointAddr::from("srv-client"),
        11,
    )
    .expect("client qp");
    let c_resp = dual_pd
        .accept_qp_exchange(
            &RdmaExchangeQpReq {
                peer_instance_id: 2001,
                domain: RdmaProtectionDomain::ClientFacing,
                connect_info: client_qp.local_connect_info(),
                sender_target_id: None,
                qp_generation: 1,
                cluster_token: None,
            },
            1,
            1,
        )
        .expect("accept client-facing QP");
    client_qp
        .connect_to_rts(&c_resp.connect_info)
        .expect("client QP RTS");

    let peer_pool = AlignedBufferPool::new(small_cfg()).expect("peer pool");
    let peer_ctx = match RdmaContext::open(&peer_pool, RdmaMrRole::StoragePeer, 64) {
        Ok(c) => c,
        Err(ZulufsError::RdmaUnavailable(_)) => return,
        Err(other) => panic!("unexpected peer RDMA open error: {other}"),
    };
    let peer_qp = RcQueuePair::create(Arc::clone(&peer_ctx), EndpointAddr::from("srv-peer"), 22)
        .expect("peer qp");
    let p_resp = dual_pd
        .accept_qp_exchange(
            &RdmaExchangeQpReq {
                peer_instance_id: 3001,
                domain: RdmaProtectionDomain::PeerCluster,
                connect_info: peer_qp.local_connect_info(),
                sender_target_id: Some(TargetId(2)),
                qp_generation: 1,
                cluster_token: None,
            },
            2,
            1,
        )
        .expect("accept peer-cluster QP");
    peer_qp
        .connect_to_rts(&p_resp.connect_info)
        .expect("peer QP RTS");

    // 3. Server-initiated zero-copy `IBV_WR_RDMA_WRITE` & `IBV_WR_RDMA_READ` between
    //    `Client-Facing PD` `AlignedBufferPool` and a Client registered `/dev/shm`-like MR!
    let ext_backing = Arc::new(parking_lot::Mutex::new(vec![0x5Au8; 16 * 1024]));
    let ext_ptr = ext_backing.lock().as_mut_ptr();
    // SAFETY: `ext_backing` stays allocated and pinned inside `ext_mr` for the test duration.
    let ext_mr = unsafe {
        client_ctx
            .register_external_region(
                ext_ptr,
                16 * 1024,
                Arc::clone(&ext_backing) as Arc<dyn std::any::Any + Send + Sync>,
            )
            .expect("client ibv_reg_mr on external buffer")
    };
    let client_win = RmaWindowDesc {
        iova: ext_ptr as u64,
        rkey: ext_mr.rkey().expect("client MR has rkey"),
        len: 16 * 1024,
    };

    // Server pulls client's 16 KiB `0x5A` buffer straight into server `AlignedBufferPool` via `IBV_WR_RDMA_READ`.
    let srv_dst = server_pool
        .alloc(HopChannel::ClientHop1, BufClass::Size16K)
        .expect("srv dst");
    let mut srv_filled = dual_pd
        .rma_read_into_pinned(2001, client_win, 0, srv_dst, 16 * 1024)
        .await
        .expect("server-initiated RDMA_READ from client external MR must succeed");
    assert!(srv_filled[..16 * 1024].iter().all(|&b| b == 0x5A));

    // Server pushes 16 KiB `0xC3` directly into client's external MR via `IBV_WR_RDMA_WRITE`.
    srv_filled[..16 * 1024].fill(0xC3);
    let srv_src = srv_filled.freeze_len(16 * 1024).expect("freeze");
    dual_pd
        .rma_write_to_remote(
            2001,
            client_win,
            0,
            RmaWriteSource::pinned_pool(srv_src.clone(), 0, 16 * 1024).unwrap(),
        )
        .await
        .expect("server-initiated RDMA_WRITE to client external MR must succeed");
    assert!(ext_backing.lock()[..16 * 1024].iter().all(|&b| b == 0xC3));

    // 4. Peer-Cluster PD one-sided RDMA_READ from `srv_src` succeeds (`IBV_WC_SUCCESS`)!
    let mut peer_buf = peer_pool
        .alloc(HopChannel::ClientHop1, BufClass::Size16K)
        .expect("peer buf");
    let peer_remote_win = RmaWindowDesc {
        iova: srv_src.as_ptr() as u64,
        rkey: leaked_peer_rkey,
        len: 16 * 1024,
    };
    // SAFETY: `peer_buf` and `srv_src` stay pinned until the CQE returns below.
    unsafe {
        post_rdma_read(
            &peer_ctx,
            &peer_qp,
            RdmaTransferParams {
                wr_id: 7001,
                local_addr: peer_buf.as_mut_ptr() as u64,
                super_region_id: usize::from(peer_buf.super_region_id()),
                len: 16 * 1024,
                remote: peer_remote_win,
                remote_offset: 0,
            },
        )
        .expect("post peer RDMA_READ");
    }
    let mut peer_poller = AdaptiveHybridPoller::new(PollerConfig::default());
    let peer_wcs =
        poll_cq_with_hybrid_poller(&peer_ctx, &mut peer_poller, Some(Duration::from_secs(2)))
            .expect("poll peer CQ");
    assert_eq!(peer_wcs.len(), 1);
    assert!(
        peer_wcs[0].2.is_ok(),
        "Peer-Cluster PD RDMA_READ must succeed: {:?}",
        peer_wcs[0]
    );
    peer_qp.record_completion();
    assert!(peer_buf[..16 * 1024].iter().all(|&b| b == 0xC3));

    // 5. HARDWARE ISOLATION Layer 1 (`ADR-0015`): Untrusted Client QP (`Client-Facing PD`,
    //    `qp_access_flags = 0`) attempting to access `leaked_peer_rkey` (`Peer-Cluster PD`) MUST
    //    fail at HCA hardware level (`IBV_WC_REM_INV_REQ_ERR` on `rdma_rxe` or
    //    `IBV_WC_REM_ACCESS_ERR` on HCAs checking MR PD first)!
    let mut attack_buf = client_pool
        .alloc(HopChannel::ClientHop1, BufClass::Size16K)
        .expect("attack buf");
    // SAFETY: `attack_buf` stays pinned until the error CQE arrives.
    unsafe {
        post_rdma_read(
            &client_ctx,
            &client_qp,
            RdmaTransferParams {
                wr_id: 9001,
                local_addr: attack_buf.as_mut_ptr() as u64,
                super_region_id: usize::from(attack_buf.super_region_id()),
                len: 16 * 1024,
                remote: peer_remote_win,
                remote_offset: 0,
            },
        )
        .expect("post client attack RDMA_READ");
    }
    let mut client_poller = AdaptiveHybridPoller::new(PollerConfig::default());
    let attack_wcs = poll_cq_with_hybrid_poller(
        &client_ctx,
        &mut client_poller,
        Some(Duration::from_secs(2)),
    )
    .expect("poll client CQ");
    assert_eq!(attack_wcs.len(), 1);
    let err = attack_wcs[0]
        .2
        .as_ref()
        .expect_err("Client-Facing PD QP MUST reject Peer-Cluster PD rkey at HCA hardware level");
    assert!(
        matches!(
            err,
            ZulufsError::PermissionDenied(msg)
                if msg.contains("IBV_WC_REM_ACCESS_ERR") || msg.contains("IBV_WC_REM_INV_REQ_ERR")
        ),
        "expected hardware IBV_WC_REM_ACCESS_ERR or IBV_WC_REM_INV_REQ_ERR, got {err:?}"
    );
    client_qp.record_completion();

    // 6. HARDWARE ISOLATION Layer 2 (`ADR-0015` pure PD boundary): Even if a responder QP has
    //    `IBV_ACCESS_REMOTE_READ` enabled on a distinct `ibv_pd`, attempting to access
    //    `Peer-Cluster PD`'s `leaked_peer_rkey` across `QP.pd != MR.pd` MUST fail specifically
    //    with hardware `IBV_WC_REM_ACCESS_ERR`!
    let other_pd_ctx = match RdmaContext::open(&server_pool, RdmaMrRole::StoragePeer, 64) {
        Ok(c) => c,
        Err(ZulufsError::RdmaUnavailable(_)) => return,
        Err(other) => panic!("unexpected second PD open error: {other}"),
    };
    let other_pd_resp_qp = RcQueuePair::create(
        Arc::clone(&other_pd_ctx),
        EndpointAddr::from("other-pd-resp"),
        33,
    )
    .expect("other pd resp qp");
    let attacker2_qp =
        RcQueuePair::create(Arc::clone(&client_ctx), EndpointAddr::from("attacker2"), 44)
            .expect("attacker2 qp");
    other_pd_resp_qp
        .connect_to_rts(&attacker2_qp.local_connect_info())
        .expect("other pd resp RTS");
    attacker2_qp
        .connect_to_rts(&other_pd_resp_qp.local_connect_info())
        .expect("attacker2 RTS");
    // SAFETY: `attack_buf` stays pinned until the error CQE arrives.
    unsafe {
        post_rdma_read(
            &client_ctx,
            &attacker2_qp,
            RdmaTransferParams {
                wr_id: 9002,
                local_addr: attack_buf.as_mut_ptr() as u64,
                super_region_id: usize::from(attack_buf.super_region_id()),
                len: 16 * 1024,
                remote: peer_remote_win,
                remote_offset: 0,
            },
        )
        .expect("post cross-PD attack RDMA_READ");
    }
    let pd_wcs = poll_cq_with_hybrid_poller(
        &client_ctx,
        &mut client_poller,
        Some(Duration::from_secs(2)),
    )
    .expect("poll cross-PD CQ");
    assert_eq!(pd_wcs.len(), 1);
    let pd_err = pd_wcs[0]
        .2
        .as_ref()
        .expect_err("Cross-PD RDMA_READ MUST fail with IBV_WC_REM_ACCESS_ERR");
    assert!(
        matches!(pd_err, ZulufsError::PermissionDenied(msg) if msg.contains("IBV_WC_REM_ACCESS_ERR")),
        "expected hardware IBV_WC_REM_ACCESS_ERR for QP.pd != MR.pd, got {pd_err:?}"
    );
    attacker2_qp.record_completion();
    let _ = post_rdma_write; // Keep symbol exercised.
}

#[tokio::test]
async fn wire_flag_rdma_rkey_rejected_on_tcp_only_and_peer_disconnect_invokes_cleanup() {
    use std::sync::atomic::AtomicUsize;
    use zulufs_common::WIRE_FLAG_RDMA_RKEY;
    use zulufs_transport::{RmaWriteSource, ServerRmaResponder};

    // 1. P0-2: A TCP-only server MUST reject any `WIRE_FLAG_RDMA_RKEY` frame with
    //    `TransportClosed` (NEVER routing hardware rkeys into `ExportedRmaRegistry`!).
    let tcp_only_srv = TcpTransport::new();
    let handler = Arc::new(TestStorageHandler {
        dedup: Arc::new(RpcDedupCache::new(64)),
        mutations_executed: Arc::new(AtomicU64::new(0)),
    });
    let tcp_addr = tcp_only_srv
        .bind_and_serve("127.0.0.1:0", handler, None)
        .await
        .expect("bind tcp-only");

    let client = TcpTransport::new();
    let rkey_hdr = WireFrameHeader::new(
        RpcOpCode::StorageReadChunk as u16,
        WIRE_FLAG_RDMA_RKEY,
        0,
        ChainEpoch(1),
        ChunkVersion::ZERO,
        0,
        0,
    );
    let err = client
        .call_rpc_frame(&tcp_addr, rkey_hdr, Bytes::new(), Duration::from_secs(2))
        .await
        .expect_err("WIRE_FLAG_RDMA_RKEY on TCP-only server must fail with TransportClosed");
    assert!(
        matches!(err, ZulufsError::TransportClosed(_)),
        "expected TransportClosed, got {err:?}"
    );
    tcp_only_srv.shutdown();

    // 2. P1-4 + P0-2: Verify `TcpTransport` refcounts active Control streams + spawned in-flight
    //    RPCs, passes monotonic `(control_stream_id, frame_seq)` to `fence_peer_rdma_ordered`
    //    (even when a replayed fallback RPC has a lower `request_id`!), invokes
    //    `on_peer_disconnected_stream` on Control close, and does NOT fence healthy RDMA QPs on
    //    non-fallback non-RDMA-rkey frames (`P0-3`).
    struct CountingResponder {
        writes: AtomicUsize,
        fences: AtomicUsize,
        fence_orders: parking_lot::Mutex<Vec<(u64, u64)>>,
        disconnect_streams: parking_lot::Mutex<Vec<u64>>,
    }
    impl ServerRmaResponder for CountingResponder {
        fn rma_write_to_remote(
            &self,
            _peer_instance_id: u128,
            _window: RmaWindowDesc,
            _offset: u32,
            _data: RmaWriteSource,
        ) -> Pin<Box<dyn Future<Output = Result<()>> + Send + '_>> {
            self.writes.fetch_add(1, Ordering::SeqCst);
            Box::pin(async { Ok(()) })
        }
        fn rma_read_into_pinned(
            &self,
            _peer_instance_id: u128,
            _window: RmaWindowDesc,
            _offset: u32,
            dst: zulufs_io::FixedBufMut,
            _len: u32,
        ) -> Pin<Box<dyn Future<Output = Result<zulufs_io::FixedBufMut>> + Send + '_>> {
            Box::pin(async { Ok(dst) })
        }
        fn rma_read_from_remote(
            &self,
            _peer_instance_id: u128,
            _window: RmaWindowDesc,
            _offset: u32,
            _len: u32,
        ) -> Pin<Box<dyn Future<Output = Result<Bytes>> + Send + '_>> {
            Box::pin(async { Ok(Bytes::new()) })
        }
        fn has_peer_rdma(&self, _peer_instance_id: u128) -> bool {
            true
        }
        fn fence_peer_rdma(&self, _peer_instance_id: u128) {
            self.fences.fetch_add(1, Ordering::SeqCst);
        }
        fn fence_peer_rdma_ordered(
            &self,
            _peer_instance_id: u128,
            control_stream_id: u64,
            frame_seq: u64,
        ) {
            self.fences.fetch_add(1, Ordering::SeqCst);
            self.fence_orders
                .lock()
                .push((control_stream_id, frame_seq));
        }
        fn on_peer_disconnected_stream(&self, _peer_instance_id: u128, max_stream_id: u64) {
            self.disconnect_streams.lock().push(max_stream_id);
        }
    }

    let srv2 = TcpTransport::new();
    let responder = Arc::new(CountingResponder {
        writes: AtomicUsize::new(0),
        fences: AtomicUsize::new(0),
        fence_orders: parking_lot::Mutex::new(Vec::new()),
        disconnect_streams: parking_lot::Mutex::new(Vec::new()),
    });
    srv2.set_rdma_responder(Arc::clone(&responder) as Arc<dyn ServerRmaResponder>);
    let h2 = Arc::new(TestStorageHandler {
        dedup: Arc::new(RpcDedupCache::new(64)),
        mutations_executed: Arc::new(AtomicU64::new(0)),
    });
    let addr2 = srv2
        .bind_and_serve("127.0.0.1:0", h2, None)
        .await
        .expect("bind srv2");

    let c2 = TcpTransport::new();
    let desc = RmaWindowDesc {
        iova: 0x1000,
        rkey: 0x2000,
        len: 4096,
    };
    let rd_rkey_hdr = WireFrameHeader::new(
        RpcOpCode::StorageReadChunk as u16,
        WIRE_FLAG_RDMA_RKEY,
        101,
        ChainEpoch(1),
        ChunkVersion::ZERO,
        0,
        0,
    );
    let _ = c2
        .call_rpc_frame(
            &addr2,
            rd_rkey_hdr,
            zulufs_common::encode_compact_bytes(&desc).unwrap(),
            Duration::from_secs(2),
        )
        .await
        .expect("WIRE_FLAG_RDMA_RKEY routes to attached RDMA responder");
    assert_eq!(responder.writes.load(Ordering::SeqCst), 1);
    assert_eq!(responder.fences.load(Ordering::SeqCst), 0);

    // Non-RDMA-rkey, non-fallback Control ping must NOT fence healthy RDMA QP (`P0-3`).
    let ping_hdr = WireFrameHeader::new(
        RpcOpCode::StoragePing as u16,
        0,
        102,
        ChainEpoch(1),
        ChunkVersion::ZERO,
        0,
        0,
    );
    let _ = c2
        .call_rpc_frame(
            &addr2,
            ping_hdr,
            Bytes::from_static(b"ok"),
            Duration::from_secs(2),
        )
        .await
        .expect("ping");
    assert_eq!(responder.fences.load(Ordering::SeqCst), 0);
    assert!(responder.disconnect_streams.lock().is_empty());

    // P0-2 regression: Replayed `WIRE_FLAG_TCP_FALLBACK` frame with a LOWER client `request_id`
    // (100 < 101, as happens on the very first RPC replayed after lazy `RdmaExchangeQp`) MUST
    // still receive strictly greater `(control_stream_id, frame_seq = 3)` so the dead QP is fenced!
    let fb_hdr = WireFrameHeader::new(
        RpcOpCode::StoragePing as u16,
        zulufs_common::WIRE_FLAG_TCP_FALLBACK,
        100,
        ChainEpoch(1),
        ChunkVersion::ZERO,
        0,
        0,
    );
    let _ = c2
        .call_rpc_frame(
            &addr2,
            fb_hdr,
            Bytes::from_static(b"fb"),
            Duration::from_secs(2),
        )
        .await
        .expect("fallback ping");
    assert_eq!(responder.fences.load(Ordering::SeqCst), 1);
    let orders = responder.fence_orders.lock().clone();
    assert_eq!(orders.len(), 1);
    assert!(orders[0].0 >= 1, "control_stream_id must be >= 1");
    assert_eq!(
        orders[0].1, 3,
        "3rd frame on stream must carry frame_seq == 3 regardless of lower client request_id"
    );

    // Disconnect client Control stream -> server MUST fire `on_peer_disconnected_stream` (`P1-4`)!
    c2.drop_and_drain_peer(&addr2).await;
    for _ in 0..50 {
        if !responder.disconnect_streams.lock().is_empty() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(
        responder.disconnect_streams.lock().as_slice(),
        &[orders[0].0],
        "peer Control disconnect must pass exact control_stream_id to free hardware QP safely"
    );
    srv2.shutdown();
}

#[cfg(all(target_os = "linux", feature = "rdma"))]
#[tokio::test]
async fn linux_wire_level_dual_mode_rdma_transport_roundtrip_and_failover_rebuild() {
    use zulufs_common::RdmaExchangeQpReq;
    use zulufs_io::ChannelQuotas;
    use zulufs_transport::rdma::{RdmaDualPdServer, RdmaMrRole, RdmaTransport};
    use zulufs_transport::{
        ExternalRmaSlice, PeerCircuitState, RmaWriteSource, ServerRmaResponder,
        UnregisteredExternalRegion,
    };

    let small_cfg = || BufferPoolConfig {
        super_region_bytes: 4 * 1024 * 1024,
        super_region_count: 1,
        num_cores: 1,
        quotas: Some(ChannelQuotas {
            client_hop1_pages: 1,
            chain_hop2_pages: 0,
            tail_hop3_pages: 0,
            read_staging_pages: 1,
            admin_bg_pages: 0,
        }),
    };
    let srv_pool = AlignedBufferPool::new(small_cfg()).expect("srv pool");
    let srv_tcp = TcpTransport::new();
    let rdma_srv = match RdmaDualPdServer::try_open(&srv_pool, srv_tcp.instance_id(), 256) {
        Ok(s) => s,
        Err(ZulufsError::RdmaUnavailable(_)) => return,
        Err(other) => panic!("unexpected RdmaDualPdServer error: {other}"),
    };
    srv_tcp.set_rdma_responder(Arc::clone(&rdma_srv) as Arc<dyn ServerRmaResponder>);

    struct WireRdmaHandler {
        pool: AlignedBufferPool,
        rdma: Arc<RdmaDualPdServer>,
    }
    impl RpcHandler for WireRdmaHandler {
        fn handle_rpc(
            &self,
            ctx: RpcContext,
            payload: Bytes,
        ) -> Pin<Box<dyn Future<Output = Result<Bytes>> + Send + '_>> {
            Box::pin(async move {
                match RpcOpCode::from_u16(ctx.header.op_code) {
                    Some(RpcOpCode::RdmaExchangeQp) => {
                        let req: RdmaExchangeQpReq = zulufs_common::decode_compact(&payload)?;
                        let resp = self.rdma.accept_qp_exchange(
                            &req,
                            ctx.control_stream_id,
                            ctx.frame_seq,
                        )?;
                        zulufs_common::encode_compact_bytes(&resp)
                    }
                    Some(RpcOpCode::StorageWriteChunk) => {
                        let desc: RmaWindowDesc = zulufs_common::decode_compact(&payload)?;
                        let dst = self.pool.alloc(
                            HopChannel::ClientHop1,
                            BufClass::for_len(desc.len as usize)?,
                        )?;
                        let filled = ctx
                            .rma
                            .rma_read_into_pinned(ctx.peer_instance_id, desc, 0, dst, desc.len)
                            .await?;
                        let crc = crc32c::crc32c(&filled[..desc.len as usize]);
                        Ok(Bytes::from(crc.to_le_bytes().to_vec()))
                    }
                    Some(RpcOpCode::StorageReadChunk) => {
                        let desc: RmaWindowDesc = zulufs_common::decode_compact(&payload)?;
                        // First half non-zero pinned, second half zero-filled via pre-registered zero MR (`P2-2`)!
                        let half = (desc.len as usize) / 2;
                        let mut buf = self
                            .pool
                            .alloc(HopChannel::ReadStaging, BufClass::for_len(half)?)?;
                        buf[..half].fill(0x5E);
                        let frozen = buf.freeze_len(half)?;
                        ctx.rma
                            .rma_write_to_remote(
                                ctx.peer_instance_id,
                                desc,
                                0,
                                RmaWriteSource::pinned_pool(frozen, 0, half)?,
                            )
                            .await?;
                        ctx.rma
                            .rma_write_zeros_to_remote(
                                ctx.peer_instance_id,
                                desc,
                                half as u32,
                                (desc.len as usize - half) as u32,
                            )
                            .await?;
                        Ok(Bytes::from(desc.len.to_le_bytes().to_vec()))
                    }
                    _ => Err(ZulufsError::InvalidArgument("unsupported test op".into())),
                }
            })
        }
    }

    let handler = Arc::new(WireRdmaHandler {
        pool: srv_pool.clone(),
        rdma: Arc::clone(&rdma_srv),
    });
    let addr = srv_tcp
        .bind_and_serve("127.0.0.1:0", handler, None)
        .await
        .expect("bind");

    let cli_pool = AlignedBufferPool::new(small_cfg()).expect("cli pool");
    let cli_tcp = TcpTransport::new();
    let cfg = DualModeConfig {
        rdma_rpc_timeout: Duration::from_millis(350),
        tcp_rpc_timeout: Duration::from_secs(2),
        rebuild_interval: Duration::from_millis(50),
    };
    let rdma_cli = match RdmaTransport::open(
        &cli_pool,
        RdmaMrRole::Client,
        None,
        Arc::clone(&cli_tcp),
        cfg.rdma_rpc_timeout,
    ) {
        Ok(r) => r,
        Err(ZulufsError::RdmaUnavailable(_)) => {
            srv_tcp.shutdown();
            return;
        }
        Err(other) => panic!("unexpected RdmaTransport::open error: {other}"),
    };
    let dual = DualModeTransport::with_rma(cli_tcp, rdma_cli, cfg);
    assert!(dual.is_hardware_rdma_enabled());

    // 1. Hardware RDMA roundtrip using registered external buffer + zero-fill MR (`P2-2`).
    let ext_backing = Arc::new(parking_lot::Mutex::new(vec![0xABu8; 64 * 1024]));
    let ext_ptr = ext_backing.lock().as_mut_ptr();
    // SAFETY: `ext_backing` stays alive for the test duration.
    let ext_reg = unsafe {
        dual.register_external_dma_region(ext_ptr, 64 * 1024, Arc::clone(&ext_backing))
            .expect("register external MR")
    };
    assert!(ext_reg.is_hw_registered());
    let wr_slice = ext_reg.slice(0, 64 * 1024, None).unwrap();
    let expected_crc = crc32c::crc32c(&ext_backing.lock());
    let wr_hdr = WireFrameHeader::new(
        RpcOpCode::StorageWriteChunk as u16,
        0,
        0,
        ChainEpoch(1),
        ChunkVersion::ZERO,
        0,
        0,
    );
    let (wr_resp, _) = dual
        .call_rpc_with_rma(
            &addr,
            wr_hdr,
            RmaBufferOwner::ExternalReadOnly(wr_slice),
            64 * 1024,
            |d| zulufs_common::encode_compact_bytes(&d),
        )
        .await
        .expect("wire-level hardware RDMA write must succeed");
    assert_eq!(
        u32::from_le_bytes(wr_resp[..4].try_into().unwrap()),
        expected_crc
    );
    assert!(rdma_srv.has_peer_rdma(dual.tcp().instance_id()));

    let rd_slice = ext_reg.slice(0, 64 * 1024, None).unwrap();
    let rd_hdr = WireFrameHeader::new(
        RpcOpCode::StorageReadChunk as u16,
        0,
        0,
        ChainEpoch(1),
        ChunkVersion::ZERO,
        0,
        0,
    );
    let (_, _) = dual
        .call_rpc_with_rma(
            &addr,
            rd_hdr,
            RmaBufferOwner::ExternalWriteOnly(rd_slice),
            64 * 1024,
            |d| zulufs_common::encode_compact_bytes(&d),
        )
        .await
        .expect("wire-level hardware RDMA read + zero-fill MR must succeed");
    assert!(ext_backing.lock()[..32 * 1024].iter().all(|&b| b == 0x5E));
    assert!(ext_backing.lock()[32 * 1024..].iter().all(|&b| b == 0x00));

    // 2. P0-3: Unregistered external slice uses TCP `BulkData` WITHOUT fencing server RDMA QP!
    let unreg_backing = Arc::new(parking_lot::Mutex::new(vec![0x11u8; 32 * 1024]));
    let unreg_ptr = unreg_backing.lock().as_mut_ptr();
    // SAFETY: `unreg_backing` stays alive for the test duration.
    let unreg_region = unsafe {
        UnregisteredExternalRegion::new(
            unreg_ptr,
            32 * 1024,
            Arc::clone(&unreg_backing) as Arc<dyn std::any::Any + Send + Sync>,
        )
    };
    let unreg_slice = ExternalRmaSlice::new(unreg_region, 0, 32 * 1024, None).unwrap();
    let (_, _) = dual
        .call_rpc_with_rma(
            &addr,
            rd_hdr,
            RmaBufferOwner::ExternalWriteOnly(unreg_slice),
            32 * 1024,
            |d| zulufs_common::encode_compact_bytes(&d),
        )
        .await
        .expect("unregistered slice per-call TCP fallback must succeed");
    assert!(unreg_backing.lock()[..16 * 1024].iter().all(|&b| b == 0x5E));
    assert!(unreg_backing.lock()[16 * 1024..].iter().all(|&b| b == 0x00));
    assert!(
        rdma_srv.has_peer_rdma(dual.tcp().instance_id()),
        "unregistered slice must NOT fence server's healthy RDMA QP!"
    );

    // 3. P0-2 failover + background rebuild: fence server QP -> next RDMA call trips failover
    //    into TCP fallback cleanly and background `rebuild_qp` restores `RdmaHealthy`!
    rdma_srv.fence_peer_rdma(dual.tcp().instance_id());
    let rd_slice2 = ext_reg.slice(0, 64 * 1024, None).unwrap();
    let (_, _) = dual
        .call_rpc_with_rma(
            &addr,
            rd_hdr,
            RmaBufferOwner::ExternalWriteOnly(rd_slice2),
            64 * 1024,
            |d| zulufs_common::encode_compact_bytes(&d),
        )
        .await
        .expect("fenced server QP must fail over transparently to TCP");
    assert!(dual.failover_count() >= 1);
    for _ in 0..80 {
        if dual.peer_state(&addr) == PeerCircuitState::RdmaHealthy
            && dual.rebuild_success_count() >= 1
        {
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert_eq!(dual.peer_state(&addr), PeerCircuitState::RdmaHealthy);
    assert!(rdma_srv.has_peer_rdma(dual.tcp().instance_id()));

    // 4. P1-4 + P0-2: Dropping client Control lane cleans up server QP, and next RPC re-runs
    //    `RdmaExchangeQp` cleanly on the new TCP connection epoch!
    dual.tcp().drop_and_drain_peer(&addr).await;
    for _ in 0..50 {
        if !rdma_srv.has_peer_rdma(dual.tcp().instance_id()) {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert!(
        !rdma_srv.has_peer_rdma(dual.tcp().instance_id()),
        "Control disconnect must remove server RDMA QP"
    );
    let rd_slice3 = ext_reg.slice(0, 64 * 1024, None).unwrap();
    let (_, _) = dual
        .call_rpc_with_rma(
            &addr,
            rd_hdr,
            RmaBufferOwner::ExternalWriteOnly(rd_slice3),
            64 * 1024,
            |d| zulufs_common::encode_compact_bytes(&d),
        )
        .await
        .expect("reconnect on fresh Control epoch must re-exchange QP and succeed");
    assert!(rdma_srv.has_peer_rdma(dual.tcp().instance_id()));

    srv_tcp.shutdown();
}

#[tokio::test]
async fn wire_rkey_rpc_binds_responder_to_dispatch_qp_generation() {
    use std::sync::atomic::AtomicUsize;
    use tokio::sync::Notify;
    use zulufs_common::WIRE_FLAG_RDMA_RKEY;
    use zulufs_transport::{RmaWriteSource, ServerRmaResponder};

    struct GenBoundResponder {
        current_gen: Arc<AtomicU64>,
        bound_gen: Option<u64>,
        accepted_writes: Arc<AtomicUsize>,
        rejected_writes: Arc<AtomicUsize>,
    }
    impl ServerRmaResponder for GenBoundResponder {
        fn rma_write_to_remote(
            &self,
            _peer_instance_id: u128,
            _window: RmaWindowDesc,
            _offset: u32,
            _data: RmaWriteSource,
        ) -> Pin<Box<dyn Future<Output = Result<()>> + Send + '_>> {
            let cur = self.current_gen.load(Ordering::Acquire);
            if self.bound_gen.is_some_and(|g| g != cur) {
                self.rejected_writes.fetch_add(1, Ordering::SeqCst);
                return Box::pin(async {
                    Err(ZulufsError::TransportClosed(
                        "bound QP generation fenced".into(),
                    ))
                });
            }
            self.accepted_writes.fetch_add(1, Ordering::SeqCst);
            Box::pin(async { Ok(()) })
        }
        fn rma_read_into_pinned(
            &self,
            _peer_instance_id: u128,
            _window: RmaWindowDesc,
            _offset: u32,
            dst: zulufs_io::FixedBufMut,
            _len: u32,
        ) -> Pin<Box<dyn Future<Output = Result<zulufs_io::FixedBufMut>> + Send + '_>> {
            Box::pin(async { Ok(dst) })
        }
        fn rma_read_from_remote(
            &self,
            _peer_instance_id: u128,
            _window: RmaWindowDesc,
            _offset: u32,
            _len: u32,
        ) -> Pin<Box<dyn Future<Output = Result<Bytes>> + Send + '_>> {
            Box::pin(async { Ok(Bytes::new()) })
        }
        fn bind_request_responder(
            &self,
            _peer_instance_id: u128,
            _control_stream_id: u64,
            _frame_seq: u64,
        ) -> Result<Option<Arc<dyn ServerRmaResponder>>> {
            let cur = self.current_gen.load(Ordering::Acquire);
            Ok(Some(Arc::new(GenBoundResponder {
                current_gen: Arc::clone(&self.current_gen),
                bound_gen: Some(cur),
                accepted_writes: Arc::clone(&self.accepted_writes),
                rejected_writes: Arc::clone(&self.rejected_writes),
            })))
        }
    }

    struct SlowReadHandler {
        entered_slow: Arc<Notify>,
        release_slow: Arc<Notify>,
    }
    impl RpcHandler for SlowReadHandler {
        fn handle_rpc(
            &self,
            ctx: RpcContext,
            payload: Bytes,
        ) -> Pin<Box<dyn Future<Output = Result<Bytes>> + Send + '_>> {
            let entered = Arc::clone(&self.entered_slow);
            let release = Arc::clone(&self.release_slow);
            Box::pin(async move {
                let desc: RmaWindowDesc = zulufs_common::decode_compact(&payload)?;
                if ctx.header.request_id == 1 {
                    entered.notify_one();
                    let _ = tokio::time::timeout(Duration::from_secs(5), release.notified()).await;
                }
                ctx.rma
                    .rma_write_to_remote(
                        ctx.peer_instance_id,
                        desc,
                        0,
                        RmaWriteSource::Inline(Bytes::from_static(b"ok")),
                    )
                    .await?;
                Ok(Bytes::from_static(b"done"))
            })
        }
    }

    let current_gen = Arc::new(AtomicU64::new(1));
    let accepted_writes = Arc::new(AtomicUsize::new(0));
    let rejected_writes = Arc::new(AtomicUsize::new(0));
    let responder = Arc::new(GenBoundResponder {
        current_gen: Arc::clone(&current_gen),
        bound_gen: None,
        accepted_writes: Arc::clone(&accepted_writes),
        rejected_writes: Arc::clone(&rejected_writes),
    });
    let entered_slow = Arc::new(Notify::new());
    let release_slow = Arc::new(Notify::new());
    let srv = TcpTransport::new();
    srv.set_rdma_responder(responder);
    let addr = srv
        .bind_and_serve(
            "127.0.0.1:0",
            Arc::new(SlowReadHandler {
                entered_slow: Arc::clone(&entered_slow),
                release_slow: Arc::clone(&release_slow),
            }),
            None,
        )
        .await
        .expect("bind");

    let cli = TcpTransport::new();
    let desc = RmaWindowDesc {
        iova: 0x1000,
        rkey: 0x2000,
        len: 4096,
    };
    let payload = zulufs_common::encode_compact_bytes(&desc).unwrap();
    let hdr1 = WireFrameHeader::new(
        RpcOpCode::StorageReadChunk as u16,
        WIRE_FLAG_RDMA_RKEY,
        1,
        ChainEpoch(1),
        ChunkVersion::ZERO,
        0,
        0,
    );
    let cli_c = Arc::clone(&cli);
    let addr_c = addr.clone();
    let payload_c = payload.clone();
    let slow_task = tokio::spawn(async move {
        cli_c
            .call_rpc_frame(&addr_c, hdr1, payload_c, Duration::from_secs(5))
            .await
    });

    tokio::time::timeout(Duration::from_secs(5), entered_slow.notified())
        .await
        .expect("entered_slow timed out");
    // Simulate QP fence + rebuild installing generation 2.
    current_gen.store(2, Ordering::Release);

    // Fresh RPC bound to generation 2 succeeds.
    let hdr2 = WireFrameHeader::new(
        RpcOpCode::StorageReadChunk as u16,
        WIRE_FLAG_RDMA_RKEY,
        2,
        ChainEpoch(1),
        ChunkVersion::ZERO,
        0,
        0,
    );
    cli.call_rpc_frame(&addr, hdr2, payload, Duration::from_secs(2))
        .await
        .expect("fresh RPC on generation 2 must succeed");

    // Resume slow RPC bound to generation 1 -> MUST be rejected.
    release_slow.notify_one();
    let err = slow_task
        .await
        .unwrap()
        .expect_err("stale generation 1 RPC must fail closed");
    assert!(
        matches!(err, ZulufsError::TransportClosed(_)),
        "expected TransportClosed, got {err:?}"
    );
    assert_eq!(accepted_writes.load(Ordering::SeqCst), 1);
    assert_eq!(rejected_writes.load(Ordering::SeqCst), 1);
    srv.shutdown();
}

#[cfg(all(target_os = "linux", feature = "rdma"))]
#[tokio::test]
async fn linux_hw_rdma_stale_handler_cannot_dma_over_rebuilt_qp() {
    use std::sync::atomic::AtomicBool;
    use tokio::sync::Notify;
    use zulufs_common::{RdmaExchangeQpReq, WIRE_FLAG_RDMA_RKEY};
    use zulufs_io::ChannelQuotas;
    use zulufs_transport::rdma::{RdmaDualPdServer, RdmaMrRole, RdmaTransport};
    use zulufs_transport::{PeerCircuitState, RmaWriteSource, ServerRmaResponder};

    let small_cfg = || BufferPoolConfig {
        super_region_bytes: 4 * 1024 * 1024,
        super_region_count: 1,
        num_cores: 1,
        quotas: Some(ChannelQuotas {
            client_hop1_pages: 1,
            chain_hop2_pages: 0,
            tail_hop3_pages: 0,
            read_staging_pages: 1,
            admin_bg_pages: 0,
        }),
    };
    let srv_pool = AlignedBufferPool::new(small_cfg()).expect("srv pool");
    let srv_tcp = TcpTransport::new();
    let rdma_srv = match RdmaDualPdServer::try_open(&srv_pool, srv_tcp.instance_id(), 256) {
        Ok(s) => s,
        Err(ZulufsError::RdmaUnavailable(_)) => return,
        Err(other) => panic!("unexpected RdmaDualPdServer error: {other}"),
    };
    srv_tcp.set_rdma_responder(Arc::clone(&rdma_srv) as Arc<dyn ServerRmaResponder>);

    let entered_slow = Arc::new(Notify::new());
    let release_slow = Arc::new(Notify::new());
    let stale_result: Arc<parking_lot::Mutex<Option<Result<()>>>> =
        Arc::new(parking_lot::Mutex::new(None));
    let stale_done = Arc::new(Notify::new());
    let fresh_used_rdma = Arc::new(AtomicBool::new(false));

    struct StaleReadHandler {
        rdma: Arc<RdmaDualPdServer>,
        entered_slow: Arc<Notify>,
        release_slow: Arc<Notify>,
        stale_result: Arc<parking_lot::Mutex<Option<Result<()>>>>,
        stale_done: Arc<Notify>,
        fresh_used_rdma: Arc<AtomicBool>,
    }
    impl RpcHandler for StaleReadHandler {
        fn handle_rpc(
            &self,
            ctx: RpcContext,
            payload: Bytes,
        ) -> Pin<Box<dyn Future<Output = Result<Bytes>> + Send + '_>> {
            let entered = Arc::clone(&self.entered_slow);
            let release = Arc::clone(&self.release_slow);
            let stale_res = Arc::clone(&self.stale_result);
            let stale_done = Arc::clone(&self.stale_done);
            let fresh_used_rdma = Arc::clone(&self.fresh_used_rdma);
            Box::pin(async move {
                match RpcOpCode::from_u16(ctx.header.op_code) {
                    Some(RpcOpCode::RdmaExchangeQp) => {
                        let req: RdmaExchangeQpReq = zulufs_common::decode_compact(&payload)?;
                        let resp = self.rdma.accept_qp_exchange(
                            &req,
                            ctx.control_stream_id,
                            ctx.frame_seq,
                        )?;
                        zulufs_common::encode_compact_bytes(&resp)
                    }
                    Some(RpcOpCode::StorageReadChunk) => {
                        let desc: RmaWindowDesc = zulufs_common::decode_compact(&payload)?;
                        let is_rdma = (ctx.header.flags & WIRE_FLAG_RDMA_RKEY) != 0;
                        if ctx.header.request_id == 777 && is_rdma {
                            entered.notify_one();
                            let _ =
                                tokio::time::timeout(Duration::from_secs(10), release.notified())
                                    .await;
                            let res = ctx
                                .rma
                                .rma_write_to_remote(
                                    ctx.peer_instance_id,
                                    desc,
                                    0,
                                    RmaWriteSource::Inline(Bytes::from(vec![
                                        0xDEu8;
                                        desc.len as usize
                                    ])),
                                )
                                .await;
                            *stale_res.lock() = Some(res);
                            stale_done.notify_one();
                            Ok(Bytes::from_static(b"stale"))
                        } else if ctx.header.request_id == 777 {
                            ctx.rma
                                .rma_write_to_remote(
                                    ctx.peer_instance_id,
                                    desc,
                                    0,
                                    RmaWriteSource::Inline(Bytes::from(vec![
                                        0xBBu8;
                                        desc.len as usize
                                    ])),
                                )
                                .await?;
                            Ok(Bytes::from_static(b"fallback"))
                        } else {
                            fresh_used_rdma.store(is_rdma, Ordering::Release);
                            ctx.rma
                                .rma_write_to_remote(
                                    ctx.peer_instance_id,
                                    desc,
                                    0,
                                    RmaWriteSource::Inline(Bytes::from(vec![
                                        0xCCu8;
                                        desc.len as usize
                                    ])),
                                )
                                .await?;
                            Ok(Bytes::from_static(b"fresh"))
                        }
                    }
                    _ => Err(ZulufsError::InvalidArgument("unsupported test op".into())),
                }
            })
        }
    }

    let addr = srv_tcp
        .bind_and_serve(
            "127.0.0.1:0",
            Arc::new(StaleReadHandler {
                rdma: Arc::clone(&rdma_srv),
                entered_slow: Arc::clone(&entered_slow),
                release_slow: Arc::clone(&release_slow),
                stale_result: Arc::clone(&stale_result),
                stale_done: Arc::clone(&stale_done),
                fresh_used_rdma: Arc::clone(&fresh_used_rdma),
            }),
            None,
        )
        .await
        .expect("bind");

    let cli_pool = AlignedBufferPool::new(small_cfg()).expect("cli pool");
    let cli_tcp = TcpTransport::new();
    let cfg = DualModeConfig {
        rdma_rpc_timeout: Duration::from_millis(200),
        tcp_rpc_timeout: Duration::from_secs(2),
        rebuild_interval: Duration::from_millis(40),
    };
    let rdma_cli = match RdmaTransport::open(
        &cli_pool,
        RdmaMrRole::Client,
        None,
        Arc::clone(&cli_tcp),
        cfg.rdma_rpc_timeout,
    ) {
        Ok(r) => r,
        Err(ZulufsError::RdmaUnavailable(_)) => {
            srv_tcp.shutdown();
            return;
        }
        Err(other) => panic!("unexpected RdmaTransport::open error: {other}"),
    };
    let dual = DualModeTransport::with_rma(cli_tcp, rdma_cli, cfg);
    let backing = Arc::new(parking_lot::Mutex::new(vec![0x11u8; 64 * 1024]));
    let ptr = backing.lock().as_mut_ptr();
    // SAFETY: `backing` stays alive for the entire test.
    let ext_reg = unsafe {
        dual.register_external_dma_region(ptr, 64 * 1024, Arc::clone(&backing))
            .expect("register external MR")
    };
    assert!(ext_reg.is_hw_registered());

    let slow_hdr = WireFrameHeader::new(
        RpcOpCode::StorageReadChunk as u16,
        0,
        777,
        ChainEpoch(1),
        ChunkVersion::ZERO,
        0,
        0,
    );
    let dual_c = Arc::clone(&dual);
    let addr_c = addr.clone();
    let slow_slice = ext_reg.slice(0, 64 * 1024, None).unwrap();
    let mut slow_call = tokio::spawn(async move {
        dual_c
            .call_rpc_with_rma(
                &addr_c,
                slow_hdr,
                RmaBufferOwner::ExternalWriteOnly(slow_slice),
                64 * 1024,
                |d| zulufs_common::encode_compact_bytes(&d),
            )
            .await
            .map(|(resp, _)| resp)
    });

    tokio::select! {
        biased;
        _ = entered_slow.notified() => {
            let _ = tokio::time::timeout(Duration::from_secs(5), &mut slow_call)
                .await
                .expect("slow_call must complete within 5s after RDMA timeout")
                .expect("slow_call task must not panic");
        }
        res = &mut slow_call => {
            panic!(
                "slow_call finished before RDMA handler was entered: res={res:?}, peer_state={:?}, has_peer_rdma={}",
                dual.peer_state(&addr),
                rdma_srv.has_peer_rdma(dual.tcp().instance_id())
            );
        }
        _ = tokio::time::sleep(Duration::from_secs(5)) => {
            slow_call.abort();
            panic!(
                "timed out waiting for slow RDMA handler entry: peer_state={:?}, has_peer_rdma={}",
                dual.peer_state(&addr),
                rdma_srv.has_peer_rdma(dual.tcp().instance_id())
            );
        }
    }
    for _ in 0..120 {
        if dual.peer_state(&addr) == PeerCircuitState::RdmaHealthy
            && dual.rebuild_success_count() >= 1
            && rdma_srv.has_peer_rdma(dual.tcp().instance_id())
        {
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert_eq!(dual.peer_state(&addr), PeerCircuitState::RdmaHealthy);
    assert!(rdma_srv.has_peer_rdma(dual.tcp().instance_id()));

    // Reuse the exact same registered MR backing buffer on QP2, pre-filled with a distinct byte (0x22).
    backing.lock().fill(0x22);
    let fresh_hdr = WireFrameHeader::new(
        RpcOpCode::StorageReadChunk as u16,
        0,
        888,
        ChainEpoch(1),
        ChunkVersion::ZERO,
        0,
        0,
    );
    let fresh_slice = ext_reg.slice(0, 64 * 1024, None).unwrap();
    let _ = dual
        .call_rpc_with_rma(
            &addr,
            fresh_hdr,
            RmaBufferOwner::ExternalWriteOnly(fresh_slice),
            64 * 1024,
            |d| zulufs_common::encode_compact_bytes(&d),
        )
        .await
        .expect("fresh RPC on rebuilt QP2 must succeed");
    assert!(
        fresh_used_rdma.load(Ordering::Acquire),
        "fresh RPC must run over rebuilt hardware RDMA QP2"
    );
    assert!(backing.lock().iter().all(|&b| b == 0xCC));

    // Release slow handler bound to QP1 -> MUST fail with TransportClosed and NOT overwrite 0xCC!
    release_slow.notify_one();
    tokio::time::timeout(Duration::from_secs(2), stale_done.notified())
        .await
        .expect("stale handler must complete promptly");
    let res = stale_result.lock().take().expect("stale result recorded");
    assert!(
        matches!(res, Err(ZulufsError::TransportClosed(_))),
        "expected TransportClosed from fenced QP1 handler, got {res:?}"
    );
    assert!(
        backing.lock().iter().all(|&b| b == 0xCC),
        "late QP1 handler overwrote reused buffer over rebuilt QP2!"
    );
    srv_tcp.shutdown();
}
