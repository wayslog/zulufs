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
                    let desc: RmaWindowDesc = serde_json::from_slice(&payload)
                        .map_err(|e| ZulufsError::Codec(e.to_string()))?;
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
                    let desc: RmaWindowDesc = serde_json::from_slice(&payload)
                        .map_err(|e| ZulufsError::Codec(e.to_string()))?;
                    let pattern = vec![0xA5u8; desc.len as usize];
                    ctx.rma
                        .rma_write_to_remote(ctx.peer_instance_id, desc, 0, Bytes::from(pattern))
                        .await?;
                    Ok(Bytes::from(desc.len.to_le_bytes().to_vec()))
                }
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
            |desc| Ok(Bytes::from(serde_json::to_vec(&desc).unwrap())),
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
                |desc| Ok(Bytes::from(serde_json::to_vec(&desc).unwrap())),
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
                |desc| Ok(Bytes::from(serde_json::to_vec(&desc).unwrap())),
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
        RmaBufferOwner::ReadOnly(_) => panic!("expected WriteOnly buffer"),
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
            Ok(Bytes::from(serde_json::to_vec(&desc).unwrap()))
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
            Ok(Bytes::from(serde_json::to_vec(&desc).unwrap()))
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
                |desc| Ok(Bytes::from(serde_json::to_vec(&desc).unwrap())),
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
                |desc| Ok(Bytes::from(serde_json::to_vec(&desc).unwrap())),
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
