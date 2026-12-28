//! M4 Layer-2 USRBIO verification & chaos test suite (`ADR-0004`, `ADR-0007`).

use std::collections::HashMap;
use std::future::Future;
use std::os::fd::AsRawFd;
use std::os::unix::net::UnixStream as StdUnixStream;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use parking_lot::Mutex;
use tempfile::TempDir;
use zulufs_common::{
    ChunkAllocMap, DurabilityPolicy, FileType, InodeAttr, InodeId, Result, StripeSeed, ZulufsError,
};
use zulufs_transport::{DualModeConfig, DualModeTransport, EndpointAddr, TcpTransport};
use zulufs_usrbio::scm_rights::{
    HandoffSessionCursor, PrewarmSessionMeta, SessionRingConfig, recv_framed_with_fd,
};
use zulufs_usrbio::{
    ActivePeersTracker, ReadRangeItem, ReadRangeSpec, RingHeader, SessionIsolationCtx, ShmLayout,
    ShmRegion, SlabAllocator, SlabPoolKind, SlabState, UsrbioBackend, UsrbioClient,
    UsrbioClientConfig, UsrbioDaemon, UsrbioDaemonConfig, UsrbioQuarantineQueue, UsrbioRequest,
    UsrbioResponse,
};

struct InMemoryBackend {
    files: Mutex<HashMap<String, (InodeId, Vec<u8>)>>,
    inode_to_path: Mutex<HashMap<InodeId, String>>,
    next_ino: AtomicU64,
    closed_sessions: Mutex<Vec<u64>>,
    delay_path: Mutex<Option<(String, Duration, Vec<EndpointAddr>)>>,
}

impl InMemoryBackend {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            files: Mutex::new(HashMap::new()),
            inode_to_path: Mutex::new(HashMap::new()),
            next_ino: AtomicU64::new(10),
            closed_sessions: Mutex::new(Vec::new()),
            delay_path: Mutex::new(None),
        })
    }

    fn seed_file(&self, path: &str, data: Vec<u8>) -> InodeId {
        let ino = InodeId::from_raw(self.next_ino.fetch_add(1, Ordering::Relaxed));
        self.files.lock().insert(path.to_owned(), (ino, data));
        self.inode_to_path.lock().insert(ino, path.to_owned());
        ino
    }

    fn set_delay(&self, path: &str, delay: Duration, peers: Vec<EndpointAddr>) {
        *self.delay_path.lock() = Some((path.to_owned(), delay, peers));
    }

    fn make_attr(ino: InodeId, size: u64) -> InodeAttr {
        InodeAttr {
            inode_id: ino,
            file_type: FileType::Regular,
            mode: 0o644,
            uid: 0,
            gid: 0,
            nlink: 1,
            size,
            atime_ns: 0,
            mtime_ns: 0,
            ctime_ns: 0,
            durability: DurabilityPolicy::DurableCraq3,
            data_generation: 1,
            truncate_seq: 0,
            pending_zero_offset: None,
            stripe_seed: StripeSeed::default(),
            has_stripe_overrides: false,
            symlink_target: None,
            quota_root_ino: None,
            alloc_map: ChunkAllocMap::default(),
        }
    }
}

impl UsrbioBackend for InMemoryBackend {
    fn handle_op<'a>(
        &'a self,
        ctx: &'a SessionIsolationCtx,
        req: UsrbioRequest,
        active_peers: ActivePeersTracker,
    ) -> Pin<Box<dyn Future<Output = Result<UsrbioResponse>> + Send + 'a>> {
        Box::pin(async move {
            match req {
                UsrbioRequest::Ping => Ok(UsrbioResponse::U64(ctx.session_id)),
                UsrbioRequest::Stat { path } => {
                    let g = self.files.lock();
                    let (ino, data) = g
                        .get(&path)
                        .ok_or_else(|| ZulufsError::EntryNotFound(path.clone()))?;
                    Ok(UsrbioResponse::Attr(Self::make_attr(
                        *ino,
                        data.len() as u64,
                    )))
                }
                UsrbioRequest::PreadPath { path, offset, len } => {
                    let delay_cfg = self.delay_path.lock().clone();
                    if let Some((dp, dur, peers)) = delay_cfg
                        && dp == path
                    {
                        for p in peers {
                            active_peers.record_peer(p);
                        }
                        tokio::time::sleep(dur).await;
                    }
                    let g = self.files.lock();
                    let (_ino, data) = g
                        .get(&path)
                        .ok_or_else(|| ZulufsError::EntryNotFound(path.clone()))?;
                    let start = (offset as usize).min(data.len());
                    let end = start.saturating_add(len).min(data.len());
                    Ok(UsrbioResponse::Bytes(data[start..end].to_vec()))
                }
                UsrbioRequest::PwritePath { path, offset, data } => {
                    let delay_cfg = self.delay_path.lock().clone();
                    if let Some((dp, dur, peers)) = delay_cfg
                        && dp == path
                    {
                        for p in peers {
                            active_peers.record_peer(p);
                        }
                        tokio::time::sleep(dur).await;
                    }
                    let mut g = self.files.lock();
                    let entry = g.entry(path.clone()).or_insert_with(|| {
                        let ino = InodeId::from_raw(self.next_ino.fetch_add(1, Ordering::Relaxed));
                        self.inode_to_path.lock().insert(ino, path.clone());
                        (ino, Vec::new())
                    });
                    let end = (offset as usize) + data.len();
                    if entry.1.len() < end {
                        entry.1.resize(end, 0);
                    }
                    entry.1[offset as usize..end].copy_from_slice(&data);
                    Ok(UsrbioResponse::Written(data.len()))
                }
                UsrbioRequest::ReadRangesPath {
                    items,
                    total_slab_bytes,
                } => {
                    let g = self.files.lock();
                    let mut out = vec![0u8; total_slab_bytes];
                    for it in items {
                        let (_ino, data) = g
                            .get(&it.path)
                            .ok_or_else(|| ZulufsError::EntryNotFound(it.path.clone()))?;
                        let start = (it.offset as usize).min(data.len());
                        let avail = data.len().saturating_sub(start).min(it.len as usize);
                        let dst_start = it.dst_offset as usize;
                        if dst_start + avail <= out.len() {
                            out[dst_start..dst_start + avail]
                                .copy_from_slice(&data[start..start + avail]);
                        }
                    }
                    Ok(UsrbioResponse::Bytes(out))
                }
                UsrbioRequest::ReadRangesInode {
                    specs,
                    total_slab_bytes,
                } => {
                    let i2p = self.inode_to_path.lock();
                    let g = self.files.lock();
                    let mut out = vec![0u8; total_slab_bytes];
                    for sp in specs {
                        let ino = InodeId::from_raw(sp.inode_id);
                        let path = i2p
                            .get(&ino)
                            .ok_or_else(|| ZulufsError::PermissionDenied(format!("{ino:?}")))?;
                        let (_i, data) = g
                            .get(path)
                            .ok_or_else(|| ZulufsError::EntryNotFound(path.clone()))?;
                        let start = (sp.offset as usize).min(data.len());
                        let avail = data.len().saturating_sub(start).min(sp.len as usize);
                        let dst_start = sp.dst_offset as usize;
                        if dst_start + avail <= out.len() {
                            out[dst_start..dst_start + avail]
                                .copy_from_slice(&data[start..start + avail]);
                        }
                    }
                    Ok(UsrbioResponse::Bytes(out))
                }
                _ => Ok(UsrbioResponse::Empty),
            }
        })
    }

    fn on_session_closed<'a>(
        &'a self,
        session_id: u64,
    ) -> Pin<Box<dyn Future<Output = ()> + Send + 'a>> {
        Box::pin(async move {
            self.closed_sessions.lock().push(session_id);
        })
    }
}

#[test]
fn ring_header_exact_256b_layout_and_immediate_unlinked_0600_shm() {
    assert_eq!(std::mem::size_of::<RingHeader>(), 256);
    let tmp = TempDir::new().expect("tmp");
    let shm_dir = tmp.path().join("shm");
    let layout = ShmLayout::compute(16, 16, 4, 4, 65536).expect("layout");
    let shm = ShmRegion::create_isolated(&shm_dir, 42, 7, 0xCAFE, layout).expect("shm");
    shm.validate_header_once(42).expect("valid header");

    // Immediate unlink invariant: ZERO leftover files in `shm_dir` even while `shm` is live!
    let leftover: Vec<_> = std::fs::read_dir(&shm_dir).expect("read_dir").collect();
    assert!(
        leftover.is_empty(),
        "immediate-unlinked SHM must leave 0 files on disk, found {}",
        leftover.len()
    );

    // Volatile byte round-trip across slab boundaries.
    let pattern: Vec<u8> = (0..12345u32).map(|i| (i % 251) as u8).collect();
    shm.write_slab_bytes_volatile(3, 17, &pattern)
        .expect("write");
    let mut out = vec![0u8; pattern.len()];
    shm.read_slab_bytes_volatile(3, 17, &mut out).expect("read");
    assert_eq!(out, pattern);
    assert!(shm.read_slab_bytes_volatile(99, 0, &mut out).is_err());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn multi_peer_watermarked_quarantine_and_live_write_slab_recovery() {
    let tmp = TempDir::new().expect("tmp");
    let layout = ShmLayout::compute(16, 16, 2, 2, 16384).expect("layout");
    let shm = Arc::new(
        ShmRegion::create_isolated(&tmp.path().join("shm"), 99, 1, 0, layout).expect("shm"),
    );
    let alloc = SlabAllocator::new(99, Arc::clone(&shm));
    let write_tokens = alloc.lease_all_initial_write_slabs();
    assert_eq!(write_tokens.len(), 2);

    // Partition isolation: acquiring ALL Write slabs leaves ALL Read slabs free!
    let w_lease0 = alloc
        .accept_client_write_slab(write_tokens[0].slab_index, write_tokens[0].generation)
        .expect("accept w0");
    let w_lease1 = alloc
        .accept_client_write_slab(write_tokens[1].slab_index, write_tokens[1].generation)
        .expect("accept w1");
    let r_lease0 = alloc.try_acquire_read_slab().expect("read slab 0 free");
    let r_lease1 = alloc.try_acquire_read_slab().expect("read slab 1 free");
    assert!(alloc.try_acquire_read_slab().is_none());
    assert_eq!(r_lease0.kind, SlabPoolKind::Read);
    assert_eq!(w_lease0.kind, SlabPoolKind::Write);

    // Quarantine `w_lease0` across TWO hedged peers (`peer_a`, `peer_b`)!
    let tcp = TcpTransport::new();
    let transport = DualModeTransport::tcp_only(tcp, DualModeConfig::default());
    let peer_a = EndpointAddr::from("127.0.0.1:41001");
    let peer_b = EndpointAddr::from("127.0.0.1:41002");

    // Mint a pre-quarantine stale token BEFORE quarantining `w_lease0` (must NOT release!).
    let stale_tok_a = transport
        .request_qp_drain_fence(&peer_a)
        .await
        .expect("stale a");
    let q = UsrbioQuarantineQueue::new();
    let q_id = q.quarantine_slab(vec![peer_a.clone(), peer_b.clone()], w_lease0.clone());
    assert!(alloc.mark_quarantined(&w_lease0, q_id));
    assert_eq!(
        alloc.slab_state(w_lease0.slab_index),
        Some(SlabState::Quarantined {
            generation: w_lease0.generation,
            quarantine_id: q_id,
        })
    );
    // Watermark 0 (stale pre-quarantine) releases NOTHING!
    assert!(q.ack_peer_fence(&stale_tok_a, 0).is_empty());
    assert_eq!(q.len(), 1);

    // Peer A finishes drain -> still waiting on Peer B!
    let tok_a = transport
        .request_qp_drain_fence(&peer_a)
        .await
        .expect("drain a");
    assert!(q.ack_peer_fence(&tok_a, q_id).is_empty());
    assert_eq!(q.len(), 1);

    // Peer B finishes drain -> slab finally released & re-leased with bumped generation for live session!
    let tok_b = transport
        .request_qp_drain_fence(&peer_b)
        .await
        .expect("drain b");
    let released = q.ack_peer_fence(&tok_b, q_id);
    assert_eq!(released.len(), 1);
    assert!(q.is_empty());
    let re_tok = alloc
        .release_from_quarantine(&released[0], true)
        .expect("live write slab must produce fresh SlabToken");
    assert_eq!(re_tok.slab_index, w_lease0.slab_index);
    assert!(re_tok.generation > w_lease0.generation);

    // Cleanup remaining leases cleanly.
    alloc.abort_read_slab_to_free(&r_lease0);
    alloc.abort_read_slab_to_free(&r_lease1);
    let _ = alloc.release_write_slab_for_reuse(&w_lease1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn multithreaded_usrbio_client_vectorized_ranges_and_timeout_quarantine() {
    let tmp = TempDir::new().expect("tmp");
    let sock_path = tmp.path().join("u.sock");
    let backend = InMemoryBackend::new();
    let ino_a = backend.seed_file("/weights_a.bin", vec![0xAA; 8192]);
    let ino_b = backend.seed_file("/weights_b.bin", vec![0xBB; 8192]);
    // Slow file triggers daemon timeout & multi-peer quarantine recovery!
    backend.set_delay(
        "/slow_timeout.bin",
        Duration::from_millis(400),
        vec![EndpointAddr::from("127.0.0.1:49991")],
    );

    let tcp = TcpTransport::new();
    let transport = DualModeTransport::tcp_only(tcp, DualModeConfig::default());
    let mut dcfg = UsrbioDaemonConfig::new(sock_path.clone());
    dcfg.shm_dir = tmp.path().join("shm");
    dcfg.op_timeout = Duration::from_millis(120);
    let backend_dyn: Arc<dyn UsrbioBackend> = backend.clone();
    let daemon = UsrbioDaemon::start(dcfg, backend_dyn, transport)
        .await
        .expect("start daemon");

    // Run 8 concurrent threads sharing ONE `UsrbioClient` on blocking OS threads.
    let mut ccfg = UsrbioClientConfig::new(sock_path.clone());
    ccfg.ring_config = SessionRingConfig {
        sq_capacity: 32,
        cq_capacity: 32,
        read_slab_count: 4,
        write_slab_count: 4,
        slab_size: 32 * 1024,
    };
    ccfg.op_timeout = Duration::from_secs(3);
    let client = Arc::new(UsrbioClient::connect(ccfg).expect("connect"));
    assert!(client.ping().expect("ping") >= 1);

    let mut handles = Vec::new();
    for tid in 0..8usize {
        let c = Arc::clone(&client);
        handles.push(std::thread::spawn(move || {
            for iter in 0..10usize {
                let mut dst = vec![0u8; 2048];
                let items = vec![
                    ReadRangeItem {
                        path: "/weights_a.bin".into(),
                        offset: (iter * 128) as u64,
                        len: 1024,
                        dst_offset: 0,
                    },
                    ReadRangeItem {
                        path: "/weights_b.bin".into(),
                        offset: (tid * 128) as u64,
                        len: 1024,
                        dst_offset: 1024,
                    },
                ];
                let got = c
                    .read_ranges_into(&items, &mut dst)
                    .expect("read_ranges_into");
                assert_eq!(got, 2048);
                assert!(dst[..1024].iter().all(|&b| b == 0xAA));
                assert!(dst[1024..].iter().all(|&b| b == 0xBB));
            }
        }));
    }
    for h in handles {
        h.join().expect("thread join");
    }

    // Also test packed `#[repr(C)] ReadRangeSpec` inode fast path!
    let mut inode_dst = vec![0u8; 512];
    let n = client
        .read_inode_ranges_into(
            &[
                ReadRangeSpec {
                    inode_id: ino_a.as_raw(),
                    offset: 0,
                    len: 256,
                    dst_offset: 0,
                },
                ReadRangeSpec {
                    inode_id: ino_b.as_raw(),
                    offset: 0,
                    len: 256,
                    dst_offset: 256,
                },
            ],
            &mut inode_dst,
        )
        .expect("read_inode_ranges_into");
    assert_eq!(n, 512);
    assert!(inode_dst[..256].iter().all(|&b| b == 0xAA));
    assert!(inode_dst[256..].iter().all(|&b| b == 0xBB));

    // Trigger write timeout -> daemon quarantines Write slab -> QP/TCP drain returns Write slab to live client!
    let err = client.pwrite("/slow_timeout.bin", 0, b"timeout_data");
    assert!(err.is_err(), "slow op must time out on daemon");
    tokio::time::sleep(Duration::from_millis(150)).await;
    assert!(
        daemon.quarantine().is_empty(),
        "quarantined slab must drain cleanly after peer fence"
    );
    // Live client can still perform writes cleanly (recovered write slab back in `free_write_ring`).
    assert_eq!(
        client
            .pwrite("/fresh.bin", 0, b"recovered_ok")
            .expect("pwrite"),
        12
    );
    let mut verify = vec![0u8; 12];
    assert_eq!(
        client
            .pread_into("/fresh.bin", 0, &mut verify)
            .expect("pread"),
        12
    );
    assert_eq!(&verify, b"recovered_ok");

    drop(client);
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(daemon.active_session_count(), 0);
    assert!(!backend.closed_sessions.lock().is_empty());
    daemon.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn scm_rights_prewarm_cursor_handoff_and_upgrading_transparent_reconnect() {
    let tmp = TempDir::new().expect("tmp");
    let sock_path = tmp.path().join("u2.sock");
    let backend = InMemoryBackend::new();
    backend.seed_file("/ckpt.bin", vec![0x5A; 4096]);

    let tcp = TcpTransport::new();
    let transport = DualModeTransport::tcp_only(tcp, DualModeConfig::default());
    let mut dcfg = UsrbioDaemonConfig::new(sock_path.clone());
    dcfg.shm_dir = tmp.path().join("shm");
    let backend_dyn: Arc<dyn UsrbioBackend> = backend.clone();
    let daemon = UsrbioDaemon::start(dcfg, backend_dyn, transport)
        .await
        .expect("start daemon");

    let mut ccfg = UsrbioClientConfig::new(sock_path.clone());
    ccfg.upgrade_reconnect_timeout = Duration::from_secs(3);
    let client = UsrbioClient::connect(ccfg.clone()).expect("connect");
    let orig_sid = client.session_id().expect("sid");

    // 1. Pre-warm `SCM_RIGHTS` `shm_fd` export to standby daemon socketpair.
    let (tx_sock, rx_sock) = StdUnixStream::pair().expect("socketpair");
    let exported = daemon
        .export_sessions_for_prewarm(&tx_sock)
        .expect("export prewarm");
    assert_eq!(exported, 1);
    let (cnt_bytes, _) = recv_framed_with_fd(rx_sock.as_raw_fd(), 64).expect("recv count");
    assert_eq!(u32::from_le_bytes(cnt_bytes[0..4].try_into().unwrap()), 1);
    let (meta_bytes, shm_fd_opt) =
        recv_framed_with_fd(rx_sock.as_raw_fd(), 4096).expect("recv prewarm");
    let meta: PrewarmSessionMeta = zulufs_common::decode_compact(&meta_bytes).expect("meta");
    assert_eq!(meta.session_id, orig_sid);
    let prewarm_shm_fd = shm_fd_opt.expect("received shm_fd via SCM_RIGHTS");
    let layout = ShmLayout::compute(
        meta.ring_config.sq_capacity,
        meta.ring_config.cq_capacity,
        meta.ring_config.read_slab_count,
        meta.ring_config.write_slab_count,
        meta.ring_config.slab_size,
    )
    .expect("layout");
    let standby_shm = ShmRegion::from_fd(prewarm_shm_fd, layout).expect("standby mmap");
    standby_shm.validate_header_once(orig_sid).expect("valid");

    // 2. Cutover `SCM_RIGHTS` `session_sock_fd` + ring cursor export.
    let handed = daemon
        .handoff_sessions_cursors(&tx_sock)
        .expect("handoff cursors");
    assert_eq!(handed, 1);
    let (hcnt, _) = recv_framed_with_fd(rx_sock.as_raw_fd(), 64).expect("hcnt");
    assert_eq!(u32::from_le_bytes(hcnt[0..4].try_into().unwrap()), 1);
    let (cur_bytes, sock_fd_opt) = recv_framed_with_fd(rx_sock.as_raw_fd(), 4096).expect("cursor");
    let cursor: HandoffSessionCursor = zulufs_common::decode_compact(&cur_bytes).expect("cursor");
    assert_eq!(cursor.session_id, orig_sid);
    assert!(sock_fd_opt.is_some(), "must receive live session_sock_fd");

    // 3. `RING_FLAG_DAEMON_UPGRADING` transparent reconnect fallback!
    daemon.set_upgrading_flag(true);
    let d_bg = Arc::clone(&daemon);
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(80)).await;
        d_bg.set_upgrading_flag(false);
    });
    let mut buf = vec![0u8; 4096];
    let got = tokio::task::spawn_blocking(move || {
        let n = client.pread_into("/ckpt.bin", 0, &mut buf)?;
        Ok::<_, ZulufsError>((n, buf, client.session_id()?))
    })
    .await
    .expect("join")
    .expect("transparent reconnect during upgrade must succeed");
    assert_eq!(got.0, 4096);
    assert!(got.1.iter().all(|&b| b == 0x5A));
    assert_ne!(got.2, orig_sid, "reconnected cleanly to fresh session");

    daemon.shutdown().await;
}

/// Helper entry invoked as a real OS subprocess by `multiprocess_sigkill_chaos_zero_leaked_slabs`.
#[test]
fn sigkill_worker_child_entry() {
    let Ok(sock) = std::env::var("ZULUFS_CHAOS_SOCK") else {
        return;
    };
    let mut cfg = UsrbioClientConfig::new(sock.into());
    cfg.ring_config = SessionRingConfig {
        sq_capacity: 16,
        cq_capacity: 16,
        read_slab_count: 4,
        write_slab_count: 4,
        slab_size: 16 * 1024,
    };
    let client = UsrbioClient::connect(cfg).expect("child connect");
    let mut buf = vec![0u8; 4096];
    loop {
        let n = client
            .pread_into("/dataset.bin", 0, &mut buf)
            .expect("pread");
        assert_eq!(n, 4096);
        assert!(buf.iter().all(|&b| b == 0x7E));
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn multiprocess_sigkill_chaos_zero_leaked_slabs() {
    let tmp = TempDir::new().expect("tmp");
    let sock_path = tmp.path().join("c.sock");
    let backend = InMemoryBackend::new();
    backend.seed_file("/dataset.bin", vec![0x7E; 4096]);

    let tcp = TcpTransport::new();
    let transport = DualModeTransport::tcp_only(tcp, DualModeConfig::default());
    let mut dcfg = UsrbioDaemonConfig::new(sock_path.clone());
    dcfg.shm_dir = tmp.path().join("shm");
    let backend_dyn: Arc<dyn UsrbioBackend> = backend.clone();
    let daemon = UsrbioDaemon::start(dcfg, backend_dyn, transport)
        .await
        .expect("start daemon");

    let exe = std::env::current_exe().expect("current_exe");
    let mut children = Vec::new();
    for _ in 0..6 {
        let child = std::process::Command::new(&exe)
            .arg("--exact")
            .arg("sigkill_worker_child_entry")
            .arg("--nocapture")
            .env("ZULUFS_CHAOS_SOCK", &sock_path)
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null())
            .spawn()
            .expect("spawn child");
        children.push(child);
    }

    // Wait for workers to connect and hammer `/dev/shm` rings.
    for _ in 0..40 {
        if daemon.active_session_count() >= 4 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert!(
        daemon.active_session_count() > 0,
        "child workers must connect"
    );

    // Repeatedly `SIGKILL` half the workers and spawn replacements while a survivor verifies data!
    for round in 0..3 {
        for idx in (0..children.len()).step_by(2) {
            let pid = children[idx].id() as libc::pid_t;
            // SAFETY: `pid` is a child process spawned by this test and not yet reaped.
            unsafe {
                let _ = libc::kill(pid, libc::SIGKILL);
            }
            let _ = children[idx].wait();
            children[idx] = std::process::Command::new(&exe)
                .arg("--exact")
                .arg("sigkill_worker_child_entry")
                .arg("--nocapture")
                .env("ZULUFS_CHAOS_SOCK", &sock_path)
                .stdout(std::process::Stdio::null())
                .stderr(std::process::Stdio::null())
                .spawn()
                .expect("respawn child");
        }
        // Verify a fresh client has ZERO deadlock and ZERO cross-request corruption!
        let sp = sock_path.clone();
        let ok = tokio::task::spawn_blocking(move || {
            let c = UsrbioClient::connect(UsrbioClientConfig::new(sp))?;
            let mut b = vec![0u8; 4096];
            let n = c.pread_into("/dataset.bin", 0, &mut b)?;
            Ok::<_, ZulufsError>(n == 4096 && b.iter().all(|&x| x == 0x7E))
        })
        .await
        .expect("join")
        .expect("probe");
        assert!(ok, "round {round} probe failed");
    }

    // SIGKILL ALL workers and verify EPOLLHUP instant 100% session & slab reclamation!
    for mut ch in children {
        let pid = ch.id() as libc::pid_t;
        // SAFETY: `pid` is a live child owned by this test.
        unsafe {
            let _ = libc::kill(pid, libc::SIGKILL);
        }
        let _ = ch.wait();
    }

    for _ in 0..60 {
        if daemon.active_session_count() == 0 && daemon.quarantine().is_empty() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert_eq!(
        daemon.active_session_count(),
        0,
        "all SIGKILLed worker sessions must reclaim via EPOLLHUP"
    );
    assert!(
        daemon.quarantine().is_empty(),
        "0 quarantined slabs left after SIGKILL cleanup"
    );
    assert_eq!(
        daemon.aggregate_slab_stats(),
        (0, 0, 0, 0),
        "0 permanently leaked slabs"
    );
    daemon.shutdown().await;
}
