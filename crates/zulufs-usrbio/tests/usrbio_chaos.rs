//! M4 Layer-2 USRBIO verification & chaos test suite (`ADR-0004`, `ADR-0007`).

use std::collections::HashMap;
use std::future::Future;
use std::io::Read;
use std::os::fd::AsRawFd;
use std::os::unix::net::UnixStream as StdUnixStream;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use parking_lot::Mutex;
use tempfile::TempDir;
use zulufs_common::{
    ChunkAllocMap, DurabilityPolicy, FileType, InodeAttr, InodeId, KvNamespaceId, Result,
    StripeSeed, ZulufsError,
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
                UsrbioRequest::PreadPath {
                    path,
                    offset,
                    len,
                    dst,
                } => {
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
                    if let Some(target) = dst {
                        let slice = &data[start..end];
                        if !slice.is_empty() {
                            target.write_volatile(0, slice)?;
                        }
                        Ok(UsrbioResponse::DmaReadCompleted {
                            bytes_transferred: slice.len(),
                            aux_flags: 0,
                        })
                    } else {
                        Ok(UsrbioResponse::Bytes(data[start..end].to_vec()))
                    }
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
                    let bytes = data.to_vec_volatile();
                    let mut g = self.files.lock();
                    let entry = g.entry(path.clone()).or_insert_with(|| {
                        let ino = InodeId::from_raw(self.next_ino.fetch_add(1, Ordering::Relaxed));
                        self.inode_to_path.lock().insert(ino, path.clone());
                        (ino, Vec::new())
                    });
                    let end = (offset as usize) + bytes.len();
                    if entry.1.len() < end {
                        entry.1.resize(end, 0);
                    }
                    entry.1[offset as usize..end].copy_from_slice(&bytes);
                    Ok(UsrbioResponse::Written(bytes.len()))
                }
                UsrbioRequest::ReadRangesPath {
                    items,
                    total_slab_bytes,
                    dst,
                } => {
                    let g = self.files.lock();
                    if let Some(target) = dst {
                        target.zero_volatile(0, total_slab_bytes)?;
                        for it in items {
                            let (_ino, data) = g
                                .get(&it.path)
                                .ok_or_else(|| ZulufsError::EntryNotFound(it.path.clone()))?;
                            let start = (it.offset as usize).min(data.len());
                            let avail = data.len().saturating_sub(start).min(it.len as usize);
                            let dst_start = it.dst_offset as usize;
                            if dst_start + avail <= total_slab_bytes && avail > 0 {
                                target.write_volatile(dst_start, &data[start..start + avail])?;
                            }
                        }
                        Ok(UsrbioResponse::DmaReadCompleted {
                            bytes_transferred: total_slab_bytes,
                            aux_flags: 0,
                        })
                    } else {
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
                }
                UsrbioRequest::ReadRangesInode {
                    specs,
                    total_slab_bytes,
                    dst,
                } => {
                    let i2p = self.inode_to_path.lock();
                    let g = self.files.lock();
                    if let Some(target) = dst {
                        target.zero_volatile(0, total_slab_bytes)?;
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
                            if dst_start + avail <= total_slab_bytes && avail > 0 {
                                target.write_volatile(dst_start, &data[start..start + avail])?;
                            }
                        }
                        Ok(UsrbioResponse::DmaReadCompleted {
                            bytes_transferred: total_slab_bytes,
                            aux_flags: 0,
                        })
                    } else {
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
    {
        use std::os::unix::fs::PermissionsExt;
        let mode = std::fs::symlink_metadata(daemon.socket_path())
            .expect("primary socket metadata")
            .permissions()
            .mode()
            & 0o777;
        assert_eq!(mode, 0o600, "primary USRBIO socket must be 0o600");
    }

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
    // SAFETY: `geteuid` and `getegid` are thread-safe libc queries with no preconditions.
    let (euid, egid) = unsafe { (libc::geteuid(), libc::getegid()) };
    assert_eq!(meta.peer_uid, euid);
    assert_eq!(meta.peer_gid, egid);
    assert!(!meta.bound_scope);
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
    assert_eq!(cursor.peer_uid, euid);
    assert_eq!(cursor.peer_gid, egid);
    assert!(!cursor.bound_scope);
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

#[tokio::test]
async fn per_session_shm_mr_registration_and_zero_copy_read_write_quarantine() {
    use zulufs_transport::SimulatedRdmaBackend;

    let tmp = TempDir::new().unwrap();
    let sock_path = tmp.path().join("usrbio-mr.sock");

    let tcp = TcpTransport::new();
    let cfg = DualModeConfig {
        rdma_rpc_timeout: Duration::from_millis(80),
        tcp_rpc_timeout: Duration::from_millis(200),
        rebuild_interval: Duration::from_millis(50),
    };
    let sim_rdma = SimulatedRdmaBackend::new(Arc::clone(&tcp), cfg.rdma_rpc_timeout);
    let transport = DualModeTransport::with_rma(tcp, sim_rdma.clone(), cfg);

    let backend = InMemoryBackend::new();
    let mut dcfg = UsrbioDaemonConfig::new(sock_path.clone());
    dcfg.shm_dir = tmp.path().join("shm");
    dcfg.op_timeout = Duration::from_millis(120);
    let backend_dyn: Arc<dyn UsrbioBackend> = backend.clone();
    let daemon = UsrbioDaemon::start(dcfg, backend_dyn, transport)
        .await
        .expect("start daemon");

    // Connect two isolated USRBIO sessions -> each gets its own `/dev/shm` MR registered!
    let sp1 = sock_path.clone();
    let sp2 = sock_path.clone();
    let c1 = tokio::task::spawn_blocking(move || {
        UsrbioClient::connect(UsrbioClientConfig::new(sp1)).expect("connect c1")
    })
    .await
    .unwrap();
    let c2 = tokio::task::spawn_blocking(move || {
        UsrbioClient::connect(UsrbioClientConfig::new(sp2)).expect("connect c2")
    })
    .await
    .unwrap();

    assert_eq!(daemon.registered_session_mr_count(), 2);
    assert_eq!(daemon.hw_registered_session_mr_count(), 2);
    assert_eq!(sim_rdma.registered_external_mr_count(), 2);

    // Zero-copy 256 KiB write + read round-trip through `/dev/shm` slabs.
    let payload: Vec<u8> = (0..256 * 1024)
        .map(|i| ((i * 19 + 3) & 0xFF) as u8)
        .collect();
    let p_clone = payload.clone();
    let c1 = tokio::task::spawn_blocking(move || {
        let written = c1
            .pwrite("/zero-copy.bin", 0, &p_clone)
            .expect("pwrite 256 KiB");
        assert_eq!(written, p_clone.len());
        let mut out = vec![0u8; p_clone.len()];
        let n = c1
            .pread_into("/zero-copy.bin", 0, &mut out)
            .expect("pread 256 KiB");
        assert_eq!(n, p_clone.len());
        assert_eq!(out, p_clone);
        c1
    })
    .await
    .unwrap();

    // Inject read timeout with an attributed storage peer -> pre-acquired Read slab MUST enter
    // quarantine and drain via `QpDrainFenceToken` (`ADR-0004`)!
    let peer = EndpointAddr::from("127.0.0.1:49991");
    backend.set_delay("/zero-copy.bin", Duration::from_millis(500), vec![peer]);
    let c1 = tokio::task::spawn_blocking(move || {
        let mut out = vec![0u8; 64 * 1024];
        let err = c1
            .pread_into("/zero-copy.bin", 0, &mut out)
            .expect_err("expected ETIMEDOUT on stalled read");
        assert!(matches!(err, ZulufsError::Io(_)));
        c1
    })
    .await
    .unwrap();

    // Wait for `QpDrainFenceToken` to drain and release the quarantined Read slab!
    for _ in 0..80 {
        if sim_rdma.total_fences() >= 1 && daemon.quarantine().is_empty() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert!(sim_rdma.total_fences() >= 1);
    assert!(daemon.quarantine().is_empty());

    // Disconnect both clients -> both per-session `/dev/shm` MRs deregister cleanly (`0` leaked)!
    drop(c1);
    drop(c2);
    for _ in 0..60 {
        if daemon.active_session_count() == 0 && sim_rdma.registered_external_mr_count() == 0 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(daemon.active_session_count(), 0);
    assert_eq!(sim_rdma.registered_external_mr_count(), 0);
    daemon.shutdown().await;
}

#[tokio::test]
async fn detached_dma_peer_quarantines_read_slab_on_fallback_and_dma_completed() {
    use zulufs_transport::SimulatedRdmaBackend;

    struct DetachedDmaBackend {
        peer_fallback: EndpointAddr,
        peer_sparse: EndpointAddr,
        peer_dma: EndpointAddr,
    }

    impl UsrbioBackend for DetachedDmaBackend {
        fn handle_op<'a>(
            &'a self,
            _ctx: &'a SessionIsolationCtx,
            req: UsrbioRequest,
            active_peers: ActivePeersTracker,
        ) -> Pin<Box<dyn Future<Output = Result<UsrbioResponse>> + Send + 'a>> {
            Box::pin(async move {
                match req {
                    UsrbioRequest::PreadPath { path, len, .. } => {
                        if path == "/fallback-after-detached" {
                            active_peers.record_peer(self.peer_fallback.clone());
                            active_peers.record_detached_dma_peer(self.peer_fallback.clone());
                            Ok(UsrbioResponse::Bytes(vec![0xAB; len]))
                        } else if path == "/sparse-not-found-after-detached" {
                            // Models `P0-4`: hedged secondary won with `ChunkNotFound` -> client
                            // returns `DmaReadOutcome::FallbackBytes(Vec::new())` -> `Bytes(vec![])`
                            // so daemon quarantines Read slab AND returns 0 bytes (never EBUSY!).
                            active_peers.record_peer(self.peer_sparse.clone());
                            active_peers.record_detached_dma_peer(self.peer_sparse.clone());
                            Ok(UsrbioResponse::Bytes(Vec::new()))
                        } else {
                            active_peers.record_peer(self.peer_dma.clone());
                            active_peers.record_detached_dma_peer(self.peer_dma.clone());
                            Ok(UsrbioResponse::DmaReadCompleted {
                                bytes_transferred: len,
                                aux_flags: 0,
                            })
                        }
                    }
                    _ => Ok(UsrbioResponse::Empty),
                }
            })
        }

        fn on_session_closed<'a>(
            &'a self,
            _session_id: u64,
        ) -> Pin<Box<dyn Future<Output = ()> + Send + 'a>> {
            Box::pin(async {})
        }
    }

    let tmp = TempDir::new().unwrap();
    let sock_path = tmp.path().join("usrbio-detached.sock");
    let tcp = TcpTransport::new();
    let cfg = DualModeConfig::default();
    let sim_rdma = SimulatedRdmaBackend::new(Arc::clone(&tcp), cfg.rdma_rpc_timeout);
    let transport = DualModeTransport::with_rma(tcp, sim_rdma.clone(), cfg);

    let mut dcfg = UsrbioDaemonConfig::new(sock_path.clone());
    dcfg.shm_dir = tmp.path().join("shm");
    let backend: Arc<dyn UsrbioBackend> = Arc::new(DetachedDmaBackend {
        peer_fallback: EndpointAddr::from("127.0.0.1:49998"),
        peer_sparse: EndpointAddr::from("127.0.0.1:49997"),
        peer_dma: EndpointAddr::from("127.0.0.1:49999"),
    });
    let daemon = UsrbioDaemon::start(dcfg, backend, transport)
        .await
        .expect("start daemon");

    let sp = sock_path.clone();
    let client = tokio::task::spawn_blocking(move || {
        let c = UsrbioClient::connect(UsrbioClientConfig::new(sp)).expect("connect");
        // 1. Hedged fallback after detached primary returns fallback bytes AND quarantines original Read slab.
        let mut out = vec![0u8; 4096];
        let n = c
            .pread_into("/fallback-after-detached", 0, &mut out)
            .expect("fallback bytes read must succeed");
        assert_eq!(n, 4096);
        assert!(out.iter().all(|&b| b == 0xAB));

        // 1b (P0-4). Hedged sparse `ChunkNotFound` after detached primary returns 0 bytes cleanly
        //     (NEVER `EBUSY`!) while still quarantining & fencing the original Read slab.
        let n_sparse = c
            .pread_into("/sparse-not-found-after-detached", 0, &mut out)
            .expect("sparse ChunkNotFound fallback must succeed with 0 bytes, never EBUSY");
        assert_eq!(n_sparse, 0);

        // 2. Defense-in-depth: even if `DmaReadCompleted` ever arrived with a detached primary peer,
        //    daemon MUST quarantine the slab and refuse to hand it to the client (returning EBUSY).
        let err = c
            .pread_into("/dma-completed-with-detached", 0, &mut out)
            .expect_err("DmaReadCompleted with detached primary must reject with EBUSY");
        assert!(matches!(err, ZulufsError::Busy(_)));
        c
    })
    .await
    .unwrap();

    for _ in 0..80 {
        if sim_rdma.total_fences() >= 3 && daemon.quarantine().is_empty() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert!(
        sim_rdma.total_fences() >= 3,
        "all three detached DMA events must trigger hardware QpDrainFenceToken, got {}",
        sim_rdma.total_fences()
    );
    assert!(daemon.quarantine().is_empty());

    drop(client);
    daemon.shutdown().await;
}

#[tokio::test]
async fn unfenced_write_slice_and_dma_barrier_quarantine_write_slab() {
    use std::sync::atomic::AtomicBool;
    use zulufs_transport::SimulatedRdmaBackend;

    struct UnfencedWriteBackend {
        peer: EndpointAddr,
        barrier_awaited: Arc<AtomicBool>,
    }

    impl UsrbioBackend for UnfencedWriteBackend {
        fn handle_op<'a>(
            &'a self,
            _ctx: &'a SessionIsolationCtx,
            req: UsrbioRequest,
            active_peers: ActivePeersTracker,
        ) -> Pin<Box<dyn Future<Output = Result<UsrbioResponse>> + Send + 'a>> {
            Box::pin(async move {
                match req {
                    UsrbioRequest::PwritePath { data, .. } => {
                        let slice = data.into_dma_slice();
                        let peer = self.peer.clone();
                        let flag = Arc::clone(&self.barrier_awaited);
                        let (tx, rx) = tokio::sync::watch::channel(false);
                        active_peers.register_dma_stopped_barrier(rx);
                        // Simulate a spawned bridge task that finishes cancelling DMA slightly
                        // after `handle_op` returns, recording `peer` on `slice.unfenced_peers`.
                        tokio::spawn(async move {
                            tokio::time::sleep(Duration::from_millis(25)).await;
                            let _ = slice.record_unfenced_peer(peer);
                            flag.store(true, Ordering::Release);
                            let _ = tx.send(true);
                        });
                        Err(ZulufsError::TransportClosed(
                            "simulated unfenced write".into(),
                        ))
                    }
                    _ => Ok(UsrbioResponse::Empty),
                }
            })
        }

        fn on_session_closed<'a>(
            &'a self,
            _session_id: u64,
        ) -> Pin<Box<dyn Future<Output = ()> + Send + 'a>> {
            Box::pin(async {})
        }
    }

    let tmp = TempDir::new().unwrap();
    let sock_path = tmp.path().join("usrbio-unfenced-write.sock");
    let tcp = TcpTransport::new();
    let cfg = DualModeConfig::default();
    let sim_rdma = SimulatedRdmaBackend::new(Arc::clone(&tcp), cfg.rdma_rpc_timeout);
    let transport = DualModeTransport::with_rma(tcp, sim_rdma.clone(), cfg);

    let barrier_awaited = Arc::new(AtomicBool::new(false));
    let mut dcfg = UsrbioDaemonConfig::new(sock_path.clone());
    dcfg.shm_dir = tmp.path().join("shm");
    let backend: Arc<dyn UsrbioBackend> = Arc::new(UnfencedWriteBackend {
        peer: EndpointAddr::from("127.0.0.1:49997"),
        barrier_awaited: Arc::clone(&barrier_awaited),
    });
    let daemon = UsrbioDaemon::start(dcfg, backend, transport)
        .await
        .expect("start daemon");

    let sp = sock_path.clone();
    let client = tokio::task::spawn_blocking(move || {
        let c = UsrbioClient::connect(UsrbioClientConfig::new(sp)).expect("connect");
        let err = c
            .pwrite("/unfenced-write.bin", 0, &[0x77u8; 4096])
            .expect_err("simulated unfenced write should return error");
        assert!(matches!(
            err,
            ZulufsError::TransportClosed(_) | ZulufsError::Io(_)
        ));
        c
    })
    .await
    .unwrap();

    assert!(
        barrier_awaited.load(Ordering::Acquire),
        "UsrbioDaemon MUST await dma_stopped_barrier before releasing/quarantining Write slab"
    );
    for _ in 0..80 {
        if sim_rdma.total_fences() >= 1 && daemon.quarantine().is_empty() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert!(
        sim_rdma.total_fences() >= 1,
        "unfenced Write slab MUST be quarantined and fenced via QpDrainFenceToken, got {}",
        sim_rdma.total_fences()
    );
    assert!(daemon.quarantine().is_empty());

    drop(client);
    daemon.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn usrbio_enforces_handshake_timeout_and_pending_active_shm_quotas() {
    let tmp = TempDir::new().unwrap();
    let sock_primary = tmp.path().join("usrbio-quota-primary.sock");
    let sock_a = tmp.path().join("listener-a.sock");
    let sock_b = tmp.path().join("listener-b.sock");

    let small_ring = SessionRingConfig {
        sq_capacity: 16,
        cq_capacity: 16,
        read_slab_count: 2,
        write_slab_count: 2,
        slab_size: 4096,
    };
    let small_bytes = ShmLayout::compute(
        small_ring.sq_capacity,
        small_ring.cq_capacity,
        small_ring.read_slab_count,
        small_ring.write_slab_count,
        small_ring.slab_size,
    )
    .expect("small layout")
    .total_bytes;

    let mut dcfg = UsrbioDaemonConfig::new(sock_primary);
    dcfg.shm_dir = tmp.path().join("shm");
    dcfg.handshake_timeout = Duration::from_millis(500);
    dcfg.max_pending_handshakes_global = 8;
    dcfg.max_pending_handshakes_per_uid = 4;
    dcfg.max_pending_handshakes_per_listener = 2;
    dcfg.max_active_sessions_global = 8;
    dcfg.max_active_sessions_per_uid = 4;
    dcfg.max_active_sessions_per_listener = 2;
    dcfg.max_total_shm_bytes_global = small_bytes * 8;
    dcfg.max_total_shm_bytes_per_uid = small_bytes * 4;
    dcfg.max_total_shm_bytes_per_listener = small_bytes * 2;

    let backend: Arc<dyn UsrbioBackend> = InMemoryBackend::new();
    let transport = DualModeTransport::tcp_only(TcpTransport::new(), DualModeConfig::default());
    let daemon = UsrbioDaemon::start(dcfg, backend, transport)
        .await
        .expect("start quota daemon");
    daemon
        .add_bound_listener(sock_a.clone(), "/tenant-a".into(), KvNamespaceId(101))
        .expect("bind listener A");
    daemon
        .add_bound_listener(sock_b.clone(), "/tenant-b".into(), KvNamespaceId(102))
        .expect("bind listener B");

    let connect_with_ring = |sock: std::path::PathBuf, ring: SessionRingConfig| {
        let mut cfg = UsrbioClientConfig::new(sock);
        cfg.ring_config = ring;
        UsrbioClient::connect(cfg)
    };

    let wait_active = |daemon: &Arc<UsrbioDaemon>, expected: usize| {
        let daemon = Arc::clone(daemon);
        async move {
            for _ in 0..100 {
                if daemon.active_session_count() == expected {
                    return;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
            assert_eq!(daemon.active_session_count(), expected);
        }
    };

    let is_closed_eof = |res: std::io::Result<usize>| match res {
        Ok(0) => true,
        Err(e) => matches!(
            e.kind(),
            std::io::ErrorKind::ConnectionReset | std::io::ErrorKind::BrokenPipe
        ),
        Ok(_) => false,
    };

    // 1. Pending handshake quota + cross-listener isolation + handshake timeout.
    let mut idle1 = StdUnixStream::connect(&sock_a).expect("idle1 connect");
    let mut idle2 = StdUnixStream::connect(&sock_a).expect("idle2 connect");
    tokio::time::sleep(Duration::from_millis(50)).await;

    let mut rejected3 = StdUnixStream::connect(&sock_a).expect("3rd connect");
    rejected3
        .set_read_timeout(Some(Duration::from_millis(250)))
        .expect("set read timeout");
    let mut buf = [0u8; 1];
    let rej_res = tokio::task::spawn_blocking(move || rejected3.read(&mut buf))
        .await
        .unwrap();
    assert!(
        is_closed_eof(rej_res),
        "3rd pending connection on listener A must be rejected pre-spawn"
    );

    // Listener B MUST stay usable under the same UID while listener A is saturated.
    let sb = sock_b.clone();
    let cb = tokio::task::spawn_blocking(move || {
        connect_with_ring(sb, small_ring).expect("listener B unaffected by listener A pending cap")
    })
    .await
    .unwrap();
    drop(cb);
    wait_active(&daemon, 0).await;

    // Idle sockets must be closed once `handshake_timeout` elapses.
    let (r1, r2) = tokio::task::spawn_blocking(move || {
        idle1
            .set_read_timeout(Some(Duration::from_secs(2)))
            .expect("idle1 timeout");
        idle2
            .set_read_timeout(Some(Duration::from_secs(2)))
            .expect("idle2 timeout");
        let mut b1 = [0u8; 1];
        let mut b2 = [0u8; 1];
        (idle1.read(&mut b1), idle2.read(&mut b2))
    })
    .await
    .unwrap();
    assert!(is_closed_eof(r1), "idle1 must time out and close");
    assert!(is_closed_eof(r2), "idle2 must time out and close");

    let sa = sock_a.clone();
    let c_after_timeout = tokio::task::spawn_blocking(move || {
        connect_with_ring(sa, small_ring).expect("listener A accepts again after pending timeouts")
    })
    .await
    .unwrap();
    drop(c_after_timeout);
    wait_active(&daemon, 0).await;

    // 2. Active session quota + listener isolation + slot release on disconnect.
    let sa1 = sock_a.clone();
    let sa2 = sock_a.clone();
    let c1 = tokio::task::spawn_blocking(move || connect_with_ring(sa1, small_ring).unwrap())
        .await
        .unwrap();
    let c2 = tokio::task::spawn_blocking(move || connect_with_ring(sa2, small_ring).unwrap())
        .await
        .unwrap();
    assert_eq!(daemon.active_session_count(), 2);

    let sa3 = sock_a.clone();
    let active_err = tokio::task::spawn_blocking(move || {
        connect_with_ring(sa3, small_ring)
            .err()
            .expect("3rd active session on listener A must fail")
    })
    .await
    .unwrap();
    assert!(
        active_err.to_string().contains("active session limit"),
        "unexpected active quota error: {active_err}"
    );

    // Listener B remains available while listener A is at its active session cap.
    let sb2 = sock_b.clone();
    let cb2 = tokio::task::spawn_blocking(move || {
        connect_with_ring(sb2, small_ring).expect("listener B unaffected by listener A active cap")
    })
    .await
    .unwrap();
    drop(cb2);
    wait_active(&daemon, 2).await;

    drop(c1);
    wait_active(&daemon, 1).await;

    let sa4 = sock_a.clone();
    let c3 = tokio::task::spawn_blocking(move || {
        connect_with_ring(sa4, small_ring).expect("slot released after c1 disconnect")
    })
    .await
    .unwrap();
    assert_eq!(daemon.active_session_count(), 2);
    drop(c2);
    drop(c3);
    wait_active(&daemon, 0).await;

    // 3. SHM byte quota enforced strictly before allocating `/dev/shm`.
    let oversized_ring = SessionRingConfig {
        sq_capacity: 16,
        cq_capacity: 16,
        read_slab_count: 4,
        write_slab_count: 4,
        slab_size: 64 * 1024,
    };
    let sa5 = sock_a.clone();
    let shm_err = tokio::task::spawn_blocking(move || {
        connect_with_ring(sa5, oversized_ring)
            .err()
            .expect("oversized SHM request must be rejected")
    })
    .await
    .unwrap();
    assert!(
        shm_err.to_string().contains("SHM byte quota"),
        "unexpected SHM quota error: {shm_err}"
    );
    assert_eq!(daemon.active_session_count(), 0);

    let sa6 = sock_a.clone();
    let c_final = tokio::task::spawn_blocking(move || {
        connect_with_ring(sa6, small_ring).expect("rejected SHM request must not leak quota")
    })
    .await
    .unwrap();
    drop(c_final);
    wait_active(&daemon, 0).await;

    daemon.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn usrbio_retains_shm_quota_across_quarantined_disconnect_until_fence_completes() {
    use std::any::Any;
    use zulufs_common::WireFrameHeader;
    use zulufs_transport::{
        ExternalDmaRegion, QpDrainFenceToken, RmaBackend, RmaBufferOwner, SimulatedRdmaBackend,
    };

    struct GatedFenceRmaBackend {
        inner: Arc<SimulatedRdmaBackend>,
        gate: tokio::sync::watch::Receiver<bool>,
    }

    impl RmaBackend for GatedFenceRmaBackend {
        fn call_rpc(
            &self,
            peer: &EndpointAddr,
            header: WireFrameHeader,
            payload: bytes::Bytes,
        ) -> Pin<Box<dyn Future<Output = Result<bytes::Bytes>> + Send + '_>> {
            self.inner.call_rpc(peer, header, payload)
        }

        fn drain_and_fence_qp(
            &self,
            peer: &EndpointAddr,
        ) -> Pin<Box<dyn Future<Output = Result<QpDrainFenceToken>> + Send + '_>> {
            let peer = peer.clone();
            let inner = Arc::clone(&self.inner);
            let mut gate = self.gate.clone();
            Box::pin(async move {
                let _ = gate.wait_for(|&released| released).await;
                inner.drain_and_fence_qp(&peer).await
            })
        }

        fn rebuild_qp(
            &self,
            peer: &EndpointAddr,
        ) -> Pin<Box<dyn Future<Output = Result<()>> + Send + '_>> {
            self.inner.rebuild_qp(peer)
        }

        fn is_peer_healthy(&self, peer: &EndpointAddr) -> bool {
            self.inner.is_peer_healthy(peer)
        }

        fn uses_hardware_rdma(&self) -> bool {
            self.inner.uses_hardware_rdma()
        }

        fn resolve_hw_rkey(&self, owner: &RmaBufferOwner) -> Result<Option<u32>> {
            self.inner.resolve_hw_rkey(owner)
        }

        unsafe fn register_external_region(
            &self,
            base_ptr: *mut u8,
            len: usize,
            backing_owner: Arc<dyn Any + Send + Sync>,
        ) -> Result<Option<Arc<dyn ExternalDmaRegion>>> {
            // SAFETY: Forwards caller's pinned buffer contract directly to `SimulatedRdmaBackend`.
            unsafe {
                self.inner
                    .register_external_region(base_ptr, len, backing_owner)
            }
        }
    }

    let tmp = TempDir::new().unwrap();
    let sock_primary = tmp.path().join("usrbio-qhold-primary.sock");
    let sock_a = tmp.path().join("qhold-listener-a.sock");
    let peer = EndpointAddr::from("127.0.0.1:49991");

    let small_ring = SessionRingConfig {
        sq_capacity: 16,
        cq_capacity: 16,
        read_slab_count: 2,
        write_slab_count: 2,
        slab_size: 4096,
    };
    let small_bytes = ShmLayout::compute(
        small_ring.sq_capacity,
        small_ring.cq_capacity,
        small_ring.read_slab_count,
        small_ring.write_slab_count,
        small_ring.slab_size,
    )
    .expect("small layout")
    .total_bytes;

    let tcp = TcpTransport::new();
    let cfg = DualModeConfig::default();
    let sim_rdma = SimulatedRdmaBackend::new(Arc::clone(&tcp), cfg.rdma_rpc_timeout);
    let (release_fence_tx, release_fence_rx) = tokio::sync::watch::channel(false);
    let gated_rma: Arc<dyn RmaBackend> = Arc::new(GatedFenceRmaBackend {
        inner: Arc::clone(&sim_rdma),
        gate: release_fence_rx,
    });
    let transport = DualModeTransport::with_rma(tcp, gated_rma, cfg);

    let mem_backend = InMemoryBackend::new();
    mem_backend.set_delay("/slow.bin", Duration::from_secs(10), vec![peer]);

    let mut dcfg = UsrbioDaemonConfig::new(sock_primary);
    dcfg.shm_dir = tmp.path().join("shm");
    dcfg.op_timeout = Duration::from_millis(80);
    dcfg.max_active_sessions_per_listener = 4;
    dcfg.max_total_shm_bytes_per_listener = small_bytes;
    dcfg.max_total_shm_bytes_per_uid = small_bytes * 2;
    dcfg.max_total_shm_bytes_global = small_bytes * 4;

    let daemon = UsrbioDaemon::start(dcfg, mem_backend as Arc<dyn UsrbioBackend>, transport)
        .await
        .expect("start gated-fence daemon");
    daemon
        .add_bound_listener(sock_a.clone(), "/tenant-a".into(), KvNamespaceId(201))
        .expect("bind listener A");

    let connect_small = move |sock: std::path::PathBuf| {
        let mut ccfg = UsrbioClientConfig::new(sock);
        ccfg.ring_config = small_ring;
        UsrbioClient::connect(ccfg)
    };

    // Trigger an op timeout that quarantines a write slab against the gated storage peer.
    let sa1 = sock_a.clone();
    let c1 = tokio::task::spawn_blocking(move || {
        let c = connect_small(sa1).expect("connect c1");
        let err = c
            .pwrite("/slow.bin", 0, &[0xAB; 128])
            .expect_err("delayed write must time out and quarantine write slab");
        assert!(
            matches!(err, ZulufsError::Io(_)),
            "expected timeout IO error, got {err:?}"
        );
        c
    })
    .await
    .unwrap();
    drop(c1);

    // Wait for session disconnect cleanup while the fence remains gated.
    for _ in 0..100 {
        if daemon.active_session_count() == 0 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(daemon.active_session_count(), 0);
    assert!(
        !daemon.quarantine().is_empty(),
        "quarantined slab must remain pending while drain fence is gated"
    );

    // Reconnecting MUST fail with SHM byte quota exceeded even though active_session_count == 0.
    let sa2 = sock_a.clone();
    let shm_err = tokio::task::spawn_blocking(move || {
        connect_small(sa2)
            .err()
            .expect("quarantined SHM must continue charging listener SHM byte quota")
    })
    .await
    .unwrap();
    assert!(
        shm_err.to_string().contains("SHM byte quota"),
        "expected SHM byte quota error, got: {shm_err}"
    );

    // Release the drain fence and confirm SHM quota is freed once quarantine empties.
    let _ = release_fence_tx.send(true);
    for _ in 0..100 {
        if daemon.quarantine().is_empty() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert!(daemon.quarantine().is_empty());

    let sa3 = sock_a.clone();
    let c2 = tokio::task::spawn_blocking(move || {
        connect_small(sa3).expect("SHM quota must be released once quarantine drains")
    })
    .await
    .unwrap();
    drop(c2);
    for _ in 0..100 {
        if daemon.active_session_count() == 0 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(daemon.active_session_count(), 0);

    daemon.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn usrbio_bounds_read_ranges_items_and_enforces_weighted_work_semaphores() {
    use zulufs_usrbio::scm_rights::{
        HandshakeReq, HandshakeResp, recv_with_fd, ring_doorbell_nonblocking, send_with_fd,
    };
    use zulufs_usrbio::{MAX_USRBIO_READ_RANGES_ITEMS, SqEntry, UsrbioOp};

    let tmp = TempDir::new().unwrap();
    let sock_primary = tmp.path().join("usrbio-work-primary.sock");
    let sock_a = tmp.path().join("work-listener-a.sock");
    let sock_b = tmp.path().join("work-listener-b.sock");

    let ring = SessionRingConfig {
        sq_capacity: 16,
        cq_capacity: 16,
        read_slab_count: 4,
        write_slab_count: 4,
        slab_size: 16 * 1024,
    };
    let mut dcfg = UsrbioDaemonConfig::new(sock_primary);
    dcfg.shm_dir = tmp.path().join("shm");
    dcfg.op_timeout = Duration::from_millis(1200);
    dcfg.max_inflight_work_per_session = 2;
    dcfg.max_inflight_work_per_listener = 2;
    dcfg.max_inflight_work_global = 6;

    let mem = InMemoryBackend::new();
    mem.seed_file("/fast.bin", b"fast-ok".to_vec());
    mem.seed_file("/slow.bin", b"slow-ok".to_vec());
    let chunked_data: Vec<u8> = (0u8..200).collect();
    mem.seed_file("/chunked.bin", chunked_data.clone());
    mem.set_delay("/slow.bin", Duration::from_millis(350), vec![]);

    let transport = DualModeTransport::tcp_only(TcpTransport::new(), DualModeConfig::default());
    let daemon = UsrbioDaemon::start(dcfg, Arc::clone(&mem) as Arc<dyn UsrbioBackend>, transport)
        .await
        .expect("start work-limit daemon");
    daemon
        .add_bound_listener(sock_a.clone(), "/tenant-a".into(), KvNamespaceId(401))
        .expect("bind listener A");
    daemon
        .add_bound_listener(sock_b.clone(), "/tenant-b".into(), KvNamespaceId(402))
        .expect("bind listener B");

    // 1. Raw wire-level ReadRanges cap & aggregate byte sum checks (bypassing client chunking).
    let sa_raw = sock_a.clone();
    tokio::task::spawn_blocking(move || {
        let stream = StdUnixStream::connect(&sa_raw).expect("raw connect");
        let req = HandshakeReq {
            client_pid: std::process::id(),
            mount_subpath: "/tenant-a".into(),
            kv_namespace_id: 401,
            ring_config: ring,
        };
        let req_bytes = zulufs_common::encode_compact(&req).expect("encode handshake");
        send_with_fd(stream.as_raw_fd(), &req_bytes, None).expect("send handshake");
        let (resp_bytes, shm_fd_opt) = recv_with_fd(stream.as_raw_fd(), 8192).expect("recv ack");
        let resp: HandshakeResp = zulufs_common::decode_compact(&resp_bytes).expect("decode ack");
        assert!(resp.accepted, "raw handshake rejected: {resp:?}");
        let shm_fd = shm_fd_opt.expect("shm fd");
        let layout = ShmLayout::compute(
            resp.ring_config.sq_capacity,
            resp.ring_config.cq_capacity,
            resp.ring_config.read_slab_count,
            resp.ring_config.write_slab_count,
            resp.ring_config.slab_size,
        )
        .expect("layout");
        let shm = ShmRegion::from_fd(shm_fd, layout).expect("map shm");
        let slab_size = layout.slab_size as usize;

        let submit_raw = |seq: u64, flags: u16, length: u64, payload: &[u8]| -> i32 {
            let fw_head = shm.free_write_head().load(Ordering::Acquire);
            let deadline = std::time::Instant::now() + Duration::from_secs(2);
            while shm.free_write_tail().load(Ordering::Acquire) == fw_head {
                assert!(
                    std::time::Instant::now() < deadline,
                    "free write slab timeout"
                );
                std::thread::yield_now();
            }
            let tok = shm.read_free_write_token_volatile(fw_head);
            shm.free_write_head()
                .store(fw_head.wrapping_add(1), Ordering::Release);
            shm.write_slab_bytes_volatile(tok.slab_index, 0, payload)
                .expect("write payload");
            let sq_tail = shm.sq_tail().load(Ordering::Acquire);
            shm.write_sq_entry_volatile(
                sq_tail,
                SqEntry {
                    req_id: seq + 1,
                    op: UsrbioOp::ReadRanges as u16,
                    flags,
                    slab_index: tok.slab_index,
                    slab_generation: tok.generation,
                    payload_len: payload.len() as u32,
                    inode_id: 0,
                    offset: 0,
                    length,
                    aux_u64: 0,
                    aux2_u64: 0,
                },
            );
            shm.sq_tail()
                .store(sq_tail.wrapping_add(1), Ordering::Release);
            ring_doorbell_nonblocking(stream.as_raw_fd());

            let cq_head = shm.cq_head().load(Ordering::Acquire);
            while shm.cq_tail().load(Ordering::Acquire) == cq_head {
                assert!(std::time::Instant::now() < deadline, "CQ reply timeout");
                std::thread::yield_now();
            }
            let cqe = shm.read_cq_entry_volatile(cq_head);
            shm.cq_head()
                .store(cq_head.wrapping_add(1), Ordering::Release);
            cqe.status_errno
        };

        // 1a. ReadRangesInode with MAX_USRBIO_READ_RANGES_ITEMS + 1 zero-length specs -> EINVAL.
        let over_count = MAX_USRBIO_READ_RANGES_ITEMS + 1;
        let mut inode_payload = Vec::with_capacity(4 + over_count * 24);
        inode_payload.extend_from_slice(&(over_count as u32).to_le_bytes());
        for _ in 0..over_count {
            inode_payload.extend_from_slice(&1u64.to_le_bytes()); // inode_id
            inode_payload.extend_from_slice(&0u64.to_le_bytes()); // offset
            inode_payload.extend_from_slice(&0u32.to_le_bytes()); // len
            inode_payload.extend_from_slice(&0u32.to_le_bytes()); // dst_offset
        }
        assert_eq!(submit_raw(0, 1, 0, &inode_payload), libc::EINVAL);

        // 1b. ReadRangesPath with MAX_USRBIO_READ_RANGES_ITEMS + 1 zero-length items -> EINVAL.
        let items: Vec<ReadRangeItem> = (0..over_count)
            .map(|_| ReadRangeItem {
                path: "/a".into(),
                offset: 0,
                len: 0,
                dst_offset: 0,
            })
            .collect();
        let path_payload = zulufs_common::encode_compact(&items).expect("encode path items");
        assert!(
            path_payload.len() <= slab_size,
            "test payload must fit inside slab"
        );
        assert_eq!(submit_raw(1, 0, 0, &path_payload), libc::EINVAL);

        // 1c. ReadRangesInode with overlapping ranges whose byte sum exceeds slab_size -> EINVAL.
        let half_plus_one = (slab_size / 2 + 1) as u32;
        let mut overlap_payload = Vec::with_capacity(4 + 2 * 24);
        overlap_payload.extend_from_slice(&2u32.to_le_bytes());
        for _ in 0..2 {
            overlap_payload.extend_from_slice(&1u64.to_le_bytes());
            overlap_payload.extend_from_slice(&0u64.to_le_bytes());
            overlap_payload.extend_from_slice(&half_plus_one.to_le_bytes());
            overlap_payload.extend_from_slice(&0u32.to_le_bytes());
        }
        assert_eq!(
            submit_raw(2, 1, half_plus_one as u64, &overlap_payload),
            libc::EINVAL
        );
    })
    .await
    .unwrap();

    // 2. Weighted work semaphore isolation across separate sessions: saturating listener A via
    //    `ca_sess1` stalls a distinct session `ca_sess2` on listener A without starving listener B,
    //    and listener A recovers immediately once slow ops finish.
    let mut ccfg_a1 = UsrbioClientConfig::new(sock_a.clone());
    ccfg_a1.ring_config = ring;
    let mut ccfg_a2 = UsrbioClientConfig::new(sock_a.clone());
    ccfg_a2.ring_config = ring;
    let mut ccfg_b = UsrbioClientConfig::new(sock_b.clone());
    ccfg_b.ring_config = ring;
    let ca_sess1 = Arc::new(
        tokio::task::spawn_blocking(move || UsrbioClient::connect(ccfg_a1).unwrap())
            .await
            .unwrap(),
    );
    let ca_sess1_b = Arc::clone(&ca_sess1);
    let ca_sess2 = tokio::task::spawn_blocking(move || UsrbioClient::connect(ccfg_a2).unwrap())
        .await
        .unwrap();
    let cb = Arc::new(
        tokio::task::spawn_blocking(move || UsrbioClient::connect(ccfg_b).unwrap())
            .await
            .unwrap(),
    );

    let slow1 = tokio::task::spawn_blocking(move || {
        let mut dst = [0u8; 7];
        let n = ca_sess1
            .pread_into("/slow.bin", 0, &mut dst)
            .expect("slow1 ok");
        assert_eq!(&dst[..n], b"slow-ok");
    });
    let slow2 = tokio::task::spawn_blocking(move || {
        let mut dst = [0u8; 7];
        let n = ca_sess1_b
            .pread_into("/slow.bin", 0, &mut dst)
            .expect("slow2 ok");
        assert_eq!(&dst[..n], b"slow-ok");
    });
    tokio::time::sleep(Duration::from_millis(60)).await;

    let a_fast_task = tokio::task::spawn_blocking(move || {
        let start = std::time::Instant::now();
        let mut dst = [0u8; 7];
        let n = ca_sess2
            .pread_into("/fast.bin", 0, &mut dst)
            .expect("listener A second session op completes once permits free");
        assert_eq!(&dst[..n], b"fast-ok");
        (start.elapsed(), ca_sess2)
    });
    let cb_part2 = Arc::clone(&cb);
    let b_fast_elapsed = tokio::task::spawn_blocking(move || {
        let start = std::time::Instant::now();
        let mut dst = [0u8; 7];
        let n = cb_part2
            .pread_into("/fast.bin", 0, &mut dst)
            .expect("listener B fast op unstarved");
        assert_eq!(&dst[..n], b"fast-ok");
        start.elapsed()
    })
    .await
    .unwrap();
    assert!(
        b_fast_elapsed < Duration::from_millis(220),
        "listener B must not starve while listener A work permits are saturated (got {b_fast_elapsed:?})"
    );

    let (a_fast_elapsed, ca_after) = a_fast_task.await.unwrap();
    assert!(
        a_fast_elapsed >= Duration::from_millis(180),
        "listener A second session op must wait behind listener A's 2 in-flight slow ops (got {a_fast_elapsed:?})"
    );
    slow1.await.unwrap();
    slow2.await.unwrap();

    let ca_after = Arc::new(ca_after);
    let ca_rec = Arc::clone(&ca_after);
    let after_elapsed = tokio::task::spawn_blocking(move || {
        let start = std::time::Instant::now();
        let mut dst = [0u8; 7];
        let n = ca_rec
            .pread_into("/fast.bin", 0, &mut dst)
            .expect("listener A fast again after drain");
        assert_eq!(&dst[..n], b"fast-ok");
        start.elapsed()
    })
    .await
    .unwrap();
    assert!(
        after_elapsed < Duration::from_millis(220),
        "listener A must recover immediately after work permits release (got {after_elapsed:?})"
    );

    // 3. Read-slab hoarding non-starvation: a raw session exhausting its own Read slabs without
    //    returning them on `return_read_ring` parks its 3rd Pread in timed `acquire_read_slab()`
    //    holding ZERO shared work permits, so Listener A and B fast reads stay unstarved and the
    //    parked 3rd read times out with ETIMEDOUT.
    let (parked_tx, parked_rx) = tokio::sync::oneshot::channel();
    let sa_hoard = sock_a.clone();
    let hoard_task = tokio::task::spawn_blocking(move || {
        let hoard_ring = SessionRingConfig {
            sq_capacity: 8,
            cq_capacity: 8,
            read_slab_count: 2,
            write_slab_count: 4,
            slab_size: 4096,
        };
        let stream = StdUnixStream::connect(&sa_hoard).expect("hoard raw connect");
        let req = HandshakeReq {
            client_pid: std::process::id(),
            mount_subpath: "/tenant-a".into(),
            kv_namespace_id: 401,
            ring_config: hoard_ring,
        };
        let req_bytes = zulufs_common::encode_compact(&req).expect("encode hoard handshake");
        send_with_fd(stream.as_raw_fd(), &req_bytes, None).expect("send hoard handshake");
        let (resp_bytes, shm_fd_opt) =
            recv_with_fd(stream.as_raw_fd(), 8192).expect("recv hoard ack");
        let resp: HandshakeResp = zulufs_common::decode_compact(&resp_bytes).expect("decode ack");
        assert!(resp.accepted, "hoard handshake rejected: {resp:?}");
        let layout = ShmLayout::compute(
            resp.ring_config.sq_capacity,
            resp.ring_config.cq_capacity,
            resp.ring_config.read_slab_count,
            resp.ring_config.write_slab_count,
            resp.ring_config.slab_size,
        )
        .expect("hoard layout");
        let shm = ShmRegion::from_fd(shm_fd_opt.expect("shm fd"), layout).expect("map hoard shm");

        let submit_pread = |req_id: u64| {
            let payload = b"/fast.bin";
            let fw_head = shm.free_write_head().load(Ordering::Acquire);
            let deadline = std::time::Instant::now() + Duration::from_secs(2);
            while shm.free_write_tail().load(Ordering::Acquire) == fw_head {
                assert!(
                    std::time::Instant::now() < deadline,
                    "hoard free write slab timeout"
                );
                std::thread::yield_now();
            }
            let tok = shm.read_free_write_token_volatile(fw_head);
            shm.free_write_head()
                .store(fw_head.wrapping_add(1), Ordering::Release);
            shm.write_slab_bytes_volatile(tok.slab_index, 0, payload)
                .expect("write pread path");
            let sq_tail = shm.sq_tail().load(Ordering::Acquire);
            shm.write_sq_entry_volatile(
                sq_tail,
                SqEntry {
                    req_id,
                    op: UsrbioOp::Pread as u16,
                    flags: 0,
                    slab_index: tok.slab_index,
                    slab_generation: tok.generation,
                    payload_len: payload.len() as u32,
                    inode_id: 0,
                    offset: 0,
                    length: 7,
                    aux_u64: 0,
                    aux2_u64: 0,
                },
            );
            shm.sq_tail()
                .store(sq_tail.wrapping_add(1), Ordering::Release);
            ring_doorbell_nonblocking(stream.as_raw_fd());
        };
        let wait_cqe = |timeout: Duration| {
            let deadline = std::time::Instant::now() + timeout;
            let cq_head = shm.cq_head().load(Ordering::Acquire);
            while shm.cq_tail().load(Ordering::Acquire) == cq_head {
                assert!(
                    std::time::Instant::now() < deadline,
                    "hoard CQ reply timeout"
                );
                std::thread::yield_now();
            }
            let cqe = shm.read_cq_entry_volatile(cq_head);
            shm.cq_head()
                .store(cq_head.wrapping_add(1), Ordering::Release);
            cqe
        };

        // Exhaust both Read slabs and intentionally withhold them from `return_read_ring`.
        assert_eq!(wait_pread_ok(&submit_pread, &wait_cqe, 1), 0);
        assert_eq!(wait_pread_ok(&submit_pread, &wait_cqe, 2), 0);

        // Submit 2 reads (matching `max_inflight_work_per_listener = 2`) that must park in timed
        // `acquire_read_slab()` with zero work permits.
        submit_pread(3);
        submit_pread(4);
        let _ = parked_tx.send(());

        let mut timed_out = std::collections::HashMap::new();
        for _ in 0..2 {
            let cqe = wait_cqe(Duration::from_secs(3));
            timed_out.insert(cqe.req_id, cqe.status_errno);
        }
        assert_eq!(timed_out.get(&3), Some(&libc::ETIMEDOUT));
        assert_eq!(timed_out.get(&4), Some(&libc::ETIMEDOUT));
    });

    fn wait_pread_ok(
        submit: &impl Fn(u64),
        wait: &impl Fn(Duration) -> zulufs_usrbio::CqEntry,
        req_id: u64,
    ) -> i32 {
        submit(req_id);
        let cqe = wait(Duration::from_secs(2));
        assert_eq!(cqe.req_id, req_id);
        cqe.status_errno
    }

    parked_rx.await.unwrap();
    tokio::time::sleep(Duration::from_millis(60)).await;

    let ca_hoard_check = Arc::clone(&ca_after);
    let cb_hoard_check = Arc::clone(&cb);
    let (a_hoard_elapsed, b_hoard_elapsed) = tokio::task::spawn_blocking(move || {
        let mut dst_a = [0u8; 7];
        let ta = std::time::Instant::now();
        let na = ca_hoard_check
            .pread_into("/fast.bin", 0, &mut dst_a)
            .expect("listener A unstarved while raw client hoards Read slabs");
        let a_elapsed = ta.elapsed();
        assert_eq!(&dst_a[..na], b"fast-ok");

        let mut dst_b = [0u8; 7];
        let tb = std::time::Instant::now();
        let nb = cb_hoard_check
            .pread_into("/fast.bin", 0, &mut dst_b)
            .expect("listener B unstarved while raw client hoards Read slabs");
        let b_elapsed = tb.elapsed();
        assert_eq!(&dst_b[..nb], b"fast-ok");
        (a_elapsed, b_elapsed)
    })
    .await
    .unwrap();
    assert!(
        a_hoard_elapsed < Duration::from_millis(200),
        "listener A must not starve while another session hoards Read slabs (got {a_hoard_elapsed:?})"
    );
    assert!(
        b_hoard_elapsed < Duration::from_millis(200),
        "listener B must not starve while listener A session hoards Read slabs (got {b_hoard_elapsed:?})"
    );
    hoard_task.await.unwrap();

    // 4. `slab_size = 4096` chunking in `read_inode_ranges_into`: 200 1-byte specs exceed the
    //    4 KiB wire payload capacity (`(4096 - 4) / 24 = 170 < 200 <= 256`), and overlapping specs
    //    whose aggregate bytes exceed 4096 also route through chunking cleanly.
    let mut ccfg_small = UsrbioClientConfig::new(sock_b);
    ccfg_small.ring_config = SessionRingConfig {
        sq_capacity: 8,
        cq_capacity: 8,
        read_slab_count: 2,
        write_slab_count: 2,
        slab_size: 4096,
    };
    tokio::task::spawn_blocking(move || {
        let c_small = UsrbioClient::connect(ccfg_small).expect("connect 4 KiB slab client");
        let ino = c_small
            .stat("/chunked.bin")
            .expect("stat /chunked.bin")
            .inode_id
            .as_raw();
        let specs: Vec<ReadRangeSpec> = (0..200)
            .map(|i| ReadRangeSpec {
                inode_id: ino,
                offset: i as u64,
                len: 1,
                dst_offset: i as u32,
            })
            .collect();
        let mut dst = vec![0u8; 200];
        let n = c_small
            .read_inode_ranges_into(&specs, &mut dst)
            .expect("200-spec read_inode_ranges_into on 4 KiB slab");
        assert_eq!(n, 200);
        assert_eq!(dst, chunked_data);

        // 25 overlapping 200-byte specs -> max_end = 200 <= 4096, count = 25 <= 170,
        // aggregate = 5000 > 4096 -> must chunk instead of hitting daemon EINVAL.
        let overlap_specs: Vec<ReadRangeSpec> = (0..25)
            .map(|_| ReadRangeSpec {
                inode_id: ino,
                offset: 0,
                len: 200,
                dst_offset: 0,
            })
            .collect();
        let mut overlap_dst = vec![0u8; 200];
        let overlap_n = c_small
            .read_inode_ranges_into(&overlap_specs, &mut overlap_dst)
            .expect("overlapping aggregate > slab_size read_inode_ranges_into");
        assert_eq!(overlap_n, 5000);
        assert_eq!(overlap_dst, chunked_data);
    })
    .await
    .unwrap();

    daemon.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn usrbio_disconnects_on_oversized_return_read_tail_without_starving_peers() {
    use std::io::Read;
    use zulufs_usrbio::scm_rights::{
        HandshakeReq, HandshakeResp, recv_with_fd, ring_doorbell_nonblocking, send_with_fd,
    };

    let tmp = TempDir::new().unwrap();
    let sock_primary = tmp.path().join("usrbio-rr-primary.sock");
    let sock_a = tmp.path().join("rr-listener-a.sock");
    let sock_b = tmp.path().join("rr-listener-b.sock");

    let ring = SessionRingConfig {
        sq_capacity: 8,
        cq_capacity: 8,
        read_slab_count: 2,
        write_slab_count: 2,
        slab_size: 4096,
    };
    let mut dcfg = UsrbioDaemonConfig::new(sock_primary);
    dcfg.shm_dir = tmp.path().join("shm");

    let mem = InMemoryBackend::new();
    mem.seed_file("/fast.bin", b"fast-ok".to_vec());
    let transport = DualModeTransport::tcp_only(TcpTransport::new(), DualModeConfig::default());
    let daemon = UsrbioDaemon::start(dcfg, Arc::clone(&mem) as Arc<dyn UsrbioBackend>, transport)
        .await
        .expect("start daemon");
    daemon
        .add_bound_listener(sock_a.clone(), "/tenant-a".into(), KvNamespaceId(501))
        .expect("bind listener A");
    daemon
        .add_bound_listener(sock_b.clone(), "/tenant-b".into(), KvNamespaceId(502))
        .expect("bind listener B");

    let mut ccfg_b = UsrbioClientConfig::new(sock_b);
    ccfg_b.ring_config = ring;
    let cb = Arc::new(
        tokio::task::spawn_blocking(move || UsrbioClient::connect(ccfg_b).unwrap())
            .await
            .unwrap(),
    );
    assert_eq!(daemon.active_session_count(), 1);

    for (label, use_max_u64) in [("u64::MAX", true), ("cap + 1", false)] {
        let sa = sock_a.clone();
        let mut attacker = tokio::task::spawn_blocking(move || {
            let mut stream = StdUnixStream::connect(&sa).expect("attacker connect");
            stream
                .set_read_timeout(Some(Duration::from_secs(1)))
                .expect("set read timeout");
            let req = HandshakeReq {
                client_pid: std::process::id(),
                mount_subpath: "/tenant-a".into(),
                kv_namespace_id: 501,
                ring_config: ring,
            };
            let req_bytes = zulufs_common::encode_compact(&req).expect("encode handshake");
            send_with_fd(stream.as_raw_fd(), &req_bytes, None).expect("send handshake");
            let (resp_bytes, shm_fd_opt) = recv_with_fd(stream.as_raw_fd(), 8192).expect("ack");
            let resp: HandshakeResp = zulufs_common::decode_compact(&resp_bytes).expect("decode");
            assert!(resp.accepted, "attacker handshake rejected: {resp:?}");
            let layout = ShmLayout::compute(
                resp.ring_config.sq_capacity,
                resp.ring_config.cq_capacity,
                resp.ring_config.read_slab_count,
                resp.ring_config.write_slab_count,
                resp.ring_config.slab_size,
            )
            .expect("layout");
            let shm = ShmRegion::from_fd(shm_fd_opt.expect("shm fd"), layout).expect("map shm");
            let bad_tail = if use_max_u64 {
                u64::MAX
            } else {
                u64::from(layout.return_read_ring_cap) + 1
            };
            shm.return_read_tail().store(bad_tail, Ordering::Release);
            ring_doorbell_nonblocking(stream.as_raw_fd());

            let mut buf = [0u8; 16];
            let read_res = stream.read(&mut buf);
            (read_res, shm)
        })
        .await
        .unwrap();

        match attacker.0 {
            Ok(0) => {}
            Err(e)
                if !matches!(
                    e.kind(),
                    std::io::ErrorKind::WouldBlock | std::io::ErrorKind::TimedOut
                ) => {}
            Err(e) => panic!("timed out waiting for attacker ({label}) disconnect: {e}"),
            Ok(n) => panic!("expected attacker ({label}) disconnect, read {n} bytes"),
        }
        // Keep `shm` alive briefly while verifying daemon session cleanup finishes promptly.
        let mut dropped = false;
        let deadline = tokio::time::Instant::now() + Duration::from_secs(1);
        while tokio::time::Instant::now() < deadline {
            if daemon.active_session_count() == 1 {
                dropped = true;
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert!(
            dropped,
            "corrupted return_read_tail ({label}) session must be disconnected promptly"
        );

        let cb_check = Arc::clone(&cb);
        let elapsed = tokio::task::spawn_blocking(move || {
            let mut dst = [0u8; 7];
            let t0 = std::time::Instant::now();
            let n = cb_check
                .pread_into("/fast.bin", 0, &mut dst)
                .expect("listener B remains responsive");
            assert_eq!(&dst[..n], b"fast-ok");
            t0.elapsed()
        })
        .await
        .unwrap();
        assert!(
            elapsed < Duration::from_millis(200),
            "listener B must not be starved by {label} attacker (got {elapsed:?})"
        );
        // Explicitly release attacker's SHM mapping before next iteration.
        let _ = &mut attacker.1;
        drop(attacker.1);
    }

    // Exact boundary: `avail == layout.return_read_ring_cap` is legal and must NOT disconnect.
    let sa = sock_a.clone();
    let cb_conc = Arc::clone(&cb);
    let peer_task = tokio::task::spawn_blocking(move || {
        for _ in 0..8 {
            let mut dst = [0u8; 7];
            let n = cb_conc
                .pread_into("/fast.bin", 0, &mut dst)
                .expect("listener B concurrent read during boundary test");
            assert_eq!(&dst[..n], b"fast-ok");
        }
    });
    let boundary = tokio::task::spawn_blocking(move || {
        let mut stream = StdUnixStream::connect(&sa).expect("boundary connect");
        stream
            .set_read_timeout(Some(Duration::from_millis(150)))
            .expect("set boundary read timeout");
        let req = HandshakeReq {
            client_pid: std::process::id(),
            mount_subpath: "/tenant-a".into(),
            kv_namespace_id: 501,
            ring_config: ring,
        };
        let req_bytes = zulufs_common::encode_compact(&req).expect("encode handshake");
        send_with_fd(stream.as_raw_fd(), &req_bytes, None).expect("send handshake");
        let (resp_bytes, shm_fd_opt) = recv_with_fd(stream.as_raw_fd(), 8192).expect("ack");
        let resp: HandshakeResp = zulufs_common::decode_compact(&resp_bytes).expect("decode");
        assert!(resp.accepted, "boundary handshake rejected: {resp:?}");
        let layout = ShmLayout::compute(
            resp.ring_config.sq_capacity,
            resp.ring_config.cq_capacity,
            resp.ring_config.read_slab_count,
            resp.ring_config.write_slab_count,
            resp.ring_config.slab_size,
        )
        .expect("layout");
        let shm = ShmRegion::from_fd(shm_fd_opt.expect("shm fd"), layout).expect("map shm");
        let cap = u64::from(layout.return_read_ring_cap);
        shm.return_read_tail().store(cap, Ordering::Release);
        ring_doorbell_nonblocking(stream.as_raw_fd());

        let mut buf = [0u8; 16];
        let read_res = stream.read(&mut buf);
        let head_after = shm.return_read_head().load(Ordering::Acquire);
        (read_res, head_after, cap, shm, stream)
    })
    .await
    .unwrap();
    peer_task.await.unwrap();
    match &boundary.0 {
        Err(e)
            if matches!(
                e.kind(),
                std::io::ErrorKind::WouldBlock | std::io::ErrorKind::TimedOut
            ) => {}
        other => {
            panic!("exact boundary return_read_tail == cap must stay connected, got {other:?}")
        }
    }
    assert_eq!(
        daemon.active_session_count(),
        2,
        "exact boundary session must remain active"
    );
    assert_eq!(
        boundary.1, boundary.2,
        "daemon must drain exact cap return-read entries without disconnecting"
    );
    drop(boundary.3);
    drop(boundary.4);

    daemon.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn usrbio_disconnects_malformed_sqe_flood_and_yields_without_starving_peers() {
    use std::io::Read;
    use zulufs_usrbio::ring_abi::{NO_SLAB_INDEX, SqEntry};
    use zulufs_usrbio::scm_rights::{
        HandshakeReq, HandshakeResp, recv_with_fd, ring_doorbell_nonblocking, send_with_fd,
    };

    let tmp = TempDir::new().unwrap();
    let sock_primary = tmp.path().join("usrbio-sq-primary.sock");
    let sock_a = tmp.path().join("sq-listener-a.sock");
    let sock_b = tmp.path().join("sq-listener-b.sock");

    let ring = SessionRingConfig {
        sq_capacity: 64,
        cq_capacity: 64,
        read_slab_count: 2,
        write_slab_count: 2,
        slab_size: 4096,
    };
    let mut dcfg = UsrbioDaemonConfig::new(sock_primary);
    dcfg.shm_dir = tmp.path().join("shm");

    let mem = InMemoryBackend::new();
    mem.seed_file("/fast.bin", b"fast-ok".to_vec());
    let transport = DualModeTransport::tcp_only(TcpTransport::new(), DualModeConfig::default());
    let daemon = UsrbioDaemon::start(dcfg, Arc::clone(&mem) as Arc<dyn UsrbioBackend>, transport)
        .await
        .expect("start daemon");
    daemon
        .add_bound_listener(sock_a.clone(), "/tenant-a".into(), KvNamespaceId(601))
        .expect("bind listener A");
    daemon
        .add_bound_listener(sock_b.clone(), "/tenant-b".into(), KvNamespaceId(602))
        .expect("bind listener B");

    let mut ccfg_b = UsrbioClientConfig::new(sock_b);
    ccfg_b.ring_config = ring;
    let cb = Arc::new(
        tokio::task::spawn_blocking(move || UsrbioClient::connect(ccfg_b).unwrap())
            .await
            .unwrap(),
    );
    assert_eq!(daemon.active_session_count(), 1);

    // Spawn 2 attackers matching the 2 Tokio runtime workers to verify unknown `sqe.op` floods
    // yield and hit the malformed-SQE disconnect budget without starving peer B.
    let mut attackers = Vec::new();
    for attacker_idx in 0..2u64 {
        let sa = sock_a.clone();
        attackers.push(tokio::task::spawn_blocking(move || {
            let mut stream = StdUnixStream::connect(&sa).expect("attacker connect");
            stream
                .set_read_timeout(Some(Duration::from_secs(2)))
                .expect("set read timeout");
            let req = HandshakeReq {
                client_pid: std::process::id(),
                mount_subpath: "/tenant-a".into(),
                kv_namespace_id: 601,
                ring_config: ring,
            };
            let req_bytes = zulufs_common::encode_compact(&req).expect("encode handshake");
            send_with_fd(stream.as_raw_fd(), &req_bytes, None).expect("send handshake");
            let (resp_bytes, shm_fd_opt) = recv_with_fd(stream.as_raw_fd(), 8192).expect("ack");
            let resp: HandshakeResp = zulufs_common::decode_compact(&resp_bytes).expect("decode");
            assert!(resp.accepted, "attacker handshake rejected: {resp:?}");
            let layout = ShmLayout::compute(
                resp.ring_config.sq_capacity,
                resp.ring_config.cq_capacity,
                resp.ring_config.read_slab_count,
                resp.ring_config.write_slab_count,
                resp.ring_config.slab_size,
            )
            .expect("layout");
            let shm = ShmRegion::from_fd(shm_fd_opt.expect("shm fd"), layout).expect("map shm");
            stream
                .set_nonblocking(true)
                .expect("set attacker stream nonblocking");

            let sq_cap = u64::from(layout.sq_capacity);
            let mut seq = 0u64;
            let deadline = std::time::Instant::now() + Duration::from_secs(2);
            let mut disconnected = false;
            let mut buf = [0u8; 16];
            while std::time::Instant::now() < deadline {
                let cq_tail = shm.cq_tail().load(Ordering::Acquire);
                let cq_head = shm.cq_head().load(Ordering::Acquire);
                if cq_tail != cq_head {
                    shm.cq_head().store(cq_tail, Ordering::Release);
                }
                let sq_head = shm.sq_head().load(Ordering::Acquire);
                let mut sq_tail = shm.sq_tail().load(Ordering::Acquire);
                let mut pushed = false;
                while sq_tail.wrapping_sub(sq_head) < sq_cap && seq < 10_000 {
                    shm.write_sq_entry_volatile(
                        sq_tail,
                        SqEntry {
                            req_id: (attacker_idx << 32) | (seq + 1),
                            op: 0xFFFF,
                            flags: 0,
                            slab_index: NO_SLAB_INDEX,
                            slab_generation: 0,
                            payload_len: 0,
                            inode_id: 0,
                            offset: 0,
                            length: 0,
                            aux_u64: 0,
                            aux2_u64: 0,
                        },
                    );
                    sq_tail = sq_tail.wrapping_add(1);
                    seq += 1;
                    pushed = true;
                }
                if pushed {
                    shm.sq_tail().store(sq_tail, Ordering::Release);
                    ring_doorbell_nonblocking(stream.as_raw_fd());
                }
                match stream.read(&mut buf) {
                    Ok(0) => {
                        disconnected = true;
                        break;
                    }
                    Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                        std::thread::yield_now();
                    }
                    Err(_) => {
                        disconnected = true;
                        break;
                    }
                    Ok(n) => panic!("unexpected data from daemon on attacker socket: {n} bytes"),
                }
            }
            assert!(
                disconnected,
                "malformed SQE flood attacker {attacker_idx} must be disconnected before timeout (sent {seq})"
            );
            drop(shm);
            drop(stream);
        }));
    }

    let cb_conc = Arc::clone(&cb);
    let peer_check = tokio::task::spawn_blocking(move || {
        for _ in 0..8 {
            let mut dst = [0u8; 7];
            let t0 = std::time::Instant::now();
            let n = cb_conc
                .pread_into("/fast.bin", 0, &mut dst)
                .expect("listener B remains responsive during malformed SQE flood");
            assert_eq!(&dst[..n], b"fast-ok");
            assert!(
                t0.elapsed() < Duration::from_millis(250),
                "listener B read took too long: {:?}",
                t0.elapsed()
            );
        }
    });
    peer_check.await.unwrap();
    for a in attackers {
        a.await.unwrap();
    }

    let mut dropped = false;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    while tokio::time::Instant::now() < deadline {
        if daemon.active_session_count() == 1 {
            dropped = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert!(
        dropped,
        "malformed SQE flood sessions must be cleaned up promptly"
    );

    // Burst of 80 valid reads (> MAX_SQ_DRAIN_BATCH = 64) succeeds cleanly without disconnecting.
    let cb_burst = Arc::clone(&cb);
    tokio::task::spawn_blocking(move || {
        for i in 0..80 {
            let mut dst = [0u8; 7];
            let n = cb_burst
                .pread_into("/fast.bin", 0, &mut dst)
                .unwrap_or_else(|e| panic!("valid burst read {i} failed: {e}"));
            assert_eq!(&dst[..n], b"fast-ok");
        }
    })
    .await
    .unwrap();
    assert_eq!(daemon.active_session_count(), 1);

    daemon.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn usrbio_rejects_oversized_and_deep_paths_before_spawning_without_starving_peers() {
    use zulufs_usrbio::scm_rights::{
        HandshakeReq, HandshakeResp, recv_with_fd, ring_doorbell_nonblocking, send_with_fd,
    };
    use zulufs_usrbio::session_client::{UsrbioOpenPayload, UsrbioTwoPathPayload};
    use zulufs_usrbio::{
        MAX_USRBIO_PATH_BYTES, MAX_USRBIO_PATH_COMPONENTS,
        MAX_USRBIO_READ_RANGES_PATH_PAYLOAD_BYTES, RING_FLAG_SESSION_CLOSED, SqEntry, UsrbioOp,
    };

    struct CountingUsrbioBackend {
        inner: Arc<InMemoryBackend>,
        calls: AtomicU64,
    }
    impl UsrbioBackend for CountingUsrbioBackend {
        fn handle_op<'a>(
            &'a self,
            ctx: &'a SessionIsolationCtx,
            req: UsrbioRequest,
            active_peers: ActivePeersTracker,
        ) -> Pin<Box<dyn Future<Output = Result<UsrbioResponse>> + Send + 'a>> {
            self.calls.fetch_add(1, Ordering::AcqRel);
            self.inner.handle_op(ctx, req, active_peers)
        }
        fn on_session_closed<'a>(
            &'a self,
            session_id: u64,
        ) -> Pin<Box<dyn Future<Output = ()> + Send + 'a>> {
            self.inner.on_session_closed(session_id)
        }
    }

    let tmp = TempDir::new().unwrap();
    let sock_primary = tmp.path().join("usrbio-pathcap-primary.sock");
    let sock_a = tmp.path().join("pathcap-a.sock");
    let sock_b = tmp.path().join("pathcap-b.sock");
    let slab_size = 128 * 1024u32;
    let ring = SessionRingConfig {
        sq_capacity: 32,
        cq_capacity: 32,
        read_slab_count: 4,
        write_slab_count: 4,
        slab_size,
    };
    let mut dcfg = UsrbioDaemonConfig::new(sock_primary.clone());
    dcfg.shm_dir = tmp.path().join("shm");
    dcfg.op_timeout = Duration::from_secs(2);

    let mem = InMemoryBackend::new();
    mem.seed_file("/fast.bin", b"fast-ok".to_vec());
    let mut deep_paths = Vec::new();
    for i in 0..12usize {
        let p = format!("d{i:02}/{}leaf", "a/".repeat(198));
        assert_eq!(p.split('/').filter(|s| !s.is_empty()).count(), 200);
        mem.seed_file(&p, format!("val-{i:02}").into_bytes());
        deep_paths.push(p);
    }
    let counting = Arc::new(CountingUsrbioBackend {
        inner: Arc::clone(&mem),
        calls: AtomicU64::new(0),
    });

    let transport = DualModeTransport::tcp_only(TcpTransport::new(), DualModeConfig::default());
    let daemon = UsrbioDaemon::start(
        dcfg,
        Arc::clone(&counting) as Arc<dyn UsrbioBackend>,
        transport,
    )
    .await
    .expect("start pathcap daemon");
    daemon
        .add_bound_listener(sock_a.clone(), "/tenant-a".into(), KvNamespaceId(501))
        .expect("bind listener A");
    daemon
        .add_bound_listener(sock_b.clone(), "/tenant-b".into(), KvNamespaceId(502))
        .expect("bind listener B");

    // 1. Handshake rejects oversized / overly deep mount_subpath on unbound primary listener.
    let sp_hs = sock_primary.clone();
    tokio::task::spawn_blocking(move || {
        for bad_subpath in [
            format!("/{}", "s".repeat(MAX_USRBIO_PATH_BYTES)),
            format!("/{}", vec!["a"; MAX_USRBIO_PATH_COMPONENTS + 1].join("/")),
        ] {
            let stream = StdUnixStream::connect(&sp_hs).expect("connect primary");
            let req = HandshakeReq {
                client_pid: std::process::id(),
                mount_subpath: bad_subpath,
                kv_namespace_id: 500,
                ring_config: ring,
            };
            let req_bytes = zulufs_common::encode_compact(&req).expect("encode hs");
            send_with_fd(stream.as_raw_fd(), &req_bytes, None).expect("send hs");
            let (resp_bytes, fd_opt) = recv_with_fd(stream.as_raw_fd(), 8192).expect("recv hs");
            let resp: HandshakeResp = zulufs_common::decode_compact(&resp_bytes).expect("decode");
            assert!(!resp.accepted, "bad mount_subpath must be rejected");
            assert!(fd_opt.is_none());
        }
    })
    .await
    .unwrap();

    // 2. Single-session raw SQE rejection checks (14 invalid SQEs * 2 = 28 < MAX_MALFORMED_SQE_STRIKES).
    let sa_raw = sock_a.clone();
    tokio::task::spawn_blocking(move || {
        let stream = StdUnixStream::connect(&sa_raw).expect("raw connect A");
        let req = HandshakeReq {
            client_pid: std::process::id(),
            mount_subpath: "/tenant-a".into(),
            kv_namespace_id: 501,
            ring_config: ring,
        };
        let req_bytes = zulufs_common::encode_compact(&req).expect("encode hs");
        send_with_fd(stream.as_raw_fd(), &req_bytes, None).expect("send hs");
        let (resp_bytes, shm_fd_opt) = recv_with_fd(stream.as_raw_fd(), 8192).expect("recv hs");
        let resp: HandshakeResp = zulufs_common::decode_compact(&resp_bytes).expect("decode hs");
        assert!(resp.accepted);
        let layout = ShmLayout::compute(
            resp.ring_config.sq_capacity,
            resp.ring_config.cq_capacity,
            resp.ring_config.read_slab_count,
            resp.ring_config.write_slab_count,
            resp.ring_config.slab_size,
        )
        .unwrap();
        let shm = ShmRegion::from_fd(shm_fd_opt.unwrap(), layout).unwrap();

        let submit_raw = |seq: u64, op: UsrbioOp, flags: u16, length: u64, payload: &[u8]| -> i32 {
            let fw_head = shm.free_write_head().load(Ordering::Acquire);
            let deadline = std::time::Instant::now() + Duration::from_secs(2);
            while shm.free_write_tail().load(Ordering::Acquire) == fw_head {
                assert!(std::time::Instant::now() < deadline, "free write timeout");
                std::thread::yield_now();
            }
            let tok = shm.read_free_write_token_volatile(fw_head);
            shm.free_write_head()
                .store(fw_head.wrapping_add(1), Ordering::Release);
            if !payload.is_empty() {
                shm.write_slab_bytes_volatile(tok.slab_index, 0, payload)
                    .unwrap();
            }
            let sq_tail = shm.sq_tail().load(Ordering::Acquire);
            shm.write_sq_entry_volatile(
                sq_tail,
                SqEntry {
                    req_id: seq + 1,
                    op: op as u16,
                    flags,
                    slab_index: tok.slab_index,
                    slab_generation: tok.generation,
                    payload_len: payload.len() as u32,
                    inode_id: 0,
                    offset: 0,
                    length,
                    aux_u64: 0,
                    aux2_u64: 0,
                },
            );
            shm.sq_tail()
                .store(sq_tail.wrapping_add(1), Ordering::Release);
            ring_doorbell_nonblocking(stream.as_raw_fd());

            let cq_head = shm.cq_head().load(Ordering::Acquire);
            while shm.cq_tail().load(Ordering::Acquire) == cq_head {
                assert!(std::time::Instant::now() < deadline, "CQ timeout");
                std::thread::yield_now();
            }
            let cqe = shm.read_cq_entry_volatile(cq_head);
            shm.cq_head()
                .store(cq_head.wrapping_add(1), Ordering::Release);
            cqe.status_errno
        };

        let over_4096 = "x".repeat(MAX_USRBIO_PATH_BYTES + 1);
        let over_comps = format!("{}a", "a/".repeat(MAX_USRBIO_PATH_COMPONENTS));
        let over_seg = "c".repeat(256);
        let mut seq = 0u64;
        for (label, p) in [
            ("stat >4096", over_4096.as_str()),
            ("stat >256 comps", over_comps.as_str()),
            ("stat >255 seg", over_seg.as_str()),
            ("stat NUL", "/a\0b"),
        ] {
            assert_eq!(
                submit_raw(seq, UsrbioOp::Stat, 0, 0, p.as_bytes()),
                libc::EINVAL,
                "{label}"
            );
            seq += 1;
        }

        let mut pwrite_payload = (4097u32).to_le_bytes().to_vec();
        pwrite_payload.extend_from_slice(&vec![b'a'; 4097]);
        assert_eq!(
            submit_raw(seq, UsrbioOp::Pwrite, 0, 0, &pwrite_payload),
            libc::EINVAL,
            "PwritePath path_len=4097"
        );
        seq += 1;

        assert_eq!(
            submit_raw(seq, UsrbioOp::Open, 0, 0, &vec![0u8; 4161]),
            libc::EINVAL,
            "Open payload >4160"
        );
        seq += 1;

        let open_deep = zulufs_common::encode_compact(&UsrbioOpenPayload {
            path: over_comps.clone(),
            write: false,
            trunc: false,
        })
        .unwrap();
        assert_eq!(
            submit_raw(seq, UsrbioOp::Open, 0, 0, &open_deep),
            libc::EINVAL,
            "Open compact >256 comps"
        );
        seq += 1;

        for (op, label) in [(UsrbioOp::Rename, "Rename"), (UsrbioOp::Symlink, "Symlink")] {
            for (src, dst, side) in [
                (over_comps.as_str(), "/ok", "src"),
                ("/ok", over_comps.as_str(), "dst"),
            ] {
                let enc = zulufs_common::encode_compact(&UsrbioTwoPathPayload {
                    src: src.into(),
                    dst: dst.into(),
                })
                .unwrap();
                assert_eq!(
                    submit_raw(seq, op, 0, 0, &enc),
                    libc::EINVAL,
                    "{label} bad {side}"
                );
                seq += 1;
            }
        }

        let rr_over_bytes = vec![0u8; MAX_USRBIO_READ_RANGES_PATH_PAYLOAD_BYTES + 4096];
        assert_eq!(
            submit_raw(seq, UsrbioOp::ReadRanges, 0, 0, &rr_over_bytes),
            libc::EINVAL,
            "ReadRangesPath >64 KiB payload"
        );
        seq += 1;

        let rr_many_unique: Vec<ReadRangeItem> = (0..10usize)
            .map(|i| ReadRangeItem {
                path: format!("{}f{i}", "a/".repeat(255)),
                offset: 0,
                len: 0,
                dst_offset: 0,
            })
            .collect();
        let rr_unique_bytes = zulufs_common::encode_compact(&rr_many_unique).unwrap();
        assert!(rr_unique_bytes.len() <= MAX_USRBIO_READ_RANGES_PATH_PAYLOAD_BYTES);
        assert_eq!(
            submit_raw(seq, UsrbioOp::ReadRanges, 0, 0, &rr_unique_bytes),
            libc::EINVAL,
            "ReadRangesPath >2048 unique components"
        );
        seq += 1;

        assert_eq!(
            submit_raw(seq, UsrbioOp::Ping, 0, 0, b"unexpected"),
            libc::EINVAL,
            "Ping with unexpected write slab"
        );
    })
    .await
    .unwrap();
    assert_eq!(
        counting.calls.load(Ordering::Acquire),
        0,
        "all malformed path/payload SQEs must be rejected before spawning backend tasks"
    );

    // 3. Flooding 128 KiB `a/a/...` Stat SQEs disconnects attacker without starving listener B.
    let mut ccfg_b = UsrbioClientConfig::new(sock_b.clone());
    ccfg_b.ring_config = ring;
    let cb = Arc::new(
        tokio::task::spawn_blocking(move || UsrbioClient::connect(ccfg_b).unwrap())
            .await
            .unwrap(),
    );

    let sa_flood = sock_a.clone();
    let flooder = tokio::task::spawn_blocking(move || {
        let stream = StdUnixStream::connect(&sa_flood).expect("flood connect");
        let req = HandshakeReq {
            client_pid: std::process::id(),
            mount_subpath: "/tenant-a".into(),
            kv_namespace_id: 501,
            ring_config: ring,
        };
        let req_bytes = zulufs_common::encode_compact(&req).unwrap();
        send_with_fd(stream.as_raw_fd(), &req_bytes, None).unwrap();
        let (resp_bytes, shm_fd_opt) = recv_with_fd(stream.as_raw_fd(), 8192).unwrap();
        let resp: HandshakeResp = zulufs_common::decode_compact(&resp_bytes).unwrap();
        assert!(resp.accepted);
        let layout = ShmLayout::compute(
            resp.ring_config.sq_capacity,
            resp.ring_config.cq_capacity,
            resp.ring_config.read_slab_count,
            resp.ring_config.write_slab_count,
            resp.ring_config.slab_size,
        )
        .unwrap();
        let shm = ShmRegion::from_fd(shm_fd_opt.unwrap(), layout).unwrap();
        let huge_path = "a/".repeat(64 * 1024);
        assert_eq!(huge_path.len(), slab_size as usize);

        let mut disconnected = false;
        for seq in 0..32u64 {
            if (shm.flags().load(Ordering::Acquire) & RING_FLAG_SESSION_CLOSED) != 0 {
                disconnected = true;
                break;
            }
            let fw_head = shm.free_write_head().load(Ordering::Acquire);
            let deadline = std::time::Instant::now() + Duration::from_millis(500);
            while shm.free_write_tail().load(Ordering::Acquire) == fw_head {
                if (shm.flags().load(Ordering::Acquire) & RING_FLAG_SESSION_CLOSED) != 0
                    || std::time::Instant::now() >= deadline
                {
                    disconnected = true;
                    break;
                }
                std::thread::yield_now();
            }
            if disconnected {
                break;
            }
            let tok = shm.read_free_write_token_volatile(fw_head);
            shm.free_write_head()
                .store(fw_head.wrapping_add(1), Ordering::Release);
            shm.write_slab_bytes_volatile(tok.slab_index, 0, huge_path.as_bytes())
                .unwrap();
            let sq_tail = shm.sq_tail().load(Ordering::Acquire);
            shm.write_sq_entry_volatile(
                sq_tail,
                SqEntry {
                    req_id: seq + 1,
                    op: UsrbioOp::Stat as u16,
                    flags: 0,
                    slab_index: tok.slab_index,
                    slab_generation: tok.generation,
                    payload_len: slab_size,
                    inode_id: 0,
                    offset: 0,
                    length: 0,
                    aux_u64: 0,
                    aux2_u64: 0,
                },
            );
            shm.sq_tail()
                .store(sq_tail.wrapping_add(1), Ordering::Release);
            ring_doorbell_nonblocking(stream.as_raw_fd());

            let cq_head = shm.cq_head().load(Ordering::Acquire);
            while shm.cq_tail().load(Ordering::Acquire) == cq_head {
                if (shm.flags().load(Ordering::Acquire) & RING_FLAG_SESSION_CLOSED) != 0
                    || std::time::Instant::now() >= deadline
                {
                    disconnected = true;
                    break;
                }
                std::thread::yield_now();
            }
            if !disconnected {
                let cqe = shm.read_cq_entry_volatile(cq_head);
                shm.cq_head()
                    .store(cq_head.wrapping_add(1), Ordering::Release);
                assert_eq!(cqe.status_errno, libc::EINVAL);
            }
        }
        assert!(
            disconnected || (shm.flags().load(Ordering::Acquire) & RING_FLAG_SESSION_CLOSED) != 0,
            "128 KiB deep-path flood must hit malformed budget and disconnect"
        );
    });

    let cb_check = Arc::clone(&cb);
    let peer_b = tokio::task::spawn_blocking(move || {
        for _ in 0..8 {
            let mut dst = [0u8; 7];
            let t0 = std::time::Instant::now();
            let n = cb_check
                .pread_into("/fast.bin", 0, &mut dst)
                .expect("peer B unaffected by 128 KiB path flood");
            assert_eq!(&dst[..n], b"fast-ok");
            assert!(t0.elapsed() < Duration::from_millis(250));
        }
    });
    peer_b.await.unwrap();
    flooder.await.unwrap();
    let calls_before_valid = counting.calls.load(Ordering::Acquire);
    assert_eq!(
        calls_before_valid, 8,
        "only listener B's 8 reads should have reached backend"
    );

    // 4. Legitimate ReadRanges across 12 distinct 200-component paths (2400 > 2048 unique comps)
    //    auto-splits batches in UsrbioClient and succeeds.
    let cb_rr = Arc::clone(&cb);
    tokio::task::spawn_blocking(move || {
        let items: Vec<ReadRangeItem> = deep_paths
            .iter()
            .enumerate()
            .map(|(i, p)| ReadRangeItem {
                path: p.clone(),
                offset: 0,
                len: 6,
                dst_offset: (i * 6) as u32,
            })
            .collect();
        let mut out = vec![0u8; deep_paths.len() * 6];
        let got = cb_rr
            .read_ranges_into(&items, &mut out)
            .expect("client auto-splits ReadRanges across unique-component budget");
        assert_eq!(got, deep_paths.len() * 6);
        for i in 0..deep_paths.len() {
            assert_eq!(&out[i * 6..(i + 1) * 6], format!("val-{i:02}").as_bytes());
        }
    })
    .await
    .unwrap();
    assert!(
        counting.calls.load(Ordering::Acquire) >= calls_before_valid + 2,
        "12x200 unique components must split into at least 2 ReadRanges batches"
    );

    daemon.shutdown().await;
}
