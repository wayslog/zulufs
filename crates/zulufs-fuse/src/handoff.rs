//! `Start-Before-Drain` `< 50 ms` dual-plane graceful upgrade coordinator, CRC32C-verified
//! `GracefulHandoffMarker`, and `zulufs-fd-holder` `SCM_RIGHTS` client (`ADR-0007`).

use std::os::fd::{AsRawFd, OwnedFd, RawFd};
use std::os::unix::net::UnixStream;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use serde::{Deserialize, Serialize};
use zulufs_client::{SessionAgentSnapshot, ZulufsClient, ZulufsClientConfig};
use zulufs_common::{KvNamespaceId, Result, ZulufsError, crc32c_exact};
use zulufs_io::AlignedBufferPool;
use zulufs_transport::{
    DualModeConfig, DualModeTransport, RdmaMrRole, RegisteredDmaRegion, TcpTransport,
};
use zulufs_usrbio::{
    PrewarmSessionMeta, ShmLayout, ShmRegion, UsrbioBackend, UsrbioDaemon, UsrbioDaemonConfig,
    recv_framed_with_fd, send_framed_with_fd,
};

use crate::handle_table::HandleTableSnapshot;
use crate::usrbio_bridge::{UsrbioBridgeConfig, UsrbioClientBridge, UsrbioClientBridgeSnapshot};
use crate::vfs_ops::{ZulufsVfs, ZulufsVfsConfig};

const OP_REGISTER_FUSE: u8 = 1;
const OP_MARK_GRACEFUL: u8 = 2;
const OP_CLAIM_FUSE: u8 = 3;

/// Explicit Phase-0 handoff protocol version hello sent BEFORE Phase 1 prewarm.
/// Length is intentionally != 4 bytes so legacy unversioned `v1` standbys (expecting a
/// 4-byte `u32` prewarm count) immediately reject the upgrade before outgoing detaches FUSE.
pub const HANDOFF_PROTO_V2_HELLO: &[u8] = b"ZULUFS_HANDOFF_V2";
/// Phase-0 acknowledgement returned by a `v2` standby before entering Phase 1 prewarm.
pub const HANDOFF_PROTO_V2_OK: &[u8] = b"ZULUFS_HANDOFF_V2_OK";
const HANDOFF_PROTO_ERR_INCOMPATIBLE: &[u8] = b"HANDOFF_ERR_INCOMPATIBLE";

/// CRC32C-verified marker written atomically during planned `SIGHUP` handoff and unlinked by
/// `zulufs-fd-holder` upon successful standby claim (`ADR-0007`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct GracefulHandoffMarker {
    pub outgoing_pid: u32,
    pub session_id: u64,
    pub created_at_ms: u64,
    pub nonce: u64,
}

impl GracefulHandoffMarker {
    pub fn new(session_id: u64) -> Self {
        let created_at_ms = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_or(0, |d| d.as_millis() as u64);
        Self {
            outgoing_pid: std::process::id(),
            session_id,
            created_at_ms,
            nonce: created_at_ms ^ u64::from(std::process::id()).wrapping_mul(0x9E37_79B9),
        }
    }

    /// Writes the compact-encoded marker atomically to `path` and returns `(raw_bytes, crc32c)`.
    pub fn write_atomic(&self, path: &Path) -> Result<(Vec<u8>, u32)> {
        if let Some(parent) = path.parent()
            && !parent.as_os_str().is_empty()
        {
            std::fs::create_dir_all(parent)?;
        }
        let bytes = zulufs_common::encode_compact(self)?;
        let crc = crc32c_exact(&bytes);
        let mut tmp_os = path.as_os_str().to_os_string();
        tmp_os.push(format!(".{}.tmp", std::process::id()));
        let tmp = PathBuf::from(tmp_os);
        std::fs::write(&tmp, &bytes)?;
        std::fs::rename(&tmp, path)?;
        Ok((bytes, crc))
    }

    /// Reads and verifies CRC32C of an existing marker file.
    pub fn read_and_verify(path: &Path, expected_crc32c: u32) -> Result<Self> {
        let bytes = std::fs::read(path)?;
        let actual = crc32c_exact(&bytes);
        if actual != expected_crc32c {
            return Err(ZulufsError::ChecksumMismatch {
                block_index: 0,
                expected: expected_crc32c,
                actual,
            });
        }
        zulufs_common::decode_compact(&bytes)
    }
}

/// Complete Mount Daemon state snapshot transferred from outgoing to standby during cutover.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DaemonHandoffSnapshot {
    pub session_agent: SessionAgentSnapshot,
    pub handle_table: HandleTableSnapshot,
    pub usrbio_bridge: UsrbioClientBridgeSnapshot,
    pub bound_listeners: Vec<(PathBuf, String, KvNamespaceId)>,
    pub readonly_bound_listeners: Vec<(PathBuf, String, KvNamespaceId, bool)>,
}

/// Client connection to the standalone `< 300`-line `zulufs-fd-holder` sidecar (`ADR-0007`).
/// Dropping this handle closes the liveness socket, triggering instant `close(fuse_fd)` in
/// `zulufs-fd-holder` unless `mark_graceful` was armed beforehand!
pub struct FdHolderClient {
    sock_path: PathBuf,
    liveness_stream: UnixStream,
}

fn send_holder_cmd(
    sock_fd: RawFd,
    op: u8,
    payload: &[u8],
    fd: Option<RawFd>,
) -> Result<(u8, Option<OwnedFd>)> {
    let plen = u16::try_from(payload.len())
        .map_err(|_| ZulufsError::InvalidArgument("fd-holder payload > u16::MAX".into()))?;
    let mut frame = Vec::with_capacity(3 + payload.len());
    frame.push(op);
    frame.extend_from_slice(&plen.to_le_bytes());
    frame.extend_from_slice(payload);
    zulufs_usrbio::scm_rights::send_with_fd(sock_fd, &frame, fd)?;
    let (reply, got_fd) = zulufs_usrbio::scm_rights::recv_with_fd(sock_fd, 64)?;
    let status = reply.first().copied().unwrap_or(1);
    Ok((status, got_fd))
}

impl FdHolderClient {
    /// Registers an open FD (e.g. `/dev/fuse` or test pipe/socket FD) with `zulufs-fd-holder`
    /// and retains the open liveness socket.
    pub fn register_fuse_fd(sock_path: &Path, fuse_fd: RawFd) -> Result<Self> {
        let stream = UnixStream::connect(sock_path)?;
        let (status, _) =
            send_holder_cmd(stream.as_raw_fd(), OP_REGISTER_FUSE, &[], Some(fuse_fd))?;
        if status != 0 {
            return Err(ZulufsError::Io(std::io::Error::other(
                "zulufs-fd-holder rejected OP_REGISTER_FUSE",
            )));
        }
        Ok(Self {
            sock_path: sock_path.to_path_buf(),
            liveness_stream: stream,
        })
    }

    /// Arms the `2,000 ms` graceful claim window with CRC32C-verified `marker_path`.
    pub fn mark_graceful(&self, marker_crc32c: u32, marker_path: &Path) -> Result<()> {
        let path_str = marker_path
            .to_str()
            .ok_or_else(|| ZulufsError::InvalidArgument("non-UTF-8 marker path".into()))?;
        let mut payload = Vec::with_capacity(4 + path_str.len());
        payload.extend_from_slice(&marker_crc32c.to_le_bytes());
        payload.extend_from_slice(path_str.as_bytes());
        let (status, _) = send_holder_cmd(
            self.liveness_stream.as_raw_fd(),
            OP_MARK_GRACEFUL,
            &payload,
            None,
        )?;
        if status != 0 {
            return Err(ZulufsError::Io(std::io::Error::other(
                "zulufs-fd-holder rejected OP_MARK_GRACEFUL",
            )));
        }
        Ok(())
    }

    /// Standby claim: verifies `marker_path` in `zulufs-fd-holder`, receives the held FD via
    /// `SCM_RIGHTS`, and atomically promotes this standby socket to `active_liveness_fd`!
    pub fn claim_fuse_fd(sock_path: &Path, marker_path: &Path) -> Result<(Self, OwnedFd)> {
        let path_str = marker_path
            .to_str()
            .ok_or_else(|| ZulufsError::InvalidArgument("non-UTF-8 marker path".into()))?;
        let stream = UnixStream::connect(sock_path)?;
        let (status, fd_opt) =
            send_holder_cmd(stream.as_raw_fd(), OP_CLAIM_FUSE, path_str.as_bytes(), None)?;
        if status != 0 {
            return Err(ZulufsError::PermissionDenied(
                "zulufs-fd-holder rejected OP_CLAIM_FUSE (invalid/expired marker)".into(),
            ));
        }
        let fd = fd_opt.ok_or_else(|| {
            ZulufsError::Codec("zulufs-fd-holder replied OK without SCM_RIGHTS fd".into())
        })?;
        Ok((
            Self {
                sock_path: sock_path.to_path_buf(),
                liveness_stream: stream,
            },
            fd,
        ))
    }

    pub fn sock_path(&self) -> &Path {
        &self.sock_path
    }
}

/// Metrics produced by a completed `Start-Before-Drain` dual-plane cutover (`ADR-0007`).
#[derive(Debug, Clone, Copy)]
pub struct HandoffCutoverReport {
    pub prewarmed_sessions: usize,
    pub delta_sessions: usize,
    pub adopted_sessions: usize,
    pub cutover_pause_ms: u64,
}

async fn recv_framed_async(
    sock: &UnixStream,
    max_payload: usize,
) -> Result<(Vec<u8>, Option<OwnedFd>)> {
    let cloned = sock.try_clone()?;
    tokio::task::spawn_blocking(move || recv_framed_with_fd(cloned.as_raw_fd(), max_payload))
        .await
        .map_err(|e| ZulufsError::Io(std::io::Error::other(format!("recv join error: {e}"))))?
}

async fn send_framed_async(sock: &UnixStream, payload: Vec<u8>, fd: Option<OwnedFd>) -> Result<()> {
    let cloned = sock.try_clone()?;
    tokio::task::spawn_blocking(move || {
        send_framed_with_fd(
            cloned.as_raw_fd(),
            &payload,
            fd.as_ref().map(AsRawFd::as_raw_fd),
        )
    })
    .await
    .map_err(|e| ZulufsError::Io(std::io::Error::other(format!("send join error: {e}"))))?
}

/// Orchestrates `Start-Before-Drain` `< 50 ms` live upgrades between an outgoing and standby
/// Mount Daemon pair (`ADR-0007`).
pub struct MountUpgradeCoordinator;

impl MountUpgradeCoordinator {
    /// Outgoing side:
    /// 1. Pre-warms standby with live `shm_fd`s at `0 ms` pause.
    /// 2. Rejects ONLY new handshakes (`set_reject_new_handshakes(true)`).
    /// 3. Pauses & drains in-flight USRBIO tasks + runs `pre_snapshot_hook` (e.g. Linux FUSE detach
    ///    & `mark_graceful`) + flushes `ExclusiveBuffered` writes.
    /// 4. Exports `DaemonHandoffSnapshot` (including bound CSI listeners) + delta `shm_fd`s +
    ///    `HandoffSessionCursor`s + live `sock_fd`s.
    /// 5. Waits for standby cutover ACK, then runs `shutdown_for_handoff()`. On ANY error before
    ///    `CUTOVER_OK`, cleanly resumes outgoing sessions via `resume_after_aborted_handoff()`.
    #[allow(clippy::too_many_arguments)]
    pub async fn execute_outgoing_handoff(
        outgoing_sock: &UnixStream,
        client: &Arc<ZulufsClient>,
        vfs: &Arc<ZulufsVfs>,
        bridge: &Arc<UsrbioClientBridge>,
        daemon: &Arc<UsrbioDaemon>,
        drain_timeout: Duration,
    ) -> Result<HandoffCutoverReport> {
        Self::execute_outgoing_handoff_with_hook(
            outgoing_sock,
            client,
            vfs,
            bridge,
            daemon,
            drain_timeout,
            || Ok(()),
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn execute_outgoing_handoff_with_hook<F>(
        outgoing_sock: &UnixStream,
        client: &Arc<ZulufsClient>,
        vfs: &Arc<ZulufsVfs>,
        bridge: &Arc<UsrbioClientBridge>,
        daemon: &Arc<UsrbioDaemon>,
        drain_timeout: Duration,
        pre_snapshot_hook: F,
    ) -> Result<HandoffCutoverReport>
    where
        F: FnOnce() -> Result<()>,
    {
        Self::execute_outgoing_handoff_with_async_hook(
            outgoing_sock,
            client,
            vfs,
            bridge,
            daemon,
            drain_timeout,
            move || std::future::ready(pre_snapshot_hook()),
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn execute_outgoing_handoff_with_async_hook<F, Fut>(
        outgoing_sock: &UnixStream,
        client: &Arc<ZulufsClient>,
        vfs: &Arc<ZulufsVfs>,
        bridge: &Arc<UsrbioClientBridge>,
        daemon: &Arc<UsrbioDaemon>,
        drain_timeout: Duration,
        pre_snapshot_hook: F,
    ) -> Result<HandoffCutoverReport>
    where
        F: FnOnce() -> Fut,
        Fut: std::future::Future<Output = Result<()>>,
    {
        // Phase 0: Explicit version negotiation BEFORE Phase 1 prewarm or any FUSE detach so
        // mismatched legacy `v1` daemons abort cleanly while outgoing keeps serving traffic.
        send_framed_async(outgoing_sock, HANDOFF_PROTO_V2_HELLO.to_vec(), None).await?;
        let (hello_ack, _) = recv_framed_async(outgoing_sock, 64).await?;
        if hello_ack.as_slice() != HANDOFF_PROTO_V2_OK {
            return Err(ZulufsError::InvalidArgument(format!(
                "incompatible standby handoff protocol response ({} bytes; v2 required)",
                hello_ack.len()
            )));
        }

        // Phase 1 (0 ms pause): Pre-warm standby with all active `shm_fd`s.
        let sock_pw = outgoing_sock.try_clone()?;
        let d_pw = Arc::clone(daemon);
        let prewarmed_sessions =
            tokio::task::spawn_blocking(move || d_pw.export_sessions_for_prewarm(&sock_pw))
                .await
                .map_err(|e| ZulufsError::Io(std::io::Error::other(e.to_string())))??;
        let (ack, _) = recv_framed_async(outgoing_sock, 64).await?;
        if ack.as_slice() != b"PREWARM_OK" {
            return Err(ZulufsError::Io(std::io::Error::other(
                "standby failed prewarm handshake",
            )));
        }

        if let Err(err) = client.session().drain_pending_closes(drain_timeout).await {
            let _ = outgoing_sock.shutdown(std::net::Shutdown::Both);
            return Err(err);
        }

        // Phase 2 (< 50 ms cutover window): Reject new handshakes, pause & drain, transfer state!
        let cutover_start = Instant::now();
        let phase2_deadline = cutover_start + drain_timeout;
        daemon.set_reject_new_handshakes(true);
        if let Err(err) = daemon.pause_and_drain_for_handoff(phase2_deadline).await {
            let _ = outgoing_sock.shutdown(std::net::Shutdown::Both);
            daemon.resume_after_aborted_handoff();
            return Err(err);
        }

        let phase2_res: Result<(usize, usize)> = async {
            client
                .session()
                .drain_pending_closes(phase2_deadline.saturating_duration_since(Instant::now()))
                .await?;
            pre_snapshot_hook().await?;
            client.flush_all_buffered_writes().await?;
            client
                .session()
                .drain_pending_closes(phase2_deadline.saturating_duration_since(Instant::now()))
                .await?;
            // Stop outgoing bound-listener accept loops WITHOUT closing the retained listening
            // socket FDs so the kernel listen queue stays open while `SCM_RIGHTS` transfers each
            // `S_IFSOCK` listener inode intact to standby.
            daemon.pause_bound_listeners_for_handoff().await;

            let snap = DaemonHandoffSnapshot {
                session_agent: client.session().export_snapshot(),
                handle_table: vfs.handles().export_snapshot(),
                usrbio_bridge: bridge.export_snapshot(),
                bound_listeners: daemon.export_bound_listener_specs(),
                readonly_bound_listeners: daemon.export_bound_listener_specs_with_readonly(),
            };
            let snap_bytes = zulufs_common::encode_compact(&snap)?;
            send_framed_async(outgoing_sock, snap_bytes, None).await?;

            let sock_cut = outgoing_sock.try_clone()?;
            let d_cut = Arc::clone(daemon);
            let (delta_sessions, adopted_sessions) =
                tokio::task::spawn_blocking(move || -> Result<(usize, usize)> {
                    let delta = d_cut.export_delta_sessions_for_cutover(&sock_cut)?;
                    let cursors = d_cut.handoff_sessions_cursors(&sock_cut)?;
                    let _bound = d_cut.handoff_bound_listeners(&sock_cut)?;
                    Ok((delta, cursors))
                })
                .await
                .map_err(|e| ZulufsError::Io(std::io::Error::other(e.to_string())))??;

            // Wait for standby to confirm live adoption BEFORE tearing down outgoing tasks.
            let (done_ack, _) = recv_framed_async(outgoing_sock, 64).await?;
            if done_ack.as_slice() != b"CUTOVER_OK" {
                return Err(ZulufsError::Io(std::io::Error::other(
                    "standby failed cutover adoption",
                )));
            }
            Ok((delta_sessions, adopted_sessions))
        }
        .await;

        let (delta_sessions, adopted_sessions) = match phase2_res {
            Ok(v) => v,
            Err(err) => {
                let _ = outgoing_sock.shutdown(std::net::Shutdown::Both);
                daemon.resume_after_aborted_handoff();
                return Err(err);
            }
        };
        let cutover_pause_ms = cutover_start.elapsed().as_millis() as u64;

        daemon.shutdown_for_handoff().await;
        client.shutdown_for_handoff();

        Ok(HandoffCutoverReport {
            prewarmed_sessions,
            delta_sessions,
            adopted_sessions,
            cutover_pause_ms,
        })
    }

    /// Standby side: initializes its `AlignedBufferPool` + `DualModeTransport` (finishing slow
    /// RDMA `ibv_reg_mr` pinning on internal Super-Regions), receives and `mmap`s every active
    /// `USRBIO Session` `shm_fd` via `SCM_RIGHTS`, AND pre-registers each duplicated `/dev/shm`
    /// arena via `ibv_reg_mr` during Phase 1 (`0 ms` pause, strictly BEFORE sending `PREWARM_OK`!),
    /// then adopts `SessionAgent`, `HandleTable`, `UsrbioClientBridge`, delta `shm_fd`s, live
    /// USRBIO sessions, and bound CSI listeners inside the `< 50 ms` cutover window (`ADR-0007`).
    #[allow(clippy::too_many_arguments)]
    pub async fn execute_standby_adopt(
        standby_sock: &UnixStream,
        client_cfg: ZulufsClientConfig,
        vfs_cfg: ZulufsVfsConfig,
        bridge_cfg: UsrbioBridgeConfig,
        daemon_cfg: UsrbioDaemonConfig,
    ) -> Result<(
        Arc<ZulufsClient>,
        Arc<ZulufsVfs>,
        Arc<UsrbioClientBridge>,
        Arc<UsrbioDaemon>,
        usize,
    )> {
        let pool = Arc::new(AlignedBufferPool::new(client_cfg.buffer_pool)?);
        let transport = DualModeTransport::auto_with_pool(
            TcpTransport::new(),
            &pool,
            RdmaMrRole::Client,
            None,
            DualModeConfig::default(),
        );
        Self::execute_standby_adopt_with_transport_and_pool(
            standby_sock,
            client_cfg,
            vfs_cfg,
            bridge_cfg,
            daemon_cfg,
            transport,
            pool,
        )
        .await
    }

    /// Standby adoption accepting an explicit pre-created `(transport, pool)` pair (used by tests
    /// to inject `SimulatedRdmaBackend` and assert pre-cutover `ibv_reg_mr` registration).
    #[allow(clippy::too_many_arguments)]
    pub async fn execute_standby_adopt_with_transport_and_pool(
        standby_sock: &UnixStream,
        client_cfg: ZulufsClientConfig,
        vfs_cfg: ZulufsVfsConfig,
        bridge_cfg: UsrbioBridgeConfig,
        daemon_cfg: UsrbioDaemonConfig,
        transport: Arc<DualModeTransport>,
        pool: Arc<AlignedBufferPool>,
    ) -> Result<(
        Arc<ZulufsClient>,
        Arc<ZulufsVfs>,
        Arc<UsrbioClientBridge>,
        Arc<UsrbioDaemon>,
        usize,
    )> {
        // Phase 0: Verify explicit `v2` protocol hello BEFORE Phase 1 prewarm so legacy `v1`
        // outgoing daemons never detach FUSE against an incompatible snapshot schema.
        let (hello, _) = recv_framed_async(standby_sock, 64).await?;
        if hello.as_slice() != HANDOFF_PROTO_V2_HELLO {
            let _ = send_framed_async(standby_sock, HANDOFF_PROTO_ERR_INCOMPATIBLE.to_vec(), None)
                .await;
            let _ = standby_sock.shutdown(std::net::Shutdown::Both);
            return Err(ZulufsError::InvalidArgument(
                "incompatible outgoing handoff protocol version (legacy v1 or unknown; v2 required)"
                    .into(),
            ));
        }
        send_framed_async(standby_sock, HANDOFF_PROTO_V2_OK.to_vec(), None).await?;

        // Phase 1 (0 ms pause): Receive, `mmap`, AND `ibv_reg_mr`-pin EVERY active `shm_fd`
        // BEFORE sending `PREWARM_OK` (`ADR-0007`)!
        let sock_pw = standby_sock.try_clone()?;
        let transport_pw = Arc::clone(&transport);
        let prewarmed: Vec<(PrewarmSessionMeta, Arc<ShmRegion>, RegisteredDmaRegion)> =
            tokio::task::spawn_blocking(
                move || -> Result<Vec<(PrewarmSessionMeta, Arc<ShmRegion>, RegisteredDmaRegion)>> {
                    let (cnt_bytes, _) = recv_framed_with_fd(sock_pw.as_raw_fd(), 64)?;
                    if cnt_bytes.len() != 4 {
                        return Err(ZulufsError::Codec("bad standby prewarm count".into()));
                    }
                    let prewarm_count =
                        u32::from_le_bytes(cnt_bytes.try_into().expect("4")) as usize;
                    let mut out = Vec::with_capacity(prewarm_count);
                    for _ in 0..prewarm_count {
                        let (meta_bytes, fd_opt) =
                            recv_framed_with_fd(sock_pw.as_raw_fd(), 64 * 1024)?;
                        let meta: PrewarmSessionMeta = zulufs_common::decode_compact(&meta_bytes)?;
                        let fd = fd_opt
                            .ok_or_else(|| ZulufsError::Codec("missing prewarm shm_fd".into()))?;
                        let layout = ShmLayout::compute(
                            meta.ring_config.sq_capacity,
                            meta.ring_config.cq_capacity,
                            meta.ring_config.read_slab_count,
                            meta.ring_config.write_slab_count,
                            meta.ring_config.slab_size,
                        )?;
                        let shm = Arc::new(ShmRegion::from_fd(fd, layout)?);
                        // SAFETY: `shm` (`Arc<ShmRegion>`) stays pinned inside `RegisteredDmaRegion`
                        // until after `ibv_dereg_mr` executes on Drop; fall back cleanly to
                        // `UnregisteredExternalRegion` on `RdmaUnavailable` (`P2-1`).
                        let registered = match unsafe {
                            transport_pw.register_external_dma_region(
                                shm.base_ptr(),
                                shm.len(),
                                Arc::clone(&shm),
                            )
                        } {
                            Ok(reg) => reg,
                            Err(ZulufsError::RdmaUnavailable(reason)) => {
                                tracing::warn!(
                                    shm_bytes = shm.len(),
                                    %reason,
                                    "standby Phase 1 ibv_reg_mr unavailable; falling back to UnregisteredExternalRegion"
                                );
                                // SAFETY: `shm` stays alive for the lifetime of `backing_owner`.
                                let fallback = unsafe {
                                    zulufs_transport::UnregisteredExternalRegion::new(
                                        shm.base_ptr(),
                                        shm.len(),
                                        Arc::clone(&shm) as Arc<dyn std::any::Any + Send + Sync>,
                                    )
                                };
                                RegisteredDmaRegion::new(fallback, false)
                            }
                            Err(err) => return Err(err),
                        };
                        out.push((meta, shm, registered));
                    }
                    Ok(out)
                },
            )
            .await
            .map_err(|e| ZulufsError::Io(std::io::Error::other(e.to_string())))??;
        send_framed_async(standby_sock, b"PREWARM_OK".to_vec(), None).await?;

        // Phase 2 (< 50 ms cutover): Receive `DaemonHandoffSnapshot` and reuse the pre-pinned
        // `(transport, pool)` + pre-registered `/dev/shm` `ibv_mr`s with 0 ms MR pinning!
        let (snap_bytes, _) = recv_framed_async(standby_sock, 16 * 1024 * 1024).await?;
        let snap: DaemonHandoffSnapshot = zulufs_common::decode_compact(&snap_bytes)?;

        let client = match ZulufsClient::connect_adopting_session_with_transport_and_pool(
            client_cfg,
            Arc::clone(&transport),
            pool,
            snap.session_agent,
        )
        .await
        {
            Ok(c) => c,
            Err(err) => {
                let _ = standby_sock.shutdown(std::net::Shutdown::Both);
                return Err(err);
            }
        };
        let vfs = ZulufsVfs::new(Arc::clone(&client), vfs_cfg);
        vfs.handles().import_snapshot(snap.handle_table);
        let bridge = UsrbioClientBridge::new(Arc::clone(&client), bridge_cfg);
        bridge.import_snapshot(snap.usrbio_bridge);

        let daemon = UsrbioDaemon::start_standby(
            daemon_cfg,
            Arc::clone(&bridge) as Arc<dyn UsrbioBackend>,
            Arc::clone(client.router().transport()),
        );
        for (meta, shm, registered) in prewarmed {
            daemon.insert_prewarmed_shm_with_mr(meta, shm, registered);
        }

        // Adopt delta `shm_fd`s + live `HandoffSessionCursor`s + `session_sock_fd`s + paused bound
        // per-Pod `UnixListener` FDs (preserving original `S_IFSOCK` inodes across upgrades without
        // stealing queued kernel-backlog connections before primary listener activation succeeds)!
        let sock_adopt = standby_sock.try_clone()?;
        let d_adopt = Arc::clone(&daemon);
        let handle = tokio::runtime::Handle::current();
        let adopted_res = tokio::task::spawn_blocking(move || -> Result<usize> {
            let _guard = handle.enter();
            let adopted = d_adopt.adopt_handoff_sessions(&sock_adopt)?;
            let _bound = d_adopt.adopt_bound_listeners_paused(&sock_adopt)?;
            Ok(adopted)
        })
        .await
        .map_err(|e| ZulufsError::Io(std::io::Error::other(e.to_string())));
        let adopted = match adopted_res {
            Ok(Ok(n)) => n,
            Ok(Err(err)) | Err(err) => {
                daemon.shutdown_for_handoff().await;
                client.shutdown_for_handoff();
                let _ = standby_sock.shutdown(std::net::Shutdown::Both);
                return Err(err);
            }
        };
        // Pre-clone paused bound listeners BEFORE unlinking/rebinding the primary socket so any
        // bound-listener failure aborts standby without replacing outgoing's live primary inode.
        if let Err(err) = daemon.activate_all_listeners_after_cutover().map(|_| ()) {
            daemon.shutdown_for_handoff().await;
            client.shutdown_for_handoff();
            let _ = send_framed_async(standby_sock, b"CUTOVER_ERR".to_vec(), None).await;
            let _ = standby_sock.shutdown(std::net::Shutdown::Both);
            return Err(err);
        }
        if let Err(err) = send_framed_async(standby_sock, b"CUTOVER_OK".to_vec(), None).await {
            daemon.shutdown_for_handoff().await;
            client.shutdown_for_handoff();
            let _ = standby_sock.shutdown(std::net::Shutdown::Both);
            return Err(err);
        }
        Ok((client, vfs, bridge, daemon, adopted))
    }
}
