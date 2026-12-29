//! Local UNIX control channel connecting `zulufs-csi node` to `zulufs-mount`'s single
//! node-resident [`UsrbioDaemon`] (`ADR-0004`, `ADR-0005`, `ADR-0006`, `ADR-0007`).
//!
//! By routing per-Pod bound USRBIO listener registration (`AddBoundListener` /
//! `RemoveBoundListener`) into `zulufs-mount`'s single `UsrbioDaemon`, every worker node keeps:
//! - ONE `ZulufsClient` and ONE `ClientSessionLease` (`ADR-0006`);
//! - Shared `FUSE <-> USRBIO` `CoherenceBus` invalidations (`ADR-0004`);
//! - Seamless `< 50 ms` `SIGHUP` hot-upgrade handoff of all per-Pod bound listeners (`ADR-0007`).

use std::io::{BufRead, BufReader, ErrorKind, Read, Write};
use std::os::unix::fs::PermissionsExt;
use std::os::unix::net::UnixStream as StdUnixStream;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};

use serde::{Deserialize, Serialize};
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader as TokioBufReader};
use tokio::net::UnixListener;
use tokio::sync::{RwLock, watch};
use tokio::task::JoinHandle;
use zulufs_common::{KvNamespaceId, Result, ZulufsError};
use zulufs_usrbio::UsrbioDaemon;

use crate::csi::node::{validate_clean_absolute_path, validate_mount_subpath};

const MAX_CONTROL_LINE_BYTES: usize = 64 * 1024;
const SERVER_CONN_IO_TIMEOUT: Duration = Duration::from_secs(5);
const CLIENT_RETRY_INTERVAL: Duration = Duration::from_millis(25);

/// Abstraction for registering and removing daemon-enforced per-Pod bound USRBIO listeners
/// (`ADR-0005`), implemented both in-process by `Arc<UsrbioDaemon>` and out-of-process by
/// [`MountControlClient`] over `zulufs-mount --csi-ctl-sock`.
pub trait BoundListenerRegistrar: Send + Sync {
    /// Registers a per-Pod bound UNIX listener enforcing `enforced_mount_subpath`,
    /// `enforced_kv_namespace_id`, and `enforced_readonly`.
    fn add_bound_listener_with_readonly(
        &self,
        sock_path: PathBuf,
        enforced_mount_subpath: String,
        enforced_kv_namespace_id: KvNamespaceId,
        enforced_readonly: bool,
    ) -> Result<()>;

    /// Stops and unlinks a per-Pod bound listener. Returns `Ok(true)` if an active listener was
    /// removed, or `Ok(false)` if none was registered.
    fn remove_bound_listener(&self, sock_path: &Path) -> Result<bool>;
}

impl BoundListenerRegistrar for Arc<UsrbioDaemon> {
    fn add_bound_listener_with_readonly(
        &self,
        sock_path: PathBuf,
        enforced_mount_subpath: String,
        enforced_kv_namespace_id: KvNamespaceId,
        enforced_readonly: bool,
    ) -> Result<()> {
        UsrbioDaemon::add_bound_listener_with_readonly(
            self,
            sock_path,
            enforced_mount_subpath,
            enforced_kv_namespace_id,
            enforced_readonly,
        )
    }

    fn remove_bound_listener(&self, sock_path: &Path) -> Result<bool> {
        Ok(UsrbioDaemon::remove_bound_listener(self, sock_path))
    }
}

/// JSON-line control request sent from `zulufs-csi node` to `zulufs-mount --csi-ctl-sock`.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case")]
pub enum MountControlRequest {
    AddBoundListener {
        sock_path: PathBuf,
        mount_subpath: String,
        kv_namespace_id: KvNamespaceId,
        readonly: bool,
    },
    RemoveBoundListener {
        sock_path: PathBuf,
    },
}

/// JSON-line control response returned by `zulufs-mount --csi-ctl-sock`.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "status", rename_all = "snake_case")]
pub enum MountControlResponse {
    Ok {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        removed: Option<bool>,
    },
    Err {
        code: String,
        message: String,
    },
}

fn error_code_and_message(err: &ZulufsError) -> (&'static str, String) {
    match err {
        ZulufsError::InvalidArgument(m) => ("invalid_argument", m.clone()),
        ZulufsError::PermissionDenied(m) => ("permission_denied", m.clone()),
        ZulufsError::AlreadyExists(m) => ("already_exists", m.clone()),
        ZulufsError::EntryNotFound(m) => ("not_found", m.clone()),
        ZulufsError::Busy(m) => ("busy", m.clone()),
        ZulufsError::TransportClosed(m) => ("transport_closed", m.clone()),
        ZulufsError::UnsupportedOperation(m) => ("unsupported", m.clone()),
        ZulufsError::Io(e) => ("io", e.to_string()),
        other => ("internal", other.to_string()),
    }
}

fn response_err_to_zulufs(code: &str, message: String) -> ZulufsError {
    match code {
        "invalid_argument" => ZulufsError::InvalidArgument(message),
        "permission_denied" => ZulufsError::PermissionDenied(message),
        "already_exists" => ZulufsError::AlreadyExists(message),
        "not_found" => ZulufsError::EntryNotFound(message),
        "busy" => ZulufsError::Busy(message),
        "transport_closed" => ZulufsError::TransportClosed(message),
        "unsupported" => ZulufsError::UnsupportedOperation(message),
        "io" => ZulufsError::Io(std::io::Error::other(message)),
        _ => ZulufsError::Io(std::io::Error::other(message)),
    }
}

/// Control socket server hosted inside `zulufs-mount` when `--csi-ctl-sock` is enabled.
///
/// Activated after cutover alongside [`UsrbioDaemon::activate_listeners_after_cutover`] so
/// `SIGHUP` standby upgrades take over control traffic without dropping or splitting bound
/// listeners.
pub struct MountControlServer {
    sock_path: PathBuf,
    shutdown_tx: watch::Sender<bool>,
    accept_task: Option<JoinHandle<()>>,
    in_flight: Arc<RwLock<()>>,
}

impl MountControlServer {
    /// Binds `sock_path` (`0o600`) and spawns the control accept loop servicing `daemon`.
    pub fn start(sock_path: PathBuf, daemon: Arc<UsrbioDaemon>) -> Result<Self> {
        if sock_path.as_os_str().is_empty() {
            return Err(ZulufsError::InvalidArgument(
                "mount control socket path must not be empty".into(),
            ));
        }
        if let Some(parent) = sock_path.parent()
            && !parent.as_os_str().is_empty()
        {
            std::fs::create_dir_all(parent)?;
        }
        let _ = std::fs::remove_file(&sock_path);
        let listener = UnixListener::bind(&sock_path)?;
        if let Err(err) =
            std::fs::set_permissions(&sock_path, std::fs::Permissions::from_mode(0o600))
        {
            let _ = std::fs::remove_file(&sock_path);
            return Err(ZulufsError::Io(err));
        }

        let (shutdown_tx, mut shutdown_rx) = watch::channel(false);
        let in_flight = Arc::new(RwLock::new(()));
        let in_flight_bg = Arc::clone(&in_flight);
        let accept_task = tokio::spawn(async move {
            loop {
                tokio::select! {
                    _ = async { let _ = shutdown_rx.wait_for(|&sd| sd).await; } => break,
                    res = listener.accept() => {
                        match res {
                            Ok((stream, _addr)) => {
                                let d = Arc::clone(&daemon);
                                // Acquire the owned read guard BEFORE spawning so `stop_without_unlink`
                                // and `shutdown` strictly wait for EVERY accepted connection even if
                                // shutdown fires before the spawned task is first polled.
                                let guard = Arc::clone(&in_flight_bg).read_owned().await;
                                tokio::spawn(async move {
                                    let _guard = guard;
                                    let _ = tokio::time::timeout(
                                        SERVER_CONN_IO_TIMEOUT,
                                        handle_control_conn(stream, d),
                                    )
                                    .await;
                                });
                            }
                            Err(err) => {
                                tracing::warn!(error = %err, "zulufs-mount CSI control accept failed");
                                tokio::time::sleep(Duration::from_millis(10)).await;
                            }
                        }
                    }
                }
            }
        });

        Ok(Self {
            sock_path,
            shutdown_tx,
            accept_task: Some(accept_task),
            in_flight,
        })
    }

    /// Stops accepting new control requests and drains in-flight requests WITHOUT unlinking the
    /// socket path (used immediately before `SIGHUP` handoff so standby can seamlessly bind it).
    pub async fn stop_without_unlink(mut self) {
        let _ = self.shutdown_tx.send(true);
        if let Some(task) = self.accept_task.take() {
            let _ = task.await;
        }
        let _drain = self.in_flight.write().await;
    }

    /// Stops the control server, drains in-flight requests, and removes `sock_path`.
    pub async fn shutdown(mut self) {
        let _ = self.shutdown_tx.send(true);
        if let Some(task) = self.accept_task.take() {
            let _ = task.await;
        }
        let _drain = self.in_flight.write().await;
        let _ = std::fs::remove_file(&self.sock_path);
    }
}

impl Drop for MountControlServer {
    fn drop(&mut self) {
        let _ = self.shutdown_tx.send(true);
        if let Some(task) = self.accept_task.take() {
            task.abort();
        }
    }
}

async fn handle_control_conn(
    stream: tokio::net::UnixStream,
    daemon: Arc<UsrbioDaemon>,
) -> std::io::Result<()> {
    // SAFETY: `geteuid` is a thread-safe libc query with no preconditions.
    let daemon_euid = unsafe { libc::geteuid() };
    let cred = stream.peer_cred()?;
    if cred.uid() != daemon_euid && cred.uid() != 0 {
        tracing::warn!(
            peer_uid = cred.uid(),
            daemon_euid,
            "rejected unauthorized CSI control socket connection"
        );
        return Ok(());
    }
    let (read_half, mut write_half) = stream.into_split();
    let mut reader = TokioBufReader::new(read_half.take((MAX_CONTROL_LINE_BYTES + 1) as u64));
    let mut line = String::new();
    let n = reader.read_line(&mut line).await?;
    if n == 0 {
        return Ok(());
    }
    let resp = if line.len() > MAX_CONTROL_LINE_BYTES {
        MountControlResponse::Err {
            code: "invalid_argument".into(),
            message: "control request exceeds maximum frame size".into(),
        }
    } else {
        match serde_json::from_str::<MountControlRequest>(line.trim_end()) {
            Ok(MountControlRequest::AddBoundListener {
                sock_path,
                mount_subpath,
                kv_namespace_id,
                readonly,
            }) => {
                let res =
                    validate_clean_absolute_path(&sock_path, "sock_path").and_then(|clean_sock| {
                        let _ = validate_mount_subpath(&mount_subpath)?;
                        if kv_namespace_id.0 == 0 {
                            return Err(ZulufsError::InvalidArgument(
                                "kv_namespace_id must be non-zero".into(),
                            ));
                        }
                        daemon.add_bound_listener_with_readonly(
                            clean_sock,
                            mount_subpath,
                            kv_namespace_id,
                            readonly,
                        )
                    });
                match res {
                    Ok(()) => MountControlResponse::Ok { removed: None },
                    Err(err) => {
                        let (code, message) = error_code_and_message(&err);
                        MountControlResponse::Err {
                            code: code.into(),
                            message,
                        }
                    }
                }
            }
            Ok(MountControlRequest::RemoveBoundListener { sock_path }) => {
                match validate_clean_absolute_path(&sock_path, "sock_path") {
                    Ok(clean_sock) => {
                        let removed = UsrbioDaemon::remove_bound_listener(&daemon, &clean_sock);
                        MountControlResponse::Ok {
                            removed: Some(removed),
                        }
                    }
                    Err(err) => {
                        let (code, message) = error_code_and_message(&err);
                        MountControlResponse::Err {
                            code: code.into(),
                            message,
                        }
                    }
                }
            }
            Err(err) => MountControlResponse::Err {
                code: "invalid_argument".into(),
                message: format!("malformed control request: {err}"),
            },
        }
    };
    let mut encoded = serde_json::to_vec(&resp).unwrap_or_else(|_| {
        br#"{"status":"err","code":"internal","message":"encode failed"}"#.to_vec()
    });
    encoded.push(b'\n');
    write_half.write_all(&encoded).await?;
    write_half.flush().await?;
    Ok(())
}

/// Blocking UNIX client used by `zulufs-csi node --mount-ctl-sock` to register/remove bound
/// per-Pod USRBIO listeners inside `zulufs-mount`'s single [`UsrbioDaemon`].
///
/// Retries transient `ENOENT` / `ECONNREFUSED` errors across startup ordering and `< 50 ms`
/// `SIGHUP` hot-upgrade cutovers.
#[derive(Debug, Clone)]
pub struct MountControlClient {
    ctl_sock: PathBuf,
    add_retry_window: Duration,
    remove_retry_window: Duration,
    io_timeout: Duration,
}

impl MountControlClient {
    pub fn new(ctl_sock: PathBuf) -> Self {
        Self {
            ctl_sock,
            add_retry_window: Duration::from_secs(5),
            // Must exceed `zulufs-mount`'s 1 s SIGHUP drain window so `RemoveBoundListener`
            // never prematurely assumes a crash during a planned live upgrade.
            remove_retry_window: Duration::from_secs(2),
            io_timeout: Duration::from_secs(5),
        }
    }

    pub fn with_timeouts(
        ctl_sock: PathBuf,
        add_retry_window: Duration,
        remove_retry_window: Duration,
        io_timeout: Duration,
    ) -> Self {
        Self {
            ctl_sock,
            add_retry_window,
            remove_retry_window,
            io_timeout,
        }
    }

    pub fn ctl_sock(&self) -> &Path {
        &self.ctl_sock
    }

    fn is_transient_connect_err(err: &std::io::Error) -> bool {
        matches!(
            err.kind(),
            ErrorKind::NotFound
                | ErrorKind::ConnectionRefused
                | ErrorKind::ConnectionReset
                | ErrorKind::BrokenPipe
                | ErrorKind::WouldBlock
                | ErrorKind::TimedOut
                | ErrorKind::Interrupted
        )
    }

    fn send_request(
        &self,
        req: &MountControlRequest,
        retry_window: Duration,
    ) -> Result<MountControlResponse> {
        let mut payload = serde_json::to_vec(req).map_err(|e| ZulufsError::Codec(e.to_string()))?;
        payload.push(b'\n');

        let deadline = Instant::now() + retry_window;

        loop {
            let last_err = match StdUnixStream::connect(&self.ctl_sock) {
                Ok(mut stream) => {
                    let _ = stream.set_read_timeout(Some(self.io_timeout));
                    let _ = stream.set_write_timeout(Some(self.io_timeout));
                    match Self::round_trip(&mut stream, &payload) {
                        Ok(resp) => return Ok(resp),
                        Err(err) if Self::is_transient_connect_err(&err) => err,
                        Err(err) => {
                            return Err(ZulufsError::TransportClosed(format!(
                                "zulufs-mount control RPC on {} failed: {err}",
                                self.ctl_sock.display()
                            )));
                        }
                    }
                }
                Err(err) if Self::is_transient_connect_err(&err) => err,
                Err(err) if err.kind() == ErrorKind::PermissionDenied => {
                    return Err(ZulufsError::PermissionDenied(format!(
                        "permission denied connecting zulufs-mount control socket {}: {err}",
                        self.ctl_sock.display()
                    )));
                }
                Err(err) => {
                    return Err(ZulufsError::TransportClosed(format!(
                        "failed to connect zulufs-mount control socket {}: {err}",
                        self.ctl_sock.display()
                    )));
                }
            };

            if Instant::now() >= deadline {
                return Err(ZulufsError::TransportClosed(format!(
                    "zulufs-mount control socket {} unavailable: {last_err}",
                    self.ctl_sock.display()
                )));
            }
            std::thread::sleep(CLIENT_RETRY_INTERVAL);
        }
    }

    fn round_trip(
        stream: &mut StdUnixStream,
        payload: &[u8],
    ) -> std::io::Result<MountControlResponse> {
        stream.write_all(payload)?;
        stream.flush()?;
        let mut reader = BufReader::new(stream.take((MAX_CONTROL_LINE_BYTES + 1) as u64));
        let mut line = String::new();
        let n = reader.read_line(&mut line)?;
        if n == 0 {
            return Err(std::io::Error::new(
                ErrorKind::ConnectionReset,
                "EOF before control response",
            ));
        }
        serde_json::from_str::<MountControlResponse>(line.trim_end())
            .map_err(|e| std::io::Error::new(ErrorKind::InvalidData, e.to_string()))
    }
}

impl BoundListenerRegistrar for MountControlClient {
    fn add_bound_listener_with_readonly(
        &self,
        sock_path: PathBuf,
        enforced_mount_subpath: String,
        enforced_kv_namespace_id: KvNamespaceId,
        enforced_readonly: bool,
    ) -> Result<()> {
        let req = MountControlRequest::AddBoundListener {
            sock_path,
            mount_subpath: enforced_mount_subpath,
            kv_namespace_id: enforced_kv_namespace_id,
            readonly: enforced_readonly,
        };
        match self.send_request(&req, self.add_retry_window)? {
            MountControlResponse::Ok { .. } => Ok(()),
            MountControlResponse::Err { code, message } => {
                Err(response_err_to_zulufs(&code, message))
            }
        }
    }

    fn remove_bound_listener(&self, sock_path: &Path) -> Result<bool> {
        let req = MountControlRequest::RemoveBoundListener {
            sock_path: sock_path.to_path_buf(),
        };
        match self.send_request(&req, self.remove_retry_window) {
            Ok(MountControlResponse::Ok { removed }) => Ok(removed.unwrap_or(false)),
            Ok(MountControlResponse::Err { code, message }) => {
                Err(response_err_to_zulufs(&code, message))
            }
            Err(ZulufsError::TransportClosed(msg)) => {
                // If `zulufs-mount` crashed unexpectedly, no live listener owns `sock_path`.
                // Best-effort unlink the stale socket file so `NodeUnpublishVolume` can finish
                // cleaning up dead Pods without wedging.
                tracing::warn!(
                    sock = %sock_path.display(),
                    error = %msg,
                    "zulufs-mount control socket unreachable during RemoveBoundListener; unlinking stale pod socket locally"
                );
                let _ = std::fs::remove_file(sock_path);
                Ok(false)
            }
            Err(err) => Err(err),
        }
    }
}
