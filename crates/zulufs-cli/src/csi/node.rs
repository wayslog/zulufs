//! Kubernetes CSI Node service sharing ONE node-resident `Mount Daemon` (`ADR-0005`, `ADR-0007`).
//!
//! When configured with a node-shared `Mount Daemon` FUSE mountpoint (`CsiNodeConfig`), each:
//! - `NodeStageVolume` ensures `<shared_fuse_mountpoint>/<mount_subpath>` exists and bind-mounts it
//!   onto `staging_target_path`.
//! - `NodePublishVolume` bind-mounts the staged/subpath directory into the Pod's `target_path`
//!   (respecting `readonly`) and injects a daemon-enforced per-Pod bound `usrbio.sock` listener via
//!   `UsrbioDaemon::add_bound_listener` + file bind-mount from a short host-local runtime directory
//!   (avoiding FUSE `mknod(S_IFSOCK)`, RWX Pod socket collisions, and 108-byte `sun_path` limits).
//! - `NodeUnpublishVolume` and `NodeUnstageVolume` cleanly unmount bind-mounts and stop/unlink the
//!   bound `usrbio.sock` listener idempotently (including across CSI process restarts).

use std::collections::{HashMap, HashSet};
use std::fs::OpenOptions;
use std::path::{Component, Path, PathBuf};
use std::sync::Arc;

use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use zulufs_common::{KvNamespaceId, Result, ZulufsError};
use zulufs_usrbio::UsrbioDaemon;

use crate::csi::mounter::{
    MountOps, default_platform_mounter, deterministic_pod_socket_path, normalize_path,
};

/// Filename of the per-Pod `USRBIO Session` socket exposed inside each published Pod volume.
pub const POD_USRBIO_SOCK_FILENAME: &str = "usrbio.sock";

/// Production configuration for [`CsiNodeService`] binding to a node-shared `Mount Daemon` FUSE
/// mountpoint and host-local per-Pod USRBIO socket directory.
#[derive(Debug, Clone)]
pub struct CsiNodeConfig {
    pub node_id: String,
    /// Shared `Mount Daemon` FUSE mountpoint on the worker node (e.g. `/var/lib/zulufs/mnt`).
    pub shared_fuse_mountpoint: PathBuf,
    /// Host-local short runtime directory for per-Pod USRBIO listeners (e.g. `/var/run/zulufs/pods`).
    pub pod_socket_dir: PathBuf,
}

/// Request to stage a volume on a Kubernetes worker node.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct NodeStageVolumeReq {
    pub volume_id: String,
    pub staging_target_path: PathBuf,
    pub mount_subpath: String,
    pub kv_namespace_id: KvNamespaceId,
}

/// Request to publish a staged volume + bound USRBIO socket into a specific Pod.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct NodePublishVolumeReq {
    pub volume_id: String,
    pub pod_uid: String,
    pub target_path: PathBuf,
    pub mount_subpath: String,
    pub kv_namespace_id: KvNamespaceId,
    /// Optional explicit per-Pod USRBIO socket path (defaults to `<target_path>/usrbio.sock`).
    pub pod_usrbio_sock: Option<PathBuf>,
}

/// Active Pod publication record returned by [`CsiNodeService::node_publish_volume`].
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PublishedPodMount {
    pub volume_id: String,
    pub pod_uid: String,
    pub target_path: PathBuf,
    pub pod_usrbio_sock: PathBuf,
    pub mount_subpath: String,
    pub kv_namespace_id: KvNamespaceId,
    /// Backing directory under the node-shared `Mount Daemon` FUSE mountpoint, when bind-mounted.
    #[serde(default)]
    pub source_subpath: Option<PathBuf>,
    /// Host-local socket file bind-mounted onto `pod_usrbio_sock` (when distinct).
    #[serde(default)]
    pub host_usrbio_sock: Option<PathBuf>,
    /// Whether `target_path` was published read-only.
    #[serde(default)]
    pub readonly: bool,
}

/// Request to unpublish a Pod mount and remove its bound USRBIO socket.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct NodeUnpublishVolumeReq {
    pub volume_id: String,
    pub target_path: PathBuf,
}

/// Request to unstage a volume from a worker node.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct NodeUnstageVolumeReq {
    pub volume_id: String,
    pub staging_target_path: PathBuf,
}

struct BindMountContext {
    shared_fuse_mountpoint: PathBuf,
    pod_socket_dir: PathBuf,
    mounter: Arc<dyn MountOps>,
}

/// Validates that `mount_subpath` is a non-empty relative path without parent traversal (`..`),
/// current-dir (`.`), leading `/`, or NUL bytes.
pub fn validate_mount_subpath(subpath: &str) -> Result<PathBuf> {
    if subpath.is_empty() || subpath.contains('\0') {
        return Err(ZulufsError::InvalidArgument(
            "mount_subpath must be non-empty and must not contain NUL bytes".into(),
        ));
    }
    let path = Path::new(subpath);
    if path.is_absolute() {
        return Err(ZulufsError::PermissionDenied(format!(
            "invalid mount_subpath '{subpath}': must be relative"
        )));
    }
    let mut clean = PathBuf::new();
    for comp in path.components() {
        match comp {
            Component::Normal(seg) => clean.push(seg),
            Component::ParentDir => {
                return Err(ZulufsError::PermissionDenied(format!(
                    "invalid mount_subpath '{subpath}' with parent traversal"
                )));
            }
            Component::CurDir | Component::RootDir | Component::Prefix(_) => {
                return Err(ZulufsError::InvalidArgument(format!(
                    "invalid mount_subpath '{subpath}'"
                )));
            }
        }
    }
    if clean.as_os_str().is_empty() {
        return Err(ZulufsError::InvalidArgument(format!(
            "invalid mount_subpath '{subpath}'"
        )));
    }
    Ok(clean)
}

fn ensure_real_directory(path: &Path) -> Result<()> {
    match std::fs::symlink_metadata(path) {
        Ok(meta) => {
            if meta.file_type().is_symlink() {
                return Err(ZulufsError::PermissionDenied(format!(
                    "refusing symlink at volume subpath {}",
                    path.display()
                )));
            }
            if !meta.is_dir() {
                return Err(ZulufsError::NotADirectory(format!(
                    "volume subpath {} is not a directory",
                    path.display()
                )));
            }
            Ok(())
        }
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
            std::fs::create_dir_all(path)?;
            Ok(())
        }
        Err(err) => Err(ZulufsError::Io(err)),
    }
}

fn ensure_placeholder_file(path: &Path) -> Result<()> {
    match std::fs::symlink_metadata(path) {
        Ok(meta) => {
            if meta.file_type().is_symlink() {
                return Err(ZulufsError::PermissionDenied(format!(
                    "refusing to bind-mount usrbio.sock onto symlink {}",
                    path.display()
                )));
            }
            if meta.is_dir() {
                return Err(ZulufsError::InvalidArgument(format!(
                    "cannot bind-mount usrbio.sock onto existing directory {}",
                    path.display()
                )));
            }
            Ok(())
        }
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
            match OpenOptions::new().write(true).create_new(true).open(path) {
                Ok(_) => Ok(()),
                Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => Ok(()),
                Err(e) => Err(ZulufsError::Io(e)),
            }
        }
        Err(err) => Err(ZulufsError::Io(err)),
    }
}

fn ensure_shared_fuse_mounted(ctx: &BindMountContext) -> Result<()> {
    if !ctx.mounter.is_mountpoint(&ctx.shared_fuse_mountpoint)? {
        return Err(ZulufsError::TransportClosed(format!(
            "shared Mount Daemon FUSE mountpoint {} is not mounted",
            ctx.shared_fuse_mountpoint.display()
        )));
    }
    Ok(())
}

struct NodeInFlightGuard<'a> {
    set: &'a Mutex<HashSet<PathBuf>>,
    key: PathBuf,
}

impl Drop for NodeInFlightGuard<'_> {
    fn drop(&mut self) {
        self.set.lock().remove(&self.key);
    }
}

/// Node-resident CSI NodePlugin backed by ONE shared [`UsrbioDaemon`] and (in production mode)
/// one node-shared `Mount Daemon` FUSE mountpoint.
pub struct CsiNodeService {
    node_id: String,
    daemon: Arc<UsrbioDaemon>,
    bind_ctx: Option<BindMountContext>,
    staged: Mutex<HashMap<String, NodeStageVolumeReq>>,
    published: Mutex<HashMap<PathBuf, PublishedPodMount>>,
    in_flight_paths: Mutex<HashSet<PathBuf>>,
}

impl CsiNodeService {
    /// Creates a lightweight USRBIO-only `CsiNodeService` (without host FUSE bind-mounting).
    /// Production deployments should use [`Self::new_with_platform_mounter`] or [`Self::with_mounter`].
    pub fn new(node_id: impl Into<String>, daemon: Arc<UsrbioDaemon>) -> Self {
        Self {
            node_id: node_id.into(),
            daemon,
            bind_ctx: None,
            staged: Mutex::new(HashMap::new()),
            published: Mutex::new(HashMap::new()),
            in_flight_paths: Mutex::new(HashSet::new()),
        }
    }

    /// Creates a production `CsiNodeService` backed by the platform [`MountOps`]
    /// (`LinuxMounter` on Linux) and the node-shared `Mount Daemon` FUSE mountpoint.
    pub fn new_with_platform_mounter(config: CsiNodeConfig, daemon: Arc<UsrbioDaemon>) -> Self {
        Self::with_mounter(config, daemon, default_platform_mounter())
    }

    /// Creates a `CsiNodeService` with an explicit [`CsiNodeConfig`] and [`MountOps`] backend.
    pub fn with_mounter(
        config: CsiNodeConfig,
        daemon: Arc<UsrbioDaemon>,
        mounter: Arc<dyn MountOps>,
    ) -> Self {
        Self {
            node_id: config.node_id,
            daemon,
            bind_ctx: Some(BindMountContext {
                shared_fuse_mountpoint: normalize_path(&config.shared_fuse_mountpoint),
                pod_socket_dir: config.pod_socket_dir,
                mounter,
            }),
            staged: Mutex::new(HashMap::new()),
            published: Mutex::new(HashMap::new()),
            in_flight_paths: Mutex::new(HashSet::new()),
        }
    }

    fn acquire_in_flight(&self, path: &Path) -> Result<NodeInFlightGuard<'_>> {
        let key = normalize_path(path);
        let mut guard = self.in_flight_paths.lock();
        if !guard.insert(key.clone()) {
            return Err(ZulufsError::Busy(format!(
                "another CSI node operation is already in progress for {}",
                key.display()
            )));
        }
        Ok(NodeInFlightGuard {
            set: &self.in_flight_paths,
            key,
        })
    }

    pub fn node_id(&self) -> &str {
        &self.node_id
    }

    pub fn shared_fuse_mountpoint(&self) -> Option<&Path> {
        self.bind_ctx
            .as_ref()
            .map(|c| c.shared_fuse_mountpoint.as_path())
    }

    pub fn pod_socket_dir(&self) -> Option<&Path> {
        self.bind_ctx.as_ref().map(|c| c.pod_socket_dir.as_path())
    }

    /// Ensures the tenant subpath exists under the shared `Mount Daemon` FUSE mountpoint and
    /// bind-mounts it onto `staging_target_path` (idempotent).
    pub fn node_stage_volume(&self, mut req: NodeStageVolumeReq) -> Result<()> {
        if req.volume_id.is_empty() {
            return Err(ZulufsError::InvalidArgument(
                "volume_id must not be empty".into(),
            ));
        }
        if req.staging_target_path.as_os_str().is_empty() {
            return Err(ZulufsError::InvalidArgument(
                "staging_target_path must not be empty".into(),
            ));
        }
        req.staging_target_path = normalize_path(&req.staging_target_path);
        let _in_flight = self.acquire_in_flight(&req.staging_target_path)?;
        let clean_subpath = validate_mount_subpath(&req.mount_subpath)?;

        if let Some(ctx) = &self.bind_ctx {
            ensure_shared_fuse_mounted(ctx)?;
            let source_subpath = ctx.shared_fuse_mountpoint.join(&clean_subpath);
            ensure_real_directory(&source_subpath)?;
            std::fs::create_dir_all(&req.staging_target_path)?;
            ctx.mounter
                .bind_mount(&source_subpath, &req.staging_target_path, false)?;
        } else {
            std::fs::create_dir_all(&req.staging_target_path)?;
        }

        self.staged.lock().insert(req.volume_id.clone(), req);
        Ok(())
    }

    /// Unmounts `staging_target_path` and removes the empty staging directory (idempotent, including
    /// across CSI Node restarts).
    pub fn node_unstage_volume(&self, req: NodeUnstageVolumeReq) -> Result<()> {
        if req.volume_id.is_empty() {
            return Err(ZulufsError::InvalidArgument(
                "volume_id must not be empty".into(),
            ));
        }
        if req.staging_target_path.as_os_str().is_empty() {
            return Err(ZulufsError::InvalidArgument(
                "staging_target_path must not be empty".into(),
            ));
        }
        let staging_path = normalize_path(&req.staging_target_path);
        let _in_flight = self.acquire_in_flight(&staging_path)?;

        self.staged.lock().remove(&req.volume_id);
        if let Some(ctx) = &self.bind_ctx {
            ctx.mounter.unmount(&staging_path)?;
        }
        let _ = std::fs::remove_dir(&staging_path);
        Ok(())
    }

    /// Publishes a volume to a Pod (read-write, without explicit staging path override) and
    /// registers a daemon-enforced per-Pod bound USRBIO listener (`ADR-0005`).
    pub fn node_publish_volume(&self, req: NodePublishVolumeReq) -> Result<PublishedPodMount> {
        self.node_publish_volume_with_options(req, None, false)
    }

    /// Publishes a volume to a Pod with optional `staging_target_path` and `readonly` flag:
    /// 1. Verifies the node-shared `Mount Daemon` FUSE mountpoint is actively mounted and ensures
    ///    `<shared_fuse_mountpoint>/<mount_subpath>` exists.
    /// 2. Bind-mounts the staged/subpath directory onto `req.target_path` (remounting read-only if
    ///    `readonly` is `true`).
    /// 3. Injects the daemon-enforced bound `usrbio.sock` listener (`enforced_mount_subpath` +
    ///    `enforced_kv_namespace_id`, `ADR-0005`) via a host-local socket file bind-mounted onto
    ///    `<target_path>/usrbio.sock` (or directly at `req.pod_usrbio_sock` when overridden).
    pub fn node_publish_volume_with_options(
        &self,
        mut req: NodePublishVolumeReq,
        staging_target_path: Option<PathBuf>,
        readonly: bool,
    ) -> Result<PublishedPodMount> {
        if req.volume_id.is_empty() {
            return Err(ZulufsError::InvalidArgument(
                "volume_id must not be empty".into(),
            ));
        }
        if req.target_path.as_os_str().is_empty() {
            return Err(ZulufsError::InvalidArgument(
                "target_path must not be empty".into(),
            ));
        }
        req.target_path = normalize_path(&req.target_path);
        let _in_flight = self.acquire_in_flight(&req.target_path)?;

        if let Some(existing) = self.published.lock().get(&req.target_path).cloned() {
            if existing.volume_id != req.volume_id || existing.readonly != readonly {
                return Err(ZulufsError::AlreadyExists(format!(
                    "target_path {} already published with conflicting volume or readonly flag",
                    req.target_path.display()
                )));
            }
            return Ok(existing);
        }
        let clean_subpath = validate_mount_subpath(&req.mount_subpath)?;

        let rec = if let Some(ctx) = &self.bind_ctx {
            ensure_shared_fuse_mounted(ctx)?;
            let source_subpath = ctx.shared_fuse_mountpoint.join(&clean_subpath);
            ensure_real_directory(&source_subpath)?;

            let candidate_stage = staging_target_path.map(|p| normalize_path(&p)).or_else(|| {
                self.staged
                    .lock()
                    .get(&req.volume_id)
                    .map(|s| s.staging_target_path.clone())
            });
            let mount_source = match candidate_stage {
                Some(ref stage) if ctx.mounter.is_mountpoint(stage)? => stage.clone(),
                _ => source_subpath.clone(),
            };

            let target_was_mounted = ctx.mounter.is_mountpoint(&req.target_path)?;
            if !target_was_mounted {
                std::fs::create_dir_all(&req.target_path)?;
            }

            let rollback_target = |ctx: &BindMountContext, path: &Path| {
                if !target_was_mounted {
                    let _ = ctx.mounter.unmount(path);
                }
            };

            let (pod_usrbio_sock, host_usrbio_sock) =
                if let Some(explicit_sock) = req.pod_usrbio_sock {
                    ctx.mounter
                        .bind_mount(&mount_source, &req.target_path, readonly)?;
                    if let Err(err) = self.daemon.add_bound_listener(
                        explicit_sock.clone(),
                        req.mount_subpath.clone(),
                        req.kv_namespace_id,
                    ) {
                        rollback_target(ctx, &req.target_path);
                        return Err(err);
                    }
                    (explicit_sock, None)
                } else {
                    let host_sock =
                        deterministic_pod_socket_path(&ctx.pod_socket_dir, &req.target_path);
                    let target_sock = req.target_path.join(POD_USRBIO_SOCK_FILENAME);

                    // If recovering after a CSI plugin restart, unmount any stale file bind-mount on
                    // `target_sock` before validating the placeholder and re-binding `host_sock`.
                    if target_was_mounted && ctx.mounter.is_mountpoint(&target_sock)? {
                        ctx.mounter.unmount(&target_sock)?;
                    }

                    // Create/validate the 0-byte regular placeholder inside the backing subpath
                    // BEFORE bind-mounting `target_path` (which may be remounted `MS_RDONLY`).
                    ensure_placeholder_file(&source_subpath.join(POD_USRBIO_SOCK_FILENAME))?;
                    ctx.mounter
                        .bind_mount(&mount_source, &req.target_path, readonly)?;

                    if let Err(err) = std::fs::create_dir_all(&ctx.pod_socket_dir) {
                        rollback_target(ctx, &req.target_path);
                        return Err(ZulufsError::Io(err));
                    }

                    if let Err(err) = self.daemon.add_bound_listener(
                        host_sock.clone(),
                        req.mount_subpath.clone(),
                        req.kv_namespace_id,
                    ) {
                        rollback_target(ctx, &req.target_path);
                        return Err(err);
                    }

                    // On real Linux FUSE bind-mounts, `target_sock` already reflects the placeholder
                    // created in `source_subpath`; on non-kernel test mounters where `target_path` is a
                    // distinct local directory, ensure the placeholder exists at `target_sock` too.
                    if let Err(err) = ensure_placeholder_file(&target_sock) {
                        self.daemon.remove_bound_listener(&host_sock);
                        rollback_target(ctx, &req.target_path);
                        return Err(err);
                    }

                    if let Err(err) = ctx.mounter.bind_mount(&host_sock, &target_sock, false) {
                        self.daemon.remove_bound_listener(&host_sock);
                        rollback_target(ctx, &req.target_path);
                        return Err(err);
                    }

                    (target_sock, Some(host_sock))
                };

            PublishedPodMount {
                volume_id: req.volume_id,
                pod_uid: req.pod_uid,
                target_path: req.target_path.clone(),
                pod_usrbio_sock,
                mount_subpath: req.mount_subpath,
                kv_namespace_id: req.kv_namespace_id,
                source_subpath: Some(source_subpath),
                host_usrbio_sock,
                readonly,
            }
        } else {
            std::fs::create_dir_all(&req.target_path)?;
            let pod_usrbio_sock = req
                .pod_usrbio_sock
                .unwrap_or_else(|| req.target_path.join(POD_USRBIO_SOCK_FILENAME));

            self.daemon.add_bound_listener(
                pod_usrbio_sock.clone(),
                req.mount_subpath.clone(),
                req.kv_namespace_id,
            )?;

            PublishedPodMount {
                volume_id: req.volume_id,
                pod_uid: req.pod_uid,
                target_path: req.target_path.clone(),
                pod_usrbio_sock,
                mount_subpath: req.mount_subpath,
                kv_namespace_id: req.kv_namespace_id,
                source_subpath: None,
                host_usrbio_sock: None,
                readonly,
            }
        };

        self.published.lock().insert(req.target_path, rec.clone());
        Ok(rec)
    }

    /// Unpublishes a Pod mount, cleanly unmounts both the `usrbio.sock` file bind-mount and the
    /// volume directory bind-mount, and stops/unlinks the bound USRBIO listener (idempotent,
    /// including across CSI Node restarts).
    pub fn node_unpublish_volume(&self, req: NodeUnpublishVolumeReq) -> Result<()> {
        if req.volume_id.is_empty() {
            return Err(ZulufsError::InvalidArgument(
                "volume_id must not be empty".into(),
            ));
        }
        if req.target_path.as_os_str().is_empty() {
            return Err(ZulufsError::InvalidArgument(
                "target_path must not be empty".into(),
            ));
        }
        let target_path = normalize_path(&req.target_path);
        let _in_flight = self.acquire_in_flight(&target_path)?;

        let rec = self.published.lock().remove(&target_path);

        if let Some(ctx) = &self.bind_ctx {
            let (target_sock_mount, host_sock) = match rec {
                Some(r) => match r.host_usrbio_sock {
                    Some(host) => (Some(r.pod_usrbio_sock), host),
                    None => (None, r.pod_usrbio_sock),
                },
                None => (
                    Some(target_path.join(POD_USRBIO_SOCK_FILENAME)),
                    deterministic_pod_socket_path(&ctx.pod_socket_dir, &target_path),
                ),
            };

            if let Some(ts) = target_sock_mount {
                ctx.mounter.unmount(&ts)?;
            }
            self.daemon.remove_bound_listener(&host_sock);
            ctx.mounter.unmount(&target_path)?;
            let _ = std::fs::remove_dir(&target_path);
        } else if let Some(r) = rec {
            self.daemon.remove_bound_listener(&r.pod_usrbio_sock);
        } else {
            self.daemon
                .remove_bound_listener(&target_path.join(POD_USRBIO_SOCK_FILENAME));
        }

        Ok(())
    }

    pub fn published_count(&self) -> usize {
        self.published.lock().len()
    }

    pub fn staged_count(&self) -> usize {
        self.staged.lock().len()
    }
}
