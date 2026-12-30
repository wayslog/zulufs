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
use std::os::unix::fs::PermissionsExt;
use std::path::{Component, Path, PathBuf};
use std::sync::Arc;

use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use zulufs_common::{KvNamespaceId, Result, ZulufsError};
use zulufs_usrbio::UsrbioDaemon;

use crate::csi::ctl::BoundListenerRegistrar;
use crate::csi::mounter::{
    BindMountOptions, MountOps, default_platform_mounter, deterministic_pod_socket_path,
    normalize_path,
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
    /// Per-volume bind-mount flags applied to `target_path`.
    #[serde(default)]
    pub mount_options: BindMountOptions,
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

/// Validates that `path` is a non-empty, clean absolute path without NUL bytes or parent
/// directory traversal (`..`), returning its lexically normalized form.
pub fn validate_clean_absolute_path(path: &Path, field_name: &str) -> Result<PathBuf> {
    if path.as_os_str().is_empty() {
        return Err(ZulufsError::InvalidArgument(format!(
            "{field_name} must be a non-empty absolute path"
        )));
    }
    if path.as_os_str().as_encoded_bytes().contains(&0) {
        return Err(ZulufsError::InvalidArgument(format!(
            "{field_name} must not contain NUL bytes"
        )));
    }
    if !path.is_absolute() {
        return Err(ZulufsError::InvalidArgument(format!(
            "{field_name} must be an absolute path: {}",
            path.display()
        )));
    }
    for comp in path.components() {
        if matches!(comp, Component::ParentDir | Component::Prefix(_)) {
            return Err(ZulufsError::InvalidArgument(format!(
                "{field_name} must not contain parent traversal ('..'): {}",
                path.display()
            )));
        }
    }
    Ok(normalize_path(path))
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

/// Ensures every component of `clean_subpath` under `shared_fuse_mountpoint` is a real directory
/// (rejecting symlinks at ANY intermediate or leaf component) and verifies canonical containment
/// inside `shared_fuse_mountpoint`.
fn ensure_real_subpath_dir(shared_fuse_mountpoint: &Path, clean_subpath: &Path) -> Result<PathBuf> {
    let mut cur = shared_fuse_mountpoint.to_path_buf();
    for comp in clean_subpath.components() {
        let Component::Normal(seg) = comp else {
            return Err(ZulufsError::InvalidArgument(format!(
                "invalid mount_subpath component in {}",
                clean_subpath.display()
            )));
        };
        cur.push(seg);
        match std::fs::symlink_metadata(&cur) {
            Ok(meta) => {
                if meta.file_type().is_symlink() {
                    return Err(ZulufsError::PermissionDenied(format!(
                        "refusing symlink at volume subpath {}",
                        cur.display()
                    )));
                }
                if !meta.is_dir() {
                    return Err(ZulufsError::NotADirectory(format!(
                        "volume subpath {} is not a directory",
                        cur.display()
                    )));
                }
            }
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
                match std::fs::create_dir(&cur) {
                    Ok(()) => {}
                    Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => {
                        let meta = std::fs::symlink_metadata(&cur)?;
                        if meta.file_type().is_symlink() {
                            return Err(ZulufsError::PermissionDenied(format!(
                                "refusing symlink at volume subpath {}",
                                cur.display()
                            )));
                        }
                        if !meta.is_dir() {
                            return Err(ZulufsError::NotADirectory(format!(
                                "volume subpath {} is not a directory",
                                cur.display()
                            )));
                        }
                    }
                    Err(e) => return Err(ZulufsError::Io(e)),
                }
            }
            Err(err) => return Err(ZulufsError::Io(err)),
        }
    }

    let canon_base = shared_fuse_mountpoint.canonicalize()?;
    let canon_cur = cur.canonicalize()?;
    if !canon_cur.starts_with(&canon_base) {
        return Err(ZulufsError::PermissionDenied(format!(
            "volume subpath {} escaped shared FUSE mountpoint {}",
            cur.display(),
            shared_fuse_mountpoint.display()
        )));
    }
    Ok(cur)
}

fn ensure_unmounted_target_dir(path: &Path) -> Result<()> {
    match std::fs::symlink_metadata(path) {
        Ok(meta) => {
            if meta.file_type().is_symlink() {
                return Err(ZulufsError::PermissionDenied(format!(
                    "refusing symlink at target path {}",
                    path.display()
                )));
            }
            if !meta.is_dir() {
                return Err(ZulufsError::NotADirectory(format!(
                    "target path {} is not a directory",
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

fn validate_placeholder_metadata(path: &Path, meta: &std::fs::Metadata) -> Result<()> {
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

fn ensure_placeholder_file(path: &Path) -> Result<()> {
    match std::fs::symlink_metadata(path) {
        Ok(meta) => validate_placeholder_metadata(path, &meta),
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
            match OpenOptions::new().write(true).create_new(true).open(path) {
                Ok(_) => Ok(()),
                Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => {
                    let meta = std::fs::symlink_metadata(path)?;
                    validate_placeholder_metadata(path, &meta)
                }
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
    if ctx.mounter.is_stale_mount(&ctx.shared_fuse_mountpoint) {
        return Err(ZulufsError::TransportClosed(format!(
            "shared Mount Daemon FUSE mountpoint {} is stale (ENOTCONN)",
            ctx.shared_fuse_mountpoint.display()
        )));
    }
    // Probe the mountpoint itself (including `read_dir`, which bypasses kernel `attr_timeout`
    // caching) so a dead/disconnected FUSE mount (`ENOTCONN`) surfaces immediately as
    // `Unavailable` instead of failing later as an unexpected `Internal` I/O error.
    match std::fs::metadata(&ctx.shared_fuse_mountpoint) {
        Ok(meta) if meta.is_dir() => {
            std::fs::read_dir(&ctx.shared_fuse_mountpoint).map_err(|err| {
                ZulufsError::TransportClosed(format!(
                    "shared Mount Daemon FUSE mountpoint {} is inaccessible: {err}",
                    ctx.shared_fuse_mountpoint.display()
                ))
            })?;
            Ok(())
        }
        Ok(_) => Err(ZulufsError::NotADirectory(format!(
            "shared Mount Daemon FUSE mountpoint {} is not a directory",
            ctx.shared_fuse_mountpoint.display()
        ))),
        Err(err) => Err(ZulufsError::TransportClosed(format!(
            "shared Mount Daemon FUSE mountpoint {} is inaccessible: {err}",
            ctx.shared_fuse_mountpoint.display()
        ))),
    }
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

/// Node-resident CSI NodePlugin backed by ONE node-shared `UsrbioDaemon` (either in-process or
/// via [`crate::csi::MountControlClient`]) and (in production mode) one node-shared `Mount Daemon`
/// FUSE mountpoint.
pub struct CsiNodeService {
    node_id: String,
    registrar: Arc<dyn BoundListenerRegistrar>,
    bind_ctx: Option<BindMountContext>,
    staged: Mutex<HashMap<String, StagedVolumeEntry>>,
    published: Mutex<HashMap<PathBuf, PublishedPodMount>>,
    in_flight_paths: Mutex<HashSet<PathBuf>>,
}

#[derive(Debug, Clone)]
struct StagedVolumeEntry {
    req: NodeStageVolumeReq,
    mount_options: BindMountOptions,
}

impl CsiNodeService {
    /// Creates a lightweight USRBIO-only `CsiNodeService` (without host FUSE bind-mounting).
    /// Production deployments should use [`Self::new_with_registrar`] or
    /// [`Self::new_with_platform_mounter`].
    pub fn new(node_id: impl Into<String>, daemon: Arc<UsrbioDaemon>) -> Self {
        Self {
            node_id: node_id.into(),
            registrar: Arc::new(daemon),
            bind_ctx: None,
            staged: Mutex::new(HashMap::new()),
            published: Mutex::new(HashMap::new()),
            in_flight_paths: Mutex::new(HashSet::new()),
        }
    }

    /// Creates a production `CsiNodeService` backed by the platform [`MountOps`]
    /// (`LinuxMounter` on Linux) and an in-process [`UsrbioDaemon`].
    pub fn new_with_platform_mounter(config: CsiNodeConfig, daemon: Arc<UsrbioDaemon>) -> Self {
        Self::with_mounter(config, daemon, default_platform_mounter())
    }

    /// Creates a production `CsiNodeService` backed by the platform [`MountOps`] and a
    /// [`BoundListenerRegistrar`] (typically [`crate::csi::MountControlClient`] talking to
    /// `zulufs-mount --csi-ctl-sock`).
    pub fn new_with_registrar(
        config: CsiNodeConfig,
        registrar: Arc<dyn BoundListenerRegistrar>,
    ) -> Self {
        Self::with_registrar_and_mounter(config, registrar, default_platform_mounter())
    }

    /// Creates a `CsiNodeService` with an explicit [`CsiNodeConfig`], in-process [`UsrbioDaemon`],
    /// and [`MountOps`] backend.
    pub fn with_mounter(
        config: CsiNodeConfig,
        daemon: Arc<UsrbioDaemon>,
        mounter: Arc<dyn MountOps>,
    ) -> Self {
        Self::with_registrar_and_mounter(config, Arc::new(daemon), mounter)
    }

    /// Creates a `CsiNodeService` with an explicit [`CsiNodeConfig`], [`BoundListenerRegistrar`],
    /// and [`MountOps`] backend.
    pub fn with_registrar_and_mounter(
        config: CsiNodeConfig,
        registrar: Arc<dyn BoundListenerRegistrar>,
        mounter: Arc<dyn MountOps>,
    ) -> Self {
        Self {
            node_id: config.node_id,
            registrar,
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
    /// bind-mounts it onto `staging_target_path` as `MS_SLAVE` (idempotent).
    pub fn node_stage_volume(&self, req: NodeStageVolumeReq) -> Result<()> {
        self.node_stage_volume_with_options(req, BindMountOptions::default())
    }

    /// Ensures the tenant subpath exists under the shared `Mount Daemon` FUSE mountpoint and
    /// bind-mounts it onto `staging_target_path` as `MS_SLAVE` with requested `mount_options`
    /// (idempotent).
    pub fn node_stage_volume_with_options(
        &self,
        mut req: NodeStageVolumeReq,
        mount_options: BindMountOptions,
    ) -> Result<()> {
        if req.volume_id.is_empty() {
            return Err(ZulufsError::InvalidArgument(
                "volume_id must not be empty".into(),
            ));
        }
        req.staging_target_path =
            validate_clean_absolute_path(&req.staging_target_path, "staging_target_path")?;
        let _in_flight = self.acquire_in_flight(&req.staging_target_path)?;
        let clean_subpath = validate_mount_subpath(&req.mount_subpath)?;

        {
            let staged = self.staged.lock();
            if let Some(existing) = staged.get(&req.volume_id)
                && (existing.req.staging_target_path != req.staging_target_path
                    || existing.req.mount_subpath != req.mount_subpath
                    || existing.req.kv_namespace_id != req.kv_namespace_id
                    || existing.mount_options != mount_options)
            {
                return Err(ZulufsError::AlreadyExists(format!(
                    "volume '{}' is already staged at {} with conflicting path, volume context, or mount options",
                    req.volume_id,
                    existing.req.staging_target_path.display()
                )));
            }
            if let Some(other) = staged.values().find(|e| {
                e.req.staging_target_path == req.staging_target_path
                    && e.req.volume_id != req.volume_id
            }) {
                return Err(ZulufsError::AlreadyExists(format!(
                    "staging_target_path {} is already staged for volume '{}'",
                    req.staging_target_path.display(),
                    other.req.volume_id
                )));
            }
        }

        let mut stage_was_mounted = false;
        if let Some(ctx) = &self.bind_ctx {
            ensure_shared_fuse_mounted(ctx)?;
            let source_subpath =
                ensure_real_subpath_dir(&ctx.shared_fuse_mountpoint, &clean_subpath)?;
            stage_was_mounted = ctx.mounter.is_mountpoint(&req.staging_target_path)?;
            if stage_was_mounted && ctx.mounter.is_stale_mount(&req.staging_target_path) {
                // Self-heal stale `ENOTCONN` staging mounts left behind after a `zulufs-mount`
                // crash/restart so kubelet retries cleanly re-bind onto the live FUSE mount.
                ctx.mounter.detach_unmount(&req.staging_target_path)?;
                stage_was_mounted = false;
            }
            if stage_was_mounted {
                if !ctx
                    .mounter
                    .is_bind_mount_of(&source_subpath, &req.staging_target_path)?
                {
                    return Err(ZulufsError::AlreadyExists(format!(
                        "staging_target_path {} is already mounted to a different source",
                        req.staging_target_path.display()
                    )));
                }
                if ctx
                    .mounter
                    .mount_matches_options(&req.staging_target_path, mount_options)?
                    == Some(false)
                {
                    return Err(ZulufsError::AlreadyExists(format!(
                        "staging_target_path {} is already mounted with conflicting mount options",
                        req.staging_target_path.display()
                    )));
                }
            } else {
                ensure_unmounted_target_dir(&req.staging_target_path)?;
                ctx.mounter.bind_mount_with_options(
                    &source_subpath,
                    &req.staging_target_path,
                    mount_options,
                )?;
            }
            // Break peer-group sharing with the shared FUSE mount so downstream per-Pod bind mounts
            // and their `usrbio.sock` child submounts never propagate across co-located RWX Pods.
            if let Err(err) = ctx.mounter.make_slave(&req.staging_target_path) {
                if !stage_was_mounted {
                    let _ = ctx.mounter.unmount(&req.staging_target_path);
                }
                return Err(err);
            }
        } else {
            ensure_unmounted_target_dir(&req.staging_target_path)?;
        }

        let conflict = {
            let mut staged = self.staged.lock();
            if let Some(existing) = staged.get(&req.volume_id)
                && (existing.req.staging_target_path != req.staging_target_path
                    || existing.req.mount_subpath != req.mount_subpath
                    || existing.req.kv_namespace_id != req.kv_namespace_id
                    || existing.mount_options != mount_options)
            {
                Some(format!(
                    "volume '{}' is already staged at {} with conflicting path, volume context, or mount options",
                    req.volume_id,
                    existing.req.staging_target_path.display()
                ))
            } else {
                staged.insert(
                    req.volume_id.clone(),
                    StagedVolumeEntry {
                        req: req.clone(),
                        mount_options,
                    },
                );
                None
            }
        };
        if let Some(msg) = conflict {
            if !stage_was_mounted && let Some(ctx) = &self.bind_ctx {
                let _ = ctx.mounter.unmount(&req.staging_target_path);
            }
            return Err(ZulufsError::AlreadyExists(msg));
        }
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
        let staging_path =
            validate_clean_absolute_path(&req.staging_target_path, "staging_target_path")?;
        let _in_flight = self.acquire_in_flight(&staging_path)?;

        if let Some(existing) = self.staged.lock().get(&req.volume_id).cloned()
            && existing.req.staging_target_path != staging_path
        {
            return Err(ZulufsError::InvalidArgument(format!(
                "volume '{}' is staged at {}, not {}",
                req.volume_id,
                existing.req.staging_target_path.display(),
                staging_path.display()
            )));
        }

        if let Some(ctx) = &self.bind_ctx {
            match ctx.mounter.unmount(&staging_path) {
                Ok(()) => {}
                Err(ZulufsError::Io(ref e)) if e.raw_os_error() == Some(libc::ENOTCONN) => {
                    ctx.mounter.detach_unmount(&staging_path)?;
                }
                Err(err) => return Err(err),
            }
        }
        {
            let mut staged = self.staged.lock();
            if staged
                .get(&req.volume_id)
                .is_some_and(|e| e.req.staging_target_path == staging_path)
            {
                staged.remove(&req.volume_id);
            }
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
        req: NodePublishVolumeReq,
        staging_target_path: Option<PathBuf>,
        readonly: bool,
    ) -> Result<PublishedPodMount> {
        self.node_publish_volume_with_mount_options(
            req,
            staging_target_path,
            BindMountOptions::with_readonly(readonly),
        )
    }

    /// Publishes a volume to a Pod with optional `staging_target_path` and explicit
    /// [`BindMountOptions`].
    pub fn node_publish_volume_with_mount_options(
        &self,
        mut req: NodePublishVolumeReq,
        staging_target_path: Option<PathBuf>,
        mount_options: BindMountOptions,
    ) -> Result<PublishedPodMount> {
        let readonly = mount_options.readonly;
        if req.volume_id.is_empty() {
            return Err(ZulufsError::InvalidArgument(
                "volume_id must not be empty".into(),
            ));
        }
        req.target_path = validate_clean_absolute_path(&req.target_path, "target_path")?;
        if let Some(ref sock) = req.pod_usrbio_sock {
            req.pod_usrbio_sock = Some(validate_clean_absolute_path(sock, "pod_usrbio_sock")?);
        }
        let normalized_staging = match staging_target_path {
            Some(p) => {
                let norm = validate_clean_absolute_path(&p, "staging_target_path")?;
                if norm == req.target_path {
                    return Err(ZulufsError::InvalidArgument(
                        "staging_target_path must not equal target_path".into(),
                    ));
                }
                Some(norm)
            }
            None => None,
        };
        let _in_flight = self.acquire_in_flight(&req.target_path)?;

        if let Some(existing) = self.published.lock().get(&req.target_path).cloned() {
            if existing.volume_id != req.volume_id
                || existing.readonly != readonly
                || existing.mount_options != mount_options
                || existing.mount_subpath != req.mount_subpath
                || existing.kv_namespace_id != req.kv_namespace_id
            {
                return Err(ZulufsError::AlreadyExists(format!(
                    "target_path {} already published with conflicting volume, context, or mount options",
                    req.target_path.display()
                )));
            }
            let target_needs_republish = match &self.bind_ctx {
                Some(ctx) => {
                    !ctx.mounter.is_mountpoint(&req.target_path)?
                        || ctx.mounter.is_stale_mount(&req.target_path)
                }
                None => false,
            };
            let stage_to_check = normalized_staging.clone().or_else(|| {
                self.staged
                    .lock()
                    .get(&req.volume_id)
                    .map(|s| s.req.staging_target_path.clone())
            });
            let stage_stale = self.bind_ctx.as_ref().is_some_and(|ctx| {
                stage_to_check
                    .as_ref()
                    .is_some_and(|s| ctx.mounter.is_stale_mount(s))
            });
            if !target_needs_republish && !stage_stale {
                return Ok(existing);
            }
        }
        let clean_subpath = validate_mount_subpath(&req.mount_subpath)?;

        let rec = if let Some(ctx) = &self.bind_ctx {
            ensure_shared_fuse_mounted(ctx)?;
            let source_subpath =
                ensure_real_subpath_dir(&ctx.shared_fuse_mountpoint, &clean_subpath)?;

            let repair_stale_stage = |stage: &Path| -> Result<()> {
                if stage == req.target_path {
                    return Err(ZulufsError::InvalidArgument(
                        "staging_target_path must not equal target_path".into(),
                    ));
                }
                let _stage_in_flight = self.acquire_in_flight(stage)?;
                let staged_mount_options = self
                    .staged
                    .lock()
                    .get(&req.volume_id)
                    .filter(|s| {
                        s.req.staging_target_path == stage
                            && s.req.mount_subpath == req.mount_subpath
                            && s.req.kv_namespace_id == req.kv_namespace_id
                    })
                    .map(|s| s.mount_options);
                let Some(staged_mount_options) = staged_mount_options else {
                    return Err(ZulufsError::StaleHandle(format!(
                        "staging_target_path {} is a stale mount after FUSE restart; re-stage volume before publishing",
                        stage.display()
                    )));
                };
                ctx.mounter.detach_unmount(stage)?;
                ensure_unmounted_target_dir(stage)?;
                ctx.mounter.bind_mount_with_options(
                    &source_subpath,
                    stage,
                    staged_mount_options,
                )?;
                if let Err(err) = ctx.mounter.make_slave(stage) {
                    let _ = ctx.mounter.unmount(stage);
                    return Err(err);
                }
                Ok(())
            };

            let (mount_source, used_staging) = if let Some(ref stage) = normalized_staging {
                if !ctx.mounter.is_mountpoint(stage)? {
                    return Err(ZulufsError::StaleHandle(format!(
                        "staging_target_path {} is not mounted; stage volume before publishing",
                        stage.display()
                    )));
                }
                if ctx.mounter.is_stale_mount(stage) {
                    repair_stale_stage(stage)?;
                }
                if !ctx.mounter.is_bind_mount_of(&source_subpath, stage)? {
                    return Err(ZulufsError::PermissionDenied(format!(
                        "staging_target_path {} is not bound to volume subpath {}",
                        stage.display(),
                        source_subpath.display()
                    )));
                }
                (stage.clone(), true)
            } else {
                let cached_stage = self
                    .staged
                    .lock()
                    .get(&req.volume_id)
                    .map(|s| s.req.staging_target_path.clone());
                match cached_stage {
                    Some(ref stage)
                        if stage != &req.target_path && ctx.mounter.is_mountpoint(stage)? =>
                    {
                        if ctx.mounter.is_stale_mount(stage) {
                            repair_stale_stage(stage)?;
                        }
                        if !ctx.mounter.is_bind_mount_of(&source_subpath, stage)? {
                            return Err(ZulufsError::PermissionDenied(format!(
                                "staging_target_path {} is not bound to volume subpath {}",
                                stage.display(),
                                source_subpath.display()
                            )));
                        }
                        (stage.clone(), true)
                    }
                    _ => (source_subpath.clone(), false),
                }
            };

            let mut target_was_mounted = ctx.mounter.is_mountpoint(&req.target_path)?;
            if target_was_mounted && ctx.mounter.is_stale_mount(&req.target_path) {
                // Self-heal stale `ENOTCONN` target mounts (and dead child `usrbio.sock`
                // submounts) after a `zulufs-mount` crash/restart instead of returning a dead
                // cached mount or failing with `AlreadyExists`.
                ctx.mounter.detach_unmount(&req.target_path)?;
                self.published.lock().remove(&req.target_path);
                target_was_mounted = false;
            }
            if target_was_mounted {
                let matches_source = ctx
                    .mounter
                    .is_bind_mount_of(&source_subpath, &req.target_path)?
                    || ctx
                        .mounter
                        .is_bind_mount_of(&mount_source, &req.target_path)?;
                if !matches_source {
                    return Err(ZulufsError::AlreadyExists(format!(
                        "target_path {} is already mounted to a different volume",
                        req.target_path.display()
                    )));
                }
                if ctx
                    .mounter
                    .mount_matches_options(&req.target_path, mount_options)?
                    == Some(false)
                {
                    return Err(ZulufsError::AlreadyExists(format!(
                        "target_path {} is already mounted with conflicting mount options",
                        req.target_path.display()
                    )));
                }
            } else {
                ensure_unmounted_target_dir(&req.target_path)?;
            }

            let rollback_target = |ctx: &BindMountContext, path: &Path| {
                if !target_was_mounted {
                    let _ = ctx.mounter.unmount(path);
                }
            };

            let (pod_usrbio_sock, host_usrbio_sock) =
                if let Some(explicit_sock) = req.pod_usrbio_sock {
                    if !target_was_mounted {
                        ctx.mounter.bind_mount_with_options(
                            &mount_source,
                            &req.target_path,
                            mount_options,
                        )?;
                    }
                    if let Err(err) = self.registrar.add_bound_listener_with_readonly(
                        explicit_sock.clone(),
                        req.mount_subpath.clone(),
                        req.kv_namespace_id,
                        readonly,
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
                    if !target_was_mounted {
                        ctx.mounter.bind_mount_with_options(
                            &mount_source,
                            &req.target_path,
                            mount_options,
                        )?;
                    }
                    // When `staging_target_path` was omitted (direct Rust helper without an
                    // `MS_SLAVE` stage mount), mark `target_path` `MS_SLAVE` before binding child
                    // `usrbio.sock` so submounts cannot propagate back into the shared FUSE mount.
                    if !used_staging && let Err(err) = ctx.mounter.make_slave(&req.target_path) {
                        rollback_target(ctx, &req.target_path);
                        return Err(err);
                    }

                    if let Err(err) = std::fs::create_dir_all(&ctx.pod_socket_dir).and_then(|()| {
                        std::fs::set_permissions(
                            &ctx.pod_socket_dir,
                            std::fs::Permissions::from_mode(0o700),
                        )
                    }) {
                        rollback_target(ctx, &req.target_path);
                        return Err(ZulufsError::Io(err));
                    }

                    if let Err(err) = self.registrar.add_bound_listener_with_readonly(
                        host_sock.clone(),
                        req.mount_subpath.clone(),
                        req.kv_namespace_id,
                        readonly,
                    ) {
                        rollback_target(ctx, &req.target_path);
                        return Err(err);
                    }

                    // On real Linux FUSE bind-mounts, `target_sock` already reflects the placeholder
                    // created in `source_subpath`; on non-kernel test mounters where `target_path` is a
                    // distinct local directory, ensure the placeholder exists at `target_sock` too.
                    if let Err(err) = ensure_placeholder_file(&target_sock) {
                        let _ = self.registrar.remove_bound_listener(&host_sock);
                        rollback_target(ctx, &req.target_path);
                        return Err(err);
                    }

                    if let Err(err) = ctx.mounter.bind_mount(&host_sock, &target_sock, false) {
                        let _ = self.registrar.remove_bound_listener(&host_sock);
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
                mount_options,
            }
        } else {
            std::fs::create_dir_all(&req.target_path)?;
            let pod_usrbio_sock = req
                .pod_usrbio_sock
                .unwrap_or_else(|| req.target_path.join(POD_USRBIO_SOCK_FILENAME));

            self.registrar.add_bound_listener_with_readonly(
                pod_usrbio_sock.clone(),
                req.mount_subpath.clone(),
                req.kv_namespace_id,
                readonly,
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
                mount_options,
            }
        };

        self.published.lock().insert(req.target_path, rec.clone());
        Ok(rec)
    }

    /// Unpublishes a Pod mount, cleanly unmounts both the `usrbio.sock` file bind-mount and the
    /// volume directory bind-mount, and stops/unlinks the bound USRBIO listener (idempotent,
    /// including across CSI Node restarts and unexpected `Mount Daemon` crashes).
    pub fn node_unpublish_volume(&self, req: NodeUnpublishVolumeReq) -> Result<()> {
        if req.volume_id.is_empty() {
            return Err(ZulufsError::InvalidArgument(
                "volume_id must not be empty".into(),
            ));
        }
        let target_path = validate_clean_absolute_path(&req.target_path, "target_path")?;
        let _in_flight = self.acquire_in_flight(&target_path)?;

        let rec = self.published.lock().get(&target_path).cloned();
        if let Some(ref r) = rec
            && r.volume_id != req.volume_id
        {
            return Err(ZulufsError::InvalidArgument(format!(
                "target_path {} is published for volume '{}', not '{}'",
                target_path.display(),
                r.volume_id,
                req.volume_id
            )));
        }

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

            let mut need_detach = false;
            if let Some(ts) = target_sock_mount {
                match ctx.mounter.unmount(&ts) {
                    Ok(()) => {}
                    Err(ZulufsError::Io(ref e)) if e.raw_os_error() == Some(libc::ENOTCONN) => {
                        // Unexpected `Mount Daemon` crash aborted `/dev/fuse` (`ADR-0007`), causing
                        // `fuse_dentry_revalidate` on `<target_path>/usrbio.sock` to fail with
                        // `ENOTCONN`. Fall back to `detach_unmount(&target_path)` so Pod teardown
                        // does not wedge on `ENOTCONN` / `EBUSY`.
                        need_detach = true;
                    }
                    Err(err) => return Err(err),
                }
            }
            let _ = self.registrar.remove_bound_listener(&host_sock)?;
            if need_detach {
                ctx.mounter.detach_unmount(&target_path)?;
            } else {
                match ctx.mounter.unmount(&target_path) {
                    Ok(()) => {}
                    Err(ZulufsError::Io(ref e)) if e.raw_os_error() == Some(libc::ENOTCONN) => {
                        ctx.mounter.detach_unmount(&target_path)?;
                    }
                    Err(err) => return Err(err),
                }
            }
            self.published.lock().remove(&target_path);
            let _ = std::fs::remove_dir(&target_path);
        } else if let Some(r) = rec {
            let _ = self.registrar.remove_bound_listener(&r.pod_usrbio_sock)?;
            self.published.lock().remove(&target_path);
        } else {
            let _ = self
                .registrar
                .remove_bound_listener(&target_path.join(POD_USRBIO_SOCK_FILENAME))?;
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
