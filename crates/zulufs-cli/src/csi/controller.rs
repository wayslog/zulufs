//! Kubernetes CSI Controller service for `zulufs` (`CreateVolume`, `DeleteVolume`, quota &
//! directory pre-sharding provisioning over `ZulufsClient`).

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use zulufs_client::ZulufsClient;
use zulufs_common::{
    FileType, HomeShardId, InodeId, KvNamespaceId, Result, ZulufsError, ephemeral_block_xxh3_64,
};

/// Request to provision an isolated ZuluFS CSI volume directory with optional `DirQuota` and pre-sharding.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CreateVolumeReq {
    pub volume_id: String,
    pub capacity_bytes: u64,
    #[serde(default)]
    pub max_inodes: u64,
    #[serde(default)]
    pub dir_shards: Vec<HomeShardId>,
    #[serde(default)]
    pub tenant_namespace: Option<String>,
}

/// Provisioned volume descriptor returned by [`CsiControllerService::create_volume`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CsiVolumeInfo {
    pub volume_id: String,
    pub mount_subpath: String,
    pub dir_ino: InodeId,
    pub kv_namespace_id: KvNamespaceId,
    pub capacity_bytes: u64,
    pub max_inodes: u64,
}

/// Error returned by [`CsiControllerService::expand_volume_checked`] preserving CSI `OutOfRange`
/// semantics when an existing or requested capacity exceeds `capacity_range.limit_bytes`.
#[derive(Debug)]
pub(crate) enum ExpandVolumeError {
    OutOfRange(String),
    Zulufs(ZulufsError),
}

/// Request to delete a provisioned ZuluFS CSI volume.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DeleteVolumeReq {
    pub volume_id: String,
}

/// Kubernetes CSI Controller service provisioning tenant-isolated ZuluFS subdirectories.
pub struct CsiControllerService {
    client: Arc<ZulufsClient>,
    volumes_root_name: String,
    admin_auth: crate::cluster_admin::AdminRpcAuth,
    volumes: Mutex<HashMap<String, CsiVolumeInfo>>,
    in_flight: Mutex<HashSet<String>>,
}

struct ControllerInFlightGuard<'a> {
    set: &'a Mutex<HashSet<String>>,
    key: String,
}

impl Drop for ControllerInFlightGuard<'_> {
    fn drop(&mut self) {
        self.set.lock().remove(&self.key);
    }
}

/// Validates that a CSI `--volumes-root` directory name is a single clean directory segment
/// (non-empty, no `/` or NUL bytes, not `.` or `..`, and `<= 255` bytes).
pub fn validate_volumes_root(name: &str) -> Result<()> {
    validate_single_segment_name(name, "volumes_root")
}

fn validate_single_segment_name(name: &str, field_name: &str) -> Result<()> {
    if name.is_empty()
        || name.contains('/')
        || name.contains('\0')
        || name == "."
        || name == ".."
        || name.len() > 255
    {
        return Err(ZulufsError::InvalidArgument(format!(
            "invalid CSI {field_name} '{name}'"
        )));
    }
    Ok(())
}

impl CsiControllerService {
    pub fn new(client: Arc<ZulufsClient>, volumes_root_name: impl Into<String>) -> Self {
        Self {
            client,
            volumes_root_name: volumes_root_name.into(),
            admin_auth: crate::cluster_admin::AdminRpcAuth {
                role: zulufs_common::ControlAuthRole::OperatorAdmin,
                secret: zulufs_common::default_admin_auth_secret(),
            },
            volumes: Mutex::new(HashMap::new()),
            in_flight: Mutex::new(HashSet::new()),
        }
    }

    /// Configures explicit operator/break-glass credentials for CSI `pre_shard_dir` and
    /// `set_dir_quota` Namespace admin RPCs.
    pub fn with_admin_auth(mut self, auth: crate::cluster_admin::AdminRpcAuth) -> Self {
        self.admin_auth = auth;
        self
    }

    /// Creates a [`CsiControllerService`] after validating that `volumes_root_name` is a single
    /// clean directory segment under ZuluFS `/`.
    pub fn try_new(
        client: Arc<ZulufsClient>,
        volumes_root_name: impl Into<String>,
    ) -> Result<Self> {
        let volumes_root_name = volumes_root_name.into();
        validate_volumes_root(&volumes_root_name)?;
        Ok(Self::new(client, volumes_root_name))
    }

    fn acquire_in_flight(&self, volume_id: &str) -> Result<ControllerInFlightGuard<'_>> {
        let mut guard = self.in_flight.lock();
        if !guard.insert(volume_id.to_owned()) {
            return Err(ZulufsError::Busy(format!(
                "another CSI controller operation is already in progress for volume '{volume_id}'"
            )));
        }
        Ok(ControllerInFlightGuard {
            set: &self.in_flight,
            key: volume_id.to_owned(),
        })
    }

    async fn lookup_volumes_root(&self) -> Result<Option<InodeId>> {
        validate_volumes_root(&self.volumes_root_name)?;
        match self
            .client
            .lookup(InodeId::ROOT, &self.volumes_root_name)
            .await
        {
            Ok(attr) => {
                if attr.file_type != FileType::Directory {
                    return Err(ZulufsError::NotADirectory(format!(
                        "CSI volumes root '{}' is not a directory",
                        self.volumes_root_name
                    )));
                }
                Ok(Some(attr.inode_id))
            }
            Err(ZulufsError::EntryNotFound(_)) => Ok(None),
            Err(e) => Err(e),
        }
    }

    async fn ensure_volumes_root(&self) -> Result<InodeId> {
        validate_volumes_root(&self.volumes_root_name)?;
        if let Some(ino) = self.lookup_volumes_root().await? {
            return Ok(ino);
        }
        match self
            .client
            .mkdir(InodeId::ROOT, &self.volumes_root_name, 0o755)
            .await
        {
            Ok(attr) => Ok(attr.inode_id),
            // Handle concurrent first-time creation across parallel CreateVolume RPCs.
            Err(ZulufsError::AlreadyExists(_)) => {
                let attr = self
                    .client
                    .lookup(InodeId::ROOT, &self.volumes_root_name)
                    .await?;
                if attr.file_type != FileType::Directory {
                    return Err(ZulufsError::NotADirectory(format!(
                        "CSI volumes root '{}' is not a directory",
                        self.volumes_root_name
                    )));
                }
                Ok(attr.inode_id)
            }
            Err(e) => Err(e),
        }
    }

    fn validate_volume_id(id: &str) -> Result<()> {
        validate_single_segment_name(id, "volume_id")
    }

    fn check_existing_capacity_compat(
        volume_id: &str,
        existing_capacity: u64,
        required_bytes: u64,
        limit_bytes: u64,
    ) -> Result<()> {
        if required_bytes > 0 && existing_capacity < required_bytes {
            return Err(ZulufsError::AlreadyExists(format!(
                "CSI volume '{volume_id}' already exists with smaller capacity ({existing_capacity} < {required_bytes})"
            )));
        }
        if limit_bytes > 0 && (existing_capacity == 0 || existing_capacity > limit_bytes) {
            return Err(ZulufsError::AlreadyExists(format!(
                "CSI volume '{volume_id}' already exists with capacity ({existing_capacity}) incompatible with limit_bytes ({limit_bytes})"
            )));
        }
        Ok(())
    }

    fn check_existing_inodes_compat(
        volume_id: &str,
        existing_inodes: u64,
        requested_inodes: u64,
    ) -> Result<()> {
        if requested_inodes > 0 && requested_inodes != existing_inodes {
            return Err(ZulufsError::AlreadyExists(format!(
                "CSI volume '{volume_id}' already exists with max_inodes={existing_inodes} (requested {requested_inodes})"
            )));
        }
        Ok(())
    }

    /// Idempotently creates `<volumes_root>/<volume_id>`, optionally pre-shards across
    /// `dir_shards`, and unconditionally persists `DirQuota` (with `0` meaning unlimited) as the
    /// durable provisioning-completion marker so retries safely recover interrupted `mkdir` calls.
    pub async fn create_volume(&self, req: CreateVolumeReq) -> Result<CsiVolumeInfo> {
        let required_bytes = req.capacity_bytes;
        self.create_volume_with_range(req, required_bytes, 0).await
    }

    /// Idempotently creates `<volumes_root>/<volume_id>` with CSI `limit_bytes` compatibility
    /// enforcement (including across Controller restarts by consulting persisted `DirQuota`).
    pub async fn create_volume_with_limit(
        &self,
        req: CreateVolumeReq,
        limit_bytes: u64,
    ) -> Result<CsiVolumeInfo> {
        let required_bytes = req.capacity_bytes;
        self.create_volume_with_range(req, required_bytes, limit_bytes)
            .await
    }

    /// Idempotently creates `<volumes_root>/<volume_id>` enforcing CSI `required_bytes` (lower
    /// bound) and `limit_bytes` (upper bound) independently against existing volumes while using
    /// `req.capacity_bytes` as the initial quota for newly created volumes.
    pub(crate) async fn create_volume_with_range(
        &self,
        req: CreateVolumeReq,
        required_bytes: u64,
        limit_bytes: u64,
    ) -> Result<CsiVolumeInfo> {
        validate_volumes_root(&self.volumes_root_name)?;
        Self::validate_volume_id(&req.volume_id)?;
        let _in_flight = self.acquire_in_flight(&req.volume_id)?;

        let ns_seed = req.tenant_namespace.as_deref().unwrap_or(&req.volume_id);
        let kv_namespace_id = KvNamespaceId(ephemeral_block_xxh3_64(ns_seed.as_bytes()).max(1));

        if let Some(existing) = self.volumes.lock().get(&req.volume_id).cloned() {
            Self::check_existing_capacity_compat(
                &req.volume_id,
                existing.capacity_bytes,
                required_bytes,
                limit_bytes,
            )?;
            Self::check_existing_inodes_compat(
                &req.volume_id,
                existing.max_inodes,
                req.max_inodes,
            )?;
            if req.tenant_namespace.is_some() && existing.kv_namespace_id != kv_namespace_id {
                return Err(ZulufsError::AlreadyExists(format!(
                    "CSI volume '{}' already exists with conflicting kv_namespace_id={} (requested {})",
                    req.volume_id, existing.kv_namespace_id.0, kv_namespace_id.0
                )));
            }
            return Ok(existing);
        }

        let root_ino = self.ensure_volumes_root().await?;
        let (dir_ino, newly_created) = match self.client.lookup(root_ino, &req.volume_id).await {
            Ok(attr) => {
                if attr.file_type != FileType::Directory {
                    return Err(ZulufsError::NotADirectory(format!(
                        "CSI volume path '{}/{}' is not a directory",
                        self.volumes_root_name, req.volume_id
                    )));
                }
                (attr.inode_id, false)
            }
            Err(ZulufsError::EntryNotFound(_)) => {
                // Use mode `0o1777` (sticky bit + `rwxrwxrwx`, like `/tmp`) on provisioned PVC
                // directories (while keeping `<volumes_root>` `0o755`) so non-root Kubernetes Pod
                // UIDs can write inside their PVC while kernel `default_permissions` prevents a
                // non-owner UID sharing an RWX volume from unlinking/renaming another UID's
                // top-level entries.
                match self.client.mkdir(root_ino, &req.volume_id, 0o1777).await {
                    Ok(attr) => (attr.inode_id, true),
                    Err(ZulufsError::AlreadyExists(_)) => {
                        let attr = self.client.lookup(root_ino, &req.volume_id).await?;
                        if attr.file_type != FileType::Directory {
                            return Err(ZulufsError::NotADirectory(format!(
                                "CSI volume path '{}/{}' is not a directory",
                                self.volumes_root_name, req.volume_id
                            )));
                        }
                        (attr.inode_id, false)
                    }
                    Err(e) => return Err(e),
                }
            }
            Err(e) => return Err(e),
        };

        let existing_quota = if newly_created {
            None
        } else {
            self.client.get_dir_quota(dir_ino).await?
        };

        let (effective_capacity, effective_max_inodes) = if let Some(quota) = existing_quota {
            Self::check_existing_capacity_compat(
                &req.volume_id,
                quota.max_bytes,
                required_bytes,
                limit_bytes,
            )?;
            Self::check_existing_inodes_compat(&req.volume_id, quota.max_inodes, req.max_inodes)?;
            (quota.max_bytes, quota.max_inodes)
        } else {
            let needs_init = if newly_created {
                true
            } else {
                let listing = self.client.readdir(dir_ino, None, 4).await?;
                let has_entries = listing
                    .entries
                    .iter()
                    .any(|e| e.name.as_ref() != b"." && e.name.as_ref() != b"..");
                if has_entries {
                    Self::check_existing_capacity_compat(
                        &req.volume_id,
                        0,
                        required_bytes,
                        limit_bytes,
                    )?;
                    Self::check_existing_inodes_compat(&req.volume_id, 0, req.max_inodes)?;
                    false
                } else {
                    true
                }
            };

            if needs_init {
                if req.dir_shards.len() >= 2 {
                    let should_pre_shard = if newly_created {
                        true
                    } else {
                        let dm = self.client.get_dir_meta(dir_ino).await?;
                        if dm.partitions.len() <= 1 {
                            true
                        } else if dm
                            .partitions
                            .iter()
                            .map(|p| p.owner_shard)
                            .eq(req.dir_shards.iter().copied())
                        {
                            false
                        } else {
                            return Err(ZulufsError::AlreadyExists(format!(
                                "CSI volume '{}' already exists with conflicting dir_shards",
                                req.volume_id
                            )));
                        }
                    };
                    if should_pre_shard
                        && let Err(err) = self
                            .client
                            .pre_shard_dir_with_auth(
                                dir_ino,
                                req.dir_shards.clone(),
                                self.admin_auth.role,
                                &self.admin_auth.secret,
                            )
                            .await
                    {
                        if newly_created {
                            let _ = self.client.rmdir(root_ino, &req.volume_id).await;
                        }
                        return Err(err);
                    }
                }
                // Persist `DirQuota` unconditionally as the final provisioning-completion commit
                // (`0` means unlimited); `set_dir_quota` also propagates `quota_root_ino` to any
                // remote partitions installed by `pre_shard_dir`.
                if let Err(err) = self
                    .client
                    .set_dir_quota_with_auth(
                        dir_ino,
                        req.capacity_bytes,
                        req.max_inodes,
                        self.admin_auth.role,
                        &self.admin_auth.secret,
                    )
                    .await
                {
                    if newly_created {
                        let _ = self.client.rmdir(root_ino, &req.volume_id).await;
                    }
                    return Err(err);
                }
                (req.capacity_bytes, req.max_inodes)
            } else {
                (0, 0)
            }
        };

        let info = CsiVolumeInfo {
            mount_subpath: format!("{}/{}", self.volumes_root_name, req.volume_id),
            volume_id: req.volume_id.clone(),
            dir_ino,
            kv_namespace_id,
            capacity_bytes: effective_capacity,
            max_inodes: effective_max_inodes,
        };
        self.volumes.lock().insert(req.volume_id, info.clone());
        Ok(info)
    }

    /// Returns the configured volumes root directory name under ZuluFS `/`.
    pub fn volumes_root_name(&self) -> &str {
        &self.volumes_root_name
    }

    /// Returns cached volume metadata if known to this controller instance.
    pub fn get_volume(&self, volume_id: &str) -> Option<CsiVolumeInfo> {
        self.volumes.lock().get(volume_id).cloned()
    }

    /// Checks whether `<volumes_root>/<volume_id>` exists in ZuluFS metadata (survives controller restarts).
    ///
    /// Per CSI v1 opaque `volume_id` semantics, non-empty IDs that cannot name a valid directory
    /// under `<volumes_root>` (e.g. containing `/` or exceeding 255 bytes) return `Ok(false)` so
    /// callers map them to `NOT_FOUND`.
    pub async fn volume_exists(&self, volume_id: &str) -> Result<bool> {
        validate_volumes_root(&self.volumes_root_name)?;
        if volume_id.is_empty() {
            return Err(ZulufsError::InvalidArgument(
                "volume_id must not be empty".into(),
            ));
        }
        if Self::validate_volume_id(volume_id).is_err() {
            return Ok(false);
        }
        let Some(root_ino) = self.lookup_volumes_root().await? else {
            self.volumes.lock().remove(volume_id);
            return Ok(false);
        };
        match self.client.lookup(root_ino, volume_id).await {
            Ok(attr) => {
                if attr.file_type != FileType::Directory {
                    return Err(ZulufsError::NotADirectory(format!(
                        "CSI volume path '{}/{volume_id}' is not a directory",
                        self.volumes_root_name
                    )));
                }
                Ok(true)
            }
            Err(ZulufsError::EntryNotFound(_)) => {
                self.volumes.lock().remove(volume_id);
                Ok(false)
            }
            Err(e) => Err(e),
        }
    }

    /// Online-expands an existing volume's `DirQuota` (`capacity_bytes`) without requiring node-side
    /// filesystem resizing.
    pub async fn expand_volume(
        &self,
        volume_id: &str,
        new_capacity_bytes: u64,
    ) -> Result<CsiVolumeInfo> {
        self.expand_volume_checked(volume_id, new_capacity_bytes, 0)
            .await
            .map_err(|err| match err {
                ExpandVolumeError::OutOfRange(msg) => ZulufsError::InvalidArgument(msg),
                ExpandVolumeError::Zulufs(e) => e,
            })
    }

    /// Online-expands an existing volume's `DirQuota`, preserving persisted `max_inodes` and
    /// existing `max_bytes` across Controller restarts and checking optional `limit_bytes`.
    pub(crate) async fn expand_volume_checked(
        &self,
        volume_id: &str,
        new_capacity_bytes: u64,
        limit_bytes: u64,
    ) -> std::result::Result<CsiVolumeInfo, ExpandVolumeError> {
        validate_volumes_root(&self.volumes_root_name).map_err(ExpandVolumeError::Zulufs)?;
        if volume_id.is_empty() {
            return Err(ExpandVolumeError::Zulufs(ZulufsError::InvalidArgument(
                "volume_id must not be empty".into(),
            )));
        }
        if Self::validate_volume_id(volume_id).is_err() {
            return Err(ExpandVolumeError::Zulufs(ZulufsError::EntryNotFound(
                format!("volume '{volume_id}' not found"),
            )));
        }
        let _in_flight = self
            .acquire_in_flight(volume_id)
            .map_err(ExpandVolumeError::Zulufs)?;

        let Some(root_ino) = self
            .lookup_volumes_root()
            .await
            .map_err(ExpandVolumeError::Zulufs)?
        else {
            return Err(ExpandVolumeError::Zulufs(ZulufsError::EntryNotFound(
                format!("volume '{volume_id}' not found"),
            )));
        };
        let attr = self
            .client
            .lookup(root_ino, volume_id)
            .await
            .map_err(ExpandVolumeError::Zulufs)?;
        if attr.file_type != FileType::Directory {
            return Err(ExpandVolumeError::Zulufs(ZulufsError::NotADirectory(
                format!(
                    "CSI volume path '{}/{volume_id}' is not a directory",
                    self.volumes_root_name
                ),
            )));
        }
        let existing = self.volumes.lock().get(volume_id).cloned();

        let (current_cap, max_inodes) = if let Some(ref v) = existing {
            (v.capacity_bytes, v.max_inodes)
        } else {
            let persisted = self
                .client
                .get_dir_quota(attr.inode_id)
                .await
                .map_err(ExpandVolumeError::Zulufs)?;
            (
                persisted.as_ref().map_or(0, |q| q.max_bytes),
                persisted.as_ref().map_or(0, |q| q.max_inodes),
            )
        };

        let effective_capacity = current_cap.max(new_capacity_bytes);
        if limit_bytes > 0 && effective_capacity > limit_bytes {
            return Err(ExpandVolumeError::OutOfRange(format!(
                "volume '{volume_id}' capacity {effective_capacity} exceeds limit_bytes {limit_bytes}"
            )));
        }

        if effective_capacity > 0 || max_inodes > 0 {
            let _ = self
                .client
                .set_dir_quota_with_auth(
                    attr.inode_id,
                    effective_capacity,
                    max_inodes,
                    self.admin_auth.role,
                    &self.admin_auth.secret,
                )
                .await
                .map_err(ExpandVolumeError::Zulufs)?;
        }
        let kv_namespace_id = existing.as_ref().map_or_else(
            || KvNamespaceId(ephemeral_block_xxh3_64(volume_id.as_bytes()).max(1)),
            |v| v.kv_namespace_id,
        );
        let updated = CsiVolumeInfo {
            volume_id: volume_id.to_owned(),
            mount_subpath: format!("{}/{volume_id}", self.volumes_root_name),
            dir_ino: attr.inode_id,
            kv_namespace_id,
            capacity_bytes: effective_capacity,
            max_inodes,
        };
        // Only update the in-memory cache when this controller already held an authoritative entry;
        // never cache a fabricated `kv_namespace_id` after restart (which might have been derived
        // from `tenantNamespace` at `CreateVolume` time).
        if existing.is_some() {
            self.volumes
                .lock()
                .insert(volume_id.to_owned(), updated.clone());
        }
        Ok(updated)
    }

    async fn remove_dir_contents_recursive(&self, root_dir_ino: InodeId) -> Result<()> {
        struct DirDeleteFrame {
            parent: Option<(InodeId, String)>,
            dir_ino: InodeId,
            visited: bool,
        }

        // Explicit iterative stack to remove arbitrarily deep volume trees bottom-up without
        // unbounded async recursion frames.
        let mut stack = vec![DirDeleteFrame {
            parent: None,
            dir_ino: root_dir_ino,
            visited: false,
        }];

        while let Some(frame) = stack.pop() {
            if frame.visited {
                if let Some((parent_ino, name)) = frame.parent {
                    match self.client.rmdir(parent_ino, &name).await {
                        Ok(()) | Err(ZulufsError::EntryNotFound(_)) => {}
                        Err(e) => return Err(e),
                    }
                }
                continue;
            }

            let dir_ino = frame.dir_ino;
            stack.push(DirDeleteFrame {
                parent: frame.parent,
                dir_ino,
                visited: true,
            });

            let mut cursor: Option<u64> = None;
            let mut subdirs: Vec<(String, InodeId)> = Vec::new();
            let mut files: Vec<String> = Vec::new();
            loop {
                let listing = match self.client.readdir(dir_ino, cursor, 256).await {
                    Ok(l) => l,
                    Err(ZulufsError::EntryNotFound(_)) => break,
                    Err(e) => return Err(e),
                };
                for entry in &listing.entries {
                    let name = std::str::from_utf8(&entry.name).map_err(|_| {
                        ZulufsError::InvalidArgument(
                            "non-UTF-8 directory entry name in CSI volume".into(),
                        )
                    })?;
                    if name == "." || name == ".." {
                        continue;
                    }
                    if entry.file_type == FileType::Directory {
                        subdirs.push((name.to_owned(), entry.inode_id));
                    } else {
                        files.push(name.to_owned());
                    }
                }
                match listing.next_cursor {
                    Some(next) if !listing.entries.is_empty() && Some(next) != cursor => {
                        cursor = Some(next);
                    }
                    _ => break,
                }
            }

            for file_name in files {
                match self.client.unlink(dir_ino, &file_name).await {
                    Ok(()) | Err(ZulufsError::EntryNotFound(_)) => {}
                    Err(e) => return Err(e),
                }
            }
            for (subdir_name, subdir_ino) in subdirs {
                stack.push(DirDeleteFrame {
                    parent: Some((dir_ino, subdir_name)),
                    dir_ino: subdir_ino,
                    visited: false,
                });
            }
        }
        Ok(())
    }

    /// Recursively deletes `<volumes_root>/<volume_id>` and all contents inside it bottom-up
    /// (idempotent if already absent), enabling Kubernetes `reclaimPolicy: Delete` PVCs to reclaim
    /// cleanly even when user files, nested subdirectories, or symlinks remain.
    ///
    /// Per CSI v1 opaque `volume_id` semantics, non-empty IDs that cannot exist under
    /// `<volumes_root>` (e.g. containing `/` or exceeding 255 bytes) succeed idempotently.
    pub async fn delete_volume(&self, req: DeleteVolumeReq) -> Result<()> {
        validate_volumes_root(&self.volumes_root_name)?;
        if req.volume_id.is_empty() {
            return Err(ZulufsError::InvalidArgument(
                "volume_id must not be empty".into(),
            ));
        }
        if Self::validate_volume_id(&req.volume_id).is_err() {
            return Ok(());
        }
        let _in_flight = self.acquire_in_flight(&req.volume_id)?;

        let Some(root_ino) = self.lookup_volumes_root().await? else {
            self.volumes.lock().remove(&req.volume_id);
            return Ok(());
        };
        let dir_attr = match self.client.lookup(root_ino, &req.volume_id).await {
            Ok(attr) => attr,
            Err(ZulufsError::EntryNotFound(_)) => {
                self.volumes.lock().remove(&req.volume_id);
                return Ok(());
            }
            Err(e) => return Err(e),
        };
        if dir_attr.file_type != FileType::Directory {
            return Err(ZulufsError::NotADirectory(format!(
                "CSI volume path '{}/{}' is not a directory",
                self.volumes_root_name, req.volume_id
            )));
        }

        self.remove_dir_contents_recursive(dir_attr.inode_id)
            .await?;

        match self.client.rmdir(root_ino, &req.volume_id).await {
            Ok(()) | Err(ZulufsError::EntryNotFound(_)) => {
                self.volumes.lock().remove(&req.volume_id);
                Ok(())
            }
            Err(e) => Err(e),
        }
    }

    pub fn capabilities(&self) -> Vec<&'static str> {
        vec![
            "CREATE_DELETE_VOLUME",
            "EXPAND_VOLUME",
            "DIR_QUOTA_ENFORCEMENT",
            "MULTI_RAFT_PRESHARD",
        ]
    }
}
