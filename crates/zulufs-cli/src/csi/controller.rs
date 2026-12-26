//! Kubernetes CSI Controller service for `zulufs` (`CreateVolume`, `DeleteVolume`, quota &
//! directory pre-sharding provisioning over `ZulufsClient`).

use std::collections::HashMap;
use std::sync::Arc;

use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use zulufs_client::ZulufsClient;
use zulufs_common::{
    HomeShardId, InodeId, KvNamespaceId, Result, ZulufsError, ephemeral_block_xxh3_64,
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

/// Request to delete a provisioned ZuluFS CSI volume.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DeleteVolumeReq {
    pub volume_id: String,
}

/// Kubernetes CSI Controller service provisioning tenant-isolated ZuluFS subdirectories.
pub struct CsiControllerService {
    client: Arc<ZulufsClient>,
    volumes_root_name: String,
    volumes: Mutex<HashMap<String, CsiVolumeInfo>>,
}

impl CsiControllerService {
    pub fn new(client: Arc<ZulufsClient>, volumes_root_name: impl Into<String>) -> Self {
        Self {
            client,
            volumes_root_name: volumes_root_name.into(),
            volumes: Mutex::new(HashMap::new()),
        }
    }

    async fn ensure_volumes_root(&self) -> Result<InodeId> {
        match self
            .client
            .lookup(InodeId::ROOT, &self.volumes_root_name)
            .await
        {
            Ok(attr) => Ok(attr.inode_id),
            Err(ZulufsError::EntryNotFound(_)) => Ok(self
                .client
                .mkdir(InodeId::ROOT, &self.volumes_root_name, 0o755)
                .await?
                .inode_id),
            Err(e) => Err(e),
        }
    }

    fn validate_volume_id(id: &str) -> Result<()> {
        if id.is_empty() || id.contains('/') || id == "." || id == ".." || id.len() > 128 {
            return Err(ZulufsError::InvalidArgument(format!(
                "invalid CSI volume_id '{id}'"
            )));
        }
        Ok(())
    }

    /// Idempotently creates `<volumes_root>/<volume_id>`, applies `DirQuota` (when `capacity_bytes > 0`
    /// or `max_inodes > 0`), and optionally pre-shards across `dir_shards`.
    pub async fn create_volume(&self, req: CreateVolumeReq) -> Result<CsiVolumeInfo> {
        Self::validate_volume_id(&req.volume_id)?;
        if let Some(existing) = self.volumes.lock().get(&req.volume_id).cloned() {
            return Ok(existing);
        }

        let root_ino = self.ensure_volumes_root().await?;
        let dir_ino = match self.client.lookup(root_ino, &req.volume_id).await {
            Ok(attr) => attr.inode_id,
            Err(ZulufsError::EntryNotFound(_)) => {
                self.client
                    .mkdir(root_ino, &req.volume_id, 0o755)
                    .await?
                    .inode_id
            }
            Err(e) => return Err(e),
        };

        if req.capacity_bytes > 0 || req.max_inodes > 0 {
            let _ = self
                .client
                .set_dir_quota(dir_ino, req.capacity_bytes, req.max_inodes)
                .await?;
        }
        if req.dir_shards.len() >= 2 {
            let _ = self
                .client
                .pre_shard_dir(dir_ino, req.dir_shards.clone())
                .await?;
        }

        let ns_seed = req.tenant_namespace.as_deref().unwrap_or(&req.volume_id);
        let kv_namespace_id = KvNamespaceId(ephemeral_block_xxh3_64(ns_seed.as_bytes()).max(1));
        let info = CsiVolumeInfo {
            mount_subpath: format!("{}/{}", self.volumes_root_name, req.volume_id),
            volume_id: req.volume_id.clone(),
            dir_ino,
            kv_namespace_id,
            capacity_bytes: req.capacity_bytes,
            max_inodes: req.max_inodes,
        };
        self.volumes.lock().insert(req.volume_id, info.clone());
        Ok(info)
    }

    /// Deletes `<volumes_root>/<volume_id>` (idempotent if already absent).
    pub async fn delete_volume(&self, req: DeleteVolumeReq) -> Result<()> {
        Self::validate_volume_id(&req.volume_id)?;
        let root_ino = self.ensure_volumes_root().await?;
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
