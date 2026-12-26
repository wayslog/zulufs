//! Kubernetes CSI Node service sharing ONE node-resident `zulufs-mount` engine (`ADR-0005`, `ADR-0007`).
//!
//! Each `NodePublishVolume` binds a dedicated per-Pod UNIX socket via
//! `UsrbioDaemon::add_bound_listener(pod_sock, mount_subpath, kv_namespace_id)` so the Mount Daemon
//! unconditionally enforces both filesystem subpath sandboxing (`#D064`) AND `256-bit` `Chunk KV`
//! tenant namespace isolation regardless of untrusted Pod handshake values!

use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::Arc;

use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use zulufs_common::{KvNamespaceId, Result, ZulufsError};
use zulufs_usrbio::UsrbioDaemon;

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

/// Node-resident CSI NodePlugin backed by ONE shared [`UsrbioDaemon`].
pub struct CsiNodeService {
    node_id: String,
    daemon: Arc<UsrbioDaemon>,
    staged: Mutex<HashMap<String, NodeStageVolumeReq>>,
    published: Mutex<HashMap<PathBuf, PublishedPodMount>>,
}

impl CsiNodeService {
    pub fn new(node_id: impl Into<String>, daemon: Arc<UsrbioDaemon>) -> Self {
        Self {
            node_id: node_id.into(),
            daemon,
            staged: Mutex::new(HashMap::new()),
            published: Mutex::new(HashMap::new()),
        }
    }

    pub fn node_id(&self) -> &str {
        &self.node_id
    }

    pub fn node_stage_volume(&self, req: NodeStageVolumeReq) -> Result<()> {
        std::fs::create_dir_all(&req.staging_target_path)?;
        self.staged.lock().insert(req.volume_id.clone(), req);
        Ok(())
    }

    pub fn node_unstage_volume(&self, req: NodeUnstageVolumeReq) -> Result<()> {
        self.staged.lock().remove(&req.volume_id);
        let _ = std::fs::remove_dir(&req.staging_target_path);
        Ok(())
    }

    /// Publishes a volume to a Pod and registers a daemon-enforced per-Pod bound USRBIO listener
    /// (`enforced_mount_subpath` + `enforced_kv_namespace_id`, `ADR-0005`).
    pub fn node_publish_volume(&self, req: NodePublishVolumeReq) -> Result<PublishedPodMount> {
        if let Some(existing) = self.published.lock().get(&req.target_path).cloned() {
            return Ok(existing);
        }
        if req.mount_subpath.contains("..") {
            return Err(ZulufsError::PermissionDenied(format!(
                "invalid mount_subpath '{}' with parent traversal",
                req.mount_subpath
            )));
        }
        std::fs::create_dir_all(&req.target_path)?;
        let pod_usrbio_sock = req
            .pod_usrbio_sock
            .unwrap_or_else(|| req.target_path.join("usrbio.sock"));

        self.daemon.add_bound_listener(
            pod_usrbio_sock.clone(),
            req.mount_subpath.clone(),
            req.kv_namespace_id,
        )?;

        let rec = PublishedPodMount {
            volume_id: req.volume_id,
            pod_uid: req.pod_uid,
            target_path: req.target_path.clone(),
            pod_usrbio_sock,
            mount_subpath: req.mount_subpath,
            kv_namespace_id: req.kv_namespace_id,
        };
        self.published.lock().insert(req.target_path, rec.clone());
        Ok(rec)
    }

    /// Unpublishes a Pod mount, stops its bound listener task, and unlinks its socket (idempotent).
    pub fn node_unpublish_volume(&self, req: NodeUnpublishVolumeReq) -> Result<()> {
        if let Some(rec) = self.published.lock().remove(&req.target_path) {
            self.daemon.remove_bound_listener(&rec.pod_usrbio_sock);
        }
        Ok(())
    }

    pub fn published_count(&self) -> usize {
        self.published.lock().len()
    }
}
