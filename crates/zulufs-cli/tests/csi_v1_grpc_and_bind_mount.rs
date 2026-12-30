//! End-to-end tests for standard Kubernetes CSI v1 Protobuf gRPC services (`csi.v1.Identity`,
//! `csi.v1.Controller`, `csi.v1.Node`) over UNIX domain sockets and shared `Mount Daemon` FUSE
//! subpath bind-mounting + per-Pod bound `usrbio.sock` injection (Issue #18).

use std::collections::{BTreeMap, HashMap, HashSet};
use std::os::unix::fs::{MetadataExt, PermissionsExt};
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::Arc;
use std::time::Duration;

use parking_lot::Mutex;
use tempfile::TempDir;
use tokio::sync::oneshot;
use tonic::Code;
use zulufs_cli::csi::proto::v1::{
    self, CapacityRange, ControllerExpandVolumeRequest, ControllerGetCapabilitiesRequest,
    ControllerPublishVolumeRequest, CreateSnapshotRequest, CreateVolumeRequest,
    DeleteVolumeRequest, GetPluginCapabilitiesRequest, GetPluginInfoRequest,
    NodeGetCapabilitiesRequest, NodeGetInfoRequest, NodeGetVolumeStatsRequest,
    NodePublishVolumeRequest, NodeStageVolumeRequest, NodeUnpublishVolumeRequest,
    NodeUnstageVolumeRequest, ProbeRequest, ValidateVolumeCapabilitiesRequest, VolumeCapability,
    controller_client::ControllerClient,
    identity_client::IdentityClient,
    node_client::NodeClient,
    volume_capability::{AccessMode, AccessType, BlockVolume, MountVolume, access_mode},
};
use zulufs_cli::csi::{
    BindMountOptions, BoundListenerRegistrar, CSI_DRIVER_NAME, CreateVolumeReq,
    CsiControllerService, CsiNodeConfig, CsiNodeService, DeleteVolumeReq, K8S_POD_UID_ATTR,
    K8S_PVC_NAMESPACE_PARAM, MountControlClient, MountControlServer, MountOps,
    NodePublishVolumeReq, NodeStageVolumeReq, NodeUnpublishVolumeReq, NodeUnstageVolumeReq,
    POD_USRBIO_SOCK_FILENAME, VOLUME_CTX_DIR_INO, VOLUME_CTX_KV_NAMESPACE_ID,
    VOLUME_CTX_MOUNT_SUBPATH, VOLUME_CTX_VOLUMES_ROOT, canonicalize_mount_target_parent_only,
    connect_unix_channel, mount_options_is_readonly, mount_options_match, normalize_unix_endpoint,
    parse_csi_mount_flags, parse_mountinfo_entry_options, parse_mountinfo_has_target,
    render_kubernetes_manifests, serve_controller_unix, serve_node_unix, unescape_mountinfo_path,
    validate_clean_absolute_path, validate_mount_subpath, validate_volumes_root,
};
use zulufs_client::{ZulufsClient, ZulufsClientConfig};
use zulufs_common::{HomeShardId, HostId, InodeId, KvNamespaceId, Result, TargetId, ZulufsError};
use zulufs_fuse::{
    MountUpgradeCoordinator, UsrbioBridgeConfig, UsrbioClientBridge, ZulufsVfs, ZulufsVfsConfig,
};
use zulufs_io::IoDriver;
use zulufs_kv::MemoryEngine;
use zulufs_meta::{MetaServer, MetaServerConfig, PlacementConfig};
use zulufs_storage::{
    StorageRpcServer, StorageRpcServerConfig, StorageTarget, StorageTargetConfig,
};
use zulufs_usrbio::{
    UsrbioBackend, UsrbioClient, UsrbioClientConfig, UsrbioDaemon, UsrbioDaemonConfig,
    UsrbioRequest,
};

fn mount_cap() -> VolumeCapability {
    VolumeCapability {
        access_type: Some(AccessType::Mount(MountVolume {
            fs_type: String::new(),
            mount_flags: Vec::new(),
            volume_mount_group: String::new(),
        })),
        access_mode: Some(AccessMode {
            mode: access_mode::Mode::MultiNodeMultiWriter as i32,
        }),
    }
}

fn block_cap() -> VolumeCapability {
    VolumeCapability {
        access_type: Some(AccessType::Block(BlockVolume {})),
        access_mode: Some(AccessMode {
            mode: access_mode::Mode::SingleNodeWriter as i32,
        }),
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum MountOpLog {
    Bind {
        source: PathBuf,
        target: PathBuf,
        readonly: bool,
    },
    MakeSlave {
        target: PathBuf,
    },
    Unmount {
        target: PathBuf,
    },
    DetachUnmount {
        target: PathBuf,
    },
}

#[derive(Debug, Clone)]
struct ActiveMount {
    source: PathBuf,
    readonly: bool,
    options: BindMountOptions,
}

/// Cross-platform test [`MountOps`] that simulates bind-mounts using UNIX symlinks so POSIX file
/// I/O on `target_path` lands in `shared_fuse_mountpoint/<mount_subpath>` and
/// `UsrbioClient::connect(target_path/usrbio.sock)` reaches the real bound `UsrbioDaemon` listener.
#[derive(Default)]
struct SymlinkBindMounter {
    active: Mutex<HashMap<PathBuf, ActiveMount>>,
    ops: Mutex<Vec<MountOpLog>>,
}

impl SymlinkBindMounter {
    fn register_existing_mount(&self, mountpoint: &Path) {
        self.active.lock().insert(
            mountpoint.to_path_buf(),
            ActiveMount {
                source: mountpoint.to_path_buf(),
                readonly: false,
                options: BindMountOptions::default(),
            },
        );
    }

    fn ops(&self) -> Vec<MountOpLog> {
        self.ops.lock().clone()
    }

    fn active_mount(&self, target: &Path) -> Option<ActiveMount> {
        self.active.lock().get(target).cloned()
    }
}

impl MountOps for SymlinkBindMounter {
    fn is_mountpoint(&self, target: &Path) -> Result<bool> {
        Ok(self.active.lock().contains_key(target))
    }

    fn is_bind_mount_of(&self, source: &Path, target: &Path) -> Result<bool> {
        let active = self.active.lock();
        let mut cur = target;
        for _ in 0..8 {
            let Some(m) = active.get(cur) else {
                return Ok(false);
            };
            if m.source == source {
                return Ok(true);
            }
            if m.source == cur {
                return Ok(false);
            }
            cur = &m.source;
        }
        Ok(false)
    }

    fn mount_is_readonly(&self, target: &Path) -> Result<Option<bool>> {
        Ok(self.active.lock().get(target).map(|m| m.readonly))
    }

    fn mount_matches_options(
        &self,
        target: &Path,
        options: BindMountOptions,
    ) -> Result<Option<bool>> {
        Ok(self.active.lock().get(target).map(|m| m.options == options))
    }

    fn make_slave(&self, target: &Path) -> Result<()> {
        self.ops.lock().push(MountOpLog::MakeSlave {
            target: target.to_path_buf(),
        });
        Ok(())
    }

    fn bind_mount(&self, source: &Path, target: &Path, readonly: bool) -> Result<()> {
        self.bind_mount_with_options(source, target, BindMountOptions::with_readonly(readonly))
    }

    fn bind_mount_with_options(
        &self,
        source: &Path,
        target: &Path,
        options: BindMountOptions,
    ) -> Result<()> {
        let readonly = options.readonly;
        let mut active = self.active.lock();
        if let Some(existing) = active.get_mut(target) {
            existing.readonly = readonly;
            existing.options = options;
            return Ok(());
        }
        // Validate source and target exist just like Linux `mount --bind`.
        let src_meta = std::fs::metadata(source)?;
        let tgt_meta = std::fs::symlink_metadata(target)?;
        if src_meta.is_dir() != tgt_meta.is_dir() {
            return Err(ZulufsError::InvalidArgument(format!(
                "bind_mount type mismatch: source {} (dir={}) -> target {} (dir={})",
                source.display(),
                src_meta.is_dir(),
                target.display(),
                tgt_meta.is_dir()
            )));
        }
        if tgt_meta.is_dir() {
            std::fs::remove_dir(target)?;
        } else {
            std::fs::remove_file(target)?;
        }
        std::os::unix::fs::symlink(source, target)?;
        active.insert(
            target.to_path_buf(),
            ActiveMount {
                source: source.to_path_buf(),
                readonly,
                options,
            },
        );
        self.ops.lock().push(MountOpLog::Bind {
            source: source.to_path_buf(),
            target: target.to_path_buf(),
            readonly,
        });
        Ok(())
    }

    fn unmount(&self, target: &Path) -> Result<()> {
        let mut active = self.active.lock();
        if active.remove(target).is_some() {
            if let Ok(meta) = std::fs::symlink_metadata(target)
                && meta.file_type().is_symlink()
            {
                let _ = std::fs::remove_file(target);
            }
            self.ops.lock().push(MountOpLog::Unmount {
                target: target.to_path_buf(),
            });
        }
        Ok(())
    }
}

/// Pure recording [`MountOps`] with optional injectable bind-mount failure (for RWX multi-Pod,
/// read-only, rollback, and restart-recovery tests).
#[derive(Default)]
struct RecordingMounter {
    active: Mutex<HashMap<PathBuf, ActiveMount>>,
    stale_mounts: Mutex<HashSet<PathBuf>>,
    ops: Mutex<Vec<MountOpLog>>,
    fail_on_bind_target_suffix: Mutex<Option<String>>,
    fail_on_unmount_target_suffix: Mutex<Option<String>>,
    fail_on_unmount_errno: Mutex<Option<i32>>,
}

impl RecordingMounter {
    fn mark_stale(&self, target: &Path) {
        self.stale_mounts.lock().insert(target.to_path_buf());
    }

    fn register_existing_mount(&self, mountpoint: &Path) {
        self.active.lock().insert(
            mountpoint.to_path_buf(),
            ActiveMount {
                source: mountpoint.to_path_buf(),
                readonly: false,
                options: BindMountOptions::default(),
            },
        );
    }

    fn unregister_existing_mount(&self, mountpoint: &Path) {
        self.active.lock().remove(mountpoint);
    }

    fn set_fail_on_bind_suffix(&self, suffix: Option<&str>) {
        *self.fail_on_bind_target_suffix.lock() = suffix.map(str::to_owned);
    }

    fn set_fail_on_unmount_suffix(&self, suffix: Option<&str>) {
        *self.fail_on_unmount_target_suffix.lock() = suffix.map(str::to_owned);
        *self.fail_on_unmount_errno.lock() = suffix.map(|_| libc::EBUSY);
    }

    fn set_fail_on_unmount_suffix_with_errno(&self, suffix: Option<&str>, errno: i32) {
        *self.fail_on_unmount_target_suffix.lock() = suffix.map(str::to_owned);
        *self.fail_on_unmount_errno.lock() = suffix.map(|_| errno);
    }

    fn ops(&self) -> Vec<MountOpLog> {
        self.ops.lock().clone()
    }

    fn active_len(&self) -> usize {
        self.active.lock().len()
    }

    fn active_mount(&self, target: &Path) -> Option<ActiveMount> {
        self.active.lock().get(target).cloned()
    }
}

impl MountOps for RecordingMounter {
    fn is_mountpoint(&self, target: &Path) -> Result<bool> {
        Ok(self.active.lock().contains_key(target))
    }

    fn is_bind_mount_of(&self, source: &Path, target: &Path) -> Result<bool> {
        if self.stale_mounts.lock().contains(target) {
            return Ok(false);
        }
        let active = self.active.lock();
        let mut cur = target;
        for _ in 0..8 {
            let Some(m) = active.get(cur) else {
                return Ok(false);
            };
            if m.source == source {
                return Ok(true);
            }
            if m.source == cur {
                return Ok(false);
            }
            cur = &m.source;
        }
        Ok(false)
    }

    fn mount_is_readonly(&self, target: &Path) -> Result<Option<bool>> {
        Ok(self.active.lock().get(target).map(|m| m.readonly))
    }

    fn mount_matches_options(
        &self,
        target: &Path,
        options: BindMountOptions,
    ) -> Result<Option<bool>> {
        Ok(self.active.lock().get(target).map(|m| m.options == options))
    }

    fn make_slave(&self, target: &Path) -> Result<()> {
        self.ops.lock().push(MountOpLog::MakeSlave {
            target: target.to_path_buf(),
        });
        Ok(())
    }

    fn bind_mount(&self, source: &Path, target: &Path, readonly: bool) -> Result<()> {
        self.bind_mount_with_options(source, target, BindMountOptions::with_readonly(readonly))
    }

    fn bind_mount_with_options(
        &self,
        source: &Path,
        target: &Path,
        options: BindMountOptions,
    ) -> Result<()> {
        let readonly = options.readonly;
        if let Some(ref suffix) = *self.fail_on_bind_target_suffix.lock()
            && target.to_string_lossy().ends_with(suffix.as_str())
        {
            return Err(ZulufsError::Io(std::io::Error::other(format!(
                "injected bind_mount failure on {}",
                target.display()
            ))));
        }
        // Verify both source and target exist on disk.
        let _ = std::fs::symlink_metadata(source)?;
        let _ = std::fs::symlink_metadata(target)?;
        self.active.lock().insert(
            target.to_path_buf(),
            ActiveMount {
                source: source.to_path_buf(),
                readonly,
                options,
            },
        );
        self.stale_mounts.lock().remove(target);
        self.ops.lock().push(MountOpLog::Bind {
            source: source.to_path_buf(),
            target: target.to_path_buf(),
            readonly,
        });
        Ok(())
    }

    fn unmount(&self, target: &Path) -> Result<()> {
        if let Some(ref suffix) = *self.fail_on_unmount_target_suffix.lock()
            && target.to_string_lossy().ends_with(suffix.as_str())
        {
            let errno = self.fail_on_unmount_errno.lock().unwrap_or(libc::EBUSY);
            return Err(ZulufsError::Io(std::io::Error::from_raw_os_error(errno)));
        }
        if self.active.lock().remove(target).is_some() {
            self.stale_mounts.lock().remove(target);
            self.ops.lock().push(MountOpLog::Unmount {
                target: target.to_path_buf(),
            });
        }
        Ok(())
    }

    fn detach_unmount(&self, target: &Path) -> Result<()> {
        let _ = self.active.lock().remove(target);
        // Removing a parent directory mount lazily detaches any child submounts under it.
        self.active
            .lock()
            .retain(|k, _| !k.starts_with(target) || k == target);
        self.stale_mounts.lock().retain(|k| !k.starts_with(target));
        self.ops.lock().push(MountOpLog::DetachUnmount {
            target: target.to_path_buf(),
        });
        Ok(())
    }

    fn is_stale_mount(&self, target: &Path) -> bool {
        self.stale_mounts.lock().contains(target)
    }
}

struct TestCluster {
    _tmp: TempDir,
    root: PathBuf,
    meta: Arc<MetaServer<MemoryEngine>>,
    storage_srv: Arc<StorageRpcServer<MemoryEngine>>,
    client: Arc<ZulufsClient>,
    daemon: Arc<UsrbioDaemon>,
}

impl TestCluster {
    async fn start() -> Self {
        let tmp = TempDir::new().expect("tempdir");
        let root = tmp.path().to_path_buf();

        let kv = Arc::new(MemoryEngine::new());
        let meta = MetaServer::start(
            MetaServerConfig {
                placement: PlacementConfig {
                    replication_factor: 1,
                    target_grace_ms: 60_000,
                    ..PlacementConfig::default()
                },
                shards: vec![HomeShardId(0), HomeShardId(1)],
                ..MetaServerConfig::default()
            },
            kv,
        )
        .await
        .expect("start meta");
        let mut members = BTreeMap::new();
        members.insert(1u64, meta.endpoint().clone());
        meta.initialize_cluster(members).await.expect("init meta");
        for _ in 0..80 {
            if meta.placement().is_leader()
                && meta.namespace_shard(HomeShardId(0)).unwrap().is_leader()
                && meta.namespace_shard(HomeShardId(1)).unwrap().is_leader()
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        meta.namespace_shard(HomeShardId(0))
            .unwrap()
            .bootstrap_root()
            .await
            .expect("bootstrap root");
        let ep_str = meta.endpoint().as_str().to_owned();
        for sh in [HomeShardId(0), HomeShardId(1)] {
            meta.placement()
                .register_shard(zulufs_common::PlacementRegisterShardReq {
                    shard_id: sh,
                    endpoints: vec![ep_str.clone()],
                })
                .await
                .expect("register shard");
        }

        let st_cfg = StorageTargetConfig::miniaturized_for_test(root.join("st1"));
        let target = Arc::new(
            StorageTarget::open_with_kv(
                st_cfg,
                Arc::new(MemoryEngine::new()),
                IoDriver::with_default_portable().unwrap(),
            )
            .await
            .expect("open storage"),
        );
        let storage_srv = StorageRpcServer::start(
            StorageRpcServerConfig {
                target_id: TargetId(1),
                host_id: HostId(1),
                bind_addr: "127.0.0.1:0".into(),
                meta_endpoints: vec![meta.endpoint().clone()],
                boot_instance_id: 1,
                heartbeat_interval: Duration::from_millis(200),
            },
            target,
        )
        .await
        .expect("start storage");
        storage_srv.refresh_chain_table().await.expect("refresh ct");

        let client = ZulufsClient::connect(ZulufsClientConfig::new(vec![meta.endpoint().clone()]))
            .await
            .expect("connect client");
        let bridge = UsrbioClientBridge::new(Arc::clone(&client), UsrbioBridgeConfig::default());
        let daemon = UsrbioDaemon::start(
            UsrbioDaemonConfig::new(root.join("default-usrbio.sock")),
            Arc::clone(&bridge) as Arc<dyn UsrbioBackend>,
            Arc::clone(client.router().transport()),
        )
        .await
        .expect("start daemon");

        Self {
            _tmp: tmp,
            root,
            meta,
            storage_srv,
            client,
            daemon,
        }
    }

    async fn shutdown(self) {
        self.daemon.shutdown().await;
        self.client.shutdown();
        self.storage_srv.shutdown();
        self.meta.shutdown().await;
    }
}

async fn wait_for_sock(path: &Path) {
    for _ in 0..100 {
        if path.exists() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("CSI gRPC socket {} did not appear", path.display());
}

#[tokio::test]
async fn csi_v1_grpc_full_lifecycle_identity_controller_node_over_uds() {
    let cluster = TestCluster::start().await;

    let ctrl_sock = cluster.root.join("csi-controller.sock");
    let node_sock = cluster.root.join("csi-node.sock");
    let shared_fuse_mnt = cluster.root.join("shared-fuse-mnt");
    let pod_socket_dir = cluster.root.join("pod-socks");
    std::fs::create_dir_all(&shared_fuse_mnt).unwrap();

    let ctrl_svc = Arc::new(CsiControllerService::new(
        Arc::clone(&cluster.client),
        "csi_vols",
    ));
    let mounter = Arc::new(SymlinkBindMounter::default());
    mounter.register_existing_mount(&shared_fuse_mnt);
    let node_svc = Arc::new(CsiNodeService::with_mounter(
        CsiNodeConfig {
            node_id: "gpu-worker-01".into(),
            shared_fuse_mountpoint: shared_fuse_mnt.clone(),
            pod_socket_dir: pod_socket_dir.clone(),
        },
        Arc::clone(&cluster.daemon),
        Arc::clone(&mounter) as Arc<dyn MountOps>,
    ));

    let (ctrl_sd_tx, ctrl_sd_rx) = oneshot::channel::<()>();
    let (node_sd_tx, node_sd_rx) = oneshot::channel::<()>();

    let ctrl_sock_srv = ctrl_sock.clone();
    let ctrl_handle = tokio::spawn(async move {
        serve_controller_unix(&ctrl_sock_srv, ctrl_svc, async move {
            let _ = ctrl_sd_rx.await;
        })
        .await
    });
    let node_sock_srv = node_sock.clone();
    let node_svc_for_assert = Arc::clone(&node_svc);
    let node_handle = tokio::spawn(async move {
        serve_node_unix(&node_sock_srv, node_svc, async move {
            let _ = node_sd_rx.await;
        })
        .await
    });

    wait_for_sock(&ctrl_sock).await;
    wait_for_sock(&node_sock).await;

    let ctrl_ch = connect_unix_channel(&ctrl_sock).await.expect("ctrl ch");
    let node_ch = connect_unix_channel(&node_sock).await.expect("node ch");

    let mut ctrl_id = IdentityClient::new(ctrl_ch.clone());
    let mut ctrl_client = ControllerClient::new(ctrl_ch);
    let mut node_id = IdentityClient::new(node_ch.clone());
    let mut node_client = NodeClient::new(node_ch);

    // 1. Standard CSI v1 Identity probes on BOTH Controller and Node sockets.
    for id_client in [&mut ctrl_id, &mut node_id] {
        let info = id_client
            .get_plugin_info(GetPluginInfoRequest {})
            .await
            .expect("GetPluginInfo")
            .into_inner();
        assert_eq!(info.name, CSI_DRIVER_NAME);
        assert!(!info.vendor_version.is_empty());

        let caps = id_client
            .get_plugin_capabilities(GetPluginCapabilitiesRequest {})
            .await
            .expect("GetPluginCapabilities")
            .into_inner();
        assert!(caps.capabilities.iter().any(|c| matches!(
            c.r#type,
            Some(v1::plugin_capability::Type::Service(ref s))
                if s.r#type == v1::plugin_capability::service::Type::ControllerService as i32
        )));
        assert!(caps.capabilities.iter().any(|c| matches!(
            c.r#type,
            Some(v1::plugin_capability::Type::VolumeExpansion(ref v))
                if v.r#type == v1::plugin_capability::volume_expansion::Type::Online as i32
        )));

        let probe = id_client
            .probe(ProbeRequest {})
            .await
            .expect("Probe")
            .into_inner();
        assert_eq!(probe.ready, Some(true));
    }

    // 2. Controller capabilities + CreateVolume + ValidateVolumeCapabilities + ExpandVolume.
    let ctrl_caps = ctrl_client
        .controller_get_capabilities(ControllerGetCapabilitiesRequest {})
        .await
        .expect("ControllerGetCapabilities")
        .into_inner();
    assert!(ctrl_caps.capabilities.iter().any(|c| matches!(
        c.r#type,
        Some(v1::controller_service_capability::Type::Rpc(ref r))
            if r.r#type == v1::controller_service_capability::rpc::Type::CreateDeleteVolume as i32
    )));
    assert!(ctrl_caps.capabilities.iter().any(|c| matches!(
        c.r#type,
        Some(v1::controller_service_capability::Type::Rpc(ref r))
            if r.r#type == v1::controller_service_capability::rpc::Type::ExpandVolume as i32
    )));

    let mut params_a = HashMap::new();
    params_a.insert("dirShards".into(), "0,1".into());
    params_a.insert("maxInodes".into(), "500".into());
    params_a.insert("tenantNamespace".into(), "tenant-alpha".into());

    let vol_a = ctrl_client
        .create_volume(CreateVolumeRequest {
            name: "pvc-alpha".into(),
            capacity_range: Some(CapacityRange {
                required_bytes: 2 * 1024 * 1024,
                limit_bytes: 0,
            }),
            volume_capabilities: vec![mount_cap()],
            parameters: params_a.clone(),
            ..Default::default()
        })
        .await
        .expect("CreateVolume alpha")
        .into_inner()
        .volume
        .expect("volume a");
    assert_eq!(vol_a.volume_id, "pvc-alpha");
    assert_eq!(vol_a.capacity_bytes, 2 * 1024 * 1024);
    assert_eq!(
        vol_a
            .volume_context
            .get(VOLUME_CTX_MOUNT_SUBPATH)
            .map(String::as_str),
        Some("csi_vols/pvc-alpha")
    );
    assert!(
        vol_a
            .volume_context
            .contains_key(VOLUME_CTX_KV_NAMESPACE_ID)
    );
    assert!(vol_a.volume_context.contains_key(VOLUME_CTX_DIR_INO));
    assert_eq!(
        vol_a
            .volume_context
            .get(VOLUME_CTX_VOLUMES_ROOT)
            .map(String::as_str),
        Some("csi_vols")
    );

    // Idempotent CreateVolume with same name & capacity succeeds with identical context.
    let vol_a_dup = ctrl_client
        .create_volume(CreateVolumeRequest {
            name: "pvc-alpha".into(),
            capacity_range: Some(CapacityRange {
                required_bytes: 2 * 1024 * 1024,
                limit_bytes: 0,
            }),
            volume_capabilities: vec![mount_cap()],
            parameters: params_a,
            ..Default::default()
        })
        .await
        .expect("idempotent CreateVolume")
        .into_inner()
        .volume
        .unwrap();
    assert_eq!(vol_a_dup.volume_context, vol_a.volume_context);

    // Conflicting larger capacity for same name returns AlreadyExists.
    let conflict = ctrl_client
        .create_volume(CreateVolumeRequest {
            name: "pvc-alpha".into(),
            capacity_range: Some(CapacityRange {
                required_bytes: 8 * 1024 * 1024,
                limit_bytes: 0,
            }),
            volume_capabilities: vec![mount_cap()],
            ..Default::default()
        })
        .await
        .unwrap_err();
    assert_eq!(conflict.code(), Code::AlreadyExists);

    // Create second volume using Kubernetes PVC namespace extra metadata.
    let mut params_b = HashMap::new();
    params_b.insert(K8S_PVC_NAMESPACE_PARAM.into(), "tenant-beta".into());
    let vol_b = ctrl_client
        .create_volume(CreateVolumeRequest {
            name: "pvc-beta".into(),
            capacity_range: Some(CapacityRange {
                required_bytes: 1024 * 1024,
                limit_bytes: 0,
            }),
            volume_capabilities: vec![mount_cap()],
            parameters: params_b,
            ..Default::default()
        })
        .await
        .expect("CreateVolume beta")
        .into_inner()
        .volume
        .expect("volume b");
    assert_ne!(
        vol_a.volume_context.get(VOLUME_CTX_KV_NAMESPACE_ID),
        vol_b.volume_context.get(VOLUME_CTX_KV_NAMESPACE_ID)
    );

    // ValidateVolumeCapabilities: mount confirmed, block rejected, missing volume NotFound.
    let valid_mount = ctrl_client
        .validate_volume_capabilities(ValidateVolumeCapabilitiesRequest {
            volume_id: "pvc-alpha".into(),
            volume_capabilities: vec![mount_cap()],
            volume_context: vol_a.volume_context.clone(),
            ..Default::default()
        })
        .await
        .expect("validate mount")
        .into_inner();
    assert!(valid_mount.confirmed.is_some());

    let valid_block = ctrl_client
        .validate_volume_capabilities(ValidateVolumeCapabilitiesRequest {
            volume_id: "pvc-alpha".into(),
            volume_capabilities: vec![block_cap()],
            ..Default::default()
        })
        .await
        .expect("validate block")
        .into_inner();
    assert!(valid_block.confirmed.is_none());
    assert!(!valid_block.message.is_empty());

    // Malformed capability (missing access_mode) in ValidateVolumeCapabilities returns InvalidArgument.
    let invalid_cap_err = ctrl_client
        .validate_volume_capabilities(ValidateVolumeCapabilitiesRequest {
            volume_id: "pvc-alpha".into(),
            volume_capabilities: vec![VolumeCapability {
                access_type: Some(AccessType::Mount(MountVolume::default())),
                access_mode: None,
            }],
            ..Default::default()
        })
        .await
        .unwrap_err();
    assert_eq!(invalid_cap_err.code(), Code::InvalidArgument);

    // Online ControllerExpandVolume.
    let expanded = ctrl_client
        .controller_expand_volume(ControllerExpandVolumeRequest {
            volume_id: "pvc-alpha".into(),
            capacity_range: Some(CapacityRange {
                required_bytes: 4 * 1024 * 1024,
                limit_bytes: 0,
            }),
            ..Default::default()
        })
        .await
        .expect("expand alpha")
        .into_inner();
    assert_eq!(expanded.capacity_bytes, 4 * 1024 * 1024);
    assert!(!expanded.node_expansion_required);

    // 3. NodeGetInfo & NodeGetCapabilities.
    let ninfo = node_client
        .node_get_info(NodeGetInfoRequest::default())
        .await
        .expect("NodeGetInfo")
        .into_inner();
    assert_eq!(ninfo.node_id, "gpu-worker-01");

    let ncaps = node_client
        .node_get_capabilities(NodeGetCapabilitiesRequest {})
        .await
        .expect("NodeGetCapabilities")
        .into_inner();
    assert!(ncaps.capabilities.iter().any(|c| matches!(
        c.r#type,
        Some(v1::node_service_capability::Type::Rpc(ref r))
            if r.r#type == v1::node_service_capability::rpc::Type::StageUnstageVolume as i32
    )));

    // 4. NodeStageVolume -> ensures subpath under shared FUSE mountpoint & bind-mounts to staging path.
    let stage_a = cluster.root.join("kubelet/stage-alpha");
    node_client
        .node_stage_volume(NodeStageVolumeRequest {
            volume_id: "pvc-alpha".into(),
            staging_target_path: stage_a.to_string_lossy().into_owned(),
            volume_capability: Some(mount_cap()),
            volume_context: vol_a.volume_context.clone(),
            ..Default::default()
        })
        .await
        .expect("NodeStageVolume alpha");
    let fuse_subpath_a = shared_fuse_mnt.join("csi_vols/pvc-alpha");
    assert!(
        fuse_subpath_a.is_dir(),
        "NodeStageVolume must ensure subpath exists under shared FUSE mountpoint"
    );
    assert_eq!(
        mounter.active_mount(&stage_a).map(|m| m.source),
        Some(fuse_subpath_a.clone())
    );
    // Idempotent second NodeStageVolume.
    node_client
        .node_stage_volume(NodeStageVolumeRequest {
            volume_id: "pvc-alpha".into(),
            staging_target_path: stage_a.to_string_lossy().into_owned(),
            volume_capability: Some(mount_cap()),
            volume_context: vol_a.volume_context.clone(),
            ..Default::default()
        })
        .await
        .expect("idempotent NodeStageVolume alpha");

    // 5. NodePublishVolume for Pod A and Pod B (both staged per CSI v1 STAGE_UNSTAGE_VOLUME).
    assert!(
        mounter
            .ops()
            .iter()
            .any(|op| matches!(op, MountOpLog::MakeSlave { target } if target == &stage_a)),
        "NodeStageVolume must mark staging_target_path MS_SLAVE"
    );
    let stage_b = cluster.root.join("kubelet/staging/pvc-beta");
    node_client
        .node_stage_volume(NodeStageVolumeRequest {
            volume_id: "pvc-beta".into(),
            staging_target_path: stage_b.to_string_lossy().into_owned(),
            volume_capability: Some(mount_cap()),
            volume_context: vol_b.volume_context.clone(),
            ..Default::default()
        })
        .await
        .expect("NodeStageVolume beta");

    // Verify provisioned volume directory mode is 0o1777 (non-root Pod writable with sticky-bit
    // cross-UID unlink/rename protection under kernel `default_permissions`) while
    // `volumes_root` stays 0o755.
    let vols_root_attr = cluster
        .client
        .lookup(InodeId::ROOT, "csi_vols")
        .await
        .expect("lookup csi_vols");
    assert_eq!(vols_root_attr.mode & 0o7777, 0o755);
    let vol_a_attr = cluster
        .client
        .lookup(vols_root_attr.inode_id, "pvc-alpha")
        .await
        .expect("lookup pvc-alpha");
    assert_eq!(vol_a_attr.mode & 0o7777, 0o1777);

    let target_a = cluster.root.join("kubelet/pods/pod-a/mount");
    let mut ctx_a = vol_a.volume_context.clone();
    ctx_a.insert(K8S_POD_UID_ATTR.into(), "pod-uid-a".into());
    node_client
        .node_publish_volume(NodePublishVolumeRequest {
            volume_id: "pvc-alpha".into(),
            staging_target_path: stage_a.to_string_lossy().into_owned(),
            target_path: target_a.to_string_lossy().into_owned(),
            volume_capability: Some(mount_cap()),
            readonly: false,
            volume_context: ctx_a.clone(),
            ..Default::default()
        })
        .await
        .expect("NodePublishVolume pod a");

    // Verify pod_socket_dir is 0o700 and the bound host socket file is 0o666 (non-root Pod connectable).
    let pod_dir_mode = std::fs::metadata(&pod_socket_dir)
        .unwrap()
        .permissions()
        .mode()
        & 0o777;
    assert_eq!(pod_dir_mode, 0o700);
    let host_socks: Vec<_> = std::fs::read_dir(&pod_socket_dir)
        .unwrap()
        .filter_map(|e| e.ok())
        .collect();
    assert_eq!(host_socks.len(), 1);
    let sock_mode = std::fs::metadata(host_socks[0].path())
        .unwrap()
        .permissions()
        .mode()
        & 0o777;
    assert_eq!(sock_mode, 0o666);

    let target_b = cluster.root.join("kubelet/pods/pod-b/mount");
    let mut ctx_b = vol_b.volume_context.clone();
    ctx_b.insert(K8S_POD_UID_ATTR.into(), "pod-uid-b".into());
    node_client
        .node_publish_volume(NodePublishVolumeRequest {
            volume_id: "pvc-beta".into(),
            staging_target_path: stage_b.to_string_lossy().into_owned(),
            target_path: target_b.to_string_lossy().into_owned(),
            volume_capability: Some(mount_cap()),
            readonly: false,
            volume_context: ctx_b,
            ..Default::default()
        })
        .await
        .expect("NodePublishVolume pod b");
    assert_eq!(node_svc_for_assert.published_count(), 2);

    // Idempotent retry on Pod A succeeds; conflicting readonly flag returns AlreadyExists.
    node_client
        .node_publish_volume(NodePublishVolumeRequest {
            volume_id: "pvc-alpha".into(),
            staging_target_path: stage_a.to_string_lossy().into_owned(),
            target_path: target_a.to_string_lossy().into_owned(),
            volume_capability: Some(mount_cap()),
            readonly: false,
            volume_context: ctx_a.clone(),
            ..Default::default()
        })
        .await
        .expect("idempotent NodePublishVolume pod a");
    let ro_conflict = node_client
        .node_publish_volume(NodePublishVolumeRequest {
            volume_id: "pvc-alpha".into(),
            staging_target_path: stage_a.to_string_lossy().into_owned(),
            target_path: target_a.to_string_lossy().into_owned(),
            volume_capability: Some(mount_cap()),
            readonly: true,
            volume_context: ctx_a,
            ..Default::default()
        })
        .await
        .unwrap_err();
    assert_eq!(ro_conflict.code(), Code::AlreadyExists);

    // 6. Verify POSIX bind-mount visibility: writes inside Pod A land in shared FUSE subpath!
    std::fs::write(target_a.join("checkpoint.bin"), b"epoch-42-weights").unwrap();
    assert_eq!(
        std::fs::read(fuse_subpath_a.join("checkpoint.bin")).unwrap(),
        b"epoch-42-weights"
    );
    std::fs::write(fuse_subpath_a.join("from-fuse.txt"), b"visible-in-pod").unwrap();
    assert_eq!(
        std::fs::read(target_a.join("from-fuse.txt")).unwrap(),
        b"visible-in-pod"
    );

    // 7. Verify USRBIO Session zero-copy access & strict tenant isolation via `<target_path>/usrbio.sock`!
    let sock_a = target_a.join(POD_USRBIO_SOCK_FILENAME);
    let sock_b = target_b.join(POD_USRBIO_SOCK_FILENAME);
    let spoof_subpath = vol_a.volume_context[VOLUME_CTX_MOUNT_SUBPATH].clone();
    let spoof_kv_ns: u64 = vol_a.volume_context[VOLUME_CTX_KV_NAMESPACE_ID]
        .parse()
        .unwrap();
    tokio::task::spawn_blocking(move || {
        let ca = UsrbioClient::connect(UsrbioClientConfig::new(sock_a)).expect("connect pod a");
        let (fha, _) = ca.create("/train.pt", 0o644, Some(64)).expect("create a");
        ca.pwrite_handle(fha, 0, b"alpha-tensor-data")
            .expect("write a");
        ca.close(fha).expect("close a");

        let mut kv_payload = b"alpha-kvcache-block".to_vec();
        // SAFETY: `kv_payload` is valid readable memory for `kv_payload.len()` bytes.
        unsafe {
            ca.chunk_kv_put_raw(11, 0xDEAD_BEEF, kv_payload.as_ptr(), kv_payload.len(), 1)
                .expect("kv put a");
        }

        // Pod B connects via its own bind-mounted `usrbio.sock` and tries to spoof Pod A!
        let mut cfg_b = UsrbioClientConfig::new(sock_b);
        cfg_b.mount_subpath = spoof_subpath;
        cfg_b.kv_namespace_id = spoof_kv_ns;
        let cb = UsrbioClient::connect(cfg_b).expect("connect pod b");

        assert!(
            cb.stat("/train.pt").is_err(),
            "Pod B must NOT see Pod A's file even when spoofing mount_subpath"
        );
        kv_payload.fill(0);
        // SAFETY: `kv_payload` is valid writable memory for `kv_payload.len()` bytes.
        let got = unsafe {
            cb.chunk_kv_get_into_raw(
                11,
                0xDEAD_BEEF,
                kv_payload.as_mut_ptr(),
                kv_payload.len(),
                1,
            )
            .expect("kv get b")
        };
        assert!(
            got.is_none(),
            "Pod B must NOT read Pod A's Chunk KV even when spoofing kv_namespace_id"
        );
    })
    .await
    .unwrap();

    // 8. NodeUnpublishVolume cleanly unmounts `usrbio.sock` BEFORE `target_path`, removes listener,
    //    and is idempotent on repeat calls.
    node_client
        .node_unpublish_volume(NodeUnpublishVolumeRequest {
            volume_id: "pvc-alpha".into(),
            target_path: target_a.to_string_lossy().into_owned(),
        })
        .await
        .expect("NodeUnpublishVolume pod a");
    assert!(mounter.active_mount(&target_a).is_none());
    assert!(
        mounter
            .active_mount(&target_a.join(POD_USRBIO_SOCK_FILENAME))
            .is_none()
    );

    // Verify unmount order: socket bind-mount unmounted before directory bind-mount.
    let ops = mounter.ops();
    let sock_unmount_idx = ops
        .iter()
        .position(|op| {
            matches!(op, MountOpLog::Unmount { target } if target == &target_a.join(POD_USRBIO_SOCK_FILENAME))
        })
        .expect("socket unmount recorded");
    let dir_unmount_idx = ops
        .iter()
        .position(|op| matches!(op, MountOpLog::Unmount { target } if target == &target_a))
        .expect("dir unmount recorded");
    assert!(
        sock_unmount_idx < dir_unmount_idx,
        "usrbio.sock bind-mount must be unmounted before target_path"
    );

    // Repeat NodeUnpublishVolume is idempotent.
    node_client
        .node_unpublish_volume(NodeUnpublishVolumeRequest {
            volume_id: "pvc-alpha".into(),
            target_path: target_a.to_string_lossy().into_owned(),
        })
        .await
        .expect("idempotent NodeUnpublishVolume pod a");

    node_client
        .node_unpublish_volume(NodeUnpublishVolumeRequest {
            volume_id: "pvc-beta".into(),
            target_path: target_b.to_string_lossy().into_owned(),
        })
        .await
        .expect("NodeUnpublishVolume pod b");
    assert_eq!(node_svc_for_assert.published_count(), 0);

    // Verify host-local pod sockets were cleaned up.
    let remaining_socks: Vec<_> = std::fs::read_dir(&pod_socket_dir)
        .unwrap()
        .filter_map(|e| e.ok())
        .collect();
    assert!(
        remaining_socks.is_empty(),
        "expected all host-local pod sockets unlinked, found {remaining_socks:?}"
    );

    // 9. NodeUnstageVolume cleanly unmounts staging path and is idempotent.
    node_client
        .node_unstage_volume(NodeUnstageVolumeRequest {
            volume_id: "pvc-alpha".into(),
            staging_target_path: stage_a.to_string_lossy().into_owned(),
        })
        .await
        .expect("NodeUnstageVolume alpha");
    assert!(mounter.active_mount(&stage_a).is_none());
    node_client
        .node_unstage_volume(NodeUnstageVolumeRequest {
            volume_id: "pvc-alpha".into(),
            staging_target_path: stage_a.to_string_lossy().into_owned(),
        })
        .await
        .expect("idempotent NodeUnstageVolume alpha");
    node_client
        .node_unstage_volume(NodeUnstageVolumeRequest {
            volume_id: "pvc-beta".into(),
            staging_target_path: stage_b.to_string_lossy().into_owned(),
        })
        .await
        .expect("NodeUnstageVolume beta");

    // 10. DeleteVolume: empty AND non-empty volumes recursively reclaim cleanly & idempotently
    //     for `reclaimPolicy: Delete` PVCs.
    ctrl_client
        .delete_volume(DeleteVolumeRequest {
            volume_id: "pvc-beta".into(),
            ..Default::default()
        })
        .await
        .expect("DeleteVolume beta");
    ctrl_client
        .delete_volume(DeleteVolumeRequest {
            volume_id: "pvc-beta".into(),
            ..Default::default()
        })
        .await
        .expect("idempotent DeleteVolume beta");

    ctrl_client
        .delete_volume(DeleteVolumeRequest {
            volume_id: "pvc-alpha".into(),
            ..Default::default()
        })
        .await
        .expect("recursive DeleteVolume on non-empty pvc-alpha must succeed");
    assert!(
        cluster
            .client
            .lookup(vols_root_attr.inode_id, "pvc-alpha")
            .await
            .is_err(),
        "pvc-alpha directory must be removed after recursive DeleteVolume"
    );

    // 11. Graceful server shutdown cleans up CSI UNIX sockets.
    let _ = ctrl_sd_tx.send(());
    let _ = node_sd_tx.send(());
    ctrl_handle.await.unwrap().expect("ctrl clean shutdown");
    node_handle.await.unwrap().expect("node clean shutdown");
    assert!(!ctrl_sock.exists(), "controller socket must be unlinked");
    assert!(!node_sock.exists(), "node socket must be unlinked");

    cluster.shutdown().await;
}

#[tokio::test]
async fn csi_v1_grpc_validation_errors_and_unimplemented_rpcs() {
    let cluster = TestCluster::start().await;
    let ctrl_sock = cluster.root.join("ctrl-err.sock");
    let node_sock = cluster.root.join("node-err.sock");
    let shared_fuse = cluster.root.join("fuse");
    std::fs::create_dir_all(&shared_fuse).unwrap();

    let ctrl_svc = Arc::new(CsiControllerService::new(
        Arc::clone(&cluster.client),
        "csi_vols",
    ));
    let mounter = Arc::new(RecordingMounter::default());
    mounter.register_existing_mount(&shared_fuse);
    let node_svc = Arc::new(CsiNodeService::with_mounter(
        CsiNodeConfig {
            node_id: "worker-err".into(),
            shared_fuse_mountpoint: shared_fuse.clone(),
            pod_socket_dir: cluster.root.join("socks"),
        },
        Arc::clone(&cluster.daemon),
        Arc::clone(&mounter) as Arc<dyn MountOps>,
    ));

    let (ctrl_sd_tx, ctrl_sd_rx) = oneshot::channel::<()>();
    let (node_sd_tx, node_sd_rx) = oneshot::channel::<()>();
    let cs = ctrl_sock.clone();
    let ch = tokio::spawn(async move {
        serve_controller_unix(&cs, ctrl_svc, async move {
            let _ = ctrl_sd_rx.await;
        })
        .await
    });
    let ns = node_sock.clone();
    let nh = tokio::spawn(async move {
        serve_node_unix(&ns, node_svc, async move {
            let _ = node_sd_rx.await;
        })
        .await
    });

    wait_for_sock(&ctrl_sock).await;
    wait_for_sock(&node_sock).await;

    let mut ctrl = ControllerClient::new(connect_unix_channel(&ctrl_sock).await.unwrap());
    let mut node = NodeClient::new(connect_unix_channel(&node_sock).await.unwrap());

    // Controller validation errors.
    assert_eq!(
        ctrl.create_volume(CreateVolumeRequest::default())
            .await
            .unwrap_err()
            .code(),
        Code::InvalidArgument
    );
    assert_eq!(
        ctrl.create_volume(CreateVolumeRequest {
            name: "v1".into(),
            volume_capabilities: vec![block_cap()],
            ..Default::default()
        })
        .await
        .unwrap_err()
        .code(),
        Code::InvalidArgument
    );
    assert_eq!(
        ctrl.create_volume(CreateVolumeRequest {
            name: "v1".into(),
            volume_capabilities: vec![mount_cap()],
            capacity_range: Some(CapacityRange {
                required_bytes: -1,
                limit_bytes: 0,
            }),
            ..Default::default()
        })
        .await
        .unwrap_err()
        .code(),
        Code::InvalidArgument
    );
    assert_eq!(
        ctrl.create_volume(CreateVolumeRequest {
            name: "v1".into(),
            volume_capabilities: vec![mount_cap()],
            capacity_range: Some(CapacityRange {
                required_bytes: 4096,
                limit_bytes: 1024,
            }),
            ..Default::default()
        })
        .await
        .unwrap_err()
        .code(),
        Code::OutOfRange
    );
    assert_eq!(
        ctrl.create_volume(CreateVolumeRequest {
            name: "../escape".into(),
            volume_capabilities: vec![mount_cap()],
            ..Default::default()
        })
        .await
        .unwrap_err()
        .code(),
        Code::InvalidArgument
    );
    assert_eq!(
        ctrl.delete_volume(DeleteVolumeRequest::default())
            .await
            .unwrap_err()
            .code(),
        Code::InvalidArgument
    );
    assert_eq!(
        ctrl.validate_volume_capabilities(ValidateVolumeCapabilitiesRequest {
            volume_id: "does-not-exist".into(),
            volume_capabilities: vec![mount_cap()],
            ..Default::default()
        })
        .await
        .unwrap_err()
        .code(),
        Code::NotFound
    );
    assert_eq!(
        ctrl.controller_expand_volume(ControllerExpandVolumeRequest {
            volume_id: "does-not-exist".into(),
            capacity_range: Some(CapacityRange {
                required_bytes: 4096,
                limit_bytes: 0,
            }),
            ..Default::default()
        })
        .await
        .unwrap_err()
        .code(),
        Code::NotFound
    );

    // Malformed capabilities (missing access_mode or Unknown mode) return InvalidArgument.
    let bad_mode_cap = VolumeCapability {
        access_type: Some(AccessType::Mount(MountVolume::default())),
        access_mode: Some(AccessMode {
            mode: access_mode::Mode::Unknown as i32,
        }),
    };
    assert_eq!(
        ctrl.create_volume(CreateVolumeRequest {
            name: "v-bad-mode".into(),
            volume_capabilities: vec![bad_mode_cap],
            ..Default::default()
        })
        .await
        .unwrap_err()
        .code(),
        Code::InvalidArgument
    );
    assert_eq!(
        ctrl.controller_expand_volume(ControllerExpandVolumeRequest {
            volume_id: "does-not-exist".into(),
            capacity_range: Some(CapacityRange {
                required_bytes: 4096,
                limit_bytes: 0,
            }),
            volume_capability: Some(block_cap()),
            ..Default::default()
        })
        .await
        .unwrap_err()
        .code(),
        Code::InvalidArgument
    );

    // Optional unimplemented RPCs return Unimplemented.
    assert_eq!(
        ctrl.controller_publish_volume(ControllerPublishVolumeRequest::default())
            .await
            .unwrap_err()
            .code(),
        Code::Unimplemented
    );
    assert_eq!(
        ctrl.create_snapshot(CreateSnapshotRequest::default())
            .await
            .unwrap_err()
            .code(),
        Code::Unimplemented
    );
    assert_eq!(
        node.node_get_volume_stats(NodeGetVolumeStatsRequest::default())
            .await
            .unwrap_err()
            .code(),
        Code::Unimplemented
    );

    // ControllerExpandVolume rejects `{ required_bytes: 0, limit_bytes: 0 }`.
    assert_eq!(
        ctrl.controller_expand_volume(ControllerExpandVolumeRequest {
            volume_id: "does-not-exist".into(),
            capacity_range: Some(CapacityRange {
                required_bytes: 0,
                limit_bytes: 0,
            }),
            ..Default::default()
        })
        .await
        .unwrap_err()
        .code(),
        Code::InvalidArgument
    );

    // CSI v1 opaque `volume_id` rules: non-empty IDs with `/` or `> 255` bytes cannot exist under
    // `<volumes_root>`, so DeleteVolume succeeds idempotently and Validate/Expand return NotFound.
    for opaque_id in ["tenant/slash-id".to_owned(), "x".repeat(300)] {
        ctrl.delete_volume(DeleteVolumeRequest {
            volume_id: opaque_id.clone(),
            ..Default::default()
        })
        .await
        .expect("opaque non-existent volume_id DeleteVolume must succeed");
        assert_eq!(
            ctrl.validate_volume_capabilities(ValidateVolumeCapabilitiesRequest {
                volume_id: opaque_id.clone(),
                volume_capabilities: vec![mount_cap()],
                ..Default::default()
            })
            .await
            .unwrap_err()
            .code(),
            Code::NotFound
        );
        assert_eq!(
            ctrl.controller_expand_volume(ControllerExpandVolumeRequest {
                volume_id: opaque_id,
                capacity_range: Some(CapacityRange {
                    required_bytes: 4096,
                    limit_bytes: 0,
                }),
                ..Default::default()
            })
            .await
            .unwrap_err()
            .code(),
            Code::NotFound
        );
    }

    // Node validation & security errors.
    assert_eq!(
        node.node_stage_volume(NodeStageVolumeRequest::default())
            .await
            .unwrap_err()
            .code(),
        Code::InvalidArgument
    );
    // Empty `staging_target_path` on gRPC NodePublishVolume MUST return InvalidArgument because
    // `STAGE_UNSTAGE_VOLUME` is advertised.
    assert_eq!(
        node.node_publish_volume(NodePublishVolumeRequest {
            volume_id: "vol-1".into(),
            target_path: cluster
                .root
                .join("t-no-stage")
                .to_string_lossy()
                .into_owned(),
            staging_target_path: String::new(),
            volume_capability: Some(mount_cap()),
            ..Default::default()
        })
        .await
        .unwrap_err()
        .code(),
        Code::InvalidArgument
    );
    // Non-empty UNMOUNTED `staging_target_path` MUST return FailedPrecondition (not silent fallback).
    assert_eq!(
        node.node_publish_volume(NodePublishVolumeRequest {
            volume_id: "vol-1".into(),
            target_path: cluster
                .root
                .join("t-unstaged")
                .to_string_lossy()
                .into_owned(),
            staging_target_path: cluster
                .root
                .join("s-not-mounted")
                .to_string_lossy()
                .into_owned(),
            volume_capability: Some(mount_cap()),
            ..Default::default()
        })
        .await
        .unwrap_err()
        .code(),
        Code::FailedPrecondition
    );

    let dummy_stage = cluster.root.join("s-dummy").to_string_lossy().into_owned();
    let mut bad_subpath_ctx = HashMap::new();
    bad_subpath_ctx.insert(VOLUME_CTX_MOUNT_SUBPATH.into(), "../../etc".into());
    assert_eq!(
        node.node_publish_volume(NodePublishVolumeRequest {
            volume_id: "vol-1".into(),
            staging_target_path: dummy_stage.clone(),
            target_path: cluster.root.join("t1").to_string_lossy().into_owned(),
            volume_capability: Some(mount_cap()),
            volume_context: bad_subpath_ctx,
            ..Default::default()
        })
        .await
        .unwrap_err()
        .code(),
        Code::PermissionDenied
    );
    let mut bad_ns_ctx = HashMap::new();
    bad_ns_ctx.insert(VOLUME_CTX_KV_NAMESPACE_ID.into(), "0".into());
    assert_eq!(
        node.node_publish_volume(NodePublishVolumeRequest {
            volume_id: "vol-1".into(),
            staging_target_path: dummy_stage.clone(),
            target_path: cluster.root.join("t2").to_string_lossy().into_owned(),
            volume_capability: Some(mount_cap()),
            volume_context: bad_ns_ctx,
            ..Default::default()
        })
        .await
        .unwrap_err()
        .code(),
        Code::InvalidArgument
    );
    assert_eq!(
        node.node_publish_volume(NodePublishVolumeRequest {
            volume_id: "vol-1".into(),
            staging_target_path: dummy_stage.clone(),
            target_path: cluster.root.join("t3").to_string_lossy().into_owned(),
            volume_capability: Some(block_cap()),
            ..Default::default()
        })
        .await
        .unwrap_err()
        .code(),
        Code::InvalidArgument
    );
    assert_eq!(
        node.node_unpublish_volume(NodeUnpublishVolumeRequest::default())
            .await
            .unwrap_err()
            .code(),
        Code::InvalidArgument
    );
    assert_eq!(
        node.node_unstage_volume(NodeUnstageVolumeRequest::default())
            .await
            .unwrap_err()
            .code(),
        Code::InvalidArgument
    );

    // Symlink attack inside shared FUSE mountpoint must be rejected with PermissionDenied.
    let evil_subpath = shared_fuse.join("csi_volumes/vol-symlink");
    std::fs::create_dir_all(&evil_subpath).unwrap();
    std::os::unix::fs::symlink(
        cluster.root.join("outside-target"),
        evil_subpath.join(POD_USRBIO_SOCK_FILENAME),
    )
    .unwrap();
    let stage_sym = cluster.root.join("s-sym");
    node.node_stage_volume(NodeStageVolumeRequest {
        volume_id: "vol-symlink".into(),
        staging_target_path: stage_sym.to_string_lossy().into_owned(),
        volume_capability: Some(mount_cap()),
        ..Default::default()
    })
    .await
    .expect("stage vol-symlink");
    assert_eq!(
        node.node_publish_volume(NodePublishVolumeRequest {
            volume_id: "vol-symlink".into(),
            staging_target_path: stage_sym.to_string_lossy().into_owned(),
            target_path: cluster.root.join("t-sym").to_string_lossy().into_owned(),
            volume_capability: Some(mount_cap()),
            ..Default::default()
        })
        .await
        .unwrap_err()
        .code(),
        Code::PermissionDenied
    );

    // Unmounted shared FUSE mountpoint must fail with Unavailable and NOT create subpath on local disk.
    mounter.unregister_existing_mount(&shared_fuse);
    let mut unmounted_ctx = HashMap::new();
    unmounted_ctx.insert(
        VOLUME_CTX_MOUNT_SUBPATH.into(),
        "csi_volumes/never-create-on-rootfs".into(),
    );
    assert_eq!(
        node.node_stage_volume(NodeStageVolumeRequest {
            volume_id: "vol-unmounted".into(),
            staging_target_path: cluster
                .root
                .join("stage-unmounted")
                .to_string_lossy()
                .into_owned(),
            volume_capability: Some(mount_cap()),
            volume_context: unmounted_ctx.clone(),
            ..Default::default()
        })
        .await
        .unwrap_err()
        .code(),
        Code::Unavailable
    );
    assert_eq!(
        node.node_publish_volume(NodePublishVolumeRequest {
            volume_id: "vol-unmounted".into(),
            staging_target_path: dummy_stage,
            target_path: cluster
                .root
                .join("pub-unmounted")
                .to_string_lossy()
                .into_owned(),
            volume_capability: Some(mount_cap()),
            volume_context: unmounted_ctx,
            ..Default::default()
        })
        .await
        .unwrap_err()
        .code(),
        Code::Unavailable
    );
    assert!(
        !shared_fuse
            .join("csi_volumes/never-create-on-rootfs")
            .exists(),
        "unmounted shared FUSE mountpoint must never receive local rootfs directory creation"
    );

    // ReadOnlyMany access mode forces readonly bind-mount even when req.readonly == false.
    mounter.register_existing_mount(&shared_fuse);
    let stage_rox = cluster.root.join("s-rox");
    let rox_target = cluster.root.join("t-rox");
    let rox_cap = VolumeCapability {
        access_type: Some(AccessType::Mount(MountVolume::default())),
        access_mode: Some(AccessMode {
            mode: access_mode::Mode::MultiNodeReaderOnly as i32,
        }),
    };
    node.node_stage_volume(NodeStageVolumeRequest {
        volume_id: "vol-rox".into(),
        staging_target_path: stage_rox.to_string_lossy().into_owned(),
        volume_capability: Some(rox_cap.clone()),
        ..Default::default()
    })
    .await
    .expect("stage rox");
    node.node_publish_volume(NodePublishVolumeRequest {
        volume_id: "vol-rox".into(),
        staging_target_path: stage_rox.to_string_lossy().into_owned(),
        target_path: rox_target.to_string_lossy().into_owned(),
        volume_capability: Some(rox_cap),
        readonly: false,
        ..Default::default()
    })
    .await
    .expect("publish rox");
    assert!(
        mounter.active_mount(&rox_target).unwrap().readonly,
        "MultiNodeReaderOnly access_mode must force read-only bind-mount"
    );
    node.node_unpublish_volume(NodeUnpublishVolumeRequest {
        volume_id: "vol-rox".into(),
        target_path: rox_target.to_string_lossy().into_owned(),
    })
    .await
    .expect("unpublish rox");

    let _ = ctrl_sd_tx.send(());
    let _ = node_sd_tx.send(());
    ch.await.unwrap().unwrap();
    nh.await.unwrap().unwrap();
    cluster.shutdown().await;
}

#[tokio::test]
async fn csi_node_readonly_rwx_rollback_and_restart_recovery() {
    let cluster = TestCluster::start().await;
    let shared_fuse = cluster.root.join("shared-fuse");
    let pod_socks = cluster.root.join("pod-socks");
    std::fs::create_dir_all(&shared_fuse).unwrap();

    let mounter = Arc::new(RecordingMounter::default());
    mounter.register_existing_mount(&shared_fuse);
    let cfg = CsiNodeConfig {
        node_id: "worker-rec".into(),
        shared_fuse_mountpoint: shared_fuse.clone(),
        pod_socket_dir: pod_socks.clone(),
    };
    let node = CsiNodeService::with_mounter(
        cfg.clone(),
        Arc::clone(&cluster.daemon),
        Arc::clone(&mounter) as Arc<dyn MountOps>,
    );

    // 1. RWX multi-Pod same-PVC publish + readonly flag on Pod 2.
    let stage = cluster.root.join("stage-rwx");
    node.node_stage_volume(NodeStageVolumeReq {
        volume_id: "vol-rwx".into(),
        staging_target_path: stage.clone(),
        mount_subpath: "csi_vols/vol-rwx".into(),
        kv_namespace_id: KvNamespaceId(42),
    })
    .expect("stage rwx");

    let target1 = cluster.root.join("pod-1/mount");
    let target2 = cluster.root.join("pod-2/mount");
    let pub1 = node
        .node_publish_volume_with_options(
            NodePublishVolumeReq {
                volume_id: "vol-rwx".into(),
                pod_uid: "pod-1".into(),
                target_path: target1.clone(),
                mount_subpath: "csi_vols/vol-rwx".into(),
                kv_namespace_id: KvNamespaceId(42),
                pod_usrbio_sock: None,
            },
            Some(stage.clone()),
            false,
        )
        .expect("publish pod 1 rw");
    let pub2 = node
        .node_publish_volume_with_options(
            NodePublishVolumeReq {
                volume_id: "vol-rwx".into(),
                pod_uid: "pod-2".into(),
                target_path: target2.clone(),
                mount_subpath: "csi_vols/vol-rwx".into(),
                kv_namespace_id: KvNamespaceId(42),
                pod_usrbio_sock: None,
            },
            Some(stage.clone()),
            true,
        )
        .expect("publish pod 2 ro");

    assert_ne!(pub1.host_usrbio_sock, pub2.host_usrbio_sock);
    assert!(!mounter.active_mount(&target1).unwrap().readonly);
    assert!(mounter.active_mount(&target2).unwrap().readonly);
    assert!(
        !mounter
            .active_mount(&target2.join(POD_USRBIO_SOCK_FILENAME))
            .unwrap()
            .readonly
    );

    // Unpublishing Pod 1 must leave Pod 2's bind-mount and host socket untouched.
    node.node_unpublish_volume(NodeUnpublishVolumeReq {
        volume_id: "vol-rwx".into(),
        target_path: target1.clone(),
    })
    .expect("unpublish pod 1");
    assert!(mounter.active_mount(&target1).is_none());
    assert!(mounter.active_mount(&target2).is_some());
    assert!(pub2.host_usrbio_sock.as_ref().unwrap().exists());

    // 2. Rollback on socket bind-mount failure: leaves zero leaked mounts or host sockets!
    let target_fail = cluster.root.join("pod-fail/mount");
    mounter.set_fail_on_bind_suffix(Some(POD_USRBIO_SOCK_FILENAME));
    let fail_res = node.node_publish_volume(NodePublishVolumeReq {
        volume_id: "vol-rwx".into(),
        pod_uid: "pod-fail".into(),
        target_path: target_fail.clone(),
        mount_subpath: "csi_vols/vol-rwx".into(),
        kv_namespace_id: KvNamespaceId(42),
        pod_usrbio_sock: None,
    });
    assert!(fail_res.is_err(), "injected socket bind-mount must fail");
    assert!(
        mounter.active_mount(&target_fail).is_none(),
        "failed publish must roll back target_path bind-mount"
    );
    mounter.set_fail_on_bind_suffix(None);

    // 3. Simulated CSI Node process restart (brand-new CsiNodeService with empty in-memory maps):
    //    - Transient bind-mount failure on `usrbio.sock` during restart recovery MUST NOT unmount
    //      the already-mounted `target2` directory!
    //    - Re-publishing Pod 2 unmounts stale socket bind-mount before binding fresh listener.
    //    - Unpublishing Pod 2 (even with a trailing slash difference) on a freshly restarted
    //      service still cleans up BOTH mounts and deterministic host socket!
    let restarted_node = CsiNodeService::with_mounter(
        cfg.clone(),
        Arc::clone(&cluster.daemon),
        Arc::clone(&mounter) as Arc<dyn MountOps>,
    );
    assert_eq!(restarted_node.published_count(), 0);
    mounter.set_fail_on_bind_suffix(Some(POD_USRBIO_SOCK_FILENAME));
    let transient_err = restarted_node.node_publish_volume_with_options(
        NodePublishVolumeReq {
            volume_id: "vol-rwx".into(),
            pod_uid: "pod-2".into(),
            target_path: target2.clone(),
            mount_subpath: "csi_vols/vol-rwx".into(),
            kv_namespace_id: KvNamespaceId(42),
            pod_usrbio_sock: None,
        },
        Some(stage.clone()),
        true,
    );
    assert!(transient_err.is_err());
    assert!(
        mounter.active_mount(&target2).is_some(),
        "transient failure during restart recovery must NOT unmount an already-mounted target_path"
    );
    mounter.set_fail_on_bind_suffix(None);

    let ops_before = mounter.ops().len();
    // Re-publish with a trailing slash on `target2` to also test path normalization!
    let target2_with_slash = PathBuf::from(format!("{}/", target2.display()));
    restarted_node
        .node_publish_volume_with_options(
            NodePublishVolumeReq {
                volume_id: "vol-rwx".into(),
                pod_uid: "pod-2".into(),
                target_path: target2_with_slash,
                mount_subpath: "csi_vols/vol-rwx".into(),
                kv_namespace_id: KvNamespaceId(42),
                pod_usrbio_sock: None,
            },
            Some(stage.clone()),
            true,
        )
        .expect("re-publish after restart");
    assert!(
        mounter.ops()[ops_before..].iter().any(|op| matches!(
            op,
            MountOpLog::Bind { target, .. } if target == &target2.join(POD_USRBIO_SOCK_FILENAME)
        )),
        "restart recovery must bind fresh usrbio.sock after clearing stale mount"
    );

    let restarted_node_2 = CsiNodeService::with_mounter(
        cfg,
        Arc::clone(&cluster.daemon),
        Arc::clone(&mounter) as Arc<dyn MountOps>,
    );
    restarted_node_2
        .node_unpublish_volume(NodeUnpublishVolumeReq {
            volume_id: "vol-rwx".into(),
            target_path: target2.clone(),
        })
        .expect("restart-resilient unpublish pod 2");
    assert!(mounter.active_mount(&target2).is_none());
    assert!(
        !pub2.host_usrbio_sock.as_ref().unwrap().exists(),
        "deterministic host socket must be unlinked even after CSI Node restart"
    );
    restarted_node_2
        .node_unstage_volume(zulufs_cli::csi::NodeUnstageVolumeReq {
            volume_id: "vol-rwx".into(),
            staging_target_path: stage,
        })
        .expect("restart-resilient unstage");
    // Only the pre-registered `shared_fuse` mountpoint remains active.
    assert_eq!(mounter.active_len(), 1);

    cluster.shutdown().await;
}

#[tokio::test]
async fn csi_controller_restart_quota_preservation_and_delete_placeholder_cleanup() {
    let cluster = TestCluster::start().await;
    let ctrl_sock = cluster.root.join("ctrl-dur.sock");

    // 1. Initial controller creates a volume with capacity + maxInodes quota.
    let ctrl1 = Arc::new(CsiControllerService::new(
        Arc::clone(&cluster.client),
        "csi_vols",
    ));
    let info = ctrl1
        .create_volume(zulufs_cli::csi::CreateVolumeReq {
            volume_id: "pvc-durable".into(),
            capacity_bytes: 2 * 1024 * 1024,
            max_inodes: 777,
            dir_shards: vec![HomeShardId(0), HomeShardId(1)],
            tenant_namespace: Some("ns-dur".into()),
        })
        .await
        .expect("create pvc-durable");

    // 2. Simulate Controller restart (brand-new CsiControllerService with empty in-memory map).
    let ctrl2 = Arc::new(CsiControllerService::new(
        Arc::clone(&cluster.client),
        "csi_vols",
    ));
    let ctrl2_srv = Arc::clone(&ctrl2);
    let (sd_tx, sd_rx) = oneshot::channel::<()>();
    let cs = ctrl_sock.clone();
    let srv_handle = tokio::spawn(async move {
        serve_controller_unix(&cs, ctrl2_srv, async move {
            let _ = sd_rx.await;
        })
        .await
    });
    wait_for_sock(&ctrl_sock).await;
    let mut client = ControllerClient::new(connect_unix_channel(&ctrl_sock).await.unwrap());

    // After restart, conflicting larger capacity MUST still return AlreadyExists (via persisted DirQuota).
    let larger_err = client
        .create_volume(CreateVolumeRequest {
            name: "pvc-durable".into(),
            capacity_range: Some(CapacityRange {
                required_bytes: 8 * 1024 * 1024,
                limit_bytes: 0,
            }),
            volume_capabilities: vec![mount_cap()],
            ..Default::default()
        })
        .await
        .unwrap_err();
    assert_eq!(larger_err.code(), Code::AlreadyExists);

    // After restart, limit_bytes smaller than persisted 2 MiB MUST return AlreadyExists.
    let limit_err = client
        .create_volume(CreateVolumeRequest {
            name: "pvc-durable".into(),
            capacity_range: Some(CapacityRange {
                required_bytes: 1024 * 1024,
                limit_bytes: 1024 * 1024,
            }),
            volume_capabilities: vec![mount_cap()],
            ..Default::default()
        })
        .await
        .unwrap_err();
    assert_eq!(limit_err.code(), Code::AlreadyExists);

    // ControllerExpandVolume with limit_bytes < existing capacity returns OutOfRange.
    let exp_oor = client
        .controller_expand_volume(ControllerExpandVolumeRequest {
            volume_id: "pvc-durable".into(),
            capacity_range: Some(CapacityRange {
                required_bytes: 1024 * 1024,
                limit_bytes: 1024 * 1024,
            }),
            ..Default::default()
        })
        .await
        .unwrap_err();
    assert_eq!(exp_oor.code(), Code::OutOfRange);

    // Expanding after restart MUST preserve persisted `max_inodes = 777`!
    let expanded = client
        .controller_expand_volume(ControllerExpandVolumeRequest {
            volume_id: "pvc-durable".into(),
            capacity_range: Some(CapacityRange {
                required_bytes: 6 * 1024 * 1024,
                limit_bytes: 0,
            }),
            ..Default::default()
        })
        .await
        .expect("expand after restart")
        .into_inner();
    assert_eq!(expanded.capacity_bytes, 6 * 1024 * 1024);
    let persisted_quota = cluster
        .client
        .get_dir_quota(info.dir_ino)
        .await
        .expect("get_dir_quota")
        .expect("quota present");
    assert_eq!(persisted_quota.max_bytes, 6 * 1024 * 1024);
    assert_eq!(persisted_quota.max_inodes, 777);

    // After restart, expand_volume must NOT fabricate & cache `kv_namespace_id` in `ctrl2`.
    assert!(
        ctrl2.get_volume("pvc-durable").is_none(),
        "post-restart expand_volume must not cache fabricated kv_namespace_id"
    );

    // 3. Recursive DeleteVolume for `reclaimPolicy: Delete` PVCs:
    //    Removes nested subdirectories, regular files, symlinks, and CSI `usrbio.sock`
    //    placeholders bottom-up without wedging on `DirectoryNotEmpty`.
    let _sock_placeholder = cluster
        .client
        .create(info.dir_ino, POD_USRBIO_SOCK_FILENAME, 0o644, None)
        .await
        .expect("create 0-byte usrbio.sock placeholder in metadata");
    let _user_file = cluster
        .client
        .create(info.dir_ino, "user-data.bin", 0o644, None)
        .await
        .expect("create user file");
    let nested_dir = cluster
        .client
        .mkdir(info.dir_ino, "checkpoints", 0o755)
        .await
        .expect("mkdir checkpoints");
    let deep_dir = cluster
        .client
        .mkdir(nested_dir.inode_id, "step-100", 0o755)
        .await
        .expect("mkdir step-100");
    let (deep_fh, _) = cluster
        .client
        .create(deep_dir.inode_id, "weights.safetensors", 0o644, None)
        .await
        .expect("create deep file");
    cluster
        .client
        .pwrite(&deep_fh, 0, b"weights")
        .await
        .expect("pwrite deep file");
    cluster.client.close(&deep_fh).await.expect("close deep");
    cluster
        .client
        .symlink(nested_dir.inode_id, "latest", "step-100")
        .await
        .expect("create symlink");

    client
        .delete_volume(DeleteVolumeRequest {
            volume_id: "pvc-durable".into(),
            ..Default::default()
        })
        .await
        .expect("recursive DeleteVolume must reclaim non-empty PVC with nested dirs & symlinks");
    assert!(
        !ctrl2.volume_exists("pvc-durable").await.unwrap(),
        "recursively deleted PVC must no longer exist"
    );

    // 4. Non-empty file named `usrbio.sock` is also reclaimed cleanly on DeleteVolume.
    let info_nonempty = ctrl1
        .create_volume(zulufs_cli::csi::CreateVolumeReq {
            volume_id: "pvc-nonempty-sock".into(),
            capacity_bytes: 1024 * 1024,
            max_inodes: 0,
            dir_shards: vec![],
            tenant_namespace: None,
        })
        .await
        .expect("create pvc-nonempty-sock");
    let (sock_fh, _) = cluster
        .client
        .create(info_nonempty.dir_ino, POD_USRBIO_SOCK_FILENAME, 0o644, None)
        .await
        .expect("create non-empty usrbio.sock");
    cluster
        .client
        .pwrite(&sock_fh, 0, b"user-content")
        .await
        .expect("write non-empty usrbio.sock");
    cluster
        .client
        .close(&sock_fh)
        .await
        .expect("close non-empty usrbio.sock");
    client
        .delete_volume(DeleteVolumeRequest {
            volume_id: "pvc-nonempty-sock".into(),
            ..Default::default()
        })
        .await
        .expect("recursive DeleteVolume must reclaim volume with non-empty usrbio.sock");
    assert!(!ctrl1.volume_exists("pvc-nonempty-sock").await.unwrap());

    let _ = sd_tx.send(());
    srv_handle.await.unwrap().unwrap();
    cluster.shutdown().await;
}

#[tokio::test]
async fn csi_node_concurrent_same_target_returns_aborted() {
    struct BlockingBindMounter {
        shared_fuse: PathBuf,
        stage_path: PathBuf,
        entered_tx: Mutex<Option<std::sync::mpsc::Sender<()>>>,
        release_rx: Mutex<Option<std::sync::mpsc::Receiver<()>>>,
    }

    impl MountOps for BlockingBindMounter {
        fn is_mountpoint(&self, target: &Path) -> Result<bool> {
            Ok(target == self.shared_fuse || target == self.stage_path)
        }

        fn is_bind_mount_of(&self, _source: &Path, target: &Path) -> Result<bool> {
            Ok(target == self.stage_path)
        }

        fn bind_mount(&self, _source: &Path, target: &Path, _readonly: bool) -> Result<()> {
            if target != self.stage_path
                && !target.to_string_lossy().ends_with(POD_USRBIO_SOCK_FILENAME)
                && let Some(tx) = self.entered_tx.lock().take()
            {
                let _ = tx.send(());
                if let Some(rx) = self.release_rx.lock().take() {
                    let _ = rx.recv();
                }
            }
            Ok(())
        }

        fn unmount(&self, _target: &Path) -> Result<()> {
            Ok(())
        }
    }

    let cluster = TestCluster::start().await;
    let shared_fuse = cluster.root.join("fuse-conc");
    let stage = cluster.root.join("stage-conc");
    std::fs::create_dir_all(&shared_fuse).unwrap();
    std::fs::create_dir_all(&stage).unwrap();
    let (entered_tx, entered_rx) = std::sync::mpsc::channel();
    let (release_tx, release_rx) = std::sync::mpsc::channel();

    let mounter = Arc::new(BlockingBindMounter {
        shared_fuse: shared_fuse.clone(),
        stage_path: stage.clone(),
        entered_tx: Mutex::new(Some(entered_tx)),
        release_rx: Mutex::new(Some(release_rx)),
    });
    let node_svc = Arc::new(CsiNodeService::with_mounter(
        CsiNodeConfig {
            node_id: "worker-conc".into(),
            shared_fuse_mountpoint: shared_fuse,
            pod_socket_dir: cluster.root.join("socks-conc"),
        },
        Arc::clone(&cluster.daemon),
        mounter as Arc<dyn MountOps>,
    ));

    let node_sock = cluster.root.join("node-conc.sock");
    let (sd_tx, sd_rx) = oneshot::channel::<()>();
    let ns = node_sock.clone();
    let nh = tokio::spawn(async move {
        serve_node_unix(&ns, node_svc, async move {
            let _ = sd_rx.await;
        })
        .await
    });
    wait_for_sock(&node_sock).await;

    let ch = connect_unix_channel(&node_sock).await.unwrap();
    let mut c1 = NodeClient::new(ch.clone());
    let mut c2 = NodeClient::new(ch);

    let target = cluster.root.join("pod-conc/mount");
    let target_str = target.to_string_lossy().into_owned();
    let stage_str = stage.to_string_lossy().into_owned();
    let req1 = NodePublishVolumeRequest {
        volume_id: "vol-conc".into(),
        staging_target_path: stage_str.clone(),
        target_path: target_str.clone(),
        volume_capability: Some(mount_cap()),
        ..Default::default()
    };
    let req2 = NodePublishVolumeRequest {
        volume_id: "vol-conc".into(),
        staging_target_path: stage_str,
        target_path: format!("{target_str}/"),
        volume_capability: Some(mount_cap()),
        ..Default::default()
    };

    let h1 = tokio::spawn(async move { c1.node_publish_volume(req1).await });
    tokio::task::spawn_blocking(move || entered_rx.recv().expect("entered bind_mount"))
        .await
        .unwrap();

    // Overlapping publish on the same normalized target_path must fail immediately with Aborted.
    let conflict = c2.node_publish_volume(req2).await.unwrap_err();
    assert_eq!(conflict.code(), Code::Aborted);

    release_tx.send(()).unwrap();
    h1.await.unwrap().expect("first publish completes");

    let _ = sd_tx.send(());
    nh.await.unwrap().unwrap();
    cluster.shutdown().await;
}

#[test]
fn mountinfo_parser_subpath_validation_endpoint_and_manifests_cli() {
    // 1. `/proc/self/mountinfo` parser unit checks (cross-platform).
    let sample_mountinfo = "\
36 25 0:31 / /var/lib/zulufs/mnt rw,relatime shared:1 - fuse.zulufs zulufs rw
37 36 0:31 /csi_vols/pvc-1 /var/lib/kubelet/pods/u1/volumes/kubernetes.io~csi/pvc-1/mount rw,relatime shared:1 - fuse.zulufs zulufs rw
38 37 0:24 /pods/abc.sock /var/lib/kubelet/pods/u1/volumes/kubernetes.io~csi/pvc-1/mount/usrbio.sock rw,nosuid - tmpfs tmpfs rw
39 25 0:31 /csi_vols/with\\040space /var/lib/zulufs/mnt\\040dir/sub\\134x rw - fuse.zulufs zulufs rw
";
    assert_eq!(
        unescape_mountinfo_path(r"/var/lib/zulufs/mnt\040dir/sub\134x"),
        r"/var/lib/zulufs/mnt dir/sub\x"
    );
    assert!(parse_mountinfo_has_target(
        sample_mountinfo,
        Path::new("/var/lib/zulufs/mnt"),
        None
    ));
    assert!(parse_mountinfo_has_target(
        sample_mountinfo,
        Path::new("/var/lib/zulufs/mnt/"),
        None
    ));
    assert!(parse_mountinfo_has_target(
        sample_mountinfo,
        Path::new("/var/lib//zulufs/mnt/"),
        None
    ));
    assert!(!parse_mountinfo_has_target(
        sample_mountinfo,
        Path::new("/var/lib/zulufs/mnt2"),
        None
    ));
    assert!(parse_mountinfo_has_target(
        sample_mountinfo,
        Path::new("/var/lib/kubelet/pods/u1/volumes/kubernetes.io~csi/pvc-1/mount/usrbio.sock"),
        None
    ));
    assert!(parse_mountinfo_has_target(
        sample_mountinfo,
        Path::new(r"/var/lib/zulufs/mnt dir/sub\x"),
        None
    ));

    // 1b. `/proc/self/mountinfo` VFS mount option & overmount parsing checks.
    let overmount_info = "\
36 25 0:31 / /var/lib/zulufs/mnt rw,nosuid,nodev,relatime shared:1 - fuse.zulufs zulufs rw
41 36 0:31 /csi_vols/pvc-1 /var/lib/kubelet/pods/u1/mount rw,nosuid,nodev,relatime shared:1 - fuse.zulufs zulufs rw
42 41 0:31 /csi_vols/pvc-1 /var/lib/kubelet/pods/u1/mount ro,nosuid,nodev,relatime shared:1 - fuse.zulufs zulufs ro
";
    let opts = parse_mountinfo_entry_options(
        overmount_info,
        Path::new("/var/lib/kubelet/pods/u1/mount"),
        None,
    )
    .expect("topmost overmount entry");
    assert!(mount_options_is_readonly(&opts));
    assert!(opts.iter().any(|o| o == "nosuid"));
    assert!(opts.iter().any(|o| o == "nodev"));
    let root_opts =
        parse_mountinfo_entry_options(overmount_info, Path::new("/var/lib/zulufs/mnt"), None)
            .expect("fuse mount entry");
    assert!(!mount_options_is_readonly(&root_opts));

    // 2. Subpath & endpoint normalization checks.
    assert_eq!(
        normalize_unix_endpoint("unix:///csi/csi.sock"),
        PathBuf::from("/csi/csi.sock")
    );
    assert_eq!(
        normalize_unix_endpoint("unix:/csi/csi.sock"),
        PathBuf::from("/csi/csi.sock")
    );
    assert_eq!(
        normalize_unix_endpoint("/var/run/zulufs/csi.sock"),
        PathBuf::from("/var/run/zulufs/csi.sock")
    );
    assert_eq!(
        validate_mount_subpath("csi_volumes/pvc-123").unwrap(),
        PathBuf::from("csi_volumes/pvc-123")
    );
    assert!(validate_mount_subpath("").is_err());
    assert!(validate_mount_subpath("/abs/path").is_err());
    assert!(validate_mount_subpath("../escape").is_err());
    assert!(validate_mount_subpath("a/../b").is_err());
    assert!(validate_mount_subpath(".").is_err());
    assert!(validate_mount_subpath("a\0b").is_err());

    // 3. Rendered Kubernetes manifests include unified mount-ctl socket, HostToContainer/Bidirectional
    //    propagation, ClusterFirstWithHostNet, --allow-other, /dev/shm, and official CSI sidecars.
    let yaml =
        render_kubernetes_manifests("zulufs-system", "ghcr.io/wayslog/zulufs:v1", "meta:7001");
    for needle in [
        "kind: CSIDriver",
        "kind: StorageClass",
        "allowVolumeExpansion: true",
        "kind: ServiceAccount",
        "kind: ClusterRole",
        "kind: ClusterRoleBinding",
        "kind: StatefulSet",
        "kind: DaemonSet",
        "dnsPolicy: ClusterFirstWithHostNet",
        "csi-provisioner",
        "csi-resizer",
        "csi-node-driver-registrar",
        "livenessprobe",
        "--endpoint=unix:///csi/csi.sock",
        "--csi-ctl-sock=/var/run/zulufs/mount-ctl.sock",
        "--mount-ctl-sock=/var/run/zulufs/mount-ctl.sock",
        "--allow-other",
        "--mountpoint=/var/lib/zulufs/mnt",
        "--fuse-mountpoint=/var/lib/zulufs/mnt",
        "--pod-socket-dir=/var/run/zulufs/pods",
        "mountPath: /var/lib/zulufs\n",
        "path: /var/lib/zulufs\n",
        "mountPropagation: Bidirectional",
        "mountPropagation: HostToContainer",
        "mountPath: /dev/shm",
        "medium: Memory",
        "/var/lib/kubelet/plugins/csi.zulufs.io",
        "/var/lib/kubelet/plugins_registry",
        "zulufs-fd-holder",
        "--fd-holder-sock=",
        "port: 9808",
        "port: 9809",
        "\"update\"",
        "\"pods\"",
        "\"csinodes\"",
    ] {
        assert!(
            yaml.contains(needle),
            "rendered manifest missing '{needle}'"
        );
    }
    assert!(
        !yaml.contains("port: healthz"),
        "driver container livenessProbe must use numeric port matching liveness-probe sidecar"
    );
    assert!(
        !yaml.contains("csi-usrbio.sock"),
        "zulufs-csi-node must NOT boot a second UsrbioDaemon; it delegates via --mount-ctl-sock"
    );
    assert!(
        !yaml.contains("dirShards:"),
        "default StorageClass must not hardcode dirShards incompatible with single-shard zulufs-meta"
    );
    assert!(
        !yaml.contains("mountPath: /var/lib/zulufs/mnt"),
        "DaemonSet must mount parent /var/lib/zulufs rather than FUSE mountpoint /var/lib/zulufs/mnt directly"
    );
    assert!(
        !yaml.contains("path: /var/lib/zulufs/mnt"),
        "DaemonSet hostPath must point to parent /var/lib/zulufs so ENOTCONN never wedges container restart"
    );
    // `zulufs-mount` `/var/lib/zulufs` and `zulufs-csi-node` `/var/lib/kubelet` are Bidirectional (2),
    // while `zulufs-csi-node` `/var/lib/zulufs` is HostToContainer (1) to avoid MS_SHARED RWX overmounts.
    assert_eq!(
        yaml.matches("mountPropagation: Bidirectional").count(),
        2,
        "expected exactly 2 Bidirectional volumeMounts (zulufs-mount FUSE parent + zulufs-csi-node kubelet)"
    );
    assert_eq!(
        yaml.matches("mountPropagation: HostToContainer").count(),
        1,
        "expected HostToContainer mountPropagation on zulufs-csi-node /var/lib/zulufs"
    );

    // 4. `zulufs-csi` and `zulufs-mount` binary CLI smoke checks.
    let bin = env!("CARGO_BIN_EXE_zulufs-csi");
    let node_help = Command::new(bin)
        .args(["node", "--help"])
        .output()
        .expect("zulufs-csi node --help");
    assert!(node_help.status.success());
    let help_txt = String::from_utf8_lossy(&node_help.stdout);
    assert!(help_txt.contains("--mount-ctl-sock"));
    assert!(help_txt.contains("--fuse-mountpoint"));
    assert!(help_txt.contains("--pod-socket-dir"));

    let mount_bin = env!("CARGO_BIN_EXE_zulufs-mount");
    let mount_help = Command::new(mount_bin)
        .arg("--help")
        .output()
        .expect("zulufs-mount --help");
    assert!(mount_help.status.success());
    let mount_help_txt = String::from_utf8_lossy(&mount_help.stdout);
    assert!(mount_help_txt.contains("--csi-ctl-sock"));
    assert!(mount_help_txt.contains("--allow-other"));

    let rendered = Command::new(bin)
        .args([
            "render-manifests",
            "--namespace",
            "ai-prod",
            "--image",
            "zulufs:test",
            "--meta-endpoints",
            "meta-0:7001",
        ])
        .output()
        .expect("zulufs-csi render-manifests");
    assert!(rendered.status.success());
    let rendered_txt = String::from_utf8_lossy(&rendered.stdout);
    assert!(rendered_txt.contains("namespace: ai-prod"));
    assert!(rendered_txt.contains("mountPropagation: Bidirectional"));
}

#[tokio::test]
async fn csi_security_hardening_readonly_usrbio_staging_escape_symlinks_and_controller_races() {
    let cluster = TestCluster::start().await;
    let shared_fuse = cluster.root.join("fuse-sec");
    let outside_dir = cluster.root.join("outside-host");
    let pod_socks = cluster.root.join("socks-sec");
    std::fs::create_dir_all(&shared_fuse).unwrap();
    std::fs::create_dir_all(&outside_dir).unwrap();

    // 1. Concurrent first-time CreateVolume calls before `volumes_root` exists must BOTH succeed,
    //    and `CreateVolume` with `{ required_bytes: 0, limit_bytes: 10 MiB }` against an existing
    //    2 MiB volume must succeed idempotently (CSI CapacityRange semantics).
    let ctrl_svc = Arc::new(CsiControllerService::new(
        Arc::clone(&cluster.client),
        "csi_fresh_root",
    ));
    let ctrl_sock = cluster.root.join("ctrl-sec.sock");
    let (ctrl_sd_tx, ctrl_sd_rx) = oneshot::channel::<()>();
    let cs = ctrl_sock.clone();
    let ctrl_h = tokio::spawn(async move {
        serve_controller_unix(&cs, ctrl_svc, async move {
            let _ = ctrl_sd_rx.await;
        })
        .await
    });
    wait_for_sock(&ctrl_sock).await;

    let ch_c = connect_unix_channel(&ctrl_sock).await.unwrap();
    let mut c_a = ControllerClient::new(ch_c.clone());
    let mut c_b = ControllerClient::new(ch_c);

    // Calling ValidateVolumeCapabilities / DeleteVolume before `volumes_root` exists must NOT create it.
    let v_missing = c_a
        .validate_volume_capabilities(ValidateVolumeCapabilitiesRequest {
            volume_id: "nonexistent".into(),
            volume_capabilities: vec![mount_cap()],
            ..Default::default()
        })
        .await
        .unwrap_err();
    assert_eq!(v_missing.code(), Code::NotFound);
    c_a.delete_volume(DeleteVolumeRequest {
        volume_id: "nonexistent".into(),
        ..Default::default()
    })
    .await
    .expect("idempotent delete before root exists");
    assert!(
        cluster
            .client
            .lookup(zulufs_common::InodeId::ROOT, "csi_fresh_root")
            .await
            .is_err(),
        "read-only/delete checks must not lazily create volumes_root"
    );

    let (res_a, res_b) = tokio::join!(
        c_a.create_volume(CreateVolumeRequest {
            name: "pvc-race-a".into(),
            capacity_range: Some(CapacityRange {
                required_bytes: 2 * 1024 * 1024,
                limit_bytes: 0,
            }),
            volume_capabilities: vec![mount_cap()],
            ..Default::default()
        }),
        c_b.create_volume(CreateVolumeRequest {
            name: "pvc-race-b".into(),
            capacity_range: Some(CapacityRange {
                required_bytes: 2 * 1024 * 1024,
                limit_bytes: 0,
            }),
            volume_capabilities: vec![mount_cap()],
            ..Default::default()
        }),
    );
    let vol_a = res_a
        .expect("concurrent create A")
        .into_inner()
        .volume
        .unwrap();
    let _vol_b = res_b
        .expect("concurrent create B")
        .into_inner()
        .volume
        .unwrap();

    // CSI CapacityRange: required_bytes=0, limit_bytes=10 MiB matches existing 2 MiB volume!
    let retry_limit_only = c_a
        .create_volume(CreateVolumeRequest {
            name: "pvc-race-a".into(),
            capacity_range: Some(CapacityRange {
                required_bytes: 0,
                limit_bytes: 10 * 1024 * 1024,
            }),
            volume_capabilities: vec![mount_cap()],
            ..Default::default()
        })
        .await
        .expect("idempotent CreateVolume with required_bytes=0 and higher limit_bytes must succeed")
        .into_inner()
        .volume
        .unwrap();
    assert_eq!(retry_limit_only.capacity_bytes, 2 * 1024 * 1024);

    // 2. Start Node plugin with SymlinkBindMounter so USRBIO sockets work end-to-end.
    let sym_mounter = Arc::new(SymlinkBindMounter::default());
    sym_mounter.register_existing_mount(&shared_fuse);
    // Simulate a pre-existing host root mountpoint (like `/`) and another tenant's staged mount.
    let fake_host_root = cluster.root.join("fake-host-root");
    std::fs::create_dir_all(&fake_host_root).unwrap();
    sym_mounter.register_existing_mount(&fake_host_root);

    let node_cfg = CsiNodeConfig {
        node_id: "worker-sec".into(),
        shared_fuse_mountpoint: shared_fuse.clone(),
        pod_socket_dir: pod_socks.clone(),
    };
    let node_svc = Arc::new(CsiNodeService::with_mounter(
        node_cfg.clone(),
        Arc::clone(&cluster.daemon),
        Arc::clone(&sym_mounter) as Arc<dyn MountOps>,
    ));
    let node_sock = cluster.root.join("node-sec.sock");
    let (node_sd_tx, node_sd_rx) = oneshot::channel::<()>();
    let ns = node_sock.clone();
    let node_h = tokio::spawn(async move {
        serve_node_unix(&ns, node_svc, async move {
            let _ = node_sd_rx.await;
        })
        .await
    });
    wait_for_sock(&node_sock).await;
    let mut node_client = NodeClient::new(connect_unix_channel(&node_sock).await.unwrap());

    // 2a. Relative target_path / staging_target_path must be rejected with InvalidArgument.
    let rel_stage = node_client
        .node_stage_volume(NodeStageVolumeRequest {
            volume_id: "pvc-race-a".into(),
            staging_target_path: "relative/stage".into(),
            volume_capability: Some(mount_cap()),
            volume_context: vol_a.volume_context.clone(),
            ..Default::default()
        })
        .await
        .unwrap_err();
    assert_eq!(rel_stage.code(), Code::InvalidArgument);

    let rel_pub = node_client
        .node_publish_volume(NodePublishVolumeRequest {
            volume_id: "pvc-race-a".into(),
            target_path: "relative/target".into(),
            volume_capability: Some(mount_cap()),
            volume_context: vol_a.volume_context.clone(),
            ..Default::default()
        })
        .await
        .unwrap_err();
    assert_eq!(rel_pub.code(), Code::InvalidArgument);

    // 2b. Arbitrary mounted `staging_target_path` (e.g. `/` or another host mount) MUST be rejected
    //     with PermissionDenied — never bind-mounted into the Pod!
    let escape_target = cluster.root.join("pod-escape/mount");
    let stage_escape_err = node_client
        .node_publish_volume(NodePublishVolumeRequest {
            volume_id: "pvc-race-a".into(),
            staging_target_path: fake_host_root.to_string_lossy().into_owned(),
            target_path: escape_target.to_string_lossy().into_owned(),
            volume_capability: Some(mount_cap()),
            volume_context: vol_a.volume_context.clone(),
            ..Default::default()
        })
        .await
        .unwrap_err();
    assert_eq!(stage_escape_err.code(), Code::PermissionDenied);
    assert!(
        sym_mounter.active_mount(&escape_target).is_none(),
        "rejected staging_target_path escape must leave zero mounts"
    );

    // 2c. Intermediate-component symlink under `shared_fuse_mountpoint` MUST be rejected with
    //     PermissionDenied and must NEVER create or mount directories in `outside_dir`!
    std::os::unix::fs::symlink(&outside_dir, shared_fuse.join("symlink_parent")).unwrap();
    let mut inter_ctx = HashMap::new();
    inter_ctx.insert(
        VOLUME_CTX_MOUNT_SUBPATH.to_owned(),
        "symlink_parent/nested_vol".to_owned(),
    );
    let inter_stage = cluster.root.join("stage-inter");
    let inter_err = node_client
        .node_stage_volume(NodeStageVolumeRequest {
            volume_id: "vol-inter".into(),
            staging_target_path: inter_stage.to_string_lossy().into_owned(),
            volume_capability: Some(mount_cap()),
            volume_context: inter_ctx,
            ..Default::default()
        })
        .await
        .unwrap_err();
    assert_eq!(inter_err.code(), Code::PermissionDenied);
    assert!(
        !outside_dir.join("nested_vol").exists(),
        "intermediate symlink must not create directories outside shared FUSE mountpoint"
    );

    // 3. Read-only PVC MUST enforce read-only on BOTH the bind-mount AND `usrbio.sock`!
    //    Stage once, publish RW to seed a file + Chunk KV entry, then unpublish RW and publish RO
    //    on the same PVC and verify reads work while every mutating USRBIO operation (including
    //    `fsync`) fails with PermissionDenied.
    let stage_rw_ro = cluster.root.join("stage-rw-ro");
    node_client
        .node_stage_volume(NodeStageVolumeRequest {
            volume_id: "pvc-race-a".into(),
            staging_target_path: stage_rw_ro.to_string_lossy().into_owned(),
            volume_capability: Some(mount_cap()),
            volume_context: vol_a.volume_context.clone(),
            ..Default::default()
        })
        .await
        .expect("stage pvc-race-a");
    let rw_target = cluster.root.join("pod-rw/mount");
    let ro_target = cluster.root.join("pod-ro/mount");
    node_client
        .node_publish_volume(NodePublishVolumeRequest {
            volume_id: "pvc-race-a".into(),
            staging_target_path: stage_rw_ro.to_string_lossy().into_owned(),
            target_path: rw_target.to_string_lossy().into_owned(),
            volume_capability: Some(mount_cap()),
            readonly: false,
            volume_context: vol_a.volume_context.clone(),
            ..Default::default()
        })
        .await
        .expect("publish RW pod");

    let rw_sock = rw_target.join(POD_USRBIO_SOCK_FILENAME);
    tokio::task::spawn_blocking(move || {
        let rw = UsrbioClient::connect(UsrbioClientConfig::new(rw_sock)).expect("connect rw");
        let (fh, _) = rw.create("/dataset.bin", 0o644, Some(16)).expect("create");
        rw.pwrite_handle(fh, 0, b"readonly-check").expect("pwrite");
        rw.close(fh).expect("close");
        let kv_seed = b"kv-readonly-val";
        // SAFETY: `kv_seed` is valid readable memory for `kv_seed.len()` bytes.
        unsafe {
            rw.chunk_kv_put_raw(9, 0x1234, kv_seed.as_ptr(), kv_seed.len(), 1)
                .expect("seed kv");
        }
    })
    .await
    .unwrap();

    node_client
        .node_unpublish_volume(NodeUnpublishVolumeRequest {
            volume_id: "pvc-race-a".into(),
            target_path: rw_target.to_string_lossy().into_owned(),
        })
        .await
        .expect("unpublish rw");

    node_client
        .node_publish_volume(NodePublishVolumeRequest {
            volume_id: "pvc-race-a".into(),
            staging_target_path: stage_rw_ro.to_string_lossy().into_owned(),
            target_path: ro_target.to_string_lossy().into_owned(),
            volume_capability: Some(mount_cap()),
            readonly: true,
            volume_context: vol_a.volume_context.clone(),
            ..Default::default()
        })
        .await
        .expect("publish RO pod");

    let ro_sock = ro_target.join(POD_USRBIO_SOCK_FILENAME);
    tokio::task::spawn_blocking(move || {
        let kv_seed = b"kv-readonly-val";
        let ro = UsrbioClient::connect(UsrbioClientConfig::new(ro_sock)).expect("connect ro");
        // Reads MUST succeed on the read-only USRBIO listener!
        let st = ro.stat("/dataset.bin").expect("ro stat");
        assert_eq!(st.size, 14);
        let mut data = vec![0u8; 14];
        let n = ro
            .pread_into("/dataset.bin", 0, &mut data)
            .expect("ro pread");
        assert_eq!(n, 14);
        assert_eq!(&data, b"readonly-check");
        let mut kv_buf = vec![0u8; kv_seed.len()];
        // SAFETY: `kv_buf` is valid writable memory for `kv_buf.len()` bytes.
        let got_kv = unsafe {
            ro.chunk_kv_get_into_raw(9, 0x1234, kv_buf.as_mut_ptr(), kv_buf.len(), 1)
                .expect("ro kv get")
        };
        assert_eq!(got_kv, Some(kv_seed.len()));
        assert_eq!(&kv_buf, kv_seed);

        // Every mutating operation MUST be rejected by the daemon-enforced read-only listener!
        assert!(
            ro.create("/pwn.txt", 0o644, None).is_err(),
            "RO USRBIO must reject create"
        );
        assert!(
            ro.mkdir("/pwn-dir", 0o755).is_err(),
            "RO USRBIO must reject mkdir"
        );
        assert!(
            ro.open("/dataset.bin", true, false).is_err(),
            "RO USRBIO must reject open(write=true)"
        );
        let (ro_fh, _) = ro.open("/dataset.bin", false, false).expect("ro open");
        assert!(
            ro.fsync(ro_fh).is_err(),
            "RO USRBIO must reject fsync(fd) so it cannot trigger Raft NsCommitWriteBarrier"
        );
        ro.close(ro_fh).expect("close ro_fh");
        assert!(
            ro.unlink("/dataset.bin").is_err(),
            "RO USRBIO must reject unlink"
        );
        // SAFETY: `kv_seed` is valid readable memory for `kv_seed.len()` bytes.
        let kv_put_res =
            unsafe { ro.chunk_kv_put_raw(9, 0x5678, kv_seed.as_ptr(), kv_seed.len(), 1) };
        assert!(kv_put_res.is_err(), "RO USRBIO must reject chunk_kv_put");
        assert!(
            ro.chunk_kv_delete(9, 0x1234, 1).is_err(),
            "RO USRBIO must reject chunk_kv_delete"
        );
    })
    .await
    .unwrap();

    node_client
        .node_unpublish_volume(NodeUnpublishVolumeRequest {
            volume_id: "pvc-race-a".into(),
            target_path: ro_target.to_string_lossy().into_owned(),
        })
        .await
        .expect("unpublish ro");

    // 4. Restart recovery conflict detection + EBUSY unmount state preservation!
    let rec_mounter = Arc::new(RecordingMounter::default());
    rec_mounter.register_existing_mount(&shared_fuse);
    let rec_node = CsiNodeService::with_mounter(
        node_cfg.clone(),
        Arc::clone(&cluster.daemon),
        Arc::clone(&rec_mounter) as Arc<dyn MountOps>,
    );
    let stage_a = cluster.root.join("stage-sec-a");
    let pub_a_path = cluster.root.join("pub-sec-a/mount");
    rec_node
        .node_stage_volume(NodeStageVolumeReq {
            volume_id: "pvc-race-a".into(),
            staging_target_path: stage_a.clone(),
            mount_subpath: "csi_fresh_root/pvc-race-a".into(),
            kv_namespace_id: KvNamespaceId(11),
        })
        .expect("stage A");
    rec_node
        .node_publish_volume_with_options(
            NodePublishVolumeReq {
                volume_id: "pvc-race-a".into(),
                pod_uid: "pod-a".into(),
                target_path: pub_a_path.clone(),
                mount_subpath: "csi_fresh_root/pvc-race-a".into(),
                kv_namespace_id: KvNamespaceId(11),
                pod_usrbio_sock: None,
            },
            Some(stage_a.clone()),
            true,
        )
        .expect("publish A ro");

    // Simulate CSI Node restart with empty in-memory maps:
    let restarted = CsiNodeService::with_mounter(
        node_cfg,
        Arc::clone(&cluster.daemon),
        Arc::clone(&rec_mounter) as Arc<dyn MountOps>,
    );
    // Staging a DIFFERENT volume onto the already-mounted `stage_a` must fail with AlreadyExists!
    let stage_conflict = restarted.node_stage_volume(NodeStageVolumeReq {
        volume_id: "pvc-race-b".into(),
        staging_target_path: stage_a.clone(),
        mount_subpath: "csi_fresh_root/pvc-race-b".into(),
        kv_namespace_id: KvNamespaceId(22),
    });
    assert!(matches!(stage_conflict, Err(ZulufsError::AlreadyExists(_))));

    // Publishing with a conflicting `readonly=false` on an existing RO mount after restart must fail!
    let ro_conflict = restarted.node_publish_volume_with_options(
        NodePublishVolumeReq {
            volume_id: "pvc-race-a".into(),
            pod_uid: "pod-a".into(),
            target_path: pub_a_path.clone(),
            mount_subpath: "csi_fresh_root/pvc-race-a".into(),
            kv_namespace_id: KvNamespaceId(11),
            pod_usrbio_sock: None,
        },
        Some(stage_a.clone()),
        false,
    );
    assert!(matches!(ro_conflict, Err(ZulufsError::AlreadyExists(_))));

    // EBUSY unmount failure MUST keep `published_count()` intact until unmount actually succeeds!
    rec_mounter.set_fail_on_unmount_suffix(Some("pub-sec-a/mount"));
    let ebusy_err = rec_node.node_unpublish_volume(NodeUnpublishVolumeReq {
        volume_id: "pvc-race-a".into(),
        target_path: pub_a_path.clone(),
    });
    assert!(ebusy_err.is_err());
    assert_eq!(
        rec_node.published_count(),
        1,
        "failed unmount must NOT drop tracked publication state"
    );
    rec_mounter.set_fail_on_unmount_suffix(None);
    rec_node
        .node_unpublish_volume(NodeUnpublishVolumeReq {
            volume_id: "pvc-race-a".into(),
            target_path: pub_a_path,
        })
        .expect("retry unpublish succeeds once EBUSY clears");
    assert_eq!(rec_node.published_count(), 0);

    let _ = node_sd_tx.send(());
    let _ = ctrl_sd_tx.send(());
    node_h.await.unwrap().unwrap();
    ctrl_h.await.unwrap().unwrap();
    cluster.shutdown().await;
}

#[cfg(target_os = "linux")]
#[test]
fn linux_mounter_detects_root_and_idempotent_unmount_missing_path() {
    use zulufs_cli::csi::LinuxMounter;
    let m = LinuxMounter;
    assert!(m.is_mountpoint(Path::new("/")).expect("root mountinfo"));
    let tmp = TempDir::new().unwrap();
    let unused = tmp.path().join("never-mounted");
    assert!(!m.is_mountpoint(&unused).expect("unused mountinfo"));
    m.unmount(&unused)
        .expect("unmount on non-existent path must be idempotent");
    m.detach_unmount(&unused)
        .expect("detach_unmount on non-existent path must be idempotent");

    // Verify `mount_options_to_vfs_flags` preserves `nosymfollow` and `strictatime` semantics.
    let flags_strict = LinuxMounter::mount_options_to_vfs_flags(&[
        "rw".into(),
        "nosuid".into(),
        "nodev".into(),
        "nosymfollow".into(),
    ]);
    assert_ne!(flags_strict & libc::MS_NOSYMFOLLOW, 0);
    assert_ne!(flags_strict & libc::MS_STRICTATIME, 0);
    assert_ne!(flags_strict & libc::MS_NOSUID, 0);
    assert_ne!(flags_strict & libc::MS_NODEV, 0);

    let flags_rel = LinuxMounter::mount_options_to_vfs_flags(&["rw".into(), "relatime".into()]);
    assert_ne!(flags_rel & libc::MS_RELATIME, 0);
    assert_eq!(flags_rel & libc::MS_STRICTATIME, 0);

    let flags_noatime = LinuxMounter::mount_options_to_vfs_flags(&["rw".into(), "noatime".into()]);
    assert_ne!(flags_noatime & libc::MS_NOATIME, 0);
    assert_eq!(flags_noatime & libc::MS_STRICTATIME, 0);
}

#[cfg(target_os = "linux")]
#[test]
fn linux_mounter_real_kernel_userns_bind_mount_remount_slave_and_symlink_protection() {
    use std::os::unix::process::ExitStatusExt;
    use zulufs_cli::csi::LinuxMounter;

    // Re-exec inside a dedicated `--test-threads=1` subprocess before calling `libc::fork()` so
    // the forked child never inherits locks from sibling test threads while allocating on the heap.
    if std::env::var_os("ZULUFS_LINUX_MOUNTER_USERNS_SUBPROC").is_none() {
        let exe = std::env::current_exe().expect("current_exe");
        let out = Command::new(exe)
            .env("ZULUFS_LINUX_MOUNTER_USERNS_SUBPROC", "1")
            .args([
                "--exact",
                "linux_mounter_real_kernel_userns_bind_mount_remount_slave_and_symlink_protection",
                "--test-threads=1",
                "--nocapture",
            ])
            .output()
            .expect("spawn single-threaded LinuxMounter userns subprocess");
        assert!(
            out.status.success(),
            "single-threaded LinuxMounter userns subprocess failed ({:?}):\nstdout:\n{}\nstderr:\n{}",
            out.status,
            String::from_utf8_lossy(&out.stdout),
            String::from_utf8_lossy(&out.stderr),
        );
        return;
    }

    // Run inside a forked child with `unshare(CLONE_NEWUSER | CLONE_NEWNS)` so we exercise real
    // Linux kernel `mount(2)` / `umount2(2)` / `/proc/self/mountinfo` without polluting the test
    // runner's mount namespace. Gracefully skips when unprivileged user namespaces are disabled.
    // SAFETY: invoked inside a `--test-threads=1` subprocess before spawning extra threads; child exits via `_exit`.
    let pid = unsafe { libc::fork() };
    assert!(pid >= 0, "fork failed");
    if pid == 0 {
        let rc = (|| -> i32 {
            // SAFETY: `getuid` is async-signal-safe and always safe to call.
            let uid = unsafe { libc::getuid() };
            // SAFETY: `getgid` is async-signal-safe and always safe to call.
            let gid = unsafe { libc::getgid() };
            // SAFETY: `unshare` with user+mount namespace flags is safe in the forked child.
            if unsafe { libc::unshare(libc::CLONE_NEWUSER | libc::CLONE_NEWNS) } != 0 {
                let err = std::io::Error::last_os_error();
                if matches!(
                    err.raw_os_error(),
                    Some(libc::EPERM) | Some(libc::EACCES) | Some(libc::ENOSYS)
                ) {
                    // Gracefully skip on restricted kernels / containers.
                    return 0;
                }
                eprintln!("unshare failed unexpectedly: {err}");
                return 2;
            }
            let _ = std::fs::write("/proc/self/setgroups", "deny\n");
            if std::fs::write("/proc/self/uid_map", format!("0 {uid} 1\n")).is_err() {
                return 0;
            }
            if std::fs::write("/proc/self/gid_map", format!("0 {gid} 1\n")).is_err() {
                return 0;
            }

            let tmp = match TempDir::new() {
                Ok(t) => t,
                Err(_) => return 3,
            };
            let src = tmp.path().join("src");
            let dst_rw = tmp.path().join("dst-rw");
            let dst_ro = tmp.path().join("dst-ro");
            let _ = std::fs::create_dir_all(&src);
            let _ = std::fs::create_dir_all(&dst_rw);
            let _ = std::fs::create_dir_all(&dst_ro);
            let _ = std::fs::write(src.join("probe.txt"), b"ok");

            let m = LinuxMounter;

            // 1. RW bind-mount + is_mountpoint + is_bind_mount_of + make_slave.
            if let Err(e) = m.bind_mount(&src, &dst_rw, false) {
                eprintln!("bind_mount rw failed: {e}");
                return 10;
            }
            if m.is_mountpoint(&dst_rw).ok() != Some(true) {
                eprintln!("dst_rw not detected as mountpoint");
                return 11;
            }
            if m.is_bind_mount_of(&src, &dst_rw).ok() != Some(true) {
                eprintln!("dst_rw not detected as bind mount of src");
                return 12;
            }
            if m.mount_is_readonly(&dst_rw).ok() != Some(Some(false)) {
                eprintln!("dst_rw should be rw");
                return 13;
            }
            if m.is_stale_mount(&dst_rw) {
                eprintln!("live dst_rw unexpectedly reported stale");
                return 15;
            }
            if let Err(e) = m.make_slave(&dst_rw) {
                eprintln!("make_slave failed: {e}");
                return 14;
            }

            // 2. RO bind-mount (exercises fresh post-bind `O_PATH | O_NOFOLLOW` remount fd!).
            if let Err(e) = m.bind_mount(&src, &dst_ro, true) {
                eprintln!("bind_mount ro failed: {e}");
                return 20;
            }
            if m.mount_is_readonly(&dst_ro).ok() != Some(Some(true)) {
                eprintln!("dst_ro should be ro");
                return 21;
            }

            // 3. Trailing-symlink mountpoint spoofing (`usrbio.sock -> .`) MUST NOT spoof
            //    `is_mountpoint`, MUST fail `bind_mount` with PermissionDenied, and `unmount`
            //    MUST NOT unmount `dst_rw`!
            let spoof_link = dst_rw.join("usrbio.sock");
            if std::os::unix::fs::symlink(".", &spoof_link).is_err() {
                return 30;
            }
            if m.is_mountpoint(&spoof_link).ok() != Some(false) {
                eprintln!("trailing symlink spoofed is_mountpoint!");
                return 31;
            }
            let fake_sock = tmp.path().join("fake.sock");
            let _ = std::fs::write(&fake_sock, b"");
            if !matches!(
                m.bind_mount(&fake_sock, &spoof_link, false),
                Err(ZulufsError::PermissionDenied(_))
            ) {
                eprintln!("bind_mount onto trailing symlink must fail with PermissionDenied");
                return 32;
            }
            if m.unmount(&spoof_link).is_err() {
                eprintln!("unmount on non-mounted trailing symlink should be no-op");
                return 33;
            }
            if m.is_mountpoint(&dst_rw).ok() != Some(true) {
                eprintln!("unmount on trailing symlink unmounted parent dst_rw!");
                return 34;
            }
            let _ = std::fs::remove_file(&spoof_link);

            // 3b. Single-file bind-mount of a real AF_UNIX socket (`S_IFSOCK`) onto a 0-byte
            //     regular placeholder via `O_PATH | O_NOFOLLOW`, verify `UnixStream::connect`
            //     through the bind-mounted placeholder succeeds AFTER duplicating/handing off the
            //     listening FD and closing the outgoing `UnixListener`, plus clean `UMOUNT_NOFOLLOW`.
            let real_sock = tmp.path().join("pod.sock");
            let outgoing_listener = match std::os::unix::net::UnixListener::bind(&real_sock) {
                Ok(l) => l,
                Err(e) => {
                    eprintln!("UnixListener::bind failed: {e}");
                    return 35;
                }
            };
            let sock_ino_before = match std::fs::metadata(&real_sock) {
                Ok(meta) => meta.ino(),
                Err(e) => {
                    eprintln!("metadata real_sock failed: {e}");
                    return 35;
                }
            };
            let placeholder = dst_rw.join("usrbio.sock");
            if std::fs::write(&placeholder, b"").is_err() {
                return 36;
            }
            if let Err(e) = m.bind_mount(&real_sock, &placeholder, false) {
                eprintln!("bind_mount AF_UNIX socket failed: {e}");
                return 37;
            }
            if m.is_mountpoint(&placeholder).ok() != Some(true) {
                eprintln!("bound socket placeholder not detected as mountpoint");
                return 38;
            }
            let standby_listener = match outgoing_listener.try_clone() {
                Ok(l) => l,
                Err(e) => {
                    eprintln!("UnixListener::try_clone failed: {e}");
                    return 45;
                }
            };
            drop(outgoing_listener);
            if std::fs::metadata(&real_sock).map(|meta| meta.ino()).ok() != Some(sock_ino_before) {
                eprintln!("host socket inode changed during listener handoff");
                return 46;
            }
            let client_conn = match std::os::unix::net::UnixStream::connect(&placeholder) {
                Ok(s) => s,
                Err(e) => {
                    eprintln!(
                        "UnixStream::connect via bind-mounted placeholder failed after outgoing close: {e}"
                    );
                    return 47;
                }
            };
            if let Err(e) = standby_listener.accept() {
                eprintln!("standby_listener.accept failed: {e}");
                return 48;
            }
            if m.is_stale_mount(&placeholder) {
                eprintln!("live socket placeholder unexpectedly reported stale");
                return 49;
            }
            drop(client_conn);
            drop(standby_listener);
            if let Err(e) = m.unmount(&placeholder) {
                eprintln!("unmount socket placeholder failed: {e}");
                return 39;
            }
            if m.is_mountpoint(&placeholder).ok() != Some(false) {
                eprintln!("socket placeholder still mounted after unmount");
                return 44;
            }

            // 4. Clean unmount + detach_unmount + idempotency.
            if let Err(e) = m.unmount(&dst_ro) {
                eprintln!("unmount dst_ro failed: {e}");
                return 40;
            }
            if m.is_mountpoint(&dst_ro).ok() != Some(false) {
                return 41;
            }
            if let Err(e) = m.detach_unmount(&dst_rw) {
                eprintln!("detach_unmount dst_rw failed: {e}");
                return 42;
            }
            if m.is_mountpoint(&dst_rw).ok() != Some(false) {
                return 43;
            }
            0
        })();
        // SAFETY: immediately terminate forked child without running parent destructors.
        unsafe { libc::_exit(rc) };
    }

    let mut status: libc::c_int = 0;
    // SAFETY: waiting on child `pid`.
    let waited = unsafe { libc::waitpid(pid, &mut status, 0) };
    assert_eq!(waited, pid);
    let exit = std::process::ExitStatus::from_raw(status);
    assert!(
        exit.success(),
        "real-kernel LinuxMounter child failed with status {exit:?}"
    );
}

#[tokio::test]
async fn csi_mount_control_socket_unified_daemon_and_sighup_handoff() {
    let cluster = TestCluster::start().await;
    let shared_fuse = cluster.root.join("fuse-ctl");
    let pod_socks = cluster.root.join("pods-ctl");
    std::fs::create_dir_all(&shared_fuse).unwrap();

    // Provision a volume in metadata so USRBIO operations resolve real paths.
    let ctrl_svc = CsiControllerService::new(Arc::clone(&cluster.client), "csi_ctl");
    let vol = ctrl_svc
        .create_volume(CreateVolumeReq {
            volume_id: "pvc-unified".into(),
            capacity_bytes: 4 * 1024 * 1024,
            max_inodes: 0,
            dir_shards: vec![],
            tenant_namespace: Some("ns-unified".into()),
        })
        .await
        .expect("create pvc-unified");

    // 1. Test startup-order retry: MountControlClient starts connecting BEFORE MountControlServer
    //    binds `--csi-ctl-sock`, then succeeds as soon as `zulufs-mount` starts its control server.
    let ctl_sock = cluster.root.join("mount-ctl.sock");
    let mounter = Arc::new(SymlinkBindMounter::default());
    mounter.register_existing_mount(&shared_fuse);
    let registrar = Arc::new(MountControlClient::with_timeouts(
        ctl_sock.clone(),
        Duration::from_secs(3),
        Duration::from_millis(250),
        Duration::from_secs(3),
    ));
    let node_svc = Arc::new(CsiNodeService::with_registrar_and_mounter(
        CsiNodeConfig {
            node_id: "worker-unified".into(),
            shared_fuse_mountpoint: shared_fuse.clone(),
            pod_socket_dir: pod_socks.clone(),
        },
        Arc::clone(&registrar) as Arc<dyn BoundListenerRegistrar>,
        Arc::clone(&mounter) as Arc<dyn MountOps>,
    ));

    let stage_path = cluster.root.join("stage-unified");
    node_svc
        .node_stage_volume(NodeStageVolumeReq {
            volume_id: vol.volume_id.clone(),
            staging_target_path: stage_path.clone(),
            mount_subpath: vol.mount_subpath.clone(),
            kv_namespace_id: vol.kv_namespace_id,
        })
        .expect("stage unified");

    // Start MountControlServer 60ms AFTER node_publish_volume begins!
    let ctl_sock_delayed = ctl_sock.clone();
    let daemon_for_srv = Arc::clone(&cluster.daemon);
    let srv_starter = tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(60)).await;
        MountControlServer::start(ctl_sock_delayed, daemon_for_srv).expect("start ctl server")
    });

    let target_rw = cluster.root.join("pod-unified-rw/mount");
    let node_svc_bg = Arc::clone(&node_svc);
    let vol_clone = vol.clone();
    let stage_clone = stage_path.clone();
    let target_rw_clone = target_rw.clone();
    let pub_rw = tokio::task::spawn_blocking(move || {
        node_svc_bg.node_publish_volume_with_options(
            NodePublishVolumeReq {
                volume_id: vol_clone.volume_id,
                pod_uid: "pod-rw".into(),
                target_path: target_rw_clone,
                mount_subpath: vol_clone.mount_subpath,
                kv_namespace_id: vol_clone.kv_namespace_id,
                pod_usrbio_sock: None,
            },
            Some(stage_clone),
            false,
        )
    })
    .await
    .unwrap()
    .expect("publish RW via MountControlClient with startup retry");
    let ctl_srv_outgoing = srv_starter.await.unwrap();

    // Control socket MUST be restricted to 0o600.
    let ctl_mode = std::fs::metadata(&ctl_sock).unwrap().permissions().mode() & 0o777;
    assert_eq!(ctl_mode, 0o600);

    // Seed a file over Pod RW's bound USRBIO listener hosted inside `cluster.daemon`!
    let rw_sock = pub_rw.pod_usrbio_sock.clone();
    tokio::task::spawn_blocking(move || {
        // SAFETY: `geteuid` and `getegid` are thread-safe libc queries with no preconditions.
        let (euid, egid) = unsafe { (libc::geteuid(), libc::getegid()) };
        let c = UsrbioClient::connect(UsrbioClientConfig::new(rw_sock)).expect("connect rw");
        let (fh, attr) = c.create("/before-hup.txt", 0o644, None).expect("create");
        assert_eq!(attr.uid, euid, "USRBIO create must stamp kernel peer_uid");
        assert_eq!(attr.gid, egid, "USRBIO create must stamp kernel peer_gid");
        c.pwrite_handle(fh, 0, b"survives-sighup").expect("pwrite");
        c.close(fh).expect("close");
        let dir_attr = c.mkdir("/peer-owned-dir", 0o755).expect("mkdir");
        assert_eq!(
            dir_attr.uid, euid,
            "USRBIO mkdir must stamp kernel peer_uid"
        );
        assert_eq!(
            dir_attr.gid, egid,
            "USRBIO mkdir must stamp kernel peer_gid"
        );
    })
    .await
    .unwrap();

    // Also publish a RO Pod via MountControlClient (using a second host socket) to verify RO
    // enforcement survives `SIGHUP` handoff!
    let ro_host_sock = pod_socks.join("direct-ro.sock");
    let reg_add = Arc::clone(&registrar);
    let ro_sock_reg = ro_host_sock.clone();
    let ro_subpath = vol.mount_subpath.clone();
    let ro_ns = vol.kv_namespace_id;
    tokio::task::spawn_blocking(move || {
        reg_add.add_bound_listener_with_readonly(ro_sock_reg, ro_subpath, ro_ns, true)
    })
    .await
    .unwrap()
    .expect("register RO listener via MountControlClient");

    // Record S_IFSOCK inode numbers BEFORE SIGHUP handoff: SCM_RIGHTS listening-FD transfer MUST
    // keep the exact same inode across consecutive upgrades so single-file bind-mounted
    // `<target_path>/usrbio.sock` inside running Pods never fails with `ECONNREFUSED`!
    let rw_host_sock = pub_rw
        .host_usrbio_sock
        .clone()
        .expect("host_usrbio_sock recorded");
    let rw_host_ino_orig = std::fs::metadata(&rw_host_sock).unwrap().ino();
    let ro_host_ino_orig = std::fs::metadata(&ro_host_sock).unwrap().ino();
    let primary_sock_path = cluster.daemon.socket_path().clone();
    let primary_ino_orig = std::fs::metadata(&primary_sock_path).unwrap().ino();
    assert_eq!(
        std::fs::metadata(&primary_sock_path)
            .unwrap()
            .permissions()
            .mode()
            & 0o777,
        0o600,
        "primary USRBIO socket must be 0o600"
    );

    // 2a. Aborted handoff BEFORE `CUTOVER_OK` MUST preserve outgoing's primary + bound-listener inodes,
    //     MUST NOT steal a client connection already queued in the kernel listen backlog while
    //     bound listeners are paused, and MUST resume outgoing accept tasks so the queued client
    //     and subsequent `UsrbioClient::connect` calls succeed with zero dropped connections!
    {
        let vfs_abort = ZulufsVfs::new(Arc::clone(&cluster.client), ZulufsVfsConfig::default());
        let bridge_abort =
            UsrbioClientBridge::new(Arc::clone(&cluster.client), UsrbioBridgeConfig::default());
        let (sock_out_ab, sock_in_ab) =
            std::os::unix::net::UnixStream::pair().expect("unix pair abort");
        let meta_ep_ab = cluster.meta.endpoint().clone();
        // Force standby primary listener activation failure by pointing `--usrbio-sock` under a
        // regular file so standby aborts right after adopting paused bound listeners (before CUTOVER_OK).
        let blocking_file = cluster.root.join("not-a-dir-for-standby");
        std::fs::write(&blocking_file, b"block").unwrap();
        let bad_standby_primary = blocking_file.join("usrbio.sock");

        // Pause outgoing bound listeners and connect a client directly into the kernel listen
        // backlog BEFORE handoff begins, verifying standby does not steal it on abort.
        cluster.daemon.pause_bound_listeners_for_handoff().await;
        let queued_abort_sock = pub_rw.pod_usrbio_sock.clone();
        let queued_abort_client = tokio::task::spawn_blocking(move || {
            let rw = UsrbioClient::connect(UsrbioClientConfig::new(queued_abort_sock))
                .expect("queued backlog client must complete on outgoing after rollback");
            let mut buf = vec![0u8; 15];
            let n = rw.pread_into("/before-hup.txt", 0, &mut buf).unwrap();
            assert_eq!(&buf[..n], b"survives-sighup");
        });
        tokio::time::sleep(Duration::from_millis(20)).await;

        let (out_ab_res, in_ab_res) = tokio::join!(
            MountUpgradeCoordinator::execute_outgoing_handoff(
                &sock_out_ab,
                &cluster.client,
                &vfs_abort,
                &bridge_abort,
                &cluster.daemon,
                Duration::from_secs(1),
            ),
            MountUpgradeCoordinator::execute_standby_adopt(
                &sock_in_ab,
                ZulufsClientConfig::new(vec![meta_ep_ab]),
                ZulufsVfsConfig::default(),
                UsrbioBridgeConfig::default(),
                UsrbioDaemonConfig::new(bad_standby_primary),
            ),
        );
        assert!(out_ab_res.is_err(), "aborted outgoing handoff must fail");
        assert!(in_ab_res.is_err(), "bad standby adopt must fail");
        queued_abort_client.await.unwrap();
        assert_eq!(
            std::fs::metadata(&rw_host_sock).unwrap().ino(),
            rw_host_ino_orig,
            "aborted handoff must not unlink or replace RW bound socket inode"
        );
        assert_eq!(
            std::fs::metadata(&ro_host_sock).unwrap().ino(),
            ro_host_ino_orig,
            "aborted handoff must not unlink or replace RO bound socket inode"
        );
        assert_eq!(
            std::fs::metadata(&primary_sock_path).unwrap().ino(),
            primary_ino_orig,
            "aborted handoff must preserve outgoing primary socket inode"
        );
        let primary_sock_rollback = primary_sock_path.clone();
        let rw_sock_rollback = pub_rw.pod_usrbio_sock.clone();
        tokio::task::spawn_blocking(move || {
            let pri = UsrbioClient::connect(UsrbioClientConfig::new(primary_sock_rollback))
                .expect("outgoing primary USRBIO socket must remain connectable after rollback");
            pri.close_session();
            let rw = UsrbioClient::connect(UsrbioClientConfig::new(rw_sock_rollback))
                .expect("outgoing must keep accepting bound-listener connections after rollback");
            let mut buf = vec![0u8; 15];
            let n = rw.pread_into("/before-hup.txt", 0, &mut buf).unwrap();
            assert_eq!(&buf[..n], b"survives-sighup");
        })
        .await
        .unwrap();
    }

    // 2b. Simulate TWO consecutive `< 50 ms` `SIGHUP` hot-upgrade handoffs of `zulufs-mount` +
    //     `MountControlServer`: Stop outgoing control server WITHOUT unlinking, hold a live
    //     connected read-only `UsrbioClient` open ACROSS `SIGHUP` #1 (verifying compact-binary
    //     `PrewarmSessionMeta` + `HandoffSessionCursor` preserve `readonly = true` on adopted
    //     live sessions), hand off live `UsrbioDaemon` + bound listener FDs to standby1, verify
    //     identical inodes + RW/RO I/O, then hand off standby1 -> standby2 and verify identical
    //     inodes + RW/RO I/O AGAIN!
    ctl_srv_outgoing.stop_without_unlink().await;

    let live_ro_sock_hup1 = ro_host_sock.clone();
    let live_ro_client = tokio::task::spawn_blocking(move || {
        let ro = UsrbioClient::connect(UsrbioClientConfig::new(live_ro_sock_hup1))
            .expect("connect live RO client before SIGHUP #1");
        let mut buf = vec![0u8; 15];
        let n = ro.pread_into("/before-hup.txt", 0, &mut buf).unwrap();
        assert_eq!(&buf[..n], b"survives-sighup");
        ro
    })
    .await
    .unwrap();

    let vfs_out = ZulufsVfs::new(Arc::clone(&cluster.client), ZulufsVfsConfig::default());
    let bridge_out =
        UsrbioClientBridge::new(Arc::clone(&cluster.client), UsrbioBridgeConfig::default());
    let (sock_out, sock_in) = std::os::unix::net::UnixStream::pair().expect("unix pair");
    let meta_ep = cluster.meta.endpoint().clone();
    let standby_primary_sock = cluster.root.join("usrbio-standby.sock");

    let (out_res, in_res) = tokio::join!(
        MountUpgradeCoordinator::execute_outgoing_handoff(
            &sock_out,
            &cluster.client,
            &vfs_out,
            &bridge_out,
            &cluster.daemon,
            Duration::from_secs(1),
        ),
        MountUpgradeCoordinator::execute_standby_adopt(
            &sock_in,
            ZulufsClientConfig::new(vec![meta_ep.clone()]),
            ZulufsVfsConfig::default(),
            UsrbioBridgeConfig::default(),
            UsrbioDaemonConfig::new(standby_primary_sock),
        ),
    );
    out_res.expect("outgoing handoff #1");
    let (standby1_client, standby1_vfs, standby1_bridge, standby1_daemon, adopted1) =
        in_res.expect("standby adopt #1");
    assert_eq!(
        adopted1, 1,
        "live RO USRBIO session must be adopted across SIGHUP #1"
    );

    // Adopted live RO session MUST continue serving reads AND still enforce `readonly = true`!
    tokio::task::spawn_blocking(move || {
        let mut buf = vec![0u8; 15];
        let n = live_ro_client
            .pread_into("/before-hup.txt", 0, &mut buf)
            .expect("adopted live RO client read after SIGHUP #1");
        assert_eq!(&buf[..n], b"survives-sighup");
        assert!(
            live_ro_client
                .create("/ro-live-blocked.txt", 0o644, None)
                .is_err(),
            "adopted live RO session must still reject writes after compact-codec handoff"
        );
    })
    .await
    .unwrap();

    assert_eq!(
        std::fs::metadata(&rw_host_sock).unwrap().ino(),
        rw_host_ino_orig,
        "SIGHUP #1 must preserve exact RW S_IFSOCK inode for bind-mounted usrbio.sock"
    );
    assert_eq!(
        std::fs::metadata(&ro_host_sock).unwrap().ino(),
        ro_host_ino_orig,
        "SIGHUP #1 must preserve exact RO S_IFSOCK inode for bind-mounted usrbio.sock"
    );

    // Verify RW & RO work on standby #1 before doing consecutive SIGHUP #2.
    let rw_sock_mid = pub_rw.pod_usrbio_sock.clone();
    let ro_sock_mid = ro_host_sock.clone();
    tokio::task::spawn_blocking(move || {
        let rw = UsrbioClient::connect(UsrbioClientConfig::new(rw_sock_mid))
            .expect("connect rw post-handoff #1");
        let (fh, _) = rw.create("/after-hup-1.txt", 0o644, None).expect("create");
        rw.pwrite_handle(fh, 0, b"after-first-hup").expect("pwrite");
        rw.close(fh).expect("close");

        let ro = UsrbioClient::connect(UsrbioClientConfig::new(ro_sock_mid))
            .expect("connect ro post-handoff #1");
        let mut buf = vec![0u8; 15];
        let n = ro.pread_into("/after-hup-1.txt", 0, &mut buf).unwrap();
        assert_eq!(&buf[..n], b"after-first-hup");
        assert!(ro.create("/ro-blocked-1.txt", 0o644, None).is_err());
    })
    .await
    .unwrap();

    // Consecutive SIGHUP #2: standby1 -> standby2 with a client queued in the kernel listen
    // backlog while standby1's bound listeners are paused, verifying standby2 drains the queued
    // connection seamlessly on the exact same `S_IFSOCK` inode!
    standby1_daemon.pause_bound_listeners_for_handoff().await;
    let queued_hup2_sock = pub_rw.pod_usrbio_sock.clone();
    let queued_hup2_client = tokio::task::spawn_blocking(move || {
        let rw = UsrbioClient::connect(UsrbioClientConfig::new(queued_hup2_sock))
            .expect("queued backlog client must be accepted by standby #2");
        let mut buf = vec![0u8; 15];
        let n = rw.pread_into("/after-hup-1.txt", 0, &mut buf).unwrap();
        assert_eq!(&buf[..n], b"after-first-hup");
    });
    tokio::time::sleep(Duration::from_millis(20)).await;

    let (sock_out2, sock_in2) = std::os::unix::net::UnixStream::pair().expect("unix pair #2");
    let standby2_primary_sock = cluster.root.join("usrbio-standby-2.sock");
    let (out2_res, in2_res) = tokio::join!(
        MountUpgradeCoordinator::execute_outgoing_handoff(
            &sock_out2,
            &standby1_client,
            &standby1_vfs,
            &standby1_bridge,
            &standby1_daemon,
            Duration::from_secs(1),
        ),
        MountUpgradeCoordinator::execute_standby_adopt(
            &sock_in2,
            ZulufsClientConfig::new(vec![meta_ep]),
            ZulufsVfsConfig::default(),
            UsrbioBridgeConfig::default(),
            UsrbioDaemonConfig::new(standby2_primary_sock),
        ),
    );
    out2_res.expect("outgoing handoff #2");
    let (standby_client, _standby_vfs, _standby_bridge, standby_daemon, _adopted2) =
        in2_res.expect("standby adopt #2");
    queued_hup2_client.await.unwrap();

    assert_eq!(
        std::fs::metadata(&rw_host_sock).unwrap().ino(),
        rw_host_ino_orig,
        "consecutive SIGHUP #2 must STILL preserve exact RW S_IFSOCK inode"
    );
    assert_eq!(
        std::fs::metadata(&ro_host_sock).unwrap().ino(),
        ro_host_ino_orig,
        "consecutive SIGHUP #2 must STILL preserve exact RO S_IFSOCK inode"
    );

    // Standby #2 immediately activates `MountControlServer` on the same `--csi-ctl-sock`!
    let ctl_srv_standby = MountControlServer::start(ctl_sock.clone(), Arc::clone(&standby_daemon))
        .expect("standby ctl server");

    // Existing RW & RO bound listeners MUST still serve from `standby_daemon` with intact scopes!
    let rw_sock_post = pub_rw.pod_usrbio_sock.clone();
    let ro_sock_post = ro_host_sock.clone();
    tokio::task::spawn_blocking(move || {
        // SAFETY: `geteuid` and `getegid` are thread-safe libc queries with no preconditions.
        let (euid, egid) = unsafe { (libc::geteuid(), libc::getegid()) };
        let rw = UsrbioClient::connect(UsrbioClientConfig::new(rw_sock_post))
            .expect("connect rw post-handoff");
        let mut buf = vec![0u8; 15];
        let n = rw
            .pread_into("/before-hup.txt", 0, &mut buf)
            .expect("read post-handoff");
        assert_eq!(&buf[..n], b"survives-sighup");
        let (post_fh, post_attr) = rw
            .create("/after-hup.txt", 0o644, None)
            .expect("create post-handoff");
        assert_eq!(
            post_attr.uid, euid,
            "post-handoff create must stamp peer_uid"
        );
        assert_eq!(
            post_attr.gid, egid,
            "post-handoff create must stamp peer_gid"
        );
        rw.close(post_fh).expect("close post-handoff");

        let ro = UsrbioClient::connect(UsrbioClientConfig::new(ro_sock_post))
            .expect("connect ro post-handoff");
        let mut ro_buf = vec![0u8; 15];
        let n2 = ro
            .pread_into("/before-hup.txt", 0, &mut ro_buf)
            .expect("ro read post-handoff");
        assert_eq!(&ro_buf[..n2], b"survives-sighup");
        assert!(
            ro.create("/ro-blocked.txt", 0o644, None).is_err(),
            "RO listener must remain read-only after SIGHUP handoff"
        );
    })
    .await
    .unwrap();

    // Subsequent RemoveBoundListener via the SAME `MountControlClient` reaches standby cleanly!
    let reg_rm = Arc::clone(&registrar);
    let ro_sock_rm = ro_host_sock.clone();
    let removed_ro = tokio::task::spawn_blocking(move || reg_rm.remove_bound_listener(&ro_sock_rm))
        .await
        .unwrap()
        .expect("remove RO via standby ctl");
    assert!(removed_ro);
    assert!(!ro_host_sock.exists());

    // Unpublish Pod RW via standby control server.
    let node_svc_unpub = Arc::clone(&node_svc);
    let target_rw_unpub = target_rw.clone();
    tokio::task::spawn_blocking(move || {
        node_svc_unpub.node_unpublish_volume(NodeUnpublishVolumeReq {
            volume_id: "pvc-unified".into(),
            target_path: target_rw_unpub,
        })
    })
    .await
    .unwrap()
    .expect("unpublish RW via standby ctl");

    // 3. Control server rejects malformed/traversal paths and zero kv_namespace_id without
    //    touching the filesystem, and drains in-flight requests cleanly on `stop_without_unlink`.
    let reg_bad = Arc::clone(&registrar);
    let bad_add_res = tokio::task::spawn_blocking(move || {
        reg_bad.add_bound_listener_with_readonly(
            PathBuf::from("relative/bad.sock"),
            "csi_ctl/pvc-unified".into(),
            KvNamespaceId(1),
            false,
        )
    })
    .await
    .unwrap();
    assert!(matches!(bad_add_res, Err(ZulufsError::InvalidArgument(_))));

    let reg_bad2 = Arc::clone(&registrar);
    let bad_ns_sock = pod_socks.join("zero-ns.sock");
    let bad_ns_res = tokio::task::spawn_blocking(move || {
        reg_bad2.add_bound_listener_with_readonly(
            bad_ns_sock,
            "csi_ctl/pvc-unified".into(),
            KvNamespaceId(0),
            false,
        )
    })
    .await
    .unwrap();
    assert!(matches!(bad_ns_res, Err(ZulufsError::InvalidArgument(_))));

    // Verify `stop_without_unlink` drains an already-accepted in-flight control connection!
    let drain_sock = pod_socks.join("drained-in-flight.sock");
    let ctl_sock_raw = ctl_sock.clone();
    let drain_sock_req = drain_sock.clone();
    let vol_sub_drain = vol.mount_subpath.clone();
    let vol_ns_drain = vol.kv_namespace_id;
    let mut raw_stream = tokio::net::UnixStream::connect(&ctl_sock_raw)
        .await
        .expect("connect raw ctl stream");
    // Yield briefly so accept_task accepts the connection and acquires the owned read guard.
    tokio::time::sleep(Duration::from_millis(20)).await;
    let stop_task = tokio::spawn(async move {
        ctl_srv_standby.stop_without_unlink().await;
    });
    tokio::time::sleep(Duration::from_millis(20)).await;
    assert!(
        !stop_task.is_finished(),
        "stop_without_unlink must wait for accepted in-flight control connections"
    );
    let req_json = serde_json::to_string(&zulufs_cli::csi::MountControlRequest::AddBoundListener {
        sock_path: drain_sock_req,
        mount_subpath: vol_sub_drain,
        kv_namespace_id: vol_ns_drain,
        readonly: false,
    })
    .unwrap();
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt};
    raw_stream
        .write_all(format!("{req_json}\n").as_bytes())
        .await
        .unwrap();
    raw_stream.flush().await.unwrap();
    let mut resp_line = String::new();
    let mut raw_reader = tokio::io::BufReader::new(raw_stream);
    raw_reader.read_line(&mut resp_line).await.unwrap();
    assert!(
        resp_line.contains(r#""status":"ok""#),
        "in-flight control request must complete cleanly before stop_without_unlink returns: {resp_line}"
    );
    stop_task.await.unwrap();
    assert!(
        zulufs_usrbio::UsrbioDaemon::remove_bound_listener(&standby_daemon, &drain_sock),
        "listener registered by drained in-flight request must exist on standby_daemon"
    );

    // 4. PermissionDenied on `mount-ctl.sock` (when non-root) MUST propagate as PermissionDenied
    //    rather than being silently swallowed as a crashed `zulufs-mount`.
    // SAFETY: `geteuid` is always safe to call.
    if unsafe { libc::geteuid() } != 0 {
        let eacces_sock = cluster.root.join("eacces-ctl.sock");
        let eacces_srv =
            MountControlServer::start(eacces_sock.clone(), Arc::clone(&standby_daemon))
                .expect("start eacces ctl");
        std::fs::set_permissions(&eacces_sock, std::fs::Permissions::from_mode(0o000)).unwrap();
        let eacces_client = MountControlClient::with_timeouts(
            eacces_sock.clone(),
            Duration::from_millis(200),
            Duration::from_millis(200),
            Duration::from_secs(1),
        );
        let probe_sock = pod_socks.join("should-not-unlink.sock");
        std::fs::write(&probe_sock, b"").unwrap();
        let probe_sock_rm = probe_sock.clone();
        let err = tokio::task::spawn_blocking(move || {
            eacces_client.remove_bound_listener(&probe_sock_rm)
        })
        .await
        .unwrap();
        assert!(
            matches!(err, Err(ZulufsError::PermissionDenied(_))),
            "EACCES on ctl socket must return PermissionDenied, got {err:?}"
        );
        assert!(
            probe_sock.exists(),
            "EACCES must NOT silently unlink pod socket as if zulufs-mount crashed"
        );
        let _ = std::fs::set_permissions(&eacces_sock, std::fs::Permissions::from_mode(0o600));
        eacces_srv.shutdown().await;
    }

    // 5. When `zulufs-mount` is dead (`ctl_sock` has no listener), `RemoveBoundListener` degrades
    //    gracefully by unlinking stale pod socket files locally so `NodeUnpublishVolume` never wedges.
    let stale_sock = pod_socks.join("stale-after-crash.sock");
    std::fs::write(&stale_sock, b"").unwrap();
    let reg_dead = Arc::clone(&registrar);
    let stale_sock_rm = stale_sock.clone();
    let res_dead =
        tokio::task::spawn_blocking(move || reg_dead.remove_bound_listener(&stale_sock_rm))
            .await
            .unwrap()
            .expect("remove when mount daemon dead must not fail");
    assert!(!res_dead);
    assert!(
        !stale_sock.exists(),
        "stale socket file must be unlinked locally when zulufs-mount is dead"
    );

    standby_daemon.shutdown().await;
    standby_client.shutdown();
    cluster.shutdown().await;
}

#[tokio::test]
async fn csi_regression_fixes_stage_unstage_enotconn_paths_controller_and_ro_fsync() {
    let cluster = TestCluster::start().await;
    let shared_fuse = cluster.root.join("fuse-reg");
    let pod_socks = cluster.root.join("pods-reg");
    std::fs::create_dir_all(&shared_fuse).unwrap();

    // --- Fix #10: `validate_clean_absolute_path` rejects `..`, relative, empty, NUL ---
    assert!(validate_clean_absolute_path(Path::new(""), "p").is_err());
    assert!(validate_clean_absolute_path(Path::new("rel/path"), "p").is_err());
    assert!(validate_clean_absolute_path(Path::new("/tmp/a/../b"), "p").is_err());
    assert!(validate_clean_absolute_path(Path::new("/tmp/a\0b"), "p").is_err());
    assert_eq!(
        validate_clean_absolute_path(Path::new("/tmp//a/./b/"), "p").unwrap(),
        PathBuf::from("/tmp/a/b")
    );

    // --- Fix #2: `canonicalize_mount_target_parent_only` NEVER follows trailing symlinks ---
    let mounted_dir = cluster.root.join("mounted-parent");
    std::fs::create_dir_all(&mounted_dir).unwrap();
    let spoof_sock = mounted_dir.join(POD_USRBIO_SOCK_FILENAME);
    std::os::unix::fs::symlink(".", &spoof_sock).unwrap();
    let canon_parent = canonicalize_mount_target_parent_only(&spoof_sock).unwrap();
    assert_eq!(
        canon_parent.file_name().and_then(|s| s.to_str()),
        Some(POD_USRBIO_SOCK_FILENAME),
        "trailing symlink must NOT resolve to parent directory"
    );
    let canon_dir = mounted_dir.canonicalize().unwrap();
    let fake_mountinfo = format!(
        "42 1 0:31 / {} rw,relatime shared:1 - fuse.zulufs zulufs rw\n",
        canon_dir.display()
    );
    assert!(parse_mountinfo_has_target(
        &fake_mountinfo,
        &mounted_dir,
        Some(&canon_dir)
    ));
    assert!(
        !parse_mountinfo_has_target(&fake_mountinfo, &spoof_sock, Some(&canon_parent)),
        "trailing symlink usrbio.sock -> . must NOT match parent mountpoint in mountinfo"
    );

    // Ancestor fallback: when host kubelet root is symlinked (`/sym_kube -> /real_kube`) and the
    // immediate parent directory is inaccessible/dead (simulating `ENOTCONN` on a crashed FUSE
    // mount), `canonicalize_mount_target_parent_only` still resolves the symlinked ancestor while
    // preserving the leaf component verbatim!
    let real_kube = cluster.root.join("real-kube");
    std::fs::create_dir_all(&real_kube).unwrap();
    let sym_kube = cluster.root.join("sym-kube");
    std::os::unix::fs::symlink(&real_kube, &sym_kube).unwrap();
    let dead_mount_sock = sym_kube.join("dead-fuse-mount/usrbio.sock");
    let resolved_dead = canonicalize_mount_target_parent_only(&dead_mount_sock).unwrap();
    let expected_dead = real_kube
        .canonicalize()
        .unwrap()
        .join("dead-fuse-mount/usrbio.sock");
    assert_eq!(resolved_dead, expected_dead);

    // --- Fix #1, #3, #5, #10: Node stage/unstage/publish/unpublish regressions ---
    let mounter = Arc::new(RecordingMounter::default());
    mounter.register_existing_mount(&shared_fuse);
    let node = CsiNodeService::with_mounter(
        CsiNodeConfig {
            node_id: "worker-reg".into(),
            shared_fuse_mountpoint: shared_fuse.clone(),
            pod_socket_dir: pod_socks.clone(),
        },
        Arc::clone(&cluster.daemon),
        Arc::clone(&mounter) as Arc<dyn MountOps>,
    );

    // Reject `..` paths across all Node ops.
    assert!(matches!(
        node.node_stage_volume(NodeStageVolumeReq {
            volume_id: "v1".into(),
            staging_target_path: cluster.root.join("a/../stage"),
            mount_subpath: "csi_vols/v1".into(),
            kv_namespace_id: KvNamespaceId(1),
        }),
        Err(ZulufsError::InvalidArgument(_))
    ));
    assert!(matches!(
        node.node_unstage_volume(NodeUnstageVolumeReq {
            volume_id: "v1".into(),
            staging_target_path: cluster.root.join("a/../stage"),
        }),
        Err(ZulufsError::InvalidArgument(_))
    ));
    assert!(matches!(
        node.node_unpublish_volume(NodeUnpublishVolumeReq {
            volume_id: "v1".into(),
            target_path: cluster.root.join("a/../target"),
        }),
        Err(ZulufsError::InvalidArgument(_))
    ));

    // Stage `v1` at `stage_1` -> make_slave called.
    let stage_1 = cluster.root.join("stage-v1");
    let stage_2 = cluster.root.join("stage-v1-other");
    node.node_stage_volume(NodeStageVolumeReq {
        volume_id: "v1".into(),
        staging_target_path: stage_1.clone(),
        mount_subpath: "csi_vols/v1".into(),
        kv_namespace_id: KvNamespaceId(10),
    })
    .expect("stage v1");
    assert!(
        mounter
            .ops()
            .iter()
            .any(|op| matches!(op, MountOpLog::MakeSlave { target } if target == &stage_1))
    );

    // Fix #5: Re-staging `v1` at a different path or with conflicting context -> AlreadyExists.
    assert!(matches!(
        node.node_stage_volume(NodeStageVolumeReq {
            volume_id: "v1".into(),
            staging_target_path: stage_2.clone(),
            mount_subpath: "csi_vols/v1".into(),
            kv_namespace_id: KvNamespaceId(10),
        }),
        Err(ZulufsError::AlreadyExists(_))
    ));
    assert!(matches!(
        node.node_stage_volume(NodeStageVolumeReq {
            volume_id: "v1".into(),
            staging_target_path: stage_1.clone(),
            mount_subpath: "csi_vols/v1-other".into(),
            kv_namespace_id: KvNamespaceId(10),
        }),
        Err(ZulufsError::AlreadyExists(_))
    ));
    assert!(matches!(
        node.node_stage_volume(NodeStageVolumeReq {
            volume_id: "v1".into(),
            staging_target_path: stage_1.clone(),
            mount_subpath: "csi_vols/v1".into(),
            kv_namespace_id: KvNamespaceId(99),
        }),
        Err(ZulufsError::AlreadyExists(_))
    ));

    // Fix #10: `node_unstage_volume` with mismatched path returns error and keeps `staged_count() == 1`.
    assert!(matches!(
        node.node_unstage_volume(NodeUnstageVolumeReq {
            volume_id: "v1".into(),
            staging_target_path: stage_2,
        }),
        Err(ZulufsError::InvalidArgument(_))
    ));
    assert_eq!(node.staged_count(), 1);

    // Fix #1: Direct Rust `node_publish_volume` WITHOUT staging calls `make_slave` on `target_path`
    // BEFORE binding `usrbio.sock`!
    let direct_target = cluster.root.join("direct-pod/mount");
    node.node_publish_volume(NodePublishVolumeReq {
        volume_id: "v-direct".into(),
        pod_uid: "pod-direct".into(),
        target_path: direct_target.clone(),
        mount_subpath: "csi_vols/v-direct".into(),
        kv_namespace_id: KvNamespaceId(55),
        pod_usrbio_sock: None,
    })
    .expect("direct publish");
    let ops = mounter.ops();
    let slave_idx = ops
        .iter()
        .position(|op| matches!(op, MountOpLog::MakeSlave { target } if target == &direct_target))
        .expect("make_slave called on direct target_path");
    let sock_bind_idx = ops
        .iter()
        .position(|op| {
            matches!(op, MountOpLog::Bind { target, .. } if target == &direct_target.join(POD_USRBIO_SOCK_FILENAME))
        })
        .expect("usrbio.sock bound");
    assert!(
        slave_idx < sock_bind_idx,
        "make_slave on target_path must occur before child usrbio.sock bind-mount"
    );

    // Fix #10: Already-published `target_path` rejects conflicting `mount_subpath` or `kv_namespace_id`.
    assert!(matches!(
        node.node_publish_volume(NodePublishVolumeReq {
            volume_id: "v-direct".into(),
            pod_uid: "pod-direct".into(),
            target_path: direct_target.clone(),
            mount_subpath: "csi_vols/other-subpath".into(),
            kv_namespace_id: KvNamespaceId(55),
            pod_usrbio_sock: None,
        }),
        Err(ZulufsError::AlreadyExists(_))
    ));
    assert!(matches!(
        node.node_publish_volume(NodePublishVolumeReq {
            volume_id: "v-direct".into(),
            pod_uid: "pod-direct".into(),
            target_path: direct_target.clone(),
            mount_subpath: "csi_vols/v-direct".into(),
            kv_namespace_id: KvNamespaceId(999),
            pod_usrbio_sock: None,
        }),
        Err(ZulufsError::AlreadyExists(_))
    ));

    // Fix #3 & #10: Mismatched `volume_id` on `node_unpublish_volume` is rejected without unmounting,
    // and `ENOTCONN` on `target_path/usrbio.sock`, `target_path`, or `staging_target_path` falls
    // back to `detach_unmount`.
    assert!(matches!(
        node.node_unpublish_volume(NodeUnpublishVolumeReq {
            volume_id: "wrong-volume-id".into(),
            target_path: direct_target.clone(),
        }),
        Err(ZulufsError::InvalidArgument(_))
    ));
    assert_eq!(node.published_count(), 1);

    mounter.set_fail_on_unmount_suffix_with_errno(Some(POD_USRBIO_SOCK_FILENAME), libc::ENOTCONN);
    node.node_unpublish_volume(NodeUnpublishVolumeReq {
        volume_id: "v-direct".into(),
        target_path: direct_target.clone(),
    })
    .expect("ENOTCONN on usrbio.sock must fall back to detach_unmount(target_path)");
    mounter.set_fail_on_unmount_suffix(None);
    assert_eq!(node.published_count(), 0);
    assert!(
        mounter.ops().iter().any(
            |op| matches!(op, MountOpLog::DetachUnmount { target } if target == &direct_target)
        ),
        "expected detach_unmount on target_path after ENOTCONN on usrbio.sock"
    );

    // Direct `ENOTCONN` on `node_unstage_volume` falls back to `detach_unmount(staging_target_path)`.
    mounter.set_fail_on_unmount_suffix_with_errno(Some("stage-v1"), libc::ENOTCONN);
    node.node_unstage_volume(NodeUnstageVolumeReq {
        volume_id: "v1".into(),
        staging_target_path: stage_1.clone(),
    })
    .expect("ENOTCONN on staging_target_path must fall back to detach_unmount");
    mounter.set_fail_on_unmount_suffix(None);
    assert_eq!(node.staged_count(), 0);
    assert!(
        mounter
            .ops()
            .iter()
            .any(|op| matches!(op, MountOpLog::DetachUnmount { target } if target == &stage_1))
    );

    // Fix #2: Existing directory at `usrbio.sock` placeholder rejected with InvalidArgument.
    let dir_placeholder_sub = shared_fuse.join("csi_vols/v-dir-placeholder");
    std::fs::create_dir_all(dir_placeholder_sub.join(POD_USRBIO_SOCK_FILENAME)).unwrap();
    assert!(matches!(
        node.node_publish_volume(NodePublishVolumeReq {
            volume_id: "v-dir-placeholder".into(),
            pod_uid: "pod-dir".into(),
            target_path: cluster.root.join("pod-dir/mount"),
            mount_subpath: "csi_vols/v-dir-placeholder".into(),
            kv_namespace_id: KvNamespaceId(66),
            pod_usrbio_sock: None,
        }),
        Err(ZulufsError::InvalidArgument(_))
    ));

    // --- Fix #8: Controller capacity=0, max_inodes, tenant_namespace conflicts & non-dir checks ---
    let ctrl = CsiControllerService::new(Arc::clone(&cluster.client), "csi_reg_vols");
    // Volume created with unlimited capacity (0) MUST reject subsequent required_bytes > 0 or limit_bytes > 0!
    let _zero_vol = ctrl
        .create_volume(CreateVolumeReq {
            volume_id: "pvc-zero".into(),
            capacity_bytes: 0,
            max_inodes: 500,
            dir_shards: vec![],
            tenant_namespace: Some("tenant-alpha".into()),
        })
        .await
        .expect("create pvc-zero");
    assert!(matches!(
        ctrl.create_volume(CreateVolumeReq {
            volume_id: "pvc-zero".into(),
            capacity_bytes: 1024,
            max_inodes: 500,
            dir_shards: vec![],
            tenant_namespace: Some("tenant-alpha".into()),
        })
        .await,
        Err(ZulufsError::AlreadyExists(_))
    ));
    assert!(matches!(
        ctrl.create_volume_with_limit(
            CreateVolumeReq {
                volume_id: "pvc-zero".into(),
                capacity_bytes: 0,
                max_inodes: 500,
                dir_shards: vec![],
                tenant_namespace: Some("tenant-alpha".into()),
            },
            1024 * 1024,
        )
        .await,
        Err(ZulufsError::AlreadyExists(_))
    ));
    // Conflicting `max_inodes` (cached AND post-restart) -> AlreadyExists.
    assert!(matches!(
        ctrl.create_volume(CreateVolumeReq {
            volume_id: "pvc-zero".into(),
            capacity_bytes: 0,
            max_inodes: 999,
            dir_shards: vec![],
            tenant_namespace: Some("tenant-alpha".into()),
        })
        .await,
        Err(ZulufsError::AlreadyExists(_))
    ));
    let ctrl_restarted = CsiControllerService::new(Arc::clone(&cluster.client), "csi_reg_vols");
    assert!(matches!(
        ctrl_restarted
            .create_volume(CreateVolumeReq {
                volume_id: "pvc-zero".into(),
                capacity_bytes: 0,
                max_inodes: 999,
                dir_shards: vec![],
                tenant_namespace: None,
            })
            .await,
        Err(ZulufsError::AlreadyExists(_))
    ));
    // Conflicting `tenant_namespace` on cached entry -> AlreadyExists.
    assert!(matches!(
        ctrl.create_volume(CreateVolumeReq {
            volume_id: "pvc-zero".into(),
            capacity_bytes: 0,
            max_inodes: 500,
            dir_shards: vec![],
            tenant_namespace: Some("tenant-beta".into()),
        })
        .await,
        Err(ZulufsError::AlreadyExists(_))
    ));

    // Non-directory entry at `<volumes_root>/<volume_id>` -> NotADirectory.
    let reg_root = cluster
        .client
        .lookup(InodeId::ROOT, "csi_reg_vols")
        .await
        .unwrap();
    let (f_fh, _) = cluster
        .client
        .create(reg_root.inode_id, "not-a-dir", 0o644, None)
        .await
        .unwrap();
    cluster.client.close(&f_fh).await.unwrap();
    assert!(matches!(
        ctrl.create_volume(CreateVolumeReq {
            volume_id: "not-a-dir".into(),
            capacity_bytes: 0,
            max_inodes: 0,
            dir_shards: vec![],
            tenant_namespace: None,
        })
        .await,
        Err(ZulufsError::NotADirectory(_))
    ));
    assert!(matches!(
        ctrl.volume_exists("not-a-dir").await,
        Err(ZulufsError::NotADirectory(_))
    ));
    assert!(matches!(
        ctrl.expand_volume("not-a-dir", 4096).await,
        Err(ZulufsError::NotADirectory(_))
    ));
    assert!(matches!(
        ctrl.delete_volume(DeleteVolumeReq {
            volume_id: "not-a-dir".into(),
        })
        .await,
        Err(ZulufsError::NotADirectory(_))
    ));

    // --- Fix #6: Paginated recursive DeleteVolume (> 256 files across multiple readdir pages) ---
    let paged_vol = ctrl
        .create_volume(CreateVolumeReq {
            volume_id: "pvc-many-files".into(),
            capacity_bytes: 0,
            max_inodes: 0,
            dir_shards: vec![],
            tenant_namespace: None,
        })
        .await
        .expect("create pvc-many-files");
    for idx in 0..270u32 {
        let (fh, _) = cluster
            .client
            .create(paged_vol.dir_ino, &format!("f-{idx:03}.dat"), 0o644, None)
            .await
            .expect("create paginated file");
        cluster.client.close(&fh).await.expect("close");
    }
    ctrl.delete_volume(DeleteVolumeReq {
        volume_id: "pvc-many-files".into(),
    })
    .await
    .expect("recursive DeleteVolume must paginate across > 256 entries");
    assert!(!ctrl.volume_exists("pvc-many-files").await.unwrap());

    // --- Fix #11 (Codex P1): USRBIO `Fsync` is mutating at the session boundary, while
    //     `ZulufsClient::fsync` on a read-only handle still flushes inode-wide `buffered_small` ---
    assert!(UsrbioRequest::Fsync { handle_id: 1 }.is_mutating());
    let (w_fh, _) = cluster
        .client
        .create(InodeId::ROOT, "ro-fsync-probe.bin", 0o644, None)
        .await
        .unwrap();
    cluster.client.pwrite(&w_fh, 0, b"hello").await.unwrap();
    assert_eq!(
        cluster
            .client
            .getattr(w_fh.inode_id)
            .await
            .unwrap()
            .attr
            .size,
        0,
        "small write should remain buffered before fsync"
    );
    let (ro_fh, _open_resp) = cluster
        .client
        .open(w_fh.inode_id, false, false, None)
        .await
        .unwrap();
    assert!(!ro_fh.writable);
    assert_eq!(
        cluster
            .client
            .getattr(w_fh.inode_id)
            .await
            .unwrap()
            .attr
            .size,
        0,
        "same-session read-only open does not flush buffered_small"
    );
    let synced_attr = cluster
        .client
        .fsync(&ro_fh)
        .await
        .expect("RO handle fsync must flush buffered writes");
    assert_eq!(synced_attr.inode_id, w_fh.inode_id);
    assert_eq!(synced_attr.size, 5);
    assert_eq!(
        cluster
            .client
            .getattr(w_fh.inode_id)
            .await
            .unwrap()
            .attr
            .size,
        5
    );
    let second_client = ZulufsClient::connect(ZulufsClientConfig::new(vec![
        cluster.meta.endpoint().clone(),
    ]))
    .await
    .expect("connect second client");
    assert_eq!(
        second_client.pread(w_fh.inode_id, 0, 16).await.unwrap(),
        b"hello"
    );
    second_client.shutdown();
    cluster.client.close(&ro_fh).await.unwrap();
    cluster.client.close(&w_fh).await.unwrap();

    // --- Codex P2: Recover partially provisioned volumes on CreateVolume retries ---
    // 1. Simulate crash after `mkdir` succeeded and before `set_dir_quota` committed.
    let partial_attr = cluster
        .client
        .mkdir(reg_root.inode_id, "pvc-partial-crash", 0o777)
        .await
        .expect("mkdir partial volume");
    let recovered = ctrl
        .create_volume(CreateVolumeReq {
            volume_id: "pvc-partial-crash".into(),
            capacity_bytes: 4 * 1024 * 1024,
            max_inodes: 250,
            dir_shards: vec![],
            tenant_namespace: None,
        })
        .await
        .expect("CreateVolume retry must finish partial provisioning");
    assert_eq!(recovered.dir_ino, partial_attr.inode_id);
    assert_eq!(recovered.capacity_bytes, 4 * 1024 * 1024);
    assert_eq!(recovered.max_inodes, 250);
    let persisted_q = cluster
        .client
        .get_dir_quota(recovered.dir_ino)
        .await
        .unwrap()
        .expect("recovered volume must persist DirQuota");
    assert_eq!(persisted_q.max_bytes, 4 * 1024 * 1024);
    assert_eq!(persisted_q.max_inodes, 250);

    let ctrl_restarted_p2 = CsiControllerService::new(Arc::clone(&cluster.client), "csi_reg_vols");
    let retry_ok = ctrl_restarted_p2
        .create_volume(CreateVolumeReq {
            volume_id: "pvc-partial-crash".into(),
            capacity_bytes: 4 * 1024 * 1024,
            max_inodes: 250,
            dir_shards: vec![],
            tenant_namespace: None,
        })
        .await
        .expect("idempotent retry on restarted controller must succeed");
    assert_eq!(retry_ok.dir_ino, recovered.dir_ino);
    assert!(matches!(
        ctrl_restarted_p2
            .create_volume(CreateVolumeReq {
                volume_id: "pvc-partial-crash".into(),
                capacity_bytes: 8 * 1024 * 1024,
                max_inodes: 250,
                dir_shards: vec![],
                tenant_namespace: None,
            })
            .await,
        Err(ZulufsError::AlreadyExists(_))
    ));
    assert!(matches!(
        ctrl_restarted_p2
            .create_volume(CreateVolumeReq {
                volume_id: "pvc-partial-crash".into(),
                capacity_bytes: 4 * 1024 * 1024,
                max_inodes: 300,
                dir_shards: vec![],
                tenant_namespace: None,
            })
            .await,
        Err(ZulufsError::AlreadyExists(_))
    ));

    // 2. Simulate crash after `mkdir` + `pre_shard_dir` and before `set_dir_quota`.
    let partial_sharded = cluster
        .client
        .mkdir(reg_root.inode_id, "pvc-partial-sharded", 0o777)
        .await
        .expect("mkdir partial sharded volume");
    cluster
        .client
        .pre_shard_dir(
            partial_sharded.inode_id,
            vec![HomeShardId(0), HomeShardId(1)],
        )
        .await
        .expect("pre-shard partial volume");
    assert!(matches!(
        ctrl_restarted_p2
            .create_volume(CreateVolumeReq {
                volume_id: "pvc-partial-sharded".into(),
                capacity_bytes: 2 * 1024 * 1024,
                max_inodes: 100,
                dir_shards: vec![HomeShardId(1), HomeShardId(0)],
                tenant_namespace: None,
            })
            .await,
        Err(ZulufsError::AlreadyExists(_))
    ));
    let recovered_sharded = ctrl_restarted_p2
        .create_volume(CreateVolumeReq {
            volume_id: "pvc-partial-sharded".into(),
            capacity_bytes: 2 * 1024 * 1024,
            max_inodes: 100,
            dir_shards: vec![HomeShardId(0), HomeShardId(1)],
            tenant_namespace: None,
        })
        .await
        .expect("matching pre-sharded retry must persist DirQuota and succeed");
    assert_eq!(
        cluster
            .client
            .get_dir_quota(recovered_sharded.dir_ino)
            .await
            .unwrap()
            .expect("DirQuota persisted after sharded recovery")
            .max_bytes,
        2 * 1024 * 1024
    );

    // 3. Completed unlimited volume (0, 0) persists DirQuota(0, 0) and rejects positive bounds after restart.
    let unlimited_vol = ctrl
        .create_volume(CreateVolumeReq {
            volume_id: "pvc-unlimited-marker".into(),
            capacity_bytes: 0,
            max_inodes: 0,
            dir_shards: vec![],
            tenant_namespace: None,
        })
        .await
        .expect("create unlimited volume");
    let unlimited_q = cluster
        .client
        .get_dir_quota(unlimited_vol.dir_ino)
        .await
        .unwrap()
        .expect("unlimited volume must persist DirQuota(0, 0) completion marker");
    assert_eq!(unlimited_q.max_bytes, 0);
    assert_eq!(unlimited_q.max_inodes, 0);
    assert!(matches!(
        ctrl_restarted_p2
            .create_volume(CreateVolumeReq {
                volume_id: "pvc-unlimited-marker".into(),
                capacity_bytes: 1024,
                max_inodes: 0,
                dir_shards: vec![],
                tenant_namespace: None,
            })
            .await,
        Err(ZulufsError::AlreadyExists(_))
    ));
    assert!(matches!(
        ctrl_restarted_p2
            .create_volume_with_limit(
                CreateVolumeReq {
                    volume_id: "pvc-unlimited-marker".into(),
                    capacity_bytes: 0,
                    max_inodes: 0,
                    dir_shards: vec![],
                    tenant_namespace: None,
                },
                1024,
            )
            .await,
        Err(ZulufsError::AlreadyExists(_))
    ));

    // 4. Pre-existing non-empty directory without DirQuota is treated as existing unlimited (not incomplete).
    let populated_dir = cluster
        .client
        .mkdir(reg_root.inode_id, "pvc-populated-no-quota", 0o777)
        .await
        .expect("mkdir populated dir");
    let (pfh, _) = cluster
        .client
        .create(populated_dir.inode_id, "existing.dat", 0o644, None)
        .await
        .expect("create file in populated dir");
    cluster.client.close(&pfh).await.unwrap();
    assert!(matches!(
        ctrl_restarted_p2
            .create_volume(CreateVolumeReq {
                volume_id: "pvc-populated-no-quota".into(),
                capacity_bytes: 1024,
                max_inodes: 0,
                dir_shards: vec![],
                tenant_namespace: None,
            })
            .await,
        Err(ZulufsError::AlreadyExists(_))
    ));
    assert!(
        cluster
            .client
            .get_dir_quota(populated_dir.inode_id)
            .await
            .unwrap()
            .is_none()
    );

    cluster.shutdown().await;
}

#[tokio::test]
async fn csi_node_self_heals_stale_enotconn_stage_and_publish_mounts() {
    let cluster = TestCluster::start().await;
    let shared_fuse = cluster.root.join("fuse-stale");
    let pod_socks = cluster.root.join("pods-stale");
    std::fs::create_dir_all(&shared_fuse).unwrap();

    let ctrl = CsiControllerService::new(Arc::clone(&cluster.client), "csi_stale");
    let vol = ctrl
        .create_volume(CreateVolumeReq {
            volume_id: "pvc-stale".into(),
            capacity_bytes: 2 * 1024 * 1024,
            max_inodes: 0,
            dir_shards: vec![],
            tenant_namespace: Some("ns-stale".into()),
        })
        .await
        .expect("create pvc-stale");

    let mounter = Arc::new(RecordingMounter::default());
    mounter.register_existing_mount(&shared_fuse);
    let node = CsiNodeService::with_mounter(
        CsiNodeConfig {
            node_id: "worker-stale".into(),
            shared_fuse_mountpoint: shared_fuse.clone(),
            pod_socket_dir: pod_socks.clone(),
        },
        Arc::clone(&cluster.daemon),
        Arc::clone(&mounter) as Arc<dyn MountOps>,
    );

    let stage_path = cluster.root.join("stage-stale");
    node.node_stage_volume(NodeStageVolumeReq {
        volume_id: vol.volume_id.clone(),
        staging_target_path: stage_path.clone(),
        mount_subpath: vol.mount_subpath.clone(),
        kv_namespace_id: vol.kv_namespace_id,
    })
    .expect("initial stage");

    // 1. Simulate `zulufs-mount` crash + restart: `stage_path` is now a stale `ENOTCONN` mount.
    //    Retrying `node_stage_volume` MUST detach and cleanly re-bind `stage_path`!
    mounter.mark_stale(&stage_path);
    assert!(mounter.is_stale_mount(&stage_path));
    node.node_stage_volume(NodeStageVolumeReq {
        volume_id: vol.volume_id.clone(),
        staging_target_path: stage_path.clone(),
        mount_subpath: vol.mount_subpath.clone(),
        kv_namespace_id: vol.kv_namespace_id,
    })
    .expect("node_stage_volume must self-heal stale ENOTCONN stage mount");
    assert!(!mounter.is_stale_mount(&stage_path));
    assert!(
        mounter
            .ops()
            .iter()
            .any(|op| matches!(op, MountOpLog::DetachUnmount { target } if target == &stage_path)),
        "expected detach_unmount on stale stage_path"
    );

    // 2. Publish Pod A, then simulate another `zulufs-mount` crash + restart leaving BOTH
    //    `stage_path` and `target_a` stale (`ENOTCONN`). Calling `node_publish_volume_with_options`
    //    again MUST NOT short-circuit on `self.published`; it must detach and self-heal BOTH!
    let target_a = cluster.root.join("pod-stale-a/mount");
    let pub_a1 = node
        .node_publish_volume_with_options(
            NodePublishVolumeReq {
                volume_id: vol.volume_id.clone(),
                pod_uid: "pod-a".into(),
                target_path: target_a.clone(),
                mount_subpath: vol.mount_subpath.clone(),
                kv_namespace_id: vol.kv_namespace_id,
                pod_usrbio_sock: None,
            },
            Some(stage_path.clone()),
            false,
        )
        .expect("initial publish A");
    assert_eq!(node.published_count(), 1);

    mounter.mark_stale(&stage_path);
    mounter.mark_stale(&target_a);
    let pub_a2 = node
        .node_publish_volume_with_options(
            NodePublishVolumeReq {
                volume_id: vol.volume_id.clone(),
                pod_uid: "pod-a".into(),
                target_path: target_a.clone(),
                mount_subpath: vol.mount_subpath.clone(),
                kv_namespace_id: vol.kv_namespace_id,
                pod_usrbio_sock: None,
            },
            Some(stage_path.clone()),
            false,
        )
        .expect("cached publish retry must self-heal stale stage + target mounts");
    assert!(!mounter.is_stale_mount(&stage_path));
    assert!(!mounter.is_stale_mount(&target_a));
    assert_eq!(pub_a2.pod_usrbio_sock, pub_a1.pod_usrbio_sock);
    assert!(
        mounter
            .ops()
            .iter()
            .any(|op| matches!(op, MountOpLog::DetachUnmount { target } if target == &target_a)),
        "expected detach_unmount on stale target_a"
    );

    // Verify the re-published host bound socket serves USRBIO cleanly!
    let host_sock_a = pub_a2.host_usrbio_sock.clone().unwrap();
    tokio::task::spawn_blocking(move || {
        let c = UsrbioClient::connect(UsrbioClientConfig::new(host_sock_a))
            .expect("connect healed pod A socket");
        c.ping().expect("ping after self-heal");
    })
    .await
    .unwrap();

    // 3. Simulate `zulufs-csi-node` restart (fresh `CsiNodeService` with empty `self.staged` and
    //    `self.published`) after `zulufs-mount` crash:
    //    3a. Stale `stage_path` without matching `self.staged` entry MUST fail with `StaleHandle`
    //        (mapped to `FailedPrecondition` so kubelet re-stages safely).
    let restarted_node = CsiNodeService::with_mounter(
        CsiNodeConfig {
            node_id: "worker-stale".into(),
            shared_fuse_mountpoint: shared_fuse.clone(),
            pod_socket_dir: pod_socks.clone(),
        },
        Arc::clone(&cluster.daemon),
        Arc::clone(&mounter) as Arc<dyn MountOps>,
    );
    mounter.mark_stale(&stage_path);
    let err_unstaged_stale = restarted_node.node_publish_volume_with_options(
        NodePublishVolumeReq {
            volume_id: vol.volume_id.clone(),
            pod_uid: "pod-b".into(),
            target_path: cluster.root.join("pod-stale-b/mount"),
            mount_subpath: vol.mount_subpath.clone(),
            kv_namespace_id: vol.kv_namespace_id,
            pod_usrbio_sock: None,
        },
        Some(stage_path.clone()),
        false,
    );
    assert!(
        matches!(err_unstaged_stale, Err(ZulufsError::StaleHandle(_))),
        "stale stage without matching staged record must return StaleHandle, got {err_unstaged_stale:?}"
    );

    //    3b. Once kubelet re-stages `stage_path` (healthy again), publishing onto a stale
    //        `target_a` (not in `restarted_node.published`) MUST detach and re-bind cleanly!
    restarted_node
        .node_stage_volume(NodeStageVolumeReq {
            volume_id: vol.volume_id.clone(),
            staging_target_path: stage_path.clone(),
            mount_subpath: vol.mount_subpath.clone(),
            kv_namespace_id: vol.kv_namespace_id,
        })
        .expect("re-stage on restarted node");
    mounter.mark_stale(&target_a);
    restarted_node
        .node_publish_volume_with_options(
            NodePublishVolumeReq {
                volume_id: vol.volume_id.clone(),
                pod_uid: "pod-a".into(),
                target_path: target_a.clone(),
                mount_subpath: vol.mount_subpath.clone(),
                kv_namespace_id: vol.kv_namespace_id,
                pod_usrbio_sock: None,
            },
            Some(stage_path.clone()),
            false,
        )
        .expect("fresh publish on restarted node must self-heal stale target_a");
    assert!(!mounter.is_stale_mount(&target_a));

    // 4. Stale `shared_fuse_mountpoint` itself (`ENOTCONN`) MUST reject both stage and publish
    //    with `TransportClosed` (gRPC `Unavailable`), and an externally unmounted `target_a` (even
    //    when still cached in `self.published`) MUST re-publish cleanly instead of short-circuiting!
    mounter.mark_stale(&shared_fuse);
    assert!(matches!(
        restarted_node.node_stage_volume(NodeStageVolumeReq {
            volume_id: vol.volume_id.clone(),
            staging_target_path: stage_path.clone(),
            mount_subpath: vol.mount_subpath.clone(),
            kv_namespace_id: vol.kv_namespace_id,
        }),
        Err(ZulufsError::TransportClosed(_))
    ));
    mounter.detach_unmount(&shared_fuse).unwrap();
    mounter.register_existing_mount(&shared_fuse);

    mounter.unmount(&target_a).unwrap();
    assert!(!mounter.is_mountpoint(&target_a).unwrap());
    restarted_node
        .node_publish_volume_with_options(
            NodePublishVolumeReq {
                volume_id: vol.volume_id.clone(),
                pod_uid: "pod-a".into(),
                target_path: target_a.clone(),
                mount_subpath: vol.mount_subpath.clone(),
                kv_namespace_id: vol.kv_namespace_id,
                pod_usrbio_sock: None,
            },
            Some(stage_path.clone()),
            false,
        )
        .expect("cached publish retry must re-bind an externally unmounted target_a");
    assert!(mounter.is_mountpoint(&target_a).unwrap());

    restarted_node
        .node_unpublish_volume(NodeUnpublishVolumeReq {
            volume_id: vol.volume_id.clone(),
            target_path: target_a,
        })
        .expect("unpublish healed target_a");
    restarted_node
        .node_unstage_volume(NodeUnstageVolumeReq {
            volume_id: vol.volume_id,
            staging_target_path: stage_path,
        })
        .expect("unstage healed stage_path");

    cluster.shutdown().await;
}

#[tokio::test]
async fn csi_cli_and_service_validation_volumes_root_node_id_and_socket_mode() {
    let cluster = TestCluster::start().await;

    // 1. `validate_volumes_root` and `CsiControllerService::try_new` / method validation.
    assert!(validate_volumes_root("csi_volumes").is_ok());
    let long_name = "a".repeat(256);
    for bad in [
        "",
        ".",
        "..",
        "a/b",
        "/abs",
        "bad\0name",
        long_name.as_str(),
    ] {
        assert!(
            matches!(
                validate_volumes_root(bad),
                Err(ZulufsError::InvalidArgument(_))
            ),
            "expected InvalidArgument for volumes_root='{bad}'"
        );
        assert!(matches!(
            CsiControllerService::try_new(Arc::clone(&cluster.client), bad),
            Err(ZulufsError::InvalidArgument(_))
        ));
    }
    let bad_ctrl = CsiControllerService::new(Arc::clone(&cluster.client), "bad/root");
    assert!(matches!(
        bad_ctrl
            .create_volume(CreateVolumeReq {
                volume_id: "pvc-bad-root".into(),
                capacity_bytes: 0,
                max_inodes: 0,
                dir_shards: vec![],
                tenant_namespace: None,
            })
            .await,
        Err(ZulufsError::InvalidArgument(_))
    ));
    assert!(matches!(
        bad_ctrl.volume_exists("pvc-bad-root").await,
        Err(ZulufsError::InvalidArgument(_))
    ));
    // Even with opaque invalid `volume_id`, misconfigured `volumes_root` must still fail fast.
    assert!(matches!(
        bad_ctrl.volume_exists("opaque/id").await,
        Err(ZulufsError::InvalidArgument(_))
    ));
    assert!(matches!(
        bad_ctrl
            .delete_volume(DeleteVolumeReq {
                volume_id: "opaque/id".into(),
            })
            .await,
        Err(ZulufsError::InvalidArgument(_))
    ));
    assert!(matches!(
        bad_ctrl.expand_volume("opaque/id", 4096).await,
        Err(ZulufsError::InvalidArgument(_))
    ));

    // 2. CLI startup validation: `zulufs-csi controller` rejects invalid `--volumes-root` and
    //    `zulufs-csi node` rejects empty / whitespace `--node-id` before connecting.
    let bin = env!("CARGO_BIN_EXE_zulufs-csi");
    let bad_root_out = Command::new(bin)
        .args([
            "controller",
            "--meta-endpoints=127.0.0.1:1",
            "--endpoint",
            &cluster.root.join("bad-root.sock").to_string_lossy(),
            "--volumes-root=bad/root",
        ])
        .output()
        .expect("run zulufs-csi controller with bad volumes_root");
    assert!(
        !bad_root_out.status.success(),
        "zulufs-csi controller must fail on invalid --volumes-root"
    );
    assert!(
        String::from_utf8_lossy(&bad_root_out.stderr).contains("volumes_root"),
        "expected volumes_root error on stderr, got: {}",
        String::from_utf8_lossy(&bad_root_out.stderr)
    );

    for bad_node_id in ["", "   "] {
        let bad_node_out = Command::new(bin)
            .args([
                "node",
                &format!("--node-id={bad_node_id}"),
                "--endpoint",
                &cluster.root.join("bad-node.sock").to_string_lossy(),
                "--mount-ctl-sock",
                &cluster.root.join("unused-ctl.sock").to_string_lossy(),
            ])
            .output()
            .expect("run zulufs-csi node with empty node_id");
        assert!(
            !bad_node_out.status.success(),
            "zulufs-csi node must reject empty/whitespace --node-id='{bad_node_id}'"
        );
        assert!(
            String::from_utf8_lossy(&bad_node_out.stderr).contains("--node-id"),
            "expected --node-id error on stderr, got: {}",
            String::from_utf8_lossy(&bad_node_out.stderr)
        );
    }

    // 3. `CsiNodeGrpc::node_get_info` returns `Code::Internal` when `node_id` is empty/whitespace,
    //    AND `serve_controller_unix` / `serve_node_unix` enforce `0o600` socket permissions!
    let ctrl_sock = cluster.root.join("perm-ctrl.sock");
    let ctrl_svc = Arc::new(
        CsiControllerService::try_new(Arc::clone(&cluster.client), "csi_perm_vols")
            .expect("valid volumes_root"),
    );
    let (ctrl_sd_tx, ctrl_sd_rx) = oneshot::channel::<()>();
    let ctrl_sock_srv = ctrl_sock.clone();
    let ctrl_h = tokio::spawn(async move {
        serve_controller_unix(&ctrl_sock_srv, ctrl_svc, async {
            let _ = ctrl_sd_rx.await;
        })
        .await
    });

    let node_sock = cluster.root.join("perm-node.sock");
    let empty_node_svc = Arc::new(CsiNodeService::new("   ", Arc::clone(&cluster.daemon)));
    let (node_sd_tx, node_sd_rx) = oneshot::channel::<()>();
    let node_sock_srv = node_sock.clone();
    let node_h = tokio::spawn(async move {
        serve_node_unix(&node_sock_srv, empty_node_svc, async {
            let _ = node_sd_rx.await;
        })
        .await
    });

    for sock in [&ctrl_sock, &node_sock] {
        for _ in 0..50 {
            if sock.exists() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        let mode = std::fs::metadata(sock).unwrap().permissions().mode() & 0o777;
        assert_eq!(
            mode,
            0o600,
            "CSI gRPC UNIX socket {} must have mode 0o600, got {:o}",
            sock.display(),
            mode
        );
    }

    let node_ch = connect_unix_channel(&node_sock)
        .await
        .expect("connect node");
    let mut node_client = NodeClient::new(node_ch);
    let info_err = node_client
        .node_get_info(NodeGetInfoRequest::default())
        .await
        .expect_err("empty/whitespace node_id must fail NodeGetInfo");
    assert_eq!(info_err.code(), Code::Internal);

    let _ = node_sd_tx.send(());
    let _ = ctrl_sd_tx.send(());
    node_h.await.unwrap().unwrap();
    ctrl_h.await.unwrap().unwrap();
    cluster.shutdown().await;
}

#[test]
fn csi_mount_flags_validation_matching_and_linux_bit_merge() {
    let parsed = parse_csi_mount_flags(&[
        "noexec,nosuid".to_owned(),
        "nodev".to_owned(),
        "noatime".to_owned(),
        "nodiratime".to_owned(),
        "ro".to_owned(),
    ])
    .expect("valid mount flags");
    assert_eq!(
        parsed.options,
        BindMountOptions {
            readonly: true,
            noexec: true,
            nosuid: true,
            nodev: true,
            noatime: true,
            nodiratime: true,
            relatime: false,
            strictatime: false,
        }
    );
    assert!(!parsed.explicit_rw);
    assert!(parsed.options.needs_remount());

    let rw_parsed = parse_csi_mount_flags(&["rw".to_owned()]).expect("valid rw");
    assert!(!rw_parsed.options.readonly);
    assert!(rw_parsed.explicit_rw);

    for bad in [
        vec!["".to_owned()],
        vec!["noexec,".to_owned()],
        vec!["nosymfollow".to_owned()],
        vec!["sync".to_owned()],
        vec!["uid=1000".to_owned()],
        vec!["exec".to_owned()],
        vec!["ro".to_owned(), "rw".to_owned()],
        vec!["noatime".to_owned(), "relatime".to_owned()],
        vec!["relatime".to_owned(), "strictatime".to_owned()],
    ] {
        assert!(
            parse_csi_mount_flags(&bad).is_err(),
            "expected mount_flags {bad:?} to be rejected"
        );
    }

    let opts_ro_noexec = BindMountOptions {
        readonly: true,
        noexec: true,
        strictatime: true,
        ..BindMountOptions::default()
    };
    assert!(mount_options_match(
        &["ro".into(), "noexec".into(), "nosuid".into()],
        opts_ro_noexec
    ));
    assert!(!mount_options_match(
        &["ro".into(), "nosuid".into()],
        opts_ro_noexec
    ));
    assert!(!mount_options_match(
        &["rw".into(), "noexec".into()],
        opts_ro_noexec
    ));
    assert!(!mount_options_match(
        &["ro".into(), "noexec".into(), "relatime".into()],
        opts_ro_noexec
    ));

    #[cfg(target_os = "linux")]
    {
        use zulufs_cli::csi::LinuxMounter;
        let base = libc::MS_RELATIME | libc::MS_NOSUID;
        let merged = LinuxMounter::apply_bind_mount_options(
            base,
            BindMountOptions {
                readonly: true,
                noexec: true,
                noatime: true,
                ..BindMountOptions::default()
            },
        );
        assert_ne!(merged & libc::MS_RDONLY, 0);
        assert_ne!(merged & libc::MS_NOEXEC, 0);
        assert_ne!(merged & libc::MS_NOSUID, 0);
        assert_ne!(merged & libc::MS_NOATIME, 0);
        assert_eq!(merged & libc::MS_RELATIME, 0);

        let strict = LinuxMounter::apply_bind_mount_options(
            libc::MS_NOATIME,
            BindMountOptions {
                strictatime: true,
                ..BindMountOptions::default()
            },
        );
        assert_ne!(strict & libc::MS_STRICTATIME, 0);
        assert_eq!(strict & libc::MS_NOATIME, 0);
        assert_eq!(strict & libc::MS_RELATIME, 0);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn csi_grpc_honors_supported_mount_flags_and_rejects_unsupported_ones() {
    let cluster = TestCluster::start().await;
    let shared_mnt = cluster.root.join("shared-mnt");
    let pod_sock_dir = cluster.root.join("pod-socks");
    let stage_path = cluster.root.join("stage-flags");
    let pub_path = cluster.root.join("pub-flags");
    std::fs::create_dir_all(&shared_mnt).unwrap();
    std::fs::create_dir_all(&pod_sock_dir).unwrap();
    std::fs::create_dir_all(&stage_path).unwrap();
    std::fs::create_dir_all(&pub_path).unwrap();

    let mounter = Arc::new(RecordingMounter::default());
    mounter.register_existing_mount(&shared_mnt);

    let ctrl_svc = Arc::new(
        CsiControllerService::try_new(Arc::clone(&cluster.client), "csi_flags_vols")
            .expect("valid volumes_root"),
    );
    let node_svc = Arc::new(CsiNodeService::with_mounter(
        CsiNodeConfig {
            node_id: "node-flags".into(),
            shared_fuse_mountpoint: shared_mnt.clone(),
            pod_socket_dir: pod_sock_dir.clone(),
        },
        Arc::clone(&cluster.daemon),
        Arc::clone(&mounter) as Arc<dyn MountOps>,
    ));

    let ctrl_sock = cluster.root.join("flags-ctrl.sock");
    let node_sock = cluster.root.join("flags-node.sock");
    let (ctrl_sd_tx, ctrl_sd_rx) = oneshot::channel::<()>();
    let (node_sd_tx, node_sd_rx) = oneshot::channel::<()>();
    let ctrl_sock_srv = ctrl_sock.clone();
    let node_sock_srv = node_sock.clone();
    let ctrl_h = tokio::spawn(async move {
        serve_controller_unix(&ctrl_sock_srv, ctrl_svc, async {
            let _ = ctrl_sd_rx.await;
        })
        .await
    });
    let node_h = tokio::spawn(async move {
        serve_node_unix(&node_sock_srv, node_svc, async {
            let _ = node_sd_rx.await;
        })
        .await
    });
    for sock in [&ctrl_sock, &node_sock] {
        for _ in 0..50 {
            if sock.exists() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }

    let mut ctrl_client = ControllerClient::new(connect_unix_channel(&ctrl_sock).await.unwrap());
    let mut node_client = NodeClient::new(connect_unix_channel(&node_sock).await.unwrap());

    let cap_with = |fs_type: &str, flags: &[&str], mode: access_mode::Mode| VolumeCapability {
        access_type: Some(AccessType::Mount(MountVolume {
            fs_type: fs_type.to_owned(),
            mount_flags: flags.iter().map(|s| (*s).to_owned()).collect(),
            volume_mount_group: String::new(),
        })),
        access_mode: Some(AccessMode { mode: mode as i32 }),
    };

    // 1. CreateVolume rejects unsupported mount_flags and unsupported fs_type.
    for bad_cap in [
        cap_with(
            "",
            &["noexec", "unknown_opt"],
            access_mode::Mode::MultiNodeMultiWriter,
        ),
        cap_with(
            "",
            &["nosymfollow"],
            access_mode::Mode::MultiNodeMultiWriter,
        ),
        cap_with("ext4", &[], access_mode::Mode::MultiNodeMultiWriter),
        cap_with("", &["rw"], access_mode::Mode::MultiNodeReaderOnly),
    ] {
        let err = ctrl_client
            .create_volume(CreateVolumeRequest {
                name: "pvc-bad-flags".into(),
                volume_capabilities: vec![bad_cap],
                ..Default::default()
            })
            .await
            .expect_err("unsupported mount capability must fail CreateVolume");
        assert_eq!(err.code(), Code::InvalidArgument);
    }

    // Create a valid volume with supported flags.
    let valid_flags_cap = cap_with(
        "zulufs",
        &["noexec", "nosuid", "nodev", "noatime"],
        access_mode::Mode::MultiNodeMultiWriter,
    );
    let created = ctrl_client
        .create_volume(CreateVolumeRequest {
            name: "pvc-flags".into(),
            capacity_range: Some(CapacityRange {
                required_bytes: 1024 * 1024,
                limit_bytes: 0,
            }),
            volume_capabilities: vec![valid_flags_cap.clone()],
            ..Default::default()
        })
        .await
        .expect("create volume with supported flags")
        .into_inner()
        .volume
        .expect("volume");

    // 2. ValidateVolumeCapabilities returns confirmed=None for unsupported flags/fs_type and
    //    confirms supported flags.
    for bad_cap in [
        cap_with(
            "",
            &["noexec", "unknown_opt"],
            access_mode::Mode::MultiNodeMultiWriter,
        ),
        cap_with(
            "",
            &["nosymfollow"],
            access_mode::Mode::MultiNodeMultiWriter,
        ),
        cap_with("ext4", &[], access_mode::Mode::MultiNodeMultiWriter),
    ] {
        let resp = ctrl_client
            .validate_volume_capabilities(ValidateVolumeCapabilitiesRequest {
                volume_id: created.volume_id.clone(),
                volume_context: created.volume_context.clone(),
                volume_capabilities: vec![bad_cap],
                ..Default::default()
            })
            .await
            .expect("validate RPC succeeds with unconfirmed response")
            .into_inner();
        assert!(resp.confirmed.is_none());
        assert!(!resp.message.is_empty());
    }
    let confirmed = ctrl_client
        .validate_volume_capabilities(ValidateVolumeCapabilitiesRequest {
            volume_id: created.volume_id.clone(),
            volume_context: created.volume_context.clone(),
            volume_capabilities: vec![valid_flags_cap],
            ..Default::default()
        })
        .await
        .expect("validate supported flags")
        .into_inner();
    assert!(confirmed.confirmed.is_some());

    // 3. NodeStageVolume rejects unsupported flags and propagates supported flags.
    let bad_stage = node_client
        .node_stage_volume(NodeStageVolumeRequest {
            volume_id: created.volume_id.clone(),
            staging_target_path: stage_path.to_string_lossy().into_owned(),
            volume_capability: Some(cap_with(
                "",
                &["noexec", "bogus"],
                access_mode::Mode::MultiNodeMultiWriter,
            )),
            volume_context: created.volume_context.clone(),
            ..Default::default()
        })
        .await
        .expect_err("NodeStageVolume must reject unsupported mount_flags");
    assert_eq!(bad_stage.code(), Code::InvalidArgument);

    let stage_cap = cap_with(
        "",
        &["noexec", "nosuid", "ro"],
        access_mode::Mode::MultiNodeMultiWriter,
    );
    let expected_opts = BindMountOptions {
        readonly: true,
        noexec: true,
        nosuid: true,
        ..BindMountOptions::default()
    };
    node_client
        .node_stage_volume(NodeStageVolumeRequest {
            volume_id: created.volume_id.clone(),
            staging_target_path: stage_path.to_string_lossy().into_owned(),
            volume_capability: Some(stage_cap.clone()),
            volume_context: created.volume_context.clone(),
            ..Default::default()
        })
        .await
        .expect("stage with noexec,nosuid,ro");
    assert_eq!(
        mounter
            .active_mount(&stage_path)
            .expect("stage mount")
            .options,
        expected_opts
    );

    // 4. NodePublishVolume rejects unsupported flags and rw+readonly=true conflict.
    let bad_pub_rw = node_client
        .node_publish_volume(NodePublishVolumeRequest {
            volume_id: created.volume_id.clone(),
            staging_target_path: stage_path.to_string_lossy().into_owned(),
            target_path: pub_path.to_string_lossy().into_owned(),
            readonly: true,
            volume_capability: Some(cap_with(
                "",
                &["rw"],
                access_mode::Mode::MultiNodeMultiWriter,
            )),
            volume_context: created.volume_context.clone(),
            ..Default::default()
        })
        .await
        .expect_err("rw flag must conflict with readonly=true");
    assert_eq!(bad_pub_rw.code(), Code::InvalidArgument);

    // Publish with mount_flags=["noexec","nosuid","ro"] and req.readonly=false: both mount options
    // and the bound USRBIO listener MUST be read-only!
    node_client
        .node_publish_volume(NodePublishVolumeRequest {
            volume_id: created.volume_id.clone(),
            staging_target_path: stage_path.to_string_lossy().into_owned(),
            target_path: pub_path.to_string_lossy().into_owned(),
            readonly: false,
            volume_capability: Some(stage_cap),
            volume_context: created.volume_context.clone(),
            ..Default::default()
        })
        .await
        .expect("publish with noexec,nosuid,ro");
    assert_eq!(
        mounter.active_mount(&pub_path).expect("pub mount").options,
        expected_opts
    );
    let specs = cluster.daemon.export_bound_listener_specs_with_readonly();
    assert_eq!(specs.len(), 1);
    assert!(
        specs[0].3,
        "mount_flag 'ro' must enforce readonly=true on bound USRBIO listener even when req.readonly=false"
    );

    // 5. Conflicting retry on already-mounted target_path with different mount_flags fails.
    let conflict = node_client
        .node_publish_volume(NodePublishVolumeRequest {
            volume_id: created.volume_id.clone(),
            staging_target_path: stage_path.to_string_lossy().into_owned(),
            target_path: pub_path.to_string_lossy().into_owned(),
            readonly: false,
            volume_capability: Some(cap_with(
                "",
                &["nosuid", "ro"],
                access_mode::Mode::MultiNodeMultiWriter,
            )),
            volume_context: created.volume_context.clone(),
            ..Default::default()
        })
        .await
        .expect_err("re-publishing with conflicting mount_flags must fail");
    assert_eq!(conflict.code(), Code::AlreadyExists);

    let _ = node_sd_tx.send(());
    let _ = ctrl_sd_tx.send(());
    node_h.await.unwrap().unwrap();
    ctrl_h.await.unwrap().unwrap();
    cluster.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn csi_control_server_stays_live_during_handoff_prewarm_and_drains_in_phase2() {
    use std::os::fd::AsRawFd;
    use zulufs_fuse::DaemonHandoffSnapshot;
    use zulufs_transport::{DualModeConfig, DualModeTransport, RdmaMrRole, TcpTransport};
    use zulufs_usrbio::scm_rights::{recv_framed_with_fd, send_framed_with_fd};

    let cluster = TestCluster::start().await;
    let ctl_sock = cluster.root.join("handoff-ctl.sock");
    let sock_keep = cluster.root.join("pod-keep.sock");
    let sock_remove = cluster.root.join("pod-remove.sock");
    let sock_added = cluster.root.join("pod-added.sock");

    let ctl_srv = MountControlServer::start(ctl_sock.clone(), Arc::clone(&cluster.daemon))
        .expect("start control server");
    let ctl_slot = Arc::new(tokio::sync::Mutex::new(Some(ctl_srv)));
    let ctl_client = MountControlClient::with_timeouts(
        ctl_sock.clone(),
        Duration::from_secs(2),
        Duration::from_millis(500),
        Duration::from_secs(2),
    );

    // Register `sock_keep` and `sock_remove` before handoff begins.
    let c_init = ctl_client.clone();
    let keep_init = sock_keep.clone();
    let rm_init = sock_remove.clone();
    tokio::task::spawn_blocking(move || {
        c_init
            .add_bound_listener_with_readonly(keep_init, "keep".into(), KvNamespaceId(301), false)
            .expect("register sock_keep");
        c_init
            .add_bound_listener_with_readonly(rm_init, "remove".into(), KvNamespaceId(302), false)
            .expect("register sock_remove");
    })
    .await
    .unwrap();
    assert!(sock_keep.exists());
    assert!(sock_remove.exists());

    let vfs_out = ZulufsVfs::new(Arc::clone(&cluster.client), ZulufsVfsConfig::default());
    let bridge_out =
        UsrbioClientBridge::new(Arc::clone(&cluster.client), UsrbioBridgeConfig::default());
    let (sock_out, sock_in) = std::os::unix::net::UnixStream::pair().expect("handoff unix pair");

    let (prewarm_rx_ready_tx, prewarm_rx_ready_rx) = oneshot::channel::<()>();
    let (release_prewarm_tx, release_prewarm_rx) = oneshot::channel::<()>();

    // Outgoing keeps the CSI control server live through Phase 1 `PREWARM_OK` and drains it
    // inside the Phase 2 async pre-snapshot hook (mirroring `zulufs-mount.rs`).
    let ctl_for_hook = Arc::clone(&ctl_slot);
    let client_out = Arc::clone(&cluster.client);
    let daemon_out = Arc::clone(&cluster.daemon);
    let outgoing_task = tokio::spawn(async move {
        MountUpgradeCoordinator::execute_outgoing_handoff_with_async_hook(
            &sock_out,
            &client_out,
            &vfs_out,
            &bridge_out,
            &daemon_out,
            Duration::from_secs(1),
            move || async move {
                if let Some(ctl) = ctl_for_hook.lock().await.take() {
                    ctl.stop_without_unlink().await;
                }
                Ok(())
            },
        )
        .await
    });

    // Standby reads Phase 1 prewarm frames and intentionally holds back `PREWARM_OK` until
    // the test completes control-socket mutations beyond `remove_retry_window` (500 ms).
    let meta_ep = cluster.meta.endpoint().clone();
    let standby_primary = cluster.root.join("usrbio-standby-phase2.sock");
    let standby_task = tokio::spawn(async move {
        let sock_hello_rx = sock_in.try_clone()?;
        let hello = tokio::task::spawn_blocking(move || -> Result<Vec<u8>> {
            let (bytes, _) = recv_framed_with_fd(sock_hello_rx.as_raw_fd(), 64)?;
            Ok(bytes)
        })
        .await
        .map_err(|e| ZulufsError::Io(std::io::Error::other(e.to_string())))??;
        assert_eq!(hello.as_slice(), zulufs_fuse::HANDOFF_PROTO_V2_HELLO);
        let sock_hello_tx = sock_in.try_clone()?;
        tokio::task::spawn_blocking(move || {
            send_framed_with_fd(
                sock_hello_tx.as_raw_fd(),
                zulufs_fuse::HANDOFF_PROTO_V2_OK,
                None,
            )
        })
        .await
        .map_err(|e| ZulufsError::Io(std::io::Error::other(e.to_string())))??;

        let sock_pw = sock_in.try_clone()?;
        let prewarm_count = tokio::task::spawn_blocking(move || -> Result<usize> {
            let (cnt_bytes, _) = recv_framed_with_fd(sock_pw.as_raw_fd(), 64)?;
            let count = u32::from_le_bytes(
                cnt_bytes
                    .try_into()
                    .map_err(|_| ZulufsError::Codec("bad prewarm count".into()))?,
            ) as usize;
            for _ in 0..count {
                let _ = recv_framed_with_fd(sock_pw.as_raw_fd(), 64 * 1024)?;
            }
            Ok(count)
        })
        .await
        .map_err(|e| ZulufsError::Io(std::io::Error::other(e.to_string())))??;
        assert_eq!(prewarm_count, 0);

        let _ = prewarm_rx_ready_tx.send(());
        let _ = release_prewarm_rx.await;

        let sock_ok = sock_in.try_clone()?;
        tokio::task::spawn_blocking(move || {
            send_framed_with_fd(sock_ok.as_raw_fd(), b"PREWARM_OK", None)
        })
        .await
        .map_err(|e| ZulufsError::Io(std::io::Error::other(e.to_string())))??;

        let sock_snap = sock_in.try_clone()?;
        let snap_bytes = tokio::task::spawn_blocking(move || -> Result<Vec<u8>> {
            let (bytes, _) = recv_framed_with_fd(sock_snap.as_raw_fd(), 16 * 1024 * 1024)?;
            Ok(bytes)
        })
        .await
        .map_err(|e| ZulufsError::Io(std::io::Error::other(e.to_string())))??;
        let snap: DaemonHandoffSnapshot = zulufs_common::decode_compact(&snap_bytes)?;

        let client_cfg = ZulufsClientConfig::new(vec![meta_ep]);
        let pool = Arc::new(zulufs_io::AlignedBufferPool::new(client_cfg.buffer_pool)?);
        let transport = DualModeTransport::auto_with_pool(
            TcpTransport::new(),
            &pool,
            RdmaMrRole::Client,
            None,
            DualModeConfig::default(),
        );
        let client_in = ZulufsClient::connect_adopting_session_with_transport_and_pool(
            client_cfg,
            Arc::clone(&transport),
            pool,
            snap.session_agent.clone(),
        )
        .await?;
        let vfs_in = ZulufsVfs::new(Arc::clone(&client_in), ZulufsVfsConfig::default());
        vfs_in.handles().import_snapshot(snap.handle_table.clone());
        let bridge_in =
            UsrbioClientBridge::new(Arc::clone(&client_in), UsrbioBridgeConfig::default());
        bridge_in.import_snapshot(snap.usrbio_bridge.clone());
        let daemon_in = UsrbioDaemon::start_standby(
            UsrbioDaemonConfig::new(standby_primary),
            Arc::clone(&bridge_in) as Arc<dyn UsrbioBackend>,
            Arc::clone(client_in.router().transport()),
        );

        let sock_adopt = sock_in.try_clone()?;
        let d_adopt = Arc::clone(&daemon_in);
        let rt = tokio::runtime::Handle::current();
        tokio::task::spawn_blocking(move || -> Result<()> {
            let _guard = rt.enter();
            let _ = d_adopt.adopt_handoff_sessions(&sock_adopt)?;
            let _ = d_adopt.adopt_bound_listeners_paused(&sock_adopt)?;
            Ok(())
        })
        .await
        .map_err(|e| ZulufsError::Io(std::io::Error::other(e.to_string())))??;
        daemon_in.activate_all_listeners_after_cutover()?;
        let sock_done = sock_in.try_clone()?;
        tokio::task::spawn_blocking(move || {
            send_framed_with_fd(sock_done.as_raw_fd(), b"CUTOVER_OK", None)
        })
        .await
        .map_err(|e| ZulufsError::Io(std::io::Error::other(e.to_string())))??;
        Ok::<_, ZulufsError>((snap, client_in, daemon_in))
    });

    prewarm_rx_ready_rx
        .await
        .expect("standby received Phase 1 prewarm header");
    // Wait longer than `remove_retry_window` (500 ms) while Phase 1 waits for `PREWARM_OK`.
    tokio::time::sleep(Duration::from_millis(650)).await;

    let c_mut = ctl_client.clone();
    let rm_path = sock_remove.clone();
    let add_path = sock_added.clone();
    let removed = tokio::task::spawn_blocking(move || {
        let removed = c_mut
            .remove_bound_listener(&rm_path)
            .expect("remove_bound_listener must hit live control server during Phase 1");
        c_mut
            .add_bound_listener_with_readonly(add_path, "added".into(), KvNamespaceId(303), true)
            .expect("add_bound_listener must hit live control server during Phase 1");
        removed
    })
    .await
    .unwrap();
    assert!(
        removed,
        "expected server-side removal (Ok(true)), not local timeout unlink fallback (Ok(false))"
    );

    let _ = release_prewarm_tx.send(());
    outgoing_task.await.unwrap().expect("outgoing handoff ok");
    let (snap, standby_client, standby_daemon) =
        standby_task.await.unwrap().expect("standby adopt ok");
    assert!(
        ctl_slot.lock().await.is_none(),
        "control server must be stopped and drained inside Phase 2 hook"
    );

    let snap_map: HashMap<PathBuf, (String, KvNamespaceId, bool)> = snap
        .readonly_bound_listeners
        .into_iter()
        .map(|(p, sub, ns, ro)| (p, (sub, ns, ro)))
        .collect();
    assert_eq!(
        snap_map.get(&sock_keep),
        Some(&("keep".to_string(), KvNamespaceId(301), false))
    );
    assert_eq!(
        snap_map.get(&sock_added),
        Some(&("added".to_string(), KvNamespaceId(303), true))
    );
    assert!(
        !snap_map.contains_key(&sock_remove),
        "removed listener must not appear in Phase 2 snapshot"
    );

    let standby_map: HashMap<PathBuf, (String, KvNamespaceId, bool)> = standby_daemon
        .export_bound_listener_specs_with_readonly()
        .into_iter()
        .map(|(p, sub, ns, ro)| (p, (sub, ns, ro)))
        .collect();
    assert_eq!(
        standby_map.get(&sock_keep),
        Some(&("keep".to_string(), KvNamespaceId(301), false))
    );
    assert_eq!(
        standby_map.get(&sock_added),
        Some(&("added".to_string(), KvNamespaceId(303), true))
    );
    assert!(
        !standby_map.contains_key(&sock_remove),
        "removed listener must not be adopted by standby"
    );
    assert!(!sock_remove.exists());

    // Confirm both surviving listeners are actively served by standby.
    let sk = sock_keep.clone();
    let sa = sock_added.clone();
    tokio::task::spawn_blocking(move || {
        let c_keep = UsrbioClient::connect(UsrbioClientConfig::new(sk))
            .expect("sock_keep must remain connectable on standby");
        c_keep.close_session();
        let c_added = UsrbioClient::connect(UsrbioClientConfig::new(sa))
            .expect("sock_added must be connectable on standby");
        c_added.close_session();
    })
    .await
    .unwrap();

    standby_daemon.shutdown().await;
    standby_client.shutdown();
    cluster.shutdown().await;
}
