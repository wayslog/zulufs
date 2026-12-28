//! End-to-end tests for standard Kubernetes CSI v1 Protobuf gRPC services (`csi.v1.Identity`,
//! `csi.v1.Controller`, `csi.v1.Node`) over UNIX domain sockets and shared `Mount Daemon` FUSE
//! subpath bind-mounting + per-Pod bound `usrbio.sock` injection (Issue #18).

use std::collections::{BTreeMap, HashMap};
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
    CSI_DRIVER_NAME, CsiControllerService, CsiNodeConfig, CsiNodeService, K8S_POD_UID_ATTR,
    K8S_PVC_NAMESPACE_PARAM, MountOps, NodePublishVolumeReq, NodeStageVolumeReq,
    NodeUnpublishVolumeReq, POD_USRBIO_SOCK_FILENAME, VOLUME_CTX_DIR_INO,
    VOLUME_CTX_KV_NAMESPACE_ID, VOLUME_CTX_MOUNT_SUBPATH, VOLUME_CTX_VOLUMES_ROOT,
    connect_unix_channel, mount_options_is_readonly, normalize_unix_endpoint,
    parse_mountinfo_entry_options, parse_mountinfo_has_target, render_kubernetes_manifests,
    serve_controller_unix, serve_node_unix, unescape_mountinfo_path, validate_mount_subpath,
};
use zulufs_client::{ZulufsClient, ZulufsClientConfig};
use zulufs_common::{HomeShardId, HostId, KvNamespaceId, Result, TargetId, ZulufsError};
use zulufs_fuse::{UsrbioBridgeConfig, UsrbioClientBridge};
use zulufs_io::IoDriver;
use zulufs_kv::MemoryEngine;
use zulufs_meta::{MetaServer, MetaServerConfig, PlacementConfig};
use zulufs_storage::{
    StorageRpcServer, StorageRpcServerConfig, StorageTarget, StorageTargetConfig,
};
use zulufs_usrbio::{
    UsrbioBackend, UsrbioClient, UsrbioClientConfig, UsrbioDaemon, UsrbioDaemonConfig,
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
    Unmount {
        target: PathBuf,
    },
}

#[derive(Debug, Clone)]
struct ActiveMount {
    source: PathBuf,
    readonly: bool,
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

    fn bind_mount(&self, source: &Path, target: &Path, readonly: bool) -> Result<()> {
        let mut active = self.active.lock();
        if let Some(existing) = active.get_mut(target) {
            existing.readonly = readonly;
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
    ops: Mutex<Vec<MountOpLog>>,
    fail_on_bind_target_suffix: Mutex<Option<String>>,
    fail_on_unmount_target_suffix: Mutex<Option<String>>,
}

impl RecordingMounter {
    fn register_existing_mount(&self, mountpoint: &Path) {
        self.active.lock().insert(
            mountpoint.to_path_buf(),
            ActiveMount {
                source: mountpoint.to_path_buf(),
                readonly: false,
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

    fn bind_mount(&self, source: &Path, target: &Path, readonly: bool) -> Result<()> {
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
        if let Some(ref suffix) = *self.fail_on_unmount_target_suffix.lock()
            && target.to_string_lossy().ends_with(suffix.as_str())
        {
            return Err(ZulufsError::Io(std::io::Error::from_raw_os_error(
                libc::EBUSY,
            )));
        }
        if self.active.lock().remove(target).is_some() {
            self.ops.lock().push(MountOpLog::Unmount {
                target: target.to_path_buf(),
            });
        }
        Ok(())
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

    // 5. NodePublishVolume for Pod A (staged) and Pod B (direct publish without staging).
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

    let target_b = cluster.root.join("kubelet/pods/pod-b/mount");
    let mut ctx_b = vol_b.volume_context.clone();
    ctx_b.insert(K8S_POD_UID_ATTR.into(), "pod-uid-b".into());
    node_client
        .node_publish_volume(NodePublishVolumeRequest {
            volume_id: "pvc-beta".into(),
            staging_target_path: String::new(),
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

    // 10. DeleteVolume: empty volume succeeds idempotently; non-empty returns FailedPrecondition.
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

    let non_empty_err = ctrl_client
        .delete_volume(DeleteVolumeRequest {
            volume_id: "pvc-alpha".into(),
            ..Default::default()
        })
        .await
        .unwrap_err();
    assert_eq!(non_empty_err.code(), Code::FailedPrecondition);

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

    // Node validation & security errors.
    assert_eq!(
        node.node_stage_volume(NodeStageVolumeRequest::default())
            .await
            .unwrap_err()
            .code(),
        Code::InvalidArgument
    );
    let mut bad_subpath_ctx = HashMap::new();
    bad_subpath_ctx.insert(VOLUME_CTX_MOUNT_SUBPATH.into(), "../../etc".into());
    assert_eq!(
        node.node_publish_volume(NodePublishVolumeRequest {
            volume_id: "vol-1".into(),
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
    assert_eq!(
        node.node_publish_volume(NodePublishVolumeRequest {
            volume_id: "vol-symlink".into(),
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
    let rox_target = cluster.root.join("t-rox");
    let rox_cap = VolumeCapability {
        access_type: Some(AccessType::Mount(MountVolume::default())),
        access_mode: Some(AccessMode {
            mode: access_mode::Mode::MultiNodeReaderOnly as i32,
        }),
    };
    node.node_publish_volume(NodePublishVolumeRequest {
        volume_id: "vol-rox".into(),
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
    let (sd_tx, sd_rx) = oneshot::channel::<()>();
    let cs = ctrl_sock.clone();
    let srv_handle = tokio::spawn(async move {
        serve_controller_unix(&cs, ctrl2, async move {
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

    // 3. DeleteVolume cleanup of CSI-created 0-byte `usrbio.sock` placeholder in ZuluFS metadata:
    //    - If directory has ONLY a 0-byte `usrbio.sock` placeholder -> DeleteVolume succeeds!
    //    - If directory has `usrbio.sock` + user file -> DeleteVolume returns FailedPrecondition
    //      and does NOT delete `usrbio.sock` or the user file!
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
    let non_empty = client
        .delete_volume(DeleteVolumeRequest {
            volume_id: "pvc-durable".into(),
            ..Default::default()
        })
        .await
        .unwrap_err();
    assert_eq!(non_empty.code(), Code::FailedPrecondition);
    assert!(
        cluster
            .client
            .lookup(info.dir_ino, POD_USRBIO_SOCK_FILENAME)
            .await
            .is_ok(),
        "non-empty DeleteVolume must NOT remove usrbio.sock while user files remain"
    );

    // Once user deletes their file, only the 0-byte `usrbio.sock` placeholder remains -> DeleteVolume succeeds!
    cluster
        .client
        .unlink(info.dir_ino, "user-data.bin")
        .await
        .expect("unlink user file");
    client
        .delete_volume(DeleteVolumeRequest {
            volume_id: "pvc-durable".into(),
            ..Default::default()
        })
        .await
        .expect(
            "DeleteVolume must clean up CSI 0-byte usrbio.sock placeholder and remove empty PVC",
        );

    // 4. Non-empty file coincidentally named `usrbio.sock` must NOT be auto-unlinked!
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
    let non_zero_err = client
        .delete_volume(DeleteVolumeRequest {
            volume_id: "pvc-nonempty-sock".into(),
            ..Default::default()
        })
        .await
        .unwrap_err();
    assert_eq!(non_zero_err.code(), Code::FailedPrecondition);
    assert!(
        cluster
            .client
            .lookup(info_nonempty.dir_ino, POD_USRBIO_SOCK_FILENAME)
            .await
            .is_ok(),
        "DeleteVolume must never unlink a non-zero-byte file named usrbio.sock"
    );

    let _ = sd_tx.send(());
    srv_handle.await.unwrap().unwrap();
    cluster.shutdown().await;
}

#[tokio::test]
async fn csi_node_concurrent_same_target_returns_aborted() {
    struct BlockingBindMounter {
        shared_fuse: PathBuf,
        entered_tx: Mutex<Option<std::sync::mpsc::Sender<()>>>,
        release_rx: Mutex<Option<std::sync::mpsc::Receiver<()>>>,
    }

    impl MountOps for BlockingBindMounter {
        fn is_mountpoint(&self, target: &Path) -> Result<bool> {
            Ok(target == self.shared_fuse)
        }

        fn is_bind_mount_of(&self, _source: &Path, _target: &Path) -> Result<bool> {
            Ok(false)
        }

        fn bind_mount(&self, _source: &Path, target: &Path, _readonly: bool) -> Result<()> {
            if !target.to_string_lossy().ends_with(POD_USRBIO_SOCK_FILENAME)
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
    std::fs::create_dir_all(&shared_fuse).unwrap();
    let (entered_tx, entered_rx) = std::sync::mpsc::channel();
    let (release_tx, release_rx) = std::sync::mpsc::channel();

    let mounter = Arc::new(BlockingBindMounter {
        shared_fuse: shared_fuse.clone(),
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
    let req1 = NodePublishVolumeRequest {
        volume_id: "vol-conc".into(),
        target_path: target_str.clone(),
        volume_capability: Some(mount_cap()),
        ..Default::default()
    };
    let req2 = NodePublishVolumeRequest {
        volume_id: "vol-conc".into(),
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

    // 3. Rendered Kubernetes manifests include real CSI gRPC sockets, sidecars & Bidirectional propagation.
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
        "csi-provisioner",
        "csi-resizer",
        "csi-node-driver-registrar",
        "livenessprobe",
        "--endpoint=unix:///csi/csi.sock",
        "--fuse-mountpoint=/var/lib/zulufs/mnt",
        "--pod-socket-dir=/var/run/zulufs/pods",
        "mountPropagation: Bidirectional",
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
    // Both `zulufs-mount` and `zulufs-csi-node` must declare `Bidirectional` mount propagation.
    assert!(
        yaml.matches("mountPropagation: Bidirectional").count() >= 3,
        "expected Bidirectional mountPropagation on zulufs-mount FUSE + zulufs-csi-node FUSE & kubelet"
    );

    // 4. `zulufs-csi` binary CLI smoke checks.
    let bin = env!("CARGO_BIN_EXE_zulufs-csi");
    let node_help = Command::new(bin)
        .args(["node", "--help"])
        .output()
        .expect("zulufs-csi node --help");
    assert!(node_help.status.success());
    let help_txt = String::from_utf8_lossy(&node_help.stdout);
    assert!(help_txt.contains("--fuse-mountpoint"));
    assert!(help_txt.contains("--pod-socket-dir"));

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
    let inter_target = cluster.root.join("pod-inter/mount");
    let inter_err = node_client
        .node_publish_volume(NodePublishVolumeRequest {
            volume_id: "vol-inter".into(),
            target_path: inter_target.to_string_lossy().into_owned(),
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
    //    First publish RW to seed a file + Chunk KV entry, then unpublish RW and publish RO on
    //    the same PVC (SymlinkBindMounter shares one backing dir on macOS) and verify reads work
    //    while every mutating USRBIO operation fails with PermissionDenied.
    let rw_target = cluster.root.join("pod-rw/mount");
    let ro_target = cluster.root.join("pod-ro/mount");
    node_client
        .node_publish_volume(NodePublishVolumeRequest {
            volume_id: "pvc-race-a".into(),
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
}
