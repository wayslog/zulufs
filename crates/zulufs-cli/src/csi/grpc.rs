//! Standard Kubernetes CSI v1 Protobuf gRPC services (`csi.v1.Identity`, `csi.v1.Controller`,
//! `csi.v1.Node`) over UNIX domain sockets (`tonic` + `prost`).

use std::collections::HashMap;
use std::future::Future;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use tokio::net::UnixListener;
use tonic::{Request, Response, Status};
use zulufs_common::{HomeShardId, KvNamespaceId, Result, ZulufsError, ephemeral_block_xxh3_64};

use crate::csi::controller::{
    CreateVolumeReq, CsiControllerService, DeleteVolumeReq, ExpandVolumeError,
};
use crate::csi::mounter::{BindMountOptions, parse_csi_mount_flags};
use crate::csi::node::{
    CsiNodeService, NodePublishVolumeReq, NodeStageVolumeReq, NodeUnpublishVolumeReq,
    NodeUnstageVolumeReq, validate_clean_absolute_path,
};
use crate::csi::proto::v1::{
    self, ControllerExpandVolumeRequest, ControllerExpandVolumeResponse,
    ControllerGetCapabilitiesRequest, ControllerGetCapabilitiesResponse,
    ControllerGetNodeInfoRequest, ControllerGetNodeInfoResponse, ControllerGetVolumeHealthRequest,
    ControllerGetVolumeHealthResponse, ControllerGetVolumeRequest, ControllerGetVolumeResponse,
    ControllerListVolumeHealthRequest, ControllerListVolumeHealthResponse,
    ControllerModifyVolumeRequest, ControllerModifyVolumeResponse, ControllerPublishVolumeRequest,
    ControllerPublishVolumeResponse, ControllerServiceCapability, ControllerUnpublishVolumeRequest,
    ControllerUnpublishVolumeResponse, CreateSnapshotRequest, CreateSnapshotResponse,
    CreateVolumeRequest, CreateVolumeResponse, DeleteSnapshotRequest, DeleteSnapshotResponse,
    DeleteVolumeRequest, DeleteVolumeResponse, GetCapacityRequest, GetCapacityResponse,
    GetPluginCapabilitiesRequest, GetPluginCapabilitiesResponse, GetPluginInfoRequest,
    GetPluginInfoResponse, GetSnapshotRequest, GetSnapshotResponse, ListSnapshotsRequest,
    ListSnapshotsResponse, ListVolumesRequest, ListVolumesResponse, NodeExpandVolumeRequest,
    NodeExpandVolumeResponse, NodeGetCapabilitiesRequest, NodeGetCapabilitiesResponse,
    NodeGetInfoRequest, NodeGetInfoResponse, NodeGetStorageHealthRequest,
    NodeGetStorageHealthResponse, NodeGetVolumeHealthRequest, NodeGetVolumeHealthResponse,
    NodeGetVolumeStatsRequest, NodeGetVolumeStatsResponse, NodePublishVolumeRequest,
    NodePublishVolumeResponse, NodeServiceCapability, NodeStageVolumeRequest,
    NodeStageVolumeResponse, NodeUnpublishVolumeRequest, NodeUnpublishVolumeResponse,
    NodeUnstageVolumeRequest, NodeUnstageVolumeResponse, PluginCapability, ProbeRequest,
    ProbeResponse, ValidateVolumeCapabilitiesRequest, ValidateVolumeCapabilitiesResponse, Volume,
    VolumeCapability,
    controller_server::{Controller, ControllerServer},
    identity_server::{Identity, IdentityServer},
    node_server::{Node, NodeServer},
};

/// Canonical Kubernetes CSI driver name matching `CSIDriver` and `StorageClass.provisioner`.
pub const CSI_DRIVER_NAME: &str = "csi.zulufs.io";

/// Vendor version reported by `csi.v1.Identity/GetPluginInfo`.
pub const CSI_VENDOR_VERSION: &str = env!("CARGO_PKG_VERSION");

/// `volume_context` key storing the volume's relative subpath inside the shared FUSE mountpoint.
pub const VOLUME_CTX_MOUNT_SUBPATH: &str = "mountSubpath";
/// `volume_context` key storing the tenant's daemon-enforced `Chunk KV` namespace ID (`u64`).
pub const VOLUME_CTX_KV_NAMESPACE_ID: &str = "kvNamespaceId";
/// `volume_context` key storing the provisioned directory `InodeId`.
pub const VOLUME_CTX_DIR_INO: &str = "dirIno";
/// `volume_context` key storing the configured volumes root directory name.
pub const VOLUME_CTX_VOLUMES_ROOT: &str = "volumesRoot";
/// Standard Kubernetes `podInfoOnMount` attribute key for the Pod UID.
pub const K8S_POD_UID_ATTR: &str = "csi.storage.k8s.io/pod.uid";
/// Standard Kubernetes `external-provisioner` extra metadata key for the PVC namespace.
pub const K8S_PVC_NAMESPACE_PARAM: &str = "csi.storage.k8s.io/pvc/namespace";

/// Normalizes a CSI UNIX socket endpoint string, stripping an optional `unix://` or `unix:` prefix.
pub fn normalize_unix_endpoint(endpoint: &str) -> PathBuf {
    if let Some(stripped) = endpoint.strip_prefix("unix://") {
        PathBuf::from(stripped)
    } else if let Some(stripped) = endpoint.strip_prefix("unix:") {
        PathBuf::from(stripped)
    } else {
        PathBuf::from(endpoint)
    }
}

/// Maps internal [`ZulufsError`] variants onto standard CSI gRPC [`Status`] codes.
pub fn zulufs_err_to_status(err: ZulufsError) -> Status {
    match err {
        ZulufsError::InvalidArgument(msg) | ZulufsError::Codec(msg) => {
            Status::invalid_argument(msg)
        }
        ZulufsError::EntryNotFound(_) | ZulufsError::ChunkNotFound(_) => {
            Status::not_found(err.to_string())
        }
        ZulufsError::AlreadyExists(msg) => Status::already_exists(msg),
        ZulufsError::PermissionDenied(msg) => Status::permission_denied(msg),
        ZulufsError::DirectoryNotEmpty(msg)
        | ZulufsError::NotADirectory(msg)
        | ZulufsError::IsADirectory(msg)
        | ZulufsError::StaleHandle(msg) => Status::failed_precondition(msg),
        ZulufsError::Busy(msg) => Status::aborted(msg),
        ZulufsError::TransportClosed(msg) => Status::unavailable(msg),
        ZulufsError::QuotaExceeded(_)
        | ZulufsError::NoSpaceHard { .. }
        | ZulufsError::NoSpaceSoftWatermark { .. } => Status::resource_exhausted(err.to_string()),
        ZulufsError::UnsupportedOperation(msg) => Status::unimplemented(msg),
        other => Status::internal(other.to_string()),
    }
}

enum CapabilityCheck {
    ValidMount {
        mount_options: BindMountOptions,
        explicit_rw: bool,
    },
    Unsupported(String),
    Invalid(String),
}

fn check_volume_capability(cap: &VolumeCapability) -> CapabilityCheck {
    use v1::volume_capability::access_mode::Mode;
    let Some(ref am) = cap.access_mode else {
        return CapabilityCheck::Invalid("volume_capability.access_mode must be specified".into());
    };
    let readonly_mode = match Mode::try_from(am.mode) {
        Ok(Mode::SingleNodeReaderOnly | Mode::MultiNodeReaderOnly) => true,
        Ok(
            Mode::SingleNodeWriter
            | Mode::MultiNodeSingleWriter
            | Mode::MultiNodeMultiWriter
            | Mode::SingleNodeSingleWriter
            | Mode::SingleNodeMultiWriter,
        ) => false,
        Ok(Mode::Unknown) | Err(_) => {
            return CapabilityCheck::Invalid(format!(
                "invalid volume_capability.access_mode: {}",
                am.mode
            ));
        }
    };

    match &cap.access_type {
        Some(v1::volume_capability::AccessType::Mount(mount)) => {
            match mount.fs_type.as_str() {
                "" | "zulufs" | "fuse" | "fuse.zulufs" => {}
                other => {
                    return CapabilityCheck::Unsupported(format!(
                        "unsupported fs_type '{other}'; supported values are '', 'zulufs', 'fuse', and 'fuse.zulufs'"
                    ));
                }
            }
            let parsed = match parse_csi_mount_flags(&mount.mount_flags) {
                Ok(p) => p,
                Err(msg) => return CapabilityCheck::Unsupported(msg),
            };
            if readonly_mode && parsed.explicit_rw {
                return CapabilityCheck::Unsupported(
                    "mount_flag 'rw' conflicts with read-only volume access mode".into(),
                );
            }
            let mut mount_options = parsed.options;
            mount_options.readonly |= readonly_mode;
            CapabilityCheck::ValidMount {
                mount_options,
                explicit_rw: parsed.explicit_rw,
            }
        }
        Some(v1::volume_capability::AccessType::Block(_)) => CapabilityCheck::Unsupported(
            "block access type is not supported by csi.zulufs.io; use filesystem mount access"
                .into(),
        ),
        None => CapabilityCheck::Invalid("volume_capability.access_type must be specified".into()),
    }
}

fn require_mount_capability(
    cap: &VolumeCapability,
) -> std::result::Result<(BindMountOptions, bool), Status> {
    match check_volume_capability(cap) {
        CapabilityCheck::ValidMount {
            mount_options,
            explicit_rw,
        } => Ok((mount_options, explicit_rw)),
        CapabilityCheck::Unsupported(msg) | CapabilityCheck::Invalid(msg) => {
            Err(Status::invalid_argument(msg))
        }
    }
}

fn parse_dir_shards_param(raw: &str) -> std::result::Result<Vec<HomeShardId>, Status> {
    let mut shards = Vec::new();
    for part in raw.split(',').map(str::trim).filter(|s| !s.is_empty()) {
        let id: u16 = part.parse().map_err(|_| {
            Status::invalid_argument(format!("invalid dirShards entry '{part}': expected u16"))
        })?;
        shards.push(HomeShardId(id));
    }
    Ok(shards)
}

fn resolve_subpath_and_kv_ns(
    volume_id: &str,
    volume_context: &HashMap<String, String>,
) -> std::result::Result<(String, KvNamespaceId), Status> {
    let mount_subpath = volume_context
        .get(VOLUME_CTX_MOUNT_SUBPATH)
        .filter(|s| !s.is_empty())
        .cloned()
        .unwrap_or_else(|| {
            let root = volume_context
                .get(VOLUME_CTX_VOLUMES_ROOT)
                .filter(|s| !s.is_empty())
                .map_or("csi_volumes", String::as_str);
            format!("{root}/{volume_id}")
        });

    let kv_namespace_id = match volume_context.get(VOLUME_CTX_KV_NAMESPACE_ID) {
        Some(raw) if !raw.is_empty() => {
            let parsed: u64 = raw.parse().map_err(|_| {
                Status::invalid_argument(format!(
                    "invalid {VOLUME_CTX_KV_NAMESPACE_ID} '{raw}': expected non-zero u64"
                ))
            })?;
            if parsed == 0 {
                return Err(Status::invalid_argument(format!(
                    "invalid {VOLUME_CTX_KV_NAMESPACE_ID}: must be non-zero"
                )));
            }
            KvNamespaceId(parsed)
        }
        _ => {
            let seed = volume_context
                .get("tenantNamespace")
                .map(String::as_str)
                .unwrap_or(volume_id);
            KvNamespaceId(ephemeral_block_xxh3_64(seed.as_bytes()).max(1))
        }
    };

    Ok((mount_subpath, kv_namespace_id))
}

/// Standard `csi.v1.Identity` gRPC service implementation for `csi.zulufs.io`.
#[derive(Debug, Clone)]
pub struct CsiIdentityGrpc {
    ready: Arc<AtomicBool>,
}

impl CsiIdentityGrpc {
    pub fn new(ready: Arc<AtomicBool>) -> Self {
        Self { ready }
    }

    pub fn ready_default() -> Self {
        Self::new(Arc::new(AtomicBool::new(true)))
    }
}

#[tonic::async_trait]
impl Identity for CsiIdentityGrpc {
    async fn get_plugin_info(
        &self,
        _request: Request<GetPluginInfoRequest>,
    ) -> std::result::Result<Response<GetPluginInfoResponse>, Status> {
        let mut manifest = HashMap::new();
        manifest.insert("protocol".to_owned(), "csi.v1".to_owned());
        manifest.insert("dataPlane".to_owned(), "fuse+usrbio".to_owned());
        Ok(Response::new(GetPluginInfoResponse {
            name: CSI_DRIVER_NAME.to_owned(),
            vendor_version: CSI_VENDOR_VERSION.to_owned(),
            manifest,
        }))
    }

    async fn get_plugin_capabilities(
        &self,
        _request: Request<GetPluginCapabilitiesRequest>,
    ) -> std::result::Result<Response<GetPluginCapabilitiesResponse>, Status> {
        Ok(Response::new(GetPluginCapabilitiesResponse {
            capabilities: vec![
                PluginCapability {
                    r#type: Some(v1::plugin_capability::Type::Service(
                        v1::plugin_capability::Service {
                            r#type: v1::plugin_capability::service::Type::ControllerService as i32,
                        },
                    )),
                },
                PluginCapability {
                    r#type: Some(v1::plugin_capability::Type::VolumeExpansion(
                        v1::plugin_capability::VolumeExpansion {
                            r#type: v1::plugin_capability::volume_expansion::Type::Online as i32,
                        },
                    )),
                },
            ],
        }))
    }

    async fn probe(
        &self,
        _request: Request<ProbeRequest>,
    ) -> std::result::Result<Response<ProbeResponse>, Status> {
        Ok(Response::new(ProbeResponse {
            ready: Some(self.ready.load(Ordering::Acquire)),
        }))
    }
}

/// Standard `csi.v1.Controller` gRPC service backed by [`CsiControllerService`].
#[derive(Clone)]
pub struct CsiControllerGrpc {
    svc: Arc<CsiControllerService>,
}

impl CsiControllerGrpc {
    pub fn new(svc: Arc<CsiControllerService>) -> Self {
        Self { svc }
    }
}

#[tonic::async_trait]
impl Controller for CsiControllerGrpc {
    async fn create_volume(
        &self,
        request: Request<CreateVolumeRequest>,
    ) -> std::result::Result<Response<CreateVolumeResponse>, Status> {
        let req = request.into_inner();
        if req.name.is_empty() {
            return Err(Status::invalid_argument("volume name must not be empty"));
        }
        if req.volume_capabilities.is_empty() {
            return Err(Status::invalid_argument(
                "volume_capabilities must not be empty",
            ));
        }
        for cap in &req.volume_capabilities {
            let _ = require_mount_capability(cap)?;
        }
        if req.volume_content_source.is_some() {
            return Err(Status::invalid_argument(
                "volume_content_source (snapshots/clones) is not supported",
            ));
        }

        let (capacity_bytes, required_bytes, limit_bytes) = if let Some(range) = req.capacity_range
        {
            if range.required_bytes < 0 || range.limit_bytes < 0 {
                return Err(Status::invalid_argument(
                    "capacity_range bytes must not be negative",
                ));
            }
            if range.required_bytes > 0
                && range.limit_bytes > 0
                && range.required_bytes > range.limit_bytes
            {
                return Err(Status::out_of_range(
                    "capacity_range.required_bytes exceeds limit_bytes",
                ));
            }
            let req_b = range.required_bytes as u64;
            let lim_b = range.limit_bytes as u64;
            let initial_cap = if req_b > 0 { req_b } else { lim_b };
            (initial_cap, req_b, lim_b)
        } else {
            (0, 0, 0)
        };

        let dir_shards = match req.parameters.get("dirShards") {
            Some(raw) => parse_dir_shards_param(raw)?,
            None => Vec::new(),
        };
        let max_inodes = match req.parameters.get("maxInodes") {
            Some(raw) if !raw.is_empty() => raw.parse::<u64>().map_err(|_| {
                Status::invalid_argument(format!("invalid maxInodes '{raw}': expected u64"))
            })?,
            _ => 0,
        };
        let tenant_namespace = req
            .parameters
            .get("tenantNamespace")
            .filter(|s| !s.is_empty())
            .cloned()
            .or_else(|| {
                req.parameters
                    .get(K8S_PVC_NAMESPACE_PARAM)
                    .filter(|s| !s.is_empty())
                    .cloned()
            });

        let info = self
            .svc
            .create_volume_with_range(
                CreateVolumeReq {
                    volume_id: req.name,
                    capacity_bytes,
                    max_inodes,
                    dir_shards,
                    tenant_namespace,
                },
                required_bytes,
                limit_bytes,
            )
            .await
            .map_err(zulufs_err_to_status)?;

        let mut volume_context = HashMap::new();
        volume_context.insert(VOLUME_CTX_MOUNT_SUBPATH.to_owned(), info.mount_subpath);
        volume_context.insert(
            VOLUME_CTX_KV_NAMESPACE_ID.to_owned(),
            info.kv_namespace_id.0.to_string(),
        );
        volume_context.insert(VOLUME_CTX_DIR_INO.to_owned(), info.dir_ino.0.to_string());
        volume_context.insert(
            VOLUME_CTX_VOLUMES_ROOT.to_owned(),
            self.svc.volumes_root_name().to_owned(),
        );

        let cap_i64 = i64::try_from(info.capacity_bytes).unwrap_or(i64::MAX);
        Ok(Response::new(CreateVolumeResponse {
            volume: Some(Volume {
                capacity_bytes: cap_i64,
                volume_id: info.volume_id,
                volume_context,
                content_source: None,
                accessible_topology: Vec::new(),
            }),
        }))
    }

    async fn delete_volume(
        &self,
        request: Request<DeleteVolumeRequest>,
    ) -> std::result::Result<Response<DeleteVolumeResponse>, Status> {
        let req = request.into_inner();
        if req.volume_id.is_empty() {
            return Err(Status::invalid_argument("volume_id must not be empty"));
        }
        self.svc
            .delete_volume(DeleteVolumeReq {
                volume_id: req.volume_id,
            })
            .await
            .map_err(zulufs_err_to_status)?;
        Ok(Response::new(DeleteVolumeResponse {}))
    }

    async fn controller_publish_volume(
        &self,
        _request: Request<ControllerPublishVolumeRequest>,
    ) -> std::result::Result<Response<ControllerPublishVolumeResponse>, Status> {
        Err(Status::unimplemented(
            "ControllerPublishVolume is not required (attachRequired: false)",
        ))
    }

    async fn controller_unpublish_volume(
        &self,
        _request: Request<ControllerUnpublishVolumeRequest>,
    ) -> std::result::Result<Response<ControllerUnpublishVolumeResponse>, Status> {
        Err(Status::unimplemented(
            "ControllerUnpublishVolume is not required (attachRequired: false)",
        ))
    }

    async fn validate_volume_capabilities(
        &self,
        request: Request<ValidateVolumeCapabilitiesRequest>,
    ) -> std::result::Result<Response<ValidateVolumeCapabilitiesResponse>, Status> {
        let req = request.into_inner();
        if req.volume_id.is_empty() {
            return Err(Status::invalid_argument("volume_id must not be empty"));
        }
        if req.volume_capabilities.is_empty() {
            return Err(Status::invalid_argument(
                "volume_capabilities must not be empty",
            ));
        }
        let exists = self
            .svc
            .volume_exists(&req.volume_id)
            .await
            .map_err(zulufs_err_to_status)?;
        if !exists {
            return Err(Status::not_found(format!(
                "volume '{}' not found",
                req.volume_id
            )));
        }

        let mut unsupported_msg: Option<String> = None;
        for cap in &req.volume_capabilities {
            match check_volume_capability(cap) {
                CapabilityCheck::ValidMount { .. } => {}
                CapabilityCheck::Invalid(msg) => return Err(Status::invalid_argument(msg)),
                CapabilityCheck::Unsupported(msg) => {
                    if unsupported_msg.is_none() {
                        unsupported_msg = Some(msg);
                    }
                }
            }
        }
        if let Some(message) = unsupported_msg {
            return Ok(Response::new(ValidateVolumeCapabilitiesResponse {
                confirmed: None,
                message,
            }));
        }

        Ok(Response::new(ValidateVolumeCapabilitiesResponse {
            confirmed: Some(v1::validate_volume_capabilities_response::Confirmed {
                volume_context: req.volume_context,
                volume_capabilities: req.volume_capabilities,
                parameters: req.parameters,
                mutable_parameters: req.mutable_parameters,
            }),
            message: String::new(),
        }))
    }

    async fn list_volumes(
        &self,
        _request: Request<ListVolumesRequest>,
    ) -> std::result::Result<Response<ListVolumesResponse>, Status> {
        Err(Status::unimplemented("ListVolumes is not implemented"))
    }

    async fn controller_list_volume_health(
        &self,
        _request: Request<ControllerListVolumeHealthRequest>,
    ) -> std::result::Result<Response<ControllerListVolumeHealthResponse>, Status> {
        Err(Status::unimplemented(
            "ControllerListVolumeHealth is not implemented",
        ))
    }

    async fn controller_get_volume_health(
        &self,
        _request: Request<ControllerGetVolumeHealthRequest>,
    ) -> std::result::Result<Response<ControllerGetVolumeHealthResponse>, Status> {
        Err(Status::unimplemented(
            "ControllerGetVolumeHealth is not implemented",
        ))
    }

    async fn get_capacity(
        &self,
        _request: Request<GetCapacityRequest>,
    ) -> std::result::Result<Response<GetCapacityResponse>, Status> {
        Err(Status::unimplemented("GetCapacity is not implemented"))
    }

    async fn controller_get_capabilities(
        &self,
        _request: Request<ControllerGetCapabilitiesRequest>,
    ) -> std::result::Result<Response<ControllerGetCapabilitiesResponse>, Status> {
        use v1::controller_service_capability::{Rpc, Type, rpc};
        Ok(Response::new(ControllerGetCapabilitiesResponse {
            capabilities: vec![
                ControllerServiceCapability {
                    r#type: Some(Type::Rpc(Rpc {
                        r#type: rpc::Type::CreateDeleteVolume as i32,
                    })),
                },
                ControllerServiceCapability {
                    r#type: Some(Type::Rpc(Rpc {
                        r#type: rpc::Type::ExpandVolume as i32,
                    })),
                },
            ],
        }))
    }

    async fn create_snapshot(
        &self,
        _request: Request<CreateSnapshotRequest>,
    ) -> std::result::Result<Response<CreateSnapshotResponse>, Status> {
        Err(Status::unimplemented("CreateSnapshot is not implemented"))
    }

    async fn delete_snapshot(
        &self,
        _request: Request<DeleteSnapshotRequest>,
    ) -> std::result::Result<Response<DeleteSnapshotResponse>, Status> {
        Err(Status::unimplemented("DeleteSnapshot is not implemented"))
    }

    async fn list_snapshots(
        &self,
        _request: Request<ListSnapshotsRequest>,
    ) -> std::result::Result<Response<ListSnapshotsResponse>, Status> {
        Err(Status::unimplemented("ListSnapshots is not implemented"))
    }

    async fn get_snapshot(
        &self,
        _request: Request<GetSnapshotRequest>,
    ) -> std::result::Result<Response<GetSnapshotResponse>, Status> {
        Err(Status::unimplemented("GetSnapshot is not implemented"))
    }

    async fn controller_expand_volume(
        &self,
        request: Request<ControllerExpandVolumeRequest>,
    ) -> std::result::Result<Response<ControllerExpandVolumeResponse>, Status> {
        let req = request.into_inner();
        if req.volume_id.is_empty() {
            return Err(Status::invalid_argument("volume_id must not be empty"));
        }
        if let Some(ref cap) = req.volume_capability {
            let _ = require_mount_capability(cap)?;
        }
        let range = req
            .capacity_range
            .ok_or_else(|| Status::invalid_argument("capacity_range is required"))?;
        if range.required_bytes < 0 || range.limit_bytes < 0 {
            return Err(Status::invalid_argument(
                "capacity_range bytes must not be negative",
            ));
        }
        if range.required_bytes == 0 && range.limit_bytes == 0 {
            return Err(Status::invalid_argument(
                "capacity_range must specify required_bytes or limit_bytes",
            ));
        }
        if range.required_bytes > 0
            && range.limit_bytes > 0
            && range.required_bytes > range.limit_bytes
        {
            return Err(Status::out_of_range(
                "capacity_range.required_bytes exceeds limit_bytes",
            ));
        }
        let target_bytes = if range.required_bytes > 0 {
            range.required_bytes as u64
        } else {
            range.limit_bytes as u64
        };
        let info = self
            .svc
            .expand_volume_checked(&req.volume_id, target_bytes, range.limit_bytes as u64)
            .await
            .map_err(|err| match err {
                ExpandVolumeError::OutOfRange(msg) => Status::out_of_range(msg),
                ExpandVolumeError::Zulufs(e) => zulufs_err_to_status(e),
            })?;
        let cap_i64 = i64::try_from(info.capacity_bytes).unwrap_or(i64::MAX);
        Ok(Response::new(ControllerExpandVolumeResponse {
            capacity_bytes: cap_i64,
            node_expansion_required: false,
        }))
    }

    async fn controller_get_volume(
        &self,
        _request: Request<ControllerGetVolumeRequest>,
    ) -> std::result::Result<Response<ControllerGetVolumeResponse>, Status> {
        Err(Status::unimplemented(
            "ControllerGetVolume is not implemented",
        ))
    }

    async fn controller_modify_volume(
        &self,
        _request: Request<ControllerModifyVolumeRequest>,
    ) -> std::result::Result<Response<ControllerModifyVolumeResponse>, Status> {
        Err(Status::unimplemented(
            "ControllerModifyVolume is not implemented",
        ))
    }

    async fn controller_get_node_info(
        &self,
        _request: Request<ControllerGetNodeInfoRequest>,
    ) -> std::result::Result<Response<ControllerGetNodeInfoResponse>, Status> {
        Err(Status::unimplemented(
            "ControllerGetNodeInfo is not implemented",
        ))
    }
}

/// Standard `csi.v1.Node` gRPC service backed by [`CsiNodeService`].
#[derive(Clone)]
pub struct CsiNodeGrpc {
    svc: Arc<CsiNodeService>,
}

impl CsiNodeGrpc {
    pub fn new(svc: Arc<CsiNodeService>) -> Self {
        Self { svc }
    }
}

#[tonic::async_trait]
impl Node for CsiNodeGrpc {
    async fn node_stage_volume(
        &self,
        request: Request<NodeStageVolumeRequest>,
    ) -> std::result::Result<Response<NodeStageVolumeResponse>, Status> {
        let req = request.into_inner();
        if req.volume_id.is_empty() {
            return Err(Status::invalid_argument("volume_id must not be empty"));
        }
        let staging_target_path = validate_clean_absolute_path(
            Path::new(&req.staging_target_path),
            "staging_target_path",
        )
        .map_err(zulufs_err_to_status)?;
        let cap = req
            .volume_capability
            .as_ref()
            .ok_or_else(|| Status::invalid_argument("volume_capability is required"))?;
        let (mount_options, _explicit_rw) = require_mount_capability(cap)?;

        let (mount_subpath, kv_namespace_id) =
            resolve_subpath_and_kv_ns(&req.volume_id, &req.volume_context)?;

        let svc = Arc::clone(&self.svc);
        let stage_req = NodeStageVolumeReq {
            volume_id: req.volume_id,
            staging_target_path,
            mount_subpath,
            kv_namespace_id,
        };
        tokio::task::spawn_blocking(move || {
            svc.node_stage_volume_with_options(stage_req, mount_options)
        })
        .await
        .map_err(|e| Status::internal(format!("NodeStageVolume worker panicked: {e}")))?
        .map_err(zulufs_err_to_status)?;
        Ok(Response::new(NodeStageVolumeResponse {}))
    }

    async fn node_unstage_volume(
        &self,
        request: Request<NodeUnstageVolumeRequest>,
    ) -> std::result::Result<Response<NodeUnstageVolumeResponse>, Status> {
        let req = request.into_inner();
        if req.volume_id.is_empty() {
            return Err(Status::invalid_argument("volume_id must not be empty"));
        }
        let staging_target_path = validate_clean_absolute_path(
            Path::new(&req.staging_target_path),
            "staging_target_path",
        )
        .map_err(zulufs_err_to_status)?;
        let svc = Arc::clone(&self.svc);
        let unstage_req = NodeUnstageVolumeReq {
            volume_id: req.volume_id,
            staging_target_path,
        };
        tokio::task::spawn_blocking(move || svc.node_unstage_volume(unstage_req))
            .await
            .map_err(|e| Status::internal(format!("NodeUnstageVolume worker panicked: {e}")))?
            .map_err(zulufs_err_to_status)?;
        Ok(Response::new(NodeUnstageVolumeResponse {}))
    }

    async fn node_publish_volume(
        &self,
        request: Request<NodePublishVolumeRequest>,
    ) -> std::result::Result<Response<NodePublishVolumeResponse>, Status> {
        let req = request.into_inner();
        if req.volume_id.is_empty() {
            return Err(Status::invalid_argument("volume_id must not be empty"));
        }
        let target_path = validate_clean_absolute_path(Path::new(&req.target_path), "target_path")
            .map_err(zulufs_err_to_status)?;
        // `NodeGetCapabilities` advertises `STAGE_UNSTAGE_VOLUME`, so CSI v1 requires a non-empty
        // `staging_target_path` on every `NodePublishVolume` RPC.
        let staging_target_path = validate_clean_absolute_path(
            Path::new(&req.staging_target_path),
            "staging_target_path",
        )
        .map_err(zulufs_err_to_status)?;
        let cap = req
            .volume_capability
            .as_ref()
            .ok_or_else(|| Status::invalid_argument("volume_capability is required"))?;
        let (mut mount_options, explicit_rw) = require_mount_capability(cap)?;
        if req.readonly && explicit_rw {
            return Err(Status::invalid_argument(
                "mount_flag 'rw' conflicts with NodePublishVolumeRequest.readonly=true",
            ));
        }
        mount_options.readonly |= req.readonly;

        let (mount_subpath, kv_namespace_id) =
            resolve_subpath_and_kv_ns(&req.volume_id, &req.volume_context)?;
        let pod_uid = req
            .volume_context
            .get(K8S_POD_UID_ATTR)
            .cloned()
            .unwrap_or_default();

        let svc = Arc::clone(&self.svc);
        let pub_req = NodePublishVolumeReq {
            volume_id: req.volume_id,
            pod_uid,
            target_path,
            mount_subpath,
            kv_namespace_id,
            pod_usrbio_sock: None,
        };
        tokio::task::spawn_blocking(move || {
            svc.node_publish_volume_with_mount_options(
                pub_req,
                Some(staging_target_path),
                mount_options,
            )
        })
        .await
        .map_err(|e| Status::internal(format!("NodePublishVolume worker panicked: {e}")))?
        .map_err(zulufs_err_to_status)?;
        Ok(Response::new(NodePublishVolumeResponse {}))
    }

    async fn node_unpublish_volume(
        &self,
        request: Request<NodeUnpublishVolumeRequest>,
    ) -> std::result::Result<Response<NodeUnpublishVolumeResponse>, Status> {
        let req = request.into_inner();
        if req.volume_id.is_empty() {
            return Err(Status::invalid_argument("volume_id must not be empty"));
        }
        let target_path = validate_clean_absolute_path(Path::new(&req.target_path), "target_path")
            .map_err(zulufs_err_to_status)?;
        let svc = Arc::clone(&self.svc);
        let unpub_req = NodeUnpublishVolumeReq {
            volume_id: req.volume_id,
            target_path,
        };
        tokio::task::spawn_blocking(move || svc.node_unpublish_volume(unpub_req))
            .await
            .map_err(|e| Status::internal(format!("NodeUnpublishVolume worker panicked: {e}")))?
            .map_err(zulufs_err_to_status)?;
        Ok(Response::new(NodeUnpublishVolumeResponse {}))
    }

    async fn node_get_volume_stats(
        &self,
        _request: Request<NodeGetVolumeStatsRequest>,
    ) -> std::result::Result<Response<NodeGetVolumeStatsResponse>, Status> {
        Err(Status::unimplemented(
            "NodeGetVolumeStats is not implemented",
        ))
    }

    async fn node_get_volume_health(
        &self,
        _request: Request<NodeGetVolumeHealthRequest>,
    ) -> std::result::Result<Response<NodeGetVolumeHealthResponse>, Status> {
        Err(Status::unimplemented(
            "NodeGetVolumeHealth is not implemented",
        ))
    }

    async fn node_get_storage_health(
        &self,
        _request: Request<NodeGetStorageHealthRequest>,
    ) -> std::result::Result<Response<NodeGetStorageHealthResponse>, Status> {
        Err(Status::unimplemented(
            "NodeGetStorageHealth is not implemented",
        ))
    }

    async fn node_expand_volume(
        &self,
        _request: Request<NodeExpandVolumeRequest>,
    ) -> std::result::Result<Response<NodeExpandVolumeResponse>, Status> {
        Err(Status::unimplemented(
            "NodeExpandVolume is not required (ControllerExpandVolume performs online expansion)",
        ))
    }

    async fn node_get_capabilities(
        &self,
        _request: Request<NodeGetCapabilitiesRequest>,
    ) -> std::result::Result<Response<NodeGetCapabilitiesResponse>, Status> {
        use v1::node_service_capability::{Rpc, Type, rpc};
        Ok(Response::new(NodeGetCapabilitiesResponse {
            capabilities: vec![NodeServiceCapability {
                r#type: Some(Type::Rpc(Rpc {
                    r#type: rpc::Type::StageUnstageVolume as i32,
                })),
            }],
        }))
    }

    async fn node_get_info(
        &self,
        _request: Request<NodeGetInfoRequest>,
    ) -> std::result::Result<Response<NodeGetInfoResponse>, Status> {
        let node_id = self.svc.node_id();
        if node_id.trim().is_empty() {
            return Err(Status::internal("node_id must not be empty"));
        }
        Ok(Response::new(NodeGetInfoResponse {
            node_id: node_id.to_owned(),
            max_volumes_per_node: 0,
            accessible_topology: None,
        }))
    }
}

fn bind_unix_listener(endpoint: &Path) -> Result<UnixListener> {
    if endpoint.as_os_str().is_empty() {
        return Err(ZulufsError::InvalidArgument(
            "CSI UNIX domain socket endpoint must not be empty".into(),
        ));
    }
    if let Some(parent) = endpoint.parent()
        && !parent.as_os_str().is_empty()
    {
        std::fs::create_dir_all(parent)?;
    }
    let _ = std::fs::remove_file(endpoint);
    let listener = UnixListener::bind(endpoint)?;
    if let Err(err) = std::fs::set_permissions(endpoint, std::fs::Permissions::from_mode(0o600)) {
        let _ = std::fs::remove_file(endpoint);
        return Err(ZulufsError::Io(err));
    }
    Ok(listener)
}

struct PeerVerifiedUnixListenerStream {
    listener: UnixListener,
    allowed_uid: u32,
}

impl PeerVerifiedUnixListenerStream {
    fn new(listener: UnixListener) -> Self {
        // SAFETY: `geteuid` is a thread-safe libc query with no preconditions.
        let allowed_uid = unsafe { libc::geteuid() };
        Self {
            listener,
            allowed_uid,
        }
    }
}

impl tokio_stream::Stream for PeerVerifiedUnixListenerStream {
    type Item = std::io::Result<tokio::net::UnixStream>;

    fn poll_next(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<Self::Item>> {
        loop {
            match self.listener.poll_accept(cx) {
                std::task::Poll::Ready(Ok((stream, _))) => match stream.peer_cred() {
                    Ok(cred) if cred.uid() == self.allowed_uid || cred.uid() == 0 => {
                        return std::task::Poll::Ready(Some(Ok(stream)));
                    }
                    Ok(cred) => {
                        tracing::warn!(
                            peer_uid = cred.uid(),
                            allowed_uid = self.allowed_uid,
                            "rejected unauthorized CSI gRPC UNIX socket connection"
                        );
                    }
                    Err(err) => {
                        tracing::warn!(
                            error = %err,
                            "failed to verify CSI gRPC UNIX socket peer credentials"
                        );
                    }
                },
                std::task::Poll::Ready(Err(err)) => {
                    return std::task::Poll::Ready(Some(Err(err)));
                }
                std::task::Poll::Pending => return std::task::Poll::Pending,
            }
        }
    }
}

/// Serves standard `csi.v1.Identity` and `csi.v1.Controller` Protobuf gRPC services over a UNIX
/// domain socket until `shutdown` resolves, then unlinks the socket.
pub async fn serve_controller_unix<F>(
    endpoint: &Path,
    controller: Arc<CsiControllerService>,
    shutdown: F,
) -> Result<()>
where
    F: Future<Output = ()> + Send + 'static,
{
    let listener = bind_unix_listener(endpoint)?;
    let incoming = PeerVerifiedUnixListenerStream::new(listener);
    let ready = Arc::new(AtomicBool::new(true));
    let res = tonic::transport::Server::builder()
        .add_service(IdentityServer::new(CsiIdentityGrpc::new(Arc::clone(
            &ready,
        ))))
        .add_service(ControllerServer::new(CsiControllerGrpc::new(controller)))
        .serve_with_incoming_shutdown(incoming, shutdown)
        .await;
    ready.store(false, Ordering::Release);
    let _ = std::fs::remove_file(endpoint);
    res.map_err(|e| ZulufsError::TransportClosed(format!("CSI controller gRPC server failed: {e}")))
}

/// Serves standard `csi.v1.Identity` and `csi.v1.Node` Protobuf gRPC services over a UNIX
/// domain socket until `shutdown` resolves, then unlinks the socket.
pub async fn serve_node_unix<F>(
    endpoint: &Path,
    node: Arc<CsiNodeService>,
    shutdown: F,
) -> Result<()>
where
    F: Future<Output = ()> + Send + 'static,
{
    let listener = bind_unix_listener(endpoint)?;
    let incoming = PeerVerifiedUnixListenerStream::new(listener);
    let ready = Arc::new(AtomicBool::new(true));
    let res = tonic::transport::Server::builder()
        .add_service(IdentityServer::new(CsiIdentityGrpc::new(Arc::clone(
            &ready,
        ))))
        .add_service(NodeServer::new(CsiNodeGrpc::new(node)))
        .serve_with_incoming_shutdown(incoming, shutdown)
        .await;
    ready.store(false, Ordering::Release);
    let _ = std::fs::remove_file(endpoint);
    res.map_err(|e| ZulufsError::TransportClosed(format!("CSI node gRPC server failed: {e}")))
}

/// Connects a `tonic` gRPC [`tonic::transport::Channel`] to a CSI UNIX domain socket.
pub async fn connect_unix_channel(endpoint: &Path) -> Result<tonic::transport::Channel> {
    let sock = endpoint.to_path_buf();
    tonic::transport::Endpoint::try_from("http://[::]:50051")
        .map_err(|e| ZulufsError::InvalidArgument(e.to_string()))?
        .connect_with_connector(tower::service_fn(move |_: tonic::transport::Uri| {
            let sock = sock.clone();
            async move {
                let stream = tokio::net::UnixStream::connect(sock).await?;
                Ok::<_, std::io::Error>(hyper_util::rt::TokioIo::new(stream))
            }
        }))
        .await
        .map_err(|e| {
            ZulufsError::TransportClosed(format!(
                "CSI gRPC UNIX socket connect to {} failed: {e}",
                endpoint.display()
            ))
        })
}
