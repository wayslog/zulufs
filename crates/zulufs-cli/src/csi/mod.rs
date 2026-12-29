//! Kubernetes CSI v1 Protobuf gRPC Controller + Node Plugin + production deployment YAML renderer
//! (`ADR-0005`, `ADR-0007`).

pub mod controller;
pub mod ctl;
pub mod grpc;
pub mod mounter;
pub mod node;
pub mod proto;

pub use controller::{
    CreateVolumeReq, CsiControllerService, CsiVolumeInfo, DeleteVolumeReq, validate_volumes_root,
};
pub use ctl::{
    BoundListenerRegistrar, MountControlClient, MountControlRequest, MountControlResponse,
    MountControlServer,
};
pub use grpc::{
    CSI_DRIVER_NAME, CSI_VENDOR_VERSION, CsiControllerGrpc, CsiIdentityGrpc, CsiNodeGrpc,
    K8S_POD_UID_ATTR, K8S_PVC_NAMESPACE_PARAM, VOLUME_CTX_DIR_INO, VOLUME_CTX_KV_NAMESPACE_ID,
    VOLUME_CTX_MOUNT_SUBPATH, VOLUME_CTX_VOLUMES_ROOT, connect_unix_channel,
    normalize_unix_endpoint, serve_controller_unix, serve_node_unix, zulufs_err_to_status,
};
#[cfg(target_os = "linux")]
pub use mounter::LinuxMounter;
pub use mounter::{
    BindMountOptions, MountOps, ParsedCsiMountFlags, UnsupportedMounter,
    canonicalize_mount_target_parent_only, default_platform_mounter, mount_options_is_readonly,
    mount_options_match, parse_csi_mount_flags, parse_mountinfo_entry_options,
    parse_mountinfo_has_target, unescape_mountinfo_path,
};
pub use node::{
    CsiNodeConfig, CsiNodeService, NodePublishVolumeReq, NodeStageVolumeReq,
    NodeUnpublishVolumeReq, NodeUnstageVolumeReq, POD_USRBIO_SOCK_FILENAME, PublishedPodMount,
    validate_clean_absolute_path, validate_mount_subpath,
};

/// Renders production Kubernetes manifests (`CSIDriver`, `StorageClass`, RBAC, Controller
/// `StatefulSet` with official `csi-provisioner` / `csi-resizer` / `livenessprobe` sidecars, and
/// Node `DaemonSet` co-hosting `zulufs-fd-holder` + `zulufs-mount` + `zulufs-csi-node` +
/// `csi-node-driver-registrar` with `Bidirectional` mount propagation).
pub fn render_kubernetes_manifests(namespace: &str, image: &str, meta_endpoints: &str) -> String {
    format!(
        r#"apiVersion: storage.k8s.io/v1
kind: CSIDriver
metadata:
  name: csi.zulufs.io
spec:
  attachRequired: false
  podInfoOnMount: true
  volumeLifecycleModes:
    - Persistent
---
apiVersion: storage.k8s.io/v1
kind: StorageClass
metadata:
  name: zulufs-standard
provisioner: csi.zulufs.io
allowVolumeExpansion: true
reclaimPolicy: Delete
volumeBindingMode: Immediate
parameters:
  metaEndpoints: "{meta_endpoints}"
---
apiVersion: v1
kind: ServiceAccount
metadata:
  name: zulufs-csi-controller-sa
  namespace: {namespace}
---
apiVersion: rbac.authorization.k8s.io/v1
kind: ClusterRole
metadata:
  name: zulufs-csi-controller-role
rules:
  - apiGroups: [""]
    resources: ["persistentvolumes"]
    verbs: ["get", "list", "watch", "create", "delete", "update", "patch"]
  - apiGroups: [""]
    resources: ["persistentvolumeclaims"]
    verbs: ["get", "list", "watch", "update", "patch"]
  - apiGroups: [""]
    resources: ["persistentvolumeclaims/status"]
    verbs: ["update", "patch"]
  - apiGroups: [""]
    resources: ["pods", "nodes"]
    verbs: ["get", "list", "watch"]
  - apiGroups: ["storage.k8s.io"]
    resources: ["storageclasses", "csinodes"]
    verbs: ["get", "list", "watch"]
  - apiGroups: [""]
    resources: ["events"]
    verbs: ["list", "watch", "create", "update", "patch"]
  - apiGroups: ["coordination.k8s.io"]
    resources: ["leases"]
    verbs: ["get", "watch", "list", "delete", "update", "create"]
---
apiVersion: rbac.authorization.k8s.io/v1
kind: ClusterRoleBinding
metadata:
  name: zulufs-csi-controller-binding
subjects:
  - kind: ServiceAccount
    name: zulufs-csi-controller-sa
    namespace: {namespace}
roleRef:
  kind: ClusterRole
  name: zulufs-csi-controller-role
  apiGroup: rbac.authorization.k8s.io
---
apiVersion: apps/v1
kind: StatefulSet
metadata:
  name: zulufs-csi-controller
  namespace: {namespace}
spec:
  serviceName: zulufs-csi-controller
  replicas: 1
  selector:
    matchLabels:
      app: zulufs-csi-controller
  template:
    metadata:
      labels:
        app: zulufs-csi-controller
    spec:
      serviceAccountName: zulufs-csi-controller-sa
      containers:
        - name: zulufs-csi-controller
          image: {image}
          command: ["zulufs-csi"]
          args:
            - "controller"
            - "--meta-endpoints={meta_endpoints}"
            - "--endpoint=unix:///csi/csi.sock"
          volumeMounts:
            - name: socket-dir
              mountPath: /csi
          livenessProbe:
            httpGet:
              path: /healthz
              port: 9808
            initialDelaySeconds: 10
            periodSeconds: 15
        - name: csi-provisioner
          image: registry.k8s.io/sig-storage/csi-provisioner:v5.1.0
          args:
            - "--csi-address=/csi/csi.sock"
            - "--extra-create-metadata=true"
            - "--leader-election=true"
          volumeMounts:
            - name: socket-dir
              mountPath: /csi
        - name: csi-resizer
          image: registry.k8s.io/sig-storage/csi-resizer:v1.12.0
          args:
            - "--csi-address=/csi/csi.sock"
            - "--leader-election=true"
          volumeMounts:
            - name: socket-dir
              mountPath: /csi
        - name: liveness-probe
          image: registry.k8s.io/sig-storage/livenessprobe:v2.14.0
          args:
            - "--csi-address=/csi/csi.sock"
            - "--health-port=9808"
          ports:
            - containerPort: 9808
              name: healthz
              protocol: TCP
          volumeMounts:
            - name: socket-dir
              mountPath: /csi
      volumes:
        - name: socket-dir
          emptyDir: {{}}
---
apiVersion: apps/v1
kind: DaemonSet
metadata:
  name: zulufs-csi-node
  namespace: {namespace}
spec:
  selector:
    matchLabels:
      app: zulufs-csi-node
  template:
    metadata:
      labels:
        app: zulufs-csi-node
    spec:
      hostNetwork: true
      dnsPolicy: ClusterFirstWithHostNet
      containers:
        - name: zulufs-fd-holder
          image: {image}
          command: ["zulufs-fd-holder", "--sock", "/var/run/zulufs/fd-holder.sock"]
          volumeMounts:
            - name: zulufs-run
              mountPath: /var/run/zulufs
        - name: zulufs-mount
          image: {image}
          securityContext:
            privileged: true
          command:
            - "zulufs-mount"
            - "--meta-endpoints={meta_endpoints}"
            - "--usrbio-sock=/var/run/zulufs/usrbio.sock"
            - "--csi-ctl-sock=/var/run/zulufs/mount-ctl.sock"
            - "--mountpoint=/var/lib/zulufs/mnt"
            - "--allow-other"
            - "--fd-holder-sock=/var/run/zulufs/fd-holder.sock"
          volumeMounts:
            - name: zulufs-run
              mountPath: /var/run/zulufs
            - name: zulufs-fuse-mnt
              mountPath: /var/lib/zulufs
              mountPropagation: Bidirectional
            - name: dshm
              mountPath: /dev/shm
        - name: zulufs-csi-node
          image: {image}
          securityContext:
            privileged: true
          env:
            - name: NODE_NAME
              valueFrom:
                fieldRef:
                  fieldPath: spec.nodeName
          command: ["zulufs-csi"]
          args:
            - "node"
            - "--node-id=$(NODE_NAME)"
            - "--endpoint=unix:///csi/csi.sock"
            - "--mount-ctl-sock=/var/run/zulufs/mount-ctl.sock"
            - "--fuse-mountpoint=/var/lib/zulufs/mnt"
            - "--pod-socket-dir=/var/run/zulufs/pods"
          volumeMounts:
            - name: plugin-dir
              mountPath: /csi
            - name: zulufs-run
              mountPath: /var/run/zulufs
            - name: zulufs-fuse-mnt
              mountPath: /var/lib/zulufs
              mountPropagation: HostToContainer
            - name: kubelet-dir
              mountPath: /var/lib/kubelet
              mountPropagation: Bidirectional
          livenessProbe:
            httpGet:
              path: /healthz
              port: 9809
            initialDelaySeconds: 10
            periodSeconds: 15
        - name: csi-node-driver-registrar
          image: registry.k8s.io/sig-storage/csi-node-driver-registrar:v2.12.0
          args:
            - "--csi-address=/csi/csi.sock"
            - "--kubelet-registration-path=/var/lib/kubelet/plugins/csi.zulufs.io/csi.sock"
          volumeMounts:
            - name: plugin-dir
              mountPath: /csi
            - name: registration-dir
              mountPath: /registration
        - name: liveness-probe
          image: registry.k8s.io/sig-storage/livenessprobe:v2.14.0
          args:
            - "--csi-address=/csi/csi.sock"
            - "--health-port=9809"
          ports:
            - containerPort: 9809
              name: healthz
              protocol: TCP
          volumeMounts:
            - name: plugin-dir
              mountPath: /csi
      volumes:
        - name: plugin-dir
          hostPath:
            path: /var/lib/kubelet/plugins/csi.zulufs.io
            type: DirectoryOrCreate
        - name: registration-dir
          hostPath:
            path: /var/lib/kubelet/plugins_registry
            type: Directory
        - name: kubelet-dir
          hostPath:
            path: /var/lib/kubelet
            type: Directory
        - name: zulufs-fuse-mnt
          hostPath:
            path: /var/lib/zulufs
            type: DirectoryOrCreate
        - name: zulufs-run
          hostPath:
            path: /var/run/zulufs
            type: DirectoryOrCreate
        - name: dshm
          emptyDir:
            medium: Memory
"#
    )
}
