//! Kubernetes CSI Controller + Node Plugin + production deployment YAML renderer (`ADR-0005`, `ADR-0007`).

pub mod controller;
pub mod node;

pub use controller::{CreateVolumeReq, CsiControllerService, CsiVolumeInfo, DeleteVolumeReq};
pub use node::{
    CsiNodeService, NodePublishVolumeReq, NodeStageVolumeReq, NodeUnpublishVolumeReq,
    NodeUnstageVolumeReq, PublishedPodMount,
};

/// Renders production Kubernetes manifests (`CSIDriver`, `StorageClass`, Controller `StatefulSet`,
/// and Node `DaemonSet` co-hosting `zulufs-fd-holder` + `zulufs-mount` + `zulufs-csi`).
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
reclaimPolicy: Delete
volumeBindingMode: Immediate
parameters:
  metaEndpoints: "{meta_endpoints}"
  dirShards: "0,1"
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
      containers:
        - name: zulufs-csi-controller
          image: {image}
          args:
            - "zulufs-csi"
            - "controller"
            - "--meta-endpoints={meta_endpoints}"
            - "--endpoint=/csi/csi.sock"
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
            - "--mountpoint=/var/lib/zulufs/mnt"
            - "--fd-holder-sock=/var/run/zulufs/fd-holder.sock"
          volumeMounts:
            - name: zulufs-run
              mountPath: /var/run/zulufs
        - name: zulufs-csi-node
          image: {image}
          env:
            - name: NODE_NAME
              valueFrom:
                fieldRef:
                  fieldPath: spec.nodeName
          args:
            - "zulufs-csi"
            - "node"
            - "--node-id=$(NODE_NAME)"
            - "--meta-endpoints={meta_endpoints}"
            - "--endpoint=/csi/csi.sock"
          volumeMounts:
            - name: zulufs-run
              mountPath: /var/run/zulufs
      volumes:
        - name: zulufs-run
          emptyDir: {{}}
"#
    )
}
