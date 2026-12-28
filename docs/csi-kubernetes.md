# ZuluFS Kubernetes CSI v1 Driver (`csi.zulufs.io`)

`zulufs-csi` implements the standard Kubernetes Container Storage Interface (CSI) v1 Protobuf gRPC specification (`csi.v1.Identity`, `csi.v1.Controller`, `csi.v1.Node`) over UNIX domain sockets using `tonic` and `prost` (compiled via pure-Rust `protox` with no external `protoc` dependency).

## Architecture Overview

Each Kubernetes worker node runs a single `zulufs-csi-node` DaemonSet Pod co-hosting:

1. **`zulufs-fd-holder` (`FD Holder`)** — holds `/dev/fuse` across planned `SIGHUP` `Mount Daemon` upgrades and closes it immediately on unexpected crashes (`ADR-0007`).
2. **`zulufs-mount` (`Mount Daemon`)** — mounts the cluster-wide ZuluFS POSIX FUSE filesystem once at `/var/lib/zulufs/mnt` with `mountPropagation: Bidirectional`.
3. **`zulufs-csi-node`** — serves `csi.v1.Identity` + `csi.v1.Node` over `unix:///csi/csi.sock`, manages Linux `mount --bind` volume subpaths into Pod `target_path`s, and hosts a shared `UsrbioDaemon` that creates daemon-enforced per-Pod bound `usrbio.sock` listeners (`ADR-0005`).
4. **Official Kubernetes CSI sidecars** — `csi-node-driver-registrar` and `livenessprobe` (and on the Controller `StatefulSet`: `csi-provisioner`, `csi-resizer`, `livenessprobe`).

## Supported CSI v1 gRPC Services & RPCs

### `csi.v1.Identity` (Controller & Node)

| RPC | Behavior |
| :--- | :--- |
| `GetPluginInfo` | Returns driver name `csi.zulufs.io` and crate version. |
| `GetPluginCapabilities` | Advertises `CONTROLLER_SERVICE` and `VolumeExpansion::ONLINE`. |
| `Probe` | Reports plugin readiness (`ready: true` while serving). |

### `csi.v1.Controller` (`zulufs-csi controller`)

| RPC | Behavior |
| :--- | :--- |
| `ControllerGetCapabilities` | Advertises `CREATE_DELETE_VOLUME` and `EXPAND_VOLUME`. |
| `CreateVolume` | Idempotently creates `<volumes_root>/<volume_id>`, applies `DirQuota` (`capacity_bytes` / `maxInodes`), optionally pre-shards across `dirShards` `Namespace Group`s, and returns `volume_context` (`mountSubpath`, `kvNamespaceId`, `dirIno`, `volumesRoot`). Rejects `Block` volumes and conflicting larger capacities with `AlreadyExists`. |
| `DeleteVolume` | Idempotently removes `<volumes_root>/<volume_id>` (automatically removing the CSI-created 0-byte `usrbio.sock` placeholder when no user files remain; returns `FailedPrecondition` if user data remains). |
| `ValidateVolumeCapabilities` | Verifies the volume exists in metadata and confirms `Mount` capabilities (rejects `Block` with `confirmed: None` and malformed capabilities with `InvalidArgument`). |
| `ControllerExpandVolume` | Updates `DirQuota` online (`node_expansion_required: false`), preserving persisted `maxInodes` across Controller restarts. |

Supported `StorageClass.parameters`:

- `dirShards`: comma-separated `Namespace Group` shard IDs (e.g. `"0,1"`) for directory pre-sharding.
- `maxInodes`: optional inode count quota (`u64`).
- `tenantNamespace`: optional tenant seed for `Chunk KV` `KvNamespaceId` isolation (falls back to `csi.storage.k8s.io/pvc/namespace`, then `volume_id`).

### `csi.v1.Node` (`zulufs-csi node`)

| RPC | Behavior |
| :--- | :--- |
| `NodeGetInfo` | Returns `--node-id`. |
| `NodeGetCapabilities` | Advertises `STAGE_UNSTAGE_VOLUME`. |
| `NodeStageVolume` | Validates `mountSubpath` (rejects traversal/absolute paths), verifies `<fuse_mountpoint>` is actively mounted via `/proc/self/mountinfo` (returning `Unavailable` if not mounted to prevent host rootfs writes), ensures `<fuse_mountpoint>/<mountSubpath>` exists, and Linux `mount --bind`s it onto `staging_target_path` (idempotent). |
| `NodePublishVolume` | Verifies the shared `Mount Daemon` FUSE mountpoint is active and accessible, rejects symlinks at any component of `mountSubpath` or unrelated `staging_target_path` mounts, bind-mounts the staged/subpath directory onto the Pod's `target_path` (remounting `MS_BIND \| MS_REMOUNT \| MS_RDONLY` while preserving existing VFS flags when `readonly` or a read-only access mode is set), and injects a daemon-enforced bound `usrbio.sock` listener (enforcing `mount_subpath`, `kv_namespace_id`, and `readonly` on USRBIO ops). |
| `NodeUnpublishVolume` | Cleanly unmounts `<target_path>/usrbio.sock`, stops and unlinks the host-local bound listener, unmounts `target_path`, and removes the empty mount directory (idempotent, including across CSI Node restarts). |
| `NodeUnstageVolume` | Idempotently unmounts `staging_target_path` and removes the empty staging directory. |

## Shared FUSE Subpath Bind-Mounting & Per-Pod `usrbio.sock` Injection

Directly calling `bind(2)` on `<target_path>/usrbio.sock` after bind-mounting a FUSE directory onto `target_path` fails in production Kubernetes clusters for three reasons:

1. POSIX FUSE does not support `mknod(S_IFSOCK)` for local `AF_UNIX` listeners.
2. ReadWriteMany (`RWX`) PVCs mounted by multiple Pods would collide on a shared socket entry inside the distributed filesystem.
3. Kubelet's `target_path` (`/var/lib/kubelet/pods/<uid>/volumes/kubernetes.io~csi/<pv>/mount/usrbio.sock`) routinely exceeds Linux's 108-byte `sockaddr_un.sun_path` limit.

To avoid all three issues, `CsiNodeService::node_publish_volume_with_options` performs:

1. Ensures every component of `<fuse_mountpoint>/<mountSubpath>` is a real directory (rejecting intermediate or leaf symlinks) and creates a 0-byte regular placeholder file `<fuse_mountpoint>/<mountSubpath>/usrbio.sock` (before any read-only remount).
2. Verifies any mounted `staging_target_path` actually refers to `<fuse_mountpoint>/<mountSubpath>` (preventing arbitrary host-mount or cross-tenant bind escapes), then bind-mounts it onto `<target_path>` via `libc::mount(..., MS_BIND, ...)` (plus `MS_BIND | MS_REMOUNT | MS_RDONLY` preserving existing VFS flags if `readonly`).
3. Binds the per-Pod `UsrbioDaemon` listener on a short, deterministic host-local path inside `--pod-socket-dir` (`<pod_socket_dir>/<xxh3_64(target_path):016x>.sock`), stamped with daemon-enforced `mount_subpath`, `kv_namespace_id`, and `readonly` flag (rejecting mutating POSIX and `Chunk KV` USRBIO RPCs on read-only PVCs with `EACCES`).
4. Single-file bind-mounts the host-local socket onto `<target_path>/usrbio.sock`.

Inside the Pod:
- POSIX I/O under the PVC mountpoint traverses the bind-mounted subpath backed by the shared `Mount Daemon` FUSE mount.
- Zero-copy `USRBIO Session` clients (e.g. `zulufs-py`) connect to `<mountpoint>/usrbio.sock` and receive a tenant-isolated `/dev/shm` ring via `SCM_RIGHTS` whose `mount_subpath` and `256-bit` `Chunk KV` namespace cannot be spoofed by the Pod.
- If `zulufs-csi-node` restarts between publish and unpublish, the deterministic socket filename allows `NodeUnpublishVolume` to cleanly unmount `<target_path>/usrbio.sock`, unlink the host-local socket, and unmount `<target_path>`.

## Deployment & Verification

Render and apply manifests:

```bash
zulufs-csi render-manifests \
  --namespace zulufs-system \
  --image ghcr.io/wayslog/zulufs:latest \
  --meta-endpoints zulufs-meta-0.zulufs-meta:7001 \
  | kubectl apply -f -
```

Verify the CSI v1 gRPC services and bind-mount lifecycle tests locally:

```bash
cargo test -p zulufs-cli --test csi_v1_grpc_and_bind_mount --test m5_csi_and_fd_holder
```
