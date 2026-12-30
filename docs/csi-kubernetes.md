# ZuluFS Kubernetes CSI v1 Driver (`csi.zulufs.io`)

`zulufs-csi` implements the standard Kubernetes Container Storage Interface (CSI) v1 Protobuf gRPC specification (`csi.v1.Identity`, `csi.v1.Controller`, `csi.v1.Node`) over UNIX domain sockets using `tonic` and `prost` (compiled via pure-Rust `protox` with no external `protoc` dependency).

## Architecture Overview

Each Kubernetes worker node runs a single `zulufs-csi-node` DaemonSet Pod (`hostNetwork: true`, `dnsPolicy: ClusterFirstWithHostNet`) co-hosting:

1. **`zulufs-fd-holder` (`FD Holder`)** — holds `/dev/fuse` across planned `SIGHUP` `Mount Daemon` upgrades and closes it immediately on unexpected crashes (`ADR-0007`).
2. **`zulufs-mount` (`Mount Daemon`)** — mounts the cluster-wide ZuluFS POSIX FUSE filesystem once at `/var/lib/zulufs/mnt` (a child directory beneath the `/var/lib/zulufs` `hostPath` volume mounted with `mountPropagation: Bidirectional`, backed by an `emptyDir: { medium: Memory }` `/dev/shm` volume for USRBIO rings), hosts the node's single `ZulufsClient` (`ClientSessionLease`) + `CoherenceBus` + `UsrbioDaemon`, and exposes a local `0o600` CSI control socket (`--csi-ctl-sock=/var/run/zulufs/mount-ctl.sock`) that hands off seamlessly across `< 50 ms` `SIGHUP` upgrades (transferring per-Pod bound `UnixListener` FDs via `SCM_RIGHTS` without unlinking `usrbio.sock` so single-file bind-mounted sockets inside running Pods preserve the exact same `S_IFSOCK` inode). On non-standby startup, it automatically detaches any stale aborted FUSE mount (`ENOTCONN`) left behind by a prior crash and ensures `/var/lib/zulufs/mnt` exists before remounting.
3. **`zulufs-csi-node`** — serves `csi.v1.Identity` + `csi.v1.Node` over `unix:///csi/csi.sock` (`0o600`), reads `/var/lib/zulufs` with `mountPropagation: HostToContainer` (seeing fresh `/var/lib/zulufs/mnt` mounts while avoiding `MS_SHARED` peer-group propagation across co-located RWX Pods), manages Linux `mount --bind` + `MS_SLAVE` volume subpaths into `/var/lib/kubelet` (`mountPropagation: Bidirectional`), and delegates per-Pod bound `usrbio.sock` listener registration to `zulufs-mount` over `--mount-ctl-sock=/var/run/zulufs/mount-ctl.sock` without booting a second `ZulufsClient` or `UsrbioDaemon` (`ADR-0004`, `ADR-0005`, `ADR-0006`, `ADR-0007`).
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
| `CreateVolume` | Idempotently creates `<volumes_root>/<volume_id>` (mode `0o1777` sticky-bit directory under `0o755` `<volumes_root>` for non-root Pod compatibility and cross-UID unlink/rename protection under kernel `default_permissions`), applies `DirQuota` (`capacity_bytes` / `maxInodes`), optionally pre-shards across `dirShards` `Namespace Group`s, and returns `volume_context` (`mountSubpath`, `kvNamespaceId`, `dirIno`, `volumesRoot`). Rejects `Block` volumes and conflicting capacities, `maxInodes`, or `tenantNamespace` with `AlreadyExists`. |
| `DeleteVolume` | Recursively deletes all files, symlinks, and subdirectories inside `<volumes_root>/<volume_id>` bottom-up and removes the volume directory idempotently (compatible with `reclaimPolicy: Delete`, including opaque non-existent `volume_id`s). |
| `ValidateVolumeCapabilities` | Verifies the volume exists as a directory in metadata (returning `NotFound` for absent or opaque non-existent `volume_id`s) and confirms `Mount` capabilities (rejects `Block` with `confirmed: None` and malformed capabilities with `InvalidArgument`). |
| `ControllerExpandVolume` | Updates `DirQuota` online (`node_expansion_required: false`), rejecting `{ required_bytes: 0, limit_bytes: 0 }` with `InvalidArgument` and preserving persisted `maxInodes` across Controller restarts without caching fabricated namespaces. |

Supported `StorageClass.parameters`:

- `dirShards`: optional comma-separated `Namespace Group` shard IDs (e.g. `"0,1"`) for directory pre-sharding on Multi-Raft clusters configured with those shards (omitted by default so single-shard `zulufs-meta` deployments booting `HomeShardId(0)` work out of the box).
- `maxInodes`: optional inode count quota (`u64`).
- `tenantNamespace`: optional tenant seed for `Chunk KV` `KvNamespaceId` isolation (falls back to `csi.storage.k8s.io/pvc/namespace`, then `volume_id`).

### `csi.v1.Node` (`zulufs-csi node`)

| RPC | Behavior |
| :--- | :--- |
| `NodeGetInfo` | Returns non-empty `--node-id` (validated at startup and in `NodeGetInfo`). |
| `NodeGetCapabilities` | Advertises `STAGE_UNSTAGE_VOLUME`. |
| `NodeStageVolume` | Validates clean absolute paths and `mountSubpath`, verifies `<fuse_mountpoint>` is actively mounted via `/proc/self/mountinfo` (returning `Unavailable` if not mounted to prevent host rootfs writes), self-heals any stale `ENOTCONN` staging mount via `MNT_DETACH` after a `zulufs-mount` crash/restart, ensures `<fuse_mountpoint>/<mountSubpath>` exists, bind-mounts it onto `staging_target_path` via `O_PATH \| O_NOFOLLOW` fds, and applies `MS_SLAVE` propagation (idempotent; rejects conflicting staging paths/context with `AlreadyExists`). |
| `NodePublishVolume` | Requires a non-empty staged `staging_target_path` (`InvalidArgument` if empty, `FailedPrecondition` if not mounted or stale without matching staged state), verifies the shared `Mount Daemon` FUSE mountpoint is active and accessible, self-heals stale `ENOTCONN` stage/target mounts (including on cached publish retries) after a `zulufs-mount` crash/restart, rejects symlinks at any component of `mountSubpath` or `usrbio.sock` placeholder, bind-mounts the staged directory onto the Pod's `target_path` (remounting `MS_BIND \| MS_REMOUNT \| MS_RDONLY` via a fresh post-bind `O_PATH \| O_NOFOLLOW` fd preserving `nosuid`/`nodev`/`noexec`/`nosymfollow`/`strictatime` flags when `readonly` or a read-only access mode is set), and registers a daemon-enforced bound `usrbio.sock` listener (`0o666` socket inside `0o700` `--pod-socket-dir`) on `zulufs-mount`'s single `UsrbioDaemon`. |
| `NodeUnpublishVolume` | Cleanly unmounts `<target_path>/usrbio.sock` (`UMOUNT_NOFOLLOW`), stops and unlinks the host-local bound listener via `--mount-ctl-sock`, unmounts `target_path` (falling back to `MNT_DETACH \| UMOUNT_NOFOLLOW` if `<target_path>/usrbio.sock` returns `ENOTCONN` after an unexpected `Mount Daemon` crash), and removes the empty mount directory (idempotent, including across CSI Node restarts). |
| `NodeUnstageVolume` | Verifies `staging_target_path` matches any active staged record for `volume_id`, idempotently unmounts `staging_target_path` (`UMOUNT_NOFOLLOW`), and removes the empty staging directory. |

## Shared FUSE Subpath Bind-Mounting & Per-Pod `usrbio.sock` Injection

Directly calling `bind(2)` on `<target_path>/usrbio.sock` after bind-mounting a FUSE directory onto `target_path` fails in production Kubernetes clusters for three reasons:

1. POSIX FUSE does not support `mknod(S_IFSOCK)` for local `AF_UNIX` listeners.
2. ReadWriteMany (`RWX`) PVCs mounted by multiple Pods would collide on a shared socket entry inside the distributed filesystem.
3. Kubelet's `target_path` (`/var/lib/kubelet/pods/<uid>/volumes/kubernetes.io~csi/<pv>/mount/usrbio.sock`) routinely exceeds Linux's 108-byte `sockaddr_un.sun_path` limit.

To avoid all three issues, `CsiNodeService::node_publish_volume_with_options` performs:

1. Ensures every component of `<fuse_mountpoint>/<mountSubpath>` is a real directory (rejecting intermediate or leaf symlinks) and creates/validates a 0-byte regular placeholder file `<fuse_mountpoint>/<mountSubpath>/usrbio.sock` (re-checking `symlink_metadata` even on `AlreadyExists`, before any read-only remount).
2. Verifies the mounted `staging_target_path` (`MS_SLAVE`, sourced from `/var/lib/zulufs/mnt` under `HostToContainer` `/var/lib/zulufs`) actually refers to `<fuse_mountpoint>/<mountSubpath>` (preventing arbitrary host-mount or cross-tenant bind escapes and eliminating `MS_SHARED` peer-group overmount propagation across RWX Pods), then bind-mounts it onto `<target_path>` using `O_PATH | O_NOFOLLOW | O_CLOEXEC` descriptors via `/proc/self/fd/<fd>` (plus a fresh post-bind `O_PATH | O_NOFOLLOW` `MS_BIND | MS_REMOUNT | MS_RDONLY` preserving all VFS flags including `nosymfollow` and `strictatime` if `readonly`).
3. Requests `zulufs-mount` over `--mount-ctl-sock` to bind the per-Pod `UsrbioDaemon` listener (`0o666` socket file inside a `0o700` host `--pod-socket-dir`) at `<pod_socket_dir>/<xxh3_64(target_path):016x>.sock`, stamped with daemon-enforced `mount_subpath`, `kv_namespace_id`, and `readonly` flag (rejecting mutating POSIX including `Fsync` and `Chunk KV` USRBIO RPCs on read-only PVCs with `EACCES`).
4. Single-file bind-mounts the host-local socket onto `<target_path>/usrbio.sock` (`O_PATH | O_NOFOLLOW`).

Inside the Pod:
- POSIX I/O under the PVC mountpoint traverses the bind-mounted subpath backed by the shared `Mount Daemon` FUSE mount.
- Zero-copy `USRBIO Session` clients (e.g. `zulufs-py`) connect to `<mountpoint>/usrbio.sock` and receive a tenant-isolated `/dev/shm` ring via `SCM_RIGHTS` whose `mount_subpath` and `256-bit` `Chunk KV` namespace cannot be spoofed by the Pod.
- On every connection (and preserved across `SIGHUP` upgrades), `UsrbioDaemon` captures kernel-authenticated peer credentials (`SO_PEERCRED` and Linux `SO_PEERGROUPS` for supplementary groups such as `fsGroup`), and `UsrbioClientBridge` stamps peer `uid`/`gid` on newly created entries and enforces POSIX UID/GID/supplementary-group/mode/sticky-bit/hardlink authorization across every USRBIO POSIX operation — matching kernel FUSE `default_permissions`.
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
