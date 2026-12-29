//! M5 Step 5.4 tests for:
//! 1. Real standalone `< 300`-line `zulufs-fd-holder` binary:
//!    - Graceful handoff (`OP_REGISTER_FUSE` -> `OP_MARK_GRACEFUL` -> `OP_CLAIM_FUSE`),
//!      atomic standby promotion so outgoing exit does NOT close FD, and marker unlinking.
//!    - Unexpected crash (`SIGKILL` / liveness socket drop WITHOUT `OP_MARK_GRACEFUL`):
//!      instant `close(held_fd)` observed as immediate peer EOF (`< 200 ms`, ZERO `D`-state hang!).
//! 2. Kubernetes CSI Controller (`CreateVolume` with `DirQuota` + `pre_shard_dir`, `DeleteVolume`),
//!    CSI Node (`NodePublishVolume` per-Pod bound USRBIO listener tenant isolation across 2 Pods
//!    sharing ONE `UsrbioDaemon`), and `render_kubernetes_manifests`.

use std::collections::BTreeMap;
use std::io::Read;
use std::os::fd::AsRawFd;
use std::os::unix::net::UnixStream;
use std::path::PathBuf;
use std::process::Command;
use std::sync::Arc;
use std::time::{Duration, Instant};

use tempfile::TempDir;
use zulufs_cli::csi::{
    CreateVolumeReq, CsiControllerService, CsiNodeService, DeleteVolumeReq, NodePublishVolumeReq,
    NodeStageVolumeReq, NodeUnpublishVolumeReq, NodeUnstageVolumeReq, render_kubernetes_manifests,
};
use zulufs_client::{ZulufsClient, ZulufsClientConfig};
use zulufs_common::{HomeShardId, HostId, TargetId};
use zulufs_fuse::{FdHolderClient, GracefulHandoffMarker, UsrbioBridgeConfig, UsrbioClientBridge};
use zulufs_io::IoDriver;
use zulufs_kv::MemoryEngine;
use zulufs_meta::{MetaServer, MetaServerConfig, PlacementConfig};
use zulufs_storage::{
    StorageRpcServer, StorageRpcServerConfig, StorageTarget, StorageTargetConfig,
};
use zulufs_usrbio::{
    UsrbioBackend, UsrbioClient, UsrbioClientConfig, UsrbioDaemon, UsrbioDaemonConfig,
};

fn fd_holder_bin_path() -> PathBuf {
    if let Some(p) = std::env::var_os("CARGO_BIN_EXE_zulufs-fd-holder") {
        let pb = PathBuf::from(p);
        if pb.is_file() {
            return pb;
        }
    }
    if let Ok(exe) = std::env::current_exe() {
        for ancestor in exe.ancestors().skip(1) {
            let cand = ancestor.join("zulufs-fd-holder");
            if cand.is_file() {
                return cand;
            }
        }
    }
    let workspace_target = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../target");
    for profile in ["debug", "release"] {
        let cand = workspace_target.join(profile).join("zulufs-fd-holder");
        if cand.is_file() {
            return cand;
        }
    }
    workspace_target.join("debug/zulufs-fd-holder")
}

#[test]
fn m5_fd_holder_graceful_claim_and_crash_instant_abort() {
    let bin = fd_holder_bin_path();
    assert!(
        bin.exists(),
        "zulufs-fd-holder binary missing at {} (build via `cargo build --bin zulufs-fd-holder`)",
        bin.display()
    );

    let tmp = TempDir::new().unwrap();
    let holder_sock = tmp.path().join("fd-holder.sock");
    let ready_file = tmp.path().join("ready");
    struct ChildKillGuard(std::process::Child);
    impl Drop for ChildKillGuard {
        fn drop(&mut self) {
            let _ = self.0.kill();
            let _ = self.0.wait();
        }
    }
    let _child = ChildKillGuard(
        Command::new(&bin)
            .arg("--sock")
            .arg(&holder_sock)
            .arg("--ready-file")
            .arg(&ready_file)
            .spawn()
            .expect("spawn zulufs-fd-holder"),
    );

    for _ in 0..100 {
        if ready_file.exists() {
            break;
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    assert!(ready_file.exists(), "zulufs-fd-holder did not become ready");

    // --- Case 1: Planned Graceful Handoff ---
    // Use a socketpair as a stand-in kernel `/dev/fuse` channel (`peer_end` detects close/EOF!).
    let (held_end, mut peer_end) = UnixStream::pair().expect("pair");
    peer_end
        .set_read_timeout(Some(Duration::from_millis(200)))
        .unwrap();

    let outgoing_holder =
        FdHolderClient::register_fuse_fd(&holder_sock, held_end.as_raw_fd()).expect("register");
    drop(held_end); // Only `zulufs-fd-holder` holds the descriptor now!

    let marker_path = tmp.path().join("graceful.marker");
    let (_, crc) = GracefulHandoffMarker::new(42)
        .write_atomic(&marker_path)
        .expect("write marker");
    outgoing_holder
        .mark_graceful(crc, &marker_path)
        .expect("mark_graceful");

    // Standby claims the held FD -> marker unlinked, standby promoted to active liveness!
    let (standby_holder, claimed_fd) =
        FdHolderClient::claim_fuse_fd(&holder_sock, &marker_path).expect("claim_fuse_fd");
    assert!(
        !marker_path.exists(),
        "zulufs-fd-holder must unlink marker upon successful claim"
    );

    // Outgoing exits now -> MUST NOT trigger abort because standby is already promoted!
    drop(outgoing_holder);
    std::thread::sleep(Duration::from_millis(30));

    // Verify `claimed_fd` is still alive and connected to `peer_end`!
    let mut claimed_stream = UnixStream::from(claimed_fd);
    use std::io::Write;
    claimed_stream.write_all(b"OK").expect("write claimed fd");
    let mut got = [0u8; 2];
    peer_end.read_exact(&mut got).expect("peer read OK");
    assert_eq!(&got, b"OK");
    drop(claimed_stream); // Only `zulufs-fd-holder` holds the FD now!

    // --- Case 2: Unexpected Crash (drop standby liveness socket WITHOUT `OP_MARK_GRACEFUL`) ---
    let t0 = Instant::now();
    drop(standby_holder);
    let mut eof_buf = [0u8; 4];
    let n = peer_end
        .read(&mut eof_buf)
        .expect("peer must observe instant EOF when fd-holder closes held FD");
    assert_eq!(n, 0, "expected EOF on unexpected daemon death");
    assert!(
        t0.elapsed() < Duration::from_millis(250),
        "fd-holder abort took too long: {:?}",
        t0.elapsed()
    );
}

#[tokio::test]
async fn m5_csi_controller_node_bound_listener_isolation_and_manifests() {
    let tmp = TempDir::new().unwrap();

    // Verify Kubernetes manifest generator includes all required resources & sidecar flags.
    let yaml = render_kubernetes_manifests("zulufs-system", "zulufs:v1", "meta:7001");
    assert!(yaml.contains("kind: CSIDriver"));
    assert!(yaml.contains("kind: StorageClass"));
    assert!(yaml.contains("kind: StatefulSet"));
    assert!(yaml.contains("kind: DaemonSet"));
    assert!(yaml.contains("zulufs-fd-holder"));
    assert!(yaml.contains("--fd-holder-sock="));

    // Boot 2-shard Meta + 1 StorageTarget + shared node-resident Mount Daemon.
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
        .expect("root");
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

    let st_cfg = StorageTargetConfig::miniaturized_for_test(tmp.path().join("st1"));
    let target = Arc::new(
        StorageTarget::open_with_kv(
            st_cfg,
            Arc::new(MemoryEngine::new()),
            IoDriver::with_default_portable().unwrap(),
        )
        .await
        .expect("open storage"),
    );
    let st_srv = StorageRpcServer::start_with_dram_ring(
        StorageRpcServerConfig {
            target_id: TargetId(1),
            host_id: HostId(1),
            bind_addr: "127.0.0.1:0".into(),
            meta_endpoints: vec![meta.endpoint().clone()],
            boot_instance_id: 1,
            heartbeat_interval: Duration::from_millis(200),
        },
        target,
        zulufs_storage::Tier0DramRingConfig::miniaturized_for_test(16 * 1024 * 1024),
    )
    .await
    .expect("start storage");
    st_srv.refresh_chain_table().await.expect("refresh ct");

    let client = ZulufsClient::connect(ZulufsClientConfig::new(vec![meta.endpoint().clone()]))
        .await
        .expect("connect client");
    let bridge = UsrbioClientBridge::new(Arc::clone(&client), UsrbioBridgeConfig::default());
    let daemon = UsrbioDaemon::start(
        UsrbioDaemonConfig::new(tmp.path().join("default.sock")),
        Arc::clone(&bridge) as Arc<dyn UsrbioBackend>,
        Arc::clone(client.router().transport()),
    )
    .await
    .expect("start daemon");

    // 1. CSI Controller provisions two isolated tenant volumes with quotas & pre-sharding.
    let controller = CsiControllerService::new(Arc::clone(&client), "csi_vols");
    let vol_a = controller
        .create_volume(CreateVolumeReq {
            volume_id: "vol-tenant-a".into(),
            capacity_bytes: 1024 * 1024,
            max_inodes: 100,
            dir_shards: vec![HomeShardId(0), HomeShardId(1)],
            tenant_namespace: Some("tenant-a".into()),
        })
        .await
        .expect("create vol_a");
    let vol_b = controller
        .create_volume(CreateVolumeReq {
            volume_id: "vol-tenant-b".into(),
            capacity_bytes: 1024 * 1024,
            max_inodes: 100,
            dir_shards: vec![],
            tenant_namespace: Some("tenant-b".into()),
        })
        .await
        .expect("create vol_b");
    assert_ne!(vol_a.kv_namespace_id, vol_b.kv_namespace_id);

    // 2. CSI Node publishes both volumes to separate Pods sharing ONE `UsrbioDaemon`.
    let node = CsiNodeService::new("gpu-node-01", Arc::clone(&daemon));
    node.node_stage_volume(NodeStageVolumeReq {
        volume_id: vol_a.volume_id.clone(),
        staging_target_path: tmp.path().join("stage-a"),
        mount_subpath: vol_a.mount_subpath.clone(),
        kv_namespace_id: vol_a.kv_namespace_id,
    })
    .expect("stage a");
    let pub_a = node
        .node_publish_volume(NodePublishVolumeReq {
            volume_id: vol_a.volume_id.clone(),
            pod_uid: "pod-a".into(),
            target_path: tmp.path().join("pod-a-mnt"),
            mount_subpath: vol_a.mount_subpath.clone(),
            kv_namespace_id: vol_a.kv_namespace_id,
            pod_usrbio_sock: None,
        })
        .expect("publish a");
    let pub_b = node
        .node_publish_volume(NodePublishVolumeReq {
            volume_id: vol_b.volume_id.clone(),
            pod_uid: "pod-b".into(),
            target_path: tmp.path().join("pod-b-mnt"),
            mount_subpath: vol_b.mount_subpath.clone(),
            kv_namespace_id: vol_b.kv_namespace_id,
            pod_usrbio_sock: None,
        })
        .expect("publish b");
    assert_eq!(node.published_count(), 2);

    // 3. Even if Pod B tries to spoof Pod A's `mount_subpath` and `kv_namespace_id` in its
    //    `HandshakeReq`, the daemon-enforced bound listener strictly isolates Pod A vs Pod B!
    let sock_a = pub_a.pod_usrbio_sock.clone();
    let sock_b = pub_b.pod_usrbio_sock.clone();
    let spoof_subpath = vol_a.mount_subpath.clone();
    let spoof_kv_ns = vol_a.kv_namespace_id.0;
    tokio::task::spawn_blocking(move || {
        let ca = UsrbioClient::connect(UsrbioClientConfig::new(sock_a)).expect("connect pod a");
        let (fha, _) = ca.create("/secret.txt", 0o644, Some(32)).expect("create a");
        ca.pwrite_handle(fha, 0, b"tenant-a-only").expect("write a");
        ca.close(fha).expect("close a");

        // Pod A stores a Chunk KV entry.
        let mut kv_val = b"pod-a-kv-secret".to_vec();
        // SAFETY: `kv_val` is valid readable memory for `kv_val.len()` bytes across the call.
        unsafe {
            ca.chunk_kv_put_raw(7, 0xCAFE_BABE, kv_val.as_ptr(), kv_val.len(), 1)
                .expect("kv put a");
        }

        // Pod B connects trying to spoof Pod A's subpath AND Pod A's KvNamespaceId!
        let mut cfg_b = UsrbioClientConfig::new(sock_b);
        cfg_b.mount_subpath = spoof_subpath;
        cfg_b.kv_namespace_id = spoof_kv_ns;
        let cb = UsrbioClient::connect(cfg_b).expect("connect pod b");

        assert!(
            cb.stat("/secret.txt").is_err(),
            "Pod B must NOT see Pod A's file even when spoofing mount_subpath!"
        );
        kv_val.fill(0);
        // SAFETY: `kv_val` is valid writable memory for `kv_val.len()` bytes across the call.
        let got_b = unsafe {
            cb.chunk_kv_get_into_raw(7, 0xCAFE_BABE, kv_val.as_mut_ptr(), kv_val.len(), 1)
                .expect("kv get b")
        };
        assert!(
            got_b.is_none(),
            "Pod B must NOT read Pod A's Chunk KV even when spoofing kv_namespace_id!"
        );
    })
    .await
    .unwrap();

    // 4. Clean unpublish / unstage / delete volume.
    node.node_unpublish_volume(NodeUnpublishVolumeReq {
        volume_id: vol_a.volume_id.clone(),
        target_path: pub_a.target_path,
    })
    .expect("unpublish a");
    node.node_unpublish_volume(NodeUnpublishVolumeReq {
        volume_id: vol_b.volume_id.clone(),
        target_path: pub_b.target_path,
    })
    .expect("unpublish b");
    node.node_unstage_volume(NodeUnstageVolumeReq {
        volume_id: vol_a.volume_id.clone(),
        staging_target_path: tmp.path().join("stage-a"),
    })
    .expect("unstage a");
    controller
        .delete_volume(DeleteVolumeReq {
            volume_id: vol_b.volume_id,
        })
        .await
        .expect("delete empty vol_b");

    daemon.shutdown().await;
    client.shutdown();
    st_srv.shutdown();
    meta.shutdown().await;
}
