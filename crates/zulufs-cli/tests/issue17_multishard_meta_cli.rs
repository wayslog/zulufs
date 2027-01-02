//! Multi-process `zulufs-meta` CLI orchestration test verifying:
//! - Separate `zulufs-meta` OS process groups hosting distinct `Namespace Group` shards
//!   (`--shards 0` vs `--shards 1 --placement-peers ... --trash-hours 1 --split-threshold 32`).
//! - Client topology discovery across dedicated shard node sets.
//! - Live background auto-splitting across OS processes with zero foreground `ZulufsClient::create` errors.
//! - Cross-process hard `EDQUOT` via `Quota Grant`s and FIFO quota-pressure `Trash Entry` eviction.

use std::net::TcpListener;
use std::path::Path;
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

use tempfile::TempDir;
use zulufs_client::{ZulufsClient, ZulufsClientConfig};
use zulufs_common::{
    DirQuota, GetDirQuotaResp, HomeShardId, InodeId, ListTrashResp, PosixErrorKind,
};
use zulufs_transport::EndpointAddr;

struct ChildClusterGuard {
    children: Vec<Child>,
}

impl ChildClusterGuard {
    fn new() -> Self {
        Self {
            children: Vec::new(),
        }
    }

    fn push(&mut self, child: Child) {
        self.children.push(child);
    }
}

impl Drop for ChildClusterGuard {
    fn drop(&mut self) {
        for child in &mut self.children {
            let _ = child.kill();
            let _ = child.wait();
        }
    }
}

fn pick_free_local_addr() -> String {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind ephemeral port");
    let addr = listener.local_addr().unwrap();
    drop(listener);
    addr.to_string()
}

fn wait_for_ready_file(path: &Path, timeout: Duration) {
    let deadline = Instant::now() + timeout;
    while Instant::now() < deadline {
        if let Ok(text) = std::fs::read_to_string(path)
            && !text.trim().is_empty()
        {
            return;
        }
        std::thread::sleep(Duration::from_millis(25));
    }
    panic!("timed out waiting for zulufs-meta ready file {:?}", path);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn multishard_cli_distinct_node_sets_auto_split_quota_grants_and_trash_eviction() {
    let tmp = TempDir::new().expect("tempdir");
    let meta_bin = env!("CARGO_BIN_EXE_zulufs-meta");
    let admin_bin = env!("CARGO_BIN_EXE_zulufs");

    let addr1 = pick_free_local_addr();
    let addr2 = pick_free_local_addr();
    let addr3 = pick_free_local_addr();
    let addr4 = pick_free_local_addr();

    const NODE_TOKEN: &str = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";
    const ADMIN_TOKEN: &str = "fedcba9876543210fedcba9876543210fedcba9876543210fedcba9876543210";

    let mut cluster = ChildClusterGuard::new();

    // --- Node Set A (Nodes 1 & 2): hosts `PlacementGroup` + `NamespaceGroup(HomeShardId(0))` ---
    let ready2 = tmp.path().join("n2.ready");
    cluster.push(
        Command::new(meta_bin)
            .env("ZULUFS_NODE_AUTH_TOKEN", NODE_TOKEN)
            .env("ZULUFS_ADMIN_AUTH_TOKEN", ADMIN_TOKEN)
            .args(["--data-dir"])
            .arg(tmp.path().join("n2"))
            .args([
                "--node-id",
                "2",
                "--listen",
                &addr2,
                "--shards",
                "0",
                "--trash-hours",
                "1",
                "--split-threshold",
                "32",
                "--ready-file",
            ])
            .arg(&ready2)
            .stdout(Stdio::null())
            .stderr(Stdio::inherit())
            .spawn()
            .expect("spawn meta node 2"),
    );
    wait_for_ready_file(&ready2, Duration::from_secs(10));

    let ready1 = tmp.path().join("n1.ready");
    let peers_a = format!("1={addr1},2={addr2}");
    cluster.push(
        Command::new(meta_bin)
            .env("ZULUFS_NODE_AUTH_TOKEN", NODE_TOKEN)
            .env("ZULUFS_ADMIN_AUTH_TOKEN", ADMIN_TOKEN)
            .args(["--data-dir"])
            .arg(tmp.path().join("n1"))
            .args([
                "--node-id",
                "1",
                "--listen",
                &addr1,
                "--shards",
                "0",
                "--trash-hours",
                "1",
                "--split-threshold",
                "32",
                "--peers",
                &peers_a,
                "--bootstrap",
                "--ready-file",
            ])
            .arg(&ready1)
            .stdout(Stdio::null())
            .stderr(Stdio::inherit())
            .spawn()
            .expect("spawn meta node 1"),
    );
    wait_for_ready_file(&ready1, Duration::from_secs(15));

    // --- Node Set B (independent Raft node IDs 1 & 2 on distinct addresses): hosts ONLY
    //     `NamespaceGroup(HomeShardId(1))`, verifying `--placement-peers 1=...,2=...` never
    //     falsely self-matches when separate node sets reuse Raft node IDs `1, 2`! ---
    let placement_seeds = format!("1={addr1},2={addr2}");
    let ready4 = tmp.path().join("n4.ready");
    cluster.push(
        Command::new(meta_bin)
            .env("ZULUFS_NODE_AUTH_TOKEN", NODE_TOKEN)
            .env("ZULUFS_ADMIN_AUTH_TOKEN", ADMIN_TOKEN)
            .args(["--data-dir"])
            .arg(tmp.path().join("n4"))
            .args([
                "--node-id",
                "2",
                "--listen",
                &addr4,
                "--shards",
                "1",
                "--trash-hours",
                "1",
                "--split-threshold",
                "32",
                "--placement-peers",
                &placement_seeds,
                "--ready-file",
            ])
            .arg(&ready4)
            .stdout(Stdio::null())
            .stderr(Stdio::inherit())
            .spawn()
            .expect("spawn meta node 4"),
    );
    wait_for_ready_file(&ready4, Duration::from_secs(10));

    let ready3 = tmp.path().join("n3.ready");
    let peers_b = format!("1={addr3},2={addr4}");
    cluster.push(
        Command::new(meta_bin)
            .env("ZULUFS_NODE_AUTH_TOKEN", NODE_TOKEN)
            .env("ZULUFS_ADMIN_AUTH_TOKEN", ADMIN_TOKEN)
            .args(["--data-dir"])
            .arg(tmp.path().join("n3"))
            .args([
                "--node-id",
                "1",
                "--listen",
                &addr3,
                "--shards",
                "1",
                "--trash-hours",
                "1",
                "--split-threshold",
                "32",
                "--peers",
                &peers_b,
                "--placement-peers",
                &placement_seeds,
                "--bootstrap",
                "--ready-file",
            ])
            .arg(&ready3)
            .stdout(Stdio::null())
            .stderr(Stdio::inherit())
            .spawn()
            .expect("spawn meta node 3"),
    );
    wait_for_ready_file(&ready3, Duration::from_secs(15));

    // Connect `ZulufsClient` seeded ONLY with Node Set B (`addr3`) to verify automatic
    // `PlacementGroup` leader discovery redirect across disjoint node sets!
    let client = ZulufsClient::connect(ZulufsClientConfig::new(vec![EndpointAddr::from(
        addr3.as_str(),
    )]))
    .await
    .expect("connect ZulufsClient via dedicated Shard-1 node");

    let deadline = Instant::now() + Duration::from_secs(10);
    let mut shard_map = client.get_shard_map().await.expect("get_shard_map");
    while Instant::now() < deadline && shard_map.len() < 2 {
        tokio::time::sleep(Duration::from_millis(50)).await;
        shard_map = client.get_shard_map().await.expect("refresh shard_map");
    }
    assert_eq!(shard_map.len(), 2);
    let s0_eps: Vec<String> = shard_map[&HomeShardId(0)]
        .iter()
        .map(|e| e.as_str().to_owned())
        .collect();
    let s1_eps: Vec<String> = shard_map[&HomeShardId(1)]
        .iter()
        .map(|e| e.as_str().to_owned())
        .collect();
    assert!(s0_eps.contains(&addr1) && s0_eps.contains(&addr2));
    assert!(!s0_eps.contains(&addr3) && !s0_eps.contains(&addr4));
    assert!(s1_eps.contains(&addr3) && s1_eps.contains(&addr4));
    assert!(!s1_eps.contains(&addr1) && !s1_eps.contains(&addr2));

    // 2. Create directory `/job_ckpts` with hard quota `max_inodes = 48`, then insert `48` files
    //    (crossing `--split-threshold 32`!) to verify live cross-process auto-split + Quota Grants!
    let dir_attr = client
        .mkdir(InodeId::ROOT, "job_ckpts", 0o755)
        .await
        .expect("mkdir job_ckpts");
    let dir_ino = dir_attr.inode_id;
    let admin_secret = zulufs_common::secret_from_token_str(ADMIN_TOKEN).expect("admin secret");
    let unauth_q_err = client
        .set_dir_quota(dir_ino, 10 * 1024 * 1024, 48)
        .await
        .expect_err("default-secret set_dir_quota must be rejected against custom-token cluster");
    assert!(
        matches!(
            unauth_q_err,
            zulufs_common::ZulufsError::PermissionDenied(_)
        ),
        "expected PermissionDenied, got {unauth_q_err:?}"
    );
    client
        .set_dir_quota_with_auth(
            dir_ino,
            10 * 1024 * 1024,
            48,
            zulufs_common::ControlAuthRole::OperatorAdmin,
            &admin_secret,
        )
        .await
        .expect("set_dir_quota_with_auth");

    for i in 0..48u32 {
        let name = format!("step_{i:04}.ckpt");
        let (fh, _attr) = client
            .create(dir_ino, &name, 0o644, None)
            .await
            .unwrap_or_else(|e| panic!("foreground client create failed on {name}: {e:?}"));
        client.close(&fh).await.expect("close");
    }

    // Wait for background auto-split across the two OS process groups (`Node Set A -> Node Set B`).
    let split_deadline = Instant::now() + Duration::from_secs(10);
    let mut dm = client.get_dir_meta(dir_ino).await.expect("get_dir_meta");
    while Instant::now() < split_deadline && dm.partitions.len() < 2 {
        tokio::time::sleep(Duration::from_millis(40)).await;
        dm = client.get_dir_meta(dir_ino).await.expect("get_dir_meta");
    }
    assert_eq!(dm.partitions.len(), 2);
    assert_eq!(dm.partitions[0].owner_shard, HomeShardId(0));
    assert_eq!(dm.partitions[1].owner_shard, HomeShardId(1));

    let rd = client
        .readdir(dir_ino, None, 200)
        .await
        .expect("merged multi-process readdir");
    assert_eq!(rd.entries.len(), 48);
    assert_eq!(rd.local_dentry_count, 48);

    // 3. Hard `EDQUOT` across separate node-set processes (`49th` file MUST fail with `Edquot`)!
    let overflow_err = client
        .create(dir_ino, "step_overflow.ckpt", 0o644, None)
        .await
        .expect_err("49th file must hit hard EDQUOT across process groups");
    assert_eq!(overflow_err.posix_error_kind(), PosixErrorKind::Edquot);

    // 4. Rotating Checkpoint under `--trash-hours 1`: unlink 4 files into delayed Trash,
    //    then create 4 new files (which would fail with EDQUOT without FIFO Trash Entry eviction!).
    for i in 0..4u32 {
        let name = format!("step_{i:04}.ckpt");
        client
            .unlink(dir_ino, &name)
            .await
            .expect("unlink into delayed trash");
    }
    for i in 48..52u32 {
        let name = format!("step_{i:04}.ckpt");
        let (fh, attr) = client
            .create(dir_ino, &name, 0o644, None)
            .await
            .expect("rotating checkpoint create must evict oldest Trash Entries across processes");
        // Post-split upper-half files must be born on Node Set B (`HomeShardId(1)`)!
        if zulufs_common::dir_name_hash16(name.as_bytes()) >= 0x8000 {
            assert_eq!(attr.inode_id.home_shard(), HomeShardId(1));
        }
        client.close(&fh).await.expect("close rotated ckpt");
    }

    // 5. Verify `zulufs quota get` and `zulufs trash list` CLI commands against the live cluster.
    let unauth_q_out = Command::new(admin_bin)
        .args([
            "quota",
            "get",
            "--meta",
            &addr1,
            "--dir-ino",
            &dir_ino.as_raw().to_string(),
        ])
        .output()
        .expect("run unauthenticated zulufs quota get");
    assert!(
        !unauth_q_out.status.success(),
        "zulufs quota get without ZULUFS_ADMIN_AUTH_TOKEN must fail"
    );
    let q_out = Command::new(admin_bin)
        .env("ZULUFS_ADMIN_AUTH_TOKEN", ADMIN_TOKEN)
        .args([
            "quota",
            "get",
            "--meta",
            &addr1,
            "--dir-ino",
            &dir_ino.as_raw().to_string(),
        ])
        .output()
        .expect("run zulufs quota get");
    assert!(q_out.status.success());
    let q_parsed: Option<DirQuota> = serde_json::from_slice::<Option<DirQuota>>(&q_out.stdout)
        .or_else(|_| serde_json::from_slice::<GetDirQuotaResp>(&q_out.stdout).map(|r| r.quota))
        .expect("parse quota json");
    assert_eq!(q_parsed.unwrap().used_inodes, 48);

    let unauth_t_out = Command::new(admin_bin)
        .args(["trash", "list", "--meta", &addr1, "--shard", "0"])
        .output()
        .expect("run unauthenticated zulufs trash list");
    assert!(
        !unauth_t_out.status.success(),
        "zulufs trash list without ZULUFS_ADMIN_AUTH_TOKEN must fail"
    );

    let t_out = Command::new(admin_bin)
        .env("ZULUFS_ADMIN_AUTH_TOKEN", ADMIN_TOKEN)
        .args(["trash", "list", "--meta", &addr1, "--shard", "0"])
        .output()
        .expect("run zulufs trash list shard 0");
    assert!(t_out.status.success());
    let _t_parsed: ListTrashResp =
        serde_json::from_slice(&t_out.stdout).expect("parse trash list json");

    let t1_out = Command::new(admin_bin)
        .env("ZULUFS_ADMIN_AUTH_TOKEN", ADMIN_TOKEN)
        .args(["trash", "list", "--meta", &addr1, "--shard", "1"])
        .output()
        .expect("run zulufs trash list shard 1 via Node Set A seed");
    assert!(t1_out.status.success());
    let _t1_parsed: ListTrashResp =
        serde_json::from_slice(&t1_out.stdout).expect("parse shard 1 trash list json");

    // 6. Verify cold `ZulufsClient` seeded ONLY with Node Set A (`addr1`) discovers dedicated
    //    Node Set B (`HomeShardId(1)`) without stalling in a 3.5s retry loop!
    let cold_client = ZulufsClient::connect(ZulufsClientConfig::new(vec![EndpointAddr::from(
        addr1.as_str(),
    )]))
    .await
    .expect("connect cold client via Node Set A");
    let unauth_cold_err = cold_client
        .list_trash(HomeShardId(1))
        .await
        .expect_err("default-secret list_trash must be rejected against custom-token cluster");
    assert!(
        matches!(
            unauth_cold_err,
            zulufs_common::ZulufsError::PermissionDenied(_)
        ),
        "expected PermissionDenied, got {unauth_cold_err:?}"
    );
    let t_cold = Instant::now();
    let _ = cold_client
        .list_trash_with_auth(
            HomeShardId(1),
            zulufs_common::ControlAuthRole::OperatorAdmin,
            &admin_secret,
        )
        .await
        .expect("cold client must discover Shard 1 via PlacementGetShardMap immediately");
    assert!(
        t_cold.elapsed() < Duration::from_millis(800),
        "cold Shard 1 route discovery took {:?} (expected < 800ms without retry-loop stall)",
        t_cold.elapsed()
    );
    cold_client.shutdown();

    client.shutdown();
}
