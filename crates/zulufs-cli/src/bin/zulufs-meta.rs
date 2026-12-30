//! `zulufs-meta` co-located Multi-Raft metadata daemon (`PlacementGroup` `gid = 0` +
//! `NamespaceGroup(HomeShardId(0))` `gid = 1`) backed by RocksDB.

#[cfg(all(target_os = "linux", feature = "jemalloc"))]
#[global_allocator]
static GLOBAL_ALLOCATOR: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::process::ExitCode;
use std::sync::Arc;

use clap::Parser;
use zulufs_cli::{
    AdminRpcAuth, init_cli_tracing, load_optional_secret_token_from_file_or_env,
    load_secret_token_from_file_or_env, parse_enrolled_target_spec, run_target_enroll_with_auth,
    wait_for_shutdown_signal,
};
use zulufs_common::ControlAuthRole;
use zulufs_kv::{RocksDbConfig, RocksDbEngine};
use zulufs_meta::{MetaAuthConfig, MetaServer, MetaServerConfig};
use zulufs_transport::EndpointAddr;

#[derive(Debug, Parser)]
#[command(
    name = "zulufs-meta",
    about = "ZuluFS embedded openraft co-located metadata daemon (PlacementGroup + NamespaceGroup)"
)]
struct MetaCli {
    /// Directory for RocksDB co-located column families (`g0_*`, `g1_*`).
    #[arg(long)]
    data_dir: PathBuf,
    /// Raft NodeId (`>= 1`).
    #[arg(long)]
    node_id: u64,
    /// Listen address (`host:port`) for Raft & Meta RPCs.
    #[arg(long, default_value = "127.0.0.1:9001")]
    listen: String,
    /// Cluster peer specs in `id=host:port` format when bootstrapping a new cluster.
    #[arg(long, value_delimiter = ',')]
    peers: Vec<String>,
    /// Bootstrap Raft cluster membership and root `/` directory on startup.
    #[arg(long, default_value_t = false)]
    bootstrap: bool,
    /// Target number of distinct-host CRAQ chains formed per registered StorageTarget (`>= 1`).
    #[arg(long, default_value_t = 1)]
    chains_per_target: usize,
    /// Path to file containing the 256-bit cluster node authentication token (or set `ZULUFS_NODE_AUTH_TOKEN`).
    #[arg(long)]
    node_token_file: Option<PathBuf>,
    /// Path to file containing the distinct 256-bit operator admin token (or set `ZULUFS_ADMIN_AUTH_TOKEN`).
    #[arg(long)]
    admin_token_file: Option<PathBuf>,
    /// Optional path to file containing the protected break-glass admin token required for `--force` drain
    /// (disabled by default unless provided or `ZULUFS_BREAK_GLASS_TOKEN` is set).
    #[arg(long)]
    break_glass_token_file: Option<PathBuf>,
    /// Require every StorageTarget to be pre-enrolled (`zulufs target enroll` or `--enrolled-targets`)
    /// before admission and automatic chain expansion (defaults to `true`).
    #[arg(long, default_value_t = true, action = clap::ArgAction::Set)]
    require_target_enrollment: bool,
    /// Comma-separated initial target enrollment specs (`TID@HID:RID=HOST:PORT,...`) committed on bootstrap.
    #[arg(long, value_delimiter = ',')]
    enrolled_targets: Vec<String>,
}

#[tokio::main]
async fn main() -> ExitCode {
    init_cli_tracing();
    let args = MetaCli::parse();

    let node_secret = match load_secret_token_from_file_or_env(
        args.node_token_file.as_deref(),
        "ZULUFS_NODE_AUTH_TOKEN",
        "cluster node (--node-token-file)",
    ) {
        Ok(s) => s,
        Err(e) => {
            eprintln!("zulufs-meta authentication configuration error: {e}");
            return ExitCode::FAILURE;
        }
    };
    let admin_secret = match load_secret_token_from_file_or_env(
        args.admin_token_file.as_deref(),
        "ZULUFS_ADMIN_AUTH_TOKEN",
        "operator admin (--admin-token-file)",
    ) {
        Ok(s) => s,
        Err(e) => {
            eprintln!("zulufs-meta authentication configuration error: {e}");
            return ExitCode::FAILURE;
        }
    };
    let break_glass_secret = match load_optional_secret_token_from_file_or_env(
        args.break_glass_token_file.as_deref(),
        "ZULUFS_BREAK_GLASS_TOKEN",
    ) {
        Ok(s) => s,
        Err(e) => {
            eprintln!("zulufs-meta break-glass token error: {e}");
            return ExitCode::FAILURE;
        }
    };
    let mut parsed_enrollments = Vec::with_capacity(args.enrolled_targets.len());
    for spec in &args.enrolled_targets {
        match parse_enrolled_target_spec(spec) {
            Ok(req) => parsed_enrollments.push(req),
            Err(e) => {
                eprintln!("zulufs-meta invalid --enrolled-targets entry: {e}");
                return ExitCode::FAILURE;
            }
        }
    }

    let kv = match RocksDbEngine::open(&args.data_dir, RocksDbConfig::default()) {
        Ok(db) => Arc::new(db),
        Err(e) => {
            eprintln!("zulufs-meta failed to open RocksDbEngine: {e}");
            return ExitCode::FAILURE;
        }
    };

    let mut cfg = MetaServerConfig {
        node_id: args.node_id,
        bind_addr: args.listen,
        auth: MetaAuthConfig {
            node_secret,
            admin_secret,
            break_glass_secret,
        },
        ..MetaServerConfig::default()
    };
    cfg.placement.chains_per_target = args.chains_per_target.max(1);
    cfg.placement.require_target_enrollment = args.require_target_enrollment;
    let server = match MetaServer::start(cfg, kv).await {
        Ok(s) => s,
        Err(e) => {
            eprintln!("zulufs-meta failed to start: {e}");
            return ExitCode::FAILURE;
        }
    };

    let mut cluster_eps = vec![server.endpoint().clone()];
    if args.bootstrap {
        let mut members = BTreeMap::new();
        if args.peers.is_empty() {
            members.insert(args.node_id, server.endpoint().clone());
        } else {
            for spec in &args.peers {
                let Some((id_str, addr)) = spec.split_once('=') else {
                    eprintln!("invalid --peers entry '{spec}', expected id=host:port");
                    server.shutdown().await;
                    return ExitCode::FAILURE;
                };
                let Ok(id) = id_str.parse::<u64>() else {
                    eprintln!("invalid peer node id '{id_str}'");
                    server.shutdown().await;
                    return ExitCode::FAILURE;
                };
                let ep = EndpointAddr::from(addr);
                if !cluster_eps.contains(&ep) {
                    cluster_eps.push(ep.clone());
                }
                members.insert(id, ep);
            }
        }
        if let Err(e) = server.initialize_cluster(members).await {
            eprintln!("zulufs-meta bootstrap failed: {e}");
            server.shutdown().await;
            return ExitCode::FAILURE;
        }
        // Wait for ANY NamespaceGroup leader election and ensure root `/` is bootstrapped
        // (locally if this node won, or routed via `RpcOpCode::NsBootstrapRoot` to the leader).
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
        let mut rooted = false;
        while std::time::Instant::now() < deadline {
            if server.namespace().is_leader() {
                if let Err(e) = server.namespace().bootstrap_root().await {
                    eprintln!("zulufs-meta root `/` bootstrap failed: {e}");
                    server.shutdown().await;
                    return ExitCode::FAILURE;
                }
                rooted = true;
                break;
            }
            let leader_addr = {
                let m = server.namespace().raft().metrics().borrow().clone();
                m.current_leader.and_then(|lid| {
                    m.membership_config
                        .membership()
                        .get_node(&lid)
                        .map(|n| EndpointAddr::from(n.addr.as_str()))
                })
            };
            if let Some(ep) = leader_addr {
                let tcp = zulufs_transport::TcpTransport::new();
                let hdr = zulufs_common::WireFrameHeader::new(
                    zulufs_common::RpcOpCode::NsBootstrapRoot as u16,
                    zulufs_common::WIRE_FLAG_MUTATING,
                    0,
                    zulufs_common::ChainEpoch(0),
                    zulufs_common::ChunkVersion::ZERO,
                    0,
                    0,
                );
                if tcp
                    .call_rpc_frame(
                        &ep,
                        hdr,
                        bytes::Bytes::new(),
                        std::time::Duration::from_secs(2),
                    )
                    .await
                    .is_ok()
                {
                    rooted = true;
                    break;
                }
            }
            tokio::time::sleep(std::time::Duration::from_millis(25)).await;
        }
        if !rooted {
            eprintln!("zulufs-meta timed out waiting to bootstrap root `/` directory");
            server.shutdown().await;
            return ExitCode::FAILURE;
        }
    }

    if !parsed_enrollments.is_empty() {
        let admin_auth = AdminRpcAuth {
            role: ControlAuthRole::OperatorAdmin,
            secret: admin_secret,
        };
        for req in parsed_enrollments {
            if let Err(e) = run_target_enroll_with_auth(cluster_eps.clone(), req, admin_auth).await
            {
                eprintln!("zulufs-meta initial target enrollment failed: {e}");
                server.shutdown().await;
                return ExitCode::FAILURE;
            }
        }
    }

    tracing::info!(
        node_id = args.node_id,
        endpoint = %server.endpoint(),
        "zulufs-meta daemon listening"
    );
    wait_for_shutdown_signal().await;
    server.shutdown().await;
    ExitCode::SUCCESS
}
