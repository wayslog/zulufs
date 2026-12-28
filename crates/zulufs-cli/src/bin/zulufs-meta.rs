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
use zulufs_cli::{init_cli_tracing, wait_for_shutdown_signal};
use zulufs_kv::{RocksDbConfig, RocksDbEngine};
use zulufs_meta::{MetaServer, MetaServerConfig};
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
}

#[tokio::main]
async fn main() -> ExitCode {
    init_cli_tracing();
    let args = MetaCli::parse();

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
        ..MetaServerConfig::default()
    };
    cfg.placement.chains_per_target = args.chains_per_target.max(1);
    let server = match MetaServer::start(cfg, kv).await {
        Ok(s) => s,
        Err(e) => {
            eprintln!("zulufs-meta failed to start: {e}");
            return ExitCode::FAILURE;
        }
    };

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
                members.insert(id, EndpointAddr::from(addr));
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

    tracing::info!(
        node_id = args.node_id,
        endpoint = %server.endpoint(),
        "zulufs-meta daemon listening"
    );
    wait_for_shutdown_signal().await;
    server.shutdown().await;
    ExitCode::SUCCESS
}
