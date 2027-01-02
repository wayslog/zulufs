//! `zulufs-meta` Multi-Raft metadata daemon hosting `PlacementGroup` (`gid = 0`) and/or
//! `1..N` `NamespaceGroup` shards (`gid = s + 1`) backed by RocksDB.

#[cfg(all(target_os = "linux", feature = "jemalloc"))]
#[global_allocator]
static GLOBAL_ALLOCATOR: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::process::ExitCode;
use std::sync::Arc;
use std::time::{Duration, Instant};

use clap::Parser;
use zulufs_cli::{
    AdminRpcAuth, init_cli_tracing, load_optional_secret_token_from_file_or_env,
    load_secret_token_from_file_or_env, parse_enrolled_target_spec, run_target_enroll_with_auth,
    wait_for_shutdown_signal,
};
use zulufs_common::{ControlAuthRole, HomeShardId, PlacementRegisterShardReq};
use zulufs_kv::{RocksDbConfig, RocksDbEngine};
use zulufs_meta::{MetaAuthConfig, MetaServer, MetaServerConfig, NamespaceConfig};
use zulufs_transport::EndpointAddr;

#[derive(Debug, Parser)]
#[command(
    name = "zulufs-meta",
    about = "ZuluFS embedded openraft Multi-Raft metadata daemon (PlacementGroup + NamespaceGroup shards)"
)]
struct MetaCli {
    /// Directory for RocksDB co-located column families (`g0_*`, `g{s+1}_*`).
    #[arg(long)]
    data_dir: PathBuf,
    /// Raft NodeId (`>= 1`).
    #[arg(long)]
    node_id: u64,
    /// Listen address (`host:port`) for Raft & Meta RPCs.
    #[arg(long, default_value = "127.0.0.1:9001")]
    listen: String,
    /// Cluster peer specs in `id=host:port` format for Raft groups hosted on this node.
    #[arg(long, value_delimiter = ',')]
    peers: Vec<String>,
    /// Comma-separated `Namespace Group` shard IDs hosted on this node (e.g. `0` or `1,2`).
    #[arg(long, value_delimiter = ',', default_values_t = vec![0u16])]
    shards: Vec<u16>,
    /// Seed endpoints (`host:port` or `id=host:port`) for `PlacementGroup` when hosted on a separate node set.
    #[arg(long, value_delimiter = ',')]
    placement_peers: Vec<String>,
    /// Disable local `PlacementGroup` hosting on dedicated `Namespace Group` shard nodes.
    #[arg(long, default_value_t = false)]
    no_placement: bool,
    /// Delayed `Trash Entry` retention window in hours (`0` = immediate reclamation).
    #[arg(long, default_value_t = 0)]
    trash_hours: u64,
    /// Automatic `Directory Partition` half-split dentry threshold (`ADR-0008`).
    #[arg(long, default_value_t = 65_536)]
    split_threshold: u64,
    /// Optional ready-marker file written once listener (and optional `--bootstrap`) completes.
    #[arg(long)]
    ready_file: Option<PathBuf>,
    /// Bootstrap Raft cluster membership (and root `/` directory when hosting shard `0`) on startup.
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

fn resolve_self_advertised_addr(raw_peers: &[String], self_node_id: u64) -> Option<String> {
    for spec in raw_peers {
        let trimmed = spec.trim();
        if let Some((lhs, rhs)) = trimmed.split_once('=')
            && let Ok(id) = lhs.trim().parse::<u64>()
            && id == self_node_id
        {
            let addr = rhs.trim();
            if !addr.is_empty() {
                return Some(addr.to_owned());
            }
        }
    }
    None
}

fn is_local_interface_addr(host_port: &str) -> bool {
    let Ok(sock_addr) = host_port.parse::<std::net::SocketAddr>() else {
        return false;
    };
    let ip = sock_addr.ip();
    if ip.is_unspecified() {
        return true;
    }
    std::net::TcpListener::bind((ip, 0)).is_ok()
}

fn parse_placement_seeds(
    raw_specs: &[String],
    self_node_id: u64,
    self_listen: &str,
    self_advertised: Option<&str>,
) -> (Vec<EndpointAddr>, bool) {
    parse_placement_seeds_with_probe(
        raw_specs,
        self_node_id,
        self_listen,
        self_advertised,
        is_local_interface_addr,
    )
}

fn parse_placement_seeds_with_probe(
    raw_specs: &[String],
    self_node_id: u64,
    self_listen: &str,
    self_advertised: Option<&str>,
    is_local_ip: impl Fn(&str) -> bool,
) -> (Vec<EndpointAddr>, bool) {
    let mut out = Vec::with_capacity(raw_specs.len());
    let mut includes_self = false;
    let wildcard_port = self_listen
        .strip_prefix("0.0.0.0:")
        .or_else(|| self_listen.strip_prefix("[::]:"));
    for spec in raw_specs {
        let trimmed = spec.trim();
        if trimmed.is_empty() {
            continue;
        }
        if let Some((lhs, rhs)) = trimmed.split_once('=')
            && let Ok(id) = lhs.trim().parse::<u64>()
        {
            let rhs = rhs.trim();
            if let Some(adv) = self_advertised {
                if rhs == adv || rhs == self_listen {
                    includes_self = true;
                }
            } else {
                let port_matches = wildcard_port
                    .is_some_and(|p| rhs.rsplit_once(':').is_some_and(|(_, rp)| rp == p));
                if rhs == self_listen || (port_matches && id == self_node_id && is_local_ip(rhs)) {
                    includes_self = true;
                }
            }
            out.push(EndpointAddr::from(rhs));
            continue;
        }
        if trimmed == self_listen
            || self_advertised == Some(trimmed)
            || (self_advertised.is_none()
                && wildcard_port
                    .is_some_and(|p| trimmed.rsplit_once(':').is_some_and(|(_, rp)| rp == p))
                && is_local_ip(trimmed))
        {
            includes_self = true;
        }
        out.push(EndpointAddr::from(trimmed));
    }
    (out, includes_self)
}

#[tokio::main]
async fn main() -> ExitCode {
    init_cli_tracing();
    let args = MetaCli::parse();

    if args.shards.is_empty() {
        eprintln!("zulufs-meta requires at least one --shards entry");
        return ExitCode::FAILURE;
    }
    let mut shard_ids: Vec<HomeShardId> = args.shards.iter().copied().map(HomeShardId).collect();
    shard_ids.sort_by_key(|s| s.0);
    shard_ids.dedup();

    let self_advertised = resolve_self_advertised_addr(&args.peers, args.node_id);
    let (placement_endpoints, placement_includes_self) = parse_placement_seeds(
        &args.placement_peers,
        args.node_id,
        &args.listen,
        self_advertised.as_deref(),
    );
    let host_placement = if args.no_placement {
        false
    } else if !placement_endpoints.is_empty() {
        placement_includes_self
    } else {
        true
    };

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

    let ns_cfg = NamespaceConfig {
        home_shard: shard_ids[0],
        split_threshold: args.split_threshold,
        trash_retention_ms: args.trash_hours.saturating_mul(3_600_000),
        ..NamespaceConfig::default()
    };
    let mut cfg = MetaServerConfig {
        node_id: args.node_id,
        bind_addr: args.listen,
        namespace: ns_cfg,
        shards: shard_ids.clone(),
        host_placement,
        placement_endpoints,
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
            let boot_ep = self_advertised
                .as_deref()
                .map(EndpointAddr::from)
                .unwrap_or_else(|| server.endpoint().clone());
            members.insert(args.node_id, boot_ep);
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
        let member_eps: Vec<String> = members.values().map(|e| e.as_str().to_owned()).collect();
        if let Err(e) = server.initialize_cluster(members).await {
            eprintln!("zulufs-meta bootstrap failed: {e}");
            server.shutdown().await;
            return ExitCode::FAILURE;
        }

        // If this node set hosts `HomeShardId(0)`, ensure root `/` is bootstrapped on Shard 0.
        if let Some(root_ns) = server.namespace_shard(HomeShardId(0)) {
            let deadline = Instant::now() + Duration::from_secs(8);
            let mut rooted = false;
            let bootstrap_tcp = zulufs_transport::TcpTransport::new();
            while Instant::now() < deadline {
                if root_ns.is_leader() {
                    if let Err(e) = root_ns.bootstrap_root().await {
                        eprintln!("zulufs-meta root `/` bootstrap failed: {e}");
                        server.shutdown().await;
                        return ExitCode::FAILURE;
                    }
                    rooted = true;
                    break;
                }
                let leader_addr = {
                    let m = root_ns.raft().metrics().borrow().clone();
                    m.current_leader.and_then(|lid| {
                        m.membership_config
                            .membership()
                            .get_node(&lid)
                            .map(|n| EndpointAddr::from(n.addr.as_str()))
                    })
                };
                if let Some(ep) = leader_addr {
                    let hdr = zulufs_common::WireFrameHeader::new(
                        zulufs_common::RpcOpCode::NsBootstrapRoot as u16,
                        zulufs_common::WIRE_FLAG_MUTATING,
                        0,
                        zulufs_common::ChainEpoch(0),
                        zulufs_common::ChunkVersion::ZERO,
                        0,
                        0,
                    )
                    .with_target_shard(HomeShardId(0));
                    if bootstrap_tcp
                        .call_rpc_frame(&ep, hdr, bytes::Bytes::new(), Duration::from_secs(2))
                        .await
                        .is_ok()
                    {
                        rooted = true;
                        break;
                    }
                }
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
            if !rooted {
                eprintln!("zulufs-meta timed out waiting to bootstrap root `/` directory");
                server.shutdown().await;
                return ExitCode::FAILURE;
            }
        }

        // Wait for shard quorum election across all hosted `Namespace Group` shards and confirm
        // shard registration with `PlacementGroup` before publishing `--ready-file`.
        let reg_deadline = Instant::now() + Duration::from_secs(8);
        if server.placement().hosts_placement() {
            while Instant::now() < reg_deadline {
                if server
                    .placement()
                    .raft()
                    .metrics()
                    .borrow()
                    .current_leader
                    .is_some()
                {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
            if server
                .placement()
                .raft()
                .metrics()
                .borrow()
                .current_leader
                .is_none()
            {
                eprintln!(
                    "zulufs-meta timed out waiting for PlacementGroup leader election before readiness"
                );
                server.shutdown().await;
                return ExitCode::FAILURE;
            }
        }
        for &sh in &shard_ids {
            if let Some(ns) = server.namespace_shard(sh) {
                while Instant::now() < reg_deadline {
                    if ns.raft().metrics().borrow().current_leader.is_some() {
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(25)).await;
                }
                if ns.raft().metrics().borrow().current_leader.is_none() {
                    eprintln!(
                        "zulufs-meta timed out waiting for NamespaceGroup shard {sh:?} leader election before readiness"
                    );
                    server.shutdown().await;
                    return ExitCode::FAILURE;
                }
            }
            if let Err(e) = server
                .placement()
                .register_shard_anywhere(
                    PlacementRegisterShardReq {
                        shard_id: sh,
                        endpoints: member_eps.clone(),
                    },
                    40,
                )
                .await
            {
                eprintln!(
                    "zulufs-meta failed to register NamespaceGroup shard {sh:?} with PlacementGroup: {e}"
                );
                server.shutdown().await;
                return ExitCode::FAILURE;
            }
        }
    }

    if let Some(ref ready_path) = args.ready_file {
        let content = format!("{}\n", server.endpoint().as_str());
        if let Err(e) = write_ready_file_atomic(ready_path, content.as_bytes()) {
            eprintln!(
                "zulufs-meta failed to write --ready-file {:?}: {e}",
                ready_path
            );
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
        shards = ?shard_ids,
        host_placement,
        trash_hours = args.trash_hours,
        split_threshold = args.split_threshold,
        "zulufs-meta daemon listening"
    );
    wait_for_shutdown_signal().await;
    server.shutdown().await;
    ExitCode::SUCCESS
}

fn write_ready_file_atomic(ready_path: &std::path::Path, content: &[u8]) -> std::io::Result<()> {
    use std::io::Write;

    let parent = match ready_path.parent() {
        Some(p) if !p.as_os_str().is_empty() => {
            std::fs::create_dir_all(p)?;
            p
        }
        _ => std::path::Path::new("."),
    };
    let mut tmp = tempfile::Builder::new()
        .prefix(".zulufs-ready.")
        .suffix(".tmp")
        .tempfile_in(parent)?;
    tmp.write_all(content)?;
    tmp.flush()?;
    tmp.as_file().sync_all()?;
    tmp.persist(ready_path).map_err(|e| e.error)?;
    if let Ok(dir) = std::fs::File::open(parent) {
        let _ = dir.sync_all();
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ready_file_atomic_write_refuses_preexisting_symlinks() {
        let dir = tempfile::tempdir().unwrap();
        let victim = dir.path().join("victim.txt");
        std::fs::write(&victim, b"PROTECTED").unwrap();

        let ready = dir.path().join("meta.ready");
        let predictable_tmp = dir
            .path()
            .join(format!(".meta.ready.{}.tmp", std::process::id()));
        #[cfg(unix)]
        {
            std::os::unix::fs::symlink(&victim, &predictable_tmp).unwrap();
            std::os::unix::fs::symlink(&victim, &ready).unwrap();
        }
        write_ready_file_atomic(&ready, b"127.0.0.1:9001\n").unwrap();
        assert_eq!(std::fs::read(&victim).unwrap(), b"PROTECTED");
        assert_eq!(std::fs::read(&ready).unwrap(), b"127.0.0.1:9001\n");
    }

    #[test]
    fn wildcard_listen_with_disjoint_node_set_peers_never_falsely_hosts_placement() {
        let peers_b = vec![
            "1=10.0.0.4:9001".to_owned(),
            "2=10.0.0.5:9001".to_owned(),
            "3=10.0.0.6:9001".to_owned(),
        ];
        let placement_a = vec![
            "1=10.0.0.1:9001".to_owned(),
            "2=10.0.0.2:9001".to_owned(),
            "3=10.0.0.3:9001".to_owned(),
        ];
        let adv_b = resolve_self_advertised_addr(&peers_b, 1);
        assert_eq!(adv_b.as_deref(), Some("10.0.0.4:9001"));
        let (eps, includes_self_b) =
            parse_placement_seeds(&placement_a, 1, "0.0.0.0:9001", adv_b.as_deref());
        assert_eq!(eps.len(), 3);
        assert!(
            !includes_self_b,
            "Node Set B binding 0.0.0.0:9001 with --node-id 1 and --peers 1=10.0.0.4:9001 must NOT self-match 1=10.0.0.1:9001"
        );

        let adv_a = resolve_self_advertised_addr(&placement_a, 1);
        let (_eps_a, includes_self_a) =
            parse_placement_seeds(&placement_a, 1, "0.0.0.0:9001", adv_a.as_deref());
        assert!(
            includes_self_a,
            "Node Set A binding 0.0.0.0:9001 with --peers 1=10.0.0.1:9001 must self-match 1=10.0.0.1:9001"
        );

        let bare_placement_a = vec!["10.0.0.1:9001".to_owned(), "10.0.0.2:9001".to_owned()];
        let (_eps_bare, includes_self_bare_a) =
            parse_placement_seeds(&bare_placement_a, 1, "0.0.0.0:9001", adv_a.as_deref());
        assert!(includes_self_bare_a);
        let (_eps_bare_b, includes_self_bare_b) =
            parse_placement_seeds(&bare_placement_a, 1, "0.0.0.0:9001", adv_b.as_deref());
        assert!(!includes_self_bare_b);

        // Even when a dedicated-shard follower omits `--peers` (`self_advertised == None`) and
        // binds `0.0.0.0:9001` with overlapping `--node-id 2`, local-interface IP probing prevents
        // `10.0.0.5` from falsely matching `2=10.0.0.2:9001` while `10.0.0.2` self-matches!
        let (_eps_f_b, follower_b_matches) =
            parse_placement_seeds_with_probe(&placement_a, 2, "0.0.0.0:9001", None, |addr| {
                addr.starts_with("10.0.0.5:")
            });
        assert!(
            !follower_b_matches,
            "dedicated shard follower on 10.0.0.5 without --peers must NOT match 2=10.0.0.2:9001"
        );
        let (_eps_f_a, follower_a_matches) =
            parse_placement_seeds_with_probe(&placement_a, 2, "0.0.0.0:9001", None, |addr| {
                addr.starts_with("10.0.0.2:")
            });
        assert!(
            follower_a_matches,
            "PlacementGroup follower on 10.0.0.2 without --peers must still self-match 2=10.0.0.2:9001"
        );
    }
}
