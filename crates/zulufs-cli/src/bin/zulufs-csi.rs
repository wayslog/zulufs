//! `zulufs-csi` Kubernetes CSI v1 Protobuf gRPC Controller / Node Plugin & manifest generator
//! (`ADR-0005`, `ADR-0007`).

#[cfg(all(target_os = "linux", feature = "jemalloc"))]
#[global_allocator]
static GLOBAL_ALLOCATOR: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;

use std::path::PathBuf;
use std::process::ExitCode;
use std::sync::Arc;

use clap::{Parser, Subcommand};
use zulufs_cli::csi::{
    CsiControllerService, CsiNodeConfig, CsiNodeService, MountControlClient,
    normalize_unix_endpoint, render_kubernetes_manifests, serve_controller_unix, serve_node_unix,
    validate_volumes_root,
};
use zulufs_cli::init_cli_tracing;
use zulufs_client::{ZulufsClient, ZulufsClientConfig};
use zulufs_fuse::{UsrbioBridgeConfig, UsrbioClientBridge};
use zulufs_transport::EndpointAddr;
use zulufs_usrbio::{UsrbioBackend, UsrbioDaemon, UsrbioDaemonConfig};

#[derive(Debug, Parser)]
#[command(name = "zulufs-csi", about = "ZuluFS Kubernetes CSI v1 Driver")]
struct CsiCli {
    #[command(subcommand)]
    command: CsiCommand,
}

#[derive(Debug, Subcommand)]
enum CsiCommand {
    /// Render Kubernetes CSIDriver, StorageClass, RBAC, Controller StatefulSet, and Node DaemonSet YAML.
    RenderManifests {
        #[arg(long, default_value = "zulufs-system")]
        namespace: String,
        #[arg(long, default_value = "ghcr.io/wayslog/zulufs:latest")]
        image: String,
        #[arg(long, default_value = "zulufs-meta-0.zulufs-meta:7001")]
        meta_endpoints: String,
    },
    /// Run CSI v1 Identity + Controller Protobuf gRPC service over a UNIX domain socket.
    Controller {
        #[arg(long, value_delimiter = ',', required = true)]
        meta_endpoints: Vec<String>,
        /// UNIX domain socket path (accepts `/csi/csi.sock` or `unix:///csi/csi.sock`).
        #[arg(long)]
        endpoint: String,
        #[arg(long, default_value = "csi_volumes")]
        volumes_root: String,
        /// Optional path to operator admin token file (or set `ZULUFS_ADMIN_AUTH_TOKEN`).
        #[arg(long)]
        admin_token_file: Option<PathBuf>,
    },
    /// Run CSI v1 Identity + Node Protobuf gRPC service over a UNIX domain socket backed by a
    /// node-shared Mount Daemon FUSE mountpoint and USRBIO daemon.
    Node {
        #[arg(long)]
        node_id: String,
        /// Comma-separated metadata endpoints (required only when `--mount-ctl-sock` is omitted).
        #[arg(long, value_delimiter = ',')]
        meta_endpoints: Vec<String>,
        /// UNIX domain socket path (accepts `/csi/csi.sock` or `unix:///csi/csi.sock`).
        #[arg(long)]
        endpoint: String,
        /// Control socket exposed by co-hosted `zulufs-mount --csi-ctl-sock`. When set, per-Pod
        /// bound USRBIO listeners are registered on `zulufs-mount`'s single `UsrbioDaemon` without
        /// booting a second `ZulufsClient`/`UsrbioDaemon`.
        #[arg(long)]
        mount_ctl_sock: Option<PathBuf>,
        /// Fallback primary USRBIO socket path (used only when `--mount-ctl-sock` is omitted).
        #[arg(long, default_value = "/var/run/zulufs/csi-usrbio.sock")]
        usrbio_sock: PathBuf,
        /// Shared Mount Daemon FUSE mountpoint on the worker node whose subpaths are bind-mounted into Pods.
        #[arg(long, default_value = "/var/lib/zulufs/mnt")]
        fuse_mountpoint: PathBuf,
        /// Host-local directory for short per-Pod bound USRBIO sockets bind-mounted onto `<target_path>/usrbio.sock`.
        #[arg(long, default_value = "/var/run/zulufs/pods")]
        pod_socket_dir: PathBuf,
    },
}

async fn shutdown_signal() {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{SignalKind, signal};
        let mut sigterm = signal(SignalKind::terminate()).ok();
        tokio::select! {
            _ = tokio::signal::ctrl_c() => {}
            _ = async {
                if let Some(ref mut s) = sigterm {
                    let _ = s.recv().await;
                } else {
                    std::future::pending::<()>().await;
                }
            } => {}
        }
    }
    #[cfg(not(unix))]
    {
        let _ = tokio::signal::ctrl_c().await;
    }
}

#[tokio::main]
async fn main() -> ExitCode {
    init_cli_tracing();
    let cli = CsiCli::parse();
    match cli.command {
        CsiCommand::RenderManifests {
            namespace,
            image,
            meta_endpoints,
        } => {
            print!(
                "{}",
                render_kubernetes_manifests(&namespace, &image, &meta_endpoints)
            );
            ExitCode::SUCCESS
        }
        CsiCommand::Controller {
            meta_endpoints,
            endpoint,
            volumes_root,
            admin_token_file,
        } => {
            if let Err(e) = validate_volumes_root(&volumes_root) {
                eprintln!("error: {e}");
                return ExitCode::FAILURE;
            }
            let admin_auth = if admin_token_file.is_some()
                || std::env::var_os("ZULUFS_ADMIN_AUTH_TOKEN").is_some()
            {
                match zulufs_cli::AdminRpcAuth::resolve_for_cli(
                    admin_token_file.as_deref(),
                    None,
                    false,
                ) {
                    Ok(auth) => Some(auth),
                    Err(e) => {
                        eprintln!("zulufs-csi controller admin auth error: {e}");
                        return ExitCode::FAILURE;
                    }
                }
            } else {
                None
            };
            let eps = meta_endpoints
                .iter()
                .map(|s| EndpointAddr::from(s.as_str()))
                .collect();
            let client = match ZulufsClient::connect(ZulufsClientConfig::new(eps)).await {
                Ok(c) => c,
                Err(e) => {
                    eprintln!("zulufs-csi controller connect failed: {e}");
                    return ExitCode::FAILURE;
                }
            };
            let svc = match CsiControllerService::try_new(Arc::clone(&client), volumes_root) {
                Ok(s) => {
                    let s = match admin_auth {
                        Some(auth) => s.with_admin_auth(auth),
                        None => s,
                    };
                    Arc::new(s)
                }
                Err(e) => {
                    eprintln!("error: {e}");
                    client.shutdown();
                    return ExitCode::FAILURE;
                }
            };
            let sock_path = normalize_unix_endpoint(&endpoint);
            let res = serve_controller_unix(&sock_path, svc, shutdown_signal()).await;
            client.shutdown();
            match res {
                Ok(()) => ExitCode::SUCCESS,
                Err(e) => {
                    eprintln!("zulufs-csi controller serve failed: {e}");
                    ExitCode::FAILURE
                }
            }
        }
        CsiCommand::Node {
            node_id,
            meta_endpoints,
            endpoint,
            mount_ctl_sock,
            usrbio_sock,
            fuse_mountpoint,
            pod_socket_dir,
        } => {
            if node_id.trim().is_empty() {
                eprintln!("error: --node-id must not be empty");
                return ExitCode::FAILURE;
            }
            let node_cfg = CsiNodeConfig {
                node_id,
                shared_fuse_mountpoint: fuse_mountpoint.clone(),
                pod_socket_dir,
            };
            let sock_path = normalize_unix_endpoint(&endpoint);

            if let Some(ctl_sock) = mount_ctl_sock {
                let registrar = Arc::new(MountControlClient::new(ctl_sock));
                let svc = Arc::new(CsiNodeService::new_with_registrar(node_cfg, registrar));
                let res = serve_node_unix(&sock_path, svc, shutdown_signal()).await;
                return match res {
                    Ok(()) => ExitCode::SUCCESS,
                    Err(e) => {
                        eprintln!("zulufs-csi node serve failed: {e}");
                        ExitCode::FAILURE
                    }
                };
            }

            if meta_endpoints.is_empty() {
                eprintln!(
                    "error: --meta-endpoints is required when --mount-ctl-sock is not provided"
                );
                return ExitCode::FAILURE;
            }
            let eps = meta_endpoints
                .iter()
                .map(|s| EndpointAddr::from(s.as_str()))
                .collect();
            let client = match ZulufsClient::connect(ZulufsClientConfig::new(eps)).await {
                Ok(c) => c,
                Err(e) => {
                    eprintln!("zulufs-csi node connect failed: {e}");
                    return ExitCode::FAILURE;
                }
            };
            let canonical_fuse_mp = fuse_mountpoint
                .canonicalize()
                .unwrap_or_else(|_| fuse_mountpoint.clone());
            let bridge = UsrbioClientBridge::new(
                Arc::clone(&client),
                UsrbioBridgeConfig {
                    mountpoint: Some(canonical_fuse_mp),
                    ..UsrbioBridgeConfig::default()
                },
            );
            let daemon = match UsrbioDaemon::start(
                UsrbioDaemonConfig::new(usrbio_sock),
                Arc::clone(&bridge) as Arc<dyn UsrbioBackend>,
                Arc::clone(client.router().transport()),
            )
            .await
            {
                Ok(d) => d,
                Err(e) => {
                    eprintln!("zulufs-csi node USRBIO daemon start failed: {e}");
                    client.shutdown();
                    return ExitCode::FAILURE;
                }
            };
            let svc = Arc::new(CsiNodeService::new_with_platform_mounter(
                node_cfg,
                Arc::clone(&daemon),
            ));
            let res = serve_node_unix(&sock_path, svc, shutdown_signal()).await;
            daemon.shutdown().await;
            client.shutdown();
            match res {
                Ok(()) => ExitCode::SUCCESS,
                Err(e) => {
                    eprintln!("zulufs-csi node serve failed: {e}");
                    ExitCode::FAILURE
                }
            }
        }
    }
}
