//! `zulufs-csi` Kubernetes CSI Controller / Node Plugin & manifest generator (`ADR-0005`, `ADR-0007`).

#[cfg(all(target_os = "linux", feature = "jemalloc"))]
#[global_allocator]
static GLOBAL_ALLOCATOR: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;

use std::path::PathBuf;
use std::process::ExitCode;
use std::sync::Arc;

use std::time::Duration;

use clap::{Parser, Subcommand};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::UnixListener;
use zulufs_cli::csi::{
    CreateVolumeReq, CsiControllerService, CsiNodeService, DeleteVolumeReq, NodePublishVolumeReq,
    NodeStageVolumeReq, NodeUnpublishVolumeReq, NodeUnstageVolumeReq, render_kubernetes_manifests,
};
use zulufs_cli::init_cli_tracing;
use zulufs_client::{ZulufsClient, ZulufsClientConfig};
use zulufs_fuse::{UsrbioBridgeConfig, UsrbioClientBridge};
use zulufs_transport::EndpointAddr;
use zulufs_usrbio::{UsrbioBackend, UsrbioDaemon, UsrbioDaemonConfig};

#[derive(Debug, Parser)]
#[command(name = "zulufs-csi", about = "ZuluFS Kubernetes CSI Driver")]
struct CsiCli {
    #[command(subcommand)]
    command: CsiCommand,
}

#[derive(Debug, Subcommand)]
enum CsiCommand {
    /// Render Kubernetes CSIDriver, StorageClass, Controller StatefulSet, and Node DaemonSet YAML.
    RenderManifests {
        #[arg(long, default_value = "zulufs-system")]
        namespace: String,
        #[arg(long, default_value = "ghcr.io/wayslog/zulufs:latest")]
        image: String,
        #[arg(long, default_value = "zulufs-meta-0.zulufs-meta:7001")]
        meta_endpoints: String,
    },
    /// Run CSI Controller JSON-RPC service over a UNIX domain socket.
    Controller {
        #[arg(long, value_delimiter = ',', required = true)]
        meta_endpoints: Vec<String>,
        #[arg(long)]
        endpoint: PathBuf,
        #[arg(long, default_value = "csi_volumes")]
        volumes_root: String,
    },
    /// Run CSI Node JSON-RPC service over a UNIX domain socket backed by a shared USRBIO daemon.
    Node {
        #[arg(long)]
        node_id: String,
        #[arg(long, value_delimiter = ',', required = true)]
        meta_endpoints: Vec<String>,
        #[arg(long)]
        endpoint: PathBuf,
        #[arg(long, default_value = "/var/run/zulufs/csi-usrbio.sock")]
        usrbio_sock: PathBuf,
    },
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
        } => {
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
            let svc = Arc::new(CsiControllerService::new(client, volumes_root));
            if let Some(parent) = endpoint.parent() {
                let _ = std::fs::create_dir_all(parent);
            }
            let _ = std::fs::remove_file(&endpoint);
            let listener = match UnixListener::bind(&endpoint) {
                Ok(l) => l,
                Err(e) => {
                    eprintln!("zulufs-csi failed to bind {}: {e}", endpoint.display());
                    return ExitCode::FAILURE;
                }
            };
            loop {
                tokio::select! {
                    _ = tokio::signal::ctrl_c() => break,
                    res = listener.accept() => match res {
                        Ok((stream, _)) => {
                            let s = Arc::clone(&svc);
                            tokio::spawn(async move {
                                let (r, mut w) = stream.into_split();
                                let mut reader = BufReader::new(r);
                                let mut line = String::new();
                                if reader.read_line(&mut line).await.unwrap_or(0) > 0 {
                                    let reply = handle_controller_json(&s, line.trim()).await;
                                    let _ = w.write_all(reply.as_bytes()).await;
                                    let _ = w.write_all(b"\n").await;
                                }
                            });
                        }
                        Err(err) => {
                            tracing::warn!(error = %err, "zulufs-csi controller accept failed");
                            tokio::time::sleep(Duration::from_millis(10)).await;
                        }
                    }
                }
            }
            let _ = std::fs::remove_file(&endpoint);
            ExitCode::SUCCESS
        }
        CsiCommand::Node {
            node_id,
            meta_endpoints,
            endpoint,
            usrbio_sock,
        } => {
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
            let bridge =
                UsrbioClientBridge::new(Arc::clone(&client), UsrbioBridgeConfig::default());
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
            let svc = Arc::new(CsiNodeService::new(node_id, Arc::clone(&daemon)));
            if let Some(parent) = endpoint.parent() {
                let _ = std::fs::create_dir_all(parent);
            }
            let _ = std::fs::remove_file(&endpoint);
            let listener = match UnixListener::bind(&endpoint) {
                Ok(l) => l,
                Err(e) => {
                    eprintln!("zulufs-csi node failed to bind {}: {e}", endpoint.display());
                    daemon.shutdown().await;
                    client.shutdown();
                    return ExitCode::FAILURE;
                }
            };
            loop {
                tokio::select! {
                    _ = tokio::signal::ctrl_c() => break,
                    res = listener.accept() => match res {
                        Ok((stream, _)) => {
                            let s = Arc::clone(&svc);
                            tokio::spawn(async move {
                                let (r, mut w) = stream.into_split();
                                let mut reader = BufReader::new(r);
                                let mut line = String::new();
                                if reader.read_line(&mut line).await.unwrap_or(0) > 0 {
                                    let reply = handle_node_json(&s, line.trim());
                                    let _ = w.write_all(reply.as_bytes()).await;
                                    let _ = w.write_all(b"\n").await;
                                }
                            });
                        }
                        Err(err) => {
                            tracing::warn!(error = %err, "zulufs-csi node accept failed");
                            tokio::time::sleep(Duration::from_millis(10)).await;
                        }
                    }
                }
            }
            let _ = std::fs::remove_file(&endpoint);
            daemon.shutdown().await;
            client.shutdown();
            ExitCode::SUCCESS
        }
    }
}

fn handle_node_json(svc: &CsiNodeService, line: &str) -> String {
    let Ok(val) = serde_json::from_str::<serde_json::Value>(line) else {
        return r#"{"ok":false,"error":"invalid json"}"#.into();
    };
    let method = val.get("method").and_then(|v| v.as_str()).unwrap_or("");
    match method {
        "NodeStageVolume" => {
            match serde_json::from_value::<NodeStageVolumeReq>(val["params"].clone()) {
                Ok(req) => match svc.node_stage_volume(req) {
                    Ok(()) => r#"{"ok":true}"#.into(),
                    Err(e) => serde_json::json!({"ok": false, "error": e.to_string()}).to_string(),
                },
                Err(e) => serde_json::json!({"ok": false, "error": e.to_string()}).to_string(),
            }
        }
        "NodeUnstageVolume" => {
            match serde_json::from_value::<NodeUnstageVolumeReq>(val["params"].clone()) {
                Ok(req) => match svc.node_unstage_volume(req) {
                    Ok(()) => r#"{"ok":true}"#.into(),
                    Err(e) => serde_json::json!({"ok": false, "error": e.to_string()}).to_string(),
                },
                Err(e) => serde_json::json!({"ok": false, "error": e.to_string()}).to_string(),
            }
        }
        "NodePublishVolume" => {
            match serde_json::from_value::<NodePublishVolumeReq>(val["params"].clone()) {
                Ok(req) => match svc.node_publish_volume(req) {
                    Ok(rec) => serde_json::json!({"ok": true, "mount": rec}).to_string(),
                    Err(e) => serde_json::json!({"ok": false, "error": e.to_string()}).to_string(),
                },
                Err(e) => serde_json::json!({"ok": false, "error": e.to_string()}).to_string(),
            }
        }
        "NodeUnpublishVolume" => {
            match serde_json::from_value::<NodeUnpublishVolumeReq>(val["params"].clone()) {
                Ok(req) => match svc.node_unpublish_volume(req) {
                    Ok(()) => r#"{"ok":true}"#.into(),
                    Err(e) => serde_json::json!({"ok": false, "error": e.to_string()}).to_string(),
                },
                Err(e) => serde_json::json!({"ok": false, "error": e.to_string()}).to_string(),
            }
        }
        other => {
            serde_json::json!({"ok": false, "error": format!("unknown method {other}")}).to_string()
        }
    }
}

async fn handle_controller_json(svc: &CsiControllerService, line: &str) -> String {
    let Ok(val) = serde_json::from_str::<serde_json::Value>(line) else {
        return r#"{"ok":false,"error":"invalid json"}"#.into();
    };
    let method = val.get("method").and_then(|v| v.as_str()).unwrap_or("");
    match method {
        "CreateVolume" => match serde_json::from_value::<CreateVolumeReq>(val["params"].clone()) {
            Ok(req) => match svc.create_volume(req).await {
                Ok(info) => serde_json::json!({"ok": true, "volume": info}).to_string(),
                Err(e) => serde_json::json!({"ok": false, "error": e.to_string()}).to_string(),
            },
            Err(e) => serde_json::json!({"ok": false, "error": e.to_string()}).to_string(),
        },
        "DeleteVolume" => match serde_json::from_value::<DeleteVolumeReq>(val["params"].clone()) {
            Ok(req) => match svc.delete_volume(req).await {
                Ok(()) => r#"{"ok":true}"#.into(),
                Err(e) => serde_json::json!({"ok": false, "error": e.to_string()}).to_string(),
            },
            Err(e) => serde_json::json!({"ok": false, "error": e.to_string()}).to_string(),
        },
        "ControllerGetCapabilities" => {
            serde_json::json!({"ok": true, "capabilities": svc.capabilities()}).to_string()
        }
        other => {
            serde_json::json!({"ok": false, "error": format!("unknown method {other}")}).to_string()
        }
    }
}
