//! Cluster-wide topology status, non-destructive `Target Drain` (`drain` / `undrain` /
//! `drain-status`), on-demand target `BackgroundScrubber` execution, `4-Gate` `TryPivotRebuild`,
//! `libc::statvfs` physical filesystem capacity probing, and `SIGINT`/`SIGTERM` signal waiting.

use std::fmt::Write as _;
use std::path::Path;
use std::time::{Duration, Instant};

use serde::Serialize;
use serde::de::DeserializeOwned;
use zulufs_common::{
    CHUNK_SIZE_BYTES, CancelTargetDrainReq, ChainEpoch, ChunkVersion, GetChainTableReq,
    GetChainTableResp, GetClusterStatusReq, GetClusterStatusResp, GetDrainStatusReq, Result,
    RpcOpCode, StartTargetDrainReq, StorageTriggerScrubReq, StorageTriggerScrubResp,
    TargetDrainPhase, TargetDrainStatusResp, TargetId, TryPivotRebuildReq, TryPivotRebuildResp,
    WIRE_FLAG_MUTATING, WireFrameHeader, ZulufsError,
};
use zulufs_storage::{DEFAULT_DRIVE_BYTES, StorageTargetConfig};
use zulufs_transport::{DualModeConfig, DualModeTransport, EndpointAddr, TcpTransport};

/// Probes total physical filesystem capacity (`f_blocks * f_frsize`) at `path` (or its nearest
/// existing ancestor) via `libc::statvfs`, falling back to [`DEFAULT_DRIVE_BYTES`] if unavailable.
pub fn probe_filesystem_total_bytes(path: &Path) -> Result<u64> {
    #[cfg(unix)]
    {
        use std::ffi::CString;
        use std::os::unix::ffi::OsStrExt;

        let mut probe = path;
        while !probe.exists() {
            match probe.parent() {
                Some(parent) if !parent.as_os_str().is_empty() => probe = parent,
                _ => {
                    probe = Path::new(".");
                    break;
                }
            }
        }
        let c_path = CString::new(probe.as_os_str().as_bytes())
            .map_err(|e| ZulufsError::InvalidArgument(format!("invalid path for statvfs: {e}")))?;
        let mut stat: libc::statvfs = {
            // SAFETY: `libc::statvfs` is a plain C POD struct valid when zero-initialized.
            unsafe { std::mem::zeroed() }
        };
        // SAFETY: `c_path` is a valid NUL-terminated C string and `&mut stat` points to writable
        // stack storage of exact `libc::statvfs` layout.
        let rc = unsafe { libc::statvfs(c_path.as_ptr(), &mut stat) };
        if rc == 0 {
            let block_size = if stat.f_frsize > 0 {
                u128::from(stat.f_frsize)
            } else {
                u128::from(stat.f_bsize)
            };
            let total = u128::from(stat.f_blocks).saturating_mul(block_size);
            if total > 0 {
                return Ok(total.min(u128::from(u64::MAX)) as u64);
            }
        }
    }
    #[cfg(not(unix))]
    {
        let _ = path;
    }
    Ok(DEFAULT_DRIVE_BYTES)
}

/// Applies `drive_bytes` to `cfg`, preserving production `8 GiB` XFS headroom and `16`-slab CoW
/// reserves on full-sized NVMe drives while scaling headroom proportionally on small container or
/// `tmpfs` filesystems so `max_durable_slabs_per_slice` and new-chunk capacity remain positive.
pub fn apply_drive_capacity_to_config(
    cfg: &mut StorageTargetConfig,
    drive_bytes: u64,
) -> Result<()> {
    let min_viable =
        u64::from(cfg.virtual_slices.max(1)) * (CHUNK_SIZE_BYTES as u64) + 32 * 1024 * 1024;
    if drive_bytes < min_viable {
        return Err(ZulufsError::InvalidArgument(format!(
            "drive capacity {drive_bytes} B is smaller than minimum viable {} B for V={} virtual slices",
            min_viable, cfg.virtual_slices
        )));
    }
    cfg.total_drive_bytes = drive_bytes;
    if cfg.xfs_headroom_min_bytes >= drive_bytes / 2 {
        cfg.xfs_headroom_min_bytes = (drive_bytes / 20).max(16 * 1024 * 1024);
    }
    let max_slabs = cfg.max_durable_slabs_per_slice();
    if max_slabs == 0 {
        return Err(ZulufsError::InvalidArgument(format!(
            "drive capacity {drive_bytes} B leaves 0 durable 64 MiB slabs per slice"
        )));
    }
    if cfg.min_cow_reserve_slabs_per_slice >= max_slabs {
        cfg.min_cow_reserve_slabs_per_slice = (max_slabs / 4).max(1).min(max_slabs - 1);
    }
    Ok(())
}

/// Waits for either `SIGINT` (`Ctrl+C`) or `SIGTERM` (on Unix) to trigger graceful daemon shutdown.
pub async fn wait_for_shutdown_signal() {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{SignalKind, signal};
        match signal(SignalKind::terminate()) {
            Ok(mut sigterm) => {
                tokio::select! {
                    _ = tokio::signal::ctrl_c() => {}
                    _ = sigterm.recv() => {}
                }
            }
            Err(_) => {
                let _ = tokio::signal::ctrl_c().await;
            }
        }
    }
    #[cfg(not(unix))]
    {
        let _ = tokio::signal::ctrl_c().await;
    }
}

async fn call_placement_leader<Req: Serialize, Resp: DeserializeOwned>(
    meta_endpoints: &[EndpointAddr],
    op: RpcOpCode,
    mutating: bool,
    req: &Req,
) -> Result<Resp> {
    if meta_endpoints.is_empty() {
        return Err(ZulufsError::InvalidArgument(
            "at least one --meta endpoint is required".into(),
        ));
    }
    let transport = DualModeTransport::tcp_only(
        TcpTransport::new(),
        DualModeConfig {
            tcp_rpc_timeout: Duration::from_secs(5),
            ..DualModeConfig::default()
        },
    );
    let payload = zulufs_common::encode_compact_bytes(req)?;
    let mut candidates: Vec<EndpointAddr> = meta_endpoints.to_vec();
    let flags = if mutating { WIRE_FLAG_MUTATING } else { 0 };
    let mut last_err = ZulufsError::TransportClosed("no reachable PlacementGroup leader".into());

    for round in 0..20 {
        let mut retry_immediately = false;
        for ep in candidates.clone() {
            let hdr = WireFrameHeader::new(
                op as u16,
                flags,
                transport.tcp().next_request_id(),
                ChainEpoch(0),
                ChunkVersion::ZERO,
                0,
                0,
            );
            match transport.call_rpc(&ep, hdr, payload.clone()).await {
                Ok(raw) => {
                    return zulufs_common::decode_compact(&raw);
                }
                Err(ZulufsError::NotLeader {
                    leader_addr: Some(addr),
                    ..
                }) => {
                    let lep = EndpointAddr::from(addr.as_str());
                    let moved = lep != ep;
                    if let Some(pos) = candidates.iter().position(|c| c == &lep) {
                        candidates.remove(pos);
                    }
                    candidates.insert(0, lep);
                    if moved && round < 3 {
                        retry_immediately = true;
                    }
                    last_err = ZulufsError::NotLeader {
                        group_id: 0,
                        leader_id: None,
                        leader_addr: Some(addr),
                    };
                    break;
                }
                Err(e @ ZulufsError::NotLeader { .. })
                | Err(e @ ZulufsError::TransportClosed(_))
                | Err(e @ ZulufsError::Io(_)) => {
                    last_err = e;
                }
                Err(other) => return Err(other),
            }
        }
        if !retry_immediately {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }
    Err(last_err)
}

/// Queries cluster-wide topology, target 5-state health, chain healing, and `AllocView` status.
pub async fn run_cluster_status(meta_endpoints: Vec<EndpointAddr>) -> Result<GetClusterStatusResp> {
    call_placement_leader(
        &meta_endpoints,
        RpcOpCode::PlacementGetClusterStatus,
        false,
        &GetClusterStatusReq {},
    )
    .await
}

/// Starts a preflight-checked non-destructive `Target Drain` (or `--force` immediate eviction),
/// optionally polling until `TargetDrainPhase::Completed` when `wait == true`.
pub async fn run_target_drain(
    meta_endpoints: Vec<EndpointAddr>,
    target_id: TargetId,
    force: bool,
    wait: bool,
    timeout: Duration,
) -> Result<TargetDrainStatusResp> {
    let mut status: TargetDrainStatusResp = call_placement_leader(
        &meta_endpoints,
        RpcOpCode::PlacementStartTargetDrain,
        true,
        &StartTargetDrainReq { target_id, force },
    )
    .await?;

    if !wait || status.phase == TargetDrainPhase::Completed {
        return Ok(status);
    }

    let deadline = Instant::now() + timeout;
    while Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(150)).await;
        status = call_placement_leader(
            &meta_endpoints,
            RpcOpCode::PlacementGetDrainStatus,
            false,
            &GetDrainStatusReq { target_id },
        )
        .await?;
        if status.phase == TargetDrainPhase::Completed {
            return Ok(status);
        }
        if status.phase == TargetDrainPhase::NotDraining {
            return Err(ZulufsError::InvalidArgument(format!(
                "drain on {target_id:?} was cancelled while waiting"
            )));
        }
    }
    Err(ZulufsError::Busy(format!(
        "timed out after {:.1}s waiting for {target_id:?} drain to complete ({} chains remaining)",
        timeout.as_secs_f64(),
        status.remaining_chains.len()
    )))
}

/// Cancels an active `Target Drain` (`undrain`) and restores `AllocView` allocation weights.
pub async fn run_target_undrain(
    meta_endpoints: Vec<EndpointAddr>,
    target_id: TargetId,
) -> Result<TargetDrainStatusResp> {
    call_placement_leader(
        &meta_endpoints,
        RpcOpCode::PlacementCancelTargetDrain,
        true,
        &CancelTargetDrainReq { target_id },
    )
    .await
}

/// Queries live `Target Drain` status for `target_id`.
pub async fn run_target_drain_status(
    meta_endpoints: Vec<EndpointAddr>,
    target_id: TargetId,
) -> Result<TargetDrainStatusResp> {
    call_placement_leader(
        &meta_endpoints,
        RpcOpCode::PlacementGetDrainStatus,
        false,
        &GetDrainStatusReq { target_id },
    )
    .await
}

/// Resolves `target_id`'s RPC endpoint from `PlacementGroup` and triggers an on-demand full
/// `BackgroundScrubber` pass (`StorageTriggerScrub`).
///
/// `timeout_secs == 0` disables the fixed RPC deadline (`365 days`) for arbitrarily large or
/// heavily throttled drives.
pub async fn run_target_scrub(
    meta_endpoints: Vec<EndpointAddr>,
    target_id: TargetId,
    throttle_per_chunk_ms: u64,
    timeout_secs: u64,
) -> Result<StorageTriggerScrubResp> {
    let ct_resp: GetChainTableResp = call_placement_leader(
        &meta_endpoints,
        RpcOpCode::PlacementGetChainTable,
        false,
        &GetChainTableReq { min_epoch: None },
    )
    .await?;
    let tinfo = ct_resp
        .chain_table
        .targets
        .get(&target_id)
        .ok_or_else(|| ZulufsError::EntryNotFound(format!("unknown target {target_id:?}")))?;
    let ep = EndpointAddr::from(tinfo.endpoint.as_str());
    let rpc_timeout = if timeout_secs == 0 {
        Duration::from_secs(86_400 * 365)
    } else {
        Duration::from_secs(timeout_secs)
    };
    let transport = DualModeTransport::tcp_only(
        TcpTransport::new(),
        DualModeConfig {
            tcp_rpc_timeout: rpc_timeout,
            ..DualModeConfig::default()
        },
    );
    let payload = zulufs_common::encode_compact_bytes(&StorageTriggerScrubReq {
        throttle_per_chunk_ms,
    })?;
    let hdr = WireFrameHeader::new(
        RpcOpCode::StorageTriggerScrub as u16,
        0,
        transport.tcp().next_request_id(),
        ChainEpoch(ct_resp.chain_table.table_epoch),
        ChunkVersion::ZERO,
        0,
        0,
    );
    let raw = transport.call_rpc(&ep, hdr, payload).await?;
    zulufs_common::decode_compact(&raw)
}

/// Evaluates an explicit `4-Gate` single-shot mid-rebuild pivot (`PlacementTryPivotRebuild`).
pub async fn run_target_pivot_rebuild(
    meta_endpoints: Vec<EndpointAddr>,
    req: TryPivotRebuildReq,
) -> Result<TryPivotRebuildResp> {
    call_placement_leader(
        &meta_endpoints,
        RpcOpCode::PlacementTryPivotRebuild,
        true,
        &req,
    )
    .await
}

/// Formats [`GetClusterStatusResp`] as a human-readable cluster topology & health table.
pub fn format_cluster_status_table(r: &GetClusterStatusResp) -> String {
    let mut out = String::with_capacity(2048);
    let gib = 1024.0 * 1024.0 * 1024.0;
    let _ = writeln!(out, "=== ZuluFS Cluster Status ===");
    let _ = writeln!(
        out,
        "Table Epoch        : {} | Active AllocView : {} | RF : {} | Chains/Target : {}",
        r.table_epoch, r.active_alloc_view_id, r.replication_factor, r.chains_per_target
    );
    let shards_str = if r.registered_shards.is_empty() {
        "none".to_owned()
    } else {
        r.registered_shards
            .iter()
            .map(|s| s.0.to_string())
            .collect::<Vec<_>>()
            .join(", ")
    };
    let _ = writeln!(out, "Registered Shards  : {shards_str}");
    let _ = writeln!(
        out,
        "\n--- Storage Targets ({}) ---\n{:<6} {:<6} {:<6} {:<20} {:<11} {:<18} {:<10} {:<8} {:<9}",
        r.targets.len(),
        "TID",
        "Host",
        "Rack",
        "Endpoint",
        "Drain",
        "State",
        "Free/TotG",
        "P99(us)",
        "Head/Mem"
    );
    let _ = writeln!(out, "{}", "-".repeat(102));
    for t in &r.targets {
        let free_g = t.info.free_bytes as f64 / gib;
        let tot_g = t.info.capacity_bytes as f64 / gib;
        let _ = writeln!(
            out,
            "{:<6} {:<6} {:<6} {:<20} {:<11} {:<18} {:>4.1}/{:<5.1} {:<8} {}/{}",
            t.info.target_id.0,
            t.info.host_id.0,
            t.info.rack_id.0,
            t.info.endpoint,
            format!("{:?}", t.drain_phase),
            format!("{:?}", t.info.state),
            free_g,
            tot_g,
            t.p99_local_us,
            t.leading_chains,
            t.member_chains
        );
    }

    let _ = writeln!(
        out,
        "\n--- CRAQ Chains ({}) ---\n{:<7} {:<7} {:<18} {:<10} {:<10} {:<8} {:<6} {:<6}",
        r.chains.len(),
        "Chain",
        "Epoch",
        "Members(H->M->T)",
        "Learner",
        "Replaces",
        "CatchUp",
        "RODeg",
        "Slots"
    );
    let _ = writeln!(out, "{}", "-".repeat(80));
    for c in &r.chains {
        let mems = c
            .entry
            .members
            .iter()
            .map(|m| format!("T{}", m.0))
            .collect::<Vec<_>>()
            .join("->");
        let learner = c
            .catchup_learner
            .map_or_else(|| "-".into(), |l| format!("T{}", l.0));
        let repl = c
            .replace_member
            .map_or_else(|| "-".into(), |m| format!("T{}", m.0));
        let _ = writeln!(
            out,
            "{:<7} {:<7} {:<18} {:<10} {:<10} {:>6}%  {:<6} {:<6}",
            c.entry.chain_id.0,
            c.entry.chain_epoch.0,
            mems,
            learner,
            repl,
            c.catchup_progress_pct,
            c.entry.read_only_degraded,
            c.alloc_view_slots
        );
    }
    out
}

/// Formats [`TargetDrainStatusResp`] as a human-readable drain progress table.
pub fn format_drain_status_table(r: &TargetDrainStatusResp) -> String {
    let mut out = String::with_capacity(512);
    let _ = writeln!(out, "=== ZuluFS Target Drain Status ===");
    let _ = writeln!(out, "Target ID          : T{}", r.target_id.0);
    let _ = writeln!(out, "Drain Phase        : {:?}", r.phase);
    let _ = writeln!(
        out,
        "Chains Remaining   : {} / {} (TableEpoch={}, AllocView={})",
        r.remaining_chains.len(),
        r.total_initial_chains,
        r.table_epoch,
        r.active_alloc_view_id
    );
    if !r.remaining_chains.is_empty() {
        let _ = writeln!(
            out,
            "\n{:<8} {:<14} {:<10} {:<16}",
            "Chain", "Replacement", "Progress", "RemainingBytes"
        );
        let _ = writeln!(out, "{}", "-".repeat(52));
        for p in &r.remaining_chains {
            let rep = p
                .replacement_target
                .map_or_else(|| "pending".into(), |t| format!("T{}", t.0));
            let rem = if p.remaining_bytes == u64::MAX {
                "estimating".to_owned()
            } else {
                p.remaining_bytes.to_string()
            };
            let _ = writeln!(
                out,
                "{:<8} {:<14} {:>7}%   {:<16}",
                p.chain_id.0, rep, p.progress_pct, rem
            );
        }
    }
    out
}

/// Formats [`StorageTriggerScrubResp`] as a human-readable scrub report.
pub fn format_scrub_report_table(r: &StorageTriggerScrubResp) -> String {
    let mut out = String::with_capacity(512);
    let _ = writeln!(out, "=== ZuluFS Storage Target Scrub Report ===");
    let _ = writeln!(out, "Target ID          : T{}", r.target_id.0);
    let _ = writeln!(
        out,
        "Bitmap Consistency : {} (chunks={}, segments={}, mismatches={})",
        if r.bitmap_consistent { "PASS" } else { "FAIL" },
        r.bitmap_chunks_checked,
        r.bitmap_segments_checked,
        r.bitmap_mismatches.len()
    );
    let _ = writeln!(
        out,
        "CRC Scrub & Repair : scrubbed={}, corrupt_detected={}, repaired={}, errors={}",
        r.chunks_scrubbed,
        r.corrupt_chunks_detected,
        r.chunks_repaired,
        r.repair_errors.len()
    );
    out
}

/// Formats [`TryPivotRebuildResp`] as a concise status report.
pub fn format_pivot_rebuild_table(r: &TryPivotRebuildResp) -> String {
    let mut out = String::with_capacity(256);
    let _ = writeln!(out, "=== ZuluFS 4-Gate Pivot Rebuild ===");
    let _ = writeln!(out, "Pivoted            : {}", r.pivoted);
    let _ = writeln!(out, "Reason             : {}", r.reason);
    let _ = writeln!(
        out,
        "Topology           : TableEpoch={}, AllocView={}",
        r.chain_table.table_epoch, r.active_alloc_view_id
    );
    out
}
