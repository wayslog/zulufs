//! POSIX extension helpers & explicit `ADR-0006` / `#D064` guardrails for `zulufs-fuse`.

use std::path::Path;

use zulufs_client::validate_symlink_target;
use zulufs_common::{InodeId, Result, ZulufsError};

use crate::handle_table::HandleTable;

/// Explicit `ADR-0006` guard for `fcntl(F_SETLK / F_GETLK)` byte-range locks:
/// - Whole-file locks (`start == 0 && (end == u64::MAX || end == i64::MAX as u64)`) are permitted
///   and delegated to Raft-persisted whole-file `InodeLock` (`flock`).
/// - Overlapping sub-file byte-range locks are explicitly rejected with `UnsupportedOperation`
///   (`EOPNOTSUPP`) and a clear diagnostic log explaining `ADR-0006`.
pub fn check_fcntl_byte_range_lock(start: u64, end: u64) -> Result<()> {
    let is_whole_file = start == 0 && (end == u64::MAX || end == i64::MAX as u64);
    if is_whole_file {
        return Ok(());
    }
    tracing::warn!(
        start,
        end,
        "rejecting sub-file fcntl byte-range lock with EOPNOTSUPP per ADR-0006 (multi-node SQLite WAL / strided MPI-IO byte-range locks are unsupported by design)"
    );
    Err(ZulufsError::UnsupportedOperation(format!(
        "sub-file fcntl byte-range lock [{start}..{end}] is unsupported by design (ADR-0006); use whole-file flock instead"
    )))
}

/// Explicit `ADR-0006` guard rejecting cross-node shared writable `mmap` (`MAP_SHARED | PROT_WRITE`).
pub fn check_shared_writable_mmap(is_shared: bool, is_writable: bool) -> Result<()> {
    if is_shared && is_writable {
        tracing::warn!(
            "rejecting cross-node shared writable mmap (MAP_SHARED|PROT_WRITE) with EOPNOTSUPP per ADR-0006"
        );
        return Err(ZulufsError::UnsupportedOperation(
            "cross-node shared writable mmap (MAP_SHARED|PROT_WRITE) is unsupported by design (ADR-0006)".into(),
        ));
    }
    Ok(())
}

/// Validates creating/linking/moving a symlink inside `parent_ino` against dynamic mount-root depth (`#D064`).
pub fn validate_symlink_in_parent(
    handles: &HandleTable,
    parent_ino: InodeId,
    target: &str,
    mountpoint_prefix: Option<&Path>,
) -> Result<()> {
    let Some(depth) = handles.compute_dir_depth(parent_ino) else {
        return Err(ZulufsError::PermissionDenied(format!(
            "cannot validate symlink target '{target}': parent {parent_ino:?} depth unknown (fail-closed #D064)"
        )));
    };
    validate_symlink_target(depth, target, mountpoint_prefix)
}

/// Re-validates an existing symlink `inode_id` on `readlink()` against the minimum dynamic depth
/// across ALL known parent directories referencing `inode_id` (`#D064`, `P1-6`).
pub fn validate_readlink_target(
    handles: &HandleTable,
    inode_id: InodeId,
    target: &str,
    mountpoint_prefix: Option<&Path>,
) -> Result<()> {
    let Some(min_depth) = handles.min_parent_depth_for_inode(inode_id) else {
        return Err(ZulufsError::PermissionDenied(format!(
            "cannot readlink {inode_id:?}: parent ancestry unknown (fail-closed #D064)"
        )));
    };
    validate_symlink_target(min_depth, target, mountpoint_prefix)
}
