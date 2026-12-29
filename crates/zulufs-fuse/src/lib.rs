//! Layer 4 co-hosted POSIX FUSE frontend, Layer-4 `UsrbioClientBridge`, Linux `/dev/fuse`
//! `fuse-backend-rs` driver, and native Linux `6.14+` `FUSE_OVER_IO_URING` transport driver
//! (`ADR-0004`, `ADR-0006`, `ADR-0007`).

pub mod handle_table;
pub mod handoff;
pub mod notify_wire;
pub mod posix_ext;
pub mod uring_mode;
pub mod uring_proto;
pub mod usrbio_bridge;
pub mod vfs_ops;

#[cfg(target_os = "linux")]
pub mod fuse_backend;
#[cfg(target_os = "linux")]
pub mod fuse_uring;

pub use handle_table::{HandleTable, HandleTableSnapshot, OpenDirEntry, OpenFileEntry};
pub use handoff::{
    DaemonHandoffSnapshot, FdHolderClient, GracefulHandoffMarker, HANDOFF_PROTO_V2_HELLO,
    HANDOFF_PROTO_V2_OK, HandoffCutoverReport, MountUpgradeCoordinator,
};
pub use notify_wire::{
    FUSE_NOTIFY_INVAL_ENTRY, FUSE_NOTIFY_INVAL_INODE, encode_fuse_notify_inval_entry,
    encode_fuse_notify_inval_inode,
};
pub use posix_ext::{check_fcntl_byte_range_lock, check_shared_writable_mmap};
pub use uring_mode::{
    KernelVersion, parse_kernel_release, probe_linux_fuse_uring_support,
    validate_fuse_uring_mount_options, validate_fuse_uring_options,
};
#[cfg(unix)]
pub use uring_proto::complete_fuse_uring_init_fd;
pub use uring_proto::{
    DEFAULT_FUSE_URING_QUEUE_DEPTH, FUSE_BUFFER_HEADER_SZ, FUSE_CAP_BIG_WRITES, FUSE_CAP_MAX_PAGES,
    FUSE_DEFAULT_KERNEL_MAX_PAGES_PER_REQ, FUSE_INIT_EXT_FLAG, FUSE_KERNEL_VERSION_MAJOR,
    FUSE_MIN_READ_BUFFER_SZ, FUSE_OPCODE_BATCH_FORGET, FUSE_OPCODE_DESTROY, FUSE_OPCODE_FORGET,
    FUSE_OPCODE_INIT, FUSE_OPCODE_INTERRUPT, FUSE_OVER_IO_URING_BIT, FUSE_OVER_IO_URING_FLAGS2,
    FUSE_URING_DEFAULT_MAX_PAGES, FUSE_URING_IN_OUT_HEADER_SZ, FUSE_URING_IOV_SEGS,
    FUSE_URING_KERNEL_MINOR_VERSION, FUSE_URING_OP_IN_OUT_SZ, FUSE_URING_SQE_CMD_AREA_SZ,
    FuseUringCmd, FuseUringCmdReq, FuseUringConfig, FuseUringEntInOut, FuseUringInitStep,
    FuseUringNegotiatedInit, FuseUringReqHeader, FuseWireInHeader, FuseWireInitIn, FuseWireInitOut,
    FuseWireOutHeader, MAX_FUSE_URING_QUEUE_DEPTH, compute_fuse_uring_payload_size,
    detect_fuse_uring_queue_count, io_error_to_fuse_reply_errno, negotiate_fuse_uring_init,
    normalize_fuse_reply_errno, op_in_byte_len, parse_possible_cpu_count,
};
pub use usrbio_bridge::{
    UsrbioBridgeConfig, UsrbioClientBridge, UsrbioClientBridgeSnapshot, UsrbioSessionBridgeSnapshot,
};
pub use vfs_ops::{
    VfsContext, VfsLookupOutcome, VfsSetattr, VfsStatfs, ZulufsVfs, ZulufsVfsConfig,
};

#[cfg(target_os = "linux")]
pub use fuse_backend::{
    FuseMountHandle, KernelFuseNotifier, StandbyFuseSession, ZulufsFuseFs, adopt_and_serve_fuse,
    mount_and_serve_fuse, mount_and_serve_fuse_with_options,
    mountinfo_has_fuse_default_permissions,
};
#[cfg(target_os = "linux")]
pub use fuse_uring::{
    dispatch_fuse_uring_entry, mount_and_serve_fuse_uring, mount_and_serve_fuse_uring_with_options,
};
