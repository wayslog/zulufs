//! Layer 4 co-hosted POSIX FUSE frontend, Layer-4 `UsrbioClientBridge`, and Linux `/dev/fuse`
//! `fuse-backend-rs` driver (`ADR-0004`, `ADR-0006`, `ADR-0007`).

pub mod handle_table;
pub mod notify_wire;
pub mod posix_ext;
pub mod usrbio_bridge;
pub mod vfs_ops;

#[cfg(target_os = "linux")]
pub mod fuse_backend;

pub use handle_table::{HandleTable, HandleTableSnapshot, OpenDirEntry, OpenFileEntry};
pub use notify_wire::{
    FUSE_NOTIFY_INVAL_ENTRY, FUSE_NOTIFY_INVAL_INODE, encode_fuse_notify_inval_entry,
    encode_fuse_notify_inval_inode,
};
pub use posix_ext::{check_fcntl_byte_range_lock, check_shared_writable_mmap};
pub use usrbio_bridge::{UsrbioBridgeConfig, UsrbioClientBridge};
pub use vfs_ops::{
    VfsContext, VfsLookupOutcome, VfsSetattr, VfsStatfs, ZulufsVfs, ZulufsVfsConfig,
};

#[cfg(target_os = "linux")]
pub use fuse_backend::{FuseMountHandle, KernelFuseNotifier, ZulufsFuseFs, mount_and_serve_fuse};
