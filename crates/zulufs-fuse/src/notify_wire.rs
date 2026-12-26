//! Raw Linux `/dev/fuse` kernel notification frame encoders (`FUSE_NOTIFY_INVAL_INODE = 2` and
//! `FUSE_NOTIFY_INVAL_ENTRY = 3`, `include/uapi/linux/fuse.h` & `fs/fuse/dev.c:fuse_notify()`).
//!
//! Kept platform-independent so unit tests verify exact wire bytes on BOTH macOS and Linux.

/// Linux UAPI `FUSE_NOTIFY_INVAL_INODE` (`+2`, positive!).
pub const FUSE_NOTIFY_INVAL_INODE: i32 = 2;
/// Linux UAPI `FUSE_NOTIFY_INVAL_ENTRY` (`+3`, positive!).
pub const FUSE_NOTIFY_INVAL_ENTRY: i32 = 3;

/// Encodes a Linux `/dev/fuse` `FUSE_NOTIFY_INVAL_INODE` frame:
/// `[fuse_out_header { len: u32, error: 2, unique: 0 } (16 B)]`
/// `[fuse_notify_inval_inode_out { ino: u64, off: i64, len: i64 } (24 B)]` = exact `40 B`.
pub fn encode_fuse_notify_inval_inode(ino: u64, off: i64, len: i64) -> Vec<u8> {
    let total_len: u32 = 16 + 24;
    let mut out = Vec::with_capacity(total_len as usize);
    // fuse_out_header
    out.extend_from_slice(&total_len.to_ne_bytes());
    out.extend_from_slice(&FUSE_NOTIFY_INVAL_INODE.to_ne_bytes());
    out.extend_from_slice(&0u64.to_ne_bytes()); // unique == 0 for unsolicited notify
    // fuse_notify_inval_inode_out
    out.extend_from_slice(&ino.to_ne_bytes());
    out.extend_from_slice(&off.to_ne_bytes());
    out.extend_from_slice(&len.to_ne_bytes());
    out
}

/// Encodes a Linux `/dev/fuse` `FUSE_NOTIFY_INVAL_ENTRY` frame:
/// `[fuse_out_header { len: u32, error: 3, unique: 0 } (16 B)]`
/// `[fuse_notify_inval_entry_out { parent: u64, namelen: u32, padding: u32 } (16 B)]`
/// `[name_bytes][0u8 NUL terminator]` (trailing NUL included in `oh.len`, excluded from `namelen`!).
pub fn encode_fuse_notify_inval_entry(parent: u64, name: &str) -> Vec<u8> {
    let name_bytes = name.as_bytes();
    let namelen = name_bytes.len() as u32;
    let total_len = 16u32 + 16u32 + namelen + 1;
    let mut out = Vec::with_capacity(total_len as usize);
    // fuse_out_header
    out.extend_from_slice(&total_len.to_ne_bytes());
    out.extend_from_slice(&FUSE_NOTIFY_INVAL_ENTRY.to_ne_bytes());
    out.extend_from_slice(&0u64.to_ne_bytes()); // unique == 0
    // fuse_notify_inval_entry_out
    out.extend_from_slice(&parent.to_ne_bytes());
    out.extend_from_slice(&namelen.to_ne_bytes());
    out.extend_from_slice(&0u32.to_ne_bytes()); // padding
    out.extend_from_slice(name_bytes);
    out.push(0u8); // required trailing NUL byte
    out
}
