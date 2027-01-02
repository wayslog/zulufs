//! Layer 0 domain primitives and zero-copy wire contracts for `zulufs`.
//!
//! Zero system FFI, zero async runtime binding.

pub mod auth;
pub mod checksum;
pub mod codec;
pub mod ed25519;
pub mod error;
pub mod ids;
pub mod inode;
pub mod protocol;
pub mod rpc_types;
pub mod topology;

pub use auth::{
    CONTROL_AUTH_ADMIN_RESP_ENVELOPE_LEN, CONTROL_AUTH_ENVELOPE_LEN,
    CONTROL_AUTH_RESP_ENVELOPE_LEN, ControlAuthRole, DEFAULT_AUTH_MAX_SKEW_MS,
    DEFAULT_FINITE_WRITE_CAP_TTL_MS, DEFAULT_UNLIMITED_WRITE_CAP_TTL_MS, HmacSha256,
    MIN_AUTH_TOKEN_CHARS, NodeAuthCredential, STORAGE_PEER_AUTH_ENVELOPE_LEN, Sha256,
    StoragePeerSender, TARGET_SCOPED_SCRUB_TOKEN_PREFIX, TARGET_SCOPED_TOKEN_PREFIX,
    WRITE_CAP_FLAG_REDIRECT_HYDRATE, WRITE_CAP_FLAG_UNLIMITED, WRITE_CAP_TOKEN_LEN, WriteCapToken,
    ct_eq_32, current_wall_ms, default_admin_auth_secret, default_break_glass_auth_secret,
    default_node_auth_secret, derive_meta_storage_signing_seed, derive_meta_storage_verifying_key,
    derive_target_fence_key, derive_target_fence_key_from_admission_key, derive_target_node_key,
    derive_target_peer_signing_seed, derive_target_peer_verifying_key, derive_target_scrub_key,
    derive_write_cap_signing_seed, derive_write_cap_verifying_key, endpoint_host_part,
    format_target_node_token, format_target_scrub_token, hex_decode_32, hex_encode_32, hmac_sha256,
    mask_storage_peer_key_for_target, mask_write_cap_key_for_target,
    open_authenticated_admin_response, open_authenticated_payload,
    open_authenticated_payload_with_meta, open_authenticated_peer_response,
    open_authenticated_response, open_storage_peer_payload, parse_target_scrub_token,
    prepend_write_cap, random_auth_nonce, seal_authenticated_admin_response,
    seal_authenticated_payload, seal_authenticated_payload_with_nonce,
    seal_authenticated_peer_response, seal_authenticated_response, seal_storage_peer_payload,
    seal_storage_peer_payload_with_nonce, secret_from_token_str, sha256, split_write_cap,
};
pub use checksum::{
    DirCursor, MAX_DIR_CURSOR_TIE_IDX, TINY_KV_HEADER_MAGIC, TINY_KV_HEADER_VERSION,
    TINY_KV_MAX_CRC_BLOCKS, TinyKvHeader, compute_subblock_crc_vec, crc32c_block_4k, crc32c_exact,
    dir_name_hash16, ephemeral_block_xxh3_64, verify_ephemeral_block_xxh3_64, verify_subblock_crcs,
};
pub use codec::{
    COMPACT_CODEC_VERSION_V1, decode_compact, decode_compact_or_empty_unit, decode_compact_prefix,
    encode_compact, encode_compact_bytes, encode_compact_into,
};
pub use ed25519::{
    ED25519_PUBLIC_KEY_LEN, ED25519_SIGNATURE_LEN, Sha512, ed25519_public_key, ed25519_sign,
    ed25519_verify, sha512,
};
pub use error::{PosixErrorKind, Result, ZulufsError};
pub use ids::{
    CHUNK_SIZE_BYTES, CRC_BLOCK_SIZE_BYTES, CfId, ChainEpoch, ChainId, ChunkId, ChunkKvKey,
    ChunkVersion, DEFAULT_VIRTUAL_SLICES, HomeShardId, HostId, InodeId, KvNamespaceId,
    MAX_LOCAL_INODE_SEQ, MAX_POSIX_COMPONENT_BYTES, MAX_POSIX_PATH_BYTES,
    MAX_POSIX_PATH_COMPONENTS, ModelLayoutSalt, RackId, SUBBLOCK_SIZE_BYTES, SUBBLOCKS_PER_CHUNK,
    SUBSLOT_256K_BYTES, SliceId, SliceSeq, TINY_KV_MAX_BYTES, TargetId, validate_posix_path,
};
pub use inode::{ChunkAllocMap, DirEntry, DurabilityPolicy, FileType, InodeAttr, StripeSeed};
pub use protocol::{
    AUTH_UNBOUND_WIRE_FLAGS_MASK, CHUNK_STATE_CLEAN, CHUNK_STATE_DIRTY,
    CHUNK_STATE_REDIRECTED_TOMBSTONE, CHUNK_STATE_WRITE_FROZEN, ChunkDmaPinCounter,
    DEFAULT_CHUNK_KV_MAX_TTL_MS, ExtentRun, LOCAL_CHUNK_META_FAST_PATH_LEN, LocalChunkMeta,
    PhysicalSlotAddr, RmaWindowDesc, RpcAuthHeaderContext, SegmentRole, ShadowSlotDesc, SlotTier,
    WIRE_FLAG_HAS_AUTH_ENVELOPE, WIRE_FLAG_HAS_CHAIN_EPOCH, WIRE_FLAG_HAS_TARGET_SHARD,
    WIRE_FLAG_HAS_WRITE_CAP, WIRE_FLAG_IS_ERROR, WIRE_FLAG_IS_RESPONSE, WIRE_FLAG_MUTATING,
    WIRE_FLAG_RDMA_RKEY, WIRE_FLAG_READ_COMPAT_EPOCH, WIRE_FLAG_TCP_FALLBACK, WIRE_FRAME_MAGIC,
    WIRE_FRAME_VERSION, WireFrameHeader, is_ephemeral_expired, monotonic_now_ms,
};
pub use rpc_types::*;
pub use topology::{
    ALLOC_VIEW_SLOTS, AllocView, ChainEntry, ChainTable, ClientSessionLeaseAnchor,
    DEFAULT_CLIENT_SESSION_COORDINATOR_GRACE_MS, DEFAULT_CLIENT_SESSION_LOCAL_MS,
    DEFAULT_TARGET_LEASE_COORDINATOR_GRACE_MS, DEFAULT_TARGET_LEASE_LOCAL_MS,
    DirectoryPartitionRange, TargetInfo, TargetLeaseAnchor, TargetState,
};
