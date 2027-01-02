//! Cryptographic control-plane authentication (`HMAC-SHA256`), constant-time verification,
//! role-separated authorization envelopes, and per-target identity key derivation.
//!
//! Pure safe Rust (`#![forbid(unsafe_code)]`) with zero OS/async dependencies so L0
//! `zulufs-common` preserves its minimal dependency tree.

#![forbid(unsafe_code)]

use std::collections::hash_map::RandomState;
use std::hash::{BuildHasher, Hasher};
use std::sync::OnceLock;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

use serde::{Deserialize, Serialize};

use crate::error::{Result, ZulufsError};
use crate::ids::{ChainId, ChunkId, HostId, InodeId, RackId, TargetId};
use crate::protocol::RpcAuthHeaderContext;

/// Encoded byte length of [`seal_authenticated_payload`] (`1 B role + 8 B timestamp_ms + 16 B nonce + 32 B HMAC-SHA256`).
pub const CONTROL_AUTH_ENVELOPE_LEN: usize = 1 + 8 + 16 + 32;

/// Encoded byte length of the response MAC prefix produced by [`seal_authenticated_response`].
pub const CONTROL_AUTH_RESP_ENVELOPE_LEN: usize = 32;

/// Encoded byte length of [`seal_authenticated_admin_response`] (`8 B responder_node_id + 32 B HMAC-SHA256`).
pub const CONTROL_AUTH_ADMIN_RESP_ENVELOPE_LEN: usize = 8 + 32;

/// Default maximum allowed wall-clock skew (`5 min`) for replay-bounded control-plane frames.
pub const DEFAULT_AUTH_MAX_SKEW_MS: u64 = 300_000;

/// Required character length for high-entropy 256-bit hexadecimal control-plane secret tokens (`64` hex chars = `32` bytes).
pub const MIN_AUTH_TOKEN_CHARS: usize = 64;

/// Prefix identifying a per-target derived admission credential (`zulufs-target-v1:<64-hex>`).
pub const TARGET_SCOPED_TOKEN_PREFIX: &str = "zulufs-target-v1:";

/// Prefix identifying a per-target derived scrub credential (`zulufs-scrub-v1:<64-hex>`).
pub const TARGET_SCOPED_SCRUB_TOKEN_PREFIX: &str = "zulufs-scrub-v1:";

const SHA256_H0: [u32; 8] = [
    0x6a09_e667,
    0xbb67_ae85,
    0x3c6e_f372,
    0xa54f_f53a,
    0x510e_527f,
    0x9b05_688c,
    0x1f83_d9ab,
    0x5be0_cd19,
];

const SHA256_K: [u32; 64] = [
    0x428a_2f98,
    0x7137_4491,
    0xb5c0_fbcf,
    0xe9b5_dba5,
    0x3956_c25b,
    0x59f1_11f1,
    0x923f_82a4,
    0xab1c_5ed5,
    0xd807_aa98,
    0x1283_5b01,
    0x2431_85be,
    0x550c_7dc3,
    0x72be_5d74,
    0x80de_b1fe,
    0x9bdc_06a7,
    0xc19b_f174,
    0xe49b_69c1,
    0xefbe_4786,
    0x0fc1_9dc6,
    0x240c_a1cc,
    0x2de9_2c6f,
    0x4a74_84aa,
    0x5cb0_a9dc,
    0x76f9_88da,
    0x983e_5152,
    0xa831_c66d,
    0xb003_27c8,
    0xbf59_7fc7,
    0xc6e0_0bf3,
    0xd5a7_9147,
    0x06ca_6351,
    0x1429_2967,
    0x27b7_0a85,
    0x2e1b_2138,
    0x4d2c_6dfc,
    0x5338_0d13,
    0x650a_7354,
    0x766a_0abb,
    0x81c2_c92e,
    0x9272_2c85,
    0xa2bf_e8a1,
    0xa81a_664b,
    0xc24b_8b70,
    0xc76c_51a3,
    0xd192_e819,
    0xd699_0624,
    0xf40e_3585,
    0x106a_a070,
    0x19a4_c116,
    0x1e37_6c08,
    0x2748_774c,
    0x34b0_bcb5,
    0x391c_0cb3,
    0x4ed8_aa4a,
    0x5b9c_ca4f,
    0x682e_6ff3,
    0x748f_82ee,
    0x78a5_636f,
    0x84c8_7814,
    0x8cc7_0208,
    0x90be_fffa,
    0xa450_6ceb,
    0xbef9_a3f7,
    0xc671_78f2,
];

/// Streaming FIPS 180-4 `SHA-256` hasher.
#[derive(Clone)]
pub struct Sha256 {
    state: [u32; 8],
    block: [u8; 64],
    block_len: usize,
    total_len: u64,
}

impl Default for Sha256 {
    fn default() -> Self {
        Self::new()
    }
}

impl Sha256 {
    #[inline]
    pub const fn new() -> Self {
        Self {
            state: SHA256_H0,
            block: [0u8; 64],
            block_len: 0,
            total_len: 0,
        }
    }

    pub fn update(&mut self, mut data: &[u8]) {
        self.total_len = self.total_len.wrapping_add(data.len() as u64);
        if self.block_len > 0 {
            let need = 64 - self.block_len;
            if data.len() < need {
                self.block[self.block_len..self.block_len + data.len()].copy_from_slice(data);
                self.block_len += data.len();
                return;
            }
            self.block[self.block_len..64].copy_from_slice(&data[..need]);
            let full = self.block;
            compress_sha256_block(&mut self.state, &full);
            self.block_len = 0;
            data = &data[need..];
        }
        while data.len() >= 64 {
            let chunk: &[u8; 64] = data[..64].try_into().expect("64-byte block");
            compress_sha256_block(&mut self.state, chunk);
            data = &data[64..];
        }
        if !data.is_empty() {
            self.block[..data.len()].copy_from_slice(data);
            self.block_len = data.len();
        }
    }

    pub fn finalize(mut self) -> [u8; 32] {
        let bit_len = self.total_len.wrapping_mul(8);
        self.block[self.block_len] = 0x80;
        self.block_len += 1;
        if self.block_len > 56 {
            self.block[self.block_len..64].fill(0);
            let full = self.block;
            compress_sha256_block(&mut self.state, &full);
            self.block_len = 0;
        }
        self.block[self.block_len..56].fill(0);
        self.block[56..64].copy_from_slice(&bit_len.to_be_bytes());
        let last = self.block;
        compress_sha256_block(&mut self.state, &last);

        let mut out = [0u8; 32];
        for (i, &word) in self.state.iter().enumerate() {
            out[i * 4..(i + 1) * 4].copy_from_slice(&word.to_be_bytes());
        }
        out
    }

    /// One-shot convenience wrapper computing `SHA-256(data)`.
    #[inline]
    pub fn digest(data: &[u8]) -> [u8; 32] {
        sha256(data)
    }
}

fn compress_sha256_block(state: &mut [u32; 8], block: &[u8; 64]) {
    let mut w = [0u32; 64];
    for i in 0..16 {
        w[i] = u32::from_be_bytes(block[i * 4..(i + 1) * 4].try_into().expect("4 bytes"));
    }
    for i in 16..64 {
        let s0 = w[i - 15].rotate_right(7) ^ w[i - 15].rotate_right(18) ^ (w[i - 15] >> 3);
        let s1 = w[i - 2].rotate_right(17) ^ w[i - 2].rotate_right(19) ^ (w[i - 2] >> 10);
        w[i] = w[i - 16]
            .wrapping_add(s0)
            .wrapping_add(w[i - 7])
            .wrapping_add(s1);
    }

    let mut a = state[0];
    let mut b = state[1];
    let mut c = state[2];
    let mut d = state[3];
    let mut e = state[4];
    let mut f = state[5];
    let mut g = state[6];
    let mut h = state[7];

    for i in 0..64 {
        let s1 = e.rotate_right(6) ^ e.rotate_right(11) ^ e.rotate_right(25);
        let ch = (e & f) ^ ((!e) & g);
        let temp1 = h
            .wrapping_add(s1)
            .wrapping_add(ch)
            .wrapping_add(SHA256_K[i])
            .wrapping_add(w[i]);
        let s0 = a.rotate_right(2) ^ a.rotate_right(13) ^ a.rotate_right(22);
        let maj = (a & b) ^ (a & c) ^ (b & c);
        let temp2 = s0.wrapping_add(maj);

        h = g;
        g = f;
        f = e;
        e = d.wrapping_add(temp1);
        d = c;
        c = b;
        b = a;
        a = temp1.wrapping_add(temp2);
    }

    state[0] = state[0].wrapping_add(a);
    state[1] = state[1].wrapping_add(b);
    state[2] = state[2].wrapping_add(c);
    state[3] = state[3].wrapping_add(d);
    state[4] = state[4].wrapping_add(e);
    state[5] = state[5].wrapping_add(f);
    state[6] = state[6].wrapping_add(g);
    state[7] = state[7].wrapping_add(h);
}

/// Computes `SHA-256(data)`.
#[inline]
pub fn sha256(data: &[u8]) -> [u8; 32] {
    let mut h = Sha256::new();
    h.update(data);
    h.finalize()
}

/// Streaming RFC 2104 `HMAC-SHA256` state.
#[derive(Clone)]
pub struct HmacSha256 {
    inner: Sha256,
    opad: [u8; 64],
}

impl HmacSha256 {
    pub fn new(key: &[u8]) -> Self {
        let mut key_block = [0u8; 64];
        if key.len() > 64 {
            let hashed = sha256(key);
            key_block[..32].copy_from_slice(&hashed);
        } else {
            key_block[..key.len()].copy_from_slice(key);
        }
        let mut ipad = [0x36u8; 64];
        let mut opad = [0x5cu8; 64];
        for i in 0..64 {
            ipad[i] ^= key_block[i];
            opad[i] ^= key_block[i];
        }
        let mut inner = Sha256::new();
        inner.update(&ipad);
        Self { inner, opad }
    }

    #[inline]
    pub fn update(&mut self, data: &[u8]) {
        self.inner.update(data);
    }

    pub fn finalize(self) -> [u8; 32] {
        let inner_digest = self.inner.finalize();
        let mut outer = Sha256::new();
        outer.update(&self.opad);
        outer.update(&inner_digest);
        outer.finalize()
    }

    /// One-shot convenience wrapper computing `HMAC-SHA256(key, data)`.
    #[inline]
    pub fn compute(key: &[u8], data: &[u8]) -> [u8; 32] {
        hmac_sha256(key, data)
    }
}

/// Computes `HMAC-SHA256(key, data)`.
#[inline]
pub fn hmac_sha256(key: &[u8], data: &[u8]) -> [u8; 32] {
    let mut mac = HmacSha256::new(key);
    mac.update(data);
    mac.finalize()
}

/// Constant-time 32-byte digest comparison (`true` iff `a == b`).
#[inline]
pub fn ct_eq_32(a: &[u8; 32], b: &[u8; 32]) -> bool {
    let mut diff = 0u8;
    for i in 0..32 {
        diff |= a[i] ^ b[i];
    }
    std::hint::black_box(diff) == 0
}

/// Encodes a 32-byte key or MAC as 64 lowercase hexadecimal ASCII characters.
pub fn hex_encode_32(bytes: &[u8; 32]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(64);
    for &b in bytes {
        out.push(HEX[(b >> 4) as usize] as char);
        out.push(HEX[(b & 0x0f) as usize] as char);
    }
    out
}

/// Decodes an exact 64-character hexadecimal string into `[u8; 32]`.
pub fn hex_decode_32(s: &str) -> Option<[u8; 32]> {
    let raw = s.as_bytes();
    if raw.len() != 64 {
        return None;
    }
    let mut out = [0u8; 32];
    for i in 0..32 {
        let hi = hex_nibble(raw[i * 2])?;
        let lo = hex_nibble(raw[i * 2 + 1])?;
        out[i] = (hi << 4) | lo;
    }
    Some(out)
}

const fn hex_nibble(b: u8) -> Option<u8> {
    match b {
        b'0'..=b'9' => Some(b - b'0'),
        b'a'..=b'f' => Some(b - b'a' + 10),
        b'A'..=b'F' => Some(b - b'A' + 10),
        _ => None,
    }
}

/// Parses a high-entropy 256-bit control-plane secret from an exact 64-character hexadecimal
/// string (`32` random bytes, e.g. `openssl rand -hex 32`).
///
/// Human-memorable passphrases, non-hex strings, and trivial uniform-byte keys (such as all-zero
/// `00..00` or repeated single bytes `aa..aa`) are strictly rejected so captured wire MACs can
/// never be used as an offline password verifier.
pub fn secret_from_token_str(raw: &str) -> Result<[u8; 32]> {
    let trimmed = raw.trim();
    let exact = hex_decode_32(trimmed).ok_or_else(|| {
        ZulufsError::InvalidArgument(format!(
            "control-plane auth token must be a high-entropy {MIN_AUTH_TOKEN_CHARS}-character hexadecimal 256-bit key (got {} chars; passphrases are rejected)",
            trimmed.len()
        ))
    })?;
    if exact.iter().all(|&b| b == exact[0]) {
        return Err(ZulufsError::InvalidArgument(
            "control-plane auth token must not be a trivial uniform-byte key (generate 256-bit random hex, e.g. 'openssl rand -hex 32')"
                .into(),
        ));
    }
    Ok(exact)
}

/// Credential held by a `StorageTarget` for authenticating with `PlacementGroup` and verifying
/// coordinator-issued per-chain retirement fences.
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum NodeAuthCredential {
    /// Cluster-wide node secret (used to derive per-target keys once `endpoint` is bound, and by
    /// `MetaServer` internal peers).
    ClusterSecret([u8; 32]),
    /// Least-privilege per-target key derived from `(target_id, host_id, rack_id, endpoint)`.
    TargetScoped([u8; 32]),
}

impl std::fmt::Debug for NodeAuthCredential {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::ClusterSecret(_) => f.write_str("NodeAuthCredential::ClusterSecret([REDACTED])"),
            Self::TargetScoped(_) => f.write_str("NodeAuthCredential::TargetScoped([REDACTED])"),
        }
    }
}

impl NodeAuthCredential {
    /// Parses either a `zulufs-target-v1:<64-hex>` target-scoped token or a 64-hex 256-bit cluster
    /// node secret.
    pub fn parse_token(raw: &str) -> Result<Self> {
        let trimmed = raw.trim();
        if let Some(rest) = trimmed.strip_prefix(TARGET_SCOPED_TOKEN_PREFIX) {
            let key = secret_from_token_str(rest).map_err(|_| {
                ZulufsError::InvalidArgument(
                    "invalid zulufs-target-v1 token: expected high-entropy 64 hex chars".into(),
                )
            })?;
            Ok(Self::TargetScoped(key))
        } else {
            Ok(Self::ClusterSecret(secret_from_token_str(trimmed)?))
        }
    }

    /// Alias for [`Self::parse_token`].
    #[inline]
    pub fn parse_token_str(raw: &str) -> Result<Self> {
        Self::parse_token(raw)
    }
}

/// Derives a target-bound `HMAC-SHA256` key binding `(target_id, host_id, rack_id, endpoint)` to
/// the cluster's `node_secret`.
pub fn derive_target_node_key(
    node_secret: &[u8; 32],
    target_id: TargetId,
    host_id: HostId,
    rack_id: RackId,
    endpoint: &str,
) -> [u8; 32] {
    let mut mac = HmacSha256::new(node_secret);
    mac.update(b"zulufs-target-admission-key-v1");
    mac.update(&target_id.0.to_le_bytes());
    mac.update(&host_id.0.to_le_bytes());
    mac.update(&rack_id.0.to_le_bytes());
    mac.update(&(endpoint.len() as u32).to_le_bytes());
    mac.update(endpoint.as_bytes());
    mac.finalize()
}

/// Derives the domain-separated coordinator-to-target retirement-fence `HMAC-SHA256` key from a
/// target's per-target admission key (ensuring `Target -> Meta` admission frames and `Meta -> Target`
/// `StorageFenceChainRead` frames use strictly distinct keys and roles).
pub fn derive_target_fence_key_from_admission_key(admission_key: &[u8; 32]) -> [u8; 32] {
    HmacSha256::compute(admission_key, b"zulufs-coordinator-fence-key-v1")
}

/// Derives the coordinator-to-target retirement-fence `HMAC-SHA256` key binding
/// `(target_id, host_id, rack_id, endpoint)` to the cluster's `node_secret`.
pub fn derive_target_fence_key(
    node_secret: &[u8; 32],
    target_id: TargetId,
    host_id: HostId,
    rack_id: RackId,
    endpoint: &str,
) -> [u8; 32] {
    let admission_key = derive_target_node_key(node_secret, target_id, host_id, rack_id, endpoint);
    derive_target_fence_key_from_admission_key(&admission_key)
}

/// Formats an operator-issued per-target admission token (`zulufs-target-v1:<64-hex>`).
pub fn format_target_node_token(
    node_secret: &[u8; 32],
    target_id: TargetId,
    host_id: HostId,
    rack_id: RackId,
    endpoint: &str,
) -> String {
    let key = derive_target_node_key(node_secret, target_id, host_id, rack_id, endpoint);
    format!("{TARGET_SCOPED_TOKEN_PREFIX}{}", hex_encode_32(&key))
}

/// Derives a target-bound `HMAC-SHA256` key authorizing `StorageTriggerScrub` strictly for
/// `(target_id, host_id, rack_id, endpoint)` so storage hosts never hold the shared operator-admin
/// secret and one target's scrub envelope cannot be replayed against any other target.
pub fn derive_target_scrub_key(
    operator_secret: &[u8; 32],
    target_id: TargetId,
    host_id: HostId,
    rack_id: RackId,
    endpoint: &str,
) -> [u8; 32] {
    let mut mac = HmacSha256::new(operator_secret);
    mac.update(b"zulufs-target-scrub-key-v1");
    mac.update(&target_id.0.to_le_bytes());
    mac.update(&host_id.0.to_le_bytes());
    mac.update(&rack_id.0.to_le_bytes());
    mac.update(&(endpoint.len() as u32).to_le_bytes());
    mac.update(endpoint.as_bytes());
    mac.finalize()
}

/// Formats an operator-issued per-target scrub token (`zulufs-scrub-v1:<64-hex>`).
pub fn format_target_scrub_token(
    operator_secret: &[u8; 32],
    target_id: TargetId,
    host_id: HostId,
    rack_id: RackId,
    endpoint: &str,
) -> String {
    let key = derive_target_scrub_key(operator_secret, target_id, host_id, rack_id, endpoint);
    format!("{TARGET_SCOPED_SCRUB_TOKEN_PREFIX}{}", hex_encode_32(&key))
}

/// Parses a strictly target-scoped scrub token (`zulufs-scrub-v1:<64-hex>`), rejecting raw shared
/// operator-admin secrets with [`ZulufsError::PermissionDenied`].
pub fn parse_target_scrub_token(raw: &str) -> Result<[u8; 32]> {
    let trimmed = raw.trim();
    let Some(rest) = trimmed.strip_prefix(TARGET_SCOPED_SCRUB_TOKEN_PREFIX) else {
        return Err(ZulufsError::PermissionDenied(
            "storage daemons refuse raw shared admin secrets; mint a target-scoped scrub token (zulufs-scrub-v1:<64-hex>) via 'zulufs target issue-scrub-token'"
                .into(),
        ));
    };
    secret_from_token_str(rest).map_err(|_| {
        ZulufsError::InvalidArgument(
            "invalid zulufs-scrub-v1 token: expected high-entropy 64 hex chars".into(),
        )
    })
}

/// Generates a non-zero 128-bit cryptographic nonce combining an atomic monotonic counter with
/// OS CSPRNG entropy via `SHA-256`.
pub fn random_auth_nonce() -> [u8; 16] {
    static COUNTER: AtomicU64 = AtomicU64::new(1);
    let seq = COUNTER.fetch_add(1, Ordering::Relaxed);
    let entropy = generate_csprng_secret(b"auth-nonce");
    let mut h = Sha256::new();
    h.update(b"zulufs-auth-nonce-v1");
    h.update(&seq.to_le_bytes());
    h.update(&entropy);
    let digest = h.finalize();
    let mut out = [0u8; 16];
    out.copy_from_slice(&digest[..16]);
    if out == [0u8; 16] {
        out[0] = 1;
    }
    out
}

/// Extracts the canonical host/IP portion of a `host:port` or `[ipv6]:port` endpoint string.
pub fn endpoint_host_part(endpoint: &str) -> &str {
    let trimmed = endpoint.trim();
    if let Some(rest) = trimmed.strip_prefix('[')
        && let Some(end) = rest.find(']')
    {
        return &rest[..end];
    }
    match trimmed.rsplit_once(':') {
        Some((host, _port)) if !host.contains(':') => host,
        _ => trimmed,
    }
}

/// Role asserted by an authenticated control-plane or administrative RPC frame.
#[repr(u8)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ControlAuthRole {
    /// Storage target authenticating with a key bound strictly to its `(TargetId, HostId, RackId, endpoint)`.
    TargetNode = 1,
    /// Intra-cluster node authenticating with the cluster node secret (`MetaServer` / Raft / storage).
    ClusterNode = 2,
    /// Cluster operator authenticating administrative operations (`drain`, `undrain`, `scrub`, `enroll`, `pivot`).
    OperatorAdmin = 3,
    /// Protected break-glass operator credential required for destructive overrides (`drain --force`, `decommission`).
    BreakGlassAdmin = 4,
    /// Cluster coordinator authenticating a per-chain retirement fence (`StorageFenceChainRead`)
    /// using the target's domain-separated [`derive_target_fence_key`].
    CoordinatorFence = 5,
    /// Sender-scoped Ed25519 storage-peer or Meta-to-storage command envelope,
    /// explicitly rejected by `MetaServer` control-plane and namespace endpoints.
    StoragePeer = 6,
}

impl ControlAuthRole {
    pub const fn from_u8(raw: u8) -> Option<Self> {
        match raw {
            1 => Some(Self::TargetNode),
            2 => Some(Self::ClusterNode),
            3 => Some(Self::OperatorAdmin),
            4 => Some(Self::BreakGlassAdmin),
            5 => Some(Self::CoordinatorFence),
            6 => Some(Self::StoragePeer),
            _ => None,
        }
    }
}

fn update_header_context(mac: &mut HmacSha256, ctx: RpcAuthHeaderContext) {
    mac.update(&ctx.bound_flags.to_le_bytes());
    mac.update(&ctx.chain_epoch.to_le_bytes());
    mac.update(&ctx.prev_chunk_epoch.to_le_bytes());
    mac.update(&ctx.prev_chunk_seq.to_le_bytes());
    mac.update(&ctx.trailer_len.to_le_bytes());
    mac.update(&ctx.reserved.to_le_bytes());
}

fn compute_envelope_mac(
    key: &[u8; 32],
    op_code: u16,
    header_ctx: RpcAuthHeaderContext,
    role: ControlAuthRole,
    timestamp_ms: u64,
    nonce: &[u8; 16],
    inner_payload: &[u8],
) -> [u8; 32] {
    let mut mac = HmacSha256::new(key);
    mac.update(b"zulufs-rpc-auth-envelope-v3");
    mac.update(&op_code.to_le_bytes());
    update_header_context(&mut mac, header_ctx);
    mac.update(&[role as u8]);
    mac.update(&timestamp_ms.to_le_bytes());
    mac.update(nonce);
    mac.update(&(inner_payload.len() as u64).to_le_bytes());
    mac.update(inner_payload);
    mac.finalize()
}

fn compute_response_mac(
    key: &[u8; 32],
    op_code: u16,
    header_ctx: RpcAuthHeaderContext,
    req_nonce: &[u8; 16],
    target_id: TargetId,
    inner_resp: &[u8],
) -> [u8; 32] {
    let mut mac = HmacSha256::new(key);
    mac.update(b"zulufs-rpc-auth-resp-v2");
    mac.update(&op_code.to_le_bytes());
    update_header_context(&mut mac, header_ctx);
    mac.update(req_nonce);
    mac.update(&target_id.0.to_le_bytes());
    mac.update(&(inner_resp.len() as u64).to_le_bytes());
    mac.update(inner_resp);
    mac.finalize()
}

/// Current wall-clock timestamp in milliseconds since Unix epoch.
#[inline]
pub fn current_wall_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_millis() as u64)
}

/// Prepends a `57 B` nonce-bound replay-protected `HMAC-SHA256` authentication envelope to
/// `inner_payload` using an explicit `nonce` (used when retrying `NotLeader` redirects).
#[allow(clippy::too_many_arguments)]
pub fn seal_authenticated_payload_with_nonce(
    role: ControlAuthRole,
    key: &[u8; 32],
    op_code: u16,
    header_ctx: RpcAuthHeaderContext,
    timestamp_ms: u64,
    nonce: [u8; 16],
    inner_payload: &[u8],
) -> Vec<u8> {
    let tag = compute_envelope_mac(
        key,
        op_code,
        header_ctx,
        role,
        timestamp_ms,
        &nonce,
        inner_payload,
    );
    let mut out = Vec::with_capacity(CONTROL_AUTH_ENVELOPE_LEN + inner_payload.len());
    out.push(role as u8);
    out.extend_from_slice(&timestamp_ms.to_le_bytes());
    out.extend_from_slice(&nonce);
    out.extend_from_slice(&tag);
    out.extend_from_slice(inner_payload);
    out
}

/// Prepends a `57 B` replay-bounded `HMAC-SHA256` authentication envelope with a fresh random
/// 128-bit single-use nonce to `inner_payload`.
pub fn seal_authenticated_payload(
    role: ControlAuthRole,
    key: &[u8; 32],
    op_code: u16,
    header_ctx: RpcAuthHeaderContext,
    timestamp_ms: u64,
    inner_payload: &[u8],
) -> Vec<u8> {
    seal_authenticated_payload_with_nonce(
        role,
        key,
        op_code,
        header_ctx,
        timestamp_ms,
        random_auth_nonce(),
        inner_payload,
    )
}

/// Verifies and strips a `57 B` v3 `HMAC-SHA256` authentication envelope from `raw`, checking
/// non-zero nonce, timestamp freshness (`|now_wall_ms - timestamp_ms| <= max_skew_ms`), header
/// routing/fencing context equality, and constant-time MAC equality, returning
/// `(role, timestamp_ms, nonce, inner_payload)`.
pub fn open_authenticated_payload_with_meta<'a, F>(
    raw: &'a [u8],
    op_code: u16,
    header_ctx: RpcAuthHeaderContext,
    now_wall_ms: u64,
    max_skew_ms: u64,
    resolve_key: F,
) -> Result<(ControlAuthRole, u64, [u8; 16], &'a [u8])>
where
    F: FnOnce(ControlAuthRole, &'a [u8]) -> Result<[u8; 32]>,
{
    if raw.len() < CONTROL_AUTH_ENVELOPE_LEN {
        return Err(ZulufsError::PermissionDenied(
            "control-plane RPC missing valid authentication envelope".into(),
        ));
    }
    let role = ControlAuthRole::from_u8(raw[0]).ok_or_else(|| {
        ZulufsError::PermissionDenied(format!("unknown control-plane auth role {}", raw[0]))
    })?;
    let timestamp_ms = u64::from_le_bytes(raw[1..9].try_into().expect("8 bytes"));
    let nonce: [u8; 16] = raw[9..25].try_into().expect("16 bytes");
    if nonce == [0u8; 16] {
        return Err(ZulufsError::PermissionDenied(
            "control-plane auth nonce must be non-zero".into(),
        ));
    }
    let claimed_mac: [u8; 32] = raw[25..CONTROL_AUTH_ENVELOPE_LEN]
        .try_into()
        .expect("32 bytes");
    let inner_payload = &raw[CONTROL_AUTH_ENVELOPE_LEN..];

    let skew = now_wall_ms.abs_diff(timestamp_ms);
    if skew > max_skew_ms {
        return Err(ZulufsError::PermissionDenied(format!(
            "expired or skewed control-plane auth timestamp (skew {skew} ms > {max_skew_ms} ms)"
        )));
    }

    let key = resolve_key(role, inner_payload)?;
    let expected_mac = compute_envelope_mac(
        &key,
        op_code,
        header_ctx,
        role,
        timestamp_ms,
        &nonce,
        inner_payload,
    );
    if !ct_eq_32(&claimed_mac, &expected_mac) {
        return Err(ZulufsError::PermissionDenied(
            "control-plane HMAC-SHA256 authentication failed".into(),
        ));
    }
    Ok((role, timestamp_ms, nonce, inner_payload))
}

/// Verifies and strips a `57 B` v3 `HMAC-SHA256` authentication envelope from `raw`, checking
/// non-zero nonce, timestamp freshness, header routing/fencing context equality, and
/// constant-time MAC equality.
pub fn open_authenticated_payload<'a, F>(
    raw: &'a [u8],
    op_code: u16,
    header_ctx: RpcAuthHeaderContext,
    now_wall_ms: u64,
    max_skew_ms: u64,
    resolve_key: F,
) -> Result<(ControlAuthRole, &'a [u8])>
where
    F: FnOnce(ControlAuthRole, &'a [u8]) -> Result<[u8; 32]>,
{
    let (role, _ts, _nonce, inner) = open_authenticated_payload_with_meta(
        raw,
        op_code,
        header_ctx,
        now_wall_ms,
        max_skew_ms,
        resolve_key,
    )?;
    Ok((role, inner))
}

/// Prepends a `32 B` `HMAC-SHA256` response authenticator bound to
/// `(op_code, header_ctx, req_nonce, target_id)`.
pub fn seal_authenticated_response(
    key: &[u8; 32],
    op_code: u16,
    header_ctx: RpcAuthHeaderContext,
    req_nonce: &[u8; 16],
    target_id: TargetId,
    inner_resp: &[u8],
) -> Vec<u8> {
    let tag = compute_response_mac(key, op_code, header_ctx, req_nonce, target_id, inner_resp);
    let mut out = Vec::with_capacity(CONTROL_AUTH_RESP_ENVELOPE_LEN + inner_resp.len());
    out.extend_from_slice(&tag);
    out.extend_from_slice(inner_resp);
    out
}

/// Verifies and strips a `32 B` `HMAC-SHA256` response authenticator bound to
/// `(op_code, header_ctx, req_nonce, target_id)`.
pub fn open_authenticated_response<'a>(
    raw: &'a [u8],
    key: &[u8; 32],
    op_code: u16,
    header_ctx: RpcAuthHeaderContext,
    req_nonce: &[u8; 16],
    target_id: TargetId,
) -> Result<&'a [u8]> {
    if raw.len() < CONTROL_AUTH_RESP_ENVELOPE_LEN {
        return Err(ZulufsError::PermissionDenied(
            "control-plane RPC response missing valid authentication MAC".into(),
        ));
    }
    let claimed_mac: [u8; 32] = raw[..CONTROL_AUTH_RESP_ENVELOPE_LEN]
        .try_into()
        .expect("32 bytes");
    let inner_resp = &raw[CONTROL_AUTH_RESP_ENVELOPE_LEN..];
    let expected_mac =
        compute_response_mac(key, op_code, header_ctx, req_nonce, target_id, inner_resp);
    if !ct_eq_32(&claimed_mac, &expected_mac) {
        return Err(ZulufsError::PermissionDenied(
            "control-plane RPC response HMAC-SHA256 verification failed".into(),
        ));
    }
    Ok(inner_resp)
}

fn compute_peer_response_mac(
    key: &[u8; 32],
    op_code: u16,
    header_ctx: RpcAuthHeaderContext,
    req_nonce: &[u8; 16],
    peer_id: u64,
    inner_resp: &[u8],
) -> [u8; 32] {
    let mut mac = HmacSha256::new(key);
    mac.update(b"zulufs-rpc-peer-resp-v2");
    mac.update(&op_code.to_le_bytes());
    update_header_context(&mut mac, header_ctx);
    mac.update(req_nonce);
    mac.update(&peer_id.to_le_bytes());
    mac.update(&(inner_resp.len() as u64).to_le_bytes());
    mac.update(inner_resp);
    mac.finalize()
}

/// Prepends a `32 B` `HMAC-SHA256` response authenticator bound to
/// `(op_code, header_ctx, req_nonce, peer_id)`.
pub fn seal_authenticated_peer_response(
    key: &[u8; 32],
    op_code: u16,
    header_ctx: RpcAuthHeaderContext,
    req_nonce: &[u8; 16],
    peer_id: u64,
    inner_resp: &[u8],
) -> Vec<u8> {
    let tag = compute_peer_response_mac(key, op_code, header_ctx, req_nonce, peer_id, inner_resp);
    let mut out = Vec::with_capacity(CONTROL_AUTH_RESP_ENVELOPE_LEN + inner_resp.len());
    out.extend_from_slice(&tag);
    out.extend_from_slice(inner_resp);
    out
}

/// Verifies and strips a `32 B` `HMAC-SHA256` response authenticator bound to
/// `(op_code, header_ctx, req_nonce, peer_id)`.
pub fn open_authenticated_peer_response<'a>(
    raw: &'a [u8],
    key: &[u8; 32],
    op_code: u16,
    header_ctx: RpcAuthHeaderContext,
    req_nonce: &[u8; 16],
    peer_id: u64,
) -> Result<&'a [u8]> {
    if raw.len() < CONTROL_AUTH_RESP_ENVELOPE_LEN {
        return Err(ZulufsError::PermissionDenied(
            "peer RPC response missing valid authentication MAC".into(),
        ));
    }
    let claimed_mac: [u8; 32] = raw[..CONTROL_AUTH_RESP_ENVELOPE_LEN]
        .try_into()
        .expect("32 bytes");
    let inner_resp = &raw[CONTROL_AUTH_RESP_ENVELOPE_LEN..];
    let expected_mac =
        compute_peer_response_mac(key, op_code, header_ctx, req_nonce, peer_id, inner_resp);
    if !ct_eq_32(&claimed_mac, &expected_mac) {
        return Err(ZulufsError::PermissionDenied(
            "peer RPC response HMAC-SHA256 verification failed".into(),
        ));
    }
    Ok(inner_resp)
}

#[allow(clippy::too_many_arguments)]
fn compute_admin_response_mac(
    key: &[u8; 32],
    role: ControlAuthRole,
    op_code: u16,
    header_ctx: RpcAuthHeaderContext,
    req_nonce: &[u8; 16],
    responder_node_id: u64,
    inner_resp: &[u8],
) -> [u8; 32] {
    let mut mac = HmacSha256::new(key);
    mac.update(b"zulufs-rpc-admin-resp-v2");
    mac.update(&[role as u8]);
    mac.update(&op_code.to_le_bytes());
    update_header_context(&mut mac, header_ctx);
    mac.update(req_nonce);
    mac.update(&responder_node_id.to_le_bytes());
    mac.update(&(inner_resp.len() as u64).to_le_bytes());
    mac.update(inner_resp);
    mac.finalize()
}

/// Prepends a `40 B` (`[responder_node_id: 8 B LE][mac: 32 B]`) `HMAC-SHA256` response
/// authenticator bound to `(role, op_code, header_ctx, req_nonce, responder_node_id)`.
#[allow(clippy::too_many_arguments)]
pub fn seal_authenticated_admin_response(
    key: &[u8; 32],
    role: ControlAuthRole,
    op_code: u16,
    header_ctx: RpcAuthHeaderContext,
    req_nonce: &[u8; 16],
    responder_node_id: u64,
    inner_resp: &[u8],
) -> Vec<u8> {
    let tag = compute_admin_response_mac(
        key,
        role,
        op_code,
        header_ctx,
        req_nonce,
        responder_node_id,
        inner_resp,
    );
    let mut out = Vec::with_capacity(CONTROL_AUTH_ADMIN_RESP_ENVELOPE_LEN + inner_resp.len());
    out.extend_from_slice(&responder_node_id.to_le_bytes());
    out.extend_from_slice(&tag);
    out.extend_from_slice(inner_resp);
    out
}

/// Verifies and strips a `40 B` `HMAC-SHA256` admin/cluster-control response authenticator bound
/// to `(role, op_code, header_ctx, req_nonce, responder_node_id)`, rejecting zero
/// `responder_node_id` and returning `(responder_node_id, inner_resp)`.
pub fn open_authenticated_admin_response<'a>(
    raw: &'a [u8],
    key: &[u8; 32],
    role: ControlAuthRole,
    op_code: u16,
    header_ctx: RpcAuthHeaderContext,
    req_nonce: &[u8; 16],
) -> Result<(u64, &'a [u8])> {
    if raw.len() < CONTROL_AUTH_ADMIN_RESP_ENVELOPE_LEN {
        return Err(ZulufsError::PermissionDenied(
            "admin RPC response missing valid authentication MAC".into(),
        ));
    }
    let responder_node_id = u64::from_le_bytes(raw[..8].try_into().expect("8 bytes"));
    if responder_node_id == 0 {
        return Err(ZulufsError::PermissionDenied(
            "admin RPC response responder_node_id must be non-zero".into(),
        ));
    }
    let claimed_mac: [u8; 32] = raw[8..CONTROL_AUTH_ADMIN_RESP_ENVELOPE_LEN]
        .try_into()
        .expect("32 bytes");
    let inner_resp = &raw[CONTROL_AUTH_ADMIN_RESP_ENVELOPE_LEN..];
    let expected_mac = compute_admin_response_mac(
        key,
        role,
        op_code,
        header_ctx,
        req_nonce,
        responder_node_id,
        inner_resp,
    );
    if !ct_eq_32(&claimed_mac, &expected_mac) {
        return Err(ZulufsError::PermissionDenied(
            "admin RPC response HMAC-SHA256 verification failed".into(),
        ));
    }
    Ok((responder_node_id, inner_resp))
}

fn generate_csprng_secret(domain: &[u8]) -> [u8; 32] {
    let mut h = Sha256::new();
    h.update(b"zulufs-ephemeral-process-secret-v1:");
    h.update(domain);
    h.update(&current_wall_ms().to_le_bytes());

    #[cfg(unix)]
    if let Ok(mut f) = std::fs::File::open("/dev/urandom") {
        use std::io::Read as _;
        let mut os_rand = [0u8; 32];
        if f.read_exact(&mut os_rand).is_ok() {
            h.update(&os_rand);
        }
    }

    // Mix 4 independent OS-seeded `RandomState` instances as defense-in-depth across all platforms.
    for round in 0..4u64 {
        let rs = RandomState::new();
        let mut hasher = rs.build_hasher();
        hasher.write_u64(round);
        h.update(&hasher.finish().to_le_bytes());
    }
    h.finalize()
}

/// Per-process OS-CSPRNG default node secret used when `ZULUFS_NODE_AUTH_TOKEN` is unset during
/// in-process library/integration tests (ensuring `MetaRpcHandler` is NEVER unauthenticated).
pub fn default_node_auth_secret() -> [u8; 32] {
    if let Ok(env_val) = std::env::var("ZULUFS_NODE_AUTH_TOKEN")
        && let Ok(parsed) = secret_from_token_str(&env_val)
    {
        return parsed;
    }
    static NODE_SECRET: OnceLock<[u8; 32]> = OnceLock::new();
    *NODE_SECRET.get_or_init(|| generate_csprng_secret(b"node-role"))
}

/// Per-process OS-CSPRNG default operator-admin secret (strictly distinct from [`default_node_auth_secret`]).
pub fn default_admin_auth_secret() -> [u8; 32] {
    if let Ok(env_val) = std::env::var("ZULUFS_ADMIN_AUTH_TOKEN")
        && let Ok(parsed) = secret_from_token_str(&env_val)
    {
        return parsed;
    }
    static ADMIN_SECRET: OnceLock<[u8; 32]> = OnceLock::new();
    *ADMIN_SECRET.get_or_init(|| generate_csprng_secret(b"operator-admin-role"))
}

/// Optional break-glass secret from `ZULUFS_BREAK_GLASS_TOKEN` (`None` by default so destructive
/// `--force` drain is closed by default until explicitly provisioned!).
pub fn default_break_glass_auth_secret() -> Option<[u8; 32]> {
    std::env::var("ZULUFS_BREAK_GLASS_TOKEN")
        .ok()
        .and_then(|val| secret_from_token_str(&val).ok())
}

/// Exact fixed byte length of an encoded [`WriteCapToken`] prefix (`8 B inode_id + 4 B chunk_index
/// + 4 B chain_id + 4 B truncate_seq + 4 B flags + 8 B cap_gen + 8 B shard_cap_epoch
/// + 8 B paid_byte_limit + 8 B expires_at_ms + 64 B Ed25519 signature`).
pub const WRITE_CAP_TOKEN_LEN: usize = 120;

/// Encoded byte length of [`seal_storage_peer_payload`] (`1 B role + 8 B sender + 8 B timestamp_ms
/// + 16 B nonce + 64 B Ed25519 signature`).
pub const STORAGE_PEER_AUTH_ENVELOPE_LEN: usize = 1 + 8 + 8 + 16 + 64;

/// Capability flag authorizing writes up to the reserved chunk boundary without a finite quota cap
/// (still bounded by `paid_byte_limit` carrying the reserved watermark at signing time).
pub const WRITE_CAP_FLAG_UNLIMITED: u32 = 1 << 0;

/// Capability flag separating redirect-hydration authorization (`CraqHydrateRedirect`) from normal
/// chunk write capabilities (`StorageWriteChunk`, `StorageStreamSubblock`, `StorageTombstoneRedirected`).
pub const WRITE_CAP_FLAG_REDIRECT_HYDRATE: u32 = 1 << 1;

const WRITE_CAP_VALID_FLAGS: u32 = WRITE_CAP_FLAG_UNLIMITED | WRITE_CAP_FLAG_REDIRECT_HYDRATE;

/// Default TTL (`15 s`) for finite-quota paid-range write capabilities.
pub const DEFAULT_FINITE_WRITE_CAP_TTL_MS: u64 = 15_000;

/// Default TTL (`60 s`) for unlimited-quota write capabilities.
pub const DEFAULT_UNLIMITED_WRITE_CAP_TTL_MS: u64 = 60_000;

/// Sender identity authenticated inside a `StoragePeer` Ed25519 envelope.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StoragePeerSender {
    /// Control-plane `MetaServer` leader holding the cluster `node_secret`.
    Meta,
    /// Storage target authenticating with its own per-target derived Ed25519 seed.
    Target(TargetId),
}

impl StoragePeerSender {
    #[inline]
    fn to_wire(self) -> u64 {
        match self {
            Self::Meta => 0,
            Self::Target(id) => u64::from(id.0),
        }
    }

    #[inline]
    fn from_wire(raw: u64) -> Result<Self> {
        if raw == 0 {
            return Ok(Self::Meta);
        }
        let tid = u32::try_from(raw).map_err(|_| {
            ZulufsError::PermissionDenied("storage-peer sender target_id out of range".into())
        })?;
        Ok(Self::Target(TargetId(tid)))
    }
}

/// Derives the 32-byte Ed25519 signing seed kept strictly inside `MetaServer` leaders to sign
/// [`WriteCapToken`] v4 capabilities.
pub fn derive_write_cap_signing_seed(node_secret: &[u8; 32]) -> [u8; 32] {
    HmacSha256::compute(node_secret, b"zulufs-write-cap-ed25519-seed-v1\0")
}

/// Derives the 32-byte Ed25519 public verifying key distributed to `StorageRpcServer` targets to
/// verify [`WriteCapToken`] v4 capabilities without giving targets signing authority.
pub fn derive_write_cap_verifying_key(node_secret: &[u8; 32]) -> [u8; 32] {
    let mut seed = derive_write_cap_signing_seed(node_secret);
    let pk = crate::ed25519::ed25519_public_key(&seed);
    seed.fill(0);
    std::sync::atomic::compiler_fence(Ordering::SeqCst);
    pk
}

/// Applies a self-inverse XOR pad derived from `(target_admission_key, mask_nonce)` so
/// `PlacementGetWriteCapKey` never transmits the verifying key in plaintext on the wire.
pub fn mask_write_cap_key_for_target(
    target_admission_key: &[u8; 32],
    mask_nonce: &[u8; 16],
    key_or_masked: &[u8; 32],
) -> [u8; 32] {
    let mut mac = HmacSha256::new(target_admission_key);
    mac.update(b"zulufs-write-cap-transport-mask-v1\0");
    mac.update(mask_nonce);
    let pad = mac.finalize();
    let mut out = [0u8; 32];
    for i in 0..32 {
        out[i] = key_or_masked[i] ^ pad[i];
    }
    out
}

/// Derives the 32-byte Ed25519 signing seed kept strictly inside `MetaServer` leaders to sign
/// Meta-to-storage destructive and revocation RPCs (`StorageDeleteChunk`, `StorageTruncateChunk`,
/// `StorageTombstoneRedirected`, `StorageRevokeWriteCap`).
pub fn derive_meta_storage_signing_seed(node_secret: &[u8; 32]) -> [u8; 32] {
    HmacSha256::compute(node_secret, b"zulufs-meta-storage-ed25519-seed-v1\0")
}

/// Derives the 32-byte Ed25519 public verifying key distributed to `StorageRpcServer` targets to
/// authenticate Meta-originated `StoragePeer` commands.
pub fn derive_meta_storage_verifying_key(node_secret: &[u8; 32]) -> [u8; 32] {
    let mut seed = derive_meta_storage_signing_seed(node_secret);
    let pk = crate::ed25519::ed25519_public_key(&seed);
    seed.fill(0);
    std::sync::atomic::compiler_fence(Ordering::SeqCst);
    pk
}

/// Derives the 32-byte Ed25519 signing seed owned strictly by a single storage target from its
/// per-target admission credential (`zulufs-target-v1:<64-hex>`).
pub fn derive_target_peer_signing_seed(target_admission_key: &[u8; 32]) -> [u8; 32] {
    HmacSha256::compute(
        target_admission_key,
        b"zulufs-target-peer-ed25519-seed-v1\0",
    )
}

/// Derives the 32-byte Ed25519 public verifying key for a storage target from its per-target
/// admission credential.
pub fn derive_target_peer_verifying_key(target_admission_key: &[u8; 32]) -> [u8; 32] {
    let mut seed = derive_target_peer_signing_seed(target_admission_key);
    let pk = crate::ed25519::ed25519_public_key(&seed);
    seed.fill(0);
    std::sync::atomic::compiler_fence(Ordering::SeqCst);
    pk
}

/// Applies a self-inverse XOR pad derived from `(target_admission_key, mask_nonce)` so
/// `PlacementGetPeerAuthKey` never transmits Meta's verifying key in plaintext on the wire.
pub fn mask_storage_peer_key_for_target(
    target_admission_key: &[u8; 32],
    mask_nonce: &[u8; 16],
    key_or_masked: &[u8; 32],
) -> [u8; 32] {
    let mut mac = HmacSha256::new(target_admission_key);
    mac.update(b"zulufs-storage-peer-transport-mask-v1\0");
    mac.update(mask_nonce);
    let pad = mac.finalize();
    let mut out = [0u8; 32];
    for i in 0..32 {
        out[i] = key_or_masked[i] ^ pad[i];
    }
    out
}

const STORAGE_PEER_SIGN_DOMAIN: &[u8] = b"zulufs-storage-peer-ed25519-v1\0";
const STORAGE_PEER_SIGN_MSG_LEN: usize = 31 + 1 + 8 + 4 + 2 + 40 + 8 + 16 + 32;

#[allow(clippy::too_many_arguments)]
fn compute_storage_peer_sign_msg(
    sender: StoragePeerSender,
    dest_target_id: TargetId,
    op_code: u16,
    header_ctx: RpcAuthHeaderContext,
    timestamp_ms: u64,
    nonce: &[u8; 16],
    inner_payload: &[u8],
) -> [u8; STORAGE_PEER_SIGN_MSG_LEN] {
    let digest = sha256(inner_payload);
    let mut msg = [0u8; STORAGE_PEER_SIGN_MSG_LEN];
    let mut off = 0usize;
    msg[off..off + STORAGE_PEER_SIGN_DOMAIN.len()].copy_from_slice(STORAGE_PEER_SIGN_DOMAIN);
    off += STORAGE_PEER_SIGN_DOMAIN.len();
    msg[off] = ControlAuthRole::StoragePeer as u8;
    off += 1;
    msg[off..off + 8].copy_from_slice(&sender.to_wire().to_le_bytes());
    off += 8;
    msg[off..off + 4].copy_from_slice(&dest_target_id.0.to_le_bytes());
    off += 4;
    msg[off..off + 2].copy_from_slice(&op_code.to_le_bytes());
    off += 2;
    msg[off..off + 4].copy_from_slice(&header_ctx.bound_flags.to_le_bytes());
    off += 4;
    msg[off..off + 8].copy_from_slice(&header_ctx.chain_epoch.to_le_bytes());
    off += 8;
    msg[off..off + 8].copy_from_slice(&header_ctx.prev_chunk_epoch.to_le_bytes());
    off += 8;
    msg[off..off + 8].copy_from_slice(&header_ctx.prev_chunk_seq.to_le_bytes());
    off += 8;
    msg[off..off + 4].copy_from_slice(&header_ctx.trailer_len.to_le_bytes());
    off += 4;
    msg[off..off + 8].copy_from_slice(&header_ctx.reserved.to_le_bytes());
    off += 8;
    msg[off..off + 8].copy_from_slice(&timestamp_ms.to_le_bytes());
    off += 8;
    msg[off..off + 16].copy_from_slice(nonce);
    off += 16;
    msg[off..off + 32].copy_from_slice(&digest);
    off += 32;
    debug_assert_eq!(off, STORAGE_PEER_SIGN_MSG_LEN);
    msg
}

/// Prepends a `97 B` sender-scoped, destination-bound Ed25519 `StoragePeer` envelope using an
/// explicit `nonce`.
#[allow(clippy::too_many_arguments)]
pub fn seal_storage_peer_payload_with_nonce(
    sender: StoragePeerSender,
    sender_signing_seed: &[u8; 32],
    dest_target_id: TargetId,
    op_code: u16,
    header_ctx: RpcAuthHeaderContext,
    timestamp_ms: u64,
    nonce: [u8; 16],
    inner_payload: &[u8],
) -> Vec<u8> {
    assert!(
        sender != StoragePeerSender::Target(TargetId(0)),
        "TargetId(0) is reserved for StoragePeerSender::Meta"
    );
    let msg = compute_storage_peer_sign_msg(
        sender,
        dest_target_id,
        op_code,
        header_ctx,
        timestamp_ms,
        &nonce,
        inner_payload,
    );
    let sig = crate::ed25519::ed25519_sign(sender_signing_seed, &msg);
    let mut out = Vec::with_capacity(STORAGE_PEER_AUTH_ENVELOPE_LEN + inner_payload.len());
    out.push(ControlAuthRole::StoragePeer as u8);
    out.extend_from_slice(&sender.to_wire().to_le_bytes());
    out.extend_from_slice(&timestamp_ms.to_le_bytes());
    out.extend_from_slice(&nonce);
    out.extend_from_slice(&sig);
    out.extend_from_slice(inner_payload);
    out
}

/// Prepends a `97 B` sender-scoped, destination-bound Ed25519 `StoragePeer` envelope with a fresh
/// random 128-bit single-use nonce.
#[allow(clippy::too_many_arguments)]
pub fn seal_storage_peer_payload(
    sender: StoragePeerSender,
    sender_signing_seed: &[u8; 32],
    dest_target_id: TargetId,
    op_code: u16,
    header_ctx: RpcAuthHeaderContext,
    timestamp_ms: u64,
    inner_payload: &[u8],
) -> Vec<u8> {
    seal_storage_peer_payload_with_nonce(
        sender,
        sender_signing_seed,
        dest_target_id,
        op_code,
        header_ctx,
        timestamp_ms,
        random_auth_nonce(),
        inner_payload,
    )
}

/// Verifies and strips a `97 B` sender-scoped, destination-bound Ed25519 `StoragePeer` envelope,
/// returning `(sender, timestamp_ms, nonce, inner_payload)`.
#[allow(clippy::too_many_arguments)]
pub fn open_storage_peer_payload<F>(
    raw: &[u8],
    op_code: u16,
    header_ctx: RpcAuthHeaderContext,
    dest_target_id: TargetId,
    now_wall_ms: u64,
    max_skew_ms: u64,
    resolve_verifying_key: F,
) -> Result<(StoragePeerSender, u64, [u8; 16], &[u8])>
where
    F: FnOnce(StoragePeerSender) -> Result<[u8; 32]>,
{
    if raw.len() < STORAGE_PEER_AUTH_ENVELOPE_LEN {
        return Err(ZulufsError::PermissionDenied(
            "storage-peer RPC missing valid Ed25519 authentication envelope".into(),
        ));
    }
    if raw[0] != ControlAuthRole::StoragePeer as u8 {
        return Err(ZulufsError::PermissionDenied(format!(
            "unexpected storage-peer auth role {}",
            raw[0]
        )));
    }
    let sender_raw = u64::from_le_bytes(raw[1..9].try_into().expect("8 bytes"));
    let sender = StoragePeerSender::from_wire(sender_raw)?;
    let timestamp_ms = u64::from_le_bytes(raw[9..17].try_into().expect("8 bytes"));
    let nonce: [u8; 16] = raw[17..33].try_into().expect("16 bytes");
    if nonce == [0u8; 16] {
        return Err(ZulufsError::PermissionDenied(
            "storage-peer auth nonce must be non-zero".into(),
        ));
    }
    let sig: [u8; 64] = raw[33..STORAGE_PEER_AUTH_ENVELOPE_LEN]
        .try_into()
        .expect("64 bytes");
    let inner_payload = &raw[STORAGE_PEER_AUTH_ENVELOPE_LEN..];

    let skew = now_wall_ms.abs_diff(timestamp_ms);
    if skew > max_skew_ms {
        return Err(ZulufsError::PermissionDenied(format!(
            "expired or skewed storage-peer auth timestamp (skew {skew} ms > {max_skew_ms} ms)"
        )));
    }

    let verifying_key = resolve_verifying_key(sender)?;
    let msg = compute_storage_peer_sign_msg(
        sender,
        dest_target_id,
        op_code,
        header_ctx,
        timestamp_ms,
        &nonce,
        inner_payload,
    );
    if !crate::ed25519::ed25519_verify(&verifying_key, &msg, &sig) {
        return Err(ZulufsError::PermissionDenied(
            "storage-peer Ed25519 signature verification failed".into(),
        ));
    }
    Ok((sender, timestamp_ms, nonce, inner_payload))
}

mod serde_bytes_64 {
    use std::fmt;

    use serde::de::{self, SeqAccess, Visitor};
    use serde::{Deserializer, Serializer};

    pub fn serialize<S>(bytes: &[u8; 64], serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        serializer.serialize_bytes(bytes)
    }

    pub fn deserialize<'de, D>(deserializer: D) -> Result<[u8; 64], D::Error>
    where
        D: Deserializer<'de>,
    {
        struct Bytes64Visitor;

        impl<'de> Visitor<'de> for Bytes64Visitor {
            type Value = [u8; 64];

            fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
                formatter.write_str("a 64-byte Ed25519 signature")
            }

            fn visit_bytes<E>(self, v: &[u8]) -> Result<Self::Value, E>
            where
                E: de::Error,
            {
                v.try_into().map_err(|_| E::invalid_length(v.len(), &self))
            }

            fn visit_seq<A>(self, mut seq: A) -> Result<Self::Value, A::Error>
            where
                A: SeqAccess<'de>,
            {
                let mut out = [0u8; 64];
                for (i, slot) in out.iter_mut().enumerate() {
                    *slot = seq
                        .next_element()?
                        .ok_or_else(|| de::Error::invalid_length(i, &self))?;
                }
                if seq.next_element::<u8>()?.is_some() {
                    return Err(de::Error::invalid_length(65, &self));
                }
                Ok(out)
            }
        }

        deserializer.deserialize_bytes(Bytes64Visitor)
    }
}

const WRITE_CAP_SIGN_DOMAIN: &[u8] = b"zulufs-write-cap-v4\0";
const WRITE_CAP_SIGN_MSG_LEN: usize = 20 + 56;

#[allow(clippy::too_many_arguments)]
fn compute_write_cap_signing_bytes(
    inode_id: InodeId,
    chunk_index: u32,
    chain_id: ChainId,
    truncate_seq: u32,
    flags: u32,
    cap_gen: u64,
    shard_cap_epoch: u64,
    paid_byte_limit: u64,
    expires_at_ms: u64,
) -> [u8; WRITE_CAP_SIGN_MSG_LEN] {
    let mut msg = [0u8; WRITE_CAP_SIGN_MSG_LEN];
    msg[0..20].copy_from_slice(WRITE_CAP_SIGN_DOMAIN);
    msg[20..28].copy_from_slice(&inode_id.as_raw().to_le_bytes());
    msg[28..32].copy_from_slice(&chunk_index.to_le_bytes());
    msg[32..36].copy_from_slice(&chain_id.0.to_le_bytes());
    msg[36..40].copy_from_slice(&truncate_seq.to_le_bytes());
    msg[40..44].copy_from_slice(&flags.to_le_bytes());
    msg[44..52].copy_from_slice(&cap_gen.to_le_bytes());
    msg[52..60].copy_from_slice(&shard_cap_epoch.to_le_bytes());
    msg[60..68].copy_from_slice(&paid_byte_limit.to_le_bytes());
    msg[68..76].copy_from_slice(&expires_at_ms.to_le_bytes());
    msg
}

/// Short-lived Ed25519 paid-range write capability signed by `MetaServer` and verified with the
/// public verifying key at the `StorageRpcServer` boundary.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct WriteCapToken {
    pub inode_id: InodeId,
    pub chunk_index: u32,
    pub chain_id: ChainId,
    pub truncate_seq: u32,
    pub flags: u32,
    pub cap_gen: u64,
    pub shard_cap_epoch: u64,
    pub paid_byte_limit: u64,
    pub expires_at_ms: u64,
    #[serde(with = "serde_bytes_64")]
    pub sig: [u8; 64],
}

impl WriteCapToken {
    /// Signs a write capability with explicit `flags` and `paid_byte_limit` watermark using the
    /// `MetaServer` Ed25519 signing seed.
    #[allow(clippy::too_many_arguments)]
    pub fn sign_with_flags(
        write_cap_signing_seed: &[u8; 32],
        inode_id: InodeId,
        chunk_index: u32,
        chain_id: ChainId,
        truncate_seq: u32,
        cap_gen: u64,
        shard_cap_epoch: u64,
        flags: u32,
        paid_byte_limit: u64,
        expires_at_ms: u64,
    ) -> Self {
        let msg = compute_write_cap_signing_bytes(
            inode_id,
            chunk_index,
            chain_id,
            truncate_seq,
            flags,
            cap_gen,
            shard_cap_epoch,
            paid_byte_limit,
            expires_at_ms,
        );
        let sig = crate::ed25519::ed25519_sign(write_cap_signing_seed, &msg);
        Self {
            inode_id,
            chunk_index,
            chain_id,
            truncate_seq,
            flags,
            cap_gen,
            shard_cap_epoch,
            paid_byte_limit,
            expires_at_ms,
            sig,
        }
    }

    /// Signs a normal write capability for `(inode_id, chunk_index, chain_id, truncate_seq,
    /// cap_gen, shard_cap_epoch)` bounded by `paid_byte_limit` (`None` sets
    /// [`WRITE_CAP_FLAG_UNLIMITED`] and `paid_byte_limit = u64::MAX`).
    #[allow(clippy::too_many_arguments)]
    pub fn sign(
        write_cap_signing_seed: &[u8; 32],
        inode_id: InodeId,
        chunk_index: u32,
        chain_id: ChainId,
        truncate_seq: u32,
        cap_gen: u64,
        shard_cap_epoch: u64,
        paid_byte_limit: Option<u64>,
        expires_at_ms: u64,
    ) -> Self {
        let (flags, limit) = match paid_byte_limit {
            Some(lim) => (0, lim),
            None => (WRITE_CAP_FLAG_UNLIMITED, u64::MAX),
        };
        Self::sign_with_flags(
            write_cap_signing_seed,
            inode_id,
            chunk_index,
            chain_id,
            truncate_seq,
            cap_gen,
            shard_cap_epoch,
            flags,
            limit,
            expires_at_ms,
        )
    }

    /// Returns `true` if this capability is not capped by a finite directory quota.
    #[inline]
    pub const fn is_unlimited(&self) -> bool {
        (self.flags & WRITE_CAP_FLAG_UNLIMITED) != 0
    }

    /// Returns `true` if this capability is scoped exclusively to `CraqHydrateRedirect`.
    #[inline]
    pub const fn is_redirect_hydrate(&self) -> bool {
        (self.flags & WRITE_CAP_FLAG_REDIRECT_HYDRATE) != 0
    }

    /// Encodes this capability into its fixed `120 B` little-endian wire prefix.
    pub fn encode_fixed(&self) -> [u8; WRITE_CAP_TOKEN_LEN] {
        let mut out = [0u8; WRITE_CAP_TOKEN_LEN];
        out[0..8].copy_from_slice(&self.inode_id.as_raw().to_le_bytes());
        out[8..12].copy_from_slice(&self.chunk_index.to_le_bytes());
        out[12..16].copy_from_slice(&self.chain_id.0.to_le_bytes());
        out[16..20].copy_from_slice(&self.truncate_seq.to_le_bytes());
        out[20..24].copy_from_slice(&self.flags.to_le_bytes());
        out[24..32].copy_from_slice(&self.cap_gen.to_le_bytes());
        out[32..40].copy_from_slice(&self.shard_cap_epoch.to_le_bytes());
        out[40..48].copy_from_slice(&self.paid_byte_limit.to_le_bytes());
        out[48..56].copy_from_slice(&self.expires_at_ms.to_le_bytes());
        out[56..120].copy_from_slice(&self.sig);
        out
    }

    /// Decodes a `120 B` fixed little-endian [`WriteCapToken`] prefix.
    pub fn decode_fixed(raw: &[u8]) -> Result<Self> {
        if raw.len() < WRITE_CAP_TOKEN_LEN {
            return Err(ZulufsError::PermissionDenied(
                "truncated write capability token prefix".into(),
            ));
        }
        let inode_raw = u64::from_le_bytes(raw[0..8].try_into().expect("8 bytes"));
        let chunk_index = u32::from_le_bytes(raw[8..12].try_into().expect("4 bytes"));
        let chain_raw = u32::from_le_bytes(raw[12..16].try_into().expect("4 bytes"));
        let truncate_seq = u32::from_le_bytes(raw[16..20].try_into().expect("4 bytes"));
        let flags = u32::from_le_bytes(raw[20..24].try_into().expect("4 bytes"));
        let cap_gen = u64::from_le_bytes(raw[24..32].try_into().expect("8 bytes"));
        let shard_cap_epoch = u64::from_le_bytes(raw[32..40].try_into().expect("8 bytes"));
        let paid_byte_limit = u64::from_le_bytes(raw[40..48].try_into().expect("8 bytes"));
        let expires_at_ms = u64::from_le_bytes(raw[48..56].try_into().expect("8 bytes"));
        let sig: [u8; 64] = raw[56..120].try_into().expect("64 bytes");
        Ok(Self {
            inode_id: InodeId::from_raw(inode_raw),
            chunk_index,
            chain_id: ChainId(chain_raw),
            truncate_seq,
            flags,
            cap_gen,
            shard_cap_epoch,
            paid_byte_limit,
            expires_at_ms,
            sig,
        })
    }

    /// Verifies flags, Ed25519 signature against `write_cap_verifying_key`,
    /// `(inode_id, chunk_index, chain_id)` binding, `WRITE_CAP_FLAG_REDIRECT_HYDRATE` separation,
    /// optional `truncate_seq`, revocation floors (`min_cap_gen`, `min_shard_cap_epoch`), expiry,
    /// and `write_end <= paid_byte_limit`.
    #[allow(clippy::too_many_arguments)]
    pub fn verify(
        &self,
        write_cap_verifying_key: &[u8; 32],
        expected_chunk: ChunkId,
        expected_chain: ChainId,
        expect_redirect_hydrate: bool,
        expected_truncate_seq: Option<u32>,
        min_cap_gen: u64,
        min_shard_cap_epoch: u64,
        write_end: u64,
        now_wall_ms: u64,
    ) -> Result<()> {
        if (self.flags & !WRITE_CAP_VALID_FLAGS) != 0 {
            return Err(ZulufsError::PermissionDenied(
                "invalid write capability flags".into(),
            ));
        }
        let msg = compute_write_cap_signing_bytes(
            self.inode_id,
            self.chunk_index,
            self.chain_id,
            self.truncate_seq,
            self.flags,
            self.cap_gen,
            self.shard_cap_epoch,
            self.paid_byte_limit,
            self.expires_at_ms,
        );
        if !crate::ed25519::ed25519_verify(write_cap_verifying_key, &msg, &self.sig) {
            return Err(ZulufsError::PermissionDenied(
                "invalid write capability signature".into(),
            ));
        }
        if self.inode_id != expected_chunk.inode_id {
            return Err(ZulufsError::PermissionDenied(
                "write capability inode mismatch".into(),
            ));
        }
        if self.chunk_index != expected_chunk.chunk_index {
            return Err(ZulufsError::PermissionDenied(
                "write capability chunk_index mismatch".into(),
            ));
        }
        if self.chain_id != expected_chain {
            return Err(ZulufsError::PermissionDenied(
                "write capability chain mismatch".into(),
            ));
        }
        if self.is_redirect_hydrate() != expect_redirect_hydrate {
            return Err(ZulufsError::PermissionDenied(
                "write capability redirect flag mismatch".into(),
            ));
        }
        if let Some(tseq) = expected_truncate_seq
            && self.truncate_seq != tseq
        {
            return Err(ZulufsError::PermissionDenied(
                "write capability truncate_seq mismatch".into(),
            ));
        }
        if self.cap_gen < min_cap_gen {
            return Err(ZulufsError::PermissionDenied(
                "write capability revoked for inode".into(),
            ));
        }
        if self.shard_cap_epoch < min_shard_cap_epoch {
            return Err(ZulufsError::PermissionDenied(
                "write capability revoked by shard quota epoch".into(),
            ));
        }
        if now_wall_ms > self.expires_at_ms {
            return Err(ZulufsError::PermissionDenied(
                "write capability expired".into(),
            ));
        }
        if write_end > self.paid_byte_limit {
            if self.is_unlimited() {
                return Err(ZulufsError::PermissionDenied(
                    "write capability reserved watermark exceeded".into(),
                ));
            }
            return Err(ZulufsError::QuotaExceeded(format!(
                "write end {write_end} exceeds signed write capability paid_byte_limit {} for {:?}",
                self.paid_byte_limit, expected_chunk.inode_id
            )));
        }
        Ok(())
    }

    /// Client-side cache check with proactive expiry refresh margin (rejects redirect-hydrate
    /// tokens from being cached/reused on normal writes).
    pub fn covers(
        &self,
        expected_chunk: ChunkId,
        expected_chain: Option<ChainId>,
        expected_truncate_seq: u32,
        write_end: u64,
        now_wall_ms: u64,
        refresh_margin_ms: u64,
    ) -> bool {
        (self.flags & !WRITE_CAP_FLAG_UNLIMITED) == 0
            && self.inode_id == expected_chunk.inode_id
            && self.chunk_index == expected_chunk.chunk_index
            && self.chain_id != ChainId(0)
            && expected_chain.is_none_or(|c| self.chain_id == c)
            && self.truncate_seq == expected_truncate_seq
            && now_wall_ms.saturating_add(refresh_margin_ms) < self.expires_at_ms
            && write_end <= self.paid_byte_limit
    }
}

/// Prepends a fixed `120 B` [`WriteCapToken`] prefix ahead of `inner_payload`.
pub fn prepend_write_cap(cap: &WriteCapToken, inner_payload: &[u8]) -> Vec<u8> {
    let encoded = cap.encode_fixed();
    let mut out = Vec::with_capacity(WRITE_CAP_TOKEN_LEN + inner_payload.len());
    out.extend_from_slice(&encoded);
    out.extend_from_slice(inner_payload);
    out
}

/// Decodes and strips the leading `120 B` [`WriteCapToken`] prefix from `raw`.
pub fn split_write_cap(raw: &[u8]) -> Result<(WriteCapToken, &[u8])> {
    let cap = WriteCapToken::decode_fixed(raw)?;
    Ok((cap, &raw[WRITE_CAP_TOKEN_LEN..]))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ids::HomeShardId;

    #[test]
    fn write_cap_token_sign_verify_and_tamper_checks() {
        let node_secret = [0x42u8; 32];
        let cap_seed = derive_write_cap_signing_seed(&node_secret);
        let cap_vk = derive_write_cap_verifying_key(&node_secret);
        let meta_seed = derive_meta_storage_signing_seed(&node_secret);
        let meta_vk = derive_meta_storage_verifying_key(&node_secret);
        assert_ne!(cap_seed, meta_seed);
        assert_ne!(cap_vk, meta_vk);
        assert_ne!(cap_vk, cap_seed);
        assert_ne!(meta_vk, meta_seed);
        let ino = InodeId::new(HomeShardId(0), 1234).expect("valid inode");
        let other_ino = InodeId::new(HomeShardId(0), 5678).expect("valid inode");
        let chunk0 = ChunkId::new(ino, 0);
        let chunk1 = ChunkId::new(ino, 1);
        let other_chunk = ChunkId::new(other_ino, 0);
        let chain1 = ChainId(1);
        let chain2 = ChainId(2);
        let now = 1_000_000u64;
        let exp = now + DEFAULT_FINITE_WRITE_CAP_TTL_MS;

        let cap = WriteCapToken::sign(&cap_seed, ino, 0, chain1, 7, 3, 5, Some(96 * 1024), exp);
        assert!(!cap.is_unlimited());
        assert!(!cap.is_redirect_hydrate());
        assert_eq!(cap.chunk_index, 0);
        assert_eq!(cap.chain_id, chain1);
        assert_eq!(cap.cap_gen, 3);
        assert_eq!(cap.shard_cap_epoch, 5);
        assert!(cap.covers(chunk0, Some(chain1), 7, 96 * 1024, now, 3_000));
        assert!(cap.covers(chunk0, None, 7, 96 * 1024, now, 3_000));
        assert!(!cap.covers(chunk0, Some(chain2), 7, 96 * 1024, now, 3_000));
        assert!(!cap.covers(chunk1, Some(chain1), 7, 96 * 1024, now, 3_000));
        assert!(!cap.covers(chunk0, Some(chain1), 7, 96 * 1024 + 1, now, 3_000));
        assert!(!cap.covers(chunk0, Some(chain1), 7, 4_096, exp - 2_000, 3_000));

        // Verify serde round-trip (both compact binary and JSON seq visitor).
        let compact = crate::codec::encode_compact(&cap).expect("encode compact");
        let compact_rt: WriteCapToken =
            crate::codec::decode_compact(&compact).expect("decode compact");
        assert_eq!(compact_rt, cap);
        let json = serde_json::to_string(&cap).expect("encode json");
        let json_rt: WriteCapToken = serde_json::from_str(&json).expect("decode json");
        assert_eq!(json_rt, cap);

        let framed = prepend_write_cap(&cap, b"payload");
        assert_eq!(framed.len(), WRITE_CAP_TOKEN_LEN + 7);
        let (decoded, rest) = split_write_cap(&framed).expect("split ok");
        assert_eq!(decoded, cap);
        assert_eq!(rest, b"payload");

        // Valid boundary and smaller write succeed using ONLY the public verifying key.
        assert!(
            decoded
                .verify(
                    &cap_vk,
                    chunk0,
                    chain1,
                    false,
                    Some(7),
                    3,
                    5,
                    96 * 1024,
                    now
                )
                .is_ok()
        );
        assert!(
            decoded
                .verify(&cap_vk, chunk0, chain1, false, Some(7), 0, 0, 4_096, exp)
                .is_ok()
        );
        assert!(
            decoded
                .verify(&cap_vk, chunk0, chain1, false, None, 3, 5, 0, now)
                .is_ok()
        );

        // Possession of the verifying key cannot forge a valid token for `cap_vk`.
        let forged_with_vk =
            WriteCapToken::sign(&cap_vk, ino, 0, chain1, 7, 3, 5, Some(96 * 1024), exp);
        assert!(matches!(
            forged_with_vk.verify(&cap_vk, chunk0, chain1, false, Some(7), 3, 5, 4_096, now),
            Err(ZulufsError::PermissionDenied(msg)) if msg.contains("invalid write capability signature")
        ));

        // chunk_index, chain_id, and redirect-hydrate flag mismatches return PermissionDenied.
        assert!(matches!(
            decoded.verify(&cap_vk, chunk1, chain1, false, Some(7), 3, 5, 4_096, now),
            Err(ZulufsError::PermissionDenied(msg)) if msg.contains("chunk_index mismatch")
        ));
        assert!(matches!(
            decoded.verify(&cap_vk, chunk0, chain2, false, Some(7), 3, 5, 4_096, now),
            Err(ZulufsError::PermissionDenied(msg)) if msg.contains("chain mismatch")
        ));
        assert!(matches!(
            decoded.verify(&cap_vk, chunk0, chain1, true, Some(7), 3, 5, 4_096, now),
            Err(ZulufsError::PermissionDenied(msg)) if msg.contains("redirect flag mismatch")
        ));

        // Range exceed returns QuotaExceeded.
        assert!(matches!(
            decoded.verify(
                &cap_vk,
                chunk0,
                chain1,
                false,
                Some(7),
                3,
                5,
                96 * 1024 + 1,
                now
            ),
            Err(ZulufsError::QuotaExceeded(_))
        ));

        // Revoked cap_gen or shard_cap_epoch -> PermissionDenied.
        assert!(matches!(
            decoded.verify(&cap_vk, chunk0, chain1, false, Some(7), 4, 5, 4_096, now),
            Err(ZulufsError::PermissionDenied(msg)) if msg.contains("revoked for inode")
        ));
        assert!(matches!(
            decoded.verify(&cap_vk, chunk0, chain1, false, Some(7), 3, 6, 4_096, now),
            Err(ZulufsError::PermissionDenied(msg)) if msg.contains("shard quota epoch")
        ));

        // Tampered limit, chain_id, chunk_index, cap_gen, shard_cap_epoch, wrong inode, wrong truncate_seq, expiry, flags, sig.
        let mut bad_limit = decoded;
        bad_limit.paid_byte_limit = 64 * 1024 * 1024;
        assert!(matches!(
            bad_limit.verify(&cap_vk, chunk0, chain1, false, Some(7), 3, 5, 4_096, now),
            Err(ZulufsError::PermissionDenied(_))
        ));
        let mut bad_chain = decoded;
        bad_chain.chain_id = chain2;
        assert!(matches!(
            bad_chain.verify(&cap_vk, chunk0, chain2, false, Some(7), 3, 5, 4_096, now),
            Err(ZulufsError::PermissionDenied(_))
        ));
        let mut bad_chunk = decoded;
        bad_chunk.chunk_index = 1;
        assert!(matches!(
            bad_chunk.verify(&cap_vk, chunk1, chain1, false, Some(7), 3, 5, 4_096, now),
            Err(ZulufsError::PermissionDenied(_))
        ));
        let mut bad_gen = decoded;
        bad_gen.cap_gen = 99;
        assert!(matches!(
            bad_gen.verify(&cap_vk, chunk0, chain1, false, Some(7), 3, 5, 4_096, now),
            Err(ZulufsError::PermissionDenied(_))
        ));
        let mut bad_epoch = decoded;
        bad_epoch.shard_cap_epoch = 99;
        assert!(matches!(
            bad_epoch.verify(&cap_vk, chunk0, chain1, false, Some(7), 3, 5, 4_096, now),
            Err(ZulufsError::PermissionDenied(_))
        ));
        let mut bad_sig = decoded;
        bad_sig.sig[0] ^= 0x01;
        assert!(matches!(
            bad_sig.verify(&cap_vk, chunk0, chain1, false, Some(7), 3, 5, 4_096, now),
            Err(ZulufsError::PermissionDenied(msg)) if msg.contains("invalid write capability signature")
        ));
        assert!(matches!(
            decoded.verify(
                &cap_vk,
                other_chunk,
                chain1,
                false,
                Some(7),
                3,
                5,
                4_096,
                now
            ),
            Err(ZulufsError::PermissionDenied(_))
        ));
        assert!(matches!(
            decoded.verify(&cap_vk, chunk0, chain1, false, Some(8), 3, 5, 4_096, now),
            Err(ZulufsError::PermissionDenied(_))
        ));
        assert!(matches!(
            decoded.verify(
                &cap_vk,
                chunk0,
                chain1,
                false,
                Some(7),
                3,
                5,
                4_096,
                exp + 1
            ),
            Err(ZulufsError::PermissionDenied(_))
        ));
        let mut bad_flags = decoded;
        bad_flags.flags = 1 << 3;
        assert!(matches!(
            bad_flags.verify(&cap_vk, chunk0, chain1, false, Some(7), 3, 5, 4_096, now),
            Err(ZulufsError::PermissionDenied(_))
        ));

        // Redirect-hydrate token is excluded from normal write cache and rejected on normal writes.
        let rcap = WriteCapToken::sign_with_flags(
            &cap_seed,
            ino,
            0,
            chain2,
            7,
            3,
            5,
            WRITE_CAP_FLAG_REDIRECT_HYDRATE,
            96 * 1024,
            exp,
        );
        assert!(rcap.is_redirect_hydrate());
        assert!(!rcap.covers(chunk0, Some(chain2), 7, 4_096, now, 3_000));
        assert!(
            rcap.verify(&cap_vk, chunk0, chain2, true, Some(7), 3, 5, 96 * 1024, now)
                .is_ok()
        );
        assert!(matches!(
            rcap.verify(&cap_vk, chunk0, chain2, false, Some(7), 3, 5, 4_096, now),
            Err(ZulufsError::PermissionDenied(msg)) if msg.contains("redirect flag mismatch")
        ));
        assert!(matches!(
            rcap.verify(&cap_vk, chunk0, chain1, true, Some(7), 3, 5, 4_096, now),
            Err(ZulufsError::PermissionDenied(msg)) if msg.contains("chain mismatch")
        ));

        // ChainId(0) placeholder token is never accepted by covers().
        let zero_chain_cap =
            WriteCapToken::sign(&cap_seed, ino, 0, ChainId(0), 7, 3, 5, Some(96 * 1024), exp);
        assert!(!zero_chain_cap.covers(chunk0, None, 7, 4_096, now, 3_000));

        // Unlimited capability with finite reserved watermark rejects writes above watermark.
        let unlim_bounded = WriteCapToken::sign_with_flags(
            &cap_seed,
            ino,
            0,
            chain1,
            7,
            2,
            4,
            WRITE_CAP_FLAG_UNLIMITED,
            64 * 1024 * 1024,
            exp,
        );
        assert!(unlim_bounded.is_unlimited());
        assert!(unlim_bounded.covers(chunk0, Some(chain1), 7, 64 * 1024 * 1024, now, 3_000));
        assert!(!unlim_bounded.covers(chunk0, Some(chain1), 7, 64 * 1024 * 1024 + 1, now, 3_000));
        assert!(
            unlim_bounded
                .verify(
                    &cap_vk,
                    chunk0,
                    chain1,
                    false,
                    Some(7),
                    2,
                    4,
                    64 * 1024 * 1024,
                    now
                )
                .is_ok()
        );
        assert!(matches!(
            unlim_bounded.verify(
                &cap_vk,
                chunk0,
                chain1,
                false,
                Some(7),
                2,
                4,
                64 * 1024 * 1024 + 1,
                now
            ),
            Err(ZulufsError::PermissionDenied(msg)) if msg.contains("write capability")
        ));

        // Plain unlimited capability (`None`) allows arbitrary write_end.
        let unlim = WriteCapToken::sign(&cap_seed, ino, 0, chain1, 7, 2, 4, None, exp);
        assert!(unlim.is_unlimited());
        assert!(
            unlim
                .verify(
                    &cap_vk,
                    chunk0,
                    chain1,
                    false,
                    Some(7),
                    2,
                    4,
                    1024 * 1024 * 1024,
                    now
                )
                .is_ok()
        );
        assert!(split_write_cap(&[0u8; WRITE_CAP_TOKEN_LEN - 1]).is_err());

        // Key transport masking is self-inverse, nonce-sensitive, and domain-separated.
        let target_key = derive_target_node_key(
            &node_secret,
            TargetId(1),
            HostId(1),
            RackId(1),
            "127.0.0.1:9000",
        );
        let nonce_a = [0x11u8; 16];
        let nonce_b = [0x22u8; 16];
        let masked = mask_write_cap_key_for_target(&target_key, &nonce_a, &cap_vk);
        assert_ne!(masked, cap_vk);
        assert_eq!(
            mask_write_cap_key_for_target(&target_key, &nonce_a, &masked),
            cap_vk
        );
        assert_ne!(
            mask_write_cap_key_for_target(&target_key, &nonce_b, &masked),
            cap_vk
        );
        let peer_masked = mask_storage_peer_key_for_target(&target_key, &nonce_a, &meta_vk);
        assert_ne!(peer_masked, meta_vk);
        assert_eq!(
            mask_storage_peer_key_for_target(&target_key, &nonce_a, &peer_masked),
            meta_vk
        );
        assert_ne!(
            mask_storage_peer_key_for_target(&target_key, &nonce_b, &peer_masked),
            meta_vk
        );
        assert_ne!(
            mask_write_cap_key_for_target(&target_key, &nonce_a, &meta_vk),
            peer_masked
        );
        assert_ne!(cap_vk, target_key);
        assert_ne!(meta_vk, target_key);
    }

    #[test]
    fn storage_peer_ed25519_sender_and_dest_binding_checks() {
        let node_secret = [0x55u8; 32];
        let meta_seed = derive_meta_storage_signing_seed(&node_secret);
        let meta_vk = derive_meta_storage_verifying_key(&node_secret);
        let t1_key = derive_target_node_key(
            &node_secret,
            TargetId(1),
            HostId(1),
            RackId(1),
            "127.0.0.1:9001",
        );
        let t2_key = derive_target_node_key(
            &node_secret,
            TargetId(2),
            HostId(1),
            RackId(1),
            "127.0.0.1:9002",
        );
        let t1_seed = derive_target_peer_signing_seed(&t1_key);
        let t1_vk = derive_target_peer_verifying_key(&t1_key);
        let t2_vk = derive_target_peer_verifying_key(&t2_key);
        let ctx = RpcAuthHeaderContext {
            bound_flags: 1,
            chain_epoch: 2,
            prev_chunk_epoch: 3,
            prev_chunk_seq: 4,
            trailer_len: 0,
            reserved: 0,
        };
        let now = 2_000_000u64;
        let sealed = seal_storage_peer_payload(
            StoragePeerSender::Target(TargetId(1)),
            &t1_seed,
            TargetId(2),
            0x0510,
            ctx,
            now,
            b"chunk-body",
        );
        assert_eq!(sealed.len(), STORAGE_PEER_AUTH_ENVELOPE_LEN + 10);
        let resolve = |s| match s {
            StoragePeerSender::Meta => Ok(meta_vk),
            StoragePeerSender::Target(TargetId(1)) => Ok(t1_vk),
            StoragePeerSender::Target(TargetId(2)) => Ok(t2_vk),
            _ => Err(ZulufsError::PermissionDenied("unknown sender".into())),
        };
        let (sender, ts, nonce, inner) =
            open_storage_peer_payload(&sealed, 0x0510, ctx, TargetId(2), now, 30_000, resolve)
                .expect("valid peer envelope");
        assert_eq!(sender, StoragePeerSender::Target(TargetId(1)));
        assert_eq!(ts, now);
        assert_ne!(nonce, [0u8; 16]);
        assert_eq!(inner, b"chunk-body");

        // Replaying to another destination target fails.
        assert!(
            open_storage_peer_payload(&sealed, 0x0510, ctx, TargetId(3), now, 30_000, resolve)
                .is_err()
        );
        // Spoofing sender field to Meta or Target(2) fails.
        let mut spoof_meta = sealed.clone();
        spoof_meta[1..9].copy_from_slice(&0u64.to_le_bytes());
        assert!(
            open_storage_peer_payload(&spoof_meta, 0x0510, ctx, TargetId(2), now, 30_000, resolve)
                .is_err()
        );
        let mut spoof_t2 = sealed.clone();
        spoof_t2[1..9].copy_from_slice(&2u64.to_le_bytes());
        assert!(
            open_storage_peer_payload(&spoof_t2, 0x0510, ctx, TargetId(2), now, 30_000, resolve)
                .is_err()
        );
        // Target signing a Meta claim cannot pass Meta verification.
        let forged_meta = seal_storage_peer_payload(
            StoragePeerSender::Meta,
            &t1_seed,
            TargetId(2),
            0x0532,
            ctx,
            now,
            b"revoke",
        );
        assert!(
            open_storage_peer_payload(&forged_meta, 0x0532, ctx, TargetId(2), now, 30_000, resolve)
                .is_err()
        );
        // Legitimate Meta envelope succeeds.
        let meta_env = seal_storage_peer_payload(
            StoragePeerSender::Meta,
            &meta_seed,
            TargetId(2),
            0x0532,
            ctx,
            now,
            b"revoke",
        );
        let (ms, _, _, mp) =
            open_storage_peer_payload(&meta_env, 0x0532, ctx, TargetId(2), now, 30_000, resolve)
                .expect("valid meta envelope");
        assert_eq!(ms, StoragePeerSender::Meta);
        assert_eq!(mp, b"revoke");
        // Out-of-range sender id (> u32::MAX) is rejected.
        let mut bad_sender = sealed;
        bad_sender[1..9].copy_from_slice(&(u64::from(u32::MAX) + 1).to_le_bytes());
        assert!(
            open_storage_peer_payload(&bad_sender, 0x0510, ctx, TargetId(2), now, 30_000, resolve)
                .is_err()
        );
    }
}
