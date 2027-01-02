//! Pure-Rust RFC 8032 Ed25519 signing/verification and FIPS 180-4 SHA-512 (zero external deps,
//! zero `unsafe` blocks).
//!
//! Used by `zulufs-common::auth` so `StorageTarget` nodes receive only public Ed25519 verifying
//! keys for `WriteCapToken` v4 and Meta-issued control commands, and per-sender Ed25519 keys for
//! `StoragePeer` replication RPCs.

use std::sync::atomic::{Ordering, compiler_fence};

/// Encoded byte length of an Ed25519 public verifying key.
pub const ED25519_PUBLIC_KEY_LEN: usize = 32;
/// Encoded byte length of an Ed25519 signature.
pub const ED25519_SIGNATURE_LEN: usize = 64;

const SHA512_H0: [u64; 8] = [
    0x6a09e667f3bcc908,
    0xbb67ae8584caa73b,
    0x3c6ef372fe94f82b,
    0xa54ff53a5f1d36f1,
    0x510e527fade682d1,
    0x9b05688c2b3e6c1f,
    0x1f83d9abfb41bd6b,
    0x5be0cd19137e2179,
];

const SHA512_K: [u64; 80] = [
    0x428a2f98d728ae22,
    0x7137449123ef65cd,
    0xb5c0fbcfec4d3b2f,
    0xe9b5dba58189dbbc,
    0x3956c25bf348b538,
    0x59f111f1b605d019,
    0x923f82a4af194f9b,
    0xab1c5ed5da6d8118,
    0xd807aa98a3030242,
    0x12835b0145706fbe,
    0x243185be4ee4b28c,
    0x550c7dc3d5ffb4e2,
    0x72be5d74f27b896f,
    0x80deb1fe3b1696b1,
    0x9bdc06a725c71235,
    0xc19bf174cf692694,
    0xe49b69c19ef14ad2,
    0xefbe4786384f25e3,
    0x0fc19dc68b8cd5b5,
    0x240ca1cc77ac9c65,
    0x2de92c6f592b0275,
    0x4a7484aa6ea6e483,
    0x5cb0a9dcbd41fbd4,
    0x76f988da831153b5,
    0x983e5152ee66dfab,
    0xa831c66d2db43210,
    0xb00327c898fb213f,
    0xbf597fc7beef0ee4,
    0xc6e00bf33da88fc2,
    0xd5a79147930aa725,
    0x06ca6351e003826f,
    0x142929670a0e6e70,
    0x27b70a8546d22ffc,
    0x2e1b21385c26c926,
    0x4d2c6dfc5ac42aed,
    0x53380d139d95b3df,
    0x650a73548baf63de,
    0x766a0abb3c77b2a8,
    0x81c2c92e47edaee6,
    0x92722c851482353b,
    0xa2bfe8a14cf10364,
    0xa81a664bbc423001,
    0xc24b8b70d0f89791,
    0xc76c51a30654be30,
    0xd192e819d6ef5218,
    0xd69906245565a910,
    0xf40e35855771202a,
    0x106aa07032bbd1b8,
    0x19a4c116b8d2d0c8,
    0x1e376c085141ab53,
    0x2748774cdf8eeb99,
    0x34b0bcb5e19b48a8,
    0x391c0cb3c5c95a63,
    0x4ed8aa4ae3418acb,
    0x5b9cca4f7763e373,
    0x682e6ff3d6b2b8a3,
    0x748f82ee5defb2fc,
    0x78a5636f43172f60,
    0x84c87814a1f0ab72,
    0x8cc702081a6439ec,
    0x90befffa23631e28,
    0xa4506cebde82bde9,
    0xbef9a3f7b2c67915,
    0xc67178f2e372532b,
    0xca273eceea26619c,
    0xd186b8c721c0c207,
    0xeada7dd6cde0eb1e,
    0xf57d4f7fee6ed178,
    0x06f067aa72176fba,
    0x0a637dc5a2c898a6,
    0x113f9804bef90dae,
    0x1b710b35131c471b,
    0x28db77f523047d84,
    0x32caab7b40c72493,
    0x3c9ebe0a15c9bebc,
    0x431d67c49c100d4c,
    0x4cc5d4becb3e42b6,
    0x597f299cfc657e2a,
    0x5fcb6fab3ad6faec,
    0x6c44198c4a475817,
];

/// Streaming FIPS 180-4 SHA-512 state.
#[derive(Clone)]
pub struct Sha512 {
    state: [u64; 8],
    block: [u8; 128],
    block_len: usize,
    total_len: u128,
}

impl Default for Sha512 {
    fn default() -> Self {
        Self::new()
    }
}

impl Sha512 {
    /// Creates a new SHA-512 hasher.
    pub const fn new() -> Self {
        Self {
            state: SHA512_H0,
            block: [0u8; 128],
            block_len: 0,
            total_len: 0,
        }
    }

    /// Feeds bytes into the hasher.
    pub fn update(&mut self, mut data: &[u8]) {
        self.total_len = self.total_len.wrapping_add(data.len() as u128);
        if self.block_len > 0 {
            let take = (128 - self.block_len).min(data.len());
            self.block[self.block_len..self.block_len + take].copy_from_slice(&data[..take]);
            self.block_len += take;
            data = &data[take..];
            if self.block_len == 128 {
                let full = self.block;
                compress_sha512_block(&mut self.state, &full);
                self.block_len = 0;
            }
        }
        while data.len() >= 128 {
            let full: [u8; 128] = data[..128].try_into().expect("128 bytes");
            compress_sha512_block(&mut self.state, &full);
            data = &data[128..];
        }
        if !data.is_empty() {
            self.block[..data.len()].copy_from_slice(data);
            self.block_len = data.len();
        }
    }

    /// Finalizes the digest and returns the 64-byte SHA-512 hash.
    pub fn finalize(mut self) -> [u8; 64] {
        let bit_len = self.total_len.wrapping_mul(8);
        self.block[self.block_len] = 0x80;
        self.block_len += 1;
        if self.block_len > 112 {
            self.block[self.block_len..128].fill(0);
            let full = self.block;
            compress_sha512_block(&mut self.state, &full);
            self.block_len = 0;
        }
        self.block[self.block_len..112].fill(0);
        self.block[112..128].copy_from_slice(&bit_len.to_be_bytes());
        let last = self.block;
        compress_sha512_block(&mut self.state, &last);

        let mut out = [0u8; 64];
        for (i, &word) in self.state.iter().enumerate() {
            out[i * 8..(i + 1) * 8].copy_from_slice(&word.to_be_bytes());
        }
        self.state.fill(0);
        self.block.fill(0);
        compiler_fence(Ordering::SeqCst);
        out
    }
}

fn compress_sha512_block(state: &mut [u64; 8], block: &[u8; 128]) {
    let mut w = [0u64; 80];
    for i in 0..16 {
        w[i] = u64::from_be_bytes(block[i * 8..(i + 1) * 8].try_into().expect("8 bytes"));
    }
    for i in 16..80 {
        let s0 = w[i - 15].rotate_right(1) ^ w[i - 15].rotate_right(8) ^ (w[i - 15] >> 7);
        let s1 = w[i - 2].rotate_right(19) ^ w[i - 2].rotate_right(61) ^ (w[i - 2] >> 6);
        w[i] = w[i - 16]
            .wrapping_add(s0)
            .wrapping_add(w[i - 7])
            .wrapping_add(s1);
    }

    let [mut a, mut b, mut c, mut d, mut e, mut f, mut g, mut h] = *state;
    for i in 0..80 {
        let s1 = e.rotate_right(14) ^ e.rotate_right(18) ^ e.rotate_right(41);
        let ch = (e & f) ^ ((!e) & g);
        let t1 = h
            .wrapping_add(s1)
            .wrapping_add(ch)
            .wrapping_add(SHA512_K[i])
            .wrapping_add(w[i]);
        let s0 = a.rotate_right(28) ^ a.rotate_right(34) ^ a.rotate_right(39);
        let maj = (a & b) ^ (a & c) ^ (b & c);
        let t2 = s0.wrapping_add(maj);

        h = g;
        g = f;
        f = e;
        e = d.wrapping_add(t1);
        d = c;
        c = b;
        b = a;
        a = t1.wrapping_add(t2);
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

/// Computes `SHA-512(data)`.
#[inline]
pub fn sha512(data: &[u8]) -> [u8; 64] {
    let mut h = Sha512::new();
    h.update(data);
    h.finalize()
}

// =========================================================================
// GF(2^255 - 19) field element in 5 x 51-bit limbs
// =========================================================================

const LIMB_MASK: u64 = (1u64 << 51) - 1;

#[derive(Clone, Copy)]
struct Fe([u64; 5]);

impl Fe {
    const ZERO: Self = Self([0, 0, 0, 0, 0]);
    const ONE: Self = Self([1, 0, 0, 0, 0]);

    #[inline]
    fn reduce(mut h: [u64; 5]) -> Self {
        let mut c = h[0] >> 51;
        h[0] &= LIMB_MASK;
        h[1] += c;
        c = h[1] >> 51;
        h[1] &= LIMB_MASK;
        h[2] += c;
        c = h[2] >> 51;
        h[2] &= LIMB_MASK;
        h[3] += c;
        c = h[3] >> 51;
        h[3] &= LIMB_MASK;
        h[4] += c;
        c = h[4] >> 51;
        h[4] &= LIMB_MASK;
        h[0] += c * 19;
        c = h[0] >> 51;
        h[0] &= LIMB_MASK;
        h[1] += c;
        Self(h)
    }

    #[inline]
    fn add(&self, rhs: &Self) -> Self {
        Self::reduce([
            self.0[0] + rhs.0[0],
            self.0[1] + rhs.0[1],
            self.0[2] + rhs.0[2],
            self.0[3] + rhs.0[3],
            self.0[4] + rhs.0[4],
        ])
    }

    #[inline]
    fn sub(&self, rhs: &Self) -> Self {
        // Add 2 * p so every limb stays strictly non-negative before reduction.
        Self::reduce([
            self.0[0] + 0x000f_ffff_ffff_ffda - rhs.0[0],
            self.0[1] + 0x000f_ffff_ffff_fffe - rhs.0[1],
            self.0[2] + 0x000f_ffff_ffff_fffe - rhs.0[2],
            self.0[3] + 0x000f_ffff_ffff_fffe - rhs.0[3],
            self.0[4] + 0x000f_ffff_ffff_fffe - rhs.0[4],
        ])
    }

    #[inline]
    fn neg(&self) -> Self {
        Self::ZERO.sub(self)
    }

    #[inline]
    fn mul(&self, rhs: &Self) -> Self {
        let a = self.0;
        let b = rhs.0;
        let r0 = u128::from(a[0]);
        let r1 = u128::from(a[1]);
        let r2 = u128::from(a[2]);
        let r3 = u128::from(a[3]);
        let r4 = u128::from(a[4]);
        let s0 = u128::from(b[0]);
        let s1 = u128::from(b[1]);
        let s2 = u128::from(b[2]);
        let s3 = u128::from(b[3]);
        let s4 = u128::from(b[4]);

        let s1_19 = s1 * 19;
        let s2_19 = s2 * 19;
        let s3_19 = s3 * 19;
        let s4_19 = s4 * 19;

        let t0 = r0 * s0 + r1 * s4_19 + r2 * s3_19 + r3 * s2_19 + r4 * s1_19;
        let mut t1 = r0 * s1 + r1 * s0 + r2 * s4_19 + r3 * s3_19 + r4 * s2_19;
        let mut t2 = r0 * s2 + r1 * s1 + r2 * s0 + r3 * s4_19 + r4 * s3_19;
        let mut t3 = r0 * s3 + r1 * s2 + r2 * s1 + r3 * s0 + r4 * s4_19;
        let mut t4 = r0 * s4 + r1 * s3 + r2 * s2 + r3 * s1 + r4 * s0;

        let mut c = t0 >> 51;
        let h0 = (t0 as u64) & LIMB_MASK;
        t1 += c;
        c = t1 >> 51;
        let h1 = (t1 as u64) & LIMB_MASK;
        t2 += c;
        c = t2 >> 51;
        let h2 = (t2 as u64) & LIMB_MASK;
        t3 += c;
        c = t3 >> 51;
        let h3 = (t3 as u64) & LIMB_MASK;
        t4 += c;
        c = t4 >> 51;
        let h4 = (t4 as u64) & LIMB_MASK;
        let mut t0_fin = u128::from(h0) + c * 19;
        c = t0_fin >> 51;
        let h0_fin = (t0_fin as u64) & LIMB_MASK;
        t0_fin = u128::from(h1) + c;
        let h1_fin = (t0_fin as u64) & LIMB_MASK;
        let h2_fin = h2 + ((t0_fin >> 51) as u64);

        Self::reduce([h0_fin, h1_fin, h2_fin, h3, h4])
    }

    #[inline]
    fn sq(&self) -> Self {
        self.mul(self)
    }

    #[inline]
    fn sq_n(&self, n: usize) -> Self {
        let mut out = *self;
        for _ in 0..n {
            out = out.sq();
        }
        out
    }

    /// Computes `self^((p - 5) / 8) = self^(2^252 - 3)`.
    fn pow22523(&self) -> Self {
        let t0 = self.sq();
        let t1 = t0.sq_n(2);
        let t2 = self.mul(&t1);
        let t3 = t0.mul(&t2);
        let t4 = t3.sq();
        let t5 = t2.mul(&t4);
        let t6 = t5.sq_n(5);
        let t7 = t6.mul(&t5);
        let t8 = t7.sq_n(10);
        let t9 = t8.mul(&t7);
        let t10 = t9.sq_n(20);
        let t11 = t10.mul(&t9);
        let t12 = t11.sq_n(10);
        let t13 = t12.mul(&t7);
        let t14 = t13.sq_n(50);
        let t15 = t14.mul(&t13);
        let t16 = t15.sq_n(100);
        let t17 = t16.mul(&t15);
        let t18 = t17.sq_n(50);
        let t19 = t18.mul(&t13);
        let t20 = t19.sq_n(2);
        t20.mul(self)
    }

    fn to_bytes(self) -> [u8; 32] {
        let mut h = Self::reduce(self.0).0;
        // Canonical reduction mod p = 2^255 - 19 via constant-time conditional subtract.
        let mut q = (h[0] + 19) >> 51;
        q = (h[1] + q) >> 51;
        q = (h[2] + q) >> 51;
        q = (h[3] + q) >> 51;
        q = (h[4] + q) >> 51;

        h[0] += 19 * q;
        let mut c = h[0] >> 51;
        h[0] &= LIMB_MASK;
        h[1] += c;
        c = h[1] >> 51;
        h[1] &= LIMB_MASK;
        h[2] += c;
        c = h[2] >> 51;
        h[2] &= LIMB_MASK;
        h[3] += c;
        c = h[3] >> 51;
        h[3] &= LIMB_MASK;
        h[4] += c;
        h[4] &= LIMB_MASK;

        let mut out = [0u8; 32];
        let w0 = h[0] | (h[1] << 51);
        let w1 = (h[1] >> 13) | (h[2] << 38);
        let w2 = (h[2] >> 26) | (h[3] << 25);
        let w3 = (h[3] >> 39) | (h[4] << 12);
        out[0..8].copy_from_slice(&w0.to_le_bytes());
        out[8..16].copy_from_slice(&w1.to_le_bytes());
        out[16..24].copy_from_slice(&w2.to_le_bytes());
        out[24..32].copy_from_slice(&w3.to_le_bytes());
        out
    }

    fn invert(&self) -> Self {
        let t0 = self.sq();
        let t1 = t0.sq_n(2);
        let t2 = self.mul(&t1);
        let t3 = t0.mul(&t2);
        let t4 = t3.sq();
        let t5 = t2.mul(&t4);
        let t6 = t5.sq_n(5);
        let t7 = t6.mul(&t5);
        let t8 = t7.sq_n(10);
        let t9 = t8.mul(&t7);
        let t10 = t9.sq_n(20);
        let t11 = t10.mul(&t9);
        let t12 = t11.sq_n(10);
        let t13 = t12.mul(&t7);
        let t14 = t13.sq_n(50);
        let t15 = t14.mul(&t13);
        let t16 = t15.sq_n(100);
        let t17 = t16.mul(&t15);
        let t18 = t17.sq_n(50);
        let t19 = t18.mul(&t13);
        let t20 = t19.sq_n(5);
        t20.mul(&t3)
    }

    /// Strict canonical decoding rejecting any `y >= p` (including top bit set).
    fn from_bytes_strict(bytes: &[u8; 32]) -> Option<Self> {
        if (bytes[31] & 0x80) != 0 || !bytes_lt_le(bytes, &P_BYTES) {
            return None;
        }
        let w0 = u64::from_le_bytes(bytes[0..8].try_into().expect("8 bytes"));
        let w1 = u64::from_le_bytes(bytes[8..16].try_into().expect("8 bytes"));
        let w2 = u64::from_le_bytes(bytes[16..24].try_into().expect("8 bytes"));
        let w3 = u64::from_le_bytes(bytes[24..32].try_into().expect("8 bytes"));
        Some(Self([
            w0 & LIMB_MASK,
            ((w0 >> 51) | (w1 << 13)) & LIMB_MASK,
            ((w1 >> 38) | (w2 << 26)) & LIMB_MASK,
            ((w2 >> 25) | (w3 << 39)) & LIMB_MASK,
            (w3 >> 12) & LIMB_MASK,
        ]))
    }

    #[inline]
    fn ct_eq(&self, rhs: &Self) -> bool {
        let a = self.to_bytes();
        let b = rhs.to_bytes();
        let mut diff = 0u8;
        for i in 0..32 {
            diff |= a[i] ^ b[i];
        }
        std::hint::black_box(diff) == 0
    }

    #[inline]
    fn is_zero(&self) -> bool {
        self.ct_eq(&Self::ZERO)
    }

    #[inline]
    fn is_odd(&self) -> bool {
        (self.to_bytes()[0] & 1) == 1
    }

    #[inline]
    fn ct_assign(&mut self, other: &Self, choice: u64) {
        let mask = 0u64.wrapping_sub(choice & 1);
        for i in 0..5 {
            self.0[i] ^= mask & (self.0[i] ^ other.0[i]);
        }
    }
}

const P_BYTES: [u8; 32] = [
    0xed, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff,
    0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x7f,
];

const L_BYTES: [u8; 32] = [
    0xed, 0xd3, 0xf5, 0x5c, 0x1a, 0x63, 0x12, 0x58, 0xd6, 0x9c, 0xf7, 0xa2, 0xde, 0xf9, 0xde, 0x14,
    0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x10,
];

const L_LIMBS: [u64; 5] = [
    0x5812_631a_5cf5_d3ed,
    0x14de_f9de_a2f7_9cd6,
    0x0000_0000_0000_0000,
    0x1000_0000_0000_0000,
    0,
];

const D_FE: Fe = Fe([
    929_955_233_495_203,
    466_365_720_129_213,
    1_662_059_464_998_953,
    2_033_849_074_728_123,
    1_442_794_654_840_575,
]);

const D2_FE: Fe = Fe([
    1_859_910_466_990_425,
    932_731_440_258_426,
    1_072_319_116_312_658,
    1_815_898_335_770_999,
    633_789_495_995_903,
]);

const SQRT_M1_FE: Fe = Fe([
    1_718_705_420_411_056,
    234_908_883_556_509,
    2_233_514_472_574_048,
    2_117_202_627_021_982,
    765_476_049_583_133,
]);

const BX_FE: Fe = Fe([
    1_738_742_601_995_546,
    1_146_398_526_822_698,
    2_070_867_633_025_821,
    562_264_141_797_630,
    587_772_402_128_613,
]);

const BY_FE: Fe = Fe([
    1_801_439_850_948_184,
    1_351_079_888_211_148,
    450_359_962_737_049,
    900_719_925_474_099,
    1_801_439_850_948_198,
]);

const BXY_FE: Fe = Fe([
    1_841_354_044_333_475,
    16_398_895_984_059,
    755_974_180_946_558,
    900_171_276_175_154,
    1_821_297_809_914_039,
]);

#[inline]
fn bytes_lt_le(a: &[u8; 32], b: &[u8; 32]) -> bool {
    let mut lt = 0u8;
    let mut eq = 1u8;
    for i in (0..32).rev() {
        let ai = a[i];
        let bi = b[i];
        lt |= eq & u8::from(ai < bi);
        eq &= u8::from(ai == bi);
    }
    lt == 1
}

#[inline]
fn scalar_is_canonical(s: &[u8; 32]) -> bool {
    bytes_lt_le(s, &L_BYTES)
}

/// Branchless bit-by-bit reduction of a little-endian integer in `limbs` (`<= 513 bits`) mod `l`.
fn reduce_le_bytes_mod_l(input: &[u8], top_carry: u64) -> [u8; 32] {
    let mut acc = [0u64; 5];
    let mut diff = [0u64; 5];
    // Feed top carry bit first if present (from a*b + c).
    if top_carry > 0 {
        acc[0] = top_carry;
    }
    for byte_idx in (0..input.len()).rev() {
        let byte = input[byte_idx];
        for bit_idx in (0..8).rev() {
            // acc = (acc << 1) | bit
            let mut carry = u64::from((byte >> bit_idx) & 1);
            for limb in &mut acc {
                let next_carry = *limb >> 63;
                *limb = (*limb << 1) | carry;
                carry = next_carry;
            }
            // Constant-time trial subtraction: diff = acc - L
            let mut borrow = 0u64;
            for i in 0..5 {
                let (d1, b1) = acc[i].overflowing_sub(L_LIMBS[i]);
                let (d2, b2) = d1.overflowing_sub(borrow);
                diff[i] = d2;
                borrow = u64::from(b1 || b2);
            }
            // Select diff iff acc >= L (borrow == 0).
            let take = 1u64 ^ borrow;
            let mask = 0u64.wrapping_sub(take);
            for i in 0..5 {
                acc[i] ^= mask & (acc[i] ^ diff[i]);
            }
        }
    }
    let mut out = [0u8; 32];
    for i in 0..4 {
        out[i * 8..(i + 1) * 8].copy_from_slice(&acc[i].to_le_bytes());
    }
    acc.fill(0);
    diff.fill(0);
    compiler_fence(Ordering::SeqCst);
    out
}

#[inline]
fn scalar_reduce_64(bytes: &[u8; 64]) -> [u8; 32] {
    reduce_le_bytes_mod_l(bytes, 0)
}

/// Computes `(a * b + c) mod l` on 32-byte little-endian scalars.
fn scalar_muladd(a: &[u8; 32], b: &[u8; 32], c: &[u8; 32]) -> [u8; 32] {
    let mut a_limbs = [0u128; 4];
    let mut b_limbs = [0u128; 4];
    let mut c_limbs = [0u128; 4];
    for i in 0..4 {
        a_limbs[i] = u128::from(u64::from_le_bytes(
            a[i * 8..(i + 1) * 8].try_into().expect("8 bytes"),
        ));
        b_limbs[i] = u128::from(u64::from_le_bytes(
            b[i * 8..(i + 1) * 8].try_into().expect("8 bytes"),
        ));
        c_limbs[i] = u128::from(u64::from_le_bytes(
            c[i * 8..(i + 1) * 8].try_into().expect("8 bytes"),
        ));
    }
    let mut prod = [0u64; 8];
    for i in 0..4 {
        let mut carry = 0u128;
        for j in 0..4 {
            let cur = u128::from(prod[i + j]) + a_limbs[i] * b_limbs[j] + carry;
            prod[i + j] = cur as u64;
            carry = cur >> 64;
        }
        prod[i + 4] = prod[i + 4].wrapping_add(carry as u64);
    }
    let mut carry = 0u128;
    for i in 0..4 {
        let cur = u128::from(prod[i]) + c_limbs[i] + carry;
        prod[i] = cur as u64;
        carry = cur >> 64;
    }
    let mut top = 0u64;
    for limb in &mut prod[4..8] {
        let cur = u128::from(*limb) + carry;
        *limb = cur as u64;
        carry = cur >> 64;
    }
    if carry > 0 {
        top = carry as u64;
    }
    let mut prod_bytes = [0u8; 64];
    for i in 0..8 {
        prod_bytes[i * 8..(i + 1) * 8].copy_from_slice(&prod[i].to_le_bytes());
    }
    let out = reduce_le_bytes_mod_l(&prod_bytes, top);
    a_limbs.fill(0);
    b_limbs.fill(0);
    c_limbs.fill(0);
    prod.fill(0);
    prod_bytes.fill(0);
    compiler_fence(Ordering::SeqCst);
    out
}

// =========================================================================
// Twisted Edwards extended coordinates (a = -1)
// =========================================================================

#[derive(Clone, Copy)]
struct ExtPoint {
    x: Fe,
    y: Fe,
    z: Fe,
    t: Fe,
}

impl ExtPoint {
    const IDENTITY: Self = Self {
        x: Fe::ZERO,
        y: Fe::ONE,
        z: Fe::ONE,
        t: Fe::ZERO,
    };

    const BASE: Self = Self {
        x: BX_FE,
        y: BY_FE,
        z: Fe::ONE,
        t: BXY_FE,
    };

    /// Complete unified point addition (`add-2008-hwcd-3`, valid for `a = -1`).
    fn add(&self, rhs: &Self) -> Self {
        let a = self.y.sub(&self.x).mul(&rhs.y.sub(&rhs.x));
        let b = self.y.add(&self.x).mul(&rhs.y.add(&rhs.x));
        let c = self.t.mul(&D2_FE).mul(&rhs.t);
        let z1z2 = self.z.mul(&rhs.z);
        let d = z1z2.add(&z1z2);
        let e = b.sub(&a);
        let f = d.sub(&c);
        let g = d.add(&c);
        let h = b.add(&a);
        Self {
            x: e.mul(&f),
            y: g.mul(&h),
            z: f.mul(&g),
            t: e.mul(&h),
        }
    }

    /// Complete point doubling (`dbl-2008-hwcd`, valid for `a = -1`).
    fn double(&self) -> Self {
        let a = self.x.sq();
        let b = self.y.sq();
        let z2 = self.z.sq();
        let c = z2.add(&z2);
        let d = a.neg();
        let e = self.x.add(&self.y).sq().sub(&a).sub(&b);
        let g = d.add(&b);
        let f = g.sub(&c);
        let h = d.sub(&b);
        Self {
            x: e.mul(&f),
            y: g.mul(&h),
            z: f.mul(&g),
            t: e.mul(&h),
        }
    }

    #[inline]
    fn ct_assign(&mut self, other: &Self, choice: u64) {
        self.x.ct_assign(&other.x, choice);
        self.y.ct_assign(&other.y, choice);
        self.z.ct_assign(&other.z, choice);
        self.t.ct_assign(&other.t, choice);
    }

    /// Constant-time double-and-add scalar multiplication for a 32-byte little-endian scalar.
    fn scalarmult(&self, scalar: &[u8; 32]) -> Self {
        let mut acc = Self::IDENTITY;
        let mut base = *self;
        for &byte in scalar {
            for bit in 0..8 {
                let choice = u64::from((byte >> bit) & 1);
                let sum = acc.add(&base);
                acc.ct_assign(&sum, choice);
                base = base.double();
            }
        }
        acc
    }

    #[inline]
    fn scalarmult_base(scalar: &[u8; 32]) -> Self {
        Self::BASE.scalarmult(scalar)
    }

    fn to_bytes(self) -> [u8; 32] {
        let recip = self.z.invert();
        let x = self.x.mul(&recip);
        let y = self.y.mul(&recip);
        let mut out = y.to_bytes();
        out[31] |= u8::from(x.is_odd()) << 7;
        out
    }

    /// Strict RFC 8032 point decompression rejecting non-canonical `y >= p`, invalid curve points,
    /// and negative zero (`x == 0 && sign == 1`).
    fn from_bytes_strict(bytes: &[u8; 32]) -> Option<Self> {
        let sign = bytes[31] >> 7;
        let mut y_bytes = *bytes;
        y_bytes[31] &= 0x7f;
        let y = Fe::from_bytes_strict(&y_bytes)?;
        let y2 = y.sq();
        let u = y2.sub(&Fe::ONE);
        let v = D_FE.mul(&y2).add(&Fe::ONE);
        let v3 = v.sq().mul(&v);
        let v7 = v3.sq().mul(&v);
        let mut x = u.mul(&v3).mul(&u.mul(&v7).pow22523());
        let check = v.mul(&x.sq());
        if !check.ct_eq(&u) {
            x = x.mul(&SQRT_M1_FE);
            if !v.mul(&x.sq()).ct_eq(&u) {
                return None;
            }
        }
        if x.is_zero() && sign == 1 {
            return None;
        }
        if x.is_odd() != (sign == 1) {
            x = x.neg();
        }
        Some(Self {
            x,
            y,
            z: Fe::ONE,
            t: x.mul(&y),
        })
    }

    /// Returns `true` iff `self` lies in the 8-torsion small-order subgroup (`[8]self == O`).
    fn is_small_order(&self) -> bool {
        let p8 = self.double().double().double();
        p8.x.is_zero() && p8.y.ct_eq(&p8.z)
    }
}

fn expand_seed(seed: &[u8; 32]) -> ([u8; 32], [u8; 32]) {
    let mut h = sha512(seed);
    let mut a = [0u8; 32];
    let mut prefix = [0u8; 32];
    a.copy_from_slice(&h[0..32]);
    prefix.copy_from_slice(&h[32..64]);
    // RFC 8032 §5.1.5 clamping.
    a[0] &= 248;
    a[31] &= 127;
    a[31] |= 64;
    h.fill(0);
    compiler_fence(Ordering::SeqCst);
    (a, prefix)
}

/// Derives the 32-byte Ed25519 public verifying key from a 32-byte secret seed.
pub fn ed25519_public_key(seed: &[u8; 32]) -> [u8; ED25519_PUBLIC_KEY_LEN] {
    let (mut a, mut prefix) = expand_seed(seed);
    let pk = ExtPoint::scalarmult_base(&a).to_bytes();
    a.fill(0);
    prefix.fill(0);
    compiler_fence(Ordering::SeqCst);
    pk
}

/// Signs `msg` with a 32-byte Ed25519 secret seed (RFC 8032 §5.1.6 deterministic signature).
pub fn ed25519_sign(seed: &[u8; 32], msg: &[u8]) -> [u8; ED25519_SIGNATURE_LEN] {
    let (mut a, mut prefix) = expand_seed(seed);
    let pk = ExtPoint::scalarmult_base(&a).to_bytes();

    let mut r_hasher = Sha512::new();
    r_hasher.update(&prefix);
    r_hasher.update(msg);
    let mut r_hash = r_hasher.finalize();
    let mut r = scalar_reduce_64(&r_hash);
    r_hash.fill(0);
    prefix.fill(0);

    let r_bytes = ExtPoint::scalarmult_base(&r).to_bytes();

    let mut k_hasher = Sha512::new();
    k_hasher.update(&r_bytes);
    k_hasher.update(&pk);
    k_hasher.update(msg);
    let k_hash = k_hasher.finalize();
    let k = scalar_reduce_64(&k_hash);

    let s = scalar_muladd(&k, &a, &r);
    a.fill(0);
    r.fill(0);
    compiler_fence(Ordering::SeqCst);

    let mut sig = [0u8; ED25519_SIGNATURE_LEN];
    sig[0..32].copy_from_slice(&r_bytes);
    sig[32..64].copy_from_slice(&s);
    sig
}

/// Strictly verifies an RFC 8032 Ed25519 signature:
/// - rejects non-canonical `S >= l`,
/// - rejects non-canonical or invalid curve encodings of `R` and `A`,
/// - rejects small-order (8-torsion) public keys `A`,
/// - checks exact group equality `[S]B == R + [k]A`.
pub fn ed25519_verify(
    public_key: &[u8; ED25519_PUBLIC_KEY_LEN],
    msg: &[u8],
    sig: &[u8; ED25519_SIGNATURE_LEN],
) -> bool {
    let r_bytes: [u8; 32] = sig[0..32].try_into().expect("32 bytes");
    let s_bytes: [u8; 32] = sig[32..64].try_into().expect("32 bytes");
    if !scalar_is_canonical(&s_bytes) {
        return false;
    }
    let Some(a_pt) = ExtPoint::from_bytes_strict(public_key) else {
        return false;
    };
    if a_pt.is_small_order() {
        return false;
    }
    let Some(r_pt) = ExtPoint::from_bytes_strict(&r_bytes) else {
        return false;
    };

    let mut k_hasher = Sha512::new();
    k_hasher.update(&r_bytes);
    k_hasher.update(public_key);
    k_hasher.update(msg);
    let k_hash = k_hasher.finalize();
    let k = scalar_reduce_64(&k_hash);

    let lhs = ExtPoint::scalarmult_base(&s_bytes);
    let rhs = r_pt.add(&a_pt.scalarmult(&k));
    // Projective equality check avoids a field inversion while remaining exact (z != 0).
    let x_eq = lhs.x.mul(&rhs.z).ct_eq(&rhs.x.mul(&lhs.z));
    let y_eq = lhs.y.mul(&rhs.z).ct_eq(&rhs.y.mul(&lhs.z));
    x_eq && y_eq
}

#[cfg(test)]
mod tests {
    use super::*;

    fn hex_decode(s: &str) -> Vec<u8> {
        assert_eq!(s.len() % 2, 0);
        let b = s.as_bytes();
        let mut out = Vec::with_capacity(b.len() / 2);
        let nib = |c: u8| match c {
            b'0'..=b'9' => c - b'0',
            b'a'..=b'f' => c - b'a' + 10,
            b'A'..=b'F' => c - b'A' + 10,
            _ => panic!("invalid hex byte"),
        };
        for i in (0..b.len()).step_by(2) {
            out.push((nib(b[i]) << 4) | nib(b[i + 1]));
        }
        out
    }

    fn hex_32(s: &str) -> [u8; 32] {
        hex_decode(s).try_into().expect("32 bytes")
    }

    fn hex_64(s: &str) -> [u8; 64] {
        hex_decode(s).try_into().expect("64 bytes")
    }

    #[test]
    fn sha512_fips_180_4_vectors() {
        assert_eq!(
            sha512(b""),
            hex_64(
                "cf83e1357eefb8bdf1542850d66d8007d620e4050b5715dc83f4a921d36ce9ce47d0d13c5d85f2b0ff8318d2877eec2f63b931bd47417a81a538327af927da3e"
            )
        );
        assert_eq!(
            sha512(b"abc"),
            hex_64(
                "ddaf35a193617abacc417349ae20413112e6fa4e89a97ea20a9eeee64b55d39a2192992a274fc1a836ba3c23a3feebbd454d4423643ce80e2a9ac94fa54ca49f"
            )
        );
        let s896 = b"abcdefghbcdefghicdefghijdefghijkefghijklfghijklmghijklmnhijklmnoijklmnopjklmnopqklmnopqrlmnopqrsmnopqrstnopqrstu";
        assert_eq!(
            sha512(s896),
            hex_64(
                "8e959b75dae313da8cf4f72814fc143f8f7779c6eb9f7fa17299aeadb6889018501d289e4900f7e4331b99dec4b5433ac7d329eeb6dd26545e96e55b874be909"
            )
        );
        // Streaming update split across 128-byte boundary.
        let mut st = Sha512::new();
        st.update(&s896[..50]);
        st.update(&s896[50..]);
        assert_eq!(st.finalize(), sha512(s896));
    }

    #[test]
    fn ed25519_rfc8032_vectors_and_negative_checks() {
        let vectors = [
            (
                "9d61b19deffd5a60ba844af492ec2cc44449c5697b326919703bac031cae7f60",
                "",
                "d75a980182b10ab7d54bfed3c964073a0ee172f3daa62325af021a68f707511a",
                "e5564300c360ac729086e2cc806e828a84877f1eb8e5d974d873e065224901555fb8821590a33bacc61e39701cf9b46bd25bf5f0595bbe24655141438e7a100b",
            ),
            (
                "4ccd089b28ff96da9db6c346ec114e0f5b8a319f35aba624da8cf6ed4fb8a6fb",
                "72",
                "3d4017c3e843895a92b70aa74d1b7ebc9c982ccf2ec4968cc0cd55f12af4660c",
                "92a009a9f0d4cab8720e820b5f642540a2b27b5416503f8fb3762223ebdb69da085ac1e43e15996e458f3613d0f11d8c387b2eaeb4302aeeb00d291612bb0c00",
            ),
            (
                "c5aa8df43f9f837bedb7442f31dcb7b166d38535076f094b85ce3a2e0b4458f7",
                "af82",
                "fc51cd8e6218a1a38da47ed00230f0580816ed13ba3303ac5deb911548908025",
                "6291d657deec24024827e69c3abe01a30ce548a284743a445e3680d7db5ac3ac18ff9b538d16f290ae67f760984dc6594a7c15e9716ed28dc027beceea1ec40a",
            ),
        ];

        for (seed_hex, msg_hex, pk_hex, sig_hex) in vectors {
            let seed = hex_32(seed_hex);
            let msg = hex_decode(msg_hex);
            let expected_pk = hex_32(pk_hex);
            let expected_sig = hex_64(sig_hex);
            assert_eq!(ed25519_public_key(&seed), expected_pk);
            let sig = ed25519_sign(&seed, &msg);
            assert_eq!(sig, expected_sig);
            assert!(ed25519_verify(&expected_pk, &msg, &sig));

            // Bit flips in message, signature, and public key must fail.
            let mut bad_msg = msg.clone();
            if bad_msg.is_empty() {
                bad_msg.push(1);
            } else {
                bad_msg[0] ^= 1;
            }
            assert!(!ed25519_verify(&expected_pk, &bad_msg, &sig));
            let mut bad_sig = sig;
            bad_sig[0] ^= 1;
            assert!(!ed25519_verify(&expected_pk, &msg, &bad_sig));
            let mut bad_sig_s = sig;
            bad_sig_s[32] ^= 1;
            assert!(!ed25519_verify(&expected_pk, &msg, &bad_sig_s));
            let mut bad_pk = expected_pk;
            bad_pk[1] ^= 1;
            assert!(!ed25519_verify(&bad_pk, &msg, &sig));
        }

        // RFC 8032 TEST SHA(abc)
        let sha_abc_seed =
            hex_32("833fe62409237b9d62ec77587520911e9a759cec1d19755b7da901b96dca3d42");
        let sha_abc_msg = sha512(b"abc");
        let sha_abc_pk = hex_32("ec172b93ad5e563bf4932c70e1245034c35467ef2efd4d64ebf819683467e2bf");
        let sha_abc_sig = hex_64(
            "dc2a4459e7369633a52b1bf277839a00201009a3efbf3ecb69bea2186c26b58909351fc9ac90b3ecfdfbc7c66431e0303dca179c138ac17ad9bef1177331a704",
        );
        assert_eq!(ed25519_public_key(&sha_abc_seed), sha_abc_pk);
        let sig = ed25519_sign(&sha_abc_seed, &sha_abc_msg);
        assert_eq!(sig, sha_abc_sig);
        assert!(ed25519_verify(&sha_abc_pk, &sha_abc_msg, &sig));

        // Malleability check: S + l must be rejected as non-canonical.
        let mut malleated = sig;
        let mut carry = 0u16;
        for i in 0..32 {
            let sum = u16::from(malleated[32 + i]) + u16::from(L_BYTES[i]) + carry;
            malleated[32 + i] = sum as u8;
            carry = sum >> 8;
        }
        assert_eq!(carry, 0);
        assert!(!ed25519_verify(&sha_abc_pk, &sha_abc_msg, &malleated));

        // Small-order / identity / non-canonical y >= p public keys must be rejected.
        let identity = [
            1u8, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
            0, 0, 0, 0,
        ];
        assert!(!ed25519_verify(&identity, b"", &[0u8; 64]));
        assert!(!ed25519_verify(&[0u8; 32], b"", &[0u8; 64]));
        assert!(ExtPoint::from_bytes_strict(&P_BYTES).is_none());
        let mut neg_zero = identity;
        neg_zero[31] = 0x80;
        assert!(ExtPoint::from_bytes_strict(&neg_zero).is_none());
        let torsion_order2 = [
            0xec, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff,
            0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff,
            0xff, 0xff, 0xff, 0x7f,
        ];
        assert!(
            ExtPoint::from_bytes_strict(&torsion_order2)
                .unwrap()
                .is_small_order()
        );
        assert!(!ed25519_verify(&torsion_order2, b"test", &sig));
    }

    #[test]
    fn extpoint_double_matches_unified_add() {
        let b2_add = ExtPoint::BASE.add(&ExtPoint::BASE);
        let b2_dbl = ExtPoint::BASE.double();
        assert_eq!(b2_add.to_bytes(), b2_dbl.to_bytes());
        assert_eq!(
            ExtPoint::BASE.add(&ExtPoint::IDENTITY).to_bytes(),
            ExtPoint::BASE.to_bytes()
        );
    }
}
