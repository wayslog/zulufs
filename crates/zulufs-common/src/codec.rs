//! `1-Byte`-versioned compact binary `serde` codec for hot-path wire RPC payloads and
//! `serde`-persisted `RocksDB` state/log records.
//!
//! ## Wire Layout (`COMPACT_CODEC_VERSION_V1 = 0x01`)
//!
//! Every encoded buffer starts with a single version byte (`0x01`), followed by a dense
//! binary payload:
//! - `bool`: `1 B` (`0x00` / `0x01`, strictly validated on decode).
//! - `i8` / `u8`: `1 B`.
//! - `i16` / `u16`: `2 B` little-endian.
//! - `i32` / `u32` / `f32` / `char`: `4 B` little-endian (exact `4 B/elem` for `512 × u32`
//!   `CRC32C` vectors with zero varint expansion or branch overhead).
//! - `f64`: `8 B` little-endian.
//! - `u64` / `u128`: unsigned LEB128 varint (overflow-checked).
//! - `i64` / `i128`: ZigZag + unsigned LEB128 varint.
//! - `str` / `bytes`: `varint(len)` + raw slice (zero-copy borrow on decode).
//! - `Option<T>`: `1 B` tag (`0x00` = `None`, `0x01` = `Some(T)`).
//! - `enum`: `varint(variant_index: u32)` + variant payload.
//! - `struct` / `tuple`: fields in declaration order with zero field names or delimiters.
//! - `seq` / `map`: `varint(len)` + elements/entries (bounded pre-allocation against corrupt
//!   or adversarial length prefixes, plus recursion depth guard and trailing-byte rejection).
//!
//! ## Versioning & Schema Evolution Boundaries
//!
//! - [`COMPACT_CODEC_VERSION_V1`] (`0x01`) versions the **binary codec framing layer**
//!   (primitive encoding rules), not per-struct schemas.
//! - Structs are encoded positionally without field tags or per-struct length prefixes, so
//!   `#[serde(default)]` has **no** backward-compatibility effect when decoding compact binary
//!   payloads. Per-type schema evolution must use new `RpcOpCode`s, explicit versioned
//!   wrapper/struct variants, or a future tagged codec version (`0x02`).
//! - Self-describing / field-omitting `serde` attributes (`#[serde(skip_serializing_if)]`,
//!   `#[serde(flatten)]`, `#[serde(untagged)]`) are unsupported and fail fast on encode/decode.

use std::fmt;

use bytes::Bytes;
use serde::de::{
    self, DeserializeOwned, DeserializeSeed, EnumAccess, MapAccess, SeqAccess, VariantAccess,
    Visitor,
};
use serde::ser::{
    self, Serialize, SerializeMap, SerializeSeq, SerializeStruct, SerializeStructVariant,
    SerializeTuple, SerializeTupleStruct, SerializeTupleVariant,
};

use crate::error::{Result, ZulufsError};

/// `1-Byte` format version tag for compact binary codec v1.
pub const COMPACT_CODEC_VERSION_V1: u8 = 0x01;

/// Maximum nesting depth permitted during decoding to prevent stack overflow on corrupt inputs.
const MAX_DECODE_DEPTH: usize = 64;

/// Maximum collection element or byte/string length permitted during encoding and decoding
/// (`68 MiB`, matching `MAX_BULK_FRAME_BYTES`).
pub const MAX_COLLECTION_ELEMENTS: usize = 68 * 1024 * 1024;

/// Maximum cautious pre-allocation hint passed to `serde` container builders.
const MAX_SIZE_HINT: usize = 4096;

/// Maximum consecutive zero-byte elements permitted inside a single decoded sequence or map
/// (prevents CPU DoS on adversarial `Vec<()>` payloads claiming millions of elements in 5 bytes).
const MAX_ZERO_BYTE_ELEMENTS: usize = 1024;

/// Encodes `value` into a newly allocated `Vec<u8>` prefixed with [`COMPACT_CODEC_VERSION_V1`].
pub fn encode_compact<T: Serialize + ?Sized>(value: &T) -> Result<Vec<u8>> {
    let mut out = Vec::with_capacity(64);
    encode_compact_into(value, &mut out)?;
    Ok(out)
}

/// Encodes `value` directly into `out`, appending [`COMPACT_CODEC_VERSION_V1`] followed by
/// the compact binary payload. If serialization fails, `out` is truncated back to its
/// original length.
pub fn encode_compact_into<T: Serialize + ?Sized>(value: &T, out: &mut Vec<u8>) -> Result<()> {
    let start_len = out.len();
    out.push(COMPACT_CODEC_VERSION_V1);
    let mut ser = CompactSerializer { out };
    if let Err(e) = value.serialize(&mut ser) {
        out.truncate(start_len);
        return Err(ZulufsError::Codec(e.0));
    }
    Ok(())
}

/// Encodes `value` into a [`Bytes`] buffer prefixed with [`COMPACT_CODEC_VERSION_V1`].
pub fn encode_compact_bytes<T: Serialize + ?Sized>(value: &T) -> Result<Bytes> {
    encode_compact(value).map(Bytes::from)
}

/// Decodes `T` from a [`COMPACT_CODEC_VERSION_V1`]-prefixed compact binary buffer, rejecting
/// empty buffers, unsupported version bytes, truncated inputs, and trailing garbage bytes.
pub fn decode_compact<T: DeserializeOwned>(input: &[u8]) -> Result<T> {
    let (&version, body) = input
        .split_first()
        .ok_or_else(|| ZulufsError::Codec("empty compact codec buffer".to_owned()))?;
    if version != COMPACT_CODEC_VERSION_V1 {
        return Err(ZulufsError::Codec(format!(
            "unsupported compact codec version: 0x{version:02x} (expected 0x{COMPACT_CODEC_VERSION_V1:02x})"
        )));
    }
    let mut de = CompactDeserializer {
        input: body,
        pos: 0,
        depth: MAX_DECODE_DEPTH,
    };
    let value = T::deserialize(&mut de).map_err(|e| ZulufsError::Codec(e.0))?;
    if de.remaining() != 0 {
        return Err(ZulufsError::Codec(format!(
            "compact codec trailing bytes: {} unread byte(s)",
            de.remaining()
        )));
    }
    Ok(value)
}

/// Decodes a prefix `T` (supporting zero-copy borrowed `&'a str` / `&'a [u8]`) from the start of a
/// [`COMPACT_CODEC_VERSION_V1`]-prefixed compact binary buffer without decoding or allocating any
/// trailing fields.
pub fn decode_compact_prefix<'a, T: serde::Deserialize<'a>>(input: &'a [u8]) -> Result<T> {
    let (&version, body) = input
        .split_first()
        .ok_or_else(|| ZulufsError::Codec("empty compact codec buffer".to_owned()))?;
    if version != COMPACT_CODEC_VERSION_V1 {
        return Err(ZulufsError::Codec(format!(
            "unsupported compact codec version: 0x{version:02x} (expected 0x{COMPACT_CODEC_VERSION_V1:02x})"
        )));
    }
    let mut de = CompactDeserializer {
        input: body,
        pos: 0,
        depth: MAX_DECODE_DEPTH,
    };
    T::deserialize(&mut de).map_err(|e| ZulufsError::Codec(e.0))
}

/// Decodes `T` from `input`, treating an empty slice as an encoded unit `()` payload
/// (`&[COMPACT_CODEC_VERSION_V1]`). Useful for RPC frames whose success response has no body.
pub fn decode_compact_or_empty_unit<T: DeserializeOwned>(input: &[u8]) -> Result<T> {
    if input.is_empty() {
        decode_compact(&[COMPACT_CODEC_VERSION_V1])
    } else {
        decode_compact(input)
    }
}

/// Deserializes a byte vector via `deserialize_byte_buf` (single `memcpy` in compact binary
/// codecs) while still accepting JSON integer arrays via `visit_seq`.
pub fn deserialize_bytes_vec<'de, D>(deserializer: D) -> std::result::Result<Vec<u8>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    struct BytesVecVisitor;

    impl<'de> Visitor<'de> for BytesVecVisitor {
        type Value = Vec<u8>;

        fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.write_str("a byte buffer or sequence of u8")
        }

        fn visit_bytes<E: de::Error>(self, v: &[u8]) -> std::result::Result<Self::Value, E> {
            Ok(v.to_vec())
        }

        fn visit_byte_buf<E: de::Error>(self, v: Vec<u8>) -> std::result::Result<Self::Value, E> {
            Ok(v)
        }

        fn visit_seq<A: SeqAccess<'de>>(
            self,
            mut seq: A,
        ) -> std::result::Result<Self::Value, A::Error> {
            let mut out = Vec::with_capacity(seq.size_hint().unwrap_or(0).min(MAX_SIZE_HINT));
            while let Some(b) = seq.next_element::<u8>()? {
                out.push(b);
            }
            Ok(out)
        }
    }

    deserializer.deserialize_byte_buf(BytesVecVisitor)
}

/// Deserializes a byte buffer via `deserialize_bytes` and passes the borrowed slice directly to
/// `decode` without an intermediate `Vec<u8>` allocation in compact binary codecs, while still
/// accepting JSON integer arrays via `visit_seq`.
pub fn deserialize_bytes_with<'de, D, T, E>(
    deserializer: D,
    decode: impl FnOnce(&[u8]) -> std::result::Result<T, E>,
) -> std::result::Result<T, D::Error>
where
    D: serde::Deserializer<'de>,
    E: fmt::Display,
{
    struct BytesWithVisitor<F>(F);

    impl<'de, T, E, F> Visitor<'de> for BytesWithVisitor<F>
    where
        E: fmt::Display,
        F: FnOnce(&[u8]) -> std::result::Result<T, E>,
    {
        type Value = T;

        fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.write_str("a byte buffer or sequence of u8")
        }

        fn visit_bytes<Err: de::Error>(self, v: &[u8]) -> std::result::Result<Self::Value, Err> {
            (self.0)(v).map_err(Err::custom)
        }

        fn visit_seq<A: SeqAccess<'de>>(
            self,
            mut seq: A,
        ) -> std::result::Result<Self::Value, A::Error> {
            let mut out = Vec::with_capacity(seq.size_hint().unwrap_or(0).min(MAX_SIZE_HINT));
            while let Some(b) = seq.next_element::<u8>()? {
                out.push(b);
            }
            (self.0)(&out).map_err(de::Error::custom)
        }
    }

    deserializer.deserialize_bytes(BytesWithVisitor(decode))
}

/// `#[serde(with = "zulufs_common::codec::bytes_vec")]` helper for bulk `Vec<u8>` serialization.
pub mod bytes_vec {
    use serde::{Deserializer, Serializer};

    pub fn serialize<S: Serializer>(
        bytes: &[u8],
        serializer: S,
    ) -> std::result::Result<S::Ok, S::Error> {
        serializer.serialize_bytes(bytes)
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(
        deserializer: D,
    ) -> std::result::Result<Vec<u8>, D::Error> {
        super::deserialize_bytes_vec(deserializer)
    }
}

/// `#[serde(with = "zulufs_common::codec::opt_bytes")]` helper for bulk `Option<Vec<u8>>`
/// serialization (single `memcpy` in binary codecs, JSON array compatible).
pub mod opt_bytes {
    use serde::de::{self, Visitor};
    use serde::{Deserialize, Deserializer, Serialize, Serializer};
    use std::fmt;

    struct BorrowedBytes<'a>(&'a [u8]);

    impl Serialize for BorrowedBytes<'_> {
        fn serialize<S: Serializer>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error> {
            serializer.serialize_bytes(self.0)
        }
    }

    struct OwnedBytes(Vec<u8>);

    impl<'de> Deserialize<'de> for OwnedBytes {
        fn deserialize<D: Deserializer<'de>>(
            deserializer: D,
        ) -> std::result::Result<Self, D::Error> {
            super::deserialize_bytes_vec(deserializer).map(OwnedBytes)
        }
    }

    pub fn serialize<S: Serializer>(
        value: &Option<Vec<u8>>,
        serializer: S,
    ) -> std::result::Result<S::Ok, S::Error> {
        match value {
            Some(bytes) => serializer.serialize_some(&BorrowedBytes(bytes)),
            None => serializer.serialize_none(),
        }
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(
        deserializer: D,
    ) -> std::result::Result<Option<Vec<u8>>, D::Error> {
        struct OptBytesVisitor;

        impl<'de> Visitor<'de> for OptBytesVisitor {
            type Value = Option<Vec<u8>>;

            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("an optional byte buffer")
            }

            fn visit_none<E: de::Error>(self) -> std::result::Result<Self::Value, E> {
                Ok(None)
            }

            fn visit_unit<E: de::Error>(self) -> std::result::Result<Self::Value, E> {
                Ok(None)
            }

            fn visit_some<D2: Deserializer<'de>>(
                self,
                deserializer: D2,
            ) -> std::result::Result<Self::Value, D2::Error> {
                OwnedBytes::deserialize(deserializer).map(|b| Some(b.0))
            }
        }

        deserializer.deserialize_option(OptBytesVisitor)
    }
}

// ============================================================================
// Internal Error & Varint / ZigZag Primitives
// ============================================================================

#[derive(Debug)]
struct CodecError(String);

impl fmt::Display for CodecError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for CodecError {}

impl ser::Error for CodecError {
    fn custom<T: fmt::Display>(msg: T) -> Self {
        Self(msg.to_string())
    }
}

impl de::Error for CodecError {
    fn custom<T: fmt::Display>(msg: T) -> Self {
        Self(msg.to_string())
    }
}

type CResult<T> = std::result::Result<T, CodecError>;

#[inline]
fn zigzag_encode_i64(v: i64) -> u64 {
    ((v << 1) ^ (v >> 63)) as u64
}

#[inline]
fn zigzag_decode_i64(u: u64) -> i64 {
    ((u >> 1) as i64) ^ -((u & 1) as i64)
}

#[inline]
fn zigzag_encode_i128(v: i128) -> u128 {
    ((v << 1) ^ (v >> 127)) as u128
}

#[inline]
fn zigzag_decode_i128(u: u128) -> i128 {
    ((u >> 1) as i128) ^ -((u & 1) as i128)
}

#[inline]
fn write_varint_u32(out: &mut Vec<u8>, mut v: u32) {
    while v >= 0x80 {
        out.push(((v as u8) & 0x7F) | 0x80);
        v >>= 7;
    }
    out.push(v as u8);
}

#[inline]
fn write_varint_u64(out: &mut Vec<u8>, mut v: u64) {
    while v >= 0x80 {
        out.push(((v as u8) & 0x7F) | 0x80);
        v >>= 7;
    }
    out.push(v as u8);
}

#[inline]
fn write_varint_u128(out: &mut Vec<u8>, mut v: u128) {
    while v >= 0x80 {
        out.push(((v as u8) & 0x7F) | 0x80);
        v >>= 7;
    }
    out.push(v as u8);
}

#[inline]
fn check_collection_len(len: usize) -> CResult<()> {
    if len > MAX_COLLECTION_ELEMENTS {
        return Err(CodecError(format!(
            "compact codec collection length {len} exceeds limit {MAX_COLLECTION_ELEMENTS}"
        )));
    }
    Ok(())
}

// ============================================================================
// Serializer
// ============================================================================

struct CompactSerializer<'a> {
    out: &'a mut Vec<u8>,
}

enum CompactSeqSerializer<'a> {
    Known(&'a mut Vec<u8>),
    Buffered {
        parent: &'a mut Vec<u8>,
        tmp: Vec<u8>,
        count: usize,
    },
}

enum CompactMapSerializer<'a> {
    Known(&'a mut Vec<u8>),
    Buffered {
        parent: &'a mut Vec<u8>,
        tmp: Vec<u8>,
        count: usize,
    },
}

struct CompactCompoundSerializer<'a> {
    out: &'a mut Vec<u8>,
}

impl<'a> ser::Serializer for &'a mut CompactSerializer<'_> {
    type Ok = ();
    type Error = CodecError;
    type SerializeSeq = CompactSeqSerializer<'a>;
    type SerializeTuple = CompactCompoundSerializer<'a>;
    type SerializeTupleStruct = CompactCompoundSerializer<'a>;
    type SerializeTupleVariant = CompactCompoundSerializer<'a>;
    type SerializeMap = CompactMapSerializer<'a>;
    type SerializeStruct = CompactCompoundSerializer<'a>;
    type SerializeStructVariant = CompactCompoundSerializer<'a>;

    #[inline]
    fn is_human_readable(&self) -> bool {
        false
    }

    #[inline]
    fn serialize_bool(self, v: bool) -> CResult<()> {
        self.out.push(u8::from(v));
        Ok(())
    }

    #[inline]
    fn serialize_i8(self, v: i8) -> CResult<()> {
        self.out.push(v as u8);
        Ok(())
    }

    #[inline]
    fn serialize_i16(self, v: i16) -> CResult<()> {
        self.out.extend_from_slice(&v.to_le_bytes());
        Ok(())
    }

    #[inline]
    fn serialize_i32(self, v: i32) -> CResult<()> {
        self.out.extend_from_slice(&v.to_le_bytes());
        Ok(())
    }

    #[inline]
    fn serialize_i64(self, v: i64) -> CResult<()> {
        write_varint_u64(self.out, zigzag_encode_i64(v));
        Ok(())
    }

    #[inline]
    fn serialize_i128(self, v: i128) -> CResult<()> {
        write_varint_u128(self.out, zigzag_encode_i128(v));
        Ok(())
    }

    #[inline]
    fn serialize_u8(self, v: u8) -> CResult<()> {
        self.out.push(v);
        Ok(())
    }

    #[inline]
    fn serialize_u16(self, v: u16) -> CResult<()> {
        self.out.extend_from_slice(&v.to_le_bytes());
        Ok(())
    }

    #[inline]
    fn serialize_u32(self, v: u32) -> CResult<()> {
        self.out.extend_from_slice(&v.to_le_bytes());
        Ok(())
    }

    #[inline]
    fn serialize_u64(self, v: u64) -> CResult<()> {
        write_varint_u64(self.out, v);
        Ok(())
    }

    #[inline]
    fn serialize_u128(self, v: u128) -> CResult<()> {
        write_varint_u128(self.out, v);
        Ok(())
    }

    #[inline]
    fn serialize_f32(self, v: f32) -> CResult<()> {
        self.out.extend_from_slice(&v.to_bits().to_le_bytes());
        Ok(())
    }

    #[inline]
    fn serialize_f64(self, v: f64) -> CResult<()> {
        self.out.extend_from_slice(&v.to_bits().to_le_bytes());
        Ok(())
    }

    #[inline]
    fn serialize_char(self, v: char) -> CResult<()> {
        self.out.extend_from_slice(&(v as u32).to_le_bytes());
        Ok(())
    }

    #[inline]
    fn serialize_str(self, v: &str) -> CResult<()> {
        check_collection_len(v.len())?;
        write_varint_u64(self.out, v.len() as u64);
        self.out.extend_from_slice(v.as_bytes());
        Ok(())
    }

    #[inline]
    fn serialize_bytes(self, v: &[u8]) -> CResult<()> {
        check_collection_len(v.len())?;
        write_varint_u64(self.out, v.len() as u64);
        self.out.extend_from_slice(v);
        Ok(())
    }

    #[inline]
    fn serialize_none(self) -> CResult<()> {
        self.out.push(0);
        Ok(())
    }

    #[inline]
    fn serialize_some<T: Serialize + ?Sized>(self, value: &T) -> CResult<()> {
        self.out.push(1);
        value.serialize(self)
    }

    #[inline]
    fn serialize_unit(self) -> CResult<()> {
        Ok(())
    }

    #[inline]
    fn serialize_unit_struct(self, _name: &'static str) -> CResult<()> {
        Ok(())
    }

    #[inline]
    fn serialize_unit_variant(
        self,
        _name: &'static str,
        variant_index: u32,
        _variant: &'static str,
    ) -> CResult<()> {
        write_varint_u32(self.out, variant_index);
        Ok(())
    }

    #[inline]
    fn serialize_newtype_struct<T: Serialize + ?Sized>(
        self,
        _name: &'static str,
        value: &T,
    ) -> CResult<()> {
        value.serialize(self)
    }

    #[inline]
    fn serialize_newtype_variant<T: Serialize + ?Sized>(
        self,
        _name: &'static str,
        variant_index: u32,
        _variant: &'static str,
        value: &T,
    ) -> CResult<()> {
        write_varint_u32(self.out, variant_index);
        value.serialize(self)
    }

    #[inline]
    fn serialize_seq(self, len: Option<usize>) -> CResult<Self::SerializeSeq> {
        match len {
            Some(n) => {
                check_collection_len(n)?;
                write_varint_u64(self.out, n as u64);
                self.out.reserve(n.saturating_mul(4).min(4096));
                Ok(CompactSeqSerializer::Known(self.out))
            }
            None => Ok(CompactSeqSerializer::Buffered {
                parent: self.out,
                tmp: Vec::new(),
                count: 0,
            }),
        }
    }

    #[inline]
    fn serialize_tuple(self, _len: usize) -> CResult<Self::SerializeTuple> {
        Ok(CompactCompoundSerializer { out: self.out })
    }

    #[inline]
    fn serialize_tuple_struct(
        self,
        _name: &'static str,
        _len: usize,
    ) -> CResult<Self::SerializeTupleStruct> {
        Ok(CompactCompoundSerializer { out: self.out })
    }

    #[inline]
    fn serialize_tuple_variant(
        self,
        _name: &'static str,
        variant_index: u32,
        _variant: &'static str,
        _len: usize,
    ) -> CResult<Self::SerializeTupleVariant> {
        write_varint_u32(self.out, variant_index);
        Ok(CompactCompoundSerializer { out: self.out })
    }

    #[inline]
    fn serialize_map(self, len: Option<usize>) -> CResult<Self::SerializeMap> {
        match len {
            Some(n) => {
                check_collection_len(n)?;
                write_varint_u64(self.out, n as u64);
                Ok(CompactMapSerializer::Known(self.out))
            }
            None => Ok(CompactMapSerializer::Buffered {
                parent: self.out,
                tmp: Vec::new(),
                count: 0,
            }),
        }
    }

    #[inline]
    fn serialize_struct(self, _name: &'static str, _len: usize) -> CResult<Self::SerializeStruct> {
        Ok(CompactCompoundSerializer { out: self.out })
    }

    #[inline]
    fn serialize_struct_variant(
        self,
        _name: &'static str,
        variant_index: u32,
        _variant: &'static str,
        _len: usize,
    ) -> CResult<Self::SerializeStructVariant> {
        write_varint_u32(self.out, variant_index);
        Ok(CompactCompoundSerializer { out: self.out })
    }
}

impl SerializeSeq for CompactSeqSerializer<'_> {
    type Ok = ();
    type Error = CodecError;

    #[inline]
    fn serialize_element<T: Serialize + ?Sized>(&mut self, value: &T) -> CResult<()> {
        match self {
            Self::Known(out) => {
                let mut ser = CompactSerializer { out };
                value.serialize(&mut ser)
            }
            Self::Buffered { tmp, count, .. } => {
                let next = count.checked_add(1).ok_or_else(|| {
                    CodecError(format!(
                        "compact codec collection length overflow (limit {MAX_COLLECTION_ELEMENTS})"
                    ))
                })?;
                check_collection_len(next)?;
                let mut ser = CompactSerializer { out: tmp };
                value.serialize(&mut ser)?;
                *count = next;
                Ok(())
            }
        }
    }

    #[inline]
    fn end(self) -> CResult<()> {
        if let Self::Buffered { parent, tmp, count } = self {
            check_collection_len(count)?;
            write_varint_u64(parent, count as u64);
            parent.extend_from_slice(&tmp);
        }
        Ok(())
    }
}

impl SerializeMap for CompactMapSerializer<'_> {
    type Ok = ();
    type Error = CodecError;

    #[inline]
    fn serialize_key<T: Serialize + ?Sized>(&mut self, key: &T) -> CResult<()> {
        match self {
            Self::Known(out) => {
                let mut ser = CompactSerializer { out };
                key.serialize(&mut ser)
            }
            Self::Buffered { tmp, count, .. } => {
                let next = count.checked_add(1).ok_or_else(|| {
                    CodecError(format!(
                        "compact codec collection length overflow (limit {MAX_COLLECTION_ELEMENTS})"
                    ))
                })?;
                check_collection_len(next)?;
                let mut ser = CompactSerializer { out: tmp };
                key.serialize(&mut ser)
            }
        }
    }

    #[inline]
    fn serialize_value<T: Serialize + ?Sized>(&mut self, value: &T) -> CResult<()> {
        match self {
            Self::Known(out) => {
                let mut ser = CompactSerializer { out };
                value.serialize(&mut ser)
            }
            Self::Buffered { tmp, count, .. } => {
                let next = count.checked_add(1).ok_or_else(|| {
                    CodecError(format!(
                        "compact codec collection length overflow (limit {MAX_COLLECTION_ELEMENTS})"
                    ))
                })?;
                check_collection_len(next)?;
                let mut ser = CompactSerializer { out: tmp };
                value.serialize(&mut ser)?;
                *count = next;
                Ok(())
            }
        }
    }

    #[inline]
    fn end(self) -> CResult<()> {
        if let Self::Buffered { parent, tmp, count } = self {
            check_collection_len(count)?;
            write_varint_u64(parent, count as u64);
            parent.extend_from_slice(&tmp);
        }
        Ok(())
    }
}

impl SerializeTuple for CompactCompoundSerializer<'_> {
    type Ok = ();
    type Error = CodecError;

    #[inline]
    fn serialize_element<T: Serialize + ?Sized>(&mut self, value: &T) -> CResult<()> {
        let mut ser = CompactSerializer { out: self.out };
        value.serialize(&mut ser)
    }

    #[inline]
    fn end(self) -> CResult<()> {
        Ok(())
    }
}

impl SerializeTupleStruct for CompactCompoundSerializer<'_> {
    type Ok = ();
    type Error = CodecError;

    #[inline]
    fn serialize_field<T: Serialize + ?Sized>(&mut self, value: &T) -> CResult<()> {
        let mut ser = CompactSerializer { out: self.out };
        value.serialize(&mut ser)
    }

    #[inline]
    fn end(self) -> CResult<()> {
        Ok(())
    }
}

impl SerializeTupleVariant for CompactCompoundSerializer<'_> {
    type Ok = ();
    type Error = CodecError;

    #[inline]
    fn serialize_field<T: Serialize + ?Sized>(&mut self, value: &T) -> CResult<()> {
        let mut ser = CompactSerializer { out: self.out };
        value.serialize(&mut ser)
    }

    #[inline]
    fn end(self) -> CResult<()> {
        Ok(())
    }
}

impl SerializeStruct for CompactCompoundSerializer<'_> {
    type Ok = ();
    type Error = CodecError;

    #[inline]
    fn serialize_field<T: Serialize + ?Sized>(
        &mut self,
        _key: &'static str,
        value: &T,
    ) -> CResult<()> {
        let mut ser = CompactSerializer { out: self.out };
        value.serialize(&mut ser)
    }

    fn skip_field(&mut self, key: &'static str) -> CResult<()> {
        Err(CodecError(format!(
            "compact binary codec does not support skip_field (field `{key}`)"
        )))
    }

    #[inline]
    fn end(self) -> CResult<()> {
        Ok(())
    }
}

impl SerializeStructVariant for CompactCompoundSerializer<'_> {
    type Ok = ();
    type Error = CodecError;

    #[inline]
    fn serialize_field<T: Serialize + ?Sized>(
        &mut self,
        _key: &'static str,
        value: &T,
    ) -> CResult<()> {
        let mut ser = CompactSerializer { out: self.out };
        value.serialize(&mut ser)
    }

    fn skip_field(&mut self, key: &'static str) -> CResult<()> {
        Err(CodecError(format!(
            "compact binary codec does not support skip_field on struct variant (field `{key}`)"
        )))
    }

    #[inline]
    fn end(self) -> CResult<()> {
        Ok(())
    }
}

// ============================================================================
// Deserializer
// ============================================================================

struct CompactDeserializer<'de> {
    input: &'de [u8],
    pos: usize,
    depth: usize,
}

impl<'de> CompactDeserializer<'de> {
    #[inline]
    fn remaining(&self) -> usize {
        self.input.len().saturating_sub(self.pos)
    }

    #[inline]
    fn read_u8(&mut self) -> CResult<u8> {
        if self.pos >= self.input.len() {
            return Err(CodecError("unexpected EOF in compact codec".to_owned()));
        }
        let b = self.input[self.pos];
        self.pos += 1;
        Ok(b)
    }

    #[inline]
    fn read_exact<const N: usize>(&mut self) -> CResult<[u8; N]> {
        let end = self
            .pos
            .checked_add(N)
            .ok_or_else(|| CodecError("compact codec offset overflow".to_owned()))?;
        if end > self.input.len() {
            return Err(CodecError(format!(
                "unexpected EOF: needed {N} bytes, {} remaining",
                self.remaining()
            )));
        }
        let mut arr = [0u8; N];
        arr.copy_from_slice(&self.input[self.pos..end]);
        self.pos = end;
        Ok(arr)
    }

    #[inline]
    fn read_slice(&mut self, len: usize) -> CResult<&'de [u8]> {
        let end = self
            .pos
            .checked_add(len)
            .ok_or_else(|| CodecError("compact codec length overflow".to_owned()))?;
        if end > self.input.len() {
            return Err(CodecError(format!(
                "unexpected EOF: needed {len} bytes, {} remaining",
                self.remaining()
            )));
        }
        let slice = &self.input[self.pos..end];
        self.pos = end;
        Ok(slice)
    }

    #[inline]
    fn read_varint_u32(&mut self) -> CResult<u32> {
        let mut val = 0u32;
        let mut shift = 0u32;
        loop {
            let b = self.read_u8()?;
            if shift > 0 && b == 0 {
                return Err(CodecError(
                    "non-canonical u32 varint in compact codec".to_owned(),
                ));
            }
            if shift == 28 && b > 0x0F {
                return Err(CodecError("compact codec u32 varint overflow".to_owned()));
            }
            val |= u32::from(b & 0x7F) << shift;
            if (b & 0x80) == 0 {
                return Ok(val);
            }
            shift += 7;
        }
    }

    #[inline]
    fn read_varint_u64(&mut self) -> CResult<u64> {
        let mut val = 0u64;
        let mut shift = 0u32;
        loop {
            let b = self.read_u8()?;
            if shift > 0 && b == 0 {
                return Err(CodecError(
                    "non-canonical u64 varint in compact codec".to_owned(),
                ));
            }
            if shift == 63 && b > 0x01 {
                return Err(CodecError("compact codec u64 varint overflow".to_owned()));
            }
            val |= u64::from(b & 0x7F) << shift;
            if (b & 0x80) == 0 {
                return Ok(val);
            }
            shift += 7;
        }
    }

    #[inline]
    fn read_varint_u128(&mut self) -> CResult<u128> {
        let mut val = 0u128;
        let mut shift = 0u32;
        loop {
            let b = self.read_u8()?;
            if shift > 0 && b == 0 {
                return Err(CodecError(
                    "non-canonical u128 varint in compact codec".to_owned(),
                ));
            }
            if shift == 126 && b > 0x03 {
                return Err(CodecError("compact codec u128 varint overflow".to_owned()));
            }
            val |= u128::from(b & 0x7F) << shift;
            if (b & 0x80) == 0 {
                return Ok(val);
            }
            shift += 7;
        }
    }

    #[inline]
    fn read_len(&mut self) -> CResult<usize> {
        let raw = self.read_varint_u64()?;
        let len = usize::try_from(raw)
            .map_err(|_| CodecError(format!("compact codec length {raw} exceeds usize")))?;
        check_collection_len(len)?;
        Ok(len)
    }

    #[inline]
    fn with_depth<T>(&mut self, f: impl FnOnce(&mut Self) -> CResult<T>) -> CResult<T> {
        if self.depth == 0 {
            return Err(CodecError(format!(
                "compact codec exceeded maximum nesting depth ({MAX_DECODE_DEPTH})"
            )));
        }
        self.depth -= 1;
        let res = f(self);
        self.depth += 1;
        res
    }
}

impl<'de> de::Deserializer<'de> for &mut CompactDeserializer<'de> {
    type Error = CodecError;

    #[inline]
    fn is_human_readable(&self) -> bool {
        false
    }

    fn deserialize_any<V: Visitor<'de>>(self, _visitor: V) -> CResult<V::Value> {
        Err(CodecError(
            "compact binary codec is not self-describing (deserialize_any unsupported)".to_owned(),
        ))
    }

    #[inline]
    fn deserialize_bool<V: Visitor<'de>>(self, visitor: V) -> CResult<V::Value> {
        match self.read_u8()? {
            0 => visitor.visit_bool(false),
            1 => visitor.visit_bool(true),
            other => Err(CodecError(format!(
                "invalid bool byte 0x{other:02x} in compact codec"
            ))),
        }
    }

    #[inline]
    fn deserialize_i8<V: Visitor<'de>>(self, visitor: V) -> CResult<V::Value> {
        visitor.visit_i8(self.read_u8()? as i8)
    }

    #[inline]
    fn deserialize_i16<V: Visitor<'de>>(self, visitor: V) -> CResult<V::Value> {
        visitor.visit_i16(i16::from_le_bytes(self.read_exact::<2>()?))
    }

    #[inline]
    fn deserialize_i32<V: Visitor<'de>>(self, visitor: V) -> CResult<V::Value> {
        visitor.visit_i32(i32::from_le_bytes(self.read_exact::<4>()?))
    }

    #[inline]
    fn deserialize_i64<V: Visitor<'de>>(self, visitor: V) -> CResult<V::Value> {
        visitor.visit_i64(zigzag_decode_i64(self.read_varint_u64()?))
    }

    #[inline]
    fn deserialize_i128<V: Visitor<'de>>(self, visitor: V) -> CResult<V::Value> {
        visitor.visit_i128(zigzag_decode_i128(self.read_varint_u128()?))
    }

    #[inline]
    fn deserialize_u8<V: Visitor<'de>>(self, visitor: V) -> CResult<V::Value> {
        visitor.visit_u8(self.read_u8()?)
    }

    #[inline]
    fn deserialize_u16<V: Visitor<'de>>(self, visitor: V) -> CResult<V::Value> {
        visitor.visit_u16(u16::from_le_bytes(self.read_exact::<2>()?))
    }

    #[inline]
    fn deserialize_u32<V: Visitor<'de>>(self, visitor: V) -> CResult<V::Value> {
        visitor.visit_u32(u32::from_le_bytes(self.read_exact::<4>()?))
    }

    #[inline]
    fn deserialize_u64<V: Visitor<'de>>(self, visitor: V) -> CResult<V::Value> {
        visitor.visit_u64(self.read_varint_u64()?)
    }

    #[inline]
    fn deserialize_u128<V: Visitor<'de>>(self, visitor: V) -> CResult<V::Value> {
        visitor.visit_u128(self.read_varint_u128()?)
    }

    #[inline]
    fn deserialize_f32<V: Visitor<'de>>(self, visitor: V) -> CResult<V::Value> {
        visitor.visit_f32(f32::from_bits(u32::from_le_bytes(self.read_exact::<4>()?)))
    }

    #[inline]
    fn deserialize_f64<V: Visitor<'de>>(self, visitor: V) -> CResult<V::Value> {
        visitor.visit_f64(f64::from_bits(u64::from_le_bytes(self.read_exact::<8>()?)))
    }

    #[inline]
    fn deserialize_char<V: Visitor<'de>>(self, visitor: V) -> CResult<V::Value> {
        let code = u32::from_le_bytes(self.read_exact::<4>()?);
        let ch = char::from_u32(code)
            .ok_or_else(|| CodecError(format!("invalid unicode scalar 0x{code:08x}")))?;
        visitor.visit_char(ch)
    }

    #[inline]
    fn deserialize_str<V: Visitor<'de>>(self, visitor: V) -> CResult<V::Value> {
        let len = self.read_len()?;
        let raw = self.read_slice(len)?;
        let s = std::str::from_utf8(raw)
            .map_err(|e| CodecError(format!("invalid UTF-8 string in compact codec: {e}")))?;
        visitor.visit_borrowed_str(s)
    }

    #[inline]
    fn deserialize_string<V: Visitor<'de>>(self, visitor: V) -> CResult<V::Value> {
        self.deserialize_str(visitor)
    }

    #[inline]
    fn deserialize_bytes<V: Visitor<'de>>(self, visitor: V) -> CResult<V::Value> {
        let len = self.read_len()?;
        let raw = self.read_slice(len)?;
        visitor.visit_borrowed_bytes(raw)
    }

    #[inline]
    fn deserialize_byte_buf<V: Visitor<'de>>(self, visitor: V) -> CResult<V::Value> {
        self.deserialize_bytes(visitor)
    }

    #[inline]
    fn deserialize_option<V: Visitor<'de>>(self, visitor: V) -> CResult<V::Value> {
        match self.read_u8()? {
            0 => visitor.visit_none(),
            1 => self.with_depth(|de| visitor.visit_some(de)),
            other => Err(CodecError(format!(
                "invalid Option tag 0x{other:02x} in compact codec"
            ))),
        }
    }

    #[inline]
    fn deserialize_unit<V: Visitor<'de>>(self, visitor: V) -> CResult<V::Value> {
        visitor.visit_unit()
    }

    #[inline]
    fn deserialize_unit_struct<V: Visitor<'de>>(
        self,
        _name: &'static str,
        visitor: V,
    ) -> CResult<V::Value> {
        visitor.visit_unit()
    }

    #[inline]
    fn deserialize_newtype_struct<V: Visitor<'de>>(
        self,
        _name: &'static str,
        visitor: V,
    ) -> CResult<V::Value> {
        self.with_depth(|de| visitor.visit_newtype_struct(de))
    }

    #[inline]
    fn deserialize_seq<V: Visitor<'de>>(self, visitor: V) -> CResult<V::Value> {
        let len = self.read_len()?;
        self.with_depth(|de| {
            let mut access = CompactSeqAccess {
                de,
                remaining: len,
                zero_byte_streak: 0,
            };
            let val = visitor.visit_seq(&mut access)?;
            if access.remaining != 0 {
                return Err(CodecError(format!(
                    "compact codec sequence left {} unconsumed item(s)",
                    access.remaining
                )));
            }
            Ok(val)
        })
    }

    #[inline]
    fn deserialize_tuple<V: Visitor<'de>>(self, len: usize, visitor: V) -> CResult<V::Value> {
        self.with_depth(|de| {
            let mut access = CompactSeqAccess {
                de,
                remaining: len,
                zero_byte_streak: 0,
            };
            let val = visitor.visit_seq(&mut access)?;
            if access.remaining != 0 {
                return Err(CodecError(format!(
                    "compact codec tuple left {} unconsumed field(s)",
                    access.remaining
                )));
            }
            Ok(val)
        })
    }

    #[inline]
    fn deserialize_tuple_struct<V: Visitor<'de>>(
        self,
        _name: &'static str,
        len: usize,
        visitor: V,
    ) -> CResult<V::Value> {
        self.deserialize_tuple(len, visitor)
    }

    #[inline]
    fn deserialize_map<V: Visitor<'de>>(self, visitor: V) -> CResult<V::Value> {
        let len = self.read_len()?;
        self.with_depth(|de| {
            let mut access = CompactMapAccess {
                de,
                remaining: len,
                zero_byte_streak: 0,
            };
            let val = visitor.visit_map(&mut access)?;
            if access.remaining != 0 {
                return Err(CodecError(format!(
                    "compact codec map left {} unconsumed entry(s)",
                    access.remaining
                )));
            }
            Ok(val)
        })
    }

    #[inline]
    fn deserialize_struct<V: Visitor<'de>>(
        self,
        _name: &'static str,
        fields: &'static [&'static str],
        visitor: V,
    ) -> CResult<V::Value> {
        self.deserialize_tuple(fields.len(), visitor)
    }

    #[inline]
    fn deserialize_enum<V: Visitor<'de>>(
        self,
        _name: &'static str,
        _variants: &'static [&'static str],
        visitor: V,
    ) -> CResult<V::Value> {
        self.with_depth(|de| visitor.visit_enum(CompactEnumAccess { de }))
    }

    #[inline]
    fn deserialize_identifier<V: Visitor<'de>>(self, visitor: V) -> CResult<V::Value> {
        visitor.visit_u32(self.read_varint_u32()?)
    }

    fn deserialize_ignored_any<V: Visitor<'de>>(self, _visitor: V) -> CResult<V::Value> {
        Err(CodecError(
            "compact binary codec does not support deserialize_ignored_any".to_owned(),
        ))
    }
}

struct CompactSeqAccess<'a, 'de> {
    de: &'a mut CompactDeserializer<'de>,
    remaining: usize,
    zero_byte_streak: usize,
}

impl<'de> SeqAccess<'de> for CompactSeqAccess<'_, 'de> {
    type Error = CodecError;

    #[inline]
    fn next_element_seed<T: DeserializeSeed<'de>>(&mut self, seed: T) -> CResult<Option<T::Value>> {
        if self.remaining == 0 {
            return Ok(None);
        }
        self.remaining -= 1;
        let before = self.de.pos;
        let val = seed.deserialize(&mut *self.de)?;
        if self.de.pos == before {
            self.zero_byte_streak += 1;
            if self.zero_byte_streak > MAX_ZERO_BYTE_ELEMENTS {
                return Err(CodecError(format!(
                    "compact codec exceeded maximum consecutive zero-byte sequence elements ({MAX_ZERO_BYTE_ELEMENTS})"
                )));
            }
        } else {
            self.zero_byte_streak = 0;
        }
        Ok(Some(val))
    }

    #[inline]
    fn size_hint(&self) -> Option<usize> {
        Some(self.remaining.min(self.de.remaining()).min(MAX_SIZE_HINT))
    }
}

struct CompactMapAccess<'a, 'de> {
    de: &'a mut CompactDeserializer<'de>,
    remaining: usize,
    zero_byte_streak: usize,
}

impl<'de> MapAccess<'de> for CompactMapAccess<'_, 'de> {
    type Error = CodecError;

    #[inline]
    fn next_key_seed<K: DeserializeSeed<'de>>(&mut self, seed: K) -> CResult<Option<K::Value>> {
        if self.remaining == 0 {
            return Ok(None);
        }
        self.remaining -= 1;
        let before = self.de.pos;
        let key = seed.deserialize(&mut *self.de)?;
        if self.de.pos == before {
            self.zero_byte_streak += 1;
            if self.zero_byte_streak > MAX_ZERO_BYTE_ELEMENTS {
                return Err(CodecError(format!(
                    "compact codec exceeded maximum consecutive zero-byte map entries ({MAX_ZERO_BYTE_ELEMENTS})"
                )));
            }
        } else {
            self.zero_byte_streak = 0;
        }
        Ok(Some(key))
    }

    #[inline]
    fn next_value_seed<V: DeserializeSeed<'de>>(&mut self, seed: V) -> CResult<V::Value> {
        let before = self.de.pos;
        let val = seed.deserialize(&mut *self.de)?;
        if self.de.pos != before {
            self.zero_byte_streak = 0;
        }
        Ok(val)
    }

    #[inline]
    fn size_hint(&self) -> Option<usize> {
        Some(self.remaining.min(self.de.remaining()).min(MAX_SIZE_HINT))
    }
}

struct CompactEnumAccess<'a, 'de> {
    de: &'a mut CompactDeserializer<'de>,
}

impl<'de> EnumAccess<'de> for CompactEnumAccess<'_, 'de> {
    type Error = CodecError;
    type Variant = Self;

    #[inline]
    fn variant_seed<V: DeserializeSeed<'de>>(self, seed: V) -> CResult<(V::Value, Self::Variant)> {
        let variant_idx = self.de.read_varint_u32()?;
        let val = seed.deserialize(VariantIndexDeserializer(variant_idx))?;
        Ok((val, self))
    }
}

impl<'de> VariantAccess<'de> for CompactEnumAccess<'_, 'de> {
    type Error = CodecError;

    #[inline]
    fn unit_variant(self) -> CResult<()> {
        Ok(())
    }

    #[inline]
    fn newtype_variant_seed<T: DeserializeSeed<'de>>(self, seed: T) -> CResult<T::Value> {
        seed.deserialize(&mut *self.de)
    }

    #[inline]
    fn tuple_variant<V: Visitor<'de>>(self, len: usize, visitor: V) -> CResult<V::Value> {
        de::Deserializer::deserialize_tuple(&mut *self.de, len, visitor)
    }

    #[inline]
    fn struct_variant<V: Visitor<'de>>(
        self,
        fields: &'static [&'static str],
        visitor: V,
    ) -> CResult<V::Value> {
        de::Deserializer::deserialize_tuple(&mut *self.de, fields.len(), visitor)
    }
}

struct VariantIndexDeserializer(u32);

impl<'de> de::Deserializer<'de> for VariantIndexDeserializer {
    type Error = CodecError;

    #[inline]
    fn is_human_readable(&self) -> bool {
        false
    }

    fn deserialize_any<V: Visitor<'de>>(self, visitor: V) -> CResult<V::Value> {
        visitor.visit_u32(self.0)
    }

    fn deserialize_identifier<V: Visitor<'de>>(self, visitor: V) -> CResult<V::Value> {
        visitor.visit_u32(self.0)
    }

    serde::forward_to_deserialize_any! {
        bool i8 i16 i32 i64 i128 u8 u16 u32 u64 u128 f32 f64 char str string
        bytes byte_buf option unit unit_struct newtype_struct seq tuple
        tuple_struct map struct enum ignored_any
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn buffered_seq_and_map_enforce_max_collection_elements() {
        let mut out = Vec::new();
        let mut seq = CompactSeqSerializer::Buffered {
            parent: &mut out,
            tmp: Vec::new(),
            count: MAX_COLLECTION_ELEMENTS,
        };
        assert!(seq.serialize_element(&1u8).is_err());
        assert!(seq.end().is_ok());

        let mut out = Vec::new();
        let seq_over = CompactSeqSerializer::Buffered {
            parent: &mut out,
            tmp: Vec::new(),
            count: MAX_COLLECTION_ELEMENTS + 1,
        };
        assert!(seq_over.end().is_err());

        let mut out = Vec::new();
        let mut map = CompactMapSerializer::Buffered {
            parent: &mut out,
            tmp: Vec::new(),
            count: MAX_COLLECTION_ELEMENTS,
        };
        assert!(map.serialize_key(&1u8).is_err());
        assert!(map.serialize_value(&1u8).is_err());
        assert!(map.end().is_ok());

        let mut out = Vec::new();
        let map_over = CompactMapSerializer::Buffered {
            parent: &mut out,
            tmp: Vec::new(),
            count: MAX_COLLECTION_ELEMENTS + 1,
        };
        assert!(map_over.end().is_err());
    }
}
