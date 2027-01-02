use std::collections::BTreeMap;

use bytes::Bytes;
use proptest::prelude::*;
use serde::ser::{SerializeMap, SerializeSeq};
use serde::{Deserialize, Serialize};
use zulufs_common::codec::{MAX_COLLECTION_ELEMENTS, deserialize_bytes_with};
use zulufs_common::{
    ALLOC_VIEW_SLOTS, AllocView, COMPACT_CODEC_VERSION_V1, ChainEntry, ChainEpoch, ChainId,
    ChainTable, ChunkAllocMap, ChunkId, ChunkVersion, CraqForwardWriteReq, DirEntry, DirMeta,
    DirectoryPartitionRange, DurabilityPolicy, FileType, HomeShardId, HostId, InodeAttr, InodeId,
    RackId, RmaWindowDesc, SliceId, SliceSeq, SlotTier, StorageReadChunkResp, StorageWriteChunkReq,
    StripeSeed, TargetId, TargetInfo, TargetState, WireRpcError, WireWriteChecksums, ZulufsError,
    decode_compact, decode_compact_or_empty_unit, encode_compact, encode_compact_bytes,
    encode_compact_into,
};

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
struct PrimitiveSoup {
    b_false: bool,
    b_true: bool,
    i8_min: i8,
    i8_max: i8,
    i16_min: i16,
    i16_max: i16,
    i32_min: i32,
    i32_max: i32,
    i64_vals: Vec<i64>,
    i128_vals: Vec<i128>,
    u8_max: u8,
    u16_max: u16,
    u32_vals: Vec<u32>,
    u64_vals: Vec<u64>,
    u128_vals: Vec<u128>,
    f32_vals: Vec<f32>,
    f64_vals: Vec<f64>,
    chars: Vec<char>,
    text: String,
    opt_none: Option<u64>,
    opt_some: Option<String>,
    unit: (),
    map: BTreeMap<u64, String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
enum AllEnumKinds {
    Unit,
    Newtype(u64),
    Tuple(u32, String, bool),
    Struct {
        id: u64,
        tag: String,
        flag: Option<u32>,
    },
}

struct UnknownLenSeq(Vec<u32>);

impl Serialize for UnknownLenSeq {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut seq = serializer.serialize_seq(None)?;
        for v in &self.0 {
            seq.serialize_element(v)?;
        }
        seq.end()
    }
}

struct UnknownLenMap(Vec<(String, u64)>);

impl Serialize for UnknownLenMap {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut map = serializer.serialize_map(None)?;
        for (k, v) in &self.0 {
            map.serialize_entry(k, v)?;
        }
        map.end()
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct RecursiveNode {
    child: Option<Box<RecursiveNode>>,
}

fn sample_write_req_512_crcs(inline: Option<Vec<u8>>) -> StorageWriteChunkReq {
    let crcs: Vec<u32> = (0..512u32)
        .map(|i| i.wrapping_mul(0x9E37_79B9) ^ 0xA5A5_5A5A)
        .collect();
    StorageWriteChunkReq {
        chain_id: ChainId(42),
        chain_epoch: ChainEpoch(7),
        chunk_id: ChunkId::new(InodeId::new(HomeShardId(1), 12345).unwrap(), 9),
        offset: 2 * 1024 * 1024,
        len: 2 * 1024 * 1024,
        truncate_seq: 3,
        min_valid_truncate_seq: 1,
        commit_immediately: true,
        stream_id: 99,
        stream_base_offset: Some(0),
        checksums: WireWriteChecksums {
            head_edge_crc32c: Some(0xDEAD_BEEF),
            interior_block_crc32c: crcs,
            tail_edge_crc32c: Some(0xCAFE_BABE),
        },
        inline_data: inline,
        rma_window: Some(RmaWindowDesc {
            iova: 0x0000_7F00_1000_0000,
            rkey: 0x1122_3344,
            len: 2 * 1024 * 1024,
        }),
    }
}

#[test]
fn compact_codec_v1_version_byte_and_rejection() {
    let encoded = encode_compact(&42u64).unwrap();
    assert_eq!(encoded[0], COMPACT_CODEC_VERSION_V1);
    assert_eq!(decode_compact::<u64>(&encoded).unwrap(), 42);

    // `encode_compact_into` appends cleanly and `encode_compact_bytes` matches `encode_compact`.
    let mut buf = Vec::new();
    encode_compact_into(&42u64, &mut buf).unwrap();
    assert_eq!(buf, encoded);
    assert_eq!(
        encode_compact_bytes(&42u64).unwrap().as_ref(),
        encoded.as_slice()
    );

    // Empty buffer rejected.
    assert!(matches!(
        decode_compact::<u64>(&[]),
        Err(ZulufsError::Codec(_))
    ));

    // Unknown versions and JSON text buffers rejected cleanly.
    for bad_ver in [0x00u8, 0x02, 0xFF, b'{', b'[', b'"', b'n'] {
        let mut raw = encoded.clone();
        raw[0] = bad_ver;
        assert!(
            matches!(decode_compact::<u64>(&raw), Err(ZulufsError::Codec(_))),
            "version 0x{bad_ver:02x} must be rejected"
        );
    }

    // Trailing garbage rejected.
    let mut trailing = encoded.clone();
    trailing.push(0x00);
    assert!(matches!(
        decode_compact::<u64>(&trailing),
        Err(ZulufsError::Codec(_))
    ));

    // Unit empty-frame helper accepts `()` on empty slice, rejects non-unit types.
    decode_compact_or_empty_unit::<()>(b"").unwrap();
    assert!(decode_compact_or_empty_unit::<Option<u32>>(b"").is_err());
    assert!(decode_compact_or_empty_unit::<u64>(b"").is_err());
}

#[test]
fn compact_codec_primitives_enums_and_streaming_collections() {
    let mut map = BTreeMap::new();
    map.insert(0, "".to_owned());
    map.insert(127, "alpha".to_owned());
    map.insert(u64::MAX, "omega-🚀".to_owned());

    let soup = PrimitiveSoup {
        b_false: false,
        b_true: true,
        i8_min: i8::MIN,
        i8_max: i8::MAX,
        i16_min: i16::MIN,
        i16_max: i16::MAX,
        i32_min: i32::MIN,
        i32_max: i32::MAX,
        i64_vals: vec![i64::MIN, -100_000, -1, 0, 1, 127, 128, i64::MAX],
        i128_vals: vec![i128::MIN, -1, 0, 1, i128::MAX],
        u8_max: u8::MAX,
        u16_max: u16::MAX,
        u32_vals: vec![0, 1, 127, 128, 16383, 16384, u32::MAX],
        u64_vals: vec![0, 1, 127, 128, 16383, 16384, (1 << 56) - 1, u64::MAX],
        u128_vals: vec![0, 1, 127, 128, u128::from(u64::MAX), u128::MAX],
        f32_vals: vec![
            -0.0,
            0.0,
            f32::MIN,
            f32::MAX,
            f32::INFINITY,
            f32::NEG_INFINITY,
        ],
        f64_vals: vec![
            -0.0,
            0.0,
            f64::MIN,
            f64::MAX,
            f64::INFINITY,
            f64::NEG_INFINITY,
        ],
        chars: vec!['\0', 'A', '中', '🚀'],
        text: "zulufs compact binary codec".to_owned(),
        opt_none: None,
        opt_some: Some("present".to_owned()),
        unit: (),
        map,
    };

    let raw = encode_compact(&soup).unwrap();
    let decoded: PrimitiveSoup = decode_compact(&raw).unwrap();
    assert_eq!(decoded, soup);
    assert!(decoded.f32_vals[0].is_sign_negative());
    assert!(decoded.f64_vals[0].is_sign_negative());

    // NaN bit pattern preservation.
    let nan_raw = encode_compact(&f64::NAN).unwrap();
    let nan_dec: f64 = decode_compact(&nan_raw).unwrap();
    assert!(nan_dec.is_nan());

    // All enum variant kinds.
    let variants = vec![
        AllEnumKinds::Unit,
        AllEnumKinds::Newtype(u64::MAX),
        AllEnumKinds::Tuple(7, "tuple".to_owned(), true),
        AllEnumKinds::Struct {
            id: 99,
            tag: "struct".to_owned(),
            flag: Some(123),
        },
    ];
    let v_raw = encode_compact(&variants).unwrap();
    let v_dec: Vec<AllEnumKinds> = decode_compact(&v_raw).unwrap();
    assert_eq!(v_dec, variants);

    // Unknown-length buffered `SerializeSeq(None)` and `SerializeMap(None)`.
    let u_seq_raw = encode_compact(&UnknownLenSeq(vec![10, 20, 30])).unwrap();
    assert_eq!(
        decode_compact::<Vec<u32>>(&u_seq_raw).unwrap(),
        vec![10, 20, 30]
    );

    let u_map_raw = encode_compact(&UnknownLenMap(vec![
        ("a".to_owned(), 1),
        ("b".to_owned(), 2),
    ]))
    .unwrap();
    let u_map_dec: BTreeMap<String, u64> = decode_compact(&u_map_raw).unwrap();
    assert_eq!(u_map_dec.get("a"), Some(&1));
    assert_eq!(u_map_dec.get("b"), Some(&2));
}

#[test]
fn compact_codec_malformed_adversarial_and_truncation_safety() {
    // Invalid bool & Option tags.
    assert!(decode_compact::<bool>(&[COMPACT_CODEC_VERSION_V1, 2]).is_err());
    assert!(decode_compact::<Option<u32>>(&[COMPACT_CODEC_VERSION_V1, 2]).is_err());

    // Invalid UTF-8 string.
    assert!(decode_compact::<String>(&[COMPACT_CODEC_VERSION_V1, 2, 0xFF, 0xFE]).is_err());

    // Invalid Unicode scalar surrogate for char (0xD800 LE).
    let mut bad_char = vec![COMPACT_CODEC_VERSION_V1];
    bad_char.extend_from_slice(&0xD800u32.to_le_bytes());
    assert!(decode_compact::<char>(&bad_char).is_err());

    // Overflowing varints (u64 10th byte > 1; u128 19th byte > 3; u32 enum variant 5th byte > 0x0F).
    let bad_u64 = [
        COMPACT_CODEC_VERSION_V1,
        0x80,
        0x80,
        0x80,
        0x80,
        0x80,
        0x80,
        0x80,
        0x80,
        0x80,
        0x02,
    ];
    assert!(decode_compact::<u64>(&bad_u64).is_err());

    let mut bad_u128 = vec![COMPACT_CODEC_VERSION_V1];
    bad_u128.extend_from_slice(&[0x80; 18]);
    bad_u128.push(0x04);
    assert!(decode_compact::<u128>(&bad_u128).is_err());

    let bad_enum_varint = [COMPACT_CODEC_VERSION_V1, 0x80, 0x80, 0x80, 0x80, 0x10];
    assert!(decode_compact::<AllEnumKinds>(&bad_enum_varint).is_err());

    // Non-canonical overlong varints must be rejected cleanly.
    assert!(decode_compact::<u64>(&[COMPACT_CODEC_VERSION_V1, 0x80, 0x00]).is_err());
    assert!(decode_compact::<u128>(&[COMPACT_CODEC_VERSION_V1, 0x80, 0x00]).is_err());
    assert!(decode_compact::<AllEnumKinds>(&[COMPACT_CODEC_VERSION_V1, 0x80, 0x00]).is_err());

    // Adversarial giant collection lengths must fail immediately without OOM or hang.
    let giant_len_u64 = [
        COMPACT_CODEC_VERSION_V1,
        0xFF,
        0xFF,
        0xFF,
        0xFF,
        0xFF,
        0xFF,
        0xFF,
        0xFF,
        0xFF,
        0x01,
    ];
    assert!(decode_compact::<Vec<u8>>(&giant_len_u64).is_err());
    assert!(decode_compact::<Vec<u32>>(&giant_len_u64).is_err());
    assert!(decode_compact::<Vec<()>>(&giant_len_u64).is_err());
    assert!(decode_compact::<String>(&giant_len_u64).is_err());

    // Zero-byte element (`Vec<()>`) within `MAX_COLLECTION_ELEMENTS` must not CPU-DoS, while
    // small legitimate `Vec<()>` still round-trips.
    let small_zst = vec![(); 8];
    assert_eq!(
        decode_compact::<Vec<()>>(&encode_compact(&small_zst).unwrap()).unwrap(),
        small_zst
    );
    let dos_zst = encode_compact(&vec![(); 2048]).unwrap();
    assert!(decode_compact::<Vec<()>>(&dos_zst).is_err());

    // Zero-byte map entries (`BTreeMap<(), ()>`) claiming > 1024 entries in 3 bytes must not
    // CPU-DoS, while legitimate `BTreeMap<(), u8>` still round-trips.
    let mut zst_key_map = BTreeMap::new();
    zst_key_map.insert((), 7u8);
    assert_eq!(
        decode_compact::<BTreeMap<(), u8>>(&encode_compact(&zst_key_map).unwrap()).unwrap(),
        zst_key_map
    );
    // 2048 encoded as LEB128 varint is [0x80, 0x10]; followed by zero bytes for `BTreeMap<(), ()>`.
    assert!(decode_compact::<BTreeMap<(), ()>>(&[COMPACT_CODEC_VERSION_V1, 0x80, 0x10]).is_err());

    // Positional struct encoding must fail fast if `skip_field` (`skip_serializing_if`) is used
    // rather than silently omitting fields and corrupting decode.
    #[derive(Serialize)]
    struct WithSkipField {
        a: u32,
        #[serde(skip_serializing_if = "Option::is_none")]
        b: Option<u32>,
    }
    #[derive(Serialize)]
    enum VariantWithSkipField {
        S {
            a: u32,
            #[serde(skip_serializing_if = "Option::is_none")]
            b: Option<u32>,
        },
    }
    let mut skip_buf = vec![0xAA];
    assert!(matches!(
        encode_compact_into(&WithSkipField { a: 1, b: None }, &mut skip_buf),
        Err(ZulufsError::Codec(_))
    ));
    assert_eq!(skip_buf, vec![0xAA]);
    assert!(matches!(
        encode_compact(&VariantWithSkipField::S { a: 1, b: None }),
        Err(ZulufsError::Codec(_))
    ));

    // `encode_compact_into` must leave the target buffer untouched when serialization fails.
    struct FailingSerialize;
    impl Serialize for FailingSerialize {
        fn serialize<S: serde::Serializer>(&self, _s: S) -> Result<S::Ok, S::Error> {
            Err(serde::ser::Error::custom("intentional failure"))
        }
    }
    let mut prefix = vec![0xDE, 0xAD];
    assert!(encode_compact_into(&FailingSerialize, &mut prefix).is_err());
    assert_eq!(prefix, vec![0xDE, 0xAD]);

    // Excessive recursion depth (> 64) rejected cleanly without stack overflow.
    let mut deep = RecursiveNode { child: None };
    for _ in 0..80 {
        deep = RecursiveNode {
            child: Some(Box::new(deep)),
        };
    }
    let deep_raw = encode_compact(&deep).unwrap();
    assert!(decode_compact::<RecursiveNode>(&deep_raw).is_err());

    // Every single truncated prefix of a real 512-CRC RPC must fail cleanly.
    let req = sample_write_req_512_crcs(Some(vec![0xAB; 64]));
    let full = encode_compact(&req).unwrap();
    for cut in 0..full.len() {
        assert!(
            decode_compact::<StorageWriteChunkReq>(&full[..cut]).is_err(),
            "truncated prefix of len {cut} / {} unexpectedly decoded",
            full.len()
        );
    }
}

#[test]
fn compact_codec_hot_path_rpcs_and_512_crc32c_footprint() {
    let write_req = sample_write_req_512_crcs(None);
    let compact = encode_compact(&write_req).unwrap();
    let json = serde_json::to_vec(&write_req).unwrap();
    let dec: StorageWriteChunkReq = decode_compact(&compact).unwrap();
    assert_eq!(dec.chain_id, write_req.chain_id);
    assert_eq!(
        dec.checksums.interior_block_crc32c,
        write_req.checksums.interior_block_crc32c
    );
    assert_eq!(dec.rma_window, write_req.rma_window);
    assert_eq!(dec.inline_data, None);

    // 512 * 4 B = 2048 B for CRCs + small fixed/varint header -> strictly < 2200 B
    // and > 2.5x smaller than JSON (~5800+ B).
    assert!(
        compact.len() < 2200,
        "expected compact 512-CRC write req < 2200 B, got {}",
        compact.len()
    );
    assert!(
        compact.len() * 2 < json.len(),
        "expected >= 2x size reduction vs JSON (compact={} B, json={} B)",
        compact.len(),
        json.len()
    );

    // Verify `serde_json` compatibility with `opt_bytes` and `InodeAttr`/`DirEntry`/`AllocView`.
    let write_inline = sample_write_req_512_crcs(Some(vec![1, 2, 3, 4, 255]));
    let json_inline = serde_json::to_vec(&write_inline).unwrap();
    let json_dec: StorageWriteChunkReq = serde_json::from_slice(&json_inline).unwrap();
    assert_eq!(json_dec.inline_data, Some(vec![1, 2, 3, 4, 255]));
    let compact_inline = encode_compact(&write_inline).unwrap();
    let compact_dec: StorageWriteChunkReq = decode_compact(&compact_inline).unwrap();
    assert_eq!(compact_dec.inline_data, Some(vec![1, 2, 3, 4, 255]));

    // StorageReadChunkResp with 512 CRCs.
    let read_resp = StorageReadChunkResp {
        chunk_id: write_req.chunk_id,
        committed_version: ChunkVersion::new(ChainEpoch(7), SliceSeq(42)),
        tier: SlotTier::Large64M,
        logical_byte_len: 2 * 1024 * 1024,
        bytes_read: 2 * 1024 * 1024,
        inline_data: None,
        checksums: Some(write_req.checksums.clone()),
    };
    let read_compact = encode_compact(&read_resp).unwrap();
    let read_json = serde_json::to_vec(&read_resp).unwrap();
    let read_dec: StorageReadChunkResp = decode_compact(&read_compact).unwrap();
    assert_eq!(
        read_dec.checksums.as_ref().unwrap().interior_block_crc32c,
        read_resp.checksums.as_ref().unwrap().interior_block_crc32c
    );
    assert!(read_compact.len() * 2 < read_json.len());

    // CraqForwardWriteReq.
    let fwd = CraqForwardWriteReq {
        chain_id: ChainId(9),
        chain_epoch: ChainEpoch(3),
        chunk_id: write_req.chunk_id,
        assigned_version: ChunkVersion::new(ChainEpoch(3), SliceSeq(100)),
        prev_chunk_version: ChunkVersion::new(ChainEpoch(3), SliceSeq(99)),
        offset: 0,
        len: 4096,
        subblock_mask: 1,
        truncate_seq: 0,
        min_valid_truncate_seq: 0,
        checksums: WireWriteChecksums {
            head_edge_crc32c: None,
            interior_block_crc32c: vec![0x1234_5678],
            tail_edge_crc32c: None,
        },
        is_tiny_v1: true,
        commit_immediately: true,
        inline_data: Some(vec![7u8; 4096]),
        rma_window: None,
    };
    let fwd_dec: CraqForwardWriteReq = decode_compact(&encode_compact(&fwd).unwrap()).unwrap();
    assert_eq!(fwd_dec.inline_data.as_deref(), Some(&[7u8; 4096][..]));

    // InodeAttr (Dense & Sparse), DirEntry, DirMeta, AllocView, ChainTable, WireRpcError.
    let mut attr = InodeAttr {
        inode_id: InodeId::new(HomeShardId(2), 77).unwrap(),
        file_type: FileType::Regular,
        mode: 0o644,
        uid: 1000,
        gid: 1000,
        nlink: 1,
        size: 64 * 1024 * 1024,
        atime_ns: 1_700_000_000_000,
        mtime_ns: 1_700_000_000_000,
        ctime_ns: 1_700_000_000_000,
        durability: DurabilityPolicy::DurableCraq3,
        data_generation: 3,
        truncate_seq: 1,
        pending_zero_offset: None,
        stripe_seed: StripeSeed {
            alloc_view_id: 1,
            stripe_width: 4,
            flags: 0,
            seed: 0xAABB_CCDD_EEFF_0011,
        },
        has_stripe_overrides: false,
        symlink_target: None,
        quota_root_ino: Some(InodeId::new(HomeShardId(0), 1).unwrap()),
        alloc_map: ChunkAllocMap::Dense { chunk_count: 16 },
    };
    attr.alloc_map.mark_allocated(100);
    let attr_compact = encode_compact(&attr).unwrap();
    let attr_json = serde_json::to_vec(&attr).unwrap();
    assert_eq!(decode_compact::<InodeAttr>(&attr_compact).unwrap(), attr);
    assert_eq!(
        serde_json::from_slice::<InodeAttr>(&attr_json).unwrap(),
        attr
    );
    assert!(attr_compact.len() * 2 < attr_json.len());

    let dentry = DirEntry {
        inode_id: attr.inode_id,
        file_type: FileType::Regular,
        name: Bytes::from_static(b"checkpoint-0001.safetensors"),
    };
    assert_eq!(
        decode_compact::<DirEntry>(&encode_compact(&dentry).unwrap()).unwrap(),
        dentry
    );
    assert_eq!(
        serde_json::from_slice::<DirEntry>(&serde_json::to_vec(&dentry).unwrap()).unwrap(),
        dentry
    );

    let dm = DirMeta {
        parent_ino: InodeId::new(HomeShardId(0), 1).unwrap(),
        local_dentry_count: 1024,
        partitions: vec![
            DirectoryPartitionRange::new(0, 0x7FFF, HomeShardId(0), 5).unwrap(),
            DirectoryPartitionRange::new(0x8000, 0xFFFF, HomeShardId(1), 5).unwrap(),
        ],
        quota_root_ino: Some(InodeId::new(HomeShardId(0), 1).unwrap()),
        frozen_subrange: None,
        deleting: false,
        freeze_lease_expires_ms: 0,
        installing_subrange: None,
        installing_expires_ms: 0,
        staging_partition: None,
    };
    let dm_compact = encode_compact(&dm).unwrap();
    let dm_json = serde_json::to_vec(&dm).unwrap();
    assert_eq!(decode_compact::<DirMeta>(&dm_compact).unwrap(), dm);
    assert!(dm_compact.len() * 3 < dm_json.len());

    let av = AllocView {
        alloc_view_id: 3,
        slots: Box::new([ChainId(1); ALLOC_VIEW_SLOTS]),
    };
    assert_eq!(
        decode_compact::<AllocView>(&encode_compact(&av).unwrap()).unwrap(),
        av
    );
    assert_eq!(
        serde_json::from_slice::<AllocView>(&serde_json::to_vec(&av).unwrap()).unwrap(),
        av
    );

    let mut ct = ChainTable {
        table_epoch: 4,
        ..Default::default()
    };
    ct.targets.insert(
        TargetId(1),
        TargetInfo {
            target_id: TargetId(1),
            host_id: HostId(1),
            rack_id: RackId(1),
            endpoint: "127.0.0.1:9101".to_owned(),
            capacity_bytes: 1 << 40,
            free_bytes: 1 << 39,
            state: TargetState::HealthyActive,
            boot_instance_id: 1,
        },
    );
    ct.chains.insert(
        ChainId(1),
        ChainEntry {
            chain_id: ChainId(1),
            chain_epoch: ChainEpoch(2),
            members: vec![TargetId(1)],
            tail_learner: None,
            read_only_degraded: false,
            last_serving: vec![TargetId(1)],
        },
    );
    assert_eq!(
        decode_compact::<ChainTable>(&encode_compact(&ct).unwrap()).unwrap(),
        ct
    );

    let err_cases = vec![
        WireRpcError::StaleChainEpoch {
            expected: ChainEpoch(5),
            actual: ChainEpoch(3),
        },
        WireRpcError::ChecksumMismatch {
            expected: 0x1111_2222,
            actual: 0x3333_4444,
            block_index: 511,
        },
        WireRpcError::NoSpaceSoftWatermark {
            slice_id: SliceId(3),
            available_bytes: 1024,
            required_bytes: 4096,
        },
        WireRpcError::NotLeader {
            group_id: 1,
            leader_id: Some(2),
            leader_addr: Some("10.0.0.2:9001".to_owned()),
        },
    ];
    for e in err_cases {
        let dec: WireRpcError = decode_compact(&encode_compact(&e).unwrap()).unwrap();
        assert_eq!(dec, e);
    }
}

#[test]
fn wire_rpc_error_preserves_legacy_variant_indices_and_appends_uring_unavailable() {
    let cases = [
        (WireRpcError::RdmaUnavailable("r".into()), 29u8),
        (WireRpcError::TransportClosed("t".into()), 30u8),
        (WireRpcError::Io("i".into()), 31u8),
        (WireRpcError::Kv("k".into()), 32u8),
        (WireRpcError::Codec("c".into()), 33u8),
        (WireRpcError::UringUnavailable("u".into()), 34u8),
    ];
    for (err, expected_idx) in cases {
        let enc = encode_compact(&err).expect("encode WireRpcError");
        assert!(
            enc.len() >= 2,
            "encoded WireRpcError too short for {err:?}: {enc:?}"
        );
        assert_eq!(enc[0], COMPACT_CODEC_VERSION_V1);
        assert_eq!(enc[1], expected_idx, "unexpected variant index for {err:?}");
        let dec: WireRpcError = decode_compact(&enc).expect("decode WireRpcError");
        assert_eq!(dec, err);
    }

    let src = ZulufsError::UringUnavailable("memlock".into());
    let wire = WireRpcError::from(&src);
    let enc = encode_compact(&wire).expect("encode UringUnavailable");
    let dec: WireRpcError = decode_compact(&enc).expect("decode UringUnavailable");
    match ZulufsError::from(dec) {
        ZulufsError::UringUnavailable(msg) => assert_eq!(msg, "memlock"),
        other => panic!("expected ZulufsError::UringUnavailable, got {other:?}"),
    }
}

#[test]
fn compact_codec_deserialize_bytes_with_zero_copy_and_json_fallback() {
    #[derive(Debug, PartialEq, Eq)]
    struct BorrowProbe {
        slice_ptr: usize,
        payload: [u8; 4],
    }

    impl Serialize for BorrowProbe {
        fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
            serializer.serialize_bytes(&self.payload)
        }
    }

    impl<'de> Deserialize<'de> for BorrowProbe {
        fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
            deserialize_bytes_with(deserializer, |bytes| {
                let payload: [u8; 4] = bytes
                    .try_into()
                    .map_err(|_| ZulufsError::Codec("expected exact 4 bytes".to_owned()))?;
                Ok::<_, ZulufsError>(Self {
                    slice_ptr: bytes.as_ptr() as usize,
                    payload,
                })
            })
        }
    }

    let original = BorrowProbe {
        slice_ptr: 0,
        payload: [0x11, 0x22, 0x33, 0x44],
    };

    // Compact binary path must borrow directly from `encoded` with zero temporary Vec allocation.
    let encoded = encode_compact(&original).unwrap();
    let decoded: BorrowProbe = decode_compact(&encoded).unwrap();
    assert_eq!(decoded.payload, original.payload);
    let buf_start = encoded.as_ptr() as usize;
    let buf_end = buf_start + encoded.len();
    assert!(
        decoded.slice_ptr >= buf_start && decoded.slice_ptr < buf_end,
        "deserialize_bytes_with did not borrow directly from compact input buffer"
    );

    // JSON integer-array fallback path must decode identically via `visit_seq`.
    let json = serde_json::to_vec(&original).unwrap();
    assert_eq!(json, b"[17,34,51,68]");
    let json_decoded: BorrowProbe = serde_json::from_slice(&json).unwrap();
    assert_eq!(json_decoded.payload, original.payload);

    // Decode errors from the callback propagate cleanly on both compact and JSON paths.
    let bad_compact = encode_compact(&serde_bytes_slice(&[1u8, 2, 3])).unwrap();
    assert!(matches!(
        decode_compact::<BorrowProbe>(&bad_compact),
        Err(ZulufsError::Codec(_))
    ));
    assert!(serde_json::from_slice::<BorrowProbe>(b"[1,2,3]").is_err());

    fn serde_bytes_slice(slice: &[u8]) -> impl Serialize + '_ {
        struct RawBytes<'a>(&'a [u8]);
        impl Serialize for RawBytes<'_> {
            fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
                serializer.serialize_bytes(self.0)
            }
        }
        RawBytes(slice)
    }
}

#[test]
fn compact_codec_encoder_rejects_oversized_collections() {
    struct OversizedSeq(usize);
    impl Serialize for OversizedSeq {
        fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
            let seq = serializer.serialize_seq(Some(self.0))?;
            seq.end()
        }
    }

    struct OversizedMap(usize);
    impl Serialize for OversizedMap {
        fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
            let map = serializer.serialize_map(Some(self.0))?;
            map.end()
        }
    }

    struct OversizedBytes<'a>(&'a [u8]);
    impl Serialize for OversizedBytes<'_> {
        fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
            serializer.serialize_bytes(self.0)
        }
    }

    let over = MAX_COLLECTION_ELEMENTS + 1;

    let mut buf = vec![0xAA];
    assert!(matches!(
        encode_compact_into(&OversizedSeq(over), &mut buf),
        Err(ZulufsError::Codec(_))
    ));
    assert_eq!(buf, vec![0xAA]);

    assert!(matches!(
        encode_compact(&OversizedMap(over)),
        Err(ZulufsError::Codec(_))
    ));

    let oversized_bytes = vec![0u8; over];
    assert!(matches!(
        encode_compact(&OversizedBytes(&oversized_bytes)),
        Err(ZulufsError::Codec(_))
    ));
    drop(oversized_bytes);

    let oversized_str = "a".repeat(over);
    assert!(matches!(
        encode_compact(&oversized_str),
        Err(ZulufsError::Codec(_))
    ));

    // Symmetric decoder rejection at the exact `MAX_COLLECTION_ELEMENTS + 1` boundary
    // (must fail on the limit check, not unexpected EOF).
    let mut over_len_frame = vec![COMPACT_CODEC_VERSION_V1];
    let mut rem = over as u64;
    while rem >= 0x80 {
        over_len_frame.push(((rem as u8) & 0x7F) | 0x80);
        rem >>= 7;
    }
    over_len_frame.push(rem as u8);
    for err in [
        decode_compact::<Vec<u8>>(&over_len_frame).unwrap_err(),
        decode_compact::<Vec<u32>>(&over_len_frame).unwrap_err(),
        decode_compact::<String>(&over_len_frame).unwrap_err(),
        decode_compact::<BTreeMap<u8, u8>>(&over_len_frame).unwrap_err(),
    ] {
        match err {
            ZulufsError::Codec(msg) => assert!(
                msg.contains("exceeds limit"),
                "expected limit error at MAX_COLLECTION_ELEMENTS + 1, got: {msg}"
            ),
            other => panic!("expected ZulufsError::Codec, got {other:?}"),
        }
    }
}

#[test]
fn compact_codec_chunk_kv_wire_types_roundtrip() {
    use zulufs_common::{
        ChunkKvBatchGetItemReq, ChunkKvBatchGetItemResp, ChunkKvBatchGetReq, ChunkKvBatchGetResp,
        ChunkKvGetReq, ChunkKvGetResp, ChunkKvKey, ChunkKvPutReq, ChunkKvPutResp, KvNamespaceId,
        ModelLayoutSalt, RmaWindowDesc,
    };

    let key = ChunkKvKey::new(KvNamespaceId(42), ModelLayoutSalt(0xDEAD_BEEF), 0x1234_5678);
    let payload = vec![0x5Au8; 4096];
    let put_req = ChunkKvPutReq {
        key,
        byte_len: payload.len() as u32,
        inline_data: Some(payload.clone()),
        rma_window: Some(RmaWindowDesc {
            iova: 0x1000,
            rkey: 7,
            len: 4096,
        }),
        stream_offset: 0,
        total_byte_len: Some(8192),
        commit_final: Some(true),
        stream_id: Some(99),
        expected_xxh3_64: Some(0xABCD_1234),
        ttl_ms: Some(30_000),
    };
    let enc = encode_compact(&put_req).unwrap();
    assert_eq!(enc[0], COMPACT_CODEC_VERSION_V1);
    // Bulk `opt_bytes` encoding keeps raw 4 KiB payload near 1x wire size (not JSON 4x).
    assert!(enc.len() < payload.len() + 128);
    let dec_put: ChunkKvPutReq = decode_compact(&enc).unwrap();
    assert_eq!(dec_put.key, key);
    assert_eq!(dec_put.inline_data.as_deref(), Some(payload.as_slice()));
    assert_eq!(dec_put.stream_id, Some(99));
    assert_eq!(dec_put.expected_xxh3_64, Some(0xABCD_1234));
    assert_eq!(dec_put.ttl_ms, Some(30_000));

    let put_resp = ChunkKvPutResp {
        stored_in_dram: true,
        byte_len: 4096,
        xxh3_64_digest: 0x5555,
        effective_ttl_ms: Some(30_000),
    };
    let dec_put_resp: ChunkKvPutResp = decode_compact(&encode_compact(&put_resp).unwrap()).unwrap();
    assert_eq!(dec_put_resp.effective_ttl_ms, Some(30_000));

    let get_req = ChunkKvGetReq {
        key,
        rma_window: None,
        offset: 0,
        max_len: Some(4096),
    };
    let dec_get_req: ChunkKvGetReq = decode_compact(&encode_compact(&get_req).unwrap()).unwrap();
    assert_eq!(dec_get_req.max_len, Some(4096));

    let get_resp = ChunkKvGetResp {
        hit: true,
        from_dram: true,
        byte_len: 4096,
        inline_data: Some(payload.clone()),
        xxh3_64_digest: Some(0x9999),
    };
    let dec_get_resp: ChunkKvGetResp = decode_compact(&encode_compact(&get_resp).unwrap()).unwrap();
    assert_eq!(dec_get_resp.xxh3_64_digest, Some(0x9999));
    assert_eq!(
        dec_get_resp.inline_data.as_deref(),
        Some(payload.as_slice())
    );

    let batch_req = ChunkKvBatchGetReq {
        items: vec![ChunkKvBatchGetItemReq {
            key,
            rma_window: None,
        }],
        max_item_len: Some(64 * 1024),
    };
    let dec_batch_req: ChunkKvBatchGetReq =
        decode_compact(&encode_compact(&batch_req).unwrap()).unwrap();
    assert_eq!(dec_batch_req.max_item_len, Some(64 * 1024));
    assert_eq!(dec_batch_req.items.len(), 1);

    let batch_resp = ChunkKvBatchGetResp {
        items: vec![ChunkKvBatchGetItemResp {
            hit: true,
            from_dram: false,
            byte_len: 4096,
            inline_data: Some(payload.clone()),
        }],
    };
    let dec_batch_resp: ChunkKvBatchGetResp =
        decode_compact(&encode_compact(&batch_resp).unwrap()).unwrap();
    assert_eq!(dec_batch_resp.items.len(), 1);
    assert_eq!(
        dec_batch_resp.items[0].inline_data.as_deref(),
        Some(payload.as_slice())
    );
}

proptest! {
    #[test]
    fn prop_compact_crc_vec_and_opt_bytes_roundtrip(
        head in proptest::option::of(any::<u32>()),
        crcs in prop::collection::vec(any::<u32>(), 0..=512),
        tail in proptest::option::of(any::<u32>()),
        inline in proptest::option::of(prop::collection::vec(any::<u8>(), 0..=256)),
    ) {
        let mut req = sample_write_req_512_crcs(inline.clone());
        req.checksums = WireWriteChecksums {
            head_edge_crc32c: head,
            interior_block_crc32c: crcs.clone(),
            tail_edge_crc32c: tail,
        };
        let encoded = encode_compact(&req).unwrap();
        prop_assert_eq!(encoded[0], COMPACT_CODEC_VERSION_V1);
        let decoded: StorageWriteChunkReq = decode_compact(&encoded).unwrap();
        prop_assert_eq!(decoded.checksums.head_edge_crc32c, head);
        prop_assert_eq!(decoded.checksums.interior_block_crc32c, crcs);
        prop_assert_eq!(decoded.checksums.tail_edge_crc32c, tail);
        prop_assert_eq!(decoded.inline_data, inline);
    }

    #[test]
    fn prop_compact_arbitrary_bytes_never_panic(raw in prop::collection::vec(any::<u8>(), 0..=256)) {
        let _ = decode_compact::<StorageWriteChunkReq>(&raw);
        let _ = decode_compact::<StorageReadChunkResp>(&raw);
        let _ = decode_compact::<DirMeta>(&raw);
        let _ = decode_compact::<InodeAttr>(&raw);
        let _ = decode_compact::<WireRpcError>(&raw);
    }
}

#[test]
fn enroll_target_and_storage_fence_chain_read_compact_codec_roundtrips() {
    use zulufs_common::{
        EnrollTargetReq, EnrollTargetResp, RpcOpCode, StorageFenceChainReadReq,
        StorageFenceChainReadResp,
    };

    assert_eq!(
        RpcOpCode::from_u16(0x0225),
        Some(RpcOpCode::PlacementEnrollTarget)
    );
    assert_eq!(
        RpcOpCode::from_u16(0x0531),
        Some(RpcOpCode::StorageFenceChainRead)
    );

    let enroll_req = EnrollTargetReq {
        target_id: TargetId(7),
        host_id: HostId(7),
        rack_id: RackId(3),
        endpoint: "10.0.3.7:9101".into(),
    };
    let enroll_req_dec: EnrollTargetReq =
        decode_compact(&encode_compact(&enroll_req).unwrap()).unwrap();
    assert_eq!(enroll_req_dec, enroll_req);

    let enroll_resp = EnrollTargetResp {
        enrolled_count: 4,
        table_epoch: 12,
    };
    let enroll_resp_dec: EnrollTargetResp =
        decode_compact(&encode_compact(&enroll_resp).unwrap()).unwrap();
    assert_eq!(enroll_resp_dec, enroll_resp);

    let fence_req = StorageFenceChainReadReq {
        chain_id: ChainId(2),
        target_id: TargetId(3),
        expected_boot_instance_id: 103,
        fence_up_to_epoch: ChainEpoch(9),
        revoke_target_lease: true,
    };
    let fence_req_dec: StorageFenceChainReadReq =
        decode_compact(&encode_compact(&fence_req).unwrap()).unwrap();
    assert_eq!(fence_req_dec, fence_req);

    let fence_resp = StorageFenceChainReadResp {
        target_id: TargetId(3),
        boot_instance_id: 103,
        fenced_up_to_epoch: ChainEpoch(9),
    };
    let fence_resp_dec: StorageFenceChainReadResp =
        decode_compact(&encode_compact(&fence_resp).unwrap()).unwrap();
    assert_eq!(fence_resp_dec, fence_resp);

    assert_eq!(
        RpcOpCode::from_u16(0x0226),
        Some(RpcOpCode::PlacementVerifyRetirementFence)
    );
    let ver_req = zulufs_common::VerifyRetirementFenceReq {
        chain_id: ChainId(2),
        target_id: TargetId(3),
        boot_instance_id: 103,
    };
    let ver_req_dec: zulufs_common::VerifyRetirementFenceReq =
        decode_compact(&encode_compact(&ver_req).unwrap()).unwrap();
    assert_eq!(ver_req_dec, ver_req);

    let ver_resp = zulufs_common::VerifyRetirementFenceResp {
        authorized: true,
        fenced_up_to_epoch: ChainEpoch(9),
        revoke_target_lease: false,
    };
    let ver_resp_dec: zulufs_common::VerifyRetirementFenceResp =
        decode_compact(&encode_compact(&ver_resp).unwrap()).unwrap();
    assert_eq!(ver_resp_dec, ver_resp);

    let cap_fail = zulufs_common::CapacityFailedHealReport {
        chain_id: ChainId(3),
        required_bytes: 512 * 1024 * 1024,
    };
    let cap_fail_dec: zulufs_common::CapacityFailedHealReport =
        decode_compact(&encode_compact(&cap_fail).unwrap()).unwrap();
    assert_eq!(cap_fail_dec, cap_fail);

    let poll_req = zulufs_common::PollHealingTasksReq {
        target_id: TargetId(4),
        boot_instance_id: 77,
        progress_reports: vec![zulufs_common::CatchUpProgressReport {
            chain_id: ChainId(3),
            progress_pct: 12,
            remaining_bytes: 256 * 1024 * 1024,
        }],
        purged_chains: vec![ChainId(1)],
        delta_reports: vec![zulufs_common::CatchUpDeltaReport {
            chain_id: ChainId(2),
            delta_bytes: 64 * 1024 * 1024,
        }],
        capacity_failed_chains: vec![cap_fail],
    };
    let poll_req_dec: zulufs_common::PollHealingTasksReq =
        decode_compact(&encode_compact(&poll_req).unwrap()).unwrap();
    assert_eq!(poll_req_dec, poll_req);

    let scrub_req = zulufs_common::StorageTriggerScrubReq {
        target_id: TargetId(4),
        boot_instance_id: 901,
        endpoint: "10.0.4.4:9101".into(),
        nonce: [7u8; 16],
        throttle_per_chunk_ms: 5,
    };
    let scrub_req_dec: zulufs_common::StorageTriggerScrubReq =
        decode_compact(&encode_compact(&scrub_req).unwrap()).unwrap();
    assert_eq!(scrub_req_dec, scrub_req);
}
