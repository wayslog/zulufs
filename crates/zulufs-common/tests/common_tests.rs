use std::collections::BTreeMap;

use bytes::Bytes;
use proptest::prelude::*;
use roaring::RoaringBitmap;
use zulufs_common::*;

#[test]
fn inode_id_encoding_and_rejection() {
    let id = InodeId::new(HomeShardId(0x1234), 0x0000_ABCD_EF01_2345).unwrap();
    assert_eq!(id.home_shard(), HomeShardId(0x1234));
    assert_eq!(id.local_seq(), 0x0000_ABCD_EF01_2345);
    assert_eq!(InodeId::from_raw(id.as_raw()), id);
    assert_eq!(InodeId::ROOT_INODE.home_shard(), HomeShardId(0));
    assert_eq!(InodeId::ROOT_INODE.local_seq(), 1);

    let err = InodeId::new(HomeShardId(1), MAX_LOCAL_INODE_SEQ + 1).unwrap_err();
    assert!(matches!(err, ZulufsError::InvalidArgument(_)));
}

#[test]
fn regular_and_directory_inodes_reject_inline_payload() {
    let mut reg = InodeAttr {
        inode_id: InodeId::new(HomeShardId(0), 42).unwrap(),
        file_type: FileType::Regular,
        mode: 0o644,
        uid: 1000,
        gid: 1000,
        nlink: 1,
        size: 128,
        atime_ns: 1,
        mtime_ns: 2,
        ctime_ns: 3,
        durability: DurabilityPolicy::DurableCraq3,
        data_generation: 1,
        truncate_seq: 0,
        pending_zero_offset: None,
        stripe_seed: StripeSeed {
            alloc_view_id: 1,
            stripe_width: 4,
            flags: 0,
            seed: 99,
        },
        has_stripe_overrides: false,
        symlink_target: Some(Bytes::from_static(b"forbidden inline payload")),
        quota_root_ino: None,
        alloc_map: ChunkAllocMap::Dense { chunk_count: 1 },
    };

    assert!(matches!(
        reg.validate(),
        Err(ZulufsError::InvalidArgument(_))
    ));
    assert!(matches!(reg.encode(), Err(ZulufsError::InvalidArgument(_))));

    reg.file_type = FileType::Directory;
    assert!(matches!(reg.encode(), Err(ZulufsError::InvalidArgument(_))));

    // Symlink is allowed to carry symlink_target.
    reg.file_type = FileType::Symlink;
    let encoded = reg.encode().unwrap();
    let decoded = InodeAttr::decode(&encoded).unwrap();
    assert_eq!(decoded, reg);

    // Crafted wire bytes switching file_type to Regular while keeping symlink_target flag must fail decode.
    let mut forged = encoded.clone();
    forged[8] = FileType::Regular as u8;
    assert!(matches!(
        InodeAttr::decode(&forged),
        Err(ZulufsError::InvalidArgument(_))
    ));
}

#[test]
fn chunk_alloc_map_watermarks_promotion_and_tail() {
    assert_eq!(ChunkAllocMap::next_reservation_watermark(0, 1), 1);
    assert_eq!(ChunkAllocMap::next_reservation_watermark(1, 2), 8);
    assert_eq!(ChunkAllocMap::next_reservation_watermark(8, 9), 64);
    assert_eq!(ChunkAllocMap::next_reservation_watermark(64, 65), 256);
    assert_eq!(ChunkAllocMap::next_reservation_watermark(256, 257), 512);
    assert_eq!(ChunkAllocMap::next_reservation_watermark(64, 32), 64);

    let mut map = ChunkAllocMap::Dense { chunk_count: 2 };
    assert!(map.is_allocated(0));
    assert!(map.is_allocated(1));
    assert!(!map.is_allocated(2));
    assert_eq!(map.reserved_upper_bound(), 2);
    assert_eq!(map.over_reserved_tail(CHUNK_SIZE_BYTES as u64), 1..2);
    assert_eq!(map.over_reserved_tail(0), 0..2);

    // Sequential write extends Dense without promoting.
    map.mark_allocated(2);
    assert_eq!(map, ChunkAllocMap::Dense { chunk_count: 3 });

    // Writing a hole promotes Dense -> Sparse.
    map.mark_allocated(10);
    assert!(matches!(map, ChunkAllocMap::Sparse(_)));
    assert!(map.is_allocated(0));
    assert!(map.is_allocated(2));
    assert!(!map.is_allocated(5));
    assert!(map.is_allocated(10));
    assert_eq!(map.reserved_upper_bound(), 11);
    assert_eq!(map.over_reserved_tail(3 * CHUNK_SIZE_BYTES as u64), 3..11);

    let encoded = map.encode().unwrap();
    let decoded = ChunkAllocMap::decode(&encoded).unwrap();
    assert_eq!(decoded, map);
}

#[test]
fn alloc_view_weighted_and_stripe_seed_routing() {
    let view = AllocView::build_weighted(
        7,
        &[(ChainId(1), 100), (ChainId(2), 300), (ChainId(3), 400)],
    )
    .unwrap();
    assert_eq!(view.slots.len(), ALLOC_VIEW_SLOTS);
    let c1 = view.slots.iter().filter(|&&c| c == ChainId(1)).count();
    let c2 = view.slots.iter().filter(|&&c| c == ChainId(2)).count();
    let c3 = view.slots.iter().filter(|&&c| c == ChainId(3)).count();
    assert_eq!(c1, 256);
    assert_eq!(c2, 768);
    assert_eq!(c3, 1024);

    let encoded = view.encode();
    assert_eq!(encoded.len(), AllocView::ENCODED_LEN);
    assert_eq!(AllocView::decode(&encoded).unwrap(), view);

    let seed = StripeSeed {
        alloc_view_id: 7,
        stripe_width: 0,
        flags: 0,
        seed: 0xDEAD_BEEF_CAFE_BABE,
    };
    let resolved_a = seed.resolve_chain(5, &view);
    let resolved_b = seed.resolve_chain(5, &view);
    assert_eq!(resolved_a, resolved_b);

    assert!(AllocView::build_weighted(1, &[]).is_err());
    assert!(AllocView::build_weighted(1, &[(ChainId(1), 0)]).is_err());
}

#[test]
fn topology_distinct_host_validation_and_leases() {
    let mut targets = BTreeMap::new();
    for (tid, hid) in [(1, 10), (2, 20), (3, 30), (4, 10)] {
        targets.insert(
            TargetId(tid),
            TargetInfo {
                target_id: TargetId(tid),
                host_id: HostId(hid),
                rack_id: RackId(1),
                endpoint: format!("10.0.0.{hid}:9000"),
                state: TargetState::HealthyActive,
                capacity_bytes: 4_000_000_000_000,
                free_bytes: 3_000_000_000_000,
                boot_instance_id: 1,
            },
        );
    }

    let valid_chain = ChainEntry {
        chain_id: ChainId(1),
        chain_epoch: ChainEpoch(1),
        members: vec![TargetId(1), TargetId(2), TargetId(3)],
        tail_learner: None,
        read_only_degraded: false,
        last_serving: vec![TargetId(1), TargetId(2), TargetId(3)],
    };
    valid_chain.validate_distinct_hosts(&targets).unwrap();

    // Placing two targets from host 10 on the same chain must fail.
    let same_host_chain = ChainEntry {
        chain_id: ChainId(2),
        chain_epoch: ChainEpoch(1),
        members: vec![TargetId(1), TargetId(2), TargetId(4)],
        tail_learner: None,
        read_only_degraded: false,
        last_serving: vec![TargetId(1), TargetId(2), TargetId(4)],
    };
    assert!(same_host_chain.validate_distinct_hosts(&targets).is_err());

    // Non-overlapping TargetLeaseAnchor: 1500 < 2500.
    let t_lease = TargetLeaseAnchor::with_defaults(TargetId(1), 99, 10_000);
    assert!(t_lease.is_locally_readable_at(11_499));
    assert!(!t_lease.is_locally_readable_at(11_500));
    assert!(!t_lease.is_coordinator_expired_at(12_499));
    assert!(t_lease.is_coordinator_expired_at(12_500));
    assert!(TargetLeaseAnchor::new(TargetId(1), 1, 0, 2_500, 2_500).is_err());
    assert!(TargetLeaseAnchor::new(TargetId(1), 1, 0, 3_000, 2_500).is_err());
    assert!(TargetLeaseAnchor::new(TargetId(1), 1, 0, 0, 2_500).is_err());

    // Non-overlapping ClientSessionLeaseAnchor: 2500 < 3500.
    let c_lease = ClientSessionLeaseAnchor::with_defaults(42, 5_000);
    assert!(c_lease.is_locally_writable_at(7_499));
    assert!(!c_lease.is_locally_writable_at(7_500));
    assert!(!c_lease.is_coordinator_expired_at(8_499));
    assert!(c_lease.is_coordinator_expired_at(8_500));
    assert!(ClientSessionLeaseAnchor::new(42, 0, 3_500, 3_500).is_err());
}

#[test]
fn directory_partition_split_and_dir_cursor() {
    let full = DirectoryPartitionRange::full_directory(HomeShardId(0), 1);
    let (left, right) = full.split_half(HomeShardId(1)).unwrap();
    assert_eq!(left.start_hash, 0x0000);
    assert_eq!(left.end_hash, 0x7FFF);
    assert_eq!(right.start_hash, 0x8000);
    assert_eq!(right.end_hash, 0xFFFF);
    assert_eq!(left.partition_epoch, 2);
    assert_eq!(right.partition_epoch, 2);
    assert!(left.contains(0x7FFF));
    assert!(!left.contains(0x8000));
    assert!(right.contains(0x8000));

    let single = DirectoryPartitionRange::new(42, 42, HomeShardId(0), 1).unwrap();
    assert!(single.split_half(HomeShardId(1)).is_err());

    assert_eq!(DirCursor::START.as_raw(), 0);
    assert_eq!(DirCursor::START.decode().unwrap(), (0, 0, 0));

    let cursor = DirCursor::encode(
        dir_name_hash16(b"checkpoint_0001.pt"),
        u32::from_be_bytes(*b"chec"),
        17,
    )
    .unwrap();
    assert_eq!(cursor.as_raw() >> 63, 0);
    let (hash16, prefix, tie) = cursor.decode().unwrap();
    assert_eq!(hash16, dir_name_hash16(b"checkpoint_0001.pt"));
    assert_eq!(prefix, u32::from_be_bytes(*b"chec"));
    assert_eq!(tie, 17);

    assert!(DirCursor::encode(0xFFFF, 0xFFFF_FFFF, MAX_DIR_CURSOR_TIE_IDX + 1).is_err());
    assert!(DirCursor::from_raw(1u64 << 63).is_err());
}

#[test]
fn local_chunk_meta_large_single_slot_addr_fast_path() {
    // Fast-path Large64M with single_slot_addr => exact 64 B.
    let fast_large = LocalChunkMeta {
        committed_version: ChunkVersion::new(ChainEpoch(1), SliceSeq(7)),
        dirty_version: ChunkVersion::ZERO,
        logical_byte_len: CHUNK_SIZE_BYTES as u32,
        truncate_seq: 0,
        subblock_valid_bitmap: u32::MAX,
        dirty_subblock_mask: 0,
        tier: SlotTier::Large64M,
        state_flags: CHUNK_STATE_CLEAN,
        slice_id: 2,
        extent_runs: Vec::new(),
        single_slot_addr: Some(PhysicalSlotAddr {
            slice_id: SliceId(2),
            segment_id: 9,
            unit_index: 12,
            byte_offset_in_unit: 0,
        }),
        shadow_desc: None,
    };
    let encoded_large = fast_large.encode().unwrap();
    assert_eq!(encoded_large.len(), LOCAL_CHUNK_META_FAST_PATH_LEN);
    assert_eq!(LocalChunkMeta::decode(&encoded_large).unwrap(), fast_large);
}

#[test]
fn single_bit_flip_detection_all_checksums() {
    // Short zero-padded block matches explicit zero padding.
    let short = vec![0x3Cu8; 137];
    let mut padded = vec![0u8; CRC_BLOCK_SIZE_BYTES];
    padded[..137].copy_from_slice(&short);
    assert_eq!(crc32c_block_4k(&short), crc32c_block_4k(&padded));

    // Sub-block CRC vector verify catches single-bit flip with exact block_index.
    let mut sub = vec![0x5Au8; CRC_BLOCK_SIZE_BYTES * 4 + 19];
    let crcs = compute_subblock_crc_vec(&sub);
    assert_eq!(crcs.len(), 5);
    verify_subblock_crcs(&sub, &crcs).unwrap();
    sub[CRC_BLOCK_SIZE_BYTES * 2 + 123] ^= 1;
    let err = verify_subblock_crcs(&sub, &crcs).unwrap_err();
    assert!(matches!(
        err,
        ZulufsError::ChecksumMismatch { block_index: 2, .. }
    ));

    // 4. TinyKvHeader single-bit flip in header OR payload.
    let payload = vec![0x7Eu8; 9000];
    let hdr = TinyKvHeader::for_payload(
        ChunkVersion::new(ChainEpoch(2), SliceSeq(99)),
        3,
        0,
        &payload,
    )
    .unwrap();
    let mut raw_hdr = [0u8; TinyKvHeader::ENCODED_LEN];
    hdr.encode_into(&mut raw_hdr);
    let decoded_hdr = TinyKvHeader::decode_from(&raw_hdr).unwrap();
    assert_eq!(decoded_hdr, hdr);
    decoded_hdr.verify_payload(&payload).unwrap();

    // Flip every byte of TinyKvHeader at least once.
    for i in 0..TinyKvHeader::ENCODED_LEN {
        let mut mutated = raw_hdr;
        mutated[i] ^= 0x01;
        assert!(TinyKvHeader::decode_from(&mutated).is_err());
    }
    let mut bad_payload = payload.clone();
    bad_payload[4100] ^= 0x80;
    assert!(matches!(
        decoded_hdr.verify_payload(&bad_payload),
        Err(ZulufsError::ChecksumMismatch { block_index: 1, .. })
    ));

    // 5. WireFrameHeader single-bit flip across all 64 bytes.
    let frame = WireFrameHeader::new(
        7,
        0x01,
        123_456,
        ChainEpoch(9),
        ChunkVersion::new(ChainEpoch(9), SliceSeq(88)),
        4096,
        32,
    );
    let mut raw_frame = [0u8; WireFrameHeader::ENCODED_LEN];
    frame.encode_into(&mut raw_frame);
    let decoded_frame = WireFrameHeader::decode_from(&raw_frame).unwrap();
    assert_eq!(decoded_frame.chain_epoch(), ChainEpoch(9));
    assert_eq!(
        decoded_frame.prev_chunk_version(),
        ChunkVersion::new(ChainEpoch(9), SliceSeq(88))
    );
    for i in 0..WireFrameHeader::ENCODED_LEN {
        let mut mutated = raw_frame;
        mutated[i] ^= 0x01;
        assert!(WireFrameHeader::decode_from(&mutated).is_err());
    }

    // 6. Ephemeral xxh3_64 single-bit flip.
    let mut kv_block = vec![0x11u8; 40_960];
    let digest = ephemeral_block_xxh3_64(&kv_block);
    verify_ephemeral_block_xxh3_64(&kv_block, digest).unwrap();
    kv_block[20_000] ^= 0x10;
    assert!(matches!(
        verify_ephemeral_block_xxh3_64(&kv_block, digest),
        Err(ZulufsError::EphemeralDigestMismatch { .. })
    ));
}

proptest! {
    #[test]
    fn prop_ids_and_keys_roundtrip(
        shard in any::<u16>(),
        seq in 0u64..=MAX_LOCAL_INODE_SEQ,
        chunk_index in any::<u32>(),
        epoch in any::<u64>(),
        slice_seq in any::<u64>(),
        ns in any::<u64>(),
        salt in any::<u64>(),
        prefix in any::<u128>(),
        slice_count in 1u8..=64u8,
    ) {
        let inode = InodeId::new(HomeShardId(shard), seq).unwrap();
        prop_assert_eq!(inode.home_shard(), HomeShardId(shard));
        prop_assert_eq!(inode.local_seq(), seq);

        let cid = ChunkId::new(inode, chunk_index);
        let cid_bytes = cid.to_be_bytes();
        prop_assert_eq!(ChunkId::decode(&cid_bytes).unwrap(), cid);
        prop_assert!(cid.virtual_slice(slice_count).0 < slice_count);

        let ver = ChunkVersion::new(ChainEpoch(epoch), SliceSeq(slice_seq));
        let ver_bytes = ver.to_be_bytes();
        prop_assert_eq!(ChunkVersion::decode(&ver_bytes).unwrap(), ver);

        let kv_key = ChunkKvKey::new(KvNamespaceId(ns), ModelLayoutSalt(salt), prefix);
        let kv_bytes = kv_key.to_be_bytes();
        prop_assert_eq!(ChunkKvKey::decode(&kv_bytes).unwrap(), kv_key);
    }

    #[test]
    fn prop_wire_frame_and_rma_roundtrip(
        op_code in any::<u16>(),
        flags in any::<u32>(),
        request_id in any::<u64>(),
        chain_epoch in any::<u64>(),
        prev_epoch in any::<u64>(),
        prev_seq in any::<u64>(),
        payload_len in any::<u32>(),
        trailer_len in any::<u32>(),
        iova in any::<u64>(),
        rkey in any::<u32>(),
        rma_len in any::<u32>(),
    ) {
        let hdr = WireFrameHeader::new(
            op_code,
            flags,
            request_id,
            ChainEpoch(chain_epoch),
            ChunkVersion::new(ChainEpoch(prev_epoch), SliceSeq(prev_seq)),
            payload_len,
            trailer_len,
        );
        let mut raw = [0u8; WireFrameHeader::ENCODED_LEN];
        hdr.encode_into(&mut raw);
        let decoded = WireFrameHeader::decode_from(&raw).unwrap();
        prop_assert_eq!(decoded.op_code, op_code);
        prop_assert_eq!(decoded.flags, flags);
        prop_assert_eq!(decoded.request_id, request_id);
        prop_assert_eq!(decoded.chain_epoch, chain_epoch);
        prop_assert_eq!(decoded.prev_chunk_epoch, prev_epoch);
        prop_assert_eq!(decoded.prev_chunk_seq, prev_seq);
        prop_assert_eq!(decoded.payload_len, payload_len);
        prop_assert_eq!(decoded.trailer_len, trailer_len);

        let rma = RmaWindowDesc { iova, rkey, len: rma_len };
        let mut rma_raw = [0u8; RmaWindowDesc::ENCODED_LEN];
        rma.encode_into(&mut rma_raw);
        prop_assert_eq!(RmaWindowDesc::decode_from(&rma_raw), rma);
    }

    #[test]
    fn prop_dir_cursor_and_dentry_roundtrip(
        hash16 in any::<u16>(),
        prefix in any::<u32>(),
        tie_idx in 0u16..=MAX_DIR_CURSOR_TIE_IDX,
        inode_raw in any::<u64>(),
        ft_tag in 0u8..=2u8,
        name in proptest::collection::vec(any::<u8>(), 0..=255),
    ) {
        let cursor = DirCursor::encode(hash16, prefix, tie_idx).unwrap();
        prop_assert_eq!(cursor.as_raw() >> 63, 0);
        prop_assert_eq!(cursor.decode().unwrap(), (hash16, prefix, tie_idx));

        let entry = DirEntry {
            inode_id: InodeId::from_raw(inode_raw),
            file_type: FileType::try_from(ft_tag).unwrap(),
            name: Bytes::from(name),
        };
        let encoded = entry.encode();
        prop_assert_eq!(DirEntry::decode(&encoded).unwrap(), entry);
    }

    #[test]
    fn prop_inode_attr_roundtrip(
        shard in any::<u16>(),
        seq in 0u64..=MAX_LOCAL_INODE_SEQ,
        ft_tag in 0u8..=2u8,
        dur_tag in 0u8..=1u8,
        mode in any::<u32>(),
        size in any::<u64>(),
        data_gen in any::<u64>(),
        trunc_seq in any::<u32>(),
        pending_zero in proptest::option::of(any::<u64>()),
        has_overrides in any::<bool>(),
        alloc_view_id in any::<u32>(),
        stripe_width in any::<u16>(),
        seed in any::<u64>(),
        sparse_indices in proptest::collection::vec(0u32..10_000, 0..32),
        use_sparse in any::<bool>(),
        sym_bytes in proptest::collection::vec(any::<u8>(), 1..64),
    ) {
        let file_type = FileType::try_from(ft_tag).unwrap();
        let alloc_map = if use_sparse {
            let mut bm = RoaringBitmap::new();
            for idx in sparse_indices {
                bm.insert(idx);
            }
            ChunkAllocMap::Sparse(bm)
        } else {
            ChunkAllocMap::Dense { chunk_count: sparse_indices.len() as u32 }
        };

        let attr = InodeAttr {
            inode_id: InodeId::new(HomeShardId(shard), seq).unwrap(),
            file_type,
            mode,
            uid: 1000,
            gid: 1000,
            nlink: 1,
            size,
            atime_ns: 10,
            mtime_ns: 20,
            ctime_ns: 30,
            durability: DurabilityPolicy::try_from(dur_tag).unwrap(),
            data_generation: data_gen,
            truncate_seq: trunc_seq,
            pending_zero_offset: pending_zero,
            stripe_seed: StripeSeed {
                alloc_view_id,
                stripe_width,
                flags: 0,
                seed,
            },
            has_stripe_overrides: has_overrides,
            symlink_target: if file_type == FileType::Symlink {
                Some(Bytes::from(sym_bytes))
            } else {
                None
            },
            quota_root_ino: None,
            alloc_map,
        };
        let encoded = attr.encode().unwrap();
        prop_assert_eq!(InodeAttr::decode(&encoded).unwrap(), attr);
    }

    #[test]
    fn prop_local_chunk_meta_roundtrip(
        c_epoch in any::<u64>(),
        c_seq in any::<u64>(),
        d_epoch in any::<u64>(),
        d_seq in any::<u64>(),
        logical_len in 0u32..=(CHUNK_SIZE_BYTES as u32),
        trunc_seq in any::<u32>(),
        valid_bm in any::<u32>(),
        dirty_bm in any::<u32>(),
        run_count in 0usize..=16,
        with_shadow in any::<bool>(),
    ) {
        let runs: Vec<ExtentRun> = (0..run_count)
            .map(|i| ExtentRun {
                segment_id: i as u16,
                start_2m_unit: (i * 3) as u16,
                start_subblock: i as u8,
                subblock_count: 1,
            })
            .collect();
        let shadow_desc = if with_shadow {
            Some(ShadowSlotDesc {
                shadow_tier: SlotTier::Medium2M,
                shadow_subblock_mask: dirty_bm,
                shadow_logical_byte_len: logical_len,
                shadow_truncate_seq: trunc_seq,
                shadow_single_addr: None,
                shadow_extent_runs: vec![ExtentRun {
                    segment_id: 7,
                    start_2m_unit: 9,
                    start_subblock: 0,
                    subblock_count: 1,
                }],
            })
        } else {
            None
        };
        let meta = LocalChunkMeta {
            committed_version: ChunkVersion::new(ChainEpoch(c_epoch), SliceSeq(c_seq)),
            dirty_version: ChunkVersion::new(ChainEpoch(d_epoch), SliceSeq(d_seq)),
            logical_byte_len: logical_len,
            truncate_seq: trunc_seq,
            subblock_valid_bitmap: valid_bm,
            dirty_subblock_mask: dirty_bm,
            tier: SlotTier::Medium2M,
            state_flags: if with_shadow { CHUNK_STATE_DIRTY } else { CHUNK_STATE_CLEAN },
            slice_id: 3,
            extent_runs: runs,
            single_slot_addr: None,
            shadow_desc,
        };
        let encoded = meta.encode().unwrap();
        if run_count <= 2 && !with_shadow {
            prop_assert_eq!(encoded.len(), LOCAL_CHUNK_META_FAST_PATH_LEN);
        }
        prop_assert_eq!(LocalChunkMeta::decode(&encoded).unwrap(), meta);
    }

    #[test]
    fn prop_crc32c_single_bit_flip_detected(
        data in proptest::collection::vec(any::<u8>(), 1..=CRC_BLOCK_SIZE_BYTES),
        flip_byte_raw in any::<usize>(),
        flip_bit in 0u8..8u8,
    ) {
        let idx = flip_byte_raw % data.len();
        let orig_block_crc = crc32c_block_4k(&data);
        let orig_exact_crc = crc32c_exact(&data);
        let mut corrupted = data;
        corrupted[idx] ^= 1u8 << flip_bit;
        prop_assert_ne!(crc32c_block_4k(&corrupted), orig_block_crc);
        prop_assert_ne!(crc32c_exact(&corrupted), orig_exact_crc);
    }

    #[test]
    fn prop_dir_cursor_strict_lexicographic_order(
        h1 in any::<u16>(),
        p1 in any::<u32>(),
        t1 in 0u16..=MAX_DIR_CURSOR_TIE_IDX,
        h2 in any::<u16>(),
        p2 in any::<u32>(),
        t2 in 0u16..=MAX_DIR_CURSOR_TIE_IDX,
    ) {
        let c1 = DirCursor::encode(h1, p1, t1).unwrap();
        let c2 = DirCursor::encode(h2, p2, t2).unwrap();
        prop_assert_eq!((h1, p1, t1).cmp(&(h2, p2, t2)), c1.cmp(&c2));
    }
}

#[test]
fn sha256_hmac_sha256_rfc4231_vectors_and_control_auth_envelopes() {
    use zulufs_common::{
        ControlAuthRole, HmacSha256, HostId, NodeAuthCredential, RackId, RpcOpCode, Sha256,
        TargetId, ZulufsError, derive_target_node_key, endpoint_host_part,
        format_target_node_token, hex_decode_32, hex_encode_32, open_authenticated_payload,
        secret_from_token_str,
    };

    // 1. FIPS 180-4 SHA-256 standard vectors ("", "abc", 448-bit multi-block).
    assert_eq!(
        hex_encode_32(&Sha256::digest(b"")),
        "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
    );
    assert_eq!(
        hex_encode_32(&Sha256::digest(b"abc")),
        "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
    );
    assert_eq!(
        hex_encode_32(&Sha256::digest(
            b"abcdbcdecdefdefgefghfghighijhijkijkljklmklmnlmnomnopnopq"
        )),
        "248d6a61d20638b8e5c026930c3e6039a33ce45964ff2167f6ecedd419db06c1"
    );

    // 2. RFC 4231 HMAC-SHA256 Test Cases 1 & 2.
    assert_eq!(
        hex_encode_32(&HmacSha256::compute(&[0x0bu8; 20], b"Hi There")),
        "b0344c61d8db38535ca8afceaf0bf12b881dc200c9833da726e9376c2e32cff7"
    );
    assert_eq!(
        hex_encode_32(&HmacSha256::compute(
            b"Jefe",
            b"what do ya want for nothing?"
        )),
        "5bdcc146bf60754e6a042426089575c75a003f089d2739839dec58b964ec3843"
    );

    // 3. Token parsing, high-entropy 256-bit hex enforcement, and target-scoped identity binding.
    assert!(secret_from_token_str("too-short").is_err());
    assert!(
        secret_from_token_str("cluster-node-secret-passphrase-2026").is_err(),
        "human-memorable passphrases must be rejected"
    );
    assert!(
        secret_from_token_str(&"00".repeat(32)).is_err(),
        "all-zero 64-hex key must be rejected"
    );
    assert!(
        secret_from_token_str(&"aa".repeat(32)).is_err(),
        "uniform-byte 64-hex key must be rejected"
    );
    let cluster_key =
        secret_from_token_str("9f86d081884c7d659a2feaa0c55ad015a3bf4f1b2b0b822cd15d6c15b0f00a08")
            .unwrap();
    assert_eq!(
        hex_decode_32(&hex_encode_32(&cluster_key)).unwrap(),
        cluster_key
    );
    let scoped_tok = format_target_node_token(
        &cluster_key,
        TargetId(4),
        HostId(4),
        RackId(2),
        "10.10.2.4:9101",
    );
    match NodeAuthCredential::parse_token_str(&scoped_tok).unwrap() {
        NodeAuthCredential::TargetScoped(k) => {
            assert_eq!(
                k,
                derive_target_node_key(
                    &cluster_key,
                    TargetId(4),
                    HostId(4),
                    RackId(2),
                    "10.10.2.4:9101"
                )
            );
            assert_ne!(
                k,
                derive_target_node_key(
                    &cluster_key,
                    TargetId(4),
                    HostId(5),
                    RackId(2),
                    "10.10.2.4:9101"
                ),
                "host_id change must invalidate target-scoped key"
            );
            assert_ne!(
                k,
                derive_target_node_key(
                    &cluster_key,
                    TargetId(4),
                    HostId(4),
                    RackId(3),
                    "10.10.2.4:9101"
                ),
                "rack_id change must invalidate target-scoped key"
            );
            assert_ne!(
                k,
                derive_target_node_key(
                    &cluster_key,
                    TargetId(4),
                    HostId(4),
                    RackId(2),
                    "10.10.2.5:9101"
                ),
                "endpoint change must invalidate target-scoped key"
            );
        }
        NodeAuthCredential::ClusterSecret(_) => panic!("expected TargetScoped credential"),
    }
    assert_eq!(endpoint_host_part("127.0.0.1:9101"), "127.0.0.1");
    assert_eq!(endpoint_host_part("[::1]:9101"), "::1");

    // 4. Replay-bounded v2 nonce-bound HMAC-SHA256 envelope verification and tamper rejection.
    assert_eq!(zulufs_common::CONTROL_AUTH_ENVELOPE_LEN, 57);
    let admin_key =
        secret_from_token_str("4b227777d4dd1fc61c6f884f48641d02b4d121d3fd328cb08b5531fcacdabf8a")
            .unwrap();
    let body = b"drain-target-3";
    let nonce = [0x42u8; 16];
    let hdr = WireFrameHeader::new(
        RpcOpCode::PlacementStartTargetDrain as u16,
        zulufs_common::WIRE_FLAG_MUTATING | zulufs_common::WIRE_FLAG_HAS_AUTH_ENVELOPE,
        1,
        ChainEpoch(7),
        zulufs_common::ChunkVersion {
            epoch: ChainEpoch(3),
            seq: zulufs_common::SliceSeq(19),
        },
        0,
        0,
    )
    .with_target_shard(zulufs_common::HomeShardId(0))
    .with_chain_scope(zulufs_common::ChainId(11), ChainEpoch(7), false);
    let hdr_ctx = hdr.auth_context();
    let sealed = zulufs_common::seal_authenticated_payload_with_nonce(
        ControlAuthRole::OperatorAdmin,
        &admin_key,
        RpcOpCode::PlacementStartTargetDrain as u16,
        hdr_ctx,
        1_000_000,
        nonce,
        body,
    );
    let (role, ts, got_nonce, opened) = zulufs_common::open_authenticated_payload_with_meta(
        &sealed,
        RpcOpCode::PlacementStartTargetDrain as u16,
        hdr_ctx,
        1_005_000,
        30_000,
        |r, _| {
            assert_eq!(r, ControlAuthRole::OperatorAdmin);
            Ok(admin_key)
        },
    )
    .unwrap();
    assert_eq!(role, ControlAuthRole::OperatorAdmin);
    assert_eq!(ts, 1_000_000);
    assert_eq!(got_nonce, nonce);
    assert_eq!(opened, body);

    let (role2, opened2) = open_authenticated_payload(
        &sealed,
        RpcOpCode::PlacementStartTargetDrain as u16,
        hdr_ctx,
        1_005_000,
        30_000,
        |_, _| Ok(admin_key),
    )
    .unwrap();
    assert_eq!(role2, ControlAuthRole::OperatorAdmin);
    assert_eq!(opened2, body);

    // Transport retry / lane flags excluded from `auth_context()` must still verify.
    let mut retry_hdr = hdr;
    retry_hdr.flags |= zulufs_common::WIRE_FLAG_TCP_FALLBACK | zulufs_common::WIRE_FLAG_RDMA_RKEY;
    assert_eq!(retry_hdr.auth_context(), hdr_ctx);
    assert!(
        open_authenticated_payload(
            &sealed,
            RpcOpCode::PlacementStartTargetDrain as u16,
            retry_hdr.auth_context(),
            1_005_000,
            30_000,
            |_, _| Ok(admin_key),
        )
        .is_ok()
    );

    // Tampering target_shard, chain_id, chain_epoch, mutating flag, prev_chunk_seq, or reserved
    // must fail request verification.
    let mut bad_headers = [hdr; 6];
    bad_headers[0] = bad_headers[0].with_target_shard(zulufs_common::HomeShardId(1));
    bad_headers[1] =
        bad_headers[1].with_chain_scope(zulufs_common::ChainId(12), ChainEpoch(7), false);
    bad_headers[2].chain_epoch = 8;
    bad_headers[3].flags &= !zulufs_common::WIRE_FLAG_MUTATING;
    bad_headers[4].prev_chunk_seq = 20;
    bad_headers[5].reserved ^= 1u64 << 63;
    for bad in bad_headers {
        assert!(matches!(
            open_authenticated_payload(
                &sealed,
                RpcOpCode::PlacementStartTargetDrain as u16,
                bad.auth_context(),
                1_005_000,
                30_000,
                |_, _| Ok(admin_key),
            ),
            Err(ZulufsError::PermissionDenied(_))
        ));
    }

    // Zero nonce must fail closed with PermissionDenied.
    let zero_nonce_sealed = zulufs_common::seal_authenticated_payload_with_nonce(
        ControlAuthRole::OperatorAdmin,
        &admin_key,
        RpcOpCode::PlacementStartTargetDrain as u16,
        hdr_ctx,
        1_000_000,
        [0u8; 16],
        body,
    );
    assert!(matches!(
        zulufs_common::open_authenticated_payload_with_meta(
            &zero_nonce_sealed,
            RpcOpCode::PlacementStartTargetDrain as u16,
            hdr_ctx,
            1_005_000,
            30_000,
            |_, _| Ok(admin_key),
        ),
        Err(ZulufsError::PermissionDenied(_))
    ));

    // Tampered nonce byte must fail closed with PermissionDenied.
    let mut bad_nonce = sealed.clone();
    bad_nonce[9] ^= 0x01;
    assert!(matches!(
        open_authenticated_payload(
            &bad_nonce,
            RpcOpCode::PlacementStartTargetDrain as u16,
            hdr_ctx,
            1_005_000,
            30_000,
            |_, _| Ok(admin_key),
        ),
        Err(ZulufsError::PermissionDenied(_))
    ));

    // Skew > max_skew_ms must fail closed with PermissionDenied.
    assert!(matches!(
        open_authenticated_payload(
            &sealed,
            RpcOpCode::PlacementStartTargetDrain as u16,
            hdr_ctx,
            1_100_000,
            30_000,
            |_, _| Ok(admin_key),
        ),
        Err(ZulufsError::PermissionDenied(_))
    ));

    // Wrong opcode or tampered payload byte must fail closed with PermissionDenied.
    assert!(matches!(
        open_authenticated_payload(
            &sealed,
            RpcOpCode::PlacementCancelTargetDrain as u16,
            hdr_ctx,
            1_005_000,
            30_000,
            |_, _| Ok(admin_key),
        ),
        Err(ZulufsError::PermissionDenied(_))
    ));
    let mut tampered = sealed.clone();
    *tampered.last_mut().unwrap() ^= 0x01;
    assert!(matches!(
        open_authenticated_payload(
            &tampered,
            RpcOpCode::PlacementStartTargetDrain as u16,
            hdr_ctx,
            1_005_000,
            30_000,
            |_, _| Ok(admin_key),
        ),
        Err(ZulufsError::PermissionDenied(_))
    ));

    // Nonce-bound authenticated response roundtrip and tamper/binding rejections.
    let resp_body = b"healing-tasks-resp";
    let sealed_resp = zulufs_common::seal_authenticated_response(
        &admin_key,
        RpcOpCode::PlacementPollHealingTasks as u16,
        hdr_ctx,
        &nonce,
        TargetId(7),
        resp_body,
    );
    assert_eq!(
        zulufs_common::open_authenticated_response(
            &sealed_resp,
            &admin_key,
            RpcOpCode::PlacementPollHealingTasks as u16,
            hdr_ctx,
            &nonce,
            TargetId(7),
        )
        .unwrap(),
        resp_body
    );
    assert!(matches!(
        zulufs_common::open_authenticated_response(
            &sealed_resp[..10],
            &admin_key,
            RpcOpCode::PlacementPollHealingTasks as u16,
            hdr_ctx,
            &nonce,
            TargetId(7),
        ),
        Err(ZulufsError::PermissionDenied(_))
    ));
    let mut tampered_resp = sealed_resp.clone();
    tampered_resp[0] ^= 0x80;
    assert!(matches!(
        zulufs_common::open_authenticated_response(
            &tampered_resp,
            &admin_key,
            RpcOpCode::PlacementPollHealingTasks as u16,
            hdr_ctx,
            &nonce,
            TargetId(7),
        ),
        Err(ZulufsError::PermissionDenied(_))
    ));
    assert!(matches!(
        zulufs_common::open_authenticated_response(
            &sealed_resp,
            &admin_key,
            RpcOpCode::PlacementTargetHeartbeat as u16,
            hdr_ctx,
            &nonce,
            TargetId(7),
        ),
        Err(ZulufsError::PermissionDenied(_))
    ));
    assert!(matches!(
        zulufs_common::open_authenticated_response(
            &sealed_resp,
            &admin_key,
            RpcOpCode::PlacementPollHealingTasks as u16,
            hdr_ctx,
            &[0x99u8; 16],
            TargetId(7),
        ),
        Err(ZulufsError::PermissionDenied(_))
    ));
    assert!(matches!(
        zulufs_common::open_authenticated_response(
            &sealed_resp,
            &admin_key,
            RpcOpCode::PlacementPollHealingTasks as u16,
            hdr_ctx,
            &nonce,
            TargetId(8),
        ),
        Err(ZulufsError::PermissionDenied(_))
    ));
    for bad in bad_headers {
        assert!(matches!(
            zulufs_common::open_authenticated_response(
                &sealed_resp,
                &admin_key,
                RpcOpCode::PlacementPollHealingTasks as u16,
                bad.auth_context(),
                &nonce,
                TargetId(7),
            ),
            Err(ZulufsError::PermissionDenied(_))
        ));
    }

    let peer_resp_body = b"raft-vote-resp";
    let sealed_peer_resp = zulufs_common::seal_authenticated_peer_response(
        &cluster_key,
        RpcOpCode::RaftVote as u16,
        hdr_ctx,
        &nonce,
        2,
        peer_resp_body,
    );
    assert_eq!(
        zulufs_common::open_authenticated_peer_response(
            &sealed_peer_resp,
            &cluster_key,
            RpcOpCode::RaftVote as u16,
            hdr_ctx,
            &nonce,
            2,
        )
        .unwrap(),
        peer_resp_body
    );
    assert!(matches!(
        zulufs_common::open_authenticated_peer_response(
            &sealed_peer_resp,
            &cluster_key,
            RpcOpCode::RaftVote as u16,
            hdr_ctx,
            &nonce,
            3,
        ),
        Err(ZulufsError::PermissionDenied(_))
    ));
    assert!(matches!(
        zulufs_common::open_authenticated_peer_response(
            &sealed_peer_resp,
            &cluster_key,
            RpcOpCode::RaftAppendEntries as u16,
            hdr_ctx,
            &nonce,
            2,
        ),
        Err(ZulufsError::PermissionDenied(_))
    ));
    assert!(matches!(
        zulufs_common::open_authenticated_peer_response(
            &sealed_peer_resp,
            &cluster_key,
            RpcOpCode::RaftVote as u16,
            hdr_ctx,
            &[0x77u8; 16],
            2,
        ),
        Err(ZulufsError::PermissionDenied(_))
    ));
    for bad in bad_headers {
        assert!(matches!(
            zulufs_common::open_authenticated_peer_response(
                &sealed_peer_resp,
                &cluster_key,
                RpcOpCode::RaftVote as u16,
                bad.auth_context(),
                &nonce,
                2,
            ),
            Err(ZulufsError::PermissionDenied(_))
        ));
    }

    let admin_resp_body = b"drain-completed-resp";
    let sealed_admin_resp = zulufs_common::seal_authenticated_admin_response(
        &admin_key,
        ControlAuthRole::OperatorAdmin,
        RpcOpCode::PlacementGetDrainStatus as u16,
        hdr_ctx,
        &nonce,
        1,
        admin_resp_body,
    );
    assert_eq!(
        sealed_admin_resp.len(),
        zulufs_common::CONTROL_AUTH_ADMIN_RESP_ENVELOPE_LEN + admin_resp_body.len()
    );
    let (responder_id, opened_admin_resp) = zulufs_common::open_authenticated_admin_response(
        &sealed_admin_resp,
        &admin_key,
        ControlAuthRole::OperatorAdmin,
        RpcOpCode::PlacementGetDrainStatus as u16,
        hdr_ctx,
        &nonce,
    )
    .unwrap();
    assert_eq!(responder_id, 1);
    assert_eq!(opened_admin_resp, admin_resp_body);
    // Role mismatch, opcode mismatch, nonce mismatch, zero responder_node_id, and tampered responder_node_id must fail closed.
    assert!(matches!(
        zulufs_common::open_authenticated_admin_response(
            &sealed_admin_resp,
            &admin_key,
            ControlAuthRole::BreakGlassAdmin,
            RpcOpCode::PlacementGetDrainStatus as u16,
            hdr_ctx,
            &nonce,
        ),
        Err(ZulufsError::PermissionDenied(_))
    ));
    assert!(matches!(
        zulufs_common::open_authenticated_admin_response(
            &sealed_admin_resp,
            &admin_key,
            ControlAuthRole::OperatorAdmin,
            RpcOpCode::PlacementStartTargetDrain as u16,
            hdr_ctx,
            &nonce,
        ),
        Err(ZulufsError::PermissionDenied(_))
    ));
    assert!(matches!(
        zulufs_common::open_authenticated_admin_response(
            &sealed_admin_resp,
            &admin_key,
            ControlAuthRole::OperatorAdmin,
            RpcOpCode::PlacementGetDrainStatus as u16,
            hdr_ctx,
            &[0x13u8; 16],
        ),
        Err(ZulufsError::PermissionDenied(_))
    ));
    for bad in bad_headers {
        assert!(matches!(
            zulufs_common::open_authenticated_admin_response(
                &sealed_admin_resp,
                &admin_key,
                ControlAuthRole::OperatorAdmin,
                RpcOpCode::PlacementGetDrainStatus as u16,
                bad.auth_context(),
                &nonce,
            ),
            Err(ZulufsError::PermissionDenied(_))
        ));
    }
    let zero_node_admin_resp = zulufs_common::seal_authenticated_admin_response(
        &admin_key,
        ControlAuthRole::OperatorAdmin,
        RpcOpCode::PlacementGetDrainStatus as u16,
        hdr_ctx,
        &nonce,
        0,
        admin_resp_body,
    );
    assert!(matches!(
        zulufs_common::open_authenticated_admin_response(
            &zero_node_admin_resp,
            &admin_key,
            ControlAuthRole::OperatorAdmin,
            RpcOpCode::PlacementGetDrainStatus as u16,
            hdr_ctx,
            &nonce,
        ),
        Err(ZulufsError::PermissionDenied(_))
    ));
    let mut tampered_admin_node = sealed_admin_resp.clone();
    tampered_admin_node[0] = 2;
    assert!(matches!(
        zulufs_common::open_authenticated_admin_response(
            &tampered_admin_node,
            &admin_key,
            ControlAuthRole::OperatorAdmin,
            RpcOpCode::PlacementGetDrainStatus as u16,
            hdr_ctx,
            &nonce,
        ),
        Err(ZulufsError::PermissionDenied(_))
    ));

    // 5. Domain separation between TargetNode admission keys and CoordinatorFence keys (`PRRT_kwDOWc4Yj87J-oes`).
    assert_eq!(
        ControlAuthRole::from_u8(5),
        Some(ControlAuthRole::CoordinatorFence)
    );
    let admission_key = zulufs_common::derive_target_node_key(
        &cluster_key,
        TargetId(4),
        HostId(4),
        RackId(2),
        "10.10.2.4:9101",
    );
    let fence_key = zulufs_common::derive_target_fence_key(
        &cluster_key,
        TargetId(4),
        HostId(4),
        RackId(2),
        "10.10.2.4:9101",
    );
    assert_ne!(
        admission_key, fence_key,
        "CoordinatorFence key must be cryptographically domain-separated from TargetNode admission key"
    );
    assert_eq!(
        fence_key,
        zulufs_common::derive_target_fence_key_from_admission_key(&admission_key)
    );

    // 6. Per-target scrub key domain separation, token parsing, and non-zero unique nonces.
    let op_secret = [0x5Au8; 32];
    let scrub_key_a = zulufs_common::derive_target_scrub_key(
        &op_secret,
        TargetId(4),
        HostId(4),
        RackId(2),
        "10.10.2.4:9101",
    );
    let scrub_key_b = zulufs_common::derive_target_scrub_key(
        &op_secret,
        TargetId(5),
        HostId(4),
        RackId(2),
        "10.10.2.4:9101",
    );
    let scrub_key_ep = zulufs_common::derive_target_scrub_key(
        &op_secret,
        TargetId(4),
        HostId(4),
        RackId(2),
        "10.10.2.4:9102",
    );
    let adm_same_secret = zulufs_common::derive_target_node_key(
        &op_secret,
        TargetId(4),
        HostId(4),
        RackId(2),
        "10.10.2.4:9101",
    );
    let fence_same_secret = zulufs_common::derive_target_fence_key(
        &op_secret,
        TargetId(4),
        HostId(4),
        RackId(2),
        "10.10.2.4:9101",
    );
    assert_ne!(scrub_key_a, scrub_key_b);
    assert_ne!(scrub_key_a, scrub_key_ep);
    assert_ne!(scrub_key_a, adm_same_secret);
    assert_ne!(scrub_key_a, fence_same_secret);

    let scrub_tok = zulufs_common::format_target_scrub_token(
        &op_secret,
        TargetId(4),
        HostId(4),
        RackId(2),
        "10.10.2.4:9101",
    );
    assert_eq!(
        zulufs_common::parse_target_scrub_token(&scrub_tok).unwrap(),
        scrub_key_a
    );
    assert!(matches!(
        zulufs_common::parse_target_scrub_token(&hex_encode_32(&op_secret)),
        Err(ZulufsError::PermissionDenied(_))
    ));
    let n1 = zulufs_common::random_auth_nonce();
    let n2 = zulufs_common::random_auth_nonce();
    assert_ne!(n1, [0u8; 16]);
    assert_ne!(n2, [0u8; 16]);
    assert_ne!(n1, n2);
}
