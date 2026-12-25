//! Bitmap-only RocksDB `MergeOperator` (`SliceSegMeta` 12-byte deltas & `PurgedInodeBitmap`
//! `RoaringTreemap` unions) with associative `PartialMergeMulti` collapsing.

use std::collections::BTreeMap;

use roaring::RoaringTreemap;
use rocksdb::MergeOperands;
use zulufs_common::SegmentRole;

use crate::traits::{
    PURGED_INODE_LIST_TAG, PURGED_INODE_TREEMAP_TAG, PurgedInodeDelta, RmwOp, SliceSegMetaDelta,
    apply_rmw_operands,
};

fn detect_tag_domain(tag: u8) -> Option<RmwOp> {
    if SliceSegMetaDelta::is_valid_tag(tag) {
        Some(RmwOp::SliceSegMetaDelta)
    } else if tag == PURGED_INODE_LIST_TAG || tag == PURGED_INODE_TREEMAP_TAG {
        Some(RmwOp::PurgedInodeDelta)
    } else {
        None
    }
}

fn detect_domain(operands: &MergeOperands) -> Option<RmwOp> {
    for op in operands {
        if let Some(&tag) = op.first() {
            return detect_tag_domain(tag);
        }
    }
    None
}

/// Associatively collapses a sequence of packed `12-Byte` [`SliceSegMetaDelta`] operands into a
/// deduplicated canonical sequence of `12-Byte` deltas (last-write-wins per bit/role, monotonic
/// `max` for `AdvanceZeroFrontier`).
pub fn collapse_slice_seg_deltas<'a, I>(operands: I) -> Option<Vec<u8>>
where
    I: IntoIterator<Item = &'a [u8]>,
{
    // Keyed by `(tier_order, bit_idx)`: 0 = 64M, 1 = 2M, 2 = 256K.
    let mut bits = BTreeMap::<(u8, u32), bool>::new();
    let mut max_frontier: Option<u64> = None;
    let mut last_role: Option<SegmentRole> = None;
    let mut saw_any = false;

    for operand in operands {
        if operand.is_empty() {
            continue;
        }
        for delta in SliceSegMetaDelta::decode_packed(operand).ok()? {
            saw_any = true;
            match delta {
                SliceSegMetaDelta::SetBit64M(b) => {
                    bits.insert((0, b), true);
                }
                SliceSegMetaDelta::ClearBit64M(b) => {
                    bits.insert((0, b), false);
                }
                SliceSegMetaDelta::SetBit2M(b) => {
                    bits.insert((1, b), true);
                }
                SliceSegMetaDelta::ClearBit2M(b) => {
                    bits.insert((1, b), false);
                }
                SliceSegMetaDelta::SetBit256K(b) => {
                    bits.insert((2, b), true);
                }
                SliceSegMetaDelta::ClearBit256K(b) => {
                    bits.insert((2, b), false);
                }
                SliceSegMetaDelta::AdvanceZeroFrontier(f) => {
                    max_frontier = Some(max_frontier.map_or(f, |cur| cur.max(f)));
                }
                SliceSegMetaDelta::SetSegmentRole(role) => {
                    last_role = Some(role);
                }
            }
        }
    }

    if !saw_any {
        return None;
    }

    let count = bits.len() + usize::from(max_frontier.is_some()) + usize::from(last_role.is_some());
    let mut out = Vec::with_capacity(count * SliceSegMetaDelta::ENCODED_LEN);

    if let Some(role) = last_role {
        out.extend_from_slice(&SliceSegMetaDelta::SetSegmentRole(role).encode());
    }
    if let Some(frontier) = max_frontier {
        out.extend_from_slice(&SliceSegMetaDelta::AdvanceZeroFrontier(frontier).encode());
    }
    for ((tier, bit), is_set) in bits {
        let delta = match (tier, is_set) {
            (0, true) => SliceSegMetaDelta::SetBit64M(bit),
            (0, false) => SliceSegMetaDelta::ClearBit64M(bit),
            (1, true) => SliceSegMetaDelta::SetBit2M(bit),
            (1, false) => SliceSegMetaDelta::ClearBit2M(bit),
            (_, true) => SliceSegMetaDelta::SetBit256K(bit),
            (_, false) => SliceSegMetaDelta::ClearBit256K(bit),
        };
        out.extend_from_slice(&delta.encode());
    }

    Some(out)
}

/// RocksDB `FullMergeV2` callback applying bitmap-only deltas onto a base value.
pub(crate) fn full_merge(
    _key: &[u8],
    existing_val: Option<&[u8]>,
    operands: &MergeOperands,
) -> Option<Vec<u8>> {
    let Some(domain) = detect_domain(operands) else {
        return existing_val.map(|v| v.to_vec());
    };
    apply_rmw_operands(existing_val, domain, operands).ok()
}

/// RocksDB `PartialMergeMulti` callback associatively collapsing consecutive bitmap deltas.
pub(crate) fn partial_merge(
    _key: &[u8],
    existing_val: Option<&[u8]>,
    operands: &MergeOperands,
) -> Option<Vec<u8>> {
    let domain = existing_val
        .and_then(|v| v.first().copied())
        .and_then(detect_tag_domain)
        .or_else(|| detect_domain(operands))?;

    match domain {
        RmwOp::SliceSegMetaDelta => {
            let mut slices: Vec<&[u8]> = existing_val.into_iter().collect();
            slices.extend(operands);
            collapse_slice_seg_deltas(slices)
        }
        RmwOp::PurgedInodeDelta => {
            let mut map = RoaringTreemap::new();
            for op in existing_val.into_iter().chain(operands) {
                if !op.is_empty() {
                    PurgedInodeDelta::apply_operand_to_treemap(op, &mut map).ok()?;
                }
            }
            PurgedInodeDelta::encode_treemap(&map).ok()
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::traits::SliceSegMeta;
    use zulufs_common::InodeId;

    #[test]
    fn partial_merge_slice_seg_deltas_is_associative() {
        let a = [
            SliceSegMetaDelta::SetBit256K(10).encode(),
            SliceSegMetaDelta::AdvanceZeroFrontier(4096).encode(),
            SliceSegMetaDelta::SetBit2M(7).encode(),
        ]
        .concat();
        let b = [
            SliceSegMetaDelta::ClearBit256K(10).encode(),
            SliceSegMetaDelta::SetBit256K(11).encode(),
            SliceSegMetaDelta::AdvanceZeroFrontier(2048).encode(),
            SliceSegMetaDelta::SetSegmentRole(SegmentRole::Ephemeral).encode(),
        ]
        .concat();
        let c = [
            SliceSegMetaDelta::SetBit256K(10).encode(),
            SliceSegMetaDelta::ClearBit2M(7).encode(),
            SliceSegMetaDelta::AdvanceZeroFrontier(8192).encode(),
            SliceSegMetaDelta::SetSegmentRole(SegmentRole::Durable).encode(),
        ]
        .concat();

        let ab = collapse_slice_seg_deltas([a.as_slice(), b.as_slice()]).expect("ab");
        let left = collapse_slice_seg_deltas([ab.as_slice(), c.as_slice()]).expect("left");

        let bc = collapse_slice_seg_deltas([b.as_slice(), c.as_slice()]).expect("bc");
        let right = collapse_slice_seg_deltas([a.as_slice(), bc.as_slice()]).expect("right");

        assert_eq!(left, right);

        let mut meta = SliceSegMeta::new(42, SegmentRole::Durable);
        for d in SliceSegMetaDelta::decode_packed(&left).expect("decode") {
            meta.apply_delta(d).expect("apply");
        }
        assert!(meta.is_bit_256k_set(10));
        assert!(meta.is_bit_256k_set(11));
        assert!(!meta.is_bit_2m_set(7));
        assert_eq!(meta.zero_warmed_frontier, 8192);
        assert_eq!(meta.role, SegmentRole::Durable);
    }

    #[test]
    fn purged_inode_delta_treemap_roundtrip() {
        let d1 =
            PurgedInodeDelta::from_inodes([InodeId::from_raw(10), InodeId::from_raw(1 << 48 | 5)])
                .encode();
        let mut map = RoaringTreemap::new();
        PurgedInodeDelta::apply_operand_to_treemap(&d1, &mut map).expect("decode");
        assert!(map.contains(10));
        assert!(map.contains((1 << 48) | 5));

        let encoded_tm = PurgedInodeDelta::encode_treemap(&map).expect("encode treemap");
        let mut map2 = RoaringTreemap::new();
        PurgedInodeDelta::apply_operand_to_treemap(&encoded_tm, &mut map2).expect("apply");
        assert_eq!(map, map2);
    }
}
