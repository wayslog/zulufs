//! CRAQ chain healing, `< 1 ms` `Epoch E+1` `PendingDirty` `Splice Handshake` (`Present | Absent`),
//! range-scan-free `ChainMutationLog` / `CraqFetchChunkDigest(digest_base_seq)` RPCs, and
//! two-step `4a. ProbationCatchUp -> 4b. TailSyncing -> Serving` recovery (`ADR-0003`, `ADR-0012`).

use std::collections::{BTreeMap, BTreeSet, HashSet};

use bytes::Bytes;
use zulufs_common::{
    CHUNK_STATE_REDIRECTED_TOMBSTONE, ChainEpoch, ChainId, ChainMutationKind, ChunkDigestEntry,
    ChunkId, ChunkVersion, CompleteProbationReq, CompleteProbationResp, CraqFetchChunkDigestReq,
    CraqFetchChunkDigestResp, CraqFetchChunkRawReq, CraqFetchChunkRawResp, CraqFetchMutationLogReq,
    CraqFetchMutationLogResp, CraqSplicePendingDirtyReq, CraqSplicePendingDirtyResp, DirtyOpKind,
    PromoteTailLearnerReq, Result, RpcOpCode, SUBBLOCK_SIZE_BYTES, SpliceChunkEntry,
    SpliceChunkState, TINY_KV_MAX_BYTES, TargetId, WireFrameHeader, ZulufsError,
};
use zulufs_io::HopChannel;
use zulufs_kv::KvEngine;
use zulufs_transport::{EndpointAddr, RpcContext};

use crate::craq::pipeline::{fetch_chunk_raw_from_peer, local_to_wire_checksums};
use crate::engine::meta_store::CHAIN_MUTATION_LOG_CAPACITY;
use crate::rpc_server::StorageRpcServer;
use crate::worker::ReadRangeReq;

/// Ensures the `< 1 ms` `Epoch E+1` `PendingDirty` splice handshake has completed for `(chain_id, chain_epoch)`.
///
/// Gates BOTH `Epoch E+1` writes AND `CraqQueryCommittedVersion` / overlapping-dirty reads (`P0-4`).
pub async fn ensure_chain_spliced<K: KvEngine>(
    server: &StorageRpcServer<K>,
    chain_id: ChainId,
    chain_epoch: ChainEpoch,
) -> Result<()> {
    if server.splice_gate().is_spliced(chain_id, chain_epoch) {
        return Ok(());
    }
    let lock = server.splice_gate().chain_lock(chain_id);
    let _g = lock.lock().await;
    if server.splice_gate().is_spliced(chain_id, chain_epoch) {
        return Ok(());
    }

    let (members, _learner) = server.chain_members_and_learner(chain_id, chain_epoch)?;
    let my_tid = server.target_id();
    let tail_tid = *members.last().ok_or(ZulufsError::StaleChainEpoch {
        expected: chain_epoch,
        actual: chain_epoch,
    })?;

    if tail_tid == my_tid {
        // We are `Tail`: execute local `pdirty` promotion/rollback splice directly (`0` self-RPC!).
        let _ = splice_local_tail_pdirty(server, chain_id, &[]).await?;
        server.head_coord().clear_chain(chain_id);
        server.tail_queue().clear_chain(chain_id);
        server.splice_gate().mark_spliced(chain_id, chain_epoch);
        return Ok(());
    }

    // We are `Head` or `Mid`: gather local `pdirty/{chain_id}/*` chunk IDs and send to `Tail`.
    let local_pdirty = server
        .target()
        .meta_store()
        .scan_pending_dirty_for_chain(&**server.target().kv(), chain_id)
        .await?;
    let mut sender_chunks: Vec<ChunkId> = Vec::new();
    for entry in &local_pdirty {
        if !sender_chunks.contains(&entry.chunk_id) {
            sender_chunks.push(entry.chunk_id);
        }
    }

    let tail_ep = server.target_endpoint(tail_tid)?;
    let req = CraqSplicePendingDirtyReq {
        chain_id,
        chain_epoch,
        sender_pdirty_chunks: sender_chunks,
    };
    let hdr = WireFrameHeader::new(
        RpcOpCode::CraqSplicePendingDirty as u16,
        0,
        0,
        chain_epoch,
        ChunkVersion::ZERO,
        0,
        0,
    )
    .with_chain_scope(chain_id, chain_epoch, false);
    let inner = Bytes::from(zulufs_common::encode_compact(&req)?);
    let (hdr, payload) = server.seal_storage_peer_frame(tail_tid, hdr, inner);
    let raw = server
        .peer_client()
        .call_rpc(&tail_ep, hdr, payload)
        .await?;
    let resp: CraqSplicePendingDirtyResp = zulufs_common::decode_compact(&raw)?;

    server.head_coord().clear_chain(chain_id);
    for item in resp.entries {
        match item.state {
            SpliceChunkState::Present {
                committed_version: tail_ver,
                truncate_seq: tail_tseq,
            } => {
                // Commit all locally persisted shadows `<= tail_ver`, rollback strictly `> tail_ver`.
                if tail_ver != ChunkVersion::ZERO {
                    match server
                        .target()
                        .commit_clean_up_to_scoped(
                            chain_id,
                            item.chunk_id,
                            tail_ver,
                            HopChannel::AdminBg,
                        )
                        .await
                    {
                        Ok(_) | Err(ZulufsError::ChunkNotFound(_)) => {}
                        Err(ZulufsError::InvalidArgument(_)) => {
                            // Local replica did not have a shadow for `tail_ver`; full snapshot pull below repairs it.
                        }
                        Err(e) => return Err(e),
                    }
                }
                let _ = server
                    .target()
                    .rollback_dirty_above_scoped(chain_id, item.chunk_id, tail_ver)
                    .await?;

                // If local committed version still trails `Tail`, pull authoritative bytes from `Tail`!
                let local_after = server
                    .target()
                    .meta_store()
                    .get_chunk_meta(&**server.target().kv(), chain_id, item.chunk_id)
                    .await?;
                let local_ver = local_after
                    .as_ref()
                    .map_or(ChunkVersion::ZERO, |m| m.committed_version);
                if local_ver < tail_ver {
                    let (raw_meta, bytes) = fetch_chunk_raw_from_peer(
                        server.peer_client(),
                        server.target().pool(),
                        HopChannel::AdminBg,
                        &tail_ep,
                        chain_id,
                        chain_epoch,
                        item.chunk_id,
                        0,
                        u32::MAX,
                        tail_tseq,
                    )
                    .await?;
                    let _ = server
                        .target()
                        .install_full_chunk_snapshot_scoped(
                            chain_id,
                            item.chunk_id,
                            raw_meta.committed_version,
                            raw_meta.truncate_seq,
                            &bytes,
                            HopChannel::AdminBg,
                        )
                        .await?;
                }
                server
                    .head_coord()
                    .reseed_version(chain_id, item.chunk_id, tail_ver, tail_tseq);
            }
            SpliceChunkState::Tombstoned { new_chain_id } => {
                // P0-8: Tail has a RedirectedTombstone; preserve tombstone locally and clear dirty state!
                let _ = server
                    .target()
                    .rollback_dirty_above_scoped(chain_id, item.chunk_id, ChunkVersion::ZERO)
                    .await?;
                server
                    .target()
                    .tombstone_redirected_chunk_scoped(
                        chain_id,
                        item.chunk_id,
                        new_chain_id.unwrap_or(ChainId(0)),
                        false,
                    )
                    .await?;
                server
                    .head_coord()
                    .reseed_version(chain_id, item.chunk_id, ChunkVersion::ZERO, 0);
            }
            SpliceChunkState::Absent => {
                // R4 P0-1: Tail has NO chunk (e.g., Tail-committed `Delete` or aborted v=1 write):
                // delete local `chk/` and reclaim all `dsh/` & `pdirty/` so deleted chunks NEVER resurrect!
                let _ = server
                    .target()
                    .delete_chunk_if_seq_lt_scoped(chain_id, item.chunk_id, None)
                    .await?;
                server
                    .head_coord()
                    .reseed_version(chain_id, item.chunk_id, ChunkVersion::ZERO, 0);
            }
        }
    }

    server.splice_gate().mark_spliced(chain_id, chain_epoch);
    Ok(())
}

/// Runs on `Tail` to promote complete contiguous `pdirty/{chain_id}/*` entries, roll back torn/gapped
/// entries, and return authoritative `SpliceChunkState::Present | Absent` for
/// `sender_pdirty_chunks ∪ tail_pdirty_chunks` (`R4 P0-1`).
pub async fn splice_local_tail_pdirty<K: KvEngine>(
    server: &StorageRpcServer<K>,
    chain_id: ChainId,
    sender_pdirty_chunks: &[ChunkId],
) -> Result<Vec<SpliceChunkEntry>> {
    let entries = server
        .target()
        .meta_store()
        .scan_pending_dirty_for_chain(&**server.target().kv(), chain_id)
        .await?;

    let mut by_chunk: BTreeMap<ChunkId, Vec<_>> = BTreeMap::new();
    let mut union_chunks: BTreeSet<ChunkId> = sender_pdirty_chunks.iter().copied().collect();
    for e in entries {
        union_chunks.insert(e.chunk_id);
        by_chunk.entry(e.chunk_id).or_default().push(e);
    }

    for (cid, mut list) in by_chunk {
        list.sort_by_key(|e| e.version);
        let cur_meta = server
            .target()
            .meta_store()
            .get_chunk_meta(&**server.target().kv(), chain_id, cid)
            .await?;
        let mut eff_committed = cur_meta
            .as_ref()
            .map_or(ChunkVersion::ZERO, |m| m.committed_version);
        let mut cur_tseq = cur_meta.as_ref().map_or(0, |m| m.truncate_seq);
        let mut deleted = cur_meta.is_none();
        let mut promote_up_to: Option<ChunkVersion> = None;

        for pd in &list {
            let base_ver = if deleted || cur_tseq < pd.min_valid_truncate_seq {
                ChunkVersion::ZERO
            } else {
                eff_committed
            };
            if pd.version <= base_ver {
                continue;
            }
            if pd.received_mask == pd.expected_mask && pd.prev_version == base_ver {
                eff_committed = pd.version;
                promote_up_to = Some(pd.version);
                match pd.op_kind {
                    DirtyOpKind::Write | DirtyOpKind::Truncate { .. } => {
                        deleted = false;
                        cur_tseq = cur_tseq.max(pd.truncate_seq);
                    }
                    DirtyOpKind::Delete {
                        cutoff_truncate_seq,
                    } => {
                        if cutoff_truncate_seq.is_none_or(|c| cur_tseq < c) {
                            deleted = true;
                        }
                    }
                }
            } else {
                break;
            }
        }

        if let Some(target_v) = promote_up_to {
            let _ = server
                .target()
                .commit_clean_up_to_scoped(chain_id, cid, target_v, HopChannel::AdminBg)
                .await?;
        }
        // Roll back any torn or gapped shadows strictly above `eff_committed`!
        let _ = server
            .target()
            .rollback_dirty_above_scoped(chain_id, cid, eff_committed)
            .await?;
    }

    let mut out = Vec::with_capacity(union_chunks.len());
    for cid in union_chunks {
        let meta_opt = server
            .target()
            .meta_store()
            .get_chunk_meta(&**server.target().kv(), chain_id, cid)
            .await?;
        let state = match meta_opt {
            Some(m) if (m.state_flags & CHUNK_STATE_REDIRECTED_TOMBSTONE) != 0 => {
                let new_chain_id = server
                    .target()
                    .meta_store()
                    .get_redirect_hint(&**server.target().kv(), chain_id, cid)
                    .await?;
                SpliceChunkState::Tombstoned { new_chain_id }
            }
            Some(m) if m.committed_version != ChunkVersion::ZERO => SpliceChunkState::Present {
                committed_version: m.committed_version,
                truncate_seq: m.truncate_seq,
            },
            _ => SpliceChunkState::Absent,
        };
        out.push(SpliceChunkEntry {
            chunk_id: cid,
            state,
        });
    }
    Ok(out)
}

impl<K: KvEngine> StorageRpcServer<K> {
    /// Handles `CraqSplicePendingDirty` (`0x050B`) on `Tail`.
    pub(crate) async fn handle_craq_splice_pending_dirty(
        &self,
        ctx: &RpcContext,
        payload: Bytes,
    ) -> Result<Bytes> {
        let (sender, pending_nonce, payload) =
            self.peel_storage_peer_auth_unrecorded(ctx, payload).await?;
        let req: CraqSplicePendingDirtyReq = zulufs_common::decode_compact(&payload)?;
        self.validate_replica_admin(req.chain_id, req.chain_epoch)?;
        let (members, _) = self.chain_members_and_learner(req.chain_id, req.chain_epoch)?;
        if members.last() != Some(&self.target_id()) {
            return Err(ZulufsError::StaleChainEpoch {
                expected: req.chain_epoch,
                actual: req.chain_epoch,
            });
        }
        if let Some(s) = sender {
            let ok = matches!(
                s,
                zulufs_common::StoragePeerSender::Target(tid)
                    if members[..members.len().saturating_sub(1)].contains(&tid)
            );
            if !ok {
                return Err(ZulufsError::PermissionDenied(format!(
                    "CraqSplicePendingDirty rejected unauthorized sender {s:?} for {:?}",
                    req.chain_id
                )));
            }
        }
        self.commit_peer_auth_nonce(pending_nonce)?;
        let lock = self.splice_gate().chain_lock(req.chain_id);
        let _g = lock.lock().await;
        // B-P0-5: Run destructive `splice_local_tail_pdirty` + `tail_queue().clear_chain` ONLY
        // on the first splice for `req.chain_epoch`! Subsequent splice queries at the same epoch
        // (e.g., from `Mid` or a retried `Head`) read current authoritative chunk states without
        // disturbing live `Epoch E+1` writes or `TailCommitQueue`!
        let entries = if !self.splice_gate().is_spliced(req.chain_id, req.chain_epoch) {
            let res =
                splice_local_tail_pdirty(self, req.chain_id, &req.sender_pdirty_chunks).await?;
            self.tail_queue().clear_chain(req.chain_id);
            self.splice_gate()
                .mark_spliced(req.chain_id, req.chain_epoch);
            res
        } else {
            let mut out = Vec::with_capacity(req.sender_pdirty_chunks.len());
            for &cid in &req.sender_pdirty_chunks {
                let meta_opt = self
                    .target()
                    .meta_store()
                    .get_chunk_meta(&**self.target().kv(), req.chain_id, cid)
                    .await?;
                let state = match meta_opt {
                    Some(m) if (m.state_flags & CHUNK_STATE_REDIRECTED_TOMBSTONE) != 0 => {
                        let new_chain_id = self
                            .target()
                            .meta_store()
                            .get_redirect_hint(&**self.target().kv(), req.chain_id, cid)
                            .await?;
                        SpliceChunkState::Tombstoned { new_chain_id }
                    }
                    Some(m) if m.committed_version != ChunkVersion::ZERO => {
                        SpliceChunkState::Present {
                            committed_version: m.committed_version,
                            truncate_seq: m.truncate_seq,
                        }
                    }
                    _ => SpliceChunkState::Absent,
                };
                out.push(SpliceChunkEntry {
                    chunk_id: cid,
                    state,
                });
            }
            out
        };
        let resp = CraqSplicePendingDirtyResp {
            chain_epoch: req.chain_epoch,
            entries,
        };
        Ok(Bytes::from(zulufs_common::encode_compact(&resp)?))
    }

    /// Handles `CraqFetchMutationLog` (`0x050C`) for off-path `4a` and final `4b` pre-promotion drain.
    pub(crate) async fn handle_craq_fetch_mutation_log(&self, payload: Bytes) -> Result<Bytes> {
        let req: CraqFetchMutationLogReq = zulufs_common::decode_compact(&payload)?;

        // P0-7: Recover `ChainLogSeqTracker` strictly BEFORE draining in-flight WAL commits and
        // capturing `e4b_cut_seq`!
        self.target()
            .clog_tracker()
            .ensure_chain_recovered(
                &**self.target().kv(),
                self.target().meta_store(),
                req.chain_id,
            )
            .await?;

        // R3 P0-5 / R4 P1-1 / P0-7 / B-P0-2: If caller requires `E_4b`, refresh ChainTable if
        // lagging, splice `E_4b`, acquire `tail_4b_gate.write()` to drain all in-flight `E_4b`
        // `Tail` commits + `4b` CB forwards, verify `detached_4b` is unset, seal `(chain_id, req_ep)`
        // so zero post-cut `E_4b` writes can commit on `Tail` without `L`, and capture `e4b_cut_seq`!
        let e4b_cut_seq = if let Some(req_ep) = req.required_chain_epoch {
            if self.current_chain_epoch(req.chain_id) < Some(req_ep) {
                let _ = self.refresh_chain_table().await;
            }
            self.validate_replica_admin(req.chain_id, req_ep)?;
            ensure_chain_spliced(self, req.chain_id, req_ep).await?;
            let _tail_4b_wg = self.tail_4b_gate(req.chain_id).write_owned().await;
            self.validate_replica_admin(req.chain_id, req_ep)?;
            // B-P0-3: If the `250 ms` `4b` circuit breaker already tripped locally for
            // `(chain_id, req_ep)`, fence promotion immediately with `log_expired: true` even
            // if the async `PlacementDetachTailLearner` RPC has not yet updated `ChainTable`!
            if self.has_detached_4b_learner_for_epoch(req.chain_id, req_ep) {
                let contiguous = self
                    .target()
                    .clog_tracker()
                    .contiguous_committed_seq(req.chain_id);
                let resp = CraqFetchMutationLogResp {
                    contiguous_committed_seq: contiguous,
                    e4b_cut_seq: None,
                    log_expired: true,
                    entries: Vec::new(),
                };
                return Ok(Bytes::from(zulufs_common::encode_compact(&resp)?));
            }
            self.target()
                .clog_tracker()
                .wait_in_flight_drained(req.chain_id, std::time::Duration::from_secs(2))
                .await;
            let (_, tail_learner) = self.chain_members_and_learner(req.chain_id, req_ep)?;
            self.seal_4b_epoch_with_watchdog(req.chain_id, req_ep, tail_learner);
            Some(
                self.target()
                    .clog_tracker()
                    .record_e4b_cut_seq(req.chain_id, req_ep),
            )
        } else {
            self.validate_read_any(req.chain_id, req.chain_epoch)?;
            None
        };

        let contiguous = self
            .target()
            .clog_tracker()
            .contiguous_committed_seq(req.chain_id);

        if req.from_seq == 0 {
            let resp = CraqFetchMutationLogResp {
                contiguous_committed_seq: contiguous,
                e4b_cut_seq,
                log_expired: false,
                entries: Vec::new(),
            };
            return Ok(Bytes::from(zulufs_common::encode_compact(&resp)?));
        }

        if req.from_seq.saturating_add(CHAIN_MUTATION_LOG_CAPACITY) <= contiguous {
            let resp = CraqFetchMutationLogResp {
                contiguous_committed_seq: contiguous,
                e4b_cut_seq,
                log_expired: true,
                entries: Vec::new(),
            };
            return Ok(Bytes::from(zulufs_common::encode_compact(&resp)?));
        }

        let max_entries = req.max_entries.max(1) as usize;
        let mut entries = Vec::new();
        let mut log_expired = false;

        let end_seq = match e4b_cut_seq {
            Some(cut) => contiguous.min(cut),
            None => contiguous,
        };
        let mut seq = req.from_seq;
        while seq <= end_seq && entries.len() < max_entries {
            if self.target().clog_tracker().is_aborted(req.chain_id, seq) {
                seq += 1;
                continue;
            }
            match self
                .target()
                .meta_store()
                .get_clog_entry(&**self.target().kv(), req.chain_id, seq)
                .await?
            {
                Some(entry) if entry.seq == seq => {
                    entries.push(entry);
                }
                _ => {
                    log_expired = true;
                    break;
                }
            }
            seq += 1;
        }

        let resp = CraqFetchMutationLogResp {
            contiguous_committed_seq: contiguous,
            e4b_cut_seq,
            log_expired,
            entries,
        };
        Ok(Bytes::from(zulufs_common::encode_compact(&resp)?))
    }

    /// Handles `CraqFetchChunkDigest` (`0x050D`, `P0-5`): captures `digest_base_seq` strictly
    /// BEFORE `kv.export_cfs_snapshot(&[chunk_meta])` and scans `b"chk/" + chain_id_be4`.
    pub(crate) async fn handle_craq_fetch_chunk_digest(&self, payload: Bytes) -> Result<Bytes> {
        let req: CraqFetchChunkDigestReq = zulufs_common::decode_compact(&payload)?;
        self.validate_read_any(req.chain_id, req.chain_epoch)?;

        self.target()
            .clog_tracker()
            .ensure_chain_recovered(
                &**self.target().kv(),
                self.target().meta_store(),
                req.chain_id,
            )
            .await?;

        // P0-5: Capture `digest_base_seq` STRICTLY BEFORE scanning chain metadata so any concurrent
        // mutation (`seq > digest_base_seq`) is replayed idempotently by the trailing clog drain!
        let digest_base_seq = self
            .target()
            .clog_tracker()
            .contiguous_committed_seq(req.chain_id);

        let redir_hints = self
            .target()
            .meta_store()
            .scan_chain_redirect_hints(&**self.target().kv(), req.chain_id)
            .await?;
        let chain_chunks = self
            .target()
            .meta_store()
            .scan_chain_chunk_metas(&**self.target().kv(), req.chain_id)
            .await?;

        let mut entries = Vec::with_capacity(chain_chunks.len());
        for (chunk_id, meta) in chain_chunks {
            let is_tombstone = (meta.state_flags & CHUNK_STATE_REDIRECTED_TOMBSTONE) != 0;
            if meta.committed_version == ChunkVersion::ZERO && !is_tombstone {
                continue;
            }
            entries.push(ChunkDigestEntry {
                chunk_id,
                committed_version: meta.committed_version,
                logical_byte_len: meta.logical_byte_len,
                truncate_seq: meta.truncate_seq,
                is_tombstone,
                redirect_target: redir_hints.get(&chunk_id).copied(),
            });
        }

        let resp = CraqFetchChunkDigestResp {
            digest_base_seq,
            entries,
        };
        Ok(Bytes::from(zulufs_common::encode_compact(&resp)?))
    }

    /// Handles `CraqFetchChunkRaw` (`0x050E`): enforces live `TargetLeaseAnchor` + `ChainEpoch`,
    /// reads verified committed range, transfers via `rma_window` when `> 64 KiB`, and returns CRCs.
    pub(crate) async fn handle_craq_fetch_chunk_raw(
        &self,
        ctx: &RpcContext,
        payload: Bytes,
    ) -> Result<Bytes> {
        let req: CraqFetchChunkRawReq = zulufs_common::decode_compact(&payload)?;
        let _read_gate = self.chain_read_gate(req.chain_id).read_owned().await;
        self.validate_read_any(req.chain_id, req.chain_epoch)?;

        // B-P0-6: Read `truncate_seq` atomically from the epoch-verified, DMA-pinned `PinnedReadResp`
        // (eliminating both the racy pre-read `get_chunk_meta` call AND intermediate heap copies!).
        let eff_len = req.len.min(SUBBLOCK_SIZE_BYTES as u32);
        let rd = match self
            .target()
            .read_range_pinned_with_hop_scoped(
                req.chain_id,
                ReadRangeReq {
                    chunk_id: req.chunk_id,
                    offset: req.offset,
                    len: eff_len,
                },
                req.min_valid_truncate_seq,
                HopChannel::AdminBg,
            )
            .await
        {
            Ok(rd) => rd,
            Err(err) => {
                if matches!(err, ZulufsError::ChecksumMismatch { .. }) {
                    self.autonomy()
                        .enqueue_reactive_chunk_repair(req.chain_id, req.chunk_id);
                }
                return Err(err);
            }
        };

        self.validate_read_any(req.chain_id, req.chain_epoch)?;
        let cs = rd.compute_checksums(req.offset);
        let bytes_read = rd.len() as u32;

        let inline_data = if let Some(win) = req.rma_window {
            if !rd.is_empty() {
                crate::rpc_server::push_pinned_read_to_rma(ctx, win, &rd, || {
                    self.validate_read_any(req.chain_id, req.chain_epoch)
                })
                .await?;
                self.validate_read_any(req.chain_id, req.chain_epoch)?;
            }
            None
        } else {
            if rd.len() > TINY_KV_MAX_BYTES {
                return Err(ZulufsError::InvalidArgument(
                    "CraqFetchChunkRaw > 64 KiB requires rma_window".into(),
                ));
            }
            Some(rd.to_bytes().to_vec())
        };

        let resp = CraqFetchChunkRawResp {
            chunk_id: rd.chunk_id,
            committed_version: rd.committed_version,
            tier: rd.tier,
            logical_byte_len: rd.logical_byte_len,
            truncate_seq: rd.truncate_seq,
            bytes_read,
            checksums: local_to_wire_checksums(&cs),
            inline_data,
        };
        Ok(Bytes::from(zulufs_common::encode_compact(&resp)?))
    }

    /// Computes a read-only estimate of how many bytes this target would need to pull from the
    /// active `Tail` of `chain_id` during `4a` catch-up (used by `PlacementGroup` to evaluate
    /// actual `4-Gate` `TryPivotRebuild` byte savings).
    pub async fn estimate_catchup_delta_bytes(&self, chain_id: ChainId) -> Result<u64> {
        self.refresh_chain_table().await?;
        let (tail_tid, chain_epoch) = self.chain_tail_and_epoch(chain_id)?;
        let tail_ep = self.target_endpoint(tail_tid)?;
        let hdr = WireFrameHeader::new(
            RpcOpCode::CraqFetchChunkDigest as u16,
            0,
            0,
            chain_epoch,
            ChunkVersion::ZERO,
            0,
            0,
        )
        .with_chain_scope(chain_id, chain_epoch, true);
        let req = CraqFetchChunkDigestReq {
            chain_id,
            chain_epoch,
        };
        let raw = self
            .peer_client()
            .call_rpc(
                &tail_ep,
                hdr,
                Bytes::from(zulufs_common::encode_compact(&req)?),
            )
            .await?;
        let digest: CraqFetchChunkDigestResp = zulufs_common::decode_compact(&raw)?;

        let local_existing: std::collections::HashMap<ChunkId, zulufs_common::LocalChunkMeta> =
            self.target()
                .meta_store()
                .scan_chain_chunk_metas(&**self.target().kv(), chain_id)
                .await?
                .into_iter()
                .collect();

        let delta_bytes: u64 = digest
            .entries
            .iter()
            .filter(|e| {
                !e.is_tombstone
                    && local_existing
                        .get(&e.chunk_id)
                        .map_or(ChunkVersion::ZERO, |m| m.committed_version)
                        < e.committed_version
            })
            .fold(0u64, |acc, e| {
                acc.saturating_add(u64::from(e.logical_byte_len))
            });
        Ok(delta_bytes)
    }

    /// Executes off-path `4a. ProbationCatchUp` for `chain_id` (`0` `ChainEpoch` bumps, `AdminBg`):
    /// 1. Rolls back any local uncommitted `pdirty/{chain_id}/*` shadows.
    /// 2. Pulls `CraqFetchMutationLog` if we have a recent `last_4a_seq`, falling back cleanly to
    ///    `CraqFetchChunkDigest(chain_id)` (pulling missing/newer chunks via `CraqFetchChunkRaw`
    ///    and deleting strictly `local_chk(chain_id) \ tail_chk(chain_id)`).
    /// 3. Records `last_4a_seq` and calls `PlacementCompleteProbation` (`0x020B`).
    pub async fn run_probation_catchup_4a(
        &self,
        chain_id: ChainId,
    ) -> Result<CompleteProbationResp> {
        self.run_probation_catchup_4a_cancellable(chain_id, None, |_, _| {})
            .await
    }

    /// Same as [`Self::run_probation_catchup_4a`], invoking `on_progress(progress_pct, remaining_bytes)`
    /// as chunks are pulled so `PlacementGroup` can track live `Target Drain` and `4-Gate` pivot metrics.
    pub async fn run_probation_catchup_4a_with_progress<F>(
        &self,
        chain_id: ChainId,
        on_progress: F,
    ) -> Result<CompleteProbationResp>
    where
        F: FnMut(u8, u64) + Send,
    {
        self.run_probation_catchup_4a_cancellable(chain_id, None, on_progress)
            .await
    }

    /// Cancellable variant of [`Self::run_probation_catchup_4a_with_progress`] that aborts cleanly
    /// (`attached = false`) whenever `cancel` is set (e.g. after a `4-Gate` pivot or `undrain`
    /// revokes this worker's assignment).
    pub async fn run_probation_catchup_4a_cancellable<F>(
        &self,
        chain_id: ChainId,
        cancel: Option<&std::sync::atomic::AtomicBool>,
        mut on_progress: F,
    ) -> Result<CompleteProbationResp>
    where
        F: FnMut(u8, u64) + Send,
    {
        let is_cancelled = || cancel.is_some_and(|c| c.load(std::sync::atomic::Ordering::Acquire));
        let cancelled_resp = || CompleteProbationResp {
            attached: false,
            retry_after_ms: 0,
            chain_table: self.chain_table_snapshot(),
            active_alloc_view_id: 0,
        };

        self.refresh_chain_table().await?;
        if is_cancelled() {
            return Ok(cancelled_resp());
        }
        let (tail_tid, chain_epoch) = self.chain_tail_and_epoch(chain_id)?;
        let tail_ep = self.target_endpoint(tail_tid)?;

        // 1. Roll back all local uncommitted `pdirty/{chain_id}/*` shadows!
        let local_pdirty = self
            .target()
            .meta_store()
            .scan_pending_dirty_for_chain(&**self.target().kv(), chain_id)
            .await?;
        let mut dirty_cids: BTreeSet<ChunkId> = BTreeSet::new();
        for pd in local_pdirty {
            dirty_cids.insert(pd.chunk_id);
        }
        for cid in dirty_cids {
            if is_cancelled() {
                return Ok(cancelled_resp());
            }
            let cur_ver = self
                .target()
                .meta_store()
                .get_chunk_meta(&**self.target().kv(), chain_id, cid)
                .await?
                .map_or(ChunkVersion::ZERO, |m| m.committed_version);
            let _ = self
                .target()
                .rollback_dirty_above_scoped(chain_id, cid, cur_ver)
                .await?;
        }

        // 2. Try fast `ChainMutationLog` catch-up if we have a prior `last_4a_seq > 0`, else
        //    full chain-scoped `CraqFetchChunkDigest` diff (`digest_base_seq`).
        let mut last_seq = self.get_last_4a_seq(chain_id);
        let mut need_full_digest = last_seq == 0;

        if !need_full_digest {
            match self
                .drain_mutation_log_from_tail(&tail_ep, chain_id, chain_epoch, last_seq + 1, None)
                .await?
            {
                Some((new_seq, _)) => {
                    if is_cancelled() {
                        return Ok(cancelled_resp());
                    }
                    last_seq = new_seq;
                    on_progress(100, 0);
                }
                None => {
                    need_full_digest = true;
                }
            }
        }

        if need_full_digest {
            let mut synced = false;
            for _attempt in 0..3 {
                if is_cancelled() {
                    return Ok(cancelled_resp());
                }
                let hdr = WireFrameHeader::new(
                    RpcOpCode::CraqFetchChunkDigest as u16,
                    0,
                    0,
                    chain_epoch,
                    ChunkVersion::ZERO,
                    0,
                    0,
                )
                .with_chain_scope(chain_id, chain_epoch, true);
                let req = CraqFetchChunkDigestReq {
                    chain_id,
                    chain_epoch,
                };
                let raw = self
                    .peer_client()
                    .call_rpc(
                        &tail_ep,
                        hdr,
                        Bytes::from(zulufs_common::encode_compact(&req)?),
                    )
                    .await?;
                let digest: CraqFetchChunkDigestResp = zulufs_common::decode_compact(&raw)?;

                let local_existing: std::collections::HashMap<
                    ChunkId,
                    zulufs_common::LocalChunkMeta,
                > = self
                    .target()
                    .meta_store()
                    .scan_chain_chunk_metas(&**self.target().kv(), chain_id)
                    .await?
                    .into_iter()
                    .collect();

                let total_pull_bytes: u64 = digest
                    .entries
                    .iter()
                    .filter(|e| {
                        !e.is_tombstone
                            && local_existing
                                .get(&e.chunk_id)
                                .map_or(ChunkVersion::ZERO, |m| m.committed_version)
                                < e.committed_version
                    })
                    .fold(0u64, |acc, e| {
                        acc.saturating_add(u64::from(e.logical_byte_len))
                    });
                let mut pulled_bytes = 0u64;
                if is_cancelled() {
                    return Ok(cancelled_resp());
                }
                on_progress(
                    if total_pull_bytes == 0 { 100 } else { 0 },
                    total_pull_bytes,
                );

                let mut tail_chunk_set: HashSet<ChunkId> =
                    HashSet::with_capacity(digest.entries.len());
                for entry in &digest.entries {
                    if is_cancelled() {
                        return Ok(cancelled_resp());
                    }
                    tail_chunk_set.insert(entry.chunk_id);
                    if entry.is_tombstone {
                        self.target()
                            .tombstone_redirected_chunk_bg_scoped(
                                chain_id,
                                entry.chunk_id,
                                entry.redirect_target.unwrap_or(ChainId(0)),
                                false,
                            )
                            .await?;
                        continue;
                    }
                    let local_ver = local_existing
                        .get(&entry.chunk_id)
                        .map_or(ChunkVersion::ZERO, |m| m.committed_version);
                    if local_ver < entry.committed_version {
                        match self
                            .pull_and_install_chunk_from_tail(
                                &tail_ep,
                                chain_id,
                                chain_epoch,
                                entry.chunk_id,
                                entry.truncate_seq,
                            )
                            .await
                        {
                            Ok(())
                            | Err(ZulufsError::ChunkNotFound(_))
                            | Err(ZulufsError::ChunkRedirectedRefreshMeta { .. }) => {
                                // B-P1-3: Chunk was concurrently deleted or tombstoned on Tail;
                                // the trailing mutation-log replay covers its final state!
                            }
                            Err(e) => return Err(e),
                        }
                        if is_cancelled() {
                            return Ok(cancelled_resp());
                        }
                        pulled_bytes =
                            pulled_bytes.saturating_add(u64::from(entry.logical_byte_len));
                        let rem = total_pull_bytes.saturating_sub(pulled_bytes);
                        let pct = pulled_bytes
                            .saturating_mul(100)
                            .checked_div(total_pull_bytes)
                            .map_or(100, |p| p.min(99) as u8);
                        on_progress(pct, rem);
                    }
                }

                if is_cancelled() {
                    return Ok(cancelled_resp());
                }

                // Delete strictly `local_chk(chain_id) \ tail_chk(chain_id)` (chain-scoped, so sibling
                // chains on this drive are 100% untouched!).
                let local_chain_chunks = self
                    .target()
                    .meta_store()
                    .scan_chain_chunk_metas(&**self.target().kv(), chain_id)
                    .await?;
                for (cid, _) in local_chain_chunks {
                    if is_cancelled() {
                        return Ok(cancelled_resp());
                    }
                    if !tail_chunk_set.contains(&cid) {
                        let _ = self
                            .target()
                            .delete_chunk_if_seq_lt_bg_scoped(chain_id, cid, None)
                            .await?;
                    }
                }
                last_seq = digest.digest_base_seq;

                if is_cancelled() {
                    return Ok(cancelled_resp());
                }

                // Catch up any mutations appended while digest sync was running; if the log wrapped
                // during sync (`Ok(None)`), loop back to re-fetch the full digest (`P0-9`)!
                if let Some((final_seq, _)) = self
                    .drain_mutation_log_from_tail(
                        &tail_ep,
                        chain_id,
                        chain_epoch,
                        last_seq + 1,
                        None,
                    )
                    .await?
                {
                    if is_cancelled() {
                        return Ok(cancelled_resp());
                    }
                    last_seq = final_seq;
                    on_progress(100, 0);
                    synced = true;
                    break;
                }
            }
            if !synced {
                return Err(ZulufsError::TransportClosed(
                    "4a full digest sync repeatedly expired mutation log before catch-up".into(),
                ));
            }
        }
        if is_cancelled() {
            return Ok(cancelled_resp());
        }
        self.set_last_4a_seq(chain_id, last_seq);

        // 3. Call `PlacementCompleteProbation` (`0x020B`) to attach as `4b. TailSyncing` learner!
        let resp: CompleteProbationResp = self
            .call_meta_leader_public(
                RpcOpCode::PlacementCompleteProbation,
                &CompleteProbationReq {
                    chain_id,
                    target_id: self.target_id(),
                    residual_delta_bytes: 0,
                },
            )
            .await?;
        if resp.attached {
            self.apply_fresh_chain_table(resp.chain_table.clone());
        }
        Ok(resp)
    }

    /// Reclaims all local physical slots, `TinyKV` payloads, dirty shadows, and redirect hints for
    /// a retired `chain_id` strictly after `PlacementGroup` confirms `RF` healthy peer replicas.
    pub async fn purge_retired_chain_chunks(
        &self,
        chain_id: ChainId,
        min_safe_table_epoch: u64,
    ) -> Result<usize> {
        Ok(self
            .purge_retired_chain_chunks_cancellable(chain_id, min_safe_table_epoch, None)
            .await?
            .unwrap_or(0))
    }

    /// Cancellable retired-chain reclamation returning `Ok(None)` whenever the purge was deferred
    /// (`table_epoch < min_safe_table_epoch` or still present in topology) or cancelled mid-sweep,
    /// and `Ok(Some(purged_chunks))` strictly when the full retired-chain sweep completed.
    pub async fn purge_retired_chain_chunks_cancellable(
        &self,
        chain_id: ChainId,
        min_safe_table_epoch: u64,
        cancel: Option<&std::sync::atomic::AtomicBool>,
    ) -> Result<Option<usize>> {
        let is_cancelled = || cancel.is_some_and(|c| c.load(std::sync::atomic::Ordering::Acquire));
        if self.has_meta_endpoints() {
            let auth_req = zulufs_common::PollHealingTasksReq {
                target_id: self.target_id(),
                boot_instance_id: self.boot_instance_id(),
                progress_reports: Vec::new(),
                purged_chains: Vec::new(),
                delta_reports: Vec::new(),
                capacity_failed_chains: Vec::new(),
            };
            let fresh_resp: zulufs_common::PollHealingTasksResp = tokio::time::timeout(
                std::time::Duration::from_secs(2),
                self.call_meta_leader_public(
                    zulufs_common::RpcOpCode::PlacementPollHealingTasks,
                    &auth_req,
                ),
            )
            .await
            .map_err(|_| {
                ZulufsError::TransportClosed(
                    "PlacementPollHealingTasks purge authorization timed out".into(),
                )
            })??;
            if is_cancelled() {
                return Ok(None);
            }
            let authorized_min_ep = fresh_resp.tasks.iter().find_map(|t| match t {
                zulufs_common::HealingTask::PurgeRetiredChain {
                    chain_id: cid,
                    min_safe_table_epoch: auth_min_ep,
                } if *cid == chain_id => Some(*auth_min_ep),
                _ => None,
            });
            let Some(auth_min_ep) = authorized_min_ep else {
                self.apply_fresh_chain_table(fresh_resp.chain_table);
                return Ok(None);
            };
            let required_ep = min_safe_table_epoch.max(auth_min_ep);
            let safe_to_purge = fresh_resp.chain_table.table_epoch >= required_ep
                && fresh_resp
                    .chain_table
                    .chains
                    .get(&chain_id)
                    .is_none_or(|entry| {
                        !entry.members.contains(&self.target_id())
                            && entry.tail_learner != Some(self.target_id())
                            && !entry.last_serving.contains(&self.target_id())
                    });
            self.apply_fresh_chain_table(fresh_resp.chain_table);
            if !safe_to_purge {
                return Ok(None);
            }
        } else {
            self.refresh_chain_table().await?;
            if is_cancelled() {
                return Ok(None);
            }
            let ct = self.chain_table_snapshot();
            if ct.table_epoch < min_safe_table_epoch {
                return Ok(None);
            }
            if let Some(entry) = ct.chains.get(&chain_id)
                && (entry.members.contains(&self.target_id())
                    || entry.tail_learner == Some(self.target_id())
                    || entry.last_serving.contains(&self.target_id()))
            {
                return Ok(None);
            }
        }

        // Invalidate any cached `4a` mutation-log catch-up cursor strictly BEFORE the first
        // destructive rollback or chunk deletion so a mid-purge cancellation or error always forces
        // a full `CraqFetchChunkDigest` diff if this target is later reassigned to `chain_id`!
        self.set_last_4a_seq(chain_id, 0);

        let local_pdirty = self
            .target()
            .meta_store()
            .scan_pending_dirty_for_chain(&**self.target().kv(), chain_id)
            .await?;
        let mut dirty_cids: BTreeSet<ChunkId> = BTreeSet::new();
        for pd in local_pdirty {
            dirty_cids.insert(pd.chunk_id);
        }
        for cid in dirty_cids {
            if is_cancelled() {
                return Ok(None);
            }
            let cur_ver = self
                .target()
                .meta_store()
                .get_chunk_meta(&**self.target().kv(), chain_id, cid)
                .await?
                .map_or(ChunkVersion::ZERO, |m| m.committed_version);
            let _ = self
                .target()
                .rollback_dirty_above_scoped(chain_id, cid, cur_ver)
                .await?;
        }

        let local_chunks = self
            .target()
            .meta_store()
            .scan_chain_chunk_metas(&**self.target().kv(), chain_id)
            .await?;
        let mut purged = 0usize;
        for (cid, _) in local_chunks {
            if is_cancelled() {
                return Ok(None);
            }
            if self
                .target()
                .delete_chunk_if_seq_lt_bg_scoped(chain_id, cid, None)
                .await?
            {
                purged += 1;
            }
        }
        let redirs = self
            .target()
            .meta_store()
            .scan_chain_redirect_hints(&**self.target().kv(), chain_id)
            .await?;
        for (cid, _) in redirs {
            if is_cancelled() {
                return Ok(None);
            }
            let _ = self
                .target()
                .meta_store()
                .delete_redirect_hint_direct(&**self.target().kv(), chain_id, cid, false)
                .await;
        }
        let _ = self.target().reap_all_unpinned_reclaims().await;
        self.set_last_4a_seq(chain_id, 0);
        Ok(Some(purged))
    }

    /// Executes on-path `4b. TailSyncing` final pre-promotion drain (`e4b_cut_seq`) and calls
    /// `PlacementPromoteTailLearner` (`R3 P0-5`, `R4 P1-1`).
    /// If `log_expired == true`, detaches cleanly via `PlacementDetachTailLearner` and returns
    /// `Ok(false)` so the caller falls back to off-path `4a`.
    pub async fn run_tail_sync_4b_and_promote(
        &self,
        chain_id: ChainId,
        replace_member: TargetId,
    ) -> Result<bool> {
        self.refresh_chain_table().await?;
        let (tail_tid, e_4b) = self.chain_tail_and_epoch(chain_id)?;
        let tail_ep = self.target_endpoint(tail_tid)?;
        let last_4a = self.get_last_4a_seq(chain_id);

        // Step 1 (unsealed pre-drain): catch up any `4a -> 4b` log gap off-path so the final
        // sealed `e4b_cut_seq` promotion fence lasts only sub-milliseconds (`B-P0-2`)!
        let pre_seq = match self
            .drain_mutation_log_from_tail(&tail_ep, chain_id, e_4b, last_4a.saturating_add(1), None)
            .await?
        {
            Some((s, _)) => {
                self.set_last_4a_seq(chain_id, s);
                s
            }
            None => {
                self.detach_slow_4b_learner(
                    chain_id,
                    self.target_id(),
                    "4b pre-promotion mutation log expired; falling back to 4a digest",
                )
                .await;
                self.set_last_4a_seq(chain_id, 0);
                return Ok(false);
            }
        };

        // Step 2 (sealed `e4b_cut_seq` drain): seals `E_4b` on `Tail` so zero post-cut writes
        // can commit on `Tail` without `self`, then drains through `e4b_cut_seq`!
        match self
            .drain_mutation_log_from_tail(
                &tail_ep,
                chain_id,
                e_4b,
                pre_seq.saturating_add(1),
                Some(e_4b),
            )
            .await?
        {
            Some((drained_seq, _cut)) => {
                self.set_last_4a_seq(chain_id, drained_seq);
            }
            None => {
                // `log_expired == true`: detach cleanly back to `4a` (`R4 P1-1`).
                self.detach_slow_4b_learner(
                    chain_id,
                    self.target_id(),
                    "4b pre-promotion mutation log expired; falling back to 4a digest",
                )
                .await;
                self.set_last_4a_seq(chain_id, 0);
                return Ok(false);
            }
        }

        let resp: zulufs_common::GetChainTableResp = self
            .call_meta_leader_public(
                RpcOpCode::PlacementPromoteTailLearner,
                &PromoteTailLearnerReq {
                    chain_id,
                    replace_member,
                    expected_chain_epoch: Some(e_4b),
                },
            )
            .await?;
        self.apply_fresh_chain_table(resp.chain_table);
        Ok(true)
    }

    /// Drains `ChainMutationLog` from `tail_ep` starting at `from_seq` (up to `e4b_cut_seq` when
    /// `required_chain_epoch` is `Some`), filtering entries strictly by `entry.version > local_ver`.
    /// Returns `Ok(None)` if `log_expired == true`.
    async fn drain_mutation_log_from_tail(
        &self,
        tail_ep: &EndpointAddr,
        chain_id: ChainId,
        chain_epoch: ChainEpoch,
        mut from_seq: u64,
        required_chain_epoch: Option<ChainEpoch>,
    ) -> Result<Option<(u64, Option<u64>)>> {
        let mut last_seq = from_seq.saturating_sub(1);
        let mut captured_cut: Option<u64> = None;
        let cut_wait_deadline = std::time::Instant::now() + std::time::Duration::from_secs(2);

        loop {
            let req = CraqFetchMutationLogReq {
                chain_id,
                chain_epoch,
                from_seq,
                max_entries: 256,
                required_chain_epoch,
            };
            let hdr = WireFrameHeader::new(
                RpcOpCode::CraqFetchMutationLog as u16,
                0,
                0,
                required_chain_epoch.unwrap_or(chain_epoch),
                ChunkVersion::ZERO,
                0,
                0,
            )
            .with_chain_scope(
                chain_id,
                required_chain_epoch.unwrap_or(chain_epoch),
                required_chain_epoch.is_none(),
            );
            let raw = self
                .peer_client()
                .call_rpc(
                    tail_ep,
                    hdr,
                    Bytes::from(zulufs_common::encode_compact(&req)?),
                )
                .await?;
            let resp: CraqFetchMutationLogResp = zulufs_common::decode_compact(&raw)?;
            if resp.log_expired {
                return Ok(None);
            }
            if let Some(cut) = resp.e4b_cut_seq {
                captured_cut = Some(cut);
            }

            let target_end = captured_cut.unwrap_or(resp.contiguous_committed_seq);
            for entry in &resp.entries {
                last_seq = last_seq.max(entry.seq);
                let local_meta = self
                    .target()
                    .meta_store()
                    .get_chunk_meta(&**self.target().kv(), chain_id, entry.chunk_id)
                    .await?;
                let local_ver = local_meta
                    .as_ref()
                    .map_or(ChunkVersion::ZERO, |m| m.committed_version);

                // Monotonic version filter: NEVER overwrite newer `4b` live-forwarded state with
                // an older replayed `ChainMutationLog` entry, while applying `Delete` at `>= local_ver`
                // (`P0-9`) and `Tombstone` unconditionally!
                let skip_older = match entry.kind {
                    ChainMutationKind::Tombstone { .. } => false,
                    ChainMutationKind::Delete { .. } => entry.version < local_ver,
                    _ => entry.version <= local_ver,
                };
                if skip_older {
                    continue;
                }

                match entry.kind {
                    ChainMutationKind::Upsert { truncate_seq, .. }
                    | ChainMutationKind::Truncate { truncate_seq, .. } => {
                        // B-P0-7 & B-P1-3: Replay both `Upsert` and `Truncate` via authoritative
                        // full-chunk pull from `Tail` so the learner installs `Tail`'s exact
                        // `committed_version` (never fabricating a local `state.next_seq`)!
                        match self
                            .pull_and_install_chunk_from_tail(
                                tail_ep,
                                chain_id,
                                chain_epoch,
                                entry.chunk_id,
                                truncate_seq,
                            )
                            .await
                        {
                            Ok(())
                            | Err(ZulufsError::ChunkNotFound(_))
                            | Err(ZulufsError::ChunkRedirectedRefreshMeta { .. }) => {
                                // Chunk was subsequently deleted or tombstoned; later entry covers.
                            }
                            Err(e) => return Err(e),
                        }
                    }
                    ChainMutationKind::Delete {
                        cutoff_truncate_seq,
                    } => {
                        match self
                            .target()
                            .delete_chunk_if_seq_lt_bg_scoped(
                                chain_id,
                                entry.chunk_id,
                                cutoff_truncate_seq,
                            )
                            .await
                        {
                            Ok(_) | Err(ZulufsError::ChunkRedirectedRefreshMeta { .. }) => {}
                            Err(e) => return Err(e),
                        }
                    }
                    ChainMutationKind::Tombstone { new_chain_id } => {
                        self.target()
                            .tombstone_redirected_chunk_bg_scoped(
                                chain_id,
                                entry.chunk_id,
                                new_chain_id,
                                false,
                            )
                            .await?;
                    }
                }
            }

            // B-P0-8: When draining up to `e4b_cut_seq`, NEVER exit prematurely on an empty page
            // while `Tail`'s `contiguous_committed_seq < cut` (an in-flight WAL commit `<= cut`
            // is still finishing)! Poll until `contiguous_committed_seq >= cut`!
            if let Some(cut) = captured_cut
                && resp.contiguous_committed_seq < cut
            {
                if std::time::Instant::now() >= cut_wait_deadline {
                    return Err(ZulufsError::TransportClosed(format!(
                        "4b pre-promotion drain timed out waiting for contiguous_committed_seq {} -> cut {cut}",
                        resp.contiguous_committed_seq
                    )));
                }
                from_seq = last_seq.saturating_add(1);
                tokio::time::sleep(std::time::Duration::from_millis(2)).await;
                continue;
            }

            if resp.entries.is_empty() || last_seq >= target_end {
                last_seq = last_seq.max(target_end);
                break;
            }
            from_seq = last_seq.saturating_add(1);
        }

        Ok(Some((last_seq, captured_cut)))
    }

    async fn pull_and_install_chunk_from_tail(
        &self,
        tail_ep: &EndpointAddr,
        chain_id: ChainId,
        chain_epoch: ChainEpoch,
        chunk_id: ChunkId,
        min_valid_truncate_seq: u32,
    ) -> Result<()> {
        let (raw_meta, bytes) = fetch_chunk_raw_from_peer(
            self.peer_client(),
            self.target().pool(),
            HopChannel::AdminBg,
            tail_ep,
            chain_id,
            chain_epoch,
            chunk_id,
            0,
            u32::MAX,
            min_valid_truncate_seq,
        )
        .await?;
        let _ = self
            .target()
            .install_full_chunk_snapshot_scoped(
                chain_id,
                chunk_id,
                raw_meta.committed_version,
                raw_meta.truncate_seq,
                &bytes,
                HopChannel::AdminBg,
            )
            .await?;
        Ok(())
    }
}
