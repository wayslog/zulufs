//! Optional node-local NVMe `L1` read cache keyed strictly by aligned `256 KiB` sub-chunk
//! blocks `(InodeId, data_generation, chunk_idx, block_idx)` validated once on `open()`
//! (`Close-to-Open`, `ADR-0004`).
//!
//! - Files with active writers (`writer_count > 0`, `fh.writable`, or `local_writer_count > 0`)
//!   or active `pending_zero_offset` straddling the chunk bypass `L1` completely.
//! - Every cached block carries a `[valid_len_u32_le][crc32c_u32_le]` footer verified on read;
//!   corrupt blocks are immediately evicted with transparent fallback to `HedgedReader`.
//! - Writes use unique per-write temp filenames + atomic `rename` to prevent concurrent-miss races.

use std::collections::{HashMap, VecDeque};
use std::fs;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};

use parking_lot::Mutex;
use zulufs_common::{CHUNK_SIZE_BYTES, InodeId, Result, ZulufsError, crc32c_exact};

/// Fixed aligned sub-chunk `L1` block size (`256 KiB`; 256 blocks per `64 MiB` chunk).
pub const L1_BLOCK_SIZE_BYTES: usize = 256 * 1024;
/// Number of `256 KiB` `L1` blocks per `64 MiB` chunk.
pub const L1_BLOCKS_PER_CHUNK: usize = CHUNK_SIZE_BYTES / L1_BLOCK_SIZE_BYTES;
const L1_FOOTER_LEN: usize = 8;

/// Configuration for [`L1DiskCache`].
#[derive(Debug, Clone)]
pub struct L1CacheConfig {
    pub cache_dir: PathBuf,
    pub max_bytes: u64,
    pub verify_crc32c: bool,
}

impl L1CacheConfig {
    pub fn new(cache_dir: PathBuf, max_bytes: u64) -> Self {
        Self {
            cache_dir,
            max_bytes: max_bytes.max(L1_BLOCK_SIZE_BYTES as u64),
            verify_crc32c: true,
        }
    }
}

/// Content-immutable `Close-to-Open` `L1` cache key (`ADR-0004`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct L1BlockKey {
    pub inode_id: InodeId,
    pub data_generation: u64,
    pub chunk_idx: u32,
    pub block_idx: u16,
}

/// Observable counters for `L1DiskCache` verification and telemetry.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct L1CacheStats {
    pub hits: u64,
    pub misses: u64,
    pub inserts: u64,
    pub bypasses_active_writer: u64,
    pub bypasses_pending_zero: u64,
    pub crc_corruptions: u64,
    pub evictions: u64,
    pub current_bytes: u64,
    pub entry_count: usize,
}

struct L1Entry {
    file_path: PathBuf,
    valid_len: u32,
    stored_bytes: u64,
    lru_seq: u64,
}

struct L1Inner {
    entries: HashMap<L1BlockKey, L1Entry>,
    lru_queue: VecDeque<(L1BlockKey, u64)>,
    current_bytes: u64,
    next_lru_seq: u64,
}

/// Thread-safe node-shared NVMe `L1` read cache.
pub struct L1DiskCache {
    config: L1CacheConfig,
    inner: Mutex<L1Inner>,
    tmp_seq: AtomicU64,
    hits: AtomicU64,
    misses: AtomicU64,
    inserts: AtomicU64,
    bypasses_active_writer: AtomicU64,
    bypasses_pending_zero: AtomicU64,
    crc_corruptions: AtomicU64,
    evictions: AtomicU64,
}

impl L1DiskCache {
    pub fn open(config: L1CacheConfig) -> Result<Self> {
        fs::create_dir_all(&config.cache_dir)?;
        // Sweep orphaned `.l1` / `.tmp.*` files from prior crashes so untracked files never
        // exceed `max_bytes`.
        if let Ok(rd) = fs::read_dir(&config.cache_dir) {
            for ent in rd.flatten() {
                let p = ent.path();
                if p.is_file() && p.extension().and_then(|s| s.to_str()) == Some("l1") {
                    let _ = fs::remove_file(p);
                }
            }
        }
        Ok(Self {
            config,
            inner: Mutex::new(L1Inner {
                entries: HashMap::new(),
                lru_queue: VecDeque::new(),
                current_bytes: 0,
                next_lru_seq: 1,
            }),
            tmp_seq: AtomicU64::new(1),
            hits: AtomicU64::new(0),
            misses: AtomicU64::new(0),
            inserts: AtomicU64::new(0),
            bypasses_active_writer: AtomicU64::new(0),
            bypasses_pending_zero: AtomicU64::new(0),
            crc_corruptions: AtomicU64::new(0),
            evictions: AtomicU64::new(0),
        })
    }

    pub fn block_path(&self, key: L1BlockKey) -> PathBuf {
        self.config.cache_dir.join(format!(
            "ino{:016x}_g{:016x}_c{:08x}_b{:04x}.l1",
            key.inode_id.as_raw(),
            key.data_generation,
            key.chunk_idx,
            key.block_idx
        ))
    }

    pub fn record_bypass_active_writer(&self) {
        self.bypasses_active_writer.fetch_add(1, Ordering::Relaxed);
    }

    pub fn record_bypass_pending_zero(&self) {
        self.bypasses_pending_zero.fetch_add(1, Ordering::Relaxed);
    }

    /// Reads an aligned `256 KiB` block from local NVMe cache, verifying `[valid_len][crc32c]`.
    /// On corruption or missing file, evicts the entry and returns `Ok(None)` so caller falls back.
    pub fn get_block(&self, key: L1BlockKey) -> Option<Vec<u8>> {
        let (path, expected_len) = {
            let mut g = self.inner.lock();
            let seq = g.next_lru_seq;
            g.next_lru_seq = g.next_lru_seq.wrapping_add(1).max(1);
            let Some(entry) = g.entries.get_mut(&key) else {
                self.misses.fetch_add(1, Ordering::Relaxed);
                return None;
            };
            entry.lru_seq = seq;
            let p = entry.file_path.clone();
            let vl = entry.valid_len as usize;
            g.lru_queue.push_back((key, seq));
            let compact_threshold = g.entries.len().max(512) * 2;
            if g.lru_queue.len() > compact_threshold {
                let inner = &mut *g;
                let entries = &inner.entries;
                inner
                    .lru_queue
                    .retain(|(k, s)| entries.get(k).is_some_and(|e| e.lru_seq == *s));
            }
            (p, vl)
        };

        let Ok(raw) = fs::read(&path) else {
            self.evict_key(key);
            self.misses.fetch_add(1, Ordering::Relaxed);
            return None;
        };
        if raw.len() < L1_FOOTER_LEN {
            self.crc_corruptions.fetch_add(1, Ordering::Relaxed);
            self.evict_key(key);
            return None;
        }
        let payload_len = raw.len() - L1_FOOTER_LEN;
        let payload = &raw[..payload_len];
        let footer = &raw[payload_len..];
        let stored_len = u32::from_le_bytes(footer[0..4].try_into().expect("4")) as usize;
        let stored_crc = u32::from_le_bytes(footer[4..8].try_into().expect("4"));
        if stored_len != payload_len || stored_len != expected_len {
            self.crc_corruptions.fetch_add(1, Ordering::Relaxed);
            self.evict_key(key);
            return None;
        }
        if self.config.verify_crc32c && crc32c_exact(payload) != stored_crc {
            self.crc_corruptions.fetch_add(1, Ordering::Relaxed);
            self.evict_key(key);
            return None;
        }
        self.hits.fetch_add(1, Ordering::Relaxed);
        Some(payload.to_vec())
    }

    /// Atomically persists an aligned `<= 256 KiB` sealed block using a unique temp file + rename.
    pub fn put_block(&self, key: L1BlockKey, data: &[u8]) -> Result<()> {
        if data.is_empty() || data.len() > L1_BLOCK_SIZE_BYTES {
            return Err(ZulufsError::InvalidArgument(format!(
                "L1 block len {} must be in 1..={L1_BLOCK_SIZE_BYTES}",
                data.len()
            )));
        }
        let final_path = self.block_path(key);
        let seq = self.tmp_seq.fetch_add(1, Ordering::Relaxed);
        let tmp_path =
            self.config
                .cache_dir
                .join(format!(".tmp.{}.{}.l1", std::process::id(), seq));

        let crc = crc32c_exact(data);
        let mut framed = Vec::with_capacity(data.len() + L1_FOOTER_LEN);
        framed.extend_from_slice(data);
        framed.extend_from_slice(&(data.len() as u32).to_le_bytes());
        framed.extend_from_slice(&crc.to_le_bytes());

        if let Err(err) = fs::write(&tmp_path, &framed) {
            let _ = fs::remove_file(&tmp_path);
            return Err(ZulufsError::Io(err));
        }

        let stored_bytes = framed.len() as u64;
        let mut g = self.inner.lock();
        if let Err(err) = fs::rename(&tmp_path, &final_path) {
            let _ = fs::remove_file(&tmp_path);
            return Err(ZulufsError::Io(err));
        }
        if let Some(prev) = g.entries.remove(&key) {
            g.current_bytes = g.current_bytes.saturating_sub(prev.stored_bytes);
        }
        let lru_seq = g.next_lru_seq;
        g.next_lru_seq = g.next_lru_seq.wrapping_add(1).max(1);
        g.entries.insert(
            key,
            L1Entry {
                file_path: final_path,
                valid_len: data.len() as u32,
                stored_bytes,
                lru_seq,
            },
        );
        g.lru_queue.push_back((key, lru_seq));
        g.current_bytes = g.current_bytes.saturating_add(stored_bytes);
        self.inserts.fetch_add(1, Ordering::Relaxed);

        let compact_threshold = g.entries.len().max(512) * 2;
        if g.lru_queue.len() > compact_threshold {
            let inner = &mut *g;
            let entries = &inner.entries;
            inner
                .lru_queue
                .retain(|(k, s)| entries.get(k).is_some_and(|e| e.lru_seq == *s));
        }

        // Enforce bounded capacity via LRU eviction, unlinking under lock so a concurrent
        // re-insertion of `cand_key` cannot race with file removal.
        while g.current_bytes > self.config.max_bytes && g.entries.len() > 1 {
            let Some((cand_key, cand_seq)) = g.lru_queue.pop_front() else {
                break;
            };
            if cand_key == key {
                continue;
            }
            if let Some(cur) = g.entries.get(&cand_key)
                && cur.lru_seq == cand_seq
                && let Some(evicted) = g.entries.remove(&cand_key)
            {
                g.current_bytes = g.current_bytes.saturating_sub(evicted.stored_bytes);
                let _ = fs::remove_file(&evicted.file_path);
                self.evictions.fetch_add(1, Ordering::Relaxed);
            }
        }
        drop(g);
        Ok(())
    }

    /// Invalidates all locally cached `L1` blocks belonging to `inode_id`.
    pub fn invalidate_inode(&self, inode_id: InodeId) {
        let mut g = self.inner.lock();
        let keys: Vec<L1BlockKey> = g
            .entries
            .keys()
            .copied()
            .filter(|k| k.inode_id == inode_id)
            .collect();
        for k in keys {
            if let Some(ent) = g.entries.remove(&k) {
                g.current_bytes = g.current_bytes.saturating_sub(ent.stored_bytes);
                let _ = fs::remove_file(&ent.file_path);
            }
        }
    }

    fn evict_key(&self, key: L1BlockKey) {
        let mut g = self.inner.lock();
        if let Some(ent) = g.entries.remove(&key) {
            g.current_bytes = g.current_bytes.saturating_sub(ent.stored_bytes);
            let _ = fs::remove_file(&ent.file_path);
        }
    }

    pub fn stats(&self) -> L1CacheStats {
        let g = self.inner.lock();
        L1CacheStats {
            hits: self.hits.load(Ordering::Relaxed),
            misses: self.misses.load(Ordering::Relaxed),
            inserts: self.inserts.load(Ordering::Relaxed),
            bypasses_active_writer: self.bypasses_active_writer.load(Ordering::Relaxed),
            bypasses_pending_zero: self.bypasses_pending_zero.load(Ordering::Relaxed),
            crc_corruptions: self.crc_corruptions.load(Ordering::Relaxed),
            evictions: self.evictions.load(Ordering::Relaxed),
            current_bytes: g.current_bytes,
            entry_count: g.entries.len(),
        }
    }
}
