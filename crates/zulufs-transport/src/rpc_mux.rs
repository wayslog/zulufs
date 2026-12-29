//! Zero-copy `64 B` `WireFrameHeader` framing, `RequestId` multiplexer, and mutating-only
//! `RpcDedupCache` (tracking `InFlight -> Completed`, evicting pre-commit errors).

use std::collections::{HashMap, VecDeque};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use bytes::Bytes;
use parking_lot::Mutex;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::sync::{oneshot, watch};
use zulufs_common::{
    Result, WIRE_FLAG_IS_ERROR, WIRE_FLAG_IS_RESPONSE, WireFrameHeader, WireRpcError, ZulufsError,
};

/// Maximum payload + trailer allowed on the `Control` lane (`4 MiB`; accommodates `512 KiB`
/// `openraft` snapshot chunks, batched `AppendEntries`, and paginated `readdir`).
pub const MAX_CONTROL_FRAME_BYTES: usize = 4 * 1024 * 1024;

/// Maximum payload + trailer allowed on the `BulkData` lane (`68 MiB`).
pub const MAX_BULK_FRAME_BYTES: usize = 68 * 1024 * 1024;

/// Encodes and writes a single `WireFrameHeader` (`64 B`) + `payload` to `writer` and flushes.
pub async fn write_wire_frame<W: AsyncWrite + Unpin>(
    writer: &mut W,
    header: WireFrameHeader,
    payload: &[u8],
) -> Result<()> {
    write_wire_frame_two_parts(writer, header, payload, &[]).await
}

/// Zero-copy two-part frame writer (`64 B` header + `prefix` + `payload`) avoiding intermediate
/// `Vec<u8>` concatenation copies on the TCP `BulkData` fallback lane.
pub async fn write_wire_frame_two_parts<W: AsyncWrite + Unpin>(
    writer: &mut W,
    mut header: WireFrameHeader,
    prefix: &[u8],
    payload: &[u8],
) -> Result<()> {
    let total_len = prefix
        .len()
        .checked_add(payload.len())
        .ok_or_else(|| ZulufsError::InvalidArgument("wire frame payload length overflow".into()))?;
    let payload_len = u32::try_from(total_len).map_err(|_| {
        ZulufsError::InvalidArgument(format!("wire payload exceeds u32: {total_len}"))
    })?;
    header.payload_len = payload_len;
    header.trailer_len = 0;
    let mut raw = [0u8; WireFrameHeader::ENCODED_LEN];
    header.encode_into(&mut raw);
    writer.write_all(&raw).await?;
    if !prefix.is_empty() {
        writer.write_all(prefix).await?;
    }
    if !payload.is_empty() {
        writer.write_all(payload).await?;
    }
    writer.flush().await?;
    Ok(())
}

/// Reads and CRC32C-verifies a `64 B` [`WireFrameHeader`] from `reader`.
/// Returns `Ok(None)` on clean EOF at a frame boundary.
pub async fn read_wire_header<R: AsyncRead + Unpin>(
    reader: &mut R,
) -> Result<Option<WireFrameHeader>> {
    let mut raw = [0u8; WireFrameHeader::ENCODED_LEN];
    let mut read = 0usize;
    while read < raw.len() {
        let n = reader.read(&mut raw[read..]).await?;
        if n == 0 {
            if read == 0 {
                return Ok(None);
            }
            return Err(ZulufsError::TransportClosed(
                "unexpected EOF mid-WireFrameHeader".into(),
            ));
        }
        read += n;
    }
    let header = WireFrameHeader::decode_from(&raw)?;
    Ok(Some(header))
}

/// Reads the exact `payload_len + trailer_len` bytes following `header`, enforcing `max_bytes`.
pub async fn read_wire_body<R: AsyncRead + Unpin>(
    reader: &mut R,
    header: &WireFrameHeader,
    max_bytes: usize,
) -> Result<Bytes> {
    let total = (header.payload_len as usize)
        .checked_add(header.trailer_len as usize)
        .ok_or_else(|| ZulufsError::Codec("wire frame body length overflow".into()))?;
    if total > max_bytes {
        return Err(ZulufsError::Codec(format!(
            "wire frame body {total} B exceeds lane limit {max_bytes} B"
        )));
    }
    if total == 0 {
        return Ok(Bytes::new());
    }
    let mut buf = vec![0u8; total];
    reader.read_exact(&mut buf).await.map_err(|e| {
        ZulufsError::TransportClosed(format!("failed reading wire frame body ({total} B): {e}"))
    })?;
    buf.truncate(header.payload_len as usize);
    Ok(Bytes::from(buf))
}

/// Drains and discards `payload_len + trailer_len` bytes from `reader` without allocating the full
/// payload buffer (used when the pre-payload `ChainEpoch` interceptor rejects a stale request on
/// a multiplexed TCP stream so subsequent frames remain aligned).
pub async fn drain_wire_body<R: AsyncRead + Unpin>(
    reader: &mut R,
    header: &WireFrameHeader,
    max_bytes: usize,
) -> Result<()> {
    let mut rem = (header.payload_len as usize)
        .checked_add(header.trailer_len as usize)
        .ok_or_else(|| ZulufsError::Codec("wire frame body length overflow".into()))?;
    if rem > max_bytes {
        return Err(ZulufsError::Codec(format!(
            "stale wire frame body {rem} B exceeds drain limit {max_bytes} B; closing connection"
        )));
    }
    let mut discard = [0u8; 8192];
    while rem > 0 {
        let want = rem.min(discard.len());
        reader.read_exact(&mut discard[..want]).await.map_err(|e| {
            ZulufsError::TransportClosed(format!("failed draining stale wire frame: {e}"))
        })?;
        rem -= want;
    }
    Ok(())
}

/// Builds a response frame header (`WIRE_FLAG_IS_RESPONSE`) correlated to `req_header`.
pub fn make_response_header(req_header: &WireFrameHeader, is_error: bool) -> WireFrameHeader {
    let mut flags = WIRE_FLAG_IS_RESPONSE;
    if is_error {
        flags |= WIRE_FLAG_IS_ERROR;
    }
    WireFrameHeader::new(
        req_header.op_code,
        flags,
        req_header.request_id,
        req_header.chain_epoch(),
        req_header.prev_chunk_version(),
        0,
        0,
    )
}

/// Serializes a [`ZulufsError`] into a wire error payload (`WireRpcError`).
pub fn encode_wire_error(err: &ZulufsError) -> Bytes {
    let wire = WireRpcError::from(err);
    zulufs_common::encode_compact_bytes(&wire).unwrap_or_else(|_| {
        zulufs_common::encode_compact_bytes(&WireRpcError::Codec("error".to_owned()))
            .unwrap_or_default()
    })
}

/// Deserializes a wire error payload (`WireRpcError`) back into a typed [`ZulufsError`].
pub fn decode_wire_error(payload: &[u8]) -> ZulufsError {
    match zulufs_common::decode_compact::<WireRpcError>(payload) {
        Ok(wire) => ZulufsError::from(wire),
        Err(e) => ZulufsError::Codec(format!("invalid WireRpcError payload: {e}")),
    }
}

/// Concurrent `RequestId` multiplexer for full-duplex RPC connections.
pub struct RequestMux {
    next_id: AtomicU64,
    pending: Mutex<HashMap<u64, oneshot::Sender<Result<Bytes>>>>,
}

impl Default for RequestMux {
    fn default() -> Self {
        Self::new()
    }
}

impl RequestMux {
    pub fn new() -> Self {
        Self {
            next_id: AtomicU64::new(1),
            pending: Mutex::new(HashMap::new()),
        }
    }

    /// Allocates a fresh non-zero `request_id`.
    #[inline]
    pub fn alloc_request_id(&self) -> u64 {
        loop {
            let id = self.next_id.fetch_add(1, Ordering::Relaxed);
            if id != 0 {
                return id;
            }
        }
    }

    /// Registers an in-flight waiter for `request_id`.
    pub fn register(&self, request_id: u64) -> oneshot::Receiver<Result<Bytes>> {
        let (tx, rx) = oneshot::channel();
        self.pending.lock().insert(request_id, tx);
        rx
    }

    /// Cancels and removes a waiter (e.g., on client timeout).
    pub fn remove(&self, request_id: u64) {
        self.pending.lock().remove(&request_id);
    }

    /// Completes a pending waiter with `res`.
    pub fn complete(&self, request_id: u64, res: Result<Bytes>) {
        if let Some(tx) = self.pending.lock().remove(&request_id) {
            let _ = tx.send(res);
        }
    }

    /// Fails all currently pending waiters (called when the underlying socket drops).
    pub fn fail_all(&self, reason: &str) {
        let drained: Vec<_> = self.pending.lock().drain().collect();
        for (_, tx) in drained {
            let _ = tx.send(Err(ZulufsError::TransportClosed(reason.to_owned())));
        }
    }
}

#[derive(Clone)]
enum DedupState {
    /// Stores a sticky `watch` channel (`false -> true`) so duplicates waiting outside the mutex
    /// can NEVER miss a wakeup between releasing `self.inner.lock()` and awaiting settlement.
    InFlight {
        tx: watch::Sender<bool>,
        rx: watch::Receiver<bool>,
    },
    Completed(Bytes),
}

struct DedupInner {
    map: HashMap<(u128, u64), DedupState>,
    order: VecDeque<(u128, u64)>,
}

/// RAII guard for an `InFlight` [`RpcDedupCache`] entry; automatically aborts on drop (early
/// return, cancellation, or panic) unless [`DedupGuard::finish_ok`] is called.
pub struct DedupGuard {
    cache: Arc<RpcDedupCache>,
    client_instance_id: u128,
    request_id: u64,
    completed: bool,
}

impl DedupGuard {
    /// Marks this request as durably committed with `response`, preventing abort on drop.
    pub fn finish_ok(mut self, response: Bytes) {
        self.completed = true;
        self.cache
            .finish_ok(self.client_instance_id, self.request_id, response);
    }

    /// Explicitly evicts this `InFlight` attempt without waiting for drop.
    pub fn abort(mut self) {
        self.completed = true;
        self.cache.abort(self.client_instance_id, self.request_id);
    }
}

impl Drop for DedupGuard {
    fn drop(&mut self) {
        if !self.completed {
            self.cache.abort(self.client_instance_id, self.request_id);
        }
    }
}

/// Decision returned by [`RpcDedupCache::begin`].
pub enum DedupDecision {
    /// Caller owns execution; drop guard auto-aborts unless `guard.finish_ok(bytes)` is called.
    Execute(DedupGuard),
    /// Identical `(client_instance_id, request_id)` already committed; return cached bytes.
    Replay(Bytes),
}

/// Bounded server-side deduplication cache for **mutating RPCs only** (never `ReadRange`).
///
/// Prevents RDMA->TCP failover replays from double-applying non-idempotent mutations (such as
/// `TinyKV` `v=1 -> v=2` promotion or Meta `create`/`unlink`/`rename`).
pub struct RpcDedupCache {
    capacity: usize,
    inner: Mutex<DedupInner>,
}

impl RpcDedupCache {
    pub fn new(capacity: usize) -> Self {
        Self {
            capacity: capacity.max(16),
            inner: Mutex::new(DedupInner {
                map: HashMap::new(),
                order: VecDeque::new(),
            }),
        }
    }

    /// Checks/registers `(client_instance_id, request_id)`.
    /// If another attempt for the exact same key is currently `InFlight`, awaits its settlement:
    /// - if it committed (`Completed`), returns [`DedupDecision::Replay`],
    /// - if it aborted on a pre-commit error, claims execution and returns [`DedupDecision::Execute`].
    pub async fn begin(
        self: &Arc<Self>,
        client_instance_id: u128,
        request_id: u64,
    ) -> DedupDecision {
        let key = (client_instance_id, request_id);
        loop {
            let wait_rx = {
                let mut guard = self.inner.lock();
                match guard.map.get(&key) {
                    Some(DedupState::Completed(bytes)) => {
                        return DedupDecision::Replay(bytes.clone());
                    }
                    Some(DedupState::InFlight { rx, .. }) => Some(rx.clone()),
                    None => {
                        let (tx, rx) = watch::channel(false);
                        guard.map.insert(key, DedupState::InFlight { tx, rx });
                        None
                    }
                }
            };
            match wait_rx {
                Some(mut rx) => {
                    let _ = rx.wait_for(|&done| done).await;
                }
                None => {
                    return DedupDecision::Execute(DedupGuard {
                        cache: Arc::clone(self),
                        client_instance_id,
                        request_id,
                        completed: false,
                    });
                }
            }
        }
    }

    /// Marks `(client_instance_id, request_id)` as durably committed with `response`.
    pub fn finish_ok(&self, client_instance_id: u128, request_id: u64, response: Bytes) {
        let key = (client_instance_id, request_id);
        let tx = {
            let mut guard = self.inner.lock();
            let prev = guard.map.insert(key, DedupState::Completed(response));
            guard.order.push_back(key);
            while guard.order.len() > self.capacity {
                if let Some(old_key) = guard.order.pop_front()
                    && matches!(guard.map.get(&old_key), Some(DedupState::Completed(_)))
                {
                    guard.map.remove(&old_key);
                }
            }
            match prev {
                Some(DedupState::InFlight { tx, .. }) => Some(tx),
                _ => None,
            }
        };
        if let Some(tx) = tx {
            let _ = tx.send(true);
        }
    }

    /// Evicts a pre-commit failed attempt so a subsequent failover replay may execute cleanly.
    pub fn abort(&self, client_instance_id: u128, request_id: u64) {
        let key = (client_instance_id, request_id);
        let tx = {
            let mut guard = self.inner.lock();
            match guard.map.remove(&key) {
                Some(DedupState::InFlight { tx, .. }) => Some(tx),
                Some(completed @ DedupState::Completed(_)) => {
                    guard.map.insert(key, completed);
                    None
                }
                None => None,
            }
        };
        if let Some(tx) = tx {
            let _ = tx.send(true);
        }
    }
}
