//! Dual-lane `TcpTransport` (`Control` + `BulkData` over a single `EndpointAddr`),
//! `TCP_NODELAY`, pre-payload `ChainEpoch` fast-interceptor with stream-safe body drain,
//! monotonic global `request_id` allocation (preventing reconnect `RpcDedupCache` collisions),
//! and reverse `BulkData` server-initiated RMA backed by [`ExportedRmaRegistry`].

use std::collections::HashMap;
use std::future::Future;
use std::net::SocketAddr;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Duration;

use bytes::Bytes;
use parking_lot::Mutex;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::tcp::{OwnedReadHalf, OwnedWriteHalf};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::Mutex as AsyncMutex;
use zulufs_common::{
    ChainEpoch, ChunkVersion, Result, RmaWindowDesc, WIRE_FLAG_RDMA_RKEY, WIRE_FLAG_TCP_FALLBACK,
    WIRE_FRAME_VERSION, WireFrameHeader, ZulufsError,
};

use crate::rpc_mux::{
    MAX_BULK_FRAME_BYTES, MAX_CONTROL_FRAME_BYTES, RequestMux, decode_wire_error, drain_wire_body,
    encode_wire_error, make_response_header, read_wire_body, read_wire_header, write_wire_frame,
    write_wire_frame_two_parts,
};
use crate::traits::{
    EndpointAddr, ExportedRmaRegistry, PrePayloadEpochChecker, PrePayloadEpochResult,
    RmaWriteSource, RpcContext, RpcHandler, ServerRmaResponder, TransportLane,
};
use zulufs_io::FixedBufMut;

const PREFACE_MAGIC: [u8; 4] = *b"ZLT1";
const PREFACE_LEN: usize = 32;
const BULK_ACK_BYTES: [u8; 4] = *b"OKAY";

const BULK_OP_RMA_WRITE: u16 = 0xFF01;
const BULK_OP_RMA_READ: u16 = 0xFF02;

static INSTANCE_COUNTER: AtomicU64 = AtomicU64::new(1);

fn next_instance_id() -> u128 {
    use std::collections::hash_map::RandomState;
    use std::hash::BuildHasher;

    let pid = std::process::id();
    let seq = INSTANCE_COUNTER.fetch_add(1, Ordering::Relaxed);
    let ts = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_nanos());
    // Mix two independent OS-CSPRNG-seeded `RandomState` hashes so `instance_id` carries
    // unpredictable 128-bit entropy (defeating same-host `peer_instance_id` guessing in
    // `RdmaVerifyPeer`, `ADR-0015`) while remaining strictly non-zero.
    let hi = RandomState::new().hash_one((pid, seq, ts, 0xA5A5_5A5A_u64));
    let lo = RandomState::new().hash_one((ts, seq, pid, 0x5A5A_A5A5_u64));
    let id = (u128::from(hi) << 64) | u128::from(lo);
    if id == 0 { 1 } else { id }
}

fn encode_preface(lane: TransportLane, peer_instance_id: u128) -> [u8; PREFACE_LEN] {
    let mut out = [0u8; PREFACE_LEN];
    out[0..4].copy_from_slice(&PREFACE_MAGIC);
    out[4..6].copy_from_slice(&WIRE_FRAME_VERSION.to_le_bytes());
    out[6] = lane as u8;
    out[16..32].copy_from_slice(&peer_instance_id.to_le_bytes());
    out
}

fn decode_preface(raw: &[u8; PREFACE_LEN]) -> Result<(TransportLane, u128)> {
    if raw[0..4] != PREFACE_MAGIC {
        return Err(ZulufsError::Codec("invalid TCP lane preface magic".into()));
    }
    let version = u16::from_le_bytes(raw[4..6].try_into().expect("2 bytes"));
    if version != WIRE_FRAME_VERSION {
        return Err(ZulufsError::Codec(format!(
            "unsupported TCP lane preface version {version} (expected {WIRE_FRAME_VERSION})"
        )));
    }
    let lane = TransportLane::from_u8(raw[6])
        .ok_or_else(|| ZulufsError::Codec(format!("invalid TCP lane byte {}", raw[6])))?;
    let peer_id = u128::from_le_bytes(raw[16..32].try_into().expect("16 bytes"));
    Ok((lane, peer_id))
}

struct ClientControlConn {
    conn_epoch: u64,
    writer: Arc<AsyncMutex<OwnedWriteHalf>>,
    mux: Arc<RequestMux>,
    /// Synchronously set on write cancellation/failure BEFORE releasing `writer` so a queued
    /// sibling caller can NEVER append a new header after a half-written frame.
    poisoned: AtomicBool,
    shutdown_tx: tokio::sync::watch::Sender<bool>,
}

/// RAII reference guard counting active `Control` streams and spawned in-flight RPC tasks per
/// `peer_instance_id` alongside the highest server-assigned `control_stream_id`. When the last
/// reference drops to `0`, notifies the attached RDMA responder via `on_peer_disconnected_stream`
/// so server-side hardware `ibv_qp`s never leak and delayed callbacks never evict a newer stream's
/// QP (`P1-4`).
struct ControlPeerRefGuard {
    transport: Arc<TcpTransport>,
    peer_instance_id: u128,
    control_stream_id: u64,
}

impl ControlPeerRefGuard {
    fn acquire(
        transport: Arc<TcpTransport>,
        peer_instance_id: u128,
        control_stream_id: u64,
    ) -> Self {
        {
            let mut refs = transport.active_control_refs.lock();
            let entry = refs.entry(peer_instance_id).or_insert((0, 0));
            entry.0 += 1;
            entry.1 = entry.1.max(control_stream_id);
        }
        Self {
            transport,
            peer_instance_id,
            control_stream_id,
        }
    }

    fn clone_ref(&self) -> Self {
        Self::acquire(
            Arc::clone(&self.transport),
            self.peer_instance_id,
            self.control_stream_id,
        )
    }
}

impl Drop for ControlPeerRefGuard {
    fn drop(&mut self) {
        let disconnect_stream_id = {
            let mut refs = self.transport.active_control_refs.lock();
            match refs.get_mut(&self.peer_instance_id) {
                Some((count, _max_stream_id)) if *count > 1 => {
                    *count -= 1;
                    None
                }
                Some((_, max_stream_id)) => {
                    let stream_id = (*max_stream_id).max(self.control_stream_id);
                    refs.remove(&self.peer_instance_id);
                    Some(stream_id)
                }
                None => None,
            }
        };
        if let Some(max_stream_id) = disconnect_stream_id
            && let Some(rdma) = self.transport.rdma_responder.lock().clone()
        {
            rdma.on_peer_disconnected_stream(self.peer_instance_id, max_stream_id);
        }
    }
}

struct ServerBulkPeer {
    writer: Arc<AsyncMutex<OwnedWriteHalf>>,
    mux: Arc<RequestMux>,
    poisoned: AtomicBool,
}

struct BulkConnHandle {
    token: Arc<()>,
    shutdown_tx: tokio::sync::watch::Sender<bool>,
    done_rx: tokio::sync::watch::Receiver<bool>,
}

struct MuxWaiterGuard<'a> {
    mux: &'a RequestMux,
    request_id: u64,
    armed: bool,
}

impl<'a> MuxWaiterGuard<'a> {
    fn new(mux: &'a RequestMux, request_id: u64) -> Self {
        Self {
            mux,
            request_id,
            armed: true,
        }
    }

    fn disarm(&mut self) {
        self.armed = false;
    }
}

impl Drop for MuxWaiterGuard<'_> {
    fn drop(&mut self) {
        if self.armed {
            self.mux.remove(self.request_id);
        }
    }
}

type PeerFenceHook = Arc<dyn Fn(u128) + Send + Sync>;

/// Dual-lane TCP transport supporting both client RPC/RMA and server-side listener loops.
pub struct TcpTransport {
    instance_id: u128,
    local_addr: Mutex<Option<EndpointAddr>>,
    rma_registry: Arc<ExportedRmaRegistry>,
    control_conns: AsyncMutex<HashMap<EndpointAddr, Arc<ClientControlConn>>>,
    next_control_epoch: AtomicU64,
    next_server_stream_id: AtomicU64,
    control_conn_epochs: Mutex<HashMap<EndpointAddr, u64>>,
    active_control_refs: Arc<Mutex<HashMap<u128, (usize, u64)>>>,
    bulk_conns_ready: AsyncMutex<HashMap<EndpointAddr, BulkConnHandle>>,
    /// Tracks bulk reader tasks currently shutting down so concurrent `drop_and_drain_peer`
    /// callers NEVER observe a premature drain fence while an earlier bulk task is still running.
    draining_bulk_tasks: Mutex<HashMap<EndpointAddr, Vec<tokio::sync::watch::Receiver<bool>>>>,
    server_bulk_peers: Arc<Mutex<HashMap<u128, Arc<ServerBulkPeer>>>>,
    rdma_responder: Mutex<Option<Arc<dyn ServerRmaResponder>>>,
    peer_fence_hook: Mutex<Option<PeerFenceHook>>,
    shutdown_tx: Mutex<Option<tokio::sync::watch::Sender<bool>>>,
}

impl TcpTransport {
    /// Creates a new [`TcpTransport`] instance with a unique `instance_id`.
    pub fn new() -> Arc<Self> {
        Arc::new(Self {
            instance_id: next_instance_id(),
            local_addr: Mutex::new(None),
            rma_registry: Arc::new(ExportedRmaRegistry::new()),
            control_conns: AsyncMutex::new(HashMap::new()),
            next_control_epoch: AtomicU64::new(1),
            next_server_stream_id: AtomicU64::new(1),
            control_conn_epochs: Mutex::new(HashMap::new()),
            active_control_refs: Arc::new(Mutex::new(HashMap::new())),
            bulk_conns_ready: AsyncMutex::new(HashMap::new()),
            draining_bulk_tasks: Mutex::new(HashMap::new()),
            server_bulk_peers: Arc::new(Mutex::new(HashMap::new())),
            rdma_responder: Mutex::new(None),
            peer_fence_hook: Mutex::new(None),
            shutdown_tx: Mutex::new(None),
        })
    }

    /// Returns the monotonic connection epoch of the active `Control` stream to `peer`, or `None`
    /// if no live `Control` connection is currently cached (`P0-2`).
    #[inline]
    pub fn control_conn_epoch(&self, peer: &EndpointAddr) -> Option<u64> {
        self.control_conn_epochs.lock().get(peer).copied()
    }

    fn clear_control_conn_epoch_if(&self, peer: &EndpointAddr, expected_epoch: u64) {
        let mut epochs = self.control_conn_epochs.lock();
        if epochs.get(peer).copied() == Some(expected_epoch) {
            epochs.remove(peer);
        }
    }

    /// Attaches a server-side hardware RDMA [`ServerRmaResponder`] (e.g., [`crate::RdmaDualPdServer`])
    /// used automatically for peers with an active RTS RDMA QP when `WIRE_FLAG_TCP_FALLBACK == 0`.
    pub fn set_rdma_responder(&self, responder: Arc<dyn ServerRmaResponder>) {
        *self.rdma_responder.lock() = Some(responder);
    }

    #[inline]
    pub fn instance_id(&self) -> u128 {
        self.instance_id
    }

    #[inline]
    pub fn rma_registry(&self) -> &Arc<ExportedRmaRegistry> {
        &self.rma_registry
    }

    pub fn local_addr(&self) -> Option<EndpointAddr> {
        self.local_addr.lock().clone()
    }

    /// Registers a server-side hook invoked when a TCP fallback request arrives for `peer_id`.
    pub fn set_peer_fence_hook(&self, hook: PeerFenceHook) {
        *self.peer_fence_hook.lock() = Some(hook);
    }

    /// Binds a single TCP listener on `bind_addr` serving both `Control` and `BulkData` lanes.
    pub async fn bind_and_serve(
        self: &Arc<Self>,
        bind_addr: &str,
        handler: Arc<dyn RpcHandler>,
        epoch_checker: Option<Arc<dyn PrePayloadEpochChecker>>,
    ) -> Result<EndpointAddr> {
        let listener = TcpListener::bind(bind_addr).await?;
        let bound: SocketAddr = listener.local_addr()?;
        let endpoint = EndpointAddr::from(bound);
        *self.local_addr.lock() = Some(endpoint.clone());

        let (tx, mut rx) = tokio::sync::watch::channel(false);
        *self.shutdown_tx.lock() = Some(tx);

        let transport = Arc::clone(self);
        tokio::spawn(async move {
            loop {
                tokio::select! {
                    _ = rx.changed() => {
                        if *rx.borrow() {
                            break;
                        }
                    }
                    accepted = listener.accept() => {
                        let Ok((stream, peer_sock)) = accepted else {
                            continue;
                        };
                        let _ = stream.set_nodelay(true);
                        let t = Arc::clone(&transport);
                        let h = Arc::clone(&handler);
                        let ec = epoch_checker.clone();
                        tokio::spawn(async move {
                            let _ = t.handle_accepted_stream(stream, Some(peer_sock), h, ec).await;
                        });
                    }
                }
            }
        });

        Ok(endpoint)
    }

    /// Shuts down the listener loop if bound.
    pub fn shutdown(&self) {
        if let Some(tx) = self.shutdown_tx.lock().take() {
            let _ = tx.send(true);
        }
    }

    async fn handle_accepted_stream(
        self: Arc<Self>,
        mut stream: TcpStream,
        peer_addr: Option<SocketAddr>,
        handler: Arc<dyn RpcHandler>,
        epoch_checker: Option<Arc<dyn PrePayloadEpochChecker>>,
    ) -> Result<()> {
        let mut preface = [0u8; PREFACE_LEN];
        stream.read_exact(&mut preface).await.map_err(|e| {
            ZulufsError::TransportClosed(format!("failed reading lane preface: {e}"))
        })?;
        let (lane, peer_instance_id) = decode_preface(&preface)?;
        let (reader, writer) = stream.into_split();
        let writer = Arc::new(AsyncMutex::new(writer));

        match lane {
            TransportLane::Control => {
                self.serve_control_stream(
                    peer_instance_id,
                    peer_addr,
                    reader,
                    writer,
                    handler,
                    epoch_checker,
                )
                .await
            }
            TransportLane::BulkData => {
                self.serve_bulk_peer_stream(peer_instance_id, reader, writer)
                    .await
            }
        }
    }

    async fn serve_control_stream(
        self: Arc<Self>,
        peer_instance_id: u128,
        peer_addr: Option<SocketAddr>,
        mut reader: OwnedReadHalf,
        writer: Arc<AsyncMutex<OwnedWriteHalf>>,
        handler: Arc<dyn RpcHandler>,
        epoch_checker: Option<Arc<dyn PrePayloadEpochChecker>>,
    ) -> Result<()> {
        let control_stream_id = self.next_server_stream_id.fetch_add(1, Ordering::Relaxed);
        let stream_ref_guard =
            ControlPeerRefGuard::acquire(Arc::clone(&self), peer_instance_id, control_stream_id);
        let rma_responder: Arc<dyn ServerRmaResponder> = self.clone();
        let mut frame_seq: u64 = 0;
        while let Some(header) = read_wire_header(&mut reader).await? {
            frame_seq = frame_seq.saturating_add(1);
            let cur_frame_seq = frame_seq;
            if !header.is_response()
                && header.chain_id().is_some()
                && let Some(ref checker) = epoch_checker
            {
                let mut verdict = checker.check_header(&header).await;
                if let PrePayloadEpochResult::RefreshNeeded(cid) = verdict {
                    let _ = checker.trigger_refresh(cid).await;
                    verdict = checker.check_header(&header).await;
                }
                if let PrePayloadEpochResult::RejectStale { expected, actual } = verdict {
                    drain_wire_body(&mut reader, &header, MAX_CONTROL_FRAME_BYTES).await?;
                    let err_bytes =
                        encode_wire_error(&ZulufsError::StaleChainEpoch { expected, actual });
                    let resp_hdr = make_response_header(&header, true);
                    let mut w = writer.lock().await;
                    write_wire_frame(&mut *w, resp_hdr, &err_bytes).await?;
                    continue;
                }
            }

            let payload = read_wire_body(&mut reader, &header, MAX_CONTROL_FRAME_BYTES).await?;
            let writer_clone = Arc::clone(&writer);
            let handler_clone = Arc::clone(&handler);
            let uses_rdma_rkey = (header.flags & WIRE_FLAG_RDMA_RKEY) != 0;
            let via_tcp_fallback = (header.flags & WIRE_FLAG_TCP_FALLBACK) != 0;
            let rdma_opt = self.rdma_responder.lock().clone();
            let rma_clone: Arc<dyn ServerRmaResponder> = if uses_rdma_rkey {
                // P0-2: NEVER route a hardware `ibv_mr->rkey` frame to software `TcpTransport`!
                let Some(rdma) = rdma_opt else {
                    let err_bytes = encode_wire_error(&ZulufsError::TransportClosed(
                        "received WIRE_FLAG_RDMA_RKEY frame on server without RDMA responder"
                            .into(),
                    ));
                    let resp_hdr = make_response_header(&header, true);
                    let mut w = writer.lock().await;
                    write_wire_frame(&mut *w, resp_hdr, &err_bytes).await?;
                    continue;
                };
                match rdma.bind_request_responder(
                    peer_instance_id,
                    control_stream_id,
                    cur_frame_seq,
                ) {
                    Ok(Some(bound)) => bound,
                    Ok(None) => rdma,
                    Err(err) => {
                        let err_bytes = encode_wire_error(&err);
                        let resp_hdr = make_response_header(&header, true);
                        let mut w = writer.lock().await;
                        write_wire_frame(&mut *w, resp_hdr, &err_bytes).await?;
                        continue;
                    }
                }
            } else if via_tcp_fallback {
                if let Some(ref rdma) = rdma_opt {
                    rdma.fence_peer_rdma_ordered(
                        peer_instance_id,
                        control_stream_id,
                        cur_frame_seq,
                    );
                }
                if let Some(hook) = self.peer_fence_hook.lock().clone() {
                    hook(peer_instance_id);
                }
                Arc::clone(&rma_responder)
            } else {
                // P0-3: Non-RDMA-rkey, non-fallback frames (control RPCs or unregistered external
                // DMA slices) use `TcpTransport` WITHOUT fencing a healthy peer RDMA QP.
                Arc::clone(&rma_responder)
            };
            let task_ref_guard = stream_ref_guard.clone_ref();
            tokio::spawn(async move {
                let _ref_guard = task_ref_guard;
                let ctx = RpcContext {
                    peer_instance_id,
                    peer_addr,
                    control_stream_id,
                    frame_seq: cur_frame_seq,
                    header,
                    via_tcp_fallback,
                    rma: rma_clone,
                };
                let (resp_hdr, resp_bytes) = match handler_clone.handle_rpc(ctx, payload).await {
                    Ok(bytes) => (make_response_header(&header, false), bytes),
                    Err(err) => (make_response_header(&header, true), encode_wire_error(&err)),
                };
                let mut w = writer_clone.lock().await;
                let _ = write_wire_frame(&mut *w, resp_hdr, &resp_bytes).await;
            });
        }
        Ok(())
    }

    async fn serve_bulk_peer_stream(
        self: Arc<Self>,
        peer_instance_id: u128,
        mut reader: OwnedReadHalf,
        writer: Arc<AsyncMutex<OwnedWriteHalf>>,
    ) -> Result<()> {
        let mux = Arc::new(RequestMux::new());
        let peer = Arc::new(ServerBulkPeer {
            writer: Arc::clone(&writer),
            mux: Arc::clone(&mux),
            poisoned: AtomicBool::new(false),
        });
        self.server_bulk_peers
            .lock()
            .insert(peer_instance_id, Arc::clone(&peer));

        // Send 4-byte readiness ACK INSIDE the cleanup-guarded async block so peer disconnects
        // before/during ACK always remove the entry from `server_bulk_peers`.
        let res: Result<()> = async {
            {
                let mut w = writer.lock().await;
                w.write_all(&BULK_ACK_BYTES).await?;
                w.flush().await?;
            }
            while let Some(header) = read_wire_header(&mut reader).await? {
                let body = read_wire_body(&mut reader, &header, MAX_BULK_FRAME_BYTES).await?;
                if header.is_error() {
                    mux.complete(header.request_id, Err(decode_wire_error(&body)));
                } else {
                    mux.complete(header.request_id, Ok(body));
                }
            }
            Ok(())
        }
        .await;

        mux.fail_all("bulk TCP peer disconnected");
        let mut peers = self.server_bulk_peers.lock();
        if let Some(cur) = peers.get(&peer_instance_id)
            && Arc::ptr_eq(cur, &peer)
        {
            peers.remove(&peer_instance_id);
        }
        res
    }

    /// Ensures the client-initiated `BulkData` stream to `peer` is established and server-ACKed.
    pub async fn ensure_bulk_lane(self: &Arc<Self>, peer: &EndpointAddr) -> Result<()> {
        let mut guard = self.bulk_conns_ready.lock().await;
        if guard.contains_key(peer) {
            return Ok(());
        }
        let mut stream = TcpStream::connect(peer.as_str()).await.map_err(|e| {
            ZulufsError::TransportClosed(format!("TCP bulk connect to {peer} failed: {e}"))
        })?;
        let _ = stream.set_nodelay(true);
        let preface = encode_preface(TransportLane::BulkData, self.instance_id);
        stream.write_all(&preface).await?;
        stream.flush().await?;
        let mut ack = [0u8; 4];
        stream.read_exact(&mut ack).await.map_err(|e| {
            ZulufsError::TransportClosed(format!("TCP bulk ACK from {peer} failed: {e}"))
        })?;
        if ack != BULK_ACK_BYTES {
            return Err(ZulufsError::Codec("invalid TCP bulk lane ACK".into()));
        }

        let (mut reader, writer) = stream.into_split();
        let writer = Arc::new(AsyncMutex::new(writer));
        let registry = Arc::clone(&self.rma_registry);
        let transport = Arc::clone(self);
        let peer_clone = peer.clone();
        let token = Arc::new(());
        let token_clone = Arc::clone(&token);
        let (bulk_sd_tx, mut bulk_sd_rx) = tokio::sync::watch::channel(false);
        let (bulk_done_tx, bulk_done_rx) = tokio::sync::watch::channel(false);

        tokio::spawn(async move {
            // Scope `BulkTaskDoneGuard` and socket halves STRICTLY around the bulk I/O loop so
            // `bulk_done_tx.send(true)` fires immediately on loop exit/abort (before acquiring
            // `bulk_conns_ready.lock().await` for cleanup, preventing unrelated connect stalls).
            {
                struct BulkTaskDoneGuard {
                    tx: tokio::sync::watch::Sender<bool>,
                }
                impl Drop for BulkTaskDoneGuard {
                    fn drop(&mut self) {
                        let _ = self.tx.send(true);
                    }
                }
                let _done_guard = BulkTaskDoneGuard { tx: bulk_done_tx };
                loop {
                    let header = tokio::select! {
                        biased;
                        _ = bulk_sd_rx.wait_for(|&sd| sd) => break,
                        res = read_wire_header(&mut reader) => {
                            match res {
                                Ok(Some(h)) => h,
                                _ => break,
                            }
                        }
                    };
                    let body = tokio::select! {
                        biased;
                        _ = bulk_sd_rx.wait_for(|&sd| sd) => break,
                        res = read_wire_body(&mut reader, &header, MAX_BULK_FRAME_BYTES) => {
                            match res {
                                Ok(b) => b,
                                Err(_) => break,
                            }
                        }
                    };
                    let (resp_hdr, resp_body) = match header.op_code {
                        BULK_OP_RMA_WRITE => {
                            if body.len() < 20 {
                                (
                                    make_response_header(&header, true),
                                    encode_wire_error(&ZulufsError::Codec(
                                        "short BULK_OP_RMA_WRITE frame".into(),
                                    )),
                                )
                            } else {
                                let rkey = u32::from_le_bytes(body[0..4].try_into().expect("4"));
                                let iova = u64::from_le_bytes(body[4..12].try_into().expect("8"));
                                let offset =
                                    u32::from_le_bytes(body[12..16].try_into().expect("4"));
                                let len = u32::from_le_bytes(body[16..20].try_into().expect("4"))
                                    as usize;
                                if body.len() != 20 + len {
                                    (
                                        make_response_header(&header, true),
                                        encode_wire_error(&ZulufsError::Codec(
                                            "BULK_OP_RMA_WRITE len mismatch".into(),
                                        )),
                                    )
                                } else {
                                    match registry.apply_remote_write(
                                        rkey,
                                        iova,
                                        offset,
                                        &body[20..],
                                    ) {
                                        Ok(()) => {
                                            (make_response_header(&header, false), Bytes::new())
                                        }
                                        Err(e) => (
                                            make_response_header(&header, true),
                                            encode_wire_error(&e),
                                        ),
                                    }
                                }
                            }
                        }
                        BULK_OP_RMA_READ => {
                            if body.len() != 20 {
                                (
                                    make_response_header(&header, true),
                                    encode_wire_error(&ZulufsError::Codec(
                                        "invalid BULK_OP_RMA_READ frame".into(),
                                    )),
                                )
                            } else {
                                let rkey = u32::from_le_bytes(body[0..4].try_into().expect("4"));
                                let iova = u64::from_le_bytes(body[4..12].try_into().expect("8"));
                                let offset =
                                    u32::from_le_bytes(body[12..16].try_into().expect("4"));
                                let len = u32::from_le_bytes(body[16..20].try_into().expect("4"));
                                match registry.apply_remote_read(rkey, iova, offset, len) {
                                    Ok(bytes) => (make_response_header(&header, false), bytes),
                                    Err(e) => {
                                        (make_response_header(&header, true), encode_wire_error(&e))
                                    }
                                }
                            }
                        }
                        other => (
                            make_response_header(&header, true),
                            encode_wire_error(&ZulufsError::Codec(format!(
                                "unknown bulk op_code {other:#x}"
                            ))),
                        ),
                    };
                    let mut w = writer.lock().await;
                    let write_ok = tokio::select! {
                        biased;
                        _ = bulk_sd_rx.wait_for(|&sd| sd) => false,
                        res = write_wire_frame(&mut *w, resp_hdr, &resp_body) => res.is_ok(),
                    };
                    if !write_ok {
                        let _ = w.shutdown().await;
                        break;
                    }
                }
                drop(reader);
                drop(writer);
            }
            let mut map = transport.bulk_conns_ready.lock().await;
            if let Some(cur) = map.get(&peer_clone)
                && Arc::ptr_eq(&cur.token, &token_clone)
            {
                map.remove(&peer_clone);
            }
        });

        guard.insert(
            peer.clone(),
            BulkConnHandle {
                token,
                shutdown_tx: bulk_sd_tx,
                done_rx: bulk_done_rx,
            },
        );
        Ok(())
    }

    async fn get_or_connect_control(
        self: &Arc<Self>,
        peer: &EndpointAddr,
    ) -> Result<Arc<ClientControlConn>> {
        let mut guard = self.control_conns.lock().await;
        if let Some(conn) = guard.get(peer) {
            if !conn.poisoned.load(Ordering::Acquire) {
                return Ok(Arc::clone(conn));
            }
            if let Some(stale) = guard.remove(peer) {
                self.clear_control_conn_epoch_if(peer, stale.conn_epoch);
                let _ = stale.shutdown_tx.send(true);
            }
        }

        let mut stream = TcpStream::connect(peer.as_str()).await.map_err(|e| {
            ZulufsError::TransportClosed(format!("TCP control connect to {peer} failed: {e}"))
        })?;
        let _ = stream.set_nodelay(true);
        let preface = encode_preface(TransportLane::Control, self.instance_id);
        stream.write_all(&preface).await?;
        stream.flush().await?;

        let (mut reader, writer) = stream.into_split();
        let mux = Arc::new(RequestMux::new());
        let (ctrl_sd_tx, mut ctrl_sd_rx) = tokio::sync::watch::channel(false);
        let conn_epoch = self.next_control_epoch.fetch_add(1, Ordering::Relaxed);
        let conn = Arc::new(ClientControlConn {
            conn_epoch,
            writer: Arc::new(AsyncMutex::new(writer)),
            mux: Arc::clone(&mux),
            poisoned: AtomicBool::new(false),
            shutdown_tx: ctrl_sd_tx,
        });
        guard.insert(peer.clone(), Arc::clone(&conn));
        self.control_conn_epochs
            .lock()
            .insert(peer.clone(), conn_epoch);

        let transport = Arc::clone(self);
        let peer_clone = peer.clone();
        let conn_clone = Arc::clone(&conn);
        tokio::spawn(async move {
            loop {
                let header = tokio::select! {
                    _ = ctrl_sd_rx.changed() => {
                        if *ctrl_sd_rx.borrow() {
                            break;
                        }
                        continue;
                    }
                    res = read_wire_header(&mut reader) => match res {
                        Ok(Some(h)) => h,
                        _ => break,
                    }
                };
                let Ok(body) = read_wire_body(&mut reader, &header, MAX_CONTROL_FRAME_BYTES).await
                else {
                    break;
                };
                if header.is_error() {
                    mux.complete(header.request_id, Err(decode_wire_error(&body)));
                } else {
                    mux.complete(header.request_id, Ok(body));
                }
            }
            mux.fail_all("control TCP peer disconnected");
            transport.clear_control_conn_epoch_if(&peer_clone, conn_clone.conn_epoch);
            let mut map = transport.control_conns.lock().await;
            if let Some(cur) = map.get(&peer_clone)
                && Arc::ptr_eq(cur, &conn_clone)
            {
                map.remove(&peer_clone);
            }
        });

        Ok(conn)
    }

    /// Sends a Control-lane RPC frame using a strictly monotonic global `request_id` (`P0-5`)
    /// with cancellation-safe connection poisoning if aborted mid-write (`P1-2`).
    pub async fn call_rpc_frame(
        self: &Arc<Self>,
        peer: &EndpointAddr,
        header: WireFrameHeader,
        payload: Bytes,
        timeout: Duration,
    ) -> Result<Bytes> {
        let (bytes, _conn_epoch) = self
            .call_rpc_frame_with_epoch(peer, header, payload, timeout)
            .await?;
        Ok(bytes)
    }

    /// Sends a Control-lane RPC frame and also returns the monotonic `ClientControlConn` epoch
    /// over which the frame was sent so `RdmaTransport` can bind its cached QP to the exact TCP
    /// `Control` session (`P0-2`).
    pub async fn call_rpc_frame_with_epoch(
        self: &Arc<Self>,
        peer: &EndpointAddr,
        mut header: WireFrameHeader,
        payload: Bytes,
        timeout: Duration,
    ) -> Result<(Bytes, u64)> {
        if header.request_id == 0 {
            header.request_id = self.next_request_id();
        }
        let conn = self.get_or_connect_control(peer).await?;
        let conn_epoch = conn.conn_epoch;
        let rx = conn.mux.register(header.request_id);
        let mut mux_guard = MuxWaiterGuard::new(&conn.mux, header.request_id);
        {
            let mut w = conn.writer.lock().await;
            if conn.poisoned.load(Ordering::Acquire) {
                return Err(ZulufsError::TransportClosed(format!(
                    "TCP control connection to {peer} poisoned by prior cancelled write"
                )));
            }
            struct WriteCancelGuard<'a> {
                transport: &'a Arc<TcpTransport>,
                peer: EndpointAddr,
                conn: Arc<ClientControlConn>,
                done: bool,
            }
            impl Drop for WriteCancelGuard<'_> {
                fn drop(&mut self) {
                    if !self.done {
                        self.conn.poisoned.store(true, Ordering::Release);
                        self.transport
                            .clear_control_conn_epoch_if(&self.peer, self.conn.conn_epoch);
                        let _ = self.conn.shutdown_tx.send(true);
                        let t = Arc::clone(self.transport);
                        let p = self.peer.clone();
                        let c = Arc::clone(&self.conn);
                        tokio::spawn(async move {
                            let mut map = t.control_conns.lock().await;
                            if let Some(cur) = map.get(&p)
                                && Arc::ptr_eq(cur, &c)
                            {
                                map.remove(&p);
                            }
                            let _ = c.writer.lock().await.shutdown().await;
                        });
                    }
                }
            }
            let mut cancel_guard = WriteCancelGuard {
                transport: self,
                peer: peer.clone(),
                conn: Arc::clone(&conn),
                done: false,
            };
            if let Err(err) = write_wire_frame(&mut *w, header, &payload).await {
                conn.poisoned.store(true, Ordering::Release);
                self.clear_control_conn_epoch_if(peer, conn.conn_epoch);
                let _ = conn.shutdown_tx.send(true);
                let _ = w.shutdown().await;
                drop(w);
                cancel_guard.done = true;
                let mut map = self.control_conns.lock().await;
                if let Some(cur) = map.get(peer)
                    && Arc::ptr_eq(cur, &conn)
                {
                    map.remove(peer);
                }
                return Err(err);
            }
            cancel_guard.done = true;
        }
        match tokio::time::timeout(timeout, rx).await {
            Ok(Ok(res)) => {
                mux_guard.disarm();
                res.map(|bytes| (bytes, conn_epoch))
            }
            Ok(Err(_)) => {
                mux_guard.disarm();
                Err(ZulufsError::TransportClosed(
                    "RPC response channel closed".into(),
                ))
            }
            Err(_) => Err(ZulufsError::TransportClosed(format!(
                "TCP RPC to {peer} timed out after {:?}",
                timeout
            ))),
        }
    }

    /// Drops cached client connections to `peer` and awaits full termination of ALL active and
    /// previously-draining `BulkData` reader tasks for `peer` so zero stale remote RMA callbacks
    /// can still execute after return (`ADR-0004`).
    pub async fn drop_and_drain_peer(&self, peer: &EndpointAddr) {
        if let Some(conn) = self.control_conns.lock().await.remove(peer) {
            self.clear_control_conn_epoch_if(peer, conn.conn_epoch);
            conn.poisoned.store(true, Ordering::Release);
            let _ = conn.shutdown_tx.send(true);
            let _ = conn.writer.lock().await.shutdown().await;
        }
        let waiters: Vec<tokio::sync::watch::Receiver<bool>> = {
            let mut bulk_map = self.bulk_conns_ready.lock().await;
            let removed = bulk_map.remove(peer);
            let mut draining = self.draining_bulk_tasks.lock();
            let list = draining.entry(peer.clone()).or_default();
            if let Some(handle) = removed {
                let _ = handle.shutdown_tx.send(true);
                list.push(handle.done_rx);
            }
            list.retain(|rx| !*rx.borrow());
            list.clone()
        };
        for mut rx in waiters {
            let _ = rx.wait_for(|&done| done).await;
        }
        let mut draining = self.draining_bulk_tasks.lock();
        if let Some(list) = draining.get_mut(peer) {
            list.retain(|rx| !*rx.borrow());
            if list.is_empty() {
                draining.remove(peer);
            }
        }
    }

    /// Drops cached client connections to `peer` (delegating to [`Self::drop_and_drain_peer`] so
    /// no caller can bypass `draining_bulk_tasks`).
    pub async fn drop_peer(&self, peer: &EndpointAddr) {
        self.drop_and_drain_peer(peer).await;
    }

    /// Allocates a strictly monotonic non-zero `request_id` independent of TCP reconnects (`P0-5`).
    pub fn next_request_id(&self) -> u64 {
        static GLOBAL_REQ_ID: AtomicU64 = AtomicU64::new(1);
        loop {
            let id = GLOBAL_REQ_ID.fetch_add(1, Ordering::Relaxed);
            if id != 0 {
                return id;
            }
        }
    }
}

impl ServerRmaResponder for TcpTransport {
    fn rma_write_to_remote(
        &self,
        peer_instance_id: u128,
        window: RmaWindowDesc,
        offset: u32,
        data: RmaWriteSource,
    ) -> Pin<Box<dyn Future<Output = Result<()>> + Send + '_>> {
        Box::pin(async move {
            let peer = self
                .server_bulk_peers
                .lock()
                .get(&peer_instance_id)
                .cloned()
                .ok_or_else(|| {
                    ZulufsError::TransportClosed(format!(
                        "no BulkData TCP stream registered for peer {peer_instance_id}"
                    ))
                })?;
            let len = u32::try_from(data.len()).map_err(|_| {
                ZulufsError::InvalidArgument("rma_write_to_remote payload exceeds u32".into())
            })?;
            let mut meta = [0u8; 20];
            meta[0..4].copy_from_slice(&window.rkey.to_le_bytes());
            meta[4..12].copy_from_slice(&window.iova.to_le_bytes());
            meta[12..16].copy_from_slice(&offset.to_le_bytes());
            meta[16..20].copy_from_slice(&len.to_le_bytes());
            let external_copy = match &data {
                RmaWriteSource::External(s) => Some(s.to_vec_volatile()),
                RmaWriteSource::PinnedPool { .. } | RmaWriteSource::Inline(_) => None,
            };
            let payload_slice: &[u8] = match (&data, &external_copy) {
                (src, None) => src.as_borrowed_slice().unwrap_or(&[]),
                (_, Some(vec)) => vec.as_slice(),
            };

            let req_id = peer.mux.alloc_request_id();
            let header = WireFrameHeader::new(
                BULK_OP_RMA_WRITE,
                0,
                req_id,
                ChainEpoch(0),
                ChunkVersion::ZERO,
                0,
                0,
            );
            let rx = peer.mux.register(req_id);
            let mut mux_guard = MuxWaiterGuard::new(&peer.mux, req_id);
            {
                let mut w = peer.writer.lock().await;
                if peer.poisoned.load(Ordering::Acquire) {
                    return Err(ZulufsError::TransportClosed(
                        "server bulk TCP peer poisoned by cancelled write".into(),
                    ));
                }
                struct BulkWriteGuard {
                    peers: Arc<Mutex<HashMap<u128, Arc<ServerBulkPeer>>>>,
                    peer_id: u128,
                    peer: Arc<ServerBulkPeer>,
                    done: bool,
                }
                impl Drop for BulkWriteGuard {
                    fn drop(&mut self) {
                        if !self.done {
                            self.peer.poisoned.store(true, Ordering::Release);
                            let mut map = self.peers.lock();
                            if let Some(cur) = map.get(&self.peer_id)
                                && Arc::ptr_eq(cur, &self.peer)
                            {
                                map.remove(&self.peer_id);
                            }
                            let p = Arc::clone(&self.peer);
                            tokio::spawn(async move {
                                let _ = p.writer.lock().await.shutdown().await;
                            });
                        }
                    }
                }
                let mut bg = BulkWriteGuard {
                    peers: Arc::clone(&self.server_bulk_peers),
                    peer_id: peer_instance_id,
                    peer: Arc::clone(&peer),
                    done: false,
                };
                if let Err(err) =
                    write_wire_frame_two_parts(&mut *w, header, &meta, payload_slice).await
                {
                    peer.poisoned.store(true, Ordering::Release);
                    let _ = w.shutdown().await;
                    drop(w);
                    bg.done = true;
                    let mut map = self.server_bulk_peers.lock();
                    if let Some(cur) = map.get(&peer_instance_id)
                        && Arc::ptr_eq(cur, &peer)
                    {
                        map.remove(&peer_instance_id);
                    }
                    return Err(err);
                }
                bg.done = true;
            }
            match tokio::time::timeout(Duration::from_secs(5), rx).await {
                Ok(Ok(Ok(_))) => {
                    mux_guard.disarm();
                    Ok(())
                }
                Ok(Ok(Err(e))) => {
                    mux_guard.disarm();
                    Err(e)
                }
                Ok(Err(_)) => {
                    mux_guard.disarm();
                    Err(ZulufsError::TransportClosed(
                        "bulk write channel closed".into(),
                    ))
                }
                Err(_) => Err(ZulufsError::TransportClosed(
                    "bulk rma_write timed out".into(),
                )),
            }
        })
    }

    fn rma_read_into_pinned(
        &self,
        peer_instance_id: u128,
        window: RmaWindowDesc,
        offset: u32,
        mut dst: FixedBufMut,
        len: u32,
    ) -> Pin<Box<dyn Future<Output = Result<FixedBufMut>> + Send + '_>> {
        Box::pin(async move {
            let n = len as usize;
            if n > dst.len() {
                return Err(ZulufsError::InvalidArgument(format!(
                    "rma_read_into_pinned len {n} exceeds FixedBufMut len {}",
                    dst.len()
                )));
            }
            if n == 0 {
                return Ok(dst);
            }
            let bytes = self
                .rma_read_from_remote(peer_instance_id, window, offset, len)
                .await?;
            if bytes.len() != n {
                return Err(ZulufsError::Codec(format!(
                    "TCP bulk rma_read returned {} bytes, expected {n}",
                    bytes.len()
                )));
            }
            dst[..n].copy_from_slice(&bytes);
            Ok(dst)
        })
    }

    fn rma_read_from_remote(
        &self,
        peer_instance_id: u128,
        window: RmaWindowDesc,
        offset: u32,
        len: u32,
    ) -> Pin<Box<dyn Future<Output = Result<Bytes>> + Send + '_>> {
        Box::pin(async move {
            let peer = self
                .server_bulk_peers
                .lock()
                .get(&peer_instance_id)
                .cloned()
                .ok_or_else(|| {
                    ZulufsError::TransportClosed(format!(
                        "no BulkData TCP stream registered for peer {peer_instance_id}"
                    ))
                })?;
            let mut body = [0u8; 20];
            body[0..4].copy_from_slice(&window.rkey.to_le_bytes());
            body[4..12].copy_from_slice(&window.iova.to_le_bytes());
            body[12..16].copy_from_slice(&offset.to_le_bytes());
            body[16..20].copy_from_slice(&len.to_le_bytes());

            let req_id = peer.mux.alloc_request_id();
            let header = WireFrameHeader::new(
                BULK_OP_RMA_READ,
                0,
                req_id,
                ChainEpoch(0),
                ChunkVersion::ZERO,
                0,
                0,
            );
            let rx = peer.mux.register(req_id);
            let mut mux_guard = MuxWaiterGuard::new(&peer.mux, req_id);
            {
                let mut w = peer.writer.lock().await;
                if peer.poisoned.load(Ordering::Acquire) {
                    return Err(ZulufsError::TransportClosed(
                        "server bulk TCP peer poisoned by cancelled write".into(),
                    ));
                }
                struct BulkWriteGuard {
                    peers: Arc<Mutex<HashMap<u128, Arc<ServerBulkPeer>>>>,
                    peer_id: u128,
                    peer: Arc<ServerBulkPeer>,
                    done: bool,
                }
                impl Drop for BulkWriteGuard {
                    fn drop(&mut self) {
                        if !self.done {
                            self.peer.poisoned.store(true, Ordering::Release);
                            let mut map = self.peers.lock();
                            if let Some(cur) = map.get(&self.peer_id)
                                && Arc::ptr_eq(cur, &self.peer)
                            {
                                map.remove(&self.peer_id);
                            }
                            let p = Arc::clone(&self.peer);
                            tokio::spawn(async move {
                                let _ = p.writer.lock().await.shutdown().await;
                            });
                        }
                    }
                }
                let mut bg = BulkWriteGuard {
                    peers: Arc::clone(&self.server_bulk_peers),
                    peer_id: peer_instance_id,
                    peer: Arc::clone(&peer),
                    done: false,
                };
                if let Err(err) = write_wire_frame(&mut *w, header, &body).await {
                    peer.poisoned.store(true, Ordering::Release);
                    let _ = w.shutdown().await;
                    drop(w);
                    bg.done = true;
                    let mut map = self.server_bulk_peers.lock();
                    if let Some(cur) = map.get(&peer_instance_id)
                        && Arc::ptr_eq(cur, &peer)
                    {
                        map.remove(&peer_instance_id);
                    }
                    return Err(err);
                }
                bg.done = true;
            }
            match tokio::time::timeout(Duration::from_secs(5), rx).await {
                Ok(Ok(res)) => {
                    mux_guard.disarm();
                    res
                }
                Ok(Err(_)) => {
                    mux_guard.disarm();
                    Err(ZulufsError::TransportClosed(
                        "bulk read channel closed".into(),
                    ))
                }
                Err(_) => Err(ZulufsError::TransportClosed(
                    "bulk rma_read timed out".into(),
                )),
            }
        })
    }

    fn fence_peer_rdma(&self, peer_instance_id: u128) {
        self.fence_peer_rdma_ordered(peer_instance_id, 0, 0);
    }

    fn fence_peer_rdma_ordered(
        &self,
        peer_instance_id: u128,
        control_stream_id: u64,
        frame_seq: u64,
    ) {
        if let Some(rdma) = self.rdma_responder.lock().clone() {
            rdma.fence_peer_rdma_ordered(peer_instance_id, control_stream_id, frame_seq);
        }
        if let Some(hook) = self.peer_fence_hook.lock().clone() {
            hook(peer_instance_id);
        }
    }
}
