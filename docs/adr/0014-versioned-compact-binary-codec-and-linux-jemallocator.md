---
status: accepted
---

# `1-Byte`-versioned compact binary wire/KV codec and default Linux `tikv-jemallocator`

Hot-path RPC payloads (including `StorageWriteChunkReq` / `StorageReadChunkResp` carrying `512 × u32` `CRC32C` vectors per `2 MiB` Pipeline Sub-block) and `zulufs-meta` / `zulufs-storage` `RocksDB` state records (`DirMeta`, `ClientSessionRecord`, Raft log entries, `DirtyShadowRecord`) previously used `serde_json`, inflating serialization CPU overhead (`10x+`) and `RocksDB` SST / `BlockCache` footprint (`~3x`). In parallel, Linux `zulufs-cli` binaries left `tikv-jemallocator` behind an opt-in feature and declared it on the CLI library rather than as default `#[global_allocator]` on each binary, risking glibc multi-arena fragmentation across Rust and `RocksDB` C++ FFI allocations.

We adopt:
1. **`1-Byte`-versioned compact binary codec (`zulufs_common::codec`, `COMPACT_CODEC_VERSION_V1 = 0x01`)**:
   - Every wire RPC payload (`zulufs-transport`, `zulufs-storage`, `zulufs-meta`, `zulufs-client`, `zulufs-usrbio`, `zulufs-fuse`, and `zulufs-cli` `fsck` RPCs) and every `serde`-persisted `RocksDB` state/log record (`DirMeta`, `ClientSessionRecord`, `InodeOpenState`, `InodeLockState`, `PlacementState`, `AppliedSysState`, Raft `Vote`/`LogId`/`Entry`, `DirtyShadowRecord`, `PendingDirtyEntry`, `ChainMutationEntry`, `PersistedCfCatalog`, etc.) encodes with a leading `1-Byte` format version tag (`0x01`) followed by dense binary encoding: fixed `4 B` little-endian `u32` (exact `2,048 B` per `512`-element `CRC32C` vector with zero varint expansion), LEB128/ZigZag varints for `u64`/`i64`/lengths/discriminants, single-`memcpy` bulk byte serialization (`bytes_vec`/`opt_bytes`) for inline RPC byte buffers and Raft command frames, strict trailing-byte rejection, recursion depth guarding (`64`), and symmetric collection length bounding (`MAX_COLLECTION_ELEMENTS`) on both encode and decode.
   - Pre-existing dedicated custom binary records (`InodeAttr`, `DirEntry`, `AllocView`, `LocalChunkMeta`, `SliceSegMeta`, `PurgedInodeBitmap`) retain their custom binary layouts without a `0x01` wrapper.
   - `serde_json` is removed from the normal dependencies of all data-plane, transport, KV, USRBIO, FUSE, client, storage, and metadata crates, and retained strictly in `zulufs-cli` for human-facing CLI `--json` output, diagnostic reports, manifests, and CSI JSON-RPC.
2. **Default Linux `tikv-jemallocator` (`unprefixed_malloc_on_supported_platforms`)**:
   - `tikv-jemallocator` is declared in workspace `Cargo.toml` and enabled by default via the `jemalloc` feature on `zulufs-cli` (no-op on non-Linux targets; opt-out via `--no-default-features` for sanitizer runs).
   - All 5 Linux `zulufs-cli` binaries (the 4 daemons `zulufs-meta`, `zulufs-storage`, `zulufs-mount`, `zulufs-csi`, plus the `zulufs` CLI/benchmark binary) explicitly wire `#[global_allocator]` to `tikv_jemallocator::Jemalloc`. On `*-linux-gnu` (glibc), `unprefixed_malloc_on_supported_platforms` strips the `_rjem_` prefix so Rust and statically linked `RocksDB` C++ FFI share unified jemalloc arenas; on `*-linux-musl`, `_rjem_` is retained (Rust allocations use jemalloc while C++ FFI stays on musl `malloc`).

## Considered Options

- **`serde_json` retained on control/meta RPCs, binary only on `StorageWriteChunkReq`**: leaves `zulufs-meta` `< 300 µs` lookup latency and `RocksDB` `BlockCache` footprint bloated by `~3x` text JSON keys and decimal integer encoding.
- **External varint-everywhere binary crate (e.g. `postcard`)**: encodes uniformly distributed `32-bit` `CRC32C` hashes as `5` bytes (`93.75%` of values `>= 2^28`) instead of `4` bytes, adding both wire bloat and per-element branch overhead on `512 × u32` Pipeline Sub-block checksum vectors while adding another crate dependency to `zulufs-common` and lean client trees.

## Consequences

- Zero `serde_json` dependency or runtime calls remain on any hot data-plane, metadata, Raft, USRBIO, or KV storage path (enforced at compile time via `Cargo.toml` and CI).
- `512 × u32` `CRC32C` RPC payloads shrink by `> 2.5x` and `RocksDB` metadata SST / `BlockCache` footprint shrinks by `~2x–3x` while cutting serialization CPU by an order of magnitude (`zulufs bench codec`).
- **Breaking format switch (pre-v1.0)**: pre-existing `serde_json`-encoded `RocksDB` state/log records, wire RPC peers, and `GracefulHandoffMarker` files are intentionally rejected by the version-byte check (`{` / `[` != `0x01`) rather than falling back to JSON; upgrading from earlier pre-v1.0 builds requires a clean restart/reformat rather than an online rolling JSON -> v1 cutover.
- **Versioning & schema evolution boundaries (`#D029`)**: `COMPACT_CODEC_VERSION_V1 (0x01)` versions only the **codec encoding layer** (primitive framing rules), not per-struct schemas. Structs are encoded positionally without field tags or per-struct lengths, so `#[serde(default)]` provides no backward compatibility in compact binary decoding (dead `#[serde(default)]` attributes on compact-binary-only types are removed). Per-type schema evolution must use new `RpcOpCode`s, explicit versioned struct types/envelopes, or a future tagged codec version (`0x02`, …). In addition, `skip_field` (`#[serde(skip_serializing_if)]`), `#[serde(flatten)]`, and `#[serde(untagged)]` fail fast — verified safe for `openraft 0.9.26` and `anyerror 0.1.14`, and must be re-audited before upgrading to `openraft 0.10+` (which introduces `skip_serializing_if` on `Entry.timestamp`).
