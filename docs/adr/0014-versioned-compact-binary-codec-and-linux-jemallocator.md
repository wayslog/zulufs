---
status: accepted
---

# `1-Byte`-versioned compact binary wire/KV codec and default Linux `tikv-jemallocator`

Hot-path RPC payloads (including `StorageWriteChunkReq` / `StorageReadChunkResp` carrying `512 × u32` `CRC32C` vectors per `2 MiB` Pipeline Sub-block) and `zulufs-meta` / `zulufs-storage` `RocksDB` state records (`DirMeta`, `ClientSessionRecord`, Raft log entries, `DirtyShadowRecord`) previously used `serde_json`, inflating serialization CPU overhead (`10x+`) and `RocksDB` SST / `BlockCache` footprint (`~3x`). In parallel, Linux `zulufs-cli` binaries left `tikv-jemallocator` behind an opt-in feature and declared it on the CLI library rather than as default `#[global_allocator]` on each binary, risking glibc multi-arena fragmentation across Rust and `RocksDB` C++ FFI allocations.

We adopt:
1. **`1-Byte`-versioned compact binary codec (`zulufs_common::codec`, `COMPACT_CODEC_VERSION_V1 = 0x01`)**:
   - Every wire RPC payload (`zulufs-transport`, `zulufs-storage`, `zulufs-meta`, `zulufs-client`, `zulufs-usrbio`, `zulufs-fuse`, and `zulufs-cli` `fsck` RPCs) and every `RocksDB` state/log value encodes with a leading `1-Byte` format version tag (`0x01`) followed by dense binary encoding: fixed `4 B` little-endian `u32` (exact `2,048 B` per `512`-element `CRC32C` vector with zero varint expansion), LEB128/ZigZag varints for `u64`/`i64`/lengths/discriminants, single-`memcpy` bulk byte serialization (`bytes_vec`/`opt_bytes`) for inline RPC byte buffers and Raft command frames, strict trailing-byte rejection, recursion depth guarding (`64`), and symmetric collection length bounding (`MAX_COLLECTION_ELEMENTS`) on both encode and decode.
   - `serde_json` is removed from the normal dependencies of all data-plane, transport, KV, USRBIO, FUSE, client, storage, and metadata crates, and retained strictly in `zulufs-cli` for human-facing CLI `--json` output, diagnostic reports, manifests, and CSI JSON-RPC.
2. **Default Linux `tikv-jemallocator` (`unprefixed_malloc_on_supported_platforms`)**:
   - `tikv-jemallocator` is declared in workspace `Cargo.toml` and enabled by default via the `jemalloc` feature on `zulufs-cli` (no-op on non-Linux targets; opt-out via `--no-default-features` for sanitizer runs).
   - All 5 Linux `zulufs-cli` binaries (the 4 daemons `zulufs-meta`, `zulufs-storage`, `zulufs-mount`, `zulufs-csi`, plus the `zulufs` CLI/benchmark binary) explicitly wire `#[global_allocator]` to `tikv_jemallocator::Jemalloc` so Rust and `RocksDB` C++ FFI allocations share unified jemalloc arenas.

## Considered Options

- **`serde_json` retained on control/meta RPCs, binary only on `StorageWriteChunkReq`**: leaves `zulufs-meta` `< 300 µs` lookup latency and `RocksDB` `BlockCache` footprint bloated by `~3x` text JSON keys and decimal integer encoding.
- **External varint-everywhere binary crate (e.g. `postcard`)**: encodes uniformly distributed `32-bit` `CRC32C` hashes as `5` bytes (`93.75%` of values `>= 2^28`) instead of `4` bytes, adding both wire bloat and per-element branch overhead on `512 × u32` Pipeline Sub-block checksum vectors while adding another crate dependency to `zulufs-common` and lean client trees.

## Consequences

- Zero `serde_json` dependency or runtime calls remain on any hot data-plane, metadata, Raft, USRBIO, or KV storage path (enforced at compile time via `Cargo.toml`).
- `512 × u32` `CRC32C` RPC payloads shrink by `> 2.5x` and `RocksDB` metadata SST / `BlockCache` footprint shrinks by `~2x–3x` while cutting serialization CPU by an order of magnitude (`zulufs bench codec`).
- Any future wire/KV format evolution can cleanly bump `COMPACT_CODEC_VERSION` (`0x02`, …) with deterministic version-byte dispatch and immediate rejection of accidental JSON or corrupt frames.
