# ZuluFS

[![CI](https://github.com/wayslog/zulufs/actions/workflows/ci.yml/badge.svg)](https://github.com/wayslog/zulufs/actions/workflows/ci.yml)
![Rust](https://img.shields.io/badge/Rust-1.88%2B%20(Edition%202024)-orange)
![Python](https://img.shields.io/badge/Python-3.10%2B-blue)
![License](https://img.shields.io/badge/License-Apache--2.0-green)

**English** | **[简体中文](README.zh-CN.md)**

**ZuluFS** is a cloud-native, pure user-space (zero out-of-tree kernel modules) distributed all-flash file system and ephemeral KV store (**All-Flash Distributed File System & Ephemeral Chunk KV**) built for AI infrastructure, unifying four core workloads:

- **High-Throughput AI Dataset Random Reads**: Supports vectorized `read_ranges_into` and local NVMe L1 read caching, paired with `Negative Dentry` caching to suppress massive Python `import torch` metadata storms.
- **Multi-Node Synchronous Distributed Checkpoint Burst Writes**: Combines deterministic `Stripe Seed` coordinator-free addressing, `2 MiB` `Pipeline Sub-block` CRAQ streaming writes, and `.tmp -> SealAndAtomicRename` atomic commits to eliminate concurrent write-lock contention.
- **Disaggregated Inference KVCache Offloading (`Chunk KV`)**: Bypasses the POSIX directory tree directly into pre-registered `Tier-0 DRAM Ring` buffers on storage nodes, providing `256-bit` tenant-isolated addressing, asynchronous warm-block spilling to NVMe, and a vLLM/LMCache-compatible `ZulufsKvConnector`.
- **Full-Semantics POSIX Sandbox**: Co-locates POSIX FUSE and session-isolated `/dev/shm` zero-copy `USRBIO` inside a single node-local `Mount Daemon`, complete with `< 50 ms` `SIGHUP` hitless live upgrades, directory quotas (`EDQUOT`), deferred trash, online `fsck`, and Kubernetes `CSI`.

---

## Table of Contents

- [Core Features and System Architecture](#core-features-and-system-architecture)
- [Building from Source](#building-from-source)
- [Usage Guide](#usage-guide)
- [Contributing and Development](#contributing-and-development)
- [Operational Caveats](#operational-caveats)

---

## Core Features and System Architecture

### Core Features

1. **Dual Control/Data Planes and Hotspot-Free Addressing**
   - Embedded `openraft` multi-group consensus: the `Placement Group` manages cluster `Storage Target` leases, a 5-state fault isolation state machine (`RFC 7196` / `Panorama` / `Perseus` flap dampening), and versioned `Chain Table` publication; Multi-Raft `Namespace Group` shards manage home-shard Inodes, lease-persisted `Inode Lock` records, two-stage `Orphan Inode` / `Graveyard Inode` reclamation, and Freeze-Ship-Switch dynamic `Directory Partition` hash-interval splitting.
   - Each file's deterministic per-inode `Stripe Seed` locally maps every `64 MiB` `Chunk` index to its virtual `CRAQ Chain`, completely eliminating central block-allocator coordination on the hot path.
2. **Three-Tier All-Flash Storage Engine and `Chain Epoch`-Fenced `CRAQ Chain`**
   - Each physical NVMe drive runs as an independent `Storage Target`, combining a multi-column-family `RocksDB` instance (isolating metadata, tiny files, and ephemeral KV) with pre-zeroed `Physical Slot` pools across M:1 virtual allocation slices.
   - Unified three-tier layout: `Tiny KV Payload` (`<= 64 KiB`, write-once sealed and automatically promoted into a Physical Slot on subsequent mutation), `Medium2M` (`256 KiB` sub-slots / composable `2 MiB` slots), and `Large64M` (`64 MiB` slots), protected by `Shadow Slot` copy-on-write and `4 KiB` end-to-end `CRC32C` checksums.
   - Three-replica `CRAQ Chain` (`Head -> Mid -> Tail` across distinct physical hosts) delivers `Write-All, Read-Any` linearizable reads, `2 MiB` `Pipeline Sub-block` streaming replication, off-path `Tail Learner` catch-up self-healing, and `HedgedReader` tail-latency hedging.
3. **Disaggregated `256-bit` `Chunk KV` and `Tier-0 DRAM Ring`**
   - Under `Ephemeral1NoFsync`, hot KVCache blocks land directly in a pre-registered `Tier-0 DRAM Ring` (zero SSD flash wear), protected by hardware-completion-bounded `DMA Read Lease` pins; warm blocks spill asynchronously to isolated `Fifo4K` (`< 2 MiB`) or two-stage `Slot2M64M` (`2–64 MiB`) NVMe slots with `xxh3_64` verification to catch silent bit flips (preventing inference `NaN` poisoning).
   - Clients perform `< 10 us` weighted-HRW fault bypass and `K = 1..=3` replica failover.
4. **Dual-Plane Client (POSIX `FUSE` + `/dev/shm` Zero-Copy `USRBIO`)**
   - A single node-local `Mount Daemon` (`zulufs-mount`) co-locates the POSIX FUSE frontend and the session-isolated `/dev/shm` `USRBIO` engine over a shared `RouterCache`, node-aggregated `SessionAgent` leases (`Client Session Lease`), and dual-mode transport (TCP + Linux RDMA Verbs one-sided `RDMA_WRITE`).
   - Timed-out shared-memory slabs enter a `Quarantine Queue` until the remote RDMA queue pair is hardware-fenced before reuse; the Python SDK (`bindings/zulufs-py`) links only the lean client stack and registers `os.register_at_fork` hooks for `100% fork()-safe` zero-copy access.
5. **Cloud-Native Operations and `< 50 ms` Hitless Live Upgrade**
   - A standalone `< 300`-line `libc`-only companion `FD Holder` (`zulufs-fd-holder`) pairs with `SCM_RIGHTS` Start-Before-Drain handoff to transfer `/dev/fuse` and active `USRBIO Session` sockets in `< 50 ms` on planned `SIGHUP` upgrades, while immediately closing `/dev/fuse` on unexpected crashes (`POLLHUP`) to prevent kernel `TASK_UNINTERRUPTIBLE` hangs.
   - Built-in directory quotas (`EDQUOT`), deferred `Trash`, two-pass online `fsck`, and a Kubernetes `CSI` driver (`zulufs-csi`).

### Architecture Layers and Cargo Dependency DAG (L0 -> L4)

```mermaid
flowchart TD
    L0["L0: zulufs-common<br/>(Pure Rust domain types / wire protocol / CRC32C, zero libc)"]
    L1_KV["L1: zulufs-kv<br/>(Multi-CF RocksDB / CompactionGovernor)"]
    L1_IO["L1: zulufs-io<br/>(64 MiB AlignedBufferPool / io_uring & Portable)"]
    L2_TR["L2: zulufs-transport<br/>(TCP + Linux RDMA Verbs dual-mode transport)"]
    L2_META["L2: zulufs-meta<br/>(openraft PlacementGroup + Multi-Raft NamespaceGroup)"]
    L2_STOR["L2: zulufs-storage<br/>(Three-tier ChunkEngine / CRAQ / Tier-0 DRAM Ring)"]
    L2_USRBIO["L2: zulufs-usrbio<br/>(Session-isolated /dev/shm IPC, --no-default-features lean client)"]
    L3_CLI["L3: zulufs-client<br/>(RouterCache / SessionAgent / HedgedReader / ChunkKvClient / L1 cache)"]
    L4_FUSE["L4: zulufs-fuse<br/>(POSIX FUSE VFS / Linux 6.14+ FUSE_OVER_IO_URING / CoherenceBus / SCM_RIGHTS upgrade)"]
    L4_BIN["L4: zulufs-cli<br/>(zulufs / zulufs-meta / zulufs-storage / zulufs-mount / zulufs-csi)"]
    L4_FD["Standalone: zulufs-fd-holder<br/>(<300-line libc-only /dev/fuse FD holder)"]
    L4_PY["Python SDK: bindings/zulufs-py<br/>(PyO3 zero-copy client, links only zulufs-common + zulufs-usrbio)"]

    L1_KV --> L0
    L1_IO --> L0
    L2_TR --> L1_IO
    L2_META --> L1_KV
    L2_META --> L2_TR
    L2_STOR --> L1_KV
    L2_STOR --> L2_TR
    L2_USRBIO --> L0
    L2_USRBIO -.daemon feature.-> L2_TR
    L3_CLI --> L2_TR
    L4_FUSE --> L3_CLI
    L4_FUSE --> L2_USRBIO
    L4_BIN --> L4_FUSE
    L4_BIN --> L2_META
    L4_BIN --> L2_STOR
    L4_PY --> L0
    L4_PY --> L2_USRBIO
```

### Workspace Crates and Binaries

| Layer | Crate / Path | Core Responsibilities |
| :--- | :--- | :--- |
| L0 | `crates/zulufs-common` | Domain IDs, wire protocol headers, `1-Byte`-versioned compact binary codec, Inode/Chunk types, error codes, and `CRC32C` (zero `libc`) |
| L1 | `crates/zulufs-kv` | Multi-column-family `RocksDB` engine, bitmap MergeOperator, SST snapshots, and `DynamicCompactionGovernor` |
| L1 | `crates/zulufs-io` | `64 MiB` Super-Region `AlignedBufferPool`, `io_uring`, and portable async I/O drivers |
| L2 | `crates/zulufs-transport` | TCP and Linux RDMA Verbs (`rdma-mummy-sys`) dual-mode control/bulk data channels with RPC deduplication |
| L2 | `crates/zulufs-meta` | Embedded `openraft` metadata service (`PlacementGroup`, `NamespaceGroup`, quotas, trash, dynamic directory splitting) |
| L2 | `crates/zulufs-storage` | Per-drive `StorageTarget`, three-tier `ChunkEngine`, CRAQ replication, self-healing scrub, and `Tier-0 DRAM Ring` |
| L2 | `crates/zulufs-usrbio` | Session-isolated `/dev/shm` IPC, `SCM_RIGHTS` handshake, watermark `QuarantineQueue` (supports daemon-free lean client mode) |
| L3 | `crates/zulufs-client` | `ZulufsClient`, `RouterCache`, `SessionAgent`, `HedgedReader`, `CheckpointWriter`, `ChunkKvClient`, and local NVMe L1 cache |
| L4 | `crates/zulufs-fuse` | `ZulufsVfs`, Linux `/dev/fuse` (`fuse-backend-rs`) and native `6.14+` `FUSE_OVER_IO_URING` per-core transport driver, `CoherenceBus`, and `SIGHUP` live-upgrade coordinator |
| L4 | `crates/zulufs-cli` | Five core server/client/admin binaries and the 4D acceptance benchmark suite |
| Standalone | `crates/zulufs-fd-holder` | `< 300`-line `libc`-only `/dev/fuse` file-descriptor holder companion process |
| Binding | `bindings/zulufs-py` | PyO3 zero-copy `fork()`-safe Python SDK (`ZulufsClient` / `ZulufsDataset` / `ZulufsStorageWriter` / `ZulufsKvConnector`) |

| Binary | Purpose |
| :--- | :--- |
| `zulufs` | Cluster administration (`fsck` / `quota` / `trash`) and microbenchmark / 4D acceptance suite (`bench`) CLI |
| `zulufs-meta` | Co-located or dedicated-shard Multi-Raft metadata daemon (`PlacementGroup` + `1..N` `NamespaceGroup` shards) |
| `zulufs-storage` | Per-NVMe-drive `Storage Target` initialization (`init`), inspection (`inspect`), and storage RPC daemon (`serve`) |
| `zulufs-mount` | Co-located POSIX FUSE + `/dev/shm` USRBIO `Mount Daemon` (supports `--embedded-test-cluster` for single-process testing) |
| `zulufs-fd-holder` | Standalone `/dev/fuse` descriptor holder companion enabling `< 50 ms` `SIGHUP` hitless live upgrades |
| `zulufs-csi` | Kubernetes CSI Controller / Node service and YAML manifest generator |

### Design Documentation Index

- Canonical domain glossary: [CONTEXT.md](CONTEXT.md)
- System architecture and core mechanisms: [docs/architecture.md](docs/architecture.md)
- Kubernetes CSI v1 driver and shared FUSE subpath bind-mounting: [docs/csi-kubernetes.md](docs/csi-kubernetes.md)
- Tier-0 DRAM Ring async spill and TTL design: [docs/tier0-dram-ring-design.md](docs/tier0-dram-ring-design.md)
- Master engineering blueprint: [docs/master-plan.md](docs/master-plan.md)
- Module development plan: [docs/module-development-plan.md](docs/module-development-plan.md)
- Architecture Decision Records (ADR 0001–0016): [docs/adr/](docs/adr/)

---

## Building from Source

### Prerequisites

- **Rust**: `>= 1.88` (Workspace Edition `2024`, Resolver `3`)
- **C/C++ Toolchain**: `clang` / `libclang`, `cmake`, `pkg-config` (required to build `librocksdb-sys`)
- **Python (optional, required for the Python SDK)**: Python `>= 3.10`, `maturin >= 1.7, < 2.0`
- **Linux Production Feature Dependencies (optional)**:
  - `libfuse3-dev`, `fuse3` (POSIX FUSE mounting)
  - `libibverbs-dev`, `librdmacm-dev`, `rdma-core`, `ibverbs-providers` (RDMA Verbs)
  - Linux Kernel `>= 5.10` (`io_uring`); Linux Kernel `>= 6.14` (`CONFIG_FUSE_IO_URING=y` and `/sys/module/fuse/parameters/enable_uring=Y`) when enabling `--fuse-uring`

### Installing System Dependencies

#### Ubuntu / Debian

```bash
sudo apt-get update
sudo apt-get install -y \
  clang libclang-dev cmake pkg-config \
  libfuse3-dev fuse3 \
  libibverbs-dev librdmacm-dev rdma-core ibverbs-providers iproute2 \
  python3-dev python3-venv
```

#### macOS (Cross-Platform Development, Unit Tests, and USRBIO / Python SDK Debugging)

```bash
brew install cmake llvm pkg-config python@3.13
```

### Building Rust Binaries

#### 1. Default Cross-Platform Build (Linux / macOS, TCP + Portable I/O)

> Note: On Linux (`*-linux-gnu`), `zulufs-cli` enables the `jemalloc` feature by default (unifying Rust and `RocksDB` C++ FFI arenas); pass `--no-default-features` to disable it (for example, when running sanitizers).

```bash
# Build all 6 binaries (zulufs, zulufs-meta, zulufs-storage, zulufs-mount, zulufs-fd-holder, zulufs-csi)
cargo build --release --workspace --bins
```

#### 2. Linux Full-Feature Production Build (`io_uring` + `RDMA` + `jemalloc`)

```bash
cargo build --release -p zulufs-cli --features "linux-uring rdma jemalloc"
cargo build --release -p zulufs-fd-holder
```

#### 3. Cargo Feature Matrix

| Crate | Feature | Description | Platform |
| :--- | :--- | :--- | :--- |
| `zulufs-io` / `zulufs-storage` / `zulufs-cli` | `linux-uring` | Enables the Linux `io_uring` async direct-I/O and fixed-buffer backend | Linux |
| `zulufs-transport` / `zulufs-storage` / `zulufs-meta` / `zulufs-client` / `zulufs-usrbio` / `zulufs-fuse` / `zulufs-cli` | `rdma` | Enables one-sided `RDMA_WRITE` / `RDMA_READ` zero-copy data channels with Dual Protection Domain (`Client-Facing PD` / `Peer-Cluster PD`) isolation via `rdma-mummy-sys` RDMA Verbs | Linux |
| `zulufs-cli` | `jemalloc` (enabled by default on Linux) | Enables `tikv-jemallocator` as `#[global_allocator]` across all 5 `zulufs-cli` binaries (the 4 daemons `zulufs-meta`/`zulufs-storage`/`zulufs-mount`/`zulufs-csi` plus the `zulufs` CLI/benchmark binary) with `unprefixed_malloc_on_supported_platforms`: `*-linux-gnu` strips the `_rjem_` prefix to unify Rust and `RocksDB` C++ FFI allocations and reduce glibc multi-arena fragmentation; `*-linux-musl` retains the `_rjem_` prefix (managing Rust allocations only) | Linux |
| `zulufs-usrbio` | `daemon` (enabled by default) | Enables server-side `UsrbioDaemon`; disable with `--no-default-features` for the lean synchronous client only | Linux / macOS |

### Building and Installing the Python SDK (`bindings/zulufs-py`)

```bash
python3 -m venv .venv
.venv/bin/pip install --upgrade pip maturin pytest

# Editable development install (compiles the native _zulufs extension)
VIRTUAL_ENV="$PWD/.venv" .venv/bin/maturin develop --manifest-path bindings/zulufs-py/Cargo.toml

# Run Python SDK integration tests (requires the zulufs-mount binary)
cargo build --bin zulufs-mount
.venv/bin/pytest -v bindings/zulufs-py/tests

# Build a release wheel
.venv/bin/maturin build --release --manifest-path bindings/zulufs-py/Cargo.toml
```

---

## Usage Guide

### 1. Quickstart: Single-Process Embedded Test Cluster (Recommended for Local USRBIO & Python SDK Testing)

`zulufs-mount` provides an `--embedded-test-cluster` mode that launches an in-process metadata + storage + USRBIO daemon without starting `zulufs-meta` or `zulufs-storage` separately:

```bash
cargo run --bin zulufs-mount -- \
  --embedded-test-cluster \
  --usrbio-sock /tmp/zulufs-usrbio.sock \
  --ready-file /tmp/zulufs-mount.ready
```

Once `READY` is written to `/tmp/zulufs-mount.ready`, connect directly to `/tmp/zulufs-usrbio.sock` from the Python SDK for zero-copy reads/writes, checkpoint commits, and `Chunk KV` offloading.

### 2. Deploying a Distributed Cluster (Meta -> Storage -> FD Holder & Mount)

#### Step A: Start the Metadata Cluster (`zulufs-meta`)

Single-node development bootstrap:

```bash
zulufs-meta \
  --data-dir /var/lib/zulufs/meta1 \
  --node-id 1 \
  --listen 127.0.0.1:9001 \
  --bootstrap
```

Three-node HA Raft cluster bootstrap (start nodes 2 and 3 without `--bootstrap` first, then initialize the cluster on node 1 with `--peers` and `--bootstrap`):

```bash
# Node 2 / Node 3
zulufs-meta --data-dir /var/lib/zulufs/meta2 --node-id 2 --listen 10.0.0.2:9001 --shards 0 --trash-hours 24
zulufs-meta --data-dir /var/lib/zulufs/meta3 --node-id 3 --listen 10.0.0.3:9001 --shards 0 --trash-hours 24

# Node 1 (initializes cluster membership and bootstraps the root `/` directory)
zulufs-meta \
  --data-dir /var/lib/zulufs/meta1 \
  --node-id 1 \
  --listen 10.0.0.1:9001 \
  --shards 0 \
  --trash-hours 24 \
  --peers 1=10.0.0.1:9001,2=10.0.0.2:9001,3=10.0.0.3:9001 \
  --bootstrap
```

Dedicated node sets hosting distinct `Namespace Group` shards (for example, Node Set B hosting `Shard 1`, registering its shard routes with `Placement Group` via `--placement-peers`, and automatically absorbing background half-splits as the least-loaded shard once any partition reaches `65,536` entries):

```bash
# Dedicated shard group (Shard 1) Node 5 / Node 6
zulufs-meta --data-dir /var/lib/zulufs/meta5 --node-id 5 --listen 10.0.0.5:9001 \
  --shards 1 --trash-hours 24 \
  --peers 4=10.0.0.4:9001,5=10.0.0.5:9001,6=10.0.0.6:9001 \
  --placement-peers 10.0.0.1:9001,10.0.0.2:9001,10.0.0.3:9001
zulufs-meta --data-dir /var/lib/zulufs/meta6 --node-id 6 --listen 10.0.0.6:9001 \
  --shards 1 --trash-hours 24 \
  --peers 4=10.0.0.4:9001,5=10.0.0.5:9001,6=10.0.0.6:9001 \
  --placement-peers 10.0.0.1:9001,10.0.0.2:9001,10.0.0.3:9001

# Dedicated shard group (Shard 1) Node 4 (bootstraps the Namespace Group and registers with Placement Group)
zulufs-meta \
  --data-dir /var/lib/zulufs/meta4 \
  --node-id 4 \
  --listen 10.0.0.4:9001 \
  --shards 1 \
  --trash-hours 24 \
  --peers 4=10.0.0.4:9001,5=10.0.0.5:9001,6=10.0.0.6:9001 \
  --placement-peers 10.0.0.1:9001,10.0.0.2:9001,10.0.0.3:9001 \
  --bootstrap
```

#### Step B: Initialize, Inspect, and Serve Per-Drive Storage Targets (`zulufs-storage`)

Run one `zulufs-storage` instance per physical NVMe drive mount directory (the default production 3-replica `CRAQ Chain` topology requires at least 3 active `Storage Target` instances with distinct `--host-id` values):

```bash
# 1. Initialize the per-drive data directory and verify online allocation bitmaps
zulufs-storage init --data-dir /mnt/nvme0/zulufs --workers 4

# 2. Inspect an initialized Storage Target (supports --json)
zulufs-storage inspect --data-dir /mnt/nvme0/zulufs --json

# 3. Start the Storage Target RPC server and renew Target Leases with the Placement Group
#    - On Linux production hosts, starts per-worker core-pinned single-threaded `io_uring` `FixedBuffers`
#      reactors by default (1x partitioned RLIMIT_MEMLOCK), failing fast with diagnostics rather than
#      silently falling back if RLIMIT_MEMLOCK / CAP_IPC_LOCK / seccomp is misconfigured;
#    - Pass `--portable-io` to explicitly fall back to the portable pread/pwrite thread pool in restricted
#      containers or non-io_uring environments.
zulufs-storage serve \
  --data-dir /mnt/nvme0/zulufs \
  --target-id 1 \
  --host-id 1 \
  --listen 10.0.0.11:9101 \
  --meta-addrs 10.0.0.1:9001,10.0.0.2:9001,10.0.0.3:9001 \
  --workers 4 \
  --dram-ring-mb 1024 \
  --dram-high-watermark-pct 80 \
  --chunk-kv-max-ttl-ms 86400000
```

#### Step C: Start `FD Holder` and `Mount Daemon` (`zulufs-fd-holder` + `zulufs-mount`)

```bash
# 1. Start the standalone <300-line libc-only /dev/fuse descriptor holder
zulufs-fd-holder \
  --sock /var/run/zulufs/fd-holder.sock \
  --ready-file /var/run/zulufs/fd-holder.ready

# 2. Start the co-located POSIX FUSE + USRBIO Mount Daemon (append --csi-ctl-sock and --allow-other on CSI nodes)
zulufs-mount \
  --meta-endpoints 10.0.0.1:9001,10.0.0.2:9001,10.0.0.3:9001 \
  --usrbio-sock /var/run/zulufs/usrbio.sock \
  --csi-ctl-sock /var/run/zulufs/mount-ctl.sock \
  --mountpoint /mnt/zulufs \
  --allow-other \
  --fd-holder-sock /var/run/zulufs/fd-holder.sock \
  --l1-cache-dir /mnt/local-nvme/zulufs-l1 \
  --l1-cache-mb 4096 \
  --negative-dentry-ttl-ms 3000 \
  --chunk-kv-max-ttl-ms 86400000 \
  --fuse-threads 4 \
  --outgoing-upgrade-sock /var/run/zulufs/upgrade.sock \
  --handoff-marker /var/run/zulufs/handoff.marker \
  --ready-file /var/run/zulufs/mount.ready
```

> **`< 50 ms` `SIGHUP` Hitless Live Upgrade**: Send `kill -HUP <old_pid>` to the running daemon first, wait for `/var/run/zulufs/upgrade.sock` to appear, and then within the outgoing daemon's 30-second accept window launch the new binary as a standby instance with `--standby-upgrade-sock /var/run/zulufs/upgrade.sock` and the same `--fd-holder-sock` / `--handoff-marker` to hand off `/dev/fuse` and active `USRBIO Session` connections via Start-Before-Drain + `SCM_RIGHTS`.

On Linux `>= 6.14` hosts (`CONFIG_FUSE_IO_URING=y` and `/sys/module/fuse/parameters/enable_uring=Y`), enable native per-core `FUSE_OVER_IO_URING` high-IOPS mode (mutually exclusive with `--fd-holder-sock` and live-upgrade sockets, `ADR-0007`):

```bash
zulufs-mount \
  --meta-endpoints 10.0.0.1:9001,10.0.0.2:9001,10.0.0.3:9001 \
  --usrbio-sock /var/run/zulufs/usrbio.sock \
  --mountpoint /mnt/zulufs \
  --fuse-uring \
  --fuse-uring-queue-depth 8 \
  --l1-cache-dir /mnt/local-nvme/zulufs-l1 \
  --l1-cache-mb 4096 \
  --negative-dentry-ttl-ms 3000 \
  --ready-file /var/run/zulufs/mount.ready
```

### 3. Cluster Operations and Built-in Benchmarks (`zulufs` CLI)

```bash
# Online consistency check (pass --repair for two-pass orphan reclamation; supports --json)
zulufs fsck --meta 127.0.0.1:9001
zulufs fsck --meta 127.0.0.1:9001 --repair --json

# Directory byte and inode quotas (returns EDQUOT when exceeded)
zulufs quota set --meta 127.0.0.1:9001 --dir-ino 1 --max-bytes 10737418240 --max-inodes 100000
zulufs quota get --meta 127.0.0.1:9001 --dir-ino 1

# Deferred trash listing, restoration, and purging
zulufs trash list --meta 127.0.0.1:9001 --shard 0
zulufs trash restore --meta 127.0.0.1:9001 --shard 0 --op-id 42
zulufs trash purge --meta 127.0.0.1:9001 --shard 0 --op-id 42   # Omit --op-id to purge all expired items

# Storage engine microbenchmark + architectural invariant self-check
zulufs bench engine --ops 2000 --workers 4 --slabs-per-slice 8

# 16-worker import torch ENOENT metadata storm and USRBIO vs FUSE 64 KiB random-read benchmark
zulufs bench import-storm --workers 16 --missing-names 16 --rounds 4 --rand-read-ops 256

# Full 4D acceptance benchmark suite (all | usrbio-fio | mdtest | dlio | chunkkv-chaos)
zulufs bench acceptance-4d --suite all

# 1-Byte versioned compact binary codec vs JSON (CPU latency and RocksDB SST/BlockCache footprint comparison)
zulufs bench codec --iterations 2000 --rocksdb-records 2000
```

### 4. Python Zero-Copy USRBIO SDK (`zulufs`)

```python
import zulufs

SOCK = "/tmp/zulufs-usrbio.sock"

# 1) Basic zero-copy read/write and vectorized batch reads (supports bytearray / memoryview / NumPy / PyTorch CPU Tensor)
with zulufs.ZulufsClient(SOCK) as client:
    client.mkdir("/datasets")
    client.pwrite("/datasets/sample.bin", 0, b"hello zulufs zero-copy!")
    buf = bytearray(23)
    n = client.pread_into("/datasets/sample.bin", 0, buf)
    assert buf[:n] == b"hello zulufs zero-copy!"

# 2) 100% fork()-safe zero-copy dataset for PyTorch DataLoader (zero sessions in parent; per-PID lazy init & reuse in workers)
dataset = zulufs.ZulufsDataset(
    SOCK,
    samples=[("/datasets/sample.bin", 0, 23)],
)
scratch = bytearray(64)
n = dataset.read_into(0, scratch)
dataset.close()

# 3) Multi-rank distributed checkpoint atomic commit (.tmp -> SealAndAtomicRename)
with zulufs.ZulufsStorageWriter(SOCK, checkpoint_dir="/", rank=0) as writer:
    writer.write_shard("step_1000.safetensors", [b"layer0-weights", b"layer1-weights"])

with zulufs.ZulufsStorageReader(SOCK) as reader:
    out = bytearray(28)
    reader.read_into("/step_1000.safetensors", 0, out)

# 4) Disaggregated 256-bit Chunk KV (vLLM / LMCache KVCache offloading with optional per-entry `ttl_ms`)
with zulufs.ZulufsKvConnector(SOCK, model_id="deepseek-v3", dtype="bf16", tp_size=8) as kv:
    prefix_hash = zulufs.compute_prefix_hash_128([101, 2024, 9981, 42])
    payload = b"KVCacheBlockBytes" * 256
    kv.store_kv_block(prefix_hash, payload, replicas=1, ttl_ms=300_000)

    recv = bytearray(len(payload))
    loaded = kv.load_kv_block(prefix_hash, recv, replicas=1)
    assert loaded == len(payload) and recv == payload
    kv.evict_kv_block(prefix_hash, replicas=1)
```

### 5. Kubernetes CSI Deployment (`zulufs-csi`)

`zulufs-csi` exposes standard Kubernetes CSI v1 Protobuf gRPC services (`csi.v1.Identity`, `csi.v1.Controller`, `csi.v1.Node`) for native integration with `kubelet`, `external-provisioner`, `external-resizer`, `csi-node-driver-registrar`, and `livenessprobe`; see [docs/csi-kubernetes.md](docs/csi-kubernetes.md) for details.

```bash
# Render CSIDriver / StorageClass / RBAC / Controller StatefulSet / Node DaemonSet manifests
# (including the unified zulufs-mount control socket, HostToContainer/Bidirectional mount propagation, --allow-other, /dev/shm, and official sidecars)
zulufs-csi render-manifests \
  --namespace zulufs-system \
  --image ghcr.io/wayslog/zulufs:latest \
  --meta-endpoints zulufs-meta-0.zulufs-meta:7001 \
  | kubectl apply -f -

# Or run the standard CSI v1 Protobuf gRPC Controller / Node services directly
zulufs-csi controller \
  --meta-endpoints 10.0.0.1:9001 \
  --endpoint unix:///var/run/zulufs/csi-controller.sock \
  --volumes-root csi_volumes

zulufs-csi node \
  --node-id worker-node-01 \
  --endpoint unix:///var/run/zulufs/csi-node.sock \
  --mount-ctl-sock /var/run/zulufs/mount-ctl.sock \
  --fuse-mountpoint /var/lib/zulufs/mnt \
  --pod-socket-dir /var/run/zulufs/pods
```

### 6. Logging Configuration

All daemons and CLIs emit structured `warn`-level logs to `stderr` by default and support dynamic module filtering via `RUST_LOG`:

```bash
RUST_LOG=info,zulufs_meta=debug,zulufs_storage=info zulufs-meta --data-dir /tmp/meta --node-id 1 --bootstrap
```

---

## Contributing and Development

Issues and Pull Requests are welcome! Before modifying code, please review the domain glossary and architectural guardrails.

### 1. Domain Language and ADR Conventions

- Read [CONTEXT.md](CONTEXT.md) and the relevant [docs/adr/](docs/adr/) documents before adding or modifying modules.
- Consistently use the canonical terms defined in `CONTEXT.md` across code comments, test names, Issues, and PRs (e.g., `Namespace Group`, `Directory Partition`, `Placement Group`, `Chain Table`, `CRAQ Chain`, `Storage Target`, `Physical Slot`, `Chunk KV`, `Mount Daemon`, `FD Holder`), and avoid explicitly banned synonyms (such as `MDS`, `NameNode`, `OSD`, `Extent`).
- If a change conflicts with an existing ADR, call it out explicitly in the PR description and add or amend the corresponding ADR.

### 2. Hard Architectural and Safety Invariants (Enforced by CI)

1. **Strict L0 -> L4 Cargo Dependency DAG**:
   - `zulufs-common` (L0) must not depend on `libc`, `tokio`, `rocksdb`, `openraft`, `io-uring`, or `rdma-mummy-sys`.
   - `zulufs-usrbio --no-default-features` and `bindings/zulufs-py` must not depend on `tokio`, `zulufs-transport`, `zulufs-io`, `zulufs-client`, `zulufs-storage`, `zulufs-meta`, `rocksdb`, `openraft`, `io-uring`, or `rdma-mummy-sys`.
   - `crates/zulufs-fd-holder` must remain a standalone crate depending **solely on `libc`**, with formatted `crates/zulufs-fd-holder/src/main.rs` strictly **`< 300` lines**.
   - All 10 core hot-path crates (`zulufs-common`, `zulufs-kv`, `zulufs-io`, `zulufs-transport`, `zulufs-storage`, `zulufs-meta`, `zulufs-client`, `zulufs-usrbio`, `zulufs-fuse`, `zulufs-fd-holder`) and `bindings/zulufs-py` must not pull `serde_json` into normal dependencies (retained strictly in `zulufs-cli` for human-readable `--json` output, diagnostic/benchmark reports, and the local `--csi-ctl-sock` control channel).
2. **`unsafe` Code Policy**:
   - The workspace enforces `unsafe_op_in_unsafe_fn = "deny"` and `clippy::undocumented_unsafe_blocks = "deny"`; every `unsafe` block must include a rigorous `// SAFETY:` comment.
3. **Pure `RocksDB` and Storage Invariants**:
   - `RocksDB` is the sole local KV engine in this repository; `crates/` and `bindings/` must never introduce `FALLOC_FL_PUNCH_HOLE` (avoiding XFS `XFS_ILOCK_EXCL` stalls in favor of pre-zeroed slots and bitmap reclamation) or unbounded CAS `fetch_update` loops.
4. **`RocksDbEngine` Lock Hierarchy (AB-BA Deadlock Prevention)**:
   - All column-family lifecycle and background compaction-governor paths must strictly acquire locks in the order `cf_lifecycle_lock -> governor.transition_lock -> meta.op_lock` (ascending `CfId` when locking multiple CFs), and drop any `DashMap` shard references before acquiring `meta.op_lock`.

### 3. Pre-PR Local Verification Checklist

```bash
# Recommended: strip heavy DWARF debug info in dev/test builds to cut librocksdb-sys link time and disk usage
export CARGO_PROFILE_DEV_DEBUG=0
export CARGO_PROFILE_TEST_DEBUG=0

# 1. Code formatting checks
cargo fmt --all -- --check
cargo fmt --manifest-path bindings/zulufs-py/Cargo.toml -- --check

# 2. Full Clippy and zero-warning Rustdoc checks
cargo clippy --workspace --all-targets -- -D warnings
cargo clippy -p zulufs-usrbio --no-default-features -- -D warnings
cargo clippy --manifest-path bindings/zulufs-py/Cargo.toml -- -D warnings
RUSTDOCFLAGS="-D warnings" cargo doc --workspace --lib --no-deps

# 3. Additional Linux feature Clippy checks (run on Linux)
cargo clippy -p zulufs-io --features linux-uring --all-targets -- -D warnings
cargo clippy -p zulufs-storage --features linux-uring --all-targets -- -D warnings
cargo clippy -p zulufs-transport --features rdma --all-targets -- -D warnings
cargo clippy -p zulufs-cli --features "linux-uring rdma jemalloc" --all-targets -- -D warnings
cargo clippy -p zulufs-cli --no-default-features --all-targets -- -D warnings

# 4. Full Rust test suite and Python SDK tests
cargo build --workspace --bins
cargo test --workspace
cargo test -p zulufs-cli --no-default-features --test codec_bench_tests
.venv/bin/pytest -v bindings/zulufs-py/tests
```

### 4. GitHub Actions CI Workflow

[.github/workflows/ci.yml](.github/workflows/ci.yml) runs a dual-platform pipeline on every `push` to `main`, `pull_request`, and manual `workflow_dispatch`:

- **`rust-linux` (`ubuntu-latest`)**:
  - Installs system dependencies and configures software RDMA (`rdma_rxe` / `siw`);
  - Verifies formatting for the workspace and `bindings/zulufs-py`;
  - Enforces architectural guardrails and the L0–L4 Cargo DAG (`zulufs-fd-holder` `< 300` lines and `libc`-only, pure `zulufs-common`, lean `zulufs-usrbio --no-default-features` and `zulufs-py`, zero-`serde_json` dependency check for core hot-path crates and `bindings/zulufs-py`, banned-identifier scan);
  - Runs `clippy -D warnings` across default, `linux-uring`, `rdma`, `jemalloc`, `--no-default-features`, and `zulufs-py`, plus `RUSTDOCFLAGS="-D warnings" cargo doc --workspace --lib --no-deps`;
  - Builds all 6 binaries and runs CLI `--help` / `zulufs-csi render-manifests` smoke checks;
  - Runs `cargo test --workspace`, `zulufs-cli --no-default-features --test codec_bench_tests`, `zulufs-io --features linux-uring`, `zulufs-storage --features linux-uring`, `zulufs-cli --features linux-uring`, `zulufs-transport --features rdma`, and Python SDK `maturin develop` + `pytest`.
- **`rust-macos` (`macos-latest`)**:
  - Runs `clippy -D warnings` for the workspace, lean `zulufs-usrbio`, and `bindings/zulufs-py`;
  - Builds all 6 binaries and executes `cargo test --workspace` and Python SDK `pytest`.

### 5. Issue and Pull Request Workflow

- Issues are tracked on GitHub Issues (`gh` CLI conventions are documented in [docs/agents/issue-tracker.md](docs/agents/issue-tracker.md)).
- Develop on a dedicated feature branch, link the corresponding Issue in the PR title/description (e.g., `Closes #<id>`), and ensure both Linux and macOS CI jobs are green before merging.

---

## Operational Caveats

1. **`--fuse-uring` Native Per-Core `FUSE_OVER_IO_URING` Driver, Fail-Fast Guard, and Strict Mutual Exclusion with `--fd-holder-sock` (`ADR-0007`)**
   - When launching `zulufs-mount --mountpoint <DIR> --fuse-uring` (per-core queue depth configurable via `--fuse-uring-queue-depth <N>`, default `8`), `zulufs-fuse` bypasses the `fuse-backend-rs` `/dev/fuse` byte-stream loop: it negotiates `FUSE_INIT_EXT` and `FUSE_OVER_IO_URING` in `init_out.flags2` during `FUSE_INIT`, spins up one `IORING_SETUP_SQE128` ring per CPU (`num_possible_cpus()`), and dispatches requests directly into `ZulufsFuseFs` over page-aligned pre-registered `[fuse_uring_req_header, payload]` buffers via `IORING_OP_URING_CMD` (`FUSE_IO_URING_CMD_REGISTER` / `FUSE_IO_URING_CMD_COMMIT_AND_FETCH`).
   - If the host kernel is `< 6.14`, lacks `CONFIG_FUSE_IO_URING=y`, does not have `/sys/module/fuse/parameters/enable_uring=Y` enabled, or rejects `FUSE_IO_URING_CMD_REGISTER`, `zulufs-mount --fuse-uring` fails fast on startup, unmounts, and exits—**never silently falling back to standard `/dev/fuse`**.
   - Linux `>= 6.14` `FUSE_OVER_IO_URING` binds a process-private `io_uring` ring context in the kernel that cannot be migrated across `SCM_RIGHTS`, so `zulufs-mount` rejects combining `--fuse-uring` with `--fd-holder-sock` / `--standby-upgrade-sock` / `--outgoing-upgrade-sock` / `--handoff-marker`. Use `--fd-holder-sock` for clusters requiring `< 50 ms` `SIGHUP` hitless live upgrades; enable `--fuse-uring` for clusters upgraded via node maintenance windows or rolling Pod replacement.
2. **`zulufs-storage serve` Requires `--meta-addrs` and Cross-Host Replica Topology**
   - Omitting `--meta-addrs` leaves the `Storage Target` with an expired `Target Lease`, causing all `Read-Any` reads to be safely rejected to prevent split-brain stale reads during network partitions.
   - The default `PlacementConfig` replication factor is `3`; production clusters require at least 3 active `Storage Target` instances with distinct `--host-id` values to allocate new 3-replica `CRAQ Chain` triplets.
3. **`io_uring` `FixedBuffers` and RDMA Locked Memory Limits (`RLIMIT_MEMLOCK`)**
   - On Linux, `zulufs-storage serve` (with `--features linux-uring`) launches `W` core-pinned single-threaded slice workers by default, each exclusively owning its `M:1` virtual slices and a dedicated `io_uring` `FixedBuffers` ring; `AlignedBufferPool` Super-Regions are registered in disjoint per-worker partitions so total `RLIMIT_MEMLOCK` stays at `1x` pool capacity (rather than `W × pool_size`).
   - When enabling `--features linux-uring` or `--features rdma`, configure `ulimit -l unlimited` (or systemd `LimitMEMLOCK=infinity` / Kubernetes `CAP_IPC_LOCK`) on hosts and containers; otherwise `io_uring_setup` / `IORING_REGISTER_BUFFERS` fails fast with `ENOMEM` / `EPERM` (pass `--portable-io` to explicitly fall back to portable I/O when needed).
   - Without physical RoCEv2 / InfiniBand NICs, enable software RDMA on Linux via `modprobe rdma_rxe` (or `siw`) and `rdma link add` to run `cargo test -p zulufs-transport --features rdma`.
4. **`/dev/shm` Capacity Planning and Container IPC Isolation**
   - Each `USRBIO Session` allocates dedicated `/dev/shm` rings and read/write slabs and unlinks them immediately after passing the FD over `SCM_RIGHTS`. In Kubernetes, size `/dev/shm` (`emptyDir.medium: Memory`) appropriately for `zulufs-mount` and workload Pods; **do not** enable unsafe `hostIPC: true`—mounting the `usrbio.sock` UNIX domain socket is sufficient for secure descriptor passing.
5. **Python `fork()` Multiprocessing and PyTorch `DataLoader` Guidelines**
   - The `zulufs` Python SDK registers `os.register_at_fork(after_in_child=...)` to automatically strip inherited `ZulufsClient` / `ZulufsChunkKv` handles in child processes (never reusing parent `/dev/shm` rings or risking Rust mutex deadlocks).
   - With `torch.utils.data.DataLoader(num_workers > 0, persistent_workers=True)`, prefer `ZulufsDataset` (zero sessions in the parent process; each worker lazily opens one session per `os.getpid()` on first access and reuses it across epochs).
6. **Symlink Sandbox Boundaries (`ADR-0006` / `#D064`)**
   - To prevent multi-tenant container path escapes, the client and FUSE layers strictly validate symlink targets: absolute path escapes are rejected, and relative target resolution cannot traverse above the mount root (`mount_subpath`).
7. **Cross-Platform Capability Matrix (Linux vs macOS)**

| Capability | Linux | macOS |
| :--- | :---: | :---: |
| `zulufs-meta` / `zulufs-storage` / `zulufs-client` / `zulufs` CLI | Full support | Full support |
| `USRBIO` UNIX domain socket zero-copy IPC & Python SDK (`bindings/zulufs-py`) | Full support | Full support |
| `zulufs-fd-holder` `SCM_RIGHTS` descriptor-holder protocol | Full support | Full support |
| POSIX `/dev/fuse` kernel mount (`fuse-backend-rs`) & `FUSE_URING` (`>= 6.14`) | Full support | Unsupported (user-space USRBIO only) |
| `linux-uring` (`io_uring`), `rdma` (`ibverbs`), `jemalloc` | Full support | Unsupported (falls back to portable async I/O, TCP & system allocator) |

---

## License

This project is licensed under the [Apache License 2.0](https://www.apache.org/licenses/LICENSE-2.0).
