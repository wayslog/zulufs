# ZuluFS

[![CI](https://github.com/wayslog/zulufs/actions/workflows/ci.yml/badge.svg)](https://github.com/wayslog/zulufs/actions/workflows/ci.yml)
![Rust](https://img.shields.io/badge/Rust-1.88%2B%20(Edition%202024)-orange)
![Python](https://img.shields.io/badge/Python-3.10%2B-blue)
![License](https://img.shields.io/badge/License-Apache--2.0-green)

**[English](README.md)** | **简体中文**

**ZuluFS** 是一款面向 AI 基础设施的云原生、纯用户态（无树外内核模块）分布式全闪存文件系统与临时 KV 存储（All-Flash Distributed File System & Ephemeral Chunk KV），统一承载四大核心工作负载：

- **AI 高吞吐数据集随机读**：支持向量化 `read_ranges_into` 与本地 NVMe L1 读缓存，配合 `Negative Dentry` 抑制大规模 Python `import torch` 元数据风暴。
- **多机同步分布式 Checkpoint 突发写**：通过确定性 `Stripe Seed` 无中心寻址、`2 MiB` `Pipeline Sub-block` CRAQ 流式写与 `.tmp -> SealAndAtomicRename` 原子提交，消除并发写锁竞争。
- **训推分离推理 KVCache 卸载 (`Chunk KV`)**：绕过 POSIX 目录树直达存储节点预注册 `Tier-0 DRAM Ring`，提供 `256-bit` 租户隔离寻址、异步温块溢写 NVMe 与 vLLM/LMCache 兼容的 `ZulufsKvConnector`。
- **全语义 POSIX 沙箱**：同一节点 `Mount Daemon` 共置 POSIX FUSE 与会话隔离 `/dev/shm` 零拷贝 `USRBIO`，配套 `< 50 ms` `SIGHUP` 无损热升级、目录级配额 (`EDQUOT`)、延迟回收站、在线 `fsck` 与 Kubernetes `CSI`。

---

## 目录

- [核心特性与系统架构](#核心特性与系统架构)
- [编译与构建](#编译与构建)
- [用法指南](#用法指南)
- [贡献与开发指南](#贡献与开发指南)
- [注意事项](#注意事项)

---

## 核心特性与系统架构

### 核心特性

1. **控制/数据双平面与无热点寻址**
   - 内嵌 `openraft` 多组共识：`Placement Group` 负责集群 `Storage Target` 租约、5 态故障状态机（`RFC 7196` / `Panorama` / `Perseus` 抖动抑制）与版本化 `Chain Table` 发布；Multi-Raft `Namespace Group` 按归属分片管理 Inode、租约持久化 `Inode Lock`、`Orphan Inode` / `Graveyard Inode` 两阶段回收，以及基于 Freeze-Ship-Switch 的动态 `Directory Partition` 哈希区间分裂。
   - 文件条带通过每个 Inode 绑定的确定性 `Stripe Seed` 本地映射到 `64 MiB` `Chunk` 对应的虚拟 `CRAQ Chain`，热路径完全免除中心块分配器协调。
2. **三级全闪存存储引擎与 `Chain Epoch` 栅栏化 `CRAQ Chain`**
   - 单块物理 NVMe 盘即一个独立 `Storage Target`，内置多列族 `RocksDB`（隔离元数据、小文件与临时 KV）与 M:1 虚拟分配切片上的预置零 `Physical Slot`。
   - 统一三级布局：`Tiny KV Payload`（`<= 64 KiB` 写一次密封，二次修改自动晋升为物理槽位）、`Medium2M`（`256 KiB` 子槽位 / `2 MiB` 组合槽位）与 `Large64M`（`64 MiB` 槽位），采用 `Shadow Slot` CoW 与 `4 KiB` `CRC32C` 端到端校验。
   - 三副本 `CRAQ Chain`（`Head -> Mid -> Tail` 跨物理机拓扑）支持 `Write-All, Read-Any` 线性一致读、`2 MiB` `Pipeline Sub-block` 流式复制、`Tail Learner` 追赶自愈以及 `HedgedReader` 对冲读。
3. **训推分离 `256-bit` `Chunk KV` 与 `Tier-0 DRAM Ring`**
   - 针对 `Ephemeral1NoFsync` 策略，热 KVCache 块直接落盘于预注册 `Tier-0 DRAM Ring`（零 SSD 擦写损耗），受硬件完成信号驱动的 `DMA Read Lease` 保护；温块异步溢写至隔离的 `Fifo4K`（`< 2 MiB`）或两阶段 `Slot2M64M`（`2–64 MiB`）NVMe 槽位，并以 `xxh3_64` 校验拦截静默位翻转（防推理 `NaN` 投毒）。
   - 客户端提供 `< 10 us` 加权 HRW 故障节点旁路与 `K = 1..=3` 副本故障转移。
4. **双平面客户端（POSIX `FUSE` + `/dev/shm` 零拷贝 `USRBIO`）**
   - 单节点 `Mount Daemon` (`zulufs-mount`) 共置 POSIX FUSE 前端与 `/dev/shm` 会话隔离 `USRBIO` 引擎，共享 `RouterCache`、`SessionAgent` 节点级聚合租约与双模传输层（TCP + Linux RDMA Verbs 单边 `RDMA_WRITE`）。
   - 超时共享内存 Slab 进入 `Quarantine Queue`，等待远端 RDMA QP 硬件围栏完成后方可回收复用；Python SDK (`bindings/zulufs-py`) 仅依赖轻量客户端栈并内置 `os.register_at_fork` 实现 `100% fork()-safe` 零拷贝访问。
5. **云原生运维与 `< 50 ms` 无损热升级**
   - 独立 `< 300` 行纯 `libc` 伴生进程 `FD Holder` (`zulufs-fd-holder`) 配合 `SCM_RIGHTS` Start-Before-Drain 机制，在规划内 `SIGHUP` 升级时实现 `< 50 ms` 接管 `/dev/fuse` 与活跃 `USRBIO Session`，在进程异常崩溃（`POLLHUP`）时瞬间关闭 `/dev/fuse` 彻底消除内核 `TASK_UNINTERRUPTIBLE` 挂死。
   - 内置目录配额 (`EDQUOT`)、延迟回收站 (`Trash`)、双校验在线 `fsck` 以及 Kubernetes `CSI` 驱动 (`zulufs-csi`)。

### 系统分层与 Cargo 依赖 DAG（L0 -> L4）

```mermaid
flowchart TD
    L0["L0: zulufs-common<br/>(纯 Rust 领域类型 / 协议 / CRC32C，零 libc)"]
    L1_KV["L1: zulufs-kv<br/>(多列族 RocksDB / CompactionGovernor)"]
    L1_IO["L1: zulufs-io<br/>(64 MiB AlignedBufferPool / io_uring & Portable)"]
    L2_TR["L2: zulufs-transport<br/>(TCP + Linux RDMA Verbs 双模传输)"]
    L2_META["L2: zulufs-meta<br/>(openraft PlacementGroup + Multi-Raft NamespaceGroup)"]
    L2_STOR["L2: zulufs-storage<br/>(三级 ChunkEngine / CRAQ / Tier-0 DRAM Ring)"]
    L2_USRBIO["L2: zulufs-usrbio<br/>(会话隔离 /dev/shm IPC，支持 --no-default-features 轻量客户端)"]
    L3_CLI["L3: zulufs-client<br/>(RouterCache / SessionAgent / HedgedReader / ChunkKvClient / L1 缓存)"]
    L4_FUSE["L4: zulufs-fuse<br/>(POSIX FUSE VFS / Linux 6.14+ FUSE_OVER_IO_URING / CoherenceBus / SCM_RIGHTS 热升级)"]
    L4_BIN["L4: zulufs-cli<br/>(zulufs / zulufs-meta / zulufs-storage / zulufs-mount / zulufs-csi)"]
    L4_FD["Standalone: zulufs-fd-holder<br/>(<300 行纯 libc /dev/fuse FD 托管进程)"]
    L4_PY["Python SDK: bindings/zulufs-py<br/>(PyO3 零拷贝客户端，仅链 zulufs-common + zulufs-usrbio)"]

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

### Workspace Crates 与二进制清单

| 层级 | Crate / 路径 | 核心职责 |
| :--- | :--- | :--- |
| L0 | `crates/zulufs-common` | 领域 ID、Wire 协议头、`1-Byte` 版本化紧凑二进制编解码器、Inode/Chunk 结构、错误码与 `CRC32C`（零 `libc`） |
| L1 | `crates/zulufs-kv` | 多列族 `RocksDB` 引擎、位图 MergeOperator、SST 快照与 `DynamicCompactionGovernor` |
| L1 | `crates/zulufs-io` | `64 MiB` Super-Region `AlignedBufferPool`、`io_uring` 与便携异步 I/O 驱动 |
| L2 | `crates/zulufs-transport` | TCP 与 Linux RDMA Verbs (`rdma-mummy-sys`) 双模控制/批量数据通道与 RPC 去重 |
| L2 | `crates/zulufs-meta` | 嵌入式 `openraft` 元数据服务（`PlacementGroup`、`NamespaceGroup`、配额、回收站、动态目录分裂） |
| L2 | `crates/zulufs-storage` | 单盘 `StorageTarget`、三级 `ChunkEngine`、CRAQ 复制、自愈巡检与 `Tier-0 DRAM Ring` |
| L2 | `crates/zulufs-usrbio` | `/dev/shm` 会话隔离 IPC、`SCM_RIGHTS` 握手、水印式 `QuarantineQueue`（支持无 daemon 轻量客户端模式） |
| L3 | `crates/zulufs-client` | `ZulufsClient`、`RouterCache`、`SessionAgent`、`HedgedReader`、`CheckpointWriter`、`ChunkKvClient`、本地 NVMe L1 缓存 |
| L4 | `crates/zulufs-fuse` | `ZulufsVfs`、Linux `/dev/fuse` (`fuse-backend-rs`) 与原生 `6.14+` `FUSE_OVER_IO_URING` 每核传输驱动、`CoherenceBus`、`SIGHUP` 热升级协调器 |
| L4 | `crates/zulufs-cli` | 5 个核心服务端/客户端/管理二进制与 4D 验收压测套件 |
| 独立 | `crates/zulufs-fd-holder` | 仅依赖 `libc` 的 `< 300` 行 `/dev/fuse` FD 托管伴生进程 |
| 绑定 | `bindings/zulufs-py` | PyO3 零拷贝 `fork()`-safe Python SDK（`ZulufsClient` / `ZulufsDataset` / `ZulufsStorageWriter` / `ZulufsKvConnector`） |

| 二进制名称 | 用途 |
| :--- | :--- |
| `zulufs` | 集群运维管理（`fsck` / `quota` / `trash`）与微基准/4D 验收压测（`bench`）CLI |
| `zulufs-meta` | Co-located 或多节点组独立分片 Multi-Raft 元数据节点守护进程（`PlacementGroup` + `1..N` `NamespaceGroup` 分片） |
| `zulufs-storage` | 单盘 NVMe `Storage Target` 初始化（`init`）、巡检（`inspect`）与存储 RPC 守护进程（`serve`） |
| `zulufs-mount` | 共置 POSIX FUSE + `/dev/shm` USRBIO 挂载守护进程（支持 `--embedded-test-cluster` 单机体验） |
| `zulufs-fd-holder` | 独立 `/dev/fuse` 描述符托管伴生进程，保障 `< 50 ms` `SIGHUP` 无损热升级 |
| `zulufs-csi` | Kubernetes CSI Controller / Node 服务及 YAML 清单渲染工具 |

### 设计文档索引

- 统一领域词汇表：[CONTEXT.md](CONTEXT.md)
- 系统架构图集与核心机制：[docs/architecture.md](docs/architecture.md)
- Kubernetes CSI v1 驱动与共享 FUSE 子路径绑定挂载：[docs/csi-kubernetes.md](docs/csi-kubernetes.md)
- Tier-0 DRAM Ring 异步写溢与 TTL 设计：[docs/tier0-dram-ring-design.md](docs/tier0-dram-ring-design.md)
- 总体工程蓝图：[docs/master-plan.md](docs/master-plan.md)
- 模块开发计划：[docs/module-development-plan.md](docs/module-development-plan.md)
- 架构决策记录（ADR 0001–0016）：[docs/adr/](docs/adr/)

---

## 编译与构建

### 环境要求

- **Rust**：`>= 1.88`（Workspace Edition `2024`，Resolver `3`）
- **C/C++ 工具链**：`clang` / `libclang`、`cmake`、`pkg-config`（编译 `librocksdb-sys`）
- **Python（可选，构建 Python SDK 时需要）**：Python `>= 3.10`、`maturin >= 1.7, < 2.0`
- **Linux 生产特性依赖（可选）**：
  - `libfuse3-dev`、`fuse3`（POSIX FUSE 挂载）
  - `libibverbs-dev`、`librdmacm-dev`、`rdma-core`、`ibverbs-providers`（RDMA Verbs）
  - Linux Kernel `>= 5.10`（`io_uring`）；启用 `--fuse-uring` 需 Linux Kernel `>= 6.14`（`CONFIG_FUSE_IO_URING=y` 且 `/sys/module/fuse/parameters/enable_uring=Y`）

### 安装系统依赖

#### Ubuntu / Debian

```bash
sudo apt-get update
sudo apt-get install -y \
  clang libclang-dev cmake pkg-config \
  libfuse3-dev fuse3 \
  libibverbs-dev librdmacm-dev rdma-core ibverbs-providers iproute2 \
  python3-dev python3-venv
```

#### macOS（跨平台开发、单测与 USRBIO / Python SDK 调试）

```bash
brew install cmake llvm pkg-config python@3.13
```

### 编译 Rust 二进制

#### 1. 默认跨平台构建（Linux / macOS，TCP + Portable I/O）

> 注：在 Linux（`*-linux-gnu`）上，`zulufs-cli` 默认已开启 `jemalloc` feature（统一 Rust 与 `RocksDB` C++ FFI Arena）；如需关闭（例如运行 Sanitizer），可传 `--no-default-features`。

```bash
# 构建全部 6 个二进制（zulufs, zulufs-meta, zulufs-storage, zulufs-mount, zulufs-fd-holder, zulufs-csi）
cargo build --release --workspace --bins
```

#### 2. Linux 全特性生产构建（`io_uring` + `RDMA` + `jemalloc`）

```bash
cargo build --release -p zulufs-cli --features "linux-uring rdma jemalloc"
cargo build --release -p zulufs-fd-holder
```

#### 3. Cargo Feature 开关矩阵

| Crate | Feature | 说明 | 适用平台 |
| :--- | :--- | :--- | :--- |
| `zulufs-io` / `zulufs-storage` / `zulufs-cli` | `linux-uring` | 启用 Linux `io_uring` 异步直写与固定缓冲区 I/O 后端 | Linux |
| `zulufs-transport` / `zulufs-storage` / `zulufs-meta` / `zulufs-client` / `zulufs-usrbio` / `zulufs-fuse` / `zulufs-cli` | `rdma` | 启用基于 `rdma-mummy-sys` 的 RDMA Verbs 单边 `RDMA_WRITE` / `RDMA_READ` 零拷贝数据通道与双 Protection Domain（`Client-Facing PD` / `Peer-Cluster PD`）隔离 | Linux |
| `zulufs-cli` | `jemalloc`（Linux 默认开启） | 在全部 5 个 `zulufs-cli` 二进制（4 个守护进程 `zulufs-meta`/`zulufs-storage`/`zulufs-mount`/`zulufs-csi` 与 `zulufs` CLI/压测工具）中以 `#[global_allocator]` 启用 `tikv-jemallocator`（`unprefixed_malloc_on_supported_platforms`）：`*-linux-gnu` 去除 `_rjem_` 前缀以统一 Rust 与 `RocksDB` C++ FFI 内存分配并降低 glibc 多 Arena 碎片；`*-linux-musl` 保留 `_rjem_` 前缀（仅接管 Rust 分配） | Linux |
| `zulufs-usrbio` | `daemon`（默认开启） | 开启服务端 `UsrbioDaemon`；关闭 `--no-default-features` 仅保留轻量同步客户端 | Linux / macOS |

### 编译与安装 Python SDK (`bindings/zulufs-py`)

```bash
python3 -m venv .venv
.venv/bin/pip install --upgrade pip maturin pytest

# 开发模式（editable install，编译原生扩展 _zulufs）
VIRTUAL_ENV="$PWD/.venv" .venv/bin/maturin develop --manifest-path bindings/zulufs-py/Cargo.toml

# 验证 Python SDK 集成测试（需先构建 zulufs-mount 二进制）
cargo build --bin zulufs-mount
.venv/bin/pytest -v bindings/zulufs-py/tests

# 构建发布 Wheel 包
.venv/bin/maturin build --release --manifest-path bindings/zulufs-py/Cargo.toml
```

---

## 用法指南

### 1. 快速体验：单进程内嵌测试集群（推荐用于本地验证 USRBIO & Python SDK）

`zulufs-mount` 内置 `--embedded-test-cluster` 模式，无需单独拉起 `zulufs-meta` 和 `zulufs-storage` 即可在单进程内启动完整的元数据 + 存储 + USRBIO 守护进程：

```bash
cargo run --bin zulufs-mount -- \
  --embedded-test-cluster \
  --usrbio-sock /tmp/zulufs-usrbio.sock \
  --ready-file /tmp/zulufs-mount.ready
```

当 `/tmp/zulufs-mount.ready` 写入 `READY` 后，即可通过 Python SDK 直接连接 `/tmp/zulufs-usrbio.sock` 进行零拷贝读写、Checkpoint 写入和 `Chunk KV` 卸载。

### 2. 部署分布式集群（Meta -> Storage -> FD Holder & Mount）

#### 步骤 A：启动元数据集群 (`zulufs-meta`)

单节点开发引导：

```bash
zulufs-meta \
  --data-dir /var/lib/zulufs/meta1 \
  --node-id 1 \
  --listen 127.0.0.1:9001 \
  --bootstrap
```

三节点高可用 Raft 集群引导（先分别启动节点 2、3 不加 `--bootstrap`，再在节点 1 带 `--peers` 与 `--bootstrap` 初始化）：

```bash
# 节点 2 / 节点 3
zulufs-meta --data-dir /var/lib/zulufs/meta2 --node-id 2 --listen 10.0.0.2:9001 --shards 0 --trash-hours 24
zulufs-meta --data-dir /var/lib/zulufs/meta3 --node-id 3 --listen 10.0.0.3:9001 --shards 0 --trash-hours 24

# 节点 1（初始化集群成员并引导根 `/` 目录）
zulufs-meta \
  --data-dir /var/lib/zulufs/meta1 \
  --node-id 1 \
  --listen 10.0.0.1:9001 \
  --shards 0 \
  --trash-hours 24 \
  --peers 1=10.0.0.1:9001,2=10.0.0.2:9001,3=10.0.0.3:9001 \
  --bootstrap
```

多节点组独立承载不同 `Namespace Group` 分片（例如节点组 B 独立承载 `Shard 1`，并通过 `--placement-peers` 自动向 `Placement Group` 注册分片路由，单分区满 `65,536` 项自动后台向最轻负载分片对半分裂）：

```bash
# 独立分片组（Shard 1）节点 5 / 节点 6
zulufs-meta --data-dir /var/lib/zulufs/meta5 --node-id 5 --listen 10.0.0.5:9001 \
  --shards 1 --trash-hours 24 \
  --peers 4=10.0.0.4:9001,5=10.0.0.5:9001,6=10.0.0.6:9001 \
  --placement-peers 10.0.0.1:9001,10.0.0.2:9001,10.0.0.3:9001
zulufs-meta --data-dir /var/lib/zulufs/meta6 --node-id 6 --listen 10.0.0.6:9001 \
  --shards 1 --trash-hours 24 \
  --peers 4=10.0.0.4:9001,5=10.0.0.5:9001,6=10.0.0.6:9001 \
  --placement-peers 10.0.0.1:9001,10.0.0.2:9001,10.0.0.3:9001

# 独立分片组（Shard 1）节点 4（引导该 Namespace Group 并注册至 Placement Group）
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

#### 步骤 B：初始化、检查并启动单盘存储节点 (`zulufs-storage`)

每个物理 NVMe 盘挂载目录独立运行一个 `zulufs-storage` 实例（生产默认 3 副本 `CRAQ Chain` 需至少 3 个不同 `--host-id` 的活跃 `Storage Target`）：

```bash
# 1. 初始化单盘目录并校验在线位图
zulufs-storage init --data-dir /mnt/nvme0/zulufs --workers 4

# 2. 巡检已初始化的 Storage Target 状态（支持 --json）
zulufs-storage inspect --data-dir /mnt/nvme0/zulufs --json

# 3. 启动 Storage Target RPC 服务并向 PlacementGroup 发送心跳续租
#    - Linux 生产环境默认以每 worker 绑核单线程 `io_uring` `FixedBuffers` 反应器启动（1x 分片 RLIMIT_MEMLOCK），
#      若宿主机 RLIMIT_MEMLOCK / CAP_IPC_LOCK / seccomp 未正确配置则立即失败并输出诊断，不静默降级；
#    - 如需在受限容器/非 io_uring 环境下显式降级为 portable pread/pwrite 线程池，请追加 `--portable-io`。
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

#### 步骤 C：启动 `FD Holder` 与客户端 `Mount Daemon` (`zulufs-fd-holder` + `zulufs-mount`)

```bash
# 1. 启动独立 <300 行纯 libc 的 /dev/fuse 描述符托管进程
zulufs-fd-holder \
  --sock /var/run/zulufs/fd-holder.sock \
  --ready-file /var/run/zulufs/fd-holder.ready

# 2. 启动共置 POSIX FUSE + USRBIO 挂载守护进程（CSI 节点可追加 --csi-ctl-sock 与 --allow-other）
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

> **`< 50 ms` `SIGHUP` 无损热升级**：先向旧进程发送 `kill -HUP <old_pid>`，等待 `/var/run/zulufs/upgrade.sock` 出现，然后在旧进程的 30 秒 `accept` 窗口内以 `--standby-upgrade-sock /var/run/zulufs/upgrade.sock` 及相同的 `--fd-holder-sock` / `--handoff-marker` 启动新版二进制为 Standby 实例，即可通过 Start-Before-Drain + `SCM_RIGHTS` 无缝交接 `/dev/fuse` 与活跃 `USRBIO Session`。

若宿主机运行 Linux `>= 6.14`（`CONFIG_FUSE_IO_URING=y` 且 `/sys/module/fuse/parameters/enable_uring=Y`）并希望开启原生每核 `FUSE_OVER_IO_URING` 高 IOPS 模式（与 `--fd-holder-sock` / 热升级套接字互斥，`ADR-0007`）：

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

### 3. 集群运维与内置压测 (`zulufs` CLI)

```bash
# 在线一致性检查（加 --repair 执行双校验孤儿块回收，支持 --json）
zulufs fsck --meta 127.0.0.1:9001
zulufs fsck --meta 127.0.0.1:9001 --repair --json

# 目录级字节与 Inode 配额（触发超限时返回 EDQUOT）
zulufs quota set --meta 127.0.0.1:9001 --dir-ino 1 --max-bytes 10737418240 --max-inodes 100000
zulufs quota get --meta 127.0.0.1:9001 --dir-ino 1

# 延迟回收站（Trash）查看、恢复与清理
zulufs trash list --meta 127.0.0.1:9001 --shard 0
zulufs trash restore --meta 127.0.0.1:9001 --shard 0 --op-id 42
zulufs trash purge --meta 127.0.0.1:9001 --shard 0 --op-id 42   # 省略 --op-id 清理全部已过期项

# 存储引擎微基准 + 架构不变量自检
zulufs bench engine --ops 2000 --workers 4 --slabs-per-slice 8

# 16-Worker import torch ENOENT 元数据风暴与 USRBIO vs FUSE 64 KiB 随机读对比
zulufs bench import-storm --workers 16 --missing-names 16 --rounds 4 --rand-read-ops 256

# 4D 全维度验收基准套件（可选 all | usrbio-fio | mdtest | dlio | chunkkv-chaos）
zulufs bench acceptance-4d --suite all

# 1-Byte 版本化紧凑二进制编解码器 vs JSON（CPU 延迟与 RocksDB SST/BlockCache 空间对比）
zulufs bench codec --iterations 2000 --rocksdb-records 2000
```

### 4. Python 零拷贝 USRBIO SDK 用法 (`zulufs`)

```python
import zulufs

SOCK = "/tmp/zulufs-usrbio.sock"

# 1) 基础零拷贝读写与向量化批量读（支持 bytearray / memoryview / NumPy / PyTorch CPU Tensor）
with zulufs.ZulufsClient(SOCK) as client:
    client.mkdir("/datasets")
    client.pwrite("/datasets/sample.bin", 0, b"hello zulufs zero-copy!")
    buf = bytearray(23)
    n = client.pread_into("/datasets/sample.bin", 0, buf)
    assert buf[:n] == b"hello zulufs zero-copy!"

# 2) PyTorch DataLoader 100% fork()-safe 零拷贝数据集（主进程零会话，Worker 按 pid 懒初始化复用）
dataset = zulufs.ZulufsDataset(
    SOCK,
    samples=[("/datasets/sample.bin", 0, 23)],
)
scratch = bytearray(64)
n = dataset.read_into(0, scratch)
dataset.close()

# 3) 多卡分布式 Checkpoint 原子提交（.tmp -> SealAndAtomicRename）
with zulufs.ZulufsStorageWriter(SOCK, checkpoint_dir="/", rank=0) as writer:
    writer.write_shard("step_1000.safetensors", [b"layer0-weights", b"layer1-weights"])

with zulufs.ZulufsStorageReader(SOCK) as reader:
    out = bytearray(28)
    reader.read_into("/step_1000.safetensors", 0, out)

# 4) 训推分离 256-bit Chunk KV（vLLM / LMCache KVCache 卸载，支持可选 per-entry `ttl_ms`）
with zulufs.ZulufsKvConnector(SOCK, model_id="deepseek-v3", dtype="bf16", tp_size=8) as kv:
    prefix_hash = zulufs.compute_prefix_hash_128([101, 2024, 9981, 42])
    payload = b"KVCacheBlockBytes" * 256
    kv.store_kv_block(prefix_hash, payload, replicas=1, ttl_ms=300_000)

    recv = bytearray(len(payload))
    loaded = kv.load_kv_block(prefix_hash, recv, replicas=1)
    assert loaded == len(payload) and recv == payload
    kv.evict_kv_block(prefix_hash, replicas=1)
```

### 5. Kubernetes CSI 部署 (`zulufs-csi`)

`zulufs-csi` 提供标准 Kubernetes CSI v1 Protobuf gRPC 服务（`csi.v1.Identity`、`csi.v1.Controller`、`csi.v1.Node`），与 `kubelet`、`external-provisioner`、`external-resizer`、`csi-node-driver-registrar` 及 `livenessprobe` 原生对接，详见 [docs/csi-kubernetes.md](docs/csi-kubernetes.md)。

```bash
# 生成 CSIDriver / StorageClass / RBAC / Controller StatefulSet / Node DaemonSet 清单
# （含 zulufs-mount 统一控制 Socket、HostToContainer/Bidirectional 挂载传播、--allow-other、/dev/shm 及官方 Sidecar）
zulufs-csi render-manifests \
  --namespace zulufs-system \
  --image ghcr.io/wayslog/zulufs:latest \
  --meta-endpoints zulufs-meta-0.zulufs-meta:7001 \
  | kubectl apply -f -

# 或单独运行标准 CSI v1 Protobuf gRPC Controller / Node 服务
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

### 6. 日志配置

所有守护进程与 CLI 默认输出 `warn` 级别结构化日志至 `stderr`，可通过 `RUST_LOG` 环境变量按模块动态过滤：

```bash
RUST_LOG=info,zulufs_meta=debug,zulufs_storage=info zulufs-meta --data-dir /tmp/meta --node-id 1 --bootstrap
```

---

## 贡献与开发指南

欢迎提交 Issue 与 Pull Request！在动手修改代码前，请先阅读领域文档与架构红线。

### 1. 领域语言与 ADR 规范

- 修改或新增任何模块前，请先阅读 [CONTEXT.md](CONTEXT.md) 与相关 [docs/adr/](docs/adr/) 文档。
- 在代码注释、测试名称、Issue 与 PR 中严格沿用 `CONTEXT.md` 定义的标准术语（例如 `Namespace Group`、`Directory Partition`、`Placement Group`、`Chain Table`、`CRAQ Chain`、`Storage Target`、`Physical Slot`、`Chunk KV`、`Mount Daemon`、`FD Holder`），避免使用文档明确禁止的同义词（如 `MDS`、`NameNode`、`OSD`、`Extent`）。
- 若改动与既有 ADR 冲突，必须在 PR 描述中显式说明并同步新增/修订 ADR。

### 2. 硬性架构与安全红线（CI 强制门禁）

1. **严格 L0 -> L4 Cargo 依赖 DAG**：
   - `zulufs-common` (L0) 禁止引入 `libc`、`tokio`、`rocksdb`、`openraft`、`io-uring` 或 `rdma-mummy-sys`。
   - `zulufs-usrbio --no-default-features` 与 `bindings/zulufs-py` 严禁引入 `tokio`、`zulufs-transport`、`zulufs-io`、`zulufs-client`、`zulufs-storage`、`zulufs-meta`、`rocksdb`、`openraft`、`io-uring` 或 `rdma-mummy-sys`。
   - `crates/zulufs-fd-holder` 必须保持为**仅依赖 `libc`** 的独立 crate，且格式化后 `crates/zulufs-fd-holder/src/main.rs` 严格 **`< 300` 行**。
   - 全部 10 个核心热路径 crate（`zulufs-common`、`zulufs-kv`、`zulufs-io`、`zulufs-transport`、`zulufs-storage`、`zulufs-meta`、`zulufs-client`、`zulufs-usrbio`、`zulufs-fuse`、`zulufs-fd-holder`）与 `bindings/zulufs-py` 严禁在正常依赖中引入 `serde_json`（仅 `zulufs-cli` 保留用于人类可读 `--json` 输出、诊断/基准报告与本地 `--csi-ctl-sock` 控制通道）。
2. **`unsafe` 代码规范**：
   - Workspace 强制开启 `unsafe_op_in_unsafe_fn = "deny"` 与 `clippy::undocumented_unsafe_blocks = "deny"`；每个 `unsafe` 块必须附带严谨的 `// SAFETY:` 注释。
3. **纯 `RocksDB` 与存储不变量**：
   - 本仓库仅使用 `RocksDB` 作为唯一本地 KV 引擎；严禁在 `crates/` 与 `bindings/` 中引入 `FALLOC_FL_PUNCH_HOLE`（避免 XFS `XFS_ILOCK_EXCL` 抖动，统一使用预置零槽位与位图回收）或无界 CAS 循环 `fetch_update`。
4. **`RocksDbEngine` 锁层级顺序（防 AB-BA 死锁）**：
   - 所有列族生命周期与后台压缩调速操作必须严格遵守 `cf_lifecycle_lock -> governor.transition_lock -> meta.op_lock`（跨多 CF 按升序 `CfId` 加锁），且在获取 `meta.op_lock` 前必须先释放 `DashMap` 分片引用。

### 3. 提交 PR 前的本地自检清单

```bash
# 建议：开发/测试构建剥离重型 DWARF 符号，大幅缩短 librocksdb-sys 链接耗时与磁盘占用
export CARGO_PROFILE_DEV_DEBUG=0
export CARGO_PROFILE_TEST_DEBUG=0

# 1. 代码格式化检查
cargo fmt --all -- --check
cargo fmt --manifest-path bindings/zulufs-py/Cargo.toml -- --check

# 2. 全量 Clippy 与 Rustdoc 零警告检查
cargo clippy --workspace --all-targets -- -D warnings
cargo clippy -p zulufs-usrbio --no-default-features -- -D warnings
cargo clippy --manifest-path bindings/zulufs-py/Cargo.toml -- -D warnings
RUSTDOCFLAGS="-D warnings" cargo doc --workspace --lib --no-deps

# 3. Linux 额外特性 Clippy（在 Linux 环境运行）
cargo clippy -p zulufs-io --features linux-uring --all-targets -- -D warnings
cargo clippy -p zulufs-storage --features linux-uring --all-targets -- -D warnings
cargo clippy -p zulufs-transport --features rdma --all-targets -- -D warnings
cargo clippy -p zulufs-cli --features "linux-uring rdma jemalloc" --all-targets -- -D warnings
cargo clippy -p zulufs-cli --no-default-features --all-targets -- -D warnings

# 4. 全部 Rust 测试与 Python SDK 测试
cargo build --workspace --bins
cargo test --workspace
cargo test -p zulufs-cli --no-default-features --test codec_bench_tests
.venv/bin/pytest -v bindings/zulufs-py/tests
```

### 4. GitHub Actions CI 工作流说明

本仓库通过 [.github/workflows/ci.yml](.github/workflows/ci.yml) 在每次 `push` 到 `main`、提交 `pull_request` 或手动触发 `workflow_dispatch` 时自动运行双平台流水线：

- **`rust-linux` (`ubuntu-latest`)**：
  - 安装系统依赖并加载软 RDMA（`rdma_rxe` / `siw`）；
  - 校验 Workspace 与 `bindings/zulufs-py` 代码格式；
  - 执行架构红线与 L0–L4 Cargo DAG 门禁（`zulufs-fd-holder` `< 300` 行且纯 `libc`、`zulufs-common` 零 FFI/运行时依赖、`zulufs-usrbio --no-default-features` 与 `zulufs-py` 轻量依赖树、核心热路径 crate 与 `bindings/zulufs-py` 零 `serde_json` 依赖校验、禁止标识符扫描）；
  - 运行默认 + `linux-uring` + `rdma` + `jemalloc` + `--no-default-features` + `zulufs-py` 全特性 `clippy -D warnings` 与 `RUSTDOCFLAGS="-D warnings" cargo doc --workspace --lib --no-deps`；
  - 编译全部 6 个二进制并执行 CLI `--help` / `zulufs-csi render-manifests` 冒烟检查；
  - 运行全量 `cargo test --workspace`、`zulufs-cli --no-default-features --test codec_bench_tests`、`zulufs-io --features linux-uring`、`zulufs-storage --features linux-uring`、`zulufs-cli --features linux-uring`、`zulufs-transport --features rdma` 以及 Python SDK `maturin develop` + `pytest`。
- **`rust-macos` (`macos-latest`)**：
  - 运行 Workspace、轻量 `zulufs-usrbio` 与 `bindings/zulufs-py` 的 `clippy -D warnings`；
  - 编译全部 6 个二进制并执行 `cargo test --workspace` 及 Python SDK `pytest`。

### 5. Issue 与 PR 流程

- Issue 管理通过 GitHub Issues（`gh` CLI 约定详见 [docs/agents/issue-tracker.md](docs/agents/issue-tracker.md)）。
- 新建特性分支开发，PR 标题与描述应清晰关联对应 Issue（如 `Closes #<id>`），确保 Linux 与 macOS CI 全绿后方可合并。

---

## 注意事项

1. **`--fuse-uring` 原生每核 `FUSE_OVER_IO_URING` 驱动、快速失败保护与 `--fd-holder-sock` 严格互斥（`ADR-0007`）**
   - 启用 `zulufs-mount --mountpoint <DIR> --fuse-uring`（可通过 `--fuse-uring-queue-depth <N>` 调整每核队列深度，默认 `8`）时，`zulufs-fuse` 绕过 `fuse-backend-rs` 的 `/dev/fuse` 字节流循环，先在 `FUSE_INIT` 握手阶段协商 `FUSE_INIT_EXT` 与 `init_out.flags2` 中的 `FUSE_OVER_IO_URING`，随后按宿主机 `num_possible_cpus()` 启动每核 `IORING_SETUP_SQE128` 环，在页对齐预注册 `[fuse_uring_req_header, payload]` 缓冲区上通过 `IORING_OP_URING_CMD`（`FUSE_IO_URING_CMD_REGISTER` / `FUSE_IO_URING_CMD_COMMIT_AND_FETCH`）直接将请求分发至 `ZulufsFuseFs`。
   - 若宿主内核 `< 6.14`、未编译 `CONFIG_FUSE_IO_URING=y`、未开启 `/sys/module/fuse/parameters/enable_uring=Y` 或拒绝 `FUSE_IO_URING_CMD_REGISTER`，`zulufs-mount --fuse-uring` 会在启动期立即报错卸载并退出，**绝不静默退回标准 `/dev/fuse`**。
   - Linux `>= 6.14` 的 `FUSE_OVER_IO_URING` 会在内核绑定不可经由 `SCM_RIGHTS` 迁移的进程私有 `io_uring` 环上下文，因此 `zulufs-mount` 禁止同时指定 `--fuse-uring` 与 `--fd-holder-sock` / `--standby-upgrade-sock` / `--outgoing-upgrade-sock` / `--handoff-marker`。需要 `< 50 ms` `SIGHUP` 无损热升级的集群请使用 `--fd-holder-sock`；依赖节点维护窗口或 Pod 滚动替换升级的集群可按需启用 `--fuse-uring`。
2. **`zulufs-storage serve` 必须配置 `--meta-addrs` 与跨主机副本拓扑**
   - 若省略 `--meta-addrs`，存储节点的 `Target Lease` 将始终处于过期状态，所有 `Read-Any` 读请求都会被安全拒绝以防止网络分区下的脑裂脏读。
   - 默认 `PlacementConfig` 副本数为 `3`，生产集群至少需要注册 3 个具备不同 `--host-id` 的活跃 `Storage Target` 才能正常分配新的三副本 `CRAQ Chain`。
3. **`io_uring` `FixedBuffers` 与 RDMA 锁页内存限制（`RLIMIT_MEMLOCK`）**
   - Linux 下 `zulufs-storage serve`（需 `--features linux-uring`）默认启动 `W` 个绑核单线程切片 worker，每个 worker 独占其 `M:1` 虚拟切片及独立 `io_uring` `FixedBuffers` 环；`AlignedBufferPool` Super-Region 按 worker 互斥分片注册，总 `RLIMIT_MEMLOCK` 保持 `1x` 缓冲池容量（而非 `W × pool_size`）。
   - 启用 `--features linux-uring` 或 `--features rdma` 时，请在宿主机/systemd/容器中配置 `ulimit -l unlimited`（或 systemd `LimitMEMLOCK=infinity`、K8s `CAP_IPC_LOCK`），否则 `io_uring_setup` / `IORING_REGISTER_BUFFERS` 会因 `ENOMEM` / `EPERM` 立即失败（可按需传入 `--portable-io` 显式降级为 portable I/O）。
   - 无物理 RoCEv2 / InfiniBand 网卡时，可在 Linux 测试机上通过 `modprobe rdma_rxe`（或 `siw`）与 `rdma link add` 启用软 RDMA 运行 `cargo test -p zulufs-transport --features rdma`。
4. **`/dev/shm` 容量规划与容器 IPC 隔离**
   - 每个 `USRBIO Session` 会在 `/dev/shm` 分配独立共享内存环与读写 Slab，并在 `SCM_RIGHTS` 传递 FD 后立即 `unlink`。Kubernetes 容器内运行 `zulufs-mount` 或业务 Pod 时，请确保 `/dev/shm`（`emptyDir.medium: Memory`）容量充足；**无需**开启不安全的宿主机 `hostIPC: true`，仅通过挂载 `usrbio.sock` UNIX 域套接字即可安全传递描述符。
5. **Python 多进程 `fork()` 与 PyTorch `DataLoader` 使用规范**
   - `zulufs` Python SDK 已通过 `os.register_at_fork(after_in_child=...)` 自动在子进程剥离继承的 `ZulufsClient` / `ZulufsChunkKv` 句柄（绝不复用父进程 `/dev/shm` 环或触发 Rust 锁死锁）。
   - 在 `torch.utils.data.DataLoader(num_workers > 0, persistent_workers=True)` 中，请优先使用 `ZulufsDataset`（主进程零会话，每个 Worker 首次访问时按 `os.getpid()` 懒初始化唯一会话并跨 Epoch 复用）。
6. **符号链接沙箱边界（`ADR-0006` / `#D064`）**
   - 为防止多租户容器路径逃逸，客户端与 FUSE 层强制校验符号链接目标：禁止绝对路径逃逸，且相对路径解析不得越过挂载根目录（`mount_subpath`）边界。
7. **跨平台能力边界（Linux vs macOS）**

| 能力 | Linux | macOS |
| :--- | :---: | :---: |
| `zulufs-meta` / `zulufs-storage` / `zulufs-client` / `zulufs` CLI | 完整支持 | 完整支持 |
| `USRBIO` UNIX 域套接字零拷贝 IPC 与 Python SDK (`bindings/zulufs-py`) | 完整支持 | 完整支持 |
| `zulufs-fd-holder` `SCM_RIGHTS` 描述符托管协议 | 完整支持 | 完整支持 |
| POSIX `/dev/fuse` 内核挂载（`fuse-backend-rs`）与 `FUSE_URING` (`>= 6.14`) | 完整支持 | 不支持（仅用户态 USRBIO） |
| `linux-uring` (`io_uring`)、`rdma` (`ibverbs`)、`jemalloc` | 完整支持 | 不支持（自动使用便携异步 I/O、TCP 与系统分配器） |

---

## 许可证

本项目采用 [Apache License 2.0](https://www.apache.org/licenses/LICENSE-2.0) 开源许可。
