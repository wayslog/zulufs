# `zulufs` 架构全景图集与模块级开发计划（Architecture & Module Development Blueprint）

> [!IMPORTANT]
> **基线对齐声明**：本文档严格对齐领域词汇表 [`CONTEXT.md`](file:///Users/xuesong.zhao/repo/rust/zulufs/CONTEXT.md)、总体计划书 [`master-plan.md`](file:///Users/xuesong.zhao/repo/rust/zulufs/docs/master-plan.md)、系统机制说明 [`architecture.md`](file:///Users/xuesong.zhao/repo/rust/zulufs/docs/architecture.md)、[`three-tier-storage-evaluation.md`](file:///Users/xuesong.zhao/repo/rust/zulufs/docs/three-tier-storage-evaluation.md)、[`craq-fault-state-machine-audit.md`](file:///Users/xuesong.zhao/repo/rust/zulufs/docs/craq-fault-state-machine-audit.md)、全部 14 份架构决策记录（[`ADR-0001`](file:///Users/xuesong.zhao/repo/rust/zulufs/docs/adr/0001-embedded-multi-raft-over-dual-layer-kv-socket.md)–[`ADR-0014`](file:///Users/xuesong.zhao/repo/rust/zulufs/docs/adr/0014-versioned-compact-binary-codec-and-linux-jemallocator.md)）以及 GitHub 里程碑任务链（Issues `#1`–`#6`）。

---

## 第一部分：清晰分层架构图集（从全局骨架到局部细节）

### 1. 全局系统架构与控制/数据双平面拓扑

为了避免所有连线挤在一张大图里难以阅读，我们按 **“先看 3 角色总骨架 $\to$ 再拆开看 3 条读写数据流 $\to$ 最后放大看内部防崩护栏”** 三步展开：

#### 1.1 一眼看懂全局骨架（三大角色 + 控制/数据分家）

整个系统只有 **3 个角色**。看这张图只需记住一条规则：**虚线找元数据集群“问路”（控制流），粗实线找存储集群用 RDMA 直接“搬数据”（数据流）**。

```mermaid
flowchart TB
    subgraph Compute["1. GPU 计算节点 (跑训练、推理与日常脚本)"]
        direction TB
        FastDoor["高速门: /dev/shm 共享内存 (USRBIO 零拷贝)"]
        PosixDoor["兼容门: POSIX FUSE 目录 (普通文件操作)"]
        Daemon["本地总管: Mount Daemon (管本地缓存与 RDMA 网卡)"]

        FastDoor --> Daemon
        PosixDoor --> Daemon
    end

    subgraph Meta["2. 元数据集群 zulufs-meta (控制面: 100% 纯账本, 0 字节文件数据)"]
        direction LR
        PG["Placement Group (管节点存活与副本排布表)"]
        NG["Namespace Group (管哈希目录分区、文件锁与条带种子)"]
        PG -->|"下发 Chain Table"| NG
    end

    subgraph Storage["3. 全闪存储集群 zulufs-storage (数据面: 承载全部大小文件与 KVCache)"]
        direction LR
        Dram["Tier-0 DRAM 内存环 (接推理热 KVCache)"]
        Nvme["三档存储底座 (隔离 TinyKV <=64KB + 256KB/2MB/64MB 盘位 + CRAQ 3副本)"]
        Dram -.->|"温冷块异步溢写"| Nvme
    end

    Daemon -.->|"虚线 = 控制流 RPC (问文件在哪 / 创建改名)"| Meta
    PG -.->|"心跳监控"| Storage
    Daemon <==>|"粗实线 = 数据流 RDMA (网卡零拷贝直传数据)"| Storage
```

* **客户端进门有“快慢双通道”**：追求极致吞吐的 PyTorch 训练与推理引擎走左边的 **`/dev/shm` 高速门**（不进操作系统内核，零拷贝）；普通命令、HuggingFace 下载、代码沙箱走右边的 **`POSIX FUSE` 兼容门**。两道门在同一个本机总管 **`Mount Daemon`** 汇合。
* **控制面绝不挡在数据面路上**：`Mount Daemon` 只在首次打开或创建文件时走虚线问一次 `zulufs-meta`，拿到位置排布后缓存在本地；后续成千上万次大块读写全部走粗实线 RDMA 直连存储节点。

---

#### 1.2 拆开看三条核心读写路径（一张小图只讲一件事）

把总图里的“粗实线数据流”按业务场景拆开，共有三条互不缠绕的直线路径：

**路径 ①：AI 训练高吞吐随机读（问一次路，3 个副本同时往客户端推数据）**

```mermaid
flowchart LR
    Py["PyTorch 训练进程"] -->|"共享内存请求"| MD["本地 Mount Daemon"]
    MD -.->|"① 首次打开问位置 (后续查本地缓存)"| Meta["元数据集群 zulufs-meta"]
    H["副本 1: Head"] ==>|"② RDMA 直推共享内存"| MD
    M["副本 2: Mid"] ==>|"② RDMA 直推 (自动挑最快节点)"| MD
    T["副本 3: Tail"] ==>|"② RDMA 直推 (3倍读带宽叠加)"| MD
```

**路径 ②：大模型 Checkpoint 突发写（像接力赛一样单链落盘，网卡出向流量不翻倍）**

```mermaid
flowchart LR
    Rank["训练进程 (写临时分片)"] --> MD["本地 Mount Daemon"]
    MD -.->|"① Create 拿条带种子与写租约 (写版本号归 Head 自治)"| Meta["元数据集群 zulufs-meta"]
    MD ==>|"② 拉取 2MB 子块"| H["副本 1: Head (签发版本号并落盘 Dirty)"]
    H ==>|"③ 边写盘边接力"| M["副本 2: Mid (落盘记 Dirty)"]
    M ==>|"④ 落盘记 Clean 确认"| T["副本 3: Tail (提交终点)"]
    MD -.->|"⑤ 全部刷完原子改名生效"| Meta
```

**路径 ③：推理 KVCache 极速存取（完全绕过元数据集群，1 跳直达远端内存）**

```mermaid
flowchart LR
    Infer["推理引擎 (vLLM / LMCache)"] -->|"算 256位隔离键 (租户域+模型盐+前缀)"| MD["本地 Mount Daemon"]
    MD <==>|"① 按哈希直接算目标节点: 1 跳 RDMA 读写"| Dram["存储节点 Tier-0 DRAM 内存环"]
    Dram -.->|"② 温冷块溢写 (小块入 4KB FIFO 环, 大块入盘位)"| Nvme["本地 NVMe 三档底座"]
```

---

#### 1.3 三大角色内部的防崩护栏（局部放大与大白话对照表）

看懂上面三条主干链路后，再看红队加固的关键内部组件各自守在什么位置：

```mermaid
flowchart LR
    subgraph ClientGuard["计算节点内部护栏"]
        direction TB
        Sess["独立 USRBIO Session (绑本地 Socket)"] -->|"训练进程被杀自动回收内存"| MDCore["Mount Daemon 路由核心"]
        MDCore -->|"超时内存块先隔离再复用"| Quar["Quarantine Queue 隔离队列"]
        FDH["极简伴生进程 FD Holder"] -.->|"平滑升级保不断流; 意外崩溃立关防死锁"| FuseDev["/dev/fuse 挂载句柄"]
    end

    subgraph ServerGuard["元数据与存储节点内部底座"]
        direction TB
        KvSock["zulufs-kv 全异步插座 (L1/L2 共享 WriteBatch + 零锁 Send)"]
        ChunkBox["隔离 TinyKV (<=64KB) + 三档 ChunkEngine (段头 4K CRC + 4层防碎片)"]
        EpochFence["CRAQ Chain Epoch 令牌 + Head 版本号自治 + Hop-1/2/3 缓冲通道"]
    end

    ClientGuard ==>|"全链路校验 Chain Epoch 令牌"| ServerGuard
```

| 所在位置 | 核心组件名称 | 用大白话解释：它解决什么问题？ |
| :--- | :--- | :--- |
| **计算节点** | **节点共享 `Mount Daemon` + `L1` 缓存** | 每台物理 GPU 机默认共享 1 个守护进程；写打开与封口双推 `data_generation`（写期 `writer_count > 0` 禁入 `L1` 缓存），封口文件 `open()` 核对一次后百万次读走本机 SSD 零网络开销。 |
| **计算节点** | **`USRBIO Session`** | 每个训练任务或容器独占一块共享内存并绑一根本地 Socket（同时由守护进程强注入租户 `KvNamespaceId`）；哪怕子进程被 `kill -9` 强杀，系统也能立刻感知并回收内存。 |
| **计算节点** | **`Quarantine Queue`** | 如果某次远端 RDMA 读超时了，这块共享内存先关进“隔离区”，等旧网卡队列彻底重置干净再拿出来复用，防止迟到的网卡数据写坏新 Tensor。 |
| **计算节点** | **`FD Holder` + `Start-Before-Drain`** | 升级时新守护进程先后台预热自身池及旧进程 `SCM_RIGHTS` 同步的多容器 `USRBIO` `shm_fd` `ibv_reg_mr`，再 `< 50 ms` 一并过户 `/dev/fuse` 与 `session_sock_fd`；意外崩溃立关句柄防 `D` 状态死锁。 |
| **元数据集群** | **`Directory Partition` + 跨分片发件箱** | 元数据节点 `0` 字节文件数据承载；`InodeId` 高 16 位嵌出生分片号终身不动，大目录满 `65,536` 项窄区间对半分裂，跨分片 `unlink` 走发件箱、`K > 1` `rmdir` 先冻空全部分区再摘除。 |
| **元数据集群** | **`Stripe Seed` (`AllocView`) + `ClientSessionLease` + 两阶段坟场** | `AllocView` 按 ID 懒加载永久缓存且退役机器换盘不删虚拟 `ChainId`；`fsync` 推长度 + `1s` 心跳顺风车报大小 + 跨机读刷缓冲；死机裁水位与 `truncate_seq` 免打洞清尾统一归口 `Graveyard`。 |
| **存储集群** | **单盘 `Storage Target` 单库多列族 & 三档 `ChunkEngine`** | 单盘 `1` 个 `RocksDB`（`4,096` 次自动截断的 `12B` `Merge` 段位图 `< 15 ms` 恢复，`5%` 盘净空 + `1%/>=1GiB` 分片 CoW 周转槽，活跃段零打洞）；`tiny_kv` 首写封口、`v>=2` 升 `256K`；`Head` 拉完数发号 + `Tail` 按 `prev_chunk_v` 严格按序收口。 |
| **存储集群** | **五态故障隔离与 `RFC 7196` 防震荡 (`ADR-0012`)** | `1.5s < 2.5s` 非重叠因果 `Target Lease` 防孤岛陈旧读；切链 `<1ms` 缝合 `Dirty`；归队先走链外 `4a` 跑半衰期冷却与环形增量日志（机架抖动豁免），再 `<1s` 挂 `Tail Learner` 收口；3 坏 2 孤苗保读、新写补齐改道。 |
| **存储集群** | **`Tier-0 DRAM Ring` + CQE `DMA Read Lease`** | 推理热 KVCache 用 `256-bit` 隔离键复用五态存活表做 HRW `< 10 µs` 坏盘绕行；本核 CQE `active_dma_pins` 护航，软状态启动 `< 2 ms` `O(1)` 清零并以整块 `xxh3_64` 防 `NaN` 张量毒化。 |
| **元数据 & 存储** | **`zulufs-kv` 单盘多列族 `RocksDB` 异步存储层** | 单盘单库共享组提交 WAL 与 `WriteBufferManager`，按动态 `ColumnFamily` (`CfId`) 隔离 `g{gid}_{raft,state,dir}` 与 `chunk_meta`/`tiny_kv`/`ephemeral_meta`（生产级 `RocksDbEngine` + 测试 `MemoryEngine`）。 |

---

### 2. Cargo Workspace 11 模块分层依赖 DAG 与跨平台隔离边界

为了保证 **macOS 本地极速编译/单测/集群协议仿真** 与 **Linux 裸金属 `io_uring` + `RDMA` + `FUSE` 极限性能** 互不污染，全部 11 个工程模块按 **L0–L4 五层有向无环图（DAG）** 严格单向依赖：

```mermaid
flowchart BT
    subgraph L0["Layer 0: 纯领域原语与协议帧契约 (100% 跨平台, 零 FFI)"]
        Common["zulufs-common (ID / InodeAttr / ChainTable / 协议头)"]
    end

    subgraph L1["Layer 1: 本地存储插座与异步硬件内存底座"]
        Kv["zulufs-kv (异步 KvEngine + DirIndexStore 插座)"]
        Io["zulufs-io (绑核 Reactor + AlignedBufferPool)"]
    end

    subgraph L2["Layer 2: 双模网络传输与共享内存通道"]
        Transport["zulufs-transport (TCP 全平台 + RDMA Linux)"]
        Usrbio["zulufs-usrbio (/dev/shm 会话环 + Quarantine 队列)"]
    end

    subgraph L3["Layer 3: 核心分布式状态机与客户端路由内核"]
        Meta["zulufs-meta (openraft Placement & Namespace)"]
        Storage["zulufs-storage (多级 ChunkEngine + CRAQ + Tier-0 内存环)"]
        Client["zulufs-client (路由缓存 / 对冲读 / 突发写 / ChunkKV)"]
    end

    subgraph L4["Layer 4: 宿主挂载前端、守护进程 CLI 与 Python SDK"]
        Fuse["zulufs-fuse (POSIX 挂载前端 + FD Holder 热升级)"]
        Cli["zulufs-cli (守护进程套件 + CSI + bench 压测)"]
        Py["bindings/zulufs-py (PyO3 零拷贝训练与推理 SDK)"]
    end

    Kv --> Common
    Io --> Common

    Transport --> Common
    Transport --> Io
    Usrbio --> Common
    Usrbio --> Io

    Meta --> Common
    Meta --> Kv
    Meta --> Io
    Meta --> Transport

    Storage --> Common
    Storage --> Kv
    Storage --> Io
    Storage --> Transport

    Client --> Common
    Client --> Io
    Client --> Transport

    Fuse --> Common
    Fuse --> Client
    Fuse --> Usrbio

    Cli --> Meta
    Cli --> Storage
    Cli --> Fuse

    Py --> Common
    Py --> Client
    Py --> Usrbio
```

> [!TIP]
> **平台与 Feature 隔离铁律**：
> 1. `cargo test --workspace` 在 **macOS (Apple Silicon)** 与 **Linux (x86_64 / aarch64)** 默认均可 100% 编译通过（默认开启 `TcpTransport` + `MemoryEngine` + `RocksDbEngine` + `/tmp` POSIX `mmap` 模拟共享内存环）。
> 2. 硬件与内核特化能力全部收敛于显式 Cargo Features：`linux-uring`（`zulufs-io`）、`rdma`（`zulufs-transport` 封装 `rdma-mummy-sys`）、`jemalloc`（`zulufs-cli` Linux 默认开启，`--no-default-features` 可关闭）、`fuse-linux` / `fuse-uring`（`zulufs-fuse`）。

---

### 3. 三大核心子系统内部模块拆解图（Internal Sub-module Decomposition）

下图细化了三个最核心子系统（`Mount Daemon`、`zulufs-meta`、`zulufs-storage`）内部的 Rust 子模块划分与调用流向：

```mermaid
flowchart LR
    subgraph MountDaemonBox["Mount Daemon 内部模块"]
        direction TB
        FuseFrontend["zulufs-fuse::vfs_ops (POSIX 接口)"]
        HandoffMgr["zulufs-fuse::handoff (优雅热交接)"]
        ShmAcceptor["zulufs-usrbio::session_daemon (会话建环与回收)"]
        ShmPoller["zulufs-usrbio::quarantine (无锁轮询与超时隔离)"]
        DentryCache["zulufs-client::router_cache (路由与负目录项缓存)"]
        DataPipeline["zulufs-client::reader & writer (对冲读 / 流水线写 / ChunkKV)"]

        FuseFrontend --> DentryCache
        FuseFrontend --> DataPipeline
        HandoffMgr -.-> FuseFrontend
        ShmAcceptor --> ShmPoller
        ShmPoller --> DentryCache
        ShmPoller --> DataPipeline
    end

    subgraph MetaBox["zulufs-meta 内部模块 (0 文件数据)"]
        direction TB
        PlacementMod["placement::chain_table_mgr (心跳与 Chain Table)"]
        NamespaceMod["namespace::fsm & dir_partition (哈希目录分区 / 零内联条带种子)"]
        LockOrphanMod["namespace::lock_orphan_graveyard (文件锁 / 孤儿表 / 两阶段坟场回收)"]
        CrossShardMod["namespace::m5_enterprise (跨分片协调 / 配额 / 回收站)"]
        SnapMod["raft_adaptor::log_store (openraft 日志与逻辑快照)"]

        PlacementMod --> SnapMod
        NamespaceMod --> LockOrphanMod
        NamespaceMod --> CrossShardMod
        NamespaceMod --> SnapMod
    end

    subgraph StorageBox["zulufs-storage 单核 Worker 内部模块"]
        direction TB
        RpcDisp["worker::dispatcher (Chain Epoch 校验与通道配额)"]
        CraqFsm["craq::replica_fsm & pipeline (Head 版本号自治与 2MB 接力)"]
        Tier0Mod["ephemeral::tier0_dram_ring (256位隔离键内存环与读租约)"]
        ChunkEngMod["engine::tiny_kv & slot_allocator (隔离 TinyKV + 256K/2M/64M 盘位 + 段头 4K CRC)"]
        MetaStoreMod["engine::meta_store & scrubber (64B 纯索引块表与后台巡检)"]

        RpcDisp --> CraqFsm
        RpcDisp --> Tier0Mod
        CraqFsm --> MetaStoreMod
        CraqFsm --> ChunkEngMod
        Tier0Mod --> ChunkEngMod
    end

    DataPipeline -.->|"控制 RPC"| NamespaceMod
    DataPipeline ==>|"RDMA 数据流"| RpcDisp
    PlacementMod -.->|"下发 Chain Epoch"| RpcDisp
```

---

### 4. 核心领域接口与 Trait 契约类图（Core Traits & State Structs）

```mermaid
classDiagram
    class KvEngine {
        <<trait>>
        +create_cf(name: Str, opts: CfOptions) Future~CfId~
        +drop_cf(cf: CfId) Future~Result~
        +truncate_cf(cf: CfId) Future~Result~
        +get(cf: CfId, key: Slice) Future~Option~SharedAlignedBytes~~
        +put(cf: CfId, key: Slice, val: Slice) Future~Result~
        +delete(cf: CfId, key: Slice) Future~Result~
        +rmw(cf: CfId, key: Slice, op: RmwOp, arg: Slice) Future~Result~
        +write_batch() Batch
        +commit_batch(batch: Batch, sync_wal: bool) Future~u64~
        +register_compaction_filter(cf: CfId, filter: KvCompactionFilter)
        +drive_maintenance_step(io_budget: u64) Future~MaintenanceProgress~
        +export_cfs_snapshot(cfs: SliceCfId) Stream~SnapshotRecord~
    }

    class KvWriteBatch {
        <<trait>>
        +put(cf: CfId, key: Slice, val: Slice)
        +delete(cf: CfId, key: Slice)
        +rmw(cf: CfId, key: Slice, op: RmwOp, arg: Slice)
        +put_dentry(dir_cf: CfId, parent: InodeId, hash16: u16, name: Slice, entry: DirEntry)
        +unlink_dentry(dir_cf: CfId, parent: InodeId, hash16: u16, name: Slice)
    }

    class DirIndexStore {
        <<trait>>
        +get_dentry(dir_cf: CfId, parent: InodeId, hash16: u16, name: Slice) Future~Option~DirEntry~~
        +list_dir(dir_cf: CfId, parent: InodeId, hash_range: RangeU16, cursor: u64, limit: usize) Future~DirPage~
    }

    class Transport {
        <<trait>>
        +connect(peer: EndpointAddr) Future~PeerChannel~
        +register_buffer_pool(pool: AlignedBufferPool) Result~MemoryHandle~
        +rma_write_to_remote(peer: PeerId, local: DmaSlice, remote: RemoteMrWindow) Future~Result~
        +rma_read_from_remote(peer: PeerId, local: DmaSliceMut, remote: RemoteMrWindow) Future~Result~
    }

    class ChunkEngine {
        +virtual_slices: Fixed16_AllocatorSlices_Per_StorageTarget
        +slot_allocators: ThreeTier_256K_2M_64M_With_4LayerDefense
        +ephemeral_ring_4k: AppendOnlyFifoSegments
        +warm_zero_pool: ProgressiveZeroWarmer
        +alloc_slots(len: u64) Result~SlotDescriptor~
        +promote_tier_in_place(old: TierDesc, delta_off: u32, delta: FixedBufSlice) Future~SlotDescriptor~
        +demote_64m_and_shadow_2m(slot: PhysicalSlotAddr, subblock_mask: u32) Result~ShadowExtentDesc~
        +write_subblock_fixed(slot: PhysicalSlotAddr, off: u32, buf: FixedBufSlice) Future~Result~
        +read_range_verified(slot: PhysicalSlotAddr, off: u32, len: u32, buf: FixedBufMut) Future~Result~
    }

    class LocalChunkMeta {
        +header_64b_fastpath: InlineSingleOr2Runs_And_Versions
        +optional_extent_runs_trailer: InlineVarRuns_UpTo32
        +chain_epoch: ChainEpoch
        +committed_version: ChunkVersion
        +truncate_seq: u32
        +dirty_shadow_desc: Option~SubblockShadowDesc~
        +subblock_valid_bitmap: u32
        +active_dma_pins: AtomicU32
    }

    class Tier0DramRing {
        +registered_arena: FixedDmaArena
        +hash_table: LockFreeRingIndex
        +put_ephemeral(key256: ChunkKvKey, data: FixedBufSlice, ttl_ms: u32) Result
        +acquire_dma_read_lease(key256: ChunkKvKey, lease_us: u64) Option~DmaSlice~
        +spill_warm_batch_to_nvme(engine: ChunkEngine, budget: usize) Future~usize~
    }

    KvEngine <|.. RocksDbEngine
    KvEngine <|.. MemoryEngine
    DirIndexStore <|.. RocksDbEngine
    DirIndexStore <|.. MemoryEngine
    Transport <|.. TcpTransport
    Transport <|.. RdmaTransport
    ChunkEngine --> LocalChunkMeta : "manages Physical Slots for"
    Tier0DramRing --> ChunkEngine : "spills warm blocks into"
```

---

### 5. 去内联纯元数据与存储节点三档（隔离 `TinyKV` + `ChunkEngine`）数据分流图

下图展示 `zulufs-meta` 保持 `0` 字节文件数据后，所有数据如何在存储节点按大小与持久性策略无冲突分流（既不挤爆 Meta，也避免多块 KV 尾块写放大）：

```mermaid
flowchart LR
    subgraph WriteEntry["五类典型写入数据 (100% 落入存储集群)"]
        SealedTiny["封口极小文件 (<= 64 KiB)"]
        SubMidFile["中小样本 (64 KiB - 2 MiB)"]
        StreamMid["中等与持续追加流 (2 MiB - 64 MiB)"]
        LargeCkpt["大权重与 Checkpoint (64 MiB 满块)"]
        HotKvCache["推理 KVCache (256位三段隔离键)"]
    end

    subgraph IsolatedKv["存储节点物理隔离 TinyKV"]
        TinyRec["独立 TinyKV 实例 (1.0x 紧凑存 + 4KB CRC 头, 零元数据池污染)"]
    end

    subgraph StorageTier0["存储节点内存层"]
        DramRing["Tier-0 DRAM 内存环 (0 闪存磨损直推)"]
    end

    subgraph UnifiedChunkEngine["存储节点 ChunkEngine (段头 16MiB 带外 4K CRC + 4层防碎片)"]
        direction TB
        C256K["256 KiB 子槽"]
        C2M["1..32 x 2 MiB 中间档盘位 (无拷贝追加串链)"]
        C64M["64 MiB 大文件档连续盘位"]
        Fifo4K["4 KiB 对齐 FIFO 溢写环形段 (专接 <2M 温冷 KVCache)"]
    end

    SealedTiny -->|"单写者封口直存"| TinyRec
    TinyRec -.->|"跨 64KB 追加时各副本本机原地升档"| C256K
    C256K -.->|"跨 256KB 追加时本机原地升档"| C2M
    SubMidFile -->|"直接绕过 KV (禁多块尾块混拼)"| C256K
    StreamMid -->|"逐块挂载 2MB 槽 (旧块 0 搬迁)"| C2M
    LargeCkpt -->|"一步分配连续满幅块"| C64M
    C64M -.->|"局部 pwrite 时 O(1) 拆档 + 2MB 子块级 Shadow Slot"| C2M
    HotKvCache -->|"优先驻留内存"| DramRing
    DramRing -.->|"< 2 MiB (如 40KB MLA) 合并顺序溢写"| Fifo4K
    DramRing -.->|"2 MiB / 64 MiB 温冷前缀溢写"| C2M & C64M
```

---

### 6. 五阶段里程碑研发路线图（`zulufs` M1–M5）

研发按 **16 周单主线五里程碑流水线** 推进，从底层单盘 `RocksDB` + 三档 `ChunkEngine` 自底向上逐层闭合验收：

```mermaid
flowchart LR
    subgraph ZulufsTrack["wayslog/zulufs 五阶段研发主线 (Issues #2 - #6)"]
        direction LR
        M1["M1 (W1-3) #2: 动态列族 RocksDB + 三档 ChunkEngine"]
        M2["M2 (W4-6) #3: TCP/RDMA 传输 + 单分片 openraft Meta"]
        M3["M3 (W7-9) #4: 加固 CRAQ 3副本链 + Checkpoint 流水线"]
        M4["M4 (W10-12) #5: USRBIO 共享内存环 + FUSE + Python SDK"]
        M5["M5 (W13-16) #6: Tier-0 内存环 ChunkKV + Multi-Raft 分裂 + CSI"]

        M1 --> M2 --> M3 --> M4 --> M5
    end
```
---

## 第二部分：11 模块（10 Rust Crates + `zulufs-py`）逐模块开发计划

本节按 **L0 $\to$ L4 依赖拓扑自底向上** 给出全部 11 个模块的子目录划分、核心数据结构/接口契约、跨平台 Feature 边界、红队防坑红线及验收测试标准。

---

### 模块 01：`crates/zulufs-common`（Layer 0 — 领域原语与零拷贝协议契约）

* **所属里程碑与关联决策**：`M1`（Issue `#2` 首要前置模块）；受 `ADR-0001`–`ADR-0014` 及 `CONTEXT.md` 约束。
* **模块职责**：定义全系统共享的强类型标识符（含原籍编码 `InodeId`、单盘 `TargetId` 与 `256-bit` `ChunkKvKey`）、零内联 `InodeAttr`（含引用 `AllocView` 的 `16 B` `Stripe Seed`、`has_stripe_overrides`、`data_generation`、`truncate_seq` / `pending_zero_offset`、写预留水位 `ChunkAllocMap` 与 `Durability Policy`）、`Chain Table`（跨物理机 `Storage Target` 三元组 + 五态状态 + 余量加权 `AllocView`）、`Target Lease` 与 `ClientSessionLease` 时间锚点、源头端到端 `4 KiB` `CRC32C` 帧尾（每 `2 MiB` 子块 `2 KiB`）、零拷贝网络帧头（`#[repr(C)]`）以及 `1-Byte` 版本化紧凑二进制编解码器（`COMPACT_CODEC_VERSION_V1 = 0x01`，[`ADR-0014`](file:///Users/xuesong.zhao/repo/rust/zulufs/docs/adr/0014-versioned-compact-binary-codec-and-linux-jemallocator.md)）。**零系统 FFI、零异步运行时绑定**。
* **内部子模块规划（`crates/zulufs-common/src/`）**：
  ```text
  src/
  ├── lib.rs
  ├── ids.rs          # InodeId([16b HomeShardId | 48b LocalSeq]), TargetId, CfId, ChunkId, ChunkVersion(ChainEpoch, SliceSeqU64), ChunkKvKey(256b)
  ├── inode.rs        # InodeAttr (0B内联, 含 16B StripeSeed{alloc_view_id,..}, data_generation, truncate_seq, 预留水位 Dense|Sparse), DurabilityPolicy
  ├── topology.rs     # ChainTable (终身虚拟 ChainId -> 跨机三元组 + 五态/TailLearner) + 按 ID 懒加载不可变 AllocView, DirectoryPartitionRange
  ├── protocol.rs     # WireFrameHeader (CRC32C + RequestId + ChainEpoch + prev_chunk_v + OpCode), RmaWindowDesc { rkey, iova, len }, SubblockCrcTrailer & EdgeCrc32c
  ├── rpc_types.rs    # Wire RPC 请求/响应结构与 WireRpcError (含 RpcOpCode 与 512x u32 CRC32C 向量)
  ├── codec.rs        # [ADR-0014] 1-Byte 版本化紧凑二进制 serde 编解码器 (0x01, 定长 LE u32 CRC32C + LEB128/ZigZag + bytes_vec/opt_bytes)
  ├── checksum.rs     # 硬件加速源头端到端 4 KiB CRC32C 向量生成/核验 (crc32fast)、TinyKV 320B 64B对齐校验头与软状态整块 xxh3_64 防 NaN 摘要
  └── error.rs        # ZulufsError (含 StaleChainEpoch, ChunkRedirectedRefreshMeta, StaleDirPartitionEpoch, TargetLeaseExpired 等)
  ```
* **关键设计红线（Red-Team Guardrails）**：
  1. `InodeId(u64)` 高 16 位固定编码出生 `HomeShardId`（M1/M2 单分片填 `0`），确保 M5 多分片扩展与 `Directory Partition` 哈希分裂无需修改磁盘格式或迁移 Inode（`ADR-0008`）。
  2. `ChainEpoch(pub u64)` 内嵌于所有数据面读写请求头 `WireFrameHeader` 中，使存储节点在首字节帧头即可完成隔离校验（`ADR-0003`）。
  3. 严禁在 `InodeAttr` 中夹带普通文件数据载荷（`0 Bytes` 内联，仅 `FileType::Symlink` 保存目标路径字符串，`ADR-0002`）。
* **验收测试（Verification Gate）**：
  * `proptest` 属性测试覆盖所有 Wire Header / `InodeAttr` / `ChunkKvKey` / `ChainTable` 编解码往返零分配与字节对齐（`align_of` / `size_of` 静态断言）；`4 KiB` 块 `CRC32C` 翻转任意单比特 100% 检出。

---

### 模块 02：`crates/zulufs-kv`（Layer 1 — 单盘多列族 `RocksDB` 全异步存储层）

* **所属里程碑与关联决策**：`M1`（Issue `#2` 落地全异步共享 `KvWriteBatch` Trait、`MemoryEngine`、`RocksDbEngine` 及契约测试集）$\to$ `M5`（Issue `#6` 动态 Compaction `RateLimiter` 与大规模快照直挂精调）；受 [`ADR-0001`](file:///Users/xuesong.zhao/repo/rust/zulufs/docs/adr/0001-embedded-multi-raft-over-dual-layer-kv-socket.md)、[`ADR-0008`](file:///Users/xuesong.zhao/repo/rust/zulufs/docs/adr/0008-home-shard-inode-ids-and-hash-range-directory-partitions.md)、[`ADR-0009`](file:///Users/xuesong.zhao/repo/rust/zulufs/docs/adr/0009-two-stage-graveyard-reclamation-and-sparse-chunk-bitmaps.md) 约束。
* **模块职责**：向上暴露支持**原生动态列族（`ColumnFamily` / `CfId`）**且严禁无界全表扫描的 **L1 `KvEngine`**（`create_cf`/`drop_cf`/`truncate_cf`、全 `async` 返回 `Send` Future 的点操作、`MergeOperator` `rmw`、惰性 `KvCompactionFilter`、动态限流维护与按列族集 `export_cfs_snapshot`）与 **L2 `DirIndexStore`**（按 `dir_cf` 隔离的 `xxh3` 16-bit 哈希区间目录查询、`63-bit` 游标 `list_dir`），两者共享同一个跨列族原子 **`KvWriteBatch`**。
* **内部子模块规划（`crates/zulufs-kv/src/`）**：
  ```text
  src/
  ├── lib.rs
  ├── traits.rs           # CfId, CfOptions, KvEngine (动态列族 + Send futures), Unified KvWriteBatch (跨 CF 原子写), DirIndexStore
  ├── snapshot.rs         # ZulufsLogicalSnapshot (按指定 &[CfId] 流式有序键值 + Zstd + CRC32C 快照导入导出器)
  ├── memory.rs           # MemoryEngine (动态列族 DashMap + BTreeMap 哈希区间目录模拟, 供毫秒级单测与确定性混沌仿真)
  ├── rocksdb_engine/     # [生产权威引擎]
  │   ├── mod.rs          # MultiThreaded 动态 CF 管理 (共享 WAL + WriteBufferManager + max_total_wal_size + 每盘独立有界 SST 读池 + 动态 RateLimiter)
  │   ├── merge_ops.rs    # 位图专属幂等 MergeOperator + PartialMergeMulti (专用于 SliceSegMeta 与 PurgedInodeBitmap, 单段满 4096 次自动 Put 底表截断; 点查记录走全值 Put)
  │   └── sst_ingest.rs   # 接收指定列族有序快照流直接构造 SstFileWriter + IngestExternalFile 秒级直挂
  └── contract_tests.rs   # 统一契约测试套件 (覆盖动态列族创建/O(1)清空/单组快照隔离等，MemoryEngine 与 RocksDbEngine 100% 通过)
  ```
* **关键设计红线（Red-Team Guardrails）**：
  1. **严禁同步冷读阻塞绑核 Reactor、严禁点查热记录滥用 `Merge` 丧失 `MemTable` 短路**：`RocksDbEngine::get` 命中 `MemTable`/`BlockCache`（`ReadTier::kBlockCacheTier`）时同步直返 `Poll::Ready` 零协程让出，冷 SST 未命中卸载至每盘专属性有界读池（禁用全局 `spawn_blocking`）并在醒来加 `active_dma_pins` 前复核块变更世代；`LocalChunkMeta`/`InodeAttr` 一律全值 `Put` 保 `MemTable` 零 SST 短路，L1 与 L2 目录变更在同一 `RocksDB` `WriteBatch` 内单次组提交落盘。
  2. **物理列族隔离 `tiny_kv` 防元数据驱逐（`ADR-0002`）**：存储节点上的 `tiny_kv`（`<= 64 KiB` 封口小文件）必须与 `chunk_meta` 划分为独立 Column Family 并隔离高优缓存池（`HighPriPoolRatio`），杜绝小文件载荷将 `64B` 块索引挤出内存。
  3. **`CompactionFilter` 严禁抢在存储盘位释放前丢键（`ADR-0009`）**：`g{gid}_state`（`ChunkStripe` 子表）的 `CompactionFilter` 仅消费已完成两阶段存储盘位释放并持久化在 Raft 中的 `PurgedInodeBitmap`。
* **验收测试（Verification Gate）**：
  * `contract_tests` 覆盖并发原子 `rmw`、L1+L2 混合 `commit_batch` 断电恢复原子性、`list_dir` 按 16-bit 哈希区间并发增删与对半分裂零漏读、`PurgedInodeBitmap` `CompactionFilter` 清理，以及单组列族 `SstFileWriter` / `IngestExternalFile` 快照恢复校验。

---

### 模块 03：`crates/zulufs-io`（Layer 1 — 绑核无锁 Reactor 与多通道对齐内存池）

* **所属里程碑与关联决策**：`M1`（Issue `#2` 落地 `AlignedBufferPool` 与本地文件 `io_uring` / fallback 读写）$\to$ `M2/M3`（Issue `#3/#4` 扩展自适应混合轮询器与 `Hop-1/2/3` 虚拟通道配额）；受 `ADR-0002`、`ADR-0003` 约束。
* **模块职责**：管理 NUMA 感知的 4KiB/2MiB 页对齐固定 DMA 缓冲池（同时供 `io_uring` `FixedBuffers` 与 `RDMA` `ibv_mr` 共享注册），提供 Thread-per-Core 异步文件读写驱动与忙闲自适应混合轮询器（`AdaptiveHybridPoller`）。
* **内部子模块规划（`crates/zulufs-io/src/`）**：
  ```text
  src/
  ├── lib.rs
  ├── buffer_pool.rs      # AlignedBufferPool (64MiB 超区注册绕过 io_uring iovec 上限 + 核内 16K/64K/256K/2M 四档位图微切分) + HopChannel { ClientHop1, ChainHop2, TailHop3, ReadStaging, AdminBg }
  ├── core_affinity.rs    # NUMA 拓扑探测、CPU 绑核与每核 Thread-Local 资源上下文
  ├── poller.rs           # AdaptiveHybridPoller (活跃期 0-syscall 轮询; 空闲 >50us 切事件休眠, 空载 CPU <1%)
  ├── sys_linux_uring.rs  # #[cfg(target_os = "linux")] io_uring O_DIRECT + FixedBuffers + FixedFiles 驱动
  └── sys_portable.rs     # #[cfg(not(target_os = "linux"))] pread/pwrite 异步适配后端 (保障 macOS 开发闭环)
  ```
* **关键设计红线（Red-Team Guardrails）**：
  1. **防循环死锁虚拟通道隔离与小读零浪费切分（`#D058` / `ADR-0003`）**：按 `64 MiB` 大页超区注册（`16 GiB` 仅 `256` 个 `io_uring` `iovec` + `1` 个 `ibv_mr`），核内按需将有硬上限的 `ReadStaging` `2 MiB` 页二级切分为 `16 KiB / 64 KiB / 256 KiB` 微槽消除小随机读内存放大，且严禁小读侵占 `Hop-1 / Hop-2 / Hop-3` 写链保底页，彻底根除全对称 Checkpoint 突发写或 PFC 拥塞下的缓冲死锁。
  2. **零跨核锁**：每个绑核 Worker 拥有本地 Slab Free-List，仅当跨核归还（极少发生）时走无锁 Treiber Stack / MPSC 归还槽。
* **验收测试（Verification Gate）**：
  * 压力注入测试：并发模拟 `4x` 超额 `Hop-1` 请求打满缓冲池时，`Hop-2` 与 `Hop-3` 分配请求 100% 零饥饿成功返回；空载休眠测试验证 60 秒静默期单核 CPU `< 1%`。

---

### 模块 04：`crates/zulufs-transport`（Layer 2 — 双模网络传输与自动降级栈）

* **所属里程碑与关联决策**：`M2`（Issue `#3` 落地 `TcpTransport`、`RdmaTransport` 与 `<500 ms` 自动降级）$\to$ `M3`（Issue `#4` 完善连接池优先级与 QP 错误排空回调）；受 `ADR-0003`、`ADR-0004` 约束。
* **模块职责**：统一封装控制面小报文双边 RPC 与数据面大块（`>= 64 KiB`）单边 RMA（`rma_write_to_remote` / `rma_read_from_remote`）。在 Linux RDMA 环境基于 `rdma-mummy-sys` 驱动硬件零拷贝单边传输，在本地开发/CI 或 RoCEv2 QP 异常时透明切换至 `TcpTransport`。
* **内部子模块规划（`crates/zulufs-transport/src/`）**：
  ```text
  src/
  ├── lib.rs
  ├── traits.rs           # Transport, PeerChannel, RemoteMrWindow, QpDrainFenceToken
  ├── rpc_mux.rs          # 多路复用 RequestId 分发、超时计时器、ChainEpoch 快速拦截器
  ├── tcp/
  │   └── mod.rs          # TcpTransport (基于 Framed TCP 模拟 Control RPC + 流式模拟 RMA Read/Write)
  ├── rdma/               # #[cfg(all(target_os = "linux", feature = "rdma"))]
  │   ├── context.rs      # ibv_context / Protection Domain (PD) / AlignedBufferPool 一次性 ibv_reg_mr
  │   ├── qp_pool.rs      # RC Queue Pair 生命周期、CQ 轮询钩子、IBV_QPS_ERR 硬件排空栅栏通知
  │   └── one_sided.rs    # 服务端主动 IBV_WR_RDMA_WRITE (读推数) 与 IBV_WR_RDMA_READ (写拉数)
  └── failover.rs         # 心跳探测 + RC 超时熔断器 (<500ms 切 TcpTransport 保活 + 后台异步重建 QP)
  ```
* **关键设计红线（Red-Team Guardrails）**：
  1. **服务端永远不暴露内部缓冲池 `rkey` 给客户端（`ADR-0004`）**：`RemoteMrWindow` 仅由客户端针对当前请求所属的 `USRBIO Session` Slab（或链内上游存储节点针对当前转发子块）签发，服务端单向执行 `RDMA_WRITE` / `RDMA_READ`。
  2. **QP 硬件排空栅栏信号（配合 `Quarantine Queue`，`#D016`）**：当某条 RC QP 因超时触发断链切换时，`qp_pool` 必须先将该 QP 置入 `IBV_QPS_ERR` / `IBV_QPS_RESET` 并收割完所有残留 WC（Flush Error Completions），才触发 `QpDrainFenceToken` 通知上层允许释放 `Quarantine Queue` 中的隔离 Slab。
* **验收测试（Verification Gate）**：
  * macOS/Linux 下 `TcpTransport` 100% 模拟单边 RMA 读写语义；Linux 双机 RDMA 压测 `1 MiB` 单边传输达线速 `>= 90%`；故障注入强断 QP 后 `< 500 ms` 无损切至 TCP 且零在途请求丢失。

---

### 模块 05：`crates/zulufs-usrbio`（Layer 2 — 会话隔离 `/dev/shm` 零拷贝通道与隔离队列）

* **所属里程碑与关联决策**：`M4`（Issue `#5` 核心交付物）；受 [`ADR-0004`](file:///Users/xuesong.zhao/repo/rust/zulufs/docs/adr/0004-session-isolated-shm-usrbio-and-server-initiated-rdma.md) 约束。
* **模块职责**：实现客户端进程组（`PyTorch DataLoader` 多进程、`ChunkKvClient`）与本机 `Mount Daemon` 之间的无系统调用共享内存提交/完成环（`ior_sq` / `ior_cq`）及预注册载荷区（`iov_arena`），管理会话生命周期与超时 DMA 冷却隔离（`Quarantine Queue`）。
* **内部子模块规划（`crates/zulufs-usrbio/src/`）**：
  ```text
  src/
  ├── lib.rs
  ├── ring_abi.rs         # #[repr(C, align(64))] Cacheline 对齐提交描述符 SqEntry、完成描述符 CqEntry
  ├── session_client.rs   # 业务进程侧 SDK：UNIX Socket 握手建环、mmap 映射、fork 安全的无锁 MPSC 入队器
  ├── session_daemon.rs   # Mount Daemon 侧：每会话独立 USRBIO Session、EPOLLHUP 崩溃侦测与泄漏 Slab 精准回收
  ├── slab_lease.rs       # 带 (SessionId, GenerationU32) 的读写分区水位背压 Slab 分配器
  └── quarantine.rs       # Quarantine Queue：持有超时 Slab 直至收到 Transport 层 QpDrainFenceToken 后解封复用
  ```
* **关键设计红线（Red-Team Guardrails）**：
  1. **严禁全局无主共享环，且支持预热期 `shm_fd` 零停顿预注册与切流过户（`#D015` / `ADR-0004` / `ADR-0007`）**：每个容器或业务进程组独占独立的 `/dev/shm/zulufs_sess_<uuid>` 文件（`0600` 权限隔离多租户）并与 UNIX Socket 绑定；Worker 被 `SIGKILL`/OOMKill 时守护进程凭 `EPOLLHUP` 立即回收泄漏 Slab；计划内 `Start-Before-Drain` 热升级时，旧进程在预热期通过 `SCM_RIGHTS` 将活跃 `shm_fd` 提前同步给待命新进程后台完成数 GiB `ibv_reg_mr`，切流期排空后将 `session_sock_fd` + 环游标一次性无感过户（仅将 `RING_FLAG_DAEMON_UPGRADING` 作为建连半途客户端重试兜底），保障上百个 PyTorch 子进程全程零断连、零报错。
  2. **杜绝远端滞留 DMA 写坏新张量（`#D016`）**：任何发生 RPC 超时的读请求 Slab 必须移入 `Quarantine Queue`，在关联远端 QP 完成硬件错误重置排空前绝不重分配。
  3. **水位背压防死锁**：在 `slab_lease` 中独立划分读 Slab 池与写 Slab 池，满载时在客户端入队侧平滑退避等待，严禁在热路径动态调用 `ibv_reg_mr`。
* **验收测试（Verification Gate）**：
  * 混沌进程强杀测试：启动 16 个子进程并发高频提交随机读，每隔 `200 ms` 随机 `kill -9` 子进程并拉起新进程，连续运行 5 分钟验证 **0 环死锁、0 Slab 永久泄漏、0 跨请求内存污染**。

---

### 模块 06：`crates/zulufs-storage`（Layer 3 — 隔离 `TinyKV` + 三档 `ChunkEngine`、加固 CRAQ 与 `Tier-0 DRAM Ring`）

* **所属里程碑与关联决策**：
  * `M1`（Issue `#2`）：单盘独立 `Storage Target`（单盘 `1` 个 `RocksDB` 实例内分 `chunk_meta`、`tiny_kv` 与启动期 `< 2 ms` `O(1)` `truncate_cf` 清零的 `ephemeral_meta` 隔离列族 + 盘内固定 `V=16` 个虚拟分配分片 `M:1` 映射绑核线程并校验冷 SST `.await` 块变更世代）、双层满盘护栏（盘级预留 `max(8 GiB, 5% 盘容量)` XFS 净空保 `RocksDB` 永不熔断 + 每分片保留 `max(1 GiB = 16×64 MiB, 1% 分片容量)` 内部 CoW 周转槽）、段头带外 `4 KiB` `CRC32C` 三档预写零 `ChunkEngine`（`256K / 1..32×2M / 64M` + 活跃段零 `PUNCH_HOLE` 读写掩码隔离 + 本机读旧槽拼接 `Shadow Slot` + `tiny_kv` 首写 `v=1` 封口、`v>=2` 即升 `256K` 盘位 + 4 层防碎片 + 带整块 `xxh3_64` 防 `NaN` 摘要的 `4 KiB` FIFO 溢写环）+ 同 `WriteBatch` 幂等 `12 B` `MergeOperator` `SliceSegMeta`（每 `4,096` 次变更自动 `Put` 全量底表截断，`< 15 ms` 重启恢复）与全值 `Put` `64 B` 快路径头 `ChunkMetaStore`（配在途 `ActiveDirtyChunkTable`）；
  * `M3`（Issue `#4`）：`Chain Epoch` + **`1.5 s` 发送锚定因果 `Target Lease`** 隔离 3 副本 `CRAQ Chain` 状态机（`Head` 先锁 `32-bit` `in_flight_subblock_mask`、待 `RDMA_READ` 拉完客户端数据验完 `CRC32C` 后签发单调 `(ChainEpoch, SliceSeq)` 并附带 `prev_chunk_v`，由 `Tail` 按单块 `prev_chunk_v == committed_version` 严格按序合并收口 `CommitClean` 根除乱序版本号倒挂；源头端到端 `4 KiB` `CRC32C` + 非对齐 `edge_crc32c` 3 跳内存校验直刷段头与读坏块切副本自愈、切链 `< 1 ms` 升序 `PendingDirty` 缝合握手、持久化 `16,384` 条 `ChainMutationLog` 环形日志、`4a` 链外 `ProbationCatchUp` $\to$ `4b` `< 1 s` `TailSyncing` `Tail Learner`、3 坏 2 `ReadOnlyDegraded` 新链 `Head` RDMA 补齐与旧盘 `RedirectedTombstone`）、`2 MiB` `Pipeline Sub-block` 接力、`Background Scrubber`；
  * `M5`（Issue `#6`）：`256-bit` 隔离键 `Tier-0 DRAM Ring`（软状态段位图纯内存维护零 WAL + 整块 `xxh3_64` 溢写读回防 `NaN` 校验，损坏自动转 `CacheMiss` / `EIO`）+ CQE 完成事件精确引用计数 `DMA Read Lease`（`active_dma_pins`）软状态 `Chunk KV` 服务端引擎与 `RocksDB` 动态 Compaction 限流调优。
  * 受 [`ADR-0002`](file:///Users/xuesong.zhao/repo/rust/zulufs/docs/adr/0002-unified-power-of-two-chunk-engine-and-inline-small-files.md)、[`ADR-0003`](file:///Users/xuesong.zhao/repo/rust/zulufs/docs/adr/0003-epoch-fenced-craq-replication-with-subblock-pipelining.md)、[`ADR-0005`](file:///Users/xuesong.zhao/repo/rust/zulufs/docs/adr/0005-tier0-dram-ring-and-ephemeral-chunk-kv-for-kvcache.md)、[`ADR-0010`](file:///Users/xuesong.zhao/repo/rust/zulufs/docs/adr/0010-per-drive-storage-targets-and-virtual-allocator-slices.md)、[`ADR-0012`](file:///Users/xuesong.zhao/repo/rust/zulufs/docs/adr/0012-five-state-target-fault-isolation-and-flap-dampening.md) 约束。
* **模块职责**：按单盘 `Storage Target` 隔离故障域并按虚拟分片 `M:1` 绑核运行无锁数据面，管理本地隔离 `TinyKV` 与三档物理槽位、`64B` 快路径块索引与环形变更日志、五态加固 CRAQ 链式复制与无风暴自愈、静默坏块后台巡检以及推理热前缀内存环形池。
* **内部子模块规划（`crates/zulufs-storage/src/`）**：
  ```text
  src/
  ├── lib.rs
  ├── engine/                 # [M1 交付] 单盘 Storage Target (V=16 虚拟分片) + 物理隔离 TinyKV + 三档块引擎
  │   ├── segment.rs          # 每虚拟分片按需 16 GiB 分段容器 + 段头部固定 16 MiB 带外 4 KiB CRC32C 校验表 (0.1% 开销)
  │   ├── tiny_kv_store.rs    # 物理隔离 TinyKV (<=64 KiB 封口文件 + 320B 4K CRC 头 + 本机原地跨档升档保留旧版无锁可读)
  │   ├── slot_allocator.rs   # 256K 子槽 + 1..32x2M 中间档串链 + 64M 大档 (4 层防碎片 + 2M 子块级局部 Shadow Slot + 4K KVCache 溢写环)
  │   ├── zero_warmer.rs      # 后台空闲期渐进物理写零预热池 (彻底规避 fallocate 未初始化盘区 XFS_ILOCK_EXCL 阻塞)
  │   └── meta_store.rs       # ChunkMetaStore (64B 快路径头+同键值按需 Extent Run 尾表 + 16K 环形 ChainMutationLog + PendingDirtySet)
  ├── craq/                   # [M3 交付] 强一致链式复制与加固自愈状态机
  │   ├── replica_fsm.rs      # ChainEpoch + 1.5s 因果 TargetLease 二次验租、Head 版本号自治、2M 局部 Shadow Slot、RedirectedTombstone
  │   ├── pipeline.rs         # 2 MiB Pipeline Sub-block 边拉取 (RDMA_READ)、边落盘 (WriteFixed)、边接力 + 新链 Head 跨链 RDMA 补齐
  │   ├── version_arbiter.rs  # Dirty 读命中时的 50us 微批合并 QueryCommittedVersion 及无本地提交版时向 Tail 回退拉数
  │   └── chain_healing.rs    # 切链 <1ms PendingDirty 缝合握手 + 4a 链外拉增量/6MB 纯键摘要对账 -> 4b <1s TailLearner 收口
  ├── scrubber.rs             # [M3 交付] L3 最低优静默位翻转巡检器 (统一巡检段头 4K CRC 表与 TinyKV 校验头并自愈)
  ├── ephemeral/              # [M5 交付] 软状态 KVCache 极速内存+闪存层
  │   ├── tier0_dram_ring.rs  # 256-bit 隔离键预注册 DDR5 内存环 (0% NAND 磨损 + <2M 刷 4K FIFO 环 / >=2M 刷盘位)
  │   └── dma_lease.rs        # 基于本核网卡 CQE / QP 错误排空回调的精确引用计数 DMA Read Lease (active_dma_pins)
  └── worker.rs               # M:1 独占虚拟分片主循环：驱动 AdaptiveHybridPoller、进展票据心跳、QD 归一化延迟采样与步进维护
  ```
* **关键设计红线（Red-Team Guardrails）**：
  1. **严禁仅用 `fallocate(0)` 充当预分配，严禁多块文件 KV 尾块混拼（`ADR-0002`）**：`> 64 KiB` 文件直接进入 `ChunkEngine` 预写零盘位，彻底规避流式追加 `4x–5x` KV 写放大；共享 `64M/2M` 池强制执行 4 层防碎片（满载度优先装箱、持久/软状态段隔离、`32×2M` 散聚回退、`popcount <= 3` 空闲疏散）。
  2. **先持久化 `Dirty(v)` 再回传 `WriteAck`（`#D053` / `ADR-0003`）**：`Head` 与 `Mid` 必须在本地数据（或新版本 `tiny_kv(chunk_id, v)`）与 `LocalChunkMeta(Dirty)` 均持久化落盘后才向上游回复 `WriteAck`，旧版 `v-1` 仅在 `CommitClean(v)` 且 `active_dma_pins == 0` 后回收。
  3. **在途单边 DMA 防覆写（`#D074` / `ADR-0005`）**：盘位回收、`Tier-0 DRAM Ring` 推进及 `tiny_kv` 中转 `AlignedBufferPool` 槽位释放均严禁回收存在活跃网卡 DMA（`active_dma_pins > 0`）的物理内存或盘块。
* **验收测试（Verification Gate）**：
  * `M1`：Linux 单盘 `ChunkEngine` 带 `4 KiB` 带外 `CRC32C` 校验的 `4 KiB` 随机读 IOPS 与 `1 MiB` 顺序写带宽达到裸盘 `fio` 的 **`>= 90%`**，且随机删除 `90%` `2 MiB` 块后 `64 MiB` 大块分配（含散聚回退与后台疏散）`100%` 零失败。
  * `M3`：确定性混沌测试（在 `2 MiB` 子块传输中途随机杀 `Head`/`Mid`/`Tail` 或注入陈旧 `Chain Epoch` 孤岛节点）达成 **100% 线性化读（零撕裂、零陈旧读、零已确认写丢失）**。

---

### 模块 07：`crates/zulufs-meta`（Layer 3 — 零内联嵌入式 Multi-Raft 共识与哈希分区元数据状态机）

* **所属里程碑与关联决策**：
  * `M2`（Issue `#3`）：`Placement Group`（单盘 `Storage Target` `2.5 s` 非重叠 `Target Lease`、`boot_instance_id` 闪崩检测、终身虚拟 `ChainId` `Chain Table` 与门控签发按需永久缓存的余量加权 `AllocView`、扩容与退役机器“换盘不删虚拟链”的 `Tail Learner` 副本置换底座）+ 单分片 `Namespace Group`（每组 `g{gid}_{raft,state,dir}` 动态列族、**`0 Bytes` 文件数据内联**、`InodeAttr` 内嵌 `16 B` `Stripe Seed`、`ChunkStripe` 仅存改道例外、指数写预留水位与死机 `Graveyard` `FreeChunkIfExists` 清残块、`fsync` `CommitWriteBarrier(min_size)`、写打开/封口双推 `data_generation` 且写期禁 `L1` 缓存、**节点级非重叠 `ClientSessionLease`（`1 s` 心跳顺风车报 `reported_size`，`2.5 s < 3.5 s` 统管打开写句柄/跨机只读 `< 2 ms` `FlushWriteBuffer`/多写者缓冲降级/`Inode Lock`/`Orphan Inode`）**、`Directory Partition` `xxh3` 哈希区间底座、`symlink`/`link`、**全场景 `O(1)` `truncate_seq + pending_zero_offset` 免打洞单 `4K` 扇区覆零异步清尾**、两阶段 `Graveyard Inode` 与 `DeferredChunkReclaimQueue` 回收器）；
  * `M3`（Issue `#4`）：`Placement Group` 完整五态故障隔离与防震荡状态机（`Perseus` 队列归一化慢盘检测、`Panorama` 跨机架见证责任反转、`RFC 7196` 半衰期惩罚与同机架抖动豁免、`< 2` 副本残链抢占、`4a` 链外追赶 $\to$ `4b` `Tail Learner` 转正、单次 `< 70%` 成本门控重建回切）；
  * `M5`（Issue `#6`）：多 `Namespace Group` 水平扩展、单大目录窄区间冻结对半分裂（递增 `DirPartitionEpoch`、`local_dentry_count` 求和保 `ls` 精确）、**跨分片 `unlink` 持久化 `CrossShardOutbox` 发件箱异步幂等扣 `nlink`**、有序双阶段 `RenameIntent` 跨分片 `rename/link`（含祖先防环）、**已分裂目录（`K > 1`）`rmdir` `FreezeEmptyPartition` 全分区冻空保护**、目录硬配额、延迟回收站（`--trash-hours`）与分布式孤儿块对账 GC。
  * 受 [`ADR-0001`](file:///Users/xuesong.zhao/repo/rust/zulufs/docs/adr/0001-embedded-multi-raft-over-dual-layer-kv-socket.md)、[`ADR-0002`](file:///Users/xuesong.zhao/repo/rust/zulufs/docs/adr/0002-unified-power-of-two-chunk-engine-and-inline-small-files.md)、[`ADR-0006`](file:///Users/xuesong.zhao/repo/rust/zulufs/docs/adr/0006-raft-persisted-advisory-locks-and-orphan-inodes-without-byte-range-write-locks.md)、[`ADR-0008`](file:///Users/xuesong.zhao/repo/rust/zulufs/docs/adr/0008-home-shard-inode-ids-and-hash-range-directory-partitions.md)–[`ADR-0013`](file:///Users/xuesong.zhao/repo/rust/zulufs/docs/adr/0013-cross-shard-metadata-outbox-sagas-and-partition-handoffs.md) 约束。
* **模块职责**：基于 `openraft` 与 `zulufs-kv` 提供零外部数据库依赖、零用户文件数据膨胀的强一致拓扑故障治理与 POSIX 文件系统命名空间服务。
* **内部子模块规划（`crates/zulufs-meta/src/`）**：
  ```text
  src/
  ├── lib.rs
  ├── raft_adaptor/           # openraft RaftLogStorage & RaftStateMachine 对接 zulufs-kv g{gid}_raft 列族
  │   ├── log_store.rs        # 组提交批次持久化 Raft 日志与 Vote
  │   └── snapshot_io.rs      # 基于 KvEngine::export/import_logical_snapshot 的非阻塞快照传输
  ├── placement/              # [M2 基础 + M3 五态加固] 集群拓扑与故障防震荡权威 Placement Group
  │   ├── node_registry.rs    # 单盘 StorageTarget 2.5s 非重叠租约、boot_instance_id、QD归一化慢盘与跨机架见证、RFC7196 惩罚分
  │   └── chain_table_mgr.rs  # 跨物理机 ChainTable 编排、4a->4b TailLearner 状态流转、3坏2 ReadOnlyDegraded 与单次回切裁决
  └── namespace/              # [M2 基础 + M5 扩展] 命名空间分区 Namespace Group
      ├── fsm.rs              # Apply 状态机：mkdir/create/lookup/getattr/unlink/rename/symlink/readlink/link + 双推 data_generation
      ├── dir_partition.rs    # xxh3 16-bit 哈希区间 Directory Partition 路由、预分片 Policy 与窄区间冻结对半分裂
      ├── stripe_alloc.rs     # 16B StripeSeed 签发、指数窗口写预留水位、ENOSPC/ReadOnlyDegraded 稀疏改道与单写者缓冲降级
      ├── lock_and_orphan.rs  # g{gid}_state (LockAndOrphan)：ClientSessionLease、持久化 Inode Lock 与 Orphan Inode 表
      ├── graveyard_gc.rs     # [ADR-0009/0011/0012] 两阶段 Graveyard + DeferredChunkReclaimQueue 盘位释放 -> PurgedInodeBitmap
      └── m5_enterprise.rs    # [M5/ADR-0013] CrossShardOutbox 幂等发件箱 unlink、有序 RenameIntent 跨分片 rename、配额与 Trash
  ```
* **关键设计红线（Red-Team Guardrails）**：
  1. **`zulufs-meta` 零文件数据且不签发块写版本号（`ADR-0002`, `ADR-0003`）**：所有大小文件数据 100% 落 `zulufs-storage`，写块版本号由存储链 `Head` 自治签发，`Placement Group` 绝不介入逐文件块分配热路径。
  2. **切主不丢锁、先放存储盘位再消 KV 键（`ADR-0006`, `ADR-0009`）**：`flock`、`Orphan Inode`、`Graveyard Inode` 与 `PurgedInodeBitmap` 全部纳入 Raft 状态机持久化，严禁在存储节点确认释放盘位前由 `CompactionFilter` 静默丢弃 `ChunkStripe`。
  3. **显式边界诊断**：当客户端尝试非共享内存兼容的跨节点可写 `mmap` 或重叠字节范围 `fcntl(F_SETLK)` 时，返回明确错误码与日志指引，绝不静默伪造本地假锁导致数据静默损坏。
* **验收测试（Verification Gate）**：
  * `M2`：热路径单跳 `lookup`/`getattr` 中位延迟 `< 300 µs`；在活跃持有 `flock`、Open-Unlinked 与 `Graveyard Inode` 回收期间强杀 Raft Leader，新 Leader 接管后锁互斥 `100%` 保持、存储节点物理盘位与 KV 残键 `100%` 零泄漏回收。

---

### 模块 08：`crates/zulufs-client`（Layer 3 — 节点共享客户端路由、对冲读与突发写内核）

* **所属里程碑与关联决策**：`M2`（基础读写闭环）$\to$ `M3`（Issue `#4` Hedged `Read-Any` 与 Checkpoint 批量流水线）$\to$ `M4`（Issue `#5` `Negative Dentry`、修改流水号 `L1` 缓存与双平面协同）$\to$ `M5`（Issue `#6` `256-bit` `ChunkKvClient` `K=2..3` 热前缀路由）；受 `ADR-0003`、`ADR-0004`、`ADR-0005`、`ADR-0008` 约束。
* **模块职责**：作为节点级共享 `Mount Daemon` 的异步核心引擎，统一支撑上方 `zulufs-fuse` 与多容器 `zulufs-usrbio` 会话，管理目录哈希分区路由缓存、单写者聚合缓冲/多写者直通降级、副本延迟感知选路、双缓冲写流水线以及 `256-bit` 隔离键 `Chunk KV` 客户端。
* **内部子模块规划（`crates/zulufs-client/src/`）**：
  ```text
  src/
  ├── lib.rs
  ├── router_cache.rs     # ChainTable 轻量缓存 + 按 ID 懒加载永久缓存 AllocView、DirectoryPartition 区间缓存、16B StripeSeed 改道刷新与 Negative Dentry
  ├── coherence.rs        # 同机 USRBIO <-> FUSE 跨平面同步失效总线 + 跨机只读 FlushWriteBuffer / 多写者 RevokeWriteBuffer 回调
  ├── hedged_reader.rs    # CRAQ Read-Any EWMA 延迟选路 (排除 TailLearner/DegradedSlow) + 动态 P99 对冲读 + 端到端 4KiB CRC32C 复核
  ├── ckpt_writer.rs      # 源头 4KiB CRC32C 与非对齐 edge_crc32c 生成 / 指数预留水位 / fsync CommitWriteBarrier / <=64KB 首写封口缓冲 / 2 MiB 多子块流水线 & AtomicRename
  ├── l1_disk_cache.rs    # 可选计算节点本地 NVMe 只读块缓存 (writer_count > 0 禁入缓存; 封口后按 (InodeId, data_generation, chunk_idx) open 核对一次)
  └── chunk_kv_client.rs  # [M5 交付] 256-bit 隔离键 + 复用五态存活表加权 HRW (<10us 坏盘绕行/快返 CacheMiss) + 热点 K=2..3 对冲读
  ```
* **关键设计红线（Red-Team Guardrails）**：
  1. **对冲读防雪崩限流（`ADR-0003`）**：Hedged Read 仅在首副本耗时超过该节点滑窗 `P99` 且全局对冲并发占比 `< 5%` 时向第二健康副本发请求，先到者胜出并标记慢副本降权，防止集群满载时对冲风暴将负载翻倍。
  2. **同机双平面强可见性（`#D066` / `ADR-0004`）**：`zulufs-py` 通过 `USRBIO` 完成 `SealAndAtomicRename` 或 `unlink` 的瞬间，必须在进程内同步清除 `router_cache` 旧条目并回调 `zulufs-fuse` 下发内核 `fuse_lowlevel_notify_inval_entry/inode`，确保紧随其后的标准 Python `os.stat()` / `open()` 立即可见最新 Checkpoint。
* **验收测试（Verification Gate）**：
  * 单存储节点注入 `50 ms` 慢盘灰故障时，客户端随机读 `P99.9` 尾延迟无毛刺抬升；`Negative Dentry` 开启后并发 `import torch` 元数据 RPC 削减 **`>= 90%`**。

---

### 模块 09：`crates/zulufs-fuse`（Layer 4 — 全语义 POSIX 挂载前端与优雅热升级）

* **所属里程碑与关联决策**：`M4`（Issue `#5` 标准 `/dev/fuse` 全语义挂载）$\to$ `M5`（Issue `#6` `FD Holder` `SIGHUP` `SCM_RIGHTS` 无损热升级与可选 Linux 6.14 `FUSE_URING`）；受 [`ADR-0006`](file:///Users/xuesong.zhao/repo/rust/zulufs/docs/adr/0006-raft-persisted-advisory-locks-and-orphan-inodes-without-byte-range-write-locks.md)、[`ADR-0007`](file:///Users/xuesong.zhao/repo/rust/zulufs/docs/adr/0007-graceful-only-scm-rights-handoff-and-crash-fast-abort.md) 约束。
* **模块职责**：基于 `fuse-backend-rs` 将 `zulufs-client` 暴露为标准 Linux POSIX 挂载点，完整兼容 HuggingFace Hub 缓存、开发沙箱与传统 POSIX 工具链，并配合 `FD Holder` 实现计划内滚动升级不断流。
* **内部子模块规划（`crates/zulufs-fuse/src/`）**：
  ```text
  src/
  ├── lib.rs
  ├── vfs_ops.rs          # FileSystem Trait 实现：lookup/getattr/setattr/read/write/fsync/readdirplus
  ├── posix_ext.rs        # symlink/readlink、跨目录硬链接 link、咨询锁 getlk/setlk/flock、open-unlinked 租约续期
  ├── handle_table.rs     # 活跃 fh 打开句柄表、目录遍历游标状态、flock 会话令牌管理
  ├── handoff.rs          # [M5 交付] Start-Before-Drain 新进程后台预热自身池与 SCM_RIGHTS 同步的活跃 USRBIO shm_fd ibv_reg_mr -> 旧进程排空后 <50ms 一并过户 /dev/fuse 与 session_sock_fd
  └── uring_mode.rs       # [M5 交付, Linux >= 6.14 feature] FUSE_URING 多队列直通模式 (显式禁用 SCM_RIGHTS 热交接)
  ```
* **关键设计红线（Red-Team Guardrails）**：
  1. **严防意外崩溃引发内核 `D` 状态死锁（`#D092` / `ADR-0007`）**：`handoff.rs` 仅在完整排空所有已从 `/dev/fuse` 读出的请求并将 `handle_table` 落盘后，才写入带校验和的 `GracefulHandoffMarker`；若无此标记（如 `SIGKILL`/Panic），`FD Holder` 必须立即 `close(fuse_fd)` 放行内核 `fuse_abort_conn()` 快速失败，**绝不死抓 `fd` 导致宿主机线程永久卡在 `TASK_UNINTERRUPTIBLE`**。
  2. **`FUSE_URING` 与 `SCM_RIGHTS` 互斥校验（`#D013` / `ADR-0007`）**：启动参数同时开启 `--fuse-uring` 与 `--fd-holder-sock` 时直接在启动期报错拒绝，杜绝错误运维预期。
* **验收测试（Verification Gate）**：
  * 挂载点直接运行 HuggingFace `snapshot_download`（并发进程抢 `flock` + 相对 `symlink` + `rename`）、`uv venv && uv pip install torch`（海量跨目录硬链接）及 `pjdfstest` 核心子集 `100%` 通过；`SIGHUP` 热替换守护进程期间持续读写零 `ENOTCONN` 报错，而 `kill -9` 守护进程后业务调用在 `< 100 ms` 内立即收到错误返回（`0` 个 `D` 状态残留进程）。

---

### 模块 10：`crates/zulufs-cli`（Layer 4 — 守护进程套件、K8s CSI 与四维基准工具）

* **所属里程碑与关联决策**：贯穿 `M1`–`M5`（随各里程碑渐进暴露二进制子命令与压测套件）。
* **模块职责**：提供集群所有服务端与客户端可执行入口、极简 `FD Holder` 伴生进程、Kubernetes CSI Controller/Node 插件以及内置四维基准与混沌验收工具 `zulufs-bench`。
* **内部二进制与子模块规划（`crates/zulufs-cli/src/`）**：
  ```text
  src/
  ├── bin/
  │   ├── zulufs-meta.rs       # [M2] 元数据节点守护进程 (Placement Group + Namespace Groups)
  │   ├── zulufs-storage.rs    # [M1/M3] 存储节点守护进程 (绑核 Worker + ChunkEngine + CRAQ + Tier-0 DRAM Ring)
  │   ├── zulufs-mount.rs      # [M4] 计算节点统一 Mount Daemon (同时托管 FUSE 前端与 USRBIO Session 服务)
  │   ├── zulufs-fd-holder.rs  # [M5] <300 行零依赖极简伴生进程 (托管 /dev/fuse SCM_RIGHTS 与崩溃即关保护)
  │   ├── zulufs-csi.rs        # [M5] Kubernetes CSI gRPC 插件 (管理独立 Mount Pod、共享 tmpfs 与滚动升级)
  │   └── zulufs.rs            # [M1-M5] 统一运维与压测 CLI (cluster status / quota / trash / scrub / bench)
  └── bench/                   # 内置标准四维压测驱动
      ├── engine_micro.rs      # [M1] 单机 ChunkEngine + KvEngine P50-P99.99 微基准
      ├── craq_chaos.rs        # [M3] 3 副本线性化读写 + 随机杀节点/分区确定性混沌校验器
      ├── import_storm.rs      # [M4] 多进程 Python import ENOENT 风暴与 SafeTensors 并发冷加载压测器
      └── codec_micro.rs       # [ADR-0014] 紧凑二进制编解码器 vs JSON (CPU 与 RocksDB SST/BlockCache 空间对比, `zulufs bench codec`)
  ```
* **关键设计红线（Red-Team Guardrails）**：
  * `zulufs-fd-holder` 必须保持极致精简（纯 `libc` / `rustix` UNIX Socket + `poll`，不链接 `tokio`、不链接 `rdma`、不随业务功能升级重启），确保自身具备逼近 `init` 进程的零崩溃可靠性。
* **验收测试（Verification Gate）**：
  * K8s Kind / 物理集群下完成 CSI PVC 动态挂载、Mount Pod `SIGHUP` 滚动升级以及 Prometheus OpenMetrics 指标（含 `P99.99` 直方图、`Hop-1..3` 缓冲水位、`Tier-0 DRAM` 命中率、SSD 写入字节速率）采集闭环。

---

### 模块 11：`bindings/zulufs-py`（Layer 4 — PyO3 零拷贝 AI 训练与 KVCache 原生 SDK）

* **所属里程碑与关联决策**：`M4`（Issue `#5` `ZulufsClient`、`ZulufsDataset`、`ZulufsCheckpointWriter`）$\to$ `M5`（Issue `#6` `ZulufsChunkKv` 推理连接器）；受 `ADR-0004`、`ADR-0005` 约束。
* **模块职责**：通过 `PyO3` + `maturin` 构建零 GIL 争用的 Python 原生扩展包，底层直连本机 `zulufs-usrbio` `/dev/shm` 会话环，为 PyTorch 训练、分布式 Checkpointing 以及 vLLM / LMCache / SGLang KVCache 卸载提供零内核拷贝通道。
* **目录结构与核心组件（`bindings/zulufs-py/`）**：
  ```text
  bindings/zulufs-py/
  ├── pyproject.toml           # maturin 构建配置 (abi3-py310+)
  ├── src/
  │   ├── lib.rs               # PyO3 模块导出与释放 GIL (py.allow_threads) 批量提交封装
  │   ├── buffer_bridge.rs     # Python Buffer Protocol / PyTorch Tensor data_ptr 直填或 /dev/shm Slab memoryview 零拷贝导出
  │   ├── ckpt_stream.rs       # 对接 torch.distributed.checkpoint (DCP) 的多线程双缓冲流式写入器
  │   └── chunk_kv_py.rs       # [M5] batch_get_kv_into / batch_put_kv (对接推理框架 Page/Block Tensor)
  └── python/zulufs/
      ├── __init__.py
      ├── dataset.py           # fork-safe Map-style ZulufsDataset (在 worker_init_fn 后惰性建独立 USRBIO Session!)
      ├── checkpoint.py        # ZulufsStorageWriter / ZulufsStorageReader (写 .tmp -> 链式刷盘 -> 原子 rename)
      └── kv_connector.py      # [M5] vLLM / LMCache 标准 KVConnector 适配层
  ```
* **关键设计红线（Red-Team Guardrails）**：
  1. **`fork()` 惰性建连铁律（`ADR-0004`）**：`ZulufsDataset.__init__` 在主进程只保存挂载路径与样本索引元数据，**绝不在 `fork()` 前打开 `USRBIO Session`**；每个 `DataLoader` 子进程首次调用 `__getitem__`（或检测到 `os.getpid() != self._session_pid`）时才在子进程内握手建立专属 `USRBIO Session`，从根源上保证多进程 `100%` `fork()` 安全！
  2. **软链接挂载根沙箱校验**：用户态路径解析遇到相对/绝对 `symlink` 时强制校验规范化后的目标路径位于挂载根之内，防止恶意数据集软链接逃逸读取宿主机敏感文件（`#D064`）。
* **验收测试（Verification Gate）**：
  * `PyTorch DataLoader(num_workers=16, persistent_workers=True, pin_memory=True)` 连续跑满 10 个 Epoch 全局 Shuffle 随机读，零崩溃、零内存泄漏，单机 `64 KiB` 随机读吞吐较标准 POSIX FUSE 提升 **`>= 3x`**；MLPerf Storage v2.0 `3D-UNet`/`ResNet50` 达成 **`AU >= 90%`**。

---

## 第三部分：里程碑 × 模块落地执行矩阵与 M1（Issue `#2`）即刻开工清单

### 1. 五阶段（M1–M5）模块演进全景矩阵

| 模块 (Layer) | M1 (`#2`, W1–3)<br>单机极速块与 `RocksDB` 底座 | M2 (`#3`, W4–6)<br>双模传输与单分片 Meta | M3 (`#4`, W7–9)<br>加固 CRAQ 与突发写 | M4 (`#5`, W10–12)<br>双平面客户端与 PySDK | M5 (`#6`, W13–16)<br>ChunkKV、Multi-Raft 与 CSI |
| :--- | :---: | :---: | :---: | :---: | :---: |
| **`zulufs-common` (L0)** | **主力交付** (全量 ID/帧头/策略位) | 补充 Meta/RMA RPC 协议帧 | 补充 CRAQ 修复与仲裁帧 | 补充 FUSE/USRBIO 错误映射 | 补充 ChunkKV / CSI 管理帧 |
| **`zulufs-kv` (L1)** | **主力交付** (异步动态 CF Trait + Memory + RocksDB + 契约测试) | 对接 `openraft` `SstFileWriter` 快照直挂 | `MergeOperator` 压测调优 | — | 动态 Compaction 限流与 `ephemeral_meta` TTL 精调 |
| **`zulufs-io` (L1)** | **主力交付** (`AlignedBufferPool` + `io_uring`/portable) | 集成 RDMA CQ 混合轮询 | **主力交付** (`Hop-1/2/3` 虚拟通道防死锁配额) | — | 空闲期后台任务 I/O 预算调度 |
| **`zulufs-transport` (L2)** | — | **主力交付** (`Tcp` + `Rdma` + `<500ms` 自动降级) | 链式多跳流控调优 | **主力交付** (`QpDrainFenceToken` 排空通知) | — |
| **`zulufs-usrbio` (L2)** | — | — | — | **主力交付** (`USRBIO Session` + `EPOLLHUP` + `Quarantine Queue`) | 承载 `ChunkKvClient` 批量哈希帧 |
| **`zulufs-storage` (L3)** | **主力交付** (隔离 `TinyKV` + 段头 `4K CRC` 三档 `ChunkEngine` + `ChunkMetaStore`) | 接入网络 RPC 闭环单副本读写 | **主力交付** (`Head` 版本号自治 CRAQ + `2MiB` 流水线 + `Scrubber`) | — | **主力交付** (`256-bit` `Tier-0 DRAM Ring` + `4K` FIFO 溢写环) |
| **`zulufs-meta` (L3)** | — | **主力交付** (零内联条带种子 + `Directory Partition` 底座 + `Lock`/`Orphan`/`Graveyard`) | 故障递增 `Chain Epoch` 驱动链自愈 | 配合分区世代 `Negative Dentry` | **主力交付** (Multi-Raft + `xxh3` 目录自动分裂 + 配额 + Trash) |
| **`zulufs-client` (L3)** | — | 基础条带缓存与单副本读写 | **主力交付** (Hedged `Read-Any` + Checkpoint 双缓冲写管线) | **主力交付** (节点共享守护 + 修改流水号 `L1` 缓存 + 跨平面失效) | **主力交付** (`256-bit` `ChunkKvClient` `K=2..3` 热前缀扩读) |
| **`zulufs-fuse` (L4)** | — | — | — | **主力交付** (全语义 `/dev/fuse`：`symlink`/`link`/`flock`) | **主力交付** (`FD Holder` `SIGHUP` 热升级 + `6.14 FUSE_URING`) |
| **`zulufs-cli` (L4)** | `zulufs bench engine` | `zulufs-meta` + `zulufs-storage` | `zulufs bench craq-chaos` | `zulufs-mount` + `import-storm` | `zulufs-fd-holder` + `zulufs-csi` |
| **`zulufs-py` (L4)** | — | — | — | **主力交付** (`pread_into` + `ZulufsDataset` + `CheckpointWriter`) | **主力交付** (`ZulufsChunkKv` vLLM/LMCache 连接器) |

---

### 2. M1（GitHub Issue `#2` — 当前无阻塞前沿任务）五步开工执行清单

一旦确认进入编码阶段，我们将严格按以下 **5 个原子提交步骤（Tiny Verifiable Steps）** 推进 Issue `#2`，每一步均保持 `cargo check --workspace && cargo test --workspace` 绿灯：

1. **Step 1.1 — Workspace 10-Crate 拓扑初始化与统一 Lint/CI 基线**：
   * 将根 [`Cargo.toml`](file:///Users/xuesong.zhao/repo/rust/zulufs/Cargo.toml) 改造为 Workspace 根清单（Rust `edition = "2024"`，统一收敛 `tokio`、`bytes`、`thiserror`、`crc32fast`、`rocksdb`、`io-uring`、`proptest` 版本与 `clippy::undocumented_unsafe_blocks` 门禁），生成 10 个 Crate 的编译骨架。
2. **Step 1.2 — 落地 `zulufs-common` 领域模型与校验帧头**：
   * 实现原籍编码 `InodeId([16b HomeShardId | 48b LocalSeq])`、单盘 `TargetId`、`CfId`、`ChunkId`、分片级单调 `ChunkVersion(ChainEpoch, SliceSeqU64)`（及链内前驱号 `prev_chunk_v`）、`ChunkKvKey(256b)`、`DurabilityPolicy`、零内联 `InodeAttr`（含引用按需永久缓存 `AllocView` 的 `16 B` `Stripe Seed`、`data_generation`、`truncate_seq`/`pending_zero_offset` 与预留水位 `Dense(u32) | Sparse(RoaringBitmap)`）、三档与 `Extent Run` 描述符以及源头端到端 `4 KiB` `CRC32C` 向量 / 非对齐边缘 `edge_crc32c` / `TinyKV` `320B` 校验头 / 软状态整块 `xxh3_64` 防 `NaN` 摘要与 `proptest` 单测。
3. **Step 1.3 — 落地 `zulufs-kv` 原生动态 `ColumnFamily` 全异步存储层、契约测试集与 `MemoryEngine` / `RocksDbEngine`**：
   * 编写支持动态列族（`create_cf`/`drop_cf`/`truncate_cf`）、全异步返回 `Send` Future 的 `KvEngine` + `DirIndexStore`（支持按 `dir_cf` 隔离的 `xxh3` 16-bit 哈希区间与 `63-bit` 游标）+ 跨列族统一 `KvWriteBatch` + `KvCompactionFilter` Trait 及完整契约测试宏；先打通 `MemoryEngine`，再落地 `MultiThreaded` 动态列族 `RocksDbEngine`（单盘共享 WAL + `WriteBufferManager` + `max_total_wal_size` + `BlockCache` 命中同步直返 `Poll::Ready` 与每盘独立有界 SST 异步读池 + 位图专属幂等 `MergeOperator` / `PartialMergeMulti`，支持按列族集导出与 `SstFileWriter` / `IngestExternalFile` 快照直挂）。
4. **Step 1.4 — 落地 `zulufs-io` 超区对齐缓冲池与跨平台异步文件驱动**：
   * 实现按 `64 MiB` 大页超区注册（突破 `io_uring` `iovec` 条数硬上限）、核内按需 `16 KiB / 64 KiB / 256 KiB / 2 MiB` 四档位图微切分的 `AlignedBufferPool`（将小读 `ReadStaging` 配额与 `Hop-1/2/3` 写链保底页硬隔离），以及 Linux `io_uring` `O_DIRECT` + `FixedBuffers` / macOS `pread`/`pwrite` 双后端。
5. **Step 1.5 — 落地 `zulufs-storage` 单盘 `Storage Target`（单库多列族 + `V=16` 虚拟分片）、三档 `ChunkEngine` 底座与微基准 CLI**：
   * 实现单盘 `Storage Target`（单 `RocksDB` 隔离 `chunk_meta`、`tiny_kv` 与启动期 `O(1)` `truncate_cf` 清零的 `ephemeral_meta` 列族 + `V=16` 虚拟分配分片 `M:1` 映射绑核 Worker 并校验冷 SST `.await` 块变更世代；盘级预留 `max(8 GiB, 5% 盘容量)` `RocksDB` 净空 + 每分片预留 `max(1 GiB = 16×64 MiB, 1% 分片容量)` 内部 CoW 周转槽）与按需 `16 GiB` 分段容器（段头固定 `16 MiB` 带外 `4 KiB` `CRC32C` 校验区，活跃段严禁 `FALLOC_FL_PUNCH_HOLE` 并执行写尾内存补零与读有效位掩码防数据泄露）、`tiny_kv` 列族封口小文件存储（`<= 64 KiB` 仅 `v=1` 首写驻留，`v>=2` 二次持久化或跨档追加立即本机原地升入 `256 KiB` 盘位）、三档预写零槽位分配器（`256 KiB` 子槽 / `1..32 × 2 MiB` 中间档串链 / `64 MiB` 大文件档 + 4 层防碎片护栏 + 本机读旧槽拼接的 `2 MiB` 局部 `Shadow Slot` + 带整块 `xxh3_64` 防 `NaN` 摘要的 `4 KiB` KVCache FIFO 溢写环）、后台渐进写零预热器 `ProgressiveZeroWarmer`、同 `WriteBatch` 幂等 `12 B` `MergeOperator` `SliceSegMeta`（每 `4,096` 次变更自动 `Put` 全量底表截断，`< 15 ms` 重启恢复）+ 全值 `Put` `64B` 快路径头 `ChunkMetaStore`（配在途 `ActiveDirtyChunkTable` 与 CQE `active_dma_pins`）以及 `zulufs bench engine` 压测命令，完成 M1 验收！
