# `zulufs` 系统架构图集与核心机制说明

本文档与《`zulufs` 总体研发计划书》配套，通过 **7 张架构、时序与状态机图** 详细定义系统的控制/数据流拓扑、单盘多列族 `RocksDB` 异步存储层（`zulufs-kv`）、客户端 `/dev/shm` 零拷贝通道、高吞吐随机读与 Checkpoint 突发写协议，以及存储节点单核无锁引擎内部构造。

---

## 1. 全局系统分层与控制/数据流分离拓扑

`zulufs` 严格遵循 **“控制面轻量化、数据面单边零拷贝、全栈用户态无树外 `.ko`”** 原则。整个集群由三大逻辑角色组成：**本地挂载守护进程（Mount Daemon）**、**嵌入式 Multi-Raft 元数据集群（`zulufs-meta`）** 与 **全闪块存储集群（`zulufs-storage`）**。

```mermaid
flowchart TB
    subgraph ComputeNode["GPU 计算节点 (Linux / K8s Worker)"]
        direction TB
        subgraph UserSpaceApp["AI 训推与业务进程 (无特权, fork 安全)"]
            PyWorker["PyTorch DataLoader / Checkpoint Rank (zulufs-py)"]
            KvClient["推理 KVCache 卸载 SDK (ChunkKvClient 绕过目录树)"]
            PosixTool["POSIX 工具 / HF Cache / Agent 沙箱 (symlink / hardlink / flock)"]
        end

        SHMArena["/dev/shm 共享内存区 (ior 无锁环 + iov 预注册 RDMA 缓冲池)"]
        KernelVFS["Linux VFS (/dev/fuse 或 6.14+ FUSE_URING)"]

        subgraph MountDaemon["zulufs 本地挂载守护进程 (Thread-per-Core)"]
            ClientCore["zulufs-client (路由缓存 / Negative Dentry 缓存 / CRAQ 选路 / ChunkKV 路由)"]
            LocalCache["可选本地 NVMe L1 读缓存"]
        end

        PyWorker -->|"零系统调用入队"| SHMArena
        KvClient -->|"前缀哈希 Chunk KV 直通"| SHMArena
        PosixTool -->|"标准 syscall"| KernelVFS
        SHMArena <-->|"共享预注册 ibv_mr"| ClientCore
        KernelVFS <-->|"FUSE 协议帧"| ClientCore
        ClientCore <--> LocalCache
    end

    subgraph MetaCluster["zulufs-meta 嵌入式元数据集群 (零外部 DB 依赖)"]
        direction LR
        PlacementRaft["Placement Raft Group (节点心跳 / Chain Table 编排)"]
        NamespaceRaft["Namespace Multi-Raft Groups (哈希目录分区 / Inode / Stripe 种子)"]
        MetaKV["zulufs-kv 存储层 (单盘多列族 RocksDB)"]
        PlacementRaft --> MetaKV
        NamespaceRaft --> MetaKV
    end

    subgraph StorageCluster["zulufs-storage 全闪存储集群 (CRAQ 3 副本链)"]
        direction LR
        HeadNode["Storage Node A (Chain Head: 写入口 + 可读副本)"]
        MidNode["Storage Node B (Chain Mid: 链式接力 + 可读副本)"]
        TailNode["Storage Node C (Chain Tail: 提交锚点 + 可读副本)"]

        HeadNode -->|"CRAQ 链式流水线写"| MidNode
        MidNode -->|"CRAQ 链式流水线写"| TailNode
    end

    ClientCore -.->|"控制流 RPC (lookup / create / 批量申请 Stripe)"| MetaCluster
    MetaCluster -.->|"节点心跳与 Chain 视图变更"| StorageCluster

    ClientCore <==>|"随机读 Read-Any: 任一干净副本单边 RDMA_WRITE 直推 SHM"| HeadNode
    ClientCore <==>|"随机读 Read-Any: 3 倍聚合读带宽叠加"| MidNode
    ClientCore <==>|"随机读 Read-Any & Dirty 版本仲裁"| TailNode
    ClientCore ===>|"Checkpoint 突发写: 单边 RDMA 注入 Head"| HeadNode
```

### 核心架构要点
* **控制流不在大块 I/O 热路径上**：文件打开或 Checkpoint 预分配完成后，客户端在本地缓存文件的 `StripeLayout`（每个 `64 MiB` Chunk 对应的 CRAQ 3 副本节点列表与链版本号），后续成千上万次随机读直接由客户端与存储节点点对点通过 RDMA 完成，零元数据节点开销。
* **网卡与传输容错**：所有节点间连接均由 `zulufs-transport` 统一管理；控制面小报文走双边 RPC（RDMA Send/Recv 或 TCP），`>= 64 KiB` 的数据块走预注册内存单边 DMA，并在 RoCEv2 链路异常时自动透明降级至 `TcpTransport`。
* **`1-Byte` 版本化紧凑二进制编解码（[`ADR-0014`](./adr/0014-versioned-compact-binary-codec-and-linux-jemallocator.md)）**：全链路热路径 wire RPC 载荷（含每 `2 MiB` Pipeline Sub-block `512 × u32` 定长小端 `CRC32C` 向量与 `opt_bytes`/`bytes_vec` 整块拷贝）统一采用 `COMPACT_CODEC_VERSION_V1 (0x01)` 紧凑二进制编码，核心 crate 零 `serde_json` 依赖（仅 `zulufs-cli` 保留面向人类 `--json`、诊断报告、清单与 CSI JSON-RPC）。

---

## 2. 单盘多列族 `RocksDB` 异步存储架构（`zulufs-kv`）

为了消除单机多实例 `RocksDB` 抢占 WAL IOPS 与内存碎片，同时严防无界范围扫描与同步冷读阻塞绑核线程，`zulufs-kv` 基于**每块物理 NVMe 盘单一 `MultiThreaded` `RocksDB` 实例 + 原生动态 `ColumnFamily`** 构建，并将接口清晰划分为 **L1 点存批处理快照层** 与 **L2 目录哈希区间索引层**（另配纯内存 `MemoryEngine` 支撑确定性混沌单测）。

```mermaid
flowchart TD
    subgraph Callers["上层状态机调用方"]
        StorageMeta["zulufs-storage::ChunkMetaStore & TinyKV\n(本地百万级 64B 块索引 + <=64KiB 隔离小文件)"]
        MetaRaft["zulufs-meta::MetaStateMachine\n(openraft 日志 / Inode 属性 / 稀疏改道表)"]
        MetaDir["zulufs-meta::NamespaceManager\n(目录项 lookup / create / unlink / readdir)"]
    end

    subgraph KvLayer["zulufs-kv 双层异步存储接口"]
        L1Trait["L1: KvEngine + Unified KvWriteBatch + CF Snapshot\n(async Send: get / put / delete / rmw / commit_batch)"]
        L2Trait["L2: Async DirIndexStore + Batch Dir Ops\n(get_dentry / list_dir[hash_range] / batch.put_dentry & unlink_dentry)"]
    end

    subgraph Implementations["存储引擎实现"]
        subgraph RocksBackend["RocksDbEngine (生产权威实现: 单盘单库共享 WAL + WriteBufferManager)"]
            RocksCF["动态 Column Families (g_raft/g_state/chunk_meta/tiny_kv/ephemeral_meta)\n跨 CF 原子 WriteBatch + MergeOperator + SstFileWriter 秒级快照直挂"]
            RocksPrefix["dir_cf 大端复合键 [parent_ino_be8][hash16_be2][name]\nPrefixExtractor 布隆过滤 + Directory Partition 哈希区间扫描"]
        end

        MemBackend["MemoryEngine (动态列族 DashMap + BTreeMap, 单测与确定性混沌仿真)"]
    end

    StorageMeta -->|"点记录全值 Put + 位图幂等 MergeOperator"| L1Trait
    MetaRaft -->|"定长确定性点键 + 跨 CF 原子批提交"| L1Trait
    MetaDir --> L2Trait

    L1Trait --> RocksCF
    L1Trait --> MemBackend

    L2Trait --> RocksPrefix
    L2Trait --> MemBackend
```

### 2.1 消除海量块表膨胀与 LSM 墓碑风暴：余量加权条带种子（`Stripe Seed` + `AllocView`）+ 定长点键
传统文件系统常将文件的 Extent 存为区间树并在删除/截断时向 `RocksDB` 刷入海量删除墓碑或执行重型范围扫描。`zulufs` 采用固定 **`64 MiB` Chunk** 切分文件并在 `InodeAttr` 内嵌 `16 Bytes` **`Stripe Seed`（`{ alloc_view_id, stripe_width, flags, seed }`，引用 `Chain Table` 内不可变的余量加权分配视图 `AllocView`）**（[`ADR-0011`](./adr/0011-algorithmic-stripe-seeds-and-write-reservation-watermarks.md)）：
* `99.99%` 的正常文件直接通过 `(StripeSeed, chunk_index) -> ChainId` 在本地 `O(1)` 算出终身虚拟链号（再经 `Chain Table` 映射至跨物理机的 `Storage Target` 三元组），**哪怕 `10 TiB` 超大文件在 `ChunkStripe` 中也是 `0` 条 KV 记录**；`AllocView` 仅在新增虚拟链或 `>= 20%` 容量偏斜时门控签发并由客户端按 `alloc_view_id` 懒加载永久缓存（不随高频切链广播），`1~2` 台扩容与旧机退役均复用 `Tail Learner` 后台平滑迁副本而不删除虚拟 `ChainId`，确保历史老文件永久可解析；
* 仅当某条虚拟链满盘（`ENOSPC`）或处于 3 坏 2 `ReadOnlyDegraded` 触发单块改道时，才以 **`(inode_id_be8, chunk_index_be4)`** 定长点键在 `g{gid}_state`（`ChunkStripe` 子表）记录稀疏覆盖项，并在两阶段 `Graveyard` 释放完物理盘位后由 `CompactionFilter` 静默清理——**彻底根除了大文件删除与 Checkpoint 轮转在 `RocksDB` 中引发的百万级墓碑写放大与 `Seek` 读延迟雪崩**。
* **紧凑二进制 KV 编码与 Linux 默认 `tikv-jemallocator` 跨 FFI 内存治理（[`ADR-0014`](./adr/0014-versioned-compact-binary-codec-and-linux-jemallocator.md)）**：除既有专属定长二进制记录（`InodeAttr`、`DirEntry`、`AllocView`、`LocalChunkMeta`、`SliceSegMeta`、`PurgedInodeBitmap`）保持原布局外，所有 `serde` 持久化的 `RocksDB` 状态与 Raft 日志记录（`DirMeta`、`ClientSessionRecord`、`InodeOpenState`、`InodeLockState`、`PlacementState`、`AppliedSysState`、Raft `Vote`/`LogId`/`Entry`、`DirtyShadowRecord`、`PendingDirtyEntry`、`ChainMutationEntry`、`PersistedCfCatalog` 等）统一采用 `COMPACT_CODEC_VERSION_V1 (0x01)` 紧凑二进制编码；全部 5 个 Linux `zulufs-cli` 二进制（4 个守护进程 `zulufs-meta`/`zulufs-storage`/`zulufs-mount`/`zulufs-csi` 与 `zulufs` CLI/压测工具）默认以 `#[global_allocator]` 启用 `tikv-jemallocator`（`unprefixed_malloc_on_supported_platforms`），在 `*-linux-gnu` 上去除 `_rjem_` 前缀以统一 Rust 与 `RocksDB` C++ FFI 内存 Arena 管理（`*-linux-musl` 保留 `_rjem_` 仅接管 Rust 分配）。

### 2.2 `zulufs-kv` 原生动态列族（`ColumnFamily`）核心 Rust Trait 接口规范

```rust
/// 分级持久性与复制策略位（挂载于目录默认继承属性、InodeAttr 与 Chunk 槽位）
#[repr(u8)]
#[derive(Copy, Clone, Debug, Eq, PartialEq, Hash)]
pub enum DurabilityPolicy {
    /// 默认强持久模式（训练数据集、Checkpoint、代码沙箱）：3 副本 CRAQ 链式复制 + 源头端到端 4KiB CRC32C + 强制落盘同步
    DurableCraq3 = 0,
    /// 软状态极速模式（推理 KVCache 共享池、ETL Shuffle 临时盘）：1 副本条带化、免 fsync、丢失回退重算
    Ephemeral1NoFsync = 1,
}

/// 原生动态列族句柄与策略（单盘 1 个 KvEngine 实例共享 WAL 与内存池，按列族物理隔离索引与段文件）：
/// - zulufs-meta 每共识组动态建 3 列族：g{gid}_raft (Vote+Log, 快照安装绝不清空) / g{gid}_state (1B标签区分 Inode|Stripe|LockOrphan) / g{gid}_dir
/// - zulufs-storage 单盘单库建 3 列族：chunk_meta (64B头+Extent尾表+16K变更环, 高优常驻) / tiny_kv (<=64KiB封口小文件, 段与缓存隔离) / ephemeral_meta (BypassWal+TTL秒删)
#[derive(Copy, Clone, Debug, Eq, PartialEq, Hash)]
pub struct CfId(pub u32);

pub struct CfOptions {
    pub kind: CfKind,               // PointKv | DirIndex (RocksDB 定长前缀提取器 + 分区布隆过滤器)
    pub wal_policy: WalPolicy,      // Syncable | BypassWal
    pub cache_priority: CachePrio,  // HighPinMeta | IsolatedPayload
    pub ttl_fast_drop: bool,
}

/// 跨列族共享原子写批次（使 g{gid}_dir、g{gid}_state 与 g{gid}_raft 单次组提交落盘）
pub trait KvWriteBatch: Send {
    fn put(&mut self, cf: CfId, key: &[u8], value: &[u8]);
    fn delete(&mut self, cf: CfId, key: &[u8]);
    fn rmw(&mut self, cf: CfId, key: &[u8], op: RmwOp, operand: &[u8]);
    fn put_dentry(&mut self, dir_cf: CfId, parent: InodeId, hash16: u16, name: &[u8], entry: &DirEntry);
    fn unlink_dentry(&mut self, dir_cf: CfId, parent: InodeId, hash16: u16, name: &[u8]);
}

/// L1：所有 KV 后端必须实现的原生异步无锁列族点存储（严格无范围扫描，返回 Send Future）
pub trait KvEngine: Send + Sync + 'static {
    type Batch: KvWriteBatch;

    fn create_cf(&self, name: &str, opts: CfOptions) -> impl Future<Output = Result<CfId>> + Send;
    fn open_cf(&self, name: &str) -> Option<CfId>;
    fn drop_cf(&self, cf: CfId) -> impl Future<Output = Result<()>> + Send;     // O(1) 物理删段与释放哈希表
    fn truncate_cf(&self, cf: CfId) -> impl Future<Output = Result<()>> + Send; // O(1) 单组快照安装前清空

    /// BlockCache/MemTable 命中同步直返 Poll::Ready（零挂起直锁 DMA）；冷 SST 未命中卸载至每盘独立有界读池并在醒来复核块变更世代
    fn get(&self, cf: CfId, key: &[u8]) -> impl Future<Output = Result<Option<Bytes>>> + Send;
    fn put(&self, cf: CfId, key: &[u8], value: &[u8]) -> impl Future<Output = Result<()>> + Send;
    fn delete(&self, cf: CfId, key: &[u8]) -> impl Future<Output = Result<()>> + Send;
    fn rmw(&self, cf: CfId, key: &[u8], op: RmwOp, operand: &[u8]) -> impl Future<Output = Result<()>> + Send;

    fn write_batch(&self) -> Self::Batch;
    fn commit_batch(&self, batch: Self::Batch, sync_wal: bool) -> impl Future<Output = Result<()>> + Send;

    /// 按列族注册惰性回收过滤器（仅消费已完成两阶段存储盘位释放的持久化 PurgedInodeBitmap，见 ADR-0009）
    fn register_compaction_filter(&self, cf: CfId, filter: Arc<dyn KvCompactionFilter>);

    /// 按指定列族集（如单 Raft 组的 &[g_state, g_dir]）导出/导入一致性快照，互不干扰同机其他共识组
    fn export_cfs_snapshot(&self, cfs: &[CfId]) -> Result<Box<dyn Iterator<Item = Result<SnapshotRecord>> + Send>>;
    fn import_cfs_snapshot(&self, cfs: &[CfId], stream: &mut dyn Iterator<Item = Result<SnapshotRecord>>) -> Result<()>;
}

/// L2：全异步目录项索引插座（按 dir_cf 物理隔离同机不同共识组的 Directory Partition）
pub trait DirIndexStore: Send + Sync + 'static {
    fn get_dentry(&self, dir_cf: CfId, parent: InodeId, hash16: u16, name: &[u8]) -> impl Future<Output = Result<Option<DirEntry>>> + Send;
    fn list_dir(&self, dir_cf: CfId, parent: InodeId, hash_range: std::ops::RangeInclusive<u16>, cursor: u64, limit: usize) -> impl Future<Output = Result<DirPage>> + Send;
}
```

---

## 3. 客户端双平面与 `/dev/shm` USRBIO 零拷贝机制

PyTorch `DataLoader(num_workers=N)` 依赖 `fork()` 创建多个数据读取子进程。如果训练进程直接初始化 `libibverbs` 并注册 RDMA MR，`fork()` 后的写时复制（CoW）页表重映射会导致网卡 DMA 写入错误物理页甚至引发段错误崩溃。`zulufs` 通过 **`/dev/shm` 共享内存环 + 独立守护进程代理 RDMA** 彻底破解这一难题：

```mermaid
flowchart LR
    subgraph TrainProcessGroup["AI 训练进程组 (零 ibverbs 句柄, 任意 fork)"]
        MainProc["PyTorch 主进程"]
        W1["DataLoader Worker 1"]
        W2["DataLoader Worker N"]
        MainProc -.->|"fork()"| W1
        MainProc -.->|"fork()"| W2
    end

    subgraph ShmRegion["/dev/shm/zulufs_session_X (跨进程 mmap 共享内存)"]
        direction TB
        SQ["ior_sq: 无锁 MPSC 提交环 (64B Cacheline 对齐描述符)"]
        CQ["ior_cq: 无锁完成环 (按 Worker Slot 分离通知)"]
        Arena["iov_arena: 预划分 64KiB / 2MiB 固定 Slab 载荷区"]
    end

    subgraph DaemonProc["zulufs Mount Daemon (持有 CAP_IPC_LOCK 与 RDMA Context)"]
        Poller["USRBIO Ring Poller (自适应轮询 SQ)"]
        MRTable["预注册 ibv_mr 映射表 (锁定 iov_arena 物理页 -> rkey/lkey)"]
        FuseMod["fuse-backend-rs (/dev/fuse 或 6.14 FUSE_URING)"]
        RDMAEngine["Thread-per-Core RDMA / TCP 客户端引擎"]

        Poller --> RDMAEngine
        FuseMod --> RDMAEngine
        MRTable -.->|"一次性 ibv_reg_mr"| RDMAEngine
    end

    W1 -->|"1. 申请空闲 Slab + 写 SQ (0 syscall)"| SQ
    W2 -->|"1. 申请空闲 Slab + 写 SQ (0 syscall)"| SQ
    SQ -->|"2. 共享内存原子读取"| Poller
    Arena <==>|"3. 远端网卡 DMA 直写/直读此物理内存"| RDMAEngine
    RDMAEngine -->|"4. 写入完成状态"| CQ
    CQ -->|"5. 轮询/信号量唤醒, Tensor 直接切片读取 Arena"| W1
```

### `/dev/shm` USRBIO 关键工程细节
1. **每会话/每容器独立环 + UNIX Socket 崩溃自动回收**：每个业务容器或训练会话通过 UNIX Domain Socket 向 Mount Daemon 握手建立独立的共享内存环与带 `SessionId` 世代标记的 Slab 租约（严防多租户越权嗅探）；一旦某个 `DataLoader` 子进程遭遇 `SIGKILL`/OOMKill，内核在对应 Socket 上立即触发 `EPOLLHUP`，守护进程精准回收该死亡会话持有的全部 Slab 位，根除共享无锁环卡死与位图永久泄漏。
2. **每会话 `/dev/shm` `ibv_reg_mr` 预注册、Standby 预热与超时 DMA 冷却隔离队列（Quarantine Queue）**：Mount Daemon 在会话握手时将每个独立 `/dev/shm` 共享内存区通过 `ibv_reg_mr` 注册到客户端 Protection Domain（`UsrbioBackend`、`ZulufsClient` 与 `ServerRmaResponder` 全链路直接透传 `ExternalRmaSlice` / `FixedBufSlice` / `FixedBufMut`，热路径零 `Vec<u8>` / `Bytes` 堆拷贝）；`Start-Before-Drain` 滚动升级期间，Standby 进程在 Phase 1（`0 ms` 停顿）通过 `SCM_RIGHTS` 接收活跃 `shm_fd` 并提前完成全部 `ibv_reg_mr` 锁页后再进入 `< 50 ms` 切换窗口（[`ADR-0007`](./adr/0007-graceful-only-scm-rights-handoff-and-crash-fast-abort.md)）。若某次远端 RDMA 请求超时切流或客户端异常断开，对应读/写 Slab 绝不立即重分配给新请求，而是移入冷却隔离队列直至旧 QP 完成 `IBV_QPS_ERR -> drain WCs -> IBV_QPS_RESET` 硬件排空并签发 `QpDrainFenceToken`，彻底杜绝远端滞留单边 `RDMA_WRITE` 静默写坏新张量。
3. **双平面缓存协同**：未改造工具走标准 FUSE 路径，高吞吐读写走 `zulufs-py` USRBIO 通道；本机 USRBIO 发生文件覆写/重命名/删除时主动同步失效本地缓存并按需通知内核 VFS，避免同机跨平面陈旧读。
4. **无 HCA 自动降级**：所有生产节点在启动时自动探测本机 RDMA HCA；在无 RDMA 网卡或非 Linux 主机上自动透明降级至双通道 `TcpTransport`（`Control` + `BulkData`），无需修改业务配置。

---

## 4. 高吞吐随机读时序图（CRAQ `Read-Any` + 单边 `RDMA_WRITE` 直推）

针对跨 Epoch 全局随机 Shuffle 读取场景，`zulufs` 利用 CRAQ 协议让 **全部 3 个副本同时对外提供强一致读取**，并采用 **服务端主动单边 `RDMA_WRITE` 推入客户端共享内存** 的零拷贝模式（无需向客户端暴露存储节点整机内存 `rkey`，且服务端读盘完成后无需额外握手即可同核直推网卡）。

```mermaid
sequenceDiagram
    autonumber
    participant W as "PyTorch Worker (zulufs-py)"
    participant D as "Local Mount Daemon"
    participant M as "zulufs-meta (Multi-Raft)"
    participant R as "任意副本 Storage (Head / Mid / Tail)"
    participant T as "该链 Tail Storage (仅 Dirty 时介入)"

    Note over W,D: 初始化或首次打开文件时拉取并缓存 StripeChainLayout
    W->>D: 在 /dev/shm ior_sq 提交批量随机读 BatchRead(file, offset, len, slab_offset)
    alt 本地路由缓存未命中
        D->>M: GetFileStripes(inode_id)
        M-->>D: 返回 Chunk -> Chain[Head, Mid, Tail] 拓扑 (本地长期缓存)
    end

    Note over D,R: 按副本 EWMA 响应延迟与队列深度挑选最快副本 (Read-Any 3倍读带宽)
    D->>R: RPC ReadChunk(chunk_id, in_chunk_off, len, client_shm_rkey, client_shm_iova)

    R->>R: 查本地 ChunkMetaStore (RocksDB chunk_meta 列族 O(1) 点查)
    alt 99.9% 常态：Chunk 状态为 Clean(version = v)
        R->>R: io_uring O_DIRECT FixedBuffer 异步读出 NVMe 数据块
        R->>W: 网卡单边 IBV_WR_RDMA_WRITE 直写客户端 /dev/shm iov_arena (CPU 零拷贝)
        R-->>D: ReadChunkResp(status = OK, version = v, crc32c)
    else 0.1% 读写并发态：Chunk 状态为 Dirty(uncommitted)
        R->>T: 微批合并查询 QueryCommittedVersion(chunk_id)
        T-->>R: CommittedVersion(v_committed)
        R->>R: io_uring 读取本地已提交版本 v_committed 数据
        R->>W: 网卡单边 IBV_WR_RDMA_WRITE 直写客户端 /dev/shm
        R-->>D: ReadChunkResp(status = OK, version = v_committed, crc32c)
    end

    D->>W: 写入 ior_cq 完成环 (唤醒或轮询命中)
    Note over W: 直接从 /dev/shm Slab 构造 memoryview / PyTorch Tensor，全程零内核拷贝
```

---

## 5. 分布式 Checkpoint 突发写时序图（批量预分配 + CRAQ 链式流水线）

当千卡训练同步触发 Checkpoint 时，数千个 Rank 同时创建分片文件（如 `step_1000/rank_0042.distcp`）。`zulufs` 通过 **批量租约预领 + `1–4 MiB` 子块 RDMA 链式流水线 + 本地预分配 `DIO_OVERWRITE` + 原子 `rename`** 将 GPU 停顿窗口压至极限：

```mermaid
sequenceDiagram
    autonumber
    participant P as "Training Rank (Checkpoint Saver)"
    participant D as "Local Mount Daemon"
    participant M as "zulufs-meta (Multi-Raft)"
    participant H as "Chain Head Storage"
    participant Mid as "Chain Mid Storage"
    participant T as "Chain Tail Storage"

    P->>D: CreateTempAndPrealloc("rank_42.tmp", expected_size = 4 GiB)
    D->>M: CreateInode + 签发 16B StripeSeed + 一步持久化预留水位 Dense(64) + 单写者写缓冲租约 (data_generation + 1)
    M-->>D: 返回原籍 InodeId 与 StripeSeed (本地查 ChainTable 算出 64 个 Chunk 的 CRAQ Chain，写版本号由各链 Head 自治签发)

    loop 双缓冲流水线并发刷写 (按 2 MiB Pipeline Sub-block 切片并行推入多条 Chain)
        P->>D: 拷入/直写 /dev/shm Slab 并入队 ior_sq WriteSubBlock
        D->>H: WriteChainReq(chunk_id, off, len, client_rkey, client_iova, crc_vec)
        H->>P: 锁 in_flight_subblock_mask 后单边 RDMA_READ 拉入 Head 内存并核验 CRC32C (通过后签发 v 并附带 prev_chunk_v)
        par Head 本地落盘与向下游转发并行执行
            H->>H: ChunkMetaStore 记 Dirty(v) + io_uring DIO_OVERWRITE 刷入预分配盘区
        and 链式 RDMA 接力至 Mid
            H->>Mid: ForwardChainReq(chunk_id, version = v, prev_chunk_v, head_rkey, head_iova)
            Mid->>H: 单边 RDMA_READ 拉入 Mid AlignedBufferPool
            par Mid 本地落盘与向 Tail 转发并行执行
                Mid->>Mid: ChunkMetaStore 记 Dirty(v) + io_uring DIO_OVERWRITE 刷盘
            and 链式 RDMA 接力至 Tail
                Mid->>T: ForwardChainReq(chunk_id, version = v, prev_chunk_v, mid_rkey, mid_iova)
                T->>Mid: 单边 RDMA_READ 拉入 Tail AlignedBufferPool
                T->>T: io_uring DIO_OVERWRITE 刷盘 + 按单块 prev_chunk_v == committed_version 严格按序合并提交 Clean(v)
            end
        end
        T-->>Mid: WriteAck(chunk_id, committed_version = v)
        Mid-->>H: WriteAck(chunk_id, committed_version = v) + 本地异步翻转 Clean(v)
        H-->>D: WriteAck(chunk_id, committed_version = v) + 本地异步翻转 Clean(v)
        D-->>P: 置位 ior_cq 释放该 2 MiB Slab 供下一批复用
    end

    P->>D: SealAndAtomicRename("rank_42.tmp" -> "rank_42.distcp")
    D->>M: CommitFileSize + AtomicRename (单次 Raft 日志提交)
    M-->>P: Checkpoint 分片对外强一致原子可见
```

### 为什么这套流水线在突发写下远快于传统主从/RADOS 复制？
1. **网卡出向带宽不翻倍**：在 Ceph RADOS 或主从星型复制中，客户端或 Primary OSD 必须把同一份数据发给 2 个 Follower（单节点出向网卡成为 `1/2` 瓶颈）；在 CRAQ 链式流水线中，客户端、`Head`、`Mid` **各自只发 1 份出向流量**，单链路有效吞吐逼近单副本物理线速。
2. **`2 MiB` 子块重叠流水线（Pipelining）**：`64 MiB` Chunk 无需等整块收齐再转发，按 `2 MiB` 子块边拉取、边 `io_uring` 写盘、边转发下一跳，3 跳总延迟接近 `1 跳传输时间 + 微小流水线气泡`。

---

## 6. 存储节点单核无锁引擎与 CRAQ 块状态机

### 6.1 存储节点单盘 `Storage Target` 隔离与虚拟分片绑核通路
`zulufs-storage` 将每块物理 NVMe SSD 注册为独立故障域 **`Storage Target`**（每盘运行 `1` 个 `KvEngine` 实例，内分物理段与缓存配额隔离的 `chunk_meta`、`tiny_kv` 与 `ephemeral_meta` 列族；盘内固定 `V=16` 个虚拟分配分片），启动时将虚拟分配分片按 `M:1` 独占映射给绑核 Worker 线程（`100%` 零跨核锁，且允许自由调整 `--workers` 线程数；`DurableCraq3` 写入携带客户端源头生成的 `4 KiB` `CRC32C` 数组在 3 跳内存验完直刷段头校验区，见 [`ADR-0002`](./adr/0002-unified-power-of-two-chunk-engine-and-inline-small-files.md)、[`ADR-0010`](./adr/0010-per-drive-storage-targets-and-virtual-allocator-slices.md)）：

```mermaid
flowchart LR
    subgraph PinnedCore["Storage Worker Thread (独占认领 M 个虚拟分配分片, 0 跨核锁)"]
        Poller["AdaptiveHybridPoller\n活跃期: 无 syscall 忙轮询 ibv_poll_cq + io_uring CQE\n空闲 >50us: ibv_req_notify_cq 挂入 io_uring 休眠"]

        subgraph ZeroCopyMem["AlignedBufferPool (按 Hop-1/2/3 隔离虚拟通道防死锁)"]
            Buf["Shared DMA Buffer Slot\n同时持有: io_uring buf_index + 双 RDMA PD ibv_mr\n(Client-Facing PD: 仅 LOCAL_WRITE | Peer-Cluster PD: REMOTE_READ/WRITE)"]
        end

        StateMachine["CRAQ 复制状态机 (校验 ChainEpoch + 1.5s 本地因果 Target Lease)"]
    end

    subgraph LocalStorage["单盘 Storage Target 独立持久化与软状态缓存层"]
        Tier0Dram["Tier-0 DRAM 环形缓存池\n(承载热 EphemeralKv 块, 0 SSD 磨损, 温冷异步溢写)"]
        KvMeta["ChunkMetaStore (64B 快路径头+按需 Extent Run 尾表 + 16K 环形变更日志)\n+ 物理隔离 TinyKV 实例 (<=64KiB 封口文件, 支持本机原地升档)"]
        subgraph PreallocDisk["ChunkEngine 虚拟分配分片池 (每分片按需 16GiB 分段容器)"]
            SB["段头部固定 16MiB 带外 4KiB CRC32C 校验表 (0.1% 开销, 4K随机读 1.0x 零放大)"]
            Extents["三档无尾块混拼底座: 256KiB 子槽 + 1..32x2MiB 中间档串链 + 64MiB 大文件档\n(4层防碎片 + 2MiB 子块级局部 Shadow Slot + 4KiB KVCache FIFO 溢写环)"]
        end
    end

    NIC["200G / 400G RDMA NIC"]

    NIC <==>|"单边 RDMA_READ / RDMA_WRITE"| Buf
    NIC -.->|"CQ 完成事件"| Poller
    Poller --> StateMachine
    StateMachine -->|"异步点查 / RMW"| KvMeta
    Buf <==>|"热 KVCache 内存直通"| Tier0Dram
    Tier0Dram -.->|"温冷异步刷盘"| Extents
    Buf <==>|"io_uring ReadFixed / WriteFixed (O_DIRECT)"| Extents
    Extents -.->|"CQE 完成事件"| Poller
```

### 6.2 存储节点 CRAQ Chunk 生命周期与五态故障防震荡机制

```mermaid
stateDiagram-v2
    [*] --> FreeSlot: "ChunkEngine 虚拟分片预写零物理盘位"
    FreeSlot --> DirtyPending: "Head/Mid 收到 WriteChain(v) 落盘记 Dirty(v)"
    FreeSlot --> CleanCommitted: "Tail 收到首次 WriteChain(v) 落盘记 Clean(v)"

    DirtyPending --> CleanCommitted: "收到 WriteAck/CommitClean(v) 或切链 Splice 缝合转正"
    CleanCommitted --> DirtyPending: "更高版本覆写 WriteChain(v+1) (2MiB 子块级 Shadow Slot 或跨档本机升档, 旧版保可读)"

    CleanCommitted --> RedirectedTombstone: "3坏2 ReadOnlyDegraded 或满盘改道后标记墓碑拒陈旧读"
    RedirectedTombstone --> FreeSlot: "读租约到期立即回收本地盘位"
    CleanCommitted --> Reclaiming: "Graveyard 或 DeferredChunkReclaimQueue 异步回收"
    Reclaiming --> FreeSlot: "清理 ChunkMetaStore 键并归还空闲位图"
```

* **双 RDMA Protection Domain 硬件隔离（[`ADR-0015`](./adr/0015-dual-rdma-protection-domains-for-client-isolation-and-peer-craq.md)）**：每台 `zulufs-storage` 节点将 `AlignedBufferPool` Super-Regions 分别注册在两个硬件隔离的 `ibv_pd` 下——面向计算节点客户端的 **`Client-Facing PD`** 仅授予 `IBV_ACCESS_LOCAL_WRITE`（绝不签发或暴露远端 `rkey`，且通过带外 `RdmaExchangeQp` 校验域归属）；面向集群内存储对等节点的 **`Peer-Cluster PD`** 授予 `IBV_ACCESS_LOCAL_WRITE | IBV_ACCESS_REMOTE_READ | IBV_ACCESS_REMOTE_WRITE` 专供 `Head -> Mid -> Tail` CRAQ 链式复制与副本补齐拉取。即使内部 `Peer-Cluster PD` 的 `rkey` 意外泄漏给不可信客户端，网卡硬件也会以 `IBV_WC_REM_ACCESS_ERR`（`QP.pd != MR.pd`）或 `IBV_WC_REM_INV_REQ_ERR`（当网卡先校验 `qp_access_flags = 0` 时）直接拦截。
* **五态故障隔离与防震荡护栏（[`ADR-0012`](./adr/0012-five-state-target-fault-isolation-and-flap-dampening.md)）**：采用发送端锚定 **`1.5 s` 本地硬自锁 < 控制面 `2.5 s` 切链宽限窗** 的非重叠 `Target Lease`（在 `RDMA_WRITE` 前二次校验）根除孤岛旧盘 `Read-Any` 陈旧读；切链开写前执行 `< 1 ms` `PendingDirty` 缝合对账；慢盘用 `Perseus` 队列归一化同行耗时比值 + `Panorama` 跨机架见证防万卡突发误踢雪崩；归队盘先在链外 `4a. ProbationCatchUp` 跑 `RFC 7196` 半衰期冷却（同机架群体闪断 `+0` 豁免，`< 2` 副本残链保命抢占）并重放 `16,384` 条持久化 `ChainMutationLog`，残差 `< 64 MiB` 才挂入链尾 `4b. TailSyncing`（`Tail Learner`，`< 1 s` 收口）转正；3 坏 2 时孤苗链转 `ReadOnlyDegraded` 保老数据可读，新写由目标新链 `Head` RDMA 直拉补齐并在旧盘落 `RedirectedTombstone` + `DeferredChunkReclaimQueue`。

---

## 7. Kubernetes 云原生部署与 `SCM_RIGHTS` 无损热升级架构

在生产 Kubernetes GPU 集群中，为彻底杜绝“存储客户端升级导致全机千卡训练报 `Transport endpoint is not connected` 崩溃”，同时避免给业务训练容器授予危险的 `privileged` 权限，`zulufs-csi` 采用 **独立 Mount Pod + 轻量 FD-Holder 套接字托管 + 共享 `tmpfs`** 架构：

```mermaid
flowchart TD
    subgraph K8sWorker["Kubernetes GPU Worker 节点 (无需安装任何树外 .ko)"]
        subgraph BizPod["AI 训练业务 Pod (普通非特权容器)"]
            TrainApp["PyTorch 训练进程 (zulufs-py + POSIX 挂载点)"]
        end

        subgraph MountPodArea["zulufs CSI 节点组件层"]
            FDHolder["独立极简守护进程 zulufs-fd-holder\n(UNIX Domain Socket SCM_RIGHTS 托管 /dev/fuse fd)"]
            MountPod["zulufs-mount-pod (可随时滚动替换镜像)\nCapabilities: CAP_SYS_ADMIN (仅挂载) + CAP_IPC_LOCK (锁 RDMA 页)"]
        end

        HostTmpfs["CSI 映射共享 tmpfs 目录 (/var/lib/kubelet/.../shm)\n承载 ior_sq / ior_cq / iov_arena"]
        HostDevFuse["宿主内核 /dev/fuse (或 Linux 6.14 FUSE_URING)"]
        HostRDMA["/dev/infiniband/uverbs* (由 rdma-shared-dev-plugin 注入)"]

        TrainApp <==>|"1. USRBIO 零拷贝共享内存环"| HostTmpfs
        HostTmpfs <==>|"预注册 ibv_mr"| MountPod

        TrainApp -->|"2. HostToContainer 挂载传播"| HostDevFuse
        HostDevFuse <-->|"读写 FUSE 请求"| MountPod
        FDHolder -.->|"Mount Pod 重启时通过 SCM_RIGHTS 无缝交接原 fd"| MountPod

        MountPod <==>|"硬件单边 RDMA"| HostRDMA
    end
```

### 平滑热升级与崩溃防死锁边界
1. **计划内 `Start-Before-Drain` 双平面优雅热升级**：首次挂载标准 `/dev/fuse` 时，`zulufs-mount-pod` 通过 UNIX Socket（`SCM_RIGHTS`）将 `/dev/fuse` `fd` 备份给极简 `zulufs-fd-holder`。滚动升级时，**新版 Mount Daemon 先以待命态启动，在后台（`0 ms` 业务停顿）同步完成自身缓冲池与旧进程通过 `SCM_RIGHTS` 提前复制的多容器活跃 `USRBIO Session` `shm_fd`（`4–8+ GiB` `/dev/shm`）的 `ibv_reg_mr` 内存锁页注册、预建连与路由表拉取**，就绪后才通知旧进程排空在途 `USRBIO` 与 `fpq->processing` 请求、续满一次 `ClientSessionLease`、落盘句柄/游标/锁状态，并将 `/dev/fuse` 与活跃会话 `session_sock_fd` + 环游标一次性过户（`< 50 ms` 完成接管，稳守 `3.5 s` 会话租约，上百个 PyTorch 子进程全程零断连、切流期零 `ibv_reg_mr`；同时保留 `RING_FLAG_DAEMON_UPGRADING` 兜底建连半途的新会话）。
2. **意外崩溃快速失败保护（严防内核 `D` 状态死锁）**：若旧 Mount Pod 遭遇 `SIGKILL` / OOM / Panic 非正常退出（未写优雅交接标记，内核 `fpq->processing` 残留无法重放的在途请求），`zulufs-fd-holder` 检测到异常退出后**立即主动关闭所持 `/dev/fuse` `fd`**，放行内核 `fuse_abort_conn()` 让受影响调用快速报错重试，绝不让宿主机业务线程永久卡死在不可杀的 `TASK_UNINTERRUPTIBLE` (`D`) 状态。（注：开启 Linux 6.14 `FUSE_URING` 模式时队列与进程私有 `io_uring` 绑定，不启用跨进程 `SCM_RIGHTS` 换环）。

### 原生 Linux 6.14+ `FUSE_OVER_IO_URING` 每核传输驱动（`--fuse-uring`）
当宿主运行于 Linux `>= 6.14`（`CONFIG_FUSE_IO_URING=y` 且 `/sys/module/fuse/parameters/enable_uring=Y`）并通过 `zulufs-mount --mountpoint <DIR> --fuse-uring` 挂载时，`crates/zulufs-fuse` 启动原生 `FUSE_OVER_IO_URING`（FUSE ABI `7.42`）传输层替代传统 `/dev/fuse` 多线程 `read`/`write`：
1. **`FUSE_INIT` `flags2` 强协商与快速失败（零静默回退）**：首次在 `/dev/fuse` 上完成 `FUSE_INIT` 握手时严格校验内核是否通告 `FUSE_INIT_EXT` 与 `FUSE_OVER_IO_URING`（`flags2` bit `9`），并在 `init_out.flags2` 中回显 `FUSE_OVER_IO_URING`；若宿主内核未回显该标志或后续 `FUSE_IO_URING_CMD_REGISTER` 被拒绝，守护进程立即向内核返回错误、卸载挂载点并以非零状态退出，绝不静默降级至 `/dev/fuse`。
2. **覆盖 `num_possible_cpus()` 的每核 `SQE128` 环与预注册缓冲池**：严格对齐 `fs/fuse/dev_uring.c:is_ring_ready()` 门禁，按 `/sys/devices/system/cpu/possible`（回退 `_SC_NPROCESSORS_CONF`）为每个 `qid` 启动独立绑核线程与 `IORING_SETUP_SQE128` `io_uring` 实例，将 `/dev/fuse` 注册为固定文件槽 `0`（`IOSQE_FIXED_FILE`），为每队列分配连续页对齐 `[fuse_uring_req_header (4 KiB), payload (>= 1 MiB)]` 匿名映射区（尽力执行 `io_uring_register_buffers` 锁页加速），并发出 `IORING_OP_URING_CMD`（`FUSE_IO_URING_CMD_REGISTER` 与 `FUSE_IO_URING_CMD_COMMIT_AND_FETCH`）零额外拷贝直调 `ZulufsFuseFs`。
3. **辅助通道协同与 `ADR-0007` 互斥守卫**：保留独立 `FORGET`/`BATCH_FORGET`/`INTERRUPT` 轮询排空线程（适配 `fuse_io_uring_ops.send_forget` 防止内核 `fuse_forget_link` 累积）与 `KernelFuseNotifier` 正向失效写线程，并在 CLI 与运行时双层拒绝 `--fd-holder-sock` 及 `SIGHUP` 热交接套接字。

---

## 8. 分级持久性策略（`DurabilityPolicy`）、轻量 Chunk KV 直通与全语义 POSIX 兼容机制

根据《AI 全生命周期场景模式与 I/O 表征调研报告》，`zulufs` 在统一存储底座上通过 **分级持久性策略位** 与 **双范式寻址（POSIX 目录树 vs 内容哈希 Chunk KV）** 同时满足强持久训练/开发负载与极速软状态 KVCache 负载：

```mermaid
flowchart LR
    subgraph POSIXPlane["范式 A：标准 POSIX / USRBIO 文件平面"]
        HFCache["HF Cache & Agent 沙箱\n(symlink / hardlink nlink / flock / Negative Dentry Cache)"]
        TrainCkpt["训练样本与 Checkpoint (.distcp)\n(BatchAllocChunks + 强制 fsync + 原子 rename)"]
    end

    subgraph ChunkKvPlane["范式 B：绕过目录树的轻量 Chunk KV 平面 (类 3FS vnext)"]
        KVOffload["PD 分离 KVCache 客户端 (LMCache / vLLM / Mooncake 连接器)\nput_chunk / get_chunk_into / delete_chunk (256-tok = 8-80 MiB)"]
    end

    subgraph PolicyRouter["zulufs-client 策略与路由层"]
        DurablePath["DurabilityPolicy::DurableCraq3\n经 zulufs-meta Multi-Raft 寻址 + 3 副本 CRAQ 链"]
        EphemeralPath["DurabilityPolicy::Ephemeral1NoFsync\n一致性哈希 1 跳直达目标 Storage + 单副本免 fsync + TTL GC"]
    end

    StorageEngine["zulufs-storage (共享 AlignedBufferPool + ChunkEngine + 单盘多列族 RocksDB)"]

    HFCache --> DurablePath
    TrainCkpt --> DurablePath
    KVOffload -->|"零 Meta 目录树开销"| EphemeralPath
    DurablePath --> StorageEngine
    EphemeralPath --> StorageEngine
```

### 8.1 Tier-0 DRAM + NVMe `Ephemeral1NoFsync` 策略位与轻量 `ChunkKvClient` 设计要点
1. **Tier-0 主机 DRAM 环形缓存池 + 分级无磨损溢写 NVMe + 防 `NaN` 轻量摘要与重启 `O(1)` 归零**：当策略为 `Ephemeral1NoFsync` 时，写入顺手计算零额外磁盘 I/O 的**整块 `xxh3_64` 摘要**并优先进入存储节点预注册的 **Tier-0 主机 DDR5 DRAM 环形缓存池**——`80%–90%+` 的高频热前缀 KVCache 直接在高速内存中命中并通过单边 `RDMA_WRITE` 推回（**0% 物理 NAND 闪存擦写损耗**）；内存环达水位线时，后台将 `>= 2 MiB` 温冷块刷入软状态盘位，将 `< 2 MiB` 小块（如 `40 KiB` DeepSeek MLA 块）合并刷入 **`4 KiB` 对齐 FIFO 溢写环形段**（软状态段位图纯内存维护零 WAL；节点每次启动 `< 2 ms` `O(1)` `truncate_cf(ephemeral_meta)` 清空旧 SST 并重置软状态段防孤儿泄漏与半截脏读；溢写读回若 `xxh3_64` 不匹配则对 `ChunkKvClient` 安全转 `CacheMiss`、对 POSIX 临时文件返 `EIO`，100% 杜绝 `NaN` 张量毒化）。
2. **`256-bit` 三段式隔离键、五态存活表秒级绕行、热点多副本扩读与 CQE 精确 DMA 读租约**：采用定长 `32 Bytes` **`(KvNamespaceId: u64, ModelLayoutSalt: u64, PrefixHash128: u128)`** 寻址——`KvNamespaceId` 由单机共享 `Mount Daemon` 在 `USRBIO Session` 层按容器权限强制注入，`ModelLayoutSalt` 绑定模型版本/精度/TP 拓扑（实质 `0 Bytes` 额外对齐开销，根除跨模型读串与多租户提示词投毒）；`ChunkKvClient` 直接复用守护进程已缓存的 `Placement Group` 五态 `Storage Target` 表跑加权 Rendezvous Hash（命中慢盘/离线盘 `< 10 µs` 秒切 `K=2..3` 副本或本地快返 `CacheMiss` 保 TTFT，写入自动顺延健康盘），并通过本核网卡 CQE 完成事件引用计数（`active_dma_pins`）彻底杜绝拥塞期内存环原地覆写撕裂。

### 8.2 面向海量小文件、HuggingFace Hub 与 Agent 沙箱的六项关键增强
1. **`zulufs-meta` 零文件数据承载 + 单盘 `Storage Target` 单库多列族（`chunk_meta` / `tiny_kv`）与三档 `ChunkEngine` + 源头端到端 `CRC32C`**：彻底废除元数据节点内联文件数据（`CreateFile` 签发引用按需永久缓存 `AllocView` 的 `16 B` `Stripe Seed` + 写预留水位保持 1 跳开写）；每块物理 NVMe 盘作为独立 `Storage Target`（`1` 个 `RocksDB` 实例内置隔离 `chunk_meta` 与 `tiny_kv` 列族 + 每盘有界 SST 异步读池与冷读醒来世代复核 + `V=16` 虚拟分配分片；盘级预留 `max(8 GiB, 5% 盘容量)` XFS 净空保 `RocksDB` Compaction 永不熔断，每分片保留 `max(1 GiB, 1% 分片容量)` 内部 CoW 周转槽；同 `WriteBatch` 幂等 `12 B` `MergeOperator` 持久化段位图并每 `4,096` 次变更自动 `Put` 全量底表截断实现 `< 15 ms` 重启恢复，活跃段严禁 `PUNCH_HOLE` 并以读写逻辑掩码防旧数据泄露），`<= 64 KiB` 首写（`v=1`）封口小文件入 `tiny_kv` 列族（`v>=2` 二次持久化或跨档追加立即本机原地升入 `256 KiB` 盘位）；`> 64 KiB` 文件走 `ChunkEngine` 三档槽位（`256 KiB` / `1..32 × 2 MiB` / `64 MiB` + 本机读旧槽拼接的 `2 MiB` 子块级 `Shadow Slot` + 全值 `Put` `64 B` 快路径头与按需 `Extent Run` 尾表），`Head` 按 `32-bit` 子块位图并发过链、拉完客户端数据验完 `CRC32C` 后签发 `SliceSeq` 并携带 `prev_chunk_v` 由 `Tail` 单块内严格按序合并收口 `CommitClean`，`DurableCraq3` 由客户端源头生成 `4 KiB` `CRC32C`（及非对齐边缘 `edge_crc32c`）直通 3 跳落盘并在读坏块时秒切同链副本自愈。
2. **原籍编码 `InodeId`、`xxh3` `Directory Partition` 自动分裂、跨分片 `Quota Grant` 与配额施压 `Trash Entry` 淘汰**：`InodeId = [16-bit HomeShardId | 48-bit LocalSeq]` 原籍终身不动；同机或独立节点组多共识组按 `g{gid}_{raft,state,dir}` 列族物理隔离；大目录支持预分片或在 `local_dentry_count >= 65,536` 时由 `Namespace Group` Leader 后台自动向最轻负载分片触发窄区间 `Freeze-Ship-Switch` 对半分裂（流式分批迁移 `DirEntry` 并递增 `DirPartitionEpoch`，前台 `create` 零报错），各分区 `local_dentry_count` 求和保 `ls` 总数 100% 精确；跨分片 `unlink` 走同批次持久化 `Cross-Shard Outbox` 发件箱异步幂等扣减 `nlink` 并按发送端确认水位单调裁剪去重键 `b"V/"`；跨分片目录树配额通过自适应 **`Quota Grant`** 预批授权本地硬拦 `EDQUOT`（根净空 `< 10%` 自动缩批并召回空闲额度）；开启 `--trash-hours` 时 **`Trash Entry`** 按过期时间戳前缀索引（消除 Raft `apply()` 全表扫描）、支持目录分裂后跨分片恢复，并在配额域写满即将触发 `EDQUOT` 时按 `FIFO` 自动淘汰最老 `Trash Entry` 转入 `Graveyard Inode`（[`ADR-0013`](./adr/0013-cross-shard-metadata-outbox-sagas-and-partition-handoffs.md)、[`ADR-0016`](./adr/0016-adaptive-cross-shard-quota-grants-and-quota-pressure-trash-eviction.md)）。
3. **相对与绝对符号链接（`symlink` / `readlink`）**：`InodeAttr` 原生存储 `FileType::Symlink` 目标路径字节，并在用户态 SDK 侧强制校验容器挂载根边界防路径遍历逃逸。
4. **跨目录硬链接、指数写预留水位、全场景 `O(1)` 免打洞异步截断与两阶段 `Graveyard Inode` 回收**：写前按 `expected_size` 或 `1->8->64->256` 指数窗口推进 `ChunkAllocMap` 预留水位（写者死机租约超时后将超额水位区间交 `Graveyard` 幂等 `FreeChunkIfExists` 清理）；`O_TRUNC` 与非零收缩 `truncate(new_size)` 统一在 Meta `O(1)` 递增 `truncate_seq`（记 `pending_zero_offset`）入 `Graveyard` 后台仅对跨界单 `4 KiB` 扇区 `DIO_OVERWRITE` 覆零并按 `< cutoff_seq` 删旧块；`unlink()` 后 `O(1)` 入持久化 `Graveyard Inode` 队列（改道旧块入 `DeferredChunkReclaimQueue`），先异步释放存储节点盘位，有 `has_stripe_overrides` 时再入 `PurgedInodeBitmap` 交 `CompactionFilter` 静默消键。
5. **节点级非重叠 `Client Session Lease`（`2.5 s < 3.5 s`）、`fsync` 长度栅栏与读写缓冲协同**：显式 `fsync()` 必向 Meta 提交 `CommitWriteBarrier(min_size)` 保断电长度不丢，长开流式写搭 `Mount Daemon` `1 s` 聚合心跳顺风车懒报长度；节点死机 `3.5 s` 自动回收 `writer_count` 恢复 `L1` 缓存并清理孤儿；单写者独占写缓冲期间遇跨机只读打开触发 `< 2 ms` `FlushWriteBuffer`，遇多写者（`1 -> 2`）触发 `< 5 ms` `RevokeWriteBuffer` 降级（失联节点在 `2.5 s` 本地硬自锁后于 `3.5 s` 安全夺权）。
6. **节点级共享 `Mount Daemon`、写期禁缓存双推 `data_generation` `L1` 读缓存与负目录项缓存**：单物理节点默认共享 1 个 `Mount Daemon`；`data_generation` 在拿写租约与关闭封口时双推进（`writer_count > 0` 期间禁入 `L1` 缓存防半成品撕裂），封口文件 `open()` 核对一次流水号后百万次命中本机 SSD `0` 网络请求，配合 `Negative Dentry Cache` 吸收 `import` `ENOENT` 风暴。
