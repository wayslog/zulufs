# `zulufs` 系统架构图集与核心机制说明

本文档与《`zulufs` 总体研发计划书》配套，通过 **7 张架构、时序与状态机图** 详细定义系统的控制/数据流拓扑、`RocksDB` 与 `rasterkv` 可插拔引擎插座、客户端 `/dev/shm` 零拷贝通道、高吞吐随机读与 Checkpoint 突发写协议，以及存储节点单核无锁引擎内部构造。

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
        MetaKV["zulufs-kv 插座 (一期 RocksDB / 可切换 rasterkv)"]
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

---

## 2. 可插拔 KV 存储引擎插座架构（`RocksDB` 优先 + `rasterkv` 适配）

为了在 **不泄露底层数据结构假设** 的前提下同时支持有序 LSM-Tree（**RocksDB**）与基于 Microsoft FASTER 契约的无锁哈希 HybridLog 引擎（自研 **`rasterkv`**），`zulufs-kv` 将接口解耦为 **L1 点存储快照层** 与 **L2 目录命名空间索引层**。

```mermaid
flowchart TD
    subgraph Callers["上层状态机调用方"]
        StorageMeta["zulufs-storage::ChunkMetaStore\n(本地百万级 Chunk 版本/状态/校验表)"]
        MetaRaft["zulufs-meta::MetaStateMachine\n(openraft 日志 / Inode 属性 / ChunkStripe 映射)"]
        MetaDir["zulufs-meta::NamespaceManager\n(目录项 lookup / create / unlink / readdir)"]
    end

    subgraph KvSocket["zulufs-kv 双层抽象插座"]
        L1Trait["L1: KvEngine + Unified KvWriteBatch + LogicalSnapshot\n(async Send: get / put / delete / rmw / commit_batch)"]
        L2Trait["L2: Async DirIndexStore + Batch Dir Ops\n(get_dentry / list_dir[hash_range] / batch.put_dentry & unlink_dentry)"]
    end

    subgraph Implementations["具体存储引擎后端实现"]
        subgraph RocksBackend["RocksDbEngine (一期默认生产实现)"]
            RocksCF["Column Families + 跨层统一 WriteBatch + MergeOperator + 独立 TinyKV"]
            RocksPrefix["大端复合键 [parent_ino_be8][hash16_be2][name]\n支持 Directory Partition 哈希区间扫描与分裂"]
        end

        subgraph RasterBackend["RasterKvEngine (自研 rasterkv v0.2+ 增强插座)"]
            RasterCore["F2Kv 冷热双层哈希索引 + FasterLog 组提交 WAL\nAtomicBatch 跨层原子帧 + .await 前瞬时 TLS 零锁 io_uring + PageDmaGuard"]
            RasterDir["哈希键 (parent_ino, name) O(1) 点查 +\nPagedBag 哈希分桶 4KiB 页链 (63-bit 游标, 1.0x 写放大)"]
        end

        MemBackend["MemoryEngine (DashMap + BTreeMap, 单测与仿真基准)"]
    end

    StorageMeta -->|"100% 纯点操作 + RMW"| L1Trait
    MetaRaft -->|"定长 Chunk (ino, idx) 确定性点键"| L1Trait
    MetaDir --> L2Trait

    L1Trait --> RocksCF
    L1Trait --> RasterCore
    L1Trait --> MemBackend

    L2Trait --> RocksPrefix
    L2Trait --> RasterDir
    L2Trait --> MemBackend
```

### 2.1 消除范围扫描依赖的关键设计：确定性定长块寻址
传统文件系统常将文件的 Extent 存为区间树并在删除/截断时做范围扫描（Range Scan）。`zulufs` 采用固定 **`64 MiB` Chunk** 切分文件：
* 只要读取了 `InodeAttr.size`，文件的总块数即为 `chunk_count = ceil(size / 64 MiB)`。
* 任意字节偏移 `offset` 对应的块元数据键直接由 **`(inode_id_be8, chunk_index_be4)`** 唯一确定（`O(1)` 哈希或点查），截断与删除文件也仅需对确定索引集合执行批量点删——**文件块映射层彻底摆脱了对有序 LSM 迭代器的依赖**，让 `rasterkv` 的无锁哈希索引发挥最大威力。

### 2.2 `zulufs-kv` 核心 Rust Trait 接口规范

```rust
/// 分级持久性与复制策略位（挂载于目录默认继承属性、InodeAttr 与 Chunk 槽位）
#[repr(u8)]
#[derive(Copy, Clone, Debug, Eq, PartialEq, Hash)]
pub enum DurabilityPolicy {
    /// 默认强持久模式（训练数据集、Checkpoint、代码沙箱）：3 副本 CRAQ 链式复制 + 强制落盘同步
    DurableCraq3 = 0,
    /// 软状态极速模式（推理 KVCache 共享池、ETL Shuffle 临时盘）：1 副本条带化、免 fsync、丢失回退重算
    Ephemeral1NoFsync = 1,
}

/// 逻辑表分区（映射为 RocksDB 的 ColumnFamily 或 RasterKV v0.2+ 的 NamespacedKey 域）
#[derive(Copy, Clone, Debug, Eq, PartialEq, Hash)]
pub enum KeySpace {
    RaftMeta,      // Raft Vote / CommittedIndex / Membership
    RaftLog,       // (group_id, log_index_be8) -> EntryPayload
    InodeTable,    // inode_id_be8 ([16b home_shard | 48b seq]) -> InodeAttr (含 nlink、data_generation、Dense|Sparse 块表，0B 文件内联)
    ChunkStripe,   // (inode_id_be8, chunk_idx_be4) -> StripeChainLayout (含 chain_id 与 chain_epoch)
    LockAndOrphan, // Raft 持久化的 InodeLockTable (flock)、OrphanInodeTable、GraveyardInodeQueue 与 PurgedInodeBitmap
    LocalChunk,    // chunk_id_be16 -> LocalChunkMeta (~64B 定长纯索引：chain_epoch、32-bit 子块位图、盘位描述符；4KiB CRC32C 存于段头 16MiB 带外区)
    EphemeralKv,   // 256-bit (ns_id, model_salt, prefix_hash128) -> Tier0DramOrEphemeralRing (免 WAL, 整段秒删)
}

/// L1 + L2 共享原子写批次（使 DirEntry、InodeTable、local_dentry_count 与 RaftMeta 单次组提交落盘）
pub trait KvWriteBatch: Send {
    fn put(&mut self, space: KeySpace, key: &[u8], value: &[u8]);
    fn delete(&mut self, space: KeySpace, key: &[u8]);
    fn rmw(&mut self, space: KeySpace, key: &[u8], op: RmwOp, operand: &[u8]);
    fn put_dentry(&mut self, parent: InodeId, hash16: u16, name: &[u8], entry: &DirEntry);
    fn unlink_dentry(&mut self, parent: InodeId, hash16: u16, name: &[u8]);
}

/// L1：所有 KV 后端必须实现的原生异步无锁点存储（严格无范围扫描，返回 Send Future）
pub trait KvEngine: Send + Sync + 'static {
    type Batch: KvWriteBatch;

    /// 内存命中零挂起直返对齐零拷贝切片；冷盘未命中在 .await 前投递本核 io_uring 并释放 TLS，兼顾 Send 与 0 Mutex
    fn get(&self, space: KeySpace, key: &[u8]) -> impl Future<Output = Result<Option<Bytes>>> + Send;
    fn put(&self, space: KeySpace, key: &[u8], value: &[u8]) -> impl Future<Output = Result<()>> + Send;
    fn delete(&self, space: KeySpace, key: &[u8]) -> impl Future<Output = Result<()>> + Send;

    /// 原地原子读-改-写（对应 RocksDB MergeOperator / RasterKV v0.2 AtomicSpanByte Rmw）
    fn rmw(&self, space: KeySpace, key: &[u8], op: RmwOp, operand: &[u8]) -> impl Future<Output = Result<()>> + Send;

    fn write_batch(&self) -> Self::Batch;
    fn commit_batch(&self, batch: Self::Batch, sync_wal: bool) -> impl Future<Output = Result<()>> + Send;

    /// 注册惰性回收过滤器（仅消费已完成两阶段存储盘位释放的持久化 PurgedInodeBitmap，见 ADR-0009）
    fn register_compaction_filter(&self, space: KeySpace, filter: Arc<dyn KvCompactionFilter>);

    /// 触发本地非阻塞检查点（RocksDB Hardlink Checkpoint / RasterKV F2Kv 异步联合 CPR Checkpoint）
    fn create_local_checkpoint(&self, target_dir: &Path) -> impl Future<Output = Result<CheckpointMeta>> + Send;

    /// 导出/导入一致性逻辑快照（支持同引擎物理快照直传与跨引擎预排序流式导入）
    fn export_logical_snapshot(&self) -> Result<Box<dyn Iterator<Item = Result<SnapshotRecord>> + Send>>;
    fn import_logical_snapshot(&self, stream: &mut dyn Iterator<Item = Result<SnapshotRecord>>) -> Result<()>;
}

/// L2：全异步目录项索引插座（支持 xxh3 16-bit 哈希区间 Directory Partition 枚举与分裂导出）
pub trait DirIndexStore: Send + Sync + 'static {
    fn get_dentry(&self, parent: InodeId, hash16: u16, name: &[u8]) -> impl Future<Output = Result<Option<DirEntry>>> + Send;
    fn list_dir(&self, parent: InodeId, hash_range: std::ops::RangeInclusive<u16>, cursor: u64, limit: usize) -> impl Future<Output = Result<DirPage>> + Send;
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
2. **一次性内存注册与超时 DMA 冷却隔离队列（Quarantine Queue）**：Mount Daemon 一次性 `ibv_reg_mr` 预注册载荷池；若某次远端 RDMA 请求超时切流，对应 Slab 绝不立即重分配给新请求，而是移入冷却隔离队列直至旧 QP 完成硬件错误重置排空，彻底杜绝远端滞留单边 `RDMA_WRITE` 静默写坏新张量。
3. **双平面缓存协同**：未改造工具走标准 FUSE 路径，高吞吐读写走 `zulufs-py` USRBIO 通道；本机 USRBIO 发生文件覆写/重命名/删除时主动同步失效本地缓存并按需通知内核 VFS，避免同机跨平面陈旧读。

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

    R->>R: 查本地 ChunkMetaStore (RocksDB / rasterkv O(1) 点查)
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
    D->>M: CreateInode + 签发条带种子/批量条带 + 单写者写缓冲租约
    M-->>D: 返回原籍 InodeId 与 64 个 Chunk 的 CRAQ Chain 拓扑 (写版本号由各链 Head 按 (ChainEpoch, LocalSeq) 自治签发)

    loop 双缓冲流水线并发刷写 (按 2 MiB Pipeline Sub-block 切片并行推入多条 Chain)
        P->>D: 拷入/直写 /dev/shm Slab 并入队 ior_sq WriteSubBlock
        D->>H: WriteChainReq(chunk_id, version = v, off, len, client_rkey, client_iova)
        H->>P: 单边 IBV_WR_RDMA_READ 从客户端 /dev/shm 拉入 Head AlignedBufferPool
        par Head 本地落盘与向下游转发并行执行
            H->>H: ChunkMetaStore 记 Dirty(v) + io_uring DIO_OVERWRITE 刷入预分配盘区
        and 链式 RDMA 接力至 Mid
            H->>Mid: ForwardChainReq(chunk_id, version = v, head_rkey, head_iova)
            Mid->>H: 单边 RDMA_READ 拉入 Mid AlignedBufferPool
            par Mid 本地落盘与向 Tail 转发并行执行
                Mid->>Mid: ChunkMetaStore 记 Dirty(v) + io_uring DIO_OVERWRITE 刷盘
            and 链式 RDMA 接力至 Tail
                Mid->>T: ForwardChainReq(chunk_id, version = v, mid_rkey, mid_iova)
                T->>Mid: 单边 RDMA_READ 拉入 Tail AlignedBufferPool
                T->>T: io_uring DIO_OVERWRITE 刷盘 + ChunkMetaStore 原子提交 Clean(v)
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

### 6.1 存储节点 Thread-per-Core 内部数据通路
`zulufs-storage` 按物理 NUMA 拓扑将 Worker 线程 1:1 绑定至 CPU 核心、NVMe 硬件队列与网卡 Completion Queue（CQ），全程无跨线程锁争用：

```mermaid
flowchart LR
    subgraph PinnedCore["Storage Worker Thread (1:1 绑核 & NUMA 亲和)"]
        Poller["AdaptiveHybridPoller\n活跃期: 无 syscall 忙轮询 ibv_poll_cq + io_uring CQE\n空闲 >50us: ibv_req_notify_cq 挂入 io_uring 休眠"]

        subgraph ZeroCopyMem["AlignedBufferPool (按 Hop-1/2/3 隔离虚拟通道防死锁)"]
            Buf["Shared DMA Buffer Slot\n同时持有: io_uring buf_index + RDMA ibv_mr (lkey/rkey)"]
        end

        StateMachine["CRAQ 复制状态机 (强制校验 chain_epoch + 32-bit 子块位图)"]
    end

    subgraph LocalStorage["本地持久化与软状态缓存层"]
        Tier0Dram["Tier-0 DRAM 环形缓存池\n(承载热 EphemeralKv 块, 0 SSD 磨损, 温冷异步溢写)"]
        KvMeta["ChunkMetaStore (~64B 定长纯索引, 唯一分配权威)\n+ 物理隔离 TinyKV 实例 (承载 <=64KiB 封口小文件)"]
        subgraph PreallocDisk["ChunkEngine 三档分配容器 (Per-Core 16GiB 分段文件或裸分区)"]
            SB["段头部固定 16MiB 带外 4KiB CRC32C 校验表 (0.1% 开销, 4K随机读 1.0x 零放大)"]
            Extents["三档无尾块混拼底座: 256KiB 子槽 + 1..32x2MiB 中间档串链 + 64MiB 大文件档\n(4层防碎片护栏 + pwrite O(1) 原地拆档 + 4KiB KVCache FIFO 溢写环)"]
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

### 6.2 存储节点 CRAQ Chunk 生命周期状态机

```mermaid
stateDiagram-v2
    [*] --> FreeSlot: "ChunkEngine 预分配物理盘位"
    FreeSlot --> DirtyPending: "Head/Mid 收到 WriteChain(v)\n写入新版本数据并记 Dirty(v)"
    FreeSlot --> CleanCommitted: "Tail 收到首次 WriteChain(v)\n落盘后直接原子记 Clean(v)"

    DirtyPending --> CleanCommitted: "收到下游 WriteAck(v) 或 CommitClean(v)\n在 ChunkMetaStore 原地翻转状态"
    CleanCommitted --> DirtyPending: "收到更高版本覆写 WriteChain(v+1)\n保留旧版 v 可读直至 v+1 提交 (COW Slot 或双槽)"

    DirtyPending --> CleanCommitted: "Chain Healing 链故障修复\n与新 Tail 对齐已提交版本"
    CleanCommitted --> Reclaiming: "Meta 下发异步 GC 回收指令 (unlink/truncate)"
    Reclaiming --> FreeSlot: "清理 ChunkMetaStore 键并归还空闲位图"
```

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
1. **计划内优雅热升级（`SIGHUP`）**：首次挂载标准 `/dev/fuse` 时，`zulufs-mount-pod` 通过 UNIX Socket（`SCM_RIGHTS`）将 `/dev/fuse` `fd` 备份给极简 `zulufs-fd-holder`。滚动升级时，旧 Mount Pod 收到 `SIGHUP` 后先排空在途 `USRBIO` 与内核已出队的 `fpq->processing` 请求，并将打开句柄表（`fh`）、目录游标与分布式 `flock` 会话令牌完整序列化落盘、写入优雅交接标记后退出；新 Mount Pod 取回原 `fd` 与状态文件实现不断流接管。
2. **意外崩溃快速失败保护（严防内核 `D` 状态死锁）**：若旧 Mount Pod 遭遇 `SIGKILL` / OOM / Panic 非正常退出（未写优雅交接标记，内核 `fpq->processing` 残留无法重放的在途请求），`zulufs-fd-holder` 检测到异常退出后**立即主动关闭所持 `/dev/fuse` `fd`**，放行内核 `fuse_abort_conn()` 让受影响调用快速报错重试，绝不让宿主机业务线程永久卡死在不可杀的 `TASK_UNINTERRUPTIBLE` (`D`) 状态。（注：开启 Linux 6.14 `FUSE_URING` 模式时队列与进程私有 `io_uring` 绑定，不启用跨进程 `SCM_RIGHTS` 换环）。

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

    StorageEngine["zulufs-storage (共享 AlignedBufferPool + ChunkEngine + RocksDB/rasterkv)"]

    HFCache --> DurablePath
    TrainCkpt --> DurablePath
    KVOffload -->|"零 Meta 目录树开销"| EphemeralPath
    DurablePath --> StorageEngine
    EphemeralPath --> StorageEngine
```

### 8.1 Tier-0 DRAM + NVMe `Ephemeral1NoFsync` 策略位与轻量 `ChunkKvClient` 设计要点
1. **Tier-0 主机 DRAM 环形缓存池 + 分级无磨损溢写 NVMe（保护闪存寿命）**：当策略为 `Ephemeral1NoFsync` 时，写入优先进入存储节点预注册的 **Tier-0 主机 DDR5 DRAM 环形缓存池**——`80%–90%+` 的高频热前缀 KVCache 直接在高速内存中命中并通过单边 `RDMA_WRITE` 推回（**0% 物理 NAND 闪存擦写损耗**）；内存环达水位线时，后台将 `>= 2 MiB` 温冷块刷入 `ChunkEngine` 盘位，将 `< 2 MiB` 小块（如 `40 KiB` DeepSeek MLA 块）合并刷入 `ChunkEngine` 内置的 **`4 KiB` 对齐 FIFO 溢写环形段**（`1.0x` 空间/写放大，彻底规避 LSM Compaction 擦写风暴）。
2. **`256-bit` 三段式隔离键、热点多副本扩读与时间有界 DMA 读租约**：采用定长 `32 Bytes` **`(KvNamespaceId: u64, ModelLayoutSalt: u64, PrefixHash128: u128)`** 寻址——`KvNamespaceId` 由单机共享 `Mount Daemon` 在 `USRBIO Session` 层按容器权限强制注入，`ModelLayoutSalt` 绑定模型版本/精度/TP 拓扑（刚好吃掉 `Tier-0` 头部 `64B` DMA 对齐填充位，实质 `0 Bytes` 额外内存开销，根除跨模型读串与多租户提示词投毒）；支持热点前缀 `K=2..3` 哈希偏移多副本对冲读与微秒级无锁读租约（`dma_lease_until_tsc`）。

### 8.2 面向海量小文件、HuggingFace Hub 与 Agent 沙箱的六项关键增强
1. **`zulufs-meta` 零文件数据承载 + 存储节点物理隔离 `TinyKV (<= 64 KiB)` 与三档 `ChunkEngine`**：彻底废除元数据节点内联文件数据（根除小文件塞爆 Meta 而 Storage 空置风险，`CreateFile` 顺带签发 `Chunk 0` 条带种子保持 1 跳开写）；`<= 64 KiB` 封口小文件存入存储节点物理隔离的 `TinyKV` 实例（带 `64B` 对齐 `4 KiB` `CRC32C` 头与版本键，不污染 `64B` `LocalChunkMeta` 内存池）；`> 64 KiB` 文件禁多块 KV 尾块拼接，走 `ChunkEngine` 三档槽位（`256 KiB` 子槽 / `1..32 × 2 MiB` 中间档无拷贝追加串链 / `64 MiB` 大文件档 + 4 层防碎片护栏）。
2. **原籍编码 `InodeId` 与 `xxh3` 哈希区间 `Directory Partition` 动态分裂**：`InodeId = [16-bit HomeShardId | 48-bit LocalSeq]` 原籍终身不动；单扁平大目录支持策略预分片或满 `65,536` 项按 `xxh3` 16-bit 哈希区间自动对半分裂（每次仅迁 `~1.34 MiB` `DirEntry`），各分区 `local_dentry_count` 求和保障 `ls` 总数 100% 精确。
3. **相对与绝对符号链接（`symlink` / `readlink`）**：`InodeAttr` 原生存储 `FileType::Symlink` 目标路径字节，并在用户态 SDK 侧强制校验容器挂载根边界防路径遍历逃逸。
4. **跨目录硬链接、持久化 `Orphan Inode` 与两阶段 `Graveyard Inode` 秒删回收**：`unlink()` 使 `nlink == 0` 且句柄关完后 `O(1)` 移入持久化 `Graveyard Inode` 队列，后台按 `Dense | Sparse(RoaringBitmap)` 先异步释放存储节点盘位，全部确认后再移入持久化 `PurgedInodeBitmap` 交由 `CompactionFilter` 静默消键（零存储盘位泄漏、零百万条 Raft 墓碑）。
5. **纳入 Raft 状态机持久化的租约文件锁（`flock`）与多写者缓冲降级**：`InodeLockTable` 持久化于 Raft 状态机防切主脑裂；单写者享客户端写缓冲，多写者并发打开时自动刷空降级为无缓冲直通写。
6. **节点级共享 `Mount Daemon`、`Close-to-Open` 本地 NVMe `L1` 读缓存与负目录项缓存**：单物理节点默认共享 1 个 `Mount Daemon`，本地 NVMe `L1` 读缓存按 `(InodeId, data_generation, chunk_idx)` 在 `open()` 时核对一次修改流水号（后续命中本机 SSD `0` 网络请求），配合 `Negative Dentry Cache` 吸收 `import` `ENOENT` 风暴。
