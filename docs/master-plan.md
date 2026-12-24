# `zulufs` 总体研发计划书（Master Engineering Plan）

> [!IMPORTANT]
> **核心战略拍板**：`zulufs` 定位于基于 **Rust (Edition 2024)** 构建的**零树外内核模块（Zero Out-of-Tree `.ko`）、云原生用户态高性能分布式全闪文件系统**。
> 1. **元数据与本地 KV 底座**：采用**零外部数据库依赖的嵌入式 Multi-Raft 架构（方案 A）**，底层构建双层可插拔 KV 存储引擎插座（`zulufs-kv`），**一期优先落地 `RocksDB` 生产实现，同时原生适配自研 `rasterkv`（FASTER HybridLog 架构）插座**。
> 2. **一期核心攻坚场景**：全力打穿 **AI 多模态/分片数据集高吞吐随机读** 与 **千卡大模型分布式 Checkpoint 突发并发写** 两大极限 I/O 路径。

---

## 1. 项目目标、边界与北极星指标（SLOs）

### 1.1 一期核心业务场景（P0 Scope）

| 目标场景 | 典型负载特征 | `zulufs` 核心技术抓手 |
| :--- | :--- | :--- |
| **场景 A：AI 训练高吞吐随机读** | 数亿 `10 KiB–4 MiB` 多模态样本跨 Epoch 全局 Shuffle 随机读；百 GiB `Parquet` / `SafeTensors` 高并发 Byte-Range 读取；PyTorch `DataLoader(num_workers=N)` 多进程 `fork()` | `/dev/shm` 共享内存无锁环（**USRBIO**）绕过 VFS 锁与拷贝；守护进程隔离 RDMA MR 免疫 `fork()`；**CRAQ `Read-Any`** 让 3 副本聚合读带宽 3 倍线性叠加 |
| **场景 B：大模型 Checkpoint 突发写** | 千卡/万卡同步触发，数千训练进程在 `<10–30 秒` 窗口内并发倾泻数百 GiB 至数 TiB 状态分片，随后原子发布可见 | 批量预分配 `64 MiB` Chunk Stripe 削减 99% 元数据 RPC；服务端预分配文件 **`DIO_OVERWRITE`** 消除 XFS/ext4 `i_rwsem` 锁；**CRAQ 链式 RDMA 流水线** 单跳无放大落盘 + 强制 `fsync` + 原子 `rename` 提交 |
| **架构预留 C：推理 KVCache 软状态池与轻量 Chunk KV** | 生产 `~12:1` 高读写比、`40 KiB–80 MiB` 前缀/分层块、热点公共前缀并发读、高频 TTL 淘汰 | **`256-bit` 三段式隔离键（守护进程强注入租户域 + 模型盐值 + 前缀哈希）**；**Tier-0 主机 DRAM 环形缓存池（0 SSD 磨损）+ 温冷块异步溢写 NVMe（`< 2 MiB` 块合并入 `4 KiB` FIFO 环形段，`>= 2 MiB` 入物理盘位）**；支持热点前缀 `2–3` 副本扩读与无锁 **DMA 读租约** |
| **架构预留 D：HF Cache 与 Agent 沙箱完整 POSIX 语义** | HuggingFace Hub 缓存依赖相对软链接与文件锁；`uv`/`pnpm` 沙箱依赖跨目录硬链接；单扁平目录千万小文件与 Python 启动 `ENOENT` `stat` 风暴 | **`xxh3` 哈希区间 `Directory Partition`（支持策略预分片与超阈值自动分裂）**；原生 **`symlink`/`readlink`、硬链接 `link`、持久化 `flock`、两阶段 `Graveyard Inode` 秒删回收、原子 `rename`** 及 **Negative Dentry Cache** |

### 1.2 一期明确不做（Non-Goals for v0.1–v0.3）

为防止架构发散拖慢核心数据面交付，以下特性明确延后至二期（v0.4+）：
* **暂不建设存量 S3/OSS 反向透明缓存层**：一期以管理裸金属/K8s 本地 NVMe 全闪池为主存储（Primary All-Flash Pool），冷数据对象存储异步分层（Tiering）留待 v0.4。
* **暂不引入在线分布式纠删码（EC）**：一期采用 **CRAQ 3 副本链式复制** 换取极致读放大红利与无 RMW 突发写延迟；PB 级冷温块转 `ISA-L` EC 留待后台离线任务。
* **暂不支持多客户端对同一文件重叠字节区间的并发 POSIX 写锁**：AI 训练与 Checkpoint 遵循“单文件/分片单写者（Write-Once / Append）+ 原子 `rename` 发布 + 多读者强一致并发读”，无需引入 Lustre LDLM 式重型分布式字节范围锁。

### 1.3 核心量化性能指标（Target SLOs）

* **单客户端极限吞吐（USRBIO 路径）**：单节点跑满 `200Gbps` RDMA 网卡线速（持续读 `>= 22 GiB/s`）；4K–64K 随机读突破 `/dev/fuse` 400K IOPS 上限，单机达到 **`>= 1,200K IOPS`**；客户端 CPU 开销 **`<= 0.4 Core / GiB/s`**。
* **单存储节点效率**：Thread-per-Core 引擎跑满整机 NVMe 阵列与双口 200G/400G 网卡物理极限；空闲状态下通过自适应混合轮询进入事件休眠，**空载 CPU 占用 `< 1%`**。
* **集群复制加速比**：3 副本 CRAQ 模式下，集群聚合随机读带宽达到单副本模式的 **`2.7x–3.0x`**；Checkpoint 并发写达到网卡/NVMe 物理瓶颈的 **`85%+`** 有效吞吐。
* **元数据延迟（嵌入式 Raft + 本地 KV）**：热路径单跳 `getattr` / `lookup` 中位延迟 **`< 300 µs`**（客户端负目录项缓存命中 `< 5 µs`）；`create` / 原子 `rename`（同分片 Raft 提交）中位延迟 **`< 1.5 ms`**。
* **长尾延迟与 AI 业务层达标红线**：万卡同步栅栏敏感的单请求 `P99.99` 尾延迟受控（无 Compaction 断流毛刺）；MLPerf Storage v2.0 训练负载达成 **`AU >= 90%`**（`CosmoFlow >= 70%`），KVCache 块读取 **`P50 < 15 ms`、`P99 < 30 ms`**。

---

## 2. 核心架构拍板与 `RocksDB` / `rasterkv` 插座设计

### 2.1 为什么设计“双层 KV 插座”而非简单套一层 `scan_prefix`？

在 `zulufs` 中，嵌入式 KV 引擎同时服务于两个截然不同的子系统：
1. **存储节点本地块元数据（`zulufs-storage::ChunkMetaStore`）**：记录本机数百万个物理 Chunk 的 `{ version, craq_state (Clean/Dirty), length, checksum, disk_offset }`。**100% 纯点查（Point Lookup）+ 原地状态翻转（Upsert / RMW）+ 快照持久化**，完全不需要范围扫描。
2. **元数据节点 Raft 状态机（`zulufs-meta::MetaStateMachine`）**：持久化 `RaftLog`、`InodeAttr`、`ChunkStripeMap` 以及目录项 `DirEntry`。其中前两者与定长块映射（已知 `file_size` 即可按 `(inode_id, 0..chunk_count)` 确定性点查）均为点操作，唯独 **`readdir` 目录遍历** 需要按父目录枚举子项。

由于 **RocksDB** 是有序 LSM-Tree（天然支持字节序前缀迭代器，但存在后台 Compaction 写放大与抢占 NVMe 带宽毛刺），而自研 **`rasterkv`** 遵循 Microsoft FASTER 契约（基于 Epoch 并发保护的无锁哈希索引 + 内存/磁盘 HybridLog + 原子 `Rmw` + 异步 CPR Checkpoint，点查与原地更新吞吐极高、无 LSM Compaction 干扰，但原生哈希索引并非字典序树），`zulufs-kv` 采用 **“基础点引擎 + 语义索引能力分层”** 的插座架构：

| 抽象层级 | 核心 Trait 名称 | 职责定义 | `RocksDbEngine`（一期默认实现） | `RasterKvEngine`（预留插座实现） |
| :--- | :--- | :--- | :--- | :--- |
| **L1：核心点存储与快照层** | `KvEngine` / `KvWriteBatch` / `LogicalSnapshot` | 原生 `async`（返回 `Send` Future，严格无范围扫描）点查 `get`、`put`、`delete`、原子 `rmw`、L1/L2 共享跨键原子批提交、惰性 `CompactionFilter` 与快照恢复 | Column Family 隔离 + `WriteBatch` + `MergeOperator` + RocksDB 硬链接 `Checkpoint` | **`rasterkv v0.2+`（`FasterKv`/`F2Kv` 冷热双层索引 + `FasterLog` 组提交 WAL + `AtomicBatch` + `.await` 前瞬时借用 TLS 无锁 `io_uring` + `CompactionFilter`，详见 [rasterkv-enhancement-spec.md](./rasterkv-enhancement-spec.md)）** |
| **L2：目录与命名空间索引层** | `DirIndexStore` + `KvWriteBatch` 目录扩展 | 全 `async` `get_dentry`、按 `xxh3` 16-bit 哈希区间 `list_dir` 与分裂导出；目录写操作（`batch.put_dentry`/`unlink_dentry`）并入 L1 同一 `KvWriteBatch` 原子落盘 | 复合大端键 `[parent_ino_be8][hash16_be2][name]` + `PrefixExtractor` 区间迭代 | 点查走 `(parent_ino, name)` $O(1)$ 哈希键；`list_dir` 走按虚拟哈希桶组织的 **`PagedBag` 定长 `4 KiB` 页链**（Seqlock 原地填槽、`63-bit` `[15-bit hash_pos \| 32-bit page_seq \| 16-bit slot_idx]` 稳定游标） |

> [!TIP]
> **这种分层带来的直接工程收益**：存储节点的 `ChunkMetaStore` 只依赖 **L1 `KvEngine`**，后续接入 `rasterkv` 时无需任何目录扫描垫片即可直接替换 RocksDB，彻底消除存储节点在 Checkpoint 突发写入期间被 RocksDB LSM Compaction 抢占数据盘 IOPS 的顽疾！

### 2.2 其他关键技术选型锁定

* **异步 I/O 与线程模型**：采用 **Thread-per-Core 绑核共享无锁 Reactor**。底层基于 `tokio-rs/io-uring`（Linux 生产数据面）并提供 `kqueue`/线程池兼容后端（保障 macOS 本地开发编译与逻辑单测闭环）；严禁在数据面热路径使用跨核 `Arc<Mutex<...>>`。
* **统一零拷贝内存池（`AlignedBufferPool`）**：进程启动时分配 4KiB/2MiB 对齐固定内存块，**同一块物理内存同时注册为 `io_uring` `Fixed Buffers` 与 RDMA `ibv_mr`**，实现“NVMe 盘 $\leftrightarrow$ 主机对齐池 $\leftrightarrow$ RDMA 网卡”全程零字节 CPU 拷贝。
* **安全高效的数据面 RDMA 方向**：所有大块数据（`64 KiB–4 MiB`）采用 **“客户端暴露共享内存窗口临时/预注册 MR (`rkey`, `iova`)，由存储节点主动发起单边 `IBV_WR_RDMA_WRITE`（读请求）或 `IBV_WR_RDMA_READ`（写请求）”**。存储节点永远不向客户端暴露整机磁盘缓存的 `rkey`，兼顾零拷贝与多租户内存安全，且存储节点可在本地 `io_uring` CQE 完成瞬间在同一核直接链式下发 `RDMA_WRITE`。
* **跨平台网络回退**：抽象 `Transport` Trait，同时实现 `TcpTransport`（本地开发、CI 混沌测试、RoCEv2 异常保底）与 `RdmaTransport`（基于 `rdma-mummy-sys`）。

---

## 3. Cargo Workspace 仓库模块规划

项目将从当前的单包结构升级为如下 **10-Crate Workspace** 拓扑，严格隔离硬件平台依赖（FFI / Linux ABI）与纯状态机算法逻辑：

```text
zulufs/
├── Cargo.toml                  # Workspace 根配置（统一依赖版本与 feature 开关）
├── crates/
│   ├── zulufs-common/          # 基础原语：InodeId/ChunkId、CRAQ 版本号、错误码、零拷贝 Wire 帧头
│   ├── zulufs-kv/              # 可插拔 KV 插座：KvEngine / DirIndexStore Trait + Memory / RocksDB / RasterKV 适配层
│   ├── zulufs-io/              # 跨平台 Reactor（Linux io_uring + macOS fallback）、AlignedBufferPool、混合轮询器
│   ├── zulufs-transport/       # 网络传输层：Control RPC + Bulk RMA 抽象（TcpTransport + RdmaTransport）
│   ├── zulufs-meta/            # 嵌入式元数据集群：基于 openraft 的 Multi-Raft 分片、Chunk 分配器、目录树事务
│   ├── zulufs-storage/         # 存储节点引擎：预分配 ChunkEngine (DIO_OVERWRITE)、ChunkMetaStore、CRAQ 链状态机
│   ├── zulufs-client/          # 客户端核心内核：拓扑缓存、CRAQ Read-Any 选路、智能预读、Checkpoint 流水线写缓冲
│   ├── zulufs-usrbio/          # /dev/shm 共享内存无锁环（ior/iov）协议与客户端/守护进程双端环形队列实现
│   ├── zulufs-fuse/            # POSIX 挂载前端：基于 fuse-backend-rs（标准 /dev/fuse + Linux 6.14 FUSE_URING 扩展）
│   └── zulufs-cli/             # 统一二进制入口（meta/storage/mount 守护进程、集群管理 CLI、zulufs-bench 压测工具）
└── bindings/
    └── zulufs-py/              # PyO3 原生 Python SDK（零拷贝 Tensor/Buffer 读取、DataLoader Dataset、Checkpoint Writer）
```

---

## 4. 五阶段研发路线图与验收里程碑（Roadmap & Milestones）

### M1：存储引擎插座与单机三档块底座（预计第 1–3 周）
* **核心交付物**：
  1. 完成 Cargo Workspace 拆分与 CI 流水线（macOS + Linux 双平台编译测试），在 `zulufs-common` 固化原籍编码 **`InodeId = [16-bit HomeShardId | 48-bit LocalSeq]`**、`InodeAttr`（含 `nlink`、`data_generation`、`Dense(u32) | Sparse(RoaringBitmap)` 块索引，**`0 Bytes` 元数据内联文件数据**）、`ChunkVersion(ChainEpoch, LocalSeq)`、`256-bit` `ChunkKvKey` 与 `DurabilityPolicy`。
  2. 完成 `zulufs-kv` 全 `async + Send` 双层共享 `KvWriteBatch` Trait 定义，交付 **`MemoryEngine`**、生产级 **`RocksDbEngine`**（含 Column Families、L1/L2 统一原子 `WriteBatch`、硬链接 `Checkpoint` 及物理隔离型 `TinyKV` 实例/CF 支持）及 **`RasterKvEngine` 插座骨架（并行推进 `rasterkv v0.2+` 改造）与统一契约测试集**。
  3. 完成 `zulufs-io::AlignedBufferPool` 与**存储节点三档底座 `zulufs-storage::ChunkEngine` + 隔离 `TinyKV`**（详见 [`ADR-0002`](./adr/0002-unified-power-of-two-chunk-engine-and-inline-small-files.md) 与 [three-tier-storage-evaluation.md](./three-tier-storage-evaluation.md)）：每绑核 Worker 独占 `16 GiB` 分段容器并在段头预留独立 **`16 MiB` 带外 `4 KiB` `CRC32C` 校验区**（使 `LocalChunkMeta` 瘦身为固定 `~64 Bytes` 并作为唯一持久化分配权威）；**极小档（`<= 64 KiB` 封口小文件）** 存入物理隔离的 `TinyKV`（带 `64B` 对齐 `4 KiB` `CRC32C` 头与 `(chunk_id, ver_be8)` 版本键）；**`> 64 KiB` 文件禁多块 KV 尾块拼接**，由 `ChunkEngine` 预写零盘位承载（`(64 KiB, 2 MiB]` 走 `256 KiB` 子槽，`(2 MiB, 64 MiB)` 走 `1..32 × 2 MiB` 中间档无拷贝追加串链，`64 MiB` 走大文件档并配齐 4 层防碎片护栏与 `< 2 MiB` KVCache `4 KiB` FIFO 溢写环形段）。
* **里程碑验收门槛（Exit Criteria）**：
  * `RocksDbEngine` 100% 通过点查、并发 RMW、L1/L2 共享原子批处理、哈希区间目录分页枚举、快照恢复契约测试。
  * Linux 单盘基准测试中，`ChunkEngine` 带带外 `4 KiB` `CRC32C` 校验的 4K 随机读 IOPS 与 1M 顺序写带宽达到裸盘 `fio` 物理极限的 **90% 以上**。

### M2：双模传输栈与零内联嵌入式 Meta 集群（预计第 4–6 周）
* **核心交付物**：
  1. 完成 `zulufs-transport`：先打通 `TcpTransport` 全链路 RPC + Bulk 数据帧，随后基于 `rdma-mummy-sys` 完成 `RdmaTransport`（连接管理、预注册 MR 绑定、单边 `RDMA_READ`/`RDMA_WRITE`、自适应混合轮询器 `ibv_poll_cq` + `io_uring` 休眠唤醒）。
  2. 完成 `zulufs-meta` 一期（基于 `openraft` + `zulufs-kv` RocksDB，**`0 Bytes` 用户文件数据承载**）：实现 `PlacementGroup`（存储节点心跳、容量水位、发布全网缓存的轻量 `ChainTable`）与 `NamespaceGroup`（`mkdir`/`create`/`lookup`/`getattr`/`unlink`、**`CreateFile`/`LookupOpen` 直接返回 `Chunk 0` 条带种子与单写者写缓冲租约（多写者打开时自动刷空降级为直通写）**、`Directory Partition` `xxh3` 16-bit 哈希区间底座、软链接 `symlink`/`readlink`、硬链接 `link`、Raft 持久化的 `InodeLock` 与 `OrphanInode`、以及**两阶段 `Graveyard Inode` 块回收器**——先异步释放存储节点盘位，全确认后再入持久化 `PurgedInodeBitmap` 交由 `CompactionFilter` 惰性消键）。
* **里程碑验收门槛（Exit Criteria）**：
  * 在 macOS 本地可通过 `TcpTransport` 启动 3 Meta + 3 Storage 进程完成端到端极小文件（`TinyKV`）与大块（`ChunkEngine`）读写及两阶段秒删回收闭环。
  * 在 Linux RDMA 双机环境，单边 `1 MiB` 块传输打满网卡物理线速 **90%+**，且人为注入 RDMA 断链后可在 `<500 ms` 内自动降级至 `TcpTransport` 不丢请求。

### M3：CRAQ 强一致链式复制与 Checkpoint 突发写管线（预计第 7–9 周）
* **核心交付物**：
  1. 在 `zulufs-storage` 落地加固版 **CRAQ 链式复制状态机**：
     * **隔离、版本号自治与防撕裂**：全链路 RPC 强制校验 **`chain_epoch` 隔离令牌**；由 **`Chain Head` 自治签发单调递增 `ChunkVersion = (ChainEpoch, LocalSeq)` 并串行化同块并发写（0 `zulufs-meta` 写热路径开销）**；`LocalChunkMeta` 内置 `32-bit` 子块有效位图防 `2 MiB` 流水线半途崩溃物理撕裂；`AlignedBufferPool` 按 `Hop-1/2/3` 划分独立保底虚拟通道配额防循环死锁；`64 MiB` 大盘位遭遇局部 `pwrite` 时支持 `O(1)` 零拷贝原地拆解为 `32 × 2 MiB` 中间档 CoW。
     * **写入链**：`Client -> Head (落盘 Dirty v+1) -> Mid (落盘 Dirty v+1) -> Tail (落盘 Clean v+1)` 流水线接力，严格保障上游本地 `Dirty` 持久化完成后才回传 `WriteAck` 并异步下发 `CommitClean(v+1)`。
     * **读取链与对冲读**：客户端直连任意干净副本（`Read-Any` + 越过动态 `P99` 阈值的**微秒级 Hedged Read 对冲读**）；并发写期间若命中 `Dirty`，向 `Tail` 微批查询 `QueryCommittedVersion`（若本地尚未收齐该版本则安全回退由 `Tail` 传数）。
     * **故障自愈与后台巡检**：Meta 检测到节点失联后递增 `chain_epoch` 重编链条增量追赶，并在存储节点内置低优 **后台静默坏块巡检器（Background Scrubber，统一覆盖段头 `CRC32C` 表与 `TinyKV` 校验头）**。
  2. 落地 `zulufs-client` **Checkpoint 突发写优化管线**：基于 `ChainTable` 条带种子或批量预分配租约、客户端双缓冲流水线并发刷入多条 CRAQ 链、以及 `write(.tmp) -> flush_chain -> atomic_rename` 快速发布语义。
* **里程碑验收门槛（Exit Criteria）**：
  * 3 副本集群聚合随机读带宽达到单副本的 **`2.7x+`**。
  * 确定性故障注入测试（随机强杀读写进行中的 Head、Mid 或 Tail 节点）达成 **零陈旧读（Linearizable Read）与零已确认写丢失**。

### M4：节点共享双平面客户端（FUSE + `/dev/shm` USRBIO）与 PyTorch SDK（预计第 10–12 周）
* **核心交付物**：
  1. 落地会话隔离的 `zulufs-usrbio`：默认**每物理计算节点运行单一共享 `Mount Daemon`**（跨容器共享 RDMA 连接池、`ChainTable` 与本地 NVMe `L1` 读缓存），每个客户端会话/容器通过 UNIX Socket 建立独立 `/dev/shm` 微型无锁环（`0600` 隔离 + `EPOLLHUP` 崩溃即时回收 Slab + 超时 `Quarantine Queue` 硬件排空隔离）。
  2. 落地 `zulufs-fuse`：基于 `fuse-backend-rs` 与 `zulufs-usrbio` 共存于同一 `Mount Daemon`，可选本地 NVMe **`L1` 只读块缓存采用 `(InodeId, data_generation, chunk_idx)` `Close-to-Open` 修改流水号校验键**（`open()` 核对一次流水号，后续命中本机 SSD 全程 `0` 网络请求）；完整支持 **`symlink`/`readlink`、`link` 硬链接、`flock` 文件锁** 及按目录分区世代校验的 **Negative Dentry Cache**。
  3. 落地 `zulufs-py`（`PyO3`）：提供 `ZulufsClient.pread_into(buffer)` 零拷贝直填 PyTorch Pinned `Tensor` / `bytearray`、`fork()` 惰性建连的 `ZulufsDataset`，以及多进程并发 `ZulufsCheckpointWriter`。
* **里程碑验收门槛（Exit Criteria）**：
  * PyTorch `DataLoader(num_workers=16, persistent_workers=True)` 连续压测 10 个 Epoch 全局随机读，零 `fork()` RDMA 内存映射错误，单机 64K 随机读吞吐较标准 FUSE 提升 **`3 倍以上`**。
  * 标准 POSIX 工具、**HuggingFace Hub 缓存（`symlink` + `flock` + 原子 `rename`）、`uv`/`pnpm` 硬链接虚拟环境构建**及 `SafeTensors` 流式加载通过 FUSE 挂载点 100% 兼容运行；开启负目录项缓存后并发 `import torch` 元数据 RPC 削减 **`90%+`**。

### M5：`rasterkv v0.2+` 引擎正式插拔、Tier-0 DRAM+NVMe `ChunkKV`、Multi-Raft 目录分裂与 K8s CSI（预计第 13–16 周）
* **核心交付物**：
  1. **正式接入改造后的 `RasterKvEngine`（`rasterkv v0.2+`）**：基于新增的 `FasterLog` 组提交 WAL、L1/L2 统一 `AtomicBatch`、`F2Kv` 冷热双层索引、`PagedBag` 哈希分桶页链、`CompactionFilter`、`PageDmaGuard` 与 `.await` 前瞬时借用 TLS 无锁 `io_uring` 驱动实现 `zulufs-kv` 插座，在 `zulufs-storage` 与 `zulufs-meta` 全面验证吞吐与 `P99.99` 尾延迟。
  2. **暴露 `256-bit` 隔离键与 Tier-0 主机 DRAM 缓存池的轻量 `Chunk KV API`**：采用 **`(KvNamespaceId, ModelLayoutSalt, PrefixHash128)` `256-bit` 三段式隔离键**（`Mount Daemon` 按会话强制注入租户域，根除跨模型读串与跨租户投毒且 `0 Bytes` 额外对齐开销）；服务端采用 **“Tier-0 主机 DRAM 环形缓存池（0 SSD 擦写损耗）+ 温冷块异步溢写 NVMe（`< 2 MiB` 块合并入 `ChunkEngine` `4 KiB` 对齐 FIFO 环形段，`>= 2 MiB` 块入 `2M/64M` 盘位）”**，内置热点前缀 `2–3` 副本哈希扩读与无锁 **DMA 读租约（`dma_lease_until_tsc`）**。
  3. **`zulufs-meta` Multi-Raft 水平分片与 `Directory Partition` 动态分裂**：支持多 `NamespaceGroup` 扩展、单大目录预分片策略（`zulufs.dir_shards = 2^k`）及单分区满 `65,536` 项按 `xxh3` 16-bit 哈希区间自动对半分裂（仅迁 `~1.34 MiB` `DirEntry`，`Inode` 留原籍 `HomeShardId` 不动，各分区 `local_dentry_count` 求和保障 `ls` 总数 100% 精确）；落地跨分片祖先路径防环 `rename`、目录硬配额、延迟回收站（`--trash-hours`）与分布式孤儿块对账 GC。
  4. **云原生 CSI 与安全平滑热升级**：交付 K8s CSI Driver（独立 Mount Pod + 优雅 `SIGHUP` 状态落盘 `SCM_RIGHTS` 热升级；若遇旧守护进程意外崩溃未写交接标记，`fd-holder` 立即主动关闭 `fd` 触发快速失败，严防内核 `fpq->processing` 永久 `D` 状态死锁），并在 Linux `>= 6.14` 节点提供可选 `FUSE_URING` 高速模式（明确标注与 `SCM_RIGHTS` 互斥）。
* **里程碑验收门槛（Exit Criteria）**：
  * K8s 环境中滚动热升级 Mount Pod 镜像，正在执行训练读与 Checkpoint 写的业务 Pod **零报错、零中断**。
  * 输出 `RocksDB` vs `rasterkv` 在相同硬件下的吞吐、内存占用与 p99.9 尾延迟对比基准报告。

---

## 5. 标准性能验收与基准压测矩阵（Confirmed Benchmark Suite）

参考 [docs/ai-workload-io-survey.md](./ai-workload-io-survey.md) 的六维 I/O 表征与双层耦合指标体系，`zulufs` 锁定以下 **四维组合基准套件** 作为各里程碑的强制验收标尺（摒弃单一 POSIX `fio` 均值口径）：

| 验证维度 | 标准基准工具与负载配置 | 核心观测指标与强制达标红线（Pass Criteria） |
| :--- | :--- | :--- |
| **1. 零拷贝数据面微基准**<br>（`usrbio-fio` & `kv-bench`） | 自定义 `zulufs-usrbio` `fio` 引擎插件 + `zulufs-bench` + `zulufs-kv` 契约压测 | • 4K/64K/2M 随机与顺序读写 IOPS 及单机 200G/400G 线速比（`>= 90%`）<br>• 客户端 CPU 核耗 **`<= 0.4 Core / GiB/s`**<br>• **`P50 / P99 / P99.9 / P99.99`** 完整长尾延迟分位谱（对比 `RocksDbEngine` vs `RasterKvEngine`） |
| **2. 目录与启动元数据风暴**<br>（`mdtest` & `import` Storm） | HPC 标准 **`mdtest`**（独立目录 vs 同共享目录）+ 多进程并发 Python `import torch` 仿真器 | • 共享与独立目录并发 `create` / `stat` / `unlink` / `rename` / `link` / `symlink` `ops/s`<br>• 负目录项缓存（Negative Dentry Cache）对 `ENOENT` 查找风暴的拦截率（`>= 90%`）与启动耗时 |
| **3. 行业标准 AI 训练与 Checkpoint**<br>（**`DLIO` / `MLPerf Storage v2.0`**） | • **训练流**（强制数据集 **`>= 5x` 客户端累计 DRAM** 反缓存铁律）：`3D-UNet` (~146MB)、`ResNet50`、`CosmoFlow` (~2MB)<br>• **大模型 Checkpointing**：`Llama3-8B / 70B / 405B`（**每次写完成前强制 `fsync` 落盘**，禁止恢复读命中客户端缓存） | • **业务层有效指标**：`3D-UNet` 与 `ResNet50` 达成 **`AU >= 90%`**，`CosmoFlow` 达成 **`AU >= 70%`** 下的最大支撑模拟加速器卡数（Max GPUs）<br>• **Checkpoint 指标**：分片并发保存总耗时（`s`）/持续写带宽（`GiB/s`）与恢复耗时/读带宽 |
| **4. 推理冷启动、KVCache 与混沌线性化**<br>（`SafeTensors` + `ChunkKV` + Chaos） | • `1-to-N`（$N=16\text{--}64$）并发流式加载 `SafeTensors` 权重<br>• `ChunkKvClient` `~12:1` 读写比（`8–80 MiB` 块）+ 后台高频 TTL GC 删除干扰压测<br>• CRAQ / Raft 随机杀节点与断网混沌校验 | • CRAQ `Read-Any` 3 倍扩读加速比（`>= 2.7x`），百 GB 权重冷启动 `Time-to-Ready < 5–10 s`<br>• KVCache 并发 GC 下读取延迟 **`P50 < 15 ms`、`P99 < 30 ms`**（不跌落 GPU 重算悬崖）<br>• `DurableCraq3` 故障注入 **100% 线性化读（零陈旧读、零已确认写丢失）** |

---

## 6. 核心工程风险与缓解预案（Risk Register）

1. **客户端 `/dev/shm` 预注册缓冲池耗尽死锁（SHM Arena Starvation）**
   * *风险*：数千并发 Checkpoint 写或深度预读占满固定大小的 RDMA 预注册共享内存块。
   * *对策*：`zulufs-usrbio` 采用基于配额的水位背压（Watermark Backpressure）与独立读写 Slab 分区，满载时在无锁环入队侧平滑阻塞让出，严禁动态触发未受控的 `ibv_reg_mr` 风暴。
2. **CRAQ 突发写期间的热点块 `Tail` 版本查询放大**
   * *风险*：若同一块被高频覆写同时又被大量客户端并发读取，`Dirty` 状态会触发大量向 `Tail` 询问最新版本的 RPC。
   * *对策*：AI 训练样本与 Checkpoint 分片天然是 **Write-Once-Read-Many（写完即 Clean，极少读写同一未封口块）**；对极少数读写并发块，存储节点在本地对 `Tail` 版本查询做 `50 µs` 微批合并（Request Coalescing）。
3. **RoCEv2 网络微突发丢包或 PFC 死锁导致 RC 队列挂死**
   * *对策*：`zulufs-transport` 为每个 RDMA 端点维护轻量级心跳与超时熔断器；一旦 RC QP 连续超时，立即将该连接流量无缝切换至同节点的 `TcpTransport` 保活并异步重建 QP，杜绝训练任务因单张网卡抖动直接崩溃。
4. **`RocksDB` 与 `rasterkv` 快照文件格式不互通**
   * *对策*：`openraft` 跨节点传输 Snapshot 时，统一序列化为引擎无关的流式逻辑快照格式（`ZulufsLogicalSnapshot`：紧凑编码的 KV Record Stream + Zstd 校验块），使同一 Raft 组内甚至可以混合运行 `RocksDbEngine` 节点与 `RasterKvEngine` 节点进行灰度滚动替换！
