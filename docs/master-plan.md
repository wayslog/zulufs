# `zulufs` 总体研发计划书（Master Engineering Plan）

> [!IMPORTANT]
> **核心战略拍板**：`zulufs` 定位于基于 **Rust (Edition 2024)** 构建的**零树外内核模块（Zero Out-of-Tree `.ko`）、云原生用户态高性能分布式全闪文件系统**。
> 1. **元数据与本地 KV 底座**：采用**零外部数据库依赖的嵌入式 Multi-Raft 架构（方案 A）**，底层基于单盘单库原生动态列族 **`RocksDB`** 构建全异步 KV 存储层（`zulufs-kv`，含生产级 `RocksDbEngine` 与确定性内存测试引擎 `MemoryEngine`）。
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

## 2. 核心架构拍板与单盘多列族 `RocksDB` 存储层（`zulufs-kv`）

### 2.1 为什么将 `zulufs-kv` 拆分为 L1 点存批处理层与 L2 目录区间索引层？

在 `zulufs` 中，嵌入式 `RocksDB` 同时服务于两个访问特征截然不同的子系统：
1. **存储盘（`Storage Target`）本地块元数据与极小文件列族（`zulufs-storage`）**：每块物理 NVMe SSD 作为独立 `Storage Target` 运行 `1` 个 `RocksDB` 实例，物理隔离 `chunk_meta`（维护数百万个 Chunk 的 `LocalChunkMeta` `64 B` 快路径头 + 同键值按需 `Extent Run` 尾表 + 定长序号 `ChainMutationLog` 环形日志）、`tiny_kv`（`<= 64 KiB` 封口小文件）与免 WAL 的 `ephemeral_meta`。**100% 纯点查（高频 `LocalChunkMeta` 借分片内存 `ActiveDirtyChunkTable` 走全值 `Put` 保 `MemTable` 零 SST 读短路）+ 位图专属幂等 `MergeOperator`（`SliceSegMeta` / `PurgedInodeBitmap` 配合 `PartialMergeMulti` 与每 `4,096` 次变更自动全量 `Put` 底表截断）+ 跨列族原子 `WriteBatch`**，完全不需要全表范围扫描。
2. **元数据节点 Multi-Raft 状态机（`zulufs-meta::MetaStateMachine`）**：同盘承载多个共识组，每组动态隔离 `g{gid}_raft`、`g{gid}_state`、`g{gid}_dir` 三个 Column Family，持久化 `RaftLog`/`Vote`、`InodeAttr`（内嵌 `16 B` `Stripe Seed` 与指数写预留 `ChunkAllocMap`）、`ChunkStripe`（仅存满盘/降级改道例外点键）以及目录项 `DirEntry`。除 **`readdir` 与目录分裂时的 `xxh3` 16-bit 哈希区间遍历** 外均为 100% 确定性点操作。

为严防无界范围扫描、海量删除墓碑（Tombstones）及同步冷读阻塞绑核 Reactor，`zulufs-kv` 采用 **“L1 动态列族点存快照层 + L2 前缀哈希目录索引层”** 架构（同时提供 `RocksDbEngine` 生产实现与零磁盘依赖 `MemoryEngine` 确定性混沌测试实现）：

| 抽象层级 | 核心 Trait 名称 | 职责定义 | `RocksDbEngine`（生产权威实现） | `MemoryEngine`（单测与确定性混沌实现） |
| :--- | :--- | :--- | :--- | :--- |
| **L1：核心列族点存储与快照层** | `KvEngine` / `KvWriteBatch` / `CfId` | 原生动态 `ColumnFamily`（`create_cf`/`drop_cf`/`truncate_cf`）、`async + Send` 点查 `get`/`put`/`delete`、原子 `rmw`、跨列族共享 `KvWriteBatch`、惰性 `CompactionFilter` 与指定列族集快照 | 单盘 `MultiThreaded` `RocksDB`（共享 Group-Commit WAL + `WriteBufferManager` + `max_total_wal_size` + 动态 `RateLimiter`）+ `WriteBatch` + `MergeOperator` + `SstFileWriter` / `IngestExternalFile` 秒级快照直挂 | 动态列族并发 `DashMap` + 原子写批次快照克隆（毫秒级拉起万次随机崩溃与网络分区仿真） |
| **L2：目录与命名空间索引层** | `DirIndexStore` + `KvWriteBatch` 目录扩展 | 全 `async` `get_dentry`、按 `xxh3` 16-bit 哈希区间 `list_dir` 与分裂导出；目录写操作（`batch.put_dentry`/`unlink_dentry`）并入 L1 同一 `KvWriteBatch` 原子落盘 | 复合大端键 `[parent_ino_be8][hash16_be2][name]` + 定长 `PrefixExtractor` 分区布隆过滤与有界区间迭代（`63-bit` 游标） | 内存有序 `BTreeMap` 精确模拟 16-bit 哈希区间分页与并发增删游标稳定性 |

> [!TIP]
> **这种分层与单盘多列族 `RocksDB` 设计的直接工程收益**：通过 `Stripe Seed`（零块表行）+ 两阶段 `Graveyard` `PurgedInodeBitmap` `CompactionFilter`（零前台百万点删墓碑）+ `chunk_meta`/`tiny_kv` 列族缓存隔离 + 前台队列感知的动态 Compaction `RateLimiter`，从根源上驯服了传统 `RocksDB` 用法在 Checkpoint 突发写与大规模删除期间的 Write Stall 与 `P99.99` 尾延迟毛刺！

### 2.2 其他关键技术选型锁定

* **异步 I/O 与线程模型**：采用 **Thread-per-Core 绑核共享无锁 Reactor**。底层基于 `tokio-rs/io-uring`（Linux 生产数据面）并提供 `kqueue`/线程池兼容后端（保障 macOS 本地开发编译与逻辑单测闭环）；严禁在数据面热路径使用跨核 `Arc<Mutex<...>>`。
* **统一零拷贝内存池（`AlignedBufferPool`）**：按 **`64 MiB` 大页对齐超区（Super-Region）** 申请连续内存（规避 Linux `io_uring_register_buffers` `iovec` 条数硬上限并单次注册 `1` 个 RDMA `ibv_mr`，内部按子偏移读写），核内以 `2 MiB` 页为基座按需用位图二级切分 **`16 KiB / 64 KiB / 256 KiB / 2 MiB`** 四档（将小随机读 `ReadStaging` 配额与 `Hop-1/2/3` 写链保底页硬隔离），实现“NVMe 盘 $\leftrightarrow$ 主机对齐池 $\leftrightarrow$ RDMA 网卡”全程零字节 CPU 拷贝且零小读内存放大。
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
│   ├── zulufs-kv/              # 异步 KV 存储层：动态列族 KvEngine / DirIndexStore + RocksDbEngine / MemoryEngine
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
  1. 完成 Cargo Workspace 拆分与 CI 流水线（macOS + Linux 双平台编译测试），在 `zulufs-common` 固化原籍编码 **`InodeId = [16-bit HomeShardId | 48-bit LocalSeq]`**、`TargetId`、`InodeAttr`（含 `nlink`、`data_generation`、`truncate_seq` / `pending_zero_offset`、**`16 B` `Stripe Seed`（引用按需拉取永久缓存的余量加权 `AllocView`）**、指数写预留水位 `Dense(u32) | Sparse(RoaringBitmap)` 块索引，**`0 Bytes` 元数据内联文件数据**）、分片级单调递增 `ChunkVersion(ChainEpoch, SliceSeq)`、`256-bit` `ChunkKvKey`、端到端 `4 KiB` `CRC32C`（含非对齐边缘片段 `edge_crc32c`）校验帧与 `DurabilityPolicy`。
  2. 完成 `zulufs-kv` 原生动态 **`ColumnFamily`（`CfId`）** 全 `async + Send` 双层共享 `KvWriteBatch` Trait 定义，交付 **`MemoryEngine`**、生产级 **`RocksDbEngine`**（单盘单库共享 WAL/`WriteBufferManager`/`max_total_wal_size` + 每盘独立有界 SST 异步读线程池、`BlockCache` 命中同步直返 `Poll::Ready` 零挂起：在 Meta 按共识组动态隔离 `g{gid}_{raft,state,dir}` 列族保 `Vote` 安全，在 Storage 单盘隔离 `chunk_meta`/`tiny_kv`/`ephemeral_meta` 列族）与**统一契约测试集**。
  3. 完成 `zulufs-io::AlignedBufferPool`（`64 MiB` 超区注册 + `16K/64K/256K/2M` 四档核内微切分）与**每盘独立 `Storage Target` 三档底座 `zulufs-storage::ChunkEngine` + 隔离 `tiny_kv` 列族**（详见 [`ADR-0002`](./adr/0002-unified-power-of-two-chunk-engine-and-inline-small-files.md)、[`ADR-0010`](./adr/0010-per-drive-storage-targets-and-virtual-allocator-slices.md) 与 [three-tier-storage-evaluation.md](./three-tier-storage-evaluation.md)）：每块物理 NVMe 盘作为独立 `Storage Target`（单盘运行 `1` 个 `KvEngine` 实例，内分高优常驻 `chunk_meta`、物理段/缓存隔离 `tiny_kv` 与启动期 `< 2 ms` `O(1)` `truncate_cf` 清零的 `ephemeral_meta` 列族），盘内固定划分为 `V=16` 个虚拟分配分片（启动时按 `M:1` 独占映射给 `--workers` 绑核线程，并在冷 SST `.await` 前后校验单块变更世代防槽位复用竞态），设置**双层满盘护栏**（盘级预留 `max(8 GiB, 5% 盘容量)` 底层 XFS 净空保 `RocksDB` Compaction 永不熔断；每虚拟分片保留 `max(1 GiB = 16×64 MiB, 1% 分片容量)` 专供 `Shadow Slot` 覆写、`tiny_kv` 升档与稀疏段疏散周转，净新增分配触及软水位即返 `ENOSPC` 改道），每个按需创建的 `16 GiB` 分段容器在段头预留 **`16 MiB` 带外 `4 KiB` `CRC32C` 校验区**，活跃段严禁调用 `FALLOC_FL_PUNCH_HOLE`（保 `XFS_EXT_NORM` 连续性，靠写尾内存补零与读有效位掩码防跨租户旧数据泄露）；`LocalChunkMeta` 采用 **`64 Bytes` 快路径头 + 同键值按需 `Extent Run` 尾表**（全值 `Put` 保 `MemTable` 读短路），并在同 `RocksDB` `WriteBatch` 内附带幂等 `12 B` `MergeOperator` 段位图与 `zero_warmed_frontier` 增量（`SliceSegMeta`，支持 `PartialMergeMulti` 与每 `4,096` 次变更自动 `Put` `8.5 KiB` 底表截断，启动 `PrefixIter` `< 15 ms` 极速恢复 + `Snapshot` 在线对账）；**极小档（`<= 64 KiB` 首写 `v=1` 封口小文件）** 存入 `tiny_kv` 列族（一旦收到 `v>=2` 二次持久化变更或跨档长大，立即在各存储副本本机原地升档至 `256 KiB` 盘位，杜绝 `RocksDB` 滚雪球追加写放大）；**`> 64 KiB` 文件禁多块 KV 尾块拼接**，由 `ChunkEngine` 预写零盘位承载（`256 KiB` 子槽、`1..32 × 2 MiB` 中间档无拷贝串链、`64 MiB` 大文件档 + 本机读旧槽内存拼接的 `2 MiB` 子块级局部 `Shadow Slot` + 4 层防碎片护栏与带整块 `xxh3_64` 防 `NaN` 摘要的 `< 2 MiB` KVCache `4 KiB` FIFO 溢写环形段）。
* **里程碑验收门槛（Exit Criteria）**：
  * `RocksDbEngine` 100% 通过点查、并发 RMW、L1/L2 共享原子批处理、哈希区间目录分页枚举、快照恢复契约测试。
  * Linux 单盘基准测试中，`ChunkEngine` 带带外 `4 KiB` `CRC32C` 校验的 4K 随机读 IOPS 与 1M 顺序写带宽达到裸盘 `fio` 物理极限的 **90% 以上**。

### M2：双模传输栈与零内联嵌入式 Meta 集群（预计第 4–6 周）
* **核心交付物**：
  1. 完成 `zulufs-transport`：先打通 `TcpTransport` 全链路 RPC + Bulk 数据帧，随后基于 `rdma-mummy-sys` 完成 `RdmaTransport`（连接管理、预注册 MR 绑定、单边 `RDMA_READ`/`RDMA_WRITE`、自适应混合轮询器 `ibv_poll_cq` + `io_uring` 休眠唤醒）。
  2. 完成 `zulufs-meta` 一期（基于 `openraft` + `zulufs-kv` 动态列族 `g{gid}_{raft,state,dir}`，**`0 Bytes` 用户文件数据承载**）：实现 `PlacementGroup`（按单盘 `Storage Target` 维护非重叠因果 **`Target Lease`（`1.5 s` 本地自锁 < `2.5 s` 切链宽限窗 + `boot_instance_id` 闪崩检测）**、跨 3 台物理机编排终身虚拟 `ChainId` `ChainTable` 与拓扑/`>=20%` 偏斜门控签发、客户端按 ID 懒加载永久缓存的不可变余量加权 **`AllocView`**、支持 `1~2` 台扩容与旧机退役“换盘不删虚拟链”的计划内 `Tail Learner` 副本置换，详见 [`ADR-0010`](./adr/0010-per-drive-storage-targets-and-virtual-allocator-slices.md)–[`ADR-0012`](./adr/0012-five-state-target-fault-isolation-and-flap-dampening.md)）与 `NamespaceGroup`（`mkdir`/`create`/`lookup`/`getattr`/`unlink`/`truncate`、**`InodeAttr` 内嵌 `16 B` `Stripe Seed`（`ChunkStripe` 仅存满盘/降级改道例外）+ 写前指数窗口预留水位（`1->8->64->256` 块，写者死机租约超时后交 `Graveyard` 幂等 `FreeChunkIfExists` 清残块）+ `fsync` 必推 `CommitWriteBarrier(min_size)` + 写打开/封口双推 `data_generation`（`writer_count > 0` 期间禁 `L1` 缓存）**、**节点级非重叠 `ClientSessionLease`（`1 s` 心跳顺风车捎带流式写 `reported_size`，`2.5 s` 客户端本地停写自锁 < `3.5 s` Meta 回收降级，统管 `writer_count`、跨机只读 `< 2 ms` `FlushWriteBuffer` 与多写者缓冲回收、`InodeLock` 及 `OrphanInode`）**、`Directory Partition` `xxh3` 16-bit 哈希区间底座、`symlink`/`readlink`、`link`、以及**全场景 `O(1)` `truncate_seq + pending_zero_offset` 异步免打洞清尾（仅跨界单 `4 KiB` 扇区 `DIO_OVERWRITE` 覆零）与两阶段 `Graveyard Inode` / `DeferredChunkReclaimQueue` 块回收器**，详见 [`ADR-0006`](./adr/0006-raft-persisted-advisory-locks-and-orphan-inodes-without-byte-range-write-locks.md)、[`ADR-0009`](./adr/0009-two-stage-graveyard-reclamation-and-sparse-chunk-bitmaps.md)、[`ADR-0011`](./adr/0011-algorithmic-stripe-seeds-and-write-reservation-watermarks.md)）。
* **里程碑验收门槛（Exit Criteria）**：
  * 在 macOS 本地可通过 `TcpTransport` 启动 3 Meta + 3 Storage 进程完成端到端极小文件（`TinyKV`）与大块（`ChunkEngine`）读写及两阶段秒删回收闭环。
  * 在 Linux RDMA 双机环境，单边 `1 MiB` 块传输打满网卡物理线速 **90%+**，且人为注入 RDMA 断链后可在 `<500 ms` 内自动降级至 `TcpTransport` 不丢请求。

### M3：CRAQ 强一致链式复制与 Checkpoint 突发写管线（预计第 7–9 周）
* **核心交付物**：
  1. 在 `zulufs-storage` 落地加固版 **CRAQ 链式复制状态机**：
     * **隔离、版本号自治与子块级并发过链**：全链路 RPC 强制校验 **`chain_epoch` 隔离令牌** 并在单边 `RDMA_WRITE` 发射前二次校验 **`1.5 s` 本地因果 `Target Lease`**（彻底杜绝孤岛旧盘 `Read-Any` 陈旧读）；`Chain Head` 先按 **`32-bit` `in_flight_subblock_mask`（`2 MiB` 子块粒度）** 锁定位图互斥（释放单块 `20+ GiB/s` 多子块重叠流水线），**待 `RDMA_READ` 拉完客户端数据并通过 `CRC32C` 校验后才以分片全局永不归零流水号自治签发 `ChunkVersion = (ChainEpoch, SliceSeq)` 并附带单块前驱号 `prev_chunk_v`**（防客户端半途死机产生空洞废号，且由 `Tail` 按单块 `prev_chunk_v == committed_version` 严格按序合并收口 `CommitClean`，根除乱序版本号倒挂与离线对账漏同步）；`LocalChunkMeta` 内置 `32-bit` 子块有效位图防半途崩溃撕裂；`AlignedBufferPool` 按 `Hop-1/2/3` 划分独立保底虚拟通道配额防循环死锁；局部覆写与非 `4 KiB` 对齐写由客户端仅发改动增量与 `edge_crc32c`，各副本本机读旧槽内存拼接刷入 **`2 MiB`（或 `256 KiB`）`Shadow Slot`**，`tiny_kv` 遇 `v>=2` 二次持久化或跨档追加由各副本本机原地升档并保留旧档无锁可读。
     * **写入链与源头端到端 `4 KiB` `CRC32C`**：客户端在源头一次算出每 `2 MiB` 子块 `2 KiB` 的 `4 KiB` `CRC32C` 校验数组，随 `Client -> Head (落盘 Dirty v+1) -> Mid (落盘 Dirty v+1) -> Tail (落盘 Clean v+1)` 流水线 3 跳内存验完原样刷入 `16 MiB` 段头校验区；严格保障上游本地 `Dirty` 持久化完成后才回传 `WriteAck` 并异步下发 `CommitClean(v+1)`。
     * **读取链、坏块切流自愈与对冲读**：客户端直连任意干净副本（`Read-Any` + 越过动态 `P99` 阈值的**微秒级 Hedged Read 对冲读**）；存储读盘必验 `4 KiB` `CRC32C`（检出静默坏块秒级报错触发客户端切同链健康副本并唤醒 `Scrubber` 自愈），`DurableCraq3` 客户端默认完成末跳端到端 CRC 复核；并发写期间若命中 `Dirty`，向 `Tail` 微批查询 `QueryCommittedVersion`（若本地尚未收齐该版本则安全回退由 `Tail` 传数）。
     * **五态故障隔离、防震荡状态机与后台巡检（[`ADR-0012`](./adr/0012-five-state-target-fault-isolation-and-flap-dampening.md) & [craq-fault-state-machine-audit.md](./craq-fault-state-machine-audit.md)）**：切链开写前执行 `< 1 ms` `PendingDirty` 缝合握手；同批次持久化无范围扫描 `16,384` 条 `ChainMutationLog` 环形日志（超窗回退 `~6 MiB` 纯键摘要对账，支持单次 `< 70%` 成本门控回切）；归队节点先在链外 **`4a. ProbationCatchUp`** 跑 **`RFC 7196` 连续半衰期冷却**（含同机架群体抖动 `+0` 豁免与 `< 2` 副本残链抢占）并拉取增量（`0` 切链冲击），残差 `< 64 MiB` 才挂入 **`4b. TailSyncing`（`Tail Learner`，`< 1 s` 收口 + `250 ms` 熔断）** 转正；慢盘采用 `Perseus` 队列归一化同行比值 + `Panorama` 跨机架见证防万卡突发雪崩；硬介质 `EIO/EROFS/WAL损坏` `< 1 s` 自杀直驱 `EvictedRebuilding`；3 坏 2 孤苗链转 `ReadOnlyDegraded` 保读，新写经新链 `Head` RDMA 补齐 + 旧盘 `RedirectedTombstone` + `DeferredChunkReclaimQueue` 闭环改道；内置低优 **Background Scrubber**。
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

### M5：Tier-0 DRAM+NVMe `ChunkKV`、Multi-Raft 目录动态分裂、`RocksDB` 尾延迟精调与 K8s CSI（预计第 13–16 周）
* **核心交付物**：
  1. **`RocksDbEngine` 大规模生产尾延迟与秒级物理快照精调**：落地前台 I/O 队列感知的动态 Compaction `RateLimiter`（Checkpoint 突发写与高优读高峰自动压降后台压缩带宽）、基于 `SstFileWriter` + `IngestExternalFile` 的单组 `&[g_state, g_dir]` 秒级零写放大快照直挂、`ephemeral_meta` 免 WAL + 启动期 `< 2 ms` `O(1)` `truncate_cf` 清零与运行期 FIFO/TTL 快速淘汰策略，以及 `tikv-jemallocator` 跨 Rust/C++ FFI 统一内存治理。
  2. **暴露 `256-bit` 隔离键与 Tier-0 主机 DRAM 缓存池的轻量 `Chunk KV API`**：采用 **`(KvNamespaceId, ModelLayoutSalt, PrefixHash128)` `256-bit` 三段式隔离键**（`Mount Daemon` 按会话强制注入租户域，根除跨模型读串与跨租户投毒且 `0 Bytes` 额外对齐开销），直接复用本机缓存的 `Placement Group` 五态 `Storage Target` 存活表执行加权 Rendezvous Hash（命中离线/慢盘 `< 10 µs` 秒切副本或快返 `CacheMiss` 保 TTFT，写入顺延健康盘）；服务端采用 **“Tier-0 主机 DRAM 环形缓存池（0 SSD 擦写损耗）+ 温冷块异步溢写 NVMe（软状态段位图纯内存维护零 WAL，`< 2 MiB` 块合并入 `ChunkEngine` `4 KiB` 对齐 FIFO 环形段，`>= 2 MiB` 块入 `2M/64M` 盘位，附带整块 `xxh3_64` 轻量摘要校验并在溢写读回损坏时安全转 `CacheMiss` / POSIX 临时盘返 `EIO` 彻底杜绝 `NaN` 张量毒化）”**，内置热点前缀 `2–3` 副本哈希扩读与 CQE 完成事件精确引用计数 **DMA 读租约（`active_dma_pins`）**。
  3. **`zulufs-meta` Multi-Raft 水平分片、`Directory Partition` 动态分裂与跨分片原子协议（[`ADR-0008`](./adr/0008-home-shard-inode-ids-and-hash-range-directory-partitions.md)、[`ADR-0013`](./adr/0013-cross-shard-metadata-outbox-sagas-and-partition-handoffs.md)）**：支持多 `NamespaceGroup` 扩展、单大目录预分片策略（`zulufs.dir_shards = 2^k`）及单分区满 `65,536` 项按 `xxh3` 16-bit 哈希区间**窄区间冻结交接**对半分裂（仅迁 `~1.34 MiB` `DirEntry` 并递增 `DirPartitionEpoch`，`Inode` 留原籍 `HomeShardId` 不动，各分区 `local_dentry_count` 求和保障 `ls` 总数 100% 精确）；跨分片高频 `unlink` 采用同批次持久化 **`CrossShardOutbox` 发件箱异步幂等扣减 `nlink`**（单次 Raft 落盘即返，零阻塞 2PC 锁），跨分片 `rename/link` 采用有序短租约意图锁 `RenameIntent`（含祖先路径防环校验），已分裂目录（`K > 1`）`rmdir` 先对全部 `K` 分区执行 `FreezeEmptyPartition` 冻空再摘除清理；落地目录硬配额、延迟回收站（`--trash-hours`）与分布式孤儿块对账 GC。
  4. **云原生 CSI 与 `Start-Before-Drain` 双平面平滑热升级**：交付 K8s CSI Driver（独立 Mount Pod + **新守护进程后台先行完成内部池及旧进程通过 `SCM_RIGHTS` 提前复制的多容器活跃 `USRBIO Session` `shm_fd` 共享内存（数 GiB）的 `ibv_reg_mr` 零停顿预注册，就绪后再 `< 50 ms` 排空并一次性将 `/dev/fuse` 与活跃会话 `session_sock_fd` + 环游标过户交接**，严守 `3.5 s` `ClientSessionLease` 不超时，全程零重连风暴，并保留 `RING_FLAG_DAEMON_UPGRADING` 作为建连半途客户端透明重试兜底；若遇旧守护进程意外崩溃未写交接标记，待命进程与 `fd-holder` 立即主动全关句柄触发快速失败，严防内核 `fpq->processing` 永久 `D` 状态死锁），并在 Linux `>= 6.14` 节点提供可选 `FUSE_URING` 高速模式（明确标注与 `SCM_RIGHTS` 互斥）。
* **里程碑验收门槛（Exit Criteria）**：
  * K8s 环境中滚动热升级 Mount Pod 镜像，正在执行训练读与 Checkpoint 写的业务 Pod **零报错、零中断**。
  * 输出四维全场景验收基准报告，验证万卡 Checkpoint 突发写与高频 KVCache TTL 淘汰并发下 `RocksDbEngine` `P50–P99.99` 尾延迟达标且无 Write Stall 断流毛刺。

---

## 5. 标准性能验收与基准压测矩阵（Confirmed Benchmark Suite）

参考 [docs/ai-workload-io-survey.md](./ai-workload-io-survey.md) 的六维 I/O 表征与双层耦合指标体系，`zulufs` 锁定以下 **四维组合基准套件** 作为各里程碑的强制验收标尺（摒弃单一 POSIX `fio` 均值口径）：

| 验证维度 | 标准基准工具与负载配置 | 核心观测指标与强制达标红线（Pass Criteria） |
| :--- | :--- | :--- |
| **1. 零拷贝数据面微基准**<br>（`usrbio-fio` & `kv-bench`） | 自定义 `zulufs-usrbio` `fio` 引擎插件 + `zulufs-bench` + `zulufs-kv` 契约压测 | • 4K/64K/2M 随机与顺序读写 IOPS 及单机 200G/400G 线速比（`>= 90%`）<br>• 客户端 CPU 核耗 **`<= 0.4 Core / GiB/s`**<br>• **`P50 / P99 / P99.9 / P99.99`** 完整长尾延迟分位谱与 `RocksDbEngine` 写放大监控 |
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
4. **单盘多列族 `RocksDB` 下的冷列族钉死共享 WAL 与大快照导入阻塞**
   * *对策*：统一开启 `WriteBufferManager` 与 `max_total_wal_size`（使 `RocksDB` 自动仅对钉住旧 WAL 尾部的低频列族触发后台轻量 Flush 截断 WAL）；`openraft` 跨节点传输单组 Snapshot 时，仅导出目标组的 `&[g_state, g_dir]` 有序记录流，接收端通过 `SstFileWriter` 构建外部 SST 并调用 `IngestExternalFile` 秒级直挂，零 `MemTable` 写放大且绝不触碰 `g_raft` 选票列族。
