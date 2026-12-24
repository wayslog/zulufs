# `rasterkv`（v0.1.1 $\to$ v0.2+）面向分布式文件系统（`zulufs`）改造与新增功能技术规格书

> [!IMPORTANT]
> **背景与定位**：基于对 `rasterkv-0.1.1`（`https://github.com/wayslog/raster`）全量源码（`FasterKv`、`F2Kv`、`Session`、`LightEpoch`、`AtomicSpanByte`、`IoUringDevice`、`AutoCompaction`、`cpr.rs`）的逐模块审计，`rasterkv` 已完整实现了 Microsoft FASTER C++ 单存储契约与 **F2 冷热双层引擎（含磁盘二级哈希索引 `ColdIndex` 与非阻塞联合 CPR 检查点）**。
> 为使 `rasterkv` 不仅能服务纯软状态缓存，更能**原生、安全、零妥协地承接 `zulufs-meta`（Multi-Raft 共识状态机 + 百亿级目录树）与 `zulufs-storage`（Thread-per-Core 无锁 `ChunkMetaStore` + Tier-0 DRAM/NVMe `EphemeralKv`）**，需在 `rasterkv` 上游完成以下 **8 项核心功能新增与架构改造（分 P0 阻断级、P1 性能级、P2 扩展级）**。

---

## 1. 现状基线盘点：`rasterkv-0.1.1` 已有能力 vs `zulufs` 缺口映射

```mermaid
flowchart LR
    subgraph Existing["rasterkv v0.1.1 已具备的坚实底座"]
        E1["FasterKv 单层 HybridLog\n(LightEpoch + 64B 哈希桶 + CPR 折叠检查点)"]
        E2["F2Kv 冷热双层架构 (src/tier/f2)\n(内存热索引 + 磁盘 ColdIndex 突破 DRAM 容量墙)"]
        E3["变长内联字节类型 (src/types/bytes)\n(SpanByte 追尾 + AtomicSpanByte 定容 Seqlock)"]
        E4["异步挂起与设备抽象 (src/device)\n(Device Trait 注入 + complete_pending_future)"]
    end

    subgraph NewFeatures["v0.2+ 需新增/改造的 8 大核心能力"]
        F1["[P0-1] FasterLog 组提交同步 WAL\n与 CPR checkpoint_serial 自动截断联动"]
        F2["[P0-2] 跨键原子 WriteBatch 事务契约\n(防 Phase::InProgress 跨版本状态撕裂)"]
        F3["[P0-3] 链式增量页 / 有序目录副索引\n(消灭分桶邻接表 ~1950x Copy-to-Tail 写放大)"]
        F4["[P0-4] 外部单核无锁 io_uring 驱动注入\n(废除 RingInner 3 把 Mutex 与 to_vec 拷贝)"]
        F5["[P1-5] 绑定版本屏障的一致性逻辑快照流\n(去重存活键值 + 可选有序分块导出)"]
        F6["[P1-6] 协作式步进限流 Compaction\n+ CompactionFilter 惰性墓碑 + 整段秒删"]
        F7["[P1-7] 冷区/ColdIndex 紧凑布隆/Xor 过滤器\n(拦截 14-bit Tag 碰撞无效 4K 读盘)"]
        F8["[P2-8] 原生 KeySpace 多命名空间复用\n(单实例共享 FasterLog 与内存配额)"]
    end

    Existing --> NewFeatures
```

| 改造编号 | 目标解决的红队缺陷 | 涉及 `rasterkv-0.1.1` 现有模块路径 | 优先级 | 受益的 `zulufs` 子系统 |
| :--- | :--- | :--- | :--- | :--- |
| **Feat-01** | `#D041`（无 WAL 导致重启丢 Raft 选票与已提交日志） | 新增 `src/wal/`，联动 `src/store/cpr.rs`、`recovery.rs` | **P0 必选** | `zulufs-meta`、`DurableCraq3` `ChunkMetaStore` |
| **Feat-02** | `#D042`（单键原子无 `WriteBatch`，跨 CPR 阶段撕裂目录与 `nlink`） | `src/store/session/`、`src/store/ops.rs`、`src/store/cpr_gate.rs` | **P0 必选** | `zulufs-meta`（`create`/`link`/`rename`）、`ChunkMetaStore` |
| **Feat-03** | `#D043`, `#D044`（`AtomicSpanByte` 扩容 RCU 追尾致大目录 `1950x` 写放大与 `readdir` 漂移） | `src/types/`，新增 `DeltaChain` / 页链或轻量有序前缀树模块 | **P0 必选** | `zulufs-meta::DirIndexStore` |
| **Feat-04** | `#D028`, `#D046`（`IoUringDevice` 3 把 `Mutex`、`to_vec()` 拷贝及同步 `Pending` 阻塞绑核） | `src/device/mod.rs`、`src/device/io_uring/mod.rs`、`src/store/session/mod.rs` | **P0 必选** | `zulufs-storage` / `zulufs-meta` Thread-per-Core Reactor |
| **Feat-05** | `#D049`, `#D050`（原地更新缺 MVCC 快照读，无序导出致跨引擎恢复慢） | `src/store/scan.rs`、`src/store/cpr.rs`、`src/tier/f2/checkpoint/` | **P1 高优** | `openraft` `InstallSnapshot` / `ZulufsLogicalSnapshot` |
| **Feat-06** | `#D039`, `#D045`（`AutoCompaction` 独立线程抢核抢 IOPS，大/稀疏文件百万点删） | `src/store/auto_compact.rs`、`src/store/compact.rs`、`src/tier/f2/compact.rs` | **P1 高优** | 大/稀疏文件 `O(1)` 删除、`EphemeralKv` 整段零拷贝过期回收 |
| **Feat-07** | `#D047`, `#D048`（百亿键内存占用与 `14-bit` Tag 碰撞冷查找假阳性读盘） | `src/index/bucket.rs`、`src/log/storage.rs`、`src/tier/cold_index/` | **P1 高优** | `zulufs-meta`（基于 `F2Kv` 承载百亿文件 + `ENOENT` 防护） |
| **Feat-08** | `#D028`（多逻辑表拆多实例导致内存碎片与文件句柄乘倍） | `src/types/kv.rs`、`src/store/mod.rs` | **P2 演进** | 单实例统一承载 `RaftLog`/`Inode`/`Stripe`/`LocalChunk` |

---

## 2. 八大改造与新增功能详细工程规格

### 2.1 `[Feat-01 / P0]` 原生组提交预写日志（`FasterLog` / Group-Commit WAL）与 CPR 自动截断联动

* **痛点根源**：
  目前 `rasterkv-0.1.1` 的 `FasterKv` 与 `F2Kv` 写入仅落入内存 `HybridLog` 可变区，必须等周期性 `checkpoint()` 完成后才具备断电持久性。而 `openraft`（每次 `Vote` 与 `RaftLog` 落盘）和 CRAQ `Tail`（每次 `CleanCommitted(v)` 确认）要求 `< 0.5–1.5 ms` 的逐批次同步 `fsync` 持久保证。
* **改造设计方案**：
  1. **新增 `rasterkv::wal::FasterLog` 模块**（对齐 Microsoft FASTER `FasterLog` 设计）：
     * 采用预分配分段环形文件（如 `64 MiB` Segment，`O_DIRECT` + `4 KiB` 扇区对齐帧头，内置硬件 `CRC32C` + 单调 `lsn: u64`）；
     * **无锁组提交（Group Commit）**：多个并发 `Session`（或同一 Reactor 核内的多个协程批次）通过原子追尾填入内存 Ring Buffer，由单个 `io_uring` `WriteFixed` + `IORING_OP_FSYNC`（或 `RWF_DSYNC` 直写）一次性批量刷盘，将并发 `sync_wal = true` 的均摊 IOPS 成本压至 1 次 NVMe 写。
  2. **与 CPR 检查点生命周期无缝咬合**：
     * 在 `StoreConfig` / `F2Config` 增加 `wal: Option<WalConfig>`（使得 `KeySpace::EphemeralKv` 可设 `wal: None` 保持纯内存/免日志极速路径，而 Raft 与持久块表开启 `wal: Some(...)`）；
     * 每次 CPR `checkpoint()` 或 `F2Kv::checkpoint_async()` 推进至 `cpr_log_committed` 持久化每个 `SessionRecord { guid, serial }` 时，记录此刻对应的全局最小安全 `wal_trim_lsn`，**自动异步截断/回收已包含在 CPR 快照前缀内的旧 WAL 段文件**；
     * `recover()` 时先加载最新完整 CPR 检查点（`ht.dat` + `HybridLog`），随后自动扫描 `FasterLog` 中 `lsn > checkpoint_lsn`（且 `session_serial > checkpoint_serial`）的帧执行幂等重放，实现 **100% 零数据丢失（RPO = 0）+ 秒级快速恢复**。

---

### 2.2 `[Feat-02 / P0]` 跨键原子批处理事务（`AtomicWriteBatch`）与 CPR 版本屏障保护

* **痛点根源**：
  `src/store/ops.rs` 目前仅保证单键操作原子性。当 `zulufs-meta` 执行 `create_file`（需同时修改 `InodeTable`、`DirEntry`、父目录 `mtime/dir_generation` 3 个键）或 `link`（`DirEntry` + `nlink`）时，若中途跨越了 `Phase::InProgress` 的版本分界线或发生进程崩溃，会出现“半截写入进 `v`、半截进 `v+1` 丢失”的元数据撕裂。
* **改造设计方案**：
  1. **新增 `BatchBuilder` 与 `Session::commit_batch(&mut self, batch, sync_wal: bool)`（同时统一涵盖 L1 点操作与 L2 `PagedBag` 目录项变更）**：
     ```rust
     pub struct AtomicBatch { /* 紧凑编码的多键 Put / Delete / Rmw / PutDentry / UnlinkDentry 序列 */ }

     impl<'a, K: Key, V: Value> Session<'a, K, V> {
         pub async fn commit_batch(
             &mut self,
             batch: &AtomicBatch,
             sync_wal: bool,
         ) -> Result<u64 /* committed_lsn */, Status>;
     }
     ```
  2. **双阶段原子保障机制**：
     * **崩溃原子性（Crash Atomicity）**：当开启 `FasterLog` 时，整批 `N` 个键变更必须编码为 **`FasterLog` 中的单一原子复合帧（Single Multi-Op Frame，共享一个整体 `CRC32C` 与 `batch_lsn`）**——先写入 WAL（`sync_wal=true` 时落盘确认），再批量应用至内存 `HybridLog`；崩溃恢复时，`FasterLog` 要么完整重放整帧 `N` 个键，要么因帧尾 CRC 不完整将整帧丢弃，绝不出现半帧可见！
     * **CPR 检查点原子性（Checkpoint Version Isolation）**：在 `Session::commit_batch` 将 `N` 个键写入内存 `HybridLog` 期间，**禁止在批次中途执行改变 `session.version`（`v -> v+1`）的跨版本分裂**！若当前处于 `Phase::InProgress` 且批次中有任一键触发了 `Outcome::Shift`（检测到新版本键）或 `Outcome::Disk`（需先异步预取冷记录用于 RMW），则先进入 **Pre-Flight 阶段**（预取所有冷记录、按哈希序锁定涉及的 `CheckpointLocks` 或统一将 `Session` 切换至 `v+1`），确保整批 `N` 个键 **100% 归属于同一个 CPR 检查点版本号 `v`（或全部归属 `v+1`）**。

---

### 2.3 `[Feat-03 / P0]` 面向大目录索引的 `O(1)` 盲追加结构（消灭分桶邻接表 `~1,950x` Copy-to-Tail 写放大）

* **痛点根源**：
  `src/types/bytes/atomic_span.rs` 中的 `AtomicSpanByte` 具有固定 `capacity`；一旦用它存父目录的子项列表，每次 `create` 新文件都会突破 `capacity` 触发 `REPLACED` 并将整个旧列表全量拷贝追尾到 `TailAddress`（百万文件目录产生近百 GiB 垃圾与 `~1,950x` 写放大），且删除数组元素会导致 `readdir` 游标错位漏读。
* **改造设计方案（推荐原生提供“双键解耦 + 有序/链式目录索引扩展 `DirBag` 或轻量有序树”）**：
  无需把整个 `FasterKv` 改成慢速 B-Tree，只需在 `rasterkv` 中提供以下两种原生机制之一（推荐**机制 A + 机制 B 组合**）：
  1. **点查与枚举物理分离 + 块链式增量日志（`SlottedPageChain` / `DeltaChain`）**：
     * **`lookup(parent_ino, name)` 点查（占 95% 流量）**：依然走 `FasterKv` / `F2Kv` 最擅长的独立单键 `Hash(parent_ino, name) -> DirEntry`（定长 ~32B，支持 `AtomicSpanByte` 原地修改 Inode 指向，**100% `O(1)` 零放大**）；
     * **`list_dir(parent_ino, cursor, limit)` 目录遍历**：在 `rasterkv` 内置一种**链式定长页槽结构（`PagedBag<ParentKey, Entry>`，每页固定 `4 KiB`）**——父目录头指针指向当前活跃的 `4 KiB` 页；新建文件仅在当前活跃 `4 KiB` 页的空闲槽位内做 **Seqlock 原地写入（零 Copy-to-Tail！）**；写满 64–80 个文件后才分配下一个新 `4 KiB` 页并通过 `prev_page_addr` 串成单向块链（**零旧数据搬运，写放大严格收敛至 `~1.0x`**）！
  2. **哈希分桶页链 + 稳定的 POSIX `readdir` 63-bit 游标编码（原生对齐 `ADR-0008` `Directory Partition` 分裂）**：
     * 大目录页链按 `xxh3(name)` 高位虚拟哈希桶组织，使 `Directory Partition` 在满 `65,536` 项按 16-bit 哈希区间对半分裂时可 `O(1)` 定位并导出半区 `~1.34 MiB` `DirEntry`；
     * 每个槽位在其所属页内拥有固定槽号，编码为非负 `63-bit` 游标 `[15-bit hash_pos | 32-bit page_seq_u32 | 16-bit slot_idx_u16]`，`unlink` 仅原地原子置墓碑位（不移动右侧存活元素下标），直到整页墓碑率 `> 75%` 时后台合并回收，彻底杜绝并发增删下 `os.scandir()` / `rm -rf` 漏读或重读文件！
  * *(备选增强)*：也可在 `rasterkv` 旁路提供一个共享同一 `FasterLog` 与 `LightEpoch` 的内存紧凑前缀树 / B-Link 索引视图（专供需要字典序范围扫描的 `KeySpace` 挂载）。

---

### 2.4 `[Feat-04 / P0]` 零锁外部 Thread-per-Core `io_uring` 注入、零拷贝读取与原生 `async` 会话契约

* **痛点根源**：
  直接核查 `rasterkv-0.1.1/src/device/io_uring/mod.rs`（第 134–150、201–215 行）与 `src/store/session/mod.rs`（第 136 行）发现了三处与 `zulufs` Thread-per-Core 无锁架构冲突的实现细节：
  1. `IoUringDevice`（`RingInner`）内部自建了独立的内核 `io_uring` 实例与后台 Reaper 线程，并用 **3 把跨线程互斥锁（`sq: Mutex<SqState>`、`sq_submit: Mutex<()>`、`cq: Mutex<CqState>`）** 串行化多核调用；
  2. `Op::finish_ok` 在每次冷读完成时执行 `let out = buffer.as_slice()[skip..skip + requested_len].to_vec();` 产生一次堆内存分配与 `memcpy`；
  3. `Session` 内部用 `responses: Arc<Mutex<Vec<Response>>>` 跨线程收割异步回调，且若上层以同步函数封装 `Status::Pending` 只能阻塞当前绑核线程。
* **改造设计方案**：
  1. **零拷贝 `ReadBuf` 替代 `Vec<u8>`（修改 `src/device/mod.rs`）**：
     * 将 `pub type ReadCallback = Box<dyn FnOnce(io::Result<Vec<u8>>) + Send>` 升级为返回引用计数对齐缓冲切片 `ReadSlice`（底层直接包裹 `PooledAlignedBuffer` + `(skip, len)` 偏移视图，解析完键值直接归还对象池，**热/冷路径 `0` 堆拷贝**）。
  2. **支持宿主单核无锁 Reactor 注入（新增 `LocalReactorDevice` / `UringSubmitter` 钩子）**：
     * 允许 `zulufs-io` 的每个绑核 Worker 线程将自身的**线程本地无锁 `io_uring` 提交句柄**通过 `FasterKv::with_device` 注入：当某个绑核线程上的 `!Send` `Session` 触发冷读或刷页写时，直接压入**当前线程本地的 `io_uring` SQ（`0 Mutex`、`0` 跨核唤醒）**；
     * 当 `Session` 运行在单核本地 Reactor 模式时，将 `Session.responses` 的 `Arc<Mutex<Vec<Response>>>` 替换为无锁线程本地槽或无锁 SPSC 队列，彻底铲除最后一处 `Mutex`！
  3. **一等公民 `async fn` 会话方法（封装 `Pending` + `complete_pending_future`）**：
     * 在 `Session` 与 `F2Session` 上直接暴露零样板代码的异步方法：`get_async(&mut self, ...).await`、`upsert_async(...).await`、`rmw_async(...).await`、`commit_batch_async(...).await`（内存命中时 `Poll::Ready` 零挂起直返；磁盘冷未命中时自动 `await` 当前核的 `io_uring` CQE，让该 CPU 核在等盘的 `100 µs` 内继续并发轮询 RDMA 网卡与其他请求）。
  4. **`.await` 前瞬时借用 TLS 保 `Send` 与页级 `PageDmaGuard` RDMA 零拷贝安全**：
     * 在 `RasterKvEngine` 异步方法中，所有 `!Send` 的 TLS `LightEpoch` 护卫与本地 `io_uring` SQ 借用严格限定在 `.await` 之前的纯同步代码块内（投递完 SQE 立即释放 TLS，仅跨 `.await` 持有 `Send + Sync` 的 `Arc` 原子完成槽），使返回的 Future `100%` 满足 `openraft` 的 `Send` 要求且不阻塞全局 CPR；
     * 针对独立隔离 `TinyKV` 实例向客户端直推单边 `IBV_WR_RDMA_WRITE` 的零拷贝路径，为 `HybridLog` 预注册 `32 MiB` 物理页池增加页级 `PageDmaGuard { logical_page_id, active_dma_count }` 计数：在退出 `LightEpoch` 前递增 `active_dma_count`，网卡 CQE 完成时递减，防止 `HeadAddress` 推进在网卡 DMA 尚未排空前覆写物理页。

---

### 2.5 `[Feat-05 / P1]` 绑定 LSN 屏障的一致性时间点快照流导出（`SnapshotStream` + 可选有序分块）

* **痛点根源**：
  `openraft` 生成 `InstallSnapshot` 时需要精确对应某个已应用日志位置 `applied_log_id = L` 的一致性状态视图，同时不阻塞前台后续 `L+1, L+2` 的写入。直接用 `LogScanner` 扫内存可变区会读到 `AtomicSpanByte` 在 `L` 之后原地覆盖的新值以及尚未淘汰的旧影子记录；且哈希无序流直接发给异构 `RocksDbEngine` 节点会引发半小时的 L0 Compaction 风暴（`#D049`, `#D050`）。
* **改造设计方案**：
  1. **基于异步 CPR 检查点的精确去重存活流（`export_checkpoint_live_records(token)`）**：
     * 结合 `[Feat-01]` 与 `[Feat-02]`：当 Raft 触发快照时，调用非阻塞 `checkpoint_async()`（`F2Kv` 已支持！）在当前 `applied_log_id = L` 处切出版本分界线 `v`（后续 `L+1` 自动落入 `v+1`，绝不污染 `v`！）；
     * 新增 `SnapshotReader::open(checkpoint_dir, token)`：联合读取该检查点冻结的哈希索引（`ht.dat` + `ofb.dat` + `ColdIndex`）与对应版本的日志段，**仅输出索引指向的最新存活记录（100% 自动过滤掉历史被覆盖旧版本与已删除墓碑）**。
  2. **可选分块预排序导出器（`SortedRunExporter`，服务跨引擎平滑迁移）**：
     * 提供可选的流式 `64 MiB` 内存微批排序窗口（甚至外部归并流），当接收端是 `RocksDbEngine` 时按 `(KeySpace, Key)` 字节序吐出有序块供对方直接构造 `.sst` `IngestExternalFile` 秒级挂载；当接收端同为 `RasterKvEngine` 时，支持直接**物理传输 CPR 检查点段文件（Zero-Copy Physical Checkpoint Transfer）**，60 GiB 元数据 10 秒内极速恢复！

---

### 2.6 `[Feat-06 / P1]` 协作式限流 Compaction、`CompactionFilter` 惰性墓碑钩子与整段零拷贝秒删

* **痛点根源**：
  1. `src/store/auto_compact.rs` 目前默认 `std::thread::spawn` 独立后台线程每 `250 ms` 拉起 `4` 线程扫盘搬运，不受 `zulufs-storage` 绑核与前台 I/O 队列深度控制（`#D045`）；
  2. 删除一个 `100 TiB` 稀疏文件或 `8 TiB` Checkpoint 目录时，由于哈希 KV 无 `DeleteRange`，被迫在 Raft 状态机里同步循环点删几十万至上百万个 `(inode_id, chunk_idx)` 键（`#D039`）；
  3. KVCache `EphemeralKv` 按 TTL 批量过期后，若走标准 Scan-and-Copy Compaction 搬运将白白浪费磁盘带宽。
* **改造设计方案**：
  1. **开放步进式 / 速率受控压缩接口（`CompactionController`）**：
     * 允许关闭内部自治 `std::thread::spawn`，暴露 `session.compact_step(max_bytes: u64, iops_budget: usize)`，由 `zulufs-storage` 的 **L3 最低优先级空闲调度器**在没有前台 KVCache 读与 Checkpoint 写时渐进式驱动，实现**前台高峰期 0% 压缩干扰**！
  2. **新增 `CompactionFilter` 回调接口（彻底攻克大文件/稀疏文件 `O(1)` 删除）**：
     ```rust
     pub trait CompactionFilter<K: Key, V: Value>: Send + Sync + 'static {
         /// 返回 false 时，Compaction / F2 冷热迁移直接丢弃该死记录，无需前台发百万次点删！
         fn filter(&self, key: &K, value: &V) -> bool;
     }
     ```
     * **配合两阶段 `Graveyard Inode` 实现大文件/稀疏文件 `O(1)` 删除（`ADR-0009`）**：前台 `unlink` 仅 `O(1)` 将已关闭文件移入持久化 `Graveyard` 队列；待后台按 `Dense | Sparse(RoaringBitmap)` 通知存储节点将全部 `Physical Slot` 释放确认完毕后，再将 `inode_id` 写入持久化的 `PurgedInodeBitmap`——无需写百万条 Raft 删除墓碑，残留在 `ChunkStripe` 中的百万个 `(inode_id, chunk_idx)` 键在后台 `rasterkv` 压缩或 `F2` 冷迁扫描时由 `CompactionFilter` 查持久化位图直接原地静默丢弃！
  3. **TTL 过期整段零拷贝直删（Segment Fast-Drop，专供 `EphemeralKv`）**：
     * 为每个 `HybridLog` 物理 Segment 文件头维护该段内记录的 **`max_expire_ts: u64`**；当 `now > segment.max_expire_ts` 时，整段 `1 GiB` 日志无需扫描任何一条记录，直接推进 `BeginAddress` 复用或 `unlink` 段文件——**在 `EphemeralKv` 场景下真正达成数学意义上的“100% 零 Compaction 读写放大”**！

---

### 2.7 `[Feat-07 / P1]` 激活 `F2Kv` 双层引擎默认对接百亿元数据 + 冷区紧凑 Xor/Bloom 过滤器

* **痛点根源**：
  单层 `FasterKv` 要求全量键的 `64-bit` 哈希槽常驻内存（300 亿键需 `~480 GiB` RAM，`#D047`），且 `14-bit` Hash Tag 碰撞（$1/16,384$）在冷查找和 `ENOENT` 探测时会触发无效的 `4 KiB` 随机读盘（`#D048`）。
* **改造设计方案**：
  1. **在 `zulufs-meta` 生产模式默认采用 `rasterkv::F2Kv`（`Hot FasterKv + ColdStore + ColdIndex`）**：
     * `rasterkv-0.1.1/src/tier/f2/` 已经实现了完整的冷热双层引擎！活跃热目录与热 Inode 驻留在内存 `Hot` 层（`< 8–16 GiB` DRAM），数十亿历史冷文件索引自动下沉至磁盘 `ColdIndex`，**用 `64 GB` 内存承载百亿文件的架构承诺即可真实闭环**！
  2. **为磁盘区（`< HeadAddress`）与 `ColdIndex` 分块增加紧凑 `Bloom / Binary Fuse (Xor) Filter`**：
     * 每 `1 GiB` 冷段或 `ColdIndex` 块维护一个仅占 `10–12 bits/key` 的内存/页缓存紧凑过滤器（或将冷索引指纹扩展至 `16–20 bits`），在发起真实 `read_async` 读盘前先行拦截 `>99.5%` 的不存在键（`ENOENT`）与 Tag 哈希碰撞，把无效 NVMe 随机读降至零。

---

### 2.8 `[Feat-08 / P2]` 原生 `KeySpace`（逻辑表前缀域）单实例复用

* **痛点根源**：
  `zulufs-meta` 拥有 `RaftMeta`、`RaftLog`、`InodeTable`、`ChunkStripe`、`DirIndex`、`LockOrphanTable` 等 6+ 个逻辑表（`KeySpace`）。若为每个 `KeySpace`（再乘以多核/多分片）各自创建一套独立的 `FasterKv` / `F2Kv` 实例，会导致内存可变区预算割裂、哈希表闲置浪费以及段文件句柄数暴增。
* **改造设计方案**：
  * 在 `SpanByteKey` 或内置复合键层提供一等公民 **`NamespacedKey<SpaceId = u8>`**：所有逻辑表共享同一套 `FasterLog` 组提交管道、同一池 `HybridLog` 动态内存页面与统一 `LightEpoch`；
  * 同时支持**按 `SpaceId` 配置差异化策略位**（例如 `SpaceId::EphemeralKv` 标记 `skip_wal = true` 且绑定独立环形段以便 `[Feat-06]` 整段秒删；`SpaceId::RaftLog` 支持按单调序号区间快速前缀推进截断）。

---

## 3. 改造后 `zulufs-kv` 核心接口升级对照与落地排期建议

完成上述升级后，`zulufs-kv` 的 `KvEngine` Trait 将从原本有阻塞隐患的同步接口直接跃升为**全异步、零拷贝、支持原子批处理与惰性过滤**的工业级插座：

```rust
/// 升级后的 zulufs-kv 核心异步无锁引擎契约（同时完美适配 RocksDbEngine 与 RasterKvEngine v0.2+）
pub trait KvEngine: Send + Sync + 'static {
    type Batch: KvWriteBatch;

    /// 内存命中零挂起直返零拷贝切片；冷盘未命中自动挂入当前核 io_uring 异步完成，绝不阻塞绑核 Reactor
    async fn get(&self, space: KeySpace, key: &[u8]) -> Result<Option<SharedAlignedBytes>>;

    /// 跨键原子写入：在 RocksDB 走 WriteBatch + WAL；在 RasterKV v0.2 走 FasterLog 原子复合帧 + 同版本 CPR 屏障
    fn write_batch(&self) -> Self::Batch;
    async fn commit_batch(&self, batch: Self::Batch, sync_wal: bool) -> Result<u64 /* lsn */>;

    /// 原地原子读改写（支持 ChunkMetaStore 版本翻转与状态变更）
    async fn rmw(&self, space: KeySpace, key: &[u8], op: RmwOp, operand: &[u8]) -> Result<()>;

    /// 注册惰性垃圾回收过滤器（用于 O(1) 删除百万块大文件/稀疏文件的孤儿块键）
    fn register_compaction_filter(&self, space: KeySpace, filter: Arc<dyn KvCompactionFilter>);

    /// 由存储节点空闲期 QoS 调度器协作驱动的步进式后台压缩（高峰期 0 干扰）
    async fn drive_maintenance_step(&self, io_byte_budget: u64) -> Result<MaintenanceProgress>;
}
```

### 推荐双仓并行推进节奏（不阻塞 `zulufs` M1 启动）

1. **阶段一（与 `zulufs` M1–M2 并行，在 `wayslog/raster` 交付 `v0.2.0-alpha`）**：
   * 优先打穿 **4 项 P0 能力**：`[Feat-01]` `FasterLog` 组提交同步 WAL、`[Feat-02]` `AtomicBatch` 跨键原子事务、`[Feat-03]` `PagedBag` 链式定长页目录桶、`[Feat-04]` 零锁外部 `io_uring` 注入 + 零拷贝 `ReadSlice` + `async` 会话 API；
   * 此时 `zulufs` M1–M3 先用 `MemoryEngine` 与 `RocksDbEngine` 跑通整套多级 `ChunkEngine`、CRAQ 协议与契约测试集（Contract Test Suite）。
2. **阶段二（对应 `zulufs` M4–M5，在 `wayslog/raster` 交付 `v0.2.0` 正式版）**：
   * 补齐 **4 项 P1/P2 能力**：`[Feat-05]` 一致性快照流、`[Feat-06]` `CompactionFilter` + TTL 整段秒删 + 步进限流压缩、`[Feat-07]` `F2Kv` 冷过滤器、`[Feat-08]` `KeySpace` 单实例复用；
   * 直接用 `zulufs-kv` 严苛的崩溃故障注入与线性化契约测试集验收 `RasterKvEngine`，无缝切入 `zulufs-storage` 与 `zulufs-meta` 进行对标压测！
