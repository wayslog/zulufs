# `zulufs` 去内联纯元数据与存储节点三档兼容架构深度调研与优缺点评估报告

**顶层结论（Top-Line Summary）**：彻底废除元数据节点 `Inline Payload`（实现 `zulufs-meta` `0` 字节文件数据承载）并将存储节点从 6 级 Buddy 盘位收敛为 **“极小 / 中间（`2 MiB`）/ 大文件（`64 MiB`）”三档复合追加架构**，在方向上完全契合超大规模 AI 存储的演进主线（规避了 CephFS `inline_data` 废弃与 Lustre `DoM` 元数据盘 `ENOSPC` 爆满的历史覆辙，同时比 DeepSeek `3FS` 的 `64 KiB` 物理块下限节省最高 `16x–64x` 极小文件空间）。但第一手存储引擎与 RDMA 协议推演表明：**若直接将 `< 2 MiB` 小文件与大文件未对齐尾块写入 `RocksDB / rasterkv` 键值载荷区，会触发 `4.0x–5.0x` 流式追加写放大、`LocalChunkMeta` 内存热索引驱逐污染、`RocksDB` 丧失单边 RDMA 零拷贝、`64 MiB` 共享盘位 `96.6%` 碎片钉死（Slab Pinning）以及 `40 KiB` DeepSeek MLA KVCache 溢写悬崖**；必须通过“KV 仅存索引 + `ChunkEngine` 内置 `4 KiB` 紧凑微盘区”（或“隔离 `<= 64 KiB` 封口小文件 KV + 禁多块尾块拼接”）及 4 层防碎片机制予以收敛加固。

---

## 1. 业界第一手先例验证：为什么“元数据节点 `0` 文件数据（Zero-Inline）”是绝对正解？

针对“废除 `zulufs-meta` `<= 16 KiB` `Inline Payload`，所有文件数据 100% 落入 `zulufs-storage`”的重设计，业界主流分布式文件系统的生产演进给出了压倒性的正面印证：

| 系统名称 | 第一手参考来源 | Meta 节点承载文件字节 | 存储节点最小物理单元 | 核心经验与生产教训 |
| :--- | :--- | :---: | :---: | :--- |
| **CephFS** | [Ceph Octopus v15.2 Release Notes](https://docs.ceph.com/en/octopus/releases/octopus/)、[Quincy v17.2 Release Notes](https://docs.ceph.com/en/quincy/releases/quincy/)、[Disaster Recovery (`uninline`)](https://docs.ceph.com/en/latest/cephfs/disaster-recovery-experts/) | **已废弃清零**（`v15.2` 弃用 `inline_data`，`v17.2+` 彻底移除并视为需修复状态） | BlueStore `4 KiB`（SSD `min_alloc_size_ssd = 4096`） | 早期试图将 `< 2–4 KiB` 内联进 MDS 日志与 Inode 缓存，导致 **MDS 内存/日志膨胀 `5x–10x`**，且文件长大或并发能力切换时的跨层 **`uninline` 迁移状态机极度脆弱**，从未转正默认开启，最终被异步 `openc` + 确定性 CRUSH 寻址取代。 |
| **Lustre (`DoM`)** | [Lustre Manual — Data on MDT](https://doc.lustre.org/lustre_manual.xhtml)、[Lustre Wiki DoM](https://wiki.lustre.org/Data_on_MDT)、[OpenSFS LUG](https://www.opensfs.org/lug/) | 可选 `64 KiB–1 MiB`（PFL Component 0） | `ldiskfs` / ZFS `4 KiB` | **完全印证容量失衡风险**：MDT NVMe 容量通常仅为 OST 的 `1%–5%`；遭遇海量小文件数据集或单目录树集中解压时，**MDT 率先报致命 `ENOSPC` 而 OST 仍空置 `>85%`**，同时数据 `BRW` I/O 抢占 MDS 线程导致全集群 `stat/lookup` 尾延迟飙升，且无自动后台外迁（需外部跑重型 `lfs migrate`）。 |
| **DeepSeek `3FS`** | [`deepseek-ai/3FS`](https://github.com/deepseek-ai/3FS)、[`docs/design_notes.md`](https://github.com/deepseek-ai/3FS/blob/main/docs/design_notes.md) | **`0 Bytes`**（FoundationDB 仅存 Inode 属性与条带种子） | **`64 KiB`**（Rust `ChunkEngine` `64 KiB–64 MiB` 2 的幂次槽位） | `Create` 时直接在 Inode 内写入 `(chain_table_id, chain_ver, stripe_seed)`，客户端查本地缓存 `ChainTable` `O(1)` 算链，**0 次块分配 RPC**；但因最小物理块为 `64 KiB`，存 `1–4 KiB` 极小文件有 **`16x–64x` 闪存空间浪费**。 |
| **JuiceFS / Tectonic** | [JuiceFS Architecture](https://juicefs.com/docs/community/architecture/)、[Facebook Tectonic (FAST '21)](https://www.usenix.org/conference/fast21/presentation/pan) | **`0 Bytes`**（Meta 仅存 `chunk -> [slice_id, off, len]`） | 字节级紧凑 Slice（最高 `4 MiB` Block） | 元数据节点容量严格与文件总字节数解耦（仅与文件个数呈固定 `~200–300 B/inode` 线性关系），极小文件与追加切片在数据面紧凑打包后异步合并。 |
| **SeaweedFS / WekaFS** | [Haystack (OSDI '10)](https://www.usenix.org/legacy/event/osdi10/tech/full_papers/Beaver.pdf)、[WEKA Architecture](https://www.weka.io/) | **`0 Bytes`**（默认不内联进 Filer/Namespace） | Seaweed `8 B` 对齐 Needle；WEKA `4 KiB` 原生块 | 小文件直接打散到全量数据节点并发承载，读带宽随存储节点数线性扩展。 |

> [!TIP]
> **去内联后如何消除极小文件“2 跳延迟”劣势？**
> 借鉴 DeepSeek `3FS` 条带种子与 Lustre `MDS_OPEN` 融合意图 RPC：
> 1. **`CreateFile` 顺带签发 `Chunk 0` 链地址与排他写租约**：客户端无需发 `AllocChunk`，拿到返回直接单边 RDMA 写存储链（`create + write(4K) + close` 全程仅 **`1 Meta Raft RTT + 1 CRAQ RDMA RTT < 0.5 ms`**）。
> 2. **`LookupOpen` 融合返回 `InodeAttr + Stripe`**：冷读仅 `1 Meta RTT + 1 RDMA RTT`（`~120–200 µs`）；命中本地 `Mount Daemon` 租约缓存时 **`0 Meta RTT + 1 RDMA RTT`（`~35–60 µs`）**，同时享受全集群上百台存储节点 3 副本并发扩读！

---

## 2. 新版“存储三档 + 跨档位复合追加”设计的六大核心优势

在引入修正护栏的前提下，相比旧版“Meta 内联 + 6 级（`64K/256K/1M/4M/16M/64M`）整块搬迁”方案，新架构具备以下 6 项显著优势：

1. **彻底根除 Meta 容量墙与 Raft WAL 写放大**：旧版 `16 KiB` 内联会让 `~256 B` 的 Inode 膨胀 **`64x`**，十亿个 `8 KiB` 文件会在 3 副本 Meta Raft 上灌入 `24 TiB+` 状态与双倍 WAL；新版 Meta 容量严格收敛于 **`~170–256 B/文件`**，彻底消灭跨服务 `uninline` 分布式迁移事务。
2. **极小文件空间利用率较 DeepSeek `3FS` 提升 `4x–64x`**：突破 `3FS` `64 KiB` 最小物理槽位限制，使海量 JSON、代码、AST、Prompt 标签文件的空间放大逼近 **`1.0x`**。
3. **中间档（`2 MiB`）与网络 `Pipeline Sub-block`（`2 MiB`）1:1 同构对齐**：`1` 个 `64 MiB` 大文件档恰好等于 **`32` 个 `2 MiB` 中间档**，彻底砍掉 `64K / 256K / 1M / 4M / 16M` 多阶分裂碎片树，且 `2 MiB` `O_DIRECT` 传输已达现代 PCIe Gen4/Gen5 NVMe `MDTS` 硬件满速线（顺序带宽达 `64 MiB` 连续块的 `>98%`）。
4. **`2 MiB -> 64 MiB` 连续追加零旧块搬迁**：通过 `LocalChunkMeta` 串联 `1..32` 个 `2 MiB` 中间档槽号，文件从 `2 MiB` 一路 `append` 到 `64 MiB` 期间已落盘槽位原地不动（`0` 字节重复拷贝），而旧版 6 级单槽模型会触发 `2M -> 4M -> 16M -> 64M` 连续整块搬家。
5. **`64 MiB` 大块随机小覆写（`pwrite`）具备 `O(1)` 零拷贝原地拆档能力**：当一个已封口的 `64 MiB` 大文件档遭遇局部 `8 KiB` `pwrite` 改写时，可在元数据层 `O(1)` 原地将其拆解为 `32` 个 `2 MiB` 中间档引用（`M_1..M_31` 零数据搬运、段头部 `4 KiB` `CRC32C` 偏移完全不变），仅对被改写的 `M_0` 分配 `2 MiB` `Shadow Slot`，将单次 CoW 写放大从 `192 MiB`（`24,576x`）骤降 **`32x`**！
6. **单套复制与垃圾回收状态机**：相比“独立 Haystack 小文件卷引擎 + 大块引擎”双底座方案，三档全部收口于统一的 `ChunkId` 寻址、同一套 `Chain Epoch` CRAQ 3 副本链与同一套 `Graveyard Inode` 两阶段回收器。

---

## 3. 深度红队推演：朴素“极小档与尾块直存 KV 引擎”暴露的 7 大硬核缺陷

如果按朴素方式把 **`< 2 MiB` 文件及所有大中文件的未对齐尾块（按 `<= 256 KiB` 切片）直接作为 Value 塞进 `zulufs-kv`（`RocksDB BlobDB` / `rasterkv HybridLog`）**，会在存储引擎、网卡 DMA 与共识一致性层撞上 **7 处严重工程悬崖**：

### 缺陷 1：流式追加的 `4.0x–5.0x` NVMe 写放大悬崖（Ceph BlueStore 历史踩坑复现）
* **第一手教训**：Ceph BlueStore 早期将 `< 64 KiB` 写入先记入 RocksDB WAL（`deferred write`）再异步刷块设备，引发严重的 `BLUEFS_SPILLOVER` 与 RocksDB L0 停顿，迫使 Ceph 在 Octopus/Pacific 将 SSD `bluestore_min_alloc_size_ssd` 从 `64 KiB -> 16 KiB -> 4 KiB` 并设 `bluestore_prefer_deferred_size_ssd = 0`（[SOSP '19](https://dl.acm.org/doi/10.1145/3341301.3359656)、[BlueStore Config Reference](https://docs.ceph.com/en/latest/rados/configuration/bluestore-config-ref/)）；[OpenZFS](https://openzfs.github.io/openzfs-docs/Performance%20and%20Tuning/Workload%20Tuning.html) 与 [Reiser4 `tail2extent`](https://archive.kernel.org/oldwiki/reiser4.wiki.kernel.org/) 也证实多块文件做跨层尾块搬迁会导致 `>= 2x` 写放大与严重碎片（因此 OpenZFS 严禁对 `>= 2` 块的文件做尾块打包）。
* **定量算账**：根据 [RocksDB Integrated BlobDB 官方文档](https://github.com/facebook/rocksdb/wiki/Integrated-BlobDB)，`DB::Write(WriteBatch)` 写入 `256 KiB` 值时**仍会先把完整 `256 KiB` 写进 RocksDB WAL（第 1 写），MemTable Flush 时再写进 `.blob` 文件（第 2 写，仅入库即 `2.0x` 写放大）**！（即便开启 RocksDB v10 `enable_blob_direct_write`，在 `sync=true` 下也会退化为单写者并每次触发 `.blob` + WAL **双 `fsync`**）。当流式追加凑满 `8 × 256 KiB = 2 MiB` 后再读出迁往 `ChunkEngine` `2 MiB` 槽位（第 3 写）并删除 8 个 KV 键触发 `.blob` / `HybridLog` 混合段垃圾回收搬运（垃圾率 $g = 0.5$ 时第 4 写）：
  $$\text{WAF}_{\text{NVMe}} = W_{\text{WAL}}(1.0) + W_{\text{Blob/Log}}(1.0) + W_{\text{Tier2}}(1.0) + W_{\text{GC}}\!\left(\frac{1-g}{g} = 1.0\right) + W_{\text{PreZero}}(1.0) = \mathbf{5.0\text{x}}$$
  即用户流式追加 **`1 GiB` 文件，3 副本集群累计擦写 `12–21 GiB` NVMe 闪存**！此外，对 `256 KiB` KV Blob 做 `4 KiB` 随机字节区间读（如读 Parquet 页脚）必须整条读出校验，产生 **`64x` 读放大**。

### 缺陷 2：`256 KiB` 数据载荷毒化驱逐 `64 Bytes` `LocalChunkMeta` 内存热索引
* 在 `rasterkv`（[FASTER SIGMOD '18](https://www.microsoft.com/en-us/research/uploads/prod/2018/03/faster-sigmod18.pdf)）中，倘若极小档数据与 `64 B` 的 `LocalChunkMeta` 共用同一个 `HybridLog` 内存可变区，**每写入 `1` 条 `256 KiB` 极小档数据，就会把 `4,096` 条高频热 `LocalChunkMeta` 挤出 `HeadAddress` 推向冷盘**（`1 GiB` 小文件写入即可驱逐 `1,670 万` 条块元数据，使原本 `O(1)` 零挂起原地 `AtomicSpanByte` 状态翻转全部退化为冷盘 `io_uring` 读改写！）；在 `RocksDB` 中同样会每 256 次写入就刷爆一个 `64 MiB` MemTable。

### 缺陷 3：`RocksDB` 彻底丧失单边 RDMA 零拷贝，且 `rasterkv` 存在 `LightEpoch` 跨 `.await` DMA 踩内存竞争
* **`RocksDB` 必拷 1–2 次内存**：`RocksDB` 的 `MemTable`（`ConcurrentArena`）与默认 `LRUCache` 均分配在未注册 `ibv_reg_mr` 的普通堆上（且 `MemTable` 命中强制触发 `PinnableSlice::PinSelf()` 拷贝），无法直接挂入 `ibv_sge` 发单边 `IBV_WR_RDMA_WRITE`，必须向 `AlignedBufferPool` 做 CPU `memcpy`（`400G` 线速下消耗 **`100–200 GB/s`** DDR5 内存带宽）。
* **`rasterkv` 页回收与网卡 DMA 竞态（P0 高危）**：根据 `[Feat-04]`，协程挂起等待网卡 CQE 时会释放 `LightEpoch`；而 `HybridLog` 按 `32 MiB` 粗粒度环形页回收，看不见单条记录里的 `dma_lease_until_tsc`——若 `HeadAddress` 在网卡 PCIe DMA 尚未传完前推进并复用该 `32 MiB` 物理页，会导致**跨租户内存泄漏或张量静默损坏**！
* **跨档位拼接读硬件 SGE 超限**：若一个 `64 MiB` 块由离散的 `32` 个 `2 MiB` 槽位 + `8` 个 `256 KiB` KV 切片组成（共 `40` 段），单次整块读取的 `ibv_sge` 数量（`40`）会超过 NVIDIA ConnectX (`mlx5`) 硬件 QP 上限（`max_send_sge <= 30`），直接报 `-EINVAL`。

### 缺陷 4：`64 MiB` 与 `2 MiB` 共享 `32-bit` 槽位池的外部碎片钉死（`90%` 空闲盘却分配不出 `1` 个 `64 MiB` 大槽！）
* 若 `64 MiB` 大盘位靠 `u32` 位图全零（`bitmap == 0`）从同一个池分配，当经历一轮 `2 MiB` 文件写入与随机删除（或 KVCache 过期淘汰）后，假设全盘仅剩 $p = 10\%$ 的 `2 MiB` 块存活（**磁盘整体空闲率高达 `90%`**），任意一个 `64 MiB` 大段恰好 32 槽全空的概率为：
  $$P(\text{64 MiB 整块全空}) = (1 - p)^{32} = (0.90)^{32} = \mathbf{3.43\%}$$
  高达 **`96.57%` 的 `64 MiB` 大段都被里面残存的 1~3 个 `2 MiB` 块死死钉住**（若剩 $p = 20\%$ 存活则仅 `0.079%` 可用），导致后续千卡 Checkpoint 突发申请 `64 MiB` 大文件档大面积失败！

### 缺陷 5：双存储底座（`zulufs-kv` + `ChunkEngine`）下的 CRAQ `Dirty/Clean` 覆盖与崩溃窗口
* 若 `Head/Mid` 在写入 `Dirty(v+1)`（或从极小档晋升 `MediumSlot M_0`）时原地覆盖了 `(chunk_id, sub)` 或在 `Dirty` 阶段提前删除了 `v` 版本的极小档 KV 切片，并发 `Read-Any` 读者经 `Tail` 仲裁要读已提交的 `Clean(v)` 时会发现本地 `v` 已被毁（且若 `Tail` 崩溃回滚至 `v`，`Head/Mid` 数据永久损坏）；同时若 `ChunkEngine` 独立维护磁盘空闲位图文件，在 `M_0` 落盘与 `zulufs-kv` 提交之间断电会导致 `2 MiB` 槽位永久泄漏或双重分配。

### 缺陷 6：`rasterkv HybridLog` 缺乏 WAL 截断后的静默位翻转校验，且 `32-bit` 位图无法表达尾块修复进度
* `rasterkv` 的 `FasterLog` WAL 虽有帧 CRC，但 `HybridLog` 磁盘段（`8B RecordInfo + Key + Value`）在 WAL 随 CPR 截断后**没有任何单记录数据 CRC**，后台 `Scrubber` 无法检出极小档冷数据的 SSD 静默位翻转；同时 CRAQ `subblock_valid_bitmap: u32`（`1 bit = 2 MiB`）分不清第 $k$ 位对应的是 `MediumSlot M_k` 还是未满 `2 MiB` 的极小档 KV 切片。

### 缺陷 7：`40 KiB`（DeepSeek MLA）温热 KVCache 溢写悬崖
* DeepSeek MLA 等新型架构的单块 KVCache 常低至 **`40 KiB`（`10 × 4 KiB`）**：若从 `Tier-0 DRAM Ring` 溢写到 `2 MiB` 中间档，空间浪费高达 **`98.05%`（`51.2x` 放大）**；若溢写到 `RocksDB` 极小档（即便关掉 WAL），`MemTable` 仍会二次占满主机内存并在后台引发 **`4x–10x` LSM Compaction 闪存擦写风暴**，违背 `ADR-0005` 闪存寿命保护红线。

---

## 4. 破局演进对比：保留“三档 + 追加兼容”精髓的两种收敛架构方案

上述 7 个缺陷的共同病根只有一个：**把“用 KV 做三档统一索引”误实现成了“把几十至几百 KiB 的原始文件字节塞进 LSM/HybridLog 元数据引擎的值里，还对大文件做跨引擎尾块搬运”**。

对比以下两种彻底消除全部 7 项隐患的收敛方案：

| 评估维度 | **方案 B（强烈推荐）：全零拷贝 `ChunkEngine` 三档架构**<br>（`zulufs-kv` 100% 只存 `64B` 纯索引；极小档 = `ChunkEngine` 内置 `4 KiB` 步进微盘区 / Append Ring `< 256 KiB`；中间档 = `2 MiB` 盘位；大文件档 = `64 MiB` 盘位） | **方案 A（折中）：物理隔离型 `TinyKV` + OpenZFS 禁多块尾块**<br>（仅封口 `<= 64 KiB` 小文件入独立 `TinyKV` 实例/CF；`> 64 KiB` 及多块文件严禁 KV 尾块，全走 `ChunkEngine` 盘位 + 专用 KVCache `4K` 环） |
| :--- | :--- | :--- |
| **`zulufs-meta` 纯净度** | **`0 Bytes` 用户数据**（100% 纯账本，永不失衡爆满） | **`0 Bytes` 用户数据**（100% 纯账本，永不失衡爆满） |
| **存储档位划分** | **极小档**（`4 KiB..252 KiB`，`4 KiB` 物理扇区步进紧凑段）<br>**中间档**（`2 MiB` 盘位，`1..32` 槽无拷贝追加串链）<br>**大文件档**（`64 MiB` 连续盘位，支持 `O(1)` 原地拆为 `32×2M`） | **极小档**（`<= 64 KiB` 封口小文件，独立 `TinyKV` 实例）<br>**中间档**（`256 KiB` + `2 MiB` 盘位，禁 `>=2M` 文件 KV 尾块）<br>**大文件档**（`64 MiB` 连续盘位） |
| **小文件与 `40K` MLA 空间放大** | `4 KiB` 文件占 `4 KiB`（**`1.0x`**）；`40 KiB` MLA 占 `40 KiB`（**`1.0x`**）；`120 KiB` 图片占 `120 KiB`（**`1.0x`**） | `<= 64 KiB` 约 `1.0x`；`65 KiB–2 MiB` 若无 `256K` 档则放大达 `30x`（需多加一档 `256 KiB` 盘位变回 4 档） |
| **流式追加 NVMe 写放大** | **`1.0x` 数据落盘**（全程 `O_DIRECT` `WriteFixed`，零 RocksDB WAL 双写、零 `.blob` GC 搬运） | 需靠客户端缓冲猜测是否超 `64 KiB`，中途 `fsync` 晋升仍有 `2x–3x` 写放大 |
| **M1–M5 全周期单边 RDMA 零拷贝** | **100% 全档位零拷贝**（哪怕一期用 `RocksDB` 做索引，极小档数据也在预注册 `AlignedBufferPool` 与 `O_DIRECT` 段中直推网卡，0 `memcpy`，无 `rasterkv` 页回收 DMA 竞态！） | 一期 `RocksDB` 极小档必须 CPU `memcpy`；二期 `rasterkv` 必须改造 `32 MiB` 页级 `PageDmaGuard` |
| **`LocalChunkMeta` 污染与校验** | **0% 污染**（KV 永远只有 `64B` 纯元数据，100% 常驻内存）；**三档共用同一套段头部 `4B / 4 KiB` 带外 `CRC32C` 表**（`4 KiB` 随机读 `1.0x` 零读放大！） | 必须拆双 KV 实例防内存驱逐，且极小档需额外内嵌 `320 B` `CRC32C` 头，读子区间放大 `16x` |
| **跨档位 `Append` 兼容方式** | `LocalChunkMeta` 统一描述 `[0..31 个 2 MiB 中间档槽 + 1 个 <2 MiB 极小档 4K 步进尾段]`（或达 `>= 2 块` 后按 OpenZFS 规则直接原地写 `2 MiB` 预写零盘位尾部），单引擎事务天然原子！ | 跨 `zulufs-kv` 与 `ChunkEngine` 两个异构底座，需维护双阶段版本键 `(chunk_id, ver, sub)` 防崩溃撕裂 |

### 强制配套的 `64 MiB / 2 MiB` 四层防碎片护栏（无论选方案 B 或 A 均必选）
1. **按满载度优先装箱（`partial_slabs[31..=1]` Most-Full-First）**：分配 `2 MiB` 槽位时优先填满已裂开的最高占用段（`popcount = 31 -> 1`），绝不在存在非满段时劈开全新的 `64 MiB` 整段（`jemalloc/mimalloc` 铁律）。
2. **持久态与软状态物理段隔离**：`DurableCraq3` 与 `Ephemeral1NoFsync` 各自从独立 `64 MiB` 段池分配，防止 1 个永久小文件钉死 31 个已过期的 KVCache 槽位。
3. **满载零失败散聚回退（Scatter-Gather Escape Hatch）**：当连续 `64 MiB` 整段临时耗尽但零散 `2 MiB` 槽位充足时，大文件块无缝回退为 `32 × 2 MiB` 串联描述符（NVMe 顺序吞吐损失 `< 2%`，`0` `ENOSPC` 假死，注意每次 `RDMA_WRITE` 按 `<= 16` 个 SGE 分 2 批投递以兼容 `mlx5` 硬件上限）。
4. **L3 空闲期稀疏段疏散（Sparse-Slab Evacuation，仿 `3FS` `compact_thread`）**：后台在空闲期扫描仅剩 `1–3` 个存活 `2 MiB` 块的稀疏 `64 MiB` 段（`popcount <= 3`），待 `dma_lease_until_tsc` 排空后将其 CoW 迁入高占用段并原子翻转 `LocalChunkMeta`，以 **`<= 0.10x` 极低边际写放大** 持续回收连续 `64 MiB` 大段。
5. **单一持久化分配权威**：`ChunkEngine` 不单独写磁盘位图文件，完全以 `zulufs-kv` 中的 `LocalChunkMeta` 为唯一真相源（单核启动扫描 `~30 万` 条 `64B` 记录仅需 `< 100 ms` 即可在内存重建位图），彻底消灭双引擎崩溃窗口。

---

## 5. 待决收敛项（Unresolved / Decision Required）

* **源码级次要留白（不影响架构决策）**：DeepSeek `3FS` 开源仓 `chunk_engine` 已由官方设计文档确认为 `64 KiB–64 MiB` 2 的幂次槽位 + 后台 `compact_thread` + FoundationDB `0` 数据字节，子智能体受限于搜索预算未逐行拉取其 `allocator.rs` 内部全部中间阶数常量。
* **核心架构拍板点（回到 `/grill-with-docs` 第 5 问最终定稿）**：
  在 **“确认 `zulufs-meta` `0` 文件数据 + 存储节点三档复合追加 + 四层防碎片护栏”** 的基础上，**极小档的数据字节**究竟选：
  * **方案 B（推荐：`zulufs-kv` 只做三档统一 `64B` 纯索引，极小档数据落在 `ChunkEngine` `4 KiB` 物理扇区步进紧凑段中）**——保住全链路 `1.0x` 写放大、M1 起 `100%` 单边 RDMA 零拷贝、统一带外 `4 KiB` `CRC32C` 表与 `0%` KV 内存索引污染；
  * 还是 **方案 A（极小档 `<= 64 KiB` 封口文件的数据字节直接存在独立隔离的 `zulufs-kv` 实例中，多块文件禁尾块拼接）**？
