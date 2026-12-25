# `zulufs` 存储盘与 CRAQ 链异常处理及防震荡状态机深度核验报告

**顶层结论（Top-Line Summary）**：将“毫秒级读选路避让、秒级踢链隔离（保留增量）、震荡惩罚盒重入、硬 `EIO` 直驱重建”分层解耦的五态状态机主干方向完全正确，高度契合 DeepSeek `3FS`、Microsoft `PacificA` 与 Ceph RADOS 的生产演进模型。但对照第一手论文与开源实现做形式化边界推演后，原草案存在 **4 处 P0 级线性一致性/群体雪崩漏洞** 与 **5 处 P1/P2 级流量放大与空间泄漏缺陷**（包括 `2.0s` 等长租约在时钟频偏下的 `Read-Any` 陈旧读、切链缺少 `Dirty` 缝合对账、万卡 Checkpoint 突发期 `3s` 写超时连环雪崩、机架交换机闪断 3 次触发 `RFC 2439` 全集群误封 30 分钟、以及 3 坏 2 写改道时的局部覆写丢数据与旧盘吐陈旧读），必须通过下述 **9 项精确补丁** 收敛为生产级 **v2 加固状态机**。

---

## 1. 一手对照基线（Primary-Source Reference Baseline）

| 对标维度 | 第一手论文 / 开源代码来源 | 核心生产机制与关键教训 |
| :--- | :--- | :--- |
| **链式复制切链与 `Read-Any` 租约** | [DeepSeek `3FS` `design_notes.md`](https://github.com/deepseek-ai/3FS/blob/main/docs/design_notes.md)（Issues [`#340`](https://github.com/deepseek-ai/3FS/issues/340)/[`#345`](https://github.com/deepseek-ai/3FS/issues/345)）、[CRAQ (USENIX ATC '09)](https://www.usenix.org/legacy/event/usenix09/tech/full_papers/terrace/terrace.pdf)、[Chain Replication (OSDI '04)](https://www.cs.cornell.edu/home/rvr/papers/OSDI04.pdf)、[PacificA (MSR-TR-2008-25)](https://www.microsoft.com/en-us/research/publication/pacifica-replication-in-log-based-distributed-storage-systems/) | `Read-Any` 下单节点被网络隔离时 `ChainEpoch` 相等无法自拦，必须靠 **`T_local < T_coordinator_grace` 严格非重叠因果租约** 自锁；归队节点必须先链外 `WAITING/CatchUp` 再追加至链尾 `SYNCING -> SERVING`，且记录 `LASTSRV` 防全挂后旧副本脑裂。 |
| **慢盘灰故障与非对称断链** | [Perseus (USENIX FAST '23)](https://www.usenix.org/conference/fast23/presentation/lu)、[IASO (USENIX ATC '19)](https://www.usenix.org/conference/atc19/presentation/panda)、[Panorama (OSDI '18)](https://www.usenix.org/conference/osdi18/presentation/huang) | 严禁用端到端绝对写超时直接踢盘（大并发突发下会引发连环自杀雪崩）；必须剥离网络与下游跳数，测量 **按队列深度 `QD` 归一化的单盘服务耗时与同行中位数比值**，并用跨机架有向观察图做故障责任反转。 |
| **震荡抑制与群体闪断防护** | [IETF `RFC 7196` / BCP 194](https://datatracker.ietf.org/doc/html/rfc7196)（修正 [`RFC 2439`](https://datatracker.ietf.org/doc/html/rfc2439)）、[Ceph `OSDMonitor`](https://docs.ceph.com/en/latest/rados/configuration/mon-config-ref/)、[Kubernetes Node Controller](https://kubernetes.io/docs/concepts/architecture/nodes/) | 早期 `RFC 2439` “抖 2~3 次锁 30~60 分钟”曾造成全网级断网灾难；现代标准强制采用 **连续指数半衰期衰减** + **机架/全局比例熔断豁免** + **低副本残链抢占豁免**。 |

---

## 2. 原草案暴露的 9 项具体缺陷与闭环修复规范

### 缺陷 1（P0 线性一致性）：`2.0s == 2.0s` 等长租约与接收时刻锚定导致分区孤岛盘吐出 `Read-Any` 陈旧读
* **漏洞推演**：客户端拿缓存的 `Epoch 7` 直读被网络隔离的旧 `Mid` `盘B`（`Clean(v=100)`）。因 `盘B` 收不到新表，它本地也是 `Epoch 7`，**`ChainEpoch` 校验会直接放行**！若 `盘B` 按“收到心跳回包时刻 + `2.0s`”算租约，而 `Placement Group` 也按 `2.0s` 切 `Epoch 8`，只要前一次心跳回包在路上慢了 `200 ms` 或两机 `CLOCK_MONOTONIC` 存在 `500 ppm` NTP 调频频偏，`[盘A, 盘C]` 已在 `Epoch 8` 确认新写入 `v=101` 时，`盘B` 仍未自锁，继续向客户端返回旧数据 `v=100`。此外，若进程在 `< 2.0s` 内闪崩重启，`Epoch` 未变会导致内存 `LocalSeq` 归零倒退。
* **闭环修复**：
  1. **因果时间戳锚定与非重叠不等式（`1.5s` vs `2.5s`）**：存储盘必须在**发出心跳请求前**记录 `t_send`，收到回包后仅续租至 `t_send + 1.5s`；`Placement Group` 在**收到心跳时**记录 `t_grant`，必须等满 **`2.5s`**（留出 `1.0s` 绝对物理安全裕量，彻底覆盖时钟频偏与调度毛刺）才准推进 `ChainEpoch`。
  2. **DMA 发射前二次验租 + 启动实例号**：存储盘在读出 `LocalChunkMeta` 后、投递单边 `IBV_WR_RDMA_WRITE` **之前**必须二次校验 `mono_now() < lease_deadline`；心跳强制携带随机 `boot_instance_id`（一旦变化立即按闪崩踢入 `Probation`），且 `Placement Group` Raft 切主当选时先为所有活跃盘重置一个完整 `2.5s` 宽限窗。
  3. **向后兼容只读世代（借鉴 3FS PR `#341`）**：若请求 `req.epoch < local.epoch`，只要该盘当前租约有效且自 `req.epoch` 起连续处于 `Serving` 未曾掉线（`serving_since_epoch <= req.epoch`），可直接放行读取，避免新盘转正升 `Epoch` 时引发客户端无效重试风暴。

### 缺陷 2（P0 静默数据损坏）：切链缩编（`[A, B, C] -> [A, C]` 或 `[A, B]`）缺少 `Dirty` 缝合握手
* **漏洞推演**：
  1. `Tail 盘C` 暴毙、`盘B` 晋升新 `Tail` 时，若 `盘B` 上某块 `Dirty(v=102)` 的 `2 MiB` 子块尚未收齐（`received_mask != expected_mask`）就被盲目转正为 `Clean`，会直接暴露半截撕裂块；
  2. `Mid 盘B` 暴毙切成 `[盘A, 盘C]` 时，`Head 盘A` 可能持有未传到 `盘C` 的局部覆写 `Dirty(v=102)`（改了前 `32 MiB`）。若不先对账就直接放行 `Epoch 8` 改写后 `32 MiB`，`盘A` 与 `盘C` 会带着不同的前半截同时标为 `Clean`，永久破坏副本一致性。
* **闭环修复（`Splice Handshake` 微秒级缝合栅栏）**：
  每次新 `ChainEpoch` 开放前台写之前，`Head` 与新 `Tail` 仅针对在途未决表 `PendingDirtySet`（每盘常态 `<= 64` 个在途块，单键持久化在 `ChunkMetaStore` 中）做一次 `< 1 ms` 握手：
  * 新 `Tail` 上子块位图已收齐的 `Dirty` 块强制推进为 `Clean`（保护旧 `Tail` 可能已确认的写入），未收齐的半截 `Shadow Slot` 立即回滚丢弃；
  * `Head` 将本地 `PendingDirtySet` 与新 `Tail` 的 `Clean` 版本对齐（补推完整块或回滚 `Shadow Slot` 至 `Tail` 版本）后，才正式签发 `(Epoch_new, LocalSeq=1)`。

### 缺陷 3（P0 追赶丢块与脏块残留）：仅靠存活 `Tail` 内存 `Delta Dirty Bitmap` 做闪断增量追赶
* **漏洞推演**：① 10 分钟窗口内存活 `Tail` 若自身发生重启，内存位图瞬间清零，恢复盘会漏同步全部增量；② `盘B` 掉线前写了一半 `Dirty(v=102)`，重编链将其回滚回 `v=101` 且此后 10 分钟无人再写该块，位图里该位为 `0`，`盘B` 归队后残留脏版本；③ 位图漏记 `ADR-0009` 两阶段 `Graveyard` 在此期间执行的删块指令，导致物理盘位泄漏。
* **闭环修复（无范围扫描持久化 `ChainMutationLog` + `~6 MiB` 纯键摘要兜底）**：
  1. **零额外 `fsync` 环形变更日志**：链上所有活跃成员在提交 `Clean(v)` 或 `DeleteChunk` 的**同一个 `ChunkMetaStore` 原子 `KvWriteBatch`** 中，顺带写入定长序号点键 `(chain_id, log_seq_be8) -> Upsert(ChunkId, ver) | Delete(ChunkId)`（每链环形保留最近 `16,384` 条，严格定长点键寻址、零范围扫描开销）。
  2. **归队先清本地残留 `PendingDirtySet`**：恢复盘在拉增量前先读取本地单键 `pending_dirty/{chain_id}`，回滚所有掉线前未提交的 `Shadow Slot`。
  3. **超窗 `~6 MiB` 纯键摘要对比（免 `16 TiB` 盲拷）**：若离线时长超出环形日志容量，由于单块 `64 MiB`，整块 `16 TiB` NVMe 最多只有 `262,144` 个块，其 `(ChunkId, committed_version)` 摘要仅 **`~6 MiB`**（通过 `export_logical_snapshot` 扫描 `< 50 ms`），与存活 `Tail` 对比后仅拉取差异块并**同步物理删除 `Tail` 上已不存在的 `Graveyard` 孤儿块**。

### 缺陷 4（P0 陈旧读与盘位泄漏）：场景 7（3 坏 2 `ReadOnlyDegraded`）触发 `ChunkStripe` 写改道的三大陷阱
* **漏洞推演**（注：`ADR-0011` 的满盘 `ENOSPC` 已存在块扩容改道同样命中此漏洞）：
  1. **局部 `pwrite(4 KiB)` 抹零 `63.996 MiB`**：`ChunkStripe` 以 `64 MiB` 整块粒度改指新链 `#99`；若对旧链 `#12` 上已存在块只做 `4 KiB` 局部改写并切到新链 `#99`，新链其余 `63.996 MiB` 全是预写零！
  2. **旧链存活孤苗 `[盘A]` 吐陈旧读（P0 一致性破坏）**：改道提交后，旧链 `#12` 的 `[盘A]` 仍在 `ReadOnlyDegraded` 正常接读！其他持有旧 `InodeAttr` 缓存（以为没有改道）的计算节点仍按 `Stripe Seed` 去读 `[盘A]`，直接读到改道前的老数据！
  3. **旧链盘位永久泄漏**：`ChunkStripe` 指向新链 `#99` 后，未来 `unlink` 只会删 `#99`，旧链 `#12` 上的旧块（及二次改道 `#99 -> #105` 的中间块）永久泄漏，甚至在 `#12` 恢复时被重新复制成 3 份垃圾。
* **闭环修复（服务端 RDMA 补齐 + 旧盘重定向墓碑 + 延迟回收队列）**：
  1. **新块/整块覆写直写，局部覆写由新链 `Head` 直拉补齐**：客户端先调 `zulufs-meta` Raft 串行锁定改道目标链 `#99`（防双写者各自改道不同链冲突）；若该块此前已分配且非整块覆写，由**新链 `#99` 的 `Head`** 加本块互斥锁，直接通过存储间 RDMA 从旧链孤苗 `[盘A]` 拉取有效子块并合并新补丁后三副本落盘。
  2. **改道生效前向旧链存活盘写 `RedirectedTombstone`**：`[盘A]` 立即标记该块为“已改道墓碑”并释放本地物理盘位；任何持旧缓存误读 `[盘A]` 的客户端立刻收到 `ChunkRedirectedRefreshMeta` 强制回 `zulufs-meta` 刷新路由，**100% 根除陈旧读**且防止旧链恢复时回拷死块。
  3. **同批次持久化 `DeferredChunkReclaimQueue`**：在 `CommitChunkRedirect` 的同一条 Meta Raft 日志里，将 `(old_chain_id, inode_id, chunk_idx)` 记入 `KeySpace::LockAndOrphan` 待回收队列；待旧链恢复后由后台 `graveyard_gc` 幂等通知旧链全体成员彻底删净。

### 缺陷 5（P0 群体雪崩）：万卡 Checkpoint 突发期“在途写超 `3s` 踢盘”引发全集群连环自杀
* **漏洞推演**：万卡同步刷 `120 TiB` 物理写撞上 SSD FTL GC 时，三跳排队累加普遍超 `3s`；若踢掉最慢的 `5%` 盘，会打断 `14.3%` 的链引发整块重传 + 修复读，瞬间压垮剩余 `95%` 满载盘。同时不看队列深度比 `<20%` 吞吐会把冷链空闲盘误判为慢盘。
* **闭环修复（`Perseus/IASO` 队列归一化同行离群检测 + 全局熔断）**：
  * 剥离网络与下游等待，仅在本地非空队列（`io_uring` `QD >= Q_min`）下计算单次 `2 MiB` 落盘 `P99` 耗时与同机型同行中位数的比值 `SlowdownRatio`：连续 `3s` 比值 `>= 4x` 进 `DegradedSlow`（摘除全部 `Read-Any` 读流量减轻读写干扰）；仅当单次本地 I/O `> 3s` **且** `SlowdownRatio >= 8x` 持续离群才踢入 `FencedOffline`（全集群一起忙时比值 `~1.0x`，**`0` 误踢**）。
  * `Placement Group` 硬置三大熔断阀：慢盘踢链限流（`<= 1%` 盘/分钟）、`min_up_ratio = 0.70`、`min_in_ratio = 0.75`（且 `FatalIoError` 严格限定为底层介质 `EIO / EROFS / ENODEV`、NVMe SMART 致命位或 KV WAL 损坏，排除 `ENOSPC / EAGAIN / ENOMEM`）。

### 缺陷 6（P1 诬告好盘）：非对称数据面分区（`Head -> Mid` RDMA 断，但 `Mid <-> Meta` 心跳绿）
* **漏洞推演**：若坏的是 `Head` 自己的数据网卡上联口，它会同时连不上 32 条链的 `Mid`，轻信 `Head` 单方投诉会一次性冤杀 32 块健康 `Mid` 盘；反之若只信控制面 TCP 心跳，`Mid` 的 RDMA 网卡挂死会让所有经过它的写链永久卡死。
* **闭环修复（绑核票据心跳 + `Panorama` 跨机架见证责任反转 + RoCEv2 重散列）**：
  * 心跳报文必须附带所有绑核 `worker` 线程推进的单调票据及存储网 RDMA 探活计数；
  * 跨至少 `2` 个不同机架（ToR）的邻居联合举报才判 `Mid` 掉线；单一观察者大面积投诉他人而其他跨机架同行均看其正常时，**责任反转直接隔离该故障观察者**；
  * 若仅单对节点间某条 RoCEv2 五元组落入交换机坏链路黑洞，先 `< 200 ms` 随机换 UDP 源端口重建 QP 切 ECMP 路径，仍不通则仅对该单条链换序/换单盘，绝不全局踢好盘。

### 缺陷 7（P0 群体误封 30 分钟）：离散“3 次掉线封禁 30 分钟”遭遇机架交换机抖动引发 `RFC 2439` 停机事故
* **漏洞推演**：某机架 ToR 交换机或双机架上联因固件/PFC 抖动在 5 分钟内闪断 3 次（每次 3 秒），第 6 分钟网络已完全恢复，但“掉线 `>= 3` 次硬锁 30 分钟”会把 `1/3` 乃至 `2/3` 的盘全部关进小黑屋长达 **30 分钟**，人为制造全集群瘫痪。
* **闭环修复（`RFC 7196` 连续指数半衰期 + 群体抖动豁免 + 残链保命抢占）**：
  1. **连续指数衰减 `PenaltyScore`（半衰期 `H = 180s`）**：单机孤立单盘掉线 `+1500`、整机孤立掉线 `+1000`；低于 `6000` 时冷静期按 `15s ~ 60s` 线性缩放，累计突破 `6000`（需短时间连续孤立震荡 `4~6` 次）才进入封禁（上限 `15 min`，跌回 `1500` 自动解封）。
  2. **机架/全局关联闪断 `+0` 豁免**：若 `5s` 窗内同机架 `>= 50%` 机器或全集群 `>= 20%` 盘同时失联，识别为交换机/供电群体事件，**惩罚分 `+0`**，仅施加 `5~15s` 随机抖动错峰重连防惊群。
  3. **残链保命抢占（`LASTSRV` 豁免）**：冷静期与封禁**仅在链上活跃 `Serving` 副本 `>= 2` 时生效**；一旦某条链跌至 `< 2` 副本，归队的合法血统成员**立即豁免冷却优先救链**。

### 缺陷 8（P1 写尾延迟污染）：`ProbationSync` 考察期过早挂入前台活跃写链
* **漏洞推演**：刚震荡回来的盘往往光模块高误码或 SSD 正卡顿；若在 `15~60s` 考察与大块追赶期直接挂在活跃写链尾部同步转发，它会拖垮前台万卡 Checkpoint 尾延迟，或耗尽 `Active Tail` 的 `Hop-3` RDMA 固定缓冲配额，且再次掉线会多触发 2 次 `ChainEpoch` 切换。
* **闭环修复（拆分为 `4a 链外冷静追赶` $\to$ `4b 亚秒级挂尾收口`）**：
  * **`4a. ProbationCatchUp`（链外脱机，`0` 次 `ChainEpoch` 变更）**：完全不接入前台写链！使用独立后台 `RebuildPool` 缓冲拉取历史 `ChainMutationLog` 增量并跑完冷静期自检；此阶段即使反复震荡掉线，**前台读写 `0` 抖动、`0` 切链**。
  * **`4b. TailSyncing`（链上挂尾 `< 1s` + `250 ms` 快速熔断）**：仅当冷静期达标**且**剩余增量差 `< 64 MiB` 时，才升 `ChainEpoch` 挂入链尾同步最后几毫秒在途写（带单块版本号防倒退过滤；若 `250 ms` 超时立刻熔断踢回链外），追平瞬间升 `ChainEpoch` 就地转正为新 `Tail`（`[A, C, B]`）。

### 缺陷 9（P2 重建流量浪费与慢震荡死循环）：失联 11 分钟刚拉起新盘 `D` 重建、第 12 分钟老盘 `B` 复活的裁决
* **闭环修复（`4-Gate` 单次成本门控回切）**：
  若新盘 `D` 已进入 `TailSyncing/Serving` 或进度 `>= 70%`，直接令老盘 `B` 作废回收空间；仅当 **① 本轮未曾回切过（`pivot_count == 0`，防慢震荡无限重置进度）、② `B` 通过 `30s` 健康考察且未达封禁分、③ `D` 剩余待拷量比 `B` 增量大 `>= 256 GiB`** 时，先将 `D` 置为**冻结热备（暂不删已拷块）**，由 `B` 完成 `~6 MiB` 纯键摘要对账（含清理 `Graveyard` 孤儿块）并转正后才释放 `D`；若 `B` 半途再掉线，`D` 立即从冻结进度无缝续传。

---

## 3. 加固版（v2）存储盘与 CRAQ 链异常处理全景状态机

```mermaid
flowchart LR
    H["1. Serving (健康3副本, 1.5s本地因果读租约)"] -->|"QD归一化慢 >=4x"| S["2. DegradedSlow (摘除读流量, 0切链)"]
    H -->|"2.5s宽限到期 或 跨机架见证断连"| F["3. FencedOffline (秒级缩2副本+缝合对账, 盘内记16K环形日志)"]
    S -->|"本地IO>3s 且 比同行慢>=8x"| F
    F -->|"心跳恢复: 进链外惩罚盒"| P4A["4a. ProbationCatchUp (链外RFC7196冷静+后台拉增量, 0切链!)"]
    P4A -->|"冷静达标 且 残差<64MiB"| P4B["4b. TailSyncing (挂链尾<1s收口, 250ms快速熔断)"]
    P4B -->|"追平就地转正新Tail"| H
    F -->|"硬介质EIO秒达 / 失联满10m"| E["5. EvictedRebuilding (异机新盘走4a->4b重建, 支持单次成本回切)"]
```

### 加固版（v2）七大场景最终核验矩阵

| 场景 | v2 加固判定与执行机制 | 隔离/生效耗时 | 线性一致性与防风暴保障 |
| :--- | :--- | :---: | :--- |
| **1. Latency 抖动** | 客户端 EWMA 延迟选路 + 越过滑窗 `P99` 对冲读 | `< 5 ms` | `0` 切链，纯数据面无感吸收 |
| **2. Throughput 下降** | `Perseus` 队列归一化本地 `io_uring` 耗时比同行慢 `>=4x` 摘读；`>3s` 且 `>=8x` 离群才踢写（受 `70%` 全局熔断保护） | `3 s` | 万卡 Checkpoint 集体繁忙时比值 `~1.0x`，**`0` 误踢雪崩** |
| **3. 短暂失联 / 非对称断链** | 发送端 `1.5s` 硬自锁 < 控制面 `2.5s` 切链 + `Splice Handshake` 缝合 `Dirty`；非对称断链用跨机架见证防坏 `Head` 诬告 | **`2.5 s`** | **100% 杜绝孤岛旧盘 `Read-Any` 陈旧读与半截块撕裂** |
| **4. IO 错误** | 单块 CRC 错误拉兄弟盘自愈；仅真实介质 `EIO/EROFS/WAL损坏` 主动自杀直入 `EvictedRebuilding`（受 `75%` 熔断线保护） | **`< 1 s`** | 秒级剔除物理坏盘，且防内核瞬态 `ENOMEM/EAGAIN` 误自杀 |
| **5. 长期失联 (`>10m`)** | 异机新盘 `D` 先走链外 `4a` 全量拉取、最后 `<1s` 走 `4b` 转正；老盘若在 `D < 70%` 复活支持 **1 次冻结保底回切** | `2.5s` 隔离 | 新盘追赶期不占前台 `Hop-1..3` 缓冲，防慢震荡无限重置重建 |
| **6. 失联后快速恢复** | 先清本地残留 `Dirty` 影子槽，在**链外 `4a`** 重放持久化 `ChainMutationLog` 并熬过冷静期，最后 `<1s` 挂尾转正 | `15s` 链外考察 | 存活 `Tail` 重启也不丢增量日志，再掉线对前台 **`0` 切链冲击** |
| **7. 两副本震荡上下线** | `RFC 7196` 半衰期惩罚（机架群体抖动 `+0` 豁免，`<2` 副本保命抢占）；3 坏 2 时孤苗保读，新写经 **新链 `Head` 补齐 + 旧盘 `RedirectedTombstone` + `DeferredReclaimQueue`** 改道 | `<= 2.5 s` | **封禁期 `0` 切链风暴、机架闪断 `0` 误封停机、局部覆写改道 `0` 丢数据、`0` 陈旧读、`0` 盘位泄漏** |

---

## 4. 未决权衡项（Unresolved Policy Tunables for Operator Configuration）

各一手文献对以下两项运维阈值存在场景化取舍，建议作为集群可配置参数暴露并固定默认安全值：
1. **单租约时长组（默认 `HB = 500 ms` / 本地自锁 `1.5 s` / 控制面切链 `2.5 s`）**：在虚拟化或超售宿主机环境（可能出现 `> 1s` vCPU Steal 停顿）下需允许调大至 `1s / 3s / 5s` 以避免宿主机抖动触发频繁假掉线。
2. **`ReadOnlyDegraded` 下超大型已提交块（`64 MiB`）局部小覆写的改道阈值**：默认由新链 `Head` 通过存储间 RDMA 自动补齐旧块（对业务 100% 透明不断写）；若集群内部跨机架恢复带宽已满载，可通过配额限速改道补齐并发度。
