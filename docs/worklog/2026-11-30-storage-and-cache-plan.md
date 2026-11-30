# 开发计划：统一持久化提交点、增量快照与持久化构建缓存

- 日期：2026-11-30
- 状态：M1/M2/M3/M4 全部已验收（含真实 Docker 冷/热编译对照、P4 13 项回归、门禁语义等价改进后 36/36 杀死 + 0/10 误杀）
- 基线依据：[2026-11-30 存储与续跑耗时基线报告](../experiments/2026-11-30-storage-baseline.md)（commit `6f37a78` / `4d6fede`）
- 对照结果：[2026-11-30 M1–M4 对照报告](../experiments/2026-11-30-m1-m4-results.md)
- 当前结论：基线数据已证实两个核心瓶颈——（1）单步持久化 `fsync` 过密（单次 `Commit` 4 次 `fsync` 占 69.1%，单次 39 s 的 P3 运行累计 952 次 `fsync`、持久化占 7.2%–15.5%）且全量快照冗余率 99.11%（115.59 MiB 写放大 + 1.14 s 全链恢复）；（2）Docker `go_check` 每次使用空 tmpfs `GOCACHE` 冷编译，在真实 P3 运行中占端到端耗时 35.2%–45.7%（9.8–21.1 s）。

---

## 一、目标与范围

### 目标

1. **第一优先（存储与恢复主线）：统一每步提交点 + CAS 增量快照 + 恢复路径优化**
   - 将单步中分散的检查点、账本更新与关键 trace 归并为**同一个提交点**，大幅削减 `fsync` 次数。
   - 在该提交点内引入**内容寻址（CAS）增量工作区快照**，消除 99.11% 冗余写入与磁盘膨胀，并支持安全 GC。
   - 优化恢复路径：全链校验改为**仅校验 head 与哈希链元数据**（不重复解码 115 MiB 工作区全量内容）；评估并优化 `Workspace.Restore` 的逐文件 `fsync` 开销。
   - 保持对历史 `legacy`（`FileCheckpointStore`）格式的只读兼容，不破坏 P0 离线回放与 P2 已有审计/回归。
2. **第二优先（端到端最大延迟收益）：每目标独立持久化 `GOCACHE` 卷**
   - 为每个目标（target/session）分配独立的持久化 Go 构建缓存卷，消除同一运行内及跨步 `go_check` 的重复冷编译；**严格禁止跨目标共享**，避免缓存投毒。
   - 使用 P4 全部 13 项沙箱越权用例做安全回归，并新增跨目标缓存隔离用例。
3. **验证增强（穿插在两项实现中）**
   - 新统一提交路径的**崩溃点故障注入**（覆盖所有中间状态，确认零损坏、零重复结算、零孤儿误用）。
   - **门禁变异测试**（构造确定性代码/证据变异体，验证质量门禁的拦截能力与边界）。

### 明确不做

- 不单独给 `budget.Ledger` 另写独立 WAL，不做 128 并发压测。
- 不做 HTTP/gRPC 服务化、租约 Worker、容器常驻（避免与另一项目叙事重叠，并遵守 `REQUIREMENTS.md` 边界）。
- 不新增付费模型生成实验（所有存储与缓存对比均可在离线重放和确定性本地/Docker 负载上完成）。

---

## 二、第一优先：统一提交点、CAS 增量快照与恢复路径

### 2.1 问题诊断（来自基线实测）

| 指标 | 基线 (`FileCheckpointStore` + 独立 budget/trace) | 根因 |
| --- | --- | --- |
| 单次 `Commit` 耗时 | P50 25.06 ms / P99 31.13 ms | 4 次 `fsync` 占 17.57 ms（69.1%），1 MiB JSON 序列化占 6.31 ms（24.8%） |
| 单次 P3 运行 `fsync` 次数 | 508–952 次（`remark42-02` 952 次） | 检查点 113×4 + 账本 20×4 + Trace ~420×1 |
| 磁盘占用（113 步） | 115.59 MiB（114 文件） | 每步内嵌整棵工作区 base64，冗余率 99.11%（唯一 blob 仅 66 个 / 753.1 KiB） |
| 恢复 `LoadChain`（113 步） | P50 1,135.45 ms | 逐文件解码 + `MarshalIndent` 规范比对 + 哈希全部 115.6 MiB |
| 恢复 `Workspace.Restore`（60 文件） | P50 394.75 ms | 逐文件 `file.Sync()` + 逐目录 `dir.Sync()` |

### 2.2 核心设计

#### A. 统一提交点：单文件 NDJSON 追加日志（`commits.log`）+ 独立文件 CAS Blob Store

将原先每步分散的 `checkpoints/<sha>.json` + `head.json` + `budget.json` + `trace.jsonl` 多次独立 `fsync`，收敛为基于**单写者 NDJSON + `sha256` 追加提交日志（`commits.log`）**的统一提交点，同时保留 blob 为独立文件：

1. **布局（新存储后端 `JournalCASStore`，实现 `stepresume.CheckpointStore`）**：
   - `objects/<sha256>`：不可变文件内容 blob（独立文件、按原始字节存储，不做 base64 膨胀；单层目录保证单步无论写入多少新 blob，目录只需 1 次 `dir.Sync()`）。仅当工作区出现**新哈希**时写入并 `fsync`；在 `remark42-02` 113 步中，总计仅 **66 个唯一 blob**（首步 60 个，后续 112 步累计新增 6 个）。
   - `commits.log`（追加写，单文件，NDJSON 紧凑 `json.Marshal` 编码）：每行一条提交帧，包含：
     - `version`, `sequence`, `generation`, `previous_sha256`, `identity_sha256`
     - `manifest`：`[]ManifestEntry{Path, Mode, BlobSHA256, Size, Directory}`（替代内嵌 `Data []byte`，60 文件仅 ~6 KB）
     - `continuation`（紧凑 JSON）
     - `budget`（当前最新 `budget.Snapshot` 锚点，随提交点落盘）
     - `trace_events`（本步产生的关键 trace 事件批次，随提交点一次性落盘）
     - `frame_sha256`：整条帧的 SHA-256，用于启动/恢复时识别写到一半的尾部（torn tail）或中间帧字节损坏。
   - **非关键 trace 事件的处理方式**：非关键诊断事件（如普通 `agent_boundary` 进出、非状态变更类 span）在内存中缓冲，随下一次统一提交点一起落盘，不再逐条调用 `f.Sync()`；正常结束或错误退出时随终态收据一并落盘。若在步中遭遇 `SIGKILL`，上次提交点之后尚未落盘的非关键 trace 事件可能丢失——这是显式接受的代价，因为恢复状态机、预算守恒与审计仅依赖已提交帧，不依赖未提交诊断事件。
   - **`MarshalIndent` → 紧凑 `Marshal` 收益单独记录**：在 `stepbench` 中分别测量“仅去缩进（`Marshal`）”与“完整 `JournalCASStore`”两档收益，避免把编码格式收益混进存储架构收益。
2. **提交顺序与实测 `fsync` 次数**：
   - **无新 blob 步骤（稳态，占 `remark42-02` 106/113 步）**：写入 `commits.log` 一行 + **`f.Sync()` 1 次** → 共 **1 次 `fsync`**。
   - **含 $k$ 个新 blob 的步骤**：写完 $k$ 个独立 blob 文件并各自 `f.Sync()`（$k$ 次）+ `objects/` 目录 `dir.Sync()`（1 次）+ 写入 `commits.log` 并 `f.Sync()`（1 次）→ 共 **$k + 2$ 次 `fsync`**。
   - 保证崩溃一致性：**blob 必先于引用它的提交帧落盘**；若在 blob 阶段崩溃，孤立 blob 不被任何有效提交帧引用，后续由 GC 清理。
   - 验收口径：报告 `remark42-02` 113 步重放下的**平均 `fsync` 次数、P99 `fsync` 次数，以及整次运行的 `fsync` 总数**（对比基线 508–952 次，其中 `remark42-02` 为 952 次）。
3. **关于 `budget` 准入与统一提交点的边界**：
   - 关键约束不能破坏：**在发起真实外部模型调用前，预留（`reserve`）必须已持久化**，否则进程在 HTTP 请求在途被强杀会导致未知调用漏记。
   - 处理方式：在 `before_model` 提交点（原先本身就会写 `PhaseModelInFlight` 检查点）把 `budget_reserve` 状态与 `PhaseModelInFlight` 检查点合并进**同一条提交帧**，1 次 `fsync` 同时持久化“即将调用模型 + 预算预留”；模型返回后在 `after_model` 提交点把 `budget_settle` + `reply` + 关键 trace 合并进**同一条提交帧**。这样既 100% 保持“调用前必持久化预留、绝不漏记未知占用”的不变量，又把每次模型调用的 `budget` 独立 4 次 `fsync` 归零。
4. **GC（标记-清除）**：
   - 提供 `GC(ctx)` 方法（在持 writer 锁且资源静止时执行）：扫描 `commits.log` 中所有有效提交帧引用的 `BlobSHA256` 集合，删除 `objects/` 下未被引用的孤立 blob（含崩溃残留的临时文件）。

#### B. 恢复路径优化

1. **全链校验（解决 1,135 ms 瓶颈）**：
   - 现状 `session.loadCheckpoint()` 把 113 个 1 MiB 检查点全部反序列化、重做 `MarshalIndent` 并验证完整 `Workspace` 字节。
   - 优化后：
     - `commits.log` 中每条帧仅几 KB（不含文件内容字节），顺序读取整条 `commits.log` 并校验 `sequence` 连续性、`previous_sha256` 哈希链、`frame_sha256` 完整性及 `budget` 单调演进，**无需加载历史步的 blob 内容**。
     - 仅对**最终有效 Head 帧**按需从 `objects/` 水合（hydrate）工作区文件并校验每个 blob 的 SHA-256。
     - 若 `commits.log` 尾部存在因崩溃截断的半条记录（torn tail），严格识别并截断/忽略至最后一个完整有效帧（不把残缺帧当有效提交；若中间帧损坏则直接返回 `ErrUnsafeResume` 拒绝恢复）。
2. **`Workspace.Restore` 去掉逐文件 `fsync` 的依据与边界（解决 395 ms 瓶颈）**：
   - 现状 `workspace.go:214` 对 staging 目录里 60 个文件逐一 `file.Sync()`，导致 60 × ~5 ms ≈ 395 ms。
   - **依据的不变量**：
     1. **恢复是幂等的**：恢复输入来自不可变且已持久化的 `objects/` blob 与已提交 head 帧；同一检查点可重复执行 `Restore` 得到字节一致的工作区。
     2. **完成标记在执行前持久化**：在工作区恢复完成并经过摘要核对后，宿主必须先持久化新代次的激活完成标记（`activation.json` 含 `fsync` + 目录 `sync`），才会允许新代次发起任何工具执行或模型调用。
     3. 因此，在 staging 阶段写入恢复文件时去掉逐文件 `file.Sync()`，改为全部文件写完关闭后仅同步父目录完成 rename 发布；若在 staging 写入中途崩溃，原工作区未动，重入 `Resume` 可直接重新恢复；若在发布后、`activation.json` 落盘前崩溃，重入 `Resume` 仍会从同一 head 检查点重新核对/恢复。
   - 保留原有边界声明：不宣称两次 rename 之间跨整机掉电原子；若原路径在两次 rename 间丢失仍拒绝自动覆盖并保留 `.workspace-backup-*` 供审查。M2 新增 **F7（恢复过程中崩溃）** 用例实测该不变量。

#### C. 兼容性

- `FileCheckpointStore` (`legacy`) 完整保留，原有 `runs/` 中的 P0/P2/P3 历史记录继续可读、可回放。
- `stepbench checkpoint-replay` 同时支持 `--store legacy` 和 `--store cas-journal`，在同一份 `remark42-02` 113 步负载上输出对照表。

---

## 三、第二优先：每目标独立持久化 `GOCACHE` 卷

### 3.1 问题诊断（来自基线实测）

- P2 Docker 组（D1–D4）：单次 `go_check` 耗时 5.18–5.31 s，其中 Go 冷编译占 ~95%，实际测试仅 1 ms。
- P3 真实运行（`miniflux-01/02`, `remark42-01`, `shiori-01`）：Docker `go_check` 耗时 **9.80–21.13 s**，占端到端总耗时 **35.2%–45.7%**。

### 3.2 核心设计

1. **隔离边界（安全底线）**：
   - 每个目标/session 拥有**独占的 `GOCACHE` 目录/卷**（位于宿主可控路径，如 `<session-dir>/gocache` 或独立命名目录），通过 Docker 绑定挂载到容器 `/tmp/go-cache:rw`（替代当前每次销毁的 tmpfs `/tmp/go-cache`）。
   - **严格禁止跨目标、跨仓库共享**：避免恶意或错误候选污染其他目标的编译产物（cache poisoning）。
   - **磁盘配额保护**：为该挂载设置显式大小检查/清理策略（每次命令执行前检查缓存目录总大小，超过上限如 512 MiB 时清空重建），避免替代 tmpfs 后丧失磁盘边界；宿主路径权限与 `no-new-privileges` / `--user=65534:65534` / `--network=none` / `--read-only` 全部保留。
   - **不修改只读输入与受保护测试挂载**：代码挂载仍为 `:ro`，只有 `GOCACHE` 可写。
2. **验证与回归**：
   - **安全回归**：在启用持久化 `GOCACHE` 后，重跑 P4 全部 **13 项沙箱越权用例**，确认 13/13 仍被实际阻止；额外增加 2 项新用例：（a）容器内向 `GOCACHE` 写入超额数据触发配额保护；（b）目标 A 写入 `GOCACHE` 对目标 B 不可见（跨目标隔离）。
   - **性能对照**：在真实 Docker 环境下，对比空 tmpfs（基线）vs 持久化 `GOCACHE`（第 1 次冷编译 + 第 2/3 次热编译）的 `go_check` P50/P95 延迟（涵盖 P2 微型包与 P3 真实仓库样本）。

---

## 四、验证与测试增强（崩溃注入 + 门禁变异测试）

### 4.1 新统一提交路径的崩溃点故障注入

沿用并扩展 P2 的真实子进程 `SIGKILL` 注入框架，覆盖新 `JournalCASStore` 的每一个崩溃窗口：

| 注入点 | 模拟故障 | 预期恢复行为 |
| --- | --- | --- |
| **F1：blob 写入中途** | 写入新 blob 临时文件写到一半 `SIGKILL` | 临时文件/未引用 blob 不影响上一个完整提交帧；`Resume` 从上一帧安全续跑，GC 清理残留 |
| **F2：blob 已落盘、commit 帧未写** | 新 blob 已发布到 `objects/`，尚未写 `commits.log` 时 `SIGKILL` | `commits.log` 仍停在上一帧；`Resume` 正常续跑，重算相同 blob 哈希幂等跳过或由 GC 回收 |
| **F3：commit 帧写入中途（torn tail）** | `commits.log` 末尾写入半条帧后 `SIGKILL` | `LoadHead` / `LoadChain` 识别残缺尾部，安全回退到上一个完整校验帧；不把残缺帧当有效提交 |
| **F4：commit 帧与预算预留同帧中断** | `before_model` 帧落盘后、模型返回前 `SIGKILL` | 恢复后原预留转为 `Unknown` 保守占用，绝不退款、绝不重复结算 |
| **F5：中间帧字节篡改（损坏检测）** | 破坏 `commits.log` 中间某帧 1 字节或删除被 head 引用的 1 个 blob | `LoadChain` / `Resume` 必须返回 `ErrUnsafeResume` 拒绝恢复，绝不静默跳过 |
| **F6：GC 与提交边界** | 执行 GC 后验证历史已提交帧与 head 仍可完整水合 | 0 个活 blob 被误删，100% 孤儿 blob 被清理 |
| **F7：工作区恢复过程中崩溃** | 在 `Workspace.Restore` staging 写文件阶段或发布后/`activation.json` 落盘前注入 `SIGKILL` | staging 崩溃时原工作区完好、残留 staging 不影响重入；发布后激活前崩溃时重入 `Resume` 核对/幂等恢复并继续，不激活重复代次 |

### 4.2 门禁变异测试（Gate Mutation Testing）

针对 `scenarios/rpcx` 独立质量门禁，构建确定性的变异测试套件（无需付费模型、纯本地可复现），检验门禁对两类缺陷的检出率：

1. **候选代码变异（Semantic / Migration Mutations）**：从已知 `ReadyForReview` 正确候选出发，系统注入确定性变异体（例如：残留 v1 import、漏改关键 API 签名、删除/弱化已有测试断言、修改受保护测试文件、引入构建/行为回归），逐一运行门禁并记录**变异杀死率（killed / total）**，区分 `Rejected`、`NeedsAttention` 与逃逸（误放行 `ReadyForReview`）。
2. **证据与产物变异（Evidence Integrity Mutations）**：篡改门禁输入证据（补丁摘要不匹配、缺失必检项 evidence、修改规范摘要），验证 `quality.Decide` 与审计路径 100% 拒绝放行。
3. 所有逃逸变异体如实记录在报告中（与项目“不挑结果、诚实披露限制”原则一致）。

---

## 五、实施顺序与验收标准

| 阶段 | 工作单元 | 验收标准（定量 + 定性） |
| --- | --- | --- |
| **M1** | `JournalCASStore` 实现（CAS blob + 单文件 `commits.log` + 统一提交点 + GC + `LoadChain` 轻量化 + `Workspace.Restore` 优化） | 1. `stepbench checkpoint-replay --store cas-journal` 对照 `legacy`：<br>　• 磁盘占用从 **115.59 MiB** 降至 **≤ 6 MiB**（降幅 ≥ 94%）<br>　• 单步 `Commit` 仅 **1 次 `fsync`**（无新 blob 稳态），P50 从 **25.06 ms** 降至 **≤ 8 ms**<br>　• 113 步全链恢复 `LoadChain` P50 从 **1,135 ms** 降至 **≤ 100 ms**<br>　• `Workspace.Restore` P50 从 **395 ms** 显著下降并实测记录<br>2. P3 `remark42-02` 级别模拟步数总 `fsync` 从 ~952 次降至 ~120 次级<br>3. `legacy` 历史记录与 P0 回放 100% 兼容 |
| **M2** | 新提交路径崩溃点注入（F1–F6）+ `go test -race` | 1. F1–F6 全部通过，含真实子进程 `SIGKILL` 测试<br>2. 预算守恒、无重复结算、未知占用保留，现有 `./internal/stepresume` 全部测试通过 |
| **M3** | 每目标独立持久化 `GOCACHE` 卷 + P4 回归 + 延迟对照 | 1. P4 原 13 项 + 新增 2 项缓存隔离/配额用例全部通过（15/15 实际阻止）<br>2. 真实 Docker 热编译 vs 空 tmpfs 冷编译延迟对比数据完整记录 |
| **M4** | 门禁变异测试套件 + 汇总对照报告 | 1. 至少 10–15 个确定性变异体（覆盖规则、测试完整性、证据篡改）自动化运行<br>2. 输出可复算的变异杀死率表与完整优化前后对照报告（存入 `docs/experiments/`） |

---

## 六、待确认事项

在进入 M1 实现前，确认两处细节即可开工：
1. `commits.log` 帧格式偏好：**NDJSON（每行一条 JSON + 末尾 `sha256` 字段，可读性强、易于复用 `trace`/审计解析）** 还是 **长度前缀 + CRC32C + 二进制头 + JSON 载荷**？（推荐前者：实现简洁、可直接肉眼审计，且 torn-tail 只需检查换行符 + JSON 完整解码 + `sha256` 一致性，无引入额外解析复杂度。）
2. M3 的持久化 `GOCACHE` 需要本机启动 OrbStack/Docker daemon 才能跑真实容器回归与热编译对比；目前检测到 Docker daemon 未启动，M1/M2 可纯离线先做，到 M3 时再启动 OrbStack 即可。
