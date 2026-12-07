# 工程日志：分布式任务执行

> 本日志是后续复盘与面试的素材库，对应规格见 [SPEC.md](SPEC.md)。
>
> **记录纪律（不记流水账）**：只在这四种时刻写一条：
> 1. **意外**：现象与预期不一致。写清现象、最初猜测、验证方法、真正原因、改了什么。
> 2. **决策变化**：哪个决策从暂定变成已定或被推翻，依据是哪个实验的什么数据。
> 3. **出错的地方**：方案一开始哪里有问题、是怎么暴露出来的。
> 4. **实验数据**：数字 + 完整条件（worker 数、TTL、隔离级别、注入方式、环境边界）+ 对应的 git commit。

---

## 条目索引

| 日期 | 里程碑 | 类型 | 摘要 | 关联 Commit |
| --- | --- | --- | --- | --- |
| 2026-11-30 | M0 | 出错的地方 | 现有 `F4_inflight_model` 崩溃测试击中了 `reserve` 之前的点，断言被 gen2 的 `KnownTokens` 掩盖成假绿 | `fb7403d`（发现）/ `93e69cf`（补测） |
| 2026-11-30 | M0 | 意外 | `JournalCASStore.scanFramesLocked` 将校验和有效但链断裂的末行静默截断，而非报 `ErrUnsafeResume` | `fb7403d` |
| 2026-11-30 | M0 | 实验数据 | 单进程全写入点（10 个新增 + 7 个原有）真实 `SIGKILL` 恢复矩阵全部验证通过 | `93e69cf` |
| 2026-11-30 | M1 | 实验数据 | 不变量检查器 15/15 坏日志全检出（0 漏报）+ 429 边界 0 误报；Mock LLM / Mock PR / Go TCP 代理 `-race` 全通过 | `0c8e5c9` |
| 2026-11-30 | M2 | 实验数据 | E1 无 fencing 对照复现真实 `SIGSTOP`/`SIGCONT` 双写（seq=2 提交 2 次、seq=3 链分叉），I1 检出 3 项违反 | `a2a10e7` |
| 2026-11-30 | M2 | 实验数据 | MySQL 8.4 观察：`clientFoundRows=false` 误报 `ErrOwnershipLost`；并发领取 `RR` 均耗时 `4.19ms` 为 `RC`（`1.37ms`）的 3.07× | `a2a10e7` |
| 2026-11-30 | M3 | 出错的地方 | D5 `WaitVisibility` 最初以 `intent.CreatedAt + VisibilityBound` 为截止时间，忽略了原持有者写意图后到发请求前的延迟 | `ff87be2` |
| 2026-11-30 | M3 | 实验数据 | E1（fencing 开启）、E2（Go TCP 代理全断/单向断 + DSN 超时对照 + Toxiproxy 2.11 交叉验证）、E3（提交点崩溃 + LLM/PR 对账）全通过 | `ff87be2` |
| 2026-11-30 | M4 | 意外 | 20 并发 worker 在 MySQL 8.4 `REPEATABLE-READ` 下触发 `intents` 唯一索引 `supremum` 间隙锁死锁（`Error 1213`），改写 `INSERT IGNORE` 优先后死锁归零 | `64379cb` |
| 2026-11-30 | M4 | 意外 | E4 对照组（独立重试 429）触发亚稳态重试风暴活锁（30s 不收敛；3s 仅完成 6/20、82 次 429、`max_rpm=38/20`） | `64379cb` |
| 2026-11-30 | M4 | 决策变化 | D6 由暂定转为已定（关闭开放问题 #2）：默认集中式滑窗桶（利用率 85.6%），批量租借推荐 `B = 2..5` | `64379cb` |
| 2026-11-30 | M5 | 决策变化 | D4/D7/D8 转为已定（关闭开放问题 #1）：E5 实证 D4(c) 0 误接管且可接管卡死主循环，定型 TTL/续约/工具时限参数 | `541465a` |
| 2026-11-30 | M5 | 实验数据 | E5 三种心跳 + ±10s 时钟漂移、E6 毒任务隔离对比、D7 EDF+老化饿死度量全通过 | `541465a` |
| 2026-12-01 | M6 | 意外 | 60s 混沌长跑揪出 Go DSN `Loc=UTC` 未设 MySQL 会话 `time_zone='+00:00'` 导致的 8 小时偏差（接管延迟 `-7h59m59s`） | `465c977` |
| 2026-12-01 | M6 | 意外 | 60s 混沌长跑揪出网络分区心跳未自熔断：旧 epoch 从配额等待醒来在意图完成 278ms 后发出僵尸 LLM 请求；加 `selfFenceHorizon` 根治 | `465c977` |
| 2026-12-01 | M6 | 决策变化 | 依据 60s 多故障混沌证据，I3 检查器收紧为“同 `(intent, epoch)` 严格 `<=1` + 跨 epoch 严格 `<= 1 + owner_lost_count` + 完成后严格 0” | `465c977` |
| 2026-12-01 | M6 | 实验数据 | E7 60s 混沌长跑（502 任务、1,327 Step、1,540 LLM、413 PR、490 次故障）：I1–I5 全 PASS，0 死锁，接管 P50 `631ms` / P99 `3.263s` | `465c977` |

---

## 详细记录

### [2026-11-30 | M0 | 出错的地方] 现有 `F4_inflight_model` 崩溃测试“假绿”：未覆盖 `budget.reserve` 后的真实未知占用窗口

- **现象**：审计 [journal_cas_fault_test.go](../../internal/stepresume/journal_cas_fault_test.go) 的 `F4_model_inflight_budget_unknown` 时，发现它在 `e.Sequence == 2 && e.Kind == "frame_durable"` 注入 `SIGKILL`，但日志/账本核验断言写的是 `snap.Totals.UnknownTokens == 0 && snap.Totals.KnownTokens == 0`（两者同时为 0 才报错）。
- **最初猜测**：以为 `PhaseModelInFlight` 落盘时 `budget.reserve()` 已经落盘，恢复后 `UnknownTokens` 应为 `1200`。
- **怎么验证**：逐行对照 [continuation.go](../../internal/agent/continuation.go)（第 403–410 行）与 [model.go](../../internal/budget/model.go)（第 78 行），并在 [m0_commit_protocol_test.go](../../internal/stepresume/m0_commit_protocol_test.go) 中拆出 `W7_model_intent_before_reserve_zero_unknown`（在 seq 2 `frame_durable` 处杀）与 `W8_after_budget_reserve_converts_to_unknown`（在 `Model.Complete` 内部、即 `budget.reserve()` 落盘后杀）两个独立子进程 `SIGKILL` 用例，直接读取 `generations/000001/budget/budget.json` 与 `generations/000002/budget/budget.json` 核验字段。
- **真正原因**：`agent.Loop` 是先提交 `PhaseModelInFlight`（seq 2），**之后**才调用 `l.Model.Complete()` 触发 `budget.Ledger.reserve()`。因此在 seq 2 `frame_durable` 处杀死进程时，`gen1/budget.json` 里实际上有 **0 条调用记录**，恢复后 `UnknownTokens == 0`；原 `F4` 断言因 gen2 正常跑完贡献了 `KnownTokens == 90`，使得 `UnknownTokens == 0 && KnownTokens == 0` 为假，测试“假绿”通过。
- **改了什么 / 启发**：
  - 在 M0 新增 `W7`（`Unknown=0, Known=90`）、`W8`（`Unknown=1200, Known=90`）与 `W9`（`settle` 后、`PhaseToolsReady` 前崩溃，`Unknown=0, Known=120`）三组精确断言的 `SIGKILL` 测试，完整覆盖模型调用窗口的全部三个落盘状态。
  - **对分布式 M1–M3 的直接警戒**：写不变量检查器（M1）和故障注入用例时，绝不能用松散的“或/与”存在性断言，必须先用人为构造的坏数据/对照开关证明断言真的能抓到目标故障。

---

### [2026-11-30 | M0 | 意外] `JournalCASStore.scanFramesLocked` 对“校验和合法但链断裂”的末行采取静默截断

- **现象**：审计 [journal_cas_store.go](../../internal/stepresume/journal_cas_store.go#L397-L403) 时发现，当 `frame.Version != 1 || frame.Sequence != expectedSeq || frame.Previous != prevSHA` 时，若 `isAtEOF && expectedSeq > 1`，代码将其标记为 `torn = true` 并跳过，而不是返回 `ErrUnsafeResume`。
- **最初猜测**：原实现意图是容忍崩溃导致的日志残缺尾部（torn tail）。
- **怎么验证**：走读 `scanFramesLocked` 第 388–403 行逻辑：在第 388 行 `parseAndVerifyFrame(line)` 已经验证了末尾 `\n`、严格 JSON（`DisallowUnknownFields`）和整行 `frame_sha256` 摘要。真正因崩溃写半行的 torn tail 在第 389 行（`!hasNewline || parseErr != nil`）就会被拦截；能走到第 397 行的末行一定是一条**完整且 SHA-256 合法**的帧，其 `Sequence` 或 `Previous` 断裂只可能是逻辑错写或篡改，而不是磁盘半写。
- **真正原因**：把“物理写入残缺（torn write）”和“逻辑哈希链断裂（chain break）”的末行容忍条件混写在一起。
- **设计调整**：记录为现有单机存储的边界事实（不改旧实现的历史基线）；在分布式版 MySQL `step_log` 与 M1 不变量检查器（I1/I2）设计中，严格区分“事务未提交（不可见）”与“已提交行序列/哈希链/epoch 违反”，后者一律硬报错，绝不静默截断。

---

### [2026-11-30 | M0 | 实验数据] 单进程全写入点崩溃矩阵验证（M0 完成基准）

- **实验条件**：Apple M2 Pro (macOS 26.6.2, APFS), Go `1.26.5`, 单进程 + 真实子进程 `SIGKILL`, `go test -v -race -run "TestM0CommitProtocolCrashMatrix|TestJournalCASFaultInjection" ./internal/stepresume`，存储为 `JournalCASStore`。
- **结果**：
  - 新增全写入点崩溃矩阵 `TestM0CommitProtocolCrashMatrix`：**10 / 10 PASS**（总耗时 2.67s，`-race` 无竞态），覆盖：`W1`（seq1 前拒恢）、`W7`（reserve 前 `Unknown=0`）、`W8`（reserve 后 `Unknown=1200`）、`W9`（settle 后帧前 `Known=120` 无重复结算）、`W10`（`ToolsReady` 后跳过模型重调 `ModelCalls=3`）、`W11`（无证明 `External` 工具阻断 `ErrUnsafeResume`）、`W13`（批次中间工具 1 不重跑、工具 2 脏写回滚后重试）、`W14`（`PhaseDone` 后直接补写 `result.json` 不建 gen2）、`W15b`（两次 `os.Rename` 之间崩溃拒恢且保留备份与 staging）、`W16`（半发布 gen2 无 `budget.json` 拒恢）。
  - 既有 `TestJournalCASFaultInjection`（F1–F7）：**7 / 7 PASS**（总耗时 2.46s，`-race` 无竞态）。
- **详细协议图与逐点恢复表**：见 [m0-commit-protocol.md](m0-commit-protocol.md)。

---

### [2026-11-30 | M1 | 实验数据] 验证设施与不变量检查器坏日志证伪基准

- **实验条件**：Apple M2 Pro (macOS 26.6.2), Go `1.26.5`, 单机进程内 HTTP/TCP 本地回环, `go test -v -race -count=1 ./internal/dist/verify`（commit `0c8e5c9`）。
- **结果**：
  - **离线不变量检查器（I1–I6）**：洁净基线 + JSON 持久化往返 PASS；**15/15 人工构造坏日志 100% 检出（0 漏报）**，覆盖 I1（重复 seq 双写、epoch 回退、prev_hash 断链、last_seq 不一致）、I2（日志引用缺失快照、恢复工作区哈希不匹配）、I3（同 `(task_id, seq, effect_kind)` 重复意图、无意图 LLM 调用、单意图 3 次已执行调用、意图完成后重复调用、同分支重复 PR）、I4（跨整分钟边界的 60s 滑窗超限：`:50` 3 次 + `:10` 2 次 > 限额 4）、I5（任务卡在 `leased`）、I6（接管耗时超 `TTL + poll`、接管未递增 epoch）。
  - **I3/I4 边界校准**：构造“单意图 2 次 HTTP 429 拒收 + 1 次 HTTP 200 成功”验证 I3 不误报（仅统计已执行/不确定状态的 200/0/504，不将限流拒收计入重复执行），同时 I4 滑动窗口 RPM 仍将 429 计入到达请求数（`MaxSlidingWindowRPM=5`）。
  - **Mock LLM / Mock PR / Go TCP 代理**：Mock LLM 与真实 `deepseek.Client` 端到端兼容（tool_calls/stop/429/500/drop_after_process→`ErrModelTransport`/timeout + 滑窗 `EnforcedRPM`）；Mock PR 复现全部 3 类故障（处理前崩溃 0 PR、处理后丢响应下朴素重试产生 2 PR 而幂等创建保持 1 PR、延迟可见窗口 `120ms` 内单次查询返回 0 可见/`HiddenCount=1` 而 `CreateIfNotExists` 仍安全去重）；Go TCP 代理通过全断开、双向黑洞、双向延迟、`CutServerToClient`（服务端已收到写入而客户端超时/EOF）与 `CutClientToServer` 单向断开测试。

---

### [2026-11-30 | M2 | 实验数据] E1 对照复现（关闭 fencing）：真实 `SIGSTOP`/`SIGCONT` 引发双写与哈希链分叉

- **实验条件**：Apple M2 Pro (macOS 26.6.2), 单机多进程（2 个独立 OS 子进程 worker + 独立 `(task_id, epoch)` 工作区目录）, MySQL `8.4.11` (`REPEATABLE-READ`, `agent_harness_dist`), `LeaseTTL=1000ms`, `RenewInterval=333ms`, 测试开关 `DisableFencing=true, DisableStepUnique=true`, 注入方式：Worker 1 在 step 2 提交前收到真实 `SIGSTOP`，等待 `1300ms`（超过 TTL）后 Worker 2 接管并提交 step 2，随后对 Worker 1 发 `SIGCONT`（commit `a2a10e7`）。
- **观测现象（`step_log` 实测行）**：
  1. `seq=1, epoch=1, snap=9269e0b415e4` (`21:36:01.972Z`) — Worker 1 正常提交
  2. `seq=2, epoch=2, snap=361ef7336b12` (`21:36:03.324Z`) — Worker 2 过期接管后提交
  3. `seq=2, epoch=1, snap=e52cc625de39` (`21:36:03.354Z`) — **Worker 1 醒来 30ms 后盲目双写 seq=2（且生成了不同快照哈希！）**
  4. `seq=3, epoch=1, snap=6dde143b7ddd` (`21:36:03.379Z`) — **Worker 1 继续推进并提交 seq=3，直接导致 `prev_hash` 分叉与 `epoch` 倒退**
- **不变量检查器判定**：`CheckInvariants` 自动判 **I1 FAIL**，准确报出 3 条违反：`duplicate commit for seq 2 (epochs 2 and 1)`、`non-monotonic epoch at seq 3: 1 < previous 2`、`broken prev_hash chain at seq 3`。
- **正常多进程基线对照**：开启默认 fencing（3 个独立 OS worker 进程、6 个 3-step 任务、共 18 个 Step），全部完成且 `CheckInvariants`（I1/I2/I5）全 PASS。

---

### [2026-11-30 | M2 | 实验数据] MySQL 8.4 基线观察：`clientFoundRows` 误报复现与 `REPEATABLE-READ` vs `READ-COMMITTED` 并发领取对照

- **实验条件**：MySQL `8.4.11`（本机单实例，`agent_harness_dist`），Go `1.26.5`，`go-sql-driver/mysql v1.11.0`（commit `a2a10e7`）。
- **观察 1 — `clientFoundRows=false` 假阳性失权**：
  - 条件：同一任务（`owner=w1, epoch=1`）用相同 `expires_at` 调用 `RenewLeaseUntil`。
  - 结果：`clientFoundRows=true`（默认）返回成功（`ZeroRowsRenew=0`）；开启测试开关 `DisableClientFoundRows=true` 返回 `ErrOwnershipLost`（`ZeroRowsRenew=1`），但查询 `tasks` 表确认 `w1` 仍合法持有 `epoch=1`。实证了 DSN 强制 `clientFoundRows=true` 的必要性。
- **观察 2 — 并发领取 `REPEATABLE-READ` vs `READ-COMMITTED` 与 `EXPLAIN` 实测**：
  - 条件：16 并发 goroutine 争抢 45 个任务（30 `pending` + 15 已过期 `leased`），`FOR UPDATE SKIP LOCKED`。
  - 结果：
    - `REPEATABLE-READ`（当前默认对照）：总耗时 `60ms`，`claims=76`，`deadlocks=0`，`lock_timeouts=0`，**平均单次领取 `4.189ms`**。
    - `READ-COMMITTED`：总耗时 `45ms`，`claims=76`，`deadlocks=0`，`lock_timeouts=0`，**平均单次领取 `1.366ms`（快 3.07×）**。
  - `EXPLAIN` 验证：`WHERE state = 'pending' OR (state = 'leased' AND expires_at < NOW(6)) ORDER BY deadline, created_at LIMIT 1` 走 `idx_tasks_state_deadline`（`type=range, key_len=1, Extra=Using index condition; Using where; Using filesort`），InnoDB 扫描全量 `pending` 与 `leased` 行排序。在 `RR` 下持有间隙/next-key 锁范围显著大于 `RC`（`RC` 无间隙锁且不满足 `WHERE` 的未过期行锁会提前释放）。按 SPEC 约定，当前**继续保留 `REPEATABLE-READ` 作为默认对照基线**，后续在更高并发或出现真实死锁时再评估是否切换为 `READ-COMMITTED` 并记为「决策变化」。

---

### [2026-11-30 | M3 | 出错的地方] D5 `WaitVisibility` 对账窗口的起点锚定偏差

- **问题**：初版 `PRReconcileWaitVisibility` 将可见性等待上限写成 `intent.CreatedAt.Add(cfg.VisibilityBound)`。
- **为什么有漏洞**：若原持有者在 `T0` 写入 `intents` 行后停顿了 `Δ`（如 GC 停顿或排队）才在 `T0 + Δ` 发起 `CreatePR`（服务端延迟可见 `V`，因此于 `T0 + Δ + V` 才可被查询到），而接管者在 `T0 + Δ + 50ms` 接管，则 `intent.CreatedAt + V` 在接管瞬间可能已经过去，导致对账方过早判定 PR 不存在并错误重发。
- **修复**：在 [effects.go](../../internal/dist/worker/effects.go#L244-L246) 中改为以**接管者开始对账的当前时间** `time.Now().UTC().Add(cfg.VisibilityBound)` 为等待截止锚点（因为原持有者最晚在失权前才可能发出调用），确保覆盖完整可见性窗口；同时保留 `PRReconcileIdempotentCreate`（`create_if_not_exists` + 确定性分支名）作为零等待的默认策略。

---

### [2026-11-30 | M3 | 实验数据] E1 / E2（含 Toxiproxy 交叉验证）/ E3 全组对照与修复实测

- **实验条件**：Apple M2 Pro (macOS 26.6.2), 单机多进程 + 独立 `(task_id, epoch)` 工作区, MySQL `8.4.11`（`REPEATABLE-READ`, `agent_harness_dist`）, Go `1.26.5`, Docker `29.8.2` + `ghcr.io/shopify/toxiproxy:2.11.0`, `go test -v -race -p 1 -count=1 -run "TestM3_" ./internal/dist/worker`（commit `ff87be2`）。
- **E1（fencing 修复版，2 个真实 OS 子进程 `SIGSTOP`/`SIGCONT`，`LeaseTTL=1000ms`）**：
  - 僵尸 Worker 1 醒来后写出孤儿快照但 `CommitStep(seq=2, epoch=1)` 被 MySQL `WHERE epoch = 1` 拦截；最终 `step_log` 严格 3 行（`epoch=1, 2, 2`），接管耗时 **`1.026s`**，I1/I2/I5/I6 全 PASS；CAS GC 精准回收僵尸孤儿（`DeletedSnapshots=1, DeletedBlobs=1, LiveSnapshots=4`）。
- **E2（网络分区 + DSN 超时对照 + Toxiproxy 交叉验证）**：
  - **DSN 超时对照（Blackhole）**：`ReadTimeout=300ms` 在 **`302ms`** 返回 `i/o timeout`；对照组 `ReadTimeout=0` 挂起 **>600ms** 直至强制断连，实证 DSN 强制配超时是活性底线。
  - **Go TCP 代理全断开**（`LeaseTTL=800ms, poll=50ms, ReadTimeout=400ms`）：`takeover_latency=809ms`，`steps=3`，`deadlocks=0`，网络恢复后旧 epoch 迟到提交被拒（`ErrOwnershipLost`），I1/I2/I5/I6 PASS。
  - **Go TCP 代理单向断开 `CutServerToClient(blackhole)`**（同参数）：客户端经 `i/o timeout` 退出，`takeover_latency=774ms`，`steps=3`，`deadlocks=0`，I1/I2/I5/I6 PASS。
  - **Toxiproxy `2.11.0` 交叉验证**（`downstream timeout=0` toxic，`LeaseTTL=900ms, poll=50ms, ReadTimeout=400ms`）：`takeover_latency=863ms`，`steps=3`，移除 toxic 后旧 epoch 迟到提交被拒，I1/I2/I5/I6 PASS；与自研 Go TCP 代理结论完全一致。
- **E3（提交点崩溃 + D5 LLM/Mock PR 对账）**：
  - **对照（日志先于快照）**：开启 `WriteLogBeforeSnapshot` 并在写日志后崩溃 → M1 检查器判 **I2 FAIL**（`step seq 2 references missing snapshot`）。
  - **修复（快照先于日志）**：写快照后、写日志前崩溃 → 接管者恢复并完成，I1/I2/I5 PASS，CAS GC 回收未引用快照。
  - **LLM 意图对账**：step 1 注入 `drop_after_process`（崩溃窗口），step 2 在 `CompleteIntent` 后、`CommitStep` 前崩溃 → 2 条唯一意图复用到底，共 3 次 LLM 调用（`DuplicateLLMCalls=1` 全部对应 step 1 未完成意图；step 2 已完成意图在 epoch 3 直接命中缓存、**0 重复调用**），I1–I5 PASS。
  - **Mock PR 对账（`VisibilityDelay=180ms/150ms` + `drop_after_process`）**：
    - 对照组 `naive_single_query`：`prs=2, attempts=2, queries=1` → **I3 FAIL**（重复创建 PR）；
    - 修复 A `idempotent_create`：`prs=1, attempts=2, queries=1` → **I3 PASS**；
    - 修复 B `wait_visibility`（`VisibilityBound=240ms`）：`prs=1, attempts=1, queries=4` → **I3 PASS**（未重发 `CreatePR`）；
    - 故障 `crash_before_process`：`prs=1, attempts=2, queries=1` → **I3 PASS**。

---

### [2026-11-30 | M4 | 意外] 20 并发下 MySQL 8.4 `REPEATABLE-READ` `intents` 表 `supremum` 间隙锁死锁（`Error 1213`）

- **现象**：首次以 20 并发 worker 运行 E4 时，完全不相干的任务（如 `e4-centralized-t10` 与 `e4-centralized-t05`）连续爆出 **9 次 `Error 1213 (40001): Deadlock found when trying to get lock`**，导致 9/20 任务中途退出。
- **最初猜测**：怀疑是 `ClaimTask` 的 `OR` 查询在 `REPEATABLE-READ` 下产生间隙锁死锁。
- **怎么验证**：立刻执行 `mysql -u root -e "SHOW ENGINE INNODB STATUS\G"` 检查 `LATEST DETECTED DEADLOCK`，发现冲突表根本不是 `tasks`，而是 `intents` 的唯一索引 `uq_intent_task_seq_kind`：
  - Trx 1（`t10`）持有 `uq_intent_task_seq_kind` 上 `supremum` 的 `lock_mode X`（间隙锁），等待 `supremum` 的 `insert intention` 锁；
  - Trx 2（`t05`）同时持有 `uq_intent_task_seq_kind` 上 `supremum` 的 `lock_mode X`（间隙锁），等待 `supremum` 的 `insert intention` 锁。
- **真正原因**：原 `AcquireOrReuseIntent` 在 `REPEATABLE-READ` 下先执行 `SELECT ... FROM intents WHERE task_id=? AND seq=? AND effect_kind=? FOR UPDATE`（未命中行），InnoDB 在唯一索引末尾 `supremum` 伪记录上加了**相互兼容的间隙锁**；多个无关任务同时拿到间隙锁后各自执行 `INSERT INTO intents`，而 `insert intention` 锁与他人的间隙锁**互斥**，必然形成环形等待死锁。
- **改了什么**：在 [intents.go](../../internal/dist/store/intents.go#L72-L108) 中将 SQL 模式改为**`INSERT IGNORE` 优先**（仅当 `RowsAffected == 0` 确认行已存在时再 `SELECT ... FOR UPDATE` 走唯一记录锁，不触碰 `supremum` 间隙锁）。改后继续保持默认 `REPEATABLE-READ` 重跑 E4 全部 4 组 20 并发实验，死锁从 **9 → 0**，全部 20/20 任务完成。

---

### [2026-11-30 | M4 | 意外] E4 对照组（无全局配额独立重试）触发亚稳态 429 重试风暴活锁

- **现象**：最初给 `control_independent` 设 30s 超时，预期它只是“超额但最终能跑完”，实际运行直接 **30s 超时无法收敛**。
- **最初猜测**：怀疑是 `quota` 或 worker 循环卡死。
- **怎么验证**：加上 3s 有界窗口并打印任务完成数与 429 计数（`TestM4_E4_QuotaStormControlAndCentralizedVsBatchLease`，commit `64379cb`）。
- **真正原因**：`MockLLMServer` 的滑窗限流按到达请求计数（与真实 API 网关一致，429 拒收请求也会计入到达速率）。20 个 worker 每 15ms 独立重试产生持续的高频流量，使滑窗计数长期卡在 `>= 20` 以上，形成典型的**亚稳态故障（Metastable Failure）**——3s 内打出 **82 次 HTTP 429**、`max_rpm = 38/20`（I4 FAIL）、仅完成 **6/20** 任务；而开启全局配额与 429 全局暂停后，全部 4 个修复臂均只收到 2 次注入 429（**0 次额外 429**）并 100% 完成 20/20 任务。

---

### [2026-11-30 | M4 | 决策变化 & 实验数据] D6 集中式滑窗配额桶 vs 批量租借对比（关闭开放问题 #2）

- **实验条件**：Apple M2 Pro (macOS 26.6.2), Go `1.26.5`, MySQL `8.4.11` (`REPEATABLE-READ`, `agent_harness_dist`), `20` 并发 worker, `20` 任务 × `3` Step（共 `60` 次 LLM 调用）, `RPMLimit=20 / 1000ms`（精确滑窗）, `SafetyMargin=120ms`, `BatchLeaseTTL=250ms`, 注入 2 次间歇 429（请求 #12 与 #28）, TPM 预估 `100` / 实际 `130`（软上限 `2000`）, `go test -v -race -p 1 -count=1 -run "TestM4_" ./internal/dist/worker`（commit `64379cb`）。
- **实测对比**：

| 方案 | I4 合规 | 完成任务 | 峰值滑窗 RPM | 总请求 | HTTP 429 | 重复执行 | 总耗时 | 配额利用率 | MySQL 配额事务数 | 本地命中 | 过期/作废令牌 | 死锁 | 峰值 TPM（软超额） |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 对照（无全局配额独立重试，3s 截断） | **FAIL** | 6/20 | **38 / 20** | 101 | **82** | 0 | 2.914s | — | 0 | 0 | 0 | 0 | — |
| **集中式滑窗桶 (`centralized`)** | **PASS** | **20/20** | **20 / 20** | 62 | **2** | 0 | **3.503s** | **85.6%** | 73 | 0 | **0** | **0** | 2600 (+30.0%) |
| **批量租借 `B=2`** | **PASS** | **20/20** | **20 / 20** | 62 | **2** | 0 | 4.286s | 70.0% | **38 (−47.9%)** | 30 | **2** | **0** | 2600 (+30.0%) |
| **批量租借 `B=5`** | **PASS** | **20/20** | **20 / 20** | 62 | **2** | 0 | 4.421s | 67.9% | **23 (−68.5%)** | 48 | 8 | **0** | 2600 (+30.0%) |
| **批量租借 `B=10`** | **PASS** | **20/20** | **20 / 20** | 62 | **2** | 0 | 4.514s | 66.5% | **14 (−80.8%)** | 54 | **18** | **0** | 2600 (+30.0%) |

- **熔断与准入控制验证**：`TestM4_CircuitBreakerBlocksNewTaskAdmissionAndRecovers` PASS（连续 3 次上游 500 触发 `CircuitTrips=1`，`RunOnce` 返回 `ErrCircuitOpen`、待领取任务保持 `pending` 且 `attempts=0`；`400ms` 熔断窗口后自动恢复领取并完成）。
- **决策变化（D6 暂定 → 已定）**：
  1. 本系统为分钟到小时级 Coding 任务、单次调用成本远高于一次 MySQL 事务，故默认采用**集中式滑窗配额桶**（最高利用率 85.6%、0 令牌浪费、仅 ~1.2 次 DB 事务/调用）；
  2. 若未来扩池至高 RPM 使 MySQL 配额桶成为热点，切换为**批量租借并取 `B = 2..5`（建议 `min(5, ceil(RPMLimit / workers))`）**，可在节省 48%–69% DB 事务的同时避免 `B=10` 出现的囤积与高浪费（18 枚作废）。另外注意：批量租借为了严守 I4 必须按 `serverNow + BatchLeaseTTL` 记账，这也是其利用率从 85.6% 降至 66.5%–70.0% 的本质原因。

---

### [2026-11-30 | M5 | 决策变化 & 实验数据] E5 心跳三方案对比（关闭开放问题 #1）、E6 毒任务隔离与 D7 饿死度量

- **实验条件**：Apple M2 Pro (macOS 26.6.2), Go `1.26.5`, MySQL `8.4.11` (`REPEATABLE-READ`, `agent_harness_dist`), `go test -v -race -p 1 -count=1 -run "TestM5_" ./internal/dist/worker`（commit `541465a`）。
- **E5：D4 三种心跳方案对照**（`2` worker, `LeaseTTL=350ms`, `RenewInterval=110ms`, `ProgressTimeout=280–350ms`, `PollInterval=40ms`）：

| 心跳方案 | E5-1 长健康工具（`1050ms = 3×TTL`）误接管 | E5-2 主循环静默卡死（观察窗 `1500ms > 4×TTL`） | 结论 |
| --- | --- | --- | --- |
| **(a) 无条件心跳** | `false_takeovers=0`, `epoch=1`, `1.146s` | **`taken_over=false`（僵尸持有者！I6 FAIL）** | 否决：主循环卡死永不释放 |
| **(b) 仅 Step 间心跳** | **`false_takeovers=1`, `epoch=2`, `owner_lost=1`** | `taken_over=true`, 接管 `358ms` | 否决：长编译必然触发误接管 |
| **(c) 进展门控 + 工具时限** | **`false_takeovers=0`, `epoch=1`, `1.149s`** | **`taken_over=true`, 接管 `578ms`（I6 PASS）** | **已定（D4）** |

  - **时钟漂移验证（E5-3，D2）**：给 2 个 worker 分别注入 **`+10s` 与 `-10s`** 本地时钟偏移（`OffsetClock`），跑 4 任务 12 Step，`false_takeovers=0`，验证租约过期 100% 由 MySQL `NOW(6)` 判定。
  - **决策变化（关闭开放问题 #1）**：D4 定型为 **(c)**；生产默认 `LeaseTTL = 30s`、`RenewInterval = 10s (TTL/3)`、`ProgressTimeout = 60s (2×TTL)`、`StepToolTimeout = 10m`（单次工具上限，超时取消并停止进展上报，触发有界接管）。
- **E6：毒任务隔离对照**（2 个真实 OS 子进程 worker 池，遇到 `poison-task` 第 3 步即 `SIGKILL`，另含 1 个正常失败任务 `normal-fail-task` 与 6 个健康任务，`LeaseTTL=250ms`）：
  - **对照（关闭隔离，3.5s 截断）**：`poison-task` 保持 `leased`，`owner_lost=5, attempts=6, worker_crashes=6` → **I5 FAIL**（反复杀死 worker、永不终态）。
  - **修复（`MaxOwnerLost=3`）**：`poison-task` 在第 3 次过期接管时精准进入 **`quarantined`**（`owner_lost=3, attempts=3`）；`normal-fail-task` 进入 **`failed`** 且 **`owner_lost=0`**；6/6 健康任务 `succeeded`，worker 崩溃减半（`6 → 3`），总耗时 **`1.869s`**，**I1/I2/I5 全 PASS**。
- **D7：EDF + 老化饿死度量与配额准入控制**（1 个 `far-task` `+30s` + 持续涌入 12 个短任务 `+2s` 每 `55ms` 到一个，单 worker 每任务 `70ms`）：
  - **对照（纯 EDF，`DisableAging=true`）**：`far-task` 排到最后 **`rank 13/13`**，等待 **`1.291s`**（持续被新短任务插队饿死）。
  - **修复（EDF + 老化，`AgingFactor=80.0`）**：`far-task` 升至 **`rank 9/13`**，等待降至 **`877ms`（−32.1%）**，成功反超后续涌入的短任务。
  - **配额准入控制**：单次 429 触发 `paused_until > NOW(6)` 后，`AdmissionOpen` 返回 `false`，worker 停止领取新任务（返回 `ErrCircuitOpen`）。

---

### [2026-12-01 | M6 | 意外] Go DSN `Loc=UTC` 与 MySQL 会话默认本地时区导致的 8 小时时间错位

- **现象**：首次跑 60s E7 混沌长跑（`seed=20261130`）时，I6 检查器在 `chaos-t0041` 与 `chaos-t0334` 上报出 **`negative takeover latency -7h59m59.369s`**。
- **最初猜测**：以为是 `OffsetClock` 偏移污染了记录时间戳。
- **怎么验证**：核对 `chaos.go` 发现 `reclaimedAt` 用 `time.Now().UTC()`（15:54Z），而回退基线 `c.PrevLeaseExpires` 来自 MySQL `NOW(6)`（本机 UTC+8 下 `DATETIME(6)` 值为 `23:54`，被 `go-sql-driver/mysql` 的 `Loc=time.UTC` 当成 `23:54Z` 解析，凭空多出 +8 小时！），同时 `EnqueueTask` 写入的 Go UTC `deadline` 与 MySQL `NOW(6)` 也差了 8 小时。
- **改了什么**：在 [schema.go](../../internal/dist/store/schema.go#L121-L125) `BuildDSN` 强制加 `time_zone='+00:00'`，并在 [store_test.go](../../internal/dist/store/store_test.go#L59-L66) 增加 `|time.Since(ServerNow)| <= 2s` 断言。复跑 60s 后 354 次接管 **0 负延迟**（`P50=631ms`）。

---

### [2026-12-01 | M6 | 意外] 网络分区下心跳协程缺少本地租约自熔断，导致 278ms 迟到僵尸 LLM 请求

- **现象**：修完时区后重跑 60s 混沌（532 任务、1,597 次 LLM 请求），I1/I2/I4/I5/I6 全绿，唯独 I3 抓到 1 条越权请求：`llm-920` 于 `15:58:34.615Z` 到达 Mock LLM，晚于 `int:chaos-t0299:1:llm_call` 的完成时间 `15:58:34.337Z` 整整 **278ms**。
- **最初猜测**：怀疑 `AcquireOrReuseIntent` 没拦住旧 epoch。
- **怎么验证**：核对 [worker.go](../../internal/dist/worker/worker.go) 心跳协程与 [effects.go](../../internal/dist/worker/effects.go)：`epoch=1` 在写完意图后阻塞在 `quota.Acquire()`；期间其 MySQL 代理被断连，心跳 `RenewLease` 返回网络 `i/o timeout`（而非 `ErrOwnershipLost`），协程未调用 `cancelTask()`。租约过期后 `epoch=2` 接管并完成意图，278ms 后 `epoch=1` 从配额队列醒来直接发出 LLM 请求。
- **改了什么**：在 [worker.go](../../internal/dist/worker/worker.go#L231-L266) 心跳协程中记录单调时钟 `lastRenewOK`，一旦 `time.Since(lastRenewOK) >= LeaseTTL - RenewInterval/2`（`selfFenceHorizon`）立即主动 `cancelTask()` 自熔断，并在 [effects.go](../../internal/dist/worker/effects.go#L134-L137) 拿到配额后复查 `ctx.Err()`。修复后重跑 60s（1,540 次 LLM 请求），意图完成后越权调用归零（**I3 PASS**）。

---

### [2026-12-01 | M6 | 决策变化 & 实验数据] I3 多崩溃窗口精确上界与 E7 60s 混沌长跑验收

- **I3 边界校准（实证自 `/tmp/e7-evidence.json`）**：在 60s 高密故障下，有 4 条 LLM 意图在 `completed_at` **之前**连续遭遇 2 次崩溃窗口（例如 `epoch=1` 撞 `llm_drop_after`、`epoch=2` 撞 `proxy_s2c_cut` 没能写 `CompleteIntent`、`epoch=3` 最终完成），严格满足每 epoch 至多 1 次、完成后 0 次、总计 `3 = 1 + owner_lost_count (2)` 次。据此在 [invariants.go](../../internal/dist/verify/invariants.go#L211-L280) 将 I3 检查器收紧为三条硬规则：① 同 `(intent, epoch)` 严格 `<= 1` 次已执行调用；② 跨 epoch 严格 `<= 1 + task.OwnerLostCount`（无换主时甚至收紧到 `<= 1`，单次换主维持 `<= 2`）；③ `completed_at` 之后严格 `0` 次；Mock PR 按分支严格 `<= 1`（幂等创建不受嵌套崩溃窗口影响）。
- **E7 60s 实测数据**（单机 8 worker、本地 MySQL `8.4.11` `REPEATABLE-READ`、`TTL=600ms`、`RPM=30/1s`、`fault-interval=300ms`、`seed=20261130`，commit `465c977`）：
  - 耗时：`active=60.0s, drain=2.112s, total=62.143s`；
  - 任务：`502/502` 全终态（`403 succeeded / 44 failed / 55 quarantined`）；
  - Step 与重做：提交 `1,327` Step，接管后重做 `351` Step，任务最长等待 `3.799s`；
  - 配额与外部调用：`1,540` LLM 请求（`120` 崩溃窗口重复、`0` 完成后重复）、`413` Mock PR（`0` 重复 PR）、峰值滑窗 **`30/30`**、利用率 **`75.1%`**；
  - 接管延迟（354 次）：**`P50 = 631ms`**、`P99 = 3.263s`、`Max = 4.315s`（6/354 长尾由 429 全局暂停 + 8 worker 满载引起）；
  - MySQL 与 GC：**`deadlocks = 0`**、`lock_timeouts = 0`、`fenced_rejections = 10`、`gc_deleted_snaps = 2`、`gc_deleted_blobs = 4`；
  - 注入故障总数：**490 次**（429:75, LLM 丢响应:59, PR 崩前/丢响应隐身:124, TCP 全断/单向断/延迟:154, worker 崩:41, 毒任务:37）；
  - 结论：**I1–I5 全 PASS（0 安全性违反、0 丢任务）**，完整汇总见 [m6-summary.md](m6-summary.md)。







---

### [2026-12-07 | G-M0 | 意外 & 决策变化 & 实验数据] DeepSeek API 真实校准：无 `x-ratelimit-*` 响应头、账号级并发共享与 `tools` 模板 `+220 tokens` 隐藏开销

- **实验条件**：经用户显式授权，直连 `https://api.deepseek.com`（模型 `deepseek-flash` / `DeepSeek-V4.1-Flash`，`stream=false`，`thinking={"type":"disabled"}`，`max_tokens=8..16`，基线 commit `881c493`），共执行 1 次免费 `GET /models` + 1 次无效 Key `401` + 13 次极小额 completion（合计输入 `5,812` tokens），完整记录见 [gm0-deepseek-calibration.md](gm0-deepseek-calibration.md)。
- **意外 1（无 `x-ratelimit-*` 响应头 & 账号级并发共享）**：
  - **现象**：200 OK、4 并发突发与 401 响应均只返回 `Server: elb`、CloudFront 头与 `X-Ds-Trace-Id`，**完全没有 `x-ratelimit-*` 头**；对照 DeepSeek 官方文档，其核心上游约束为**账号级在途并发**（同账号下多把 API Key 共享上限，例：`deepseek-flash` 2,500、`deepseek-v4-pro` 500），且余额不足返回 **`HTTP 402`**（401 为 `authentication_error`）。
  - **决策变化（修订 GD3/GD5/GD6/GD10）**：① GD10 引入 `quota_group`（默认 `account_id`，独立账号退化为 `key_id`），同账号多 Key 共享配额桶与冷却/402 禁用状态，防止多 Key 配置误判容量翻倍；② `disabled` 触发码扩展为 `401/402/403`；③ GD5 确认 DeepSeek 走静态配置 + AIMD + 可选 `Retry-After`（单调响应头校准保留给 OpenAI/Anthropic 风格厂商）；④ GD3 并发短租约 + Watchdog 升格为 DeepSeek 场景主防线；⑤ G2 利用率目标定为无头 AIMD 模式 `≥ 75%`、有头/固定限额模式 `≥ 80%`。
- **意外 2（Coding Agent `tools` 定义触发 `+220 tokens` 模板固定开销）**：
  - **现象**：同一句 11-token 的英文消息，仅挂载 1 个 220 字节的 `read_file` 工具，实测 `prompt_tokens` 从 `11` 跳到 **`302`（`+291`）**；挂 2 个工具升至 `380`（`+78`）；4 个工具叠加 Go 代码片段从 `266` 跳到 **`762`（`+496`）**。说明 DeepSeek chat template 在 `len(tools) > 0` 时会注入约 `~220 tokens` 的内置工具调用指令包装。
  - **影响与实测数据**：朴素 `Content bytes/4` 在 9/9 样本上全部低估（带工具场景低估 **`-25.8%` 至 `-97.4%`**，直接破坏 Q2）；改用无外依赖分字符加权估算并叠加 `len(tools) > 0` 的 `+220` 模板开销后，9/9 样本实现 **`0` 低估**，非极短样本（266–2,352 tokens）误差收敛在 **`+1.2%` ~ `+17.7%`**（由 200 响应按真实 `usage.prompt_tokens` 结算退回差额）。
- **其他验证事实**：① `P6`→`P7` 重复前缀实测 `prompt_cache_hit_tokens (640) + prompt_cache_miss_tokens (209) == prompt_tokens (849)`，ITPM 结算以 `usage.prompt_tokens` 为准；② `/models` 返回 `max_output_tokens = 393,216`，实证 GD4 不能按 `max_tokens` 预占。

---

### [2026-12-07 | G-M1 | 出错的地方 & 实验数据] 动态降额场景下滑窗检查器初版存在漏报（被人工坏日志检出）

- **出错的地方**：初版 [invariants.go](../../internal/gateway/gwverify/invariants.go) 的 Q1/Q2 仅对全量请求跑一次双指针滑窗 `[left, right]`；当厂商在 `T_drop` 动态降额（GE2）时，若降额前已有请求 `u1` 落在当前 `W` 窗口左端，则 `effectiveLimitForWindow(u1, right)` 仍按旧限额放行，直接**掩盖了 `T_drop + grace` 之后子窗口 `[u2, u3]` 未收敛的超限流量**。
- **怎么暴露的**：人工坏日志测试 `Q1_dynamic_limit_drop_not_converged` 直接报出漏检（预期 FAIL Q1 但返回 PASS）。
- **怎么修的**：在全量滑窗扫描之外，对 `LimitHistory` 中每次降额阶段 `effAt = EffectiveFrom + LimitDropGrace` 追加一次从 `effAt` 起点的后段滑窗检查，同时补充正常收敛正例测试防止误报。
- **G-M1 验收数据**（Go `1.26.5`，`go test -v -race -count=1 ./internal/gateway/gwverify`）：
  - 多维 Mock LLM：验证与 `internal/deepseek.Client` 线协议兼容、DeepSeek 模式零 `x-ratelimit-*` 头 + `X-Ds-Trace-Id`、多 Key 共享 `quota_group` 并发/ITPM 扣减、四维（RPM/ITPM/OTPM/Concurrency）独立拒流、401/402 动态切换、早发慢回乱序响应头复现、`FaultDropAfter`（EOF）与本地 Redis 经 `verify.TCPFaultProxy` 黑洞断连/恢复。
  - Q1–Q6 / L1–L2 离线检查器：**23/23** 人工坏日志 100% 检出（`0` 漏检），干净基线、429 安全切组重试、OTPM 超额指标记录与动态降额收敛正例均 `0` 误报。

---

### [2026-12-07 | G-M2 | 决策变化 & 实验数据] GE1 推翻债务 GCRA（定型 20 子分桶滑窗）、GE5 真实 `SIGKILL` 回收与 GE7 推翻 P75（定型 P90 + 10%）

- **实验条件**：Apple M2 Pro (macOS 26.6.2), Go `1.26.5`, 本地单机 Redis `8.8.1` (`127.0.0.1:6379`, Cluster hash-tag `{provider:model:quota_group}`), `go test -v -race -count=1 ./internal/gateway`（单机多协程/真实 OS 子进程边界）。
- **GE1：40K 长上下文 + 短请求混合风暴（关闭开放问题 #2，推翻 GD3 暂定债务 GCRA）**：
  - 条件：`6` 小请求协程（`36 × 979 tok`）+ `2` 大上下文协程（`3 × 40,063 tok`），`Window=1s`、`RPM=40/1s`、`ITPM=60,000/1s`、`MaxConcurrency=6`、`BaseLatency=20ms`。

| 实验臂 | 小请求完成 | 40K 大请求完成 | 40K 活锁 | 上游 429 | 峰值滑窗 ITPM / 上限 | Q1 / Q2 / Q3 / Q6 |
| --- | --- | --- | --- | --- | --- | --- |
| `control_rpm_only` | 36/36 | 2/3 | 0 | **22** | **350,853 / 60,000** | T / **F** / T / T |
| `control_small_burst_gcra` (`τ=0.2W`) | 36/36 | **0/3** | **3** | 0 | 35,244 / 60,000 | T / T / T / T（40K 活锁） |
| `candidate_debt_gcra`（原 GD3 暂定） | 36/36 | 3/3 | 0 | **4** | **135,853 / 60,000 (+126%)** | T / **F** / T / T |
| **`sliding_buckets`（20 子分桶，无屏障）** | **36/36** | **3/3** | **0** | **0** | **59,643 / 60,000** | **T / T / T / T** |
| `sliding_buckets`（20 子分桶 + 大请求屏障） | 36/36 | 3/3 | 0 | 0 | 59,643 / 60,000 | **T / T / T / T**（`3.466s` vs 无屏障 `2.377s`） |

  - **决策变化（GD3 推翻）**：债务 GCRA 仅保留单一标量 `TAT`、丢失过去 `W` 窗口的历史和，当 40K 大请求紧随小请求到达时允许滑窗总和冲高至 `L + 40K`（违反严格滑窗不变量 Q2）；改用 **20 子分桶保守滑窗（Redis Hash O(1) 常数空间）**，峰值精准贴线 `59,643/60,000`、0 次上游 429、40K 100% 完成且结算退款仅一次 `HINCRBY`。
- **GE5：长推理 Watchdog 与真实 OS 子进程 `SIGKILL` 崩溃回收**：
  - **GE5-A 长推理（`500ms > 2.7×` 短 `TTL=180ms`，`MaxConcurrency=1`）**：对照关闭 Watchdog 导致租约在推理中途过期，第 2 并发撞上限触发 **`conc429=1`（Q3 FAIL）**；开启 Watchdog（每 `55ms` 续期）实现 **`conc429=0`、Q3/Q6 全 PASS**。
  - **GE5-B 真实子进程 `SIGKILL`（`TTL=220ms`，`MaxConcurrency=1`）**：对照关闭 TTL（`DisableConcurrencyTTL=true`）在 `kill -9` 后槽位永久泄漏（`remaining_in_flight=1`，存活网关副本持续 `429`）；启用短 TTL 在 `kill -9` 后 **`234ms`** 自动回收槽位，存活副本立即 `200 OK`（`remaining_in_flight=0`）。
- **GE7：OTPM 预占策略对比（关闭开放问题 #3，推翻 GD4 暂定 P75 → P90）**：
  - 条件：8 并发协程、推理耗时 `150ms`、持续 `3.0s` 稳态负载、`OTPM=3,200/1s`、`max_tokens=2048`，双峰 Coding Agent 输出分布（70% 短工具调用 `140–230` / 15% 中等编辑 `360–440` / 15% 长 diff `680–960`）。

| 预占策略 | 3s 完成数 | 实际总输出 | 稳态利用率 | OTPM 超额幅度 | 上游 OTPM 429（比例） | Q6 |
| --- | --- | --- | --- | --- | --- | --- |
| `control_max_tokens` (`2048`) | 16 | 4,540 | **40.6%** | 0.0% | 0 (0.0%) | PASS |
| `fixed_200` | 40 | 12,580 | 超发 | **34.7%** | **24 (37.5%)** | PASS |
| `p75_margin_10`（原 GD4 暂定） | 32 | 10,800 | 96.1% | 5.6% | **18 (36.0%)** | PASS |
| **`p90_margin_10`（已定）** | **27** | **8,280** | **76.4%** | **0.3%** | **0 (0.0%)** | **PASS** |

  - **决策变化（GD4 推翻）**：在 8 并发在途重叠的双峰输出负载下，`P75 + 10%` 预估偏低导致 36.0% OTPM 429 率（触发 SPEC 推翻条件）；切换为 **`P90 + 10%`** 将上游 OTPM 429 归零（`36.0% → 0.0%`）、超额降至 `0.3%`，同时保持 `max_tokens` 对照 **1.88 倍**的稳态利用率（`76.4%` vs `40.6%`）。

---

### [2026-12-07 | G-M3 | 实验数据] GE2 厂商动态降额与乱序头防护、GE3 两层 Key/QuotaGroup 故障转移与 GE9 发包后 EOF 防盲目重试

- **实验条件**：Apple M2 Pro (macOS 26.6.2), Go `1.26.5`, 本地单机 Redis `8.8.1` (`127.0.0.1:6379`), `go test -v -race -count=1 -run "TestGE2|TestGE3|TestGE9" ./internal/gateway`（单机多协程边界）。
- **GE2-A：运行中 TPM 突降 50%（`12,000 → 6,000 / 1s`，4 并发持续 `~1,000 tok` 请求，`2.7s` 窗口，`550ms` 处注入降额）**：

| 实验臂 | 降额后 429 数 | 收敛期（`1.05s`）后 429 数 | 429 收敛耗时 | 最终生效 ITPM | Q2 / Q6 |
| --- | --- | --- | --- | --- | --- |
| `control_static_config`（静态配置） | **14** | **10（持续不收敛）** | `2.333s`（至结束） | `12,000` | **F** / T |
| `fixed_aimd_deepseek_mode`（无头纯 AIMD） | **1** | **0** | **`472ms`** | **`6,000`** | **T / T** |
| `fixed_header_calibration_mode`（带 `x-ratelimit-*` 头） | **1** | **0** | **`462ms`** | **`6,000`** | **T / T** |

- **GE2-B：乱序响应头回滚防护（`ITPM=3,000/2s`，慢请求 1 早发慢回携带旧 `remaining=2500`，晚于快请求 2/3 的 `remaining=500` 到达）**：
  - `control_non_monotonic`（允许覆盖回滚）：旧头将额度从 `500` 回滚至 `2500`，立即放行超发请求，峰值 **`3,400/3,000`**，触发上游 429，**Q2 FAIL**；
  - `fixed_monotonic`（同 `reset_at` 内单调取 `min`）：忽略陈旧大 `remaining`，峰值 **`2,500/3,000`**、**0 次上游 429**，**Q2 / Q6 PASS**。
- **GE3：两层 Key / `quota_group` 故障转移（GD10）**：
  - `control_single_key`：单 Key `401` 吊销后后续 **`0/5`** 成功（全集群停摆）；
  - `fixed_pool`（`acct-1` 含 `k1a+k1b`、`acct-2` 含 `k2a`）：① `k1a` `401` 吊销仅禁用 `k1a`，同账号 `k1b` 正常接管（8/8 `200 OK`，`114ms`）；② `acct-1` `402` 余额耗尽禁用整个 `quota_group`，100% 切至 `acct-2`（6/6 `200 OK`，`120ms`）；③ `acct-c1` 持续 `429` 仅首探 1 次即进冷却，8/8 `200 OK` 切至 `acct-c2`（`165ms`）；**Q1/Q2/Q3/Q6 全 PASS**。
- **GE9：发包后 EOF 防盲目重试（GD6 / Q5）**：
  - `control_blind_retry_on_eof`：对 `FaultDropAfter`（EOF）自动重试 → 同一 `(intent, epoch)` 执行 **2 次**（`dupExec=1`），**Q5 FAIL**；
  - `fixed_no_blind_retry`：`httptrace.WroteRequest` 判定字节已发出，保守结算并直接返回 `502` + `X-Gateway-Upstream-Unknown: true`，上游严格 **1 次**（`dupExec=0`），**Q5 / Q6 PASS**；
  - 建连失败对照（`ECONNREFUSED`，字节未发出）：全额退回并安全切健康 Key 重试成功（`200 OK`，上游 1 次）。
- **意外（G-M3 回归发现：AIMD 与债务 GCRA 的连锁退化）**：全量 `-race` 回归时，G-M2 的 `GE1[candidate_debt_gcra]` 意外从 `bigOK=3/3` 跌至 `bigOK=1/3`。根因：债务 GCRA 自身滑窗冲高触发上游 429，新接入的 AIMD 随即把生效 ITPM 从 `60,000` 折半到 `30,000`，导致后续 `40,063`-token 长上下文直接命中 `itpm_exceeds_limit` 被锁死（而 `sliding_buckets` 0 次 429、完全免疫）。在 GE1 中显式关闭 AIMD 以隔离纯算法对比，同时也从侧面二次印证了 G-M2 淘汰债务 GCRA 的决定。

---

### [2026-12-07 | G-M4 | 决策变化 & 实验数据] GE6 优先级抢占、老化防饿死与三档背压联动 Worker `AdmissionOpen`（关闭开放问题 #4）

- **实验条件**：Apple M2 Pro (macOS 26.6.2), Go `1.26.5`, 本地单机 Redis `8.8.1` + MySQL `8.4.11` (`agent_harness_dist`), `go test -v -race -count=1 -run "TestGE6" ./internal/gateway`。
- **GE6-A：饱和 `batch` 积压下的优先级抢占**（`MaxConcurrency=2`, `BaseLatency=90ms`, `MaxQueueWait=2.2s`, `t=0` 注入 14 个 `batch` 压满，随后插入 4 个 `interactive` + 2 个 `ci`）：

| 实验臂 | `interactive` P99 等待 | `ci` P99 等待 | `batch` 最长等待 | 背压触发 | L1 / L2 / Q3 / Q6 |
| --- | --- | --- | --- | --- | --- |
| `control_fifo_no_backpressure` | **`667ms`** | `732ms` | `585ms` | `false` | T / **F** / T / T |
| **`fixed_priority_aging`** | **`108ms`（−83.8%）** | **`174ms`（−76.2%）** | `873ms` | **`true`** | **T / T / T / T** |

- **GE6-B：持续 `interactive` 流下的低优先级老化防饿死**（`MaxConcurrency=1`, `BaseLatency=70ms`, `MaxQueueWait=1.2s`, 2 个 `batch` 入队后每 `55ms` 持续注入 24 个新 `interactive`）：
  - `control_strict_no_aging`（纯严格优先级无老化）：`batch` 被彻底饿死（**`0/2` 派发**，**L2 FAIL**）；
  - `fixed_with_aging`（老化 `200/s`）：**`2/2` 全部派发**（`batchMaxWait=794ms`），`interactive` 同步派发 `25` 个，**L1 / L2 全 PASS**。
- **GE6-C：真实 MySQL Worker `AdmissionOpen` 联调**：两个真实 `worker.Worker`（`batchWorker` + `interactiveWorker`）通过 `HTTPAdmissionController` 轮询网关 `GET /backpressure` 验证全周期：`green`（`batch` 正常领取完成 `t-green`）→ `yellow`（`batch` 被 `ErrCircuitOpen` 拦截，`interactive` 仍正常领取完成 `t-yellow`）→ `red`（两者全拦截，`t-red` 保持 `pending, attempts=0`）→ 窗口排空恢复 `green`（`batch` 自动恢复并完成 `t-red`）。
- **决策变化（关闭开放问题 #4，GD7 定型）**：短排队默认 `MaxQueueWait=3s`、`MaxDepth=256`、`AgingRate=100/s`（`batch` 等待 `1s` 追平新 `interactive`）；三档背压默认阈值定为 `yellow`=`WaitP95≥25%(750ms) | 拒绝率≥5% | 队深≥8`，`red`=`WaitP95≥60%(1.8s) | 拒绝率≥20% | 队深≥24 | 全组不可用`。

---

### [2026-12-07 | G-M5 | 意外 & 实验数据] `go-redis/v9` `MaxRetries=0` 隐式重试陷阱、GE4 双副本 Redis 故障降级与 GE8 MySQL 出站 Fencing

- **意外（`go-redis/v9` `MaxRetries: 0` 触发 3 次隐式重试）**：
  - **现象**：首次跑 GE4 `control_fail_closed` 时，Redis 全断期间仅记录 `outage503=5` 且有 `4` 个请求跨越断连窗口在恢复后成功，故障检测延迟超过 `> 500ms`。
  - **根因**：`go-redis/v9` 将 `Options.MaxRetries == 0` 解释为“使用默认值 **3 次重试**（指数退避最高 `512ms`）”，只有显式设置 **`MaxRetries: -1`** 才关闭客户端重试。
  - **改了什么**：在 [cmd/llmgateway/main.go](../../cmd/llmgateway/main.go) 与 GE4 测试中显式设置 `MaxRetries: -1`，使 Redis 黑洞/断连立即快速失败并触发 `FailoverQuotaStore` 本地降级（`fail_closed` 对照立即暴增至 `outage503=56, outageOK=0`）。
- **实验条件**：Apple M2 Pro (macOS 26.6.2), Go `1.26.5`, 本地单机 Redis `8.8.1`（经 `verify.TCPFaultProxy`）+ MySQL `8.4.11` (`agent_harness_dist`), `go test -v -race -count=1 -run "TestGE4|TestGE8" ./internal/gateway`（单机多副本边界）。
- **GE4：2 个无状态网关副本共享代理 Redis，依次注入 `550ms` 黑洞 + `500ms` 全断 + `Restore()`**（`RPM=20/1s`, `ITPM=24,000/1s`, `MaxConc=6`, `DegradedScale=0.80`, `RecoveryScale=0.80`）：

| 实验臂 | 故障前 OK | 故障中 OK | 故障中 503 | 恢复后 OK | 降级/恢复次数 | 峰值 RPM / ITPM / 并发 | Q1 / Q2 / Q3 / Q6 |
| --- | --- | --- | --- | --- | --- | --- | --- |
| `control_fail_closed` | 11 | **0** | **56（全中断）** | 25 | 0 / 0 | 20/20 · 18,880/24,000 · 1/6 | T / T / T / T（可用性崩溃） |
| **`fixed_fail_open_conservative`** | **11** | **10** | **0** | **19** | **2 / 2** | **18/20 · 16,992/24,000 · 2/6** | **T / T / T / T** |

- **GE8：出站 Fencing（`MySQLEpochVerifier` 主键只读点查 `SELECT epoch, state, COALESCE(expires_at > NOW(6), 0) FROM tasks WHERE id = ?`）**：
  - 覆盖 3 类僵尸请求：`stale_epoch`（已换主 `epoch=1 → 2`）、`lease_expired`（`state='leased'` 但 `expires_at <= NOW(6)` 尚未被他人领取）、`state_not_leased`（已完成 `succeeded`），加 10 次合法 `epoch=2` 请求；
  - `control_disable_fencing`：`zombie409=0/3`，**3/3 僵尸全部穿透上游**（多耗 3 笔配额预留），**Q4 FAIL**；
  - `fixed_mysql_epoch_verifier`：**`zombie409=3/3`、`zombieUpstream=0`**、`legit200=10/10`、`reservations=10`（被拦请求 0 配额消耗）、真实 MySQL 主键点查延迟 **`P50 = 649µs` / `P99 = 921µs`**、**Q4 / Q6 全 PASS**。

---

### [2026-12-07 | G-M6 | 实验数据] 网关 + 多 Worker + MySQL + 代理 Redis 全栈组合混沌长跑验收

- **实验条件**：Apple M2 Pro (macOS 26.6.2), Go `1.26.5`, 2 个无状态网关副本 + 6 个真实 `worker.Worker`（2 `interactive` / 2 `ci` / 2 `batch`，经 `HTTPAdmissionController` 接入 `/backpressure`）+ 本地 MySQL `8.4.11` (`REPEATABLE-READ`, `EpochVerifier` 主键点查) + 本地 Redis `8.8.1`（经 `verify.TCPFaultProxy`）+ 3 Key / 2 `quota_group` 四维 Mock LLM，`GM6_CHAOS_DURATION=30s go test -v -race -count=1 -run "^TestGM6_CombinedChaosEndurance$" ./internal/gateway`（`seed=20261207`）。
- **30s 实测数据**：
  - 耗时：`active = 30.0s, drain = 17ms`；
  - 任务与 Step：**`260 / 260` 全终态**（253 成功 / 7 因注入发包后 EOF `UpstreamUnknown` 安全终止 / 0 隔离），提交 `511` Step，MySQL 死锁 **`0`**；
  - 注入组合故障：**`64` 次**（`redis_blackhole:7`, `redis_disconnect:11`, `key_401_revoke_k1a:1`, `acct1_429_burst:16`, `upstream_eof_drop_after:7`, `worker_step_crash:15`, `zombie_stale_epoch_probe:7`）；
  - 网关指标：上游请求 `532`、网关请求 `525`、预留记录 `532`、僵尸旧 `epoch` `409` 拦截 **`7/7`**、发包后 EOF 不重发 **`7/7`**、Redis fail-open 自动降级与恢复 **`36/36`**；
  - 双重离线不变量：**Phase 1（I1 / I2 / I5）与 Phase 2（Q1–Q6 / L1–L2）全部 PASS（0 安全性违反、0 数据竞态）**。完整总结与 Top 3 工程意外见 [gm6-summary.md](gm6-summary.md)。
