# M0：现有单进程 Step 提交协议与崩溃恢复全景

> 对应里程碑：[SPEC.md — M0 吃透现有恢复机制](SPEC.md#里程碑)
> 覆盖源码：[session.go](../../internal/stepresume/session.go)、[journal_cas_store.go](../../internal/stepresume/journal_cas_store.go)、[checkpoint_store.go](../../internal/stepresume/checkpoint_store.go)、[workspace.go](../../internal/stepresume/workspace.go)、[continuation.go](../../internal/agent/continuation.go)、[model.go](../../internal/budget/model.go)
> 对应崩溃测试：[m0_commit_protocol_test.go](../../internal/stepresume/m0_commit_protocol_test.go)、[journal_cas_fault_test.go](../../internal/stepresume/journal_cas_fault_test.go)、[session_test.go](../../internal/stepresume/session_test.go)

---

## 1. 现有单进程 Step 提交协议图

在现有单进程实现中，一轮完整的“模型调用 + 工具批次”会跨越 **4 个独立持久面**：
1. **工作区与 CAS 对象存储**：`objects/<sha256>`（内容寻址、不可变）；
2. **检查点哈希链日志**：`commits.log`（`JournalCASStore`）或 `checkpoints/<sha>.json` + `head.json`（`FileCheckpointStore`）；
3. **代次账本与元数据**：`session.json`、`generations/NNNNNN/{activation.json, budget/budget.json, started.json, result.json}`；
4. **本地工作区与文件锁**：`workspace/` 与 `.writer.lock`（`flock`）。

```mermaid
sequenceDiagram
    autonumber
    participant Loop as agent.Loop (Continuation)
    participant Sess as stepresume.session
    participant CAS as objects/ (CAS)
    participant Log as commits.log (NDJSON)
    participant Bud as generations/N/budget.json
    participant LLM as Model API
    participant Tool as ToolExecutor / Workspace

    Note over Sess,Bud: Phase A: 初始化 (W0~W5)
    Sess->>Sess: W0: flock(.writer.lock)<br/>W1: publish(session.json)<br/>W2: Init(objects/, commits.log)<br/>W3: publish(gen1/activation.json)<br/>W4: budget.Create(gen1/budget.json)<br/>W5: publish(gen1/started.json)

    Note over Loop,Log: Phase B: 首帧提交 (W6, seq=1, PhaseModelReady)
    Loop->>Sess: Checkpoint(PhaseModelReady)
    Sess->>CAS: W6a~W6c: tmp写+fsync -> os.Link -> syncDir(objects/)
    Sess->>Log: W6d~W6f: append NDJSON + fsync(commits.log)

    Note over Loop,LLM: Phase C: 模型调用窗口 (W7~W10)
    Loop->>Sess: W7: Commit(PhaseModelInFlight) [seq=k]
    Sess->>CAS: 写增量 blob (若有)
    Sess->>Log: append + fsync (PhaseModelInFlight)
    Loop->>Bud: W8: ledger.reserve() -> atomic rename + fsync (StateReserved)
    Bud->>LLM: HTTP POST /chat/completions
    LLM-->>Bud: Reply + Usage
    Bud->>Bud: W9: ledger.settle() -> atomic rename + fsync (StateSettled)
    Loop->>Sess: W10: Commit(PhaseToolsReady 或 PhaseDone) [seq=k+1]
    Sess->>Log: append + fsync

    Note over Loop,Tool: Phase D: 工具批次窗口 (W11~W13, 每工具一次)
    loop 每个 pending 工具
        Loop->>Sess: W11: Commit(PhaseToolInFlight)
        Sess->>Log: append + fsync
        Loop->>Tool: W12: Executor.Execute() (可能修改 workspace)
        Tool-->>Loop: ToolResult
        Loop->>Sess: W13: Commit(PhaseToolsReady / PhaseModelReady)
        Sess->>CAS: 写变更文件的新 blob + syncDir
        Sess->>Log: append + fsync
    end

    Note over Sess,Bud: Phase E: 终态收据 (W14)
    Loop->>Sess: Commit(PhaseDone)
    Sess->>Sess: W14: publish(generations/N/result.json)
```

---

## 2. 全写入点崩溃矩阵与恢复后状态

下表覆盖 `Start` → 正常执行 → `Resume` 路径上的全部持久写入点（均以 `JournalCASStore` 路径为主，全部由真实子进程 `SIGKILL` 测试验证）：

| 写入点 | 崩溃时机 | 崩溃后磁盘状态 | `Resume` 恢复动作与最终状态 | 对应测试 |
| --- | --- | --- | --- | --- |
| **W1–W5** | `session.json` / `activation.json` / `budget.json` 已写，但 `seq=1` 帧未提交（含 `seq=1` `frame_partial`） | `commits.log` 有效帧数为 0 | `VerifyChain` 返回 `ErrUnsafeResume`，**拒绝自动恢复**（首个安全边界尚未建立） | `TestM0CommitProtocolCrashMatrix/W1_before_seq1_rejected` |
| **W6a** | `blob_partial`（写新 blob 临时文件写到一半） | `.blob-pending-*` 残留，`commits.log` 停在上一帧 | 忽略临时文件，从上一已提交帧续跑完成；`GC` 清理临时文件 | `F1_blob_partial` |
| **W6c** | `blob_published`（新 blob 已 `Link` + `syncDir`，日志尚未追加） | `objects/` 中存在未引用孤儿 blob，`commits.log` 停在上一帧 | 停在上一帧续跑（若内容相同则幂等复用 blob）；`GC` 清理未引用孤儿且不误删活 blob | `F2_blob_published`、`F6_GC` |
| **W6d** | `frame_partial`（`commits.log` 末行写半行 / 缺 `\n`） | 末行 JSON 残缺（torn tail） | `scanFramesLocked` 容忍并忽略残缺尾行，下次提交前 `Truncate(validEnd)+Sync` 自愈，从上一帧续跑完成 | `F3_frame_partial_torn_tail` |
| **W7** | `PhaseModelInFlight` `frame_durable` **之后**、`budget.reserve` **之前** | 日志在 `PhaseModelInFlight`；`gen1/budget.json` 为 **0 次调用** | `ResolveModelInterruption` 消耗 1 次 `ModelCalls`（写入 `InterruptedModel`）；`budget.json` 无 `Reserved` 记录，**`UnknownTokens = 0`**，gen2 发起新调用并完成 | `W7_model_intent_before_reserve_zero_unknown` |
| **W8** | `budget.reserve` 落盘 **之后**、LLM 返回（`settle`）**之前** | 日志仍在 `PhaseModelInFlight`；`gen1/budget.json` 有 1 条 `StateReserved`（预占 1200 token） | `extendsBudget` 接受 `budget.json` 领先于 checkpoint；`budget.RecoverSnapshot` 将 `StateReserved` 转为 **`StateUnknown`**（`UnknownTokens = 1200`，永不退还）；gen2 发起新调用（崩溃窗口至多多出 1 次外部调用） | `W8_after_budget_reserve_converts_to_unknown` |
| **W9** | `budget.settle` 落盘 **之后**、`PhaseToolsReady` 帧提交 **之前** | 日志仍在 `PhaseModelInFlight`；`gen1/budget.json` 已有 1 条 `StateSettled`（`KnownTokens = 30`） | `extendsBudget` 验证 `Reserved→Settled` 合法演化；`RecoverSnapshot` 保留 `StateSettled`（**不重复结算、不转 Unknown**）；因回复未写入日志，gen2 仍重发新调用，累计 `KnownTokens = 30 + 90 = 120` | `W9_after_budget_settle_before_frame_preserves_settled` |
| **W10** | `PhaseToolsReady` `frame_durable` **之后**、工具 1 执行 **之前** | 模型回复与 `Pending` 工具列表已持久化 | **跳过模型调用**（总 `ModelCalls = 3` 而非 4），gen2 直接从 `Pending[0]` 开始执行工具 | `W10_after_tools_ready_skips_model_recall` |
| **W11/W12 (WorkspaceWrite)** | `PhaseToolInFlight` 提交后、写入类工具执行中途改脏工作区时崩溃 | 工作区文件处于半改脏状态，`commits.log` 停在 `PhaseToolInFlight` | `Workspace.Restore` 将工作区回滚到 `PhaseToolInFlight` 快照，再重试该工具并完成 | `F7_CrashDuringRestore`、`W13_mid_tool_batch` |
| **W11 (External)** | `PhaseToolInFlight` 提交后、外部副作用工具执行中崩溃（无 `RetryExternal` 证明） | 日志在 `PhaseToolInFlight`，外部系统状态未知 | 返回 **`ErrUnsafeResume`**（`external tool has no idempotency proof`），拒绝自动重试 | `W11_external_tool_inflight_blocked_without_proof` |
| **W13** | 2 工具批次中，工具 1 已提交 `PhaseToolsReady(NextTool=1)`，工具 2 执行中途崩溃 | 工具 1 结果已入链，工具 2 改脏了 `b.txt` | 回滚工作区到工具 1 后的快照（保留 `a.txt`、撤销脏 `b.txt`）；**工具 1 绝不重复执行**，仅重试工具 2 | `W13_mid_tool_batch_no_reexecution_of_committed_tool` |
| **W14** | 终态 `PhaseDone` 帧提交 **之后**、`result.json` 写入 **之前** | `commits.log` 头帧为 `PhaseDone`，无 `result.json` | 直接在**当代**补写 `result.json` 并返回结果，**不创建 gen2、不激活新账本、不发起新调用** | `W14_after_phase_done_materializes_receipt_without_gen2` |
| **W15a** | `Resume` 期间 `Workspace.Restore` staging 写文件阶段崩溃 | 原 `workspace` 完好，无 `gen2/activation.json` | 再次 `Resume` 完全幂等，重新 Restore 并完成 | `F7_CrashDuringRestore` |
| **W15b** | `Workspace.Restore` **两次 `os.Rename` 之间**崩溃（原目录已移入 `backup/original`，staging 尚未移入） | 原 `workspace` 路径**缺失**；`.workspace-backup-*/original` 与 `.workspace-restore-*` 均完整保留 | 再次 `Resume` **安全拒绝**（不覆盖、不静默丢弃），保留现场供人工处理（单机非事务边界） | `W15b_restore_crash_between_renames_refused_and_preserved` |
| **W16** | `Resume` 已创建 `generations/000002/activation.json`，但尚未创建 `gen2/budget/budget.json` | 存在半发布代次目录 `000002` | 再次 `Resume` 因缺少 `gen2/budget.json` 而失败，**绝不静默退回 gen1 绕过代次校验** | `W16_partial_generation_activation_without_budget_refused` |

---

## 3. 从单进程恢复到分布式架构（M0 → M2/M3 的设计映射）

吃透现有协议后，可以看到单进程机制向分布式扩展时有 3 个结构性收益与 1 个新增挑战：

1. **按 `(task_id, epoch)` 新建独立工作区 → 彻底消除 `W15b` 窗口**：
   - 单机版原地替换同一个 `workspace` 目录才需要两次 `os.Rename`（产生 `W15b` 原路径缺失窗口）；
   - 分布式版接管者总是在全新的 `<work_root>/<task_id>/epoch-<epoch>` 目录中从共享 CAS 快照还原，原 worker 的旧目录互不干扰，天然消灭 `W15b` 且隔离僵尸 worker 的本地写。
2. **MySQL 单事务合并状态、日志与意图 → 彻底消除 `W8`/`W9` 与 `W16` 跨文件窗口**：
   - 单机版中 `budget.json`、`activation.json` 与 `commits.log` 分属不同文件，必须靠复杂的 `extendsBudget` + `validateGenerations` 事后对账，仍留有 `W16` 半发布窗口；
   - 分布式版将 `tasks` 租约行锁、`step_log` 追加和 `intents` 写入全部放进 MySQL 8.4 事务里，以 `epoch` 单一事实源保证提交原子性。
3. **`intents(task_id, seq, effect_kind)` 唯一约束 + D5 对账 → 正面解决 `W11` 外部副作用阻断**：
   - 单机版遇到 `External` 工具中断且无宿主幂等证明时只能硬阻断（`ErrUnsafeResume`）；
   - 分布式版在执行外部副作用前带 `epoch` 写入唯一意图记录，接管者复用同一意图并通过确定性分支名（`task_id + seq`）+ 等待可见性上限 / 幂等创建完成对账。
4. **新增挑战（多写者竞争）**：
   - 单机靠本机 `flock`（`writer.Lease`）排除并发写者；分布式下 `flock` 失效，必须由 MySQL 8.4 的 `epoch` fencing 承担唯一安全关口——这正是 M2（故意关闭 fencing 复现 E1 双写）与 M3（开启 fencing + 唯一约束）要验证的核心。
