# 重构计划：从"实验仓库"到"可交付的多仓改造运行时"

> 依据：对 `claude/hopeful-darwin-w9zo3t` 分支（HEAD `db1b442`）的全量评审。本文给出目标架构、分阶段任务、每个任务的验收标准与风险。
> 原则：**每个机制都要能回答"在我们的规模下，不做它，会在哪一次真实运行里出错"**；答不出来的删除，省下的力气投到泛化与验收速度。

---

## 0. 现状问题摘要（为什么要重构）

| 类别 | 问题 | 位置 |
| --- | --- | --- |
| 架构 | 编排存在"内存 / MySQL"两条路径，语义分叉：MySQL 路径不传播 `reverify_required`、不计算 `PendingImpact`，多进程下 E2 的 `NeedsAttention` 静默退化为放行 | `orchestrator.go` 全文 `if o.cfg.Store != nil`；`store.CommitRepoNodeVerified` |
| 架构 | 同一概念多份实现：CAS ×3、预算 ×3、事件流/哈希链 ×4、崩溃恢复 ×2 | `internal/cas`、`dist/cas`、`stepresume`；`budget`、`dist/store`、`budget_model.go`；`session_events`、`contextmgr.SessionEvent`、`agent.Continuation`、`trace` |
| 正确性 | 进度门控续租不覆盖验收阶段，且验收用 `ctx` 而非 `runCtx`，长验收必然失租、旧 Worker 跑完才被拒 | `runner.go:151`、`runner.go:196` |
| 正确性 | `AuthorizeDeliveryPush` 读出 `active_artifact_id` 但未比较；授权事务与 `git push --force` 之间存在 TOCTOU | `dist/store/multirepo.go:354-359`、`delivery.go` |
| 正确性 | 预算固定预留 100 micros，结算不封顶，I3 不成立 | `budget_model.go:39`、`SettleTwoLevelBudget` |
| 正确性 | 恢复时跨 epoch 全量回放对话；只持久化 assistant/tool，丢失预算通知、验收反馈与压缩 checkpoint；工作区与对话可能来自不同时间点 | `runner.go:173`、`runner.go:349`、`step_checkpoint.go` |
| 正确性 | 基线 API / 引用 / 通过集合捕获失败被吞，防作弊门禁静默关闭 | `orchestrator.go:181,186,202` |
| 正确性 | 多处失败路径不写终态（内存模式节点永久 `running`）；一个节点错误中止整个 ChangeSet | `runner.go` `ExecuteClaimedNode` |
| 正确性 | 发布非事务，中途失败全体卡在 `publishing` | `publish.go` |
| 正确性 | 冻结测试诊断原样回喂 Agent；nonce 写在候选副本源码里可被同进程读取 | `verifier.go:376`、`frozen_attest.go` |
| 完整性 | `pr_drafted` 不可达；`needs_attention` / `blocked` 无人工出口 | `types.go`、全包无写入点 |
| 泛化 | 跨服务联调硬编码 `order-svc` / `billing-svc` 与靶场请求体；`topology.json` 的运行边不驱动任何检查 | `verifier/integration*.go`、`publish.go:176-177` |
| 产品 | 没有面向真实仓库的入口；CLI/eval 从不使用 Store 与 DeliveryProxy；eval 默认 `Local` 后端 | `cmd/harness`、`eval/runner.go:84` |
| 性能 | 每条命令冷启容器 + tmpfs GOCACHE，一次验收编译 4 遍（T01 Docker 249s） | `execution/docker.go`、`verifier.VerifyRepo` |
| 评测 | GOWORK=off 0% vs 100% 为同义反复；预算不对等；5×1 样本 | `eval/runner.go` |
| 文档 | README 声称无 MySQL 时测试跳过，实测 `dist/store` 直接 FAIL；多处链接到已归档文档 | `README.md`、`stepresume/README.md`、`budget/README.md` |

---

## 1. 目标架构

### 1.1 核心思想

**ChangeSet 是一个确定性工作流**，而不是一个高并发任务队列：

1. **唯一状态机**：`Apply(State, Event) -> (State, []Effect)` 是纯函数，不做 IO。内存、文件、SQLite、MySQL 只是 Journal 的实现，不再存在"两条路径"。
2. **单写者 Coordinator**：一个 ChangeSet 同一时刻只有一个 Coordinator 进程（对 journal 目录加 `flock`，复用 `internal/writer`）。节点并发靠 goroutine。单写者天然消除"僵尸 Worker"，不再需要 lease / epoch / SKIP LOCKED。过期 attempt 的事件由 `Apply` 按 `attempt` 编号确定性丢弃。
3. **事件溯源恢复**：重启 = 重放 journal → 得到 State → 重新下发"已发出但没有完成事件"的 Effect。节点续跑从最近一条 `NodeCheckpointed` 事件恢复，其中**同时**包含 `agent.Continuation` 引用与工作区快照，保证二者一致。
4. **外部副作用以外部系统为防护点**：推送使用 `--force-with-lease=<ref>:<journal 中记录的期望 sha>`；PR 以确定性分支 + 幂等键对账。

### 1.2 目标包结构

```text
cmd/harness             run | resume | status | review | cancel | analyze | eval
internal/changeset      ChangeSet spec 解析与校验；仓库来源（git ref / 目录）物化
internal/workflow       纯状态机：State、Event、Effect、Apply；不变量检查函数 CheckInvariants(State)
internal/journal        Journal 接口；FileJournal（JSONL + fsync + flock）、SQLiteJournal（可选）
internal/coordinator    事件循环：fold → 调度（依赖就绪即派发，受并发上限约束）→ 执行 Effect → 追加事件
internal/noderun        单节点执行：agent.Loop + Continuation checkpoint + budget.Ledger + contextmgr + sandbox.Session
internal/gate           Gate 接口与实现：purity / build / test(baseline-set) / frozen / contract
internal/contract       由 topology 运行边驱动的通用服务契约检查与混跑矩阵
internal/release        go.mod bump、模块发布到只读 GOMODCACHE、GOWORK=off 复验
internal/delivery       Forge 接口 + git 推送（lease-on-ref）；deliverytest 提供本地 bare repo / Mock PR
internal/sandbox        （由 execution 演进）Session：长寿容器 + exec；Local 仅限可信输入
internal/graph          （原 multirepo/graph）保留
internal/cas            唯一 CAS（BlobStore 接口 + 本地 FS）
internal/budget         保留 v1 的上界预留语义；持久化与 journal 目录同处
internal/agent          保留 Loop / Continuation；删除 legacy recording 与 trace 回放耦合
internal/contextmgr     压缩 checkpoint 事件化（写入 journal）
internal/eval           公平对照评测
```

被删除或吸收：`internal/dist/*`、`internal/orchestrator`（拆进 workflow / coordinator / noderun / release / delivery）、`internal/verifier`（拆进 gate / contract / release）、`internal/quality`（缩减为 gate 的结果类型）、`internal/stepresume`、`internal/trace`、`internal/runlimit`（deadline 并入 noderun）、`internal/task`（并入 repotools）。

### 1.3 工作流模型

**节点状态**（删除不可达状态，补齐人工出口）：

```text
pending → ready → running ─┬─► verified ──────────────┐
                           ├─► needs_attention ─(approve)─► verified
                           ├─► blocked ─(resolve: retry | external | fail)
                           ├─► failed ─(retry)─► ready
                           └─► (attempt 被取代：事件丢弃)
verified / needs_attention ─(上游新产物 | main 前进)─► reverify_required ─► running(reverify)
running(reverify) ─┬─► verified | needs_attention   (0 LLM)
                   └─► stale → running(repair)
ChangeSet: running → awaiting_review → releasing → ready_to_merge | release_failed → (回到 awaiting_review)
```

`pr_drafted` 不再是节点状态，而是 delivery 的属性（`delivery.status = drafted | ready | closed`），与节点状态正交。

**事件**（最小集）：

| 事件 | 关键字段 |
| --- | --- |
| `ChangeSetCreated` | spec 摘要、DAG、预算配置 |
| `BaselineCaptured` | repo、基线通过集合、ModuleAPI 引用、下游引用引用（CAS） |
| `UpstreamIngested` | repo、artifact（External 节点或人工上游修订） |
| `NodeStarted` | repo、attempt、kind(`generate`/`reverify`/`repair`)、pinned_upstreams |
| `NodeCheckpointed` | repo、attempt、continuation_ref、workspace_snap |
| `NodeGateReported` | repo、attempt、gate 报告引用、可见反馈 |
| `NodeVerified` / `NodeNeedsAttention` / `NodeStale` / `NodeBlocked` / `NodeFailed` | repo、attempt、artifact / 原因 |
| `ReviewApproved` / `ReviewRejected` / `GapResolved` | repo、操作者、备注 |
| `MainAdvanced` | repo、新 sha |
| `ReleaseStarted` / `ReleaseNodePassed` / `ReleaseFailed` / `ReleaseCompleted` | 版本表、各节点 release artifact |
| `DeliveryRequested` / `DeliveryCompleted` | repo、分支、期望旧 sha、新 sha、PR id |
| `ChangeSetCanceled` | 原因 |

`Apply` 的规则（例如"上游 artifact 变化 → 所有传递下游中处于 verified/needs_attention 的节点转 reverify_required，并附 impact"）**只写一遍**，覆盖 External 与 AgentManaged 两类上游，修掉现状 4.1 的分叉。

### 1.4 Gate 接口

```go
type Gate interface {
    ID() string
    Run(ctx context.Context, s Subject) (Result, error) // error 仅表示基础设施故障
}

type Result struct {
    Status      Status       // pass | fail
    Diagnostics []Diagnostic // 结构化诊断
    Feedback    string       // 经可见性策略处理后、允许回喂 Agent 的文本
    EvidenceRef string       // CAS 中完整日志
}
```

- 冻结测试反馈策略 `FrozenFeedback: none | names | full`，默认 `names`（只告诉 Agent"隐藏验收测试 X 失败"，不给断言内容与源码位置）。
- 基线捕获失败 = Gate 基础设施错误 = 节点 `failed`，**不得**以空集合继续。
- nonce 验签：明确威胁模型为"LLM 奖励作弊"，保留现有实现但删除"unforgeable"表述；强对抗场景改由 `contract` 的进程外黑盒检查兜底（见 1.5）。
- `quality.Decide` 的 Evidence/Binding/RuleIDs 体系缩减为 `Result` + `EvidenceRef`；绑定关系由 journal 事件自然提供（事件里记录 spec 摘要、候选快照、gate 报告引用）。

### 1.5 通用契约检查（替换 `VerifyOrderBillingIntegration`）

`topology.json` 扩展为服务描述 + 契约探针：

```json
{
  "services": {
    "billing-svc": { "main": "./cmd/billing-svc", "args": ["--addr", "{addr}"], "ready": { "http": "/healthz" } },
    "order-svc":   { "main": "./cmd/order-svc",   "args": ["--addr", "{addr}", "--billing", "{addr:billing-svc}"], "ready": { "http": "/healthz" } }
  },
  "edges": [
    { "from": "order-svc", "to": "billing-svc", "kind": "http",
      "probe": "acceptance/contracts/order_billing" }
  ]
}
```

- 探针是仓外冻结的 Go 测试包，经环境变量拿到各服务地址（`HARNESS_ADDR_ORDER_SVC` 等），在同一个 `--network=none` 容器内运行。
- 混跑矩阵由边自动生成：`new→new`、`old→new`、`new→old`。
- 草稿态用 GOWORK 构建，发布态用 GOWORK=off 构建，复用同一套描述。
- 靶场的 `order-svc → billing-svc` 迁移为第一个配置实例，原测试断言保持不变。

### 1.6 沙箱 Session

```go
type Session interface {
    Exec(ctx context.Context, args []string, opts ExecOptions) (Result, error)
    Close(ctx context.Context) error
}
```

- Docker 实现：`docker run -d … sleep infinity` 一次，之后 `docker exec`；挂载与安全参数沿用现有 `createArgs`（`--network=none --read-only --cap-drop=ALL --user=65534:65534 …`）。
- 生成 session：每个 attempt 一个，带独占可写 GOCACHE。
- 验收 session：每次验收一个全新容器，build / vet / test / frozen / contract 在同一容器内共享一份 tmpfs GOCACHE（编译一次），GOCACHE 由宿主在 ChangeSet 初始化时基于**基线代码**可信预热的快照初始化。
- `Local` 后端只允许 `trusted` 输入（基线捕获、单测），`run` / `eval` 默认要求 Docker；以 `--unsafe-local` 显式放开并在报告中标注。

### 1.7 预算

- 复用 `internal/budget` 的语义：每次调用预留 `ContextTokens + MaxOutputTokens`，结算不超过预留；缺失 usage 保留整额未知占用。
- Target = repo，Run = attempt；ChangeSet 总额度作为 Ledger 的批次上限。
- Ledger 文件放在 ChangeSet 目录下，与 journal 同受 `flock` 保护；`NodeStarted` 事件记录 Ledger 绑定，恢复时用 `budget.RecoverSnapshot` 把在途预留转为未知占用。
- 删除 `budget_model.go` 与 MySQL 两级预算。

### 1.8 交付

```go
type Forge interface {
    PushBranch(ctx context.Context, repo, branch, expectedOldSHA string, tree cas.SnapshotRef, msg string) (newSHA string, err error)
    EnsurePR(ctx context.Context, repo, branch, idempotencyKey string, draft bool, body string) (PRRef, error)
    ClosePR(ctx context.Context, repo string, pr PRRef) error
}
```

- `expectedOldSHA` 取自上一条 `DeliveryCompleted`；首次推送要求远端分支不存在。远端拒绝即视为并发冲突，进入人工处理，**不** force 覆盖。
- 提交以 `base_commit` 为父提交生成（现状是从默认分支 HEAD 拉 `-B`，与 `base_commit` 无关）。
- Draft 阶段（节点 verified 后可选推送 draft PR）与 Release 阶段（`ReleaseCompleted` 后标记 ready）都走同一个 Effect。
- 实现：`deliverytest`（本地 bare repo + Mock PR，迁入现有 `MockPRServer`）、`github`（P3）。

---

## 2. 分阶段路线

```text
P0 止血（现架构内修 bug）──► P1 删减与收口 ──► P2 内核重建 ──► P3 泛化与产品化
                                   │                 │
                                   └── P2 的 workflow 包可与 P1 并行起步
```

每个阶段结束时：`go build ./... && go vet ./...` 通过；`go test ./...` 在**无 MySQL、无 Docker**环境下全绿（依赖外部设施的测试显式 `t.Skip`）；需要 Docker 的测试用 `-tags docker` 或环境变量开关。

### P0：止血（约 1 周）

目标：在不动架构的前提下修掉会产生错误结果的缺陷，给 P2 提供可对照的行为基线。

| ID | 任务 | 改动位置 | 验收标准 |
| --- | --- | --- | --- |
| P0-1 | 去掉 fail-open：基线 API / 引用 / 通过集合捕获失败即返回错误 | `orchestrator.go:181-209` | 新增测试：基线 `go test` 失败时 `New` 返回错误；空基线不再导致门禁放行 |
| P0-2 | 所有失败路径写终态；单节点失败不中止整个 `RunToCompletion` | `runner.go` | 注入工作区恢复失败、`persistVerifiedArtifact` 失败后，节点为 `failed`，其他独立节点继续完成 |
| P0-3 | 验收期间续租：`runAcceptance` 前后与执行中打点（或验收期间无条件续租）；验收与产物持久化改用 `runCtx` | `runner.go:140-160,195-212` | 新增测试：`LeaseTTL=1s`、验收人为延迟 3s，节点不被接管且正常 verified |
| P0-4 | `AuthorizeDeliveryPush` 比较 `active_artifact_id == req.ArtifactID`；发布阶段先写入 release artifact 再推送 | `dist/store/multirepo.go:346`、`publish.go` | 用旧 artifact 请求推送被拒；现有 E4 测试保持通过 |
| P0-5 | 推送改为 `--force-with-lease=<branch>:<intent 中记录的 sha>`，并以 `base_commit` 为父提交 | `delivery.go` | 新增测试：远端分支被外部改动后，代理推送失败而非覆盖 |
| P0-6 | 预算：预留改为 `估算输入 token × 单价 + MaxOutputTokens × 单价`；结算封顶为预留值，超出部分记为异常并关闭准入 | `budget_model.go`、`SettleTwoLevelBudget` | 新增测试：实际 usage 超过预留时 `spent` 不超过 limit，后续调用被拒 |
| P0-7 | 冻结测试反馈脱敏（默认 `names`） | `verifier.go:360-377` | 冻结测试失败时 `Feedback` 不含冻结测试源码路径与断言文本 |
| P0-8 | 恢复只回放**当前 attempt 链**的事件；工作区与对话取自同一个 step；验收反馈 user 消息也写入 `session_events` | `runner.go:120-190,349`、`step_checkpoint.go` | 现有 SIGKILL 测试通过；新增测试：reverify 后的 repair attempt 不回放上一 epoch 的对话 |
| P0-9 | MySQL 路径补齐上游产物传播：`CommitRepoNodeVerified` 有新 artifact 时，在同一事务中把传递下游的 verified/needs_attention 标为 `reverify_required`；`PendingImpact` 持久化到 `repo_nodes` | `dist/store/multirepo_state.go`、`orchestrator.go` | 新增 MySQL 测试：sdk 修复出新产物后，已 verified 的 billing 变为 `reverify_required`；跨进程接管后仍判出 `needs_attention` |
| P0-10 | 发布失败回滚：失败时节点恢复为发布前状态，ChangeSet 回到 `awaiting_review`；MySQL 写入错误不再忽略 | `publish.go` | 注入第 2 个节点 GOWORK=off 失败，所有节点回到 verified |
| P0-11 | 文档纠错：README 测试说明、失效链接；`dist/store` 测试在无 MySQL 时 `t.Skip` | `README.md`、`*/README.md`、`dist/store/*_test.go` | 无 MySQL 环境 `go test ./...` 全绿 |

> 说明：P0-8、P0-9 修的是 P2 会整体替换的代码。如果决定尽快进入 P2（见第 4 节决策 D1），可以只做 P0-1/2/3/6/7/10/11，把 P0-4/5/8/9 留给 P2 的新实现直接满足。

### P1：删减与收口（约 1 周）

目标：删掉不在主路径上的代码，把"同一概念多份实现"收敛到一份，给 P2 腾出干净的地基。

| ID | 任务 | 验收标准 |
| --- | --- | --- |
| P1-1 | 删除 `internal/dist/worker`（约 3,000 行，无生产引用）与 `internal/dist/cas` | `go build ./...` 通过；`grep -r dist/worker` 无结果 |
| P1-2 | 删除 v1 队列：`dist/store/store.go` 中 `tasks`/`step_log` 相关函数、`intents.go`、`schema.go` 中 `tasks`/`step_log`/`intents` 三张表、`TestSwitches` | `schema.go` 只剩 v2 表；`store.Config` 无测试开关 |
| P1-3 | `dist/verify` 拆分：`MockPRServer`/`MockPRClient` 迁到 `internal/delivery/deliverytest`；v1 任务不变量、`mock_llm`、`tcp_proxy` 删除；生产代码不再 import 测试辅助包 | `go list -deps` 中生产包不依赖 `deliverytest` |
| P1-4 | `DeliveryProxy` 依赖 `Forge` 接口而非 `*verify.MockPRClient` | 编译期检查 |
| P1-5 | 删除 `agent/legacy.go` 及其测试（仅 `stepresume` 测试引用）；`agent` 对 `trace` 的依赖改为可选 hook | `internal/agent` 不再 import `internal/trace` |
| P1-6 | 联调去硬编码第一步：`publish.go` 不再按字符串 `"order-svc"`/`"billing-svc"` 取产物，改为遍历 DAG 的 runtime 边调用现有检查（检查本身在 P3 泛化） | `publish.go` 无仓库名字面量 |
| P1-7 | `harness step` 定性：冻结为 legacy，从 README 主线移除，加弃用说明；不再修改（P2 结束后删除，见 D3） | README 只描述多仓入口 |
| P1-8 | 测试改名：`TestM3_E1_…`/`TestM4_E2_…` 等实验编号改为描述行为的名字；实验数据从测试日志移到 `eval` | 测试名不含里程碑编号 |

### P2：内核重建（约 3–4 周）

目标：用纯状态机 + journal + 单写者 Coordinator 替换双路径编排；节点执行改走 `agent.Continuation`；验收管线化。

| ID | 任务 | 依赖 | 验收标准 |
| --- | --- | --- | --- |
| P2-1 | `internal/workflow`：State / Event / Effect / `Apply`；`CheckInvariants(State)` 实现 I1、I4（状态侧部分）、"未达标节点存在时 ChangeSet 不能进入 ready_to_merge" | — | **基于模型的随机测试**：随机生成合法事件序列（含过期 attempt 事件、乱序上游修订、MainAdvanced、发布失败），每步之后 `CheckInvariants` 为空；覆盖率 ≥ 90% |
| P2-2 | `internal/journal`：`FileJournal`（JSONL、每条记录带长度与 CRC、`fsync`、`flock` 单写者、torn-tail 截断恢复） | — | 测试：写到一半被截断的尾部被丢弃；第二个进程打开同一 journal 失败 |
| P2-3 | `internal/coordinator`：fold → 调度（依赖就绪即派发，信号量控制并发，**无波次屏障**）→ 执行 Effect → 追加事件；重启后重新下发未完成 Effect | P2-1, P2-2 | 测试：脚本化模型下 4 仓 ChangeSet 端到端完成；在任意事件之后 kill 再 resume，最终状态与不中断时一致（逐事件注入） |
| P2-4 | `internal/noderun`：`agent.Loop{Checkpoint: …}` 把每个 `Continuation` 与工作区快照一起写成 `NodeCheckpointed`；恢复走 `Loop.Resume`；验收反馈作为 Continuation 的一部分持久化 | P2-3 | 测试：在 model_inflight / tool_inflight 各阶段 kill，恢复后消息序列与工作区一致；工具副作用按 v1 规则处理 |
| P2-5 | 预算接入 `internal/budget`：Target=repo、Run=attempt；恢复时在途预留转未知 | P2-4 | 测试：并发 3 节点 + 中途崩溃，账本"已知 + 在途 + 未知"始终 ≤ 上限 |
| P2-6 | contextmgr 事件化：压缩 checkpoint 写入 journal，恢复后投影与崩溃前一致；删除 contextmgr 自带的哈希链 | P2-4 | 测试：压缩发生后 kill/resume，发往模型的消息字节级一致 |
| P2-7 | `internal/gate`：从 `verifier` 拆出 purity / build / test(baseline-set) / frozen；`Result` 取代 `quality.Decide` 的证据体系；基础设施错误与判定失败区分 | P0-1, P0-7 | `verifier` 现有防作弊用例全部迁移且通过（os.Exit(0)、t.Skip、删测试、伪造 JSON、残留 go.work、本地 replace、保护路径） |
| P2-8 | `internal/sandbox`：`Session` 接口与 Docker 实现；验收各阶段共享一个容器；可信预热 GOCACHE 快照 | P2-7 | 对比测试：T01 Docker 端到端耗时降到现状（249s）的 50% 以下；隔离用例（写只读挂载、外网、凭证环境变量）全部仍被拦截 |
| P2-9 | `internal/release`：bump + 模块发布 + GOWORK=off 复验，以 `ReleaseStarted…Completed/Failed` 事件驱动，失败自动回到 `awaiting_review` | P2-3, P2-7 | 测试：发布中途失败后状态回滚；重启后从 journal 继续或重新开始发布 |
| P2-10 | `internal/delivery`：`Forge` + lease-on-ref 推送 + 幂等 PR；Draft 与 Ready 共用 Effect | P1-3, P1-4 | 测试：外部改动远端分支后推送被拒；PR 创建响应丢失后重试仍只有 1 个 PR |
| P2-11 | 人工出口：`review approve/reject`、`resolve-gap --retry/--fail/--external <ref>`、`cancel`（关闭 PR、清理分支、CAS GC） | P2-3 | 测试：needs_attention → approve → 可发布；blocked → resolve-gap → 重新 ready |
| P2-12 | 删除旧实现：`internal/orchestrator`、`internal/dist/store`、`internal/verifier`（已拆分部分）、`internal/quality`、`internal/stepresume`、`internal/trace`、`internal/runlimit` | P2-1…P2-11 | 依赖图中不再有上述包；`go test ./...` 全绿 |

**P2 迁移策略**：新内核在新包里实现，旧 `orchestrator` 保留到 P2-12 才删除。P2-3 完成后，用同一组脚本化模型分别跑新旧实现，对比最终节点状态与产物快照，作为行为等价的回归门禁（已知 bug 的差异需逐条登记）。

**MySQL 的去留**：P2 默认不保留 MySQL。如果确有跨机需求（见 D2），在 `journal` 下加 `MySQLJournal` 实现（单表 append-only + 以行锁实现单写者租约），状态机与 Coordinator 不变。

### P3：泛化与产品化（约 3 周）

| ID | 任务 | 验收标准 |
| --- | --- | --- |
| P3-1 | ChangeSet spec 文件（YAML/JSON）：repos（git URL / 本地路径 + ref、mode、instructions、frozen_tests、protected_paths）、topology、release 版本、预算、沙箱配置；`internal/changeset` 负责校验与物化 | `harness run --spec cs.yaml` 能在 4 仓靶场之外的一个新建 3 仓示例上跑通 |
| P3-2 | CLI：`run`、`resume`、`status`（节点状态、预算、最近反馈）、`review`、`cancel`、`analyze`、`eval` | `harness help` 列出全部子命令，均有集成测试 |
| P3-3 | `internal/contract`：服务描述 + 探针包 + 自动混跑矩阵；靶场的 order/billing 迁移为配置实例；删除 `VerifyOrderBillingIntegration` 与内嵌 Go 源码探针 | 原联调与混跑用例（含必填 `X-Tenant-ID` 拦截）以配置方式通过；新增第二对服务的示例无需改 Go 代码 |
| P3-4 | 迁移指南输入：External 节点可附带人写的迁移说明（或从上游 PR 描述提取），与签名 diff 一起注入系统前缀 | 有迁移说明时，T01/T10 的平均模型调用数下降（eval 中报告） |
| P3-5 | 调用点刷新：每个 attempt 开始时基于当前工作区重算下游引用 | 测试：Agent 已修改的调用点不再出现在下一轮注入列表中 |
| P3-6 | 上下文压缩改为模型生成的结构化 checkpoint（目标、已改文件、已知失败、下一步），保留规则摘要作为降级方案；窗口与水位按模型配置 | eval 报告 E5 使用真实模型与真实窗口 |
| P3-7 | GitHub Forge 实现（可选，看 D4） | 对测试仓库完成 draft → ready 全流程 |

### P4：评测重做（可与 P3 并行，约 1 周）

| ID | 任务 | 验收标准 |
| --- | --- | --- |
| P4-1 | 对照组重新设计：单 Agent 组拥有**相同的总调用/token 预算**、**相同的 Gate 反馈循环**、**相同的 release 流水线**（对其产出同样执行 bump + GOWORK=off）；冻结测试反馈策略两组一致 | eval 代码中两组共用同一个 `release` 与 `gate` 调用 |
| P4-2 | 指标：GOWORK 通过率、release 后 GOWORK=off 通过率、冻结测试通过率、契约检查通过率、误拦率、token、调用数、墙钟时间；每项附 95% 置信区间 | 报告自动生成 |
| P4-3 | 样本：10 任务 × 3 次，Docker 后端；`Local` 结果不进入报告 | `EVAL_REPORT.md` 全部数字由一条命令复现 |
| P4-4 | E2 改用真实模型；同时报告 `NeedsAttention` 的精度与召回（把可变参数等兼容变更算作假阳性来源） | 报告包含精度 |

---

## 3. 删除与保留清单

| 包 | 处理 | 阶段 | 说明 |
| --- | --- | --- | --- |
| `internal/dist/worker` | 删除 | P1 | 无生产引用 |
| `internal/dist/cas` | 删除 | P1 | 仅被 `dist/worker` 使用 |
| `internal/dist/verify` | 拆分后删除 | P1 | Mock PR 迁入 `delivery/deliverytest` |
| `internal/dist/store` | v1 部分 P1 删除，其余 P2 删除 | P1/P2 | 由 `journal` 取代 |
| `internal/orchestrator` | 拆分后删除 | P2 | → workflow / coordinator / noderun / release / delivery |
| `internal/verifier` | 拆分后删除 | P2/P3 | → gate / contract / release |
| `internal/quality` | 缩减并入 gate | P2 | |
| `internal/stepresume` | 删除 | P2 末 | 其 Continuation 绑定思路由 noderun 继承 |
| `internal/trace` | 删除或降级为可选 hook | P1/P2 | |
| `internal/runlimit` | 并入 noderun | P2 | |
| `internal/task` | 并入 repotools | P2 | |
| `internal/writer` | 保留 | — | journal 单写者锁 |
| `internal/budget` | 保留，接入 noderun | P2 | v1 中最严谨的部分 |
| `internal/agent` | 保留，去 legacy / trace | P1 | Continuation 是 P2 的基石 |
| `internal/multirepo/graph` | 保留，改名 `internal/graph` | P2 | |
| `internal/cas` | 保留，唯一 CAS | — | |
| `internal/contextmgr` | 保留，事件化 | P2 | |
| `internal/execution` | 演进为 `internal/sandbox` | P2 | |
| `internal/repotools` | 保留 | — | |
| `internal/deepseek` | 保留；补一个 Claude 客户端便于对照（可选） | — | |
| `scenarios/multirepo` | 保留，topology 迁移到新格式 | P3 | |

粗略估算：删除约 1.5–2 万行（含测试），新增约 6–8 千行。

---

## 4. 需要先拍板的决策

| 编号 | 决策 | 推荐 | 理由 |
| --- | --- | --- | --- |
| D1 | P0 做全量还是精简 | 精简（P0-1/2/3/6/7/10/11），其余由 P2 直接满足 | P0-4/5/8/9 修的代码会在 P2 整体替换 |
| D2 | 是否保留 MySQL / 跨机能力 | 不保留；需要时以 `MySQLJournal` 形式补回 | 目标规模下单 Coordinator 足够；跨机需要的是共享 CAS 与 journal，而不是 Worker 抢锁 |
| D3 | `harness step` 单仓模式 | P2 末删除，单仓场景用"只有一个节点的 ChangeSet"表达 | 避免两套运行时长期并存 |
| D4 | 是否在 P3 接入真实 Forge（GitHub） | 先只做本地 bare repo + Mock，接口定好；有真实试点仓库时再做 | 没有真实用户时做 Forge 价值低 |
| D5 | nonce 验签去留 | 保留，修正表述并明确威胁模型；P3 的进程外契约检查作为强对抗兜底 | 成本已付，删除收益小 |
| D6 | 模型供应商 | 保留 DeepSeek，增加第二个供应商用于评测对照 | 单一模型的评测结论外推性差 |

---

## 5. 风险与应对

| 风险 | 影响 | 应对 |
| --- | --- | --- |
| P2 重写期间丢失现有已验证行为 | 回归 | P2-3 起用同一组脚本化模型跑新旧实现做差分；防作弊与隔离用例先迁移再删旧代码 |
| 事件模型设计不当，后期频繁加字段 | journal 兼容性 | 事件带 `version`；`Apply` 对未知版本报错而非忽略；P2-1 用随机模型测试尽早暴露缺失事件 |
| 长寿容器引入跨阶段污染 | 验收可信度 | 生成与验收严格不同容器；验收容器每次新建；GOCACHE 只从可信基线快照初始化 |
| 删除 MySQL 后被质疑"不再分布式" | 对外叙事 | 在 SPEC 中写明规模假设与跨机扩展路径（共享 CAS + `MySQLJournal`），以可靠性测试（逐事件崩溃注入）证明恢复正确性 |
| 评测重做后优势缩小 | 对外叙事 | 这是重做评测的目的；报告真实的收益来源（上下文切分、契约注入、Gate 反馈） |

---

## 6. 完成定义

- 一个从未见过的 3 仓以上 Go 微服务组，只写 spec 与 topology（不改 Go 代码），即可运行 `harness run`，完成 草稿 → 人工 review → release → ready_to_merge。
- 在任意事件边界 kill 进程后 `harness resume`，最终结果与不中断一致（自动化测试覆盖每一种事件）。
- 无 MySQL、无 Docker 的机器上 `go test ./...` 全绿；Docker 用例在 CI 中单独运行。
- `EVAL_REPORT.md` 的每个数字都可由一条命令复现，对照组预算与流水线对等，附置信区间。
- SPEC 与代码一致：SPEC 中每条不变量都对应 `workflow.CheckInvariants` 中的一条检查或一个具名测试。
