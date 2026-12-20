# SPEC：多仓库 Go 微服务改造运行时

> 本文档与当前代码库实现 1:1 对齐，阐述面向多仓库 Go 微服务破坏性改造的单写者事件溯源运行时架构、核心协议、威胁模型、启发式边界与不变量。

---

## 1. 背景与目标

### 1.1 要解决的问题
在多仓库 Go 微服务项目中，公共契约（IDL / 共享类型）、基础 SDK 或核心服务 HTTP/RPC 接口发生不兼容升级时，改动沿编译依赖与服务调用链波及多个下游仓库。直接使用单仓或无约束 Agent 会遇到 4 类本质问题：
1. **上下文规模退化与跨仓信息缺失**：当多仓代码体量超出单个上下文窗口时，单会话 Agent 需反复压缩并丢失早期仓库细节；仅解析 `go.mod` 也无法发现服务间 HTTP/RPC 契约变更。
2. **完成判定不可信与防作弊缺口**：不能轻信 Agent 自报完成，必须由独立沙箱执行构建、测试、隐藏验收测试与跨服务黑盒联调；同时需防止隐藏测试源码或断言细节回喂给 Agent 导致过拟合。
3. **联调态与交付态脱节**：在 `GOWORK` 叠加态下通过不等于真实 CI（`GOWORK=off`）通过，必须完成预测性上游模块版本校验、下游 `go.mod` 升级、`GOWORK=off` 复验以及明确的合入/打 tag 顺序约束。
4. **长流程中断、上游二次修订与治理出口**：分钟级多仓改造需要步级持久化恢复、上界 Token 预算约束、上游二次修订后的“先重跑、再分流”增量协议、可审计的人工审核/滚动兼容放行出口，以及与状态强一致的外部 PR 交付对账。

### 1.2 架构定位与明确边界
在多仓改造的典型规模下（数个至数十个仓库、数十次模型调用、分钟级执行），瓶颈在模型调用与编译测试，而非高并发多机任务队列。因此系统采用**单进程单写者 Coordinator + 事件溯源日志（`FileJournal`）+ 结构化 goroutine 并发调度**，消灭了内存模式与外部数据库双路径状态分叉：

- **核心价值边界**：
  - 在小仓库、全部代码可轻松装入单个上下文窗口且 KV 前缀缓存命中率 >95% 的场景下，单 Agent 会话在按缓存折算的 USD 费用上可与多仓编排持平甚至更低；
  - 本运行时的核心工程价值体现在三条：（1）**大仓库超出单上下文窗口时**按仓隔离避免压缩退化；（2）**DAG 并行调度**带来的墙钟延迟收益；（3）**确定性治理与可靠性**（fail-closed 门禁、期望状态 PR 对账、预测性 `GOWORK=off` 校验、步级断点恢复与可审计人工出口）。
- **范围内**：Go 多仓库编译边 + 运行边 DAG、静态 API/常量值 Diff 与实时调用点刷新、纯函数工作流状态机与 CRC32 帧 `FileJournal`、基于 `agent.Loop{Checkpoint}`/`Continuation` 的步级恢复、`internal/budget` 上界 Token 预留、长寿 Docker 沙箱 `Session` 与只读 `GoCacheSeedDir` 预热、插件化 `Gate` 管线、由 `topology.json` + 外部黑盒探针驱动的通用混跑矩阵、事务化预测性发布、期望状态 `Forge` 对账（含真实 GitHub REST+GraphQL 适配）与完整 CLI。
- **非目标与部署边界**：
  - 当前 `FileJournal` + 本地 `internal/cas` 面向**单机持久化恢复**（由 `flock` 排他锁保证单写者），不内置 MySQL 或分布式共识；若未来需跨机故障转移，可在保留 `workflow.Journal` 与 `cas.BlobStore` 接口的前提下接入共享对象存储或外部持久工作流引擎（如 Temporal）。
  - 聚焦 Go 多仓库，不做跨语言通用重构与 Web UI。

---

## 2. 系统架构

```text
输入：changeset.json（本地目录 / Git Ref / 人工迁移指南 / 保护路径 / 冻结测试 / 服务拓扑与探针 / Forge 配置）
        │
        ▼
┌──────────────────────────────────────────────────────────────────────┐
│  Coordinator (internal/runtime) — 单写者事件循环，结构化 goroutine 调度│
│  ├─ State = workflow.Fold(workflow.Apply, FileJournal)               │
│  │    · 纯函数 Apply(State, Event) -> (State', []Effect, error)      │
│  │    · 期望状态交付对账: DesiredDelivery(State) vs ObservedDelivery │
│  │    · FileJournal: flock 锁 + CRC32 + fsync 失败标废 + torn-tail   │
│  ├─ 静态影响分析 (runtime/impact.go + internal/graph):               │
│  │    · 用实际活跃 CAS 产物建图，提取失败 fail-closed 转 needs_attention│
│  ├─ 预测性发版验证 (runtime/release.go):                             │
│  │    · 优先解析真实 git tag（可选 --strict-baseline-tags 严格阻断）  │
│  │    · 改过代码的模块强制严格升版；External 未变版本按 semver 确定排序│
│  │    · 剥离合成 go.sum；PR 描述写入合入/打 tag 顺序与部署顺序       │
│  │    · 滚动兼容覆盖改为可审计 RollingOverrideApproval 写入日志       │
│  ├─ 解耦交付对账器 (runtime/delivery.go + internal/delivery):        │
│  │    · 按 PlanDeliveryReconciliation 对账；瞬时失败写退避不中止调度 │
│  │    · 推送前比对远端 tree 与父提交实现幂等                          │
│  ├─ 预算账本 (internal/budget): 懒加载激活，上界 Token 预留与跨代恢复 │
│  └─ NodeRunner (runtime/runner.go):                                  │
│       · 挂载完整传递编译闭包；agent.Loop{Checkpoint} + Continuation  │
│       · 两轮间崩溃跳过 LLM 保留门禁反馈；ErrModelTransport 退避重试   │
└──────────────────────────────┬───────────────────────────────────────┘
                               │ 独立验收与预测性发布
                               ▼
┌──────────────────────────────────────────────────────────────────────┐
│  插件化 Gate 管线 (internal/gate) + Docker 隔离 (internal/execution)  │
│  · 基线一次性预热只读 GoCacheSeedDir；每次验收容器复制到私有 tmpfs     │
│  · PurityGate: 拒绝残留 go.work / 本地 replace / 篡改受保护路径       │
│  · GoTestGate: 合并 go test -vet=all -json + fail-closed 基线通过集   │
│  · FrozenTestGate: 独立容器注入隐藏测试 + 随机 Nonce + 脱敏回喂       │
│  · ContractGate: 按 topology.json 拉起双服务进程与外部黑盒探针混跑    │
│  · PredictiveRelease: 离线 GOMODCACHE → 升 go.mod → GOWORK=off 复验  │
└──────────────────────────────┬───────────────────────────────────────┘
                               │ 外部交付
                               ▼
┌──────────────────────────────────────────────────────────────────────┐
│  Forge 接口 (internal/delivery)                                      │
│  · GitHubForge (github.go): stdlib REST + GraphQL (draft/ready/close)│
│  · LocalBareForge (forge.go): 本地 bare 仓，生产路径零 mock 依赖     │
│  · 以 baseCommit 建分支，--force-with-lease=<ref>:<expectedOldSHA>   │
└──────────────────────────────────────────────────────────────────────┘
```

---

## 3. 核心协议与关键设计

### 3.1 单一真相源状态机与期望状态交付对账（`internal/workflow` + `internal/runtime/delivery.go`）
- **唯一状态机**：所有节点转换（含 `External` 穿透传播、`AgentManaged` 变更传播、运行中上游漂移检测、Attempt 围栏、人工 `Approve`/`Reject`/`ResolveGap`、`MainAdvanced` 先重验回退、事务化发布回滚）全部经由纯函数 `Apply(State, Event)`，并通过 2,000+ 步随机状态机模型测试验证不变量与重放一致。
- **传递闭包一致（I1）**：`NodeState.TransitiveDeps` 记录完整传递依赖闭包，`PinnedUpstreams`、漂移检测与 `NodeRunner` 的 `GOWORK` 叠加挂载均覆盖传递编译闭包；传播链穿透中间 `External` 节点。
- **水平触发期望状态对账（替代命令队列）**：
  - 系统不再维护易与状态脱节的命令式 `Outbox` 队列，而是通过纯函数 `workflow.DesiredDelivery(State, repoID)` 直接从当前工作流状态推导目标外部状态：
    - `ChangeSetCanceled` → `closed`（关闭已建 PR 并删除远端分支；未建 PR 则无动作）；
    - `StatusReadyToMerge` → `ready`（推送当前 `ActiveArtifactID` 并标记 PR Ready）；
    - `StatusVerified` → `draft`（推送当前 `ActiveArtifactID` 并创建/更新 Draft PR）；
    - 其他失效/回退态（`stale` / `reverify_required` / `needs_attention` / `failed` / `blocked`）→ 若远端已存在 `ready` PR 则降级回 `draft`，绝不为失效节点推送新的 `ready` 或 `draft` PR。
  - `NodeState.ObservedDelivery` 持久化远端已确认的相位、PR 标识、分支、SHA、产物 ID 与失败退避状态；`Apply` 对 `EventDeliveryRecorded` 强制状态门卫（已取消 ChangeSet 拒绝 `draft`/`ready`，非 `ready_to_merge` 拒绝 `ready`），配合不变量 **I6** 从结构上消灭“上游失效后仍推 ready PR”与“取消后仍推 draft PR”两类缺陷。
- **结构化并发与调度-交付解耦（`internal/runtime/coordinator.go`）**：
  - `Coordinator.Run` 使用 `atomic.Bool` 阻止同进程重入，并以派生 `runCtx` + `sync.WaitGroup` + `defer cancelRun(); wg.Wait()` 保证任何提前返回路径都会取消并等待全部子 goroutine 退出，杜绝孤儿 worker 泄漏。
  - 调度期间交付对账采用 best-effort 模式：单个仓库的 Forge 推送瞬时失败会持久化 `EventDeliveryFailed` 与指数退避窗口，不会中止其余节点的 DAG 调度；待 Forge 恢复后通过 `SyncDelivery` / `harness sync-delivery` 收敛。
- **日志 `fsync` 故障防护**：`FileJournal.Append` 在写盘或 `fsync` 失败时截断回写前偏移并永久标废当前 writer（`ErrJournalPoisoned`），杜绝复用 `seq` 损坏日志。

### 3.2 真实 GitHub Forge 与生产路径去 Mock 化（`internal/delivery/github.go`）
- `GitHubForge` 仅使用 Go 标准库 `net/http` + `git` 实现 `delivery.Forge`：
  - 支持 `APIBaseURL` / `GraphQLURL`（兼容 GitHub.com 与 GitHub Enterprise）及环境变量读取 Token（所有错误日志对 Token 自动脱敏）；
  - `PushBranch` 推送前比对远端分支 tree 与父提交实现崩溃后幂等，并以 `--force-with-lease=<ref>:<expectedOldSHA>` 做远端 Ref CAS；
  - 通过 GitHub REST 创建/更新/关闭 PR 与删除分支，通过 GraphQL `convertPullRequestToDraft` / `markPullRequestReadyForReview` 执行真实 PR 状态升降级。
- `internal/delivery/deliverytest` 已彻底移出所有生产代码包，仅用于单元测试。

### 3.3 步级恢复、退避重试与预算守恒（`internal/runtime/runner.go` + `internal/budget`）
- **轮内与两轮间断点恢复**：`NodeRunner` 通过 `agent.Loop{Checkpoint}` 原子持久化工作区 CAS、`Continuation` 与压缩检查点。轮内崩溃通过 `ResolveModelInterruption` / `ResolveToolInterruption` 续跑；两轮之间崩溃（`PhaseDone`）若门禁未跑则只重跑门禁（不重跑 LLM），若门禁已失败则直接带 `LastGate.Feedback` 进入下一轮；`Blocked`/`Failed` 后重试保留上次 `LastCheckpoint` 工作区。
- **受预算保护的传输重试**：`retryingTransportModel` 仅对瞬时 `agent.ErrModelTransport` 执行最多 2 次指数退避重试，且每次重试均受 `budget.Ledger` 上界预留约束；`budget.Ledger` 为懒加载，仅在真正执行模型调用时激活代次。

### 3.4 预测性发版验证与可审计兼容覆盖（`internal/runtime/release.go` + `internal/gate/contract.go`）
- **如实区分“预测性编译验证”与“真实发版”**：
  - `VerifyPredictiveRelease` 从各仓 `go.mod` 解析真实基线依赖版本（零 `"v0.1.0"` 硬编码），优先通过 `git rev-parse refs/tags/<ver>` + `git archive` 提取真实历史 tag 代码树；若仓库缺少该 tag，启用 `--strict-baseline-tags` 时直接 fail-closed 拒发，未启用时显式记录 `unverified_head_fallback` 并在 PR 描述中向审阅者明示，不再静默用 HEAD 冒充历史版本。
  - **严格升版校验**：对代码发生变更的模块，强制 `targetVer > currentVer`（禁止同版本号重发改过的代码），并遵守主版本路径规则；未发生变更的 `External` 模块按 `semver.Sort` 确定性选取版本，消除 map 随机遍历不确定性。
  - **合成 `go.sum` 剥离与合入顺序交付**：离线 `GOMODCACHE` 复验 `GOWORK=off` 通过后，交付产物会剥离本地合成 `go.sum` 条目；PR 描述自动写入拓扑**上游合入与打 tag 前置顺序**、基线解析模式、部署顺序与兼容覆盖审计信息。
- **可审计滚动兼容覆盖**：空 `ProbeDir` 直接 fail-closed 报错；每条运行边按 `CompatibilityPolicy`（`strict` / `forward_only` / `breaking_coordinated`）评估 `new→new`、`new→old`、`old→new` 矩阵。人工放行不再是匿名布尔开关，而是必须提供 `RollingOverrideApproval{ApprovedBy, Reason, AllowedEdges}`，并完整持久化 `CompatibilityStatus`（`all_compatible` vs `approved_with_override`）、`RolloutOrder` 与 `Overrides` 至 `EventReleaseCompleted` 事件日志及 PR 描述。

### 3.5 Fail-Closed 静态影响分析与显式启发式边界（`internal/runtime/impact.go`）
- 仅在存在已验证下游时执行影响分析，且使用各仓**实际活跃 CAS 产物**构造类型检查图；若 `ExtractModuleAPI` 或 `AnalyzeReferences` 失败，一律 fail-closed 标记 `HasSemanticRisk=true` 转 `needs_attention` 交人工审核。
- **显式启发式盲区声明**：静态导出符号/常量值交集分析仅作为“风险提示”而非行为等价性形式化证明，已知存在两类固有盲区：
  1. **中间层透传/封装**：若间接下游仅调用中间库而不直接引用上游变更符号，静态直接符号交集可能为空；
  2. **纯函数体行为变更**：导出函数签名与常量值均未改变、仅内部运行时逻辑变化时，静态 API Diff 无法识别，需依赖单元测试、冻结验收测试与跨服务黑盒契约测试兜底。

### 3.6 上游修订“先重跑、再分流”与人工出口
- 无论是 `External` 上游通过 `IngestUpstreamRevision` 推进，还是 `AgentManaged` 上游修改后产出新产物，受影响的已验证下游统一转入 `reverify_required` 并持久化 `PendingImpact`。
- 调度器先以 **0 次 LLM** 运行独立 Gate 管线：
  - **失败** → 转 `stale`，进入 Agent 增量修复（每轮前针对当前工作区重算调用点）；
  - **通过且无静态符号交集** → 直接更新绑定恢复 `verified`（0 次 LLM）；
  - **通过但存在静态符号/常量值交集** → 转 `needs_attention` 等待人工 `harness review --approve` 或 `--reject`。
- Agent 发现上游缺口调用 `report_upstream_gap` 进入 `blocked`，由人工执行 `harness review --resolve-gap` 解除阻塞。

### 3.7 沙箱性能与安全边界（`internal/execution` + `internal/gate`）
- **性能与防投毒兼得**：
  - ChangeSet 初始化时以可信基线一次性预热 `GoCacheSeedDir`；
  - 每次独立验收在 `--network=none --read-only --cap-drop=ALL --user=65534:65534` 容器中以**只读**方式挂载 `GoCacheSeedDir` 至 `/var/cache/go-seed`，启动命令前复制到容器私有 tmpfs `/tmp/go-cache`：既避免冷编译标准库（单仓 Docker 全套门禁由 ~37s 降至 ~4s），又杜绝候选代码污染宿主机种子缓存；
  - `GoTestGate`（合并 `go test -vet=all -json`）与 `FrozenTestGate` 在**两个独立容器**中运行，候选测试无法污染冻结测试的编译缓存；
  - Agent 修复循环内通过长寿 `execution.Session`（`docker exec`）复用 `/tmp/go-cache`，单次 `go_check` 约 130ms。
- **防作弊与威胁模型声明**：
  - `GoTestGate` 强制 fail-closed 基线通过集合核对，拦截删测试、`t.Skip` 以及 `TestMain`/`init()` `os.Exit(0)` 提前退出；
  - `FrozenTestGate` 默认采用 `FrozenFeedbackNames` 脱敏模式（仅向 Agent 报告失败测试名，隐藏冻结测试路径与断言细节，防止过拟合），并结合每轮随机 128-bit Nonce AST 注入拦截 `test2json` 伪造标准输出。**明确威胁模型**：包内 Nonce 针对 LLM reward hacking（非主动读盘攻击）；针对主动恶意代码的强对抗隔离由进程外黑盒 `ContractGate` 探针针对已编译服务二进制执行契约检查提供。

---

## 4. 可检验不变量

由 `workflow.CheckInvariants(State)` 在每次状态提交前与随机模型测试（2,000+ 随机转移）中持续校验：
- **I1（传递依赖与绑定一致）**：任何 `verified` 或 `ready_to_merge` 节点的 `PinnedUpstreams[dep]` 必须严格等于其完整传递依赖闭包内各依赖节点当前的 `ActiveArtifactID`，且所有依赖必须处于 `verified` / `ready_to_merge`。
- **I2（发布原子性）**：当 `Release == nil || !Release.InFlight` 时，不存在任何节点停留在 `releasing` 状态；发布失败必完整回滚状态、产物与上游绑定。
- **I3（产物与尝试单调）**：任何 `verified` / `ready_to_merge` 节点必有非空 `ActiveArtifactID`，且 `AgentManaged` 节点 `Attempt > 0`。
- **I4（可合并完整性）**：任何 `ready_to_merge` 节点必已通过 `GOWORK=off` 预测性发布校验且无未解决风险或阻塞依赖。
- **I5（终态一致）**：`ChangeSet.Status == completed` 当且仅当全部 `AgentManaged` 节点均处于 `ready_to_merge`。
- **I6（期望状态交付一致）**：对任意节点，若 `ChangeSet.Status == canceled`，`PlanDeliveryReconciliation(State)` 绝不可产出 `push_draft` 或 `push_ready` 动作；若 `node.Status != ready_to_merge`，绝不可产出 `push_ready` 动作；若存在已确认 `ObservedDelivery.Phase == ready` 但节点已离开 `ready_to_merge`，对账计划必产出 `demote_draft`（或取消态下的 `close_pr`）。
- **I7（预算与隔离）**：启用 `budget.Ledger` 时 `Known + Reserved + Unknown <= Limit` 跨崩溃守恒；验收禁止直接挂载可写 `GOCACHE`。
