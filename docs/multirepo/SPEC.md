# SPEC：多仓库 Go 微服务改造运行时

> 本文档与当前代码库实现 1:1 对齐，阐述面向多仓库 Go 微服务破坏性改造的单写者事件溯源运行时架构、核心协议、威胁模型与不变量。

---

## 1. 背景与目标

### 1.1 要解决的问题
在多仓库 Go 微服务项目中，公共契约（IDL / 共享类型）、基础 SDK 或核心服务 HTTP/RPC 接口发生不兼容升级时，改动沿编译依赖与服务调用链波及多个下游仓库。直接使用单仓或无约束 Agent 会遇到 4 类本质问题：
1. **上下文爆炸与跨仓信息缺失**：单个 Agent 同时修改多个仓库容易溢窗、漏改；仅解析 `go.mod` 无法发现服务间 HTTP/RPC 契约变更。
2. **完成判定不可信与防作弊缺口**：不能轻信 Agent 自报完成，必须由独立沙箱执行构建、测试、隐藏验收测试与跨服务黑盒联调；同时需防止隐藏测试源码或断言细节回喂给 Agent 导致过拟合。
3. **联调态与交付态脱节**：在 `GOWORK` 叠加态下通过不等于真实 CI（`GOWORK=off`）通过，必须完成上游模块版本发布、下游 `go.mod`/`go.sum` 升级与 `GOWORK=off` 复验。
4. **长流程中断与上游二次修订**：分钟级多仓改造需要步级持久化恢复、上界 Token 预算约束、上游二次修订后的“先重跑、再分流”增量协议以及明确的人工审核出口。

### 1.2 架构定位与明确边界
在多仓改造的典型规模下（数个至数十个仓库、数十次模型调用、分钟级执行），瓶颈在模型调用与编译测试，而非高并发多机任务队列。因此系统采用**单进程单写者 Coordinator + 事件溯源日志（`FileJournal`）+ goroutine 无波次并发调度**，消灭了内存模式与外部数据库双路径状态分叉：

- **范围内**：Go 多仓库编译边 + 运行边 DAG、静态 API/常量值 Diff 与实时调用点刷新、纯函数工作流状态机与 CRC32 帧 `FileJournal`、基于 `agent.Loop{Checkpoint}`/`Continuation` 的步级恢复、`internal/budget` 上界 Token 预留、长寿 Docker 沙箱 `Session` 与只读 `GoCacheSeedDir` 预热、插件化 `Gate` 管线、由 `topology.json` + 外部黑盒探针驱动的通用混跑矩阵、事务化 `GOWORK=off` 发布、`Forge` 远端 Ref CAS 交付与完整 CLI。
- **非目标与部署边界**：
  - 当前 `FileJournal` + 本地 `internal/cas` 面向**单机持久化恢复**（由 `flock` 排他锁保证单写者），不内置 MySQL 或分布式共识；若未来需跨机故障转移，可在保留 `workflow.Journal` 与 `cas.BlobStore` 接口的前提下接入共享对象存储或外部持久工作流引擎（如 Temporal）。
  - 聚焦 Go 多仓库，不做跨语言通用重构与 Web UI。

---

## 2. 系统架构

```text
输入：changeset.json（本地目录 / Git Ref / 人工迁移指南 / 保护路径 / 冻结测试 / 服务拓扑与探针）
        │
        ▼
┌──────────────────────────────────────────────────────────────────────┐
│  Coordinator (internal/runtime) — 单写者事件循环，无波次屏障并发调度   │
│  ├─ State = workflow.Fold(workflow.Apply, FileJournal)               │
│  │    · 纯函数 Apply(State, Event) -> (State', []Effect, error)      │
│  │    · 持久化 Outbox (State.Outbox): deliver_draft/ready/demote/close│
│  │    · FileJournal: flock 锁 + CRC32 + fsync 失败标废 + torn-tail   │
│  ├─ 静态影响分析 (runtime/impact.go + internal/graph):               │
│  │    · 用实际活跃 CAS 产物建图，提取失败 fail-closed 转 needs_attention│
│  ├─ 预测性发版验证 (runtime/release.go):                             │
│  │    · 读取各仓真实 go.mod 基线版本，按模块校验 SemVer，             │
│  │      剥离合成 go.sum 后交付；强制执行混跑 CompatibilityPolicy      │
│  ├─ 交付对账器 (runtime/delivery.go + internal/delivery):            │
│  │    · 启动与事件提交后自动对账 Outbox；推送前比对远端 tree 保幂等   │
│  ├─ 预算账本 (internal/budget): 懒加载激活，上界 Token 预留与跨代恢复 │
│  └─ NodeRunner (runtime/runner.go):                                  │
│       · 挂载完整传递编译闭包；agent.Loop{Checkpoint} + Continuation  │
│       · 两轮间崩溃跳过 LLM 保留门禁反馈；ErrModelTransport 退避重试   │
└──────────────────────────────┬───────────────────────────────────────┘
                               │ 独立验收与发布
                               ▼
┌──────────────────────────────────────────────────────────────────────┐
│  插件化 Gate 管线 (internal/gate) + Docker 隔离 (internal/execution)  │
│  · 基线一次性预热只读 GoCacheSeedDir；每次验收容器复制到私有 tmpfs     │
│  · PurityGate: 拒绝残留 go.work / 本地 replace / 篡改受保护路径       │
│  · GoTestGate: 合并 go test -vet=all -json + fail-closed 基线通过集   │
│  · FrozenTestGate: 独立容器注入隐藏测试 + 随机 Nonce + 脱敏回喂       │
│  · ContractGate: 按 topology.json 拉起双服务进程与外部黑盒探针混跑    │
│  · Release: 发布本地 GOMODCACHE → 升 go.mod/go.sum → GOWORK=off 复验  │
└──────────────────────────────┬───────────────────────────────────────┘
                               │ 外部交付
                               ▼
┌──────────────────────────────────────────────────────────────────────┐
│  Forge 接口 (internal/delivery)                                      │
│  · 以 baseCommit 建分支，按 --force-with-lease=<ref>:<expectedOldSHA> │
│    在远端 Git Ref 上做 CAS 原子推送；幂等创建 Draft / Ready PR        │
└──────────────────────────────────────────────────────────────────────┘
```

---

## 3. 核心协议与关键设计

### 3.1 单一真相源状态机与持久化 Outbox（`internal/workflow` + `internal/runtime/delivery.go`）
- **唯一状态机**：所有节点转换（含 `External` 穿透传播、`AgentManaged` 变更传播、运行中上游漂移检测、Attempt 围栏、人工 `Approve`/`Reject`/`ResolveGap`、`MainAdvanced` 先重验回退、事务化发布回滚）全部经由纯函数 `Apply(State, Event)`。
- **传递闭包一致（I1）**：`NodeState.TransitiveDeps` 记录完整传递依赖闭包，`PinnedUpstreams`、漂移检测与 `NodeRunner` 的 `GOWORK` 叠加挂载均覆盖传递编译闭包；传播链穿透中间 `External` 节点。
- **持久化 Outbox 与幂等交付**：所有外部副作用（`deliver_draft`、`deliver_ready`、`demote_draft`、`close_pr`）由 `Apply` 原子写入 `State.Outbox` 落盘，无内存队列丢任务窗口。`SyncDelivery` 在每次启动、节点完成、审核/主干推进/取消与发布后自动对账；`LocalBareForge.PushBranch` 推送前比对远端分支 tree 与父提交，实现崩溃后重试幂等；状态回退自动将已推 Ready PR 降级回 Draft，`Cancel` 自动关闭 PR 并删除分支。
- **日志 `fsync` 故障防护**：`FileJournal.Append` 在写盘或 `fsync` 失败时截断回写前偏移并永久标废当前 writer（`ErrJournalPoisoned`），杜绝复用 `seq` 损坏日志。

### 3.2 步级恢复、退避重试与预算守恒（`internal/runtime/runner.go` + `internal/budget`）
- **轮内与两轮间断点恢复**：`NodeRunner` 通过 `agent.Loop{Checkpoint}` 原子持久化工作区 CAS、`Continuation` 与压缩检查点。轮内崩溃通过 `ResolveModelInterruption` / `ResolveToolInterruption` 续跑；两轮之间崩溃（`PhaseDone`）若门禁未跑则只重跑门禁（不重跑 LLM），若门禁已失败则直接带 `LastGate.Feedback` 进入下一轮；`Blocked`/`Failed` 后重试保留上次 `LastCheckpoint` 工作区。
- **受预算保护的传输重试**：`retryingTransportModel` 仅对瞬时 `agent.ErrModelTransport` 执行最多 2 次指数退避重试，且每次重试均受 `budget.Ledger` 上界预留约束；`budget.Ledger` 改为懒加载，仅在真正执行模型调用时激活代次。

### 3.3 预测性发版验证与显式混跑兼容策略（`internal/runtime/release.go` + `internal/gate/contract.go`）
- **如实区分“预测性编译验证”与“真实发版”**：`VerifyPredictiveRelease` 从各仓 `go.mod` 解析真实基线依赖版本（零 `"v0.1.0"` 硬编码），按每仓 `PublishedTag` / `TargetVersion` 校验 SemVer 单调性与主版本路径规则；在临时离线 `GOMODCACHE` 完成 `GOWORK=off` 复验后，交付产物会**剥离本地合成的 `go.sum` 哈希**，避免提交与未来真实上游 tag 不一致的伪造校验和。
- **显式混跑兼容策略**：空 `ProbeDir` 直接配置校验报错（fail-closed）；每条运行边按 `CompatibilityPolicy`（`strict` / `forward_only` / `breaking_coordinated`）评估 `new→new`、`new→old`、`old→new` 矩阵，滚动升级不兼容时阻断发布或要求显式人工确认，绝不静默通过。

### 3.4 Fail-Closed 静态影响分析（`internal/runtime/impact.go`）
- 仅在存在已验证下游时执行影响分析，且使用各仓**实际活跃 CAS 产物**构造类型检查图；若 `ExtractModuleAPI` 或 `AnalyzeReferences` 失败，一律 fail-closed 标记 `HasSemanticRisk=true` 转 `needs_attention` 交人工审核，绝不静默放行。

### 3.3 上游修订“先重跑、再分流”与人工出口
- 无论是 `External` 上游通过 `IngestUpstreamRevision` 推进，还是 `AgentManaged` 上游修改后产出新产物，受影响的已验证下游统一转入 `reverify_required` 并持久化 `PendingImpact`。
- 调度器先以 **0 次 LLM** 运行独立 Gate 管线：
  - **失败** → 转 `stale`，进入 Agent 增量修复（每轮前针对当前工作区重算调用点）；
  - **通过且无静态符号交集** → 直接更新绑定恢复 `verified`（0 次 LLM）；
  - **通过但存在静态符号/常量值交集** → 转 `needs_attention` 等待人工 `harness review --approve` 或 `--reject`。
- Agent 发现上游缺口调用 `report_upstream_gap` 进入 `blocked`，由人工执行 `harness review --resolve-gap` 解除阻塞。

### 3.4 沙箱性能与安全边界（`internal/execution` + `internal/gate`）
- **性能与防投毒兼得**：
  - ChangeSet 初始化时以可信基线一次性预热 `GoCacheSeedDir`；
  - 每次独立验收在 `--network=none --read-only --cap-drop=ALL --user=65534:65534` 容器中以**只读**方式挂载 `GoCacheSeedDir` 至 `/var/cache/go-seed`，启动命令前复制到容器私有 tmpfs `/tmp/go-cache`：既避免冷编译标准库（单仓 Docker 全套门禁由 ~37s 降至 ~4s），又杜绝候选代码污染宿主机种子缓存；
  - `GoTestGate`（合并 `go test -vet=all -json`）与 `FrozenTestGate` 在**两个独立容器**中运行，候选测试无法污染冻结测试的编译缓存；
  - Agent 修复循环内通过长寿 `execution.Session`（`docker exec`）复用 `/tmp/go-cache`，单次 `go_check` 约 130ms。
- **防作弊与威胁模型声明**：
  - `GoTestGate` 强制 fail-closed 基线通过集合核对，拦截删测试、`t.Skip` 以及 `TestMain`/`init()` `os.Exit(0)` 提前退出；
  - `FrozenTestGate` 默认采用 `FrozenFeedbackNames` 脱敏模式（仅向 Agent 报告失败测试名，隐藏冻结测试路径与断言细节，防止过拟合），并结合每轮随机 128-bit Nonce AST 注入拦截 `test2json` 伪造标准输出。**明确威胁模型**：包内 Nonce 针对 LLM reward hacking（非主动读盘攻击）；针对主动恶意代码的强对抗隔离由进程外黑盒 `ContractGate` 探针针对已编译服务二进制执行契约检查提供。

### 3.5 通用跨服务契约与事务化 `GOWORK=off` 发布
- **零硬编码跨服务契约**：`topology.json` / `changeset.json` 声明每个服务的 `main`、参数模板（`${CALLER_ADDR}`、`${CALLEE_ADDR}`、`${CALLEE_URL}`）以及每条运行边的外部黑盒 Go 探针目录 `probe_dir`。运行时在单个 `--network=none` 容器内构建服务与探针二进制，按运行边自动执行 `new→new`、`new→old`、`old→new` 混跑矩阵。
- **事务化发布**：`ReleaseStarted` 记录全部节点的发布前状态、产物与上游绑定；逐节点发布上游模块至本地只读 `GOMODCACHE`、升级下游 `go.mod`/`go.sum` 并在 `GOWORK=off` + `GOPROXY=off` 下复验；若任一节点或跨服务契约失败，`ReleaseFailed` 将所有节点原子回滚至发布前状态与产物，绝不卡死在 `releasing`。

---

## 4. 可检验不变量

由 `workflow.CheckInvariants(State)` 在每次状态提交前与随机模型测试（2,000+ 随机转移）中持续校验：
- **I1（依赖与绑定一致）**：任何 `verified` 或 `ready_to_merge` 节点的 `PinnedUpstreams[dep]` 必须严格等于依赖节点当前的 `ActiveArtifactID`，且所有依赖必须处于 `verified` / `ready_to_merge`。
- **I2（发布原子性）**：当 `Release == nil || !Release.InFlight` 时，不存在任何节点停留在 `releasing` 状态；发布失败必完整回滚状态、产物与上游绑定。
- **I3（产物与尝试单调）**：任何 `verified` / `ready_to_merge` 节点必有非空 `ActiveArtifactID`，且 `AgentManaged` 节点 `Attempt > 0`。
- **I4（可合并完整性）**：任何 `ready_to_merge` 节点必已通过 `GOWORK=off` 发布校验且无未解决风险或阻塞依赖。
- **I5（终态一致）**：`ChangeSet.Status == completed` 当且仅当全部 `AgentManaged` 节点均处于 `ready_to_merge`。
- **I6（预算与隔离）**：启用 `budget.Ledger` 时 `Known + Reserved + Unknown <= Limit` 跨崩溃守恒；验收禁止直接挂载可写 `GOCACHE`。
