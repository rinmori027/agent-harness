# SPEC：多仓库 Go 微服务改造运行时

> 本文档为当前分支 `v2/multirepo-runtime` 的架构设计说明。实现过程中如有方案调整或推翻，须同步更新本文档。

---

## 1. 背景与目标

### 1.1 要解决的问题
在多仓库 Go 微服务项目里，公共契约（IDL / Proto / 共享类型）或基础 SDK 发生不兼容升级（例如全链路引入必填 `TenantContext`、重构鉴权或错误接口）时，改动会沿着依赖关系波及多个下游业务仓库。通常上游改动由工程师维护在未合入分支 / Draft PR 中，或涉及「顶层契约 → 中间 SDK → 下游微服务」的多层依赖。

直接用单仓 Coding Agent 处理这类任务，会卡在 4 个具体问题上：
1. **看不到跨仓关系**：只见单仓，靠 `grep` 容易漏掉下游调用点，也理不清各仓改造顺序；上游还没发版时，下游拉的是旧依赖，没法编过、测过。
2. **跑代码不安全、验证不可靠**：Agent 跑的是不可信代码，可能逃逸、泄密或污染构建缓存；模型也容易偷改测试断言或自判通过。
3. **长任务过程难兜底**：多仓任务可能跑几十分钟到几小时，进程或容器挂了重跑代价高；多个下游并发跑时容易超预算、双写，或交付出“5 个仓里 4 成 1 败”的半成品。
4. **多轮执行爆上下文**：编译、测试报错动辄数 MB，塞进消息历史很快撑爆窗口；简单滑窗裁剪又会反复破坏上游 KV Prefix-Cache，导致成本大涨。

### 1.2 系统目标
把跨仓库改造拆成 5 个单职责模块（其中 **多仓编排**、**沙箱执行** 与 **独立验收** 作为主攻深度，**依赖分析** 与 **上下文管理** 保持简洁确定）：

1. **依赖分析（轻）**：解析 `go.mod`、`go/packages` 与 `go/types`，确定性算出仓库依赖 DAG、上游导出接口 Diff 和下游实际引用符号。
2. **多仓编排（重）**：按依赖图推进各仓库改造，无依赖的下游并发执行；通过 MySQL 租约、步级事件日志、两级预算预留与关联 PR 意图，确保中断可续跑、并发不双写、预算不超限、交付可收口。
3. **沙箱执行（重）**：在断网、零密钥的 Docker 容器中只读挂载上游候选代码并通过 `GOWORK` 跑跨仓编译与单测，隔离每仓 `GOCACHE` 并限制容器资源。
4. **独立验收（重）**：不采信模型自报结果，用独立隔离缓存复验编译与单测，检查补丁纯净度与受保护测试不被篡改，把失败日志整理成结构化报错回喂修复。
5. **上下文管理（轻）**：每个仓库独立会话，跨仓只注入静态提取的上游变更契约；超长工具输出落 CAS 对象存储留摘要与读取句柄，触及窗口阈值时在安全边界压缩历史。

---

## 2. 范围与非目标

**范围内**：
- Go 多仓库微服务（`go.mod`、`go.work`、`go/packages`、`go/types`）
- 两种 DAG 节点：`External`（人类维护的上游未合入分支，Runtime 只读其快照）与 `AgentManaged`（由 Runtime 调度 Agent 改造）
- 静态依赖图、导出 API 签名提取与 Diff、下游符号引用分析
- `ChangeSet` DAG 调度、步级持久化恢复、并发租约与 `epoch` 校验、两级硬预算账本
- Docker 隔离沙箱（上游 `:ro` 挂载、只读 `GOWORK`、只读 `GOMODCACHE`、`GOCACHE` 生成/验收隔离）
- 独立验收门禁（范围与受保护测试防篡改、补丁纯净校验、结构化报错提取）
- 轻量上下文管理（大输出 CAS 卸载 + `read_artifact` 工具 + 水位检查点压缩）
- 窄接口 Git Forge 交付（本地真实 Git 仓库 + Mock/可插拔 PR 适配器，支持幂等创建与取消清理）

**非目标**：
- 不做多语言通用重构（聚焦 Go）
- 不由下游 Agent 擅自修改上游公共库（发现接口缺口上报 `UpstreamGap` 并挂起待人决策）
- 不把通用多租户 LLM 限流网关作为本项目主线（模型调用经宿主/代理保持沙箱零密钥即可）
- 不做完整企业 CI/CD、Web UI 或通用代码搜索服务

---

## 3. 系统结构与数据流

```text
输入：ChangeSet 规格 + 多仓库清单（含人类维护的上游 External 分支）
        │
        ▼
┌─────────────────────────────────────────────────────────────┐
│  依赖分析 (internal/multirepo/graph)                         │
│  · 解析 go.mod 构建仓库 DAG                                   │
│  · go/packages + go/types 提取导出签名、API Diff、下游引用     │
└────────────────────────────┬────────────────────────────────┘
                             │ 拓扑 + 影响面 + 变更契约
                             ▼
┌─────────────────────────────────────────────────────────────┐
│  多仓编排 (internal/orchestrator + dist/store + budget)      │
│  · ChangeSet DAG 状态机：pending→ready→running→verified→stale │
│  · 无依赖下游多 Worker 并发（MySQL 租约 + epoch 校验）        │
│  · 两级预算前置预留（ChangeSet 级 + RepoNode 级）             │
│  · 单仓 Append-Only Event Log + CAS 步级恢复                 │
│  · 统一 ChangeSet-ID 幂等建 Draft PR / 失败清理              │
└──────────────┬──────────────────────────┬───────────────────┘
               │ 派发单仓任务              │ 上下文管理 (contextmgr)
               │                          │ · 按仓隔离 + 契约前缀
               │                          │ · 大输出卸载至 CAS
               ▼                          │ · 水位检查点压缩
┌─────────────────────────────────────────────────────────────┐
│  沙箱执行 (internal/execution + internal/repotools)          │
│  · Docker 隔离（断网、只读根、零密钥、CPU/Mem/PID 限额）       │
│  · 上游快照 :ro 挂载 + 宿主生成只读 GOWORK（不动下游 go.mod）  │
│  · 只读 GOMODCACHE + 每仓独占 GOCACHE（生成/验收严格隔离）     │
└────────────────────────────┬────────────────────────────────┘
                             │ 候选补丁
                             ▼
┌─────────────────────────────────────────────────────────────┐
│  独立验收 (internal/verifier + internal/quality)             │
│  · 独立隔离缓存复验跨仓编译、vet 与单测                        │
│  · 检查受保护测试不被篡改、补丁无临时 go.work/replace 污染     │
│  · 结构化编译/测试报错回喂 Agent 修复                         │
└─────────────────────────────────────────────────────────────┘
```

---

## 4. 核心数据模型与协议

### 4.1 五个核心实体
1. **`ChangeSet`**：一次跨仓改造任务，`id`、`spec_sha256`、`title`、`status (running | awaiting_review | ready_to_merge | failed | canceled)`、`budget_limit`、`created_at`。
2. **`RepoNode`**：DAG 中的单个仓库节点，`changeset_id`、`repo_id`、`module_path`、`mode (external | agent_managed)`、`deps[]`、`state (pending | ready | running | verified | stale | blocked | pr_drafted | failed)`、`epoch`、`lease_owner`、`lease_expires_at`、`active_artifact_id`、`bound_upstreams{}`。
3. **`RepoArtifact`**：不可变阶段产物，`id`、`repo_id`、`base_commit`、`patch_blob_sha`（相对基线的干净 `git diff`）、`tree_snapshot_sha`、`exported_api_sig_sha`、`exported_symbols`、`migration_contract`。
4. **`SessionEvent`**：单仓 Append-Only 事件流，`node_id`、`seq`、`epoch`、`kind (step_start | llm_reply | tool_call | tool_result | compaction | gate_result)`、`payload_json` / `blob_ref`、`prev_hash`、`event_hash`。
5. **`DeliveryIntent`**：外部 PR 交付记录，在 `(changeset_id, repo_id)` 上唯一，记录确定性分支名 `harness/<changeset_id>/<repo_id>`、`artifact_id`、`pr_id`、`status (pending | drafted | ready | closed)`。

### 4.2 核心协议

#### A. DAG 调度与上游变动处理
1. **推进**：当一个 `AgentManaged` 节点的所有 `deps` 均处于 `verified` 或 `pr_drafted` 时进入 `ready`，由空闲 Worker 通过 MySQL `FOR UPDATE SKIP LOCKED` 领取并拿到 `(node_id, epoch)` 租约。
2. **上游二次修订（如人类向 Draft PR 推送新 commit）**：
   - 生成上游新版 `RepoArtifact(v2)`，与旧版 `v1` 计算导出签名差异 `ChangedSymbols`；
   - 对已完成的下游节点 `D`，对照静态引用表 `UsedSymbols(D, U)`：
     - `ChangedSymbols ∩ UsedSymbols(D, U) == ∅`：直接挂上游 `v2` 在验收沙箱重跑 `go test ./...`（0 次 LLM），通过即更新绑定版本，失败再降级为 `stale`；
     - 交集非空：标 `D` 为 `stale`，**保留 `D` 已有补丁**，把上游增量签名 Diff 和新编译/测试报错喂给 `D` 的会话做增量修复。
3. **上游接口缺口**：下游 Agent 不可改只读上游代码，可调用 `report_upstream_gap(reason, suggested_api)` 将节点置为 `blocked`，释放算力待人处理。

#### B. 沙箱叠加与独立验收
1. **生成阶段**：
   - 按 `(node_id, epoch)` 创建隔离工作目录（由基线 commit + 既有补丁或最后提交快照还原），避免僵尸 Worker 写脏文件；
   - 上游 `deps` 最新快照以 `:ro` 挂载进 `/deps/<repo_id>`；宿主在容器外生成只读 `go.work` 并通过 `GOWORK=/var/run/harness/go.work` 注入容器，不改写下游 `go.mod`；
   - 挂载只读 `GOMODCACHE` 与每节点独占的可写 `GOCACHE`（启动前检查配额），容器保持 `--network=none --read-only --cap-drop=ALL --user=65534:65534` 且零密钥环境变量。
2. **独立验收阶段**：
   - Agent 声明完成后，由宿主独立复验，不采信 Agent 自报结果：
     - **缓存隔离**：严禁复用生成阶段可写 `GOCACHE`，验收容器只用全新 `tmpfs` 或只读预热缓存（`PersistentGoCacheReadOnly=true`）；
     - **防篡改与纯净检查**：确认受保护测试/非目标文件未被改动，且候选 `git diff` 不含临时 `go.work`/`replace`；
     - **跨仓真编译与单测**：挂最新上游只读快照执行 `go build ./...`、`go vet ./...`、`go test ./...`；
     - **判定与回喂**：按 `quality.Policy` 绑定 `(SpecSHA, BaselineSHA, CandidateSHA)` 输出 `ReadyForReview` / `NeedsAttention` / `Rejected`；未通过且预算未尽时，将结构化报错（文件、行号、失败项）回喂下一轮修复。

#### C. 步级持久化与上下文管理
1. **提交顺序**：先将新增工作区 blob / 大输出写入不可变 CAS 并 `syncDir`，再在带 `epoch` 校验的事务里追加 `SessionEvent`（先对象后日志，防止悬空引用）。
2. **大输出卸载**：单次工具输出超过阈值（默认 `4 KiB`）时，原文存 CAS，上下文仅保留结构化报错提取 + 头尾截断 + `artifact_sha`，模型按需调用 `read_artifact(sha, offset, limit, grep)` 查片段。
3. **上下文隔离与压缩**：单仓独立会话，系统前缀固定为「System Prompt + Tools + 上游 `MigrationContract`」；历史只追加不改写；仅在超过水位（如 70%）时于安全 Turn 边界（不拆散 `tool_call`/`tool_result`）生成结构化 `CompactionCheckpoint` 开启新前缀，且崩溃恢复重建的前缀与原序列字节级一致。

#### D. 关联交付
- 各 `verified` 节点经由 `DeliveryIntent` 幂等推送确定性分支并创建互链同一 `ChangeSet-ID` 的 Draft PR；
- 全部必选节点处于 `pr_drafted` 且绑定最新一致上游版本时，批量推进为 `ready_to_merge`；
- 核心节点失败或人工取消时，按 `ChangeSet-ID` 幂等关闭关联 Draft PR 并清理孤儿快照与临时目录。

---

## 5. 可检验不变量

| 编号 | 不变量 | 检查方式 |
| --- | --- | --- |
| **I1** | **拓扑与版本一致**：下游启动和验收绑定的上游产物均已验证，交付时全图上游版本一致无陈旧依赖 | 离线核对 `repo_nodes` 与 `repo_artifacts` 绑定图 |
| **I2** | **单一写者与步级原子**：同一 `(node_id, seq)` 最多提交一次，`epoch` 单调不减，崩溃恢复后工作区与日志哈希一致 | 扫描事件日志 + CAS 树哈希校验 |
| **I3** | **预算守恒**：并发场景下已知消耗 + 在途预留 + 崩溃未知占用永不超过 `ChangeSet` 与单节点预算上限 | 核对两级预算账本与全部模型调用记录 |
| **I4** | **交付幂等与一致收口**：每个 `(changeset_id, repo_id)` 至多创建一个有效 PR；存在未达标节点时整体绝不进入 `ready_to_merge` | 核对 `delivery_intents` 与 PR 服务端日志 |
| **I5** | **沙箱隔离**：容器无外网、零密钥泄露、不可写只读上游挂载、验收阶段不复用生成阶段可写 `GOCACHE` | 真实 Docker 越权与缓存投毒用例集 |
| **I6** | **补丁纯净与真编译通过**：产出补丁无临时 `go.work`/`replace`，在干净环境叠加对应上游快照后编译与单测通过 | 独立验收沙箱离线重放补丁 |
| **I7** | **防篡改与精准重算**：篡改受保护测试的候选 100% 被拒；上游非破坏性二次修改触发下游 0 次 LLM 调用 | 变异体测试 + 上游修订对照实验 |

---

## 6. 关键设计取舍

### D1：跨仓联调用只读 `GOWORK`，不改下游 `go.mod`
- **备选**：改下游 `go.mod` 加 `replace` 提交前再删；本地起临时 GOPROXY 发假版本。
- **选择**：上游快照 `:ro` 挂载 + 宿主生成只读 `GOWORK` 文件注入环境变量。理由：不污染下游工作区 `git diff`，天然支持 `--network=none` 离线编译，无须维护假版本号。
- **推翻条件**：若任务本身要求改下游 `go.mod` 的主版本路径（如 `/v2`），则允许修改 `go.mod` 的版本声明，模块解析仍由只读 `GOWORK` 完成，验收时核对 `go.mod` 变更合法性。

### D2：导出签名比对用 `go/packages` + `go/types`，不用文本 diff
- **选择**：文本 diff 无法区分内部实现修改与导出接口破坏；`go/types` 可精确对比导出符号签名并与下游实际引用求交集。
- **推翻条件**：扩展非 Go 语言时，抽象 `LanguageAnalyzer` 接口改接对应 LSP。

### D3：状态存储收口，消除单机与分布式双轨割裂
- **现状问题**：当前同时存在 `stepresume/JournalCASStore`（本地日志 + 独立 `budget.json`）与 `dist/store`（MySQL `step_log` + 本地 `dist/cas`），且 `ClaimTask` 的 `OR` + 动态函数 `ORDER BY` 会导致索引失效与 `filesort`。
- **选择**：
  1. 统一不可变对象存储抽象 `internal/cas`（`BlobStore` 接口，本地 FS 实现 + `mtime/size` 缓存，预留对象存储扩展），同时服务工作区快照、补丁与大输出卸载；
  2. 分布式模式下将 `ChangeSet`、`RepoNode` 租约、`SessionEvent` 指针、两级 `BudgetLedger`、`DeliveryIntent` 放进同一 MySQL 事务域；
  3. 拆解 `ClaimTask`：过期租约回收与 `ready` 领取解耦，静态预计算排序键走索引扫描。

### D4：沿用并扩展现有 `internal/execution`
- **选择**：将 `execution.Request.ReadOnlyDirs []string` 升级为带显式容器挂载名的 `ReadOnlyMounts []Mount`（避免多仓目录同名冲突），新增只读 `GoWorkFile` 与只读 `ReadOnlyGoModCacheDir`，保留验收阶段 `PersistentGoCacheReadOnly` 红线。

### D5：不把通用多租户 LLM 网关纳入本分支主线
- **选择**：旧 `internal/gateway` 与 `internal/dist/quota` 已归档在 `v1-legacy-snapshot`；本分支专注多仓改造运行时本身，沙箱仍保持零密钥，模型请求统一由宿主侧发起。

---

## 7. 验证靶场与对照实验

在 `scenarios/multirepo/` 下建 **4 个真实独立 Go 微服务 Git 仓库**（含业务代码与真实单测）：
- **`platform-idl`**（`External`）：公共请求上下文与错误码定义
- **`platform-sdk`**（`AgentManaged` 或 `External`）：封装 `Client.Call()` 与 `Client.Stream()`，依赖 `platform-idl`
- **`order-svc`**（`AgentManaged`）：订单服务，**仅调用 `Client.Call()`**
- **`billing-svc`**（`AgentManaged`）：账单服务，**同时调用 `Client.Call()` 与 `Client.Stream()`**

5 组实测对照：
1. **E1 跨仓端到端改造**：全链路引入必填 `TenantContext` 与错误码升级，对比「无依赖图 & 无 `GOWORK` 叠加」vs「完整运行时」的跨仓编译通过率、漏改率、总轮次与成本；
2. **E2 上游二次修订**：对 `platform-sdk` 分别注入 ① 纯内部修改；② 仅改 `Client.Stream()` 签名。验证 `order-svc` 走 **0-LLM 快检通过**、`billing-svc` 走 **`stale` 增量修复**，对比从头重跑统计轮次与 Token 节省；
3. **E3 沙箱隔离与防投毒**：验证下游容器不可改只读上游代码、无法借生成阶段 `GOCACHE` 投毒验收结果、篡改受保护单测 100% 被拒；
4. **E4 崩溃恢复与交付一致**：下游并行中途 `SIGKILL` Worker、模拟部分节点失败与 PR 响应丢失，校验 `I1–I4` 零违反、无重复 PR、失败可清理；
5. **E5 上下文管理消融**：制造长编译报错与多轮修复，对比「裸拼接」vs「CAS 卸载 + 检查点压缩」的溢窗率、真实 `CacheHitTokens` 命中率与总输入成本。

---

## 8. 仓库模块去留与重构映射表

### 8.1 `internal/` 现有包

| 模块 | 状态 | 角色与后续改造 |
| --- | --- | --- |
| `internal/execution` | **保留并增强** | 保留 Docker 隔离、资源归属与 `GOCACHE` 防投毒；将 `ReadOnlyDirs` 升为具名 `ReadOnlyMounts`，新增只读 `GoWorkFile` 与只读 `ReadOnlyGoModCacheDir` |
| `internal/quality` | **保留并扩展** | 保留证据绑定判定模型；扩展跨仓验收规则（`go.work`/`replace` 零污染、上游产物哈希绑定、受保护测试防篡改） |
| `internal/repotools` | **保留并增强** | 保留受限读写、`ReadOnlyRoots`、`ProtectedPaths`、`GoCheck`；新增 `read_artifact`、跨仓只读查询工具与 `report_upstream_gap` |
| `internal/agent` | **保留并演进** | 保留 `Loop`、`Model`、`Usage`（含 `CacheHitTokens`）；解耦原始事件流与发送给模型的上下文投影，接入大输出卸载与检查点压缩 |
| `internal/deepseek` | **直接复用** | 保留 OpenAI 兼容客户端与缓存命中解析 |
| `internal/budget` | **演进整合** | 保留调用前预留与未知保守占用语义；抽象 `LedgerStore`，分布式模式落 MySQL 与租约/事件同库强一致 |
| `internal/dist/store` | **演进升级** | 保留 MySQL 8.4 事务租约、`epoch` 校验与 `INSERT IGNORE` 防死锁写法；扩展 `changesets`、`repo_nodes`、`repo_artifacts`、`session_events`、`delivery_intents`；重构 `ClaimTask` 消除 `OR` + `filesort` |
| `internal/dist/worker` | **演进接入真实执行** | 保留进展门控心跳、自熔断与 PR 对账；收紧单次 `RenewLease` 超时，将 `StepExecutor` 接入真实 `agent.Loop` + `execution.Docker` + 验收门禁 |
| `internal/dist/verify` | **保留验证工具** | 复用 `MockPRServer`、`TCPFaultProxy` 与离线不变量检查模式服务 E4 |
| `internal/stepresume` + `internal/dist/cas` | **后续合并收口** | 合并为统一 `internal/cas`（`BlobStore` 接口 + `mtime/size` 缓存），保留 `JournalCASStore` 的 `SIGKILL` torn-tail 恢复用于单机模式 |
| `internal/trace` | **后续合并收口** | 合并进 `SessionEvent` Append-Only 事件流，保留离线回放与失败归因 |
| `internal/runlimit`、`internal/task`、`internal/writer` | **直接复用** | 保留截止时间控制、基础路径校验与排他文件锁 |
| `internal/audit`、`campaign`、`recovery`、`gateway`、`dist/quota`、`dist/chaos` | **已移出本分支** | 已归档于 `v1-legacy-snapshot`，不再进入本分支主线 |

### 8.2 待新增包

| 新增包 | 职责 |
| --- | --- |
| `internal/multirepo/graph` | `go.mod` DAG 解析、`go/packages` + `go/types` 导出签名提取、API Diff 与下游符号引用分析 |
| `internal/orchestrator` | `ChangeSet` DAG 调度、节点状态机、上游修订签名比对与 `stale` 传播、关联 PR 交付与清理 |
| `internal/contextmgr` | Event Log → 模型上下文投影、大输出 CAS 卸载、安全边界 `CompactionCheckpoint` 压缩 |
| `internal/verifier` | 跨仓叠加工作区准备（`:ro` + `GOWORK`）、独立验收门禁驱动与结构化编译/测试错误提取 |

### 8.3 `cmd/`、`scenarios/` 与 `docs/`

| 路径 | 状态 | 说明 |
| --- | --- | --- |
| `cmd/harness` | **保留并演进** | 已收敛为 `harness step` 精简入口，后续接入多仓子命令与 worker 入口 |
| `cmd/distchaos`、`cmd/llmgateway`、`cmd/stepbench`、`scenarios/rpcx` | **已移出本分支** | 保留于 `v1-legacy-snapshot` |
| `scenarios/multirepo`（新增） | **新靶场** | 4 仓真实 Go 微服务靶场与修订/故障测试场景 |
| `README.md`、`docs/README.md`、`docs/multirepo/SPEC.md` | **已收敛** | 统一新主线入口与规格说明（旧 ADR 与实验日志归档于 `v1-legacy-snapshot`） |

---

## 9. 里程碑

1. **M1：4 仓靶场 + 依赖分析（`scenarios/multirepo` + `internal/multirepo/graph`）**
   - 搭建 4 个真实 Go 微服务 Git 仓库及单测；
   - 实现 `go.mod` DAG 推导、`go/types` 导出 API 签名提取、API Diff 与下游引用分析；
   - 验收：离线输入上游变更，精准输出受影响拓扑、`ChangedSymbols` 以及 `order-svc` 与 `billing-svc` 的差异化引用。
2. **M2：跨仓叠加沙箱 + 独立验收（`internal/execution` + `internal/verifier`）**
   - 扩展 `docker.go` 支持具名 `ReadOnlyMounts`、只读 `GoWorkFile` 与只读 `GOMODCACHE`；
   - 实现生成/验收缓存隔离、补丁纯净校验、受保护测试防篡改与结构化报错提取；
   - 验收：4 仓在 `--network=none` 容器中完成真实跨仓编译与单测；E3 越权与缓存投毒全拦截。
3. **M3：DAG 编排 + 真实端到端跑通 + 上下文管理（`internal/orchestrator` + `internal/cas` + `internal/contextmgr`）**
   - 统一 `internal/cas`，打通 `orchestrator` + `dist/store`（修复 `ClaimTask` 索引）+ 真实 `agent.Loop` + `contextmgr`；
   - 验收：跑通 E1（4 仓不兼容升级端到端改造）与 E5（上下文消融数据）。
4. **M4：上游二次修订传播 + 崩溃恢复与关联交付**
   - 落地 `ExportedAPIDiff` 传播（0-LLM 快检 vs `stale` 增量修复）、两级预算落库与 `DeliveryIntent` 幂等交付/清理；
   - 验收：E2 与 E4 通过全部不变量 `I1–I7`。
