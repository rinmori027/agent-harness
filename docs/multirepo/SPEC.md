# SPEC：多仓库 Go 微服务改造运行时

> 本文档与当前代码库实现 1:1 对齐，阐述面向多仓库 Go 微服务破坏性改造的单写者事件溯源内核、无状态交付边界、沙箱与安全约束、启发式盲区与不变量。

---

## 1. 背景与目标

### 1.1 要解决的问题
在多仓库 Go 微服务项目中，公共契约（IDL / 共享类型）、基础 SDK 或核心服务 HTTP/RPC 接口发生不兼容升级时，改动沿编译依赖与服务调用链波及多个下游仓库。直接使用单仓或无约束 Agent 会遇到 4 类本质问题：
1. **上下文规模退化与跨仓信息缺失**：当多仓代码体量增长或超出单会话有效窗口时，单 Agent 上下文呈超线性膨胀并因反复压缩丢失早期仓库细节；仅解析 `go.mod` 也无法发现服务间 HTTP/RPC 契约变更。
2. **完成判定不可信与防作弊缺口**：不能轻信 Agent 自报完成，必须由独立沙箱执行构建、测试、隐藏验收测试与跨服务黑盒联调；同时需防止隐藏测试源码或断言细节回喂给 Agent 导致过拟合。
3. **联调态与交付态脱节**：在 `GOWORK` 叠加态下通过不等于真实 CI（`GOWORK=off`）通过，必须完成预测性上游模块版本校验、传递依赖 `go.mod` 升级、`GOWORK=off` 复验以及明确的合入/打 tag 与部署顺序约束。
4. **长流程中断、上游二次修订与治理出口**：分钟级多仓改造需要步级持久化恢复、公平预算调度（防止早期节点吃光池子饿死下游）、上游二次修订后的“先重跑、再分流”增量协议、发布期跨服务契约失败回馈修复以及明确的人工审核出口。

### 1.2 架构定位与明确边界（为什么 PR 生命周期不放进内核）
在多仓改造的典型规模下（数个至数十个仓库、数十次模型调用、分钟级执行），瓶颈在模型调用与编译测试，而非高并发多机任务队列。系统采用**单进程单写者 Coordinator + 事件溯源日志（`FileJournal`）+ 结构化 goroutine 并发调度**：

- **内核终点 = 本地确定性闭环（`Verified` + `PredictiveReleasePassed`）**：
  - 外部 Git Forge（GitHub PR、分支保护、CI、人工 merge/close）是外部可变系统，且完整合入队列（按顺序合入 → 打真实 tag → 刷新 `go.sum`）属于另一类产品职责。若在本地事件溯源内核里镜像维护 PR 状态，必然产生本地记录与远端真实状态漂移的双脑问题。
  - 因此 `internal/workflow` **彻底不保存任何 PR 状态**，内核只关注本地完全封闭、可形式化校验的转换：DAG 拓扑、公平调用池、步级恢复、独立门禁、上游修订重验、发布期契约回馈与预测性 `GOWORK=off` 校验。
- **交付降级为内核之外的薄、无状态适配器**：
  - **`harness export`**：离线导出各仓统一 `.patch`、交付树快照、以及包含拓扑合入/打 tag 顺序、拓扑排序部署顺序、同时切换组与门禁证据的 `manifest.json` / `MANIFEST.md`，零外部依赖即可直接人工评审。
  - **`harness publish`（可选，完全无状态）**：每次执行**先通过 `Forge.InspectRemote` 读取远端真实状态**（`git ls-remote` 查确定性分支 + 按 `head` 查远端开放 PR），再按当前本地状态单向收敛（推送 Draft/Ready PR、降级失效 Ready PR、或取消态下无条件关闭 PR 并删除远端分支），失败直接返回非零退出码。
- **核心价值边界**：
  - 小仓（如 4 仓基准）单会话可装下时，单 Agent 凭借高 KV 前缀缓存与零冷启动通常具备竞争力；
  - 本运行时的工程价值集中在三条：（1）多仓级联异构扩展时的线性成本与并行延迟收益（实测 `N ≈ 8` 交叉，`N = 12` 真实折后美元成本 −31%、耗时 −26%）；（2）超出单会话上下文窗口时的隔离抗压缩退化；（3）确定性治理与可靠性（fail-closed 门禁、离线 `export` + 无状态 `publish`、预测性 `GOWORK=off` 校验、步级断点恢复与人工出口）。
- **非目标与部署边界**：
  - 当前 `FileJournal` + 本地 `internal/cas` 面向**单机持久化恢复**（由 `flock` 排他锁保证单写者），不内置 MySQL 或分布式共识；若未来需跨机故障转移，可在保留 `workflow.Journal` 与 `cas.BlobStore` 接口的前提下接入共享对象存储或外部持久工作流引擎（如 Temporal）。
  - 聚焦 Go 多仓库，不做跨语言通用重构与跨仓 Merge Queue。

---

## 2. 系统架构

```text
输入：changeset.json（本地目录 / Git Ref / 人工迁移指南 / 保护路径 / 冻结测试 / 服务拓扑与探针 / 可选 Forge）
        │
        ▼
┌──────────────────────────────────────────────────────────────────────┐
│  纯本地事件溯源内核 (internal/workflow + internal/runtime)            │
│  ├─ State = workflow.Fold(workflow.Apply, FileJournal)               │
│  │    · 纯函数 Apply(State, Event) -> (State', []Effect, error)      │
│  │    · 零外部 PR 状态；FileJournal: flock + CRC32 + fsync 标废       │
│  ├─ 公平调用准入 (runtime/fair_pool.go) & 上界账本 (budget):          │
│  │    · 全局上限内为每个未完成受管节点预留保底调用数，杜绝下游饿死     │
│  ├─ 静态影响分析 (runtime/impact.go + internal/graph):               │
│  │    · SanitizedGoEnv 严格白名单（无宿主机密钥/CGO_ENABLED=0/local） │
│  │    · 提取失败 fail-closed 转 needs_attention                       │
│  ├─ 预测性发版验证 (runtime/release.go):                             │
│  │    · 优先解析真实 git tag（含子目录模块 <subdir>/<ver>）           │
│  │    · 传递闭包 go.mod 升级后判定修改并强制严格升版                  │
│  │    · 部署顺序拓扑排序 + 检环；双向不兼容标为 SimultaneousGroups    │
│  │    · RunReleaseWithFeedback: 契约失败经 EventContractFeedback 回修 │
│  └─ NodeRunner (runtime/runner.go):                                  │
│       · 挂载完整传递编译闭包；agent.Loop{Checkpoint} + Continuation  │
│       · 两轮间崩溃跳过 LLM 保留门禁反馈；ErrModelTransport 退避重试   │
└──────────────────────────────┬───────────────────────────────────────┘
                               │ 独立验收与预测性发布
                               ▼
┌──────────────────────────────────────────────────────────────────────┐
│  插件化 Gate 管线 (internal/gate) + Docker 隔离 (internal/execution)  │
│  · 基线一次性预热只读 GoCacheSeedDir；每次验收容器复制到私有 tmpfs     │
│  · PurityGate / GoTestGate / FrozenTestGate / ContractGate           │
│  · PredictiveRelease: 离线 GOMODCACHE → 升 go.mod → GOWORK=off 复验  │
└──────────────────────────────┬───────────────────────────────────────┘
                               │ 内核之外的无状态输出与交付
                               ▼
┌──────────────────────────────────────────────────────────────────────┐
│  薄适配器层 (runtime/export.go + runtime/delivery.go + delivery)      │
│  · harness export: 输出 patches/ + snapshots/ + manifest.json + MD   │
│  · harness publish: 无状态先读远端 InspectRemote，再幂等推送/降级/关PR │
│  · GitHubForge: stdlib REST + GraphQL，GIT_CONFIG_* 环境变量传 Basic  │
│    x-access-token（绝不上命令行）、blobless 克隆、Retry-After/422 降级 │
└──────────────────────────────────────────────────────────────────────┘
```

---

## 3. 核心协议与关键设计

### 3.1 纯本地单写者状态机与结构化并发（`internal/workflow` + `internal/runtime/coordinator.go`）
- **唯一状态机**：所有本地节点转换（含 `External` 穿透传播、`AgentManaged` 变更传播、运行中上游漂移检测、Attempt 围栏、人工 `Approve`/`Reject`/`ResolveGap`、`MainAdvanced` 先重验回退、`EventContractFeedback` 发布期契约回修、事务化发布回滚）全部经由纯函数 `Apply(State, Event)`，并通过 2,000 步随机状态机模型测试验证不变量与重放一致。
- **传递闭包一致（I1）**：`NodeState.TransitiveDeps` 记录完整传递依赖闭包，`PinnedUpstreams`、漂移检测、`NodeRunner` 的 `GOWORK` 叠加挂载及发布阶段 `go.mod` 升级均覆盖传递编译闭包；传播链穿透中间 `External` 节点。
- **结构化并发**：`Coordinator.Run` 使用 `atomic.Bool` 阻止同进程重入，并以派生 `runCtx` + `sync.WaitGroup` + `defer cancelRun(); wg.Wait()` 保证任何提前返回路径都会取消并等待全部子 goroutine 退出，杜绝孤儿 worker 泄漏。
- **日志 `fsync` 故障防护**：`FileJournal.Append` 在写盘或 `fsync` 失败时截断回写前偏移并永久标废当前 writer（`ErrJournalPoisoned`），杜绝复用 `seq` 损坏日志。

### 3.2 公平调用预算池、步级恢复与契约失败回馈（`internal/runtime/fair_pool.go` + `runner.go`）
- **每节点保底预算预留（持久化公平准入，`CheckFairShare`）**：每次模型请求（含传输重试）发出前，在协调器锁内对当前折叠状态做公平份额检查并追加 `model_call_admitted` 事件（计数存于 `State.ModelCalls`，跨尝试与进程重启累计；崩溃只可能多计、不会少计）。启用 `MaxTotalModelCalls` 时，内核按未完成 `AgentManaged` 节点动态预留每节点保底调用数（默认将总预算的 80% 均分保底、20% 作为共享突发池；已完成节点的未用额度自动回流共享池），在严格遵守总预算上限的同时杜绝早期节点多轮重试饿死下游节点。
- **发布期跨服务契约失败回馈（`RunReleaseWithFeedback`）**：当预测性发布阶段 `ContractGate` 的 `new→new` 黑盒探针失败时（例如调用方遗漏被调用方新增的必填 HTTP Header），`VerifyPredictiveRelease` 返回结构化 `*ContractFailureError`；协调器通过 `EventContractFeedback` 将脱敏后的契约失败诊断回馈给调用方节点（保留其已通过单测的 `ResumeWorkspaceCAS`），自动触发增量修复并复验发布。
- **轮内与两轮间断点恢复**：`NodeRunner` 通过 `agent.Loop{Checkpoint}` 原子持久化工作区 CAS、`Continuation` 与压缩检查点；两轮之间崩溃（`PhaseDone`）若门禁未跑则只重跑门禁，若门禁已失败则带 `LastGate.Feedback` 直接进入下一轮；`retryingTransportModel` 仅对瞬时 `agent.ErrModelTransport` 在预算内执行最多 2 次指数退避重试。

### 3.3 预测性发版验证与部署顺序拓扑排序（`internal/runtime/release.go` + `internal/gate/contract.go`）
- **真实 `git tag` 解析（含子目录模块）**：`VerifyPredictiveRelease` 从各仓 `go.mod` 解析真实基线依赖版本，通过 `git rev-parse --show-toplevel` 与 `--show-prefix` 优先匹配子目录模块 tag `refs/tags/<subdir>/<ver>` 与根仓 tag `refs/tags/<ver>` 并精确归档模块子树；缺失 tag 时，启用 `--strict-baseline-tags` 直接 fail-closed 拒发，未启用时显式记录 `unverified_head_fallback`。
- **传递 `go.mod` 升级与严格升版校验**：先跨 `TransitiveCompileDeps` 执行 `BumpGoModRequires`，再对比 `go.mod` 变更前后字节判定 `modified`——即使源码未改、仅依赖 `go.mod` 被升级的模块也必须严格升版（`targetVer > baseVer`）；未修改的 `External` 节点按 `semver.Sort` 确定性选取最高基线版本。离线复验 `GOWORK=off` 通过后，交付产物剥离本地合成 `go.sum` 条目。
- **拓扑排序部署顺序与同时切换声明**：每条运行边按 `CompatibilityPolicy`（`strict` / `forward_only` / `breaking_coordinated`）评估 `new→new`、`new→old`、`old→new` 矩阵。人工放行需提供 `RollingOverrideApproval{ApprovedBy, Reason, AllowedEdges}`（**注：`ApprovedBy` 为本地 CLI 自报操作者身份，不含密码学签名认证**）：
  - 单向兼容边生成有向约束并由 `ComputeRolloutOrder`（Kahn 拓扑排序）计算全局部署顺序，**若多条边约束成环则 fail-closed 阻断发布**；
  - 双向均不兼容边不再输出误导性的 `[From, To]` 顺序，而是显式记入 `SimultaneousGroups`（需同时停机或蓝绿切换）。

### 3.4 静态分析环境隔离与启发式盲区（`internal/graph/api.go` + `internal/runtime/impact.go`）
- **最小白名单环境（`SanitizedGoEnv`）**：调用 `packages.Load` 分析候选代码时，绝不继承宿主机 `os.Environ()`，严格剥离 `DEEPSEEK_API_KEY` / `GITHUB_TOKEN` 等全部环境变量，强制 `CGO_ENABLED=0`（禁止调用 C 编译器/cgo）、`GOTOOLCHAIN=local`、`GOPROXY=off`、`GOSUMDB=off`、`GOFLAGS=-mod=readonly`，并将 `HOME`/`GOPATH`/`GOCACHE`/`GOMODCACHE` 重定向至临时隔离目录。
- **Fail-Closed 与启发式盲区声明**：若 `ExtractModuleAPI` 或 `AnalyzeReferences` 失败，一律 fail-closed 标记 `HasSemanticRisk=true` 转 `needs_attention`。静态导出符号/常量值交集分析仅作风险提示，存在两类固有盲区：（1）中间层透传/封装且下游未直接引用上游变更符号；（2）导出签名与常量值不变的纯函数体行为变更（需依赖单元测试、冻结测试与进程外黑盒契约测试兜底）。`spec.invalidation = graded` 时两类盲区由符号级行为可达性分析覆盖（见 3.9）；默认 `conservative` 模式保持本节行为不变。

### 3.5 无状态 `Export` / `Publish` 与加固 `GitHubForge`（`internal/runtime/export.go` + `delivery.go` + `internal/delivery/github.go`）
- **`harness export`**：离线生成 `patches/<repo>.patch`、`snapshots/<repo>/`、`manifest.json` 与 `MANIFEST.md`。
- **`harness publish`**：每次执行先调用 `Forge.InspectRemote(repo, branch)` 查远端真实分支（`git ls-remote`）与开放 PR，再单向收敛（取消态无条件清理远端分支与 PR；失效态直接降级远端非草稿 PR；失败返回非零退出码）。
- **`GitHubForge` 安全与性能**：通过 `GIT_CONFIG_COUNT=1` + `GIT_CONFIG_KEY_0=http.extraHeader` + `GIT_CONFIG_VALUE_0=Authorization: Basic <base64(x-access-token:tok)>` 经环境变量传鉴权（绝不进入命令行参数，并对原 Token 与 Base64 密文双重脱敏）；采用 `--filter=blob:none --no-checkout` 局部克隆（不支持时回退 `--no-checkout`）；尊重 HTTP 429/403 `Retry-After`；私有仓不支持 draft PR（HTTP 422）时自动降级为 `[DRAFT]` 前缀 PR。注：当前 `GitHubForge` 已通过 `httptest` + 真实本地 bare git 端到端测试，尚未在公网 `github.com` 真实仓库执行线上冒烟测试。

### 3.6 沙箱性能与安全边界（`internal/execution` + `internal/gate`）
- 基线一次性预热只读 `GoCacheSeedDir`；验收在 `--network=none --read-only --cap-drop=ALL --user=65534:65534` 容器中复制只读种子至私有 tmpfs（单仓完整门禁 ~4s，零缓存投毒），`GoTestGate` 与 `FrozenTestGate` 分容器运行；Agent 修复循环复用长寿 `execution.Session`（`docker exec` 单次 ~130ms）。
- **防作弊与威胁模型**：`GoTestGate` 强制 fail-closed 基线通过集核对；`FrozenTestGate` 默认 `FrozenFeedbackNames` 脱敏回喂 + 随机 Nonce AST 注入（针对 LLM reward hacking，强对抗隔离由进程外黑盒 `ContractGate` 提供）。

### 3.7 工作单元：空间分解粒度（`internal/workflow/units.go` + `internal/runtime/units.go` + `unit_runner.go`）
- **两个"单元"分离**：*验收/交付单元*始终是仓库（每仓独立 `go.mod`、测试、门禁、产物、发布与 PR）；*Agent 编辑单元*（work unit）可以是一组仓库，由同一个 Agent 会话共同修改。仓库是最小可分解单元，因为它是最小的"可独立验证 + 输入封闭（只依赖已钉住的上游产物）"单元。
- **为什么要合并**：当上游仓自身导出 API 必须随外部变更而改形（例如外部类型被替换，而该类型出现在上游仓的导出签名里），下游无法在上游新 API 出现前完成；拆成两个 Agent 会产生交接成本（等待、重读、按新 API 再改一轮）。同一会话共同编辑可消除交接；代价是失去并行与更大的上下文。
- **粒度策略** `spec.granularity`：`per_module`（默认，每仓一会话）、`single`（全部受管仓一会话）、`adaptive`（沿"预测会传播 API 变更"的边合并）。`adaptive` 的预测器为静态"类型泄漏"：外部仓 API diff 给出变更符号与变更类型；受管仓若引用了变更符号且其导出签名提到变更类型，则其这些导出符号被预测为将改形（并沿拓扑序继续传播）；下游引用了这些预测改形符号的边被判为传播边，按共享符号数从强到弱贪心合并，受 `max_unit_repos`（默认 3）与凸性约束。该预测器刻意保守：能识别"变更类型是我的 API 一部分"，识别不了"我必须把新参数穿透到我的 API"；预测失误正是后续"接口先行的推测并行"要吸收的部分。`harness analyze` 逐边打印 merge/split 理由。
- **上下文预算**。为 adaptive 设置正整数 `unit_context_tokens`，规划器根据 Go 文件、迁移指南、目标源码和调用点估算输入。按每 3 字节约一个 token、每个选择器预留 24 token，加上文件和依赖开销。总量能容纳且符合显式仓数上限时选 single，否则逐次判断候选合并是否超限。默认 0 保持旧策略。
- **在线合并**。`online_merge: true` 默认从每仓一单元开始，未指定时启用接口先行和 staged 发布，也可显式选择 adaptive 作为初始划分。接口失配、交接复验失败或指明受管上游的缺口可触发 `units_merged`。事件记录依赖边、旧单元、新单元和原因。只允许两个完整空闲单元合并，必须满足凸性，外部依赖已就绪，不接管规格缺口和人工审阅。成员 attempt 对齐至最大值，旧检查点不能恢复成新单元。其他已验证的受影响后继重新复验。先前事件仍按原成员解释。
- **内核规则**：单元成员在创建时确定，仅可由上述事件重组，且单元必须凸（单元外的受管仓不得位于两个成员之间的依赖路径上，从而单元级图无环）；成员通过 `unit_started` 以同一 attempt 原子启动、通过 `unit_completed` 原子结束（不允许逐个成员结束）；单元就绪条件为无成员运行或待人工、至少一个成员需要工作、且所有*单元外*依赖已验证；单元内依赖是共同编辑的，不作为就绪前置条件，在完成时重新钉到兄弟成员的新产物。对失败/阻塞单元的人工 reject/resolve-gap 会重新打开整个单元。
- **执行**：单元工作区是一个父目录，每个成员一个子目录；单元外上游从 CAS 只读钉住，单元内上游在门禁与 `go_check` 中以*实时*工作区叠加；`go_check` 对每个成员在各自沙箱会话中构建测试；门禁对每个成员独立运行，全部通过才算单元通过；检查点（整个父目录快照）与模型调用准入记在 lead 成员上；每轮调用/工具上限按成员数线性放大，ChangeSet 总调用预算不变，公平份额按单元计算（k 个仓的单元预留 k 份保底）。单仓单元走与原先完全一致的布局、提示词与工具。
- **评测**：`multirepo_runtime`（per_module）、`multirepo_runtime_single`、`multirepo_runtime_adaptive` 三个臂运行同一运行时，工具、注入的迁移契约与调用点、门禁、冻结测试、总调用预算与发布流水线完全一致，只有分解粒度不同；`baseline_single_agent` 是另一套 harness，仅作历史对照。实测数据（4 层 9 任务 × 5 重复与 H5 预测器精度）见 [EVAL_REPORT_ORCHESTRATION.md](EVAL_REPORT_ORCHESTRATION.md)。

### 3.8 接口先行的推测并行：时间上的编排（`internal/workflow/speculation.go` + `internal/runtime/speculation.go`）
- **问题**：不做推测时，下游单元必须等所有上游*完全实现并验证*后才能启动，关键路径 = 每层"实现 + 验证"时间之和。但下游真正依赖的通常只是上游的*导出接口*（类型与签名），而接口往往在上游会话的早期就已确定。
- **接口发布**（`spec.speculation = interface_first`）：有受管下游的上游单元获得 `publish_interface` 工具。调用时对每个成员跑 purity + `CompileGate`（`go test -vet=all -run=^$`：构建、vet、测试编译，不跑测试），通过后快照工作区并记录 `interface_published{artifact, api_digest}`（`api_digest` = 导出 API 签名摘要），唤醒调度器。同一 attempt 可多次发布（revision 递增，每次发布都是"接口抖动"信号）；attempt 一离开 `running`，接口即被内核撤回。
- **自动发布**。设置 `interface_publication: "staged"` 时，发布者没有手动工具。首段按提示只改接口和编译所需的调用点，允许桩。宿主在第一次提交时自动执行纯度和编译门禁，通过后发布快照及 API 摘要，唤醒下游。同一会话携带原历史进入实现段。首段检查点记作第 0 轮，两段共享总调用预算。首段编译未通过就跳过发布，带诊断继续正常修复。实现改变接口时仍按原协议结算。默认 `manual` 保留 `publish_interface`。
- **推测启动**：调度器只把*空闲*并发槽分给推测启动（不与确定性工作争槽）。下游可推测启动的条件是：其每个被钉住的上游要么已终态（verified），要么有推测来源（已发布接口，或 `provisional` 产物），并且这些钉住构成**一致切面**——每个被钉住的上游自身是基于"下游为其上游钉住的同一版本"构建的（否则下游沙箱里会出现版本错位）。推测基（每个推测钉住的产物 + API 摘要）记在节点上。
- **接口只承诺类型**：推测 attempt 的验收只用编译级门禁（purity + `CompileGate`），通过后进入 `provisional`，而不是 `verified`。`provisional` 节点永远不可发布、不满足任何下游的常规就绪条件，但可以作为更下游的推测来源（流水线式多层推进）。
- **结算（内核确定性后置步骤）**：当一个 provisional 单元的所有单元外上游都已终态，`Apply` 在同一事件内把其 provisional 成员结算为 `reverify_required`：若每个推测基摘要都等于上游最终 API 摘要则计为 *confirmed*，否则（含摘要未知）计为 *mismatched* 并把变化的上游记入 `SpecMisses`。确认即一次 `reverify-only` attempt：对最终上游跑**完整**门禁，零模型调用；若失败转 `stale` 进入修复，修复提示中附带"你推测所基于的接口 → 上游最终 API"的符号级 diff。
- **为什么安全**：推测从不放松验收——节点只能经由一次*非推测*的 attempt（其钉住全部是终态产物，I1）到达 `verified`；I8 禁止 `verified` 节点携带推测基。推测失败的代价被限定为：一次门禁复验 +（必要时）一次带精确 diff 的增量修复。
- **与工作单元的关系**：合并（3.7）与推测是同一类耦合的两种解法——合并用"同一会话"消除交接，代价是丢失并行与上下文膨胀；推测保留并行，代价是接口变化时的返工。`adaptive` 粒度下预测器漏判的"参数穿透"边，正由推测启动 + 结算吸收。
- **评测**：`multirepo_runtime_spec`（per_module + interface_first）、`multirepo_runtime_adaptive_spec`（adaptive + interface_first）与各自的基础臂仅调度方式不同；试验结果记录 `spec_stats`（发布/推测启动/确认/失配）与事件日志派生时间线指标，机制模拟与真模型实测见 [EVAL_REPORT_ORCHESTRATION.md](EVAL_REPORT_ORCHESTRATION.md)。

### 3.9 行为变更分级失效：上游改了，谁真的受影响（`internal/graph/behavior.go` + `internal/runtime/graded.go` + `internal/gate/coverage.go`）
- **问题**：上游出新版本后，保守做法是"所有下游重新验证"，并用导出 API 交集提示风险。它在两个方向上都不对：（1）浪费——上游改了一个没人能到达的函数体，所有下游仍要重跑门禁；（2）不充分——**测试通过不等于没受影响**：函数体、常量值、未导出 helper、经中间仓透传的调用都可能改变下游行为，而下游测试若从未执行到变更处，"绿"不提供任何证据。
- **变更集**（`spec.invalidation = graded`）：对上游模块的每个包级符号（函数/方法体、var/const 定义及常量精确值、类型声明、`init`、包内非 Go 资源文件）计算定义哈希（忽略注释与源码位置的结构化 AST，参数和局部绑定按对象编号）；新旧产物逐符号比较得到*变更集*（含新增及删除的符号）。删除项沿旧版本引用图检查，原先可达的删除项在新版本中无法获取覆盖证据。旧产物 = 下游被验证时钉住的版本；推测下游则为其推测所基于的接口产物，因此"接口桩 → 最终实现"的变化同样被分级。若上游先完成，下游提交推测产物时补做分级，将结果写入节点或单元成员事件的 `confirmation_impacts`，重放时校验推测基和上游终态产物。
- **可达性**：在整个工作区（各仓当前产物 + 上游新版本）上构建符号引用图（`TypesInfo.Uses`），保守建模动态分派（具体调用按选定方法建边，经 SSA 识别的接口转换保留方法集，接口调用保留同名候选）与包级依赖（每个符号依赖本包 `init` 与资源文件）；从下游模块的全部非测试符号出发 BFS，得到下游*能到达*的变更符号及一条解释路径（如 `helper.Leave → core.Bye`），可穿越中间仓。盲区（反射、`unsafe`/`linkname`、非工作区依赖的行为）显式声明。
- **分级与处置**：
  - `none`（无可达变更）：**提前截断**——不跑门禁，直接把下游钉住改到新产物，并在节点上记录 `CutoffRecord{上游, from, to}`；若下游的其他上游仍在变化，则进入 `reverify_required + CutoffPending`，待这些上游终态后由内核后置步骤（或其新产物同样分级为 `none` 时）恢复 `verified`，全程零门禁；
  - `api`（仅可达类型声明变化）：完整门禁复验；
  - `behavior`（可达可执行行为变化）：完整门禁 + **覆盖证据**：以 `-coverpkg=<目标包>` 运行下游测试，要求每个变更函数被执行（变更的是常量/变量时，任一直接使用它的函数被执行即可）。全部覆盖 → `verified`（记 `evidence_covered`）；否则即使测试全绿也转 `needs_attention`，原因中列出未执行的目标与可达路径（"补一个测试，或审阅后批准"），同单元内依赖它的成员一并挂起；
  - `unknown`（分析失败或可达变更没有任何可执行证据目标）：fail-closed，门禁通过后仍需人工审阅。
- `evidence_mode` 默认 `function`。选择 `statement` 后逐一比对新旧 AST 语句，要求每个变化目标的起始行列落在执行过的覆盖块内。常量、删除或没有可定位语句的变更转人工。覆盖只证明执行，无法证明断言质量。
- `evidence_mode: "differential"` 在完整门禁后保留下游候选和其他依赖，恢复每个待查上游最早的旧钉住，基线两次、候选一次执行测试和已批准的可重采样节点级 ChangeSpec 探针。模块负责启动服务，可在条款结果的 `exchanges` 中返回录制代理的调用。逐调用过滤基线噪声，再比较状态、响应及请求。无可用探针时只比较测试。新测试失败进入修复，测试通过但行为有差异、变化可达却未观测到、无法产生证据时均转人工。差异与原始证据保存在 CAS。固定样例仍仅用于独立裁判。
- 缓存按模块内容、上游产物集合和分析范围区分，静态计划还包含拓扑、目标版本和规划约束。缓存只存在进程内，事件记录分析结果，重放无需缓存。
- **合并而非覆盖**：同一节点在复验前累积的多次影响取最高等级、证据目标取并集；后到的较轻变化不能抹掉先前的证据义务。
- **为什么安全**：截断只在"该影响针对的正是当前新产物、节点钉住正是旧产物、节点无未决影响、其余上游均终态且未变"时发生；所有不经门禁的改钉都必须留下记录，由 I9 校验。
- **评测**：`multirepo_runtime_spec_graded` 与 `multirepo_runtime_spec` 仅失效模式不同；`harness eval --revisions` 通过程序化 AST 修订语料与独立差分 Oracle 对比 `conservative` 与 `graded`；试验结果记录 `invalidation_stats`（各等级次数、提前截断、证据覆盖/缺失）与影响分析/门禁耗时，实测见 [EVAL_REPORT_ORCHESTRATION.md](EVAL_REPORT_ORCHESTRATION.md)。

---

## 4. 可检验不变量（纯本地封闭内核）

由 `workflow.CheckInvariants(State)` 在每次状态提交前与 2,000 步随机模型测试中持续校验：
- **I1（传递依赖与绑定一致）**：任何 `verified` 或 `ready_to_merge` 节点的 `PinnedUpstreams[dep]` 必须严格等于其完整传递依赖闭包内各依赖节点当前的 `ActiveArtifactID`，且所有依赖必须处于 `verified` / `ready_to_merge`。
- **I2（发布原子性）**：当 `Release == nil || !Release.InFlight` 时，不存在任何节点停留在 `releasing` 状态；发布失败必完整回滚状态、产物与上游绑定。
- **I3（产物与尝试单调）**：任何 `verified` / `ready_to_merge` 节点必有非空 `ActiveArtifactID`，且 `AgentManaged` 节点 `Attempt > 0`。
- **I4（可合并完整性）**：任何 `ready_to_merge` 节点必已通过 `GOWORK=off` 预测性发布校验且无未解决风险或阻塞依赖。
- **I5（终态一致）**：`ChangeSet.Status == completed` 当且仅当全部 `AgentManaged` 节点均处于 `ready_to_merge`。
- **I6（预算与隔离）**：启用 `budget.Ledger` 时 `Known + Reserved + Unknown <= Limit` 跨崩溃守恒；启用 `MaxTotalModelCalls` 时全局（已落盘准入的）调用不超过上限且未完成节点保底不被抢占；验收禁止直接挂载可写 `GOCACHE`。
- **I7（工作单元原子性）**：多仓工作单元始终凸，重组仅发生在尝试之间，全部成员始终共享同一 attempt，且要么全部 `running`、要么全部不在 `running`。
- **I8（推测不外泄）**：接口只由发布它的、仍在运行的 attempt 持有；`provisional` 节点必有产物与非空推测基，且一旦其单元的上游全部终态就必已结算；`verified` / `ready_to_merge` / `needs_attention` 节点不携带推测基；运行中推测节点的推测基与其钉住一致。
- **I9（不静默改钉）**：任何 `verified` 节点的每个钉住，必须等于其上次经门禁验证时的钉住（`VerifiedPins`）沿截断记录（`Cutoffs`）链式推进的结果；即每一次未经门禁的改钉都有一条 `none` 分级的截断记录作为依据。新截断记录标记 `reachability`，经过门禁的证据事件另记 `function`、`statement` 或 `differential` 和 CAS 引用。
