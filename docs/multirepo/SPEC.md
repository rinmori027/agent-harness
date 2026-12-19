# SPEC：面向多仓库微服务协同改动的 Coding Agent Runtime

> 本文档为 Coding Agent Harness 新主线架构设计的**唯一事实来源（Single Source of Truth）**。
> 核心定位：以确定性的后端运行时，把概率性、不可信的大模型约束在**「过程可信（编排与可靠性）」**与**「结果可信（隔离执行与跨仓验证）」**两条防线之内，完成多仓库 Go 微服务的不兼容升级与协同改造。

---

## 1. 背景、痛点与目标

### 1.1 真实业务场景
在多仓库（Multi-repo）微服务体系中，团队经常面临公共契约（IDL / Proto / 共享类型库）或核心公共 SDK 的**不兼容演进（Breaking Change）**——例如全链路引入必填 `TenantContext`、重构鉴权接口或升级统一错误模型。上游改动通常由基础架构工程师亲自设计并维护在未合入分支 / Draft PR 中，或涉及「顶层契约 → 中间 SDK → 多下游业务微服务」的多层依赖链。

真实研发中的核心困难：
1. **单仓视角失效**：跨仓库影响面排查靠人工/grep 容易漏改；上游改动尚未合入发版时，下游无法直接编译验证；
2. **模型结果不可信**：大模型存在自评宽容、偷改测试断言、漏改跨仓调用方、执行不可信代码时污染宿主机或构建缓存等风险；
3. **长程执行过程不可信**：跨多仓协同运行耗时数十分钟至数小时，中途进程/容器崩溃重跑代价极高；多仓并发存在预算超扣、状态双写及交付出“4 成 1 败”半成品的风险；
4. **长轮次上下文失控**：多仓信息混杂或编译/测试大日志迅速撑爆上下文窗口，导致推理退化或击穿上游 KV Prefix-Cache。

### 1.2 核心设计哲学：双支柱 + 双护栏
本系统围绕**「过程可信 + 结果可信」**两条主线深挖，辅以两个轻量、确定性的支撑模块构成完整闭环：

| 层次 | 定位 | 核心职责 |
| --- | --- | --- |
| **支柱 A · 过程可信（核心深挖）** | **多仓 DAG 编排与执行可靠性** | `ChangeSet` DAG 依序编排与下游并行、单仓步级崩溃恢复（CAS + Event Log）、并发租约与 Fencing、两级硬预算预留、关联 PR 幂等一致交付 |
| **支柱 B · 结果可信（核心深挖）** | **强隔离沙箱与跨仓验证闭环** | 零密钥/断网/限资源 Docker 沙箱、上游只读叠加 + `GOWORK` 跨仓真编译真单测、持久化 `GOCACHE` 加速与生成/验收缓存防投毒隔离、防篡改独立验收门禁与结构化错误诊断 |
| **护栏 1 · 轻入口** | **跨仓静态依赖与符号影响分析** | 基于 `go.mod` + `go/packages` + `go/types` 确定性算出仓库依赖 DAG、导出接口 Diff 与下游符号引用集，拒绝让模型盲目 `grep` 猜范围 |
| **护栏 2 · 轻护栏** | **长轮次上下文防爆与契约隔离** | 按仓隔离上下文（跨仓仅传静态提取的 API Diff 契约）、超大工具输出卸载至 CAS 留摘要句柄、水位检查点压缩并保住恢复后前缀一致 |

### 1.3 验收目标
- **G1 过程可信（编排与恢复）**：严格按依赖拓扑推进，无依赖下游可并行；任意步骤 `SIGKILL` 后可步级续跑不丢已完成进度；并发总预算（已知 + 在途 + 未知）永不超限；多仓交付要么全部过门禁一起进入就绪态，要么安全收口/幂等清理。
- **G2 结果可信（沙箱与验证）**：沙箱内零凭据、零外网、资源受限且越权拦截有实测证据；下游针对上游未合入最新候选代码真实编译/测试通过，且最终补丁零临时 `go.work`/`replace` 污染；独立验收门禁防篡改测试、不复用生成阶段可写缓存。
- **G3 精准变更传播（返工可控）**：当上游节点（如人类维护的 Draft PR）发生二次修订时，基于导出签名变化精准识别受影响下游；未受影响下游 0 次 LLM 调用仅跑快速回归测试，受影响下游基于既有补丁做增量修复。
- **G4 真实闭环验证**：所有机制在本地 4 仓库真实 Go 微服务拓扑上端到端跑通（禁止仅靠纯 Mock 自证），核心机制均配对照组对照数据。

---

## 2. 范围与非目标

**范围内**：
- Go 多仓库微服务生态（`go.mod`、`go.work`、`go/packages`、`go/types`）
- 两种 DAG 节点模式：`External`（人类维护的上游未合入分支/快照）与 `AgentManaged`（Runtime 调度 Agent 改造）
- 跨仓静态依赖分析、导出 API 签名提取与 Diff、下游符号引用分析
- `ChangeSet` DAG 编排、状态持久化、步级恢复、并发租约与 Fencing、两级硬预算账本
- Docker 隔离沙箱（含只读上游叠加、`GOWORK` 临时覆盖、`GOMODCACHE` 只读复用、`GOCACHE` 生成/验收隔离）
- 独立验收门禁（测试防篡改、范围保护、跨仓真编译/真单测、结构化诊断反馈）
- 轻量上下文护栏（大输出 CAS 卸载 + `read_artifact` 工具 + 水位检查点压缩）
- 窄接口 Git Forge 交付（本地真实 Git 仓库 + 可插拔 Mock/Gitea PR 适配器，实现幂等创建与取消清理）

**明确非目标（防范围膨胀）**：
- 不做多语言通用重构平台（不做 TS/Java/Python 静态分析）
- 不替代人类做顶层公共 API 架构拍板（下游 Agent 禁止擅自修改上游公共库，发现缺口上报 `UpstreamGap` 挂起待人决策）
- 不将通用多租户 LLM 商业网关（多 Key 路由、复杂多维限流算法对比、Redis 集群运维）作为本项目主线（模型调用通过干净的出站凭据隔离适配层完成即可）
- 不做完整企业 CI/CD、Web UI 或重型 IDE 语义索引服务（如替代 Sourcegraph）

---

## 3. 系统架构与核心数据流

```text
输入：ChangeSet 规格 + 多仓库清单（含人类维护的上游 External 分支）
        │
        ▼
┌─────────────────────────────────────────────────────────────┐
│  [护栏 1] 跨仓静态分析引擎 (internal/multirepo/graph)         │
│  · 解析 go.mod 构建仓库依赖 DAG                               │
│  · go/packages + go/types 提取导出签名、API Diff、下游引用集   │
└────────────────────────────┬────────────────────────────────┘
                             │ 拓扑图 + 影响面 + 变更契约
                             ▼
┌─────────────────────────────────────────────────────────────┐
│  [支柱 A · 过程可信] ChangeSet DAG 编排与可靠控制面            │
│  (internal/orchestrator + internal/dist/store + budget)     │
│  · 外层 DAG 状态机：pending→ready→running→verified→stale     │
│  · 无依赖下游多 Worker 并行（MySQL 租约 + epoch Fencing）     │
│  · 两级硬预算前置预留（ChangeSet 级 + RepoNode 级）           │
│  · 单仓 Append-Only Event Log + CAS 步级持久化与 SIGKILL 恢复 │
│  · 跨仓关联交付（统一 ChangeSet-ID 幂等建 Draft PR / 清理）   │
└──────────────┬──────────────────────────┬───────────────────┘
               │ 派发单仓执行              │ [护栏 2] 上下文护栏
               │                          │ · 按仓隔离 + 契约前缀
               │                          │ · 大输出卸载至 CAS
               ▼                          │ · 水位检查点压缩
┌─────────────────────────────────────────────────────────────┐
│  [支柱 B · 结果可信] 隔离叠加沙箱与独立验证闭环                │
│  (internal/execution + internal/repotools + internal/verify) │
│  · Docker 强隔离（无网、只读根、零密钥、CPU/Mem/PID 限额）    │
│  · 上游候选快照 :ro 挂载 + 宿主生成 GOWORK（不动下游 go.mod） │
│  · 共享只读 GOMODCACHE + 独占 GOCACHE（生成/验收严格隔离）    │
│  · 独立验收门禁：校验受保护测试与范围 + 全新/只读缓存复验      │
│  · 结构化编译/测试诊断回喂 Agent 自我修复                     │
└─────────────────────────────────────────────────────────────┘
```

---

## 4. 核心领域模型与状态机

### 4.1 五个核心实体
1. **`ChangeSet`（跨仓变更集）**
   - `id`, `spec_sha256`, `title`, `status (running | awaiting_review | ready_to_merge | failed | canceled)`, `budget_limit`, `created_at`
2. **`RepoNode`（DAG 中的单个仓库节点）**
   - `changeset_id`, `repo_id`, `module_path`, `mode (external | agent_managed)`, `deps []repo_id`
   - `state`: `pending | ready | running | verified | stale | blocked | pr_drafted | failed`
   - `epoch`（单调递增值，防止僵尸 Worker 双写）、`lease_owner`, `lease_expires_at`
   - `active_artifact_id`（当前最新通过验证的产物）、`bound_upstreams map[repo_id]artifact_id`（当前验证所基于的上游版本快照）
3. **`RepoArtifact`（不可变阶段产物）**
   - `id`, `repo_id`, `base_commit`, `patch_blob_sha`（相对 `base_commit` 的干净 `git diff`）, `tree_snapshot_sha`（CAS 工作区树）
   - `exported_api_sig_sha`, `exported_symbols`（结构化导出签名清单）, `migration_contract`（面向下游的紧凑变更摘要）
4. **`SessionEvent`（单仓 Append-Only 事件流）**
   - `node_id`, `seq`, `epoch`, `kind (step_start | llm_reply | tool_call | tool_result | compaction | gate_result)`
   - `payload_json` 或 `blob_ref`（超阈值输出直接存 CAS hash）、`prev_hash`, `event_hash`
5. **`DeliveryIntent`（外部 PR 交付意图）**
   - 在 `(changeset_id, repo_id)` 上唯一；记录确定性分支名 `harness/<changeset_id>/<repo_id>`、`artifact_id`、`pr_id`、`status (pending | drafted | ready | closed)`，用于幂等创建、更新与失败/取消时清理。

### 4.2 双层状态机与核心协议

#### 协议 A：DAG 推进与上游二次修订传播（过程可信）
1. **入队与就绪**：所有 `deps` 均已处于 `verified` 或 `pr_drafted` 的 `AgentManaged` 节点自动进入 `ready`，由空闲 Worker 通过 MySQL `FOR UPDATE SKIP LOCKED` 领取（持有 `(node_id, epoch)` 租约）。
2. **上游外部节点更新（如人类向 Draft PR 推送新 commit）**：
   - 生成上游新的 `RepoArtifact(v2)`，与旧版 `v1` 计算 `ExportedAPIDiff`（增/删/改的导出符号集合 `ChangedSymbols`）；
   - 遍历所有依赖该上游且已完成（`verified`/`pr_drafted`）的下游节点 `D`：
     - 查静态引用表 `UsedSymbols(D, U)`：
     - 若 `ChangedSymbols ∩ UsedSymbols(D, U) == ∅`：直接触发**无 LLM 快速回归验证**（挂载上游 `v2` 在验收沙箱跑 `go test ./...`）；通过则原子更新 `D.bound_upstreams`，**0 次 LLM 消耗**；失败才降级为 `stale`；
     - 若交集非空：将 `D` 置为 `stale` 并保留 `D` 既有 `active_artifact` 补丁，唤醒后以「既有补丁 + 上游 `v2` 只读挂载 + 增量 API Diff + 新报错」执行**增量修复**。
3. **下游发现上游接口缺口**：
   - 下游 Agent 严禁修改只读挂载的上游代码；可调用受限工具 `report_upstream_gap(reason, suggested_api)` 将节点置为 `blocked`，暂停释放算力并上报人工介入。

#### 协议 B：跨仓叠加沙箱与防投毒验证（结果可信）
1. **生成阶段（可写工作区 + 独占可写 `GOCACHE`）**：
   - 为本次执行实例化 `(node_id, epoch)` 隔离目录（由基线 commit + 既有补丁或最后提交快照还原），避免僵尸 Worker 污染；
   - 将所有 `deps` 对应的上游最新 `RepoArtifact` 工作区以 `:ro` 挂载进容器 `/deps/<repo_id>`；
   - 宿主在容器外生成只读 `go.work`（`use /workspace/<repo_id>` + `use /deps/<dep>...`），以 `:ro` 挂载并通过 `GOWORK=/var/run/harness/go.work` 注入容器，**不改写下游仓库自身的 `go.mod`**；
   - 挂载只读共享 `GOMODCACHE`（离线解析第三方依赖）与每节点独占的持久化 `GOCACHE`（预检查容量配额），容器内全程 `--network=none --read-only --cap-drop=ALL --user=65534:65534` 且零环境变量密钥。
2. **独立验收阶段（独立门禁，防作弊 + 防缓存投毒）**：
   - Agent 宣称完成后，由可信宿主执行独立验收门禁（不信任 Agent 此前宣称的测试通过结果）：
     - **缓存隔离**：严禁复用生成阶段可写 `GOCACHE`——验收容器仅使用全新 `tmpfs` 缓存或只读挂载的可信预热缓存（`PersistentGoCacheReadOnly=true`）；
     - **防篡改检查**：校验受保护路径（如冻结的验收测试、非目标模块文件）未被修改，并验证候选 `git diff` 不含临时 `go.work`/`replace` 污染；
     - **跨仓真编译与真测试**：挂载最新上游只读快照 + `GOWORK` 执行完整 `go build ./...`、`go vet ./...`、`go test ./...`；
     - **结构化判定与反馈**：依据 `quality.Policy` 绑定 `(SpecSHA, BaselineSHA, CandidateSHA)` 输出 `ReadyForReview` / `NeedsAttention` / `Rejected`；未通过且未耗尽预算时，将结构化诊断（文件、行号、编译/测试失败项、违例规则）回喂 Agent 下一轮修复。

#### 协议 C：单仓步级持久化与轻量上下文护栏
1. **原子提交顺序**：先落新增工作区/大输出 blob 至不可变 CAS 并 `syncDir`，再在带 `epoch` Fencing 的事务中追加 `SessionEvent` / 更新步进指针（先对象后日志，防止悬空引用）。
2. **大输出卸载**：单次命令或工具输出超过阈值（默认 `4 KiB`）时，完整原文写入 CAS 对象存储，返回给模型的是「结构化编译/测试错误提取 + 头尾截断 + `artifact_sha`」，模型可通过 `read_artifact(sha, offset, limit, grep)` 按需检索。
3. **跨仓隔离与检查点压缩**：每个 `RepoNode` 独立 Session，系统前缀冻结「System Prompt + Tools + 上游 `MigrationContract`」；历史事件只追加不改写以维持 KV Prefix-Cache；仅当估算上下文超阈值（如 70% 窗口）时，在安全 Turn 边界（不割裂 `tool_call`/`tool_result`）生成结构化 `CompactionCheckpoint`（目标、已改文件、已过检查、剩余报错）并开启新稳定前缀；崩溃恢复重建上下文与原序列字节级一致。

#### 协议 D：协同一致交付
- 每个 `verified` 节点经由 `DeliveryIntent` 幂等推送确定性分支并建 Draft PR（描述中互链 `ChangeSet-ID` 与依赖顺序）；
- 仅当 `ChangeSet` 内全部必选 `RepoNode` 均处于 `pr_drafted` 且绑定最新一致的上游产物版本时，批量将关联 PR 标记为 `ready_to_merge`；
- 若核心节点 `failed` 或人工取消，按 `ChangeSet-ID` 幂等关闭所有关联 Draft PR 并回收临时工作区与孤儿 CAS 对象。

---

## 5. 正确性不变量（全部可自动化检验）

| 编号 | 支柱 | 不变量 | 自动检查方式 |
| --- | --- | --- | --- |
| **P1** | 过程可信 | **DAG 拓扑与版本一致**：下游开始/验收所绑定的上游产物均为已验证态，且最终交付时全图上游绑定版本一致无陈旧依赖 | 离线核对 `repo_nodes` 与 `repo_artifacts` 绑定图 |
| **P2** | 过程可信 | **单一写者与步级原子**：同一 `(node_id, seq)` 最多提交一次，`epoch` 单调不减，崩溃恢复后的工作区与日志哈希严格一致 | 扫描事件日志 + CAS 树哈希校验（沿用现有校验器） |
| **P3** | 过程可信 | **预算守恒**：跨多仓并发的已知消耗 + 在途预留 + 崩溃未知占用之和永不超过 `ChangeSet` 与单节点预算上限，重复结算不重复释放 | 核对两级预算账本与全部模型调用轨迹 |
| **P4** | 过程可信 | **交付幂等与一致收口**：每个 `(changeset_id, repo_id)` 至多创建一个有效 PR；任一节点未达标时整体绝不进入 `ready_to_merge` | 核对 `delivery_intents` 与 Forge/Mock PR 日志 |
| **R1** | 结果可信 | **沙箱隔离与零污染**：容器无网、无宿主机/环境密钥泄露、禁止写只读上游挂载、验收阶段不复用生成阶段可写 `GOCACHE` | 真实 Docker 越权用例集（扩展现有 P4 13 项 + 跨仓只读保护用例） |
| **R2** | 结果可信 | **补丁纯净与真编译通过**：产出补丁不含临时 `go.work`/`replace`，在干净环境中叠加对应上游版本后全量编译与单测通过 | 独立验收沙箱离线重放补丁检查 |
| **R3** | 结果可信 | **防作弊与精准传播**：篡改受保护测试的候选 100% 被门禁拦截；上游非破坏性二次修改触发下游 0 次 LLM 调用 | 变异体测试 + 上游修订对照实验 |

---

## 6. 关键设计决策（含否决方案与推翻条件）

### D1：未发版上游跨仓联调采用 `GOWORK` 只读覆盖，而非修改下游 `go.mod`
- **选项**：(a) 修改下游 `go.mod` 添加 `replace` 提交前再删；(b) 启动本地临时 GOPROXY 打包发布假版本；(c) 上游快照 `:ro` 挂载 + 宿主在容器外生成只读 `GOWORK` 文件注入环境变量
- **选定 (c)**：零污染下游 git 工作区，天然离线兼容 `--network=none`，无须维护假版本号与代理服务。
- **推翻条件**：下游改造本身需要同时升级 `go.mod` 中显式主版本路径（如 `/v2`）导致 `go.mod` 必须变更时，仍由 `GOWORK` 负责本地模块解析，仅在下游 `go.mod` 写入目标版本声明并在验收时核对。

### D2：导出签名比对采用 Go 原生 `go/packages` + `go/types`，而非纯文本 diff 或正则
- **选定**：纯文本 diff 无法区分“修改函数体内实现/注释”与“破坏导出接口签名”，会导致大量无意义下游重跑；`go/types` 能精确提取包级导出类型/函数/方法签名及下游实际引用符号集。
- **推翻条件**：未来需扩展非 Go 语言时，抽象 `LanguageAnalyzer` 接口改接对应语言 LSP。

### D3：协调状态存储收口为统一存储接口（MySQL 为分布式默认，单机可选本地事务存储），消除双轨存储割裂
- **现状问题**：仓库目前同时存在单机 `stepresume/JournalCASStore`（本地日志+独立 `budget.json`）与分布式 `dist/store`（MySQL `step_log` + 本地 `dist/cas`），且 `ClaimTask` 存在 `OR` + 动态函数 `ORDER BY` 导致索引失效。
- **选定**：
  1. 统一不可变大对象抽象 `BlobStore`（CAS 文件系统实现，预留 S3/MinIO 适配接口），同时服务工作区快照、补丁与大工具输出卸载；
  2. 分布式模式下，将 `ChangeSet`、`RepoNode` 租约、`SessionEvent` 指针、两级 `BudgetLedger`、`DeliveryIntent` 统一收口进 MySQL 同一事务域，彻底消除跨文件非原子窗口；
  3. 同步修复历史 `ClaimTask` 性能隐患：租约过期回收与 `pending/ready` 领取解耦，静态预计算排序键走索引扫描。

### D4：安全执行与构建缓存隔离直接继承并扩展现有 `internal/execution`
- **选定**：将 `execution.Request.ReadOnlyDirs []string` 升级为带显式容器挂载名的 `ReadOnlyMounts []Mount`（避免多仓目录同名冲突），并新增 `GoWorkFile`（只读挂载）与 `ReadOnlyGoModCacheDir`（只读共享模块缓存），继续严格保持 `PersistentGoCacheReadOnly` 在验收阶段的防投毒红线。

### D5：通用 LLM 商业网关退居可选出站凭据代理，不再作为本系统核心叙事
- **选定**：Worker 沙箱内依然零密钥（模型请求统一由宿主机/代理侧发起）；若多 Worker 并发需共享上游配额，可直接作为可选代理挂载现有 `cmd/llmgateway`（但需修复其内存审计与 Redis `res_key` 无限膨胀后再用于长跑）。本 SPEC 的主线验证不以限流算法压测为核心。

---

## 7. 验证靶场与对照实验设计

在 `scenarios/multirepo/` 下构建 **4 仓库真实 Go 微服务靶场**（全部为独立 Git 仓库，带真实业务逻辑与单测）：
- **`platform-idl`**（`External` 根节点）：公共请求上下文 `RequestContext` 与错误码类型
- **`platform-sdk`**（`AgentManaged` 或 `External`）：封装 `Client.Call()` 与 `Client.Stream()` 中间件，依赖 `platform-idl`
- **`order-svc`**（`AgentManaged`）：订单微服务，**仅依赖 `Client.Call()`**
- **`billing-svc`**（`AgentManaged`）：账单微服务，**同时依赖 `Client.Call()` 与 `Client.Stream()`**

核心对照实验：
1. **E1 跨仓协同端到端对照**：同一不兼容变更（全链路引入必填 `TenantContext` 与错误码升级），对比「无跨仓依赖图 & 无 `GOWORK` 叠加」vs「完整 Runtime」的跨仓真实编译通过率、漏改率、总轮次与成本；
2. **E2 上游二次修订精准传播**：向 `platform-sdk` 注入两次修订——① 纯内部实现改动；② 仅修改 `Client.Stream()` 签名。验证 `order-svc` 命中 **0 次 LLM 快检通过**，`billing-svc` 命中 **`stale` 保留补丁增量修复**，对照从头重跑统计轮次与 Token 节省；
3. **E3 沙箱防逃逸与防缓存投毒**：延续并扩展 P4 越权用例，验证下游容器无法篡改只读挂载的上游代码、无法通过生成阶段 `GOCACHE` 投毒验收结果、篡改受保护单测 100% 被门禁拒绝；
4. **E4 崩溃恢复与跨仓交付一致性**：在多下游并行执行中途 `SIGKILL` Worker、模拟部分节点失败与 PR 创建响应丢失，验证 P1–P4 零违反、预算守恒、无重复 PR 且失败可安全清理；
5. **E5 轻量上下文护栏消融**：制造长编译报错与多轮修复，对比「裸拼接」vs「CAS 卸载 + 检查点压缩」的溢窗率、真实 `CacheHitTokens` 命中率与总输入成本。

---

## 8. 现有仓库模块去留与重构映射表

以下覆盖当前仓库 `cmd/`、`internal/`、`scenarios/`、`docs/` 下的**全部模块**，明确新定位下的角色与改动方向：

### 8.1 `internal/` 核心包映射

| 现有模块 | 处置分类 | 新定位下的角色与具体重构说明 |
| --- | --- | --- |
| `internal/execution` | **核心保留并小幅增强**（支柱 B） | 保留全部 Docker 安全隔离、资源归属（`Owner`）与 `GOCACHE` 防投毒机制；增强 `Request`：将 `ReadOnlyDirs` 扩展为具名 `ReadOnlyMounts`、新增只读 `GoWorkFile` 与只读 `ReadOnlyGoModCacheDir` 支持离线跨仓编译 |
| `internal/quality` | **核心保留并扩展**（支柱 B） | 保留证据绑定判定模型（`Policy` / `Check` / `Finding` / `ReadyForReview`）；扩展跨仓验收规则（检查 `go.work`/`replace` 零污染、上游产物哈希绑定、受保护测试防篡改） |
| `internal/repotools` | **核心保留并增强**（支柱 B + 护栏 2） | 保留 `Workspace` + `ReadOnlyRoots` + `ProtectedPaths` + `GoCheck` 受限工具边界；新增：`read_artifact`（按行/正则读取 CAS 卸载的大输出）、跨仓只读查询工具（接静态分析引擎）与 `report_upstream_gap` |
| `internal/agent` | **核心保留并演进**（单仓循环） | 保留 `Loop`、`Model`、`ToolExecutor`、`Usage`（已含 `CacheHitTokens`）与 `Continuation`；解耦「原始事件流写入」与「发送给模型的上下文投影」，支持水位触发 `CompactionCheckpoint` 与大工具输出自动卸载 |
| `internal/deepseek` | **直接复用** | 保留 OpenAI 兼容模型客户端与 `CacheHitTokens` 解析；按需补充流式/超时取消支持 |
| `internal/budget` | **演进整合**（支柱 A） | 保留 ADR-006 的核心语义（调用前前置预留、未知消耗保守占用、两级上限：`ChangeSet` + `RepoNode`）；将存储层抽象出 `LedgerStore` 接口，分布式模式落 MySQL 与事件/租约同库强一致 |
| `internal/dist/store` | **演进升级为控制面存储**（支柱 A） | 保留 MySQL 8.4 事务租约、`epoch` Fencing、`clientFoundRows`/`time_zone` 规范及 `INSERT IGNORE` 防 `supremum` 死锁设计；扩展表结构承载 `changesets`、`repo_nodes`、`repo_artifacts`、`session_events`、`delivery_intents`；**重构 `ClaimTask`**（租约回收解耦 + 静态排序键走索引，消除 `OR` + `filesort`） |
| `internal/dist/worker` | **演进接入真实执行器**（支柱 A） | 保留进展门控心跳、`selfFenceHorizon` 自熔断与 PR 意图对账；**补齐最大断层**：收紧单次 `RenewLease` 超时，把 `StepExecutor` 真正接到 `agent.Loop` + `execution.Docker` + `quality` 门禁，不再只跑 mock |
| `internal/stepresume` + `internal/dist/cas` | **合并收口**（支柱 A + 护栏 2） | **消除两套 CAS 重复建设**：统一抽为 `internal/cas`（`BlobStore` 接口，本地 FS 原子落盘 + `mtime/size` 缓存，服务于工作区快照、补丁、大工具输出卸载）；保留 `JournalCASStore` 的 `SIGKILL` torn-tail 自愈协议作为单机无 MySQL 模式的事件存储实现 |
| `internal/trace` | **合并收口** | 与 `SessionEvent` Append-Only 事件流统一，避免单次运行同时维护两套日志结构；保留离线回放与失败归因能力 |
| `internal/runlimit`、`internal/task`、`internal/writer` | **直接复用** | 保留单任务/单步截止时间控制、基础路径校验与进程排他文件锁（供 `repotools` 与 `stepresume` 使用） |
| `internal/dist/verify` | **保留验证工具** | 复用 `MockPRServer`、`TCPFaultProxy` 与离线不变量检查器模式服务新靶场 E4 |
| `internal/audit`、`internal/recovery`、`internal/campaign`、`internal/dist/quota`、`internal/dist/chaos`、`internal/gateway` | **已归档出本分支（保留于 `v1-legacy-snapshot`）** | 旧单机批次/审计栈、MySQL 单行限流、纯 Mock 混沌入口与独立 LLM Gateway 已随 `v2/multirepo-runtime` 收敛清理移出工作区；保留其有效设计思想与历史证据在 Git Tag 中备查 |

### 8.2 新增核心包（精简且职责单一）

| 新增包 | 所属定位 | 核心职责 |
| --- | --- | --- |
| `internal/multirepo/graph` | 护栏 1（轻入口） | `go.mod` 依赖解析、DAG 构建、基于 `go/packages` + `go/types` 的导出 API 签名提取、API Diff 与下游符号引用分析 |
| `internal/orchestrator` | 支柱 A（过程可信） | `ChangeSet` DAG 编排器、节点状态机、上游修订签名比对与 `stale` 精准传播、跨仓一致交付与失败清理 |
| `internal/contextmgr` | 护栏 2（轻护栏） | Event Log → 模型上下文投影、大工具输出自动卸载至 `internal/cas`、安全 Turn 边界的 `CompactionCheckpoint` 压缩 |
| `internal/verifier` | 支柱 B（结果可信） | 跨仓叠加工作区准备（上游 `:ro` + `GOWORK`）、独立验收门禁驱动（`PersistentGoCacheReadOnly` + 补丁纯净度 + 测试防篡改）与结构化编译/测试错误提取 |

### 8.3 `cmd/`、`scenarios/` 与 `docs/` 映射

| 路径 | 处置 | 说明 |
| --- | --- | --- |
| `cmd/harness` | **保留并升级为主入口** | 新增多仓子命令（如 `harness multirepo plan / run / status / resume / deliver`）及 `harness worker` 真正驱动多仓节点执行，保留旧单机命令兼容 |
| `cmd/distchaos`、`cmd/llmgateway`、`cmd/stepbench`、`scenarios/rpcx` | **已归档出本分支（保留于 `v1-legacy-snapshot`）** | 历史评测负载、压测入口与独立网关已移出新分支工作区，保持仓库聚焦 |
| `scenarios/multirepo`（新增） | **新主线核心靶场** | 4 仓真实 Go 微服务靶场（`platform-idl` → `platform-sdk` → `order-svc` & `billing-svc`），附确定性故障与修订场景 |
| `README.md`、`docs/README.md` | **已收敛更新** | 以「过程可信 + 结果可信的多仓库微服务协同改造 Runtime」统一入口与有效 ADR 索引 |
| `docs/multirepo/SPEC.md` | **新主线唯一事实来源** | 本文档；历史实验日志与旧规格保留于 `v1-legacy-snapshot` |

---

## 9. 分阶段实施路线（每阶段皆有可验证实证）

1. **M1：4 仓真实靶场 + 跨仓静态分析引擎（`scenarios/multirepo` + `internal/multirepo/graph`）**
   - 搭建 4 个真实 Go 微服务 Git 仓库及各自单测；
   - 实现 `go.mod` DAG 推导、`go/types` 导出 API 签名提取、API Diff 与下游符号引用分析；
   - 验收：离线输入上游分支变化，100% 精准输出受影响仓库拓扑、`ChangedSymbols` 以及 `order-svc` vs `billing-svc` 的差异化引用集合。
2. **M2：跨仓叠加沙箱 + 独立验收闭环（支柱 B 落地，`internal/execution` + `internal/verifier`）**
   - 升级 `internal/execution/docker.go` 支持具名 `ReadOnlyMounts`、只读 `GoWorkFile` 与只读 `GOMODCACHE`；
   - 实现生成阶段与独立验收阶段（`PersistentGoCacheReadOnly` + 补丁纯净校验 + 受保护测试校验 + 结构化报错提取）闭环；
   - 验收：单仓 + 跨仓 4 仓真实编译/单测在 `--network=none` 容器内通过；E3 越权与缓存投毒对照全拦截。
3. **M3：ChangeSet DAG 编排 + 真实端到端跑通 + 轻量上下文护栏（支柱 A + 护栏 2 落地）**
   - 统一 `internal/cas`，打通 `internal/orchestrator` + `internal/dist/store`（修复 `ClaimTask` 索引）+ 真实 `agent.Loop` + `internal/contextmgr`（大输出卸载与检查点压缩）；
   - 验收：端到端跑通 E1（4 仓不兼容升级真实改造）与 E5（上下文护栏消融数据）。
4. **M4：上游修订精准传播 + 崩溃恢复与协同一致交付（完整闭环与文档收口）**
   - 落地 `ExportedAPIDiff` 传播（0-LLM 快检 vs `stale` 保留补丁增量修复）、两级预算落库与 `DeliveryIntent` 关联 Draft PR 幂等创建/清理；
   - 验收：E2（上游两次修订对照）与 E4（并行中途 `SIGKILL` 恢复 + PR 幂等/回滚）全部通过 P1–P4 / R1–R3；重写根目录 `README.md`。
