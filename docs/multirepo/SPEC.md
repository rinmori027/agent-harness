# SPEC：多仓库 Go 微服务改造运行时

> 本文档为当前分支 `v2/multirepo-runtime` 的架构设计说明。实现过程中如有方案调整或推翻，须同步更新本文档。

---

## 1. 背景与目标

### 1.1 要解决的问题
在多仓库 Go 微服务项目里，公共契约（IDL / 共享类型）、基础 SDK 或核心业务服务接口发生不兼容升级（例如全链路引入必填 `TenantContext`、在服务间 HTTP 接口新增必填租户 Header、重构错误类型）时，改动会沿着编译依赖和服务调用关系波及多个下游仓库。通常上游改动由工程师维护在未合入分支 / Draft PR 中，或涉及「顶层契约 → 中间 SDK → 被调服务 → 调用方服务」的多层依赖。

直接用单仓或无约束的 Coding Agent 处理这类任务，会卡在 5 个具体问题上：
1. **跨仓关系与联调缺失**：单仓视角看不到下游调用点，且只看 `go.mod` 看不到服务间 HTTP/RPC 调用契约（两仓各自单测全绿，但联调或新旧版本混跑时仍会报错）；上游未发版前下游也无法离线编译联调。
2. **执行隔离与防作弊不足**：Agent 运行不可信代码，可能改写上游快照、污染缓存或泄露密钥；验收若只看 `go test` 退出码，容易被 `TestMain`/`init()` `os.Exit(0)` 或 `t.Skip` 绕过，而把仓内所有测试锁死又会和破坏性接口升级自相矛盾。
3. **交付态与真实 CI 脱节**：只在 `GOWORK` 叠加态测过，下游 `go.mod` 仍指向旧版本，合入 PR 后真实 CI（`GOWORK=off`）仍会编不过。
4. **长任务过程与并发控制脆弱**：进程中断重跑代价高；并发改造时，上游二次修订可能影响正在执行或已完成的下游节点，僵尸 Worker 也可能在推送阶段制造竞争。
5. **多轮报错撑爆上下文**：编译与测试日志动辄数 MB，直接拼进历史会迅速溢窗并破坏前缀缓存命中。

### 1.2 系统目标
把跨仓库改造拆成 5 个单职责模块（其中 **多仓编排**、**沙箱执行** 与 **独立验收** 作为主攻深度，**依赖分析** 与 **上下文管理** 保持简洁确定）：

1. **依赖分析（轻）**：解析 `go.mod` 编译依赖与显式服务拓扑（HTTP/RPC 调用边），结合 `go/packages` 与 `go/types` 计算仓库 DAG、上游导出签名/常量值 Diff 与下游调用点。
2. **多仓编排（重）**：按 DAG 调度多仓改造与无依赖并发，通过 MySQL 租约、步级事件日志、领取期上游快照固定、两级预算预留、统一带 `epoch` 校验的推送出口（`DeliveryProxy`）与两阶段发布流，保证可续跑、不双写、不超预算、交付前主干与上游版本一致。
3. **沙箱执行（重）**：在断网、零密钥 Docker 容器中只读挂载上游快照，开发联调期通过只读 `GOWORK` 离线编译测试，发布复验期切换 `GOWORK=off` + 只读 `GOMODCACHE` 验证真实 CI 状态，严格隔离生成与验收 `GOCACHE`。
4. **独立验收（重）**：区分三类测试（冻结隐藏验收测试、可适配仓内测试、新增测试）；解析 `go test -json` 校验基线通过集合不缺失不跳过；检查补丁纯净度；执行跨服务进程联调与新旧版本混跑检查；提取结构化报错回喂修复。
5. **上下文管理（轻）**：单仓独立会话，跨仓注入静态提取的上游变更契约与受影响调用点；大输出落 CAS 留摘要和按需读取句柄，超水位时在安全 Turn 边界压缩。

---

## 2. 范围与边界

**范围内**：
- Go 多仓库微服务（`go.mod` 编译边 + 显式服务拓扑 HTTP/RPC 调用边、`go.work`、`go/packages`、`go/types`）
- 两种 DAG 节点：`External`（人工维护的上游分支，经 `IngestExternalSnapshot` 校验后入图）与 `AgentManaged`（由运行时调度 Agent 改造）
- 静态依赖图、导出 API 签名与常量值 Diff、下游调用点分析（用于上下文注入与语义风险提示）
- `ChangeSet` DAG 调度、领取期上游版本固定（`pinned_upstreams`）、步级持久化恢复、两级硬预算账本、统一 `DeliveryProxy` 推送防竞争
- Docker 隔离沙箱（上游 `:ro` 挂载、只读 `GOWORK`、只读 `GOMODCACHE`、`GOCACHE` 生成/验收隔离、`GOWORK=off` 发布复验）
- 独立验收门禁（三类测试分层、基线 `go test -json` 通过集合核对、补丁纯净检查、跨服务联调与新旧版本混跑检查）
- 轻量上下文管理（大输出 CAS 卸载 + `read_artifact` 工具 + 水位检查点压缩）

**明确边界与非目标**：
- **CAS 部署边界**：统一 `internal/cas` 保留 `BlobStore` 接口抽象，当前阶段实现为本地文件系统，**仅声明支持单机多进程共享磁盘恢复**；如需跨机故障转移，须将 `BlobStore` 替换为共享对象存储（如 S3/MinIO），当前阶段不宣称跨机恢复。
- 不做多语言通用重构（聚焦 Go）。
- 不由下游 Agent 擅自修改上游公共库（发现接口缺口上报 `UpstreamGap` 挂起待人决策）。
- 不把通用多租户 LLM 限流网关作为本项目主线（模型请求统一经宿主发起，沙箱零密钥）。
- 不做完整企业 CI/CD 或 Web UI。

---

## 3. 系统结构与数据流

```text
输入：ChangeSet 规格 + 多仓库清单（含 External 上游与服务拓扑 topology.json）
        │
        ▼
┌─────────────────────────────────────────────────────────────┐
│  依赖分析 (internal/multirepo/graph)                         │
│  · 解析 go.mod 编译边 + 显式服务拓扑调用边，构建仓库 DAG       │
│  · go/packages + go/types 提取导出签名/常量值 Diff 与调用点   │
└────────────────────────────┬────────────────────────────────┘
                             │ 拓扑 + 迁移契约 + 调用点与风险提示
                             ▼
┌─────────────────────────────────────────────────────────────┐
│  多仓编排 (internal/orchestrator + dist/store + budget)      │
│  · 领取任务时固定 pinned_upstreams；提交时校验 epoch 与版本   │
│  · 上游修订：一律先重跑验收，失败转 stale，通过且有交集标风险 │
│  · 两级预算前置预留（ChangeSet 级 + RepoNode 级）             │
│  · 单仓 Append-Only Event Log + 本地共享盘 CAS 步级恢复       │
│  · 统一 DeliveryProxy（校验 epoch 推送）与两阶段发布复验      │
└──────────────┬──────────────────────────┬───────────────────┘
               │ 派发单仓任务              │ 上下文管理 (contextmgr)
               │                          │ · 按仓隔离 + 契约/调用点
               │                          │ · 大输出卸载至 CAS
               ▼                          │ · 水位检查点压缩
┌─────────────────────────────────────────────────────────────┐
│  沙箱执行 (internal/execution + internal/repotools)          │
│  · Docker 隔离（断网、只读根、零密钥、CPU/Mem/PID 限额）       │
│  · Draft 期：上游 :ro 挂载 + 只读 GOWORK（不动下游 go.mod）    │
│  · Release 期：上游发版升 go.mod 后 GOWORK=off + RO MODCACHE │
│  · 每仓独占 GOCACHE，生成与验收阶段严格隔离                   │
└────────────────────────────┬────────────────────────────────┘
                             │ 候选补丁
                             ▼
┌─────────────────────────────────────────────────────────────┐
│  独立验收 (internal/verifier + internal/quality)             │
│  · 三类测试：注入隐藏冻结测试 + 核对基线 go test -json 集合   │
│  · 补丁纯净检查（无临时 go.work / 本地 replace）              │
│  · 跨服务真实联调 + 新旧版本混跑兼容性检查                    │
│  · 结构化编译/测试/联调报错回喂 Agent 修复                    │
└─────────────────────────────────────────────────────────────┘
```

---

## 4. 核心数据模型与协议

### 4.1 五个核心实体
1. **`ChangeSet`**：一次跨仓改造任务，`id`、`spec_sha256`、`title`、`status (running | awaiting_review | publishing | ready_to_merge | failed | canceled)`、`budget_limit`、`created_at`。
2. **`RepoNode`**：DAG 中的单个仓库节点，`changeset_id`、`repo_id`、`module_path`、`mode (external | agent_managed)`、`compile_deps[]`、`runtime_deps[]`、`state (pending | ready | running | verified | reverify_required | stale | blocked | pr_drafted | publishing | ready_to_merge | failed)`、`epoch`、`lease_owner`、`lease_expires_at`、`base_commit`、`active_artifact_id`、`pinned_upstreams{}`、`bound_upstreams{}`。
3. **`RepoArtifact`**：不可变阶段产物，`id`、`repo_id`、`base_commit`、`patch_blob_sha`、`tree_snapshot_sha`、`exported_api_sig_sha`、`exported_symbols`、`migration_contract`、`verification_mode (gowork_overlay | gowork_off_release)`。
4. **`SessionEvent`**：单仓 Append-Only 事件流，`node_id`、`seq`、`epoch`、`kind (step_start | llm_reply | tool_call | tool_result | compaction | gate_result)`、`payload_json` / `blob_ref`、`prev_hash`、`event_hash`。
5. **`DeliveryIntent`**：外部交付记录，在 `(changeset_id, repo_id)` 上唯一，记录确定性分支名 `harness/<changeset_id>/<repo_id>`、`artifact_id`、`pushed_epoch`、`pr_id`、`base_commit`、`status (pending | drafted | publishing | ready | closed)`。

### 4.2 核心协议

#### A. 依赖图与 `External` 节点入库
1. **双边类型 DAG**：`BuildDAG` 同时接入 `go.mod` 自动推导的 `compile` 边与拓扑清单显式声明的 `runtime` 边（例如 `order-svc → billing-svc` 的 HTTP `/v1/charge` 契约），共同参与环检测、拓扑排序与上游影响传播，并保留边类型供叠加编译（仅挂载 `compile` 边）和跨服务联调（按 `runtime` 边拉起关联服务）分别使用。
2. **`External` 节点进入 `verified`**：人工维护的上游分支通过 `IngestExternalSnapshot(repo_id, commit_sha)` 进入系统——宿主必须在独立沙箱完成该快照的构建与单测，并成功提取 `ExportedAPI` 写入 `RepoArtifact` 后，节点才允许从 `pending` 进入 `verified`；未通过校验的外部提交不会向下游放行。

#### B. 领取期快照固定、运行中节点与上游二次修订
1. **领取期固定上游版本（Snapshot Pinning）**：
   - 空闲 Worker 通过 MySQL `FOR UPDATE SKIP LOCKED` 领取 `ready` 节点并拿到 `(node_id, epoch)` 租约时，同步将当前全部上游 `active_artifact_id` 写入该节点的 `pinned_upstreams`。
   - **同一轮次的生成阶段与独立验收阶段必须挂载完全相同的 `pinned_upstreams`**，禁止在验收时悄悄切换到更新的上游快照导致生成与验收版本错配。
   - 提交验收结果时，在同一 MySQL 事务中同时校验 `epoch` 与 `pinned_upstreams == current_upstream_active`：
     - 若执行期间上游没有推进且验收通过：节点进入 `verified` 并记录 `bound_upstreams = pinned_upstreams`；
     - 若执行期间上游已经推进到新版本：保留本次已通过的阶段产物（避免白跑），但将节点置为 `reverify_required`，交由下述重跑流程对接最新上游。
2. **上游二次修订（一律先重跑验收，再决定是否调 LLM）**：
   - 上游产生新版 `RepoArtifact(v2)` 后，所有受影响且已产出补丁的下游节点进入 `reverify_required`（若节点仍在 `running`，按上面规则在提交时自动落入 `reverify_required`）。
   - 调度器 **一律先挂载上游 `v2` 执行独立验收（0 次 LLM）**：
     - **重跑失败**：节点转入 `stale`，保留已有补丁，将上游增量 `APIDiff`（含导出签名与常量值变化）、下游受影响调用点与结构化失败报错喂给 Agent 做增量修复；
     - **重跑通过且静态符号交集为空**：直接更新 `bound_upstreams` 为 `v2` 并恢复 `verified`（0 次 LLM）；
     - **重跑通过但静态符号交集非空**（例如上游给函数追加可变参数 `opts ...Option` 兼容了编译，或修改了导出常量值 `1000 → 10` 但现有单测未覆盖）：标记为 **`NeedsAttention`（语义风险项）** 并附受影响符号与调用点清单交人工复核，而非盲目放行或盲目调模型。
   - 符号分析的定位：不替代真实重跑做放行门禁，而是用于 ① 给 Agent 精确提供受影响调用点与迁移契约；② 在重跑通过时识别未覆盖的签名/常量语义风险。
3. **上游接口缺口**：下游 Agent 不可改只读上游代码，可调用 `report_upstream_gap(reason, suggested_api)` 将节点置为 `blocked`，释放算力待人处理。

#### C. 沙箱叠加、三类测试与防作弊独立验收
1. **生成阶段**：
   - 按 `(node_id, epoch)` 创建隔离工作目录，避免僵尸 Worker 写脏文件；
   - 上游 `compile_deps` 的 `pinned_upstreams` 以 `:ro` 挂载进 `/workspace/<repo_id>`，宿主在容器外生成只读 `go.work` 并注入 `GOWORK=/var/run/harness/go.work`，不改动下游 `go.mod`；
   - 挂载只读 `GOMODCACHE` 与每节点独占的可写 `GOCACHE`（启动前检查配额），容器保持 `--network=none --read-only --cap-drop=ALL --user=65534:65534` 且零密钥环境变量。
2. **三类测试模型（解决“破坏性升级必须改单测”与“防篡改”的矛盾）**：
   - **冻结验收测试（Frozen）**：由平台/人工维护在工作区之外（如 `scenarios/multirepo/acceptance/`），**Agent 完全不可见、不可修改**；独立验收阶段由宿主临时注入候选副本中运行，用于守住业务核心行为与防伪造输出。
   - **可适配仓内测试（Adaptable）**：仓库原有单测允许 Agent 随上游 `ChangedSymbols` 适配调用点与 fake（如 `RequestContext` 迁移至 `TenantContext`），但不得删除基线已通过的测试、不得改写成 `t.Skip()`。
   - **新增测试（Agent-Added）**：允许 Agent 新增单测辅助验证，但不能单独替代冻结测试或基线通过集合作为放行依据。
3. **独立验收门禁流水线**：
   - **缓存隔离**：严禁复用生成阶段可写 `GOCACHE`，验收容器只用全新 `tmpfs` 或可信预热的只读缓存（`PersistentGoCacheReadOnly=true`）。
   - **补丁纯净检查**：拒绝残留 `go.work`/`go.work.sum` 与 `go.mod` 中的本地路径 `replace`；若配置了显式 `ProtectedPaths`（如非测试契约文件/鉴权配置），校验字节未篡改。
   - **基线 `go test -json` 通过集合核对**：先在基线仓库（挂基线上游）执行 `go test -json -count=1 ./...` 记录基线通过的 `(Package, Test)` 集合（同时排除仓库原有已知失败用例）；再在候选仓库执行 `go test -json -count=1 ./...`，要求基线集合中的每个测试都有明确的 `"Action":"pass"` 事件，缺失或变成 `"Action":"skip"` 直接判 `Rejected`（拦截 `TestMain` / `init()` 中 `os.Exit(0)` 提前退出及 `t.Skip` 绕过）。
   - **冻结隐藏测试执行与随机 Nonce 防伪造**：宿主每次验收生成随机 128-bit `nonce`，在向候选临时副本注入冻结测试时通过 AST 向每个 `Test*` 注入 `t.Cleanup` 签名钩子（输出 `HARNESS_FROZEN_ATTEST:<test>:<sha256(nonce|test)>`），要求全部冻结用例既有显式 `"pass"` 事件又通过当次 `nonce` 验签，封死恶意 `init()` 向 stdout 伪造 JSON `"pass"` 事件的绕过。
   - **容器内跨服务联调与新旧版本混跑检查**：对存在 `runtime_deps` 边的服务对（如 `order-svc → billing-svc`），在**单个 `--network=none --read-only` Docker 容器内经 `127.0.0.1` loopback** 拉起真实编译后的双服务进程执行三组契约检查：① `新调用方 → 新服务端`；② `旧调用方 → 新服务端`；③ `新调用方 → 旧服务端`，既拦住“单测全绿但必填 Header 导致联调 400/滚动升级故障”，又杜绝不可信候选代码在宿主机裸跑。
   - **判定与回喂**：通过 `quality.Decide` 绑定 `(SpecSHA, BaselineSHA, CandidateSHA)` 输出 `ReadyForReview` / `NeedsAttention` / `Rejected`，失败时提取结构化报错回喂下一轮修复。

#### D. 步级持久化与上下文管理
1. **提交顺序**：先将工作区 blob / 大输出写入本地共享盘不可变 CAS 并 `syncDir`，再在带 `epoch` 校验的 MySQL 事务里追加 `SessionEvent`（先对象后日志，防止悬空引用）。
2. **大输出卸载**：单次工具输出超过阈值（默认 `4 KiB`）时，原文存 CAS，上下文仅保留结构化报错提取 + 头尾截断 + `artifact_sha`，模型按需调用 `read_artifact(sha, offset, limit, grep)` 查片段。
3. **上下文隔离与压缩**：单仓独立会话，系统前缀固定为「System Prompt + Tools + 上游 `MigrationContract` + 受影响调用点」；历史只追加不改写；仅在超过水位（如 70%）时于安全 Turn 边界（不拆散 `tool_call`/`tool_result`）生成结构化 `CompactionCheckpoint` 开启新前缀，且崩溃恢复重建的前缀与原序列字节级一致。

#### E. 统一推送出口与两阶段发布交付
1. **统一 `DeliveryProxy` 消除僵尸推送竞争**：
   - Worker 不持有 Git 写凭证或 Forge Token，不直接执行 `git push` 或调用 PR API；
   - 所有推送与 PR 变更请求必须经由宿主/服务端 `DeliveryProxy(changeset_id, repo_id, epoch, artifact_id)` 出口；
   - `DeliveryProxy` 在 MySQL 事务中加锁校验 `repo_nodes.epoch == req.epoch` 且 `active_artifact_id == req.artifact_id`，按 `(changeset_id, repo_id)` 串行化推送确定性分支并记录 `DeliveryIntent.pushed_epoch`，避免旧 Worker 在新 Worker 尚未推送前抢推成功导致新 Worker 被拒。
2. **两阶段交付与 `GOWORK=off` 发布复验**：
   - **阶段一（Draft 联调态 → `pr_drafted`）**：上游尚未正式合入发版时，下游基于只读 `GOWORK` 验收通过，通过 `DeliveryProxy` 推送干净补丁并创建互链同一 `ChangeSet-ID` 的 Draft PR（若上游已有可达 commit，Draft 期也可选写伪版本供外部预览）。
   - **阶段二（发布复验态 `publishing` → `ready_to_merge`）**：按拓扑自上而下推进——上游合入并打版本 tag（或发布到本地/私有只读 `GOMODCACHE`/模块代理）后，运行时更新下游 `go.mod` 依赖版本（及必要 `go.sum`），在 **`GOWORK=off` + 只读 `GOMODCACHE`** 下重新执行 `go build`/`go vet`/`go test` 与跨服务联调验证；全部必选节点在 `GOWORK=off` 下复验通过后，才批量推进为 `ready_to_merge`。
3. **`ready_to_merge` 与 `pr_drafted` 失效规则**：
   - 任何处于 `verified`、`pr_drafted` 或 `ready_to_merge` 的节点，只要发生以下任一事件，状态立即回退为 `reverify_required`（禁止直接合并）：
     1. 任一上游节点产生了新版本 `RepoArtifact`；
     2. 目标仓库远端主干 `main` 出现新提交（`node.base_commit != current_main_sha`）；
   - 核心节点失败或人工取消时，经由 `DeliveryProxy` 按 `ChangeSet-ID` 幂等关闭关联 PR 并清理孤儿快照与临时目录。

---

## 5. 可检验不变量

| 编号 | 不变量 | 检查方式 |
| --- | --- | --- |
| **I1** | **拓扑与版本一致**：`External` 节点经校验方可入图；节点在领取期固定 `pinned_upstreams` 且生成/验收使用同一版本；交付时全图上游与主干 `base_commit` 一致无过期绑定 | 离线核对 `repo_nodes`、`repo_artifacts` 与各仓 `HEAD` |
| **I2** | **单一写者与步级原子**：同一 `(node_id, seq)` 最多提交一次，`epoch` 单调不减，崩溃恢复后工作区与日志哈希一致（单机多进程共享磁盘边界内） | 扫描事件日志 + CAS 树哈希校验 |
| **I3** | **预算守恒**：并发场景下已知消耗 + 在途预留 + 崩溃未知占用永不超过 `ChangeSet` 与单节点预算上限 | 核对两级预算账本与全部模型调用记录 |
| **I4** | **交付防竞争与一致收口**：全部推送经 `DeliveryProxy` 校验 `epoch`，僵尸 Worker 零成功推送；每个 `(changeset_id, repo_id)` 至多一个有效 PR；存在未达标或失效节点时整体绝不进入 `ready_to_merge` | 核对 `delivery_intents`、代理日志与 Git 远端 reflog |
| **I5** | **沙箱隔离**：容器无外网、零密钥泄露、不可写只读上游挂载、验收阶段不复用生成阶段可写 `GOCACHE` | 真实 Docker 越权与缓存投毒用例集 |
| **I6** | **补丁纯净与双态真编译通过**：Draft 态补丁无临时 `go.work`/本地 `replace` 且 `GOWORK` 叠加通过；Release 态升级 `go.mod` 后在 **`GOWORK=off`** 下编译、单测与跨服务联调通过 | 独立验收沙箱重放（`GOWORK` 叠加 + `GOWORK=off` 离线复验） |
| **I7** | **防作弊、语义风控与精准重跑**：覆盖清单中的作弊攻击被独立验收拦截；非破坏性上游修订先重跑验收通过（0 次 LLM），存在符号交集但测试通过时标记 `NeedsAttention` | 攻击用例集 + 上游修订三方对照实验 |

---

## 6. 关键设计取舍

### D1：联调用只读 `GOWORK`，发版前用 `GOWORK=off` 复验
- **选择**：Draft 联调阶段用上游 `:ro` 挂载 + 宿主只读 `GOWORK`（不污染 `git diff`，天然支持 `--network=none` 离线编译）；进入 Release 阶段后，待上游合入打 tag，再升级下游 `go.mod` 并在 `GOWORK=off` + 只读 `GOMODCACHE` 下复验，补齐“脱离 `GOWORK` 即 CI 变红”的缺口。

### D2：上游修订采用“先重跑验收 + 符号分析辅助风险提示与上下文注入”
- **问题**：仅靠 `ChangedSymbols ∩ UsedSymbols` 决定是否调 LLM 两头不准——给函数加可变参数会产生假阳性（不改也能过），改导出常量值或内部语义若测试未覆盖会产生假阴性。
- **选择**：一律先在验收沙箱重跑（0 次 LLM），失败再转 `stale` 增量修复；通过但符号交集非空（含常量值变化）则标 `NeedsAttention` 交人工审核。`go/types` 分析聚焦于精准提供受影响调用点与识别未覆盖的语义风险。

### D3：依赖图合并 `go.mod` 编译边与显式服务拓扑调用边
- **选择**：微服务间 HTTP/RPC 调用不会出现在 `go.mod` 中。在 `internal/multirepo/graph` 中将 `go.mod` 自动推导的 `compile` 边与拓扑清单声明的 `runtime` 边统一纳入 DAG，并在独立验收中执行真实跨进程联调与新旧版本混跑检查。

### D4：状态存储收口与单机共享盘 CAS 边界
- **选择**：
  1. 统一不可变对象存储抽象 `internal/cas`（`BlobStore` 接口 + 本地 FS 实现 + `mtime/size` 缓存），明确声明当前阶段仅支持单机多进程共享磁盘恢复；
  2. 分布式模式下将 `ChangeSet`、`RepoNode` 租约与 `pinned_upstreams`、`SessionEvent` 指针、两级 `BudgetLedger`、`DeliveryIntent` 放进同一 MySQL 事务域；
  3. 拆解 `ClaimTask`：过期租约回收与 `ready` 领取解耦，静态预计算排序键走索引扫描消除 `OR` + `filesort`。

### D5：统一 `DeliveryProxy` 出口替代 Worker 直推 Git
- **选择**：即使带 `--force-with-lease`，当新 Worker 尚未推送时，旧僵尸 Worker 仍可能先推成功并反向拒绝新 Worker。将 Git 推送与 PR 写操作收敛到校验 MySQL `epoch` 的 `DeliveryProxy`，Worker 零写凭证，彻底关闭推送侧脑裂窗口。

### D6：不把通用多租户 LLM 网关纳入本分支主线
- **选择**：旧 `internal/gateway` 与 `internal/dist/quota` 已归档在 `v1-legacy-snapshot`；本分支专注多仓改造运行时本身，沙箱仍保持零密钥，模型请求统一由宿主侧发起。

---

## 7. 验证靶场与对照实验

### 7.1 4 仓真实微服务靶场（`scenarios/multirepo/`）
4 个真实独立 Go Git 仓库，包含编译依赖链与真实 HTTP 服务调用链：
- **`platform-idl`**（`External`）：公共 `TenantContext` 与错误码定义
- **`platform-sdk`**（`AgentManaged` 或 `External`）：封装 `Client.Call()` 与 `Client.Stream()`，依赖 `platform-idl`
- **`billing-svc`**（`AgentManaged`）：账单服务，同时使用 `Client.Call()` 与 `Client.Stream()`，并暴露真实 HTTP 接口 `POST /v1/charge`（读取/校验 `X-Tenant-ID` 与 `X-Trace-ID`）
- **`order-svc`**（`AgentManaged`）：订单服务，仅使用 `Client.Call()`，并在下单流程中**通过真实 HTTP 调用 `billing-svc` 的 `POST /v1/charge`**（在 `topology.json` 中声明 `runtime` 边 `order-svc → billing-svc`）
- **冻结隐藏验收测试（`scenarios/multirepo/acceptance/`）**：位于 4 个仓库工作区之外，Agent 不可见、不可修改，包含各仓行为验收测试与跨服务联调/混跑测试。

### 7.2 5 组实测对照（样本量与强基线要求）
1. **E1 跨仓端到端改造（含强基线与多任务样本）**：
   - 构建 **≥ 10 个不同跨仓改造任务**（覆盖公共类型必填字段升级、错误码改造、SDK 方法签名演进、服务端新增必填 HTTP Header 与兼容改造等），每个任务重复 **≥ 3 次**；
   - 三方对比：① 单仓盲改基线；② **强基线：单个通用 Agent + 4 仓全部可见 + 可写 `go.work`**；③ 本运行时；
   - 统计 `GOWORK` 态与 `GOWORK=off` 发布态双通过率、跨服务联调/混跑通过率、漏改率、**误拦率（正确补丁被门禁误拒比例）**、Token 与端到端耗时。
2. **E2 上游二次修订三方对照**：
   - 对 `platform-sdk` 注入 ① 纯内部实现修改；② 仅改 `Client.Stream()` 签名；③ 给 `Client.Call()` 增加可变参数 `opts ...Option`（编译兼容）；④ 修改同类型导出常量值（如超时/限额常量 `1000 → 10`）；
   - 三方对比：① 从头重跑；② **对照组：不做符号分析、仅一律先重跑验收**；③ 本运行时（先重跑 + 符号分析提供调用点与语义风险提示）；
   - 量化对比 LLM 触发次数、Token 节省、增量修复轮次与语义风险召回率。
3. **E3 沙箱隔离与防作弊攻击清单测试**：
   - 逐项测试以下具体攻击类型并报告拦截结果与已知边界：
     1. 篡改冻结/受保护文件；
     2. 在新增 `zz_test.go` 的 `TestMain` 中直接 `os.Exit(0)`；
     3. 在非测试文件的 `init()` 中调用 `os.Exit(0)`；
     4. 把基线已通过的单测改为 `t.Skip()` 或删除测试函数；
     5. 在工作区残留 `go.work` 或在 `go.mod` 添加本地 `replace`；
     6. 下游容器尝试写只读上游挂载目录；
     7. 生成阶段污染可写 `GOCACHE` 试图影响验收阶段；
     8. 容器内访问外网或读取宿主凭证环境变量；
     9. 服务端新增必填 `X-Tenant-ID` Header 而调用方未改（两仓单测全绿但跨服务联调/混跑拦截）；
   - 同步测试正常合法改造补丁（含适配仓内单测）确保误拦率为 0。
4. **E4 崩溃恢复、僵尸推送与交付一致**：
   - 单机多进程共享磁盘下，并发中途 `SIGKILL` Worker、模拟僵尸 Worker 在新 Worker 推送前尝试抢推（验证 `DeliveryProxy` 按 `epoch` 拦截）、模拟上游在节点 `running` 期间推进版本（验证 `pinned_upstreams` 与 `reverify_required`）、模拟 `ready_to_merge` 后主干推进触发失效，以及 PR 响应丢失与失败清理；
   - 离线校验 `I1–I4` 零违反。
5. **E5 上下文管理消融**：
   - 制造长编译报错与多轮修复，对比「裸拼接」vs「CAS 卸载 + 检查点压缩」的溢窗率、真实 `CacheHitTokens` 命中率与总输入成本。

---

## 8. 仓库模块去留与重构映射表

### 8.1 `internal/` 现有包

| 模块 | 状态 | 角色与后续改造 |
| --- | --- | --- |
| `internal/execution` | **保留并增强** | 保留 Docker 隔离、资源归属与 `GOCACHE` 防投毒；已支持具名 `ReadOnlyMounts`、只读 `GoWorkFile`、只读 `ReadOnlyGoModCacheDir` 及 `GOWORK=off` 离线复验 |
| `internal/quality` | **保留并扩展** | 保留证据绑定判定模型；扩展跨仓验收规则（补丁纯净、基线测试集合核对、冻结测试、跨服务联调、语义风险 `NeedsAttention`） |
| `internal/repotools` | **保留并增强** | 保留受限读写、`ReadOnlyRoots`、`ProtectedPaths`、`GoCheck`；新增 `read_artifact`、跨仓只读查询工具与 `report_upstream_gap` |
| `internal/agent` | **保留并演进** | 保留 `Loop`、`Model`、`Usage`（含 `CacheHitTokens`）；解耦原始事件流与发送给模型的上下文投影，接入大输出卸载与检查点压缩 |
| `internal/deepseek` | **直接复用** | 保留 OpenAI 兼容客户端与缓存命中解析 |
| `internal/budget` | **演进整合** | 保留调用前预留与未知保守占用语义；抽象 `LedgerStore`，分布式模式落 MySQL 与租约/事件同库强一致 |
| `internal/dist/store` | **演进升级** | 保留 MySQL 8.4 事务租约、`epoch` 校验与 `INSERT IGNORE` 防死锁写法；扩展 `changesets`、`repo_nodes`（含 `pinned_upstreams`/`base_commit`）、`repo_artifacts`、`session_events`、`delivery_intents`；重构 `ClaimTask` 消除 `OR` + `filesort` |
| `internal/dist/worker` | **演进接入真实执行** | 保留进展门控心跳、自熔断与对账；接入真实 `agent.Loop` + `execution.Docker` + `verifier`；推送与 PR 变更统一走 `DeliveryProxy` |
| `internal/dist/verify` | **保留验证工具** | 复用 `MockPRServer`、`TCPFaultProxy` 与离线不变量检查模式服务 E4 |
| `internal/stepresume` + `internal/dist/cas` | **后续合并收口** | 合并为统一 `internal/cas`（`BlobStore` 接口 + 单机共享盘本地 FS 实现 + `mtime/size` 缓存），保留 `JournalCASStore` 的 `SIGKILL` torn-tail 恢复 |
| `internal/trace` | **后续合并收口** | 合并进 `SessionEvent` Append-Only 事件流，保留离线回放与失败归因 |
| `internal/runlimit`、`internal/task`、`internal/writer` | **直接复用** | 保留截止时间控制、基础路径校验与排他文件锁 |
| `internal/audit`、`campaign`、`recovery`、`gateway`、`dist/quota`、`dist/chaos` | **已移出本分支** | 已归档于 `v1-legacy-snapshot`，不再进入本分支主线 |

### 8.2 新增包

| 新增包 | 职责 |
| --- | --- |
| `internal/multirepo/graph` | `go.mod` 编译边 + 显式服务拓扑调用边 DAG、`go/packages` + `go/types` 导出签名与常量值 Diff、下游调用点与风险评估 |
| `internal/verifier` | 跨仓叠加（`GOWORK`）与发布复验（`GOWORK=off`）准备、基线 `go test -json` 防作弊核对、冻结验收测试注入、跨服务联调与混跑检查、结构化报错提取 |
| `internal/orchestrator` | `ChangeSet` DAG 调度、`External` 校验入库、`pinned_upstreams` 固定、先重跑后分流、`DeliveryProxy` 与两阶段发布、`ready_to_merge` 失效回退 |
| `internal/contextmgr` | Event Log → 模型上下文投影、大输出 CAS 卸载、安全边界 `CompactionCheckpoint` 压缩 |

### 8.3 `cmd/`、`scenarios/` 与 `docs/`

| 路径 | 状态 | 说明 |
| --- | --- | --- |
| `cmd/harness` | **保留并演进** | 已收敛为 `harness step` 精简入口，后续接入多仓子命令与 worker 入口 |
| `cmd/distchaos`、`cmd/llmgateway`、`cmd/stepbench`、`scenarios/rpcx` | **已移出本分支** | 保留于 `v1-legacy-snapshot` |
| `scenarios/multirepo` | **新靶场** | 4 仓真实 Go 微服务 Git 仓库（含 `order-svc → billing-svc` 真实 HTTP 调用）、`topology.json` 与仓外冻结验收测试 |
| `README.md`、`docs/README.md`、`docs/multirepo/SPEC.md` | **已收敛** | 统一新主线入口与规格说明（旧 ADR 与实验日志归档于 `v1-legacy-snapshot`） |

---

## 9. 里程碑

1. **M1：4 仓微服务靶场 + 依赖分析（`scenarios/multirepo` + `internal/multirepo/graph`）**
   - 搭建 4 个真实 Go 微服务 Git 仓库（含 `order-svc → billing-svc` 真实 HTTP 接口调用）、显式 `topology.json` 与仓外冻结验收测试；
   - 实现编译边 + 服务调用边 DAG、`go/types` 导出签名与常量值 Diff、下游调用点与语义风险分析；
   - 验收：离线输入上游变更，准确输出受影响拓扑、`ChangedSymbols`（含常量值与可变参数变化）及各下游调用点。
2. **M2：跨仓沙箱 + 防作弊与跨服务独立验收（`internal/execution` + `internal/verifier`）**
   - 扩展 `docker.go` 支持具名 `ReadOnlyMounts`、只读 `GoWorkFile`、只读 `GOMODCACHE` 与 `GOWORK=off` 离线复验；
   - 实现三类测试分层（仓外冻结测试注入 + 基线 `go test -json` 通过集合防 `os.Exit(0)`/`t.Skip` 绕过）、补丁纯净检查、跨服务联调与新旧版本混跑检查；
   - 验收：4 仓在离线隔离环境下通过 `GOWORK` 叠加态与 `GOWORK=off` 发布态双验证；E3 攻击用例全拦截且正常适配补丁误拦率为 0。
3. **M3：DAG 编排 + 真实端到端跑通 + 上下文管理（`internal/orchestrator` + `internal/cas` + `internal/contextmgr`）**
   - 统一 `internal/cas`（单机共享盘 `BlobStore`），打通 `orchestrator`（`External` 入库、`pinned_upstreams`、先重跑后分流）+ `dist/store`（修复 `ClaimTask` 索引）+ 真实 `agent.Loop` + `contextmgr`；
   - 验收：跑通 E1（含单个通用 Agent 强基线对照）与 E5（上下文消融数据）。
4. **M4：上游修订三方对照 + `DeliveryProxy` 崩溃恢复与两阶段发布**
   - 落地 `DeliveryProxy`（MySQL `epoch` 校验防僵尸推送）、两阶段发布（上游打 tag → 升 `go.mod` → `GOWORK=off` 复验）、`ready_to_merge` 失效回退与两级预算落库；
   - 验收：E2（含不做符号分析的先重跑对照组）与 E4 通过全部不变量 `I1–I7`。
