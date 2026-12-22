# Coding Agent Harness

面向多仓库 Go 微服务改造的确定性 Coding Agent 运行时。

当公共契约（IDL）、基础 SDK 或上游服务 HTTP/RPC 接口发生破坏性升级时，多个下游 Go 仓库需要同步改造、通过独立验收、脱离 `GOWORK` 完成预测性发版态复验，并在跨服务混跑验证通过后交付评审。本项目采用**纯本地单写者事件溯源内核 + 内核之外的无状态 `export` / `publish` 交付适配器**：

- **依赖与影响分析 (`internal/graph`)**：合并 `go.mod` 编译边与 `topology.json` 运行边构建 DAG；通过严格白名单环境 `SanitizedGoEnv`（剥离全部宿主机密钥、`CGO_ENABLED=0`、`GOTOOLCHAIN=local`、`GOPROXY=off`、`-mod=readonly`）提取上游导出 API 签名与常量值 Diff，并在每轮修复前刷新调用点（解析失败 fail-closed 转人工，文档显式声明启发式盲区）。
- **纯本地事件溯源工作流内核 (`internal/workflow`)**：`State = Fold(Apply, FileJournal)` 消灭双路径分叉；内核终态收口在 `Verified` + `PredictiveReleasePassed`，**不镜像任何外部 PR 状态**，从结构上杜绝本地与远端 GitHub PR 双脑漂移；以 `flock` 锁 + CRC32 帧校验 + `fsync` 失败标废（`ErrJournalPoisoned`）+ torn-tail 截断恢复持久化全部事件，保证传递闭包一致（`I1`）与 `External` 节点穿透传播。
- **单写者结构化并发运行时 (`internal/runtime`)**：
  - `coordinator.go`：结构化并发（退出前 `WaitGroup` 汇合全部子协程且拒绝重入）与连续 DAG 调度；
  - `fair_pool.go` & `runner.go`：全局调用上限内按未完成节点预留保底额度（`CheckFairShare`，每次调用先以 `model_call_admitted` 事件落盘准入，崩溃恢复后额度不重置）、`Continuation` 轮内/两轮间断点恢复、受预算约束的 `ErrModelTransport` 退避重试与懒加载上界预算账本；
  - `release.go`：真实 `git tag` 解析（支持子目录模块 `refs/tags/<subdir>/<ver>` 与 `--strict-baseline-tags`）、传递闭包 `go.mod` 升级后强制严格升版（含 `go.mod`-only 变更）、部署顺序拓扑排序 + 检环（双向不兼容记为 `SimultaneousGroups`）、剥离本地合成 `go.sum`、以及发布期跨服务黑盒契约失败自动回馈修复（`RunReleaseWithFeedback`）；
  - `export.go` & `delivery.go`：内核之外的离线 `harness export`（导出 `.patch`、快照、`manifest.json` 与 `MANIFEST.md`）和无状态 `harness publish`（每次先调 `Forge.InspectRemote` 读取远端真实状态，再幂等推送/降级/清理）。
- **沙箱与插件化门禁 (`internal/execution` + `internal/gate`)**：在 `--network=none --read-only --cap-drop=ALL --user=65534:65534` Docker 容器中执行；基线一次性预热只读 `GoCacheSeedDir`，Agent 工具调用复用长寿 `Session`（`docker exec` 单次约 130ms），验收阶段采用独立容器复制只读种子缓存（单仓完整门禁约 4s，零缓存投毒）；合并 `go test -vet=all -json` + fail-closed 基线通过集核对 + 脱敏回喂的隐藏冻结测试 + 由 `topology.json` 与外部黑盒探针驱动的通用跨服务混跑矩阵。
- **外部交付适配器 (`internal/delivery`)**：窄 `Forge` 接口提供纯标准库实现的 **GitHub REST + GraphQL Forge**（`github.go`，经 `GIT_CONFIG_*` 环境变量传 Basic `x-access-token`、blobless 克隆、尊重 `Retry-After`、私有仓 422 draft 降级）与 `LocalBareForge`；`deliverytest` 仅用于单元测试。
- **上下文管理 (`internal/contextmgr` + `internal/cas`)**：单仓独立会话，超 4 KiB 工具输出卸载至统一 `internal/cas` 并保留结构化诊断与 `read_artifact` 句柄，支持安全边界检查点压缩并持久化进工作流日志。

> 历史 v1 单仓 `rpcx` 评测、MySQL 分布式混沌压测与 LLM Gateway 实验均完整归档在 Git Tag `v1-legacy-snapshot`。

## 实测结论速览（Docker + DeepSeek，84 次真模型试次，原始 JSON 已入库）

完整统计、失败归因与预实验调参披露见 [docs/multirepo/EVAL_REPORT.md](docs/multirepo/EVAL_REPORT.md)：

- **4 层级联异构扩展（`N = 4 / 8 / 12 × 3`）**：受管仓从 3 增至 11（3.67×）时，`multirepo_runtime` 保持严格线性扩展（Token `3.53×`、真实缓存折后成本 `3.24×`），与单 Agent 在 `N ≈ 8` 交叉；到 `N = 12` 时即使单 Agent 前缀缓存命中 97%，运行时仍在**真实成本（−31.0%，`$0.0227` vs `$0.0329`）**、**总 Token（−61.0%）** 与 **墙钟耗时（−26.2%）** 上全部占优。
- **4 仓小靶场（E1，10 任务 × 3 次 = 60 Trials）**：小仓单会话可装下时单 Agent 通过率略高（`29/30 = 96.7%` vs `27/30 = 90.0%`，95% CI 重叠）；`multirepo_runtime` 在 `T02–T10` 共 9 个任务上全部 **27/27 (100%)** 通过（含最复杂组合任务 `T10` 3/3），平均节省 **14.1% 真实成本**（`$0.0067` vs `$0.0078`）。
- **模拟 32K 受限窗口溢窗对照（8 仓 85 文件 135.9 KiB × 3 次）**：在人为对称压低的 32K 窗口下，单 Agent 触发 2.3 次压缩后通过 `1/3 (33%)`，按仓隔离保持 `0` 次压缩（峰值 −44.1%）通过 `3/3 (100%)`、耗时 −46.3%、折后费用 −19.7%（注：`n=3`，Fisher `p≈0.4`，不具统计显著性，仅验证溢窗压缩退化机制；报告同时披露调参前 98 预算结果）。
- **多仓编排能力实测（工作单元 / 推测并行 / 分级失效，259 次真模型试次 + 74 修订差分 Oracle + 24 格机制模拟，见 [docs/multirepo/EVAL_REPORT_ORCHESTRATION.md](docs/multirepo/EVAL_REPORT_ORCHESTRATION.md)）**：
  - **分级失效（H1–H3）**：74 条 AST 修订（168 对）上 `graded` 实现 **0/48** 协议漏检（`conservative` 漏检 17/48 = 35.4%），在 24 对"受影响但测试全绿"样本上静默放行 0 对（`conservative` 静默放行 17/24 = 70.8%）；但门禁仅省 15.6%（<20%）、误报率 24.6%（>10%）、分析耗时 2.14s 高于预热单仓门禁 0.78s，报告如实定位了 `comment_inline` 空行哈希与保守方法边两项根因。
  - **工作单元与推测并行（H4–H7）**：4 层 5 仓 9 任务 × 5 臂 × 5 重复（225/225 = 100% 通过）：`adaptive` 在 `type_leak` 上显著降调用 **−33.7%**（`p=0.00073`）与折后成本 **−17.0%**（`p=0.0024`），静态预测器召回符合 H5（`type_leak` 100% / `param_thread` 0% / `independent` 零误合）；`spec` 实现 **121/121 零失配**且显著缩短墙钟 **−3.8%**（`p=0.0046`），但成本增 +13.0%；`adaptive_spec` 未体现组合净增益（H7 推翻）。

## 文档与实测报告

- 架构设计、安全边界、启发式盲区与不变量规格：[docs/multirepo/SPEC.md](docs/multirepo/SPEC.md)
- 公平对照 Docker 真模型评测报告（E1 / 扩展曲线 / 溢窗）：[docs/multirepo/EVAL_REPORT.md](docs/multirepo/EVAL_REPORT.md)
- 多仓编排三项能力实测报告（H1–H7，工作单元 / 推测并行 / 分级失效）：[docs/multirepo/EVAL_REPORT_ORCHESTRATION.md](docs/multirepo/EVAL_REPORT_ORCHESTRATION.md)
- 工作单元 / 推测并行 / 分级失效的实验计划：[docs/multirepo/EXPERIMENT_PLAN.md](docs/multirepo/EXPERIMENT_PLAN.md)
- 文档索引：[docs/README.md](docs/README.md)

## 代码结构

| 位置 | 职责 |
| --- | --- |
| `cmd/harness` | 产品化 CLI：`run`、`resume`、`status`、`review`、`release`、`export`、`publish`、`cancel`、`analyze`、`eval` |
| `internal/graph` | `go.mod` 编译边 + 运行边 DAG、`SanitizedGoEnv` 白名单隔离、`go/types` 导出签名/常量值 Diff 与实时调用点、符号级行为变更图（定义哈希 + 跨仓可达路径，`behavior.go`） |
| `internal/workflow` | 纯本地状态机 `Apply`、不变量 `I1–I9`（含工作单元原子性 I7、推测不外泄 I8 与不静默改钉 I9）、无波次屏障就绪计算、接口发布/推测启动/provisional 结算（`speculation.go`）与 CRC32 帧 `FileJournal` |
| `internal/runtime` | 单写者结构化并发 `Coordinator`（`ControlOnly` 控制面打开模式）、工作单元规划与执行（`units.go` / `unit_runner.go`，`granularity` = `per_module` / `single` / `adaptive`）、接口先行推测并行（`speculation.go`，`speculation` = `off` / `interface_first`）、行为变更分级失效（`graded.go`，`invalidation` = `conservative` / `graded`：提前截断 / 门禁 / 门禁 + 覆盖证据）、持久化公平调用准入、`Continuation` `NodeRunner`、预测性 `release.go`、离线 `export.go` 与无状态 `delivery.go` (`Publish`) |
| `internal/gate` | 插件化 `Gate` 管线：`PurityGate`、合并 `GoTestGate`、`FrozenTestGate`（脱敏回喂）、通用黑盒 `Contract` 混跑矩阵、跨模块覆盖证据 `CoverageEvidence` 与 `GOWORK=off` 工具 |
| `internal/execution`、`repotools` | Docker 硬隔离执行器、长寿 `Session`（`docker exec`）、只读 `GoCacheSeedDir` 预热与受限仓库工具 |
| `internal/delivery` | 窄 `Forge` 接口（含 `InspectRemote`）、`GitHubForge`（REST + GraphQL）、`LocalBareForge`；`deliverytest` 仅用于单测 |
| `internal/cas`、`contextmgr` | 唯一的内容寻址对象存储（单机本地 FS）、大输出卸载、`read_artifact` 与持久化检查点压缩 |
| `internal/agent`、`budget`、`deepseek` | `Loop{Checkpoint}`/`Continuation` 协议、上界 Token 预留与恢复账本、DeepSeek 客户端 |
| `internal/eval`、`scenarios/multirepo` | 10 任务多仓基准集、4 层级联异构扩展基准、模拟 32K 溢窗基准、4 仓 Go 微服务靶场与外部黑盒探针 |

## 本地运行与验证

仅依赖 Go 1.26（零外部数据库依赖，`go.mod` 仅引入 `golang.org/x/mod` 与 `golang.org/x/tools`）。Docker 用于默认容器隔离与跨服务联调测试，无 Docker 时相关测试自动跳过。

```sh
# 运行全部单元测试与集成测试（无需 MySQL；runtime 包的端到端测试总时长超过 go test 默认的 10 分钟上限）
go test -timeout 40m ./...

# 静态分析 ChangeSet 依赖拓扑与工作单元划分（逐边给出 merge/split 理由）
go run ./cmd/harness analyze --spec <changeset.json> [--granularity per_module|single|adaptive]

# 运行 / 恢复多仓改造（纯本地内核，默认 Docker 沙箱；.env 配置 DEEPSEEK_API_KEY）
go run ./cmd/harness run --spec <changeset.json> --auto-release
go run ./cmd/harness resume --spec <changeset.json>
go run ./cmd/harness status --state <state_dir>   # 只读、无锁，可在 run 进行中查看

# 预测性发版验证（支持严格基线 git tag 校验与可审计滚动兼容覆盖）
go run ./cmd/harness release --spec <changeset.json> --strict-baseline-tags

# 离线导出评审补丁与清单 / 无状态先读远端推送 PR（可选）
go run ./cmd/harness export  --spec <changeset.json> --out ./export-out
go run ./cmd/harness publish --spec <changeset.json>

# 人工审核出口（放行语义风险 / 打回返工 / 解除上游缺口阻塞）
# review / cancel / export / publish 以控制面模式打开：不创建 ChangeSet、不拉取/采集基线、不摄入上游新版本
go run ./cmd/harness review --spec <changeset.json> --repo <repo_id> --approve
go run ./cmd/harness review --spec <changeset.json> --repo <repo_id> --reject --feedback "说明原因"
go run ./cmd/harness review --spec <changeset.json> --repo <repo_id> --resolve-gap

# 运行三套公平 Docker 真模型评测（含缓存折后真实 USD 费用）
go run ./cmd/harness eval --tasks all --repeats 3 --budget 36 --rounds 3
# 分解粒度对照（同一运行时，仅工作单元划分不同）
go run ./cmd/harness eval --tasks all --arms runtime,single,adaptive --repeats 3 --budget 36 --rounds 3
go run ./cmd/harness eval --tasks all --arms runtime,spec,adaptive,adaptive_spec --repeats 3 --budget 36 --rounds 3 --concurrency 3
go run ./cmd/harness eval --tasks all --arms spec,spec_graded --repeats 3 --budget 36 --rounds 3 --concurrency 3
go run ./cmd/harness eval --scaling --sizes 4,8,12 --repeats 3 --concurrency 3
go run ./cmd/harness eval --overflow --repeats 3 --budget 140 --context-limit 32000 --concurrency 3
# 多仓编排三项能力专项评测（修订分级失效 / 推测机制模拟 / 4 层 9 任务粒度与推测）
go run ./cmd/harness eval --revisions --modes conservative,graded --timing-repeats 3 --concurrency 2
go run ./cmd/harness eval --spec-sim
go run ./cmd/harness eval --cascading --tasks all --arms runtime,single,adaptive,spec,adaptive_spec --repeats 5 --budget 60 --concurrency 3
```
