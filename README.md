# Coding Agent Harness

面向多仓库 Go 微服务改造的确定性 Coding Agent 运行时。

当公共契约（IDL）、基础 SDK 或上游服务 HTTP/RPC 接口发生破坏性升级时，多个下游 Go 仓库需要同步改造、通过独立验收、脱离 `GOWORK` 完成预测性发版态复验，并在跨服务混跑验证通过后一致交付。本项目围绕这一业务场景构建了精简、单写者、事件溯源的执行内核：

- **依赖分析 (`internal/graph`)**：合并 `go.mod` 编译边与 `topology.json` 声明的服务调用运行边构建 DAG；基于 `go/packages` 与 `go/types` 提取上游导出 API 签名与常量值 Diff，并在每轮修复前针对**当前工作区**刷新下游调用点。
- **纯函数工作流状态机与期望状态交付对账 (`internal/workflow`)**：`State = Fold(Apply, FileJournal)` 消灭双路径分叉；以水平触发的 `DesiredDelivery(State)` vs `ObservedDelivery` 对账（`PlanDeliveryReconciliation`）替代易脱节的命令队列，并由不变量 **I6** 与状态门卫杜绝失效/取消后推送过期 PR；以 `flock` 锁 + CRC32 帧校验 + `fsync` 失败标废（`ErrJournalPoisoned`）+ torn-tail 截断恢复持久化全部事件，保证传递闭包一致（`I1`）与 `External` 节点穿透传播。
- **单写者事件驱动运行时 (`internal/runtime`)**：按职责拆分为结构化并发调度（`coordinator.go`，退出前 `WaitGroup` 汇合全部子协程且拒绝重入）、步级执行（`runner.go`）、解耦交付对账（`delivery.go`，瞬时 Forge 失败写退避不中止 DAG 调度）、fail-closed 影响分析（`impact.go`）与预测性 `GOWORK=off` 发布验证（`release.go`，真实 `git tag` 解析、修改模块强制严格升版、可审计 `RollingOverrideApproval` 与 PR 合入顺序说明）。
- **沙箱与插件化门禁 (`internal/execution` + `internal/gate`)**：在 `--network=none --read-only --cap-drop=ALL --user=65534:65534` Docker 容器中执行；基线一次性预热只读 `GoCacheSeedDir`，Agent 工具调用复用长寿 `Session`（`docker exec` 单次约 130ms），验收阶段采用独立容器复制只读种子缓存（单仓完整门禁约 4s，零缓存投毒）；合并 `go test -vet=all -json` + fail-closed 基线通过集合核对 + 脱敏回喂的隐藏冻结测试 + 由 `topology.json` 与外部黑盒探针驱动的通用跨服务混跑矩阵（显式 `CompatibilityPolicy`）+ 预测性 `GOWORK=off` 复验。
- **外部交付 (`internal/delivery`)**：窄 `Forge` 接口直接接入 CLI 主路径，提供纯标准库实现的真实 **GitHub REST + GraphQL Forge**（`github.go`，支持 `APIBaseURL`、Token 脱敏、GraphQL draft/ready 状态切换）与 `LocalBareForge`（生产路径零 mock 依赖）；推送前比对远端分支 tree 与 `baseCommit` 实现崩溃重试幂等，并以 `--force-with-lease=refs/heads/<branch>:<expectedOldSHA>` 做远端 Ref CAS。
- **上下文管理 (`internal/contextmgr` + `internal/cas`)**：单仓独立会话，超 4 KiB 工具输出卸载至统一 `internal/cas` 并保留结构化诊断与 `read_artifact` 句柄，支持模型生成摘要（含规则回退）的安全边界检查点压缩并持久化进工作流日志。

> 历史 v1 单仓 `rpcx` 评测、MySQL 分布式混沌压测与 LLM Gateway 实验均完整归档在 Git Tag `v1-legacy-snapshot`。

## 实测亮点速览（Docker + DeepSeek，84 次真模型试次，原始 JSON 已入库）

详细数据与失败归因见 [docs/multirepo/EVAL_REPORT.md](docs/multirepo/EVAL_REPORT.md)：

- **大仓上下文溢窗对照（8 仓 85 文件 135.9 KiB，双组对称 32K 窗口 × 3 次）**：单 Agent 触发 2.3 次压缩后退化至 **1/3 (33%)** 通过；`multirepo_runtime` 将单会话峰值压低 **44.1%**（`14.7K` vs `26.4K` tokens，**0 次压缩**），实现 **3/3 (100%) 通过**、墙钟耗时 **−46.3%**、真实缓存折后成本 **−19.7%**（`$0.0570` vs `$0.0710`）。
- **4 层级联异构扩展（`N = 4 / 8 / 12 × 3`）**：受管仓从 3 增至 11（3.67×）时，`multirepo_runtime` 保持严格线性扩展（Token `3.53×`、真实成本 `3.24×`），与单 Agent 在 `N ≈ 8` 交叉；到 `N = 12` 时同时节省 **31.0% 真实成本**（`$0.0227` vs `$0.0329`）、**61.0% 总 Token** 与 **26.2% 墙钟耗时**。
- **4 仓小靶场（E1，10 任务 × 3 次 = 60 Trials）**：小规模单会话可装下时单 Agent 通过率更高（`29/30` vs `26/30`），`multirepo_runtime` 平均节省 **16.9% 真实成本**（`$0.0069` vs `$0.0083`）并在最复杂组合任务 `T10` 上达成 **3/3 (100%)**。

## 文档与实测报告

- 架构设计、启发式边界与不变量规格：[docs/multirepo/SPEC.md](docs/multirepo/SPEC.md)
- 公平对照 Docker 真模型评测报告：[docs/multirepo/EVAL_REPORT.md](docs/multirepo/EVAL_REPORT.md)
- 文档索引：[docs/README.md](docs/README.md)

## 代码结构

| 位置 | 职责 |
| --- | --- |
| `cmd/harness` | 产品化 CLI：`run`、`resume`、`status`、`review`、`release`、`cancel`、`analyze`、`eval` |
| `internal/graph` | `go.mod` 编译边 + 服务拓扑运行边 DAG、`go/types` 导出签名/常量值 Diff 与实时调用点分析 |
| `internal/workflow` | 纯函数状态机 `Apply`、期望状态交付对账 `PlanDeliveryReconciliation`、不变量 `I1–I6` 与 CRC32 帧 `FileJournal` |
| `internal/runtime` | 单写者结构化并发 `Coordinator`、`Continuation` 步级恢复 `NodeRunner`、`changeset.json` 加载、解耦交付与事务化预测发布 |
| `internal/gate` | 插件化 `Gate` 管线：`PurityGate`、合并 `GoTestGate`、`FrozenTestGate`（脱敏回喂）、通用黑盒 `Contract` 混跑矩阵与 `GOWORK=off` 发布工具 |
| `internal/execution`、`repotools` | Docker 硬隔离执行器、长寿 `Session`（`docker exec`）、只读 `GoCacheSeedDir` 预热与受限仓库工具 |
| `internal/delivery` | `Forge` 接口、`GitHubForge`（REST + GraphQL）、`LocalBareForge`（`--force-with-lease` CAS）；`deliverytest` 仅用于单元测试 |
| `internal/cas`、`contextmgr` | 唯一的内容寻址对象存储（单机本地 FS）、大输出卸载、`read_artifact` 与持久化检查点压缩 |
| `internal/agent`、`budget`、`deepseek` | `Loop{Checkpoint}`/`Continuation` 协议、上界 Token 预留与恢复账本、DeepSeek 客户端 |
| `internal/eval`、`scenarios/multirepo` | 10 任务多仓基准集、4 层级联异构扩展基准、大仓溢窗基准、4 仓 Go 微服务靶场与外部黑盒探针 |

## 本地运行与验证

仅依赖 Go 1.26（零外部数据库依赖，`go.mod` 仅引入 `golang.org/x/mod` 与 `golang.org/x/tools`）。Docker 用于默认容器隔离与跨服务联调测试，无 Docker 时相关测试自动跳过。

```sh
# 运行全部单元测试与集成测试（无需 MySQL）
go test ./...

# 静态分析 ChangeSet 依赖拓扑
go run ./cmd/harness analyze --spec <changeset.json>

# 运行 / 恢复多仓改造（默认 Docker 沙箱；.env 配置 DEEPSEEK_API_KEY）
go run ./cmd/harness run --spec <changeset.json> --auto-release
go run ./cmd/harness resume --spec <changeset.json>
go run ./cmd/harness status --state <state_dir>

# 预测性发版验证（可选严格基线 tag 校验与可审计滚动兼容覆盖）
go run ./cmd/harness release --spec <changeset.json> --strict-baseline-tags

# 人工审核出口（放行语义风险 / 打回返工 / 解除上游缺口阻塞）
go run ./cmd/harness review --spec <changeset.json> --repo <repo_id> --approve
go run ./cmd/harness review --spec <changeset.json> --repo <repo_id> --reject --feedback "说明原因"
go run ./cmd/harness review --spec <changeset.json> --repo <repo_id> --resolve-gap

# 运行三套公平 Docker 真模型评测（含缓存折后真实 USD 费用）
go run ./cmd/harness eval --tasks all --repeats 3 --budget 36 --rounds 3
go run ./cmd/harness eval --scaling --sizes 4,8,12 --repeats 3 --concurrency 3
go run ./cmd/harness eval --overflow --repeats 3 --budget 140 --context-limit 32000 --concurrency 3
```
