# Coding Agent Harness

面向多仓库 Go 微服务改造的确定性 Coding Agent 运行时。

当公共契约（IDL）、基础 SDK 或上游服务 HTTP/RPC 接口发生破坏性升级时，多个下游 Go 仓库需要同步改造、通过独立验收、脱离 `GOWORK` 完成真实发版态复验，并在跨服务混跑验证通过后一致交付。本项目围绕这一业务场景构建了精简、单写者、事件溯源的执行内核：

- **依赖分析 (`internal/graph`)**：合并 `go.mod` 编译边与 `topology.json` 声明的服务调用运行边构建 DAG；基于 `go/packages` 与 `go/types` 提取上游导出 API 签名与常量值 Diff，并在每轮修复前针对**当前工作区**刷新下游调用点。
- **纯函数工作流状态机、持久化 Outbox 与日志 (`internal/workflow`)**：`State = Fold(Apply, FileJournal)` 消灭双路径分叉；将外部交付动作（`deliver_draft`、`deliver_ready`、`demote_draft`、`close_pr`）持久事件化进 `State.Outbox`；以 `internal/writer` `flock` 锁 + CRC32 帧校验 + `fsync` 失败标废（`ErrJournalPoisoned`）+ torn-tail 截断恢复持久化全部事件，并保证传递闭包一致（`I1`）与 `External` 节点穿透传播。
- **单写者事件驱动运行时 (`internal/runtime`)**：按职责拆分为调度（`coordinator.go`）、步级执行（`runner.go`）、Outbox 交付对账（`delivery.go`）、fail-closed 影响分析（`impact.go`）与预测性 `GOWORK=off` 发布验证（`release.go`）；支持声明式 `changeset.json`（含 `forge` 配置、每模块目标版本、本地目录/Git Ref 与人工迁移指南）；补齐两轮间崩溃恢复、受预算约束的 `ErrModelTransport` 退避重试与懒加载上界预算账本。
- **沙箱与插件化门禁 (`internal/execution` + `internal/gate`)**：在 `--network=none --read-only --cap-drop=ALL --user=65534:65534` Docker 容器中执行；基线一次性预热只读 `GoCacheSeedDir`，Agent 工具调用复用长寿 `Session`（`docker exec` 单次约 130ms），验收阶段采用独立容器复制只读种子缓存（单仓完整门禁约 4s，零缓存投毒）；合并 `go test -vet=all -json` + fail-closed 基线通过集合核对 + 脱敏回喂的隐藏冻结测试 + 由 `topology.json` 与外部黑盒探针驱动的通用跨服务混跑矩阵（显式 `CompatibilityPolicy`）+ 预测性 `GOWORK=off` 复验。
- **外部交付 (`internal/delivery`)**：窄 `Forge` 接口通过 `changeset.json` 直接接入 CLI 主路径；推送前比对远端分支 tree 与 `baseCommit` 实现崩溃重试幂等，并以 `--force-with-lease=refs/heads/<branch>:<expectedOldSHA>` 做远端 Ref CAS；状态回退自动将已推 Ready PR 降级回 Draft，`cancel` 自动关闭 PR 并删除分支。
- **上下文管理 (`internal/contextmgr` + `internal/cas`)**：单仓独立会话，超 4 KiB 工具输出卸载至统一 `internal/cas` 并保留结构化诊断与 `read_artifact` 句柄，支持模型生成摘要（含规则回退）的安全边界检查点压缩并持久化进工作流日志。

> 历史 v1 单仓 `rpcx` 评测、MySQL 分布式混沌压测与 LLM Gateway 实验均完整归档在 Git Tag `v1-legacy-snapshot`。

## 文档与实测报告

- 架构设计与不变量规格：[docs/multirepo/SPEC.md](docs/multirepo/SPEC.md)
- 公平对照 Docker 真模型评测报告：[docs/multirepo/EVAL_REPORT.md](docs/multirepo/EVAL_REPORT.md)
- 文档索引：[docs/README.md](docs/README.md)

## 代码结构

| 位置 | 职责 |
| --- | --- |
| `cmd/harness` | 产品化 CLI：`run`、`resume`、`status`、`review`、`release`、`cancel`、`analyze`、`eval` |
| `internal/graph` | `go.mod` 编译边 + 服务拓扑运行边 DAG、`go/types` 导出签名/常量值 Diff 与实时调用点分析 |
| `internal/workflow` | 纯函数状态机 `Apply`、不变量校验 `CheckInvariants`、无波次屏障就绪计算与 CRC32 帧 `FileJournal` |
| `internal/runtime` | 单写者 `Coordinator`、`Continuation` 步级恢复 `NodeRunner`、`changeset.json` 规格加载与事务化发布 |
| `internal/gate` | 插件化 `Gate` 管线：`PurityGate`、合并 `GoTestGate`、`FrozenTestGate`（脱敏回喂）、通用黑盒 `Contract` 混跑矩阵与 `GOWORK=off` 发布工具 |
| `internal/execution`、`repotools` | Docker 硬隔离执行器、长寿 `Session`（`docker exec`）、只读 `GoCacheSeedDir` 预热与受限仓库工具 |
| `internal/delivery` | `Forge` 交付接口、`LocalBareForge`（`--force-with-lease` 远端 Ref CAS）与 `deliverytest` 故障注入 Mock |
| `internal/cas`、`contextmgr` | 唯一的内容寻址对象存储（单机本地 FS）、大输出卸载、`read_artifact` 与持久化检查点压缩 |
| `internal/agent`、`budget`、`deepseek` | `Loop{Checkpoint}`/`Continuation` 协议、上界 Token 预留与恢复账本、DeepSeek 客户端 |
| `internal/eval`、`scenarios/multirepo` | 10 任务多仓基准集、等预算公平 A/B 评测器、4 仓 Go 微服务靶场与外部黑盒探针 |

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

# 人工审核出口（放行语义风险 / 打回返工 / 解除上游缺口阻塞）
go run ./cmd/harness review --spec <changeset.json> --repo <repo_id> --approve
go run ./cmd/harness review --spec <changeset.json> --repo <repo_id> --reject --feedback "说明原因"
go run ./cmd/harness review --spec <changeset.json> --repo <repo_id> --resolve-gap

# 运行等预算公平 Docker 真模型评测与 N=4/8/16 扩展曲线（含缓存折后费用）
go run ./cmd/harness eval --tasks all --repeats 3 --budget 36 --rounds 3
go run ./cmd/harness eval --scaling --sizes 4,8,16 --concurrency 3
```
