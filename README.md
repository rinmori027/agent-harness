# Coding Agent Harness

面向多仓库 Go 微服务改造的 Coding Agent 运行时。

当公共库或核心契约发生不兼容升级时，多个下游业务仓库需要同步修改、联调编译并一起交付。本项目围绕这一场景构建确定性的执行基础设施：

- **依赖分析**：解析 `go.mod` 编译边、显式服务调用拓扑与 Go 类型引用，算出受影响的下游仓库、导出签名/常量值变更和调用点。
- **多仓编排**：按依赖图推进各仓库任务，无依赖的下游并发执行；固定领取期上游快照、持久化步级进度与两级预算，经由校验 `epoch` 的统一推送出口与两阶段发布流收口交付。
- **沙箱执行**：在断网、零密钥的 Docker 容器中只读挂载上游候选代码，联调期通过只读 `GOWORK` 跑跨仓编译与单测，发布期切换 `GOWORK=off` 复验真实 CI 状态，并严格隔离构建缓存。
- **独立验收**：区分冻结隐藏验收测试与可适配仓内测试，解析基线 `go test -json` 通过集合防提前退出与跳过作弊，检查补丁纯净度并执行跨服务联调与新旧版本混跑检查。
- **上下文管理**：每个仓库独立会话，超长命令输出落盘按需读取，超阈值时压缩历史。

> 当前分支 `v2/multirepo-runtime` 已收敛至多仓改造主线；历史单仓 `rpcx` 评测、分布式混沌压测与 LLM Gateway 实验均保留在 Git Tag `v1-legacy-snapshot` 与 `main` 分支。

## 文档入口

- 架构设计与里程碑：[docs/multirepo/SPEC.md](docs/multirepo/SPEC.md)
- 文档入口与历史归档说明：[docs/README.md](docs/README.md)

## 代码结构

| 位置 | 职责 |
| --- | --- |
| `cmd/harness` | CLI 入口（现有单仓 `step` 恢复入口，后续接入多仓命令） |
| `internal/execution`、`repotools`、`quality`、`task` | Docker 沙箱、`GOCACHE` 隔离、受限仓库工具、质量门禁 |
| `internal/dist/store`、`dist/cas`、`dist/worker`、`dist/verify` | MySQL 租约与 epoch 校验、CAS 快照、心跳、外部 PR 对账与验证工具 |
| `internal/stepresume`、`budget`、`runlimit`、`writer` | 单仓步级恢复（`JournalCASStore`）、预算预留与结算、截止时间、文件写锁 |
| `internal/agent`、`deepseek`、`trace` | Agent 循环、模型客户端（含缓存命中统计）、事件记录 |

## 本地验证

需要 Go（`go.mod` 声明 Go 1.25）；Docker 与本地 MySQL 8.4 为可选依赖。

```sh
go test -p 1 ./...
```
