# Coding Agent Harness

面向**多仓库 Go 微服务协同改动**的 Coding Agent Runtime。

核心理念：大模型的生成天然是概率性、不可信的；本系统用确定性的后端运行时把多仓库长程代码改造约束在**「过程可信」**与**「结果可信」**两条防线之内：

- **过程可信（多仓编排与执行可靠性）**：基于跨仓依赖 DAG 按层推进与下游并行、单仓步级崩溃恢复（CAS + 追加日志）、并发所有权（租约与 Fencing）、两级硬预算前置预留与跨仓关联交付一致性。
- **结果可信（隔离沙箱与跨仓验证闭环）**：零密钥/断网/限资源 Docker 沙箱、上游候选快照只读叠加 + `GOWORK` 跨仓真编译真单测、持久化 `GOCACHE` 加速与生成/验收阶段缓存防投毒隔离、独立不可篡改验收门禁与结构化错误反馈。

> 当前分支 `v2/multirepo-runtime` 已完成向多仓协同主线的代码与文档收敛；历史单仓 `rpcx` 评测、MySQL 混沌压测与 LLM Gateway 实验均完整归档于 Git Tag `v1-legacy-snapshot` 与 `main` 分支。

## 架构文档

- 架构设计与里程碑唯一事实来源：[docs/multirepo/SPEC.md](docs/multirepo/SPEC.md)
- 文档入口与有效 ADR 索引：[docs/README.md](docs/README.md)

## 当前代码结构

| 位置 | 职责 |
| --- | --- |
| `cmd/harness` | CLI 入口（现有单仓 `step` 恢复入口，后续承接多仓协同命令） |
| `internal/execution`、`repotools`、`quality`、`task` | **结果可信底座**：Docker 强隔离沙箱、`GOCACHE` 防投毒隔离、受限仓库工具、证据绑定质量门禁 |
| `internal/dist/store`、`dist/cas`、`dist/worker`、`dist/verify` | **过程可信底座**：MySQL 事务租约与 Fencing、不可变 CAS 快照、进展门控心跳、外部 PR 意图对账与验证设施 |
| `internal/stepresume`、`budget`、`runlimit`、`writer` | 单仓步级崩溃恢复（`JournalCASStore`）、调用前预算预留与未知费用保守占用、截止时间控制 |
| `internal/agent`、`deepseek`、`trace` | Agent 核心循环、模型适配（含 `CacheHitTokens` 观测）、事件轨迹 |

## 快速验证

需要本机 Go（`go.mod` 声明 Go 1.25）；Docker 与本地 MySQL 8.4 为可选依赖（无环境时相关集成测试自动跳过或按需执行）。

```sh
go test -p 1 ./...
```
