# Coding Agent Harness

面向多仓库 Go 微服务改造的 Coding Agent 运行时。

当公共契约、基础 SDK 或上游服务接口发生不兼容升级时，多个下游业务仓库需要同步修改、联调验证并一致交付。本项目围绕这一场景构建确定性的执行基础设施：

- **依赖分析**：解析 `go.mod` 编译边、显式服务调用拓扑与 `go/types` 类型引用，算出受影响的下游仓库、导出签名/常量值变更与调用点。
- **多仓编排**：按 DAG 推进多仓任务并支持无依赖并发；基于 MySQL 8.4 实现租约与 `epoch` 校验、领取期上游快照固定、两级硬预算预留、单机共享盘 CAS 步级恢复、统一 `DeliveryProxy` 防僵尸推送与两阶段发布流。
- **沙箱执行**：在 `--network=none` 只读 Docker 容器中只读挂载上游快照，联调期通过宿主只读 `GOWORK` 离线编译测试，发布期切 `GOWORK=off` + 只读 `GOMODCACHE` 复验真实 CI 状态，严格隔离生成与验收 `GOCACHE`。
- **独立验收**：区分隐藏冻结测试、可适配仓内测试与新增测试；解析基线 `go test -json` 通过集合并结合每轮随机 128-bit Nonce 验签拦截提前退出、跳过与伪造输出；在 `--network=none` 容器内经 `127.0.0.1` loopback 执行跨服务联调与新旧版本混跑检查。
- **上下文管理**：单仓独立会话，超 4 KiB 工具输出卸载至 CAS 留结构化诊断与 `read_artifact` 句柄，超水位时在安全 Turn 边界生成检查点压缩历史。

> 历史单仓 `rpcx` 评测、分布式混沌压测与 LLM Gateway 实验均完整归档在 Git Tag `v1-legacy-snapshot`。

## 文档与实测报告

- 架构设计与不变量规格：[docs/multirepo/SPEC.md](docs/multirepo/SPEC.md)
- 真实模型、MySQL 与 Docker 实测报告：[docs/multirepo/EVAL_REPORT.md](docs/multirepo/EVAL_REPORT.md)
- 文档目录与历史归档说明：[docs/README.md](docs/README.md)

## 代码结构

| 位置 | 职责 |
| --- | --- |
| `cmd/harness` | CLI 入口：`harness step`、`harness multirepo analyze`、`harness multirepo eval` |
| `internal/multirepo/graph` | `go.mod` 编译边 + 服务拓扑运行边 DAG、`go/types` 导出签名/常量值 Diff 与下游调用点分析 |
| `internal/orchestrator` | `ChangeSet` DAG 调度、MySQL 控制面持久化、在线两级预算、步级崩溃接管、`DeliveryProxy` 与两阶段 `GOWORK=off` 发布 |
| `internal/verifier` | 跨仓 `GOWORK` / `GOWORK=off` 验收、`go test -json` 基线核对、Nonce 冻结测试验签、本地模块发布与容器内跨服务混跑联调 |
| `internal/execution`、`repotools`、`quality` | `--network=none` Docker 隔离、具名只读挂载、`GOCACHE` 防投毒、受限仓库工具与证据绑定质量门禁 |
| `internal/cas`、`contextmgr` | 单机共享盘内容寻址存储（含 `mtime/size` stat cache）、大输出卸载、`read_artifact` 与安全边界检查点压缩 |
| `internal/dist/store`、`dist/worker`、`dist/verify` | MySQL 8.4 事务租约、静态 `effective_rank` 无 `filesort` 领取、两级预算与交付意图、`MockPRServer` |
| `internal/eval`、`scenarios/multirepo` | 4 仓 Go 微服务靶场（含 `order-svc → billing-svc` 真实 HTTP 调用与仓外冻结测试）、10 任务基准集与强基线评测器 |
| `internal/agent`、`deepseek`、`budget`、`stepresume` | Agent 循环、DeepSeek 客户端（含 `CacheHitTokens` 统计）、预算与单仓步级日志 |

## 本地运行与验证

需要 Go 1.26；Docker（用于容器隔离与跨服务联调）与本地 MySQL 8.4（用于分布式存储、预算与多进程接管测试）为可选依赖，不可用时对应测试自动跳过。

```sh
# 全量测试（串行避免 MySQL 测试库竞争）
go test -p 1 ./...

# 离线分析 4 仓编译依赖与服务拓扑
go run ./cmd/harness multirepo analyze \
  --repo platform-idl=scenarios/multirepo/fixtures/baseline/platform-idl \
  --repo platform-sdk=scenarios/multirepo/fixtures/baseline/platform-sdk \
  --repo billing-svc=scenarios/multirepo/fixtures/baseline/billing-svc \
  --repo order-svc=scenarios/multirepo/fixtures/baseline/order-svc \
  --topology scenarios/multirepo/fixtures/topology.json

# 运行强基线 vs 多仓运行时真模型评测（需在环境变量或 .env 中配置 DEEPSEEK_API_KEY）
go run ./cmd/harness multirepo eval --tasks T01,T02,T03,T07,T10 --repeats 1 --backend local --env-file .env
```
