# 实测评测报告（Fair Docker + DeepSeek Evaluation）

> **生成时间**：`2026-12-20` · **原始数据（已入库可审计）**：
> - E1 10 任务 × 3 轮（60 Trials）原始 JSON：[docs/multirepo/eval_data/e1_10x3_docker.json](eval_data/e1_10x3_docker.json)
> - N = 4 / 8 / 16 扩展曲线与缓存折后费用原始 JSON：[docs/multirepo/eval_data/scaling_report.json](eval_data/scaling_report.json)
>
> **模型**：DeepSeek（`.env` 中 `DEEPSEEK_MODEL`，所有真模型实验均基于真实 API 调用）
> **沙箱镜像**：`golang:1.26.5-bookworm@sha256:53eeac89074db483fdf0ab3be1df32bf6e47562263d2d0d6baa7f26acb4957dd`（OrbStack Docker，`--network=none --read-only --cap-drop=ALL --user=65534:65534`）

---

## 1. 公平对照协议与计价模型

1. **等总预算与显式单轮上限**：两组共享相同的总模型调用上限（E1 为 36 次/轮，扩展实验为 `10 × (N-1)` 次/轮）与最大修复轮次（3 轮）。为便于复核，明确记录单轮调用上限差异：E1 中 `baseline_single_agent` 每轮上限为 18 次，`multirepo_runtime` 每节点每轮上限为 12 次（均受全局总上限约束）。
2. **等门禁与脱敏回喂**：两组均运行相同的独立 `internal/gate` 管线（`PurityGate` + 合并 `GoTestGate` + 独立容器 `FrozenTestGate`，默认 `FrozenFeedbackNames` 脱敏）。注：E1 10 任务基准中目前仅 `order-svc` 配置了仓外隐藏冻结测试（`OrderFrozenTestFile`），其余仓库以基线通过集合 + 跨服务黑盒探针验收。
3. **等预测性发版验证流水线**：两组产出均执行相同的预测性 `GOWORK=off` 编译复验与 `topology.json` 黑盒跨服务探针。
4. **缓存折算费用模型（Token ≠ 真实美元费用）**：基于 DeepSeek 公开单价按实际 `CacheHitTokens` / `CacheMissTokens` 折算——缓存命中输入 `$0.028 / 1M`，未命中输入 `$0.280 / 1M`，输出 `$0.420 / 1M`。
5. **对称基础设施重试**：评测器已补齐对双方对称的瞬时基础设施重试（Docker 守护进程信号 / 传输层 EOF 最多重试 1 次），同时运行时层已为 `agent.ErrModelTransport` 补齐受预算约束的指数退避重试。

---

## 2. E1：10 任务 × 3 次重复（共 60 轮）Docker 真模型对照

原始逐轮数据见 [e1_10x3_docker.json](eval_data/e1_10x3_docker.json)（该 60 轮数据在引入 `CacheHitTokens` 字段与 `ErrModelTransport` 自动重试前采集，故本表仅报真实采集的原始 Token 与通过率；缓存折算美元费用见第 3 节 N=4/8/16 实测）。

### 2.1 汇总统计（95% Wilson 置信区间）

| 对照组 | 总轮数 | Overlay 通过 | 预测性 `GOWORK=off` 通过 | 黑盒契约通过 | 端到端通过率（95% Wilson CI） | 平均调用 | 平均总 Token | 平均耗时 |
|---|---:|---:|---:|---:|---|---:|---:|---:|
| `baseline_single_agent` | 30 | 30/30 | 29/30 | 29/30 | **29/30 (96.7%, [83.3%, 99.4%])** | 19.0 | 150,705 | 48.9s |
| `multirepo_runtime` | 30 | 26/30 | 25/30 | 25/30 | **25/30 (83.3%, [66.4%, 92.7%])** | 19.0 | 89,998 (-40.3%) | 44.4s (-9.2%) |

### 2.2 失败归因（不回避不利证据）

两组在 `T02–T09`（8 任务 × 3 轮 = 24/24）上均取得 **100%** 端到端通过；全部 6 次失败均出现在 3 仓组合任务 `T01` 与 `T10`：
- **`baseline_single_agent`（1 次失败）**：`T10 rep3` 出现 Docker 容器 490s 超时失败。
- **`multirepo_runtime`（5 次失败）**：
  1. **多会话冷启动分摊调用预算（2 次：`T01 rep1`、`T10 rep1`）**：3 个独立仓会话各自消耗约 10–12 次探索与编辑调用，在 36 次总预算下余量不足。
  2. **按仓隔离导致的跨服务契约上下文损失（1 次：`T01 rep2`）**：3 个仓单测均绿（`overlay=true`），但隔离后的 `order-svc` 看不到 `billing-svc` 新加的必填 `X-Tenant-ID` 校验，直到 `Release` 阶段才被黑盒探针拦截并回滚（而单 Agent 基线同时看到两仓代码，一次改对）。这说明按仓隔离不仅需要发布期契约回馈通道，也需要通过上游服务契约说明或 `MigrationGuide` 显式传递跨服务约束。
  3. **基础设施与传输中断（2 次：`T10 rep2` DeepSeek 传输中断；`T10 rep3` Docker `create` 信号中断）**：当时 runtime 尚未对 `ErrModelTransport` 做退避重试，现已在本版本补齐。

---

## 3. N = 4 / 8 / 16 多仓扩展曲线与缓存折后真实费用实测

复现命令：
```sh
go run ./cmd/harness eval --scaling --sizes 4,8,16 --concurrency 3 --out docs/multirepo/eval_data
```

原始 JSON：[docs/multirepo/eval_data/scaling_report.json](eval_data/scaling_report.json)

场景：1 个 `External` 契约仓 `core-idl` 发生破坏性升级（`RequestContext` → 必填 `TenantContext` + `NewError` 增加 `retryable bool`），下游 `N-1` 个独立微服务仓（`svc-01..svc-(N-1)`）同步迁移并通过独立 Gate 与预测性 `GOWORK=off` 验收；双方共享等额调用预算 `10 × (N-1)`。

| 仓库数 N | 对照组 | 调用预算 | 服务通过 | `GOWORK=off` | 全部通过 | 实际调用 | 总 Token | **缓存命中率** | **缓存折后费用 (USD)** | 端到端耗时 |
|---:|---|---:|---:|---|---|---:|---:|---:|---:|---:|
| **4** | `baseline_single_agent` | 30 | 3/3 | true | **true** | 14 | 45,515 | **89.3%** | **$0.0035** | 21.9s |
| **4** | `multirepo_runtime` | 30 | 3/3 | true | **true** | 24 | 74,915 | 83.6% | **$0.0067** | **21.4s** (-2.3%) |
| **8** | `baseline_single_agent` | 70 | 7/7 | true | **true** | 30 | 271,503 | **95.7%** | **$0.0132** | 54.3s |
| **8** | `multirepo_runtime` | 70 | 7/7 | true | **true** | 53 | **159,619 (-41.2%)** | 86.2% | **$0.0129** (-2.3%) | **42.6s** (-21.5%) |
| **16** | `baseline_single_agent` | 150 | 15/15 | true | **true** | 49 | 549,001 | **97.0%** | **$0.0237** | 118.2s |
| **16** | `multirepo_runtime` | 150 | 15/15 | true | **true** | 120 | **378,594 (-31.0%)** | 87.6% | **$0.0302** (+27.4%) | **102.0s** (-13.7%) |

> **实测打破了“原始 Token 降 40% = 费用降 40%”的误区**：
> 1. **在能装进单次上下文窗口的小型服务集合上，单 Agent 凭借 95.7%–97.0% 的前缀缓存命中率，实际美元费用反而与多仓运行时打平甚至更低**（`N=8` 几乎打平 `$0.0132 vs $0.0129`，`N=16` 基线 `$0.0237` 低于运行时 `$0.0302`），因为多仓运行时为 `N-1` 个独立会话分别支付了冷启动系统前缀缓存未命中（命中率 83.6%–87.6%）与更多输出 Token。
> 2. **多仓运行时在当前规模下真实兑现的量化收益是并行耗时缩短（`concurrency=3` 时 `N=8` 快 21.5%、`N=16` 快 13.7%）与总 Token 峰值削减（`-31%` 至 `-41%`）**；当真实业务仓库体量超出单个模型上下文窗口上限时，单仓隔离可避免单会话溢窗退化。
> 3. **明确的后续优化点**：将跨仓不变的系统指令与工具 Schema 保留在完全一致的 System 前缀、把单仓差异化的 `MigrationContract`/`CallSites` 移至首条 User 消息，可让 `N-1` 个节点共享供应商侧 KV 缓存前缀，缩小缓存命中率差距。

---

## 4. 沙箱性能、交付 Outbox 与核心不变量实测验证

| 验证项 | 对应测试 | 实测结果 |
|---|---|---|
| **持久化 Outbox、幂等推送、PR 降级与关闭、非 `v0.1.0` 预测发版** | `TestRuntime_OutboxCrashRecoveryDemoteCloseAndNonV010PredictiveRelease`、`TestLocalBareForge_LeaseOnRefConflictAndIdempotentPR` | 通过 `spec.Forge`（与 CLI 同一生产路径）完成 Draft/Ready 推送；重复推送同一快照在 `expectedOldSHA` 过期时按远端 tree 一致性幂等返回原 SHA（不同快照仍返回 `ErrRefConflict`）；真实基线 `v1.4.2 → v1.5.0` 通过 `GOWORK=off` 预测验证且交付产物剥离合成 `go.sum` 哈希；`Reject` 自动将远端 Ready PR 降级回 Draft；`Cancel` 关闭远端 PR 并删除远端分支；注入 `ErrModelTransport` 自动退避重试通过。 |
| **两轮间崩溃恢复（不重跑 LLM + 保留门禁反馈）** | `TestRuntime_BetweenRoundsCrashRecoveryPreservesGateFeedbackWithoutRerunningLLM`、`TestRuntime_CrashResumeMidLoopAndBudgetRecovery` | 第 1 轮 `PhaseDone` + 门禁失败后崩溃，重启直接进入第 2 轮并携带第 1 轮 `LastGate.Feedback`（不重跑第 1 轮模型）；轮内崩溃从 `Continuation` 续跑并由 `budget.Ledger` 跨代精确保留 `KnownTokens`。 |
| **状态机、Outbox 生命周期、External 穿透传播与 `fsync` 故障标废** | `TestWorkflow_DurableOutboxDemoteCloseAndExternalTransitivePropagation`、`TestWorkflow_RandomizedModelInvariants`、`TestFileJournal_FsyncFailurePoisonsWriterAndPreservesIntegrity` | `External A → External B → Agent C` 传递失效穿透 `External` 且传递闭包 `PinnedUpstreams` 满足 `I1`；2,000 步随机转移零不变量违反；`fsync` 失败截断回写前偏移并标废 writer（`ErrJournalPoisoned`），重启无损恢复。 |
| **Docker 沙箱只读预热种子加速** | `TestDockerSession_WarmSeedAndFastReuse`、`TestGate_DockerWarmSeedPipelineAndGenericContractMatrix` | 基线一次预热 ~5–10s；Agent 长寿 `Session` (`docker exec`) 单次 `go test -vet=all -json` 约 **`121–130ms`**；完整隔离验收流水线由 ~37s 降至 **~4s**；只读种子挂载拦截写入（零缓存投毒）。 |
| **通用 `topology.json` 混跑矩阵与策略判定** | `TestGate_DockerWarmSeedPipelineAndGenericContractMatrix`、`gate.EvaluateCompatibility` | 零硬编码服务名，由 `fixtures/topology.json` + 外部黑盒探针在 `--network=none` 容器内运行 `new→new` / `new→old` / `old→new`；按边配置 `strict` / `forward_only` / `breaking_coordinated` 策略，不再静默放行滚动升级不兼容。 |
| **LLM Reward-Hacking 缓解与脱敏回喂** | `TestGate_PurityAndAntiCheat`、`TestGate_FrozenNonceAndRedactedFeedback` | 拦截 `TestMain`/`init` `os.Exit(0)`、删/跳过基线测试、`test2json` 伪造 stdout、残留 `go.work`、篡改受保护路径、验收挂载可写 `GOCACHE` 及 `_` 匿名冻结测试参数；默认 `FrozenFeedbackNames` 脱敏隐藏冻结测试路径与断言正文（对抗主动恶意读盘代码依赖进程外黑盒 `ContractGate`）。 |
