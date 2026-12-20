# 实测评测报告（Fair Docker + DeepSeek Evaluation）

> **生成时间**：`2026-12-20` · **代码分支**：`refactor/workflow-kernel`
> **模型**：DeepSeek（`.env` 中 `DEEPSEEK_MODEL`，所有真模型实验均基于真实 API 调用）
> **沙箱镜像**：`golang:1.26.5-bookworm@sha256:53eeac89074db483fdf0ab3be1df32bf6e47562263d2d0d6baa7f26acb4957dd`（OrbStack Docker，`--network=none --read-only --cap-drop=ALL --user=65534:65534`）

---

## 1. 公平对照协议（消除历史评测偏差）

为确保 A/B 对比不存在结构性偏斜，本次评测在 `internal/eval` 中对两组施加严格对称约束：

1. **等预算（Equal Call Budget）**：`baseline_single_agent`（单通用 Agent + 4 仓全部可见 + 可用 `go.work`）与 `multirepo_runtime`（单写者事件溯源多仓运行时）共享完全相同的总模型调用上限（**36 次调用/轮**）与最大修复轮次（**3 轮**）。
2. **等门禁与脱敏回喂（Equal Gate Feedback）**：两组在每轮结束后均运行完全相同的独立 `internal/gate` 管线（`PurityGate` + 合并 `GoTestGate` + 独立容器 `FrozenTestGate`，默认 `FrozenFeedbackNames` 脱敏隐藏冻结测试源码路径与断言细节）。
3. **等发布态流水线（Identical Deterministic Release Pipeline）**：两组产出均执行**完全相同的确定性发布流程**（本地只读 `GOMODCACHE` 发布 → `BumpGoModRequires` 升级 `go.mod`/`go.sum` → `GOWORK=off` + `GOPROXY=off` 离线复验 → 由 `topology.json` 与外部黑盒探针驱动的 `--network=none` 容器内跨服务联调）。
4. **统一 Docker 沙箱与共享只读预热缓存**：基线一次性预热只读 `GoCacheSeedDir`，两组均在真实隔离 Docker 容器内编译与验收。

---

## 2. E1：10 任务 × 3 次重复（共 60 轮）Docker 真模型对照结果

复现命令：
```sh
go run ./cmd/harness eval --tasks all --arms baseline,runtime --repeats 3 --budget 36 --rounds 3 --concurrency 2 --out runs/eval-final-docker
```

### 2.1 汇总统计（95% Wilson 置信区间）

| 对照组 | 总轮数 | Overlay 通过 | `GOWORK=off` 通过 | 黑盒契约通过 | 端到端通过率（95% Wilson CI） | 平均调用次数 | 平均总 Token | 平均耗时 |
|---|---:|---:|---:|---:|---|---:|---:|---:|
| `baseline_single_agent` | 30 | 30/30 | 29/30 | 29/30 | **29/30 (96.7%, [83.3%, 99.4%])** | 19.0 | 150,705 | 48.9s |
| `multirepo_runtime` | 30 | 26/30 | 25/30 | 25/30 | **25/30 (83.3%, [66.4%, 92.7%])** | 19.0 | **89,998 (-40.3%)** | **44.4s (-9.2%)** |

> **关键发现与诚实结论**：
> 1. **上下文切分的 Token 收益在真实负载下显著成立**：在总调用次数完全持平（均为 19.0 次/轮）的前提下，`multirepo_runtime` 将平均总 Token 消耗从 **150,705 降至 89,998（下降 40.3%）**，平均耗时下降 **9.2%**；在跨 3 仓大面积重命名任务 `T06` 上，`baseline` 单轮最高消耗 321K Token，而 `runtime` 稳定在 91K–107K Token（**节省约 66%**）。
> 2. **T02–T09（8 个任务 × 3 轮 = 24/24）两组均达到 100% 端到端通过**：说明在 4 仓小型靶场上，给足 `go.work`、等额门禁回喂与相同确定性 `bump + GOWORK=off` 流水线后，单通用 Agent 本身就是极强的基线；多仓编排的价值在**上下文成本随仓库数增长时的线性隔离**以及**长流程可恢复性、语义风控与事务化交付**，而非在 4 个小仓上靠不对称脚本刷出悬殊通过率。
> 3. **5 次失败归因分析（全部集中在 3 仓组合改造 `T01` 与 `T10`）**：
>    - **多会话冷启动分摊调用预算（2 次：`T01 rep1`、`T10 rep1`）**：3 个独立节点各自需 ~10–12 次工具/模型交互，在 36 次全局硬预算下若某节点进入第 2 轮修复，下游节点即触发预算上限。
>    - **黑盒跨服务契约成功拦下“单测全绿但联调 400”缺陷（1 次：`T01 rep2`）**：3 个仓各自单测与冻结测试全部通过（`overlay=true`），但 `order-svc` 未向 `billing-svc` 透传 `X-Tenant-ID`，`Release` 阶段黑盒探针拦截（`billing-svc returned HTTP 400: tenant_id is required`）并事务回滚。当前发布阶段失败直接回滚终止，未自动回馈跨服务诊断给 `order-svc` 触发额外修复轮次，这是后续可直接改进的明确演进点。
>    - **外部瞬时故障（2 次：`T10 rep2` 模型传输中断；`T10 rep3` Docker 守护进程信号中断）**：同期 `baseline` 在 `T10 rep3` 也出现 490s 容器超时失败。

### 2.2 逐轮明细（60 Trials）

| Task | Rep | Arm | Overlay | `GOWORK=off` | Contract | All | Calls | Tokens | Duration | 备注 |
|---|---:|---|---|---|---|---|---:|---:|---:|---|
| `T01_tenant_context_upgrade` | 1 | `baseline_single_agent` | true | true | true | true | 18 | 143,068 | 35.5s | |
| `T01_tenant_context_upgrade` | 1 | `multirepo_runtime` | false | false | false | false | 36 | 269,800 | 66.3s | `order-svc` 触发 36 次总调用上限 |
| `T01_tenant_context_upgrade` | 2 | `baseline_single_agent` | true | true | true | true | 18 | 152,173 | 35.0s | |
| `T01_tenant_context_upgrade` | 2 | `multirepo_runtime` | true | false | false | false | 35 | 218,974 | 78.1s | 黑盒契约拦截 `HTTP 400 tenant_id is required` 并回滚发布 |
| `T01_tenant_context_upgrade` | 3 | `baseline_single_agent` | true | true | true | true | 36 | 417,905 | 63.7s | |
| `T01_tenant_context_upgrade` | 3 | `multirepo_runtime` | true | true | true | true | 33 | 200,658 | 71.1s | |
| `T02_billing_mandatory_tenant_header` | 1 | `baseline_single_agent` | true | true | true | true | 18 | 105,070 | 26.4s | |
| `T02_billing_mandatory_tenant_header` | 1 | `multirepo_runtime` | true | true | true | true | 9 | 37,619 | 25.6s | |
| `T02_billing_mandatory_tenant_header` | 2 | `baseline_single_agent` | true | true | true | true | 15 | 83,287 | 24.4s | |
| `T02_billing_mandatory_tenant_header` | 2 | `multirepo_runtime` | true | true | true | true | 12 | 63,766 | 27.1s | |
| `T02_billing_mandatory_tenant_header` | 3 | `baseline_single_agent` | true | true | true | true | 17 | 88,264 | 27.2s | |
| `T02_billing_mandatory_tenant_header` | 3 | `multirepo_runtime` | true | true | true | true | 11 | 48,325 | 25.6s | |
| `T03_sdk_stream_options` | 1–3 | `baseline_single_agent` | 3/3 | 3/3 | 3/3 | **3/3** | 16.0 | 80,068 | 28.4s | 3 轮均值 |
| `T03_sdk_stream_options` | 1–3 | `multirepo_runtime` | 3/3 | 3/3 | 3/3 | **3/3** | 15.3 | 58,028 | 38.5s | 3 轮均值（-27.5% Token） |
| `T04_idl_error_retryable_only` | 1–3 | `baseline_single_agent` | 3/3 | 3/3 | 3/3 | **3/3** | 14.7 | 93,901 | 30.3s | 3 轮均值 |
| `T04_idl_error_retryable_only` | 1–3 | `multirepo_runtime` | 3/3 | 3/3 | 3/3 | **3/3** | 25.0 | 94,794 | 55.3s | 3 轮均值 |
| `T05_sdk_call_options_param` | 1–3 | `baseline_single_agent` | 3/3 | 3/3 | 3/3 | **3/3** | 16.3 | 107,213 | 29.9s | 3 轮均值 |
| `T05_sdk_call_options_param` | 1–3 | `multirepo_runtime` | 3/3 | 3/3 | 3/3 | **3/3** | 17.3 | 72,151 | 40.1s | 3 轮均值（-32.7% Token） |
| `T06_idl_rename_trace_to_correlation_id` | 1–3 | `baseline_single_agent` | 3/3 | 3/3 | 3/3 | **3/3** | 26.7 | 256,471 | 46.2s | 3 轮均值 |
| `T06_idl_rename_trace_to_correlation_id` | 1–3 | `multirepo_runtime` | 3/3 | 3/3 | 3/3 | **3/3** | 24.0 | 99,100 | 53.2s | 3 轮均值（-61.4% Token） |
| `T07_sdk_transport_close_method` | 1–3 | `baseline_single_agent` | 3/3 | 3/3 | 3/3 | **3/3** | 16.0 | 102,928 | 27.6s | 3 轮均值 |
| `T07_sdk_transport_close_method` | 1–3 | `multirepo_runtime` | 3/3 | 3/3 | 3/3 | **3/3** | 15.3 | 54,724 | 37.2s | 3 轮均值（-46.8% Token） |
| `T08_billing_http_currency_required` | 1–3 | `baseline_single_agent` | 3/3 | 3/3 | 3/3 | **3/3** | 16.7 | 84,907 | 22.5s | 3 轮均值 |
| `T08_billing_http_currency_required` | 1–3 | `multirepo_runtime` | 3/3 | 3/3 | 3/3 | **3/3** | 10.7 | 49,131 | 24.2s | 3 轮均值（-42.1% Token） |
| `T09_sdk_client_config_constructor` | 1–3 | `baseline_single_agent` | 3/3 | 3/3 | 3/3 | **3/3** | 15.3 | 96,102 | 27.0s | 3 轮均值 |
| `T09_sdk_client_config_constructor` | 1–3 | `multirepo_runtime` | 3/3 | 3/3 | 3/3 | **3/3** | 16.3 | 62,673 | 39.6s | 3 轮均值（-34.8% Token） |
| `T10_combined_tenant_and_header` | 1 | `baseline_single_agent` | true | true | true | true | 30 | 397,232 | 59.4s | |
| `T10_combined_tenant_and_header` | 1 | `multirepo_runtime` | false | false | false | false | 36 | 224,388 | 64.7s | `order-svc` 触发 36 次总调用上限 |
| `T10_combined_tenant_and_header` | 2 | `baseline_single_agent` | true | true | true | true | 35 | 508,294 | 70.5s | |
| `T10_combined_tenant_and_header` | 2 | `multirepo_runtime` | false | false | false | false | 27 | 164,607 | 67.5s | DeepSeek 传输中断（`billing-svc` round 2） |
| `T10_combined_tenant_and_header` | 3 | `baseline_single_agent` | true | false | false | false | 18 | 161,091 | 490.0s | 容器执行超时 |
| `T10_combined_tenant_and_header` | 3 | `multirepo_runtime` | false | false | false | false | 0 | 0 | 40.6s | Docker `create` 信号中断 |

---

## 3. 沙箱加速与关键子系统实测验证

| 验证项 | 对应测试 | 实测结果 |
|---|---|---|
| **Docker 沙箱只读预热种子加速** | `TestDockerSession_WarmSeedAndFastReuse`、`TestGate_DockerWarmSeedPipelineAndGenericContractMatrix` | 基线一次预热 `~10.0s`；Agent 长寿 `Session` (`docker exec`) 单次 `go test -vet=all -json` 仅 **`121ms–130ms`**；独立验收完整流水线（基线+纯净+vet+test+独立冻结测试容器）由旧版 `36.9s` 降至 **`3.9s–4.3s`（~9x 加速）**；容器尝试写 `/var/cache/go-seed` 被只读挂载拒绝（零缓存投毒）。 |
| **通用 `topology.json` 混跑矩阵** | `TestGate_DockerWarmSeedPipelineAndGenericContractMatrix` | 零硬编码仓库名，直接由 `fixtures/topology.json` + `probes/order_billing` 在 `--network=none` 容器内运行：`new→new` PASS、`new→old` PASS、`old→new` 准确拦截 `HTTP 400: missing required header X-Tenant-ID`。 |
| **纯函数状态机与 FileJournal 不变量** | `TestWorkflow_RandomizedModelInvariants`、`TestFileJournal_AppendLoadTornTailCorruptionAndFlock` | 10 组随机种子 × 200 步（共 2,000 次随机转移）`CheckInvariants` 零违反且 `Fold(history) == State`；验证 torn-tail 截断恢复、中间字节损坏 fail-closed（`ErrJournalCorrupt`）与双写 `writer.ErrBusy` 拒绝。 |
| **步级崩溃恢复与预算跨代守恒** | `TestRuntime_CrashResumeMidLoopAndBudgetRecovery` | 在工具提交后、第 2 次模型调用前强制取消并关闭 `Coordinator`，重启从 `FileJournal` + `Continuation` 恢复，不重跑已完成工具，且 `budget.Ledger` 经 `RecoverSnapshot` + `Activate` 进入第 2 代精确保留累计 `KnownTokens = 265`。 |
| **先重跑分流与人工审核出口** | `TestRuntime_UpstreamRevisionReverifySemanticRiskAndHumanApprove` | 上游纯内部修订以 **0 次 LLM** 自动重验通过；可变参数签名变更编译通过但符号交集非空，以 **0 次 LLM** 转 `needs_attention` 并经 `Approve` 放行。 |
| **零硬编码外部 3 仓泛化 + Forge CAS** | `TestRuntime_SpecEndToEnd_ReleaseAndForgeDelivery` | 脱离 `scenarios/multirepo` 独立构建 3 仓 `changeset.json`（含人工 `MigrationGuide`），端到端完成 DAG 改造、`GOWORK=off` 发版复验与 `LocalBareForge` Draft/Ready 双阶段 `--force-with-lease` 推送。 |
| **防作弊与脱敏回喂** | `TestGate_PurityAndAntiCheat`、`TestGate_FrozenNonceAndRedactedFeedback` | 拦截 `TestMain`/`init` `os.Exit(0)`、`test2json` 伪造 stdout、残留 `go.work`、篡改受保护文件与验收挂载可写 `GOCACHE`；`FrozenFeedbackNames` 默认回喂去除冻结测试路径与断言正文。 |
