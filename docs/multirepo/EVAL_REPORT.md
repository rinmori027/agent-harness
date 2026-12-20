# 实测评测报告（Fresh-Code Docker + DeepSeek Evaluation）

> **采集时间**：`2026-12-20`（全部三套实验均在最新代码 commit `ad73c12` 上一次性采集，原始逐轮 JSON 全部入库可复核）
> - **实验一（E1，10 任务 × 3 轮 = 60 Trials）**：[docs/multirepo/eval_data/e1_10x3_docker.json](eval_data/e1_10x3_docker.json)
> - **实验二（4 层级联异构扩展，N = 4 / 8 / 12 × 3 轮 = 18 Trials）**：[docs/multirepo/eval_data/scaling_cascading_docker.json](eval_data/scaling_cascading_docker.json)
> - **实验三（大仓上下文溢窗，8 仓 85 文件 135.9 KiB × 3 轮 = 6 Trials）**：[docs/multirepo/eval_data/overflow_docker.json](eval_data/overflow_docker.json)
>
> **模型**：DeepSeek（`.env` 中 `DEEPSEEK_MODEL`，全部 84 次试次均基于真实 API 调用）
> **沙箱镜像**：`golang:1.26.5-bookworm@sha256:53eeac89074db483fdf0ab3be1df32bf6e47562263d2d0d6baa7f26acb4957dd`（OrbStack Docker，`--network=none --read-only --cap-drop=ALL --user=65534:65534`）

---

## 0. 核心实测结论（明确项目工程价值边界）

综合 84 次全 Docker 真模型试次，**多仓编排运行时与单 Agent 基线的收益边界清晰可量化**：

1. **小仓、全部代码可轻松装入单会话窗口时（E1 4 仓基准 & 扩展实验 N=4）**：单 Agent 在通过率（E1 `96.7%` vs `86.7%`）与小规模串行延迟上仍具优势；`multirepo_runtime` 在 E1 上平均节省 **16.9% 缓存折后美元成本**（`$0.0069` vs `$0.0083`）与 **33.1% 总 Token**，并在最复杂的组合任务 `T10` 上由旧版 0/3 提升至 **3/3 (100%)**。
2. **级联异构多仓扩展（4 层依赖 DAG `core-idl → shared-sdk → domain-* → 4 类异构服务`）**：两条曲线在 **`N ≈ 8`** 处交叉——受管仓从 3 个增至 11 个（3.67×）时，`multirepo_runtime` 保持线性扩展（总 Token **3.53×**、真实美元成本 **3.24×**），而单 Agent 即使 KV 前缀缓存命中率高达 **97.0%**，总 Token 仍膨胀 **8.19×**、真实美元成本膨胀 **5.58×**；到 **`N = 12`** 时，`multirepo_runtime` 在**真实美元成本（−31.0%）**、**总 Token（−61.0%）** 与 **墙钟延迟（−26.2%）** 上全部显著胜出。
3. **大仓超出单上下文窗口时（8 仓 85 文件 135.9 KiB，双组对称 32K 窗口）**：单 Agent 触发 **2.3 次压缩**（Rep 1 & Rep 3 均触发 3 次压缩后丢失早期仓库细节耗尽预算），端到端通过率跌至 **1/3 (33%)**；`multirepo_runtime` 按仓隔离将单会话峰值压低 **44.1%**（`14,728` vs `26,355` tokens，**0 次压缩**），实现 **3/3 (100%) 通过**、**墙钟耗时 −46.3%**（`135.3s` vs `251.9s`）、**真实美元成本 −19.7%**（`$0.0570 ± $0.0040` vs `$0.0710 ± $0.0259`，方差缩小 6.5 倍）。

---

## 1. 公平对照协议与计价模型

1. **等总预算与显式单轮上限**：三套实验双组均采用完全相等的总模型调用上限（E1 `36` 次、扩展实验 `10×(N-1)` 次、溢窗实验 `140` 次）与最大修复轮次（3 轮）。为便于复核，明确记录单轮上限：E1 中 `baseline_single_agent` 每轮上限 `18`，`multirepo_runtime` 每节点每轮上限 `12`；溢窗实验 `baseline` 每轮 `70`，`runtime` 每节点每轮 `20`（均受全局总预算硬约束）。
2. **等门禁与脱敏回喂**：双组共享同一套独立 `internal/gate` 管线（`PurityGate` + 合并 `GoTestGate` + 独立容器 `FrozenTestGate`，默认 `FrozenFeedbackNames` 脱敏）。注：E1 中仅 `order-svc` 配置了仓外隐藏冻结测试，其余仓库以基线通过集合 + 跨服务黑盒探针验收。
3. **等预测性发版验证流水线**：双组产出均执行相同的预测性 `GOWORK=off` 编译复验（扩展与溢窗实验启用真实 `v1.0.0` git tag + `StrictBaselineTags: true`）与 `topology.json` 黑盒跨服务探针。
4. **缓存折算真实美元费用（Token ≠ 成本）**：按 DeepSeek 公开单价依据 API 实测返回的 `CacheHitTokens` / `CacheMissTokens` 计算——缓存命中输入 `$0.028 / 1M`，未命中输入 `$0.280 / 1M`，输出 `$0.420 / 1M`。
5. **对称基础设施重试**：双组均享有对称的瞬时基础设施重试（Docker 守护进程/传输 EOF），且运行时层内置受预算约束的 `ErrModelTransport` 退避重试。

---

## 2. 实验一（E1）：10 任务 × 3 次重复（共 60 轮）最新代码 Docker 对照

复现命令：
```sh
go run ./cmd/harness eval --tasks all --arms baseline,runtime --repeats 3 --budget 36 --rounds 3 --concurrency 2 --out docs/multirepo/eval_data/e1_v2
```

原始逐轮 JSON：[docs/multirepo/eval_data/e1_10x3_docker.json](eval_data/e1_10x3_docker.json)

### 2.1 汇总统计（95% Wilson 置信区间 + 缓存折后真实美元成本）

| 对照组 | 总轮数 | Overlay 通过 | 预测性 `GOWORK=off` 通过 | 黑盒契约通过 | 端到端通过率（95% Wilson CI） | 平均调用 | 平均总 Token | 平均缓存命中 | **平均折后费用 (USD)** | 平均耗时 |
|---|---:|---:|---:|---:|---|---:|---:|---:|---:|---:|
| `baseline_single_agent` | 30 | 29/30 | 29/30 | 30/30 | **29/30 (96.7%, [83.3%, 99.4%])** | 19.6 | 156,152 | 92.8% | `$0.0083` | 53.4s |
| `multirepo_runtime` | 30 | 27/30 | 26/30 | 26/30 | **26/30 (86.7%, [70.3%, 94.7%])** | 21.7 | **104,398 (−33.1%)** | 89.3% | **`$0.0069` (−16.9%)** | 56.7s |

### 2.2 逐任务表现与失败归因（不回避不利证据）

- `T02 / T03 / T05 / T06 / T07 / T08 / T09`（7 任务 × 3 轮 = 21/21）：两组均为 **100%** 通过。
- `T10_combined_tenant_and_header`（最复杂 4 仓组合升级）：`multirepo_runtime` **3/3 (100%)** 通过（平均 `$0.0127`），而 `baseline_single_agent` 为 **2/3**（`rep 1` 耗尽 36 次调用，平均 `$0.0181`）。相比旧版代码上 `T10` 的 0/3，补齐 `ErrModelTransport` 重试与两轮间断点恢复后稳定性明显提升。
- **`multirepo_runtime` 的 4 次失败归因**：
  1. **共享调用池节点饿死（2 次：`T01 rep1`、`T01 rep2`）**：`platform-sdk`（10–15 次）+ `billing-svc` 第 2 轮修复（20 次）消耗了 36 次全局预算池中的 30–35 次，导致下游 `order-svc` 仅剩 2–7 次调用而触发预算耗尽。这反映了按仓隔离的真实冷启动开销（每个独立会话需额外 3–5 次读文件/上游调用）。
  2. **跨服务 HTTP 契约上下文隔离（1 次：`T01 rep3`）**：3 仓单测均绿（`overlay=true`），但 `order-svc` 独立会话未看到 `billing-svc` 新增的必填 `X-Tenant-ID` Header 校验，直到 `Release` 阶段被黑盒探针拦截并原子回滚。
  3. **上游缺口误报转人工阻塞（1 次：`T04 rep2`）**：`order-svc` 主动调用 `report_upstream_gap` 进入 `blocked` 等待人工处理，无人值守基准中计为未通过。

---

## 3. 实验二：4 层级联异构多仓扩展曲线（N = 4 / 8 / 12 × 3 次重复）

复现命令：
```sh
go run ./cmd/harness eval --scaling --sizes 4,8,12 --repeats 3 --concurrency 3 --out docs/multirepo/eval_data/scaling_v2
```

原始逐轮 JSON：[docs/multirepo/eval_data/scaling_cascading_docker.json](eval_data/scaling_cascading_docker.json)

拓扑设计：克服旧版“同模板星形拓扑可复制粘贴”的局限，采用 **4 层级联异构 DAG**——`core-idl`（External，真实 `v1.0.0` tag）→ `shared-sdk` → `domain-ledger` & `domain-inventory` → 4 类异构业务服务（`checkout` / `fulfillment` / `invoice` / `settlement`），每格重复 3 次，等总预算 `10 × (N-1)`，双组均过独立 Gate 与 `StrictBaselineTags` 预测性 `GOWORK=off` 校验。

| N 仓数（受管仓） | 对照组 | 通过率 | 调用次数（均值±标准差） | 总 Token | 缓存命中率 | **缓存折后费用 (USD)** | **墙钟耗时 (s)** |
|---:|---|---:|---:|---:|---:|---:|---:|
| **4 (3)** | `baseline_single_agent` | 3/3 (100%) | 19.0 ± 6.9 | 98,082 | 92.0% | **`$0.0059 ± $0.0025`** | **40.6 ± 13.2s** |
| **4 (3)** | `multirepo_runtime` | 3/3 (100%) | 25.0 ± 1.0 | 88,654 (−9.6%) | 87.2% | `$0.0070 ± $0.0003` (+18.6%) | 58.7 ± 3.5s (+44.6%) |
| **8 (7)** | `baseline_single_agent` | 3/3 (100%) | 33.7 ± 2.3 | 307,267 | 95.6% | `$0.0145 ± $0.0012` | 79.9 ± 12.5s |
| **8 (7)** | `multirepo_runtime` | 3/3 (100%) | 59.3 ± 4.7 | 217,164 (−29.3%) | 90.5% | `$0.0153 ± $0.0018` (持平) | 80.3 ± 5.8s (持平) |
| **12 (11)** | `baseline_single_agent` | 3/3 (100%) | 51.7 ± 2.1 | 803,249 (**8.19×** vs N=4) | 97.0% | `$0.0329 ± $0.0035` (**5.58×**) | 143.4 ± 12.1s |
| **12 (11)** | `multirepo_runtime` | 3/3 (100%) | 87.3 ± 6.0 | **313,152 (−61.0%, 3.53×)** | 89.3% | **`$0.0227 ± $0.0020` (−31.0%, 3.24×)** | **105.9 ± 8.5s (−26.2%)** |

> **关键发现**：当多仓存在真实层级依赖与异构业务逻辑时，单 Agent 会话上下文随仓数呈超线性膨胀；即使享受 **97.0%** 前缀缓存折扣，到 `N = 12` 时其真实美元费用仍反超多仓运行时 **+45%**（`$0.0329` vs `$0.0227`，±1σ 区间完全不重叠）。而 `multirepo_runtime` 的成本与 Token 随受管仓数 `3 → 11`（3.67×）保持严格线性（`3.24×` 费用、`3.53×` Token），并在 `N = 12` 同时节省 **26.2%** 墙钟耗时。

---

## 4. 实验三：大仓上下文溢窗对照（8 仓 85 文件 135.9 KiB × 3 次重复）

复现命令：
```sh
go run ./cmd/harness eval --overflow --repeats 3 --budget 140 --context-limit 32000 --concurrency 3 --out docs/multirepo/eval_data/overflow_v2
```

原始逐轮 JSON：[docs/multirepo/eval_data/overflow_docker.json](eval_data/overflow_docker.json)

实验设计：8 个仓库（`core-idl` + `shared-sdk` + 6 个 13 文件多包异构微服务：`orders-svc`、`payments-svc`、`shipping-svc`、`catalog-svc`、`inventory-svc`、`notify-svc`，共 **85 个 Go 文件、135.9 KiB 真实源码**）。双组**完全对称**启用相同的 `contextmgr`（32,000 token 窗口、70% 水位安全边界压缩、超 4 KiB 输出 CAS 卸载 + `read_artifact`），共享等额 **140 次**调用预算（每受管仓 20 次），执行相同的 Docker 门禁与 `StrictBaselineTags` 预测性 `GOWORK=off` 验收。

### 4.1 汇总统计（均值 ± 标准差）

| 对照组 | 全部通过率 | 平均通过仓数 | 峰值单次输入 Token | 平均压缩次数 | 调用次数 | 缓存命中率 | **缓存折后费用 (USD)** | **墙钟耗时 (s)** |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| `baseline_single_agent` | **1/3 (33%)** | 5.3 / 7 | 26,355 | 2.3 | 116.7 ± 40.4 | 95.8% | `$0.0710 ± $0.0259` | 251.9 ± 72.0s |
| `multirepo_runtime` | **3/3 (100%)** | **7.0 / 7** | **14,728 (−44.1%)** | **0.0** | 127.7 ± 10.7 | 94.5% | **`$0.0570 ± $0.0040` (−19.7%)** | **135.3 ± 12.9s (−46.3%)** |

### 4.2 逐轮明细

| Rep | 对照组 | 通过仓数 | `GOWORK=off` | All Pass | 峰值输入 | 压缩次数 | 调用 | 总 Token | 缓存命中 | 费用 (USD) | 耗时 |
|---:|---|---:|---|---|---:|---:|---:|---:|---:|---:|---:|
| 1 | `baseline_single_agent` | 3/7 | false | false | 26,758 | **3** | 140 | 1,971,891 | 95.7% | `$0.0882` | 293.7s |
| 1 | `multirepo_runtime` | **7/7** | true | **true** | 14,224 | **0** | 121 | 1,053,578 | 94.3% | `$0.0548` | 130.5s |
| 2 | `baseline_single_agent` | 7/7 | true | true | 25,779 | 1 | 70 | 880,134 | 96.0% | `$0.0413` | 168.7s |
| 2 | `multirepo_runtime` | **7/7** | true | **true** | 14,305 | **0** | 122 | 1,042,028 | 94.3% | `$0.0546` | 125.5s |
| 3 | `baseline_single_agent` | 6/7 | false | false | 26,528 | **3** | 140 | 1,868,468 | 95.8% | `$0.0836` | 293.2s |
| 3 | `multirepo_runtime` | **7/7** | true | **true** | 15,656 | **0** | 140 | 1,242,929 | 94.8% | `$0.0617` | 149.9s |

> **机制验证**：Rep 2 中单 Agent 仅触发 1 次压缩时仍可高效通关（70 次调用、`$0.0413`）；但只要多仓探索与修复把单会话推向反复压缩（Rep 1 与 Rep 3 均触发 3 次压缩），单 Agent 反复重读与丢失早期仓上下文，耗尽全部 140 次调用仍失败（`3/7`、`6/7`）。按仓隔离使每个会话稳定保持在水位之下（峰值 14.7K、0 次压缩），在通过率、耗时、真实费用与方差四项指标上全部取得优势。

---

## 5. 正确性、期望状态对账、GitHub Forge 与不变量验证清单

| 验证项 | 对应测试 | 实测结果 |
|---|---|---|
| **期望状态对账（消灭场景 A/B 失效残留）与不变量 I6** | `TestWorkflow_DesiredStateReconcileScenariosABAndCancel`、`TestWorkflow_RandomizedModelInvariants` | 上游修订使节点退出 `ready_to_merge` 后，`PlanDeliveryReconciliation` 绝不残留 `push_ready`；`ChangeSetCanceled` 后绝不残留 `push_draft`；2,000 步随机状态机转移零不变量（I1–I6）违反。 |
| **结构化并发与调度-交付解耦** | `TestRuntime_DecoupledDeliveryFailureDoesNotAbortSchedulingAndConvergesOnRetry`、`TestRuntime_StructuredConcurrencyJoinsWorkersAndPreventsReentry` | 单仓 Forge 推送故障持久化 `EventDeliveryFailed` + 指数退避，不中止兄弟节点调度，Forge 恢复后 `SyncDelivery` 完整收敛；取消 `Run()` 阻塞等待全部 worker goroutine 退出（零孤儿泄漏），同进程重入被拒绝。 |
| **真实 GitHub REST + GraphQL Forge** | `TestGitHubForge_EndToEndPushPRDraftReadyCloseAndRedaction`、`TestLocalBareForge_LeaseOnRefConflictAndIdempotentPR` | 纯标准库实现 `--force-with-lease` 幂等推送、REST PR 创建/更新/关闭、GraphQL draft/ready 转换、分支删除与错误日志 Token 脱敏；生产代码零 `deliverytest` 依赖。 |
| **预测性发布加固（真实 git tag、严格升版、审计覆盖）** | `TestRuntime_DesiredStateReconcileDemoteCloseAndNonV010PredictiveRelease`、`TestRuntime_StrictModifiedBumpAndStrictBaselineTagsGuard` | 改过代码的模块同版本号重发（`v1.4.2 → v1.4.2`）直接拒发；`StrictBaselineTags=true` 拦截缺失 `git tag`，打 tag 后以 `BaselineResolution=git_tag` 通过；PR 描述写入上游合入与打 tag 顺序；滚动兼容放行记录 `ApprovedBy`/`Reason`/`RolloutOrder` 进事件日志。 |
| **两轮间与轮内断点恢复 + 预算守恒** | `TestRuntime_BetweenRoundsCrashRecoveryPreservesGateFeedbackWithoutRerunningLLM`、`TestRuntime_CrashResumeMidLoopAndBudgetRecovery` | 第 1 轮 `PhaseDone` + 门禁失败后崩溃直接带 `LastGate.Feedback` 进第 2 轮（不重跑 LLM）；轮内崩溃经 `Continuation` 续跑，`budget.Ledger` 跨代精准保留 `KnownTokens`。 |
| **Docker 沙箱只读预热种子、Root 安全测试与防作弊** | `TestDockerSession_WarmSeedAndFastReuse`、`TestOwnedDockerCannotCreateBeforeIntentIsDurable`、`TestGate_PurityAndAntiCheat` | 长寿 `Session` 单次 `go_check` ~130ms，独立隔离验收 ~4s，零缓存投毒；`TestOwnedDockerCannotCreateBeforeIntentIsDurable` 改用普通文件 `ENOTDIR` 兼容 root 环境。 |
