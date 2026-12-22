# 实测评测报告（Docker + DeepSeek Evaluation）

> **原始逐轮 JSON（全部入库可复核）**：
> - **实验一（E1，10 任务 × 3 轮 = 60 Trials，commit `fc65f03` 采集）**：[docs/multirepo/eval_data/e1_10x3_docker.json](eval_data/e1_10x3_docker.json)
> - **实验二（4 层级联异构扩展，N = 4 / 8 / 12 × 3 轮 = 18 Trials，commit `ad73c12` 采集）**：[docs/multirepo/eval_data/scaling_cascading_docker.json](eval_data/scaling_cascading_docker.json)
> - **实验三（模拟 32K 受限窗口溢窗对照，8 仓 85 文件 135.9 KiB × 3 轮 = 6 Trials，commit `ad73c12` 采集）**：[docs/multirepo/eval_data/overflow_docker.json](eval_data/overflow_docker.json)
>
> **模型**：DeepSeek（`.env` 中 `DEEPSEEK_MODEL`，全部 84 次试次均基于真实 API 调用）
> **沙箱镜像**：`golang:1.26.5-bookworm@sha256:53eeac89074db483fdf0ab3be1df32bf6e47562263d2d0d6baa7f26acb4957dd`（OrbStack Docker，`--network=none --read-only --cap-drop=ALL --user=65534:65534`）
> **延伸实测报告**：针对工作单元粒度（`per_module`/`single`/`adaptive`）、接口先行推测并行（`spec`/`adaptive_spec`/`spec_graded`）与行为变更分级失效（`conservative` vs `graded`）的 74 修订差分 Oracle、24 格机制模拟与 259 次真模型实测报告见 [EVAL_REPORT_ORCHESTRATION.md](EVAL_REPORT_ORCHESTRATION.md)。

---

## 0. 核心实测结论（诚实界定适用边界）

综合 84 次全 Docker 真模型试次，**多仓编排运行时与单 Agent 基线的收益边界清晰如下**：

1. **小仓、全部代码可轻松装入单会话窗口时（E1 4 仓基准 & 扩展实验 N=4）**：单 Agent 通过率仍略高（E1 `29/30 = 96.7%` vs `27/30 = 90.0%`，95% CI 重叠）且串行小仓耗时更短；`multirepo_runtime` 在加入每节点保底预算池（`FairCallPool`）与发布期契约回馈（`RunReleaseWithFeedback`）后，E1 通过率由旧版 `83.3% → 86.7%` 提升至 **`90.0%`**（`T02–T10` 共 9 个任务全部 **27/27 = 100%** 通过），且平均节省 **14.1% 缓存折后美元成本**（`$0.0067` vs `$0.0078`）与 **30.8% 总 Token**。
2. **4 层级联异构多仓扩展（`core-idl → shared-sdk → domain-* → 4 类异构服务`）**：两条曲线在 **`N ≈ 8`** 处交叉——受管仓从 3 个增至 11 个（3.67×）时，`multirepo_runtime` 保持线性扩展（总 Token **3.53×**、真实美元成本 **3.24×**），而单 Agent 即使 KV 前缀缓存命中率高达 **97.0%**，总 Token 仍膨胀 **8.19×**、真实美元成本膨胀 **5.58×**；到 **`N = 12`** 时，`multirepo_runtime` 在**真实美元成本（−31.0%，±1σ 不重叠）**、**总 Token（−61.0%）** 与 **墙钟延迟（−26.2%）** 上均占优。
3. **模拟 32K 受限上下文窗口溢窗对照（8 仓 85 文件 135.9 KiB）**：该实验人为将双组对称窗口压至 32K（低于 DeepSeek 实际 128K 上限），用于验证“当负载超出有效上下文窗口触发反复压缩时，按仓隔离的机制效果”。在 140 次等额预算下，单 Agent 触发 **2.3 次压缩**后通过 **1/3 (33%)**，运行时保持 **0 次压缩**（峰值输入 −44.1%）通过 **3/3 (100%)**、耗时 −46.3%、折后费用 −19.7%。**需注意**：受限于 `n = 3` 小样本（通过率 Fisher 精确检验 `p ≈ 0.4`），该组不具 `p < 0.05` 统计显著性，仅说明溢窗压缩退化机制方向一致；且第 4.3 节如实披露了放宽预算前（98 预算）的前两轮结果。

---

## 1. 公平对照协议与计价模型

1. **等总预算与显式单轮上限**：三套实验双组均采用完全相等的总模型调用上限（E1 `36` 次、扩展实验 `10×(N-1)` 次、溢窗实验 `140` 次）与最大修复轮次（3 轮）。单轮上限明确记录如下：E1 中 `baseline_single_agent` 每轮上限 `18`，`multirepo_runtime` 每节点每轮上限 `12`（并在全局 36 次池内启用 `FairCallPool` 预留每节点保底）；溢窗实验 `baseline` 每轮 `70`，`runtime` 每节点每轮 `20`。
2. **等门禁与脱敏回喂**：双组共享同一套独立 `internal/gate` 管线（`PurityGate` + 合并 `GoTestGate` + 独立容器 `FrozenTestGate`，默认 `FrozenFeedbackNames` 脱敏）。注：E1 中仅 `order-svc` 配置了仓外隐藏冻结测试，其余仓库以基线通过集合 + 跨服务黑盒探针验收。
3. **等预测性发版验证流水线**：双组产出均执行相同的预测性 `GOWORK=off` 编译复验（扩展与溢窗实验启用真实 `v1.0.0` git tag + `StrictBaselineTags: true`）与 `topology.json` 黑盒跨服务探针。
4. **缓存折算真实美元费用（Token ≠ 成本）**：按 DeepSeek 公开单价依据 API 实测返回的 `CacheHitTokens` / `CacheMissTokens` 计算——缓存命中输入 `$0.028 / 1M`，未命中输入 `$0.280 / 1M`，输出 `$0.420 / 1M`。
5. **对称基础设施重试**：双组均享有对称的瞬时基础设施重试（Docker 守护进程/传输 EOF），且运行时层内置受预算约束的 `ErrModelTransport` 退避重试。

---

## 2. 实验一（E1）：10 任务 × 3 次重复（共 60 轮）改进内核 Docker 对照

复现命令：
```sh
go run ./cmd/harness eval --tasks all --arms baseline,runtime --repeats 3 --budget 36 --rounds 3 --concurrency 2 --out docs/multirepo/eval_data/e1_v3
```

原始逐轮 JSON：[docs/multirepo/eval_data/e1_10x3_docker.json](eval_data/e1_10x3_docker.json)（采集于 commit `fc65f03`，含 `FairCallPool` 与 `RunReleaseWithFeedback`）

### 2.1 汇总统计（95% Wilson 置信区间 + 缓存折后真实美元成本）

| 对照组 | 总轮数 | Overlay 通过 | 预测性 `GOWORK=off` 通过 | 黑盒契约通过 | 端到端通过率（95% Wilson CI） | 平均调用 | 平均总 Token | 平均缓存命中 | **平均折后费用 (USD)** | 平均耗时 |
|---|---:|---:|---:|---:|---|---:|---:|---:|---:|---:|
| `baseline_single_agent` | 30 | 29/30 | 29/30 | 29/30 | **29/30 (96.7%, [83.3%, 99.4%])** | 18.3 | 144,882 | 89.5% | `$0.0078` | 51.1s |
| `multirepo_runtime` | 30 | 27/30 | 27/30 | 27/30 | **27/30 (90.0%, [74.4%, 96.5%])** | 21.1 | **100,246 (−30.8%)** | 89.6% | **`$0.0067` (−14.1%)** | 68.7s |

### 2.2 逐任务表现与失败归因（不回避不利证据）

- **`T02–T10`（9 个任务 × 3 轮 = 27/27）**：`multirepo_runtime` 达成 **27/27 (100%)** 端到端通过（包括最复杂的 4 仓组合任务 `T10` **3/3** 通过，平均费用 `$0.0127`，低于 `baseline_single_agent` 2 次通过试次的均值 `$0.0212`），且零发布期契约失败（`Overlay` → `GOWORK=off` → `Contract` 100% 转化）。
- **`baseline_single_agent` 的 1 次失败**：`T10 rep2` 两次遇到 DeepSeek API 传输超时/EOF（已触发 1 次对称重试仍失败）。
- **`multirepo_runtime` 的全部 3 次失败均集中在 `T01_tenant_context_upgrade`（rep 1/2/3）**：
  - `T01` 需要串行改造 3 个仓库（`platform-sdk → billing-svc → order-svc`）。3 个独立冷启动会话中，`platform-sdk` 消耗 `10–12` 次，`billing-svc` 触发第 2 轮修复需要 `16–18` 次，合计已逼近全局 36 次池中分配给前两仓的上限（`FairCallPool` 为尚未启动的 `order-svc` 保留了 9 次保底，因此 `billing-svc` 在第 27 次总调用处触发公平配额上限而停止）。
  - 这揭示了按仓隔离的真实结构成本：**3 个独立冷启动会话在小仓多跳任务上存在约 3–5 次/仓的固定探索开销**；在 36 次偏紧预算下，当某中间仓触发第 2 轮修复时，单 Agent 凭借单会话复用（18 次完成）仍更有优势。

---

## 3. 实验二：4 层级联异构多仓扩展曲线（N = 4 / 8 / 12 × 3 次重复）

复现命令：
```sh
go run ./cmd/harness eval --scaling --sizes 4,8,12 --repeats 3 --concurrency 3 --out docs/multirepo/eval_data/scaling_v2
```

原始逐轮 JSON：[docs/multirepo/eval_data/scaling_cascading_docker.json](eval_data/scaling_cascading_docker.json)

拓扑设计：4 层级联异构 DAG——`core-idl`（External，真实 `v1.0.0` tag）→ `shared-sdk` → `domain-ledger` & `domain-inventory` → 4 类异构业务服务（`checkout` / `fulfillment` / `invoice` / `settlement`），每格重复 3 次，等总预算 `10 × (N-1)`，双组均过独立 Gate 与 `StrictBaselineTags` 预测性 `GOWORK=off` 校验。

| N 仓数（受管仓） | 对照组 | 通过率 | 调用次数（均值±标准差） | 总 Token | 缓存命中率 | **缓存折后费用 (USD)** | **墙钟耗时 (s)** |
|---:|---|---:|---:|---:|---:|---:|---:|
| **4 (3)** | `baseline_single_agent` | 3/3 (100%) | 19.0 ± 6.9 | 98,082 | 92.0% | **`$0.0059 ± $0.0025`** | **40.6 ± 13.2s** |
| **4 (3)** | `multirepo_runtime` | 3/3 (100%) | 25.0 ± 1.0 | 88,654 (−9.6%) | 87.2% | `$0.0070 ± $0.0003` (+18.6%) | 58.7 ± 3.5s (+44.6%) |
| **8 (7)** | `baseline_single_agent` | 3/3 (100%) | 33.7 ± 2.3 | 307,267 | 95.6% | `$0.0145 ± $0.0012` | 79.9 ± 12.5s |
| **8 (7)** | `multirepo_runtime` | 3/3 (100%) | 59.3 ± 4.7 | 217,164 (−29.3%) | 90.5% | `$0.0153 ± $0.0018` (持平) | 80.3 ± 5.8s (持平) |
| **12 (11)** | `baseline_single_agent` | 3/3 (100%) | 51.7 ± 2.1 | 803,249 (**8.19×** vs N=4) | 97.0% | `$0.0329 ± $0.0035` (**5.58×**) | 143.4 ± 12.1s |
| **12 (11)** | `multirepo_runtime` | 3/3 (100%) | 87.3 ± 6.0 | **313,152 (−61.0%, 3.53×)** | 89.3% | **`$0.0227 ± $0.0020` (−31.0%, 3.24×)** | **105.9 ± 8.5s (−26.2%)** |

> **机制解释**：单 Agent 每次调用都需重发累积增长的完整跨仓历史，即使前缀缓存高达 **97.0%**，从 `N=4` 到 `N=12` 仍呈超线性增长（Token 8.19×、真实费用 5.58×）；`multirepo_runtime` 保持严格线性扩展（Token 3.53×、真实费用 3.24×），在 `N ≈ 8` 处交叉并在 `N = 12` 形成非重叠 ±1σ 优势。

---

## 4. 实验三：模拟 32K 受限窗口溢窗对照（8 仓 85 文件 135.9 KiB × 3 次重复）

复现命令：
```sh
go run ./cmd/harness eval --overflow --repeats 3 --budget 140 --context-limit 32000 --concurrency 3 --out docs/multirepo/eval_data/overflow_v2
```

原始逐轮 JSON：[docs/multirepo/eval_data/overflow_docker.json](eval_data/overflow_docker.json)

> **实验口径说明（模拟受限窗口）**：8 个仓库（7 个受管仓，共 85 个 Go 文件、135.9 KiB 源码，约 3.5–4 万 Token）在 DeepSeek 实际 128K 窗口下未必触发压缩；本实验通过对称设置 `--context-limit 32000`（`contextmgr` 70% 水位即 22.4K 触发安全边界压缩，双组完全一致），**模拟当仓库体量超过模型有效上下文窗口（或设定的上下文预算）时的行为机制**，而非声称 135.9 KiB 会在 128K 窗口下溢窗。

### 4.1 汇总统计（`budget = 140`，`n = 3`，均值 ± 标准差）

| 对照组 | 全部通过率 | 平均通过仓数 | 峰值单次输入 Token | 平均压缩次数 | 调用次数 | 缓存命中率 | **缓存折后费用 (USD)** | **墙钟耗时 (s)** |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| `baseline_single_agent` | **1/3 (33%)** | 5.3 / 7 | 26,355 | 2.3 | 116.7 ± 40.4 | 95.8% | `$0.0710 ± $0.0259` | 251.9 ± 72.0s |
| `multirepo_runtime` | **3/3 (100%)** | **7.0 / 7** | **14,728 (−44.1%)** | **0.0** | 127.7 ± 10.7 | 94.5% | `$0.0570 ± $0.0040` (−19.7%) | 135.3 ± 12.9s (−46.3%) |

*统计显著性声明*：由于每组仅 `n = 3` 次重复，通过率 `1/3 vs 3/3` 的 Fisher 精确检验 `p ≈ 0.4`（未达 `p < 0.05` 显著性水平），数据用于验证压缩退化机制方向，不应过度外推为统计显著结论。

### 4.2 逐轮明细（`budget = 140`）

| Rep | 对照组 | 通过仓数 | `GOWORK=off` | All Pass | 峰值输入 | 压缩次数 | 调用 | 总 Token | 缓存命中 | 费用 (USD) | 耗时 |
|---:|---|---:|---|---|---:|---:|---:|---:|---:|---:|---:|
| 1 | `baseline_single_agent` | 3/7 | false | false | 26,758 | **3** | 140 | 1,971,891 | 95.7% | `$0.0882` | 293.7s |
| 1 | `multirepo_runtime` | **7/7** | true | **true** | 14,224 | **0** | 121 | 1,053,578 | 94.3% | `$0.0548` | 130.5s |
| 2 | `baseline_single_agent` | 7/7 | true | true | 25,779 | 1 | 70 | 880,134 | 96.0% | `$0.0413` | 168.7s |
| 2 | `multirepo_runtime` | **7/7** | true | **true** | 14,305 | **0** | 122 | 1,042,028 | 94.3% | `$0.0546` | 125.5s |
| 3 | `baseline_single_agent` | 6/7 | false | false | 26,528 | **3** | 140 | 1,868,468 | 95.8% | `$0.0836` | 293.2s |
| 3 | `multirepo_runtime` | **7/7** | true | **true** | 15,656 | **0** | 140 | 1,242,929 | 94.8% | `$0.0617` | 149.9s |

### 4.3 调参前预实验结果披露（`budget = 98`，放宽至 140 前）

在 commit `ad73c12` 将双组等额调用上限从 `98`（每仓 14 次）调至 `140`（每仓 20 次）之前，我们曾在 `budget = 98` 下运行过一次预实验（Rep 3 因 DeepSeek 账户余额不足 `HTTP 402` 中止）。为保持完全透明，一并披露 402 前完成的 Rep 1–2 真实结果：
- **`baseline_single_agent`（`budget=98`，Rep 1–2）**：**2/2 全部通过（7/7 仓）**，峰值输入 `26,041 / 26,343` tokens，压缩 `3 / 2` 次，消耗 **`95 / 96` 次调用**（距 98 上限仅差 2–3 次），折后费用 `$0.0638 / $0.0566`，耗时 `236.0s / 255.8s`。
- **`multirepo_runtime`（`budget=98`，Rep 1–2）**：**0/2 通过（`4/7`、`3/7` 仓）**，峰值输入 `15,218 / 13,737` tokens（**0 次压缩**），耗时 `113.6s / 113.2s`，消耗 `98 / 74` 次调用（7 个 13 文件多包仓库各需 ~17–20 次独立探索与编辑调用，在 98 上限下触发调用预算截断）。
- 正因为 98 上限连单 Agent 也逼近截断线（95–96/98），形成了“调用预算不足”与“上下文溢窗”的双重混淆，随后在 `ad73c12` 将**双组等额放宽至 140**，以剥离调用截断并单独观测 32K 模拟窗口下的上下文行为。

---

## 5. 内核边界、安全加固与不变量验证清单

| 验证项 | 对应测试 | 实测结果 |
|---|---|---|
| **纯本地内核 + 离线 `Export` + 先读远端无状态 `Publish`** | `TestRuntime_SpecEndToEnd_ReleaseAndForgeDelivery`、`TestRuntime_DesiredStateReconcileDemoteCloseAndNonV010PredictiveRelease`、`TestRuntime_DecoupledDeliveryFailureDoesNotAbortSchedulingAndConvergesOnRetry` | `Run()` 与 `Release()` 零外部 Forge 副作用；`Export()` 离线输出 `.patch`、快照、`manifest.json` 与 `MANIFEST.md`；`Publish()` 每次先调 `InspectRemote` 查远端真实分支与开放 PR，无条件清理取消态孤儿 PR/分支、直接降级失效 Ready PR，失败返回非零错误。 |
| **静态分析环境白名单与密钥剥离** | `TestSanitizedGoEnv_StripsSecretsAndHardensToolchain`、`internal/graph` 全部 `-race` 测试 | `SanitizedGoEnv` 彻底剥离 `DEEPSEEK_API_KEY`、`GITHUB_TOKEN` 等宿主机密钥，强制 `CGO_ENABLED=0`、`GOTOOLCHAIN=local`、`GOPROXY=off`、`GOFLAGS=-mod=readonly` 与隔离临时目录。 |
| **加固 `GitHubForge`（环境变量鉴权、局部克隆、限流与 422 降级）** | `TestGitHubForge_EndToEndRESTGraphQLAndIdempotentPush` | 经 `GIT_CONFIG_*` 环境变量传 Basic `x-access-token`（绝不上命令行）、blobless 克隆回退、尊重 `Retry-After` 与私有仓 422 draft 降级（注：基于 `httptest` + 本地 bare git，尚未在公网 `github.com` 实测冒烟）。 |
| **部署顺序拓扑排序、检环、双向切换、`go.mod`-only 升版与子目录 tag** | `TestComputeRolloutOrder_TopoSortAndCycleDetection`、`TestRuntime_GoModOnlyBumpAndSubdirGitTagResolution` | `[A→B, C→A]` 正确排为 `[C, A, B]`，环约束 fail-closed 拒发；双向不兼容记入 `SimultaneousGroups`；仅 `go.mod` 升级的节点强制严格升版；子目录模块 tag `refs/tags/sdk/v1.4.2` 在 `StrictBaselineTags=true` 下正确归档解析；`--approved-by` 明确标为自报身份。 |
| **每节点保底预算池、发布期契约回馈与 2,000 步状态机不变量** | `TestFairCallPool_ReservesDownstreamFloorAndRespectsTotalBudget`、`TestWorkflow_ExternalTransitivePropagationAndContractFeedback`、`TestWorkflow_RandomizedModelInvariants` | 3 节点 36 总预算下为下游严格保留保底额度且不突破总上限；`EventContractFeedback` 保留 `ResumeWorkspaceCAS` 驱动增量修复；2,000 步随机转移零不变量（I1–I5）违反。 |
| **结构化并发、断点恢复、Docker 预热种子与 Root 兼容测试** | `TestRuntime_StructuredConcurrencyJoinsWorkersAndPreventsReentry`、`TestRuntime_BetweenRoundsCrashRecoveryPreservesGateFeedbackWithoutRerunningLLM`、`TestOwnedDockerCannotCreateBeforeIntentIsDurable` | `Run()` 退出汇合全部子协程且拒绝重入；两轮间崩溃带 `LastGate.Feedback` 续跑；`Session` 单次 `go_check` ~130ms，验收 ~4s；root 环境下 `ENOTDIR` 测试稳定通过。 |
