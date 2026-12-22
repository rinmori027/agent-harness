# 多仓编排能力实测报告（工作单元 / 接口先行推测并行 / 行为变更分级失效）

> **原始逐试次 JSON（全部入库可复核，采集日期 `2026-12-21`，基线提交 `f98c82c` + 本次实验框架提交）**：
> - **实验 A（上游修订分级失效基准，74 条 AST 自动修订 × 168 修订-下游对 × 3 轮中位计时，全 Docker）**：[eval_data/exp_a_revisions_docker/revisions_report.json](eval_data/exp_a_revisions_docker/revisions_report.json)
> - **实验 C1（接口先行推测并行机制模拟，24 组合成链路，全 Docker，明确标为模拟）**：[eval_data/exp_c1_specsim_docker/specsim_report.json](eval_data/exp_c1_specsim_docker/specsim_report.json)
> - **实验 B & C2 主矩阵（4 层 5 仓 9 任务 × 5 臂 × 5 重复 = 225 真模型试次，全 Docker）**：[eval_data/exp_bc_cascading_9x5_docker/cascading_report.json](eval_data/exp_bc_cascading_9x5_docker/cascading_report.json)
> - **实验 C2 `spec` vs `spec_graded`（3 代表任务 × 2 臂 × 5 重复 = 30 真模型试次，全 Docker）**：[eval_data/exp_c2_spec_graded_docker/cascading_report.json](eval_data/exp_c2_spec_graded_docker/cascading_report.json)
> - **实验 C2 扩展基准 `N=8`（4 臂 × 3 重复；Rep 1 全部 4/4 完成，Rep 2–3 因 DeepSeek 账户余额不足 HTTP 402 中止并如实披露）**：[eval_data/exp_c2_scaling_n8_docker/scaling_report.json](eval_data/exp_c2_scaling_n8_docker/scaling_report.json)
>
> **模型**：DeepSeek `deepseek-chat`（全部 259 次有效真模型试次累计实测折后费用 **`$2.21`**）
> **沙箱镜像**：`golang:1.26.5-bookworm@sha256:53eeac89074db483fdf0ab3be1df32bf6e47562263d2d0d6baa7f26acb4957dd`（OrbStack Docker，`--network=none --read-only --cap-drop=ALL --user=65534:65534`）
> **前置基线对比报告**：单 Agent 基线、N=4/8/12 扩展曲线与 32K 模拟溢窗报告见 [EVAL_REPORT.md](EVAL_REPORT.md)；实验假设与方案见 [EXPERIMENT_PLAN.md](EXPERIMENT_PLAN.md)。

---

## 0. 核心结论与假设判定总表（H1–H7，不回避推翻结果）

> 本文保留历史实现和原始测量。H4、H6、H7 仅适用于未出现交接失败、推测失配和分级事件的场景。会话减少可以解释调用下降，数据无法证明避免了交接返工。

依据 [EXPERIMENT_PLAN.md](EXPERIMENT_PLAN.md) 第 2 节事前写明的可证伪条件，逐条给出客观判定：

| 编号 | 假设内容 | 判定 | 核心实测证据（含推翻归因） |
|---|---|---|---|
| **H1** | 零漏检，且门禁减少至少 20% | **未达到** | 受影响但测试全绿的 24 对中，自动放行从 17 对降至 13 对。门禁从 154 降至 130（−15.6%）。语义保持样本中误报率从 9.8% 上升至 24.6%，其中 5 对源于行号敏感的注释哈希。 |
| **H2** | 分级失效拦截测试未充分检验的行为变化 | **部分成立** | 24 对中，graded 直接转人工并提供路径 4 对，上游挂起 7 对，靠函数级覆盖自动放行 13 对（54.2%）。相对 conservative 净减少 4 对自动放行。 |
| **H3** | 分级失效误报率 < 10% 且单次影响分析耗时 < 单仓一次完整门禁耗时 | **推翻**（两项阈值均超出） | 语义保持变换分母（61 对）：`graded` 误报 **15/61 (24.6%) > 10%**（`5/33` 来自 `comment_inline` 空行哈希缺陷，`10/28` 来自 `rename_local`/`extract_local` 叠加上述保守方法边与未测错误分支）。耗时：Docker 预热种子下单仓门禁中位数仅 **`0.778s`**，而 `computeGradedImpacts` 串行 4–5 次 `packages.Load` 中位数 **`2.136s`**（2.75× 单仓门禁）。 |
| **H4** | 在上游 API 必须改形类任务上，`adaptive` 比 `per_module` 调用数/成本更低且通过率不降 | **成立**（仅限 `type_leak` 类别，小规模下墙钟略增） | 9 任务 × 5 重复共 225 试次 **100% 全通过**。在 `type_leak`（`n=15`）上，`adaptive` 相对 `runtime` 调用数 **−33.7%**（`25.7` vs `38.7`, Wilcoxon `p=0.00073`）、折后成本 **−17.0%**（`$0.0079` vs `$0.0095`, `p=0.0024`）；全量 9 任务（`n=45`）调用数 **−11.1%**（`p=0.0037`）、成本 **−7.4%**（`p=0.0044`）。但 5 仓规模下 `adaptive` 墙钟增加 **+7.0%**（`63.9s` vs `59.7s`, `p=1.2e-5`，源于 `~3–4s` 静态规划耗时与合并后减少并行度），且小仓下 `single` 仍更快更省（`53.2s / $0.0062`）。 |
| **H5** | `adaptive` 静态预测器对类型泄漏高召回、对参数穿透低召回 | **成立** | 45 条唯一任务边（与真模型最终产物 API diff + 引用分析对比）：`type_leak` Recall **100.0%**（9/9）、Precision **69.2%**（4 FP 来自 `C02` 改字段名但未改函数签名）；`param_thread` Recall **0.0%**（0/15，完全印证已知盲区）；`independent` **15/15 TN**（零误合）。 |
| **H6** | 在 ≥2 层受管链上，`spec` 显著缩短墙钟且不降通过率，mismatch 成本小于节省 | **部分成立**（墙钟统计显著，实际收益可以忽略，且成本上升 +13%） | 机制模拟 C1（24 格）：0% mismatch 下墙钟降至 **0.61x–0.79x**，100% mismatch 下有界于 `0.88x–1.03x`。真模型 C2（`n=45`）：通过率 **45/45 (100%)**，**`121/121 (100%)` 推测全部 confirmed、0 mismatch**；墙钟较 `runtime` 显著缩短 **−3.8%**（`57.4s` vs `59.7s`, `p=0.0046`），关键路径 **−4.7%**（`p=0.0041`），下游启动延迟 **−7.5%**（`p=0.0010`）。但模型常在接近完整实现时才调 `publish_interface`（并非早期发桩），导致调用数 **+10.1%**（`p=2.5e-6`）、折后成本 **+13.0%**（`$0.0095` vs `$0.0084`, `p=2.1e-7`）。`N=8` Rep 1 方向一致（`66.5s` vs `70.8s`, −6.1%）。 |
| **H7** | `adaptive_spec` 在混合型任务上优于单独的 `adaptive` 与 `spec` | **推翻**（当前实现无组合净增益） | 全量 9 任务（`n=45`）：`adaptive_spec`（`35.7` calls / `$0.0092` / `62.8s`）未显著快于 `adaptive`（`63.9s`, `p=0.32`），且显著慢于 `spec`（`57.4s`, `+9.3%`, `p=1.0e-6`），成本显著高于 `adaptive`（`$0.0092` vs `$0.0078`, `+18.1%`, `p=1.6e-6`）。原因：`adaptive` 的 `~3–4s` 规划延迟叠加合并单元压缩了剩余并行度，再叠加 `publish_interface` 的额外调用开销。 |

---

## 1. 公平对照协议与统计口径

沿用 [EVAL_REPORT.md](EVAL_REPORT.md) 第 1 节的全部协议：
1. **单因素对照**：`runtime`（`per_module`）vs `single` / `adaptive` 只差 `granularity`；`runtime` vs `spec`、`adaptive` vs `adaptive_spec` 只差 `speculation`；`spec` vs `spec_graded` 与实验 A 的 `conservative` vs `graded` 只差 `invalidation`。
2. **等总预算与交错采样**：实验 B/C2 9 任务主矩阵统一设置 `MaxTotalModelCalls = 60`（15 次/受管仓；44 次预检时 `spec` 在 `C01` 触及上限，故双组等额放宽至 60 以剥离预算截断混淆）、`MaxRounds = 3`、`Concurrency = 3`；同一 `(task, repeat)` 内 5 个臂严格交错运行，消除 API 时段延迟漂移。
3. **缓存折后真实美元费用**：依据 DeepSeek API 实测返回的 `CacheHitTokens` / `CacheMissTokens` 计价（命中 `$0.028/1M`、未命中 `$0.280/1M`、输出 `$0.420/1M`）。
4. **统计检验**：通过率采用 95% Wilson 置信区间；连续指标（调用数、折后成本、墙钟、关键路径、启动延迟）采用按 `(task, repeat)` 严格配对的双侧 Wilcoxon 符号秩检验，明确标注有效非零配对数 `n_nz` 与 `p` 值。

---

## 2. 实验 A：上游修订分级失效基准（H1–H3，确定性，全 Docker）

### 2.1 构造 + 差分执行真值协议（零逐条人工标注）

为避免人工标注偏差或循环论证，实验 A 采用**程序化 AST 构造 + 独立差分 Oracle** 产生真值（见 [revisions_gen.go](../../internal/eval/revisions_gen.go)、[revisions_oracle.go](../../internal/eval/revisions_oracle.go)、[revisions.go](../../internal/eval/revisions.go)）：
- **语料自动生成（共 74 条修订、168 个修订-下游对）**：在 `scenarios/multirepo` 基线仓上，对 `platform-idl`（测试直连与经 `platform-sdk` 透传，3 个受管下游）与 `platform-sdk`（测试库到服务，2 个受管下游）分别自动生成两类变换：
  - **语义保持变换（26 条 / 61 对）**：`format_whitespace`、`comment_doc`、`comment_inline`、`rename_local`（参数 α-重命名）、`extract_local`（返回表达式提取局部变量）。**"不影响"由语义等价构造保证**，作为**误报率分母**。
  - **AST 变异算子（48 条 / 107 对）**：`const_string_mutate`、`string_literal_mutate`、`cond_negate`、`stmt_delete_guard`、`return_mutate`、`type_add_field`、`sig_add_param`、`init_noop`、`init_behavior`。是否受影响完全由差分 Oracle 决定。
- **独立差分 Oracle**：为每个下游一次性定义固定种子输入，调用其导出 API（含正常路径、参数校验、nil 传输等）并运行现有跨服务黑盒 HTTP 探针（`probes/order_billing`），严格独立于可达图与下游自有单元测试。在新旧上游下分别执行，输出或编译状态不同即判 `oracle_affected = true`，作为受影响样本。
- **分开统计口径**：自动放行率在受影响且测试全绿的 24 对上计算；误报率仅在语义保持变换（61 对）上计算；分析器判可达但 Oracle 未测出差异的变异对单列为 `indeterminate`（无法判定）。耗时每条修订重复 3 次取中位数。

复现命令：
```sh
go run ./cmd/harness eval --revisions --modes conservative,graded --timing-repeats 3 --concurrency 2 --out docs/multirepo/eval_data/exp_a_revisions_docker
```

### 2.2 模式汇总与实测分布

| 模式 | 复验门禁次数 | 提前截断 | 门禁中位总耗时 | 单仓门禁中位耗时 | 影响分析中位耗时（最大） | 转人工次数 | 自动放行 / 受影响且绿 | 弱证据放行 | 误报 / 语义保持（注释格式 / 重构） | 无法判定 / 变异对 |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---|---:|
| `conservative` | 154 | 0 | 115.27s | 0.762s | 0.773s (2.806s) | 17 | **17/24 (70.8%)** | 0 | **6/61 (9.8%)** (0/33, 6/28) | 56/107 (52.3%) |
| `graded` | **130 (−15.6%)** | **22** | **98.51s (−14.5%)** | 0.778s | **2.136s** (2.568s) | 37 | **13/24 (54.2%)** | 13 | **15/61 (24.6%)** (5/33, 10/28) | 56/107 (52.3%) |

实测 168 对经验桶分布：`preserved_unaffected = 61`、`affected_test_failed = 24`、`affected_test_green = 24`、`indeterminate = 56`、`mutation_unreachable_unaffected = 3`。

### 2.3 H2 核心切片：Oracle 确认受影响但下游测试全绿（24 对）

| 模式 | 受影响且测试全绿对数 | 自动放行 | 直接转人工（附路径） | 被上游拦截挂起 | 自动放行中靠弱证据 |
|---|---:|---:|---:|---:|---:|
| `conservative` | 24 | **17 (70.8%)** | 2 | 5 | 0 |
| `graded` | 24 | **13 (54.2%)** | **4** | 7 | 13 |

### 2.4 逐算子明细

| 变换类型 | 算子 | 总对数 | Oracle受影响 | 受影响且绿 | Cons门禁 | Graded门禁 | Graded截断 | Cons自动放行 | Graded自动放行 | 其中弱证据 | Graded误报 |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| `semantic_preserving` | `format_whitespace` | 5 | 0 | 0 | 5 | 0 | 5 | 0 | 0 | 0 | 0 |
| `semantic_preserving` | `comment_doc` | 14 | 0 | 0 | 14 | 0 | 14 | 0 | 0 | 0 | 0 |
| `semantic_preserving` | `comment_inline` | 14 | 0 | 0 | 14 | 12 | 0 | 0 | 0 | 0 | **5** |
| `semantic_preserving` | `rename_local` | 14 | 0 | 0 | 12 | 12 | 0 | 0 | 0 | 0 | **5** |
| `semantic_preserving` | `extract_local` | 14 | 0 | 0 | 14 | 12 | 0 | 0 | 0 | 0 | **5** |
| `mutation` | `const_string_mutate` | 9 | 6 | 6 | 5 | 6 | 3 | 0 | 6 | 6 | 0 |
| `mutation` | `string_literal_mutate` | 21 | 6 | 6 | 21 | 19 | 0 | **6** | 3 | 3 | 0 |
| `mutation` | `return_mutate` | 14 | 9 | 4 | 12 | 10 | 0 | **3** | 0 | 0 | 0 |
| `mutation` | `type_add_field` | 14 | 0 | 0 | 10 | 14 | 0 | 0 | 0 | 0 | 0 |
| `mutation` | `sig_add_param` | 11 | 9 | 1 | 9 | 9 | 0 | **1** | 0 | 0 | 0 |
| `mutation` | `init_noop` | 5 | 0 | 0 | 5 | 5 | 0 | 0 | 0 | 0 | 0 |
| `mutation` | `init_behavior` | 5 | 5 | 4 | 5 | 3 | 0 | **4** | 1 | 1 | 0 |
| `mutation` | `cond_negate` | 14 | 10 | 0 | 14 | 14 | 0 | 0 | 0 | 0 | 0 |
| `mutation` | `stmt_delete_guard` | 14 | 3 | 3 | 14 | 14 | 0 | **3** | 3 | 3 | 0 |

### 2.5 实验 A 的四项机制归因

1. **为什么 `comment_inline` 产生 5 次误报并阻断截断（暴露实现缺陷）**：[internal/graph/behavior.go](../../internal/graph/behavior.go) 中 `printNode(p.Fset, &cp)` 仅清除了函数外 `d.Doc`，但传入原始 `p.Fset` 会使 `go/printer` 按源码行号间距输出空行；函数体内插入一行注释会使行号偏移、打印结果多出一个空行，导致定义哈希改变，从而在未覆盖路径上触发 `evidence_missing` 误报。
2. **为什么门禁节省仅 15.6% 且重构误报偏高**：`BehaviorGraph` 为保守建模动态派发，对具名类型添加指向该类型**所有方法**的边（例如 `billing-svc` / `order-svc` 引用 `*client.Client`，于是从未调用的 `Client.Endpoint` 与 `order-svc` 未调用的 `Client.Stream` 均被判为可达），导致这些未调用方法的任何改动都无法提前截断，且因下游测试自然不会执行它们而转人工。
3. **为什么 `graded` 有 13 个"弱证据放行"**：[internal/gate/coverage.go](../../internal/gate/coverage.go) 检查的是**函数级**语句覆盖（只要函数体有任意语句执行即算覆盖），而非分支/行级覆盖或断言强度。例如 `RSDK-21`/`RSDK-36` 改动了 `Client.Call` 中 `if c.transport == nil` 错误分支，下游测试调用了 `Client.Call` 正常路径即被判 `evidence_covered`；`RIDL-11/12` 改动常量值时，上下游代码均引用同一常量名，单测比较 `err.Code == types.CodeInvalidArgument` 仍为真。这如实验证了 SPEC 与计划第 8 节披露的"执行到 ≠ 断言了"局限。
4. **为什么分析耗时超过单仓门禁（H3 耗时推翻）**：在 OrbStack Docker + 预热只读 `GoCacheSeedDir` 下，单仓门禁中位数仅 **`0.778s`**；而 `computeGradedImpacts` 为单次修订串行执行 4–5 次 `packages.Load`（`after`、`before` + 逐个下游），中位数达 **`2.136s`**（2.75× 单仓门禁）。在大型慢测试仓库上这一比值会反转，但在本靶场小仓上分析开销反而高于直接跑门禁。

---

## 3. 实验 B：工作单元粒度与静态预测器精度（H4–H5，Docker + DeepSeek）

### 3.1 4 层 5 仓 9 任务基准设计

按用户确认的级联扩展拓扑方案，在 [cascading_tasks.go](../../internal/eval/cascading_tasks.go) 构建 4 层 5 仓工作区（`core-idl` External → `shared-sdk` → `domain-ledger` → `{svc-checkout, svc-invoice}`，3 层受管链、2 个并行叶子），按 API 传播类型设 3 类 × 3 任务 = **9 任务**：
- **`type_leak`（`C01–C03`）**：外部类型变更直接泄漏到 `shared-sdk` / `domain-ledger` 导出签名（`RequestContext → TenantContext`、`TraceID → CorrelationID`、`Money → MonetaryAmount`）。
- **`param_thread`（`C04–C06`）**：外部函数新增参数且任务要求将其穿透到 `shared-sdk` 与 `domain-ledger` 导出 API（`region`、`idempotencyKey`、`maxRetries`），对应静态类型泄漏预测器的已知盲区。
- **`independent`（`C07–C09`）**：外部内部 helper/常量变更（`NewError` 加 `retryable`、`CheckNonEmpty → RequireField`、`CodeInvalidArgument → CodeBadRequest`），无需修改受管上游导出 API，检验 `adaptive` 不乱合并。

复现命令（5 臂交错 × 5 重复 = 225 试次，同时产出实验 B 与 C2 主数据）：
```sh
go run ./cmd/harness eval --cascading --tasks all --arms runtime,single,adaptive,spec,adaptive_spec --repeats 5 --budget 60 --concurrency 3 --out docs/multirepo/eval_data/exp_bc_cascading_9x5_docker
```

### 3.2 按类别汇总（95% Wilson CI，全量 225/225 = 100% 通过）

| 类别 | 臂 | 通过率（95% CI） | 平均单元数 | 调用数（均值±SD） | 平均总 Token | 缓存命中 | 折后成本 USD（均值±SD） | 墙钟耗时 s（均值±SD） | 关键路径 s | 下游启动延迟 s | 推测（发/启/确/失） |
|---|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---|
| **`all` (`n=45`)** | `runtime` (`per_module`) | **45/45 (100%, [92.1%, 100%])** | 4.0 | 35.9 ± 5.4 | 116,222 | 89.4% | `$0.0084 ± $0.0017` | `59.7 ± 8.5` | 46.0 | 14.6 | - |
| `all` | `single` | **45/45 (100%, [92.1%, 100%])** | 1.0 | **16.9 ± 5.5** | 114,503 | 93.3% | **`$0.0062 ± $0.0023`** | **`53.2 ± 8.7`** | 39.2 | 0.0 | - |
| `all` | `adaptive` | **45/45 (100%, [92.1%, 100%])** | 3.3 | **31.9 ± 7.0** | 116,225 | 91.0% | **`$0.0078 ± $0.0016`** | `63.9 ± 9.5` | 46.8 | 13.0 | - |
| `all` | `spec` | **45/45 (100%, [92.1%, 100%])** | 4.0 | 39.6 ± 4.6 | 139,785 | 90.7% | `$0.0095 ± $0.0017` | **`57.4 ± 7.9`** | **43.8** | **13.5** | **90/121/121/0** |
| `all` | `adaptive_spec` | **45/45 (100%, [92.1%, 100%])** | 3.3 | 35.7 ± 6.1 | 146,956 | 92.0% | `$0.0092 ± $0.0017` | `62.8 ± 8.1` | 45.8 | 12.7 | 104/82/82/0 |
| **`type_leak` (`n=15`)** | `runtime` | 15/15 (100%, [79.6%, 100%]) | 4.0 | 38.7 ± 4.3 | 140,215 | 90.9% | `$0.0095 ± $0.0015` | `66.9 ± 8.9` | 51.5 | 16.1 | - |
| `type_leak` | `single` | 15/15 (100%, [79.6%, 100%]) | 1.0 | 18.3 ± 3.0 | 138,560 | 94.8% | `$0.0072 ± $0.0014` | `59.6 ± 7.3` | 43.6 | 0.0 | - |
| `type_leak` | `adaptive` | 15/15 (100%, [79.6%, 100%]) | **2.0** | **25.7 ± 4.4 (−33.7%)** | 134,627 | 93.1% | **`$0.0079 ± $0.0016` (−17.0%)** | `72.3 ± 9.4` (+8.1%) | 52.8 | 11.7 | - |
| `type_leak` | `spec` | 15/15 (100%, [79.6%, 100%]) | 4.0 | 42.1 ± 2.4 | 164,430 | 91.7% | `$0.0107 ± $0.0011` | **`63.9 ± 7.0`** (−4.5%) | 48.9 | 15.1 | 30/41/41/0 |
| `type_leak` | `adaptive_spec` | 15/15 (100%, [79.6%, 100%]) | 2.0 | 29.7 ± 4.8 | 179,702 | 94.1% | `$0.0099 ± $0.0020` | `70.2 ± 7.5` | 50.8 | 10.6 | 45/15/15/0 |
| **`param_thread` (`n=15`)** | `runtime` | 15/15 (100%, [79.6%, 100%]) | 4.0 | 37.9 ± 3.8 | 123,084 | 89.6% | `$0.0090 ± $0.0010` | `60.9 ± 2.9` | 48.2 | 15.6 | - |
| `param_thread` | `single` | 15/15 (100%, [79.6%, 100%]) | 1.0 | 21.3 ± 4.4 | 149,758 | 94.6% | `$0.0079 ± $0.0015` | `56.1 ± 5.2` | 43.3 | 0.0 | - |
| `param_thread` | `adaptive` | 15/15 (100%, [79.6%, 100%]) | 4.0 | 38.1 ± 3.9 | 125,467 | 90.6% | `$0.0089 ± $0.0011` | `63.4 ± 3.5` | 48.0 | 15.0 | - |
| `param_thread` | `spec` | 15/15 (100%, [79.6%, 100%]) | 4.0 | 41.0 ± 4.6 | 144,996 | 90.9% | `$0.0099 ± $0.0014` | **`58.7 ± 4.9` (−3.6%)** | 45.9 | 14.3 | 30/39/39/0 |
| `param_thread` | `adaptive_spec` | 15/15 (100%, [79.6%, 100%]) | 4.0 | 41.3 ± 2.6 | 150,445 | 91.5% | `$0.0100 ± $0.0009` | `62.6 ± 2.8` | 47.3 | 14.9 | 30/37/37/0 |
| **`independent` (`n=15`)** | `runtime` | 15/15 (100%, [79.6%, 100%]) | 4.0 | 31.1 ± 4.4 | 85,367 | 87.6% | `$0.0066 ± $0.0010` | `51.4 ± 3.0` | 38.2 | 12.0 | - |
| `independent` | `single` | 15/15 (100%, [79.6%, 100%]) | 1.0 | 11.0 ± 2.6 | 55,191 | 90.6% | `$0.0036 ± $0.0009` | `43.8 ± 3.0` | 30.5 | 0.0 | - |
| `independent` | `adaptive` | 15/15 (100%, [79.6%, 100%]) | 4.0 | 32.0 ± 6.0 | 88,582 | 89.3% | `$0.0065 ± $0.0014` | `55.9 ± 6.0` | 39.6 | 12.2 | - |
| `independent` | `spec` | 15/15 (100%, [79.6%, 100%]) | 4.0 | 35.5 ± 3.6 | 109,927 | 89.4% | `$0.0079 ± $0.0011` | `49.8 ± 3.9` | 36.6 | 11.0 | 30/41/41/0 |
| `independent` | `adaptive_spec` | 15/15 (100%, [79.6%, 100%]) | 4.0 | 36.1 ± 4.0 | 110,723 | 90.2% | `$0.0077 ± $0.0010` | `55.6 ± 5.0` | 39.3 | 12.5 | 29/30/30/0 |

### 3.3 逐任务均值明细（调用数 / 折后费用 / 墙钟耗时，`n=5` 每格）

| 任务 ID | 类别 | `runtime` | `single` | `adaptive` | `spec` | `adaptive_spec` |
|---|---|---|---|---|---|---|
| `C01_leak_tenant_context` | `type_leak` | 40.8 / `$0.0106` / 73.8s | 17.8 / `$0.0069` / 61.3s | **26.8 / `$0.0086` / 81.0s** | 41.8 / `$0.0111` / **69.5s** | 30.8 / `$0.0106` / 74.3s |
| `C02_leak_trace_correlation` | `type_leak` | 42.2 / `$0.0103` / 71.2s | 20.0 / `$0.0083` / 64.8s | **27.8 / `$0.0087` / 74.8s** | 44.2 / `$0.0115` / **65.2s** | 33.0 / `$0.0113` / 74.3s |
| `C03_leak_money_type` | `type_leak` | 33.2 / `$0.0076` / 55.7s | 17.2 / `$0.0064` / 52.6s | **22.4 / `$0.0064` / 61.2s** | 40.4 / `$0.0095` / 56.9s | 25.4 / `$0.0076` / 62.1s |
| `C04_thread_audit_region` | `param_thread` | 39.0 / `$0.0094` / 61.9s | 21.6 / `$0.0081` / 58.7s | 41.2 / `$0.0097` / 65.3s | 43.0 / `$0.0106` / **60.7s** | 41.6 / `$0.0101` / 63.3s |
| `C05_thread_idempotency_key` | `param_thread` | 35.8 / `$0.0086` / 60.7s | 21.6 / `$0.0081` / 56.2s | 34.0 / `$0.0081` / 60.8s | 37.8 / `$0.0093` / **56.5s** | 40.4 / `$0.0101` / 62.6s |
| `C06_thread_retry_budget` | `param_thread` | 39.0 / `$0.0090` / 60.0s | 20.8 / `$0.0076` / 53.5s | 39.0 / `$0.0088` / 63.9s | 42.2 / `$0.0097` / **58.9s** | 41.8 / `$0.0098` / 61.8s |
| `C07_indep_error_retryable` | `independent` | 33.2 / `$0.0073` / 54.3s | 12.2 / `$0.0041` / 45.7s | 35.8 / `$0.0077` / 61.2s | 38.0 / `$0.0087` / **52.1s** | 38.2 / `$0.0084` / 60.2s |
| `C08_indep_require_field` | `independent` | 34.0 / `$0.0070` / 50.3s | 12.4 / `$0.0040` / 44.1s | 35.8 / `$0.0071` / 56.8s | 36.8 / `$0.0079` / 50.9s | 38.2 / `$0.0078` / 56.3s |
| `C09_indep_error_code_const` | `independent` | 26.0 / `$0.0056` / 49.5s | 8.4 / `$0.0027` / 41.6s | 24.4 / `$0.0048` / 49.6s | 31.8 / `$0.0070` / **46.4s** | 31.8 / `$0.0068` / 50.1s |

### 3.4 配对 Wilcoxon 符号秩检验（实验 B：粒度）

| 切片 | 对照臂 | 指标 | 变化幅度 | `n_nz` | 双侧 `p` 值 |
|---|---|---|---:|---:|---:|
| `type_leak` (`n=15`) | `runtime` → `adaptive` | 调用数 | **−33.7%** | 15 | **`0.00073`** |
| `type_leak` (`n=15`) | `runtime` → `adaptive` | 折后成本 | **−17.0%** | 15 | **`0.0024`** |
| `type_leak` (`n=15`) | `runtime` → `adaptive` | 墙钟耗时 | **+8.1%** | 15 | **`0.0024`** |
| `type_leak` (`n=15`) | `runtime` → `adaptive` | 关键路径 | +2.6% | 15 | `0.32` |
| `all` (`n=45`) | `runtime` → `adaptive` | 调用数 | **−11.1%** | 41 | **`0.0037`** |
| `all` (`n=45`) | `runtime` → `adaptive` | 折后成本 | **−7.4%** | 45 | **`0.0044`** |
| `all` (`n=45`) | `runtime` → `adaptive` | 墙钟耗时 | **+7.0%** | 45 | **`1.2e-5`** |
| `all` (`n=45`) | `runtime` → `single` | 调用数 / 成本 / 墙钟 | −53.0% / −25.5% / −11.0% | 45 | `< 1e-6` |

**机制解释**：
- `adaptive` 在 `type_leak` 上通过将 `{shared-sdk, domain-ledger, svc-checkout}` 合并为 1 个工作单元（共 2 单元），消除跨仓冷启动探索与交接，调用数大降 **−33.7%**、成本降 **−17.0%**。
- 为什么 `adaptive` 在 `independent` 上同样保持 4 单元，总墙钟却慢了 `+4.5s`（`55.9s` vs `51.4s`, `p=0.011`），而执行期关键路径无显著差异（`39.6s` vs `38.2s`, `p=0.32`）？因为 `runtime.Open` 阶段的 `planAdaptive` 需额外执行一轮 `packages.Load` 做静态 API/引用分析（固定耗时 `~3–4s`）。
- 5 仓小工作区全部源码轻松装入单会话上下文，因此 `single` 在此规模下仍具调用与延迟优势（这与 [EVAL_REPORT.md](EVAL_REPORT.md) 中 `N ≈ 8` 为跨仓隔离交叉点的结论完全一致）。

### 3.5 H5 静态预测器精度（与真实最终产物逐边对比）

对 9 任务 × 5 条 `agent→agent` 编译边 = **45 条唯一任务边**，由 `graph.ExtractModuleAPI` + `DiffModuleAPI` + `AnalyzeReferences` 在真实通过产物上计算真值：

| 类别 | 唯一任务边 | TP | FP | FN | TN | Precision | Recall | F1 |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| **`all`** | 45 | 9 | 4 | 15 | 17 | **69.2%** | **37.5%** | 48.6% |
| `type_leak` | 15 | 9 | 4 | 0 | 2 | 69.2% | **100.0%** | 81.8% |
| `param_thread` | 15 | 0 | 0 | 15 | 0 | 0.0% | **0.0%** | 0.0% |
| `independent` | 15 | 0 | 0 | 0 | **15** | — | — | — |

- **`type_leak` 4 个 FP 的根因**：全部集中在 `C02_leak_trace_correlation`。`core-idl` 仅修改了 `RequestContext` 内部字段名（`TraceID → CorrelationID`）而未替换类型名；`shared-sdk.Dispatch` 与 `domain-ledger.Post` 的签名类型仍为 `types.RequestContext` 本身未变（仅 `Envelope` 结构体字段变了），但预测器因签名提到已变更类型 `RequestContext` 而保守预测了传播。
- **`param_thread` 15 个 FN**：100% 落在预测器设计声明的已知盲区（函数新增参数不体现为已有类型签名变更）。
- **`independent` 15/15 TN**：零误合，保住了全部并行度。

---

## 4. 实验 C：接口先行推测并行（C1 机制模拟 + C2 真模型，H6–H7）

### 4.1 实验 C1：确定性机制模拟（全 Docker）

> **模拟声明**：本节使用带可配置延迟（`interface=1.00s`、`impl=5.00s`、`repair=2.00s`）与确定性接口抖动概率的脚本模型，在合成 `d` 层 × `w` 宽受管链上运行真实协调器与门禁，**仅用于验证调度机制与返工上界，不能当作真实 LLM 加速收益**。

复现命令：
```sh
go run ./cmd/harness eval --spec-sim --out docs/multirepo/eval_data/exp_c1_specsim_docker
```

| 深度 `d` | 宽度 `w` | 失配率 | `off` 墙钟 (s) | `spec` 墙钟 (s) | 实测比 (`spec/off`) | 模型理论比 | `off` 下游延迟 (s) | `spec` 下游延迟 (s) | `off` 调用 | `spec` 调用 (Δ) | `off` 门禁 | `spec` 门禁 | 确认/失配 | 全通过 |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---|---|
| 2 | 1 | 0.00 | 16.78 | 11.94 | **0.71x** | 0.58x | 8.44 | 3.17 | 4 | 5 (+1) | 2 | 3 | 1 / 0 | true |
| 2 | 1 | 0.50 | 16.44 | 16.46 | 1.00x | 0.58x | 8.13 | 3.26 | 4 | 7 (+3) | 2 | 4 | 0 / 1 | true |
| 2 | 1 | 1.00 | 16.60 | 16.19 | 0.98x | 0.58x | 8.31 | 3.05 | 4 | 7 (+3) | 2 | 4 | 0 / 1 | true |
| 2 | 2 | 0.00 | 17.99 | 13.51 | **0.75x** | 0.58x | 8.90 | 3.87 | 8 | 10 (+2) | 4 | 6 | 2 / 0 | true |
| 2 | 2 | 1.00 | 18.16 | 18.73 | 1.03x | 0.58x | 8.97 | 3.91 | 8 | 14 (+6) | 4 | 8 | 0 / 2 | true |
| 3 | 1 | 0.00 | 25.03 | 15.16 | **0.61x** | 0.44x | 8.33 | 3.15 | 6 | 8 (+2) | 3 | 5 | 2 / 0 | true |
| 3 | 1 | 0.50 | 24.96 | 17.72 | 0.71x | 0.44x | 8.23 | 3.21 | 6 | 10 (+4) | 3 | 6 | 0 / 2 | true |
| 3 | 1 | 1.00 | 25.03 | 21.97 | 0.88x | 0.44x | 8.33 | 3.19 | 6 | 12 (+6) | 3 | 7 | 0 / 2 | true |
| 3 | 2 | 0.00 | 27.42 | 19.44 | **0.71x** | 0.44x | 9.00 | 4.42 | 12 | 16 (+4) | 6 | 10 | 4 / 0 | true |
| 3 | 2 | 1.00 | 27.67 | 26.08 | 0.94x | 0.44x | 9.17 | 3.95 | 12 | 24 (+12) | 6 | 14 | 0 / 4 | true |
| 4 | 1 | 0.00 | 33.20 | 24.65 | **0.74x** | 0.38x | 8.24 | 5.37 | 8 | 11 (+3) | 4 | 6 | 2 / 0 | true |
| 4 | 1 | 0.50 | 33.47 | 31.84 | 0.95x | 0.38x | 8.34 | 7.60 | 8 | 15 (+7) | 4 | 8 | 0 / 2 | true |
| 4 | 1 | 1.00 | 34.20 | 31.11 | 0.91x | 0.38x | 8.46 | 7.53 | 8 | 15 (+7) | 4 | 8 | 0 / 2 | true |
| 4 | 2 | 0.00 | 37.11 | 29.21 | **0.79x** | 0.38x | 9.15 | 6.49 | 16 | 22 (+6) | 8 | 12 | 4 / 0 | true |
| 4 | 2 | 1.00 | 36.66 | 35.28 | 0.96x | 0.38x | 9.05 | 8.56 | 16 | 30 (+14) | 8 | 16 | 0 / 4 | true |

*(完整 24 格含 `0.25` 失配率见 [specsim_report.md](eval_data/exp_c1_specsim_docker/specsim_report.md))*。

**机制验证结论**：
- `0%` 失配下墙钟缩短至 **0.61x–0.79x**（差距相对纯模型理论比 `0.38x–0.58x` 来自 Docker 编译门禁与完整确认门禁耗时）；`100%` 失配下墙钟严格有界（`0.88x–1.03x`），返工调用增量严格有界（每失配下游 +2 次修复调用 + 每发布者 +1 次发布调用），24/24 全部验证通过。
- 在 `d=4` 时 `0%` 失配仅触发 2 次（而非 3 次）推测确认：当第 1 层终态结算第 2 层进入 `reverify_required` 时，第 4 层为保证一致切面（consistent cut）需等待第 2 层确认完成，体现了一致切面不变量（I8）对深链流水线的真实约束。

### 4.2 实验 C2（真模型）：`runtime` vs `spec` 与 `adaptive` vs `adaptive_spec`（H6–H7）

配对 Wilcoxon 检验（数据来自 3.2 节同批 225 试次交错矩阵，并发 `3`）：

| 切片 | 对照臂 | 指标 | 均值变化 | 变化幅度 | `n_nz` | 双侧 `p` 值 |
|---|---|---|---:|---:|---:|---:|
| **`all` (`n=45`)** | `runtime` → `spec` | **墙钟耗时** | `59.7s → 57.4s` | **−3.8%** | 45 | **`0.0046`** |
| `all` (`n=45`) | `runtime` → `spec` | **关键路径** | `46.0s → 43.8s` | **−4.7%** | 45 | **`0.0041`** |
| `all` (`n=45`) | `runtime` → `spec` | **下游启动延迟** | `14.6s → 13.5s` | **−7.5%** | 45 | **`0.0010`** |
| `all` (`n=45`) | `runtime` → `spec` | 调用数 / 折后成本 | `35.9→39.6` / `$0.0084→$0.0095` | **+10.1% / +13.0%** | 41 / 45 | **`2.5e-6` / `2.1e-7`** |
| `param_thread` (`n=15`) | `runtime` → `spec` | 墙钟 / 关键路径 / 延迟 | `60.9→58.7s` / `48.2→45.9s` / `15.6→14.3s` | **−3.6% / −4.8% / −8.1%** | 15 | **`0.029` / `0.029` / `0.029`** |
| `type_leak` (`n=15`) | `runtime` → `spec` | 墙钟 / 关键路径 | `66.9→63.9s` / `51.5→48.9s` | −4.5% / −5.0% | 15 | `0.12` / `0.12` |
| `all` (`n=45`) | `adaptive` → `adaptive_spec` | 墙钟 / 关键路径 | `63.9→62.8s` / `46.8→45.8s` | −1.7% / −2.1% | 45 | `0.32` / `0.46` |
| `all` (`n=45`) | `adaptive` → `adaptive_spec` | 调用数 / 折后成本 | `31.9→35.7` / `$0.0078→$0.0092` | **+11.8% / +18.1%** | 43 / 45 | **`7.5e-6` / `1.6e-6`** |
| `all` (`n=45`) | `spec` → `adaptive_spec` | 墙钟 / 关键路径 | `57.4→62.8s` / `43.8→45.8s` | **+9.3% / +4.6%** | 45 | **`1.0e-6` / `0.017`** |

### 4.3 实验 C2（真模型）：`spec` vs `spec_graded`（3 代表任务 × 5 重复 = 30 试次）

复现命令：
```sh
go run ./cmd/harness eval --cascading --tasks C01,C04,C07 --arms spec,spec_graded --repeats 5 --budget 60 --concurrency 3 --out docs/multirepo/eval_data/exp_c2_spec_graded_docker
```

| 臂 | 通过率（95% CI） | 调用数（均值±SD） | 折后成本 USD（均值±SD） | 墙钟耗时 s（均值±SD） | 关键路径 s | 门禁次数 | 推测（发/启/确/失） | 分级统计 (`none/api/beh/unk`) |
|---|---|---:|---:|---:|---:|---:|---|---|
| `spec` | **15/15 (100%, [79.6%, 100%])** | 40.3 ± 3.8 | `$0.0095 ± $0.0015` | `57.1 ± 3.7` | 43.4 | 6.3 | 29/35/35/0 | — |
| `spec_graded` | **15/15 (100%, [79.6%, 100%])** | 41.7 ± 2.9 (`p=0.10`) | `$0.0101 ± $0.0011` (`p=0.044`) | `57.9 ± 3.8` (`p=0.44`) | 44.4 | 6.3 | 29/35/35/0 | **`0/0/0/0`** |

**重要跨实验发现（为什么 `spec` 仅加速 −3.8% 且 `spec_graded` 分级计数全为 0）**：
在真实 DeepSeek 会话中，尽管系统提示要求"先改导出接口并立即调用 `publish_interface`，再完成实现"，但由于本靶场单仓源码精简，模型倾向于**一次性写完完整实现与测试后**再调用 `publish_interface`，随后仅跑一次 `go_check` 就结束。这导致：
1. 一种解释是发布接口发生在接近上游会话尾部，下游重叠窗口有限（仅重叠掉上游最后 1–2 轮工具调用与完整门禁时间，约 `2–3s`），因此真模型墙钟收益（−3.8%）远低于机制模拟（−21% 至 −39%），而额外的 `publish_interface` 回合带来了 `+10.1%` 调用与 `+13.0%` 费用；
2. 两组 spec 合计 156/156 确认，另有 adaptive_spec 82/82 和 spec_graded 35/35 确认。API 一致不能证明快照内容相同。分级对照计数全零，未检验桩到最终实现的确认效果。历史实现还有一个时序盲区，若上游完成时下游仍在编辑，运行时会跳过推测基分级。仅凭汇总数据无法区分这些原因。墙钟差异统计显著，实际收益可以忽略。

### 4.4 实验 C2 扩展基准 `N=8`（4 层 7 受管仓，Rep 1 完成、Rep 2–3 因 HTTP 402 中止披露）

历史文件包含 12 条记录，其中 8 条因余额耗尽而失败。旧断点逻辑会跳过已有记录，包括这 8 条失败记录。请在新目录重跑 3 次，避免混入历史计时。
```sh
go run ./cmd/harness eval --scaling --sizes 8 --arms runtime,adaptive,spec,adaptive_spec --repeats 3 --concurrency 3 --out runs/orchestration-n8
```

Rep 2 在 `runtime` 执行到第 31 次调用时因 DeepSeek 账户余额耗尽返回 `HTTP 402` 中止（Rep 2 其余 3 臂与 Rep 3 全部 4 臂均在首轮调用即报 402 返回 0 token）。如实披露 402 前完整通过的 **Rep 1（`n=1`，不下显著性结论）**：

| `N=8` Rep 1 臂 | 通过仓数 | 单元数（合并单元） | 调用数 | 折后成本 USD | 墙钟耗时 | 关键路径 | 推测（发/启/确/失） |
|---|---:|---|---:|---:|---:|---:|---|
| `runtime` | 7/7 (`GOWORK=off` 通过) | 7 | 57 | `$0.0142` | 70.8s | 59.9s | — |
| `adaptive` | 7/7 (`GOWORK=off` 通过) | 5 (`shared-sdk + domain-inventory + domain-ledger`) | **46 (−19.3%)** | **`$0.0139`** | 75.8s | **58.3s** | — |
| `spec` | 7/7 (`GOWORK=off` 通过) | 7 | 61 | `$0.0167` | **66.5s (−6.1%)** | **55.5s** | 2/3/3/0 |
| `adaptive_spec` | 7/7 (`GOWORK=off` 通过) | 5 (`shared-sdk + domain-inventory + domain-ledger`) | 52 | `$0.0169` | 81.4s | 64.0s | 3/2/2/0 |

Rep 1 方向与 9 任务主矩阵高度一致：`adaptive` 将核心 3 仓合并节省调用（−19.3%），`spec` 在 4 层 7 受管仓上进一步缩短墙钟（−6.1%，3/3 confirmed），`adaptive_spec` 未展现组合优势。

---

## 5. 已知局限与后续工程改进建议

### 5.1 局限披露（沿用 [EXPERIMENT_PLAN.md](EXPERIMENT_PLAN.md) 第 8 节）
1. **静态分析盲区**：反射、`unsafe`/`linkname` 与非工作区依赖（标准库、模块缓存）的行为变化不在行为图建模范围内；多个 `init` 函数合并为单一符号。
2. **覆盖证据粒度**：当时为函数级覆盖，只能证明"执行到了变更函数"，不能证明"执行到了变更分支或断言了返回值"（实验 A 实测 13 对弱证据放行）。
3. **靶场规模与模型行为**：合成 Go 微服务单仓体量小，导致（a）`single` 在 5 仓下仍有优势，（b）DeepSeek 倾向于写完完整实现再发接口，缩小了推测并行的真实重叠窗口。
4. **单模型单时期**：全部真模型数据采集于 `2026-12-21` 的 `deepseek-chat`；扩展基准 `N=8` 受账户余额限制仅完成 Rep 1（已支持增量断点续跑）。

### 5.2 后续基准与复现

本节检查新机制能否实际触发。前文统计仍来自历史实现，未重新估算误报率、成本或速度。

```sh
go test -v -timeout 15m ./internal/eval -run 'TestCouplingTrials|TestScalingExceedsSmallContext'
```

本地脚本通过同一组运行时工具、独立门禁和事件日志得到以下结果。脚本在参数穿透任务中主动改变最后的签名，不能据此推断真模型失配率。

| 输入 | 脚本观察 |
|---|---|
| early | 接口发布后下游启动，1 次确认，0 次修复。上游需要跨文件实现规范化，受保护的批处理测试含 1.5 秒延迟。 |
| thread | 只描述租户传播的外部要求。脚本发布两参数接口，再改为三参数。出现 1 次失配、1 次单元合并和 1 次交接修复，最终通过。 |
| rev-comment_inline | 下游验证后注入 RIDL-04，3 次提前截断。 |
| rev-string_literal_mutate | 下游验证后注入 RSDK-21，2 个下游判为 behavior，2 个因错误分支缺少证据转人工。 |
| N=16 | 受管 Go 源码 26,436 字节。按规划器每 3 字节一个 token 估算，单源码已超过 8,000 token，未含契约、调用点和工具历史。 |

### 5.3 真模型本地运行命令

在仓库根目录配置好提供方凭据和 Docker 后运行。下列命令会产生调用费用。新基准每个试次独立写入 JSON，记录状态、修订编号、推测、重组、分级、调用和耗时。仅统计已实际注入修订的样本，人工审阅单列。比较在线合并时使用相同任务、调用预算和并发度，保留没有触发合并的样本。

```sh
go build -o /tmp/harness-orchestration ./cmd/harness
/tmp/harness-orchestration eval --coupling --tasks early,thread --arms runtime,single,adaptive,spec,adaptive_spec --repeats 5 --budget 48 --concurrency 3 --out runs/coord-static
/tmp/harness-orchestration eval --coupling --tasks early,thread --arms spec,adaptive_spec --online-merge --repeats 5 --budget 48 --concurrency 3 --out runs/coord-online
/tmp/harness-orchestration eval --coupling --tasks revisions --arms spec,spec_graded --evidence-mode statement --repeats 3 --budget 60 --concurrency 3 --out runs/coord-revisions
/tmp/harness-orchestration eval --coupling --tasks rev-string_literal_mutate,rev-const_string_mutate --arms spec_graded --evidence-mode differential --repeats 3 --budget 60 --concurrency 3 --out runs/coord-replay
/tmp/harness-orchestration eval --scaling --sizes 16 --arms runtime,single,adaptive,spec,adaptive_spec --unit-context 8000 --repeats 3 --concurrency 3 --out runs/coord-context
```

N=8 的同口径补测见 4.4。新基准中启用推测的臂使用 staged 发布。revisions 每个算子选择一个代表样本，其中字符串、常量和删除守卫特意选择旧实验暴露的弱覆盖案例。未配置 ChangeSpec 探针的试次只比较测试观测，无法声称已检查 HTTP 行为。N=16 采用相同的上下文压缩阈值设置，预算是规划估算，实际峰值还取决于模型读取了哪些文件。
