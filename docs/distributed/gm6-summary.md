# G-M6 总结：生产级 LLM 出站网关全里程碑指标与 Top 3 工程意外

> 对应规格：[llm-gateway-spec.md](llm-gateway-spec.md) | DeepSeek 校准：[gm0-deepseek-calibration.md](gm0-deepseek-calibration.md) | 工程日志：[engineering-log.md](engineering-log.md) | Phase 1 总结：[m6-summary.md](m6-summary.md)
> 实验环境边界：Apple M2 Pro (macOS 26.6.2)、Go `1.26.5`、单机多协程/真实 OS 子进程网关副本 + 本地 Redis `8.8.1`（经 `verify.TCPFaultProxy` 注入网络黑洞与断连）+ 本地 MySQL `8.4.11`（默认 `REPEATABLE-READ`、`time_zone='+00:00'`）。所有单机本地实验结论均不宣称跨机房真实网络与 Redis Cluster 跨分片运维等价性；真实厂商行为已于 G-M0 经授权探测 `https://api.deepseek.com` 校准。

---

## 一、G-M0–G-M6 / GE1–GE9 全景验收表

| 里程碑 / 实验 | 验证目标 | 对照版本（预期失败，已复现） | 修复版本（实测结果） | 关联 Commit |
| --- | --- | --- | --- | --- |
| **G-M0** DeepSeek 实测校准 | 探测真实响应头、401/402/并发语义与 token 估算偏差 | 朴素 `Content bytes/4` 9/9 低估（带 `tools` 低估 **`-25.8%` ~ `-97.4%`**） | 确认零 `x-ratelimit-*` 头、账号级并发共享、`402` 余额不足、`tools` 模板固定 `+220 tokens`；校准估算器 9/9 **`0` 低估**（`+1.2%` ~ `+17.7%`）；修订 GD3/GD5/GD6/GD10 | `956ef41` |
| **G-M1** 验证设施扩展 | 四维多 `quota_group` Mock LLM + Q1–Q6/L1–L2 检查器 | 人工构造 23 条坏日志（含动态降额子窗口漏报初版自抓） | **23/23** 人工坏日志 100% 检出、0 误报；兼容 `deepseek.Client`；验证 `TCPFaultProxy` 对本地 Redis 黑洞断连/恢复 | `481c348` |
| **G-M2 + GE1/GE5/GE7** | Redis Lua 四维配额、长推理 Watchdog、真实 `SIGKILL`、OTPM 预占 | GE1：`rpm_only` 峰值 `350,853/60,000`（Q2 FAIL）；`small_burst_gcra` 40K **`0/3` 活锁**；**原暂定 `debt_gcra` 峰值 `135,853/60,000`（Q2 FAIL）**；GE5：无 Watchdog 长推理触发 `conc429=1`（Q3 FAIL），无 TTL `SIGKILL` 永久泄漏；GE7：`max_tokens` 利用率暴跌至 **`40.6%`**，**原暂定 `P75+10%` 引发 36.0% OTPM 429** | **推翻并定型 GD3**：20 子分桶滑窗峰值 **`59,643/60,000`**、0 次 429、40K 3/3 完成、Q1/Q2/Q3/Q6 PASS；GE5：Watchdog 0 误释放，真实 `SIGKILL` 后 **`234ms`** 回收 `220ms` 槽位；**推翻并定型 GD4**：**`P90 + 10%`** 实现 **0.0% OTPM 429**、0.3% 超额、**76.4%** 利用率（1.88× `max_tokens`） | `5115d3f` |
| **G-M3 + GE2/GE3/GE9** | Key 池、`quota_group` 故障转移、单调响应头校准、AIMD、安全重试 | GE2-A：静态配置降额后持续 429（Q2 FAIL）；GE2-B：非单调头回滚水位超发至 `3,400/3,000`（Q2 FAIL）；GE3：单 Key `401` 后 `0/5` 停摆；GE9：EOF 盲目重试触发同 epoch **2 次执行**（Q5 FAIL） | GE2-A：无头 AIMD **`472ms`**、有头校准 **`462ms`** 收敛至 `6,000`（收敛后 0 429，Q2 PASS）；GE2-B：单调取 `min` 峰值 `2,500/3,000`（0 429）；GE3：`401` 切同组 `k1b`、`402` 整组切 `acct-2`、`429` 首探进冷却切 `acct-c2` 全 100% 200 OK；GE9：发包后 EOF 严禁重试返回 `502 UpstreamUnknown`（Q5/Q6 PASS），建连前失败安全重试 | `a11ff06` |
| **G-M4 + GE6** | 有界短排队、优先级老化、三档背压联动 Worker `AdmissionOpen` | GE6-A：FIFO 对照 `interactive` P99 **`667ms`**（L2 FAIL）；GE6-B：严格优先级无老化致 `batch` **`0/2` 饿死**（L2 FAIL） | GE6-A：`interactive` P99 降至 **`108ms`（−83.8%）**；GE6-B：老化后 `batch` **`2/2` 全派发**（L1/L2 PASS）；GE6-C：真实 MySQL Worker 完整验证 `green`→`yellow`（仅放行 `interactive`）→`red`（全暂停）→`green` 恢复；定型 GD7 阈值并关闭全部 4 项开放问题 | `c32d06c` |
| **G-M5 + GE4/GE8** | Redis fail-open 降级、MySQL PK `EpochVerifier`、`cmd/llmgateway` | GE4：`fail_closed` 故障期 `0` OK、`56` 次 503 全中断；GE8：关闭 Fencing 3/3 僵尸请求穿透上游（Q4 FAIL） | GE4：2 副本黑洞+全断期持续 `200 OK`（0 次 503）、双副本自动降级并平滑恢复，全程 Q1/Q2/Q3/Q6 PASS；GE8：3 类僵尸 3/3 返回 `409`、0 上游、0 配额消耗，真实 MySQL 主键点查 **`P50=649µs / P99=921µs`**（Q4/Q6 PASS） | `e7e7eba` |
| **G-M6** 组合混沌长跑 | 2 网关副本 + 6 真实 Worker + MySQL + 代理 Redis + 多 Key 组合故障 | — | 30s `-race` 组合混沌（260 任务、511 Step、532 上游请求、64 次 7 类故障、36 次 Redis 降级/恢复）：**Phase 1（I1/I2/I5、0 死锁）与 Phase 2（Q1–Q6/L1–L2）全部 PASS**；提供受门控的 `TestGM6_RealDeepSeekSpotCheck` 真实抽查入口 | 本提交 |

---

## 二、G-M6 组合混沌长跑实测指标（Phase 1 + Phase 2 全栈联调）

- **复现命令**：
  ```sh
  # 默认 12s -race 自动化回归（任意时长可通过 GM6_CHAOS_DURATION 指定）
  GM6_CHAOS_DURATION=30s go test -v -race -count=1 -run "^TestGM6_CombinedChaosEndurance$" ./internal/gateway
  ```
- **核心指标**：

| 指标 | 30s 高密 `-race` 长跑（`seed=20261207`） | 12s 默认 `-race` 回归（`seed=20261207`） |
| --- | ---: | ---: |
| 拓扑与隔离 | 2 无状态网关副本 + 6 真实 Worker（2 `interactive` / 2 `ci` / 2 `batch`）+ MySQL 8.4 (`RR`) + 代理 Redis 8.8.1 + 3 Key / 2 `quota_group` | 同左 |
| 耗时（活跃 + 排空） | `30.0s + 17ms` | `12.0s + 486ms` |
| 任务终态（Phase 1 I5） | **260 / 260 终态**（253 成功 / 7 因 EOF `UpstreamUnknown` 终止 / 0 隔离） | **100 / 100 终态**（96 成功 / 4 终止 / 0 隔离） |
| 已提交 Step / MySQL 死锁 | `511` / **`0`** | `194` / **`0`** |
| 注入组合故障总数 | **64 次**（Redis 黑洞:7, Redis 全断:11, `k1a` 401 吊销:1, `acct-1` 429 突发:16, 上游 EOF:7, Worker 步崩:15, 僵尸旧 epoch 回放:7） | **28 次**（同 7 类全覆盖） |
| 上游请求 / 网关请求 / 预留数 | `532` / `525` / `532` | `202` / `200` / `202` |
| 僵尸 409 拦截 / EOF 不重发 | **`7 / 7`** / **`7 / 7`**（0 越权、0 盲目重试） | **`2 / 2`** / **`4 / 4`** |
| Redis fail-open 降级 / 恢复次数 | **`36` / `36`**（双副本全自动切换与恢复） | **`17` / `17`** |
| Phase 1 不变量（I1 / I2 / I5） | **全 PASS（0 违反）** | **全 PASS（0 违反）** |
| Phase 2 不变量（Q1–Q6 / L1–L2） | **全 PASS（0 违反）** | **全 PASS（0 违反）** |

> 注：真实 DeepSeek 端到端抽查保留在 [m6_chaos_test.go](../../internal/gateway/m6_chaos_test.go) 的 `TestGM6_RealDeepSeekSpotCheck` 中，受环境变量 `GATEWAY_ALLOW_LIVE_DEEPSEEK=1` 显式门控，确保日常测试零未授权付费调用。

---

## 三、Gateway 阶段 Top 3 最有价值的工程意外

以下 3 项均来自真实探测与对照实验，且全部直接推翻或重塑了初版 SPEC 设计：

### 意外 #1：DeepSeek 实测零 `x-ratelimit-*` 头、账号级并发共享与 `tools` 模板 `+220 tokens` 隐藏开销（G-M0，`956ef41`）

- **现象与反差**：初版 SPEC 假定上游按 `key_id` 独立计配额且普遍返回 `x-ratelimit-*` 头，并用常规字符估算输入 token。G-M0 实测真实 DeepSeek API（`deepseek-flash`）后发现三大反直觉事实：① 所有响应**零 `x-ratelimit-*` 头**（仅返回 `X-Ds-Trace-Id`），主限流维度是**同账号多 Key 共享的在途并发**，余额耗尽返回 **`402`**；② 同一句 11-token 消息挂载 1 个 220B 的 `read_file` 工具后，`prompt_tokens` 骤增至 **`302`（`+291`）**，实证服务端 chat template 注入了约 **`~220 tokens`** 的工具指令包装；③ 朴素 `Content bytes/4` 在带工具 Coding Agent 请求上系统性低估 **`-25.8%` ~ `-97.4%`**。
- **架构修订**：在实现网关前及时重构了 GD10（引入 `quota_group` 区分账号级配额/402 与单 Key 级 401）、将并发短租约 + Watchdog 升格为主防线、并把 `+220` 工具模板开销固化进纯 Go 本地估算器（9/9 实测 0 低估）。

### 意外 #2：债务 GCRA 在 40K 长上下文混合流量下的滑窗过冲与 AIMD 连锁锁死（G-M2 & G-M3，`5115d3f` / `a11ff06`）

- **现象与验证**：初版 GD3 暂定用债务 GCRA（单标量 `TAT`）解决 40K 长上下文在标准小突发 GCRA 下的活锁。GE1 实测证明：债务 GCRA 虽不再活锁，但因**丢失过去 `W` 窗口的历史和**，40K 请求紧随小请求到达时会把滑窗瞬时拉高至 `L + 40K`（实测 **`135,853 / 60,000`，+126%，触发 4 次上游 429，Q2 FAIL**）。更致命的是，G-M3 接入 AIMD 后全量回归暴露出**二次连锁退化**：债务 GCRA 自发的 429 触发 AIMD 把生效 ITPM 从 `60,000` 折半至 `30,000`，直接把后续 `40,063`-token 长上下文永久挡在 `itpm_exceeds_limit` 门外（`bigOK` 从 `3/3` 跌到 `1/3`）！
- **根因与定型**：改用 **20 子分桶保守滑窗（Redis Hash O(1) 常数空间）** 后，GE1 峰值精准卡在 **`59,643 / 60,000`**、**0 次 429**（自然免疫 AIMD 连锁误伤）、40K 3/3 全完成、结算退款仅需一次 `HINCRBY`。

### 意外 #3：双峰 Coding 负载推翻 `P75` 预占（GE7）& `go-redis/v9` `MaxRetries=0` 隐式重试陷阱（GE4）

- **意外 3A（GE7，`5115d3f`）**：初版 GD4 暂定按历史 `P75 + 10%` 预占 OTPM。在 8 并发在途重叠 + 双峰 Coding Agent 输出分布（70% 短工具调用 + 15% 长 diff）下，`P75 + 10%` 触发 **`36.0%` 上游 OTPM 429（18 次）**；调高至 **`P90 + 10%`** 后 OTPM 429 直接归零（**`0.0%`**）、超额降至 `0.3%`，同时保持 `max_tokens` 对照 **1.88 倍**的稳态利用率（`76.4%` vs `40.6%`）。
- **意外 3B（GE4，`e7e7eba`）**：`go-redis/v9` 将 `Options.MaxRetries: 0` 解释为“启用默认 **3 次指数退避重试**（最高 `512ms`）”，导致 Redis 断连故障切换被静默拖慢并掩盖了首次 GE4 对照观测；显式设置 **`MaxRetries: -1`** 后故障立即快速失败进入 `FailoverQuotaStore` 本地降级。
