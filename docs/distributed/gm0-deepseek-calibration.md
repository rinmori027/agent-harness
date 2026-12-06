# G-M0：DeepSeek API 真实行为校准记录

> 日期：2026-12-07（UTC `2026-12-06T16:40Z`）
> 基线提交：`881c493`（`docs/distributed/llm-gateway-spec.md`）
> 探测端点：`https://api.deepseek.com`（模型 `deepseek-flash` / `DeepSeek-V4.1-Flash`，经用户显式授权执行）
> 总调用量：1 次 `GET /models`（免费）+ 1 次无效 Key `401`（免费）+ 13 次极小额 `POST /chat/completions`（`max_tokens: 8..16`，`stream: false`，`thinking: {"type":"disabled"}`，合计输入 `5,812` tokens）。

## 1. 端点能力与响应头实测

### 1.1 `GET /models`（200 OK，`597ms`）

实际返回两个模型：
- `deepseek-flash`（`DeepSeek-V4.1-Flash`）：`context_window = 1,048,576`，`max_output_tokens = 393,216`
- `deepseek-v4-pro`（`DeepSeek-V4-Pro`）：`context_window = 1,048,576`，`max_output_tokens = 393,216`

`internal/deepseek/client.go` 默认 `max_tokens = 4096`，且 `thinking: {"type":"disabled"}` 与 `stream: false` 在 `deepseek-flash` 上实测完全兼容（200 OK，RTT `245ms–283ms`）。

### 1.2 响应头实测（200 OK / 401 / 4 并发突发）

完整返回头如下（`P2_en_short` 200 OK 与 4 并发突发一致）：

```text
Access-Control-Allow-Credentials: true
Content-Type: application/json
Date: Sun, 06 Dec 2026 16:40:45 GMT
Server: elb
Strict-Transport-Security: max-age=31536000; includeSubDomains; preload
Vary: accept-encoding,origin, access-control-request-method, access-control-request-headers
Via: 1.1 ...cloudfront.net (CloudFront)
X-Amz-Cf-Id: ...
X-Amz-Cf-Pop: NRT20-P9
X-Cache: Miss from cloudfront
X-Content-Type-Options: nosniff
X-Ds-Trace-Id: e17a55b20c452de2e5065a276c587a84
```

**关键发现**：
1. **零 `x-ratelimit-*` 响应头**：无论是单次 200、4 并发突发还是 401 错误，DeepSeek 均**不返回**任何 `x-ratelimit-limit-*`、`x-ratelimit-remaining-*` 或 `x-ratelimit-reset-*` 头。
2. **追踪头**：每次响应（含 401）均返回 `X-Ds-Trace-Id`，可纳入网关审计日志用于生产排障关联。
3. **401 错误语义**：无效 Key 返回 `HTTP 401`（`277ms`），响应体为标准 JSON 信封：`{"error":{"message":"Authentication Fails, Your api key: ****0000 is invalid (request_id: ...)","type":"authentication_error","param":null,"code":"authentication_error"}}`。

## 2. 限流机制与错误码核对（实测 + 官方文档交叉印证）

结合 DeepSeek 官方 Rate Limit & Error Codes 文档与上述响应头实测：

| 维度 | DeepSeek 实际语义 | 对网关的影响 |
| --- | --- | --- |
| 主要限流维度 | **账号级在途并发（Active Concurrency）**，按请求发出到响应完成计占用；例：`deepseek-flash` 默认 2,500 并发、`deepseek-v4-pro` 500 并发 | 并发短租约 + Watchdog 是 DeepSeek 场景的**首要安全防线**；RPM/ITPM/OTPM 仍保留用于 OpenAI/Anthropic 兼容厂商及自有成本/平滑控制 |
| 多 Key 配额归属 | 同一账号下的多把 API Key **共享同一账号级并发上限** | **修订 GD10**：配额桶与 `402` 余额耗尽状态必须按 `quota_group`（默认 `account_id`，独立账号时退化为 `key_id`）共享，而 `401` 吊销按 `key_id` 隔离 |
| 限流响应头 | 正常响应无 `x-ratelimit-*`；429/503 时可能返回 `Retry-After` | **确认 GD5 风险**：对 DeepSeek 主要依赖静态配置 + AIMD（429/503 乘法降速）+ 可选 `Retry-After`；单调响应头校准保留用于兼容 OpenAI/Anthropic 风格厂商 |
| 错误码分类 | `401` 鉴权失败（不可重试）、**`402` 余额不足（不可重试）**、`429` 限流/超并发（可退避重试）、`500`/`503` 服务异常/过载（可退避重试） | **修订 GD10 / GD6**：`disabled` 状态触发码由 `401/403` 扩展为 **`401/402/403`**（`402` 禁用整个 `quota_group`）；请求字节已发出后发生 EOF/读超时仍**绝不重试** |

> 注：为避免触发生产账号风控，本轮 G-M0 未对真实账号执行打爆并发的破坏性压测；`429` 触发与 `Retry-After`/AIMD 收敛将在 G-M1/G-M3 使用多维 Mock LLM 做全量对照与故障注入验证。

## 3. Token 计量、`tools` 开销与 Prompt Cache 实测

### 3.1 `prompt_cache_hit_tokens` 口径验证

对比 `P6_mixed_coding`（首次）与 `P7_cache_repeat`（复用相同前导上下文，仅改末尾一句）：
- `P6_mixed_coding`：`prompt_tokens = 848`，`prompt_cache_hit_tokens = 0`，`prompt_cache_miss_tokens = 848`
- `P7_cache_repeat`：`prompt_tokens = 849`，`prompt_cache_hit_tokens = 640`，`prompt_cache_miss_tokens = 209`，`prompt_tokens_details.cached_tokens = 640`

**结论**：`prompt_cache_hit_tokens + prompt_cache_miss_tokens == prompt_tokens`。ITPM 结算应统一以 `usage.prompt_tokens` 为准，同时记录 `prompt_cache_hit_tokens` 供费用与缓存命中率观测。

### 3.2 `tools` 定义隐藏开销与本地估算器校准

对比 9 组覆盖纯英、纯中、Go 代码、1/2/4 个 Coding Agent 工具定义与真实 `internal/deepseek/client.go` 源码的样本：

| 样本 | 工具数 | 实测 `prompt_tokens` | 朴素 `Content B/4`（误差） | 校准估算 `Calib`（误差） |
| --- | --- | --- | --- | --- |
| `P2_en_short` | 0 | `11` | `10` (`-9.1%`) | `17` (`+54.5%`, +6 tok) |
| `P3_zh_short` | 0 | `10` | `9` (`-10.0%`) | `17` (`+70.0%`, +7 tok) |
| `P4_code_no_tools` | 0 | `266` | `222` (`-16.5%`) | `283` (`+6.4%`) |
| `P5_code_with_tools` | 4 | `762` | `222` (`-70.9%`) | `889` (`+16.7%`) |
| `P6_mixed_coding` | 0 | `848` | `710` (`-16.3%`) | `859` (`+1.3%`) |
| `P7_cache_repeat` | 0 | `849` | `709` (`-16.5%`) | `859` (`+1.2%`) |
| `P9_short_1tool` | 1 | `302` | `10` (`-96.7%`) | `340` (`+12.6%`) |
| `P10_short_2tools` | 2 | `380` | `10` (`-97.4%`) | `442` (`+16.3%`) |
| `P11_real_go_file_4tools` | 4 | `2,352` | `1,745` (`-25.8%`) | `2,769` (`+17.7%`) |

**关键意外**：
- **工具模板固定开销约 `+220 tokens`**：同样一条 11-token 的消息，仅挂载 1 个 220 字节的 `read_file` 工具（`P9_short_1tool`），实测输入 token 就从 `11` 跃升至 `302`（`+291`）；再加第 2 个 234 字节的 `edit_file` 工具（`P10_short_2tools`）仅增 `+78`。说明 DeepSeek 服务端 chat template 在 `len(tools) > 0` 时注入了约 `~220 tokens` 的工具调用系统指令包装。
- 若网关按朴素 `messages` 正文 `bytes/4` 估算，在 Coding Agent 带工具场景下会系统性低估 **`-25.8%` 至 `-97.4%`**（即使序列化整个 JSON 再 `/4`，`P9`/`P10` 仍低估 `-60.3%`/`-48.2%`），直接破坏 Q2（ITPM 不超额）。
- 采用无外部依赖的纯 Go 分字符加权估算器 `Calib`（基础会话 `4` + 每条消息 `4` + ASCII 字母数字 `/3.8` + ASCII 符号 `/2.0` + 汉字 `*0.8` + 其余 `*1.0`；若 `len(tools) > 0` 叠加 `+220` 模板固定开销并按同公式计量各工具 JSON），在全部 9 组样本上实现 **`0` 低估**；在非极短请求（`P4..P11`）上保持 **`+1.2%` ~ `+17.7%`** 保守正裕量，随后在 200 响应结算阶段按 `usage.prompt_tokens` 精确退回多预占的差额。

## 4. 对 SPEC 假设的确认与修订汇总

| 设计项 | 原 SPEC 假设 | G-M0 校准结论 |
| --- | --- | --- |
| **G2 利用率目标** | 待 G-M0 后确定 | 设为：无响应头 AIMD/并发模式下 `≥ 75%`；有标准限流头或固定四维限额 Mock 下 `≥ 80%` |
| **GD3 多维算法** | RPM GCRA + ITPM/OTPM 债务 GCRA + 并发短租约 Watchdog | **确认并强化**：DeepSeek 首要硬约束是账号级在途并发，并发短租约 + Watchdog 升格为主防线；RPM/ITPM/OTPM 保留用于多厂商兼容与平滑控制 |
| **GD4 OTPM 预占** | 历史 P75 预占，不用 `max_tokens` | **确认**：实测 `max_output_tokens = 393,216`（client 默认 `4096`），远高于实际输出，证明按 `max_tokens` 预占不可行 |
| **GD5 生效限额与响应头** | 单调响应头校准 + AIMD | **确认风险并定型**：DeepSeek 无 `x-ratelimit-*` 头，走静态配置 + AIMD + 可选 `Retry-After`；单调响应头校准保留给 OpenAI/Anthropic 兼容厂商 |
| **GD6 安全重试** | 429/建连失败可重试，发包后 EOF 绝不重试 | **确认并细化**：`429`/`503`/`500` 可退避重试，`401`/`402`/`403` 绝不重试，发包后 EOF/超时仍绝不重试 |
| **GD10 Key 池与健康状态机** | 按 `key_id` 建桶，`401/403` 进 `disabled` | **修订**：新增 `quota_group`（默认 `account_id`，同账号多 Key 共享配额桶与 `402` 禁用）；`disabled` 触发码扩展为 `401/402/403`；透传记录 `X-Ds-Trace-Id` |
| **本地输入计量** | 本地 tokenizer 估算 | **修订**：内置 `Calib` 分字符估算并显式计入 `tools` Schema 与 `+220` 工具模板固定开销，ITPM 结算以 `usage.prompt_tokens` 为准 |
