# SPEC：生产级 LLM 出站网关与多维配额治理

> 状态：**已定稿（Gateway 阶段唯一事实来源）**。本文不替代 [SPEC.md](SPEC.md)（M0–M6 已验收基线）；本文定义 D6 在生产环境下的演进实现，原 D6 的 MySQL 滑窗桶保留为单机实验与回归基线。
> 代码位置：当前仓库内独立模块（`internal/gateway/` + `cmd/llmgateway/`），复用 `internal/dist/verify`、`internal/dist/store` 与 `internal/dist/worker` 验证基建。
> 真实厂商校准目标：**DeepSeek API**（G-M0 与 G-M6 抽查；需显式授权付费调用）。

## 背景与目标

当前 D6 用 MySQL `quota_buckets` 单行锁维护精确滑窗，E4 实测在 20 worker、`RPM=20/1s` 下利用率 85.6%、0 超额、0 死锁。推向真实生产环境有五个核心缺口：

- **维度不够**：真实厂商同时限制 RPM、输入 token（ITPM）、输出 token（OTPM）和在途并发；长上下文 Coding Agent 通常先撞 TPM 或并发，而不是 RPM
- **密钥暴露**：Worker 执行不可信代码，厂商 API Key 不应进入 Worker 进程或沙箱
- **单 Key 单点**：单 Key 被限流、额度耗尽或吊销即导致全集群停摆
- **限额会变**：厂商可能动态下调限额，静态配置滞后
- **热点与精度**：单行 `FOR UPDATE` 在数百 Worker 时成热点；Worker 侧取令牌到请求到达上游存在派发抖动，只能靠 `SafetyMargin` 吸收

**目标**：

1. **G1 上游安全**：每个 `(provider, model, key)` 的 RPM、ITPM、并发不超过生效限额；OTPM 超额有界并可度量
2. **G2 吞吐**：饱和负载下各维度利用率达到目标值（G-M0 校准定型：无响应头 AIMD/并发模式下 `≥ 75%`；带标准限流头或四维固定限额 Mock 下 `≥ 80%`）
3. **G3 优先级与背压**：高优先级请求等待时间有界，低优先级不饿死；配额紧张时通过背压水位联动调度层 `AdmissionOpen`
4. **G4 可用性**：单 Key、单网关实例或 Redis 故障时，服务降级而非整体中断
5. **G5 安全**：Worker 零厂商密钥；网关侧校验任务租约 `epoch`，将僵尸越权窗口压缩到毫秒级
6. **G6 可验证**：每条不变量都有自动检查，并经对照组故障注入与少量真实 DeepSeek 调用验证

## 范围与非目标

聚焦**生产级核心并发、限流与容错机制**，刻意裁剪企业级运维样板：

**范围内**：

- 无状态多副本 LLM 网关（`cmd/llmgateway` + `internal/gateway`）：内部 Bearer Token 鉴权、多维配额预留与结算、Key 池路由、安全重试、短时优先级排队
- 单实例/主从 Redis 上的多维配额状态与 Lua 原子脚本（Key 命名保留 `{provider:model:key}` hash tag 以兼容 Redis Cluster）
- 并发租约短 TTL + 在途 Watchdog 自动续期
- 上游限流响应头单调校准、AIMD 自适应限额、Key 健康状态机
- 背压水位输出（`green`/`yellow`/`red`），接入现有 Worker 调度层 `AdmissionOpen`
- 网关出站 Fencing：通过窄接口 `EpochVerifier` 只读点查 MySQL `tasks` 主键
- 验证设施扩展：多维限流 Mock LLM、Redis 故障注入、配额检查器 Q1–Q6/L1–L2

**非目标**：

- Vault / KMS 密钥管理（本期网关从环境变量/受控配置文件加载密钥，Worker 进程零密钥）
- mTLS 双向证书体系（本期用内部静态/轮转 Bearer Token 鉴权）
- Redis Cluster 跨分片运维与跨地域双活
- 复杂多租户 DRR 加权公平队列（本期只做 `interactive > ci > batch` 优先级 + 老化）
- 流式响应（Streaming，本期保持 `Stream: false`，与现有 `internal/deepseek/client.go` 一致）
- 通用 API 网关（WAF、协议转换、语义缓存、财务出账——任务总费用账本仍归 MySQL）

## 系统模型与术语

| 术语 | 定义 |
| --- | --- |
| 网关 Gateway | 无状态多副本出站服务，所有 LLM 流量唯一出口，集中托管厂商 API Key |
| Key 池 | 某模型可用的一组 `(provider, region, quota_group, key_id)`；同账号多 Key 通过 `quota_group`（默认 `account_id`）共享账号级配额桶，单 Key 鉴权健康仍按 `key_id` 隔离 |
| 配额桶 Bucket | `(provider, model, quota_group)` 的四维限流状态：RPM / ITPM / OTPM / 并发（独立账号 Key 的 `quota_group = key_id`） |
| 预留 Reservation | 发请求前在全部维度原子占用的额度，带唯一 `res_id` 与短 TTL |
| 结算 Settlement | 收到响应后按真实 `usage` 多退少补 ITPM/OTPM 差额，并释放并发槽位 |
| 生效限额 | `min(配置上限, 响应头校准值, AIMD 当前值)` |
| 优先级等级 | `interactive > ci > batch`，低优先级带等待老化 |
| 背压水位 | `green` / `yellow` / `red`，由网关排队等待与拒绝率计算，供 `AdmissionOpen` 使用 |

**与现有协调层的分工**：

- **网关 + Redis**：瞬时速率与上游可用性（RPM、ITPM/OTPM、在途并发、Key 池路由、安全重试）
- **MySQL 协调层**：强一致状态与财务账本（任务租约、`epoch`、`intents` 意图记录、单任务费用预算）

## 正确性不变量

| 编号 | 类别 | 不变量 | 怎么检查 |
| --- | --- | --- | --- |
| Q1 | 安全 | RPM 不超额：任意 Key、任意长度 W 滑窗内，到达上游的请求数不超过生效限额 | Mock LLM 按 Key 与到达时间统计 |
| Q2 | 安全 | ITPM 不超额：输入 token 按本地 tokenizer 计数，同口径滑窗不超额（tokenizer 与厂商计数偏差单独度量） | Mock LLM 按 Key 统计输入 token |
| Q3 | 安全 | 并发不超额：任意时刻在途请求数不超过限额；网关崩溃后泄漏的并发槽位在短 TTL 内自动回收 | 网关与 Mock 两侧在途计数 |
| Q4 | 安全 | 出站租约拦截：租约已过期或 `epoch` 陈旧的请求在网关被拒绝，越权窗口从 Worker 失联时长收敛至网关点查到发包的毫秒级间隙 | 对照 MySQL `tasks`、`intents` 与 Mock 请求日志 |
| Q5 | 安全 | 不盲目重发：网关只在能证明上游未处理（429 / 建连失败）时重试；请求字节已发出且结果未知时不重试 | Mock 按 `intent_id` 统计已执行次数，沿用 I3 口径 |
| Q6 | 安全 | 预留守恒：每个预留最终被结算或过期回收，不重复结算、不永久占用 | 离线核对预留记录与结算记录 |
| L1 | 活性 | 排队有界：请求在短排队上限（如 `3s`）内被派发，或返回明确退避指令（不长时间挂死连接） | 度量排队等待 P50/P99 |
| L2 | 活性 | 不饿死：低优先级请求经老化后最终被派发 | 度量各优先级最长等待 |

OTPM 只能在响应后得知实际值，不作为硬不变量；持续度量其超额幅度与引发的 429 比例。

## 故障模型

**要处理的故障**：

| 故障 | 例子 | 危害 |
| --- | --- | --- |
| 上游限流与过载 | 429、过载类 5xx、`Retry-After` | 重试风暴、吞吐崩塌 |
| 厂商临时降额 | 无通知下调 RPM/TPM | 静态配置持续触发 429 |
| Key 失效 | 额度耗尽、401/403 吊销、单 Key 持续故障 | 单 Key 绑定导致全集群停摆 |
| 请求结果未知 | 请求发出后 EOF、读超时 | 盲目重试造成重复计费；usage 未知导致结算错误 |
| 响应头乱序 | 并发请求早发慢回，携带旧的更大 `remaining` | 覆盖新水位导致超发 |
| Redis 故障 | 进程崩溃、网络分区、主从切换丢近期写入 | 配额状态丢失或网关全阻塞 |
| 网关实例崩溃 | `kill -9`、OOM | 在途并发槽位泄漏、预留未结算 |
| 长推理耗时 | 推理调用耗时 `60s~180s` 远超并发短 TTL | 并发槽位提前过期造成超并发与重复释放 |
| 大上下文请求 | 单次 40K+ input tokens | 朴素小突发 GCRA 直接活锁拒绝 |
| 僵尸 Worker | 租约过期或换主后仍发请求 | 越权调用、重复计费 |

**不处理的故障**：厂商静默多计 token；无响应头且完全不透明限流下的精确容量（仅 AIMD 逼近）；Redis 与全部网关同时宕机；拜占庭 Worker 恶意伪造。

## 架构概览

```mermaid
flowchart LR
    W["Worker（零厂商密钥）"] -->|"先写 MySQL intents\n带 task_id/seq/epoch/intent_id + 内部 Token"| G["LLM Gateway（无状态多副本）"]
    G -->|"EpochVerifier 窄接口\n只读主键点查 tasks"| M[("MySQL 8.4 协调存储")]
    G -->|"Lua 原子预留/结算\n+ 并发 Watchdog 续期"| R[("Redis 配额状态")]
    G -->|"按健康度与余量路由"| P1["DeepSeek / Key 1..n"]
    G -->|"背压水位 green/yellow/red"| S["调度层 AdmissionOpen"]
```

网关无状态，所有限流状态在 Redis，时间统一用 Redis `TIME`（消除多网关时钟漂移）；任务租约过期仍严格由 MySQL `NOW(6)` 判定（守住原 SPEC D2 单一时钟原则）。

## 请求协议

**1. 接入**：Worker 带内部 Bearer Token 调用网关，请求头携带 `task_id`、`seq`、`epoch`、`intent_id`、`priority`、`deadline`（Worker 仍须先在 MySQL 写唯一意图，再调网关）。

**2. 出站 Fencing（GD8）**：网关通过 `EpochVerifier` 接口执行主键点查 `SELECT epoch, state, expires_at > NOW(6) FROM tasks WHERE id = ?`；若 `state != 'leased'` 或 `epoch` 不匹配或租约已过期，直接返回 `409 Conflict`（`ErrOwnershipLost`），不扣配额、不发上游。

**3. 计量**：本地计数适配器计算输入 token（G-M0 实测修订：必须包含 `tools` JSON Schema 与 DeepSeek 工具模板固定开销 `+220` tokens，采用分字符加权估算避免 Coding Agent 场景低估 25%–97%）；输出 token 按 `(task_kind, model)` 历史 P75 预估（不按 `max_tokens` 死扣，G-M0 实测 `deepseek-flash` `max_output_tokens = 393,216`）。

**4. 四维原子预留与短排队**：按生效余量排序健康 Key，逐个执行 Redis Lua 脚本在 `{provider:model:quota_group}` 同一槽位原子完成 RPM + ITPM + OTPM + 并发预留。若全 Key 暂无余量：
- 若预计等待 ≤ 短排队上限（如 `3s`）且未超 `deadline`，进入网关有界优先级队列等待；
- 否则立即返回 `429` + 建议 `Retry-After` + 当前背压水位，由 Worker 侧维持租约心跳后退避重入（避免长连接绑死网关和跨副本优先级反转）。

**5. 在途 Watchdog 与结算**：
- 预留成功后启动并发租约 Watchdog（短 TTL 如 `15s`，每 `5s` 刷新 ZSET 分数），直到上游返回或连接结束；
- 按上游结果结算：

| 上游结果 | 配额处理 | 重试 |
| --- | --- | --- |
| `200 OK` | 按真实 `usage.prompt_tokens`（含 `prompt_cache_hit_tokens`）与 `completion_tokens` 结算差额，释放并发；单调校准响应头水位；记录上游追踪头（如 `X-Ds-Trace-Id`） | — |
| `429` / `503`（过载） | RPM 保留计数，token 退回，释放并发；该 `quota_group` 按 `Retry-After` 进入冷却，AIMD 下调 | 可换健康 `quota_group` 重试（`deadline` 内） |
| `401` / `402` / `403` | token 退回，释放并发；`401`/`403` 禁用该 `key_id`，**`402`（余额不足）禁用整个 `quota_group`** | `401`/`402`/`403` 不可在同组重试，可切至其他健康 `quota_group` |
| 建连失败（请求字节未发出） | 全部退回，释放并发 | 可重试 |
| 已发出后 EOF / 读超时 | 按预留值保守结算，释放并发，标记 `unknown` | **绝不重试**，返回 `UpstreamUnknown` 给 Worker 由意图对账处理 |

> 注：以上 DeepSeek 错误码、无 `x-ratelimit-*` 响应头及 `prompt_cache_hit_tokens` 口径已于 **G-M0** 实测确认，详见 [gm0-deepseek-calibration.md](gm0-deepseek-calibration.md)。

## 关键设计决策

权衡顺序沿用 SPEC.md：**正确性 > 可验证 > 运维简单 > 性能**。

### GD1 限流放在哪一层
- **选项**：Worker 内客户端库 + MySQL（现状）；每机 Sidecar；集中式无状态网关
- **暂定**：集中式无状态网关（隐藏厂商密钥、收口真实到达时间与在途并发；额外一跳 <1ms 相对秒级 LLM 推理可忽略）
- **推翻条件**：网关引入的 P99 延迟或可用性成为可测量瓶颈

### GD2 配额状态存在哪
- **选项**：MySQL 行锁（现状）；Redis + Lua；按 Key 分片到网关本地内存
- **暂定**：Redis + Lua（单实例/主从，Key 带 `{provider:model:key}` hash tag 兼容 Cluster），单 Key 全维度一次 Lua 脚本原子完成
- **推翻条件**：Redis RTT 或热 Key 成为实测瓶颈，再改为网关本地分片

### GD3 多维限流算法（G-M2 实测推翻并定型）
- **选项**：全维度标准小突发 GCRA（长上下文 40K token 活锁）；RPM GCRA + Token 债务 GCRA；RPM 严格 GCRA + Token 保守子分桶滑窗（20 分桶）+ 并发短租约 Watchdog
- **已定（GE1/GE5 实测推翻暂定方案）**：
  - **在途并发（DeepSeek 首要硬约束）**：Redis ZSET 租约（成员 `res_id`，分数到期时间），**短 TTL（默认 `15s`）+ 在途每 `5s` Watchdog 续期**（GE5 实测：长推理 0 误释放并发，真实 OS 子进程 `SIGKILL` 后 `234ms` 自动回收 `220ms` 租约，无 TTL 对照则永久泄漏）；
  - **RPM**：严格 **GCRA**（`cost=1, τ=0`，O(1) 空间，数学保证任意长度 `W` 滑窗 `≤ L`）；
  - **ITPM / OTPM**：**由暂定的债务 GCRA 改为保守子分桶滑窗（Redis Hash `20` 子分桶，O(1) 常数空间）**。推翻原因：GE1 实测证明，债务 GCRA 仅存单个标量 `TAT`，40K 长上下文紧随小请求到达时会使滑窗瞬时冲高至 `135,853 / 60,000`（+126%，触发 4 次上游 429，**Q2 FAIL**）；而 20 子分桶滑窗在同负载下峰值精准卡在 `59,643 / 60,000`、**0 次 429**、40K 大请求 3/3 全部完成、Q1/Q2/Q3/Q6 全 PASS，且结算退款仅需一次 `HINCRBY`。

### GD4 输出 token 怎么预占（G-M2 实测推翻并定型）
- **选项**：按 `max_tokens`（利用率暴跌）；固定估算；历史 P75 + 10%；历史 P90 + 10%
- **已定（GE7 实测由 P75 调高至 P90）**：按 `(task_kind, model)` 历史 **P90 + 10% 安全余量**预占，响应后按真实 `usage.completion_tokens` 结算差额。推翻原因：GE7 在典型双峰 Coding Agent 输出分布（70% 短工具调用 + 15% 中等编辑 + 15% 长 diff）+ 8 并发在途重叠下，**P75 + 10% 引发 18 次上游 OTPM 429（36.0% 429 率，超额 5.6%）**；切换至 **P90 + 10%** 后 OTPM 429 降至 **`0`（0.0%）**、超额降至 **`0.3%`**，同时利用率达 **`76.4%`**（为 `max_tokens` 对照 `40.6%` 的 **1.88 倍**）。

### GD5 生效限额与响应头乱序防护
- **选项**：静态配置；响应头直接覆盖；响应头单调校准 + AIMD
- **已定（G-M0 校准）**：`生效限额 = min(配置上限, 响应头校准上限, AIMD 当前值)`。G-M0 实测 **DeepSeek 不返回任何 `x-ratelimit-*` 响应头**，故对 DeepSeek 走静态配置 + AIMD（`429`/`503` 乘法降速 ×0.5、持续成功加法慢探）+ 可选 `Retry-After`；对 OpenAI/Anthropic 等提供标准限流头的厂商保留**同一 `reset_at` 周期内 `remaining` 单调向下校准（`min`）**，防止并发乱序回包覆盖新水位造成超发

### GD6 安全重试策略
- **已定（G-M0 校准）**：仅在可证明上游未处理（`429`、`503` 过载、建连失败）时由网关切换健康 `quota_group` 重试；`401`/`402`/`403` 绝不在同组重试；请求字节已发出但发生 EOF/超时一律不重试，返回 `UpstreamUnknown` 交由 Worker 的 `intents` 意图对账处理，守住 I3/Q5

### GD7 短排队、优先级与背压（G-M4 实测定型）
- **已定（GE6 实测闭环）**：网关内仅做**有界短排队（生产默认 `MaxQueueWait = 3s`、`MaxDepth = 256`）**吸收微突刺，超时立即返回 `429` + `Retry-After` + `X-Gateway-Backpressure`；优先级权重 `interactive (100) > ci (50) > batch (0)` + 线性等待老化（`AgingRate = 100/s`，即等待 `1s` 的 `batch` 追平新到 `interactive`，避免饿死）。通过 `GET /backpressure` 与响应头输出三档水位并接入 Worker `AdmissionOpen`：
  - `green`：默认全放行；
  - `yellow`（`WaitP95 ≥ 25% MaxQueueWait` 即 `750ms`，或拒绝率 `≥ 5%`，或队深 `≥ 8`）：调度层仅放行 `interactive` 领取新任务，暂停 `ci`/`batch`；
  - `red`（`WaitP95 ≥ 60% MaxQueueWait` 即 `1.8s`，或拒绝率 `≥ 20%`，或队深 `≥ 24`，或全部 `quota_group` 不可用）：调度层 `AdmissionOpen` 全面暂停领取新任务。

### GD8 网关出站 Fencing（已定）
- **选项**：(a) 轻量租约票据 `(task_id, epoch, expires_at)`；(b) 网关通过窄接口只读点查 MySQL `tasks` 主键
- **已定**：采用 **(b) 接口隔离的 MySQL 主键只读点查**（定义 `EpochVerifier` 接口，MySQL 实现封装在独立 adapter）。理由：严格守住 D2 单一时钟权威（消除 MySQL `NOW(6)` 与 Redis/网关时钟漂移漏洞），立即感知任务换主/取消/隔离，主键点查 ~0.2ms 相对秒级 LLM 调用开销可忽略；Worker 侧 `selfFenceHorizon` 保留作为第二道防线
- **演进路径**：若未来演进为多业务共享网关且引入独立 Coordinator 签票服务，可无缝替换 `EpochVerifier` 实现为 (a) + NTP 误差裕量

### GD9 Redis 故障降级（G-M5 实测验证定型）
- **已定（GE4 双副本实测验证）**：**fail-open 本地保守降级**——Redis 不可达时各网关实例自动切至内存本地 4D 限流器（`LocalQuotaStore`），配额取 `生效限额 / 已知实例数 × 0.8`，响应头带 `X-Gateway-Quota-Degraded: true` 并告警，同时将 `go-redis` 客户端设 `MaxRetries = -1` 避免隐式退避阻塞故障切换；Redis 恢复后进入 1 个窗口的 `0.8×` 恢复保护期平滑吸收丢失的近期预留。GE4 实测双副本在黑洞+全断期间持续 200 OK（0 次 503，fail-closed 对照 56 次 503 全中断），全程 Q1/Q2/Q3/Q6 全 PASS
- **推翻条件**：若上游对偶发超额存在封号级严惩，可通过 `FailClosed=true` / `GATEWAY_FAIL_CLOSED=true` 按 Provider 切为 fail-closed

### GD10 Key 管理与健康状态机（G-M0 修订）
- **已定**：密钥由环境变量/受控配置文件加载至网关进程（Worker 零密钥）。引入 **`quota_group`（默认 `account_id`，独立账号时退化为 `key_id`）**：因 G-M0 确认 DeepSeek 并发配额按账号级共享，同账号多 Key 共享同一 `{provider:model:quota_group}` 配额桶与冷却状态，避免误判容量翻倍。状态机分两层：
  - **Key 级**：`healthy` → `disabled`（`401`/`403` 吊销，需人工恢复）；
  - **QuotaGroup 级**：`healthy` → `cooling`（`429`/`503`，按 `Retry-After` 自动恢复）→ `healthy`；**`402`（余额不足）**直接进入 `disabled`（需充值后人工恢复）。
  - 响应中透传并记录上游追踪头（如 `X-Ds-Trace-Id`）。

## 验证方案

复用现有 `internal/dist/verify` 方法论：先建验证设施、对照开关复现故障、修复版证伪。

**设施扩展**：
- 多维 Mock LLM：支持多 Key、RPM/ITPM/OTPM/并发四维限流、运行中动态降额、自定义限流响应头、长耗时推理（测试并发 Watchdog）、发包后 EOF
- Redis 故障注入：通过现有 `verify.TCPFaultProxy` 对 Redis 注入断连/单向断/黑洞，或停止本地 Redis
- 离线检查器新增：按 Key 的 Q1–Q3、出站 fencing Q4、非盲目重试 Q5、预留守恒 Q6、短排队 L1 与不饿死 L2

**实验**：

| 实验 | 注入方式 | 检查 | 对照版本（预期失败） |
| --- | --- | --- | --- |
| GE1 多维风暴与大上下文 | 混合 40K 长上下文与短请求并发 | Q1–Q3、大请求不被饿死、利用率 | 只限 RPM（TPM 429）；或小 `τ` 标准 GCRA（大请求活锁） |
| GE2 厂商降额与乱序头 | 运行中下调 TPM 50% + 乱序响应头回包 | 429 收敛时间、不因旧头回滚超发 | 静态配置（持续 429）；无单调校准（乱序超发） |
| GE3 Key 故障转移 | 1 个 Key 401 吊销 / 持续 429 | 吞吐保持、自动切健康 Key | 单 Key 绑定（全集群停摆） |
| GE4 Redis 故障 | 经 TCP 代理黑洞/断连 Redis | fail-open 不中断、超额有界、恢复平滑 | fail-closed（全平台拒绝） |
| GE5 网关崩溃与长推理 | 长推理（超过短 TTL）+ `kill -9` 网关 | 长推理不误释放并发、崩溃后短 TTL 内回收（Q3/Q6） | 无 Watchdog 短 TTL（误释放超并发）或无 TTL（永久泄漏） |
| GE6 优先级、老化与背压 | `batch` 压满配额时插入 `interactive` | `interactive` 低延迟、`batch` 不饿死、`AdmissionOpen` 生效 | FIFO 无背压 |
| GE7 OTPM 预占对比 | 同负载对比 `max_tokens` / 固定 / P75 预占 | 利用率与 OTPM 超额幅度 | 按 `max_tokens` 预占（利用率暴跌） |
| GE8 出站 Fencing | 接管后僵尸 Worker 向网关发旧 `epoch` 请求 | Q4（网关拦截返回 409、0 到达上游） | 关闭 `EpochVerifier`（穿透上游） |
| GE9 结果未知不盲目重发 | 请求发出后上游断连 EOF | Q5（网关返回 `UpstreamUnknown` 不重试）、Q6 | 网关对 EOF 自动重试（重复计费） |

**指标**：四维利用率、429 比例、网关附加延迟 P99、排队等待 P50/P99、OTPM 超额幅度、预留泄漏数、Key 切流耗时。

## 里程碑

1. **G-M0 实测 DeepSeek API 行为**
   - 经用户显式授权后，用少量真实调用（控制极低费用）探测 DeepSeek API 的实际限流响应头、429 语义与计数口径、以及本地估算与真实 `usage` 偏差
   - 完成标准：一份 DeepSeek 实测行为记录，确认或修订 GD3/GD4/GD5/GD6 假设
2. **G-M1 验证设施扩展**
   - 完成标准：多维 Mock LLM、Q1–Q6/L1–L2 检查器可用；人工坏日志 100% 检出
3. **G-M2 单 Key 网关、债务 GCRA 与并发 Watchdog**
   - 完成标准：GE1、GE5（长推理 + 崩溃回收）、GE7 通过
4. **G-M3 Key 池、单调响应头校准、AIMD 与安全重试**
   - 完成标准：GE2、GE3、GE9 通过
5. **G-M4 短排队、优先级老化与背压联动**
   - 完成标准：GE6 通过，背压接入 Worker `AdmissionOpen`
6. **G-M5 Redis 降级与出站 Fencing**
   - 完成标准：GE4、GE8 通过
7. **G-M6 混沌长跑与 DeepSeek 真实抽查**
   - 完成标准：网关 + 多 Worker + MySQL + Redis 组合混沌零安全性违反；少量真实 DeepSeek 调用抽查结果与 Mock 一致，工程日志提炼最有价值的意外

## 风险与开放问题

**风险**：
- 范围膨胀成通用企业 API 网关（非目标清单严格挡住 Vault/mTLS/DRR/Streaming）
- DeepSeek 官方限流策略可能无显式剩余配额响应头（G-M0 实测确认，若无则完全依靠 AIMD + `Retry-After`）
- 单机部署 Redis 与多网关副本的网络/时钟边界，实验结论须如实注明

**开放问题**：
- [x] DeepSeek API 实际返回哪些限流头、429 语义及本地 token 计数误差？已于 **G-M0** 实测闭环，见 [gm0-deepseek-calibration.md](gm0-deepseek-calibration.md)（无 `x-ratelimit-*` 头、账号级在途并发主限流、`402` 余额不足、`tools` 模板固定 `+220` tokens）
- [x] ITPM/OTPM 债务 GCRA vs 秒级分桶滑窗的实际利用率与突发表现？已于 **G-M2 / GE1** 实测闭环：推翻债务 GCRA（滑窗冲高至 `L+40K` 致 Q2 FAIL），定型为 **20 子分桶保守滑窗**（峰值 `59,643/60,000`、0 429、Q1/Q2/Q3/Q6 全 PASS）
- [x] OTPM 预占最优分位（P75 vs P90）？已于 **G-M2 / GE7** 实测闭环：双峰 Coding 负载下 P75 引发 36.0% OTPM 429，定型为 **P90 + 10%**（0% 429、0.3% 超额、76.4% 利用率）
- [x] 背压三档水位（`green`/`yellow`/`red`）与短排队上限的具体阈值？已于 **G-M4 / GE6** 实测定型：`MaxQueueWait=3s`、`AgingRate=100/s`、`yellow`=`WaitP95≥25%(750ms) / 拒绝率≥5% / 队深≥8`、`red`=`WaitP95≥60%(1.8s) / 拒绝率≥20% / 队深≥24` 或全组不可用
