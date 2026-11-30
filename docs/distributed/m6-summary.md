# M6 总结：分布式任务执行全里程碑指标与 Top 3 工程意外

> 对应规格：[SPEC.md](SPEC.md) | 工程日志：[engineering-log.md](engineering-log.md) | M0 协议分析：[m0-commit-protocol.md](m0-commit-protocol.md)
> 实验环境边界：Apple M2 Pro (macOS 26.6.2, APFS)、Go `1.26.5`、单机多进程 + `(task_id, epoch)` 独立工作区 + 本地 MySQL `8.4.11`（默认 `REPEATABLE-READ`、`clientFoundRows=true`、`time_zone='+00:00'`、`timeout/readTimeout/writeTimeout`）+ Docker `29.8.2`（Toxiproxy `2.11.0` 交叉验证）。所有实验结论均受单机本地回环与时钟偏移模拟边界约束，不宣称跨机房真实网络等价性。

---

## 一、M0–M6 / E1–E7 全景验收表

| 里程碑 / 实验 | 验证目标 | 对照版本（预期失败，已复现） | 修复版本（实测结果） | 关联 Commit |
| --- | --- | --- | --- | --- |
| **M0** 全写入点崩溃矩阵 | 吃透单进程 Step 恢复 | `W1/W11/W15b/W16` 安全拒恢；揭露旧 `F4` 断言假绿 | 新增 `10/10` + 原有 `7/7` `SIGKILL` `-race` 全 PASS | `93e69cf` |
| **M1** 验证设施 | Mock LLM/PR、TCP 代理、I1–I6 | 15/15 人工构造坏日志 100% 检出（0 漏报） | 429 边界 0 误报；Mock LLM/PR/TCP 代理（含单向断开）全 PASS | `0c8e5c9` |
| **M2 + E1 对照** | 队列、租约、心跳 | 关闭 fencing + 唯一约束：真实 `SIGSTOP`/`SIGCONT` 复现 `seq=2` 双写、`seq=3` 链分叉（I1 FAIL）；`clientFoundRows=false` 误报 `ErrOwnershipLost` | 3 进程跑 6 任务（18 Steps）I1/I2/I5 PASS；`RR` 并发领取 `4.19ms` vs `RC` `1.37ms` | `a2a10e7` |
| **M3 + E1/E2/E3** | fencing 与 D5 对账 | `WriteLogBeforeSnapshot` 复现 I2 FAIL；`ReadTimeout=0` 黑洞挂起 >600ms；`naive_single_query` 延迟可见下重复出 2 PR（I3 FAIL） | E1 接管 `1.026s` + GC 回收僵尸孤儿；E2 Go TCP 全断（`809ms`）/单向断（`774ms`）+ Toxiproxy（`863ms`）均 0 死锁通过；E3 LLM 仅崩溃窗口 +1 次（已完成意图 0 重复），Mock PR 幂等/等可见性均 1 PR（I1–I6 PASS） | `ff87be2` |
| **M4 + E4** | D6 全局配额、429、熔断 | 20 worker 独立重试 429 触发亚稳态活锁（3s 仅完成 6/20、82 次 429、`max_rpm=38/20` → I4 FAIL） | 集中式滑窗桶：**利用率 85.6%、0 浪费、0 死锁、`max_rpm=20/20`**；批量租借 `B=2/5/10` 降 DB 事务 48%–81% 但浪费 2→8→18 枚；熔断阻断新任务准入并自动恢复 | `64379cb` |
| **M5 + E5/E6/D7** | D4 心跳、D7 调度、D8 毒任务 | D4(a) 主循环卡死成僵尸（I6 FAIL）；D4(b) 长工具误接管；E6 无隔离毒任务反弹 6 次崩溃（I5 FAIL）；纯 EDF 远期任务饿死排 `13/13` | D4(c) 长工具 0 误接管、卡死 `578ms` 接管；±10s 时钟漂移 0 误接管；E6 毒任务第 3 次 `owner_lost` 转 `quarantined`（正常失败 `owner_lost=0`）；EDF+老化升至 `9/13`（等待 −32.1%） | `541465a` |
| **M6 + E7 混沌长跑** | 随机故障组合长跑 | 60s 压测暴露 UTC+8 8 小时偏移与分区心跳未自熔断 278ms 僵尸调用 | 修复后 60s 实测（502 任务、1,327 Step、1,540 次 LLM、413 PR、490 次故障）：**I1–I5 全 PASS（0 安全性违反、0 丢任务、0 死锁、0 重复 PR）** | `465c977` |

---

## 二、E7 60 秒高密混沌长跑实测指标汇总（commit `465c977`）

- **复现命令**（支持任意 `--duration`，例如本地过夜长跑 `--duration=2h`）：
  ```sh
  go run ./cmd/distchaos --duration=60s --drain=30s --workers=8 --rpm=30 --rpm-window=1s --ttl=600ms --fault-interval=300ms --seed=20261130
  ```
- **核心指标**：

| 指标 | 60s 实测值（`seed=20261130`） | 10s `-race` 自动化回归（`TestM6_E7_ChaosEndurance`） |
| --- | ---: | ---: |
| 环境与隔离级别 | 8 workers, `TTL=600ms`, `RPM=30/1s`, MySQL 8.4 `REPEATABLE-READ` | 同左（含 `-race` 数据竞态检测） |
| 总耗时（活跃 + 排空） | `60.0s + 2.11s = 62.14s` | `10.03s + 1.91s = 11.94s` |
| 任务终态分布（I5） | **502 / 502 终态**（403 成功 / 44 正常失败 / 55 隔离） | **95 / 95 终态**（81 成功 / 5 正常失败 / 9 隔离） |
| 已提交 Step / 接管后重做 Step | `1,327` / `351` | `258` / `64` |
| 注入故障总数 | **490 次**（429:75, LLM 丢响应:59, PR 崩前/丢响应隐身:124, TCP 全断/单向断/延迟:154, worker 崩:41, 毒任务:37） | **99 次**（同上 9 类全覆盖） |
| 安全性不变量 I1 / I2 / I3 / I4 | **全 PASS（0 违反）** | **全 PASS（0 违反）** |
| 峰值滑窗 RPM / 配额利用率 | **`30 / 30`** / **`75.1%`** | **`30 / 30`** / **`76.4%`** |
| LLM 总调用 / 崩溃窗口重复调用 | `1,540` / `120`（同 epoch 严格 `<=1`，完成后严格 `0`） | `293` / `16` |
| Mock PR 创建总数 / 重复 PR | `413` / **`0`**（经 124 次 PR 故障与 120ms 延迟可见） | `82` / **`0`** |
| 接管延迟 P50 / P99 / Max（`count`） | **`631ms` / `3.263s` / `4.315s`**（354 次；P99 受 429 全局暂停与 8 worker 满载影响） | **`681ms` / `1.451s` / `1.451s`**（64 次） |
| 任务最长等待时间 | `3.799s` | `2.082s` |
| MySQL 死锁 / 锁等待超时 / fencing 拦截 | **`0` / `0` / `10`** | **`0` / `0` / `3`** |

---

## 三、从工程日志挑出的 3 个最有价值的意外

以下 3 条全部是在真实实验与混沌压测中撞出来的（非理论臆测），每条都有完整的“现象 → 误判 → 实证 → 根因 → 修复”闭环：

### 意外 #1：MySQL 8.4 `REPEATABLE-READ` 下无关任务的 `supremum` 间隙锁死锁（M4，`64379cb`）

- **现象**：20 并发 worker 首次跑 E4 时，完全不相干的任务（`t10` 与 `t05`）在意图写入时连续爆出 **9 次 `Error 1213 (40001)` 死锁**。
- **最初误判**：以为是 `ClaimTask` 的 `OR` 查询触发了间隙锁冲突。
- **怎么验证**：直接查 `SHOW ENGINE INNODB STATUS\G` 的 `LATEST DETECTED DEADLOCK`，看到死锁根本不在 `tasks` 表，而是 `intents` 表的唯一索引 `uq_intent_task_seq_kind` 上两个事务**同时持有 `supremum` 的 X 间隙锁，又同时等待 `supremum` 的 `insert intention` 锁**。
- **根因与修复**：`SELECT ... FOR UPDATE` 查不存在的行在 `RR` 下会给索引末尾 `supremum` 加**相互兼容的间隙锁**，随后 `INSERT` 申请的插入意向锁与他人的间隙锁互斥，必然互锁。将 [intents.go](../../internal/dist/store/intents.go#L72-L108) 改为 **`INSERT IGNORE` 优先**（仅在行已存在时对唯一记录加记录锁）后，**不改隔离级别（继续保持 `REPEATABLE-READ`）死锁直接归零（`9 → 0`）**，在后续 60s 502 任务混沌长跑中依然保持 **0 死锁**。

### 意外 #2：60 秒混沌长跑揪出“网络分区心跳未自熔断 → 278ms 迟到僵尸 LLM 调用”（M6，`465c977`）

- **现象**：10s 混沌测试全绿通过，延长到 60s（1,597 次 LLM 请求）后，I3 精准抓到 **1 条异常请求 `llm-920`**：在 `epoch=2` 已经完成意图 `int:chaos-t0299:1:llm_call` **278ms 之后**，`epoch=1` 仍发出了 LLM HTTP 请求。
- **最初误判**：怀疑 `AcquireOrReuseIntent` 或 fencing 校验漏判。
- **怎么验证**：对照日志时间戳还原时间线：`epoch=1` 拿到意图后阻塞在 `quota.Acquire()`，期间它的 MySQL TCP 代理被切断，心跳协程调用 `RenewLease` 不断返回网络 `i/o timeout`（**不是 `ErrOwnershipLost`**），因此**从未取消 `taskCtx`**！超过 `LeaseTTL` 后 `epoch=2` 接管并完成意图；278ms 后 `epoch=1` 从配额等待醒来，带着已失效的 `epoch=1` 直接发出了外部 LLM 请求。
- **根因与修复**：只依赖存储层返回 `ErrOwnershipLost` 在网络分区下不够——当 worker 失联超过一个 `LeaseTTL` 时必须主动自裁。在 [worker.go](../../internal/dist/worker/worker.go#L231-L266) 心跳协程引入基于单调时钟的 `lastRenewOK` 与 `selfFenceHorizon = LeaseTTL - RenewInterval/2`，失联触线立即 `cancelTask()`，并在 [effects.go](../../internal/dist/worker/effects.go#L134-L137) 配额返回后复检 `ctx.Err()`。修复后重跑 60s（1,540 次 LLM 请求），**意图完成后越权调用降至 0**。

### 意外 #3：E4 对照组 429 独立重试触发“亚稳态活锁”（M4，`64379cb`）& MySQL `time_zone` 隐性 8 小时漂移（M6，`465c977`）

- **意外 3A（亚稳态活锁）**：原本以为 E4 无配额对照组只是“超额但慢点跑完”，实际运行 30s 直接无法收敛。验证发现按到达计数的滑窗限流会把 429 拒收请求也计入窗口；20 worker 每 15ms 独立重试将滑窗永久钉在 `>= 20` 以上，3s 打出 **82 次 429、`max_rpm=38/20`、有效吞吐崩塌（仅完成 6/20）**。引入 429 全局暂停 `paused_until` + 指数退避抖动后，4 个修复臂均只收到 2 次注入 429（0 次额外风暴）并 100% 收敛。
- **意外 3B（附注：60s 混沌顺手挖出的生产深坑）**：Go DSN 配了 `Loc=UTC` 但未在 MySQL 会话设 `time_zone='+00:00'`，在 UTC+8 宿主上 `NOW(6)` 与 Go `time.Now().UTC()` 存在整整 **8 小时偏差**，直到 60s 混沌中 `I6` 报出 `-7h59m59s` 负接管延迟才彻底暴露。在 [schema.go](../../internal/dist/store/schema.go#L121-L125) 强制注入 `time_zone='+00:00'` 并增加 `±2s` 单测门禁后根治。
