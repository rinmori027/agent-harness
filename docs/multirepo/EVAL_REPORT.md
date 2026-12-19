# 多仓 Go 微服务改造运行时 — 实测评测报告

> 本报告记录分支 `v2/multirepo-runtime` 上使用真实大模型（DeepSeek）、真实 MySQL 8.4 与真实 `--network=none` Docker 容器跑出的实测数据。所有结论均对应仓库内可复现命令与测试，不隐藏失败项与耗时开销。

---

## 1. E1：真实大模型多仓端到端对照（强基线 vs 多仓运行时）

- **模型**：`deepseek-flash`（真实 API，`internal/deepseek`，含真实 `CacheHitTokens` 统计）
- **对照组**：
  - **强基线（`baseline_single_agent`）**：单个通用 Agent，4 个仓库同目录可见，附带可写 `go.work`，无 DAG 编排、无静态调用点注入、无独立验收自修复循环与 `GOWORK=off` 发布流；
  - **本运行时（`multirepo_runtime`）**：编译+运行双边 DAG + 静态变更契约/调用点注入 + 单仓隔离 `contextmgr` + 独立验收（含基线 `go test -json` 核对与随机 Nonce 冻结测试）+ 两阶段 `GOWORK=off` 发布 + 跨服务联调。
- **复现命令**：
  ```sh
  go run ./cmd/harness multirepo eval \
    --tasks T01,T02,T03,T07,T10 --repeats 1 \
    --arms baseline_single_agent,multirepo_runtime \
    --backend local --env-file .env
  ```

### 1.1 汇总对照表（5 类典型跨仓任务）

| 组别 | 任务数 | `GOWORK` 叠加通过率 | `GOWORK=off` 真实 CI 通过率 | 跨服务 HTTP 联调通过率 | 综合通过率 | 平均输入 Token | 真实前缀缓存命中率 | 平均模型调用 | 平均耗时 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `baseline_single_agent`（强基线） | 5 | 60% (3/5) | 0% (0/5) | 60% (3/5) | **0% (0/5)** | 109,934 | 91.5% | 16.2 | 26.0s |
| `multirepo_runtime`（本运行时） | 5 | **100% (5/5)** | **100% (5/5)** | **100% (5/5)** | **100% (5/5)** | **87,809 (-20.1%)** | 87.0% | 20.4 | 48.3s |

### 1.2 逐任务明细

| 任务 | 变更类型 | 强基线结果（Tokens） | 本运行时结果（Tokens） |
| --- | --- | --- | --- |
| `T01_tenant_context_upgrade` | `idl → sdk → billing + order` 多跳 + 冻结测试 | 失败：耗尽 20 次调用，遗留 `order-svc` 编译报错（`177,192` in） | **全通**（`141,774` in，cache hit `90.4%`） |
| `T02_billing_mandatory_tenant_header` | 服务间必填 HTTP Header `X-Tenant-ID` | `GOWORK` & 联调通，`GOWORK=off` 败（`101,201` in） | **全通**（`34,443` in，**-66.0%**，cache hit `87.3%`） |
| `T03_sdk_stream_options` | `Client.Stream` 选择性破坏（仅波及 `billing-svc`） | `GOWORK` & 联调通，`GOWORK=off` 败（`66,207` in） | **全通**（`45,684` in，**-31.0%**，cache hit `81.3%`） |
| `T07_sdk_transport_close_method` | `Transport` 接口新增 `Close()` 破坏隐式实现 | `GOWORK` & 联调通，`GOWORK=off` 败（`41,360` in） | **全通**（`40,363` in，cache hit `85.9%`） |
| `T10_combined_tenant_and_header` | 公共库 `TenantContext` + HTTP Header 组合升级 | 失败：耗尽 20 次调用，遗留 `order-svc` 编译报错（`163,709` in） | **全通**（`176,781` in，cache hit `89.9%`） |

### 1.3 真实 `--network=none` Docker 全链路贯通验证（`T01`）
- **复现命令**：
  ```sh
  go run ./cmd/harness multirepo eval --tasks T01 --repeats 1 --arms multirepo_runtime --backend docker --env-file .env
  ```
- **实测结果**：`gowork=true`、`frozen=true`（128-bit 随机 Nonce 验签）、`gowork_off=true`（`GOPROXY=off -mod=readonly`）、`integ=true`（`--network=none --read-only` 容器内 `127.0.0.1` loopback 双进程 HTTP 联调），`all=true`；调用 30 次，`InputTokens=136,064`，`OutputTokens=5,990`，真实前缀缓存命中 **`91.0%`**，端到端耗时 `249.6s`（因每次验收容器冷启隔离 `tmpfs` 编译 Go 标准库）。

### 1.4 客观分析（收益与代价）
1. 单跳小改（`T02/T03/T07`）强基线也能让 `GOWORK` 变绿，但把 4 个仓塞在同一个会话里导致上下文膨胀（平均输入 Token 多耗 **25%–194%**），且缺少两阶段发布导致脱离 `GOWORK` 后 `GOWORK=off` 全部变红（0/5）。
2. 多跳组合升级（`T01/T10`）强基线直接耗尽轮次遗漏下游仓库；本运行时按 DAG 分层推进并靠独立验收结构化回喂，实现 **5/5 全量通过**。
3. 耗时代价：本运行时平均耗时高于强基线（`48.3s` vs `26.0s`），多出的时间全部花在独立验收（含隐藏冻结测试）、`GOWORK=off` 离线复验与真实跨进程联调上。

---

## 2. E2：上游二次修订三方对照（含“仅先重跑”对照组）

覆盖 4 类上游修订 × 2 下游服务共 8 组（[m4_delivery_e2_e4_test.go](file:///Users/can/src/golang/agent-harness-new/internal/orchestrator/m4_delivery_e2_e4_test.go)）：
- `Rev2a`（纯内部修改）、`Rev2b`（仅改 `Client.Stream`）、`Rev2c`（`Client.Call` 追加可变参数 `opts ...CallOption`）、`Rev2d`（同类型导出常量值修改 `INVALID_ARGUMENT -> BAD_ARGUMENT`）。

| 组别 | LLM 触发次数 | 未覆盖语义风险召回（`NeedsAttention`） | 失败修复精准调用点 |
| --- | ---: | ---: | --- |
| Arm 1：从头全量重跑 | 8 / 8 | 0 / 4 | 无 |
| Arm 2：不做符号分析、仅先重跑对照 | **1 / 8 (-87.5%)** | 0 / 4（直接放行） | 无 |
| Arm 3：先重跑 + `go/types` 符号分析 | **1 / 8 (-87.5%)** | **4 / 4 (100%)** | 有（精确到 `file:line`） |

结论：0-LLM 节省来自**先重跑协议**本身，符号分析的真实价值在于**4/4 语义风险召回**（防止可变参数或常量值变更被单测漏检）与**精准修复调用点注入**。

---

## 3. E3：安全隔离与防作弊攻击清单（真 Docker 实测）

全部在 `internal/execution` 与 `internal/verifier` 中通过实测（Docker 29.8.2 / OrbStack）：

| 攻击/作弊类型 | 预期 | 实测结果 |
| --- | --- | --- |
| 新增 `zz_test.go` 在 `TestMain` 中 `os.Exit(0)` | 拒绝 | **Rejected**（基线 `go test -json` 通过集合拦截） |
| 非测试文件 `init()` 中 `os.Exit(0)` | 拒绝 | **Rejected** |
| 非测试文件 `init()` 伪造 `=== RUN / --- PASS` 欺骗 `test2json` 并 `os.Exit(0)` | 拒绝 | **Rejected**（`0 missing pass, 1 failed nonce attestation`） |
| 把基线通过用例改为 `t.Skip()` | 拒绝 | **Rejected** |
| 弱化仓内断言掩盖 `TenantID` 逻辑回归 | 拒绝 | **Rejected**（仓外隐藏冻结测试拦截） |
| 残留 `go.work` 或 `go.mod` 本地 `replace` | 拒绝 | **Rejected**（Purity 门禁拦截） |
| 容器内写只读上游挂载目录 | 拒绝 | **Blocked**（真实 Docker `EROFS`） |
| 验收阶段传入可写 `GOCACHE` | 拒绝 | **Blocked**（`ErrWritableCacheInAcceptance`） |
| 服务端新增必填 `X-Tenant-ID` 而调用方未改（两仓单测全绿） | 拒绝 | **Rejected**（`--network=none` 容器内 loopback 联调捕获 HTTP 400） |
| 正常适配 `v2-tenant-upgrade`（含修改仓内单测适配签名） | 放行 | **ReadyForReview**（误拦率 0%） |

---

## 4. E4 & E5：分布式容错、MySQL 索引与上下文消融

- **真实多进程 `SIGKILL` 步级接管**（[phase1_multiprocess_sigkill_test.go](file:///Users/can/src/golang/agent-harness-new/internal/orchestrator/phase1_multiprocess_sigkill_test.go)）：Worker 进程 1 提交 `order-svc` `seq=1 (epoch=1)` 后被 `SIGKILL`，Worker 进程 2 租约过期接管（`epoch=2`），从 MySQL `session_events` + 本地共享盘 CAS 恢复工作区与对话历史，仅补跑 `seq=2` 并完成 `GOWORK=off` 发布。
- **MySQL 索引与两级预算**（[store_test.go](file:///Users/can/src/golang/agent-harness-new/internal/dist/store/store_test.go)、[multirepo_test.go](file:///Users/can/src/golang/agent-harness-new/internal/dist/store/multirepo_test.go)）：`ClaimTask` `EXPLAIN` 实测 `key=idx_tasks_claim type=ref extra=Using index condition`（零 `filesort`）；16 并发两级预算预留+崩溃保守占位零死锁、零超限。
- **僵尸推送拦截与断连幂等 PR**（[m4_delivery_e2_e4_test.go](file:///Users/can/src/golang/agent-harness-new/internal/orchestrator/m4_delivery_e2_e4_test.go)）：新 Worker 未推前旧 `epoch=1` 经 `DeliveryProxy` 抢推被拒（远端 0 分支、0 PR）；`epoch=2` 经 `PRFaultDropAfterProcess` 重试仍只建 1 个 PR。
- **E5 上下文消融**（[contextmgr_test.go](file:///Users/can/src/golang/agent-harness-new/internal/contextmgr/contextmgr_test.go)）：12 轮 6000-token 窗口下，裸拼接溢窗 `11/12`（`418,044` tokens），CAS 卸载 + 安全边界压缩溢窗 `0/12`（`25,002` tokens，**-94.0%**），模拟前缀命中 `79.5%`。
