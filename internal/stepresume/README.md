# Step session

本包把生产 `agent.Loop` 的 continuation 与工作区快照、最新预算账本、配置版本和执行资源检查绑定。它提供 `Start` / `Resume` Go API；命令入口为独立的 [`harness step`](../../docs/command.md#step-生成与恢复)，宿主绑定模型能力、二进制、输入和 Docker 归属。旧单任务/Campaign 与 [recovery](../recovery/README.md) 的整 Run 重跑协议保持独立。

## 宿主职责与执行

`Config` 由可信宿主组装：相互隔离的 session/workspace 目录、生产 Loop、核实后的原始预算 Profile、累计预算、原绝对期限、每种工具的副作用分类，以及当前资源静止检查器。`BindingSHA256` 必须覆盖输入、源码/配置版本、只读材料与实际后端和工具配置；工具 wire schema、Loop 上限和策略另行保存并核验。凭证和付费授权不保存在检查点里。

`Start(ctx, config, initial)` 独占创建目录和 writer 锁，从初始消息运行；`Resume(ctx, config)` 持原锁，核对相同身份与新鲜资源证据，再恢复最新提交位置。宿主须保证工作区没有其他写者；session 锁不协调另一个独立 session 或用户编辑器。文件系统须支持本机 flock、原子 rename/link 和文件/目录 fsync。

模型/工具 intent 先提交，返回结果在下一操作前提交。检查点保存完整消息、待执行工具批次、位置、累计尝试数、工作区与预算锚点。工具批次可以从中间继续，已提交工具不重复执行。每代生成独立 trace，包含的 agent 循环可通过 `RecordingFromTrace` / `ReplayRecording` 离线回放。

## 提交与代次

- `session.json`：固定身份，包括规范路径、配置摘要、模型和原绝对期限。
- `checkpoints/<SHA256>.json`：不可变完整检查点，串联前一摘要；包含有界完整工作区文件树。
- `head.json`：唯一已提交位置，原子替换并同步。临时文件或未被 head 链引用的完整孤立文件不授权续跑。
- `generations/NNNNNN/activation.json`：激活前收据，绑定来源检查点、前代最新账本摘要、恢复 seed、资源证据和重试依据。
- 每代 `budget/budget.json`、`started.json`、`trace.jsonl`、`result.json`：分别记录累计账本、启动、调用轨迹和结构化终态。

恢复从最新一代的磁盘账本继承，逐代核验来源与 seed，不用较旧 step 锚点覆盖账本。已结算调用保持原状；在途预留转为未知占用。新模型请求使用新 Run / call 身份，并消耗新的调用和 token 额度。遗失的尝试仍消耗 Loop 上限，恢复不延长原 deadline。

有完整 `result.json` 的返回是终态，包括模型/工具返回错误、预算耗尽和取消；普通 `Resume` 核验并返回该历史结果，不激活模型或账本。终态重入仍在原锁内检查当前执行资源；宿主的显式清理请求可以通过该检查器处理并保留审计。默认只有没有终态收据的真实进程中断才进入恢复；发布不完整且无法证明来源时停止，不退回旧代重新执行。

## 已返回传输失败的显式恢复

`RetryModelFailure(ctx, config)` 是可信宿主显式选择的新付费尝试，CLI为 `--resume --retry-model-error`。只接受新版检查点中的唯一 `model_transport` 类型、failed终态、末次没有回复/usage且无待执行工具的失败。DeepSeek客户端仅在Complete的HTTP传输/读body失败且ctx仍有效时标记，不自动重发。鉴权/HTTP状态、完整但无效的JSON、预算或trace本地故障、取消/截止、工具错误、正常完成及历史未分类错误都不能据错误文本重开。

入口持原writer锁，核对身份/原失败receipt与checkpoint及最新账本、工作区和当前资源。按原恢复机制生成新ledger/run/call，末次失败仍消耗累计attempt；已结算不重复结算，旧unknown保留，重新请求另占新额度，原deadline不延长。新activation以 `retry_returned_model_transport` 和 `source_result_sha256` 绑定旧失败，原receipt/trace/账本不改写；终态source不能降级成普通中断恢复来绕过绑定。再次EOF可以再次显式申请，但始终受原累计上限约束。

截止上下文同时观察原绝对UTC与初始化时剩余elapsed时间，覆盖Start输入捕获/资源初始化及agent执行；模型预算包装也执行该边界。墙钟前跳或平台睡眠后，在下一次Err检查或进程重新获调度后的100ms观察周期触发截止；后跳不延长已创建计时器。保留取消原因及trace值。无法在宿主暂停期间执行取消，也不能中断不响应ctx的宿主IO；截止后的必要持久化/精确清理不等于新的生成准入。过期终态的资源检查有独立30秒控制窗口，不能激活新生成。

## 工具副作用与限制

只读工具中断需工作区完全匹配；工作区写入中断需资源静止，并恢复到执行前快照后再尝试。未知工具由 Loop 直接拒绝，不调用执行器。外部副作用缺少宿主幂等证明时禁止自动重试；提供 `RetryExternal` 时，宿主执行器必须实际执行对应幂等约束，字符串本身不能证明外部系统的 exactly-once。

正常提交边界的工作区漂移会拒绝，不能自动覆盖用户修改。快照上限为 20,000 项、128 MiB 文件内容，保存字节、空目录和权限；不保存 ownership、时间戳、ACL 或 xattr，拒绝链接和特殊文件。完整快照与逐步 fsync 的开销须纳入实验。

工作区恢复保留同父 `.<workspace>-backup-*/original` 原始树，调用方后续明确管理；不自动删除。两次 rename 之间崩溃可能使原路径缺失，本版本拒绝自动处理该状态并保留备份/staging，不能宣称跨 rename 事务原子。首个有效检查点前失败或激活尚未完整发布的代次，也可能只能审查材料、不能自动重入。

## 验证

```sh
go test ./internal/agent ./internal/budget ./internal/stepresume
go test -race ./internal/stepresume
```

session 测试使用生产 Loop、budget.Model、repotools，以及真实子进程强杀；模型回复和 token 是可控测试数据，不访问付费模型。开发测试覆盖在途请求、已结算但未提交回复、执行中工具、检查点写入和批次中间，另覆盖恢复再次中断、漂移/资源/外部副作用拒绝及预算停止。它们不代替 P2 正式冻结的六类故障及三臂收益对照。
