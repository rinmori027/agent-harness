# P3 后 EOF 恢复交叉审查

审查者 `/root/postp3_resources`。本次只读生产代码和已有测试；仅在本独占新目录写合成探针、运行证据及本报告。未修改生产/测试文件、原 P3 材料或运行候选，无付费 API；真实 HTTP 测试只访问 localhost。

## 审查范围与结论

核对 agent.ResolveModelFailure、DeepSeek transportFailure、budget.Model 包装及持久化、stepresume.Resume/RetryModelFailure/代次验证、CLI 新开关和相关测试。发现并实测一项准入缺口，反馈主流程后，已在新独占目录证实修复有效。当前该已确认阻断已解除；未发现另一个可复现的预算/追踪错误绕过。另一评审的 activation 降级问题由其负责，本报告不代替其终验，也不是整个 Goal 的完成验收。

## 已证实缺陷及修复复核

初版持久化 `Failure.Kinds` 只认识 model_transport 等少数类别，不记录 budget.ErrPersistence/ErrHalted。`ResolveModelFailure` 要求唯一 kind 为 model_transport，但这不足以保证错误树只有传输故障。

可信合成模型首次调用返回 typed unexpected EOF 前，将本次新 session 的第1代 budget 目录设为0500；真实预算结算发生 permission denied，Start 返回错误同时含 budget.ErrPersistence 和 ErrHalted，但 checkpoint Failure.Kinds 只有 `[model_transport]`。随后恢复目录权限，初版 RetryModelFailure 接受并实际执行第2次模型调用，返回 completed。

原始源码 `probe/main.go`、输出 `budget-persistence-probe-output.json` 和完整新 session `budget-persistence-probe/session/` 保留，没有覆盖。原 ledger 此时仍保留 reserved80，重试后的第2代转 unknown80 加新 settled2；未观察到费用丢失/重复结算，但“仅纯传输失败允许显式重试”边界确实被绕过。

主流程修复：预算可信边界在结算、账本或追踪本地故障时附加 agent.ErrModelRecoveryBlocked；agent.Failure 持久化该 kind，并保存 trace persistence/closed 身份。显式重试仍只接受唯一 model_transport，不按错误文本猜测。

复核使用复制到 `probe-after/main.go` 的同一权限故障逻辑，仅改变输出新目录，未覆盖原证据。`budget-persistence-probe-after-output.json` 证明实际结算权限故障仍发生，终态 kinds 为 `[model_transport, model_recovery_blocked]`；Retry 返回 ErrUnsafeResume/no retryable，模型调用保持1，只有000001代，无新请求和新代。这是实际预算 I/O 故障，不只是构造字符串或手写 Failure。

## 已运行的正反回归

1. `go test ./cmd/harness -run '^(TestStepCLIExplicitEOFRecoveryRetainsOldFailureAndUnknownUsage|TestStepCLIModelRetryRequiresResumeAndTypedTransportFailure)$' -count=1 -v` 通过（4.234秒，日志 actual-http-eof-tests.log）。实际 localhost HTTP 响应 Content-Length 大于响应体产生 unexpected EOF；普通 --resume 不增加 POST，显式 --resume --retry-model-error 才发新请求。旧 result/budget/trace 原字节保持，第2代绑定 source result；总calls3、known24、unknown116、reserved0。完成后普通重入不发请求，显式开关不重新打开已完成结果。无resume开关被拒绝；完整畸形JSON响应不冒充可重试传输故障。
2. `go test ./internal/stepresume -run '^(TestExplicitTransportRecoveryCanFailAgainWithoutRefundingUnknown|TestExplicitTransportRecoveryRejectsUnsafeInputs|TestTransportRecoveryProvenanceCannotBeDowngraded|TestExplicitTransportRecoveryCannotBypassModelOrTokenBudget)$' -count=1 -v` 通过（11.693秒，日志 recovery-controls.log）。覆盖重复EOF原未知不退款；workspace漂移、资源未静止、回执变化/缺失、历史无类型EOF、预算拒绝、过期父context均阻止新代；旧回执删除/变化及activation降级拒绝；调用/token/模型attempt耗尽不新增准入，历史known/unknown保持。
3. 上述实际权限失败探针在修复前接受、修复后拒绝；完整证据在两个不同新目录。

## 代码推导与限制

- DeepSeek 仅在 HTTP 发送/读取错误且 context 未取消时附加 transport kind，不在客户端自动重发；JSON解析、HTTP非200、长度超限等错误不凭文本获得重试许可。
- ResolveModelFailure 仅接受 done/failed、唯一 transport、无待执行tool、最后usage未知及失败位点的合法history；转为已消耗 interrupted attempt，预算另行继承，不能退款或减少模型attempt。
- RetryModelFailure 先认证旧receipt/checkpoint/ledger、原配置和资源，再核对workspace及原deadline；新activation绑定原failure结果摘要。普通 Resume 保持终态只读语义。源失败结果没有覆盖。
- trace recorder 真正进入 sticky failure 时，后续 trace close/receipt 绑定通常也会阻止恢复；本报告没有另行注入真实trace文件写失败，不把仅代码阅读算成实测。新kind映射能保存该原因；主流程需将对应trace回归纳入其最终测试。
- “expired”合成项使用已经取消的父context；原absolute deadline经过后不延长由既有恢复边界测试及本轮计时单元另验，不在此冒称已独立测过宿主睡眠。
- probe模型由宿主信任并提供 Profile，不访问外部服务；不推断真实供应商EOF根因、不会凭此次本地成功声称所有网络失败都可恢复。
