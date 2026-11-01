# P3 工具聚焦再审

日期：2026-11-01。审查者：`/root/p3_runtime_scope`。以当前未提交工作区为准，逐文件摘要见 `reviewed-files.json`。未读取新仓业务/隐藏答案，未改源码或原审查证据，未操作 Docker、未调用模型、未委派。

结论：**原 3 项具体阻断均已解决；本次聚焦复核未发现新的具体阻断。** 该结论针对工具修复，不替代正式材料冻结、真实角色复核、费用授权或 P3 验收。

## 1. 候选／参考／报告绑定：已解决

`p3-report.py:72–136` 现核对冻结请求与实际 host、实际候选 inventory、实时 generation resource audit、完整 session audit、实际参考树（候选＋冻结测试/依赖）、参考报告 SHA、参考命令启动/终态、原 stdout 的测试覆盖以及复核证据。自动参考与候选复核不一致仍保留未知。

`p3-eval/audit.go` 的只读身份、checkpoint、receipt 字段、JSON tags 和声明顺序与 P2 `internal/stepresume/session.go` 的 v1 wire schema 一致；compact digest 与 P2 的 `json.Marshal` 摘要约定一致，canonical 文件检查拒绝重复键消失。会话审计核对全部链、Continuation、预算扩展、终态与当前 workspace；参考审计核对原 stdout/stderr 字节、原请求、输入快照、拥有者注册表和实时停止。没有调用 Start/Resume/Recover/Activate、模型或工具，也没有 cleanup=true 路径。

定向合成再现见 `report-binding-repro.py`、`report-binding/changed-candidate.json`、`report-binding/missing-reference.json`：当前候选相对旧参考变化时被明确以 `current candidate differs from reference input` 拒绝；候选恢复后，缺失参考报告被明确以非固定普通文件拒绝。两项 truth 均 unknown，且双核验后的 10 known tokens 均保留。此复现使用模拟只读审计以隔离 Python 绑定分支；Go 的当前树变化拒绝由生产 stepresume 合成 session 测试验证。未再次运行实际 Docker 校准。

原先 `reproduce.py` 的粗复现也已变为不可成功，但它因旧合成 fixture 缺少新增完整 freeze 字段而较早失败；不拿该早期失败充当候选绑定充分证据，上述定向复现才是相关分支证据。

## 2. 参考设施／资源未知后继续派发：已解决

`p3-reference.py:177–194` 现将 host failure、host/resource failure、generation resources unknown、缺生成证据或例外作为停止派发条件。已开始项保留原始未知，后续项逐项记 `reference_not_started_after_host_failure`，不重新执行已开始参考。

沿用原首项失败调度复现：`synthetic-reference-resource-unknown/evidence.json` 现只有首项派发，后续派发为 0，summary 保留全部 9 行。普通独立编译/测试失败不在设施停止分类中，仍可继续其余固定项；现有正常失败反例测试仍通过。

## 3. 方法复核与隐藏参考版本：已解决

`p3-run.py:128–136` 除可见 inventory 外，现要求 accepted review 的完整 reference_files 清单与 reference_manifest_sha256 与冻结材料相同。隐藏参考单独修订时必须重新复核。

沿用原修改隐藏参考但不更新方法回执的复现：`method-review-rebind.json` 现明确拒绝，错误为方法复核未绑定该 hidden reference/deployment version。未读取三仓实际隐藏测试，只使用既有合成 fixture。

## 回归与边界

- `python3 -B -m unittest discover -s scripts -p 'test_p3_*.py' -v`：18 项收集，17 通过、1 项真实 Docker 校准按 opt-in 跳过；日志与命令状态已保存。
- `go test ./scripts/p3-eval -count=1`：通过，2.785 秒；未设置 Docker opt-in。
- 新 Go wire views 的实际 P2 schema 已静态逐字段对照；合成 Session audit 使用真正 stepresume.Start 产生原协议记录，审计不增加代次、不修改预算，并拒绝事后 workspace 变化。
- 目录保护路径尾斜线的规范化现在覆盖冻结验证、原测试保留、变更检查及预期参考树拼装，避免正常目录保护被误判。
- 正常非零测试退出依旧保留失败；missing/reference/资源问题归未知；已验证费用不会因真值错误被清掉。所有调度、参考与报告仍保留原九项分母。

本次没有发现需继续扩大实现范围的事项。正式阶段仍应按已登记协议记录真实准备者、方法与候选复核者及共享模型盲区；工具中的非空身份标签本身不构成人类或隔离上下文的证明。
