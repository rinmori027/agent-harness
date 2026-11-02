# P3 后可靠性修复与验证

日期：2026-11-02（台北）。用户新Goal以 `p3-complete` / `85df222` 为基线，授权自主设计、修复及最多两个并发子智能体。目标是核查P3暴露的问题、修复有据缺陷，并用受控故障与端到端回归验收。完整方案/取舍见[工作记录](../worklog/2026-11-02-postp3-reliability.md)，命令见[step入口](../command.md#step-生成与恢复)。

## 结果与证据

| 目标 | 已证实问题与处理 | 验证依据 |
| --- | --- | --- |
| 截止和取消 | CLI能力查询和前置扫描原未统一受配置截止约束；新增绝对UTC/剩余elapsed较早边界，覆盖初始化与执行。最终reply先检查取消再判完成。父取消与Cause保留 | 旧阻塞GET红对照，当前阻塞GET/过期扫描/资源初始化；模拟前后跳、在途子context、取消后立即Err、最终reply取消/截止控制；相关包race |
| 外层进程观察 | 仅monotonic等待无法反映可能的宿主休眠；成功wait返回还可能越UTC截止 | 等待前后双时钟检查；exit0+TimeoutExpired仍写终态收据，所有调用方拒绝将其当准时观察，调度不继续、参考/报告保留未知 |
| Docker资源收敛 | 受控证实Docker CLI取消只杀父进程，同组helper继续；macOS/Linux现取消及退出时回收进程组 | 原control/attach红对照与修后通过；后端未知→封闭旧guard→错误engine拒绝→恢复后精确ID清理→fresh absent；真实独占新容器回归及execution全包race |
| 已返回模型EOF恢复 | 普通Resume原设计只读终态；新增显式RetryModelFailure/--retry-model-error，不自动重试 | 真实localhost截断HTTP＋当前CLI＋真实Docker完成新代；总calls3、known24、unknown116、reserved0，原失败文件不变，工具不重复；重复EOF/预算/原deadline/漂移/资源/来源篡改反例 |
| 恢复证据及本地故障 | 初版新代可降级resolution绕过旧receipt；EOF可混入预算持久化故障 | 新代严格绑定原失败receipt，终态source不能走普通恢复；实际预算目录权限故障与trace关闭均阻止纯传输重试，独立红绿探针验证 |
| 参考和报告 | 合法/v2候选可因固定旧import参考setup失败被误判；缺少摘要被误称不同 | 有命名断言/保护/模块违规才直接fail；无归责反例的setup失败unknown。缺失与不同分列，实际绑定复核可读取但缺行为不变pass；实际离线Go正负对照及当前参考/报告Docker校准 |

## 实际验证

- `go test -race ./internal/runlimit ./internal/agent ./internal/budget ./internal/deepseek ./internal/stepresume ./cmd/harness`：全部通过；execution独立全包race也通过；扩展检查曾触发helper前置就绪超时，改为ready/release握手后重新核对原实现三项失败、当前execution全包race通过（41.852秒）。原失败日志保留。
- `HARNESS_DOCKER_TEST=1 go test ./cmd/harness -run '^TestStepDockerExplicitEOFRecovery$' -count=1 -v`：通过，实际当前CLI、localhost截断HTTP和新建Docker容器，测试7.72秒。
- `python3 -B -m unittest discover -s scripts -p 'test_p3_*.py' -v`：31项，30通过、1项明确默认跳过；`HARNESS_P3_CALIBRATION=1 ... test_p3_calibration.py`另行真实运行通过，13.722秒。该控制使用原固定运行时和当前参考/报告，覆盖候选/日志篡改、exit0观察超时不交付、不认参考通过及账本保留。
- `go test ./scripts/p3-eval`通过；扩展项目命令最终38个包通过（旧runner 564.437秒），唯一execution前置就绪超时已按上文修正并独立race通过；原命令退出1保持，不称全项目命令一次全绿，详见[检查回执](postp3-reliability-v0.1.0/runtime/project-check-outcome.json)。

这些是可控开发回归，不计入P3九槽位，也不重新估计迁移成功率。没有新增付费模型调用，没有请求沿用P1/P2/P3额度；localhost的模型回复是可信测试数据。

## 历史调查和剩余限制

后补本地电源记录证实：原Shiori-02期间宿主01:02:08进入Sleep、01:17:08 DarkWake，记录900秒，与原UTC/monotonic差898.413秒接近。这是宿主休眠解释的强支持；尚不能精确归因全部差值，也不能独立确定供应商EOF或后续OrbStack故障的原因。该后补结论不回写原P3未知。

- 截止是合作式取消与准入边界。宿主暂停时不能执行代码；恢复调度后下一Err或约100ms观察期识别墙钟截止。不可取消系统调用、必要持久化/精确清理不保证恰在截止瞬间返回，不声称硬实时。
- Docker外部daemon故障仍可能发生，无法查询时保持未知；不自动重启daemon或解除旧guard。进程组不约束主动脱组后代，其他平台保留原行为。
- 显式EOF恢复消耗新请求额度，无法证明供应商未处理原调用。历史未分类EOF、HTTP状态/协议失败、工具失败、预算/trace本地故障、资源或workspace不安全均不能凭该开关重试。新二进制不能绕过旧宿主二进制绑定恢复P3原session。
- 参考修复的是归因准确性。合法形状导致setup失败仍可能unknown；未恢复所有合法import形状的自动覆盖。未来需要另行预冻结兼容参考及负对照，不能把P3 Miniflux-02改成pass。

原P3完整系统0/3、step确认成功2/9、7/9启动、6/9行为参考及全部失败/未知继续保留，冻结tag和原材料不能被本轮结果替代。材料入口为[可靠性包](postp3-reliability-v0.1.0/README.md)，其中保存实际红/绿控制、独立审查、资源证据和历史保护核验。

## 验收与停止

本轮完成已授权的有限可靠性修复与验证，接受上述明确限制。实际代码、反例、受控/端到端结果、独立审查及逐项证据见[验收回执](postp3-reliability-v0.1.0/acceptance.json)。Docker单元 `96b0746`、评测单元 `9f4bfa6`、运行时单元 `aff6862` 均在相关检查后提交；最终材料索引和Git核验另随收尾提交保存。原P3各项结果保持，等待用户确认下一阶段。
