# P3 后可靠性修复与验证

用户新 Goal 授权先复现归因、权衡再修复，可自主实现及使用最多两个并发子智能体；完整工作单元通过后提交。基线为 `p3-complete` / `85df222`。本轮属于开发回归，原 P3 协议、tag、候选、参考、报告及分母保持；不增加迁移规则，新付费实验须另有具体协议/费用授权。

## 范围与验收设计

- 计时：保留原UTC/monotonic差898.413456秒这一观测，历史原因未知。先检查初始化和模型/工具执行是否受原截止约束；用受控前/后跳时钟与阻塞HTTP验证。截止定义为原绝对UTC期限与开始时剩余elapsed时间的较早边界，进程恢复调度时应重新观察UTC；不声称能在宿主暂停期间执行取消或中断不响应ctx的系统调用。
- Docker：核对既有未知封闭、backend/owner/ID/image/mount检查及精确回收，不把外部daemon不可用默认归咎Harness。用真实CLI子进程和独占新容器故障验证完整收敛。
- 模型EOF：当前普通Resume对已返回错误的终态只读，不能称原恢复实现失效。拟保留该默认，新增显式、受信宿主授权的传输失败恢复；新请求消耗新额度，旧未知不退款，工作区/资源/元数据/截止/累计上限继续校验，历史失败回执保留并绑定新代。拒绝文本猜测旧错误及协议/鉴权/工具失败的自动重试。
- 评测：缺少摘要与真实不一致分别诊断；没有实际断言反例的参考编译/setup失败不能直接当候选语义错误。采用保守unknown，不猜测改写隐藏import；需要支持更多合法形状时，应在下一份运行协议中预冻结相应参考。

每项都需触发场景、旧实现对照、修改依据、受控回归及剩余限制。最终再审全部目标；单元通过不代替整Goal验收。

## Docker 生命周期单元

原miniflux-03的docker info及后续资源核对超时原因仍未知。既有资源规则在后端不可用时正确保持未知/关闭本代；恢复仍要求精确归属核对，未扩大删除范围或自动重启daemon。

另证实一个宿主实现缺口：Docker control/attach取消只杀CLI，派生helper仍可在调用结束后写文件。原实现两分支均失败；修复复用macOS/Linux现有进程组取消和结束收尾。主动脱离进程组的后代、其他平台不在这一保证内，CLI退出不代表容器已回收。

验收：真实子进程control/attach取消及正常退出helper收尾通过；受控daemon down→guard封闭→错误engine拒绝→恢复后present→exact ID清理→fresh absent→旧guard仍封闭→新guard可用通过，无关资源保留。独占新建真实Docker容器经私有wrapper故障注入也实测present→removed→absent，1.58秒，未重启/重配置daemon。`go test -race ./internal/execution -count=1`最终全包通过（29.734秒）。原调查/权衡、红绿日志、资源归属/回收证据及摘要等字节导出至[资源材料](../experiments/postp3-reliability-v0.1.0/resources/NOTES.md)，原始材料在本地 `runs/postp3-resources/`。此单元不证明历史OrbStack根因已解决。

## 参考归因与报告诊断单元

已证实旧参考将合法/v2候选因旧import隐藏测试导致的setup失败直接判fail；旧报告将缺摘要误报摘要不同，并跳过实际独立复核。选用通用保守证据分类：实际命名测试失败、保护材料/模块违规仍fail；无法归责的参考编译/setup保持unknown。没有改写隐藏import、候选模块或兼容shim，未声称恢复所有合法形状的自动覆盖。

报告缺摘要另记missing并保留诊断；真实摘要不同仍拒绝，独立复核仍须绑定当前候选/原参考结果/实际证据，行为缺失不能变pass。原版本红对照已复现两项问题，参考9项与报告8项受控回归通过，其中真实本地Go离线对照证明合法/v2候选自身通过、旧路径参考setup失败为unknown、新准备兼容参考实际执行通过且候选不变。调查、取舍、红绿日志及原证据摘要等字节导出见[评测材料](../experiments/postp3-reliability-v0.1.0/evaluation/NOTES.md)。这些是新开发控制，没有重跑原P3候选或改写原真值。

## 截止与 EOF 恢复单元

受控旧实现阻塞能力GET直到父2秒上限才返回，超过配置150ms截止，证实CLI初始化限时缺口。当前执行路径在工作区/只读捕获前建立截止，Start/Resume初始化、预算模型与agent执行共用原边界；新runlimit同时观察绝对UTC和创建时剩余elapsed。父取消立即可见，自定义Cause/trace值保留，前跳在下一Err/约100ms观察期识别，后跳不延长elapsed。最终reply入Result后先检查ctx再判完成，避免已取消仍completed。

Python子进程等待也每100ms核对wall/elapsed，成功wait返回后重查，保留真实退出码及interruption；已退出进程不再发信号。配置/资源/参考/审计/交付统一拒绝exit0+interruption，防止观察超时被退出码覆盖。收据保留原wall_ms，新增UTC历时、差值及timeout_basis。暂停期间不能执行取消，不响应ctx的系统调用及截止后必要清理/持久化仍是限制；过期终态只给独立30秒检查/清理窗口。

EOF默认终态语义保留。新增可信宿主 `RetryModelFailure` / CLI `--resume --retry-model-error`：只接受新版明确分类且无usage/回复的传输失败，不按旧文本猜测；先核对原失败receipt/checkpoint/latest ledger、工作区、资源与原deadline，再按新代新调用消耗额度。原失败result/budget/trace不变，unknown不退款，已提交工具不重复执行，正常终态或非传输失败不重开。新代绑定source_result_sha256；独立红对照发现的activation降级绕过已经关闭。

独立实际预算权限故障还证实：EOF与结算持久化错误不能混为纯网络重试。可信预算边界现附加model_recovery_blocked，Failure持久化它及trace错误；相同新目录探针由修前允许第2次调用变为修后明确拒绝、保持1代1调用。trace关闭+EOF另有真实recorder关闭回归，旧unknown保留、无新增调用。

针对性控制、六个相关包race、当前CLI实际localhost HTTP截断+真实Docker恢复，以及冻结运行时加当前参考/报告的localhost/Docker校准均通过。后者明确使用原固定运行时二进制，不代替当前生产EOF端到端测试。新EOF测试覆盖重复失败、calls/token/model-attempt预算、原deadline经过、workspace/resource拒绝、旧receipt改变/删除/降级、协议错误拒绝、普通与完成后重入无额外POST。Python含实际离线Go和观察超时控制，31项收集，30通过、1显式Docker校准默认跳过；该校准已另行opt-in实际通过（13.722秒）。

## 后补历史电源证据

只读电源事件在原Shiori-02区间记录台北01:02:08 Sleep、01:17:08 DarkWake，约900秒；与UTC/monotonic差898.413秒接近。已证实当时宿主休眠，支持时差的解释，但不独立证明所有差值、供应商EOF或后续OrbStack无响应根因。原P3报告/收据不回写；该后补调查独立记录于本轮材料。没有执行睡眠/唤醒或重启系统。

## 最终复核与检查范围

独立源码审查及公开API红绿对照核对了输入捕获边界、父取消、最终回复取消、新代source receipt与wait返回后时钟前跳；发现的漏洞均在提交前关闭。真实预算权限故障由另一审查者独立复现并确认修复。审查证据保留修前错误和阶段性“待检查”，最终结果由新输出与实际命令证明。

补充真实HTTP控制确认：401/429诊断body即使截断也不会得到model_transport重试许可，200响应截断才进入传输类别；客户端不自动重发。最终deepseek与agent单包race通过，覆盖最后的HTTP拒绝与trace-invalid分类补强。

一次扩展 `go test ./...` 意外包含本地runs中的历史部分源码/多个单文件入口，出现不完整包和重复main编译错误；已停止该专属进程组、确认无残留，原失败日志保留。项目范围改用cmd/internal/scenarios/scripts；不删除历史证据或为通过测试修改那些副本。原P3 5,972项文件/655,723,017 bytes在停止后全量摘要核验通过，原freeze/completion tag及历史Git文档无改动。最终验收还须确认项目检查终态和归档索引，再提交收尾。

扩展项目检查暴露资源回归的前置就绪超时：原Python helper需3秒内启动，重并发下两个分支未就绪。该次失败不隐去。测试改用轻量/bin/sh helper、明确ready/release握手及15秒启动界限，不延长被测取消收尾语义；仅在原调用返回后release才允许存活helper写标记，消除固定sleep与测试调度的耦合。将同一新测试配原p3-complete Docker实现后，control/attach取消与正常退出三项仍实际失败；当前execution全包race通过（41.852秒）。原红/绿证据和此次前置失败日志均保留。

## 最终验收结果

扩展项目检查已终态：`go test ./cmd/... ./internal/... ./scenarios/... ./scripts/...`共38个包通过（含旧runner 564.437秒），仅execution包的原helper前置3秒就绪失败；命令退出1原样保留，不冒称一次全绿。该测试随后改为明确握手，配原P3 Docker源码三项仍失败，当前execution全包race重新通过。其余代码变动由最终runtime/deepseek/agent race和当前CLI真实HTTP/Docker端到端覆盖，不因该次前置失败反复重跑全部历史场景。确切包数以机器回执为准。

本Goal按全部原范围验收：截止、资源未知封闭/恢复、EOF累计预算与来源绑定、参考/报告准确分类均有实际正负证据；宿主Sleep后补证据和无法精确归因的EOF/OrbStack原因、参考合法形状覆盖边界明确保留。原P3生成/参考没有重跑，迁移规则无改，未新增付费实验。最终报告与索引在结果材料中维护；最终归档/Git核验通过后停止，等待用户确认下一阶段。

最终逐项核验通过：8项Goal要求对应的实际故障/修复/控制/审查证据已检查，437项新源码与材料摘要一致，79条入口/命令/工作记录链接存在；P3原5,972项文件及两个本地tag再次核验不变，迁移场景代码无差异。最终扩展检查回执明确38包通过、原execution就绪失败与修后race通过分别保留。核验脚本导出在材料包verify-closeout.py，本地最终回执在runs/postp3-closeout/verification.json；该回执含索引自身摘要，按索引声明不纳入自引用。Goal以这些有限能力和明确限制收尾，Git提交后确认干净工作区并停止。
