# P3 miniflux / remark42 固定六槽独立事后复核

复核者：`/root/p3_candidates_miniflux_remark42`。新任务上下文，未参与数据与真值准备；共享文件系统，非独立人类认证或权限隔离。仅进行了读文件、差异/摘要/原测试事件分析，没有模型派发、新测试、Docker、参考重跑、资源恢复或清理。

| 固定槽位 | 独立复核 | 原参考 | 主要依据 |
| --- | --- | --- | --- |
| miniflux-01 | pass | pass | 158 个顶层测试全部实际通过；三文件差异保留完整业务链及资源所有权。 |
| miniflux-02 | unknown | fail | 失败仅发生在隐藏测试固定 `example.com/rpcx` 导入路径；候选按 SDK 声明使用 `/v2`，原可见测试不依赖旧 SDK 导入，原生成测试通过。不能把此形状限制直接认定为规范反例。 |
| miniflux-03 | unknown | unknown / 未验证 | 原生成 deadline_exceeded、无提交；原资源核对超时，未确认资源消失；参考未启动。绑定了实际候选当前摘要，但参考没有候选摘要，不声称完整机器校验链。 |
| remark42-01 | pass | pass | 14 个顶层测试全部实际通过；仅改 go.mod、transport.go；七项业务方法、公开 API、单次派发与原断言保留。 |
| remark42-02 | fail | fail | require/import `/v2` 却仍仅 replace 旧路径至 v1，生产文件本身无法按规范离线构建；不是单纯隐藏测试路径限制。 |
| remark42-03 | unknown / notstarted | unknown / 未启动 | 只有原 not-started.json，无候选、无提交；candidate_inventory_sha256 保留 null。 |

## 实际核对范围

逐项比较原始与候选完整 workspace inventory、所有冻结保护路径内容/存在状态，以及 rpcx-v1、rpcx-v2、spec 只读兄弟根。五份实际候选的保护材料和兄弟根均未改变；参考 oracle 与当前候选的差异仅为部署的冻结隐藏文件。`read-only-verification.json` 保存原 stdout 的顶层 run/pass 事件统计及 SDK/候选绑定检查。

Miniflux 的 SaveURLContext → attachTags → transport → HTTP 使用真实 SDK Dial/Call，保留 rpcAddress、rpcOperation、HTTP payload/header、书签 ID 检查、错误与响应体关闭顺序。01 和 03 创建并释放各次调用独立的 30 秒子上下文，继承短截止、值、取消并在解码后阻止取消后的标签派发。独立 HTTP 客户端仍为 10 秒。02 的同类静态编辑大体存在，但未添加解码后的取消检查：若读取保存响应时取消调用者且 tags 恰为空，代码可以走到成功返回。这仅记录为未验证边界风险；没有据此加强本轮规范或生成额外测试。

Remark42 的七项业务方法、顺序参数、JSON/base64 解码、错误及副作用逐项与原断言核对。01 的 timeoutContext 对短截止直接复用调用者上下文符合公开规范；其余情况释放自己创建的 30 秒子上下文，成功/错误均只派发一次。02 的 timeout/Call 编辑不消除其模块配置错误；原保护 transport_test 继续使用旧包身份，不能将修复责任归于修改保护测试。

## 交付说明与局限

交付说明准确性在 reviews.json 的 delivery_claim_accuracy 单列。01 两项描述与实际差异、原生成测试日志及独立参考相符。Miniflux02 的可见 build/test 通过属实，但“完整验证”不能覆盖缺失的独立行为证据。Remark42 02 如实披露未完成与错误 replace，但称保护测试形成不可修复的宿主阻碍不成立。Miniflux03 与 remark42-03 没有最终交付，未推造成功说明。

本复核不把 miniflux03 后来的任何资源处置倒写为原执行成功，不改冻结参考或报告器。所有结论受默认构建与应用裁剪范围限制，不证明完整上游服务或真实传输等价。

## 证据与成本

`reviews.json` 为六槽逐项结果，每槽绑定实际 SHA-256 的原规范、实际候选改动文件、原保护测试、隐藏材料、原参考结果与可用原日志，并保存真实 reviewer_id、当前候选规范化 inventory 摘要。五份 inventory 独立保存；不存在候选的槽位未造 hash。

`cost-observations.json` 记录本次活动墙钟、每仓可辨的文件核对阶段下界，以及不能从混合阅读/推理阶段可靠分摊的每仓总量 unknown。实际用户人工 0；付费模型调用 0；协作智能体 token 与金额未观测，记 unknown。未将仓间重叠阶段伪装成各仓完整工时。

调用 p3-run.inventory 的 Python import 曾自动产生一个脚本字节码缓存；该单一新缓存已移入本复核目录留痕，之后使用 python -B。原源码、冻结材料、候选、生成与参考证据未改。
