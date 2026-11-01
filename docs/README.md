# 开发入口

当前阶段与下一步只在本页维护；目标和验收标准见[需求](REQUIREMENTS.md)，运行方法见[命令](command.md)。更新：2026-11-02。

## 当前阶段

**P3 已获本轮 deepseek-flash/USD33 明确授权，唯一九槽位正式生成批次已启动，尚待独立验证、候选复核和最终验收。P0–P2 已验收。** [正式协议](experiments/p3-unseen-v0.1.0/protocol.md)和原始 JSON 固定九槽位，协议 tag 为 `p3-freeze-v0.1.0`；[授权回执](experiments/p3-unseen-v0.1.0/authorization.json)绑定协议/模型/额度。[选仓前登记](experiments/p3-unseen-v0.1.0/selection.md)及[工作记录](worklog/2026-11-01-p3-unseen.md)保留准备、修订和失败。原完整 rpcx 系统接入为0/3，通用 `step` 九次迁移另外报告，不混称 P1 C 泛化。额度的冻结峰价保守上界USD32.4，非账单保证。[P2验收报告](experiments/2026-11-01-p2-final.md)保留原验收与限制。

P2 收尾快照使用带说明的 Git tag `p2-complete`。受控72臂和真实六臂分别独立核算；真实模型39次准入、供应商可见43,706token，冻结峰价估算USD0.01552650，非账单金额。协议、授权、报告及证据摘要纳入Git，完整trace/快照/usage/冻结二进制仍在本地 `runs/`，不包含在tag内；材料索引见[受控](experiments/p2-faults-v0.1.0/artifacts.json)与[真实](experiments/p2-live-v0.1.0/artifacts.json)。

P1 收尾快照使用带说明的 Git tag `p1-complete`；正式验收结果提交为 `36fbcc1`。该 tag 标记 P1 里程碑，不是新的实验协议版本。代码、报告和导出的结果/证据摘要纳入 Git；完整原始 trace、命令日志及固定材料仍保留在本地 `runs/`，tag 不包含这些忽略文件。原始材料位置与摘要见[归档索引](experiments/p1-formal-v0.2.1/artifacts.json)。

P1 完成四仓 A/B/C 各三次共 36 次独立生成；最终候选通过 22、失败 13、未知 1。A/B 已确认自动成功均为 7/12；C 为 3/12，3 次放行无已确认错误，但误拒 5/8，不能据此宣称整体更优。完整指标、逐项结果、原批次严格口径、失败反例和验收依据见 [正式报告](experiments/2026-10-31-p1-formal.md)，可复算的 JSON/CSV 与实际复核记录见[结果材料](experiments/p1-formal-v0.2.1/README.md)。

原参考调度在 17 项完成后中断。经用户明确选择，另建批次对全部 18 个未开始项各首次验证一次；原中断项 translation-B-02 保持未知。原候选、生成次数、判据和历史收据未覆盖，没有重跑已开始项。方法、偏离及范围分别见 [v0.2 协议](experiments/p1-baseline-v0.2.0/protocol.md)、[补充协议](experiments/p1-reference-supplement-v0.2.1/protocol.md)和[中断记录](worklog/2026-10-31-p1-reference-interruption.md)。

36 项初评、35 项完整参考与最终智能体复核均记录真实身份和来源；人工只处理未决歧义，本轮不要求用户逐仓签署。冻结程序已核对 trace、候选、参考和账本，资源已实时确认静止。共 1,044 次模型准入、15,971,894 token；按冻结单价估算 USD 0.609522，非账单，未含智能体复核和宿主费用。四仓已见小样本及共同盲区继续披露，不宣称普遍语义正确性或人类认证。

P0 的持久化 trace、生产循环离线回放和归因已完成五个历史 Run 验收；证据见 [P0 报告](experiments/2026-10-31-p0-offline-replay.md)，入口见[回放与失败归因](command.md#离线回放与失败归因)。P3–P5 尚未按当前需求验收。

## 参考材料

| 需要了解什么 | 从哪里查 |
| --- | --- |
| 已有模块行为 | [运行时模块](../internal)、[rpcx 场景](../scenarios/rpcx/README.md)及各模块 README |
| 历史结果 | [2026-10-22 固定四任务](experiments/2026-10-22-rpcx-fixed-real-model-01.md)、[2026-10-24 开发观察](experiments/2026-10-24-rpcx-current-dev-real-model-01.md)；完整条件与局限见原报告 |
| P1 方案与校准 | [策略设计](worklog/2026-10-31-p1-baseline-ablation.md)、[真值复核选择](worklog/2026-10-31-p1-truth-review.md)、[Docker 校准](experiments/2026-10-31-p1-docker-calibration.md)；校准不计入正式效果数据 |
| 决策依据 | [ADR](adr)、[工作记录](worklog)；按具体问题检索 |
| 旧路线与工程交付 | [历史里程碑](archive/MILESTONES.md)、[交付快照](archive/DELIVERY.md)、[旧归档复验](archive/DEMO.md) |

`archive/`、旧实验和工作记录描述当时状态，不作为当前待办。旧消融草案未执行，P1 的实际执行口径及结论以正式协议和报告为准。

## 记录原则

- **需求**写问题、范围和验收；**设计**写当前选择、取舍和待验证假设；**事实**写实际行为、结果和限制。
- 只展开当前工作需要的设计。重要取舍按需写 worklog；形成长期约束时再考虑 ADR，已有决策可在新证据下修订。
- 当前阶段只更新本页；指标与结果引用实验报告；模块行为在对应模块维护，避免多处复制。
- 包用途和局部 API 约束优先写代码注释；仅跨文件协议需要独立说明，不要求每个包配 README。
- 普通修改由 Git 记录，不为每次推进新增日志。阶段完成依据验收证据，失败、未知和原始实验结果如实保留。
- 需求与设计变更说明理由；调整冻结实验另起版本，不覆盖原结果。发布文档、正式 demo 和架构专文等到实际需要时再写。
