# P3 正式结果材料

结论与逐项需求核对见 [P3 最终报告](../2026-11-02-p3-final.md)。本目录保存原始机器结果、首次参考、实际独立候选复核、用量核算、环境恢复及每仓成本。

- [acceptance](acceptance/FINAL.md) 保存独立最终内容验收 `accepted_with_limits`、逐项核对及原始摘要；实际启动7/9、行为参考6/9及机器证据链/UTC时限限制不消除。审查时的归档待办另由最终 Git 提交和本地完成 tag 落实。
- [machine](machine) 是冻结程序的原始结果，`audit_errors=1`和`candidate_reviews_complete=false`保留，不冒充全绿。
- [reference](reference) 保留自动3pass/3fail/3unknown原结果；[reviews](reviews) 另存实际九行复核及证据，Miniflux-02的形状争议保持未知。
- [accounting](accounting) 复算98次唯一调用、已知用量与一次未知占用，非供应商账单。
- [onboarding-final.json](onboarding-final.json) 分仓保存准备、生成、参考和复核观察，不编造完整人工/智能体成本。
- [execution.md](execution.md) 记录原失败、安全停止、未启动、资源回收与时间差；历史“待复核”表述是该工作单元当时状态。

协议仍为 [p3-unseen-v0.1.0](../p3-unseen-v0.1.0/protocol.md)，没有事后调参或重跑。原完整系统接入0/3与普通step运行时已确认自动成功2/9分别报告。完整原始材料仍在本地 `runs/`，由[文件索引](artifacts.json)绑定，不包含在Git tag里。
