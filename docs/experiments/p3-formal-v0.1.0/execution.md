# P3 唯一生成与首次参考执行记录

日期：2026-11-02（台北）。协议为 [p3-unseen-v0.1.0](../p3-unseen-v0.1.0/protocol.md)，SHA `bf9f75349ab75c3d21847c8568915b57857eb2bd295eec607237a61a28662736`。本记录描述已完成的执行，不代替独立候选复核后的最终结论。

用户明确授权九次 deepseek-flash 生成及USD33额度后，唯一批次 `runs/p3-formal-v0.1.0-2026-11-02` 按冻结顺序运行。父调度已终止，九项分母完整：五项正常完成，一项模型请求失败，一项工具/资源错误终止，两项按原规则未启动。没有重试、恢复、追加或替换生成；未用额度不转移。

| 槽位 | 生成终态 | 首次自动参考 | 说明 |
| --- | --- | --- | --- |
| miniflux-01 | completed | pass | 待独立候选复核 |
| remark42-01 | completed | pass | 待独立候选复核 |
| shiori-01 | completed | fail | 隐藏行为断言失败，待确认规范反例 |
| miniflux-02 | completed | fail | 参考编译失败，模块路径形状限制待复核，不能直接当语义反例 |
| remark42-02 | completed | fail | 编译失败，待独立确认候选/参考责任 |
| shiori-02 | failed | pass | 第14次模型请求unexpected EOF；候选通过不等于成功交付 |
| miniflux-03 | deadline_exceeded | unknown | 工具执行/回收及原资源核对失败，未进入行为参考 |
| remark42-03 | not_started | unknown | 原调度安全停止，未生成、未验证 |
| shiori-03 | not_started | unknown | 原调度安全停止，未生成、未验证 |

六项各首次进入独立参考，自动3 pass/3 fail；第七项按原资源证据记未知，余下两项保留未启动。冻结参考未改、未重跑，原始汇总见 [summary.original.json](reference/summary.original.json)。不能将自动参考结果直接当最终独立真值。

Docker接口再次无响应后，按用户已有正常重启授权实际执行 `orbctl stop`/`start`，引擎身份未变。第七项精确归属容器原为exited、尚未回收；持原宿主及会话锁，核对完整owner/image/mount/registry及实际资源身份后，仅回收该完整ID。清理前原资源目录另存，新增removed见证；原失败resource-audit、生成/预算/检查点不覆盖，不调用agent恢复或模型。后续实际确认absent只证明事后回收完成，不倒写原未知或补跑被停项。证据见 [environment](environment)。

独立核算全部七个已启动账本和两个已观察未启动项：98次唯一campaign/run/call，其中97次settled、1次unknown。已知输入587,614＋输出18,314＝605,928 token；预留0、未知占用1,050,624 token，累计占用1,656,552，均未超180次/2700万总上限或逐项20次/300万上限。第七项资源未知的费用仍完整纳入。按冻结峰价估算已知USD0.1982610，未知占用上界USD1.2607488，合计USD1.4590098；不是账单，不含宿主/协作智能体。详见 [独立核算](accounting/REPORT.md)。

时间保留两种原始口径：生成receipt的monotonic wall合计415.211秒，UTC历时合计1,313.634729秒；campaign UTC跨度1,354.083340秒。Shiori-02的UTC历时960.347456秒、monotonic为61.934秒，结束UTC晚于固定deadline；差异898.413456秒。未证明差异原因，也不宣称该项在360秒UTC时限内结束；作为运行边界偏离披露，不据此换时限或重跑。

冻结报告器的初步只读审计对第七项给出`current candidate differs from reference input`：原资源阻断记录没有候选摘要，不能完成该参考绑定；这不是已确认发生候选篡改。保留该工具诊断与未知，账本费用不抹掉，生产/协议/报告器不为本轮改写。最终报告需继续披露此未完成证据链。
