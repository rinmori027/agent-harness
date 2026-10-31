# P1 v0.2.1 结果材料

结论与验收见[正式报告](../2026-10-31-p1-formal.md)。这里保留原批次与补充后的派生汇总，不将派生视图称为恢复的原运行。

| 文件 | 用途 |
| --- | --- |
| [summary.json](summary.json)、[results.csv](results.csv) | 36 行完整派生对照；三组及每任务每组指标、均值、范围、未知界限和实际复核者 |
| [original](original/README.md) | 仅原批次 17 项参考的严格汇总，其余 19 项仍未知，不吸收补充结果 |
| [review-records.json](review-records.json) | 35 份最终、1 份初步的实际智能体判断、时间、原始记录摘要与已读文件 SHA；初评不能代替最终真值 |
| [final-review-audit.json](final-review-audit.json) | 对实际身份、原始记录、源文件/参考副本摘要的核对；编排记录提供身份和隔离依据 |
| [arithmetic-audit.json](arithmetic-audit.json) | 调度、计数、指标分母、分布及原账本金额拆分的独立核算 |
| [integrity-summary.json](integrity-summary.json) | 冻结源码/二进制/材料、原收据不变及两批次资源实时核对 |
| [gate-observations.json](gate-observations.json) | C 组原门禁检查及缺口，不作为独立候选真值 |
| [reference-durations.json](reference-durations.json) | 35 份参考报告的逐项时长，缺失 1 项，不含评审与等待 |
| [artifacts.json](artifacts.json) | 导出文件、冻结材料、原/补充/派生索引、操作程序及原始归档的路径与 SHA256 |

所有失败、未提交与未知均计入预定分母。金额采用冻结费率，不是供应商账单，智能体复核与宿主费用未知。判定依据为冻结参考＋实际智能体证据复核，存在共同盲区，不是独立人类认证。

逐项原始命令/日志、trace、固定源码/参考材料与账本继续保留在本地 Git 忽略的 runs 目录。仅 checkout 可检查导出算术与文件摘要，完整材料认证仍需这些归档；不要把摘要或已脱敏参考副本当作原始执行证明。
