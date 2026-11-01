# P3 v0.1.0 冻结材料

人类可读协议见 [protocol.md](protocol.md)，唯一执行配置见 [protocol.json](protocol.json)，来源选择前登记见 [selection.md](selection.md)。本目录保存三仓准备与独立方法绑定、原完整系统接入结果、成本观察和冻结审计；不以准备对照代替九次正式生成结果。

| 材料 | 说明 |
| --- | --- |
| [preparation](preparation) | 准备者时点的原始回执及冻结副本基线；其中“待复核”是原记录，不回填状态 |
| [methods](methods) | 后续独立 accepted 方法与冻结副本/隐藏参考绑定，真实角色及证据SHA |
| [admission](admission) | 每仓新profile及全部已注册profile的拒绝结果，完整系统支持0/3 |
| [onboarding.json](onboarding.json) | 每仓准备/复核活动墙钟、等待、人工操作与未观测项；生成成本尚未发生 |
| [tool-review](tool-review) | 通用工具的缺口修复及聚焦再审，不读取新仓答案调实现 |
| [freeze-audit](freeze-audit) | 独立冻结准备审计；Git/tag由主流程随后核实 |
| [artifacts.json](artifacts.json) | Git摘要与本地完整材料的文件SHA/大小索引 |

原始完整材料和版本化二进制保留在本地 `runs/p3-freeze-v0.1.0-2026-11-01`，不纳入tag。当前阶段只在[开发入口](../../README.md)维护；历史草稿与回执保留，不追写当时状态。
