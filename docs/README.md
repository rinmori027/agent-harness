# 文档入口

本仓库面向多仓库 Go 微服务改造场景。

## 设计规格与实测报告

- [多仓运行时 SPEC](multirepo/SPEC.md)：问题定义、范围与边界、模块划分、数据模型、不变量、关键设计取舍与验证方案。
- [实测评测报告](multirepo/EVAL_REPORT.md)：DeepSeek 强基线对照、上游修订三方对照、安全与防作弊实测清单、MySQL 与多进程恢复结果。
- [重构计划](multirepo/REFACTOR_PLAN.md)：现状问题、目标架构（纯状态机 + journal + 单写者 Coordinator）、分阶段任务与验收标准、删除清单与待决策项。

## 架构决策记录（ADR）

- 模板：[docs/adr/TEMPLATE.md](adr/TEMPLATE.md)
- 新主线实现过程中形成长期约束时按需新增 ADR，不预写空文档。

## 历史归档

v1 阶段的单仓 `rpcx` 迁移评测、分布式混沌实验、LLM Gateway 实验及历史 ADR 完整保留在 Git Tag `v1-legacy-snapshot`（可用 `git show v1-legacy-snapshot:docs/README.md` 查阅）。
