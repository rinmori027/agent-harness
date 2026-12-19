# 文档入口

当前分支 `v2/multirepo-runtime` 面向多仓库 Go 微服务改造场景。

## 设计规格

- [多仓运行时 SPEC](multirepo/SPEC.md)：问题定义、范围、模块划分、数据模型、不变量、设计取舍、模块映射与 M1–M4 里程碑。

## 架构决策记录（ADR）

- 模板：[docs/adr/TEMPLATE.md](adr/TEMPLATE.md)
- 新主线实现过程中形成长期约束时按需新增 ADR，不预写空文档。

## 历史归档

v1 阶段的单仓 `rpcx` 迁移评测（P0–P4）、分布式混沌实验（M0–M6）、LLM Gateway 实验（G-M0–G-M6）及历史 ADR（ADR-001～011）完整保留在 Git Tag `v1-legacy-snapshot`（可用 `git show v1-legacy-snapshot:docs/README.md` 查阅）。
