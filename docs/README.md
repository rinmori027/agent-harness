# 文档入口

本仓库为面向多仓库 Go 微服务改造的确定性 Coding Agent 运行时。

## 设计规格与实测报告

- [多仓运行时 SPEC](multirepo/SPEC.md)：问题定义、单写者事件溯源内核、沙箱与插件化门禁、交付与安全边界、不变量与取舍记录。
- [公平对照评测报告](multirepo/EVAL_REPORT.md)：等预算、等门禁回喂、等发布流水线条件下的 Docker + DeepSeek 真实对照评测数据与 95% 置信区间。
- [多仓编排能力实测报告](multirepo/EVAL_REPORT_ORCHESTRATION.md)：针对工作单元粒度、接口先行推测并行与行为变更分级失效（假设 H1–H7）的差分 Oracle、机制模拟与 259 次真模型试次实测报告。
- [多仓编排实验计划](multirepo/EXPERIMENT_PLAN.md)：工作单元、推测并行与分级失效三项能力的待验证假设、实验设计、现有评测设施缺口与分工（交接文档）。
- [可规模化验证：设计与改造计划](verification/DESIGN_AND_PLAN.md)：可规模化验证主线设计，涵盖变更规格、判据使用与泄露账本、故障语料与检出矩阵、破坏者 Agent、剩余风险分流与抽样审计。
- [可规模化验证实测报告](verification/EVAL_REPORT.md) 汇总七项假设、三臂 Docker 实验、规格与破坏者跨模型对照、分流曲线及原始数据。

## 架构决策记录（ADR）

- 模板：[docs/adr/TEMPLATE.md](adr/TEMPLATE.md)

## 历史归档

v1 阶段的单仓 `rpcx` 迁移评测、MySQL 分布式混沌压测与 LLM Gateway 实验完整保留在 Git Tag `v1-legacy-snapshot`（可用 `git show v1-legacy-snapshot:docs/README.md` 查阅）。
