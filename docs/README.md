# 文档入口

当前分支 `v2/multirepo-runtime` 聚焦**面向多仓库 Go 微服务协同改动的 Coding Agent Runtime**（过程可信 + 结果可信）。

## 核心文档

| 文档 | 说明 |
| --- | --- |
| [多仓协同架构 SPEC](multirepo/SPEC.md) | 当前主线的唯一事实来源：业务场景、双支柱架构、核心数据模型、不变量、设计取舍、模块映射与 M1–M4 里程碑 |

## 保留的有效 ADR

| ADR | 核心约束（持续生效） |
| --- | --- |
| [ADR-001](adr/001-docker-execution.md) | 不可信仓库命令必须在受限、断网、只读根的 Docker 容器中执行 |
| [ADR-002](adr/002-evidence-bound-quality.md) | 候选质量判定必须基于可信宿主生成的证据绑定，区分执行完成与交付就绪 |
| [ADR-006](adr/006-campaign-budget-reservations.md) | 付费模型调用采用前置原子预留，未知/中断消耗保守占用、不凭空释放 |
| [ADR-009](adr/009-immutable-recovery-checkpoints.md) | 恢复状态采用不可变检查点与单一提交边界，避免原地覆写留下半成品 |
| [ADR-010](adr/010-docker-resource-ownership.md) | 容器执行需显式记录资源归属并在中断/恢复时精确回收 |

## 历史阶段归档

早期单仓 `rpcx` 迁移评测（P0–P4）、分布式混沌压测（M0–M6）与独立 LLM Gateway 实验（G-M0–G-M6）的代码、实验报告与工作日志已完整归档于 Git Tag `v1-legacy-snapshot`（`git show v1-legacy-snapshot:docs/README.md`）。
