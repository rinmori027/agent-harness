# Storage Baseline v0.1.0 — 原始数据与复现说明

本目录保存 2026-11-30 在原实验宿主机上测得的存储与耗时基线原始数据；一页结论见 [2026-11-30-storage-baseline.md](../2026-11-30-storage-baseline.md)。

## 文件索引

| 文件 | 内容 |
| --- | --- |
| `env.json` | 宿主机硬件、系统、Go 版本与 Git 基线 |
| `p2-timing-breakdown.json` / `.csv` | P2 受控实验 18 个活跃续跑组（S vs R）的逐组件耗时拆解 |
| `checkpoint-replay-legacy.json` | `remark42-02` 113 个检查点通过 `stepresume.CheckpointStore` (`legacy`) 3 轮重放 + 5 轮恢复的汇总统计 |
| `checkpoint-replay-steps.csv` | 3 轮 × 113 步共 339 次提交的逐 step 延迟与磁盘占用 |
| `commit-profile-legacy.json` | `remark42-02` 339 次 `Commit` 内部耗时拆解（序列化、写入、4 次 `fsync`） |
| `p3-timing-breakdown.json` / `.csv` | P3 真实模型 7 个已启动槽位的端到端耗时与 `fsync` 估算拆解 |

## 复现命令

```sh
go run ./cmd/stepbench env \
  --out-json docs/experiments/storage-baseline-v0.1.0/env.json

go run ./cmd/stepbench p2-breakdown \
  --source runs/p2-formal-v0.1.0-2026-11-01 \
  --out-json docs/experiments/storage-baseline-v0.1.0/p2-timing-breakdown.json \
  --out-csv docs/experiments/storage-baseline-v0.1.0/p2-timing-breakdown.csv

go run ./cmd/stepbench checkpoint-replay \
  --source runs/p3-formal-v0.1.0-2026-11-02/remark42-02/host/session \
  --store legacy --runs 3 --recovery-runs 5 \
  --out-json docs/experiments/storage-baseline-v0.1.0/checkpoint-replay-legacy.json \
  --out-csv docs/experiments/storage-baseline-v0.1.0/checkpoint-replay-steps.csv

go run ./cmd/stepbench commit-profile \
  --source runs/p3-formal-v0.1.0-2026-11-02/remark42-02/host/session \
  --runs 3 \
  --out-json docs/experiments/storage-baseline-v0.1.0/commit-profile-legacy.json

go run ./cmd/stepbench p3-breakdown \
  --source runs/p3-formal-v0.1.0-2026-11-02 \
  --out-json docs/experiments/storage-baseline-v0.1.0/p3-timing-breakdown.json \
  --out-csv docs/experiments/storage-baseline-v0.1.0/p3-timing-breakdown.csv
```

注：原始输入目录 `runs/p2-formal-v0.1.0-2026-11-01` 与 `runs/p3-formal-v0.1.0-2026-11-02` 按 `.gitignore` 保留在本地，不随 Git 提交。后续实现新存储后端（如 CAS/Merkle）时，只需实现 `stepresume.CheckpointStore` 并在 `cmd/stepbench` 中注册 `--store <name>`，即可复用同一条重放路径做前后对照。
