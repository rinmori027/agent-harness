# 保护不存在路径：聚焦 delta 审查

日期：2026-11-01。审查者：`/root/p3_runtime_scope`。范围仅为 p3-run.verify、reference.restore_protected 的不存在路径处理及新增合成/校准控制。逐文件源码 SHA 见 `reviewed-files.json`。

结论：**未发现具体阻断，可以按当前 delta 继续冻结准备。** 本次未修改代码、读取新仓业务/隐藏答案、操作 Docker 或调用模型。

- `p3-run.verify` 仍先核对完整输入 inventory、独立方法复核与隐藏参考绑定；允许受保护路径当前缺失，并未取消已有 `_test.go` 必须被覆盖保护的检查。路径仍经过既有安全相对路径和根边界核对。冻结 inventory 明确绑定了该路径不存在，新增文件会改变输入而被拒绝。
- `restore_protected` 只在独立参考副本中恢复原输入状态。原路径不存在时删除副本中候选私增的文件/目录；原路径存在时原恢复逻辑不变。`protected_changes` 在删除前比较原树与候选树，所以不能把原本禁止的候选新增路径洗成通过。
- 隐藏参考仍由预冻结 source/SHA 单独核验，然后只注入 oracle 副本；缺失保护路径不要求提前建立可见占位文件，没有把 oracle 内容放入生成根。

新增负对照由 `recheck.py` 运行，详见 `evidence.json`：候选在保留的 hidden_test.go 路径私自建立文件、或建立带 fake.txt 的目录，两种都判 `fail / protected_material_changed`；参考副本恢复 absence 后正确部署冻结合成 oracle；原候选仍保留其私增内容，未被修改。

普通 Python 回归：20 项收集，19 项通过、1 项实际 Docker 校准按 opt-in 跳过，耗时 0.259 秒。日志保存于本目录。新增正对照覆盖 absent 保护路径正常通过冻结核验和参考；本次未重跑实际 Docker 校准，其结果应由主流程另行记录。
