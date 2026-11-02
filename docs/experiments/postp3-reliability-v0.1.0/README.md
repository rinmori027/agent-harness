# P3 后可靠性回归材料

[结果与限制](../2026-11-02-postp3-reliability.md)及[设计/工作记录](../../worklog/2026-11-02-postp3-reliability.md)说明本轮范围。这里是新的开发证据，不回写P3冻结实验、不计入其九槽位。

- [resources](resources/NOTES.md)：Docker进程组红绿对照、后端未知保守停止、精确归属回收及真实新容器证据。
- [evaluation](evaluation/NOTES.md)：参考编译/setup归因和缺失/不同摘要诊断，真实离线Go合法形状对照。
- [independent-review](independent-review/FINAL-REVIEW.md)：截止/取消/新代来源/观察超时独立审查，原红反例与修后控制均保留。
- [eof-review](eof-review/NOTES.md)：真实预算权限失败混入EOF的独立探针，修前重试与修后拒绝证据。
- [host-time](host-time/NOTES.md)：后补历史Sleep/DarkWake记录及因果边界。
- [runtime](runtime)：实际命令日志与最终历史材料核验；失败/中间日志也保留，最终结果以报告列出的命令为准。

独立审查是共享文件系统下的不同上下文智能体，不称人类认证。Go单文件探针以 `.go.txt` 等字节归档，避免被当作项目包；[导出映射](review-exports.json)绑定原路径与副本。完整新证据与稳定源码由[文件索引](artifacts.json)核验，索引自身不包含在自身中。旧审查中“待检查”等是当时状态，最终命令收据和报告另行证明收尾。没有付费模型实验，所有HTTP模型控制仅localhost；未启动下一阶段。
