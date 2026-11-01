# P2 受控故障协议 v0.1.0

本文件定义工程机制实验。正式执行前提交源码，以干净提交编译固定测试驱动，再冻结 `protocol.json` 中的源码提交、完整二进制摘要、模型脚本 Profile、Docker image/context/engine、24 个分组及预期。本文件本身不表示已经执行或验收；实际冻结身份和结果见正式报告。

## 工作负载与范围

使用生产 `agent.Loop`、`stepresume.Start/Resume`、`budget.Model`、`repotools`、writer 锁和 Docker 执行层。受控模型以固定三轮完成 `value.txt: zero → one → two`，第一轮在写入后读取中间结果；Docker 分组额外运行受保护的真实 Go 测试。模型每次返回 6 input / 4 output / 10 total 的**合成计量单位**，每次响应前延迟 25 ms。Profile 预留为 128+32=160 合成单位，默认累计预算 8 次准入、2,000 单位，Loop 上限 8 模型尝试、8 工具尝试；边界分组另行收紧。

这是受控模型，不访问付费模型。`known_tokens` 等账本字段在本实验中是合成单位；按 1 unit/百万单位的固定模拟单价折算成本仅用于复算调度差异，实际模型费用为零。墙钟包括真实进程启动、检查点、快照、容器、故障触发、恢复和工具执行，也包含人为模型延迟及容器故障等待，不能解释为真实供应商的延迟分布或经济收益。真实模型 token/费用收益仍需单独的有界协议和用户授权，不沿用 P1 费用授权。

每行预定三个独立臂，顺序 N、S、R，共 24×3=72 个臂。N 无注入、使用相同检查点机制；S 注入后从已提交 step 恢复；R 注入后恢复初始文件树和初始消息、从头执行。R 是测试专用宿主对照，**读取最新磁盘账本、继承累计占用及原期限，扣除已有模型/工具尝试上限**，不通过新 `Start` 清零费用。R 后半段使用原 `Loop.Run`，不再支付逐步检查点开销；这一条件对 R 有利，不隐藏它。

每臂开始时设置固定绝对期限：一般 2 分钟，B4 为 5 秒；恢复和重跑不延期。执行串行，不并发跑其他模型或测试批次。工作区和输出为全新目录，来源材料不覆盖。文件恢复保留备份。错误与未触发项保留，不因预期未满足而补跑；父进程中断后，以冻结清单保留未开始分母，任何后续补充需另立批次并披露偏离。

## 冻结分配与预期

`complete` 要求正常提交、最终内容为 two、受保护内容未变及资源静止；`budget_stop` 为正确停止且无超限准入；`unsupported` 是无幂等依据的外部副作用被拒绝，不能算恢复成功。所有状态还须满足来源保全、逐调用预算守恒及磁盘权威账本一致。未触发、异常、材料不足均为未知或失败，不改成成功。

| ID | 类别/注入点 | N | S | R |
| --- | --- | --- | --- | --- |
| L1 | 已准入模型请求，脚本返回前强杀 | complete | complete | complete |
| L2 | 模型已产生回复，返回预算包装层结算前强杀 | complete | complete | complete |
| L3 | 模型已结算，回复检查点暂存尚未提交 | complete | complete | complete |
| L4 | 同一未完成模型位置在恢复中再强杀一次 | complete | complete | complete |
| T1 | 只读工具执行前强杀 | complete | complete | complete |
| T2 | 第二次写入开始前强杀 | complete | complete | complete |
| T3 | 第二次写入已发生，结果尚未持久化 | complete | complete | complete |
| T4 | 外部计数副作用已发生，无幂等依据 | complete | unsupported | unsupported |
| C1 | 首个工具结果检查点临时 JSON 半写 | complete | complete | complete |
| C2 | 检查点名字已发布、head 未提交 | complete | complete | complete |
| C3 | 新 head 已同步为临时文件、尚未替换 | complete | complete | complete |
| C4 | head 已替换、父目录同步尚未完成 | complete | complete | complete |
| D1 | 精确 kill 首个执行中容器，再杀 worker | complete | complete | complete |
| D2 | 杀 worker 遗留活容器，恢复时精确清理 | complete | complete | complete |
| D3 | 精确 rm --force 容器，再杀 worker | complete | complete | complete |
| D4 | 第二个必需构建配置的容器被 kill，再杀 worker | complete | complete | complete |
| P1 | 首个工具结果已提交、批次尚有工具 | complete | complete | complete |
| P2 | 第一批工具结果完整提交后强杀 | complete | complete | complete |
| P3 | 最终提交检查点完成、终态收据尚未发布 | complete | complete | complete |
| P4 | 首次中断后，新恢复代次首个检查点半写 | complete | complete | complete |
| B1 | 累计调用上限 2；在途请求后达到上限 | budget_stop | budget_stop | budget_stop |
| B2 | 累计 token 上限 190；未知预留阻塞重发 | complete | budget_stop | budget_stop |
| B3 | 工具尝试上限 2；批次完成后停止 | budget_stop | budget_stop | budget_stop |
| B4 | 已完成首个工具后暂停至原绝对期限到达 | complete | budget_stop | budget_stop |

L4、P4 的 S/R 都先经历相同的第二次中断前缀，再比较最终处置。P3 两个臂均采纳已完成终态，不为对照重跑已提交结果。B3 中 S 可以用剩余模型额度进行最后响应，R 剩余工具额度为零时直接停止；分别记录尝试数，不能将差异当作额外模型准入或费用。

Docker 使用固定归属 registry、image、只读 workspace mount 和精确完整 container ID。故障注入器在目标命令前添加 `sleep 60` 等待，使容器 Running 状态可观察；外部 kill/remove 属于预定故障，随后在工具结果发布前暂停并杀 worker。D2 直接杀 worker 留下容器。恢复清理必须在原 host→session 双锁内，静态核验 owner/image/mounts，再实时 reconcile，失败不猜测删除。D4 工具含两个必需配置，中断后工具整体重试会重做第一个配置，这是工具粒度边界。

C4 只证明同一宿主存活时的进程强杀处理；本实验不模拟整机掉电。新 JSON 孤立文件和半写文件保留，只有合法 head 链可授权续跑。

## 判定、分母与复算

- 主分母为全部预定 24 组 S；另报原始 24 组 R 和全部 72 个臂的完成、预算停止、不支持、失败/未知及未开始数。
- 预登记支持组为 19：排除 T4 和 B1–B4。其内 P3 为终态重入，单列 1 组；实际需要继续执行的支持组为 18。条件成功率不能替代全部分母的原始成功率。
- 收益逐组比较累计及故障后的增量：模型准入、模型/工具本地尝试、已知合成单位、reserved+unknown 保守占用、模拟成本和墙钟。终态重入、预算停止、不支持不混入实际重跑收益均值。真实调用准入与本地尝试分开。
- 不把各代累计账本相加。父进程核对最终磁盘账本；R 的只读 audit view 须绑定原 source、恢复 seed、初始树、消息和 deadline 并可重算，不能冒充已激活账本。完整成功臂要求准入数与累计模型尝试数一致。
- 前缀中已结算调用逐项保持；reserved 转 unknown，未知不退款；所有原 call ID、输入摘要、Run 归属和累计限额保留。新请求有新 ID。受保护内容或资源核对失败时，预算停止/拒绝也不算达到预期。
- `source.json` 保存中断后账本、head、代次及来源文件摘要。历史 checkpoint、ledger、trace、resource intent/dispatch/created 的字节保留；S 允许 head 推进，R 不允许。新增清理收据不伪造原收据。
- `checkpoint_bytes` 是最终保留的 checkpoint 文件字节数（包括孤立/半写文件），不是实际写入 I/O 总量。

独立复核检查最终账本、故障证人、资源观察及来源摘要，不仅信任 worker 的状态文字或父进程布尔字段。所有失败和未知按原始材料解释，不要求恢复呈现正收益。

## 构建与执行

开发校准与正式结果分开。干净提交后：

```sh
go test -c -o runs/p2-driver-v0.1.0 ./internal/stepresume
HARNESS_P2_FREEZE=/absolute/path/to/new-freeze runs/p2-driver-v0.1.0 -test.run '^TestP2Freeze$'
HARNESS_P2_PROTOCOL=/absolute/path/to/new-freeze/protocol.json HARNESS_P2_OUTPUT=/absolute/path/to/new-output runs/p2-driver-v0.1.0 -test.run '^TestP2Formal$' -test.timeout=30m -test.v
```

固定驱动的 SHA 必须与协议一致；正式输出根目录及每个臂独占创建。原始材料保存在本地 `runs/`，汇总与可复算摘要再导出 Git 文档。`HARNESS_P2_CALIBRATION` 仅用于另建保留材料的开发校准，不是正式验收数据。
