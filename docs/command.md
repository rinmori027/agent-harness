# 日常开发与运行

以下命令从项目根目录执行。根模块要求 Go 1.23+；固定场景此前使用 Go 1.26.5 验证。需要本机 Git，Docker 集成需要预先准备镜像。当前阶段见[开发入口](README.md)。

## 固定场景检查

```sh
./scripts/verify-rpcx-t1-t2.sh
```

无需模型或 Docker，运行五个固定候选并核对预期。报告写入新建的 `runs/` 子目录；详细检查含义见[rpcx 场景](../scenarios/rpcx/README.md)。

## 核心机制测试

```sh
env GOPROXY=off GOSUMDB=off GOWORK=off GOTOOLCHAIN=local GOFLAGS=-mod=readonly go test ./internal/agent ./internal/budget ./internal/recovery ./internal/stepresume ./internal/execution ./cmd/harness
```

默认不访问真实模型或开启真实 Docker 集成；部分测试启动本机模拟 HTTP 服务或自有辅助进程。修改其他模块时测试对应包，场景专项验收见各模块 README 和[阶段命令参考](archive/command.md)。

较广的源码回归可使用 `go test ./cmd/... ./internal/... ./scenarios/... ./scripts/...`。本地 `runs/` 含历史候选、临时驱动与归档源码，直接运行 `go test ./...` 会把这些材料纳入搜索，不能作为源码回归命令。

## 单任务入口

```sh
go run ./cmd/harness --help
```

当前支持单任务、`step`、`batch`、`audit`、`replay`、`failures`。单任务生成读取终端中的 `DEEPSEEK_API_KEY`、`DEEPSEEK_MODEL`，不会自动加载 `.env`；默认使用 Docker。可用参数以 `--help` 为准。

## 受预算约束的批次入口

先检查[配置示例](../examples/rpcx-l2-batch.json)：

```sh
go run ./cmd/harness batch --config examples/rpcx-l2-batch.json --check
```

该命令不读密钥、不联网、不创建运行目录；它检查配置结构，不认证实际输入内容或执行环境。

真实生成前，填写实际模型、预算、时限和全新输出目录；相对路径基于配置文件目录。示例不是冻结实验协议，纳入清单摘要须与当前实现匹配。先核对配置，再选择操作：

```sh
mkdir -p runs
go build -o runs/harness ./cmd/harness
```

仅查询模型能力，读取密钥并联网，但不生成代码：

```sh
runs/harness batch --config runs/my-batch.json --probe-model
```

实际生成，会消耗模型额度并发送仓库内容与工具交互；使用另一份配置和新的输出目录：

```sh
runs/harness batch --config runs/my-run.json
```

`runs/my-batch.json` 和 `runs/my-run.json` 需自行按示例准备，不随仓库提供。两级预算控制调用次数和 token；不是金额账单上限。批次审核入口为输出目录下的 `campaign/summary.md`。字段、能力准入与返回码详见[批次参考](archive/command.md#受预算约束的批次入口)。

## 只读审计已有 Campaign

停止原写者后，选择全新、位于源目录之外的输出目录：

```sh
runs/harness audit --campaign /absolute/path/to/campaign --output /absolute/path/to/new-audit
```

使用前按上文编译二进制。审计不需要模型或 Docker，只核对已记录材料；通过不代表候选正确，也不授予恢复权限。接口与结果见[audit](../internal/audit/types.go)。

## 按需查阅

- 模型与仓库工具：[Agent](../internal/agent)、[预算](../internal/budget/README.md)、[执行](../internal/execution/README.md)。
- 已有恢复 Go API：[recovery](../internal/recovery/README.md)；当前是受控整代重跑。
- 旧交付包复验：[历史演示](archive/DEMO.md)，归档和 `runs/` 不随 Git 提供。
- 场景校准、故障测试及完整参数：[阶段命令参考](archive/command.md)，使用前核对对应代码和材料。

## Step 生成与恢复

`step` 使用已有独立工作区；配置示例见 [step-session.json](../examples/step-session.json)。示例工作区故意尚未满足测试，任务只需修改 `hello.txt`，保留受保护的 Go 测试。先复制工作区：

```sh
mkdir -p runs
cp -R examples/step-workspace runs/step-workspace
go build -o runs/harness-step ./cmd/harness
runs/harness-step step --config examples/step-session.json --check
```

`--check` 不读密钥、不联网、不创建输出或运行容器，只核对本地结构和材料；它不证明当前模型能力或资源静止。相对路径按配置文件所在目录解析。运行前填写实际模型/额度、未来的绝对 `deadline` 和全新的 `root_directory`；示例不是已授权的付费实验协议。

实际生成读取 `DEEPSEEK_API_KEY`，查询模型能力并受累计预算约束地发起生成；启用 `go_check` 时仅支持预先准备的固定 Docker 镜像。仅文件工具可设置 `execution.go_check=false`。

```sh
runs/harness-step step --config examples/step-session.json
```

原写者已停止后，使用同一份配置和同一二进制恢复。必要时允许精确清理该 session 的已登记 Docker 资源：

```sh
runs/harness-step step --config examples/step-session.json --resume
runs/harness-step step --config examples/step-session.json --resume --cleanup-resources
```

恢复从已提交的工具位置继续，保留已知及未知占用和原绝对期限；预算耗尽正确停止。普通 `--resume` 在具有终态收据时只返回历史结果，不重新生成。输出位于 `root_directory/session`，宿主描述符、原模型能力材料、重验证据及资源收据在其父目录。

已返回的模型传输失败（如HTTP响应截断）可在操作者明确授权新增调用后显式恢复；CLI参数本身不代替实验所需的模型/费用授权：

```sh
runs/harness-step step --config examples/step-session.json --resume --retry-model-error
```

只有新版记录的、无可用回复/usage且没有预算/trace本地错误的传输失败可进入该路径，不根据历史错误文本猜测。它从已提交工具之后继续，用新代/新调用消耗剩余额度，原未知占用不退还；原失败收据/账本/trace保留，新代绑定原收据。原截止已过、工作区或资源不安全、累计上限耗尽时不能靠该参数继续。普通失败、鉴权/协议错误、工具错误和正常完成不会被重新生成。

实际运行的本地输入捕获、能力查询、后端初始化和agent执行均受原截止约束：比较绝对UTC和创建限时上下文时的剩余elapsed时间，较早到期者停止新工作。UTC跳变在下一次取消检查或进程获得调度后约100ms的观察周期识别；暂停宿主期间无法执行取消，不响应ctx的系统调用也不受合作式取消保证。清理及持久化收尾可以在截止后继续；已过期终态的检查/精确清理使用独立最多30秒的控制上下文，不延长生成deadline。

输入/只读材料、二进制、原模型配置或执行环境漂移会拒绝恢复。当前模型重验采用完整 metadata 响应摘要一致的保守口径，因此无关字段变化也可能阻塞；重验另存证据，不覆盖原 Profile 时间。不要在中断后重编译覆盖原二进制，也不要调整 deadline 或预算来重试原 session。具体状态、部分发布和无法自动恢复的边界见 [stepresume](../internal/stepresume/README.md)；旧 [recovery](../internal/recovery/README.md) API 仍是整代重跑。


## P2 故障实验与只读核算

[受控协议](experiments/p2-faults-v0.1.0/protocol.md)定义24组三臂实验。源码检查和校准通过后，先提交、编译固定驱动，再按协议冻结与运行；正常 `go test` 不执行正式批次。

```sh
go test ./internal/stepresume -run '^TestP2(Restart|DriverCalibration|LiveTransportCalibration)' -count=1
HARNESS_DOCKER_TEST=1 go test ./internal/stepresume -run '^TestP2DockerDriverCalibration$' -count=1
go test -c -o runs/p2-driver-v0.1.0 ./internal/stepresume
```

对已完成批次使用**同一冻结驱动**，将审计写到来源之外的新目录；它不运行模型/工具或清理容器：

```sh
HARNESS_P2_AUDIT=/absolute/completed-run HARNESS_P2_AUDIT_OUTPUT=/absolute/new-audit runs/p2-driver-v0.1.0 -test.run '^TestP2Audit$' -test.timeout=10m
python3 -B scripts/p2-report.py --run /absolute/completed-run --audit /absolute/new-audit --output /absolute/new-report
```

独立Python核算保留固定分母、逐调用账目与来源摘要，未提供实时Go审计时不会标组合验收通过。真实模型补充使用[单独六臂提案](experiments/p2-live-v0.1.0-proposal.md)，需要新增模型/费用明确授权；受控模型数据不能替代真实token或费用证据。

真实六臂写者结束后，以单独核算器读取实际账本和每个供应商响应见证，输出到新目录：

```sh
python3 -B scripts/p2-live-report.py --run /absolute/live-run --freeze /absolute/live-freeze --output /absolute/new-live-report
```

该命令不访问网络或模型；它保留全部六臂，分别报告预算未知占用、可见供应商usage、冻结峰价估算与真实墙钟，不把辅助usage见证用于退款，也不把估算当账单。

## 离线回放与失败归因

新 Runner Run 自动写入 `trace.jsonl`。回放只读现存材料，使用记录的模型/工具结果驱动生产循环，验证输入与预算并重新聚合质量判定；不调用模型、不执行仓库命令，不需要 Docker 或密钥。

```sh
go run ./cmd/harness replay --run <run-directory>
```

预算 Run 默认向祖先目录查找 `budget/budget.json`；只复制了 Run 时，用 `--ledger <archived-budget.json>` 显式提供原账本。不会跟随记录中旧机器的绝对账本路径。JSON 输出区分本地模型尝试、实际准入、拒绝、已知 token、预留和未知占用；无价格依据时 `cost=null`。未绑定预算的 Run 不能声称已核账本。

完整历史 Completed 对话可进入 `legacy-completed` 模式，逐请求摘要与原账本认证工具定义；缺失的 finish reason 明确标为成功控制流推导，工具时间保持未知。旧失败/截断记录、损坏或不完整 trace 会拒绝完整回放，不把原 verdict 直接当作结果。材料与支持边界见 [P0 设计](worklog/2026-10-31-p0-trace-replay.md)。

```sh
go run ./cmd/harness failures --run <run-a> --run <run-b>
go run ./cmd/harness failures --run <run-a> --run <run-b> --json
```

表格显示主因、计数、占全部 Run 和终态未成功数的比例；未完成单列，零分母 N/A。JSON 另列每 Run 和次要失败检查。重复目录或缺失终态报告会报错，不删减分母。归因描述原记录中的运行/质量结果，不代表独立真值评测。

源码离线回归：

```sh
go test -race -timeout 20m ./internal/trace ./internal/agent ./internal/budget ./internal/repotools ./scenarios/rpcx/runner ./cmd/harness
```

包括自有辅助进程强杀后的记录读取，默认不访问模型或开启 Docker 集成。五个历史 Run 的路径、复验结果与数据限制见 [P0 离线验收](experiments/2026-10-31-p0-offline-replay.md)；原 `runs/` 材料不随 Git 提供。

## P3 未见样本评测准备

选仓及被测边界见 [P3 登记](experiments/p3-unseen-v0.1.0/selection.md)，九槽位执行口径见[正式协议](experiments/p3-unseen-v0.1.0/protocol.md)，独立宿主说明见 [p3-eval](../scripts/p3-eval/README.md)。协议 tag 为 `p3-freeze-v0.1.0`，原始材料在本地 `runs/p3-freeze-v0.1.0-2026-11-01`；本轮[明确授权](experiments/p3-unseen-v0.1.0/authorization.json)已取得，唯一生成批次为 `runs/p3-formal-v0.1.0-2026-11-02`，不得复用或重跑。

```sh
go build -o runs/p3-eval-v0.1.0 ./scripts/p3-eval
go test -race ./scripts/p3-eval
python3 -B -m unittest discover -s scripts -p 'test_p3_*.py' -v
```

新目录中运行一个已准备的独立参考检查：

```sh
runs/p3-eval-v0.1.0 check --config <absolute-reference-request.json> --output <new-absolute-evidence-directory>
```

请求字段为 `workspace`、`read_only_dirs`、`kind`（build/test）、`timeout_seconds`；保持固定断网 Docker 和现有执行限额。正常测试失败的宿主退出码也是 0，必须读取 `report.json.passed` 和原日志；初始化、资源或其他宿主错误非零，没有完整报告时保留未知。

本轮调度器的只读核验为：

```sh
python3 -B scripts/p3-run.py --check --freeze runs/p3-freeze-v0.1.0-2026-11-01/protocol.json --freeze-sha256 bf9f75349ab75c3d21847c8568915b57857eb2bd295eec607237a61a28662736
```

此命令不读密钥、不调用模型。正式生成没有重试/恢复入口，任何旧 P1/P2 授权均不适用。

## P1 实验准备与汇总

生成四仓、三组、三次重复的草案、实际初始提示/工具清单和方法复核模板。v0.2 默认使用自动参考＋独立智能体复核，人工仅处理歧义或争议。输出目录必须不存在；此入口不读取模型凭证、不查询供应商或启动 Docker。

```sh
go run ./cmd/harness ablation prepare --output runs/p1-preparation
```

`protocol.draft.json` 故意留空待测的模型能力来源和 Docker 引擎身份，不能作为已冻结或获准付费的协议。`generation-definitions.json` 可检查 A 的最小任务信息及 B/C 相同的完整生成配置；动态预算通知按同一 `final-response-v1` 策略生成。`task-reviews.template.json` 默认四项 pending，实际方法记录由独立审查者按[新复核口径](experiments/p1-baseline-v0.2.0/protocol.md)产生，助手整理绑定记录，不要求用户填写 JSON。

查询供应商同源 `/models` 元数据和本机 Docker 身份，不发送模型生成请求。该命令需要环境中的 `DEEPSEEK_API_KEY`，不在输出中保存密钥；模型元数据、声明上界及原始响应保存到新目录。

```sh
go run ./cmd/harness ablation probe --draft runs/p1-preparation/protocol.draft.json --price docs/experiments/p1-baseline-v0.1.0/price-basis.json --output runs/p1-probe
```

正式冻结和启动使用同一个已构建的二进制，以便核对实际执行字节。运行相关源码需先提交；无关文档和人工复核文件的编辑可以继续。冻结还包含 Git HEAD、源码完整清单、模型原始响应、参考身份及 12 份实际初始提示/工具。

```sh
go build -trimpath -o runs/p1-harness ./cmd/harness
runs/p1-harness ablation freeze --probe runs/p1-probe --output runs/p1-freeze
```

冻结目录中的 `task-reviews.template.json` 与 `authorization.template.json` 默认 pending，不能执行。独立智能体完成逐仓方法复核且模型/费用上限获明确授权后，宿主整理真实记录并按冻结清单启动一次预定批次。方法记录包含 `actor_kind=agent`、实际 reviewer、原始 `record_path` / SHA、完整 Task pins 及证据，启动还会重读原始审查记录和被审读的源文件：

```sh
runs/p1-harness ablation run --freeze runs/p1-freeze --reviews <actual-task-reviews.json> --authorization <actual-spending-authorization.json> --output <new-experiment-root>
runs/p1-harness ablation reference --freeze runs/p1-freeze --experiment <experiment-root>
```

启动核对冻结字节、真实 Docker engine/image/resources、当前模型声明及全部预算授权，之后串行执行预定项；不自动重试。参考命令不读取模型凭证，在新的独占参考目录评测所有固定候选，包括未放行和未正常提交者。每候选的独立智能体复核保存为 `review.json` 及 `review-provenance.json`，后者绑定 agent、上下文说明、原文摘要和实际审读候选文件；缺复核保持未知。原自动结果独立保存；仅因参考支持范围失败且缺少规范反例时记 `reference_dispute`，主结论为 unknown。字段校验不能证明作者身份或统计独立性，真实性依据实际编排记录，不将 agent 来源冒充人工。

已有实验可只读核对 trace、预算、固定候选与独立参考，再输出 JSON、CSV、Markdown：

```sh
go run ./cmd/harness ablation report --experiment <p1-root> --output <new-report-directory>
```

汇总保留全部预定尝试、零分母及未知项，不修改原收据或人工复核。生产 `replay` 继续只处理普通 Run；实验 Go API 的 `runner.ReplayExperiment` 认证专用实验收据。运行、参考评测与聚合的 Go API 分别为 `ablation.Run`、`ablation.EvaluateAll`、`ablation.Collect`。准备、模型元数据查询、冻结及容器校准均不等于正式实验已启动或 P1 已验收。

离线机制验证使用受控模型和执行替身，不代表三组迁移效果：

```sh
go test -race ./scenarios/rpcx/l2/ablation
go test -race ./scenarios/rpcx/runner -run '^TestExperiment|^TestDescribeExperiment|^TestReplay' -count=1
go test -race ./cmd/harness -run '^TestAblation' -count=1
```
