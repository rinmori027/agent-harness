# P3 实验宿主

本目录是独立评测接线。P3 正式轮次使用冻结的 `p2-complete` 生产运行时；当前开发版本的通用可靠性修复另见[工作记录](../../docs/worklog/2026-11-02-postp3-reliability.md)，不能回写冻结结果。样本、分母和边界见 [P3 登记](../../docs/experiments/p3-unseen-v0.1.0/selection.md)。工具不是完整系统的新仓适配层，也没有新增迁移门禁。

构建：`go build -o runs/p3-eval-v0.1.0 ./scripts/p3-eval`。

- `snapshot <directory>`：复用既有 step 快照，返回包含权限/目录的树摘要、逐文件 SHA 和大小；拒绝链接/特殊文件，不输出源码。
- `admission <target.json> <proposed-output>`：先核对 Target 描述是否合法，再实际调用冻结 `runner.ValidateTarget`。不支持是正常 JSON 结果，不能把格式错误冒充支持边界证据。
- `check --config <request.json> --output <new-absolute-directory>`：固定已有 Docker Executor，断网、2 CPU、2 GiB、128 pids、原镜像，执行 build 或 `go test -json`，保存请求、原 stdout/stderr、结果、拥有者注册表及锁内的实时资源核对。正常测试失败仍落报告且宿主返回 0；判定读取 `report.json.passed`。宿主/资源错误非零；不存在的终态报告保持未知。输入树在执行前后必须一致。配置为 `workspace`（绝对路径）、`read_only_dirs`（依赖根）、`kind`（build/test）、`timeout_seconds`（1–300）；总截止包括输入捕获和后端初始化。
- `resources <stopped-step-host-root>`：持原宿主/会话锁，只读核对 Docker 后端及原拥有者注册表，实时检查资源已停止。绝不恢复 agent、准入或清理未知资源。
- `audit-budget <ledger.json>`：调用既有账本完整性核验，输出合法账本，供独立报告器复算；不创建或恢复账本。
- `audit-session <stopped-step-host-root>`：持原宿主/会话锁，核对原 host 绑定、唯一 generation、完整检查点链、Continuation、逐检查点预算继承、终态收据及当前工作区。使用冻结 v1 格式的只读视图，不调用 Start/Resume/Recover/Activate；正常完成的工作区必须与终态检查点一致。失败收据的未提交工作可以不同，另行记录。
- `audit-check <completed-reference-check-root>`：核对原请求、报告及原 stdout/stderr、实际测试树、唯一命令的创建/移除证据和挂载，再实时只读检查资源停止。记录消失、变化或来源不一致时拒绝。
- `discover --model <name> --max-output-tokens <limit> --output <new-directory>`：仅同源模型能力 GET，保存原始元数据与 Profile。密钥从环境读，未调用生成 API。

`scripts/p3-run.py` 是一次性九槽位生成调度器。正式协议尚未冻结时不能执行。`--check --freeze <freeze.json> --freeze-sha256 <sha>` 只核验本地冻结材料，不读凭证或调用模型。它检查源码/二进制/原始准备材料、独立方法复核、隐藏参考、输入字节及权限、固定顺序和预算。执行必须提供与本轮协议摘要、模型和具体额度绑定的用户授权回执，不沿用历史额度。

调度器每槽位复制独立输入并固定绝对截止；先发布命令意图，再启动原二进制，保留开始/终止收据及日志。没有重试/恢复入口。数据不支持、配置拒绝、未启动和未知均保留；中断、元数据漂移或资源无法确认时停止余下派发。元数据在免费预检与 runtime 内部 GET 之间仍可能变化，运行后发现即记录偏离并停止余下项，不宣称能固定供应商内部版本。

`scripts/p3-reference.py --freeze <freeze.json> --freeze-sha256 <sha> --run <absolute-generation-root> --output <new-absolute-reference-root>` 在生成调度已终止后，对全部九槽位各首次独立验证。它核对原请求/资源终态，另拷候选及固定只读依赖，复原受保护测试并添加预冻结隐藏参考；候选原树不变。修改受保护材料是独立失败证据；跳过或未执行的原测试/隐藏测试不能得到通过。设施错误保留未知，错误测试或编译保留失败；一次自动参考通过仍须后续独立候选复核。中断后不得重用原输出目录或重跑已开始候选。

`scripts/p3-report.py --freeze <freeze.json> --freeze-sha256 <sha> --run <absolute-generation-root> --reference <absolute-reference-root> [--reviews <actual-candidate-reviews.json>] --output <new-absolute-report-root>` 汇总 JSON/CSV/Markdown。账本先经独立 Python 逐调用复算，再经原 Go 校验；每槽位只计唯一完整身份（campaign/run/call），不能把各自的 `call-1` 当同一调用。正常完成不等于正确；只有独立参考及候选复核一致通过才记已确认成功，争议保留未知。候选复核必须绑定候选清单、参考结果及实际证据 SHA。

报告重新捕获当前候选，并通过上述只读审计核对终态、原模型请求、实际参考树/命令/报告/日志、测试事件清单及复核证据。参考树必须等于候选＋复原的冻结保护材料＋冻结隐藏测试，不能拿无关测试的通过替代。真值证据损坏变为未知，已经合法核算的调用/费用保留。方法回执同时绑定可见材料与隐藏参考及部署清单，隐藏参考单独修订也必须重新复核。参考宿主/资源未知后停止余下新检查，九槽位保持。

报告保留三个仓库接入证据和成本、九个生成槽位、未启动及缺账本、零分母、自动参考与复核后的判定。已结算 token/峰价估算与在途/未知保守占用分列；缺失账本不能记成零，另列预算范围内的费用上界，供应商账单仍未知。报告的 `candidate_reviews_complete`、`all_budgets_observed` 和 `audit_errors` 是核验信息，不自动宣布 P3 验收。源码/输入变化时只读冻结核验会拒绝，不能通过重算 freeze 覆盖原实验。

验证只用合成材料：

```sh
go test -race ./scripts/p3-eval
python3 -B -m unittest discover -s scripts -p 'test_p3_*.py' -v
HARNESS_DOCKER_TEST=1 go test ./scripts/p3-eval -run '^TestP3DockerReference' -count=1 -v
HARNESS_P3_CALIBRATION=1 python3 -B -m unittest discover -s scripts -p test_p3_calibration.py -v
```

Docker 对照真实执行一次错误测试和一次正确测试，核对失败反例、输入不变及容器停止；超时对照用模拟 Docker 命令验证初始化也受总截止约束。Python 对照核对九槽位、独立副本、不支持/资源未知的分母保留、授权先于密钥及派发、原子的新证据路径、真实子进程失败/超时；不请求远端模型。

独立参考控制另检查：隐藏测试未执行时保持未知；候选篡改受保护测试时判失败、恢复原测试用于行为验证且不改候选；缺少生成终态/资源证据时不启动参考；失败反例保留。均为合成材料和模拟宿主，不替代新仓的正式参考执行。

保护路径沿用原 Go 工具语义，也可以指向初始不存在的保留文件。冻结清单记录其缺席；候选新增该路径仍是保护违规。独立参考先恢复原本的缺席，再在副本中部署冻结隐藏测试，不提前把隐藏测试放到生成输入。

端到端校准使用原固定 P2 CLI、仅 localhost 模拟模型、真实 Docker 文件工具/参考和报告，测试当前候选变动或参考原日志删除后拒绝成功且保留已知用量，全部只读审计不会再请求模型。它不调用付费 API、不计入九次正式生成；默认需显式 opt-in。

## P3 后参考与诊断修订

当前开发版保留测试事件中的构建/包级失败，只有实际命名测试失败或冻结保护/模块身份违规才直接提供候选fail证据。隐藏参考编译/setup非零且没有实际断言反例时，记 `unknown/reference_compile_or_setup_failure`；无构建/断言证据的非零退出记 `reference_execution_failure_without_test_counterexample`。这不能替代候选自己的构建归因，也没有自动改写隐藏import或加入兼容模块。更多合法形状需要在下份协议中预冻结独立参考及负对照。

报告器将未启动参考的缺少候选摘要记为 `reference_candidate_binding=missing`，保留缺失诊断；已存在的摘要不相等仍拒绝。缺失项可核验真实独立复核，但仍须绑定当前候选清单、原参考结果及全部证据，行为验证缺失不能变pass。历史报告的原flags不修改。实际离线Go的合法/v2、旧路径参考setup失败、新准备兼容参考通过及不改候选对照见[回归材料](../../docs/experiments/postp3-reliability-v0.1.0/evaluation/NOTES.md)。

当前开发调度器的子进程等待采用绝对wall与elapsed较早超时，并每100ms重查，避免仅靠平台monotonic计时遗漏睡眠/墙钟前跳。新finished收据保留兼容的 `wall_ms`（原monotonic口径），另存 `utc_elapsed_ms`、`clock_delta_ms` 和 `timeout_basis`；不能把历史收据补成新格式，也不能由时差自动推定故障原因。取消后的信号/精确资源清理仍是另行有界收尾。
