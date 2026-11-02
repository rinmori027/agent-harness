# P4 沙箱保护验证

通过生产 `execution.Docker.Run`、资源归属/实时核对和 `repotools` 文件及 `go_check` 工具执行十三个有界用例；不调用模型。[协议](../../docs/experiments/p4-sandbox-v0.1.0/protocol.md)和[开发修订](../../docs/experiments/p4-sandbox-v0.1.0/amendment-01.md)固定威胁模型、对照、资源、判据及未知处理。

需要本地固定 `execution.DefaultImage`、可用 Docker、cgroup v2，引擎至少 4 GiB 内存/2 CPU。实际压力顺序执行；不要与其他压力测试并发。宿主、镜像和 daemon 可信，输入目录没有外部并发写者。

```sh
mkdir -p runs/p4
HARNESS_P4_TEST=1 HARNESS_P4_ARTIFACTS="$PWD/runs/p4/NEW" \
  go test ./scripts/p4-eval -run '^TestP4SandboxAcceptance$' -count=1 -timeout=10m -v
python3 -B scripts/p4-verify.py runs/p4/NEW --repo "$PWD"
```

输出目录必须不存在；全部命令与结果新写入，不覆盖旧轮。默认 `go test ./scripts/p4-eval/...` 只运行清理判据单元测试，真实验收明确跳过，不能据该默认命令声称十三项通过。`probe` 是交叉编译到 Linux 的测试夹具，只有测试容器可执行；不要将压力探针用于宿主。

- 命令 JSON 保存请求、挂载输入摘要、实际 backend/结果、输出和 ContainerID；对应 resources 收据保存逐次实时静止核对。
- 两个合成网络对照容器与 internal 网络单独记录 CLI intent/result；确认删除要求具体资源 ID 的 not-found 响应，任意 daemon 错误不算消失。
- 每个用例独立 JSON，汇总保留全部十三项。资源未知则后续用例停止并保留 unknown；无结果/跳过不算通过。用例检查失败也可能来自设施问题，须分析实际输出，不能一律称越权成功。
- P4-13 的第二次 `go_check` 是预定失败对照，工具返回 IsError=true 才符合预期；不增加十三项分母。两个源码快照和挂载摘要绑定实际执行夹具。
- 测试适配器仅加资源 owner、证据记录和核对；使用原后端和工具。它不是完整模型/step session 实验，不验证通用迁移收益。

只读核验归档证据（无需 Docker）：

```sh
python3 -B scripts/p4-verify.py \
  docs/experiments/p4-sandbox-v0.1.0/evidence/regression-02 --repo "$PWD"
python3 -B -m unittest discover -s scripts -p 'test_p4_*.py' -v
```

`--repo` 核对归档记录中的源码版本；后续代码变动时不匹配应如实失败，纯历史收据复核可省略。核验器检查实际资源、配额/节流、OOM、文件与网络正反对照、Go 夹具和来源绑定；它校验已有证据，不重新证明实时环境仍相同。结果与限制见 [P4 报告](../../docs/experiments/2026-11-03-p4-sandbox.md)。
