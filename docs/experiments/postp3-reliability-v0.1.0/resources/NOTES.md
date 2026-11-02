# P3 后 Docker 资源收敛调查与回归

范围：仅本轮新开发与合成/私有真实容器回归。未改原 P3 批次、协议、隐藏参考、tag；未读凭证或调用远端模型；未停止或重配置 Docker/OrbStack。

## 原现象与归因边界

原 `miniflux-03/host/session/generations/000001/result.json` 报错是 Go 检查 deadline 及回收时 `docker info` 超时，资源未知。原独立资源核对又在本地 image inspect 阶段因外层30秒超时取消。原批次随后停止派发，符合安全规则。不能据此推定具体为 OrbStack、睡眠、时钟跳变或 Harness 核心回收算法缺陷；历史外部故障根因仍未知。

现有资源算法已要求 engine/context、owner labels、image、完整 ID 和 mount 与注册表一致；live absent 和磁盘 removed 不是一回事。guard 在未知后封闭本代，恢复由持原锁的 host/session 先静态核对，再精确回收和 live recheck。没有证据需要扩大删除范围、自动重启 daemon 或自动解除旧 guard。

## 受控证实的局部缺陷与权衡

Docker control/start--attach 使用 exec.CommandContext，但未像 Local 一样设置进程组，取消只杀 CLI 父进程。CLI 如果启动 transport/helper 子进程，父调用结束后 helper 仍可能继续工作。

新增 `TestDockerCancellationStopsCLIProcessGroup` 通过真实 shell/Python 子进程边界构造：child 发出 ready，再等待写延迟标记；取消 CLI context 并等原调用返回。原 control 和 attach 两分支仍写出标记，均失败，见 `process-group-before.log`。这只复现新的宿主 CLI 生命周期缺口，不证明它导致原 OrbStack 故障。

选用已有进程组原语，在 macOS/Linux 为 Docker control 和 attach 设置独立组，取消及 CLI 返回后回收同组进程；不增加全局进程扫描/daemon 重启/重试状态机。其他平台保持原行为，主动逃离该组的进程不在保证内。取消错误、输出上限、cleanup 错误仍保留；容器归属协议与精确回收规则不变，CLI 退出不冒充容器停止。

## 回归证据

- `go test ./internal/execution -run '^TestDockerCancellationStopsCLIProcessGroup$' -count=1 -v`：原实现两分支失败；修复后两分支通过，日志 `process-group-before.log` / `process-group-after.log`。
- `TestDockerControlSuccessStopsRemainingCLIHelper`：CLI 正常退出时，同组后台 helper 也不能继续工作。
- `TestOwnedDockerOutageRecoveryKeepsGuardClosedAndReconcilesExactOwner`：跨 CLI 子进程替身的完整序列：已创建→post-start daemon down→保留 created 无 removed→旧 guard 禁止派发→daemon down/engine replacement 均拒绝清理→原 engine 恢复→只读 present→exact ID cleanup→fresh absent→旧 guard 仍封闭→经核对的新 guard 能执行；同 daemon 的无关容器保留。
- `HARNESS_DOCKER_TEST=1 HARNESS_RECOVERY_ARTIFACTS="$PWD/runs/postp3-resources/docker" go test ./internal/execution -run '^TestOwnedDockerControlOutageThenExactRecovery$' -count=1 -v`：真实 Docker 通过，1.58秒。仅私有 wrapper 在真实 owned 容器命令结束后阻断控制调用，daemon 本身没有故障注入/重启/配置变更。初始资源未知且旧 guard 关闭，恢复真实 CLI 后实测 present→removed→absent。见 `real-owned-outage.log` 和 `docker/owned-outage-2520657262/outage-evidence.json`。
- 真容器完整 ID `fabb12a1ccb6763309ad881037d6f93a25b5fda75313c61291172022708b04d5`，原 registry 绑定新测试 campaign `postp3-outage`，实际仅按此 owner 完整身份回收。preflight context `orbstack`、engine `95b87743-1537-475b-8696-249766a578a8`、固定镜像核对通过。
- `go test -race ./internal/execution -count=1`：最终全包通过，29.734秒，见 `execution-race-final.log`。真实 Docker 测试默认 skip，上条 opt-in 单独运行，不拿 skip 冒充真实运行。
- `git diff --check -- internal/execution`：通过。

## 文件范围

`internal/execution/docker.go`、`process_unix.go`、`process_other.go`：局部 CLI 生命周期修复。
`docker_process_test.go`、`resources_test.go`、`resources_docker_test.go`：前述真实子进程、故障序列和真实 Docker 回归。
`internal/execution/README.md`：保证范围、限制及 opt-in 命令。

## 剩余限制

不保证 daemon 不故障或能由 Harness 自动修复。无法读取 engine/资源时继续保持未知。dispatch 无 created 且 live absent 仍不能证明迟到创建不会发生；原保守规则不放松。这个回归未实际暂停/重启 OrbStack，不声称已经消除历史中断根因。宿主进程组不约束主动脱离该组的后代；支持范围为原 macOS/Linux 平台。
