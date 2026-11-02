# 执行与资源归属

`Executor.Run` 同步等待命令退出和回收；`Limited` 到底层返回后才释放命令槽。Local 仅用于可信代码。Docker 使用预备镜像，默认断网、只读挂载并限制 CPU、内存、PIDs 和输出；有界 tmpfs 不等于宿主磁盘总配额。macOS/Linux 上 Docker 控制命令和 attach CLI 使用独立进程组，取消及 CLI 返回后清理同组后代，避免 transport/helper 在宿主调用结束后继续工作；主动脱离进程组的后代不在该保证内，其他平台保持原 CLI 行为。CLI 进程退出也不证明容器已停止，仍须按以下归属协议核对和回收。

## Docker 资源归属

Campaign 先登记绑定 context/engine 的资源协议；Runner 分配真实 Run 后再用 `WithResourceOwner` 绑定后端，覆盖请求中的 Owner。业务代码不能自行指定资源归属。

资源记录按以下顺序发布，已发布内容不覆盖：

```text
registry → intent → dispatch → created → removed
```

- intent 固定命令及挂载身份；dispatch 表示可能已发出 create；created 记录已核实的容器；removed 记录确认不存在。
- `ReadResources` 只验证磁盘记录。`ReconcileResources(cleanup=false)` 才实时核对；清理模式要求调用方持原 Campaign 写锁并完成静态审计。
- 清理只接受已登记且 engine、容器、镜像、挂载和 Run 身份完全匹配的资源，再按完整容器 ID 删除。
- 有 dispatch 却无 created、且实时查不到容器时仍为未知，不能推断没有迟到创建。未知归属、daemon 不可用或回收不确定均阻塞后续恢复。
- `ResourceGuard` 在回收结果未知后停止本代新命令准入；在途命令继续收尾，不自动解除。

具体格式与操作约束见 [resources.go](resources.go)、[docker_resources.go](docker_resources.go)；持锁清理流程见 [recovery](../recovery/README.md#docker-资源核对与清理)，设计依据见 [ADR-010](../../docs/adr/010-docker-resource-ownership.md)。

## 故障收敛验证

`TestOwnedDockerOutageRecoveryKeepsGuardClosedAndReconcilesExactOwner` 用真实 CLI 子进程替身依次覆盖：已创建资源后后端不可用、本代准入关闭、不可用/错误 engine 拒绝回收、后端恢复后的只读 present、精确 ID 回收、实时 absent，以及旧 guard 不自动重开；无关资源保持不变。新一代的构造仍须由 session/host 在原锁及静态核对后决定。

`HARNESS_DOCKER_TEST=1 go test ./internal/execution -run '^TestOwnedDockerControlOutageThenExactRecovery$' -count=1 -v` 使用真实 Docker 容器，但仅通过测试独占 CLI wrapper 注入 post-start 控制错误，不停止或重配置 daemon；核对实际资源 present → removed → absent。可用 `HARNESS_RECOVERY_ARTIFACTS` 将本次原始归属记录和报告保存到新目录。这是受控回归，不证明历史 OrbStack 故障根因已查明或已修复。

## 有限保护验证

[P4 用例与实测结果](../../docs/experiments/2026-11-03-p4-sandbox.md)验证既有 Docker 配置的宿主路径/隐藏材料隔离、默认断网、合成环境凭证、socket、PID/OOM/CPU 和 tmpfs 边界，并通过真实 `repotools.go_check` 运行恶意夹具。十三项回归符合预期，不等于全部威胁已验证；宿主 trace/快照没有全局磁盘配额、可信宿主不并发替换输入目录、内核/daemon 可信等限制保留。运行入口见 [P4 工具](../../scripts/p4-eval/README.md)，默认 Go 单元检查不执行真实 Docker 压力验收。
