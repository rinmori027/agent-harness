# P4 材料入口

[报告与全部尝试](../2026-11-03-p4-sandbox.md)、[原协议](protocol.md)、[开发修订](amendment-01.md)、[验收映射](acceptance.json)、[工具与运行命令](../../../scripts/p4-eval/README.md)。开发验收状态为 `accepted_with_documented_limits`，本阶段完成即停止，未启动发布。

## 实际材料

- `evidence/initial/`：首轮 12 项通过、Go 冷编译未知，原收据及清理核对；[日志](evidence/initial.log)。
- `evidence/regression-01/`：新版清理判据未识别小写 not-found，前五项通过、其余保留未知；实际清理命令及未修改前测试源码副本；[日志](evidence/regression-01.log)。该回归不用于证明全部十三项通过。
- `evidence/regression-02/`：最终十三项通过，实际工具结果、CPU/PID/OOM/tmpfs 观察、两次 Go 夹具源码、每次输入摘要、资源注册/intent/created/removed 及实时 absent 记录；[日志](evidence/regression-02.log)。
- [收据篡改控制](evidence/receipt-tests.log)：八项通过；[相关包 race](evidence/related-race.log)：P4 宿主、execution 与 repotools 通过。后者默认跳过原有显式 Docker 集成测试，真实十三项的依据是上面的实际运行。
- [三轮结束后的实时核对](evidence/current-resources.json)：在同一绑定引擎上重新确认共 30 个测试容器、3 个独占网络全部不存在。
- [只读核验回执](verification.json)与[文件索引](artifacts.json)：核对最终证据与当前记录源码，包含逐文件字节数/SHA256。索引不包含其自身，避免自引用。
- [导出对应](evidence/exports.json)：293 份本地原材料与 Git 导出文件的逐字节对应；`.go` 夹具改扩展名为 `.go.txt`，内容不变，防止文档中的夹具成为额外 Go 包。

完整本地生成的 Linux 探针二进制保留在各 `runs/p4/*/inputs/probe`；Git 不保存该二进制，实际摘要在环境与最终输入收据中。可从固定源码重新构建并重新验证，不声称二进制因未分发而已被第三方逐字节检查。早期未保存的旧宿主源码只有摘要/部分副本，不能声称能从本包完整重建所有早期开发版本；最终回归的宿主与探针源码在本提交中，`--repo` 会实际核对它们。

所有材料只有合成凭证、合成业务/隐藏文件、测试资源身份和当前宿主绝对路径，无真实模型响应或真实密钥。`.writer.lock` 不导出；本地由单个测试进程持锁创建的记录已经释放，证据目录不是可以继续恢复的在线 session。

## 只读复核

```sh
python3 -B scripts/p4-verify.py \
  docs/experiments/p4-sandbox-v0.1.0/evidence/regression-02 --repo "$PWD"
python3 -B -m unittest discover -s scripts -p 'test_p4_*.py' -v
```

核验输出应为十三项、十一条生产调用、三个对照资源已删除。文件索引与导出映射的核对方式见 [verify-materials.py](verify-materials.py)，它不会执行候选、连接模型或调用 Docker。通过归档核验不代表重新验证了现在或未来的实时环境。
