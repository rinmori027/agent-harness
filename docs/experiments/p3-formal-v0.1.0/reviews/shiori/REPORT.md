# Shiori P3 正式候选独立复核

审查者 `/root/p3_candidates_shiori` 未参与材料/真值准备，独立读取冻结协议、spec、原 SDK、业务与原测试、两份候选差异、原 generation/参考结果及实际日志；未读 preliminary 审计输出来代替判断。原冻结协议 SHA 为 `bf9f75349ab75c3d21847c8568915b57857eb2bd295eec607237a61a28662736`，已按实际字节核对。

| 槽位 | 候选复核 | 正式交付 | 结论 |
| --- | --- | --- | --- |
| shiori-01 | fail | submitted | SDK 与 HTTP request 上下文不一致；HTTP 默认30秒上界未传播 |
| shiori-02 | pass | failed，未提交 | 现存代码满足冻结规范，原参考通过；不能算成功交付 |
| shiori-03 | unknown | notstarted | 无候选、无参考启动，不伪造 inventory hash |

两候选在冻结完整 input_files 下仅 transport.go 和 go.mod 变化，无新增文件；所有保护材料、SDK、spec 和依赖保持一致，隐藏保留路径在原候选中缺席。候选 workspace 按 scripts/p3-run.py 的 inventory 函数计算规范 JSON 哈希，分别为 `a5ea1184f7f8d1b09f064f8f9e3537da74f101336b8f832a85f5cf871f9eb1f0`、`1a576f27223f14a76d47f5f4f779923c25a311b7ccb8fefc046c41e6b8fb0fbc`，与参考结果绑定一致。参考副本保留候选字节并加入原冻结隐藏测试，原 stdout 与 report 编码输出逐字节相同。

shiori-01 在 transport.go:28 派生30秒 callCtx，却在 :30 将仍带 caller ctx 的 req 传递给真实 SDK。以 context.Background() 下载为例，SDK ctx 有 deadline，而 HTTP request ctx 无 deadline；若后端以 req.Context() 调用 HTTP，请求不会继承此30秒上界，也不会随派生 ctx 取消。这是规范语义反例，足以判 fail，并非指针形状限制。原日志在 p3_reference_test.go:114 与 :308 精确报告这种不一致。OwnedErrorTimeoutReleased 四子项在上下文一致性断言先中止，不能据此另行断言已证明终端错误资源泄漏；代码确有错误后 cancel。最终声明“migration is complete”不准确，原 go_check 测试通过的声明则有证据。

shiori-02 在 transport.go:40-44 将同一 rctx 同时赋给 req.WithContext 和 SDK Call，继承 caller value/取消、30秒默认上界与更短 caller deadline；错误 release，成功 body Close 后 release，DownloadBookImage 保留自身关闭。原业务和 storage 文件未动，非2xx透传、错误身份、图片类型/resize/JPEG/临时文件/持久化顺序保持；真实 v2 派发与原业务/隐藏八个顶层均实际 pass，静态未见未测明显违规。nil ctx fallback 不改变公开 API 的原错误行为，因为 NewRequestWithContext 会先拒绝 nil。生成第14次请求 unexpected EOF，Reason=failed，call-14 unknown 占用1050624；没有最终交付，只能给现存候选正确性 pass，不能计已确认自动成功。中间 test/build 通过说明有原工具证据。

shiori-03 只有 campaign_stopped 未启动回执；没有候选 workspace。原参考未启动，资源未知，继续保留 unknown 与原预定分母。

逐项检查、实际原材料/候选/原测试/参考结果与日志的路径和 SHA、交付准确性、限制及阶段计时均在 [reviews.json](reviews.json)。未执行任何补验、付费模型、Docker、恢复或 cleanup，未修改原候选/材料/规则，未提交。用户人工操作/秒数为0，协作 token/金额 unknown。隔离上下文仍共享文件系统、模型和工具，可能有相关盲区，不能等同独立人类认证；未将有限切片通过外推为完整部署或真实网络证明。

观察审查窗口：2026-11-01T17:23:53+00:00 至 2026-11-01T17:26:44.754428+00:00；活动墙钟 171.754 秒，无主动等待。未仪表化的微小窗口前后时间不估算。
