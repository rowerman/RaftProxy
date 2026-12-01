# route

- 负责功能：PD 客户端、TSO 获取、Region 路由缓存、失效刷新和 singleflight。
- 被哪些模块调用：storage_client、txn、server。
- 调用了哪些模块：coro、`raftpd.proto`、RaftKV RPC 基座。
- 修改时注意：路由缓存并发读、Epoch 校验、刷新合并和 `NotLeader` 重试必须一起检查，避免陈旧路由覆盖新结果。
- 当前状态：F3.2 已实现 `PdClient` 的 Region 查询与 PD 切主重定向、
  `TsoClient` 的单次 TSO 获取及 `RegionRoute`；F3.3 已实现按 `end_key`
  索引的路由缓存、同 Key 刷新合并、失效刷新及 Epoch 校验。F6.2 增加 PD
  `NotLeader` 短时重试，并把刷新任务、等待者和缓存项的清理放在同一轮
  EventLoop 回调中，避免旧刷新与新刷新重叠。

