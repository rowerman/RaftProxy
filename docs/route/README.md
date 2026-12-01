# route

- 负责功能：PD 客户端、TSO 获取、Region 路由缓存、失效刷新和 singleflight。
- 被哪些模块调用：storage_client、txn、server。
- 调用了哪些模块：coro、`raftpd.proto`、RaftKV RPC 基座。
- 修改时注意：路由缓存并发读、Epoch 校验、刷新合并和 `NotLeader` 重试必须一起检查，避免陈旧路由覆盖新结果。
- 当前状态：Phase 0 仅有目录占位。

