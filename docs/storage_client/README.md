# storage_client

- 负责功能：到 RaftKV Store 的连接池、协程化 RPC、熔断、超时与退避重试。
- 被哪些模块调用：route、txn、server。
- 调用了哪些模块：coro、route、RaftKV `rpc_client` 与 `rpc_kv.proto`。
- 修改时注意：RPC 响应只在回调期间有效；重试必须区分可重试错误和非幂等写请求，并保持请求 ID 与协程句柄映射不泄漏。
- 当前状态：F3.1 已实现协程化 RPC；F3.4 已实现 `GET / PUT / DELETE`
  单 Key 客户端、连接池、三态熔断、`NotLeader` 路由刷新与退避重试；
  F4.2 已增加 Region 内 Scan 与分页后继信息；F5.1 已增加单 Region
  `BatchWrite`、同批 Key 校验和同一幂等序号重试；F5.3 已增加条件批量写及
  路由 Key 与物理 Key 分离的单 Key/Scan 接口。

F6.2 调整故障重试：

- 网络超时、连接错误和熔断拒绝都会刷新 PD 路由，避免持续命中已宕机 Leader。
- `BatchWrite` 刷新路由后重新校验全部物理 Key 仍属于同一 Region。

