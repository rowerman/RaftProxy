# server

- 负责功能：TCP 接入、客户端会话、RESP 命令分发、事务状态、限流和优雅停机。
- 被哪些模块调用：外部 Redis 客户端及压测工具。
- 调用了哪些模块：protocol、coro、route、storage_client、txn。
- 修改时注意：会话协程只能在其所属 EventLoop 恢复；Pipeline 响应必须按请求顺序输出；事务状态不能跨客户端会话泄漏。
- 当前状态：F4.1 已实现单 Key `GET / SET / DEL`；F4.2 已实现
  `MGET / MSET / SCAN`、五区分片测试和跨 Region 有序扫描；F6.1 已实现
  `ProxyServer`、连接级会话、`MULTI / EXEC` 事务、令牌桶限流和优雅停机。

## 连接与会话

- `ProxyServer` 复用 RaftKV `TcpServer`，当前固定为单 EventLoop，避免会话协程
  跨线程调用绑定 EventLoop 的 PD/KV 客户端。
- 每个 TCP 连接创建独立 `ClientSession`。`MULTI / BEGIN` 初始化该连接的
  `TxnContext`，`EXEC / COMMIT` 执行本地命令队列并完成 2PC，
  `DISCARD / ROLLBACK` 只清理本地事务。
- 事务内支持 `GET / SET / DEL / MGET / MSET`。参数错误会使事务进入
  `EXECABORT` 状态，后续 `EXEC` 不访问后端。
- 普通 KV 命令继续由 `CommandDispatcher` 执行。

## Pipeline 与限流

- 同一连接一次读取中的完整 RESP 命令进入会话队列，由至多一个协程串行执行；
  多个响应严格按请求顺序发送。
- 令牌桶在命令执行前获取令牌，耗尽时返回 `-ERR rate limit exceeded`，连接
  保持可用。
- RESP 协议错误返回 `-ERR Protocol error` 并关闭连接。
- 停服通过 `std::jthread` 的 `stop_token` 唤醒停服线程，再向 EventLoop 投递
  `TcpServer::Stop()` 和 `Quit()`；EventLoop 退出前会确认停服任务已投递完成。
- 连接在命令协程执行期间关闭时，会话只标记关闭；当前 `Drain` 结束后再通过
  EventLoop 回调销毁任务和会话，避免析构正在执行的协程。

## 可执行程序

构建目标为 `raftproxy`：

```bash
./build/raftproxy \
  --pd=127.0.0.1:2379 \
  --listen-ip=0.0.0.0 \
  --port=6379 \
  --rate-capacity=100000 \
  --rate-refill=100000 \
  --lock-ttl-ms=3000
```

`raftproxy` 的后端客户端允许 50 次短退避尝试，覆盖一次 RaftKV 选主窗口；
连接失败后会刷新 PD 路由再重试。

