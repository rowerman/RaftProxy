# server

- 负责功能：TCP 接入、客户端会话、RESP 命令分发、事务状态、限流和优雅停机。
- 被哪些模块调用：外部 Redis 客户端及压测工具。
- 调用了哪些模块：protocol、coro、route、storage_client、txn。
- 修改时注意：会话协程只能在其所属 EventLoop 恢复；Pipeline 响应必须按请求顺序输出；事务状态不能跨客户端会话泄漏。
- 当前状态：F4.1 已实现单 Key `GET / SET / DEL`；F4.2 已实现 `MGET / MSET / SCAN`、五区分片测试和跨 Region 有序扫描；会话管理与事务命令尚未实现。

