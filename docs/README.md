# 模块文档

| 模块 | 负责功能 | 主要调用方 | 主要依赖 |
| :--- | :--- | :--- | :--- |
| [common](common/README.md) | 通用状态值类型与跨模块基础工具 | storage_client、route、txn、server | RaftKV Status |
| [coro](coro/README.md) | C++20 协程、事件循环适配与并发组合 | protocol、route、storage_client、txn、server | RaftKV EventLoop |
| [protocol](protocol/README.md) | RESP2/RESP3 数据模型、编码与增量解析 | server | coro |
| [route](route/README.md) | Region 路由缓存与 PD 查询 | server、storage_client、txn | coro、RaftPD proto |
| [storage_client](storage_client/README.md) | RaftKV RPC 连接、熔断与重试 | route、txn、server | coro、RaftKV rpc/proto |
| [txn](txn/README.md) | MVCC 编码与 Percolator 2PC | server | coro、route、storage_client |
| [server](server/README.md) | TCP 接入、命令分发与服务治理 | 外部 Redis 客户端 | protocol、coro、route、txn |
| [integration](integration/README.md) | 三件套真实集群故障测试与压测编排 | 开发者、CTest | server、route、storage_client、RaftKV、RaftPD |

项目按 Feature 逐步实现，各模块当前进度以对应 README 为准。修改模块公共接口时，应同步检查上表列出的调用方和对应模块文档。

