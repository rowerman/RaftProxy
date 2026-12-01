# coro

- 负责功能：`Task<T>`、协程等待器、EventLoop 调度适配与并发组合。
- 被哪些模块调用：protocol、route、storage_client、txn、server。
- 调用了哪些模块：RaftKV `raftkv::EventLoop`；不依赖上层业务模块。
- 修改时注意：协程句柄生命周期、对称转移、跨线程恢复和异常传播必须保持明确；新增等待器要覆盖取消与重复恢复场景。
- 当前状态：F1.1 已实现 `Task<T>`、`Task<void>`；F1.2 已实现 EventLoop 调度、`AsyncSleep` 和手动复位 `AsyncEvent`；F1.3 已实现 `Awaitable` Concept 与 `WhenAll` 并发结果汇总。

