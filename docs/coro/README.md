# coro

- 负责功能：`Task<T>`、协程等待器、EventLoop 调度适配与并发组合。
- 被哪些模块调用：protocol、route、storage_client、txn、server。
- 调用了哪些模块：RaftKV `raftkv::EventLoop`；不依赖上层业务模块。
- 修改时注意：协程句柄生命周期、对称转移、跨线程恢复和异常传播必须保持明确；新增等待器要覆盖取消与重复恢复场景。
- 当前状态：F1.1 已实现 header-only 的 `Task<T>`、`Task<void>`，支持惰性启动、移动语义、异常透传、对称转移与顶层 trampoline；后续 EventLoop 适配和 `WhenAll` 尚未实现。

