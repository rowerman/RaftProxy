# common

- 负责功能：提供跨业务模块复用的基础类型；当前实现 `StatusOr<T>`。
- 被哪些模块调用：storage_client；后续 route、txn、server 可复用。
- 调用了哪些模块：RaftKV `Status`；不依赖网络、协议或业务模块。
- 修改时注意：`StatusOr<T>` 不得用成功状态构造错误分支；返回大对象时应使用移动语义，失败路径必须保留原始错误分类和消息。
- 当前状态：F3.1 已实现 `StatusOr<T>`，支持成功值、错误状态和只移动结果。
