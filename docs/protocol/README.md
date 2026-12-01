# protocol

- 负责功能：RESP2/RESP3 数据模型、编码器和流式解析状态机。
- 被哪些模块调用：server。
- 调用了哪些模块：coro 的网络事件衔接能力；不依赖路由、存储和事务模块。
- 修改时注意：解析器只能在得到完整消息后消费缓冲区，并持续限制嵌套深度和 BulkString 大小；编码结果必须兼容增量发送。
- 当前状态：F2.1 已实现 `RespValue` 数据模型、RESP2 基础编码器、`MakeSimpleOk` 与 `MakeError`；增量解析器尚未实现。

