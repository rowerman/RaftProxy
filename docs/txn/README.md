# txn

- 负责功能：MVCC 键编码、事务本地缓冲、Percolator Prewrite/Commit 和悬挂锁恢复。
- 被哪些模块调用：server。
- 调用了哪些模块：coro、route、storage_client、RaftPD `pd.proto`。
- 修改时注意：时间戳可见性、Primary/Secondary 提交顺序、Rollback 幂等和故障恢复不变量必须同时保持；任何多 Key 写不能破坏单分片原子性。
- 当前状态：F5.1 已实现 Lock/Data/Write 三类物理 Key 编解码、逆序时间戳编码，
  以及带版本号的 Lock/Write 记录值编解码；F5.2 已实现 `TxnContext` 的 TSO
  初始化、本地写缓冲、Read-Your-Own-Writes、按 `start_ts` 读取最新已提交版本，
  并通过独立接口处理可见 Lock；F5.3 已实现跨 Region `Prewrite`、Primary /
  Secondary `Commit`、失败回滚和 `KvTxnBackend` 逻辑 Key 路由适配。

