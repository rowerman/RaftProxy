# txn

- 负责功能：MVCC 键编码、事务本地缓冲、Percolator Prewrite/Commit 和悬挂锁恢复。
- 被哪些模块调用：server。
- 调用了哪些模块：coro、route、storage_client、RaftPD `pd.proto`。
- 修改时注意：时间戳可见性、Primary/Secondary 提交顺序、Rollback 幂等和故障恢复不变量必须同时保持；任何多 Key 写不能破坏单分片原子性。
- 当前状态：Phase 0 仅有目录占位。

