# txn

- 负责功能：MVCC 键编码、事务本地缓冲、Percolator Prewrite/Commit 和悬挂锁恢复。
- 被哪些模块调用：server。
- 调用了哪些模块：coro、route、storage_client、RaftPD `pd.proto`。
- 修改时注意：时间戳可见性、Primary/Secondary 提交顺序、Rollback 幂等和故障恢复不变量必须同时保持；任何多 Key 写不能破坏单分片原子性。
- 当前状态：F5.1 已实现 Lock/Data/Write 三类物理 Key 编解码、逆序时间戳编码，
  以及带版本号的 Lock/Write 记录值编解码；F5.2 已实现 `TxnContext` 的 TSO
  初始化、本地写缓冲、Read-Your-Own-Writes、按 `start_ts` 读取最新已提交版本，
  并通过独立接口处理可见 Lock；F5.3 已实现跨 Region `Prewrite`、Primary /
  Secondary `Commit`、失败回滚和 `KvTxnBackend` 逻辑 Key 路由适配；F5.4 已实现
  带绝对过期时间的 Lock、`LockResolver` 悬挂锁恢复，以及 Prewrite 冲突锁自愈。

## 锁恢复

- Lock 值版本 2 保存 `start_ts`、TTL 和绝对过期时间 `expire_at_ms`；版本 1
  仍可读取，但缺少过期时间时只允许按 Primary Write 补提交，不主动回滚。
- `LockResolver` 先扫描 `W_<primary>_` 中 `commit_ts > start_ts` 的记录：
  找到同一 `start_ts` 的 Write 时补写 Secondary Write 并删除 Lock。
- 未找到 Primary Write 时检查 Primary Lock；Primary Lock 已消失或已过期则回滚
  当前 Lock，仍有效则返回 `Timeout`。
- 所有删除和补提交都使用读取到的原始 Lock 值做精确匹配，其他事务的 Lock
  不会被覆盖或删除。
- Prewrite 条件写失败后会解析实际存在的冲突 Lock，并只用原条件重试一次；
  新的并发冲突仍会使 Prewrite 失败。
- 修改 TTL 或恢复流程时，必须同时检查快照读可见性、Secondary Put/Delete 推断、
  分页扫描上限和条件写幂等性。

