# RaftProxy 逐特性开发与验收清单（Feature Record）

本清单面向从零动手实现的开发者，将 **RaftProxy（C++20 分布式接入网关与事务协调器）** 拆分为 **7 个阶段、24 个可独立编码与验证的 Feature**。每个 Feature 明确了**前置依赖、要建的文件、核心数据结构、必写函数、以及编译测试方法**，严格按顺序勾选 `[x]` 推进。

---

## Phase 0：C++20 工程脚手架与依赖准备

### [x] F0.1 初始化 `raftproxy` 目录结构与 C++20 `CMakeLists.txt`

- **目标**：搭建 `raftproxy` 工程骨架，启用 **C++20** 标准，接入 `RaftKV` 网络/RPC 基座与 `pd.proto` / `rpc_kv.proto`。
- **新建目录结构**：
  - `include/raftproxy/{coro,protocol,route,storage_client,txn,server}/`、`src/{coro,protocol,route,storage_client,txn,server}/`、`tests/{unit,integration,bench}/`、`scripts/`
- **关键配置项（`CMakeLists.txt`）**：
  - 设置 `CMAKE_CXX_STANDARD 20`、`CMAKE_CXX_STANDARD_REQUIRED ON`、`CMAKE_CXX_EXTENSIONS OFF`。
  - 检查编译器支持 `<coroutine>`、`<concepts>`、`<span>`、`<stop_token>`（建议 GCC 11+ 或 Clang 14+）。
  - 配置 `ENABLE_ASAN` 与 `ENABLE_TSAN` 编译开关。
- **编译与验收**：编写包含简单 C++20 协程的 `tests/unit/proxy_smoke_test.cc`，构建并运行 `ctest` 100% 通过。

---

## Phase 1：C++20 协程运行时底座（Coroutine Runtime）

> **阶段目标**：不依赖业务协议，先写出稳定、无内存泄漏、支持并发扇出的 `Task<T>` 协程原语。

### [x] F1.1 `Task<T>` 与对称转移（Symmetric Transfer）

- **目标**：实现通用的 C++20 无栈协程返回类型 `Task<T>` 与 `Task<void>`，支持异常捕获与深层 `co_await` 零栈溢出。
- **文件位置**：`include/raftproxy/coro/task.h`
- **核心数据结构**：
  - `promise_type`：持有 `std::coroutine_handle<> continuation_`、`std::variant<std::monostate, T, std::exception_ptr> result_`。
  - `FinalAwaiter`：`await_suspend` 返回 `continuation_` 实现对称转移。
- **必写函数**：`get_return_object()`、`initial_suspend()`（惰性挂起）、`final_suspend()`、`return_value` / `return_void`、`unhandled_exception()`。
- **测试验收**：编写 100,000 层递归协程调用测试，在 ASan 下验证不爆栈且零内存泄漏。

### [x] F1.2 `EventLoopExecutor` 与 `AsyncEvent` 协程适配器

- **目标**：将底层 `epoll` `EventLoop` 回调与定时器接入 C++20 协程，支持 `co_await AsyncSleep(loop, ms)` 与跨线程安全 `resume`。
- **文件位置**：`include/raftproxy/coro/executor.h`、`src/coro/executor.cc`
- **必写函数**：
  - `ScheduleOnLoop(EventLoop* loop, std::coroutine_handle<> h)`（若不在 Loop 线程则 `QueueInLoop` 投递恢复）；
  - `AsyncSleep(EventLoop* loop, uint64_t delay_ms)`。
- **测试验收**：在子线程 `EventLoop` 中启动 500 个并发睡眠协程，验证全部在各自线程精准唤醒。

### [x] F1.3 `WhenAll` 与 C++20 `Awaitable` Concept 组合器

- **目标**：支持同时并发发起多个子协程（如多节点 `MGET` 或 `Prewrite`）并等待全部完成。
- **文件位置**：`include/raftproxy/coro/when_all.h`
- **核心数据结构**：
  - `template <typename A> concept Awaitable = ...;`
  - 共享状态 `WhenAllState`：持有 `std::atomic<size_t> remaining_`、结果数组 `std::vector<Result>` 与父协程句柄。
- **必写函数**：`WhenAll(std::vector<Task<T>> tasks)`。
- **测试验收**：并发执行 10 个不同延时的 `Task<int>`，验证总耗时接近最慢的 1 个任务而非总和，且结果顺序严格对应。

---

## Phase 2：Redis RESP2/RESP3 流式协议层（Protocol Layer）

> **阶段目标**：兼容主流 Redis 客户端与压测工具，做到零拷贝解析与 Pipeline 批量回包。

### [x] F2.1 `RespValue` 数据模型与 `RespEncoder`

- **目标**：定义 RESP 协议树结构并实现高效序列化编码。
- **文件位置**：`include/raftproxy/protocol/resp_value.h`、`src/protocol/resp_value.cc`
- **核心数据结构**：`enum class RespType { kSimpleString, kError, kInteger, kBulkString, kArray, kNull };`、`struct RespValue`。
- **必写函数**：`Encode(const RespValue& val, Buffer* out)`、`MakeSimpleOk()`、`MakeError(std::string_view msg)`。
- **测试验收**：覆盖所有 RESP 类型（含 Null BulkString `$-1\r\n` 与嵌套数组）的编码输出比对。

### [x] F2.2 `RespParser` 增量状态机解析器

- **目标**：利用 `Buffer` 可读区实现支持 TCP 粘包、半包与 Pipeline 的增量解析器。
- **文件位置**：`include/raftproxy/protocol/resp_parser.h`、`src/protocol/resp_parser.cc`
- **核心数据结构**：`ParseResult`、`RespParserOptions` 与显式嵌套数组栈 `ArrayFrame`。
- **必写函数**：
  - `ParseResult TryParse(Buffer* in, RespValue* out, const RespParserOptions&)`（返回 `kOk / kIncomplete / kProtocolError`；仅 `kOk` 时消费 `Buffer`）；
  - 限制最大嵌套深度与单条 BulkString 上限（防 OOM 攻击）。
- **测试验收**：将 50 条 Pipeline 命令拼接后按“每次 1 字节”和“随机切分”喂入 `TryParse`，验证 100% 精准解出 50 条命令。

---

## Phase 3：路由缓存与后端集群客户端（Route & Backend Client）

> **阶段目标**：打通与 `RaftPD` 和 `RaftKV` 的异步协程 RPC 通信，实现路由自愈与流量治理。

### [x] F3.1 `RpcAwaiter` 协程化 RPC 调用封装

- **目标**：将 `RpcClient::Call(...)` 包装为可直接 `co_await` 的协程接口。
- **文件位置**：`include/raftproxy/storage_client/rpc_awaiter.h`、`include/raftproxy/common/status_or.h`
- **必写函数**：`CoCall<RespMsg>(RpcClient* client, uint32_t method_id, const ReqMsg& req, uint64_t timeout_ms)`。
- **返回接口**：`Task<StatusOr<RespMsg>>`；RPC 错误通过 `raftkv::Status` 返回。
- **测试验收**：用协程并发向测试 `RpcServer` 发起 1,000 次异步调用（含超时用例），验证唤醒与错误处理正确。

### [x] F3.2 `PdClient` 与 `TsoClient`（TSO 批申请）

- **目标**：实现与 `RaftPD` 集群的连接管理、自动切主重试、`GetRegion` 查询与 `GetTso` 接口。
- **文件位置**：`include/raftproxy/route/pd_client.h`、`src/route/pd_client.cc`
- **必写函数**：
  - `Task<StatusOr<RegionRoute>> GetRegionByKey(std::string_view key)`；
  - `Task<StatusOr<uint64_t>> GetTimestamp()`。
- **测试验收**：模拟 PD 主节点切换，验证 `PdClient` 自动重连新 PD Leader 并成功返回路由与 TSO。

### [x] F3.3 `RegionCache` 路由缓存与 `Singleflight` 请求合并

- **目标**：本地缓存区间路由表，并在路由失效时合并并发刷新请求，避免打垮 `RaftPD`。
- **文件位置**：`include/raftproxy/route/region_cache.h`、`src/route/region_cache.cc`
- **核心数据结构**：
  - `std::map<std::string, CachedRegion> end_key_index_` + `std::shared_mutex`；
  - `inflight_refreshes_` 映射表保存等待同一区间刷新的协程列表。
- **必写函数**：
  - `Task<StatusOr<CachedRegion>> LocateKey(std::string_view key)`；
  - `Task<StatusOr<CachedRegion>> InvalidateAndRefresh(uint64_t region_id, std::string_view key_hint)`。
- **测试验收**：100 个协程同时查询同一未知 Key，验证底层只向 Mock PD 发送了 **1 次** `GetRegion` RPC。

### [x] F3.4 `KvBackendClient` 连接池、熔断器与退避重试

- **目标**：管理到各 `RaftKV` Store 的长连接池，集成三态熔断器（`Closed / Open / HalfOpen`）与 `NotLeader` 透明重试。
- **文件位置**：`include/raftproxy/storage_client/kv_backend_client.h`、`include/raftproxy/storage_client/circuit_breaker.h`、`src/storage_client/`
- **必写函数**：
  - `Task<StatusOr<KvResponse>> ExecuteOnKey(std::string_view key, ...)`（遇到 `ERR_NOT_LEADER` 时自动更新 `leader_hint` 或刷新 `RegionCache` 重试）。
- **测试验收**：模拟后端某 Store 连续超时触发熔断快速失败，恢复后经 `HalfOpen` 探测重新闭合。
- **实现状态**：同一 `client_id` 的 Put、Delete、BatchWrite 和条件批量写
  通过异步写门按序号串行发送，读请求保持并发；并发条件写回归测试验证写 RPC
  不重叠且序号递增，避免 RaftKV 会话表丢弃乱序写入。

---

## Phase 4：指令分发与并发扇出引擎（Command Execution）

> **阶段目标**：实现单 Key 与多 Key 跨分片命令的无锁高并发执行。

### [x] F4.1 单 Key 命令执行（`GET / SET / DEL`）

- **目标**：将 RESP 命令映射为后端 `RaftKV` 调用，支持非事务模式的直接读写（兼容通用 KV 场景）。
- **文件位置**：`include/raftproxy/server/command_dispatcher.h`、`src/server/command_dispatcher.cc`
- **测试验收**：对接 3 分片 Mock `RaftKV`，验证 `SET/GET/DEL` 路由到正确分片并返回标准 RESP 响应。

### [x] F4.2 多 Key 并发扇出与归并（`MGET / MSET / SCAN`）

- **目标**：按 `RegionCache` 对多 Key 分桶，通过 `WhenAll` 并发请求各分片，并按请求顺序/字典序归并结果。
- **文件位置**：`include/raftproxy/server/scatter_gather.h`、`src/server/scatter_gather.cc`
- **必写函数**：
  - `Task<RespValue> ExecuteMGet(const std::vector<std::string_view>& keys)`；
  - `Task<RespValue> ExecuteScan(std::string_view start_key, std::string_view end_key, size_t limit)`（跨连续 Region 顺序或并发拉取并截断 `limit`）。
- **测试验收**：构造跨越 5 个分片的 100 个 Key 并发 `MGET` 与 `SCAN`，验证返回顺序与数据 100% 准确。

---

## Phase 5：Percolator / 2PC 分布式事务引擎（Transaction Layer）

> **阶段目标**：在 `RaftKV` 之上构建真正的跨分片快照隔离与原子提交事务能力。

### [x] F5.1 MVCC 键值编码与单分片 `BatchWrite` 对接

- **目标**：实现 Lock（`L_<key>`）、Data（`D_<key>_<inv_ts>`）、Write（`W_<key>_<inv_ts>`）三元编码，并确保 `RaftKV` 支持单次 Proposal 原子写入多组 KV。
- **文件位置**：`include/raftproxy/txn/mvcc_codec.h`、`src/txn/mvcc_codec.cc`
- **测试验收**：编码不同时间戳的同一 Key，验证按字典序扫描时最新时间戳排在最前。

### [x] F5.2 `TxnContext` 本地写缓冲与快照读（SI）

- **目标**：支持 `BEGIN` 申请 `start_ts`；事务内 `SET/DEL` 写入本地缓冲，`GET` 优先读本地缓冲（Read-Your-Own-Writes），未命中则按 `start_ts` 查后端已提交最新可见版本（遇他人锁则等待/触发 LockResolve）。
- **文件位置**：`include/raftproxy/txn/txn_context.h`、`src/txn/txn_context.cc`
- **测试验收**：事务 A 修改 Key 未提交时，事务 B 用更早或并发 `start_ts` 读取，验证 B 读不到 A 的脏数据（防脏读）。

### [x] F5.3 `TxnCoordinator` 2PC 两阶段提交（`Prewrite` & `Commit`）

- **目标**：实现跨分片原子提交：并发 `Prewrite` 检查写冲突并写锁 → 申请 `commit_ts` → 提交 Primary Key → 异步提交 Secondary Keys。
- **文件位置**：`include/raftproxy/txn/txn_coordinator.h`、`src/txn/txn_coordinator.cc`
- **必写函数**：
  - `Task<Status> Prewrite(TxnContext* ctx)`；
  - `Task<Status> Commit(TxnContext* ctx)`；
  - `Task<void> RollbackKeys(uint64_t start_ts, const std::vector<std::string>& keys)`。
- **测试验收**：模拟跨 3 个分片的转账事务，分别在 Prewrite 后和 Primary Commit 后注入故障，验证原子性 100% 成立。

### [x] F5.4 `LockResolver` 悬挂锁探测与自愈清理

- **目标**：读/写遇到过期或崩溃事务留下的 Lock 时，自动反查 Primary Key 的 Write 记录决定 Rollforward（补提交）或 Rollback（回滚清理）。
- **文件位置**：`include/raftproxy/txn/lock_resolver.h`、`src/txn/lock_resolver.cc`
- **测试验收**：人为制造一个 Primary 已提交但 Secondary 留有 Lock 的场景，验证新事务读该 Secondary Key 时自动修复锁并读到正确新值。

---

## Phase 6：Proxy 服务端组装、治理与全系统压测

### [x] F6.1 `ProxyServer`、会话管理与令牌桶限流

- **目标**：组装 TCP 接入层、客户端协程会话（支持 `MULTI/EXEC` 事务状态绑定）、`RateLimiter` 与优雅停机（`std::jthread` / `stop_token`）。
- **文件位置**：`include/raftproxy/server/proxy_server.h`、`src/server/proxy_server.cc`、`src/server/main.cc`
- **测试验收**：使用官方 `redis-cli` 连接 `raftproxy` 执行 `SET`、`GET`、`MGET`、`BEGIN/SET/COMMIT` 全部成功。

### [x] F6.2 全三件套集成测试与 `redis-benchmark` 压测

- **目标**：拉起完整 `RaftPD` + 多分片 `RaftKV` + `RaftProxy` 集群，跑通高并发混合事务与节点故障测试。
- **文件位置**：`tests/integration/full_cluster_txn_test.cc`、`scripts/run_benchmark.sh`
- **验收标准**：
  - 使用 `redis-benchmark -t set,get -P 16 -c 100` 完成 Pipeline 压测，输出 QPS 与 P99 延迟；
  - 在压测期间手动 `kill -9` 一个 `RaftKV` 节点，验证 Proxy 无感切主重试且事务零丢数、零不一致。
- **实现状态**：`full_cluster_txn_test`、`run_benchmark.sh` 和 CTest
  `full_cluster_integration` 已加入。当前 RaftPD Agent 上报单个覆盖全键空间的
  逻辑 Region，因此真实故障测试覆盖三 Voter 副本接管，不宣称多 Region Split。
  压测报告从 `redis-benchmark --csv` 提取 QPS、P50、P95 和 P99。
