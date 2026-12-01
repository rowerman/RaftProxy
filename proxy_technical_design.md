# 高性能分布式接入网关与事务协调器（RaftProxy）技术设计文档

## 1. 项目概述与设计目标

本项目旨在使用现代 C++（**C++20**）构建一个无状态、高并发的分布式 KV 接入网关与事务协调引擎（下文简称 **RaftProxy**）。它作为 `RaftKV`（存储层）与 `RaftPD`（控制面调度层）之上的计算与接入层，彻底屏蔽底层的分片路由、多副本切主、跨节点并发扇出与分布式事务协调细节，对外直接暴露 **Redis RESP2 / RESP3 兼容协议**。

### 1.1 核心能力清单

- **标准协议接入**：实现零拷贝流式 **Redis RESP2/RESP3** 状态机解析器，支持 `GET / SET / DEL / MGET / MSET / SCAN` 以及事务命令 `MULTI(BEGIN) / EXEC(COMMIT) / DISCARD(ROLLBACK)` 和 Pipeline 批量流水线。
- **C++20 协程异步架构**：基于 C++20 无栈协程（`co_await` / `Task<T>`）将异步 `epoll` 网络 IO、路由刷新、多节点并发扇出（Scatter-Gather）与 2PC 两阶段提交统一为直观的顺序控制流，告别回调地狱。
- **智能路由缓存与自愈**：本地维护分片路由缓存（Region Cache），自动处理 `NotLeader`、`RegionNotFound`、`EpochNotMatch` 等错误，透明向 `RaftPD` 刷新路由并退避重试。
- **分布式事务协调（Percolator / 2PC 模型）**：对接 `RaftPD` TSO 获取全局单调时间戳，实现跨分片乐观/悲观事务的快照隔离（Snapshot Isolation）与原子提交（Prewrite + Commit + 异步 Resolve 清理悬挂锁）。
- **高并发服务治理**：内置后端 `RaftKV` 节点连接池、令牌桶限流（Rate Limiter）与熔断器（Circuit Breaker），无状态设计支持多实例水平扩展。

### 1.2 核心技术选型总览

| 架构层次 | 核心技术方案 | 关键设计考量 |
| :--- | :--- | :--- |
| 开发语言与构建 | **C++20** + CMake + Protobuf + GoogleTest | 引入 `co_await` 无栈协程、`std::span`、`concepts`、`std::jthread`，与 C++17 底层形成技术栈互补 |
| 网络与协程调度 | epoll (ET) + C++20 `Task<T>` 协程调度器 | 单线程 EventLoop 驱动成千上万并发协程连接，并发跨分片 RPC 用 `when_all` 零阻塞等待 |
| 协议解析层 | RESP2/RESP3 增量状态机 + `std::span` 零拷贝切片 | 原生支持 Pipeline 与超大 BulkString，兼容 `redis-cli` 与 `redis-benchmark` 直接压测 |
| 路由与连接管理 | 读写锁保护的 `RegionCache` + 异步长连接池 | 路由命中零网络开销，失效时通过 singleflight 合并并发刷新请求，防 PD 雪崩 |
| 分布式事务引擎 | Percolator / 2PC 两阶段提交 + TSO 时间戳 | 在 `RaftKV` 提供的 MVCC/锁原语之上实现真正的跨分片 ACID 原子性与并发冲突检测 |

---

## 2. 整体分层架构与线程模型

### 2.1 系统分层架构

```text
+-------------------------------------------------------------------+
|          业务客户端 (redis-cli / redis-benchmark / SDK)            |
+-------------------------------------------------------------------+
                                  |  Redis RESP2 / RESP3 (TCP)
                                  v
+-------------------------------------------------------------------+
|  [Layer 1] 协议接入与连接管理层 (C++20 Coroutine + epoll Reactor)  |
|            - RespParser 增量状态机 & Pipeline 批处理               |
|            - 令牌桶限流 & 协程会话上下文 (ClientSession)           |
+-------------------------------------------------------------------+
                                  |  Command AST / Txn Context
                                  v
+-------------------------------------------------------------------+
|  [Layer 2] 路由与执行引擎 (Execution Engine)                       |
|            - 单 Key 直通路由 (GET/SET/DEL)                         |
|            - 多 Key 并行扇出与归并 (MGET/MSET/SCAN)                 |
|            - TxnCoordinator (Percolator: Prewrite / Commit)       |
+-------------------------------------------------------------------+
                 |                                   |
     路由缺失/TSO 申请                    分片读写 / 2PC 锁操作
                 v                                   v
+-------------------------------+   +-------------------------------+
|  [Layer 3a] PD Client         |   |  [Layer 3b] Storage Client    |
|  - RegionCache (singleflight) |   |  - RaftKV 节点连接池           |
|  - TSO 批量预取与分发          |   |  - 熔断器 & 退避重试           |
+-------------------------------+   +-------------------------------+
                 |                                   |
                 v                                   v
        [RaftPD 集群 (项目二)]               [RaftKV 集群 (项目一)]
```

### 2.2 协程与多线程调度模型

| 线程组 | 线程数量 | 职责范围 | 并发与同步机制 |
| :--- | :--- | :--- | :--- |
| Main Reactor | 1 | 接收业务客户端 TCP 连接，轮询分发至 Worker Loop | 无阻塞 `accept` + `eventfd` 唤醒 |
| Worker EventLoop 池 | N（CPU 核数） | 每个 Worker 拥有独立 `epoll` 与协程就绪队列；解析 RESP 请求并启动对应协程处理 | 协程绑定在所属 Worker 线程恢复执行（`resume`），连接状态完全无锁 |
| 后端异步客户端池 | 共享/Per-Worker | 维护到 `RaftKV` 与 `RaftPD` 的全双工长连接，将 RPC 响应转为协程 `Awaiter::resume()` | `request_id` 映射 `std::coroutine_handle<>` |

**核心收益**：
1. **单协程线性代码风格**：`auto region = co_await region_cache_->LocateKey(key); auto val = co_await kv_client_->Get(region, key);` 兼具同步代码的可读性与异步非阻塞的高吞吐。
2. **并发扇出零线程切换开销**：`MGET` 涉及 10 个不同分片时，利用 C++20 `WhenAll` 组合器在同一 Worker 线程内并发发出 10 个 RPC，待全部完成再唤醒主协程聚合结果。

### 2.3 核心请求全链路时序

#### 1. 批量读路径（`MGET k1 k2 ... kn`）
1. **流式解析**：`RespParser` 从连接缓冲区零拷贝切出所有 Key。
2. **按分片分组**：协程查本地 `RegionCache`，将 Key 按 `region_id` 分桶（例如分成 3 组），若部分 Key 缺失路由则先触发 PD 刷新。
3. **并发扇出**：通过 `co_await WhenAll(tasks)` 同时向 3 个 `RaftKV` Leader 发起批量读 RPC。
4. **按原序组装**：等待所有协程返回后，按客户端请求的原始 Key 顺序组装 RESP Array 写回连接。

#### 2. 跨分片事务路径（Percolator 2PC）
1. **开启事务（`BEGIN`）**：向 `RaftPD` 申请全局起始时间戳 `start_ts`，初始化本地写缓冲 `WriteBuffer`（支持读己之所写 Read-Your-Own-Writes）。
2. **Prewrite 阶段（`COMMIT` 第一步）**：
   - 选定写集中的第一个 Key 作为 **Primary Key**，其余为 **Secondary Keys**；
   - 并发向所有涉及的 `RaftKV` 分片发送 `Prewrite(key, val, primary, start_ts)`：检查是否存在大于 `start_ts` 的新版本写冲突或他人的 Lock；无冲突则写入 Lock 与待提交数据。
   - 任一分片失败（冲突或超时），立即触发并发 `Rollback` 清理已加锁的 Key 并向客户端返回事务冲突错误。
3. **Commit 阶段（`COMMIT` 第二步）**：
   - Prewrite 全部成功后，向 `RaftPD` 申请 `commit_ts`（严格 `> start_ts`）；
   - **关键同步点**：先向 **Primary Key** 所在分片发送 `Commit(primary, start_ts, commit_ts)`（清除 Lock 并写 Commit 记录）。一旦 Primary Commit 成功，事务即已逻辑提交，可立即向客户端返回 `OK`；
   - 后台异步协程继续向所有 Secondary Keys 发送 `Commit` 清理锁（即便此时 Proxy 崩溃，后续其他事务读到悬挂锁时也会通过查询 Primary 状态自动完成 Rollforward/Rollback）。

---

## 3. 核心模块详细设计

### 3.1 C++20 协程运行时（`Task<T>` & `Awaiter`）

- **`Task<T>`**：自定义惰性/热启动协程返回类型，支持 `co_return`、`co_await` 嵌套调用链（Symmetric Transfer 对称转移优化，避免深层协程调用栈溢出）以及异常透传。
- **`RpcAwaiter`**：封装对 `RaftKV` / `RaftPD` 的异步 RPC 调用；`await_suspend(handle)` 将协程句柄注册到 `PendingCall` 表并发送网络帧；收到回包或超时定时器触发时调用 `handle.resume()` 将协程重新投递回所属 `EventLoop`。
- **`WhenAll` 并发原语**：利用 C++20 `concepts` 约束可等待对象（`Awaitable`），通过原子计数器实现多个子协程并行执行并在最后一个完成时唤醒父协程。

### 3.2 流式 RESP2/RESP3 零拷贝解析器（`RespParser`）

- 采用确定性有限状态机（FSM）增量解析 `+`（SimpleString）、`-`（Error）、`:`（Integer）、`$`（BulkString）、`*`（Array）。
- **零拷贝与 Pipeline 优化**：使用 `std::span<const char>` 直接引用接收 `Buffer` 的可读内存段，只有完整解析出一条命令才推进 `Buffer::Retrieve()`；若一次 `readv` 收到 100 条 Pipeline 命令，单次循环批量调度并在末尾合并一次 `send()` 刷写响应。

### 3.3 `RegionCache` 与 `Singleflight` 防雪崩

- **二级索引**：`std::map<std::string, CachedRegion>` 按 `end_key` 组织区间，`std::shared_mutex` 保护。
- **Singleflight 请求合并**：当热点 Region 发生切主或 Split 导致本地上千个并发协程同时触发 `NotLeader` 时，对同一目标 Key 的 PD 路由刷新请求在 `RegionCache` 内部合并为 **1 次 RPC**，其余协程共同等待该次刷新结果，彻底防止打爆 `RaftPD`。
- **Negative Cache / Backoff**：路由刷新的错误重试遵循指数退避 + 最大重试次数限制，避免死循环重试。

### 3.4 事务与治理机制

- **TSO 批预取优化**：若开启高并发事务模式，Proxy 可向 PD 一次申请 `count = N` 的 TSO 批次，或针对只读/单 Key 操作跳过不必要开销。
- **熔断器（Circuit Breaker）**：针对每个 `RaftKV` Store 维护三态熔断器（`Closed -> Open -> HalfOpen`），连续超时/错误率超阈值时快速失败，保护雪崩下的系统资源。
- **令牌桶限流（Token Bucket）**：按客户端或全局维度平滑限制突发流量。

---

## 4. 对项目一（`RaftKV`）的接口扩展契约

为支撑 `RaftProxy` 的跨分片事务（若需完整 Percolator 能力），项目一（`RaftKV`）在既有 `Put/Get/Delete/Scan` 之上仅需扩展轻量级 MVCC/锁原语（或由 Proxy 通过特定 Key 前缀编码在现有 `RaftKV` 之上实现，视开发节奏二选一）：

- **方式 A（推荐，对 `RaftKV` 零侵入或极低侵入）**：Proxy 利用 Key 命名空间隔离，将每个用户 Key 映射为三类逻辑前缀记录存入 `RaftKV`：
  - `L_<key>`：Lock 记录（存放 `primary_key`、`start_ts`、`ttl`）；
  - `D_<key>_<inv_start_ts>`：Data 多版本记录（按时间戳倒序编码，便于 `Scan` 直接命中最新可见版本）；
  - `W_<key>_<inv_commit_ts>`：Write 提交索引记录（指向 `start_ts` 与操作类型）。
- **优势**：`RaftKV` 现有接口完全无需大改即可直接支撑多版本快照隔离与 Percolator 2PC！同时 `RaftKV` 只需新增 **BatchWrite（单次 Raft Proposal 原子写入多个 Key）** 接口，即可保证单个分片内 `Lock + Data` 写入的原子性。

---

## 5. 核心 C++20 接口抽象与工程目录结构

### 5.1 推荐工程目录结构

```text
raftproxy/
├── CMakeLists.txt
├── include/raftproxy/
│   ├── coro/            # Task<T>, WhenAll, RpcAwaiter, EventLoopExecutor (C++20)
│   ├── protocol/        # RespValue, RespParser, RespEncoder (std::span 零拷贝)
│   ├── route/           # RegionCache, Singleflight, PdClient
│   ├── storage_client/  # KvBackendClient, ConnectionPool, CircuitBreaker
│   ├── txn/             # TxnSession, TxnCoordinator (Percolator), LockResolver
│   └── server/          # ProxyServer, ProxyConfig, CommandDispatcher, RateLimiter
├── src/                 # 对应实现
├── tests/
│   ├── unit/            # RespParser, Task<T>, RegionCache, CircuitBreaker 单元测试
│   ├── integration/     # Mock PD + Mock KV 端到端 2PC 冲突与恢复测试
│   └── bench/           # 协程并发与 RESP Pipeline 压测
└── scripts/             # redis-benchmark 联调与压测脚本
```

### 5.2 关键 C++20 抽象示例

```cpp
namespace raftproxy {

// 1. C++20 Concept 约束可等待对象
template <typename A>
concept Awaitable = requires(A a, std::coroutine_handle<> h) {
  { a.await_ready() } -> std::convertible_to<bool>;
  a.await_resume();
};

// 2. 协程任务抽象
template <typename T = void>
class Task {
 public:
  struct promise_type;
  using handle_type = std::coroutine_handle<promise_type>;
  // 支持对称转移与移动语义
  bool await_ready() const noexcept;
  std::coroutine_handle<> await_suspend(std::coroutine_handle<> awaiting) noexcept;
  T await_resume();
};

// 3. 路由缓存接口
class RegionCache {
 public:
  virtual ~RegionCache() = default;
  virtual Task<StatusOr<CachedRegion>> LocateKey(std::string_view key) = 0;
  virtual Task<void> InvalidateRegion(uint64_t region_id,
                                      std::string_view key_hint) = 0;
};

// 4. 事务协调器接口
class TxnCoordinator {
 public:
  virtual ~TxnCoordinator() = default;
  virtual Task<StatusOr<std::string>> Get(TxnContext* ctx,
                                          std::string_view key) = 0;
  virtual Task<Status> Set(TxnContext* ctx,
                           std::string_view key,
                           std::string_view value) = 0;
  virtual Task<Status> Commit(TxnContext* ctx) = 0;
  virtual Task<Status> Rollback(TxnContext* ctx) = 0;
};

}  // namespace raftproxy
```

---

## 6. 测试验证与故障注入方案

| 故障测试场景 | 注入手段 | 必须满足的正确性不变量 |
| :--- | :--- | :--- |
| 并发写写冲突（Write-Write Conflict） | 两个并发事务同时修改同一 Key（或有交集的多 Key） | 至多一个事务提交成功，另一个必然在 Prewrite 阶段检测到冲突并安全回滚 |
| Primary Commit 后 Proxy 崩溃 | Prewrite 全部成功并 Commit Primary 后杀死 Proxy | 后续任意读取碰到 Secondary 悬挂锁时，通过查询 Primary 状态自动 Rollforward，保证“要么全成、要么全败” |
| Prewrite 半途失败 / 超时 | 2 个分片中第 1 个 Prewrite 成功，第 2 个超时 | 自动触发第 1 个分片的 Rollback 清理锁，不留死锁 |
| 路由过期与 Leader 切换 | 请求中途强制触发 `RaftKV` Leader 切换 | Proxy 捕获 `NotLeader`，通过 Singleflight 刷新 `RegionCache` 后无感重试成功 |
| RESP 半包与恶意大包 | 每字节切片喂入 `RespParser` + 超大 BulkString 测试 | 正确处理半包不崩溃，超限包及时拒绝并断开连接 |

---

## 7. 分阶段开发路线图

| 阶段 | 里程碑名称 | 核心交付物 | 阶段验收标准 |
| :--- | :--- | :--- | :--- |
| M1 | C++20 协程底座 | `Task<T>`、对称转移、`WhenAll`、绑定 `EventLoop` 的 `RpcAwaiter` | 协程嵌套、并发扇出与异常传播单元测试通过，ASan 零内存泄漏 |
| M2 | RESP 协议与 Echo 网关 | `RespParser`（`std::span` 增量解析）、`RespEncoder`、Pipeline 支持 | 用 `redis-cli` 与 `redis-benchmark` 直连压测 Echo/Ping 跑通 |
| M3 | 路由缓存与后端连接池 | `PdClient`、`RegionCache`（含 `Singleflight`）、`KvBackendClient`、熔断限流 | 模拟 `NotLeader` 与节点宕机，验证自动刷新路由与熔断保护 |
| M4 | 单 Key 与多 Key 并发路由 | `GET / SET / DEL / MGET / MSET / SCAN` 全链路打通 | 支持跨多个 `RaftKV` 分片并发扇出与有序归并，结果 100% 正确 |
| M5 | Percolator 2PC 事务引擎 | `TxnContext`、MVCC 键编码、`Prewrite / Commit / ResolveLock` | 通过并发冲突、半途崩溃、悬挂锁自动清理全套故障测试 |
| M6 | 全系统三件套联调与压测 | `RaftProxy + RaftPD + RaftKV` 完整集群联调、`redis-benchmark` 压测报告 | 产出单机 vs 3 分片扩展性对比数据与 P99 延迟分析 |
