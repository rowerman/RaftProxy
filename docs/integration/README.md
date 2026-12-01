# integration

- 负责功能：编排 RaftPD、RaftKV、Agent 与 RaftProxy 的真实进程集群，执行
  事务一致性、Leader 故障切换和 Redis Pipeline 压测。
- 被哪些模块调用：开发者命令与 CTest `full_cluster_integration`。
- 调用了哪些模块：`raftpd_server`、`pd_kv_agent`、`raftkv_server`、
  `raftproxy`、`full_cluster_txn_test`、`redis-benchmark`。
- 修改时注意：只终止本次运行目录登记的 PID；故障测试必须保留日志和报告；
  测试客户端必须校验事务双 Key 一致，而不是只看命令是否返回成功。

## 当前拓扑

当前 RaftPD Agent 上报一个覆盖全键空间的逻辑 Region，三台 RaftKV 组成该
Region 的 Voter 副本。集成测试验证该拓扑下的 Leader 故障接管；多 Region
Split 不在 F6.2 范围内。

## full_cluster_txn_test

测试程序通过原生 RESP socket 执行：

- 普通 `SET / GET / MGET / MSET / DEL`。
- 同一连接的 `BEGIN / SET / GET / COMMIT`。
- 多连接双 Key 事务，写入前建立故障屏障，故障后继续提交。
- 新只读事务校验所有已成功事务的两个 Key，确认不存在半提交。

## run_benchmark.sh

默认执行完整验收：

```bash
./scripts/run_benchmark.sh
```

脚本启动 3 节点 RaftPD、3 Voter RaftKV、Agent 和 RaftProxy，并在集成事务工作
负载与 `redis-benchmark -t set,get -P 16 -c 100` 运行期间对当前 RaftKV Leader
执行 `kill -9`。CSV 报告保留 QPS、P50、P95 和 P99。

常用环境变量：

```text
BENCHMARK_REQUESTS            默认 100000
BENCHMARK_CLIENTS             默认 100
BENCHMARK_PIPELINE            默认 16
PD_PORT_BASE / KV_PORT_BASE   默认 19001 / 20001
PROXY_PORT                    默认 16379
AUTO_BUILD                    默认 1
RUN_DIR                       必须为空，默认在构建目录下创建
```
