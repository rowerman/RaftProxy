# RaftProxy

RaftProxy 是面向 RaftKV 与 RaftPD 的 C++20 接入网关与事务协调器。当前已完成
Phase 1 至 Phase 6 / F6.2。业务模块按 `proxy_feature_record.md` 的 Feature
顺序推进。

## 构建

依赖同级的 `../KV-store` 与 `../RaftPD`，路径可通过 `RAFTKV_SOURCE_DIR`、`RAFTPD_SOURCE_DIR` 覆盖。

```bash
cmake -S . -B build -G Ninja
cmake --build build
ctest --test-dir build --output-on-failure
```

启动 Proxy：

```bash
./build/raftproxy --pd=127.0.0.1:2379 --port=6379
```

Sanitizer 构建：

```bash
cmake -S . -B build-asan -G Ninja -DENABLE_ASAN=ON
cmake --build build-asan
ctest --test-dir build-asan --output-on-failure

cmake -S . -B build-tsan -G Ninja -DENABLE_TSAN=ON
cmake --build build-tsan
ctest --test-dir build-tsan --output-on-failure
```

TSan 的 PD 相关测试由 CTest 自动加载 `tests/tsan.supp`，仅忽略 Protobuf
生成代码中的 TSan 哨兵读取。

全三件套故障与压测：

```bash
./scripts/run_benchmark.sh
```

脚本启动 3 节点 RaftPD、3 Voter RaftKV、Agent 和 RaftProxy，运行并发事务与
`redis-benchmark -t set,get -P 16 -c 100`，并在压测期间强杀当前 RaftKV
Leader。报告保存在本次运行目录的 `work/report.txt`。

