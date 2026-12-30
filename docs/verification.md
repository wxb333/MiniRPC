# 测试与性能复现

按[构建说明](dependencies.md)完成默认 Release 构建后，在仓库根目录运行下列命令。

```bash
bash scripts/test.sh
bash scripts/demo.sh
bash scripts/smoke_echo.sh
bash scripts/smoke_stats.sh
```

## 自动化测试

CTest 包含 7 个目标、共 37 个 GoogleTest 用例。部分用例会在本地启动 TCP 服务和子进程。

| 测试 | 主要检查 |
| --- | --- |
| [frame](../tests/test_frame.cc) | 增量解码、多帧、非法头和长度 |
| [thread_pool](../tests/test_thread_pool.cc) | 有界队列、拒绝、排空 |
| [service_registry](../tests/test_service_registry.cc) | 类型化注册、查找、错误处理 |
| [load_balancer](../tests/test_load_balancer.cc) | 实例变更、随机种子、加权周期 |
| [stats_service](../tests/test_stats_service.cc) | 空输入、求和溢出和统计结果 |
| [rpc_integration](../tests/rpc_integration_test.cc) | 同连接乱序、迟到响应、饱和恢复、关闭和心跳 |
| [process_reconnect](../tests/process_reconnect_test.cc) | 强制终止服务进程、重连后不重放、三实例负载分配 |

可用 `bash scripts/sanitize.sh asan` 开启 ASan 与 UBSan，或用 `bash scripts/sanitize.sh tsan` 单独构建 TSan。后者需要匹配的编译器运行库。脚本使用 `setarch -R` 启动测试，受限容器中可能不可用。

## Echo 压测

在无其他测试负载的机器上执行。脚本会启动独立 Echo 服务并在退出时回收进程。

```bash
for n in 1 8 32; do
  bash scripts/bench_echo.sh --connections 1 --concurrency "$n" \
    --requests 5000 --message-bytes 64 --json-out ".tmp/echo-$n.json"
done
```

每个[客户端工作线程](../bench/minirpc_bench.cpp)在收到结果后再提交下一个请求。成功 QPS 按成功次数除以正式测量时长计算。延迟统计仅含成功调用，从提交前计时到等待线程取得结果，包含本地调度和排队。64 字节指 Echo 消息内容，帧头与协议编码另计。

### 回环样本

WSL2，Ubuntu 20.04，Intel Core i5-1235U，Release，服务端 4 个 worker，预热 20 次，每组正式调用 5,000 次，均无失败或超时。

| 连接数 | 并发数 | 成功 QPS | P99（ms） | 数据 |
| ---: | ---: | ---: | ---: | --- |
| 1 | 1 | 2,902 | 0.94 | [JSON](../bench/results/release_conn1_conc1.json) |
| 1 | 8 | 8,605 | 2.65 | [JSON](../bench/results/release_conn1_conc8.json) |
| 1 | 32 | 13,473 | 7.89 | [JSON](../bench/results/release_conn1_conc32.json) |
| 8 | 8 | 8,656 | 2.57 | [JSON](../bench/results/release_conn8_conc8.json) |

单连接 32 并发这组测量时长约 0.37 秒。各组均为单次闭环短测，未覆盖跨主机通信、长时间稳定性或固定到达率负载。
