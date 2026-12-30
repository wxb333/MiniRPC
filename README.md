# MiniRPC

基于 **C++17、Muduo 和 Protobuf** 的异步 RPC 框架，面向 Linux。客户端在一条 TCP 长连接上并发提交多个请求，服务端用有界线程池执行业务，响应按请求 ID 返回对应的 `std::future`。

[快速开始](#快速开始) · [架构设计](docs/design.md) · [通信协议](docs/protocol.md) · [测试与压测](docs/verification.md)

## 一条连接，三个并发请求

[Echo 示例](examples/demo_main.cpp) 按 A、B、C 的顺序提交请求，分别模拟 500、50、220 ms 的业务耗时。B 最先完成，A 最后完成。每个调用者仍能拿到自己的结果。

```text
ORDER actual=B,C,A all_futures_have_their_own_value=true
```

如果调用超时，客户端会移除对应的等待记录。迟到的响应不会影响同一连接上的下一次调用。

```text
LATE_RESPONSE ignored=true late_responses=1 pending=0
```

## 快速开始

在 Linux 或 WSL 中准备 GCC/G++、CMake 3.16+、Make、Git、Python 3、tar 和 bzip2。首次构建需要联网获取[固定版本的依赖](docs/dependencies.md)，安装目录为项目内的 `.deps/`。

```bash
git clone https://github.com/wxb333/MiniRPC.git
cd MiniRPC
export MINIRPC_JOBS=4
bash scripts/bootstrap_deps.sh
bash scripts/build.sh
bash scripts/test.sh
bash scripts/demo.sh
```

`demo.sh` 自动启动和回收服务进程，依次验证正常调用、乱序响应、超时与迟到响应、过载恢复、进程退出后重连。全部通过时输出 `DEMO_OK all_steps_passed=true`。

### 运行一个统计服务

在第一个终端启动服务端。

```bash
./build/minirpc_stats_server --port 50052 --log-requests
```

在另一个终端进入项目目录，提交一组整数。

```bash
./build/minirpc_stats_client --port 50052 --values "2,4,6,8"
```

返回结果包含 `count=4 min=2 max=8 sum=20 mean=5.000000`。也可以用 `bash scripts/smoke_stats.sh` 自动完成同一流程。

### C++ 客户端

下面的调用片段使用示例中的 [StatsStub](examples/stats_service.h)。可以在提交请求与获取结果之间安排其他工作。

```cpp
minirpc::RpcClient client;
client.addService("minirpc.StatsService",
                  {minirpc::Instance{"stats-1", "127.0.0.1", 50052, 1}});
if (!client.connectAll(std::chrono::seconds(2))) {
    return 1;
}

minirpc_examples::StatsStub stub(client);
minirpc::SummaryRequest request;
for (int value : {2, 4, 6, 8}) {
    request.add_values(value);
}
minirpc::CallOptions options;
options.timeout = std::chrono::seconds(1);
auto future = stub.SummaryAsync(request, options);

auto result = future.get();
if (!result.ok()) {
    return 1;
}
std::cout << result.value().mean() << '\n';
```

## 请求路径

```mermaid
flowchart LR
  A[Client] -->|选择实例| B[RpcChannel]
  B -->|TCP| C[RpcServer]
  C -->|查找方法| D[ServiceRegistry]
  D -->|提交任务| E[BoundedThreadPool]
  E -->|回到 IO 线程| C
  C -->|返回响应| B
  B -->|匹配请求 ID| F[Future]
```

| 模块 | 实现 |
| --- | --- |
| [通信协议](src/frame.cc) | 20 字节网络序帧头，增量解码 Protobuf 信封，默认消息体上限 4 MiB |
| [请求生命周期](src/rpc_channel.cc) | 每个端点复用通道，在所属 EventLoop 中串行处理响应、超时、断线与关闭 |
| [服务端](src/rpc_server.cc) | 类型化路由，限制单连接在途量和输出积压，业务队列饱和时返回 `RESOURCE_EXHAUSTED` |
| [服务发现](src/service_discovery.cc) | 静态实例列表，支持轮询、随机和平滑加权轮询 |

**故障语义**　客户端超时后，已经开始的业务仍可能执行完毕。心跳可选，断线重连只恢复通信，旧请求不会自动重放。写操作的幂等性由业务层处理。

## 性能样本

WSL2 / Ubuntu 20.04，Release 构建，TCP 回环，单连接，4 个服务端工作线程。每轮预热 20 次，随后发送 5,000 次 Echo 请求，业务消息为 64 字节。

| 并发数 | 成功调用 | 成功 QPS | P99 |
| ---: | ---: | ---: | ---: |
| 1 | 5,000 | 2,902 | 0.94 ms |
| 8 | 5,000 | 8,605 | 2.65 ms |
| 32 | 5,000 | 13,473 | 7.89 ms |

每组为单次短测。并发增加时，吞吐和尾延迟都上升。结果仅描述本机回环环境，详见[复现步骤](docs/verification.md)和[原始 JSON](bench/results)。

## 代码导航

- [include/minirpc](include/minirpc) 和 [src](src) 包含公共接口与实现。
- [proto](proto) 定义通用信封、Echo 和 Stats 消息。
- [examples](examples) 包含服务注册、客户端调用及多进程示例。
- [tests](tests) 覆盖协议、线程池、路由、负载均衡与跨进程故障恢复。
- [第三方许可证](docs/licenses) 随仓库提供，依赖源码由构建脚本获取。
