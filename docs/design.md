# MiniRPC 设计

## 1. 架构总览

系统分为“网络 I/O / 请求生命周期”和“业务执行”两层。Muduo 只负责 TCP、
EventLoop、Buffer 和定时器；RPC 语义由本项目的 `RpcServer`、`RpcChannel`、
`RpcClient` 实现。

```mermaid
flowchart LR
  subgraph APP["业务线程（非 I/O）"]
    STUB["StatsStub / EchoStub"]
    FUT["std::future<RpcResult<T>>"]
  end

  subgraph CLIENTSIDE["RpcChannel：每端点一个 Muduo EventLoop 线程"]
    P["pending map\nid → completion / deadline / timer / generation"]
    H["OnConnection / OnMessage\nOnTimeout / 心跳"]
    RETRY["TcpClient + Connector\n失败后 500 ms→30 s 退避重连"]
  end

  subgraph SERVERSIDE["RpcServer：一个 Muduo EventLoop 线程"]
    ACC["TcpServer / TcpConnection / Buffer"]
    DEC["FrameDecoder → HandleFrame\n路由、in-flight CAS、输出水位"]
    SEND["queueInLoop → TcpConnection::send"]
  end

  subgraph WORKERS["BoundedThreadPool 工作线程"]
    W["Route::invoke\n类型化 handler"]
  end

  STUB -->|每次调用先选实例| H
  H <--> P
  H -->|Request frame| ACC
  ACC --> DEC
  DEC -->|trySubmit 非阻塞| W
  W -->|Response 已序列化| SEND
  SEND --> ACC
  ACC -->|Response frame| H
  H -->|只 set 一次 promise| FUT
  RETRY -.重连成功后.-> H
```

`RpcClient` 不是第二套 RPC 实现：它只持有静态服务发现、负载均衡器和
`endpoint → RpcChannel` 表。`RpcChannel` 才拥有单条 TCP 长连接和该连接的 pending。

## 2. 目录与职责

| 模块 | 关键文件 | 职责 |
|---|---|---|
| 状态与结果 | `include/minirpc/status.h` | `RpcError`、`RpcResult<T>`、`RpcCallInfo`、`RpcException` |
| 帧协议 | `include/minirpc/frame.h`、`src/frame.cc` | 20 字节网络序头、`FrameDecoder` 增量解析 |
| 信封 | `include/minirpc/envelope.h`、`src/envelope.cc` | 请求/响应 Protobuf 信封及长度/名称校验 |
| 路由 | `include/minirpc/service_registry.h`、`src/service_registry.cc` | 启动期 `Register<Request, Reply>`、异常转换、冻结 |
| 执行器 | `include/minirpc/thread_pool.h`、`src/thread_pool.cc` | 有界队列、`trySubmit`、Drain/Stop 状态、丢弃钩子 |
| 服务端 | `include/minirpc/rpc_server.h`、`src/rpc_server.cc` | 监听、连接状态、准入、背压、优雅停止 |
| 客户端通道 | `include/minirpc/rpc_channel.h`、`src/rpc_channel.cc` | 单连接 pending 状态机、超时、心跳、重连 |
| 客户端门面 | `include/minirpc/rpc_client.h`、`src/rpc_client.cc` | 服务发现、LB、按端点复用 channel、typed future |
| 服务治理 | `include/minirpc/service_discovery.h`、`src/service_discovery.cc` | 静态发现和轮询/随机/SWRR |
| 示例业务 | `examples/echo_service.*`、`examples/stats_service.*` | Echo 故障开关；Stats 统计与溢出检查 |

## 3. 线程归属与所有权规则

| 线程 | 谁创建 | 独占访问的数据 | 禁止事项 |
|---|---|---|---|
| 调用方业务线程 | 应用 | 持有 `future`、获得 `RpcResult`；`RpcClient::addService` 等 API 有各自 mutex | 不在 I/O 线程 `future.get()`；不直接碰 pending |
| `RpcChannel` I/O 线程 | 每个 `RpcChannel::start()` 创建本地 `EventLoop` | `tcpClient_`、`currentConn_`、`pending_`、超时/心跳 timer、decoder、generation | 不执行用户 handler；不等待队列空位 |
| `RpcServer` I/O 线程 | 每个 `RpcServer` 一个本地 `EventLoop` | `tcpServer_`、`connections_`、每个连接的 `ConnState`、`FrameDecoder`、outputBuffer | 不在 I/O 线程 sleep/执行业务；不阻塞等待线程池 |
| `BoundedThreadPool` worker | `RpcServer::start()` | 只执行业务 handler；局部序列化/响应数据 | 不直接访问 `connections_`/pending；回包必须 `queueInLoop` |
| main / demo 控制线程 | 应用 | 启动/停止对象、读 `ServerStats`/`ClientStats` 快照 | 不在对象析构后继续使用；不在 handler 内调用 `RpcServer::stop()`（它会 join I/O 线程） |

关键并发规则：

1. `RpcChannel::submit()` 可在任意线程调用；它只把任务 `queueInLoop` 到自己的
   EventLoop，I/O 线程中的 pending 表不需要锁。生命周期关闭标志用原子变量，并在
   `lifecycleMutex_` 下保证提交/关闭不与 `loop_` 指针销毁赛跑。
2. `RpcServer` 的 `OnConnection`/`OnMessage` 都在自己的 I/O 线程。每个连接的
   `ConnState`（原子 in-flight 计数）用 `shared_ptr` 保存，工作线程也持有它；
   连接析构后状态仍安全，直到工作完成。
3. 跨线程交给 worker 的是 **值拷贝/移动** 的 `RequestEnvelope`、request ID、
   service/method 字符串和序列化 payload，以及 `TcpConnectionPtr` +
   `shared_ptr<ConnState>`。**不传 `Buffer*` 视图、不传 `TcpConnection*` 裸指针**。
   worker 完成后通过 `conn->getLoop()->queueInLoop(...)` 回到连接所属 EventLoop
   调用 `conn->send()`；若连接已断开，`SendNow` 检查 `connected()` 并安全放弃。
4. `ServiceRegistry` 用 `shared_mutex` 保护注册/查找；`RpcServer::start()` 调用
   `freeze()`，之后注册抛 `std::logic_error`，所以查找返回的 `Route*` 在 registry
   生命周期内稳定。handler 可以被多个 worker 并发调用，业务需要自行保证线程安全；
   Echo/Stats handler 不共享可变业务状态。
5. `ClientStats`/`ServerStats` 由原子计数器快照而来；不把统计读取作为同步机制。

## 4. 客户端 pending 生命周期与“恰好完成一次”

### 4.1 状态与数据结构

```cpp
struct Pending {
  Completion completion;                 // 内部 RpcClient 里只 set promise
  steady_clock::time_point deadline;     // 调用方提交时用单调时钟算好
  muduo::net::TimerId timer;
  bool hasTimer;
  uint64_t generation;                   // 此次连接代次，随结果返回
  uint64_t requestId;
  int64_t timeoutMs;
};
std::unordered_map<uint64_t, Pending> pending_;  // 只在 I/O 线程读写
```

`nextRequestId_` 是原子递增的非零 uint64；`pending_.emplace` 前显式检查碰撞。
`RpcChannel::SubmitInLoop` 仅在 `connected_` 且 `currentConn_` 存在时接受请求；
否则立刻本地失败，**不把未连接请求偷偷排队**。这使“调用是否已发送”边界明确，
也避免重连后意外重发。

### 4.2 时间线

```mermaid
sequenceDiagram
  participant App as 调用方线程
  participant Ch as RpcChannel I/O
  participant Srv as RpcServer I/O
  participant W as 业务 worker
  App->>Ch: submit(service, method, payload, timeout)
  Note over Ch: 生成 requestId；queueInLoop 前已算 deadline；检查 connected/maxPending
  Ch->>Ch: pending_.emplace + 定时器 + pendingCount++
  Ch->>Srv: Request frame（信封含剩余 timeout_ms）
  Srv->>Srv: FrameDecoder；信封/路由校验；inflight++；trySubmit
  Srv->>W: work（值语义 envelope、TcpConnectionPtr）
  W->>W: Parse Request → handler → Serialize Reply
  W-->>Srv: queueInLoop(response)
  Srv-->>Ch: Response frame
  Ch->>Ch: 找到并 erase pending；cancel timer；complete
  Ch-->>App: promise.set_value → future ready
  alt 本地计时器先到
    Ch->>Ch: erase pending；complete(DEADLINE_EXCEEDED, remote=false)
    Srv-->>Ch: 后续迟到 Response；查不到 pending
    Ch->>Ch: lateResponses++，不再 complete
  end
```

### 4.3 四个完成入口必须是同一个“取走者”

所有路径都在**同一个 I/O 线程**执行：

| 入口 | 函数 | 行为 |
|---|---|---|
| 正常/错误响应 | `Impl::HandleFrame(kResponse)` | `find → move → erase → cancel timer → completion` |
| 本地超时 | `Impl::OnTimeout(id)` | `find → move → erase → completion(DEADLINE_EXCEEDED)` |
| 连接断开 | `Impl::OnConnection(false) → FailAllPending(DISCONNECTED)` | 对每个 pending：取消 timer、move、全部 erase、逐个 completion |
| 主动关闭/停止 | `Impl::CloseInLoop() → FailAllPending(CLOSED)` | 先设置关闭标志/停止重连，再让所有已接受调用得到明确结果 |

只有 `erase` 成功、拿走 `Pending` 的路径会调用 `completion`。完成之后 promise 已
无 pending 可找，因此**迟到/重复/不匹配响应不会再次完成任何 promise**；它们只会增加
`lateResponses`。`OnTimeout` 里移动出的 completion 在 erase 之后调用，不在任何锁下。

`Impl::HandleFrame(kResponse)` 在响应信封本身损坏时返回 fatal，`OnMessage` 会先
`FailAllPending(PROTOCOL_ERROR)` 再关闭连接；不会让解析异常穿过 loop。

### 4.4 generation 与旧连接回调

`OnConnection(true)` 时 `currentConn_ = conn`、`currentGeneration_++`，结果
`RpcCallInfo.connectionGeneration` 记录这一代。消息和关闭回调先比较
`conn == currentConn_`；旧连接的迟到关闭/消息不会清除新连接的 pending，也不会覆盖
`currentConn_`。由于所有状态变更都在同一 I/O 线程，**比较指针和按键 erase 就是
串行化点**；generation 同时进入结果和统计，用于区分重连前后的调用。

### 4.5 为什么未来结果能对应正确调用者

每个调用者有自己的 `std::promise<RpcResult<Reply>>` 和请求 ID。响应只携带 ID；
I/O 线程查到 `Pending` 的 completion，它闭包捕获的就是该 promise 的
`shared_ptr`。因此即使 B、C、A 乱序返回，B 的响应只能完成 B 的 promise，A/C 同理。
`RpcClient::CallAsync` 在 completion 中完成 `Reply.ParseFromString` 并设置调用信息
（requestId、generation、targetEndpoint、elapsed）。解析失败是本地
`RPC_PROTOCOL_ERROR`，不会伪装成远端业务错误。

### 4.6 超时语义

- 超时起点是 `RpcChannel::submit()` 调用时用 `steady_clock` 算出的 deadline，不是
  等到 I/O 线程才开始计时；所以排队到 EventLoop 的延迟也算在预算内。
- 发送时把剩余毫秒写入 `RequestEnvelope.timeout_ms`（剩余为 0 时改为 1 ms；
  超过 uint32 上限则截断）。`timeout == 0` 表示关闭本地 timer，也不发预算。
- 服务端在 worker 开始前检查 `deadline`；过期则不执行 handler 并回远端
  `DEADLINE_EXCEEDED`。**已经开始执行的 C++ 函数无法被安全中断**；客户端本地超时
  不通知服务端，服务端仍可能完成并进入 `lateResponses`。
- 首版默认不自动重试。Muduo 重连只恢复未来新请求用的连接；旧 pending 已在断线时
  以 `DISCONNECTED` 结束，调用方必须自行决定写操作是否幂等后再重试。

## 5. 服务端请求路径、背压与过载

### 5.1 `RpcServer::Impl::HandleFrame`

1. Ping → 立即回 Pong（不进线程池）。
2. Request → `DecodeRequestEnvelope`：
   - 信封坏：`invalidEnvelopes++`，回 `INVALID_ARGUMENT`，继续解析后续帧；
   - 服务端已 `stopping_`：回 `UNAVAILABLE`；
   - `ServiceRegistry::Lookup` 失败：分别回 `UNKNOWN_SERVICE` / `UNKNOWN_METHOD`。
3. **第一道背压：单连接 in-flight 上限**。`ConnState::inFlight` 是 `atomic<size_t>`，
   用 CAS 在 `maxInFlightPerConnection` 内加 1；拿不到名额直接
   `RESOURCE_EXHAUSTED`。
4. **第二道背压：发送缓冲水位**。`conn->outputBuffer()->readableBytes() >
   maxPendingOutputBytes` 时直接 `RESOURCE_EXHAUSTED`，避免请求无界累积。
5. **第三道背压：有界业务队列**。`outstandingReplies_++` 后调用
   `executor_->trySubmit(work, on_discard)`；`trySubmit` 只在锁内 O(1) 返回真假，
   永不等待空位。失败则回 `RESOURCE_EXHAUSTED` 并撤销所有计数。
6. `work` 已在 EventLoop 内把  `requestId`、`RequestEnvelope`、路由指针、`TcpConnectionPtr`
   和 `shared_ptr<ConnState>` 复制走；worker 只做 protobuf 解析、handler、序列化。
   之后通过 `conn->getLoop()->queueInLoop` 发响应，并减少 in-flight/outstanding。

由于 `maxInFlightPerConnection`、队列容量和输出水位都在 **I/O 线程的准入路径**做
O(1) 检查，过载时网络线程仍然能继续 `accept/read` 并立即回错误，不会被
`queue.push` 或 `condition_variable::wait` 卡住。Echo/Stats 的 `delay_ms` sleep
只在线程池 worker 中。

### 5.2 `BoundedThreadPool` 状态机与排空

```text
Running --stopAccepting()/shutdownFor()--> Draining --shutdownFor()--> Stopped
trySubmit 接受                     trySubmit 拒绝              trySubmit 拒绝
```

- `trySubmit(task)` / `trySubmit(task, onDiscard)` 在 Running 且队列未满才入队。
  `rejected_` 计数覆盖满队列和 Draining/Stopped。
- `workerMain` 捕获所有异常，异常 task 不会让线程退出；统计里计入 `exceptions`。
- `stopAccepting()` 只是让新提交失败；已入队任务仍允许被 worker 取走。
- `shutdownFor(drain_timeout)`：
  1. 状态置 Draining；
  2. 最多等 `drain_timeout` 让 `queue_.empty() && active_ == 0`；
  3. 超时后把仍未开始的队列任务 **显式取出并丢弃**，在锁外调用每个
     `onDiscard`（服务端把它变成 `UNAVAILABLE` 回包）；
  4. 置 Stopped 并 join workers；**正在执行的 C++ 函数不能强杀，join 仍会等它结束**。
  因此排空期限约束的是“还没开始的任务”，对“运行中的任意 C++ 函数”只能等，这一
  限制在 API 注释和文档中写明。

`RpcServer::stop()` 的完整顺序：

1. `stopping_ = true`；网络线程仍运行，新 Request 得到 `UNAVAILABLE`。
2. `executor_->shutdownFor(shutdownDrainTimeout)`；排队超时任务通过 onDiscard 回
   `UNAVAILABLE`，然后 join 掉已经启动的 worker。
3. 在 I/O 线程里 `BeginNetworkDrain` → 轮询 `outstandingReplies_==0` 且所有连接的
   `outputBuffer` 为空，最多等 `shutdownNetworkGrace`。
4. 清空 `connections_`，在 I/O 线程里销毁 `TcpServer`（关闭监听 socket 和所有连接），
   再 `quit()` EventLoop 并 join I/O 线程。
5. `RpcServer::stop()` 幂等；析构再调用一次无副作用。`client.close()` 对应地
   关闭心跳、停止 TcpClient 重连、`forceClose` 当前连接、`FailAllPending(CLOSED)`、
   退出 channel loop 并 join。关闭返回前已接受的 future 全部就绪。

## 6. 连接、重连、心跳与负载均衡

### 6.1 连接复用

`RpcClient::Impl::channels_` 的 key 是 `instance.endpoint()`（`host:port`）。
`SubmitRaw` 的顺序严格是：

1. `StaticDiscovery::get(service)` 拿一份实例列表快照；
2. `LoadBalancer::select(service, instances)` 选一个 `Instance`；
3. 用该实例 endpoint `GetOrCreateChannel`（已存在则复用）；
4. `channel->submit(...)`。

第 3 步命中后就复用同一条 TCP 长连接；只有通道数增加或 endpoint 变化才新建。
`addService/updateService` 只改快照，不会为每次请求新建连接。旧 endpoint 上已有
的 channel 不主动隔离/关闭：正在执行的调用可继续，新调用按新快照选择；这是
首版的已知行为，不是动态发现一致性保证。

### 6.2 重连与心跳

- `TcpClient` 在 `ClientOptions.autoReconnect=true` 时 `enableRetry()`；Connector
  的退避由 Muduo 内置为 500 ms 起步、指数增长、30 s 上限。第一次重连成功记入
  `reconnects`/`connectionGeneration`。
- 重连由旧连接关闭回调触发。旧 pending 已在 `OnConnection(false)` 中完成本地
  `DISCONNECTED`；新连接不携带旧 pending，旧回调的 `conn` 不等于 `currentConn_` 被忽略。
- 心跳是可配置的：`heartbeatInterval > 0` 时 `runEvery` 发 Ping，发送后启动
  `heartbeatTimeout` 的 deadline timer；收到同 ID Pong 取消 timer 并计
  `pongsReceived`；超时则 `forceClose` 旧连接，让 Connector 重连。`heartbeatInterval=0`
  即关闭。空闲（无业务请求）不会误判为失效，只有心跳超时才判断连接坏。
- `ClientOptions.maxPendingRequests` 是本地保护；`maxPendingRequests` 默认 1024，
  满时立即本地 `RESOURCE_EXHAUSTED`。客户端不阻塞等待 I/O 线程。

### 6.3 负载均衡（`src/service_discovery.cc`）

- **Round Robin**：per-service cursor，`cursor++ % size`；空列表返回 `nullopt`。
- **Random**：`std::mt19937_64` 固定种子可重复测试；每个 service 共享该 RNG。
- **Smooth Weighted Round Robin**：per-service `current[id]`，每轮对每个实例加权重，
  选最大者，**只从被选实例减去总权重**（Nginx 式）；`reset(service)` 清状态。
  例如权重 `5:1:1` 的 7 次周期为 `A,A,B,A,C,A,A`，7000 次为 5000/1000/1000。
- `ValidateInstances` 在 `StaticDiscovery::update` 和 `LoadBalancer::select` 检查：
  非空 id/host、端口非零、weight ∈ [1,1,000,000]、id/endpoint 不重复、权重和
  不溢出 int64；非法值抛 `std::invalid_argument`，不静默跳过。
- 空列表被允许；`RpcClient` 得到 `nullopt` 后立即本地 `UNAVAILABLE`，不会挂起。
- 每次请求先选实例再走该 endpoint 的 channel。失败后不会自动换实例重试：避免
  在不知道业务幂等性的情况下重复副作用；切换实例/重试由上层决定。

## 7. 示例应用的错误处理

### EchoService

- `Echo` 正常回显 `message` 和 `instance_id`；`delay_ms` 是仅供测试的 worker 内
  `sleep_for`；`injected_error != RPC_OK` 时抛
  `RpcException(injected_error, "injected EchoService business error")`。
- handler 抛出的 `RpcException` 被 `ServiceRegistry::Register` 的包装器转为错误码；
  其它异常转 `INTERNAL`。worker 捕获一切，I/O 线程不受影响。

### StatsService

`ComputeSummary` 规则（`examples/stats_service.cc`）：

- 空数组 → `INVALID_ARGUMENT "values must not be empty"`；
- 超过 10000 个元素 → `INVALID_ARGUMENT`（包含上界提示）；
- 使用 `int64_t` 手工加前溢出检查：正数 `sum > INT64_MAX - value`，负数
  `sum < INT64_MIN - value` 时拒绝 `INVALID_ARGUMENT`，不产生未定义行为；
- `count=size, min=min, max=max, sum=int64和, mean=double(sum)/count`；
  `[2,4,6,8]` 得 `count=4,min=2,max=8,sum=20,mean=5.0`，参考
  `tests/test_stats_service.cc` 独立构造期望。
- 输入 `values` 上限在 handler 中检查（而不是只依赖 protobuf 字节上限）；负数、
  单值、全零、精度 `1/3` 的近似都有单测。

## 8. 设计取舍

| 决策 | 选择 | 后果 |
|---|---|---|
| 网络底座 | Muduo + 自写 RPC 状态机 | 复用事件循环与网络缓冲区；Muduo v1.0.9 需要旧 Boost 适配 |
| 序列化 | Protobuf 普通 message；显式类型化注册 + 手写 Stub | 不引入弃用 generic service/RpcChannel；方法分派表自己控制错误码 |
| 客户端 I/O | 每 endpoint 一个 EventLoop 线程 | 逻辑清晰、pending 无锁；连接数很多时线程数线性增长（首版未做共享 I/O loop 池） |
| 服务端 I/O | 一个 EventLoop，业务工作入线程池 | 单 loop 简单可诊断；没有用 `TcpServer::setThreadNum` 扩展多 I/O 线程 |
| 超时 | 本地单调时钟；预算随请求发；不取消运行中 handler | 不让超时产生不安全的内存回收；写操作可能已执行，调用方须考虑幂等 |
| 重试 | 默认不自动重试；重连复用 TcpClient | 不重复业务副作用；弱网下连接恢复较慢（500 ms 起） |
| 服务发现 | 静态内存快照 + 3 种 LB；无 ZooKeeper | 适合演示/单机压测；动态注册中心接口未落地 |
| 连接许可 | in-flight、发送水位、业务队列三层限制 | 过载可快速失败且能恢复；拒绝时没有 per-method 优先级 |
| 关闭 | 有界排空队列；运行中函数 join；网络 grace | “有界”不等于能强制终止阻塞 handler |
