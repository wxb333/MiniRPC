# MiniRPC v1 协议

首版是“一条 TCP 连接上的一问一答二进制 RPC”，同一连接可同时存在多个请求。
应用层帧由固定 20 字节头 + Protobuf 信封消息体组成。
实现入口是 `include/minirpc/frame.h` 与 `src/frame.cc`，信封实现是
`include/minirpc/envelope.h` 与 `src/envelope.cc`。

## 1. 固定帧头（20 字节）

所有多字节整数使用**网络字节序（大端）**；实现逐字节移位写入/读出，不把 C++ 结构体
内存当作协议。

| 偏移 | 长度 | 字段 | 约定 |
|---:|---:|---|---|
| 0 | 4 | Magic | 固定 ASCII `M R P C` = `4d 52 50 43` |
| 4 | 1 | Version | v1 为 `1` |
| 5 | 1 | Type | `1`=Request，`2`=Response，`3`=Ping，`4`=Pong |
| 6 | 2 | Flags | 首版保留，必须为 `0`；非零视为协议错误 |
| 8 | 8 | Request ID | 无符号 64 位；普通调用使用非零 ID |
| 16 | 4 | Payload Length | **仅**表示消息体字节数，不含 20 字节头 |

`Request ID` 以头部为准，信封里没有重复的请求 ID。客户端每个 `RpcChannel`
生成单调递增的非零 ID；客户端断线重连后不重用旧 pending、不自动重放请求。

## 2. 固定十六进制样例

一个完整请求（共 **54 字节**）：请求 ID `0x0102030405060708`，body 是
`minirpc.EchoService` / `Echo` 的请求，业务 payload 为 `"hi"`（2 字节），
剩余超时预算 `500 ms`：

```text
4d525043 01 01 0000 0102030405060708 00000022
0a13 6d696e697270632e4563686f53657276696365
1204 4563686f
1a02 6869
20 f403
```

把空格去掉，完整测试字符串是：

```text
4d525043010100000102030405060708000000220a136d696e697270632e4563686f5365727669636512044563686f1a02686920f403
```

**独立核对：**

- 前 20 字节是头：`MRPC` + version `01` + type `01` + flags `0000` +
  request ID `0102030405060708` + length `00000022`（34 十进制）。
- body 34 字节，按 Protobuf wire 解码：
  - `0a 13`：field 1（string，wire type 2），长度 19，ASCII
    `minirpc.EchoService`；
  - `12 04`：field 2，长度 4，ASCII `Echo`；
  - `1a 02`：field 3（bytes），长度 2，ASCII `hi`；
  - `20 f4 03`：field 4（uint32），varint `f4 03` = 500。
- 总长 `20 + 34 = 54`；`FrameTest.FixedHeaderBytesAndNetworkOrder`、
  `FrameTest.FixedCompleteSampleAndEnvelopeFields` 在
  `tests/test_frame.cc` 中直接断言这个十六进制样例、字段值和长度。

## 3. 消息体：Protobuf 信封

消息体由 `proto/minirpc.proto` 定义；使用的是普通 Protobuf message，不依赖
已弃用的 generic services 或 RPC 代码生成插件。

### 3.1 Request（Type=1）

```protobuf
message RequestEnvelope {
  string service = 1;       // 完整服务名，例如 minirpc.StatsService
  string method = 2;        // 方法名，例如 Summary
  bytes payload = 3;        // 业务请求消息的序列化字节
  uint32 timeout_ms = 4;    // 发送时剩余预算；0 表示未设置
}
```

- `service`、`method` 必须非空、不含 NUL、各不超过 128 字节；否则信封无效。
- `payload` 可以为空字节串（例如默认构造的 proto3 消息序列化结果）；是否业务合法由
  类型化 handler 的参数解析和业务逻辑决定。
- `timeout_ms` 是**发送时**剩余的端到端预算（毫秒），由客户端用单调时钟计算。
  它只用于服务端在开始执行前发现已过期；**不是强制取消信号**。运行中的 C++
  handler 不会被中断。

### 3.2 Response（Type=2）

```protobuf
enum RpcStatusCode { RPC_OK = 0; /* 见下表 */ }

message ResponseEnvelope {
  RpcStatusCode code = 1;
  string message = 2;
  bytes payload = 3;        // 仅 code == RPC_OK 时为业务回复
}
```

- 错误响应的 `message` 最长 4096 字节，服务端会截断过长消息。
- 收到非 `RPC_OK` 时客户端忽略 `payload`，用 `code`/`message` 形成失败结果。
- 进行中的请求 ID 若已完成（超时等待者已退出），后续响应仍可能到达；它找不到
  pending 记录，被计为 `lateResponses` 并忽略，不会再次完成任何 promise。

### 3.3 Ping（Type=3） / Pong（Type=4）

- 消息体必须为空（`payloadLength == 0`），仍然使用 20 字节头。
- Request ID 必须非零；Pong 必须回显对应 Ping 的 ID，这是唯一匹配方式。
- 服务端收到合法 Ping 立即回 Pong，不进入业务线程池。
- 客户端启用心跳时按 `heartbeatInterval` 发送 Ping，在 `heartbeatTimeout` 内没收到
  同 ID Pong 会强制关闭旧连接并交给 Muduo Connector 重连。`heartbeatInterval=0`
  可完全关闭心跳。
- 不匹配/非预期的 Pong 被忽略；普通 RPC pending 表不把 Pong 当响应。

## 4. 状态码与失败来源

`remote=true` 表示 `ResponseEnvelope` 由对端收到；本地失败 `remote=false`。
`RpcError` 只有 `code`、`remote`、`message`（以及调用信息 `RpcCallInfo`），不会把
本地超时伪装成远端返回。

| 数值 | 枚举 | 产生位置 | 含义 |
|---:|---|---|---|
| 0 | `RPC_OK` | 服务端 / 本地成功 | 成功 |
| 1 | `RPC_CANCELLED` | 保留 | 已定义，首版没有取消接口，不主动发出 |
| 2 | `RPC_UNKNOWN` | 本地/未知枚举 | 未知状态或未初始化结果 |
| 3 | `RPC_INVALID_ARGUMENT` | 主要远端 | 信封/业务参数解析失败或业务校验失败（如 Stats 空数组/上限/溢出） |
| 4 | `RPC_DEADLINE_EXCEEDED` | 本地或远端 | 本地计时器到期（常用），或服务端在开始前发现预算耗尽 |
| 5 | `RPC_UNKNOWN_SERVICE` | 远端 | 路由表没有该服务 |
| 6 | `RPC_UNKNOWN_METHOD` | 远端 | 服务存在但方法不存在 |
| 7 | `RPC_ALREADY_EXISTS` | 保留 | 已定义；重复注册在启动阶段抛 C++ 异常，不在线上发出 |
| 8 | `RPC_RESOURCE_EXHAUSTED` | 远端或本地 | 业务队列满、单连接 in-flight 上限、发送高水位；或本地 pending 上限 |
| 9 | `RPC_NOT_CONNECTED` | 本地 | channel 未启动/尚未连接，调用不被排队 |
| 10 | `RPC_DISCONNECTED` | 本地 | 已发送请求的连接断开 |
| 11 | `RPC_CLOSED` | 本地 | `RpcChannel::close()` / `RpcClient::close()` 时仍未完成的请求 |
| 12 | `RPC_INTERNAL` | 远端或本地 | 业务 std::exception/未知异常、序列化错误等 |
| 13 | `RPC_UNAVAILABLE` | 远端 | 服务正在停止，或已接收任务在排空超时后被显式丢弃 |
| 14 | `RPC_PROTOCOL_ERROR` | 本地 | 对端响应信封损坏等本地检测到的协议问题 |

具体路径（可在 `src/rpc_server.cc`、`src/rpc_channel.cc`、`src/rpc_client.cc` 搜索）：

- 服务端 `Lookup` 找不到服务 → `UNKNOWN_SERVICE`；找得到服务但没方法 →
  `UNKNOWN_METHOD`，均为 `remote=true`。
- envelope 解析成功但业务 `payload` 解析失败 → `INVALID_ARGUMENT`（remote）。
- handler 抛 `RpcException(code, msg)` → 使用该 code（`RPC_OK` 被规整为 `INTERNAL`）；
  抛其它 `std::exception`/未知异常 → `INTERNAL`。`ServiceRegistry` 捕获所有异常，
  worker 不会死。
- 线程池 `trySubmit` 返回 false（队列满）→ `RESOURCE_EXHAUSTED`，消息
  `business thread pool queue is full`。
- 单连接 in-flight 超过 `maxInFlightPerConnection` → `RESOURCE_EXHAUSTED`。
- `conn->outputBuffer()` 超过 `maxPendingOutputBytes` → `RESOURCE_EXHAUSTED`。
- 服务端 `stopping_` 已为真，或任务在排空超时后被丢弃 → `UNAVAILABLE`。
- 客户端 `CallOptions.timeout > 0` 的单调计时器先到 → 本地 `DEADLINE_EXCEEDED`；
  服务端此时仍可能执行完并回包，客户端计数 `lateResponses` 后忽略。
- 客户端断开/关闭：`OnConnection(false)` 取走所有 pending → 本地
  `DISCONNECTED`/`CLOSED`，不重试；关闭后后续提交 → 本地 `CLOSED`。
- 客户端未连接时提交 → 本地 `NOT_CONNECTED`，不会被偷偷排队。

## 5. 增量解析与校验顺序

`FrameDecoder::next(muduo::net::Buffer*, FrameHeader*, std::string* body,
std::string* error)` 最多消费一帧，返回：

- `kNeedMore`：可读字节少于 20，或未收齐 `20 + payloadLength`；**不消费任何字节**。
- `kFrame`：头部及 body 完整，消费这一帧；剩余字节（可能是下一帧或半帧）保留。
- `kProtocolError`：按策略丢弃缓冲区全部字节，调用方记录原因并强制关闭连接。

`src/frame.cc` 的校验顺序是：

1. `input->readableBytes() < 20` → 返回 `kNeedMore`，不 peek 常驻内存以外的东西。
2. 复制 20 字节头并逐项校验：
   - Magic == `MRPC`；
   - Version == `1`；
   - Type ∈ {1,2,3,4}；
   - Flags == 0；
   - Request ID != 0；
   - Ping/Pong 的 Payload Length == 0。
   任一项失败 → `kProtocolError`（错误字符串指明原因），**在等待/分配 body 之前**。
3. `payloadLength > maxBodyBytes` → 立即 `kProtocolError`，即使 body 尚未到达；
   默认上限 `4 MiB = 4,194,304`，`ServerOptions.maxBodyBytes` /
   `ClientOptions.maxBodyBytes` 可配置。
4. 用 64 位 `size_t` 检查 `20 + payloadLength` 是否可读；不够 → `kNeedMore`，保留头
   和已到的 body。上限已限制在 uint32，计算不会溢出到小长度。
5. 读取和消费 body，返回 `kFrame`。

服务端 `OnMessage` 循环调用 `next()`，所以一次 `read` 包含多帧（或多帧 + 尾部半帧）
会逐帧处理；协议错误关闭连接前记录 `LOG_WARN` 原因并累加
`ServerStats.protocolErrors`。

完整帧但信封损坏是**请求级错误**：服务端用该帧头 ID 回
`INVALID_ARGUMENT` 的结构化响应，然后继续解析后面的帧，不会卡死或崩溃。
同类帧头错误（坏 magic、坏版本、超限长度、非零 flags、零 ID 等）无法安全重新同步，
因此关闭连接。

## 6. 配置上限汇总

| 配置 | 默认 | 范围/说明 |
|---|---:|---|
| 帧头 | 20 字节 | 固定 |
| `maxBodyBytes` | 4 MiB | 客户端/服务端各自可配；服务端要求 >= 4096 |
| service / method 名 | 128 字节 | 非空、无 NUL |
| 错误消息 | 4096 字节 | 客户端解码时也检查 |
| 响应消息 | 超过 `maxBodyBytes` 时服务端改回 `RESOURCE_EXHAUSTED` | `MakeResponseFrame` |
| Stats values | 10000 个 | 空数组、超限、int64 求和溢出均 `INVALID_ARGUMENT` |
| 客户端 pending | 默认 1024 | 超过时本地 `RESOURCE_EXHAUSTED` |
| 单连接 in-flight | 默认 64 | 超过时远端 `RESOURCE_EXHAUSTED` |
| 发送缓冲高水位 | 默认 8 MiB | 队列压力之外的第二道业务背压 |
| 业务队列 | 默认 256 | `trySubmit` 从不阻塞 I/O 线程 |
| 心跳 | 默认关闭 | `heartbeatInterval=0`；开启时默认超时 2 s |

`docs/design.md` 解释这些限制与请求生命周期的关系；`tests/test_frame.cc` 和
`tests/rpc_integration_test.cc` 是协议/错误路径的直接测试。
