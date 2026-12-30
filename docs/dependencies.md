# 依赖与构建

项目使用 C++17，在 Linux x86-64 上构建。已验证的编译环境为 Ubuntu 20.04、GCC 9.4 和 CMake 3.16.3。

| 依赖 | 版本 | 用途 | 许可证 |
| --- | --- | --- | --- |
| [Muduo](https://github.com/chenshuo/muduo/tree/v1.0.9) | v1.0.9 | TCP、事件循环、缓冲区与定时器 | [BSD](licenses/muduo.LICENSE.txt) |
| [Protobuf](https://github.com/protocolbuffers/protobuf/tree/v3.21.12) | 3.21.12 | 消息生成、序列化与解析 | [BSD](licenses/protobuf.LICENSE.txt) |
| [GoogleTest](https://github.com/google/googletest/tree/release-1.12.1) | 1.12.1 | 单元测试与集成测试 | [BSD](licenses/googletest.LICENSE.txt) |
| [Boost](https://archives.boost.io/release/1.65.1/source/) | 1.65.1 | Muduo 需要的头文件 | [BSL-1.0](licenses/boost.LICENSE.txt) |

## 首次构建

在项目根目录执行以下命令。首次编译 Protobuf 较耗内存，可降低并行度。

```bash
export MINIRPC_JOBS=4
bash scripts/bootstrap_deps.sh
bash scripts/build.sh
```

[bootstrap_deps.sh](../scripts/bootstrap_deps.sh) 按标签拉取前三个依赖并检查提交 ID。[fetch_boost.py](../scripts/fetch_boost.py) 校验 Boost 归档大小及 SHA-256。依赖源码、头文件和安装结果分别位于 `.deps/src`、`.deps/boost` 和 `.deps/install`。依赖就绪后，修改 MiniRPC 源码只需重跑构建脚本。

[patch_muduo.py](../scripts/patch_muduo.py) 在构建依赖时启用 `MUDUO_STD_STRING` 以统一字符串 ABI，为向量读写补充 `sys/uio.h`，并调整旧版 Muduo 的警告处理。该版本依赖旧版 Boost 接口，建议使用锁定的头文件。

## 使用已有依赖

如已有兼容版本，可直接指定安装前缀和包含 `boost/` 的目录。安装前缀需包含 Muduo 静态库、Protobuf 与 GoogleTest 的 CMake 配置以及 protoc。

```bash
cmake -S . -B build -DCMAKE_BUILD_TYPE=Release \
  -DMINIRPC_DEPS_PREFIX="$PWD/.deps/install" \
  -DMINIRPC_BOOST_INCLUDE_DIR="$PWD/.deps/boost"
cmake --build build -j 4
bash scripts/test.sh
```

默认构建测试、示例和压测客户端。可以通过 `MINIRPC_BUILD_TESTS`、`MINIRPC_BUILD_EXAMPLES` 和 `MINIRPC_BUILD_BENCH` 分别控制，在调用 `scripts/build.sh` 前将对应环境变量设为 `OFF` 即可关闭。
