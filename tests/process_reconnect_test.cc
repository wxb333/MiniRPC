#include <gtest/gtest.h>

#include <arpa/inet.h>
#include <fcntl.h>
#include <netinet/in.h>
#include <poll.h>
#include <signal.h>
#include <sys/socket.h>
#include <sys/wait.h>
#include <unistd.h>

#include <algorithm>
#include <chrono>
#include <cstdint>
#include <cstring>
#include <future>
#include <memory>
#include <string>
#include <thread>
#include <vector>

#include "echo.pb.h"
#include "echo_service.h"
#include "minirpc/rpc_client.h"
#include "stats_service.h"

namespace {

using namespace std::chrono_literals;

std::uint16_t PickFreePort() {
  const int fd = ::socket(AF_INET, SOCK_STREAM, 0);
  if (fd < 0) return 0;
  sockaddr_in address;
  std::memset(&address, 0, sizeof(address));
  address.sin_family = AF_INET;
  address.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
  address.sin_port = htons(0);
  if (::bind(fd, reinterpret_cast<sockaddr*>(&address), sizeof(address)) != 0) {
    ::close(fd);
    return 0;
  }
  socklen_t length = sizeof(address);
  if (::getsockname(fd, reinterpret_cast<sockaddr*>(&address), &length) != 0) {
    ::close(fd);
    return 0;
  }
  const std::uint16_t port = ntohs(address.sin_port);
  ::close(fd);
  return port;
}

std::string SiblingBinary(const std::string& name) {
  char buffer[4096];
  const ssize_t length = ::readlink("/proc/self/exe", buffer, sizeof(buffer) - 1);
  if (length <= 0) return name;
  std::string path(buffer, static_cast<std::size_t>(length));
  const std::size_t slash = path.rfind('/');
  if (slash == std::string::npos) return name;
  return path.substr(0, slash + 1) + name;
}

// A test-owned server process with a non-blocking stdout+stderr pipe. It only
// ever signals the child that it forked itself.
class ChildServer {
 public:
  ChildServer(std::uint16_t port, std::string executable)
      : port_(port), executable_(std::move(executable)) {}
  ~ChildServer() { KillNow(); }

  ChildServer(const ChildServer&) = delete;
  ChildServer& operator=(const ChildServer&) = delete;

  bool Start(std::string* error) {
    // The reconnect test verifies the server actually saw the in-flight ID
    // before it kills the process, so request logging is required here.
    return StartWithExtra({"--log-requests"}, error);
  }

  bool StartWithExtra(std::vector<std::string> extra_args,
                      std::string* error) {
    int pipe_fds[2] = {-1, -1};
    if (::pipe2(pipe_fds, O_CLOEXEC) != 0) {
      if (error) *error = "pipe2 failed";
      return false;
    }
    const pid_t pid = ::fork();
    if (pid < 0) {
      ::close(pipe_fds[0]);
      ::close(pipe_fds[1]);
      if (error) *error = "fork failed";
      return false;
    }
    if (pid == 0) {
      ::close(pipe_fds[0]);
      if (::dup2(pipe_fds[1], STDOUT_FILENO) < 0 ||
          ::dup2(pipe_fds[1], STDERR_FILENO) < 0) {
        ::_exit(126);
      }
      if (pipe_fds[1] != STDOUT_FILENO && pipe_fds[1] != STDERR_FILENO) {
        ::close(pipe_fds[1]);
      }
      const std::string port_text = std::to_string(port_);
      std::vector<std::string> args = {executable_, "--port", port_text};
      for (auto& arg : extra_args) args.push_back(arg);
      std::vector<char*> argv;
      argv.reserve(args.size() + 1);
      for (auto& arg : args) argv.push_back(const_cast<char*>(arg.c_str()));
      argv.push_back(nullptr);
      ::execv(executable_.c_str(), argv.data());
      ::_exit(127);
    }
    ::close(pipe_fds[1]);
    pid_ = pid;
    read_fd_ = pipe_fds[0];
    const int flags = ::fcntl(read_fd_, F_GETFL, 0);
    ::fcntl(read_fd_, F_SETFL, flags | O_NONBLOCK);
    if (!WaitForOutput("READY ", 5000ms)) {
      if (error) *error = "server did not print READY: " + output_;
      KillNow();
      return false;
    }
    return true;
  }

  bool WaitForRequestId(std::uint64_t* id,
                        std::chrono::milliseconds timeout) {
    const auto deadline = std::chrono::steady_clock::now() + timeout;
    static const std::string token = "RPC_RX request_id=";
    for (;;) {
      const std::size_t position = output_.find(token, request_scan_pos_);
      if (position != std::string::npos) {
        const std::size_t digits_begin = position + token.size();
        std::size_t digits_end = digits_begin;
        while (digits_end < output_.size() &&
               output_[digits_end] >= '0' && output_[digits_end] <= '9') {
          ++digits_end;
        }
        if (digits_end > digits_begin && digits_end < output_.size() &&
            (output_[digits_end] < '0' || output_[digits_end] > '9')) {
          *id = std::stoull(output_.substr(digits_begin,
                                           digits_end - digits_begin));
          request_scan_pos_ = digits_end;
          return true;
        }
      }
      const auto now = std::chrono::steady_clock::now();
      if (now >= deadline) return false;
      const auto remaining = deadline - now;
      const auto wait = std::min(
          std::chrono::duration_cast<std::chrono::milliseconds>(remaining),
          20ms);
      Pump(wait);
      if (eof_ && output_.find(token, request_scan_pos_) == std::string::npos) {
        // There may still be bytes in output_ that do not contain a full ID;
        // the deadline loop above will return false once expired.
      }
    }
  }

  bool StopGracefully(std::chrono::milliseconds timeout) {
    if (pid_ <= 0) return true;
    ::kill(pid_, SIGTERM);
    int status = 0;
    const auto deadline = std::chrono::steady_clock::now() + timeout;
    for (;;) {
      const pid_t done = ::waitpid(pid_, &status, WNOHANG);
      if (done == pid_) {
        pid_ = -1;
        CloseReadFd();
        return WIFEXITED(status) && WEXITSTATUS(status) == 0;
      }
      if (std::chrono::steady_clock::now() >= deadline) break;
      std::this_thread::sleep_for(10ms);
    }
    KillNow();
    return false;
  }

  void KillNow() {
    if (pid_ > 0) {
      ::kill(pid_, SIGKILL);
      int status = 0;
      ::waitpid(pid_, &status, 0);
      pid_ = -1;
    }
    CloseReadFd();
  }

 private:
  bool WaitForOutput(const std::string& token,
                     std::chrono::milliseconds timeout) {
    const auto deadline = std::chrono::steady_clock::now() + timeout;
    for (;;) {
      if (output_.find(token) != std::string::npos) return true;
      if (eof_ || std::chrono::steady_clock::now() >= deadline) return false;
      Pump(20ms);
    }
  }

  void Pump(std::chrono::milliseconds wait) {
    if (read_fd_ < 0) return;
    pollfd descriptor;
    descriptor.fd = read_fd_;
    descriptor.events = POLLIN;
    descriptor.revents = 0;
    const int ready = ::poll(&descriptor, 1, static_cast<int>(wait.count()));
    if (ready <= 0) return;
    char buffer[4096];
    for (;;) {
      const ssize_t n = ::read(read_fd_, buffer, sizeof(buffer));
      if (n > 0) {
        output_.append(buffer, static_cast<std::size_t>(n));
      } else if (n == 0) {
        eof_ = true;
        CloseReadFd();
        break;
      } else {
        break;
      }
    }
  }

  void CloseReadFd() {
    if (read_fd_ >= 0) {
      ::close(read_fd_);
      read_fd_ = -1;
    }
  }

  std::uint16_t port_ = 0;
  std::string executable_;
  pid_t pid_ = -1;
  int read_fd_ = -1;
  bool eof_ = false;
  std::string output_;
  std::size_t request_scan_pos_ = 0;
};

template <typename Predicate>
bool WaitUntil(Predicate predicate, std::chrono::milliseconds timeout) {
  const auto deadline = std::chrono::steady_clock::now() + timeout;
  while (std::chrono::steady_clock::now() < deadline) {
    if (predicate()) return true;
    std::this_thread::sleep_for(1ms);
  }
  return predicate();
}

TEST(ProcessReconnectTest, InFlightFailsThenSameClientReconnectsWithoutReplay) {
  const std::uint16_t port = PickFreePort();
  ASSERT_NE(port, 0);
  const std::string executable = SiblingBinary("minirpc_echo_server");
  ASSERT_EQ(::access(executable.c_str(), X_OK), 0) << executable;

  ChildServer first(port, executable);
  std::string error;
  ASSERT_TRUE(first.Start(&error)) << error;

  minirpc::RpcClientOptions client_options;
  client_options.channel.autoReconnect = true;
  minirpc::RpcClient client(client_options);
  client.addService("minirpc.EchoService",
                    {minirpc::Instance{"process-echo", "127.0.0.1", port, 1}});
  ASSERT_TRUE(client.connectAll(3000ms));
  minirpc_examples::EchoStub stub(client);

  minirpc::EchoRequest slow;
  slow.set_message("old-inflight");
  slow.set_delay_ms(3000);
  minirpc::CallOptions slow_options;
  slow_options.timeout = 6000ms;
  auto old_future = stub.EchoAsync(slow, slow_options);

  std::uint64_t old_request_id = 0;
  ASSERT_TRUE(first.WaitForRequestId(&old_request_id, 3000ms));
  ASSERT_GT(old_request_id, 0u);

  // Abruptly kill the server with the request still running. The client must
  // complete the old future with a local disconnect, not replay it.
  first.KillNow();
  ASSERT_EQ(old_future.wait_for(2500ms), std::future_status::ready);
  const minirpc::RpcResult<minirpc::EchoReply> old_result = old_future.get();
  ASSERT_FALSE(old_result.ok());
  EXPECT_EQ(old_result.error().code, minirpc::RPC_DISCONNECTED);
  EXPECT_FALSE(old_result.error().remote);
  EXPECT_EQ(old_result.error().message, "connection lost");
  EXPECT_EQ(old_result.info().requestId, old_request_id);
  EXPECT_TRUE(WaitUntil([&client] {
    return client.stats().disconnects >= 1 && !client.stats().connected;
  }, 2000ms));
  const std::uint64_t old_generation = old_result.info().connectionGeneration;

  ChildServer second(port, executable);
  ASSERT_TRUE(second.Start(&error)) << error;
  // Reuse the same RpcClient/RpcChannel instance and wait for its built-in
  // bounded-backoff reconnect. There is no new RpcClient construction here.
  ASSERT_TRUE(client.connectAll(8000ms));
  const minirpc::ClientStats after_reconnect = client.stats();
  EXPECT_GE(after_reconnect.connectionsEstablished, 2u);
  EXPECT_GE(after_reconnect.reconnects, 1u);
  EXPECT_GT(after_reconnect.connectionGeneration, old_generation);
  EXPECT_TRUE(after_reconnect.connected);

  auto fresh_future =
      stub.EchoAsync([] {
        minirpc::EchoRequest request;
        request.set_message("after-reconnect");
        return request;
      }(), minirpc::CallOptions{});
  ASSERT_EQ(fresh_future.wait_for(3000ms), std::future_status::ready);
  const minirpc::RpcResult<minirpc::EchoReply> fresh_result = fresh_future.get();
  ASSERT_TRUE(fresh_result.ok()) << fresh_result.error().message;
  EXPECT_EQ(fresh_result.value().message(), "after-reconnect");
  EXPECT_GT(fresh_result.info().connectionGeneration, old_generation);
  EXPECT_GT(fresh_result.info().requestId, old_request_id);

  std::uint64_t observed_request_id = 0;
  ASSERT_TRUE(second.WaitForRequestId(&observed_request_id, 3000ms));
  EXPECT_EQ(observed_request_id, fresh_result.info().requestId);
  EXPECT_NE(observed_request_id, old_request_id);
  std::uint64_t unexpected_request_id = 0;
  EXPECT_FALSE(second.WaitForRequestId(&unexpected_request_id, 300ms));

  client.close();
  EXPECT_TRUE(second.StopGracefully(4000ms));
}

TEST(ProcessClusterTest, RoundRobinAndSmoothWeightedAcrossRealStatsServers) {
  const std::string executable = SiblingBinary("minirpc_stats_server");
  ASSERT_EQ(::access(executable.c_str(), X_OK), 0) << executable;
  std::uint16_t ports[3] = {0, 0, 0};
  for (;;) {
    ports[0] = PickFreePort();
    ports[1] = PickFreePort();
    ports[2] = PickFreePort();
    if (ports[0] && ports[1] && ports[2] && ports[0] != ports[1] &&
        ports[0] != ports[2] && ports[1] != ports[2]) {
      break;
    }
  }
  const char* ids[] = {"stats-a", "stats-b", "stats-c"};
  std::vector<std::unique_ptr<ChildServer>> servers;
  std::string error;
  for (int i = 0; i < 3; ++i) {
    servers.emplace_back(new ChildServer(ports[i], executable));
    ASSERT_TRUE(servers.back()->StartWithExtra(
        {"--instance-id", ids[i], "--workers", "2", "--queue", "32",
         "--log-requests"}, &error)) << error;
  }

  minirpc::SummaryRequest request;
  request.add_values(2);
  request.add_values(4);
  request.add_values(6);
  request.add_values(8);
  minirpc::CallOptions timeout;
  timeout.timeout = 1500ms;

  minirpc::RpcClient round_robin_client;
  std::vector<minirpc::Instance> instances;
  for (int i = 0; i < 3; ++i) {
    instances.push_back(
        minirpc::Instance{ids[i], "127.0.0.1", ports[i], 1});
  }
  round_robin_client.addService("minirpc.StatsService", instances);
  ASSERT_TRUE(round_robin_client.connectAll(3000ms));
  minirpc_examples::StatsStub stub(round_robin_client);
  std::vector<std::string> round_robin_ids;
  for (int i = 0; i < 6; ++i) {
    auto result = stub.SummaryAsync(request, timeout).get();
    ASSERT_TRUE(result.ok()) << result.error().message;
    EXPECT_EQ(result.value().sum(), 20);
    EXPECT_EQ(result.value().mean(), 5.0);
    round_robin_ids.push_back(result.value().instance_id());
  }
  EXPECT_EQ(round_robin_ids,
            (std::vector<std::string>{"stats-a", "stats-b", "stats-c",
                                      "stats-a", "stats-b", "stats-c"}));
  EXPECT_EQ(round_robin_client.channelSnapshots().size(), 3u);
  EXPECT_EQ(round_robin_client.stats().connectionsEstablished, 3u);
  round_robin_client.close();

  // A second client deliberately uses 5:1:1 weights. The real StatsService
  // replies must follow the complete smooth-WRR cycle twice.
  minirpc::RpcClientOptions weighted_options;
  weighted_options.loadBalance =
      minirpc::LoadBalancePolicy::kSmoothWeightedRoundRobin;
  minirpc::RpcClient weighted_client(weighted_options);
  weighted_client.addService(
      "minirpc.StatsService",
      {minirpc::Instance{"stats-a", "127.0.0.1", ports[0], 5},
       minirpc::Instance{"stats-b", "127.0.0.1", ports[1], 1},
       minirpc::Instance{"stats-c", "127.0.0.1", ports[2], 1}});
  ASSERT_TRUE(weighted_client.connectAll(3000ms));
  minirpc_examples::StatsStub weighted_stub(weighted_client);
  std::vector<std::string> weighted_ids;
  for (int i = 0; i < 14; ++i) {
    auto result = weighted_stub.SummaryAsync(request, timeout).get();
    ASSERT_TRUE(result.ok()) << result.error().message;
    weighted_ids.push_back(result.value().instance_id());
  }
  const std::vector<std::string> expected_cycle = {
      "stats-a", "stats-a", "stats-b", "stats-a", "stats-c", "stats-a",
      "stats-a"};
  std::vector<std::string> expected;
  expected.insert(expected.end(), expected_cycle.begin(), expected_cycle.end());
  expected.insert(expected.end(), expected_cycle.begin(), expected_cycle.end());
  EXPECT_EQ(weighted_ids, expected);
  weighted_client.close();

  for (auto it = servers.rbegin(); it != servers.rend(); ++it) {
    EXPECT_TRUE((*it)->StopGracefully(3000ms));
  }
}

}  // namespace
