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
#include <iomanip>
#include <iostream>
#include <memory>
#include <sstream>
#include <string>
#include <thread>
#include <utility>
#include <vector>

#include "echo.pb.h"
#include "echo_service.h"
#include "minirpc/rpc_client.h"
#include "muduo/base/Logging.h"

namespace {

using Clock = std::chrono::steady_clock;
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

std::string EchoServerPath() {
  char buffer[4096];
  const ssize_t length = ::readlink("/proc/self/exe", buffer, sizeof(buffer) - 1);
  if (length <= 0) return "minirpc_echo_server";
  std::string path(buffer, static_cast<std::size_t>(length));
  const std::size_t slash = path.rfind('/');
  if (slash == std::string::npos) return "minirpc_echo_server";
  return path.substr(0, slash + 1) + "minirpc_echo_server";
}

template <typename Predicate>
bool WaitUntil(Predicate predicate, std::chrono::milliseconds timeout) {
  const auto deadline = Clock::now() + timeout;
  while (Clock::now() < deadline) {
    if (predicate()) return true;
    std::this_thread::sleep_for(1ms);
  }
  return predicate();
}

class ChildServer {
 public:
  ChildServer(std::uint16_t port, std::string executable, std::string label)
      : port_(port), executable_(std::move(executable)), label_(std::move(label)) {}
  ~ChildServer() { KillNow(); }

  ChildServer(const ChildServer&) = delete;
  ChildServer& operator=(const ChildServer&) = delete;

  bool Start(std::vector<std::string> extra_args, std::string* error) {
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
      ::dup2(pipe_fds[1], STDOUT_FILENO);
      ::dup2(pipe_fds[1], STDERR_FILENO);
      if (pipe_fds[1] != STDOUT_FILENO && pipe_fds[1] != STDERR_FILENO) {
        ::close(pipe_fds[1]);
      }
      std::vector<std::string> args;
      args.push_back(executable_);
      args.push_back("--port");
      args.push_back(std::to_string(port_));
      for (const auto& arg : extra_args) args.push_back(arg);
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

  bool WaitForOutput(const std::string& token,
                     std::chrono::milliseconds timeout) {
    const auto deadline = Clock::now() + timeout;
    for (;;) {
      if (output_.find(token) != std::string::npos) return true;
      if (eof_ || Clock::now() >= deadline) return false;
      Pump(20ms);
    }
  }

  bool WaitForOutput(const std::string& token, int timeout_ms) {
    return WaitForOutput(token, std::chrono::milliseconds(timeout_ms));
  }

  bool WaitForRequestId(std::uint64_t* id, std::chrono::milliseconds timeout) {
    const auto deadline = Clock::now() + timeout;
    static const std::string token = "RPC_RX request_id=";
    for (;;) {
      const std::size_t position = output_.find(token, request_scan_pos_);
      if (position != std::string::npos) {
        const std::size_t begin = position + token.size();
        std::size_t end = begin;
        while (end < output_.size() && output_[end] >= '0' && output_[end] <= '9') {
          ++end;
        }
        if (end > begin && end < output_.size() &&
            (output_[end] < '0' || output_[end] > '9')) {
          *id = std::stoull(output_.substr(begin, end - begin));
          request_scan_pos_ = end;
          return true;
        }
      }
      if (Clock::now() >= deadline) return false;
      Pump(20ms);
    }
  }

  bool WaitForRequestId(std::uint64_t* id, int timeout_ms) {
    return WaitForRequestId(id, std::chrono::milliseconds(timeout_ms));
  }

  void FlushOutput() {
    const std::size_t newline = output_.find_last_of('\n');
    if (newline == std::string::npos || newline < flushed_) return;
    std::string chunk = output_.substr(flushed_, newline - flushed_ + 1);
    flushed_ = newline + 1;
    std::istringstream lines(chunk);
    std::string line;
    while (std::getline(lines, line)) {
      if (!line.empty()) std::cout << "[" << label_ << "] " << line << "\n";
    }
  }

  bool StopGracefully(std::chrono::milliseconds timeout) {
    if (pid_ <= 0) return true;
    ::kill(pid_, SIGTERM);
    int status = 0;
    const auto deadline = Clock::now() + timeout;
    for (;;) {
      const pid_t done = ::waitpid(pid_, &status, WNOHANG);
      if (done == pid_) {
        pid_ = -1;
        Pump(0ms);
        CloseReadFd();
        return WIFEXITED(status) && WEXITSTATUS(status) == 0;
      }
      if (Clock::now() >= deadline) break;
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
  std::string label_;
  pid_t pid_ = -1;
  int read_fd_ = -1;
  bool eof_ = false;
  std::string output_;
  std::size_t flushed_ = 0;
  std::size_t request_scan_pos_ = 0;
};

std::unique_ptr<minirpc::RpcClient> MakeClient(std::uint16_t port,
                                               const std::string& instance_id) {
  minirpc::RpcClientOptions options;
  options.channel.heartbeatInterval = std::chrono::milliseconds(0);
  std::unique_ptr<minirpc::RpcClient> client(new minirpc::RpcClient(options));
  client->addService("minirpc.EchoService",
                     {minirpc::Instance{instance_id, "127.0.0.1", port, 1}});
  return client;
}

minirpc::EchoRequest MessageRequest(const std::string& message,
                                    std::uint32_t delay_ms = 0) {
  minirpc::EchoRequest request;
  request.set_message(message);
  request.set_delay_ms(delay_ms);
  return request;
}

minirpc::CallOptions Timeout(std::int64_t milliseconds) {
  minirpc::CallOptions options;
  options.timeout = std::chrono::milliseconds(milliseconds);
  return options;
}

void PrintEchoResult(const std::string& tag, const std::string& label,
                     const minirpc::RpcResult<minirpc::EchoReply>& result,
                     const std::string& instance) {
  const minirpc::RpcCallInfo& info = result.info();
  std::cout << tag << " label=" << label
            << " status=" << minirpc::RpcCodeName(result.error().code)
            << " request_id=" << info.requestId
            << " generation=" << info.connectionGeneration
            << " instance=" << instance
            << " endpoint=" << info.targetEndpoint
            << " elapsed_ms=" << std::fixed << std::setprecision(3)
            << static_cast<double>(info.elapsed.count()) / 1000.0;
  if (result.ok()) {
    std::cout << " reply=" << result.value().message();
  } else {
    std::cout << " origin=" << (result.error().remote ? "remote" : "local")
              << " message=" << result.error().message;
  }
  std::cout << "\n";
}

void PrintClientCounts(const std::string& label,
                       const minirpc::ClientStats& stats) {
  std::cout << "COUNTS label=" << label
            << " sent=" << stats.requestsSent
            << " matched=" << stats.responsesMatched
            << " pending=" << stats.pending
            << " generation=" << stats.connectionGeneration
            << " timeouts=" << stats.timeouts
            << " late_responses=" << stats.lateResponses
            << " established=" << stats.connectionsEstablished
            << " reconnects=" << stats.reconnects
            << " heartbeats=" << stats.heartbeatsSent
            << " pongs=" << stats.pongsReceived << "\n";
}

int Fail(const std::string& step, const std::string& reason) {
  std::cerr << "DEMO_FAILED step=" << step << " reason=" << reason << "\n";
  return 1;
}

}  // namespace

int main(int argc, char**) {
  // The demo writes its own structured stdout lines; child server processes
  // still keep WARN so their protocol violations remain visible. Suppress the
  // client-side expected reconnect WARN/ERROR lines to avoid interleaving.
  muduo::Logger::setLogLevel(muduo::Logger::FATAL);
  if (argc > 1) {
    std::cout << "Usage: minirpc_demo\n"
                 "Runs a self-contained loopback three-minute demo with real\n"
                 "EchoService child processes and real TCP connections.\n";
    return 0;
  }
  using Future = std::future<minirpc::RpcResult<minirpc::EchoReply>>;
  const std::string executable = EchoServerPath();
  if (::access(executable.c_str(), X_OK) != 0) {
    return Fail("startup", "minirpc_echo_server is not next to minirpc_demo: " +
                               executable);
  }
  const std::uint16_t port_a = PickFreePort();
  const std::uint16_t port_b = PickFreePort();
  const std::uint16_t port_c = PickFreePort();
  if (!port_a || !port_b || !port_c || port_a == port_b || port_a == port_c ||
      port_b == port_c) {
    return Fail("startup", "could not allocate three distinct loopback ports");
  }

  std::string error;
  ChildServer server_a(port_a, executable, "server-A");
  if (!server_a.Start({"--workers", "4", "--queue", "64", "--max-inflight",
                       "64", "--drain-ms", "1000", "--log-requests", "1",
                       "--instance-id", "demo-echo"},
                      &error)) {
    return Fail("startup", error);
  }
  auto client_a = MakeClient(port_a, "demo-echo");
  if (!client_a->connectAll(3000ms)) {
    return Fail("startup", "client-A could not connect");
  }
  minirpc_examples::EchoStub stub_a(*client_a);
  std::cout << "STEP normal_call\n";

  {
    auto result =
        stub_a.EchoAsync(MessageRequest("hello MiniRPC"), Timeout(1500)).get();
    PrintEchoResult("NORMAL", "hello", result, "demo-echo");
    server_a.FlushOutput();
    if (!result.ok() || result.value().message() != "hello MiniRPC" ||
        result.value().instance_id() != "demo-echo") {
      return Fail("normal_call", "unexpected reply");
    }
    PrintClientCounts("after-normal", client_a->stats());
  }

  std::cout << "STEP out_of_order\n";
  {
    const char* labels[] = {"A", "B", "C"};
    const std::uint32_t delays[] = {500, 50, 220};
    std::vector<Future> futures;
    for (int i = 0; i < 3; ++i) {
      futures.push_back(stub_a.EchoAsync(
          MessageRequest(labels[i], delays[i]), Timeout(4000)));
    }
    std::vector<bool> done(3, false);
    std::vector<std::string> arrival;
    const auto deadline = Clock::now() + 5000ms;
    while (arrival.size() < 3) {
      for (std::size_t i = 0; i < futures.size(); ++i) {
        if (done[i] || futures[i].wait_for(0ms) != std::future_status::ready) {
          continue;
        }
        done[i] = true;
        const minirpc::RpcResult<minirpc::EchoReply> result = futures[i].get();
        PrintEchoResult("OUT_OF_ORDER", labels[i], result, "demo-echo");
        if (!result.ok() || result.value().message() != labels[i]) {
          return Fail("out_of_order", std::string("wrong future value for ") +
                                          labels[i]);
        }
        arrival.push_back(labels[i]);
      }
      if (arrival.size() == 3) break;
      if (Clock::now() >= deadline) {
        return Fail("out_of_order", "calls did not complete in time");
      }
      std::this_thread::sleep_for(1ms);
    }
    server_a.FlushOutput();
    if (arrival != std::vector<std::string>({"B", "C", "A"})) {
      return Fail("out_of_order",
                  "actual completion order was not B,C,A");
    }
    std::cout << "ORDER actual=B,C,A all_futures_have_their_own_value=true\n";
    PrintClientCounts("after-out-of-order", client_a->stats());
  }

  std::cout << "STEP timeout_then_late_response\n";
  {
    const std::uint64_t late_before = client_a->stats().lateResponses;
    auto timed_out =
        stub_a.EchoAsync(MessageRequest("timeout-late", 350), Timeout(60)).get();
    PrintEchoResult("TIMEOUT", "timeout-late", timed_out, "demo-echo");
    server_a.FlushOutput();
    if (timed_out.ok() ||
        timed_out.error().code != minirpc::RPC_DEADLINE_EXCEEDED ||
        timed_out.error().remote) {
      return Fail("timeout", "expected a local DEADLINE_EXCEEDED");
    }
    if (!WaitUntil([&client_a, late_before] {
          return client_a->stats().lateResponses > late_before;
        }, 2500ms)) {
      return Fail("timeout", "the late response was not observed/ignored");
    }
    std::cout << "LATE_RESPONSE ignored=true late_responses="
              << client_a->stats().lateResponses
              << " pending=" << client_a->stats().pending << "\n";
    auto after_late =
        stub_a.EchoAsync(MessageRequest("after-late"), Timeout(1500)).get();
    PrintEchoResult("AFTER_LATE", "after-late", after_late, "demo-echo");
    server_a.FlushOutput();
    if (!after_late.ok() || after_late.value().message() != "after-late") {
      return Fail("timeout", "follow-up call after late response failed");
    }
    PrintClientCounts("after-timeout", client_a->stats());
  }

  std::cout << "STEP overload_then_recovery\n";
  {
    ChildServer server_b(port_b, executable, "server-B");
    if (!server_b.Start({"--workers", "1", "--queue", "1", "--max-inflight",
                         "8", "--drain-ms", "1000", "--log-requests", "1",
                         "--instance-id", "demo-overload"},
                        &error)) {
      return Fail("overload", error);
    }
    auto client_b = MakeClient(port_b, "demo-overload");
    if (!client_b->connectAll(3000ms)) {
      return Fail("overload", "client-B could not connect");
    }
    minirpc_examples::EchoStub stub_b(*client_b);
    auto slow_future = stub_b.EchoAsync(MessageRequest("overload-slow", 800),
                                        Timeout(4000));
    std::uint64_t slow_id = 0;
    if (!server_b.WaitForRequestId(&slow_id, 2000) ||
        !server_b.WaitForOutput("RPC_START request_id=" + std::to_string(slow_id),
                                2000)) {
      return Fail("overload", "the slow request did not start on the worker");
    }
    auto queued_future = stub_b.EchoAsync(
        MessageRequest("overload-queued", 50), Timeout(4000));
    std::uint64_t queued_id = 0;
    if (!server_b.WaitForRequestId(&queued_id, 2000) ||
        !server_b.WaitForOutput(
            "RPC_ACCEPTED request_id=" + std::to_string(queued_id), 2000)) {
      return Fail("overload", "the queued request was not accepted");
    }
    const auto third = stub_b.EchoAsync(MessageRequest("overload-third"),
                                         Timeout(1000)).get();
    PrintEchoResult("OVERLOAD", "overload-third", third, "demo-overload");
    server_b.FlushOutput();
    if (third.ok() ||
        third.error().code != minirpc::RPC_RESOURCE_EXHAUSTED ||
        !third.error().remote) {
      return Fail("overload", "third request was not rejected as remote overload");
    }
    if (slow_future.wait_for(4000ms) != std::future_status::ready ||
        queued_future.wait_for(4000ms) != std::future_status::ready) {
      return Fail("overload", "accepted work did not finish after release");
    }
    const auto slow = slow_future.get();
    const auto queued = queued_future.get();
    PrintEchoResult("RECOVERED", "overload-slow", slow, "demo-overload");
    PrintEchoResult("RECOVERED", "overload-queued", queued, "demo-overload");
    if (!slow.ok() || !queued.ok()) {
      return Fail("overload", "accepted work failed after overload");
    }
    const auto again = stub_b.EchoAsync(MessageRequest("after-overload"),
                                         Timeout(2000)).get();
    PrintEchoResult("AFTER_OVERLOAD", "after-overload", again, "demo-overload");
    server_b.FlushOutput();
    if (!again.ok()) return Fail("overload", "service did not recover");
    PrintClientCounts("after-overload", client_b->stats());
    client_b->close();
    if (!server_b.StopGracefully(3000ms)) {
      return Fail("overload", "server-B did not stop gracefully");
    }
    server_b.FlushOutput();
  }

  std::cout << "STEP disconnect_then_reconnect\n";
  {
    ChildServer server_c(port_c, executable, "server-C");
    if (!server_c.Start({"--workers", "4", "--queue", "64", "--max-inflight",
                         "64", "--drain-ms", "1000", "--log-requests", "1",
                         "--instance-id", "demo-reconnect"},
                        &error)) {
      return Fail("reconnect", error);
    }
    auto client_c = MakeClient(port_c, "demo-reconnect");
    if (!client_c->connectAll(3000ms)) {
      return Fail("reconnect", "client-C could not connect");
    }
    minirpc_examples::EchoStub stub_c(*client_c);
    auto old_future = stub_c.EchoAsync(
        MessageRequest("inflight-before-kill", 4000), Timeout(6000));
    std::uint64_t old_id = 0;
    if (!server_c.WaitForRequestId(&old_id, 2000) ||
        !server_c.WaitForOutput("RPC_START request_id=" + std::to_string(old_id),
                                2000)) {
      return Fail("reconnect", "in-flight request did not reach the server");
    }
    server_c.FlushOutput();
    server_c.KillNow();
    if (old_future.wait_for(2500ms) != std::future_status::ready) {
      return Fail("reconnect", "old future did not finish after server kill");
    }
    const auto old_result = old_future.get();
    PrintEchoResult("DISCONNECT", "inflight-before-kill", old_result,
                    "demo-reconnect");
    if (old_result.ok() ||
        old_result.error().code != minirpc::RPC_DISCONNECTED ||
        old_result.error().remote) {
      return Fail("reconnect", "old in-flight call did not fail locally");
    }
    if (!WaitUntil([&client_c] {
          return client_c->stats().disconnects >= 1 &&
                 !client_c->stats().connected;
        }, 2000ms)) {
      return Fail("reconnect", "client did not observe the disconnect");
    }
    PrintClientCounts("disconnected", client_c->stats());

    ChildServer server_c2(port_c, executable, "server-C-restarted");
    if (!server_c2.Start({"--workers", "4", "--queue", "64", "--max-inflight",
                          "64", "--drain-ms", "1000", "--log-requests", "1",
                          "--instance-id", "demo-reconnect"},
                         &error)) {
      return Fail("reconnect", error);
    }
    if (!client_c->connectAll(8000ms)) {
      return Fail("reconnect", "same client did not reconnect");
    }
    std::cout << "RECONNECTED established="
              << client_c->stats().connectionsEstablished
              << " reconnects=" << client_c->stats().reconnects
              << " generation=" << client_c->stats().connectionGeneration
              << " old_request_id=" << old_id << "\n";
    const auto fresh = stub_c.EchoAsync(MessageRequest("after-reconnect"),
                                         Timeout(2000)).get();
    PrintEchoResult("AFTER_RECONNECT", "after-reconnect", fresh,
                    "demo-reconnect");
    server_c2.FlushOutput();
    if (!fresh.ok()) return Fail("reconnect", "new call failed after reconnect");
    std::uint64_t new_id = 0;
    if (!server_c2.WaitForRequestId(&new_id, 2000)) {
      return Fail("reconnect", "restarted server did not observe the new call");
    }
    std::cout << "REPLAY_CHECK old_request_id=" << old_id
              << " new_request_id=" << new_id
              << " old_future_ok=" << old_result.ok()
              << " new_id_greater=" << (new_id > old_id) << "\n";
    if (new_id != fresh.info().requestId || new_id <= old_id) {
      return Fail("reconnect", "old request was replayed or id ordering broke");
    }
    std::uint64_t unexpected_id = 0;
    if (server_c2.WaitForRequestId(&unexpected_id, 300ms)) {
      return Fail("reconnect", "unexpected replayed request id=" +
                                   std::to_string(unexpected_id));
    }
    PrintClientCounts("after-reconnect", client_c->stats());
    client_c->close();
    if (!server_c2.StopGracefully(3000ms)) {
      return Fail("reconnect", "restarted server did not stop cleanly");
    }
    server_c2.FlushOutput();
  }

  client_a->close();
  if (!server_a.StopGracefully(3000ms)) {
    return Fail("cleanup", "server-A did not stop cleanly");
  }
  server_a.FlushOutput();
  std::cout << "DEMO_OK all_steps_passed=true\n";
  return 0;
}
