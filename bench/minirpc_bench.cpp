#include <algorithm>
#include <atomic>
#include <chrono>
#include <cmath>
#include <condition_variable>
#include <cstdint>
#include <exception>
#include <fstream>
#include <future>
#include <iomanip>
#include <iostream>
#include <map>
#include <memory>
#include <mutex>
#include <sstream>
#include <string>
#include <thread>
#include <vector>

#include "cli_common.h"
#include "echo_service.h"
#include "minirpc/rpc_client.h"

namespace {

using Clock = std::chrono::steady_clock;
using namespace std::chrono_literals;

struct BenchResult {
  std::uint64_t target_requests = 0;
  std::uint64_t success = 0;
  std::uint64_t failures = 0;
  std::uint64_t timeouts = 0;
  std::vector<double> success_latencies_ms;
  double measure_seconds = 0.0;
};

std::string JsonEscape(const std::string& value) {
  std::string out;
  for (char c : value) {
    switch (c) {
      case '\\': out += "\\\\"; break;
      case '"': out += "\\\""; break;
      case '\n': out += "\\n"; break;
      case '\r': out += "\\r"; break;
      case '\t': out += "\\t"; break;
      default: out.push_back(c);
    }
  }
  return out;
}

double Percentile(const std::vector<double>& sorted, double percentile) {
  if (sorted.empty()) return 0.0;
  const std::size_t rank = static_cast<std::size_t>(
      std::ceil(percentile * static_cast<double>(sorted.size())));
  const std::size_t index =
      rank == 0 ? 0 : std::min(rank - 1, sorted.size() - 1);
  return sorted[index];
}

double Average(const std::vector<double>& values) {
  if (values.empty()) return 0.0;
  double sum = 0.0;
  for (double value : values) sum += value;
  return sum / static_cast<double>(values.size());
}

double DurationMs(Clock::time_point start, Clock::time_point end) {
  return std::chrono::duration<double, std::milli>(end - start).count();
}

}  // namespace

int main(int argc, char** argv) {
  try {
    std::map<std::string, std::string> flags;
    if (!minirpc_examples::ParseFlags(argc, argv, &flags)) return 2;
    minirpc_examples::UseQuietDefaultLogLevel();
    const std::string host =
        minirpc_examples::FlagString(flags, "host", "127.0.0.1");
    const std::uint16_t port = minirpc_examples::PortFlag(flags, 50051);
    const std::uint64_t connections =
        minirpc_examples::FlagUnsigned(flags, "connections", 1);
    const std::uint64_t concurrency =
        minirpc_examples::FlagUnsigned(flags, "concurrency", 8);
    const std::uint64_t requests =
        minirpc_examples::FlagUnsigned(flags, "requests", 5000);
    const std::uint64_t duration_ms =
        minirpc_examples::FlagUnsigned(flags, "duration-ms", 0);
    const std::uint64_t message_bytes =
        minirpc_examples::FlagUnsigned(flags, "message-bytes", 64);
    const std::uint64_t timeout_ms =
        minirpc_examples::FlagUnsigned(flags, "timeout-ms", 2000);
    const std::uint64_t warmup =
        minirpc_examples::FlagUnsigned(flags, "warmup", 20);
    const std::uint64_t server_workers =
        minirpc_examples::FlagUnsigned(flags, "server-workers", 4);
    const std::uint64_t max_inflight =
        minirpc_examples::FlagUnsigned(flags, "client-max-pending", 2048);
    const std::uint64_t wait_ms =
        minirpc_examples::FlagUnsigned(flags, "connect-timeout-ms", 5000);
    const std::string json_out =
        minirpc_examples::FlagString(flags, "json-out", "");

    if (connections == 0 || concurrency == 0) {
      std::cerr << "--connections and --concurrency must be >= 1\n";
      return 2;
    }
    if (duration_ms == 0 && requests == 0) {
      std::cerr << "--requests must be >= 1 or pass a positive --duration-ms\n";
      return 2;
    }
    if (timeout_ms == 0) {
      std::cerr << "--timeout-ms must be >= 1 for a bounded benchmark\n";
      return 2;
    }

    minirpc::RpcClientOptions options;
    options.channel.maxPendingRequests = static_cast<std::size_t>(max_inflight);
    options.channel.heartbeatInterval = std::chrono::milliseconds(0);
    std::vector<std::unique_ptr<minirpc::RpcClient>> clients;
    clients.reserve(static_cast<std::size_t>(connections));
    for (std::uint64_t i = 0; i < connections; ++i) {
      clients.emplace_back(new minirpc::RpcClient(options));
      clients.back()->addService(
          "minirpc.EchoService",
          {minirpc::Instance{"bench-echo-" + std::to_string(i), host, port, 1}});
    }
    for (auto& client : clients) {
      if (!client->connectAll(std::chrono::milliseconds(wait_ms))) {
        std::cerr << "CONNECT_FAILED host=" << host << " port=" << port << "\n";
        return 2;
      }
    }

    const std::string message(static_cast<std::size_t>(message_bytes), 'x');
    minirpc::CallOptions call_options;
    call_options.timeout = std::chrono::milliseconds(timeout_ms);
    minirpc::EchoRequest warmup_request;
    warmup_request.set_message(message);
    int warmup_ok = 0;
    for (std::uint64_t i = 0; i < warmup; ++i) {
      auto result =
          clients[0]
              ->CallAsync<minirpc::EchoRequest, minirpc::EchoReply>(
                  "minirpc.EchoService", "Echo", warmup_request, call_options)
              .get();
      if (!result.ok()) {
        std::cerr << "WARMUP_FAILED status="
                  << minirpc::RpcCodeName(result.error().code)
                  << " message=" << result.error().message << "\n";
        return 2;
      }
      ++warmup_ok;
    }

    std::mutex start_mutex;
    std::condition_variable start_cv;
    bool started = false;
    std::atomic<std::uint64_t> ready{0};
    const std::size_t thread_count = static_cast<std::size_t>(concurrency);
    std::vector<std::vector<double>> thread_latencies(thread_count);
    std::vector<std::uint64_t> thread_success(thread_count, 0);
    std::vector<std::uint64_t> thread_failures(thread_count, 0);
    std::vector<std::uint64_t> thread_timeouts(thread_count, 0);
    Clock::time_point duration_deadline{};

    std::vector<std::thread> workers;
    workers.reserve(thread_count);
    for (std::size_t worker = 0; worker < thread_count; ++worker) {
      workers.emplace_back([&, worker] {
        const std::uint64_t base_requests =
            duration_ms == 0 ? requests / concurrency : 0;
        const std::uint64_t extra =
            duration_ms == 0 ? (worker < requests % concurrency ? 1 : 0) : 0;
        const std::uint64_t target = base_requests + extra;
        minirpc::RpcClient& client = *clients[worker % clients.size()];
        minirpc::EchoRequest request;
        request.set_message(message);
        std::vector<double>& latencies = thread_latencies[worker];
        if (duration_ms == 0) latencies.reserve(static_cast<std::size_t>(target));
        ready.fetch_add(1);
        {
          std::unique_lock<std::mutex> lock(start_mutex);
          start_cv.wait(lock, [&] { return started; });
        }

        for (std::uint64_t i = 0;
             duration_ms == 0 ? i < target : Clock::now() < duration_deadline;
             ++i) {
          const auto call_start = Clock::now();
          auto result = client
                            .CallAsync<minirpc::EchoRequest, minirpc::EchoReply>(
                                "minirpc.EchoService", "Echo", request,
                                call_options)
                            .get();
          const auto call_end = Clock::now();
          if (result.ok()) {
            ++thread_success[worker];
            latencies.push_back(DurationMs(call_start, call_end));
          } else {
            ++thread_failures[worker];
            if (result.error().code == minirpc::RPC_DEADLINE_EXCEEDED) {
              ++thread_timeouts[worker];
            }
          }
        }
      });
    }

    while (ready.load() < thread_count) std::this_thread::sleep_for(1ms);
    const Clock::time_point measure_start = Clock::now();
    {
      std::lock_guard<std::mutex> lock(start_mutex);
      if (duration_ms > 0) {
        duration_deadline =
            measure_start + std::chrono::milliseconds(duration_ms);
      }
      started = true;
    }
    start_cv.notify_all();
    for (auto& worker : workers) worker.join();
    const Clock::time_point measure_end = Clock::now();

    BenchResult result;
    result.target_requests = requests;
    for (std::size_t i = 0; i < thread_count; ++i) {
      result.success += thread_success[i];
      result.failures += thread_failures[i];
      result.timeouts += thread_timeouts[i];
      result.success_latencies_ms.insert(result.success_latencies_ms.end(),
                                         thread_latencies[i].begin(),
                                         thread_latencies[i].end());
    }
    result.measure_seconds =
        std::chrono::duration<double>(measure_end - measure_start).count();
    std::sort(result.success_latencies_ms.begin(),
              result.success_latencies_ms.end());

    std::stringstream json;
    json << std::fixed << std::setprecision(6);
    json << "{\n";
    json << "  \"host\": \"" << JsonEscape(host) << "\",\n";
    json << "  \"port\": " << port << ",\n";
    json << "  \"connections\": " << connections << ",\n";
    json << "  \"concurrency\": " << concurrency << ",\n";
    json << "  \"server_workers\": " << server_workers << ",\n";
    json << "  \"message_bytes\": " << message_bytes << ",\n";
    json << "  \"timeout_ms\": " << timeout_ms << ",\n";
    json << "  \"warmup_requests\": " << warmup_ok << ",\n";
    json << "  \"requested_requests\": " << requests << ",\n";
    json << "  \"requested_duration_ms\": " << duration_ms << ",\n";
    json << "  \"success\": " << result.success << ",\n";
    json << "  \"failures\": " << result.failures << ",\n";
    json << "  \"timeouts\": " << result.timeouts << ",\n";
    json << "  \"measure_seconds\": " << result.measure_seconds << ",\n";
    json << "  \"success_qps\": "
         << (result.measure_seconds > 0.0
                 ? static_cast<double>(result.success) / result.measure_seconds
                 : 0.0)
         << ",\n";
    json << "  \"latency_scope\": \"successful calls; submit-to-future-ready on the waiting benchmark thread\",\n";
    json << "  \"avg_success_ms\": "
         << Average(result.success_latencies_ms) << ",\n";
    json << "  \"p50_success_ms\": "
         << Percentile(result.success_latencies_ms, 0.50) << ",\n";
    json << "  \"p95_success_ms\": "
         << Percentile(result.success_latencies_ms, 0.95) << ",\n";
    json << "  \"p99_success_ms\": "
         << Percentile(result.success_latencies_ms, 0.99) << ",\n";
    json << "  \"success_sample_count\": "
         << result.success_latencies_ms.size() << "\n";
    json << "}\n";
    std::cout << json.str() << std::flush;

    if (!json_out.empty()) {
      std::ofstream out(json_out, std::ios::binary | std::ios::trunc);
      if (!out) {
        std::cerr << "cannot write --json-out: " << json_out << "\n";
        return 2;
      }
      out << json.str();
      if (!out) {
        std::cerr << "write failed: " << json_out << "\n";
        return 2;
      }
    }
    return result.success > 0 ? 0 : 1;
  } catch (const std::exception& ex) {
    std::cerr << "FATAL: " << ex.what() << "\n";
    return 1;
  }
}
