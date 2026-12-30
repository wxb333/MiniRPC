#pragma once

#include <chrono>
#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <deque>
#include <functional>
#include <mutex>
#include <thread>
#include <vector>

namespace minirpc {

// Fixed-size business executor with a bounded queue. I/O threads call
// trySubmit(), which never waits for queue capacity.
class BoundedThreadPool {
 public:
  enum class State { kRunning, kDraining, kStopped };

  struct Stats {
    std::size_t workers = 0;
    std::size_t maxQueue = 0;
    std::size_t queueDepth = 0;
    std::size_t inFlight = 0;  // tasks currently executing on worker threads
    std::uint64_t accepted = 0;
    std::uint64_t completed = 0;
    std::uint64_t rejected = 0;  // queue full, draining or stopped
    std::uint64_t dropped = 0;   // accepted tasks discarded at drain timeout
    std::uint64_t exceptions = 0;
    State state = State::kRunning;
  };

  // workerCount and maxQueueSize must both be >= 1.
  BoundedThreadPool(std::size_t worker_count, std::size_t max_queue_size);
  ~BoundedThreadPool();

  BoundedThreadPool(const BoundedThreadPool&) = delete;
  BoundedThreadPool& operator=(const BoundedThreadPool&) = delete;

  bool trySubmit(std::function<void()> task);

  // on_discard is invoked only if the task was accepted and later discarded
  // while still queued during shutdownFor(). It is never invoked for a
  // successful trySubmit() that runs normally.
  bool trySubmit(std::function<void()> task, std::function<void()> on_discard);

  // Refuse new tasks. Accepted tasks keep running and already queued tasks
  // are still allowed to start.
  void stopAccepting();

  bool waitForIdle(std::chrono::milliseconds timeout);

  // Graceful, bounded queue wait:
  //  1. reject new tasks;
  //  2. wait up to drain_timeout for the queue and running tasks to finish;
  //  3. explicitly discard whatever is still queued (bounded C++ functions
  //     already executing cannot be cancelled and are joined).
  // Returns the number of queued tasks discarded by this call.
  std::size_t shutdownFor(std::chrono::milliseconds drain_timeout);

  Stats stats() const;
  std::size_t workerCount() const { return worker_count_; }

 private:
  struct Task {
    std::function<void()> run;
    std::function<void()> onDiscard;
  };

  void workerMain();
  void execute(Task* task) noexcept;

  mutable std::mutex mutex_;
  std::condition_variable cv_;
  std::deque<Task> queue_;
  std::size_t max_queue_size_;
  std::size_t active_ = 0;
  State state_ = State::kRunning;
  std::uint64_t accepted_ = 0;
  std::uint64_t completed_ = 0;
  std::uint64_t rejected_ = 0;
  std::uint64_t dropped_ = 0;
  std::uint64_t exceptions_ = 0;
  std::vector<std::thread> workers_;
  std::size_t worker_count_ = 0;
  bool joined_ = false;
};

}  // namespace minirpc
