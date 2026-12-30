#include "minirpc/thread_pool.h"

#include <algorithm>
#include <exception>
#include <stdexcept>
#include <utility>

namespace minirpc {

BoundedThreadPool::BoundedThreadPool(std::size_t worker_count,
                                     std::size_t max_queue_size)
    : max_queue_size_(max_queue_size), worker_count_(worker_count) {
  if (worker_count == 0) {
    throw std::invalid_argument("BoundedThreadPool requires at least one worker");
  }
  if (max_queue_size == 0) {
    throw std::invalid_argument("BoundedThreadPool requires a non-zero queue capacity");
  }
  workers_.reserve(worker_count);
  for (std::size_t i = 0; i < worker_count; ++i) {
    workers_.emplace_back([this] { workerMain(); });
  }
}

BoundedThreadPool::~BoundedThreadPool() {
  // Destructors must not block indefinitely on a full accepted queue.
  shutdownFor(std::chrono::milliseconds(0));
}

bool BoundedThreadPool::trySubmit(std::function<void()> task) {
  return trySubmit(std::move(task), std::function<void()>());
}

bool BoundedThreadPool::trySubmit(std::function<void()> task,
                                  std::function<void()> on_discard) {
  {
    std::lock_guard<std::mutex> lock(mutex_);
    // Draining/stopped pools never block the caller waiting for a worker.
    if (state_ != State::kRunning || queue_.size() >= max_queue_size_ ||
        !task) {
      ++rejected_;
      return false;
    }
    queue_.push_back(Task{std::move(task), std::move(on_discard)});
    ++accepted_;
  }
  cv_.notify_one();
  return true;
}

void BoundedThreadPool::stopAccepting() {
  {
    std::lock_guard<std::mutex> lock(mutex_);
    if (state_ == State::kRunning) {
      state_ = State::kDraining;
    }
  }
  cv_.notify_all();
}

bool BoundedThreadPool::waitForIdle(std::chrono::milliseconds timeout) {
  std::unique_lock<std::mutex> lock(mutex_);
  return cv_.wait_for(lock, std::max(timeout, std::chrono::milliseconds(0)),
                      [this] { return queue_.empty() && active_ == 0; });
}

std::size_t BoundedThreadPool::shutdownFor(
    std::chrono::milliseconds drain_timeout) {
  std::vector<Task> discarded;
  {
    std::unique_lock<std::mutex> lock(mutex_);
    if (state_ == State::kRunning) {
      state_ = State::kDraining;
    }
    const auto timeout = std::max(drain_timeout, std::chrono::milliseconds(0));
    const bool idle = cv_.wait_for(
        lock, timeout, [this] { return queue_.empty() && active_ == 0; });
    if (!idle) {
      discarded.reserve(queue_.size());
      while (!queue_.empty()) {
        discarded.push_back(std::move(queue_.front()));
        queue_.pop_front();
      }
      dropped_ += discarded.size();
    }
    state_ = State::kStopped;
  }
  cv_.notify_all();

  // Run rejection hooks outside the lock. Each task's captured response data
  // is independent of the executor's storage.
  for (auto& task : discarded) {
    if (!task.onDiscard) continue;
    try {
      task.onDiscard();
    } catch (...) {
      std::lock_guard<std::mutex> lock(mutex_);
      ++exceptions_;
    }
  }

  // Active C++ handler functions cannot be killed. join() waits for them,
  // while queued (not yet started) work has already been explicitly dropped.
  std::vector<std::thread> to_join;
  {
    std::lock_guard<std::mutex> lock(mutex_);
    if (!joined_) {
      joined_ = true;
      to_join.swap(workers_);
    }
  }
  for (auto& worker : to_join) {
    if (worker.joinable()) worker.join();
  }
  return discarded.size();
}

void BoundedThreadPool::workerMain() {
  for (;;) {
    Task task;
    {
      std::unique_lock<std::mutex> lock(mutex_);
      cv_.wait(lock, [this] {
        return !queue_.empty() || state_ != State::kRunning;
      });
      if (queue_.empty()) {
        // Draining workers exit after the accepted queue is empty; a running
        // pool only reaches this branch after shutdown sets the state.
        return;
      }
      task = std::move(queue_.front());
      queue_.pop_front();
      ++active_;
    }

    execute(&task);

    {
      std::lock_guard<std::mutex> lock(mutex_);
      --active_;
      ++completed_;
    }
    cv_.notify_all();
  }
}

void BoundedThreadPool::execute(Task* task) noexcept {
  try {
    task->run();
  } catch (...) {
    // A bad task must never terminate a worker thread. RPC work normally
    // catches handler exceptions before this point and turns them into replies.
    std::lock_guard<std::mutex> lock(mutex_);
    ++exceptions_;
  }
}

BoundedThreadPool::Stats BoundedThreadPool::stats() const {
  std::lock_guard<std::mutex> lock(mutex_);
  Stats result;
  result.workers = worker_count_;
  result.maxQueue = max_queue_size_;
  result.queueDepth = queue_.size();
  result.inFlight = active_;
  result.accepted = accepted_;
  result.completed = completed_;
  result.rejected = rejected_;
  result.dropped = dropped_;
  result.exceptions = exceptions_;
  result.state = state_;
  return result;
}

}  // namespace minirpc
