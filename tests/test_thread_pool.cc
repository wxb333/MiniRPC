#include <gtest/gtest.h>

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <future>
#include <mutex>
#include <stdexcept>
#include <thread>

#include "minirpc/thread_pool.h"

namespace {

class TestGate {
 public:
  void Wait() {
    std::unique_lock<std::mutex> lock(mutex_);
    entered_ = true;
    cv_.notify_all();
    cv_.wait(lock, [this] { return open_; });
  }
  void Release() {
    std::lock_guard<std::mutex> lock(mutex_);
    open_ = true;
    cv_.notify_all();
  }

 private:
  std::mutex mutex_;
  std::condition_variable cv_;
  bool entered_ = false;
  bool open_ = false;
};


TEST(ThreadPoolTest, RunsTasksAndRejectsNewWorkAfterStopAccepting) {
  minirpc::BoundedThreadPool pool(2, 4);
  std::promise<int> result;
  std::future<int> result_future = result.get_future();
  ASSERT_TRUE(pool.trySubmit([&result] { result.set_value(42); }));
  ASSERT_EQ(result_future.wait_for(std::chrono::seconds(2)),
            std::future_status::ready);
  EXPECT_EQ(result_future.get(), 42);
  pool.stopAccepting();
  EXPECT_FALSE(pool.trySubmit([] {}));
  EXPECT_TRUE(pool.waitForIdle(std::chrono::seconds(2)));
  const minirpc::BoundedThreadPool::Stats stats = pool.stats();
  EXPECT_EQ(stats.accepted, 1u);
  EXPECT_EQ(stats.completed, 1u);
  EXPECT_EQ(stats.rejected, 1u);
  EXPECT_EQ(stats.state, minirpc::BoundedThreadPool::State::kDraining);
}

TEST(ThreadPoolTest, WorkerSurvivesTaskException) {
  minirpc::BoundedThreadPool pool(1, 4);
  std::promise<void> after_exception;
  std::future<void> after_future = after_exception.get_future();
  ASSERT_TRUE(pool.trySubmit([] { throw std::runtime_error("task boom"); }));
  ASSERT_TRUE(pool.trySubmit([&after_exception] { after_exception.set_value(); }));
  ASSERT_EQ(after_future.wait_for(std::chrono::seconds(2)),
            std::future_status::ready);
  // The promise is set inside the task, before the worker retires it and
  // increments completed_. Wait for the executor to be idle before snapshotting.
  ASSERT_TRUE(pool.waitForIdle(std::chrono::seconds(2)));
  const minirpc::BoundedThreadPool::Stats stats = pool.stats();
  EXPECT_EQ(stats.exceptions, 1u);
  EXPECT_GE(stats.completed, 2u);
}

TEST(ThreadPoolTest, QueueFullRejectsImmediatelyAndRecoversAfterRelease) {
  minirpc::BoundedThreadPool pool(1, 1);
  TestGate gate;
  std::promise<void> entered;
  std::future<void> entered_future = entered.get_future();
  ASSERT_TRUE(pool.trySubmit([&gate, &entered] {
    entered.set_value();
    gate.Wait();
  }));
  ASSERT_EQ(entered_future.wait_for(std::chrono::seconds(2)),
            std::future_status::ready);

  std::promise<void> queued_done;
  std::future<void> queued_future = queued_done.get_future();
  ASSERT_TRUE(pool.trySubmit([&queued_done] { queued_done.set_value(); }));
  EXPECT_FALSE(pool.trySubmit([] {}));
  const minirpc::BoundedThreadPool::Stats blocked = pool.stats();
  EXPECT_EQ(blocked.inFlight, 1u);
  EXPECT_EQ(blocked.queueDepth, 1u);
  EXPECT_EQ(blocked.rejected, 1u);

  gate.Release();
  ASSERT_EQ(queued_future.wait_for(std::chrono::seconds(2)),
            std::future_status::ready);
  EXPECT_TRUE(pool.waitForIdle(std::chrono::seconds(2)));
  EXPECT_TRUE(pool.trySubmit([] {}));
  EXPECT_TRUE(pool.waitForIdle(std::chrono::seconds(2)));
}

TEST(ThreadPoolTest, DrainTimeoutDiscardsQueuedTaskAndCallsHookExactlyOnce) {
  minirpc::BoundedThreadPool pool(1, 1);
  TestGate gate;
  std::promise<void> entered;
  std::future<void> entered_future = entered.get_future();
  ASSERT_TRUE(pool.trySubmit([&gate, &entered] {
    entered.set_value();
    gate.Wait();
  }));
  ASSERT_EQ(entered_future.wait_for(std::chrono::seconds(2)),
            std::future_status::ready);

  std::atomic<bool> queued_ran{false};
  std::promise<void> discarded;
  std::future<void> discarded_future = discarded.get_future();
  ASSERT_TRUE(pool.trySubmit(
      [&queued_ran] { queued_ran.store(true); },
      [&discarded] { discarded.set_value(); }));

  std::atomic<std::size_t> dropped{999};
  std::thread stopper([&pool, &dropped] {
    dropped.store(pool.shutdownFor(std::chrono::milliseconds(50)));
  });
  ASSERT_EQ(discarded_future.wait_for(std::chrono::seconds(2)),
            std::future_status::ready);
  gate.Release();
  stopper.join();
  EXPECT_EQ(dropped.load(), 1u);
  EXPECT_FALSE(queued_ran.load());
  const minirpc::BoundedThreadPool::Stats stats = pool.stats();
  EXPECT_EQ(stats.dropped, 1u);
  EXPECT_EQ(stats.state, minirpc::BoundedThreadPool::State::kStopped);
}

TEST(ThreadPoolTest, RejectsInvalidConstructionArguments) {
  EXPECT_THROW(minirpc::BoundedThreadPool(0, 1), std::invalid_argument);
  EXPECT_THROW(minirpc::BoundedThreadPool(1, 0), std::invalid_argument);
}

}  // namespace
