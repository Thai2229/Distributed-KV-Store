#include "kvstore/thread_pool.h"

#include <gtest/gtest.h>

#include <atomic>
#include <chrono>
#include <set>
#include <stdexcept>
#include <string>
#include <thread>
#include <vector>

#include "kvstore/kv_store.h"

using kvstore::KvStore;
using kvstore::ThreadPool;

TEST(ThreadPool, FutureReturnsValue) {
  ThreadPool pool(2);
  EXPECT_EQ(pool.Submit([] { return 42; }).get(), 42);
}

TEST(ThreadPool, PropagatesExceptionThroughFuture) {
  ThreadPool pool(2);
  auto f = pool.Submit([]() -> int { throw std::runtime_error("boom"); });
  EXPECT_THROW(f.get(), std::runtime_error);
}

TEST(ThreadPool, RunsOnMultipleThreads) {
  ThreadPool pool(4);
  std::atomic<int> arrived{0};
  std::vector<std::future<std::thread::id>> ids;
  ids.reserve(4);
  const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
  // Each task waits for all 4 to be running at once, so it only finishes if
  // they run concurrently on distinct threads.
  for (int i = 0; i < 4; ++i) {
    ids.push_back(pool.Submit([&arrived, deadline] {
      ++arrived;
      while (arrived < 4 && std::chrono::steady_clock::now() < deadline) {
        std::this_thread::yield();
      }
      return std::this_thread::get_id();
    }));
  }
  std::set<std::thread::id> unique;
  for (auto& f : ids) {
    unique.insert(f.get());
  }
  EXPECT_EQ(unique.size(), 4u);
}

TEST(ThreadPool, DestructorRunsAllQueuedTasks) {
  std::atomic<int> done{0};
  {
    ThreadPool pool(1);
    for (int i = 0; i < 50; ++i) {
      pool.Submit([&done] {
        std::this_thread::sleep_for(std::chrono::microseconds(100));
        ++done;
      });
    }
  }
  EXPECT_EQ(done, 50);
}

TEST(ThreadPool, ConcurrentKvStoreAccessIsExact) {
  constexpr int kTasks = 32;
  constexpr int kKeys = 200;
  KvStore store;
  std::atomic<int> bad_reads{0};
  {
    ThreadPool pool(8);
    for (int t = 0; t < kTasks; ++t) {
      pool.Submit([&store, &bad_reads, t] {
        // Disjoint key range per task: "t:i".
        for (int i = 0; i < kKeys; ++i) {
          std::string key = std::to_string(t) + ":" + std::to_string(i);
          store.Put(key, "v" + std::to_string(i));
          if (store.Get(key) != "v" + std::to_string(i)) {
            ++bad_reads;
          }
          if (i % 2 == 1 && !store.Delete(key)) {
            ++bad_reads;
          }
        }
      });
    }
  }  // destructor drains and joins
  EXPECT_EQ(bad_reads, 0);
  EXPECT_EQ(store.Size(), static_cast<std::size_t>(kTasks * kKeys / 2));
  for (int t = 0; t < kTasks; ++t) {
    EXPECT_EQ(store.Get(std::to_string(t) + ":10"), "v10");
    EXPECT_FALSE(store.Get(std::to_string(t) + ":11").has_value());
  }
}
