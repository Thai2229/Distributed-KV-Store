#include "kvstore/durable_kv_store.h"

#include <gtest/gtest.h>
#include <unistd.h>

#include <atomic>
#include <filesystem>
#include <optional>
#include <string>
#include <thread>
#include <vector>

using kvstore::DurableKvStore;

class DurableKvStoreTest : public ::testing::Test {
 protected:
  void SetUp() override {
    path_ = std::filesystem::temp_directory_path() /
            ("kvstore_durable_" + std::to_string(getpid()) + "_" +
             ::testing::UnitTest::GetInstance()->current_test_info()->name());
    std::filesystem::remove(path_);
  }
  void TearDown() override { std::filesystem::remove(path_); }

  std::filesystem::path path_;
};

TEST_F(DurableKvStoreTest, PutSurvivesReopen) {
  {
    DurableKvStore s(path_);
    s.Put("a", "1");
    s.Put("b", "2");
  }
  DurableKvStore s(path_);
  EXPECT_EQ(s.Get("a"), "1");
  EXPECT_EQ(s.Get("b"), "2");
  EXPECT_EQ(s.Size(), 2u);
}

TEST_F(DurableKvStoreTest, OverwriteKeepsLatest) {
  {
    DurableKvStore s(path_);
    s.Put("a", "1");
    s.Put("a", "2");
  }
  DurableKvStore s(path_);
  EXPECT_EQ(s.Get("a"), "2");
  EXPECT_EQ(s.Size(), 1u);
}

TEST_F(DurableKvStoreTest, DeleteSurvivesReopen) {
  {
    DurableKvStore s(path_);
    s.Put("a", "1");
    s.Put("b", "2");
    EXPECT_TRUE(s.Delete("a"));
    EXPECT_FALSE(s.Delete("missing"));
  }
  DurableKvStore s(path_);
  EXPECT_EQ(s.Get("a"), std::nullopt);
  EXPECT_EQ(s.Get("b"), "2");
  EXPECT_EQ(s.Size(), 1u);
}

TEST_F(DurableKvStoreTest, TornTailLosesOnlyLastOp) {
  {
    DurableKvStore s(path_);
    s.Put("a", "1");
    s.Put("b", "2");
  }
  std::filesystem::resize_file(path_, std::filesystem::file_size(path_) - 1);
  DurableKvStore s(path_);
  EXPECT_EQ(s.Get("a"), "1");
  EXPECT_EQ(s.Get("b"), std::nullopt);
}

TEST_F(DurableKvStoreTest, ConcurrentWritersLogOrderMatchesApplyOrder) {
  // Only the last two writers of a key can expose a log/apply order mismatch, so many keys give
  // many chances. Threads write each key in lockstep to maximise contention on the same key.
  // fdatasync on a real disk takes ms and hides the race; tmpfs makes it microseconds.
  if (std::filesystem::is_directory("/dev/shm")) {
    path_ = std::filesystem::path("/dev/shm") / path_.filename();
    std::filesystem::remove(path_);
  }
  const int keys = 2000;
  const int threads_n = 8;
  std::vector<std::optional<std::string>> live(keys);
  {
    DurableKvStore s(path_);
    std::atomic<int> ready{0};
    std::vector<std::thread> threads;
    threads.reserve(threads_n);
    for (int t = 0; t < threads_n; ++t) {
      threads.emplace_back([&s, &ready, t] {
        ++ready;
        while (ready < threads_n) {
        }
        for (int k = 0; k < keys; ++k) {
          if (t == 0 && k % 10 == 9) {
            s.Delete("k" + std::to_string(k));
          } else {
            s.Put("k" + std::to_string(k), "t" + std::to_string(t));
          }
        }
      });
    }
    for (auto& th : threads) {
      th.join();
    }
    for (int k = 0; k < keys; ++k) {
      live[k] = s.Get("k" + std::to_string(k));
    }
  }
  DurableKvStore reopened(path_);
  int mismatches = 0;
  for (int k = 0; k < keys; ++k) {
    if (reopened.Get("k" + std::to_string(k)) != live[k]) {
      ++mismatches;
    }
  }
  EXPECT_EQ(mismatches, 0) << mismatches << " of " << keys << " keys diverged after reopen";
}
