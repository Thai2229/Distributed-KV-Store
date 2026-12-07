#include <gtest/gtest.h>
#include <sys/stat.h>
#include <unistd.h>

#include <atomic>
#include <chrono>
#include <cstdint>
#include <filesystem>
#include <map>
#include <memory>
#include <set>
#include <string>
#include <thread>
#include <vector>

#include "ctl_util.h"
#include "kvstore/kv_client.h"
#include "kvstore/shard_map.h"
#include "kvstore/sharded_client.h"
#include "net_util.h"
#include "shard_procs.h"
#include "token_util.h"

namespace fs = std::filesystem;
using namespace std::chrono_literals;

namespace {

constexpr int kWriters = 4;
constexpr const char* kMovedSlots = "96-127";  // all of them start on shard 0
constexpr uint32_t kFirstMoved = 96;
constexpr uint32_t kLastMoved = 127;
constexpr int kHotKeys = 6;

bool InMovedRange(const std::string& key) {
  uint32_t slot = kvstore::SlotOf(key);
  return slot >= kFirstMoved && slot <= kLastMoved;
}

// 2 shards x 3 real kvserver processes with an admin token file (mode 0400 in a private temp dir),
// N writer threads using the routing ShardedClient, and `kvctl reshard` moving slots underneath.
class ReshardLoadTest : public ::testing::Test {
 protected:
  void SetUp() override {
    static std::atomic<int> counter{0};
    dir_ = fs::temp_directory_path() /
           ("kvstore_reshardload_" + std::to_string(getpid()) + "_" + std::to_string(counter++));
    fs::create_directories(dir_);
    chmod(dir_.c_str(), 0700);
    token_file_ = (dir_ / "admin_token").string();
    WriteTokenFile(token_file_, RandomToken(), 0400);
    procs_ = std::make_unique<ShardProcesses>(2, 3);
    procs_->admin_token_file = token_file_;
    procs_->Start();
    std::string why;
    ASSERT_TRUE(procs_->WaitReady(why)) << why;
    client_ = std::make_unique<kvstore::ShardedClient>(procs_->Map(), 1000ms, 20000ms);
  }
  void TearDown() override {
    client_.reset();
    procs_.reset();
    std::error_code ignored;
    fs::remove_all(dir_, ignored);
  }

  CtlResult Move(const std::string& slots, int from, int to) {
    return RunCtl({"--shards", procs_->Spec(), "--timeout-ms", "2000", "--admin-token-file",
                   token_file_, "reshard", "--slots", slots, "--from", std::to_string(from), "--to",
                   std::to_string(to)});
  }

  // Runs writer threads while `during` executes, then stops them and returns the number of
  // operations acknowledged while `during` was running. `deleting` makes every odd key be put and
  // then deleted.
  struct Outcome {
    std::map<std::string, std::string> live;       // acked puts whose key was never deleted
    std::set<std::string> deleted;                 // acked put followed by an acked delete
    std::map<std::string, std::string> hot;        // last acked value of each rewritten key
    std::map<std::string, std::string> hot_maybe;  // a later overwrite that may have applied
    int acked_during = 0;                          // acked puts of moved-range keys in the window
  };
  template <class During>
  Outcome RunWriters(bool deleting, During during) {
    std::atomic<bool> stop{false};
    std::atomic<bool> moving{false};
    std::atomic<int> acked_during{0};
    std::vector<Outcome> parts(kWriters);
    std::vector<std::thread> threads;
    threads.reserve(kWriters);
    for (int t = 0; t < kWriters; ++t) {
      threads.emplace_back([&, t] {
        Outcome& mine = parts.at(static_cast<std::size_t>(t));
        for (int i = 0; !stop.load(); ++i) {
          std::string key = "w" + std::to_string(t) + "-" + std::to_string(i);
          std::string value = "v-" + key + std::string(200, 'x');
          if (!client_->Put(key, value).ok) {
            continue;  // not acknowledged: nothing is promised about this key
          }
          mine.live[key] = value;
          if (moving.load() && InMovedRange(key)) {
            ++acked_during;
          }
          if (deleting && i % 2 == 1) {
            if (client_->Delete(key).ok) {
              mine.live.erase(key);
              mine.deleted.insert(key);
            } else {
              mine.live.erase(key);  // delete outcome unknown: the key may be either way
            }
          }
        }
      });
    }
    // One thread keeps overwriting a few keys of the moved range.
    std::vector<std::string> hot_keys;
    for (int i = 0; static_cast<int>(hot_keys.size()) < kHotKeys; ++i) {
      std::string key = "hot-" + std::to_string(i);
      if (InMovedRange(key)) {
        hot_keys.push_back(key);
      }
    }
    Outcome hot_part;
    threads.emplace_back([&] {
      for (int round = 0; !stop.load(); ++round) {
        for (const auto& key : hot_keys) {
          std::string value = "round-" + std::to_string(round);
          if (client_->Put(key, value).ok) {
            hot_part.hot[key] = value;
            hot_part.hot_maybe.erase(key);
            if (moving.load()) {
              ++acked_during;
            }
          } else {
            hot_part.hot_maybe[key] = value;  // timed out or refused: either value is legal
          }
        }
      }
    });
    std::this_thread::sleep_for(500ms);  // traffic is flowing before the move starts
    moving = true;
    during();
    moving = false;
    std::this_thread::sleep_for(300ms);
    stop = true;
    for (auto& thread : threads) {
      thread.join();
    }
    Outcome all;
    for (auto& part : parts) {
      all.live.insert(part.live.begin(), part.live.end());
      all.deleted.insert(part.deleted.begin(), part.deleted.end());
    }
    all.hot = hot_part.hot;
    all.hot_maybe = hot_part.hot_maybe;
    all.acked_during = acked_during.load();
    return all;
  }

  // Every acked write reads back its value through the routing client, every acked delete stays
  // deleted, and keys of the moved slots are refused (WRONG_SHARD) by `former_owner`.
  void Verify(const Outcome& outcome, int former_owner) {
    kvstore::KvClient former(procs_->Addrs(former_owner), 1000ms, 4000ms);
    int moved_keys = 0;
    for (const auto& [key, value] : outcome.live) {
      auto got = client_->Get(key);
      ASSERT_TRUE(got.ok) << key << ": " << got.error;
      ASSERT_TRUE(got.found) << key;
      ASSERT_EQ(got.value, value) << key;
      uint32_t slot = kvstore::SlotOf(key);
      if (slot >= kFirstMoved && slot <= kLastMoved) {
        ++moved_keys;
        auto refused = former.Get(key);
        EXPECT_FALSE(refused.ok) << key;
        EXPECT_TRUE(refused.wrong_shard) << key;
      }
    }
    for (const auto& [key, value] : outcome.hot) {
      auto got = client_->Get(key);
      ASSERT_TRUE(got.ok) << key << ": " << got.error;
      ASSERT_TRUE(got.found) << key;
      auto maybe = outcome.hot_maybe.find(key);
      bool legal = got.value == value;
      if (maybe != outcome.hot_maybe.end()) {
        legal = legal || got.value == maybe->second;
      }
      EXPECT_TRUE(legal) << key << " holds " << got.value << ", last acked " << value;
    }
    EXPECT_EQ(outcome.hot.size(), static_cast<std::size_t>(kHotKeys));
    for (const auto& key : outcome.deleted) {
      auto got = client_->Get(key);
      ASSERT_TRUE(got.ok) << key << ": " << got.error;
      ASSERT_FALSE(got.found) << key << " was deleted but came back";
    }
    EXPECT_GT(moved_keys, 0);
  }

  fs::path dir_;
  std::string token_file_;
  std::unique_ptr<ShardProcesses> procs_;
  std::unique_ptr<kvstore::ShardedClient> client_;
};

TEST_F(ReshardLoadTest, AckedWritesSurviveMovingSlotsOutAndBackUnderLoad) {
  auto outcome = RunWriters(false, [&] {
    auto out = Move(kMovedSlots, 0, 1);
    EXPECT_EQ(out.exit_code, 0) << out.err;
    auto back = Move(kMovedSlots, 1, 0);
    EXPECT_EQ(back.exit_code, 0) << back.err;
  });
  EXPECT_GT(outcome.acked_during, 10) << "the moves did not overlap enough writes to moved slots";
  EXPECT_GT(outcome.live.size(), 200U);
  // The slots are back on shard 0, so shard 1 is the former owner.
  Verify(outcome, 1);
}

TEST_F(ReshardLoadTest, AckedDeletesStayDeletedWhileSlotsMove) {
  auto outcome = RunWriters(true, [&] {
    auto out = Move(kMovedSlots, 0, 1);
    EXPECT_EQ(out.exit_code, 0) << out.err;
  });
  EXPECT_GT(outcome.acked_during, 10) << "the move did not overlap enough writes to moved slots";
  EXPECT_GT(outcome.deleted.size(), 50U);
  Verify(outcome, 0);
}

}  // namespace
