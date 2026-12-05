#include <gtest/gtest.h>
#include <unistd.h>

#include <array>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <filesystem>
#include <functional>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <thread>
#include <vector>

#include "fake_network.h"
#include "kvstore/raft.h"

using kvstore::RaftConfig;
using kvstore::RaftNode;
using kvstore::Role;
using namespace std::chrono_literals;

namespace {

bool WaitFor(const std::function<bool()>& pred) {
  auto deadline = std::chrono::steady_clock::now() + 10s;
  while (std::chrono::steady_clock::now() < deadline) {
    if (pred()) {
      return true;
    }
    std::this_thread::sleep_for(5ms);
  }
  return pred();
}

constexpr int kSize = 3;
constexpr auto kReadTimeout = 2s;

}  // namespace

// Commands are decimal numbers; a node's state is the last applied command value.
class RaftReadTest : public ::testing::Test {
 protected:
  void SetUp() override {
    static std::atomic<int> counter{0};
    dir_ = std::filesystem::temp_directory_path() /
           ("kvstore_raft_read_" + std::to_string(getpid()) + "_" + std::to_string(counter++));
    std::filesystem::create_directories(dir_);
    for (int id = 0; id < kSize; ++id) {
      state_.at(id) = 0;
      applied_index_.at(id) = 0;
      std::vector<int> peers;
      for (int i = 0; i < kSize; ++i) {
        if (i != id) {
          peers.push_back(i);
        }
      }
      auto apply = [this, id](uint64_t index, const std::string& command) {
        if (index == gate_index_.load()) {
          std::unique_lock<std::mutex> lock(gate_mutex_);
          gate_cv_.wait(lock, [this] { return gate_open_; });
        }
        state_.at(id) = std::stoull(command);
        applied_index_.at(id) = index;
      };
      nodes_.push_back(std::make_unique<RaftNode>(
          id, peers, net_.TransportFor(id), dir_ / ("node" + std::to_string(id)), config_, apply));
      net_.Register(id, nodes_.back().get());
    }
  }
  void TearDown() override {
    OpenGate();  // a blocked applier would hang Stop()
    for (auto& node : nodes_) {
      node->Stop();
    }
    nodes_.clear();
    std::filesystem::remove_all(dir_);
  }

  void OpenGate() {
    std::lock_guard<std::mutex> lock(gate_mutex_);
    gate_open_ = true;
    gate_cv_.notify_all();
  }

  std::optional<int> AgreedLeader(const std::vector<int>& ids) {
    std::optional<int> leader;
    for (int id : ids) {
      if (nodes_[id]->GetRole() == Role::kLeader) {
        if (leader.has_value()) {
          return std::nullopt;
        }
        leader = id;
      }
    }
    if (!leader.has_value()) {
      return std::nullopt;
    }
    for (int id : ids) {
      if (nodes_[id]->LeaderId() != leader) {
        return std::nullopt;
      }
    }
    return leader;
  }

  int WaitForLeader(const std::vector<int>& ids) {
    std::optional<int> leader;
    WaitFor([&] {
      leader = AgreedLeader(ids);
      return leader.has_value();
    });
    EXPECT_TRUE(leader.has_value());
    return leader.value_or(0);
  }

  // Proposes `value` on `leader` and returns its log index (0 on failure).
  uint64_t ProposeOn(int leader, uint64_t value) {
    auto index = nodes_[leader]->Propose(std::to_string(value));
    EXPECT_TRUE(index.has_value());
    return index.value_or(0);
  }

  bool WaitApplied(const std::vector<int>& ids, uint64_t index) {
    return WaitFor([&] {
      for (int id : ids) {
        if (applied_index_.at(id) < index) {
          return false;
        }
      }
      return true;
    });
  }

  // Starts the cluster, elects a leader and commits and applies one entry in its term.
  int ElectAndWarm() {
    for (auto& node : nodes_) {
      node->Start();
    }
    int leader = WaitForLeader({0, 1, 2});
    EXPECT_TRUE(WaitApplied({0, 1, 2}, ProposeOn(leader, 0)));
    return leader;
  }

  std::filesystem::path dir_;
  RaftConfig config_ = {300ms, 600ms, 50ms};
  FakeNetwork net_;
  std::vector<std::unique_ptr<RaftNode>> nodes_;
  std::array<std::atomic<uint64_t>, kSize> state_;
  std::array<std::atomic<uint64_t>, kSize> applied_index_;
  std::atomic<uint64_t> gate_index_{0};
  std::mutex gate_mutex_;
  std::condition_variable gate_cv_;
  bool gate_open_ = false;
};

TEST_F(RaftReadTest, FollowerReadIndexReturnsNullopt) {
  int leader = ElectAndWarm();
  for (int id = 0; id < kSize; ++id) {
    if (id != leader) {
      EXPECT_FALSE(nodes_[id]->ReadIndex(300ms).has_value());
    }
  }
}

TEST_F(RaftReadTest, LeaderIsNotReadyUntilEntryOfItsTermIsCommitted) {
  for (auto& node : nodes_) {
    node->Start();
  }
  int leader = WaitForLeader({0, 1, 2});
  EXPECT_FALSE(nodes_[leader]->ReadIndex(300ms).has_value());

  uint64_t index = ProposeOn(leader, 1);
  ASSERT_TRUE(WaitFor([&] { return nodes_[leader]->CommitIndex() >= index; }));
  auto read = nodes_[leader]->ReadIndex(kReadTimeout);
  EXPECT_GE(read.value_or(0), index);
}

TEST_F(RaftReadTest, ReadYourWrites) {
  int leader = ElectAndWarm();
  for (uint64_t i = 1; i <= 10; ++i) {
    uint64_t index = ProposeOn(leader, i);
    ASSERT_TRUE(WaitApplied({leader}, index));
    auto read = nodes_[leader]->ReadIndex(kReadTimeout);
    ASSERT_TRUE(read.has_value());
    EXPECT_GE(read.value_or(0), index);
    EXPECT_GE(applied_index_.at(leader).load(), read.value_or(0));
  }
}

TEST_F(RaftReadTest, DeposedLeaderCannotServeRead) {
  int old_leader = ElectAndWarm();
  std::vector<int> others;
  for (int id = 0; id < kSize; ++id) {
    if (id != old_leader) {
      others.push_back(id);
    }
  }
  net_.Isolate(old_leader);
  int new_leader = WaitForLeader(others);
  uint64_t index = ProposeOn(new_leader, 7);
  ASSERT_TRUE(WaitApplied(others, index));

  // The old leader may still believe it is leader, but cannot reach a majority.
  ASSERT_EQ(nodes_[old_leader]->GetRole(), Role::kLeader);
  EXPECT_FALSE(nodes_[old_leader]->ReadIndex(300ms).has_value());

  net_.Heal(old_leader);
  EXPECT_FALSE(nodes_[old_leader]->ReadIndex(300ms).has_value());

  auto read = nodes_[new_leader]->ReadIndex(kReadTimeout);
  EXPECT_GE(read.value_or(0), index);
}

TEST_F(RaftReadTest, LoneIsolatedLeaderTimesOutPromptly) {
  int leader = ElectAndWarm();
  for (int id = 0; id < kSize; ++id) {
    if (id != leader) {
      net_.Isolate(id);
    }
  }
  auto start = std::chrono::steady_clock::now();
  auto read = nodes_[leader]->ReadIndex(300ms);
  auto elapsed = std::chrono::steady_clock::now() - start;
  EXPECT_FALSE(read.has_value());
  EXPECT_LT(elapsed, 300ms + 2s);
}

TEST_F(RaftReadTest, ReadIndexWaitsForApplier) {
  int leader = ElectAndWarm();
  uint64_t index = nodes_[leader]->LastLogIndex() + 1;
  gate_index_ = index;
  ASSERT_EQ(ProposeOn(leader, 1), index);
  ASSERT_TRUE(WaitFor([&] { return nodes_[leader]->CommitIndex() >= index; }));
  ASSERT_LT(applied_index_.at(leader).load(), index);

  std::atomic<bool> done{false};
  std::optional<uint64_t> read;
  std::thread reader([&] {
    read = nodes_[leader]->ReadIndex(10s);
    done = true;
  });
  std::this_thread::sleep_for(200ms);
  EXPECT_FALSE(done.load());

  OpenGate();
  reader.join();
  ASSERT_TRUE(read.has_value());
  EXPECT_GE(read.value_or(0), index);
  EXPECT_GE(applied_index_.at(leader).load(), read.value_or(0));
}

TEST_F(RaftReadTest, ConcurrentReadsNeverMissAcknowledgedWrites) {
  constexpr uint64_t kWrites = 100;
  constexpr int kReaders = 4;
  int leader = ElectAndWarm();
  std::atomic<uint64_t> acked{0};
  std::atomic<bool> writer_done{false};
  std::atomic<int> stale{0};
  std::atomic<int> backwards{0};
  std::atomic<int> reads{0};

  std::vector<std::thread> readers;
  readers.reserve(kReaders);
  for (int r = 0; r < kReaders; ++r) {
    readers.emplace_back([&] {
      uint64_t last = 0;
      while (!writer_done.load()) {
        uint64_t before = acked.load();
        if (nodes_[leader]->ReadIndex(kReadTimeout).has_value()) {
          uint64_t seen = state_.at(leader).load();
          if (seen < before) {
            ++stale;
          }
          if (seen < last) {
            ++backwards;
          }
          last = seen;
          ++reads;
        }
      }
    });
  }
  for (uint64_t i = 1; i <= kWrites; ++i) {
    ProposeOn(leader, i);
    ASSERT_TRUE(WaitFor([&] { return state_.at(leader).load() >= i; }));
    acked = i;
  }
  writer_done = true;
  for (auto& reader : readers) {
    reader.join();
  }
  EXPECT_GT(reads.load(), 0);
  EXPECT_EQ(stale.load(), 0);
  EXPECT_EQ(backwards.load(), 0);
}
