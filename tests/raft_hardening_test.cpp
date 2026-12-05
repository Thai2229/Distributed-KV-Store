#include <gtest/gtest.h>
#include <unistd.h>

#include <array>
#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <filesystem>
#include <functional>
#include <limits>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <thread>
#include <utility>
#include <vector>

#include "kvstore/raft.h"

using kvstore::AppendEntriesArgs;
using kvstore::AppendEntriesReply;
using kvstore::LogEntry;
using kvstore::RaftConfig;
using kvstore::RaftNode;
using kvstore::RequestVoteArgs;
using kvstore::RequestVoteReply;
using kvstore::Role;
using namespace std::chrono_literals;

namespace {

constexpr uint64_t kMax = std::numeric_limits<uint64_t>::max();
constexpr RaftConfig kFast{50ms, 100ms, 20ms};

// Grants every vote; AppendEntries is answered by `on_append`, which runs under the lock.
class ScriptedTransport : public kvstore::Transport {
 public:
  std::function<std::optional<AppendEntriesReply>(int peer, const AppendEntriesArgs&)> on_append =
      [](int, const AppendEntriesArgs&) { return std::nullopt; };  // unreachable by default

  std::optional<RequestVoteReply> RequestVote(int /*peer*/, const RequestVoteArgs& args) override {
    return RequestVoteReply{args.term, true};
  }
  std::optional<AppendEntriesReply> AppendEntries(int peer,
                                                  const AppendEntriesArgs& args) override {
    std::lock_guard<std::mutex> lock(mutex_);
    sent_.emplace_back(peer, args);
    return on_append(peer, args);
  }
  std::vector<std::pair<int, AppendEntriesArgs>> Sent() {
    std::lock_guard<std::mutex> lock(mutex_);
    return sent_;
  }
  std::size_t SentCount() {
    std::lock_guard<std::mutex> lock(mutex_);
    return sent_.size();
  }

 private:
  std::mutex mutex_;
  std::vector<std::pair<int, AppendEntriesArgs>> sent_;
};

// NOLINTNEXTLINE(bugprone-easily-swappable-parameters): (term, prev_index, prev_term) are distinct
AppendEntriesArgs Append(uint64_t term, uint64_t prev_index, uint64_t prev_term,
                         std::vector<LogEntry> entries, uint64_t leader_commit = 0) {
  return AppendEntriesArgs{term, 2, prev_index, prev_term, std::move(entries), leader_commit};
}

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

}  // namespace

// Node 0 under test, scripted peers 1 and 2.
class RaftHardeningTest : public ::testing::Test {
 protected:
  void SetUp() override {
    static std::atomic<int> counter{0};
    dir_ = std::filesystem::temp_directory_path() /
           ("kvstore_raft_hard_" + std::to_string(getpid()) + "_" + std::to_string(counter++));
    std::filesystem::create_directories(dir_);
  }
  void TearDown() override {
    node_.reset();
    std::filesystem::remove_all(dir_);
  }

  std::unique_ptr<RaftNode> MakeNode() {
    return std::make_unique<RaftNode>(0, std::vector<int>{1, 2}, transport_,
                                      dir_ / std::to_string(nodes_made_++), kFast);
  }

  // Starts node_ and waits until it is leader.
  void StartAsLeader() {
    node_ = MakeNode();
    node_->Start();
    ASSERT_TRUE(WaitFor([&] { return node_->GetRole() == Role::kLeader; }));
  }

  // Follower with log a, b (term 2), nothing committed.
  std::unique_ptr<RaftNode> FollowerWithTwoEntries() {
    auto node = MakeNode();
    EXPECT_TRUE(node->HandleAppendEntries(Append(2, 0, 0, {{1, "a"}, {2, "b"}})).success);
    return node;
  }

  static void ExpectCommitWithinLog(const RaftNode& node) {
    EXPECT_LE(node.CommitIndex(), node.LastLogIndex());
  }

  ScriptedTransport transport_;
  std::filesystem::path dir_;
  std::unique_ptr<RaftNode> node_;
  int nodes_made_ = 0;
};

TEST_F(RaftHardeningTest, HugeConflictIndexIsClampedToLastLogIndexPlusOne) {
  std::atomic<uint64_t> conflict{1000000};
  transport_.on_append = [&](int, const AppendEntriesArgs& args) {
    return AppendEntriesReply{args.term, false, conflict.load()};
  };
  StartAsLeader();
  for (int i = 0; i < 5; ++i) {
    ASSERT_TRUE(node_->Propose("c" + std::to_string(i)).has_value());
  }
  std::this_thread::sleep_for(300ms);
  conflict = kMax;
  std::size_t before = transport_.SentCount();
  std::this_thread::sleep_for(300ms);

  EXPECT_GT(transport_.SentCount(), before);
  EXPECT_EQ(node_->LastLogIndex(), 5U);
  for (const auto& sent : transport_.Sent()) {
    EXPECT_LE(sent.second.prev_log_index, 5U);
  }
  ExpectCommitWithinLog(*node_);
}

TEST_F(RaftHardeningTest, ForgedEntryNeverTruncatesCommittedLog) {
  node_ = MakeNode();
  ASSERT_TRUE(
      node_->HandleAppendEntries(Append(1, 0, 0, {{1, "a"}, {1, "b"}, {1, "c"}, {1, "d"}}, 4))
          .success);
  ASSERT_EQ(node_->CommitIndex(), 4U);
  const std::vector<AppendEntriesArgs> forged = {
      Append(1, 0, 0, {{7, "evil"}}),  // entry term above the message term
      Append(8, 0, 0, {{7, "evil"}}),  // valid terms, but conflicts at committed index 1
      Append(8, 1, 1, {{7, "evil"}}),  // conflicts at committed index 2
  };
  for (const auto& args : forged) {
    SCOPED_TRACE(args.term);
    EXPECT_FALSE(node_->HandleAppendEntries(args).success);
    EXPECT_EQ(node_->LastLogIndex(), 4U);
    EXPECT_EQ(node_->CommitIndex(), 4U);
    auto entry = node_->EntryAt(2);
    EXPECT_TRUE(entry.has_value() && entry->term == 1 && entry->command == "b");
    ExpectCommitWithinLog(*node_);
  }
}

TEST_F(RaftHardeningTest, InvalidEntryTermsAreRejectedAndChangeNothing) {
  const std::vector<AppendEntriesArgs> bad = {
      Append(2, 2, 2, {{3, "x"}}, 9),            // entry term > message term
      Append(2, 2, 2, {{0, "x"}}, 9),            // zero term
      Append(3, 2, 2, {{3, "x"}, {2, "y"}}, 9),  // decreasing within the message
      Append(3, 2, 2, {{1, "x"}}, 9),            // below the log tail's term
  };
  for (std::size_t i = 0; i < bad.size(); ++i) {
    SCOPED_TRACE(i);
    auto node = FollowerWithTwoEntries();
    EXPECT_FALSE(node->HandleAppendEntries(bad[i]).success);
    EXPECT_EQ(node->LastLogIndex(), 2U);
    EXPECT_EQ(node->CommitIndex(), 0U);
    auto entry = node->EntryAt(2);
    EXPECT_TRUE(entry.has_value() && entry->term == 2 && entry->command == "b");
    ExpectCommitWithinLog(*node);
  }
}

TEST_F(RaftHardeningTest, TermNeverWrapsAtUint64Max) {
  node_ = MakeNode();
  ASSERT_TRUE(node_->HandleRequestVote(RequestVoteArgs{kMax, 1, 0, 0}).granted);
  ASSERT_EQ(node_->Term(), kMax);
  node_->Start();
  auto end = std::chrono::steady_clock::now() + 1s;
  while (std::chrono::steady_clock::now() < end) {
    ASSERT_EQ(node_->Term(), kMax);
    ASSERT_NE(node_->GetRole(), Role::kLeader);
    std::this_thread::sleep_for(5ms);
  }
}

TEST_F(RaftHardeningTest, ReplicationBatchesStayWithinByteBudget) {
  constexpr std::size_t kEntryBytes = std::size_t{400} * 1024;
  constexpr uint64_t kEntries = 6;
  std::atomic<bool> reachable{false};
  std::array<std::atomic<uint64_t>, 3> match{};
  transport_.on_append = [&](int peer,
                             const AppendEntriesArgs& args) -> std::optional<AppendEntriesReply> {
    auto& last = match.at(static_cast<std::size_t>(peer));
    if (!reachable) {
      return std::nullopt;
    }
    if (args.prev_log_index > last) {
      return AppendEntriesReply{args.term, false, last + 1};
    }
    last = std::max<uint64_t>(last, args.prev_log_index + args.entries.size());
    return AppendEntriesReply{args.term, true, last};
  };
  StartAsLeader();
  for (uint64_t i = 0; i < kEntries; ++i) {
    ASSERT_TRUE(node_->Propose(std::string(kEntryBytes, 'x')).has_value());
  }
  reachable = true;

  EXPECT_TRUE(WaitFor([&] { return match.at(1) == kEntries && node_->CommitIndex() == kEntries; }));
  for (const auto& sent : transport_.Sent()) {
    std::size_t bytes = 0;
    for (const auto& entry : sent.second.entries) {
      bytes += entry.command.size();
    }
    EXPECT_TRUE(bytes <= kvstore::kMaxBatchBytes || sent.second.entries.size() == 1)
        << bytes << " bytes in " << sent.second.entries.size() << " entries";
  }
  ExpectCommitWithinLog(*node_);
}

TEST_F(RaftHardeningTest, HugePrevLogIndexIsRejectedWithoutWrappingOrChangingTheLog) {
  const std::vector<AppendEntriesArgs> huge = {
      Append(1, kMax, 1, {{1, "a"}}),
      Append(1, kMax - 1, 1, {{1, "a"}, {1, "b"}, {1, "c"}}),
      Append(1, kMax, 1, {}),
  };
  for (std::size_t seeded = 0; seeded < 2; ++seeded) {
    for (std::size_t i = 0; i < huge.size(); ++i) {
      SCOPED_TRACE(std::to_string(seeded) + "/" + std::to_string(i));
      auto node = MakeNode();
      if (seeded == 1) {
        ASSERT_TRUE(
            node->HandleAppendEntries(Append(1, 0, 0, {{1, "a"}, {1, "b"}, {1, "c"}})).success);
      }
      uint64_t last = node->LastLogIndex();
      EXPECT_FALSE(node->HandleAppendEntries(huge[i]).success);
      EXPECT_EQ(node->LastLogIndex(), last);
      EXPECT_EQ(node->CommitIndex(), 0U);
      for (uint64_t index = 1; index <= last; ++index) {
        EXPECT_EQ(node->EntryAt(index).value_or(LogEntry{9, ""}).term, 1U);
      }
    }
  }
}
