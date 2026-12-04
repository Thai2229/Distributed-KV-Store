#include <gtest/gtest.h>
#include <unistd.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <filesystem>
#include <functional>
#include <memory>
#include <mutex>
#include <optional>
#include <set>
#include <string>
#include <thread>
#include <utility>
#include <vector>

#include "fake_network.h"
#include "kvstore/raft.h"

using kvstore::AppendEntriesArgs;
using kvstore::LogEntry;
using kvstore::RaftConfig;
using kvstore::RaftNode;
using kvstore::RequestVoteArgs;
using kvstore::Role;
using namespace std::chrono_literals;

namespace {

using Applied = std::vector<std::pair<uint64_t, std::string>>;

AppendEntriesArgs Append(uint64_t term, uint64_t prev_index, uint64_t prev_term,
                         std::vector<LogEntry> entries, uint64_t leader_commit = 0) {
  return AppendEntriesArgs{term, 1, prev_index, prev_term, std::move(entries), leader_commit};
}

RequestVoteArgs VoteFor(uint64_t term, uint64_t last_index, uint64_t last_term) {
  return {term, 2, last_index, last_term};
}

// NOLINTNEXTLINE(bugprone-easily-swappable-parameters): (index, term) are distinct
bool EntryIs(const RaftNode& node, uint64_t index, uint64_t term, const std::string& command) {
  auto entry = node.EntryAt(index);
  return entry.has_value() && entry->term == term && entry->command == command;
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

class RaftReplicationTest : public ::testing::Test {
 protected:
  void SetUp() override {
    static std::atomic<int> counter{0};
    dir_ = std::filesystem::temp_directory_path() /
           ("kvstore_raft_repl_" + std::to_string(getpid()) + "_" + std::to_string(counter++));
    std::filesystem::create_directories(dir_);
  }
  void TearDown() override {
    for (auto& node : nodes_) {
      if (node) {
        node->Stop();
      }
    }
    nodes_.clear();
    std::filesystem::remove_all(dir_);
  }

  void MakeNode(int id) {
    std::vector<int> peers;
    for (int i = 0; i < size_; ++i) {
      if (i != id) {
        peers.push_back(i);
      }
    }
    auto apply = [this, id](uint64_t index, const std::string& command) {
      std::lock_guard<std::mutex> lock(applied_mutex_);
      applied_[id].emplace_back(index, command);
    };
    nodes_[id] = std::make_unique<RaftNode>(id, peers, net_.TransportFor(id),
                                            dir_ / ("node" + std::to_string(id)), config_, apply);
    net_.Register(id, nodes_[id].get());
  }

  void MakeCluster(int size) {
    size_ = size;
    nodes_.resize(size);
    applied_.resize(size);
    for (int i = 0; i < size; ++i) {
      MakeNode(i);
    }
  }

  void StartAll() {
    for (auto& node : nodes_) {
      node->Start();
    }
  }

  // The id of the only leader among `ids`, with every node in `ids` agreeing on it; else nullopt.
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

  // Polls until `ids` agree on one leader and returns it; nullopt on timeout.
  std::optional<int> WaitForLeader(const std::vector<int>& ids) {
    std::optional<int> leader;
    WaitFor([&] {
      leader = AgreedLeader(ids);
      return leader.has_value();
    });
    return leader;
  }

  std::vector<int> AllIds() {
    std::vector<int> ids;
    ids.reserve(size_);
    for (int i = 0; i < size_; ++i) {
      ids.push_back(i);
    }
    return ids;
  }

  std::vector<int> Except(int excluded) {
    std::vector<int> ids;
    for (int id : AllIds()) {
      if (id != excluded) {
        ids.push_back(id);
      }
    }
    return ids;
  }

  Applied AppliedOn(int id) {
    std::lock_guard<std::mutex> lock(applied_mutex_);
    return applied_[id];
  }

  size_t AppliedCount(int id) {
    std::lock_guard<std::mutex> lock(applied_mutex_);
    return applied_[id].size();
  }

  bool WaitAppliedCount(const std::vector<int>& ids, size_t count) {
    return WaitFor([&] {
      for (int id : ids) {
        if (AppliedCount(id) != count) {
          return false;
        }
      }
      return true;
    });
  }

  bool WasApplied(int id, const std::string& command) {
    for (const auto& entry : AppliedOn(id)) {
      if (entry.second == command) {
        return true;
      }
    }
    return false;
  }

  // Waits for a leader among all nodes, then commits `count` commands "base0".. on it.
  int ElectAndCommitBase(size_t count) {
    StartAll();
    auto found = WaitForLeader(AllIds());
    EXPECT_TRUE(found.has_value());
    int leader = found.value_or(0);
    for (size_t i = 0; i < count; ++i) {
      EXPECT_TRUE(nodes_[leader]->Propose("base" + std::to_string(i)).has_value());
    }
    EXPECT_TRUE(WaitAppliedCount(AllIds(), count));
    return leader;
  }

  std::filesystem::path dir_;
  RaftConfig config_ = {150ms, 300ms, 30ms};
  int size_ = 0;
  FakeNetwork net_;
  std::mutex applied_mutex_;
  std::vector<Applied> applied_;
  std::vector<std::unique_ptr<RaftNode>> nodes_;
};

// Deterministic: no Start(). Node 0 plays follower.

TEST_F(RaftReplicationTest, RejectsWhenPrevLogIndexIsBeyondLog) {
  MakeCluster(3);
  auto reply = nodes_[0]->HandleAppendEntries(Append(1, 3, 1, {{1, "x"}}));
  EXPECT_FALSE(reply.success);
  EXPECT_EQ(reply.conflict_index, 1u);  // empty log: retry from last + 1
  EXPECT_EQ(nodes_[0]->LastLogIndex(), 0u);
}

TEST_F(RaftReplicationTest, TermMismatchHintsAtFirstIndexOfFollowersConflictingTerm) {
  MakeCluster(3);
  ASSERT_TRUE(
      nodes_[0]->HandleAppendEntries(Append(1, 0, 0, {{1, "a"}, {1, "b"}, {1, "c"}})).success);
  auto reply = nodes_[0]->HandleAppendEntries(Append(2, 3, 2, {{2, "x"}}));
  EXPECT_FALSE(reply.success);
  EXPECT_EQ(reply.conflict_index, 1u);  // follower's term-1 run starts at index 1
  EXPECT_EQ(nodes_[0]->LastLogIndex(), 3u);
  EXPECT_TRUE(EntryIs(*nodes_[0], 3, 1, "c"));
}

TEST_F(RaftReplicationTest, ConflictHintSkipsFollowersWholeTermRunNotLeadersTerm) {
  MakeCluster(3);
  ASSERT_TRUE(nodes_[0]
                  ->HandleAppendEntries(
                      Append(3, 0, 0, {{1, "a"}, {2, "b"}, {2, "c"}, {3, "d"}, {3, "e"}, {3, "f"}}))
                  .success);
  auto reply = nodes_[0]->HandleAppendEntries(Append(4, 6, 4, {}));
  EXPECT_FALSE(reply.success);
  EXPECT_EQ(reply.conflict_index, 4u);  // first index of the follower's term-3 run
}

TEST_F(RaftReplicationTest, ConflictHintUsesFollowersTermNotLeadersTerm) {
  MakeCluster(3);
  ASSERT_TRUE(
      nodes_[0]->HandleAppendEntries(Append(2, 0, 0, {{1, "a"}, {2, "b"}, {2, "c"}})).success);
  auto reply = nodes_[0]->HandleAppendEntries(Append(3, 3, 3, {}));
  EXPECT_FALSE(reply.success);
  EXPECT_EQ(reply.conflict_index, 2u);  // the follower's term-2 run starts at index 2
}

TEST_F(RaftReplicationTest, NewLeaderWithStalePrevTermAdoptsTermAndGetsUsableHint) {
  MakeCluster(3);
  ASSERT_TRUE(nodes_[0]->HandleAppendEntries(Append(3, 0, 0, {{1, "a"}, {3, "b"}})).success);
  auto reply = nodes_[0]->HandleAppendEntries(Append(4, 2, 2, {{2, "y"}}));
  EXPECT_FALSE(reply.success);
  EXPECT_EQ(reply.term, 4u);
  EXPECT_EQ(nodes_[0]->Term(), 4u);
  EXPECT_EQ(nodes_[0]->LeaderId(), 1);
  EXPECT_GE(reply.conflict_index, 1u);
  EXPECT_LE(reply.conflict_index, 2u);

  EXPECT_TRUE(nodes_[0]->HandleAppendEntries(Append(4, 1, 1, {{2, "x"}, {2, "y"}})).success);
  EXPECT_EQ(nodes_[0]->LastLogIndex(), 3u);
  EXPECT_TRUE(EntryIs(*nodes_[0], 1, 1, "a"));
  EXPECT_TRUE(EntryIs(*nodes_[0], 2, 2, "x"));
  EXPECT_TRUE(EntryIs(*nodes_[0], 3, 2, "y"));
}

TEST_F(RaftReplicationTest, ConflictHintForSingleEntryTermRunIsThatIndex) {
  MakeCluster(3);
  ASSERT_TRUE(
      nodes_[0]->HandleAppendEntries(Append(3, 0, 0, {{1, "a"}, {2, "b"}, {3, "c"}})).success);
  auto reply = nodes_[0]->HandleAppendEntries(Append(4, 3, 4, {}));
  EXPECT_FALSE(reply.success);
  EXPECT_EQ(reply.conflict_index, 3u);
}

TEST_F(RaftReplicationTest, StaleTermAppendEntriesIsRejectedAndChangesNothing) {
  MakeCluster(3);
  ASSERT_TRUE(nodes_[0]->HandleAppendEntries(Append(3, 0, 0, {{3, "a"}}, 1)).success);
  auto reply = nodes_[0]->HandleAppendEntries(Append(2, 0, 0, {{2, "x"}, {2, "y"}}, 2));
  EXPECT_FALSE(reply.success);
  EXPECT_EQ(reply.term, 3u);
  EXPECT_EQ(nodes_[0]->Term(), 3u);
  EXPECT_EQ(nodes_[0]->LastLogIndex(), 1u);
  EXPECT_EQ(nodes_[0]->CommitIndex(), 1u);
  EXPECT_TRUE(EntryIs(*nodes_[0], 1, 3, "a"));
}

TEST_F(RaftReplicationTest, AppendsEntriesAndReportsLastIndex) {
  MakeCluster(3);
  auto first = nodes_[0]->HandleAppendEntries(Append(1, 0, 0, {{1, "a"}, {1, "b"}}));
  EXPECT_TRUE(first.success);
  EXPECT_EQ(first.conflict_index, 2u);
  auto second = nodes_[0]->HandleAppendEntries(Append(1, 2, 1, {{1, "c"}}));
  EXPECT_TRUE(second.success);
  EXPECT_EQ(second.conflict_index, 3u);
  EXPECT_EQ(nodes_[0]->LastLogIndex(), 3u);
  EXPECT_TRUE(EntryIs(*nodes_[0], 1, 1, "a"));
  EXPECT_TRUE(EntryIs(*nodes_[0], 3, 1, "c"));
  EXPECT_EQ(nodes_[0]->EntryAt(0), std::nullopt);
  EXPECT_EQ(nodes_[0]->EntryAt(4), std::nullopt);
}

TEST_F(RaftReplicationTest, ConflictingSuffixIsTruncatedAndReplaced) {
  MakeCluster(3);
  ASSERT_TRUE(
      nodes_[0]->HandleAppendEntries(Append(1, 0, 0, {{1, "a"}, {1, "b"}, {1, "c"}})).success);
  auto reply = nodes_[0]->HandleAppendEntries(Append(2, 1, 1, {{2, "x"}}));
  EXPECT_TRUE(reply.success);
  EXPECT_EQ(nodes_[0]->LastLogIndex(), 2u);
  EXPECT_TRUE(EntryIs(*nodes_[0], 1, 1, "a"));
  EXPECT_TRUE(EntryIs(*nodes_[0], 2, 2, "x"));
  EXPECT_EQ(nodes_[0]->EntryAt(3), std::nullopt);
}

TEST_F(RaftReplicationTest, DuplicateAppendEntriesDoesNotTruncateLaterEntries) {
  MakeCluster(3);
  ASSERT_TRUE(
      nodes_[0]->HandleAppendEntries(Append(1, 0, 0, {{1, "a"}, {1, "b"}, {1, "c"}})).success);
  auto older = nodes_[0]->HandleAppendEntries(Append(1, 0, 0, {{1, "a"}}));
  EXPECT_TRUE(older.success);
  EXPECT_EQ(nodes_[0]->LastLogIndex(), 3u);
  EXPECT_TRUE(EntryIs(*nodes_[0], 3, 1, "c"));
  auto heartbeat = nodes_[0]->HandleAppendEntries(Append(1, 1, 1, {}));
  EXPECT_TRUE(heartbeat.success);
  EXPECT_EQ(nodes_[0]->LastLogIndex(), 3u);
}

TEST_F(RaftReplicationTest, LeaderCommitAdvancesCommitButNeverBeyondLastNewEntry) {
  MakeCluster(3);
  nodes_[0]->HandleAppendEntries(Append(1, 0, 0, {{1, "a"}, {1, "b"}}, 5));
  EXPECT_EQ(nodes_[0]->CommitIndex(), 2u);  // min(5, index of last new entry)

  nodes_[0]->HandleAppendEntries(Append(1, 2, 1, {{1, "c"}, {1, "d"}}, 3));
  EXPECT_EQ(nodes_[0]->CommitIndex(), 3u);

  // Heartbeat that only vouches for the prefix up to index 3: log has 4, leader_commit says 4.
  nodes_[0]->HandleAppendEntries(Append(1, 3, 1, {}, 4));
  EXPECT_EQ(nodes_[0]->CommitIndex(), 3u);  // last new entry is prev_log_index == 3

  // A lower leader_commit never moves commit backwards.
  nodes_[0]->HandleAppendEntries(Append(1, 3, 1, {}, 1));
  EXPECT_EQ(nodes_[0]->CommitIndex(), 3u);
}

TEST_F(RaftReplicationTest, DeniesVoteToCandidateWithOlderLastLogTerm) {
  MakeCluster(3);
  ASSERT_TRUE(nodes_[0]->HandleAppendEntries(Append(2, 0, 0, {{1, "a"}, {2, "b"}})).success);
  auto reply = nodes_[0]->HandleRequestVote(VoteFor(3, 9, 1));  // longer log, older last term
  EXPECT_FALSE(reply.granted);
  EXPECT_EQ(reply.term, 3u);
}

TEST_F(RaftReplicationTest, DeniesVoteToCandidateWithSameLastTermButShorterLog) {
  MakeCluster(3);
  ASSERT_TRUE(
      nodes_[0]->HandleAppendEntries(Append(2, 0, 0, {{1, "a"}, {2, "b"}, {2, "c"}})).success);
  EXPECT_FALSE(nodes_[0]->HandleRequestVote(VoteFor(3, 2, 2)).granted);
}

TEST_F(RaftReplicationTest, GrantsVoteToCandidateAtLeastAsUpToDate) {
  MakeCluster(3);
  ASSERT_TRUE(nodes_[0]->HandleAppendEntries(Append(2, 0, 0, {{1, "a"}, {2, "b"}})).success);
  EXPECT_TRUE(nodes_[0]->HandleRequestVote(VoteFor(3, 2, 2)).granted);  // identical log
  EXPECT_TRUE(nodes_[0]->HandleRequestVote(VoteFor(4, 5, 2)).granted);  // same term, longer
  EXPECT_TRUE(nodes_[0]->HandleRequestVote(VoteFor(5, 1, 3)).granted);  // newer last term, shorter
}

TEST_F(RaftReplicationTest, AcceptedEntriesAndTermSurviveRestart) {
  MakeCluster(3);
  ASSERT_TRUE(nodes_[0]->HandleAppendEntries(Append(2, 0, 0, {{1, "a"}, {2, "b"}})).success);
  nodes_[0].reset();
  MakeNode(0);
  EXPECT_EQ(nodes_[0]->Term(), 2u);
  EXPECT_EQ(nodes_[0]->LastLogIndex(), 2u);
  EXPECT_TRUE(EntryIs(*nodes_[0], 1, 1, "a"));
  EXPECT_TRUE(EntryIs(*nodes_[0], 2, 2, "b"));
  EXPECT_EQ(nodes_[0]->EntryAt(3), std::nullopt);
}

TEST_F(RaftReplicationTest, VoteAndLogSurviveRestartTogether) {
  MakeCluster(3);
  ASSERT_TRUE(nodes_[0]->HandleAppendEntries(Append(1, 0, 0, {{1, "a"}, {1, "b"}})).success);
  ASSERT_TRUE(nodes_[0]->HandleRequestVote(VoteFor(4, 2, 1)).granted);
  nodes_[0].reset();
  MakeNode(0);
  EXPECT_EQ(nodes_[0]->Term(), 4u);
  EXPECT_EQ(nodes_[0]->LastLogIndex(), 2u);
  EXPECT_FALSE(nodes_[0]->HandleRequestVote(RequestVoteArgs{4, 1, 2, 1}).granted);
  EXPECT_TRUE(nodes_[0]->HandleRequestVote(VoteFor(4, 2, 1)).granted);
}

TEST_F(RaftReplicationTest, TruncatedSuffixStaysTruncatedAfterRestart) {
  MakeCluster(3);
  ASSERT_TRUE(
      nodes_[0]->HandleAppendEntries(Append(1, 0, 0, {{1, "a"}, {1, "b"}, {1, "c"}})).success);
  ASSERT_TRUE(nodes_[0]->HandleAppendEntries(Append(2, 1, 1, {{2, "x"}})).success);
  nodes_[0].reset();
  MakeNode(0);
  EXPECT_EQ(nodes_[0]->LastLogIndex(), 2u);
  EXPECT_TRUE(EntryIs(*nodes_[0], 1, 1, "a"));
  EXPECT_TRUE(EntryIs(*nodes_[0], 2, 2, "x"));
  EXPECT_EQ(nodes_[0]->EntryAt(3), std::nullopt);
}

TEST_F(RaftReplicationTest, TornLogTailIsDroppedOnRecovery) {
  MakeCluster(3);
  ASSERT_TRUE(
      nodes_[0]->HandleAppendEntries(Append(1, 0, 0, {{1, "a"}, {1, "b"}, {1, "c"}})).success);
  nodes_[0].reset();
  auto log_path = dir_ / "node0.log";
  std::filesystem::resize_file(log_path, std::filesystem::file_size(log_path) - 3);
  MakeNode(0);
  EXPECT_EQ(nodes_[0]->LastLogIndex(), 2u);
  EXPECT_TRUE(EntryIs(*nodes_[0], 2, 1, "b"));
  EXPECT_EQ(nodes_[0]->EntryAt(3), std::nullopt);
}

TEST_F(RaftReplicationTest, LeaderDoesNotCommitOlderTermEntryByCountingReplicas) {
  MakeCluster(3);
  ASSERT_TRUE(nodes_[0]->HandleAppendEntries(Append(1, 0, 0, {{1, "old"}})).success);
  nodes_[0]->Start();  // peers are never started: they only answer RPCs
  ASSERT_TRUE(WaitFor([&] { return nodes_[0]->GetRole() == Role::kLeader; }));
  ASSERT_TRUE(WaitFor([&] {
    return nodes_[1]->LastLogIndex() == 1 && nodes_[2]->LastLogIndex() == 1;
  }));  // the term-1 entry is on a majority
  std::this_thread::sleep_for(200ms);
  EXPECT_EQ(nodes_[0]->CommitIndex(), 0u);

  ASSERT_TRUE(nodes_[0]->Propose("new").has_value());
  EXPECT_TRUE(WaitFor([&] { return nodes_[0]->CommitIndex() == 2; }));
}

// Timing tests.

TEST_F(RaftReplicationTest, ProposeOnLeaderIsAppliedOnAllNodesInOrder) {
  MakeCluster(3);
  StartAll();
  auto found = WaitForLeader(AllIds());
  ASSERT_TRUE(found.has_value());
  int leader = found.value_or(-1);

  Applied expected;
  for (uint64_t i = 1; i <= 10; ++i) {
    std::string command = "cmd" + std::to_string(i);
    auto index = nodes_[leader]->Propose(command);
    ASSERT_TRUE(index.has_value());
    EXPECT_EQ(index.value_or(0), i);
    expected.emplace_back(i, command);
  }
  ASSERT_TRUE(WaitAppliedCount(AllIds(), expected.size()));
  for (int id : AllIds()) {
    EXPECT_EQ(AppliedOn(id), expected) << "node " << id;
  }
}

TEST_F(RaftReplicationTest, ProposeOnFollowerReturnsNullopt) {
  MakeCluster(3);
  StartAll();
  auto found = WaitForLeader(AllIds());
  ASSERT_TRUE(found.has_value());
  int follower = (found.value_or(0) + 1) % 3;
  EXPECT_EQ(nodes_[follower]->Propose("x"), std::nullopt);
  EXPECT_EQ(nodes_[follower]->LastLogIndex(), 0u);
}

TEST_F(RaftReplicationTest, IsolatedFollowerCatchesUpAcrossManyBatchesAfterHeal) {
  MakeCluster(3);
  StartAll();
  auto found = WaitForLeader(AllIds());
  ASSERT_TRUE(found.has_value());
  int leader = found.value_or(-1);
  int lagging = (leader + 1) % 3;
  net_.Isolate(lagging);

  Applied expected;
  for (uint64_t i = 1; i <= 200; ++i) {  // more than the leader's 64-entry batch
    std::string command = "cmd" + std::to_string(i);
    ASSERT_TRUE(nodes_[leader]->Propose(command).has_value());
    expected.emplace_back(i, command);
  }
  ASSERT_TRUE(WaitAppliedCount(Except(lagging), expected.size()));
  EXPECT_EQ(AppliedCount(lagging), 0u);

  net_.Heal(lagging);
  ASSERT_TRUE(WaitAppliedCount(AllIds(), expected.size()));
  for (int id : AllIds()) {
    EXPECT_EQ(AppliedOn(id), expected) << "node " << id;
  }
}

TEST_F(RaftReplicationTest, IsolatedLeaderEntryIsNeverAppliedAndIsOverwrittenAfterHeal) {
  MakeCluster(3);
  int old_leader = ElectAndCommitBase(1);
  net_.Isolate(old_leader);
  for (uint64_t i = 2; i <= 6; ++i) {
    auto stale = nodes_[old_leader]->Propose("stale");
    ASSERT_TRUE(stale.has_value());
    EXPECT_EQ(stale.value_or(0), i);
  }

  std::vector<int> others = Except(old_leader);
  auto next = WaitForLeader(others);
  ASSERT_TRUE(next.has_value());
  int new_leader = next.value_or(-1);
  Applied expected = {{1, "base0"}};
  for (uint64_t i = 2; i <= 4; ++i) {
    std::string command = "new" + std::to_string(i);
    ASSERT_TRUE(nodes_[new_leader]->Propose(command).has_value());
    expected.emplace_back(i, command);
  }
  ASSERT_TRUE(WaitAppliedCount(others, expected.size()));

  // The stale entry must stay unapplied everywhere while the old leader is cut off.
  auto end = std::chrono::steady_clock::now() + 500ms;
  while (std::chrono::steady_clock::now() < end) {
    for (int id : AllIds()) {
      ASSERT_FALSE(WasApplied(id, "stale")) << "node " << id;
    }
    ASSERT_EQ(AppliedCount(old_leader), 1u);
    std::this_thread::sleep_for(10ms);
  }

  net_.Heal(old_leader);
  ASSERT_TRUE(WaitAppliedCount(AllIds(), expected.size()));
  for (int id : AllIds()) {
    EXPECT_EQ(AppliedOn(id), expected) << "node " << id;
    EXPECT_FALSE(WasApplied(id, "stale")) << "node " << id;
  }
  for (uint64_t index = 1; index <= 4; ++index) {
    for (int id : others) {
      auto want = nodes_[new_leader]->EntryAt(index);
      auto got = nodes_[id]->EntryAt(index);
      EXPECT_TRUE(want.has_value() && got.has_value() && got->term == want->term &&
                  got->command == want->command);
    }
    auto want = nodes_[new_leader]->EntryAt(index);
    EXPECT_TRUE(want.has_value() && EntryIs(*nodes_[old_leader], index, want->term, want->command));
  }
  for (int id : AllIds()) {
    EXPECT_EQ(nodes_[id]->LastLogIndex(), 4u) << "node " << id;
  }
}

TEST_F(RaftReplicationTest, ConcurrentProposesAreAppliedExactlyOnceInSameOrder) {
  constexpr int kThreads = 8;
  constexpr int kPerThread = 50;
  config_.election_timeout_min = 300ms;  // wide timeouts: a loaded machine must not lose leadership
  config_.election_timeout_max = 600ms;
  config_.heartbeat_interval = 50ms;
  MakeCluster(3);
  StartAll();
  auto found = WaitForLeader(AllIds());
  ASSERT_TRUE(found.has_value());
  int leader = found.value_or(-1);

  std::mutex result_mutex;
  std::vector<std::pair<uint64_t, std::string>> proposed;
  std::atomic<int> failures{0};
  std::vector<std::thread> threads;
  threads.reserve(kThreads);
  for (int t = 0; t < kThreads; ++t) {
    threads.emplace_back([&, t] {
      for (int i = 0; i < kPerThread; ++i) {
        std::string command = "t" + std::to_string(t) + "-" + std::to_string(i);
        auto index = nodes_[leader]->Propose(command);
        if (!index.has_value()) {
          ++failures;
          continue;
        }
        std::lock_guard<std::mutex> lock(result_mutex);
        proposed.emplace_back(index.value_or(0), command);
      }
    });
  }
  for (auto& thread : threads) {
    thread.join();
  }
  ASSERT_EQ(failures.load(), 0);

  constexpr size_t kTotal = static_cast<size_t>(kThreads) * kPerThread;
  std::sort(proposed.begin(), proposed.end());
  ASSERT_EQ(proposed.size(), kTotal);
  for (size_t i = 0; i < kTotal; ++i) {
    ASSERT_EQ(proposed[i].first, i + 1);  // indices are unique and contiguous
  }
  ASSERT_TRUE(WaitAppliedCount(AllIds(), kTotal));
  for (int id : AllIds()) {
    EXPECT_EQ(AppliedOn(id), proposed) << "node " << id;
  }
}

TEST_F(RaftReplicationTest, RestartReappliesCommittedEntriesAndContinuesIndices) {
  MakeCluster(3);
  ElectAndCommitBase(5);
  Applied expected = AppliedOn(0);
  ASSERT_EQ(expected.size(), 5u);

  for (auto& node : nodes_) {
    node->Stop();
  }
  for (int id : AllIds()) {
    nodes_[id].reset();
  }
  {
    std::lock_guard<std::mutex> lock(applied_mutex_);
    for (auto& applied : applied_) {
      applied.clear();
    }
  }
  for (int id : AllIds()) {
    MakeNode(id);
  }
  StartAll();
  auto found = WaitForLeader(AllIds());
  ASSERT_TRUE(found.has_value());
  int leader = found.value_or(-1);

  // A leader may only commit earlier-term entries together with one from its own term.
  auto index = nodes_[leader]->Propose("after");
  ASSERT_TRUE(index.has_value());
  EXPECT_EQ(index.value_or(0), 6u);
  expected.emplace_back(6, "after");
  ASSERT_TRUE(WaitAppliedCount(AllIds(), expected.size()));
  for (int id : AllIds()) {
    EXPECT_EQ(AppliedOn(id), expected) << "node " << id;
  }
}
