#include <gtest/gtest.h>
#include <unistd.h>

#include <atomic>
#include <chrono>
#include <filesystem>
#include <functional>
#include <memory>
#include <optional>
#include <string>
#include <thread>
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

RequestVoteArgs Vote(uint64_t term, int candidate) { return {term, candidate, 0, 0}; }

RequestVoteArgs PreVote(uint64_t term, int candidate, uint64_t last_index = 0,
                        uint64_t last_term = 0) {
  return {term, candidate, last_index, last_term, true};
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

class RaftPreVoteTest : public ::testing::Test {
 protected:
  void SetUp() override {
    static std::atomic<int> counter{0};
    dir_ = std::filesystem::temp_directory_path() /
           ("kvstore_prevote_" + std::to_string(getpid()) + "_" + std::to_string(counter++));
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
    RaftConfig config;
    config.election_timeout_min = 150ms;
    config.election_timeout_max = 300ms;
    config.heartbeat_interval = 30ms;
    nodes_[id] = std::make_unique<RaftNode>(id, peers, net_.TransportFor(id),
                                            dir_ / ("node" + std::to_string(id)), config);
    net_.Register(id, nodes_[id].get());
  }

  void MakeCluster(int size) {
    size_ = size;
    nodes_.resize(size);
    for (int i = 0; i < size; ++i) {
      MakeNode(i);
    }
  }

  void StartAll() {
    for (auto& node : nodes_) {
      node->Start();
    }
  }

  std::vector<int> AllIds() {
    std::vector<int> ids;
    for (int i = 0; i < size_; ++i) {
      ids.push_back(i);
    }
    return ids;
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

  std::optional<int> WaitForLeader(const std::vector<int>& ids) {
    std::optional<int> leader;
    WaitFor([&] {
      leader = AgreedLeader(ids);
      return leader.has_value();
    });
    return leader;
  }

  // Node 0 as a follower at `term` that has heard from leader 1, with the leader contact old
  // enough that stickiness no longer applies.
  void IdleFollowerAtTerm(uint64_t term) {
    MakeCluster(3);
    ASSERT_TRUE(nodes_[0]->HandleAppendEntries(AppendEntriesArgs{term, 1}).success);
    std::this_thread::sleep_for(350ms);
  }

  std::filesystem::path dir_;
  int size_ = 0;
  FakeNetwork net_;
  std::vector<std::unique_ptr<RaftNode>> nodes_;
};

// Deterministic: no Start().

TEST_F(RaftPreVoteTest, PreVoteChangesNoState) {
  IdleFollowerAtTerm(3);
  auto reply = nodes_[0]->HandleRequestVote(PreVote(4, 2));
  EXPECT_TRUE(reply.granted);
  EXPECT_EQ(reply.term, 3u);
  EXPECT_EQ(nodes_[0]->Term(), 3u);
  EXPECT_EQ(nodes_[0]->GetRole(), Role::kFollower);
  EXPECT_EQ(nodes_[0]->LeaderId(), std::optional<int>(1));

  // voted_for is still free: a real vote at the same term goes to another candidate.
  auto real = nodes_[0]->HandleRequestVote(Vote(3, 2));
  EXPECT_TRUE(real.granted);
  EXPECT_EQ(real.term, 3u);
}

TEST_F(RaftPreVoteTest, PreVoteDoesNotConsumeOrBlockVote) {
  IdleFollowerAtTerm(3);
  EXPECT_TRUE(nodes_[0]->HandleRequestVote(Vote(3, 1)).granted);
  // Already voted for 1; a pre-vote from 2 for the next term is still answered on its own merits
  // and must not overwrite the vote.
  nodes_[0]->HandleRequestVote(PreVote(4, 2));
  EXPECT_FALSE(nodes_[0]->HandleRequestVote(Vote(3, 2)).granted);
  EXPECT_TRUE(nodes_[0]->HandleRequestVote(Vote(3, 1)).granted);
}

TEST_F(RaftPreVoteTest, PreVoteIsNotPersisted) {
  IdleFollowerAtTerm(3);
  EXPECT_TRUE(nodes_[0]->HandleRequestVote(PreVote(9, 2)).granted);
  nodes_[0].reset();
  MakeNode(0);
  EXPECT_EQ(nodes_[0]->Term(), 3u);
  EXPECT_TRUE(nodes_[0]->HandleRequestVote(Vote(3, 2)).granted);
}

TEST_F(RaftPreVoteTest, PreVoteDeniedAfterRecentLeaderContactGrantedAfterTimeout) {
  MakeCluster(3);
  ASSERT_TRUE(nodes_[0]->HandleAppendEntries(AppendEntriesArgs{1, 1}).success);
  auto denied = nodes_[0]->HandleRequestVote(PreVote(2, 2));
  EXPECT_FALSE(denied.granted);
  EXPECT_EQ(denied.term, 1u);
  EXPECT_EQ(nodes_[0]->Term(), 1u);

  std::this_thread::sleep_for(350ms);  // > election_timeout_max with no heartbeats
  EXPECT_TRUE(nodes_[0]->HandleRequestVote(PreVote(2, 2)).granted);
}

TEST_F(RaftPreVoteTest, PreVoteDeniedWhenCandidateLogBehind) {
  MakeCluster(3);
  AppendEntriesArgs append{1, 1};
  append.entries = {LogEntry{1, "a"}, LogEntry{1, "b"}};
  ASSERT_TRUE(nodes_[0]->HandleAppendEntries(append).success);
  std::this_thread::sleep_for(350ms);

  EXPECT_FALSE(nodes_[0]->HandleRequestVote(PreVote(2, 2, 0, 0)).granted);  // empty log
  EXPECT_FALSE(nodes_[0]->HandleRequestVote(PreVote(2, 2, 1, 1)).granted);  // shorter log
  EXPECT_TRUE(nodes_[0]->HandleRequestVote(PreVote(2, 2, 2, 1)).granted);   // equal log
  EXPECT_TRUE(nodes_[0]->HandleRequestVote(PreVote(2, 2, 1, 2)).granted);   // newer last term
  EXPECT_EQ(nodes_[0]->Term(), 1u);
}

TEST_F(RaftPreVoteTest, PreVoteDeniedWhenTermNotAboveCurrent) {
  IdleFollowerAtTerm(5);
  auto equal = nodes_[0]->HandleRequestVote(PreVote(5, 2));
  EXPECT_FALSE(equal.granted);
  EXPECT_EQ(equal.term, 5u);
  EXPECT_FALSE(nodes_[0]->HandleRequestVote(PreVote(4, 2)).granted);
  EXPECT_FALSE(nodes_[0]->HandleRequestVote(PreVote(0, 2)).granted);
  EXPECT_EQ(nodes_[0]->Term(), 5u);
}

// Timing tests.

TEST_F(RaftPreVoteTest, LeaderDeniesPreVotes) {
  MakeCluster(3);
  StartAll();
  auto found = WaitForLeader(AllIds());
  ASSERT_TRUE(found.has_value());
  int leader = found.value_or(-1);
  uint64_t term = nodes_[leader]->Term();
  auto reply = nodes_[leader]->HandleRequestVote(PreVote(term + 1, (leader + 1) % 3, 100, 100));
  EXPECT_FALSE(reply.granted);
  EXPECT_EQ(reply.term, term);
  EXPECT_EQ(nodes_[leader]->GetRole(), Role::kLeader);
  EXPECT_EQ(nodes_[leader]->Term(), term);
}

TEST_F(RaftPreVoteTest, PartitionedFollowerDoesNotInflateTermOrDeposeLeader) {
  MakeCluster(3);
  StartAll();
  auto found = WaitForLeader(AllIds());
  ASSERT_TRUE(found.has_value());
  int leader = found.value_or(-1);
  int isolated = (leader + 1) % 3;
  uint64_t term = nodes_[leader]->Term();

  net_.Isolate(isolated);
  std::this_thread::sleep_for(3s);  // ~10+ election timeouts
  EXPECT_EQ(nodes_[isolated]->Term(), term);
  EXPECT_EQ(nodes_[isolated]->GetRole(), Role::kFollower);

  net_.Heal(isolated);
  auto end = std::chrono::steady_clock::now() + 1500ms;
  while (std::chrono::steady_clock::now() < end) {
    ASSERT_EQ(nodes_[leader]->GetRole(), Role::kLeader);
    ASSERT_EQ(nodes_[leader]->Term(), term);
    std::this_thread::sleep_for(10ms);
  }
  EXPECT_EQ(nodes_[isolated]->Term(), term);
  EXPECT_EQ(nodes_[isolated]->LeaderId(), std::optional<int>(leader));
  EXPECT_EQ(AgreedLeader(AllIds()), std::optional<int>(leader));
}

TEST_F(RaftPreVoteTest, RestartedFollowerKeepsLeaderAndTerm) {
  MakeCluster(3);
  StartAll();
  auto found = WaitForLeader(AllIds());
  ASSERT_TRUE(found.has_value());
  int leader = found.value_or(-1);
  int follower = (leader + 1) % 3;
  uint64_t term = nodes_[leader]->Term();

  for (int round = 0; round < 3; ++round) {
    nodes_[follower]->Stop();
    nodes_[follower].reset();
    // Down long enough that the restarted node's first election timeout is not masked by
    // heartbeats it would otherwise get immediately.
    net_.Isolate(follower);
    MakeNode(follower);
    nodes_[follower]->Start();
    std::this_thread::sleep_for(700ms);  // several election timeouts, cut off from the cluster
    net_.Heal(follower);
    std::this_thread::sleep_for(700ms);
    ASSERT_EQ(nodes_[leader]->GetRole(), Role::kLeader);
    ASSERT_EQ(nodes_[leader]->Term(), term);
    ASSERT_EQ(nodes_[follower]->Term(), term);
  }
  EXPECT_EQ(AgreedLeader(AllIds()), std::optional<int>(leader));
}

TEST_F(RaftPreVoteTest, IsolatedNodeNeverIncreasesTerm) {
  MakeCluster(3);
  net_.Isolate(2);
  StartAll();
  auto end = std::chrono::steady_clock::now() + 1500ms;
  while (std::chrono::steady_clock::now() < end) {
    ASSERT_EQ(nodes_[2]->Term(), 0u);
    ASSERT_EQ(nodes_[2]->GetRole(), Role::kFollower);
    std::this_thread::sleep_for(5ms);
  }
}

TEST_F(RaftPreVoteTest, SingleNodeClusterStillElectsItself) {
  MakeCluster(1);
  StartAll();
  ASSERT_TRUE(WaitFor([&] { return nodes_[0]->GetRole() == Role::kLeader; }));
  EXPECT_EQ(nodes_[0]->Term(), 1u);
}

TEST_F(RaftPreVoteTest, ThreeNodesStillElectLeader) {
  MakeCluster(3);
  StartAll();
  ASSERT_TRUE(WaitForLeader(AllIds()).has_value());
}

TEST_F(RaftPreVoteTest, NewLeaderElectedAfterLeaderStops) {
  MakeCluster(3);
  StartAll();
  auto found = WaitForLeader(AllIds());
  ASSERT_TRUE(found.has_value());
  int old_leader = found.value_or(-1);
  uint64_t old_term = nodes_[old_leader]->Term();
  nodes_[old_leader]->Stop();
  net_.Isolate(old_leader);

  std::vector<int> others;
  for (int id : AllIds()) {
    if (id != old_leader) {
      others.push_back(id);
    }
  }
  auto next = WaitForLeader(others);
  ASSERT_TRUE(next.has_value());
  EXPECT_GT(nodes_[next.value_or(-1)]->Term(), old_term);
}
