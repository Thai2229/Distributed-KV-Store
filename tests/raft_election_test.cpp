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
using kvstore::RaftConfig;
using kvstore::RaftNode;
using kvstore::RequestVoteArgs;
using kvstore::Role;
using namespace std::chrono_literals;

namespace {

RequestVoteArgs Vote(uint64_t term, int candidate) { return {term, candidate, 0, 0}; }

bool WaitFor(const std::function<bool()>& pred) {
  auto deadline = std::chrono::steady_clock::now() + 5s;
  while (std::chrono::steady_clock::now() < deadline) {
    if (pred()) {
      return true;
    }
    std::this_thread::sleep_for(5ms);
  }
  return pred();
}

}  // namespace

class RaftElectionTest : public ::testing::Test {
 protected:
  void SetUp() override {
    static std::atomic<int> counter{0};
    dir_ = std::filesystem::temp_directory_path() /
           ("kvstore_raft_" + std::to_string(getpid()) + "_" + std::to_string(counter++));
    std::filesystem::create_directories(dir_);
  }
  void TearDown() override {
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
    config.election_timeout_min = 50ms;
    config.election_timeout_max = 100ms;
    config.heartbeat_interval = 20ms;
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

  std::vector<int> AllIds() {
    std::vector<int> ids;
    ids.reserve(size_);
    for (int i = 0; i < size_; ++i) {
      ids.push_back(i);
    }
    return ids;
  }

  std::filesystem::path dir_;
  int size_ = 0;
  FakeNetwork net_;
  std::vector<std::unique_ptr<RaftNode>> nodes_;
};

// Deterministic: no Start().

TEST_F(RaftElectionTest, GrantsFirstVoteThenDeniesOtherCandidateInSameTerm) {
  MakeCluster(3);
  EXPECT_TRUE(nodes_[0]->HandleRequestVote(Vote(1, 1)).granted);
  auto reply = nodes_[0]->HandleRequestVote(Vote(1, 2));
  EXPECT_FALSE(reply.granted);
  EXPECT_EQ(reply.term, 1u);
}

TEST_F(RaftElectionTest, GrantsSameCandidateAgain) {
  MakeCluster(3);
  EXPECT_TRUE(nodes_[0]->HandleRequestVote(Vote(1, 1)).granted);
  EXPECT_TRUE(nodes_[0]->HandleRequestVote(Vote(1, 1)).granted);
}

TEST_F(RaftElectionTest, RejectsLowerTermVote) {
  MakeCluster(3);
  nodes_[0]->HandleRequestVote(Vote(5, 1));
  auto reply = nodes_[0]->HandleRequestVote(Vote(4, 2));
  EXPECT_FALSE(reply.granted);
  EXPECT_EQ(reply.term, 5u);
  EXPECT_EQ(nodes_[0]->Term(), 5u);
}

TEST_F(RaftElectionTest, HigherTermUpdatesTermAndClearsVote) {
  MakeCluster(3);
  EXPECT_TRUE(nodes_[0]->HandleRequestVote(Vote(1, 1)).granted);
  auto reply = nodes_[0]->HandleRequestVote(Vote(2, 2));
  EXPECT_TRUE(reply.granted);
  EXPECT_EQ(reply.term, 2u);
  EXPECT_EQ(nodes_[0]->Term(), 2u);
  EXPECT_EQ(nodes_[0]->GetRole(), Role::kFollower);
}

TEST_F(RaftElectionTest, AppendEntriesWithLowerTermFails) {
  MakeCluster(3);
  nodes_[0]->HandleRequestVote(Vote(5, 1));
  auto reply = nodes_[0]->HandleAppendEntries(AppendEntriesArgs{4, 2});
  EXPECT_FALSE(reply.success);
  EXPECT_EQ(reply.term, 5u);
  EXPECT_EQ(nodes_[0]->LeaderId(), std::nullopt);
}

TEST_F(RaftElectionTest, AppendEntriesWithEqualOrHigherTermRecordsLeader) {
  MakeCluster(3);
  nodes_[0]->HandleRequestVote(Vote(3, 1));
  auto equal = nodes_[0]->HandleAppendEntries(AppendEntriesArgs{3, 1});
  EXPECT_TRUE(equal.success);
  EXPECT_EQ(nodes_[0]->LeaderId(), std::optional<int>(1));

  auto higher = nodes_[0]->HandleAppendEntries(AppendEntriesArgs{4, 2});
  EXPECT_TRUE(higher.success);
  EXPECT_EQ(higher.term, 4u);
  EXPECT_EQ(nodes_[0]->Term(), 4u);
  EXPECT_EQ(nodes_[0]->LeaderId(), std::optional<int>(2));
}

TEST_F(RaftElectionTest, VoteSurvivesRestart) {
  MakeCluster(3);
  EXPECT_TRUE(nodes_[0]->HandleRequestVote(Vote(7, 1)).granted);
  nodes_[0].reset();
  MakeNode(0);
  EXPECT_EQ(nodes_[0]->Term(), 7u);
  EXPECT_FALSE(nodes_[0]->HandleRequestVote(Vote(7, 2)).granted);
  EXPECT_TRUE(nodes_[0]->HandleRequestVote(Vote(7, 1)).granted);
}

TEST_F(RaftElectionTest, HigherTermSurvivesRestart) {
  MakeCluster(3);
  nodes_[0]->HandleAppendEntries(AppendEntriesArgs{9, 1});
  nodes_[0].reset();
  MakeNode(0);
  EXPECT_EQ(nodes_[0]->Term(), 9u);
}

// Timing tests.

TEST_F(RaftElectionTest, ThreeNodesElectExactlyOneLeader) {
  MakeCluster(3);
  StartAll();
  ASSERT_TRUE(WaitFor([&] { return AgreedLeader(AllIds()).has_value(); }));
}

TEST_F(RaftElectionTest, LeaderAndTermStayStable) {
  MakeCluster(3);
  StartAll();
  ASSERT_TRUE(WaitFor([&] { return AgreedLeader(AllIds()).has_value(); }));
  int leader = AgreedLeader(AllIds()).value_or(-1);
  uint64_t term = nodes_[leader]->Term();
  auto end = std::chrono::steady_clock::now() + 1s;
  while (std::chrono::steady_clock::now() < end) {
    ASSERT_EQ(nodes_[leader]->GetRole(), Role::kLeader);
    ASSERT_EQ(nodes_[leader]->Term(), term);
    std::this_thread::sleep_for(10ms);
  }
}

TEST_F(RaftElectionTest, IsolatingLeaderElectsNewLeaderWithHigherTerm) {
  MakeCluster(3);
  StartAll();
  ASSERT_TRUE(WaitFor([&] { return AgreedLeader(AllIds()).has_value(); }));
  int old_leader = AgreedLeader(AllIds()).value_or(-1);
  uint64_t old_term = nodes_[old_leader]->Term();
  net_.Isolate(old_leader);

  std::vector<int> others;
  for (int id : AllIds()) {
    if (id != old_leader) {
      others.push_back(id);
    }
  }
  ASSERT_TRUE(WaitFor([&] { return AgreedLeader(others).has_value(); }));
  EXPECT_GT(nodes_[AgreedLeader(others).value_or(-1)]->Term(), old_term);
}

TEST_F(RaftElectionTest, HealedOldLeaderStepsDownAndAdoptsNewTerm) {
  MakeCluster(3);
  StartAll();
  ASSERT_TRUE(WaitFor([&] { return AgreedLeader(AllIds()).has_value(); }));
  int old_leader = AgreedLeader(AllIds()).value_or(-1);
  net_.Isolate(old_leader);

  std::vector<int> others;
  for (int id : AllIds()) {
    if (id != old_leader) {
      others.push_back(id);
    }
  }
  ASSERT_TRUE(WaitFor([&] { return AgreedLeader(others).has_value(); }));
  int new_leader = AgreedLeader(others).value_or(-1);
  net_.Heal(old_leader);

  ASSERT_TRUE(WaitFor([&] {
    return nodes_[old_leader]->GetRole() == Role::kFollower &&
           nodes_[old_leader]->Term() >= nodes_[new_leader]->Term() &&
           nodes_[old_leader]->LeaderId() == std::optional<int>(new_leader);
  }));
}

TEST_F(RaftElectionTest, LoneIsolatedNodeNeverBecomesLeader) {
  MakeCluster(3);
  net_.Isolate(2);
  StartAll();
  auto end = std::chrono::steady_clock::now() + 1s;
  while (std::chrono::steady_clock::now() < end) {
    ASSERT_NE(nodes_[2]->GetRole(), Role::kLeader);
    std::this_thread::sleep_for(5ms);
  }
}

TEST_F(RaftElectionTest, FiveNodesElectLeaderAndSurviveTwoIsolated) {
  MakeCluster(5);
  StartAll();
  ASSERT_TRUE(WaitFor([&] { return AgreedLeader(AllIds()).has_value(); }));
  int leader = AgreedLeader(AllIds()).value_or(-1);

  // Isolate the leader and one follower; the remaining three are a majority.
  int other = (leader + 1) % 5;
  net_.Isolate(leader);
  net_.Isolate(other);
  std::vector<int> alive;
  for (int id : AllIds()) {
    if (id != leader && id != other) {
      alive.push_back(id);
    }
  }
  ASSERT_TRUE(WaitFor([&] { return AgreedLeader(alive).has_value(); }));
}
