#include <gtest/gtest.h>
#include <unistd.h>

#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <filesystem>
#include <memory>
#include <stdexcept>
#include <string>
#include <thread>
#include <vector>

#include "cluster_fixture.h"
#include "kv.grpc.pb.h"
#include "kvstore/kv_client.h"
#include "kvstore/kv_server.h"
#include "metrics_util.h"
#include "net_util.h"

namespace v1 = kvstore::v1;
namespace fs = std::filesystem;
using namespace std::chrono_literals;

namespace {

// Histogram fields are expected as <op>_latency_buckets (6 entries, upper bounds in microseconds
// 1000, 5000, 20000, 100000, 500000, +inf, not cumulative), <op>_latency_sum_us and
// <op>_latency_count.
constexpr std::size_t kBuckets = 6;

const std::vector<std::string> kMonotonic = {"puts_ok",
                                             "gets_ok",
                                             "deletes_ok",
                                             "client_unavailable",
                                             "client_timeouts",
                                             "client_not_leader",
                                             "client_invalid",
                                             "client_wrong_shard",
                                             "client_migrating",
                                             "admin_calls_ok",
                                             "admin_calls_denied",
                                             "elections_started",
                                             "elections_won",
                                             "pre_votes_started",
                                             "snapshots_taken",
                                             "snapshots_failed",
                                             "snapshots_installed",
                                             "entries_applied"};

const std::vector<std::string> kGauges = {"snapshot_index", "last_applied", "log_entries",
                                          "store_keys", "store_bytes"};

class MetricsTest : public ::testing::Test {
 protected:
  void SetUp() override {
    static std::atomic<int> counter{0};
    dir_ = fs::temp_directory_path() /
           ("kvstore_metrics_" + std::to_string(getpid()) + "_" + std::to_string(counter++));
    fs::create_directories(dir_);
  }
  void TearDown() override { fs::remove_all(dir_); }

  kvstore::ServerConfig SingleConfig(uint64_t threshold = 0) const {
    kvstore::ServerConfig config{1, "127.0.0.1:0", {}, dir_ / "single"};
    config.raft = {20ms, 40ms, 10ms};
    config.raft.snapshot_threshold = threshold;
    return config;
  }
  static void WaitLeading(kvstore::KvServer& server) {
    ASSERT_TRUE(WaitFor([&] { return server.Raft().GetRole() == kvstore::Role::kLeader; }));
  }
  fs::path dir_;
};

void ExpectHistogram(const MetricsView& view, const std::string& op, uint64_t count) {
  EXPECT_EQ(view.List(op + "_latency_buckets").size(), kBuckets) << op;
  EXPECT_EQ(view.Get(op + "_latency_count"), count) << op;
  EXPECT_EQ(view.Sum(op + "_latency_buckets"), count) << op << ": buckets must add up to count";
  if (count > 0) {
    EXPECT_GT(view.Get(op + "_latency_sum_us"), 0U) << op;
  } else {
    EXPECT_EQ(view.Get(op + "_latency_sum_us"), 0U) << op;
  }
}

// ---- 1. counts on one node ----

TEST_F(MetricsTest, FreshSingleNodeServerReportsZeroClientCountersAndEmptyStore) {
  kvstore::KvServer server(SingleConfig());
  server.Start();
  WaitLeading(server);
  auto view = FetchMetrics(Addr(server.Port()));
  ASSERT_TRUE(view.rpc_ok);
  ASSERT_TRUE(view.present) << "StatusResponse has no `metrics` field";
  for (const char* name :
       {"puts_ok", "gets_ok", "deletes_ok", "client_unavailable", "client_timeouts",
        "client_not_leader", "client_invalid", "client_wrong_shard", "client_migrating",
        "admin_calls_ok", "admin_calls_denied", "snapshots_taken", "snapshots_failed",
        "snapshots_installed", "snapshot_index", "store_keys", "store_bytes"}) {
    EXPECT_EQ(view.Get(name), 0U) << name;
  }
  for (const auto& name : kMonotonic) {
    view.Get(name);  // every counter must be reported, even when zero
  }
  for (const auto& name : kGauges) {
    view.Get(name);
  }
  EXPECT_GE(view.Get("elections_won"), 1U) << "a single node elects itself";
  for (const char* op : {"put", "get", "delete"}) {
    ExpectHistogram(view, op, 0);
  }
}

TEST_F(MetricsTest, PutGetDeleteAreCountedAndFeedTheLatencyHistograms) {
  kvstore::KvServer server(SingleConfig());
  server.Start();
  WaitLeading(server);
  std::string addr = Addr(server.Port());
  constexpr int kPuts = 10;
  constexpr int kGets = 7;
  constexpr int kDeletes = 4;  // keys 0..2 exist, "missing" does not: a missing key is still OK
  uint64_t bytes = 0;
  for (int i = 0; i < kPuts; ++i) {
    std::string key = "key" + std::to_string(i);
    ASSERT_EQ(PutCode(addr, key, "value" + std::to_string(i)), 0);
    bytes += key.size() + std::string("value" + std::to_string(i)).size();
  }
  for (int i = 0; i < kGets; ++i) {
    ASSERT_EQ(GetCode(addr, "key" + std::to_string(i * 2)), 0);  // some present, some missing
  }
  for (int i = 0; i < kDeletes - 1; ++i) {
    std::string key = "key" + std::to_string(i);
    ASSERT_EQ(DeleteCode(addr, key), 0);
    bytes -= key.size() + std::string("value" + std::to_string(i)).size();
  }
  ASSERT_EQ(DeleteCode(addr, "missing"), 0);

  auto view = FetchMetrics(addr);
  ASSERT_TRUE(view.present) << "StatusResponse has no `metrics` field";
  EXPECT_EQ(view.Get("puts_ok"), static_cast<uint64_t>(kPuts));
  EXPECT_EQ(view.Get("gets_ok"), static_cast<uint64_t>(kGets));
  EXPECT_EQ(view.Get("deletes_ok"), static_cast<uint64_t>(kDeletes));
  EXPECT_GE(view.Get("entries_applied"), static_cast<uint64_t>(kPuts + kDeletes));
  EXPECT_GE(view.Get("last_applied"), static_cast<uint64_t>(kPuts + kDeletes));
  EXPECT_EQ(view.Get("store_keys"), static_cast<uint64_t>(kPuts - (kDeletes - 1)));
  EXPECT_EQ(view.Get("store_bytes"), bytes);
  ExpectHistogram(view, "put", kPuts);
  ExpectHistogram(view, "get", kGets);
  ExpectHistogram(view, "delete", kDeletes);
  // The mean is derivable and sane on a loopback single node.
  EXPECT_LT(view.Get("put_latency_sum_us") / kPuts, 5'000'000U);
  // Asking for status is not an operation.
  auto again = FetchMetrics(addr);
  EXPECT_EQ(again.Get("puts_ok"), view.Get("puts_ok"));
  EXPECT_EQ(again.Get("gets_ok"), view.Get("gets_ok"));
}

// ---- 2. error counters ----

TEST_F(MetricsTest, InvalidRequestsCountAsClientInvalidNotAsOk) {
  kvstore::KvServer server(SingleConfig());
  server.Start();
  WaitLeading(server);
  std::string addr = Addr(server.Port());
  EXPECT_EQ(PutCode(addr, "k", std::string(kvstore::kMaxValueBytes + 1, 'v')),
            v1::INVALID_ARGUMENT);
  EXPECT_EQ(GetCode(addr, ""), v1::INVALID_ARGUMENT);
  EXPECT_EQ(DeleteCode(addr, std::string(kvstore::kMaxKeyBytes + 1, 'k')), v1::INVALID_ARGUMENT);
  auto view = FetchMetrics(addr);
  ASSERT_TRUE(view.present) << "StatusResponse has no `metrics` field";
  EXPECT_EQ(view.Get("client_invalid"), 3U);
  EXPECT_EQ(view.Get("puts_ok"), 0U);
  EXPECT_EQ(view.Get("gets_ok"), 0U);
  EXPECT_EQ(view.Get("deletes_ok"), 0U);
  EXPECT_EQ(view.Get("store_keys"), 0U);
}

TEST_F(MetricsTest, FollowerCountsNotLeaderAndTheLeaderDoesNot) {
  Cluster cluster(3, dir_);
  cluster.StartAll();
  int leader = cluster.WaitLeader();
  ASSERT_GE(leader, 0);
  std::string follower = cluster.Address((leader + 1) % 3);
  EXPECT_EQ(PutCode(follower, "k", "v"), v1::NOT_LEADER);
  EXPECT_EQ(GetCode(follower, "k"), v1::NOT_LEADER);
  EXPECT_EQ(DeleteCode(follower, "k"), v1::NOT_LEADER);
  auto on_follower = FetchMetrics(follower);
  ASSERT_TRUE(on_follower.present) << "StatusResponse has no `metrics` field";
  EXPECT_EQ(on_follower.Get("client_not_leader"), 3U);
  EXPECT_EQ(on_follower.Get("puts_ok"), 0U);
  EXPECT_EQ(on_follower.Get("gets_ok"), 0U);
  EXPECT_EQ(on_follower.Get("deletes_ok"), 0U);
  EXPECT_EQ(FetchMetrics(cluster.Address(leader)).Get("client_not_leader"), 0U);
}

TEST_F(MetricsTest, WrongShardRequestsAreCountedSeparately) {
  kvstore::ServerConfig config = SingleConfig();
  config.shard_id = 0;
  config.shard_count = 3;
  kvstore::KvServer server(config);
  server.Start();
  WaitLeading(server);
  std::string addr = Addr(server.Port());
  // Of the keys "k0".."k99" some belong to shard 0 and some do not; the server tells which.
  int wrong = 0;
  int own = 0;
  for (int i = 0; i < 100 && (wrong < 3 || own < 1); ++i) {
    std::string key = "k" + std::to_string(i);
    int code = PutCode(addr, key, "v");
    if (code == v1::WRONG_SHARD) {
      ++wrong;
    } else if (code == v1::OK) {
      ++own;
    }
  }
  ASSERT_GE(wrong, 3);
  ASSERT_GE(own, 1);
  auto view = FetchMetrics(addr);
  ASSERT_TRUE(view.present) << "StatusResponse has no `metrics` field";
  EXPECT_EQ(view.Get("client_wrong_shard"), static_cast<uint64_t>(wrong));
  EXPECT_EQ(view.Get("puts_ok"), static_cast<uint64_t>(own));
  EXPECT_EQ(view.Get("client_invalid"), 0U);
}

// Same technique as the admission-cap tests: Gets on a leader without quorum block for
// request_timeout, so the cap fills and further calls are rejected at once.
TEST_F(MetricsTest, AdmissionCapOverflowCountsAsClientUnavailable) {
  Cluster cluster(3, dir_);
  cluster.request_timeout = 3000ms;
  cluster.StartAll();
  int leader = cluster.WaitLeader();
  ASSERT_GE(leader, 0);
  cluster.Stop((leader + 1) % 3);
  cluster.Stop((leader + 2) % 3);
  std::string addr = cluster.Address(leader);
  std::vector<std::thread> holders;
  holders.reserve(kvstore::kMaxConcurrentClientRequests);
  for (std::size_t t = 0; t < kvstore::kMaxConcurrentClientRequests; ++t) {
    holders.emplace_back([&] { GetCode(addr, "k"); });
  }
  std::this_thread::sleep_for(500ms);  // the admitted Gets are now blocked
  int rejected = 0;
  for (int i = 0; i < 3; ++i) {
    if (GetCode(addr, "k") == kRpcFailed) {
      ++rejected;
    }
  }
  for (auto& thread : holders) {
    thread.join();
  }
  auto view = FetchMetrics(addr);
  ASSERT_TRUE(view.present) << "StatusResponse has no `metrics` field";
  EXPECT_GE(rejected, 1);
  EXPECT_GE(view.Get("client_unavailable"), static_cast<uint64_t>(rejected));
  EXPECT_EQ(view.Get("gets_ok"), 0U);
}

TEST_F(MetricsTest, WriteWithoutQuorumTimesOutAndCountsAsClientTimeout) {
  Cluster cluster(3, dir_);
  cluster.request_timeout = 300ms;
  cluster.StartAll();
  int leader = cluster.WaitLeader();
  ASSERT_GE(leader, 0);
  cluster.Stop((leader + 1) % 3);
  cluster.Stop((leader + 2) % 3);
  std::string addr = cluster.Address(leader);
  ASSERT_EQ(PutCode(addr, "k", "v"), v1::TIMEOUT);
  auto view = FetchMetrics(addr);
  ASSERT_TRUE(view.present) << "StatusResponse has no `metrics` field";
  EXPECT_EQ(view.Get("client_timeouts"), 1U);
  EXPECT_EQ(view.Get("puts_ok"), 0U);
  EXPECT_EQ(view.Get("client_unavailable"), 0U);
}

// ---- 3. raft counters ----

TEST_F(MetricsTest, ExactlyOneNodeWinsTheFirstElectionAndPreVotesAreCounted) {
  Cluster cluster(3, dir_);
  cluster.StartAll();
  ASSERT_GE(cluster.WaitLeader(), 0);
  uint64_t started = 0;
  uint64_t pre_votes = 0;
  int winners = 0;
  for (int i = 0; i < 3; ++i) {
    auto view = FetchMetrics(cluster.Address(i));
    ASSERT_TRUE(view.present) << "StatusResponse has no `metrics` field";
    started += view.Get("elections_started");
    pre_votes += view.Get("pre_votes_started");
    if (view.Get("elections_won") >= 1) {
      ++winners;
      EXPECT_EQ(i, cluster.Leader()) << "the winner is the leader";
      EXPECT_GE(view.Get("elections_started"), view.Get("elections_won"));
    }
  }
  EXPECT_EQ(winners, 1);
  EXPECT_GE(started, 1U);
  EXPECT_GE(pre_votes, 1U);
}

TEST_F(MetricsTest, NewLeaderAfterTheOldOneDiesCountsAnotherElectionWin) {
  Cluster cluster(3, dir_);
  cluster.StartAll();
  int old_leader = cluster.WaitLeader();
  ASSERT_GE(old_leader, 0);
  std::vector<uint64_t> won_before(3, 0);
  for (int i = 0; i < 3; ++i) {
    won_before.at(static_cast<std::size_t>(i)) =
        FetchMetrics(cluster.Address(i)).Get("elections_won");
  }
  cluster.Stop(old_leader);
  int new_leader = -1;
  ASSERT_TRUE(WaitFor([&] {
    new_leader = cluster.Leader();
    return new_leader >= 0 && new_leader != old_leader;
  }));
  auto view = FetchMetrics(cluster.Address(new_leader));
  ASSERT_TRUE(view.present) << "StatusResponse has no `metrics` field";
  EXPECT_EQ(view.Get("elections_won"), won_before.at(static_cast<std::size_t>(new_leader)) + 1);
  EXPECT_GE(view.Get("elections_started"), 1U);
}

TEST_F(MetricsTest, SnapshotsTakenAndTheSnapshotIndexGaugeFollowTheThreshold) {
  kvstore::KvServer server(SingleConfig(5));
  server.Start();
  WaitLeading(server);
  std::string addr = Addr(server.Port());
  for (int i = 0; i < 20; ++i) {
    ASSERT_EQ(PutCode(addr, "key" + std::to_string(i), "v"), 0);
  }
  ASSERT_TRUE(WaitFor([&] { return server.Raft().SnapshotIndex() >= 5; }));
  MetricsView view = FetchMetrics(addr);
  ASSERT_TRUE(view.present) << "StatusResponse has no `metrics` field";
  EXPECT_TRUE(WaitFor([&] {
    view = FetchMetrics(addr);
    return view.Get("snapshots_taken") >= 1 &&
           view.Get("snapshot_index") == server.Raft().SnapshotIndex() &&
           view.Get("log_entries") == server.Raft().LastLogIndex() - server.Raft().SnapshotIndex();
  })) << "snapshots_taken, snapshot_index and log_entries did not settle";
  EXPECT_EQ(view.Get("snapshots_failed"), 0U);
  EXPECT_EQ(view.Get("snapshots_installed"), 0U);
  EXPECT_LT(view.Get("log_entries"), server.Raft().LastLogIndex()) << "the log was compacted";
}

TEST_F(MetricsTest, ThrowingSnapshotSerializerCountsSnapshotsFailed) {
  kvstore::ServerConfig config = SingleConfig(5);
  config.snapshot_test_gate = [] { throw std::runtime_error("serializer failed"); };
  kvstore::KvServer server(config);
  server.Start();
  WaitLeading(server);
  std::string addr = Addr(server.Port());
  for (int i = 0; i < 12; ++i) {
    ASSERT_EQ(PutCode(addr, "key" + std::to_string(i), "v"), 0);
  }
  MetricsView view = FetchMetrics(addr);
  ASSERT_TRUE(view.present) << "StatusResponse has no `metrics` field";
  EXPECT_TRUE(WaitFor([&] {
    view = FetchMetrics(addr);
    return view.Get("snapshots_failed") >= 1;
  })) << "snapshots_failed never incremented";
  EXPECT_EQ(view.Get("snapshots_taken"), 0U);
  EXPECT_EQ(view.Get("snapshot_index"), 0U);
  EXPECT_EQ(view.Get("puts_ok"), 12U);
}

TEST_F(MetricsTest, FollowerThatCaughtUpViaInstallSnapshotCountsIt) {
  Cluster cluster(3, dir_);
  cluster.raft = {1000ms, 2000ms, 50ms};
  cluster.raft.snapshot_threshold = 10;
  cluster.StartAll();
  ASSERT_GE(cluster.WaitLeader(), 0);
  kvstore::KvClient client(cluster.LiveAddrs(), 3s, 30s);
  for (int i = 0; i < 30; ++i) {
    ASSERT_TRUE(client.Put("key" + std::to_string(i), "v").ok);
  }
  int leader = cluster.WaitLeader();
  int lagging = (leader + 1) % 3;
  ASSERT_TRUE(WaitFor(
      [&] { return cluster.Raft(lagging).LastLogIndex() >= cluster.Raft(leader).CommitIndex(); }));
  uint64_t lagging_last = cluster.Raft(lagging).LastLogIndex();
  cluster.Stop(lagging);
  for (int i = 30; i < 90; ++i) {
    ASSERT_TRUE(client.Put("key" + std::to_string(i), "v").ok);
  }
  leader = cluster.WaitLeader();
  ASSERT_GE(leader, 0);
  ASSERT_TRUE(WaitFor([&] { return cluster.Raft(leader).SnapshotIndex() > lagging_last; }));
  cluster.Start(lagging);
  MetricsView view = FetchMetrics(cluster.Address(lagging));
  ASSERT_TRUE(view.present) << "StatusResponse has no `metrics` field";
  EXPECT_TRUE(WaitFor(
      [&] {
        view = FetchMetrics(cluster.Address(lagging));
        return view.Get("snapshots_installed") >= 1;
      },
      30s))
      << "snapshots_installed never incremented on the restarted follower";
  EXPECT_EQ(view.Get("snapshot_index"), cluster.Raft(lagging).SnapshotIndex());
  EXPECT_GT(view.Get("snapshot_index"), lagging_last);
  EXPECT_EQ(FetchMetrics(cluster.Address(leader)).Get("snapshots_installed"), 0U);
}

// ---- 4. thread-safety ----

TEST_F(MetricsTest, CountersAreMonotonicWhilePutsRunAndAddUpAfterwards) {
  kvstore::KvServer server(SingleConfig());
  server.Start();
  WaitLeading(server);
  std::string addr = Addr(server.Port());
  std::atomic<bool> stop{false};
  std::atomic<uint64_t> ok_puts{0};
  std::vector<std::thread> writers;
  writers.reserve(8);
  for (int t = 0; t < 8; ++t) {
    writers.emplace_back([&, t] {
      int i = 0;
      while (!stop.load()) {
        if (PutCode(addr, "t" + std::to_string(t) + "_" + std::to_string(i++), "v") == 0) {
          ++ok_puts;
        }
      }
    });
  }
  std::vector<std::string> decreased;
  uint64_t polls = 0;
  std::thread poller([&] {
    std::map<std::string, uint64_t> last;
    while (!stop.load()) {
      auto view = FetchMetrics(addr);
      ++polls;
      if (!view.present) {
        ADD_FAILURE() << "StatusResponse has no `metrics` field";
        return;
      }
      for (const auto& name : kMonotonic) {
        uint64_t now = view.Get(name);
        if (now < last[name]) {
          decreased.push_back(name);
        }
        last[name] = now;
      }
    }
  });
  std::this_thread::sleep_for(1s);
  stop = true;
  for (auto& writer : writers) {
    writer.join();
  }
  poller.join();
  EXPECT_GT(polls, 0U);
  EXPECT_TRUE(decreased.empty()) << "a counter went backwards: " << decreased.front();
  auto view = FetchMetrics(addr);
  ASSERT_TRUE(view.present) << "StatusResponse has no `metrics` field";
  EXPECT_GT(ok_puts.load(), 0U);
  EXPECT_EQ(view.Get("puts_ok"), ok_puts.load());
  ExpectHistogram(view, "put", ok_puts.load());
  EXPECT_EQ(view.Get("store_keys"), ok_puts.load());
}

// ---- 7. a server that predates metrics ----

TEST(MetricsOldServerTest, StatusWithoutMetricsDecodesToZeros) {
  v1::StatusResponse old;
  old.set_code(v1::OK);
  old.set_node_id(1);
  old.set_role("leader");
  v1::StatusResponse wire;
  ASSERT_TRUE(wire.ParseFromString(old.SerializeAsString()));
  auto view = ViewOf(wire);
  ASSERT_TRUE(view.present) << "StatusResponse has no `metrics` field";
  for (const auto& name : kMonotonic) {
    EXPECT_EQ(view.Get(name), 0U) << name;
  }
  for (const auto& name : kGauges) {
    EXPECT_EQ(view.Get(name), 0U) << name;
  }
  for (const char* op : {"put", "get", "delete"}) {
    EXPECT_EQ(view.Sum(std::string(op) + "_latency_buckets"), 0U) << op;
    EXPECT_EQ(view.Get(std::string(op) + "_latency_sum_us"), 0U) << op;
    EXPECT_EQ(view.Get(std::string(op) + "_latency_count"), 0U) << op;
  }
}

}  // namespace
