#include <grpcpp/grpcpp.h>
#include <gtest/gtest.h>
#include <unistd.h>

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <filesystem>
#include <fstream>
#include <functional>
#include <ios>
#include <memory>
#include <mutex>
#include <stdexcept>
#include <string>
#include <thread>
#include <vector>

#include "cluster_fixture.h"
#include "kv.grpc.pb.h"
#include "kvstore/crc32.h"
#include "kvstore/kv_client.h"
#include "kvstore/kv_server.h"
#include "kvstore/kv_store.h"
#include "net_util.h"

namespace v1 = kvstore::v1;
using namespace std::chrono_literals;
namespace fs = std::filesystem;

namespace {

constexpr kvstore::RaftConfig kWide{1000ms, 2000ms, 50ms};  // generous: loaded 2-core machines
constexpr kvstore::RaftConfig kQuick{300ms, 500ms, 50ms};   // wins any election against kSlow
constexpr kvstore::RaftConfig kSlow{10s, 20s, 50ms};        // effectively never starts an election

kvstore::RaftConfig WithThreshold(kvstore::RaftConfig config, uint64_t threshold) {
  config.snapshot_threshold = threshold;
  return config;
}

std::string Key(int i) {
  std::string number = std::to_string(i);
  return "key" + std::string(4 - number.size(), '0') + number;
}

std::string Value(int i, std::size_t bytes) {
  return std::string(bytes, static_cast<char>('a' + (i % 26))) + std::to_string(i);
}

// Puts keys [first, last) through the client. Returns false (with a failure message) on the first
// error.
bool PutRange(kvstore::KvClient& client, int first, int last, std::size_t bytes) {
  for (int i = first; i < last; ++i) {
    auto result = client.Put(Key(i), Value(i, bytes));
    if (!result.ok) {
      ADD_FAILURE() << "Put " << Key(i) << " failed: " << result.error;
      return false;
    }
  }
  return true;
}

// Reads keys [first, last) through the client and counts the ones that are missing or wrong.
int CountWrong(kvstore::KvClient& client, int first, int last, std::size_t bytes) {
  int wrong = 0;
  for (int i = first; i < last; ++i) {
    auto result = client.Get(Key(i));
    if (!result.ok || !result.found || result.value != Value(i, bytes)) {
      ++wrong;
    }
  }
  return wrong;
}

// Blocks the snapshot serializer of a KvServer until released.
struct ServerGate {
  std::mutex mutex;
  std::condition_variable cv;
  bool open = false;
  std::atomic<int> entered{0};
  void Release() {
    {
      std::lock_guard<std::mutex> lock(mutex);
      open = true;
    }
    cv.notify_all();
  }
  void Wait() {
    ++entered;
    std::unique_lock<std::mutex> lock(mutex);
    cv.wait_for(lock, 30s, [this] { return open; });
  }
  ~ServerGate() { Release(); }
};

// Seam: ServerConfig::snapshot_test_gate is called on the snapshot thread inside the serializer of
// the captured copy, before it serializes. False, with a failure message, until it exists.
template <class Config>
bool SetSnapshotGate(Config& config, ServerGate& gate) {
  if constexpr (requires { config.snapshot_test_gate; }) {
    config.snapshot_test_gate = [&gate] { gate.Wait(); };
    return true;
  } else {
    ADD_FAILURE() << "ServerConfig::snapshot_test_gate does not exist yet";
    return false;
  }
}

class KvServerSnapshotTest : public ::testing::Test {
 protected:
  void SetUp() override {
    static std::atomic<int> counter{0};
    dir_ = fs::temp_directory_path() /
           ("kvstore_kvsnap_" + std::to_string(getpid()) + "_" + std::to_string(counter++));
    fs::create_directories(dir_);
  }
  void TearDown() override { fs::remove_all(dir_); }

  kvstore::ServerConfig SingleConfig(uint64_t threshold) const {
    kvstore::ServerConfig config{1, "127.0.0.1:0", {}, dir_ / "single"};
    config.raft = WithThreshold({20ms, 40ms, 10ms}, threshold);
    return config;
  }
  fs::path SnapFile() const { return dir_ / "single" / "raft_state.snap"; }

  // Writes `before` keys, stops one follower, writes `after` more so the leader compacts past the
  // follower, restarts it with the same data dir and checks that it catches up (by snapshot) and
  // serves every key when it is the only node a client talks to.
  // NOLINTNEXTLINE(bugprone-easily-swappable-parameters): test helper, (before, after)
  void CatchUpScenario(int before, int after, std::size_t bytes, uint64_t threshold) {
    Cluster cluster(3, dir_);
    cluster.raft = WithThreshold(kWide, threshold);
    cluster.StartAll();
    ASSERT_GE(cluster.WaitLeader(), 0);
    kvstore::KvClient client(cluster.LiveAddrs(), 3s, 30s);
    ASSERT_TRUE(PutRange(client, 0, before, bytes));
    int lagging = (cluster.WaitLeader() + 1) % 3;
    int leader = cluster.WaitLeader();
    ASSERT_TRUE(WaitFor([&] {
      return cluster.Raft(lagging).LastLogIndex() >= cluster.Raft(leader).CommitIndex();
    }));
    uint64_t lagging_last = cluster.Raft(lagging).LastLogIndex();
    cluster.Stop(lagging);
    ASSERT_TRUE(PutRange(client, before, before + after, bytes));
    leader = cluster.WaitLeader();
    ASSERT_GE(leader, 0);
    ASSERT_TRUE(WaitFor([&] { return cluster.Raft(leader).SnapshotIndex() > lagging_last; }))
        << "the leader never compacted past the stopped follower";

    cluster.raft = WithThreshold(kWide, threshold);
    cluster.Start(lagging);
    uint64_t want = cluster.Raft(leader).CommitIndex();
    ASSERT_TRUE(WaitFor([&] { return cluster.Raft(lagging).CommitIndex() >= want; }, 30s));
    auto info = client.Status(cluster.Address(lagging));
    EXPECT_TRUE(info.ok) << info.error;
    EXPECT_GE(info.commit_index, want);
    EXPECT_GE(info.last_log_index, want);
    EXPECT_GT(cluster.Raft(lagging).SnapshotIndex(), lagging_last);  // entries were gone: snapshot
    ASSERT_TRUE(WaitFor([&] {
      return cluster.Raft(lagging).LastLogIndex() == cluster.Raft(leader).LastLogIndex();
    }));

    // Restart everyone; the caught-up node is the only one with a short election timeout, so it
    // leads and a client that knows only its endpoint reads its state.
    cluster.StopAll();
    cluster.raft = WithThreshold(kSlow, threshold);
    for (int i = 0; i < 3; ++i) {
      if (i != lagging) {
        cluster.Start(i);
      }
    }
    cluster.raft = WithThreshold(kQuick, threshold);
    cluster.Start(lagging);
    ASSERT_TRUE(WaitFor([&] { return cluster.Leader() == lagging; }, 30s));
    kvstore::KvClient only(std::vector<std::string>{cluster.Address(lagging)}, 5s, 30s);
    EXPECT_EQ(CountWrong(only, 0, before + after, bytes), 0);
  }

  fs::path dir_;
};

// One InstallSnapshot chunk straight over gRPC. Returns true if the call and the reply succeeded.
// NOLINTNEXTLINE(bugprone-easily-swappable-parameters): test helper, (term, leader_id, index)
bool InstallRaw(const std::string& address, uint64_t term, int leader_id, uint64_t index,
                const std::string& data) {
  v1::InstallSnapshotArgs args;
  args.set_term(term);
  args.set_leader_id(leader_id);
  args.set_last_included_index(index);
  args.set_last_included_term(term - 1);
  args.set_offset(0);
  args.set_data(data);
  args.set_done(true);
  args.set_total_size(data.size());
  args.set_data_crc(kvstore::Crc32(data));
  v1::RaftService::Stub stub(grpc::CreateChannel(address, grpc::InsecureChannelCredentials()));
  grpc::ClientContext ctx;
  ctx.set_deadline(std::chrono::system_clock::now() + 10s);
  v1::InstallSnapshotReply reply;
  return stub.InstallSnapshot(&ctx, args, &reply).ok() && reply.success();
}

// NOLINTNEXTLINE(bugprone-easily-swappable-parameters): test helper, (address, key, value)
v1::Code RawPut(const std::string& address, const std::string& key, const std::string& value) {
  v1::KvService::Stub stub(grpc::CreateChannel(address, grpc::InsecureChannelCredentials()));
  grpc::ClientContext ctx;
  ctx.set_deadline(std::chrono::system_clock::now() + 15s);
  v1::PutRequest request;
  request.set_key(key);
  request.set_value(value);
  v1::PutResponse response;
  if (!stub.Put(&ctx, request, &response).ok()) {
    return v1::UNAVAILABLE;
  }
  return response.code();
}

}  // namespace

TEST_F(KvServerSnapshotTest, FollowerCatchesUpViaInstallSnapshotAndServesAllKeys) {
  CatchUpScenario(60, 60, 16, 10);
}

TEST_F(KvServerSnapshotTest, FollowerCatchesUpWithSnapshotSpanningSeveralChunks) {
  // About 3 MiB of state in many small entries (the byte-aware gate wants ~1 entry per 4 KiB of
  // state): the snapshot goes out in 3 chunks of at most 1 MiB.
  CatchUpScenario(300, 1200, std::size_t{2} * 1024, 40);
}

TEST_F(KvServerSnapshotTest, FullClusterRestartAfterCompactionRecoversAllKeys) {
  Cluster cluster(3, dir_);
  cluster.raft = WithThreshold(kWide, 10);
  cluster.StartAll();
  ASSERT_GE(cluster.WaitLeader(), 0);
  kvstore::KvClient client(cluster.LiveAddrs(), 3s, 30s);
  ASSERT_TRUE(PutRange(client, 0, 45, 16));
  ASSERT_TRUE(WaitFor([&] {
    return cluster.Raft(0).SnapshotIndex() > 0 && cluster.Raft(1).SnapshotIndex() > 0 &&
           cluster.Raft(2).SnapshotIndex() > 0;
  }));
  cluster.StopAll();
  cluster.StartAll();
  ASSERT_GE(cluster.WaitLeader(), 0);
  kvstore::KvClient after(cluster.LiveAddrs(), 3s, 30s);
  EXPECT_EQ(CountWrong(after, 0, 45, 16), 0);
  ASSERT_TRUE(PutRange(after, 45, 50, 16));
  EXPECT_EQ(CountWrong(after, 45, 50, 16), 0);
}

TEST_F(KvServerSnapshotTest, SingleNodeCompactsAndRestartsFromItsSnapshot) {
  {
    kvstore::KvServer server(SingleConfig(5));
    server.Start();
    kvstore::KvClient client({Addr(server.Port())}, 3s, 30s);
    ASSERT_TRUE(PutRange(client, 0, 12, 16));
    EXPECT_TRUE(WaitFor([&] { return server.Raft().SnapshotIndex() >= 10; }));
    EXPECT_TRUE(fs::exists(SnapFile()));
  }
  kvstore::KvServer server(SingleConfig(5));
  server.Start();
  EXPECT_GE(server.Raft().SnapshotIndex(), 10U);
  kvstore::KvClient client({Addr(server.Port())}, 3s, 30s);
  EXPECT_EQ(CountWrong(client, 0, 12, 16), 0);
}

TEST_F(KvServerSnapshotTest, PutsAndGetsSucceedWithinTimeoutWhileASnapshotSerializerIsBlocked) {
  ServerGate gate;
  kvstore::ServerConfig config = SingleConfig(5);
  config.request_timeout = 2s;
  ASSERT_TRUE(SetSnapshotGate(config, gate));
  kvstore::KvServer server(config);
  server.Start();
  kvstore::KvClient client({Addr(server.Port())}, 3s, 30s);
  ASSERT_TRUE(PutRange(client, 0, 5, 16));
  ASSERT_TRUE(WaitFor([&] { return gate.entered.load() == 1; })) << "snapshot never started";
  auto start = std::chrono::steady_clock::now();
  for (int i = 5; i < 60; ++i) {
    auto at = std::chrono::steady_clock::now();
    ASSERT_TRUE(PutRange(client, i, i + 1, 16));
    EXPECT_LT(std::chrono::steady_clock::now() - at, config.request_timeout) << i;
  }
  EXPECT_EQ(CountWrong(client, 0, 60, 16), 0);
  EXPECT_LT(std::chrono::steady_clock::now() - start, 20s);
  EXPECT_EQ(server.Raft().SnapshotIndex(), 0U);  // still in flight
  EXPECT_EQ(gate.entered.load(), 1);
  gate.Release();
  EXPECT_TRUE(WaitFor([&] { return server.Raft().SnapshotIndex() >= 5; }));
  EXPECT_TRUE(fs::exists(SnapFile()));
  EXPECT_EQ(CountWrong(client, 0, 60, 16), 0);
}

TEST_F(KvServerSnapshotTest, ThresholdZeroNeverWritesASnapshot) {
  kvstore::KvServer server(SingleConfig(0));
  server.Start();
  kvstore::KvClient client({Addr(server.Port())}, 3s, 30s);
  ASSERT_TRUE(PutRange(client, 0, 20, 16));
  EXPECT_EQ(server.Raft().SnapshotIndex(), 0U);
  EXPECT_FALSE(fs::exists(SnapFile()));
}

TEST_F(KvServerSnapshotTest, CorruptSnapshotFileRefusesToStart) {
  {
    kvstore::KvServer server(SingleConfig(5));
    server.Start();
    kvstore::KvClient client({Addr(server.Port())}, 3s, 30s);
    ASSERT_TRUE(PutRange(client, 0, 12, 16));
    ASSERT_TRUE(
        WaitFor([&] { return fs::exists(SnapFile()) && server.Raft().SnapshotIndex() > 0; }));
  }
  auto size = fs::file_size(SnapFile());
  {
    std::fstream file(SnapFile(), std::ios::in | std::ios::out | std::ios::binary);
    file.seekg(static_cast<std::streamoff>(size - 1));
    char last = 0;
    file.get(last);
    file.seekp(static_cast<std::streamoff>(size - 1));
    file.put(static_cast<char>(last ^ 0x5A));
  }
  kvstore::KvServer server(SingleConfig(5));
  EXPECT_THROW(server.Start(), std::exception);
}

TEST_F(KvServerSnapshotTest, PutCoveredByInstalledSnapshotNeverReportsOkAndReadsSeeSnapshotState) {
  Cluster cluster(3, dir_);
  cluster.request_timeout = 2s;
  cluster.raft = WithThreshold(kFast, 10);
  cluster.StartAll();
  int leader = cluster.WaitLeader();
  ASSERT_GE(leader, 0);
  int first = (leader + 1) % 3;
  int second = (leader + 2) % 3;
  {
    kvstore::KvClient client(cluster.LiveAddrs(), 3s, 30s);
    ASSERT_TRUE(client.Put("before", "1").ok);
  }
  ASSERT_TRUE(WaitFor([&] {
    return cluster.Raft(first).LastLogIndex() >= cluster.Raft(leader).CommitIndex() &&
           cluster.Raft(second).LastLogIndex() >= cluster.Raft(leader).CommitIndex();
  }));
  cluster.Stop(first);
  cluster.Stop(second);  // no quorum: a Put on the leader proposes but never commits
  uint64_t term = cluster.Raft(leader).Term();
  uint64_t pending = cluster.Raft(leader).LastLogIndex() + 1;
  v1::Code code = v1::OK;
  auto started = std::chrono::steady_clock::now();
  bool installed = false;
  {
    std::jthread putter([&] { code = RawPut(cluster.Address(leader), "pending", "x"); });
    EXPECT_TRUE(WaitFor([&] { return cluster.Raft(leader).LastLogIndex() == pending; }));
    kvstore::KvStore state;
    state.Put("before", "1");
    state.Put("snap", "2");
    installed =
        InstallRaw(cluster.Address(leader), term + 1, first + 1, pending + 4, state.Serialize());
  }  // putter joined
  EXPECT_LT(std::chrono::steady_clock::now() - started, 8s);
  EXPECT_TRUE(code == v1::TIMEOUT || code == v1::UNAVAILABLE) << "code " << code;
  ASSERT_TRUE(installed);
  EXPECT_TRUE(WaitFor([&] { return cluster.Raft(leader).SnapshotIndex() == pending + 4; }));
  EXPECT_EQ(cluster.Raft(leader).CommitIndex(), pending + 4);

  cluster.Start(first);  // quorum again; the node holding the snapshot has the longer log and leads
  ASSERT_TRUE(WaitFor([&] { return cluster.Leader() == leader; }, 30s));
  kvstore::KvClient reader(std::vector<std::string>{cluster.Address(leader)}, 5s, 30s);
  auto snap = reader.Get("snap");
  EXPECT_TRUE(snap.ok && snap.found);
  EXPECT_EQ(snap.value, "2");
  auto before = reader.Get("before");
  EXPECT_TRUE(before.ok && before.found);
  EXPECT_EQ(before.value, "1");
  auto lost = reader.Get("pending");
  EXPECT_TRUE(lost.ok);
  EXPECT_FALSE(lost.found);
}

TEST_F(KvServerSnapshotTest, PutWaiterCoveredByInstalledSnapshotIsWokenAtOnceNotAtTimeout) {
  Cluster cluster(3, dir_);
  cluster.request_timeout = 8s;  // the old behaviour waits for all of it
  cluster.raft = WithThreshold(kFast, 10);
  cluster.StartAll();
  int leader = cluster.WaitLeader();
  ASSERT_GE(leader, 0);
  int first = (leader + 1) % 3;
  int second = (leader + 2) % 3;
  ASSERT_TRUE(WaitFor([&] {
    return cluster.Raft(first).LastLogIndex() >= cluster.Raft(leader).CommitIndex() &&
           cluster.Raft(second).LastLogIndex() >= cluster.Raft(leader).CommitIndex();
  }));
  cluster.Stop(first);
  cluster.Stop(second);  // no quorum: the Put is proposed but never commits
  uint64_t term = cluster.Raft(leader).Term();
  uint64_t pending = cluster.Raft(leader).LastLogIndex() + 1;
  v1::Code code = v1::OK;
  std::chrono::steady_clock::duration waited{};
  {
    std::jthread putter([&] {
      auto started = std::chrono::steady_clock::now();
      code = RawPut(cluster.Address(leader), "pending", "x");
      waited = std::chrono::steady_clock::now() - started;
    });
    ASSERT_TRUE(WaitFor([&] { return cluster.Raft(leader).LastLogIndex() == pending; }));
    kvstore::KvStore state;
    state.Put("snap", "2");
    ASSERT_TRUE(
        InstallRaw(cluster.Address(leader), term + 1, first + 1, pending + 4, state.Serialize()));
  }  // putter joined
  EXPECT_EQ(code, v1::UNAVAILABLE);
  EXPECT_LT(waited, 3s) << "the waiter's index is covered by the snapshot: last_applied must jump";
}
