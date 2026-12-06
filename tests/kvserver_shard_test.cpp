#include <fcntl.h>
#include <grpcpp/grpcpp.h>
#include <gtest/gtest.h>
#include <sys/wait.h>
#include <unistd.h>

#include <atomic>
#include <chrono>
#include <csignal>
#include <cstdint>
#include <filesystem>
#include <fstream>
#include <iterator>
#include <memory>
#include <string>
#include <thread>
#include <vector>

#include "cluster_fixture.h"
#include "kv.grpc.pb.h"
#include "kvstore/kv_client.h"
#include "kvstore/kv_server.h"
#include "kvstore/shard_map.h"
#include "net_util.h"

namespace v1 = kvstore::v1;
namespace fs = std::filesystem;
using namespace std::chrono_literals;

namespace {

constexpr int kOk = 0;
constexpr int kInvalidArgument = 3;
constexpr int kWrongShard = v1::WRONG_SHARD;
constexpr int kRpcFailed = -1;

// Shard that owns `key` when the keyspace is split into `count` shards.
uint32_t ShardFor(const std::string& key, uint32_t count) {
  std::string spec;
  for (uint32_t i = 0; i < count; ++i) {
    if (i > 0) {
      spec += ";";
    }
    spec += std::to_string(i) + "=h:" + std::to_string(i + 1);
  }
  auto map = kvstore::ShardMap::Parse(spec);
  if (!map.has_value()) {
    ADD_FAILURE() << "bad spec " << spec;
    return 0;
  }
  return map->ShardOf(key);
}

// A small key ("k0", "k1", ...) owned by `shard` of `count`.
std::string KeyFor(uint32_t shard, uint32_t count) {
  for (int i = 0; i < 100000; ++i) {
    std::string key = "k" + std::to_string(i);
    if (ShardFor(key, count) == shard) {
      return key;
    }
  }
  ADD_FAILURE() << "no key for shard " << shard;
  return "";
}

std::unique_ptr<v1::KvService::Stub> StubFor(const std::string& addr) {
  return v1::KvService::NewStub(grpc::CreateChannel(addr, grpc::InsecureChannelCredentials()));
}

template <class Request>
Request WithKey(const std::string& key) {
  Request request;
  request.set_key(key);
  return request;
}

// NOLINTNEXTLINE(bugprone-easily-swappable-parameters): test helper, (addr, key, value)
int PutCode(const std::string& addr, const std::string& key, const std::string& value,
            std::chrono::milliseconds deadline = 10s) {
  grpc::ClientContext ctx;
  ctx.set_deadline(std::chrono::system_clock::now() + deadline);
  auto request = WithKey<v1::PutRequest>(key);
  request.set_value(value);
  v1::PutResponse response;
  if (!StubFor(addr)->Put(&ctx, request, &response).ok()) {
    return kRpcFailed;
  }
  return static_cast<int>(response.code());
}

int GetCode(const std::string& addr, const std::string& key, bool* found = nullptr) {
  grpc::ClientContext ctx;
  ctx.set_deadline(std::chrono::system_clock::now() + 10s);
  v1::GetResponse response;
  if (!StubFor(addr)->Get(&ctx, WithKey<v1::GetRequest>(key), &response).ok()) {
    return kRpcFailed;
  }
  if (found != nullptr) {
    *found = response.found();
  }
  return static_cast<int>(response.code());
}

int DeleteCode(const std::string& addr, const std::string& key) {
  grpc::ClientContext ctx;
  ctx.set_deadline(std::chrono::system_clock::now() + 10s);
  v1::DeleteResponse response;
  if (!StubFor(addr)->Delete(&ctx, WithKey<v1::DeleteRequest>(key), &response).ok()) {
    return kRpcFailed;
  }
  return static_cast<int>(response.code());
}

struct ShardStatus {
  bool ok = false;
  uint32_t shard_id = 99999;
  uint32_t shard_count = 99999;
};

ShardStatus StatusOf(const std::string& addr) {
  grpc::ClientContext ctx;
  ctx.set_deadline(std::chrono::system_clock::now() + 10s);
  v1::StatusResponse response;
  ShardStatus out;
  out.ok = StubFor(addr)->Status(&ctx, v1::StatusRequest(), &response).ok();
  if (out.ok) {
    out.shard_id = response.shard_id();
    out.shard_count = response.shard_count();
  }
  return out;
}

class KvServerShardTest : public ::testing::Test {
 protected:
  void SetUp() override {
    static std::atomic<int> counter{0};
    dir_ = fs::temp_directory_path() /
           ("kvstore_shard_" + std::to_string(getpid()) + "_" + std::to_string(counter++));
    fs::create_directories(dir_);
  }
  void TearDown() override { fs::remove_all(dir_); }

  // Single-node server for shard `id` of `count`, started and leading.
  // NOLINTNEXTLINE(bugprone-easily-swappable-parameters): test helper, (id, count)
  std::unique_ptr<kvstore::KvServer> StartSingle(uint32_t id, uint32_t count,
                                                 const std::string& name) {
    kvstore::ServerConfig config{1, "127.0.0.1:0", {}, dir_ / name};
    config.raft = {20ms, 40ms, 10ms};
    config.shard_id = id;
    config.shard_count = count;
    auto server = std::make_unique<kvstore::KvServer>(config);
    server->Start();
    EXPECT_TRUE(WaitFor([&] { return server->Raft().GetRole() == kvstore::Role::kLeader; }));
    return server;
  }
  static std::string AddrOf(const kvstore::KvServer& server) { return Addr(server.Port()); }
  fs::path dir_;
};

TEST_F(KvServerShardTest, UnshardedDefaultBehavesAsBefore) {
  auto server = StartSingle(0, 1, "plain");
  std::string addr = AddrOf(*server);
  for (std::string key : {"a", "k0", "k1", "greeting", "x", "a longer key with spaces"}) {
    EXPECT_EQ(PutCode(addr, key, "v"), kOk) << key;
    bool found = false;
    EXPECT_EQ(GetCode(addr, key, &found), kOk) << key;
    EXPECT_TRUE(found) << key;
    EXPECT_EQ(DeleteCode(addr, key), kOk) << key;
  }
}

TEST_F(KvServerShardTest, WrongShardKeysAreRejectedWithoutTouchingTheLog) {
  auto server = StartSingle(0, 3, "s0");
  std::string addr = AddrOf(*server);
  std::string own = KeyFor(0, 3);
  ASSERT_EQ(PutCode(addr, own, "mine"), kOk);
  bool found = false;
  ASSERT_EQ(GetCode(addr, own, &found), kOk);
  EXPECT_TRUE(found);

  uint64_t last = server->Raft().LastLogIndex();
  uint64_t commit = server->Raft().CommitIndex();
  for (uint32_t other : {1U, 2U}) {
    std::string key = KeyFor(other, 3);
    EXPECT_EQ(PutCode(addr, key, "theirs"), kWrongShard) << key;
    EXPECT_EQ(GetCode(addr, key), kWrongShard) << key;
    EXPECT_EQ(DeleteCode(addr, key), kWrongShard) << key;
  }
  // Put/Delete answering WRONG_SHARD without a log entry shows the check precedes Raft. For Get
  // only the returned code pins the ordering: a Get never appends to the log anyway.
  EXPECT_EQ(server->Raft().LastLogIndex(), last);
  EXPECT_EQ(server->Raft().CommitIndex(), commit);

  auto owner = StartSingle(1, 3, "s1");
  found = true;
  EXPECT_EQ(GetCode(AddrOf(*owner), KeyFor(1, 3), &found), kOk);
  EXPECT_FALSE(found) << "a rejected Put must not be applied anywhere";
}

TEST_F(KvServerShardTest, InputIsValidatedBeforeTheShardCheck) {
  auto server = StartSingle(0, 3, "validate");
  std::string addr = AddrOf(*server);
  std::string big_key;
  for (int i = 0; i < 1000 && big_key.empty(); ++i) {
    std::string candidate = std::string(kvstore::kMaxKeyBytes + 1, 'a') + std::to_string(i);
    if (ShardFor(candidate, 3) != 0) {
      big_key = candidate;
    }
  }
  ASSERT_FALSE(big_key.empty());
  std::string big_value(kvstore::kMaxValueBytes + 1, 'v');

  // The empty key hashes to slot 37 (shard 0 of 3), so use a node that does not own it.
  ASSERT_NE(ShardFor("", 3), 1U);
  auto other = StartSingle(1, 3, "validate1");
  std::string other_addr = AddrOf(*other);
  EXPECT_EQ(PutCode(other_addr, "", "v"), kInvalidArgument);
  EXPECT_EQ(GetCode(other_addr, ""), kInvalidArgument);
  EXPECT_EQ(DeleteCode(other_addr, ""), kInvalidArgument);

  EXPECT_EQ(PutCode(addr, big_key, "v"), kInvalidArgument);
  EXPECT_EQ(GetCode(addr, big_key), kInvalidArgument);
  EXPECT_EQ(DeleteCode(addr, big_key), kInvalidArgument);
  EXPECT_EQ(PutCode(addr, KeyFor(1, 3), big_value), kInvalidArgument);
}

// Admission control runs before the shard check, so with the cap held a wrong-shard call gets
// UNAVAILABLE (never blocks), and once the held calls finish wrong-shard replies are WRONG_SHARD
// again (their slots were released). The cap is held by Gets on a leader that lost its quorum,
// which block until request_timeout; NOT_LEADER would end that early and fail the wait below.
TEST_F(KvServerShardTest, AdmissionCapAppliesBeforeTheShardCheckAndSlotsAreReleased) {
  Cluster cluster(3, dir_);
  cluster.shard_id = 0;
  cluster.shard_count = 3;
  cluster.request_timeout = 3000ms;
  cluster.StartAll();
  int leader = cluster.WaitLeader();
  ASSERT_GE(leader, 0);
  cluster.Stop((leader + 1) % 3);
  cluster.Stop((leader + 2) % 3);
  std::string addr = cluster.Address(leader);
  std::string own = KeyFor(0, 3);
  std::string wrong = KeyFor(2, 3);

  std::vector<std::thread> holders;
  holders.reserve(kvstore::kMaxConcurrentClientRequests);
  for (std::size_t t = 0; t < kvstore::kMaxConcurrentClientRequests; ++t) {
    holders.emplace_back([&] { GetCode(addr, own); });
  }
  EXPECT_TRUE(WaitFor([&] { return GetCode(addr, wrong) == kRpcFailed; }, 2s));
  auto start = std::chrono::steady_clock::now();
  EXPECT_EQ(PutCode(addr, wrong, "v"), kRpcFailed);
  EXPECT_EQ(DeleteCode(addr, wrong), kRpcFailed);
  EXPECT_LT(std::chrono::steady_clock::now() - start, 1s);
  for (auto& thread : holders) {
    thread.join();
  }
  EXPECT_EQ(PutCode(addr, wrong, "v"), kWrongShard);
  EXPECT_EQ(GetCode(addr, wrong), kWrongShard);
  EXPECT_EQ(DeleteCode(addr, wrong), kWrongShard);
}

TEST_F(KvServerShardTest, StatusReportsShardIdAndCount) {
  auto plain = StartSingle(0, 1, "plain");
  ShardStatus status = StatusOf(AddrOf(*plain));
  EXPECT_TRUE(status.ok);
  EXPECT_EQ(status.shard_id, 0U);
  EXPECT_EQ(status.shard_count, 1U);

  auto sharded = StartSingle(2, 3, "sharded");
  status = StatusOf(AddrOf(*sharded));
  EXPECT_TRUE(status.ok);
  EXPECT_EQ(status.shard_id, 2U);
  EXPECT_EQ(status.shard_count, 3U);
}

TEST_F(KvServerShardTest, ThreeNodeShardReplicatesOwnKeysAndRejectsOthersEverywhere) {
  Cluster cluster(3, dir_);
  cluster.shard_id = 1;
  cluster.shard_count = 2;
  cluster.StartAll();
  int leader = cluster.WaitLeader();
  ASSERT_GE(leader, 0);
  std::string own = KeyFor(1, 2);
  std::string foreign = KeyFor(0, 2);

  kvstore::KvClient client(cluster.LiveAddrs(), 3s, 30s);
  auto put = client.Put(own, "v1");
  ASSERT_TRUE(put.ok) << put.error;
  ASSERT_TRUE(WaitFor([&] {
    for (int i = 0; i < 3; ++i) {
      if (cluster.Raft(i).CommitIndex() < cluster.Raft(leader).CommitIndex()) {
        return false;
      }
    }
    return true;
  }));
  int follower = (leader + 1) % 3;
  kvstore::KvClient via_follower({cluster.Address(follower)}, 3s, 30s);
  auto got = via_follower.Get(own);
  EXPECT_TRUE(got.ok) << got.error;
  EXPECT_TRUE(got.found);
  EXPECT_EQ(got.value, "v1");

  uint64_t last = cluster.Raft(leader).LastLogIndex();
  for (int i = 0; i < 3; ++i) {
    std::string addr = cluster.Address(i);
    // Only the leader answers from its slot table; a follower that knows the leader redirects.
    int want = kWrongShard;
    if (i != leader) {
      ASSERT_TRUE(WaitFor([&] { return cluster.Raft(i).LeaderId().has_value(); }));
      want = v1::NOT_LEADER;
    }
    EXPECT_EQ(PutCode(addr, foreign, "v"), want) << "node " << i;
    EXPECT_EQ(GetCode(addr, foreign), want) << "node " << i;
    EXPECT_EQ(DeleteCode(addr, foreign), want) << "node " << i;
  }
  EXPECT_EQ(cluster.Raft(leader).LastLogIndex(), last);
}

// ---- kvserver as a real process ----

pid_t Spawn(const std::string& addr, const fs::path& dir, const std::vector<std::string>& extra,
            const fs::path& stderr_file) {
  pid_t pid = fork();
  if (pid == 0) {
    int fd = open(stderr_file.c_str(), O_WRONLY | O_CREAT | O_TRUNC, 0600);
    if (fd >= 0) {
      dup2(fd, STDERR_FILENO);
    }
    std::string data_dir = dir.string();
    std::vector<std::string> args = {KVSERVER_BINARY, "--id",   "1",       "--listen", addr,
                                     "--data-dir",    data_dir, "--peers", ""};
    args.insert(args.end(), extra.begin(), extra.end());
    std::vector<char*> argv;
    argv.reserve(args.size() + 1);
    for (auto& arg : args) {
      argv.push_back(arg.data());
    }
    argv.push_back(nullptr);
    execv(KVSERVER_BINARY, argv.data());
    _exit(127);
  }
  return pid;
}

int Terminate(pid_t pid) {
  int status = 0;
  kill(pid, SIGTERM);
  if (!WaitFor([&] { return waitpid(pid, &status, WNOHANG) == pid; }, 5s) || !WIFEXITED(status)) {
    kill(pid, SIGKILL);
    waitpid(pid, &status, 0);
    return -1;
  }
  return WEXITSTATUS(status);
}

class KvServerShardFlagTest : public KvServerShardTest {
 protected:
  fs::path ErrFile() const { return dir_ / "stderr.txt"; }
  std::string ErrText() const {
    std::ifstream in(ErrFile());
    return {std::istreambuf_iterator<char>(in), std::istreambuf_iterator<char>()};
  }
};

TEST_F(KvServerShardFlagTest, InvalidShardFlagsAreUsageErrorsWithExitCode2) {
  using Flags = std::vector<std::string>;
  const std::vector<Flags> bad = {
      {"--shard-id", "3", "--shard-count", "3"},
      {"--shard-id", "x", "--shard-count", "3"},
      {"--shard-id", "0", "--shard-count", "0"},
      {"--shard-id", "0", "--shard-count", "65"},
      {"--shard-id", "-1", "--shard-count", "3"},
      {"--shard-id", "1", "--shard-id", "1", "--shard-count", "3"},
      {"--shard-id", "1", "--shard-count", "3", "--shard-count", "3"},
      {"--shard-id", "1"},
  };
  for (const Flags& flags : bad) {
    std::string addr = Addr(FreePorts(1).at(0));
    pid_t pid = Spawn(addr, dir_ / "bad", flags, ErrFile());
    int status = 0;
    bool exited = WaitFor([&] { return waitpid(pid, &status, WNOHANG) == pid; }, 5s);
    if (!exited) {
      kill(pid, SIGKILL);
      waitpid(pid, &status, 0);
    }
    ASSERT_TRUE(exited) << "still running with " << flags.at(0) << " " << flags.at(1);
    ASSERT_TRUE(WIFEXITED(status));
    EXPECT_EQ(WEXITSTATUS(status), 2) << flags.at(0) << " " << flags.at(1);
    EXPECT_NE(ErrText().find("usage"), std::string::npos) << ErrText();
    EXPECT_NE(ErrText().find("shard"), std::string::npos) << ErrText();
  }
}

TEST_F(KvServerShardFlagTest, ValidShardFlagsServeOwnKeysAndRejectOthers) {
  std::string addr = Addr(FreePorts(1).at(0));
  pid_t pid = Spawn(addr, dir_ / "ok", {"--shard-id", "1", "--shard-count", "2"}, ErrFile());
  std::string own = KeyFor(1, 2);
  int status = 0;
  bool exited = false;
  bool served = WaitFor([&] {
    exited = waitpid(pid, &status, WNOHANG) == pid;
    return exited || PutCode(addr, own, "v", 2s) == kOk;
  });
  if (!served || exited) {
    if (!exited) {
      kill(pid, SIGKILL);
      waitpid(pid, &status, 0);
    }
    FAIL() << "kvserver did not serve, wait status " << status << ": " << ErrText();
  }
  bool found = false;
  EXPECT_EQ(GetCode(addr, own, &found), kOk);
  EXPECT_TRUE(found);
  EXPECT_EQ(PutCode(addr, KeyFor(0, 2), "v"), kWrongShard);
  EXPECT_EQ(GetCode(addr, KeyFor(0, 2)), kWrongShard);
  EXPECT_EQ(DeleteCode(addr, KeyFor(0, 2)), kWrongShard);
  EXPECT_EQ(Terminate(pid), 0);
}

}  // namespace
