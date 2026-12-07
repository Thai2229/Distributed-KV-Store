#include <grpcpp/grpcpp.h>
#include <gtest/gtest.h>
#include <unistd.h>

#include <atomic>
#include <chrono>
#include <cstdint>
#include <filesystem>
#include <functional>
#include <map>
#include <memory>
#include <mutex>
#include <string>
#include <thread>
#include <utility>
#include <vector>

#include "kv.grpc.pb.h"
#include "kvstore/kv_server.h"
#include "kvstore/sharded_client.h"
#include "kvstore/slot_table.h"
#include "net_util.h"

using namespace std::chrono_literals;
namespace v1 = kvstore::v1;
namespace fs = std::filesystem;
using kvstore::KvClient;
using kvstore::ShardedClient;
using kvstore::ShardMap;
using kvstore::SlotCommand;

namespace {

constexpr uint64_t kMaxVer = 1ULL << 40;

struct Verdict {
  v1::Code code = v1::OK;
  uint32_t owner = 0;
  uint64_t ver = 0;
  std::chrono::milliseconds delay{0};
};

// Scriptable fake of one node: `decide(key)` picks the reply of every Put/Get/Delete.
class ScriptKv : public v1::KvService::Service {
 public:
  std::atomic<int> calls{0};
  std::atomic<int> applied{0};
  std::atomic<int> slot_map_calls{0};
  std::function<Verdict(const std::string&)> decide = [](const std::string&) { return Verdict{}; };
  // GetSlotMap answer; empty means UNIMPLEMENTED.
  std::mutex mutex;
  std::vector<std::pair<uint32_t, uint64_t>> slot_map;

  grpc::Status Put(grpc::ServerContext*, const v1::PutRequest* req,
                   v1::PutResponse* resp) override {
    return Answer(req->key(), resp);
  }
  grpc::Status Get(grpc::ServerContext*, const v1::GetRequest* req,
                   v1::GetResponse* resp) override {
    return Answer(req->key(), resp);
  }
  grpc::Status Delete(grpc::ServerContext*, const v1::DeleteRequest* req,
                      v1::DeleteResponse* resp) override {
    return Answer(req->key(), resp);
  }
  grpc::Status GetSlotMap(grpc::ServerContext*, const v1::GetSlotMapRequest*,
                          v1::GetSlotMapResponse* resp) override {
    ++slot_map_calls;
    std::lock_guard lock(mutex);
    if (slot_map.empty()) {
      return {grpc::StatusCode::UNIMPLEMENTED, "no slot map"};
    }
    resp->set_code(v1::OK);
    resp->set_initialized(true);
    for (const auto& [owner, ver] : slot_map) {
      auto* entry = resp->add_slots();
      entry->set_owner(owner);
      entry->set_peer(owner);
      entry->set_ver(ver);
    }
    return grpc::Status::OK;
  }

 private:
  template <class Resp>
  grpc::Status Answer(const std::string& key, Resp* resp) {
    ++calls;
    Verdict verdict = decide(key);
    if (verdict.delay.count() > 0) {
      std::this_thread::sleep_for(verdict.delay);
    }
    resp->set_code(verdict.code);
    if (verdict.code == v1::WRONG_SHARD) {
      resp->set_owner_shard(verdict.owner);
      resp->set_owner_ver(verdict.ver);
    }
    if (verdict.code == v1::OK) {
      ++applied;
    }
    return grpc::Status::OK;
  }
};

Verdict Wrong(uint32_t owner, uint64_t ver) { return Verdict{v1::WRONG_SHARD, owner, ver, 0ms}; }
Verdict Code(v1::Code code) { return Verdict{code, 0, 0, 0ms}; }

// Keys whose static shard (even split) is `shard`; distinct slots for distinct n.
std::string KeyOn(const ShardMap& map, uint32_t shard, int nth) {
  int seen = 0;
  for (int i = 0; i < 100000; ++i) {
    std::string key = "k" + std::to_string(i);
    if (map.ShardOf(key) == shard && seen++ == nth) {
      return key;
    }
  }
  ADD_FAILURE() << "no key";
  return "";
}

class DynamicClientTest : public ::testing::Test {
 protected:
  // groups[s] lists the node indexes forming shard s.
  void Build(int node_count, const std::vector<std::vector<int>>& groups) {
    auto ports = FreePorts(node_count);
    for (int n = 0; n < node_count; ++n) {
      auto node = std::make_unique<ScriptKv>();
      addrs_.push_back("127.0.0.1:" + std::to_string(ports.at(static_cast<std::size_t>(n))));
      grpc::ServerBuilder builder;
      builder.AddListeningPort(addrs_.back(), grpc::InsecureServerCredentials())
          .RegisterService(node.get());
      servers_.push_back(builder.BuildAndStart());
      ASSERT_TRUE(servers_.back() != nullptr);
      nodes_.push_back(std::move(node));
    }
    std::string spec;
    for (std::size_t s = 0; s < groups.size(); ++s) {
      spec += (s > 0 ? ";" : "") + std::to_string(s) + "=";
      for (std::size_t i = 0; i < groups[s].size(); ++i) {
        spec += (i > 0 ? "," : "") + addrs_.at(static_cast<std::size_t>(groups[s][i]));
      }
    }
    auto map = ShardMap::Parse(spec);
    if (!map.has_value()) {
      FAIL() << spec;
    }
    map_ = std::make_unique<ShardMap>(std::move(map).value());
  }
  void TearDown() override {
    for (auto& server : servers_) {
      server->Shutdown();
    }
  }
  ScriptKv& Node(std::size_t n) { return *nodes_.at(n); }

  std::vector<std::string> addrs_;
  std::vector<std::unique_ptr<ScriptKv>> nodes_;
  std::vector<std::unique_ptr<grpc::Server>> servers_;
  std::unique_ptr<ShardMap> map_;
};

// Node 0 (shard 0) refuses `slot_key` with a hint to shard 1; everything else is served.
void MoveToShard1(ScriptKv& from, const std::string& moved_key, uint64_t ver) {
  from.decide = [moved_key, ver](const std::string& key) {
    if (key == moved_key) {
      return Wrong(1, ver);
    }
    return Verdict{};
  };
}

TEST_F(DynamicClientTest, FollowsTheHintForPutGetAndDeleteAndRemembersIt) {
  Build(2, {{0}, {1}});
  ShardedClient client(*map_, 500ms, 3000ms);
  std::string moved = KeyOn(*map_, 0, 0);
  std::string other = KeyOn(*map_, 0, 1);
  ASSERT_NE(kvstore::SlotOf(moved), kvstore::SlotOf(other));
  MoveToShard1(Node(0), moved, 2);

  auto put = client.Put(moved, "v");
  ASSERT_TRUE(put.ok) << put.error;
  EXPECT_FALSE(put.retried);
  EXPECT_EQ(Node(0).calls.load(), 1);
  EXPECT_EQ(Node(1).applied.load(), 1);
  // Cached: no further trip to the old owner.
  ASSERT_TRUE(client.Get(moved).ok);
  ASSERT_TRUE(client.Delete(moved).ok);
  ASSERT_TRUE(client.Put(moved, "w").ok);
  EXPECT_EQ(Node(0).calls.load(), 1);
  EXPECT_EQ(Node(1).applied.load(), 4);
  // Only that slot moved.
  ASSERT_TRUE(client.Put(other, "x").ok);
  EXPECT_EQ(Node(0).applied.load(), 1);
  EXPECT_EQ(Node(1).applied.load(), 4);
}

TEST_F(DynamicClientTest, AnOlderHintIsIgnoredAndTheNewerCacheEntryKept) {
  Build(2, {{0}, {1}});
  ShardedClient client(*map_, 500ms, 5000ms);
  std::string key = KeyOn(*map_, 0, 0);
  MoveToShard1(Node(0), key, 5);
  ASSERT_TRUE(client.Put(key, "v").ok);  // cache: shard 1 ver 5
  // A lagging replica of shard 1 says shard 0 owns it at ver 3, twice, then catches up.
  std::atomic<int> stale{2};
  Node(1).decide = [&stale, &key](const std::string& k) {
    if (k == key && stale.fetch_sub(1) > 0) {
      return Wrong(0, 3);
    }
    return Verdict{};
  };
  auto put = client.Put(key, "w");
  ASSERT_TRUE(put.ok) << put.error;
  EXPECT_EQ(Node(0).calls.load(), 1) << "the stale hint must not send the client back to shard 0";
  EXPECT_EQ(Node(1).applied.load(), 2);
}

TEST_F(DynamicClientTest, AnEqualVersionHintDoesNotOverrideEither) {
  Build(2, {{0}, {1}});
  ShardedClient client(*map_, 500ms, 5000ms);
  std::string key = KeyOn(*map_, 0, 0);
  MoveToShard1(Node(0), key, 5);
  ASSERT_TRUE(client.Put(key, "v").ok);
  std::atomic<int> stale{1};
  Node(1).decide = [&stale, &key](const std::string& k) {
    if (k == key && stale.fetch_sub(1) > 0) {
      return Wrong(0, 5);
    }
    return Verdict{};
  };
  ASSERT_TRUE(client.Put(key, "w").ok);
  EXPECT_EQ(Node(0).calls.load(), 1);
}

struct Hostile {
  uint32_t owner;
  uint64_t ver;
  const char* name;
};

class HostileHintTest : public DynamicClientTest, public ::testing::WithParamInterface<Hostile> {};

TEST_P(HostileHintTest, IsIgnoredAndDoesNotPoisonAnySlot) {
  Build(2, {{0}, {1}});
  ShardedClient client(*map_, 300ms, 1500ms);
  std::string key = KeyOn(*map_, 0, 0);
  std::string other = KeyOn(*map_, 0, 1);
  Hostile hint = GetParam();
  std::atomic<bool> hostile{true};
  Node(0).decide = [&hostile, &key, hint](const std::string& k) {
    if (hostile && k == key) {
      return Wrong(hint.owner, hint.ver);
    }
    return Verdict{};
  };
  auto bad = client.Put(key, "v");
  EXPECT_FALSE(bad.ok);
  EXPECT_NE(bad.error.find("wrong shard"), std::string::npos) << bad.error;
  EXPECT_EQ(Node(1).calls.load(), 0) << "must not follow a hint that fails validation";
  hostile = false;
  // Neither this slot nor any other was redirected.
  ASSERT_TRUE(client.Put(key, "v").ok);
  ASSERT_TRUE(client.Put(other, "v").ok);
  EXPECT_EQ(Node(0).applied.load(), 2);
  EXPECT_EQ(Node(1).calls.load(), 0);
}

INSTANTIATE_TEST_SUITE_P(Hints, HostileHintTest,
                         ::testing::Values(Hostile{99, 2, "owner_out_of_range"},
                                           Hostile{2, 2, "owner_equals_shard_count"},
                                           Hostile{1, kMaxVer + 1, "ver_too_large"},
                                           Hostile{1, ~0ULL, "ver_max_u64"},
                                           Hostile{1, 0, "ver_zero"},
                                           Hostile{0, 2, "owner_is_the_answering_shard"}),
                         [](const auto& info) { return std::string(info.param.name); });

// The static map starts at ver 1 (documented), so a ver-1 hint can never correct it.
TEST_F(DynamicClientTest, AVersionOneHintIsIgnoredBecauseTheStaticMapStartsAtVersionOne) {
  Build(2, {{0}, {1}});
  ShardedClient client(*map_, 300ms, 1500ms);
  std::string key = KeyOn(*map_, 0, 0);
  MoveToShard1(Node(0), key, 1);
  auto put = client.Put(key, "v");
  EXPECT_FALSE(put.ok);
  EXPECT_NE(put.error.find("wrong shard"), std::string::npos) << put.error;
  EXPECT_EQ(Node(1).calls.load(), 0);
  EXPECT_EQ(Node(0).applied.load(), 0);
}

// A hint naming the answering shard itself, even with a newer ver, is not followed or cached.
TEST_F(DynamicClientTest, AHintNamingTheAnsweringShardIsNotCached) {
  Build(2, {{0}, {1}});
  ShardedClient client(*map_, 300ms, 1500ms);
  std::string key = KeyOn(*map_, 0, 0);
  std::atomic<bool> bad{true};
  Node(0).decide = [&bad, &key](const std::string& k) {
    if (bad && k == key) {
      return Wrong(0, 50);
    }
    return Verdict{};
  };
  EXPECT_FALSE(client.Put(key, "v").ok);
  bad = false;
  ASSERT_TRUE(client.Put(key, "v").ok);
  EXPECT_EQ(Node(1).calls.load(), 0);
}

TEST_F(DynamicClientTest, AHintAtTheVersionCeilingIsAccepted) {
  Build(2, {{0}, {1}});
  ShardedClient client(*map_, 500ms, 3000ms);
  std::string key = KeyOn(*map_, 0, 0);
  MoveToShard1(Node(0), key, kMaxVer);
  ASSERT_TRUE(client.Put(key, "v").ok);
  EXPECT_EQ(Node(1).applied.load(), 1);
}

TEST_F(DynamicClientTest, MigratingIsRetriedOnTheSameShardUntilTheMoveCompletes) {
  Build(2, {{0}, {1}});
  ShardedClient client(*map_, 500ms, 5000ms);
  std::string key = KeyOn(*map_, 0, 0);
  std::atomic<int> left{3};
  Node(0).decide = [&left](const std::string&) {
    if (left.fetch_sub(1) > 0) {
      return Code(v1::MIGRATING);
    }
    return Verdict{};
  };
  auto start = std::chrono::steady_clock::now();
  auto put = client.Put(key, "v");
  auto elapsed = std::chrono::steady_clock::now() - start;
  ASSERT_TRUE(put.ok) << put.error;
  EXPECT_FALSE(put.retried) << "MIGRATING is a definite non-application";
  EXPECT_EQ(Node(0).calls.load(), 4);
  EXPECT_EQ(Node(0).applied.load(), 1);
  EXPECT_GE(elapsed, 100ms) << "retries must back off";
  EXPECT_EQ(Node(1).calls.load(), 0);
}

TEST_F(DynamicClientTest, MigratingThatNeverEndsFailsAtTheDeadlineWithoutSuccess) {
  Build(2, {{0}, {1}});
  ShardedClient client(*map_, 300ms, 1200ms);
  std::string key = KeyOn(*map_, 0, 0);
  Node(0).decide = [](const std::string&) { return Code(v1::MIGRATING); };
  for (int op = 0; op < 3; ++op) {
    auto start = std::chrono::steady_clock::now();
    KvClient::Result result;
    if (op == 0) {
      result = client.Put(key, "v");
    } else if (op == 1) {
      result = client.Get(key);
    } else {
      result = client.Delete(key);
    }
    EXPECT_FALSE(result.ok) << op;
    EXPECT_LT(std::chrono::steady_clock::now() - start, 4s) << op;
    EXPECT_FALSE(result.retried) << op;
  }
  EXPECT_EQ(Node(0).applied.load(), 0);
}

TEST_F(DynamicClientTest, MigratingAfterARedirectRetriesTheNewOwner) {
  Build(2, {{0}, {1}});
  ShardedClient client(*map_, 500ms, 5000ms);
  std::string key = KeyOn(*map_, 0, 0);
  MoveToShard1(Node(0), key, 2);
  std::atomic<int> left{2};
  Node(1).decide = [&left](const std::string&) {
    if (left.fetch_sub(1) > 0) {
      return Code(v1::MIGRATING);
    }
    return Verdict{};
  };
  auto put = client.Put(key, "v");
  ASSERT_TRUE(put.ok) << put.error;
  EXPECT_EQ(Node(0).calls.load(), 1);
  EXPECT_EQ(Node(1).calls.load(), 3);
}

TEST_F(DynamicClientTest, PingPongHintsStopAtTheRedirectCap) {
  Build(2, {{0}, {1}});
  ShardedClient client(*map_, 500ms, 5000ms);
  std::string key = KeyOn(*map_, 0, 0);
  std::atomic<uint64_t> ver{2};
  Node(0).decide = [&](const std::string&) { return Wrong(1, ver.fetch_add(1)); };
  Node(1).decide = [&](const std::string&) { return Wrong(0, ver.fetch_add(1)); };
  auto put = client.Put(key, "v");
  EXPECT_FALSE(put.ok);
  EXPECT_NE(put.error.find("wrong shard"), std::string::npos) << put.error;
  int total = Node(0).calls.load() + Node(1).calls.load();
  EXPECT_EQ(total, ShardedClient::kMaxRedirects + 1);
  EXPECT_EQ(Node(0).applied.load() + Node(1).applied.load(), 0);
}

TEST_F(DynamicClientTest, WithoutAHintItRefreshesFromGetSlotMapAndRetries) {
  Build(2, {{0}, {1}});
  ShardedClient client(*map_, 500ms, 3000ms);
  std::string key = KeyOn(*map_, 0, 0);
  std::string other = KeyOn(*map_, 0, 1);
  MoveToShard1(Node(0), key, 0);  // hint without a version: unusable
  {
    std::lock_guard lock(Node(0).mutex);
    for (uint32_t slot = 0; slot < kvstore::kSlots; ++slot) {
      Node(0).slot_map.emplace_back(map_->ShardOfSlot(slot), 1);
    }
    Node(0).slot_map.at(kvstore::SlotOf(key)) = {1, 2};
  }
  auto put = client.Put(key, "v");
  ASSERT_TRUE(put.ok) << put.error;
  EXPECT_EQ(Node(0).slot_map_calls.load(), 1);
  EXPECT_EQ(Node(1).applied.load(), 1);
  ASSERT_TRUE(client.Get(key).ok);
  EXPECT_EQ(Node(0).calls.load(), 1);
  ASSERT_TRUE(client.Put(other, "x").ok);
  EXPECT_EQ(Node(0).applied.load(), 1);
}

TEST_F(DynamicClientTest, RefreshMergesTheNodesOfTheShardByHighestVersion) {
  Build(4, {{0, 1}, {2}, {3}});
  ShardedClient client(*map_, 500ms, 3000ms);
  std::string key = KeyOn(*map_, 0, 0);
  uint32_t slot = kvstore::SlotOf(key);
  auto table = [&](uint32_t owner, uint64_t ver) {
    std::vector<std::pair<uint32_t, uint64_t>> table;
    for (uint32_t s = 0; s < kvstore::kSlots; ++s) {
      table.emplace_back(map_->ShardOfSlot(s), 1);
    }
    table.at(slot) = {owner, ver};
    return table;
  };
  Node(0).decide = [&](const std::string&) { return Wrong(1, 0); };
  Node(0).slot_map = table(1, 2);
  Node(1).slot_map = table(2, 3);  // the newer fact: shard 2 at ver 3
  auto put = client.Put(key, "v");
  ASSERT_TRUE(put.ok) << put.error;
  EXPECT_EQ(Node(3).applied.load(), 1);
  EXPECT_EQ(Node(2).calls.load(), 0);
}

TEST_F(DynamicClientTest, RefreshIgnoresInvalidEntriesAndStaleVersions) {
  Build(2, {{0}, {1}});
  ShardedClient client(*map_, 300ms, 1500ms);
  std::string key = KeyOn(*map_, 0, 0);
  std::string other = KeyOn(*map_, 0, 1);
  Node(0).decide = [&](const std::string& k) {
    if (k == key) {
      return Wrong(0, 0);
    }
    return Verdict{};
  };
  std::vector<std::pair<uint32_t, uint64_t>> table;
  for (uint32_t s = 0; s < kvstore::kSlots; ++s) {
    table.emplace_back(map_->ShardOfSlot(s), 1);
  }
  table.at(kvstore::SlotOf(key)) = {1, 1};     // not newer than the cached ver 1
  table.at(kvstore::SlotOf(other)) = {77, 9};  // hostile owner
  Node(0).slot_map = table;
  auto put = client.Put(key, "v");
  EXPECT_FALSE(put.ok);
  EXPECT_NE(put.error.find("wrong shard"), std::string::npos) << put.error;
  EXPECT_EQ(Node(0).slot_map_calls.load(), 1) << "one refresh per operation";
  EXPECT_EQ(Node(1).calls.load(), 0);
  ASSERT_TRUE(client.Put(other, "v").ok);
  EXPECT_EQ(Node(0).applied.load(), 1);
}

TEST_F(DynamicClientTest, RedirectAfterATimedOutAttemptReportsTheWriteAsRetried) {
  Build(3, {{0, 1}, {2}});
  ShardedClient client(*map_, 200ms, 5000ms);
  std::string key = KeyOn(*map_, 0, 0);
  // Node 0 swallows the first request (client times out; it may have applied), node 1 then says
  // the slot belongs to shard 1.
  std::atomic<int> first{1};
  Node(0).decide = [&first](const std::string&) {
    if (first.fetch_sub(1) > 0) {
      return Verdict{v1::OK, 0, 0, 600ms};
    }
    return Wrong(1, 2);
  };
  Node(1).decide = [](const std::string&) { return Wrong(1, 2); };
  auto put = client.Put(key, "v");
  ASSERT_TRUE(put.ok) << put.error;
  EXPECT_TRUE(put.retried) << "an earlier attempt timed out and may have been applied";
}

TEST_F(DynamicClientTest, ManyThreadsRedirectAndShareTheCacheSafely) {
  Build(2, {{0}, {1}});
  ShardedClient client(*map_, 1000ms, 5000ms);
  std::vector<std::string> keys;
  keys.reserve(6);
  for (int n = 0; n < 6; ++n) {
    keys.push_back(KeyOn(*map_, 0, n));
  }
  Node(0).decide = [&keys](const std::string& key) {
    if (key != keys.back()) {
      return Wrong(1, 2);
    }
    return Verdict{};
  };
  constexpr int kThreads = 8;
  constexpr int kOps = 60;
  std::atomic<int> failures{0};
  std::vector<std::thread> threads;
  threads.reserve(kThreads);
  for (int t = 0; t < kThreads; ++t) {
    threads.emplace_back([&, t] {
      for (int i = 0; i < kOps; ++i) {
        const std::string& key = keys.at(static_cast<std::size_t>((t + i) % 6));
        KvClient::Result result;
        if (i % 3 == 0) {
          result = client.Put(key, "v");
        } else if (i % 3 == 1) {
          result = client.Get(key);
        } else {
          result = client.Delete(key);
        }
        if (!result.ok) {
          ++failures;
        }
      }
    });
  }
  for (auto& thread : threads) {
    thread.join();
  }
  EXPECT_EQ(failures.load(), 0);
  // 5 moved slots: each refused at most once per racing thread, the 6th always stays on shard 0.
  EXPECT_LE(Node(0).calls.load() - Node(0).applied.load(), 5 * kThreads);
  EXPECT_EQ(Node(0).applied.load() + Node(1).applied.load(), kThreads * kOps);
}

// ---- real servers: slots moved with raw slot commands ----

class RealMoveTest : public ::testing::Test {
 protected:
  void SetUp() override {
    static std::atomic<int> counter{0};
    dir_ = fs::temp_directory_path() /
           ("kvstore_dyn_" + std::to_string(getpid()) + "_" + std::to_string(counter++));
    fs::create_directories(dir_);
    for (uint32_t id = 0; id < 2; ++id) {
      kvstore::ServerConfig config{1, "127.0.0.1:0", {}, dir_ / std::to_string(id)};
      config.raft = {20ms, 40ms, 10ms};
      config.shard_id = id;
      config.shard_count = 2;
      servers_.push_back(std::make_unique<kvstore::KvServer>(config));
      servers_.back()->Start();
    }
    std::string spec;
    for (std::size_t id = 0; id < 2; ++id) {
      auto& server = *servers_.at(id);
      ASSERT_TRUE(WaitFor([&] { return server.Raft().GetRole() == kvstore::Role::kLeader; }));
      spec +=
          (id > 0 ? ";" : "") + std::to_string(id) + "=127.0.0.1:" + std::to_string(server.Port());
    }
    auto map = ShardMap::Parse(spec);
    if (!map.has_value()) {
      FAIL() << spec;
    }
    map_ = std::make_unique<ShardMap>(std::move(map).value());
    // Wait for SLOT_INIT on both: until then ops answer UNAVAILABLE.
    ShardedClient probe(*map_, 300ms, 10000ms);
    ASSERT_TRUE(probe.Put(KeyOn(*map_, 0, 5), "p").ok);
    ASSERT_TRUE(probe.Put(KeyOn(*map_, 1, 5), "p").ok);
  }
  void TearDown() override {
    servers_.clear();
    fs::remove_all(dir_);
  }
  // NOLINTNEXTLINE(bugprone-easily-swappable-parameters): test helper, (slot, peer, ver)
  static SlotCommand Cmd(SlotCommand::Kind kind, uint32_t slot, uint32_t peer, uint64_t ver) {
    SlotCommand cmd;
    cmd.kind = kind;
    cmd.slot = slot;
    cmd.peer = peer;
    cmd.ver = ver;
    return cmd;
  }
  void Move0To1(uint32_t slot, uint64_t ver, bool commit) {
    ASSERT_TRUE(
        servers_[1]->ProposeSlotCommandForTest(Cmd(SlotCommand::kImportBegin, slot, 0, ver)));
    ASSERT_TRUE(
        servers_[0]->ProposeSlotCommandForTest(Cmd(SlotCommand::kExportBegin, slot, 1, ver)));
    ASSERT_TRUE(servers_[0]->ProposeSlotCommandForTest(Cmd(SlotCommand::kHandoff, slot, 1, ver)));
    if (commit) {
      ASSERT_TRUE(
          servers_[1]->ProposeSlotCommandForTest(Cmd(SlotCommand::kImportCommit, slot, 0, ver)));
    }
  }

  fs::path dir_;
  std::vector<std::unique_ptr<kvstore::KvServer>> servers_;
  std::unique_ptr<ShardMap> map_;
};

TEST_F(RealMoveTest, ClientFollowsAMovedSlotAndTheOldOwnerNeverAppliesTheWrite) {
  std::string key = KeyOn(*map_, 0, 0);
  std::string other = KeyOn(*map_, 0, 1);
  uint32_t slot = kvstore::SlotOf(key);
  ShardedClient client(*map_, 500ms, 10000ms);
  ASSERT_TRUE(client.Put(key, "before").ok);
  Move0To1(slot, 2, true);
  auto put = client.Put(key, "after");
  ASSERT_TRUE(put.ok) << put.error;
  EXPECT_EQ(servers_[1]->StoreForTest().Get(key).value_or("<missing>"), "after");
  EXPECT_EQ(servers_[0]->StoreForTest().Get(key).value_or("<missing>"), "before");
  auto got = client.Get(key);
  ASSERT_TRUE(got.ok) << got.error;
  EXPECT_EQ(got.value, "after");
  auto del = client.Delete(key);
  ASSERT_TRUE(del.ok) << del.error;
  EXPECT_TRUE(del.existed);
  // Other slots of shard 0 still go to shard 0.
  ASSERT_TRUE(client.Put(other, "x").ok);
  EXPECT_EQ(servers_[0]->StoreForTest().Get(other).value_or("<missing>"), "x");
}

TEST_F(RealMoveTest, AFreshClientLearnsAMovedSlotFromTheServersHint) {
  std::string key = KeyOn(*map_, 0, 0);
  Move0To1(kvstore::SlotOf(key), 2, true);
  ShardedClient fresh(*map_, 500ms, 10000ms);  // static map says shard 0
  auto got = fresh.Get(key);
  ASSERT_TRUE(got.ok) << got.error;
  EXPECT_FALSE(got.found);
}

TEST_F(RealMoveTest, AWriteDuringTheMoveWaitsForItAndLandsOnTheNewOwner) {
  std::string key = KeyOn(*map_, 0, 0);
  uint32_t slot = kvstore::SlotOf(key);
  ShardedClient client(*map_, 500ms, 15000ms);
  Move0To1(slot, 2, false);  // exported, handed off, not yet committed on shard 1: MIGRATING
  std::atomic<bool> done{false};
  KvClient::Result put;
  std::thread writer([&] {
    put = client.Put(key, "during");
    done = true;
  });
  std::this_thread::sleep_for(300ms);
  EXPECT_FALSE(done.load()) << "the write must not finish while the slot is in flight";
  ASSERT_TRUE(servers_[1]->ProposeSlotCommandForTest(Cmd(SlotCommand::kImportCommit, slot, 0, 2)));
  writer.join();
  ASSERT_TRUE(put.ok) << put.error;
  EXPECT_EQ(servers_[1]->StoreForTest().Get(key).value_or("<missing>"), "during");
  EXPECT_FALSE(servers_[0]->StoreForTest().Get(key).has_value());
}

TEST_F(RealMoveTest, AWriteDuringAFrozenSlotNeverReportsSuccessAndFailsAtTheDeadline) {
  std::string key = KeyOn(*map_, 0, 0);
  uint32_t slot = kvstore::SlotOf(key);
  ASSERT_TRUE(servers_[0]->ProposeSlotCommandForTest(Cmd(SlotCommand::kExportBegin, slot, 1, 2)));
  ShardedClient client(*map_, 300ms, 1500ms);
  auto put = client.Put(key, "frozen");
  EXPECT_FALSE(put.ok);
  EXPECT_FALSE(servers_[0]->StoreForTest().Get(key).has_value());
  // Reads still work while exporting.
  EXPECT_TRUE(client.Get(key).ok);
}

}  // namespace
