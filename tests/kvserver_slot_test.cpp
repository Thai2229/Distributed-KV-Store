#include <fcntl.h>
#include <grpcpp/grpcpp.h>
#include <gtest/gtest.h>
#include <sys/wait.h>
#include <unistd.h>

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <csignal>
#include <cstdint>
#include <filesystem>
#include <fstream>
#include <functional>
#include <iterator>
#include <memory>
#include <mutex>
#include <optional>
#include <stdexcept>
#include <string>
#include <thread>
#include <vector>

#include "cluster_fixture.h"
#include "kv.grpc.pb.h"
#include "kvstore/crc32.h"
#include "kvstore/kv_client.h"
#include "kvstore/kv_server.h"
#include "kvstore/shard_map.h"
#include "kvstore/slot_table.h"
#include "kvstore/snapshot_file.h"
#include "net_util.h"

namespace v1 = kvstore::v1;
namespace fs = std::filesystem;
using kvstore::SlotCommand;
using namespace std::chrono_literals;

namespace {

constexpr uint32_t kShard0 = 0;
constexpr uint32_t kShard1 = 1;

std::unique_ptr<v1::KvService::Stub> StubFor(const std::string& addr) {
  return v1::KvService::NewStub(grpc::CreateChannel(addr, grpc::InsecureChannelCredentials()));
}

grpc::ClientContext& Deadline(grpc::ClientContext& ctx) {
  ctx.set_deadline(std::chrono::system_clock::now() + 10s);
  return ctx;
}

struct Reply {
  int code = -1;  // -1: the RPC itself failed
  uint32_t owner_shard = 0;
  uint64_t owner_ver = 0;
  bool found = false;
  std::string value;
};

// NOLINTNEXTLINE(bugprone-easily-swappable-parameters): test helper, (addr, key, value)
Reply Put(const std::string& addr, const std::string& key, const std::string& value) {
  grpc::ClientContext ctx;
  v1::PutRequest request;
  request.set_key(key);
  request.set_value(value);
  v1::PutResponse response;
  Reply reply;
  if (StubFor(addr)->Put(&Deadline(ctx), request, &response).ok()) {
    reply.code = static_cast<int>(response.code());
    reply.owner_shard = response.owner_shard();
    reply.owner_ver = response.owner_ver();
  }
  return reply;
}

// NOLINTNEXTLINE(bugprone-easily-swappable-parameters): test helper, (addr, key)
Reply Get(const std::string& addr, const std::string& key) {
  grpc::ClientContext ctx;
  v1::GetRequest request;
  request.set_key(key);
  v1::GetResponse response;
  Reply reply;
  if (StubFor(addr)->Get(&Deadline(ctx), request, &response).ok()) {
    reply.code = static_cast<int>(response.code());
    reply.owner_shard = response.owner_shard();
    reply.owner_ver = response.owner_ver();
    reply.found = response.found();
    reply.value = response.value();
  }
  return reply;
}

// NOLINTNEXTLINE(bugprone-easily-swappable-parameters): test helper, (addr, key)
Reply Delete(const std::string& addr, const std::string& key) {
  grpc::ClientContext ctx;
  v1::DeleteRequest request;
  request.set_key(key);
  v1::DeleteResponse response;
  Reply reply;
  if (StubFor(addr)->Delete(&Deadline(ctx), request, &response).ok()) {
    reply.code = static_cast<int>(response.code());
    reply.owner_shard = response.owner_shard();
    reply.owner_ver = response.owner_ver();
  }
  return reply;
}

// code is UNAVAILABLE if the RPC itself failed.
v1::GetSlotMapResponse SlotMap(const std::string& addr) {
  grpc::ClientContext ctx;
  v1::GetSlotMapResponse response;
  if (!StubFor(addr)->GetSlotMap(&Deadline(ctx), v1::GetSlotMapRequest(), &response).ok()) {
    response.Clear();
    response.set_code(v1::UNAVAILABLE);
  }
  return response;
}

bool Initialized(const std::string& addr) {
  auto map = SlotMap(addr);
  return map.code() == v1::OK && map.initialized();
}

// The whole table of one replica as bytes ("" if unreachable), for equality checks.
std::string MapBytes(const std::string& addr) {
  auto map = SlotMap(addr);
  if (map.code() != v1::OK) {
    return "";
  }
  return map.SerializeAsString();
}

uint32_t ShardOfKey(const std::string& key, uint32_t count) {
  return kvstore::ShardOfSlot(kvstore::SlotOf(key), count);
}

// The nth small key owned by `shard` of `count` (n counts from 0).
// NOLINTNEXTLINE(bugprone-easily-swappable-parameters): test helper, (shard, count, nth)
std::string KeyFor(uint32_t shard, uint32_t count, int nth = 0) {
  int seen = 0;
  for (int i = 0; i < 100000; ++i) {
    std::string key = "k" + std::to_string(i);
    if (ShardOfKey(key, count) == shard && seen++ == nth) {
      return key;
    }
  }
  ADD_FAILURE() << "no key for shard " << shard;
  return "";
}

// NOLINTNEXTLINE(bugprone-easily-swappable-parameters): test helper, (slot, peer, ver)
SlotCommand Cmd(SlotCommand::Kind kind, uint32_t slot, uint32_t peer, uint64_t ver) {
  SlotCommand cmd;
  cmd.kind = kind;
  cmd.slot = slot;
  cmd.peer = peer;
  cmd.ver = ver;
  return cmd;
}

// A Put/Delete log entry as a proposer would write it (see kv_server.cpp), proposed directly so a
// test can place it at an exact log position.
std::string RawCommand(char op, const std::string& key, const std::string& value) {
  std::string command(1, op);
  auto put_u64 = [&command](uint64_t v) {
    for (int shift = 0; shift < 64; shift += 8) {
      command.push_back(static_cast<char>(v >> shift));
    }
  };
  put_u64(7);
  static std::atomic<uint64_t> seq{1};
  put_u64(seq++);
  put_u64(key.size());
  command += key;
  command += value;
  return command;
}

class KvServerSlotTest : public ::testing::Test {
 protected:
  void SetUp() override {
    static std::atomic<int> counter{0};
    dir_ = fs::temp_directory_path() /
           ("kvstore_slot_" + std::to_string(getpid()) + "_" + std::to_string(counter++));
    fs::create_directories(dir_);
  }
  void TearDown() override { fs::remove_all(dir_); }

  // Single-node shard `id` of `count`, started and leading with an initialized table.
  // NOLINTNEXTLINE(bugprone-easily-swappable-parameters): test helper, (id, count)
  std::unique_ptr<kvstore::KvServer> StartSingle(uint32_t id, uint32_t count,
                                                 const std::string& name,
                                                 std::function<void()> gate = {}) {
    kvstore::ServerConfig config{1, "127.0.0.1:0", {}, dir_ / name};
    config.raft = {20ms, 40ms, 10ms};
    config.shard_id = id;
    config.shard_count = count;
    config.submit_test_gate = std::move(gate);
    auto server = std::make_unique<kvstore::KvServer>(config);
    server->Start();
    EXPECT_TRUE(WaitFor([&] { return server->Raft().GetRole() == kvstore::Role::kLeader; }));
    EXPECT_TRUE(WaitFor([&] { return Initialized(Addr(server->Port())); }));
    return server;
  }
  static std::string AddrOf(const kvstore::KvServer& server) { return Addr(server.Port()); }

  fs::path dir_;
};

// ---- table lives in the replicated state machine ----

TEST_F(KvServerSlotTest, EvenInitIsReplicatedToEveryReplicaAndMatchesTheStaticAssignment) {
  Cluster cluster(3, dir_);
  cluster.shard_id = kShard1;
  cluster.shard_count = 3;
  cluster.StartAll();
  ASSERT_GE(cluster.WaitLeader(), 0);
  for (int i = 0; i < 3; ++i) {
    ASSERT_TRUE(WaitFor([&] { return Initialized(cluster.Address(i)); })) << "replica " << i;
  }
  std::string first = MapBytes(cluster.Address(0));
  for (int i = 0; i < 3; ++i) {
    auto map = SlotMap(cluster.Address(i));
    ASSERT_EQ(map.code(), v1::OK);
    EXPECT_EQ(map.shard_id(), kShard1);
    ASSERT_EQ(map.slots_size(), 256);
    for (uint32_t slot = 0; slot < 256; ++slot) {
      const v1::SlotEntry& entry = map.slots(static_cast<int>(slot));
      uint32_t want = kvstore::ShardOfSlot(slot, 3);
      EXPECT_EQ(entry.owner(), want) << "slot " << slot;
      EXPECT_EQ(entry.ver(), 1U);
      if (want == kShard1) {
        EXPECT_EQ(entry.state(), v1::SLOT_OWNED);
      } else {
        EXPECT_EQ(entry.state(), v1::SLOT_NOT_OWNED);
      }
    }
    EXPECT_EQ(map.SerializeAsString(), first) << "replica " << i;
  }
}

TEST_F(KvServerSlotTest, InitialSlotsNoneOwnsNothingAndAnswersWrongShardWithAHint) {
  Cluster cluster(3, dir_);
  cluster.shard_id = 2;
  cluster.shard_count = 3;
  cluster.initial_slots = kvstore::InitialSlots::kNone;
  cluster.StartAll();
  int leader = cluster.WaitLeader();
  ASSERT_GE(leader, 0);
  for (int i = 0; i < 3; ++i) {
    ASSERT_TRUE(WaitFor([&] { return Initialized(cluster.Address(i)); })) << "replica " << i;
    auto map = SlotMap(cluster.Address(i));
    ASSERT_EQ(map.code(), v1::OK);
    for (const v1::SlotEntry& entry : map.slots()) {
      EXPECT_EQ(entry.state(), v1::SLOT_NOT_OWNED);
      EXPECT_NE(entry.owner(), 2U);
      EXPECT_EQ(entry.ver(), 1U);
    }
  }
  for (uint32_t shard : {0U, 1U, 2U}) {
    std::string key = KeyFor(shard, 3);
    Reply put = Put(cluster.Address(leader), key, "v");
    EXPECT_EQ(put.code, v1::WRONG_SHARD) << key;
    EXPECT_NE(put.owner_shard, 2U);
    EXPECT_EQ(put.owner_ver, 1U);
    EXPECT_EQ(Get(cluster.Address(leader), key).code, v1::WRONG_SHARD) << key;
    EXPECT_EQ(Delete(cluster.Address(leader), key).code, v1::WRONG_SHARD) << key;
  }
}

TEST_F(KvServerSlotTest, InitialSlotsNoneWithASingleShardIsRejected) {
  kvstore::ServerConfig config{1, "127.0.0.1:0", {}, dir_ / "none1"};
  config.initial_slots = kvstore::InitialSlots::kNone;
  EXPECT_THROW(kvstore::KvServer server(config), std::invalid_argument);
  config.shard_count = 2;
  EXPECT_NO_THROW(kvstore::KvServer server(config));
}

TEST_F(KvServerSlotTest, GetSlotMapReportsStatesOwnersAndVersionsOfALocalReplica) {
  auto server = StartSingle(kShard0, 2, "map");
  std::string addr = AddrOf(*server);
  uint32_t mine = kvstore::SlotOf(KeyFor(kShard0, 2));
  uint32_t theirs = kvstore::SlotOf(KeyFor(kShard1, 2));
  ASSERT_TRUE(server->ProposeSlotCommandForTest(Cmd(SlotCommand::kExportBegin, mine, 1, 2)));
  ASSERT_TRUE(server->ProposeSlotCommandForTest(Cmd(SlotCommand::kImportBegin, theirs, 1, 3)));
  auto map = SlotMap(addr);
  ASSERT_EQ(map.code(), v1::OK);
  EXPECT_EQ(map.code(), v1::OK);
  EXPECT_TRUE(map.initialized());
  ASSERT_EQ(map.slots_size(), 256);
  const v1::SlotEntry& exporting = map.slots(static_cast<int>(mine));
  EXPECT_EQ(exporting.state(), v1::SLOT_EXPORTING);
  EXPECT_EQ(exporting.owner(), kShard0);
  EXPECT_EQ(exporting.peer(), kShard1);
  EXPECT_EQ(exporting.ver(), 1U);  // pending ver is ver + 1
  const v1::SlotEntry& importing = map.slots(static_cast<int>(theirs));
  EXPECT_EQ(importing.state(), v1::SLOT_IMPORTING);
  EXPECT_EQ(importing.owner(), kShard1);
  EXPECT_EQ(importing.ver(), 2U);  // ImportBegin(ver 3) raises the recorded ver to 2
}

// ---- reads and writes honour the table ----

TEST_F(KvServerSlotTest, ReadsAreServedWhileExportingAndRefusedOnceHandedOff) {
  auto server = StartSingle(kShard0, 2, "reads");
  std::string addr = AddrOf(*server);
  std::string key = KeyFor(kShard0, 2);
  uint32_t slot = kvstore::SlotOf(key);
  ASSERT_EQ(Put(addr, key, "v1").code, v1::OK);

  ASSERT_TRUE(server->ProposeSlotCommandForTest(Cmd(SlotCommand::kExportBegin, slot, 1, 2)));
  Reply got = Get(addr, key);
  EXPECT_EQ(got.code, v1::OK);
  EXPECT_TRUE(got.found);
  EXPECT_EQ(got.value, "v1");
  EXPECT_EQ(Put(addr, key, "v2").code, v1::MIGRATING);
  EXPECT_EQ(Delete(addr, key).code, v1::MIGRATING);

  ASSERT_TRUE(server->ProposeSlotCommandForTest(Cmd(SlotCommand::kHandoff, slot, 1, 2)));
  got = Get(addr, key);
  EXPECT_EQ(got.code, v1::WRONG_SHARD);
  EXPECT_EQ(got.owner_shard, kShard1);
  EXPECT_EQ(got.owner_ver, 2U);
  Reply put = Put(addr, key, "v3");
  EXPECT_EQ(put.code, v1::WRONG_SHARD);
  EXPECT_EQ(put.owner_shard, kShard1);
  EXPECT_EQ(put.owner_ver, 2U);
  // The data stays for a rollback until PURGE.
  EXPECT_EQ(server->StoreForTest().Get(key).value_or("<missing>"), "v1");
  // Other slots are unaffected.
  std::string other = KeyFor(kShard0, 2, 1);
  ASSERT_NE(kvstore::SlotOf(other), slot);
  EXPECT_EQ(Put(addr, other, "x").code, v1::OK);
}

TEST_F(KvServerSlotTest, AnImportingSlotAnswersMigratingToReadsAndWrites) {
  auto server = StartSingle(kShard0, 2, "importing");
  std::string addr = AddrOf(*server);
  std::string key = KeyFor(kShard1, 2);
  uint32_t slot = kvstore::SlotOf(key);
  EXPECT_EQ(Get(addr, key).code, v1::WRONG_SHARD);
  ASSERT_TRUE(server->ProposeSlotCommandForTest(Cmd(SlotCommand::kImportBegin, slot, 1, 2)));
  EXPECT_EQ(Get(addr, key).code, v1::MIGRATING);
  EXPECT_EQ(Put(addr, key, "v").code, v1::MIGRATING);
  EXPECT_EQ(Delete(addr, key).code, v1::MIGRATING);
  ASSERT_TRUE(server->ProposeSlotCommandForTest(Cmd(SlotCommand::kImportCommit, slot, 1, 2)));
  EXPECT_EQ(Put(addr, key, "v").code, v1::OK);
  Reply got = Get(addr, key);
  EXPECT_EQ(got.code, v1::OK);
  EXPECT_EQ(got.value, "v");
}

TEST_F(KvServerSlotTest, MigratingAndWrongShardRepliesAreCountedInTheOutcomeMetrics) {
  auto server = StartSingle(kShard0, 2, "metrics");
  std::string addr = AddrOf(*server);
  std::string theirs = KeyFor(kShard1, 2);
  uint32_t slot = kvstore::SlotOf(theirs);
  EXPECT_EQ(Get(addr, theirs).code, v1::WRONG_SHARD);
  ASSERT_TRUE(server->ProposeSlotCommandForTest(Cmd(SlotCommand::kImportBegin, slot, 1, 2)));
  EXPECT_EQ(Get(addr, theirs).code, v1::MIGRATING);
  EXPECT_EQ(Put(addr, theirs, "v").code, v1::MIGRATING);
  EXPECT_EQ(Delete(addr, theirs).code, v1::MIGRATING);
  grpc::ClientContext ctx;
  v1::StatusResponse status;
  ASSERT_TRUE(StubFor(addr)->Status(&Deadline(ctx), v1::StatusRequest(), &status).ok());
  EXPECT_EQ(status.metrics().client_migrating(), 3U);
  EXPECT_EQ(status.metrics().client_wrong_shard(), 1U);
  EXPECT_EQ(status.metrics().puts_ok(), 0U);
}

// A follower's table may be stale, so while a leader is known the follower redirects instead of
// answering WRONG_SHARD or MIGRATING from it.
TEST_F(KvServerSlotTest, FollowersRedirectToTheLeaderInsteadOfAnsweringFromTheirOwnTable) {
  Cluster cluster(3, dir_);
  cluster.shard_count = 2;
  cluster.StartAll();
  int leader = cluster.WaitLeader();
  ASSERT_GE(leader, 0);
  ASSERT_TRUE(WaitFor([&] { return Initialized(cluster.Address(leader)); }));
  std::string foreign = KeyFor(kShard1, 2);
  std::string own = KeyFor(kShard0, 2);
  ASSERT_TRUE(cluster.Server(leader).ProposeSlotCommandForTest(
      Cmd(SlotCommand::kExportBegin, kvstore::SlotOf(own), 1, 2)));
  for (int i = 0; i < 3; ++i) {
    if (i == leader) {
      EXPECT_EQ(Put(cluster.Address(i), foreign, "v").code, v1::WRONG_SHARD);
      EXPECT_EQ(Put(cluster.Address(i), own, "v").code, v1::MIGRATING);
      continue;
    }
    ASSERT_TRUE(WaitFor([&] { return cluster.Raft(i).LeaderId().has_value(); }));
    for (const std::string& key : {foreign, own}) {
      EXPECT_EQ(Put(cluster.Address(i), key, "v").code, v1::NOT_LEADER) << "node " << i;
      EXPECT_EQ(Get(cluster.Address(i), key).code, v1::NOT_LEADER) << "node " << i;
      EXPECT_EQ(Delete(cluster.Address(i), key).code, v1::NOT_LEADER) << "node " << i;
    }
  }
}

TEST_F(KvServerSlotTest, PurgeDeletesTheSlotsKeysFromTheStore) {
  auto server = StartSingle(kShard0, 2, "purge");
  std::string addr = AddrOf(*server);
  std::string key = KeyFor(kShard0, 2);
  std::string other = KeyFor(kShard0, 2, 1);
  uint32_t slot = kvstore::SlotOf(key);
  ASSERT_NE(slot, kvstore::SlotOf(other));
  ASSERT_EQ(Put(addr, key, "a").code, v1::OK);
  ASSERT_EQ(Put(addr, other, "b").code, v1::OK);
  ASSERT_TRUE(server->ProposeSlotCommandForTest(Cmd(SlotCommand::kExportBegin, slot, 1, 2)));
  ASSERT_TRUE(server->ProposeSlotCommandForTest(Cmd(SlotCommand::kHandoff, slot, 1, 2)));
  ASSERT_TRUE(server->ProposeSlotCommandForTest(Cmd(SlotCommand::kPurge, slot, 1, 2)));
  EXPECT_FALSE(server->StoreForTest().Get(key).has_value());
  EXPECT_TRUE(server->StoreForTest().Get(other).has_value());
  EXPECT_EQ(Get(addr, key).code, v1::WRONG_SHARD);
}

// A Put that passed the handler's slot check and is proposed after the HANDOFF committed must not
// apply, on any replica, and its client must see WRONG_SHARD with the new owner.
class Gate {
 public:
  void Arm() { armed_ = true; }
  void Pass() {
    std::unique_lock lock(mutex_);
    if (!armed_.exchange(false)) {
      return;
    }
    entered_ = true;
    cv_.notify_all();
    cv_.wait(lock, [&] { return released_; });
  }
  void WaitEntered() {
    std::unique_lock lock(mutex_);
    ASSERT_TRUE(cv_.wait_for(lock, 10s, [&] { return entered_; }));
  }
  void Release() {
    {
      std::lock_guard lock(mutex_);
      released_ = true;
    }
    cv_.notify_all();
  }

 private:
  std::mutex mutex_;
  std::condition_variable cv_;
  std::atomic<bool> armed_{false};
  bool entered_ = false;
  bool released_ = false;
};

TEST_F(KvServerSlotTest, APutCommittedAfterTheHandoffIsSkippedAndTheClientGetsWrongShard) {
  Gate gate;
  auto server = StartSingle(kShard0, 2, "late", [&gate] { gate.Pass(); });
  std::string addr = AddrOf(*server);
  std::string key = KeyFor(kShard0, 2);
  uint32_t slot = kvstore::SlotOf(key);
  ASSERT_EQ(Put(addr, key, "before").code, v1::OK);  // proposed and applied before the HANDOFF

  gate.Arm();
  Reply late;
  {
    std::jthread putter([&] { late = Put(addr, key, "after"); });
    gate.WaitEntered();
    ASSERT_TRUE(server->ProposeSlotCommandForTest(Cmd(SlotCommand::kExportBegin, slot, 1, 2)));
    ASSERT_TRUE(server->ProposeSlotCommandForTest(Cmd(SlotCommand::kHandoff, slot, 1, 2)));
    gate.Release();
  }
  EXPECT_EQ(late.code, v1::WRONG_SHARD);
  EXPECT_EQ(late.owner_shard, kShard1);
  EXPECT_EQ(late.owner_ver, 2U);
  EXPECT_EQ(server->StoreForTest().Get(key).value_or("<missing>"), "before");
}

TEST_F(KvServerSlotTest, APutCommittedAfterExportBeginIsSkippedAndTheClientGetsMigrating) {
  Gate gate;
  auto server = StartSingle(kShard0, 2, "late2", [&gate] { gate.Pass(); });
  std::string addr = AddrOf(*server);
  std::string key = KeyFor(kShard0, 2);
  ASSERT_EQ(Put(addr, key, "before").code, v1::OK);
  gate.Arm();
  Reply late;
  {
    std::jthread putter([&] { late = Put(addr, key, "after"); });
    gate.WaitEntered();
    ASSERT_TRUE(server->ProposeSlotCommandForTest(
        Cmd(SlotCommand::kExportBegin, kvstore::SlotOf(key), 1, 2)));
    gate.Release();
  }
  EXPECT_EQ(late.code, v1::MIGRATING);
  EXPECT_EQ(server->StoreForTest().Get(key).value_or("<missing>"), "before");
}

TEST_F(KvServerSlotTest, ThreeReplicasApplyTheSameLogIdentically) {
  Cluster cluster(3, dir_);
  cluster.shard_count = 2;
  cluster.StartAll();
  int leader = cluster.WaitLeader();
  ASSERT_GE(leader, 0);
  ASSERT_TRUE(WaitFor([&] { return Initialized(cluster.Address(leader)); }));
  std::string a = KeyFor(kShard0, 2, 0);
  std::string b = KeyFor(kShard0, 2, 1);
  uint32_t slot_a = kvstore::SlotOf(a);
  ASSERT_NE(slot_a, kvstore::SlotOf(b));
  kvstore::RaftNode& raft = cluster.Raft(leader);
  auto propose = [&](const std::string& command) {
    auto index = raft.Propose(command);
    ASSERT_TRUE(index.has_value());
    ASSERT_TRUE(WaitFor([&] { return raft.CommitIndex() >= *index; }));
  };
  propose(RawCommand('P', a, "a1"));  // applies: slot owned here
  propose(RawCommand('P', b, "b1"));
  ASSERT_TRUE(cluster.Server(leader).ProposeSlotCommandForTest(
      Cmd(SlotCommand::kExportBegin, slot_a, 1, 2)));
  propose(RawCommand('P', a, "a2"));  // skipped: exporting
  propose(RawCommand('D', a, ""));    // skipped
  ASSERT_TRUE(
      cluster.Server(leader).ProposeSlotCommandForTest(Cmd(SlotCommand::kHandoff, slot_a, 1, 2)));
  propose(RawCommand('P', a, "a3"));  // skipped: handed off
  propose(RawCommand('P', b, "b2"));
  ASSERT_TRUE(
      cluster.Server(leader).ProposeSlotCommandForTest(Cmd(SlotCommand::kPurge, slot_a, 1, 2)));
  propose(RawCommand('P', a, "a4"));  // skipped: not owned

  uint64_t want = raft.CommitIndex();
  ASSERT_TRUE(WaitFor([&] {
    for (int i = 0; i < 3; ++i) {
      if (cluster.Raft(i).CommitIndex() < want) {
        return false;
      }
    }
    return true;
  }));
  std::string table = MapBytes(cluster.Address(leader));
  std::string store = cluster.Server(leader).StoreForTest().Serialize();
  ASSERT_FALSE(table.empty());
  for (int i = 0; i < 3; ++i) {
    ASSERT_TRUE(WaitFor([&] { return MapBytes(cluster.Address(i)) == table; })) << "replica " << i;
    EXPECT_EQ(cluster.Server(i).StoreForTest().Serialize(), store) << "replica " << i;
    EXPECT_FALSE(cluster.Server(i).StoreForTest().Get(a).has_value()) << "replica " << i;
    EXPECT_EQ(cluster.Server(i).StoreForTest().Get(b).value_or("<missing>"), "b2")
        << "replica " << i;
  }
}

// ---- durability of the table ----

TEST_F(KvServerSlotTest, TableSurvivesALeaderChange) {
  Cluster cluster(3, dir_);
  cluster.shard_count = 2;
  cluster.StartAll();
  int leader = cluster.WaitLeader();
  ASSERT_GE(leader, 0);
  ASSERT_TRUE(WaitFor([&] { return Initialized(cluster.Address(leader)); }));
  uint32_t slot = kvstore::SlotOf(KeyFor(kShard0, 2));
  ASSERT_TRUE(
      cluster.Server(leader).ProposeSlotCommandForTest(Cmd(SlotCommand::kExportBegin, slot, 1, 2)));
  std::string want = MapBytes(cluster.Address(leader));
  for (int i = 0; i < 3; ++i) {
    ASSERT_TRUE(WaitFor([&] { return MapBytes(cluster.Address(i)) == want; })) << "replica " << i;
  }
  cluster.Stop(leader);
  int next = -1;
  ASSERT_TRUE(WaitFor([&] {
    next = cluster.Leader();
    return next >= 0 && next != leader;
  }));
  EXPECT_EQ(MapBytes(cluster.Address(next)), want);
  // The new leader keeps applying commands on top of the replicated table, and does not re-init.
  ASSERT_TRUE(
      cluster.Server(next).ProposeSlotCommandForTest(Cmd(SlotCommand::kExportAbort, slot, 1, 2)));
  auto map = SlotMap(cluster.Address(next));
  ASSERT_EQ(map.code(), v1::OK);
  EXPECT_EQ(map.slots(static_cast<int>(slot)).state(), v1::SLOT_OWNED);
  EXPECT_EQ(map.slots(static_cast<int>(slot)).ver(), 2U);
}

TEST_F(KvServerSlotTest, TableSurvivesARestartFromTheWal) {
  Cluster cluster(1, dir_);
  cluster.shard_count = 2;
  cluster.Start(0);
  ASSERT_GE(cluster.WaitLeader(), 0);
  ASSERT_TRUE(WaitFor([&] { return Initialized(cluster.Address(0)); }));
  uint32_t slot = kvstore::SlotOf(KeyFor(kShard0, 2));
  ASSERT_TRUE(
      cluster.Server(0).ProposeSlotCommandForTest(Cmd(SlotCommand::kExportBegin, slot, 1, 2)));
  ASSERT_TRUE(cluster.Server(0).ProposeSlotCommandForTest(Cmd(SlotCommand::kHandoff, slot, 1, 2)));
  std::string want = MapBytes(cluster.Address(0));
  EXPECT_EQ(cluster.Raft(0).SnapshotIndex(), 0U);
  cluster.Stop(0);
  cluster.Start(0);
  ASSERT_GE(cluster.WaitLeader(), 0);
  ASSERT_TRUE(WaitFor([&] { return Initialized(cluster.Address(0)); }));
  EXPECT_EQ(MapBytes(cluster.Address(0)), want);
}

TEST_F(KvServerSlotTest, TableSurvivesARestartFromASnapshot) {
  Cluster cluster(1, dir_);
  cluster.shard_count = 2;
  cluster.raft.snapshot_threshold = 5;
  cluster.Start(0);
  ASSERT_GE(cluster.WaitLeader(), 0);
  ASSERT_TRUE(WaitFor([&] { return Initialized(cluster.Address(0)); }));
  uint32_t slot = kvstore::SlotOf(KeyFor(kShard0, 2));
  ASSERT_TRUE(
      cluster.Server(0).ProposeSlotCommandForTest(Cmd(SlotCommand::kExportBegin, slot, 1, 2)));
  std::string own;
  for (int i = 0; i < 20; ++i) {
    own = KeyFor(kShard0, 2, i + 1);
    if (kvstore::SlotOf(own) != slot) {
      ASSERT_EQ(Put(cluster.Address(0), own, "v").code, v1::OK);
    }
  }
  ASSERT_TRUE(WaitFor([&] { return cluster.Raft(0).SnapshotIndex() > 2; }))
      << "the table entries must be covered by a snapshot";
  std::string want = MapBytes(cluster.Address(0));
  cluster.Stop(0);
  cluster.Start(0);
  ASSERT_GE(cluster.WaitLeader(), 0);
  ASSERT_TRUE(WaitFor([&] { return Initialized(cluster.Address(0)); }));
  EXPECT_EQ(MapBytes(cluster.Address(0)), want);
  Reply got = Get(cluster.Address(0), own);
  EXPECT_EQ(got.code, v1::OK);
  EXPECT_TRUE(got.found);
}

TEST_F(KvServerSlotTest, TableReachesALaggingFollowerThroughInstallSnapshot) {
  Cluster cluster(3, dir_);
  cluster.shard_count = 2;
  cluster.raft.snapshot_threshold = 10;
  cluster.StartAll();
  int leader = cluster.WaitLeader();
  ASSERT_GE(leader, 0);
  ASSERT_TRUE(WaitFor([&] { return Initialized(cluster.Address(leader)); }));
  int lagging = (leader + 1) % 3;
  ASSERT_TRUE(WaitFor([&] { return Initialized(cluster.Address(lagging)); }));
  uint64_t lagging_last = cluster.Raft(lagging).LastLogIndex();
  cluster.Stop(lagging);

  uint32_t slot = kvstore::SlotOf(KeyFor(kShard0, 2));
  uint32_t other_slot = kvstore::SlotOf(KeyFor(kShard1, 2));
  ASSERT_TRUE(
      cluster.Server(leader).ProposeSlotCommandForTest(Cmd(SlotCommand::kExportBegin, slot, 1, 2)));
  ASSERT_TRUE(cluster.Server(leader).ProposeSlotCommandForTest(
      Cmd(SlotCommand::kImportBegin, other_slot, 1, 4)));
  kvstore::KvClient client(cluster.LiveAddrs(), 3s, 30s);
  for (int i = 0; i < 40; ++i) {
    std::string key = KeyFor(kShard0, 2, i + 1);
    if (kvstore::SlotOf(key) != slot) {
      ASSERT_TRUE(client.Put(key, "v").ok) << key;
    }
  }
  ASSERT_TRUE(WaitFor([&] { return cluster.Raft(leader).SnapshotIndex() > lagging_last; }));

  cluster.Start(lagging);
  uint64_t want = cluster.Raft(leader).CommitIndex();
  ASSERT_TRUE(WaitFor([&] { return cluster.Raft(lagging).CommitIndex() >= want; }, 30s));
  EXPECT_GT(cluster.Raft(lagging).SnapshotIndex(), lagging_last) << "must have been installed";
  EXPECT_TRUE(WaitFor(
      [&] { return MapBytes(cluster.Address(lagging)) == MapBytes(cluster.Address(leader)); }));
  auto map = SlotMap(cluster.Address(lagging));
  ASSERT_EQ(map.code(), v1::OK);
  EXPECT_EQ(map.slots(static_cast<int>(slot)).state(), v1::SLOT_EXPORTING);
  EXPECT_EQ(map.slots(static_cast<int>(other_slot)).state(), v1::SLOT_IMPORTING);
}

// ---- snapshot payload compatibility ----

// One InstallSnapshot chunk straight over gRPC.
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
  v1::InstallSnapshotReply reply;
  return stub.InstallSnapshot(&Deadline(ctx), args, &reply).ok() && reply.success();
}

TEST_F(KvServerSlotTest, ALegacySnapshotPayloadRestoresIntoAnUninitializedTableThatIsThenSeeded) {
  Cluster cluster(3, dir_);
  cluster.StartAll();
  int leader = cluster.WaitLeader();
  ASSERT_GE(leader, 0);
  ASSERT_TRUE(WaitFor([&] { return Initialized(cluster.Address(leader)); }));
  int first = (leader + 1) % 3;
  int second = (leader + 2) % 3;
  ASSERT_TRUE(WaitFor([&] {
    return cluster.Raft(first).LastLogIndex() >= cluster.Raft(leader).CommitIndex() &&
           cluster.Raft(second).LastLogIndex() >= cluster.Raft(leader).CommitIndex();
  }));
  cluster.Stop(first);
  cluster.Stop(second);  // no quorum: the leader cannot re-seed behind our back
  uint64_t term = cluster.Raft(leader).Term();
  uint64_t index = cluster.Raft(leader).LastLogIndex() + 4;
  kvstore::KvStore legacy;  // a pre-slot-table payload: the bare KvStore serialization
  legacy.Put("snap", "legacy");
  ASSERT_TRUE(InstallRaw(cluster.Address(leader), term + 1, first + 1, index, legacy.Serialize()));
  ASSERT_TRUE(WaitFor([&] { return cluster.Raft(leader).SnapshotIndex() == index; }));
  auto map = SlotMap(cluster.Address(leader));
  ASSERT_EQ(map.code(), v1::OK);
  EXPECT_FALSE(map.initialized()) << "legacy payload carries no table";
  // Uninitialized: the seed table (ver 1) the node is serving under, flagged initialized=false.
  ASSERT_EQ(map.slots_size(), 256);
  for (uint32_t slot = 0; slot < 256; ++slot) {
    EXPECT_EQ(map.slots(static_cast<int>(slot)).state(), v1::SLOT_OWNED);
    EXPECT_EQ(map.slots(static_cast<int>(slot)).ver(), 1U);
  }

  cluster.Start(first);
  ASSERT_TRUE(WaitFor([&] { return cluster.Leader() >= 0; }, 30s));
  ASSERT_TRUE(WaitFor([&] { return Initialized(cluster.Address(cluster.Leader())); }, 30s));
  kvstore::KvClient reader(cluster.LiveAddrs(), 5s, 30s);
  auto got = reader.Get("snap");
  ASSERT_TRUE(got.ok) << got.error;
  EXPECT_TRUE(got.found);
  EXPECT_EQ(got.value, "legacy");
}

TEST_F(KvServerSlotTest, ACorruptTableInASnapshotPayloadIsRefusedAndStateKept) {
  Cluster cluster(3, dir_);
  cluster.shard_count = 2;
  cluster.raft.snapshot_threshold = 5;
  cluster.StartAll();
  int leader = cluster.WaitLeader();
  ASSERT_GE(leader, 0);
  kvstore::KvClient client(cluster.LiveAddrs(), 3s, 30s);
  for (int i = 0; i < 12; ++i) {
    ASSERT_TRUE(client.Put(KeyFor(kShard0, 2, i), "v").ok);
  }
  fs::path snap_path = dir_ / std::to_string(leader) / "raft_state.snap";
  ASSERT_TRUE(WaitFor([&] { return cluster.Raft(leader).SnapshotIndex() > 0; }));
  std::optional<kvstore::SnapshotFile> snap = kvstore::ReadSnapshotFile(snap_path);
  if (!snap.has_value()) {
    FAIL() << "no snapshot file";
  }
  ASSERT_GT(snap->data.size(), 100U);
  std::string bad = snap->data;
  bad[20] = static_cast<char>(bad[20] ^ 0x5A);  // inside the slot table section

  int follower = (leader + 1) % 3;
  std::string before = MapBytes(cluster.Address(follower));
  uint64_t term = cluster.Raft(follower).Term();
  uint64_t index = cluster.Raft(follower).LastLogIndex() + 50;
  EXPECT_FALSE(InstallRaw(cluster.Address(follower), term + 1, leader + 1, index, bad));
  EXPECT_EQ(MapBytes(cluster.Address(follower)), before);
  EXPECT_TRUE(Initialized(cluster.Address(follower)));
}

// ---- --initial-slots flag ----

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

class KvServerInitialSlotsFlagTest : public KvServerSlotTest {
 protected:
  fs::path ErrFile() const { return dir_ / "stderr.txt"; }
  std::string ErrText() const {
    std::ifstream in(ErrFile());
    return {std::istreambuf_iterator<char>(in), std::istreambuf_iterator<char>()};
  }
};

TEST_F(KvServerInitialSlotsFlagTest, BadInitialSlotsFlagsAreUsageErrorsWithExitCode2) {
  using Flags = std::vector<std::string>;
  const std::vector<Flags> bad = {
      {"--initial-slots", "foo", "--shard-count", "2"},
      {"--initial-slots", "NONE", "--shard-count", "2"},
      {"--initial-slots", "", "--shard-count", "2"},
      {"--initial-slots", "none"},  // none needs more than one shard
      {"--initial-slots", "none", "--shard-id", "0", "--shard-count", "1"},
      {"--initial-slots", "even", "--initial-slots", "even"},
      {"--initial-slots"},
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
    ASSERT_TRUE(exited) << "still running with " << flags.at(0);
    ASSERT_TRUE(WIFEXITED(status));
    EXPECT_EQ(WEXITSTATUS(status), 2) << flags.at(0);
    EXPECT_NE(ErrText().find("usage"), std::string::npos) << ErrText();
    EXPECT_NE(ErrText().find("initial-slots"), std::string::npos) << ErrText();
  }
}

TEST_F(KvServerInitialSlotsFlagTest, EvenIsTheDefaultAndNoneOwnsNothing) {
  std::string addr = Addr(FreePorts(1).at(0));
  pid_t pid = Spawn(addr, dir_ / "even", {"--shard-id", "1", "--shard-count", "2"}, ErrFile());
  ASSERT_TRUE(WaitFor([&] { return Initialized(addr); })) << ErrText();
  EXPECT_EQ(Put(addr, KeyFor(kShard1, 2), "v").code, v1::OK);
  EXPECT_EQ(Put(addr, KeyFor(kShard0, 2), "v").code, v1::WRONG_SHARD);
  EXPECT_EQ(Terminate(pid), 0);

  pid = Spawn(addr, dir_ / "explicit",
              {"--shard-id", "1", "--shard-count", "2", "--initial-slots", "even"}, ErrFile());
  ASSERT_TRUE(WaitFor([&] { return Initialized(addr); })) << ErrText();
  EXPECT_EQ(Put(addr, KeyFor(kShard1, 2), "v").code, v1::OK);
  EXPECT_EQ(Terminate(pid), 0);

  pid = Spawn(addr, dir_ / "none",
              {"--shard-id", "1", "--shard-count", "2", "--initial-slots", "none"}, ErrFile());
  ASSERT_TRUE(WaitFor([&] { return Initialized(addr); })) << ErrText();
  Reply reply = Put(addr, KeyFor(kShard1, 2), "v");
  EXPECT_EQ(reply.code, v1::WRONG_SHARD);
  EXPECT_EQ(reply.owner_shard, kShard0);
  EXPECT_EQ(Get(addr, KeyFor(kShard0, 2)).code, v1::WRONG_SHARD);
  EXPECT_EQ(Terminate(pid), 0);
}

}  // namespace
