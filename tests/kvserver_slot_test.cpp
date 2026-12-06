#include <fcntl.h>
#include <grpcpp/grpcpp.h>
#include <gtest/gtest.h>
#include <sys/wait.h>
#include <unistd.h>

#include <algorithm>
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
#include <string_view>
#include <thread>
#include <utility>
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

// ---- admin RPC helpers ----

constexpr std::string_view kToken = "s3cret-token";
using Token = std::optional<std::string>;
using Kind = v1::SlotCommandKind;
using Pairs = std::vector<std::pair<std::string, std::string>>;

template <class Resp>
struct Result {
  grpc::Status status;
  Resp resp;
};

std::unique_ptr<v1::AdminService::Stub> AdminStubFor(const std::string& addr) {
  return v1::AdminService::NewStub(grpc::CreateChannel(addr, grpc::InsecureChannelCredentials()));
}

void Prepare(grpc::ClientContext& ctx, const Token& token) {
  Deadline(ctx);
  if (token.has_value()) {
    ctx.AddMetadata("x-admin-token", *token);
  }
}

// NOLINTNEXTLINE(bugprone-easily-swappable-parameters): test helper, (slot, peer, ver)
Result<v1::SlotAdminResponse> SlotAdmin(const std::string& addr, Kind kind, uint32_t slot,
                                        uint32_t peer, uint64_t ver,
                                        const Token& token = std::string(kToken)) {
  grpc::ClientContext ctx;
  Prepare(ctx, token);
  v1::SlotAdminRequest request;
  request.set_kind(kind);
  request.set_slot(slot);
  request.set_peer(peer);
  request.set_ver(ver);
  Result<v1::SlotAdminResponse> result;
  result.status = AdminStubFor(addr)->SlotAdmin(&ctx, request, &result.resp);
  return result;
}

// NOLINTNEXTLINE(bugprone-easily-swappable-parameters): test helper, (slot, max_bytes)
Result<v1::ScanSlotResponse> Scan(const std::string& addr, uint32_t slot, const std::string& cursor,
                                  uint32_t max_bytes, const Token& token = std::string(kToken)) {
  grpc::ClientContext ctx;
  Prepare(ctx, token);
  v1::ScanSlotRequest request;
  request.set_slot(slot);
  request.set_cursor(cursor);
  request.set_max_bytes(max_bytes);
  Result<v1::ScanSlotResponse> result;
  result.status = AdminStubFor(addr)->ScanSlot(&ctx, request, &result.resp);
  return result;
}

Result<v1::SlotChecksumResponse> Checksum(const std::string& addr, uint32_t slot,
                                          const Token& token = std::string(kToken)) {
  grpc::ClientContext ctx;
  Prepare(ctx, token);
  v1::SlotChecksumRequest request;
  request.set_slot(slot);
  Result<v1::SlotChecksumResponse> result;
  result.status = AdminStubFor(addr)->SlotChecksum(&ctx, request, &result.resp);
  return result;
}

// NOLINTNEXTLINE(bugprone-easily-swappable-parameters): test helper, (slot, ver)
Result<v1::ImportBatchResponse> Import(const std::string& addr, uint32_t slot, uint64_t ver,
                                       const Pairs& entries,
                                       const Token& token = std::string(kToken)) {
  grpc::ClientContext ctx;
  Prepare(ctx, token);
  v1::ImportBatchRequest request;
  request.set_slot(slot);
  request.set_ver(ver);
  for (const auto& [key, value] : entries) {
    v1::KeyValue* entry = request.add_entries();
    entry->set_key(key);
    entry->set_value(value);
  }
  Result<v1::ImportBatchResponse> result;
  result.status = AdminStubFor(addr)->ImportBatch(&ctx, request, &result.resp);
  return result;
}

// Every page of the slot in order; fails the test if a page is not OK.
Pairs ScanAll(const std::string& addr, uint32_t slot, uint32_t page_bytes, int* pages = nullptr) {
  Pairs all;
  std::string cursor;
  for (int guard = 0; guard < 10000; ++guard) {
    auto page = Scan(addr, slot, cursor, page_bytes);
    EXPECT_TRUE(page.status.ok()) << page.status.error_message();
    EXPECT_EQ(page.resp.code(), v1::OK);
    if (!page.status.ok() || page.resp.code() != v1::OK) {
      break;
    }
    if (pages != nullptr) {
      ++*pages;
    }
    for (const v1::KeyValue& entry : page.resp.entries()) {
      all.emplace_back(entry.key(), entry.value());
    }
    if (page.resp.done()) {
      break;
    }
    cursor = page.resp.next_cursor();
  }
  return all;
}

v1::Metrics MetricsOf(const std::string& addr) {
  grpc::ClientContext ctx;
  v1::StatusResponse response;
  EXPECT_TRUE(StubFor(addr)->Status(&Deadline(ctx), v1::StatusRequest(), &response).ok());
  return response.metrics();
}

// The first n keys "<prefix><i>" that hash to `slot`, in ascending key order.
// NOLINTNEXTLINE(bugprone-easily-swappable-parameters): test helper, (slot, n)
std::vector<std::string> KeysInSlot(uint32_t slot, int n, const std::string& prefix = "s") {
  std::vector<std::string> keys;
  for (int i = 0; static_cast<int>(keys.size()) < n && i < 10000000; ++i) {
    std::string key = prefix + std::to_string(i);
    if (kvstore::SlotOf(key) == slot) {
      keys.push_back(key);
    }
  }
  std::sort(keys.begin(), keys.end());
  return keys;
}

Pairs PairsFor(const std::vector<std::string>& keys) {
  Pairs pairs;
  for (const std::string& key : keys) {
    pairs.emplace_back(key, "value-of-" + key);
  }
  return pairs;
}

// An IMPORT_DATA log entry as the server encodes it (see kv_server.cpp), proposed directly so a
// test can place it at an exact log position.
std::string RawImportData(uint32_t slot, uint64_t ver, const Pairs& entries) {
  std::string out = "I";
  auto put = [&out](uint64_t v, int bytes) {
    for (int i = 0; i < bytes; ++i) {
      out.push_back(static_cast<char>(v >> (8 * i)));
    }
  };
  put(1, 1);
  put(slot, 4);
  put(ver, 8);
  put(7, 8);  // proposer node id
  static std::atomic<uint64_t> seq{1};
  put(seq++, 8);  // request seq
  put(entries.size(), 4);
  for (const auto& [key, value] : entries) {
    put(key.size(), 4);
    out += key;
    put(value.size(), 4);
    out += value;
  }
  return out;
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
  std::unique_ptr<kvstore::KvServer> StartSingle(
      // NOLINTNEXTLINE(bugprone-easily-swappable-parameters): test helper, (id, count)
      uint32_t id, uint32_t count, const std::string& name, std::function<void()> gate = {},
      const std::string& admin_token = std::string(kToken)) {
    kvstore::ServerConfig config{1, "127.0.0.1:0", {}, dir_ / name};
    config.raft = {20ms, 40ms, 10ms};
    config.shard_id = id;
    config.shard_count = count;
    config.submit_test_gate = std::move(gate);
    config.admin_token = admin_token;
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

// ---- admin RPCs ----

class KvServerAdminTest : public KvServerSlotTest {
 protected:
  // Starts all replicas of one shard (of 2) with the admin token; returns the leader's index.
  int StartShard(Cluster& cluster, uint32_t shard) {
    cluster.shard_id = shard;
    cluster.shard_count = 2;
    cluster.admin_token = std::string(kToken);
    cluster.StartAll();
    int leader = cluster.WaitLeader();
    EXPECT_GE(leader, 0);
    for (int i = 0; i < 3; ++i) {
      EXPECT_TRUE(WaitFor([&] { return Initialized(cluster.Address(i)); })) << "replica " << i;
    }
    return leader;
  }
  static bool WaitAllCommitted(Cluster& cluster, int leader) {
    uint64_t want = cluster.Raft(leader).CommitIndex();
    return WaitFor([&] {
      for (int i = 0; i < 3; ++i) {
        if (MetricsOf(cluster.Address(i)).last_applied() < want) {
          return false;
        }
      }
      return true;
    });
  }
  static void ExpectReplicasIdentical(Cluster& cluster, int leader) {
    ASSERT_TRUE(WaitAllCommitted(cluster, leader));
    std::string table = MapBytes(cluster.Address(leader));
    std::string store = cluster.Server(leader).StoreForTest().Serialize();
    ASSERT_FALSE(table.empty());
    for (int i = 0; i < 3; ++i) {
      EXPECT_EQ(MapBytes(cluster.Address(i)), table) << "replica " << i;
      EXPECT_EQ(cluster.Server(i).StoreForTest().Serialize(), store) << "replica " << i;
    }
  }
};

// ---- authentication ----

std::vector<grpc::StatusCode> AllFour(const std::string& addr, uint32_t slot, const Token& token) {
  return {SlotAdmin(addr, v1::SLOT_CMD_EXPORT_ABORT, slot, 0, 2, token).status.error_code(),
          Scan(addr, slot, "", 100, token).status.error_code(),
          Checksum(addr, slot, token).status.error_code(),
          Import(addr, slot, 2, {}, token).status.error_code()};
}

TEST_F(KvServerAdminTest, MissingOrWrongTokenIsPermissionDeniedOnEveryAdminRpcAndChangesNothing) {
  auto server = StartSingle(kShard0, 2, "auth");
  std::string addr = AddrOf(*server);
  uint32_t slot = kvstore::SlotOf(KeyFor(kShard0, 2));
  std::string before = MapBytes(addr);
  const std::vector<Token> bad = {std::nullopt,
                                  std::string(""),
                                  std::string("s3cret-toke"),
                                  std::string("s3cret-tokeN"),
                                  std::string("s3cret-token2"),
                                  std::string("S3CRET-TOKEN"),
                                  std::string(200, 'x')};
  for (const Token& token : bad) {
    for (grpc::StatusCode code : AllFour(addr, slot, token)) {
      EXPECT_EQ(code, grpc::StatusCode::PERMISSION_DENIED) << token.value_or("<none>");
    }
  }
  // A command with a bad token must not have been proposed.
  EXPECT_FALSE(
      SlotAdmin(addr, v1::SLOT_CMD_EXPORT_BEGIN, slot, 1, 2, std::string("nope")).status.ok());
  EXPECT_EQ(SlotMap(addr).slots(static_cast<int>(slot)).state(), v1::SLOT_OWNED);
  EXPECT_EQ(MapBytes(addr), before);
}

TEST_F(KvServerAdminTest, TheRightTokenIsAcceptedAndRepeatedTokenHeadersAreNot) {
  auto server = StartSingle(kShard0, 2, "auth_ok");
  std::string addr = AddrOf(*server);
  uint32_t slot = kvstore::SlotOf(KeyFor(kShard0, 2));
  for (grpc::StatusCode code : AllFour(addr, slot, std::string(kToken))) {
    EXPECT_EQ(code, grpc::StatusCode::OK);
  }
  grpc::ClientContext ctx;
  Deadline(ctx);
  ctx.AddMetadata("x-admin-token", std::string(kToken));
  ctx.AddMetadata("x-admin-token", std::string(kToken));
  v1::SlotChecksumRequest request;
  request.set_slot(slot);
  v1::SlotChecksumResponse response;
  EXPECT_EQ(AdminStubFor(addr)->SlotChecksum(&ctx, request, &response).error_code(),
            grpc::StatusCode::PERMISSION_DENIED);
}

TEST_F(KvServerAdminTest, WithoutAConfiguredTokenEveryAdminRpcIsRefusedEvenWithATokenHeader) {
  auto server = StartSingle(kShard0, 2, "auth_off", {}, "");
  std::string addr = AddrOf(*server);
  uint32_t slot = kvstore::SlotOf(KeyFor(kShard0, 2));
  std::string before = MapBytes(addr);
  for (const Token& token : {Token{}, Token{""}, Token{kToken}}) {
    for (grpc::StatusCode code : AllFour(addr, slot, token)) {
      EXPECT_EQ(code, grpc::StatusCode::PERMISSION_DENIED);
    }
  }
  EXPECT_EQ(MapBytes(addr), before);
  EXPECT_EQ(Put(addr, KeyFor(kShard0, 2), "v").code, v1::OK);  // data path unaffected
}

TEST_F(KvServerAdminTest, AdminOutcomesAreCountedInTheMetrics) {
  auto server = StartSingle(kShard0, 2, "auth_metrics");
  std::string addr = AddrOf(*server);
  uint32_t slot = kvstore::SlotOf(KeyFor(kShard0, 2));
  AllFour(addr, slot, std::nullopt);         // 4 denied
  AllFour(addr, slot, std::string(kToken));  // Export abort: OK code, scan/checksum: BAD
  v1::Metrics metrics = MetricsOf(addr);
  EXPECT_EQ(metrics.admin_calls_denied(), 4U);
  // SlotAdmin answers OK (applied or not); Scan/Checksum answer BAD_SLOT_STATE on an owned slot,
  // ImportBatch with no entries is INVALID_ARGUMENT: only code OK counts.
  EXPECT_EQ(metrics.admin_calls_ok(), 1U);
}

// ---- SlotAdmin ----

TEST_F(KvServerAdminTest, EverySlotCommandRunsEndToEndAndAllReplicasAgree) {
  Cluster cluster(3, dir_);
  int leader = StartShard(cluster, kShard0);
  std::string lead = cluster.Address(leader);
  uint32_t mine = kvstore::SlotOf(KeyFor(kShard0, 2));
  uint32_t theirs = kvstore::SlotOf(KeyFor(kShard1, 2));
  struct Step {
    Kind kind;
    uint32_t slot;
    uint32_t peer;
    uint64_t ver;
    bool applied;
    v1::SlotStateCode state;
    uint32_t owner;
    uint64_t slot_ver;
  };
  const std::vector<Step> steps = {
      {v1::SLOT_CMD_EXPORT_BEGIN, mine, 1, 2, true, v1::SLOT_EXPORTING, 0, 1},
      {v1::SLOT_CMD_EXPORT_BEGIN, mine, 1, 2, false, v1::SLOT_EXPORTING, 0, 1},  // replay
      {v1::SLOT_CMD_EXPORT_ABORT, mine, 0, 2, true, v1::SLOT_OWNED, 0, 2},
      {v1::SLOT_CMD_EXPORT_ABORT, mine, 0, 2, false, v1::SLOT_OWNED, 0, 2},
      {v1::SLOT_CMD_EXPORT_BEGIN, mine, 1, 2, false, v1::SLOT_OWNED, 0, 2},  // aborted ver consumed
      {v1::SLOT_CMD_EXPORT_BEGIN, mine, 1, 3, true, v1::SLOT_EXPORTING, 0, 2},
      {v1::SLOT_CMD_HANDOFF, mine, 1, 3, true, v1::SLOT_HANDED_OFF, 1, 3},
      {v1::SLOT_CMD_HANDOFF, mine, 1, 3, false, v1::SLOT_HANDED_OFF, 1, 3},
      {v1::SLOT_CMD_PURGE, mine, 0, 3, true, v1::SLOT_NOT_OWNED, 1, 3},
      {v1::SLOT_CMD_IMPORT_BEGIN, theirs, 1, 2, true, v1::SLOT_IMPORTING, 1, 1},
      {v1::SLOT_CMD_IMPORT_ABORT, theirs, 0, 2, true, v1::SLOT_NOT_OWNED, 1, 2},
      {v1::SLOT_CMD_IMPORT_BEGIN, theirs, 1, 3, true, v1::SLOT_IMPORTING, 1, 2},
      {v1::SLOT_CMD_IMPORT_COMMIT, theirs, 0, 3, true, v1::SLOT_OWNED, 0, 3},
      {v1::SLOT_CMD_IMPORT_COMMIT, theirs, 0, 3, false, v1::SLOT_OWNED, 0, 3},
  };
  int n = 0;
  for (const Step& step : steps) {
    auto reply = SlotAdmin(lead, step.kind, step.slot, step.peer, step.ver);
    ASSERT_TRUE(reply.status.ok()) << "step " << n << ": " << reply.status.error_message();
    EXPECT_EQ(reply.resp.code(), v1::OK) << "step " << n;
    EXPECT_EQ(reply.resp.applied(), step.applied) << "step " << n;
    EXPECT_EQ(reply.resp.slot_state().state(), step.state) << "step " << n;
    EXPECT_EQ(reply.resp.slot_state().owner(), step.owner) << "step " << n;
    EXPECT_EQ(reply.resp.slot_state().ver(), step.slot_ver) << "step " << n;
    ++n;
  }
  // The reply is linearizable: the leader's own table already shows the result.
  EXPECT_EQ(SlotMap(lead).slots(static_cast<int>(theirs)).state(), v1::SLOT_OWNED);
  ExpectReplicasIdentical(cluster, leader);
}

TEST_F(KvServerAdminTest, FollowersAnswerNotLeaderWithTheLeadersAddressOnEveryAdminRpc) {
  Cluster cluster(3, dir_);
  int leader = StartShard(cluster, kShard0);
  uint32_t slot = kvstore::SlotOf(KeyFor(kShard0, 2));
  for (int i = 0; i < 3; ++i) {
    if (i == leader) {
      continue;
    }
    std::string addr = cluster.Address(i);
    ASSERT_TRUE(WaitFor([&] { return cluster.Raft(i).LeaderId().has_value(); }));
    auto admin = SlotAdmin(addr, v1::SLOT_CMD_EXPORT_BEGIN, slot, 1, 2);
    EXPECT_TRUE(admin.status.ok());
    EXPECT_EQ(admin.resp.code(), v1::NOT_LEADER);
    EXPECT_EQ(admin.resp.leader_address(), cluster.Address(leader));
    auto scan = Scan(addr, slot, "", 100);
    EXPECT_EQ(scan.resp.code(), v1::NOT_LEADER);
    EXPECT_EQ(scan.resp.leader_address(), cluster.Address(leader));
    auto sum = Checksum(addr, slot);
    EXPECT_EQ(sum.resp.code(), v1::NOT_LEADER);
    EXPECT_EQ(sum.resp.leader_address(), cluster.Address(leader));
    auto batch = Import(addr, slot, 2, PairsFor(KeysInSlot(slot, 1)));
    EXPECT_EQ(batch.resp.code(), v1::NOT_LEADER);
    EXPECT_EQ(batch.resp.leader_address(), cluster.Address(leader));
  }
  EXPECT_EQ(SlotMap(cluster.Address(leader)).slots(static_cast<int>(slot)).state(), v1::SLOT_OWNED);
}

// ---- ScanSlot / SlotChecksum ----

TEST_F(KvServerAdminTest, ScanSlotPagesAWholeSlotInKeyOrderAndOnlyWhileExportingOrHandedOff) {
  auto server = StartSingle(kShard0, 2, "scan");
  std::string addr = AddrOf(*server);
  uint32_t slot = kvstore::SlotOf(KeyFor(kShard0, 2));
  std::vector<std::string> keys = KeysInSlot(slot, 300);
  Pairs want = PairsFor(keys);
  for (const auto& [key, value] : want) {
    ASSERT_EQ(Put(addr, key, value).code, v1::OK);
  }
  ASSERT_EQ(Put(addr, KeyFor(kShard0, 2, 1), "other-slot").code, v1::OK);

  auto owned = Scan(addr, slot, "", 1000);
  EXPECT_TRUE(owned.status.ok());
  EXPECT_EQ(owned.resp.code(), v1::BAD_SLOT_STATE);
  EXPECT_EQ(owned.resp.entries_size(), 0);
  EXPECT_EQ(owned.resp.slot_state().state(), v1::SLOT_OWNED);
  EXPECT_EQ(Checksum(addr, slot).resp.code(), v1::BAD_SLOT_STATE);

  ASSERT_TRUE(server->ProposeSlotCommandForTest(Cmd(SlotCommand::kExportBegin, slot, 1, 2)));
  int pages = 0;
  EXPECT_EQ(ScanAll(addr, slot, 500, &pages), want);
  EXPECT_GT(pages, 10);
  auto first = Scan(addr, slot, "", 500);
  EXPECT_FALSE(first.resp.done());
  EXPECT_EQ(first.resp.next_cursor(), first.resp.entries(first.resp.entries_size() - 1).key());
  // A cursor past the last key: empty, done.
  auto past = Scan(addr, slot, keys.back(), 500);
  EXPECT_EQ(past.resp.code(), v1::OK);
  EXPECT_EQ(past.resp.entries_size(), 0);
  EXPECT_TRUE(past.resp.done());

  ASSERT_TRUE(server->ProposeSlotCommandForTest(Cmd(SlotCommand::kHandoff, slot, 1, 2)));
  EXPECT_EQ(ScanAll(addr, slot, 4096), want);  // the data stays readable until PURGE

  ASSERT_TRUE(server->ProposeSlotCommandForTest(Cmd(SlotCommand::kPurge, slot, 0, 2)));
  EXPECT_EQ(Scan(addr, slot, "", 1000).resp.code(), v1::BAD_SLOT_STATE);
  EXPECT_EQ(Checksum(addr, slot).resp.code(), v1::BAD_SLOT_STATE);
}

TEST_F(KvServerAdminTest, ChecksumMatchesBetweenExportingSourceAndImportingTargetAfterTheCopy) {
  Cluster source(3, dir_ / "src");
  Cluster target(3, dir_ / "dst");
  int src = StartShard(source, kShard0);
  int dst = StartShard(target, kShard1);
  std::string from = source.Address(src);
  std::string to = target.Address(dst);
  uint32_t slot = kvstore::SlotOf(KeyFor(kShard0, 2));
  std::vector<std::string> keys = KeysInSlot(slot, 120);
  for (const std::string& key : keys) {
    ASSERT_EQ(Put(from, key, "value-of-" + key).code, v1::OK);
  }
  std::string other = KeyFor(kShard0, 2, 1);
  ASSERT_NE(kvstore::SlotOf(other), slot);
  ASSERT_EQ(Put(from, other, "keep").code, v1::OK);

  auto begin = SlotAdmin(to, v1::SLOT_CMD_IMPORT_BEGIN, slot, 0, 2);
  ASSERT_TRUE(begin.resp.applied());
  ASSERT_TRUE(SlotAdmin(from, v1::SLOT_CMD_EXPORT_BEGIN, slot, 1, 2).resp.applied());
  EXPECT_EQ(Put(from, keys.at(0), "late").code, v1::MIGRATING);

  auto empty = Checksum(to, slot);
  ASSERT_EQ(empty.resp.code(), v1::OK);
  EXPECT_EQ(empty.resp.count(), 0U);
  EXPECT_EQ(empty.resp.slot_state().state(), v1::SLOT_IMPORTING);

  std::string cursor;
  for (;;) {
    auto page = Scan(from, slot, cursor, 1500);
    ASSERT_EQ(page.resp.code(), v1::OK);
    Pairs batch;
    for (const v1::KeyValue& entry : page.resp.entries()) {
      batch.emplace_back(entry.key(), entry.value());
    }
    auto imported = Import(to, slot, 2, batch);
    ASSERT_TRUE(imported.status.ok());
    ASSERT_EQ(imported.resp.code(), v1::OK);
    ASSERT_TRUE(imported.resp.applied());
    if (page.resp.done()) {
      break;
    }
    cursor = page.resp.next_cursor();
  }
  auto a = Checksum(from, slot);
  auto b = Checksum(to, slot);
  ASSERT_EQ(a.resp.code(), v1::OK);
  ASSERT_EQ(b.resp.code(), v1::OK);
  EXPECT_EQ(a.resp.count(), 120U);
  EXPECT_EQ(b.resp.count(), a.resp.count());
  EXPECT_EQ(b.resp.crc(), a.resp.crc());
  EXPECT_NE(a.resp.crc(), 0U);
  // Imported data is invisible to clients until IMPORT_COMMIT.
  EXPECT_EQ(Get(to, keys.at(0)).code, v1::MIGRATING);

  // One differing value changes the checksum.
  ASSERT_TRUE(SlotAdmin(from, v1::SLOT_CMD_HANDOFF, slot, 1, 2).resp.applied());
  ASSERT_TRUE(SlotAdmin(to, v1::SLOT_CMD_IMPORT_COMMIT, slot, 0, 2).resp.applied());
  Reply got = Get(to, keys.at(7));
  EXPECT_EQ(got.code, v1::OK);
  EXPECT_EQ(got.value, "value-of-" + keys.at(7));
  ASSERT_TRUE(SlotAdmin(from, v1::SLOT_CMD_PURGE, slot, 0, 2).resp.applied());
  EXPECT_EQ(Get(from, keys.at(7)).code, v1::WRONG_SHARD);
  EXPECT_EQ(Get(from, other).value, "keep");
  ExpectReplicasIdentical(source, src);
  ExpectReplicasIdentical(target, dst);
  for (int i = 0; i < 3; ++i) {
    EXPECT_EQ(target.Server(i).StoreForTest().SlotChecksum(slot).crc, a.resp.crc()) << i;
  }
}

TEST_F(KvServerAdminTest, EveryScanPageFitsAnImportBatchEvenNextToAMaxSizeValue) {
  auto source = StartSingle(kShard0, 2, "fit_a");
  auto target = StartSingle(kShard1, 2, "fit_b");
  std::string from = AddrOf(*source);
  std::string to = AddrOf(*target);
  uint32_t slot = kvstore::SlotOf(KeyFor(kShard0, 2));
  std::vector<std::string> keys = KeysInSlot(slot, 301);
  for (std::size_t i = 0; i + 1 < keys.size(); ++i) {
    ASSERT_EQ(Put(from, keys[i], std::string(150, 'a')).code, v1::OK);
  }
  ASSERT_EQ(Put(from, keys.back(), std::string(kvstore::kMaxValueBytes, 'b')).code, v1::OK);
  ASSERT_TRUE(SlotAdmin(from, v1::SLOT_CMD_EXPORT_BEGIN, slot, 1, 2).resp.applied());
  ASSERT_TRUE(SlotAdmin(to, v1::SLOT_CMD_IMPORT_BEGIN, slot, 0, 2).resp.applied());
  std::string cursor;
  int pages = 0;
  for (;;) {
    auto page = Scan(from, slot, cursor, kvstore::kMaxScanPageBytes);
    ASSERT_EQ(page.resp.code(), v1::OK);
    ASSERT_GE(page.resp.entries_size(), 1);
    Pairs batch;
    for (const v1::KeyValue& entry : page.resp.entries()) {
      batch.emplace_back(entry.key(), entry.value());
    }
    auto imported = Import(to, slot, 2, batch);
    ASSERT_EQ(imported.resp.code(), v1::OK) << "page " << pages;
    ASSERT_TRUE(imported.resp.applied());
    ++pages;
    if (page.resp.done()) {
      break;
    }
    ASSERT_EQ(page.resp.next_cursor(), page.resp.entries(page.resp.entries_size() - 1).key());
    cursor = page.resp.next_cursor();
  }
  EXPECT_GE(pages, 2);
  auto a = Checksum(from, slot);
  auto b = Checksum(to, slot);
  EXPECT_EQ(a.resp.count(), 301U);
  EXPECT_EQ(b.resp.count(), 301U);
  EXPECT_EQ(a.resp.crc(), b.resp.crc());
}

TEST_F(KvServerAdminTest, ChecksumDiffersWhenTheTargetHoldsDifferentData) {
  auto source = StartSingle(kShard0, 2, "csum_a");
  auto target = StartSingle(kShard1, 2, "csum_b");
  uint32_t slot = kvstore::SlotOf(KeyFor(kShard0, 2));
  std::vector<std::string> keys = KeysInSlot(slot, 5);
  for (const std::string& key : keys) {
    ASSERT_EQ(Put(AddrOf(*source), key, "v").code, v1::OK);
  }
  ASSERT_TRUE(SlotAdmin(AddrOf(*source), v1::SLOT_CMD_EXPORT_BEGIN, slot, 1, 2).resp.applied());
  ASSERT_TRUE(SlotAdmin(AddrOf(*target), v1::SLOT_CMD_IMPORT_BEGIN, slot, 0, 2).resp.applied());
  Pairs wrong = PairsFor(keys);
  ASSERT_TRUE(Import(AddrOf(*target), slot, 2, wrong).resp.applied());
  auto a = Checksum(AddrOf(*source), slot);
  auto b = Checksum(AddrOf(*target), slot);
  EXPECT_EQ(a.resp.count(), b.resp.count());
  EXPECT_NE(a.resp.crc(), b.resp.crc());
}

// ---- ImportBatch ----

TEST_F(KvServerAdminTest, ImportBatchIsIgnoredUnlessTheSlotIsImportingAtThatVer) {
  Cluster cluster(3, dir_);
  int leader = StartShard(cluster, kShard1);
  std::string lead = cluster.Address(leader);
  uint32_t slot = kvstore::SlotOf(KeyFor(kShard0, 2));  // not owned by shard 1
  Pairs batch = PairsFor(KeysInSlot(slot, 3));

  // Not importing yet.
  auto early = Import(lead, slot, 2, batch);
  EXPECT_TRUE(early.status.ok());
  EXPECT_EQ(early.resp.code(), v1::BAD_SLOT_STATE);
  EXPECT_FALSE(early.resp.applied());
  EXPECT_EQ(early.resp.slot_state().state(), v1::SLOT_NOT_OWNED);

  ASSERT_TRUE(SlotAdmin(lead, v1::SLOT_CMD_IMPORT_BEGIN, slot, 0, 2).resp.applied());
  for (uint64_t ver : {1ULL, 3ULL, 100ULL}) {
    auto stale = Import(lead, slot, ver, batch);
    EXPECT_EQ(stale.resp.code(), v1::BAD_SLOT_STATE) << ver;
    EXPECT_FALSE(stale.resp.applied()) << ver;
  }
  // A slot that is owned (not importing) refuses too.
  uint32_t owned = kvstore::SlotOf(KeyFor(kShard1, 2));
  EXPECT_EQ(Import(lead, owned, 2, PairsFor(KeysInSlot(owned, 1))).resp.code(), v1::BAD_SLOT_STATE);
  ExpectReplicasIdentical(cluster, leader);
  for (int i = 0; i < 3; ++i) {
    EXPECT_EQ(cluster.Server(i).StoreForTest().Size(), 0U) << i;
  }

  auto good = Import(lead, slot, 2, batch);
  EXPECT_EQ(good.resp.code(), v1::OK);
  EXPECT_TRUE(good.resp.applied());
  ASSERT_TRUE(WaitAllCommitted(cluster, leader));
  for (int i = 0; i < 3; ++i) {
    EXPECT_EQ(cluster.Server(i).StoreForTest().Size(), 3U) << i;
  }
}

TEST_F(KvServerAdminTest, AnImportDataEntryCommittedAfterAnAbortOrWithBadContentChangesNothing) {
  Cluster cluster(3, dir_);
  int leader = StartShard(cluster, kShard1);
  std::string lead = cluster.Address(leader);
  kvstore::RaftNode& raft = cluster.Raft(leader);
  uint32_t slot = kvstore::SlotOf(KeyFor(kShard0, 2));
  uint32_t foreign = kvstore::SlotOf(KeyFor(kShard1, 2));
  std::vector<std::string> keys = KeysInSlot(slot, 3);
  auto propose = [&](const std::string& command) {
    auto index = raft.Propose(command);
    ASSERT_TRUE(index.has_value());
    ASSERT_TRUE(WaitFor([&] { return raft.CommitIndex() >= *index; }));
  };
  ASSERT_TRUE(SlotAdmin(lead, v1::SLOT_CMD_IMPORT_BEGIN, slot, 0, 2).resp.applied());
  ASSERT_TRUE(SlotAdmin(lead, v1::SLOT_CMD_IMPORT_ABORT, slot, 0, 2).resp.applied());
  propose(RawImportData(slot, 2, PairsFor(keys)));  // batch of the aborted attempt: stale
  ASSERT_TRUE(SlotAdmin(lead, v1::SLOT_CMD_IMPORT_BEGIN, slot, 0, 3).resp.applied());
  propose(RawImportData(slot, 2, PairsFor(keys)));     // old ver
  propose(RawImportData(slot, 4, PairsFor(keys)));     // future ver
  propose(RawImportData(foreign, 3, PairsFor(keys)));  // another slot (not importing)
  Pairs mixed = PairsFor(keys);
  mixed.emplace_back(KeysInSlot(foreign, 1).at(0), "x");  // one key outside the slot
  propose(RawImportData(slot, 3, mixed));
  propose(RawImportData(slot, 3, {}));                           // empty
  propose(RawImportData(slot, 3, PairsFor(keys)) + "trailing");  // trailing bytes
  std::string truncated = RawImportData(slot, 3, PairsFor(keys));
  truncated.pop_back();
  propose(truncated);
  propose(RawImportData(slot, 3, {{"", "empty key"}}));
  propose(RawImportData(slot, 3, {{std::string(1025, 'k'), "x"}}));
  ExpectReplicasIdentical(cluster, leader);
  for (int i = 0; i < 3; ++i) {
    EXPECT_EQ(cluster.Server(i).StoreForTest().Size(), 0U) << i;
  }
  propose(RawImportData(slot, 3, PairsFor(keys)));  // the right one applies, on every replica
  ExpectReplicasIdentical(cluster, leader);
  for (int i = 0; i < 3; ++i) {
    EXPECT_EQ(cluster.Server(i).StoreForTest().Size(), 3U) << i;
  }
}

TEST_F(KvServerAdminTest, ImportAbortDropsTheImportedKeysOnAllReplicasAndAReattemptStartsClean) {
  Cluster cluster(3, dir_);
  int leader = StartShard(cluster, kShard1);
  std::string lead = cluster.Address(leader);
  uint32_t slot = kvstore::SlotOf(KeyFor(kShard0, 2));
  std::string mine = KeyFor(kShard1, 2);
  ASSERT_EQ(Put(lead, mine, "keep").code, v1::OK);
  std::vector<std::string> keys = KeysInSlot(slot, 20);

  ASSERT_TRUE(SlotAdmin(lead, v1::SLOT_CMD_IMPORT_BEGIN, slot, 0, 2).resp.applied());
  ASSERT_TRUE(Import(lead, slot, 2, PairsFor(keys)).resp.applied());
  ASSERT_TRUE(WaitAllCommitted(cluster, leader));
  for (int i = 0; i < 3; ++i) {
    EXPECT_EQ(cluster.Server(i).StoreForTest().Size(), 21U) << i;
  }
  ASSERT_TRUE(SlotAdmin(lead, v1::SLOT_CMD_IMPORT_ABORT, slot, 0, 2).resp.applied());
  ExpectReplicasIdentical(cluster, leader);
  for (int i = 0; i < 3; ++i) {
    const kvstore::KvStore& store = cluster.Server(i).StoreForTest();
    EXPECT_EQ(store.Size(), 1U) << i;
    EXPECT_EQ(store.Get(mine).value_or("<missing>"), "keep") << i;
    EXPECT_EQ(store.SlotChecksum(slot).count, 0U) << i;
  }
  // An ignored abort (replay) must not delete anything else, and a stale batch is refused.
  EXPECT_FALSE(SlotAdmin(lead, v1::SLOT_CMD_IMPORT_ABORT, slot, 0, 2).resp.applied());
  EXPECT_EQ(Import(lead, slot, 2, PairsFor(keys)).resp.code(), v1::BAD_SLOT_STATE);
  // Re-attempt at a higher ver.
  ASSERT_TRUE(SlotAdmin(lead, v1::SLOT_CMD_IMPORT_BEGIN, slot, 0, 3).resp.applied());
  ASSERT_TRUE(Import(lead, slot, 3, PairsFor(keys)).resp.applied());
  ASSERT_TRUE(SlotAdmin(lead, v1::SLOT_CMD_IMPORT_COMMIT, slot, 0, 3).resp.applied());
  ExpectReplicasIdentical(cluster, leader);
  EXPECT_EQ(Get(lead, keys.at(0)).value, "value-of-" + keys.at(0));
  // An abort after the commit is ignored and keeps the data.
  EXPECT_FALSE(SlotAdmin(lead, v1::SLOT_CMD_IMPORT_ABORT, slot, 0, 3).resp.applied());
  EXPECT_EQ(Get(lead, keys.at(0)).code, v1::OK);
}

// ---- durability of imported data ----

class KvServerAdminDurabilityTest : public KvServerAdminTest,
                                    public ::testing::WithParamInterface<uint64_t> {};

TEST_P(KvServerAdminDurabilityTest, ImportedDataAndTheTableSurviveARestart) {
  Cluster cluster(1, dir_);
  cluster.shard_id = kShard1;
  cluster.shard_count = 2;
  cluster.admin_token = std::string(kToken);
  cluster.raft.snapshot_threshold = GetParam();  // 0: WAL only
  cluster.Start(0);
  ASSERT_GE(cluster.WaitLeader(), 0);
  ASSERT_TRUE(WaitFor([&] { return Initialized(cluster.Address(0)); }));
  std::string addr = cluster.Address(0);
  uint32_t slot = kvstore::SlotOf(KeyFor(kShard0, 2));
  std::vector<std::string> keys = KeysInSlot(slot, 40);
  ASSERT_TRUE(SlotAdmin(addr, v1::SLOT_CMD_IMPORT_BEGIN, slot, 0, 2).resp.applied());
  for (std::size_t i = 0; i < keys.size(); i += 10) {
    Pairs batch =
        PairsFor({keys.begin() + static_cast<long>(i), keys.begin() + static_cast<long>(i) + 10});
    ASSERT_TRUE(Import(addr, slot, 2, batch).resp.applied());
  }
  if (GetParam() > 0) {
    ASSERT_TRUE(WaitFor([&] { return cluster.Raft(0).SnapshotIndex() > 5; }));
  }
  std::string table = MapBytes(addr);
  std::string store = cluster.Server(0).StoreForTest().Serialize();
  auto digest = Checksum(addr, slot);
  cluster.Stop(0);
  cluster.Start(0);
  ASSERT_GE(cluster.WaitLeader(), 0);
  ASSERT_TRUE(WaitFor([&] { return Initialized(addr); }));
  EXPECT_EQ(MapBytes(addr), table);
  EXPECT_EQ(cluster.Server(0).StoreForTest().Serialize(), store);
  auto after = Checksum(addr, slot);
  ASSERT_EQ(after.resp.code(), v1::OK);
  EXPECT_EQ(after.resp.count(), 40U);
  EXPECT_EQ(after.resp.crc(), digest.resp.crc());
  ASSERT_TRUE(SlotAdmin(addr, v1::SLOT_CMD_IMPORT_COMMIT, slot, 0, 2).resp.applied());
  EXPECT_EQ(Get(addr, keys.at(3)).value, "value-of-" + keys.at(3));
}

INSTANTIATE_TEST_SUITE_P(WalAndSnapshot, KvServerAdminDurabilityTest, ::testing::Values(0, 6));

// ---- validation and admission ----

TEST_F(KvServerAdminTest, MalformedRequestsAreInvalidArgumentAndNeverReachTheLog) {
  auto server = StartSingle(kShard0, 2, "malformed");
  std::string addr = AddrOf(*server);
  uint32_t slot = kvstore::SlotOf(KeyFor(kShard0, 2));
  ASSERT_TRUE(SlotAdmin(addr, v1::SLOT_CMD_EXPORT_BEGIN, slot, 1, 2).resp.applied());
  auto invalid = [&](v1::Code code, const std::string& what) {
    EXPECT_EQ(code, v1::INVALID_ARGUMENT) << what;
  };
  invalid(SlotAdmin(addr, v1::SLOT_CMD_UNSPECIFIED, slot, 1, 2).resp.code(), "kind 0");
  // NOLINTNEXTLINE(clang-analyzer-optin.core.EnumCastOutOfRange): proto3 enums are open
  invalid(SlotAdmin(addr, static_cast<Kind>(99), slot, 1, 2).resp.code(), "kind 99");
  invalid(SlotAdmin(addr, v1::SLOT_CMD_HANDOFF, 256, 1, 2).resp.code(), "slot 256");
  invalid(SlotAdmin(addr, v1::SLOT_CMD_HANDOFF, UINT32_MAX, 1, 2).resp.code(), "slot max");
  invalid(SlotAdmin(addr, v1::SLOT_CMD_HANDOFF, slot, 1, 0).resp.code(), "ver 0");
  invalid(SlotAdmin(addr, v1::SLOT_CMD_HANDOFF, slot, 64, 2).resp.code(), "peer 64");
  invalid(SlotAdmin(addr, v1::SLOT_CMD_HANDOFF, slot, kShard0, 2).resp.code(), "peer == self");
  invalid(SlotAdmin(addr, v1::SLOT_CMD_IMPORT_BEGIN, slot, kShard0, 2).resp.code(), "peer == self");
  invalid(SlotAdmin(addr, v1::SLOT_CMD_EXPORT_BEGIN, slot, 64, 2).resp.code(), "peer 64");
  invalid(SlotAdmin(addr, v1::SLOT_CMD_EXPORT_BEGIN, slot, 2, 2).resp.code(), "peer >= count");
  invalid(SlotAdmin(addr, v1::SLOT_CMD_IMPORT_BEGIN, slot, 63, 2).resp.code(), "peer >= count");
  invalid(SlotAdmin(addr, v1::SLOT_CMD_HANDOFF, slot, 1, (1ULL << 40) + 1).resp.code(),
          "ver 2^40+1");
  invalid(SlotAdmin(addr, v1::SLOT_CMD_PURGE, slot, 0, UINT64_MAX).resp.code(), "ver max");
  invalid(Import(addr, slot, (1ULL << 40) + 1, {{"k", "v"}}).resp.code(), "import ver 2^40+1");
  EXPECT_EQ(SlotAdmin(addr, v1::SLOT_CMD_PURGE, slot, 0, 1ULL << 40).resp.code(), v1::OK);
  invalid(SlotAdmin(addr, v1::SLOT_CMD_PURGE, slot, 1, 2).resp.code(), "peer on a peerless kind");
  invalid(SlotAdmin(addr, v1::SLOT_CMD_EXPORT_ABORT, slot, 1, 2).resp.code(), "peer on abort");

  invalid(Scan(addr, 256, "", 100).resp.code(), "scan slot 256");
  invalid(Scan(addr, slot, "", 0).resp.code(), "scan max_bytes 0");
  invalid(Scan(addr, slot, "", kvstore::kMaxScanPageBytes + 1).resp.code(), "scan max_bytes cap");
  invalid(Scan(addr, slot, std::string(kvstore::kMaxKeyBytes + 1, 'c'), 100).resp.code(), "cursor");
  EXPECT_EQ(Scan(addr, slot, std::string(kvstore::kMaxKeyBytes, 'c'), 100).resp.code(), v1::OK);
  EXPECT_EQ(Scan(addr, slot, "", kvstore::kMaxScanPageBytes).resp.code(), v1::OK);
  invalid(Checksum(addr, 256).resp.code(), "checksum slot 256");

  ASSERT_TRUE(SlotAdmin(addr, v1::SLOT_CMD_EXPORT_ABORT, slot, 0, 2).resp.applied());
  uint32_t theirs = kvstore::SlotOf(KeyFor(kShard1, 2));
  ASSERT_TRUE(SlotAdmin(addr, v1::SLOT_CMD_IMPORT_BEGIN, theirs, 1, 2).resp.applied());
  uint64_t log_before = server->Raft().LastLogIndex();
  std::vector<std::string> keys = KeysInSlot(theirs, 3);
  invalid(Import(addr, 256, 2, PairsFor(keys)).resp.code(), "import slot 256");
  invalid(Import(addr, theirs, 0, PairsFor(keys)).resp.code(), "import ver 0");
  invalid(Import(addr, theirs, 2, {}).resp.code(), "import no entries");
  invalid(Import(addr, theirs, 2, {{"", "v"}}).resp.code(), "empty key");
  invalid(Import(addr, theirs, 2, {{std::string(kvstore::kMaxKeyBytes + 1, 'k'), "v"}}).resp.code(),
          "long key");
  invalid(Import(addr, theirs, 2, {{keys.at(0), std::string(kvstore::kMaxValueBytes + 1, 'v')}})
              .resp.code(),
          "long value");
  invalid(Import(addr, theirs, 2, {{KeyFor(kShard0, 2), "v"}}).resp.code(), "key outside the slot");
  Pairs many;
  for (const std::string& key :
       KeysInSlot(theirs, static_cast<int>(kvstore::kMaxImportBatchEntries) + 1)) {
    many.emplace_back(key, "v");
  }
  invalid(Import(addr, theirs, 2, many).resp.code(), "too many entries");
  Pairs big = {{keys.at(0), std::string(kvstore::kMaxValueBytes, 'a')},
               {keys.at(1), std::string(kvstore::kMaxValueBytes, 'b')}};
  invalid(Import(addr, theirs, 2, big).resp.code(), "batch over the command cap");
  EXPECT_EQ(server->Raft().LastLogIndex(), log_before);

  // The limits themselves are accepted: one entry with the largest key and value.
  std::string long_key = KeysInSlot(theirs, 1, std::string(kvstore::kMaxKeyBytes - 10, 'k')).at(0);
  ASSERT_LE(long_key.size(), kvstore::kMaxKeyBytes);
  auto largest = Import(addr, theirs, 2, {{long_key, std::string(kvstore::kMaxValueBytes, 'a')}});
  EXPECT_EQ(largest.resp.code(), v1::OK);
  EXPECT_TRUE(largest.resp.applied());
}

TEST_F(KvServerAdminTest, AdminCallsBeyondTheInFlightCapFailFastWithUnavailable) {
  std::mutex mutex;
  std::condition_variable cv;
  int entered = 0;
  bool release = false;
  Cluster cluster(1, dir_);
  cluster.admin_token = std::string(kToken);
  cluster.admin_test_gate = [&] {
    std::unique_lock lock(mutex);
    ++entered;
    cv.notify_all();
    cv.wait(lock, [&] { return release; });
  };
  cluster.Start(0);
  ASSERT_GE(cluster.WaitLeader(), 0);
  ASSERT_TRUE(WaitFor([&] { return Initialized(cluster.Address(0)); }));
  std::string addr = cluster.Address(0);
  std::vector<std::thread> threads;
  for (std::size_t i = 0; i < kvstore::kMaxConcurrentAdminRequests; ++i) {
    threads.emplace_back([&] { Checksum(addr, 1); });
  }
  {
    std::unique_lock lock(mutex);
    ASSERT_TRUE(cv.wait_for(lock, 10s, [&] {
      return entered == static_cast<int>(kvstore::kMaxConcurrentAdminRequests);
    }));
  }
  EXPECT_EQ(Checksum(addr, 1).status.error_code(), grpc::StatusCode::UNAVAILABLE);
  EXPECT_EQ(SlotAdmin(addr, v1::SLOT_CMD_PURGE, 1, 0, 2).status.error_code(),
            grpc::StatusCode::UNAVAILABLE);
  // A bad token is still refused as such, and the data path is not starved.
  EXPECT_EQ(Checksum(addr, 1, std::string("bad")).status.error_code(),
            grpc::StatusCode::PERMISSION_DENIED);
  EXPECT_EQ(Put(addr, "k", "v").code, v1::OK);
  {
    std::lock_guard lock(mutex);
    release = true;
  }
  cv.notify_all();
  for (auto& thread : threads) {
    thread.join();
  }
  EXPECT_EQ(Checksum(addr, 1).status.error_code(), grpc::StatusCode::OK);
}

// ---- --admin-token-file as a real process ----

class KvServerAdminFlagTest : public KvServerInitialSlotsFlagTest {
 protected:
  // NOLINTNEXTLINE(bugprone-easily-swappable-parameters): test helper, (name, content)
  fs::path TokenFile(const std::string& name, const std::string& content,
                     fs::perms perms = fs::perms::owner_read | fs::perms::owner_write) {
    fs::path path = dir_ / name;
    fs::create_directories(dir_);
    {
      std::ofstream out(path, std::ios::binary);
      out << content;
    }
    fs::permissions(path, perms, fs::perm_options::replace);
    return path;
  }
  // Exit code, or -1 if it did not exit within 5 s.
  int RunExpectingExit(const std::vector<std::string>& flags) {
    std::string addr = Addr(FreePorts(1).at(0));
    pid_t pid = Spawn(addr, dir_ / "data", flags, ErrFile());
    int status = 0;
    if (!WaitFor([&] { return waitpid(pid, &status, WNOHANG) == pid; }, 5s)) {
      kill(pid, SIGKILL);
      waitpid(pid, &status, 0);
      return -1;
    }
    if (!WIFEXITED(status)) {
      return -2;
    }
    return WEXITSTATUS(status);
  }
};

TEST_F(KvServerAdminFlagTest, BadTokenFilesAreUsageErrorsWithExitCode2AndNeverEchoTheToken) {
  using fs::perms;
  const perms rw = perms::owner_read | perms::owner_write;
  fs::path dir = dir_ / "a_directory";
  fs::create_directories(dir);
  const std::vector<std::pair<std::string, fs::path>> bad = {
      {"missing file", dir_ / "does_not_exist"},
      {"empty file", TokenFile("empty", "")},
      {"only a newline", TokenFile("newline", "\n")},
      {"only CRLF", TokenFile("crlf", "\r\n\r\n")},
      {"oversize", TokenFile("big", std::string(257, 'a') + "\n")},
      {"inner space", TokenFile("space", "abc def\n")},
      {"inner newline", TokenFile("inner", "abc\ndef\n")},
      {"control byte", TokenFile("ctl", std::string("abc\x01") + "def")},
      {"non-ascii", TokenFile("utf8", "tok\xc3\xa9n")},
      {"world readable", TokenFile("world", "world-secret-token\n", rw | perms::others_read)},
      {"world writable", TokenFile("worldw", "world-secret-token\n", rw | perms::others_write)},
      {"a directory", dir},
  };
  for (const auto& [what, path] : bad) {
    EXPECT_EQ(RunExpectingExit({"--admin-token-file", path.string()}), 2) << what;
    EXPECT_NE(ErrText().find("admin-token-file"), std::string::npos) << what << ": " << ErrText();
    EXPECT_EQ(ErrText().find("world-secret-token"), std::string::npos) << what;
  }
  // Flag shape errors.
  EXPECT_EQ(RunExpectingExit({"--admin-token-file"}), 2);
  EXPECT_EQ(RunExpectingExit({
                "--admin-token-file",
                "",
            }),
            2);
  fs::path ok = TokenFile("ok", "fine-token\n");
  EXPECT_EQ(
      RunExpectingExit({"--admin-token-file", ok.string(), "--admin-token-file", ok.string()}), 2);
}

TEST_F(KvServerAdminFlagTest, AGoodTokenFileEnablesAdminRpcsAndANewlineIsStripped) {
  fs::path file = TokenFile("good", "file-token-1234\n");
  std::string addr = Addr(FreePorts(1).at(0));
  pid_t pid = Spawn(addr, dir_ / "good_data",
                    {"--shard-count", "2", "--admin-token-file", file.string()}, ErrFile());
  ASSERT_TRUE(WaitFor([&] { return Initialized(addr); })) << ErrText();
  uint32_t slot = kvstore::SlotOf(KeyFor(kShard0, 2));
  EXPECT_EQ(Checksum(addr, slot, std::string("kvserver")).status.error_code(),
            grpc::StatusCode::PERMISSION_DENIED);
  EXPECT_EQ(Checksum(addr, slot, std::string("file-token-1234")).status.error_code(),
            grpc::StatusCode::OK);
  EXPECT_EQ(Terminate(pid), 0);
  EXPECT_EQ(ErrText().find("file-token-1234"), std::string::npos) << "the token must not be logged";
}

TEST_F(KvServerAdminFlagTest, DeniedAdminCallsAndDestructiveCommandsAreLoggedWithoutTheToken) {
  fs::path file = TokenFile("audit", "audit-token-9876\n");
  std::string addr = Addr(FreePorts(1).at(0));
  pid_t pid = Spawn(addr, dir_ / "audit_data",
                    {"--shard-count", "2", "--admin-token-file", file.string()}, ErrFile());
  ASSERT_TRUE(WaitFor([&] { return Initialized(addr); })) << ErrText();
  uint32_t slot = kvstore::SlotOf(KeyFor(kShard0, 2));
  EXPECT_EQ(Checksum(addr, slot, std::string("wrong-token-xyz")).status.error_code(),
            grpc::StatusCode::PERMISSION_DENIED);
  ASSERT_TRUE(
      SlotAdmin(addr, v1::SLOT_CMD_EXPORT_BEGIN, slot, 1, 2, std::string("audit-token-9876"))
          .resp.applied());
  ASSERT_TRUE(
      SlotAdmin(addr, v1::SLOT_CMD_EXPORT_ABORT, slot, 0, 2, std::string("audit-token-9876"))
          .resp.applied());
  for (int i = 0; i < 40; ++i) {
    SlotAdmin(addr, v1::SLOT_CMD_PURGE, slot, 0, 2, std::nullopt);
  }
  EXPECT_EQ(Terminate(pid), 0);
  std::string log = ErrText();
  EXPECT_NE(log.find("denied"), std::string::npos) << log;
  EXPECT_NE(log.find("SlotChecksum"), std::string::npos) << log;
  EXPECT_NE(log.find("EXPORT_ABORT"), std::string::npos) << log;
  EXPECT_NE(log.find("slot " + std::to_string(slot)), std::string::npos) << log;
  EXPECT_EQ(log.find("audit-token-9876"), std::string::npos);
  EXPECT_EQ(log.find("wrong-token-xyz"), std::string::npos);
  EXPECT_EQ(log.find("EXPORT_BEGIN"), std::string::npos) << "only destructive commands are logged";
  std::size_t denied_lines = 0;
  for (std::size_t at = log.find("admin call denied"); at != std::string::npos;
       at = log.find("admin call denied", at + 1)) {
    ++denied_lines;
  }
  EXPECT_GE(denied_lines, 1U);
  EXPECT_LE(denied_lines, 20U) << "denied-call lines are rate limited to about 10 per second";
}

TEST_F(KvServerAdminFlagTest, WithoutTheFlagAdminRpcsAreRefused) {
  std::string addr = Addr(FreePorts(1).at(0));
  pid_t pid = Spawn(addr, dir_ / "off_data", {"--shard-count", "2"}, ErrFile());
  ASSERT_TRUE(WaitFor([&] { return Initialized(addr); })) << ErrText();
  EXPECT_EQ(Checksum(addr, 1).status.error_code(), grpc::StatusCode::PERMISSION_DENIED);
  EXPECT_EQ(Terminate(pid), 0);
}

}  // namespace
