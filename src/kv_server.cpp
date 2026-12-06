#include "kvstore/kv_server.h"

#include <grpcpp/grpcpp.h>

#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <filesystem>
#include <functional>
#include <map>
#include <mutex>
#include <optional>
#include <random>
#include <stdexcept>
#include <string_view>
#include <thread>
#include <utility>
#include <vector>

#include "kv.grpc.pb.h"
#include "kvstore/grpc_transport.h"
#include "kvstore/kv_store.h"
#include "kvstore/shard_map.h"
#include "kvstore/slot_table.h"

namespace kvstore {

namespace {

// Command: [op][u64 node id][u64 request seq][u64 key length][key][value]; empty = no-op.
constexpr char kOpPut = 'P';
constexpr char kOpDelete = 'D';
constexpr char kSlotTag = 'S';  // SlotCommand entries, see slot_table.h
constexpr std::size_t kHeaderBytes = 1 + 8 + 8 + 8;

// Snapshot payload: [magic "KVSS"][u32 version = 1][u32 table length][SlotTable::Serialize()] then
// KvStore::Serialize(). A payload that does not start with the magic is a legacy bare KvStore
// payload (its first 8 bytes are a count far below this magic read as a u64, and it never reaches
// kMaxSnapshotEntries).
constexpr std::string_view kSnapshotMagic = "KVSS";
constexpr uint32_t kSnapshotVersion = 1;
constexpr std::size_t kSnapshotHeaderBytes = 4 + 4 + 4;

void PutU64(std::string& out, uint64_t value) {
  for (int shift = 0; shift < 64; shift += 8) {
    out.push_back(static_cast<char>(value >> shift));
  }
}

uint64_t GetU64(const std::string& in, std::size_t pos) {
  uint64_t value = 0;
  for (int i = 0; i < 8; ++i) {
    value |=
        static_cast<uint64_t>(static_cast<unsigned char>(in[pos + static_cast<std::size_t>(i)]))
        << (8 * i);
  }
  return value;
}

uint32_t GetU32(std::string_view in, std::size_t pos) {
  uint32_t value = 0;
  for (std::size_t i = 0; i < 4; ++i) {
    value |= static_cast<uint32_t>(static_cast<unsigned char>(in[pos + i])) << (8 * i);
  }
  return value;
}

// NOLINTNEXTLINE(bugprone-easily-swappable-parameters): (key, value)
std::string Encode(char op, uint64_t node, uint64_t seq, const std::string& key,
                   const std::string& value) {
  std::string command(1, op);
  PutU64(command, node);
  PutU64(command, seq);
  PutU64(command, key.size());
  command += key;
  command += value;
  return command;
}

// A request waiting for its own command to be applied. code is the apply-time verdict: OK, or
// WRONG_SHARD / MIGRATING when the slot was not writable at the entry's log position (then the
// entry changed nothing and owner/ver say who owns the slot).
struct Waiter {
  bool done = false;
  bool existed = false;
  v1::Code code = v1::OK;
  uint32_t owner = 0;
  uint64_t ver = 0;
};

// What the slot table says about one slot right now.
struct SlotCheck {
  ServeResult result;
  uint32_t owner;
  uint64_t ver;
};

template <class Response>
bool Reject(const SlotCheck& check, Response* response) {
  if (check.result == ServeResult::kWrongShard) {
    response->set_code(v1::WRONG_SHARD);
    response->set_owner_shard(check.owner);
    response->set_owner_ver(check.ver);
    return true;
  }
  if (check.result == ServeResult::kMigrating) {
    response->set_code(v1::MIGRATING);
    return true;
  }
  return false;
}

}  // namespace

struct KvServer::Impl : v1::RaftService::Service, v1::KvService::Service {
  using Id = std::pair<uint64_t, uint64_t>;
  using Clock = std::chrono::steady_clock;

  explicit Impl(ServerConfig cfg) : config(std::move(cfg)) {
    if (config.shard_count < 1 || config.shard_count > 64 ||
        config.shard_id >= config.shard_count) {
      throw std::invalid_argument("shard_count must be 1..64 and shard_id < shard_count");
    }
    if (config.initial_slots == InitialSlots::kNone && config.shard_count < 2) {
      throw std::invalid_argument("initial_slots none needs shard_count > 1");
    }
    for (uint32_t slot = 0; slot < kSlots; ++slot) {
      uint32_t even = ShardOfSlot(slot, config.shard_count);
      if (config.initial_slots == InitialSlots::kNone && even == config.shard_id) {
        even = (config.shard_id + 1) % config.shard_count;
      }
      seed_owner[slot] = even;
    }
  }

  // The table with SLOT_INIT applied, at ver 1. Until the real table is initialized (legacy log or
  // snapshot, or a fresh shard before its SLOT_INIT applies) it decides ownership, so ownership
  // never changes under an old log and a node that has not applied SLOT_INIT yet still refuses
  // foreign keys. Caller holds mutex.
  SlotCheck CheckSlot(uint32_t slot, bool write) const {
    if (!table.Initialized()) {
      if (seed_owner[slot] == config.shard_id) {
        return {ServeResult::kServe, config.shard_id, 1};
      }
      return {ServeResult::kWrongShard, seed_owner[slot], 1};
    }
    return {table.Serves(slot, write), table.Info(slot).owner, table.Info(slot).ver};
  }

  SlotCheck CheckKey(const std::string& key, bool write) {
    std::lock_guard lock(mutex);
    return CheckSlot(SlotOf(key), write);
  }

  // Leader only, once per term and only while the applied table is uninitialized: proposes
  // SLOT_INIT. Idempotent: apply ignores it once the table exists.
  void ProposeInitIfNeeded() {
    if (node->GetRole() != Role::kLeader) {
      return;
    }
    {
      std::lock_guard lock(mutex);
      if (table.Initialized()) {
        return;
      }
    }
    uint64_t term = node->Term();
    if (init_term.exchange(term) == term) {
      return;
    }
    SlotCommand cmd;
    cmd.kind = SlotCommand::kInit;
    cmd.init_owner.assign(seed_owner.begin(), seed_owner.end());
    if (!node->Propose(kvstore::Encode(cmd)).has_value()) {
      init_term = 0;
    }
  }

  ServerConfig config;
  KvStore store;
  SlotTable table{config.shard_id};  // guarded by mutex; changed only by Apply and Restore
  std::array<uint32_t, kSlots> seed_owner{};
  std::atomic<uint64_t> init_term{0};  // last term this node proposed SLOT_INIT in
  std::thread init_thread;
  std::mutex mutex;  // guards waiters, last_applied, table; never held across Raft or gRPC calls
  std::condition_variable cv;
  std::map<Id, Waiter*> waiters;
  uint64_t last_applied = 0;
  std::atomic<bool> stopped{false};
  // Random seed so ids differ across restarts (old log entries carry old ids).
  std::atomic<uint64_t> next_seq{(static_cast<uint64_t>(std::random_device{}()) << 32) |
                                 std::random_device{}()};
  std::atomic<uint64_t> noop_term{0};  // last term a Get proposed a no-op for
  int port = 0;
  std::unique_ptr<GrpcTransport> transport;
  std::unique_ptr<RaftNode> node;
  std::unique_ptr<grpc::Server> server;
  std::atomic<std::size_t> in_flight{0};  // Put/Get/Delete calls being served

  // Admission control: counts a client call, or reports that the cap is reached.
  struct Admission {
    explicit Admission(std::atomic<std::size_t>& counter)
        : counter_(counter), admitted(counter.fetch_add(1) < kMaxConcurrentClientRequests) {}
    ~Admission() { counter_.fetch_sub(1); }
    Admission(const Admission&) = delete;
    Admission& operator=(const Admission&) = delete;
    std::atomic<std::size_t>& counter_;
    bool admitted;
  };

  void Apply(uint64_t index, const std::string& command) {
    std::lock_guard lock(mutex);
    if (!command.empty() && command[0] == kSlotTag) {
      std::optional<SlotCommand> cmd = DecodeSlotCommand(command);
      if (cmd.has_value() && table.Apply(*cmd) == ApplyResult::kApplied &&
          cmd->kind == SlotCommand::kPurge) {
        store.DeleteSlot(cmd->slot);
      }
    } else if (command.size() >= kHeaderBytes &&
               (command[0] == kOpPut || command[0] == kOpDelete) &&
               GetU64(command, 17) <= command.size() - kHeaderBytes) {
      Id id{GetU64(command, 1), GetU64(command, 9)};
      std::string key = command.substr(kHeaderBytes, GetU64(command, 17));
      // Ownership is decided here, at this log position, identically on every replica.
      SlotCheck check = CheckSlot(SlotOf(key), true);
      Waiter result;
      result.done = true;
      if (check.result == ServeResult::kServe) {
        if (command[0] == kOpPut) {
          store.Put(key, command.substr(kHeaderBytes + key.size()));
        } else {
          result.existed = store.Delete(key);
        }
      } else if (check.result == ServeResult::kMigrating) {
        result.code = v1::MIGRATING;
      } else {
        result.code = v1::WRONG_SHARD;
        result.owner = check.owner;
        result.ver = check.ver;
      }
      auto waiter = waiters.find(id);
      if (waiter != waiters.end()) {
        *waiter->second = result;
      }
    }
    last_applied = index;
    cv.notify_all();
  }

  // A snapshot covers every index up to `index`: wake the waiters at once (their entry may be
  // gone).
  void Installed(uint64_t index) {
    {
      std::lock_guard lock(mutex);
      last_applied = std::max(last_applied, index);
    }
    cv.notify_all();
  }

  // Snapshot payload hooks. All run on the applier thread, the only mutator of table and store.
  static void PutU32(std::string& out, uint32_t value) {
    for (int shift = 0; shift < 32; shift += 8) {
      out.push_back(static_cast<char>(value >> shift));
    }
  }

  std::string SnapshotHeader(const std::string& table_bytes) const {
    std::string out(kSnapshotMagic);
    PutU32(out, kSnapshotVersion);
    PutU32(out, static_cast<uint32_t>(table_bytes.size()));
    return out + table_bytes;
  }

  std::string TakeSnapshot() {
    std::string header;
    {
      std::lock_guard lock(mutex);
      header = SnapshotHeader(table.Serialize());
    }
    return header + store.Serialize();
  }

  std::function<std::string()> CaptureSnapshot() {
    std::lock_guard lock(mutex);
    std::string header = SnapshotHeader(table.Serialize());
    std::function<std::string()> serialize = store.Capture();
    return [header = std::move(header), serialize = std::move(serialize)] {
      return header + serialize();
    };
  }

  // Replaces table and store, or throws std::runtime_error (or what KvStore::Restore throws) and
  // changes neither. A payload without the header is legacy: its table is a fresh uninitialized one
  // (never Restore("")), seeded by the leader's SLOT_INIT later.
  void RestoreSnapshot(std::string_view data) {
    SlotTable restored(config.shard_id);
    if (data.substr(0, kSnapshotMagic.size()) == kSnapshotMagic) {
      if (data.size() < kSnapshotHeaderBytes) {
        throw std::runtime_error("snapshot: truncated header");
      }
      uint32_t version = GetU32(data, 4);
      uint32_t table_bytes = GetU32(data, 8);
      if (version != kSnapshotVersion || table_bytes > data.size() - kSnapshotHeaderBytes ||
          !SlotTable::Restore(data.substr(kSnapshotHeaderBytes, table_bytes), restored)) {
        throw std::runtime_error("snapshot: bad slot table section");
      }
      data.remove_prefix(kSnapshotHeaderBytes + table_bytes);
    }
    std::lock_guard lock(mutex);
    store.Restore(data);  // throws with the store unchanged
    table = restored;
  }

  std::string LeaderAddress() {
    auto leader = node->LeaderId();
    if (!leader.has_value() || !config.peers.contains(*leader)) {
      return "";
    }
    return config.peers.at(*leader);
  }

  // Proposes a Put (value set) or Delete and waits until it is applied here.
  // The outcome of a Put/Delete that was applied: the slot owner hint for WRONG_SHARD.
  struct Hint {
    uint32_t owner = 0;
    uint64_t ver = 0;
  };

  template <class Response>
  static void SetHint(Response* response, const Hint& hint) {
    if (response->code() == v1::WRONG_SHARD) {
      response->set_owner_shard(hint.owner);
      response->set_owner_ver(hint.ver);
    }
  }

  // NOLINTNEXTLINE(bugprone-easily-swappable-parameters): (key, value)
  v1::Code Submit(char op, const std::string& key, const std::string& value, std::string& leader,
                  bool& existed, Hint& hint) {
    auto deadline = Clock::now() + config.request_timeout;
    Id id{static_cast<uint64_t>(config.id), next_seq++};
    std::string command = Encode(op, id.first, id.second, key, value);  // may throw: before waiter
    Waiter waiter;
    {
      std::lock_guard lock(mutex);
      waiters[id] = &waiter;
    }
    if (config.submit_test_gate) {
      config.submit_test_gate();
    }
    auto index = node->Propose(std::move(command));
    std::unique_lock lock(mutex);
    bool woke = index.has_value() && cv.wait_until(lock, deadline, [&] {
      return waiter.done || stopped || last_applied >= *index;
    });
    waiters.erase(id);
    lock.unlock();
    if (!index.has_value()) {
      leader = LeaderAddress();
      return v1::NOT_LEADER;
    }
    if (waiter.done) {
      existed = waiter.existed;
      hint = {waiter.owner, waiter.ver};
      return waiter.code;
    }
    if (!woke) {
      return v1::TIMEOUT;
    }
    return v1::UNAVAILABLE;  // our entry was replaced by another leader's, or we are stopping
  }

  grpc::Status RequestVote(grpc::ServerContext*, const v1::RequestVoteArgs* request,
                           v1::RequestVoteReply* reply) override {
    if (!config.peers.contains(request->candidate_id())) {
      return {grpc::StatusCode::INVALID_ARGUMENT, "unknown candidate"};
    }
    auto result = node->HandleRequestVote({request->term(), request->candidate_id(),
                                           request->last_log_index(), request->last_log_term(),
                                           request->pre_vote()});
    reply->set_term(result.term);
    reply->set_granted(result.granted);
    return grpc::Status::OK;
  }

  grpc::Status AppendEntries(grpc::ServerContext*, const v1::AppendEntriesArgs* request,
                             v1::AppendEntriesReply* reply) override {
    bool too_big = std::ranges::any_of(request->entries(), [](const v1::LogEntry& entry) {
      return entry.command().size() > kMaxCommandBytes;
    });
    if (!config.peers.contains(request->leader_id()) ||
        static_cast<std::size_t>(request->entries_size()) > kMaxAppendEntries || too_big) {
      return {grpc::StatusCode::INVALID_ARGUMENT, "bad AppendEntries"};
    }
    AppendEntriesArgs args{request->term(), request->leader_id(), request->prev_log_index(),
                           request->prev_log_term()};
    args.leader_commit = request->leader_commit();
    for (const auto& entry : request->entries()) {
      args.entries.push_back({entry.term(), entry.command()});
    }
    auto result = node->HandleAppendEntries(args);
    reply->set_term(result.term);
    reply->set_success(result.success);
    reply->set_conflict_index(result.conflict_index);
    return grpc::Status::OK;
  }

  grpc::Status InstallSnapshot(grpc::ServerContext*, const v1::InstallSnapshotArgs* request,
                               v1::InstallSnapshotReply* reply) override {
    if (!config.peers.contains(request->leader_id()) || request->data().size() > kMaxBatchBytes) {
      return {grpc::StatusCode::INVALID_ARGUMENT, "bad InstallSnapshot"};
    }
    auto result = node->HandleInstallSnapshot(
        {request->term(), request->leader_id(), request->last_included_index(),
         request->last_included_term(), request->offset(), request->data(), request->done(),
         request->total_size(), request->data_crc()});
    reply->set_term(result.term);
    reply->set_success(result.success);
    return grpc::Status::OK;
  }

  grpc::Status Put(grpc::ServerContext*, const v1::PutRequest* request,
                   v1::PutResponse* response) override {
    Admission admission(in_flight);
    if (!admission.admitted) {
      return {grpc::StatusCode::UNAVAILABLE, "too many concurrent requests"};
    }
    if (request->key().empty() || request->key().size() > kMaxKeyBytes ||
        request->value().size() > kMaxValueBytes) {
      response->set_code(v1::INVALID_ARGUMENT);
      return grpc::Status::OK;
    }
    ProposeInitIfNeeded();
    if (Reject(CheckKey(request->key(), true), response)) {
      return grpc::Status::OK;
    }
    std::string leader;
    bool existed = false;
    Hint hint;
    response->set_code(Submit(kOpPut, request->key(), request->value(), leader, existed, hint));
    response->set_leader_address(leader);
    SetHint(response, hint);
    return grpc::Status::OK;
  }

  grpc::Status Delete(grpc::ServerContext*, const v1::DeleteRequest* request,
                      v1::DeleteResponse* response) override {
    Admission admission(in_flight);
    if (!admission.admitted) {
      return {grpc::StatusCode::UNAVAILABLE, "too many concurrent requests"};
    }
    if (request->key().empty() || request->key().size() > kMaxKeyBytes) {
      response->set_code(v1::INVALID_ARGUMENT);
      return grpc::Status::OK;
    }
    ProposeInitIfNeeded();
    if (Reject(CheckKey(request->key(), true), response)) {
      return grpc::Status::OK;
    }
    std::string leader;
    bool existed = false;
    Hint hint;
    response->set_code(Submit(kOpDelete, request->key(), "", leader, existed, hint));
    response->set_leader_address(leader);
    response->set_existed(existed);
    SetHint(response, hint);
    return grpc::Status::OK;
  }

  grpc::Status Get(grpc::ServerContext*, const v1::GetRequest* request,
                   v1::GetResponse* response) override {
    Admission admission(in_flight);
    if (!admission.admitted) {
      return {grpc::StatusCode::UNAVAILABLE, "too many concurrent requests"};
    }
    if (request->key().empty() || request->key().size() > kMaxKeyBytes) {
      response->set_code(v1::INVALID_ARGUMENT);
      return grpc::Status::OK;
    }
    ProposeInitIfNeeded();
    if (Reject(CheckKey(request->key(), false), response)) {
      return grpc::Status::OK;
    }
    auto deadline = Clock::now() + config.request_timeout;
    while (!stopped) {
      auto remaining =
          std::chrono::duration_cast<std::chrono::milliseconds>(deadline - Clock::now());
      if (remaining <= std::chrono::milliseconds(0)) {
        response->set_code(v1::TIMEOUT);
        return grpc::Status::OK;
      }
      if (node->ReadIndex(remaining).has_value()) {
        // Authoritative: the table and the store are read at the same applied state.
        std::lock_guard lock(mutex);
        SlotCheck check = CheckSlot(SlotOf(request->key()), false);
        if (Reject(check, response)) {
          return grpc::Status::OK;
        }
        auto value = store.Get(request->key());
        response->set_code(v1::OK);
        response->set_found(value.has_value());
        response->set_value(value.value_or(""));
        return grpc::Status::OK;
      }
      if (node->GetRole() != Role::kLeader) {
        response->set_code(v1::NOT_LEADER);
        response->set_leader_address(LeaderAddress());
        return grpc::Status::OK;
      }
      // ReadIndex needs an entry committed in the current term: one no-op per term, not per Get.
      auto committed = node->EntryAt(node->CommitIndex());
      if (!committed.has_value() || committed->term != node->Term()) {
        uint64_t term = node->Term();
        if (noop_term.exchange(term) != term) {
          node->Propose("");
        }
      }
      std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }
    response->set_code(v1::UNAVAILABLE);
    return grpc::Status::OK;
  }

  grpc::Status Status(grpc::ServerContext*, const v1::StatusRequest*,
                      v1::StatusResponse* response) override {
    response->set_code(v1::OK);
    response->set_node_id(config.id);
    switch (node->GetRole()) {
      case Role::kLeader:
        response->set_role("leader");
        break;
      case Role::kCandidate:
        response->set_role("candidate");
        break;
      case Role::kFollower:
        response->set_role("follower");
        break;
    }
    response->set_term(node->Term());
    response->set_leader_id(node->LeaderId().value_or(-1));
    response->set_commit_index(node->CommitIndex());
    response->set_last_log_index(node->LastLogIndex());
    response->set_shard_id(config.shard_id);
    response->set_shard_count(config.shard_count);
    return grpc::Status::OK;
  }

  // Local read of this replica's table (no ReadIndex): a follower may lag the leader.
  grpc::Status GetSlotMap(grpc::ServerContext*, const v1::GetSlotMapRequest*,
                          v1::GetSlotMapResponse* response) override {
    std::lock_guard lock(mutex);
    response->set_code(v1::OK);
    response->set_shard_id(config.shard_id);
    response->set_initialized(table.Initialized());
    if (table.Initialized()) {
      for (uint32_t slot = 0; slot < kSlots; ++slot) {
        SlotInfo info = table.Info(slot);
        v1::SlotEntry* entry = response->add_slots();
        entry->set_state(static_cast<v1::SlotStateCode>(info.state));
        entry->set_owner(info.owner);
        entry->set_peer(info.peer);
        entry->set_ver(info.ver);
      }
    }
    return grpc::Status::OK;
  }
};

KvServer::KvServer(ServerConfig config) : impl_(new Impl(std::move(config))) {}

KvServer::~KvServer() { Stop(); }

void KvServer::Start() {
  auto& impl = *impl_;
  // Only a directory created here gets 0700; an existing one (or a symlink target) is left alone.
  if (std::filesystem::create_directories(impl.config.data_dir)) {
    std::filesystem::permissions(impl.config.data_dir, std::filesystem::perms::owner_all,
                                 std::filesystem::perm_options::replace);
  }
  std::vector<int> peer_ids;
  peer_ids.reserve(impl.config.peers.size());
  for (const auto& peer : impl.config.peers) {
    peer_ids.push_back(peer.first);
  }
  impl.transport = std::make_unique<GrpcTransport>(impl.config.peers, impl.config.rpc_deadline);
  impl.node = std::make_unique<RaftNode>(
      impl.config.id, peer_ids, *impl.transport, impl.config.data_dir / "raft_state",
      impl.config.raft,
      [&impl](uint64_t index, const std::string& command) { impl.Apply(index, command); },
      SnapshotHooks{[&impl] { return impl.TakeSnapshot(); },
                    [&impl](std::string_view data) { impl.RestoreSnapshot(data); },
                    [&impl] { return impl.store.ApproxBytes(); },
                    [&impl](uint64_t index) { impl.Installed(index); },
                    [&impl] {
                      std::function<std::string()> serialize = impl.CaptureSnapshot();
                      return std::function<std::string()>([gate = impl.config.snapshot_test_gate,
                                                           serialize = std::move(serialize)] {
                        if (gate) {
                          gate();
                        }
                        return serialize();
                      });
                    }});

  grpc::ServerBuilder builder;
  // No TLS/auth yet: plaintext listener.
  builder.AddListeningPort(impl.config.listen_address, grpc::InsecureServerCredentials(),
                           &impl.port);
  grpc::ResourceQuota quota;
  quota.SetMaxThreads(64);  // client calls are capped at kMaxConcurrentClientRequests (32), leaving
                            // >= 32 for Raft/Status
  builder.SetResourceQuota(quota);
  builder.AddChannelArgument(GRPC_ARG_MAX_CONNECTION_IDLE_MS, 5 * 60 * 1000);
  builder.AddChannelArgument(GRPC_ARG_MAX_CONCURRENT_STREAMS, 100);
  builder.RegisterService(static_cast<v1::RaftService::Service*>(&impl));
  builder.RegisterService(static_cast<v1::KvService::Service*>(&impl));
  impl.server = builder.BuildAndStart();
  if (!impl.server || impl.port == 0) {
    throw std::runtime_error("cannot listen on " + impl.config.listen_address);
  }
  impl.node->Start();
  impl.init_thread = std::thread([&impl] {
    while (!impl.stopped) {
      impl.ProposeInitIfNeeded();
      std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }
  });
}

void KvServer::Stop() {
  auto& impl = *impl_;
  if (impl.stopped.exchange(true)) {
    return;
  }
  {
    std::lock_guard lock(impl.mutex);  // pairs with the waiters' predicate
  }
  impl.cv.notify_all();
  if (impl.init_thread.joinable()) {
    impl.init_thread.join();
  }
  if (impl.node) {
    impl.node->Stop();
  }
  if (impl.server) {
    impl.server->Shutdown(std::chrono::system_clock::now() + std::chrono::milliseconds(500));
  }
}

int KvServer::Port() const { return impl_->port; }

RaftNode& KvServer::Raft() { return *impl_->node; }

std::optional<uint64_t> KvServer::ProposeSlotCommandForTest(const SlotCommand& cmd) {
  auto& impl = *impl_;
  auto index = impl.node->Propose(Encode(cmd));
  if (!index.has_value()) {
    return std::nullopt;
  }
  std::unique_lock lock(impl.mutex);
  bool applied = impl.cv.wait_for(lock, impl.config.request_timeout,
                                  [&] { return impl.stopped || impl.last_applied >= *index; });
  if (!applied || impl.last_applied < *index) {
    return std::nullopt;
  }
  return index;
}

const KvStore& KvServer::StoreForTest() const { return impl_->store; }

}  // namespace kvstore
