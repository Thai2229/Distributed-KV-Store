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
#include <iostream>
#include <iterator>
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
#include "kvstore/admin_token.h"
#include "kvstore/grpc_transport.h"
#include "kvstore/kv_store.h"
#include "kvstore/shard_map.h"
#include "kvstore/slot_table.h"

namespace kvstore {

namespace {

// Command: [op][u64 node id][u64 request seq][u64 key length][key][value]; empty = no-op.
constexpr char kOpPut = 'P';
constexpr char kOpDelete = 'D';
constexpr uint64_t kMaxPreInitSkipLogs = 10;
constexpr char kSlotTag = 'S';  // SlotCommand entries, see slot_table.h
constexpr std::size_t kHeaderBytes = 1 + 8 + 8 + 8;
// IMPORT_DATA entry: [0x49 'I'][u8 version = 1][u32 slot][u64 ver][u64 node id][u64 request seq]
// [u32 count] then count x ([u32 klen][key][u32 vlen][value]), little endian, nothing after. ver is
// the pending ver of the move (IMPORT_BEGIN's). node id and seq make every entry unique, so a
// waiter can tell its own entry from another leader's at the same index.
constexpr char kImportTag = 'I';
constexpr char kImportVersion = 1;
constexpr std::size_t kImportHeaderBytes = 1 + 1 + 4 + 8 + 8 + 8 + 4;
constexpr std::size_t kImportEntryOverhead = 4 + 4;
constexpr std::size_t kMaxSlotOutcomes = 4096;  // applied slot entries remembered for waiters
constexpr std::size_t kOutcomeIdBytes = 64;     // prefix of the entry that identifies it
static_assert(static_cast<int>(SlotCommand::kExportBegin) == v1::SLOT_CMD_EXPORT_BEGIN &&
              static_cast<int>(SlotCommand::kExportAbort) == v1::SLOT_CMD_EXPORT_ABORT &&
              static_cast<int>(SlotCommand::kHandoff) == v1::SLOT_CMD_HANDOFF &&
              static_cast<int>(SlotCommand::kImportBegin) == v1::SLOT_CMD_IMPORT_BEGIN &&
              static_cast<int>(SlotCommand::kImportCommit) == v1::SLOT_CMD_IMPORT_COMMIT &&
              static_cast<int>(SlotCommand::kImportAbort) == v1::SLOT_CMD_IMPORT_ABORT &&
              static_cast<int>(SlotCommand::kPurge) == v1::SLOT_CMD_PURGE);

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

void PutU32(std::string& out, uint32_t value) {
  for (int shift = 0; shift < 32; shift += 8) {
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

bool ImportEntryOk(std::string_view key, std::string_view value, uint32_t slot) {
  return !key.empty() && key.size() <= kMaxKeyBytes && value.size() <= kMaxValueBytes &&
         SlotOf(key) == slot;
}

// Size of the IMPORT_DATA entry for these pairs.
std::size_t ImportDataBytes(const google::protobuf::RepeatedPtrField<v1::KeyValue>& entries) {
  std::size_t bytes = kImportHeaderBytes;
  for (const v1::KeyValue& entry : entries) {
    bytes += kImportEntryOverhead + entry.key().size() + entry.value().size();
  }
  return bytes;
}

// NOLINTNEXTLINE(bugprone-easily-swappable-parameters): (slot, ver, node, seq)
std::string EncodeImportData(uint32_t slot, uint64_t ver, uint64_t node, uint64_t seq,
                             const google::protobuf::RepeatedPtrField<v1::KeyValue>& entries) {
  std::string out;
  out.reserve(ImportDataBytes(entries));
  out.push_back(kImportTag);
  out.push_back(kImportVersion);
  PutU32(out, slot);
  PutU64(out, ver);
  PutU64(out, node);
  PutU64(out, seq);
  PutU32(out, static_cast<uint32_t>(entries.size()));
  for (const v1::KeyValue& entry : entries) {
    PutU32(out, static_cast<uint32_t>(entry.key().size()));
    out += entry.key();
    PutU32(out, static_cast<uint32_t>(entry.value().size()));
    out += entry.value();
  }
  return out;
}

struct ImportData {
  uint32_t slot = 0;
  uint64_t ver = 0;
  std::vector<std::pair<std::string, std::string>> pairs;
};

// Strict: any deviation from the format or limits (also a key outside the slot) gives nullopt, so
// every replica ignores the same entries.
std::optional<ImportData> DecodeImportData(const std::string& in) {
  if (in.size() < kImportHeaderBytes || in.size() > kMaxCommandBytes || in[0] != kImportTag ||
      in[1] != kImportVersion) {
    return std::nullopt;
  }
  ImportData data;
  data.slot = GetU32(in, 2);
  data.ver = GetU64(in, 6);
  uint32_t count = GetU32(in, kImportHeaderBytes - 4);
  if (data.slot >= kSlots || data.ver == 0 || count == 0 || count > kMaxImportBatchEntries) {
    return std::nullopt;
  }
  std::size_t pos = kImportHeaderBytes;
  for (uint32_t i = 0; i < count; ++i) {
    std::array<std::string, 2> parts;
    for (std::string& part : parts) {
      if (in.size() - pos < 4) {
        return std::nullopt;
      }
      std::size_t length = GetU32(in, pos);
      pos += 4;
      if (in.size() - pos < length) {
        return std::nullopt;
      }
      part = in.substr(pos, length);
      pos += length;
    }
    if (!ImportEntryOk(parts[0], parts[1], data.slot)) {
      return std::nullopt;
    }
    data.pairs.emplace_back(std::move(parts[0]), std::move(parts[1]));
  }
  if (pos != in.size()) {
    return std::nullopt;
  }
  return data;
}

const char* KindName(SlotCommand::Kind kind) {
  switch (kind) {
    case SlotCommand::kInit:
      return "INIT";
    case SlotCommand::kExportBegin:
      return "EXPORT_BEGIN";
    case SlotCommand::kExportAbort:
      return "EXPORT_ABORT";
    case SlotCommand::kHandoff:
      return "HANDOFF";
    case SlotCommand::kImportBegin:
      return "IMPORT_BEGIN";
    case SlotCommand::kImportCommit:
      return "IMPORT_COMMIT";
    case SlotCommand::kImportAbort:
      return "IMPORT_ABORT";
    case SlotCommand::kPurge:
      return "PURGE";
  }
  return "?";
}

// A move's ver counts moves of one slot: anything above this is a client bug.
constexpr uint64_t kMaxAdminVer = SlotTable::kMaxSlotVer;
constexpr int kMaxDeniedLogsPerSecond = 10;

// What applying one slot entry (SlotCommand or IMPORT_DATA) did, for the admin call waiting on it.
struct SlotOutcome {
  std::size_t size = 0;
  std::string id;  // first kOutcomeIdBytes of the entry
  bool applied = false;
  SlotInfo info{SlotState::kUninit, 0, 0, 0};  // the slot right after the entry
};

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

// Latency of one operation: bucket upper bounds in microseconds, the last bucket is +inf.
constexpr std::array<uint64_t, 5> kLatencyBoundsUs = {1000, 5000, 20000, 100000, 500000};

struct OpStats {
  std::array<std::atomic<uint64_t>, kLatencyBoundsUs.size() + 1> buckets{};
  std::atomic<uint64_t> sum_us{0};
  std::atomic<uint64_t> count{0};

  void Observe(uint64_t us) {
    std::size_t bucket = 0;
    while (bucket < kLatencyBoundsUs.size() && us > kLatencyBoundsUs[bucket]) {
      ++bucket;
    }
    buckets[bucket].fetch_add(1, std::memory_order_relaxed);
    sum_us.fetch_add(us, std::memory_order_relaxed);
    count.fetch_add(1, std::memory_order_relaxed);
  }
  // Adds the bucket counts to `out`; returns (sum_us, count).
  std::pair<uint64_t, uint64_t> Fill(google::protobuf::RepeatedField<uint64_t>* out) const {
    for (const auto& bucket : buckets) {
      out->Add(bucket.load(std::memory_order_relaxed));
    }
    return {sum_us.load(std::memory_order_relaxed), count.load(std::memory_order_relaxed)};
  }
};

// Relaxed counters: nothing orders them against other state.
struct ClientCounters {
  std::atomic<uint64_t> puts_ok{0};
  std::atomic<uint64_t> gets_ok{0};
  std::atomic<uint64_t> deletes_ok{0};
  std::atomic<uint64_t> unavailable{0};
  std::atomic<uint64_t> timeouts{0};
  std::atomic<uint64_t> not_leader{0};
  std::atomic<uint64_t> invalid{0};
  std::atomic<uint64_t> wrong_shard{0};
  std::atomic<uint64_t> migrating{0};
  std::atomic<uint64_t> admin_ok{0};
  std::atomic<uint64_t> admin_denied{0};
  OpStats put;
  OpStats get;
  OpStats del;
};

}  // namespace

struct KvServer::Impl : v1::RaftService::Service,
                        v1::KvService::Service,
                        v1::AdminService::Service {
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

  // Fast path before Raft. A follower's table may be stale, so while a leader is known it only
  // redirects (NOT_LEADER); WRONG_SHARD/MIGRATING come from the leader's table here, and from the
  // apply-time / after-ReadIndex checks authoritatively. With no known leader the local table
  // answers. Returns true if `response` is complete.
  template <class Response>
  bool RejectEarly(const std::string& key, bool write, Response* response) {
    if (node->GetRole() != Role::kLeader) {
      std::string leader = LeaderAddress();
      if (!leader.empty()) {
        response->set_code(v1::NOT_LEADER);
        response->set_leader_address(leader);
        return true;
      }
    }
    SlotCheck check{ServeResult::kServe, 0, 0};
    {
      std::lock_guard lock(mutex);
      check = CheckSlot(SlotOf(key), write);
    }
    return Reject(check, response);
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
  std::atomic<uint64_t> pre_init_skips{0};       // log lines are capped
  bool track_slot_entries = false;               // test seam, guarded by mutex
  std::map<uint64_t, std::string> slot_entries;  // index -> command, only while tracking
  std::atomic<uint64_t> init_term{0};            // last term this node proposed SLOT_INIT in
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
  std::mutex denied_log_mutex;
  int64_t denied_log_second = 0;  // guarded by denied_log_mutex
  int denied_log_count = 0;
  std::atomic<std::size_t> admin_in_flight{0};    // AdminService calls being served
  std::map<uint64_t, SlotOutcome> slot_outcomes;  // index -> outcome, newest kMaxSlotOutcomes
  ClientCounters counters;

  // Runs a client handler body, then counts its outcome once and its latency. A gRPC error status
  // is an admission rejection. Status calls are not measured.
  template <class Resp, class Body>
  grpc::Status Measured(OpStats& op, std::atomic<uint64_t>& ok, Resp* response, Body body) {
    auto start = Clock::now();
    grpc::Status status = body();
    auto us = std::chrono::duration_cast<std::chrono::microseconds>(Clock::now() - start).count();
    op.Observe(static_cast<uint64_t>(us));
    std::atomic<uint64_t>* outcome = &counters.unavailable;
    if (status.ok()) {
      switch (response->code()) {
        case v1::OK:
          outcome = &ok;
          break;
        case v1::INVALID_ARGUMENT:
          outcome = &counters.invalid;
          break;
        case v1::WRONG_SHARD:
          outcome = &counters.wrong_shard;
          break;
        case v1::MIGRATING:
          outcome = &counters.migrating;
          break;
        case v1::NOT_LEADER:
          outcome = &counters.not_leader;
          break;
        case v1::TIMEOUT:
          outcome = &counters.timeouts;
          break;
        default:
          break;
      }
    }
    outcome->fetch_add(1, std::memory_order_relaxed);
    return status;
  }

  // Admission control: counts a client call, or reports that the cap is reached.
  struct Admission {
    explicit Admission(std::atomic<std::size_t>& counter,
                       std::size_t limit = kMaxConcurrentClientRequests)
        : counter_(counter), admitted(counter.fetch_add(1) < limit) {}
    ~Admission() { counter_.fetch_sub(1); }
    Admission(const Admission&) = delete;
    Admission& operator=(const Admission&) = delete;
    std::atomic<std::size_t>& counter_;
    bool admitted;
  };

  void Apply(uint64_t index, const std::string& command) {
    std::lock_guard lock(mutex);
    if (!command.empty() && command[0] == kSlotTag) {
      if (track_slot_entries) {
        slot_entries[index] = command;
      }
      std::optional<SlotCommand> cmd = DecodeSlotCommand(command);
      if (cmd.has_value()) {
        bool applied = table.Apply(*cmd) == ApplyResult::kApplied;
        // Deterministic on every replica: only an applied PURGE or IMPORT_ABORT touches the store.
        // The aborted slot held nothing but imported keys: clients got MIGRATING while importing.
        if (applied &&
            (cmd->kind == SlotCommand::kPurge || cmd->kind == SlotCommand::kImportAbort)) {
          store.DeleteSlot(cmd->slot);
        }
        if (applied &&
            (cmd->kind == SlotCommand::kHandoff || cmd->kind == SlotCommand::kPurge ||
             cmd->kind == SlotCommand::kImportAbort || cmd->kind == SlotCommand::kExportAbort)) {
          std::cerr << "kvserver: slot command applied: " << KindName(cmd->kind) << " slot "
                    << cmd->slot << " ver " << cmd->ver << " (log index " << index << ")\n";
        }
        RecordOutcome(index, command, applied, cmd->slot);
      }
    } else if (!command.empty() && command[0] == kImportTag) {
      std::optional<ImportData> data = DecodeImportData(command);
      if (data.has_value()) {
        SlotInfo info = table.Info(data->slot);
        bool applied = info.state == SlotState::kImporting && info.ver + 1 == data->ver;
        if (applied) {
          for (auto& [key, value] : data->pairs) {
            store.Put(std::move(key), std::move(value));
          }
        }
        RecordOutcome(index, command, applied, data->slot);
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
      if (!table.Initialized() && check.result != ServeResult::kServe &&
          pre_init_skips.fetch_add(1) < kMaxPreInitSkipLogs) {
        std::cerr << "kvserver: skipped log entry " << index
                  << " (slot not owned under the seed table before SLOT_INIT applied)\n";
      }
      auto waiter = waiters.find(id);
      if (waiter != waiters.end()) {
        *waiter->second = result;
      }
    }
    last_applied = index;
    cv.notify_all();
  }

  // Caller holds mutex. Slot must be < kSlots or the entry is not remembered.
  void RecordOutcome(uint64_t index, const std::string& command, bool applied, uint32_t slot) {
    if (slot >= kSlots) {
      return;
    }
    slot_outcomes[index] = {command.size(), command.substr(0, kOutcomeIdBytes), applied,
                            table.Info(slot)};
    if (slot_outcomes.size() > kMaxSlotOutcomes) {
      slot_outcomes.erase(slot_outcomes.begin());
    }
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
  std::string SnapshotHeader(const std::string& table_bytes) const {
    std::string out(kSnapshotMagic);
    PutU32(out, kSnapshotVersion);
    PutU32(out, static_cast<uint32_t>(table_bytes.size()));
    return out + table_bytes;
  }

  // KvStore enforces kMaxSnapshotBytes on its own part; the header must fit in the same limit.
  static std::string WithHeader(const std::string& header, const std::string& payload) {
    if (header.size() + payload.size() > kMaxSnapshotBytes) {
      throw std::runtime_error("snapshot with slot table exceeds kMaxSnapshotBytes");
    }
    return header + payload;
  }

  std::string TakeSnapshot() {
    std::string header;
    {
      std::lock_guard lock(mutex);
      header = SnapshotHeader(table.Serialize());
    }
    return WithHeader(header, store.Serialize());
  }

  std::function<std::string()> CaptureSnapshot() {
    std::lock_guard lock(mutex);
    std::string header = SnapshotHeader(table.Serialize());
    std::function<std::string()> serialize = store.Capture();
    return [header = std::move(header), serialize = std::move(serialize)] {
      return WithHeader(header, serialize());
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

  // Proposes a Put (value set) or Delete and waits until it is applied here.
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
    return Measured(counters.put, counters.puts_ok, response,
                    [&] { return PutBody(request, response); });
  }

  grpc::Status Delete(grpc::ServerContext*, const v1::DeleteRequest* request,
                      v1::DeleteResponse* response) override {
    return Measured(counters.del, counters.deletes_ok, response,
                    [&] { return DeleteBody(request, response); });
  }

  grpc::Status Get(grpc::ServerContext*, const v1::GetRequest* request,
                   v1::GetResponse* response) override {
    return Measured(counters.get, counters.gets_ok, response,
                    [&] { return GetBody(request, response); });
  }

  grpc::Status PutBody(const v1::PutRequest* request, v1::PutResponse* response) {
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
    if (RejectEarly(request->key(), true, response)) {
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

  grpc::Status DeleteBody(const v1::DeleteRequest* request, v1::DeleteResponse* response) {
    Admission admission(in_flight);
    if (!admission.admitted) {
      return {grpc::StatusCode::UNAVAILABLE, "too many concurrent requests"};
    }
    if (request->key().empty() || request->key().size() > kMaxKeyBytes) {
      response->set_code(v1::INVALID_ARGUMENT);
      return grpc::Status::OK;
    }
    ProposeInitIfNeeded();
    if (RejectEarly(request->key(), true, response)) {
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

  grpc::Status GetBody(const v1::GetRequest* request, v1::GetResponse* response) {
    Admission admission(in_flight);
    if (!admission.admitted) {
      return {grpc::StatusCode::UNAVAILABLE, "too many concurrent requests"};
    }
    if (request->key().empty() || request->key().size() > kMaxKeyBytes) {
      response->set_code(v1::INVALID_ARGUMENT);
      return grpc::Status::OK;
    }
    ProposeInitIfNeeded();
    if (RejectEarly(request->key(), false, response)) {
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
        // A SLOT_INIT proposed in this term is the current-term entry the read waits for.
        if (init_term.load() != term && noop_term.exchange(term) != term) {
          node->Propose("");
        }
      }
      std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }
    response->set_code(v1::UNAVAILABLE);
    return grpc::Status::OK;
  }

  // ---- AdminService ----

  // True if the call carries exactly one x-admin-token equal to the configured token. Nothing is
  // allowed without a configured token. The token is never logged.
  bool AdminAllowed(const grpc::ServerContext* context) const {
    const auto& metadata = context->client_metadata();
    auto [first, last] = metadata.equal_range("x-admin-token");
    if (config.admin_token.empty() || first == last || std::next(first) != last) {
      return false;
    }
    return TokenMatches(config.admin_token,
                        std::string_view(first->second.data(), first->second.size()));
  }

  // One stderr line per refused admin call, at most kMaxDeniedLogsPerSecond per second. Never the
  // token.
  void LogDenied(const char* method, const std::string& peer) {
    auto second =
        std::chrono::duration_cast<std::chrono::seconds>(Clock::now().time_since_epoch()).count();
    {
      std::lock_guard lock(denied_log_mutex);
      if (second != denied_log_second) {
        denied_log_second = second;
        denied_log_count = 0;
      }
      if (denied_log_count++ >= kMaxDeniedLogsPerSecond) {
        return;
      }
    }
    std::cerr << "kvserver: admin call denied: " << method << " from " << peer << "\n";
  }

  // Authentication, admission control, then the body. Only authenticated calls answered with code
  // OK count as admin_calls_ok.
  template <class Response, class Body>
  grpc::Status Admin(const grpc::ServerContext* context, const char* method, Response* response,
                     Body body) {
    if (!AdminAllowed(context)) {
      counters.admin_denied.fetch_add(1, std::memory_order_relaxed);
      LogDenied(method, context->peer());
      return {grpc::StatusCode::PERMISSION_DENIED, "admin access denied"};
    }
    Admission admission(admin_in_flight, kMaxConcurrentAdminRequests);
    if (!admission.admitted) {
      return {grpc::StatusCode::UNAVAILABLE, "too many concurrent admin requests"};
    }
    if (config.admin_test_gate) {
      config.admin_test_gate();
    }
    grpc::Status status = body();
    if (status.ok() && response->code() == v1::OK) {
      counters.admin_ok.fetch_add(1, std::memory_order_relaxed);
    }
    return status;
  }

  template <class Response>
  bool NotLeader(Response* response) {
    if (node->GetRole() == Role::kLeader) {
      return false;
    }
    response->set_code(v1::NOT_LEADER);
    response->set_leader_address(LeaderAddress());
    return true;
  }

  static void FillSlot(v1::SlotEntry* out, const SlotInfo& info) {
    out->set_state(static_cast<v1::SlotStateCode>(info.state));
    out->set_owner(info.owner);
    out->set_peer(info.peer);
    out->set_ver(info.ver);
  }

  // Proposes a slot entry and waits until this node has applied it. OK: `outcome` is what applying
  // THIS entry (not another leader's at the same index) did.
  v1::Code ProposeAndWait(const std::string& command, std::string& leader, SlotOutcome& outcome) {
    auto deadline = Clock::now() + config.request_timeout;
    auto index = node->Propose(command);
    if (!index.has_value()) {
      leader = LeaderAddress();
      return v1::NOT_LEADER;
    }
    std::unique_lock lock(mutex);
    bool woke = cv.wait_until(lock, deadline, [&] { return stopped || last_applied >= *index; });
    auto found = slot_outcomes.find(*index);
    if (found != slot_outcomes.end() && found->second.size == command.size() &&
        found->second.id == command.substr(0, kOutcomeIdBytes)) {
      outcome = found->second;
      return v1::OK;
    }
    if (!woke) {
      return v1::TIMEOUT;
    }
    return v1::UNAVAILABLE;  // replaced by another leader's entry, covered by a snapshot, or
                             // stopping
  }

  // Linearizable read barrier on the leader (same steps as Get). OK: the applied state includes
  // everything committed before the call.
  v1::Code ReadBarrier(std::string& leader) {
    auto deadline = Clock::now() + config.request_timeout;
    while (!stopped) {
      auto remaining =
          std::chrono::duration_cast<std::chrono::milliseconds>(deadline - Clock::now());
      if (remaining <= std::chrono::milliseconds(0)) {
        return v1::TIMEOUT;
      }
      if (node->ReadIndex(remaining).has_value()) {
        return v1::OK;
      }
      if (node->GetRole() != Role::kLeader) {
        leader = LeaderAddress();
        return v1::NOT_LEADER;
      }
      auto committed = node->EntryAt(node->CommitIndex());
      if (!committed.has_value() || committed->term != node->Term()) {
        uint64_t term = node->Term();
        if (init_term.load() != term && noop_term.exchange(term) != term) {
          node->Propose("");
        }
      }
      std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }
    return v1::UNAVAILABLE;
  }

  grpc::Status SlotAdmin(grpc::ServerContext* context, const v1::SlotAdminRequest* request,
                         v1::SlotAdminResponse* response) override {
    return Admin(context, "SlotAdmin", response, [&] { return SlotAdminBody(request, response); });
  }

  grpc::Status ScanSlot(grpc::ServerContext* context, const v1::ScanSlotRequest* request,
                        v1::ScanSlotResponse* response) override {
    return Admin(context, "ScanSlot", response, [&] { return ScanSlotBody(request, response); });
  }

  grpc::Status SlotChecksum(grpc::ServerContext* context, const v1::SlotChecksumRequest* request,
                            v1::SlotChecksumResponse* response) override {
    return Admin(context, "SlotChecksum", response,
                 [&] { return SlotChecksumBody(request, response); });
  }

  grpc::Status ImportBatch(grpc::ServerContext* context, const v1::ImportBatchRequest* request,
                           v1::ImportBatchResponse* response) override {
    return Admin(context, "ImportBatch", response,
                 [&] { return ImportBatchBody(request, response); });
  }

  grpc::Status SlotAdminBody(const v1::SlotAdminRequest* request, v1::SlotAdminResponse* response) {
    bool uses_peer = request->kind() == v1::SLOT_CMD_EXPORT_BEGIN ||
                     request->kind() == v1::SLOT_CMD_HANDOFF ||
                     request->kind() == v1::SLOT_CMD_IMPORT_BEGIN;
    if (request->kind() < v1::SLOT_CMD_EXPORT_BEGIN || request->kind() > v1::SLOT_CMD_PURGE ||
        request->slot() >= kSlots || request->ver() == 0 || request->ver() > kMaxAdminVer ||
        (uses_peer &&
         (request->peer() >= config.shard_count || request->peer() == config.shard_id)) ||
        (!uses_peer && request->peer() != 0)) {
      response->set_code(v1::INVALID_ARGUMENT);
      return grpc::Status::OK;
    }
    if (NotLeader(response)) {
      return grpc::Status::OK;
    }
    SlotCommand cmd;
    cmd.kind = static_cast<SlotCommand::Kind>(request->kind());
    cmd.slot = request->slot();
    cmd.peer = request->peer();
    cmd.ver = request->ver();
    std::string leader;
    SlotOutcome outcome;
    response->set_code(ProposeAndWait(kvstore::Encode(cmd), leader, outcome));
    response->set_leader_address(leader);
    if (response->code() == v1::OK) {
      response->set_applied(outcome.applied);
      FillSlot(response->mutable_slot_state(), outcome.info);
    }
    return grpc::Status::OK;
  }

  grpc::Status ScanSlotBody(const v1::ScanSlotRequest* request, v1::ScanSlotResponse* response) {
    if (request->slot() >= kSlots || request->cursor().size() > kMaxKeyBytes ||
        request->max_bytes() == 0 || request->max_bytes() > kMaxScanPageBytes) {
      response->set_code(v1::INVALID_ARGUMENT);
      return grpc::Status::OK;
    }
    if (NotLeader(response)) {
      return grpc::Status::OK;
    }
    std::string leader;
    v1::Code barrier = ReadBarrier(leader);
    response->set_code(barrier);
    response->set_leader_address(leader);
    if (barrier != v1::OK) {
      return grpc::Status::OK;
    }
    // The table and the store are read at the same applied state.
    std::lock_guard lock(mutex);
    SlotInfo info = table.Info(request->slot());
    FillSlot(response->mutable_slot_state(), info);
    if (info.state != SlotState::kExporting && info.state != SlotState::kHandedOff) {
      response->set_code(v1::BAD_SLOT_STATE);
      return grpc::Status::OK;
    }
    SlotPage page = store.ScanSlot(request->slot(), request->cursor(), request->max_bytes());
    // Stop before an entry that would make the page's ImportBatch encoding exceed
    // kMaxCommandBytes; the first entry always fits (key and value limits).
    std::size_t encoded = kImportHeaderBytes;
    bool done = page.done;
    std::string next_cursor = std::move(page.next_cursor);
    for (auto& [key, value] : page.entries) {
      std::size_t entry_bytes = kImportEntryOverhead + key.size() + value.size();
      if (response->entries_size() > 0 && encoded + entry_bytes > kMaxCommandBytes) {
        done = false;
        next_cursor = response->entries(response->entries_size() - 1).key();
        break;
      }
      encoded += entry_bytes;
      v1::KeyValue* entry = response->add_entries();
      entry->set_key(std::move(key));
      entry->set_value(std::move(value));
    }
    response->set_done(done);
    response->set_next_cursor(std::move(next_cursor));
    return grpc::Status::OK;
  }

  grpc::Status SlotChecksumBody(const v1::SlotChecksumRequest* request,
                                v1::SlotChecksumResponse* response) {
    if (request->slot() >= kSlots) {
      response->set_code(v1::INVALID_ARGUMENT);
      return grpc::Status::OK;
    }
    if (NotLeader(response)) {
      return grpc::Status::OK;
    }
    std::string leader;
    v1::Code barrier = ReadBarrier(leader);
    response->set_code(barrier);
    response->set_leader_address(leader);
    if (barrier != v1::OK) {
      return grpc::Status::OK;
    }
    // Like PURGE this walks one slot while holding the mutex, which keeps table and store in step.
    std::lock_guard lock(mutex);
    SlotInfo info = table.Info(request->slot());
    FillSlot(response->mutable_slot_state(), info);
    if (info.state != SlotState::kExporting && info.state != SlotState::kHandedOff &&
        info.state != SlotState::kImporting) {
      response->set_code(v1::BAD_SLOT_STATE);
      return grpc::Status::OK;
    }
    SlotDigest digest = store.SlotChecksum(request->slot());
    response->set_count(digest.count);
    response->set_crc(digest.crc);
    return grpc::Status::OK;
  }

  grpc::Status ImportBatchBody(const v1::ImportBatchRequest* request,
                               v1::ImportBatchResponse* response) {
    bool entries_ok = request->entries_size() > 0 &&
                      static_cast<std::size_t>(request->entries_size()) <= kMaxImportBatchEntries;
    for (const v1::KeyValue& entry : request->entries()) {
      entries_ok = entries_ok && ImportEntryOk(entry.key(), entry.value(), request->slot());
    }
    if (request->slot() >= kSlots || request->ver() == 0 || request->ver() > kMaxAdminVer ||
        !entries_ok || ImportDataBytes(request->entries()) > kMaxCommandBytes) {
      response->set_code(v1::INVALID_ARGUMENT);
      return grpc::Status::OK;
    }
    if (NotLeader(response)) {
      return grpc::Status::OK;
    }
    {
      // Not authoritative (apply decides), but keeps a stale or misdirected batch out of the log.
      std::lock_guard lock(mutex);
      SlotInfo info = table.Info(request->slot());
      if (info.state != SlotState::kImporting || info.ver + 1 != request->ver()) {
        FillSlot(response->mutable_slot_state(), info);
        response->set_code(v1::BAD_SLOT_STATE);
        return grpc::Status::OK;
      }
    }
    std::string leader;
    SlotOutcome outcome;
    response->set_code(ProposeAndWait(
        EncodeImportData(request->slot(), request->ver(), static_cast<uint64_t>(config.id),
                         next_seq++, request->entries()),
        leader, outcome));
    response->set_leader_address(leader);
    if (response->code() == v1::OK) {
      response->set_applied(outcome.applied);
      FillSlot(response->mutable_slot_state(), outcome.info);
    }
    return grpc::Status::OK;
  }

  void FillMetrics(v1::Metrics* out) {
    constexpr auto kRelaxed = std::memory_order_relaxed;
    out->set_puts_ok(counters.puts_ok.load(kRelaxed));
    out->set_gets_ok(counters.gets_ok.load(kRelaxed));
    out->set_deletes_ok(counters.deletes_ok.load(kRelaxed));
    out->set_client_unavailable(counters.unavailable.load(kRelaxed));
    out->set_client_timeouts(counters.timeouts.load(kRelaxed));
    out->set_client_not_leader(counters.not_leader.load(kRelaxed));
    out->set_client_invalid(counters.invalid.load(kRelaxed));
    out->set_client_wrong_shard(counters.wrong_shard.load(kRelaxed));
    out->set_client_migrating(counters.migrating.load(kRelaxed));
    out->set_admin_calls_ok(counters.admin_ok.load(kRelaxed));
    out->set_admin_calls_denied(counters.admin_denied.load(kRelaxed));
    RaftMetrics raft = node->Metrics();
    out->set_elections_started(raft.elections_started);
    out->set_elections_won(raft.elections_won);
    out->set_pre_votes_started(raft.pre_votes_started);
    out->set_snapshots_taken(raft.snapshots_taken);
    out->set_snapshots_failed(raft.snapshots_failed);
    out->set_snapshots_installed(raft.snapshots_installed);
    out->set_entries_applied(raft.entries_applied);
    uint64_t snapshot_index = node->SnapshotIndex();
    out->set_snapshot_index(snapshot_index);
    out->set_log_entries(node->LastLogIndex() - snapshot_index);
    {
      std::lock_guard lock(mutex);
      out->set_last_applied(last_applied);
    }
    out->set_store_keys(store.Size());
    out->set_store_bytes(store.ApproxBytes());
    auto [put_sum, put_count] = counters.put.Fill(out->mutable_put_latency_buckets());
    out->set_put_latency_sum_us(put_sum);
    out->set_put_latency_count(put_count);
    auto [get_sum, get_count] = counters.get.Fill(out->mutable_get_latency_buckets());
    out->set_get_latency_sum_us(get_sum);
    out->set_get_latency_count(get_count);
    auto [del_sum, del_count] = counters.del.Fill(out->mutable_delete_latency_buckets());
    out->set_delete_latency_sum_us(del_sum);
    out->set_delete_latency_count(del_count);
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
    FillMetrics(response->mutable_metrics());
    return grpc::Status::OK;
  }

  // Local read of this replica's table (no ReadIndex): a follower may lag the leader.
  grpc::Status GetSlotMap(grpc::ServerContext*, const v1::GetSlotMapRequest*,
                          v1::GetSlotMapResponse* response) override {
    std::lock_guard lock(mutex);
    response->set_code(v1::OK);
    response->set_shard_id(config.shard_id);
    response->set_initialized(table.Initialized());
    for (uint32_t slot = 0; slot < kSlots; ++slot) {
      SlotInfo info{SlotState::kOwned, config.shard_id, config.shard_id, 1};
      if (table.Initialized()) {
        info = table.Info(slot);
      } else if (seed_owner[slot] != config.shard_id) {
        info = SlotInfo{SlotState::kNotOwned, seed_owner[slot], seed_owner[slot], 1};
      }
      v1::SlotEntry* entry = response->add_slots();
      entry->set_state(static_cast<v1::SlotStateCode>(info.state));
      entry->set_owner(info.owner);
      entry->set_peer(info.peer);
      entry->set_ver(info.ver);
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
  // No TLS yet: plaintext listener, so the admin token travels in clear.
  builder.AddListeningPort(impl.config.listen_address, grpc::InsecureServerCredentials(),
                           &impl.port);
  grpc::ResourceQuota quota;
  quota.SetMaxThreads(
      64);  // client calls are capped at kMaxConcurrentClientRequests (32) and admin
            // calls at kMaxConcurrentAdminRequests (8), leaving >= 24 for Raft/Status
  builder.SetResourceQuota(quota);
  builder.AddChannelArgument(GRPC_ARG_MAX_CONNECTION_IDLE_MS, 5 * 60 * 1000);
  builder.AddChannelArgument(GRPC_ARG_MAX_CONCURRENT_STREAMS, 100);
  builder.RegisterService(static_cast<v1::RaftService::Service*>(&impl));
  builder.RegisterService(static_cast<v1::KvService::Service*>(&impl));
  builder.RegisterService(static_cast<v1::AdminService::Service*>(&impl));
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
  std::string encoded = Encode(cmd);
  {
    std::lock_guard lock(impl.mutex);
    impl.track_slot_entries = true;
  }
  auto index = impl.node->Propose(encoded);
  if (!index.has_value()) {
    return std::nullopt;
  }
  std::unique_lock lock(impl.mutex);
  impl.cv.wait_for(lock, impl.config.request_timeout,
                   [&] { return impl.stopped || impl.last_applied >= *index; });
  // Success only if the entry applied at that index is our own, not another leader's.
  auto applied = impl.slot_entries.find(*index);
  if (applied == impl.slot_entries.end() || applied->second != encoded) {
    return std::nullopt;
  }
  impl.slot_entries.erase(applied);
  return index;
}

const KvStore& KvServer::StoreForTest() const { return impl_->store; }

}  // namespace kvstore
