#pragma once

#include <array>
#include <cstdint>
#include <functional>
#include <map>
#include <optional>
#include <string>
#include <utility>
#include <vector>

#include "kvstore/resharder.h"
#include "kvstore/shard_map.h"
#include "kvstore/slot_table.h"

namespace fake {

namespace v1 = kvstore::v1;

enum class Fault : uint8_t {
  kNone,
  kLoseRequest,  // TIMEOUT, not applied
  kLoseReply,    // applied, then TIMEOUT
  kDown          // UNAVAILABLE, not applied
};

struct Call {
  uint32_t shard = 0;
  int node = 0;
  std::string kind;  // "IMPORT_BEGIN" ... "PURGE", "ScanSlot", "SlotChecksum", "ImportBatch", ...
  int nth = 0;       // 1-based count of calls of this kind so far (all shards)
};

// In-process model of N shards of 3 replicas each, with the server semantics of the admin RPCs
// (leader only, apply-time predecessor checks through the real SlotTable) and fault injection.
class FakeCluster : public kvstore::AdminClient {
 public:
  using Store = std::array<std::map<std::string, std::string>, 256>;
  struct Shard {
    explicit Shard(uint32_t id) : table(id) {}
    kvstore::SlotTable table;
    Store data;
    int leader = 0;
    std::optional<kvstore::SlotTable> stale;  // what the followers report when set
  };

  explicit FakeCluster(uint32_t shards) {
    for (uint32_t s = 0; s < shards; ++s) {
      shards_.emplace_back(s);
    }
    for (uint32_t s = 0; s < shards; ++s) {
      kvstore::SlotCommand init;
      init.kind = kvstore::SlotCommand::kInit;
      for (uint32_t slot = 0; slot < 256; ++slot) {
        init.init_owner.push_back(kvstore::ShardOfSlot(slot, shards));
      }
      shards_[s].table.Apply(init);
    }
  }

  std::string Addr(uint32_t shard, int node) const {
    return "10.0." + std::to_string(shard) + "." + std::to_string(node + 1) + ":9000";
  }
  std::string Spec() const {
    std::string spec;
    for (uint32_t s = 0; s < shards_.size(); ++s) {
      if (s > 0) {
        spec += ";";
      }
      spec += std::to_string(s) + "=" + Addr(s, 0) + "," + Addr(s, 1) + "," + Addr(s, 2);
    }
    return spec;
  }
  kvstore::ShardMap Map() const { return *kvstore::ShardMap::Parse(Spec()); }
  Shard& At(uint32_t shard) { return shards_.at(shard); }
  kvstore::SlotInfo Info(uint32_t shard, uint32_t slot) const {
    return shards_.at(shard).table.Info(slot);
  }

  // Fault injection and observation.
  std::function<Fault(const Call&)> fault;
  std::vector<std::string> log;  // "<shard> <KIND> slot=<s> peer=<p> ver=<v>" per received command
  int unknown_endpoint_calls = 0;
  int not_leader_replies = 0;
  // Hostile replies: applied to every OK reply of that kind.
  std::function<void(uint32_t shard, int node, v1::GetSlotMapResponse&)> tamper_map;
  std::function<void(v1::ScanSlotResponse&)> tamper_scan;
  std::function<void(v1::SlotChecksumResponse&)> tamper_checksum;
  std::string hint_override;  // NOT_LEADER hint to send instead of the leader's address

  // Direct (no RPC) data access for test setup and the invariant checker.
  void Seed(uint32_t shard, uint32_t slot, const std::string& key, const std::string& value) {
    shards_.at(shard).data.at(slot)[key] = value;
    acked_[key] = value;
  }
  void Direct(uint32_t shard, kvstore::SlotCommand::Kind kind, uint32_t slot, uint32_t peer,
              uint64_t ver) {
    kvstore::SlotCommand cmd;
    cmd.kind = kind;
    cmd.slot = slot;
    cmd.peer = peer;
    cmd.ver = ver;
    ApplyCommand(shards_.at(shard), cmd);
  }
  // A client write as the server would treat it: OK only if the slot is OWNED here.
  v1::Code ClientPut(uint32_t shard, const std::string& key, const std::string& value) {
    uint32_t slot = kvstore::SlotOf(key);
    Shard& s = shards_.at(shard);
    switch (s.table.Serves(slot, true)) {
      case kvstore::ServeResult::kServe:
        s.data.at(slot)[key] = value;
        acked_[key] = value;
        return v1::OK;
      case kvstore::ServeResult::kMigrating:
        return v1::MIGRATING;
      default:
        return v1::WRONG_SHARD;
    }
  }
  const std::map<std::string, std::string>& Acked() const { return acked_; }

  // Returns an empty string if the invariants hold: no slot is writable on two shards, and every
  // acknowledged write is stored on at least one shard.
  std::string CheckInvariants() const {
    for (uint32_t slot = 0; slot < 256; ++slot) {
      int writers = 0;
      for (const Shard& s : shards_) {
        if (s.table.Serves(slot, true) == kvstore::ServeResult::kServe) {
          ++writers;
        }
      }
      if (writers > 1) {
        return "slot " + std::to_string(slot) + " is writable on " + std::to_string(writers) +
               " shards";
      }
      int readers = 0;
      for (const Shard& s : shards_) {
        if (s.table.Serves(slot, false) == kvstore::ServeResult::kServe) {
          ++readers;
        }
      }
      if (readers > 1) {  // e.g. the target committed before the source's handoff
        return "slot " + std::to_string(slot) + " is readable on " + std::to_string(readers) +
               " shards";
      }
    }
    for (const auto& [key, value] : acked_) {
      bool found = false;
      for (const Shard& s : shards_) {
        auto it = s.data.at(kvstore::SlotOf(key)).find(key);
        if (it != s.data.at(kvstore::SlotOf(key)).end() && it->second == value) {
          found = true;
        }
      }
      if (!found) {
        return "acknowledged write " + key + " is lost";
      }
    }
    return "";
  }

  // AdminClient
  v1::SlotAdminResponse SlotAdmin(const std::string& endpoint,
                                  const v1::SlotAdminRequest& request) override {
    v1::SlotAdminResponse response;
    auto [shard, node] = Locate(endpoint);
    std::string name = v1::SlotCommandKind_Name(request.kind()).substr(9);
    Fault f = Enter(shard, node, name);
    log.push_back(std::to_string(shard) + " " + name + " slot=" + std::to_string(request.slot()) +
                  " peer=" + std::to_string(request.peer()) +
                  " ver=" + std::to_string(request.ver()));
    if (Refuse(f, shard, node, response)) {
      return response;
    }
    kvstore::SlotCommand cmd;
    cmd.kind = static_cast<kvstore::SlotCommand::Kind>(request.kind());
    cmd.slot = request.slot();
    cmd.peer = request.peer();
    cmd.ver = request.ver();
    bool applied = ApplyCommand(shards_.at(shard), cmd);
    response.set_code(v1::OK);
    response.set_applied(applied);
    *response.mutable_slot_state() = Entry(shards_.at(shard).table.Info(request.slot()));
    if (f == Fault::kLoseReply) {
      response.Clear();
      response.set_code(v1::TIMEOUT);
    }
    return response;
  }

  v1::ScanSlotResponse ScanSlot(const std::string& endpoint,
                                const v1::ScanSlotRequest& request) override {
    v1::ScanSlotResponse response;
    auto [shard, node] = Locate(endpoint);
    Fault f = Enter(shard, node, "ScanSlot");
    if (Refuse(f, shard, node, response)) {
      return response;
    }
    Shard& s = shards_.at(shard);
    kvstore::SlotInfo info = s.table.Info(request.slot());
    *response.mutable_slot_state() = Entry(info);
    if (info.state != kvstore::SlotState::kExporting &&
        info.state != kvstore::SlotState::kHandedOff) {
      response.set_code(v1::BAD_SLOT_STATE);
      return response;
    }
    response.set_code(v1::OK);
    uint64_t bytes = 0;
    response.set_done(true);
    for (const auto& [key, value] : s.data.at(request.slot())) {
      if (key <= request.cursor()) {
        continue;
      }
      if (bytes >= request.max_bytes()) {
        response.set_done(false);
        break;
      }
      v1::KeyValue* kv = response.add_entries();
      kv->set_key(key);
      kv->set_value(value);
      bytes += key.size() + value.size();
      response.set_next_cursor(key);
    }
    if (tamper_scan) {
      tamper_scan(response);
    }
    if (f == Fault::kLoseReply) {
      response.Clear();
      response.set_code(v1::TIMEOUT);
    }
    return response;
  }

  v1::SlotChecksumResponse SlotChecksum(const std::string& endpoint,
                                        const v1::SlotChecksumRequest& request) override {
    v1::SlotChecksumResponse response;
    auto [shard, node] = Locate(endpoint);
    Fault f = Enter(shard, node, "SlotChecksum");
    if (Refuse(f, shard, node, response)) {
      return response;
    }
    Shard& s = shards_.at(shard);
    kvstore::SlotInfo info = s.table.Info(request.slot());
    *response.mutable_slot_state() = Entry(info);
    if (info.state != kvstore::SlotState::kExporting &&
        info.state != kvstore::SlotState::kHandedOff &&
        info.state != kvstore::SlotState::kImporting) {
      response.set_code(v1::BAD_SLOT_STATE);
      return response;
    }
    uint32_t crc = 2166136261U;
    for (const auto& [key, value] : s.data.at(request.slot())) {
      for (char c : key + '\0' + value + '\1') {
        crc = (crc ^ static_cast<unsigned char>(c)) * 16777619U;
      }
    }
    response.set_code(v1::OK);
    response.set_count(s.data.at(request.slot()).size());
    response.set_crc(crc);
    if (tamper_checksum) {
      tamper_checksum(response);
    }
    if (f == Fault::kLoseReply) {
      response.Clear();
      response.set_code(v1::TIMEOUT);
    }
    return response;
  }

  v1::ImportBatchResponse ImportBatch(const std::string& endpoint,
                                      const v1::ImportBatchRequest& request) override {
    v1::ImportBatchResponse response;
    auto [shard, node] = Locate(endpoint);
    Fault f = Enter(shard, node, "ImportBatch");
    if (Refuse(f, shard, node, response)) {
      return response;
    }
    Shard& s = shards_.at(shard);
    kvstore::SlotInfo info = s.table.Info(request.slot());
    *response.mutable_slot_state() = Entry(info);
    if (info.state != kvstore::SlotState::kImporting || info.ver + 1 != request.ver()) {
      response.set_code(v1::BAD_SLOT_STATE);
      return response;
    }
    for (const v1::KeyValue& kv : request.entries()) {
      s.data.at(request.slot())[kv.key()] = kv.value();
    }
    response.set_code(v1::OK);
    response.set_applied(true);
    if (f == Fault::kLoseReply) {
      response.Clear();
      response.set_code(v1::TIMEOUT);
    }
    return response;
  }

  v1::GetSlotMapResponse GetSlotMap(const std::string& endpoint) override {
    v1::GetSlotMapResponse response;
    auto [shard, node] = Locate(endpoint);
    Fault f = Enter(shard, node, "GetSlotMap");
    if (f == Fault::kDown) {
      response.set_code(v1::UNAVAILABLE);
      return response;
    }
    if (f != Fault::kNone) {
      response.set_code(v1::TIMEOUT);
      return response;
    }
    Shard& s = shards_.at(shard);
    const kvstore::SlotTable* use = &s.table;
    if (node != s.leader && s.stale.has_value()) {
      use = &*s.stale;
    }
    response.set_code(v1::OK);
    response.set_initialized(true);
    response.set_shard_id(shard);
    for (uint32_t slot = 0; slot < 256; ++slot) {
      *response.add_slots() = Entry(use->Info(slot));
    }
    if (tamper_map) {
      tamper_map(shard, node, response);
    }
    return response;
  }

 private:
  static v1::SlotEntry Entry(const kvstore::SlotInfo& info) {
    v1::SlotEntry entry;
    entry.set_state(static_cast<v1::SlotStateCode>(info.state));
    entry.set_owner(info.owner);
    entry.set_peer(info.peer);
    entry.set_ver(info.ver);
    return entry;
  }

  // Also performs the data side effects of the state machine.
  static bool ApplyCommand(Shard& s, const kvstore::SlotCommand& cmd) {
    bool applied = s.table.Apply(cmd) == kvstore::ApplyResult::kApplied;
    if (applied && (cmd.kind == kvstore::SlotCommand::kPurge ||
                    cmd.kind == kvstore::SlotCommand::kImportAbort)) {
      s.data.at(cmd.slot).clear();
    }
    return applied;
  }

  std::pair<uint32_t, int> Locate(const std::string& endpoint) {
    for (uint32_t s = 0; s < shards_.size(); ++s) {
      for (int n = 0; n < 3; ++n) {
        if (Addr(s, n) == endpoint) {
          return {s, n};
        }
      }
    }
    ++unknown_endpoint_calls;
    return {0, -1};
  }

  Fault Enter(uint32_t shard, int node, const std::string& kind) {
    Call call{shard, node, kind, ++counts_[kind]};
    if (node < 0) {
      return Fault::kDown;
    }
    if (fault) {
      return fault(call);
    }
    return Fault::kNone;
  }

  // True (and fills the failure code) if the request does not reach a leader that applies it.
  template <class Resp>
  bool Refuse(Fault f, uint32_t shard, int node, Resp& response) {
    if (f == Fault::kDown || node < 0) {
      response.set_code(v1::UNAVAILABLE);
      return true;
    }
    if (f == Fault::kLoseRequest) {
      response.set_code(v1::TIMEOUT);
      return true;
    }
    if (node != shards_.at(shard).leader) {
      ++not_leader_replies;
      response.set_code(v1::NOT_LEADER);
      response.set_leader_address(hint_override);
      if (hint_override.empty()) {
        response.set_leader_address(Addr(shard, shards_.at(shard).leader));
      }
      return true;
    }
    return false;
  }

  std::vector<Shard> shards_;
  std::map<std::string, int> counts_;
  std::map<std::string, std::string> acked_;
};

}  // namespace fake
