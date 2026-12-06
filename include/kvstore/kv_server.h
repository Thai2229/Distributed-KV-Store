#pragma once

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <filesystem>
#include <functional>
#include <map>
#include <memory>
#include <optional>
#include <string>

#include "kvstore/kv_store.h"
#include "kvstore/raft.h"
#include "kvstore/slot_table.h"

namespace kvstore {

inline constexpr std::size_t kMaxKeyBytes = 1024;
inline constexpr std::size_t kMaxValueBytes = std::size_t{1024} * 1024;
inline constexpr std::size_t kMaxAppendEntries = 1024;  // entries per AppendEntries
inline constexpr std::size_t kMaxCommandBytes = kMaxValueBytes + kMaxKeyBytes + 64;
constexpr std::size_t kMaxConcurrentClientRequests = 32;  // Put/Delete/Get in flight
constexpr std::size_t kMaxConcurrentAdminRequests = 8;    // AdminService calls in flight
inline constexpr std::size_t kMaxScanPageBytes = std::size_t{256} * 1024;
inline constexpr std::size_t kMaxImportBatchEntries = 1024;

// How a shard seeds its slot table (SLOT_INIT) the first time it has a leader. kEven: slot s
// belongs to shard ShardOfSlot(s, shard_count) (the static ShardMap assignment). kNone: this shard
// owns no slot (a new, empty shard that slots are moved to); the other shards are recorded with the
// even assignment as owner hint. kNone needs shard_count > 1.
enum class InitialSlots : uint8_t { kEven, kNone };

struct ServerConfig {
  int id;
  std::string listen_address;
  std::map<int, std::string> peers;  // other nodes only: id -> host:port
  std::filesystem::path data_dir;
  RaftConfig raft = {};
  uint32_t shard_id = 0;     // this node's cluster owns the slots of this shard
  uint32_t shard_count = 1;  // 1..64; 1 means unsharded
  InitialSlots initial_slots = InitialSlots::kEven;
  // Token for AdminService (gRPC metadata x-admin-token). Empty: every admin RPC is refused.
  std::string admin_token = {};
  std::chrono::milliseconds rpc_deadline{300};
  std::chrono::milliseconds request_timeout{3000};
  // Test seam: called on the snapshot thread, inside the serializer, just before it serializes.
  std::function<void()> snapshot_test_gate = {};
  // Test seam: called by Put/Delete after the slot check and before the entry is proposed.
  std::function<void()> submit_test_gate = {};
  // Test seam: called by every admin RPC after authentication and admission, before it runs.
  std::function<void()> admin_test_gate = {};
};

// One gRPC server hosting RaftService and KvService on top of a RaftNode and an in-memory KvStore
// fed by Raft's ApplyFn.
//  - TIMEOUT is indeterminate: the command may still commit and apply later. A retried Put is
//    idempotent; a retried Delete is not exactly-once (its `existed` may differ).
//  - Put proposes through Raft and answers OK only once the entry is applied locally AND is still
//    the entry at that index (unique request id inside the command); otherwise UNAVAILABLE.
//  - Get uses ReadIndex then reads the local store. If ReadIndex is not ready and this node is the
//    leader, it proposes a no-op (empty command, ignored by the state machine) and retries until
//    request_timeout.
//  - A follower answers NOT_LEADER with the leader's address when known.
//  - Known limitations of this step: without TLS/peer authentication a peer can force any term
//    (e.g. UINT64_MAX bricks the cluster until its raft_state is deleted); appends cost one fsync
//    per entry under the Raft lock.
//  - Anyone who claims a peer id can replace the whole state machine and the commit index with an
//    InstallSnapshot (no authentication).
//  - Snapshot memory: a leader in a snapshot holds the store plus one copy until serialization
//    ends, and then the serialized string. The peak is about 2x the store plus the string. Steady
//    RSS returns after the copy is released. A follower needs about 3x during an install
//    (incoming buffer, restored copy, copy of the old state).
//  - Compaction still pauses the applier while the store is copied: about a second at the 256 MiB
//    cap (measured 0.35 to 1.3 s). Serializing and writing the file run on a snapshot thread.
//    Stop() waits for an in-flight serializer (about 3.5 s at 200 MiB).
//  - A store over 256 MiB or 4M entries never compacts and the log grows (a line on stderr says
//  so).
//  - Log compaction is configurable (RaftConfig::snapshot_threshold, 0 = off). A Put covered by an
//    installed snapshot is never answered OK: it times out (TIMEOUT) or fails with UNAVAILABLE.
//  - Put/Get/Delete beyond kMaxConcurrentClientRequests in flight fail fast with UNAVAILABLE.
//  - Invalid input (key empty or > kMaxKeyBytes, value > kMaxValueBytes) is INVALID_ARGUMENT
//    before touching Raft.
//  - Sharding: each shard keeps a replicated slot table (slot_table.h) in its state machine. Its
//    SlotCommand entries are applied in log order next to the key-value entries. The leader
//    proposes SLOT_INIT (seeded by shard_id, shard_count, initial_slots) the first time it sees an
//    uninitialized table; the default kEven assignment equals the static ShardMap, so existing
//    clients keep working. A Put/Delete entry applies only if its slot is owned (Serves(write)) at
//    its log position, otherwise every replica skips it and the waiting client gets WRONG_SHARD
//    (with owner_shard/owner_ver) or MIGRATING, never OK. A Get checks the table after ReadIndex:
//    OWNED and EXPORTING slots are served, HANDED_OFF/NOT_OWNED give WRONG_SHARD, IMPORTING gives
//    MIGRATING. Followers answer WRONG_SHARD/MIGRATING from their local table before Raft (not
//    authoritative). Until SLOT_INIT is applied (also after restoring a legacy snapshot) ownership
//    is decided by the seed assignment at ver 1. Every member of one Raft group must use the same
//    shard_id and initial_slots (not detected); restoring a snapshot written by another shard_id
//    refuses to start. Raft entries from peers are trusted. GetSlotMap reads one replica's table
//    without ReadIndex. Nothing but log entries changes the table (SlotCommand, applied in order).
//  - Admin (AdminService, same port): SlotAdmin proposes one SlotCommand and answers once this node
//    applied it (leader only, NOT_LEADER otherwise); ScanSlot and SlotChecksum are leader reads
//    after ReadIndex, allowed while the slot is EXPORTING or HANDED_OFF (checksum also while
//    IMPORTING); ImportBatch proposes an IMPORT_DATA entry (slot, ver, key/value pairs, at most
//    1024 pairs and kMaxCommandBytes) that applies only while the slot is IMPORTING at that ver,
//    and is otherwise ignored on every replica. An applied IMPORT_ABORT deletes the slot's keys.
//    Every call needs the token from ServerConfig::admin_token in gRPC metadata `x-admin-token`;
//    with no token configured all are refused (PERMISSION_DENIED). The listener has no TLS, so the
//    token and the data pages travel in clear: use a trusted network. At most
//    kMaxConcurrentAdminRequests admin calls run at once (UNAVAILABLE beyond). One shard cannot see
//    another's table: only the coordinator can make sure IMPORT_COMMIT follows the source's
//    HANDOFF.
class KvServer {
 public:
  explicit KvServer(ServerConfig config);
  ~KvServer();
  KvServer(const KvServer&) = delete;
  KvServer& operator=(const KvServer&) = delete;

  // listen_address may use port 0; Port() then returns the bound port.
  void Start();
  void Stop();  // graceful
  int Port() const;
  RaftNode& Raft();

  // TEST ONLY. Proposes a SlotCommand through Raft (leader only) and waits until this node has
  // applied it. Returns its log index, or nullopt if this node is not the leader or the wait timed
  // out. The result of applying (applied or ignored) is not reported: read the table back.
  std::optional<uint64_t> ProposeSlotCommandForTest(const SlotCommand& cmd);
  // TEST ONLY. The local state machine's key-value store, for comparing replicas.
  const KvStore& StoreForTest() const;

 private:
  struct Impl;
  std::unique_ptr<Impl> impl_;
};

}  // namespace kvstore
