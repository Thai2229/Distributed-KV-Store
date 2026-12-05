#pragma once

#include <chrono>
#include <cstddef>
#include <filesystem>
#include <functional>
#include <map>
#include <memory>
#include <string>

#include "kvstore/raft.h"

namespace kvstore {

inline constexpr std::size_t kMaxKeyBytes = 1024;
inline constexpr std::size_t kMaxValueBytes = std::size_t{1024} * 1024;
inline constexpr std::size_t kMaxAppendEntries = 1024;  // entries per AppendEntries
inline constexpr std::size_t kMaxCommandBytes = kMaxValueBytes + kMaxKeyBytes + 64;
constexpr std::size_t kMaxConcurrentClientRequests = 32;  // Put/Delete/Get in flight

struct ServerConfig {
  int id;
  std::string listen_address;
  std::map<int, std::string> peers;  // other nodes only: id -> host:port
  std::filesystem::path data_dir;
  RaftConfig raft = {};
  std::chrono::milliseconds rpc_deadline{300};
  std::chrono::milliseconds request_timeout{3000};
  // Test seam: called on the snapshot thread, inside the serializer, just before it serializes.
  std::function<void()> snapshot_test_gate = {};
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
//  - Snapshot memory: a leader holds the store plus one in-memory copy while a snapshot is in
//    flight, and the serialized bytes while it writes; a follower needs about 3x during an install
//    (incoming buffer, restored copy, copy of the old state).
//  - Compaction pauses applies only for the in-memory copy (O(store), roughly hundreds of ms at
//    hundreds of MiB); serializing and writing the file run on a snapshot thread.
//  - A store over 256 MiB or 4M entries never compacts and the log grows (a line on stderr says
//  so).
//  - Log compaction is configurable (RaftConfig::snapshot_threshold, 0 = off). A Put covered by an
//    installed snapshot is never answered OK: it times out (TIMEOUT) or fails with UNAVAILABLE.
//  - Put/Get/Delete beyond kMaxConcurrentClientRequests in flight fail fast with UNAVAILABLE.
//  - Invalid input (key empty or > kMaxKeyBytes, value > kMaxValueBytes) is INVALID_ARGUMENT
//    before touching Raft.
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

 private:
  struct Impl;
  std::unique_ptr<Impl> impl_;
};

}  // namespace kvstore
