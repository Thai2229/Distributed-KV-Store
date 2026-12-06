#pragma once

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <exception>
#include <filesystem>
#include <functional>
#include <mutex>
#include <optional>
#include <random>
#include <string>
#include <string_view>
#include <thread>
#include <vector>

#include "kvstore/wal.h"

namespace kvstore {

// Bytes of entry commands per AppendEntries batch; a batch always carries at least one entry.
constexpr std::size_t kMaxBatchBytes = std::size_t{1024} * 1024;

struct RequestVoteArgs {
  uint64_t term;
  int candidate_id;
  uint64_t last_log_index;
  uint64_t last_log_term;
  bool pre_vote{false};
};

struct RequestVoteReply {
  uint64_t term;
  bool granted;
};

struct LogEntry {
  uint64_t term;
  std::string command;
};

// Heartbeat when entries is empty.
struct AppendEntriesArgs {
  uint64_t term;
  int leader_id;
  uint64_t prev_log_index = 0;
  uint64_t prev_log_term = 0;
  std::vector<LogEntry> entries = {};
  uint64_t leader_commit = 0;
};

// conflict_index: on failure, where the leader should retry from; on success, the follower's last
// log index after the append.
struct AppendEntriesReply {
  uint64_t term;
  bool success;
  uint64_t conflict_index = 0;
};

struct InstallSnapshotArgs {
  uint64_t term;
  int leader_id;
  uint64_t last_included_index;
  uint64_t last_included_term;
  uint64_t offset;
  std::string data;
  bool done;
  uint64_t total_size = 0;  // size of the whole snapshot; the same on every chunk
  uint32_t data_crc = 0;    // Crc32 of the whole snapshot; the same on every chunk
};

struct InstallSnapshotReply {
  uint64_t term;
  bool success;
};

// Called in order, exactly once per committed index, from an applier thread and never while the
// node mutex is held. After a restart, applying starts again from index 1.
// Runs on the applier thread: must not throw or call Stop() on the same node.
using ApplyFn = std::function<void(uint64_t index, const std::string& command)>;

// nullopt means the peer is unreachable. Each call MUST be bounded by a deadline: a hung peer
// otherwise stalls heartbeats and Stop(). InstallSnapshot runs on a sender thread and must not
// throw: report any failure as nullopt.
class Transport {
 public:
  virtual ~Transport() = default;
  virtual std::optional<RequestVoteReply> RequestVote(int peer, const RequestVoteArgs& args) = 0;
  virtual std::optional<AppendEntriesReply> AppendEntries(int peer,
                                                          const AppendEntriesArgs& args) = 0;
  virtual std::optional<InstallSnapshotReply> InstallSnapshot(int /*peer*/,
                                                              const InstallSnapshotArgs& /*args*/) {
    return std::nullopt;
  }
};

struct RaftConfig {
  std::chrono::milliseconds election_timeout_min{150};
  std::chrono::milliseconds election_timeout_max{300};
  std::chrono::milliseconds heartbeat_interval{50};
  uint64_t snapshot_threshold = 0;  // compact after this many applied entries; 0 disables
  std::size_t snapshot_chunk_bytes = kMaxBatchBytes;  // InstallSnapshot chunk size
};

struct SnapshotHooks {
  std::function<std::string()> take;
  // Replaces the whole state machine. Runs on the applier thread (also at boot). If it throws a
  // std::exception it MUST leave the state machine unchanged: an installing node then replies
  // false and carries on as before (at boot the exception propagates out of the constructor).
  std::function<void(std::string_view)> restore;
  // Optional. Size of the state machine in bytes; raises the entries between snapshots to at least
  // approx_bytes() / 4096 so a big state is not serialized again and again.
  std::function<uint64_t()> approx_bytes;
  // Optional. Called on the applier thread after an installed snapshot is durable and applied,
  // with its last included index.
  std::function<void(uint64_t)> installed;
  // Optional, replaces take for compaction. Runs on the applier thread at last_applied and returns
  // a serializer owning a point-in-time copy of the state machine; the serializer runs later on a
  // snapshot thread (it may throw std::exception: the attempt is skipped like a throwing take).
  // The applier only pays for the copy. Not used for InstallSnapshot, which still needs take.
  std::function<std::function<std::string()>()> capture;
};

// Monotonic counters since the node was constructed.
struct RaftMetrics {
  uint64_t elections_started = 0;
  uint64_t elections_won = 0;
  uint64_t pre_votes_started = 0;
  uint64_t snapshots_taken = 0;
  uint64_t snapshots_failed = 0;
  uint64_t snapshots_installed = 0;
  uint64_t entries_applied = 0;
};

enum class Role : std::uint8_t { kFollower, kCandidate, kLeader };

// Leader election and log replication. current_term and voted_for are persisted through Wal at
// state_path (last record wins on replay) before any reply that depends on them. The internal mutex
// is never held while calling the Transport.
class RaftNode {
 public:
  RaftNode(int id, std::vector<int> peers, Transport& transport,
           const std::filesystem::path& state_path, RaftConfig config = {}, ApplyFn apply = {},
           SnapshotHooks hooks = {});
  ~RaftNode();  // calls Stop()
  RaftNode(const RaftNode&) = delete;
  RaftNode& operator=(const RaftNode&) = delete;

  // Start and Stop must not be called concurrently with each other.
  void Start();
  void Stop();

  RequestVoteReply HandleRequestVote(const RequestVoteArgs& args);
  AppendEntriesReply HandleAppendEntries(const AppendEntriesArgs& args);
  InstallSnapshotReply HandleInstallSnapshot(const InstallSnapshotArgs& args);

  Role GetRole() const;
  uint64_t Term() const;
  std::optional<int> LeaderId() const;

  // Leader only: appends to the log (persisted before returning) and returns the entry's index.
  // A non-leader returns nullopt.
  std::optional<uint64_t> Propose(std::string command);
  // The log is 1-indexed. EntryAt returns nullopt outside (SnapshotIndex(), LastLogIndex()].
  uint64_t LastLogIndex() const;
  uint64_t CommitIndex() const;
  uint64_t SnapshotIndex() const;
  RaftMetrics Metrics() const;  // lock-free
  std::optional<LogEntry> EntryAt(uint64_t index) const;

  // Linearizable read barrier (Raft ReadIndex). Only a leader returns a value. It
  //  1. requires that the leader has already committed an entry from its CURRENT term, otherwise it
  //     returns nullopt (not ready: the caller retries or proposes a no-op command; no no-op entry
  //     is appended automatically),
  //  2. records read_index = commit_index,
  //  3. confirms it is still leader with a heartbeat round started AFTER this call and acknowledged
  //     by a majority in the same term,
  //  4. waits until the applier has applied at least read_index, then returns read_index.
  // Returns nullopt if not leader, leadership is lost or the term changes while waiting, a majority
  // is unreachable, or `timeout` expires. After a value is returned, a state machine that has
  // applied up to read_index (via ApplyFn) is a linearizable view.
  std::optional<uint64_t> ReadIndex(std::chrono::milliseconds timeout = std::chrono::seconds(1));

 private:
  void Run();
  bool PreVote(std::unique_lock<std::mutex>& lock);
  void Elect(std::unique_lock<std::mutex>& lock);
  void Heartbeat(std::unique_lock<std::mutex>& lock);
  void ApplyLoop();
  // Persist, then change the in-memory log. Caller holds mutex_. keep is an absolute index.
  void AppendEntry(LogEntry entry);
  void TruncateLog(uint64_t keep);
  uint64_t LastLogTerm() const;
  uint64_t LastIndex() const;  // unlocked LastLogIndex(); caller holds mutex_
  std::optional<uint64_t> TermAt(uint64_t index) const;
  std::vector<std::string> LogRecords() const;  // log WAL contents for the current log_
  // Applier thread only: snapshots at last_applied_, then drops the covered log prefix. Unlocks
  // mutex_ around the hooks and file write. With hooks_.capture it only captures and hands the
  // serializer to the snapshot thread.
  void TakeSnapshot(std::unique_lock<std::mutex>& lock);
  bool SnapshotDue() const;  // caller holds mutex_
  // Caller holds mutex_. Skip this attempt: the next one waits for another snapshot_threshold.
  void NoteSnapshotFailure(uint64_t index, const std::exception& e);
  // Caller holds mutex_. Drops the log prefix covered by the snapshot at index.
  void CompactLog(uint64_t index, uint64_t term);
  void SnapshotLoop();  // snapshot thread body
  struct SnapshotJob;
  void RunSnapshot(SnapshotJob& job);
  // Persists, then adopts. Caller holds mutex_.
  void SetTermAndVote(uint64_t term, int voted_for);
  void ResetDeadline();
  // Applier thread only: installs pending_install_ (restore, durable snapshot file, then log
  // rewrite). Unlocks mutex_ around the hooks and file write.
  void InstallPending(std::unique_lock<std::mutex>& lock);
  void ClearIncoming();  // frees the partial incoming snapshot; caller holds mutex_
  // Caller holds mutex_. Starts the peer's sender thread unless one runs or the backoff is active.
  void StartSnapshotSender(std::size_t peer, uint64_t term);
  void SendSnapshot(std::size_t peer, uint64_t term);  // sender thread body

  struct SnapshotJob {
    uint64_t index;
    uint64_t term;
    uint64_t generation;
    std::function<std::string()> serialize;
  };

  struct PendingInstall {
    uint64_t index;
    uint64_t term;
    std::string data;
  };

  struct Counters {
    std::atomic<uint64_t> elections_started{0};
    std::atomic<uint64_t> elections_won{0};
    std::atomic<uint64_t> pre_votes_started{0};
    std::atomic<uint64_t> snapshots_taken{0};
    std::atomic<uint64_t> snapshots_failed{0};
    std::atomic<uint64_t> snapshots_installed{0};
    std::atomic<uint64_t> entries_applied{0};
  };

  int id_;
  std::vector<int> peers_;
  Transport& transport_;
  RaftConfig config_;
  Wal wal_;
  Wal log_wal_;  // tagged entry/truncate records, next to state_path
  ApplyFn apply_;
  SnapshotHooks hooks_;
  std::filesystem::path snap_path_;
  mutable std::mutex mutex_;
  std::condition_variable cv_;
  std::condition_variable apply_cv_;
  std::condition_variable read_cv_;     // ReadIndex waiters
  std::condition_variable install_cv_;  // HandleInstallSnapshot waiting for the applier
  std::thread ticker_;
  std::thread applier_;
  std::thread snapshot_thread_;  // only started when hooks_.capture is set
  std::condition_variable snapshot_cv_;
  // Serializes writes of snap_path_ AND the state update that follows (snapshot thread versus
  // InstallPending). Lock order: snapshot_file_mutex_ before mutex_.
  std::mutex snapshot_file_mutex_;
  std::vector<std::thread> senders_;  // per peers_ position: InstallSnapshot transfers
  std::vector<bool> sending_;         // per peers_ position: a transfer is running
  std::vector<unsigned> snap_fails_;  // per peers_ position: consecutive failed transfers
  std::vector<std::chrono::steady_clock::time_point> snap_retry_;  // earliest next transfer
  Counters counters_;                                              // relaxed increments
  std::mt19937 rng_;
  std::chrono::steady_clock::time_point deadline_;
  std::optional<std::chrono::steady_clock::time_point> last_leader_contact_;
  Role role_ = Role::kFollower;
  uint64_t current_term_ = 0;
  int voted_for_ = -1;
  int leader_id_ = -1;
  std::vector<LogEntry> log_;    // log_[i] is index snapshot_index_ + i + 1
  uint64_t snapshot_index_ = 0;  // 0 = no snapshot
  uint64_t snapshot_term_ = 0;
  std::optional<std::chrono::steady_clock::time_point> last_snapshot_warn_;  // stderr rate limit
  uint64_t snapshot_attempt_ = 0;      // last_applied_ of the last failed TakeSnapshot; 0 = none
  int incoming_leader_ = -1;           // one partial snapshot from one leader in one term
  uint32_t incoming_crc_ = 0;          // Crc32 and total_size are fixed by the offset-0 chunk
  uint32_t incoming_running_crc_ = 0;  // Crc32 of incoming_buf_ so far
  bool incoming_active_ = false;
  uint64_t incoming_term_ = 0;
  uint64_t incoming_index_ = 0;
  uint64_t incoming_total_ = 0;
  uint64_t incoming_last_term_ = 0;
  std::string incoming_buf_;
  std::optional<PendingInstall> pending_install_;  // handed to the applier
  bool install_active_ = false;                    // pending or being installed
  std::optional<SnapshotJob> snapshot_job_;        // handed to the snapshot thread
  uint64_t install_generation_ = 0;                // bumped by every installed InstallSnapshot
  uint64_t commit_index_ = 0;
  uint64_t last_applied_ = 0;
  uint64_t round_ = 0;                 // heartbeat rounds started
  uint64_t confirmed_round_ = 0;       // last round acked by a majority in its term
  std::vector<uint64_t> next_index_;   // per peers_ position
  std::vector<uint64_t> match_index_;  // per peers_ position
  std::chrono::steady_clock::time_point next_beat_;
  std::chrono::steady_clock::time_point last_round_start_;
  bool kick_ = false;
  bool snapshot_busy_ = false;  // a background snapshot is queued or running
  bool stop_ = false;
};

}  // namespace kvstore
