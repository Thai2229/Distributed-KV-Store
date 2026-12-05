#pragma once

#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <filesystem>
#include <mutex>
#include <optional>
#include <random>
#include <thread>
#include <vector>

#include "kvstore/wal.h"

namespace kvstore {

struct RequestVoteArgs {
  uint64_t term;
  int candidate_id;
  uint64_t last_log_index;
  uint64_t last_log_term;
};

struct RequestVoteReply {
  uint64_t term;
  bool granted;
};

// Heartbeat only; the log replication PR adds entries.
struct AppendEntriesArgs {
  uint64_t term;
  int leader_id;
};

struct AppendEntriesReply {
  uint64_t term;
  bool success;
};

// nullopt means the peer is unreachable. Each call MUST be bounded by a deadline: a hung peer
// otherwise stalls heartbeats and Stop().
class Transport {
 public:
  virtual ~Transport() = default;
  virtual std::optional<RequestVoteReply> RequestVote(int peer, const RequestVoteArgs& args) = 0;
  virtual std::optional<AppendEntriesReply> AppendEntries(int peer,
                                                          const AppendEntriesArgs& args) = 0;
};

struct RaftConfig {
  std::chrono::milliseconds election_timeout_min{150};
  std::chrono::milliseconds election_timeout_max{300};
  std::chrono::milliseconds heartbeat_interval{50};
};

enum class Role : std::uint8_t { kFollower, kCandidate, kLeader };

// Leader election. current_term and voted_for are persisted through Wal at state_path (last record
// wins on replay) before any reply that depends on them. The internal mutex is never held while
// calling the Transport.
class RaftNode {
 public:
  RaftNode(int id, std::vector<int> peers, Transport& transport, std::filesystem::path state_path,
           RaftConfig config = {});
  ~RaftNode();  // calls Stop()
  RaftNode(const RaftNode&) = delete;
  RaftNode& operator=(const RaftNode&) = delete;

  // Start and Stop must not be called concurrently with each other.
  void Start();
  void Stop();

  RequestVoteReply HandleRequestVote(const RequestVoteArgs& args);
  AppendEntriesReply HandleAppendEntries(const AppendEntriesArgs& args);

  Role GetRole() const;
  uint64_t Term() const;
  std::optional<int> LeaderId() const;

 private:
  void Run();
  void Elect(std::unique_lock<std::mutex>& lock);
  void Heartbeat(std::unique_lock<std::mutex>& lock);
  // Persists, then adopts. Caller holds mutex_.
  void SetTermAndVote(uint64_t term, int voted_for);
  void ResetDeadline();

  int id_;
  std::vector<int> peers_;
  Transport& transport_;
  RaftConfig config_;
  Wal wal_;
  mutable std::mutex mutex_;
  std::condition_variable cv_;
  std::thread ticker_;
  std::mt19937 rng_;
  std::chrono::steady_clock::time_point deadline_;
  Role role_ = Role::kFollower;
  uint64_t current_term_ = 0;
  int voted_for_ = -1;
  int leader_id_ = -1;
  bool stop_ = false;
};

}  // namespace kvstore
