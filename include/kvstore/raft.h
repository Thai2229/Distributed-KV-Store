#pragma once

#include <chrono>
#include <cstdint>
#include <filesystem>
#include <optional>
#include <vector>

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

// nullopt means the peer is unreachable.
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

enum class Role { kFollower, kCandidate, kLeader };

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

  void Start();
  void Stop();

  RequestVoteReply HandleRequestVote(const RequestVoteArgs& args);
  AppendEntriesReply HandleAppendEntries(const AppendEntriesArgs& args);

  Role GetRole() const;
  uint64_t Term() const;
  std::optional<int> LeaderId() const;
};

}  // namespace kvstore
