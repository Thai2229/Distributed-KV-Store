#include "kvstore/raft.h"

#include <cstring>
#include <future>
#include <string>
#include <utility>

namespace kvstore {

namespace {
constexpr std::size_t kRecordBytes = sizeof(uint64_t) + sizeof(int32_t);
}  // namespace

RaftNode::RaftNode(int id, std::vector<int> peers, Transport& transport,
                   std::filesystem::path state_path, RaftConfig config, ApplyFn /*apply*/)
    : id_(id),
      peers_(std::move(peers)),
      transport_(transport),
      config_(config),
      wal_(std::move(state_path)),
      rng_(static_cast<std::mt19937::result_type>(id)) {
  for (const std::string& record : wal_.Replay()) {
    if (record.size() == kRecordBytes) {
      int32_t voted_for = 0;
      std::memcpy(&current_term_, record.data(), sizeof(current_term_));
      std::memcpy(&voted_for, record.data() + sizeof(current_term_), sizeof(voted_for));
      voted_for_ = voted_for;
    }
  }
  ResetDeadline();
}

RaftNode::~RaftNode() { Stop(); }

void RaftNode::Start() {
  std::lock_guard lock(mutex_);
  if (ticker_.joinable()) {
    return;
  }
  stop_ = false;
  ResetDeadline();
  ticker_ = std::thread([this] { Run(); });
}

void RaftNode::Stop() {
  std::thread ticker;
  {
    std::lock_guard lock(mutex_);
    stop_ = true;
    ticker = std::move(ticker_);
  }
  cv_.notify_all();
  if (ticker.joinable()) {
    ticker.join();
  }
}

RequestVoteReply RaftNode::HandleRequestVote(const RequestVoteArgs& args) {
  std::lock_guard lock(mutex_);
  if (args.term < current_term_) {
    return {current_term_, false};
  }
  if (args.term > current_term_) {
    SetTermAndVote(args.term, -1);
    role_ = Role::kFollower;
    leader_id_ = -1;
    ResetDeadline();
  }
  // The log is empty until the replication PR, so every candidate is at least as up to date.
  uint64_t last_log_term = 0;
  uint64_t last_log_index = 0;
  bool up_to_date = args.last_log_term > last_log_term ||
                    (args.last_log_term == last_log_term && args.last_log_index >= last_log_index);
  if (up_to_date && (voted_for_ == -1 || voted_for_ == args.candidate_id)) {
    SetTermAndVote(current_term_, args.candidate_id);
    ResetDeadline();
    return {current_term_, true};
  }
  return {current_term_, false};
}

AppendEntriesReply RaftNode::HandleAppendEntries(const AppendEntriesArgs& args) {
  std::lock_guard lock(mutex_);
  if (args.term < current_term_) {
    return {current_term_, false};
  }
  if (args.term > current_term_) {
    SetTermAndVote(args.term, -1);
  }
  role_ = Role::kFollower;
  leader_id_ = args.leader_id;
  ResetDeadline();
  return {current_term_, true};
}

Role RaftNode::GetRole() const {
  std::lock_guard lock(mutex_);
  return role_;
}

uint64_t RaftNode::Term() const {
  std::lock_guard lock(mutex_);
  return current_term_;
}

std::optional<int> RaftNode::LeaderId() const {
  std::lock_guard lock(mutex_);
  if (role_ == Role::kLeader) {
    return id_;
  }
  if (leader_id_ == -1) {
    return std::nullopt;
  }
  return leader_id_;
}

// NOLINTNEXTLINE(bugprone-easily-swappable-parameters): (term, id) are distinct
void RaftNode::SetTermAndVote(uint64_t term, int voted_for) {
  int32_t vote = voted_for;
  std::string record(kRecordBytes, '\0');
  std::memcpy(record.data(), &term, sizeof(term));
  std::memcpy(record.data() + sizeof(term), &vote, sizeof(vote));
  wal_.Append(record);
  current_term_ = term;
  voted_for_ = voted_for;
}

void RaftNode::ResetDeadline() {
  std::uniform_int_distribution<int64_t> dist(config_.election_timeout_min.count(),
                                              config_.election_timeout_max.count());
  deadline_ = std::chrono::steady_clock::now() + std::chrono::milliseconds(dist(rng_));
}

// A Wal failure throws out of this thread and terminates the process by design (fail-stop).
void RaftNode::Run() {
  std::unique_lock lock(mutex_);
  auto next_beat = std::chrono::steady_clock::now();
  while (!stop_) {
    auto wake = deadline_;
    if (role_ == Role::kLeader) {
      wake = next_beat;
    }
    if (std::chrono::steady_clock::now() < wake) {
      cv_.wait_until(lock, wake, [this] { return stop_; });
      continue;
    }
    if (role_ == Role::kLeader) {
      Heartbeat(lock);
      next_beat = std::chrono::steady_clock::now() + config_.heartbeat_interval;
    } else {
      Elect(lock);
      next_beat = std::chrono::steady_clock::now();
    }
  }
}

void RaftNode::Elect(std::unique_lock<std::mutex>& lock) {
  uint64_t term = current_term_ + 1;
  SetTermAndVote(term, id_);
  role_ = Role::kCandidate;
  leader_id_ = -1;
  ResetDeadline();
  RequestVoteArgs args{term, id_, 0, 0};

  lock.unlock();
  std::vector<std::future<std::optional<RequestVoteReply>>> futures;
  futures.reserve(peers_.size());
  for (int peer : peers_) {
    futures.push_back(std::async(
        std::launch::async, [this, peer, &args] { return transport_.RequestVote(peer, args); }));
  }
  std::vector<std::optional<RequestVoteReply>> replies;
  replies.reserve(peers_.size());
  for (auto& future : futures) {
    replies.push_back(future.get());
  }
  lock.lock();

  if (stop_ || current_term_ != term || role_ != Role::kCandidate) {
    return;
  }
  std::size_t votes = 1;
  for (const auto& reply : replies) {
    if (reply.has_value() && reply->term > current_term_) {
      SetTermAndVote(reply->term, -1);
      role_ = Role::kFollower;
      ResetDeadline();
      return;
    }
    if (reply.has_value() && reply->granted && reply->term == term) {
      ++votes;
    }
  }
  if (votes * 2 > peers_.size() + 1) {
    role_ = Role::kLeader;
    leader_id_ = id_;
  }
}

void RaftNode::Heartbeat(std::unique_lock<std::mutex>& lock) {
  uint64_t term = current_term_;
  AppendEntriesArgs args{term, id_};

  lock.unlock();
  std::vector<std::future<std::optional<AppendEntriesReply>>> futures;
  futures.reserve(peers_.size());
  for (int peer : peers_) {
    futures.push_back(std::async(
        std::launch::async, [this, peer, &args] { return transport_.AppendEntries(peer, args); }));
  }
  std::vector<std::optional<AppendEntriesReply>> replies;
  replies.reserve(peers_.size());
  for (auto& future : futures) {
    replies.push_back(future.get());
  }
  lock.lock();

  if (stop_ || current_term_ != term || role_ != Role::kLeader) {
    return;
  }
  for (const auto& reply : replies) {
    if (reply.has_value() && reply->term > current_term_) {
      SetTermAndVote(reply->term, -1);
      role_ = Role::kFollower;
      leader_id_ = -1;
      ResetDeadline();
      return;
    }
  }
}

}  // namespace kvstore
