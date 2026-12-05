#include "kvstore/raft.h"

#include <algorithm>
#include <cstdint>
#include <cstring>
#include <future>
#include <string>
#include <utility>

namespace kvstore {

namespace {
constexpr std::size_t kRecordBytes = sizeof(uint64_t) + sizeof(int32_t);
constexpr char kEntryTag = 'A';     // [tag][u64 term][command]
constexpr char kTruncateTag = 'T';  // [tag][u64 entries to keep]
constexpr std::size_t kMaxBatch = 64;
}  // namespace

RaftNode::RaftNode(int id, std::vector<int> peers, Transport& transport,
                   const std::filesystem::path& state_path, RaftConfig config, ApplyFn apply,
                   SnapshotHooks /*hooks*/)
    : id_(id),
      peers_(std::move(peers)),
      transport_(transport),
      config_(config),
      wal_(state_path),
      log_wal_(state_path.string() + ".log"),
      apply_(std::move(apply)),
      rng_(static_cast<std::mt19937::result_type>(id)) {
  for (const std::string& record : wal_.Replay()) {
    if (record.size() == kRecordBytes) {
      int32_t voted_for = 0;
      std::memcpy(&current_term_, record.data(), sizeof(current_term_));
      std::memcpy(&voted_for, record.data() + sizeof(current_term_), sizeof(voted_for));
      voted_for_ = voted_for;
    }
  }
  for (const std::string& record : log_wal_.Replay()) {
    uint64_t value = 0;
    if (record.size() >= 1 + sizeof(value)) {
      std::memcpy(&value, record.data() + 1, sizeof(value));
      if (record[0] == kEntryTag) {
        log_.push_back({value, record.substr(1 + sizeof(value))});
      } else if (record[0] == kTruncateTag && value <= log_.size()) {
        log_.resize(value);
      }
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
  applier_ = std::thread([this] { ApplyLoop(); });
}

void RaftNode::Stop() {
  std::thread ticker;
  std::thread applier;
  {
    std::lock_guard lock(mutex_);
    stop_ = true;
    ticker = std::move(ticker_);
    applier = std::move(applier_);
  }
  cv_.notify_all();
  apply_cv_.notify_all();
  read_cv_.notify_all();
  if (ticker.joinable()) {
    ticker.join();
  }
  if (applier.joinable()) {
    applier.join();
  }
}

RequestVoteReply RaftNode::HandleRequestVote(const RequestVoteArgs& args) {
  std::lock_guard lock(mutex_);
  uint64_t last_log_term = LastLogTerm();
  uint64_t last_log_index = log_.size();
  bool up_to_date = args.last_log_term > last_log_term ||
                    (args.last_log_term == last_log_term && args.last_log_index >= last_log_index);
  if (args.pre_vote) {  // answers only; changes no state (thesis 9.6)
    bool leader_recent =
        last_leader_contact_.has_value() &&
        std::chrono::steady_clock::now() - *last_leader_contact_ < config_.election_timeout_min;
    return {current_term_,
            role_ != Role::kLeader && args.term > current_term_ && up_to_date && !leader_recent};
  }
  if (args.term < current_term_) {
    return {current_term_, false};
  }
  if (args.term > current_term_) {
    SetTermAndVote(args.term, -1);
    role_ = Role::kFollower;
    leader_id_ = -1;
    ResetDeadline();
    read_cv_.notify_all();
  }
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
  // Checks that need no log: reject forged messages before persisting or mutating anything.
  uint64_t previous_term = 0;
  if (args.prev_log_index > 0) {
    previous_term = args.prev_log_term;
  }
  for (const auto& entry : args.entries) {
    if (entry.term == 0 || entry.term > args.term || entry.term < previous_term) {
      return {current_term_, false};
    }
    previous_term = entry.term;
  }
  if (args.term > current_term_) {
    SetTermAndVote(args.term, -1);
  }
  role_ = Role::kFollower;
  leader_id_ = args.leader_id;
  last_leader_contact_ = std::chrono::steady_clock::now();
  ResetDeadline();
  read_cv_.notify_all();
  if (args.prev_log_index > log_.size()) {
    return {current_term_, false, log_.size() + 1};
  }
  if (args.prev_log_index > 0 && log_[args.prev_log_index - 1].term != args.prev_log_term) {
    uint64_t hint = args.prev_log_index;
    uint64_t conflict_term = log_[hint - 1].term;
    while (hint > 1 && log_[hint - 2].term == conflict_term) {
      --hint;
    }
    return {current_term_, false, hint};
  }
  // prev_log_index <= log_.size() here, so the index arithmetic cannot wrap.
  for (std::size_t i = 0; i < args.entries.size(); ++i) {
    uint64_t index = args.prev_log_index + 1 + i;
    // A conflict at or below commit_index_ is rejected; identical duplicates are fine.
    if (index <= commit_index_ &&
        (index > log_.size() || log_[index - 1].term != args.entries[i].term)) {
      return {current_term_, false};
    }
  }
  for (std::size_t i = 0; i < args.entries.size(); ++i) {
    uint64_t index = args.prev_log_index + 1 + i;
    if (index <= log_.size() && log_[index - 1].term == args.entries[i].term) {
      continue;
    }
    if (index <= log_.size()) {
      TruncateLog(index - 1);
    }
    AppendEntry(args.entries[i]);
  }
  uint64_t last_new = args.prev_log_index + args.entries.size();
  if (std::min(args.leader_commit, last_new) > commit_index_) {
    commit_index_ = std::min(args.leader_commit, last_new);
    apply_cv_.notify_one();
  }
  return {current_term_, true, log_.size()};
}

std::optional<uint64_t> RaftNode::Propose(std::string command) {
  std::lock_guard lock(mutex_);
  if (role_ != Role::kLeader) {
    return std::nullopt;
  }
  AppendEntry({current_term_, std::move(command)});
  next_beat_ = std::chrono::steady_clock::now();
  kick_ = true;
  cv_.notify_one();
  return log_.size();
}

std::optional<uint64_t> RaftNode::ReadIndex(std::chrono::milliseconds timeout) {
  auto deadline = std::chrono::steady_clock::now() + timeout;
  std::unique_lock lock(mutex_);
  if (stop_ || role_ != Role::kLeader || commit_index_ < 1 || commit_index_ > log_.size() ||
      log_[commit_index_ - 1].term != current_term_) {
    return std::nullopt;
  }
  uint64_t term = current_term_;
  uint64_t read_index = commit_index_;
  uint64_t want = round_ + 1;  // only a round started after this call confirms leadership
  // Min gap between round starts: concurrent readers share a round instead of spinning back-to-back
  // rounds (one thread per peer each); a read waits at most ~gap extra.
  auto gap = std::max(config_.heartbeat_interval / 10, std::chrono::milliseconds(1));
  next_beat_ = std::max(std::chrono::steady_clock::now(), last_round_start_ + gap);
  kick_ = true;
  cv_.notify_one();
  auto lost = [&] { return stop_ || role_ != Role::kLeader || current_term_ != term; };
  bool done = read_cv_.wait_until(lock, deadline, [&] {
    return lost() || (confirmed_round_ >= want && last_applied_ >= read_index);
  });
  if (!done || lost()) {
    return std::nullopt;
  }
  return read_index;
}

uint64_t RaftNode::LastLogIndex() const {
  std::lock_guard lock(mutex_);
  return log_.size();
}

uint64_t RaftNode::SnapshotIndex() const { return 0; }

uint64_t RaftNode::CommitIndex() const {
  std::lock_guard lock(mutex_);
  return commit_index_;
}

std::optional<LogEntry> RaftNode::EntryAt(uint64_t index) const {
  std::lock_guard lock(mutex_);
  if (index < 1 || index > log_.size()) {
    return std::nullopt;
  }
  return log_[index - 1];
}

uint64_t RaftNode::LastLogTerm() const {
  if (log_.empty()) {
    return 0;
  }
  return log_.back().term;
}

void RaftNode::AppendEntry(LogEntry entry) {
  std::string record(1 + sizeof(entry.term), kEntryTag);
  std::memcpy(record.data() + 1, &entry.term, sizeof(entry.term));
  record += entry.command;
  log_wal_.Append(record);
  log_.push_back(std::move(entry));
}

void RaftNode::TruncateLog(uint64_t keep) {
  std::string record(1 + sizeof(keep), kTruncateTag);
  std::memcpy(record.data() + 1, &keep, sizeof(keep));
  log_wal_.Append(record);
  log_.resize(keep);
}

void RaftNode::ApplyLoop() {
  std::unique_lock lock(mutex_);
  while (true) {
    apply_cv_.wait(lock, [this] {
      return stop_ || (last_applied_ < commit_index_ && commit_index_ <= log_.size());
    });
    if (stop_) {
      return;
    }
    uint64_t index = last_applied_ + 1;
    std::string command = log_[index - 1].command;
    lock.unlock();
    if (apply_) {
      // An exception here terminates the process by design (fail-stop, same as Run()).
      apply_(index, command);
    }
    lock.lock();
    last_applied_ = index;  // after apply_, so ReadIndex sees the state machine caught up
    read_cv_.notify_all();
  }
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
  next_beat_ = std::chrono::steady_clock::now();
  while (!stop_) {
    auto wake = deadline_;
    if (role_ == Role::kLeader) {
      wake = next_beat_;
    }
    if (std::chrono::steady_clock::now() < wake) {
      cv_.wait_until(lock, wake, [this] { return stop_ || kick_; });
      kick_ = false;
      continue;
    }
    if (role_ == Role::kLeader) {
      next_beat_ = std::chrono::steady_clock::now() + config_.heartbeat_interval;
      Heartbeat(lock);
    } else {
      Elect(lock);
      next_beat_ = std::chrono::steady_clock::now();
    }
  }
}

// Asks a majority whether an election at current_term_ + 1 would win, without changing any term.
// Returns false (deadline reset) if not, or if state changed meanwhile. Caller holds mutex_.
bool RaftNode::PreVote(std::unique_lock<std::mutex>& lock) {
  uint64_t term = current_term_ + 1;
  auto contact = last_leader_contact_;
  RequestVoteArgs args{term, id_, log_.size(), LastLogTerm(), true};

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

  if (stop_ || current_term_ + 1 != term || role_ == Role::kLeader ||
      contact != last_leader_contact_) {
    return false;
  }
  std::size_t votes = 1;
  for (const auto& reply : replies) {
    if (reply.has_value() && reply->granted) {
      ++votes;
    } else if (reply.has_value() && reply->term > current_term_) {  // granted replies need no term
      SetTermAndVote(reply->term, -1);
      role_ = Role::kFollower;
      ResetDeadline();
      return false;
    }
  }
  if (votes * 2 > peers_.size() + 1) {
    return true;
  }
  ResetDeadline();
  return false;
}

void RaftNode::Elect(std::unique_lock<std::mutex>& lock) {
  if (current_term_ == UINT64_MAX) {  // no wraparound
    ResetDeadline();
    return;
  }
  if (!PreVote(lock)) {
    return;
  }
  uint64_t term = current_term_ + 1;
  SetTermAndVote(term, id_);
  role_ = Role::kCandidate;
  leader_id_ = -1;
  ResetDeadline();
  RequestVoteArgs args{term, id_, log_.size(), LastLogTerm()};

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
    next_index_.assign(peers_.size(), log_.size() + 1);
    match_index_.assign(peers_.size(), 0);
  }
}

void RaftNode::Heartbeat(std::unique_lock<std::mutex>& lock) {
  uint64_t term = current_term_;
  uint64_t round = ++round_;
  last_round_start_ = std::chrono::steady_clock::now();
  std::vector<AppendEntriesArgs> sent;
  sent.reserve(peers_.size());
  for (std::size_t i = 0; i < peers_.size(); ++i) {
    uint64_t prev = next_index_[i] - 1;
    AppendEntriesArgs args{term, id_, prev, 0, {}, commit_index_};
    if (prev > 0) {
      args.prev_log_term = log_[prev - 1].term;
    }
    auto first = log_.begin() + static_cast<std::ptrdiff_t>(prev);
    auto last = log_.begin() + static_cast<std::ptrdiff_t>(std::min(log_.size(), prev + kMaxBatch));
    std::size_t bytes = 0;
    for (auto it = first; it != last; ++it) {
      if (it != first && bytes + it->command.size() > kMaxBatchBytes) {
        last = it;
        break;
      }
      bytes += it->command.size();
    }
    args.entries.assign(first, last);
    sent.push_back(std::move(args));
  }

  lock.unlock();
  std::vector<std::future<std::optional<AppendEntriesReply>>> futures;
  futures.reserve(peers_.size());
  for (std::size_t i = 0; i < peers_.size(); ++i) {
    futures.push_back(std::async(std::launch::async, [this, i, &sent] {
      return transport_.AppendEntries(peers_[i], sent[i]);
    }));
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
  std::size_t acks = 1;
  for (std::size_t i = 0; i < replies.size(); ++i) {
    const auto& reply = replies[i];
    if (reply.has_value() && reply->term > current_term_) {
      SetTermAndVote(reply->term, -1);
      role_ = Role::kFollower;
      leader_id_ = -1;
      ResetDeadline();
      read_cv_.notify_all();
      return;
    }
    if (reply.has_value()) {
      ++acks;
    }
    if (reply.has_value() && reply->success) {
      match_index_[i] = std::max(match_index_[i], sent[i].prev_log_index + sent[i].entries.size());
      next_index_[i] = match_index_[i] + 1;
    } else if (reply.has_value()) {
      next_index_[i] = std::clamp<uint64_t>(reply->conflict_index, 1, log_.size() + 1);
    }
  }
  if (acks * 2 > peers_.size() + 1) {
    confirmed_round_ = round;
    read_cv_.notify_all();
  }
  // Only entries from the current term commit by counting replicas (paper section 5.4.2).
  for (uint64_t n = log_.size(); n > commit_index_ && log_[n - 1].term == current_term_; --n) {
    std::size_t count = 1;
    for (uint64_t match : match_index_) {
      if (match >= n) {
        ++count;
      }
    }
    if (count * 2 > peers_.size() + 1) {
      commit_index_ = n;
      apply_cv_.notify_one();
      break;
    }
  }
}

}  // namespace kvstore
