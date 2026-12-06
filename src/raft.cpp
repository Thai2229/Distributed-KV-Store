#include "kvstore/raft.h"

#include <algorithm>
#include <cstdint>
#include <cstring>
#include <exception>
#include <future>
#include <iostream>
#ifdef __GLIBC__
#include <malloc.h>
#endif
#include <stdexcept>
#include <string>
#include <utility>

#include "kvstore/crc32.h"
#include "kvstore/snapshot_file.h"

namespace kvstore {

namespace {
constexpr std::size_t kRecordBytes = sizeof(uint64_t) + sizeof(int32_t);
constexpr char kEntryTag = 'A';     // [tag][u64 term][command]
constexpr char kTruncateTag = 'T';  // [tag][u64 absolute index to keep]
constexpr char kBaseTag = 'B';      // [tag][u64 base]: first record only; log starts at base + 1

std::string EntryRecord(const LogEntry& entry) {
  std::string record(1 + sizeof(entry.term), kEntryTag);
  std::memcpy(record.data() + 1, &entry.term, sizeof(entry.term));
  record += entry.command;
  return record;
}
constexpr std::size_t kMaxBatch = 64;
constexpr uint64_t kMaxSnapshotIndex = uint64_t{1} << 62;
}  // namespace

RaftNode::RaftNode(int id, std::vector<int> peers, Transport& transport,
                   const std::filesystem::path& state_path, RaftConfig config, ApplyFn apply,
                   SnapshotHooks hooks)
    : id_(id),
      peers_(std::move(peers)),
      transport_(transport),
      config_(config),
      wal_(state_path),
      log_wal_(state_path.string() + ".log"),
      apply_(std::move(apply)),
      hooks_(std::move(hooks)),
      snap_path_(state_path.string() + ".snap"),
      rng_(static_cast<std::mt19937::result_type>(id)) {
  for (const std::string& record : wal_.Replay()) {
    if (record.size() == kRecordBytes) {
      int32_t voted_for = 0;
      std::memcpy(&current_term_, record.data(), sizeof(current_term_));
      std::memcpy(&voted_for, record.data() + sizeof(current_term_), sizeof(voted_for));
      voted_for_ = voted_for;
    }
  }
  uint64_t wal_base = 0;
  bool first = true;
  for (const std::string& record : log_wal_.Replay()) {
    uint64_t value = 0;
    if (record.size() >= 1 + sizeof(value)) {
      std::memcpy(&value, record.data() + 1, sizeof(value));
      if (record[0] == kBaseTag && first) {
        wal_base = value;
      } else if (record[0] == kEntryTag) {
        log_.push_back({value, record.substr(1 + sizeof(value))});
      } else if (record[0] == kTruncateTag && value >= wal_base &&
                 value - wal_base <= log_.size()) {
        log_.resize(value - wal_base);
      }
    }
    first = false;
  }
  std::optional<SnapshotFile> snap = ReadSnapshotFile(snap_path_);  // throws if corrupt
  if (snap.has_value() &&
      (snap->last_index > (uint64_t{1} << 62) || (snap->last_index > 0 && snap->last_term == 0))) {
    throw std::runtime_error("raft: snapshot has an impossible index or term");
  }
  uint64_t covered_index = 0;
  if (snap.has_value()) {
    covered_index = snap->last_index;
  }
  if (covered_index < wal_base) {
    throw std::runtime_error("raft: log starts after the snapshot (snapshot lost)");
  }
  if (snap.has_value() && covered_index > 0) {
    if (!hooks_.restore || current_term_ < snap->last_term) {
      throw std::runtime_error("raft: snapshot needs a restore hook and a term >= its term");
    }
    uint64_t covered = covered_index - wal_base;
    // Entries at or below the snapshot go; a log that does not contain the snapshot's last entry
    // (shorter, or another term) is stale and goes entirely.
    if (covered <= log_.size() && (covered == 0 || log_[covered - 1].term == snap->last_term)) {
      log_.erase(log_.begin(), log_.begin() + static_cast<std::ptrdiff_t>(covered));
    } else {
      log_.clear();
    }
    snapshot_index_ = covered_index;
    snapshot_term_ = snap->last_term;
    if (covered_index > wal_base) {  // finish the compaction a crash interrupted
      log_wal_.Rewrite(LogRecords());
    }
    hooks_.restore(snap->data);
    last_applied_ = covered_index;
    commit_index_ = covered_index;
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
  senders_.resize(peers_.size());
  sending_.assign(peers_.size(), false);
  snap_fails_.assign(peers_.size(), 0);
  snap_retry_.assign(peers_.size(), std::chrono::steady_clock::time_point{});
  ResetDeadline();
  ticker_ = std::thread([this] { Run(); });
  applier_ = std::thread([this] { ApplyLoop(); });
  if (hooks_.capture) {
    snapshot_thread_ = std::thread([this] { SnapshotLoop(); });
  }
}

void RaftNode::Stop() {
  std::thread ticker;
  std::thread applier;
  std::thread snapshot;
  std::vector<std::thread> senders;
  {
    std::lock_guard lock(mutex_);
    stop_ = true;
    ticker = std::move(ticker_);
    applier = std::move(applier_);
    snapshot = std::move(snapshot_thread_);
    senders = std::move(senders_);
    senders_.clear();
  }
  cv_.notify_all();
  apply_cv_.notify_all();
  read_cv_.notify_all();
  install_cv_.notify_all();
  snapshot_cv_.notify_all();
  if (ticker.joinable()) {
    ticker.join();
  }
  if (applier.joinable()) {
    applier.join();
  }
  // The snapshot thread may sit in a long serializer; Stop waits for it. It never waits for the
  // applier (only briefly for snapshot_file_mutex_, which the applier drops), so join order is
  // free.
  if (snapshot.joinable()) {
    snapshot.join();
  }
  for (std::thread& sender : senders) {
    if (sender.joinable()) {
      sender.join();
    }
  }
  std::lock_guard lock(mutex_);
  snapshot_job_.reset();
  snapshot_busy_ = false;
  ClearIncoming();
  pending_install_.reset();
  install_active_ = false;
}

RequestVoteReply RaftNode::HandleRequestVote(const RequestVoteArgs& args) {
  std::lock_guard lock(mutex_);
  uint64_t last_log_term = LastLogTerm();
  uint64_t last_log_index = LastIndex();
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
  // Indexes up to snapshot_index_ are committed here: skip incoming entries that fall inside them.
  uint64_t prev = args.prev_log_index;
  uint64_t prev_term = args.prev_log_term;
  std::size_t skip = 0;
  if (prev < snapshot_index_) {
    uint64_t covered = snapshot_index_ - prev;
    if (covered > args.entries.size()) {  // nothing reaches past the snapshot
      return {current_term_, true, LastIndex()};
    }
    skip = static_cast<std::size_t>(covered);
    if (args.entries[skip - 1].term != snapshot_term_) {
      return {current_term_, false};
    }
    prev = snapshot_index_;
    prev_term = snapshot_term_;
  }
  if (prev > LastIndex()) {
    return {current_term_, false, LastIndex() + 1};
  }
  if (prev > 0 && TermAt(prev) != prev_term) {
    uint64_t hint = prev;
    uint64_t conflict_term = TermAt(hint).value_or(0);
    while (hint > snapshot_index_ + 1 && TermAt(hint - 1) == conflict_term) {
      --hint;
    }
    if (prev == snapshot_index_) {
      hint = snapshot_index_ + 1;
    }
    return {current_term_, false, hint};
  }
  // prev <= LastIndex() here, so the index arithmetic cannot wrap.
  for (std::size_t i = skip; i < args.entries.size(); ++i) {
    uint64_t index = prev + 1 + (i - skip);
    // A conflict at or below commit_index_ is rejected; identical duplicates are fine.
    if (index <= commit_index_ && TermAt(index) != args.entries[i].term) {
      return {current_term_, false};
    }
  }
  for (std::size_t i = skip; i < args.entries.size(); ++i) {
    uint64_t index = prev + 1 + (i - skip);
    if (TermAt(index) == args.entries[i].term) {
      continue;
    }
    if (index <= LastIndex()) {
      TruncateLog(index - 1);
    }
    AppendEntry(args.entries[i]);
  }
  uint64_t last_new = prev + (args.entries.size() - skip);
  if (std::min(args.leader_commit, last_new) > commit_index_) {
    commit_index_ = std::min(args.leader_commit, last_new);
    apply_cv_.notify_one();
  }
  return {current_term_, true, LastIndex()};
}

InstallSnapshotReply RaftNode::HandleInstallSnapshot(const InstallSnapshotArgs& args) {
  std::unique_lock lock(mutex_);
  // Checks that need no log: reject forged messages before adopting any state. One leader per term:
  // a second sender at the known leader's term changes nothing.
  if (stop_ || args.term < current_term_ || args.last_included_index < 1 ||
      args.last_included_index > kMaxSnapshotIndex || args.last_included_term < 1 ||
      args.last_included_term > args.term || args.data.size() > kMaxBatchBytes ||
      args.total_size < 1 || args.total_size > kMaxSnapshotBytes || args.offset > args.total_size ||
      args.data.size() > args.total_size - args.offset ||
      (args.term == current_term_ && leader_id_ != -1 && args.leader_id != leader_id_)) {
    return {current_term_, false};
  }
  if (args.term > current_term_) {
    SetTermAndVote(args.term, -1);  // also drops a partial transfer of an older term
    ResetDeadline();
  }
  role_ = Role::kFollower;
  leader_id_ = args.leader_id;
  read_cv_.notify_all();
  uint64_t index = args.last_included_index;
  if (index <= commit_index_) {  // this prefix is already committed here: not leader contact
    if (incoming_active_ && incoming_leader_ == args.leader_id && incoming_index_ == index) {
      ClearIncoming();
    }
    return {current_term_, true};
  }
  last_leader_contact_ = std::chrono::steady_clock::now();
  ResetDeadline();
  // One install at a time keeps memory to one incoming buffer plus the one being installed.
  if (!hooks_.restore || install_active_) {
    return {current_term_, false};
  }
  if (args.offset == 0) {
    ClearIncoming();
    incoming_active_ = true;
    incoming_term_ = args.term;
    incoming_leader_ = args.leader_id;
    incoming_index_ = index;
    incoming_last_term_ = args.last_included_term;
    incoming_total_ = args.total_size;
    incoming_crc_ = args.data_crc;
    incoming_running_crc_ = 0;
  } else if (!incoming_active_ || incoming_term_ != args.term ||
             incoming_leader_ != args.leader_id || incoming_index_ != index ||
             incoming_last_term_ != args.last_included_term || incoming_total_ != args.total_size ||
             incoming_crc_ != args.data_crc || args.offset != incoming_buf_.size()) {
    return {current_term_, false};  // the leader restarts from offset 0
  }
  incoming_buf_.append(args.data);
  incoming_running_crc_ =
      kvstore::Crc32(args.data, incoming_running_crc_);  // per chunk: O(1) at the end
  if (!args.done) {
    return {current_term_, true};
  }
  uint64_t term = current_term_;
  uint64_t total = incoming_total_;
  bool intact = incoming_running_crc_ == incoming_crc_;
  std::string whole = std::move(incoming_buf_);
  ClearIncoming();
  if (!intact || whole.size() != total || !applier_.joinable()) {
    return {current_term_, false};
  }
  // The applier owns the state machine: hand it the snapshot and wait for the outcome.
  pending_install_ = PendingInstall{index, args.last_included_term, std::move(whole)};
  install_active_ = true;
  apply_cv_.notify_one();
  install_cv_.wait(lock, [&] { return stop_ || current_term_ != term || !install_active_; });
  return {current_term_, commit_index_ >= index};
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
  return LastIndex();
}

std::optional<uint64_t> RaftNode::ReadIndex(std::chrono::milliseconds timeout) {
  auto deadline = std::chrono::steady_clock::now() + timeout;
  std::unique_lock lock(mutex_);
  if (stop_ || role_ != Role::kLeader || commit_index_ < 1 ||
      TermAt(commit_index_) != current_term_) {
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
  return LastIndex();
}

uint64_t RaftNode::SnapshotIndex() const {
  std::lock_guard lock(mutex_);
  return snapshot_index_;
}

RaftMetrics RaftNode::Metrics() const {
  constexpr auto kRelaxed = std::memory_order_relaxed;
  return {counters_.elections_started.load(kRelaxed), counters_.elections_won.load(kRelaxed),
          counters_.pre_votes_started.load(kRelaxed), counters_.snapshots_taken.load(kRelaxed),
          counters_.snapshots_failed.load(kRelaxed),  counters_.snapshots_installed.load(kRelaxed),
          counters_.entries_applied.load(kRelaxed)};
}

uint64_t RaftNode::CommitIndex() const {
  std::lock_guard lock(mutex_);
  return commit_index_;
}

std::optional<LogEntry> RaftNode::EntryAt(uint64_t index) const {
  std::lock_guard lock(mutex_);
  if (index <= snapshot_index_ || index > LastIndex()) {
    return std::nullopt;
  }
  return log_[index - snapshot_index_ - 1];
}

uint64_t RaftNode::LastLogTerm() const {
  if (log_.empty()) {
    return snapshot_term_;
  }
  return log_.back().term;
}

uint64_t RaftNode::LastIndex() const { return snapshot_index_ + log_.size(); }

std::optional<uint64_t> RaftNode::TermAt(uint64_t index) const {
  if (index == snapshot_index_) {
    return snapshot_term_;
  }
  if (index < snapshot_index_ || index > LastIndex()) {
    return std::nullopt;
  }
  return log_[index - snapshot_index_ - 1].term;
}

std::vector<std::string> RaftNode::LogRecords() const {
  std::string base(1 + sizeof(snapshot_index_), kBaseTag);
  std::memcpy(base.data() + 1, &snapshot_index_, sizeof(snapshot_index_));
  std::vector<std::string> records{base};
  for (const LogEntry& entry : log_) {
    records.push_back(EntryRecord(entry));
  }
  return records;
}

void RaftNode::AppendEntry(LogEntry entry) {
  log_wal_.Append(EntryRecord(entry));
  log_.push_back(std::move(entry));
}

void RaftNode::TruncateLog(uint64_t keep) {
  std::string record(1 + sizeof(keep), kTruncateTag);
  std::memcpy(record.data() + 1, &keep, sizeof(keep));
  log_wal_.Append(record);
  log_.resize(keep - snapshot_index_);
}

void RaftNode::ApplyLoop() {
  std::unique_lock lock(mutex_);
  while (true) {
    apply_cv_.wait(lock, [this] {
      return stop_ || pending_install_.has_value() ||
             (last_applied_ < commit_index_ && commit_index_ <= LastIndex()) ||
             (hooks_.capture && SnapshotDue());  // a finished snapshot may leave one due
    });
    if (stop_) {
      return;
    }
    if (pending_install_.has_value()) {
      InstallPending(lock);
      continue;
    }
    if (last_applied_ >= commit_index_ || commit_index_ > LastIndex()) {
      TakeSnapshot(lock);  // woken only because a snapshot is due
      continue;
    }
    uint64_t index = last_applied_ + 1;
    std::string command = log_[index - snapshot_index_ - 1].command;
    lock.unlock();
    if (apply_) {
      // An exception here terminates the process by design (fail-stop, same as Run()).
      apply_(index, command);
    }
    lock.lock();
    counters_.entries_applied.fetch_add(1, std::memory_order_relaxed);
    last_applied_ = index;  // after apply_, so ReadIndex sees the state machine caught up
    read_cv_.notify_all();
    if (SnapshotDue()) {
      TakeSnapshot(lock);
    }
  }
}

bool RaftNode::SnapshotDue() const {
  if (config_.snapshot_threshold == 0 || !(hooks_.take || hooks_.capture) || snapshot_busy_) {
    return false;
  }
  uint64_t threshold = config_.snapshot_threshold;
  if (hooks_.approx_bytes) {
    threshold = std::max(threshold, hooks_.approx_bytes() / 4096);
  }
  return last_applied_ - snapshot_index_ >= threshold &&
         last_applied_ - snapshot_attempt_ >= threshold;
}

void RaftNode::NoteSnapshotFailure(uint64_t index, const std::exception& e) {
  snapshot_attempt_ = index;
  counters_.snapshots_failed.fetch_add(1, std::memory_order_relaxed);
  auto now = std::chrono::steady_clock::now();
  if (!last_snapshot_warn_.has_value() || now - *last_snapshot_warn_ >= std::chrono::seconds(60)) {
    last_snapshot_warn_ = now;
    std::cerr << "raft: snapshot failed: " << e.what() << " (the log keeps growing)\n";
  }
}

// NOLINTNEXTLINE(bugprone-easily-swappable-parameters): (index, term) are distinct
void RaftNode::CompactLog(uint64_t index, uint64_t term) {
  // Entries <= commit_index_ are never truncated, so index is still in log_. A rewrite failure is
  // fail-stop, so memory may change first.
  log_.erase(log_.begin(), log_.begin() + static_cast<std::ptrdiff_t>(index - snapshot_index_));
  snapshot_index_ = index;
  snapshot_term_ = term;
  counters_.snapshots_taken.fetch_add(1, std::memory_order_relaxed);
  log_wal_.Rewrite(LogRecords());
}

// A std::exception from take() or the snapshot write (e.g. over the size limit) skips this attempt:
// no file or log change, and the next attempt waits for another snapshot_threshold entries. A throw
// from the log rewrite is fail-stop, like apply_.
void RaftNode::TakeSnapshot(std::unique_lock<std::mutex>& lock) {
  uint64_t index = last_applied_;
  uint64_t term = TermAt(index).value_or(0);
  lock.unlock();
  // The applier is the only applier, so the state machine is exactly at index.
  if (hooks_.capture) {
    std::function<std::string()> serialize;
    try {
      serialize = hooks_.capture();
    } catch (const std::exception& e) {
      lock.lock();
      NoteSnapshotFailure(index, e);
      return;
    }
    lock.lock();
    snapshot_job_ = SnapshotJob{index, term, install_generation_, std::move(serialize)};
    snapshot_busy_ = true;
    snapshot_cv_.notify_one();
    return;
  }
  try {
    std::string data = hooks_.take();
    WriteSnapshotFile(snap_path_, index, term, data);  // durable before the log is rewritten
  } catch (const std::exception& e) {
    lock.lock();
    NoteSnapshotFailure(index, e);
    return;
  }
  lock.lock();
  snapshot_attempt_ = 0;
  if (stop_) {
    return;  // snapshot without a rewritten log is a state recovery handles
  }
  CompactLog(index, term);
}

void RaftNode::SnapshotLoop() {
  std::unique_lock lock(mutex_);
  while (true) {
    snapshot_cv_.wait(lock, [this] { return stop_ || snapshot_job_.has_value(); });
    if (stop_ || !snapshot_job_.has_value()) {
      return;
    }
    {
      // Scoped: the job must not be destroyed under mutex_.
      SnapshotJob job = std::move(*snapshot_job_);
      snapshot_job_.reset();
      lock.unlock();
      RunSnapshot(job);
    }
#ifdef __GLIBC__
    malloc_trim(0);  // the freed map copy otherwise stays in the process (steady RSS was ~2x)
#endif
    lock.lock();
    snapshot_busy_ = false;
    apply_cv_.notify_all();  // the applier may owe the next snapshot
  }
}

// Snapshot thread, mutex_ not held. Ordering against InstallPending: both hold snapshot_file_mutex_
// from before their write of snap_path_ until after they updated snapshot_index_ (and bumped
// install_generation_), so they never interleave. The staleness check below therefore sees a
// finished install or none, and a stale snapshot is discarded BEFORE touching the file: an older
// .snap never replaces a newer one and the log is never rewritten to an older base. Within a job
// the crash windows are the synchronous ones: snap file durable first, then the log rewrite.
void RaftNode::RunSnapshot(SnapshotJob& job) {
  std::unique_lock lock(mutex_, std::defer_lock);
  std::unique_lock file_lock(snapshot_file_mutex_, std::defer_lock);
  try {
    std::string data = job.serialize();
    job.serialize = nullptr;  // release the captured copy before waiting for the file lock
    file_lock.lock();
    lock.lock();
    bool stale = job.generation != install_generation_ || job.index <= snapshot_index_;
    lock.unlock();
    if (stale) {
      return;
    }
    WriteSnapshotFile(snap_path_, job.index, job.term,
                      data);  // durable before the log is rewritten
  } catch (const std::exception& e) {
    lock.lock();
    NoteSnapshotFailure(job.index, e);
    return;
  }
  lock.lock();
  snapshot_attempt_ = 0;
  if (stop_) {
    return;  // snapshot without a rewritten log is a state recovery handles
  }
  CompactLog(job.index, job.term);
}

// A throw from restore leaves everything as it was (see SnapshotHooks); a failed snapshot write is
// undone by restoring the previous state; one from the log rewrite is fail-stop, like apply_.
void RaftNode::InstallPending(std::unique_lock<std::mutex>& lock) {
  if (!pending_install_.has_value()) {
    return;
  }
  PendingInstall install = std::move(*pending_install_);
  pending_install_.reset();
  if (install.index > commit_index_) {
    lock.unlock();
    // The applier is the only caller of restore and apply_, so nothing applies meanwhile.
    // Restore mutates the state machine before the file write can fail, so keep a copy of the
    // current state to put back (costs one more copy of the state in memory during the install).
    // If it cannot be taken the install is refused; without a take hook a write failure is
    // fail-stop. If putting the copy back fails the state is unknowable: abort.
    bool restored = true;
    std::optional<std::string> prev;
    try {
      if (hooks_.take) {
        prev = hooks_.take();
      }
      hooks_.restore(install.data);
    } catch (const std::exception&) {
      restored = false;
    }
    // Held until snapshot_index_ and install_generation_ are updated: see RunSnapshot.
    std::unique_lock file_lock(snapshot_file_mutex_, std::defer_lock);
    if (restored) {
      file_lock.lock();
      try {
        WriteSnapshotFile(snap_path_, install.index, install.term, install.data);  // before the log
      } catch (const std::exception& e) {
        if (!prev.has_value()) {
          throw;
        }
        restored = false;
        std::cerr << "raft: snapshot install failed: " << e.what() << "\n";
        try {
          hooks_.restore(*prev);
        } catch (const std::exception& e2) {
          std::cerr << "raft: cannot restore the previous state: " << e2.what() << "\n";
          std::abort();
        }
      }
    }
    lock.lock();
    if (restored && !stop_) {
      // Keep the tail after index only if our entry there matches (paper section 7, step 6).
      if (install.index <= LastIndex() && TermAt(install.index) == install.term) {
        log_.erase(log_.begin(),
                   log_.begin() + static_cast<std::ptrdiff_t>(install.index - snapshot_index_));
        commit_index_ = std::max(commit_index_, install.index);
      } else {
        log_.clear();
        commit_index_ = install.index;  // a commit raised during restore may exceed the cleared log
      }
      snapshot_index_ = install.index;
      snapshot_term_ = install.term;
      ++install_generation_;
      counters_.snapshots_installed.fetch_add(1, std::memory_order_relaxed);
      log_wal_.Rewrite(LogRecords());
      last_applied_ = install.index;
      read_cv_.notify_all();
      if (hooks_.installed) {
        lock.unlock();
        hooks_.installed(install.index);
        lock.lock();
      }
    }
    if (restored && stop_) {
      ++install_generation_;  // the file is written: a late stale snapshot job must not replace it
    }
  }
  install_active_ = false;
  install_cv_.notify_all();
}

void RaftNode::ClearIncoming() {
  incoming_active_ = false;
  std::string().swap(incoming_buf_);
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
  if (term != current_term_) {
    ClearIncoming();
    install_cv_.notify_all();
  }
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
  counters_.pre_votes_started.fetch_add(1, std::memory_order_relaxed);
  auto contact = last_leader_contact_;
  RequestVoteArgs args{term, id_, LastIndex(), LastLogTerm(), true};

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
  counters_.elections_started.fetch_add(1, std::memory_order_relaxed);
  SetTermAndVote(term, id_);
  role_ = Role::kCandidate;
  leader_id_ = -1;
  ResetDeadline();
  RequestVoteArgs args{term, id_, LastIndex(), LastLogTerm()};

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
    counters_.elections_won.fetch_add(1, std::memory_order_relaxed);
    leader_id_ = id_;
    next_index_.assign(peers_.size(), LastIndex() + 1);
    match_index_.assign(peers_.size(), 0);
  }
}

void RaftNode::Heartbeat(std::unique_lock<std::mutex>& lock) {
  uint64_t term = current_term_;
  uint64_t round = ++round_;
  last_round_start_ = std::chrono::steady_clock::now();
  std::vector<AppendEntriesArgs> sent;
  sent.reserve(peers_.size());
  // A running transfer stands in for the heartbeat; the peer has no reply, so it is not an ack for
  // a ReadIndex round (it is not known to follow this leader's term).
  std::vector<bool> skipped = sending_;
  for (std::size_t i = 0; i < peers_.size(); ++i) {
    if (skipped[i]) {
      sent.push_back({term, id_});
      continue;
    }
    if (next_index_[i] <= snapshot_index_) {
      // An empty heartbeat anchored at the snapshot; its rejection starts an InstallSnapshot.
      sent.push_back({term, id_, snapshot_index_, snapshot_term_, {}, commit_index_});
      continue;
    }
    uint64_t prev = next_index_[i] - 1;
    AppendEntriesArgs args{term, id_, prev, TermAt(prev).value_or(0), {}, commit_index_};
    auto offset = static_cast<std::size_t>(prev - snapshot_index_);
    auto first = log_.begin() + static_cast<std::ptrdiff_t>(offset);
    auto last = first + static_cast<std::ptrdiff_t>(std::min(log_.size() - offset, kMaxBatch));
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
  futures.resize(peers_.size());
  for (std::size_t i = 0; i < peers_.size(); ++i) {
    if (skipped[i]) {
      continue;
    }
    futures[i] = std::async(std::launch::async, [this, i, &sent] {
      return transport_.AppendEntries(peers_[i], sent[i]);
    });
  }
  std::vector<std::optional<AppendEntriesReply>> replies;
  replies.reserve(peers_.size());
  for (auto& future : futures) {
    if (future.valid()) {
      replies.push_back(future.get());
    } else {
      replies.emplace_back();
    }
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
      next_index_[i] = std::clamp<uint64_t>(reply->conflict_index, 1, LastIndex() + 1);
      if (next_index_[i] <= snapshot_index_) {
        StartSnapshotSender(i, term);
      }
    }
  }
  if (acks * 2 > peers_.size() + 1) {
    confirmed_round_ = round;
    read_cv_.notify_all();
  }
  // Only entries from the current term commit by counting replicas (paper section 5.4.2).
  for (uint64_t n = LastIndex(); n > commit_index_ && TermAt(n) == current_term_; --n) {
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

// The backoff is checked at heartbeat ticks: half an interval of slack rounds to the nearest tick.
void RaftNode::StartSnapshotSender(std::size_t peer, uint64_t term) {
  if (stop_ || snapshot_index_ == 0 || sending_[peer] ||
      std::chrono::steady_clock::now() + config_.heartbeat_interval / 2 < snap_retry_[peer]) {
    return;
  }
  if (senders_[peer].joinable()) {
    senders_[peer].join();  // finished: it cleared sending_ under mutex_ as its last locked step
  }
  sending_[peer] = true;
  senders_[peer] = std::thread([this, peer, term] { SendSnapshot(peer, term); });
}

// Reads the snapshot once and sends it chunk by chunk; any failure ends the transfer and the
// heartbeat starts a new one after a backoff.
// NOLINTNEXTLINE(bugprone-easily-swappable-parameters): (peer position, term)
void RaftNode::SendSnapshot(std::size_t peer, uint64_t term) {
  std::optional<SnapshotFile> snap;
  try {
    snap = ReadSnapshotFile(snap_path_);
  } catch (const std::exception&) {
    snap.reset();  // unreadable: skipped until the backoff ends
  }
  std::size_t chunk = std::clamp<std::size_t>(config_.snapshot_chunk_bytes, 1, kMaxBatchBytes);
  std::size_t offset = 0;
  bool ok = false;
  uint32_t crc = 0;
  if (snap.has_value()) {
    crc = kvstore::Crc32(snap->data);
  }
  while (snap.has_value() && snap->last_index > 0 && !snap->data.empty()) {
    std::size_t size = std::min(chunk, snap->data.size() - offset);
    bool done = offset + size == snap->data.size();
    InstallSnapshotArgs args{term,
                             id_,
                             snap->last_index,
                             snap->last_term,
                             offset,
                             snap->data.substr(offset, size),
                             done,
                             snap->data.size(),
                             crc};
    auto reply = transport_.InstallSnapshot(peers_[peer], args);
    std::lock_guard lock(mutex_);
    if (stop_ || current_term_ != term || role_ != Role::kLeader || !reply.has_value()) {
      break;
    }
    if (reply->term > current_term_) {
      SetTermAndVote(reply->term, -1);
      role_ = Role::kFollower;
      leader_id_ = -1;
      ResetDeadline();
      read_cv_.notify_all();
      break;
    }
    if (!reply->success) {
      break;
    }
    if (done) {
      // The file may be ahead of this node's own state: never credit the peer beyond it.
      match_index_[peer] =
          std::max(match_index_[peer], std::min(snap->last_index, snapshot_index_));
      next_index_[peer] =
          std::min(std::max(next_index_[peer], snap->last_index + 1), LastIndex() + 1);
      ok = true;
      break;
    }
    offset += size;
  }
  std::lock_guard lock(mutex_);
  sending_[peer] = false;
  std::chrono::milliseconds delay = config_.heartbeat_interval;
  if (ok) {
    snap_fails_[peer] = 0;
  } else {
    // shortcut: 2^6 * interval already exceeds the 2 s cap for any sane interval.
    snap_fails_[peer] = std::min(snap_fails_[peer] + 1, 6U);
    delay = std::min<std::chrono::milliseconds>(
        config_.heartbeat_interval * (1 << snap_fails_[peer]), std::chrono::seconds(2));
  }
  snap_retry_[peer] = std::chrono::steady_clock::now() + delay;
}

}  // namespace kvstore
