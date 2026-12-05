#include <gtest/gtest.h>
#include <unistd.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstdint>
#include <cstring>
#include <deque>
#include <filesystem>
#include <functional>
#include <memory>
#include <mutex>
#include <optional>
#include <random>
#include <stdexcept>
#include <string>
#include <string_view>
#include <thread>
#include <utility>
#include <vector>

#include "fake_network.h"
#include "kvstore/crc32.h"
#include "kvstore/raft.h"
#include "kvstore/snapshot_file.h"
#include "kvstore/wal.h"

using kvstore::AppendEntriesArgs;
using kvstore::AppendEntriesReply;
using kvstore::InstallSnapshotArgs;
using kvstore::InstallSnapshotReply;
using kvstore::kMaxSnapshotBytes;
using kvstore::LogEntry;
using kvstore::RaftConfig;
using kvstore::RaftNode;
using kvstore::RequestVoteArgs;
using kvstore::Role;
using kvstore::SnapshotFile;
using kvstore::SnapshotHooks;
using kvstore::Wal;
using namespace std::chrono_literals;
namespace fs = std::filesystem;

namespace {

using Applied = std::vector<std::pair<uint64_t, std::string>>;
using Entries = std::vector<LogEntry>;
using Clock = std::chrono::steady_clock;

constexpr uint64_t kMaxIndex = uint64_t{1} << 62;
constexpr std::size_t kMiB = std::size_t{1024} * 1024;
constexpr auto kShort = 3s;  // cap for waits that the stub can never satisfy

bool WaitFor(const std::function<bool()>& pred, std::chrono::milliseconds timeout = 15s) {
  auto deadline = Clock::now() + timeout;
  while (Clock::now() < deadline) {
    if (pred()) {
      return true;
    }
    std::this_thread::sleep_for(5ms);
  }
  return pred();
}

// Joins on scope exit so a failed EXPECT never leaves a joinable thread behind.
struct Joiner {
  std::thread thread;
  Joiner() = default;
  explicit Joiner(std::thread t) : thread(std::move(t)) {}
  Joiner(const Joiner&) = delete;
  Joiner& operator=(const Joiner&) = delete;
  ~Joiner() {
    if (thread.joinable()) {
      thread.join();
    }
  }
};

// "<count>:<padding>"; restore parses the leading count.
std::string SnapData(uint64_t count, std::size_t pad) {
  return std::to_string(count) + ":" + std::string(pad, 'x');
}

// State is the number of applied commands. Detects overlapping apply and restore calls.
struct Machine {
  std::mutex mutex;
  Applied log;
  std::vector<std::string> restored;
  uint64_t count = 0;
  std::size_t pad = 0;
  std::chrono::milliseconds restore_delay{0};
  std::atomic<bool> gate{false};  // while set, apply blocks
  std::atomic<bool> in_apply{false};
  std::atomic<bool> busy{false};
  std::atomic<bool> overlap{false};
  std::atomic<int> restore_finished{0};
  std::atomic<bool> restore_throws{false};  // restore throws before touching any state
  bool applied_before_restore = false;

  kvstore::ApplyFn Apply() {
    return [this](uint64_t index, const std::string& command) {
      if (busy.exchange(true)) {
        overlap = true;
      }
      in_apply = true;
      while (gate.load()) {
        std::this_thread::sleep_for(1ms);
      }
      {
        std::lock_guard<std::mutex> lock(mutex);
        log.emplace_back(index, command);
        ++count;
      }
      in_apply = false;
      busy = false;
    };
  }
  SnapshotHooks Hooks(bool with_restore = true) {
    SnapshotHooks hooks;
    hooks.take = [this] {
      std::lock_guard<std::mutex> lock(mutex);
      return SnapData(count, pad);
    };
    if (with_restore) {
      hooks.restore = [this](std::string_view data) {
        if (restore_throws.load()) {
          throw std::runtime_error("restore failed");
        }
        if (busy.exchange(true)) {
          overlap = true;
        }
        std::this_thread::sleep_for(restore_delay);
        {
          std::lock_guard<std::mutex> lock(mutex);
          if (!log.empty()) {
            applied_before_restore = true;
          }
          restored.emplace_back(data);
          count = std::stoull(std::string(data));
        }
        ++restore_finished;
        busy = false;
      };
    }
    return hooks;
  }
  std::size_t AppliedCount() {
    std::lock_guard<std::mutex> lock(mutex);
    return log.size();
  }
  Applied Log() {
    std::lock_guard<std::mutex> lock(mutex);
    return log;
  }
  std::vector<std::string> Restored() {
    std::lock_guard<std::mutex> lock(mutex);
    return restored;
  }
  uint64_t Count() {
    std::lock_guard<std::mutex> lock(mutex);
    return count;
  }
};

class NullTransport : public kvstore::Transport {
 public:
  std::optional<kvstore::RequestVoteReply> RequestVote(int /*peer*/,
                                                       const RequestVoteArgs& /*args*/) override {
    return std::nullopt;
  }
  std::optional<AppendEntriesReply> AppendEntries(int /*peer*/,
                                                  const AppendEntriesArgs& /*args*/) override {
    return std::nullopt;
  }
};

// Counts pre-vote and vote requests: a node whose election timer fires asks both peers.
class VoteCounter : public NullTransport {
 public:
  std::optional<kvstore::RequestVoteReply> RequestVote(int /*peer*/,
                                                       const RequestVoteArgs& /*args*/) override {
    ++votes;
    return std::nullopt;
  }
  std::atomic<int> votes{0};
};

std::string Rec(char tag, uint64_t value, const std::string& rest = "") {
  std::string record(1 + sizeof(value), tag);
  std::memcpy(record.data() + 1, &value, sizeof(value));
  return record + rest;
}

void CraftState(const fs::path& state, uint64_t term) {
  int32_t vote = -1;
  std::string record(sizeof(term) + sizeof(vote), '\0');
  std::memcpy(record.data(), &term, sizeof(term));
  std::memcpy(record.data() + sizeof(term), &vote, sizeof(vote));
  Wal wal(state);
  wal.Append(record);
}

void CraftLog(const fs::path& state, std::optional<uint64_t> base, const Entries& entries) {
  Wal wal(state.string() + ".log");
  if (base.has_value()) {
    wal.Append(Rec('B', base.value_or(0)));
  }
  for (const LogEntry& entry : entries) {
    wal.Append(Rec('A', entry.term, entry.command));
  }
}

fs::path SnapPath(const fs::path& state) { return state.string() + ".snap"; }

SnapshotFile ReadSnap(const fs::path& state) {
  return kvstore::ReadSnapshotFile(SnapPath(state)).value_or(SnapshotFile{0, 0, ""});
}

// One chunk from leader 2. total_size and data_crc describe the WHOLE snapshot: `whole` when given,
// otherwise the chunk itself (exact for a single done chunk at offset 0; a non-done chunk gets a
// total one byte larger than what it delivers so it stays a valid partial transfer).
// NOLINTNEXTLINE(bugprone-easily-swappable-parameters): (term, index, offset) are positional
InstallSnapshotArgs Args(uint64_t term, uint64_t index, uint64_t offset, std::string data,
                         bool done, uint64_t index_term = 2, const std::string& whole = "") {
  InstallSnapshotArgs args{term, 2, index, index_term, offset, std::move(data), done};
  if (whole.empty()) {
    args.total_size = offset + args.data.size();
    if (!done) {
      args.total_size += 1;
    }
    args.data_crc = kvstore::Crc32(args.data);
  } else {
    args.total_size = whole.size();
    args.data_crc = kvstore::Crc32(whole);
  }
  return args;
}

// The chunk of `whole` at [offset, offset + len) sent by `leader`; done when it reaches the end.
// NOLINTNEXTLINE(bugprone-easily-swappable-parameters): (term, leader, index) are positional
InstallSnapshotArgs Part(uint64_t term, int leader, uint64_t index, const std::string& whole,
                         std::size_t offset, std::size_t len) {
  InstallSnapshotArgs args =
      Args(term, index, offset, whole.substr(offset, len), offset + len >= whole.size(), 2, whole);
  args.leader_id = leader;
  return args;
}

class RaftInstallTest : public ::testing::Test {
 protected:
  void SetUp() override {
    static std::atomic<int> counter{0};
    dir_ = fs::temp_directory_path() /
           ("kvstore_raft_install_" + std::to_string(getpid()) + "_" + std::to_string(counter++));
    fs::create_directories(dir_);
  }
  void TearDown() override { fs::remove_all(dir_); }

  // Node 1 with two silent peers: it never wins an election, so its term only changes by RPC.
  std::unique_ptr<RaftNode> Open(const fs::path& state, Machine& machine) {
    RaftConfig config{300ms, 600ms, 50ms};
    return std::make_unique<RaftNode>(1, std::vector<int>{2, 3}, null_net_, state, config,
                                      machine.Apply(), machine.Hooks());
  }

  // Like Open, with short election timeouts: the node's timer fires within ~200 ms.
  std::unique_ptr<RaftNode> OpenFast(const fs::path& state, Machine& machine) {
    RaftConfig config{150ms, 200ms, 50ms};
    return std::make_unique<RaftNode>(1, std::vector<int>{2, 3}, vote_net_, state, config,
                                      machine.Apply(), machine.Hooks());
  }

  // A fresh node at term 3; not started.
  std::unique_ptr<RaftNode> Fresh(const std::string& name, Machine& machine) {
    fs::path state = dir_ / name;
    CraftState(state, 3);
    return Open(state, machine);
  }

  std::unique_ptr<RaftNode> InstalledOverLog(const Entries& log, uint64_t index,
                                             uint64_t index_term) {
    fs::path state = dir_ / ("log" + std::to_string(next_++));
    last_state_ = state;
    CraftState(state, 3);
    CraftLog(state, std::nullopt, log);
    Machine& machine = machines_.emplace_back();
    auto node = Open(state, machine);
    node->Start();
    EXPECT_TRUE(
        node->HandleInstallSnapshot(Args(3, index, 0, std::to_string(index), true, index_term))
            .success);
    return node;
  }

  fs::path dir_;
  fs::path last_state_;
  NullTransport null_net_;
  VoteCounter vote_net_;
  std::deque<Machine> machines_;
  int next_ = 0;
};

// ---------------------------------------------------------------------------------------------
// Receiver: validation

TEST_F(RaftInstallTest, StaleTermRejectedWithoutStateChange) {
  Machine machine;
  CraftState(dir_ / "n", 5);
  auto node = Open(dir_ / "n", machine);
  InstallSnapshotReply reply = node->HandleInstallSnapshot(Args(4, 3, 0, "3", true, 3));
  EXPECT_FALSE(reply.success);
  EXPECT_EQ(reply.term, 5U);
  EXPECT_EQ(node->Term(), 5U);
  EXPECT_EQ(node->SnapshotIndex(), 0U);
  EXPECT_EQ(node->CommitIndex(), 0U);
  EXPECT_TRUE(machine.Restored().empty());
  EXPECT_FALSE(node->LeaderId().has_value());
  // The stale message left no transfer behind and a current-term chunk is accepted.
  EXPECT_TRUE(node->HandleInstallSnapshot(Args(5, 3, 0, "3", false, 3)).success);
}

TEST_F(RaftInstallTest, InvalidArgsRejectedAndNothingAdopted) {
  struct Case {
    const char* name;
    InstallSnapshotArgs args;
  };
  std::vector<Case> cases;
  cases.push_back({"index 0", Args(4, 0, 0, "1", false, 3)});
  cases.push_back({"index above 2^62", Args(4, kMaxIndex + 1, 0, "1", false, 3)});
  cases.push_back({"index UINT64_MAX", Args(4, UINT64_MAX, 0, "1", false, 3)});
  cases.push_back({"last_included_term 0", Args(4, 5, 0, "1", false, 0)});
  cases.push_back({"last_included_term above term", Args(4, 5, 0, "1", false, 5)});
  cases.push_back({"chunk above 1 MiB", Args(4, 5, 0, std::string(kMiB + 1, '1'), false, 3)});
  cases.push_back({"offset + size overflows", Args(4, 5, UINT64_MAX, "12", false, 3)});
  cases.push_back({"total above the cap", Args(4, 5, kMaxSnapshotBytes - 1, "12", false, 3)});
  cases.push_back({"offset at the cap, one byte", Args(4, 5, kMaxSnapshotBytes, "1", false, 3)});
  cases.push_back({"offset above the cap", Args(4, 5, kMaxSnapshotBytes + 1, "1", true, 3)});
  Machine machine;
  auto node = Fresh("n", machine);
  for (const Case& c : cases) {
    SCOPED_TRACE(c.name);
    InstallSnapshotReply reply = node->HandleInstallSnapshot(c.args);
    EXPECT_FALSE(reply.success);
    EXPECT_EQ(reply.term, 3U);
    EXPECT_EQ(node->Term(), 3U);  // a higher term in a forged message is not adopted
    EXPECT_FALSE(node->LeaderId().has_value());
  }
  EXPECT_EQ(node->SnapshotIndex(), 0U);
  EXPECT_TRUE(machine.Restored().empty());
  // None of that poisoned later transfers.
  EXPECT_TRUE(node->HandleInstallSnapshot(Args(4, 5, 0, "5", false, 3)).success);
  EXPECT_EQ(node->Term(), 4U);
}

TEST_F(RaftInstallTest, BoundaryValuesAreAccepted) {
  Machine machine;
  auto node = Fresh("n", machine);
  // index 2^62, last_included_term == term, a full 1 MiB chunk
  InstallSnapshotReply reply =
      node->HandleInstallSnapshot(Args(4, kMaxIndex, 0, std::string(kMiB, '1'), false, 4));
  EXPECT_TRUE(reply.success);
  EXPECT_EQ(reply.term, 4U);
}

TEST_F(RaftInstallTest, EmptyCompletedSnapshotIsRejected) {
  Machine machine;
  auto node = Fresh("n", machine);
  EXPECT_FALSE(node->HandleInstallSnapshot(Args(3, 5, 0, "", true, 3)).success);
  EXPECT_EQ(node->SnapshotIndex(), 0U);
  EXPECT_TRUE(machine.Restored().empty());
}

TEST_F(RaftInstallTest, HigherTermIsAdoptedAndPersisted) {
  fs::path state = dir_ / "n";
  CraftState(state, 3);
  Machine machine;
  {
    auto node = Open(state, machine);
    InstallSnapshotReply reply = node->HandleInstallSnapshot(Args(7, 4, 0, "12", false, 5));
    EXPECT_TRUE(reply.success);
    EXPECT_EQ(reply.term, 7U);
    EXPECT_EQ(node->Term(), 7U);
    EXPECT_EQ(node->GetRole(), Role::kFollower);
    EXPECT_EQ(node->LeaderId().value_or(-1), 2);
  }
  Machine again;
  auto node = Open(state, again);
  EXPECT_EQ(node->Term(), 7U);
}

// ---------------------------------------------------------------------------------------------
// Receiver: reassembly and install

TEST_F(RaftInstallTest, MultiChunkInstallRestoresOnceAndApplyContinuesAfterIndex) {
  fs::path state = dir_ / "n";
  CraftState(state, 3);
  Machine machine;
  {
    auto node = Open(state, machine);
    node->Start();
    EXPECT_TRUE(node->HandleInstallSnapshot(Args(3, 10, 0, "1", false, 2, "10")).success);
    EXPECT_TRUE(machine.Restored().empty());
    EXPECT_EQ(node->SnapshotIndex(), 0U);
    InstallSnapshotReply reply = node->HandleInstallSnapshot(Args(3, 10, 1, "0", true, 2, "10"));
    EXPECT_TRUE(reply.success);
    EXPECT_EQ(reply.term, 3U);
    // The reply came after the applier finished: no waiting needed.
    EXPECT_EQ(machine.Restored(), (std::vector<std::string>{"10"}));
    EXPECT_EQ(node->SnapshotIndex(), 10U);
    EXPECT_EQ(node->CommitIndex(), 10U);
    EXPECT_EQ(node->LastLogIndex(), 10U);
    SnapshotFile snap = ReadSnap(state);
    EXPECT_EQ(snap.last_index, 10U);
    EXPECT_EQ(snap.last_term, 2U);
    EXPECT_EQ(snap.data, "10");
    AppendEntriesArgs append{3, 2, 10, 2, {{3, "a"}, {3, "b"}}, 12};
    EXPECT_TRUE(node->HandleAppendEntries(append).success);
    EXPECT_TRUE(WaitFor([&] { return machine.AppliedCount() == 2; }, kShort));
    std::this_thread::sleep_for(100ms);
    EXPECT_EQ(machine.Log(), (Applied{{11, "a"}, {12, "b"}}));
    EXPECT_EQ(machine.Restored().size(), 1U);
    EXPECT_FALSE(machine.overlap);
  }
  Machine again;
  auto node = Open(state, again);
  EXPECT_EQ(again.Restored(), (std::vector<std::string>{"10"}));
  EXPECT_EQ(node->SnapshotIndex(), 10U);
  EXPECT_EQ(node->LastLogIndex(), 12U);
  EXPECT_EQ(node->EntryAt(11).value_or(LogEntry{0, ""}).command, "a");
  EXPECT_EQ(node->EntryAt(12).value_or(LogEntry{0, ""}).command, "b");
  EXPECT_EQ(node->Term(), 3U);
}

TEST_F(RaftInstallTest, OutOfOrderDuplicateAndGapChunksRestartTheTransferCleanly) {
  Machine machine;
  auto node = Fresh("n", machine);
  node->Start();
  EXPECT_TRUE(node->HandleInstallSnapshot(Args(3, 8, 0, "12", false, 2, "123456")).success);
  // gap: offset 4 while 2 bytes are buffered; even with done it must not install
  EXPECT_FALSE(node->HandleInstallSnapshot(Args(3, 8, 4, "56", true, 2, "123456")).success);
  EXPECT_TRUE(machine.Restored().empty());
  EXPECT_EQ(node->SnapshotIndex(), 0U);
  // restart at 0, then a duplicate of the middle chunk
  EXPECT_TRUE(node->HandleInstallSnapshot(Args(3, 8, 0, "12", false, 2, "123456")).success);
  EXPECT_TRUE(node->HandleInstallSnapshot(Args(3, 8, 2, "34", false, 2, "123456")).success);
  EXPECT_FALSE(node->HandleInstallSnapshot(Args(3, 8, 2, "34", false, 2, "123456")).success);
  EXPECT_FALSE(
      node->HandleInstallSnapshot(Args(3, 8, 6, "", true, 2, "123456")).success);  // wrong offset
  // a clean transfer from 0 now completes with exactly its own bytes
  EXPECT_TRUE(node->HandleInstallSnapshot(Args(3, 8, 0, "12", false, 2, "123456")).success);
  EXPECT_TRUE(node->HandleInstallSnapshot(Args(3, 8, 2, "34", false, 2, "123456")).success);
  EXPECT_TRUE(node->HandleInstallSnapshot(Args(3, 8, 4, "56", true, 2, "123456")).success);
  EXPECT_EQ(machine.Restored(), (std::vector<std::string>{"123456"}));
  EXPECT_EQ(node->SnapshotIndex(), 8U);
}

TEST_F(RaftInstallTest, ChunkForADifferentTransferMidTransferIsRejected) {
  Machine machine;
  auto node = Fresh("n", machine);
  node->Start();
  EXPECT_TRUE(node->HandleInstallSnapshot(Args(3, 8, 0, "12", false, 2, "123456")).success);
  EXPECT_FALSE(
      node->HandleInstallSnapshot(Args(3, 9, 2, "34", false, 2, "123456")).success);  // other index
  EXPECT_TRUE(node->HandleInstallSnapshot(Args(3, 8, 0, "12", false, 2, "123456")).success);
  EXPECT_FALSE(
      node->HandleInstallSnapshot(Args(3, 8, 2, "34", false, 3, "123456")).success);  // other term
  EXPECT_TRUE(node->HandleInstallSnapshot(Args(3, 8, 0, "12", false, 2, "123456")).success);
  EXPECT_FALSE(node->HandleInstallSnapshot(Args(4, 8, 2, "34", true, 2, "1234"))
                   .success);  // other leader term
  EXPECT_TRUE(machine.Restored().empty());
  EXPECT_EQ(node->SnapshotIndex(), 0U);
  // the new leader's transfer starts at 0 and carries only its own bytes
  EXPECT_TRUE(node->HandleInstallSnapshot(Args(4, 9, 0, "9", true)).success);
  EXPECT_EQ(machine.Restored(), (std::vector<std::string>{"9"}));
  EXPECT_EQ(node->SnapshotIndex(), 9U);
}

TEST_F(RaftInstallTest, OffsetZeroReplacesThePartialTransfer) {
  Machine machine;
  auto node = Fresh("n", machine);
  node->Start();
  EXPECT_TRUE(node->HandleInstallSnapshot(Args(3, 7, 0, "12", false, 2, "125")).success);
  EXPECT_TRUE(node->HandleInstallSnapshot(Args(3, 7, 0, "34", false, 2, "345")).success);
  EXPECT_TRUE(node->HandleInstallSnapshot(Args(3, 7, 2, "5", true, 2, "345")).success);
  EXPECT_EQ(machine.Restored(), (std::vector<std::string>{"345"}));
}

TEST_F(RaftInstallTest, AlreadyCommittedPrefixSucceedsWithoutRestore) {
  fs::path state = dir_ / "n";
  CraftState(state, 3);
  kvstore::WriteSnapshotFile(SnapPath(state), 5, 2, "5");
  CraftLog(state, 5, {});
  Machine machine;
  auto node = Open(state, machine);
  ASSERT_EQ(machine.Restored(), (std::vector<std::string>{"5"}));
  EXPECT_TRUE(node->HandleInstallSnapshot(Args(3, 5, 0, "5", true)).success);
  EXPECT_TRUE(node->HandleInstallSnapshot(Args(3, 3, 0, "3", true)).success);
  EXPECT_EQ(machine.Restored().size(), 1U);
  EXPECT_EQ(node->SnapshotIndex(), 5U);
  EXPECT_EQ(machine.Restored().size(), 1U);
  EXPECT_EQ(node->SnapshotIndex(), 5U);
}

TEST_F(RaftInstallTest, CommittedButNotCompactedPrefixSucceedsWithoutRestore) {
  Machine machine;
  auto node = Fresh("n", machine);
  node->Start();
  AppendEntriesArgs append{3, 2, 0, 0, {{3, "a"}, {3, "b"}, {3, "c"}}, 3};
  EXPECT_TRUE(node->HandleAppendEntries(append).success);
  EXPECT_TRUE(WaitFor([&] { return machine.AppliedCount() == 3; }, kShort));
  EXPECT_TRUE(node->HandleInstallSnapshot(Args(3, 2, 0, "2", true, 3)).success);
  EXPECT_TRUE(node->HandleInstallSnapshot(Args(3, 3, 0, "3", true, 3)).success);
  EXPECT_TRUE(machine.Restored().empty());
  EXPECT_EQ(node->SnapshotIndex(), 0U);
  EXPECT_EQ(node->LastLogIndex(), 3U);
}

TEST_F(RaftInstallTest, InstallingTheSameSnapshotTwiceRestoresOnce) {
  Machine machine;
  auto node = Fresh("n", machine);
  node->Start();
  EXPECT_TRUE(node->HandleInstallSnapshot(Args(3, 10, 0, "10", true)).success);
  EXPECT_TRUE(node->HandleInstallSnapshot(Args(3, 10, 0, "10", true)).success);
  EXPECT_TRUE(node->HandleInstallSnapshot(Args(3, 9, 0, "9", true)).success);
  EXPECT_EQ(machine.Restored(), (std::vector<std::string>{"10"}));
}

TEST_F(RaftInstallTest, LogWithMatchingEntryAtIndexKeepsTheTail) {
  Entries log{{1, "e1"}, {2, "e2"}, {2, "e3"}, {2, "e4"}, {3, "e5"}};
  auto node = InstalledOverLog(log, 3, 2);
  EXPECT_EQ(node->SnapshotIndex(), 3U);
  EXPECT_EQ(node->CommitIndex(), 3U);
  EXPECT_EQ(node->LastLogIndex(), 5U);
  EXPECT_EQ(node->EntryAt(4).value_or(LogEntry{0, ""}).command, "e4");
  EXPECT_EQ(node->EntryAt(5).value_or(LogEntry{0, ""}).command, "e5");
  EXPECT_FALSE(node->EntryAt(3).has_value());
  std::this_thread::sleep_for(100ms);
  EXPECT_EQ(machines_.back().AppliedCount(), 0U);  // the tail is uncommitted
  EXPECT_EQ(machines_.back().Restored(), (std::vector<std::string>{"3"}));
  node->Stop();
  Machine again;
  auto reopened = Open(last_state_, again);
  EXPECT_EQ(reopened->SnapshotIndex(), 3U);
  EXPECT_EQ(reopened->LastLogIndex(), 5U);
  EXPECT_EQ(reopened->EntryAt(5).value_or(LogEntry{0, ""}).command, "e5");
}

TEST_F(RaftInstallTest, LogWithMismatchingTermAtIndexIsDiscarded) {
  Entries log{{1, "e1"}, {2, "e2"}, {2, "e3"}, {2, "e4"}, {3, "e5"}};
  auto node = InstalledOverLog(log, 3, 3);  // entry 3 has term 2
  EXPECT_EQ(node->SnapshotIndex(), 3U);
  EXPECT_EQ(node->LastLogIndex(), 3U);
  EXPECT_FALSE(node->EntryAt(4).has_value());
  node->Stop();
  Machine again;
  auto reopened = Open(last_state_, again);
  EXPECT_EQ(reopened->SnapshotIndex(), 3U);
  EXPECT_EQ(reopened->LastLogIndex(), 3U);
}

TEST_F(RaftInstallTest, ShorterLogIsDiscarded) {
  auto node = InstalledOverLog({{1, "e1"}, {2, "e2"}}, 5, 2);
  EXPECT_EQ(node->SnapshotIndex(), 5U);
  EXPECT_EQ(node->CommitIndex(), 5U);
  EXPECT_EQ(node->LastLogIndex(), 5U);
  EXPECT_FALSE(node->EntryAt(2).has_value());
  EXPECT_FALSE(node->EntryAt(6).has_value());
}

TEST_F(RaftInstallTest, MissingRestoreHookRepliesFalseAndChangesNothing) {
  fs::path state = dir_ / "n";
  CraftState(state, 3);
  Machine machine;
  RaftConfig config{300ms, 600ms, 50ms};
  RaftNode node(1, {2, 3}, null_net_, state, config, machine.Apply(), machine.Hooks(false));
  node.Start();
  EXPECT_FALSE(node.HandleInstallSnapshot(Args(3, 5, 0, "5", true)).success);
  EXPECT_EQ(node.SnapshotIndex(), 0U);
  EXPECT_EQ(node.CommitIndex(), 0U);
  EXPECT_FALSE(fs::exists(SnapPath(state)));
  RaftNode bare(1, {2, 3}, null_net_, dir_ / "bare", config, {}, {});
  bare.Start();
  EXPECT_FALSE(bare.HandleInstallSnapshot(Args(3, 5, 0, "5", true)).success);
  EXPECT_EQ(bare.SnapshotIndex(), 0U);
}

TEST_F(RaftInstallTest, ReplyComesOnlyAfterTheApplierFinishedRestoring) {
  Machine machine;
  machine.restore_delay = 150ms;
  auto node = Fresh("n", machine);
  node->Start();
  EXPECT_TRUE(node->HandleInstallSnapshot(Args(3, 10, 0, "10", true)).success);
  EXPECT_EQ(machine.restore_finished.load(), 1);
  EXPECT_EQ(node->SnapshotIndex(), 10U);
  EXPECT_EQ(node->CommitIndex(), 10U);
}

TEST_F(RaftInstallTest, InstallWaitsForTheApplyInFlightAndNeverOverlapsIt) {
  Machine machine;
  machine.gate = true;
  auto node = Fresh("n", machine);
  node->Start();
  std::atomic<bool> returned{false};
  std::atomic<bool> success{false};
  Joiner rpc;
  struct Release {
    Machine& machine;
    ~Release() { machine.gate = false; }
  } release{machine};
  AppendEntriesArgs append{3, 2, 0, 0, {{3, "a"}, {3, "b"}, {3, "c"}}, 3};
  EXPECT_TRUE(node->HandleAppendEntries(append).success);
  ASSERT_TRUE(WaitFor([&] { return machine.in_apply.load(); }, kShort));
  rpc.thread = std::thread([&] {
    success = node->HandleInstallSnapshot(Args(3, 10, 0, "10", true, 3)).success;
    returned = true;
  });
  std::this_thread::sleep_for(250ms);
  EXPECT_FALSE(returned.load()) << "install returned while an apply was in flight";
  EXPECT_TRUE(machine.Restored().empty()) << "restore ran concurrently with apply";
  machine.gate = false;
  EXPECT_TRUE(WaitFor([&] { return returned.load(); }, kShort));
  rpc.thread.join();
  EXPECT_TRUE(success.load());
  EXPECT_FALSE(machine.overlap.load());
  EXPECT_EQ(machine.Restored(), (std::vector<std::string>{"10"}));
  for (const auto& applied : machine.Log()) {
    EXPECT_LE(applied.first, 3U);
  }
  EXPECT_EQ(node->SnapshotIndex(), 10U);
  EXPECT_EQ(node->CommitIndex(), 10U);
  EXPECT_EQ(node->LastLogIndex(), 10U);
}

TEST_F(RaftInstallTest, StopWhileAnInstallIsPendingReturnsPromptly) {
  Machine machine;
  machine.gate = true;
  auto node = Fresh("n", machine);
  node->Start();
  std::atomic<bool> returned{false};
  std::atomic<bool> stopped{false};
  std::atomic<int64_t> stop_ms{0};
  Joiner rpc;
  Joiner stopper;
  struct Release {
    Machine& machine;
    ~Release() { machine.gate = false; }
  } release{machine};
  AppendEntriesArgs append{3, 2, 0, 0, {{3, "a"}, {3, "b"}, {3, "c"}}, 3};
  EXPECT_TRUE(node->HandleAppendEntries(append).success);
  ASSERT_TRUE(WaitFor([&] { return machine.in_apply.load(); }, kShort));
  rpc.thread = std::thread([&] {
    node->HandleInstallSnapshot(Args(3, 10, 0, "10", true, 3));
    returned = true;
  });
  std::this_thread::sleep_for(150ms);
  EXPECT_FALSE(returned.load()) << "install must be pending behind the blocked apply";
  stopper.thread = std::thread([&] {
    auto start = Clock::now();
    node->Stop();
    stop_ms = std::chrono::duration_cast<std::chrono::milliseconds>(Clock::now() - start).count();
    stopped = true;
  });
  std::this_thread::sleep_for(50ms);
  machine.gate = false;
  EXPECT_TRUE(WaitFor([&] { return returned.load(); }, kShort));
  EXPECT_TRUE(WaitFor([&] { return stopped.load(); }, kShort));
  EXPECT_LT(stop_ms.load(), 2000);
  auto start = Clock::now();
  EXPECT_FALSE(node->HandleInstallSnapshot(Args(3, 11, 0, "11", true, 3)).success);
  EXPECT_LT(Clock::now() - start, 1s);
}

// ---------------------------------------------------------------------------------------------
// Receiver: total size and checksum

TEST_F(RaftInstallTest, MissingOrZeroTotalSizeIsRejected) {
  Machine machine;
  auto node = Fresh("n", machine);
  node->Start();
  InstallSnapshotArgs partial = Args(3, 8, 0, "12", false, 2, "1234");
  partial.total_size = 0;
  EXPECT_FALSE(node->HandleInstallSnapshot(partial).success);
  InstallSnapshotArgs whole = Args(3, 8, 0, "12", true);
  whole.total_size = 0;
  EXPECT_FALSE(node->HandleInstallSnapshot(whole).success);
  EXPECT_TRUE(machine.Restored().empty());
  EXPECT_EQ(node->SnapshotIndex(), 0U);
  EXPECT_TRUE(node->HandleInstallSnapshot(Args(3, 8, 0, "12", true)).success);
  EXPECT_EQ(machine.Restored(), (std::vector<std::string>{"12"}));
}

TEST_F(RaftInstallTest, TotalSizeAboveTheCapIsRejectedAndTheCapItselfIsAccepted) {
  Machine machine;
  auto node = Fresh("n", machine);
  node->Start();
  InstallSnapshotArgs partial = Args(3, 8, 0, "12", false);
  partial.total_size = kMaxSnapshotBytes + 1;
  EXPECT_FALSE(node->HandleInstallSnapshot(partial).success);
  InstallSnapshotArgs whole = Args(3, 8, 0, "12", true);
  whole.total_size = kMaxSnapshotBytes + 1;
  EXPECT_FALSE(node->HandleInstallSnapshot(whole).success);
  EXPECT_TRUE(machine.Restored().empty());
  partial.total_size = kMaxSnapshotBytes;
  EXPECT_TRUE(node->HandleInstallSnapshot(partial).success);
}

TEST_F(RaftInstallTest, ChunkReachingPastTheTotalSizeIsRejected) {
  Machine machine;
  auto node = Fresh("n", machine);
  node->Start();
  InstallSnapshotArgs first = Args(3, 8, 0, "1234", false, 2, "123");
  EXPECT_FALSE(node->HandleInstallSnapshot(first).success);  // 4 bytes of a 3 byte snapshot
  EXPECT_TRUE(node->HandleInstallSnapshot(Args(3, 8, 0, "12", false, 2, "1234")).success);
  EXPECT_FALSE(node->HandleInstallSnapshot(Args(3, 8, 2, "345", true, 2, "1234")).success);
  EXPECT_TRUE(machine.Restored().empty());
  EXPECT_EQ(node->SnapshotIndex(), 0U);
  EXPECT_EQ(node->CommitIndex(), 0U);
}

TEST_F(RaftInstallTest, LaterChunkWithDifferentTotalOrCrcIsRejected) {
  Machine machine;
  auto node = Fresh("n", machine);
  node->Start();
  const std::string whole = "123456";
  EXPECT_TRUE(node->HandleInstallSnapshot(Part(3, 2, 8, whole, 0, 2)).success);
  InstallSnapshotArgs other_total = Part(3, 2, 8, whole, 2, 2);
  other_total.total_size += 1;
  EXPECT_FALSE(node->HandleInstallSnapshot(other_total).success);
  EXPECT_TRUE(node->HandleInstallSnapshot(Part(3, 2, 8, whole, 0, 2)).success);
  InstallSnapshotArgs other_crc = Part(3, 2, 8, whole, 2, 2);
  other_crc.data_crc ^= 1U;
  EXPECT_FALSE(node->HandleInstallSnapshot(other_crc).success);
  EXPECT_TRUE(machine.Restored().empty());
  // the untouched stream still completes
  EXPECT_TRUE(node->HandleInstallSnapshot(Part(3, 2, 8, whole, 0, 2)).success);
  EXPECT_TRUE(node->HandleInstallSnapshot(Part(3, 2, 8, whole, 2, 2)).success);
  EXPECT_TRUE(node->HandleInstallSnapshot(Part(3, 2, 8, whole, 4, 2)).success);
  EXPECT_EQ(machine.Restored(), (std::vector<std::string>{"123456"}));
}

TEST_F(RaftInstallTest, WrongSizeOrCrcAtDoneInstallsNothingAndDropsTheTransfer) {
  for (int variant = 0; variant < 2; ++variant) {
    SCOPED_TRACE(variant);
    fs::path state = dir_ / ("n" + std::to_string(variant));
    CraftState(state, 3);
    Machine machine;
    auto node = Open(state, machine);
    node->Start();
    const std::string whole = "1234";
    auto lie = [&](InstallSnapshotArgs args) {
      if (variant == 0) {
        args.total_size = whole.size() + 1;  // the stream delivers 4 bytes of a claimed 5
      } else {
        args.data_crc ^= 0xDEADBEEFU;
      }
      return args;
    };
    EXPECT_TRUE(node->HandleInstallSnapshot(lie(Part(3, 2, 8, whole, 0, 2))).success);
    InstallSnapshotArgs last = lie(Part(3, 2, 8, whole, 2, 2));
    ASSERT_TRUE(last.done);
    EXPECT_FALSE(node->HandleInstallSnapshot(last).success);
    EXPECT_TRUE(machine.Restored().empty());
    EXPECT_EQ(node->SnapshotIndex(), 0U);
    EXPECT_EQ(node->CommitIndex(), 0U);
    EXPECT_FALSE(fs::exists(SnapPath(state)));
    // the transfer is gone: its next chunk has nothing to continue
    EXPECT_FALSE(node->HandleInstallSnapshot(Part(3, 2, 8, whole, 2, 2)).success);
    // a fresh transfer from offset 0 succeeds
    EXPECT_TRUE(node->HandleInstallSnapshot(Part(3, 2, 8, whole, 0, 2)).success);
    EXPECT_TRUE(node->HandleInstallSnapshot(Part(3, 2, 8, whole, 2, 2)).success);
    EXPECT_EQ(machine.Restored(), (std::vector<std::string>{"1234"}));
    EXPECT_EQ(node->SnapshotIndex(), 8U);
  }
}

TEST_F(RaftInstallTest, GarbledByteInjectedAtTheBufferEndIsCaughtAtDone) {
  Machine machine;
  auto node = Fresh("n", machine);
  node->Start();
  const std::string whole = "1234";
  EXPECT_TRUE(node->HandleInstallSnapshot(Part(3, 2, 8, whole, 0, 2)).success);
  // A second sender speaking for the same leader appends its own bytes at offset == buffer.size().
  InstallSnapshotArgs injected = Part(3, 2, 8, whole, 2, 2);
  injected.data = "3X";
  EXPECT_FALSE(node->HandleInstallSnapshot(injected).success);
  EXPECT_TRUE(machine.Restored().empty());
  EXPECT_EQ(node->SnapshotIndex(), 0U);
  EXPECT_EQ(node->CommitIndex(), 0U);
}

// ---------------------------------------------------------------------------------------------
// Receiver: one leader per term, stale chunks

TEST_F(RaftInstallTest, ChunkFromAnotherLeaderAtTheSameTermLeavesTheTransferAlone) {
  Machine machine;
  auto node = Fresh("n", machine);
  node->Start();
  const std::string whole = "1234";
  EXPECT_TRUE(node->HandleInstallSnapshot(Part(3, 2, 8, whole, 0, 2)).success);
  // leader 3 tries to continue the stream, to restart it, and to start another snapshot
  EXPECT_FALSE(node->HandleInstallSnapshot(Part(3, 3, 8, whole, 2, 2)).success);
  EXPECT_FALSE(node->HandleInstallSnapshot(Part(3, 3, 8, "9999", 0, 2)).success);
  EXPECT_FALSE(node->HandleInstallSnapshot(Part(3, 3, 9, "9999", 0, 4)).success);
  EXPECT_TRUE(machine.Restored().empty());
  EXPECT_EQ(node->LeaderId().value_or(-1), 2);
  // the legitimate leader's next chunk still lands on its untouched buffer
  EXPECT_TRUE(node->HandleInstallSnapshot(Part(3, 2, 8, whole, 2, 2)).success);
  EXPECT_EQ(machine.Restored(), (std::vector<std::string>{"1234"}));
  EXPECT_EQ(node->SnapshotIndex(), 8U);
}

TEST_F(RaftInstallTest, SameTermInstallFromAnotherLeaderThanTheKnownOneChangesNothing) {
  fs::path state = dir_ / "n";
  CraftState(state, 3);
  Machine machine;
  auto node = OpenFast(state, machine);
  node->Start();
  ASSERT_TRUE(node->HandleAppendEntries({3, 2, 0, 0, {}, 0}).success);
  ASSERT_EQ(node->LeaderId().value_or(-1), 2);
  // leader 3 never reaches the follower's timer: the node still pre-votes on its own schedule
  bool all_rejected = true;
  auto start = Clock::now();
  while (Clock::now() - start < 2s && vote_net_.votes.load() == 0) {
    if (node->HandleInstallSnapshot(Part(3, 3, 10, "10", 0, 1)).success) {
      all_rejected = false;
    }
    std::this_thread::sleep_for(10ms);
  }
  EXPECT_TRUE(all_rejected);
  EXPECT_GT(vote_net_.votes.load(), 0) << "the other leader's chunks reset the election deadline";
  EXPECT_EQ(node->LeaderId().value_or(-1), 2);
  EXPECT_EQ(node->SnapshotIndex(), 0U);
  EXPECT_EQ(node->CommitIndex(), 0U);
  EXPECT_FALSE(node->HandleInstallSnapshot(Part(3, 3, 10, "10", 0, 2)).success);
  EXPECT_TRUE(machine.Restored().empty());
}

TEST_F(RaftInstallTest, UnknownLeaderIsAcceptedAndRecordedAndATermChangeAllowsAnother) {
  Machine machine;
  auto node = Fresh("n", machine);
  ASSERT_FALSE(node->LeaderId().has_value());
  EXPECT_TRUE(node->HandleInstallSnapshot(Part(3, 2, 8, "1234", 0, 2)).success);
  EXPECT_EQ(node->LeaderId().value_or(-1), 2);
  InstallSnapshotArgs next_leader = Part(4, 3, 8, "1234", 0, 2);
  EXPECT_TRUE(node->HandleInstallSnapshot(next_leader).success);
  EXPECT_EQ(node->LeaderId().value_or(-1), 3);
  EXPECT_EQ(node->Term(), 4U);
}

TEST_F(RaftInstallTest, StaleChunkDoesNotResetTheElectionDeadline) {
  fs::path state = dir_ / "n";
  CraftState(state, 3);
  Machine machine;
  auto node = OpenFast(state, machine);
  node->Start();
  ASSERT_TRUE(node->HandleAppendEntries({3, 2, 0, 0, {{3, "a"}, {3, "b"}, {3, "c"}}, 3}).success);
  ASSERT_TRUE(WaitFor([&] { return machine.AppliedCount() == 3; }, kShort));
  bool all_ok = true;
  auto start = Clock::now();
  while (Clock::now() - start < 2s && vote_net_.votes.load() == 0) {
    if (!node->HandleInstallSnapshot(Args(3, 2, 0, "2", true, 3)).success) {
      all_ok = false;
    }
    std::this_thread::sleep_for(10ms);
  }
  EXPECT_TRUE(all_ok);
  EXPECT_GT(vote_net_.votes.load(), 0) << "stale chunks kept the election timer from firing";
  EXPECT_TRUE(machine.Restored().empty());
  EXPECT_EQ(node->SnapshotIndex(), 0U);
}

TEST_F(RaftInstallTest, StaleChunkDoesNotClearAPartialTransferOfAnotherIndex) {
  Machine machine;
  auto node = Fresh("n", machine);
  node->Start();
  ASSERT_TRUE(node->HandleAppendEntries({3, 2, 0, 0, {{3, "a"}, {3, "b"}, {3, "c"}}, 3}).success);
  ASSERT_TRUE(WaitFor([&] { return machine.AppliedCount() == 3; }, kShort));
  const std::string whole = "1234";
  EXPECT_TRUE(node->HandleInstallSnapshot(Part(3, 2, 10, whole, 0, 2)).success);
  EXPECT_TRUE(node->HandleInstallSnapshot(Args(3, 2, 0, "2", true, 3)).success);  // same leader
  node->HandleInstallSnapshot(Part(3, 3, 1, "1", 0, 1));                          // other leader
  EXPECT_TRUE(machine.Restored().empty());
  EXPECT_TRUE(node->HandleInstallSnapshot(Part(3, 2, 10, whole, 2, 2)).success);
  EXPECT_EQ(machine.Restored(), (std::vector<std::string>{"1234"}));
  EXPECT_EQ(node->SnapshotIndex(), 10U);
}

TEST_F(RaftInstallTest, ChunkOfATransferThatBecameStaleIsAcknowledgedWithoutInstalling) {
  Machine machine;
  auto node = Fresh("n", machine);
  node->Start();
  const std::string whole = "123";
  EXPECT_TRUE(node->HandleInstallSnapshot(Part(3, 2, 3, whole, 0, 2)).success);
  ASSERT_TRUE(node->HandleAppendEntries({3, 2, 0, 0, {{3, "a"}, {3, "b"}, {3, "c"}}, 3}).success);
  ASSERT_TRUE(WaitFor([&] { return machine.AppliedCount() == 3; }, kShort));
  // the buffer is for the now-stale index 3: this chunk may drop it, but must never install it
  EXPECT_TRUE(node->HandleInstallSnapshot(Part(3, 2, 3, whole, 2, 1)).success);
  EXPECT_TRUE(machine.Restored().empty());
  EXPECT_EQ(node->SnapshotIndex(), 0U);
  EXPECT_EQ(node->LastLogIndex(), 3U);
}

// ---------------------------------------------------------------------------------------------
// Receiver: an install racing a commit, a throwing restore

class RaftInstallRaceTest : public RaftInstallTest {
 protected:
  // Installs `index` over `log` with a slow restore while a legitimate leader's heartbeat commits
  // the whole log. Returns once both finished.
  std::unique_ptr<RaftNode> InstallWhileCommitting(const Entries& log, uint64_t index,
                                                   uint64_t index_term) {
    fs::path state = dir_ / "race";
    CraftState(state, 3);
    CraftLog(state, std::nullopt, log);
    Machine& machine = machines_.emplace_back();
    machine.restore_delay = 400ms;
    auto node = Open(state, machine);
    node->Start();
    std::atomic<bool> installed{false};
    Joiner rpc;
    rpc.thread = std::thread([&] {
      installed =
          node->HandleInstallSnapshot(Args(3, index, 0, std::to_string(index), true, index_term))
              .success;
    });
    EXPECT_TRUE(WaitFor([&] { return machine.busy.load(); }, kShort)) << "restore never started";
    AppendEntriesArgs heartbeat{3, 2, log.size(), log.back().term, {}, log.size()};
    EXPECT_TRUE(node->HandleAppendEntries(heartbeat).success);
    rpc.thread.join();
    EXPECT_TRUE(installed.load());
    return node;
  }
};

TEST_F(RaftInstallRaceTest, CommitRaisedDuringRestoreNeverExceedsTheClearedLog) {
  // entry 2 has term 1 but the snapshot claims term 2 at index 2: the whole log is discarded
  auto node = InstallWhileCommitting({{1, "e1"}, {1, "e2"}, {2, "e3"}}, 2, 2);
  EXPECT_EQ(node->SnapshotIndex(), 2U);
  EXPECT_EQ(node->LastLogIndex(), 2U);
  EXPECT_EQ(node->CommitIndex(), 2U);
  EXPECT_FALSE(node->EntryAt(3).has_value());
  std::this_thread::sleep_for(100ms);
  EXPECT_LE(node->CommitIndex(), node->LastLogIndex());
  EXPECT_EQ(machines_.back().AppliedCount(), 0U);
}

TEST_F(RaftInstallRaceTest, CommitRaisedDuringRestoreKeepsAMatchingTail) {
  auto node = InstallWhileCommitting({{1, "e1"}, {2, "e2"}, {2, "e3"}, {2, "e4"}}, 2, 2);
  EXPECT_EQ(node->SnapshotIndex(), 2U);
  EXPECT_EQ(node->LastLogIndex(), 4U);
  EXPECT_EQ(node->CommitIndex(), 4U);
  EXPECT_LE(node->CommitIndex(), node->LastLogIndex());
  EXPECT_TRUE(WaitFor([&] { return machines_.back().AppliedCount() == 2; }, kShort));
  EXPECT_EQ(machines_.back().Log(), (Applied{{3, "e3"}, {4, "e4"}}));
  EXPECT_FALSE(machines_.back().overlap.load());
}

TEST_F(RaftInstallTest, ThrowingRestoreRepliesFalseLeavesTheNodeUntouchedAndAllowsTheNextInstall) {
  fs::path state = dir_ / "n";
  CraftState(state, 3);
  kvstore::WriteSnapshotFile(SnapPath(state), 5, 2, "5");
  CraftLog(state, 5, {{3, "e6"}, {3, "e7"}});
  Machine machine;
  auto node = Open(state, machine);
  node->Start();
  ASSERT_EQ(machine.Restored(), (std::vector<std::string>{"5"}));
  uint64_t commit = node->CommitIndex();
  machine.restore_throws = true;
  EXPECT_FALSE(node->HandleInstallSnapshot(Args(3, 9, 0, "9", true, 3)).success);
  EXPECT_EQ(node->SnapshotIndex(), 5U);
  EXPECT_EQ(node->CommitIndex(), commit);
  EXPECT_EQ(node->LastLogIndex(), 7U);
  EXPECT_EQ(node->EntryAt(7).value_or(LogEntry{0, ""}).command, "e7");
  SnapshotFile snap = ReadSnap(state);
  EXPECT_EQ(snap.last_index, 5U);
  EXPECT_EQ(snap.data, "5");
  EXPECT_EQ(machine.Restored(), (std::vector<std::string>{"5"}));
  // install_active_ was cleared: a valid transfer goes through once restore works again
  machine.restore_throws = false;
  EXPECT_TRUE(node->HandleInstallSnapshot(Args(3, 9, 0, "9", true, 3)).success);
  EXPECT_EQ(node->SnapshotIndex(), 9U);
  EXPECT_EQ(node->CommitIndex(), 9U);
  EXPECT_EQ(ReadSnap(state).last_index, 9U);
  EXPECT_EQ(machine.Restored(), (std::vector<std::string>{"5", "9"}));
}

// Runs in a death-test child: today the failed file write terminates the process.
class RaftInstallWriteFailureTest : public RaftInstallTest {
 protected:
  void Scenario() {
    fs::path state = dir_ / "n";
    CraftState(state, 3);
    kvstore::WriteSnapshotFile(SnapPath(state), 5, 2, "5");
    CraftLog(state, 5, {{3, "e6"}, {3, "e7"}});
    Machine machine;
    auto node = Open(state, machine);
    node->Start();
    ASSERT_EQ(machine.Count(), 5U);
    ASSERT_EQ(node->CommitIndex(), 5U);
    const std::string whole = SnapData(9, 8);
    fs::path tmp = SnapPath(state).string() + ".tmp";
    fs::create_directory(tmp);  // the snapshot file write cannot succeed
    ASSERT_TRUE(node->HandleInstallSnapshot(Part(3, 2, 9, whole, 0, 4)).success);
    EXPECT_FALSE(node->HandleInstallSnapshot(Part(3, 2, 9, whole, 4, whole.size() - 4)).success);
    EXPECT_EQ(machine.Count(), 5U);  // the in-memory store matches the durable state
    EXPECT_EQ(node->CommitIndex(), 5U);
    EXPECT_EQ(node->SnapshotIndex(), 5U);
    EXPECT_EQ(ReadSnap(state).last_index, 5U);
    // last_applied is still 5: the next committed entries are 6 and 7, applied exactly once
    AppendEntriesArgs append{3, 2, 5, 2, {{3, "e6"}, {3, "e7"}}, 7};
    EXPECT_TRUE(node->HandleAppendEntries(append).success);
    EXPECT_TRUE(WaitFor([&] { return machine.AppliedCount() == 2; }));
    EXPECT_EQ(machine.Log(), (Applied{{6, "e6"}, {7, "e7"}}));
    fs::remove(tmp);
    EXPECT_TRUE(node->HandleInstallSnapshot(Part(3, 2, 9, whole, 0, 4)).success);
    EXPECT_TRUE(node->HandleInstallSnapshot(Part(3, 2, 9, whole, 4, whole.size() - 4)).success);
    EXPECT_EQ(machine.Count(), 9U);
    EXPECT_EQ(node->CommitIndex(), 9U);
    EXPECT_EQ(node->SnapshotIndex(), 9U);
    EXPECT_EQ(ReadSnap(state).last_index, 9U);
  }
};

TEST_F(RaftInstallWriteFailureTest, FailedSnapshotFileWriteRepliesFalseAndKeepsStateAndStore) {
  GTEST_FLAG_SET(death_test_style, "threadsafe");
  EXPECT_EXIT(
      {
        Scenario();
        _exit(static_cast<int>(HasFailure()));
      },
      ::testing::ExitedWithCode(0), "");
}

TEST_F(RaftInstallTest, WrongCrcOnTheFinalChunkIsRejectedThenAFreshTransferInstalls) {
  Machine machine;
  auto node = Fresh("n", machine);
  node->Start();
  const std::string whole = SnapData(7, 20);
  auto bad = [&](std::size_t offset, std::size_t len) {
    InstallSnapshotArgs args = Part(3, 2, 8, whole, offset, len);
    args.data_crc ^= 0x1U;
    return args;
  };
  EXPECT_TRUE(node->HandleInstallSnapshot(bad(0, 10)).success);
  EXPECT_TRUE(node->HandleInstallSnapshot(bad(10, 10)).success);
  EXPECT_FALSE(node->HandleInstallSnapshot(bad(20, whole.size() - 20)).success);
  EXPECT_TRUE(machine.Restored().empty());
  EXPECT_EQ(node->CommitIndex(), 0U);
  // the incoming state is gone: a continuation has nothing to attach to
  EXPECT_FALSE(node->HandleInstallSnapshot(Part(3, 2, 8, whole, 10, 10)).success);
  // and a fresh transfer from offset 0 is accepted at once and installs
  EXPECT_TRUE(node->HandleInstallSnapshot(Part(3, 2, 8, whole, 0, 10)).success);
  EXPECT_TRUE(node->HandleInstallSnapshot(Part(3, 2, 8, whole, 10, whole.size() - 10)).success);
  EXPECT_EQ(machine.Restored(), (std::vector<std::string>{whole}));
  EXPECT_EQ(node->SnapshotIndex(), 8U);
}

// ---------------------------------------------------------------------------------------------
// Forged input

// Random InstallSnapshotArgs against a node. Invariants: commit <= last log index, snapshot and
// commit and term never decrease, committed entries above the snapshot never change.
void Fuzz(RaftNode& node, uint64_t seed, const Entries& committed) {
  std::mt19937_64 rng(seed);
  const std::vector<uint64_t> offsets{0,
                                      0,
                                      0,
                                      1,
                                      2,
                                      3,
                                      5,
                                      8,
                                      kMaxSnapshotBytes - 1,
                                      kMaxSnapshotBytes,
                                      kMaxSnapshotBytes + 1,
                                      UINT64_MAX};
  uint64_t snapshot = node.SnapshotIndex();
  uint64_t commit = node.CommitIndex();
  uint64_t term = node.Term();
  for (int iteration = 0; iteration < 4000; ++iteration) {
    uint64_t t = node.Term();
    uint64_t pick = rng() % 20;
    if (pick == 0 && t > 0) {
      t -= 1;
    } else if (pick == 1) {
      t += 1;
    }
    uint64_t index = rng() % 45;
    if (rng() % 40 == 0) {
      index = kMaxIndex + 1 + rng() % 2;
    }
    uint64_t offset = offsets[rng() % offsets.size()];
    std::size_t size = rng() % 5;
    if (rng() % 500 == 0) {
      size = kMiB + 1;
    }
    std::string data;
    for (std::size_t i = 0; i < size; ++i) {
      data.push_back(static_cast<char>('1' + rng() % 9));
    }
    InstallSnapshotArgs args{t, 2, index, rng() % (t + 2), offset, std::move(data), rng() % 2 == 0};
    args.total_size = offset + args.data.size();  // exact for a single chunk, a lie otherwise
    if (rng() % 3 == 0) {
      args.total_size += rng() % 3;
    }
    args.data_crc = kvstore::Crc32(args.data);
    if (rng() % 4 == 0) {
      args.data_crc = static_cast<uint32_t>(rng());
    }
    InstallSnapshotReply reply = node.HandleInstallSnapshot(args);
    EXPECT_GE(reply.term, term);
    uint64_t now_snapshot = node.SnapshotIndex();
    uint64_t now_commit = node.CommitIndex();
    ASSERT_LE(now_commit, node.LastLogIndex()) << "iteration " << iteration;
    ASSERT_LE(now_snapshot, now_commit) << "iteration " << iteration;
    ASSERT_GE(now_snapshot, snapshot) << "iteration " << iteration;
    ASSERT_GE(now_commit, commit) << "iteration " << iteration;
    ASSERT_GE(node.Term(), term) << "iteration " << iteration;
    for (uint64_t i = now_snapshot + 1; i <= std::min<uint64_t>(now_commit, committed.size());
         ++i) {
      const LogEntry& want = committed[static_cast<std::size_t>(i - 1)];
      LogEntry got = node.EntryAt(i).value_or(LogEntry{0, "missing"});
      ASSERT_EQ(got.term, want.term) << "entry " << i;
      ASSERT_EQ(got.command, want.command) << "entry " << i;
    }
    snapshot = now_snapshot;
    commit = now_commit;
    term = node.Term();
  }
  // The node still installs a valid snapshot afterwards.
  uint64_t final_term = node.Term() + 1;
  EXPECT_TRUE(node.HandleInstallSnapshot(Args(final_term, 50, 0, "50", true, 1)).success);
  EXPECT_EQ(node.SnapshotIndex(), 50U);
}

TEST_F(RaftInstallTest, ForgedInstallSnapshotFuzzOnUncompactedNode) {
  Machine machine;
  auto node = Fresh("n", machine);
  node->Start();
  Entries entries;
  for (uint64_t i = 1; i <= 6; ++i) {
    entries.push_back({3, "e" + std::to_string(i)});
  }
  AppendEntriesArgs append{3, 2, 0, 0, entries, 4};
  ASSERT_TRUE(node->HandleAppendEntries(append).success);
  ASSERT_TRUE(WaitFor([&] { return machine.AppliedCount() == 4; }, kShort));
  Fuzz(*node, 1, entries);
}

TEST_F(RaftInstallTest, ForgedInstallSnapshotFuzzOnCompactedNode) {
  fs::path state = dir_ / "n";
  CraftState(state, 3);
  kvstore::WriteSnapshotFile(SnapPath(state), 5, 2, "5");
  CraftLog(state, 5, {{3, "e6"}, {3, "e7"}, {3, "e8"}});
  Machine machine;
  auto node = Open(state, machine);
  node->Start();
  Fuzz(*node, 2, {});
}

// ---------------------------------------------------------------------------------------------
// Leader and cluster

// Forwards to the fake network, records every call, and can delay or fail InstallSnapshot.
class ProbeTransport : public kvstore::Transport {
 public:
  struct Install {
    int peer;
    uint64_t index;
    uint64_t offset;
    bool done;
    Clock::time_point at;
  };
  struct Beat {
    int peer;
    Clock::time_point at;
  };
  explicit ProbeTransport(kvstore::Transport& inner) : inner_(inner) {}
  std::optional<kvstore::RequestVoteReply> RequestVote(int peer,
                                                       const RequestVoteArgs& args) override {
    return inner_.RequestVote(peer, args);
  }
  std::optional<AppendEntriesReply> AppendEntries(int peer,
                                                  const AppendEntriesArgs& args) override {
    {
      std::lock_guard<std::mutex> lock(mutex_);
      beats_.push_back({peer, Clock::now()});
    }
    return inner_.AppendEntries(peer, args);
  }
  std::optional<InstallSnapshotReply> InstallSnapshot(int peer,
                                                      const InstallSnapshotArgs& args) override {
    {
      std::lock_guard<std::mutex> lock(mutex_);
      installs_.push_back({peer, args.last_included_index, args.offset, args.done, Clock::now()});
    }
    std::this_thread::sleep_for(std::chrono::milliseconds(delay_ms.load()));
    if (fail.load()) {
      return std::nullopt;
    }
    if (forge.load() && args.done) {
      return InstallSnapshotReply{args.term, true};  // a success the follower never gave
    }
    return inner_.InstallSnapshot(peer, args);
  }
  std::vector<Install> Installs() {
    std::lock_guard<std::mutex> lock(mutex_);
    return installs_;
  }
  std::size_t InstallsTo(int peer) {
    std::size_t count = 0;
    for (const Install& install : Installs()) {
      if (install.peer == peer) {
        ++count;
      }
    }
    return count;
  }
  bool SawDone() {
    for (const Install& install : Installs()) {
      if (install.done) {
        return true;
      }
    }
    return false;
  }
  std::vector<Beat> Beats() {
    std::lock_guard<std::mutex> lock(mutex_);
    return beats_;
  }
  std::atomic<int> delay_ms{0};
  std::atomic<bool> fail{false};
  std::atomic<bool> forge{false};

 private:
  kvstore::Transport& inner_;
  std::mutex mutex_;
  std::vector<Install> installs_;
  std::vector<Beat> beats_;
};

constexpr std::size_t kPad = 300;  // snapshot data is 3 + kPad bytes: 19 chunks of 16

class SnapCluster {
 public:
  using Prepare = std::function<void(int, const fs::path&)>;
  // NOLINTNEXTLINE(bugprone-easily-swappable-parameters): (threshold, pad) are distinct
  SnapCluster(fs::path dir, uint64_t threshold, std::size_t pad, const Prepare& prepare = {})
      : dir_(std::move(dir)), threshold_(threshold), pad_(pad) {
    for (int i = 0; i < 3; ++i) {
      if (prepare) {
        prepare(i, StatePath(i));
      }
      probes_.push_back(std::make_unique<ProbeTransport>(net_.TransportFor(i)));
      machines_.push_back(nullptr);
      nodes_.push_back(nullptr);
      MakeNode(i);
    }
  }
  ~SnapCluster() { StopAll(); }
  SnapCluster(const SnapCluster&) = delete;
  SnapCluster& operator=(const SnapCluster&) = delete;

  // Node 0 wins first (the others still answer votes), then the others start.
  bool BootLeader() {
    N(0).Start();
    if (!WaitFor([&] { return N(0).GetRole() == Role::kLeader; }, 8s)) {
      return false;
    }
    N(1).Start();
    N(2).Start();
    return true;
  }
  void StartAll() {
    for (auto& node : nodes_) {
      node->Start();
    }
  }
  void StopAll() {
    for (auto& node : nodes_) {
      if (node != nullptr) {
        node->Stop();
      }
    }
  }
  // All nodes must be stopped. New nodes and machines on the same files.
  void Rebuild() {
    for (int i = 0; i < 3; ++i) {
      nodes_[static_cast<std::size_t>(i)].reset();
    }
    for (int i = 0; i < 3; ++i) {
      MakeNode(i);
    }
  }
  void ProposeRange(uint64_t first, uint64_t last) {
    for (uint64_t i = first; i <= last; ++i) {
      EXPECT_EQ(N(0).Propose("cmd-" + std::to_string(i)).value_or(0), i);
    }
  }
  std::optional<uint64_t> ProposeOnLeader(const std::string& command) {
    auto deadline = Clock::now() + 10s;
    while (Clock::now() < deadline) {
      for (auto& node : nodes_) {
        if (node->GetRole() == Role::kLeader) {
          auto index = node->Propose(command);
          if (index.has_value()) {
            return index;
          }
        }
      }
      std::this_thread::sleep_for(5ms);
    }
    return std::nullopt;
  }
  // Node 1 is cut off while node 0 proposes 1..count and nodes 0 and 2 compact everything.
  bool LagNodeOne(uint64_t count) {
    net_.Isolate(1);
    if (!BootLeader()) {
      return false;
    }
    ProposeRange(1, count);
    return WaitFor(
        [&] {
          return N(0).SnapshotIndex() == count && N(2).SnapshotIndex() == count &&
                 M(0).Count() == count && M(2).Count() == count;
        },
        10s);
  }
  fs::path StatePath(int i) const { return dir_ / ("node" + std::to_string(i)); }
  RaftNode& N(int i) { return *nodes_.at(static_cast<std::size_t>(i)); }
  Machine& M(int i) { return *machines_.at(static_cast<std::size_t>(i)); }
  ProbeTransport& P(int i) { return *probes_.at(static_cast<std::size_t>(i)); }
  FakeNetwork& Net() { return net_; }
  void SetDelay(int ms) {
    for (auto& probe : probes_) {
      probe->delay_ms = ms;
    }
  }

 private:
  void MakeNode(int i) {
    auto at = static_cast<std::size_t>(i);
    std::vector<int> peers;
    for (int p = 0; p < 3; ++p) {
      if (p != i) {
        peers.push_back(p);
      }
    }
    machines_[at] = std::make_unique<Machine>();
    machines_[at]->pad = pad_;
    RaftConfig config{300ms, 600ms, 50ms};
    config.snapshot_threshold = threshold_;
    config.snapshot_chunk_bytes = 16;
    nodes_[at] = std::make_unique<RaftNode>(i, peers, *probes_[at], StatePath(i), config,
                                            machines_[at]->Apply(), machines_[at]->Hooks());
    net_.Register(i, nodes_[at].get());
  }

  fs::path dir_;
  uint64_t threshold_;
  std::size_t pad_;
  FakeNetwork net_;
  std::vector<std::unique_ptr<ProbeTransport>> probes_;
  std::vector<std::unique_ptr<Machine>> machines_;
  std::vector<std::unique_ptr<RaftNode>> nodes_;
};

bool AllCount(SnapCluster& cluster, uint64_t count) {
  return cluster.M(0).Count() == count && cluster.M(1).Count() == count &&
         cluster.M(2).Count() == count;
}

TEST_F(RaftInstallTest, IsolatedFollowerCatchesUpThroughInstallSnapshotThenTheLogTail) {
  SnapCluster cluster(dir_, 5, kPad);
  ASSERT_TRUE(cluster.LagNodeOne(40));
  cluster.Net().Heal(1);
  cluster.ProposeRange(41, 43);
  EXPECT_TRUE(WaitFor([&] { return AllCount(cluster, 43); }, 5s));
  EXPECT_EQ(cluster.M(1).Restored(), (std::vector<std::string>{SnapData(40, kPad)}));
  Applied tail;
  for (uint64_t i = 41; i <= 43; ++i) {
    tail.emplace_back(i, "cmd-" + std::to_string(i));
  }
  EXPECT_EQ(cluster.M(1).Log(), tail);
  EXPECT_FALSE(cluster.M(1).overlap.load());
  EXPECT_EQ(cluster.N(1).SnapshotIndex(), 40U);
  for (int i = 0; i < 3; ++i) {
    EXPECT_EQ(cluster.N(i).LastLogIndex(), 43U) << i;
  }
  EXPECT_TRUE(WaitFor([&] { return cluster.N(1).CommitIndex() == 43; }, kShort));
  EXPECT_GT(cluster.P(0).InstallsTo(1), 10U);  // spanned many 16 byte chunks
  EXPECT_EQ(cluster.P(0).InstallsTo(2), 0U);
}

TEST_F(RaftInstallTest, StaleUncommittedConflictingEntriesAreOverwrittenByTheInstall) {
  Entries stale;
  for (uint64_t i = 1; i <= 45; ++i) {
    stale.push_back({1, "stale-" + std::to_string(i)});
  }
  SnapCluster cluster(dir_, 5, kPad, [&](int id, const fs::path& state) {
    CraftState(state, 1);
    if (id == 1) {
      CraftLog(state, std::nullopt, stale);
    }
  });
  ASSERT_TRUE(cluster.LagNodeOne(40));
  cluster.Net().Heal(1);
  cluster.ProposeRange(41, 43);
  EXPECT_TRUE(WaitFor([&] { return AllCount(cluster, 43); }, 5s));
  EXPECT_EQ(cluster.N(1).LastLogIndex(), 43U);
  EXPECT_EQ(cluster.N(1).EntryAt(41).value_or(LogEntry{0, ""}).command, "cmd-41");
  EXPECT_EQ(cluster.N(1).EntryAt(43).value_or(LogEntry{0, ""}).command, "cmd-43");
  EXPECT_FALSE(cluster.N(1).EntryAt(44).has_value());
  for (const auto& applied : cluster.M(1).Log()) {
    EXPECT_EQ(applied.second.find("stale"), std::string::npos);
  }
  EXPECT_EQ(cluster.M(1).Restored(), (std::vector<std::string>{SnapData(40, kPad)}));
}

TEST_F(RaftInstallTest, LeaderFailoverMidTransferNeverRestoresAPartialSnapshot) {
  SnapCluster cluster(dir_, 5, 600);
  ASSERT_TRUE(cluster.LagNodeOne(40));
  cluster.SetDelay(40);
  cluster.Net().Heal(1);
  ASSERT_TRUE(WaitFor([&] { return cluster.P(0).InstallsTo(1) >= 3; }, 4s));
  EXPECT_FALSE(cluster.P(0).SawDone());
  EXPECT_TRUE(cluster.M(1).Restored().empty());
  cluster.Net().Isolate(0);
  auto start = Clock::now();
  cluster.N(0).Stop();
  EXPECT_LT(Clock::now() - start, 2s);
  ASSERT_TRUE(WaitFor([&] { return cluster.N(2).GetRole() == Role::kLeader; }, 8s));
  auto index = cluster.N(2).Propose("after");
  EXPECT_EQ(index.value_or(0), 41U);
  EXPECT_TRUE(
      WaitFor([&] { return cluster.M(1).Count() == 41 && cluster.M(2).Count() == 41; }, 8s));
  EXPECT_EQ(cluster.M(1).Restored(), (std::vector<std::string>{SnapData(40, 600)}));
  EXPECT_EQ(cluster.N(1).SnapshotIndex(), 40U);
  EXPECT_EQ(cluster.N(1).LastLogIndex(), 41U);
  EXPECT_FALSE(cluster.M(1).overlap.load());
}

TEST_F(RaftInstallTest, SlowTransferToOnePeerDoesNotBlockHeartbeatsToTheOther) {
  SnapCluster cluster(dir_, 5, kPad);
  ASSERT_TRUE(cluster.LagNodeOne(40));
  uint64_t term = cluster.N(0).Term();
  cluster.P(0).delay_ms = 100;
  cluster.Net().Heal(1);
  ASSERT_TRUE(WaitFor([&] { return cluster.P(0).InstallsTo(1) >= 1; }, 4s));
  ASSERT_TRUE(WaitFor([&] { return cluster.P(0).SawDone(); }, 10s));
  auto installs = cluster.P(0).Installs();
  Clock::time_point begin = installs.front().at;
  Clock::time_point end = installs.back().at;
  std::vector<Clock::time_point> beats;
  for (const auto& beat : cluster.P(0).Beats()) {
    if (beat.peer == 2 && beat.at >= begin && beat.at <= end) {
      beats.push_back(beat.at);
    }
  }
  auto window = std::chrono::duration_cast<std::chrono::milliseconds>(end - begin);
  EXPECT_GE(window, 1000ms) << "the transfer was not slow enough to be meaningful";
  EXPECT_GE(static_cast<int64_t>(beats.size()), window.count() / 200);
  std::chrono::milliseconds worst{0};
  Clock::time_point previous = begin;
  for (Clock::time_point beat : beats) {
    worst = std::max(worst, std::chrono::duration_cast<std::chrono::milliseconds>(beat - previous));
    previous = beat;
  }
  worst = std::max(worst, std::chrono::duration_cast<std::chrono::milliseconds>(end - previous));
  EXPECT_LT(worst, 400ms);
  EXPECT_EQ(cluster.N(0).GetRole(), Role::kLeader);
  EXPECT_EQ(cluster.N(0).Term(), term);
  EXPECT_EQ(cluster.N(2).Term(), term);
}

TEST_F(RaftInstallTest, FailingInstallSnapshotIsRetriedWithBackoffNotABusyLoop) {
  SnapCluster cluster(dir_, 5, kPad);
  ASSERT_TRUE(cluster.LagNodeOne(40));
  cluster.P(0).fail = true;
  cluster.Net().Heal(1);
  std::this_thread::sleep_for(500ms);
  std::size_t from = cluster.P(0).Installs().size();
  std::this_thread::sleep_for(1000ms);
  auto installs = cluster.P(0).Installs();
  std::size_t count = installs.size() - std::min(from, installs.size());
  EXPECT_GE(count, 1U) << "no retries";
  EXPECT_LE(count, 40U) << "busy loop";
  for (const auto& install : installs) {
    EXPECT_EQ(install.offset, 0U);  // a failed chunk aborts the transfer
  }
  EXPECT_EQ(cluster.N(1).SnapshotIndex(), 0U);
  cluster.P(0).fail = false;
  EXPECT_TRUE(WaitFor([&] { return cluster.M(1).Count() == 40; }, 5s));
  EXPECT_EQ(cluster.M(1).Restored(), (std::vector<std::string>{SnapData(40, kPad)}));
}

TEST_F(RaftInstallTest, CaughtUpFollowerCountsInTheQuorumForCommitAndReadIndex) {
  SnapCluster cluster(dir_, 5, kPad);
  ASSERT_TRUE(cluster.LagNodeOne(40));
  cluster.Net().Heal(1);
  cluster.ProposeRange(41, 41);
  ASSERT_TRUE(
      WaitFor([&] { return cluster.M(1).Count() == 41 && cluster.M(2).Count() == 41; }, 5s));
  cluster.Net().Isolate(2);
  cluster.ProposeRange(42, 43);
  EXPECT_TRUE(WaitFor([&] { return cluster.N(0).CommitIndex() == 43; }, 5s));
  EXPECT_TRUE(WaitFor([&] { return cluster.M(1).Count() == 43; }, 5s));
  EXPECT_GE(cluster.N(0).ReadIndex(2s).value_or(0), 43U);
  EXPECT_EQ(cluster.M(2).Count(), 41U);  // node 2 really was out of it
}

TEST_F(RaftInstallTest, RestartOfAllNodesAfterInstallsRecoversAndProposalsStayContiguous) {
  SnapCluster cluster(dir_, 5, kPad);
  ASSERT_TRUE(cluster.LagNodeOne(40));
  cluster.Net().Heal(1);
  cluster.ProposeRange(41, 43);
  ASSERT_TRUE(WaitFor([&] { return AllCount(cluster, 43); }, 5s));
  cluster.StopAll();
  cluster.Rebuild();
  EXPECT_EQ(cluster.N(1).SnapshotIndex(), 40U);
  EXPECT_EQ(cluster.N(1).LastLogIndex(), 43U);
  EXPECT_EQ(cluster.M(1).Restored(), (std::vector<std::string>{SnapData(40, kPad)}));
  cluster.StartAll();
  EXPECT_EQ(cluster.ProposeOnLeader("after").value_or(0), 44U);
  EXPECT_TRUE(WaitFor([&] { return AllCount(cluster, 44); }, 10s));
  Applied tail;
  for (uint64_t i = 41; i <= 43; ++i) {
    tail.emplace_back(i, "cmd-" + std::to_string(i));
  }
  tail.emplace_back(44, "after");
  EXPECT_EQ(cluster.M(1).Log(), tail);
  EXPECT_FALSE(cluster.M(1).applied_before_restore);
  for (int i = 0; i < 3; ++i) {
    EXPECT_EQ(cluster.N(i).LastLogIndex(), 44U) << i;
  }
}

TEST_F(RaftInstallTest, LeaderWithoutASnapshotNeverSendsInstallSnapshot) {
  SnapCluster cluster(dir_, 0, 0);
  cluster.Net().Isolate(1);
  ASSERT_TRUE(cluster.BootLeader());
  cluster.ProposeRange(1, 20);
  ASSERT_TRUE(
      WaitFor([&] { return cluster.M(0).Count() == 20 && cluster.M(2).Count() == 20; }, 10s));
  cluster.Net().Heal(1);
  EXPECT_TRUE(WaitFor([&] { return cluster.M(1).Count() == 20; }, 5s));
  for (int i = 0; i < 3; ++i) {
    EXPECT_TRUE(cluster.P(i).Installs().empty()) << i;
    EXPECT_EQ(cluster.N(i).SnapshotIndex(), 0U) << i;
  }
  EXPECT_TRUE(cluster.M(1).Restored().empty());
}

TEST_F(RaftInstallTest, StoppingTheLeaderDuringATransferJoinsTheSenderPromptly) {
  SnapCluster cluster(dir_, 5, kPad);
  ASSERT_TRUE(cluster.LagNodeOne(40));
  cluster.P(0).delay_ms = 100;
  cluster.Net().Heal(1);
  ASSERT_TRUE(WaitFor([&] { return cluster.P(0).InstallsTo(1) >= 2; }, 4s));
  auto start = Clock::now();
  cluster.N(0).Stop();
  EXPECT_LT(Clock::now() - start, 1500ms);
  std::size_t before = cluster.P(0).Installs().size();
  std::this_thread::sleep_for(400ms);
  EXPECT_EQ(cluster.P(0).Installs().size(), before) << "sender kept running after Stop()";
  EXPECT_FALSE(cluster.P(0).SawDone());
}

TEST_F(RaftInstallTest, RepeatedSenderFailuresBackOffExponentially) {
  SnapCluster cluster(dir_, 5, kPad);
  ASSERT_TRUE(cluster.LagNodeOne(40));
  cluster.P(0).fail = true;
  auto healed = Clock::now();
  cluster.Net().Heal(1);
  std::this_thread::sleep_for(2200ms);
  std::vector<Clock::time_point> starts;
  for (const auto& install : cluster.P(0).Installs()) {
    if (install.offset == 0 && install.at >= healed) {
      starts.push_back(install.at);
    }
  }
  EXPECT_GE(starts.size(), 3U);
  EXPECT_LE(starts.size(), 8U) << "attempts grow linearly instead of backing off";
  for (std::size_t i = 2; i < starts.size(); ++i) {
    auto before =
        std::chrono::duration_cast<std::chrono::milliseconds>(starts[i - 1] - starts[i - 2]);
    auto gap = std::chrono::duration_cast<std::chrono::milliseconds>(starts[i] - starts[i - 1]);
    if (before >= 90ms && before <= 500ms) {
      EXPECT_GE(gap.count() * 2, before.count() * 3) << "gap " << i << " did not grow";
    }
  }
}

TEST_F(RaftInstallTest, BackoffResetsAfterASuccessfulTransfer) {
  SnapCluster cluster(dir_, 5, kPad);
  ASSERT_TRUE(cluster.LagNodeOne(40));
  cluster.P(0).fail = true;
  cluster.Net().Heal(1);
  ASSERT_TRUE(WaitFor([&] { return cluster.P(0).InstallsTo(1) >= 3; }, 4s));
  cluster.P(0).fail = false;
  ASSERT_TRUE(WaitFor([&] { return cluster.M(1).Count() == 40; }, 6s));
  // node 1 falls behind a newer snapshot again
  cluster.Net().Isolate(1);
  cluster.ProposeRange(41, 50);
  ASSERT_TRUE(WaitFor(
      [&] {
        return cluster.N(0).SnapshotIndex() == 50 && cluster.M(0).Count() == 50 &&
               cluster.M(2).Count() == 50;
      },
      10s));
  cluster.P(0).fail = true;
  auto healed = Clock::now();
  cluster.Net().Heal(1);
  std::this_thread::sleep_for(700ms);
  std::size_t attempts = 0;
  for (const auto& install : cluster.P(0).Installs()) {
    if (install.at >= healed) {
      ++attempts;
    }
  }
  EXPECT_GE(attempts, 3U) << "the old failure streak still delays the first retries";
}

TEST_F(RaftInstallTest, ForgedSuccessWithASnapshotFileAheadOfTheLeaderCannotCommitEntries) {
  SnapCluster cluster(dir_, 5, kPad);
  ASSERT_TRUE(cluster.LagNodeOne(40));
  // The file on disk is ahead of the leader's own log, as in a compaction that is mid-flight.
  kvstore::WriteSnapshotFile(SnapPath(cluster.StatePath(0)), 100, cluster.N(0).Term(),
                             SnapData(100, kPad));
  cluster.P(0).forge = true;  // the follower never gets the last chunk, the leader hears success
  cluster.Net().Heal(1);
  ASSERT_TRUE(WaitFor([&] { return cluster.P(0).SawDone(); }, 5s));
  std::this_thread::sleep_for(200ms);
  cluster.Net().Isolate(2);
  EXPECT_EQ(cluster.N(0).Propose("lonely").value_or(0), 41U);
  std::this_thread::sleep_for(1500ms);
  // Only the leader really holds entry 41: it must not count node 1 as having it.
  EXPECT_EQ(cluster.N(0).CommitIndex(), 40U);
  EXPECT_EQ(cluster.M(0).Count(), 40U);
  EXPECT_EQ(cluster.N(1).LastLogIndex(), 0U);
}

}  // namespace
