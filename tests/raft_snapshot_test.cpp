#include <gtest/gtest.h>
#include <unistd.h>

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <cstring>
#include <deque>
#include <filesystem>
#include <fstream>
#include <functional>
#include <iostream>
#include <memory>
#include <mutex>
#include <optional>
#include <sstream>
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

// Joins on scope exit so a failed ASSERT never leaves a joinable thread behind.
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

using Applied = std::vector<std::pair<uint64_t, std::string>>;
using Entries = std::vector<LogEntry>;

bool WaitFor(const std::function<bool()>& pred, std::chrono::milliseconds timeout = 15s) {
  auto deadline = std::chrono::steady_clock::now() + timeout;
  while (std::chrono::steady_clock::now() < deadline) {
    if (pred()) {
      return true;
    }
    std::this_thread::sleep_for(5ms);
  }
  return pred();
}

// A state machine whose state is "number of applied commands". For commands 1..N it therefore
// always equals the last applied index, which lets tests check what take() observed.
struct Machine {
  std::mutex mutex;
  Applied log;
  std::vector<std::string> restored;
  std::vector<uint64_t> taken;
  bool applied_before_restore = false;
  uint64_t count = 0;
  std::atomic<bool> hold{false};  // while set, applying index >= 3 blocks

  kvstore::ApplyFn Apply() {
    return [this](uint64_t index, const std::string& command) {
      while (hold.load() && index >= 3) {
        std::this_thread::sleep_for(1ms);
      }
      std::lock_guard<std::mutex> lock(mutex);
      log.emplace_back(index, command);
      ++count;
    };
  }
  SnapshotHooks Hooks(bool with_take = true, bool with_restore = true) {
    SnapshotHooks hooks;
    if (with_take) {
      hooks.take = [this] {
        std::lock_guard<std::mutex> lock(mutex);
        taken.push_back(count);
        return std::to_string(count);
      };
    }
    if (with_restore) {
      hooks.restore = [this](std::string_view data) {
        std::lock_guard<std::mutex> lock(mutex);
        if (!log.empty()) {
          applied_before_restore = true;
        }
        restored.emplace_back(data);
        count = std::stoull(std::string(data));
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
  std::vector<uint64_t> Taken() {
    std::lock_guard<std::mutex> lock(mutex);
    return taken;
  }
};

// Background snapshot support. The serializer closure returned by the capture hook blocks until a
// permit is available, so a test decides when each in-flight snapshot may finish.
struct SnapGate {
  std::mutex mutex;
  std::condition_variable cv;
  int permits = 0;
  std::vector<uint64_t> copies;  // state captured, in capture order
  std::atomic<int> captures{0};
  std::atomic<int> entered{0};  // serializers that started
  std::atomic<bool> throws{false};

  void Release(int count = 1) {
    {
      std::lock_guard<std::mutex> lock(mutex);
      permits += count;
    }
    cv.notify_all();
  }
  void ReleaseAll() { Release(1000000); }
  std::vector<uint64_t> Copies() {
    std::lock_guard<std::mutex> lock(mutex);
    return copies;
  }
  std::string Serialize(uint64_t copy) {
    ++entered;
    std::unique_lock<std::mutex> lock(mutex);
    cv.wait_for(lock, 30s, [this] { return permits > 0; });
    --permits;
    lock.unlock();
    if (throws.load()) {
      throw std::runtime_error("serialize of the captured copy failed");
    }
    return std::to_string(copy);
  }
};

// Releases every permit on scope exit so a failed ASSERT never leaves a serializer blocked.
struct GateGuard {
  SnapGate& gate;
  ~GateGuard() { gate.ReleaseAll(); }
};

// Installs `capture` (and no `take`) into hooks.
bool SetCapture(SnapshotHooks& hooks, Machine& machine, SnapGate& gate) {
  hooks.take = nullptr;
  hooks.capture = [&machine, &gate] {
    uint64_t copy = 0;
    {
      std::lock_guard<std::mutex> lock(machine.mutex);
      copy = machine.count;
    }
    {
      std::lock_guard<std::mutex> lock(gate.mutex);
      gate.copies.push_back(copy);
    }
    ++gate.captures;
    return std::function<std::string()>([&gate, copy] { return gate.Serialize(copy); });
  };
  return true;
}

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

// Forwards to the fake network and remembers every AppendEntries it sent.
class RecordingTransport : public kvstore::Transport {
 public:
  explicit RecordingTransport(kvstore::Transport& inner) : inner_(inner) {}
  std::optional<kvstore::RequestVoteReply> RequestVote(int peer,
                                                       const RequestVoteArgs& args) override {
    return inner_.RequestVote(peer, args);
  }
  std::optional<AppendEntriesReply> AppendEntries(int peer,
                                                  const AppendEntriesArgs& args) override {
    {
      std::lock_guard<std::mutex> lock(mutex_);
      sent_.emplace_back(peer, args);
    }
    return inner_.AppendEntries(peer, args);
  }
  std::vector<std::pair<int, AppendEntriesArgs>> Sent() {
    std::lock_guard<std::mutex> lock(mutex_);
    return sent_;
  }

 private:
  kvstore::Transport& inner_;
  std::mutex mutex_;
  std::vector<std::pair<int, AppendEntriesArgs>> sent_;
};

std::string Rec(char tag, uint64_t value, const std::string& rest = "") {
  std::string record(1 + sizeof(value), tag);
  std::memcpy(record.data() + 1, &value, sizeof(value));
  return record + rest;
}

// The persisted (term, voted_for = -1) record.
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

std::string Cmd(uint64_t i) { return "command-" + std::to_string(i) + std::string(100, 'p'); }

class RaftSnapshotTest : public ::testing::Test {
 protected:
  void SetUp() override {
    static std::atomic<int> counter{0};
    dir_ = fs::temp_directory_path() /
           ("kvstore_raft_snap_" + std::to_string(getpid()) + "_" + std::to_string(counter++));
    fs::create_directories(dir_);
  }
  void TearDown() override { fs::remove_all(dir_); }

  static RaftConfig SingleConfig(uint64_t threshold) {
    RaftConfig config{20ms, 40ms, 10ms};
    config.snapshot_threshold = threshold;
    return config;
  }

  std::unique_ptr<RaftNode> Open(const fs::path& state, Machine& machine, uint64_t threshold,
                                 SnapshotHooks hooks) {
    return std::make_unique<RaftNode>(1, std::vector<int>{}, null_net_, state,
                                      SingleConfig(threshold), machine.Apply(), std::move(hooks));
  }

  // Single started node that elects itself.
  std::unique_ptr<RaftNode> Single(const fs::path& state, Machine& machine, uint64_t threshold) {
    auto node = Open(state, machine, threshold, machine.Hooks());
    node->Start();
    EXPECT_TRUE(WaitFor([&] { return node->GetRole() == Role::kLeader; }));
    return node;
  }

  // Single started node that elects itself, snapshotting through a gated capture hook.
  std::unique_ptr<RaftNode> GatedSingle(const fs::path& state, Machine& machine, uint64_t threshold,
                                        SnapGate& gate) {
    SnapshotHooks hooks = machine.Hooks(false);
    if (!SetCapture(hooks, machine, gate)) {
      return nullptr;
    }
    auto node = Open(state, machine, threshold, std::move(hooks));
    node->Start();
    EXPECT_TRUE(WaitFor([&] { return node->GetRole() == Role::kLeader; }));
    return node;
  }

  static void ProposeRange(RaftNode& node, uint64_t first, uint64_t last) {
    for (uint64_t i = first; i <= last; ++i) {
      EXPECT_EQ(node.Propose(Cmd(i)).value_or(0), i);
    }
  }

  // Node 1 with a compacted log: snapshot at 5 (snap_term), term 3, tail entries from index 6.
  std::unique_ptr<RaftNode> Compacted(const Entries& tail, uint64_t snap_term = 2) {
    fs::path state = dir_ / ("compacted" + std::to_string(next_++));
    CraftState(state, 3);
    kvstore::WriteSnapshotFile(SnapPath(state), 5, snap_term, "5");
    CraftLog(state, 5, tail);
    Machine& machine = machines_.emplace_back();
    return Open(state, machine, 0, machine.Hooks());
  }

  fs::path dir_;
  NullTransport null_net_;
  std::deque<Machine> machines_;
  int next_ = 0;
};

// ---------------------------------------------------------------------------------------------
// Compaction on a single node

TEST_F(RaftSnapshotTest, ThresholdTriggersCompactionAfterNAppliedEntries) {
  fs::path state = dir_ / "n";
  Machine machine;
  auto node = Single(state, machine, 5);
  ProposeRange(*node, 1, 7);
  EXPECT_TRUE(WaitFor([&] { return node->SnapshotIndex() == 5 && machine.AppliedCount() == 7; }));
  EXPECT_EQ(node->SnapshotIndex(), 5U);
  EXPECT_EQ(node->LastLogIndex(), 7U);
  for (uint64_t i = 1; i <= 5; ++i) {
    EXPECT_FALSE(node->EntryAt(i).has_value()) << i;
  }
  EXPECT_EQ(node->EntryAt(6).value_or(LogEntry{0, ""}).command, Cmd(6));
  EXPECT_EQ(node->EntryAt(7).value_or(LogEntry{0, ""}).command, Cmd(7));
  EXPECT_EQ(node->Propose(Cmd(8)).value_or(0), 8U);  // indices stay contiguous
  EXPECT_EQ(node->LastLogIndex(), 8U);
  SnapshotFile snap = ReadSnap(state);
  EXPECT_EQ(snap.last_index, 5U);
  EXPECT_EQ(snap.last_term, node->Term());
  EXPECT_EQ(snap.data, "5");
  EXPECT_EQ(machine.Taken(), (std::vector<uint64_t>{5}));
}

TEST_F(RaftSnapshotTest, TakeSeesExactlyTheStateAtLastApplied) {
  fs::path state = dir_ / "n";
  Machine machine;
  auto node = Single(state, machine, 5);
  ProposeRange(*node, 1, 20);
  EXPECT_TRUE(WaitFor([&] { return node->SnapshotIndex() == 20; }));
  EXPECT_EQ(machine.Taken(), (std::vector<uint64_t>{5, 10, 15, 20}));
  EXPECT_EQ(node->LastLogIndex(), 20U);
  EXPECT_FALSE(node->EntryAt(20).has_value());
  SnapshotFile snap = ReadSnap(state);
  EXPECT_EQ(snap.last_index, 20U);
  EXPECT_EQ(snap.data, "20");
  EXPECT_EQ(ReadSnap(state).last_term, node->Term());
}

TEST_F(RaftSnapshotTest, LogWalShrinksAfterCompaction) {
  fs::path state = dir_ / "n";
  Machine machine;
  auto node = Single(state, machine, 5);
  ProposeRange(*node, 1, 4);
  EXPECT_TRUE(WaitFor([&] { return machine.AppliedCount() == 4; }));
  auto before = fs::file_size(state.string() + ".log");
  EXPECT_GT(before, 4U * 100U);
  ProposeRange(*node, 5, 5);
  EXPECT_TRUE(WaitFor([&] { return node->SnapshotIndex() == 5; }));
  EXPECT_LT(fs::file_size(state.string() + ".log"), before / 4);
}

TEST_F(RaftSnapshotTest, SnapshotNeverExceedsLastApplied) {
  fs::path state = dir_ / "n";
  Machine machine;
  machine.hold = true;
  auto node = Single(state, machine, 5);
  struct Release {
    std::atomic<bool>& hold;
    ~Release() { hold = false; }
  } release{machine.hold};
  ProposeRange(*node, 1, 10);
  EXPECT_TRUE(WaitFor([&] { return node->CommitIndex() == 10; }));
  std::this_thread::sleep_for(150ms);
  EXPECT_EQ(machine.AppliedCount(), 2U);
  EXPECT_EQ(node->SnapshotIndex(), 0U);
  EXPECT_TRUE(machine.Taken().empty());
  EXPECT_FALSE(fs::exists(SnapPath(state)));
  machine.hold = false;
  EXPECT_TRUE(WaitFor([&] { return node->SnapshotIndex() == 10; }));
  EXPECT_EQ(machine.Taken(), (std::vector<uint64_t>{5, 10}));
}

TEST_F(RaftSnapshotTest, ThresholdZeroNeverCompacts) {
  fs::path state = dir_ / "n";
  Machine machine;
  auto node = Single(state, machine, 0);
  ProposeRange(*node, 1, 20);
  EXPECT_TRUE(WaitFor([&] { return machine.AppliedCount() == 20; }));
  EXPECT_EQ(node->SnapshotIndex(), 0U);
  EXPECT_TRUE(machine.Taken().empty());
  EXPECT_FALSE(fs::exists(SnapPath(state)));
  EXPECT_EQ(node->EntryAt(1).value_or(LogEntry{0, ""}).command, Cmd(1));
}

TEST_F(RaftSnapshotTest, NoTakeHookNeverCompacts) {
  fs::path state = dir_ / "n";
  Machine machine;
  auto node = Open(state, machine, 3, machine.Hooks(false, true));
  node->Start();
  EXPECT_TRUE(WaitFor([&] { return node->GetRole() == Role::kLeader; }));
  ProposeRange(*node, 1, 10);
  EXPECT_TRUE(WaitFor([&] { return machine.AppliedCount() == 10; }));
  EXPECT_EQ(node->SnapshotIndex(), 0U);
  EXPECT_FALSE(fs::exists(SnapPath(state)));
  EXPECT_TRUE(node->EntryAt(1).has_value());
}

TEST_F(RaftSnapshotTest, NoHooksAtAllNeverCompacts) {
  fs::path state = dir_ / "n";
  Machine machine;
  auto node = Open(state, machine, 3, {});
  node->Start();
  EXPECT_TRUE(WaitFor([&] { return node->GetRole() == Role::kLeader; }));
  ProposeRange(*node, 1, 6);
  EXPECT_TRUE(WaitFor([&] { return machine.AppliedCount() == 6; }));
  EXPECT_EQ(node->SnapshotIndex(), 0U);
  EXPECT_FALSE(fs::exists(SnapPath(state)));
}

// ---------------------------------------------------------------------------------------------
// Compaction failure is not fatal

TEST_F(RaftSnapshotTest, TakeThrowingOnceKeepsNodeAliveAndRetriesAfterAnotherThreshold) {
  fs::path state = dir_ / "n";
  Machine machine;
  std::atomic<int> calls{0};
  SnapshotHooks hooks = machine.Hooks();
  auto inner = hooks.take;
  hooks.take = [&calls, inner] {
    if (calls++ == 0) {
      throw std::runtime_error("take failed once");
    }
    return inner();
  };
  auto node = Open(state, machine, 5, std::move(hooks));
  node->Start();
  ASSERT_TRUE(WaitFor([&] { return node->GetRole() == Role::kLeader; }));
  ProposeRange(*node, 1, 9);
  EXPECT_TRUE(WaitFor([&] { return machine.AppliedCount() == 9; }));
  EXPECT_EQ(calls.load(), 1);  // no retry before another threshold of entries
  EXPECT_EQ(node->SnapshotIndex(), 0U);
  EXPECT_FALSE(fs::exists(SnapPath(state)));
  EXPECT_TRUE(node->EntryAt(1).has_value());
  ProposeRange(*node, 10, 12);
  EXPECT_TRUE(WaitFor([&] { return node->SnapshotIndex() == 10 && machine.AppliedCount() == 12; }));
  EXPECT_EQ(calls.load(), 2);
  EXPECT_EQ(machine.Taken(), (std::vector<uint64_t>{10}));
  EXPECT_EQ(ReadSnap(state).last_index, 10U);
  Applied want;
  for (uint64_t i = 1; i <= 12; ++i) {
    want.emplace_back(i, Cmd(i));
  }
  EXPECT_EQ(machine.Log(), want);
  EXPECT_EQ(node->GetRole(), Role::kLeader);
}

TEST_F(RaftSnapshotTest, SnapshotOverSizeLimitIsSkippedWithoutTouchingFilesOrLog) {
  fs::path state = dir_ / "n";
  Machine machine;
  std::atomic<int> calls{0};
  SnapshotHooks hooks = machine.Hooks();
  hooks.take = [&calls] {
    ++calls;
    return std::string(kvstore::kMaxSnapshotBytes + 1, 'x');
  };
  auto node = Open(state, machine, 5, std::move(hooks));
  node->Start();
  ASSERT_TRUE(WaitFor([&] { return node->GetRole() == Role::kLeader; }));
  ProposeRange(*node, 1, 7);
  EXPECT_TRUE(WaitFor([&] { return machine.AppliedCount() == 7; }));
  std::this_thread::sleep_for(100ms);
  EXPECT_EQ(calls.load(), 1);
  EXPECT_EQ(node->SnapshotIndex(), 0U);
  EXPECT_FALSE(fs::exists(SnapPath(state)));
  EXPECT_FALSE(fs::exists(SnapPath(state).string() + ".tmp"));
  EXPECT_EQ(node->LastLogIndex(), 7U);
  for (uint64_t i = 1; i <= 7; ++i) {
    EXPECT_EQ(node->EntryAt(i).value_or(LogEntry{0, ""}).command, Cmd(i)) << i;
  }
  EXPECT_EQ(node->GetRole(), Role::kLeader);
  EXPECT_EQ(node->Propose(Cmd(8)).value_or(0), 8U);
  EXPECT_TRUE(WaitFor([&] { return machine.AppliedCount() == 8; }));
}

TEST_F(RaftSnapshotTest, AlwaysThrowingTakeIsCalledAtMostOncePerThresholdEntries) {
  fs::path state = dir_ / "n";
  Machine machine;
  std::atomic<int> calls{0};
  SnapshotHooks hooks = machine.Hooks();
  hooks.take = [&calls]() -> std::string {
    ++calls;
    throw std::runtime_error("take always fails");
  };
  auto node = Open(state, machine, 5, std::move(hooks));
  node->Start();
  ASSERT_TRUE(WaitFor([&] { return node->GetRole() == Role::kLeader; }));
  ProposeRange(*node, 1, 23);
  EXPECT_TRUE(WaitFor([&] { return machine.AppliedCount() == 23; }));
  std::this_thread::sleep_for(100ms);
  EXPECT_GE(calls.load(), 1);
  EXPECT_LE(calls.load(), 4);  // 23 entries / threshold 5
  EXPECT_EQ(node->SnapshotIndex(), 0U);
  EXPECT_FALSE(fs::exists(SnapPath(state)));
  EXPECT_EQ(node->LastLogIndex(), 23U);
}

TEST_F(RaftSnapshotTest, ApproxBytesRaisesTheMinimumEntriesBetweenSnapshots) {
  fs::path state = dir_ / "n";
  Machine machine;
  SnapshotHooks hooks = machine.Hooks();
  hooks.approx_bytes = [] { return uint64_t{4096} * 50; };  // max(5, 50) applied entries
  auto node = Open(state, machine, 5, std::move(hooks));
  node->Start();
  ASSERT_TRUE(WaitFor([&] { return node->GetRole() == Role::kLeader; }));
  ProposeRange(*node, 1, 49);
  EXPECT_TRUE(WaitFor([&] { return machine.AppliedCount() == 49; }));
  std::this_thread::sleep_for(100ms);
  EXPECT_TRUE(machine.Taken().empty());
  EXPECT_EQ(node->SnapshotIndex(), 0U);
  ProposeRange(*node, 50, 60);
  EXPECT_TRUE(WaitFor([&] { return node->SnapshotIndex() == 50 && machine.AppliedCount() == 60; }));
  std::this_thread::sleep_for(100ms);
  EXPECT_EQ(machine.Taken(), (std::vector<uint64_t>{50}));
}

TEST_F(RaftSnapshotTest, ConsecutiveFailingSnapshotAttemptsLogOneStderrLine) {
  fs::path state = dir_ / "n";
  Machine machine;
  std::atomic<int> calls{0};
  SnapshotHooks hooks = machine.Hooks();
  hooks.take = [&calls]() -> std::string {
    ++calls;
    throw std::runtime_error("take always fails");
  };
  std::ostringstream captured;
  std::streambuf* original = std::cerr.rdbuf(captured.rdbuf());
  {
    auto node = Open(state, machine, 5, std::move(hooks));
    node->Start();
    EXPECT_TRUE(WaitFor([&] { return node->GetRole() == Role::kLeader; }));
    ProposeRange(*node, 1, 10);  // attempts at 5 and at 10
    EXPECT_TRUE(WaitFor([&] { return calls.load() == 2; }));
    std::this_thread::sleep_for(100ms);
    node->Stop();
  }
  std::cerr.rdbuf(original);
  EXPECT_EQ(calls.load(), 2);
  std::string text = captured.str();
  int lines = 0;
  for (std::size_t at = text.find("raft: snapshot failed"); at != std::string::npos;
       at = text.find("raft: snapshot failed", at + 1)) {
    EXPECT_TRUE(at == 0 || text[at - 1] == '\n') << "must start a line";
    ++lines;
  }
  EXPECT_EQ(lines, 1) << text;
}

// ---------------------------------------------------------------------------------------------
// Background snapshot: capture on the applier thread, serialize and write on a snapshot thread

TEST_F(RaftSnapshotTest, AppliesAndReadsKeepWorkingWhileSnapshotIsInFlightThenLandsCapturedIndex) {
  fs::path state = dir_ / "n";
  Machine machine;
  SnapGate gate;
  auto node = GatedSingle(state, machine, 5, gate);
  ASSERT_NE(node, nullptr);
  GateGuard guard{gate};
  ProposeRange(*node, 1, 5);
  ASSERT_TRUE(WaitFor([&] { return gate.entered.load() == 1; })) << "capture never serialized";
  EXPECT_EQ(gate.Copies(), (std::vector<uint64_t>{5}));

  ProposeRange(*node, 6, 25);
  ASSERT_TRUE(WaitFor([&] { return machine.AppliedCount() == 25; }, 5s))
      << "applier stalled behind the in-flight snapshot";
  auto read = node->ReadIndex(2s);
  ASSERT_TRUE(read.has_value());
  EXPECT_GE(read.value_or(0), 25U);
  EXPECT_EQ(machine.AppliedCount(), 25U);
  EXPECT_EQ(gate.captures.load(), 1);  // no second capture while one is in flight
  EXPECT_EQ(node->SnapshotIndex(), 0U);
  EXPECT_FALSE(fs::exists(SnapPath(state)));

  gate.Release();  // only the first serializer may finish; a later one blocks again
  ASSERT_TRUE(WaitFor([&] { return node->SnapshotIndex() == 5; }));
  SnapshotFile snap = ReadSnap(state);
  EXPECT_EQ(snap.last_index, 5U);  // the captured index, not last_applied
  EXPECT_EQ(snap.last_term, node->Term());
  EXPECT_EQ(snap.data, "5");
  EXPECT_FALSE(node->EntryAt(5).has_value());
  for (uint64_t i = 6; i <= 25; ++i) {
    EXPECT_EQ(node->EntryAt(i).value_or(LogEntry{0, ""}).command, Cmd(i)) << i;
  }
  EXPECT_EQ(node->LastLogIndex(), 25U);
  gate.ReleaseAll();
  node->Stop();
  Machine again;
  auto reopened = Open(state, again, 5, again.Hooks());
  EXPECT_GE(reopened->SnapshotIndex(), 5U);
  EXPECT_EQ(reopened->LastLogIndex(), 25U);
}

TEST_F(RaftSnapshotTest, NoSecondCaptureWhileOneIsInFlightAndNextSnapshotFollowsAfterRelease) {
  fs::path state = dir_ / "n";
  Machine machine;
  SnapGate gate;
  auto node = GatedSingle(state, machine, 5, gate);
  ASSERT_NE(node, nullptr);
  GateGuard guard{gate};
  ProposeRange(*node, 1, 5);
  ASSERT_TRUE(WaitFor([&] { return gate.entered.load() == 1; })) << "capture never serialized";
  ProposeRange(*node, 6, 55);
  ASSERT_TRUE(WaitFor([&] { return machine.AppliedCount() == 55; }, 5s));
  std::this_thread::sleep_for(200ms);
  EXPECT_EQ(gate.captures.load(), 1);

  gate.Release();
  ASSERT_TRUE(WaitFor([&] { return node->SnapshotIndex() == 5; }));
  ASSERT_TRUE(WaitFor([&] { return gate.captures.load() == 2; })) << "gate met again, no capture";
  EXPECT_EQ(gate.Copies(), (std::vector<uint64_t>{5, 55}));
  gate.Release();
  EXPECT_TRUE(WaitFor([&] { return node->SnapshotIndex() == 55; }));
  EXPECT_EQ(ReadSnap(state).data, "55");
  EXPECT_EQ(gate.captures.load(), 2);
}

TEST_F(RaftSnapshotTest, StopDuringInFlightSnapshotJoinsPromptlyAndRestartRecoversConsistently) {
  fs::path state = dir_ / "n";
  {
    Machine machine;
    SnapGate gate;
    auto node = GatedSingle(state, machine, 5, gate);
    ASSERT_NE(node, nullptr);
    GateGuard guard{gate};
    ProposeRange(*node, 1, 10);
    ASSERT_TRUE(WaitFor([&] { return gate.entered.load() == 1; })) << "capture never serialized";
    ASSERT_TRUE(WaitFor([&] { return machine.AppliedCount() == 10; }, 5s));
    auto start = std::chrono::steady_clock::now();
    Joiner stopper(std::thread([&] { node->Stop(); }));
    std::this_thread::sleep_for(100ms);
    gate.ReleaseAll();
    stopper.thread.join();
    EXPECT_LT(std::chrono::steady_clock::now() - start, 3s);
  }
  Machine machine;
  auto node = Open(state, machine, 5, machine.Hooks());
  uint64_t snap = node->SnapshotIndex();
  EXPECT_TRUE(snap == 0 || snap == 5) << snap;  // the old or the new snapshot, never a mix
  if (snap == 5) {
    EXPECT_EQ(machine.Restored(), (std::vector<std::string>{"5"}));
    EXPECT_EQ(ReadSnap(state).data, "5");
  } else {
    EXPECT_TRUE(machine.Restored().empty());
  }
  EXPECT_EQ(node->LastLogIndex(), 10U);
  node->Start();
  ASSERT_TRUE(WaitFor([&] { return node->GetRole() == Role::kLeader; }));
  EXPECT_EQ(node->Propose(Cmd(11)).value_or(0), 11U);
  EXPECT_TRUE(WaitFor([&] { return machine.AppliedCount() == 11 - snap; }));
  EXPECT_EQ(machine.Log().back(), (std::pair<uint64_t, std::string>{11, Cmd(11)}));
}

TEST_F(RaftSnapshotTest, InstallSnapshotDuringInFlightSnapshotWinsOverTheStaleOne) {
  fs::path state = dir_ / "f";
  Machine machine;
  SnapGate gate;
  SnapshotHooks hooks = machine.Hooks(false);
  ASSERT_TRUE(SetCapture(hooks, machine, gate));
  RaftConfig config{5s, 10s, 50ms};
  config.snapshot_threshold = 10;
  auto node = std::make_unique<RaftNode>(1, std::vector<int>{2, 3}, null_net_, state, config,
                                         machine.Apply(), std::move(hooks));
  node->Start();
  GateGuard guard{gate};
  Entries entries;
  for (uint64_t i = 1; i <= 10; ++i) {
    entries.push_back({3, Cmd(i)});
  }
  ASSERT_TRUE(node->HandleAppendEntries(AppendEntriesArgs{3, 2, 0, 0, entries, 10}).success);
  ASSERT_TRUE(WaitFor([&] { return gate.entered.load() == 1; })) << "capture never serialized";
  EXPECT_EQ(gate.Copies(), (std::vector<uint64_t>{10}));

  InstallSnapshotArgs args{3, 2, 50, 3, 0, "50", true};
  args.total_size = 2;
  args.data_crc = kvstore::Crc32("50");
  InstallSnapshotReply reply{0, false};
  Joiner installer(std::thread([&] { reply = node->HandleInstallSnapshot(args); }));
  // The install finishes while the stale index-10 serializer is still blocked.
  ASSERT_TRUE(WaitFor([&] { return node->SnapshotIndex() == 50; }, 5s));
  EXPECT_EQ(ReadSnap(state).last_index, 50U);
  gate.Release();  // now the stale serializer finishes; a later one blocks again
  installer.thread.join();
  EXPECT_TRUE(reply.success);
  // Entries 51..60 make a new snapshot due; its capture needs the snapshot thread to be idle, so
  // once it happens the stale job is over and must not have written its file.
  Entries tail;
  for (uint64_t i = 51; i <= 60; ++i) {
    tail.push_back({3, Cmd(i)});
  }
  ASSERT_TRUE(node->HandleAppendEntries(AppendEntriesArgs{3, 2, 50, 3, tail, 60}).success);
  ASSERT_TRUE(WaitFor([&] { return gate.captures.load() == 2; }, 5s)) << "snapshot thread not idle";
  EXPECT_EQ(gate.Copies(), (std::vector<uint64_t>{10, 60}));
  EXPECT_EQ(node->SnapshotIndex(), 50U);
  EXPECT_EQ(ReadSnap(state).last_index, 50U);
  EXPECT_EQ(ReadSnap(state).data, "50");
  EXPECT_EQ(node->CommitIndex(), 60U);
  gate.Release();  // the fresh index-60 snapshot may land
  ASSERT_TRUE(WaitFor([&] { return node->SnapshotIndex() == 60; }, 5s));
  node->Stop();
  Machine again;
  auto reopened = Open(state, again, 10, again.Hooks());
  EXPECT_EQ(reopened->SnapshotIndex(), 60U);
  EXPECT_EQ(again.Restored(), (std::vector<std::string>{"60"}));
}

// The serializer's captured copy is dead weight once serialize() has returned: it must be freed
// before the file lock, the node mutex and the file write, not at the end of the job. The install's
// `installed` hook holds the snapshot file lock (deterministically) while the stale job's
// serializer returns, so the job is stuck right after serializing.
TEST_F(RaftSnapshotTest, SnapshotJobReleasesTheCapturedCopyAfterSerializing) {
  fs::path state = dir_ / "f";
  Machine machine;
  SnapGate gate;
  auto sentinel = std::make_shared<int>(0);
  std::weak_ptr<int> copy = sentinel;
  std::atomic<bool> installed_entered{false};
  std::atomic<bool> installed_release{false};
  SnapshotHooks hooks = machine.Hooks(false);
  hooks.capture = [&gate, &sentinel] {
    std::shared_ptr<int> owned = std::move(sentinel);
    return std::function<std::string()>([&gate, owned] { return gate.Serialize(10); });
  };
  hooks.installed = [&](uint64_t /*index*/) {
    installed_entered = true;  // the applier holds the snapshot file lock until this returns
    for (int i = 0; i < 30000 && !installed_release.load(); ++i) {
      std::this_thread::sleep_for(1ms);
    }
  };
  RaftConfig config{5s, 10s, 50ms};
  config.snapshot_threshold = 10;
  auto node = std::make_unique<RaftNode>(1, std::vector<int>{2, 3}, null_net_, state, config,
                                         machine.Apply(), std::move(hooks));
  node->Start();
  GateGuard guard{gate};
  struct Latch {
    std::atomic<bool>& flag;
    ~Latch() { flag = true; }
  } latch{installed_release};
  Entries entries;
  for (uint64_t i = 1; i <= 10; ++i) {
    entries.push_back({3, Cmd(i)});
  }
  ASSERT_TRUE(node->HandleAppendEntries(AppendEntriesArgs{3, 2, 0, 0, entries, 10}).success);
  ASSERT_TRUE(WaitFor([&] { return gate.entered.load() == 1; })) << "capture never serialized";

  InstallSnapshotArgs args{3, 2, 50, 3, 0, "50", true};
  args.total_size = 2;
  args.data_crc = kvstore::Crc32("50");
  InstallSnapshotReply reply{0, false};
  Joiner installer(std::thread([&] { reply = node->HandleInstallSnapshot(args); }));
  ASSERT_TRUE(WaitFor([&] { return installed_entered.load(); }, 5s));
  gate.ReleaseAll();  // serialize() returns; the job now waits for the file lock the install holds
  EXPECT_TRUE(WaitFor([&] { return copy.expired(); }, 2s))
      << "the captured copy outlives serialize()";
  installed_release = true;
  installer.thread.join();
  EXPECT_TRUE(reply.success);
  node->Stop();
}

TEST_F(RaftSnapshotTest, ThrowingSerializerIsNonFatalLogsOnceAndRetriesAfterTheGate) {
  fs::path state = dir_ / "n";
  Machine machine;
  SnapGate gate;
  gate.throws = true;
  gate.ReleaseAll();
  std::ostringstream captured;
  std::streambuf* original = std::cerr.rdbuf(captured.rdbuf());
  auto node = GatedSingle(state, machine, 5, gate);
  if (node == nullptr) {
    std::cerr.rdbuf(original);
    return;
  }
  ProposeRange(*node, 1, 10);  // attempts at 5 and at 10
  EXPECT_TRUE(WaitFor([&] { return machine.AppliedCount() == 10; }));
  EXPECT_TRUE(WaitFor([&] { return gate.entered.load() == 2; }));
  std::this_thread::sleep_for(100ms);
  std::cerr.rdbuf(original);
  std::string text = captured.str();
  int lines = 0;
  for (std::size_t at = text.find("raft: snapshot failed"); at != std::string::npos;
       at = text.find("raft: snapshot failed", at + 1)) {
    EXPECT_TRUE(at == 0 || text[at - 1] == '\n') << "must start a line";
    ++lines;
  }
  EXPECT_EQ(lines, 1) << text;
  EXPECT_EQ(gate.captures.load(), 2);  // not retried before another threshold of entries
  EXPECT_EQ(node->SnapshotIndex(), 0U);
  EXPECT_FALSE(fs::exists(SnapPath(state)));
  EXPECT_EQ(node->GetRole(), Role::kLeader);

  gate.throws = false;
  ProposeRange(*node, 11, 15);
  EXPECT_TRUE(WaitFor([&] { return node->SnapshotIndex() == 15; }));
  EXPECT_EQ(gate.captures.load(), 3);
  EXPECT_EQ(ReadSnap(state).data, "15");
}

// ---------------------------------------------------------------------------------------------
// Restart

TEST_F(RaftSnapshotTest, RestartRestoresSnapshotAndAppliesOnlyLaterEntries) {
  fs::path state = dir_ / "n";
  uint64_t term = 0;
  {
    Machine machine;
    auto node = Single(state, machine, 5);
    ProposeRange(*node, 1, 12);
    EXPECT_TRUE(
        WaitFor([&] { return node->SnapshotIndex() == 10 && machine.AppliedCount() == 12; }));
    term = node->Term();
    node->Stop();
  }
  {
    Machine machine;
    auto node = Open(state, machine, 5, machine.Hooks());
    EXPECT_EQ(node->SnapshotIndex(), 10U);
    EXPECT_EQ(node->LastLogIndex(), 12U);
    EXPECT_FALSE(node->EntryAt(10).has_value());
    EXPECT_EQ(node->EntryAt(11).value_or(LogEntry{0, ""}).command, Cmd(11));
    EXPECT_EQ(node->Term(), term);
    // The persisted vote for this term survives: a different candidate in the same term is refused.
    EXPECT_FALSE(node->HandleRequestVote(RequestVoteArgs{term, 5, 1000, 1000}).granted);
    EXPECT_EQ(machine.Restored(), (std::vector<std::string>{"10"}));
    node->Start();
    EXPECT_TRUE(WaitFor([&] { return node->GetRole() == Role::kLeader; }));
    EXPECT_EQ(node->Propose(Cmd(13)).value_or(0), 13U);
    EXPECT_TRUE(WaitFor([&] { return machine.AppliedCount() == 3; }));
    EXPECT_EQ(machine.Log(), (Applied{{11, Cmd(11)}, {12, Cmd(12)}, {13, Cmd(13)}}));
    EXPECT_EQ(machine.Restored(), (std::vector<std::string>{"10"}));
    EXPECT_FALSE(machine.applied_before_restore);
    EXPECT_GE(node->Term(), term);
    ProposeRange(*node, 14, 15);
    EXPECT_TRUE(WaitFor([&] { return node->SnapshotIndex() == 15; }));
    EXPECT_EQ(machine.Taken(), (std::vector<uint64_t>{15}));
    node->Stop();
  }
  {
    Machine machine;
    auto node = Open(state, machine, 5, machine.Hooks());
    EXPECT_EQ(node->SnapshotIndex(), 15U);
    EXPECT_EQ(node->LastLogIndex(), 15U);
    EXPECT_EQ(machine.Restored(), (std::vector<std::string>{"15"}));
    node->Start();
    EXPECT_TRUE(WaitFor([&] { return node->GetRole() == Role::kLeader; }));
    ProposeRange(*node, 16, 17);
    EXPECT_TRUE(WaitFor([&] { return machine.AppliedCount() == 2; }));
    EXPECT_EQ(machine.Log(), (Applied{{16, Cmd(16)}, {17, Cmd(17)}}));
    EXPECT_FALSE(machine.applied_before_restore);
  }
}

// ---------------------------------------------------------------------------------------------
// Crash windows and inconsistent files

TEST_F(RaftSnapshotTest, SnapshotWrittenButLogNotRewrittenTrimsWhenTermMatches) {
  fs::path state = dir_ / "n";
  CraftState(state, 3);
  kvstore::WriteSnapshotFile(SnapPath(state), 3, 2, "3");
  CraftLog(state, std::nullopt, {{1, "e1"}, {2, "e2"}, {2, "e3"}, {2, "e4"}, {3, "e5"}});
  {
    Machine machine;
    auto node = Open(state, machine, 0, machine.Hooks());
    EXPECT_EQ(node->SnapshotIndex(), 3U);
    EXPECT_EQ(node->LastLogIndex(), 5U);
    EXPECT_FALSE(node->EntryAt(3).has_value());
    EXPECT_EQ(node->EntryAt(4).value_or(LogEntry{0, ""}).command, "e4");
    EXPECT_EQ(node->EntryAt(5).value_or(LogEntry{0, ""}).term, 3U);
    EXPECT_EQ(machine.Restored(), (std::vector<std::string>{"3"}));
    EXPECT_EQ(node->CommitIndex(), 3U);
    // New writes use absolute indices: append at 6, then replace entry 5.
    AppendEntriesArgs append{3, 2, 5, 3, {{3, "e6"}}, 0};
    EXPECT_TRUE(node->HandleAppendEntries(append).success);
    AppendEntriesArgs replace{4, 2, 4, 2, {{4, "e5b"}}, 0};
    EXPECT_TRUE(node->HandleAppendEntries(replace).success);
    EXPECT_EQ(node->LastLogIndex(), 5U);
  }
  Machine machine;
  auto node = Open(state, machine, 0, machine.Hooks());  // recovery is deterministic
  EXPECT_EQ(node->SnapshotIndex(), 3U);
  EXPECT_EQ(node->LastLogIndex(), 5U);
  EXPECT_EQ(node->EntryAt(4).value_or(LogEntry{0, ""}).command, "e4");
  EXPECT_EQ(node->EntryAt(5).value_or(LogEntry{0, ""}).command, "e5b");
  EXPECT_EQ(node->EntryAt(5).value_or(LogEntry{0, ""}).term, 4U);
}

TEST_F(RaftSnapshotTest, SnapshotWrittenButLogNotRewrittenDiscardsLogWhenTermDiffers) {
  fs::path state = dir_ / "n";
  CraftState(state, 3);
  kvstore::WriteSnapshotFile(SnapPath(state), 3, 2, "3");
  CraftLog(state, std::nullopt, {{1, "e1"}, {1, "e2"}, {1, "e3"}, {1, "e4"}, {1, "e5"}});
  Machine machine;
  auto node = Open(state, machine, 0, machine.Hooks());
  EXPECT_EQ(node->SnapshotIndex(), 3U);
  EXPECT_EQ(node->LastLogIndex(), 3U);
  EXPECT_FALSE(node->EntryAt(4).has_value());
  EXPECT_FALSE(node->EntryAt(5).has_value());
  EXPECT_EQ(machine.Restored(), (std::vector<std::string>{"3"}));
}

TEST_F(RaftSnapshotTest, SnapshotWrittenButLogNotRewrittenDiscardsShorterLog) {
  fs::path state = dir_ / "n";
  CraftState(state, 3);
  kvstore::WriteSnapshotFile(SnapPath(state), 5, 2, "5");
  CraftLog(state, std::nullopt, {{1, "e1"}, {2, "e2"}, {2, "e3"}});
  Machine machine;
  auto node = Open(state, machine, 0, machine.Hooks());
  EXPECT_EQ(node->SnapshotIndex(), 5U);
  EXPECT_EQ(node->LastLogIndex(), 5U);
  EXPECT_FALSE(node->EntryAt(1).has_value());
  EXPECT_FALSE(node->EntryAt(3).has_value());
}

TEST_F(RaftSnapshotTest, SnapshotExactlyAtLogEndLeavesEmptyLog) {
  fs::path state = dir_ / "n";
  CraftState(state, 3);
  kvstore::WriteSnapshotFile(SnapPath(state), 3, 2, "3");
  CraftLog(state, std::nullopt, {{1, "e1"}, {2, "e2"}, {2, "e3"}});
  Machine machine;
  auto node = Open(state, machine, 0, machine.Hooks());
  EXPECT_EQ(node->SnapshotIndex(), 3U);
  EXPECT_EQ(node->LastLogIndex(), 3U);
  EXPECT_FALSE(node->EntryAt(3).has_value());
}

TEST_F(RaftSnapshotTest, LogBaseAheadOfMissingSnapshotThrows) {
  fs::path state = dir_ / "n";
  CraftState(state, 3);
  CraftLog(state, 5, {{2, "e6"}});
  Machine machine;
  EXPECT_THROW(Open(state, machine, 0, machine.Hooks()), std::runtime_error);
}

TEST_F(RaftSnapshotTest, LogBaseAheadOfOlderSnapshotThrows) {
  fs::path state = dir_ / "n";
  CraftState(state, 3);
  kvstore::WriteSnapshotFile(SnapPath(state), 3, 2, "3");
  CraftLog(state, 5, {{2, "e6"}});
  Machine machine;
  EXPECT_THROW(Open(state, machine, 0, machine.Hooks()), std::runtime_error);
}

TEST_F(RaftSnapshotTest, CorruptSnapshotFileThrows) {
  fs::path state = dir_ / "n";
  CraftState(state, 3);
  {
    std::ofstream out(SnapPath(state));
    out << "this is not a snapshot file at all, just some bytes that are long enough";
  }
  Machine machine;
  EXPECT_THROW(Open(state, machine, 0, machine.Hooks()), std::runtime_error);
}

TEST_F(RaftSnapshotTest, SnapshotWithoutRestoreHookThrows) {
  fs::path state = dir_ / "n";
  CraftState(state, 3);
  kvstore::WriteSnapshotFile(SnapPath(state), 3, 2, "3");
  Machine machine;
  EXPECT_THROW(Open(state, machine, 0, machine.Hooks(true, false)), std::runtime_error);
  EXPECT_THROW(Open(state, machine, 0, {}), std::runtime_error);
}

TEST_F(RaftSnapshotTest, TermBelowSnapshotTermThrows) {
  fs::path state = dir_ / "n";
  CraftState(state, 3);
  kvstore::WriteSnapshotFile(SnapPath(state), 3, 5, "3");
  Machine machine;
  EXPECT_THROW(Open(state, machine, 0, machine.Hooks()), std::runtime_error);
}

TEST_F(RaftSnapshotTest, NoStateFileMeansTermBelowSnapshotTermThrows) {
  fs::path state = dir_ / "n";
  kvstore::WriteSnapshotFile(SnapPath(state), 3, 1, "3");
  Machine machine;
  EXPECT_THROW(Open(state, machine, 0, machine.Hooks()), std::runtime_error);
}

TEST_F(RaftSnapshotTest, SnapshotIndexAbsurdlyLargeThrows) {
  fs::path state = dir_ / "n";
  CraftState(state, 3);
  kvstore::WriteSnapshotFile(SnapPath(state), (uint64_t{1} << 62) + 1, 2, "3");
  Machine machine;
  EXPECT_THROW(Open(state, machine, 0, machine.Hooks()), std::runtime_error);
}

TEST_F(RaftSnapshotTest, SnapshotWithIndexButZeroTermThrows) {
  fs::path state = dir_ / "n";
  CraftState(state, 3);
  kvstore::WriteSnapshotFile(SnapPath(state), 3, 0, "3");
  Machine machine;
  EXPECT_THROW(Open(state, machine, 0, machine.Hooks()), std::runtime_error);
}

// ---------------------------------------------------------------------------------------------
// Votes

TEST_F(RaftSnapshotTest, EmptyLogAfterSnapshotReportsSnapshotTermForVotes) {
  fs::path state = dir_ / "n";
  CraftState(state, 3);
  kvstore::WriteSnapshotFile(SnapPath(state), 4, 3, "4");
  Machine machine;
  auto node = Open(state, machine, 0, machine.Hooks());
  EXPECT_FALSE(node->HandleRequestVote(RequestVoteArgs{4, 2, 100, 2}).granted);  // older last term
  EXPECT_FALSE(node->HandleRequestVote(RequestVoteArgs{5, 2, 3, 3}).granted);    // shorter
  EXPECT_TRUE(node->HandleRequestVote(RequestVoteArgs{6, 2, 4, 3}).granted);     // equal
  EXPECT_TRUE(node->HandleRequestVote(RequestVoteArgs{7, 3, 1, 4}).granted);     // newer term wins
}

TEST_F(RaftSnapshotTest, EmptyLogAfterCompactionReportsSnapshotTermForVotes) {
  fs::path state = dir_ / "n";
  Machine machine;
  auto node = Single(state, machine, 5);
  ProposeRange(*node, 1, 5);
  EXPECT_TRUE(WaitFor([&] { return node->SnapshotIndex() == 5; }));
  node->Stop();
  uint64_t snap_term = ReadSnap(state).last_term;
  ASSERT_GE(snap_term, 1U);
  uint64_t term = node->Term() + 10;
  EXPECT_EQ(node->LastLogIndex(), 5U);
  EXPECT_FALSE(node->HandleRequestVote(RequestVoteArgs{term, 2, 100, snap_term - 1}).granted);
  EXPECT_FALSE(node->HandleRequestVote(RequestVoteArgs{term + 1, 2, 4, snap_term}).granted);
  EXPECT_TRUE(node->HandleRequestVote(RequestVoteArgs{term + 2, 2, 5, snap_term}).granted);
}

// ---------------------------------------------------------------------------------------------
// AppendEntries on a compacted node (snapshot at 5 with term 2, node term 3)

TEST_F(RaftSnapshotTest, AppendEntriesPartiallyOverlappingSnapshotAppendsOnlyTheRest) {
  auto node = Compacted({{2, "c6"}, {3, "c7"}});
  AppendEntriesArgs args{3, 2, 3, 1, {{1, "a4"}, {2, "a5"}, {2, "c6"}, {3, "c7"}, {3, "n8"}}, 8};
  AppendEntriesReply reply = node->HandleAppendEntries(args);
  EXPECT_TRUE(reply.success);
  EXPECT_EQ(reply.conflict_index, 8U);
  EXPECT_EQ(node->SnapshotIndex(), 5U);
  EXPECT_EQ(node->LastLogIndex(), 8U);
  EXPECT_FALSE(node->EntryAt(5).has_value());
  EXPECT_EQ(node->EntryAt(6).value_or(LogEntry{0, ""}).command, "c6");
  EXPECT_EQ(node->EntryAt(8).value_or(LogEntry{0, ""}).command, "n8");
  EXPECT_EQ(node->CommitIndex(), 8U);
}

TEST_F(RaftSnapshotTest, AppendEntriesPartiallyOverlappingSnapshotOnEmptyTail) {
  auto node = Compacted({});
  AppendEntriesArgs args{3, 2, 4, 1, {{2, "a5"}, {2, "x"}}, 0};
  EXPECT_TRUE(node->HandleAppendEntries(args).success);
  EXPECT_EQ(node->LastLogIndex(), 6U);
  EXPECT_EQ(node->EntryAt(6).value_or(LogEntry{0, ""}).command, "x");
}

TEST_F(RaftSnapshotTest, AppendEntriesFullyCoveredBySnapshotChangesNothing) {
  auto node = Compacted({{2, "c6"}, {3, "c7"}});
  AppendEntriesArgs args{3, 2, 2, 1, {{1, "a3"}, {1, "a4"}, {2, "a5"}}, 100};
  AppendEntriesReply reply = node->HandleAppendEntries(args);
  EXPECT_TRUE(reply.success);
  EXPECT_EQ(node->LastLogIndex(), 7U);
  EXPECT_EQ(node->CommitIndex(), 5U);
  EXPECT_EQ(node->EntryAt(6).value_or(LogEntry{0, ""}).command, "c6");
  EXPECT_EQ(node->EntryAt(7).value_or(LogEntry{0, ""}).command, "c7");
}

TEST_F(RaftSnapshotTest, AppendEntriesWithMismatchingTermAtSnapshotIndexIsRejected) {
  auto node = Compacted({{2, "c6"}, {3, "c7"}});
  AppendEntriesArgs args{3, 2, 3, 1, {{1, "a4"}, {3, "bad5"}, {3, "c6x"}}, 0};
  EXPECT_FALSE(node->HandleAppendEntries(args).success);
  EXPECT_EQ(node->LastLogIndex(), 7U);
  EXPECT_EQ(node->EntryAt(6).value_or(LogEntry{0, ""}).command, "c6");
}

TEST_F(RaftSnapshotTest, AppendEntriesPrevAtSnapshotIndexIsCheckedAgainstSnapshotTerm) {
  auto node = Compacted({{2, "c6"}, {3, "c7"}});
  AppendEntriesArgs same{3, 2, 5, 2, {{2, "c6"}, {3, "c7"}, {3, "n8"}}, 0};
  EXPECT_TRUE(node->HandleAppendEntries(same).success);
  EXPECT_EQ(node->LastLogIndex(), 8U);
  AppendEntriesArgs wrong{3, 2, 5, 3, {{3, "zz"}}, 0};
  AppendEntriesReply reply = node->HandleAppendEntries(wrong);
  EXPECT_FALSE(reply.success);
  EXPECT_GE(reply.conflict_index, 6U);
  EXPECT_EQ(node->LastLogIndex(), 8U);
  AppendEntriesArgs older{3, 2, 5, 1, {}, 0};
  EXPECT_FALSE(node->HandleAppendEntries(older).success);
}

TEST_F(RaftSnapshotTest, HeartbeatOnNodeWithEmptyTail) {
  auto node = Compacted({});
  EXPECT_TRUE(node->HandleAppendEntries(AppendEntriesArgs{3, 2, 5, 2, {}, 0}).success);
  EXPECT_EQ(node->CommitIndex(), 5U);
  AppendEntriesReply reply = node->HandleAppendEntries(AppendEntriesArgs{3, 2, 5, 3, {}, 0});
  EXPECT_FALSE(reply.success);
  EXPECT_GE(reply.conflict_index, 6U);
  reply = node->HandleAppendEntries(AppendEntriesArgs{3, 2, 6, 3, {}, 0});
  EXPECT_FALSE(reply.success);
  EXPECT_EQ(reply.conflict_index, 6U);
}

TEST_F(RaftSnapshotTest, AppendEntriesPrevBeyondLogHintsLastIndexPlusOne) {
  auto node = Compacted({{2, "c6"}, {3, "c7"}});
  AppendEntriesReply reply = node->HandleAppendEntries(AppendEntriesArgs{3, 2, 50, 3, {}, 0});
  EXPECT_FALSE(reply.success);
  EXPECT_EQ(reply.conflict_index, 8U);
}

TEST_F(RaftSnapshotTest, ConflictHintNeverPointsIntoTheSnapshot) {
  auto node = Compacted({{3, "c6"}, {3, "c7"}}, 3);
  AppendEntriesReply reply = node->HandleAppendEntries(AppendEntriesArgs{3, 2, 7, 2, {}, 0});
  EXPECT_FALSE(reply.success);
  EXPECT_EQ(reply.conflict_index, 6U);
}

TEST_F(RaftSnapshotTest, AppendEntriesDecreasingTermsAreRejectedWithoutChange) {
  auto node = Compacted({{2, "c6"}, {3, "c7"}});
  AppendEntriesArgs args{3, 2, 3, 1, {{2, "a4"}, {1, "a5"}, {3, "n"}}, 0};
  EXPECT_FALSE(node->HandleAppendEntries(args).success);
  EXPECT_EQ(node->LastLogIndex(), 7U);
}

TEST_F(RaftSnapshotTest, ForgedAppendEntriesNeverBreakCompactedNode) {
  auto node = Compacted({{2, "c6"}, {3, "c7"}});
  const std::vector<uint64_t> prevs = {
      0, 1, 4, 5, 6, 7, 8, uint64_t{1} << 40, UINT64_MAX - 1, UINT64_MAX};
  const std::vector<Entries> shapes = {
      {},
      {{1, "a"}},
      {{2, "a"}, {2, "b"}},
      {{1, "a"}, {2, "b"}, {2, "c"}, {3, "d"}, {3, "e"}, {3, "f"}},
      {{3, "a"}, {2, "b"}},
      {{0, "a"}},
      {{9, "a"}},
      {{3, "a"}, {3, "b"}, {3, "c"}, {3, "d"}, {3, "e"}, {3, "f"}, {3, "g"}, {3, "h"}, {3, "i"}},
  };
  for (uint64_t prev : prevs) {
    for (uint64_t prev_term : {0U, 1U, 2U, 3U}) {
      for (const Entries& entries : shapes) {
        for (uint64_t commit : {uint64_t{0}, uint64_t{6}, uint64_t{100}, UINT64_MAX}) {
          node->HandleAppendEntries(AppendEntriesArgs{3, 2, prev, prev_term, entries, commit});
          ASSERT_EQ(node->SnapshotIndex(), 5U);
          ASSERT_GE(node->LastLogIndex(), 5U);
          ASSERT_GE(node->CommitIndex(), 5U);
          ASSERT_LE(node->CommitIndex(), node->LastLogIndex());
          for (uint64_t i = 0; i <= 5; ++i) {
            ASSERT_FALSE(node->EntryAt(i).has_value());
          }
        }
      }
    }
  }
}

// ---------------------------------------------------------------------------------------------
// Leader whose peer needs entries below its snapshot (InstallSnapshot comes in a later step)

TEST_F(RaftSnapshotTest, LeaderSkipsPeerNeedingEntriesBelowSnapshotAndStillCommits) {
  FakeNetwork net;
  RecordingTransport leader_net(net.TransportFor(0));
  std::deque<Machine> machines(3);
  std::vector<std::unique_ptr<RaftNode>> nodes;
  RaftConfig config{100ms, 200ms, 20ms};
  for (int id = 0; id < 3; ++id) {
    fs::path state = dir_ / ("node" + std::to_string(id));
    if (id != 1) {  // node 1 has an empty log and no snapshot
      CraftState(state, 2);
      kvstore::WriteSnapshotFile(SnapPath(state), 5, 2, "5");
      CraftLog(state, 5, {{2, "c6"}, {2, "c7"}});
    }
    std::vector<int> peers;
    for (int p = 0; p < 3; ++p) {
      if (p != id) {
        peers.push_back(p);
      }
    }
    kvstore::Transport* transport = &net.TransportFor(id);
    if (id == 0) {
      transport = &leader_net;
    }
    Machine& machine = machines[static_cast<std::size_t>(id)];
    nodes.push_back(std::make_unique<RaftNode>(id, peers, *transport, state, config,
                                               machine.Apply(), machine.Hooks()));
    net.Register(id, nodes.back().get());
  }
  nodes[0]->Start();  // only node 0 runs timers; the others answer RPCs
  EXPECT_TRUE(WaitFor([&] { return nodes[0]->GetRole() == Role::kLeader; }));
  EXPECT_EQ(nodes[0]->Propose("x").value_or(0), 8U);
  EXPECT_TRUE(
      WaitFor([&] { return nodes[0]->CommitIndex() == 8 && nodes[2]->LastLogIndex() == 8; }));
  EXPECT_TRUE(WaitFor([&] { return machines[0].AppliedCount() == 3; }));
  std::this_thread::sleep_for(300ms);  // several more rounds
  EXPECT_EQ(nodes[0]->GetRole(), Role::kLeader);
  EXPECT_EQ(nodes[1]->LastLogIndex(), 0U);  // not advanced: needs InstallSnapshot
  EXPECT_EQ(nodes[1]->CommitIndex(), 0U);
  // 6 and 7 were uncommitted at restore and commit together with 8, each applied once.
  EXPECT_EQ(machines[0].Log(), (Applied{{6, "c6"}, {7, "c7"}, {8, "x"}}));
  for (const auto& [peer, args] : leader_net.Sent()) {
    EXPECT_GE(args.prev_log_index, 5U) << "peer " << peer;
    if (args.prev_log_index >= 5 && args.prev_log_index <= 7) {
      EXPECT_EQ(args.prev_log_term, 2U) << "peer " << peer;
    }
    if (args.prev_log_index == 8) {
      EXPECT_EQ(args.prev_log_term, 3U) << "peer " << peer;
    }
  }
  for (auto& node : nodes) {
    node->Stop();
  }
}

// Forwards to the fake network, records every AppendEntries and can answer the first `count`
// AppendEntries to one peer with a forged failure reply instead of delivering them.
class ScriptTransport : public kvstore::Transport {
 public:
  struct Sent {
    int peer;
    AppendEntriesArgs args;
  };
  explicit ScriptTransport(kvstore::Transport& inner) : inner_(inner) {}
  std::optional<kvstore::RequestVoteReply> RequestVote(int peer,
                                                       const RequestVoteArgs& args) override {
    return inner_.RequestVote(peer, args);
  }
  std::optional<AppendEntriesReply> AppendEntries(int peer,
                                                  const AppendEntriesArgs& args) override {
    {
      std::lock_guard<std::mutex> lock(mutex_);
      sent_.push_back({peer, args});
      if (peer == forge_peer_ && forge_left_ > 0) {
        --forge_left_;
        return AppendEntriesReply{0, false, forge_conflict_};
      }
    }
    return inner_.AppendEntries(peer, args);
  }
  // NOLINTNEXTLINE(bugprone-easily-swappable-parameters): (peer, conflict, count) are distinct
  void Forge(int peer, uint64_t conflict_index, int count) {
    std::lock_guard<std::mutex> lock(mutex_);
    forge_peer_ = peer;
    forge_conflict_ = conflict_index;
    forge_left_ = count;
  }
  std::vector<Sent> SentSince(std::size_t from) {
    std::lock_guard<std::mutex> lock(mutex_);
    return {sent_.begin() + static_cast<std::ptrdiff_t>(from), sent_.end()};
  }
  std::size_t Count() {
    std::lock_guard<std::mutex> lock(mutex_);
    return sent_.size();
  }

 private:
  kvstore::Transport& inner_;
  std::mutex mutex_;
  std::vector<Sent> sent_;
  int forge_peer_ = -1;
  uint64_t forge_conflict_ = 0;
  int forge_left_ = 0;
};

// Three nodes; only node 0 runs timers (leader). Nodes in `crafted` hold snapshot 5 (term 2) plus
// entries 6 and 7 (term 2); the others have an empty log and no snapshot.
class LagCluster {
 public:
  LagCluster(const fs::path& dir, const std::vector<int>& crafted)
      : leader_net_(net_.TransportFor(0)), machines_(3) {
    RaftConfig config{300ms, 600ms, 20ms};
    for (int id = 0; id < 3; ++id) {
      fs::path state = dir / ("node" + std::to_string(id));
      for (int c : crafted) {
        if (c == id) {
          CraftState(state, 2);
          kvstore::WriteSnapshotFile(SnapPath(state), 5, 2, "5");
          CraftLog(state, 5, {{2, "c6"}, {2, "c7"}});
        }
      }
      std::vector<int> peers;
      for (int p = 0; p < 3; ++p) {
        if (p != id) {
          peers.push_back(p);
        }
      }
      kvstore::Transport* transport = &net_.TransportFor(id);
      if (id == 0) {
        transport = &leader_net_;
      }
      Machine& machine = machines_[static_cast<std::size_t>(id)];
      nodes_.push_back(std::make_unique<RaftNode>(id, peers, *transport, state, config,
                                                  machine.Apply(), machine.Hooks()));
      net_.Register(id, nodes_.back().get());
    }
  }
  ~LagCluster() {
    for (auto& node : nodes_) {
      node->Stop();
    }
  }
  LagCluster(const LagCluster&) = delete;
  LagCluster& operator=(const LagCluster&) = delete;

  bool StartLeader() {
    nodes_[0]->Start();
    return WaitFor([&] { return nodes_[0]->GetRole() == Role::kLeader; });
  }
  RaftNode& N(std::size_t i) { return *nodes_.at(i); }
  FakeNetwork& Net() { return net_; }
  ScriptTransport& Leader() { return leader_net_; }

 private:
  FakeNetwork net_;
  ScriptTransport leader_net_;
  std::deque<Machine> machines_;
  std::vector<std::unique_ptr<RaftNode>> nodes_;
};

// Checks the messages the leader sent to `peer` in the window since `from`: a lagging peer gets
// heartbeats at the heartbeat cadence that only carry the snapshot position, never entries.
void ExpectSnapshotHeartbeats(const std::vector<ScriptTransport::Sent>& window, int peer) {
  std::size_t count = 0;
  for (const auto& sent : window) {
    if (sent.peer != peer) {
      continue;
    }
    ++count;
    EXPECT_GE(sent.args.prev_log_index, 5U);
    EXPECT_TRUE(sent.args.entries.empty());
    if (sent.args.prev_log_index == 5) {
      EXPECT_EQ(sent.args.prev_log_term, 2U);
    }
  }
  EXPECT_GE(count, 5U) << "peer " << peer << " starved";
  EXPECT_LE(count, 30U) << "peer " << peer << " busy loop";
}

TEST_F(RaftSnapshotTest, LaggingPeerGetsSnapshotIndexHeartbeatEveryRoundAndIsNeverAdvanced) {
  LagCluster cluster(dir_, {0});
  ASSERT_TRUE(cluster.StartLeader());
  std::this_thread::sleep_for(100ms);  // the first replies move next_index below the snapshot
  std::size_t from = cluster.Leader().Count();
  std::this_thread::sleep_for(300ms);
  auto window = cluster.Leader().SentSince(from);
  for (int peer : {1, 2}) {
    ExpectSnapshotHeartbeats(window, peer);
    for (const auto& sent : window) {
      if (sent.peer == peer) {
        EXPECT_EQ(sent.args.prev_log_index,
                  5U);  // next_index stayed at snapshot_index + 1 or below
      }
    }
    EXPECT_EQ(cluster.N(static_cast<std::size_t>(peer)).LastLogIndex(), 0U);
  }
  for (const auto& sent : cluster.Leader().SentSince(0)) {
    EXPECT_TRUE(sent.args.entries.empty());
  }
}

TEST_F(RaftSnapshotTest, ForgedLowConflictIndexNeverCutsOffOrBusyLoopsAPeer) {
  for (uint64_t conflict : {uint64_t{0}, uint64_t{1}, uint64_t{5}, UINT64_MAX}) {
    SCOPED_TRACE("conflict_index " + std::to_string(conflict));
    fs::path dir = dir_ / ("forged" + std::to_string(next_++));
    fs::create_directories(dir);
    LagCluster cluster(dir, {0});
    cluster.Leader().Forge(2, conflict, 1000000);
    ASSERT_TRUE(cluster.StartLeader());
    std::this_thread::sleep_for(100ms);
    std::size_t from = cluster.Leader().Count();
    std::this_thread::sleep_for(300ms);
    ExpectSnapshotHeartbeats(cluster.Leader().SentSince(from), 2);
    for (const auto& sent : cluster.Leader().SentSince(0)) {
      EXPECT_GE(sent.args.prev_log_index, 5U);
    }
  }
}

TEST_F(RaftSnapshotTest, PeerCutOffByForgedReplyIsServedAgainAndCountsForCommit) {
  LagCluster cluster(dir_, {0, 1});  // node 2 is empty and never helps
  cluster.Leader().Forge(1, 1, 3);   // the first three rounds to node 1 are answered "start at 1"
  ASSERT_TRUE(cluster.StartLeader());
  EXPECT_EQ(cluster.N(0).Propose("x").value_or(0), 8U);
  EXPECT_TRUE(WaitFor([&] { return cluster.N(0).CommitIndex() == 8; }, 3s));
  EXPECT_EQ(cluster.N(1).LastLogIndex(), 8U);
  EXPECT_EQ(cluster.N(0).Propose("y").value_or(0), 9U);
  EXPECT_TRUE(WaitFor(
      [&] { return cluster.N(0).CommitIndex() == 9 && cluster.N(1).LastLogIndex() == 9; }, 3s));
  EXPECT_EQ(cluster.N(2).LastLogIndex(), 0U);
  for (const auto& sent : cluster.Leader().SentSince(0)) {
    EXPECT_GE(sent.args.prev_log_index, 5U);
    if (sent.peer == 2) {
      EXPECT_TRUE(sent.args.entries.empty());
    }
  }
}

TEST_F(RaftSnapshotTest, LaggingPeerReplyStillConfirmsLeadershipForReadIndex) {
  LagCluster cluster(dir_, {0, 1});
  ASSERT_TRUE(cluster.StartLeader());
  EXPECT_EQ(cluster.N(0).Propose("x").value_or(0), 8U);
  EXPECT_TRUE(WaitFor([&] { return cluster.N(0).CommitIndex() == 8; }, 3s));
  EXPECT_GE(cluster.N(0).ReadIndex(2s).value_or(0), 8U);
  // Node 1 goes away: the empty node 2 still answers every heartbeat (a failure reply carrying the
  // leader's term), which confirms leadership, but it can never match entries, so nothing commits.
  cluster.Net().Isolate(1);
  EXPECT_GE(cluster.N(0).ReadIndex(2s).value_or(0), 8U);
  EXPECT_EQ(cluster.N(0).Propose("y").value_or(0), 9U);
  std::this_thread::sleep_for(200ms);
  EXPECT_EQ(cluster.N(0).CommitIndex(), 8U);
  EXPECT_EQ(cluster.N(2).LastLogIndex(), 0U);
}

// ---------------------------------------------------------------------------------------------
// Three-node cluster

class TestCluster {
 public:
  // NOLINTNEXTLINE(bugprone-easily-swappable-parameters): (size, threshold) are distinct
  TestCluster(fs::path dir, int size, uint64_t threshold)
      : dir_(std::move(dir)), size_(size), threshold_(threshold) {
    for (int i = 0; i < size_; ++i) {
      machines_.push_back(std::make_unique<Machine>());
      nodes_.push_back(nullptr);
      MakeNode(i);
    }
  }
  ~TestCluster() { StopAll(); }
  TestCluster(const TestCluster&) = delete;
  TestCluster& operator=(const TestCluster&) = delete;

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
  // Stops node i and starts a fresh one on the same files; the old object stays alive (isolated)
  // so that an in-flight RPC can never touch freed memory.
  void Restart(int i) {
    auto at = static_cast<std::size_t>(i);
    net_.Isolate(i);
    nodes_[at]->Stop();
    graveyard_.push_back(std::move(nodes_[at]));
    graveyard_machines_.push_back(std::move(machines_[at]));
    machines_[at] = std::make_unique<Machine>();
    MakeNode(i);
    net_.Heal(i);
    nodes_[at]->Start();
  }
  Machine& M(int i) { return *machines_.at(static_cast<std::size_t>(i)); }
  RaftNode& N(int i) { return *nodes_.at(static_cast<std::size_t>(i)); }
  int Size() const { return size_; }

  std::optional<uint64_t> ProposeOnLeader(const std::string& command) {
    auto deadline = std::chrono::steady_clock::now() + 10s;
    while (std::chrono::steady_clock::now() < deadline) {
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
  bool AllApplied(std::size_t count) {
    for (int i = 0; i < size_; ++i) {
      if (M(i).AppliedCount() < count) {
        return false;
      }
    }
    return true;
  }
  bool AllSnapshotIndex(uint64_t index) {
    for (int i = 0; i < size_; ++i) {
      if (N(i).SnapshotIndex() != index) {
        return false;
      }
    }
    return true;
  }

 private:
  void MakeNode(int i) {
    auto at = static_cast<std::size_t>(i);
    std::vector<int> peers;
    for (int p = 0; p < size_; ++p) {
      if (p != i) {
        peers.push_back(p);
      }
    }
    RaftConfig config{300ms, 600ms, 50ms};
    config.snapshot_threshold = threshold_;
    nodes_[at] = std::make_unique<RaftNode>(i, peers, net_.TransportFor(i),
                                            dir_ / ("node" + std::to_string(i)), config,
                                            machines_[at]->Apply(), machines_[at]->Hooks());
    net_.Register(i, nodes_[at].get());
  }

  fs::path dir_;
  int size_;
  uint64_t threshold_;
  FakeNetwork net_;
  std::vector<std::unique_ptr<Machine>> machines_;
  std::vector<std::unique_ptr<RaftNode>> nodes_;
  std::vector<std::unique_ptr<RaftNode>> graveyard_;
  std::vector<std::unique_ptr<Machine>> graveyard_machines_;
};

TEST_F(RaftSnapshotTest, ClusterCompactsAppliesOnceInOrderAndRestartsFromSnapshots) {
  Applied expected;
  for (uint64_t i = 1; i <= 60; ++i) {
    expected.emplace_back(i, "cmd-" + std::to_string(i));
  }
  {
    TestCluster cluster(dir_, 3, 5);
    cluster.StartAll();
    for (uint64_t i = 1; i <= 60; ++i) {
      EXPECT_EQ(cluster.ProposeOnLeader("cmd-" + std::to_string(i)).value_or(0), i);
    }
    EXPECT_TRUE(WaitFor([&] { return cluster.AllApplied(60); }, 30s));
    EXPECT_TRUE(WaitFor([&] { return cluster.AllSnapshotIndex(60); }, 30s));
    for (int i = 0; i < cluster.Size(); ++i) {
      EXPECT_EQ(cluster.M(i).Log(), expected) << "node " << i;
      EXPECT_GT(cluster.N(i).SnapshotIndex(), 0U);
      EXPECT_LE(cluster.N(i).SnapshotIndex(), 60U);
      EXPECT_EQ(cluster.N(i).LastLogIndex(), 60U);
    }
    cluster.StopAll();
  }
  TestCluster cluster(dir_, 3, 5);
  for (int i = 0; i < cluster.Size(); ++i) {
    EXPECT_EQ(cluster.M(i).Restored(), (std::vector<std::string>{"60"})) << "node " << i;
    EXPECT_EQ(cluster.N(i).SnapshotIndex(), 60U);
  }
  cluster.StartAll();
  EXPECT_EQ(cluster.ProposeOnLeader("after").value_or(0), 61U);
  EXPECT_TRUE(WaitFor([&] { return cluster.AllApplied(1); }, 30s));
  for (int i = 0; i < cluster.Size(); ++i) {
    EXPECT_EQ(cluster.M(i).Log(), (Applied{{61, "after"}})) << "node " << i;
    EXPECT_FALSE(cluster.M(i).applied_before_restore);
  }
  for (uint64_t i = 62; i <= 65; ++i) {
    EXPECT_EQ(cluster.ProposeOnLeader("after" + std::to_string(i)).value_or(0), i);
  }
  EXPECT_TRUE(WaitFor([&] { return cluster.AllSnapshotIndex(65); }, 30s));
}

TEST_F(RaftSnapshotTest, CaughtUpFollowerRestartsFromSnapshotWhileOthersKeepCompacting) {
  TestCluster cluster(dir_, 3, 5);
  cluster.StartAll();
  for (uint64_t i = 1; i <= 20; ++i) {
    EXPECT_EQ(cluster.ProposeOnLeader("cmd-" + std::to_string(i)).value_or(0), i);
  }
  EXPECT_TRUE(WaitFor([&] { return cluster.AllApplied(20); }, 30s));
  EXPECT_TRUE(WaitFor([&] { return cluster.AllSnapshotIndex(20); }, 30s));
  int follower = 0;
  while (cluster.N(follower).GetRole() == Role::kLeader) {
    ++follower;
  }
  cluster.Restart(follower);
  EXPECT_EQ(cluster.M(follower).Restored(), (std::vector<std::string>{"20"}));
  for (uint64_t i = 21; i <= 25; ++i) {
    EXPECT_EQ(cluster.ProposeOnLeader("cmd-" + std::to_string(i)).value_or(0), i);
  }
  EXPECT_TRUE(WaitFor([&] { return cluster.M(follower).AppliedCount() == 5; }, 30s));
  Applied tail;
  for (uint64_t i = 21; i <= 25; ++i) {
    tail.emplace_back(i, "cmd-" + std::to_string(i));
  }
  EXPECT_EQ(cluster.M(follower).Log(), tail);
  EXPECT_FALSE(cluster.M(follower).applied_before_restore);
  EXPECT_TRUE(WaitFor([&] { return cluster.AllSnapshotIndex(25); }, 30s));
}

}  // namespace
