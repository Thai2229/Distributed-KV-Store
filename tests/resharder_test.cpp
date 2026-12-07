#include "kvstore/resharder.h"

#include <gtest/gtest.h>

#include <algorithm>
#include <array>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <memory>
#include <stdexcept>
#include <string>
#include <thread>
#include <utility>
#include <vector>

#include "fake_admin.h"
#include "kvstore/shard_map.h"
#include "kvstore/slot_table.h"

namespace {

using fake::Call;
using fake::FakeCluster;
using fake::Fault;
using kvstore::ReshardConfig;
using kvstore::Resharder;
using kvstore::SlotState;
using Mode = Resharder::Mode;

constexpr uint32_t kSlot = 5;  // owned by shard 0 of 2 or 3

struct Crash {};

// A 3-replica, `shards`-shard fake plus a Resharder factory. The after_step hook checks the
// safety invariants after every step and can simulate a coordinator crash.
class ReshardTest : public ::testing::Test {
 protected:
  void Init(uint32_t shards) {
    fake_ = std::make_unique<FakeCluster>(shards);
    config_.max_attempts = 6;
    config_.backoff_min = std::chrono::milliseconds(1);
    config_.backoff_max = std::chrono::milliseconds(2);
    config_.page_bytes = 40;
    config_.progress = [this](const std::string& line) { lines_.push_back(line); };
    config_.after_step = [this](const std::string& step, uint32_t) {
      steps_.push_back(step);
      EXPECT_EQ(fake_->CheckInvariants(), "") << "after " << step;
      if (step == crash_at_) {
        throw Crash{};
      }
    };
  }
  void SetUp() override { Init(2); }

  // NOLINTNEXTLINE(bugprone-easily-swappable-parameters): test helper, (shard, slot, n)
  void SeedKeys(uint32_t shard, uint32_t slot, int n) {
    int found = 0;
    for (int i = 0; found < n; ++i) {
      std::string key = "k" + std::to_string(i);
      if (kvstore::SlotOf(key) == slot) {
        fake_->Seed(shard, slot, key, "value-of-" + key);
        ++found;
      }
    }
  }

  Resharder::Result Run(Mode mode, const std::vector<uint32_t>& slots, uint32_t from, uint32_t to) {
    Resharder resharder(fake_->Map(), *fake_, config_);
    return resharder.Run(mode, slots, from, to);
  }

  // Runs until the simulated crash at `step` (the run must not finish).
  void CrashAt(const std::string& step, Mode mode = Mode::kMove, uint32_t from = 0,
               uint32_t to = 1) {
    crash_at_ = step;
    EXPECT_THROW(Run(mode, {kSlot}, from, to), Crash);
    crash_at_.clear();
  }

  std::size_t Index(const std::string& prefix) const {
    for (std::size_t i = 0; i < fake_->log.size(); ++i) {
      if (fake_->log[i].starts_with(prefix)) {
        return i;
      }
    }
    return fake_->log.size();
  }
  bool Sent(const std::string& prefix) const { return Index(prefix) < fake_->log.size(); }

  // `from` serves nothing and stores nothing, `to` owns the slot and has every acked key.
  void ExpectMoved(uint32_t from, uint32_t to, uint32_t slot = kSlot) {
    EXPECT_EQ(fake_->Info(to, slot).state, SlotState::kOwned);
    EXPECT_EQ(fake_->Info(from, slot).state, SlotState::kNotOwned);
    EXPECT_EQ(fake_->Info(from, slot).owner, to);
    EXPECT_EQ(fake_->Info(to, slot).ver, fake_->Info(from, slot).ver);
    EXPECT_TRUE(fake_->At(from).data[slot].empty());
    for (const auto& [key, value] : fake_->Acked()) {
      if (kvstore::SlotOf(key) == slot) {
        EXPECT_EQ(fake_->At(to).data[slot][key], value) << key;
      }
    }
    EXPECT_EQ(fake_->CheckInvariants(), "");
  }
  // Both shards serve as before: `owner` owns and serves writes, `other` owns nothing of it.
  void ExpectQuiet(uint32_t owner, uint32_t other, uint32_t slot = kSlot) {
    EXPECT_EQ(fake_->Info(owner, slot).state, SlotState::kOwned);
    EXPECT_EQ(fake_->At(owner).table.Serves(slot, true), kvstore::ServeResult::kServe);
    EXPECT_EQ(fake_->Info(other, slot).state, SlotState::kNotOwned);
    EXPECT_TRUE(fake_->At(other).data[slot].empty());
    for (const auto& [key, value] : fake_->Acked()) {
      if (kvstore::SlotOf(key) == slot) {
        EXPECT_EQ(fake_->At(owner).data[slot][key], value) << key;
      }
    }
  }
  static bool Contains(const std::string& text, const std::string& part) {
    return text.find(part) != std::string::npos;
  }

  std::unique_ptr<FakeCluster> fake_;
  ReshardConfig config_;
  std::vector<std::string> lines_;
  std::vector<std::string> steps_;
  std::string crash_at_;
};

// ---- happy path ----

TEST_F(ReshardTest, MovesASlotWithItsDataAndLeavesTheSourceEmptyAndUnowned) {
  SeedKeys(0, kSlot, 20);
  auto result = Run(Mode::kMove, {kSlot}, 0, 1);
  ASSERT_TRUE(result.ok) << result.error;
  ExpectMoved(0, 1);
  EXPECT_EQ(fake_->Info(1, kSlot).ver, 2U);
  EXPECT_EQ(fake_->At(1).data[kSlot].size(), 20U);
  std::vector<std::string> expected = {"import-begin", "export-begin", "copy-page",     "copy",
                                       "verify",       "handoff",      "import-commit", "purge"};
  std::vector<std::string> distinct;
  for (const auto& step : steps_) {
    if (distinct.empty() || distinct.back() != step) {
      distinct.push_back(step);
    }
  }
  EXPECT_EQ(distinct, expected);
  EXPECT_FALSE(lines_.empty());
}

TEST_F(ReshardTest, ProtocolOrderIsImportBeginExportBeginHandoffCommitPurge) {
  SeedKeys(0, kSlot, 3);
  ASSERT_TRUE(Run(Mode::kMove, {kSlot}, 0, 1).ok);
  std::vector<std::string> order = {"1 IMPORT_BEGIN", "0 EXPORT_BEGIN", "0 HANDOFF",
                                    "1 IMPORT_COMMIT", "0 PURGE"};
  for (std::size_t i = 1; i < order.size(); ++i) {
    EXPECT_LT(Index(order[i - 1]), Index(order[i])) << order[i];
  }
  EXPECT_FALSE(Sent("0 EXPORT_ABORT"));
  EXPECT_FALSE(Sent("1 IMPORT_ABORT"));
}

TEST_F(ReshardTest, MovesSeveralSlotsAndStopsAtTheFirstFailure) {
  SeedKeys(0, 5, 4);
  SeedKeys(0, 6, 4);
  ASSERT_TRUE(Run(Mode::kMove, {5, 6}, 0, 1).ok);
  ExpectMoved(0, 1, 5);
  ExpectMoved(0, 1, 6);
  // slot 200 belongs to shard 1: moving it from shard 0 fails and slot 7 behind it is untouched
  auto result = Run(Mode::kMove, {200, 7}, 0, 1);
  EXPECT_FALSE(result.ok);
  EXPECT_EQ(fake_->Info(0, 7).state, SlotState::kOwned);
  EXPECT_EQ(fake_->Info(1, 7).state, SlotState::kNotOwned);
}

TEST_F(ReshardTest, AnEmptySlotMoves) {
  ASSERT_TRUE(Run(Mode::kMove, {kSlot}, 0, 1).ok);
  ExpectMoved(0, 1);
}

TEST_F(ReshardTest, ProgressLinesNameTheSlotAndNeverContainAnything_ButSlotsAndShards) {
  SeedKeys(0, kSlot, 3);
  ASSERT_TRUE(Run(Mode::kMove, {kSlot}, 0, 1).ok);
  ASSERT_FALSE(lines_.empty());
  for (const auto& line : lines_) {
    EXPECT_TRUE(Contains(line, "slot 5")) << line;
    EXPECT_FALSE(Contains(line, "value-of")) << line;
  }
}

// ---- input validation ----

struct BadInput {
  std::vector<uint32_t> slots;
  uint32_t from;
  uint32_t to;
};

class ReshardValidationTest : public ReshardTest, public ::testing::WithParamInterface<BadInput> {};

TEST_P(ReshardValidationTest, IsRefusedBeforeAnyRpc) {
  for (Mode mode : {Mode::kMove, Mode::kResume, Mode::kAbort}) {
    auto result = Run(mode, GetParam().slots, GetParam().from, GetParam().to);
    EXPECT_FALSE(result.ok);
    EXPECT_FALSE(result.error.empty());
  }
  EXPECT_TRUE(fake_->log.empty());
  EXPECT_EQ(fake_->CheckInvariants(), "");
  EXPECT_EQ(fake_->Info(0, kSlot).state, SlotState::kOwned);
}

INSTANTIATE_TEST_SUITE_P(Inputs, ReshardValidationTest,
                         ::testing::Values(BadInput{{256}, 0, 1}, BadInput{{}, 0, 1},
                                           BadInput{{5, 5}, 0, 1}, BadInput{{5}, 1, 1},
                                           BadInput{{5}, 0, 2}, BadInput{{5}, 2, 1},
                                           BadInput{{4294967295U}, 0, 1}));

// ---- leader following and retries ----

TEST_F(ReshardTest, FollowsNotLeaderRedirectsOnBothShards) {
  fake_->At(0).leader = 2;
  fake_->At(1).leader = 1;
  SeedKeys(0, kSlot, 5);
  auto result = Run(Mode::kMove, {kSlot}, 0, 1);
  ASSERT_TRUE(result.ok) << result.error;
  ExpectMoved(0, 1);
  EXPECT_GT(fake_->not_leader_replies, 0);
}

TEST_F(ReshardTest, NeverSendsAnythingToALeaderHintOutsideTheShardSpec) {
  fake_->At(0).leader = 2;
  fake_->hint_override = "6.6.6.6:1";
  auto result = Run(Mode::kMove, {kSlot}, 0, 1);
  ASSERT_TRUE(result.ok) << result.error;
  EXPECT_EQ(fake_->unknown_endpoint_calls, 0);
}

struct FaultCase {
  std::string kind;
  Fault fault;
};

class ReshardTransientFaultTest : public ReshardTest,
                                  public ::testing::WithParamInterface<FaultCase> {};

TEST_P(ReshardTransientFaultTest, ASingleLostRequestOrReplyOfAnyCallStillConverges) {
  SeedKeys(0, kSlot, 12);
  fake_->fault = [&](const Call& call) {
    if (call.kind == GetParam().kind && call.nth == 1) {
      return GetParam().fault;
    }
    return Fault::kNone;
  };
  auto result = Run(Mode::kMove, {kSlot}, 0, 1);
  ASSERT_TRUE(result.ok) << result.error;
  ExpectMoved(0, 1);
}

std::vector<FaultCase> AllFaultCases() {
  std::vector<FaultCase> cases;
  for (const char* kind : {"IMPORT_BEGIN", "EXPORT_BEGIN", "HANDOFF", "IMPORT_COMMIT", "PURGE",
                           "ScanSlot", "SlotChecksum", "ImportBatch", "GetSlotMap"}) {
    for (Fault fault : {Fault::kLoseRequest, Fault::kLoseReply, Fault::kDown}) {
      cases.push_back({kind, fault});
    }
  }
  return cases;
}

INSTANTIATE_TEST_SUITE_P(Calls, ReshardTransientFaultTest, ::testing::ValuesIn(AllFaultCases()),
                         [](const ::testing::TestParamInfo<FaultCase>& info) {
                           return info.param.kind + "_" +
                                  std::to_string(static_cast<int>(info.param.fault));
                         });

TEST_F(ReshardTest, RepliesLostForeverOnABeginStillProceedWhenAReReadShowsItApplied) {
  for (const char* kind : {"IMPORT_BEGIN", "EXPORT_BEGIN"}) {
    SCOPED_TRACE(kind);
    Init(2);
    fake_->fault = [&](const Call& call) {
      if (call.kind == kind) {
        return Fault::kLoseReply;
      }
      return Fault::kNone;
    };
    auto result = Run(Mode::kMove, {kSlot}, 0, 1);
    ASSERT_TRUE(result.ok) << result.error;
    ExpectMoved(0, 1);
  }
}

TEST_F(ReshardTest, EveryEndpointDownFailsWithoutChangingAnything) {
  SeedKeys(0, kSlot, 3);
  fake_->fault = [](const Call&) { return Fault::kDown; };
  auto result = Run(Mode::kMove, {kSlot}, 0, 1);
  EXPECT_FALSE(result.ok);
  EXPECT_FALSE(result.error.empty());
  fake_->fault = nullptr;
  ExpectQuiet(0, 1);
  EXPECT_FALSE(Sent("0 EXPORT_BEGIN"));
}

TEST_F(ReshardTest, LaggingFollowersDoNotHideTheLeadersState) {
  SeedKeys(0, kSlot, 5);
  fake_->At(0).stale = fake_->At(0).table;
  fake_->At(1).stale = fake_->At(1).table;
  auto result = Run(Mode::kMove, {kSlot}, 0, 1);
  ASSERT_TRUE(result.ok) << result.error;
  ExpectMoved(0, 1);
}

// ---- the point of no return ----

TEST_F(ReshardTest, HandoffThatNeverGetsAnswerAndNeverAppliedAbortsTheSourceBeforeTheTarget) {
  SeedKeys(0, kSlot, 8);
  fake_->fault = [](const Call& call) {
    if (call.kind == "HANDOFF") {
      return Fault::kLoseRequest;
    }
    return Fault::kNone;
  };
  auto result = Run(Mode::kMove, {kSlot}, 0, 1);
  EXPECT_FALSE(result.ok);
  fake_->fault = nullptr;
  ExpectQuiet(0, 1);
  EXPECT_LT(Index("0 EXPORT_ABORT"), Index("1 IMPORT_ABORT"));
  EXPECT_FALSE(Sent("1 IMPORT_COMMIT"));
  EXPECT_FALSE(Sent("0 PURGE"));
  // the slot takes writes again, and a later move uses a higher ver and succeeds
  for (int i = 0;; ++i) {
    std::string key = "after" + std::to_string(i);
    if (kvstore::SlotOf(key) == kSlot) {
      EXPECT_EQ(fake_->ClientPut(0, key, "x"), kvstore::v1::OK);
      EXPECT_EQ(fake_->ClientPut(1, key, "x"), kvstore::v1::WRONG_SHARD);
      break;
    }
  }
}

TEST_F(ReshardTest, HandoffThatAppliedButWhoseRepliesAreLostRollsForwardAndNeverAbortsTheTarget) {
  SeedKeys(0, kSlot, 8);
  fake_->fault = [](const Call& call) {
    if (call.kind == "HANDOFF") {
      return Fault::kLoseReply;
    }
    return Fault::kNone;
  };
  auto result = Run(Mode::kMove, {kSlot}, 0, 1);
  ASSERT_TRUE(result.ok) << result.error;
  ExpectMoved(0, 1);
  EXPECT_FALSE(Sent("1 IMPORT_ABORT"));
  EXPECT_TRUE(Sent("1 IMPORT_COMMIT"));
}

TEST_F(ReshardTest, IfNeitherHandoffNorTheSourceAbortAnswersTheTargetIsLeftAlone) {
  SeedKeys(0, kSlot, 8);
  fake_->fault = [](const Call& call) {
    if (call.kind == "HANDOFF" || call.kind == "EXPORT_ABORT") {
      return Fault::kLoseRequest;
    }
    return Fault::kNone;
  };
  auto result = Run(Mode::kMove, {kSlot}, 0, 1);
  EXPECT_FALSE(result.ok);
  EXPECT_TRUE(Contains(result.error, "resume")) << result.error;
  EXPECT_TRUE(Contains(result.error, "HANDOFF")) << result.error;  // the original failure is kept
  EXPECT_TRUE(Contains(result.note, "unknown")) << result.note;
  EXPECT_FALSE(Sent("1 IMPORT_ABORT"));
  EXPECT_FALSE(Sent("1 IMPORT_COMMIT"));
  EXPECT_EQ(fake_->Info(0, kSlot).state, SlotState::kExporting);
  fake_->fault = nullptr;
  auto resumed = Run(Mode::kResume, {kSlot}, 0, 1);
  ASSERT_TRUE(resumed.ok) << resumed.error;
  ExpectMoved(0, 1);
}

TEST_F(ReshardTest, CommitIsRetriedUntilItAppliesAndPurgeWaitsForItsConfirmation) {
  SeedKeys(0, kSlot, 8);
  fake_->fault = [](const Call& call) {
    if (call.kind == "IMPORT_COMMIT") {
      return Fault::kLoseRequest;
    }
    return Fault::kNone;
  };
  auto result = Run(Mode::kMove, {kSlot}, 0, 1);
  EXPECT_FALSE(result.ok);
  EXPECT_EQ(fake_->Info(0, kSlot).state, SlotState::kHandedOff);
  EXPECT_EQ(fake_->Info(1, kSlot).state, SlotState::kImporting);
  EXPECT_FALSE(Sent("0 PURGE"));
  EXPECT_FALSE(Sent("1 IMPORT_ABORT"));
  EXPECT_FALSE(Sent("0 EXPORT_ABORT"));
  fake_->fault = nullptr;
  auto resumed = Run(Mode::kResume, {kSlot}, 0, 1);
  ASSERT_TRUE(resumed.ok) << resumed.error;
  ExpectMoved(0, 1);
}

TEST_F(ReshardTest, CommitAppliedWithAllRepliesLostIsConfirmedByReReadingBeforePurge) {
  SeedKeys(0, kSlot, 8);
  fake_->fault = [](const Call& call) {
    if (call.kind == "IMPORT_COMMIT") {
      return Fault::kLoseReply;
    }
    return Fault::kNone;
  };
  auto result = Run(Mode::kMove, {kSlot}, 0, 1);
  ASSERT_TRUE(result.ok) << result.error;
  ExpectMoved(0, 1);
}

TEST_F(ReshardTest, PurgeThatCannotBeConfirmedLeavesAResumableHandedOffSlot) {
  SeedKeys(0, kSlot, 8);
  fake_->fault = [](const Call& call) {
    if (call.kind == "PURGE") {
      return Fault::kLoseRequest;
    }
    return Fault::kNone;
  };
  auto result = Run(Mode::kMove, {kSlot}, 0, 1);
  EXPECT_FALSE(result.ok);
  EXPECT_EQ(fake_->Info(1, kSlot).state, SlotState::kOwned);
  fake_->fault = nullptr;
  ASSERT_TRUE(Run(Mode::kResume, {kSlot}, 0, 1).ok);
  ExpectMoved(0, 1);
}

// ---- verification and rollback ----

TEST_F(ReshardTest, ChecksumMismatchAbortsAndBothShardsServeAsBefore) {
  SeedKeys(0, kSlot, 10);
  fake_->fault = [&](const Call& call) {
    if (call.kind == "SlotChecksum" && call.nth == 1) {
      fake_->At(1).data[kSlot].begin()->second = "corrupted";
    }
    return Fault::kNone;
  };
  auto result = Run(Mode::kMove, {kSlot}, 0, 1);
  EXPECT_FALSE(result.ok);
  EXPECT_TRUE(Contains(result.error, "checksum")) << result.error;
  fake_->fault = nullptr;
  ExpectQuiet(0, 1);
  EXPECT_FALSE(Sent("0 HANDOFF"));
  EXPECT_LT(Index("0 EXPORT_ABORT"), Index("1 IMPORT_ABORT"));
  EXPECT_EQ(fake_->At(0).data[kSlot].size(), 10U);
}

TEST_F(ReshardTest, ChecksumCountMismatchAlsoAborts) {
  SeedKeys(0, kSlot, 10);
  fake_->fault = [&](const Call& call) {
    if (call.kind == "SlotChecksum" && call.nth == 1) {
      fake_->At(1).data[kSlot].erase(fake_->At(1).data[kSlot].begin());
    }
    return Fault::kNone;
  };
  auto result = Run(Mode::kMove, {kSlot}, 0, 1);
  EXPECT_FALSE(result.ok);
  fake_->fault = nullptr;
  ExpectQuiet(0, 1);
}

TEST_F(ReshardTest, AMovedSlotCanBeMovedAgainAfterARolledBackAttemptWithAHigherVer) {
  SeedKeys(0, kSlot, 6);
  fake_->fault = [](const Call& call) {
    if (call.kind == "HANDOFF") {
      return Fault::kLoseRequest;
    }
    return Fault::kNone;
  };
  ASSERT_FALSE(Run(Mode::kMove, {kSlot}, 0, 1).ok);
  fake_->fault = nullptr;
  uint64_t after_abort = fake_->Info(0, kSlot).ver;
  EXPECT_GT(after_abort, 1U);
  ASSERT_TRUE(Run(Mode::kMove, {kSlot}, 0, 1).ok);
  ExpectMoved(0, 1);
  EXPECT_GT(fake_->Info(1, kSlot).ver, after_abort);
}

TEST_F(ReshardTest, TargetLeaderChangeDuringTheCopyIsFollowedAndTheCopyStillVerifies) {
  SeedKeys(0, kSlot, 30);
  fake_->fault = [&](const Call& call) {
    if (call.kind == "ImportBatch" && call.nth == 3) {
      fake_->At(1).leader = 2;
      return Fault::kLoseReply;
    }
    return Fault::kNone;
  };
  auto result = Run(Mode::kMove, {kSlot}, 0, 1);
  ASSERT_TRUE(result.ok) << result.error;
  ExpectMoved(0, 1);
  EXPECT_GT(fake_->not_leader_replies, 0);
}

TEST_F(ReshardTest, ABatchTheTargetRefusesAbortsTheMove) {
  SeedKeys(0, kSlot, 10);
  fake_->fault = [&](const Call& call) {
    if (call.kind == "ImportBatch" && call.nth == 2) {
      fake_->Direct(1, kvstore::SlotCommand::kImportAbort, kSlot, 0, 2);
    }
    return Fault::kNone;
  };
  auto result = Run(Mode::kMove, {kSlot}, 0, 1);
  EXPECT_FALSE(result.ok);
  fake_->fault = nullptr;
  ExpectQuiet(0, 1);
}

// ---- crash at every step, then resume or abort from the tables alone ----

class ReshardCrashTest : public ReshardTest, public ::testing::WithParamInterface<std::string> {};

TEST_P(ReshardCrashTest, ResumeAfterACrashAfterThisStepConverges) {
  SeedKeys(0, kSlot, 12);
  CrashAt(GetParam());
  EXPECT_EQ(fake_->CheckInvariants(), "");
  auto result = Run(Mode::kResume, {kSlot}, 0, 1);
  ASSERT_TRUE(result.ok) << result.error;
  ExpectMoved(0, 1);
}

TEST_P(ReshardCrashTest, ResumeIsIdempotentOnceDone) {
  SeedKeys(0, kSlot, 4);
  CrashAt(GetParam());
  ASSERT_TRUE(Run(Mode::kResume, {kSlot}, 0, 1).ok);
  auto again = Run(Mode::kResume, {kSlot}, 0, 1);
  EXPECT_TRUE(again.ok) << again.error;
  ExpectMoved(0, 1);
}

TEST_P(ReshardCrashTest, AbortBeforeTheHandoffRestoresBothShardsAndAfterItIsRefused) {
  SeedKeys(0, kSlot, 12);
  std::string step = GetParam();
  CrashAt(step);
  bool past = step == "handoff" || step == "import-commit";
  auto result = Run(Mode::kAbort, {kSlot}, 0, 1);
  if (past) {
    EXPECT_FALSE(result.ok);
    EXPECT_TRUE(Contains(result.error, "resume")) << result.error;
    EXPECT_NE(fake_->Info(0, kSlot).state, SlotState::kOwned);
    ASSERT_TRUE(Run(Mode::kResume, {kSlot}, 0, 1).ok);
    ExpectMoved(0, 1);
    return;
  }
  ASSERT_TRUE(result.ok) << result.error;
  if (step == "purge") {
    ExpectMoved(0, 1);  // finished already: nothing to abort
    return;
  }
  ExpectQuiet(0, 1);
  // and a fresh move works afterwards (after an abort that never reached the source, the target's
  // ver is ahead and the source catches up)
  ASSERT_TRUE(Run(Mode::kMove, {kSlot}, 0, 1).ok);
  ExpectMoved(0, 1);
}

TEST_P(ReshardCrashTest, ANewMoveRefusesWhileAnAttemptIsInProgress) {
  std::string step = GetParam();
  if (step == "purge") {
    GTEST_SKIP() << "nothing in progress after the last step";
  }
  SeedKeys(0, kSlot, 4);
  CrashAt(step);
  std::string log_before = std::to_string(fake_->log.size());
  auto result = Run(Mode::kMove, {kSlot}, 0, 1);
  EXPECT_FALSE(result.ok);
  EXPECT_TRUE(Contains(result.error, "resume")) << result.error;
  EXPECT_EQ(std::to_string(fake_->log.size()), log_before);  // no command was sent
}

INSTANTIATE_TEST_SUITE_P(Steps, ReshardCrashTest,
                         ::testing::Values("import-begin", "export-begin", "copy-page", "copy",
                                           "verify", "handoff", "import-commit", "purge"));

TEST_F(ReshardTest, CrashesDuringARollbackAreFinishedByAbort) {
  SeedKeys(0, kSlot, 6);
  fake_->fault = [](const Call& call) {
    if (call.kind == "HANDOFF") {
      return Fault::kLoseRequest;
    }
    return Fault::kNone;
  };
  for (const char* step : {"abort-source", "abort-target"}) {
    SCOPED_TRACE(step);
    Init(2);
    SeedKeys(0, kSlot, 6);
    fake_->fault = [](const Call& call) {
      if (call.kind == "HANDOFF") {
        return Fault::kLoseRequest;
      }
      return Fault::kNone;
    };
    crash_at_ = step;
    EXPECT_THROW(Run(Mode::kMove, {kSlot}, 0, 1), Crash);
    crash_at_.clear();
    fake_->fault = nullptr;
    ASSERT_TRUE(Run(Mode::kAbort, {kSlot}, 0, 1).ok);
    ExpectQuiet(0, 1);
    ASSERT_TRUE(Run(Mode::kMove, {kSlot}, 0, 1).ok);
    ExpectMoved(0, 1);
  }
}

// ---- recovery decisions come from the tables ----

TEST_F(ReshardTest, ResumeRefusesAnAttemptTowardsAnotherShard) {
  Init(3);
  SeedKeys(0, kSlot, 4);
  CrashAt("export-begin", Mode::kMove, 0, 2);
  auto log_size = fake_->log.size();
  auto result = Run(Mode::kResume, {kSlot}, 0, 1);
  EXPECT_FALSE(result.ok);
  EXPECT_EQ(fake_->log.size(), log_size);
  EXPECT_EQ(fake_->Info(0, kSlot).state, SlotState::kExporting);
  EXPECT_EQ(fake_->Info(0, kSlot).peer, 2U);
  auto abort = Run(Mode::kAbort, {kSlot}, 0, 1);
  EXPECT_FALSE(abort.ok);
  EXPECT_EQ(fake_->Info(0, kSlot).state, SlotState::kExporting);
}

TEST_F(ReshardTest, ResumeRollsBackAnExportWhoseTargetWasAbortedAndStartsOver) {
  SeedKeys(0, kSlot, 6);
  CrashAt("export-begin");
  fake_->Direct(1, kvstore::SlotCommand::kImportAbort, kSlot, 0, 2);
  auto result = Run(Mode::kResume, {kSlot}, 0, 1);
  ASSERT_TRUE(result.ok) << result.error;
  ExpectMoved(0, 1);
  EXPECT_TRUE(Sent("0 EXPORT_ABORT"));
}

TEST_F(ReshardTest, ResumeAbortsAStaleImportOfAnOlderAttemptAndStartsOver) {
  SeedKeys(0, kSlot, 6);
  CrashAt("import-begin");
  fake_->Direct(0, kvstore::SlotCommand::kExportBegin, kSlot, 1, 2);
  fake_->Direct(0, kvstore::SlotCommand::kExportAbort, kSlot, 0, 2);
  auto result = Run(Mode::kResume, {kSlot}, 0, 1);
  ASSERT_TRUE(result.ok) << result.error;
  ExpectMoved(0, 1);
}

TEST_F(ReshardTest, ARunAfterTheMoveIsDoneIsAnErrorForMoveAndOkForResume) {
  ASSERT_TRUE(Run(Mode::kMove, {kSlot}, 0, 1).ok);
  EXPECT_FALSE(Run(Mode::kMove, {kSlot}, 0, 1).ok);
  EXPECT_TRUE(Run(Mode::kResume, {kSlot}, 0, 1).ok);
  EXPECT_TRUE(Run(Mode::kAbort, {kSlot}, 0, 1).ok);
  ExpectMoved(0, 1);
}

TEST_F(ReshardTest, ASourceThatDoesNotOwnTheSlotIsRefused) {
  auto result = Run(Mode::kMove, {200}, 0, 1);
  EXPECT_FALSE(result.ok);
  EXPECT_TRUE(fake_->log.empty());
}

TEST_F(ReshardTest, ATargetThatAlreadyOwnsTheSlotIsRefused) {
  fake_->Direct(1, kvstore::SlotCommand::kImportBegin, kSlot, 0, 2);
  fake_->Direct(1, kvstore::SlotCommand::kImportCommit, kSlot, 0, 2);
  auto result = Run(Mode::kMove, {kSlot}, 0, 1);
  EXPECT_FALSE(result.ok);
  EXPECT_FALSE(Sent("0 EXPORT_BEGIN"));
}

TEST_F(ReshardTest, ResumeAfterTheHandoffRefusesToCommitIfTheCopyNoLongerMatches) {
  SeedKeys(0, kSlot, 10);
  CrashAt("handoff");
  fake_->At(1).data[kSlot].begin()->second = "corrupted";
  auto result = Run(Mode::kResume, {kSlot}, 0, 1);
  EXPECT_FALSE(result.ok);
  EXPECT_TRUE(Contains(result.error, "checksum")) << result.error;
  EXPECT_FALSE(Sent("1 IMPORT_COMMIT"));
  EXPECT_FALSE(Sent("1 IMPORT_ABORT"));
  EXPECT_EQ(fake_->Info(0, kSlot).state, SlotState::kHandedOff);
}

// ---- hostile or confused replies ----

TEST_F(ReshardTest, ATargetFarAheadOfTheSourceIsRefusedWithoutFreezingTheSlot) {
  fake_->Direct(1, kvstore::SlotCommand::kImportBegin, kSlot, 0, 12);
  fake_->Direct(1, kvstore::SlotCommand::kImportAbort, kSlot, 0, 12);
  auto result = Run(Mode::kMove, {kSlot}, 0, 1);
  EXPECT_FALSE(result.ok);
  EXPECT_FALSE(Sent("0 EXPORT_BEGIN"));
  EXPECT_EQ(fake_->Info(0, kSlot).state, SlotState::kOwned);
}

TEST_F(ReshardTest, ASmallVerGapIsCaughtUpBeforeTheMove) {
  fake_->Direct(1, kvstore::SlotCommand::kImportBegin, kSlot, 0, 6);
  fake_->Direct(1, kvstore::SlotCommand::kImportAbort, kSlot, 0, 6);
  SeedKeys(0, kSlot, 3);
  auto result = Run(Mode::kMove, {kSlot}, 0, 1);
  ASSERT_TRUE(result.ok) << result.error;
  ExpectMoved(0, 1);
}

TEST_F(ReshardTest, AReplicaReportingAnAbsurdVerIsIgnored) {
  SeedKeys(0, kSlot, 3);
  fake_->tamper_map = [](uint32_t shard, int node, kvstore::v1::GetSlotMapResponse& response) {
    if (shard == 0 && node == 1) {
      for (auto& entry : *response.mutable_slots()) {
        entry.set_ver(uint64_t{1} << 62);
      }
    }
  };
  auto result = Run(Mode::kMove, {kSlot}, 0, 1);
  ASSERT_TRUE(result.ok) << result.error;
  EXPECT_LT(fake_->Info(0, kSlot).ver, 100U);
  ExpectMoved(0, 1);
}

TEST_F(ReshardTest, IfEveryReplicaReportsAnAbsurdVerNothingIsSent) {
  fake_->tamper_map = [](uint32_t, int, kvstore::v1::GetSlotMapResponse& response) {
    for (auto& entry : *response.mutable_slots()) {
      entry.set_ver((uint64_t{1} << 40) + 1);
    }
  };
  EXPECT_FALSE(Run(Mode::kMove, {kSlot}, 0, 1).ok);
  EXPECT_TRUE(fake_->log.empty());
}

TEST_F(ReshardTest, AReplicaOfAnotherShardIsNotBelievedAndNothingIsSent) {
  Init(4);
  std::string spec;
  for (uint32_t s = 0; s < 4; ++s) {
    uint32_t real = s ^ 1U;  // the spec names shard s's endpoints as those of shard s^1
    if (s > 0) {
      spec += ";";
    }
    spec += std::to_string(s) + "=" + fake_->Addr(real, 0) + "," + fake_->Addr(real, 1) + "," +
            fake_->Addr(real, 2);
  }
  auto map = kvstore::ShardMap::Parse(spec);
  if (!map.has_value()) {
    FAIL() << "bad spec";
  }
  Resharder resharder(map.value(), *fake_, config_);
  auto result = resharder.Run(Mode::kMove, {kSlot}, 0, 1);
  EXPECT_FALSE(result.ok);
  EXPECT_TRUE(fake_->log.empty());
}

class ReshardHostileSourceTest : public ReshardTest {
 protected:
  void Hostile(const std::string& want_error) {
    SeedKeys(0, kSlot, 12);
    auto result = Run(Mode::kMove, {kSlot}, 0, 1);
    EXPECT_FALSE(result.ok);
    EXPECT_TRUE(Contains(result.error, want_error)) << result.error;
    EXPECT_TRUE(Contains(result.note, "rolled back")) << result.note;
    fake_->tamper_scan = nullptr;
    ExpectQuiet(0, 1);
    EXPECT_FALSE(Sent("0 HANDOFF"));
  }
};

TEST_F(ReshardHostileSourceTest, ASourceThatNeverEndsThePagesHitsThePageCap) {
  config_.max_pages = 20;
  fake_->tamper_scan = [n = 0](kvstore::v1::ScanSlotResponse& page) mutable {
    std::array<char, 16> buffer{};
    snprintf(buffer.data(), buffer.size(), "z%08d", ++n);
    std::string cursor = buffer.data();
    page.clear_entries();
    auto* entry = page.add_entries();
    entry->set_key(cursor);
    entry->set_value("x");
    page.set_done(false);
    page.set_next_cursor(cursor);
  };
  Hostile("pages");
}

TEST_F(ReshardHostileSourceTest, EmptyPagesThatAreNotTheLastHitTheirOwnCap) {
  fake_->tamper_scan = [n = 0](kvstore::v1::ScanSlotResponse& page) mutable {
    std::array<char, 16> buffer{};
    snprintf(buffer.data(), buffer.size(), "z%08d", ++n);
    std::string cursor = buffer.data();
    page.clear_entries();
    page.set_done(false);
    page.set_next_cursor(cursor);
  };
  Hostile("empty");
}

TEST_F(ReshardHostileSourceTest, APageFarLargerThanRequestedIsRefused) {
  fake_->tamper_scan = [](kvstore::v1::ScanSlotResponse& page) {
    page.clear_entries();
    auto* entry = page.add_entries();
    entry->set_key("big");
    entry->set_value(std::string(2U << 20, 'x'));
    page.set_done(true);
  };
  Hostile("page");
}

TEST_F(ReshardHostileSourceTest, TheTotalBytesAreCapped) {
  config_.max_bytes = 100;
  Hostile("bytes");
}

TEST_F(ReshardHostileSourceTest, ARunPastItsDeadlineIsRolledBackNotAbandoned) {
  config_.deadline = std::chrono::milliseconds(20);
  fake_->tamper_scan = [](kvstore::v1::ScanSlotResponse&) {
    std::this_thread::sleep_for(std::chrono::milliseconds(40));
  };
  Hostile("deadline");
}

TEST_F(ReshardTest, ASourceThatChangesStateOrVerDuringVerificationIsNotTrusted) {
  for (int which = 0; which < 2; ++which) {
    SCOPED_TRACE(which);
    Init(2);
    SeedKeys(0, kSlot, 6);
    fake_->tamper_checksum = [which](kvstore::v1::SlotChecksumResponse& response) {
      auto* state = response.mutable_slot_state();
      if (which == 0 && state->state() == kvstore::v1::SLOT_EXPORTING) {
        state->set_ver(state->ver() + 1);
      }
      if (which == 1 && state->state() == kvstore::v1::SLOT_IMPORTING) {
        state->set_ver(state->ver() + 5);
      }
    };
    auto result = Run(Mode::kMove, {kSlot}, 0, 1);
    EXPECT_FALSE(result.ok);
    EXPECT_TRUE(Contains(result.error, "changed state")) << result.error;
    fake_->tamper_checksum = nullptr;
    ExpectQuiet(0, 1);
  }
}

TEST_F(ReshardTest, ARollbackThatFindsTheHandoffAppliedStillVerifiesBeforeCommitting) {
  SeedKeys(0, kSlot, 10);
  bool aborting = false;
  fake_->fault = [&](const Call& call) {
    if (call.kind == "EXPORT_ABORT") {
      aborting = true;
    }
    if (call.kind == "HANDOFF") {
      fake_->At(1).data[kSlot].begin()->second = "corrupted";
      return Fault::kLoseReply;
    }
    if (call.kind == "GetSlotMap" && !aborting && call.nth > 6) {
      return Fault::kDown;
    }
    return Fault::kNone;
  };
  auto result = Run(Mode::kMove, {kSlot}, 0, 1);
  EXPECT_FALSE(result.ok);
  EXPECT_TRUE(Contains(result.error, "checksum")) << result.error;
  EXPECT_FALSE(Sent("1 IMPORT_COMMIT"));
  EXPECT_FALSE(Sent("1 IMPORT_ABORT"));
  EXPECT_EQ(fake_->Info(0, kSlot).state, SlotState::kHandedOff);
}

TEST_F(ReshardTest, AnUnexpectedExceptionBecomesAnErrorWithAResumeNote) {
  fake_->fault = [](const Call& call) -> Fault {
    if (call.kind == "ScanSlot") {
      throw std::runtime_error("boom");
    }
    return Fault::kNone;
  };
  auto result = Run(Mode::kMove, {kSlot}, 0, 1);
  EXPECT_FALSE(result.ok);
  EXPECT_TRUE(Contains(result.error, "boom")) << result.error;
  EXPECT_TRUE(Contains(result.note, "--resume")) << result.note;
}

TEST_F(ReshardTest, TheInvariantCheckerFlagsACommitBeforeTheHandoff) {
  fake_->Direct(1, kvstore::SlotCommand::kImportBegin, kSlot, 0, 2);
  fake_->Direct(0, kvstore::SlotCommand::kExportBegin, kSlot, 1, 2);
  EXPECT_EQ(fake_->CheckInvariants(), "");
  fake_->Direct(1, kvstore::SlotCommand::kImportCommit, kSlot, 0, 2);
  EXPECT_TRUE(Contains(fake_->CheckInvariants(), "readable"));
}

TEST_F(ReshardTest, FailureNotesTellWhatState) {
  SeedKeys(0, kSlot, 4);
  fake_->fault = [](const Call& call) {
    if (call.kind == "IMPORT_COMMIT") {
      return Fault::kLoseRequest;
    }
    return Fault::kNone;
  };
  auto forward = Run(Mode::kMove, {kSlot}, 0, 1);
  EXPECT_TRUE(Contains(forward.note, "point of no return")) << forward.note;
  EXPECT_TRUE(Contains(forward.note, "--resume"));
}

// ---- three shards ----

TEST_F(ReshardTest, MovesChainAcrossThreeShardsAndBackWithGrowingVersions) {
  Init(3);
  SeedKeys(0, kSlot, 15);
  ASSERT_TRUE(Run(Mode::kMove, {kSlot}, 0, 1).ok);
  ExpectMoved(0, 1);
  uint64_t v1 = fake_->Info(1, kSlot).ver;
  ASSERT_TRUE(Run(Mode::kMove, {kSlot}, 1, 2).ok);
  ExpectMoved(1, 2);
  uint64_t v2 = fake_->Info(2, kSlot).ver;
  ASSERT_TRUE(Run(Mode::kMove, {kSlot}, 2, 0).ok);
  ExpectMoved(2, 0);
  uint64_t v3 = fake_->Info(0, kSlot).ver;
  EXPECT_LT(v1, v2);
  EXPECT_LT(v2, v3);
  EXPECT_EQ(fake_->At(0).data[kSlot].size(), 15U);
  // and 0 -> 2 skipping the shard that holds an old record of the slot
  ASSERT_TRUE(Run(Mode::kMove, {kSlot}, 0, 2).ok);
  ExpectMoved(0, 2);
}

TEST_F(ReshardTest, IndependentMovesOfDifferentSlotsBetweenDifferentPairs) {
  Init(3);
  SeedKeys(0, 5, 6);
  SeedKeys(1, 100, 6);
  ASSERT_TRUE(Run(Mode::kMove, {5}, 0, 2).ok);
  ASSERT_TRUE(Run(Mode::kMove, {100}, 1, 2).ok);
  ExpectMoved(0, 2, 5);
  ExpectMoved(1, 2, 100);
}

}  // namespace
