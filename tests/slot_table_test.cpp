#include "kvstore/slot_table.h"

#include <gtest/gtest.h>

#include <array>
#include <cstdint>
#include <optional>
#include <random>
#include <stdexcept>
#include <string>
#include <utility>
#include <vector>

#include "kvstore/crc32.h"

namespace kvstore {
namespace {

using Kind = SlotCommand::Kind;

constexpr uint32_t kSelf = 0;
constexpr uint32_t kOther = 1;
constexpr uint32_t kThird = 2;
constexpr uint32_t kOwnedSlot = 5;       // owned by kSelf in MakeTable
constexpr uint32_t kNotOwnedSlot = 200;  // owned by kOther in MakeTable
constexpr std::size_t kSerializedBytes = 4 + 4 + 4 + 256 * 17 + 4;

constexpr std::array<Kind, 8> kAllKinds = {
    Kind::kInit,        Kind::kExportBegin,  Kind::kExportAbort, Kind::kHandoff,
    Kind::kImportBegin, Kind::kImportCommit, Kind::kImportAbort, Kind::kPurge};

// NOLINTNEXTLINE(bugprone-easily-swappable-parameters): (slot, peer, ver) test shorthand
SlotCommand Cmd(Kind kind, uint32_t slot, uint32_t peer, uint64_t ver) {
  SlotCommand cmd;
  cmd.kind = kind;
  cmd.slot = slot;
  cmd.peer = peer;
  cmd.ver = ver;
  return cmd;
}

SlotCommand InitCmd(const std::vector<uint32_t>& owners) {
  SlotCommand cmd;
  cmd.kind = Kind::kInit;
  cmd.init_owner = owners;
  return cmd;
}

// Slots [0,128) belong to shard 0, [128,256) to shard 1.
std::vector<uint32_t> HalfSplit() {
  std::vector<uint32_t> owners(256, 0);
  for (std::size_t i = 128; i < 256; ++i) {
    owners[i] = 1;
  }
  return owners;
}

SlotTable MakeTable(uint32_t self) {
  SlotTable table(self);
  EXPECT_EQ(table.Apply(InitCmd(HalfSplit())), ApplyResult::kApplied);
  return table;
}

bool IsApplied(SlotTable& table, const SlotCommand& cmd) {
  return table.Apply(cmd) == ApplyResult::kApplied;
}

// A table of shard 0 whose `slot` (5 or 200) is driven into `state`. Slot 5 starts kOwned at ver 1
// and slot 200 starts kNotOwned (owner 1) at ver 1.
SlotTable InState(SlotState state) {
  SlotTable table(kSelf);
  if (state == SlotState::kUninit) {
    return table;
  }
  table = MakeTable(kSelf);
  switch (state) {
    case SlotState::kExporting:
      EXPECT_TRUE(IsApplied(table, Cmd(Kind::kExportBegin, kOwnedSlot, kOther, 2)));
      break;
    case SlotState::kHandedOff:
      EXPECT_TRUE(IsApplied(table, Cmd(Kind::kExportBegin, kOwnedSlot, kOther, 2)));
      EXPECT_TRUE(IsApplied(table, Cmd(Kind::kHandoff, kOwnedSlot, kOther, 2)));
      break;
    case SlotState::kImporting:
      EXPECT_TRUE(IsApplied(table, Cmd(Kind::kImportBegin, kNotOwnedSlot, kOther, 2)));
      break;
    default:
      break;
  }
  return table;
}

uint32_t SlotFor(SlotState state) {
  if (state == SlotState::kNotOwned || state == SlotState::kImporting) {
    return kNotOwnedSlot;
  }
  return kOwnedSlot;
}

void ExpectSameInfo(const SlotInfo& a, const SlotInfo& b) {
  EXPECT_EQ(a.state, b.state);
  EXPECT_EQ(a.owner, b.owner);
  EXPECT_EQ(a.peer, b.peer);
  EXPECT_EQ(a.ver, b.ver);
}

TEST(SlotTable, StartsUninitialized) {
  SlotTable table(kSelf);
  EXPECT_FALSE(table.Initialized());
  EXPECT_EQ(table.Info(0).state, SlotState::kUninit);
  EXPECT_EQ(table.Serves(0, false), ServeResult::kUninitialized);
  EXPECT_EQ(table.Serves(255, true), ServeResult::kUninitialized);
  EXPECT_FALSE(table.Serialize().empty());  // explicit uninitialized marker, see snapshot tests
}

TEST(SlotTable, ConstructorAndRangeChecks) {
  EXPECT_THROW(SlotTable(64), std::invalid_argument);
  EXPECT_NO_THROW(SlotTable(63));
  SlotTable table = MakeTable(kSelf);
  EXPECT_THROW(table.Info(256), std::out_of_range);
  EXPECT_THROW(table.Serves(256, false), std::out_of_range);
}

TEST(SlotTable, InitFillsEverySlot) {
  SlotTable table = MakeTable(kSelf);
  EXPECT_TRUE(table.Initialized());
  for (uint32_t slot = 0; slot < 256; ++slot) {
    SlotInfo info = table.Info(slot);
    EXPECT_EQ(info.ver, 1U);
    if (slot < 128) {
      EXPECT_EQ(info.state, SlotState::kOwned);
      EXPECT_EQ(info.owner, kSelf);
    } else {
      EXPECT_EQ(info.state, SlotState::kNotOwned);
      EXPECT_EQ(info.owner, kOther);
    }
    EXPECT_EQ(info.peer, info.owner);
    EXPECT_EQ(table.OwnerMap()[slot], info.owner);
  }
}

TEST(SlotTable, InitWithNoOwnedSlotIsValid) {
  SlotTable table(kThird);
  EXPECT_TRUE(IsApplied(table, InitCmd(HalfSplit())));
  for (uint32_t slot = 0; slot < 256; ++slot) {
    EXPECT_EQ(table.Info(slot).state, SlotState::kNotOwned);
    EXPECT_EQ(table.Serves(slot, false), ServeResult::kWrongShard);
  }
}

TEST(SlotTable, CommandsWithAVerAboveTheCeilingAreIgnored) {
  for (Kind kind : kAllKinds) {
    if (kind == Kind::kInit) {
      continue;
    }
    for (uint32_t slot : {kOwnedSlot, kNotOwnedSlot}) {
      SlotTable table = MakeTable(kSelf);
      std::string before = table.Serialize();
      EXPECT_FALSE(IsApplied(table, Cmd(kind, slot, kThird, SlotTable::kMaxSlotVer + 1)));
      EXPECT_FALSE(IsApplied(table, Cmd(kind, slot, kThird, ~uint64_t{0})));
      EXPECT_EQ(table.Serialize(), before);
    }
  }
}

TEST(SlotTable, InitOnlyOnceAndOnlyWellFormed) {
  SlotTable table = MakeTable(kSelf);
  std::string before = table.Serialize();
  EXPECT_FALSE(IsApplied(table, InitCmd(std::vector<uint32_t>(256, 0))));
  EXPECT_EQ(table.Serialize(), before);

  SlotTable fresh(kSelf);
  EXPECT_FALSE(IsApplied(fresh, InitCmd({})));
  EXPECT_FALSE(IsApplied(fresh, InitCmd(std::vector<uint32_t>(255, 0))));
  EXPECT_FALSE(IsApplied(fresh, InitCmd(std::vector<uint32_t>(257, 0))));
  std::vector<uint32_t> bad_owner(256, 0);
  bad_owner[17] = SlotTable::kMaxShards;
  EXPECT_FALSE(IsApplied(fresh, InitCmd(bad_owner)));
  EXPECT_FALSE(fresh.Initialized());
  EXPECT_EQ(fresh.Serialize(), SlotTable(kSelf).Serialize());
}

// Serves() truth table for every state.
TEST(SlotTable, ServesPerState) {
  struct Row {
    SlotState state;
    ServeResult read;
    ServeResult write;
  };
  const std::vector<Row> rows = {
      {SlotState::kOwned, ServeResult::kServe, ServeResult::kServe},
      {SlotState::kExporting, ServeResult::kServe, ServeResult::kMigrating},
      {SlotState::kHandedOff, ServeResult::kWrongShard, ServeResult::kWrongShard},
      {SlotState::kImporting, ServeResult::kMigrating, ServeResult::kMigrating},
      {SlotState::kNotOwned, ServeResult::kWrongShard, ServeResult::kWrongShard},
      {SlotState::kUninit, ServeResult::kUninitialized, ServeResult::kUninitialized},
  };
  for (const Row& row : rows) {
    SlotTable table = InState(row.state);
    uint32_t slot = SlotFor(row.state);
    EXPECT_EQ(table.Info(slot).state, row.state);
    EXPECT_EQ(table.Serves(slot, false), row.read) << static_cast<int>(row.state);
    EXPECT_EQ(table.Serves(slot, true), row.write) << static_cast<int>(row.state);
  }
}

TEST(SlotTable, InfoFieldsPerState) {
  SlotTable exporting = InState(SlotState::kExporting);
  ExpectSameInfo(exporting.Info(kOwnedSlot), {SlotState::kExporting, kSelf, kOther, 1});
  SlotTable handed = InState(SlotState::kHandedOff);
  ExpectSameInfo(handed.Info(kOwnedSlot), {SlotState::kHandedOff, kOther, kOther, 2});
  SlotTable importing = InState(SlotState::kImporting);
  ExpectSameInfo(importing.Info(kNotOwnedSlot), {SlotState::kImporting, kOther, kOther, 1});
  SlotTable owned = InState(SlotState::kOwned);
  ExpectSameInfo(owned.Info(kOwnedSlot), {SlotState::kOwned, kSelf, kSelf, 1});
  SlotTable not_owned = InState(SlotState::kNotOwned);
  ExpectSameInfo(not_owned.Info(kNotOwnedSlot), {SlotState::kNotOwned, kOther, kOther, 1});
}

// The one (kind, ver, peer-sensitive) command that is applicable in each state. Slot ver is 1 for
// every state except kHandedOff (2). Pending ver of kExporting/kImporting is 2.
struct Applicable {
  SlotState state;
  Kind kind;
  uint64_t ver;
  bool uses_peer;  // peer must differ from self (Handoff: equal the export target kOther)
};

const std::vector<Applicable>& ApplicableTable() {
  static const std::vector<Applicable> table = {
      {SlotState::kUninit, Kind::kInit, 0, false},
      {SlotState::kOwned, Kind::kExportBegin, 2, true},
      {SlotState::kExporting, Kind::kExportAbort, 2, false},
      {SlotState::kExporting, Kind::kHandoff, 2, true},
      {SlotState::kHandedOff, Kind::kPurge, 2, false},
      {SlotState::kNotOwned, Kind::kImportBegin, 2, true},
      {SlotState::kImporting, Kind::kImportCommit, 2, false},
      {SlotState::kImporting, Kind::kImportAbort, 2, false},
  };
  return table;
}

// Every (state, kind, ver in 0..4, peer in {self, other, third}) is Applied exactly when the
// ApplicableTable says so, and an Ignored command changes nothing.
TEST(SlotTable, EveryStateCommandPair) {
  const std::vector<SlotState> states = {SlotState::kOwned,     SlotState::kExporting,
                                         SlotState::kHandedOff, SlotState::kImporting,
                                         SlotState::kNotOwned,  SlotState::kUninit};
  int applied_total = 0;
  for (SlotState state : states) {
    uint32_t slot = SlotFor(state);
    for (Kind kind : kAllKinds) {
      if (kind == Kind::kInit) {
        continue;  // covered by InitOnlyOnceAndOnlyWellFormed and the uninit checks below
      }
      for (uint64_t ver = 0; ver <= 4; ++ver) {
        for (uint32_t peer : {kSelf, kOther, kThird}) {
          SlotTable table = InState(state);
          std::string before = table.Serialize();
          bool expected = false;
          for (const Applicable& row : ApplicableTable()) {
            if (row.state == state && row.kind == kind && row.ver == ver) {
              expected =
                  !row.uses_peer || (peer != kSelf && (kind != Kind::kHandoff || peer == kOther));
            }
            // ImportBegin from kNotOwned accepts any ver above the recorded one.
            if (row.state == state && row.kind == kind && kind == Kind::kImportBegin && ver > 1) {
              expected = peer != kSelf;
            }
          }
          bool got = IsApplied(table, Cmd(kind, slot, peer, ver));
          EXPECT_EQ(got, expected)
              << "state=" << static_cast<int>(state) << " kind=" << static_cast<int>(kind)
              << " ver=" << ver << " peer=" << peer;
          if (!got) {
            EXPECT_EQ(table.Serialize(), before);
          }
          applied_total += got ? 1 : 0;
        }
      }
    }
  }
  // Peer-less kinds apply for all 3 peer values; Begin kinds for any peer but self (2); Handoff
  // only for the export target (1). kOwned: 2, kExporting: abort 3 + handoff 1, kHandedOff: 3,
  // kNotOwned: ImportBegin at ver 2..4 for 2 peers = 6, kImporting: 3 + 3.
  EXPECT_EQ(applied_total, 2 + 3 + 1 + 3 + 6 + 3 + 3);
  for (Kind kind : kAllKinds) {
    if (kind == Kind::kInit) {
      continue;
    }
    SlotTable uninit(kSelf);
    EXPECT_FALSE(IsApplied(uninit, Cmd(kind, 0, kOther, 2)));
    EXPECT_FALSE(uninit.Initialized());
  }
}

TEST(SlotTable, TransitionResults) {
  SlotTable table = MakeTable(kSelf);
  EXPECT_TRUE(IsApplied(table, Cmd(Kind::kExportBegin, kOwnedSlot, kOther, 2)));
  ExpectSameInfo(table.Info(kOwnedSlot), {SlotState::kExporting, kSelf, kOther, 1});
  // Abort consumes the attempted ver: kOwned again, but ver is now 2.
  EXPECT_TRUE(IsApplied(table, Cmd(Kind::kExportAbort, kOwnedSlot, 0, 2)));
  ExpectSameInfo(table.Info(kOwnedSlot), {SlotState::kOwned, kSelf, kSelf, 2});
  // A fresh attempt after an abort must use ver 3; the burnt ver 2 is dead.
  EXPECT_FALSE(IsApplied(table, Cmd(Kind::kExportBegin, kOwnedSlot, kOther, 2)));
  EXPECT_TRUE(IsApplied(table, Cmd(Kind::kExportBegin, kOwnedSlot, kOther, 3)));
  EXPECT_TRUE(IsApplied(table, Cmd(Kind::kHandoff, kOwnedSlot, kOther, 3)));
  ExpectSameInfo(table.Info(kOwnedSlot), {SlotState::kHandedOff, kOther, kOther, 3});
  EXPECT_TRUE(IsApplied(table, Cmd(Kind::kPurge, kOwnedSlot, 0, 3)));
  ExpectSameInfo(table.Info(kOwnedSlot), {SlotState::kNotOwned, kOther, kOther, 3});
  // Getting the slot back needs a ver above 3.
  EXPECT_FALSE(IsApplied(table, Cmd(Kind::kImportBegin, kOwnedSlot, kOther, 3)));
  EXPECT_TRUE(IsApplied(table, Cmd(Kind::kImportBegin, kOwnedSlot, kOther, 4)));
  EXPECT_TRUE(IsApplied(table, Cmd(Kind::kImportAbort, kOwnedSlot, 0, 4)));
  ExpectSameInfo(table.Info(kOwnedSlot), {SlotState::kNotOwned, kOther, kOther, 4});
  EXPECT_TRUE(IsApplied(table, Cmd(Kind::kImportBegin, kOwnedSlot, kThird, 5)));
  EXPECT_TRUE(IsApplied(table, Cmd(Kind::kImportCommit, kOwnedSlot, 0, 5)));
  ExpectSameInfo(table.Info(kOwnedSlot), {SlotState::kOwned, kSelf, kSelf, 5});
}

TEST(SlotTable, ImportAbortRecordsTheImportSourceAsOwner) {
  SlotTable table = MakeTable(kSelf);
  EXPECT_TRUE(IsApplied(table, Cmd(Kind::kImportBegin, kNotOwnedSlot, kThird, 2)));
  EXPECT_TRUE(IsApplied(table, Cmd(Kind::kImportAbort, kNotOwnedSlot, 0, 2)));
  ExpectSameInfo(table.Info(kNotOwnedSlot), {SlotState::kNotOwned, kThird, kThird, 2});
}

TEST(SlotTable, HandoffMustNameTheExportTarget) {
  SlotTable table = InState(SlotState::kExporting);
  EXPECT_FALSE(IsApplied(table, Cmd(Kind::kHandoff, kOwnedSlot, kThird, 2)));
  EXPECT_EQ(table.Info(kOwnedSlot).state, SlotState::kExporting);
}

TEST(SlotTable, InvalidSlotPeerAndVerAreIgnored) {
  SlotTable table = MakeTable(kSelf);
  std::string before = table.Serialize();
  for (Kind kind : kAllKinds) {
    EXPECT_FALSE(IsApplied(table, Cmd(kind, 256, kOther, 2)));
    EXPECT_FALSE(IsApplied(table, Cmd(kind, UINT32_MAX, kOther, 2)));
    EXPECT_FALSE(IsApplied(table, Cmd(kind, kOwnedSlot, kOther, 0)));
  }
  EXPECT_FALSE(IsApplied(table, Cmd(Kind::kExportBegin, kOwnedSlot, kSelf, 2)));
  EXPECT_FALSE(IsApplied(table, Cmd(Kind::kExportBegin, kOwnedSlot, SlotTable::kMaxShards, 2)));
  EXPECT_FALSE(IsApplied(table, Cmd(Kind::kImportBegin, kNotOwnedSlot, kSelf, 2)));
  EXPECT_FALSE(IsApplied(table, Cmd(Kind::kImportBegin, kNotOwnedSlot, 1000, 2)));
  EXPECT_FALSE(IsApplied(table, Cmd(Kind::kExportBegin, kOwnedSlot, kOther, UINT64_MAX)));
  EXPECT_EQ(table.Serialize(), before);
}

TEST(SlotTable, SlotsAreIndependent) {
  SlotTable table = MakeTable(kSelf);
  EXPECT_TRUE(IsApplied(table, Cmd(Kind::kExportBegin, 1, kOther, 2)));
  EXPECT_EQ(table.Info(0).state, SlotState::kOwned);
  EXPECT_EQ(table.Info(2).state, SlotState::kOwned);
  EXPECT_EQ(table.Info(1).state, SlotState::kExporting);
}

TEST(SlotTable, ReplayingACommandIsIdempotent) {
  const std::vector<SlotCommand> sequence = {
      Cmd(Kind::kExportBegin, kOwnedSlot, kOther, 2), Cmd(Kind::kHandoff, kOwnedSlot, kOther, 2),
      Cmd(Kind::kPurge, kOwnedSlot, 0, 2), Cmd(Kind::kImportBegin, kNotOwnedSlot, kOther, 2),
      Cmd(Kind::kImportCommit, kNotOwnedSlot, 0, 2)};
  SlotTable table = MakeTable(kSelf);
  for (const SlotCommand& cmd : sequence) {
    EXPECT_TRUE(IsApplied(table, cmd));
    std::string after_first = table.Serialize();
    EXPECT_FALSE(IsApplied(table, cmd));
    EXPECT_EQ(table.Serialize(), after_first);
  }
  EXPECT_FALSE(IsApplied(table, InitCmd(HalfSplit())));
}

// Cross-shard safety checks used by the lockstep tests.
struct Pair {
  SlotTable s;
  SlotTable t;
  bool handed_off = false;
  int checks = 0;

  Pair() : s(MakeTable(kSelf)), t(MakeTable(kOther)) {}

  // Slot kOwnedSlot is owned by S (shard 0) and NotOwned on T (shard 1).
  void Check() {
    ++checks;
    int write_servers = 0;
    write_servers += s.Serves(kOwnedSlot, true) == ServeResult::kServe ? 1 : 0;
    write_servers += t.Serves(kOwnedSlot, true) == ServeResult::kServe ? 1 : 0;
    EXPECT_LE(write_servers, 1);
    if (handed_off) {
      EXPECT_NE(s.Serves(kOwnedSlot, false), ServeResult::kServe);
      EXPECT_NE(s.Serves(kOwnedSlot, true), ServeResult::kServe);
    }
    // Reads by S are never served once T serves writes.
    if (t.Serves(kOwnedSlot, true) == ServeResult::kServe) {
      EXPECT_NE(s.Serves(kOwnedSlot, false), ServeResult::kServe);
    }
  }
};

TEST(SlotTable, HappyPathMigrationKeepsSafetyInvariants) {
  Pair p;
  p.Check();
  EXPECT_EQ(p.s.Serves(kOwnedSlot, true), ServeResult::kServe);
  EXPECT_EQ(p.t.Serves(kOwnedSlot, false), ServeResult::kWrongShard);

  ASSERT_TRUE(IsApplied(p.t, Cmd(Kind::kImportBegin, kOwnedSlot, kSelf, 2)));
  p.Check();
  EXPECT_EQ(p.s.Serves(kOwnedSlot, true), ServeResult::kServe);
  EXPECT_EQ(p.t.Serves(kOwnedSlot, false), ServeResult::kMigrating);
  EXPECT_EQ(p.t.Serves(kOwnedSlot, true), ServeResult::kMigrating);

  ASSERT_TRUE(IsApplied(p.s, Cmd(Kind::kExportBegin, kOwnedSlot, kOther, 2)));
  p.Check();
  EXPECT_EQ(p.s.Serves(kOwnedSlot, false), ServeResult::kServe);
  EXPECT_EQ(p.s.Serves(kOwnedSlot, true), ServeResult::kMigrating);

  ASSERT_TRUE(IsApplied(p.s, Cmd(Kind::kHandoff, kOwnedSlot, kOther, 2)));
  p.handed_off = true;
  p.Check();
  EXPECT_EQ(p.s.Serves(kOwnedSlot, false), ServeResult::kWrongShard);
  EXPECT_EQ(p.s.Info(kOwnedSlot).owner, kOther);
  EXPECT_EQ(p.s.Info(kOwnedSlot).ver, 2U);
  EXPECT_EQ(p.t.Serves(kOwnedSlot, true), ServeResult::kMigrating);

  ASSERT_TRUE(IsApplied(p.t, Cmd(Kind::kImportCommit, kOwnedSlot, 0, 2)));
  p.Check();
  EXPECT_EQ(p.t.Serves(kOwnedSlot, true), ServeResult::kServe);
  EXPECT_EQ(p.t.Serves(kOwnedSlot, false), ServeResult::kServe);
  EXPECT_EQ(p.s.Serves(kOwnedSlot, false), ServeResult::kWrongShard);

  ASSERT_TRUE(IsApplied(p.s, Cmd(Kind::kPurge, kOwnedSlot, 0, 2)));
  p.Check();
  ExpectSameInfo(p.s.Info(kOwnedSlot), {SlotState::kNotOwned, kOther, kOther, 2});
  ExpectSameInfo(p.t.Info(kOwnedSlot), {SlotState::kOwned, kOther, kOther, 2});
  EXPECT_EQ(p.s.OwnerMap()[kOwnedSlot], kOther);
  EXPECT_EQ(p.t.OwnerMap()[kOwnedSlot], kOther);
  EXPECT_GE(p.checks, 6);
}

TEST(SlotTable, MigrationThereAndBackAgain) {
  Pair p;
  ASSERT_TRUE(IsApplied(p.t, Cmd(Kind::kImportBegin, kOwnedSlot, kSelf, 2)));
  ASSERT_TRUE(IsApplied(p.s, Cmd(Kind::kExportBegin, kOwnedSlot, kOther, 2)));
  ASSERT_TRUE(IsApplied(p.s, Cmd(Kind::kHandoff, kOwnedSlot, kOther, 2)));
  ASSERT_TRUE(IsApplied(p.t, Cmd(Kind::kImportCommit, kOwnedSlot, 0, 2)));
  ASSERT_TRUE(IsApplied(p.s, Cmd(Kind::kPurge, kOwnedSlot, 0, 2)));
  // And back: T exports to S at ver 3.
  ASSERT_TRUE(IsApplied(p.s, Cmd(Kind::kImportBegin, kOwnedSlot, kOther, 3)));
  ASSERT_TRUE(IsApplied(p.t, Cmd(Kind::kExportBegin, kOwnedSlot, kSelf, 3)));
  ASSERT_TRUE(IsApplied(p.t, Cmd(Kind::kHandoff, kOwnedSlot, kSelf, 3)));
  ASSERT_TRUE(IsApplied(p.s, Cmd(Kind::kImportCommit, kOwnedSlot, 0, 3)));
  ASSERT_TRUE(IsApplied(p.t, Cmd(Kind::kPurge, kOwnedSlot, 0, 3)));
  ExpectSameInfo(p.s.Info(kOwnedSlot), {SlotState::kOwned, kSelf, kSelf, 3});
  ExpectSameInfo(p.t.Info(kOwnedSlot), {SlotState::kNotOwned, kSelf, kSelf, 3});
}

TEST(SlotTable, AbortBeforeHandoffRestoresOwnershipAndConsumesTheVer) {
  Pair p;
  ASSERT_TRUE(IsApplied(p.t, Cmd(Kind::kImportBegin, kOwnedSlot, kSelf, 2)));
  ASSERT_TRUE(IsApplied(p.s, Cmd(Kind::kExportBegin, kOwnedSlot, kOther, 2)));
  p.Check();
  ASSERT_TRUE(IsApplied(p.s, Cmd(Kind::kExportAbort, kOwnedSlot, kOther, 2)));
  ASSERT_TRUE(IsApplied(p.t, Cmd(Kind::kImportAbort, kOwnedSlot, kSelf, 2)));
  p.Check();
  ExpectSameInfo(p.s.Info(kOwnedSlot), {SlotState::kOwned, kSelf, kSelf, 2});
  ExpectSameInfo(p.t.Info(kOwnedSlot), {SlotState::kNotOwned, kSelf, kSelf, 2});
  EXPECT_EQ(p.s.Serves(kOwnedSlot, true), ServeResult::kServe);
  EXPECT_EQ(p.t.Serves(kOwnedSlot, true), ServeResult::kWrongShard);
  // The re-attempt uses ver 3 and completes.
  ASSERT_TRUE(IsApplied(p.t, Cmd(Kind::kImportBegin, kOwnedSlot, kSelf, 3)));
  ASSERT_TRUE(IsApplied(p.s, Cmd(Kind::kExportBegin, kOwnedSlot, kOther, 3)));
  ASSERT_TRUE(IsApplied(p.s, Cmd(Kind::kHandoff, kOwnedSlot, kOther, 3)));
  ASSERT_TRUE(IsApplied(p.t, Cmd(Kind::kImportCommit, kOwnedSlot, 0, 3)));
  ExpectSameInfo(p.t.Info(kOwnedSlot), {SlotState::kOwned, kOther, kOther, 3});
}

// A delayed or replayed command of an aborted attempt (ver 2) must not touch the re-attempt
// (ver 3), whatever state it finds.
TEST(SlotTable, StaleCommandsOfAnAbortedAttemptAreIgnored) {
  Pair p;
  const SlotCommand old_export_begin = Cmd(Kind::kExportBegin, kOwnedSlot, kOther, 2);
  const SlotCommand old_handoff = Cmd(Kind::kHandoff, kOwnedSlot, kOther, 2);
  const SlotCommand old_export_abort = Cmd(Kind::kExportAbort, kOwnedSlot, kOther, 2);
  const SlotCommand old_import_begin = Cmd(Kind::kImportBegin, kOwnedSlot, kSelf, 2);
  const SlotCommand old_import_commit = Cmd(Kind::kImportCommit, kOwnedSlot, 0, 2);
  const SlotCommand old_import_abort = Cmd(Kind::kImportAbort, kOwnedSlot, 0, 2);
  ASSERT_TRUE(IsApplied(p.t, old_import_begin));
  ASSERT_TRUE(IsApplied(p.s, old_export_begin));
  ASSERT_TRUE(IsApplied(p.s, old_export_abort));
  ASSERT_TRUE(IsApplied(p.t, old_import_abort));

  // Between the abort and the re-attempt.
  for (const SlotCommand& cmd : {old_export_begin, old_handoff, old_export_abort}) {
    EXPECT_FALSE(IsApplied(p.s, cmd));
  }
  for (const SlotCommand& cmd : {old_import_begin, old_import_commit, old_import_abort}) {
    EXPECT_FALSE(IsApplied(p.t, cmd));
  }

  // During the re-attempt.
  ASSERT_TRUE(IsApplied(p.t, Cmd(Kind::kImportBegin, kOwnedSlot, kSelf, 3)));
  ASSERT_TRUE(IsApplied(p.s, Cmd(Kind::kExportBegin, kOwnedSlot, kOther, 3)));
  std::string s_before = p.s.Serialize();
  std::string t_before = p.t.Serialize();
  for (const SlotCommand& cmd : {old_export_begin, old_handoff, old_export_abort}) {
    EXPECT_FALSE(IsApplied(p.s, cmd));
  }
  for (const SlotCommand& cmd : {old_import_begin, old_import_commit, old_import_abort}) {
    EXPECT_FALSE(IsApplied(p.t, cmd));
  }
  EXPECT_EQ(p.s.Serialize(), s_before);
  EXPECT_EQ(p.t.Serialize(), t_before);
  EXPECT_EQ(p.s.Serves(kOwnedSlot, false), ServeResult::kServe);
  EXPECT_EQ(p.s.Serves(kOwnedSlot, true), ServeResult::kMigrating);

  // After the re-attempt completed.
  ASSERT_TRUE(IsApplied(p.s, Cmd(Kind::kHandoff, kOwnedSlot, kOther, 3)));
  ASSERT_TRUE(IsApplied(p.t, Cmd(Kind::kImportCommit, kOwnedSlot, 0, 3)));
  s_before = p.s.Serialize();
  t_before = p.t.Serialize();
  for (const SlotCommand& cmd : {old_export_begin, old_handoff, old_export_abort, old_import_begin,
                                 old_import_commit, old_import_abort}) {
    EXPECT_FALSE(IsApplied(p.s, cmd));
    EXPECT_FALSE(IsApplied(p.t, cmd));
  }
  EXPECT_EQ(p.s.Serialize(), s_before);
  EXPECT_EQ(p.t.Serialize(), t_before);
}

// Three shards: a slot may move to a shard other than its previous owner, whose recorded ver is
// stale (C never heard of the A->B move).
struct Trio {
  SlotTable a{0};
  SlotTable b{1};
  SlotTable c{2};

  Trio() {
    std::vector<uint32_t> owners(256, 0);  // shard 0 owns everything at ver 1
    for (SlotTable* table : {&a, &b, &c}) {
      EXPECT_EQ(table->Apply(InitCmd(owners)), ApplyResult::kApplied);
    }
  }

  void Move(SlotTable& from, uint32_t from_id, SlotTable& to, uint32_t to_id, uint64_t ver) {
    ASSERT_TRUE(IsApplied(to, Cmd(Kind::kImportBegin, kOwnedSlot, from_id, ver)));
    ASSERT_TRUE(IsApplied(from, Cmd(Kind::kExportBegin, kOwnedSlot, to_id, ver)));
    ASSERT_TRUE(IsApplied(from, Cmd(Kind::kHandoff, kOwnedSlot, to_id, ver)));
    ASSERT_TRUE(IsApplied(to, Cmd(Kind::kImportCommit, kOwnedSlot, 0, ver)));
    ASSERT_TRUE(IsApplied(from, Cmd(Kind::kPurge, kOwnedSlot, 0, ver)));
  }

  int WriteServers() const {
    int n = 0;
    for (const SlotTable* table : {&a, &b, &c}) {
      if (table->Serves(kOwnedSlot, true) == ServeResult::kServe) {
        ++n;
      }
    }
    return n;
  }
};

TEST(SlotTable, ThreeShardsMoveToAShardOtherThanThePreviousOwner) {
  Trio trio;
  EXPECT_EQ(trio.c.Info(kOwnedSlot).ver, 1U);
  trio.Move(trio.a, 0, trio.b, 1, 2);
  EXPECT_EQ(trio.WriteServers(), 1);
  // C is still at ver 1 and has not seen the first move; the second move is ver 3.
  ExpectSameInfo(trio.c.Info(kOwnedSlot), {SlotState::kNotOwned, 0, 0, 1});
  ASSERT_TRUE(IsApplied(trio.c, Cmd(Kind::kImportBegin, kOwnedSlot, 1, 3)));
  ExpectSameInfo(trio.c.Info(kOwnedSlot), {SlotState::kImporting, 1, 1, 2});
  ASSERT_TRUE(IsApplied(trio.b, Cmd(Kind::kExportBegin, kOwnedSlot, 2, 3)));
  ASSERT_TRUE(IsApplied(trio.b, Cmd(Kind::kHandoff, kOwnedSlot, 2, 3)));
  ASSERT_TRUE(IsApplied(trio.c, Cmd(Kind::kImportCommit, kOwnedSlot, 0, 3)));
  ASSERT_TRUE(IsApplied(trio.b, Cmd(Kind::kPurge, kOwnedSlot, 0, 3)));
  EXPECT_EQ(trio.WriteServers(), 1);
  ExpectSameInfo(trio.c.Info(kOwnedSlot), {SlotState::kOwned, 2, 2, 3});
  ExpectSameInfo(trio.b.Info(kOwnedSlot), {SlotState::kNotOwned, 2, 2, 3});
  ExpectSameInfo(trio.a.Info(kOwnedSlot), {SlotState::kNotOwned, 1, 1, 2});
}

TEST(SlotTable, ThreeShardsAroundTheRingAndBackKeepsVerMonotone) {
  Trio trio;
  trio.Move(trio.a, 0, trio.b, 1, 2);
  trio.Move(trio.b, 1, trio.c, 2, 3);
  trio.Move(trio.c, 2, trio.a, 0, 4);  // A last saw ver 2
  trio.Move(trio.a, 0, trio.c, 2, 5);  // and back to C
  trio.Move(trio.c, 2, trio.b, 1, 6);
  EXPECT_EQ(trio.WriteServers(), 1);
  ExpectSameInfo(trio.b.Info(kOwnedSlot), {SlotState::kOwned, 1, 1, 6});
  // A table never goes back to an older ver, so an old attempt cannot be replayed.
  EXPECT_FALSE(IsApplied(trio.a, Cmd(Kind::kImportBegin, kOwnedSlot, 1, 3)));
  EXPECT_FALSE(IsApplied(trio.c, Cmd(Kind::kImportBegin, kOwnedSlot, 0, 2)));
  EXPECT_FALSE(IsApplied(trio.c, Cmd(Kind::kImportBegin, kOwnedSlot, 0, 5)));
}

TEST(SlotTable, ImportBeginAtAnOldOrEqualVerIsIgnored) {
  SlotTable table = MakeTable(kSelf);
  ASSERT_TRUE(IsApplied(table, Cmd(Kind::kImportBegin, kNotOwnedSlot, kOther, 5)));
  ASSERT_TRUE(IsApplied(table, Cmd(Kind::kImportAbort, kNotOwnedSlot, 0, 5)));
  ExpectSameInfo(table.Info(kNotOwnedSlot), {SlotState::kNotOwned, kOther, kOther, 5});
  for (uint64_t ver = 0; ver <= 5; ++ver) {
    EXPECT_FALSE(IsApplied(table, Cmd(Kind::kImportBegin, kNotOwnedSlot, kOther, ver)));
  }
  EXPECT_FALSE(IsApplied(table, Cmd(Kind::kImportBegin, kNotOwnedSlot, kSelf, 6)));
  EXPECT_TRUE(IsApplied(table, Cmd(Kind::kImportBegin, kNotOwnedSlot, kOther, 6)));
}

// KNOWN GAP, documented on purpose: a SlotTable only sees its own log. T cannot tell that S never
// exported the slot, so T alone accepts ImportBegin(ver) followed directly by ImportCommit(ver) and
// then serves the slot while S still serves it too. The server/coordinator layer must therefore
// only send ImportCommit after S's Handoff succeeded (and S's table agrees), and must never send
// commands to T for a ver S has not agreed to. Do not "fix" this test by changing SlotTable alone.
TEST(SlotTable, CrossShardGapTAloneAcceptsCommitWithoutSHandoff) {
  Pair p;
  ASSERT_TRUE(IsApplied(p.t, Cmd(Kind::kImportBegin, kOwnedSlot, kSelf, 2)));
  EXPECT_TRUE(IsApplied(p.t, Cmd(Kind::kImportCommit, kOwnedSlot, 0, 2)));
  EXPECT_EQ(p.t.Serves(kOwnedSlot, true), ServeResult::kServe);
  EXPECT_EQ(p.s.Serves(kOwnedSlot, true), ServeResult::kServe);  // two writers: invariant I1 broken
}

// Same gap for a commit racing an abort of the other side: S aborts while T commits.
TEST(SlotTable, CrossShardGapSAbortDoesNotStopTCommit) {
  Pair p;
  ASSERT_TRUE(IsApplied(p.t, Cmd(Kind::kImportBegin, kOwnedSlot, kSelf, 2)));
  ASSERT_TRUE(IsApplied(p.s, Cmd(Kind::kExportBegin, kOwnedSlot, kOther, 2)));
  ASSERT_TRUE(IsApplied(p.s, Cmd(Kind::kExportAbort, kOwnedSlot, kOther, 2)));
  EXPECT_TRUE(IsApplied(p.t, Cmd(Kind::kImportCommit, kOwnedSlot, 0, 2)));
  EXPECT_EQ(p.t.Serves(kOwnedSlot, true), ServeResult::kServe);
  EXPECT_EQ(p.s.Serves(kOwnedSlot, true), ServeResult::kServe);
}

TEST(SlotTable, AbortAfterHandoffIsIgnoredEverywhere) {
  Pair p;
  ASSERT_TRUE(IsApplied(p.t, Cmd(Kind::kImportBegin, kOwnedSlot, kSelf, 2)));
  ASSERT_TRUE(IsApplied(p.s, Cmd(Kind::kExportBegin, kOwnedSlot, kOther, 2)));
  ASSERT_TRUE(IsApplied(p.s, Cmd(Kind::kHandoff, kOwnedSlot, kOther, 2)));
  std::string s_before = p.s.Serialize();
  for (uint64_t ver = 0; ver <= 3; ++ver) {
    EXPECT_FALSE(IsApplied(p.s, Cmd(Kind::kExportAbort, kOwnedSlot, kOther, ver)));
  }
  EXPECT_EQ(p.s.Serialize(), s_before);
  // T can still only roll forward after S handed off; after commit its abort is ignored too.
  ASSERT_TRUE(IsApplied(p.t, Cmd(Kind::kImportCommit, kOwnedSlot, 0, 2)));
  std::string t_before = p.t.Serialize();
  EXPECT_FALSE(IsApplied(p.t, Cmd(Kind::kImportAbort, kOwnedSlot, kSelf, 2)));
  EXPECT_EQ(p.t.Serialize(), t_before);
  ASSERT_TRUE(IsApplied(p.s, Cmd(Kind::kPurge, kOwnedSlot, 0, 2)));
  EXPECT_FALSE(IsApplied(p.s, Cmd(Kind::kExportAbort, kOwnedSlot, kOther, 2)));
}

TEST(SlotTable, TwoReplicasApplyingTheSameLogAreByteIdentical) {
  std::mt19937 rng(7);
  SlotTable a(kSelf);
  SlotTable b(kSelf);
  for (int i = 0; i < 20000; ++i) {
    SlotCommand cmd;
    if (i == 0) {
      cmd = InitCmd(HalfSplit());
    } else {
      cmd = Cmd(kAllKinds[1 + rng() % 7], rng() % 4, rng() % 3, 1 + rng() % 6);
    }
    EXPECT_EQ(a.Apply(cmd), b.Apply(cmd));
  }
  EXPECT_EQ(a.Serialize(), b.Serialize());
  EXPECT_FALSE(a.Serialize().empty());
}

bool SameTable(const SlotTable& a, const SlotTable& b) {
  if (a.Initialized() != b.Initialized()) {
    return false;
  }
  for (uint32_t slot = 0; slot < 256; ++slot) {
    SlotInfo x = a.Info(slot);
    SlotInfo y = b.Info(slot);
    if (x.state != y.state || x.owner != y.owner || x.peer != y.peer || x.ver != y.ver) {
      return false;
    }
  }
  return true;
}

// A random command stream, mostly well aimed at the current state so transitions really happen.
SlotCommand RandomCommand(std::mt19937& rng, const SlotTable& table) {
  constexpr std::array<uint32_t, 7> kSlotsUsed = {0, 1, 2, 130, 255, 256, 1000};
  SlotCommand cmd;
  cmd.kind = kAllKinds[rng() % kAllKinds.size()];
  cmd.slot = kSlotsUsed[rng() % kSlotsUsed.size()];
  cmd.peer = std::array<uint32_t, 5>{0, 1, 2, 63, 64}[rng() % 5];
  if (cmd.slot < 256 && rng() % 4 != 0) {
    cmd.ver = table.Info(cmd.slot).ver + rng() % 3;
  } else {
    cmd.ver = rng() % 5;
  }
  if (cmd.kind == Kind::kInit && rng() % 2 == 0) {
    cmd.init_owner.assign(256, 0);
    for (uint32_t& owner : cmd.init_owner) {
      owner = rng() % 3;
    }
  }
  return cmd;
}

TEST(SlotTable, RandomCommandFuzzKeepsInvariants) {
  std::mt19937 rng(20240607);
  SlotTable table(kSelf);
  std::array<uint64_t, 256> max_ver{};
  int applied = 0;
  for (int i = 0; i < 100000; ++i) {
    SlotCommand cmd = RandomCommand(rng, table);
    SlotTable before = table;  // copy: Serialize's bitwise CRC is too slow for 100k steps
    ApplyResult result = table.Apply(cmd);
    if (result == ApplyResult::kIgnored) {
      ASSERT_TRUE(SameTable(table, before)) << i;
    } else {
      ++applied;
    }
    for (uint32_t slot = 0; slot < 256; ++slot) {
      SlotInfo info = table.Info(slot);
      ASSERT_GE(info.ver, max_ver[slot]) << "ver decreased, slot " << slot << " step " << i;
      max_ver[slot] = info.ver;
      if (info.state == SlotState::kOwned || info.state == SlotState::kExporting) {
        ASSERT_EQ(info.owner, kSelf);
      }
      if (info.state == SlotState::kNotOwned || info.state == SlotState::kHandedOff) {
        ASSERT_NE(info.owner, kSelf);
      }
      ASSERT_FALSE(table.Initialized() && info.state == SlotState::kUninit);
      ASSERT_FALSE(table.Serves(slot, true) == ServeResult::kServe &&
                   info.state != SlotState::kOwned);
    }
    if (i % 1000 == 0) {
      SlotTable restored(kSelf);
      ASSERT_TRUE(SlotTable::Restore(table.Serialize(), restored));
      ASSERT_EQ(restored.Serialize(), table.Serialize());
    }
  }
  EXPECT_GT(applied, 1000);
  SlotTable restored(kSelf);
  ASSERT_TRUE(SlotTable::Restore(table.Serialize(), restored));
  EXPECT_EQ(restored.Serialize(), table.Serialize());
  for (uint32_t slot = 0; slot < 256; ++slot) {
    ExpectSameInfo(restored.Info(slot), table.Info(slot));
  }
}

// ---------------------------------------------------------------- Encode / Decode

std::vector<SlotCommand> SampleCommands() {
  std::vector<SlotCommand> cmds;
  cmds.push_back(InitCmd(HalfSplit()));
  for (Kind kind : kAllKinds) {
    if (kind != Kind::kInit) {
      cmds.push_back(Cmd(kind, 255, 63, 0x0123456789ABCDEFULL));
      cmds.push_back(Cmd(kind, 0, 0, 0));
    }
  }
  return cmds;
}

void ExpectSameCommand(const SlotCommand& a, const SlotCommand& b) {
  EXPECT_EQ(a.kind, b.kind);
  EXPECT_EQ(a.slot, b.slot);
  EXPECT_EQ(a.peer, b.peer);
  EXPECT_EQ(a.ver, b.ver);
  EXPECT_EQ(a.init_owner, b.init_owner);
}

TEST(SlotCommandCodec, RoundTripsEveryKind) {
  for (const SlotCommand& cmd : SampleCommands()) {
    std::string bytes = Encode(cmd);
    auto decoded = DecodeSlotCommand(bytes);
    if (!decoded.has_value()) {
      FAIL() << "decode failed";
    }
    ExpectSameCommand(*decoded, cmd);
    EXPECT_EQ(Encode(*decoded), bytes);
  }
}

TEST(SlotCommandCodec, PinnedLayoutAndTagCannotCollideWithKvCommands) {
  std::string bytes = Encode(Cmd(Kind::kHandoff, 0x0102, 0x0304, 0x05));
  ASSERT_EQ(bytes.size(), 3U + 4 + 4 + 8);
  EXPECT_EQ(bytes[0], 'S');
  EXPECT_EQ(bytes[1], 1);  // format version
  EXPECT_EQ(bytes[2], static_cast<char>(Kind::kHandoff));
  EXPECT_EQ(bytes[3], 0x02);
  EXPECT_EQ(bytes[4], 0x01);
  EXPECT_EQ(bytes[7], 0x04);
  EXPECT_EQ(bytes[11], 0x05);
  for (const SlotCommand& cmd : SampleCommands()) {
    std::string encoded = Encode(cmd);
    ASSERT_FALSE(encoded.empty());
    EXPECT_NE(encoded[0], 'P');
    EXPECT_NE(encoded[0], 'D');
  }
  EXPECT_EQ(Encode(InitCmd(HalfSplit())).size(), 3U + 4 + 4 + 8 + 256 * 4);
}

TEST(SlotCommandCodec, EncodeRejectsInconsistentCommands) {
  EXPECT_THROW(Encode(InitCmd({})), std::invalid_argument);
  EXPECT_THROW(Encode(InitCmd(std::vector<uint32_t>(255, 0))), std::invalid_argument);
  SlotCommand cmd = Cmd(Kind::kPurge, 1, 1, 1);
  cmd.init_owner = {1};
  EXPECT_THROW(Encode(cmd), std::invalid_argument);
}

TEST(SlotCommandCodec, RejectsEveryTruncationAndTrailingBytes) {
  for (const SlotCommand& cmd : SampleCommands()) {
    std::string bytes = Encode(cmd);
    for (std::size_t len = 0; len < bytes.size(); ++len) {
      EXPECT_FALSE(DecodeSlotCommand(std::string_view(bytes).substr(0, len)).has_value()) << len;
    }
    EXPECT_FALSE(DecodeSlotCommand(bytes + '\0').has_value());
    EXPECT_FALSE(DecodeSlotCommand(bytes + bytes).has_value());
  }
}

TEST(SlotCommandCodec, RejectsBadTagVersionKind) {
  std::string good = Encode(Cmd(Kind::kPurge, 1, 1, 1));
  for (std::size_t pos : {0U, 1U, 2U}) {
    for (int value : std::array<int, 9>{0, 1, 2, 8, 'P', 'D', 'S', 0x7F, 0xFF}) {
      std::string mutated = good;
      mutated[pos] = static_cast<char>(value);
      bool expect_ok = mutated == good || (pos == 2 && value >= 1 && value <= 7);
      EXPECT_EQ(DecodeSlotCommand(mutated).has_value(), expect_ok) << pos << " " << value;
    }
  }
  EXPECT_FALSE(DecodeSlotCommand("").has_value());
  EXPECT_FALSE(DecodeSlotCommand("P").has_value());
}

TEST(SlotCommandCodec, DecodeNeverCrashesOnRandomAndMutatedInput) {
  std::mt19937 rng(99);
  std::vector<std::string> seeds;
  for (const SlotCommand& cmd : SampleCommands()) {
    seeds.push_back(Encode(cmd));
  }
  for (int i = 0; i < 100000; ++i) {
    std::string input;
    if (i % 2 == 0) {
      input.resize(rng() % 40);
      for (char& c : input) {
        c = static_cast<char>(rng());
      }
    } else {
      input = seeds[rng() % seeds.size()];
      int flips = 1 + static_cast<int>(rng() % 3);
      for (int f = 0; f < flips; ++f) {
        input[rng() % input.size()] = static_cast<char>(rng());
      }
      if (rng() % 8 == 0) {
        input.resize(rng() % (input.size() + 1));
      }
    }
    auto decoded = DecodeSlotCommand(input);
    if (decoded.has_value()) {
      EXPECT_EQ(Encode(*decoded), input);  // canonical: accepted input re-encodes identically
    }
  }
}

// ---------------------------------------------------------------- Serialize / Restore

std::string WithCrc(std::string body) {
  uint32_t crc = Crc32(body);
  for (int i = 0; i < 4; ++i) {
    body.push_back(static_cast<char>(crc >> (8 * i)));
  }
  return body;
}

// A mid-migration table so all states are present in the snapshot.
SlotTable BusyTable() {
  SlotTable table = MakeTable(kSelf);
  EXPECT_TRUE(IsApplied(table, Cmd(Kind::kExportBegin, 1, kOther, 2)));
  EXPECT_TRUE(IsApplied(table, Cmd(Kind::kExportBegin, 2, kThird, 2)));
  EXPECT_TRUE(IsApplied(table, Cmd(Kind::kHandoff, 2, kThird, 2)));
  EXPECT_TRUE(IsApplied(table, Cmd(Kind::kImportBegin, 200, kOther, 2)));
  return table;
}

TEST(SlotTableSnapshot, RoundTripsAllStates) {
  SlotTable table = BusyTable();
  std::string bytes = table.Serialize();
  EXPECT_EQ(bytes.size(), kSerializedBytes);
  SlotTable restored(kSelf);
  ASSERT_TRUE(SlotTable::Restore(bytes, restored));
  EXPECT_TRUE(restored.Initialized());
  EXPECT_EQ(restored.Serialize(), bytes);
  for (uint32_t slot = 0; slot < 256; ++slot) {
    ExpectSameInfo(restored.Info(slot), table.Info(slot));
  }
  EXPECT_EQ(restored.OwnerMap(), table.OwnerMap());
}

// An uninitialized table has an explicit, non-empty encoding; only a payload with NO table
// section at all (legacy snapshot) is "uninitialized", and the caller then does not call Restore.
TEST(SlotTableSnapshot, UninitializedTableHasAnExplicitMarker) {
  SlotTable uninit(kSelf);
  std::string bytes = uninit.Serialize();
  EXPECT_FALSE(bytes.empty());
  SlotTable table = MakeTable(kSelf);
  ASSERT_TRUE(SlotTable::Restore(bytes, table));
  EXPECT_FALSE(table.Initialized());
  EXPECT_EQ(table.Serialize(), bytes);
  EXPECT_EQ(table.Serves(0, false), ServeResult::kUninitialized);
  SlotTable other(kOther);
  EXPECT_FALSE(SlotTable::Restore(bytes, other));  // marker is per shard too
  std::string flipped = bytes;
  flipped.back() = static_cast<char>(flipped.back() ^ 1);
  EXPECT_FALSE(SlotTable::Restore(flipped, table));
}

TEST(SlotTableSnapshot, EmptyPayloadIsRejectedAndNeverResetsOwnership) {
  SlotTable table = MakeTable(kSelf);
  std::string before = table.Serialize();
  EXPECT_FALSE(SlotTable::Restore("", table));
  EXPECT_TRUE(table.Initialized());
  EXPECT_EQ(table.Serialize(), before);
  EXPECT_EQ(table.Serves(kOwnedSlot, true), ServeResult::kServe);
}

TEST(SlotTableSnapshot, InitAfterRestoreOfAnInitializedTableIsIgnored) {
  SlotTable restored(kSelf);
  ASSERT_TRUE(SlotTable::Restore(BusyTable().Serialize(), restored));
  std::string before = restored.Serialize();
  EXPECT_FALSE(IsApplied(restored, InitCmd(std::vector<uint32_t>(256, kOther))));
  EXPECT_EQ(restored.Serialize(), before);
  // A restored uninitialized table still accepts the one kInit.
  SlotTable fresh(kSelf);
  ASSERT_TRUE(SlotTable::Restore(SlotTable(kSelf).Serialize(), fresh));
  EXPECT_TRUE(IsApplied(fresh, InitCmd(HalfSplit())));
}

TEST(SlotTableSnapshot, RejectsEverySingleBitFlipAndLeavesOutUntouched) {
  std::string good = BusyTable().Serialize();
  SlotTable out = MakeTable(kSelf);
  std::string before = out.Serialize();
  for (std::size_t pos = 0; pos < good.size(); ++pos) {
    std::string bad = good;
    bad[pos] = static_cast<char>(bad[pos] ^ (1 << (pos % 8)));
    ASSERT_FALSE(SlotTable::Restore(bad, out)) << pos;
  }
  EXPECT_EQ(out.Serialize(), before);
}

TEST(SlotTableSnapshot, RejectsTruncatedExtendedAndOversizeInput) {
  std::string good = BusyTable().Serialize();
  SlotTable out = MakeTable(kSelf);
  std::string before = out.Serialize();
  for (std::size_t len = 1; len < good.size(); ++len) {
    ASSERT_FALSE(SlotTable::Restore(std::string_view(good).substr(0, len), out)) << len;
  }
  EXPECT_FALSE(SlotTable::Restore(good + '\0', out));
  EXPECT_FALSE(SlotTable::Restore(good + good, out));
  EXPECT_FALSE(SlotTable::Restore(std::string(8 << 20, 'x'), out));
  EXPECT_FALSE(SlotTable::Restore(std::string(1, '\0'), out));
  EXPECT_EQ(out.Serialize(), before);
}

TEST(SlotTableSnapshot, RejectsTableOfAnotherShard) {
  std::string good = MakeTable(kOther).Serialize();
  SlotTable out(kSelf);
  EXPECT_FALSE(SlotTable::Restore(good, out));
  EXPECT_FALSE(out.Initialized());
}

// Valid CRC but semantically impossible contents must still be rejected.
TEST(SlotTableSnapshot, RejectsSemanticallyInvalidContentEvenWithValidCrc) {
  std::string good = MakeTable(kSelf).Serialize();
  std::string body = good.substr(0, good.size() - 4);
  constexpr std::size_t kFirstSlot = 12;
  SlotTable out(kSelf);
  ASSERT_TRUE(SlotTable::Restore(WithCrc(body), out));  // control: re-CRC'd unchanged copy loads

  auto mutate = [&](std::size_t offset, char value) {
    std::string bad = body;
    bad[kFirstSlot + offset] = value;
    return WithCrc(bad);
  };
  SlotTable fresh(kSelf);
  EXPECT_FALSE(SlotTable::Restore(mutate(0, 9), fresh));  // state > range
  EXPECT_FALSE(SlotTable::Restore(mutate(0, static_cast<char>(SlotState::kUninit)), fresh));
  EXPECT_FALSE(SlotTable::Restore(mutate(1, 100), fresh));  // owner >= 64
  EXPECT_FALSE(SlotTable::Restore(mutate(1, 1), fresh));    // kOwned, owner != self
  EXPECT_FALSE(SlotTable::Restore(mutate(5, 100), fresh));  // peer >= 64
  EXPECT_FALSE(SlotTable::Restore(mutate(9, 0), fresh));    // ver == 0
  std::string bad_version = body;
  bad_version[4] = 2;
  EXPECT_FALSE(SlotTable::Restore(WithCrc(bad_version), fresh));
  std::string bad_magic = body;
  bad_magic[0] = 'X';
  EXPECT_FALSE(SlotTable::Restore(WithCrc(bad_magic), fresh));
  EXPECT_FALSE(fresh.Initialized());
}

TEST(SlotTableSnapshot, RandomGarbageNeverCrashesOrLoads) {
  std::mt19937 rng(5);
  SlotTable out(kSelf);
  for (int i = 0; i < 2000; ++i) {
    std::string input(1 + rng() % 5000, '\0');
    for (char& c : input) {
      c = static_cast<char>(rng());
    }
    EXPECT_FALSE(SlotTable::Restore(input, out));
  }
  EXPECT_FALSE(out.Initialized());
}

}  // namespace
}  // namespace kvstore
