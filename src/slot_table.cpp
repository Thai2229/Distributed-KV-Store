#include "kvstore/slot_table.h"

#include <stdexcept>

#include "kvstore/crc32.h"
#include "kvstore/shard_map.h"

namespace kvstore {

namespace {

constexpr char kCommandTag = 'S';
constexpr char kCommandVersion = 1;
constexpr std::size_t kCommandHeaderBytes = 3 + 4 + 4 + 8;
constexpr std::size_t kCommandInitBytes = kCommandHeaderBytes + std::size_t{kSlots} * 4;
constexpr uint8_t kMaxKind = SlotCommand::kPurge;

constexpr std::string_view kTableMagic = "SLTB";
constexpr std::string_view kUninitMagic = "SLTU";  // explicit "table present, not initialized"
constexpr uint32_t kTableVersion = 1;
constexpr std::size_t kTableHeaderBytes = 4 + 4 + 4;
constexpr std::size_t kTableSlotBytes = 1 + 4 + 4 + 8;
constexpr std::size_t kUninitBytes = kTableHeaderBytes + 4;
constexpr std::size_t kTableBytes = kTableHeaderBytes + std::size_t{kSlots} * kTableSlotBytes + 4;

// NOLINTNEXTLINE(bugprone-easily-swappable-parameters): value then byte count, local helper
void PutLe(std::string& out, uint64_t v, int bytes) {
  for (int i = 0; i < bytes; ++i) {
    out.push_back(static_cast<char>((v >> (8 * i)) & 0xFF));
  }
}

// NOLINTNEXTLINE(bugprone-easily-swappable-parameters): offset then byte count, local helper
uint64_t GetLe(std::string_view data, std::size_t off, int bytes) {
  uint64_t v = 0;
  for (int i = 0; i < bytes; ++i) {
    v |= static_cast<uint64_t>(static_cast<unsigned char>(data[off + static_cast<std::size_t>(i)]))
         << (8 * i);
  }
  return v;
}

bool UsesPeer(SlotCommand::Kind kind) {
  return kind == SlotCommand::kExportBegin || kind == SlotCommand::kHandoff ||
         kind == SlotCommand::kImportBegin;
}

// The invariants every slot of an initialized table keeps; also what Restore demands.
bool ValidSlot(const SlotInfo& info, uint32_t self) {
  if (info.ver == 0 || info.owner >= SlotTable::kMaxShards || info.peer >= SlotTable::kMaxShards) {
    return false;
  }
  switch (info.state) {
    case SlotState::kOwned:
      return info.owner == self && info.peer == self;
    case SlotState::kExporting:
      return info.owner == self && info.peer != self;
    case SlotState::kHandedOff:
      return info.owner == info.peer && info.owner != self && info.ver >= 2;
    case SlotState::kImporting:
    case SlotState::kNotOwned:
      return info.owner == info.peer && info.owner != self;
    case SlotState::kUninit:
      break;
  }
  return false;
}

}  // namespace

std::string Encode(const SlotCommand& cmd) {
  bool is_init = cmd.kind == SlotCommand::kInit;
  if ((is_init && cmd.init_owner.size() != kSlots) || (!is_init && !cmd.init_owner.empty()) ||
      static_cast<uint8_t>(cmd.kind) > kMaxKind) {
    throw std::invalid_argument("malformed SlotCommand");
  }
  std::string out;
  out.push_back(kCommandTag);
  out.push_back(kCommandVersion);
  out.push_back(static_cast<char>(cmd.kind));
  PutLe(out, cmd.slot, 4);
  PutLe(out, cmd.peer, 4);
  PutLe(out, cmd.ver, 8);
  for (uint32_t owner : cmd.init_owner) {
    PutLe(out, owner, 4);
  }
  return out;
}

std::optional<SlotCommand> DecodeSlotCommand(std::string_view data) {
  if (data.size() < kCommandHeaderBytes || data[0] != kCommandTag || data[1] != kCommandVersion ||
      static_cast<uint8_t>(data[2]) > kMaxKind) {
    return std::nullopt;
  }
  SlotCommand cmd;
  cmd.kind = static_cast<SlotCommand::Kind>(static_cast<uint8_t>(data[2]));
  std::size_t expected = kCommandHeaderBytes;
  if (cmd.kind == SlotCommand::kInit) {
    expected = kCommandInitBytes;
  }
  if (data.size() != expected) {
    return std::nullopt;
  }
  cmd.slot = static_cast<uint32_t>(GetLe(data, 3, 4));
  cmd.peer = static_cast<uint32_t>(GetLe(data, 7, 4));
  cmd.ver = GetLe(data, 11, 8);
  if (cmd.kind == SlotCommand::kInit) {
    cmd.init_owner.reserve(kSlots);
    for (std::size_t i = 0; i < kSlots; ++i) {
      cmd.init_owner.push_back(static_cast<uint32_t>(GetLe(data, kCommandHeaderBytes + i * 4, 4)));
    }
  }
  return cmd;
}

SlotTable::SlotTable(uint32_t self_shard) : self_(self_shard) {
  if (self_shard >= kMaxShards) {
    throw std::invalid_argument("self_shard must be < 64");
  }
  slots_.fill(SlotInfo{SlotState::kUninit, self_, self_, 0});
}

bool SlotTable::Initialized() const { return initialized_; }

SlotInfo SlotTable::Info(uint32_t slot) const {
  if (slot >= kSlots) {
    throw std::out_of_range("slot out of range");
  }
  return slots_[slot];
}

ServeResult SlotTable::Serves(uint32_t slot, bool write) const {
  switch (Info(slot).state) {
    case SlotState::kOwned:
      return ServeResult::kServe;
    case SlotState::kExporting:
      if (write) {
        return ServeResult::kMigrating;
      }
      return ServeResult::kServe;
    case SlotState::kImporting:
      return ServeResult::kMigrating;
    case SlotState::kHandedOff:
    case SlotState::kNotOwned:
      return ServeResult::kWrongShard;
    case SlotState::kUninit:
      break;
  }
  return ServeResult::kUninitialized;
}

ApplyResult SlotTable::Apply(const SlotCommand& cmd) {
  if (cmd.kind == SlotCommand::kInit) {
    if (initialized_ || cmd.init_owner.size() != kSlots) {
      return ApplyResult::kIgnored;
    }
    for (uint32_t owner : cmd.init_owner) {
      if (owner >= kMaxShards) {
        return ApplyResult::kIgnored;
      }
    }
    for (uint32_t i = 0; i < kSlots; ++i) {
      uint32_t owner = cmd.init_owner[i];
      SlotState state = SlotState::kNotOwned;
      if (owner == self_) {
        state = SlotState::kOwned;
      }
      slots_[i] = SlotInfo{state, owner, owner, 1};
    }
    initialized_ = true;
    return ApplyResult::kApplied;
  }
  if (static_cast<uint8_t>(cmd.kind) > kMaxKind || cmd.slot >= kSlots || cmd.ver == 0 ||
      cmd.ver > kMaxSlotVer ||
      (UsesPeer(cmd.kind) && (cmd.peer == self_ || cmd.peer >= kMaxShards))) {
    return ApplyResult::kIgnored;
  }
  SlotInfo& info = slots_[cmd.slot];
  // pending ver of an in-flight export/import is always info.ver + 1; aborts consume that ver
  switch (cmd.kind) {
    case SlotCommand::kExportBegin:
      if (info.state == SlotState::kOwned && cmd.ver == info.ver + 1) {
        info.state = SlotState::kExporting;
        info.peer = cmd.peer;
        return ApplyResult::kApplied;
      }
      break;
    case SlotCommand::kExportAbort:
      if (info.state == SlotState::kExporting && cmd.ver == info.ver + 1) {
        info.state = SlotState::kOwned;
        info.peer = self_;
        info.ver = cmd.ver;
        return ApplyResult::kApplied;
      }
      break;
    case SlotCommand::kHandoff:
      if (info.state == SlotState::kExporting && cmd.ver == info.ver + 1 && cmd.peer == info.peer) {
        info.state = SlotState::kHandedOff;
        info.owner = cmd.peer;
        info.ver = cmd.ver;
        return ApplyResult::kApplied;
      }
      break;
    case SlotCommand::kImportBegin:
      // This shard may not have seen the slot's last moves, so any newer ver is accepted; the
      // recorded ver is raised so the pending ver is again info.ver + 1 and ver stays monotone.
      if (info.state == SlotState::kNotOwned && cmd.ver > info.ver) {
        info.ver = cmd.ver - 1;
        info.state = SlotState::kImporting;
        info.owner = cmd.peer;
        info.peer = cmd.peer;
        return ApplyResult::kApplied;
      }
      break;
    case SlotCommand::kImportCommit:
      if (info.state == SlotState::kImporting && cmd.ver == info.ver + 1) {
        info = SlotInfo{SlotState::kOwned, self_, self_, cmd.ver};
        return ApplyResult::kApplied;
      }
      break;
    case SlotCommand::kImportAbort:
      if (info.state == SlotState::kImporting && cmd.ver == info.ver + 1) {
        info.state = SlotState::kNotOwned;
        info.ver = cmd.ver;
        return ApplyResult::kApplied;
      }
      break;
    case SlotCommand::kPurge:
      if (info.state == SlotState::kHandedOff && cmd.ver == info.ver) {
        info.state = SlotState::kNotOwned;
        return ApplyResult::kApplied;
      }
      break;
    case SlotCommand::kInit:
      break;
  }
  return ApplyResult::kIgnored;
}

std::array<uint32_t, 256> SlotTable::OwnerMap() const {
  std::array<uint32_t, 256> owners{};
  for (uint32_t i = 0; i < kSlots; ++i) {
    owners[i] = slots_[i].owner;
  }
  return owners;
}

std::string SlotTable::Serialize() const {
  std::string out(kTableMagic);
  if (!initialized_) {
    out = std::string(kUninitMagic);
  }
  PutLe(out, kTableVersion, 4);
  PutLe(out, self_, 4);
  if (!initialized_) {
    PutLe(out, Crc32(out), 4);
    return out;
  }
  for (const SlotInfo& info : slots_) {
    PutLe(out, static_cast<uint8_t>(info.state), 1);
    PutLe(out, info.owner, 4);
    PutLe(out, info.peer, 4);
    PutLe(out, info.ver, 8);
  }
  PutLe(out, Crc32(out), 4);
  return out;
}

bool SlotTable::Restore(std::string_view data, SlotTable& out) {
  if (data.size() == kUninitBytes && data.substr(0, 4) == kUninitMagic &&
      GetLe(data, 4, 4) == kTableVersion && GetLe(data, 8, 4) == out.self_ &&
      GetLe(data, kUninitBytes - 4, 4) == Crc32(data.substr(0, kUninitBytes - 4))) {
    out.slots_.fill(SlotInfo{SlotState::kUninit, out.self_, out.self_, 0});
    out.initialized_ = false;
    return true;
  }
  if (data.size() != kTableBytes || data.substr(0, 4) != kTableMagic ||
      GetLe(data, 4, 4) != kTableVersion || GetLe(data, 8, 4) != out.self_ ||
      GetLe(data, kTableBytes - 4, 4) != Crc32(data.substr(0, kTableBytes - 4))) {
    return false;
  }
  std::array<SlotInfo, kSlots> parsed{};
  for (std::size_t i = 0; i < kSlots; ++i) {
    std::size_t off = kTableHeaderBytes + i * kTableSlotBytes;
    uint64_t state = GetLe(data, off, 1);
    if (state > static_cast<uint64_t>(SlotState::kNotOwned)) {
      return false;
    }
    parsed[i] =
        SlotInfo{static_cast<SlotState>(state), static_cast<uint32_t>(GetLe(data, off + 1, 4)),
                 static_cast<uint32_t>(GetLe(data, off + 5, 4)), GetLe(data, off + 9, 8)};
    if (!ValidSlot(parsed[i], out.self_)) {
      return false;
    }
  }
  out.slots_ = parsed;
  out.initialized_ = true;
  return true;
}

}  // namespace kvstore
