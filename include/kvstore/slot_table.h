#pragma once

#include <array>
#include <cstdint>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

namespace kvstore {

enum class SlotState : uint8_t { kOwned, kExporting, kHandedOff, kImporting, kNotOwned, kUninit };

// owner: the shard that owns the slot by this table's knowledge (self for kOwned/kExporting, the
// target for kHandedOff, the recorded owner for kNotOwned, the source for kImporting). peer: the
// other shard involved (exporting-to / importing-from / handed-off-to); equals owner otherwise.
// ver: never decreases. While kExporting/kImporting it is the last settled ver and the pending ver
// is ver + 1; kHandedOff already carries the new ver. An abort CONSUMES the pending ver (ver
// becomes it), so a stale command of the aborted attempt can never match a later attempt, which
// must use a higher ver. ImportBegin on a kNotOwned slot accepts any ver above the recorded one
// (this shard may have missed earlier moves) and raises the recorded ver to ver - 1.
struct SlotInfo {
  SlotState state;
  uint32_t owner;
  uint32_t peer;
  uint64_t ver;
};

// One replicated log entry. Layout of the encoding (little endian):
//   [0x53 's' tag][u8 format version = 1][u8 kind][u32 slot][u32 peer][u64 ver]
//   and, for kInit only, [256 x u32 owner]. Nothing may follow.
// The first byte 0x53 ('S') cannot collide with the KV command encoding, whose first byte is
// 'P', 'D' or absent (empty no-op).
struct SlotCommand {
  enum Kind : uint8_t {
    kInit,
    kExportBegin,
    kExportAbort,
    kHandoff,
    kImportBegin,
    kImportCommit,
    kImportAbort,
    kPurge
  } kind = kInit;
  uint32_t slot = 0;
  uint32_t peer = 0;
  uint64_t ver = 0;
  std::vector<uint32_t> init_owner;  // exactly 256 entries for kInit, empty otherwise
};

// Throws std::invalid_argument if init_owner is not exactly 256 entries for kInit (or non-empty
// for any other kind).
std::string Encode(const SlotCommand& cmd);
// Strict: any wrong tag/version/kind/length, or trailing bytes, gives nullopt. Never throws.
std::optional<SlotCommand> DecodeSlotCommand(std::string_view data);

enum class ApplyResult : uint8_t { kApplied, kIgnored };
enum class ServeResult : uint8_t { kServe, kWrongShard, kMigrating, kUninitialized };

// Deterministic per-shard slot ownership state machine. Not thread safe; no I/O.
class SlotTable {
 public:
  static constexpr uint32_t kMaxShards = 64;
  // Highest slot ver Apply accepts. A move's ver counts moves of one slot, so a command above
  // this is forged or corrupt and is ignored on every replica (deterministic).
  static constexpr uint64_t kMaxSlotVer = uint64_t{1} << 40;

  // Throws std::invalid_argument if self_shard >= kMaxShards.
  explicit SlotTable(uint32_t self_shard);

  bool Initialized() const;
  // Throws std::out_of_range if slot >= 256. Uninitialized slots report {kUninit, self, self, 0}.
  SlotInfo Info(uint32_t slot) const;
  // Throws std::out_of_range if slot >= 256.
  ServeResult Serves(uint32_t slot, bool write) const;
  // Applies the command only if the slot's state and ver match its expected predecessor, else
  // kIgnored with no state change. Also kIgnored: slot >= 256, ver == 0, peer == self or
  // peer >= kMaxShards (kinds that use peer), malformed kInit, kInit when already initialized.
  ApplyResult Apply(const SlotCommand& cmd);
  std::array<uint32_t, 256> OwnerMap() const;

  // Never empty. Uninitialized: ["SLTU"][u32 version=1][u32 self][u32 crc32] = 16 bytes, so an
  // empty or truncated table section is an error, not "uninitialized". Only a snapshot payload
  // with no table section at all (legacy, documented) means uninitialized: the caller then keeps
  // a fresh SlotTable and does not call Restore. Initialized: ["SLTB"][u32 version=1][u32 self]
  // [256 x (u8 state, u32 owner, u32 peer, u64 ver)][u32 crc32 of everything before] = 4368 bytes.
  std::string Serialize() const;
  // Returns false (and leaves `out` untouched) on any malformed input (including empty input
  // and a table written by a different self shard). Never throws.
  static bool Restore(std::string_view data, SlotTable& out);

 private:
  uint32_t self_;
  bool initialized_ = false;
  std::array<SlotInfo, 256> slots_;
};

}  // namespace kvstore
