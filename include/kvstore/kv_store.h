#pragma once

#include <array>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <optional>
#include <shared_mutex>
#include <string>
#include <string_view>
#include <unordered_map>
#include <utility>
#include <vector>

#include "kvstore/shard_map.h"
#include "kvstore/snapshot_file.h"

namespace kvstore {

constexpr std::uint64_t kMaxSnapshotEntries = 4'000'000;

struct SlotPage {
  std::vector<std::pair<std::string, std::string>> entries;
  bool done;
  std::string next_cursor;
};

struct SlotDigest {
  std::uint64_t count;
  std::uint32_t crc;
};

class KvStore {
 public:
  using Slots = std::array<std::unordered_map<std::string, std::string>, kSlots>;

  void Put(std::string key, std::string value);
  std::optional<std::string> Get(const std::string& key) const;
  // Returns true if the key existed.
  bool Delete(const std::string& key);
  std::size_t Size() const;
  // Sum of key and value sizes.
  std::uint64_t ApproxBytes() const;
  // Deterministic binary snapshot: [u64 count] then per entry (sorted by key)
  // [u32 key_len][key][u32 value_len][value], little endian. Throws std::runtime_error, before
  // copying anything, if the store exceeds kMaxSnapshotEntries or kMaxSnapshotBytes.
  std::string Serialize() const;
  // Point-in-time copy of the store (same limits and throw as Serialize, checked before copying).
  // The returned serializer owns the copy and returns exactly what Serialize() returned at the
  // time of the call; it may run on any thread, any number of times.
  std::function<std::string()> Capture() const;
  // Replaces all contents. Throws std::runtime_error on malformed data (or std::bad_alloc),
  // store unchanged.
  void Restore(std::string_view data);
  // Entries of `slot` in ascending key order strictly after `cursor` (empty = from the start),
  // stopping once key+value bytes reach max_bytes (at least one entry if any remain).
  // next_cursor is the last returned key. Throws std::out_of_range if slot >= kSlots.
  SlotPage ScanSlot(std::uint32_t slot, std::string_view cursor, std::size_t max_bytes) const;
  // Count and CRC32 over the slot's entries in ascending key order of
  // [u32 klen][key][u32 vlen][value] (little endian).
  SlotDigest SlotChecksum(std::uint32_t slot) const;
  // Removes every key of the slot; returns how many were removed.
  std::size_t DeleteSlot(std::uint32_t slot);

 private:
  std::size_t SizeLocked() const;
  mutable std::shared_mutex mutex_;
  Slots slots_;
  std::uint64_t approx_bytes_ = 0;
};

}  // namespace kvstore
