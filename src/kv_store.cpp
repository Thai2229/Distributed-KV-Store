#include "kvstore/kv_store.h"

#include <algorithm>
#include <array>
#include <cstdint>
#include <memory>
#include <mutex>
#include <stdexcept>
#include <utility>
#include <vector>

#include "kvstore/crc32.h"
#include "kvstore/kv_server.h"
#include "kvstore/shard_map.h"

namespace kvstore {

namespace {

// NOLINTNEXTLINE(bugprone-easily-swappable-parameters): value then byte count, local helper
void PutLe(std::string& out, std::uint64_t v, int bytes) {
  for (int i = 0; i < bytes; ++i) {
    out.push_back(static_cast<char>((v >> (8 * i)) & 0xFF));
  }
}

// NOLINTNEXTLINE(bugprone-easily-swappable-parameters): offset then byte count, local helper
std::uint64_t GetLe(std::string_view data, std::size_t off, int bytes) {
  std::uint64_t v = 0;
  for (int i = 0; i < bytes; ++i) {
    v |= static_cast<std::uint64_t>(static_cast<unsigned char>(data[off + i])) << (8 * i);
  }
  return v;
}

void CheckSnapshotLimits(std::size_t entries, std::uint64_t bytes) {
  // Serialized size: 8 byte count, then 8 bytes of lengths per entry (see SerializeMap).
  if (entries > kMaxSnapshotEntries || bytes + 8 * entries + 8 > kMaxSnapshotBytes) {
    throw std::runtime_error("store too large to snapshot");
  }
}

using Entry = std::pair<const std::string, std::string>;

void SortByKey(std::vector<const Entry*>& entries) {
  std::sort(entries.begin(), entries.end(),
            [](const auto* x, const auto* y) { return x->first < y->first; });
}

void CheckSlot(std::uint32_t slot) {
  if (slot >= kSlots) {
    throw std::out_of_range("slot out of range");
  }
}

std::string SerializeMap(const KvStore::Slots& slots) {
  std::vector<const Entry*> entries;
  std::size_t total = 8;
  for (const auto& map : slots) {
    for (const auto& kv : map) {
      entries.push_back(&kv);
      total += 8 + kv.first.size() + kv.second.size();
    }
  }
  SortByKey(entries);
  std::string out;
  out.reserve(total);
  PutLe(out, entries.size(), 8);
  for (const auto* kv : entries) {
    PutLe(out, kv->first.size(), 4);
    out += kv->first;
    PutLe(out, kv->second.size(), 4);
    out += kv->second;
  }
  return out;
}

}  // namespace

void KvStore::Put(std::string key, std::string value) {
  std::unique_lock lock(mutex_);
  auto& map = slots_[SlotOf(key)];
  auto [it, inserted] = map.try_emplace(std::move(key));
  if (inserted) {
    approx_bytes_ += it->first.size();
  }
  approx_bytes_ += value.size();
  approx_bytes_ -= it->second.size();
  it->second = std::move(value);
}

std::optional<std::string> KvStore::Get(const std::string& key) const {
  std::shared_lock lock(mutex_);
  const auto& map = slots_[SlotOf(key)];
  auto it = map.find(key);
  if (it == map.end()) {
    return std::nullopt;
  }
  return it->second;
}

bool KvStore::Delete(const std::string& key) {
  std::unique_lock lock(mutex_);
  auto& map = slots_[SlotOf(key)];
  auto it = map.find(key);
  if (it == map.end()) {
    return false;
  }
  approx_bytes_ -= it->first.size() + it->second.size();
  map.erase(it);
  return true;
}

std::size_t KvStore::Size() const {
  std::shared_lock lock(mutex_);
  return SizeLocked();
}

std::uint64_t KvStore::ApproxBytes() const {
  std::shared_lock lock(mutex_);
  return approx_bytes_;
}

std::string KvStore::Serialize() const {
  std::shared_lock lock(mutex_);
  CheckSnapshotLimits(SizeLocked(), approx_bytes_);
  return SerializeMap(slots_);
}

std::function<std::string()> KvStore::Capture() const {
  std::shared_lock lock(mutex_);
  CheckSnapshotLimits(SizeLocked(),
                      approx_bytes_);  // before copying: an oversize store costs nothing
  auto copy = std::make_shared<const Slots>(slots_);
  return [copy] { return SerializeMap(*copy); };
}

void KvStore::Restore(std::string_view data) {
  if (data.size() < 8) {
    throw std::runtime_error("snapshot truncated");
  }
  std::uint64_t count = GetLe(data, 0, 8);
  std::size_t off = 8;
  if (count > kMaxSnapshotEntries || count > (data.size() - off) / 8) {
    throw std::runtime_error("snapshot count exceeds data");
  }
  Slots parsed;
  for (std::uint64_t i = 0; i < count; ++i) {
    const std::array<std::size_t, 2> maxes = {kMaxKeyBytes, kMaxValueBytes};
    std::array<std::size_t, 2> lens{};
    std::array<std::string_view, 2> parts;
    for (int j = 0; j < 2; ++j) {
      if (data.size() - off < 4) {
        throw std::runtime_error("snapshot truncated");
      }
      lens[j] = GetLe(data, off, 4);
      off += 4;
      if ((j == 0 && lens[j] == 0) || lens[j] > maxes[j] || lens[j] > data.size() - off) {
        throw std::runtime_error("snapshot entry length invalid");
      }
      parts[j] = data.substr(off, lens[j]);
      off += lens[j];
    }
    if (!parsed[SlotOf(parts[0])].emplace(parts[0], parts[1]).second) {
      throw std::runtime_error("snapshot duplicate key");
    }
  }
  if (off != data.size()) {
    throw std::runtime_error("snapshot trailing bytes");
  }
  std::uint64_t bytes = 0;
  for (const auto& map : parsed) {
    for (const auto& kv : map) {
      bytes += kv.first.size() + kv.second.size();
    }
  }
  std::unique_lock lock(mutex_);
  slots_.swap(parsed);
  approx_bytes_ = bytes;
}

std::size_t KvStore::SizeLocked() const {
  std::size_t total = 0;
  for (const auto& map : slots_) {
    total += map.size();
  }
  return total;
}

SlotPage KvStore::ScanSlot(std::uint32_t slot, std::string_view cursor,
                           std::size_t max_bytes) const {
  CheckSlot(slot);
  std::shared_lock lock(mutex_);
  // shortcut: sorts the slot's remaining keys on every page; fine for slots of modest size.
  std::vector<const Entry*> rest;
  for (const auto& kv : slots_[slot]) {
    if (cursor.empty() || std::string_view(kv.first) > cursor) {
      rest.push_back(&kv);
    }
  }
  SortByKey(rest);
  SlotPage page{{}, true, {}};
  std::size_t bytes = 0;
  for (const auto* kv : rest) {
    if (!page.entries.empty() && bytes >= max_bytes) {
      page.done = false;
      break;
    }
    page.entries.emplace_back(kv->first, kv->second);
    page.next_cursor = kv->first;
    bytes += kv->first.size() + kv->second.size();
  }
  return page;
}

SlotDigest KvStore::SlotChecksum(std::uint32_t slot) const {
  CheckSlot(slot);
  std::shared_lock lock(mutex_);
  std::vector<const Entry*> entries;
  for (const auto& kv : slots_[slot]) {
    entries.push_back(&kv);
  }
  SortByKey(entries);
  SlotDigest digest{entries.size(), 0};
  for (const auto* kv : entries) {
    std::string len;
    PutLe(len, kv->first.size(), 4);
    digest.crc = Crc32(len, digest.crc);
    digest.crc = Crc32(kv->first, digest.crc);
    len.clear();
    PutLe(len, kv->second.size(), 4);
    digest.crc = Crc32(len, digest.crc);
    digest.crc = Crc32(kv->second, digest.crc);
  }
  return digest;
}

std::size_t KvStore::DeleteSlot(std::uint32_t slot) {
  CheckSlot(slot);
  std::unique_lock lock(mutex_);
  auto& map = slots_[slot];
  std::size_t removed = map.size();
  for (const auto& kv : map) {
    approx_bytes_ -= kv.first.size() + kv.second.size();
  }
  map.clear();
  return removed;
}

}  // namespace kvstore
