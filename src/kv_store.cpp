#include "kvstore/kv_store.h"

#include <algorithm>
#include <array>
#include <cstdint>
#include <memory>
#include <mutex>
#include <stdexcept>
#include <utility>
#include <vector>

#include "kvstore/kv_server.h"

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

std::string SerializeMap(const std::unordered_map<std::string, std::string>& map) {
  std::vector<const std::pair<const std::string, std::string>*> entries;
  entries.reserve(map.size());
  std::size_t total = 8;
  for (const auto& kv : map) {
    entries.push_back(&kv);
    total += 8 + kv.first.size() + kv.second.size();
  }
  std::sort(entries.begin(), entries.end(),
            [](const auto* x, const auto* y) { return x->first < y->first; });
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
  auto [it, inserted] = map_.try_emplace(std::move(key));
  if (inserted) {
    approx_bytes_ += it->first.size();
  }
  approx_bytes_ += value.size();
  approx_bytes_ -= it->second.size();
  it->second = std::move(value);
}

std::optional<std::string> KvStore::Get(const std::string& key) const {
  std::shared_lock lock(mutex_);
  auto it = map_.find(key);
  if (it == map_.end()) {
    return std::nullopt;
  }
  return it->second;
}

bool KvStore::Delete(const std::string& key) {
  std::unique_lock lock(mutex_);
  auto it = map_.find(key);
  if (it == map_.end()) {
    return false;
  }
  approx_bytes_ -= it->first.size() + it->second.size();
  map_.erase(it);
  return true;
}

std::size_t KvStore::Size() const {
  std::shared_lock lock(mutex_);
  return map_.size();
}

std::uint64_t KvStore::ApproxBytes() const {
  std::shared_lock lock(mutex_);
  return approx_bytes_;
}

std::string KvStore::Serialize() const {
  std::shared_lock lock(mutex_);
  CheckSnapshotLimits(map_.size(), approx_bytes_);
  return SerializeMap(map_);
}

std::function<std::string()> KvStore::Capture() const {
  std::shared_lock lock(mutex_);
  CheckSnapshotLimits(map_.size(),
                      approx_bytes_);  // before copying: an oversize store costs nothing
  auto copy = std::make_shared<const std::unordered_map<std::string, std::string>>(map_);
  return [copy] { return SerializeMap(*copy); };
}

SlotPage KvStore::ScanSlot(std::uint32_t, std::string_view, std::size_t) const {
  throw std::logic_error("not implemented");
}

SlotDigest KvStore::SlotChecksum(std::uint32_t) const { throw std::logic_error("not implemented"); }

std::size_t KvStore::DeleteSlot(std::uint32_t) { throw std::logic_error("not implemented"); }

void KvStore::Restore(std::string_view data) {
  if (data.size() < 8) {
    throw std::runtime_error("snapshot truncated");
  }
  std::uint64_t count = GetLe(data, 0, 8);
  std::size_t off = 8;
  if (count > kMaxSnapshotEntries || count > (data.size() - off) / 8) {
    throw std::runtime_error("snapshot count exceeds data");
  }
  std::unordered_map<std::string, std::string> parsed;
  parsed.reserve(std::min<std::uint64_t>(count, 65536));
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
    if (!parsed.emplace(parts[0], parts[1]).second) {
      throw std::runtime_error("snapshot duplicate key");
    }
  }
  if (off != data.size()) {
    throw std::runtime_error("snapshot trailing bytes");
  }
  std::uint64_t bytes = 0;
  for (const auto& kv : parsed) {
    bytes += kv.first.size() + kv.second.size();
  }
  std::unique_lock lock(mutex_);
  map_.swap(parsed);
  approx_bytes_ = bytes;
}

}  // namespace kvstore
