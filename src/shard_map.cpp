#include "kvstore/shard_map.h"

#include <set>
#include <stdexcept>

namespace kvstore {

namespace {

constexpr size_t kMaxSpecLength = 4096;
constexpr size_t kMaxShards = 64;
constexpr size_t kMaxEndpointsPerShard = 16;
constexpr size_t kMaxPortDigits = 5;
constexpr uint32_t kMaxPort = 65535;

std::vector<std::string_view> Split(std::string_view text, char sep) {
  std::vector<std::string_view> parts;
  size_t start = 0;
  while (true) {
    size_t pos = text.find(sep, start);
    if (pos == std::string_view::npos) {
      parts.push_back(text.substr(start));
      return parts;
    }
    parts.push_back(text.substr(start, pos - start));
    start = pos + 1;
  }
}

// host:port with a non-empty host, a port in 1..65535 without sign or leading zero, and no
// whitespace or control characters.
bool ValidEndpoint(std::string_view endpoint) {
  for (char c : endpoint) {
    auto u = static_cast<unsigned char>(c);
    if (u <= 0x20 || u == 0x7f) {
      return false;
    }
  }
  size_t colon = endpoint.find(':');
  if (colon == std::string_view::npos || colon == 0 || colon != endpoint.rfind(':')) {
    return false;
  }
  std::string_view port = endpoint.substr(colon + 1);
  if (port.empty() || port.size() > kMaxPortDigits || port[0] == '0') {
    return false;
  }
  uint32_t value = 0;
  for (char c : port) {
    if (c < '0' || c > '9') {
      return false;
    }
    value = value * 10 + static_cast<uint32_t>(c - '0');
  }
  return value <= kMaxPort;
}

}  // namespace

uint32_t SlotOf(std::string_view key) {
  uint64_t hash = 14695981039346656037ULL;
  for (char c : key) {
    hash ^= static_cast<unsigned char>(c);
    hash *= 1099511628211ULL;
  }
  return static_cast<uint32_t>(hash % kSlots);
}

std::optional<ShardMap> ShardMap::Parse(std::string_view spec) {
  if (spec.empty() || spec.size() > kMaxSpecLength) {
    return std::nullopt;
  }
  std::vector<std::string_view> segments = Split(spec, ';');
  if (segments.size() > kMaxShards) {
    return std::nullopt;
  }
  ShardMap map;
  std::set<std::string_view> seen;
  for (size_t i = 0; i < segments.size(); ++i) {
    std::string_view segment = segments[i];
    size_t eq = segment.find('=');
    if (eq == std::string_view::npos || eq != segment.rfind('=') ||
        segment.substr(0, eq) != std::to_string(i)) {
      return std::nullopt;
    }
    std::vector<std::string_view> endpoints = Split(segment.substr(eq + 1), ',');
    if (endpoints.size() > kMaxEndpointsPerShard) {
      return std::nullopt;
    }
    std::vector<std::string> shard;
    for (std::string_view endpoint : endpoints) {
      if (!ValidEndpoint(endpoint) || !seen.insert(endpoint).second) {
        return std::nullopt;
      }
      shard.emplace_back(endpoint);
    }
    map.shards_.push_back(std::move(shard));
  }
  return map;
}

ShardMap ShardMap::Single() {
  ShardMap map;
  map.shards_.emplace_back();
  return map;
}

uint32_t ShardMap::ShardCount() const { return static_cast<uint32_t>(shards_.size()); }

uint32_t ShardOfSlot(uint32_t slot, uint32_t count) {
  if (slot >= kSlots || count == 0 || count > kMaxShards) {
    throw std::out_of_range("slot or shard count out of range");
  }
  // Smallest i with slot < (i+1)*kSlots/N, i.e. i = ((slot+1)*N - 1) / kSlots.
  return ((slot + 1) * count - 1) / kSlots;
}

uint32_t ShardMap::ShardOfSlot(uint32_t slot) const {
  return kvstore::ShardOfSlot(slot, ShardCount());
}

uint32_t ShardMap::ShardOf(std::string_view key) const { return ShardOfSlot(SlotOf(key)); }

const std::vector<std::string>& ShardMap::Endpoints(uint32_t shard) const {
  if (shard >= shards_.size()) {
    throw std::out_of_range("shard out of range");
  }
  return shards_[shard];
}

}  // namespace kvstore
