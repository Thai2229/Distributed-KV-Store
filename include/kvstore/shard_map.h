#pragma once

#include <cstdint>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

namespace kvstore {

inline constexpr uint32_t kSlots = 256;

// FNV-1a 64-bit (offset 14695981039346656037, prime 1099511628211) over the raw key bytes,
// modulo kSlots. Fixed on purpose so clients in other languages can match.
uint32_t SlotOf(std::string_view key);

// Pure slot -> shard -> endpoints map. Shard i of N owns slots [i*256/N, (i+1)*256/N).
class ShardMap {
 public:
  // Spec: "0=h1:p,h2:p;1=h3:p,h4:p". Strict; returns nullopt on any violation.
  static std::optional<ShardMap> Parse(std::string_view spec);
  // One shard, no endpoints: the unsharded default.
  static ShardMap Single();

  uint32_t ShardCount() const;
  // Throws std::out_of_range if slot >= kSlots.
  uint32_t ShardOfSlot(uint32_t slot) const;
  uint32_t ShardOf(std::string_view key) const;
  // Throws std::out_of_range if shard >= ShardCount().
  const std::vector<std::string>& Endpoints(uint32_t shard) const;

 private:
  std::vector<std::vector<std::string>> shards_;
};

}  // namespace kvstore
