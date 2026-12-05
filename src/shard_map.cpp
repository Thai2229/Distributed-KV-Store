#include "kvstore/shard_map.h"

#include <stdexcept>

namespace kvstore {

uint32_t SlotOf(std::string_view) { return 0; }

std::optional<ShardMap> ShardMap::Parse(std::string_view) { return std::nullopt; }

ShardMap ShardMap::Single() { return ShardMap(); }

uint32_t ShardMap::ShardCount() const { return 0; }

uint32_t ShardMap::ShardOfSlot(uint32_t) const { return 0; }

uint32_t ShardMap::ShardOf(std::string_view) const { return 0; }

const std::vector<std::string>& ShardMap::Endpoints(uint32_t) const {
  throw std::out_of_range("stub");
}

}  // namespace kvstore
