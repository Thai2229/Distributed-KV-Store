#include "kvstore/sharded_client.h"

#include <stdexcept>
#include <utility>

namespace kvstore {

ShardedClient::ShardedClient(ShardMap map, std::chrono::milliseconds rpc_timeout,
                             std::chrono::milliseconds retry_deadline)
    : map_(std::move(map)) {
  for (uint32_t shard = 0; shard < map_.ShardCount(); ++shard) {
    if (map_.Endpoints(shard).empty()) {
      throw std::invalid_argument("ShardedClient needs endpoints for every shard");
    }
    clients_.push_back(
        std::make_unique<KvClient>(map_.Endpoints(shard), rpc_timeout, retry_deadline));
  }
}

// NOLINTNEXTLINE(bugprone-easily-swappable-parameters): (key, value)
KvClient::Result ShardedClient::Put(const std::string& key, const std::string& value) {
  return clients_.at(map_.ShardOf(key))->Put(key, value);
}

KvClient::Result ShardedClient::Get(const std::string& key) {
  return clients_.at(map_.ShardOf(key))->Get(key);
}

KvClient::Result ShardedClient::Delete(const std::string& key) {
  return clients_.at(map_.ShardOf(key))->Delete(key);
}

std::vector<std::vector<KvClient::StatusInfo>> ShardedClient::Status() {
  std::vector<std::vector<KvClient::StatusInfo>> all;
  for (uint32_t shard = 0; shard < map_.ShardCount(); ++shard) {
    all.emplace_back();
    for (const auto& endpoint : map_.Endpoints(shard)) {
      all.back().push_back(clients_.at(shard)->Status(endpoint));
    }
  }
  return all;
}

}  // namespace kvstore
