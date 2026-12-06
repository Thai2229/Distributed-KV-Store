#include "kvstore/sharded_client.h"

#include <utility>

namespace kvstore {

namespace {

KvClient::Result NotImplemented() {
  KvClient::Result result;
  result.error = "ShardedClient is not implemented";
  return result;
}

}  // namespace

ShardedClient::ShardedClient(ShardMap map, std::chrono::milliseconds /*rpc_timeout*/,
                             std::chrono::milliseconds /*retry_deadline*/)
    : map_(std::move(map)) {}

// NOLINTNEXTLINE(bugprone-easily-swappable-parameters): (key, value)
KvClient::Result ShardedClient::Put(const std::string&, const std::string&) {
  return NotImplemented();
}

KvClient::Result ShardedClient::Get(const std::string&) { return NotImplemented(); }

KvClient::Result ShardedClient::Delete(const std::string&) { return NotImplemented(); }

std::vector<std::vector<KvClient::StatusInfo>> ShardedClient::Status() { return {}; }

}  // namespace kvstore
