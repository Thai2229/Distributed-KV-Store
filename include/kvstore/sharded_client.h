#pragma once

#include <chrono>
#include <memory>
#include <string>
#include <vector>

#include "kvstore/kv_client.h"
#include "kvstore/shard_map.h"

namespace kvstore {

// Routes each key to the KvClient of the shard that owns it (map.ShardOf(key)). Thread-safe like
// KvClient (the map and client list never change; each KvClient synchronizes itself).
// Throws std::invalid_argument if the map has no endpoints. A server answering WRONG_SHARD is never
// retried or redirected: the call fails at once with an error mentioning "wrong shard" and "shard
// map". A shard that is down fails only its keys.
class ShardedClient {
 public:
  // Most WRONG_SHARD hops one operation follows before failing.
  static constexpr int kMaxRedirects = 8;

  explicit ShardedClient(
      ShardMap map, std::chrono::milliseconds rpc_timeout = std::chrono::milliseconds(1000),
      std::chrono::milliseconds retry_deadline = std::chrono::milliseconds(10000));

  // NOLINTNEXTLINE(bugprone-easily-swappable-parameters): (key, value)
  KvClient::Result Put(const std::string& key, const std::string& value);
  KvClient::Result Get(const std::string& key);
  KvClient::Result Delete(const std::string& key);
  // Result[shard][i] is the status of Endpoints(shard)[i]; a node that cannot be reached has
  // ok=false and an error. Not atomic across shards. Queries run one after another, so with
  // blackholed hosts the worst case is shards x endpoints x rpc_timeout (connection refused fails
  // fast).
  std::vector<std::vector<KvClient::StatusInfo>> Status();

 private:
  ShardMap map_;
  std::vector<std::unique_ptr<KvClient>> clients_;  // one per shard, immutable after construction
};

}  // namespace kvstore
