#pragma once

#include <array>
#include <chrono>
#include <cstdint>
#include <memory>
#include <mutex>
#include <string>
#include <vector>

#include "kvstore/kv_client.h"
#include "kvstore/shard_map.h"

namespace kvstore {

// Routes each key to the KvClient of the shard that owns its slot. Thread-safe like KvClient (each
// KvClient synchronizes itself; the per-slot cache has its own mutex).
// Throws std::invalid_argument if the map has no endpoints.
//
// Routing is dynamic. A per-slot cache (owner shard, ver) starts from the static map at ver 1. A
// WRONG_SHARD answer carries a hint (owner_shard, owner_ver); a valid hint (owner_shard below the
// shard count, other than the shard that answered, 1 <= ver <= 2^40) newer than the cached ver
// replaces that one slot, and the call is retried there, at most kMaxRedirects times. An older or
// equal hint (a lagging replica) is ignored and the same shard is retried after a backoff. A
// WRONG_SHARD without a usable hint makes the client read GetSlotMap from the answering shard's
// nodes once per call, merge the entries per slot by highest ver and retry if the slot changed;
// otherwise the call fails with an error mentioning "wrong shard" and "shard map". MIGRATING is
// retried inside KvClient until the call's retry deadline (the move completes or rolls back).
// A write answered WRONG_SHARD or MIGRATING was not applied, so it never reports success; `retried`
// stays true if an earlier attempt of the call timed out. A shard that is down fails only its
// keys. Redirects are checked against the retry deadline between hops, so a call can overrun it by
// at most one hop.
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
  struct Route {
    uint32_t shard = 0;
    uint64_t ver = 0;
  };
  template <class Op>
  KvClient::Result Run(const std::string& key, Op op);
  Route RouteOf(uint32_t slot);
  // True if the cache for `slot` changed (or already differs from `asked`).
  bool Learn(uint32_t slot, uint32_t asked, uint32_t owner, uint64_t ver);
  bool Refresh(uint32_t slot, uint32_t shard);

  ShardMap map_;
  std::chrono::milliseconds retry_deadline_;
  std::vector<std::unique_ptr<KvClient>> clients_;  // one per shard, immutable after construction
  std::mutex mutex_;
  std::array<Route, kSlots> routes_;  // guarded by mutex_
};

}  // namespace kvstore
