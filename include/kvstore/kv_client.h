#pragma once

#include <chrono>
#include <cstdint>
#include <memory>
#include <string>
#include <utility>
#include <vector>

namespace kvstore {

// Thread-safe client: one instance may be shared by many threads. Tries endpoints in order,
// remembers the last known leader and follows NOT_LEADER hints. UNAVAILABLE, TIMEOUT and transport
// errors move to the next endpoint with a 50ms..500ms doubling backoff until retry_deadline.
// MIGRATING (never applied) retries the same endpoint with the same backoff. INVALID_ARGUMENT and
// WRONG_SHARD are returned immediately; WRONG_SHARD sets wrong_shard and the server's hint.
class KvClient {
 public:
  struct Result {
    bool ok = false;
    std::string error;     // empty when ok
    bool found = false;    // Get
    std::string value;     // Get
    bool existed = false;  // Delete
    // An attempt that may have been applied (TIMEOUT/UNAVAILABLE/deadline) was followed by another.
    bool retried = false;
    // WRONG_SHARD: the server's hint (owner_ver 0 means none). Untrusted; the caller validates.
    bool wrong_shard = false;
    std::uint32_t owner_shard = 0;
    std::uint64_t owner_ver = 0;
  };

  // One node's slot table (GetSlotMap), per slot index. Untrusted; the caller validates.
  struct SlotMapInfo {
    bool ok = false;
    std::string error;
    std::vector<std::uint32_t> owner;
    std::vector<std::uint64_t> ver;
  };

  struct StatusInfo {
    bool ok = false;
    std::string error;
    int node_id = 0;
    std::string role;
    std::uint64_t term = 0;
    int leader_id = -1;
    std::uint64_t commit_index = 0;
    std::uint64_t last_log_index = 0;
    std::uint32_t shard_id = 0;
    std::uint32_t shard_count = 0;  // 0: server predates sharding (treat as 1)
    // The Status metrics as (name, value) in print order: scalars, then per operation the
    // <op>_latency_us_le_<bound> buckets, <op>_latency_sum_us and <op>_latency_count.
    // All zeros for a server that predates metrics.
    std::vector<std::pair<std::string, std::uint64_t>> metrics;
  };

  explicit KvClient(std::vector<std::string> endpoints,
                    std::chrono::milliseconds rpc_timeout = std::chrono::milliseconds(1000),
                    std::chrono::milliseconds retry_deadline = std::chrono::milliseconds(10000));
  ~KvClient();
  KvClient(const KvClient&) = delete;
  KvClient& operator=(const KvClient&) = delete;

  // NOLINTNEXTLINE(bugprone-easily-swappable-parameters): (key, value)
  Result Put(const std::string& key, const std::string& value);
  Result Get(const std::string& key);  // missing key: ok=true, found=false
  Result Delete(const std::string& key);
  StatusInfo Status(const std::string& endpoint);       // queries exactly that node, no retry
  SlotMapInfo GetSlotMap(const std::string& endpoint);  // exactly that node, no retry

 private:
  struct Impl;
  std::unique_ptr<Impl> impl_;
};

}  // namespace kvstore
