#include "kvstore/sharded_client.h"

#include <algorithm>
#include <stdexcept>
#include <thread>
#include <utility>

namespace kvstore {

ShardedClient::ShardedClient(ShardMap map, std::chrono::milliseconds rpc_timeout,
                             std::chrono::milliseconds retry_deadline)
    : map_(std::move(map)), retry_deadline_(retry_deadline) {
  for (uint32_t shard = 0; shard < map_.ShardCount(); ++shard) {
    if (map_.Endpoints(shard).empty()) {
      throw std::invalid_argument("ShardedClient needs endpoints for every shard");
    }
    clients_.push_back(
        std::make_unique<KvClient>(map_.Endpoints(shard), rpc_timeout, retry_deadline));
  }
  for (uint32_t slot = 0; slot < kSlots; ++slot) {
    routes_.at(slot) = Route{map_.ShardOfSlot(slot), 1};
  }
}

namespace {
// A hint above this is treated as hostile: vers grow by a few per move.
constexpr uint64_t kMaxVer = 1ULL << 40;
}  // namespace

ShardedClient::Route ShardedClient::RouteOf(uint32_t slot) {
  std::lock_guard lock(mutex_);
  return routes_.at(slot);
}

// NOLINTNEXTLINE(bugprone-easily-swappable-parameters): (slot, asked, owner)
bool ShardedClient::Learn(uint32_t slot, uint32_t asked, uint32_t owner, uint64_t ver) {
  std::lock_guard lock(mutex_);
  Route& route = routes_.at(slot);
  if (route.shard != asked) {
    return true;  // another thread already moved the slot
  }
  if (ver <= route.ver) {
    return false;
  }
  route = Route{owner, ver};
  return true;
}

// NOLINTNEXTLINE(bugprone-easily-swappable-parameters): (slot, shard)
bool ShardedClient::Refresh(uint32_t slot, uint32_t shard) {
  Route before = RouteOf(slot);
  std::array<Route, kSlots> best{};
  for (const auto& endpoint : map_.Endpoints(shard)) {
    auto info = clients_.at(shard)->GetSlotMap(endpoint);
    if (!info.ok) {
      continue;
    }
    for (uint32_t i = 0; i < kSlots; ++i) {
      uint32_t owner = info.owner.at(i);
      uint64_t ver = info.ver.at(i);
      if (owner < map_.ShardCount() && ver >= 1 && ver <= kMaxVer && ver > best.at(i).ver) {
        best.at(i) = Route{owner, ver};
      }
    }
  }
  std::lock_guard lock(mutex_);
  for (uint32_t i = 0; i < kSlots; ++i) {
    if (best.at(i).ver > routes_.at(i).ver) {
      routes_.at(i) = best.at(i);
    }
  }
  return routes_.at(slot).ver != before.ver || routes_.at(slot).shard != before.shard;
}

template <class Op>
KvClient::Result ShardedClient::Run(const std::string& key, Op op) {
  uint32_t slot = SlotOf(key);
  auto deadline = std::chrono::steady_clock::now() + retry_deadline_;
  auto backoff = std::chrono::milliseconds(50);
  bool retried = false;
  bool refreshed = false;
  for (int hop = 0;; ++hop) {
    uint32_t asked = RouteOf(slot).shard;
    KvClient::Result result = op(*clients_.at(asked));
    retried = retried || result.retried;
    result.retried = retried;
    auto now = std::chrono::steady_clock::now();
    if (result.ok || !result.wrong_shard || hop >= kMaxRedirects || now >= deadline) {
      return result;
    }
    uint32_t owner = result.owner_shard;
    uint64_t ver = result.owner_ver;
    if (owner < map_.ShardCount() && owner != asked && ver >= 1 && ver <= kMaxVer) {
      if (!Learn(slot, asked, owner, ver)) {
        // Older or equal: a lagging replica. Ask again after a pause, the leader may know more.
        std::this_thread::sleep_for(std::min(
            backoff, std::chrono::duration_cast<std::chrono::milliseconds>(deadline - now)));
        backoff = std::min(backoff * 2, std::chrono::milliseconds(500));
      }
      continue;
    }
    if (refreshed || !Refresh(slot, asked)) {
      return result;
    }
    refreshed = true;
  }
}

// NOLINTNEXTLINE(bugprone-easily-swappable-parameters): (key, value)
KvClient::Result ShardedClient::Put(const std::string& key, const std::string& value) {
  return Run(key, [&](KvClient& client) { return client.Put(key, value); });
}

KvClient::Result ShardedClient::Get(const std::string& key) {
  return Run(key, [&](KvClient& client) { return client.Get(key); });
}

KvClient::Result ShardedClient::Delete(const std::string& key) {
  return Run(key, [&](KvClient& client) { return client.Delete(key); });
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
