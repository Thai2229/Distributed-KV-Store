#pragma once

#include <gtest/gtest.h>

#include <chrono>
#include <cstdint>
#include <filesystem>
#include <map>
#include <memory>
#include <string>
#include <utility>
#include <vector>

#include "kvstore/kv_server.h"
#include "net_util.h"

inline constexpr kvstore::RaftConfig kFast{
    std::chrono::milliseconds(300), std::chrono::milliseconds(600), std::chrono::milliseconds(50)};

inline std::string Addr(int port) { return "127.0.0.1:" + std::to_string(port); }

// Sets ServerConfig::shard_id/shard_count when they exist; otherwise fails the test at run time,
// so sharding tests compile (and fail clearly) before the fields are implemented.
template <class Config>
void SetShard(Config& config, uint32_t id, uint32_t count) {
  if constexpr (requires {
                  config.shard_id;
                  config.shard_count;
                }) {
    config.shard_id = id;
    config.shard_count = count;
  } else {
    if (id != 0 || count != 1) {
      ADD_FAILURE() << "ServerConfig has no shard_id/shard_count yet";
    }
  }
}

// n KvServers in one process on fixed loopback ports, so a node can be restarted in place.
class Cluster {
 public:
  Cluster(int n, std::filesystem::path dir)
      : ports_(FreePorts(n)), dir_(std::move(dir)), servers_(static_cast<std::size_t>(n)) {}
  ~Cluster() { StopAll(); }
  Cluster(const Cluster&) = delete;
  Cluster& operator=(const Cluster&) = delete;

  void Start(int i) {
    std::map<int, std::string> peers;
    for (std::size_t p = 0; p < ports_.size(); ++p) {
      if (static_cast<int>(p) != i) {
        peers[static_cast<int>(p) + 1] = Address(static_cast<int>(p));
      }
    }
    kvstore::ServerConfig config{i + 1, Address(i), peers, dir_ / std::to_string(i)};
    config.raft = raft;
    config.request_timeout = request_timeout;
    SetShard(config, shard_id, shard_count);
    auto& server = servers_.at(static_cast<std::size_t>(i));
    server = std::make_unique<kvstore::KvServer>(config);
    server->Start();
  }
  std::chrono::milliseconds request_timeout{3000};
  kvstore::RaftConfig raft = kFast;  // used by the next Start()
  uint32_t shard_id = 0;             // used by the next Start()
  uint32_t shard_count = 1;
  void StartAll() {
    for (int i = 0; i < static_cast<int>(ports_.size()); ++i) {
      Start(i);
    }
  }
  void Stop(int i) { servers_.at(static_cast<std::size_t>(i)).reset(); }
  void StopAll() {
    for (int i = 0; i < static_cast<int>(ports_.size()); ++i) {
      Stop(i);
    }
  }
  std::string Address(int i) const { return Addr(ports_.at(static_cast<std::size_t>(i))); }
  kvstore::KvServer& Server(int i) { return *servers_.at(static_cast<std::size_t>(i)); }
  kvstore::RaftNode& Raft(int i) { return servers_.at(static_cast<std::size_t>(i))->Raft(); }
  std::vector<std::string> LiveAddrs() const {
    std::vector<std::string> addrs;
    for (int i = 0; i < static_cast<int>(ports_.size()); ++i) {
      if (servers_.at(static_cast<std::size_t>(i)) != nullptr) {
        addrs.push_back(Address(i));
      }
    }
    return addrs;
  }
  // Index of a live node that currently believes it is leader, or -1.
  int Leader() {
    for (int i = 0; i < static_cast<int>(ports_.size()); ++i) {
      if (servers_.at(static_cast<std::size_t>(i)) != nullptr &&
          Raft(i).GetRole() == kvstore::Role::kLeader) {
        return i;
      }
    }
    return -1;
  }
  int WaitLeader() {
    int leader = -1;
    WaitFor([&] {
      leader = Leader();
      return leader >= 0;
    });
    return leader;
  }

 private:
  std::vector<int> ports_;
  std::filesystem::path dir_;
  std::vector<std::unique_ptr<kvstore::KvServer>> servers_;
};
