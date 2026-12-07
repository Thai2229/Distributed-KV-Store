#pragma once

#include <sys/wait.h>
#include <unistd.h>

#include <atomic>
#include <chrono>
#include <csignal>
#include <cstdint>
#include <filesystem>
#include <stdexcept>
#include <string>
#include <utility>
#include <vector>

#include "ctl_util.h"
#include "kvstore/shard_map.h"
#include "net_util.h"

// Real kvserver processes: `shards` independent Raft groups of `nodes` members each, started with
// --shard-id S --shard-count N. Needs KVSERVER_BINARY and KVCTL_BINARY from the including target.
class ShardProcesses {
 public:
  ShardProcesses(int shards, int nodes) : shards_(shards), nodes_(nodes) {
    static std::atomic<int> counter{0};
    dir_ = std::filesystem::temp_directory_path() /
           ("kvstore_shards_" + std::to_string(getpid()) + "_" + std::to_string(counter++));
    std::filesystem::create_directories(dir_);
    ports_ = FreePorts(shards * nodes);
    pids_.assign(ports_.size(), -1);
  }
  ~ShardProcesses() {
    for (pid_t pid : pids_) {
      if (pid > 0) {
        kill(pid, SIGKILL);
        int status = 0;
        waitpid(pid, &status, 0);
      }
    }
    std::filesystem::remove_all(dir_);
  }
  ShardProcesses(const ShardProcesses&) = delete;
  ShardProcesses& operator=(const ShardProcesses&) = delete;

  std::string Addr(int shard, int node) const {
    return "127.0.0.1:" + std::to_string(ports_.at(Index(shard, node)));
  }
  std::vector<std::string> Addrs(int shard) const {
    std::vector<std::string> out;
    for (int n = 0; n < nodes_; ++n) {
      out.push_back(Addr(shard, n));
    }
    return out;
  }
  static std::string Join(const std::vector<std::string>& items) {
    std::string out;
    for (const auto& item : items) {
      if (!out.empty()) {
        out += ",";
      }
      out += item;
    }
    return out;
  }
  // "0=a,b,c;1=d,e,f"
  std::string Spec() const {
    std::string spec;
    for (int s = 0; s < shards_; ++s) {
      if (s > 0) {
        spec += ";";
      }
      spec += std::to_string(s) + "=" + Join(Addrs(s));
    }
    return spec;
  }

  // Passed to every kvserver as --admin-token-file when non-empty (set before Start()).
  std::string admin_token_file;

  void Start() {
    for (int s = 0; s < shards_; ++s) {
      for (int n = 0; n < nodes_; ++n) {
        Spawn(s, n);
      }
    }
  }

  // True once every shard accepts a put through `kvctl --shards`. False, with a message in
  // `why`, if a process exited first (e.g. kvserver does not know --shard-id yet).
  bool WaitReady(std::string& why) {
    auto map = kvstore::ShardMap::Parse(Spec());
    if (!map) {
      why = "bad spec " + Spec();
      return false;
    }
    for (int s = 0; s < shards_; ++s) {
      std::string key = KeyForShard(*map, static_cast<uint32_t>(s), "ready", 0);
      bool ok = WaitFor(
          [&] {
            if (Exited(why)) {
              return true;
            }
            return RunCtl({"--shards", Spec(), "--timeout-ms", "500", "put", key, "1"}).exit_code ==
                   0;
          },
          std::chrono::seconds(30));
      if (!why.empty()) {
        return false;
      }
      if (!ok) {
        why = "shard " + std::to_string(s) + " never accepted a put";
        return false;
      }
    }
    return true;
  }

  void KillNode(int shard, int node) {
    pid_t& pid = pids_.at(Index(shard, node));
    kill(pid, SIGKILL);
    int status = 0;
    waitpid(pid, &status, 0);
    pid = -1;
  }

  // Node index of the shard's leader as reported by `kvctl status`, or -1.
  int LeaderNode(int shard) const {
    auto status = RunCtl({"--endpoints", Join(Addrs(shard)), "--timeout-ms", "300", "status"});
    for (int n = 0; n < nodes_; ++n) {
      auto line = status.out.find(Addr(shard, n) + " ");
      if (line != std::string::npos &&
          status.out.substr(line, status.out.find('\n', line) - line).find("role=leader") !=
              std::string::npos) {
        return n;
      }
    }
    return -1;
  }

  // The parsed Spec(); throws if it is invalid.
  kvstore::ShardMap Map() const {
    auto map = kvstore::ShardMap::Parse(Spec());
    if (!map.has_value()) {
      throw std::runtime_error("bad spec " + Spec());
    }
    return std::move(map).value();
  }

  // The nth (0-based) key "<prefix><i>" that the map assigns to `shard`.
  static std::string KeyForShard(const kvstore::ShardMap& map, uint32_t shard,
                                 const std::string& prefix, int nth) {
    for (int i = 0;; ++i) {
      std::string key = prefix + std::to_string(i);
      if (map.ShardOf(key) == shard && nth-- == 0) {
        return key;
      }
    }
  }

 private:
  std::size_t Index(int shard, int node) const {
    return static_cast<std::size_t>(shard * nodes_ + node);
  }
  bool Exited(std::string& why) {
    for (std::size_t i = 0; i < pids_.size(); ++i) {
      int status = 0;
      if (pids_.at(i) > 0 && waitpid(pids_.at(i), &status, WNOHANG) == pids_.at(i)) {
        pids_.at(i) = -1;
        why = "kvserver #" + std::to_string(i) + " exited early (wait status " +
              std::to_string(status) + "); it must accept --shard-id and --shard-count";
        return true;
      }
    }
    return false;
  }
  void Spawn(int shard, int node) {
    std::string peers;
    for (int p = 0; p < nodes_; ++p) {
      if (p != node) {
        if (!peers.empty()) {
          peers += ",";
        }
        peers += std::to_string(p + 1) + "=" + Addr(shard, p);
      }
    }
    std::string data_dir = (dir_ / (std::to_string(shard) + "_" + std::to_string(node))).string();
    std::vector<std::string> args = {KVSERVER_BINARY,
                                     "--id",
                                     std::to_string(node + 1),
                                     "--listen",
                                     Addr(shard, node),
                                     "--data-dir",
                                     data_dir,
                                     "--peers",
                                     peers,
                                     "--shard-id",
                                     std::to_string(shard),
                                     "--shard-count",
                                     std::to_string(shards_)};
    if (!admin_token_file.empty()) {
      args.push_back("--admin-token-file");
      args.push_back(admin_token_file);
    }
    pid_t pid = fork();
    if (pid == 0) {
      std::vector<char*> argv;
      for (auto& arg : args) {
        argv.push_back(arg.data());
      }
      argv.push_back(nullptr);
      execv(KVSERVER_BINARY, argv.data());
      _exit(127);
    }
    pids_.at(Index(shard, node)) = pid;
  }

  int shards_;
  int nodes_;
  std::filesystem::path dir_;
  std::vector<int> ports_;
  std::vector<pid_t> pids_;
};
