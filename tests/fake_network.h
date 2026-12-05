#pragma once

#include <map>
#include <mutex>
#include <optional>
#include <set>

#include "kvstore/raft.h"

// In-memory network: node id -> RaftNode*. Calls to or from an isolated node return nullopt.
class FakeNetwork {
 public:
  void Register(int id, kvstore::RaftNode* node) {
    std::lock_guard<std::mutex> lock(mutex_);
    nodes_[id] = node;
  }
  void Isolate(int id) {
    std::lock_guard<std::mutex> lock(mutex_);
    isolated_.insert(id);
  }
  void Heal(int id) {
    std::lock_guard<std::mutex> lock(mutex_);
    isolated_.erase(id);
  }
  kvstore::Transport& TransportFor(int id) {
    std::lock_guard<std::mutex> lock(mutex_);
    auto& endpoint = endpoints_.try_emplace(id, *this, id).first->second;
    return endpoint;
  }

 private:
  class Endpoint : public kvstore::Transport {
   public:
    Endpoint(FakeNetwork& net, int from) : net_(net), from_(from) {}
    std::optional<kvstore::RequestVoteReply> RequestVote(
        int peer, const kvstore::RequestVoteArgs& args) override {
      kvstore::RaftNode* target = net_.Route(from_, peer);
      if (target == nullptr) {
        return std::nullopt;
      }
      return target->HandleRequestVote(args);
    }
    std::optional<kvstore::AppendEntriesReply> AppendEntries(
        int peer, const kvstore::AppendEntriesArgs& args) override {
      kvstore::RaftNode* target = net_.Route(from_, peer);
      if (target == nullptr) {
        return std::nullopt;
      }
      return target->HandleAppendEntries(args);
    }
    std::optional<kvstore::InstallSnapshotReply> InstallSnapshot(
        int peer, const kvstore::InstallSnapshotArgs& args) override {
      kvstore::RaftNode* target = net_.Route(from_, peer);
      if (target == nullptr) {
        return std::nullopt;
      }
      return target->HandleInstallSnapshot(args);
    }

   private:
    FakeNetwork& net_;
    int from_;
  };

  // Returns the target, or nullptr if either end is isolated or unregistered. The lock is released
  // before the caller invokes the handler.
  kvstore::RaftNode* Route(int from, int to) {
    std::lock_guard<std::mutex> lock(mutex_);
    auto it = nodes_.find(to);
    if (isolated_.count(from) > 0 || isolated_.count(to) > 0 || it == nodes_.end()) {
      return nullptr;
    }
    return it->second;
  }

  std::mutex mutex_;
  std::map<int, kvstore::RaftNode*> nodes_;
  std::set<int> isolated_;
  std::map<int, Endpoint> endpoints_;
};
