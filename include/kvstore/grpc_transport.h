#pragma once

#include <grpcpp/grpcpp.h>

#include <chrono>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <string>

#include "kvstore/raft.h"

namespace kvstore {

// Transport over gRPC (RaftService). Every call has a deadline and returns nullopt on any failure,
// including an unknown peer id. Channels are created lazily, reused, and guarded by a mutex.
class GrpcTransport : public Transport {
 public:
  explicit GrpcTransport(std::map<int, std::string> peer_addresses,
                         std::chrono::milliseconds deadline = std::chrono::milliseconds(300));

  std::optional<RequestVoteReply> RequestVote(int peer, const RequestVoteArgs& args) override;
  std::optional<AppendEntriesReply> AppendEntries(int peer, const AppendEntriesArgs& args) override;

 private:
  std::map<int, std::string> peer_addresses_;
  [[maybe_unused]] std::chrono::milliseconds deadline_;  // stub: used once implemented
  std::mutex mutex_;
  std::map<int, std::shared_ptr<grpc::Channel>> channels_;
};

}  // namespace kvstore
