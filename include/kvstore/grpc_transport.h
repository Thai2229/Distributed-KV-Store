#pragma once

#include <grpcpp/grpcpp.h>

#include <chrono>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <string>

#include "kv.grpc.pb.h"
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
  // Deadline is max(deadline, 2 s): a chunk can be 1 MiB. Never throws.
  std::optional<InstallSnapshotReply> InstallSnapshot(int peer,
                                                      const InstallSnapshotArgs& args) override;

 private:
  std::map<int, std::string> peer_addresses_;
  std::chrono::milliseconds deadline_;
  std::mutex mutex_;
  // Each stub owns its channel.
  std::map<int, std::shared_ptr<v1::RaftService::Stub>> stubs_;
  // Null for an unknown peer.
  std::shared_ptr<v1::RaftService::Stub> StubFor(int peer);
};

}  // namespace kvstore
