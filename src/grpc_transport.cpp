#include "kvstore/grpc_transport.h"

#include <stdexcept>
#include <utility>

namespace kvstore {

GrpcTransport::GrpcTransport(std::map<int, std::string> peer_addresses,
                             std::chrono::milliseconds deadline)
    : peer_addresses_(std::move(peer_addresses)), deadline_(deadline) {}

std::optional<RequestVoteReply> GrpcTransport::RequestVote(int /*peer*/,
                                                           const RequestVoteArgs& /*args*/) {
  throw std::logic_error("GrpcTransport::RequestVote: not implemented");
}

std::optional<AppendEntriesReply> GrpcTransport::AppendEntries(int /*peer*/,
                                                               const AppendEntriesArgs& /*args*/) {
  throw std::logic_error("GrpcTransport::AppendEntries: not implemented");
}

}  // namespace kvstore
