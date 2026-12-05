#include "kvstore/grpc_transport.h"

#include <utility>

namespace kvstore {

GrpcTransport::GrpcTransport(std::map<int, std::string> peer_addresses,
                             std::chrono::milliseconds deadline)
    : peer_addresses_(std::move(peer_addresses)), deadline_(deadline) {}

std::shared_ptr<v1::RaftService::Stub> GrpcTransport::StubFor(int peer) {
  auto address = peer_addresses_.find(peer);
  if (address == peer_addresses_.end()) {
    return nullptr;
  }
  std::lock_guard lock(mutex_);
  auto& stub = stubs_[peer];
  if (!stub) {
    // No TLS/auth yet: plaintext channels.
    stub = v1::RaftService::NewStub(
        grpc::CreateChannel(address->second, grpc::InsecureChannelCredentials()));
  }
  return stub;
}

std::optional<RequestVoteReply> GrpcTransport::RequestVote(int peer, const RequestVoteArgs& args) {
  auto stub = StubFor(peer);
  if (!stub) {
    return std::nullopt;
  }
  v1::RequestVoteArgs request;
  request.set_term(args.term);
  request.set_candidate_id(args.candidate_id);
  request.set_last_log_index(args.last_log_index);
  request.set_last_log_term(args.last_log_term);
  request.set_pre_vote(args.pre_vote);
  v1::RequestVoteReply reply;
  grpc::ClientContext context;
  context.set_deadline(std::chrono::system_clock::now() + deadline_);
  if (!stub->RequestVote(&context, request, &reply).ok()) {
    return std::nullopt;
  }
  return RequestVoteReply{reply.term(), reply.granted()};
}

std::optional<AppendEntriesReply> GrpcTransport::AppendEntries(int peer,
                                                               const AppendEntriesArgs& args) {
  auto stub = StubFor(peer);
  if (!stub) {
    return std::nullopt;
  }
  v1::AppendEntriesArgs request;
  request.set_term(args.term);
  request.set_leader_id(args.leader_id);
  request.set_prev_log_index(args.prev_log_index);
  request.set_prev_log_term(args.prev_log_term);
  request.set_leader_commit(args.leader_commit);
  for (const auto& entry : args.entries) {
    auto* added = request.add_entries();
    added->set_term(entry.term);
    added->set_command(entry.command);
  }
  v1::AppendEntriesReply reply;
  grpc::ClientContext context;
  context.set_deadline(std::chrono::system_clock::now() + deadline_);
  if (!stub->AppendEntries(&context, request, &reply).ok()) {
    return std::nullopt;
  }
  return AppendEntriesReply{reply.term(), reply.success(), reply.conflict_index()};
}

}  // namespace kvstore
