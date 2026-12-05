#include "kvstore/grpc_transport.h"

#include <algorithm>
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

std::optional<InstallSnapshotReply> GrpcTransport::InstallSnapshot(
    int peer, const InstallSnapshotArgs& args) {
  try {
    auto stub = StubFor(peer);
    if (!stub) {
      return std::nullopt;
    }
    v1::InstallSnapshotArgs request;
    request.set_term(args.term);
    request.set_leader_id(args.leader_id);
    request.set_last_included_index(args.last_included_index);
    request.set_last_included_term(args.last_included_term);
    request.set_offset(args.offset);
    request.set_data(args.data);
    request.set_done(args.done);
    request.set_total_size(args.total_size);
    request.set_data_crc(args.data_crc);
    v1::InstallSnapshotReply reply;
    grpc::ClientContext context;
    auto deadline = std::max(deadline_, std::chrono::milliseconds(2000));
    if (args.done) {  // the receiver verifies and installs the whole snapshot before replying
      deadline += std::chrono::milliseconds(args.total_size * 1000 / (std::uint64_t{8} << 20));
    }
    context.set_deadline(std::chrono::system_clock::now() + deadline);
    if (!stub->InstallSnapshot(&context, request, &reply).ok()) {
      return std::nullopt;
    }
    return InstallSnapshotReply{reply.term(), reply.success()};
  } catch (...) {
    return std::nullopt;
  }
}

}  // namespace kvstore
