#include <grpcpp/grpcpp.h>
#include <gtest/gtest.h>
#include <unistd.h>

#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <filesystem>
#include <map>
#include <memory>
#include <string>
#include <thread>
#include <vector>

#include "cluster_fixture.h"
#include "kv.grpc.pb.h"
#include "kvstore/crc32.h"
#include "kvstore/grpc_transport.h"
#include "kvstore/kv_server.h"
#include "kvstore/kv_store.h"
#include "net_util.h"

namespace v1 = kvstore::v1;
using namespace std::chrono_literals;

namespace {

constexpr kvstore::RaftConfig kNeverElect{10s, 20s, 50ms};

template <class Stub, class Req, class Resp>
grpc::Status Rpc(const std::string& addr,
                 grpc::Status (Stub::*method)(grpc::ClientContext*, const Req&, Resp*),
                 const Req& req, Resp* resp) {
  Stub stub(grpc::CreateChannel(addr, grpc::InsecureChannelCredentials()));
  grpc::ClientContext ctx;
  ctx.set_deadline(std::chrono::system_clock::now() + 10s);
  return (stub.*method)(&ctx, req, resp);
}

// KvService call; a transport failure is reported as code UNAVAILABLE.
template <class Req, class Resp>
Resp Call(const std::string& addr,
          grpc::Status (v1::KvService::Stub::*method)(grpc::ClientContext*, const Req&, Resp*),
          const Req& req) {
  Resp resp;
  if (!Rpc(addr, method, req, &resp).ok()) {
    resp.set_code(v1::UNAVAILABLE);
  }
  return resp;
}

// NOLINTNEXTLINE(bugprone-easily-swappable-parameters): test helper, (addr, key, value)
v1::PutResponse Put(const std::string& addr, const std::string& key, const std::string& value) {
  v1::PutRequest req;
  req.set_key(key);
  req.set_value(value);
  return Call(addr, &v1::KvService::Stub::Put, req);
}

// NOLINTNEXTLINE(bugprone-easily-swappable-parameters): test helper, (addr, key, value)
v1::GetResponse Get(const std::string& addr, const std::string& key) {
  v1::GetRequest req;
  req.set_key(key);
  return Call(addr, &v1::KvService::Stub::Get, req);
}

// NOLINTNEXTLINE(bugprone-easily-swappable-parameters): test helper, (addr, key, value)
v1::DeleteResponse Delete(const std::string& addr, const std::string& key) {
  v1::DeleteRequest req;
  req.set_key(key);
  return Call(addr, &v1::KvService::Stub::Delete, req);
}

v1::StatusResponse GetStatus(const std::string& addr) {
  return Call(addr, &v1::KvService::Stub::Status, v1::StatusRequest());
}

// Retries NOT_LEADER (following the hint), TIMEOUT and UNAVAILABLE until OK or the deadline.
template <class F>
auto Retry(const std::vector<std::string>& addrs, F call) {
  std::size_t next = 0;
  std::string addr = addrs.at(0);
  auto deadline = std::chrono::steady_clock::now() + 20s;
  while (true) {
    auto resp = call(addr);
    if (resp.code() == v1::OK || resp.code() == v1::INVALID_ARGUMENT ||
        std::chrono::steady_clock::now() > deadline) {
      return resp;
    }
    if (resp.code() == v1::NOT_LEADER && !resp.leader_address().empty()) {
      addr = resp.leader_address();
    } else {
      addr = addrs.at(++next % addrs.size());
    }
    std::this_thread::sleep_for(20ms);
  }
}

class GrpcTest : public ::testing::Test {
 protected:
  void SetUp() override {
    static std::atomic<int> counter{0};
    dir_ = std::filesystem::temp_directory_path() /
           ("kvstore_grpc_" + std::to_string(getpid()) + "_" + std::to_string(counter++));
    std::filesystem::create_directories(dir_);
  }
  void TearDown() override { std::filesystem::remove_all(dir_); }
  std::filesystem::path dir_;
};

v1::PutResponse PutRetry(Cluster& c, const std::string& key, const std::string& value) {
  return Retry(c.LiveAddrs(), [&](const std::string& a) { return Put(a, key, value); });
}

v1::GetResponse GetRetry(Cluster& c, const std::string& key) {
  return Retry(c.LiveAddrs(), [&](const std::string& a) { return Get(a, key); });
}

// A lone node that never starts an election (term stays 0) with one unreachable configured peer 2.
class NodeTest : public GrpcTest {
 protected:
  void SetUp() override {
    GrpcTest::SetUp();
    kvstore::ServerConfig config{1, "127.0.0.1:0", {{2, Addr(FreePorts(1).at(0))}}, dir_ / "n1"};
    config.raft = kNeverElect;
    server_ = std::make_unique<kvstore::KvServer>(config);
    server_->Start();
  }
  void TearDown() override {
    server_.reset();
    GrpcTest::TearDown();
  }
  std::string Address() const { return Addr(server_->Port()); }
  void ExpectAppendRejected(const v1::AppendEntriesArgs& args) {
    v1::AppendEntriesReply reply;
    auto status = Rpc(Address(), &v1::RaftService::Stub::AppendEntries, args, &reply);
    EXPECT_EQ(status.error_code(), grpc::StatusCode::INVALID_ARGUMENT);
    EXPECT_EQ(server_->Raft().Term(), 0U);
    EXPECT_EQ(server_->Raft().LastLogIndex(), 0U);
  }
  std::unique_ptr<kvstore::KvServer> server_;
};

v1::AppendEntriesArgs LeaderArgs(int leader_id) {
  v1::AppendEntriesArgs args;
  args.set_term(5);
  args.set_leader_id(leader_id);
  return args;
}

// A valid KvStore snapshot of one key, as the leader's SendSnapshot would carry it.
std::string OneKeySnapshot() {
  kvstore::KvStore store;
  store.Put("snap-key", "snap-value");
  return store.Serialize();
}

v1::InstallSnapshotArgs SnapshotChunk(int leader_id) {
  v1::InstallSnapshotArgs args;
  args.set_term(5);
  args.set_leader_id(leader_id);
  args.set_last_included_index(3);
  args.set_last_included_term(5);
  return args;
}

}  // namespace

// ---- (A) GrpcTransport ----

TEST(GrpcTransportTest, ClosedPortReturnsNulloptPromptly) {
  kvstore::GrpcTransport transport({{2, Addr(FreePorts(1).at(0))}}, 300ms);
  auto start = std::chrono::steady_clock::now();
  EXPECT_FALSE(transport.RequestVote(2, {1, 1, 0, 0}).has_value());
  EXPECT_FALSE(transport.AppendEntries(2, {1, 1}).has_value());
  EXPECT_LT(std::chrono::steady_clock::now() - start, 2 * 2 * 300ms);
}

TEST(GrpcTransportTest, HungPeerReturnsNulloptWithinDeadline) {
  int port = 0;
  int fd = ListenLocal(port);  // handshakes complete in the backlog; nothing ever replies
  kvstore::GrpcTransport transport({{2, Addr(port)}}, 300ms);
  auto start = std::chrono::steady_clock::now();
  EXPECT_FALSE(transport.RequestVote(2, {1, 1, 0, 0}).has_value());
  EXPECT_LT(std::chrono::steady_clock::now() - start, 300ms + 500ms);
  start = std::chrono::steady_clock::now();
  EXPECT_FALSE(transport.AppendEntries(2, {1, 1}).has_value());
  EXPECT_LT(std::chrono::steady_clock::now() - start, 300ms + 500ms);
  close(fd);
}

TEST(GrpcTransportTest, UnknownPeerReturnsNullopt) {
  kvstore::GrpcTransport transport({{2, Addr(FreePorts(1).at(0))}});
  EXPECT_FALSE(transport.RequestVote(7, {1, 1, 0, 0}).has_value());
  EXPECT_FALSE(transport.AppendEntries(7, {1, 1}).has_value());
}

TEST(GrpcTransportTest, InstallSnapshotOnClosedPortReturnsNulloptPromptlyAndNeverThrows) {
  kvstore::GrpcTransport transport({{2, Addr(FreePorts(1).at(0))}}, 300ms);
  kvstore::InstallSnapshotArgs args{5, 1, 3, 5, 0, std::string(kvstore::kMaxBatchBytes, 'x'), true};
  auto start = std::chrono::steady_clock::now();
  EXPECT_NO_THROW(EXPECT_FALSE(transport.InstallSnapshot(2, args).has_value()));
  EXPECT_NO_THROW(EXPECT_FALSE(transport.InstallSnapshot(7, args).has_value()));  // unknown peer
  EXPECT_LT(std::chrono::steady_clock::now() - start, 3s);
}

TEST(GrpcTransportTest, InstallSnapshotToHungPeerUsesAtLeastTwoSecondsAndNoMore) {
  int port = 0;
  int fd = ListenLocal(port);  // handshakes complete in the backlog; nothing ever replies
  kvstore::GrpcTransport transport({{2, Addr(port)}}, 300ms);
  kvstore::InstallSnapshotArgs args{5, 1, 3, 5, 0, "x", true, 1, 0};
  auto start = std::chrono::steady_clock::now();
  EXPECT_FALSE(transport.InstallSnapshot(2, args).has_value());
  auto elapsed = std::chrono::steady_clock::now() - start;
  EXPECT_GE(elapsed, 1800ms) << "deadline must be max(rpc deadline, 2 s), not the 300 ms one";
  EXPECT_LT(elapsed, 2s + 700ms);
  close(fd);
}

// Accepts InstallSnapshot and sleeps `delay` on a done=true chunk before replying.
class SlowFinalChunkService : public v1::RaftService::Service {
 public:
  grpc::Status InstallSnapshot(grpc::ServerContext*, const v1::InstallSnapshotArgs* request,
                               v1::InstallSnapshotReply* reply) override {
    if (request->done()) {
      std::this_thread::sleep_for(2500ms);
    }
    reply->set_term(request->term());
    reply->set_success(true);
    return grpc::Status::OK;
  }
};

class SlowFinalChunkServer {
 public:
  SlowFinalChunkServer() {
    grpc::ServerBuilder builder;
    builder.AddListeningPort("127.0.0.1:0", grpc::InsecureServerCredentials(), &port);
    builder.RegisterService(&service_);
    server_ = builder.BuildAndStart();
  }
  ~SlowFinalChunkServer() { server_->Shutdown(std::chrono::system_clock::now() + 100ms); }
  SlowFinalChunkServer(const SlowFinalChunkServer&) = delete;
  SlowFinalChunkServer& operator=(const SlowFinalChunkServer&) = delete;
  int port = 0;

 private:
  SlowFinalChunkService service_;
  std::unique_ptr<grpc::Server> server_;
};

TEST(GrpcTransportTest, InstallSnapshotFinalChunkOfALargeSnapshotGetsALongerDeadline) {
  SlowFinalChunkServer server;
  kvstore::GrpcTransport transport({{2, Addr(server.port)}}, 300ms);
  kvstore::InstallSnapshotArgs args{5, 1, 3, 5, 0, "x", true, std::uint64_t{64} << 20, 0};
  auto reply = transport.InstallSnapshot(2, args);
  EXPECT_TRUE(reply.has_value()) << "a final chunk of a 64 MiB snapshot needs more than 2 s";
  EXPECT_TRUE(reply.value_or(kvstore::InstallSnapshotReply{0, false}).success);
}

TEST(GrpcTransportTest, InstallSnapshotFinalChunkOfATinySnapshotKeepsTheTwoSecondDeadline) {
  SlowFinalChunkServer server;
  kvstore::GrpcTransport transport({{2, Addr(server.port)}}, 300ms);
  kvstore::InstallSnapshotArgs args{5, 1, 3, 5, 0, "x", true, 1, 0};
  auto start = std::chrono::steady_clock::now();
  EXPECT_FALSE(transport.InstallSnapshot(2, args).has_value());
  EXPECT_LT(std::chrono::steady_clock::now() - start, 2s + 400ms);
}

TEST_F(NodeTest, TransportInstallSnapshotRoundTripPreservesFields) {
  std::string data = OneKeySnapshot();
  uint32_t crc = kvstore::Crc32(data);
  std::size_t half = data.size() / 2;
  kvstore::GrpcTransport transport({{1, Address()}});
  kvstore::InstallSnapshotArgs first{5, 2, 3, 5, 0, data.substr(0, half), false, data.size(), crc};
  auto reply =
      transport.InstallSnapshot(1, first).value_or(kvstore::InstallSnapshotReply{0, false});
  EXPECT_EQ(reply.term, 5U);
  EXPECT_TRUE(reply.success);
  EXPECT_EQ(server_->Raft().SnapshotIndex(), 0U);  // not done yet
  kvstore::InstallSnapshotArgs last{5, 2, 3, 5, half, data.substr(half), true, data.size(), crc};
  reply = transport.InstallSnapshot(1, last).value_or(kvstore::InstallSnapshotReply{0, false});
  EXPECT_EQ(reply.term, 5U);
  EXPECT_TRUE(reply.success);
  // Only an intact snapshot (right total_size and data_crc) with the right index and term installs.
  EXPECT_TRUE(WaitFor([&] { return server_->Raft().SnapshotIndex() == 3; }));
  EXPECT_EQ(server_->Raft().CommitIndex(), 3U);
}

TEST_F(NodeTest, TransportInstallSnapshotOversizedChunkReturnsNullopt) {
  kvstore::GrpcTransport transport({{1, Address()}});
  kvstore::InstallSnapshotArgs args{5,     2,
                                    3,     5,
                                    0,     std::string(kvstore::kMaxBatchBytes + 1, 'x'),
                                    false, kvstore::kMaxBatchBytes * 2,
                                    0};
  EXPECT_FALSE(transport.InstallSnapshot(1, args).has_value());
  EXPECT_EQ(server_->Raft().Term(), 0U);
}

TEST_F(NodeTest, TransportRequestVoteRoundTrip) {
  kvstore::GrpcTransport transport({{1, Address()}});
  auto reply = transport.RequestVote(1, {5, 2, 0, 0}).value_or(kvstore::RequestVoteReply{0, false});
  EXPECT_EQ(reply.term, 5U);
  EXPECT_TRUE(reply.granted);
}

TEST_F(NodeTest, TransportAppendEntriesRoundTripPreservesCommands) {
  std::string binary;
  for (int c = 0; c < 256; ++c) {
    binary.push_back(static_cast<char>(c));
  }
  kvstore::GrpcTransport transport({{1, Address()}});
  kvstore::AppendEntriesArgs args{5, 2};
  args.entries = {{5, binary}, {5, ""}};
  auto reply = transport.AppendEntries(1, args).value_or(kvstore::AppendEntriesReply{0, false, 0});
  EXPECT_EQ(reply.term, 5U);
  EXPECT_TRUE(reply.success);
  EXPECT_EQ(reply.conflict_index, 2U);  // follower's last log index after the append
  EXPECT_EQ(server_->Raft().LastLogIndex(), 2U);
  auto first = server_->Raft().EntryAt(1).value_or(kvstore::LogEntry{99, "missing"});
  EXPECT_EQ(first.term, 5U);
  EXPECT_EQ(first.command, binary);
  auto second = server_->Raft().EntryAt(2).value_or(kvstore::LogEntry{99, "missing"});
  EXPECT_EQ(second.term, 5U);
  EXPECT_EQ(second.command, "");
}

// ---- (B) validation ----

TEST_F(NodeTest, PutValidatesInputBeforeTouchingRaft) {
  // This node is a follower with no leader: valid input would be NOT_LEADER.
  EXPECT_EQ(Put(Address(), "", "v").code(), v1::INVALID_ARGUMENT);
  EXPECT_EQ(Put(Address(), std::string(kvstore::kMaxKeyBytes + 1, 'k'), "v").code(),
            v1::INVALID_ARGUMENT);
  EXPECT_EQ(Put(Address(), "k", std::string(kvstore::kMaxValueBytes + 1, 'v')).code(),
            v1::INVALID_ARGUMENT);
  EXPECT_EQ(Put(Address(), std::string(kvstore::kMaxKeyBytes, 'k'),
                std::string(kvstore::kMaxValueBytes, 'v'))
                .code(),
            v1::NOT_LEADER);
  EXPECT_EQ(server_->Raft().LastLogIndex(), 0U);
}

TEST_F(NodeTest, RequestVoteFromUnknownCandidateRejected) {
  v1::RequestVoteArgs args;
  args.set_term(5);
  args.set_candidate_id(9);
  v1::RequestVoteReply reply;
  auto status = Rpc(Address(), &v1::RaftService::Stub::RequestVote, args, &reply);
  EXPECT_EQ(status.error_code(), grpc::StatusCode::INVALID_ARGUMENT);
  EXPECT_EQ(server_->Raft().Term(), 0U);
}

TEST_F(NodeTest, AppendEntriesFromUnknownLeaderRejected) { ExpectAppendRejected(LeaderArgs(9)); }

TEST_F(NodeTest, AppendEntriesWithTooManyEntriesRejected) {
  auto args = LeaderArgs(2);
  for (std::size_t i = 0; i < kvstore::kMaxAppendEntries + 1; ++i) {
    args.add_entries()->set_term(5);
  }
  ExpectAppendRejected(args);
}

TEST_F(NodeTest, AppendEntriesWithOversizedCommandRejected) {
  auto args = LeaderArgs(2);
  args.add_entries()->set_command(std::string(kvstore::kMaxCommandBytes + 1, 'x'));
  ExpectAppendRejected(args);
}

TEST_F(NodeTest, AppendEntriesAtTheLimitsAccepted) {
  auto args = LeaderArgs(2);
  auto* first = args.add_entries();
  first->set_term(5);
  first->set_command(std::string(kvstore::kMaxCommandBytes, 'x'));
  for (std::size_t i = 1; i < kvstore::kMaxAppendEntries; ++i) {
    args.add_entries()->set_term(5);
  }
  v1::AppendEntriesReply reply;
  auto status = Rpc(Address(), &v1::RaftService::Stub::AppendEntries, args, &reply);
  EXPECT_TRUE(status.ok());
  EXPECT_TRUE(reply.success());
  EXPECT_EQ(server_->Raft().LastLogIndex(), kvstore::kMaxAppendEntries);
}

TEST_F(NodeTest, InstallSnapshotFromUnknownLeaderRejected) {
  auto args = SnapshotChunk(9);
  args.set_data("x");
  args.set_total_size(1);
  args.set_done(true);
  v1::InstallSnapshotReply reply;
  auto status = Rpc(Address(), &v1::RaftService::Stub::InstallSnapshot, args, &reply);
  EXPECT_EQ(status.error_code(), grpc::StatusCode::INVALID_ARGUMENT);
  EXPECT_EQ(server_->Raft().Term(), 0U);
}

TEST_F(NodeTest, InstallSnapshotOversizedChunkRejected) {
  auto args = SnapshotChunk(2);
  args.set_data(std::string(kvstore::kMaxBatchBytes + 1, 'x'));
  args.set_total_size(kvstore::kMaxBatchBytes * 2);
  v1::InstallSnapshotReply reply;
  auto status = Rpc(Address(), &v1::RaftService::Stub::InstallSnapshot, args, &reply);
  EXPECT_EQ(status.error_code(), grpc::StatusCode::INVALID_ARGUMENT);
  EXPECT_EQ(server_->Raft().Term(), 0U);
}

TEST_F(NodeTest, InstallSnapshotChunkAtTheLimitAccepted) {
  auto args = SnapshotChunk(2);
  args.set_data(std::string(kvstore::kMaxBatchBytes, 'x'));
  args.set_total_size(kvstore::kMaxBatchBytes * 2);
  v1::InstallSnapshotReply reply;
  auto status = Rpc(Address(), &v1::RaftService::Stub::InstallSnapshot, args, &reply);
  EXPECT_TRUE(status.ok());
  EXPECT_TRUE(reply.success());
  EXPECT_EQ(reply.term(), 5U);
  EXPECT_EQ(server_->Raft().Term(), 5U);
}

// ---- (C) single node ----

TEST_F(GrpcTest, SingleNodePutGetDeleteStatus) {
  Cluster cluster(1, dir_);
  cluster.StartAll();
  ASSERT_EQ(cluster.WaitLeader(), 0);
  std::string addr = cluster.Address(0);

  // First read on a fresh leader: ReadIndex is not ready until the server's no-op commits.
  auto missing = Get(addr, "absent");
  EXPECT_EQ(missing.code(), v1::OK);
  EXPECT_FALSE(missing.found());

  EXPECT_EQ(Put(addr, "k", "v1").code(), v1::OK);
  auto got = Get(addr, "k");
  EXPECT_EQ(got.code(), v1::OK);
  EXPECT_TRUE(got.found());
  EXPECT_EQ(got.value(), "v1");

  auto first = Delete(addr, "k");
  EXPECT_EQ(first.code(), v1::OK);
  EXPECT_TRUE(first.existed());
  auto second = Delete(addr, "k");
  EXPECT_EQ(second.code(), v1::OK);
  EXPECT_FALSE(second.existed());
  EXPECT_FALSE(Get(addr, "k").found());

  auto status = GetStatus(addr);
  EXPECT_EQ(status.code(), v1::OK);
  EXPECT_EQ(status.node_id(), 1);
  EXPECT_EQ(status.role(), "leader");
  EXPECT_EQ(status.leader_id(), 1);
  EXPECT_GT(status.term(), 0U);
  EXPECT_GE(status.commit_index(), 3U);  // put + delete (+ no-op)
  EXPECT_GE(status.last_log_index(), status.commit_index());
}

// ---- (D) 3-node cluster ----

TEST_F(GrpcTest, ClusterPutThenGetOnLeader) {
  Cluster cluster(3, dir_);
  cluster.StartAll();
  int leader = cluster.WaitLeader();
  ASSERT_GE(leader, 0);
  EXPECT_EQ(PutRetry(cluster, "k", "v").code(), v1::OK);
  auto got = GetRetry(cluster, "k");
  EXPECT_EQ(got.code(), v1::OK);
  EXPECT_TRUE(got.found());
  EXPECT_EQ(got.value(), "v");
}

TEST_F(GrpcTest, ClusterFollowerAnswersNotLeaderWithLeaderAddress) {
  Cluster cluster(3, dir_);
  cluster.StartAll();
  int leader = cluster.WaitLeader();
  ASSERT_GE(leader, 0);
  int follower = (leader + 1) % 3;
  ASSERT_TRUE(
      WaitFor([&] { return cluster.Raft(follower).LeaderId().value_or(-1) == leader + 1; }));
  auto resp = Put(cluster.Address(follower), "k", "v");
  EXPECT_EQ(resp.code(), v1::NOT_LEADER);
  EXPECT_EQ(resp.leader_address(), cluster.Address(leader));
  auto read = Get(cluster.Address(follower), "k");
  EXPECT_EQ(read.code(), v1::NOT_LEADER);
  EXPECT_EQ(read.leader_address(), cluster.Address(leader));
}

TEST_F(GrpcTest, ClusterSurvivesLeaderStop) {
  Cluster cluster(3, dir_);
  cluster.StartAll();
  int leader = cluster.WaitLeader();
  ASSERT_GE(leader, 0);
  ASSERT_EQ(PutRetry(cluster, "before", "1").code(), v1::OK);
  cluster.Stop(leader);
  int next = cluster.WaitLeader();
  ASSERT_GE(next, 0);
  ASSERT_NE(next, leader);
  auto got = GetRetry(cluster, "before");
  EXPECT_EQ(got.code(), v1::OK);
  EXPECT_TRUE(got.found());
  EXPECT_EQ(got.value(), "1");
  EXPECT_EQ(PutRetry(cluster, "after", "2").code(), v1::OK);
}

TEST_F(GrpcTest, ClusterRestartAllKeepsData) {
  Cluster cluster(3, dir_);
  cluster.StartAll();
  ASSERT_GE(cluster.WaitLeader(), 0);
  for (int i = 0; i < 5; ++i) {
    ASSERT_EQ(PutRetry(cluster, "k" + std::to_string(i), "v" + std::to_string(i)).code(), v1::OK);
  }
  cluster.StopAll();
  cluster.StartAll();
  ASSERT_GE(cluster.WaitLeader(), 0);
  for (int i = 0; i < 5; ++i) {
    auto got = GetRetry(cluster, "k" + std::to_string(i));
    EXPECT_EQ(got.code(), v1::OK);
    EXPECT_TRUE(got.found());
    EXPECT_EQ(got.value(), "v" + std::to_string(i));
  }
}

TEST_F(GrpcTest, ClusterConcurrentPutsAllReadable) {
  constexpr int kThreads = 8;
  constexpr int kPuts = 25;
  Cluster cluster(3, dir_);
  cluster.StartAll();
  int leader = cluster.WaitLeader();
  ASSERT_GE(leader, 0);
  std::vector<std::string> addrs = {cluster.Address(leader)};
  std::atomic<int> failures{0};
  std::vector<std::thread> threads;
  threads.reserve(kThreads);
  for (int t = 0; t < kThreads; ++t) {
    threads.emplace_back([&, t] {
      for (int i = 0; i < kPuts; ++i) {
        std::string key = "t" + std::to_string(t) + "_" + std::to_string(i);
        auto resp = Retry(addrs, [&](const std::string& a) { return Put(a, key, "v" + key); });
        if (resp.code() != v1::OK) {
          ++failures;
        }
      }
    });
  }
  for (auto& thread : threads) {
    thread.join();
  }
  ASSERT_EQ(failures.load(), 0);
  int wrong = 0;
  for (int t = 0; t < kThreads; ++t) {
    for (int i = 0; i < kPuts; ++i) {
      std::string key = "t" + std::to_string(t) + "_" + std::to_string(i);
      auto got = GetRetry(cluster, key);
      if (got.code() != v1::OK || !got.found() || got.value() != "v" + key) {
        ++wrong;
      }
    }
  }
  EXPECT_EQ(wrong, 0);
}

TEST_F(GrpcTest, ClusterGetAfterPutNeverStaleAcrossLeaderChange) {
  Cluster cluster(3, dir_);
  cluster.StartAll();
  int leader = cluster.WaitLeader();
  ASSERT_GE(leader, 0);
  ASSERT_EQ(Put(cluster.Address(leader), "k", "old").code(), v1::OK);
  cluster.Stop(leader);
  // No waiting for an election: the retries race the leader change.
  ASSERT_EQ(PutRetry(cluster, "k", "new").code(), v1::OK);
  auto got = GetRetry(cluster, "k");
  EXPECT_EQ(got.code(), v1::OK);
  EXPECT_TRUE(got.found());
  EXPECT_EQ(got.value(), "new");
}

// ---- (E) hardening ----

// Runs `count` copies of `call` on their own threads.
template <class F>
void RunConcurrently(int count, F call) {
  std::vector<std::thread> threads;
  threads.reserve(static_cast<std::size_t>(count));
  for (int t = 0; t < count; ++t) {
    threads.emplace_back(call);
  }
  for (auto& thread : threads) {
    thread.join();
  }
}

TEST_F(GrpcTest, ClusterConcurrentGetsOnFreshLeaderAppendAtMostOneNoop) {
  Cluster cluster(3, dir_);
  cluster.StartAll();
  int leader = cluster.WaitLeader();
  ASSERT_GE(leader, 0);
  uint64_t base = cluster.Raft(leader).LastLogIndex();
  std::vector<std::string> addrs = {cluster.Address(leader)};
  RunConcurrently(50,
                  [&] { Retry(addrs, [&](const std::string& a) { return Get(a, "absent"); }); });
  EXPECT_LE(cluster.Raft(leader).LastLogIndex(), base + 1);
}

TEST_F(GrpcTest, ClusterGetFloodWithoutQuorumAppendsAtMostOneNoop) {
  Cluster cluster(3, dir_);
  cluster.StartAll();
  int leader = cluster.WaitLeader();
  ASSERT_GE(leader, 0);
  cluster.Stop((leader + 1) % 3);
  cluster.Stop((leader + 2) % 3);
  uint64_t base = cluster.Raft(leader).LastLogIndex();
  RunConcurrently(20, [&] { Get(cluster.Address(leader), "k"); });  // each times out
  EXPECT_LE(cluster.Raft(leader).LastLogIndex(), base + 1);
}

TEST_F(GrpcTest, ClusterStopFailsInFlightPutPromptly) {
  Cluster cluster(3, dir_);
  cluster.StartAll();
  int leader = cluster.WaitLeader();
  ASSERT_GE(leader, 0);
  cluster.Stop((leader + 1) % 3);
  cluster.Stop((leader + 2) % 3);
  v1::PutResponse resp;
  std::chrono::steady_clock::time_point done;
  std::thread put([&] {
    resp = Put(cluster.Address(leader), "k", "v");
    done = std::chrono::steady_clock::now();
  });
  std::this_thread::sleep_for(500ms);  // the Put is now waiting for a quorum that never comes
  auto start = std::chrono::steady_clock::now();
  cluster.Server(leader).Stop();
  put.join();
  EXPECT_EQ(resp.code(), v1::UNAVAILABLE);
  EXPECT_LT(done - start, 2s);
}

TEST_F(GrpcTest, ClusterLargeValuesReplicateToLaggingFollower) {
  constexpr std::size_t kValueBytes = std::size_t{900} * 1024;
  Cluster cluster(3, dir_);
  cluster.StartAll();
  int leader = cluster.WaitLeader();
  ASSERT_GE(leader, 0);
  int lagging = (leader + 1) % 3;
  cluster.Stop(lagging);
  for (int i = 0; i < 3; ++i) {
    ASSERT_EQ(PutRetry(cluster, "big" + std::to_string(i), std::string(kValueBytes, 'v')).code(),
              v1::OK);
  }
  cluster.Start(lagging);
  uint64_t want = cluster.Raft(leader).CommitIndex();
  ASSERT_GE(want, 3U);
  EXPECT_TRUE(WaitFor([&] { return cluster.Raft(lagging).CommitIndex() >= want; }));
  int big = 0;
  for (uint64_t i = 1; i <= want; ++i) {
    auto entry = cluster.Raft(lagging).EntryAt(i).value_or(kvstore::LogEntry{0, ""});
    if (entry.command.size() > kValueBytes) {
      ++big;
    }
  }
  EXPECT_EQ(big, 3);
}

TEST_F(GrpcTest, ClusterClientFloodIsCappedAndDoesNotStarveRaftOrStatus) {
  constexpr int kGets = 70;
  Cluster cluster(3, dir_);
  cluster.request_timeout = 2000ms;
  cluster.StartAll();
  int leader = cluster.WaitLeader();
  ASSERT_GE(leader, 0);
  cluster.Stop((leader + 1) % 3);
  cluster.Stop((leader + 2) % 3);
  std::string addr = cluster.Address(leader);

  std::vector<v1::Code> codes(kGets);
  std::vector<std::chrono::milliseconds> took(kGets);
  std::vector<std::thread> threads;
  threads.reserve(kGets);
  for (int t = 0; t < kGets; ++t) {
    threads.emplace_back([&, t] {
      auto start = std::chrono::steady_clock::now();
      codes.at(static_cast<std::size_t>(t)) = Get(addr, "k").code();
      took.at(static_cast<std::size_t>(t)) = std::chrono::duration_cast<std::chrono::milliseconds>(
          std::chrono::steady_clock::now() - start);
    });
  }
  std::this_thread::sleep_for(500ms);  // the admitted Gets are now blocked

  auto start = std::chrono::steady_clock::now();
  v1::AppendEntriesArgs args;
  args.set_term(0);
  args.set_leader_id(((leader + 1) % 3) + 1);
  v1::AppendEntriesReply reply;
  auto raft_status = Rpc(addr, &v1::RaftService::Stub::AppendEntries, args, &reply);
  EXPECT_TRUE(raft_status.ok()) << raft_status.error_message();
  EXPECT_FALSE(reply.success());
  EXPECT_LT(std::chrono::steady_clock::now() - start, 500ms);

  start = std::chrono::steady_clock::now();
  EXPECT_EQ(GetStatus(addr).code(), v1::OK);
  EXPECT_LT(std::chrono::steady_clock::now() - start, 500ms);

  for (auto& thread : threads) {
    thread.join();
  }
  int rejected = 0;
  for (std::size_t t = 0; t < kGets; ++t) {
    if (codes.at(t) == v1::UNAVAILABLE) {
      EXPECT_LT(took.at(t), 1000ms);
      ++rejected;
    } else {
      EXPECT_TRUE(codes.at(t) == v1::TIMEOUT || codes.at(t) == v1::NOT_LEADER);
    }
  }
  EXPECT_GE(rejected, kGets - static_cast<int>(kvstore::kMaxConcurrentClientRequests));
}

// ---- data dir permissions ----

namespace {
// NOLINTNEXTLINE(bugprone-easily-swappable-parameters): (data_dir, checked) are distinct paths
std::filesystem::perms ModeAfterStart(const std::filesystem::path& data_dir,
                                      const std::filesystem::path& checked) {
  kvstore::KvServer server(kvstore::ServerConfig{1, "127.0.0.1:0", {}, data_dir});
  server.Start();
  return std::filesystem::status(checked).permissions() & std::filesystem::perms::all;
}
}  // namespace

TEST_F(GrpcTest, StartLeavesExistingDataDirModeAlone) {
  auto dir = dir_ / "existing";
  std::filesystem::create_directories(dir);
  std::filesystem::permissions(
      dir, std::filesystem::perms::owner_all | std::filesystem::perms::group_read |
               std::filesystem::perms::group_exec | std::filesystem::perms::others_read |
               std::filesystem::perms::others_exec);
  auto before = std::filesystem::status(dir).permissions();
  EXPECT_EQ(ModeAfterStart(dir, dir), before);
}

TEST_F(GrpcTest, StartThroughSymlinkLeavesTargetModeAlone) {
  auto target = dir_ / "target";
  std::filesystem::create_directories(target);
  std::filesystem::permissions(target, std::filesystem::perms::all);
  std::filesystem::create_directory_symlink(target, dir_ / "link");
  EXPECT_EQ(ModeAfterStart(dir_ / "link", target), std::filesystem::perms::all);
}

TEST_F(GrpcTest, StartCreatesMissingDataDirWithMode0700) {
  auto dir = dir_ / "parent" / "leaf";
  EXPECT_EQ(ModeAfterStart(dir, dir), std::filesystem::perms::owner_all);
}
