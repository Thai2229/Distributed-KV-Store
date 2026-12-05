#include "kvstore/kv_client.h"

#include <grpcpp/grpcpp.h>
#include <gtest/gtest.h>
#include <unistd.h>

#include <atomic>
#include <chrono>
#include <filesystem>
#include <string>
#include <thread>
#include <vector>

#include "cluster_fixture.h"
#include "kv.grpc.pb.h"
#include "kvstore/kv_server.h"

using namespace std::chrono_literals;
using kvstore::KvClient;

namespace {

class KvClientTest : public ::testing::Test {
 protected:
  void SetUp() override {
    static std::atomic<int> counter{0};
    dir_ = std::filesystem::temp_directory_path() /
           ("kvstore_client_" + std::to_string(getpid()) + "_" + std::to_string(counter++));
    std::filesystem::create_directories(dir_);
    cluster_ = std::make_unique<Cluster>(3, dir_);
    cluster_->StartAll();
    ASSERT_GE(cluster_->WaitLeader(), 0);
  }
  void TearDown() override {
    cluster_.reset();
    std::filesystem::remove_all(dir_);
  }
  std::vector<std::string> All() const {
    return {cluster_->Address(0), cluster_->Address(1), cluster_->Address(2)};
  }
  std::filesystem::path dir_;
  std::unique_ptr<Cluster> cluster_;
};

TEST_F(KvClientTest, PutGetDeleteRoundTrip) {
  KvClient client(All());
  auto put = client.Put("k", "v");
  ASSERT_TRUE(put.ok) << put.error;
  EXPECT_TRUE(put.error.empty());
  EXPECT_FALSE(put.retried);
  auto get = client.Get("k");
  ASSERT_TRUE(get.ok) << get.error;
  EXPECT_TRUE(get.found);
  EXPECT_EQ(get.value, "v");
  auto del = client.Delete("k");
  ASSERT_TRUE(del.ok) << del.error;
  EXPECT_TRUE(del.existed);
  EXPECT_FALSE(client.Get("k").found);
}

TEST_F(KvClientTest, GetMissingKeyIsOkNotFound) {
  KvClient client(All());
  auto get = client.Get("missing");
  EXPECT_TRUE(get.ok) << get.error;
  EXPECT_FALSE(get.found);
}

TEST_F(KvClientTest, DeleteReportsExistedThenNot) {
  KvClient client(All());
  ASSERT_TRUE(client.Put("d", "v").ok);
  auto first = client.Delete("d");
  auto second = client.Delete("d");
  ASSERT_TRUE(first.ok) << first.error;
  ASSERT_TRUE(second.ok) << second.error;
  EXPECT_TRUE(first.existed);
  EXPECT_FALSE(second.existed);
}

TEST_F(KvClientTest, FollowerFirstFollowsRedirect) {
  int leader = cluster_->WaitLeader();
  ASSERT_GE(leader, 0);
  KvClient client({cluster_->Address((leader + 1) % 3)});  // only a follower is known
  auto put = client.Put("k", "v");
  ASSERT_TRUE(put.ok) << put.error;
  auto get = client.Get("k");
  ASSERT_TRUE(get.ok) << get.error;
  EXPECT_EQ(get.value, "v");
}

TEST_F(KvClientTest, DeadEndpointFirstStillWorks) {
  std::string dead = Addr(FreePorts(1).at(0));
  KvClient client({dead, cluster_->Address(0), cluster_->Address(1), cluster_->Address(2)}, 500ms);
  auto put = client.Put("k", "v");
  ASSERT_TRUE(put.ok) << put.error;
  EXPECT_FALSE(put.retried);  // connection refused: the request never reached a server
  EXPECT_EQ(client.Get("k").value, "v");
}

TEST_F(KvClientTest, HungEndpointFirstMarksRetried) {
  int port = 0;
  int hung = ListenLocal(port);  // accepts TCP, never replies
  KvClient client({Addr(port), cluster_->Address(0), cluster_->Address(1), cluster_->Address(2)},
                  300ms);
  auto put = client.Put("k", "v");
  close(hung);
  ASSERT_TRUE(put.ok) << put.error;
  EXPECT_TRUE(put.retried);
}

TEST_F(KvClientTest, SurvivesLeaderFailover) {
  KvClient client(All(), 500ms, 15s);
  ASSERT_TRUE(client.Put("before", "1").ok);
  int leader = cluster_->WaitLeader();
  ASSERT_GE(leader, 0);
  cluster_->Stop(leader);
  auto put = client.Put("after", "2");
  ASSERT_TRUE(put.ok) << put.error;
  auto get = client.Get("before");
  ASSERT_TRUE(get.ok) << get.error;
  EXPECT_EQ(get.value, "1");
}

TEST_F(KvClientTest, NoReachableEndpointFailsWithinDeadline) {
  auto ports = FreePorts(2);
  KvClient client({Addr(ports.at(0)), Addr(ports.at(1))}, 200ms, 1000ms);
  auto start = std::chrono::steady_clock::now();
  auto put = client.Put("k", "v");
  auto elapsed = std::chrono::steady_clock::now() - start;
  EXPECT_FALSE(put.ok);
  EXPECT_FALSE(put.error.empty());
  EXPECT_LT(elapsed, 2s);
}

TEST_F(KvClientTest, OversizedValueFailsFastWithoutRetry) {
  KvClient client(All(), 1000ms, 10s);
  auto start = std::chrono::steady_clock::now();
  auto put = client.Put("k", std::string(kvstore::kMaxValueBytes + 1, 'x'));
  auto elapsed = std::chrono::steady_clock::now() - start;
  EXPECT_FALSE(put.ok);
  EXPECT_FALSE(put.error.empty());
  EXPECT_LT(elapsed, 1s);
}

TEST_F(KvClientTest, StatusReportsNode) {
  KvClient client(All());
  int leader = cluster_->WaitLeader();
  ASSERT_GE(leader, 0);
  auto status = client.Status(cluster_->Address(leader));
  ASSERT_TRUE(status.ok) << status.error;
  EXPECT_EQ(status.node_id, leader + 1);
  EXPECT_EQ(status.role, "leader");
  EXPECT_EQ(status.leader_id, leader + 1);
  EXPECT_GT(status.term, 0U);
}

TEST_F(KvClientTest, StatusOfDeadEndpointIsNotOk) {
  KvClient client(All(), 300ms);
  auto status = client.Status(Addr(FreePorts(1).at(0)));
  EXPECT_FALSE(status.ok);
  EXPECT_FALSE(status.error.empty());
}

TEST_F(KvClientTest, SharedClientAcrossThreads) {
  KvClient client(All(), 1000ms, 20s);
  constexpr int kThreads = 8;
  constexpr int kPuts = 25;
  std::atomic<int> failures{0};
  std::vector<std::thread> threads;
  threads.reserve(kThreads);
  for (int t = 0; t < kThreads; ++t) {
    threads.emplace_back([&, t] {
      for (int i = 0; i < kPuts; ++i) {
        auto key = "t" + std::to_string(t) + "_" + std::to_string(i);
        if (!client.Put(key, "v" + key).ok) {
          ++failures;
        }
      }
    });
  }
  for (auto& th : threads) {
    th.join();
  }
  EXPECT_EQ(failures.load(), 0);
  for (int t = 0; t < kThreads; ++t) {
    for (int i = 0; i < kPuts; ++i) {
      auto key = "t" + std::to_string(t) + "_" + std::to_string(i);
      auto get = client.Get(key);
      EXPECT_TRUE(get.ok && get.found && get.value == "v" + key) << key << ": " << get.error;
    }
  }
}

// Every Get answers NOT_LEADER pointing at the other node.
class RedirectService : public kvstore::v1::KvService::Service {
 public:
  explicit RedirectService(std::atomic<int>& calls) : calls_(calls) {}
  std::string other;

  grpc::Status Get(grpc::ServerContext*, const kvstore::v1::GetRequest*,
                   kvstore::v1::GetResponse* resp) override {
    ++calls_;
    resp->set_code(kvstore::v1::NOT_LEADER);
    resp->set_leader_address(other);
    return grpc::Status::OK;
  }

 private:
  std::atomic<int>& calls_;
};

TEST(KvClientRedirectTest, MutualRedirectsBackOffInsteadOfHotLooping) {
  auto ports = FreePorts(2);
  std::string a = Addr(ports.at(0));
  std::string b = Addr(ports.at(1));
  std::atomic<int> calls{0};
  RedirectService svc_a(calls);
  RedirectService svc_b(calls);
  svc_a.other = b;
  svc_b.other = a;
  grpc::ServerBuilder builder_a;
  builder_a.AddListeningPort(a, grpc::InsecureServerCredentials()).RegisterService(&svc_a);
  grpc::ServerBuilder builder_b;
  builder_b.AddListeningPort(b, grpc::InsecureServerCredentials()).RegisterService(&svc_b);
  auto server_a = builder_a.BuildAndStart();
  auto server_b = builder_b.BuildAndStart();
  ASSERT_TRUE(server_a && server_b);

  KvClient client({a, b}, 500ms, 1000ms);
  auto start = std::chrono::steady_clock::now();
  auto get = client.Get("k");
  auto elapsed = std::chrono::steady_clock::now() - start;
  EXPECT_FALSE(get.ok);
  EXPECT_LT(elapsed, 1500ms);
  EXPECT_LT(calls.load(), 100);
  server_a->Shutdown();
  server_b->Shutdown();
}

}  // namespace
