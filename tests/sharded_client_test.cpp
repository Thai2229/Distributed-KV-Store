#include "kvstore/sharded_client.h"

#include <grpcpp/grpcpp.h>
#include <gtest/gtest.h>

#include <atomic>
#include <chrono>
#include <map>
#include <memory>
#include <mutex>
#include <set>
#include <stdexcept>
#include <string>
#include <vector>

#include "kv.grpc.pb.h"
#include "net_util.h"

using namespace std::chrono_literals;
namespace v1 = kvstore::v1;
using kvstore::ShardedClient;
using kvstore::ShardMap;

namespace {

// Raw value of the planned proto Code WRONG_SHARD (step 2); the enum does not exist on main yet.
constexpr int kWrongShard = 5;

// In-memory fake of one shard's server. Records every key it receives per operation.
class FakeKv : public v1::KvService::Service {
 public:
  std::atomic<int> puts{0};
  std::atomic<int> gets{0};
  std::atomic<int> deletes{0};
  std::atomic<bool> wrong_shard{false};

  std::set<std::string> Received() {
    std::lock_guard lock(mutex_);
    return received_;
  }

  grpc::Status Put(grpc::ServerContext*, const v1::PutRequest* req,
                   v1::PutResponse* resp) override {
    ++puts;
    if (Reject(req->key(), resp)) {
      return grpc::Status::OK;
    }
    std::lock_guard lock(mutex_);
    store_[req->key()] = req->value();
    received_.insert(req->key());
    return grpc::Status::OK;
  }
  grpc::Status Get(grpc::ServerContext*, const v1::GetRequest* req,
                   v1::GetResponse* resp) override {
    ++gets;
    if (Reject(req->key(), resp)) {
      return grpc::Status::OK;
    }
    std::lock_guard lock(mutex_);
    received_.insert(req->key());
    auto it = store_.find(req->key());
    resp->set_found(it != store_.end());
    if (it != store_.end()) {
      resp->set_value(it->second);
    }
    return grpc::Status::OK;
  }
  grpc::Status Delete(grpc::ServerContext*, const v1::DeleteRequest* req,
                      v1::DeleteResponse* resp) override {
    ++deletes;
    if (Reject(req->key(), resp)) {
      return grpc::Status::OK;
    }
    std::lock_guard lock(mutex_);
    received_.insert(req->key());
    resp->set_existed(store_.erase(req->key()) > 0);
    return grpc::Status::OK;
  }
  grpc::Status Status(grpc::ServerContext*, const v1::StatusRequest*,
                      v1::StatusResponse* resp) override {
    resp->set_code(v1::OK);
    resp->set_node_id(node_id);
    resp->set_role("leader");
    return grpc::Status::OK;
  }
  int node_id = 1;

 private:
  template <class Resp>
  bool Reject(const std::string& key, Resp* resp) {
    if (key.empty()) {
      resp->set_code(v1::INVALID_ARGUMENT);
      return true;
    }
    if (wrong_shard) {
      // Set the raw enum number through reflection: v1::Code has no WRONG_SHARD on main yet.
      const auto* field = resp->GetDescriptor()->FindFieldByName("code");
      resp->GetReflection()->SetEnumValue(resp, field, kWrongShard);
      return true;
    }
    return false;
  }
  std::mutex mutex_;
  std::map<std::string, std::string> store_;
  std::set<std::string> received_;
};

struct FakeNode {
  FakeKv service;
  std::string addr;
  std::unique_ptr<grpc::Server> server;
};

// One FakeNode per shard, plus optional dead endpoints (nothing listens) for chosen shards.
class ShardedClientTest : public ::testing::Test {
 protected:
  void Build(int shards, const std::set<int>& dead_shards = {}) {
    auto ports = FreePorts(shards * 2);
    for (int s = 0; s < shards; ++s) {
      auto node = std::make_unique<FakeNode>();
      node->addr = "127.0.0.1:" + std::to_string(ports.at(static_cast<std::size_t>(s)));
      node->service.node_id = s + 1;
      std::string endpoints = node->addr;
      if (dead_shards.contains(s)) {
        endpoints = "127.0.0.1:" +
                    std::to_string(
                        ports.at(static_cast<std::size_t>(shards) + static_cast<std::size_t>(s))) +
                    ",127.0.0.1:" + std::to_string(ports.at(static_cast<std::size_t>(s)));
      } else {
        grpc::ServerBuilder builder;
        builder.AddListeningPort(node->addr, grpc::InsecureServerCredentials())
            .RegisterService(&node->service);
        node->server = builder.BuildAndStart();
        ASSERT_TRUE(node->server != nullptr);
      }
      if (s > 0) {
        spec_ += ";";
      }
      spec_ += std::to_string(s) + "=" + endpoints;
      nodes_.push_back(std::move(node));
    }
    auto map = ShardMap::Parse(spec_);
    if (!map.has_value()) {
      FAIL() << spec_;
    }
    map_ = std::make_unique<ShardMap>(std::move(map).value());
  }
  void TearDown() override {
    for (auto& node : nodes_) {
      if (node->server != nullptr) {
        node->server->Shutdown();
      }
    }
  }
  static std::string Key(int i) { return "key-" + std::to_string(i); }

  std::string spec_;
  std::unique_ptr<ShardMap> map_;
  std::vector<std::unique_ptr<FakeNode>> nodes_;
};

class ShardedRoutingTest : public ShardedClientTest, public ::testing::WithParamInterface<int> {};

TEST_P(ShardedRoutingTest, EachKeyReachesExactlyItsShardsServer) {
  int shards = GetParam();
  Build(shards);
  ShardedClient client(*map_, 1000ms, 3000ms);
  std::vector<std::set<std::string>> expected(static_cast<std::size_t>(shards));
  for (int i = 0; i < 200; ++i) {
    expected.at(map_->ShardOf(Key(i))).insert(Key(i));
    auto put = client.Put(Key(i), "v" + std::to_string(i));
    ASSERT_TRUE(put.ok) << Key(i) << ": " << put.error;
  }
  int total_puts = 0;
  for (std::size_t s = 0; s < nodes_.size(); ++s) {
    EXPECT_EQ(nodes_.at(s)->service.Received(), expected.at(s)) << "shard " << s;
    EXPECT_EQ(nodes_.at(s)->service.puts.load(), static_cast<int>(expected.at(s).size()));
    total_puts += nodes_.at(s)->service.puts.load();
  }
  EXPECT_EQ(total_puts, 200);
  for (int i = 0; i < 200; ++i) {
    auto get = client.Get(Key(i));
    ASSERT_TRUE(get.ok) << get.error;
    EXPECT_TRUE(get.found);
    EXPECT_EQ(get.value, "v" + std::to_string(i));
  }
  for (std::size_t s = 0; s < nodes_.size(); ++s) {
    EXPECT_EQ(nodes_.at(s)->service.gets.load(), static_cast<int>(expected.at(s).size()));
  }
  for (int i = 0; i < 200; ++i) {
    auto del = client.Delete(Key(i));
    ASSERT_TRUE(del.ok) << del.error;
    EXPECT_TRUE(del.existed);
  }
  for (std::size_t s = 0; s < nodes_.size(); ++s) {
    EXPECT_EQ(nodes_.at(s)->service.deletes.load(), static_cast<int>(expected.at(s).size()));
  }
}

TEST_P(ShardedRoutingTest, KeysSpreadOverAllShards) {
  int shards = GetParam();
  Build(shards);
  ShardedClient client(*map_, 1000ms, 3000ms);
  for (int i = 0; i < 200; ++i) {
    ASSERT_TRUE(client.Put(Key(i), "v").ok);
  }
  for (std::size_t s = 0; s < nodes_.size(); ++s) {
    EXPECT_GE(nodes_.at(s)->service.puts.load(), 200 / (shards * 4)) << "shard " << s;
  }
}

INSTANTIATE_TEST_SUITE_P(ShardCounts, ShardedRoutingTest, ::testing::Values(2, 3));

TEST_F(ShardedClientTest, WrongShardFailsFastWithoutRetry) {
  Build(2);
  for (auto& node : nodes_) {
    node->service.wrong_shard = true;
  }
  ShardedClient client(*map_, 500ms, 5000ms);
  std::string key = Key(1);
  auto& owner = nodes_.at(map_->ShardOf(key))->service;
  for (int op = 0; op < 3; ++op) {
    auto start = std::chrono::steady_clock::now();
    kvstore::KvClient::Result result;
    if (op == 0) {
      result = client.Put(key, "v");
    } else if (op == 1) {
      result = client.Get(key);
    } else {
      result = client.Delete(key);
    }
    auto elapsed = std::chrono::steady_clock::now() - start;
    EXPECT_FALSE(result.ok) << "op " << op;
    EXPECT_NE(result.error.find("wrong shard"), std::string::npos) << result.error;
    EXPECT_NE(result.error.find("shard map"), std::string::npos) << result.error;
    EXPECT_LT(elapsed, 1s) << "op " << op;
  }
  EXPECT_EQ(owner.puts.load(), 1);
  EXPECT_EQ(owner.gets.load(), 1);
  EXPECT_EQ(owner.deletes.load(), 1);
  for (auto& node : nodes_) {
    if (&node->service != &owner) {
      EXPECT_EQ(
          node->service.puts.load() + node->service.gets.load() + node->service.deletes.load(), 0)
          << "a wrong-shard answer must not redirect to another shard";
    }
  }
}

TEST_F(ShardedClientTest, DownShardFailsOnlyItsKeys) {
  Build(2, {1});  // shard 1: every endpoint unreachable
  ShardedClient client(*map_, 200ms, 800ms);
  int shard0_ok = 0;
  int shard1_failed = 0;
  for (int i = 0; i < 40; ++i) {
    auto start = std::chrono::steady_clock::now();
    auto put = client.Put(Key(i), "v");
    auto elapsed = std::chrono::steady_clock::now() - start;
    if (map_->ShardOf(Key(i)) == 0) {
      EXPECT_TRUE(put.ok) << put.error;
      auto get = client.Get(Key(i));
      EXPECT_TRUE(get.ok && get.found) << get.error;
      if (put.ok) {
        ++shard0_ok;
      }
    } else {
      EXPECT_FALSE(put.ok) << Key(i);
      EXPECT_FALSE(put.error.empty());
      EXPECT_LT(elapsed, 3s);
      if (!put.ok) {
        ++shard1_failed;
      }
    }
  }
  EXPECT_GT(shard0_ok, 0);
  EXPECT_GT(shard1_failed, 0);
}

TEST_F(ShardedClientTest, StatusHasOneEntryPerShardWithOneResultPerEndpoint) {
  Build(3, {2});
  ShardedClient client(*map_, 300ms, 1000ms);
  auto status = client.Status();
  ASSERT_EQ(status.size(), 3U);
  for (std::size_t s = 0; s < status.size(); ++s) {
    EXPECT_EQ(status.at(s).size(), map_->Endpoints(static_cast<uint32_t>(s)).size()) << s;
  }
  ASSERT_EQ(status.at(0).size(), 1U);
  EXPECT_TRUE(status.at(0).at(0).ok) << status.at(0).at(0).error;
  EXPECT_EQ(status.at(0).at(0).node_id, 1);
  ASSERT_EQ(status.at(1).size(), 1U);
  EXPECT_TRUE(status.at(1).at(0).ok) << status.at(1).at(0).error;
  EXPECT_EQ(status.at(1).at(0).node_id, 2);
  // Shard 2 is down: one failed result per endpoint, each with an error.
  ASSERT_EQ(status.at(2).size(), 2U);
  for (const auto& info : status.at(2)) {
    EXPECT_FALSE(info.ok);
    EXPECT_FALSE(info.error.empty());
  }
}

TEST_F(ShardedClientTest, EmptyKeyIsInvalidArgumentWithoutRetry) {
  Build(2);
  ShardedClient client(*map_, 500ms, 5000ms);
  auto start = std::chrono::steady_clock::now();
  auto put = client.Put("", "v");
  auto elapsed = std::chrono::steady_clock::now() - start;
  EXPECT_FALSE(put.ok);
  EXPECT_NE(put.error.find("invalid argument"), std::string::npos) << put.error;
  EXPECT_LT(elapsed, 1s);
  int calls = 0;
  for (auto& node : nodes_) {
    calls += node->service.puts.load();
  }
  EXPECT_EQ(calls, 1);
}

TEST(ShardedClientCtorTest, MapWithoutEndpointsThrows) {
  auto make = [] { return ShardedClient(ShardMap::Single()); };
  EXPECT_THROW(make(), std::invalid_argument);
}

}  // namespace
