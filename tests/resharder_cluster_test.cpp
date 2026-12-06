#include <gtest/gtest.h>
#include <poll.h>
#include <unistd.h>

#include <atomic>
#include <chrono>
#include <cstdint>
#include <cstdlib>
#include <filesystem>
#include <map>
#include <memory>
#include <mutex>
#include <stdexcept>
#include <string>
#include <thread>
#include <utility>
#include <vector>

#include "cluster_fixture.h"
#include "kvstore/kv_client.h"
#include "kvstore/resharder.h"
#include "kvstore/shard_map.h"
#include "kvstore/slot_table.h"
#include "net_util.h"

namespace fs = std::filesystem;
using namespace std::chrono_literals;
using kvstore::Resharder;
using Mode = Resharder::Mode;

namespace {

constexpr const char* kToken = "reshard-test-token-0123456789";

// NOLINTNEXTLINE(bugprone-easily-swappable-parameters): test helper, (slot, n)
std::vector<std::string> KeysInSlot(uint32_t slot, int n, const std::string& prefix) {
  std::vector<std::string> keys;
  for (int i = 0; static_cast<int>(keys.size()) < n; ++i) {
    std::string key = prefix + std::to_string(i);
    if (kvstore::SlotOf(key) == slot) {
      keys.push_back(key);
    }
  }
  return keys;
}

// N shards of 3 in-process replicas with the admin token, started with the even initial table.
class ReshardClusterTest : public ::testing::Test {
 protected:
  void StartShards(uint32_t count) {
    static std::atomic<int> counter{0};
    dir_ = fs::temp_directory_path() /
           ("kvstore_reshard_" + std::to_string(getpid()) + "_" + std::to_string(counter++));
    fs::create_directories(dir_);
    for (uint32_t s = 0; s < count; ++s) {
      auto cluster = std::make_unique<Cluster>(3, dir_ / std::to_string(s));
      cluster->shard_id = s;
      cluster->shard_count = count;
      cluster->admin_token = kToken;
      cluster->StartAll();
      clusters_.push_back(std::move(cluster));
    }
    kvstore::GrpcAdminClient probe(kToken, 1000ms);
    for (auto& cluster : clusters_) {
      ASSERT_GE(cluster->WaitLeader(), 0);
      for (int n = 0; n < 3; ++n) {
        ASSERT_TRUE(WaitFor([&] {
          auto map = probe.GetSlotMap(cluster->Address(n));
          return map.code() == kvstore::v1::OK && map.initialized();
        }));
      }
      clients_.push_back(std::make_unique<kvstore::KvClient>(cluster->LiveAddrs(), 1000ms, 4000ms));
    }
  }
  void TearDown() override {
    clients_.clear();
    clusters_.clear();
    std::error_code ignored;
    fs::remove_all(dir_, ignored);
  }

  kvstore::ShardMap Map() const {
    std::string spec;
    for (std::size_t s = 0; s < clusters_.size(); ++s) {
      if (s > 0) {
        spec += ";";
      }
      spec += std::to_string(s) + "=";
      for (int n = 0; n < 3; ++n) {
        if (n > 0) {
          spec += ",";
        }
        spec += clusters_[s]->Address(n);
      }
    }
    auto map = kvstore::ShardMap::Parse(spec);
    if (!map.has_value()) {
      throw std::runtime_error("bad spec " + spec);
    }
    return std::move(map).value();
  }

  kvstore::ReshardConfig Config() {
    kvstore::ReshardConfig config;
    config.backoff_min = 20ms;
    config.backoff_max = 300ms;
    config.page_bytes = 4096;
    config.progress = [this](const std::string& line) {
      std::lock_guard lock(mutex_);
      lines_.push_back(line);
    };
    return config;
  }

  Resharder::Result Run(Mode mode, const std::vector<uint32_t>& slots, uint32_t from, uint32_t to,
                        kvstore::ReshardConfig config) {
    kvstore::GrpcAdminClient admin(kToken, 2000ms);
    Resharder resharder(Map(), admin, std::move(config));
    return resharder.Run(mode, slots, from, to);
  }
  Resharder::Result Run(Mode mode, const std::vector<uint32_t>& slots, uint32_t from, uint32_t to) {
    return Run(mode, slots, from, to, Config());
  }

  void PutAll(uint32_t shard, const std::vector<std::string>& keys, const std::string& tag) {
    for (const auto& key : keys) {
      auto result = clients_[shard]->Put(key, tag + key + std::string(300, 'x'));
      ASSERT_TRUE(result.ok) << result.error;
      acked_[key] = tag + key + std::string(300, 'x');
    }
  }
  // Every acked key of `slot` reads back its value from `owner`, and `other` refuses it.
  // NOLINTNEXTLINE(bugprone-easily-swappable-parameters): test helper, (slot, owner, other)
  void ExpectOwner(uint32_t slot, uint32_t owner, uint32_t other) {
    for (const auto& [key, value] : acked_) {
      if (kvstore::SlotOf(key) != slot) {
        continue;
      }
      auto got = clients_[owner]->Get(key);
      ASSERT_TRUE(got.ok) << got.error;
      EXPECT_TRUE(got.found) << key;
      EXPECT_EQ(got.value, value) << key;
      auto refused = clients_[other]->Get(key);
      EXPECT_FALSE(refused.ok);
    }
  }

  fs::path dir_;
  std::vector<std::unique_ptr<Cluster>> clusters_;
  std::vector<std::unique_ptr<kvstore::KvClient>> clients_;
  std::map<std::string, std::string> acked_;
  std::mutex mutex_;
  std::vector<std::string> lines_;
};

TEST_F(ReshardClusterTest, WritesAcknowledgedWhileASlotMovesAreNeverLost) {
  StartShards(2);
  constexpr uint32_t kSlot = 5;
  auto keys = KeysInSlot(kSlot, 400, "w");
  PutAll(0, std::vector<std::string>(keys.begin(), keys.begin() + 60), "seed-");

  std::atomic<bool> stop{false};
  std::map<std::string, std::string> writer_acked;
  std::atomic<bool> moving{false};
  std::atomic<int> acked_during_move{0};
  int migrating_or_moved = 0;
  std::thread writer([&] {
    uint32_t shard = 0;
    for (std::size_t i = 60; i < keys.size() && !stop.load(); ++i) {
      std::string value = "live-" + keys[i];
      for (int attempt = 0; attempt < 200 && !stop.load(); ++attempt) {
        auto result = clients_[shard]->Put(keys[i], value);
        if (result.ok) {
          writer_acked[keys[i]] = value;
          if (moving.load()) {
            ++acked_during_move;
          }
          break;
        }
        ++migrating_or_moved;
        if (result.error.find("wrong shard") != std::string::npos) {
          shard = 1 - shard;
        }
        std::this_thread::sleep_for(5ms);
      }
      std::this_thread::sleep_for(3ms);
    }
  });
  std::this_thread::sleep_for(100ms);
  auto config = Config();
  config.page_bytes = 2048;
  moving = true;
  auto result = Run(Mode::kMove, {kSlot}, 0, 1, config);
  moving = false;
  std::this_thread::sleep_for(300ms);
  stop = true;
  writer.join();
  ASSERT_TRUE(result.ok) << result.error;
  EXPECT_GT(writer_acked.size(), 10U);
  EXPECT_GT(acked_during_move.load(), 0) << "no write overlapped the move";
  for (const auto& [key, value] : writer_acked) {
    acked_[key] = value;
  }
  ExpectOwner(kSlot, 1, 0);
}

TEST_F(ReshardClusterTest, ThreeShardsMoveAToBToCAndBackAfterThePurge) {
  StartShards(3);
  constexpr uint32_t kSlot = 7;  // shard 0 owns it initially
  PutAll(0, KeysInSlot(kSlot, 40, "c"), "a-");
  ASSERT_TRUE(Run(Mode::kMove, {kSlot}, 0, 1).ok);
  ExpectOwner(kSlot, 1, 0);
  PutAll(1, KeysInSlot(kSlot, 10, "d"), "b-");
  auto second = Run(Mode::kMove, {kSlot}, 1, 2);
  ASSERT_TRUE(second.ok) << second.error;
  ExpectOwner(kSlot, 2, 1);
  auto third = Run(Mode::kMove, {kSlot}, 2, 0);
  ASSERT_TRUE(third.ok) << third.error;
  ExpectOwner(kSlot, 0, 2);
  // shard 1 still holds an old record of the slot and can take it again
  auto fourth = Run(Mode::kMove, {kSlot}, 0, 1);
  ASSERT_TRUE(fourth.ok) << fourth.error;
  ExpectOwner(kSlot, 1, 0);
}

TEST_F(ReshardClusterTest, ARangeOfSlotsMovesAndOtherSlotsKeepWorking) {
  StartShards(2);
  PutAll(0, KeysInSlot(10, 5, "r"), "x-");
  PutAll(0, KeysInSlot(11, 5, "r"), "x-");
  PutAll(0, KeysInSlot(12, 5, "r"), "x-");
  auto result = Run(Mode::kMove, {10, 11}, 0, 1);
  ASSERT_TRUE(result.ok) << result.error;
  ExpectOwner(10, 1, 0);
  ExpectOwner(11, 1, 0);
  ExpectOwner(12, 0, 1);
}

TEST_F(ReshardClusterTest, KillingTheTargetsLeaderDuringTheCopyIsRiddenOut) {
  StartShards(2);
  constexpr uint32_t kSlot = 5;
  PutAll(0, KeysInSlot(kSlot, 150, "t"), "t-");
  auto config = Config();
  config.page_bytes = 4096;
  config.max_attempts = 40;
  int pages = 0;
  config.after_step = [&](const std::string& step, uint32_t) {
    if (step == "copy-page" && ++pages == 3) {
      int leader = clusters_[1]->Leader();
      ASSERT_GE(leader, 0);
      clusters_[1]->Stop(leader);
    }
  };
  auto result = Run(Mode::kMove, {kSlot}, 0, 1, config);
  ASSERT_TRUE(result.ok) << result.error;
  ExpectOwner(kSlot, 1, 0);
}

TEST_F(ReshardClusterTest, KillingTheSourcesLeaderBeforeTheHandoffIsRiddenOut) {
  StartShards(2);
  constexpr uint32_t kSlot = 5;
  PutAll(0, KeysInSlot(kSlot, 50, "s"), "s-");
  auto config = Config();
  config.max_attempts = 40;
  config.after_step = [&](const std::string& step, uint32_t) {
    if (step == "verify") {
      int leader = clusters_[0]->Leader();
      ASSERT_GE(leader, 0);
      clusters_[0]->Stop(leader);
    }
  };
  auto result = Run(Mode::kMove, {kSlot}, 0, 1, config);
  ASSERT_TRUE(result.ok) << result.error;
  ExpectOwner(kSlot, 1, 0);
}

TEST_F(ReshardClusterTest, ACrashedCoordinatorIsResumedAfterEveryStep) {
  StartShards(2);
  std::vector<std::string> steps = {"import-begin", "export-begin", "copy",
                                    "verify",       "handoff",      "import-commit"};
  uint32_t slot = 20;
  for (const auto& step : steps) {
    SCOPED_TRACE(step);
    PutAll(0, KeysInSlot(slot, 8, "z" + std::to_string(slot) + "-"), "c-");
    auto config = Config();
    struct Crash {};
    config.after_step = [&](const std::string& s, uint32_t) {
      if (s == step) {
        throw Crash{};
      }
    };
    EXPECT_THROW(Run(Mode::kMove, {slot}, 0, 1, config), Crash);
    auto resumed = Run(Mode::kResume, {slot}, 0, 1);
    ASSERT_TRUE(resumed.ok) << resumed.error;
    ExpectOwner(slot, 1, 0);
    ++slot;
  }
}

TEST_F(ReshardClusterTest, AdminTrafficNeverGoesThroughAnHttpProxy) {
  StartShards(2);
  int proxy_port = 0;
  int proxy_fd = ListenLocal(proxy_port);  // never accepts: a connection would sit in its backlog
  std::string proxy = "http://127.0.0.1:" + std::to_string(proxy_port);
  setenv("http_proxy", proxy.c_str(), 1);
  setenv("https_proxy", proxy.c_str(), 1);
  setenv("grpc_proxy", proxy.c_str(), 1);
  setenv("no_proxy", "", 1);
  auto result = Run(Mode::kMove, {5}, 0, 1);
  for (const char* name : {"http_proxy", "https_proxy", "grpc_proxy", "no_proxy"}) {
    unsetenv(name);
  }
  pollfd pending{proxy_fd, POLLIN, 0};
  int connections = poll(&pending, 1, 0);
  close(proxy_fd);
  EXPECT_EQ(connections, 0) << "a connection reached the proxy";
  EXPECT_TRUE(result.ok) << result.error;
}

TEST_F(ReshardClusterTest, AWrongTokenFailsCleanlyAndNeverAppearsInTheOutput) {
  StartShards(2);
  kvstore::GrpcAdminClient admin("wrong-token-value-1234567", 1000ms);
  auto config = Config();
  Resharder resharder(Map(), admin, config);
  auto result = resharder.Run(Mode::kMove, {5}, 0, 1);
  EXPECT_FALSE(result.ok);
  EXPECT_EQ(result.error.find("wrong-token-value"), std::string::npos);
  EXPECT_EQ(result.error.find(kToken), std::string::npos);
  for (const auto& line : lines_) {
    EXPECT_EQ(line.find("wrong-token-value"), std::string::npos);
  }
}

}  // namespace
