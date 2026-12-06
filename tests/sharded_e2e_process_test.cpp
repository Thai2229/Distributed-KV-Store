#include <gtest/gtest.h>

#include <array>
#include <chrono>
#include <cstdint>
#include <memory>
#include <string>
#include <vector>

#include "ctl_util.h"
#include "kvstore/shard_map.h"
#include "net_util.h"
#include "shard_procs.h"

using namespace std::chrono_literals;

namespace {

// 2 shards x 3 real kvserver processes, driven only through kvctl.
class ShardedE2eTest : public ::testing::Test {
 protected:
  void SetUp() override {
    procs_ = std::make_unique<ShardProcesses>(2, 3);
    procs_->Start();
    std::string why;
    ASSERT_TRUE(procs_->WaitReady(why)) << "sharded cluster not ready: " << why;
    map_ = std::make_unique<kvstore::ShardMap>(procs_->Map());
  }
  CtlResult Sharded(std::vector<std::string> args, const char* timeout_ms = "1000") {
    args.insert(args.begin(), {"--shards", procs_->Spec(), "--timeout-ms", timeout_ms});
    return RunCtl(args);
  }
  CtlResult Direct(int shard, std::vector<std::string> args) {
    args.insert(args.begin(), {"--endpoints", ShardProcesses::Join(procs_->Addrs(shard)),
                               "--timeout-ms", "1000"});
    return RunCtl(args);
  }
  static std::string Key(int i) { return "e2e-" + std::to_string(i); }
  static std::string Value(int i) { return "value-" + std::to_string(i); }

  std::unique_ptr<ShardProcesses> procs_;
  std::unique_ptr<kvstore::ShardMap> map_;
};

TEST_F(ShardedE2eTest, HundredKeysSpreadAndEachShardHoldsOnlyItsOwn) {
  for (int i = 0; i < 100; ++i) {
    auto put = Sharded({"put", Key(i), Value(i)});
    ASSERT_EQ(put.exit_code, 0) << Key(i) << ": " << put.err;
  }
  std::array<int, 2> per_shard{};
  for (int i = 0; i < 100; ++i) {
    auto get = Sharded({"get", Key(i)});
    ASSERT_EQ(get.exit_code, 0) << Key(i) << ": " << get.err;
    EXPECT_EQ(get.out, Value(i) + "\n");
    ++per_shard.at(map_->ShardOf(Key(i)));
  }
  EXPECT_GT(per_shard.at(0), 20);
  EXPECT_GT(per_shard.at(1), 20);
  // Direct single-shard clients: the owner serves the key, the other shard refuses it with
  // WRONG_SHARD (client exit code 1, not "not found" 3).
  for (int i = 0; i < 100; i += 5) {
    int owner = static_cast<int>(map_->ShardOf(Key(i)));
    auto own = Direct(owner, {"get", Key(i)});
    EXPECT_EQ(own.exit_code, 0) << Key(i) << ": " << own.err;
    EXPECT_EQ(own.out, Value(i) + "\n");
    auto other = Direct(1 - owner, {"get", Key(i)});
    EXPECT_EQ(other.exit_code, 1) << Key(i) << " must be refused by the non-owning shard";
    EXPECT_NE(other.err.find("wrong shard"), std::string::npos) << Key(i) << ": " << other.err;
  }
}

TEST_F(ShardedE2eTest, OtherShardKeepsWritingWhileShardZeroReelects) {
  for (int i = 0; i < 100; ++i) {
    ASSERT_EQ(Sharded({"put", Key(i), Value(i)}).exit_code, 0) << Key(i);
  }
  int leader = -1;
  ASSERT_TRUE(WaitFor([&] {
    leader = procs_->LeaderNode(0);
    return leader >= 0;
  })) << "shard 0 has no leader";
  procs_->KillNode(0, leader);

  // Immediately afterwards shard 1 (untouched) must accept every write.
  for (int i = 0; i < 10; ++i) {
    std::string key = ShardProcesses::KeyForShard(*map_, 1, "during", i);
    auto put = Sharded({"put", key, "during-" + std::to_string(i)});
    EXPECT_EQ(put.exit_code, 0) << key << ": " << put.err;
  }
  // Shard 0 recovers on its two remaining nodes.
  std::string key0 = ShardProcesses::KeyForShard(*map_, 0, "after", 0);
  EXPECT_TRUE(WaitFor([&] { return Sharded({"put", key0, "back"}, "500").exit_code == 0; }, 30s))
      << "shard 0 never re-elected a leader";

  for (int i = 0; i < 100; ++i) {
    auto get = Sharded({"get", Key(i)});
    ASSERT_EQ(get.exit_code, 0) << Key(i) << ": " << get.err;
    EXPECT_EQ(get.out, Value(i) + "\n");
  }
  for (int i = 0; i < 10; ++i) {
    std::string key = ShardProcesses::KeyForShard(*map_, 1, "during", i);
    EXPECT_EQ(Sharded({"get", key}).out, "during-" + std::to_string(i) + "\n") << key;
  }
}

}  // namespace
