#include "kvstore/bench.h"

#include <gtest/gtest.h>
#include <unistd.h>

#include <atomic>
#include <filesystem>
#include <memory>
#include <stdexcept>
#include <string>
#include <vector>

#include "cluster_fixture.h"
#include "kvstore/kv_client.h"

using kvstore::BenchConfig;
using kvstore::KvClient;
using kvstore::Percentile;
using kvstore::RunBench;

namespace {

std::vector<double> OneToHundred() {
  std::vector<double> v;
  for (int i = 1; i <= 100; ++i) {
    v.push_back(i);
  }
  return v;
}

TEST(PercentileTest, NearestRankOnKnownSet) {
  EXPECT_DOUBLE_EQ(Percentile(OneToHundred(), 50), 50);
  EXPECT_DOUBLE_EQ(Percentile(OneToHundred(), 99), 99);
  EXPECT_DOUBLE_EQ(Percentile(OneToHundred(), 100), 100);
}

TEST(PercentileTest, SingleSample) { EXPECT_DOUBLE_EQ(Percentile({7.5}, 99), 7.5); }

TEST(PercentileTest, EmptyIsZero) { EXPECT_DOUBLE_EQ(Percentile({}, 50), 0); }

TEST(PercentileTest, UnsortedInput) {
  EXPECT_DOUBLE_EQ(Percentile({9, 1, 5, 3, 7}, 50), 5);
  EXPECT_DOUBLE_EQ(Percentile({9, 1, 5, 3, 7}, 100), 9);
}

class BenchTest : public ::testing::Test {
 protected:
  void SetUp() override {
    static std::atomic<int> counter{0};
    dir_ = std::filesystem::temp_directory_path() /
           ("kvstore_bench_" + std::to_string(getpid()) + "_" + std::to_string(counter++));
    std::filesystem::create_directories(dir_);
    cluster_ = std::make_unique<Cluster>(1, dir_);
    cluster_->StartAll();
    ASSERT_GE(cluster_->WaitLeader(), 0);
    client_ = std::make_unique<KvClient>(std::vector<std::string>{cluster_->Address(0)});
  }
  void TearDown() override {
    client_.reset();
    cluster_.reset();
    std::filesystem::remove_all(dir_);
  }
  std::filesystem::path dir_;
  std::unique_ptr<Cluster> cluster_;
  std::unique_ptr<KvClient> client_;
};

TEST_F(BenchTest, ReportsConsistentStats) {
  BenchConfig config;
  config.threads = 2;
  config.ops = 200;
  config.value_size = 32;
  config.key_space = 20;
  auto result = RunBench(*client_, config);
  EXPECT_EQ(result.ops, 200U);
  EXPECT_EQ(result.errors, 0U);
  EXPECT_GT(result.seconds, 0);
  EXPECT_GT(result.ops_per_sec, 0);
  EXPECT_GT(result.p50_us, 0);
  EXPECT_LE(result.p50_us, result.p99_us);
}

TEST_F(BenchTest, ReadRatioZeroOnlyWrites) {
  BenchConfig config;
  config.threads = 2;
  config.ops = 100;
  config.read_ratio = 0.0;
  config.key_space = 5;
  auto result = RunBench(*client_, config);
  EXPECT_EQ(result.ops, 100U);
  EXPECT_EQ(result.errors, 0U);
  bool any_written = false;
  for (int i = 0; i < 5; ++i) {
    auto get = client_->Get("key" + std::to_string(i));
    any_written = any_written || (get.ok && get.found);
  }
  EXPECT_TRUE(any_written) << "write-only bench left no readable key (keys are key0..key4)";
}

TEST_F(BenchTest, ReadRatioOneOnlyReads) {
  BenchConfig config;
  config.threads = 2;
  config.ops = 100;
  config.read_ratio = 1.0;
  config.key_space = 5;
  auto result = RunBench(*client_, config);
  EXPECT_EQ(result.ops, 100U);
  EXPECT_EQ(result.errors, 0U);
  for (int i = 0; i < 5; ++i) {
    auto get = client_->Get("key" + std::to_string(i));
    EXPECT_TRUE(get.ok && !get.found) << "read-only bench wrote key" << i;
  }
}

TEST_F(BenchTest, ErrorsAreCountedNotThrown) {
  auto ports = FreePorts(1);
  KvClient dead({Addr(ports.at(0))}, std::chrono::milliseconds(100),
                std::chrono::milliseconds(200));
  BenchConfig config;
  config.threads = 2;
  config.ops = 4;
  config.read_ratio = 0.0;
  auto result = RunBench(dead, config);
  EXPECT_EQ(result.ops, 4U);
  EXPECT_EQ(result.errors, 4U);
  EXPECT_DOUBLE_EQ(result.p50_us, 0);  // percentiles cover successful ops only
  EXPECT_DOUBLE_EQ(result.p99_us, 0);
}

TEST_F(BenchTest, InvalidConfigThrows) {
  BenchConfig no_threads;
  no_threads.threads = 0;
  BenchConfig no_keys;
  no_keys.key_space = 0;
  BenchConfig no_ops;
  no_ops.ops = 0;
  for (const auto& config : {no_threads, no_keys, no_ops}) {
    EXPECT_THROW(RunBench(*client_, config), std::invalid_argument);
  }
}

}  // namespace
