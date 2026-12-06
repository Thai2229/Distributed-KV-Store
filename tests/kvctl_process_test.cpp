#include <gtest/gtest.h>
#include <sys/wait.h>
#include <unistd.h>

#include <array>
#include <chrono>
#include <csignal>
#include <cstddef>
#include <filesystem>
#include <memory>
#include <string>
#include <vector>

#include "ctl_util.h"
#include "kvstore/shard_map.h"
#include "net_util.h"
#include "shard_procs.h"

using namespace std::chrono_literals;

namespace {

class KvctlTest : public ::testing::Test {
 protected:
  void SetUp() override {
    dir_ = std::filesystem::temp_directory_path() / ("kvstore_ctl_" + std::to_string(getpid()));
    std::filesystem::create_directories(dir_);
    addr_ = "127.0.0.1:" + std::to_string(FreePorts(1).at(0));
    pid_ = fork();
    ASSERT_GE(pid_, 0);
    if (pid_ == 0) {
      std::string data_dir = dir_.string();
      execl(KVSERVER_BINARY, KVSERVER_BINARY, "--id", "1", "--listen", addr_.c_str(), "--data-dir",
            data_dir.c_str(), "--peers", "", static_cast<char*>(nullptr));
      _exit(127);
    }
    // A put proves the node is up and leading.
    bool ready = WaitFor([&] {
      int status = 0;
      if (waitpid(pid_, &status, WNOHANG) == pid_) {
        pid_ = -1;
        return true;
      }
      return RunCtl({"--endpoints", addr_, "--timeout-ms", "300", "put", "ready", "1"}).exit_code ==
             0;
    });
    ASSERT_TRUE(ready && pid_ > 0) << "kvserver did not become ready";
  }
  void TearDown() override {
    if (pid_ > 0) {
      kill(pid_, SIGKILL);
      int status = 0;
      waitpid(pid_, &status, 0);
    }
    std::filesystem::remove_all(dir_);
  }
  CtlResult Ctl(std::vector<std::string> args) {
    args.insert(args.begin(), {"--endpoints", addr_});
    return RunCtl(args);
  }
  std::filesystem::path dir_;
  std::string addr_;
  pid_t pid_ = -1;
};

TEST_F(KvctlTest, PutThenGetPrintsValue) {
  auto put = Ctl({"put", "k", "hello"});
  EXPECT_EQ(put.exit_code, 0) << put.err;
  EXPECT_EQ(put.out, "OK\n");
  auto get = Ctl({"get", "k"});
  EXPECT_EQ(get.exit_code, 0) << get.err;
  EXPECT_EQ(get.out, "hello\n");
}

TEST_F(KvctlTest, GetMissingKeyExits3) {
  auto get = Ctl({"get", "nope"});
  EXPECT_EQ(get.exit_code, 3);
  EXPECT_NE(get.err.find("(not found)"), std::string::npos) << get.err;
  EXPECT_TRUE(get.out.empty());
}

TEST_F(KvctlTest, DeleteTwice) {
  ASSERT_EQ(Ctl({"put", "d", "v"}).exit_code, 0);
  auto first = Ctl({"delete", "d"});
  auto second = Ctl({"delete", "d"});
  EXPECT_EQ(first.exit_code, 0) << first.err;
  EXPECT_EQ(first.out, "deleted\n");
  EXPECT_EQ(second.exit_code, 0) << second.err;
  EXPECT_EQ(second.out, "not found\n");
}

TEST_F(KvctlTest, StatusPrintsEndpointAndLeader) {
  auto status = Ctl({"status"});
  EXPECT_EQ(status.exit_code, 0) << status.err;
  EXPECT_NE(status.out.find(addr_), std::string::npos) << status.out;
  EXPECT_NE(status.out.find("leader"), std::string::npos) << status.out;
  EXPECT_NE(status.out.find("shard=0/1"), std::string::npos) << status.out;
}

TEST_F(KvctlTest, BenchPrintsSixFields) {
  auto bench = Ctl({"bench", "--ops", "200", "--threads", "2"});
  EXPECT_EQ(bench.exit_code, 0) << bench.err;
  for (const char* field : {"ops=", "errors=", "seconds=", "ops_per_sec=", "p50_us=", "p99_us="}) {
    EXPECT_NE(bench.out.find(field), std::string::npos) << field << " missing in: " << bench.out;
  }
  EXPECT_NE(bench.out.find("ops=200"), std::string::npos) << bench.out;
  EXPECT_NE(bench.out.find("errors=0"), std::string::npos) << bench.out;
}

TEST_F(KvctlTest, BenchWithErrorsExits1ButPrintsResult) {
  std::string dead = "127.0.0.1:" + std::to_string(FreePorts(1).at(0));
  auto bench =
      RunCtl({"--endpoints", dead, "--timeout-ms", "200", "bench", "--ops", "4", "--threads", "2"});
  EXPECT_EQ(bench.exit_code, 1);
  EXPECT_NE(bench.out.find("errors=4"), std::string::npos) << bench.out;
  EXPECT_FALSE(bench.err.empty());
}

TEST_F(KvctlTest, HelpPrintsUsageToStdoutAndExits0) {
  auto help = RunCtl({"--help"});
  EXPECT_EQ(help.exit_code, 0);
  EXPECT_NE(help.out.find("usage"), std::string::npos) << help.out;
}

TEST_F(KvctlTest, DoubleDashEndsFlagParsing) {
  auto get = Ctl({"--", "get", "ready"});
  EXPECT_EQ(get.exit_code, 0) << get.err;
  EXPECT_EQ(get.out, "1\n");
}

TEST_F(KvctlTest, StatusMixedEndpointsReportsDeadOnStderr) {
  std::string dead = "127.0.0.1:" + std::to_string(FreePorts(1).at(0));
  auto status = RunCtl({"--endpoints", addr_ + "," + dead, "--timeout-ms", "300", "status"});
  EXPECT_EQ(status.exit_code, 0) << status.err;
  EXPECT_NE(status.out.find(addr_), std::string::npos) << status.out;
  EXPECT_EQ(status.out.find(dead), std::string::npos) << status.out;
  EXPECT_NE(status.err.find(dead), std::string::npos) << status.err;
}

TEST_F(KvctlTest, DeleteAfterHungEndpointIsDeletedOrPossiblyDeleted) {
  ASSERT_EQ(Ctl({"put", "h", "v"}).exit_code, 0);
  int port = 0;
  int hung = ListenLocal(port);
  auto del = RunCtl({"--endpoints", "127.0.0.1:" + std::to_string(port) + "," + addr_,
                     "--timeout-ms", "300", "delete", "h"});
  close(hung);
  EXPECT_EQ(del.exit_code, 0) << del.err;
  EXPECT_TRUE(del.out == "deleted\n" ||
              del.out == "not found (possibly deleted by an earlier attempt)\n")
      << del.out;
}

TEST_F(KvctlTest, UsageErrorsExit2) {
  EXPECT_EQ(Ctl({}).exit_code, 2);
  EXPECT_EQ(Ctl({"frobnicate"}).exit_code, 2);
  EXPECT_EQ(Ctl({"put", "onlykey"}).exit_code, 2);
  EXPECT_EQ(Ctl({"get"}).exit_code, 2);
  EXPECT_EQ(Ctl({"bench", "--threads", "abc"}).exit_code, 2);
  auto no_endpoints = RunCtl({"get", "k"});
  EXPECT_EQ(no_endpoints.exit_code, 2);
  EXPECT_FALSE(no_endpoints.err.empty());
}

TEST(KvctlUnreachableTest, ExitsOneWithinDeadline) {
  std::string addr = "127.0.0.1:" + std::to_string(FreePorts(1).at(0));
  auto start = std::chrono::steady_clock::now();
  auto result = RunCtl({"--endpoints", addr, "--timeout-ms", "500", "get", "k"});
  auto elapsed = std::chrono::steady_clock::now() - start;
  EXPECT_EQ(result.exit_code, 1);
  EXPECT_FALSE(result.err.empty());
  EXPECT_LT(elapsed, 15s);
}

TEST(KvctlShardsFlagTest, EndpointsAndShardsTogetherIsAUsageError) {
  auto a = RunCtl({"--endpoints", "127.0.0.1:1", "--shards", "0=127.0.0.1:2", "get", "k"});
  EXPECT_EQ(a.exit_code, 2);
  EXPECT_NE(a.err.find("both"), std::string::npos) << a.err;
  auto b = RunCtl({"--shards", "0=127.0.0.1:2", "--endpoints", "127.0.0.1:1", "get", "k"});
  EXPECT_EQ(b.exit_code, 2);
  EXPECT_NE(b.err.find("both"), std::string::npos) << b.err;
}

TEST(KvctlShardsFlagTest, InvalidShardSpecIsAUsageErrorMentioningShards) {
  for (const char* spec : {"", "garbage", "1=127.0.0.1:1", "0=127.0.0.1:1;2=127.0.0.1:2",
                           "0=", "0=127.0.0.1:1;0=127.0.0.1:2", "0=127.0.0.1:1,127.0.0.1:1"}) {
    auto result = RunCtl({"--shards", spec, "get", "k"});
    EXPECT_EQ(result.exit_code, 2) << "spec: " << spec;
    EXPECT_NE(result.err.find("invalid --shards"), std::string::npos) << spec << ": " << result.err;
  }
}

TEST(KvctlShardsFlagTest, ShardsFlagRepeatedIsAUsageError) {
  auto result = RunCtl({"--shards", "0=127.0.0.1:1", "--shards", "0=127.0.0.1:2", "get", "k"});
  EXPECT_EQ(result.exit_code, 2);
  EXPECT_NE(result.err.find("--shards"), std::string::npos) << result.err;
}

// Two real single-node shards, shared by the tests below (distinct keys, no cross-talk).
class KvctlShardsTest : public ::testing::Test {
 protected:
  static void SetUpTestSuite() {
    procs_ = std::make_unique<ShardProcesses>(2, 1);
    procs_->Start();
    ready_ = procs_->WaitReady(why_);
    map_ = std::make_unique<kvstore::ShardMap>(procs_->Map());
  }
  static void TearDownTestSuite() { procs_.reset(); }
  void SetUp() override { ASSERT_TRUE(ready_) << "sharded cluster not ready: " << why_; }
  static CtlResult Ctl(std::vector<std::string> args) {
    args.insert(args.begin(), {"--shards", procs_->Spec(), "--timeout-ms", "500"});
    return RunCtl(args);
  }
  static CtlResult Direct(int shard, std::vector<std::string> args) {
    args.insert(args.begin(), {"--endpoints", procs_->Addr(shard, 0), "--timeout-ms", "1000"});
    return RunCtl(args);
  }
  static std::string KeyOf(uint32_t shard, const std::string& prefix) {
    return ShardProcesses::KeyForShard(*map_, shard, prefix, 0);
  }
  static std::unique_ptr<ShardProcesses> procs_;
  static std::unique_ptr<kvstore::ShardMap> map_;
  static bool ready_;
  static std::string why_;
};
std::unique_ptr<ShardProcesses> KvctlShardsTest::procs_;
std::unique_ptr<kvstore::ShardMap> KvctlShardsTest::map_;
bool KvctlShardsTest::ready_ = false;
std::string KvctlShardsTest::why_;

TEST_F(KvctlShardsTest, PutGetDeleteRouteToTheOwningShard) {
  for (uint32_t shard : {0U, 1U}) {
    std::string key = KeyOf(shard, "route");
    auto put = Ctl({"put", key, "val"});
    EXPECT_EQ(put.exit_code, 0) << put.err;
    EXPECT_EQ(put.out, "OK\n");
    auto get = Ctl({"get", key});
    EXPECT_EQ(get.exit_code, 0) << get.err;
    EXPECT_EQ(get.out, "val\n");
    // Only the owner holds it: the owner serves it, the other shard refuses (WRONG_SHARD).
    EXPECT_EQ(Direct(static_cast<int>(shard), {"get", key}).out, "val\n");
    auto other = Direct(static_cast<int>(1 - shard), {"get", key});
    EXPECT_EQ(other.exit_code, 1);
    EXPECT_NE(other.err.find("wrong shard"), std::string::npos) << other.err;
    auto del = Ctl({"delete", key});
    EXPECT_EQ(del.exit_code, 0) << del.err;
    EXPECT_EQ(del.out, "deleted\n");
    EXPECT_EQ(Ctl({"get", key}).exit_code, 3);
  }
}

TEST_F(KvctlShardsTest, StatusPrintsOneBlockPerShardPrefixedWithShardN) {
  auto status = Ctl({"status"});
  EXPECT_EQ(status.exit_code, 0) << status.err;
  auto s0 = status.out.find("shard 0");
  auto a0 = status.out.find(procs_->Addr(0, 0));
  auto s1 = status.out.find("shard 1");
  auto a1 = status.out.find(procs_->Addr(1, 0));
  ASSERT_NE(s0, std::string::npos) << status.out;
  ASSERT_NE(s1, std::string::npos) << status.out;
  ASSERT_NE(a0, std::string::npos) << status.out;
  ASSERT_NE(a1, std::string::npos) << status.out;
  EXPECT_LT(s0, a0);
  EXPECT_LT(a0, s1);
  EXPECT_LT(s1, a1);
  EXPECT_NE(status.out.find("shard=0/2"), std::string::npos) << status.out;
  EXPECT_NE(status.out.find("shard=1/2"), std::string::npos) << status.out;
}

TEST_F(KvctlShardsTest, StatusExits1WhenAShardHasNoReachableNode) {
  auto ports = FreePorts(1);
  std::string spec = "0=" + procs_->Addr(0, 0) + ";1=127.0.0.1:" + std::to_string(ports.at(0));
  auto status = RunCtl({"--shards", spec, "--timeout-ms", "300", "status"});
  EXPECT_EQ(status.exit_code, 1) << status.out;
  EXPECT_NE(status.out.find(procs_->Addr(0, 0)), std::string::npos) << status.out;
  EXPECT_NE(status.out.find("shard=0/2"), std::string::npos) << status.out;
  EXPECT_NE(status.err.find(std::to_string(ports.at(0))), std::string::npos) << status.err;
}

TEST_F(KvctlShardsTest, BenchAcceptsShardsAndEveryShardGetsWrites) {
  auto bench = Ctl({"bench", "--ops", "200", "--threads", "2", "--read-ratio", "0"});
  EXPECT_EQ(bench.exit_code, 0) << bench.err;
  EXPECT_NE(bench.out.find("ops=200"), std::string::npos) << bench.out;
  EXPECT_NE(bench.out.find("errors=0"), std::string::npos) << bench.out;
  // Both shards' logs grew: bench spread its writes over the whole map.
  for (int shard : {0, 1}) {
    auto status = Direct(shard, {"status"});
    auto pos = status.out.find("last_log=");
    ASSERT_NE(pos, std::string::npos) << status.out;
    EXPECT_GT(std::stoi(status.out.substr(pos + 9)), 20) << "shard " << shard << ": " << status.out;
  }
}

}  // namespace
