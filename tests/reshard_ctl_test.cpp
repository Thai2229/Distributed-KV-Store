#include <gtest/gtest.h>
#include <sys/stat.h>
#include <unistd.h>

#include <atomic>
#include <chrono>
#include <filesystem>
#include <fstream>
#include <memory>
#include <string>
#include <vector>

#include "ctl_util.h"
#include "kvstore/shard_map.h"
#include "net_util.h"
#include "shard_procs.h"

namespace fs = std::filesystem;

namespace {

constexpr const char* kToken = "ctl-reshard-secret-token-42";

// 2 shards x 3 real kvserver processes with admin enabled, driven only through kvctl.
class ReshardCtlTest : public ::testing::Test {
 protected:
  void SetUp() override {
    static std::atomic<int> counter{0};
    dir_ = fs::temp_directory_path() /
           ("kvstore_reshardctl_" + std::to_string(getpid()) + "_" + std::to_string(counter++));
    fs::create_directories(dir_);
    token_file_ = (dir_ / "token").string();
    WriteToken(token_file_, kToken, 0600);
    procs_ = std::make_unique<ShardProcesses>(2, 3);
    procs_->admin_token_file = token_file_;
    procs_->Start();
    std::string why;
    ASSERT_TRUE(procs_->WaitReady(why)) << why;
    map_ = std::make_unique<kvstore::ShardMap>(procs_->Map());
  }
  void TearDown() override {
    procs_.reset();
    std::error_code ignored;
    fs::remove_all(dir_, ignored);
  }
  // NOLINTNEXTLINE(bugprone-easily-swappable-parameters): (path, token)
  static void WriteToken(const std::string& path, const std::string& token, mode_t mode) {
    {
      std::ofstream out(path);
      out << token << "\n";
    }
    chmod(path.c_str(), mode);
  }
  CtlResult Reshard(std::vector<std::string> tail, const std::string& token_file = "") {
    std::vector<std::string> args = {"--shards", procs_->Spec(),       "--timeout-ms",
                                     "2000",     "--admin-token-file", token_file};
    if (token_file.empty()) {
      args.back() = token_file_;
    }
    args.emplace_back("reshard");
    args.insert(args.end(), tail.begin(), tail.end());
    return RunCtl(args);
  }
  CtlResult Direct(int shard, std::vector<std::string> args) {
    args.insert(args.begin(), {"--endpoints", ShardProcesses::Join(procs_->Addrs(shard)),
                               "--timeout-ms", "1000"});
    return RunCtl(args);
  }
  // First slot of shard 0 that has a key, and that key.
  std::pair<uint32_t, std::string> KeyOnShard0(const std::string& prefix) {
    std::string key = ShardProcesses::KeyForShard(*map_, 0, prefix, 0);
    return {kvstore::SlotOf(key), key};
  }
  static bool Leaks(const CtlResult& r) {
    return r.out.find(kToken) != std::string::npos || r.err.find(kToken) != std::string::npos;
  }

  fs::path dir_;
  std::string token_file_;
  std::unique_ptr<ShardProcesses> procs_;
  std::unique_ptr<kvstore::ShardMap> map_;
};

TEST_F(ReshardCtlTest, MovesASlotLiveAndTheKeysFollow) {
  auto [slot, key] = KeyOnShard0("mv");
  auto put = RunCtl({"--shards", procs_->Spec(), "put", key, "moved-value"});
  ASSERT_EQ(put.exit_code, 0) << put.err;
  auto result = Reshard({"--slots", std::to_string(slot), "--from", "0", "--to", "1"});
  EXPECT_EQ(result.exit_code, 0) << result.err;
  EXPECT_FALSE(result.out.empty());
  EXPECT_FALSE(Leaks(result));
  auto got = Direct(1, {"get", key});
  EXPECT_EQ(got.exit_code, 0) << got.err;
  EXPECT_EQ(got.out, "moved-value\n");
  EXPECT_EQ(Direct(0, {"get", key}).exit_code, 1);  // WRONG_SHARD now
}

TEST_F(ReshardCtlTest, SlotListsAndRangesAreAccepted) {
  auto result = Reshard({"--slots", "3,5-6,9", "--from", "0", "--to", "1"});
  EXPECT_EQ(result.exit_code, 0) << result.err;
  EXPECT_FALSE(Leaks(result));
}

TEST_F(ReshardCtlTest, ResumeAndAbortOnAFinishedOrIdleSlotSucceed) {
  auto done = Reshard({"--slots", "4", "--from", "0", "--to", "1"});
  ASSERT_EQ(done.exit_code, 0) << done.err;
  EXPECT_EQ(Reshard({"--slots", "4", "--from", "0", "--to", "1", "--resume"}).exit_code, 0);
  EXPECT_EQ(Reshard({"--slots", "4", "--from", "0", "--to", "1", "--abort"}).exit_code, 0);
  // moving it again is an error: shard 0 no longer owns it
  EXPECT_EQ(Reshard({"--slots", "4", "--from", "0", "--to", "1"}).exit_code, 1);
}

TEST_F(ReshardCtlTest, BadArgumentsAreUsageErrorsWithExitCode2AndNeverEchoTheToken) {
  std::vector<std::vector<std::string>> bad = {
      {"--slots", "256", "--from", "0", "--to", "1"},
      {"--slots", "5-4", "--from", "0", "--to", "1"},
      {"--slots", "a", "--from", "0", "--to", "1"},
      {"--slots", "5,5", "--from", "0", "--to", "1"},
      {"--slots", "5", "--from", "1", "--to", "1"},
      {"--slots", "5", "--from", "0", "--to", "2"},
      {"--slots", "5", "--from", "9", "--to", "1"},
      {"--slots", "5", "--from", "0"},
      {"--from", "0", "--to", "1"},
      {"--slots", "5", "--from", "0", "--to", "1", "--resume", "--abort"},
      {"--slots", "5", "--from", "0", "--to", "1", "--bogus"},
      {}};
  for (const auto& tail : bad) {
    auto result = Reshard(tail);
    EXPECT_EQ(result.exit_code, 2) << result.err;
    EXPECT_FALSE(Leaks(result));
  }
}

TEST_F(ReshardCtlTest, TokenFileProblemsAreUsageErrorsAndNeverPrintTheToken) {
  std::vector<std::string> tail = {"--slots", "5", "--from", "0", "--to", "1"};
  std::string loose = (dir_ / "loose").string();
  WriteToken(loose, kToken, 0644);
  auto world_readable = Reshard(tail, loose);
  EXPECT_EQ(world_readable.exit_code, 2);
  EXPECT_FALSE(Leaks(world_readable));
  auto missing = Reshard(tail, (dir_ / "nope").string());
  EXPECT_EQ(missing.exit_code, 2);
  // no --admin-token-file at all, and --endpoints instead of --shards
  auto none =
      RunCtl({"--shards", procs_->Spec(), "reshard", "--slots", "5", "--from", "0", "--to", "1"});
  EXPECT_EQ(none.exit_code, 2);
  auto unsharded = RunCtl({"--endpoints", procs_->Addr(0, 0), "--admin-token-file", token_file_,
                           "reshard", "--slots", "5", "--from", "0", "--to", "1"});
  EXPECT_EQ(unsharded.exit_code, 2);
  EXPECT_FALSE(Leaks(unsharded));
}

TEST_F(ReshardCtlTest, AWrongTokenFailsWithExitCode1AndMovesNothing) {
  std::string wrong = (dir_ / "wrong").string();
  WriteToken(wrong, "some-other-token-value", 0600);
  auto result = Reshard({"--slots", "5", "--from", "0", "--to", "1"}, wrong);
  EXPECT_EQ(result.exit_code, 1);
  EXPECT_FALSE(Leaks(result));
  EXPECT_EQ(result.err.find("some-other-token-value"), std::string::npos);
  EXPECT_EQ(result.out.find("some-other-token-value"), std::string::npos);
  // slot 5 still works on shard 0
  std::string key = ShardProcesses::KeyForShard(*map_, 0, "still", 0);
  EXPECT_EQ(RunCtl({"--shards", procs_->Spec(), "put", key, "1"}).exit_code, 0);
}

}  // namespace
