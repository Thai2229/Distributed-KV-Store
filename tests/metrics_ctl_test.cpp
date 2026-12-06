#include <grpcpp/grpcpp.h>
#include <gtest/gtest.h>
#include <sys/wait.h>
#include <unistd.h>

#include <chrono>
#include <csignal>
#include <cstddef>
#include <cstdint>
#include <filesystem>
#include <map>
#include <memory>
#include <sstream>
#include <string>
#include <vector>

#include "ctl_util.h"
#include "kv.grpc.pb.h"
#include "kvstore/shard_map.h"
#include "net_util.h"
#include "shard_procs.h"

namespace v1 = kvstore::v1;
using namespace std::chrono_literals;

namespace {

const std::vector<std::string> kScalars = {"puts_ok",
                                           "gets_ok",
                                           "deletes_ok",
                                           "client_unavailable",
                                           "client_timeouts",
                                           "client_not_leader",
                                           "client_invalid",
                                           "client_wrong_shard",
                                           "client_migrating",
                                           "admin_calls_ok",
                                           "admin_calls_denied",
                                           "elections_started",
                                           "elections_won",
                                           "pre_votes_started",
                                           "snapshots_taken",
                                           "snapshots_failed",
                                           "snapshots_installed",
                                           "entries_applied",
                                           "snapshot_index",
                                           "last_applied",
                                           "log_entries",
                                           "store_keys",
                                           "store_bytes"};

const std::vector<std::string> kBounds = {"1000", "5000", "20000", "100000", "500000", "inf"};

using Lines = std::map<std::string, uint64_t>;

// Parses "<addr> name=value" lines of `text` that start with `addr`. Any such line that is not of
// that shape is reported as a failure. Lines of other nodes and "shard N" headers are skipped.
// NOLINTNEXTLINE(bugprone-easily-swappable-parameters): test helper, (text, addr)
Lines Parse(const std::string& text, const std::string& addr) {
  Lines lines;
  std::istringstream in(text);
  std::string line;
  while (std::getline(in, line)) {
    if (!line.starts_with(addr + " ")) {
      continue;
    }
    std::string rest = line.substr(addr.size() + 1);
    auto eq = rest.find('=');
    bool numeric = eq != std::string::npos && eq + 1 < rest.size() &&
                   rest.find_first_not_of("0123456789", eq + 1) == std::string::npos;
    if (!numeric) {
      ADD_FAILURE() << "not a `<addr> name=value` line: " << line;
      continue;
    }
    lines[rest.substr(0, eq)] = std::stoull(rest.substr(eq + 1));
  }
  return lines;
}

void ExpectAllNames(const Lines& lines, const std::string& text) {
  std::vector<std::string> names = kScalars;
  for (const char* op : {"put", "get", "delete"}) {
    for (const auto& bound : kBounds) {
      names.push_back(std::string(op) + "_latency_us_le_" + bound);
    }
    names.push_back(std::string(op) + "_latency_sum_us");
    names.push_back(std::string(op) + "_latency_count");
  }
  for (const auto& name : names) {
    EXPECT_TRUE(lines.contains(name)) << name << " missing in:\n" << text;
  }
}

uint64_t At(const Lines& lines, const std::string& name) {
  auto found = lines.find(name);
  if (found == lines.end()) {
    return 0;  // reported by ExpectAllNames; keeps the delta checks quiet
  }
  return found->second;
}

uint64_t BucketSum(const Lines& lines, const std::string& op) {
  uint64_t total = 0;
  for (const auto& bound : kBounds) {
    total += At(lines, std::string(op).append("_latency_us_le_").append(bound));
  }
  return total;
}

class MetricsCtlTest : public ::testing::Test {
 protected:
  void SetUp() override {
    dir_ = std::filesystem::temp_directory_path() / ("kvstore_mctl_" + std::to_string(getpid()));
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
    ASSERT_TRUE(WaitFor([&] {
      return RunCtl({"--endpoints", addr_, "--timeout-ms", "300", "get", "ready"}).exit_code == 3;
    })) << "kvserver did not become ready";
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

TEST_F(MetricsCtlTest, MetricsPrintsOneNameValueLinePerMetricWithCorrectCountsAfterWrites) {
  auto before = Ctl({"metrics"});
  ASSERT_EQ(before.exit_code, 0) << before.err;
  auto base = Parse(before.out, addr_);
  ExpectAllNames(base, before.out);

  ASSERT_EQ(Ctl({"put", "a", "1"}).exit_code, 0);
  ASSERT_EQ(Ctl({"put", "b", "22"}).exit_code, 0);
  ASSERT_EQ(Ctl({"put", "c", "333"}).exit_code, 0);
  ASSERT_EQ(Ctl({"get", "a"}).exit_code, 0);
  ASSERT_EQ(Ctl({"delete", "b"}).exit_code, 0);

  auto after = Ctl({"metrics"});
  ASSERT_EQ(after.exit_code, 0) << after.err;
  EXPECT_TRUE(after.err.empty()) << after.err;
  auto now = Parse(after.out, addr_);
  ExpectAllNames(now, after.out);
  EXPECT_EQ(At(now, "puts_ok"), At(base, "puts_ok") + 3);
  EXPECT_EQ(At(now, "gets_ok"), At(base, "gets_ok") + 1);
  EXPECT_EQ(At(now, "deletes_ok"), At(base, "deletes_ok") + 1);
  EXPECT_EQ(At(now, "store_keys"), 2U);
  EXPECT_EQ(At(now, "store_bytes"), 2U + 4U);  // "a"+"1", "c"+"333"
  for (const char* op : {"put", "get", "delete"}) {
    std::string name(op);
    EXPECT_EQ(BucketSum(now, name), At(now, name + "_latency_count")) << name;
  }
  EXPECT_EQ(At(now, "put_latency_count"), At(base, "put_latency_count") + 3);
  EXPECT_GT(At(now, "put_latency_sum_us"), 0U);
  EXPECT_NE(after.out.find(addr_ + " puts_ok=" + std::to_string(At(now, "puts_ok")) + "\n"),
            std::string::npos)
      << after.out;
}

TEST_F(MetricsCtlTest, StatusOutputIsUnchangedAndMetricsAreNotMixedIntoIt) {
  auto status = Ctl({"status"});
  EXPECT_EQ(status.exit_code, 0) << status.err;
  EXPECT_NE(status.out.find("role=leader"), std::string::npos) << status.out;
  EXPECT_NE(status.out.find("shard=0/1"), std::string::npos) << status.out;
  EXPECT_EQ(status.out.find("puts_ok"), std::string::npos) << status.out;
  auto metrics = Ctl({"metrics"});
  ASSERT_EQ(metrics.exit_code, 0) << metrics.err;
  EXPECT_EQ(metrics.out.find("role="), std::string::npos) << metrics.out;
}

TEST_F(MetricsCtlTest, MixedEndpointsExitZeroAndReportTheDeadOneOnStderr) {
  std::string dead = "127.0.0.1:" + std::to_string(FreePorts(1).at(0));
  auto result = RunCtl({"--endpoints", addr_ + "," + dead, "--timeout-ms", "300", "metrics"});
  EXPECT_EQ(result.exit_code, 0) << result.err;
  EXPECT_NE(result.out.find(addr_ + " puts_ok="), std::string::npos) << result.out;
  EXPECT_EQ(result.out.find(dead), std::string::npos) << result.out;
  EXPECT_NE(result.err.find(dead), std::string::npos) << result.err;
}

TEST_F(MetricsCtlTest, MetricsWithExtraArgumentsIsAUsageError) {
  auto result = Ctl({"metrics", "extra"});
  EXPECT_EQ(result.exit_code, 2);
  EXPECT_FALSE(result.err.empty());
}

TEST(MetricsCtlUnreachableTest, ExitsOneWhenNoNodeAnswers) {
  std::string addr = "127.0.0.1:" + std::to_string(FreePorts(1).at(0));
  auto result = RunCtl({"--endpoints", addr, "--timeout-ms", "300", "metrics"});
  EXPECT_EQ(result.exit_code, 1) << result.out << result.err;
  EXPECT_TRUE(result.out.empty()) << result.out;
  EXPECT_NE(result.err.find(addr), std::string::npos) << result.err;
}

// A server from before metrics: Status answers without the metrics message.
class OldStatusService final : public v1::KvService::Service {
 public:
  grpc::Status Status(grpc::ServerContext* /*context*/, const v1::StatusRequest* /*request*/,
                      v1::StatusResponse* response) override {
    response->set_code(v1::OK);
    response->set_node_id(1);
    response->set_role("leader");
    response->set_term(1);
    response->set_leader_id(1);
    return grpc::Status::OK;
  }
};

TEST(MetricsCtlOldServerTest, StatusWithoutMetricsPrintsAllZerosAndExitsZero) {
  OldStatusService service;
  int port = 0;
  grpc::ServerBuilder builder;
  builder.AddListeningPort("127.0.0.1:0", grpc::InsecureServerCredentials(), &port);
  builder.RegisterService(&service);
  auto server = builder.BuildAndStart();
  ASSERT_NE(server, nullptr);
  std::string addr = "127.0.0.1:" + std::to_string(port);
  auto result = RunCtl({"--endpoints", addr, "--timeout-ms", "1000", "metrics"});
  EXPECT_EQ(result.exit_code, 0) << result.err;
  auto lines = Parse(result.out, addr);
  ExpectAllNames(lines, result.out);
  for (const auto& [name, value] : lines) {
    EXPECT_EQ(value, 0U) << name;
  }
  server->Shutdown();
}

// Two real single-node shards, shared by the tests below.
class MetricsCtlShardsTest : public ::testing::Test {
 protected:
  static void SetUpTestSuite() {
    procs_ = std::make_unique<ShardProcesses>(2, 1);
    procs_->Start();
    ready_ = procs_->WaitReady(why_);
    map_ = std::make_unique<kvstore::ShardMap>(procs_->Map());
  }
  static void TearDownTestSuite() { procs_.reset(); }
  void SetUp() override { ASSERT_TRUE(ready_) << "sharded cluster not ready: " << why_; }
  static std::unique_ptr<ShardProcesses> procs_;
  static std::unique_ptr<kvstore::ShardMap> map_;
  static bool ready_;
  static std::string why_;
};
std::unique_ptr<ShardProcesses> MetricsCtlShardsTest::procs_;
std::unique_ptr<kvstore::ShardMap> MetricsCtlShardsTest::map_;
bool MetricsCtlShardsTest::ready_ = false;
std::string MetricsCtlShardsTest::why_;

TEST_F(MetricsCtlShardsTest, PrintsEachShardsNodesAndCountsWritesOnTheOwningShardOnly) {
  std::vector<std::string> args = {"--shards", procs_->Spec(), "--timeout-ms", "500"};
  auto run = [&](const std::string& command) {
    auto full = args;
    full.push_back(command);
    return RunCtl(full);
  };
  auto before = run("metrics");
  ASSERT_EQ(before.exit_code, 0) << before.err;
  auto base0 = Parse(before.out, procs_->Addr(0, 0));
  auto base1 = Parse(before.out, procs_->Addr(1, 0));
  ExpectAllNames(base0, before.out);
  ExpectAllNames(base1, before.out);

  std::string key = ShardProcesses::KeyForShard(*map_, 1, "metrics", 0);
  auto put = RunCtl({"--shards", procs_->Spec(), "--timeout-ms", "500", "put", key, "v"});
  ASSERT_EQ(put.exit_code, 0) << put.err;

  auto after = run("metrics");
  ASSERT_EQ(after.exit_code, 0) << after.err;
  auto now0 = Parse(after.out, procs_->Addr(0, 0));
  auto now1 = Parse(after.out, procs_->Addr(1, 0));
  EXPECT_EQ(At(now0, "puts_ok"), At(base0, "puts_ok"));
  EXPECT_EQ(At(now1, "puts_ok"), At(base1, "puts_ok") + 1);
  // Same block layout as `status`: "shard 0", its nodes, "shard 1", its nodes.
  auto s0 = after.out.find("shard 0\n");
  auto a0 = after.out.find(procs_->Addr(0, 0) + " puts_ok=");
  auto s1 = after.out.find("shard 1\n");
  auto a1 = after.out.find(procs_->Addr(1, 0) + " puts_ok=");
  ASSERT_NE(s0, std::string::npos) << after.out;
  ASSERT_NE(s1, std::string::npos) << after.out;
  ASSERT_NE(a0, std::string::npos) << after.out;
  ASSERT_NE(a1, std::string::npos) << after.out;
  EXPECT_LT(s0, a0);
  EXPECT_LT(a0, s1);
  EXPECT_LT(s1, a1);
}

TEST_F(MetricsCtlShardsTest, ExitsOneWhenAShardHasNoReachableNode) {
  auto ports = FreePorts(1);
  std::string spec = "0=" + procs_->Addr(0, 0) + ";1=127.0.0.1:" + std::to_string(ports.at(0));
  auto result = RunCtl({"--shards", spec, "--timeout-ms", "300", "metrics"});
  EXPECT_EQ(result.exit_code, 1) << result.out;
  EXPECT_NE(result.out.find(procs_->Addr(0, 0) + " puts_ok="), std::string::npos) << result.out;
  EXPECT_NE(result.err.find(std::to_string(ports.at(0))), std::string::npos) << result.err;
}

}  // namespace
