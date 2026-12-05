#include <grpcpp/grpcpp.h>
#include <gtest/gtest.h>
#include <sys/wait.h>
#include <unistd.h>

#include <chrono>
#include <csignal>
#include <filesystem>
#include <string>
#include <vector>

#include "kv.grpc.pb.h"
#include "net_util.h"

namespace v1 = kvstore::v1;
using namespace std::chrono_literals;

namespace {

// True if the call completed with code OK.
// NOLINTNEXTLINE(bugprone-easily-swappable-parameters): test helper, (addr, key, value)
bool PutOk(const std::string& addr, const std::string& key, const std::string& value) {
  v1::KvService::Stub stub(grpc::CreateChannel(addr, grpc::InsecureChannelCredentials()));
  grpc::ClientContext ctx;
  ctx.set_deadline(std::chrono::system_clock::now() + 2s);
  v1::PutRequest req;
  req.set_key(key);
  req.set_value(value);
  v1::PutResponse resp;
  return stub.Put(&ctx, req, &resp).ok() && resp.code() == v1::OK;
}

// NOLINTNEXTLINE(bugprone-easily-swappable-parameters): test helper, (addr, key)
std::string GetValue(const std::string& addr, const std::string& key) {
  v1::KvService::Stub stub(grpc::CreateChannel(addr, grpc::InsecureChannelCredentials()));
  grpc::ClientContext ctx;
  ctx.set_deadline(std::chrono::system_clock::now() + 5s);
  v1::GetRequest req;
  req.set_key(key);
  v1::GetResponse resp;
  if (!stub.Get(&ctx, req, &resp).ok() || resp.code() != v1::OK || !resp.found()) {
    return "<error>";
  }
  return resp.value();
}

// Starts kvserver with a single-node config plus extra flags; returns its pid.
pid_t Spawn(const std::string& addr, const std::filesystem::path& dir,
            const std::vector<std::string>& extra) {
  pid_t pid = fork();
  if (pid == 0) {
    std::string data_dir = dir.string();
    std::vector<std::string> args = {KVSERVER_BINARY, "--id",   "1",       "--listen", addr,
                                     "--data-dir",    data_dir, "--peers", ""};
    args.insert(args.end(), extra.begin(), extra.end());
    std::vector<char*> argv;
    argv.reserve(args.size() + 1);
    for (auto& arg : args) {
      argv.push_back(arg.data());
    }
    argv.push_back(nullptr);
    execv(KVSERVER_BINARY, argv.data());
    _exit(127);
  }
  return pid;
}

// Waits for the process to serve Puts (true) or to exit first (false, status filled in).
bool WaitServing(pid_t pid, const std::string& addr, int& status) {
  bool exited = false;
  bool served = WaitFor([&] {
    exited = waitpid(pid, &status, WNOHANG) == pid;
    return exited || PutOk(addr, "ready", "1");
  });
  return served && !exited;
}

// SIGTERMs the process and returns its exit code, or -1 if it did not exit normally within 5s.
int Terminate(pid_t pid) {
  int status = 0;
  kill(pid, SIGTERM);
  if (!WaitFor([&] { return waitpid(pid, &status, WNOHANG) == pid; }, 5s)) {
    kill(pid, SIGKILL);
    waitpid(pid, &status, 0);
    return -1;
  }
  if (!WIFEXITED(status)) {
    return -1;
  }
  return WEXITSTATUS(status);
}

class SnapshotFlagTest : public ::testing::Test {
 protected:
  void SetUp() override {
    dir_ =
        std::filesystem::temp_directory_path() / ("kvstore_procsnap_" + std::to_string(getpid()));
    std::filesystem::create_directories(dir_);
  }
  void TearDown() override { std::filesystem::remove_all(dir_); }
  std::filesystem::path dir_;
};

}  // namespace

TEST(KvServerProcessTest, ServesRequestsAndExitsZeroOnSigterm) {
  auto dir = std::filesystem::temp_directory_path() / ("kvstore_proc_" + std::to_string(getpid()));
  std::filesystem::create_directories(dir);
  std::string addr = "127.0.0.1:" + std::to_string(FreePorts(1).at(0));

  pid_t pid = fork();
  ASSERT_GE(pid, 0);
  if (pid == 0) {
    std::string data_dir = dir.string();
    execl(KVSERVER_BINARY, KVSERVER_BINARY, "--id", "1", "--listen", addr.c_str(), "--data-dir",
          data_dir.c_str(), "--peers", "", static_cast<char*>(nullptr));
    _exit(127);
  }

  int status = 0;
  bool exited = false;
  bool served = WaitFor([&] {
    exited = waitpid(pid, &status, WNOHANG) == pid;
    return exited || PutOk(addr, "k", "v");
  });
  if (served && !exited) {
    EXPECT_EQ(GetValue(addr, "k"), "v");
    kill(pid, SIGTERM);
    exited = WaitFor([&] { return waitpid(pid, &status, WNOHANG) == pid; }, 5s);
    EXPECT_TRUE(exited) << "no exit within 5s of SIGTERM";
    if (exited) {
      EXPECT_TRUE(WIFEXITED(status));
      EXPECT_EQ(WEXITSTATUS(status), 0);
    }
  } else {
    ADD_FAILURE() << "server never became ready (exited early: " << exited
                  << ", wait status: " << status << ")";
  }
  if (!exited) {
    kill(pid, SIGKILL);
    waitpid(pid, &status, 0);
  }
  std::filesystem::remove_all(dir);
}

TEST_F(SnapshotFlagTest, SurvivesWritesBeyondThresholdAndRestartsWithDataIntact) {
  std::string addr = "127.0.0.1:" + std::to_string(FreePorts(1).at(0));
  int status = 0;
  pid_t pid = Spawn(addr, dir_, {"--snapshot-threshold", "5"});
  ASSERT_TRUE(WaitServing(pid, addr, status)) << "exited early, wait status " << status;
  bool all_put = true;
  for (int i = 0; i < 20; ++i) {
    all_put = PutOk(addr, "key" + std::to_string(i), "value" + std::to_string(i)) && all_put;
  }
  EXPECT_TRUE(all_put);
  EXPECT_TRUE(WaitFor([&] { return std::filesystem::exists(dir_ / "raft_state.snap"); }, 5s));
  EXPECT_EQ(GetValue(addr, "key19"), "value19");
  EXPECT_EQ(Terminate(pid), 0);

  addr = "127.0.0.1:" + std::to_string(FreePorts(1).at(0));
  pid = Spawn(addr, dir_, {"--snapshot-threshold", "5"});
  bool serving = WaitServing(pid, addr, status);
  EXPECT_TRUE(serving) << "restart exited early, wait status " << status;
  if (serving) {
    for (int i = 0; i < 20; ++i) {
      EXPECT_EQ(GetValue(addr, "key" + std::to_string(i)), "value" + std::to_string(i));
    }
    EXPECT_EQ(Terminate(pid), 0);
  }
  if (!serving) {
    kill(pid, SIGKILL);
    waitpid(pid, &status, 0);
  }
}

TEST_F(SnapshotFlagTest, ThresholdZeroDisablesAndMaximumIsAccepted) {
  for (std::string value : {"0", "100000000"}) {
    std::string addr = "127.0.0.1:" + std::to_string(FreePorts(1).at(0));
    int status = 0;
    pid_t pid = Spawn(addr, dir_ / value, {"--snapshot-threshold", value});
    bool serving = WaitServing(pid, addr, status);
    EXPECT_TRUE(serving) << "--snapshot-threshold " << value << " exited, status " << status;
    if (serving) {
      for (int i = 0; i < 12; ++i) {
        EXPECT_TRUE(PutOk(addr, "k" + std::to_string(i), "v"));
      }
      EXPECT_FALSE(std::filesystem::exists(dir_ / value / "raft_state.snap"));
      EXPECT_EQ(Terminate(pid), 0);
    } else {
      kill(pid, SIGKILL);
      waitpid(pid, &status, 0);
    }
  }
}

TEST_F(SnapshotFlagTest, InvalidThresholdIsAUsageErrorWithExitCode2) {
  using Flags = std::vector<std::string>;
  const std::vector<Flags> bad = {
      {"--snapshot-threshold", "abc"},
      {"--snapshot-threshold", ""},
      {"--snapshot-threshold", "-1"},
      {"--snapshot-threshold", "100000001"},
      {"--snapshot-threshold", "5x"},
      {"--snapshot-threshold", "99999999999999999999"},
      {"--snapshot-threshold", "5", "--snapshot-threshold", "6"},
  };
  for (const Flags& flags : bad) {
    std::string addr = "127.0.0.1:" + std::to_string(FreePorts(1).at(0));
    pid_t pid = Spawn(addr, dir_, flags);
    int status = 0;
    bool exited = WaitFor([&] { return waitpid(pid, &status, WNOHANG) == pid; }, 5s);
    EXPECT_TRUE(exited) << "still running with " << flags.at(1);
    if (exited) {
      EXPECT_TRUE(WIFEXITED(status));
      EXPECT_EQ(WEXITSTATUS(status), 2) << "value " << flags.at(1);
    } else {
      kill(pid, SIGKILL);
      waitpid(pid, &status, 0);
    }
  }
}
