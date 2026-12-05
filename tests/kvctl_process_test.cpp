#include <gtest/gtest.h>
#include <sys/wait.h>
#include <unistd.h>

#include <array>
#include <chrono>
#include <csignal>
#include <cstddef>
#include <filesystem>
#include <string>
#include <vector>

#include "net_util.h"

using namespace std::chrono_literals;

namespace {

struct CtlResult {
  int exit_code = -1;
  std::string out;
  std::string err;
};

std::string ReadAll(int fd) {
  std::string data;
  std::array<char, 4096> buf{};
  ssize_t n = 0;
  while ((n = read(fd, buf.data(), buf.size())) > 0) {
    data.append(buf.data(), static_cast<std::size_t>(n));
  }
  return data;
}

// Runs kvctl with args, capturing stdout/stderr. Output is small, so reading stdout to EOF
// before stderr cannot deadlock on a full pipe.
CtlResult RunCtl(const std::vector<std::string>& args) {
  std::array<int, 2> out_pipe{};
  std::array<int, 2> err_pipe{};
  if (pipe(out_pipe.data()) != 0 || pipe(err_pipe.data()) != 0) {
    return {};
  }
  pid_t pid = fork();
  if (pid == 0) {
    dup2(out_pipe.at(1), STDOUT_FILENO);
    dup2(err_pipe.at(1), STDERR_FILENO);
    close(out_pipe.at(0));
    close(out_pipe.at(1));
    close(err_pipe.at(0));
    close(err_pipe.at(1));
    std::vector<char*> argv;
    argv.push_back(const_cast<char*>(KVCTL_BINARY));
    for (const auto& a : args) {
      argv.push_back(const_cast<char*>(a.c_str()));
    }
    argv.push_back(nullptr);
    execv(KVCTL_BINARY, argv.data());
    _exit(127);
  }
  close(out_pipe.at(1));
  close(err_pipe.at(1));
  CtlResult result;
  result.out = ReadAll(out_pipe.at(0));
  result.err = ReadAll(err_pipe.at(0));
  close(out_pipe.at(0));
  close(err_pipe.at(0));
  int status = 0;
  waitpid(pid, &status, 0);
  if (WIFEXITED(status)) {
    result.exit_code = WEXITSTATUS(status);
  }
  return result;
}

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

}  // namespace
