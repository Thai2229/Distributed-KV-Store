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
