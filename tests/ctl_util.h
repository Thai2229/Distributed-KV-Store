#pragma once

#include <sys/wait.h>
#include <unistd.h>

#include <array>
#include <cstddef>
#include <string>
#include <vector>

// Needs KVCTL_BINARY defined by the including target.
struct CtlResult {
  int exit_code = -1;
  std::string out;
  std::string err;
};

inline std::string ReadAll(int fd) {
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
inline CtlResult RunCtl(const std::vector<std::string>& args) {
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
