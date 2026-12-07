#pragma once

#include <fcntl.h>
#include <sys/stat.h>
#include <unistd.h>

#include <array>
#include <cstdio>
#include <random>
#include <stdexcept>
#include <string>

// 32 random hex characters from the OS entropy source.
inline std::string RandomToken() {
  std::random_device device;
  std::string token;
  for (int i = 0; i < 8; ++i) {
    std::array<char, 9> chunk{};
    std::snprintf(chunk.data(), chunk.size(), "%08x", device());
    token += chunk.data();
  }
  return token;
}

// Creates `path` (which must not exist) with `mode` from the start, so the token is never in a
// file with looser permissions. Put the file in a directory the caller made 0700.
// NOLINTNEXTLINE(bugprone-easily-swappable-parameters): (path, token)
inline void WriteTokenFile(const std::string& path, const std::string& token, mode_t mode) {
  int fd = open(path.c_str(), O_WRONLY | O_CREAT | O_EXCL | O_NOFOLLOW | O_CLOEXEC, mode);
  if (fd < 0) {
    throw std::runtime_error("cannot create " + path);
  }
  fchmod(fd, mode);  // only differs from the open() mode when the umask masked bits
  std::string line = token + "\n";
  ssize_t written = write(fd, line.data(), line.size());
  close(fd);
  if (written != static_cast<ssize_t>(line.size())) {
    throw std::runtime_error("cannot write " + path);
  }
}
