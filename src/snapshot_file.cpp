#include "kvstore/snapshot_file.h"

#include <fcntl.h>
#include <sys/stat.h>
#include <unistd.h>

#include <cerrno>
#include <cstring>
#include <stdexcept>
#include <string_view>
#include <utility>

#include "kvstore/crc32.h"

namespace kvstore {

namespace {

constexpr std::size_t kHeader = 4 + 4 + 8 + 8 + 8 + 4;

[[noreturn]] void Fail(const std::string& what) {
  throw std::runtime_error(what + ": " + std::strerror(errno));
}

// NOLINTNEXTLINE(bugprone-easily-swappable-parameters): value then byte count, local helper
void PutLe(std::string& out, std::uint64_t v, int bytes) {
  for (int i = 0; i < bytes; ++i) {
    out.push_back(static_cast<char>((v >> (8 * i)) & 0xFF));
  }
}

// NOLINTNEXTLINE(bugprone-easily-swappable-parameters): offset then byte count, local helper
std::uint64_t GetLe(const std::string& data, std::size_t off, int bytes) {
  std::uint64_t v = 0;
  for (int i = 0; i < bytes; ++i) {
    v |= static_cast<std::uint64_t>(static_cast<unsigned char>(data[off + i])) << (8 * i);
  }
  return v;
}

void WriteAllFd(int fd, std::string_view buf) {
  for (std::size_t done = 0; done < buf.size();) {
    ssize_t n = ::write(fd, buf.data() + done, buf.size() - done);
    if (n < 0 && errno == EINTR) {
      continue;
    }
    if (n <= 0) {
      Fail("write snapshot");
    }
    done += static_cast<std::size_t>(n);
  }
}

void FsyncDir(const std::filesystem::path& dir) {
  int fd = ::open(dir.c_str(), O_RDONLY | O_DIRECTORY | O_CLOEXEC);
  if (fd < 0) {
    Fail("open snapshot dir");
  }
  int rc = ::fsync(fd);
  int err = errno;
  ::close(fd);
  if (rc != 0) {
    errno = err;
    Fail("fsync snapshot dir");
  }
}

}  // namespace

void WriteSnapshotFile(const std::filesystem::path& path, std::uint64_t last_index,
                       std::uint64_t last_term, std::string_view data) {
  if (data.size() > kMaxSnapshotBytes) {
    throw std::runtime_error("snapshot too large");
  }
  std::string buf = "KVSN";
  PutLe(buf, 1, 4);
  PutLe(buf, last_index, 8);
  PutLe(buf, last_term, 8);
  PutLe(buf, data.size(), 8);
  PutLe(buf, Crc32(data, Crc32(buf)), 4);

  std::filesystem::path tmp = path;
  tmp += ".tmp";
  if (::unlink(tmp.c_str()) != 0 && errno != ENOENT) {
    Fail("unlink snapshot tmp");
  }
  int fd = ::open(tmp.c_str(), O_WRONLY | O_CREAT | O_EXCL | O_NOFOLLOW | O_CLOEXEC, 0600);
  if (fd < 0) {
    Fail("open snapshot tmp");
  }
  try {
    WriteAllFd(fd, buf);
    WriteAllFd(fd, data);
    if (::fdatasync(fd) != 0) {
      Fail("fdatasync snapshot");
    }
    if (::close(fd) != 0) {
      fd = -1;
      Fail("close snapshot");
    }
    fd = -1;
    if (::rename(tmp.c_str(), path.c_str()) != 0) {
      Fail("rename snapshot");
    }
    std::filesystem::path dir = path.parent_path();
    if (dir.empty()) {
      dir = ".";
    }
    FsyncDir(dir);
  } catch (...) {
    if (fd >= 0) {
      ::close(fd);
    }
    ::unlink(tmp.c_str());
    throw;
  }
}

std::optional<SnapshotFile> ReadSnapshotFile(const std::filesystem::path& path) {
  int fd = ::open(path.c_str(), O_RDONLY | O_NOFOLLOW | O_CLOEXEC | O_NONBLOCK);
  if (fd < 0 && errno == ENOENT) {
    return std::nullopt;
  }
  if (fd < 0) {
    Fail("open snapshot");
  }
  struct stat st;
  if (::fstat(fd, &st) != 0) {
    int err = errno;
    ::close(fd);
    errno = err;
    Fail("fstat snapshot");
  }
  // The header's data_len is only checked below; cap what we buffer meanwhile.
  if (!S_ISREG(st.st_mode) || st.st_size < 0 ||
      static_cast<std::uint64_t>(st.st_size) > kHeader + kMaxSnapshotBytes) {
    ::close(fd);
    throw std::runtime_error("snapshot is not a regular file or too large");
  }
  std::string raw(static_cast<std::size_t>(st.st_size), '\0');
  std::size_t done = 0;
  while (done < raw.size()) {
    ssize_t n = ::read(fd, raw.data() + done, raw.size() - done);
    if (n < 0 && errno == EINTR) {
      continue;
    }
    if (n < 0) {
      int err = errno;
      ::close(fd);
      errno = err;
      Fail("read snapshot");
    }
    if (n == 0) {
      break;
    }
    done += static_cast<std::size_t>(n);
  }
  ::close(fd);
  raw.resize(done);

  if (raw.size() < kHeader || raw.compare(0, 4, "KVSN") != 0 || GetLe(raw, 4, 4) != 1) {
    throw std::runtime_error("snapshot header invalid");
  }
  std::uint64_t data_len = GetLe(raw, 24, 8);
  if (data_len > kMaxSnapshotBytes || raw.size() - kHeader != data_len) {
    throw std::runtime_error("snapshot length invalid");
  }
  std::string_view view = raw;
  if (Crc32(view.substr(kHeader), Crc32(view.substr(0, kHeader - 4))) != GetLe(raw, 32, 4)) {
    throw std::runtime_error("snapshot crc mismatch");
  }
  SnapshotFile out{GetLe(raw, 8, 8), GetLe(raw, 16, 8), std::move(raw)};
  out.data.erase(0, kHeader);
  return out;
}

}  // namespace kvstore
