#include "kvstore/wal.h"

#include <fcntl.h>
#include <sys/stat.h>
#include <unistd.h>

#include <array>
#include <cerrno>
#include <cstdint>
#include <cstring>
#include <stdexcept>

#include "kvstore/crc32.h"

namespace kvstore {

namespace {

constexpr std::size_t kHeader = 8;

[[noreturn]] void Fail(const char* what) {
  throw std::runtime_error(std::string(what) + ": " + std::strerror(errno));
}

}  // namespace

Wal::Wal(std::filesystem::path path) : path_(std::move(path)) {
  struct stat st;
  bool created = ::lstat(path_.c_str(), &st) != 0 && errno == ENOENT;
  fd_ = ::open(path_.c_str(), O_RDWR | O_CREAT | O_APPEND | O_NOFOLLOW | O_CLOEXEC, 0600);
  if (fd_ < 0) {
    Fail("open wal");
  }
  if (::fstat(fd_, &st) != 0 || !S_ISREG(st.st_mode)) {
    ::close(fd_);
    fd_ = -1;
    throw std::runtime_error("wal path is not a regular file: " + path_.string());
  }
  if (created) {
    std::filesystem::path dir = path_.parent_path();
    if (dir.empty()) {
      dir = ".";
    }
    int dfd = ::open(dir.c_str(), O_RDONLY | O_DIRECTORY | O_CLOEXEC);
    if (dfd < 0 || ::fsync(dfd) != 0) {
      int err = errno;
      if (dfd >= 0) {
        ::close(dfd);
      }
      ::close(fd_);
      fd_ = -1;
      errno = err;
      Fail("fsync wal dir");
    }
    ::close(dfd);
  }
}

Wal::~Wal() {
  if (fd_ >= 0) {
    ::close(fd_);
  }
}

void Wal::Rewrite(const std::vector<std::string>& records) {
  std::string buf;
  for (const std::string& record : records) {
    if (record.size() > kMaxRecordBytes) {
      throw std::runtime_error("wal record too large");
    }
    std::array<std::uint32_t, 2> header = {static_cast<std::uint32_t>(record.size()),
                                           Crc32(record)};
    buf.append(reinterpret_cast<const char*>(header.data()), kHeader);
    buf.append(record);
  }
  std::lock_guard<std::mutex> lock(mutex_);
  if (failed_) {
    throw std::runtime_error("wal is in a failed state");
  }
  std::string tmp = path_.string() + ".tmp";
  ::unlink(tmp.c_str());  // never write through a stale or hard-linked tmp
  int fd = ::open(tmp.c_str(), O_RDWR | O_CREAT | O_EXCL | O_APPEND | O_NOFOLLOW | O_CLOEXEC, 0600);
  if (fd < 0) {
    Fail("create wal tmp");
  }
  const char* what = nullptr;
  for (std::size_t done = 0; done < buf.size() && what == nullptr;) {
    ssize_t n = ::write(fd, buf.data() + done, buf.size() - done);
    if (n < 0 && errno == EINTR) {
      continue;
    }
    if (n < 0) {
      what = "write wal tmp";
    } else {
      done += static_cast<std::size_t>(n);
    }
  }
  if (what == nullptr && ::fdatasync(fd) != 0) {
    what = "fdatasync wal tmp";
  }
  if (what == nullptr && ::rename(tmp.c_str(), path_.c_str()) != 0) {
    what = "rename wal tmp";
  }
  if (what != nullptr) {  // old file untouched
    int err = errno;
    ::close(fd);
    ::unlink(tmp.c_str());
    errno = err;
    Fail(what);
  }
  // Renamed: the old fd now points at an unlinked file, so switch to the new one regardless.
  ::close(fd_);
  fd_ = fd;
  std::filesystem::path dir = path_.parent_path();
  if (dir.empty()) {
    dir = ".";
  }
  int dfd = ::open(dir.c_str(), O_RDONLY | O_DIRECTORY | O_CLOEXEC);
  if (dfd < 0 || ::fsync(dfd) != 0) {
    int err = errno;
    if (dfd >= 0) {
      ::close(dfd);
    }
    failed_ = true;
    errno = err;
    Fail("fsync wal dir");
  }
  ::close(dfd);
}

void Wal::Append(std::string_view record) {
  if (record.size() > kMaxRecordBytes) {
    throw std::runtime_error("wal record too large");
  }
  std::array<std::uint32_t, 2> header = {static_cast<std::uint32_t>(record.size()), Crc32(record)};
  std::string buf(kHeader, '\0');
  std::memcpy(buf.data(), header.data(), kHeader);
  buf.append(record);
  std::lock_guard<std::mutex> lock(mutex_);
  if (failed_) {
    throw std::runtime_error("wal is in a failed state");
  }
  off_t start = ::lseek(fd_, 0, SEEK_END);
  if (start < 0) {
    Fail("lseek wal");
  }
  for (std::size_t done = 0; done < buf.size();) {
    ssize_t n = ::write(fd_, buf.data() + done, buf.size() - done);
    if (n < 0 && errno == EINTR) {
      continue;
    }
    if (n < 0) {
      int err = errno;
      if (::ftruncate(fd_, start) != 0) {
        failed_ = true;
      }
      errno = err;
      Fail("write wal");
    }
    done += static_cast<std::size_t>(n);
  }
  if (::fdatasync(fd_) != 0) {
    failed_ = true;
    Fail("fdatasync wal");
  }
}

std::vector<std::string> Wal::Replay() {
  std::lock_guard<std::mutex> lock(mutex_);
  struct stat st;
  if (::fstat(fd_, &st) != 0) {
    Fail("fstat wal");
  }
  std::string data(static_cast<std::size_t>(st.st_size), '\0');
  for (std::size_t done = 0; done < data.size();) {
    ssize_t n = ::pread(fd_, data.data() + done, data.size() - done, static_cast<off_t>(done));
    if (n < 0 && errno == EINTR) {
      continue;
    }
    if (n < 0) {
      Fail("read wal");
    }
    if (n == 0) {
      data.resize(done);
      break;
    }
    done += static_cast<std::size_t>(n);
  }
  std::vector<std::string> out;
  std::size_t off = 0;
  while (data.size() - off >= kHeader) {
    std::array<std::uint32_t, 2> header;
    std::memcpy(header.data(), data.data() + off, kHeader);
    if (header[0] > kMaxRecordBytes || header[0] > data.size() - off - kHeader) {
      break;
    }
    std::string_view payload(data.data() + off + kHeader, header[0]);
    if (Crc32(payload) != header[1]) {
      break;
    }
    out.emplace_back(payload);
    off += kHeader + header[0];
  }
  if (off < data.size() && ::ftruncate(fd_, static_cast<off_t>(off)) != 0) {
    Fail("ftruncate wal");
  }
  return out;
}

}  // namespace kvstore
