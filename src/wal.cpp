#include "kvstore/wal.h"

#include <fcntl.h>
#include <sys/stat.h>
#include <unistd.h>

#include <array>
#include <cerrno>
#include <cstdint>
#include <cstring>
#include <stdexcept>

namespace kvstore {

namespace {

constexpr std::size_t kHeader = 8;

[[noreturn]] void Fail(const char* what) {
  throw std::runtime_error(std::string(what) + ": " + std::strerror(errno));
}

// Bitwise CRC32 (IEEE, reflected). shortcut: no lookup table, upgrade if replay speed matters.
std::uint32_t Crc32(std::string_view data) {
  std::uint32_t crc = 0xFFFFFFFFu;
  for (unsigned char c : data) {
    crc ^= c;
    for (int i = 0; i < 8; ++i) {
      crc = (crc >> 1) ^ (0xEDB88320u & (0u - (crc & 1u)));
    }
  }
  return ~crc;
}

}  // namespace

Wal::Wal(std::filesystem::path path) : path_(std::move(path)) {
  fd_ = ::open(path_.c_str(), O_RDWR | O_CREAT | O_APPEND, 0644);
  if (fd_ < 0) {
    Fail("open wal");
  }
}

Wal::~Wal() {
  if (fd_ >= 0) {
    ::close(fd_);
  }
}

void Wal::Append(std::string_view record) {
  std::array<std::uint32_t, 2> header = {static_cast<std::uint32_t>(record.size()), Crc32(record)};
  std::string buf(kHeader, '\0');
  std::memcpy(buf.data(), header.data(), kHeader);
  buf.append(record);
  std::lock_guard<std::mutex> lock(mutex_);
  for (std::size_t done = 0; done < buf.size();) {
    ssize_t n = ::write(fd_, buf.data() + done, buf.size() - done);
    if (n < 0 && errno == EINTR) {
      continue;
    }
    if (n < 0) {
      Fail("write wal");
    }
    done += static_cast<std::size_t>(n);
  }
  if (::fdatasync(fd_) != 0) {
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
    if (header[0] > data.size() - off - kHeader) {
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
