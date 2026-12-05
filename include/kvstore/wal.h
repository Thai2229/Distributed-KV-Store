#pragma once

#include <cstddef>
#include <filesystem>
#include <mutex>
#include <string>
#include <string_view>
#include <vector>

namespace kvstore {

constexpr std::size_t kMaxRecordBytes = std::size_t{64} * 1024 * 1024;

// Write-ahead log. Record format: [u32 length][u32 crc32 of payload][payload].
// Append is thread-safe. Throws std::runtime_error on I/O failure.
class Wal {
 public:
  // Opens or creates the file, O_APPEND.
  explicit Wal(std::filesystem::path path);
  ~Wal();
  Wal(const Wal&) = delete;
  Wal& operator=(const Wal&) = delete;

  // Writes one record, then fdatasync before returning.
  void Append(std::string_view record);
  // Returns every valid record in order. Stops at the first torn or CRC-mismatched record and
  // truncates the file to the end of the last good record.
  std::vector<std::string> Replay();
  // Atomically replaces the file contents with exactly these records.
  void Rewrite(const std::vector<std::string>& records);

 private:
  std::filesystem::path path_;
  int fd_ = -1;
  std::mutex mutex_;
  bool failed_ = false;  // set after an unrecoverable I/O error; Append then always throws
};

}  // namespace kvstore
