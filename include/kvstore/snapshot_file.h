#pragma once

#include <cstdint>
#include <filesystem>
#include <optional>
#include <string>
#include <string_view>

namespace kvstore {

// File layout: [magic "KVSN"][u32 version=1][u64 last_index][u64 last_term][u64 data_len]
// [u32 crc32 of the 28 header bytes before it followed by data] then data (little endian). Written
// to path + ".tmp", fdatasync'd, renamed.
constexpr std::uint64_t kMaxSnapshotBytes = std::uint64_t{256} << 20;

struct SnapshotFile {
  std::uint64_t last_index;
  std::uint64_t last_term;
  std::string data;
};

void WriteSnapshotFile(const std::filesystem::path& path, std::uint64_t last_index,
                       std::uint64_t last_term, std::string_view data);

// nullopt if the file does not exist. Throws std::runtime_error if it is corrupt.
std::optional<SnapshotFile> ReadSnapshotFile(const std::filesystem::path& path);

}  // namespace kvstore
