#include "kvstore/snapshot_file.h"

namespace kvstore {

void WriteSnapshotFile(const std::filesystem::path&, std::uint64_t, std::uint64_t,
                       std::string_view) {}

std::optional<SnapshotFile> ReadSnapshotFile(const std::filesystem::path&) { return std::nullopt; }

}  // namespace kvstore
