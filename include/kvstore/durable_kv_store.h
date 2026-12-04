#pragma once

#include <cstddef>
#include <filesystem>
#include <mutex>
#include <optional>
#include <string>

#include "kvstore/kv_store.h"
#include "kvstore/wal.h"

namespace kvstore {

// KvStore backed by a Wal. The constructor replays the log into memory.
class DurableKvStore {
 public:
  explicit DurableKvStore(std::filesystem::path wal_path);
  // Logs (durably) then applies.
  void Put(std::string key, std::string value);
  std::optional<std::string> Get(const std::string& key) const;
  // Always logs the delete. Returns true if the key existed.
  bool Delete(const std::string& key);
  std::size_t Size() const;

 private:
  std::mutex write_mutex_;  // keeps log order equal to apply order
  Wal wal_;
  KvStore store_;
};

}  // namespace kvstore
