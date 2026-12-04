#pragma once

#include <cstddef>
#include <optional>
#include <shared_mutex>
#include <string>
#include <unordered_map>

namespace kvstore {

class KvStore {
 public:
  void Put(std::string key, std::string value);
  std::optional<std::string> Get(const std::string& key) const;
  // Returns true if the key existed.
  bool Delete(const std::string& key);
  std::size_t Size() const;

 private:
  mutable std::shared_mutex mutex_;
  std::unordered_map<std::string, std::string> map_;
};

}  // namespace kvstore
