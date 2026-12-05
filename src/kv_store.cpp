#include "kvstore/kv_store.h"

#include <mutex>
#include <stdexcept>
#include <utility>

namespace kvstore {

void KvStore::Put(std::string key, std::string value) {
  std::unique_lock lock(mutex_);
  map_[std::move(key)] = std::move(value);
}

std::optional<std::string> KvStore::Get(const std::string& key) const {
  std::shared_lock lock(mutex_);
  auto it = map_.find(key);
  if (it == map_.end()) {
    return std::nullopt;
  }
  return it->second;
}

bool KvStore::Delete(const std::string& key) {
  std::unique_lock lock(mutex_);
  return map_.erase(key) > 0;
}

std::size_t KvStore::Size() const {
  std::shared_lock lock(mutex_);
  return map_.size();
}

std::string KvStore::Serialize() const { return {}; }

void KvStore::Restore(std::string_view) { throw std::runtime_error("not implemented"); }

}  // namespace kvstore
