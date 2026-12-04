#include "kvstore/durable_kv_store.h"

#include <cstdint>
#include <cstring>
#include <string_view>

namespace kvstore {

namespace {

std::string Encode(char op, const std::string& key, const std::string& value) {
  auto key_len = static_cast<std::uint32_t>(key.size());
  std::string rec(1, op);
  rec.append(reinterpret_cast<const char*>(&key_len), sizeof(key_len));
  rec.append(key);
  rec.append(value);
  return rec;
}

}  // namespace

DurableKvStore::DurableKvStore(std::filesystem::path wal_path) : wal_(std::move(wal_path)) {
  for (const std::string& rec : wal_.Replay()) {
    std::uint32_t key_len = 0;
    if (rec.size() < 1 + sizeof(key_len) || (rec[0] != 'P' && rec[0] != 'D')) {
      continue;
    }
    std::memcpy(&key_len, rec.data() + 1, sizeof(key_len));
    if (key_len > rec.size() - 1 - sizeof(key_len)) {
      continue;
    }
    std::string key = rec.substr(1 + sizeof(key_len), key_len);
    if (rec[0] == 'D') {
      store_.Delete(key);
    } else {
      store_.Put(std::move(key), rec.substr(1 + sizeof(key_len) + key_len));
    }
  }
}

void DurableKvStore::Put(std::string key, std::string value) {
  std::lock_guard<std::mutex> lock(write_mutex_);
  wal_.Append(Encode('P', key, value));
  store_.Put(std::move(key), std::move(value));
}

std::optional<std::string> DurableKvStore::Get(const std::string& key) const {
  return store_.Get(key);
}

bool DurableKvStore::Delete(const std::string& key) {
  std::lock_guard<std::mutex> lock(write_mutex_);
  wal_.Append(Encode('D', key, ""));
  return store_.Delete(key);
}

std::size_t DurableKvStore::Size() const { return store_.Size(); }

}  // namespace kvstore
