#include "kvstore/kv_client.h"

#include <stdexcept>
#include <utility>

namespace kvstore {

struct KvClient::Impl {};

// NOLINTNEXTLINE(performance-unnecessary-value-param): stub; real body stores the vector
KvClient::KvClient(std::vector<std::string> /*endpoints*/,
                   std::chrono::milliseconds /*rpc_timeout*/,
                   std::chrono::milliseconds /*retry_deadline*/) {
  throw std::logic_error("not implemented");
}
KvClient::~KvClient() = default;
KvClient::Result KvClient::Put(const std::string&, const std::string&) {
  throw std::logic_error("not implemented");
}
KvClient::Result KvClient::Get(const std::string&) { throw std::logic_error("not implemented"); }
KvClient::Result KvClient::Delete(const std::string&) { throw std::logic_error("not implemented"); }
KvClient::StatusInfo KvClient::Status(const std::string&) {
  throw std::logic_error("not implemented");
}

}  // namespace kvstore
