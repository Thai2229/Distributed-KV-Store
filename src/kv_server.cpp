#include "kvstore/kv_server.h"

#include <stdexcept>
#include <utility>

namespace kvstore {

struct KvServer::Impl {
  ServerConfig config;
};

KvServer::KvServer(ServerConfig config) : impl_(new Impl{std::move(config)}) {}

KvServer::~KvServer() = default;

void KvServer::Start() { throw std::logic_error("KvServer::Start: not implemented"); }

void KvServer::Stop() {}

int KvServer::Port() const { throw std::logic_error("KvServer::Port: not implemented"); }

RaftNode& KvServer::Raft() { throw std::logic_error("KvServer::Raft: not implemented"); }

}  // namespace kvstore
