#include "kvstore/kv_client.h"

#include <grpcpp/grpcpp.h>

#include <algorithm>
#include <map>
#include <memory>
#include <mutex>
#include <stdexcept>
#include <thread>
#include <utility>

#include "kv.grpc.pb.h"

namespace kvstore {

struct KvClient::Impl {
  std::chrono::milliseconds rpc_timeout;
  std::chrono::milliseconds retry_deadline;
  std::mutex mutex;
  std::vector<std::string> endpoints;  // guarded by mutex
  std::string leader;                  // guarded by mutex; last endpoint that answered OK
  std::map<std::string, std::shared_ptr<v1::KvService::Stub>> stubs;  // guarded by mutex

  std::shared_ptr<v1::KvService::Stub> Stub(const std::string& endpoint) {
    std::lock_guard lock(mutex);
    auto& stub = stubs[endpoint];
    if (stub == nullptr) {
      stub =
          v1::KvService::NewStub(grpc::CreateChannel(endpoint, grpc::InsecureChannelCredentials()));
    }
    return stub;
  }

  // rpc(stub, ctx, resp) -> grpc::Status; fill(resp, result) copies an OK response into result.
  template <class Resp, class Rpc, class Fill>
  Result Call(Rpc rpc, Fill fill) {
    std::vector<std::string> list;
    std::size_t index = 0;
    {
      std::lock_guard lock(mutex);
      list = endpoints;
      auto known = std::find(list.begin(), list.end(), leader);
      if (known != list.end()) {
        index = static_cast<std::size_t>(known - list.begin());
      }
    }
    auto deadline = std::chrono::steady_clock::now() + retry_deadline;
    auto backoff = std::chrono::milliseconds(50);
    std::string last_error = "no attempt made";
    std::vector<std::string> tried;
    while (true) {
      std::string endpoint = list.at(index);
      if (std::find(tried.begin(), tried.end(), endpoint) == tried.end()) {
        tried.push_back(endpoint);
      }
      Resp resp;
      grpc::ClientContext ctx;
      ctx.set_deadline(std::chrono::system_clock::now() + rpc_timeout);
      grpc::Status status = rpc(*Stub(endpoint), ctx, resp);
      bool redirected = false;
      if (!status.ok()) {
        last_error = endpoint + ": " + status.error_message();
      } else if (resp.code() == v1::OK) {
        Result result;
        result.ok = true;
        fill(resp, result);
        std::lock_guard lock(mutex);
        leader = endpoint;
        return result;
      } else if (resp.code() == v1::INVALID_ARGUMENT) {
        Result result;
        result.error = endpoint + ": invalid argument";
        return result;
      } else if (resp.code() == v1::NOT_LEADER) {
        last_error = endpoint + ": not leader";
        const std::string& hint = resp.leader_address();
        if (!hint.empty() && hint != endpoint) {
          auto known = std::find(list.begin(), list.end(), hint);
          if (known == list.end()) {
            list.push_back(hint);
            std::lock_guard lock(mutex);
            if (std::find(endpoints.begin(), endpoints.end(), hint) == endpoints.end()) {
              endpoints.push_back(hint);
            }
            known = list.end() - 1;
          }
          index = static_cast<std::size_t>(known - list.begin());
          redirected = true;
        }
      } else {
        last_error = endpoint + ": timeout or unavailable";
      }
      if (!redirected) {
        index = (index + 1) % list.size();
      }
      auto now = std::chrono::steady_clock::now();
      if (now >= deadline) {
        break;
      }
      if (!redirected) {
        std::this_thread::sleep_for(std::min(
            backoff, std::chrono::duration_cast<std::chrono::milliseconds>(deadline - now)));
        backoff = std::min(backoff * 2, std::chrono::milliseconds(500));
      }
    }
    Result result;
    result.error = "request failed after retries; last error: " + last_error + "; endpoints tried:";
    for (const auto& endpoint : tried) {
      result.error += " " + endpoint;
    }
    return result;
  }
};

KvClient::KvClient(std::vector<std::string> endpoints, std::chrono::milliseconds rpc_timeout,
                   std::chrono::milliseconds retry_deadline)
    : impl_(std::make_unique<Impl>()) {
  if (endpoints.empty()) {
    throw std::invalid_argument("KvClient needs at least one endpoint");
  }
  impl_->rpc_timeout = rpc_timeout;
  impl_->retry_deadline = retry_deadline;
  impl_->endpoints = std::move(endpoints);
}
KvClient::~KvClient() = default;

// NOLINTNEXTLINE(bugprone-easily-swappable-parameters): (key, value)
KvClient::Result KvClient::Put(const std::string& key, const std::string& value) {
  v1::PutRequest request;
  request.set_key(key);
  request.set_value(value);
  return impl_->Call<v1::PutResponse>(
      [&](v1::KvService::Stub& stub, grpc::ClientContext& ctx, v1::PutResponse& resp) {
        return stub.Put(&ctx, request, &resp);
      },
      [](const v1::PutResponse&, Result&) {});
}

KvClient::Result KvClient::Get(const std::string& key) {
  v1::GetRequest request;
  request.set_key(key);
  return impl_->Call<v1::GetResponse>(
      [&](v1::KvService::Stub& stub, grpc::ClientContext& ctx, v1::GetResponse& resp) {
        return stub.Get(&ctx, request, &resp);
      },
      [](const v1::GetResponse& resp, Result& result) {
        result.found = resp.found();
        result.value = resp.value();
      });
}

KvClient::Result KvClient::Delete(const std::string& key) {
  v1::DeleteRequest request;
  request.set_key(key);
  return impl_->Call<v1::DeleteResponse>(
      [&](v1::KvService::Stub& stub, grpc::ClientContext& ctx, v1::DeleteResponse& resp) {
        return stub.Delete(&ctx, request, &resp);
      },
      [](const v1::DeleteResponse& resp, Result& result) { result.existed = resp.existed(); });
}

KvClient::StatusInfo KvClient::Status(const std::string& endpoint) {
  StatusInfo info;
  v1::StatusRequest request;
  v1::StatusResponse resp;
  grpc::ClientContext ctx;
  ctx.set_deadline(std::chrono::system_clock::now() + impl_->rpc_timeout);
  grpc::Status status = impl_->Stub(endpoint)->Status(&ctx, request, &resp);
  if (!status.ok() || resp.code() != v1::OK) {
    info.error = endpoint + ": " + status.error_message();
    if (status.ok()) {
      info.error = endpoint + ": node returned an error code";
    }
    return info;
  }
  info.ok = true;
  info.node_id = resp.node_id();
  info.role = resp.role();
  info.term = resp.term();
  info.leader_id = resp.leader_id();
  info.commit_index = resp.commit_index();
  info.last_log_index = resp.last_log_index();
  return info;
}

}  // namespace kvstore
