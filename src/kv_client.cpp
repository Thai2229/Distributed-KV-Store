#include "kvstore/kv_client.h"

#include <grpcpp/grpcpp.h>

#include <algorithm>
#include <array>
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
  std::size_t initial_endpoints = 0;
  std::string leader;  // guarded by mutex; last endpoint that answered OK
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
    bool retried = false;
    bool maybe_applied = false;  // last attempt may have reached a server
    std::size_t consecutive_redirects = 0;
    std::size_t failures_in_pass = 0;
    while (true) {
      if (maybe_applied) {
        retried = true;
        maybe_applied = false;
      }
      std::string endpoint = list.at(index);
      if (std::find(tried.begin(), tried.end(), endpoint) == tried.end()) {
        tried.push_back(endpoint);
      }
      Resp resp;
      grpc::ClientContext ctx;
      auto remaining = std::chrono::duration_cast<std::chrono::milliseconds>(
          deadline - std::chrono::steady_clock::now());
      ctx.set_deadline(std::chrono::system_clock::now() +
                       std::max(std::min(rpc_timeout, remaining), std::chrono::milliseconds(1)));
      grpc::Status status = rpc(*Stub(endpoint), ctx, resp);
      bool redirected = false;
      bool sleep_first = false;
      if (!status.ok()) {
        last_error = endpoint + ": " + status.error_message();
        maybe_applied = status.error_code() == grpc::StatusCode::DEADLINE_EXCEEDED;
        std::lock_guard lock(mutex);
        if (leader == endpoint) {
          leader.clear();
        }
      } else if (resp.code() == v1::OK) {
        Result result;
        result.ok = true;
        result.retried = retried;
        fill(resp, result);
        std::lock_guard lock(mutex);
        leader = endpoint;
        return result;
      } else if (resp.code() == v1::INVALID_ARGUMENT) {
        Result result;
        result.error = endpoint + ": invalid argument";
        return result;
      } else if (resp.code() == v1::WRONG_SHARD) {
        Result result;
        result.retried = retried;
        result.wrong_shard = true;
        result.owner_shard = resp.owner_shard();
        result.owner_ver = resp.owner_ver();
        result.error = endpoint +
                       ": wrong shard: this node does not own the key; check that the client's "
                       "shard map matches the cluster";
        return result;
      } else if (resp.code() == v1::MIGRATING) {
        // Definite non-application: stay on this endpoint and wait for the move to finish.
        last_error = endpoint + ": slot is migrating";
        redirected = true;
        sleep_first = true;
      } else if (resp.code() == v1::NOT_LEADER) {
        last_error = endpoint + ": not leader";
        const std::string& hint = resp.leader_address();
        // Hints are trusted (same trust domain); a hostile server could steer the client.
        // The list grows by at most 16 hinted endpoints, further hints are ignored.
        auto known = std::find(list.begin(), list.end(), hint);
        if (!hint.empty() && hint != endpoint &&
            (known != list.end() || list.size() < initial_endpoints + 16)) {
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
          ++consecutive_redirects;
          // 2nd+ redirect or an already tried target: back off, else mutual redirects spin.
          sleep_first = consecutive_redirects >= 2 ||
                        std::find(tried.begin(), tried.end(), hint) != tried.end();
        }
      } else {
        last_error = endpoint + ": timeout or unavailable";
        maybe_applied = true;
      }
      if (!redirected) {
        consecutive_redirects = 0;
        index = (index + 1) % list.size();
        ++failures_in_pass;
        if (failures_in_pass >= list.size()) {
          failures_in_pass = 0;
          sleep_first = true;
        }
      }
      auto now = std::chrono::steady_clock::now();
      if (now >= deadline) {
        break;
      }
      if (sleep_first) {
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
  impl_->initial_endpoints = impl_->endpoints.size();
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

KvClient::SlotMapInfo KvClient::GetSlotMap(const std::string& endpoint) {
  SlotMapInfo info;
  v1::GetSlotMapRequest request;
  v1::GetSlotMapResponse resp;
  grpc::ClientContext ctx;
  ctx.set_deadline(std::chrono::system_clock::now() + impl_->rpc_timeout);
  grpc::Status status = impl_->Stub(endpoint)->GetSlotMap(&ctx, request, &resp);
  if (!status.ok() || resp.code() != v1::OK || resp.slots_size() != 256) {
    info.error = endpoint + ": no usable slot map";
    return info;
  }
  info.ok = true;
  for (const auto& slot : resp.slots()) {
    info.owner.push_back(slot.owner());
    info.ver.push_back(slot.ver());
  }
  return info;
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
  info.shard_id = resp.shard_id();
  info.shard_count = resp.shard_count();
  // Reflection keeps this in step with the proto: a repeated field is a histogram's buckets.
  constexpr std::array<const char*, 6> kBounds = {"1000",   "5000",   "20000",
                                                  "100000", "500000", "inf"};
  const auto* descriptor = v1::Metrics::descriptor();
  const auto* reflection = v1::Metrics::GetReflection();
  const v1::Metrics& metrics = resp.metrics();
  for (int n = 0; n < descriptor->field_count(); ++n) {
    const auto* field = descriptor->field(n);
    if (!field->is_repeated()) {
      info.metrics.emplace_back(field->name(), reflection->GetUInt64(metrics, field));
      continue;
    }
    std::string op = field->name().substr(0, field->name().find("_latency"));
    for (int bucket = 0; bucket < static_cast<int>(kBounds.size()); ++bucket) {
      uint64_t count = 0;
      if (bucket < reflection->FieldSize(metrics, field)) {
        count = reflection->GetRepeatedUInt64(metrics, field, bucket);
      }
      info.metrics.emplace_back(
          op + "_latency_us_le_" + kBounds.at(static_cast<std::size_t>(bucket)), count);
    }
  }
  return info;
}

}  // namespace kvstore
