#pragma once

#include <google/protobuf/descriptor.h>
#include <google/protobuf/message.h>
#include <grpcpp/grpcpp.h>
#include <gtest/gtest.h>

#include <chrono>
#include <cstdint>
#include <map>
#include <memory>
#include <string>
#include <vector>

#include "kv.grpc.pb.h"

// The metrics of one Status reply, read through protobuf reflection so that the tests compile
// before StatusResponse has a `metrics` field and then fail with a clear message instead.
// Scalar uint64 fields land in `values`, repeated uint64 fields (histogram buckets) in `lists`.
struct MetricsView {
  bool rpc_ok = false;
  bool present = false;  // StatusResponse declares a `metrics` message field
  std::map<std::string, uint64_t> values;
  std::map<std::string, std::vector<uint64_t>> lists;

  std::string Hint() const {
    if (present) {
      return "";
    }
    return " (StatusResponse has no `metrics` field)";
  }
  uint64_t Get(const std::string& name) const {
    auto found = values.find(name);
    if (found == values.end()) {
      ADD_FAILURE() << "metric '" << name << "' is missing" << Hint();
      return 0;
    }
    return found->second;
  }
  const std::vector<uint64_t>& List(const std::string& name) const {
    static const std::vector<uint64_t> kEmpty;
    auto found = lists.find(name);
    if (found == lists.end()) {
      ADD_FAILURE() << "histogram '" << name << "' is missing" << Hint();
      return kEmpty;
    }
    return found->second;
  }
  uint64_t Sum(const std::string& name) const {
    uint64_t total = 0;
    for (uint64_t count : List(name)) {
      total += count;
    }
    return total;
  }
};

inline MetricsView ViewOf(const kvstore::v1::StatusResponse& response) {
  namespace pb = google::protobuf;
  MetricsView view;
  view.rpc_ok = true;
  const pb::FieldDescriptor* field = response.GetDescriptor()->FindFieldByName("metrics");
  if (field == nullptr || field->cpp_type() != pb::FieldDescriptor::CPPTYPE_MESSAGE) {
    return view;
  }
  view.present = true;
  const pb::Message& metrics = response.GetReflection()->GetMessage(response, field);
  const pb::Reflection* reflection = metrics.GetReflection();
  for (int i = 0; i < metrics.GetDescriptor()->field_count(); ++i) {
    const pb::FieldDescriptor* f = metrics.GetDescriptor()->field(i);
    if (f->cpp_type() != pb::FieldDescriptor::CPPTYPE_UINT64) {
      continue;
    }
    if (f->is_repeated()) {
      std::vector<uint64_t>& list = view.lists[f->name()];
      for (int n = 0; n < reflection->FieldSize(metrics, f); ++n) {
        list.push_back(reflection->GetRepeatedUInt64(metrics, f, n));
      }
    } else {
      view.values[f->name()] = reflection->GetUInt64(metrics, f);
    }
  }
  return view;
}

inline MetricsView FetchMetrics(const std::string& addr) {
  auto stub = kvstore::v1::KvService::NewStub(
      grpc::CreateChannel(addr, grpc::InsecureChannelCredentials()));
  grpc::ClientContext ctx;
  ctx.set_deadline(std::chrono::system_clock::now() + std::chrono::seconds(10));
  kvstore::v1::StatusResponse response;
  if (!stub->Status(&ctx, kvstore::v1::StatusRequest(), &response).ok()) {
    return {};
  }
  return ViewOf(response);
}

constexpr int kRpcFailed = -1;

// Raw KvService calls: the response code, or kRpcFailed when the gRPC call itself failed.
// NOLINTNEXTLINE(bugprone-easily-swappable-parameters): test helper, (addr, key, value)
inline int PutCode(const std::string& addr, const std::string& key, const std::string& value) {
  auto stub = kvstore::v1::KvService::NewStub(
      grpc::CreateChannel(addr, grpc::InsecureChannelCredentials()));
  grpc::ClientContext ctx;
  ctx.set_deadline(std::chrono::system_clock::now() + std::chrono::seconds(10));
  kvstore::v1::PutRequest request;
  request.set_key(key);
  request.set_value(value);
  kvstore::v1::PutResponse response;
  if (!stub->Put(&ctx, request, &response).ok()) {
    return kRpcFailed;
  }
  return static_cast<int>(response.code());
}

inline int GetCode(const std::string& addr, const std::string& key) {
  auto stub = kvstore::v1::KvService::NewStub(
      grpc::CreateChannel(addr, grpc::InsecureChannelCredentials()));
  grpc::ClientContext ctx;
  ctx.set_deadline(std::chrono::system_clock::now() + std::chrono::seconds(10));
  kvstore::v1::GetRequest request;
  request.set_key(key);
  kvstore::v1::GetResponse response;
  if (!stub->Get(&ctx, request, &response).ok()) {
    return kRpcFailed;
  }
  return static_cast<int>(response.code());
}

inline int DeleteCode(const std::string& addr, const std::string& key) {
  auto stub = kvstore::v1::KvService::NewStub(
      grpc::CreateChannel(addr, grpc::InsecureChannelCredentials()));
  grpc::ClientContext ctx;
  ctx.set_deadline(std::chrono::system_clock::now() + std::chrono::seconds(10));
  kvstore::v1::DeleteRequest request;
  request.set_key(key);
  kvstore::v1::DeleteResponse response;
  if (!stub->Delete(&ctx, request, &response).ok()) {
    return kRpcFailed;
  }
  return static_cast<int>(response.code());
}
