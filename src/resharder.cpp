#include "kvstore/resharder.h"

#include <utility>

namespace kvstore {

struct GrpcAdminClient::Impl {};

GrpcAdminClient::GrpcAdminClient(std::string, std::chrono::milliseconds) {}
GrpcAdminClient::~GrpcAdminClient() = default;

v1::SlotAdminResponse GrpcAdminClient::SlotAdmin(const std::string&, const v1::SlotAdminRequest&) {
  v1::SlotAdminResponse response;
  response.set_code(v1::UNAVAILABLE);
  return response;
}
v1::ScanSlotResponse GrpcAdminClient::ScanSlot(const std::string&, const v1::ScanSlotRequest&) {
  v1::ScanSlotResponse response;
  response.set_code(v1::UNAVAILABLE);
  return response;
}
v1::SlotChecksumResponse GrpcAdminClient::SlotChecksum(const std::string&,
                                                       const v1::SlotChecksumRequest&) {
  v1::SlotChecksumResponse response;
  response.set_code(v1::UNAVAILABLE);
  return response;
}
v1::ImportBatchResponse GrpcAdminClient::ImportBatch(const std::string&,
                                                     const v1::ImportBatchRequest&) {
  v1::ImportBatchResponse response;
  response.set_code(v1::UNAVAILABLE);
  return response;
}
v1::GetSlotMapResponse GrpcAdminClient::GetSlotMap(const std::string&) {
  v1::GetSlotMapResponse response;
  response.set_code(v1::UNAVAILABLE);
  return response;
}

Resharder::Resharder(ShardMap map, AdminClient& client, ReshardConfig config)
    : map_(std::move(map)), client_(client), config_(std::move(config)) {}

Resharder::Result Resharder::Run(Mode, const std::vector<uint32_t>&, uint32_t, uint32_t) {
  return Result{false, "not implemented"};
}

}  // namespace kvstore
