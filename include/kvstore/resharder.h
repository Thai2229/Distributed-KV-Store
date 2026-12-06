#pragma once

#include <chrono>
#include <cstdint>
#include <functional>
#include <map>
#include <memory>
#include <string>
#include <vector>

#include "kv.pb.h"
#include "kvstore/shard_map.h"

namespace kvstore {

// One admin call to exactly one node. A call that failed or timed out has code UNAVAILABLE or
// TIMEOUT (it may still have been applied); a refused token has code INVALID_ARGUMENT. Calls may
// come from the Resharder's thread only.
class AdminClient {
 public:
  virtual ~AdminClient() = default;
  virtual v1::SlotAdminResponse SlotAdmin(const std::string& endpoint,
                                          const v1::SlotAdminRequest& request) = 0;
  virtual v1::ScanSlotResponse ScanSlot(const std::string& endpoint,
                                        const v1::ScanSlotRequest& request) = 0;
  virtual v1::SlotChecksumResponse SlotChecksum(const std::string& endpoint,
                                                const v1::SlotChecksumRequest& request) = 0;
  virtual v1::ImportBatchResponse ImportBatch(const std::string& endpoint,
                                              const v1::ImportBatchRequest& request) = 0;
  // Unauthenticated, local read of one replica's table (KvService::GetSlotMap).
  virtual v1::GetSlotMapResponse GetSlotMap(const std::string& endpoint) = 0;
};

// gRPC implementation. The token goes into the `x-admin-token` metadata of admin calls only and is
// never logged or put in an error. DEADLINE_EXCEEDED maps to TIMEOUT, PERMISSION_DENIED to
// INVALID_ARGUMENT, every other transport failure to UNAVAILABLE.
class GrpcAdminClient : public AdminClient {
 public:
  GrpcAdminClient(std::string token, std::chrono::milliseconds rpc_timeout);
  ~GrpcAdminClient() override;
  GrpcAdminClient(const GrpcAdminClient&) = delete;
  GrpcAdminClient& operator=(const GrpcAdminClient&) = delete;
  v1::SlotAdminResponse SlotAdmin(const std::string& endpoint,
                                  const v1::SlotAdminRequest& request) override;
  v1::ScanSlotResponse ScanSlot(const std::string& endpoint,
                                const v1::ScanSlotRequest& request) override;
  v1::SlotChecksumResponse SlotChecksum(const std::string& endpoint,
                                        const v1::SlotChecksumRequest& request) override;
  v1::ImportBatchResponse ImportBatch(const std::string& endpoint,
                                      const v1::ImportBatchRequest& request) override;
  v1::GetSlotMapResponse GetSlotMap(const std::string& endpoint) override;

 private:
  struct Impl;
  std::unique_ptr<Impl> impl_;
};

struct ReshardConfig {
  // Per admin call: tries over the shard's endpoints (NOT_LEADER hints, TIMEOUT, UNAVAILABLE),
  // sleeping backoff_min doubling up to backoff_max between failed tries.
  int max_attempts = 12;
  std::chrono::milliseconds backoff_min{50};
  std::chrono::milliseconds backoff_max{1000};
  uint32_t page_bytes = 262144;  // ScanSlot max_bytes
  // Bounds on what a (possibly hostile or confused) source may make the copy do. A page may exceed
  // page_bytes by one entry (about 1 MiB); more is refused. Empty pages that are not the last count
  // too: more than 8 in a row abort the move.
  uint64_t max_pages = 1000000;
  uint64_t max_bytes = uint64_t{1} << 36;
  // Wall clock for one Run. Past it a move that has not reached the handoff is rolled back (the
  // rollback itself is not cut short) and one that has stops where it is, to be resumed.
  std::chrono::milliseconds deadline{3600000};
  // One human readable line per event, never containing the token.
  std::function<void(const std::string&)> progress;
  // Test hook: called after a protocol step completed ("import-begin", "export-begin",
  // "copy-page", "copy", "verify", "handoff", "import-commit", "purge") and after "abort-source"
  // and "abort-target" of a rollback. An exception it throws propagates out of Run (a simulated
  // crash).
  std::function<void(const std::string& step, uint32_t slot)> after_step;
};

// Moves slots between two shards, one slot at a time (see docs/ARCHITECTURE.md, "Resharding").
//
// The coordinator keeps no state: every decision is re-derived from the slot tables of both
// shards (GetSlotMap of all replicas, merged to the most advanced state) and from the authoritative
// slot_state each admin reply carries, so a crashed run is continued by Run(kResume) and undone by
// Run(kAbort) from any process.
//
// Only ONE coordinator may run at a time. Aborts consume the attempted ver, so the late commands of
// an aborted attempt never apply, but two live coordinators could still abort each other's moves or
// race the point of no return; the tables do not identify the coordinator. kMove refuses to start
// when either shard shows a move in progress for the slot.
class Resharder {
 public:
  enum class Mode : uint8_t {
    kMove,    // start a new move; refuses if either shard shows one in progress
    kResume,  // continue (or start) the move; rolls back and restarts an inconsistent attempt
    kAbort    // roll back an unfinished move; refuses after the point of no return (HANDOFF)
  };
  struct Result {
    bool ok = false;
    std::string error;
    // One line for the operator on failure: "rolled back cleanly ...", "state unknown, run
    // --resume ..." or "past the point of no return, run --resume ...". Empty when nothing changed.
    std::string note;
  };

  Resharder(ShardMap map, AdminClient& client, ReshardConfig config = {});

  // Slots are validated first (each < 256, none duplicated, from != to, both shards in the map);
  // slots are processed in the given order and processing stops at the first failure.
  Result Run(Mode mode, const std::vector<uint32_t>& slots, uint32_t from, uint32_t to);

 private:
  ShardMap map_;
  AdminClient& client_;
  ReshardConfig config_;
  std::map<uint32_t, std::string> leader_;  // last endpoint that answered per shard
};

}  // namespace kvstore
