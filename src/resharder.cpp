#include "kvstore/resharder.h"

#include <grpcpp/grpcpp.h>

#include <algorithm>
#include <chrono>
#include <mutex>
#include <optional>
#include <set>
#include <stdexcept>
#include <thread>
#include <utility>

#include "kv.grpc.pb.h"

namespace kvstore {

struct GrpcAdminClient::Impl {
  std::string token;
  std::chrono::milliseconds rpc_timeout;
  std::mutex mutex;
  std::map<std::string, std::shared_ptr<grpc::Channel>> channels;  // guarded by mutex

  std::shared_ptr<grpc::Channel> Channel(const std::string& endpoint) {
    std::lock_guard lock(mutex);
    auto& channel = channels[endpoint];
    if (channel == nullptr) {
      // Never through http(s)_proxy: the token and the slot data must go straight to the node.
      grpc::ChannelArguments args;
      args.SetInt(GRPC_ARG_ENABLE_HTTP_PROXY, 0);
      channel = grpc::CreateCustomChannel(endpoint, grpc::InsecureChannelCredentials(), args);
    }
    return channel;
  }

  template <class Req, class Resp, class Rpc>
  Resp Call(const std::string& endpoint, const Req& request, Rpc rpc) {
    grpc::ClientContext ctx;
    ctx.set_deadline(std::chrono::system_clock::now() + rpc_timeout);
    ctx.AddMetadata("x-admin-token", token);
    auto stub = v1::AdminService::NewStub(Channel(endpoint));
    Resp response;
    grpc::Status status = rpc(*stub, &ctx, request, &response);
    if (!status.ok()) {
      response.Clear();
      response.set_code(v1::UNAVAILABLE);
      if (status.error_code() == grpc::StatusCode::DEADLINE_EXCEEDED) {
        response.set_code(v1::TIMEOUT);
      }
      if (status.error_code() == grpc::StatusCode::PERMISSION_DENIED ||
          status.error_code() == grpc::StatusCode::UNAUTHENTICATED) {
        response.set_code(v1::INVALID_ARGUMENT);
      }
    }
    return response;
  }
};

GrpcAdminClient::GrpcAdminClient(std::string token, std::chrono::milliseconds rpc_timeout)
    : impl_(std::make_unique<Impl>()) {
  impl_->token = std::move(token);
  impl_->rpc_timeout = rpc_timeout;
}
GrpcAdminClient::~GrpcAdminClient() = default;

v1::SlotAdminResponse GrpcAdminClient::SlotAdmin(const std::string& endpoint,
                                                 const v1::SlotAdminRequest& request) {
  return impl_->Call<v1::SlotAdminRequest, v1::SlotAdminResponse>(
      endpoint, request, [](auto& stub, auto* ctx, const auto& req, auto* resp) {
        return stub.SlotAdmin(ctx, req, resp);
      });
}

v1::ScanSlotResponse GrpcAdminClient::ScanSlot(const std::string& endpoint,
                                               const v1::ScanSlotRequest& request) {
  return impl_->Call<v1::ScanSlotRequest, v1::ScanSlotResponse>(
      endpoint, request, [](auto& stub, auto* ctx, const auto& req, auto* resp) {
        return stub.ScanSlot(ctx, req, resp);
      });
}

v1::SlotChecksumResponse GrpcAdminClient::SlotChecksum(const std::string& endpoint,
                                                       const v1::SlotChecksumRequest& request) {
  return impl_->Call<v1::SlotChecksumRequest, v1::SlotChecksumResponse>(
      endpoint, request, [](auto& stub, auto* ctx, const auto& req, auto* resp) {
        return stub.SlotChecksum(ctx, req, resp);
      });
}

v1::ImportBatchResponse GrpcAdminClient::ImportBatch(const std::string& endpoint,
                                                     const v1::ImportBatchRequest& request) {
  return impl_->Call<v1::ImportBatchRequest, v1::ImportBatchResponse>(
      endpoint, request, [](auto& stub, auto* ctx, const auto& req, auto* resp) {
        return stub.ImportBatch(ctx, req, resp);
      });
}

v1::GetSlotMapResponse GrpcAdminClient::GetSlotMap(const std::string& endpoint) {
  grpc::ClientContext ctx;
  ctx.set_deadline(std::chrono::system_clock::now() + impl_->rpc_timeout);
  auto stub = v1::KvService::NewStub(impl_->Channel(endpoint));
  v1::GetSlotMapResponse response;
  grpc::Status status = stub->GetSlotMap(&ctx, v1::GetSlotMapRequest(), &response);
  if (!status.ok()) {
    response.Clear();
    response.set_code(v1::UNAVAILABLE);
  }
  return response;
}

namespace {

// Failure of one move that the coordinator reports; the message is shown to the operator.
enum class Note : uint8_t { kNone, kRolledBack, kUnknown, kForward };

struct MoveError : std::runtime_error {
  explicit MoveError(const std::string& message, Note note_in = Note::kNone)
      : std::runtime_error(message), note(note_in) {}
  Note note;
};

// The server caps vers at this; a larger one in a reply is a lie or a bug.
constexpr uint64_t kMaxVer = uint64_t{1} << 40;
// The source may make a gap of at most this many vers be consumed by catch-up.
constexpr uint64_t kMaxCatchUp = 8;
constexpr int kMaxEmptyPages = 8;
// ScanSlot pages may exceed page_bytes by one entry: a key plus a value plus framing.
constexpr uint64_t kPageSlack = (uint64_t{1} << 20) + 2048;

std::string NoteText(Note note) {
  switch (note) {
    case Note::kRolledBack:
      return "rolled back cleanly: both shards serve the slot as before";
    case Note::kUnknown:
      return "state unknown: check both shards, then run kvctl reshard --resume (or --abort)";
    case Note::kForward:
      return "past the point of no return: run kvctl reshard --resume";
    default:
      return "";
  }
}

bool Is(const v1::SlotEntry& entry, v1::SlotStateCode state, uint64_t ver) {
  return entry.state() == state && entry.ver() == ver;
}

// Position of a state inside one ver of a slot's history on one shard; a replica that lags shows an
// earlier (ver, rank) than the leader, never a later one. Owned(v) -> Exporting(v) ->
// HandedOff(v+1)
// -> NotOwned(v+1) -> Importing(v+1) -> Owned(v+2), and aborts and commits move to ver + 1.
int Rank(v1::SlotStateCode state) {
  switch (state) {
    case v1::SLOT_EXPORTING:
    case v1::SLOT_NOT_OWNED:
      return 1;
    case v1::SLOT_IMPORTING:
      return 2;
    default:
      return 0;
  }
}

bool Ahead(const v1::SlotEntry& a, const v1::SlotEntry& b) {
  if (a.ver() != b.ver()) {
    return a.ver() > b.ver();
  }
  return Rank(a.state()) > Rank(b.state());
}

// What one admin command taught the coordinator about the slot on that shard.
struct Seen {
  bool reply =
      false;  // entry is the slot_state of an OK reply: the state at the entry's log position
  bool known = false;  // entry is valid; without reply it came from re-reading the replicas' tables
  v1::SlotEntry entry;
};

class Mover {
 public:
  Mover(const ShardMap& map, AdminClient& client, const ReshardConfig& config,
        std::map<uint32_t, std::string>& leader)
      : map_(map),
        client_(client),
        config_(config),
        leader_(leader),
        start_(std::chrono::steady_clock::now()) {}

  void MoveSlot(Resharder::Mode mode, uint32_t slot, uint32_t from, uint32_t to) {
    if (mode == Resharder::Mode::kAbort) {
      AbortMove(slot, from, to);
      return;
    }
    for (int round = 0; round < 3; ++round) {
      v1::SlotEntry s = ReadSlot(from, slot);
      v1::SlotEntry t = ReadSlot(to, slot);
      if (Step(mode, slot, from, to, s, t)) {
        return;
      }
    }
    throw MoveError("could not settle the slot after rolling back an inconsistent attempt");
  }

 private:
  enum Stage : uint8_t { kImportBegin, kExportBegin, kCopy };

  void Log(uint32_t slot, const std::string& text) const {
    if (config_.progress) {
      config_.progress("slot " + std::to_string(slot) + ": " + text);
    }
  }
  void Hook(const std::string& step, uint32_t slot) const {
    if (config_.after_step) {
      config_.after_step(step, slot);
    }
  }
  void Sleep(std::chrono::milliseconds& backoff) const {
    std::this_thread::sleep_for(backoff);
    backoff = std::min(backoff * 2, config_.backoff_max);
  }
  static std::string Shard(uint32_t shard) { return "shard " + std::to_string(shard); }

  static std::string InProgress(uint32_t slot) {
    return "a move of slot " + std::to_string(slot) +
           " is in progress; use --resume to continue it or --abort to undo it";
  }

  // One decision from the tables. Returns true when the slot is finished, false to re-read after a
  // rollback of an inconsistent attempt.
  bool Step(Resharder::Mode mode, uint32_t slot, uint32_t from, uint32_t to, const v1::SlotEntry& s,
            const v1::SlotEntry& t) {
    bool resume = mode == Resharder::Mode::kResume;
    switch (s.state()) {
      case v1::SLOT_HANDED_OFF:
        if (s.peer() != to) {
          throw MoveError(Shard(from) + " handed the slot off to " + Shard(s.peer()));
        }
        if (!resume) {
          throw MoveError(InProgress(slot));
        }
        Log(slot, "resuming after the handoff (ver " + std::to_string(s.ver()) + ")");
        Finish(slot, from, to, s.ver(), t.state() == v1::SLOT_IMPORTING);
        return true;
      case v1::SLOT_EXPORTING:
        return StepExporting(resume, slot, from, to, s, t);
      case v1::SLOT_OWNED:
        return StepOwned(resume, slot, from, to, s, t);
      case v1::SLOT_NOT_OWNED:
        if (resume && t.state() == v1::SLOT_OWNED && t.owner() == to) {
          Log(slot, "already moved to " + Shard(to));
          return true;
        }
        throw MoveError(Shard(from) + " does not own the slot");
      default:
        throw MoveError(Shard(from) + " cannot give up the slot in its current state");
    }
  }

  bool StepExporting(bool resume, uint32_t slot, uint32_t from, uint32_t to, const v1::SlotEntry& s,
                     const v1::SlotEntry& t) {
    if (s.peer() != to) {
      throw MoveError(Shard(from) + " is exporting the slot to " + Shard(s.peer()));
    }
    if (!resume) {
      throw MoveError(InProgress(slot));
    }
    uint64_t p = s.ver() + 1;
    if (t.state() == v1::SLOT_IMPORTING && t.peer() != from) {
      throw MoveError(Shard(to) + " is importing the slot from " + Shard(t.peer()));
    }
    if (t.state() == v1::SLOT_IMPORTING && t.ver() + 1 == p) {
      Log(slot, "resuming the copy (ver " + std::to_string(p) + ")");
      Drive(slot, from, to, p, kCopy);
      return true;
    }
    Log(slot, "the attempt at ver " + std::to_string(p) + " is inconsistent, rolling it back");
    Rollback(slot, from, to, p, "inconsistent attempt");
    return false;
  }

  bool StepOwned(bool resume, uint32_t slot, uint32_t from, uint32_t to, const v1::SlotEntry& s,
                 const v1::SlotEntry& t) {
    uint64_t p = s.ver() + 1;
    if (t.state() == v1::SLOT_IMPORTING) {
      if (t.peer() != from) {
        throw MoveError(Shard(to) + " is importing the slot from " + Shard(t.peer()));
      }
      if (!resume) {
        throw MoveError(InProgress(slot));
      }
      if (t.ver() + 1 == p) {
        Log(slot, "resuming after import-begin (ver " + std::to_string(p) + ")");
        Drive(slot, from, to, p, kExportBegin);
        return true;
      }
      Log(slot, "the import at ver " + std::to_string(t.ver() + 1) + " is stale, aborting it");
      AbortSource(slot, from, to, t.ver() + 1);
      AbortTarget(slot, to, t.ver() + 1);
      return false;
    }
    if (t.state() != v1::SLOT_NOT_OWNED) {
      throw MoveError(Shard(to) + " is not idle for this slot (it owns it or is moving it)");
    }
    // IMPORT_BEGIN accepts any ver above the target's, EXPORT_BEGIN exactly the source's ver + 1.
    // A target that consumed vers in aborts the source never saw (the source was not yet exporting)
    // is ahead: the source consumes the same vers with a short EXPORT_BEGIN + EXPORT_ABORT, which
    // freezes writes to the slot only for that moment.
    if (t.ver() > s.ver() && t.ver() - s.ver() > kMaxCatchUp) {
      throw MoveError(Shard(to) + " is at ver " + std::to_string(t.ver()) + ", more than " +
                      std::to_string(kMaxCatchUp) + " ahead of " + Shard(from) + " (ver " +
                      std::to_string(s.ver()) + "); refusing to catch up, check the tables");
    }
    for (uint64_t ver = s.ver(); ver < t.ver(); ++ver) {
      Log(slot, "catching up the source's ver " + std::to_string(ver) + " to the target's");
      Seen begin = Admin(from, v1::SLOT_CMD_EXPORT_BEGIN, slot, to, ver + 1);
      if (!begin.known || !Is(begin.entry, v1::SLOT_EXPORTING, ver)) {
        throw MoveError("EXPORT_BEGIN on " + Shard(from) + " was not confirmed; use --abort");
      }
      AbortSource(slot, from, to, ver + 1);
    }
    p = std::max(p, t.ver() + 1);
    Log(slot, "moving " + Shard(from) + " -> " + Shard(to) + " at ver " + std::to_string(p));
    Drive(slot, from, to, p, kImportBegin);
    return true;
  }

  // ---- rpc helpers ----

  // Calls `call(endpoint)` on the shard's nodes until a reply with a final code arrives: follows
  // NOT_LEADER hints that name a node of the shard (a hint is never trusted beyond the --shards
  // spec, the token goes only to listed nodes) and retries TIMEOUT/UNAVAILABLE with backoff.
  // False if max_attempts calls gave no final reply.
  template <class Resp, class Call>
  bool Rpc(uint32_t shard, Call call, Resp& out) {
    const std::vector<std::string>& endpoints = map_.Endpoints(shard);
    std::string target = leader_[shard];
    std::size_t next = 0;
    int redirects = 0;
    auto backoff = config_.backoff_min;
    for (int attempt = 0; attempt < config_.max_attempts; ++attempt) {
      CheckDeadline();
      if (target.empty()) {
        target = endpoints[next % endpoints.size()];
        ++next;
      }
      out = call(target);
      if (out.code() == v1::NOT_LEADER) {
        const std::string& hint = out.leader_address();
        bool listed = hint != target &&
                      std::find(endpoints.begin(), endpoints.end(), hint) != endpoints.end();
        target.clear();
        if (listed) {
          target = hint;
          ++redirects;
        }
        if (!listed || redirects >= 2) {
          Sleep(backoff);
        }
        continue;
      }
      if (out.code() == v1::TIMEOUT || out.code() == v1::UNAVAILABLE) {
        target.clear();
        Sleep(backoff);
        continue;
      }
      leader_[shard] = target;
      return true;
    }
    return false;
  }

  // The slot as the most advanced replica of the shard reports it (one pass, no retry).
  // NOLINTNEXTLINE(bugprone-easily-swappable-parameters): (shard, slot)
  std::optional<v1::SlotEntry> TryRead(uint32_t shard, uint32_t slot) {
    std::optional<v1::SlotEntry> best;
    for (const std::string& endpoint : map_.Endpoints(shard)) {
      v1::GetSlotMapResponse response = client_.GetSlotMap(endpoint);
      // A replica that answers for another shard (the --shards spec and --shard-id disagree) or
      // reports an impossible ver is not believed.
      if (response.code() != v1::OK || !response.initialized() || response.shard_id() != shard ||
          response.slots_size() != static_cast<int>(kSlots)) {
        continue;
      }
      const v1::SlotEntry& entry = response.slots(static_cast<int>(slot));
      if (entry.ver() > kMaxVer) {
        continue;
      }
      if (!best.has_value() || Ahead(entry, *best)) {
        best = entry;
      }
    }
    return best;
  }

  v1::SlotEntry ReadSlot(uint32_t shard, uint32_t slot) {
    auto backoff = config_.backoff_min;
    for (int attempt = 0; attempt < config_.max_attempts; ++attempt) {
      auto entry = TryRead(shard, slot);
      if (entry.has_value()) {
        return *entry;
      }
      Sleep(backoff);
    }
    throw MoveError(Shard(shard) + " is unreachable or has no slot table yet");
  }

  template <class Pred>
  bool ConfirmRead(uint32_t shard, uint32_t slot, Pred pred) {
    auto backoff = config_.backoff_min;
    for (int attempt = 0; attempt < config_.max_attempts; ++attempt) {
      auto entry = TryRead(shard, slot);
      if (entry.has_value() && pred(*entry)) {
        return true;
      }
      Sleep(backoff);
    }
    return false;
  }

  // Sends one slot command. A reply that is not OK is an error; no final reply at all leaves the
  // outcome unknown, so the replicas' tables are re-read for whatever they show.
  // NOLINTNEXTLINE(bugprone-easily-swappable-parameters): (shard, kind, slot, peer, ver)
  Seen Admin(uint32_t shard, v1::SlotCommandKind kind, uint32_t slot, uint32_t peer, uint64_t ver) {
    v1::SlotAdminRequest request;
    request.set_kind(kind);
    request.set_slot(slot);
    request.set_peer(peer);
    request.set_ver(ver);
    v1::SlotAdminResponse response;
    bool answered =
        Rpc(shard, [&](const std::string& ep) { return client_.SlotAdmin(ep, request); }, response);
    Seen seen;
    if (answered) {
      if (response.code() != v1::OK) {
        throw MoveError(Shard(shard) + " refused the command (code " +
                        std::to_string(static_cast<int>(response.code())) +
                        "; a wrong admin token also shows up like this)");
      }
      if (response.slot_state().ver() > kMaxVer) {
        throw MoveError(Shard(shard) + " reported an impossible ver");
      }
      seen.reply = true;
      seen.known = true;
      seen.entry = response.slot_state();
      return seen;
    }
    auto entry = TryRead(shard, slot);
    if (entry.has_value()) {
      seen.known = true;
      seen.entry = *entry;
    }
    return seen;
  }

  // ---- protocol steps ----

  void Drive(uint32_t slot, uint32_t from, uint32_t to, uint64_t p, Stage stage) {
    try {
      if (stage <= kImportBegin) {
        ImportBegin(slot, from, to, p);
      }
      if (stage <= kExportBegin) {
        ExportBegin(slot, from, to, p);
      }
      Copy(slot, from, to, p);
      Verify(slot, from, to, p - 1);
      Hook("verify", slot);
      Handoff(slot, from, to, p);
    } catch (const MoveError& error) {
      Log(slot, std::string("failed before the handoff: ") + error.what());
      bool handed_off = false;
      try {
        handed_off = Rollback(slot, from, to, p, error.what());
      } catch (const MoveError& rollback_error) {
        throw MoveError(
            std::string(error.what()) + "; and the rollback failed: " + rollback_error.what(),
            Note::kUnknown);
      }
      if (!handed_off) {
        throw MoveError(std::string(error.what()) + " (rolled back, both shards serve as before)",
                        Note::kRolledBack);
      }
      Finish(slot, from, to, p, true);
      return;
    }
    Finish(slot, from, to, p, false);
  }

  // Past the point of no return: optionally re-check the copy while the target still imports (the
  // source's data cannot change any more), then commit and purge. Failures are reported as such.
  void Finish(uint32_t slot, uint32_t from, uint32_t to, uint64_t p, bool verify) {
    try {
      if (verify) {
        Verify(slot, from, to, p - 1);
      }
      RollForward(slot, from, to, p);
    } catch (const MoveError& error) {
      throw MoveError(error.what(), Note::kForward);
    }
  }

  void ImportBegin(uint32_t slot, uint32_t from, uint32_t to, uint64_t p) {
    Seen seen = Admin(to, v1::SLOT_CMD_IMPORT_BEGIN, slot, from, p);
    if (!seen.known || !Is(seen.entry, v1::SLOT_IMPORTING, p - 1) || seen.entry.peer() != from) {
      throw MoveError("IMPORT_BEGIN on " + Shard(to) + " was not confirmed");
    }
    Log(slot, "import-begin on " + Shard(to));
    Hook("import-begin", slot);
  }

  void ExportBegin(uint32_t slot, uint32_t from, uint32_t to, uint64_t p) {
    Seen seen = Admin(from, v1::SLOT_CMD_EXPORT_BEGIN, slot, to, p);
    if (!seen.known || !Is(seen.entry, v1::SLOT_EXPORTING, p - 1) || seen.entry.peer() != to) {
      throw MoveError("EXPORT_BEGIN on " + Shard(from) + " was not confirmed");
    }
    Log(slot, "export-begin on " + Shard(from) + " (writes to the slot now get MIGRATING)");
    Hook("export-begin", slot);
  }

  // NOLINTNEXTLINE(bugprone-easily-swappable-parameters): (slot, from, to, ver)
  void Copy(uint32_t slot, uint32_t from, uint32_t to, uint64_t p) {
    constexpr int kBatch = 1024;
    std::string cursor;
    uint64_t copied = 0;
    uint64_t pages = 0;
    uint64_t bytes = 0;
    int empty_pages = 0;
    bool done = false;
    while (!done) {
      CheckDeadline();
      v1::ScanSlotRequest scan;
      scan.set_slot(slot);
      scan.set_cursor(cursor);
      scan.set_max_bytes(config_.page_bytes);
      v1::ScanSlotResponse page;
      if (!Rpc(
              from, [&](const std::string& ep) { return client_.ScanSlot(ep, scan); }, page) ||
          page.code() != v1::OK || !Is(page.slot_state(), v1::SLOT_EXPORTING, p - 1)) {
        throw MoveError("ScanSlot on " + Shard(from) +
                        " failed or the slot is no longer exporting");
      }
      uint64_t page_size = 0;
      for (const v1::KeyValue& entry : page.entries()) {
        page_size += entry.key().size() + entry.value().size();
      }
      if (page_size > config_.page_bytes + kPageSlack) {
        throw MoveError("ScanSlot returned a page larger than requested (" +
                        std::to_string(page_size) + " bytes)");
      }
      bytes += page_size;
      if (++pages > config_.max_pages || bytes > config_.max_bytes) {
        throw MoveError("the copy exceeds its limits (more than " +
                        std::to_string(config_.max_pages) + " pages or " +
                        std::to_string(config_.max_bytes) + " bytes)");
      }
      if (page.entries_size() == 0 && !page.done()) {
        if (++empty_pages > kMaxEmptyPages) {
          throw MoveError("ScanSlot keeps returning empty pages that are not the last");
        }
      } else {
        empty_pages = 0;
      }
      for (int begin = 0; begin < page.entries_size(); begin += kBatch) {
        v1::ImportBatchRequest batch;
        batch.set_slot(slot);
        batch.set_ver(p);
        int end = std::min(begin + kBatch, page.entries_size());
        for (int i = begin; i < end; ++i) {
          *batch.add_entries() = page.entries(i);
        }
        v1::ImportBatchResponse reply;
        if (!Rpc(
                to, [&](const std::string& ep) { return client_.ImportBatch(ep, batch); }, reply) ||
            reply.code() != v1::OK || !reply.applied()) {
          throw MoveError("ImportBatch on " + Shard(to) + " was not applied");
        }
      }
      copied += static_cast<uint64_t>(page.entries_size());
      done = page.done();
      if (!done && (page.next_cursor().empty() || page.next_cursor() <= cursor)) {
        throw MoveError("ScanSlot did not advance");
      }
      cursor = page.next_cursor();
      Hook("copy-page", slot);
    }
    Log(slot, "copied " + std::to_string(copied) + " keys");
    Hook("copy", slot);
  }

  // The source is frozen (or handed off), so equal count and crc mean equal content. `settled` is
  // the last settled ver of both sides.
  // NOLINTNEXTLINE(bugprone-easily-swappable-parameters): (slot, from, to, ver)
  void Verify(uint32_t slot, uint32_t from, uint32_t to, uint64_t settled) {
    v1::SlotChecksumRequest request;
    request.set_slot(slot);
    v1::SlotChecksumResponse a;
    v1::SlotChecksumResponse b;
    bool got_a =
        Rpc(from, [&](const std::string& ep) { return client_.SlotChecksum(ep, request); }, a);
    bool got_b =
        Rpc(to, [&](const std::string& ep) { return client_.SlotChecksum(ep, request); }, b);
    if (!got_a || !got_b || a.code() != v1::OK || b.code() != v1::OK) {
      throw MoveError("SlotChecksum could not be read from both shards");
    }
    uint64_t source_ver = settled;
    if (a.slot_state().state() == v1::SLOT_HANDED_OFF) {
      source_ver = settled + 1;
    }
    if (a.slot_state().ver() != source_ver || b.slot_state().state() != v1::SLOT_IMPORTING ||
        b.slot_state().ver() != settled) {
      throw MoveError("the slot changed state during verification");
    }
    if (a.count() != b.count() || a.crc() != b.crc()) {
      throw MoveError("checksum mismatch: source " + std::to_string(a.count()) + " keys crc " +
                      std::to_string(a.crc()) + ", target " + std::to_string(b.count()) +
                      " keys crc " + std::to_string(b.crc()));
    }
    Log(slot, "verified " + std::to_string(a.count()) + " keys on both shards");
  }

  void Handoff(uint32_t slot, uint32_t from, uint32_t to, uint64_t p) {
    Seen seen = Admin(from, v1::SLOT_CMD_HANDOFF, slot, to, p);
    auto handed = [&](const v1::SlotEntry& e) {
      return Is(e, v1::SLOT_HANDED_OFF, p) && e.peer() == to;
    };
    if (!seen.known || !handed(seen.entry) || !ConfirmRead(from, slot, handed)) {
      throw MoveError("HANDOFF on " + Shard(from) + " was not confirmed");
    }
    Log(slot, "handoff on " + Shard(from) + " (point of no return)");
    Hook("handoff", slot);
  }

  // Aborts the source first, then the target. Returns true if the source turned out to be handed
  // off (the move must then roll forward and the target must not be touched).
  bool Rollback(uint32_t slot, uint32_t from, uint32_t to, uint64_t p, const std::string& why) {
    Log(slot, "rolling back: " + why);
    if (AbortSource(slot, from, to, p)) {
      Log(slot, "the handoff had been applied: rolling forward");
      return true;
    }
    AbortTarget(slot, to, p);
    return false;
  }

  // EXPORT_ABORT(p) on the source. Applied or ignored, an OK reply fixes the source's state at its
  // log position, and no later command of attempt p can apply (abort consumed p, or BEGIN was
  // never logged before this entry). Returns true if the source is handed off at p.
  bool AbortSource(uint32_t slot, uint32_t from, uint32_t to, uint64_t p) {
    InRollback guard(in_rollback_);
    for (int round = 0; round < 2; ++round) {
      Seen seen = Admin(from, v1::SLOT_CMD_EXPORT_ABORT, slot, 0, p);
      if (seen.known && Is(seen.entry, v1::SLOT_HANDED_OFF, p) && seen.entry.peer() == to) {
        return true;
      }
      if (seen.known && seen.entry.state() == v1::SLOT_OWNED &&
          (seen.reply || seen.entry.ver() >= p)) {
        Log(slot, "export-abort confirmed on " + Shard(from));
        Hook("abort-source", slot);
        return false;
      }
      if (seen.reply && seen.entry.state() == v1::SLOT_EXPORTING) {
        throw MoveError(Shard(from) + " is exporting the slot in a different attempt");
      }
    }
    throw MoveError("the state of " + Shard(from) + " is unknown and nothing was sent to " +
                    Shard(to) + "; run kvctl reshard --resume (or --abort) again");
  }

  void AbortTarget(uint32_t slot, uint32_t to, uint64_t p) {
    InRollback guard(in_rollback_);
    for (int round = 0; round < 2; ++round) {
      Seen seen = Admin(to, v1::SLOT_CMD_IMPORT_ABORT, slot, 0, p);
      if (seen.known && seen.entry.state() == v1::SLOT_OWNED) {
        throw MoveError(Shard(to) + " owns the slot; refusing to abort it");
      }
      bool aborted = seen.entry.state() == v1::SLOT_NOT_OWNED && seen.entry.ver() >= p;
      // An OK reply fixes the state at the abort's log position: whatever it shows, no import of
      // attempt p is pending any more.
      if (seen.known && (aborted || seen.reply)) {
        Log(slot, "import-abort confirmed on " + Shard(to));
        Hook("abort-target", slot);
        return;
      }
    }
    throw MoveError("the state of " + Shard(to) + " is unknown; run kvctl reshard --abort again");
  }

  // After the handoff there is no way back: commit until the target confirms it owns the slot at
  // ver p, and only then purge the source (confirmed by its reply or a re-read).
  void RollForward(uint32_t slot, uint32_t from, uint32_t to, uint64_t p) {
    bool committed = false;
    for (int round = 0; round < 2 && !committed; ++round) {
      Seen seen = Admin(to, v1::SLOT_CMD_IMPORT_COMMIT, slot, 0, p);
      if (seen.known && Is(seen.entry, v1::SLOT_OWNED, p)) {
        committed =
            ConfirmRead(to, slot, [&](const v1::SlotEntry& e) { return Is(e, v1::SLOT_OWNED, p); });
      } else if (seen.reply) {
        throw MoveError(Shard(to) + " cannot commit the handed-off slot (its state is " +
                        std::to_string(static_cast<int>(seen.entry.state())) + " at ver " +
                        std::to_string(seen.entry.ver()) + "); NOT purging " + Shard(from));
      }
    }
    if (!committed) {
      throw MoveError("IMPORT_COMMIT on " + Shard(to) + " was not confirmed; " + Shard(from) +
                      " keeps the data (handed off); run kvctl reshard --resume");
    }
    Log(slot, "import-commit on " + Shard(to) + " (it serves the slot now)");
    Hook("import-commit", slot);
    for (int round = 0; round < 2; ++round) {
      Seen seen = Admin(from, v1::SLOT_CMD_PURGE, slot, 0, p);
      if (seen.known && Is(seen.entry, v1::SLOT_NOT_OWNED, p)) {
        Log(slot, "purge on " + Shard(from) + ": moved to " + Shard(to));
        Hook("purge", slot);
        return;
      }
    }
    throw MoveError("PURGE on " + Shard(from) +
                    " was not confirmed; the move is done but the old copy remains; run kvctl "
                    "reshard --resume");
  }

  void AbortMove(uint32_t slot, uint32_t from, uint32_t to) {
    v1::SlotEntry s = ReadSlot(from, slot);
    v1::SlotEntry t = ReadSlot(to, slot);
    bool target_importing = t.state() == v1::SLOT_IMPORTING && t.peer() == from;
    if (s.state() == v1::SLOT_HANDED_OFF && s.peer() == to) {
      throw MoveError("the handoff already happened, there is no way back; use --resume");
    }
    if (s.state() == v1::SLOT_EXPORTING && s.peer() != to) {
      throw MoveError(Shard(from) + " is exporting the slot to " + Shard(s.peer()));
    }
    uint64_t p = 0;
    if (s.state() == v1::SLOT_EXPORTING) {
      p = s.ver() + 1;
    } else if (s.state() == v1::SLOT_OWNED && target_importing) {
      p = t.ver() + 1;
    } else {
      Log(slot, "nothing to abort");
      return;
    }
    if (AbortSource(slot, from, to, p)) {
      throw MoveError("the handoff was applied meanwhile, there is no way back; use --resume");
    }
    if (target_importing && t.ver() + 1 == p) {
      AbortTarget(slot, to, p);
    }
    Log(slot, "aborted, " + Shard(from) + " serves the slot again");
  }

  // Rollback traffic is exempt from the deadline: it is what a deadline falls back to.
  struct InRollback {
    explicit InRollback(bool& flag) : flag_(flag) { flag_ = true; }
    ~InRollback() { flag_ = false; }
    InRollback(const InRollback&) = delete;
    InRollback& operator=(const InRollback&) = delete;
    bool& flag_;
  };
  void CheckDeadline() const {
    if (!in_rollback_ && std::chrono::steady_clock::now() - start_ > config_.deadline) {
      throw MoveError("deadline exceeded");
    }
  }

  const ShardMap& map_;
  AdminClient& client_;
  const ReshardConfig& config_;
  std::map<uint32_t, std::string>& leader_;
  std::chrono::steady_clock::time_point start_;
  bool in_rollback_ = false;
};

}  // namespace

Resharder::Resharder(ShardMap map, AdminClient& client, ReshardConfig config)
    : map_(std::move(map)), client_(client), config_(std::move(config)) {}

Resharder::Result Resharder::Run(Mode mode, const std::vector<uint32_t>& slots, uint32_t from,
                                 uint32_t to) {
  std::set<uint32_t> distinct(slots.begin(), slots.end());
  if (slots.empty() || distinct.size() != slots.size() || *distinct.rbegin() >= kSlots ||
      from == to || from >= map_.ShardCount() || to >= map_.ShardCount()) {
    return Result{false,
                  "invalid request: need at least one distinct slot below 256 and two different "
                  "shards of the --shards spec",
                  ""};
  }
  Mover mover(map_, client_, config_, leader_);
  for (uint32_t slot : slots) {
    try {
      mover.MoveSlot(mode, slot, from, to);
    } catch (const MoveError& error) {
      return Result{false, "slot " + std::to_string(slot) + ": " + error.what(),
                    NoteText(error.note)};
    } catch (const std::exception& error) {
      return Result{false, "slot " + std::to_string(slot) + ": unexpected error: " + error.what(),
                    NoteText(Note::kUnknown)};
    }
  }
  return Result{true, "", ""};
}

}  // namespace kvstore
