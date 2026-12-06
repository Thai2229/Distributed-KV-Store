#include <charconv>
#include <chrono>
#include <iostream>
#include <optional>
#include <set>
#include <string>
#include <vector>

#include "kvstore/admin_token.h"
#include "kvstore/bench.h"
#include "kvstore/kv_client.h"
#include "kvstore/kv_server.h"
#include "kvstore/resharder.h"
#include "kvstore/shard_map.h"
#include "kvstore/sharded_client.h"

namespace {

constexpr const char* kUsage =
    "usage: kvctl (--endpoints host:port,... | --shards \"0=h:p,h:p;1=h:p,h:p\") [--timeout-ms N] "
    "put KEY VALUE | get KEY | delete KEY | status | metrics |\n"
    "       bench [--threads N] [--ops N] [--value-size N] [--read-ratio R]\n"
    "       kvctl --shards SPEC --admin-token-file PATH [--timeout-ms N] reshard --slots "
    "A[-B][,..] "
    "--from S --to T [--resume | --abort] [--deadline-s N]\n";

int Usage(const std::string& message) {
  std::cerr << "kvctl: " << message << "\n" << kUsage;
  return 2;
}

template <class T>
bool Parse(const std::string& text, T min, T max, T& out) {
  const char* end = text.data() + text.size();
  T value{};
  auto [stop, error] = std::from_chars(text.data(), end, value);
  if (error != std::errc() || stop != end || text.empty() || !(value >= min && value <= max)) {
    return false;
  }
  out = value;
  return true;
}

bool SplitEndpoints(const std::string& text, std::vector<std::string>& out) {
  std::size_t start = 0;
  while (start <= text.size()) {
    auto end = text.find(',', start);
    if (end == std::string::npos) {
      end = text.size();
    }
    if (end == start) {
      return false;
    }
    out.push_back(text.substr(start, end - start));
    start = end + 1;
  }
  return true;
}

template <class Client>
int RunBenchCommand(Client& client, const std::vector<std::string>& args) {
  kvstore::BenchConfig config;
  for (std::size_t i = 0; i < args.size(); i += 2) {
    std::string flag = args[i];
    if (i + 1 >= args.size()) {
      return Usage("missing value for " + flag);
    }
    const std::string& value = args[i + 1];
    if (flag == "--threads" && Parse<std::size_t>(value, 1, 256, config.threads)) {
      continue;
    }
    if (flag == "--ops" && Parse<std::size_t>(value, 1, 10000000, config.ops)) {
      continue;
    }
    if (flag == "--value-size" &&
        Parse<std::size_t>(value, 0, kvstore::kMaxValueBytes, config.value_size)) {
      continue;
    }
    if (flag == "--read-ratio" && Parse<double>(value, 0.0, 1.0, config.read_ratio)) {
      continue;
    }
    return Usage("invalid flag or value: " + flag.append(" ").append(value));
  }
  auto r = kvstore::RunBench(client, config);
  std::cout << "ops=" << r.ops << " errors=" << r.errors << " seconds=" << r.seconds
            << " ops_per_sec=" << r.ops_per_sec << " p50_us=" << r.p50_us << " p99_us=" << r.p99_us
            << "\n";
  if (r.errors > 0) {
    std::cerr << "bench: " << r.errors << " operations failed\n";
    return 1;
  }
  return 0;
}

template <class Client>
int RunKeyCommand(Client& client, const std::string& command,
                  const std::vector<std::string>& rest) {
  kvstore::KvClient::Result result;
  if (command == "put") {
    result = client.Put(rest[0], rest[1]);
  } else if (command == "get") {
    result = client.Get(rest[0]);
  } else {
    result = client.Delete(rest[0]);
  }
  if (!result.ok) {
    std::cerr << "kvctl: " << result.error << "\n";
    return 1;
  }
  if (command == "put") {
    std::cout << "OK\n";
  } else if (command == "get") {
    if (!result.found) {
      std::cerr << "(not found)\n";
      return 3;
    }
    std::cout << result.value << "\n";
  } else if (result.existed) {
    std::cout << "deleted\n";
  } else if (result.retried) {
    std::cout << "not found (possibly deleted by an earlier attempt)\n";
  } else {
    std::cout << "not found\n";
  }
  return 0;
}

// Prints one line per reachable node (errors to stderr); returns how many nodes failed.
int PrintStatus(const std::string& endpoint, const kvstore::KvClient::StatusInfo& s) {
  if (!s.ok) {
    std::cerr << endpoint << " error: " << s.error << "\n";
    return 1;
  }
  // shard_count 0 means a server from before sharding: one shard.
  uint32_t shard_count = s.shard_count;
  if (shard_count == 0) {
    shard_count = 1;
  }
  std::cout << endpoint << " node=" << s.node_id << " role=" << s.role << " term=" << s.term
            << " leader=" << s.leader_id << " commit=" << s.commit_index
            << " last_log=" << s.last_log_index << " shard=" << s.shard_id << "/" << shard_count
            << "\n";
  return 0;
}

// Prints "<endpoint> name=value" per metric (errors to stderr); returns how many nodes failed.
int PrintMetrics(const std::string& endpoint, const kvstore::KvClient::StatusInfo& s) {
  if (!s.ok) {
    std::cerr << endpoint << " error: " << s.error << "\n";
    return 1;
  }
  for (const auto& [name, value] : s.metrics) {
    std::cout << endpoint << " " << name << "=" << value << "\n";
  }
  return 0;
}

// "5", "5-9" or a comma separated list of those; every slot 0..255, none twice.
bool ParseSlots(const std::string& text, std::vector<uint32_t>& out) {
  std::vector<std::string> parts;
  if (!SplitEndpoints(text, parts)) {
    return false;
  }
  std::set<uint32_t> seen;
  for (const auto& part : parts) {
    uint32_t first = 0;
    uint32_t last = 0;
    auto dash = part.find('-');
    bool ok = false;
    if (dash == std::string::npos) {
      ok = Parse<uint32_t>(part, 0, kvstore::kSlots - 1, first);
      last = first;
    } else {
      ok = Parse<uint32_t>(part.substr(0, dash), 0, kvstore::kSlots - 1, first) &&
           Parse<uint32_t>(part.substr(dash + 1), first, kvstore::kSlots - 1, last);
    }
    if (!ok) {
      return false;
    }
    for (uint32_t slot = first; slot <= last; ++slot) {
      if (!seen.insert(slot).second) {
        return false;
      }
      out.push_back(slot);
    }
  }
  return true;
}

int RunReshardCommand(const kvstore::ShardMap& shard_map, const std::string& token_file,
                      const std::vector<std::string>& args, std::chrono::milliseconds timeout) {
  std::vector<uint32_t> slots;
  uint32_t from = 0;
  uint32_t to = 0;
  bool have_slots = false;
  bool have_from = false;
  bool have_to = false;
  bool resume = false;
  bool abort = false;
  int deadline_s = 3600;
  bool have_deadline = false;
  for (std::size_t i = 0; i < args.size(); ++i) {
    const std::string& flag = args[i];
    if (flag == "--resume" && !resume) {
      resume = true;
      continue;
    }
    if (flag == "--abort" && !abort) {
      abort = true;
      continue;
    }
    if (i + 1 >= args.size()) {
      return Usage("invalid or missing value for " + flag);
    }
    const std::string& value = args[++i];
    if (flag == "--slots" && !have_slots && ParseSlots(value, slots)) {
      have_slots = true;
      continue;
    }
    if (flag == "--from" && !have_from && Parse<uint32_t>(value, 0, 63, from)) {
      have_from = true;
      continue;
    }
    if (flag == "--deadline-s" && !have_deadline && Parse<int>(value, 1, 86400, deadline_s)) {
      have_deadline = true;
      continue;
    }
    if (flag == "--to" && !have_to && Parse<uint32_t>(value, 0, 63, to)) {
      have_to = true;
      continue;
    }
    std::string message = "invalid flag or value: ";
    message += flag;
    message += " ";
    message += value;
    return Usage(message);
  }
  if (!have_slots || !have_from || !have_to || (resume && abort) || from == to ||
      from >= shard_map.ShardCount() || to >= shard_map.ShardCount() || token_file.empty()) {
    return Usage(
        "reshard needs --admin-token-file, --slots (0..255), --from and --to (two different "
        "shards of --shards) and at most one of --resume or --abort");
  }
  std::string error;
  auto token = kvstore::LoadAdminToken(token_file, error);
  if (!token.has_value()) {
    std::cerr << "kvctl: --admin-token-file: " << error << "\n";
    return 2;
  }
  kvstore::GrpcAdminClient admin(*token, timeout * 5);  // a command waits for its Raft apply
  kvstore::ReshardConfig config;
  config.deadline = std::chrono::seconds(deadline_s);
  config.progress = [](const std::string& line) { std::cout << line << "\n" << std::flush; };
  kvstore::Resharder resharder(shard_map, admin, config);
  auto mode = kvstore::Resharder::Mode::kMove;
  if (resume) {
    mode = kvstore::Resharder::Mode::kResume;
  }
  if (abort) {
    mode = kvstore::Resharder::Mode::kAbort;
  }
  auto result = resharder.Run(mode, slots, from, to);
  if (!result.ok) {
    std::cerr << "kvctl: reshard: " << result.error << "\n";
    if (!result.note.empty()) {
      std::cerr << "kvctl: reshard: " << result.note << "\n";
    }
    return 1;
  }
  return 0;
}

int NoEndpointReachable() {
  std::cerr << "kvctl: no endpoint reachable\n";
  return 1;
}

}  // namespace

int main(int argc, char** argv) {
  std::vector<std::string> args(argv + 1, argv + argc);
  std::vector<std::string> endpoints;
  std::optional<kvstore::ShardMap> shard_map;
  std::string admin_token_file;
  int timeout_ms = 1000;
  bool timeout_set = false;
  std::size_t i = 0;
  for (; i < args.size() && args[i].starts_with("--"); i += 2) {
    if (args[i] == "--help") {
      std::cout << kUsage;
      return 0;
    }
    if (args[i] == "--") {
      ++i;
      break;
    }
    if (i + 1 >= args.size()) {
      return Usage("missing value for " + args[i]);
    }
    if (args[i] == "--endpoints" && endpoints.empty() && SplitEndpoints(args[i + 1], endpoints)) {
      continue;
    }
    if (args[i] == "--shards" && !shard_map.has_value()) {
      shard_map = kvstore::ShardMap::Parse(args[i + 1]);
      if (!shard_map.has_value()) {
        return Usage(
            "invalid --shards: expected \"0=host:port,...;1=host:port,...\" with "
            "consecutive shard ids, 1 to 64 shards and no duplicate endpoints");
      }
      continue;
    }
    if (args[i] == "--admin-token-file" && admin_token_file.empty() && !args[i + 1].empty()) {
      admin_token_file = args[i + 1];
      continue;
    }
    if (args[i] == "--timeout-ms" && !timeout_set &&
        Parse<int>(args[i + 1], 1, 600000, timeout_ms)) {
      timeout_set = true;
      continue;
    }
    return Usage("invalid flag or value: " + args[i] + " " + args[i + 1]);
  }
  if (!endpoints.empty() && shard_map.has_value()) {
    return Usage("--endpoints and --shards cannot be used both at once");
  }
  if ((endpoints.empty() && !shard_map.has_value()) || i >= args.size()) {
    return Usage("--endpoints (or --shards) and a command are required");
  }
  const std::string& command = args[i];
  std::vector<std::string> rest(args.begin() + static_cast<std::ptrdiff_t>(i) + 1, args.end());
  bool shape_ok = (command == "put" && rest.size() == 2) ||
                  ((command == "get" || command == "delete") && rest.size() == 1) ||
                  ((command == "status" || command == "metrics") && rest.empty()) ||
                  command == "bench" || command == "reshard";
  if (!shape_ok) {
    return Usage("bad command or arguments: " + command);
  }
  if (!admin_token_file.empty() && command != "reshard") {
    return Usage("--admin-token-file is only for reshard");
  }
  std::chrono::milliseconds timeout(timeout_ms);
  if (command == "reshard") {
    if (!shard_map.has_value()) {
      return Usage("reshard needs --shards (not --endpoints)");
    }
    try {
      return RunReshardCommand(*shard_map, admin_token_file, rest, timeout);
    } catch (const std::exception& error) {
      std::cerr << "kvctl: reshard: unexpected error: " << error.what() << "\n";
      return 1;
    }
  }
  if (shard_map.has_value()) {
    kvstore::ShardedClient client(*shard_map, timeout, timeout * 5);
    if (command == "bench") {
      return RunBenchCommand(client, rest);
    }
    if (command != "status" && command != "metrics") {
      return RunKeyCommand(client, command, rest);
    }
    int failures = 0;
    int total = 0;
    bool dead_shard = false;
    auto all = client.Status();
    for (std::size_t shard = 0; shard < all.size(); ++shard) {
      std::cout << "shard " << shard << "\n";
      const auto& shard_endpoints = shard_map->Endpoints(static_cast<uint32_t>(shard));
      int shard_failures = 0;
      for (std::size_t n = 0; n < all[shard].size(); ++n) {
        if (command == "metrics") {
          shard_failures += PrintMetrics(shard_endpoints[n], all[shard][n]);
        } else {
          shard_failures += PrintStatus(shard_endpoints[n], all[shard][n]);
        }
        ++total;
      }
      failures += shard_failures;
      if (shard_failures == static_cast<int>(all[shard].size())) {
        dead_shard = true;
      }
    }
    // A shard with no reachable node must not look healthy.
    if (failures == total || dead_shard) {
      return NoEndpointReachable();
    }
    return 0;
  }
  kvstore::KvClient client(endpoints, timeout, timeout * 5);
  if (command == "bench") {
    return RunBenchCommand(client, rest);
  }
  if (command != "status" && command != "metrics") {
    return RunKeyCommand(client, command, rest);
  }
  int failures = 0;
  for (const auto& endpoint : endpoints) {
    if (command == "metrics") {
      failures += PrintMetrics(endpoint, client.Status(endpoint));
    } else {
      failures += PrintStatus(endpoint, client.Status(endpoint));
    }
  }
  if (failures == static_cast<int>(endpoints.size())) {
    return NoEndpointReachable();
  }
  return 0;
}
