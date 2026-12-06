#include <charconv>
#include <csignal>
#include <cstdint>
#include <iostream>
#include <map>
#include <optional>
#include <set>
#include <string>

#include "kvstore/admin_token.h"
#include "kvstore/kv_server.h"

namespace {

int Fail(const std::string& message) {
  std::cerr
      << "kvserver: " << message
      << "\nusage: kvserver --id N --listen host:port --data-dir DIR [--peers 2=host:port,...]"
         " [--snapshot-threshold N (0 disables, default 10000, max 100000000)]"
         " [--shard-id N (0..63, must be < --shard-count, default 0)"
         " --shard-count N (1..64, default 1)]"
         " [--initial-slots even|none (default even; none needs --shard-count > 1)]"
         " [--admin-token-file PATH (enables admin RPCs; token sent in clear, no TLS)]\n";
  return 2;
}

bool ParseInt(const std::string& text, int min, int max, int& out) {
  const char* end = text.data() + text.size();
  auto [stop, error] = std::from_chars(text.data(), end, out);
  return error == std::errc() && stop == end && out >= min && out <= max;
}

bool ValidAddress(const std::string& address, int min_port) {
  auto colon = address.rfind(':');
  int port = 0;
  return colon != std::string::npos && colon > 0 &&
         ParseInt(address.substr(colon + 1), min_port, 65535, port);
}

// "2=host:port,3=host:port"; empty means no peers.
bool ParsePeers(const std::string& text, int self, std::map<int, std::string>& peers) {
  std::size_t start = 0;
  while (!text.empty() && start <= text.size()) {
    auto end = text.find(',', start);
    if (end == std::string::npos) {
      end = text.size();
    }
    std::string item = text.substr(start, end - start);
    auto equals = item.find('=');
    int id = 0;
    if (equals == std::string::npos || !ParseInt(item.substr(0, equals), 1, 1 << 30, id) ||
        id == self || !ValidAddress(item.substr(equals + 1), 1) ||
        !peers.emplace(id, item.substr(equals + 1)).second) {
      return false;
    }
    start = end + 1;
  }
  return true;
}

}  // namespace

int main(int argc, char** argv) {
  kvstore::ServerConfig config{0, "", {}, ""};
  std::string peers;
  int snapshot_threshold = 10000;
  int shard_id = 0;
  int shard_count = 1;
  std::string initial_slots = "even";
  std::set<std::string> seen;
  for (int i = 1; i < argc; i += 2) {
    std::string flag = argv[i];
    if (i + 1 >= argc || !seen.insert(flag).second) {
      return Fail("missing value or repeated flag: " + flag);
    }
    std::string value = argv[i + 1];
    if (flag == "--id" && ParseInt(value, 1, 1 << 30, config.id)) {
      continue;
    }
    if (flag == "--snapshot-threshold" && ParseInt(value, 0, 100000000, snapshot_threshold)) {
      continue;
    }
    if (flag == "--shard-id" && ParseInt(value, 0, 63, shard_id)) {
      continue;
    }
    if (flag == "--shard-count" && ParseInt(value, 1, 64, shard_count)) {
      continue;
    }
    if (flag == "--initial-slots" && (value == "even" || value == "none")) {
      initial_slots = value;
      continue;
    }
    if (flag == "--admin-token-file") {
      std::string error;
      std::optional<std::string> token = kvstore::LoadAdminToken(value, error);
      if (!token.has_value()) {
        return Fail("--admin-token-file: " + error);
      }
      config.admin_token = *token;
      continue;
    }
    if (flag == "--listen" && ValidAddress(value, 0)) {
      config.listen_address = value;
    } else if (flag == "--data-dir" && !value.empty()) {
      config.data_dir = value;
    } else if (flag == "--peers") {
      peers = value;
    } else {
      return Fail("invalid flag or value: " + flag.append(" ").append(value));
    }
  }
  if (config.id == 0 || config.listen_address.empty() || config.data_dir.empty() ||
      !ParsePeers(peers, config.id, config.peers)) {
    return Fail("--id, --listen, --data-dir are required and --peers must be valid");
  }

  if (shard_id >= shard_count) {
    return Fail("--shard-id must be less than --shard-count");
  }
  if (initial_slots == "none" && shard_count < 2) {
    return Fail("--initial-slots none needs --shard-count > 1");
  }
  if (initial_slots == "none") {
    config.initial_slots = kvstore::InitialSlots::kNone;
  }
  config.shard_id = static_cast<uint32_t>(shard_id);
  config.shard_count = static_cast<uint32_t>(shard_count);
  config.raft.snapshot_threshold = static_cast<uint64_t>(snapshot_threshold);

  // Block before Start() so every gRPC thread inherits the mask and sigwait gets the signal.
  sigset_t signals;
  sigemptyset(&signals);
  sigaddset(&signals, SIGINT);
  sigaddset(&signals, SIGTERM);
  pthread_sigmask(SIG_BLOCK, &signals, nullptr);

  if (!config.listen_address.starts_with("127.0.0.1:") &&
      !config.listen_address.starts_with("localhost:") &&
      !config.listen_address.starts_with("[::1]:")) {
    std::cerr << "kvserver: warning: --listen " << config.listen_address
              << " is not loopback; no TLS or authentication: bind to loopback or a trusted "
                 "network\n";
  }
  kvstore::KvServer server(config);
  try {
    server.Start();
  } catch (const std::exception& error) {
    std::cerr << "kvserver: " << error.what() << "\n";
    return 1;
  }
  std::cerr << "kvserver: node " << config.id << " listening on " << config.listen_address
            << " (port " << server.Port() << ")";
  if (config.shard_count > 1) {
    std::cerr << " shard " << config.shard_id << "/" << config.shard_count;
  }
  std::cerr << "\n";
  int signal_number = 0;
  sigwait(&signals, &signal_number);
  server.Stop();
  return 0;
}
