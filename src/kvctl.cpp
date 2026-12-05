#include <charconv>
#include <chrono>
#include <iostream>
#include <string>
#include <vector>

#include "kvstore/bench.h"
#include "kvstore/kv_client.h"
#include "kvstore/kv_server.h"

namespace {

constexpr const char* kUsage =
    "usage: kvctl --endpoints host:port,... [--timeout-ms N] "
    "put KEY VALUE | get KEY | delete KEY | status |\n"
    "       bench [--threads N] [--ops N] [--value-size N] [--read-ratio R]\n";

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

int RunBenchCommand(kvstore::KvClient& client, const std::vector<std::string>& args) {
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

}  // namespace

int main(int argc, char** argv) {
  std::vector<std::string> args(argv + 1, argv + argc);
  std::vector<std::string> endpoints;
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
    if (args[i] == "--timeout-ms" && !timeout_set &&
        Parse<int>(args[i + 1], 1, 600000, timeout_ms)) {
      timeout_set = true;
      continue;
    }
    return Usage("invalid flag or value: " + args[i] + " " + args[i + 1]);
  }
  if (endpoints.empty() || i >= args.size()) {
    return Usage("--endpoints and a command are required");
  }
  const std::string& command = args[i];
  std::vector<std::string> rest(args.begin() + static_cast<std::ptrdiff_t>(i) + 1, args.end());
  bool shape_ok = (command == "put" && rest.size() == 2) ||
                  ((command == "get" || command == "delete") && rest.size() == 1) ||
                  (command == "status" && rest.empty()) || command == "bench";
  if (!shape_ok) {
    return Usage("bad command or arguments: " + command);
  }
  std::chrono::milliseconds timeout(timeout_ms);
  kvstore::KvClient client(endpoints, timeout, timeout * 5);
  if (command == "bench") {
    return RunBenchCommand(client, rest);
  }
  if (command == "status") {
    int failures = 0;
    for (const auto& endpoint : endpoints) {
      auto s = client.Status(endpoint);
      if (!s.ok) {
        std::cerr << endpoint << " error: " << s.error << "\n";
        ++failures;
        continue;
      }
      std::cout << endpoint << " node=" << s.node_id << " role=" << s.role << " term=" << s.term
                << " leader=" << s.leader_id << " commit=" << s.commit_index
                << " last_log=" << s.last_log_index << "\n";
    }
    if (failures == static_cast<int>(endpoints.size())) {
      std::cerr << "kvctl: no endpoint reachable\n";
      return 1;
    }
    return 0;
  }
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
