#include "kvstore/bench.h"

#include <algorithm>
#include <chrono>
#include <cmath>
#include <cstdint>
#include <future>
#include <random>
#include <string>

#include "kvstore/thread_pool.h"

namespace kvstore {

namespace {

struct ThreadStats {
  std::vector<double> latencies_us;  // per-thread buffer, no shared lock on the hot path
  std::size_t errors = 0;
};

ThreadStats RunWorker(KvClient& client, const BenchConfig& config, std::size_t id) {
  std::size_t count = config.ops / config.threads;
  if (id < config.ops % config.threads) {
    ++count;
  }
  ThreadStats stats;
  stats.latencies_us.reserve(count);
  std::mt19937_64 rng(static_cast<std::uint64_t>(id));  // deterministic per thread
  std::uniform_real_distribution<double> coin(0.0, 1.0);
  std::uniform_int_distribution<std::size_t> pick(0, config.key_space - 1);
  const std::string value(config.value_size, 'x');
  for (std::size_t i = 0; i < count; ++i) {
    std::string key = "key" + std::to_string(pick(rng));
    bool read = coin(rng) < config.read_ratio;
    auto start = std::chrono::steady_clock::now();
    KvClient::Result result;
    if (read) {
      result = client.Get(key);
    } else {
      result = client.Put(key, value);
    }
    std::chrono::duration<double, std::micro> took = std::chrono::steady_clock::now() - start;
    stats.latencies_us.push_back(took.count());
    if (!result.ok) {
      ++stats.errors;
    }
  }
  return stats;
}

}  // namespace

BenchResult RunBench(KvClient& client, const BenchConfig& config) {
  std::vector<std::future<ThreadStats>> futures;
  auto start = std::chrono::steady_clock::now();
  {
    ThreadPool pool(config.threads);
    for (std::size_t t = 0; t < config.threads; ++t) {
      futures.push_back(
          pool.Submit([&client, &config, t] { return RunWorker(client, config, t); }));
    }
    for (auto& f : futures) {
      f.wait();
    }
  }
  std::chrono::duration<double> seconds = std::chrono::steady_clock::now() - start;
  BenchResult result{};
  std::vector<double> all;
  all.reserve(config.ops);
  for (auto& f : futures) {
    ThreadStats stats = f.get();
    result.errors += stats.errors;
    all.insert(all.end(), stats.latencies_us.begin(), stats.latencies_us.end());
  }
  result.ops = all.size();
  result.seconds = seconds.count();
  result.ops_per_sec = static_cast<double>(result.ops) / result.seconds;
  result.p50_us = Percentile(all, 50);
  result.p99_us = Percentile(all, 99);
  return result;
}

double Percentile(std::vector<double> samples_us, double p) {
  if (samples_us.empty()) {
    return 0;
  }
  std::sort(samples_us.begin(), samples_us.end());
  auto n = static_cast<double>(samples_us.size());
  double rank = std::clamp(std::ceil(p * n / 100.0), 1.0, n);
  return samples_us.at(static_cast<std::size_t>(rank) - 1);
}

}  // namespace kvstore
