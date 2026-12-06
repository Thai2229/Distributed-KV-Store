#include "kvstore/bench.h"

#include <algorithm>
#include <chrono>
#include <cmath>
#include <cstdint>
#include <future>
#include <random>
#include <stdexcept>
#include <string>

#include "kvstore/sharded_client.h"
#include "kvstore/thread_pool.h"

namespace kvstore {

namespace {

struct ThreadStats {
  std::vector<double> latencies_us;  // per-thread buffer, no shared lock on the hot path
  std::size_t errors = 0;
  std::size_t attempts = 0;
};

// Nearest-rank percentile of already sorted samples; empty gives 0.
double SortedPercentile(const std::vector<double>& sorted, double p) {
  if (sorted.empty()) {
    return 0;
  }
  auto n = static_cast<double>(sorted.size());
  double rank = std::clamp(std::ceil(p * n / 100.0), 1.0, n);
  return sorted.at(static_cast<std::size_t>(rank) - 1);
}

template <class Client>
ThreadStats RunWorker(Client& client, const BenchConfig& config, std::size_t id) {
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
    ++stats.attempts;
    if (result.ok) {
      stats.latencies_us.push_back(took.count());
    } else {
      ++stats.errors;
    }
  }
  return stats;
}

}  // namespace

template <class Client>
BenchResult RunBenchImpl(Client& client, const BenchConfig& config) {
  if (config.threads == 0 || config.key_space == 0 || config.ops == 0) {
    throw std::invalid_argument("bench needs threads, key_space and ops > 0");
  }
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
    result.ops += stats.attempts;
    all.insert(all.end(), stats.latencies_us.begin(), stats.latencies_us.end());
  }
  std::sort(all.begin(), all.end());
  result.seconds = seconds.count();
  result.ops_per_sec = static_cast<double>(result.ops) / result.seconds;
  result.p50_us = SortedPercentile(all, 50);
  result.p99_us = SortedPercentile(all, 99);
  return result;
}

BenchResult RunBench(KvClient& client, const BenchConfig& config) {
  return RunBenchImpl(client, config);
}

BenchResult RunBench(ShardedClient& client, const BenchConfig& config) {
  return RunBenchImpl(client, config);
}

double Percentile(std::vector<double> samples_us, double p) {
  std::sort(samples_us.begin(), samples_us.end());
  return SortedPercentile(samples_us, p);
}

}  // namespace kvstore
