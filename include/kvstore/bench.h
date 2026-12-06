#pragma once

#include <cstddef>
#include <vector>

#include "kvstore/kv_client.h"
#include "kvstore/sharded_client.h"

namespace kvstore {

struct BenchConfig {
  std::size_t threads = 4;
  std::size_t ops = 1000;
  std::size_t value_size = 128;
  double read_ratio = 0.5;
  std::size_t key_space = 1000;
};

struct BenchResult {
  std::size_t ops;
  std::size_t errors;
  double seconds;
  double ops_per_sec;
  double p50_us;
  double p99_us;
};

// Runs config.ops operations on a ThreadPool; errors are counted, never thrown.
BenchResult RunBench(KvClient& client, const BenchConfig& config);
BenchResult RunBench(ShardedClient& client, const BenchConfig& config);

// Nearest-rank percentile, p in (0, 100]; empty input gives 0.
double Percentile(std::vector<double> samples_us, double p);

}  // namespace kvstore
