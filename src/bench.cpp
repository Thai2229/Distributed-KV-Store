#include "kvstore/bench.h"

#include <stdexcept>
#include <utility>

namespace kvstore {

BenchResult RunBench(KvClient&, const BenchConfig&) { throw std::logic_error("not implemented"); }

// NOLINTNEXTLINE(performance-unnecessary-value-param): stub; real body sorts its copy
double Percentile(std::vector<double>, double) { throw std::logic_error("not implemented"); }

}  // namespace kvstore
