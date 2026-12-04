#pragma once

#include <cstddef>
#include <future>
#include <type_traits>

namespace kvstore {

class ThreadPool {
 public:
  explicit ThreadPool(std::size_t threads);
  // Drains queued tasks, then joins.
  ~ThreadPool();
  ThreadPool(const ThreadPool&) = delete;
  ThreadPool& operator=(const ThreadPool&) = delete;

  template <class F>
  auto Submit(F&& /*f*/) -> std::future<std::invoke_result_t<F>> {
    return {};  // stub: implementer replaces (local-type lambdas need a body to compile)
  }
};

}  // namespace kvstore
