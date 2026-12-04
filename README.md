# Distributed-KV-Store

A distributed key-value store in C++20, built on Raft consensus, gRPC and a write-ahead log. This is the project skeleton.

## Build and test

```
cmake -S . -B build
cmake --build build -j4
ctest --test-dir build --output-on-failure
```
