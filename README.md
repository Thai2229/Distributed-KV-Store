# Distributed-KV-Store

A replicated key-value store in C++20. Nodes agree on every write with Raft, talk over gRPC, and keep state in a write-ahead log. Reads are linearizable. Keys are split into 256 slots across shards, and slots can move between running shards while clients keep writing.

Learning project: no TLS, and the only authentication is a token on the slot-moving admin calls. Run it on loopback or a trusted network.

![A live reshard: 64 slots move between two shards while a writer keeps going, a shard leader is killed with kill -9, and all 970 keys read back correctly](docs/demo.gif)

The clip replays captured output from a real run on one machine (typing animated, 62 of 64 slot moves collapsed to one line).

## Features

- Raft with pre-vote, ReadIndex reads, snapshots, log compaction and InstallSnapshot.
- Sharding by key hash, with `kvctl reshard` moving slots live (resumable, abortable, verified by checksum before the handoff).
- C++ client, `kvctl` CLI and a Python client; both clients follow slots as they move.
- Metrics on the status call, a token-protected admin API, Docker images, and a chaos script.

## Build and test

```bash
sudo apt-get install -y cmake g++ libgtest-dev libgrpc++-dev protobuf-compiler-grpc libprotobuf-dev
cmake -S . -B build && cmake --build build -j4
ctest --test-dir build --output-on-failure
```

665 tests cover the store, WAL recovery, snapshots, Raft on a simulated network, gRPC, slot moves under write traffic, and `kvserver` and `kvctl` as real processes. CI also runs clang-format, clang-tidy and a Docker build. Python: `python -m pytest python/tests`.

## Try it

```bash
docker compose up --build -d
E=kv1:50051,kv2:50051,kv3:50051
docker compose exec kv1 kvctl --endpoints $E put greeting hello
docker compose exec kv2 kvctl --endpoints $E get greeting
```

For two shards use `docker-compose.sharded.yml` and `kvctl --shards ... reshard --slots 0-63 --from 0 --to 1`. Every flag, the metrics list, the admin token rules and the compose caveats are in [docs/REFERENCE.md](docs/REFERENCE.md).

## Limits

- No TLS or peer authentication. Anyone who can reach the Raft port can change slot ownership and data.
- The set of shards is fixed; only slot ownership moves. Run one `kvctl reshard` at a time.
- `docker-compose.sharded.yml` has been validated by `docker compose config` but not run in a container.
- The commit index is not persisted, and membership is fixed at startup.

## Docs

[Architecture](docs/ARCHITECTURE.md) · [Reference](docs/REFERENCE.md)

## Mapping to the Collins Aerospace posting

| Posting asks for | Where it shows up |
| --- | --- |
| Multi-threaded, real-time software | `ThreadPool`, `std::shared_mutex` store, Raft timers and applier thread, per-RPC deadlines, admission limits |
| Multiprocessing and APIs | Separate `kvserver` processes over gRPC, a client library and CLI, process-level tests |
| C++ and Python | C++20 core, Python client and chaos script |
| Linux | fdatasync, signals, `O_NOFOLLOW` opens, Docker on Ubuntu |
| Git, Agile, code review | One PR per step, a review pass on each, tests written first |
