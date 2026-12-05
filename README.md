# Distributed-KV-Store

A replicated key-value store in C++20. Three or more nodes agree on every write with Raft, talk over gRPC, and keep their state on disk in a write-ahead log. Reads are linearizable. A client can connect to any node and is redirected to the leader.

This is a learning project, built to practice real-time, multi-threaded Linux systems code. It has no TLS and no authentication, so run it on loopback or a trusted network only.

## Build and test

You need CMake, a C++20 compiler, GoogleTest, gRPC and protobuf. On Ubuntu 24.04:

```bash
sudo apt-get install -y cmake g++ libgtest-dev libgrpc++-dev protobuf-compiler-grpc libprotobuf-dev
```

```bash
cmake -S . -B build
cmake --build build -j4
ctest --test-dir build --output-on-failure
```

There are 142 tests. They cover the store, thread pool, WAL crash recovery, Raft elections and replication on a simulated network, gRPC, the server and client, and `kvserver` and `kvctl` as real processes. CI also runs clang-format and clang-tidy.

## Run a cluster

With Docker:

```bash
docker compose up --build
```

Or by hand, three terminals:

```bash
build/kvserver --id 1 --listen 127.0.0.1:50051 --data-dir /tmp/kv1 --peers 2=127.0.0.1:50052,3=127.0.0.1:50053
build/kvserver --id 2 --listen 127.0.0.1:50052 --data-dir /tmp/kv2 --peers 1=127.0.0.1:50051,3=127.0.0.1:50053
build/kvserver --id 3 --listen 127.0.0.1:50053 --data-dir /tmp/kv3 --peers 1=127.0.0.1:50051,2=127.0.0.1:50052
```

Then use the client. It follows redirects, so any endpoint list works:

```bash
E=127.0.0.1:50051,127.0.0.1:50052,127.0.0.1:50053
build/kvctl --endpoints $E put greeting hello
build/kvctl --endpoints $E get greeting
build/kvctl --endpoints $E delete greeting
build/kvctl --endpoints $E status
```

Exit codes: 0 success (a `delete` of a missing key prints `not found` and still exits 0), 1 the operation failed or no node could be reached, 2 usage error, 3 `get` found no such key.

## Benchmark and chaos test

```bash
build/kvctl --endpoints $E bench --threads 8 --ops 2000 --value-size 128 --read-ratio 0.5
python3 scripts/chaos.py --build-dir build
```

One benchmark run on a 4-core container, 3 nodes on localhost, 8 client threads, 128-byte values, half reads:

```
ops=2000 errors=0 seconds=1.10665 ops_per_sec=1807.25 p50_us=4053.09 p99_us=8332.78
```

Every write waits for an fsync on a majority of nodes, so this number is bounded by disk latency and a shared machine. Treat it as a rough figure, not a result to compare against other stores.

`chaos.py` starts a real cluster, writes 50 keys, kills the leader with SIGKILL and checks that a new leader appears and no key is lost. It then restarts the dead node, kills all three, restarts them, and checks every key again.

## How it works

See [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md) for the design. In short:

- `RaftNode` (`src/raft.cpp`) handles elections, log replication, commit by majority and linearizable reads through ReadIndex. Terms, votes and the log are persisted before a node replies.
- `Wal` (`src/wal.cpp`) is the on-disk format: length, CRC32 and payload per record, with fdatasync and truncation of a torn tail on replay.
- `KvServer` (`src/kv_server.cpp`) hosts the Raft and client gRPC services and applies committed entries to an in-memory `KvStore`.
- `KvClient` and `kvctl` find the leader and retry.

## Known limits

- No TLS or peer authentication. Anyone who can reach a port can read and write data, or pose as a Raft peer.
- No snapshots or log compaction, so the log and restart time grow without bound.
- The commit index is not persisted, so a restarted node learns it again from the leader.
- Membership is fixed at startup.
- The Docker image and compose file have not been run by me, only reviewed. CI builds the image.

## Where this maps to the Collins Aerospace posting

| Posting asks for | Where it shows up |
| --- | --- |
| Multi-threaded, real-time software | `ThreadPool`, `std::shared_mutex` store, Raft timers and applier threads, per-RPC deadlines, admission limits |
| Multiprocessing and APIs | Separate `kvserver` processes talking gRPC; client library and CLI; process-level tests |
| C++ and Python | C++20 core, Python chaos script |
| Linux | fdatasync, signals, `O_NOFOLLOW` file opens, Docker on Ubuntu |
| Git, Agile, code review | One stacked PR per step, a review pass on each, tests written first |
