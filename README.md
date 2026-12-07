# Distributed-KV-Store

A replicated key-value store in C++20. Nodes agree on every write with Raft, talk over gRPC, and keep state on disk in a write-ahead log. Reads are linearizable. A client can connect to any node and is redirected to the leader.

This is a learning project. It has no TLS. The only authentication is a token for the slot-moving admin calls. Run it on loopback or a trusted network only. Design notes are in [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md).

![A live reshard: 64 slots move between two shards while a writer keeps going, a shard leader is killed with kill -9, and all 970 keys read back correctly](docs/demo.gif)

The clip replays captured output from a real run on one machine: two shards of three `kvserver` processes, `kvctl reshard` moving 64 slots under write traffic, a leader killed with `kill -9`, and every acknowledged write read back. The typing is animated and 62 of the 64 slot moves are collapsed to one line.

## Build and test

Needs CMake, a C++20 compiler, GoogleTest, gRPC and protobuf. On Ubuntu 24.04:

```bash
sudo apt-get install -y cmake g++ libgtest-dev libgrpc++-dev protobuf-compiler-grpc libprotobuf-dev
cmake -S . -B build
cmake --build build -j4
ctest --test-dir build --output-on-failure
```

The 665 tests cover the store, WAL crash recovery, snapshots, Raft on a simulated network, gRPC, slot moves between shards (including writers running during a move), and `kvserver` and `kvctl` as real processes. CI also runs clang-format, clang-tidy and a Docker image build.

## Run a 3-node cluster

```bash
docker compose up --build -d
docker compose exec kv1 kvctl --endpoints kv1:50051,kv2:50051,kv3:50051 status
docker compose exec kv1 kvctl --endpoints kv1:50051,kv2:50051,kv3:50051 put greeting hello
docker compose exec kv2 kvctl --endpoints kv1:50051,kv2:50051,kv3:50051 get greeting
docker compose down      # add -v to delete the data volumes
```

I ran this on Docker Desktop for Windows: the nodes elected a leader, a write through a follower worked, and after `docker compose stop` on the leader a new leader took over with no data lost. The restarted node caught up.

Each node compacts its log into a snapshot every 10000 applied entries by default. `--snapshot-threshold N` changes that, and 0 turns it off.

Without Docker, start `kvserver` three times, for example `kvserver --id 1 --listen 127.0.0.1:50051 --data-dir /tmp/kv1 --peers 2=127.0.0.1:50052,3=127.0.0.1:50053`, then point `kvctl --endpoints ...` at all three.

`kvctl` exit codes: 0 success (deleting a missing key prints `not found` and still exits 0), 1 the operation failed or no node was reachable, 2 usage error, 3 `get` found no such key.

## Python client

`python/kvclient` is a small Python client with the same behaviour as the C++ `KvClient`: it follows NOT_LEADER redirects, retries on UNAVAILABLE and TIMEOUT, and bounds each call with a deadline. A put that ends in a timeout is indeterminate, it may still commit.
Install with `pip install -r python/requirements.txt`, then `cd python && python gen_stubs.py` generates the gRPC stubs from `proto/kv.proto` (they are not committed).
`python -m kvclient --endpoints a:50051,b:50051 put|get|delete|status|metrics` uses the same exit codes as `kvctl`.
Requires Python 3.10 or newer (CI runs 3.12). Run `python -m pytest python/tests`. Set `KV_BUILD_DIR` to a build directory with `kvserver` to also run the 3-node integration test.

## Metrics

Every node reports counters, gauges and latency histograms in its Status reply. Counters are the Put, Get and Delete requests that succeeded (`puts_ok`, `gets_ok`, `deletes_ok`) and the ones that failed, split by reason (`client_unavailable`, `client_timeouts`, `client_not_leader`, `client_invalid`, `client_wrong_shard`, `client_migrating`), the admin calls (`admin_calls_ok`, `admin_calls_denied`), plus Raft events (`elections_started`, `elections_won`, `pre_votes_started`, `snapshots_taken`, `snapshots_failed`, `snapshots_installed`, `entries_applied`). Gauges are `last_applied`, `snapshot_index`, `log_entries`, `store_keys` and `store_bytes`. Each request is counted once. Each operation also has a latency histogram in microseconds with buckets up to 1000, 5000, 20000, 100000, 500000 and above, plus a sum and a count. The histograms cover every request that reaches a handler, whatever its outcome, and the bucket counts are not cumulative.

```
$ kvctl --endpoints kv1:50051 metrics
kv1:50051 puts_ok=12
kv1:50051 client_not_leader=0
...
kv1:50051 put_latency_us_le_1000=3
kv1:50051 put_latency_us_le_inf=0
kv1:50051 put_latency_sum_us=45678
kv1:50051 put_latency_count=12
```

`kvctl metrics` takes no arguments, works with `--shards` like `status`, and exits 0 if at least one node answered (with `--shards`, if every shard has one). `python -m kvclient ... metrics` prints the same lines. Counters live in memory and start at zero when the process restarts. There is no Prometheus endpoint and no histogram export beyond this output. Polling Status does not change the counters.

## Sharding

Sharding splits the keyspace over several independent clusters. Each shard is its own Raft cluster. The client hashes every key (FNV-1a) into one of 256 slots, maps the slot to a shard, and sends the request to that shard's nodes.

To start two shards of three nodes each, give every node its shard flags and list only the peers of its own shard:

```bash
# shard 0
kvserver --id 1 --listen 127.0.0.1:50051 --data-dir /tmp/s0n1 --shard-id 0 --shard-count 2 --peers 2=127.0.0.1:50052,3=127.0.0.1:50053
# ... nodes 2 and 3 the same way, then shard 1 on ports 50061 to 50063 with --shard-id 1 --shard-count 2

S="0=127.0.0.1:50051,127.0.0.1:50052,127.0.0.1:50053;1=127.0.0.1:50061,127.0.0.1:50062,127.0.0.1:50063"
kvctl --shards "$S" put greeting hello
kvctl --shards "$S" get greeting
kvctl --shards "$S" status
```

`--admin-token-file PATH` turns on the admin RPCs that move slots between shards (`kvctl reshard` drives them, see below). The file holds one token (1 to 256 printable characters, no spaces, trailing newline ignored). It must be a regular file (not a symlink) owned by the user running the process or by root, at most 1 KiB, with `mode & 0027 == 0` (so 0400 or 0440, no group write, nothing for others); otherwise `kvserver` exits 2. Without the flag every admin RPC is refused. The token only guards the admin RPCs. It keeps accidental or careless clients out on a trusted network. It is no boundary against anyone who can reach the Raft port, which shares the listener and has no authentication, and there is no TLS, so the token travels in clear. A token holder has full control of the slot data. In Docker, mount the file read-only as a secret, owned by the container's user (the image runs as `kv`) with mode 0400 or 0440, and never put the token in `environment:` or in the image. A root-owned file passes the owner check, but the `kv` user cannot read it with mode 0400, and with mode 0440 only if the file's group is one of its groups. Upgrade every replica before the first admin call (see `docs/ARCHITECTURE.md`).

### Moving slots with `kvctl reshard`

```bash
kvctl --shards "$S" --admin-token-file /run/secrets/admin_token reshard --slots 0-9,40 --from 0 --to 1
kvctl --shards "$S" --admin-token-file /run/secrets/admin_token reshard --slots 0-9,40 --from 0 --to 1 --resume
kvctl --shards "$S" --admin-token-file /run/secrets/admin_token reshard --slots 40 --from 0 --to 1 --abort
```

Slots (0 to 255, a number, a range or a comma list) move one at a time from shard `--from` to shard `--to` (ids of the `--shards` spec). Writes to the slot being copied get MIGRATING and are retried by clients; everything else keeps working. `--resume` continues an interrupted run and `--abort` undoes one that has not reached the handoff; both work from the tables alone, on any machine. `--deadline-s N` (default 3600) bounds one run. The token file is read by kvctl under the same rules as the server's (the user running kvctl owns it or is root) and is never passed on the command line or printed. Progress goes to stdout. Exit codes: 0 done, 1 failed (the last stderr line says whether it was rolled back cleanly, the state is unknown, or the move is past the point of no return and needs `--resume`), 2 usage. Run only one `kvctl reshard` at a time. The coordinator sends the token in clear and trusts what the replicas answer: anyone who can intercept or forge replies on the network can steer it, including into purging a slot, so run it only on a trusted network. Details are in `docs/ARCHITECTURE.md`.

`docker-compose.sharded.yml` runs the same layout (services `kv-s0-1` to `kv-s0-3` and `kv-s1-1` to `kv-s1-3`, node ids 1 to 3 inside each shard). Start it with `docker compose -f docker-compose.sharded.yml up --build`. Host ports are 50051 to 50053 for shard 0 and 50061 to 50063 for shard 1, so it cannot run next to `docker-compose.yml`. From the host, use the `S` value above. Inside the network, use `--shards "0=kv-s0-1:50051,kv-s0-2:50051,kv-s0-3:50051;1=kv-s1-1:50051,kv-s1-2:50051,kv-s1-3:50051"`. The file passes the token to every node with `--admin-token-file /run/secrets/admin_token`. Create `./admin_token` next to the compose file first, owned by the image's `kv` user with mode 0400 (the header of the compose file shows the commands). Compose mounts it with the host file's owner and mode, and `kvserver` refuses to start if they are wrong. To move slots 100 to 127 from shard 0 to shard 1 from inside the network:

```bash
docker compose -f docker-compose.sharded.yml exec kv-s0-1 kvctl \
  --shards "0=kv-s0-1:50051,kv-s0-2:50051,kv-s0-3:50051;1=kv-s1-1:50051,kv-s1-2:50051,kv-s1-3:50051" \
  --admin-token-file /run/secrets/admin_token reshard --slots 100-127 --from 0 --to 1
```

The compose file has not been run in a container; CI only runs `docker compose config`. That includes the token mount and the command above.

`--shards` replaces `--endpoints` (using both is a usage error). `status` prints one block per shard, and each node line ends with `shard=<id>/<count>`, so a node started with the wrong shard flags is easy to spot. A node that gets a key it does not own answers WRONG_SHARD with a hint (the slot's owner shard and version). The C++ client keeps a per-slot owner cache, starting from the static map, and follows a newer valid hint (at most 8 redirects per call), ignoring older or invalid ones. A slot that is being moved answers MIGRATING, and the client retries the same shard with backoff until its deadline. With no usable hint it reads `GetSlotMap` from that shard's nodes once and retries if the slot changed. If none of that helps, the call fails with a "wrong shard" error. Both clients follow hints. The static map starts every slot at ver 1, so a hint with ver 1 can never correct it. Hints change one slot, but the `GetSlotMap` refresh can update many slots, and versions up to 2^40 are accepted, so a hostile server could wedge slots until the process restarts. This is the same trust domain as NOT_LEADER hints. A WRONG_SHARD or MIGRATING answer means that attempt did not apply the write, so it is never reported as done. A call that finally fails can still have `retried=true` from an earlier timed-out attempt, and then the write is indeterminate. With `--shards`, `status` exits 1 if any shard has no reachable node. `bench` also accepts `--shards`. With `--shard-count 1` the server never answers WRONG_SHARD.

The Python client routes too: `python -m kvclient --shards "<spec>" put|get|delete|status` takes the same spec and exit codes as `kvctl`, and `kvclient.ShardedClient` is the library form. It uses the same hash and shard formula as the C++ client, so both agree on where a key lives. It keeps a per-slot (owner, ver) cache seeded from that static layout: a WRONG_SHARD hint (`owner_shard`, `owner_ver`) moves that one slot if its version is newer and the call is retried there (at most 8 redirects), MIGRATING is retried on the same shard with backoff, and with no usable hint the client re-reads the slot tables with `GetSlotMap` and merges them per slot by highest version (refresh asks only the shard that answered, once per call). A stale or equal hint is retried on the same shard after a 50 ms to 500 ms backoff; the initial cached version is 1, so a hint with version 1 can never correct the static map. Each hop runs its own `KvClient` call, so the call deadline can be overrun by about one hop. `Result.retried` stays true across hops if any earlier attempt timed out, because that write may have applied; a WRONG_SHARD or MIGRATING answer itself is a definite non-application. When the redirect cap or deadline is hit the call raises `WrongShard`, a `KvError`.

Limits:

- The shard topology (which shards exist and their endpoints) is static, and changing the shard count means a new cluster. Slot ownership can be moved between running shards.
- There are no multi-key operations and no atomicity across shards.
- Every node of one shard must use the same shard id. Check it with `kvctl status`.
- The shard flags are not persisted, so pass them on every start.
- There is no TLS. Only the admin calls take a token.

## Live resharding

Slot ownership can move between running shards while clients keep reading and writing. The set of shards and their endpoints stays fixed. To add capacity, start a new shard with `--initial-slots none` (it owns no slots, and needs `--shard-count` above 1) and move slots to it.

Each shard keeps a replicated table of its 256 slots (owner, state, version), changed only through its Raft log. `kvctl reshard` moves one slot at a time from shard S to shard T in seven steps:

1. T starts importing the slot at the next version.
2. S marks the slot as exporting. Reads still work and writes get MIGRATING.
3. The coordinator copies the slot from S to T in pages.
4. Both shards compute a key count and a CRC32 of the slot. If they differ the move is rolled back.
5. S hands the slot off. This is the point of no return, and S stops serving the slot.
6. T commits the import and serves the slot.
7. S deletes its copy.

Behaviour that the tests check:

- A write that got OK is readable from the slot's owner after the move. Each replica checks ownership when it applies a log entry. A write that commits after the handoff is skipped, and its client gets WRONG_SHARD or MIGRATING.
- Only the slot being copied refuses writes. Other slots and all reads keep working. Between steps 5 and 6 the slot itself answers MIGRATING or WRONG_SHARD.
- Both clients follow the hints and retry. A call that ends in a timeout is still indeterminate, as without resharding.
- A Raft command with a slot ver above 2^40 is ignored by every replica, so a forged log entry cannot push a slot's version out of range.

The coordinator keeps no state. After a crash of `kvctl`, `--resume` reads the tables of both shards and continues, and `--abort` undoes a move that has not reached the handoff. If the coordinator dies and nobody resumes, the slot keeps answering MIGRATING to writes.

`tests/reshard_load_test.cpp` and `python/tests/test_integration.py` start two real 3-node shards. Writers (and deleters) run while a move goes out and back. Afterwards the tests read back every acknowledged write and delete. `scripts/chaos.py` does the same while it kills nodes, including both leaders, and the coordinator.

Caveats:

- Plaintext: the token and the copied data travel unencrypted.
- One coordinator at a time. A plain run refuses a slot that is mid-move, but two coordinators on the same slot are not supported.
- The topology is static. New shards need a new cluster, then a move.
- The Raft port has no authentication. The token does not protect against anyone who can reach it, so restrict the port at the network level.
- A WRONG_SHARD hint with a ver at the 2^40 ceiling makes a client keep that slot until the process restarts.
- Imports are written to the Raft log as IMPORT_DATA entries. The compaction threshold counts entries, not bytes, so a large move can grow the WAL before the next snapshot.
- Upgrade every replica of a shard before the first admin call.

## Benchmark and chaos test

```bash
kvctl --endpoints $E bench --threads 8 --ops 2000 --value-size 128 --read-ratio 0.5
python3 scripts/chaos.py --build-dir build
```

One run on a 4-core container, 3 nodes on localhost, half reads:

```
ops=2000 errors=0 seconds=1.10665 ops_per_sec=1807.25 p50_us=4053.09 p99_us=8332.78
```

Every write waits for an fsync on a majority, so this is bounded by disk latency. Treat it as a rough figure.

`chaos.py` starts a real cluster, writes 50 keys, kills the leader, checks for a new leader and no lost keys, restarts the node, then kills and restarts all three and checks again. A second phase runs a fresh cluster with `--snapshot-threshold 20`, writes 200 keys, kills a follower, writes 200 more, and checks that the restarted follower catches up and that all keys survive a full restart. A third phase runs 2 shards of 3 nodes, writes about 100 keys through `--shards`, checks that a shard 0 node rejects a shard 1 key, kills shard 0's leader while checking that shard 1 still takes writes, and then restarts all six nodes and checks every key. A fourth phase starts 2 shards of 3 nodes with an admin token file, runs a writer that records every acknowledged put, and moves 64 slots from shard 0 to shard 1 and back with `kvctl reshard`. While each move runs, the script kills and restarts nodes (the source leader, the target leader or a random one, at most one per shard at a time) and SIGKILLs the coordinator, which it then reruns with `--resume`. After each move it checks that exactly one shard serves each of the 256 slots. At the end it reads back every acknowledged write and checks its value. A few keys in the moved slots are rewritten throughout, and each must hold its last acknowledged value. `--seed N` makes the random choices repeatable. The run itself is not deterministic. CI does not run `chaos.py`.

## Known limits

- No TLS or peer authentication. The admin token only guards the admin RPCs (see Sharding).
- Sharding has no cross-shard operations (see Sharding).
- Compaction still pauses the applier while the store is copied. That takes about a second at the 256 MiB cap (measured 0.35 to 1.3 s). Serializing and writing run on a snapshot thread. A snapshot in flight holds the store plus one copy until serialization ends, and then the serialized string. The peak is about 2x the store plus the string, and steady RSS returns after the copy is released. A follower needs about 3x the store size in memory to install one. Stop() waits for an in-flight serializer (about 3.5 s at 200 MiB). A store over 256 MiB or 4M entries never compacts, so its log grows.
- Because there is no peer authentication, a client that claims a peer id can replace a node's whole state with an InstallSnapshot.
- The commit index is not persisted, and membership is fixed at startup.
- Pre-vote stops a restarted or partitioned honest node from disrupting a healthy leader. It does not stop a malicious peer: a forged real vote can still depose a leader or push a node to the maximum term. During a rolling upgrade, an old node treats a pre-vote as a real vote, so upgrade all nodes together.

## Mapping to the Collins Aerospace posting

| Posting asks for | Where it shows up |
| --- | --- |
| Multi-threaded, real-time software | `ThreadPool`, `std::shared_mutex` store, Raft timers and applier thread, per-RPC deadlines, admission limits |
| Multiprocessing and APIs | Separate `kvserver` processes over gRPC, a client library and CLI, process-level tests |
| C++ and Python | C++20 core, Python chaos script |
| Linux | fdatasync, signals, `O_NOFOLLOW` opens, Docker on Ubuntu |
| Git, Agile, code review | One stacked PR per step, a review pass on each, tests written first |
