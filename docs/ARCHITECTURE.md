# Architecture

## Layers

```
kvctl / KvClient
      |  gRPC (KvService: Put, Get, Delete, Status)
   KvServer ---- RaftNode ---- GrpcTransport ---- other nodes (RaftService)
      |              |
   KvStore      Wal x 2 (term and vote, log) + snapshot file
```

Each node runs one gRPC server that hosts both services. Clients may call any node. A follower answers NOT_LEADER with the leader's address, and `KvClient` follows it.

## Storage

`Wal` writes records as `[u32 length][u32 crc32][payload]` and calls `fdatasync` before returning. On open it replays the file and truncates a torn final record. A failed append is rolled back, records over 64 MiB are refused, and the file is opened with `O_NOFOLLOW` and mode 0600.

`RaftNode` uses two WALs. One holds the current term and vote and is written before any reply that depends on them. The other holds the log as tagged records: append an entry, truncate to an absolute index, or a base record that says which index the log starts at after compaction. `Wal::Rewrite` replaces a file atomically (temp file, fdatasync, rename, directory fsync).

A snapshot is a separate file, `raft_state.snap`: a header (magic, version, last index and term, length), the serialized store, and a CRC32 over both. It is written atomically and capped at 256 MiB. On start the node loads it and replays only the log after it. A snapshot that is present but corrupt, or that disagrees with the term file, stops the node from starting.

## Raft

The implementation follows the Raft paper, sections 5.2 to 5.4, and the thesis section on read-only queries.

- **Election.** Randomized timeouts, one vote per term, and the up-to-date log check. A node steps down on any higher term.
- **Replication.** The leader tracks `next_index` and `match_index` per follower. On a mismatch the follower returns `conflict_index`, the first index of its own conflicting term, so the leader backs off by a term instead of one entry. Batches are capped at 1 MiB, with at least one entry per batch.
- **Commit.** The leader advances the commit index only for entries of its current term that a majority holds. An applier thread feeds committed entries to the state machine in order.
- **Reads.** `ReadIndex` records the commit index, waits for a heartbeat round that started after the call to be acknowledged by a majority, then waits for the applier to reach that index. A minimum gap between rounds stops many concurrent readers from causing a heartbeat storm. A new leader proposes one no-op per term so it has something committed in its term.
- **Pre-vote.** A timer-fired node first asks for pre-votes at term+1 and starts a real election only if a majority would grant it. A pre-vote changes no state. Leaders, and nodes that heard from a leader within the minimum election timeout, refuse it, so a restarted or partitioned node does not push the term up and depose a healthy leader.
- **Compaction.** Once enough entries have been applied since the last snapshot (at least the threshold, and at least the store's approximate byte size divided by 4096), the applier thread copies the store in memory and hands the copy to a snapshot thread, which serializes it, writes the snapshot file and then rewrites the log from the snapshot index. The applier still pauses while the store is copied: about a second at the 256 MiB cap (measured 0.35 to 1.3 s). A snapshot in flight holds the store plus one copy until serialization ends, and then the serialized string. The peak is about 2x the store plus the string, and steady RSS returns after the copy is released. Stop() waits for an in-flight serializer (about 3.5 s at 200 MiB). Only one snapshot runs at a time. An installed snapshot that arrives meanwhile wins: the older one is discarded before it touches any file. Log indexes stay absolute. A failed snapshot is logged to stderr and retried later.
- **InstallSnapshot.** When a follower is behind the compacted log, a per-peer leader thread streams the snapshot in chunks of up to 1 MiB, with exponential backoff up to 2 s. The follower checks every field, tracks the CRC chunk by chunk, installs on its applier thread, and rolls back if it cannot persist the result. The transfer deadline grows with snapshot size.
- **Input checks.** `HandleAppendEntries` rejects stale terms and malformed entries before it changes anything, bounds-checks `prev_log_index`, and refuses to overwrite entries at or below the commit index.

## Concurrency rules

- The node mutex is never held across a transport call or the apply callback.
- `KvStore` uses a `std::shared_mutex`: many readers, one writer.
- Client Put, Get and Delete share a cap of 32 in-flight calls. Excess calls get UNAVAILABLE immediately, and Raft and Status traffic stays served.
- Metrics are relaxed atomic counters in `KvServer` (client outcomes and latency histograms) and `RaftNode` (elections, snapshots, applied entries), so counting takes no lock. Status adds the gauges from the existing accessors.
- Every peer RPC has a deadline, 300 ms by default, so a hung peer cannot stall heartbeats.

## Server write path

1. `KvServer` validates sizes (key 1 KiB, value 1 MiB) and tags the command with a unique request id.
2. `RaftNode::Propose` appends it and replicates it.
3. When the entry commits and applies, the waiting request is released. If the entry at that index is a different request's, because leadership changed, the caller gets UNAVAILABLE rather than a false OK.

## Sharding

The keyspace is split over N independent Raft clusters. `SlotOf` (FNV-1a modulo 256) gives a key's slot, and shard i of N owns slots [i*256/N, (i+1)*256/N). `ShardMap` holds the endpoints of each shard. `ShardedClient` keeps one `KvClient` per shard and routes each call by `ShardOf(key)`, so leader following and retries stay inside a shard.

A `kvserver` started with `--shard-id` and `--shard-count` checks the key of every Put, Get and Delete after admission and answers WRONG_SHARD for a key it does not own. Clients never retry or redirect on WRONG_SHARD, because it means the client's map and the cluster disagree. Status reports the node's shard id and count. Shards share nothing: there is no cross-shard transaction, no resharding, and the shard flags are not persisted.

## Testing

Snapshot tests cover each crash window of a compaction and install, and `scripts/chaos.py` kills and restarts real processes across a compaction. Raft tests run on a fake network that can drop, delay and partition. The suite was also run under ASan, UBSan and (for non-gRPC tests) TSan, and repeated with every core loaded. Fuzz runs sent about 657,000 malformed AppendEntries messages and checked that the commit index never passed the log and committed entries never changed.

## Not done

Membership changes, TLS and authentication, a persisted commit index, group commit in the WAL, and metrics.
