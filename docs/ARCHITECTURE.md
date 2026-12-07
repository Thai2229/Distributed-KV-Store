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

The keyspace is split over N independent Raft clusters. `SlotOf` (FNV-1a modulo 256) gives a key's slot, and shard i of N owns slots [i*256/N, (i+1)*256/N). `ShardMap` holds the endpoints of each shard. `ShardedClient` keeps one `KvClient` per shard and routes each call by a per-slot cache, so leader following and retries stay inside a shard. The cache starts from `ShardOf` at ver 1 and changes only through the rules under Client routing below.

A `kvserver` started with `--shard-id` and `--shard-count` checks the key of every Put, Get and Delete after admission and answers WRONG_SHARD for a key it does not own. Status reports the node's shard id and count. Shards share nothing: there is no cross-shard transaction. The shard flags are not persisted, but each shard's slot ownership is, in the replicated slot table below.

### Client routing (R5, C++)

`ShardedClient` holds a mutex-guarded array of (owner shard, ver) per slot. WRONG_SHARD carries (`owner_shard`, `owner_ver`). A hint is used only if `owner_shard` is below the shard count and differs from the shard that answered, and `1 <= owner_ver <= 2^40`. The static map starts every slot at ver 1, so a ver-1 hint never corrects it. A hint replaces the cached entry of that one slot only if its ver is higher, and an old hint from a lagging replica is ignored (the client pauses and asks again). A call follows at most 8 redirects and checks its retry deadline between hops. A WRONG_SHARD without a usable hint triggers one `GetSlotMap` read per call from the answering shard's nodes. The refresh path can update many slots. Entries are validated the same way and merged per slot by highest ver, and the call is retried if its slot changed. MIGRATING is retried on the same endpoint inside `KvClient` with the 50 ms to 500 ms backoff until the retry deadline. WRONG_SHARD and MIGRATING mean the write was skipped at apply time, so they are definite non-applications: they never report success and do not set `retried` by themselves. A timed-out attempt earlier in the same call still sets `retried`, so a final failure with `retried` set is indeterminate. Versions up to 2^40 are accepted, so a hostile server inside the trust domain can wedge slots until the process restarts. This is the same trust domain as NOT_LEADER hints. Both the C++ and Python clients follow these rules.

## Replicated slot table

Each shard keeps a `SlotTable` (owner, state and version per slot) inside its Raft state machine, next to the `KvStore`. Only log entries change it. `SlotCommand` entries start with the byte `S`, so they cannot be mistaken for a Put or Delete, and they apply in log order on every replica.

- **Initial table.** The first time a leader sees an uninitialized table it proposes SLOT_INIT, seeded from `--shard-id`, `--shard-count` and `--initial-slots`. `even` (the default) gives slot s to shard `ShardOfSlot(s, count)`, the same as the static `ShardMap`, so existing clients and compose files keep working. `none` makes this shard own nothing, for a new empty shard that slots are moved to, and needs `--shard-count > 1`. Apply ignores SLOT_INIT once the table exists. Until it applies (a pre-table log, or a legacy snapshot), the seed assignment at version 1 decides ownership.
- **Apply-time ownership.** A Put or Delete entry applies only if its slot is owned for writing at its own log position. Otherwise every replica skips it, and the waiting client gets WRONG_SHARD (with `owner_shard` and `owner_ver`) or MIGRATING, never OK. A write that was proposed before a HANDOFF applies. One committed after it does not. A Get checks the table after ReadIndex: owned and exporting slots are served, handed-off and not-owned slots answer WRONG_SHARD, importing slots answer MIGRATING. The leader also checks its local table before touching Raft, as a fast path. A follower that knows the leader answers NOT_LEADER instead, because its table may be stale; with no known leader it answers from its local table.
- **MIGRATING** (code 6) means the slot is being moved and the request was not applied. Retry the same shard after a short backoff. It is counted in `client_migrating`.
- **GetSlotMap** returns one replica's table (state, owner, peer, version per slot). It is a local read without ReadIndex, so a follower may lag.
- **Snapshots.** The payload is `"KVSS"`, a u32 version, the u32 table length, the serialized table, then the old `KvStore` payload. A payload without the magic is a legacy one: it restores into an uninitialized table, which the leader then seeds. A malformed table section fails the restore and leaves the state untouched. A snapshot written by another `--shard-id` is refused.
- **Apply path cost.** Apply holds the server mutex across the store operation, so reads of the same server wait for it. A write-only 3-node localhost bench (8 threads, 128-byte values) showed no measurable change against the code before the table (about 2.3k ops/s before and 2.4k after, within noise). The stall is longest for a PURGE (it deletes one slot, about 1/256 of the keys) and for an InstallSnapshot restore (the whole store is replaced under the mutex). Gets and Puts on that node wait for it.
- **Admin RPCs.** `AdminService` runs on the same port. `SlotAdmin` proposes one slot command (EXPORT_BEGIN, EXPORT_ABORT, HANDOFF, IMPORT_BEGIN, IMPORT_COMMIT, IMPORT_ABORT, PURGE) with slot, peer and ver, and answers once the leader has applied it: `applied` says whether apply accepted it, and the slot's state and ver as of that log position come with the reply. `ScanSlot` pages one slot in key order (cursor, 1 to 256 KiB per page) and `SlotChecksum` returns count and CRC32. Both are leader reads after ReadIndex and only work while the slot is EXPORTING or HANDED_OFF on this shard (checksum also while IMPORTING, so the target can be compared), else BAD_SLOT_STATE (code 7). `ImportBatch` proposes an IMPORT_DATA entry: slot, ver (the pending ver of the move), up to 1024 key/value pairs within the normal key and value limits and the Raft command limit. Apply writes it only while the slot is IMPORTING at that ver, so a batch that commits after an abort or for an old attempt is ignored on every replica. The leader also refuses a stale batch before proposing it. An applied IMPORT_ABORT deletes the slot's keys on every replica, which is safe because clients only got MIGRATING while the slot was importing. A follower answers NOT_LEADER with the leader's address. Requests are validated (slot below 256, ver from 1 to 2^40, peer below the shard count and not this shard, `peer` 0 for kinds that do not use it, size caps) and answered INVALID_ARGUMENT without touching Raft. At most 8 admin calls run at once; more fail with UNAVAILABLE. A checksum walks one slot under the server mutex, like a PURGE.
- **Admin token.** Admin RPCs need the token from `--admin-token-file` in the gRPC metadata `x-admin-token` (exactly one value, constant-time comparison). Without that flag every admin RPC is refused with PERMISSION_DENIED. `kvserver` opens the file once without following symlinks and checks that same descriptor: a regular file, at most 1 KiB, owned by the user running the process (effective uid) or root, mode `& 0027 == 0` (so 0400 or 0440, no group write, nothing for others), holding 1 to 256 printable ASCII characters without spaces (trailing CR/LF is stripped). Anything else makes `kvserver` exit 2. The token is never logged. Each denied call logs one stderr line (method and peer address, at most 10 per second), and each applied HANDOFF, PURGE, IMPORT_ABORT or EXPORT_ABORT logs its slot and ver on every replica.
- **The token is not a security boundary by itself.** The listener has no TLS, so the token and the copied data travel in clear. `RaftService` shares the port and has no authentication at all: anyone who can reach the port can already replace a node's whole state with InstallSnapshot, or force a term. Treat the token as protection against accidents and careless clients on a trusted network. Restrict the port at the network level. Whoever holds the token has full control of the slot data: they can read any exporting slot, and hand off, purge or abort slots.
- **Admin semantics for the coordinator (R4).** `applied=false` together with a `slot_state` that matches what the command would have produced means an earlier attempt already took effect (replay or retry): treat it as success. `applied=false` with any other `slot_state` means the command was refused. `admin_calls_denied` counts only calls refused for the token; a call refused for the in-flight cap fails with UNAVAILABLE and is counted nowhere. A ScanSlot page is cut so that an ImportBatch of exactly that page always fits the Raft command limit (at least one entry; one entry always fits), but it still sorts the page's slot candidates on every call, so paging a very large slot is quadratic, and it holds the server mutex while it copies the page.
- **Mixed versions.** A server that does not know IMPORT_DATA would skip it and diverge from one that applies it. Upgrade every replica of a shard to this version before sending any admin call.
- **Docker and compose.** The image runs as the `kv` user (`useradd --system`), and the token file must be owned by that user or root. Pass it as a file secret or a read-only bind mount, mode 0400 (owner `kv`, or the uid you set with `user:`) or 0440, and point `--admin-token-file` at it. Do not put the token in `environment:`, in a compose file, or in the image. Example for a service run with `user: "1000:1000"` and a host file `./admin_token` that uid 1000 owns with mode 0400:

  ```yaml
  services:
    kv1:
      user: "1000:1000"
      command: ["--id", "1", "--listen", "0.0.0.0:50051", "--data-dir", "/data", "--admin-token-file", "/run/secrets/admin_token"]
      volumes: ["./admin_token:/run/secrets/admin_token:ro"]
  ```

- **Cross-shard ordering caveat.** One shard's table cannot see another's. Each server guards what it can alone: HANDOFF only after EXPORT_BEGIN at that ver, ImportBatch only while importing at that ver, IMPORT_ABORT drops the imported keys. It cannot stop the importing shard from accepting IMPORT_COMMIT before the source's HANDOFF. The coordinator (`kvctl reshard`, R4) must send IMPORT_COMMIT only after the source's HANDOFF succeeded, and must verify both checksums before HANDOFF.

## Resharding (`kvctl reshard`)

`kvctl --shards SPEC --admin-token-file PATH reshard --slots 5,10-20 --from S --to T` moves slots one at a time, using the admin RPCs. The token file is read by kvctl (never put on the command line, never printed). `--resume` continues and `--abort` undoes an unfinished move; exit codes are 0 done, 1 failed, 2 usage. Per slot, with `ver = source ver + 1` (the target's ver is below it, or the source first consumes the difference with an EXPORT_BEGIN/EXPORT_ABORT pair):

1. target IMPORT_BEGIN, 2. source EXPORT_BEGIN (writes now get MIGRATING), 3. ScanSlot pages from the source leader into ImportBatch on the target, 4. SlotChecksum on both (count and CRC32 must match; the source is frozen), 5. source HANDOFF (point of no return), 6. target IMPORT_COMMIT, 7. source PURGE.

- **No local state.** Every decision is re-derived from the slot tables: GetSlotMap of all replicas of a shard, merged to the most advanced (ver, state), plus the `slot_state` of each reply, which is the state at that command's log position. A crashed run is continued by `--resume` from any machine.
- **Unknown results.** A command that gets no final reply (TIMEOUT, UNAVAILABLE after bounded retries with backoff) is treated as unknown and the tables are re-read. Success is only accepted if the state proves it. Commit is sent only after the source shows HANDED_OFF at the new ver (reply and a re-read), purge only after the target shows OWNED at that ver.
- **Rollback before the handoff** aborts the source first and confirms it (an EXPORT_ABORT reply fixes the source's state at its log position: aborted, never begun, or already handed off), then aborts the target. If the source turns out to be handed off, the move rolls forward and the target is never aborted. If the source's state cannot be learned, nothing is sent to the target and the run stops: use `--resume`. After the handoff the coordinator only retries IMPORT_COMMIT and PURGE. A resume after the handoff re-checks the checksums while the target still imports and refuses to commit on a mismatch.
- **Leader hints** are followed only if they name a node of the `--shards` spec, so the admin token is never sent elsewhere.
- **Trust and limits.** The coordinator sends the token in clear and bases decisions on replies nobody authenticates: GetSlotMap has no token, and without TLS any admin reply can be forged. A man in the middle or a lying replica can therefore steer it, including into a PURGE or a refused move; use it on a trusted network only. It narrows what a lying peer can do: a replica that answers for another shard id or reports a ver above 2^40 is ignored, a target more than 8 vers ahead of the source is refused instead of caught up, the copy stops at `max_pages`, `max_bytes`, a page larger than requested plus one entry, or more than 8 empty pages in a row (and rolls back), and a run has a deadline (`--deadline-s`, default one hour; a rollback is not cut short by it). Channels ignore `http_proxy`/`https_proxy`, so the token and data go straight to the listed nodes.
- **Reading a failure.** The last line says one of: rolled back cleanly (both shards serve as before), state unknown (an abort could not be confirmed; check both shards, then `--resume` or `--abort`), or past the point of no return (`--resume`). A rollback that finds the handoff applied re-checks the checksums before it commits, like `--resume`.
- **A slot left HANDED_OFF on the source.** If an operator moves a slot on from the target before `--resume` purged the source, the source keeps a HANDED_OFF slot with an old copy of the data. It is not served, so this is harmless, but that shard cannot import the slot again. Free it by sending the source a PURGE for the slot with its recorded ver (visible in GetSlotMap) through the SlotAdmin RPC with the admin token; there is no `kvctl` command for this.
- **One coordinator at a time.** The tables carry the pending ver of an attempt but not who runs it, so a plain run refuses to start while either shard shows a move of the slot in progress (use `--resume` or `--abort`). Two coordinators working on the same slot at once are not supported: aborts consume the attempted ver, so late commands of an aborted attempt never apply, but one coordinator could abort the other's attempt or race it to the point of no return (both stay safe for the data, one of them fails).

## Testing

Snapshot tests cover each crash window of a compaction and install, and `scripts/chaos.py` kills and restarts real processes across a compaction. Raft tests run on a fake network that can drop, delay and partition. The suite was also run under ASan, UBSan and (for non-gRPC tests) TSan, and repeated with every core loaded. Fuzz runs sent about 657,000 malformed AppendEntries messages and checked that the commit index never passed the log and committed entries never changed.

## Not done

Membership changes, TLS and authentication, a persisted commit index, and group commit in the WAL.
