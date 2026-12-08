# FlashKV Design Note

## 1. Consistency Guarantees & Protocol Choices

FlashKV provides **linearizable** single-key operations (`SET`, `DEL`, `GET`, `EXISTS`) as long as a majority quorum (`N/2 + 1`) of nodes is reachable:

- **Write path:** Mutations are serialized into a compact binary format and appended to the leader's Raft log. The leader persists the entry to its Write-Ahead Log (`wal.log`) and broadcasts `AppendEntries` to peers. Only after a majority of nodes persist the entry and `RaftNode` advances `commit_index_` (following Raft Section 5.4.2's rule that a leader only commits entries from its own current term by counting replicas) is the command applied to `ShardedStore` and acknowledged to the client.
- **Read path (`ReadIndex`):** Serving `GET` directly from the leader's local map is unsafe if the leader was partitioned and a new leader has already been elected in a higher term. To prevent stale reads without writing every `GET` to the Raft log, FlashKV implements Raft's `ReadIndex`:
  1. On receiving a `GET` or `EXISTS`, the leader records `target_index = max(commit_index_, leader_noop_index_)` and tags a heartbeat sequence number (`heartbeat_seq`).
  2. The leader broadcasts `AppendEntries` heartbeats carrying `heartbeat_seq`.
  3. Once a majority of peers acknowledge `heartbeat_seq` (proving this node is still the valid leader for its term) and `last_applied_ >= target_index`, the read executes against `ShardedStore`.
  4. If leadership is lost or a higher term is observed before confirmation, pending reads fail cleanly with `-ERR not leader`.
- **Leader no-op barrier:** Immediately upon winning an election, the leader appends a `kNoOp` entry in its current term. Replicating this entry ensures `commit_index_` catches up to all previously committed entries before `ReadIndex` serves reads.
- **Follower routing:** Followers reject direct client reads and mutations with `-ERR not leader (leader_id=<id>)` rather than silently proxying requests, keeping routing explicit and predictable in client/benchmark harnesses.

---

## 2. Persistence, Durability & Crash Recovery

Raft's safety proof relies on persisting `currentTerm`, `votedFor`, and log entries to stable storage **before** sending outbound RPC responses or advancing commit state:

- **Metadata (`meta.dat`):** Written via `write(meta.tmp) -> fsync -> rename(meta.tmp, meta.dat) -> fsync(dir)`. Atomic rename prevents torn writes on `currentTerm` or `votedFor` across crashes.
- **Write-Ahead Log (`wal.log`):** Append-only records framed with `[length | IEEE CRC32 | type | payload]`. Log suffix conflicts during leader changes are recorded as append-only `kTruncate(from_index)` records so log repairs remain O(1) and crash-safe.
- **Crash recovery:** On startup, `WalStorage::OpenAndLoad` verifies `meta.dat` and `snapshot.dat` CRCs, then scans `wal.log`. If the *final* record has an incomplete length or CRC mismatch (indicating a crash mid-write), `wal.log` is truncated back to the last valid record offset. A CRC mismatch in the middle of the file fails startup explicitly rather than silently discarding committed history.
- **Latency tradeoff (`--fsync=always` vs `--fsync=none`):** Requiring synchronous `fsync` on every client write doubles sequential `3-node SET` latency on local NVMe (`42.6 µs` to `90.8 µs`) and would dominate over network RTT on cloud block storage.

---

## 3. Snapshots & Log Compaction

Unbounded Raft logs exhaust disk and slow down recovery:

- Once `last_applied_ - snapshot_index_ >= snapshot_threshold`, `ClusterNode` captures a consistent point-in-time `ShardedStore` snapshot (acquiring shard `shared_mutex`es in ascending shard order to avoid deadlocks), writes `snapshot.dat` atomically, rewrites `wal.log` with only entries `> last_included_index`, and calls `RaftNode::CompactLog`.
- When a follower falls behind `leader.SnapshotIndex()`, `SendAppendOrSnapshot` sends `InstallSnapshotReq` containing the serialized KV state and `(last_included_index, last_included_term)`.
- **Index safety:** `InstallSnapshotResp` echoes `last_included_index` so delayed responses from older snapshots cannot falsely advance `match_index_` past a newer local snapshot (caught by fault-injection `seed=3`).

---

## 4. Concurrency & I/O Architecture

- **Reactor:** A cross-platform `EventLoop` uses `kqueue` on macOS and `epoll` on Linux, keeping all Raft state transitions, peer framing, and WAL writes on the event-loop thread—eliminating lock contention around Raft state.
- **State machine:** `ShardedStore` uses cache-line-aligned shards with per-shard `std::shared_mutex` and C++20 transparent `string_view` hashing. All multi-shard operations (`DEL`, `EXISTS`, `SerializeSnapshot`, `RestoreSnapshot`) acquire shard locks in ascending shard-index order, verified race-free under ThreadSanitizer.

---

## 5. Multi-Raft Sharding, Dynamic Membership, Security & Multi-Region Extensions

Beyond the core single-group Raft engine, FlashKV implements the full set of distributed systems extensions:

1. **Multi-Raft Sharding (`--raft-groups=G`):** Key-space hash partitioning assigns each key to one of `G` independent `RaftNode` + `WalStorage` + `ShardedStore` groups. All `G` groups multiplex RPCs (tagged with `group_id`) over the same `PeerTransport` TCP connections. Multi-key requests spanning multiple groups return `-CROSSSLOT`.
2. **Dynamic Membership (`ConfChange`):** Single-server membership changes (`CLUSTER ADDNODE`, `ADDLEARNER`, `REMOVENODE`, `NODES`) are replicated as `EntryType::kConfChange` log entries, enforcing Raft Section 4.1's invariant of at most one uncommitted configuration change at a time, and persisted in `snapshot.dat` + `InstallSnapshotReq`.
3. **Security (TLS + ACL):** `TcpConnection` wraps OpenSSL non-blocking `SSL_do_handshake` / `SSL_read` / `SSL_write` cleanly inside `EventLoop`, while `RespServer` enforces constant-time password verification (`--requirepass`) and `readonly`/`readwrite` ACL roles (`--acl-user`).
4. **Multi-Region & Cross-Region Latency:** `RaftNode` supports Pre-Vote (`RequestVoteReq.is_prevote`, preventing term inflation from partitioned remote nodes), `--preferred-region` election timeout biasing, non-voting read-only Learners, and `READONLY` local follower reads (`--follower-read`) to avoid cross-region `ReadIndex` WAN round-trips.
