# Fault-Injection & Verification Report

## 1. Verification Strategy

FlashKV's Raft core (`RaftNode`) is implemented in a pure **sans-I/O** style: it performs no socket calls, thread spawns, or wall-clock reads. Every transition is driven by `Tick()` and `Step(RpcMessage)`, returning outbound RPCs, persistence deltas, committed log entries, and ready `ReadIndex` completions.

This allows the exact same production state machine to run inside a deterministic discrete-tick simulator (`tests/sim_cluster.hpp`) with seeded fault injection, as well as inside the multi-threaded TCP + WAL runtime (`tests/cluster_int_test.cpp`) under **ThreadSanitizer** and **AddressSanitizer + UBSan**.

---

## 2. Continuous Safety Invariants Checked

On every simulated tick and RPC delivery across all runs, `SimCluster` asserts:

1. **Election Safety:** At most one node ever transitions to `Role::kLeader` for any given `Term`.
2. **Log Matching:** For every pair of live nodes `(A, B)`, if `A` and `B` contain entries with identical `(index, term)`, every preceding entry above `max(snapshotIndex_A, snapshotIndex_B)` matches identically in term and payload.
3. **State Machine Safety:** No two nodes ever apply different entries `(term, type, data)` at the same log index.
4. **Linearizable Durability:** Every acknowledged write (`SET` / `DEL`) committed by Raft is applied to `ShardedStore` in index order and matches a sequential ground-truth store at convergence across all live nodes.

---

## 3. Test Suites Executed

| Suite | Scope | Sanitizers |
| :--- | :--- | :--- |
| `RespParserTest` / `RespMutationCodecTest` | Chunked RESP2 frames, pipelining, binary payloads, arity errors | Default, TSan, ASan |
| `ShardedStoreTest` | Multi-shard locking order, extended commands (`MSET`/`INCR`/`KEYS`), snapshots, 8-thread stress | Default, TSan, ASan |
| `EventLoopTest` / `TcpConnectionTest` / `RespServerTest` | `kqueue` reactor, `Post()` wakeups, fragmented TCP RESP pipelining | Default, TSan, ASan |
| `AuthManagerTest` / `TlsAndAuthRespTest` | Constant-time `AUTH`, `readonly`/`readwrite` ACLs, OpenSSL TLS handshake & encrypted RESP | Default, TSan, ASan |
| `RaftNodeTest` | Pre-Vote, dynamic `ConfChange` (add/remove/learner), Sec. 5.4.2 commit rule, `ReadIndex` | Default, TSan, ASan |
| `RaftSimTest` (25 random seeds) | 5-node & 3-node clusters with 15% packet drop, 10% duplication, 1–5 tick reordering, asymmetric partitions, leader crash/restart, and log compaction | Default, TSan, ASan |
| `WalStorageTest` | Atomic `meta.dat`, CRC32 `wal.log`, truncation records, torn-tail crash repair, mid-log corruption rejection, snapshot compaction | Default, TSan, ASan |
| `ClusterIntTest` | End-to-end 3-node TCP cluster, 4-group Multi-Raft (`-CROSSSLOT`), dynamic `ADDNODE`, `READONLY` follower reads, compaction, leader kill + failover, disk restart | Default, TSan, ASan |

All **32/32** GoogleTest cases across **16 test suites** pass under Default, ThreadSanitizer, and AddressSanitizer + UBSan.

---

## 4. Failure Postmortem: Bug Caught by `seed=3`

During initial fault-injection runs of `RaftSimTest.RandomizedFaultInjectionWithCrashesPreservesAllInvariants`, **seed 3** failed convergence on `node 2`:

- **Symptom:** After healing a minority partition and dropping packet loss to 0%, `node 2` remained stuck at `commitIndex=22, snapshotIndex=22`, while `leader 4` had `commitIndex=31, snapshotIndex=31` and `match_index_[2]=31, next_index_[2]=32`.
- **Root Cause:** `InstallSnapshotResp` originally carried only `{term, success}`. When `leader 4` sent `InstallSnapshotReq(last_included_index=22)` and later compacted again up to index `31`, a delayed `InstallSnapshotResp` from the earlier snapshot arrived. `HandleInstallSnapshotResp` read the leader's *current* `snapshot_->last_included_index` (`31`) instead of the index the follower actually installed (`22`), advancing `match_index_[2]` to `31`. Subsequent `AppendEntries` heartbeats (`prev_log_index=31`) failed on `node 2`, but `next_index_` rollback was clamped to `>= match_index_[2] + 1 = 32`, permanently preventing `InstallSnapshotReq(31)` from being sent.
- **Fix:** Added `last_included_index` to `InstallSnapshotResp` (in `types.hpp` and `rpc_codec.cpp`), echoed `req.last_included_index` from `HandleInstallSnapshot`, and updated `HandleInstallSnapshotResp` to advance `match_index_` strictly using `resp.last_included_index`. Re-running all 25 seeds passed immediately across all sanitizers.
