# FlashKV — Project Abstract & Detailed Description

## Abstract
FlashKV is a fault-tolerant, Redis-compatible (`RESP2`) key-value store written in **C++20** that preserves linearizable correctness across node crashes, restarts, and network partitions. Each node combines a cross-platform non-blocking I/O reactor (`kqueue` on macOS, `epoll` on Linux), a streaming `RESP2` protocol parser, OpenSSL TLS and role-based ACL authentication, and a sharded, thread-safe in-memory store. Nodes coordinate via the **Raft** consensus algorithm—supporting leader election, Pre-Vote, log replication, quorum commits, `ReadIndex` linearizable reads, `InstallSnapshot` log compaction, dynamic single-server membership changes (`ConfChange`), and optional Multi-Raft key-space sharding (`--raft-groups=G`). Durability is backed by atomic metadata files, a CRC32-framed Write-Ahead Log (`wal.log`), and atomic snapshot compaction. Correctness is verified across 32 tests under ThreadSanitizer and AddressSanitizer + UBSan, including a deterministic fault-injection simulator across 25 random seeds and live 3-node Docker Compose failover and volume-restart durability checks. Performance is benchmarked across 1-, 3-, and 5-node clusters and compared directly against `redis-server` using `redis-benchmark`, quantifying the exact latency cost of quorum consensus, `ReadIndex` heartbeats, and `fsync`.

---

## 1. Problem Statement
Single-node data stores have a single point of failure: when the host crashes or disk fails, availability and durability are lost. Replicating state across nodes improves fault tolerance, but delayed, dropped, duplicated, or reordered messages and network splits can cause split-brain or lost acknowledged writes without a consensus protocol. FlashKV implements Raft consensus in C++20 to replicate a Redis-compatible key-value store with explicit linearizability guarantees.

## 2. Goals (Implemented)
- **RESP2 compatibility:** Work unmodified with `redis-cli` and `redis-benchmark` across `GET`, `SET`, `DEL`, `EXISTS`, `MGET`, `MSET`, `SETNX`, `APPEND`, `INCR`, `DECR`, `STRLEN`, `KEYS`, `DBSIZE`, `FLUSHDB`/`FLUSHALL`, `PING`, `INFO`, `AUTH`, `READONLY`/`READWRITE`, `CLUSTER`, and `QUIT`.
- **Quorum fault tolerance:** Replicate data across 3- or 5-node Raft clusters tolerating minority failures with bounded-time failover (~265 ms).
- **Linearizable safety:** Guarantee via Raft Section 5.4.2 and `ReadIndex` that acknowledged writes are never lost or overwritten and reads never return stale data from a deposed leader (with optional `READONLY` follower reads when explicitly enabled).
- **Dynamic membership & Multi-Raft:** Support live `CLUSTER ADDNODE`/`ADDLEARNER`/`REMOVENODE` (`ConfChange`) and optional Multi-Raft key-space sharding (`--raft-groups=G`) multiplexed over shared peer TCP links.
- **Security:** Support OpenSSL TLS (`--tls-cert`, `--tls-key`, `--tls-ca`), `--requirepass`, and `readonly`/`readwrite` ACL roles (`--acl-user`).
- **Log compaction & crash recovery:** Persist `currentTerm`, `votedFor`, and CRC32-framed WAL entries; repair torn WAL tails on crash; and catch up lagging followers via `InstallSnapshot`.
- **Quantified evaluation:** Measure `p50`/`p99`/`p99.9` latency and throughput across 1-, 3-, and 5-node clusters and compare against `redis-benchmark`.

## 3. Remaining Non-Goals & Scope Boundaries
While the original stretch items (Multi-Raft sharding, dynamic membership, TLS/ACL auth, extended string/admin commands, and multi-region Pre-Vote/follower-read optimizations) are now implemented, the following remain intentionally out of scope:
- **Cross-shard distributed transactions (2PC):** Multi-key operations spanning distinct Multi-Raft groups return `-CROSSSLOT` rather than coordinating two-phase commit across Raft groups.
- **Non-string Redis data structures & TTL expiration:** Lists, Hashes, Sets, Sorted Sets, Pub/Sub, Lua scripting, and background key TTL eviction are omitted.
- **Multi-GB streaming snapshots & WAL group-commit batching:** `InstallSnapshotReq` transfers snapshots in a single framed payload, and `Propose` appends entries without cross-client WAL `fsync` batching.
- **Production multi-datacenter WAN tuning:** Although Pre-Vote, `--preferred-region` election bias, Learners, and `READONLY` follower reads are implemented, cross-region WAN deployment benchmarks and automated clock-bound leader leases are not included.

## 4. Verification & Deliverables
- **Tests:** `make test`, `make tsan`, and `make asan` execute all 32 GoogleTest cases (unit tests, 25 seeded `SimCluster` fault-injection runs, OpenSSL TLS + ACL tests, WAL crash-recovery tests, and 3-node/4-group integration tests).
- **Benchmarks & Reports:** [benchmark-report.md](benchmark-report.md), [fault-injection-report.md](fault-injection-report.md), and [design-note.md](design-note.md).
- **Containers & Demo:** [Dockerfile](../Dockerfile), [docker-compose.yml](../docker-compose.yml), and [demo_failover.sh](../scripts/demo_failover.sh).
