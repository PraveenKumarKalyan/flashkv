# FlashKV

A fault-tolerant, Redis-compatible (`RESP2`) key-value store implemented in **C++20**, backed by **Raft** consensus (with Multi-Raft sharding, dynamic cluster membership, TLS/ACL auth, and multi-region optimizations).

## Architecture

```mermaid
flowchart LR
    Client["Redis Client / redis-cli (TCP or TLS)"] -->|"RESP2 + AUTH/ACL"| Net["EventLoop (kqueue / epoll)"]
    Peers["Peer Nodes"] <-->|"Multiplexed Binary Raft RPCs"| Net
    Net -->|"Decoded Commands"| Node["ClusterNode (1..G Raft Groups)"]
    Net -->|"Inbound Raft RPCs"| Node
    Node -->|"Tick() / Step()"| Raft["Pure Sans-I/O RaftNode (Pre-Vote + ConfChange)"]
    Raft -->|"Meta / WAL / Snapshot"| WAL["WalStorage (CRC32 + fsync)"]
    Raft -->|"Committed Entries"| KV["ShardedStore (N shards + shared_mutex)"]
    Raft -->|"Outbound RPCs"| Net
```

## Features
- **RESP2 Wire Compatibility:** Incremental streaming parser supporting pipelined commands, binary payloads, `GET`, `SET`, `DEL`, `EXISTS`, `MGET`, `MSET`, `SETNX`, `APPEND`, `INCR`, `DECR`, `STRLEN`, `KEYS`, `DBSIZE`, `FLUSHDB`/`FLUSHALL`, `PING`, `INFO`, `AUTH`, `READONLY`/`READWRITE`, `CLUSTER`, and `QUIT`.
- **Cross-Platform Non-Blocking Reactor:** `kqueue` on macOS and `epoll` on Linux/Docker.
- **Raft Consensus (`RaftNode`):** Randomized elections, Pre-Vote, leader no-op barrier, fast log rollback, Section 5.4.2 commit rule, linearizable `ReadIndex` reads, `InstallSnapshot` compaction, and single-server `ConfChange` (`CLUSTER ADDNODE`, `ADDLEARNER`, `REMOVENODE`, `NODES`).
- **Multi-Raft Sharding (`--raft-groups=G`):** Hash-partitions the key space across `G` independent Raft groups multiplexed over shared peer TCP connections, with `-CROSSSLOT` validation on multi-key operations.
- **Security (TLS + ACL):** OpenSSL TLS (`--tls-cert`, `--tls-key`, `--tls-ca`), `--requirepass`, and role-based ACL users (`--acl-user=user:pass:readonly|readwrite`).
- **Multi-Region Support:** `--region`, `--preferred-region` election bias, Pre-Vote, non-voting learners, and `READONLY` follower reads (`--follower-read`).
- **Durable Persistence (`WalStorage`):** Atomic `meta.dat` (`currentTerm`, `votedFor`), IEEE CRC32-framed `wal.log` with torn-tail crash repair, and atomic `snapshot.dat` compaction.

## Quick Start

```bash
make build      # Build flashkv, flashkv_bench, and flashkv_tests (CMake + Ninja)
make test       # Run all 32 unit, fault-injection, security, WAL, and cluster tests
make tsan       # Run full test suite under ThreadSanitizer
make asan       # Run full test suite under AddressSanitizer + UBSan
make bench      # Build Release and run benchmark suite
```

### 60-Second Failover Demo

```bash
chmod +x scripts/demo_failover.sh
./scripts/demo_failover.sh
```

### Docker 3-Node Cluster (Linux `epoll`)

```bash
make docker-up
redis-cli -p 6379 PING
make docker-down
```

## Project Status
All core and extended milestones are complete and verified:
- **Consensus & Replication:** Raft leader election, Pre-Vote, log matching, Section 5.4.2 commit rule, `ReadIndex` linearizable reads, `InstallSnapshot` compaction, and dynamic `ConfChange` (`ADDNODE` / `ADDLEARNER` / `REMOVENODE`).
- **Scaling & Multi-Region:** Multi-Raft sharding (`--raft-groups=G`), `-CROSSSLOT` validation, `--preferred-region` election bias, and `READONLY` follower reads.
- **Security & Protocol:** OpenSSL TLS (`--tls-cert`/`--tls-key`/`--tls-ca`), constant-time `AUTH` + `readonly`/`readwrite` ACLs, and extended `RESP2` commands (`GET`, `SET`, `DEL`, `EXISTS`, `MGET`, `MSET`, `SETNX`, `APPEND`, `INCR`, `DECR`, `STRLEN`, `KEYS`, `DBSIZE`, `FLUSHDB`/`FLUSHALL`, `INFO`, `CLUSTER`, `PING`).
- **Verification:** `32/32` GoogleTest cases passing under Default, ThreadSanitizer, and AddressSanitizer + UBSan (`make test`, `make tsan`, `make asan`), 25 seeded fault-injection runs, Release benchmarks (`make bench`), and 3-node Linux `epoll` Docker Compose failover + restart durability.

## Documentation & Reports
- [Design Note](docs/design-note.md) — Consistency model, `ReadIndex`, Multi-Raft, `ConfChange`, TLS/ACL, and multi-region design
- [Fault-Injection Report](docs/fault-injection-report.md) — Safety invariants checked and the `seed=3` bug postmortem
- [Benchmark Report](docs/benchmark-report.md) — 1-node vs 3-node vs 5-node latency (`p50`/`p99`/`p99.9`), recovery time, and `redis-benchmark` comparison
