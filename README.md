# FlashKV

A fault-tolerant, Redis-compatible (`RESP2`) key-value store implemented in **C++20**, backed by **Raft** consensus (with Multi-Raft sharding, dynamic membership, OpenSSL TLS/ACL auth, and multi-region optimizations).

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
    Node -->|"Outbound RPCs"| Net
```

## Features
- **RESP2 Wire Compatibility:** Incremental streaming parser supporting pipelined commands, binary payloads, `GET`, `SET`, `DEL`, `EXISTS`, `MGET`, `MSET`, `SETNX`, `APPEND`, `INCR`, `DECR`, `STRLEN`, `KEYS`, `DBSIZE`, `FLUSHDB`/`FLUSHALL`, `PING`, `INFO`, `AUTH`, `READONLY`/`READWRITE`, `CLUSTER`, and `QUIT`.
- **Cross-Platform Non-Blocking Reactor:** `kqueue` on macOS and `epoll` on Linux/Docker.
- **Raft Consensus (`RaftNode`):** Randomized elections, Pre-Vote, leader no-op barrier, fast log rollback, Section 5.4.2 commit rule, linearizable `ReadIndex` reads, `InstallSnapshot` compaction, and single-server `ConfChange` (`CLUSTER ADDNODE`, `ADDLEARNER`, `REMOVENODE`, `NODES`).
- **Multi-Raft Sharding (`--raft-groups=G`):** Hash-partitions the key space across `G` independent Raft groups multiplexed over shared peer TCP connections, with `-CROSSSLOT` validation on multi-key operations.
- **Security (TLS + ACL):** OpenSSL TLS (`--tls-cert`, `--tls-key`, `--tls-ca`), `--requirepass`, and role-based ACL users (`--acl-user=user:pass:readonly|readwrite`).
- **Multi-Region Support:** `--region`, `--preferred-region` election bias, Pre-Vote, non-voting learners, and `READONLY` follower reads (`--follower-read`).
- **Durable Persistence (`WalStorage`):** Atomic `meta.dat` (`currentTerm`, `votedFor`), IEEE CRC32-framed `wal.log` with torn-tail crash repair, and atomic `snapshot.dat` compaction.

## Prerequisites & Quick Start
Requires **CMake >= 3.20**, **Ninja**, a **C++20** compiler (`Clang` or `GCC`), **OpenSSL**, and optionally **Docker / Docker Compose** and **`redis-cli`**.

```bash
make build      # Build flashkv, flashkv_bench, and flashkv_tests (CMake + Ninja)
make test       # Run all 32 unit, fault-injection, security, WAL, and cluster tests
make tsan       # Run full test suite under ThreadSanitizer
make asan       # Run full test suite under AddressSanitizer + UBSan
make bench      # Build Release and run benchmark suite
```

### Example CLI Usage
```bash
# Single-node mode with password auth
./build-release/flashkv --single-node --client-addr=127.0.0.1:6379 --requirepass=secret

# 3-node cluster node with 4 Raft groups and follower reads enabled
./build-release/flashkv --id=1 --client-addr=127.0.0.1:6379 --peer-addr=127.0.0.1:7001 \
  --peers=1=127.0.0.1:7001,2=127.0.0.1:7002,3=127.0.0.1:7003 \
  --data-dir=./data/node1 --raft-groups=4 --follower-read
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

## Project Status & Headline Results
- **Test & Sanitizer Suite:** `32/32` GoogleTest cases pass under Default, ThreadSanitizer, and AddressSanitizer + UBSan, including 25 seeded `SimCluster` fault-injection runs (packet drop/duplication/reordering, partitions, crashes, snapshots).
- **Benchmarks (Apple M4, Release):**
  - Single-node (`redis-benchmark -c 50 -n 50000`): **199,203 ops/sec** (`SET`), **193,798 ops/sec** (`GET`)
  - Sequential 3-node Raft (`--fsync=none`): **21,986 ops/sec** `SET` (`p50 = 42.6 µs`), **28,617 ops/sec** `GET` (`ReadIndex`, `p50 = 33.0 µs`)
  - Leader failover recovery (`kill -> first committed SET`): **265.2 ms**
- **Docker Durability:** Verified 3-node Linux `epoll` failover (`2s` recovery) and full volume-preserved restart (`docker-compose down` -> `up -d`).
- **Remaining Non-Goals:** Cross-group 2PC transactions, non-string Redis types/TTLs, chunked multi-GB snapshot streaming, WAL group-commit batching, live multi-datacenter WAN benchmarks, and clock-bound leader leases (see [Project Abstract](docs/project-abstract.md)).

## Documentation & Reports
- [Project Abstract](docs/project-abstract.md) — Updated goals, architecture summary, and remaining non-goals
- [Design Note](docs/design-note.md) — Consistency model, `ReadIndex`, Multi-Raft, `ConfChange`, TLS/ACL, and multi-region design
- [Fault-Injection Report](docs/fault-injection-report.md) — Safety invariants checked and the `seed=3` bug postmortem
- [Benchmark Report](docs/benchmark-report.md) — 1-node vs 3-node vs 5-node latency (`p50`/`p99`/`p99.9`), recovery time, and `redis-benchmark` comparison
