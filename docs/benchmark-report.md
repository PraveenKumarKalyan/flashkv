# FlashKV Benchmark Report

## 1. Test Environment

- **Machine:** Apple M4 (10 CPU cores, `arm64`)
- **Memory:** 16 GiB RAM
- **Operating System:** macOS 27.2.1 (Build `26B131`)
- **Compiler:** AppleClang `21.0.0`, C++20, `-DCMAKE_BUILD_TYPE=Release`
- **Network:** Loopback TCP (`127.0.0.1`, `TCP_NODELAY`, `kqueue` event loop)

---

## 2. Quorum Replication & Latency Breakdown (`flashkv_bench`)

Sequential single-client latency (`p50`, `p99`, `p99.9`) and throughput across single-node FlashKV, 3-node Raft, and 5-node Raft clusters:

| Configuration | Ops | Throughput (ops/sec) | p50 (µs) | p99 (µs) | p99.9 (µs) |
| :--- | ---: | ---: | ---: | ---: | ---: |
| `1-node SET` (in-memory) | 5,000 | 59,601 | 12.3 | 58.3 | 62.5 |
| `1-node GET` (in-memory) | 5,000 | 79,170 | 12.0 | 30.1 | 52.3 |
| `3-node SET` (`--fsync=none`) | 2,000 | 21,986 | 42.6 | 87.8 | 135.1 |
| `3-node GET` (`ReadIndex`, `--fsync=none`) | 2,000 | 28,617 | 33.0 | 82.4 | 95.6 |
| `5-node SET` (`--fsync=none`) | 2,000 | 16,925 | 53.6 | 109.3 | 135.7 |
| `5-node GET` (`ReadIndex`, `--fsync=none`) | 2,000 | 23,695 | 39.0 | 88.4 | 125.1 |
| `3-node SET` (`--fsync=always`) | 300 | 11,161 | 90.8 | 137.3 | 172.9 |
| `3-node GET` (`ReadIndex`, `--fsync=always`) | 300 | 45,061 | 21.3 | 34.7 | 62.6 |

### Leader Failover Recovery Time
- **3-node cluster (`kill leader -> first committed SET on new leader`):** **265.2 ms**
  *(Matches the configured 150–300 ms randomized election timeout window with 10 ms Raft ticks.)*

---

## 3. Comparison with `redis-benchmark`

Both `flashkv --single-node` and `redis-server 8.12.1` (persistence disabled: `--save "" --appendonly no`) were benchmarked with `redis-benchmark -t set,get`:

### 50 Concurrent Clients (`-c 50 -n 50000`)

| Engine | Command | Throughput (ops/sec) | Avg (ms) | p50 (ms) | p99 (ms) |
| :--- | :--- | ---: | ---: | ---: | ---: |
| `flashkv --single-node` | `SET` | 199,203.20 | 0.156 | 0.111 | 0.663 |
| `redis-server` | `SET` | 191,570.88 | 0.162 | 0.119 | 0.719 |
| `flashkv --single-node` | `GET` | 193,798.45 | 0.153 | 0.119 | 0.527 |
| `redis-server` | `GET` | 199,203.20 | 0.147 | 0.119 | 0.423 |

### Single Sequential Client (`-c 1 -n 5000`)

| Engine | Command | Throughput (ops/sec) | Avg (ms) | p50 (ms) | p99 (ms) |
| :--- | :--- | ---: | ---: | ---: | ---: |
| `flashkv --single-node` | `SET` | 60,240.96 | 0.013 | 0.015 | 0.031 |
| `redis-server` | `SET` | 58,139.53 | 0.013 | 0.015 | 0.031 |
| `flashkv --single-node` | `GET` | 61,728.39 | 0.013 | 0.015 | 0.031 |
| `redis-server` | `GET` | 58,139.53 | 0.013 | 0.015 | 0.031 |

---

## 4. Analysis: Where Consensus Costs Latency

1. **Single-node parity:** Without Raft or WAL, FlashKV's `kqueue` reactor, zero-allocation RESP2 parser, and `ShardedStore` match `redis-server` (~195k–200k ops/sec at 50 clients, ~60k ops/sec sequential).
2. **Quorum round-trip cost (`1-node` -> `3-node` -> `5-node`):**
   - Sequential `SET` latency increases from `12.3 µs` (1-node) to `42.6 µs` (3-node) and `53.6 µs` (5-node) because the leader must serialize the `AppendEntries` RPC, send it to peers, and wait for a quorum (`2/3` vs `3/5`) to acknowledge before committing and replying.
   - Sequential `GET` latency increases from `12.0 µs` to `33.0 µs` (3-node) and `39.0 µs` (5-node) because `ReadIndex` sends a quorum heartbeat round to verify the leader has not been deposed by a partition before reading `ShardedStore`.
3. **WAL `fsync` cost (`--fsync=none` vs `--fsync=always`):**
   - Enabling `fsync` per write roughly doubles `SET` median latency (`42.6 µs` -> `90.8 µs`) and cuts sequential write throughput from `21,986` to `11,161 ops/sec`.
   - On spinning disks or cloud block volumes (unlike local NVMe), each `fsync` takes 1–10 ms rather than ~45 µs; batching concurrent proposals into a single WAL write/fsync (group commit) is the primary optimization needed outside local NVMe.
4. **Where FlashKV loses to Redis:**
   - Replicated `SET`/`GET` cannot match single-node Redis under sequential workloads because every write requires a network quorum + WAL flush and every read pays a `ReadIndex` heartbeat RTT.
   - FlashKV currently proposes mutations individually without cross-client Raft log batching.
