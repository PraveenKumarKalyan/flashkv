#include "common/config.hpp"
#include "kv/sharded_store.hpp"
#include "net/event_loop.hpp"
#include "node/cluster_node.hpp"
#include "node/resp_server.hpp"
#include "resp/resp.hpp"

#include <arpa/inet.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <sys/socket.h>
#include <unistd.h>

#include <algorithm>
#include <chrono>
#include <cmath>
#include <cstdint>
#include <filesystem>
#include <iomanip>
#include <iostream>
#include <memory>
#include <optional>
#include <string>
#include <thread>
#include <vector>

namespace {

using Clock = std::chrono::steady_clock;

struct BenchStats {
  std::string label;
  std::size_t ops{0};
  double total_ms{0.0};
  double ops_per_sec{0.0};
  double p50_us{0.0};
  double p99_us{0.0};
  double p999_us{0.0};
};

double Percentile(const std::vector<double>& sorted, double p) {
  if (sorted.empty()) return 0.0;
  const double rank = p * static_cast<double>(sorted.size() - 1);
  const auto lo = static_cast<std::size_t>(std::floor(rank));
  const auto hi = static_cast<std::size_t>(std::ceil(rank));
  const double frac = rank - static_cast<double>(lo);
  return sorted[lo] * (1.0 - frac) + sorted[hi] * frac;
}

class SyncRespClient {
 public:
  explicit SyncRespClient(std::uint16_t port) {
    fd_ = ::socket(AF_INET, SOCK_STREAM, 0);
    if (fd_ < 0) return;
    int yes = 1;
    ::setsockopt(fd_, IPPROTO_TCP, TCP_NODELAY, &yes, sizeof(yes));
    sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_port = htons(port);
    ::inet_pton(AF_INET, "127.0.0.1", &addr.sin_addr);
    if (::connect(fd_, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)) != 0) {
      ::close(fd_);
      fd_ = -1;
    }
  }

  ~SyncRespClient() {
    if (fd_ >= 0) ::close(fd_);
  }

  bool Connected() const { return fd_ >= 0; }

  bool SendAndRecv(std::string_view wire, std::string& reply_out) {
    std::size_t off = 0;
    while (off < wire.size()) {
      const ssize_t n = ::write(fd_, wire.data() + off, wire.size() - off);
      if (n <= 0) return false;
      off += static_cast<std::size_t>(n);
    }
    reply_out.clear();
    char buf[4096];
    while (reply_out.find("\r\n") == std::string::npos) {
      const ssize_t n = ::read(fd_, buf, sizeof(buf));
      if (n <= 0) return false;
      reply_out.append(buf, static_cast<std::size_t>(n));
    }
    if (!reply_out.empty() && reply_out[0] == '$' && reply_out.rfind("$-1\r\n", 0) != 0) {
      const auto crlf = reply_out.find("\r\n");
      const std::size_t len = std::stoull(reply_out.substr(1, crlf - 1));
      const std::size_t total = crlf + 2 + len + 2;
      while (reply_out.size() < total) {
        const ssize_t n = ::read(fd_, buf, sizeof(buf));
        if (n <= 0) return false;
        reply_out.append(buf, static_cast<std::size_t>(n));
      }
    }
    return true;
  }

 private:
  int fd_{-1};
};

std::string MakeSetWire(std::string_view key, std::string_view val) {
  return "*3\r\n$3\r\nSET\r\n$" + std::to_string(key.size()) + "\r\n" + std::string(key) +
         "\r\n$" + std::to_string(val.size()) + "\r\n" + std::string(val) + "\r\n";
}

std::string MakeGetWire(std::string_view key) {
  return "*2\r\n$3\r\nGET\r\n$" + std::to_string(key.size()) + "\r\n" + std::string(key) + "\r\n";
}

BenchStats RunWorkload(const std::string& label,
                       std::uint16_t port,
                       bool is_set,
                       std::size_t num_ops) {
  SyncRespClient client(port);
  if (!client.Connected()) {
    std::cerr << "Failed to connect to port " << port << " for " << label << "\n";
    return {};
  }

  std::string reply;
  // Warmup
  for (std::size_t i = 0; i < 20; ++i) {
    const std::string k = "warm-" + std::to_string(i);
    (void)client.SendAndRecv(is_set ? MakeSetWire(k, "0123456789abcdef") : MakeGetWire(k), reply);
  }

  std::vector<double> latencies_us;
  latencies_us.reserve(num_ops);

  const auto start_all = Clock::now();
  for (std::size_t i = 0; i < num_ops; ++i) {
    const std::string k = "bench-" + std::to_string(i % 256);
    const std::string wire = is_set ? MakeSetWire(k, "value-payload-16b") : MakeGetWire(k);
    const auto t0 = Clock::now();
    if (!client.SendAndRecv(wire, reply)) {
      std::cerr << "Request failed in " << label << " at op " << i << "\n";
      break;
    }
    const auto t1 = Clock::now();
    latencies_us.push_back(
        std::chrono::duration<double, std::micro>(t1 - t0).count());
  }
  const auto end_all = Clock::now();

  const double total_ms = std::chrono::duration<double, std::milli>(end_all - start_all).count();
  std::sort(latencies_us.begin(), latencies_us.end());

  BenchStats stats;
  stats.label = label;
  stats.ops = latencies_us.size();
  stats.total_ms = total_ms;
  stats.ops_per_sec = total_ms > 0.0 ? (static_cast<double>(stats.ops) * 1000.0 / total_ms) : 0.0;
  stats.p50_us = Percentile(latencies_us, 0.50);
  stats.p99_us = Percentile(latencies_us, 0.99);
  stats.p999_us = Percentile(latencies_us, 0.999);
  return stats;
}

struct RunningClusterNode {
  std::unique_ptr<flashkv::net::EventLoop> loop;
  std::unique_ptr<flashkv::node::ClusterNode> node;
  std::thread thread;
  flashkv::NodeConfig config;

  void Start(const flashkv::NodeConfig& cfg) {
    config = cfg;
    loop = std::make_unique<flashkv::net::EventLoop>();
    node = std::make_unique<flashkv::node::ClusterNode>(*loop, config, 10000);
    std::string err;
    if (!node->Start(err)) {
      std::cerr << "ClusterNode start failed: " << err << "\n";
      std::abort();
    }
    thread = std::thread([this]() { loop->Run(); });
  }

  void Stop() {
    if (loop) loop->Stop();
    if (thread.joinable()) thread.join();
    if (node) {
      node->Stop();
      node.reset();
    }
    loop.reset();
  }

  ~RunningClusterNode() { Stop(); }
};

class BenchCluster {
 public:
  BenchCluster(std::size_t size,
               std::uint16_t base_client_port,
               std::uint16_t base_peer_port,
               flashkv::FsyncMode fsync_mode,
               const std::filesystem::path& dir)
      : dir_(dir) {
    std::error_code ec;
    std::filesystem::remove_all(dir_, ec);

    std::vector<flashkv::PeerEndpoint> peers;
    for (std::size_t i = 0; i < size; ++i) {
      peers.push_back({static_cast<std::uint32_t>(i + 1), "127.0.0.1",
                       static_cast<std::uint16_t>(base_peer_port + i)});
    }
    nodes_.resize(size);
    for (std::size_t i = 0; i < size; ++i) {
      nodes_[i] = std::make_unique<RunningClusterNode>();
      flashkv::NodeConfig cfg;
      cfg.node_id = static_cast<std::uint32_t>(i + 1);
      cfg.client_addr = "127.0.0.1:" + std::to_string(base_client_port + i);
      cfg.peer_addr = "127.0.0.1:" + std::to_string(base_peer_port + i);
      cfg.peers = peers;
      cfg.data_dir = (dir_ / ("node" + std::to_string(i + 1))).string();
      cfg.fsync_mode = fsync_mode;
      nodes_[i]->Start(cfg);
    }
  }

  ~BenchCluster() {
    for (auto& n : nodes_) n->Stop();
    std::error_code ec;
    std::filesystem::remove_all(dir_, ec);
  }

  std::optional<std::size_t> WaitLeader(std::optional<std::size_t> exclude = std::nullopt) const {
    const auto deadline = Clock::now() + std::chrono::seconds(5);
    while (Clock::now() < deadline) {
      for (std::size_t i = 0; i < nodes_.size(); ++i) {
        if (exclude.has_value() && i == *exclude) continue;
        if (nodes_[i]->node && nodes_[i]->node->GetRole() == flashkv::raft::Role::kLeader) {
          return i;
        }
      }
      std::this_thread::sleep_for(std::chrono::milliseconds(5));
    }
    return std::nullopt;
  }

  std::uint16_t ClientPort(std::size_t idx) const { return nodes_[idx]->node->ClientPort(); }
  void KillNode(std::size_t idx) { nodes_[idx]->Stop(); }

 private:
  std::filesystem::path dir_;
  std::vector<std::unique_ptr<RunningClusterNode>> nodes_;
};

void PrintRow(const BenchStats& s) {
  std::cout << std::left << std::setw(32) << s.label
            << std::right << std::setw(8) << s.ops
            << std::setw(12) << std::fixed << std::setprecision(0) << s.ops_per_sec
            << std::setw(11) << std::setprecision(1) << s.p50_us
            << std::setw(11) << std::setprecision(1) << s.p99_us
            << std::setw(11) << std::setprecision(1) << s.p999_us << "\n";
}

}  // namespace

int main() {
  std::cout << "FlashKV Benchmark Suite (sequential single-client latency & throughput)\n";
  std::cout << std::left << std::setw(32) << "Configuration"
            << std::right << std::setw(8) << "Ops"
            << std::setw(12) << "Ops/sec"
            << std::setw(11) << "p50(us)"
            << std::setw(11) << "p99(us)"
            << std::setw(11) << "p99.9(us)" << "\n";
  std::cout << std::string(85, '-') << "\n";

  // 1. Single-node FlashKV (no Raft, no WAL).
  {
    flashkv::net::EventLoop loop;
    flashkv::kv::ShardedStore store(16);
    flashkv::node::RespServer server(loop);
    if (!server.Start("127.0.0.1", 0,
                      [&store](const std::shared_ptr<flashkv::net::TcpConnection>& conn,
                               flashkv::resp::Command cmd,
                               const flashkv::node::ClientSession&) {
                        conn->Send(store.Execute(cmd));
                      })) {
      std::cerr << "Failed to start single-node server\n";
      return 1;
    }
    const std::uint16_t port = server.BoundPort();
    std::thread t([&]() { loop.Run(); });

    PrintRow(RunWorkload("1-node SET (in-memory)", port, true, 5000));
    PrintRow(RunWorkload("1-node GET (in-memory)", port, false, 5000));

    loop.Stop();
    t.join();
    server.Stop();
  }

  // 2. 3-node Raft cluster (--fsync=none).
  {
    BenchCluster cluster(3, 28101, 29101, flashkv::FsyncMode::kNone,
                         std::filesystem::temp_directory_path() / "flashkv_bench_3_nofsync");
    auto leader = cluster.WaitLeader();
    if (!leader) return 1;
    const std::uint16_t port = cluster.ClientPort(*leader);
    PrintRow(RunWorkload("3-node SET (fsync=none)", port, true, 2000));
    PrintRow(RunWorkload("3-node GET (ReadIndex)", port, false, 2000));
  }

  // 3. 5-node Raft cluster (--fsync=none).
  {
    BenchCluster cluster(5, 28201, 29201, flashkv::FsyncMode::kNone,
                         std::filesystem::temp_directory_path() / "flashkv_bench_5_nofsync");
    auto leader = cluster.WaitLeader();
    if (!leader) return 1;
    const std::uint16_t port = cluster.ClientPort(*leader);
    PrintRow(RunWorkload("5-node SET (fsync=none)", port, true, 2000));
    PrintRow(RunWorkload("5-node GET (ReadIndex)", port, false, 2000));
  }

  // 4. 3-node Raft cluster (--fsync=always).
  {
    BenchCluster cluster(3, 28301, 29301, flashkv::FsyncMode::kAlways,
                         std::filesystem::temp_directory_path() / "flashkv_bench_3_fsync");
    auto leader = cluster.WaitLeader();
    if (!leader) return 1;
    const std::uint16_t port = cluster.ClientPort(*leader);
    PrintRow(RunWorkload("3-node SET (fsync=always)", port, true, 300));
    PrintRow(RunWorkload("3-node GET (fsync=always)", port, false, 300));
  }

  // 5. Leader failover recovery time.
  {
    BenchCluster cluster(3, 28401, 29401, flashkv::FsyncMode::kNone,
                         std::filesystem::temp_directory_path() / "flashkv_bench_failover");
    auto leader = cluster.WaitLeader();
    if (!leader) return 1;
    {
      SyncRespClient warmup(cluster.ClientPort(*leader));
      std::string rep;
      (void)warmup.SendAndRecv(MakeSetWire("pre_kill", "ok"), rep);
    }

    const auto kill_t0 = Clock::now();
    cluster.KillNode(*leader);
    auto new_leader = cluster.WaitLeader(*leader);
    if (!new_leader) {
      std::cerr << "Failover did not elect a new leader\n";
      return 1;
    }
    // Verify new leader can actually commit a write after election.
    SyncRespClient client(cluster.ClientPort(*new_leader));
    std::string rep;
    while (!client.SendAndRecv(MakeSetWire("post_kill", "ok"), rep) || rep != "+OK\r\n") {
      std::this_thread::sleep_for(std::chrono::milliseconds(5));
    }
    const auto recover_t1 = Clock::now();
    const double recovery_ms =
        std::chrono::duration<double, std::milli>(recover_t1 - kill_t0).count();
    std::cout << "\nLeader failover recovery time (kill -> first committed SET): "
              << std::fixed << std::setprecision(1) << recovery_ms << " ms\n";
  }

  return 0;
}
