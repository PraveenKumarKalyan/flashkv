#include "node/cluster_node.hpp"
#include "resp/resp.hpp"

#include <arpa/inet.h>
#include <gtest/gtest.h>
#include <netinet/in.h>
#include <sys/socket.h>
#include <unistd.h>

#include <chrono>
#include <filesystem>
#include <memory>
#include <optional>
#include <string>
#include <thread>
#include <vector>

namespace {

int ConnectLoopback(std::uint16_t port) {
  const int fd = ::socket(AF_INET, SOCK_STREAM, 0);
  if (fd < 0) {
    return -1;
  }
  sockaddr_in addr{};
  addr.sin_family = AF_INET;
  addr.sin_port = htons(port);
  ::inet_pton(AF_INET, "127.0.0.1", &addr.sin_addr);
  if (::connect(fd, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)) != 0) {
    ::close(fd);
    return -1;
  }
  return fd;
}

std::string EncodeRespCmd(const std::vector<std::string>& args) {
  std::string out = "*" + std::to_string(args.size()) + "\r\n";
  for (const auto& a : args) {
    out += "$" + std::to_string(a.size()) + "\r\n" + a + "\r\n";
  }
  return out;
}

std::string SendRespCmd(std::uint16_t port, const std::vector<std::string>& args) {
  const int fd = ConnectLoopback(port);
  if (fd < 0) {
    return "";
  }
  const std::string wire = EncodeRespCmd(args);
  std::size_t off = 0;
  while (off < wire.size()) {
    const ssize_t n = ::write(fd, wire.data() + off, wire.size() - off);
    if (n <= 0) {
      ::close(fd);
      return "";
    }
    off += static_cast<std::size_t>(n);
  }

  std::string resp_buf;
  char buf[4096];
  while (resp_buf.find("\r\n") == std::string::npos) {
    const ssize_t n = ::read(fd, buf, sizeof(buf));
    if (n <= 0) {
      break;
    }
    resp_buf.append(buf, static_cast<std::size_t>(n));
  }
  // If bulk string ($N\r\n<N bytes>\r\n), ensure full payload is read.
  if (!resp_buf.empty() && resp_buf[0] == '$' && resp_buf.rfind("$-1\r\n", 0) != 0) {
    const auto crlf = resp_buf.find("\r\n");
    if (crlf != std::string::npos) {
      const std::size_t len = std::stoull(resp_buf.substr(1, crlf - 1));
      const std::size_t total = crlf + 2 + len + 2;
      while (resp_buf.size() < total) {
        const ssize_t n = ::read(fd, buf, sizeof(buf));
        if (n <= 0) break;
        resp_buf.append(buf, static_cast<std::size_t>(n));
      }
    }
  }
  ::close(fd);
  return resp_buf;
}

struct RunningNode {
  std::unique_ptr<flashkv::net::EventLoop> loop;
  std::unique_ptr<flashkv::node::ClusterNode> node;
  std::thread thread;
  flashkv::NodeConfig config;

  void StartNode(const flashkv::NodeConfig& cfg, std::uint64_t snap_thresh) {
    config = cfg;
    loop = std::make_unique<flashkv::net::EventLoop>();
    ASSERT_TRUE(loop->IsValid());
    node = std::make_unique<flashkv::node::ClusterNode>(*loop, config, snap_thresh);
    std::string err;
    ASSERT_TRUE(node->Start(err)) << err;
    thread = std::thread([this]() { loop->Run(); });
  }

  void StopNode() {
    if (loop) {
      loop->Stop();
    }
    if (thread.joinable()) {
      thread.join();
    }
    if (node) {
      node->Stop();
      node.reset();
    }
    loop.reset();
  }

  ~RunningNode() { StopNode(); }
};

std::optional<std::size_t> WaitForLeader(const std::vector<std::unique_ptr<RunningNode>>& nodes,
                                         std::optional<std::size_t> exclude = std::nullopt) {
  const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
  while (std::chrono::steady_clock::now() < deadline) {
    for (std::size_t i = 0; i < nodes.size(); ++i) {
      if (exclude.has_value() && i == *exclude) continue;
      if (nodes[i]->node && nodes[i]->node->GetRole() == flashkv::raft::Role::kLeader) {
        return i;
      }
    }
    std::this_thread::sleep_for(std::chrono::milliseconds(20));
  }
  return std::nullopt;
}

TEST(ClusterIntTest, ThreeNodeReplicationFailoverSnapshotAndRestart) {
  const auto base_dir = std::filesystem::temp_directory_path() / "flashkv_cluster_int_test";
  std::error_code ec;
  std::filesystem::remove_all(base_dir, ec);

  const std::vector<flashkv::PeerEndpoint> peers{
      {1, "127.0.0.1", 27101},
      {2, "127.0.0.1", 27102},
      {3, "127.0.0.1", 27103},
  };

  std::vector<std::unique_ptr<RunningNode>> nodes(3);
  for (std::size_t i = 0; i < 3; ++i) {
    nodes[i] = std::make_unique<RunningNode>();
    flashkv::NodeConfig cfg;
    cfg.node_id = static_cast<std::uint32_t>(i + 1);
    cfg.client_addr = "127.0.0.1:" + std::to_string(26101 + i);
    cfg.peer_addr = "127.0.0.1:" + std::to_string(27101 + i);
    cfg.peers = peers;
    cfg.data_dir = (base_dir / ("node" + std::to_string(i + 1))).string();
    cfg.fsync_mode = flashkv::FsyncMode::kNone;
    nodes[i]->StartNode(cfg, 20);
  }

  auto leader_idx = WaitForLeader(nodes);
  ASSERT_TRUE(leader_idx.has_value());
  const std::size_t follower_idx = (*leader_idx + 1) % 3;

  // Follower must reject direct writes with -ERR not leader.
  const std::string follower_reply =
      SendRespCmd(nodes[follower_idx]->node->ClientPort(), {"SET", "x", "1"});
  EXPECT_EQ(follower_reply.rfind("-ERR not leader", 0), 0u) << follower_reply;

  // Write 25 keys to leader (exceeds snapshot_threshold=20).
  const std::uint16_t leader_port = nodes[*leader_idx]->node->ClientPort();
  for (int i = 0; i < 25; ++i) {
    EXPECT_EQ(SendRespCmd(leader_port, {"SET", "k" + std::to_string(i), "v" + std::to_string(i)}),
              "+OK\r\n");
  }
  EXPECT_EQ(SendRespCmd(leader_port, {"GET", "k17"}), "$3\r\nv17\r\n");

  // Kill the leader and verify a new leader is elected and retains all writes.
  const std::size_t killed_idx = *leader_idx;
  const flashkv::NodeConfig killed_cfg = nodes[killed_idx]->config;
  nodes[killed_idx]->StopNode();

  auto new_leader_idx = WaitForLeader(nodes, killed_idx);
  ASSERT_TRUE(new_leader_idx.has_value());
  const std::uint16_t new_leader_port = nodes[*new_leader_idx]->node->ClientPort();

  for (int i = 0; i < 25; ++i) {
    const std::string expected_val = "v" + std::to_string(i);
    const std::string expected_wire =
        "$" + std::to_string(expected_val.size()) + "\r\n" + expected_val + "\r\n";
    EXPECT_EQ(SendRespCmd(new_leader_port, {"GET", "k" + std::to_string(i)}), expected_wire);
  }

  EXPECT_EQ(SendRespCmd(new_leader_port, {"SET", "after_failover", "yes"}), "+OK\r\n");
  EXPECT_EQ(SendRespCmd(new_leader_port, {"DEL", "k0"}), ":1\r\n");

  // Restart killed node from disk and verify it rejoins and syncs.
  nodes[killed_idx]->StartNode(killed_cfg, 20);
  const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(3);
  while (nodes[killed_idx]->node->LastApplied() < nodes[*new_leader_idx]->node->CommitIndex() &&
         std::chrono::steady_clock::now() < deadline) {
    std::this_thread::sleep_for(std::chrono::milliseconds(20));
  }
  EXPECT_GE(nodes[killed_idx]->node->LastApplied(), nodes[*new_leader_idx]->node->CommitIndex());

  for (auto& n : nodes) {
    n->StopNode();
  }
  std::filesystem::remove_all(base_dir, ec);
}

TEST(ClusterIntTest, MultiRaftGroupsCrossSlotAndDynamicMembership) {
  const auto base_dir = std::filesystem::temp_directory_path() / "flashkv_multiraft_test";
  std::error_code ec;
  std::filesystem::remove_all(base_dir, ec);

  const std::vector<flashkv::PeerEndpoint> peers{
      {1, "127.0.0.1", 27201},
      {2, "127.0.0.1", 27202},
      {3, "127.0.0.1", 27203},
  };

  // 1. Multi-Raft test with 4 independent Raft groups.
  {
    std::vector<std::unique_ptr<RunningNode>> nodes(3);
    for (std::size_t i = 0; i < 3; ++i) {
      nodes[i] = std::make_unique<RunningNode>();
      flashkv::NodeConfig cfg;
      cfg.node_id = static_cast<std::uint32_t>(i + 1);
      cfg.client_addr = "127.0.0.1:" + std::to_string(26201 + i);
      cfg.peer_addr = "127.0.0.1:" + std::to_string(27201 + i);
      cfg.peers = peers;
      cfg.data_dir = (base_dir / "multi" / ("node" + std::to_string(i + 1))).string();
      cfg.raft_groups = 4;
      cfg.fsync_mode = flashkv::FsyncMode::kNone;
      nodes[i]->StartNode(cfg, 50);
    }

    // Wait until every group 0..3 has a leader on some node.
    auto leader_for_group = [&](std::uint32_t g) -> std::optional<std::size_t> {
      const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
      while (std::chrono::steady_clock::now() < deadline) {
        for (std::size_t i = 0; i < 3; ++i) {
          if (nodes[i]->node->GetRole(g) == flashkv::raft::Role::kLeader) {
            return i;
          }
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(15));
      }
      return std::nullopt;
    };

    for (std::uint32_t g = 0; g < 4; ++g) {
      ASSERT_TRUE(leader_for_group(g).has_value()) << "no leader for group " << g;
    }

    // Route keys to their respective group leaders and verify CROSSSLOT rejection.
    std::vector<std::string> group_keys(4);
    for (int k = 0; k < 100; ++k) {
      const std::string key = "mr-" + std::to_string(k);
      const auto g = flashkv::node::ClusterNode::GroupForKey(key, 4);
      if (group_keys[g].empty()) {
        group_keys[g] = key;
      }
      auto l = leader_for_group(g);
      ASSERT_TRUE(l.has_value());
      EXPECT_EQ(SendRespCmd(nodes[*l]->node->ClientPort(), {"SET", key, "v" + std::to_string(k)}),
                "+OK\r\n");
    }
    EXPECT_EQ(SendRespCmd(nodes[0]->node->ClientPort(), {"MGET", group_keys[0], group_keys[1]})
                  .rfind("-CROSSSLOT", 0),
              0u);

    const auto sync_dl = std::chrono::steady_clock::now() + std::chrono::seconds(2);
    for (std::uint32_t g = 0; g < 4; ++g) {
      auto l = leader_for_group(g);
      ASSERT_TRUE(l.has_value());
      while (nodes[0]->node->LastApplied(g) < nodes[*l]->node->CommitIndex(g) &&
             std::chrono::steady_clock::now() < sync_dl) {
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
      }
    }
    const std::string dbsize = SendRespCmd(nodes[0]->node->ClientPort(), {"DBSIZE"});
    EXPECT_EQ(dbsize, ":100\r\n");

    for (auto& n : nodes) n->StopNode();
  }

  // 2. Dynamic membership (ADDNODE) + region follower-read test.
  {
    const std::vector<flashkv::PeerEndpoint> init_peers{
        {1, "127.0.0.1", 27301},
        {2, "127.0.0.1", 27302},
        {3, "127.0.0.1", 27303},
    };
    std::vector<std::unique_ptr<RunningNode>> nodes(3);
    for (std::size_t i = 0; i < 3; ++i) {
      nodes[i] = std::make_unique<RunningNode>();
      flashkv::NodeConfig cfg;
      cfg.node_id = static_cast<std::uint32_t>(i + 1);
      cfg.client_addr = "127.0.0.1:" + std::to_string(26301 + i);
      cfg.peer_addr = "127.0.0.1:" + std::to_string(27301 + i);
      cfg.peers = init_peers;
      cfg.data_dir = (base_dir / "dyn" / ("node" + std::to_string(i + 1))).string();
      cfg.fsync_mode = flashkv::FsyncMode::kNone;
      cfg.region = (i < 2) ? "us-east" : "eu-west";
      cfg.preferred_region = "us-east";
      cfg.allow_follower_reads = true;
      nodes[i]->StartNode(cfg, 100);
    }

    auto leader_idx = WaitForLeader(nodes);
    ASSERT_TRUE(leader_idx.has_value());
    const std::uint16_t leader_port = nodes[*leader_idx]->node->ClientPort();

    // Write a key, verify READONLY follower read works on a follower.
    EXPECT_EQ(SendRespCmd(leader_port, {"SET", "dyn_k", "hello"}), "+OK\r\n");
    const std::size_t follower_idx = (*leader_idx + 1) % 3;
    const int ffd = ConnectLoopback(nodes[follower_idx]->node->ClientPort());
    ASSERT_GE(ffd, 0);
    auto send_on = [ffd](const std::vector<std::string>& args) -> std::string {
      const std::string wire = EncodeRespCmd(args);
      EXPECT_EQ(::write(ffd, wire.data(), wire.size()), static_cast<ssize_t>(wire.size()));
      char buf[1024];
      const ssize_t n = ::read(ffd, buf, sizeof(buf));
      return n > 0 ? std::string(buf, static_cast<std::size_t>(n)) : "";
    };
    EXPECT_EQ(send_on({"READONLY"}), "+OK\r\n");
    // Give follower a moment to commit/apply dyn_k, then read locally.
    const auto dl = std::chrono::steady_clock::now() + std::chrono::seconds(2);
    while (nodes[follower_idx]->node->LastApplied() < nodes[*leader_idx]->node->CommitIndex() &&
           std::chrono::steady_clock::now() < dl) {
      std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }
    EXPECT_EQ(send_on({"GET", "dyn_k"}), "$5\r\nhello\r\n");
    ::close(ffd);

    // Start 4th node and dynamically add it via CLUSTER ADDNODE.
    auto node4 = std::make_unique<RunningNode>();
    flashkv::NodeConfig cfg4;
    cfg4.node_id = 4;
    cfg4.client_addr = "127.0.0.1:26304";
    cfg4.peer_addr = "127.0.0.1:27304";
    cfg4.peers = init_peers;
    cfg4.peers.push_back({4, "127.0.0.1", 27304});
    cfg4.data_dir = (base_dir / "dyn" / "node4").string();
    cfg4.fsync_mode = flashkv::FsyncMode::kNone;
    node4->StartNode(cfg4, 100);

    EXPECT_EQ(SendRespCmd(leader_port, {"CLUSTER", "ADDNODE", "4", "127.0.0.1:27304"}), "+OK\r\n");
    const auto dl4 = std::chrono::steady_clock::now() + std::chrono::seconds(3);
    while (node4->node->LastApplied() < nodes[*leader_idx]->node->CommitIndex() &&
           std::chrono::steady_clock::now() < dl4) {
      std::this_thread::sleep_for(std::chrono::milliseconds(15));
    }
    EXPECT_GE(node4->node->LastApplied(), nodes[*leader_idx]->node->CommitIndex());
    EXPECT_NE(SendRespCmd(leader_port, {"CLUSTER", "NODES"}).find("voter:4"), std::string::npos);

    node4->StopNode();
    for (auto& n : nodes) n->StopNode();
  }

  std::filesystem::remove_all(base_dir, ec);
}

}  // namespace
