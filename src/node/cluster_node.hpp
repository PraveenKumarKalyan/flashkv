#pragma once

#include "common/config.hpp"
#include "kv/sharded_store.hpp"
#include "net/event_loop.hpp"
#include "net/tcp_connection.hpp"
#include "net/tls_context.hpp"
#include "node/peer_transport.hpp"
#include "node/resp_server.hpp"
#include "raft/raft_node.hpp"
#include "resp/resp.hpp"
#include "security/auth.hpp"
#include "storage/wal_storage.hpp"

#include <atomic>
#include <cstdint>
#include <memory>
#include <optional>
#include <string>
#include <unordered_map>
#include <vector>

namespace flashkv::node {

// Integrates EventLoop, PeerTransport, RespServer, TLS/Auth, Multi-Raft groups,
// dynamic ConfChange membership, WalStorage, and ShardedStore.
class ClusterNode {
 public:
  ClusterNode(net::EventLoop& loop,
              NodeConfig config,
              std::uint64_t snapshot_threshold = 0,
              std::uint64_t rng_seed = 0);
  ~ClusterNode();

  ClusterNode(const ClusterNode&) = delete;
  ClusterNode& operator=(const ClusterNode&) = delete;

  bool Start(std::string& error);
  void Stop();

  std::uint16_t ClientPort() const noexcept { return resp_server_.BoundPort(); }
  std::uint16_t PeerPort() const noexcept { return peer_transport_.BoundPort(); }
  std::size_t GroupCount() const noexcept { return groups_.size(); }

  raft::Role GetRole(std::uint32_t group_id = 0) const noexcept;
  std::optional<raft::NodeId> LeaderId(std::uint32_t group_id = 0) const noexcept;
  raft::LogIndex CommitIndex(std::uint32_t group_id = 0) const noexcept;
  raft::LogIndex LastApplied(std::uint32_t group_id = 0) const noexcept;

  static std::uint32_t GroupForKey(std::string_view key, std::size_t num_groups) noexcept;

 private:
  struct PendingWrite {
    raft::Term term{0};
    std::weak_ptr<net::TcpConnection> conn;
    std::optional<resp::Command> cmd;
    bool is_conf_change{false};
  };

  struct PendingRead {
    std::weak_ptr<net::TcpConnection> conn;
    resp::Command cmd;
  };

  struct RaftGroup {
    std::uint32_t group_id{0};
    std::unique_ptr<storage::WalStorage> storage;
    std::unique_ptr<kv::ShardedStore> store;
    std::unique_ptr<raft::RaftNode> raft;
    raft::LogIndex last_applied{0};
    std::unordered_map<raft::LogIndex, PendingWrite> pending_writes;
    std::unordered_map<std::uint64_t, PendingRead> pending_reads;

    std::atomic<raft::Role> atomic_role{raft::Role::kFollower};
    std::atomic<raft::NodeId> atomic_leader_id{0};
    std::atomic<raft::LogIndex> atomic_commit_index{0};
    std::atomic<raft::LogIndex> atomic_last_applied{0};
  };

  void OnTick();
  void OnPeerRpc(raft::RpcMessage msg);
  void OnClientCommand(const std::shared_ptr<net::TcpConnection>& conn,
                       resp::Command cmd,
                       const ClientSession& session);
  void HandleClusterCommand(const std::shared_ptr<net::TcpConnection>& conn,
                            const resp::Command& cmd);
  void HandleInfoCommand(const std::shared_ptr<net::TcpConnection>& conn);
  std::optional<std::uint32_t> ResolveGroupForCommand(const resp::Command& cmd,
                                                      std::string& error_reply) const;

  void ProcessRaftOutput(RaftGroup& group, const raft::StepOutput& out);
  void MaybeCompactSnapshot(RaftGroup& group);
  void FailAllPending(RaftGroup& group, std::string_view err_msg);
  void SyncAtomicStatus(RaftGroup& group);
  std::string FormatNotLeader(std::uint32_t group_id, std::optional<raft::NodeId> hint) const;

  net::EventLoop& loop_;
  NodeConfig config_;
  std::uint64_t snapshot_threshold_{1000};
  std::uint64_t rng_seed_{0};

  security::AuthManager auth_;
  std::unique_ptr<net::TlsContext> tls_ctx_;
  PeerTransport peer_transport_;
  RespServer resp_server_;

  std::vector<std::unique_ptr<RaftGroup>> groups_;
  std::uint64_t next_read_id_{1};
};

}  // namespace flashkv::node
