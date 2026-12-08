#include "node/cluster_node.hpp"
#include "common/logger.hpp"
#include "net/socket_util.hpp"
#include "raft/rpc_codec.hpp"

#include <algorithm>
#include <cctype>
#include <charconv>
#include <chrono>
#include <filesystem>
#include <functional>
#include <sstream>
#include <utility>

namespace flashkv::node {
namespace {

std::string ToUpper(std::string_view sv) {
  std::string out(sv);
  for (char& ch : out) {
    ch = static_cast<char>(std::toupper(static_cast<unsigned char>(ch)));
  }
  return out;
}

bool ParseNodeId(std::string_view sv, raft::NodeId& out) {
  auto [ptr, ec] = std::from_chars(sv.data(), sv.data() + sv.size(), out);
  return ec == std::errc{} && ptr == sv.data() + sv.size() && out != 0;
}

}  // namespace

ClusterNode::ClusterNode(net::EventLoop& loop,
                         NodeConfig config,
                         std::uint64_t snapshot_threshold,
                         std::uint64_t rng_seed)
    : loop_(loop),
      config_(std::move(config)),
      snapshot_threshold_(snapshot_threshold > 0 ? snapshot_threshold : config_.snapshot_threshold),
      rng_seed_(rng_seed),
      peer_transport_(loop_, config_.node_id, config_.peers),
      resp_server_(loop_) {}

ClusterNode::~ClusterNode() {
  Stop();
}

std::uint32_t ClusterNode::GroupForKey(std::string_view key, std::size_t num_groups) noexcept {
  if (num_groups <= 1) {
    return 0;
  }
  return static_cast<std::uint32_t>(std::hash<std::string_view>{}(key) % num_groups);
}

raft::Role ClusterNode::GetRole(std::uint32_t group_id) const noexcept {
  return group_id < groups_.size() ? groups_[group_id]->atomic_role.load() : raft::Role::kFollower;
}

std::optional<raft::NodeId> ClusterNode::LeaderId(std::uint32_t group_id) const noexcept {
  if (group_id >= groups_.size()) return std::nullopt;
  const raft::NodeId id = groups_[group_id]->atomic_leader_id.load();
  return id == 0 ? std::nullopt : std::optional<raft::NodeId>(id);
}

raft::LogIndex ClusterNode::CommitIndex(std::uint32_t group_id) const noexcept {
  return group_id < groups_.size() ? groups_[group_id]->atomic_commit_index.load() : 0;
}

raft::LogIndex ClusterNode::LastApplied(std::uint32_t group_id) const noexcept {
  return group_id < groups_.size() ? groups_[group_id]->atomic_last_applied.load() : 0;
}

bool ClusterNode::Start(std::string& error) {
  auth_.Configure(config_.require_pass, config_.acl_users);
  resp_server_.SetAuth(&auth_);

  if (!config_.tls_cert_file.empty() || !config_.tls_key_file.empty()) {
    if (config_.tls_cert_file.empty() || config_.tls_key_file.empty()) {
      error = "both --tls-cert and --tls-key are required for TLS";
      return false;
    }
    tls_ctx_ = net::TlsContext::CreateServer(config_.tls_cert_file, config_.tls_key_file,
                                             config_.tls_ca_file, error);
    if (!tls_ctx_) {
      return false;
    }
  }

  std::vector<raft::NodeId> peer_ids;
  peer_ids.reserve(config_.peers.size() + 1);
  peer_ids.push_back(config_.node_id);
  for (const auto& ep : config_.peers) {
    peer_ids.push_back(ep.id);
  }

  const std::size_t num_groups = std::max<std::size_t>(1, config_.raft_groups);
  const std::size_t shards_per_group = std::max<std::size_t>(1, config_.num_shards / num_groups);
  const bool multi_region = !config_.preferred_region.empty();
  const int timeout_mult =
      (multi_region && config_.region != config_.preferred_region) ? 2 : 1;

  groups_.clear();
  groups_.reserve(num_groups);
  for (std::size_t g = 0; g < num_groups; ++g) {
    auto group = std::make_unique<RaftGroup>();
    group->group_id = static_cast<std::uint32_t>(g);
    const std::filesystem::path dir =
        (num_groups == 1) ? std::filesystem::path(config_.data_dir)
                          : (std::filesystem::path(config_.data_dir) / ("group_" + std::to_string(g)));
    group->storage = std::make_unique<storage::WalStorage>(dir, config_.fsync_mode);
    group->store = std::make_unique<kv::ShardedStore>(shards_per_group);

    raft::PersistentState loaded;
    if (!group->storage->OpenAndLoad(loaded, error)) {
      return false;
    }
    if (loaded.snapshot.has_value()) {
      if (!group->store->RestoreSnapshot(loaded.snapshot->state_bytes)) {
        error = "failed to restore snapshot into ShardedStore for group " + std::to_string(g);
        return false;
      }
      group->last_applied = loaded.snapshot->last_included_index;
    }

    raft::RaftConfig rcfg;
    rcfg.id = config_.node_id;
    rcfg.group_id = static_cast<std::uint32_t>(g);
    rcfg.peers = peer_ids;
    rcfg.election_timeout_min_ticks = 15;
    rcfg.election_timeout_max_ticks = 30;
    rcfg.heartbeat_interval_ticks = 5;
    rcfg.max_entries_per_append = 64;
    rcfg.enable_prevote = multi_region;
    rcfg.election_timeout_multiplier = timeout_mult;
    if (rng_seed_ != 0) {
      rcfg.seed = rng_seed_ ^ (static_cast<std::uint64_t>(g) * 0x9e3779b97f4a7c15ULL);
    } else {
      const auto now_ns = static_cast<std::uint64_t>(
          std::chrono::steady_clock::now().time_since_epoch().count());
      rcfg.seed = now_ns ^ (static_cast<std::uint64_t>(config_.node_id) * 0x9e3779b97f4a7c15ULL) ^
                  (static_cast<std::uint64_t>(g + 1) * 0xbf58476d1ce4e5b9ULL);
    }

    group->raft = std::make_unique<raft::RaftNode>(rcfg, std::move(loaded));
    SyncAtomicStatus(*group);
    groups_.push_back(std::move(group));
  }

  std::string peer_host;
  std::uint16_t peer_port = 0;
  if (!net::ParseHostPort(config_.peer_addr, peer_host, peer_port)) {
    error = "invalid --peer-addr: " + config_.peer_addr;
    return false;
  }
  if (!peer_transport_.Start(peer_host, peer_port,
                             [this](raft::RpcMessage msg) { OnPeerRpc(std::move(msg)); })) {
    error = "failed to listen on peer_addr " + config_.peer_addr;
    return false;
  }

  std::string client_host;
  std::uint16_t client_port = 0;
  if (!net::ParseHostPort(config_.client_addr, client_host, client_port)) {
    error = "invalid --client-addr: " + config_.client_addr;
    return false;
  }
  if (!resp_server_.Start(
          client_host, client_port,
          [this](const std::shared_ptr<net::TcpConnection>& conn, resp::Command cmd,
                 const ClientSession& session) {
            OnClientCommand(conn, std::move(cmd), session);
          },
          tls_ctx_.get())) {
    error = "failed to listen on client_addr " + config_.client_addr;
    return false;
  }

  loop_.SetTickCallback(10, [this]() { OnTick(); });
  return true;
}

void ClusterNode::Stop() {
  for (auto& g : groups_) {
    FailAllPending(*g, "ERR node shutting down");
  }
  resp_server_.Stop();
  peer_transport_.Stop();
}

void ClusterNode::OnTick() {
  for (auto& g : groups_) {
    if (g->raft) {
      const auto out = g->raft->Tick();
      ProcessRaftOutput(*g, out);
    }
  }
}

void ClusterNode::OnPeerRpc(raft::RpcMessage msg) {
  if (msg.to != config_.node_id || msg.group_id >= groups_.size()) {
    return;
  }
  auto& g = *groups_[msg.group_id];
  if (!g.raft) {
    return;
  }
  const auto out = g.raft->Step(msg);
  ProcessRaftOutput(g, out);
}

std::optional<std::uint32_t> ClusterNode::ResolveGroupForCommand(const resp::Command& cmd,
                                                                 std::string& error_reply) const {
  if (groups_.size() <= 1 || !cmd.IsKeyScoped()) {
    return 0;
  }
  std::optional<std::uint32_t> group_id;
  const std::size_t step = (cmd.type == resp::CommandType::kMSet) ? 2 : 1;
  const std::size_t limit =
      (cmd.type == resp::CommandType::kSet || cmd.type == resp::CommandType::kSetNx ||
       cmd.type == resp::CommandType::kAppend)
          ? 1
          : cmd.args.size();
  for (std::size_t i = 0; i < limit; i += step) {
    const std::uint32_t g = GroupForKey(cmd.args[i], groups_.size());
    if (!group_id.has_value()) {
      group_id = g;
    } else if (*group_id != g) {
      error_reply = resp::EncodeError("CROSSSLOT Keys in request don't hash to the same shard");
      return std::nullopt;
    }
  }
  return group_id.value_or(0);
}

void ClusterNode::OnClientCommand(const std::shared_ptr<net::TcpConnection>& conn,
                                  resp::Command cmd,
                                  const ClientSession& session) {
  if (cmd.type == resp::CommandType::kPing || cmd.type == resp::CommandType::kCommand) {
    conn->Send(groups_[0]->store->Execute(cmd));
    return;
  }
  if (cmd.type == resp::CommandType::kInfo) {
    HandleInfoCommand(conn);
    return;
  }
  if (cmd.type == resp::CommandType::kCluster) {
    HandleClusterCommand(conn, cmd);
    return;
  }

  if (groups_.size() > 1 &&
      (cmd.type == resp::CommandType::kDbSize || cmd.type == resp::CommandType::kKeys ||
       cmd.type == resp::CommandType::kFlushDb)) {
    if (cmd.type == resp::CommandType::kDbSize) {
      std::size_t total = 0;
      for (const auto& g : groups_) total += g->store->Size();
      conn->Send(resp::EncodeInteger(static_cast<std::int64_t>(total)));
      return;
    }
    if (cmd.type == resp::CommandType::kKeys) {
      std::vector<std::string> all_keys;
      for (const auto& g : groups_) {
        auto keys = g->store->Keys(cmd.args[0]);
        all_keys.insert(all_keys.end(), std::make_move_iterator(keys.begin()),
                        std::make_move_iterator(keys.end()));
      }
      std::sort(all_keys.begin(), all_keys.end());
      conn->Send(resp::EncodeBulkArray(all_keys));
      return;
    }
    conn->Send(resp::EncodeError("ERR FLUSHDB is only supported in single-group mode"));
    return;
  }

  std::string err_reply;
  const auto gid = ResolveGroupForCommand(cmd, err_reply);
  if (!gid.has_value()) {
    conn->Send(err_reply);
    return;
  }
  auto& g = *groups_[*gid];
  if (!g.raft) {
    conn->Send(resp::EncodeError("ERR group not initialized"));
    return;
  }

  if (cmd.IsMutation()) {
    auto [res, out] = g.raft->Propose(resp::EncodeMutation(cmd));
    if (!res.accepted) {
      conn->Send(FormatNotLeader(*gid, res.leader_hint != 0
                                           ? std::optional<raft::NodeId>(res.leader_hint)
                                           : g.raft->LeaderId()));
      return;
    }
    g.pending_writes.insert_or_assign(
        res.index, PendingWrite{res.term, conn, std::move(cmd), false});
    ProcessRaftOutput(g, out);
    return;
  }

  if (cmd.IsRead()) {
    if (session.read_only_mode &&
        (config_.allow_follower_reads || g.raft->IsLearner())) {
      conn->Send(g.store->Execute(cmd));
      return;
    }
    const std::uint64_t req_id = next_read_id_++;
    g.pending_reads.emplace(req_id, PendingRead{conn, std::move(cmd)});
    const auto out = g.raft->ReadIndex(req_id);
    ProcessRaftOutput(g, out);
    return;
  }

  conn->Send(resp::EncodeError("ERR unsupported command"));
}

void ClusterNode::HandleInfoCommand(const std::shared_ptr<net::TcpConnection>& conn) {
  std::ostringstream ss;
  ss << "# Server\r\n"
     << "node_id:" << config_.node_id << "\r\n"
     << "region:" << config_.region << "\r\n"
     << "preferred_region:"
     << (config_.preferred_region.empty() ? "none" : config_.preferred_region) << "\r\n"
     << "raft_groups:" << groups_.size() << "\r\n"
     << "tls_enabled:" << (tls_ctx_ ? 1 : 0) << "\r\n"
     << "auth_enabled:" << (auth_.IsEnabled() ? 1 : 0) << "\r\n"
     << "# Raft\r\n";
  for (const auto& g : groups_) {
    const char* role_str = "follower";
    switch (g->raft->GetRole()) {
      case raft::Role::kLeader:
        role_str = "leader";
        break;
      case raft::Role::kCandidate:
        role_str = "candidate";
        break;
      case raft::Role::kPreCandidate:
        role_str = "precandidate";
        break;
      case raft::Role::kFollower:
        role_str = "follower";
        break;
    }
    ss << "group_" << g->group_id << ":role=" << role_str
       << ",term=" << g->raft->CurrentTerm()
       << ",commit_index=" << g->raft->CommitIndex()
       << ",last_applied=" << g->last_applied
       << ",keys=" << g->store->Size() << "\r\n";
  }
  conn->Send(resp::EncodeBulkString(ss.str()));
}

void ClusterNode::HandleClusterCommand(const std::shared_ptr<net::TcpConnection>& conn,
                                        const resp::Command& cmd) {
  const std::string sub = ToUpper(cmd.args[0]);
  if (sub == "NODES" && cmd.args.size() == 1) {
    const auto topo = groups_[0]->raft->Topology();
    std::ostringstream ss;
    for (raft::NodeId id : topo.voters) {
      ss << "voter:" << id << "\n";
    }
    for (raft::NodeId id : topo.learners) {
      ss << "learner:" << id << "\n";
    }
    conn->Send(resp::EncodeBulkString(ss.str()));
    return;
  }

  if ((sub == "ADDNODE" || sub == "ADDLEARNER") && cmd.args.size() == 3) {
    raft::NodeId id = 0;
    std::string host;
    std::uint16_t port = 0;
    if (!ParseNodeId(cmd.args[1], id) || !net::ParseHostPort(cmd.args[2], host, port)) {
      conn->Send(resp::EncodeError("ERR invalid node_id or host:port"));
      return;
    }
    if (groups_.size() > 1) {
      conn->Send(resp::EncodeError("ERR dynamic CLUSTER membership requires single-group mode"));
      return;
    }
    auto& g = *groups_[0];
    peer_transport_.AddPeer({id, host, port});
    raft::ConfChange cc;
    cc.action = (sub == "ADDLEARNER") ? raft::ConfChange::Action::kAddLearner
                                      : raft::ConfChange::Action::kAddVoter;
    cc.node_id = id;
    cc.peer_addr = cmd.args[2];
    auto [res, out] = g.raft->ProposeConfChange(cc);
    if (!res.accepted) {
      conn->Send(res.leader_hint != 0 && res.leader_hint != config_.node_id
                     ? FormatNotLeader(0, res.leader_hint)
                     : resp::EncodeError("ERR " + res.error));
      return;
    }
    g.pending_writes.insert_or_assign(
        res.index, PendingWrite{res.term, conn, std::nullopt, true});
    ProcessRaftOutput(g, out);
    return;
  }

  if (sub == "REMOVENODE" && cmd.args.size() == 2) {
    raft::NodeId id = 0;
    if (!ParseNodeId(cmd.args[1], id)) {
      conn->Send(resp::EncodeError("ERR invalid node_id"));
      return;
    }
    if (groups_.size() > 1) {
      conn->Send(resp::EncodeError("ERR dynamic CLUSTER membership requires single-group mode"));
      return;
    }
    auto& g = *groups_[0];
    raft::ConfChange cc{raft::ConfChange::Action::kRemoveNode, id, {}};
    auto [res, out] = g.raft->ProposeConfChange(cc);
    if (!res.accepted) {
      conn->Send(res.leader_hint != 0 && res.leader_hint != config_.node_id
                     ? FormatNotLeader(0, res.leader_hint)
                     : resp::EncodeError("ERR " + res.error));
      return;
    }
    g.pending_writes.insert_or_assign(
        res.index, PendingWrite{res.term, conn, std::nullopt, true});
    ProcessRaftOutput(g, out);
    return;
  }

  conn->Send(resp::EncodeError("ERR unknown or invalid CLUSTER subcommand"));
}

void ClusterNode::ProcessRaftOutput(RaftGroup& group, const raft::StepOutput& out) {
  std::string err;
  if (!group.storage->ApplyStepPersistence(*group.raft, out, err)) {
    Log(LogLevel::kError, "storage", err);
    return;
  }

  // Register newly added peer endpoints immediately if appended via ConfChange.
  for (const auto& entry : out.append_entries) {
    if (entry.type == raft::EntryType::kConfChange) {
      if (auto cc = raft::DecodeConfChange(entry.data)) {
        if ((cc->action == raft::ConfChange::Action::kAddVoter ||
             cc->action == raft::ConfChange::Action::kAddLearner) &&
            !cc->peer_addr.empty()) {
          std::string host;
          std::uint16_t port = 0;
          if (net::ParseHostPort(cc->peer_addr, host, port)) {
            peer_transport_.AddPeer({cc->node_id, std::move(host), port});
          }
        }
      }
    }
  }

  if (out.installed_snapshot.has_value()) {
    if (!group.store->RestoreSnapshot(out.installed_snapshot->state_bytes)) {
      Log(LogLevel::kError, "kv", "failed to restore installed snapshot");
      return;
    }
    group.last_applied = out.installed_snapshot->last_included_index;
  }

  for (const auto& entry : out.committed_entries) {
    if (entry.index <= group.last_applied) {
      continue;
    }
    group.last_applied = entry.index;

    std::string reply;
    if (entry.type == raft::EntryType::kCommand) {
      if (auto decoded = resp::DecodeMutation(entry.data)) {
        reply = group.store->Execute(*decoded);
      } else {
        reply = resp::EncodeError("ERR invalid log entry");
      }
    } else if (entry.type == raft::EntryType::kConfChange) {
      reply = resp::EncodeSimpleString("OK");
    }

    auto pw_it = group.pending_writes.find(entry.index);
    if (pw_it != group.pending_writes.end()) {
      if (auto conn = pw_it->second.conn.lock()) {
        if (pw_it->second.term == entry.term) {
          conn->Send(reply);
        } else {
          conn->Send(resp::EncodeError("ERR leadership lost"));
        }
      }
      group.pending_writes.erase(pw_it);
    }
  }

  for (const auto& cc : out.committed_conf_changes) {
    if (cc.action == raft::ConfChange::Action::kRemoveNode) {
      peer_transport_.RemovePeer(cc.node_id);
    }
  }

  for (const auto& rr : out.ready_reads) {
    auto pr_it = group.pending_reads.find(rr.request_id);
    if (pr_it == group.pending_reads.end()) {
      continue;
    }
    if (auto conn = pr_it->second.conn.lock()) {
      if (rr.ok) {
        conn->Send(group.store->Execute(pr_it->second.cmd));
      } else {
        conn->Send(FormatNotLeader(group.group_id,
                                   rr.leader_hint != 0
                                       ? std::optional<raft::NodeId>(rr.leader_hint)
                                       : std::nullopt));
      }
    }
    group.pending_reads.erase(pr_it);
  }

  if (group.raft->GetRole() != raft::Role::kLeader && !group.pending_writes.empty()) {
    FailAllPending(group, "ERR leadership lost");
  }

  for (const auto& msg : out.messages) {
    peer_transport_.Send(msg);
  }

  MaybeCompactSnapshot(group);
  SyncAtomicStatus(group);
}

void ClusterNode::MaybeCompactSnapshot(RaftGroup& group) {
  if (!group.raft || snapshot_threshold_ == 0) {
    return;
  }
  const raft::LogIndex snap_idx = group.raft->Log().SnapshotIndex();
  if (group.last_applied <= snap_idx || (group.last_applied - snap_idx) < snapshot_threshold_) {
    return;
  }
  const auto term_opt = group.raft->Log().TermAt(group.last_applied);
  if (!term_opt.has_value()) {
    return;
  }
  const std::string snap_bytes = group.store->SerializeSnapshot();
  group.raft->CompactLog(group.last_applied, snap_bytes);
  const auto tail =
      group.raft->Log().SliceFrom(group.last_applied + 1, group.raft->Log().LastIndex());
  std::string err;
  if (!group.storage->SaveSnapshotAndCompact(
          {group.last_applied, *term_opt, snap_bytes, group.raft->Topology()}, tail, err)) {
    Log(LogLevel::kError, "storage", "snapshot compaction failed: " + err);
  }
}

void ClusterNode::FailAllPending(RaftGroup& group, std::string_view err_msg) {
  const std::string wire = resp::EncodeError(err_msg);
  for (auto& [idx, pw] : group.pending_writes) {
    (void)idx;
    if (auto conn = pw.conn.lock()) {
      conn->Send(wire);
    }
  }
  group.pending_writes.clear();
  for (auto& [id, pr] : group.pending_reads) {
    (void)id;
    if (auto conn = pr.conn.lock()) {
      conn->Send(wire);
    }
  }
  group.pending_reads.clear();
}

void ClusterNode::SyncAtomicStatus(RaftGroup& group) {
  if (group.raft) {
    group.atomic_role.store(group.raft->GetRole());
    group.atomic_leader_id.store(group.raft->LeaderId().value_or(0));
    group.atomic_commit_index.store(group.raft->CommitIndex());
  }
  group.atomic_last_applied.store(group.last_applied);
}

std::string ClusterNode::FormatNotLeader(std::uint32_t group_id,
                                         std::optional<raft::NodeId> hint) const {
  std::string msg = "ERR not leader";
  if (groups_.size() > 1) {
    msg += " (group=" + std::to_string(group_id);
    if (hint.has_value() && *hint != 0) {
      msg += ", leader_id=" + std::to_string(*hint);
    }
    msg += ")";
  } else if (hint.has_value() && *hint != 0) {
    msg += " (leader_id=" + std::to_string(*hint) + ")";
  }
  return resp::EncodeError(msg);
}

}  // namespace flashkv::node
