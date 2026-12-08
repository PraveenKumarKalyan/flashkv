#pragma once

#include "raft/raft_log.hpp"
#include "raft/types.hpp"

#include <cstdint>
#include <optional>
#include <random>
#include <set>
#include <string>
#include <unordered_map>
#include <unordered_set>
#include <vector>

namespace flashkv::raft {

struct RaftConfig {
  NodeId id{1};
  std::uint32_t group_id{0};
  std::vector<NodeId> peers;  // Initial voting cluster node IDs (may include `id` or omit it).
  int election_timeout_min_ticks{15};
  int election_timeout_max_ticks{30};
  int heartbeat_interval_ticks{5};
  std::size_t max_entries_per_append{64};
  std::uint64_t seed{0};
  bool enable_prevote{false};
  int election_timeout_multiplier{1};  // >1 for secondary regions to bias leader placement.
};

struct PersistentState {
  Term current_term{0};
  std::optional<NodeId> voted_for;
  RaftLog log;
  std::optional<SnapshotData> snapshot;
};

// Pure sans-I/O Raft consensus state machine.
// Supports Pre-Vote, single-server ConfChange (add/remove voter, add learner),
// ReadIndex linearizable reads, and InstallSnapshot compaction.
class RaftNode {
 public:
  explicit RaftNode(RaftConfig config);
  RaftNode(RaftConfig config, PersistentState restored);

  NodeId Id() const noexcept { return config_.id; }
  std::uint32_t GroupId() const noexcept { return config_.group_id; }
  Role GetRole() const noexcept { return role_; }
  Term CurrentTerm() const noexcept { return current_term_; }
  std::optional<NodeId> VotedFor() const noexcept { return voted_for_; }
  std::optional<NodeId> LeaderId() const noexcept { return leader_id_; }
  LogIndex CommitIndex() const noexcept { return commit_index_; }
  const RaftLog& Log() const noexcept { return log_; }

  std::size_t ClusterSize() const noexcept { return voters_.size(); }
  std::size_t QuorumSize() const noexcept { return ClusterSize() / 2 + 1; }
  bool IsVoter() const noexcept { return voters_.contains(config_.id); }
  bool IsLearner() const noexcept { return learners_.contains(config_.id); }
  ClusterTopology Topology() const;

  LogIndex PeerNextIndex(NodeId peer) const noexcept {
    auto it = next_index_.find(peer);
    return it == next_index_.end() ? 0 : it->second;
  }
  LogIndex PeerMatchIndex(NodeId peer) const noexcept {
    auto it = match_index_.find(peer);
    return it == match_index_.end() ? 0 : it->second;
  }

  StepOutput Tick();
  StepOutput Step(const RpcMessage& msg);

  std::pair<ProposeResult, StepOutput> Propose(std::string command_bytes);
  std::pair<ProposeResult, StepOutput> ProposeConfChange(const ConfChange& cc);
  StepOutput ReadIndex(std::uint64_t request_id);
  void CompactLog(LogIndex index, std::string snapshot_bytes);

 private:
  struct PendingRead {
    std::uint64_t request_id{0};
    LogIndex target_index{0};
    std::uint64_t heartbeat_seq{0};
  };

  void RebuildTopologyFromLog();
  void ApplyConfChangeToTopology(const ConfChange& cc,
                                 std::set<NodeId>& voters,
                                 std::set<NodeId>& learners) const;
  std::vector<NodeId> AllRemotePeers() const;

  void ResetElectionTimeout();
  void BecomeFollower(Term new_term, StepOutput& out);
  void StartPreVote(StepOutput& out);
  void StartElection(StepOutput& out);
  void BecomeLeader(StepOutput& out);

  void HandleRequestVote(NodeId from, const RequestVoteReq& req, StepOutput& out);
  void HandleRequestVoteResp(NodeId from, const RequestVoteResp& resp, StepOutput& out);
  void HandleAppendEntries(NodeId from, const AppendEntriesReq& req, StepOutput& out);
  void HandleAppendEntriesResp(NodeId from, const AppendEntriesResp& resp, StepOutput& out);
  void HandleInstallSnapshot(NodeId from, const InstallSnapshotReq& req, StepOutput& out);
  void HandleInstallSnapshotResp(NodeId from, const InstallSnapshotResp& resp, StepOutput& out);

  void BroadcastAppendEntries(StepOutput& out, std::uint64_t heartbeat_seq = 0);
  void SendAppendOrSnapshot(NodeId peer, StepOutput& out, std::uint64_t heartbeat_seq = 0);
  void AdvanceCommitIndex(StepOutput& out);
  void EmitCommittedEntry(const LogEntry& entry, StepOutput& out);
  void FlushReadyReads(StepOutput& out);
  void CancelPendingReads(StepOutput& out);

  RaftConfig config_;
  ClusterTopology base_topology_;
  std::set<NodeId> voters_;
  std::set<NodeId> learners_;
  std::mt19937_64 rng_;

  Term current_term_{0};
  std::optional<NodeId> voted_for_;
  RaftLog log_;
  std::optional<SnapshotData> snapshot_;

  Role role_{Role::kFollower};
  std::optional<NodeId> leader_id_;
  LogIndex commit_index_{0};
  LogIndex leader_noop_index_{0};
  LogIndex pending_conf_index_{0};

  int election_elapsed_{0};
  int election_timeout_{15};
  int heartbeat_elapsed_{0};

  std::unordered_set<NodeId> votes_received_;
  std::unordered_set<NodeId> prevotes_received_;
  std::unordered_map<NodeId, LogIndex> next_index_;
  std::unordered_map<NodeId, LogIndex> match_index_;

  std::uint64_t next_heartbeat_seq_{1};
  std::unordered_map<NodeId, std::uint64_t> peer_ack_seq_;
  std::vector<PendingRead> pending_reads_;
};

}  // namespace flashkv::raft
