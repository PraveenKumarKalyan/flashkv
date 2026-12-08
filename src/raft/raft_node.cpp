#include "raft/raft_node.hpp"
#include "raft/rpc_codec.hpp"

#include <algorithm>
#include <utility>

namespace flashkv::raft {
namespace {

template <class... Ts>
struct Overloaded : Ts... {
  using Ts::operator()...;
};
template <class... Ts>
Overloaded(Ts...) -> Overloaded<Ts...>;

ClusterTopology BuildInitialTopology(NodeId self, const std::vector<NodeId>& raw) {
  std::set<NodeId> voters;
  if (self != 0) {
    voters.insert(self);
  }
  for (NodeId id : raw) {
    if (id != 0) {
      voters.insert(id);
    }
  }
  ClusterTopology topo;
  topo.voters.assign(voters.begin(), voters.end());
  return topo;
}

}  // namespace

RaftNode::RaftNode(RaftConfig config) : RaftNode(std::move(config), PersistentState{}) {}

RaftNode::RaftNode(RaftConfig config, PersistentState restored)
    : config_(std::move(config)),
      base_topology_(BuildInitialTopology(config_.id, config_.peers)),
      rng_(config_.seed != 0 ? config_.seed
                             : (static_cast<std::uint64_t>(config_.id) * 0x9e3779b97f4a7c15ULL ^
                                static_cast<std::uint64_t>(config_.group_id) * 0x517cc1b727220a95ULL)),
      current_term_(restored.current_term),
      voted_for_(restored.voted_for),
      log_(std::move(restored.log)),
      snapshot_(std::move(restored.snapshot)) {
  if (snapshot_.has_value()) {
    if (!snapshot_->topology.voters.empty()) {
      base_topology_ = snapshot_->topology;
    }
    if (log_.SnapshotIndex() < snapshot_->last_included_index) {
      log_.ResetToSnapshot(snapshot_->last_included_index, snapshot_->last_included_term);
    }
  }
  commit_index_ = log_.SnapshotIndex();
  RebuildTopologyFromLog();
  ResetElectionTimeout();
}

ClusterTopology RaftNode::Topology() const {
  ClusterTopology topo;
  topo.voters.assign(voters_.begin(), voters_.end());
  topo.learners.assign(learners_.begin(), learners_.end());
  return topo;
}

void RaftNode::ApplyConfChangeToTopology(const ConfChange& cc,
                                         std::set<NodeId>& voters,
                                         std::set<NodeId>& learners) const {
  if (cc.node_id == 0) {
    return;
  }
  switch (cc.action) {
    case ConfChange::Action::kAddVoter:
      learners.erase(cc.node_id);
      voters.insert(cc.node_id);
      break;
    case ConfChange::Action::kAddLearner:
      if (!voters.contains(cc.node_id)) {
        learners.insert(cc.node_id);
      }
      break;
    case ConfChange::Action::kRemoveNode:
      voters.erase(cc.node_id);
      learners.erase(cc.node_id);
      break;
  }
}

void RaftNode::RebuildTopologyFromLog() {
  voters_.clear();
  learners_.clear();
  for (NodeId id : base_topology_.voters) {
    voters_.insert(id);
  }
  for (NodeId id : base_topology_.learners) {
    learners_.insert(id);
  }
  pending_conf_index_ = 0;

  for (LogIndex idx = log_.SnapshotIndex() + 1; idx <= log_.LastIndex(); ++idx) {
    const auto* entry = log_.EntryAt(idx);
    if (entry && entry->type == EntryType::kConfChange) {
      if (auto cc = DecodeConfChange(entry->data)) {
        ApplyConfChangeToTopology(*cc, voters_, learners_);
        if (idx > commit_index_) {
          pending_conf_index_ = idx;
        }
      }
    }
  }
}

std::vector<NodeId> RaftNode::AllRemotePeers() const {
  std::set<NodeId> remote;
  for (NodeId id : voters_) {
    if (id != config_.id) remote.insert(id);
  }
  for (NodeId id : learners_) {
    if (id != config_.id) remote.insert(id);
  }
  return std::vector<NodeId>(remote.begin(), remote.end());
}

void RaftNode::ResetElectionTimeout() {
  const int mult = std::max(1, config_.election_timeout_multiplier);
  const int lo = std::max(1, config_.election_timeout_min_ticks) * mult;
  const int hi = std::max(lo, config_.election_timeout_max_ticks * mult);
  std::uniform_int_distribution<int> dist(lo, hi);
  election_timeout_ = dist(rng_);
  election_elapsed_ = 0;
}

void RaftNode::BecomeFollower(Term new_term, StepOutput& out) {
  const bool meta_changed = (new_term != current_term_) || voted_for_.has_value();
  current_term_ = new_term;
  voted_for_.reset();
  role_ = Role::kFollower;
  leader_id_.reset();
  votes_received_.clear();
  prevotes_received_.clear();
  ResetElectionTimeout();
  CancelPendingReads(out);
  if (meta_changed) {
    out.persist_meta = true;
  }
}

StepOutput RaftNode::Tick() {
  StepOutput out;
  if (role_ == Role::kLeader) {
    ++heartbeat_elapsed_;
    if (heartbeat_elapsed_ >= std::max(1, config_.heartbeat_interval_ticks)) {
      heartbeat_elapsed_ = 0;
      const std::uint64_t seq = pending_reads_.empty() ? 0 : next_heartbeat_seq_++;
      BroadcastAppendEntries(out, seq);
    }
    return out;
  }

  if (!IsVoter()) {
    return out;
  }

  ++election_elapsed_;
  if (election_elapsed_ >= election_timeout_) {
    if (config_.enable_prevote && role_ != Role::kCandidate) {
      StartPreVote(out);
    } else {
      StartElection(out);
    }
  }
  return out;
}

void RaftNode::StartPreVote(StepOutput& out) {
  role_ = Role::kPreCandidate;
  leader_id_.reset();
  prevotes_received_.clear();
  prevotes_received_.insert(config_.id);
  ResetElectionTimeout();

  if (prevotes_received_.size() >= QuorumSize()) {
    StartElection(out);
    return;
  }

  const LogIndex last_idx = log_.LastIndex();
  const Term last_term = log_.LastTerm();
  for (NodeId peer : voters_) {
    if (peer == config_.id) continue;
    out.messages.push_back(RpcMessage{
        config_.id,
        peer,
        RequestVoteReq{current_term_ + 1, config_.id, last_idx, last_term, true},
        config_.group_id,
    });
  }
}

void RaftNode::StartElection(StepOutput& out) {
  ++current_term_;
  role_ = Role::kCandidate;
  leader_id_.reset();
  voted_for_ = config_.id;
  votes_received_.clear();
  votes_received_.insert(config_.id);
  prevotes_received_.clear();
  ResetElectionTimeout();
  CancelPendingReads(out);
  out.persist_meta = true;

  if (votes_received_.size() >= QuorumSize()) {
    BecomeLeader(out);
    return;
  }

  const LogIndex last_idx = log_.LastIndex();
  const Term last_term = log_.LastTerm();
  for (NodeId peer : voters_) {
    if (peer == config_.id) continue;
    out.messages.push_back(RpcMessage{
        config_.id,
        peer,
        RequestVoteReq{current_term_, config_.id, last_idx, last_term, false},
        config_.group_id,
    });
  }
}

void RaftNode::BecomeLeader(StepOutput& out) {
  role_ = Role::kLeader;
  leader_id_ = config_.id;
  heartbeat_elapsed_ = 0;
  next_index_.clear();
  match_index_.clear();
  peer_ack_seq_.clear();

  const LogIndex next_idx = log_.LastIndex() + 1;
  for (NodeId peer : AllRemotePeers()) {
    next_index_[peer] = next_idx;
    match_index_[peer] = 0;
    peer_ack_seq_[peer] = 0;
  }

  LogEntry noop{current_term_, next_idx, EntryType::kNoOp, {}};
  log_.Append(noop);
  leader_noop_index_ = noop.index;
  out.append_entries.push_back(noop);

  if (ClusterSize() == 1) {
    AdvanceCommitIndex(out);
  } else {
    BroadcastAppendEntries(out);
  }
}

StepOutput RaftNode::Step(const RpcMessage& msg) {
  StepOutput out;
  std::visit(
      Overloaded{
          [&](const RequestVoteReq& r) { HandleRequestVote(msg.from, r, out); },
          [&](const RequestVoteResp& r) { HandleRequestVoteResp(msg.from, r, out); },
          [&](const AppendEntriesReq& r) { HandleAppendEntries(msg.from, r, out); },
          [&](const AppendEntriesResp& r) { HandleAppendEntriesResp(msg.from, r, out); },
          [&](const InstallSnapshotReq& r) { HandleInstallSnapshot(msg.from, r, out); },
          [&](const InstallSnapshotResp& r) { HandleInstallSnapshotResp(msg.from, r, out); },
      },
      msg.payload);
  return out;
}

std::pair<ProposeResult, StepOutput> RaftNode::Propose(std::string command_bytes) {
  StepOutput out;
  if (role_ != Role::kLeader) {
    return {ProposeResult{false, 0, current_term_, leader_id_.value_or(0), "not leader"}, out};
  }

  LogEntry entry{current_term_, log_.LastIndex() + 1, EntryType::kCommand, std::move(command_bytes)};
  log_.Append(entry);
  out.append_entries.push_back(entry);

  const ProposeResult res{true, entry.index, entry.term, config_.id, {}};
  if (ClusterSize() == 1) {
    AdvanceCommitIndex(out);
  } else {
    heartbeat_elapsed_ = 0;
    BroadcastAppendEntries(out);
  }
  return {res, out};
}

std::pair<ProposeResult, StepOutput> RaftNode::ProposeConfChange(const ConfChange& cc) {
  StepOutput out;
  if (role_ != Role::kLeader) {
    return {ProposeResult{false, 0, current_term_, leader_id_.value_or(0), "not leader"}, out};
  }
  if (pending_conf_index_ > commit_index_) {
    return {ProposeResult{false, 0, current_term_, config_.id,
                          "another configuration change is pending"},
            out};
  }
  if (cc.action == ConfChange::Action::kRemoveNode && voters_.contains(cc.node_id) &&
      voters_.size() <= 1) {
    return {ProposeResult{false, 0, current_term_, config_.id, "cannot remove last voter"}, out};
  }

  LogEntry entry{current_term_, log_.LastIndex() + 1, EntryType::kConfChange, EncodeConfChange(cc)};
  log_.Append(entry);
  pending_conf_index_ = entry.index;
  out.append_entries.push_back(entry);

  ApplyConfChangeToTopology(cc, voters_, learners_);
  if (cc.node_id != config_.id &&
      (cc.action == ConfChange::Action::kAddVoter || cc.action == ConfChange::Action::kAddLearner)) {
    next_index_.try_emplace(cc.node_id, log_.LastIndex());
    match_index_.try_emplace(cc.node_id, 0);
    peer_ack_seq_.try_emplace(cc.node_id, 0);
  }

  const ProposeResult res{true, entry.index, entry.term, config_.id, {}};
  if (ClusterSize() == 1) {
    AdvanceCommitIndex(out);
  } else {
    heartbeat_elapsed_ = 0;
    BroadcastAppendEntries(out);
  }
  return {res, out};
}

StepOutput RaftNode::ReadIndex(std::uint64_t request_id) {
  StepOutput out;
  if (role_ != Role::kLeader) {
    out.ready_reads.push_back(ReadReady{request_id, false, leader_id_.value_or(0)});
    return out;
  }

  const LogIndex target = std::max(commit_index_, leader_noop_index_);
  if (ClusterSize() == 1) {
    if (commit_index_ >= target) {
      out.ready_reads.push_back(ReadReady{request_id, true, config_.id});
    } else {
      pending_reads_.push_back(PendingRead{request_id, target, 0});
    }
    return out;
  }

  const std::uint64_t seq = next_heartbeat_seq_++;
  pending_reads_.push_back(PendingRead{request_id, target, seq});
  heartbeat_elapsed_ = 0;
  BroadcastAppendEntries(out, seq);
  return out;
}

void RaftNode::CompactLog(LogIndex index, std::string snapshot_bytes) {
  if (index <= log_.SnapshotIndex() || index > commit_index_) {
    return;
  }
  const auto term_opt = log_.TermAt(index);
  if (!term_opt.has_value()) {
    return;
  }
  // Compute topology exactly as of `index`.
  std::set<NodeId> snap_voters(base_topology_.voters.begin(), base_topology_.voters.end());
  std::set<NodeId> snap_learners(base_topology_.learners.begin(), base_topology_.learners.end());
  for (LogIndex idx = log_.SnapshotIndex() + 1; idx <= index; ++idx) {
    const auto* entry = log_.EntryAt(idx);
    if (entry && entry->type == EntryType::kConfChange) {
      if (auto cc = DecodeConfChange(entry->data)) {
        ApplyConfChangeToTopology(*cc, snap_voters, snap_learners);
      }
    }
  }
  base_topology_.voters.assign(snap_voters.begin(), snap_voters.end());
  base_topology_.learners.assign(snap_learners.begin(), snap_learners.end());

  snapshot_ = SnapshotData{index, *term_opt, std::move(snapshot_bytes), base_topology_};
  log_.CompactTo(index, *term_opt);
}

void RaftNode::HandleRequestVote(NodeId from, const RequestVoteReq& req, StepOutput& out) {
  if (req.is_prevote) {
    RequestVoteResp resp{current_term_, false, true};
    const bool active_leader =
        leader_id_.has_value() && election_elapsed_ < config_.election_timeout_min_ticks;
    const LogIndex my_last_idx = log_.LastIndex();
    const Term my_last_term = log_.LastTerm();
    const bool log_ok =
        (req.last_log_term > my_last_term) ||
        (req.last_log_term == my_last_term && req.last_log_index >= my_last_idx);
    if (!active_leader && req.term > current_term_ && log_ok && voters_.contains(from)) {
      resp.vote_granted = true;
    }
    out.messages.push_back(RpcMessage{config_.id, from, resp, config_.group_id});
    return;
  }

  if (req.term > current_term_) {
    BecomeFollower(req.term, out);
  }

  RequestVoteResp resp{current_term_, false, false};
  if (req.term < current_term_) {
    out.messages.push_back(RpcMessage{config_.id, from, resp, config_.group_id});
    return;
  }

  const LogIndex my_last_idx = log_.LastIndex();
  const Term my_last_term = log_.LastTerm();
  const bool log_ok =
      (req.last_log_term > my_last_term) ||
      (req.last_log_term == my_last_term && req.last_log_index >= my_last_idx);
  const bool can_vote = (!voted_for_.has_value() || *voted_for_ == req.candidate_id);

  if (can_vote && log_ok) {
    if (!voted_for_.has_value() || *voted_for_ != req.candidate_id) {
      voted_for_ = req.candidate_id;
      out.persist_meta = true;
    }
    election_elapsed_ = 0;
    resp.vote_granted = true;
  }
  out.messages.push_back(RpcMessage{config_.id, from, resp, config_.group_id});
}

void RaftNode::HandleRequestVoteResp(NodeId from, const RequestVoteResp& resp, StepOutput& out) {
  if (resp.is_prevote) {
    if (resp.term > current_term_) {
      BecomeFollower(resp.term, out);
      return;
    }
    if (role_ != Role::kPreCandidate || !voters_.contains(from)) {
      return;
    }
    if (resp.vote_granted) {
      prevotes_received_.insert(from);
      if (prevotes_received_.size() >= QuorumSize()) {
        StartElection(out);
      }
    }
    return;
  }

  if (resp.term > current_term_) {
    BecomeFollower(resp.term, out);
    return;
  }
  if (role_ != Role::kCandidate || resp.term != current_term_) {
    return;
  }
  if (resp.vote_granted && voters_.contains(from)) {
    votes_received_.insert(from);
    if (votes_received_.size() >= QuorumSize()) {
      BecomeLeader(out);
    }
  }
}

void RaftNode::HandleAppendEntries(NodeId from, const AppendEntriesReq& req, StepOutput& out) {
  if (req.term > current_term_) {
    BecomeFollower(req.term, out);
  }

  AppendEntriesResp resp{current_term_, false, 0, 0, 0, req.heartbeat_seq};
  if (req.term < current_term_) {
    out.messages.push_back(RpcMessage{config_.id, from, resp, config_.group_id});
    return;
  }

  if (role_ != Role::kFollower) {
    role_ = Role::kFollower;
    votes_received_.clear();
    prevotes_received_.clear();
    CancelPendingReads(out);
  }
  leader_id_ = req.leader_id;
  election_elapsed_ = 0;

  std::size_t entry_offset = 0;
  LogIndex effective_prev_index = req.prev_log_index;
  Term effective_prev_term = req.prev_log_term;

  if (effective_prev_index < log_.SnapshotIndex()) {
    const LogIndex end_index = req.prev_log_index + req.entries.size();
    if (end_index < log_.SnapshotIndex()) {
      resp.success = true;
      resp.match_index = end_index;
      out.messages.push_back(RpcMessage{config_.id, from, resp, config_.group_id});
      return;
    }
    if (req.entries.empty()) {
      resp.success = true;
      resp.match_index = req.prev_log_index;
      out.messages.push_back(RpcMessage{config_.id, from, resp, config_.group_id});
      return;
    }
    const std::size_t snap_offset =
        static_cast<std::size_t>(log_.SnapshotIndex() - req.prev_log_index);
    if (snap_offset == 0 || snap_offset > req.entries.size() ||
        req.entries[snap_offset - 1].term != log_.SnapshotTerm()) {
      resp.conflict_index = log_.SnapshotIndex() + 1;
      out.messages.push_back(RpcMessage{config_.id, from, resp, config_.group_id});
      return;
    }
    effective_prev_index = log_.SnapshotIndex();
    effective_prev_term = log_.SnapshotTerm();
    entry_offset = snap_offset;
  }

  if (effective_prev_index > log_.LastIndex()) {
    resp.conflict_index = log_.LastIndex() + 1;
    out.messages.push_back(RpcMessage{config_.id, from, resp, config_.group_id});
    return;
  }

  const auto prev_term_opt = log_.TermAt(effective_prev_index);
  if (!prev_term_opt.has_value() || *prev_term_opt != effective_prev_term) {
    const Term conflict_term = prev_term_opt.value_or(0);
    resp.conflict_term = conflict_term;
    resp.conflict_index =
        conflict_term != 0 ? log_.FirstIndexWithTerm(conflict_term) : (log_.SnapshotIndex() + 1);
    out.messages.push_back(RpcMessage{config_.id, from, resp, config_.group_id});
    return;
  }

  bool truncated = false;
  bool appended_conf = false;
  for (std::size_t i = entry_offset; i < req.entries.size(); ++i) {
    const LogEntry& incoming = req.entries[i];
    const auto existing_term = log_.TermAt(incoming.index);
    if (existing_term.has_value()) {
      if (*existing_term == incoming.term) {
        continue;
      }
      if (!truncated) {
        out.truncate_from_index = incoming.index;
        truncated = true;
      }
      log_.TruncateSuffixFrom(incoming.index);
    }
    log_.Append(incoming);
    out.append_entries.push_back(incoming);
    if (incoming.type == EntryType::kConfChange) {
      appended_conf = true;
    }
  }
  if (truncated || appended_conf) {
    RebuildTopologyFromLog();
  }

  const LogIndex matched_end = req.prev_log_index + req.entries.size();
  if (req.leader_commit > commit_index_) {
    const LogIndex new_commit = std::min(req.leader_commit, matched_end);
    for (LogIndex idx = commit_index_ + 1; idx <= new_commit; ++idx) {
      if (const auto* entry = log_.EntryAt(idx)) {
        EmitCommittedEntry(*entry, out);
      }
    }
    if (new_commit > commit_index_) {
      commit_index_ = new_commit;
    }
  }

  resp.success = true;
  resp.match_index = matched_end;
  out.messages.push_back(RpcMessage{config_.id, from, resp, config_.group_id});
}

void RaftNode::HandleAppendEntriesResp(NodeId from,
                                       const AppendEntriesResp& resp,
                                       StepOutput& out) {
  if (resp.term > current_term_) {
    BecomeFollower(resp.term, out);
    return;
  }
  if (role_ != Role::kLeader || resp.term != current_term_) {
    return;
  }

  if (resp.heartbeat_seq > peer_ack_seq_[from]) {
    peer_ack_seq_[from] = resp.heartbeat_seq;
  }

  if (resp.success) {
    if (resp.match_index > match_index_[from]) {
      match_index_[from] = resp.match_index;
    }
    if (match_index_[from] + 1 > next_index_[from]) {
      next_index_[from] = match_index_[from] + 1;
    }
    AdvanceCommitIndex(out);
    FlushReadyReads(out);
    return;
  }

  LogIndex next_guess = next_index_[from] > 1 ? next_index_[from] - 1 : 1;
  if (resp.conflict_term != 0) {
    bool found_term = false;
    for (LogIndex idx = std::min(next_index_[from], log_.LastIndex()); idx > log_.SnapshotIndex();
         --idx) {
      if (log_.TermAt(idx) == resp.conflict_term) {
        next_guess = idx + 1;
        found_term = true;
        break;
      }
    }
    if (!found_term && resp.conflict_index > 0) {
      next_guess = resp.conflict_index;
    }
  } else if (resp.conflict_index > 0) {
    next_guess = resp.conflict_index;
  }

  const LogIndex floor_idx = match_index_[from] + 1;
  const LogIndex cur_next = next_index_[from];
  if (next_guess >= cur_next && cur_next > floor_idx) {
    next_guess = cur_next - 1;
  }
  next_index_[from] = std::max(floor_idx, std::min(next_guess, log_.LastIndex() + 1));

  SendAppendOrSnapshot(from, out, 0);
  FlushReadyReads(out);
}

void RaftNode::HandleInstallSnapshot(NodeId from,
                                     const InstallSnapshotReq& req,
                                     StepOutput& out) {
  if (req.term > current_term_) {
    BecomeFollower(req.term, out);
  }

  InstallSnapshotResp resp{current_term_, false, 0};
  if (req.term < current_term_) {
    out.messages.push_back(RpcMessage{config_.id, from, resp, config_.group_id});
    return;
  }

  if (role_ != Role::kFollower) {
    role_ = Role::kFollower;
    votes_received_.clear();
    prevotes_received_.clear();
    CancelPendingReads(out);
  }
  leader_id_ = req.leader_id;
  election_elapsed_ = 0;

  if (req.last_included_index <= commit_index_) {
    resp.success = true;
    resp.last_included_index = req.last_included_index;
    out.messages.push_back(RpcMessage{config_.id, from, resp, config_.group_id});
    return;
  }

  const auto existing_term = log_.TermAt(req.last_included_index);
  if (existing_term.has_value() && *existing_term == req.last_included_term) {
    log_.CompactTo(req.last_included_index, req.last_included_term);
  } else {
    log_.ResetToSnapshot(req.last_included_index, req.last_included_term);
  }

  if (!req.topology.voters.empty()) {
    base_topology_ = req.topology;
  }
  snapshot_ =
      SnapshotData{req.last_included_index, req.last_included_term, req.data, base_topology_};
  commit_index_ = std::max(commit_index_, req.last_included_index);
  RebuildTopologyFromLog();
  out.installed_snapshot = snapshot_;

  resp.success = true;
  resp.last_included_index = req.last_included_index;
  out.messages.push_back(RpcMessage{config_.id, from, resp, config_.group_id});
}

void RaftNode::HandleInstallSnapshotResp(NodeId from,
                                         const InstallSnapshotResp& resp,
                                         StepOutput& out) {
  if (resp.term > current_term_) {
    BecomeFollower(resp.term, out);
    return;
  }
  if (role_ != Role::kLeader || resp.term != current_term_) {
    return;
  }
  if (resp.success && resp.last_included_index > 0) {
    match_index_[from] = std::max(match_index_[from], resp.last_included_index);
    next_index_[from] = std::max(next_index_[from], match_index_[from] + 1);
  }
}

void RaftNode::BroadcastAppendEntries(StepOutput& out, std::uint64_t heartbeat_seq) {
  for (NodeId peer : AllRemotePeers()) {
    SendAppendOrSnapshot(peer, out, heartbeat_seq);
  }
}

void RaftNode::SendAppendOrSnapshot(NodeId peer, StepOutput& out, std::uint64_t heartbeat_seq) {
  const auto it = next_index_.find(peer);
  const LogIndex next_idx = (it == next_index_.end()) ? (log_.LastIndex() + 1) : it->second;
  if (next_idx <= log_.SnapshotIndex() && snapshot_.has_value()) {
    out.messages.push_back(RpcMessage{
        config_.id,
        peer,
        InstallSnapshotReq{current_term_, config_.id, snapshot_->last_included_index,
                           snapshot_->last_included_term, snapshot_->state_bytes,
                           snapshot_->topology},
        config_.group_id,
    });
    return;
  }

  const LogIndex prev_idx = next_idx > 0 ? next_idx - 1 : 0;
  const Term prev_term = log_.TermAt(prev_idx).value_or(0);
  auto entries = log_.SliceFrom(next_idx, config_.max_entries_per_append);

  out.messages.push_back(RpcMessage{
      config_.id,
      peer,
      AppendEntriesReq{current_term_, config_.id, prev_idx, prev_term, std::move(entries),
                         commit_index_, heartbeat_seq},
      config_.group_id,
  });
}

void RaftNode::EmitCommittedEntry(const LogEntry& entry, StepOutput& out) {
  out.committed_entries.push_back(entry);
  if (entry.type == EntryType::kConfChange) {
    if (auto cc = DecodeConfChange(entry.data)) {
      out.committed_conf_changes.push_back(*cc);
      // If a leader removes itself from voters, step down once committed.
      if (role_ == Role::kLeader && cc->action == ConfChange::Action::kRemoveNode &&
          cc->node_id == config_.id) {
        role_ = Role::kFollower;
        leader_id_.reset();
        CancelPendingReads(out);
      }
    }
  }
}

void RaftNode::AdvanceCommitIndex(StepOutput& out) {
  const LogIndex last_idx = log_.LastIndex();
  for (LogIndex n = last_idx; n > commit_index_; --n) {
    const auto term_opt = log_.TermAt(n);
    if (!term_opt.has_value() || *term_opt != current_term_) {
      continue;
    }
    std::size_t replicas = IsVoter() ? 1 : 0;
    for (NodeId voter : voters_) {
      if (voter == config_.id) continue;
      auto it = match_index_.find(voter);
      if (it != match_index_.end() && it->second >= n) {
        ++replicas;
      }
    }
    if (replicas >= QuorumSize()) {
      const LogIndex old_commit = commit_index_;
      commit_index_ = n;
      for (LogIndex idx = old_commit + 1; idx <= n; ++idx) {
        if (const auto* entry = log_.EntryAt(idx)) {
          EmitCommittedEntry(*entry, out);
        }
      }
      break;
    }
  }
}

void RaftNode::FlushReadyReads(StepOutput& out) {
  std::vector<PendingRead> remaining;
  remaining.reserve(pending_reads_.size());
  for (const auto& read : pending_reads_) {
    if (commit_index_ < read.target_index) {
      remaining.push_back(read);
      continue;
    }
    std::size_t acks = IsVoter() ? 1 : 0;
    for (NodeId voter : voters_) {
      if (voter == config_.id) continue;
      auto it = peer_ack_seq_.find(voter);
      if (it != peer_ack_seq_.end() && it->second >= read.heartbeat_seq) {
        ++acks;
      }
    }
    if (acks >= QuorumSize()) {
      out.ready_reads.push_back(ReadReady{read.request_id, true, config_.id});
    } else {
      remaining.push_back(read);
    }
  }
  pending_reads_ = std::move(remaining);
}

void RaftNode::CancelPendingReads(StepOutput& out) {
  for (const auto& read : pending_reads_) {
    out.ready_reads.push_back(ReadReady{read.request_id, false, leader_id_.value_or(0)});
  }
  pending_reads_.clear();
}

}  // namespace flashkv::raft
