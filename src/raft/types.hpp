#pragma once

#include <cstdint>
#include <optional>
#include <string>
#include <variant>
#include <vector>

namespace flashkv::raft {

using NodeId = std::uint32_t;
using Term = std::uint64_t;
using LogIndex = std::uint64_t;

enum class Role : std::uint8_t {
  kFollower = 0,
  kCandidate = 1,
  kLeader = 2,
  kPreCandidate = 3,
};

enum class EntryType : std::uint8_t {
  kCommand = 1,
  kNoOp = 2,
  kConfChange = 3,
};

struct ConfChange {
  enum class Action : std::uint8_t {
    kAddVoter = 1,
    kAddLearner = 2,
    kRemoveNode = 3,
  };
  Action action{Action::kAddVoter};
  NodeId node_id{0};
  std::string peer_addr;
};

struct ClusterTopology {
  std::vector<NodeId> voters;
  std::vector<NodeId> learners;
};

struct LogEntry {
  Term term{0};
  LogIndex index{0};
  EntryType type{EntryType::kCommand};
  std::string data;
};

struct RequestVoteReq {
  Term term{0};
  NodeId candidate_id{0};
  LogIndex last_log_index{0};
  Term last_log_term{0};
  bool is_prevote{false};
};

struct RequestVoteResp {
  Term term{0};
  bool vote_granted{false};
  bool is_prevote{false};
};

struct AppendEntriesReq {
  Term term{0};
  NodeId leader_id{0};
  LogIndex prev_log_index{0};
  Term prev_log_term{0};
  std::vector<LogEntry> entries;
  LogIndex leader_commit{0};
  std::uint64_t heartbeat_seq{0};
};

struct AppendEntriesResp {
  Term term{0};
  bool success{false};
  LogIndex match_index{0};
  LogIndex conflict_index{0};
  Term conflict_term{0};
  std::uint64_t heartbeat_seq{0};
};

struct InstallSnapshotReq {
  Term term{0};
  NodeId leader_id{0};
  LogIndex last_included_index{0};
  Term last_included_term{0};
  std::string data;
  ClusterTopology topology;
};

struct InstallSnapshotResp {
  Term term{0};
  bool success{false};
  LogIndex last_included_index{0};
};

using RpcPayload = std::variant<RequestVoteReq,
                                RequestVoteResp,
                                AppendEntriesReq,
                                AppendEntriesResp,
                                InstallSnapshotReq,
                                InstallSnapshotResp>;

struct RpcMessage {
  NodeId from{0};
  NodeId to{0};
  RpcPayload payload;
  std::uint32_t group_id{0};
};

struct SnapshotData {
  LogIndex last_included_index{0};
  Term last_included_term{0};
  std::string state_bytes;
  ClusterTopology topology;
};

struct ProposeResult {
  bool accepted{false};
  LogIndex index{0};
  Term term{0};
  NodeId leader_hint{0};
  std::string error;
};

struct ReadReady {
  std::uint64_t request_id{0};
  bool ok{false};
  NodeId leader_hint{0};
};

struct StepOutput {
  std::vector<RpcMessage> messages;
  std::vector<LogEntry> committed_entries;
  std::vector<ConfChange> committed_conf_changes;
  std::vector<ReadReady> ready_reads;

  // Persistence actions the runtime must apply synchronously before sending `messages`.
  bool persist_meta{false};
  std::optional<LogIndex> truncate_from_index;
  std::vector<LogEntry> append_entries;
  std::optional<SnapshotData> installed_snapshot;
};

}  // namespace flashkv::raft
