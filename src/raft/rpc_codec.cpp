#include "raft/rpc_codec.hpp"
#include "common/codec.hpp"

namespace flashkv::raft {
namespace {

enum class RpcTag : std::uint8_t {
  kRequestVoteReq = 1,
  kRequestVoteResp = 2,
  kAppendEntriesReq = 3,
  kAppendEntriesResp = 4,
  kInstallSnapshotReq = 5,
  kInstallSnapshotResp = 6,
};

template <class... Ts>
struct Overloaded : Ts... {
  using Ts::operator()...;
};
template <class... Ts>
Overloaded(Ts...) -> Overloaded<Ts...>;

bool ReadBool(std::string_view& src, bool& out) {
  if (src.empty()) {
    return false;
  }
  out = (src[0] != 0);
  src.remove_prefix(1);
  return true;
}

void EncodeTopology(std::string& dst, const ClusterTopology& topo) {
  codec::AppendUint32(dst, static_cast<std::uint32_t>(topo.voters.size()));
  for (NodeId id : topo.voters) {
    codec::AppendUint32(dst, id);
  }
  codec::AppendUint32(dst, static_cast<std::uint32_t>(topo.learners.size()));
  for (NodeId id : topo.learners) {
    codec::AppendUint32(dst, id);
  }
}

bool DecodeTopology(std::string_view& src, ClusterTopology& topo) {
  std::uint32_t vc = 0;
  if (!codec::ReadUint32(src, vc)) return false;
  topo.voters.clear();
  topo.voters.reserve(vc);
  for (std::uint32_t i = 0; i < vc; ++i) {
    NodeId id = 0;
    if (!codec::ReadUint32(src, id)) return false;
    topo.voters.push_back(id);
  }
  std::uint32_t lc = 0;
  if (!codec::ReadUint32(src, lc)) return false;
  topo.learners.clear();
  topo.learners.reserve(lc);
  for (std::uint32_t i = 0; i < lc; ++i) {
    NodeId id = 0;
    if (!codec::ReadUint32(src, id)) return false;
    topo.learners.push_back(id);
  }
  return true;
}

}  // namespace

std::string EncodeConfChange(const ConfChange& cc) {
  std::string out;
  out.push_back(static_cast<char>(cc.action));
  codec::AppendUint32(out, cc.node_id);
  codec::AppendBytes(out, cc.peer_addr);
  return out;
}

std::optional<ConfChange> DecodeConfChange(std::string_view bytes) {
  if (bytes.empty()) {
    return std::nullopt;
  }
  ConfChange cc;
  cc.action = static_cast<ConfChange::Action>(static_cast<unsigned char>(bytes[0]));
  bytes.remove_prefix(1);
  if (!codec::ReadUint32(bytes, cc.node_id) || !codec::ReadBytes(bytes, cc.peer_addr) ||
      !bytes.empty()) {
    return std::nullopt;
  }
  return cc;
}

std::string EncodeRpc(const RpcMessage& msg) {
  std::string out;
  codec::AppendUint32(out, msg.group_id);
  codec::AppendUint32(out, msg.from);
  codec::AppendUint32(out, msg.to);

  std::visit(
      Overloaded{
          [&](const RequestVoteReq& r) {
            out.push_back(static_cast<char>(RpcTag::kRequestVoteReq));
            codec::AppendUint64(out, r.term);
            codec::AppendUint32(out, r.candidate_id);
            codec::AppendUint64(out, r.last_log_index);
            codec::AppendUint64(out, r.last_log_term);
            out.push_back(r.is_prevote ? 1 : 0);
          },
          [&](const RequestVoteResp& r) {
            out.push_back(static_cast<char>(RpcTag::kRequestVoteResp));
            codec::AppendUint64(out, r.term);
            out.push_back(r.vote_granted ? 1 : 0);
            out.push_back(r.is_prevote ? 1 : 0);
          },
          [&](const AppendEntriesReq& r) {
            out.push_back(static_cast<char>(RpcTag::kAppendEntriesReq));
            codec::AppendUint64(out, r.term);
            codec::AppendUint32(out, r.leader_id);
            codec::AppendUint64(out, r.prev_log_index);
            codec::AppendUint64(out, r.prev_log_term);
            codec::AppendUint64(out, r.leader_commit);
            codec::AppendUint64(out, r.heartbeat_seq);
            codec::AppendUint32(out, static_cast<std::uint32_t>(r.entries.size()));
            for (const auto& e : r.entries) {
              codec::AppendUint64(out, e.term);
              codec::AppendUint64(out, e.index);
              out.push_back(static_cast<char>(e.type));
              codec::AppendBytes(out, e.data);
            }
          },
          [&](const AppendEntriesResp& r) {
            out.push_back(static_cast<char>(RpcTag::kAppendEntriesResp));
            codec::AppendUint64(out, r.term);
            out.push_back(r.success ? 1 : 0);
            codec::AppendUint64(out, r.match_index);
            codec::AppendUint64(out, r.conflict_index);
            codec::AppendUint64(out, r.conflict_term);
            codec::AppendUint64(out, r.heartbeat_seq);
          },
          [&](const InstallSnapshotReq& r) {
            out.push_back(static_cast<char>(RpcTag::kInstallSnapshotReq));
            codec::AppendUint64(out, r.term);
            codec::AppendUint32(out, r.leader_id);
            codec::AppendUint64(out, r.last_included_index);
            codec::AppendUint64(out, r.last_included_term);
            codec::AppendBytes(out, r.data);
            EncodeTopology(out, r.topology);
          },
          [&](const InstallSnapshotResp& r) {
            out.push_back(static_cast<char>(RpcTag::kInstallSnapshotResp));
            codec::AppendUint64(out, r.term);
            out.push_back(r.success ? 1 : 0);
            codec::AppendUint64(out, r.last_included_index);
          },
      },
      msg.payload);

  return out;
}

std::optional<RpcMessage> DecodeRpc(std::string_view bytes) {
  RpcMessage msg;
  if (!codec::ReadUint32(bytes, msg.group_id) || !codec::ReadUint32(bytes, msg.from) ||
      !codec::ReadUint32(bytes, msg.to) || bytes.empty()) {
    return std::nullopt;
  }
  const auto tag = static_cast<RpcTag>(static_cast<unsigned char>(bytes[0]));
  bytes.remove_prefix(1);

  switch (tag) {
    case RpcTag::kRequestVoteReq: {
      RequestVoteReq r;
      if (!codec::ReadUint64(bytes, r.term) || !codec::ReadUint32(bytes, r.candidate_id) ||
          !codec::ReadUint64(bytes, r.last_log_index) ||
          !codec::ReadUint64(bytes, r.last_log_term) ||
          !ReadBool(bytes, r.is_prevote) || !bytes.empty()) {
        return std::nullopt;
      }
      msg.payload = r;
      return msg;
    }
    case RpcTag::kRequestVoteResp: {
      RequestVoteResp r;
      if (!codec::ReadUint64(bytes, r.term) || !ReadBool(bytes, r.vote_granted) ||
          !ReadBool(bytes, r.is_prevote) || !bytes.empty()) {
        return std::nullopt;
      }
      msg.payload = r;
      return msg;
    }
    case RpcTag::kAppendEntriesReq: {
      AppendEntriesReq r;
      std::uint32_t count = 0;
      if (!codec::ReadUint64(bytes, r.term) || !codec::ReadUint32(bytes, r.leader_id) ||
          !codec::ReadUint64(bytes, r.prev_log_index) ||
          !codec::ReadUint64(bytes, r.prev_log_term) ||
          !codec::ReadUint64(bytes, r.leader_commit) ||
          !codec::ReadUint64(bytes, r.heartbeat_seq) || !codec::ReadUint32(bytes, count)) {
        return std::nullopt;
      }
      r.entries.reserve(count);
      for (std::uint32_t i = 0; i < count; ++i) {
        LogEntry e;
        if (!codec::ReadUint64(bytes, e.term) || !codec::ReadUint64(bytes, e.index) ||
            bytes.empty()) {
          return std::nullopt;
        }
        e.type = static_cast<EntryType>(static_cast<unsigned char>(bytes[0]));
        bytes.remove_prefix(1);
        if (!codec::ReadBytes(bytes, e.data)) {
          return std::nullopt;
        }
        r.entries.push_back(std::move(e));
      }
      if (!bytes.empty()) {
        return std::nullopt;
      }
      msg.payload = std::move(r);
      return msg;
    }
    case RpcTag::kAppendEntriesResp: {
      AppendEntriesResp r;
      if (!codec::ReadUint64(bytes, r.term) || !ReadBool(bytes, r.success) ||
          !codec::ReadUint64(bytes, r.match_index) ||
          !codec::ReadUint64(bytes, r.conflict_index) ||
          !codec::ReadUint64(bytes, r.conflict_term) ||
          !codec::ReadUint64(bytes, r.heartbeat_seq) || !bytes.empty()) {
        return std::nullopt;
      }
      msg.payload = r;
      return msg;
    }
    case RpcTag::kInstallSnapshotReq: {
      InstallSnapshotReq r;
      if (!codec::ReadUint64(bytes, r.term) || !codec::ReadUint32(bytes, r.leader_id) ||
          !codec::ReadUint64(bytes, r.last_included_index) ||
          !codec::ReadUint64(bytes, r.last_included_term) ||
          !codec::ReadBytes(bytes, r.data) || !DecodeTopology(bytes, r.topology) ||
          !bytes.empty()) {
        return std::nullopt;
      }
      msg.payload = std::move(r);
      return msg;
    }
    case RpcTag::kInstallSnapshotResp: {
      InstallSnapshotResp r;
      if (!codec::ReadUint64(bytes, r.term) || !ReadBool(bytes, r.success) ||
          !codec::ReadUint64(bytes, r.last_included_index) || !bytes.empty()) {
        return std::nullopt;
      }
      msg.payload = r;
      return msg;
    }
  }
  return std::nullopt;
}

}  // namespace flashkv::raft
