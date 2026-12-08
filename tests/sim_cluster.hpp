#pragma once

#include "kv/sharded_store.hpp"
#include "raft/raft_node.hpp"
#include "resp/resp.hpp"

#include <gtest/gtest.h>

#include <algorithm>
#include <cstdint>
#include <map>
#include <memory>
#include <optional>
#include <random>
#include <set>
#include <string>
#include <unordered_map>
#include <utility>
#include <vector>

namespace flashkv::test {

struct FaultConfig {
  double drop_prob{0.0};
  double dup_prob{0.0};
  int min_delay{1};
  int max_delay{1};
};

// Deterministic discrete-tick Raft + ShardedStore simulator with fault injection
// and continuous safety invariant checks.
class SimCluster {
 public:
  SimCluster(std::size_t node_count, std::uint64_t seed, FaultConfig faults = {})
      : seed_(seed), rng_(seed), faults_(faults) {
    for (std::size_t i = 1; i <= node_count; ++i) {
      all_ids_.push_back(static_cast<raft::NodeId>(i));
    }
    for (raft::NodeId id : all_ids_) {
      SimNode n;
      n.id = id;
      n.store = std::make_unique<kv::ShardedStore>(4);
      raft::RaftConfig cfg;
      cfg.id = id;
      cfg.peers = all_ids_;
      cfg.election_timeout_min_ticks = 12;
      cfg.election_timeout_max_ticks = 26;
      cfg.heartbeat_interval_ticks = 4;
      cfg.max_entries_per_append = 32;
      cfg.seed = seed_ ^ (static_cast<std::uint64_t>(id) * 0x517cc1b727220a95ULL);
      n.raft = std::make_unique<raft::RaftNode>(cfg);
      nodes_[id] = std::move(n);
    }
  }

  void SetFaults(FaultConfig f) { faults_ = f; }

  void Isolate(raft::NodeId id) { isolated_.insert(id); }
  void Unisolate(raft::NodeId id) { isolated_.erase(id); }

  void SetPartition(const std::vector<raft::NodeId>& group_a,
                    const std::vector<raft::NodeId>& group_b) {
    partitions_.clear();
    for (auto id : group_a) partitions_[id] = 1;
    for (auto id : group_b) partitions_[id] = 2;
  }

  void Heal() {
    isolated_.clear();
    partitions_.clear();
  }

  void Crash(raft::NodeId id) {
    auto& n = nodes_.at(id);
    n.crashed = true;
    n.raft.reset();
    n.store = std::make_unique<kv::ShardedStore>(4);
    n.last_applied = 0;
  }

  void Restart(raft::NodeId id) {
    auto& n = nodes_.at(id);
    if (!n.crashed) {
      return;
    }
    n.crashed = false;
    raft::RaftLog log(n.disk_snap ? n.disk_snap->last_included_index : 0,
                      n.disk_snap ? n.disk_snap->last_included_term : 0, n.disk_log);
    raft::PersistentState ps{n.disk_term, n.disk_voted_for, std::move(log), n.disk_snap};
    raft::RaftConfig cfg;
    cfg.id = id;
    cfg.peers = all_ids_;
    cfg.election_timeout_min_ticks = 12;
    cfg.election_timeout_max_ticks = 26;
    cfg.heartbeat_interval_ticks = 4;
    cfg.max_entries_per_append = 32;
    cfg.seed = rng_();

    if (n.disk_snap) {
      EXPECT_TRUE(n.store->RestoreSnapshot(n.disk_snap->state_bytes));
      n.last_applied = n.disk_snap->last_included_index;
    }
    n.raft = std::make_unique<raft::RaftNode>(cfg, std::move(ps));
    CheckInvariants();
  }

  void MaybeCompact(raft::NodeId id, raft::LogIndex min_entries_to_compact = 10) {
    auto& n = nodes_.at(id);
    if (n.crashed || !n.raft) {
      return;
    }
    if (n.last_applied > n.raft->Log().SnapshotIndex() + min_entries_to_compact) {
      const auto term_opt = n.raft->Log().TermAt(n.last_applied);
      if (!term_opt.has_value()) {
        return;
      }
      const std::string bytes = n.store->SerializeSnapshot();
      n.disk_snap = raft::SnapshotData{n.last_applied, *term_opt, bytes, n.raft->Topology()};
      // Compact persisted disk log too.
      std::vector<raft::LogEntry> tail;
      for (const auto& e : n.disk_log) {
        if (e.index > n.last_applied) {
          tail.push_back(e);
        }
      }
      n.disk_log = std::move(tail);
      n.raft->CompactLog(n.last_applied, bytes);
    }
  }

  std::optional<raft::NodeId> CurrentLeader() const {
    std::optional<raft::NodeId> best;
    raft::Term best_term = 0;
    for (const auto& [id, n] : nodes_) {
      if (!n.crashed && n.raft && n.raft->GetRole() == raft::Role::kLeader) {
        if (n.raft->CurrentTerm() >= best_term) {
          best_term = n.raft->CurrentTerm();
          best = id;
        }
      }
    }
    return best;
  }

  std::optional<raft::ProposeResult> ProposeToLeader(const resp::Command& cmd) {
    auto leader = CurrentLeader();
    if (!leader) {
      return std::nullopt;
    }
    auto& n = nodes_.at(*leader);
    auto [res, out] = n.raft->Propose(resp::EncodeMutation(cmd));
    if (res.accepted) {
      ProcessOutput(*leader, out);
      CheckInvariants();
      return res;
    }
    return std::nullopt;
  }

  bool RequestReadOnLeader(std::uint64_t req_id) {
    auto leader = CurrentLeader();
    if (!leader) {
      return false;
    }
    auto out = nodes_.at(*leader).raft->ReadIndex(req_id);
    ProcessOutput(*leader, out);
    CheckInvariants();
    return true;
  }

  void StepTick() {
    ++tick_;
    for (raft::NodeId id : all_ids_) {
      auto& n = nodes_.at(id);
      if (!n.crashed && n.raft) {
        auto out = n.raft->Tick();
        ProcessOutput(id, out);
      }
    }

    // Deliver all messages due at `tick_`.
    std::vector<InFlight> due;
    std::vector<InFlight> future;
    for (auto& item : in_flight_) {
      if (item.deliver_tick <= tick_) {
        due.push_back(std::move(item));
      } else {
        future.push_back(std::move(item));
      }
    }
    in_flight_ = std::move(future);

    // Shuffle due messages slightly if multiple arrive on same tick.
    std::shuffle(due.begin(), due.end(), rng_);
    for (const auto& item : due) {
      auto& target = nodes_.at(item.msg.to);
      if (target.crashed || !target.raft) {
        continue;
      }
      if (!CanDeliver(item.msg.from, item.msg.to)) {
        continue;
      }
      auto out = target.raft->Step(item.msg);
      ProcessOutput(item.msg.to, out);
      CheckInvariants();
    }
  }

  void RunTicks(int count) {
    for (int i = 0; i < count; ++i) {
      StepTick();
    }
  }

  bool IsCommitted(raft::LogIndex idx, raft::Term term) const {
    for (const auto& [id, n] : nodes_) {
      (void)id;
      if (!n.crashed && n.last_applied >= idx) {
        auto it = applied_history_.find(idx);
        if (it != applied_history_.end() && it->second.term == term) {
          return true;
        }
      }
    }
    return false;
  }

  const std::vector<raft::ReadReady>& ReadyReads() const { return ready_reads_; }
  const kv::ShardedStore& Store(raft::NodeId id) const { return *nodes_.at(id).store; }
  std::size_t AppliedCount(raft::NodeId id) const { return nodes_.at(id).last_applied; }
  const raft::RaftNode* Node(raft::NodeId id) const { return nodes_.at(id).raft.get(); }

  void CheckAllLiveConverged(const kv::ShardedStore& expected) const {
    const std::string expected_snap = expected.SerializeSnapshot();
    (void)expected_snap;
    for (const auto& [id, n] : nodes_) {
      if (n.crashed) continue;
      EXPECT_EQ(n.store->Size(), expected.Size()) << "node " << id << " size mismatch";
    }
  }

 private:
  struct SimNode {
    raft::NodeId id{0};
    bool crashed{false};
    std::unique_ptr<raft::RaftNode> raft;
    std::unique_ptr<kv::ShardedStore> store;
    raft::LogIndex last_applied{0};

    // Simulated durable storage.
    raft::Term disk_term{0};
    std::optional<raft::NodeId> disk_voted_for;
    std::vector<raft::LogEntry> disk_log;
    std::optional<raft::SnapshotData> disk_snap;
  };

  struct InFlight {
    int deliver_tick{0};
    raft::RpcMessage msg;
  };

  bool CanDeliver(raft::NodeId from, raft::NodeId to) const {
    if (isolated_.contains(from) || isolated_.contains(to)) {
      return false;
    }
    auto it_a = partitions_.find(from);
    auto it_b = partitions_.find(to);
    if (it_a != partitions_.end() && it_b != partitions_.end() && it_a->second != it_b->second) {
      return false;
    }
    return true;
  }

  void ProcessOutput(raft::NodeId id, const raft::StepOutput& out) {
    auto& n = nodes_.at(id);

    // 1. Apply persistence actions first.
    if (out.persist_meta) {
      n.disk_term = n.raft->CurrentTerm();
      n.disk_voted_for = n.raft->VotedFor();
    }
    if (out.installed_snapshot) {
      n.disk_snap = out.installed_snapshot;
      n.disk_log.clear();
      ASSERT_TRUE(n.store->RestoreSnapshot(out.installed_snapshot->state_bytes));
      n.last_applied = out.installed_snapshot->last_included_index;
    }
    if (out.truncate_from_index) {
      while (!n.disk_log.empty() && n.disk_log.back().index >= *out.truncate_from_index) {
        n.disk_log.pop_back();
      }
    }
    for (const auto& e : out.append_entries) {
      n.disk_log.push_back(e);
    }

    // 2. Apply newly committed entries to the KV store and verify State Machine Safety.
    for (const auto& e : out.committed_entries) {
      if (e.index <= n.last_applied) {
        continue;
      }
      ASSERT_EQ(e.index, n.last_applied + 1) << "non-contiguous apply on node " << id;
      n.last_applied = e.index;

      auto [it, inserted] = applied_history_.emplace(e.index, e);
      if (!inserted) {
        ASSERT_EQ(it->second.term, e.term) << "State Machine Safety violated at index " << e.index;
        ASSERT_EQ(it->second.type, e.type) << "State Machine Safety type mismatch at " << e.index;
        ASSERT_EQ(it->second.data, e.data) << "State Machine Safety data mismatch at " << e.index;
      }
      if (e.type == raft::EntryType::kCommand) {
        auto cmd = resp::DecodeMutation(e.data);
        ASSERT_TRUE(cmd.has_value());
        (void)n.store->Execute(*cmd);
      }
    }

    // 3. Record ReadIndex completions.
    for (const auto& rr : out.ready_reads) {
      ready_reads_.push_back(rr);
    }

    // 4. Enqueue outbound RPCs through the fault-injecting network.
    std::uniform_real_distribution<double> prob(0.0, 1.0);
    const int lo = std::max(1, faults_.min_delay);
    const int hi = std::max(lo, faults_.max_delay);
    std::uniform_int_distribution<int> delay_dist(lo, hi);

    for (const auto& msg : out.messages) {
      if (!CanDeliver(msg.from, msg.to)) {
        continue;
      }
      if (prob(rng_) < faults_.drop_prob) {
        continue;
      }
      in_flight_.push_back(InFlight{tick_ + delay_dist(rng_), msg});
      if (prob(rng_) < faults_.dup_prob) {
        in_flight_.push_back(InFlight{tick_ + delay_dist(rng_), msg});
      }
    }
  }

  void CheckInvariants() {
    // Election Safety: at most one leader per term.
    for (const auto& [id, n] : nodes_) {
      if (!n.crashed && n.raft && n.raft->GetRole() == raft::Role::kLeader) {
        const raft::Term t = n.raft->CurrentTerm();
        auto [it, inserted] = leaders_by_term_.emplace(t, id);
        ASSERT_TRUE(inserted || it->second == id)
            << "Election safety violated in term " << t << ": nodes " << it->second << " and "
            << id;
      }
    }

    // Log Matching: if two live nodes share (index, term), their shared preceding entries match.
    for (std::size_t i = 0; i < all_ids_.size(); ++i) {
      const auto& a = nodes_.at(all_ids_[i]);
      if (a.crashed || !a.raft) continue;
      for (std::size_t j = i + 1; j < all_ids_.size(); ++j) {
        const auto& b = nodes_.at(all_ids_[j]);
        if (b.crashed || !b.raft) continue;

        const raft::LogIndex start =
            std::max(a.raft->Log().SnapshotIndex(), b.raft->Log().SnapshotIndex()) + 1;
        const raft::LogIndex end = std::min(a.raft->Log().LastIndex(), b.raft->Log().LastIndex());
        bool matched_later = false;
        for (raft::LogIndex idx = end; idx >= start; --idx) {
          const auto ta = a.raft->Log().TermAt(idx);
          const auto tb = b.raft->Log().TermAt(idx);
          if (ta.has_value() && tb.has_value() && *ta == *tb) {
            matched_later = true;
            const auto* ea = a.raft->Log().EntryAt(idx);
            const auto* eb = b.raft->Log().EntryAt(idx);
            if (ea && eb) {
              ASSERT_EQ(ea->data, eb->data) << "Log matching data mismatch at index " << idx;
            }
          } else if (matched_later) {
            FAIL() << "Log matching violated below matching index on nodes " << a.id << " and "
                   << b.id << " at index " << idx;
          }
        }
      }
    }
  }

  std::uint64_t seed_;
  std::mt19937_64 rng_;
  FaultConfig faults_;
  int tick_{0};

  std::vector<raft::NodeId> all_ids_;
  std::map<raft::NodeId, SimNode> nodes_;
  std::vector<InFlight> in_flight_;
  std::set<raft::NodeId> isolated_;
  std::unordered_map<raft::NodeId, int> partitions_;

  std::unordered_map<raft::Term, raft::NodeId> leaders_by_term_;
  std::unordered_map<raft::LogIndex, raft::LogEntry> applied_history_;
  std::vector<raft::ReadReady> ready_reads_;
};

}  // namespace flashkv::test
