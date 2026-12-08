#include "sim_cluster.hpp"

#include <gtest/gtest.h>

#include <random>
#include <string>
#include <vector>

namespace {

TEST(RaftSimTest, ElectsLeaderAndReplicatesAcrossFiveNodes) {
  flashkv::test::SimCluster sim(5, 42);
  sim.RunTicks(100);
  ASSERT_TRUE(sim.CurrentLeader().has_value());

  flashkv::kv::ShardedStore expected(4);
  std::vector<flashkv::raft::ProposeResult> acked;
  for (int i = 0; i < 40; ++i) {
    const std::string key = "k-" + std::to_string(i % 10);
    const std::string val = "v-" + std::to_string(i);
    const flashkv::resp::Command cmd{flashkv::resp::CommandType::kSet, "SET", {key, val}};
    auto res = sim.ProposeToLeader(cmd);
    ASSERT_TRUE(res.has_value());
    acked.push_back(*res);
    expected.Set(key, val);
    sim.RunTicks(12);
    ASSERT_TRUE(sim.IsCommitted(res->index, res->term));
  }

  sim.RunTicks(50);
  sim.CheckAllLiveConverged(expected);
  for (int i = 0; i < 10; ++i) {
    const std::string key = "k-" + std::to_string(i);
    for (flashkv::raft::NodeId id = 1; id <= 5; ++id) {
      EXPECT_EQ(sim.Store(id).Get(key), expected.Get(key));
    }
  }
}

TEST(RaftSimTest, MinorityPartitionCannotCommitAndMajorityRecovers) {
  flashkv::test::SimCluster sim(5, 777);
  sim.RunTicks(100);
  auto initial_leader = sim.CurrentLeader();
  ASSERT_TRUE(initial_leader.has_value());

  // Put initial leader + 1 follower into minority (2 nodes), 3 nodes into majority.
  std::vector<flashkv::raft::NodeId> minority{*initial_leader};
  std::vector<flashkv::raft::NodeId> majority;
  for (flashkv::raft::NodeId id = 1; id <= 5; ++id) {
    if (id == *initial_leader) continue;
    if (minority.size() < 2) {
      minority.push_back(id);
    } else {
      majority.push_back(id);
    }
  }
  sim.SetPartition(minority, majority);

  // Proposal sent to partitioned minority leader MUST NOT commit.
  const flashkv::resp::Command minority_cmd{
      flashkv::resp::CommandType::kSet, "SET", {"stale", "bad"}};
  auto stale_res = sim.ProposeToLeader(minority_cmd);
  sim.RunTicks(150);
  if (stale_res.has_value()) {
    EXPECT_FALSE(sim.IsCommitted(stale_res->index, stale_res->term));
  }

  // Majority group must elect a new leader and commit writes.
  auto new_leader = sim.CurrentLeader();
  ASSERT_TRUE(new_leader.has_value());
  EXPECT_NE(*new_leader, *initial_leader);

  const flashkv::resp::Command majority_cmd{
      flashkv::resp::CommandType::kSet, "SET", {"fresh", "ok"}};
  auto maj_res = sim.ProposeToLeader(majority_cmd);
  ASSERT_TRUE(maj_res.has_value());
  sim.RunTicks(80);
  EXPECT_TRUE(sim.IsCommitted(maj_res->index, maj_res->term));

  // Heal partition: old minority catches up and overwrites uncommitted entry.
  sim.Heal();
  sim.RunTicks(100);
  for (flashkv::raft::NodeId id = 1; id <= 5; ++id) {
    EXPECT_FALSE(sim.Store(id).Get("stale").has_value());
    EXPECT_EQ(sim.Store(id).Get("fresh"), std::optional<std::string>("ok"));
  }
}

TEST(RaftSimTest, LaggingFollowerCatchesUpViaInstallSnapshot) {
  flashkv::test::SimCluster sim(3, 9001);
  sim.RunTicks(80);
  auto leader = sim.CurrentLeader();
  ASSERT_TRUE(leader.has_value());

  const flashkv::raft::NodeId lagging = (*leader == 3) ? 2 : 3;
  sim.Isolate(lagging);

  flashkv::kv::ShardedStore expected(4);
  for (int i = 0; i < 30; ++i) {
    const std::string k = "snap-" + std::to_string(i);
    const std::string v = "val-" + std::to_string(i);
    const flashkv::resp::Command cmd{flashkv::resp::CommandType::kSet, "SET", {k, v}};
    auto res = sim.ProposeToLeader(cmd);
    ASSERT_TRUE(res.has_value());
    expected.Set(k, v);
    sim.RunTicks(8);
    ASSERT_TRUE(sim.IsCommitted(res->index, res->term));
  }

  // Compact logs on the two online nodes so the leader must send InstallSnapshot.
  for (flashkv::raft::NodeId id = 1; id <= 3; ++id) {
    if (id != lagging) {
      sim.MaybeCompact(id, 5);
    }
  }
  EXPECT_GT(sim.Node(*leader)->Log().SnapshotIndex(), 10u);

  sim.Unisolate(lagging);
  sim.RunTicks(100);

  sim.CheckAllLiveConverged(expected);
  for (int i = 0; i < 30; ++i) {
    const std::string k = "snap-" + std::to_string(i);
    EXPECT_EQ(sim.Store(lagging).Get(k), expected.Get(k));
  }
}

TEST(RaftSimTest, RandomizedFaultInjectionWithCrashesPreservesAllInvariants) {
  for (std::uint64_t seed = 1; seed <= 25; ++seed) {
    flashkv::test::FaultConfig faults{0.15, 0.10, 1, 5};
    flashkv::test::SimCluster sim(5, seed * 1337ULL, faults);
    std::mt19937_64 rng(seed * 99991ULL);

    flashkv::kv::ShardedStore expected(4);
    std::vector<std::pair<flashkv::raft::ProposeResult, flashkv::resp::Command>> pending;

    for (int step = 0; step < 320; ++step) {
      // Periodically inject crashes, restarts, partitions, and snapshots.
      if (step == 80) {
        if (auto leader = sim.CurrentLeader()) {
          sim.Crash(*leader);
        }
      } else if (step == 140) {
        for (flashkv::raft::NodeId id = 1; id <= 5; ++id) {
          sim.Restart(id);
        }
      } else if (step == 180) {
        sim.SetPartition({1, 2}, {3, 4, 5});
      } else if (step == 230) {
        sim.Heal();
      } else if (step == 260) {
        // Turn off drops near the end so cluster converges cleanly for final check.
        sim.SetFaults({0.0, 0.0, 1, 3});
      }

      if (step < 250 && step % 6 == 0) {
        const std::string key = "k-" + std::to_string(rng() % 12);
        flashkv::resp::Command cmd;
        if (rng() % 4 == 0) {
          cmd = {flashkv::resp::CommandType::kDel, "DEL", {key}};
        } else {
          cmd = {flashkv::resp::CommandType::kSet, "SET",
                 {key, "v-" + std::to_string(seed) + "-" + std::to_string(step)}};
        }
        if (auto res = sim.ProposeToLeader(cmd)) {
          pending.emplace_back(*res, cmd);
        }
      }

      if (step % 40 == 0) {
        for (flashkv::raft::NodeId id = 1; id <= 5; ++id) {
          sim.MaybeCompact(id, 8);
        }
      }

      sim.StepTick();

      for (auto it = pending.begin(); it != pending.end();) {
        if (sim.IsCommitted(it->first.index, it->first.term)) {
          (void)expected.Execute(it->second);
          it = pending.erase(it);
        } else {
          ++it;
        }
      }
    }

    sim.RunTicks(150);
    for (auto it = pending.begin(); it != pending.end();) {
      if (sim.IsCommitted(it->first.index, it->first.term)) {
        (void)expected.Execute(it->second);
        it = pending.erase(it);
      } else {
        ++it;
      }
    }

    // Every live node must converge to the exact sequential state of all committed writes.
    ASSERT_TRUE(sim.CurrentLeader().has_value()) << "no leader converged for seed " << seed;
    sim.CheckAllLiveConverged(expected);
    for (int k = 0; k < 12; ++k) {
      const std::string key = "k-" + std::to_string(k);
      for (flashkv::raft::NodeId id = 1; id <= 5; ++id) {
        EXPECT_EQ(sim.Store(id).Get(key), expected.Get(key))
            << "seed=" << seed << " node=" << id << " key=" << key;
      }
    }
  }
}

}  // namespace
