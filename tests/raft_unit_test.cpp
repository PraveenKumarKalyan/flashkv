#include "raft/raft_log.hpp"
#include "raft/raft_node.hpp"
#include "raft/rpc_codec.hpp"

#include <gtest/gtest.h>

#include <vector>

namespace {

TEST(RpcCodecTest, RoundTripsAllRpcVariants) {
  const std::vector<flashkv::raft::RpcMessage> samples{
      {1, 2, flashkv::raft::RequestVoteReq{5, 1, 10, 4, true}, 3},
      {2, 1, flashkv::raft::RequestVoteResp{5, true, true}, 3},
      {1, 3,
       flashkv::raft::AppendEntriesReq{
           5,
           1,
           9,
           4,
           {{5, 10, flashkv::raft::EntryType::kCommand, "cmd1"},
            {5, 11, flashkv::raft::EntryType::kNoOp, ""}},
           8,
           42}},
      {3, 1, flashkv::raft::AppendEntriesResp{5, false, 7, 6, 3, 42}},
      {1, 2, flashkv::raft::InstallSnapshotReq{6, 1, 100, 5, "snap-bytes", {{1, 2, 3}, {4}}}, 2},
      {2, 1, flashkv::raft::InstallSnapshotResp{6, true, 100}, 2},
  };

  for (const auto& msg : samples) {
    const std::string encoded = flashkv::raft::EncodeRpc(msg);
    const auto decoded = flashkv::raft::DecodeRpc(encoded);
    ASSERT_TRUE(decoded.has_value());
    EXPECT_EQ(decoded->from, msg.from);
    EXPECT_EQ(decoded->to, msg.to);
    EXPECT_EQ(decoded->group_id, msg.group_id);
    EXPECT_EQ(decoded->payload.index(), msg.payload.index());
    EXPECT_EQ(flashkv::raft::EncodeRpc(*decoded), encoded);
  }
}

TEST(RaftNodeTest, PreVotePreventsTermInflationWhenLeaderIsHealthy) {
  flashkv::raft::RaftConfig cfg1{1, 0, {1, 2, 3}, 10, 10, 2, 64, 1, true, 1};
  flashkv::raft::RaftConfig cfg2{2, 0, {1, 2, 3}, 10, 10, 2, 64, 2, true, 1};
  flashkv::raft::RaftNode n1(cfg1);
  flashkv::raft::RaftNode n2(cfg2);

  // n1 ticks 10 times -> enters PreCandidate without incrementing term!
  flashkv::raft::StepOutput out1;
  for (int i = 0; i < 10; ++i) {
    out1 = n1.Tick();
  }
  EXPECT_EQ(n1.GetRole(), flashkv::raft::Role::kPreCandidate);
  EXPECT_EQ(n1.CurrentTerm(), 0u);
  ASSERT_FALSE(out1.messages.empty());

  // n2 also hasn't heard from any leader yet, so it grants PreVote without incrementing term.
  auto out2 = n2.Step(out1.messages[0]);
  EXPECT_EQ(n2.CurrentTerm(), 0u);
  ASSERT_EQ(out2.messages.size(), 1u);

  // n1 receives PreVote -> starts real election in term 1 and wins via n2's real vote.
  auto out3 = n1.Step(out2.messages[0]);
  EXPECT_EQ(n1.GetRole(), flashkv::raft::Role::kCandidate);
  EXPECT_EQ(n1.CurrentTerm(), 1u);
  auto out4 = n2.Step(out3.messages[0]);
  (void)n1.Step(out4.messages[0]);
  EXPECT_EQ(n1.GetRole(), flashkv::raft::Role::kLeader);

  // If n3 thinks it timed out while n2 has a fresh active leader, n2 rejects n3's PreVote.
  (void)n2.Step({1, 2, flashkv::raft::AppendEntriesReq{1, 1, 0, 0, {}, 0, 0}});
  auto reject = n2.Step({3, 2, flashkv::raft::RequestVoteReq{2, 3, 0, 0, true}});
  const auto& resp = std::get<flashkv::raft::RequestVoteResp>(reject.messages[0].payload);
  EXPECT_TRUE(resp.is_prevote);
  EXPECT_FALSE(resp.vote_granted);
}

TEST(RaftNodeTest, DynamicConfChangeAddRemoveAndLearner) {
  flashkv::raft::RaftConfig cfg{1, 0, {1, 2, 3}, 10, 10, 2, 64, 5, false, 1};
  flashkv::raft::RaftNode leader(cfg);
  for (int i = 0; i < 10; ++i) {
    (void)leader.Tick();
  }
  (void)leader.Step({2, 1, flashkv::raft::RequestVoteResp{1, true, false}});
  ASSERT_EQ(leader.GetRole(), flashkv::raft::Role::kLeader);
  (void)leader.Step({2, 1, flashkv::raft::AppendEntriesResp{1, true, 1, 0, 0, 0}});

  // Add node 4 as a learner -> quorum remains 2 (3 voters).
  auto [r1, o1] = leader.ProposeConfChange(
      {flashkv::raft::ConfChange::Action::kAddLearner, 4, "127.0.0.1:7004"});
  ASSERT_TRUE(r1.accepted);
  EXPECT_EQ(leader.ClusterSize(), 3u);
  EXPECT_EQ(leader.QuorumSize(), 2u);

  // Concurrent ConfChange while uncommitted must be rejected (Raft Sec. 4.1).
  auto [r_dup, o_dup] = leader.ProposeConfChange(
      {flashkv::raft::ConfChange::Action::kAddVoter, 5, "127.0.0.1:7005"});
  EXPECT_FALSE(r_dup.accepted);

  // Commit ConfChange via peer 2, then promote node 4 to voter -> cluster size becomes 4 (quorum 3).
  (void)leader.Step({2, 1, flashkv::raft::AppendEntriesResp{1, true, r1.index, 0, 0, 0}});
  auto [r2, o2] = leader.ProposeConfChange(
      {flashkv::raft::ConfChange::Action::kAddVoter, 4, "127.0.0.1:7004"});
  ASSERT_TRUE(r2.accepted);
  EXPECT_EQ(leader.ClusterSize(), 4u);
  EXPECT_EQ(leader.QuorumSize(), 3u);
}

TEST(RaftLogTest, SliceTruncateAndCompact) {
  flashkv::raft::RaftLog log;
  for (flashkv::raft::LogIndex i = 1; i <= 5; ++i) {
    log.Append({i <= 2 ? 1ULL : 2ULL, i, flashkv::raft::EntryType::kCommand,
                "e" + std::to_string(i)});
  }
  EXPECT_EQ(log.LastIndex(), 5u);
  EXPECT_EQ(log.LastTerm(), 2u);
  EXPECT_EQ(log.FirstIndexWithTerm(2), 3u);

  const auto slice = log.SliceFrom(2, 2);
  ASSERT_EQ(slice.size(), 2u);
  EXPECT_EQ(slice[0].index, 2u);
  EXPECT_EQ(slice[1].index, 3u);

  log.CompactTo(3, 2);
  EXPECT_EQ(log.SnapshotIndex(), 3u);
  EXPECT_EQ(log.SnapshotTerm(), 2u);
  EXPECT_FALSE(log.TermAt(2).has_value());
  EXPECT_EQ(log.TermAt(3), std::optional<flashkv::raft::Term>(2));
  EXPECT_EQ(log.LastIndex(), 5u);

  log.TruncateSuffixFrom(5);
  EXPECT_EQ(log.LastIndex(), 4u);
}

TEST(RaftNodeTest, DoesNotCommitOldTermEntriesWithoutCurrentTermEntry) {
  // Construct node 1 with an existing entry from term 1 at index 1, then restore at term 2.
  flashkv::raft::RaftLog pre_log;
  pre_log.Append({1, 1, flashkv::raft::EntryType::kCommand, "old-cmd"});
  flashkv::raft::PersistentState ps{1, std::nullopt, std::move(pre_log), std::nullopt};

  flashkv::raft::RaftConfig cfg{1, 0, {1, 2, 3}, 10, 10, 2, 64, 123, false, 1};
  flashkv::raft::RaftNode leader(cfg, std::move(ps));

  // Force election in term 2 by ticking 10 times.
  flashkv::raft::StepOutput out;
  for (int t = 0; t < 10; ++t) {
    out = leader.Tick();
  }
  ASSERT_EQ(leader.GetRole(), flashkv::raft::Role::kCandidate);
  ASSERT_EQ(leader.CurrentTerm(), 2u);

  // Receive vote from node 2 -> becomes leader in term 2 and appends NoOp at index 2.
  out = leader.Step({2, 1, flashkv::raft::RequestVoteResp{2, true}});
  ASSERT_EQ(leader.GetRole(), flashkv::raft::Role::kLeader);
  EXPECT_EQ(leader.Log().LastIndex(), 2u);

  // If peer 2 acknowledges ONLY index 1 (term 1), index 1 MUST NOT commit yet (Sec. 5.4.2).
  out = leader.Step({2, 1, flashkv::raft::AppendEntriesResp{2, true, 1, 0, 0, 0}});
  EXPECT_EQ(leader.CommitIndex(), 0u);
  EXPECT_TRUE(out.committed_entries.empty());

  // Once peer 2 acknowledges index 2 (term 2 NoOp), BOTH index 1 and 2 commit together.
  out = leader.Step({2, 1, flashkv::raft::AppendEntriesResp{2, true, 2, 0, 0, 0}});
  EXPECT_EQ(leader.CommitIndex(), 2u);
  ASSERT_EQ(out.committed_entries.size(), 2u);
  EXPECT_EQ(out.committed_entries[0].data, "old-cmd");
}

TEST(RaftNodeTest, ReadIndexConfirmsQuorumAndCancelsOnStepDown) {
  flashkv::raft::RaftConfig cfg{1, 0, {1, 2, 3}, 10, 10, 2, 64, 99, false, 1};
  flashkv::raft::RaftNode node(cfg);
  for (int t = 0; t < 10; ++t) {
    (void)node.Tick();
  }
  (void)node.Step({2, 1, flashkv::raft::RequestVoteResp{1, true}});
  ASSERT_EQ(node.GetRole(), flashkv::raft::Role::kLeader);

  // Commit the initial NoOp (index 1).
  (void)node.Step({2, 1, flashkv::raft::AppendEntriesResp{1, true, 1, 0, 0, 0}});
  EXPECT_EQ(node.CommitIndex(), 1u);

  // Issue ReadIndex #7 -> emits heartbeat with seq.
  auto read_out = node.ReadIndex(7);
  ASSERT_FALSE(read_out.messages.empty());
  const auto& ae = std::get<flashkv::raft::AppendEntriesReq>(read_out.messages[0].payload);
  ASSERT_NE(ae.heartbeat_seq, 0u);

  // Ack from peer 2 confirms quorum -> ReadIndex #7 becomes ready.
  auto ack_out =
      node.Step({2, 1, flashkv::raft::AppendEntriesResp{1, true, 1, 0, 0, ae.heartbeat_seq}});
  ASSERT_EQ(ack_out.ready_reads.size(), 1u);
  EXPECT_EQ(ack_out.ready_reads[0].request_id, 7u);
  EXPECT_TRUE(ack_out.ready_reads[0].ok);

  // Issue ReadIndex #8, then receive higher term -> ReadIndex #8 fails cleanly.
  (void)node.ReadIndex(8);
  auto step_down = node.Step({3, 1, flashkv::raft::RequestVoteReq{5, 3, 1, 1}});
  ASSERT_EQ(step_down.ready_reads.size(), 1u);
  EXPECT_EQ(step_down.ready_reads[0].request_id, 8u);
  EXPECT_FALSE(step_down.ready_reads[0].ok);
}

}  // namespace
