#include "kv/sharded_store.hpp"
#include "raft/raft_node.hpp"
#include "storage/wal_storage.hpp"

#include <gtest/gtest.h>

#include <filesystem>
#include <fstream>
#include <string>
#include <vector>

namespace {

class TempDir {
 public:
  explicit TempDir(const std::string& name)
      : path_(std::filesystem::temp_directory_path() / ("flashkv_test_" + name)) {
    std::error_code ec;
    std::filesystem::remove_all(path_, ec);
    std::filesystem::create_directories(path_, ec);
  }
  ~TempDir() {
    std::error_code ec;
    std::filesystem::remove_all(path_, ec);
  }
  const std::filesystem::path& Path() const { return path_; }

 private:
  std::filesystem::path path_;
};

TEST(WalStorageTest, SavesAndReloadsMetaEntriesAndTruncations) {
  TempDir dir("meta_wal");
  std::string err;

  {
    flashkv::storage::WalStorage wal(dir.Path(), flashkv::FsyncMode::kAlways);
    flashkv::raft::PersistentState init;
    ASSERT_TRUE(wal.OpenAndLoad(init, err)) << err;
    EXPECT_EQ(init.current_term, 0u);
    EXPECT_FALSE(init.voted_for.has_value());

    ASSERT_TRUE(wal.SaveMeta(5, 2, err)) << err;
    const std::vector<flashkv::raft::LogEntry> batch{
        {4, 1, flashkv::raft::EntryType::kCommand, "a"},
        {4, 2, flashkv::raft::EntryType::kCommand, "b"},
        {5, 3, flashkv::raft::EntryType::kCommand, "c"},
    };
    ASSERT_TRUE(wal.AppendEntries(batch, err)) << err;
    ASSERT_TRUE(wal.AppendTruncate(3, err)) << err;
    const std::vector<flashkv::raft::LogEntry> replacement{
        {5, 3, flashkv::raft::EntryType::kCommand, "c2"},
        {5, 4, flashkv::raft::EntryType::kNoOp, ""},
    };
    ASSERT_TRUE(wal.AppendEntries(replacement, err)) << err;
  }

  flashkv::storage::WalStorage wal2(dir.Path(), flashkv::FsyncMode::kAlways);
  flashkv::raft::PersistentState loaded;
  ASSERT_TRUE(wal2.OpenAndLoad(loaded, err)) << err;
  EXPECT_EQ(loaded.current_term, 5u);
  EXPECT_EQ(loaded.voted_for, std::optional<flashkv::raft::NodeId>(2));
  ASSERT_EQ(loaded.log.LastIndex(), 4u);
  EXPECT_EQ(loaded.log.EntryAt(2)->data, "b");
  EXPECT_EQ(loaded.log.EntryAt(3)->data, "c2");
  EXPECT_EQ(loaded.log.EntryAt(4)->type, flashkv::raft::EntryType::kNoOp);
}

TEST(WalStorageTest, RepairsTornTailOnCrashAndDetectsMidCorruption) {
  TempDir dir("torn_tail");
  std::string err;

  {
    flashkv::storage::WalStorage wal(dir.Path(), flashkv::FsyncMode::kNone);
    flashkv::raft::PersistentState init;
    ASSERT_TRUE(wal.OpenAndLoad(init, err)) << err;
    const std::vector<flashkv::raft::LogEntry> batch{
        {1, 1, flashkv::raft::EntryType::kCommand, "first"},
        {1, 2, flashkv::raft::EntryType::kCommand, "second"},
    };
    ASSERT_TRUE(wal.AppendEntries(batch, err)) << err;
  }

  // Append incomplete garbage bytes simulating crash mid-write.
  const auto wal_path = dir.Path() / "wal.log";
  {
    std::ofstream f(wal_path, std::ios::binary | std::ios::app);
    const char partial[5] = {0x20, 0x00, 0x00, 0x00, 0x7f};
    f.write(partial, sizeof(partial));
  }

  {
    flashkv::storage::WalStorage wal(dir.Path(), flashkv::FsyncMode::kNone);
    flashkv::raft::PersistentState loaded;
    ASSERT_TRUE(wal.OpenAndLoad(loaded, err)) << err;
    ASSERT_EQ(loaded.log.LastIndex(), 2u);
    EXPECT_EQ(loaded.log.EntryAt(1)->data, "first");
    EXPECT_EQ(loaded.log.EntryAt(2)->data, "second");
  }

  // Corrupt byte in the middle of the first record -> must error, not silently truncate.
  {
    std::fstream f(wal_path, std::ios::binary | std::ios::in | std::ios::out);
    f.seekp(12);
    char bad = static_cast<char>(0xFF);
    f.write(&bad, 1);
  }
  flashkv::storage::WalStorage bad_wal(dir.Path(), flashkv::FsyncMode::kNone);
  flashkv::raft::PersistentState loaded;
  EXPECT_FALSE(bad_wal.OpenAndLoad(loaded, err));
}

TEST(WalStorageTest, SnapshotCompactionAndRaftNodeRecovery) {
  TempDir dir("snapshot_recover");
  std::string err;

  flashkv::kv::ShardedStore store(4);
  store.Set("alpha", "1");
  store.Set("beta", "2");

  {
    flashkv::storage::WalStorage wal(dir.Path(), flashkv::FsyncMode::kNone);
    flashkv::raft::PersistentState init;
    ASSERT_TRUE(wal.OpenAndLoad(init, err)) << err;

    flashkv::raft::RaftConfig cfg{1, 0, {1, 2, 3}, 5, 5, 2, 64, 11, false, 1};
    flashkv::raft::RaftNode node(cfg, std::move(init));
    for (int t = 0; t < 5; ++t) {
      auto out = node.Tick();
      ASSERT_TRUE(wal.ApplyStepPersistence(node, out, err)) << err;
    }
    auto vote_out = node.Step({2, 1, flashkv::raft::RequestVoteResp{1, true}});
    ASSERT_TRUE(wal.ApplyStepPersistence(node, vote_out, err)) << err;
    ASSERT_EQ(node.GetRole(), flashkv::raft::Role::kLeader);

    auto [p1, o1] = node.Propose("cmd-2");
    ASSERT_TRUE(p1.accepted);
    ASSERT_TRUE(wal.ApplyStepPersistence(node, o1, err)) << err;

    auto [p2, o2] = node.Propose("cmd-3");
    ASSERT_TRUE(p2.accepted);
    ASSERT_TRUE(wal.ApplyStepPersistence(node, o2, err)) << err;

    // Peer 2 commits up to index 2, leaving index 3 in the tail after compaction.
    auto commit_out = node.Step({2, 1, flashkv::raft::AppendEntriesResp{1, true, 2, 0, 0, 0}});
    ASSERT_TRUE(wal.ApplyStepPersistence(node, commit_out, err)) << err;
    ASSERT_EQ(node.CommitIndex(), 2u);

    const std::string snap_bytes = store.SerializeSnapshot();
    node.CompactLog(2, snap_bytes);
    const auto tail = node.Log().SliceFrom(3, 10);
    ASSERT_TRUE(wal.SaveSnapshotAndCompact({2, 1, snap_bytes, {}}, tail, err)) << err;
  }

  // Restart into a fresh RaftNode + ShardedStore and verify all persisted state.
  flashkv::storage::WalStorage wal2(dir.Path(), flashkv::FsyncMode::kNone);
  flashkv::raft::PersistentState recovered;
  ASSERT_TRUE(wal2.OpenAndLoad(recovered, err)) << err;
  ASSERT_TRUE(recovered.snapshot.has_value());
  EXPECT_EQ(recovered.snapshot->last_included_index, 2u);
  EXPECT_EQ(recovered.current_term, 1u);
  EXPECT_EQ(recovered.voted_for, std::optional<flashkv::raft::NodeId>(1));

  flashkv::kv::ShardedStore restored_store(4);
  ASSERT_TRUE(restored_store.RestoreSnapshot(recovered.snapshot->state_bytes));
  EXPECT_EQ(restored_store.Get("alpha"), std::optional<std::string>("1"));
  EXPECT_EQ(restored_store.Get("beta"), std::optional<std::string>("2"));

  flashkv::raft::RaftNode recovered_node({1, 0, {1, 2, 3}}, std::move(recovered));
  EXPECT_EQ(recovered_node.Log().SnapshotIndex(), 2u);
  EXPECT_EQ(recovered_node.Log().LastIndex(), 3u);
  ASSERT_NE(recovered_node.Log().EntryAt(3), nullptr);
  EXPECT_EQ(recovered_node.Log().EntryAt(3)->data, "cmd-3");
}

}  // namespace
