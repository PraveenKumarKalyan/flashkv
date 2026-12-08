#pragma once

#include "common/config.hpp"
#include "raft/raft_node.hpp"
#include "raft/types.hpp"

#include <filesystem>
#include <optional>
#include <span>
#include <string>
#include <vector>

namespace flashkv::storage {

// Durable storage for Raft metadata (term, votedFor), WAL log entries/truncations,
// and atomic snapshots inside `data_dir`.
class WalStorage {
 public:
  WalStorage(std::filesystem::path data_dir, FsyncMode fsync_mode = FsyncMode::kAlways);
  ~WalStorage();

  WalStorage(const WalStorage&) = delete;
  WalStorage& operator=(const WalStorage&) = delete;

  // Opens (or initializes) storage files in `data_dir` and loads persistent Raft state.
  // Repairs incomplete/torn tail records at the end of wal.log if present.
  bool OpenAndLoad(raft::PersistentState& out, std::string& error);

  bool SaveMeta(raft::Term current_term, std::optional<raft::NodeId> voted_for, std::string& error);
  bool AppendTruncate(raft::LogIndex from_index, std::string& error);
  bool AppendEntries(std::span<const raft::LogEntry> entries, std::string& error);

  // Atomically persists `snapshot` and compacts `wal.log` to retain only `remaining_tail`.
  bool SaveSnapshotAndCompact(const raft::SnapshotData& snapshot,
                              std::span<const raft::LogEntry> remaining_tail,
                              std::string& error);

  // Convenience helper applying all persistence actions from a Raft StepOutput.
  bool ApplyStepPersistence(const raft::RaftNode& node,
                            const raft::StepOutput& out,
                            std::string& error);

  const std::filesystem::path& DataDir() const noexcept { return data_dir_; }

 private:
  bool WriteAllFd(int fd, std::string_view data, std::string& error);
  bool SyncFd(int fd, std::string& error);
  bool SyncDir(std::string& error);
  bool AtomicWriteFile(const std::filesystem::path& target,
                       std::string_view content,
                       std::string& error);

  bool LoadMeta(raft::Term& term, std::optional<raft::NodeId>& voted_for, std::string& error);
  bool LoadSnapshot(std::optional<raft::SnapshotData>& snapshot, std::string& error);
  bool LoadWal(raft::LogIndex snapshot_index,
               std::vector<raft::LogEntry>& entries,
               std::string& error);
  bool OpenWalForAppend(std::string& error);
  void CloseWal();

  std::filesystem::path data_dir_;
  FsyncMode fsync_mode_{FsyncMode::kAlways};
  int wal_fd_{-1};
};

}  // namespace flashkv::storage
