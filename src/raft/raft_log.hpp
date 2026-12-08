#pragma once

#include "raft/types.hpp"

#include <cstddef>
#include <optional>
#include <vector>

namespace flashkv::raft {

// Manages the in-memory Raft log anchored at (snapshot_index, snapshot_term).
class RaftLog {
 public:
  RaftLog() = default;
  RaftLog(LogIndex snapshot_index, Term snapshot_term, std::vector<LogEntry> entries);

  LogIndex SnapshotIndex() const noexcept { return snapshot_index_; }
  Term SnapshotTerm() const noexcept { return snapshot_term_; }

  LogIndex LastIndex() const noexcept { return snapshot_index_ + entries_.size(); }
  Term LastTerm() const noexcept;

  std::optional<Term> TermAt(LogIndex index) const noexcept;
  const LogEntry* EntryAt(LogIndex index) const noexcept;

  // Returns up to `max_count` entries starting at `start_index` (must be > snapshot_index_).
  std::vector<LogEntry> SliceFrom(LogIndex start_index, std::size_t max_count) const;

  // Finds the first index in the current log whose term matches `term` (used for fast rollback).
  LogIndex FirstIndexWithTerm(Term term) const noexcept;

  void Append(LogEntry entry);
  void TruncateSuffixFrom(LogIndex index);

  // Discards entries <= `snapshot_index` while preserving any tail beyond it.
  void CompactTo(LogIndex snapshot_index, Term snapshot_term);

  // Replaces log state entirely with a snapshot (used by InstallSnapshot).
  void ResetToSnapshot(LogIndex snapshot_index, Term snapshot_term);

 private:
  LogIndex snapshot_index_{0};
  Term snapshot_term_{0};
  std::vector<LogEntry> entries_;
};

}  // namespace flashkv::raft
