#include "raft/raft_log.hpp"

#include <algorithm>
#include <cassert>

namespace flashkv::raft {

RaftLog::RaftLog(LogIndex snapshot_index, Term snapshot_term, std::vector<LogEntry> entries)
    : snapshot_index_(snapshot_index),
      snapshot_term_(snapshot_term),
      entries_(std::move(entries)) {}

Term RaftLog::LastTerm() const noexcept {
  if (entries_.empty()) {
    return snapshot_term_;
  }
  return entries_.back().term;
}

std::optional<Term> RaftLog::TermAt(LogIndex index) const noexcept {
  if (index < snapshot_index_ || index > LastIndex()) {
    return std::nullopt;
  }
  if (index == snapshot_index_) {
    return snapshot_term_;
  }
  return entries_[index - snapshot_index_ - 1].term;
}

const LogEntry* RaftLog::EntryAt(LogIndex index) const noexcept {
  if (index <= snapshot_index_ || index > LastIndex()) {
    return nullptr;
  }
  return &entries_[index - snapshot_index_ - 1];
}

std::vector<LogEntry> RaftLog::SliceFrom(LogIndex start_index, std::size_t max_count) const {
  if (start_index <= snapshot_index_ || start_index > LastIndex() || max_count == 0) {
    return {};
  }
  const std::size_t offset = static_cast<std::size_t>(start_index - snapshot_index_ - 1);
  const std::size_t count = std::min(max_count, entries_.size() - offset);
  return std::vector<LogEntry>(entries_.begin() + static_cast<std::ptrdiff_t>(offset),
                               entries_.begin() + static_cast<std::ptrdiff_t>(offset + count));
}

LogIndex RaftLog::FirstIndexWithTerm(Term term) const noexcept {
  for (std::size_t i = 0; i < entries_.size(); ++i) {
    if (entries_[i].term == term) {
      return snapshot_index_ + 1 + i;
    }
  }
  return snapshot_index_ + 1;
}

void RaftLog::Append(LogEntry entry) {
  assert(entry.index == LastIndex() + 1);
  entries_.push_back(std::move(entry));
}

void RaftLog::TruncateSuffixFrom(LogIndex index) {
  if (index <= snapshot_index_) {
    entries_.clear();
    return;
  }
  if (index > LastIndex()) {
    return;
  }
  const std::size_t keep = static_cast<std::size_t>(index - snapshot_index_ - 1);
  entries_.resize(keep);
}

void RaftLog::CompactTo(LogIndex snapshot_index, Term snapshot_term) {
  if (snapshot_index <= snapshot_index_) {
    return;
  }
  if (snapshot_index >= LastIndex()) {
    entries_.clear();
  } else {
    const std::size_t drop = static_cast<std::size_t>(snapshot_index - snapshot_index_);
    entries_.erase(entries_.begin(), entries_.begin() + static_cast<std::ptrdiff_t>(drop));
  }
  snapshot_index_ = snapshot_index;
  snapshot_term_ = snapshot_term;
}

void RaftLog::ResetToSnapshot(LogIndex snapshot_index, Term snapshot_term) {
  snapshot_index_ = snapshot_index;
  snapshot_term_ = snapshot_term;
  entries_.clear();
}

}  // namespace flashkv::raft
