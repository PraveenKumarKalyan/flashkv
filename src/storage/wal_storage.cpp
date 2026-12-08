#include "storage/wal_storage.hpp"
#include "common/codec.hpp"
#include "common/crc32.hpp"

#include <fcntl.h>
#include <sys/stat.h>
#include <unistd.h>

#include <cerrno>
#include <cstring>

namespace flashkv::storage {
namespace {

constexpr std::uint32_t kMetaMagic = 0x464B4D54;      // "FKMT"
constexpr std::uint32_t kSnapshotMagic = 0x464B534E;  // "FKSN"

enum class WalRecordType : std::uint8_t {
  kEntry = 1,
  kTruncate = 2,
};

bool ReadWholeFile(const std::filesystem::path& path, std::string& out, std::string& error) {
  const int fd = ::open(path.c_str(), O_RDONLY);
  if (fd < 0) {
    error = "failed to open " + path.string() + ": " + std::strerror(errno);
    return false;
  }
  out.clear();
  char buf[16384];
  while (true) {
    const ssize_t n = ::read(fd, buf, sizeof(buf));
    if (n > 0) {
      out.append(buf, static_cast<std::size_t>(n));
    } else if (n == 0) {
      break;
    } else if (errno == EINTR) {
      continue;
    } else {
      error = "failed to read " + path.string() + ": " + std::strerror(errno);
      ::close(fd);
      return false;
    }
  }
  ::close(fd);
  return true;
}

std::string EncodeWalRecord(WalRecordType type, std::string_view payload) {
  const std::uint32_t body_len = 1U + static_cast<std::uint32_t>(payload.size());
  std::string body;
  body.reserve(body_len);
  body.push_back(static_cast<char>(type));
  body.append(payload);

  const std::uint32_t crc = crc32::Compute(body);
  std::string framed;
  framed.reserve(8 + body.size());
  codec::AppendUint32(framed, body_len);
  codec::AppendUint32(framed, crc);
  framed.append(body);
  return framed;
}

std::string EncodeEntryPayload(const raft::LogEntry& entry) {
  std::string payload;
  payload.reserve(21 + entry.data.size());
  codec::AppendUint64(payload, entry.term);
  codec::AppendUint64(payload, entry.index);
  payload.push_back(static_cast<char>(entry.type));
  codec::AppendBytes(payload, entry.data);
  return payload;
}

std::string EncodeTruncatePayload(raft::LogIndex from_index) {
  std::string payload;
  codec::AppendUint64(payload, from_index);
  return payload;
}

}  // namespace

WalStorage::WalStorage(std::filesystem::path data_dir, FsyncMode fsync_mode)
    : data_dir_(std::move(data_dir)), fsync_mode_(fsync_mode) {}

WalStorage::~WalStorage() {
  CloseWal();
}

void WalStorage::CloseWal() {
  if (wal_fd_ >= 0) {
    ::close(wal_fd_);
    wal_fd_ = -1;
  }
}

bool WalStorage::WriteAllFd(int fd, std::string_view data, std::string& error) {
  std::size_t off = 0;
  while (off < data.size()) {
    const ssize_t n = ::write(fd, data.data() + off, data.size() - off);
    if (n > 0) {
      off += static_cast<std::size_t>(n);
    } else if (n < 0 && errno == EINTR) {
      continue;
    } else {
      error = std::string("write failed: ") + std::strerror(errno);
      return false;
    }
  }
  return true;
}

bool WalStorage::SyncFd(int fd, std::string& error) {
  if (fsync_mode_ == FsyncMode::kNone) {
    return true;
  }
  if (::fsync(fd) != 0) {
    error = std::string("fsync failed: ") + std::strerror(errno);
    return false;
  }
  return true;
}

bool WalStorage::SyncDir(std::string& error) {
  if (fsync_mode_ == FsyncMode::kNone) {
    return true;
  }
  const int dir_fd = ::open(data_dir_.c_str(), O_RDONLY);
  if (dir_fd < 0) {
    error = "failed to open data_dir for fsync: " + std::string(std::strerror(errno));
    return false;
  }
  const int rc = ::fsync(dir_fd);
  const int saved = errno;
  ::close(dir_fd);
  if (rc != 0) {
    error = "dir fsync failed: " + std::string(std::strerror(saved));
    return false;
  }
  return true;
}

bool WalStorage::AtomicWriteFile(const std::filesystem::path& target,
                                 std::string_view content,
                                 std::string& error) {
  const std::filesystem::path tmp = target.string() + ".tmp";
  const int fd = ::open(tmp.c_str(), O_WRONLY | O_CREAT | O_TRUNC, 0644);
  if (fd < 0) {
    error = "failed to open temp file " + tmp.string() + ": " + std::strerror(errno);
    return false;
  }
  if (!WriteAllFd(fd, content, error) || !SyncFd(fd, error)) {
    ::close(fd);
    return false;
  }
  ::close(fd);

  std::error_code ec;
  std::filesystem::rename(tmp, target, ec);
  if (ec) {
    error = "rename failed for " + target.string() + ": " + ec.message();
    return false;
  }
  return SyncDir(error);
}

bool WalStorage::OpenAndLoad(raft::PersistentState& out, std::string& error) {
  CloseWal();
  std::error_code ec;
  std::filesystem::create_directories(data_dir_, ec);
  if (ec) {
    error = "failed to create data_dir " + data_dir_.string() + ": " + ec.message();
    return false;
  }

  out = raft::PersistentState{};
  if (!LoadMeta(out.current_term, out.voted_for, error)) {
    return false;
  }
  if (!LoadSnapshot(out.snapshot, error)) {
    return false;
  }

  const raft::LogIndex snap_idx = out.snapshot ? out.snapshot->last_included_index : 0;
  const raft::Term snap_term = out.snapshot ? out.snapshot->last_included_term : 0;
  std::vector<raft::LogEntry> entries;
  if (!LoadWal(snap_idx, entries, error)) {
    return false;
  }
  out.log = raft::RaftLog(snap_idx, snap_term, std::move(entries));
  return OpenWalForAppend(error);
}

bool WalStorage::LoadMeta(raft::Term& term,
                          std::optional<raft::NodeId>& voted_for,
                          std::string& error) {
  const auto meta_path = data_dir_ / "meta.dat";
  if (!std::filesystem::exists(meta_path)) {
    term = 0;
    voted_for.reset();
    return true;
  }
  std::string raw;
  if (!ReadWholeFile(meta_path, raw, error)) {
    return false;
  }
  std::string_view sv(raw);
  std::uint32_t magic = 0;
  std::uint32_t stored_crc = 0;
  if (!codec::ReadUint32(sv, magic) || magic != kMetaMagic ||
      !codec::ReadUint32(sv, stored_crc)) {
    error = "corrupted meta.dat header";
    return false;
  }
  if (crc32::Compute(sv) != stored_crc) {
    error = "meta.dat CRC mismatch";
    return false;
  }
  std::uint64_t t = 0;
  if (!codec::ReadUint64(sv, t) || sv.empty()) {
    error = "truncated meta.dat payload";
    return false;
  }
  const bool has_vote = (sv[0] != 0);
  sv.remove_prefix(1);
  std::uint32_t vote = 0;
  if (!codec::ReadUint32(sv, vote) || !sv.empty()) {
    error = "truncated meta.dat vote field";
    return false;
  }
  term = t;
  voted_for = has_vote ? std::optional<raft::NodeId>(vote) : std::nullopt;
  return true;
}

bool WalStorage::SaveMeta(raft::Term current_term,
                          std::optional<raft::NodeId> voted_for,
                          std::string& error) {
  std::string body;
  codec::AppendUint64(body, current_term);
  body.push_back(voted_for.has_value() ? 1 : 0);
  codec::AppendUint32(body, voted_for.value_or(0));

  std::string content;
  codec::AppendUint32(content, kMetaMagic);
  codec::AppendUint32(content, crc32::Compute(body));
  content.append(body);
  return AtomicWriteFile(data_dir_ / "meta.dat", content, error);
}

bool WalStorage::LoadSnapshot(std::optional<raft::SnapshotData>& snapshot, std::string& error) {
  const auto snap_path = data_dir_ / "snapshot.dat";
  if (!std::filesystem::exists(snap_path)) {
    snapshot.reset();
    return true;
  }
  std::string raw;
  if (!ReadWholeFile(snap_path, raw, error)) {
    return false;
  }
  std::string_view sv(raw);
  std::uint32_t magic = 0;
  std::uint32_t stored_crc = 0;
  if (!codec::ReadUint32(sv, magic) || magic != kSnapshotMagic ||
      !codec::ReadUint32(sv, stored_crc)) {
    error = "corrupted snapshot.dat header";
    return false;
  }
  if (crc32::Compute(sv) != stored_crc) {
    error = "snapshot.dat CRC mismatch";
    return false;
  }
  raft::SnapshotData snap;
  if (!codec::ReadUint64(sv, snap.last_included_index) ||
      !codec::ReadUint64(sv, snap.last_included_term) ||
      !codec::ReadBytes(sv, snap.state_bytes)) {
    error = "truncated snapshot.dat payload";
    return false;
  }
  if (!sv.empty()) {
    std::uint32_t vc = 0;
    if (!codec::ReadUint32(sv, vc)) {
      error = "truncated snapshot.dat voter count";
      return false;
    }
    snap.topology.voters.resize(vc);
    for (std::uint32_t i = 0; i < vc; ++i) {
      if (!codec::ReadUint32(sv, snap.topology.voters[i])) {
        error = "truncated snapshot.dat voters";
        return false;
      }
    }
    std::uint32_t lc = 0;
    if (!codec::ReadUint32(sv, lc)) {
      error = "truncated snapshot.dat learner count";
      return false;
    }
    snap.topology.learners.resize(lc);
    for (std::uint32_t i = 0; i < lc; ++i) {
      if (!codec::ReadUint32(sv, snap.topology.learners[i])) {
        error = "truncated snapshot.dat learners";
        return false;
      }
    }
    if (!sv.empty()) {
      error = "trailing bytes in snapshot.dat";
      return false;
    }
  }
  snapshot = std::move(snap);
  return true;
}

bool WalStorage::LoadWal(raft::LogIndex snapshot_index,
                         std::vector<raft::LogEntry>& entries,
                         std::string& error) {
  entries.clear();
  const auto wal_path = data_dir_ / "wal.log";
  if (!std::filesystem::exists(wal_path)) {
    return true;
  }

  std::string raw;
  if (!ReadWholeFile(wal_path, raw, error)) {
    return false;
  }

  std::size_t valid_end = 0;
  std::size_t pos = 0;
  bool hit_bad_tail = false;

  while (pos < raw.size()) {
    if (raw.size() - pos < 8) {
      hit_bad_tail = true;
      break;
    }
    std::string_view hdr(raw.data() + pos, 8);
    std::uint32_t body_len = 0;
    std::uint32_t stored_crc = 0;
    codec::ReadUint32(hdr, body_len);
    codec::ReadUint32(hdr, stored_crc);

    if (body_len == 0 || raw.size() - pos - 8 < body_len) {
      hit_bad_tail = true;
      break;
    }

    std::string_view body(raw.data() + pos + 8, body_len);
    if (crc32::Compute(body) != stored_crc) {
      // If corruption is on the final tail record, treat as torn crash write; otherwise error.
      if (pos + 8 + body_len == raw.size()) {
        hit_bad_tail = true;
        break;
      }
      error = "WAL CRC mismatch in middle of wal.log at offset " + std::to_string(pos);
      return false;
    }

    const auto rec_type = static_cast<WalRecordType>(static_cast<unsigned char>(body[0]));
    body.remove_prefix(1);
    if (rec_type == WalRecordType::kEntry) {
      raft::LogEntry e;
      if (!codec::ReadUint64(body, e.term) || !codec::ReadUint64(body, e.index) || body.empty()) {
        error = "malformed WAL entry record";
        return false;
      }
      e.type = static_cast<raft::EntryType>(static_cast<unsigned char>(body[0]));
      body.remove_prefix(1);
      if (!codec::ReadBytes(body, e.data) || !body.empty()) {
        error = "malformed WAL entry payload";
        return false;
      }
      if (e.index > snapshot_index) {
        if (!entries.empty() && e.index <= entries.back().index) {
          while (!entries.empty() && entries.back().index >= e.index) {
            entries.pop_back();
          }
        }
        entries.push_back(std::move(e));
      }
    } else if (rec_type == WalRecordType::kTruncate) {
      raft::LogIndex from_index = 0;
      if (!codec::ReadUint64(body, from_index) || !body.empty()) {
        error = "malformed WAL truncate record";
        return false;
      }
      while (!entries.empty() && entries.back().index >= from_index) {
        entries.pop_back();
      }
    } else {
      error = "unknown WAL record type";
      return false;
    }

    pos += 8 + body_len;
    valid_end = pos;
  }

  if (hit_bad_tail) {
    std::error_code ec;
    std::filesystem::resize_file(wal_path, valid_end, ec);
    if (ec) {
      error = "failed to truncate torn WAL tail: " + ec.message();
      return false;
    }
  }
  return true;
}

bool WalStorage::OpenWalForAppend(std::string& error) {
  CloseWal();
  const auto wal_path = data_dir_ / "wal.log";
  wal_fd_ = ::open(wal_path.c_str(), O_WRONLY | O_CREAT | O_APPEND, 0644);
  if (wal_fd_ < 0) {
    error = "failed to open wal.log for append: " + std::string(std::strerror(errno));
    return false;
  }
  return true;
}

bool WalStorage::AppendTruncate(raft::LogIndex from_index, std::string& error) {
  if (wal_fd_ < 0 && !OpenWalForAppend(error)) {
    return false;
  }
  const std::string rec = EncodeWalRecord(WalRecordType::kTruncate, EncodeTruncatePayload(from_index));
  return WriteAllFd(wal_fd_, rec, error) && SyncFd(wal_fd_, error);
}

bool WalStorage::AppendEntries(std::span<const raft::LogEntry> entries, std::string& error) {
  if (entries.empty()) {
    return true;
  }
  if (wal_fd_ < 0 && !OpenWalForAppend(error)) {
    return false;
  }
  std::string batch;
  for (const auto& entry : entries) {
    batch.append(EncodeWalRecord(WalRecordType::kEntry, EncodeEntryPayload(entry)));
  }
  return WriteAllFd(wal_fd_, batch, error) && SyncFd(wal_fd_, error);
}

bool WalStorage::SaveSnapshotAndCompact(const raft::SnapshotData& snapshot,
                                        std::span<const raft::LogEntry> remaining_tail,
                                        std::string& error) {
  std::string body;
  codec::AppendUint64(body, snapshot.last_included_index);
  codec::AppendUint64(body, snapshot.last_included_term);
  codec::AppendBytes(body, snapshot.state_bytes);
  codec::AppendUint32(body, static_cast<std::uint32_t>(snapshot.topology.voters.size()));
  for (raft::NodeId id : snapshot.topology.voters) {
    codec::AppendUint32(body, id);
  }
  codec::AppendUint32(body, static_cast<std::uint32_t>(snapshot.topology.learners.size()));
  for (raft::NodeId id : snapshot.topology.learners) {
    codec::AppendUint32(body, id);
  }

  std::string snap_content;
  codec::AppendUint32(snap_content, kSnapshotMagic);
  codec::AppendUint32(snap_content, crc32::Compute(body));
  snap_content.append(body);

  if (!AtomicWriteFile(data_dir_ / "snapshot.dat", snap_content, error)) {
    return false;
  }

  std::string wal_content;
  for (const auto& entry : remaining_tail) {
    if (entry.index > snapshot.last_included_index) {
      wal_content.append(EncodeWalRecord(WalRecordType::kEntry, EncodeEntryPayload(entry)));
    }
  }
  CloseWal();
  if (!AtomicWriteFile(data_dir_ / "wal.log", wal_content, error)) {
    return false;
  }
  return OpenWalForAppend(error);
}

bool WalStorage::ApplyStepPersistence(const raft::RaftNode& node,
                                      const raft::StepOutput& out,
                                      std::string& error) {
  if (out.persist_meta) {
    if (!SaveMeta(node.CurrentTerm(), node.VotedFor(), error)) {
      return false;
    }
  }
  if (out.installed_snapshot) {
    const auto tail = node.Log().SliceFrom(out.installed_snapshot->last_included_index + 1,
                                           node.Log().LastIndex());
    if (!SaveSnapshotAndCompact(*out.installed_snapshot, tail, error)) {
      return false;
    }
  }
  if (out.truncate_from_index) {
    if (!AppendTruncate(*out.truncate_from_index, error)) {
      return false;
    }
  }
  if (!out.append_entries.empty()) {
    if (!AppendEntries(out.append_entries, error)) {
      return false;
    }
  }
  return true;
}

}  // namespace flashkv::storage
