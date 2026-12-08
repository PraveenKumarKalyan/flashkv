#include "kv/sharded_store.hpp"
#include "common/codec.hpp"

#include <algorithm>
#include <charconv>
#include <cstdint>
#include <limits>
#include <mutex>

namespace flashkv::kv {
namespace {

constexpr std::uint32_t kSnapshotMagic = 0x464B5653;  // "FKVS"

bool GlobMatch(std::string_view pattern, std::string_view text) {
  std::size_t p = 0;
  std::size_t t = 0;
  std::size_t star_p = std::string_view::npos;
  std::size_t star_t = 0;

  while (t < text.size()) {
    if (p < pattern.size() && (pattern[p] == '?' || pattern[p] == text[t])) {
      ++p;
      ++t;
    } else if (p < pattern.size() && pattern[p] == '*') {
      star_p = p++;
      star_t = t;
    } else if (star_p != std::string_view::npos) {
      p = star_p + 1;
      t = ++star_t;
    } else {
      return false;
    }
  }
  while (p < pattern.size() && pattern[p] == '*') {
    ++p;
  }
  return p == pattern.size();
}

}  // namespace

ShardedStore::ShardedStore(std::size_t num_shards) {
  const std::size_t count = std::max<std::size_t>(1, num_shards);
  shards_.reserve(count);
  for (std::size_t i = 0; i < count; ++i) {
    shards_.push_back(std::make_unique<Shard>());
  }
}

std::size_t ShardedStore::ShardIndex(std::string_view key) const noexcept {
  return TransparentHash{}(key) % shards_.size();
}

std::vector<std::size_t> ShardedStore::SortedUniqueShards(std::span<const std::string> keys) const {
  std::vector<std::size_t> indices;
  indices.reserve(keys.size());
  for (const auto& k : keys) {
    indices.push_back(ShardIndex(k));
  }
  std::sort(indices.begin(), indices.end());
  indices.erase(std::unique(indices.begin(), indices.end()), indices.end());
  return indices;
}

std::optional<std::string> ShardedStore::Get(std::string_view key) const {
  const auto& shard = *shards_[ShardIndex(key)];
  std::shared_lock lock(shard.mu);
  const auto it = shard.map.find(key);
  if (it == shard.map.end()) {
    return std::nullopt;
  }
  return it->second;
}

void ShardedStore::Set(std::string key, std::string value) {
  auto& shard = *shards_[ShardIndex(key)];
  std::unique_lock lock(shard.mu);
  shard.map.insert_or_assign(std::move(key), std::move(value));
}

bool ShardedStore::SetNx(std::string key, std::string value) {
  auto& shard = *shards_[ShardIndex(key)];
  std::unique_lock lock(shard.mu);
  return shard.map.emplace(std::move(key), std::move(value)).second;
}

std::size_t ShardedStore::Append(std::string key, std::string_view suffix) {
  auto& shard = *shards_[ShardIndex(key)];
  std::unique_lock lock(shard.mu);
  auto& val = shard.map[std::move(key)];
  val.append(suffix);
  return val.size();
}

std::optional<std::int64_t> ShardedStore::AddInt(std::string key, std::int64_t delta) {
  auto& shard = *shards_[ShardIndex(key)];
  std::unique_lock lock(shard.mu);
  auto it = shard.map.find(key);
  std::int64_t current = 0;
  if (it != shard.map.end()) {
    const std::string_view sv(it->second);
    auto [ptr, ec] = std::from_chars(sv.data(), sv.data() + sv.size(), current);
    if (ec != std::errc{} || ptr != sv.data() + sv.size()) {
      return std::nullopt;
    }
  }
  if ((delta > 0 && current > std::numeric_limits<std::int64_t>::max() - delta) ||
      (delta < 0 && current < std::numeric_limits<std::int64_t>::min() - delta)) {
    return std::nullopt;
  }
  const std::int64_t next = current + delta;
  if (it != shard.map.end()) {
    it->second = std::to_string(next);
  } else {
    shard.map.emplace(std::move(key), std::to_string(next));
  }
  return next;
}

void ShardedStore::MSet(std::span<const std::string> kv_pairs) {
  std::vector<std::string> keys;
  keys.reserve(kv_pairs.size() / 2);
  for (std::size_t i = 0; i + 1 < kv_pairs.size(); i += 2) {
    keys.push_back(kv_pairs[i]);
  }
  const auto indices = SortedUniqueShards(keys);
  std::vector<std::unique_lock<std::shared_mutex>> locks;
  locks.reserve(indices.size());
  for (std::size_t idx : indices) {
    locks.emplace_back(shards_[idx]->mu);
  }
  for (std::size_t i = 0; i + 1 < kv_pairs.size(); i += 2) {
    shards_[ShardIndex(kv_pairs[i])]->map.insert_or_assign(kv_pairs[i], kv_pairs[i + 1]);
  }
}

std::vector<std::optional<std::string>> ShardedStore::MGet(std::span<const std::string> keys) const {
  const auto indices = SortedUniqueShards(keys);
  std::vector<std::shared_lock<std::shared_mutex>> locks;
  locks.reserve(indices.size());
  for (std::size_t idx : indices) {
    locks.emplace_back(shards_[idx]->mu);
  }
  std::vector<std::optional<std::string>> out;
  out.reserve(keys.size());
  for (const auto& k : keys) {
    const auto& m = shards_[ShardIndex(k)]->map;
    const auto it = m.find(k);
    out.push_back(it == m.end() ? std::nullopt : std::optional<std::string>(it->second));
  }
  return out;
}

std::size_t ShardedStore::Del(std::span<const std::string> keys) {
  if (keys.size() == 1) {
    auto& shard = *shards_[ShardIndex(keys[0])];
    std::unique_lock lock(shard.mu);
    return shard.map.erase(keys[0]);
  }
  const auto indices = SortedUniqueShards(keys);
  std::vector<std::unique_lock<std::shared_mutex>> locks;
  locks.reserve(indices.size());
  for (std::size_t idx : indices) {
    locks.emplace_back(shards_[idx]->mu);
  }
  std::size_t deleted = 0;
  for (const auto& key : keys) {
    deleted += shards_[ShardIndex(key)]->map.erase(key);
  }
  return deleted;
}

std::size_t ShardedStore::Exists(std::span<const std::string> keys) const {
  if (keys.size() == 1) {
    const auto& shard = *shards_[ShardIndex(keys[0])];
    std::shared_lock lock(shard.mu);
    return shard.map.contains(keys[0]) ? 1 : 0;
  }
  const auto indices = SortedUniqueShards(keys);
  std::vector<std::shared_lock<std::shared_mutex>> locks;
  locks.reserve(indices.size());
  for (std::size_t idx : indices) {
    locks.emplace_back(shards_[idx]->mu);
  }
  std::size_t count = 0;
  for (const auto& key : keys) {
    if (shards_[ShardIndex(key)]->map.contains(key)) {
      ++count;
    }
  }
  return count;
}

std::vector<std::string> ShardedStore::Keys(std::string_view pattern) const {
  std::vector<std::shared_lock<std::shared_mutex>> locks;
  locks.reserve(shards_.size());
  std::vector<std::string> matches;
  for (const auto& shard : shards_) {
    locks.emplace_back(shard->mu);
    for (const auto& [k, v] : shard->map) {
      (void)v;
      if (GlobMatch(pattern, k)) {
        matches.push_back(k);
      }
    }
  }
  std::sort(matches.begin(), matches.end());
  return matches;
}

std::size_t ShardedStore::Size() const {
  std::vector<std::shared_lock<std::shared_mutex>> locks;
  locks.reserve(shards_.size());
  std::size_t total = 0;
  for (const auto& shard : shards_) {
    locks.emplace_back(shard->mu);
    total += shard->map.size();
  }
  return total;
}

void ShardedStore::Clear() {
  std::vector<std::unique_lock<std::shared_mutex>> locks;
  locks.reserve(shards_.size());
  for (const auto& shard : shards_) {
    locks.emplace_back(shard->mu);
    shard->map.clear();
  }
}

std::string ShardedStore::Execute(const resp::Command& cmd) {
  switch (cmd.type) {
    case resp::CommandType::kGet: {
      const auto val = Get(cmd.args[0]);
      return val ? resp::EncodeBulkString(*val) : resp::EncodeNullBulkString();
    }
    case resp::CommandType::kSet: {
      Set(cmd.args[0], cmd.args[1]);
      return resp::EncodeSimpleString("OK");
    }
    case resp::CommandType::kSetNx: {
      return resp::EncodeInteger(SetNx(cmd.args[0], cmd.args[1]) ? 1 : 0);
    }
    case resp::CommandType::kAppend: {
      return resp::EncodeInteger(static_cast<std::int64_t>(Append(cmd.args[0], cmd.args[1])));
    }
    case resp::CommandType::kIncr:
    case resp::CommandType::kDecr: {
      const std::int64_t delta = (cmd.type == resp::CommandType::kIncr) ? 1 : -1;
      const auto res = AddInt(cmd.args[0], delta);
      if (!res.has_value()) {
        return resp::EncodeError("ERR value is not an integer or out of range");
      }
      return resp::EncodeInteger(*res);
    }
    case resp::CommandType::kStrlen: {
      const auto val = Get(cmd.args[0]);
      return resp::EncodeInteger(val ? static_cast<std::int64_t>(val->size()) : 0);
    }
    case resp::CommandType::kMSet: {
      MSet(cmd.args);
      return resp::EncodeSimpleString("OK");
    }
    case resp::CommandType::kMGet: {
      const auto vals = MGet(cmd.args);
      return resp::EncodeOptionalBulkArray(vals);
    }
    case resp::CommandType::kDel: {
      return resp::EncodeInteger(static_cast<std::int64_t>(Del(cmd.args)));
    }
    case resp::CommandType::kExists: {
      return resp::EncodeInteger(static_cast<std::int64_t>(Exists(cmd.args)));
    }
    case resp::CommandType::kDbSize: {
      return resp::EncodeInteger(static_cast<std::int64_t>(Size()));
    }
    case resp::CommandType::kKeys: {
      const auto matched = Keys(cmd.args[0]);
      return resp::EncodeBulkArray(matched);
    }
    case resp::CommandType::kFlushDb: {
      Clear();
      return resp::EncodeSimpleString("OK");
    }
    case resp::CommandType::kPing: {
      if (cmd.args.empty()) {
        return resp::EncodeSimpleString("PONG");
      }
      return resp::EncodeBulkString(cmd.args[0]);
    }
    case resp::CommandType::kCommand:
      return resp::EncodeEmptyArray();
    default:
      return resp::EncodeError("ERR unsupported command");
  }
}

std::string ShardedStore::SerializeSnapshot() const {
  std::vector<std::shared_lock<std::shared_mutex>> locks;
  locks.reserve(shards_.size());
  std::uint64_t total_entries = 0;
  for (const auto& shard : shards_) {
    locks.emplace_back(shard->mu);
    total_entries += shard->map.size();
  }

  std::string out;
  codec::AppendUint32(out, kSnapshotMagic);
  codec::AppendUint64(out, total_entries);
  for (const auto& shard : shards_) {
    for (const auto& [k, v] : shard->map) {
      codec::AppendBytes(out, k);
      codec::AppendBytes(out, v);
    }
  }
  return out;
}

bool ShardedStore::RestoreSnapshot(std::string_view data) {
  std::uint32_t magic = 0;
  std::uint64_t count = 0;
  if (!codec::ReadUint32(data, magic) || magic != kSnapshotMagic ||
      !codec::ReadUint64(data, count)) {
    return false;
  }

  std::vector<std::pair<std::string, std::string>> entries;
  if (count > data.size() / 8) {
    return false;
  }
  entries.reserve(static_cast<std::size_t>(count));
  for (std::uint64_t i = 0; i < count; ++i) {
    std::string key;
    std::string val;
    if (!codec::ReadBytes(data, key) || !codec::ReadBytes(data, val)) {
      return false;
    }
    entries.emplace_back(std::move(key), std::move(val));
  }
  if (!data.empty()) {
    return false;
  }

  std::vector<std::unique_lock<std::shared_mutex>> locks;
  locks.reserve(shards_.size());
  for (const auto& shard : shards_) {
    locks.emplace_back(shard->mu);
    shard->map.clear();
  }
  for (auto& [k, v] : entries) {
    const std::size_t idx = ShardIndex(k);
    shards_[idx]->map.insert_or_assign(std::move(k), std::move(v));
  }
  return true;
}

}  // namespace flashkv::kv
