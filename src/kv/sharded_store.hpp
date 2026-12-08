#pragma once

#include "resp/resp.hpp"

#include <cstddef>
#include <cstdint>
#include <functional>
#include <memory>
#include <optional>
#include <shared_mutex>
#include <span>
#include <string>
#include <string_view>
#include <unordered_map>
#include <vector>

namespace flashkv::kv {

// Thread-safe sharded in-memory key-value store.
// Each shard owns an independent std::shared_mutex; multi-shard operations acquire
// shard locks in ascending shard-index order to prevent deadlocks.
class ShardedStore {
 public:
  explicit ShardedStore(std::size_t num_shards = 16);

  std::optional<std::string> Get(std::string_view key) const;
  void Set(std::string key, std::string value);
  bool SetNx(std::string key, std::string value);
  std::size_t Append(std::string key, std::string_view suffix);
  std::optional<std::int64_t> AddInt(std::string key, std::int64_t delta);
  void MSet(std::span<const std::string> kv_pairs);
  std::vector<std::optional<std::string>> MGet(std::span<const std::string> keys) const;
  std::size_t Del(std::span<const std::string> keys);
  std::size_t Exists(std::span<const std::string> keys) const;
  std::vector<std::string> Keys(std::string_view pattern) const;
  std::size_t Size() const;
  void Clear();

  std::string Execute(const resp::Command& cmd);

  std::string SerializeSnapshot() const;
  bool RestoreSnapshot(std::string_view data);

 private:
  struct TransparentHash {
    using is_transparent = void;
    std::size_t operator()(std::string_view sv) const noexcept {
      return std::hash<std::string_view>{}(sv);
    }
  };

  struct alignas(64) Shard {
    mutable std::shared_mutex mu;
    std::unordered_map<std::string, std::string, TransparentHash, std::equal_to<>> map;
  };

  std::size_t ShardIndex(std::string_view key) const noexcept;
  std::vector<std::size_t> SortedUniqueShards(std::span<const std::string> keys) const;

  std::vector<std::unique_ptr<Shard>> shards_;
};

}  // namespace flashkv::kv
