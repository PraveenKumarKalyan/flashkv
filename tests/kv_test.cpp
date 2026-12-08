#include "kv/sharded_store.hpp"

#include <gtest/gtest.h>

#include <string>
#include <thread>
#include <vector>

namespace {

TEST(ShardedStoreTest, BasicCrudAndRespExecution) {
  flashkv::kv::ShardedStore store(8);

  EXPECT_EQ(store.Execute({flashkv::resp::CommandType::kPing, "PING", {}}), "+PONG\r\n");
  EXPECT_EQ(store.Execute({flashkv::resp::CommandType::kGet, "GET", {"missing"}}), "$-1\r\n");
  EXPECT_EQ(store.Execute({flashkv::resp::CommandType::kSet, "SET", {"k1", "v1"}}), "+OK\r\n");
  EXPECT_EQ(store.Execute({flashkv::resp::CommandType::kSet, "SET", {"k2", "v2"}}), "+OK\r\n");
  EXPECT_EQ(store.Execute({flashkv::resp::CommandType::kGet, "GET", {"k1"}}), "$2\r\nv1\r\n");
  EXPECT_EQ(store.Execute({flashkv::resp::CommandType::kExists, "EXISTS", {"k1", "k2", "k1", "nope"}}),
            ":3\r\n");
  EXPECT_EQ(store.Execute({flashkv::resp::CommandType::kDel, "DEL", {"k1", "nope", "k2"}}), ":2\r\n");
  EXPECT_EQ(store.Size(), 0u);
}

TEST(ShardedStoreTest, ExtendedRedisCommandsWorkCorrectly) {
  flashkv::kv::ShardedStore store(8);

  EXPECT_EQ(store.Execute({flashkv::resp::CommandType::kSetNx, "SETNX", {"a", "1"}}), ":1\r\n");
  EXPECT_EQ(store.Execute({flashkv::resp::CommandType::kSetNx, "SETNX", {"a", "2"}}), ":0\r\n");
  EXPECT_EQ(store.Execute({flashkv::resp::CommandType::kAppend, "APPEND", {"a", "23"}}), ":3\r\n");
  EXPECT_EQ(store.Execute({flashkv::resp::CommandType::kStrlen, "STRLEN", {"a"}}), ":3\r\n");
  EXPECT_EQ(store.Execute({flashkv::resp::CommandType::kIncr, "INCR", {"a"}}), ":124\r\n");
  EXPECT_EQ(store.Execute({flashkv::resp::CommandType::kDecr, "DECR", {"a"}}), ":123\r\n");

  EXPECT_EQ(store.Execute({flashkv::resp::CommandType::kMSet, "MSET", {"u1", "x", "u2", "y"}}),
            "+OK\r\n");
  EXPECT_EQ(store.Execute({flashkv::resp::CommandType::kMGet, "MGET", {"u1", "missing", "u2"}}),
            "*3\r\n$1\r\nx\r\n$-1\r\n$1\r\ny\r\n");
  EXPECT_EQ(store.Execute({flashkv::resp::CommandType::kDbSize, "DBSIZE", {}}), ":3\r\n");
  EXPECT_EQ(store.Execute({flashkv::resp::CommandType::kKeys, "KEYS", {"u?"}}),
            "*2\r\n$2\r\nu1\r\n$2\r\nu2\r\n");
  EXPECT_EQ(store.Execute({flashkv::resp::CommandType::kFlushDb, "FLUSHDB", {}}), "+OK\r\n");
  EXPECT_EQ(store.Size(), 0u);
}

TEST(ShardedStoreTest, SnapshotRoundTripPreservesStateAndRejectsCorrupt) {
  flashkv::kv::ShardedStore src(16);
  for (int i = 0; i < 200; ++i) {
    src.Set("key-" + std::to_string(i), "val-" + std::to_string(i * 3));
  }
  const std::string snap = src.SerializeSnapshot();

  flashkv::kv::ShardedStore dst(4);
  dst.Set("stale", "data");
  ASSERT_TRUE(dst.RestoreSnapshot(snap));
  EXPECT_EQ(dst.Size(), 200u);
  EXPECT_FALSE(dst.Get("stale").has_value());
  EXPECT_EQ(dst.Get("key-42"), std::optional<std::string>("val-126"));

  // Corrupted snapshot must leave existing state intact.
  EXPECT_FALSE(dst.RestoreSnapshot(snap.substr(0, snap.size() - 3)));
  EXPECT_EQ(dst.Size(), 200u);
}

TEST(ShardedStoreTest, ConcurrentReadsWritesAndSnapshotsAreRaceFree) {
  flashkv::kv::ShardedStore store(16);
  constexpr int kWriters = 4;
  constexpr int kReaders = 4;
  constexpr int kOps = 500;

  std::vector<std::thread> threads;
  for (int w = 0; w < kWriters; ++w) {
    threads.emplace_back([&store, w]() {
      for (int i = 0; i < kOps; ++i) {
        const std::string k = "k-" + std::to_string((w * 17 + i) % 64);
        store.Set(k, "v-" + std::to_string(i));
        if (i % 10 == 0) {
          const std::string k2 = "k-" + std::to_string((i + 1) % 64);
          const std::vector<std::string> del_keys{k, k2};
          store.Del(del_keys);
        }
      }
    });
  }
  for (int r = 0; r < kReaders; ++r) {
    threads.emplace_back([&store]() {
      for (int i = 0; i < kOps; ++i) {
        const std::string k = "k-" + std::to_string(i % 64);
        (void)store.Get(k);
        if (i % 50 == 0) {
          const std::string snap = store.SerializeSnapshot();
          EXPECT_FALSE(snap.empty());
        }
      }
    });
  }
  for (auto& t : threads) {
    t.join();
  }
}

}  // namespace
