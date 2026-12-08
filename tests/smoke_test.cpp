#include "common/config.hpp"

#include <gtest/gtest.h>

TEST(ConfigTest, ParsesPeersAndFlags) {
  const char* argv[] = {
      "flashkv",
      "--id=2",
      "--client-addr=0.0.0.0:6380",
      "--peer-addr=0.0.0.0:7002",
      "--peers=1=node1:7001,2=node2:7002,3=node3:7003",
      "--shards=32",
      "--fsync=none",
  };
  flashkv::NodeConfig cfg;
  std::string err;
  ASSERT_TRUE(flashkv::ParseArgs(7, const_cast<char**>(argv), cfg, err)) << err;
  EXPECT_EQ(cfg.node_id, 2u);
  EXPECT_EQ(cfg.client_addr, "0.0.0.0:6380");
  EXPECT_EQ(cfg.num_shards, 32u);
  EXPECT_EQ(cfg.fsync_mode, flashkv::FsyncMode::kNone);
  ASSERT_EQ(cfg.peers.size(), 3u);
  EXPECT_EQ(cfg.peers[1].host, "node2");
  EXPECT_EQ(cfg.peers[1].port, 7002u);
}

TEST(ConfigTest, RejectsInvalidPeerSpec) {
  const char* argv[] = {"flashkv", "--peers=bad_entry"};
  flashkv::NodeConfig cfg;
  std::string err;
  EXPECT_FALSE(flashkv::ParseArgs(2, const_cast<char**>(argv), cfg, err));
  EXPECT_FALSE(err.empty());
}
