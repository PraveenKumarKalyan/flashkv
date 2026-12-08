#pragma once

#include <cstdint>
#include <string>
#include <vector>

namespace flashkv {

struct PeerEndpoint {
  std::uint32_t id{0};
  std::string host;
  std::uint16_t port{0};
};

struct AclUserSpec {
  std::string username;
  std::string password;
  bool read_only{false};
};

enum class FsyncMode {
  kAlways,
  kNone,
};

struct NodeConfig {
  std::uint32_t node_id{1};
  std::string client_addr{"127.0.0.1:6379"};
  std::string peer_addr{"127.0.0.1:7001"};
  std::vector<PeerEndpoint> peers;
  std::string data_dir{"./data"};
  std::size_t num_shards{16};
  std::size_t raft_groups{1};
  std::uint64_t snapshot_threshold{1000};
  FsyncMode fsync_mode{FsyncMode::kAlways};
  bool single_node{false};

  // Security & ACL
  std::string require_pass;
  std::vector<AclUserSpec> acl_users;
  std::string tls_cert_file;
  std::string tls_key_file;
  std::string tls_ca_file;

  // Multi-region / DC awareness
  std::string region{"default"};
  std::string preferred_region;
  bool allow_follower_reads{false};
};

bool ParseArgs(int argc, char* argv[], NodeConfig& out, std::string& error);

}  // namespace flashkv
