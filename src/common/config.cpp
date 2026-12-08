#include "common/config.hpp"

#include <charconv>
#include <sstream>
#include <string_view>

namespace flashkv {
namespace {

bool ParsePort(std::string_view sv, std::uint16_t& port) {
  unsigned int value = 0;
  auto [ptr, ec] = std::from_chars(sv.data(), sv.data() + sv.size(), value);
  if (ec != std::errc{} || ptr != sv.data() + sv.size() || value > 65535) {
    return false;
  }
  port = static_cast<std::uint16_t>(value);
  return true;
}

template <typename T>
bool ParsePositiveInt(std::string_view sv, T& out) {
  T val = 0;
  auto [ptr, ec] = std::from_chars(sv.data(), sv.data() + sv.size(), val);
  if (ec != std::errc{} || ptr != sv.data() + sv.size() || val == 0) {
    return false;
  }
  out = val;
  return true;
}

bool ParsePeers(std::string_view spec, std::vector<PeerEndpoint>& peers, std::string& error) {
  peers.clear();
  if (spec.empty()) {
    return true;
  }
  std::stringstream ss{std::string(spec)};
  std::string item;
  while (std::getline(ss, item, ',')) {
    const auto eq = item.find('=');
    const auto colon = item.rfind(':');
    if (eq == std::string::npos || colon == std::string::npos || colon <= eq + 1) {
      error = "invalid peer entry '" + item + "' (expected id=host:port)";
      return false;
    }
    PeerEndpoint ep;
    if (!ParsePositiveInt(std::string_view(item).substr(0, eq), ep.id)) {
      error = "invalid peer id in '" + item + "'";
      return false;
    }
    ep.host = item.substr(eq + 1, colon - eq - 1);
    if (!ParsePort(item.substr(colon + 1), ep.port)) {
      error = "invalid peer port in '" + item + "'";
      return false;
    }
    peers.push_back(std::move(ep));
  }
  return true;
}

bool ParseAclUser(std::string_view spec, AclUserSpec& out, std::string& error) {
  const auto c1 = spec.find(':');
  const auto c2 = spec.rfind(':');
  if (c1 == std::string_view::npos || c1 == c2 || c1 == 0) {
    error = "invalid --acl-user (expected user:password:readonly|readwrite)";
    return false;
  }
  out.username = std::string(spec.substr(0, c1));
  out.password = std::string(spec.substr(c1 + 1, c2 - c1 - 1));
  const auto role = spec.substr(c2 + 1);
  if (role == "readonly") {
    out.read_only = true;
  } else if (role == "readwrite") {
    out.read_only = false;
  } else {
    error = "invalid ACL role '" + std::string(role) + "'";
    return false;
  }
  return true;
}

}  // namespace

bool ParseArgs(int argc, char* argv[], NodeConfig& out, std::string& error) {
  for (int i = 1; i < argc; ++i) {
    const std::string_view arg(argv[i]);
    if (arg == "--single-node") {
      out.single_node = true;
    } else if (arg == "--follower-read") {
      out.allow_follower_reads = true;
    } else if (arg == "--fsync=always") {
      out.fsync_mode = FsyncMode::kAlways;
    } else if (arg == "--fsync=none") {
      out.fsync_mode = FsyncMode::kNone;
    } else if (arg.rfind("--id=", 0) == 0) {
      if (!ParsePositiveInt(arg.substr(5), out.node_id)) {
        error = "invalid --id value";
        return false;
      }
    } else if (arg.rfind("--client-addr=", 0) == 0) {
      out.client_addr = std::string(arg.substr(14));
    } else if (arg.rfind("--peer-addr=", 0) == 0) {
      out.peer_addr = std::string(arg.substr(12));
    } else if (arg.rfind("--peers=", 0) == 0) {
      if (!ParsePeers(arg.substr(8), out.peers, error)) {
        return false;
      }
    } else if (arg.rfind("--data-dir=", 0) == 0) {
      out.data_dir = std::string(arg.substr(11));
    } else if (arg.rfind("--shards=", 0) == 0) {
      if (!ParsePositiveInt(arg.substr(9), out.num_shards)) {
        error = "invalid --shards value";
        return false;
      }
    } else if (arg.rfind("--raft-groups=", 0) == 0) {
      if (!ParsePositiveInt(arg.substr(14), out.raft_groups)) {
        error = "invalid --raft-groups value";
        return false;
      }
    } else if (arg.rfind("--snapshot-threshold=", 0) == 0) {
      if (!ParsePositiveInt(arg.substr(21), out.snapshot_threshold)) {
        error = "invalid --snapshot-threshold value";
        return false;
      }
    } else if (arg.rfind("--requirepass=", 0) == 0) {
      out.require_pass = std::string(arg.substr(14));
    } else if (arg.rfind("--acl-user=", 0) == 0) {
      AclUserSpec spec;
      if (!ParseAclUser(arg.substr(11), spec, error)) {
        return false;
      }
      out.acl_users.push_back(std::move(spec));
    } else if (arg.rfind("--tls-cert=", 0) == 0) {
      out.tls_cert_file = std::string(arg.substr(11));
    } else if (arg.rfind("--tls-key=", 0) == 0) {
      out.tls_key_file = std::string(arg.substr(10));
    } else if (arg.rfind("--tls-ca=", 0) == 0) {
      out.tls_ca_file = std::string(arg.substr(9));
    } else if (arg.rfind("--region=", 0) == 0) {
      out.region = std::string(arg.substr(9));
    } else if (arg.rfind("--preferred-region=", 0) == 0) {
      out.preferred_region = std::string(arg.substr(19));
    } else {
      error = "unknown flag: " + std::string(arg);
      return false;
    }
  }
  return true;
}

}  // namespace flashkv
