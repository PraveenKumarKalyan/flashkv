#pragma once

#include "common/config.hpp"
#include "resp/resp.hpp"

#include <optional>
#include <string>
#include <string_view>
#include <unordered_map>

namespace flashkv::security {

enum class Permission {
  kReadOnly,
  kReadWrite,
};

// Manages password authentication (--requirepass) and role-based ACL users.
class AuthManager {
 public:
  AuthManager() = default;

  void Configure(std::string_view require_pass, const std::vector<AclUserSpec>& acl_users) {
    users_.clear();
    if (!require_pass.empty()) {
      users_.emplace("default", UserEntry{std::string(require_pass), Permission::kReadWrite});
    }
    for (const auto& u : acl_users) {
      users_.insert_or_assign(
          u.username,
          UserEntry{u.password, u.read_only ? Permission::kReadOnly : Permission::kReadWrite});
    }
  }

  bool IsEnabled() const noexcept { return !users_.empty(); }

  std::optional<Permission> Authenticate(std::string_view username,
                                         std::string_view password) const {
    const auto it = users_.find(std::string(username));
    if (it == users_.end()) {
      return std::nullopt;
    }
    if (!ConstantTimeEquals(it->second.password, password)) {
      return std::nullopt;
    }
    return it->second.perm;
  }

  bool IsCommandAllowed(Permission perm, const resp::Command& cmd) const noexcept {
    if (perm == Permission::kReadWrite) {
      return true;
    }
    return cmd.IsRead() || cmd.type == resp::CommandType::kPing ||
           cmd.type == resp::CommandType::kAuth || cmd.type == resp::CommandType::kQuit ||
           cmd.type == resp::CommandType::kCommand || cmd.type == resp::CommandType::kInfo ||
           cmd.type == resp::CommandType::kReadOnly || cmd.type == resp::CommandType::kReadWrite;
  }

 private:
  struct UserEntry {
    std::string password;
    Permission perm{Permission::kReadWrite};
  };

  static bool ConstantTimeEquals(std::string_view a, std::string_view b) noexcept {
    if (a.size() != b.size()) {
      return false;
    }
    unsigned char diff = 0;
    for (std::size_t i = 0; i < a.size(); ++i) {
      diff |= static_cast<unsigned char>(a[i]) ^ static_cast<unsigned char>(b[i]);
    }
    return diff == 0;
  }

  std::unordered_map<std::string, UserEntry> users_;
};

}  // namespace flashkv::security
