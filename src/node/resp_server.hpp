#pragma once

#include "net/event_loop.hpp"
#include "net/tcp_connection.hpp"
#include "net/tcp_server.hpp"
#include "net/tls_context.hpp"
#include "resp/resp.hpp"
#include "security/auth.hpp"

#include <cstdint>
#include <functional>
#include <memory>
#include <optional>
#include <string_view>
#include <unordered_map>

namespace flashkv::node {

struct ClientSession {
  bool authenticated{false};
  security::Permission perm{security::Permission::kReadWrite};
  bool read_only_mode{false};
};

// RESP2 TCP server frontend. Parses pipelined/streaming RESP commands on each
// connection, enforces AUTH/ACL and READONLY session flags, and dispatches
// validated commands to `handler`.
class RespServer {
 public:
  using CommandHandler = std::function<void(
      const std::shared_ptr<net::TcpConnection>&, resp::Command, const ClientSession&)>;

  explicit RespServer(net::EventLoop& loop);
  ~RespServer() { Stop(); }

  void SetAuth(const security::AuthManager* auth) { auth_ = auth; }

  bool Start(std::string_view host,
             std::uint16_t port,
             CommandHandler handler,
             const net::TlsContext* tls_ctx = nullptr);
  void Stop();

  std::uint16_t BoundPort() const noexcept { return server_.BoundPort(); }
  std::size_t ConnectionCount() const noexcept { return server_.ConnectionCount(); }

 private:
  std::size_t OnData(const std::shared_ptr<net::TcpConnection>& conn, std::string_view data);

  CommandHandler handler_;
  const security::AuthManager* auth_{nullptr};
  std::unordered_map<std::uint64_t, ClientSession> sessions_;
  net::TcpServer server_;
};

}  // namespace flashkv::node
