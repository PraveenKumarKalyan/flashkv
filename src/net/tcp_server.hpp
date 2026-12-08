#pragma once

#include "net/event_loop.hpp"
#include "net/tcp_connection.hpp"
#include "net/tls_context.hpp"

#include <cstdint>
#include <functional>
#include <memory>
#include <string_view>
#include <unordered_map>

namespace flashkv::net {

class TcpServer {
 public:
  using NewConnectionCallback = std::function<void(const std::shared_ptr<TcpConnection>&)>;

  explicit TcpServer(EventLoop& loop);
  ~TcpServer();

  TcpServer(const TcpServer&) = delete;
  TcpServer& operator=(const TcpServer&) = delete;

  bool Listen(std::string_view host,
              std::uint16_t port,
              TcpConnection::MessageCallback on_message,
              NewConnectionCallback on_new_connection = nullptr,
              const TlsContext* tls_ctx = nullptr,
              TcpConnection::CloseCallback on_close = nullptr);
  void Stop();

  std::uint16_t BoundPort() const noexcept { return bound_port_; }
  std::size_t ConnectionCount() const noexcept { return connections_.size(); }

 private:
  void HandleAccept();

  EventLoop& loop_;
  int listen_fd_{-1};
  std::uint16_t bound_port_{0};
  std::uint64_t next_conn_id_{1};

  TcpConnection::MessageCallback on_message_;
  NewConnectionCallback on_new_connection_;
  TcpConnection::CloseCallback on_close_;
  const TlsContext* tls_ctx_{nullptr};
  std::unordered_map<std::uint64_t, std::shared_ptr<TcpConnection>> connections_;
};

}  // namespace flashkv::net
