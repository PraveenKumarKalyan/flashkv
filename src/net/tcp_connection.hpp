#pragma once

#include "net/event_loop.hpp"

#include <cstdint>
#include <functional>
#include <memory>
#include <string>
#include <string_view>

struct ssl_st;

namespace flashkv::net {

class TcpConnection : public std::enable_shared_from_this<TcpConnection> {
 public:
  using MessageCallback =
      std::function<std::size_t(const std::shared_ptr<TcpConnection>&, std::string_view)>;
  using CloseCallback = std::function<void(const std::shared_ptr<TcpConnection>&)>;

  TcpConnection(EventLoop& loop, int fd, std::uint64_t id);
  ~TcpConnection();

  TcpConnection(const TcpConnection&) = delete;
  TcpConnection& operator=(const TcpConnection&) = delete;

  // Transfers ownership of `ssl` to this connection; must be called before Start().
  void EnableTls(ssl_st* ssl);

  void Start(MessageCallback on_message, CloseCallback on_close);
  void Send(std::string_view data);
  void Close();

  std::uint64_t Id() const noexcept { return id_; }
  int Fd() const noexcept { return fd_; }
  bool IsClosed() const noexcept { return closed_; }

 private:
  void HandleIo(const IoEvents& events);
  void HandleRead();
  void HandleWrite();
  void UpdateInterest();
  void CompactReadBuffer();
  bool EnsureTlsHandshake();

  EventLoop& loop_;
  int fd_{-1};
  std::uint64_t id_{0};
  bool closed_{false};

  ssl_st* ssl_{nullptr};
  bool tls_handshake_done_{false};
  bool tls_want_write_{false};

  std::string read_buf_;
  std::size_t read_pos_{0};

  std::string write_buf_;
  std::size_t write_pos_{0};

  MessageCallback on_message_;
  CloseCallback on_close_;
};

}  // namespace flashkv::net
