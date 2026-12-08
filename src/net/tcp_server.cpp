#include "net/tcp_server.hpp"
#include "net/socket_util.hpp"

#include <sys/socket.h>
#include <unistd.h>

#include <cerrno>
#include <utility>

namespace flashkv::net {

TcpServer::TcpServer(EventLoop& loop) : loop_(loop) {}

TcpServer::~TcpServer() {
  Stop();
}

bool TcpServer::Listen(std::string_view host,
                       std::uint16_t port,
                       TcpConnection::MessageCallback on_message,
                       NewConnectionCallback on_new_connection,
                       const TlsContext* tls_ctx,
                       TcpConnection::CloseCallback on_close) {
  Stop();
  listen_fd_ = CreateListenSocket(host, port, bound_port_);
  if (listen_fd_ < 0) {
    return false;
  }
  on_message_ = std::move(on_message);
  on_new_connection_ = std::move(on_new_connection);
  on_close_ = std::move(on_close);
  tls_ctx_ = tls_ctx;

  return loop_.AddFd(listen_fd_, true, false, [this](const IoEvents& ev) {
    if (ev.readable) {
      HandleAccept();
    }
  });
}

void TcpServer::Stop() {
  if (listen_fd_ >= 0) {
    loop_.RemoveFd(listen_fd_);
    ::close(listen_fd_);
    listen_fd_ = -1;
  }
  auto conns = std::move(connections_);
  connections_.clear();
  for (auto& [id, conn] : conns) {
    (void)id;
    conn->Close();
  }
}

void TcpServer::HandleAccept() {
  while (listen_fd_ >= 0) {
    sockaddr_storage addr{};
    socklen_t addrlen = sizeof(addr);
    const int client_fd = ::accept(listen_fd_, reinterpret_cast<sockaddr*>(&addr), &addrlen);
    if (client_fd < 0) {
      if (errno == EINTR) {
        continue;
      }
      if (errno == EAGAIN || errno == EWOULDBLOCK) {
        break;
      }
      break;
    }

    if (!SetNonBlocking(client_fd)) {
      ::close(client_fd);
      continue;
    }
    SetTcpNoDelay(client_fd);

    const std::uint64_t conn_id = next_conn_id_++;
    auto conn = std::make_shared<TcpConnection>(loop_, client_fd, conn_id);
    if (tls_ctx_ != nullptr) {
      auto* ssl = tls_ctx_->CreateSsl(client_fd, true);
      if (ssl == nullptr) {
        continue;
      }
      conn->EnableTls(ssl);
    }
    connections_.emplace(conn_id, conn);

    conn->Start(on_message_, [this](const std::shared_ptr<TcpConnection>& c) {
      if (on_close_) {
        on_close_(c);
      }
      connections_.erase(c->Id());
    });

    if (on_new_connection_) {
      on_new_connection_(conn);
    }
  }
}

}  // namespace flashkv::net
