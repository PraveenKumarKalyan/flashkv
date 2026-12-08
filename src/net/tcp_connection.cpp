#include "net/tcp_connection.hpp"

#include <openssl/ssl.h>
#include <unistd.h>

#include <cerrno>
#include <utility>

namespace flashkv::net {

TcpConnection::TcpConnection(EventLoop& loop, int fd, std::uint64_t id)
    : loop_(loop), fd_(fd), id_(id) {}

TcpConnection::~TcpConnection() {
  if (ssl_ != nullptr) {
    ::SSL_free(ssl_);
    ssl_ = nullptr;
  }
  if (fd_ >= 0) {
    ::close(fd_);
    fd_ = -1;
  }
}

void TcpConnection::EnableTls(ssl_st* ssl) {
  ssl_ = ssl;
  tls_handshake_done_ = (ssl == nullptr);
  tls_want_write_ = false;
}

void TcpConnection::Start(MessageCallback on_message, CloseCallback on_close) {
  on_message_ = std::move(on_message);
  on_close_ = std::move(on_close);

  std::weak_ptr<TcpConnection> weak = weak_from_this();
  loop_.AddFd(fd_, true, ssl_ != nullptr, [weak](const IoEvents& events) {
    if (auto self = weak.lock()) {
      self->HandleIo(events);
    }
  });
}

void TcpConnection::UpdateInterest() {
  if (closed_ || fd_ < 0) {
    return;
  }
  const bool want_write = tls_want_write_ || (write_pos_ < write_buf_.size());
  loop_.UpdateFd(fd_, true, want_write);
}

bool TcpConnection::EnsureTlsHandshake() {
  if (ssl_ == nullptr || tls_handshake_done_) {
    return true;
  }
  const int rc = ::SSL_do_handshake(ssl_);
  if (rc == 1) {
    tls_handshake_done_ = true;
    tls_want_write_ = false;
    UpdateInterest();
    return true;
  }
  const int err = ::SSL_get_error(ssl_, rc);
  if (err == SSL_ERROR_WANT_READ) {
    tls_want_write_ = false;
    UpdateInterest();
    return false;
  }
  if (err == SSL_ERROR_WANT_WRITE) {
    tls_want_write_ = true;
    UpdateInterest();
    return false;
  }
  Close();
  return false;
}

void TcpConnection::Send(std::string_view data) {
  if (closed_ || fd_ < 0 || data.empty()) {
    return;
  }

  std::size_t sent = 0;
  if (write_pos_ == write_buf_.size() && (ssl_ == nullptr || tls_handshake_done_)) {
    while (sent < data.size()) {
      if (ssl_ != nullptr) {
        const int n = ::SSL_write(ssl_, data.data() + sent,
                                  static_cast<int>(data.size() - sent));
        if (n > 0) {
          sent += static_cast<std::size_t>(n);
        } else {
          const int err = ::SSL_get_error(ssl_, n);
          if (err == SSL_ERROR_WANT_WRITE) {
            tls_want_write_ = true;
            break;
          }
          if (err == SSL_ERROR_WANT_READ) {
            break;
          }
          Close();
          return;
        }
      } else {
        const ssize_t n = ::write(fd_, data.data() + sent, data.size() - sent);
        if (n > 0) {
          sent += static_cast<std::size_t>(n);
        } else if (n < 0 && errno == EINTR) {
          continue;
        } else if (n < 0 && (errno == EAGAIN || errno == EWOULDBLOCK)) {
          break;
        } else {
          Close();
          return;
        }
      }
    }
  }

  if (sent < data.size()) {
    if (write_pos_ == write_buf_.size()) {
      write_buf_.clear();
      write_pos_ = 0;
    }
    write_buf_.append(data.substr(sent));
    UpdateInterest();
  }
}

void TcpConnection::Close() {
  if (closed_) {
    return;
  }
  closed_ = true;
  auto self = shared_from_this();
  if (ssl_ != nullptr) {
    ::SSL_free(ssl_);
    ssl_ = nullptr;
  }
  if (fd_ >= 0) {
    loop_.RemoveFd(fd_);
    ::close(fd_);
    fd_ = -1;
  }
  if (on_close_) {
    auto cb = std::move(on_close_);
    on_close_ = nullptr;
    on_message_ = nullptr;
    cb(self);
  }
}

void TcpConnection::HandleIo(const IoEvents& events) {
  auto self = shared_from_this();
  if (closed_) {
    return;
  }
  if (ssl_ != nullptr && !tls_handshake_done_) {
    if (!EnsureTlsHandshake()) {
      if (!closed_ && events.error) {
        Close();
      }
      return;
    }
    if (write_pos_ < write_buf_.size()) {
      HandleWrite();
    }
  }
  if (!closed_ && events.readable) {
    HandleRead();
  }
  if (!closed_ && (events.writable || write_pos_ < write_buf_.size())) {
    HandleWrite();
  }
  if (!closed_ && events.error) {
    Close();
  }
}

void TcpConnection::HandleRead() {
  if (ssl_ != nullptr && !EnsureTlsHandshake()) {
    return;
  }

  char buf[16384];
  bool eof = false;
  while (!closed_) {
    if (ssl_ != nullptr) {
      const int n = ::SSL_read(ssl_, buf, sizeof(buf));
      if (n > 0) {
        read_buf_.append(buf, static_cast<std::size_t>(n));
      } else {
        const int err = ::SSL_get_error(ssl_, n);
        if (err == SSL_ERROR_ZERO_RETURN) {
          eof = true;
          break;
        }
        if (err == SSL_ERROR_WANT_READ) {
          break;
        }
        if (err == SSL_ERROR_WANT_WRITE) {
          tls_want_write_ = true;
          UpdateInterest();
          break;
        }
        Close();
        return;
      }
    } else {
      const ssize_t n = ::read(fd_, buf, sizeof(buf));
      if (n > 0) {
        read_buf_.append(buf, static_cast<std::size_t>(n));
      } else if (n == 0) {
        eof = true;
        break;
      } else if (errno == EINTR) {
        continue;
      } else if (errno == EAGAIN || errno == EWOULDBLOCK) {
        break;
      } else {
        Close();
        return;
      }
    }
  }

  if (!closed_ && on_message_ && read_pos_ < read_buf_.size()) {
    const std::string_view unread(read_buf_.data() + read_pos_, read_buf_.size() - read_pos_);
    const std::size_t consumed = on_message_(shared_from_this(), unread);
    read_pos_ += consumed;
    CompactReadBuffer();
  }

  if (eof && !closed_) {
    Close();
  }
}

void TcpConnection::HandleWrite() {
  if (ssl_ != nullptr && !EnsureTlsHandshake()) {
    return;
  }

  while (write_pos_ < write_buf_.size()) {
    if (ssl_ != nullptr) {
      const int n = ::SSL_write(ssl_, write_buf_.data() + write_pos_,
                                static_cast<int>(write_buf_.size() - write_pos_));
      if (n > 0) {
        write_pos_ += static_cast<std::size_t>(n);
      } else {
        const int err = ::SSL_get_error(ssl_, n);
        if (err == SSL_ERROR_WANT_WRITE) {
          tls_want_write_ = true;
          break;
        }
        if (err == SSL_ERROR_WANT_READ) {
          tls_want_write_ = false;
          break;
        }
        Close();
        return;
      }
    } else {
      const ssize_t n =
          ::write(fd_, write_buf_.data() + write_pos_, write_buf_.size() - write_pos_);
      if (n > 0) {
        write_pos_ += static_cast<std::size_t>(n);
      } else if (n < 0 && errno == EINTR) {
        continue;
      } else if (n < 0 && (errno == EAGAIN || errno == EWOULDBLOCK)) {
        break;
      } else {
        Close();
        return;
      }
    }
  }

  if (!closed_ && write_pos_ == write_buf_.size()) {
    write_buf_.clear();
    write_pos_ = 0;
    tls_want_write_ = false;
  }
  UpdateInterest();
}

void TcpConnection::CompactReadBuffer() {
  if (read_pos_ >= read_buf_.size()) {
    read_buf_.clear();
    read_pos_ = 0;
  } else if (read_pos_ >= 65536 && read_pos_ * 2 >= read_buf_.size()) {
    read_buf_.erase(0, read_pos_);
    read_pos_ = 0;
  }
}

}  // namespace flashkv::net
