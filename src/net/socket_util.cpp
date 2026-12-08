#include "net/socket_util.hpp"

#include <arpa/inet.h>
#include <fcntl.h>
#include <netdb.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <sys/socket.h>
#include <unistd.h>

#include <charconv>
#include <cstring>

namespace flashkv::net {

bool ParseHostPort(std::string_view addr, std::string& host, std::uint16_t& port) {
  const auto colon = addr.rfind(':');
  if (colon == std::string_view::npos || colon == 0 || colon + 1 >= addr.size()) {
    return false;
  }
  const auto port_sv = addr.substr(colon + 1);
  unsigned int val = 0;
  auto [ptr, ec] = std::from_chars(port_sv.data(), port_sv.data() + port_sv.size(), val);
  if (ec != std::errc{} || ptr != port_sv.data() + port_sv.size() || val > 65535) {
    return false;
  }
  host = std::string(addr.substr(0, colon));
  port = static_cast<std::uint16_t>(val);
  return true;
}

bool SetNonBlocking(int fd) {
  const int flags = ::fcntl(fd, F_GETFL, 0);
  if (flags < 0) {
    return false;
  }
  return ::fcntl(fd, F_SETFL, flags | O_NONBLOCK) == 0;
}

bool SetTcpNoDelay(int fd) {
  int yes = 1;
  return ::setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &yes, sizeof(yes)) == 0;
}

int CreateListenSocket(std::string_view host, std::uint16_t port, std::uint16_t& actual_port) {
  struct addrinfo hints {};
  hints.ai_family = AF_INET;
  hints.ai_socktype = SOCK_STREAM;
  hints.ai_flags = AI_PASSIVE;

  const std::string host_str(host);
  const std::string port_str = std::to_string(port);
  struct addrinfo* res = nullptr;
  if (::getaddrinfo(host_str.empty() ? nullptr : host_str.c_str(), port_str.c_str(), &hints,
                    &res) != 0 ||
      res == nullptr) {
    return -1;
  }

  int fd = -1;
  for (auto* p = res; p != nullptr; p = p->ai_next) {
    fd = ::socket(p->ai_family, p->ai_socktype, p->ai_protocol);
    if (fd < 0) {
      continue;
    }
    int yes = 1;
    ::setsockopt(fd, SOL_SOCKET, SO_REUSEADDR, &yes, sizeof(yes));
    if (::bind(fd, p->ai_addr, p->ai_addrlen) == 0 && ::listen(fd, 1024) == 0) {
      break;
    }
    ::close(fd);
    fd = -1;
  }
  ::freeaddrinfo(res);

  if (fd < 0) {
    return -1;
  }
  if (!SetNonBlocking(fd)) {
    ::close(fd);
    return -1;
  }

  sockaddr_in bound{};
  socklen_t len = sizeof(bound);
  if (::getsockname(fd, reinterpret_cast<sockaddr*>(&bound), &len) == 0) {
    actual_port = ntohs(bound.sin_port);
  } else {
    actual_port = port;
  }
  return fd;
}

int ConnectNonBlocking(std::string_view host, std::uint16_t port, bool& in_progress) {
  in_progress = false;
  struct addrinfo hints {};
  hints.ai_family = AF_INET;
  hints.ai_socktype = SOCK_STREAM;

  const std::string host_str(host);
  const std::string port_str = std::to_string(port);
  struct addrinfo* res = nullptr;
  if (::getaddrinfo(host_str.c_str(), port_str.c_str(), &hints, &res) != 0 || res == nullptr) {
    return -1;
  }

  int fd = -1;
  for (auto* p = res; p != nullptr; p = p->ai_next) {
    fd = ::socket(p->ai_family, p->ai_socktype, p->ai_protocol);
    if (fd < 0) {
      continue;
    }
    if (!SetNonBlocking(fd)) {
      ::close(fd);
      fd = -1;
      continue;
    }
    SetTcpNoDelay(fd);
    const int rc = ::connect(fd, p->ai_addr, p->ai_addrlen);
    if (rc == 0) {
      break;
    }
    if (errno == EINPROGRESS) {
      in_progress = true;
      break;
    }
    ::close(fd);
    fd = -1;
  }
  ::freeaddrinfo(res);
  return fd;
}

}  // namespace flashkv::net
