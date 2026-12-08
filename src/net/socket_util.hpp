#pragma once

#include <cstdint>
#include <string>
#include <string_view>

namespace flashkv::net {

bool ParseHostPort(std::string_view addr, std::string& host, std::uint16_t& port);
bool SetNonBlocking(int fd);
bool SetTcpNoDelay(int fd);

// Creates a non-blocking listening TCP socket. Pass port=0 for an ephemeral port;
// `actual_port` receives the bound port. Returns fd >= 0 on success, -1 on failure.
int CreateListenSocket(std::string_view host, std::uint16_t port, std::uint16_t& actual_port);

// Initiates a non-blocking TCP connection to host:port (supports hostnames and IPs).
// Sets `in_progress` to true if EINPROGRESS was returned. Returns fd >= 0 or -1.
int ConnectNonBlocking(std::string_view host, std::uint16_t port, bool& in_progress);

}  // namespace flashkv::net
