#pragma once

#include <memory>
#include <string>
#include <string_view>

struct ssl_ctx_st;
struct ssl_st;

namespace flashkv::net {

// OpenSSL TLS context wrapper for server and client non-blocking connections.
class TlsContext {
 public:
  ~TlsContext();

  TlsContext(const TlsContext&) = delete;
  TlsContext& operator=(const TlsContext&) = delete;

  static std::unique_ptr<TlsContext> CreateServer(std::string_view cert_file,
                                                  std::string_view key_file,
                                                  std::string_view ca_file,
                                                  std::string& error);

  static std::unique_ptr<TlsContext> CreateClient(std::string_view ca_file, std::string& error);

  // Generates a temporary self-signed RSA/ECDSA certificate & private key for tests.
  static bool GenerateSelfSignedCert(const std::string& cert_path,
                                     const std::string& key_path,
                                     std::string& error);

  ssl_st* CreateSsl(int fd, bool is_server) const;

 private:
  explicit TlsContext(ssl_ctx_st* ctx) : ctx_(ctx) {}
  ssl_ctx_st* ctx_{nullptr};
};

}  // namespace flashkv::net
