#include "net/tls_context.hpp"

#include <openssl/err.h>
#include <openssl/evp.h>
#include <openssl/pem.h>
#include <openssl/rsa.h>
#include <openssl/ssl.h>
#include <openssl/x509.h>

#include <cstdio>

namespace flashkv::net {
namespace {

std::string LastOpenSslError() {
  const unsigned long err = ::ERR_get_error();
  if (err == 0) {
    return "unknown OpenSSL error";
  }
  char buf[256];
  ::ERR_error_string_n(err, buf, sizeof(buf));
  return std::string(buf);
}

}  // namespace

TlsContext::~TlsContext() {
  if (ctx_ != nullptr) {
    ::SSL_CTX_free(ctx_);
    ctx_ = nullptr;
  }
}

std::unique_ptr<TlsContext> TlsContext::CreateServer(std::string_view cert_file,
                                                   std::string_view key_file,
                                                   std::string_view ca_file,
                                                   std::string& error) {
  SSL_CTX* ctx = ::SSL_CTX_new(::TLS_server_method());
  if (ctx == nullptr) {
    error = "SSL_CTX_new failed: " + LastOpenSslError();
    return nullptr;
  }
  ::SSL_CTX_set_min_proto_version(ctx, TLS1_2_VERSION);

  const std::string cert(cert_file);
  const std::string key(key_file);
  if (::SSL_CTX_use_certificate_chain_file(ctx, cert.c_str()) != 1) {
    error = "SSL_CTX_use_certificate_chain_file failed: " + LastOpenSslError();
    ::SSL_CTX_free(ctx);
    return nullptr;
  }
  if (::SSL_CTX_use_PrivateKey_file(ctx, key.c_str(), SSL_FILETYPE_PEM) != 1) {
    error = "SSL_CTX_use_PrivateKey_file failed: " + LastOpenSslError();
    ::SSL_CTX_free(ctx);
    return nullptr;
  }
  if (::SSL_CTX_check_private_key(ctx) != 1) {
    error = "TLS private key does not match certificate";
    ::SSL_CTX_free(ctx);
    return nullptr;
  }
  if (!ca_file.empty()) {
    const std::string ca(ca_file);
    if (::SSL_CTX_load_verify_locations(ctx, ca.c_str(), nullptr) != 1) {
      error = "SSL_CTX_load_verify_locations failed: " + LastOpenSslError();
      ::SSL_CTX_free(ctx);
      return nullptr;
    }
    ::SSL_CTX_set_verify(ctx, SSL_VERIFY_PEER, nullptr);
  }
  return std::unique_ptr<TlsContext>(new TlsContext(ctx));
}

std::unique_ptr<TlsContext> TlsContext::CreateClient(std::string_view ca_file, std::string& error) {
  SSL_CTX* ctx = ::SSL_CTX_new(::TLS_client_method());
  if (ctx == nullptr) {
    error = "SSL_CTX_new failed: " + LastOpenSslError();
    return nullptr;
  }
  ::SSL_CTX_set_min_proto_version(ctx, TLS1_2_VERSION);
  if (!ca_file.empty()) {
    const std::string ca(ca_file);
    if (::SSL_CTX_load_verify_locations(ctx, ca.c_str(), nullptr) != 1) {
      error = "SSL_CTX_load_verify_locations failed: " + LastOpenSslError();
      ::SSL_CTX_free(ctx);
      return nullptr;
    }
    ::SSL_CTX_set_verify(ctx, SSL_VERIFY_PEER, nullptr);
  }
  return std::unique_ptr<TlsContext>(new TlsContext(ctx));
}

ssl_st* TlsContext::CreateSsl(int fd, bool is_server) const {
  SSL* ssl = ::SSL_new(ctx_);
  if (ssl == nullptr) {
    return nullptr;
  }
  if (::SSL_set_fd(ssl, fd) != 1) {
    ::SSL_free(ssl);
    return nullptr;
  }
  if (is_server) {
    ::SSL_set_accept_state(ssl);
  } else {
    ::SSL_set_connect_state(ssl);
  }
  return ssl;
}

bool TlsContext::GenerateSelfSignedCert(const std::string& cert_path,
                                        const std::string& key_path,
                                        std::string& error) {
  EVP_PKEY* pkey = ::EVP_RSA_gen(2048);
  if (pkey == nullptr) {
    error = "EVP_RSA_gen failed: " + LastOpenSslError();
    return false;
  }

  X509* x509 = ::X509_new();
  if (x509 == nullptr) {
    ::EVP_PKEY_free(pkey);
    error = "X509_new failed";
    return false;
  }
  ::X509_set_version(x509, 2);
  ::ASN1_INTEGER_set(::X509_get_serialNumber(x509), 1);
  ::X509_gmtime_adj(::X509_getm_notBefore(x509), 0);
  ::X509_gmtime_adj(::X509_getm_notAfter(x509), 31536000L);
  ::X509_set_pubkey(x509, pkey);

  X509_NAME* name = ::X509_get_subject_name(x509);
  ::X509_NAME_add_entry_by_txt(name, "CN", MBSTRING_ASC,
                               reinterpret_cast<const unsigned char*>("flashkv"), -1, -1, 0);
  ::X509_set_issuer_name(x509, name);

  if (::X509_sign(x509, pkey, ::EVP_sha256()) == 0) {
    ::X509_free(x509);
    ::EVP_PKEY_free(pkey);
    error = "X509_sign failed: " + LastOpenSslError();
    return false;
  }

  FILE* key_fp = std::fopen(key_path.c_str(), "wb");
  FILE* cert_fp = std::fopen(cert_path.c_str(), "wb");
  if (!key_fp || !cert_fp) {
    if (key_fp) std::fclose(key_fp);
    if (cert_fp) std::fclose(cert_fp);
    ::X509_free(x509);
    ::EVP_PKEY_free(pkey);
    error = "failed to open cert/key output file";
    return false;
  }

  const bool ok =
      (::PEM_write_PrivateKey(key_fp, pkey, nullptr, nullptr, 0, nullptr, nullptr) == 1) &&
      (::PEM_write_X509(cert_fp, x509) == 1);
  std::fclose(key_fp);
  std::fclose(cert_fp);
  ::X509_free(x509);
  ::EVP_PKEY_free(pkey);
  if (!ok) {
    error = "failed to write PEM cert/key";
  }
  return ok;
}

}  // namespace flashkv::net
