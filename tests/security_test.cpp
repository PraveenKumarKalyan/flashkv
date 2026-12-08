#include "kv/sharded_store.hpp"
#include "net/event_loop.hpp"
#include "net/tls_context.hpp"
#include "node/resp_server.hpp"
#include "security/auth.hpp"

#include <arpa/inet.h>
#include <gtest/gtest.h>
#include <netinet/in.h>
#include <openssl/ssl.h>
#include <sys/socket.h>
#include <unistd.h>

#include <filesystem>
#include <string>
#include <thread>

namespace {

std::string EncodeCmd(const std::vector<std::string>& args) {
  std::string out = "*" + std::to_string(args.size()) + "\r\n";
  for (const auto& a : args) {
    out += "$" + std::to_string(a.size()) + "\r\n" + a + "\r\n";
  }
  return out;
}

TEST(AuthManagerTest, EnforcesPasswordsAndReadOnlyAcl) {
  flashkv::security::AuthManager auth;
  auth.Configure("secret", {{"reader", "rpass", true}, {"admin", "apass", false}});
  EXPECT_TRUE(auth.IsEnabled());

  EXPECT_FALSE(auth.Authenticate("default", "wrong").has_value());
  EXPECT_EQ(auth.Authenticate("default", "secret"),
            std::optional<flashkv::security::Permission>(flashkv::security::Permission::kReadWrite));
  EXPECT_EQ(auth.Authenticate("reader", "rpass"),
            std::optional<flashkv::security::Permission>(flashkv::security::Permission::kReadOnly));

  auto get_cmd = flashkv::resp::ToCommand({"GET", "k"}).cmd.value();
  auto set_cmd = flashkv::resp::ToCommand({"SET", "k", "v"}).cmd.value();
  EXPECT_TRUE(auth.IsCommandAllowed(flashkv::security::Permission::kReadOnly, get_cmd));
  EXPECT_FALSE(auth.IsCommandAllowed(flashkv::security::Permission::kReadOnly, set_cmd));
  EXPECT_TRUE(auth.IsCommandAllowed(flashkv::security::Permission::kReadWrite, set_cmd));
}

TEST(TlsAndAuthRespTest, EncryptsRespAndEnforcesAclOverLoopback) {
  const auto tmp = std::filesystem::temp_directory_path() / "flashkv_tls_test";
  std::error_code ec;
  std::filesystem::remove_all(tmp, ec);
  std::filesystem::create_directories(tmp, ec);

  const std::string cert = (tmp / "server.crt").string();
  const std::string key = (tmp / "server.key").string();
  std::string err;
  ASSERT_TRUE(flashkv::net::TlsContext::GenerateSelfSignedCert(cert, key, err)) << err;

  auto server_tls = flashkv::net::TlsContext::CreateServer(cert, key, "", err);
  ASSERT_NE(server_tls, nullptr) << err;
  auto client_tls = flashkv::net::TlsContext::CreateClient("", err);
  ASSERT_NE(client_tls, nullptr) << err;

  flashkv::net::EventLoop loop;
  ASSERT_TRUE(loop.IsValid());
  flashkv::kv::ShardedStore store(4);
  flashkv::security::AuthManager auth;
  auth.Configure("rootpw", {{"viewer", "viewpw", true}});

  flashkv::node::RespServer server(loop);
  server.SetAuth(&auth);
  ASSERT_TRUE(server.Start(
      "127.0.0.1", 0,
      [&store](const std::shared_ptr<flashkv::net::TcpConnection>& conn,
               flashkv::resp::Command cmd, const flashkv::node::ClientSession&) {
        conn->Send(store.Execute(cmd));
      },
      server_tls.get()));
  const std::uint16_t port = server.BoundPort();

  std::thread loop_thread([&]() { loop.Run(); });

  const int fd = ::socket(AF_INET, SOCK_STREAM, 0);
  ASSERT_GE(fd, 0);
  sockaddr_in addr{};
  addr.sin_family = AF_INET;
  addr.sin_port = htons(port);
  ::inet_pton(AF_INET, "127.0.0.1", &addr.sin_addr);
  ASSERT_EQ(::connect(fd, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)), 0);

  SSL* ssl = client_tls->CreateSsl(fd, false);
  ASSERT_NE(ssl, nullptr);
  ASSERT_EQ(::SSL_connect(ssl), 1);

  auto roundtrip = [ssl](const std::vector<std::string>& args) -> std::string {
    const std::string wire = EncodeCmd(args);
    EXPECT_EQ(::SSL_write(ssl, wire.data(), static_cast<int>(wire.size())),
              static_cast<int>(wire.size()));
    char buf[4096];
    const int n = ::SSL_read(ssl, buf, sizeof(buf));
    return n > 0 ? std::string(buf, static_cast<std::size_t>(n)) : "";
  };

  EXPECT_EQ(roundtrip({"GET", "k"}).rfind("-NOAUTH", 0), 0u);
  EXPECT_EQ(roundtrip({"AUTH", "viewer", "bad"}).rfind("-WRONGPASS", 0), 0u);
  EXPECT_EQ(roundtrip({"AUTH", "viewer", "viewpw"}), "+OK\r\n");
  EXPECT_EQ(roundtrip({"SET", "k", "v"}).rfind("-NOPERM", 0), 0u);
  EXPECT_EQ(roundtrip({"AUTH", "rootpw"}), "+OK\r\n");
  EXPECT_EQ(roundtrip({"SET", "k", "tls_ok"}), "+OK\r\n");
  EXPECT_EQ(roundtrip({"GET", "k"}), "$6\r\ntls_ok\r\n");

  ::SSL_shutdown(ssl);
  ::SSL_free(ssl);
  ::close(fd);
  loop.Stop();
  loop_thread.join();
  server.Stop();
  std::filesystem::remove_all(tmp, ec);
}

}  // namespace
