#include "kv/sharded_store.hpp"
#include "net/event_loop.hpp"
#include "net/frame.hpp"
#include "net/socket_util.hpp"
#include "node/resp_server.hpp"

#include <arpa/inet.h>
#include <gtest/gtest.h>
#include <netinet/in.h>
#include <sys/socket.h>
#include <unistd.h>

#include <atomic>
#include <cerrno>
#include <chrono>
#include <cstring>
#include <string>
#include <thread>
#include <vector>

namespace {

struct LoopThreadGuard {
  flashkv::net::EventLoop& loop;
  std::thread thread;
  explicit LoopThreadGuard(flashkv::net::EventLoop& l) : loop(l), thread([this]() { loop.Run(); }) {}
  ~LoopThreadGuard() {
    loop.Stop();
    if (thread.joinable()) {
      thread.join();
    }
  }
};

int ConnectBlockingLoopback(std::uint16_t port) {
  const int fd = ::socket(AF_INET, SOCK_STREAM, 0);
  if (fd < 0) {
    return -1;
  }
  sockaddr_in addr{};
  addr.sin_family = AF_INET;
  addr.sin_port = htons(port);
  ::inet_pton(AF_INET, "127.0.0.1", &addr.sin_addr);
  if (::connect(fd, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)) != 0) {
    ::close(fd);
    return -1;
  }
  return fd;
}

bool WriteAll(int fd, std::string_view data) {
  std::size_t off = 0;
  while (off < data.size()) {
    const ssize_t n = ::write(fd, data.data() + off, data.size() - off);
    if (n <= 0) {
      return false;
    }
    off += static_cast<std::size_t>(n);
  }
  return true;
}

std::string ReadExact(int fd, std::size_t expected) {
  std::string out;
  char buf[4096];
  while (out.size() < expected) {
    const ssize_t n = ::read(fd, buf, sizeof(buf));
    if (n <= 0) {
      break;
    }
    out.append(buf, static_cast<std::size_t>(n));
  }
  return out;
}

TEST(FrameTest, EncodesAndDecodesFrames) {
  const std::string framed = flashkv::net::EncodeFrame("hello-raft");
  std::string_view payload;
  std::size_t consumed = 0;
  EXPECT_EQ(flashkv::net::TryDecodeFrame(std::string_view(framed).substr(0, 3), payload, consumed),
            flashkv::net::FrameStatus::kIncomplete);
  EXPECT_EQ(flashkv::net::TryDecodeFrame(framed, payload, consumed),
            flashkv::net::FrameStatus::kOk);
  EXPECT_EQ(payload, "hello-raft");
  EXPECT_EQ(consumed, framed.size());
}

TEST(EventLoopTest, CrossThreadPostAndStop) {
  flashkv::net::EventLoop loop;
  ASSERT_TRUE(loop.IsValid());

  std::atomic<int> counter{0};
  LoopThreadGuard loop_guard(loop);

  for (int i = 0; i < 10; ++i) {
    loop.Post([&]() { counter.fetch_add(1); });
  }

  const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(2);
  while (counter.load() < 10 && std::chrono::steady_clock::now() < deadline) {
    std::this_thread::sleep_for(std::chrono::milliseconds(5));
  }
  EXPECT_EQ(counter.load(), 10);
}

TEST(TcpConnectionTest, HandlesFragmentedAndPipelinedOverSocketPair) {
  int fds[2]{-1, -1};
  ASSERT_EQ(::socketpair(AF_UNIX, SOCK_STREAM, 0, fds), 0);
  ASSERT_TRUE(flashkv::net::SetNonBlocking(fds[0]));

  flashkv::net::EventLoop loop;
  ASSERT_TRUE(loop.IsValid());

  flashkv::kv::ShardedStore store(8);
  auto conn = std::make_shared<flashkv::net::TcpConnection>(loop, fds[0], 1);
  conn->Start(
      [&store](const std::shared_ptr<flashkv::net::TcpConnection>& c, std::string_view data) {
        std::size_t consumed = 0;
        while (consumed < data.size()) {
          const auto res = flashkv::resp::Parser::ParseOne(data.substr(consumed));
          if (res.status != flashkv::resp::ParseStatus::kOk) {
            break;
          }
          consumed += res.consumed;
          auto parsed = flashkv::resp::ToCommand(res.args);
          c->Send(parsed.cmd ? store.Execute(*parsed.cmd) : parsed.error_reply);
        }
        return consumed;
      },
      nullptr);

  LoopThreadGuard loop_guard(loop);

  const std::string cmds =
      "*3\r\n$3\r\nSET\r\n$3\r\nkey\r\n$5\r\nvalue\r\n"
      "*2\r\n$3\r\nGET\r\n$3\r\nkey\r\n";
  const std::string expected = "+OK\r\n$5\r\nvalue\r\n";
  ASSERT_TRUE(WriteAll(fds[1], std::string_view(cmds).substr(0, 12)));
  std::this_thread::sleep_for(std::chrono::milliseconds(5));
  ASSERT_TRUE(WriteAll(fds[1], std::string_view(cmds).substr(12)));
  EXPECT_EQ(ReadExact(fds[1], expected.size()), expected);

  ::close(fds[1]);
  loop.Post([conn]() { conn->Close(); });
}

TEST(RespServerTest, HandlesFragmentedAndPipelinedTcpCommands) {
  flashkv::net::EventLoop loop;
  ASSERT_TRUE(loop.IsValid());

  flashkv::kv::ShardedStore store(8);
  flashkv::node::RespServer server(loop);
  ASSERT_TRUE(server.Start("127.0.0.1", 0,
                           [&store](const std::shared_ptr<flashkv::net::TcpConnection>& conn,
                                    flashkv::resp::Command cmd,
                                    const flashkv::node::ClientSession&) {
                             conn->Send(store.Execute(cmd));
                           }));
  const std::uint16_t port = server.BoundPort();
  ASSERT_NE(port, 0u);

  LoopThreadGuard loop_guard(loop);

  const int client_fd = ConnectBlockingLoopback(port);
  ASSERT_GE(client_fd, 0) << "errno=" << errno << " (" << std::strerror(errno) << ")";

  // Send SET fragmented across two writes, then pipelined GET + EXISTS + DEL.
  const std::string set_cmd = "*3\r\n$3\r\nSET\r\n$3\r\nkey\r\n$5\r\nvalue\r\n";
  ASSERT_TRUE(WriteAll(client_fd, std::string_view(set_cmd).substr(0, 10)));
  std::this_thread::sleep_for(std::chrono::milliseconds(5));
  ASSERT_TRUE(WriteAll(client_fd, std::string_view(set_cmd).substr(10)));
  EXPECT_EQ(ReadExact(client_fd, 5), "+OK\r\n");

  const std::string pipeline =
      "*2\r\n$3\r\nGET\r\n$3\r\nkey\r\n"
      "*2\r\n$6\r\nEXISTS\r\n$3\r\nkey\r\n"
      "*2\r\n$3\r\nDEL\r\n$3\r\nkey\r\n"
      "*2\r\n$3\r\nGET\r\n$3\r\nkey\r\n";
  const std::string expected = "$5\r\nvalue\r\n:1\r\n:1\r\n$-1\r\n";
  ASSERT_TRUE(WriteAll(client_fd, pipeline));
  EXPECT_EQ(ReadExact(client_fd, expected.size()), expected);

  ::close(client_fd);
}

}  // namespace
