#include "common/config.hpp"
#include "common/logger.hpp"
#include "kv/sharded_store.hpp"
#include "net/event_loop.hpp"
#include "net/socket_util.hpp"
#include "net/tls_context.hpp"
#include "node/cluster_node.hpp"
#include "node/resp_server.hpp"
#include "security/auth.hpp"

#include <chrono>
#include <csignal>
#include <iostream>
#include <string>
#include <thread>

namespace {

volatile std::sig_atomic_t g_stop_requested = 0;

void HandleSignal(int) {
  g_stop_requested = 1;
}

}  // namespace

int main(int argc, char* argv[]) {
  flashkv::NodeConfig config;
  std::string error;
  if (!flashkv::ParseArgs(argc, argv, config, error)) {
    std::cerr << "Argument error: " << error << "\n";
    return 1;
  }

  std::signal(SIGINT, HandleSignal);
  std::signal(SIGTERM, HandleSignal);

  flashkv::net::EventLoop loop;
  if (!loop.IsValid()) {
    std::cerr << "Failed to initialize EventLoop\n";
    return 1;
  }

  if (config.single_node) {
    std::string client_host;
    std::uint16_t client_port = 0;
    if (!flashkv::net::ParseHostPort(config.client_addr, client_host, client_port)) {
      std::cerr << "Invalid --client-addr: " << config.client_addr << "\n";
      return 1;
    }

    flashkv::kv::ShardedStore store(config.num_shards);
    flashkv::security::AuthManager auth;
    auth.Configure(config.require_pass, config.acl_users);
    std::unique_ptr<flashkv::net::TlsContext> tls_ctx;
    if (!config.tls_cert_file.empty() && !config.tls_key_file.empty()) {
      tls_ctx = flashkv::net::TlsContext::CreateServer(
          config.tls_cert_file, config.tls_key_file, config.tls_ca_file, error);
      if (!tls_ctx) {
        std::cerr << "TLS init error: " << error << "\n";
        return 1;
      }
    }
    flashkv::node::RespServer resp_server(loop);
    resp_server.SetAuth(&auth);
    if (!resp_server.Start(
            client_host, client_port,
            [&store](const std::shared_ptr<flashkv::net::TcpConnection>& conn,
                     flashkv::resp::Command cmd, const flashkv::node::ClientSession&) {
              conn->Send(store.Execute(cmd));
            },
            tls_ctx.get())) {
      std::cerr << "Failed to listen on " << config.client_addr << "\n";
      return 1;
    }
    loop.SetTickCallback(25, [&loop]() {
      if (g_stop_requested != 0) {
        loop.Stop();
      }
    });
    flashkv::Log(flashkv::LogLevel::kInfo, "main",
                 "flashkv single-node listening on " + client_host + ":" +
                     std::to_string(resp_server.BoundPort()));
    loop.Run();
    resp_server.Stop();
    return 0;
  }

  flashkv::node::ClusterNode node(loop, config);
  if (!node.Start(error)) {
    std::cerr << "Failed to start cluster node: " << error << "\n";
    return 1;
  }

  // Wrap ClusterNode's 10ms Raft tick alongside shutdown signal checking.
  flashkv::Log(flashkv::LogLevel::kInfo, "main",
               "flashkv node " + std::to_string(config.node_id) + " listening client=" +
                   config.client_addr + " peer=" + config.peer_addr);

  // Stop gracefully when SIGINT/SIGTERM arrives via a watcher thread or periodic check.
  std::thread sig_watcher([&loop]() {
    while (g_stop_requested == 0) {
      std::this_thread::sleep_for(std::chrono::milliseconds(50));
    }
    loop.Stop();
  });

  loop.Run();
  g_stop_requested = 1;
  sig_watcher.join();
  node.Stop();
  return 0;
}
