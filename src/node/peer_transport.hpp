#pragma once

#include "common/config.hpp"
#include "net/event_loop.hpp"
#include "net/tcp_connection.hpp"
#include "net/tcp_server.hpp"
#include "raft/types.hpp"

#include <cstdint>
#include <deque>
#include <functional>
#include <memory>
#include <string>
#include <string_view>
#include <unordered_map>
#include <vector>

namespace flashkv::node {

// Manages inbound and non-blocking outbound TCP links between Raft peer nodes,
// multiplexing all Raft group RpcMessages over length-prefixed binary frames.
class PeerTransport {
 public:
  using RpcHandler = std::function<void(raft::RpcMessage)>;

  PeerTransport(net::EventLoop& loop,
                raft::NodeId self_id,
                std::vector<PeerEndpoint> peers);
  ~PeerTransport();

  PeerTransport(const PeerTransport&) = delete;
  PeerTransport& operator=(const PeerTransport&) = delete;

  bool Start(std::string_view listen_host, std::uint16_t listen_port, RpcHandler on_rpc);
  void Stop();

  void AddPeer(PeerEndpoint endpoint);
  void RemovePeer(raft::NodeId peer_id);
  std::vector<PeerEndpoint> Peers() const;

  void Send(const raft::RpcMessage& msg);

  std::uint16_t BoundPort() const noexcept { return server_.BoundPort(); }

 private:
  struct OutboundPeer {
    PeerEndpoint endpoint;
    int connecting_fd{-1};
    std::shared_ptr<net::TcpConnection> conn;
    std::deque<std::string> pending_frames;
  };

  void EnsureConnecting(OutboundPeer& peer);
  void OnConnectWritable(raft::NodeId peer_id, const net::IoEvents& ev);
  void FlushPending(OutboundPeer& peer);
  std::size_t OnInboundData(const std::shared_ptr<net::TcpConnection>& conn,
                            std::string_view data);

  net::EventLoop& loop_;
  raft::NodeId self_id_{0};
  net::TcpServer server_;
  RpcHandler on_rpc_;
  std::unordered_map<raft::NodeId, OutboundPeer> outbound_;
};

}  // namespace flashkv::node
