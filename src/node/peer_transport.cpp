#include "node/peer_transport.hpp"
#include "net/frame.hpp"
#include "net/socket_util.hpp"
#include "raft/rpc_codec.hpp"

#include <sys/socket.h>
#include <unistd.h>

#include <utility>

namespace flashkv::node {
namespace {

constexpr std::size_t kMaxPendingFramesPerPeer = 256;

}  // namespace

PeerTransport::PeerTransport(net::EventLoop& loop,
                             raft::NodeId self_id,
                             std::vector<PeerEndpoint> peers)
    : loop_(loop), self_id_(self_id), server_(loop) {
  for (auto& ep : peers) {
    AddPeer(std::move(ep));
  }
}

PeerTransport::~PeerTransport() {
  Stop();
}

void PeerTransport::AddPeer(PeerEndpoint endpoint) {
  if (endpoint.id == self_id_ || endpoint.id == 0) {
    return;
  }
  auto it = outbound_.find(endpoint.id);
  if (it != outbound_.end()) {
    it->second.endpoint = std::move(endpoint);
    return;
  }
  OutboundPeer p;
  p.endpoint = std::move(endpoint);
  outbound_.emplace(p.endpoint.id, std::move(p));
}

void PeerTransport::RemovePeer(raft::NodeId peer_id) {
  auto it = outbound_.find(peer_id);
  if (it == outbound_.end()) {
    return;
  }
  if (it->second.connecting_fd >= 0) {
    loop_.RemoveFd(it->second.connecting_fd);
    ::close(it->second.connecting_fd);
  }
  if (it->second.conn) {
    it->second.conn->Close();
  }
  outbound_.erase(it);
}

std::vector<PeerEndpoint> PeerTransport::Peers() const {
  std::vector<PeerEndpoint> res;
  res.reserve(outbound_.size());
  for (const auto& [id, p] : outbound_) {
    (void)id;
    res.push_back(p.endpoint);
  }
  return res;
}

bool PeerTransport::Start(std::string_view listen_host,
                          std::uint16_t listen_port,
                          RpcHandler on_rpc) {
  on_rpc_ = std::move(on_rpc);
  return server_.Listen(
      listen_host, listen_port,
      [this](const std::shared_ptr<net::TcpConnection>& conn, std::string_view data) {
        return OnInboundData(conn, data);
      });
}

void PeerTransport::Stop() {
  server_.Stop();
  for (auto& [id, peer] : outbound_) {
    (void)id;
    if (peer.connecting_fd >= 0) {
      loop_.RemoveFd(peer.connecting_fd);
      ::close(peer.connecting_fd);
      peer.connecting_fd = -1;
    }
    if (peer.conn) {
      peer.conn->Close();
      peer.conn.reset();
    }
    peer.pending_frames.clear();
  }
}

void PeerTransport::Send(const raft::RpcMessage& msg) {
  auto it = outbound_.find(msg.to);
  if (it == outbound_.end()) {
    return;
  }
  OutboundPeer& peer = it->second;
  const std::string framed = net::EncodeFrame(raft::EncodeRpc(msg));

  if (peer.conn && !peer.conn->IsClosed()) {
    peer.conn->Send(framed);
    return;
  }

  if (peer.pending_frames.size() >= kMaxPendingFramesPerPeer) {
    peer.pending_frames.pop_front();
  }
  peer.pending_frames.push_back(framed);
  EnsureConnecting(peer);
}

void PeerTransport::EnsureConnecting(OutboundPeer& peer) {
  if (peer.connecting_fd >= 0 || (peer.conn && !peer.conn->IsClosed())) {
    return;
  }
  peer.conn.reset();

  bool in_progress = false;
  const int fd = net::ConnectNonBlocking(peer.endpoint.host, peer.endpoint.port, in_progress);
  if (fd < 0) {
    return;
  }
  if (!in_progress) {
    const raft::NodeId peer_id = peer.endpoint.id;
    peer.conn = std::make_shared<net::TcpConnection>(loop_, fd, peer_id);
    peer.conn->Start(
        [this](const std::shared_ptr<net::TcpConnection>& c, std::string_view data) {
          return OnInboundData(c, data);
        },
        [this, peer_id](const std::shared_ptr<net::TcpConnection>&) {
          auto it = outbound_.find(peer_id);
          if (it != outbound_.end()) {
            it->second.conn.reset();
          }
        });
    FlushPending(peer);
    return;
  }

  peer.connecting_fd = fd;
  const raft::NodeId peer_id = peer.endpoint.id;
  loop_.AddFd(fd, false, true, [this, peer_id](const net::IoEvents& ev) {
    OnConnectWritable(peer_id, ev);
  });
}

void PeerTransport::OnConnectWritable(raft::NodeId peer_id, const net::IoEvents& ev) {
  auto it = outbound_.find(peer_id);
  if (it == outbound_.end()) {
    return;
  }
  OutboundPeer& peer = it->second;
  const int fd = peer.connecting_fd;
  if (fd < 0) {
    return;
  }

  int so_err = 0;
  socklen_t len = sizeof(so_err);
  if (ev.error || ::getsockopt(fd, SOL_SOCKET, SO_ERROR, &so_err, &len) != 0 || so_err != 0) {
    loop_.RemoveFd(fd);
    ::close(fd);
    peer.connecting_fd = -1;
    return;
  }

  loop_.RemoveFd(fd);
  peer.connecting_fd = -1;
  peer.conn = std::make_shared<net::TcpConnection>(loop_, fd, peer_id);
  peer.conn->Start(
      [this](const std::shared_ptr<net::TcpConnection>& c, std::string_view data) {
        return OnInboundData(c, data);
      },
      [this, peer_id](const std::shared_ptr<net::TcpConnection>&) {
        auto it2 = outbound_.find(peer_id);
        if (it2 != outbound_.end()) {
          it2->second.conn.reset();
        }
      });
  FlushPending(peer);
}

void PeerTransport::FlushPending(OutboundPeer& peer) {
  if (!peer.conn || peer.conn->IsClosed()) {
    return;
  }
  while (!peer.pending_frames.empty() && !peer.conn->IsClosed()) {
    peer.conn->Send(peer.pending_frames.front());
    peer.pending_frames.pop_front();
  }
}

std::size_t PeerTransport::OnInboundData(const std::shared_ptr<net::TcpConnection>& conn,
                                         std::string_view data) {
  std::size_t consumed = 0;
  while (consumed < data.size() && !conn->IsClosed()) {
    std::string_view payload;
    std::size_t frame_bytes = 0;
    const auto status = net::TryDecodeFrame(data.substr(consumed), payload, frame_bytes);
    if (status == net::FrameStatus::kIncomplete) {
      break;
    }
    if (status == net::FrameStatus::kTooLarge) {
      conn->Close();
      return data.size();
    }
    consumed += frame_bytes;
    if (auto rpc = raft::DecodeRpc(payload)) {
      if (on_rpc_) {
        on_rpc_(std::move(*rpc));
      }
    }
  }
  return consumed;
}

}  // namespace flashkv::node
