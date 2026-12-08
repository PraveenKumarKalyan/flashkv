#include "node/resp_server.hpp"

#include <utility>

namespace flashkv::node {

RespServer::RespServer(net::EventLoop& loop) : server_(loop) {}

bool RespServer::Start(std::string_view host,
                       std::uint16_t port,
                       CommandHandler handler,
                       const net::TlsContext* tls_ctx) {
  handler_ = std::move(handler);
  sessions_.clear();
  return server_.Listen(
      host, port,
      [this](const std::shared_ptr<net::TcpConnection>& conn, std::string_view data) {
        return OnData(conn, data);
      },
      nullptr, tls_ctx,
      [this](const std::shared_ptr<net::TcpConnection>& conn) { sessions_.erase(conn->Id()); });
}

void RespServer::Stop() {
  server_.Stop();
  sessions_.clear();
}

std::size_t RespServer::OnData(const std::shared_ptr<net::TcpConnection>& conn,
                               std::string_view data) {
  auto& session = sessions_[conn->Id()];
  if (auth_ == nullptr || !auth_->IsEnabled()) {
    session.authenticated = true;
    session.perm = security::Permission::kReadWrite;
  }

  std::size_t consumed = 0;
  while (consumed < data.size() && !conn->IsClosed()) {
    const auto res = resp::Parser::ParseOne(data.substr(consumed));
    if (res.status == resp::ParseStatus::kIncomplete) {
      break;
    }
    if (res.status == resp::ParseStatus::kError) {
      conn->Send(resp::EncodeError("ERR protocol error: " + res.error));
      conn->Close();
      return data.size();
    }
    consumed += res.consumed;

    auto parsed = resp::ToCommand(res.args);
    if (!parsed.cmd.has_value()) {
      conn->Send(parsed.error_reply);
      continue;
    }
    resp::Command& cmd = *parsed.cmd;

    if (cmd.type == resp::CommandType::kQuit) {
      conn->Send(resp::EncodeSimpleString("OK"));
      conn->Close();
      return consumed;
    }

    if (cmd.type == resp::CommandType::kAuth) {
      if (auth_ == nullptr || !auth_->IsEnabled()) {
        conn->Send(resp::EncodeSimpleString("OK"));
        continue;
      }
      const std::string_view user =
          (cmd.args.size() == 2) ? std::string_view(cmd.args[0]) : std::string_view("default");
      const std::string_view pass =
          (cmd.args.size() == 2) ? std::string_view(cmd.args[1]) : std::string_view(cmd.args[0]);
      const auto perm = auth_->Authenticate(user, pass);
      if (!perm.has_value()) {
        conn->Send(resp::EncodeError("WRONGPASS invalid username-password pair"));
      } else {
        session.authenticated = true;
        session.perm = *perm;
        conn->Send(resp::EncodeSimpleString("OK"));
      }
      continue;
    }

    if (!session.authenticated && cmd.type != resp::CommandType::kPing) {
      conn->Send(resp::EncodeError("NOAUTH Authentication required."));
      continue;
    }

    if (auth_ != nullptr && auth_->IsEnabled() && !auth_->IsCommandAllowed(session.perm, cmd)) {
      conn->Send(resp::EncodeError("NOPERM this user has no permissions to run '" +
                                   cmd.raw_name + "' command"));
      continue;
    }

    if (cmd.type == resp::CommandType::kReadOnly) {
      session.read_only_mode = true;
      conn->Send(resp::EncodeSimpleString("OK"));
      continue;
    }
    if (cmd.type == resp::CommandType::kReadWrite) {
      session.read_only_mode = false;
      conn->Send(resp::EncodeSimpleString("OK"));
      continue;
    }

    if (handler_) {
      handler_(conn, std::move(cmd), session);
    }
  }
  return consumed;
}

}  // namespace flashkv::node
