#include "resp/resp.hpp"
#include "common/codec.hpp"

#include <algorithm>
#include <cctype>
#include <charconv>

namespace flashkv::resp {
namespace {

bool FindCrlf(std::string_view sv, std::size_t start, std::size_t& pos) {
  const auto found = sv.find("\r\n", start);
  if (found == std::string_view::npos) {
    return false;
  }
  pos = found;
  return true;
}

bool ParseInt64(std::string_view sv, std::int64_t& out) {
  if (sv.empty()) {
    return false;
  }
  auto [ptr, ec] = std::from_chars(sv.data(), sv.data() + sv.size(), out);
  return ec == std::errc{} && ptr == sv.data() + sv.size();
}

std::string ToUpperAscii(std::string_view sv) {
  std::string out(sv);
  for (char& ch : out) {
    ch = static_cast<char>(std::toupper(static_cast<unsigned char>(ch)));
  }
  return out;
}

ParseResult ParseInline(std::string_view input) {
  std::size_t line_end = 0;
  if (!FindCrlf(input, 0, line_end)) {
    return {ParseStatus::kIncomplete, {}, 0, {}};
  }
  const std::string_view line = input.substr(0, line_end);
  std::vector<std::string> args;
  std::size_t i = 0;
  while (i < line.size()) {
    while (i < line.size() && (line[i] == ' ' || line[i] == '\t')) {
      ++i;
    }
    if (i >= line.size()) {
      break;
    }
    const std::size_t start = i;
    while (i < line.size() && line[i] != ' ' && line[i] != '\t') {
      ++i;
    }
    args.emplace_back(line.substr(start, i - start));
  }
  if (args.empty()) {
    return {ParseStatus::kError, {}, 0, "empty inline command"};
  }
  return {ParseStatus::kOk, std::move(args), line_end + 2, {}};
}

ParseResult ParseMultibulk(std::string_view input) {
  std::size_t pos = 0;
  std::size_t line_end = 0;
  if (!FindCrlf(input, 1, line_end)) {
    return {ParseStatus::kIncomplete, {}, 0, {}};
  }

  std::int64_t count = 0;
  if (!ParseInt64(input.substr(1, line_end - 1), count) || count <= 0 ||
      static_cast<std::size_t>(count) > Parser::kMaxArrayArgs) {
    return {ParseStatus::kError, {}, 0, "invalid multibulk array length"};
  }
  pos = line_end + 2;

  std::vector<std::string> args;
  args.reserve(static_cast<std::size_t>(count));

  for (std::int64_t idx = 0; idx < count; ++idx) {
    if (pos >= input.size()) {
      return {ParseStatus::kIncomplete, {}, 0, {}};
    }
    if (input[pos] != '$') {
      return {ParseStatus::kError, {}, 0, "expected '$' bulk string prefix"};
    }
    if (!FindCrlf(input, pos + 1, line_end)) {
      return {ParseStatus::kIncomplete, {}, 0, {}};
    }

    std::int64_t bulk_len = 0;
    if (!ParseInt64(input.substr(pos + 1, line_end - (pos + 1)), bulk_len) || bulk_len < 0 ||
        static_cast<std::size_t>(bulk_len) > Parser::kMaxBulkSize) {
      return {ParseStatus::kError, {}, 0, "invalid bulk string length"};
    }

    const std::size_t data_start = line_end + 2;
    const std::size_t len = static_cast<std::size_t>(bulk_len);
    if (input.size() < data_start + len + 2) {
      return {ParseStatus::kIncomplete, {}, 0, {}};
    }
    if (input[data_start + len] != '\r' || input[data_start + len + 1] != '\n') {
      return {ParseStatus::kError, {}, 0, "bulk string missing CRLF terminator"};
    }

    args.emplace_back(input.substr(data_start, len));
    pos = data_start + len + 2;
  }

  return {ParseStatus::kOk, std::move(args), pos, {}};
}

bool ValidateCommandArity(CommandType type, std::size_t argc) {
  switch (type) {
    case CommandType::kGet:
    case CommandType::kIncr:
    case CommandType::kDecr:
    case CommandType::kStrlen:
    case CommandType::kKeys:
      return argc == 1;
    case CommandType::kSet:
    case CommandType::kSetNx:
    case CommandType::kAppend:
      return argc == 2;
    case CommandType::kDel:
    case CommandType::kExists:
    case CommandType::kMGet:
    case CommandType::kCluster:
      return argc >= 1;
    case CommandType::kMSet:
      return argc >= 2 && (argc % 2 == 0);
    case CommandType::kPing:
    case CommandType::kInfo:
      return argc <= 1;
    case CommandType::kAuth:
      return argc == 1 || argc == 2;
    case CommandType::kDbSize:
    case CommandType::kFlushDb:
    case CommandType::kReadOnly:
    case CommandType::kReadWrite:
    case CommandType::kQuit:
      return argc == 0;
    case CommandType::kCommand:
      return true;
    case CommandType::kUnknown:
      return false;
  }
  return false;
}

}  // namespace

ParseResult Parser::ParseOne(std::string_view input) {
  if (input.empty()) {
    return {ParseStatus::kIncomplete, {}, 0, {}};
  }
  if (input[0] == '*') {
    return ParseMultibulk(input);
  }
  return ParseInline(input);
}

std::string EncodeSimpleString(std::string_view value) {
  std::string out;
  out.reserve(value.size() + 3);
  out.push_back('+');
  out.append(value);
  out.append("\r\n");
  return out;
}

std::string EncodeError(std::string_view message) {
  std::string out;
  out.reserve(message.size() + 3);
  out.push_back('-');
  out.append(message);
  out.append("\r\n");
  return out;
}

std::string EncodeInteger(std::int64_t value) {
  return ":" + std::to_string(value) + "\r\n";
}

std::string EncodeBulkString(std::string_view value) {
  std::string out;
  const std::string len = std::to_string(value.size());
  out.reserve(1 + len.size() + 2 + value.size() + 2);
  out.push_back('$');
  out.append(len);
  out.append("\r\n");
  out.append(value);
  out.append("\r\n");
  return out;
}

std::string EncodeNullBulkString() {
  return "$-1\r\n";
}

std::string EncodeEmptyArray() {
  return "*0\r\n";
}

std::string EncodeBulkArray(std::span<const std::string> items) {
  std::string out = "*" + std::to_string(items.size()) + "\r\n";
  for (const auto& item : items) {
    out.append(EncodeBulkString(item));
  }
  return out;
}

std::string EncodeOptionalBulkArray(std::span<const std::optional<std::string>> items) {
  std::string out = "*" + std::to_string(items.size()) + "\r\n";
  for (const auto& item : items) {
    out.append(item ? EncodeBulkString(*item) : EncodeNullBulkString());
  }
  return out;
}

ParsedCommand ToCommand(std::vector<std::string> tokens) {
  if (tokens.empty()) {
    return {std::nullopt, EncodeError("ERR empty command")};
  }

  const std::string name = ToUpperAscii(tokens[0]);
  Command cmd;
  cmd.raw_name = name;
  cmd.args.reserve(tokens.size() - 1);
  for (std::size_t i = 1; i < tokens.size(); ++i) {
    cmd.args.push_back(std::move(tokens[i]));
  }

  struct CommandEntry {
    std::string_view name;
    CommandType type;
  };
  static constexpr CommandEntry kTable[] = {
      {"GET", CommandType::kGet},
      {"SET", CommandType::kSet},
      {"DEL", CommandType::kDel},
      {"EXISTS", CommandType::kExists},
      {"PING", CommandType::kPing},
      {"COMMAND", CommandType::kCommand},
      {"MGET", CommandType::kMGet},
      {"MSET", CommandType::kMSet},
      {"SETNX", CommandType::kSetNx},
      {"APPEND", CommandType::kAppend},
      {"INCR", CommandType::kIncr},
      {"DECR", CommandType::kDecr},
      {"STRLEN", CommandType::kStrlen},
      {"DBSIZE", CommandType::kDbSize},
      {"KEYS", CommandType::kKeys},
      {"FLUSHDB", CommandType::kFlushDb},
      {"FLUSHALL", CommandType::kFlushDb},
      {"AUTH", CommandType::kAuth},
      {"INFO", CommandType::kInfo},
      {"CLUSTER", CommandType::kCluster},
      {"READONLY", CommandType::kReadOnly},
      {"READWRITE", CommandType::kReadWrite},
      {"QUIT", CommandType::kQuit},
  };

  for (const auto& entry : kTable) {
    if (name == entry.name) {
      cmd.type = entry.type;
      if (!ValidateCommandArity(cmd.type, cmd.args.size())) {
        return {std::nullopt,
                EncodeError("ERR wrong number of arguments for '" + name + "' command")};
      }
      return {std::move(cmd), {}};
    }
  }

  return {std::nullopt, EncodeError("ERR unknown command '" + name + "'")};
}

std::string EncodeMutation(const Command& cmd) {
  std::string out;
  out.push_back(static_cast<char>(cmd.type));
  codec::AppendUint32(out, static_cast<std::uint32_t>(cmd.args.size()));
  for (const auto& arg : cmd.args) {
    codec::AppendBytes(out, arg);
  }
  return out;
}

std::optional<Command> DecodeMutation(std::string_view bytes) {
  if (bytes.empty()) {
    return std::nullopt;
  }
  Command cmd;
  cmd.type = static_cast<CommandType>(static_cast<unsigned char>(bytes[0]));
  if (!cmd.IsMutation()) {
    return std::nullopt;
  }
  bytes.remove_prefix(1);

  std::uint32_t argc = 0;
  if (!codec::ReadUint32(bytes, argc) || argc > Parser::kMaxArrayArgs) {
    return std::nullopt;
  }
  cmd.args.reserve(argc);
  for (std::uint32_t i = 0; i < argc; ++i) {
    std::string arg;
    if (!codec::ReadBytes(bytes, arg)) {
      return std::nullopt;
    }
    cmd.args.push_back(std::move(arg));
  }
  if (!bytes.empty() || !ValidateCommandArity(cmd.type, cmd.args.size())) {
    return std::nullopt;
  }
  return cmd;
}

}  // namespace flashkv::resp
