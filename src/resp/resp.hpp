#pragma once

#include <cstdint>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <vector>

namespace flashkv::resp {

enum class ParseStatus {
  kOk,
  kIncomplete,
  kError,
};

struct ParseResult {
  ParseStatus status{ParseStatus::kIncomplete};
  std::vector<std::string> args;
  std::size_t consumed{0};
  std::string error;
};

// Incremental RESP2 parser supporting multibulk arrays (*N\r\n$len\r\n...\r\n)
// and inline commands (e.g. "PING\r\n").
class Parser {
 public:
  static constexpr std::size_t kMaxBulkSize = 64ULL * 1024ULL * 1024ULL;  // 64 MiB
  static constexpr std::size_t kMaxArrayArgs = 4096;

  static ParseResult ParseOne(std::string_view input);
};

// RESP2 wire encoding helpers.
std::string EncodeSimpleString(std::string_view value);
std::string EncodeError(std::string_view message);
std::string EncodeInteger(std::int64_t value);
std::string EncodeBulkString(std::string_view value);
std::string EncodeNullBulkString();
std::string EncodeEmptyArray();
std::string EncodeBulkArray(std::span<const std::string> items);
std::string EncodeOptionalBulkArray(std::span<const std::optional<std::string>> items);

enum class CommandType : std::uint8_t {
  kGet = 1,
  kSet = 2,
  kDel = 3,
  kExists = 4,
  kPing = 5,
  kCommand = 6,
  kMGet = 7,
  kMSet = 8,
  kSetNx = 9,
  kAppend = 10,
  kIncr = 11,
  kDecr = 12,
  kStrlen = 13,
  kDbSize = 14,
  kKeys = 15,
  kFlushDb = 16,
  kAuth = 17,
  kInfo = 18,
  kCluster = 19,
  kReadOnly = 20,
  kReadWrite = 21,
  kQuit = 22,
  kUnknown = 255,
};

struct Command {
  CommandType type{CommandType::kUnknown};
  std::string raw_name;
  std::vector<std::string> args;

  bool IsMutation() const {
    return type == CommandType::kSet || type == CommandType::kDel ||
           type == CommandType::kMSet || type == CommandType::kSetNx ||
           type == CommandType::kAppend || type == CommandType::kIncr ||
           type == CommandType::kDecr || type == CommandType::kFlushDb;
  }

  bool IsRead() const {
    return type == CommandType::kGet || type == CommandType::kExists ||
           type == CommandType::kMGet || type == CommandType::kStrlen ||
           type == CommandType::kDbSize || type == CommandType::kKeys;
  }

  bool IsKeyScoped() const {
    return type == CommandType::kGet || type == CommandType::kSet ||
           type == CommandType::kSetNx || type == CommandType::kAppend ||
           type == CommandType::kIncr || type == CommandType::kDecr ||
           type == CommandType::kStrlen || type == CommandType::kDel ||
           type == CommandType::kExists || type == CommandType::kMGet ||
           type == CommandType::kMSet;
  }
};

struct ParsedCommand {
  std::optional<Command> cmd;
  std::string error_reply;
};

ParsedCommand ToCommand(std::vector<std::string> tokens);

// Compact binary codec for Raft log entries (all replicated KV mutations).
std::string EncodeMutation(const Command& cmd);
std::optional<Command> DecodeMutation(std::string_view bytes);

}  // namespace flashkv::resp
