#include "resp/resp.hpp"

#include <gtest/gtest.h>

#include <string>

namespace {

TEST(RespParserTest, ParsesMultibulkSetGetPipelined) {
  const std::string wire =
      "*3\r\n$3\r\nset\r\n$3\r\nfoo\r\n$3\r\nbar\r\n"
      "*2\r\n$3\r\nGET\r\n$3\r\nfoo\r\n";

  const auto r1 = flashkv::resp::Parser::ParseOne(wire);
  ASSERT_EQ(r1.status, flashkv::resp::ParseStatus::kOk);
  ASSERT_EQ(r1.args.size(), 3u);
  EXPECT_EQ(r1.args[0], "set");
  EXPECT_EQ(r1.args[1], "foo");
  EXPECT_EQ(r1.args[2], "bar");

  const auto c1 = flashkv::resp::ToCommand(r1.args);
  ASSERT_TRUE(c1.cmd.has_value());
  EXPECT_EQ(c1.cmd->type, flashkv::resp::CommandType::kSet);
  EXPECT_TRUE(c1.cmd->IsMutation());

  const auto r2 = flashkv::resp::Parser::ParseOne(std::string_view(wire).substr(r1.consumed));
  ASSERT_EQ(r2.status, flashkv::resp::ParseStatus::kOk);
  ASSERT_EQ(r2.args.size(), 2u);
  EXPECT_EQ(r2.args[0], "GET");
  EXPECT_EQ(r2.args[1], "foo");
  EXPECT_EQ(r1.consumed + r2.consumed, wire.size());
}

TEST(RespParserTest, HandlesArbitraryChunkSplitsAndBinaryValues) {
  std::string binary_val("a\0b\r\nc", 6);
  const std::string wire =
      "*3\r\n$3\r\nSET\r\n$3\r\nkey\r\n$6\r\n" + binary_val + "\r\n";

  for (std::size_t len = 0; len < wire.size(); ++len) {
    const auto partial = flashkv::resp::Parser::ParseOne(std::string_view(wire).substr(0, len));
    EXPECT_EQ(partial.status, flashkv::resp::ParseStatus::kIncomplete) << "at len=" << len;
  }

  const auto full = flashkv::resp::Parser::ParseOne(wire);
  ASSERT_EQ(full.status, flashkv::resp::ParseStatus::kOk);
  EXPECT_EQ(full.args[2], binary_val);
}

TEST(RespParserTest, ParsesInlineCommands) {
  const auto r = flashkv::resp::Parser::ParseOne("PING hello\r\n");
  ASSERT_EQ(r.status, flashkv::resp::ParseStatus::kOk);
  ASSERT_EQ(r.args.size(), 2u);
  const auto cmd = flashkv::resp::ToCommand(r.args);
  ASSERT_TRUE(cmd.cmd.has_value());
  EXPECT_EQ(cmd.cmd->type, flashkv::resp::CommandType::kPing);
  EXPECT_EQ(cmd.cmd->args[0], "hello");
}

TEST(RespParserTest, RejectsMalformedWireAndArityErrors) {
  EXPECT_EQ(flashkv::resp::Parser::ParseOne("*0\r\n").status, flashkv::resp::ParseStatus::kError);
  EXPECT_EQ(flashkv::resp::Parser::ParseOne("*1\r\n:123\r\n").status,
            flashkv::resp::ParseStatus::kError);
  EXPECT_EQ(flashkv::resp::Parser::ParseOne("*1\r\n$2\r\nabXX").status,
            flashkv::resp::ParseStatus::kError);

  const auto bad_get = flashkv::resp::ToCommand({"GET"});
  EXPECT_FALSE(bad_get.cmd.has_value());
  EXPECT_EQ(bad_get.error_reply.front(), '-');

  const auto flush = flashkv::resp::ToCommand({"FLUSHALL"});
  ASSERT_TRUE(flush.cmd.has_value());
  EXPECT_EQ(flush.cmd->type, flashkv::resp::CommandType::kFlushDb);

  const auto unknown = flashkv::resp::ToCommand({"NO_SUCH_CMD"});
  EXPECT_FALSE(unknown.cmd.has_value());
  EXPECT_EQ(unknown.error_reply, "-ERR unknown command 'NO_SUCH_CMD'\r\n");
}

TEST(RespMutationCodecTest, RoundTripsSetAndDel) {
  flashkv::resp::Command set_cmd{
      flashkv::resp::CommandType::kSet, "SET", {"k1", std::string("v\0x", 3)}};
  const std::string encoded = flashkv::resp::EncodeMutation(set_cmd);
  const auto decoded = flashkv::resp::DecodeMutation(encoded);
  ASSERT_TRUE(decoded.has_value());
  EXPECT_EQ(decoded->type, flashkv::resp::CommandType::kSet);
  EXPECT_EQ(decoded->args, set_cmd.args);

  flashkv::resp::Command del_cmd{flashkv::resp::CommandType::kDel, "DEL", {"k1", "k2"}};
  const auto decoded_del = flashkv::resp::DecodeMutation(flashkv::resp::EncodeMutation(del_cmd));
  ASSERT_TRUE(decoded_del.has_value());
  EXPECT_EQ(decoded_del->type, flashkv::resp::CommandType::kDel);
  EXPECT_EQ(decoded_del->args, del_cmd.args);
}

}  // namespace
