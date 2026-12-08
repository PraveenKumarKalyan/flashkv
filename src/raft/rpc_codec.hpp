#pragma once

#include "raft/types.hpp"

#include <optional>
#include <string>
#include <string_view>

namespace flashkv::raft {

std::string EncodeRpc(const RpcMessage& msg);
std::optional<RpcMessage> DecodeRpc(std::string_view bytes);

std::string EncodeConfChange(const ConfChange& cc);
std::optional<ConfChange> DecodeConfChange(std::string_view bytes);

}  // namespace flashkv::raft
