#pragma once

#include "common/codec.hpp"

#include <cstdint>
#include <string>
#include <string_view>

namespace flashkv::net {

enum class FrameStatus {
  kOk,
  kIncomplete,
  kTooLarge,
};

constexpr std::uint32_t kMaxFrameBytes = 64U * 1024U * 1024U;

inline std::string EncodeFrame(std::string_view payload) {
  std::string out;
  out.reserve(4 + payload.size());
  codec::AppendBytes(out, payload);
  return out;
}

inline FrameStatus TryDecodeFrame(std::string_view input,
                                  std::string_view& payload,
                                  std::size_t& consumed) {
  if (input.size() < 4) {
    return FrameStatus::kIncomplete;
  }
  std::string_view cursor = input;
  std::uint32_t len = 0;
  codec::ReadUint32(cursor, len);
  if (len > kMaxFrameBytes) {
    return FrameStatus::kTooLarge;
  }
  if (cursor.size() < len) {
    return FrameStatus::kIncomplete;
  }
  payload = cursor.substr(0, len);
  consumed = 4 + len;
  return FrameStatus::kOk;
}

}  // namespace flashkv::net
