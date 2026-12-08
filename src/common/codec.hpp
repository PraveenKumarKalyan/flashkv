#pragma once

#include <cstdint>
#include <string>
#include <string_view>

namespace flashkv::codec {

inline void AppendUint32(std::string& dst, std::uint32_t v) {
  const char bytes[4] = {
      static_cast<char>(v & 0xFF),
      static_cast<char>((v >> 8) & 0xFF),
      static_cast<char>((v >> 16) & 0xFF),
      static_cast<char>((v >> 24) & 0xFF),
  };
  dst.append(bytes, 4);
}

inline void AppendUint64(std::string& dst, std::uint64_t v) {
  for (int shift = 0; shift < 64; shift += 8) {
    dst.push_back(static_cast<char>((v >> shift) & 0xFF));
  }
}

inline void AppendBytes(std::string& dst, std::string_view data) {
  AppendUint32(dst, static_cast<std::uint32_t>(data.size()));
  dst.append(data);
}

inline bool ReadUint32(std::string_view& src, std::uint32_t& out) {
  if (src.size() < 4) {
    return false;
  }
  out = static_cast<std::uint32_t>(static_cast<unsigned char>(src[0])) |
        (static_cast<std::uint32_t>(static_cast<unsigned char>(src[1])) << 8) |
        (static_cast<std::uint32_t>(static_cast<unsigned char>(src[2])) << 16) |
        (static_cast<std::uint32_t>(static_cast<unsigned char>(src[3])) << 24);
  src.remove_prefix(4);
  return true;
}

inline bool ReadUint64(std::string_view& src, std::uint64_t& out) {
  if (src.size() < 8) {
    return false;
  }
  out = 0;
  for (int i = 0; i < 8; ++i) {
    out |= static_cast<std::uint64_t>(static_cast<unsigned char>(src[i])) << (8 * i);
  }
  src.remove_prefix(8);
  return true;
}

inline bool ReadBytes(std::string_view& src, std::string& out) {
  std::uint32_t len = 0;
  if (!ReadUint32(src, len) || src.size() < len) {
    return false;
  }
  out.assign(src.substr(0, len));
  src.remove_prefix(len);
  return true;
}

}  // namespace flashkv::codec
