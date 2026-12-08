#pragma once

#include <array>
#include <cstdint>
#include <string_view>

namespace flashkv::crc32 {

inline constexpr std::array<std::uint32_t, 256> MakeTable() {
  std::array<std::uint32_t, 256> table{};
  for (std::uint32_t i = 0; i < 256; ++i) {
    std::uint32_t c = i;
    for (int k = 0; k < 8; ++k) {
      c = (c & 1U) ? (0xEDB88320U ^ (c >> 1U)) : (c >> 1U);
    }
    table[i] = c;
  }
  return table;
}

inline constexpr auto kTable = MakeTable();

inline std::uint32_t Compute(std::string_view data, std::uint32_t seed = 0) noexcept {
  std::uint32_t crc = ~seed;
  for (unsigned char ch : data) {
    crc = kTable[(crc ^ ch) & 0xFFU] ^ (crc >> 8U);
  }
  return ~crc;
}

}  // namespace flashkv::crc32
