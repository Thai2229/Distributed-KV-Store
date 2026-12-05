#pragma once

#include <cstdint>
#include <string_view>

namespace kvstore {

// Bitwise CRC32 (IEEE, reflected). shortcut: no lookup table, upgrade if replay speed matters.
// Pass a previous result as `prev` to continue over more data: Crc32(b, Crc32(a)) == Crc32(a + b).
inline std::uint32_t Crc32(std::string_view data, std::uint32_t prev = 0) {
  std::uint32_t crc = ~prev;
  for (unsigned char c : data) {
    crc ^= c;
    for (int i = 0; i < 8; ++i) {
      crc = (crc >> 1) ^ (0xEDB88320u & (0u - (crc & 1u)));
    }
  }
  return ~crc;
}

}  // namespace kvstore
