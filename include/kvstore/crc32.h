#pragma once

#include <cstdint>
#include <string_view>

namespace kvstore {

// Bitwise CRC32 (IEEE, reflected). shortcut: no lookup table, upgrade if replay speed matters.
inline std::uint32_t Crc32(std::string_view data) {
  std::uint32_t crc = 0xFFFFFFFFu;
  for (unsigned char c : data) {
    crc ^= c;
    for (int i = 0; i < 8; ++i) {
      crc = (crc >> 1) ^ (0xEDB88320u & (0u - (crc & 1u)));
    }
  }
  return ~crc;
}

}  // namespace kvstore
