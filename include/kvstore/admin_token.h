#pragma once

#include <cstddef>
#include <filesystem>
#include <optional>
#include <string>
#include <string_view>

namespace kvstore {

inline constexpr std::size_t kMaxAdminTokenBytes = 256;

// Reads the admin token from `path`: a regular file not accessible by "others" (mode & 0007 == 0),
// whose content, after stripping trailing CR/LF, is 1..kMaxAdminTokenBytes printable ASCII bytes
// without spaces. Returns nullopt and sets `error` otherwise. The token is never put in `error`.
std::optional<std::string> LoadAdminToken(const std::filesystem::path& path, std::string& error);

// Constant-time comparison: the time depends on expected.size() only, never on where the strings
// differ.
bool TokenMatches(std::string_view expected, std::string_view given);

}  // namespace kvstore
