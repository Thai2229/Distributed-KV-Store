#pragma once

#include <cstddef>
#include <filesystem>
#include <optional>
#include <string>
#include <string_view>

namespace kvstore {

inline constexpr std::size_t kMaxAdminTokenBytes = 256;

// Reads the admin token from `path`: opened once with O_NOFOLLOW (no symlink), a regular file owned
// by the effective user or root with mode & 0027 == 0 (no group write, nothing for others), at most
// 1 KiB, whose content, after stripping trailing CR/LF, is 1..kMaxAdminTokenBytes printable ASCII
// bytes without spaces. Returns nullopt and sets `error` otherwise. The token is never put in
// `error`.
std::optional<std::string> LoadAdminToken(const std::filesystem::path& path, std::string& error);

// Constant-time comparison: the time depends on expected.size() only, never on where the strings
// differ.
bool TokenMatches(std::string_view expected, std::string_view given);

}  // namespace kvstore
