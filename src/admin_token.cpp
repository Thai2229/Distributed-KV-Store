#include "kvstore/admin_token.h"

#include <fstream>
#include <iterator>
#include <system_error>

namespace kvstore {

std::optional<std::string> LoadAdminToken(const std::filesystem::path& path, std::string& error) {
  namespace fs = std::filesystem;
  std::error_code ec;
  fs::file_status status = fs::status(path, ec);
  if (ec || !fs::is_regular_file(status)) {
    error = "cannot use " + path.string() + ": not a readable regular file";
    return std::nullopt;
  }
  if ((status.permissions() & fs::perms::others_all) != fs::perms::none) {
    error = path.string() + " is accessible by others: chmod o-rwx (0600 or 0640)";
    return std::nullopt;
  }
  if (fs::file_size(path, ec) > 4 * kMaxAdminTokenBytes || ec) {
    error = path.string() + " is too large for a token";
    return std::nullopt;
  }
  std::ifstream in(path, std::ios::binary);
  std::string token(std::istreambuf_iterator<char>(in), std::istreambuf_iterator<char>{});
  if (!in.eof() && in.fail()) {
    error = "cannot read " + path.string();
    return std::nullopt;
  }
  while (!token.empty() && (token.back() == '\n' || token.back() == '\r')) {
    token.pop_back();
  }
  bool printable = true;
  for (unsigned char c : token) {
    printable = printable && c > 0x20 && c < 0x7f;
  }
  if (token.empty() || token.size() > kMaxAdminTokenBytes || !printable) {
    error = path.string() + " must hold 1.." + std::to_string(kMaxAdminTokenBytes) +
            " printable ASCII characters without spaces (a trailing newline is stripped)";
    return std::nullopt;
  }
  return token;
}

bool TokenMatches(std::string_view expected, std::string_view given) {
  std::size_t diff = expected.size() ^ given.size();
  for (std::size_t i = 0; i < expected.size(); ++i) {
    unsigned char other = 0;
    if (i < given.size()) {
      other = static_cast<unsigned char>(given[i]);
    }
    diff |= static_cast<unsigned char>(expected[i]) ^ other;
  }
  return !expected.empty() && diff == 0;
}

}  // namespace kvstore
