#include "kvstore/admin_token.h"

#include <fcntl.h>
#include <sys/stat.h>
#include <unistd.h>

#include <cerrno>
#include <cstring>

namespace kvstore {

namespace {
constexpr std::size_t kMaxTokenFileBytes = 1024;
}  // namespace

std::optional<std::string> LoadAdminToken(const std::filesystem::path& path, std::string& error) {
  // One fd for every check and the read, so the file cannot be swapped in between. O_NOFOLLOW
  // refuses a symlink as the last component.
  int fd = open(path.c_str(), O_RDONLY | O_NOFOLLOW | O_CLOEXEC);
  if (fd < 0) {
    error =
        "cannot open " + path.string() + ": " + std::strerror(errno) + " (a symlink is refused)";
    return std::nullopt;
  }
  struct stat info {};
  if (fstat(fd, &info) != 0 || !S_ISREG(info.st_mode)) {
    close(fd);
    error = path.string() + " is not a regular file";
    return std::nullopt;
  }
  if ((info.st_uid != geteuid() && info.st_uid != 0) || (info.st_mode & 0027) != 0) {
    close(fd);
    error = path.string() +
            " must be owned by the server's user or root, not writable by its group and not "
            "accessible by others (use mode 0400 or 0440)";
    return std::nullopt;
  }
  std::string token(kMaxTokenFileBytes + 1, '\0');
  ssize_t got = 0;
  std::size_t total = 0;
  while (total < token.size() && (got = read(fd, token.data() + total, token.size() - total)) > 0) {
    total += static_cast<std::size_t>(got);
  }
  close(fd);
  if (got < 0 || total > kMaxTokenFileBytes) {
    error = "cannot read " + path.string() + " or it is larger than " +
            std::to_string(kMaxTokenFileBytes) + " bytes";
    return std::nullopt;
  }
  token.resize(total);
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
