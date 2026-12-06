#include "kvstore/admin_token.h"

namespace kvstore {

std::optional<std::string> LoadAdminToken(const std::filesystem::path&, std::string& error) {
  error = "not implemented";
  return std::nullopt;
}

bool TokenMatches(std::string_view, std::string_view) { return false; }

}  // namespace kvstore
