#include <gtest/gtest.h>

#include <atomic>
#include <filesystem>
#include <fstream>
#include <string>
#include <unistd.h>

#include "kvstore/admin_token.h"

namespace fs = std::filesystem;
using kvstore::LoadAdminToken;
using kvstore::TokenMatches;

namespace {

class AdminTokenFileTest : public ::testing::Test {
 protected:
  void SetUp() override {
    static std::atomic<int> counter{0};
    dir_ = fs::temp_directory_path() /
           ("kvstore_token_" + std::to_string(getpid()) + "_" + std::to_string(counter++));
    fs::create_directories(dir_);
  }
  void TearDown() override { fs::remove_all(dir_); }
  fs::path Write(const std::string& content, fs::perms perms = fs::perms::owner_read |
                                                                  fs::perms::owner_write) {
    fs::path path = dir_ / "token";
    {
      std::ofstream out(path, std::ios::binary | std::ios::trunc);
      out << content;
    }
    fs::permissions(path, perms, fs::perm_options::replace);
    return path;
  }
  fs::path dir_;
};

TEST_F(AdminTokenFileTest, ReadsTheTokenAndStripsTrailingNewlines) {
  std::string error;
  EXPECT_EQ(LoadAdminToken(Write("abc-123_XYZ"), error), "abc-123_XYZ");
  EXPECT_EQ(LoadAdminToken(Write("abc\n"), error), "abc");
  EXPECT_EQ(LoadAdminToken(Write("abc\r\n"), error), "abc");
  EXPECT_EQ(LoadAdminToken(Write("abc\n\n\n"), error), "abc");
  EXPECT_EQ(LoadAdminToken(Write(std::string(kvstore::kMaxAdminTokenBytes, 'a') + "\n"), error),
            std::string(kvstore::kMaxAdminTokenBytes, 'a'));
  EXPECT_EQ(LoadAdminToken(Write("tok", fs::perms::owner_read | fs::perms::group_read), error),
            "tok");  // group access is the operator's choice, world access is not
}

TEST_F(AdminTokenFileTest, RejectsBadFilesWithAnErrorThatNeverContainsTheToken) {
  struct Case {
    std::string name;
    fs::path path;
  };
  const std::vector<Case> bad = {
      {"missing", dir_ / "nope"},
      {"empty", Write("")},
      {"newline only", Write("\r\n")},
      {"too long", Write(std::string(kvstore::kMaxAdminTokenBytes + 1, 'a'))},
      {"space", Write("two words")},
      {"tab", Write("a\tb")},
      {"inner newline", Write("a\nb")},
      {"control", Write("a\x7f")},
      {"high bit", Write("a\xff")},
      {"nul", Write(std::string("a\0b", 3))},
      {"world readable", Write("secret-in-a-bad-file", fs::perms::owner_read | fs::perms::others_read)},
      {"world executable", Write("secret-in-a-bad-file", fs::perms::owner_read | fs::perms::others_exec)},
      {"directory", dir_},
  };
  for (const Case& test : bad) {
    std::string error;
    EXPECT_FALSE(LoadAdminToken(test.path, error).has_value()) << test.name;
    EXPECT_FALSE(error.empty()) << test.name;
    EXPECT_EQ(error.find("secret-in-a-bad-file"), std::string::npos) << test.name;
  }
}

TEST(TokenMatchesTest, ComparesWholeStringsOnly) {
  EXPECT_TRUE(TokenMatches("abc", "abc"));
  EXPECT_FALSE(TokenMatches("abc", "abd"));
  EXPECT_FALSE(TokenMatches("abc", "ab"));
  EXPECT_FALSE(TokenMatches("abc", "abcd"));
  EXPECT_FALSE(TokenMatches("abc", ""));
  EXPECT_FALSE(TokenMatches("abc", std::string("abc\0", 4)));
  EXPECT_FALSE(TokenMatches("", "abc"));
  EXPECT_FALSE(TokenMatches("", ""));  // an empty token never authenticates
  EXPECT_FALSE(TokenMatches("abc", std::string(100000, 'a')));
}

}  // namespace
