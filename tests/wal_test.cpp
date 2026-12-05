#include "kvstore/wal.h"

#include <gtest/gtest.h>
#include <unistd.h>

#include <filesystem>
#include <fstream>
#include <iterator>
#include <set>
#include <stdexcept>
#include <string>
#include <thread>
#include <vector>

using kvstore::Wal;
using Records = std::vector<std::string>;

class WalTest : public ::testing::Test {
 protected:
  void SetUp() override {
    path_ = std::filesystem::temp_directory_path() /
            ("kvstore_wal_" + std::to_string(getpid()) + "_" +
             ::testing::UnitTest::GetInstance()->current_test_info()->name());
    std::filesystem::remove(path_);
  }
  void TearDown() override {
    std::filesystem::permissions(path_.parent_path() / (path_.filename().string() + "_dir"),
                                 std::filesystem::perms::owner_all,
                                 std::filesystem::perm_options::add, ignored_);
    std::filesystem::remove_all(path_.parent_path() / (path_.filename().string() + "_dir"));
    std::filesystem::remove_all(path_.string() + ".tmp");
    std::filesystem::remove(path_.string() + ".victim");
    std::filesystem::remove(path_);
  }

  std::error_code ignored_;

  std::filesystem::path path_;
};

TEST_F(WalTest, AppendThenReplayReturnsRecordsInOrder) {
  Wal wal(path_);
  wal.Append("one");
  wal.Append("two");
  wal.Append("three");
  EXPECT_EQ(wal.Replay(), (Records{"one", "two", "three"}));
}

TEST_F(WalTest, EmptyFileReplaysEmpty) {
  Wal wal(path_);
  EXPECT_TRUE(wal.Replay().empty());
}

TEST_F(WalTest, EmptyRecordRoundTrips) {
  Wal wal(path_);
  wal.Append("");
  wal.Append("x");
  EXPECT_EQ(wal.Replay(), (Records{"", "x"}));
}

TEST_F(WalTest, ReopenReplaysPriorRecords) {
  {
    Wal wal(path_);
    wal.Append("a");
    wal.Append("b");
  }
  Wal wal(path_);
  EXPECT_EQ(wal.Replay(), (Records{"a", "b"}));
}

TEST_F(WalTest, TornTailDroppedAndFileTruncated) {
  {
    Wal wal(path_);
    wal.Append("aaa");
    wal.Append("bbb");
    wal.Append("ccc");
  }
  // Each record is 8 header bytes + 3 payload bytes; cut one byte off the last.
  std::filesystem::resize_file(path_, 3 * 11 - 1);
  Wal wal(path_);
  EXPECT_EQ(wal.Replay(), (Records{"aaa", "bbb"}));
  EXPECT_EQ(std::filesystem::file_size(path_), 2u * 11);
  wal.Append("ddd");
  EXPECT_EQ(wal.Replay(), (Records{"aaa", "bbb", "ddd"}));
}

TEST_F(WalTest, CrcMismatchStopsReplayAndDropsEverythingAfter) {
  {
    Wal wal(path_);
    wal.Append("aaa");
    wal.Append("bbb");
    wal.Append("ccc");
  }
  {
    // First payload byte of the middle record.
    std::fstream f(path_, std::ios::in | std::ios::out | std::ios::binary);
    f.seekp(11 + 8);
    f.put('X');
  }
  Wal wal(path_);
  EXPECT_EQ(wal.Replay(), (Records{"aaa"}));
  EXPECT_EQ(std::filesystem::file_size(path_), 11u);
}

TEST_F(WalTest, LargeRecordRoundTrips) {
  std::string big(1 << 20, 'z');
  big[12345] = 'q';
  Wal wal(path_);
  wal.Append(big);
  EXPECT_EQ(wal.Replay(), (Records{big}));
}

TEST_F(WalTest, ConcurrentAppendsStayIntact) {
  Wal wal(path_);
  std::vector<std::thread> threads;
  threads.reserve(8);
  for (int t = 0; t < 8; ++t) {
    threads.emplace_back([&wal, t] {
      for (int i = 0; i < 100; ++i) {
        wal.Append("t" + std::to_string(t) + "-" + std::to_string(i));
      }
    });
  }
  for (auto& th : threads) {
    th.join();
  }
  Records got = wal.Replay();
  EXPECT_EQ(got.size(), 800u);
  EXPECT_EQ(std::set<std::string>(got.begin(), got.end()).size(), 800u);
}

TEST_F(WalTest, OversizeRecordThrowsAndWalStaysUsable) {
  Wal wal(path_);
  EXPECT_THROW(wal.Append(std::string((64u << 20) + 1, 'x')), std::runtime_error);
  wal.Append("ok");
  EXPECT_EQ(wal.Replay(), (Records{"ok"}));
}

TEST_F(WalTest, HeaderLengthOverCapIsBadTail) {
  {
    Wal wal(path_);
    wal.Append("good");
  }
  {
    std::ofstream f(path_, std::ios::binary | std::ios::app);
    const std::array<unsigned char, 8> header = {0xFF, 0xFF, 0xFF, 0xFF, 0, 0, 0, 0};
    f.write(reinterpret_cast<const char*>(header.data()), header.size());
  }
  Wal wal(path_);
  EXPECT_EQ(wal.Replay(), (Records{"good"}));
  EXPECT_EQ(std::filesystem::file_size(path_), 12u);
}

TEST_F(WalTest, OpenSymlinkThrows) {
  std::filesystem::path target = path_.string() + "_target";
  std::ofstream(target).put('x');
  std::filesystem::create_symlink(target, path_);
  EXPECT_THROW(Wal{path_}, std::runtime_error);
  std::filesystem::remove(path_);
  std::filesystem::remove(target);
}

TEST_F(WalTest, OpenDirectoryThrows) {
  std::filesystem::create_directory(path_);
  EXPECT_THROW(Wal{path_}, std::runtime_error);
}

TEST_F(WalTest, RewriteReplacesContentsExactly) {
  Wal wal(path_);
  wal.Append("a");
  wal.Append("b");
  wal.Append("c");
  wal.Rewrite({"x", "", "y"});
  EXPECT_EQ(wal.Replay(), (Records{"x", "", "y"}));
  Wal reopened(path_);
  EXPECT_EQ(reopened.Replay(), (Records{"x", "", "y"}));
}

TEST_F(WalTest, RewriteWithNoRecordsEmptiesTheLog) {
  Wal wal(path_);
  wal.Append("a");
  wal.Rewrite({});
  EXPECT_TRUE(wal.Replay().empty());
  wal.Append("after");
  EXPECT_EQ(wal.Replay(), (Records{"after"}));
}

TEST_F(WalTest, AppendAfterRewriteLandsInNewFile) {
  Wal wal(path_);
  wal.Append("old1");
  wal.Append("old2");
  wal.Rewrite({"new"});
  wal.Append("z1");
  wal.Append("z2");
  EXPECT_EQ(wal.Replay(), (Records{"new", "z1", "z2"}));
  Wal reopened(path_);
  EXPECT_EQ(reopened.Replay(), (Records{"new", "z1", "z2"}));
  EXPECT_FALSE(std::filesystem::exists(path_.string() + ".tmp"));
}

TEST_F(WalTest, RewriteTwiceKeepsOnlyLatest) {
  Wal wal(path_);
  wal.Append("a");
  wal.Rewrite({"b"});
  wal.Rewrite({"c", "d"});
  wal.Append("e");
  EXPECT_EQ(wal.Replay(), (Records{"c", "d", "e"}));
}

TEST_F(WalTest, RewriteDoesNotReuseLeftoverTmpFile) {
  {
    std::ofstream tmp(path_.string() + ".tmp");
    tmp << "garbage that is not a valid record stream";
  }
  Wal wal(path_);
  wal.Append("old");
  wal.Rewrite({"new"});
  EXPECT_EQ(wal.Replay(), (Records{"new"}));
  EXPECT_FALSE(std::filesystem::exists(path_.string() + ".tmp"));
}

TEST_F(WalTest, RewriteDoesNotWriteThroughHardlinkedTmp) {
  std::string victim = path_.string() + ".victim";
  {
    std::ofstream out(victim);
    out << "precious";
  }
  std::filesystem::create_hard_link(victim, path_.string() + ".tmp");
  Wal wal(path_);
  wal.Append("old");
  wal.Rewrite({"new"});
  EXPECT_EQ(wal.Replay(), (Records{"new"}));
  std::ifstream in(victim);
  std::string content((std::istreambuf_iterator<char>(in)), std::istreambuf_iterator<char>());
  EXPECT_EQ(content, "precious");
}

TEST_F(WalTest, RewriteFailureBeforeRenameLeavesOldFileAndWalUsable) {
  Wal wal(path_);
  wal.Append("a");
  wal.Append("b");
  // A non-empty directory squats on the tmp name, so creating the tmp file must fail.
  std::filesystem::create_directories(path_.string() + ".tmp/sub");
  EXPECT_THROW(wal.Rewrite({"x"}), std::runtime_error);
  EXPECT_EQ(wal.Replay(), (Records{"a", "b"}));
  wal.Append("c");
  EXPECT_EQ(wal.Replay(), (Records{"a", "b", "c"}));
  std::filesystem::remove_all(path_.string() + ".tmp");
  wal.Rewrite({"x"});
  EXPECT_EQ(wal.Replay(), (Records{"x"}));
  wal.Append("y");
  EXPECT_EQ(wal.Replay(), (Records{"x", "y"}));
}

TEST_F(WalTest, RewriteInUnwritableDirectoryLeavesOldFileAndWalUsable) {
  if (geteuid() == 0) {
    GTEST_SKIP() << "root ignores directory permissions";
  }
  std::filesystem::path dir = path_.parent_path() / (path_.filename().string() + "_dir");
  std::filesystem::create_directories(dir);
  Wal wal(dir / "wal");
  wal.Append("a");
  std::filesystem::permissions(
      dir, std::filesystem::perms::owner_read | std::filesystem::perms::owner_exec);
  EXPECT_THROW(wal.Rewrite({"x"}), std::runtime_error);
  EXPECT_EQ(wal.Replay(), (Records{"a"}));
  wal.Append("b");
  EXPECT_EQ(wal.Replay(), (Records{"a", "b"}));
  std::filesystem::permissions(dir, std::filesystem::perms::owner_all);
  wal.Rewrite({"x"});
  EXPECT_EQ(wal.Replay(), (Records{"x"}));
}
