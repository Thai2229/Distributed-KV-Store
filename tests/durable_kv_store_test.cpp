#include "kvstore/durable_kv_store.h"

#include <gtest/gtest.h>
#include <unistd.h>

#include <filesystem>
#include <string>

using kvstore::DurableKvStore;

class DurableKvStoreTest : public ::testing::Test {
 protected:
  void SetUp() override {
    path_ = std::filesystem::temp_directory_path() /
            ("kvstore_durable_" + std::to_string(getpid()) + "_" +
             ::testing::UnitTest::GetInstance()->current_test_info()->name());
    std::filesystem::remove(path_);
  }
  void TearDown() override { std::filesystem::remove(path_); }

  std::filesystem::path path_;
};

TEST_F(DurableKvStoreTest, PutSurvivesReopen) {
  {
    DurableKvStore s(path_);
    s.Put("a", "1");
    s.Put("b", "2");
  }
  DurableKvStore s(path_);
  EXPECT_EQ(s.Get("a"), "1");
  EXPECT_EQ(s.Get("b"), "2");
  EXPECT_EQ(s.Size(), 2u);
}

TEST_F(DurableKvStoreTest, OverwriteKeepsLatest) {
  {
    DurableKvStore s(path_);
    s.Put("a", "1");
    s.Put("a", "2");
  }
  DurableKvStore s(path_);
  EXPECT_EQ(s.Get("a"), "2");
  EXPECT_EQ(s.Size(), 1u);
}

TEST_F(DurableKvStoreTest, DeleteSurvivesReopen) {
  {
    DurableKvStore s(path_);
    s.Put("a", "1");
    s.Put("b", "2");
    EXPECT_TRUE(s.Delete("a"));
    EXPECT_FALSE(s.Delete("missing"));
  }
  DurableKvStore s(path_);
  EXPECT_EQ(s.Get("a"), std::nullopt);
  EXPECT_EQ(s.Get("b"), "2");
  EXPECT_EQ(s.Size(), 1u);
}

TEST_F(DurableKvStoreTest, TornTailLosesOnlyLastOp) {
  {
    DurableKvStore s(path_);
    s.Put("a", "1");
    s.Put("b", "2");
  }
  std::filesystem::resize_file(path_, std::filesystem::file_size(path_) - 1);
  DurableKvStore s(path_);
  EXPECT_EQ(s.Get("a"), "1");
  EXPECT_EQ(s.Get("b"), std::nullopt);
}
