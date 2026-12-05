#include "kvstore/kv_store.h"

#include <gtest/gtest.h>

using kvstore::KvStore;

TEST(KvStore, PutThenGet) {
  KvStore s;
  s.Put("a", "1");
  EXPECT_EQ(s.Get("a"), "1");
}

TEST(KvStore, PutOverwritesWithoutGrowing) {
  KvStore s;
  s.Put("a", "1");
  s.Put("a", "2");
  EXPECT_EQ(s.Get("a"), "2");
  EXPECT_EQ(s.Size(), 1u);
}

TEST(KvStore, GetMissingIsNullopt) {
  KvStore s;
  EXPECT_FALSE(s.Get("nope").has_value());
}

TEST(KvStore, DeleteReportsWhetherKeyExisted) {
  KvStore s;
  s.Put("a", "1");
  EXPECT_TRUE(s.Delete("a"));
  EXPECT_FALSE(s.Get("a").has_value());
  EXPECT_FALSE(s.Delete("a"));
  EXPECT_EQ(s.Size(), 0u);
}

TEST(KvStore, EmptyAndUnicodeKeysAndValues) {
  KvStore s;
  s.Put("", "");
  s.Put("k\xC3\xA9", "v\xF0\x9F\x98\x80");
  EXPECT_EQ(s.Get(""), "");
  EXPECT_EQ(s.Get("k\xC3\xA9"), "v\xF0\x9F\x98\x80");
  EXPECT_EQ(s.Size(), 2u);
}
