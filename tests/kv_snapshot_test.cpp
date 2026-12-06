#include <fcntl.h>
#include <gtest/gtest.h>
#include <sys/stat.h>
#include <unistd.h>

#include <atomic>
#include <chrono>
#include <cstdint>
#include <exception>
#include <filesystem>
#include <fstream>
#include <functional>
#include <future>
#include <iterator>
#include <map>
#include <sstream>
#include <stdexcept>
#include <string>
#include <thread>
#include <vector>

#include "kvstore/crc32.h"
#include "kvstore/kv_server.h"
#include "kvstore/kv_store.h"
#include "kvstore/snapshot_file.h"

using kvstore::KvStore;
namespace fs = std::filesystem;

namespace {

std::string U32(std::uint32_t v) {
  std::string s(4, '\0');
  for (int i = 0; i < 4; ++i) {
    s[i] = static_cast<char>((v >> (8 * i)) & 0xFF);
  }
  return s;
}

std::string U64(std::uint64_t v) {
  std::string s(8, '\0');
  for (int i = 0; i < 8; ++i) {
    s[i] = static_cast<char>((v >> (8 * i)) & 0xFF);
  }
  return s;
}

std::map<std::string, std::string> Dump(const KvStore& s, const std::vector<std::string>& keys) {
  std::map<std::string, std::string> m;
  for (const auto& k : keys) {
    auto v = s.Get(k);
    if (v.has_value()) {
      m[k] = *v;
    }
  }
  return m;
}

}  // namespace

// ---- KvStore::Serialize / Restore ----

TEST(KvSnapshot, EmptyStoreRoundTrip) {
  KvStore a;
  KvStore b;
  b.Put("old", "x");
  b.Restore(a.Serialize());
  EXPECT_EQ(b.Size(), 0u);
}

TEST(KvSnapshot, EmptyStoreFormatIsZeroCount) {
  KvStore a;
  EXPECT_EQ(a.Serialize(), U64(0));
}

TEST(KvSnapshot, FormatMatchesSpec) {
  KvStore a;
  a.Put("k", "vv");
  EXPECT_EQ(a.Serialize(), U64(1) + U32(1) + "k" + U32(2) + "vv");
}

TEST(KvSnapshot, SmallRoundTrip) {
  KvStore a;
  a.Put("a", "1");
  a.Put("b", "");
  a.Put("c", "333");
  KvStore b;
  b.Restore(a.Serialize());
  EXPECT_EQ(b.Size(), 3u);
  EXPECT_EQ(b.Get("a"), "1");
  EXPECT_EQ(b.Get("b"), "");
  EXPECT_EQ(b.Get("c"), "333");
}

TEST(KvSnapshot, ManyKeysRoundTrip) {
  KvStore a;
  for (int i = 0; i < 10000; ++i) {
    a.Put("key" + std::to_string(i), "value" + std::to_string(i * 7));
  }
  KvStore b;
  b.Restore(a.Serialize());
  ASSERT_EQ(b.Size(), 10000u);
  for (int i = 0; i < 10000; i += 97) {
    EXPECT_EQ(b.Get("key" + std::to_string(i)), "value" + std::to_string(i * 7));
  }
}

TEST(KvSnapshot, BinaryKeysAndValuesWithNuls) {
  KvStore a;
  std::string k1("a\0b", 3);
  std::string v1("\0\0\xff\x01", 4);
  std::string k2("\0", 1);
  a.Put(k1, v1);
  a.Put(k2, std::string("\0", 1));
  KvStore b;
  b.Restore(a.Serialize());
  EXPECT_EQ(b.Size(), 2u);
  EXPECT_EQ(b.Get(k1), v1);
  EXPECT_EQ(b.Get(k2), std::string("\0", 1));
}

TEST(KvSnapshot, MaxSizedKeyAndValueRoundTrip) {
  KvStore a;
  std::string key(kvstore::kMaxKeyBytes, 'k');
  std::string value(kvstore::kMaxValueBytes, '\0');
  value[12345] = 'x';
  a.Put(key, value);
  KvStore b;
  b.Restore(a.Serialize());
  EXPECT_EQ(b.Get(key), value);
}

TEST(KvSnapshot, SerializeIsDeterministicAcrossInsertionOrder) {
  KvStore a;
  KvStore b;
  std::vector<std::string> keys;
  keys.reserve(200);
  for (int i = 0; i < 200; ++i) {
    keys.push_back("k" + std::to_string(i));
  }
  for (const auto& k : keys) {
    a.Put(k, "v" + k);
  }
  for (const auto& k : std::vector<std::string>(keys.rbegin(), keys.rend())) {
    b.Put(k, "v" + k);
  }
  EXPECT_EQ(a.Serialize(), b.Serialize());
  EXPECT_EQ(a.Serialize(), a.Serialize());
  EXPECT_GT(a.Serialize().size(), 200u * 8);
}

TEST(KvSnapshot, RestoreReplacesOldContents) {
  KvStore a;
  a.Put("new", "1");
  KvStore b;
  b.Put("old", "x");
  b.Put("new", "stale");
  b.Restore(a.Serialize());
  EXPECT_EQ(b.Size(), 1u);
  EXPECT_FALSE(b.Get("old").has_value());
  EXPECT_EQ(b.Get("new"), "1");
}

TEST(KvSnapshot, SerializeThenRestoreRoundTripAtOneThousandEntries) {
  KvStore a;
  for (int i = 0; i < 1000; ++i) {
    a.Put(std::to_string(i), "v" + std::to_string(i));
  }
  KvStore b;
  ASSERT_NO_THROW(b.Restore(a.Serialize()));
  EXPECT_EQ(b.Size(), 1000u);
  EXPECT_EQ(b.Get("999"), "v999");
}

TEST(KvSnapshot, SerializeThrowsWhenTheStoreHoldsMoreThanTheRestoreEntryCap) {
  KvStore store;
  for (std::uint64_t i = 0; i <= kvstore::kMaxSnapshotEntries; ++i) {
    store.Put(std::to_string(i), "");
  }
  ASSERT_EQ(store.Size(), kvstore::kMaxSnapshotEntries + 1);
  EXPECT_THROW(store.Serialize(), std::runtime_error);  // Restore would reject what it returned
}

TEST(KvSnapshot, ApproxBytesTracksPutOverwriteDeleteAndRestore) {
  KvStore store;
  EXPECT_EQ(store.ApproxBytes(), 0u);
  store.Put("ab", "cde");
  EXPECT_EQ(store.ApproxBytes(), 5u);
  store.Put("f", "");
  EXPECT_EQ(store.ApproxBytes(), 6u);
  store.Put("ab", "z");  // overwrite replaces the old value's bytes
  EXPECT_EQ(store.ApproxBytes(), 4u);
  EXPECT_FALSE(store.Delete("missing"));
  EXPECT_EQ(store.ApproxBytes(), 4u);
  EXPECT_TRUE(store.Delete("ab"));
  EXPECT_EQ(store.ApproxBytes(), 1u);
  KvStore other;
  other.Put("kk", "vvvv");
  store.Restore(other.Serialize());
  EXPECT_EQ(store.ApproxBytes(), 6u);
  EXPECT_THROW(store.Restore("bad"), std::runtime_error);  // a rejected restore changes nothing
  EXPECT_EQ(store.ApproxBytes(), 6u);
}

TEST(KvSnapshot, SerializeThrowsWhenKeysAndValuesAlreadyExceedTheSnapshotByteCap) {
  KvStore store;
  const std::string value(std::size_t{1024} * 1024, 'v');
  for (std::uint64_t i = 0; i <= kvstore::kMaxSnapshotBytes / value.size(); ++i) {
    store.Put(std::to_string(i), value);
  }
  EXPECT_GT(store.ApproxBytes(), kvstore::kMaxSnapshotBytes);
  EXPECT_THROW(store.Serialize(), std::runtime_error);
}

// The snapshot is [u64 count] + per entry [u32][key][u32][value]: 8 + 8 * entries + key and value
// bytes. 255 entries of exactly 1 MiB (key + value) plus one entry of 1 MiB - 2056 bytes make 256
// entries with approx_bytes = 256 MiB - 2056, so the serialized size is
// 8 + 8 * 256 + 256 MiB - 2056 = exactly kMaxSnapshotBytes: allowed. One more empty-valued entry
// makes it kMaxSnapshotBytes + 9 although approx_bytes stays under the cap.
TEST(KvSnapshot, LimitsCountTheSerializedFramingNotJustKeysAndValues) {
  KvStore store;
  const std::size_t mib = std::size_t{1024} * 1024;
  for (int i = 0; i < 255; ++i) {
    store.Put(std::to_string(1000 + i).substr(1), std::string(mib - 3, 'v'));  // 3-byte keys
  }
  store.Put("x", std::string(mib - 2056 - 1, 'w'));
  ASSERT_EQ(store.Size(), 256u);
  ASSERT_EQ(store.ApproxBytes(), kvstore::kMaxSnapshotBytes - 2056);
  EXPECT_NO_THROW((void)store.Capture());  // serialized size == kMaxSnapshotBytes exactly

  store.Put("y", "");
  ASSERT_LE(store.ApproxBytes(), kvstore::kMaxSnapshotBytes);  // the old check would pass
  EXPECT_THROW((void)store.Capture(), std::runtime_error);
  EXPECT_THROW((void)store.Serialize(), std::runtime_error);
}

class KvSnapshotMalformed : public ::testing::Test {
 protected:
  void SetUp() override {
    store.Put("keep", "me");
    store.Put("also", "this");
  }
  void ExpectRejectedAndIntact(const std::string& data) {
    EXPECT_THROW(store.Restore(data), std::runtime_error);
    EXPECT_EQ(store.Size(), 2u);
    EXPECT_EQ(store.Get("keep"), "me");
    EXPECT_EQ(store.Get("also"), "this");
  }
  KvStore store;
};

TEST_F(KvSnapshotMalformed, TruncatedAtEveryByteOffset) {
  KvStore src;
  src.Put("ab", "cde");
  src.Put("f", "");
  std::string good = src.Serialize();
  ASSERT_GT(good.size(), 8u);
  for (std::size_t n = 0; n < good.size(); ++n) {
    ExpectRejectedAndIntact(good.substr(0, n));
  }
}

TEST_F(KvSnapshotMalformed, TrailingByte) {
  KvStore src;
  src.Put("a", "b");
  ExpectRejectedAndIntact(src.Serialize() + "x");
}

TEST_F(KvSnapshotMalformed, TrailingBytesAfterEmpty) { ExpectRejectedAndIntact(U64(0) + "x"); }

TEST_F(KvSnapshotMalformed, EmptyInput) { ExpectRejectedAndIntact(""); }

TEST_F(KvSnapshotMalformed, HugeCountIsRejectedWithoutGiantAllocation) {
  ExpectRejectedAndIntact(U64(~std::uint64_t{0}));
  ExpectRejectedAndIntact(U64(~std::uint64_t{0}) + U32(1) + "a" + U32(1) + "b");
  ExpectRejectedAndIntact(U64(std::uint64_t{1} << 40));
}

TEST_F(KvSnapshotMalformed, CountAboveMaxEntriesIsRejectedEvenWithEnoughBytes) {
  const std::uint64_t count = kvstore::kMaxSnapshotEntries + 1;
  std::string data = U64(count);
  data.reserve(8 + count * 12);
  for (std::uint64_t i = 0; i < count; ++i) {
    data += U32(4) + U32(static_cast<std::uint32_t>(i + 1)) + U32(0);
  }
  ExpectRejectedAndIntact(data);
}

TEST_F(KvSnapshotMalformed, EmptyKeyIsRejected) {
  ExpectRejectedAndIntact(U64(1) + U32(0) + U32(1) + "v");
  ExpectRejectedAndIntact(U64(2) + U32(1) + "a" + U32(0) + U32(0) + U32(0));
}

TEST_F(KvSnapshotMalformed, CountLargerThanEntriesPresent) {
  ExpectRejectedAndIntact(U64(2) + U32(1) + "a" + U32(1) + "b");
}

TEST_F(KvSnapshotMalformed, CountSmallerThanEntriesPresent) {
  ExpectRejectedAndIntact(U64(1) + U32(1) + "a" + U32(1) + "b" + U32(1) + "c" + U32(1) + "d");
}

TEST_F(KvSnapshotMalformed, OversizedKeyLength) {
  std::string key(kvstore::kMaxKeyBytes + 1, 'k');
  ExpectRejectedAndIntact(U64(1) + U32(static_cast<std::uint32_t>(key.size())) + key + U32(0));
}

TEST_F(KvSnapshotMalformed, KeyLengthBeyondRemainingData) {
  ExpectRejectedAndIntact(U64(1) + U32(0xFFFFFFFFu) + "abc");
}

TEST_F(KvSnapshotMalformed, OversizedValueLength) {
  std::string value(kvstore::kMaxValueBytes + 1, 'v');
  ExpectRejectedAndIntact(U64(1) + U32(1) + "k" + U32(static_cast<std::uint32_t>(value.size())) +
                          value);
}

TEST_F(KvSnapshotMalformed, ValueLengthBeyondRemainingData) {
  ExpectRejectedAndIntact(U64(1) + U32(1) + "k" + U32(0xFFFFFFFFu) + "abc");
}

TEST_F(KvSnapshotMalformed, DuplicateKeysAreRejected) {
  ExpectRejectedAndIntact(U64(2) + U32(1) + "a" + U32(1) + "1" + U32(1) + "a" + U32(1) + "2");
}

TEST(KvSnapshot, ConcurrentSerializeWhileWritingIsSelfConsistent) {
  KvStore store;
  std::atomic<bool> stop{false};
  std::vector<std::thread> writers;
  writers.reserve(4);
  for (int t = 0; t < 4; ++t) {
    writers.emplace_back([&store, &stop, t] {
      for (int i = 0; !stop.load(); i = (i + 1) % 500) {
        std::string k = "t" + std::to_string(t) + "k" + std::to_string(i);
        store.Put(k, "v" + k);
        if (i % 3 == 0) {
          store.Delete(k);
        }
      }
    });
  }
  std::vector<std::string> snapshots;
  snapshots.reserve(50);
  for (int i = 0; i < 50; ++i) {
    std::string snap;
    ASSERT_NO_THROW(snap = store.Serialize());
    snapshots.push_back(std::move(snap));
  }
  stop = true;
  for (auto& w : writers) {
    w.join();
  }
  for (const auto& snap : snapshots) {
    KvStore r;
    ASSERT_NO_THROW(r.Restore(snap));
    // Every restored value must equal "v" + key (writers only ever write that).
    std::vector<std::string> keys;
    keys.reserve(2000);
    for (int t = 0; t < 4; ++t) {
      for (int i = 0; i < 500; ++i) {
        keys.push_back("t" + std::to_string(t) + "k" + std::to_string(i));
      }
    }
    auto m = Dump(r, keys);
    EXPECT_EQ(m.size(), r.Size());  // no unexpected keys
    for (const auto& [k, v] : m) {
      EXPECT_EQ(v, "v" + k);
    }
    EXPECT_EQ(r.Serialize(), snap);  // canonical form round-trips byte-for-byte
  }
}

TEST(KvSnapshot, ConcurrentRestoreIsAtomicForReaders) {
  KvStore a;
  KvStore b;
  for (int i = 0; i < 200; ++i) {
    a.Put("a" + std::to_string(i), "1");
    b.Put("b" + std::to_string(i), "2");
  }
  std::string sa = a.Serialize();
  std::string sb = b.Serialize();
  KvStore s;
  s.Restore(sa);
  std::atomic<bool> stop{false};
  std::atomic<int> torn{0};
  std::thread reader([&] {
    while (!stop.load()) {
      // A point-in-time view is always exactly one of the two snapshots, never a mix.
      std::string view = s.Serialize();
      if (view != sa && view != sb) {
        ++torn;
      }
    }
  });
  for (int i = 0; i < 200; ++i) {
    s.Restore(i % 2 == 0 ? sb : sa);
  }
  stop = true;
  reader.join();
  EXPECT_EQ(torn.load(), 0);
}

// ---- Snapshot file ----

namespace {

constexpr std::size_t kSnapHeader = 4 + 4 + 8 + 8 + 8 + 4;

std::string ReadAll(const fs::path& p) {
  std::ifstream f(p, std::ios::binary);
  return {std::istreambuf_iterator<char>(f), {}};
}

void WriteAll(const fs::path& p, const std::string& s) {
  std::ofstream f(p, std::ios::binary | std::ios::trunc);
  f << s;
}

class SnapshotFileTest : public ::testing::Test {
 protected:
  void SetUp() override {
    dir = fs::temp_directory_path() /
          ("kvsnap_" + std::to_string(::getpid()) + "_" +
           ::testing::UnitTest::GetInstance()->current_test_info()->name());
    fs::remove_all(dir);
    fs::create_directories(dir);
    path = dir / "snapshot.bin";
    tmp = dir / "snapshot.bin.tmp";
  }
  void TearDown() override { fs::remove_all(dir); }
  fs::path dir;
  fs::path path;
  fs::path tmp;
};

}  // namespace

TEST_F(SnapshotFileTest, WriteReadRoundTrip) {
  std::string data("hello\0world", 11);
  kvstore::WriteSnapshotFile(path, 42, 7, data);
  auto snap = kvstore::ReadSnapshotFile(path);
  ASSERT_TRUE(snap.has_value());
  EXPECT_EQ(snap.value_or(kvstore::SnapshotFile{}).last_index, 42u);
  EXPECT_EQ(snap.value_or(kvstore::SnapshotFile{}).last_term, 7u);
  EXPECT_EQ(snap.value_or(kvstore::SnapshotFile{}).data, data);
  EXPECT_FALSE(fs::exists(tmp));
}

TEST_F(SnapshotFileTest, EmptyDataRoundTrip) {
  kvstore::WriteSnapshotFile(path, 0, 0, "");
  auto snap = kvstore::ReadSnapshotFile(path);
  ASSERT_TRUE(snap.has_value());
  EXPECT_EQ(snap.value_or(kvstore::SnapshotFile{}).data, "");
}

TEST_F(SnapshotFileTest, LayoutMatchesSpec) {
  kvstore::WriteSnapshotFile(path, 5, 6, "abc");
  std::string raw = ReadAll(path);
  ASSERT_EQ(raw.size(), kSnapHeader + 3);
  EXPECT_EQ(raw.substr(0, 4), "KVSN");
  EXPECT_EQ(raw.substr(4, 4), U32(1));
  EXPECT_EQ(raw.substr(8, 8), U64(5));
  EXPECT_EQ(raw.substr(16, 8), U64(6));
  EXPECT_EQ(raw.substr(24, 8), U64(3));
  // crc covers the 28 header bytes before the crc field, then the data.
  EXPECT_EQ(raw.substr(32, 4), U32(kvstore::Crc32(raw.substr(0, 32) + "abc")));
  EXPECT_EQ(raw.substr(kSnapHeader), "abc");
}

TEST_F(SnapshotFileTest, LargeStoreSnapshotRoundTrip) {
  KvStore a;
  a.Put("k", std::string(kvstore::kMaxValueBytes, 'z'));
  kvstore::WriteSnapshotFile(path, 1, 1, a.Serialize());
  auto snap = kvstore::ReadSnapshotFile(path);
  ASSERT_TRUE(snap.has_value());
  KvStore r;
  r.Restore(snap.value_or(kvstore::SnapshotFile{}).data);
  EXPECT_EQ(r.Get("k"), std::string(kvstore::kMaxValueBytes, 'z'));
}

TEST_F(SnapshotFileTest, MissingFileIsNullopt) {
  EXPECT_FALSE(kvstore::ReadSnapshotFile(path).has_value());
}

TEST_F(SnapshotFileTest, CorruptedDataByteAnywhereThrows) {
  std::string data = "0123456789abcdef";
  kvstore::WriteSnapshotFile(path, 1, 1, data);
  std::string good = ReadAll(path);
  ASSERT_EQ(good.size(), kSnapHeader + data.size());
  for (std::size_t i = kSnapHeader; i < good.size(); ++i) {
    std::string bad = good;
    bad[i] = static_cast<char>(bad[i] ^ 0x01);
    WriteAll(path, bad);
    EXPECT_THROW(kvstore::ReadSnapshotFile(path), std::runtime_error) << "offset " << i;
  }
}

TEST_F(SnapshotFileTest, TruncatedFileThrowsAtEveryLength) {
  kvstore::WriteSnapshotFile(path, 1, 1, "payload");
  std::string good = ReadAll(path);
  for (std::size_t n = 1; n < good.size(); ++n) {
    WriteAll(path, good.substr(0, n));
    EXPECT_THROW(kvstore::ReadSnapshotFile(path), std::runtime_error) << "length " << n;
  }
}

TEST_F(SnapshotFileTest, EmptyFileThrows) {
  WriteAll(path, "");
  EXPECT_THROW(kvstore::ReadSnapshotFile(path), std::runtime_error);
}

TEST_F(SnapshotFileTest, BadMagicThrows) {
  kvstore::WriteSnapshotFile(path, 1, 1, "payload");
  std::string raw = ReadAll(path);
  raw[0] = 'X';
  WriteAll(path, raw);
  EXPECT_THROW(kvstore::ReadSnapshotFile(path), std::runtime_error);
}

TEST_F(SnapshotFileTest, BadVersionThrows) {
  kvstore::WriteSnapshotFile(path, 1, 1, "payload");
  std::string raw = ReadAll(path);
  raw.replace(4, 4, U32(2));
  WriteAll(path, raw);
  EXPECT_THROW(kvstore::ReadSnapshotFile(path), std::runtime_error);
}

TEST_F(SnapshotFileTest, TrailingGarbageThrows) {
  kvstore::WriteSnapshotFile(path, 1, 1, "payload");
  WriteAll(path, ReadAll(path) + "x");
  EXPECT_THROW(kvstore::ReadSnapshotFile(path), std::runtime_error);
}

TEST_F(SnapshotFileTest, DataLenOverCapThrowsWithoutAllocating) {
  kvstore::WriteSnapshotFile(path, 1, 1, "payload");
  std::string raw = ReadAll(path);
  raw.replace(24, 8, U64(kvstore::kMaxSnapshotBytes + 1));
  WriteAll(path, raw);
  EXPECT_THROW(kvstore::ReadSnapshotFile(path), std::runtime_error);
  raw.replace(24, 8, U64(~std::uint64_t{0}));
  WriteAll(path, raw);
  EXPECT_THROW(kvstore::ReadSnapshotFile(path), std::runtime_error);
}

TEST_F(SnapshotFileTest, LeftoverTmpIsIgnoredWhenNoSnapshot) {
  WriteAll(tmp, "garbage from a crash");
  EXPECT_FALSE(kvstore::ReadSnapshotFile(path).has_value());
}

TEST_F(SnapshotFileTest, LeftoverTmpIsIgnoredAndOldSnapshotStaysValid) {
  kvstore::WriteSnapshotFile(path, 1, 1, "old");
  WriteAll(tmp, "half written new snapshot");
  auto snap = kvstore::ReadSnapshotFile(path);
  ASSERT_TRUE(snap.has_value());
  EXPECT_EQ(snap.value_or(kvstore::SnapshotFile{}).data, "old");
  EXPECT_EQ(snap.value_or(kvstore::SnapshotFile{}).last_index, 1u);
}

TEST_F(SnapshotFileTest, LeftoverTmpIsOverwrittenByNextWrite) {
  WriteAll(tmp, std::string(10000, 'g'));
  kvstore::WriteSnapshotFile(path, 3, 2, "new");
  auto snap = kvstore::ReadSnapshotFile(path);
  ASSERT_TRUE(snap.has_value());
  EXPECT_EQ(snap.value_or(kvstore::SnapshotFile{}).data, "new");
  EXPECT_EQ(ReadAll(path).size(), kSnapHeader + 3);
  EXPECT_FALSE(fs::exists(tmp));
}

TEST_F(SnapshotFileTest, SecondWriteReplacesFirst) {
  kvstore::WriteSnapshotFile(path, 1, 1, "first, longer payload");
  kvstore::WriteSnapshotFile(path, 2, 1, "second");
  auto snap = kvstore::ReadSnapshotFile(path);
  ASSERT_TRUE(snap.has_value());
  EXPECT_EQ(snap.value_or(kvstore::SnapshotFile{}).last_index, 2u);
  EXPECT_EQ(snap.value_or(kvstore::SnapshotFile{}).data, "second");
  EXPECT_FALSE(fs::exists(tmp));
}

TEST_F(SnapshotFileTest, FileModeIs0600) {
  kvstore::WriteSnapshotFile(path, 1, 1, "x");
  struct stat st;
  ASSERT_EQ(::stat(path.c_str(), &st), 0);
  EXPECT_EQ(st.st_mode & 07777, 0600u);
}

TEST_F(SnapshotFileTest, SymlinkAtTmpIsNotFollowed) {
  fs::path victim = dir / "victim";
  WriteAll(victim, "precious");
  fs::create_symlink(victim, tmp);
  EXPECT_NO_THROW(kvstore::WriteSnapshotFile(path, 1, 1, "x"));
  EXPECT_EQ(ReadAll(victim), "precious");
  EXPECT_FALSE(fs::is_symlink(tmp));
  auto snap = kvstore::ReadSnapshotFile(path);
  ASSERT_TRUE(snap.has_value());
  EXPECT_EQ(snap.value_or(kvstore::SnapshotFile{}).data, "x");
}

TEST_F(SnapshotFileTest, SymlinkAtPathIsNotFollowedOnRead) {
  fs::path real = dir / "real.bin";
  kvstore::WriteSnapshotFile(real, 1, 1, "x");
  fs::create_symlink(real, path);
  EXPECT_THROW(kvstore::ReadSnapshotFile(path), std::runtime_error);
}

TEST_F(SnapshotFileTest, WriteOverSymlinkAtPathReplacesLinkNotTarget) {
  fs::path victim = dir / "victim";
  WriteAll(victim, "precious");
  fs::create_symlink(victim, path);
  kvstore::WriteSnapshotFile(path, 1, 1, "x");
  EXPECT_EQ(ReadAll(victim), "precious");
  EXPECT_FALSE(fs::is_symlink(path));
  auto snap = kvstore::ReadSnapshotFile(path);
  ASSERT_TRUE(snap.has_value());
  EXPECT_EQ(snap.value_or(kvstore::SnapshotFile{}).data, "x");
}

TEST_F(SnapshotFileTest, WriteToMissingDirectoryThrows) {
  EXPECT_THROW(kvstore::WriteSnapshotFile(dir / "nope" / "s.bin", 1, 1, "x"), std::runtime_error);
}

TEST_F(SnapshotFileTest, HardlinkAtTmpDoesNotModifyVictim) {
  fs::path victim = dir / "victim";
  WriteAll(victim, "precious content");
  fs::create_hard_link(victim, tmp);
  kvstore::WriteSnapshotFile(path, 9, 4, "fresh");
  EXPECT_EQ(ReadAll(victim), "precious content");
  auto snap = kvstore::ReadSnapshotFile(path);
  ASSERT_TRUE(snap.has_value());
  EXPECT_EQ(snap.value_or(kvstore::SnapshotFile{}).last_index, 9u);
  EXPECT_EQ(snap.value_or(kvstore::SnapshotFile{}).data, "fresh");
}

TEST_F(SnapshotFileTest, StaleTmpWithLooseModeDoesNotLeakIntoFinalMode) {
  int fd = ::open(tmp.c_str(), O_WRONLY | O_CREAT, 0666);
  ASSERT_GE(fd, 0);
  ASSERT_EQ(::fchmod(fd, 0666), 0);
  ::close(fd);
  kvstore::WriteSnapshotFile(path, 1, 1, "x");
  struct stat st;
  ASSERT_EQ(::stat(path.c_str(), &st), 0);
  EXPECT_EQ(st.st_mode & 07777, 0600u);
}

TEST_F(SnapshotFileTest, OversizedDataThrowsBeforeTouchingAnyFile) {
  kvstore::WriteSnapshotFile(path, 1, 1, "old");
  std::string before = ReadAll(path);
  std::string big(kvstore::kMaxSnapshotBytes + 1, 'x');
  EXPECT_THROW(kvstore::WriteSnapshotFile(path, 2, 2, big), std::runtime_error);
  EXPECT_FALSE(fs::exists(tmp));
  EXPECT_EQ(ReadAll(path), before);
  auto snap = kvstore::ReadSnapshotFile(path);
  ASSERT_TRUE(snap.has_value());
  EXPECT_EQ(snap.value_or(kvstore::SnapshotFile{}).data, "old");
}

TEST_F(SnapshotFileTest, OversizedDataLeavesMissingPathMissing) {
  std::string big(kvstore::kMaxSnapshotBytes + 1, 'x');
  EXPECT_THROW(kvstore::WriteSnapshotFile(path, 2, 2, big), std::runtime_error);
  EXPECT_FALSE(fs::exists(path));
  EXPECT_FALSE(fs::exists(tmp));
}

TEST_F(SnapshotFileTest, FlippingAnyBitOfLastIndexOrLastTermThrows) {
  kvstore::WriteSnapshotFile(path, 0x0102030405060708ull, 0x1112131415161718ull, "payload");
  std::string good = ReadAll(path);
  for (std::size_t i = 8; i < 24; ++i) {
    for (int bit = 0; bit < 8; ++bit) {
      std::string bad = good;
      bad[i] = static_cast<char>(bad[i] ^ (1 << bit));
      WriteAll(path, bad);
      EXPECT_THROW(kvstore::ReadSnapshotFile(path), std::runtime_error)
          << "byte " << i << " bit " << bit;
    }
  }
}

TEST_F(SnapshotFileTest, ReadingFifoThrowsPromptlyInsteadOfHanging) {
  ASSERT_EQ(::mkfifo(path.c_str(), 0600), 0);
  std::promise<bool> done;
  std::future<bool> result = done.get_future();
  std::thread t([&] {
    bool threw = false;
    try {
      kvstore::ReadSnapshotFile(path);
    } catch (const std::runtime_error&) {
      threw = true;
    } catch (...) {
      threw = false;
    }
    done.set_value(threw);
  });
  bool finished = result.wait_for(std::chrono::seconds(5)) == std::future_status::ready;
  if (!finished) {
    // Unblock the stuck reader by opening the writer end, then close it so it sees EOF.
    for (int i = 0; i < 100; ++i) {
      int wfd = ::open(path.c_str(), O_WRONLY | O_NONBLOCK);
      if (wfd >= 0) {
        ::close(wfd);
        break;
      }
      std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }
  }
  t.join();
  EXPECT_TRUE(finished) << "ReadSnapshotFile hung on a FIFO";
  EXPECT_TRUE(result.get());
}

TEST_F(SnapshotFileTest, ReadingDirectoryOrDeviceThrows) {
  EXPECT_THROW(kvstore::ReadSnapshotFile(dir), std::runtime_error);
  EXPECT_THROW(kvstore::ReadSnapshotFile("/dev/null"), std::runtime_error);
}

// ---- KvStore::Capture: a point-in-time copy whose serializer runs later, off the caller's thread

namespace {

// The serializer for a point-in-time copy of `store`.
std::function<std::string()> CaptureOf(KvStore& store) { return store.Capture(); }

}  // namespace

TEST(KvCapture, SerializerOutputIsTheStateAtCaptureTimeDespiteLaterWrites) {
  KvStore store;
  for (int i = 0; i < 100; ++i) {
    store.Put("k" + std::to_string(i), "v" + std::to_string(i));
  }
  std::string before = store.Serialize();
  auto serialize = CaptureOf(store);
  ASSERT_TRUE(static_cast<bool>(serialize));
  store.Put("k0", "changed");
  store.Put("new", "x");
  EXPECT_TRUE(store.Delete("k1"));
  std::string captured = serialize();
  EXPECT_EQ(captured, before);
  EXPECT_EQ(serialize(), before);  // repeatable
  KvStore restored;
  restored.Put("stale", "y");
  restored.Restore(captured);
  EXPECT_EQ(restored.Size(), 100U);
  EXPECT_EQ(restored.Get("k0").value_or(""), "v0");
  EXPECT_EQ(restored.Get("k1").value_or(""), "v1");
  EXPECT_FALSE(restored.Get("new").has_value());
  EXPECT_EQ(restored.Serialize(), before);
}

TEST(KvCapture, EmptyStoreCaptureIsTheEmptySnapshot) {
  KvStore store;
  auto serialize = CaptureOf(store);
  ASSERT_TRUE(static_cast<bool>(serialize));
  store.Put("late", "x");
  EXPECT_EQ(serialize(), U64(0));
}

TEST(KvCapture, CaptureWhilePutsRunIsAConsistentPrefixOfTheWrites) {
  KvStore store;
  std::atomic<bool> stop{false};
  std::atomic<int> written{0};
  std::thread writer([&] {
    for (int i = 0; !stop.load(); ++i) {
      store.Put("key" + std::to_string(i), "value" + std::to_string(i));
      written = i + 1;
    }
  });
  while (written.load() < 200) {
    std::this_thread::yield();
  }
  int low = written.load();
  auto serialize = CaptureOf(store);
  int high = written.load();  // the writer is free-running: bound the copy by what it had written
  while (written.load() < high + 1000) {
    std::this_thread::yield();
  }
  stop = true;
  writer.join();
  ASSERT_TRUE(static_cast<bool>(serialize));
  std::string first = serialize();
  EXPECT_EQ(serialize(), first);
  KvStore restored;
  restored.Restore(first);
  std::size_t size = restored.Size();
  EXPECT_GE(size, static_cast<std::size_t>(low));
  EXPECT_LE(size, static_cast<std::size_t>(high) + 1)
      << "the copy kept growing with the live store";
  for (std::size_t i = 0; i < size; ++i) {
    EXPECT_EQ(restored.Get("key" + std::to_string(i)).value_or(""), "value" + std::to_string(i));
  }
  EXPECT_FALSE(restored.Get("key" + std::to_string(size)).has_value());
}

TEST(KvCapture, LargeStoreCaptureRoundTripsAfterTheStoreIsCleared) {
  KvStore store;
  for (int i = 0; i < 100000; ++i) {
    store.Put("key" + std::to_string(i), std::string(64, static_cast<char>('a' + (i % 26))));
  }
  std::string before = store.Serialize();
  auto serialize = CaptureOf(store);
  ASSERT_TRUE(static_cast<bool>(serialize));
  for (int i = 0; i < 100000; ++i) {
    store.Delete("key" + std::to_string(i));
  }
  EXPECT_EQ(store.Size(), 0U);
  EXPECT_EQ(serialize(), before);
}
