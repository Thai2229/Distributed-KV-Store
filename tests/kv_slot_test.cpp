#include <gtest/gtest.h>

#include <algorithm>
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <map>
#include <random>
#include <stdexcept>
#include <string>
#include <string_view>
#include <thread>
#include <utility>
#include <vector>

#include "kvstore/crc32.h"
#include "kvstore/kv_store.h"
#include "kvstore/shard_map.h"

using kvstore::kSlots;
using kvstore::KvStore;
using kvstore::SlotOf;

// Performance note (not asserted): Put/Get must not allocate beyond hashing the key to pick the
// slot; the slot array is a fixed member and each slot is a plain unordered_map.

namespace {

std::string U32(std::uint32_t v) {
  std::string s(4, '\0');
  for (int i = 0; i < 4; ++i) {
    s[i] = static_cast<char>((v >> (8 * i)) & 0xFF);
  }
  return s;
}

// NOLINTNEXTLINE(bugprone-easily-swappable-parameters): count then seed, test helper
std::map<std::string, std::string> RandomData(std::size_t n, std::uint32_t seed) {
  std::mt19937 rng(seed);
  std::map<std::string, std::string> data;
  while (data.size() < n) {
    std::string key(1 + (rng() % 12), '\0');
    for (auto& c : key) {
      c = static_cast<char>(rng() & 0xFF);
    }
    std::string value(rng() % 20, '\0');
    for (auto& c : value) {
      c = static_cast<char>(rng() & 0xFF);
    }
    data[key] = value;
  }
  return data;
}

void Fill(KvStore& store, const std::map<std::string, std::string>& data) {
  for (const auto& [k, v] : data) {
    store.Put(k, v);
  }
}

std::vector<std::pair<std::string, std::string>> ScanAll(const KvStore& store, std::uint32_t slot,
                                                         std::size_t max_bytes) {
  std::vector<std::pair<std::string, std::string>> all;
  std::string cursor;
  for (int guard = 0; guard < 100000; ++guard) {
    auto page = store.ScanSlot(slot, cursor, max_bytes);
    all.insert(all.end(), page.entries.begin(), page.entries.end());
    if (page.done) {
      return all;
    }
    cursor = page.next_cursor;
  }
  ADD_FAILURE() << "ScanSlot never finished";
  return all;
}

std::uint32_t ExpectedCrc(const std::vector<std::pair<std::string, std::string>>& entries) {
  std::uint32_t crc = 0;
  for (const auto& [k, v] : entries) {
    crc = kvstore::Crc32(U32(static_cast<std::uint32_t>(k.size())), crc);
    crc = kvstore::Crc32(k, crc);
    crc = kvstore::Crc32(U32(static_cast<std::uint32_t>(v.size())), crc);
    crc = kvstore::Crc32(v, crc);
  }
  return crc;
}

// First key (searching "k0", "k1", ...) that lands in `slot`, skipping already used ones.
std::string KeyInSlot(std::uint32_t slot, int nth) {
  for (int i = 0;; ++i) {
    std::string key = "k" + std::to_string(i);
    if (SlotOf(key) == slot && nth-- == 0) {
      return key;
    }
  }
}

}  // namespace

TEST(KvSlot, EveryKeyLandsInItsSlotExactlyOnce) {
  KvStore store;
  auto data = RandomData(2000, 1);
  Fill(store, data);
  std::map<std::string, std::string> seen;
  for (std::uint32_t slot = 0; slot < kSlots; ++slot) {
    auto entries = ScanAll(store, slot, 1 << 20);
    EXPECT_TRUE(std::is_sorted(entries.begin(), entries.end(),
                               [](const auto& a, const auto& b) { return a.first < b.first; }));
    for (const auto& [k, v] : entries) {
      EXPECT_EQ(SlotOf(k), slot);
      EXPECT_TRUE(seen.emplace(k, v).second) << "duplicate key";
    }
  }
  EXPECT_EQ(seen, data);
}

TEST(KvSlot, ScanSlotOutOfRangeThrows) {
  KvStore store;
  EXPECT_THROW(store.ScanSlot(kSlots, "", 10), std::out_of_range);
  EXPECT_THROW(store.SlotChecksum(kSlots), std::out_of_range);
  EXPECT_THROW(store.DeleteSlot(kSlots), std::out_of_range);
}

TEST(KvSlot, PagingOneEntryPerPageAndRoundTrip) {
  KvStore store;
  std::map<std::string, std::string> expected;
  for (int i = 0; i < 5; ++i) {
    std::string key = KeyInSlot(7, i);
    expected[key] = "v" + std::to_string(i);
    store.Put(key, expected[key]);
  }
  std::string cursor;
  std::vector<std::string> keys;
  int pages = 0;
  for (;;) {
    auto page = store.ScanSlot(7, cursor, 1);
    ++pages;
    ASSERT_LE(page.entries.size(), 1U);
    for (const auto& [k, v] : page.entries) {
      keys.push_back(k);
      EXPECT_EQ(v, expected[k]);
      EXPECT_EQ(page.next_cursor, k);
    }
    if (page.done) {
      break;
    }
    ASSERT_EQ(page.entries.size(), 1U);
    cursor = page.next_cursor;
    ASSERT_LT(pages, 20);
  }
  EXPECT_EQ(pages, 5);
  std::vector<std::string> want;
  want.reserve(expected.size());
  for (const auto& kv : expected) {
    want.push_back(kv.first);
  }
  EXPECT_EQ(keys, want);
}

// A zero byte budget must still make progress (at least one entry per page), otherwise a consumer
// that loops with cursor = next_cursor would never finish.
TEST(KvSlot, ZeroMaxBytesStillReturnsOneEntryPerPage) {
  KvStore store;
  for (int i = 0; i < 3; ++i) {
    store.Put(KeyInSlot(9, i), "v");
  }
  std::string cursor;
  std::size_t total = 0;
  for (int pages = 0; pages < 10; ++pages) {
    auto page = store.ScanSlot(9, cursor, 0);
    total += page.entries.size();
    if (page.done) {
      break;
    }
    ASSERT_EQ(page.entries.size(), 1U);
    cursor = page.next_cursor;
  }
  EXPECT_EQ(total, 3U);
}

TEST(KvSlot, HugeMaxBytesReturnsAllInOnePageDone) {
  KvStore store;
  for (int i = 0; i < 6; ++i) {
    store.Put(KeyInSlot(3, i), "value");
  }
  auto page = store.ScanSlot(3, "", std::size_t{1} << 40);
  EXPECT_EQ(page.entries.size(), 6U);
  EXPECT_TRUE(page.done);
}

TEST(KvSlot, MaxBytesStopsOnceReached) {
  KvStore store;
  std::vector<std::string> keys;
  for (int i = 0; i < 6; ++i) {
    keys.push_back(KeyInSlot(3, i));
    store.Put(keys.back(), std::string(10, 'x'));
  }
  std::sort(keys.begin(), keys.end());
  // Each entry is key.size() + 10 bytes; a cap just above two entries returns exactly three.
  std::size_t two = keys[0].size() + keys[1].size() + 20;
  auto page = store.ScanSlot(3, "", two + 1);
  EXPECT_EQ(page.entries.size(), 3U);
  EXPECT_FALSE(page.done);
  EXPECT_EQ(page.next_cursor, keys[2]);
}

TEST(KvSlot, EmptySlotAndCursorBeyondLastKey) {
  KvStore store;
  auto empty = store.ScanSlot(9, "", 100);
  EXPECT_TRUE(empty.entries.empty());
  EXPECT_TRUE(empty.done);
  std::string key = KeyInSlot(9, 0);
  store.Put(key, "v");
  auto past = store.ScanSlot(9, key, 100);
  EXPECT_TRUE(past.entries.empty());
  EXPECT_TRUE(past.done);
  auto way_past = store.ScanSlot(9, std::string(5, '\xff'), 100);
  EXPECT_TRUE(way_past.entries.empty());
  EXPECT_TRUE(way_past.done);
  auto before = store.ScanSlot(9, "", 100);
  EXPECT_EQ(before.entries.size(), 1U);
  EXPECT_TRUE(before.done);
}

TEST(KvSlot, BinaryKeysWithFfAndNulPage) {
  KvStore store;
  std::map<std::string, std::string> data;
  for (int i = 0; i < 400; ++i) {
    data[std::string("\xff\x00", 2) + static_cast<char>(i) + std::string(1, '\0')] = "v";
    data[std::string("\x00\xff", 2) + static_cast<char>(i)] = "w";
  }
  Fill(store, data);
  std::map<std::string, std::string> seen;
  for (std::uint32_t slot = 0; slot < kSlots; ++slot) {
    auto entries = ScanAll(store, slot, 1);
    for (std::size_t i = 1; i < entries.size(); ++i) {
      EXPECT_LT(entries[i - 1].first, entries[i].first);
    }
    for (const auto& kv : entries) {
      seen.insert(kv);
    }
  }
  EXPECT_EQ(seen, data);
}

TEST(KvSlot, ChecksumMatchesFormatAndIsOrderIndependent) {
  auto data = RandomData(600, 2);
  std::vector<std::pair<std::string, std::string>> items(data.begin(), data.end());
  KvStore a;
  KvStore b;
  for (const auto& kv : items) {
    a.Put(kv.first, kv.second);
  }
  std::reverse(items.begin(), items.end());
  for (const auto& kv : items) {
    b.Put(kv.first, kv.second);
  }
  std::size_t total = 0;
  for (std::uint32_t slot = 0; slot < kSlots; ++slot) {
    auto da = a.SlotChecksum(slot);
    auto db = b.SlotChecksum(slot);
    EXPECT_EQ(da.count, db.count);
    EXPECT_EQ(da.crc, db.crc);
    auto entries = ScanAll(a, slot, 1 << 20);
    EXPECT_EQ(da.count, entries.size());
    EXPECT_EQ(da.crc, ExpectedCrc(entries));
    total += da.count;
  }
  EXPECT_EQ(total, data.size());
}

TEST(KvSlot, ChecksumDetectsOneByteDifference) {
  KvStore a;
  KvStore b;
  std::string key = KeyInSlot(5, 0);
  a.Put(key, "abcdef");
  b.Put(key, "abcdeg");
  auto da = a.SlotChecksum(5);
  auto db = b.SlotChecksum(5);
  EXPECT_EQ(da.count, db.count);
  EXPECT_NE(da.crc, db.crc);
}

TEST(KvSlot, ChecksumOfEmptySlot) {
  KvStore store;
  auto digest = store.SlotChecksum(11);
  EXPECT_EQ(digest.count, 0U);
  EXPECT_EQ(digest.crc, kvstore::Crc32(""));
}

TEST(KvSlot, DeleteSlotRemovesOnlyThatSlot) {
  auto data = RandomData(1000, 3);
  KvStore store;
  Fill(store, data);
  const std::uint32_t victim = 42;
  KvStore rest;
  std::size_t removed_expected = 0;
  for (const auto& [k, v] : data) {
    if (SlotOf(k) == victim) {
      ++removed_expected;
    } else {
      rest.Put(k, v);
    }
  }
  ASSERT_GT(removed_expected, 0U);
  auto others_before = store.SlotChecksum(43);
  EXPECT_EQ(store.DeleteSlot(victim), removed_expected);
  EXPECT_EQ(store.Size(), data.size() - removed_expected);
  EXPECT_EQ(store.ApproxBytes(), rest.ApproxBytes());
  EXPECT_EQ(store.SlotChecksum(victim).count, 0U);
  EXPECT_TRUE(store.ScanSlot(victim, "", 100).entries.empty());
  EXPECT_EQ(store.SlotChecksum(43).crc, others_before.crc);
  EXPECT_EQ(store.Serialize(), rest.Serialize());
  EXPECT_EQ(store.DeleteSlot(victim), 0U);
  // Slot is usable again afterwards.
  std::string key = KeyInSlot(victim, 0);
  store.Put(key, "again");
  EXPECT_EQ(store.Get(key), "again");
  EXPECT_EQ(store.SlotChecksum(victim).count, 1U);
}

TEST(KvSlot, SerializeIsByteIdenticalToPreSlotFormat) {
  KvStore store;
  store.Put("banana", "yellow");
  store.Put("apple", "red");
  store.Put(std::string("a\0b", 3), "nul");
  store.Put("\xff\xfe", "hi");
  store.Put("zed", "");
  // Produced by the pre-slot (single unordered_map) implementation.
  const std::string_view kGolden =
      "\x05\x00\x00\x00\x00\x00\x00\x00"
      "\x03\x00\x00\x00\x61\x00\x62\x03\x00\x00\x00\x6e\x75\x6c"
      "\x05\x00\x00\x00\x61\x70\x70\x6c\x65\x03\x00\x00\x00\x72\x65\x64"
      "\x06\x00\x00\x00\x62\x61\x6e\x61\x6e\x61\x06\x00\x00\x00\x79\x65\x6c\x6c\x6f\x77"
      "\x03\x00\x00\x00\x7a\x65\x64\x00\x00\x00\x00"
      "\x02\x00\x00\x00\xff\xfe\x02\x00\x00\x00\x68\x69";
  const std::string golden(kGolden.data(), 81);
  ASSERT_EQ(golden.size(), 81U);
  EXPECT_EQ(store.Serialize(), golden);
  EXPECT_EQ(store.Capture()(), golden);
  KvStore restored;
  restored.Restore(golden);
  EXPECT_EQ(restored.Serialize(), golden);
  EXPECT_EQ(restored.Size(), 5U);
  EXPECT_EQ(restored.Get("apple"), "red");
}

TEST(KvSlot, SerializeIsGloballySortedAcrossSlots) {
  KvStore store;
  auto data = RandomData(500, 4);
  Fill(store, data);
  std::string want(8, '\0');
  want[0] = static_cast<char>(data.size() & 0xFF);
  want[1] = static_cast<char>((data.size() >> 8) & 0xFF);
  for (const auto& [k, v] : data) {
    want += U32(static_cast<std::uint32_t>(k.size())) + k;
    want += U32(static_cast<std::uint32_t>(v.size())) + v;
  }
  EXPECT_EQ(store.Serialize(), want);
  EXPECT_EQ(store.Capture()(), want);
}

TEST(KvSlot, ConcurrentReadersWithWriter) {
  KvStore store;
  std::atomic<bool> stop{false};
  std::atomic<int> bad{0};
  std::vector<std::thread> readers;
  readers.reserve(3);
  for (int t = 0; t < 3; ++t) {
    readers.emplace_back([&store, &stop, &bad, t] {
      auto slot = static_cast<std::uint32_t>(t);
      while (!stop.load()) {
        auto entries = ScanAll(store, slot, 16);
        for (std::size_t i = 1; i < entries.size(); ++i) {
          if (!(entries[i - 1].first < entries[i].first)) {
            bad.fetch_add(1);
          }
        }
        store.SlotChecksum(slot);
      }
    });
  }
  std::thread writer([&store, &stop] {
    for (int round = 0; round < 30; ++round) {
      for (std::uint32_t slot = 0; slot < 3; ++slot) {
        for (int i = 0; i < 20; ++i) {
          store.Put(KeyInSlot(slot, i), "v" + std::to_string(round));
        }
      }
      for (std::uint32_t slot = 0; slot < 3; ++slot) {
        for (int i = 0; i < 20; i += 2) {
          store.Delete(KeyInSlot(slot, i));
        }
      }
      store.DeleteSlot(1);
    }
    stop.store(true);
  });
  writer.join();
  for (auto& r : readers) {
    r.join();
  }
  EXPECT_EQ(bad.load(), 0);
}
