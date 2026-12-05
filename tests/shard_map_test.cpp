#include "kvstore/shard_map.h"

#include <gtest/gtest.h>

#include <algorithm>
#include <cstdint>
#include <optional>
#include <random>
#include <stdexcept>
#include <string>
#include <vector>

namespace kvstore {
namespace {

// Known vectors (FNV-1a 64 over raw bytes; slot = hash % 256). Independent Python check:
//   h = 14695981039346656037
//   for c in data: h ^= c; h = (h * 1099511628211) & (2**64 - 1)
//   slot = h % 256
// ""            -> 14695981039346656037 -> 37
// "a"           -> 12638187200555641996 -> 140
// "foo"         -> 15902901984413996407 -> 119
// "greeting"    -> 15842577513599806198 -> 246
// "k\xff" "z"   ->  4335362361955854991 -> 143
// "x" * 1024    ->  5890642412647445285 -> 37
TEST(SlotOfTest, KnownVectors) {
  EXPECT_EQ(SlotOf(""), 37u);
  EXPECT_EQ(SlotOf("a"), 140u);
  EXPECT_EQ(SlotOf("foo"), 119u);
  EXPECT_EQ(SlotOf("greeting"), 246u);
  EXPECT_EQ(SlotOf(std::string("k\xff"
                               "z",
                               3)),
            143u);
  EXPECT_EQ(SlotOf(std::string(1024, 'x')), 37u);
}

TEST(SlotOfTest, DeterministicAndInRange) {
  std::mt19937 rng(1);
  for (int i = 0; i < 1000; ++i) {
    std::string key(rng() % 40, 'a');
    for (char& c : key) {
      c = static_cast<char>(rng());
    }
    EXPECT_LT(SlotOf(key), kSlots);
    EXPECT_EQ(SlotOf(key), SlotOf(key));
  }
}

TEST(SlotOfTest, EmbeddedNulIsHashed) {
  EXPECT_NE(SlotOf(std::string("a\0b", 3)), SlotOf(std::string("a\0c", 3)));
}

ShardMap MustParse(const std::string& spec) {
  std::optional<ShardMap> m = ShardMap::Parse(spec);
  if (!m.has_value()) {
    throw std::runtime_error("spec should parse: " + spec);
  }
  return *m;
}

std::string SpecFor(int n) {
  std::string spec;
  for (int i = 0; i < n; ++i) {
    if (i > 0) {
      spec += ";";
    }
    spec += std::to_string(i) + "=h" + std::to_string(i) + ":" + std::to_string(1000 + i);
  }
  return spec;
}

std::string EndpointList(int n) {
  std::string s;
  for (int i = 0; i < n; ++i) {
    if (i > 0) {
      s += ",";
    }
    s += "h" + std::to_string(i) + ":" + std::to_string(i + 1);
  }
  return s;
}

TEST(ShardMapTest, SingleIsOneShardNoEndpoints) {
  ShardMap m = ShardMap::Single();
  EXPECT_EQ(m.ShardCount(), 1u);
  EXPECT_TRUE(m.Endpoints(0).empty());
  for (uint32_t s = 0; s < kSlots; ++s) {
    EXPECT_EQ(m.ShardOfSlot(s), 0u);
  }
  EXPECT_EQ(m.ShardOf("anything"), 0u);
}

TEST(ShardMapTest, RangesAreContiguousBalancedAndCoverAllSlots) {
  for (int n = 1; n <= 64; ++n) {
    ShardMap m = MustParse(SpecFor(n));
    const auto count = static_cast<uint32_t>(n);
    ASSERT_EQ(m.ShardCount(), count);
    std::vector<uint32_t> counts(count, 0);
    uint32_t prev = 0;
    for (uint32_t slot = 0; slot < kSlots; ++slot) {
      uint32_t shard = m.ShardOfSlot(slot);
      ASSERT_LT(shard, count);
      ASSERT_GE(shard, prev) << "ranges must be contiguous and ascending";
      prev = shard;
      ++counts[shard];
    }
    for (uint32_t i = 0; i < count; ++i) {
      uint32_t lo = i * kSlots / count;
      uint32_t hi = (i + 1) * kSlots / count;
      EXPECT_EQ(counts[i], hi - lo) << n << "/" << i;
      EXPECT_EQ(m.ShardOfSlot(lo), i);
    }
    auto [mn, mx] = std::minmax_element(counts.begin(), counts.end());
    EXPECT_LE(*mx - *mn, 1u) << n;
  }
}

TEST(ShardMapTest, ShardOfMatchesSlotOf) {
  ShardMap m = MustParse(SpecFor(5));
  EXPECT_EQ(m.ShardOf("greeting"), m.ShardOfSlot(246));
  EXPECT_EQ(m.ShardOf("greeting"), m.ShardOf("greeting"));
}

TEST(ShardMapTest, KeyDistributionIsNearUniformForThreeShards) {
  ShardMap m = MustParse(SpecFor(3));
  std::mt19937_64 rng(42);
  std::vector<int> counts(3, 0);
  const int kKeys = 100000;
  for (int i = 0; i < kKeys; ++i) {
    ++counts[m.ShardOf("key-" + std::to_string(rng()))];
  }
  for (int c : counts) {
    EXPECT_GT(c, kKeys * 0.8 / 3);
    EXPECT_LT(c, kKeys * 1.2 / 3);
  }
}

TEST(ShardMapTest, ParsesTwoShardSpec) {
  ShardMap m = MustParse("0=a:1,b:2,c:3;1=d:4,e:5,f:65535");
  EXPECT_EQ(m.ShardCount(), 2u);
  EXPECT_EQ(m.Endpoints(0), (std::vector<std::string>{"a:1", "b:2", "c:3"}));
  EXPECT_EQ(m.Endpoints(1), (std::vector<std::string>{"d:4", "e:5", "f:65535"}));
  EXPECT_EQ(m.ShardOfSlot(127), 0u);
  EXPECT_EQ(m.ShardOfSlot(128), 1u);
}

TEST(ShardMapTest, OutOfRangeThrows) {
  ShardMap m = MustParse("0=a:1;1=b:2");
  EXPECT_THROW(m.ShardOfSlot(kSlots), std::out_of_range);
  EXPECT_THROW(m.ShardOfSlot(UINT32_MAX), std::out_of_range);
  EXPECT_THROW(m.Endpoints(2), std::out_of_range);
  EXPECT_NO_THROW(m.ShardOfSlot(kSlots - 1));
  EXPECT_NO_THROW(m.Endpoints(1));
  EXPECT_THROW(ShardMap::Single().Endpoints(1), std::out_of_range);
}

TEST(ShardMapParseTest, RejectsMalformed) {
  const std::vector<std::string> bad = {
      "",                          // empty
      "0=",                        // no endpoints
      "0=a:1;",                    // trailing separator
      ";0=a:1",                    // leading separator
      "0=a:1;;1=b:2",              // empty segment
      "0=a:1,",                    // trailing comma
      "0=,a:1",                    // empty endpoint
      "0=a:1,,b:2",                // empty endpoint
      "a:1",                       // no shard id
      "0=[::1]:5000",              // IPv6 literals are rejected
      "0=[2001:db8::1]:9000",      // IPv6 literals are rejected
      "=a:1",                      // empty shard id
      "0a:1",                      // missing '='
      "0=a:1=b:2",                 // two '='
      "1=a:1",                     // does not start at 0
      "0=a:1;2=b:2",               // gap
      "1=a:1;0=b:2",               // out of order
      "0=a:1;0=b:2",               // repeated id
      "00=a:1",                    // non-canonical id
      "+0=a:1",                    // sign
      "-0=a:1",                    // sign
      "x=a:1",                     // non-numeric id
      "0=a",                       // no port
      "0=a:",                      // empty port
      "0=:1",                      // empty host
      "0=a:0",                     // port 0
      "0=a:65536",                 // port too big
      "0=a:99999999999999999999",  // port overflow
      "0=a:-1",                    // negative port
      "0=a:+1",                    // signed port
      "0=a:1x",                    // non-numeric port
      "0=a:1:2",                   // extra colon
      "0=a b:1",                   // space
      "0= a:1",                    // leading space
      "0=a:1 ",                    // trailing space
      "0=a:1\n",                   // newline
      "0=a\t:1",                   // tab
      std::string("0=a\0b:1", 7),  // NUL
      "0=a\x01:1",                 // control char
      "0=a\x7f:1",                 // DEL
      "0=a:1,a:1",                 // duplicate within shard
      "0=a:1;1=a:1",               // duplicate across shards
      "0=a:1,b:2;1=c:3,b:2",       // duplicate across shards
  };
  for (const std::string& spec : bad) {
    EXPECT_FALSE(ShardMap::Parse(spec).has_value()) << "spec: " << spec;
  }
}

TEST(ShardMapParseTest, ShardCountBounds) {
  EXPECT_TRUE(ShardMap::Parse(SpecFor(1)).has_value());
  EXPECT_TRUE(ShardMap::Parse(SpecFor(64)).has_value());
  EXPECT_FALSE(ShardMap::Parse(SpecFor(65)).has_value());
}

TEST(ShardMapParseTest, EndpointsPerShardBounds) {
  EXPECT_TRUE(ShardMap::Parse("0=" + EndpointList(1)).has_value());
  EXPECT_TRUE(ShardMap::Parse("0=" + EndpointList(16)).has_value());
  EXPECT_FALSE(ShardMap::Parse("0=" + EndpointList(17)).has_value());
}

TEST(ShardMapParseTest, SpecLengthBound) {
  // One shard, one endpoint "hhh...:1" padded to an exact total length.
  auto spec_of_len = [](size_t len) {
    std::string prefix = "0=";
    std::string suffix = ":1";
    return prefix + std::string(len - prefix.size() - suffix.size(), 'h') + suffix;
  };
  EXPECT_TRUE(ShardMap::Parse(spec_of_len(4096)).has_value());
  EXPECT_FALSE(ShardMap::Parse(spec_of_len(4097)).has_value());
}

// Calls the free function kvstore::ShardOfSlot(slot, count) once it exists; until then the test
// fails at run time instead of breaking the build.
template <class Slot>
uint32_t FreeShardOfSlot(Slot slot, uint32_t count) {
  if constexpr (requires { ShardOfSlot(slot, count); }) {
    return ShardOfSlot(slot, count);
  } else {
    ADD_FAILURE() << "free function uint32_t ShardOfSlot(uint32_t slot, uint32_t count) missing";
    return 0;
  }
}

TEST(ShardOfSlotFreeFunctionTest, MatchesParsedMapForEveryCountAndSlot) {
  for (uint32_t count = 1; count <= 64; ++count) {
    ShardMap map = MustParse(SpecFor(static_cast<int>(count)));
    for (uint32_t slot = 0; slot < kSlots; ++slot) {
      ASSERT_EQ(FreeShardOfSlot(slot, count), map.ShardOfSlot(slot))
          << "count " << count << " slot " << slot;
    }
  }
}

TEST(ShardOfSlotFreeFunctionTest, ThrowsOutOfRangeOnBadArguments) {
  EXPECT_THROW(FreeShardOfSlot(kSlots, 3), std::out_of_range);
  EXPECT_THROW(FreeShardOfSlot(UINT32_MAX, 3), std::out_of_range);
  EXPECT_THROW(FreeShardOfSlot(uint32_t{0}, 0), std::out_of_range);
  EXPECT_THROW(FreeShardOfSlot(uint32_t{0}, 65), std::out_of_range);
  EXPECT_THROW(FreeShardOfSlot(uint32_t{0}, UINT32_MAX), std::out_of_range);
  EXPECT_EQ(FreeShardOfSlot(kSlots - 1, 64), 63U);
  EXPECT_EQ(FreeShardOfSlot(uint32_t{0}, 64), 0U);
}

}  // namespace
}  // namespace kvstore
