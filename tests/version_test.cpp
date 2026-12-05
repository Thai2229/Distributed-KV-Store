#include "kvstore/version.h"

#include <gtest/gtest.h>

TEST(Version, ReturnsCurrentVersion) { EXPECT_EQ(kvstore::version(), "0.1.0"); }
