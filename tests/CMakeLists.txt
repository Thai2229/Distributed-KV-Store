add_executable(kvstore_tests version_test.cpp kv_store_test.cpp thread_pool_test.cpp
    wal_test.cpp durable_kv_store_test.cpp raft_election_test.cpp
    raft_replication_test.cpp raft_read_test.cpp)
target_link_libraries(kvstore_tests PRIVATE kvstore_core GTest::gtest_main)
include(GoogleTest)
gtest_discover_tests(kvstore_tests)
