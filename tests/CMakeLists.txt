add_executable(kvstore_tests version_test.cpp kv_store_test.cpp thread_pool_test.cpp
    wal_test.cpp durable_kv_store_test.cpp raft_election_test.cpp
    raft_replication_test.cpp raft_read_test.cpp)
target_link_libraries(kvstore_tests PRIVATE kvstore_core GTest::gtest_main)
include(GoogleTest)
gtest_discover_tests(kvstore_tests)

add_executable(raft_hardening_tests raft_hardening_test.cpp)
target_link_libraries(raft_hardening_tests PRIVATE kvstore_core GTest::gtest_main)
gtest_discover_tests(raft_hardening_tests PROPERTIES TIMEOUT 120)

add_executable(grpc_tests grpc_test.cpp)
target_link_libraries(grpc_tests PRIVATE kvstore_core GTest::gtest_main)
gtest_discover_tests(grpc_tests PROPERTIES TIMEOUT 300)

add_executable(kvserver_process_test kvserver_process_test.cpp)
target_link_libraries(kvserver_process_test PRIVATE kvstore_core GTest::gtest_main)
target_compile_definitions(kvserver_process_test PRIVATE KVSERVER_BINARY="$<TARGET_FILE:kvserver>")
add_dependencies(kvserver_process_test kvserver)
gtest_discover_tests(kvserver_process_test PROPERTIES TIMEOUT 120)
