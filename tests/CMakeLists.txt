add_executable(kvstore_tests version_test.cpp kv_store_test.cpp thread_pool_test.cpp
    wal_test.cpp durable_kv_store_test.cpp raft_election_test.cpp
    raft_replication_test.cpp raft_snapshot_test.cpp raft_install_snapshot_test.cpp raft_read_test.cpp raft_prevote_test.cpp kv_snapshot_test.cpp shard_map_test.cpp kv_slot_test.cpp slot_table_test.cpp admin_token_test.cpp resharder_test.cpp)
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

add_executable(kv_client_tests kv_client_test.cpp)
target_link_libraries(kv_client_tests PRIVATE kvstore_core GTest::gtest_main)
gtest_discover_tests(kv_client_tests PROPERTIES TIMEOUT 300)

add_executable(bench_tests bench_test.cpp)
target_link_libraries(bench_tests PRIVATE kvstore_core GTest::gtest_main)
gtest_discover_tests(bench_tests PROPERTIES TIMEOUT 120)

add_executable(kvctl_process_test kvctl_process_test.cpp)
target_link_libraries(kvctl_process_test PRIVATE kvstore_core GTest::gtest_main)
target_compile_definitions(kvctl_process_test PRIVATE KVSERVER_BINARY="$<TARGET_FILE:kvserver>"
                                                      KVCTL_BINARY="$<TARGET_FILE:kvctl>")
add_dependencies(kvctl_process_test kvserver kvctl)
gtest_discover_tests(kvctl_process_test PROPERTIES TIMEOUT 120)

add_executable(kvserver_snapshot_tests kvserver_snapshot_test.cpp)
target_link_libraries(kvserver_snapshot_tests PRIVATE kvstore_core GTest::gtest_main)
gtest_discover_tests(kvserver_snapshot_tests PROPERTIES TIMEOUT 120)

add_executable(sharded_client_tests sharded_client_test.cpp)
target_link_libraries(sharded_client_tests PRIVATE kvstore_core GTest::gtest_main)
gtest_discover_tests(sharded_client_tests PROPERTIES TIMEOUT 120)

add_executable(sharded_client_dynamic_tests sharded_client_dynamic_test.cpp)
target_link_libraries(sharded_client_dynamic_tests PRIVATE kvstore_core GTest::gtest_main)
gtest_discover_tests(sharded_client_dynamic_tests PROPERTIES TIMEOUT 180)

add_executable(sharded_e2e_process_test sharded_e2e_process_test.cpp)
target_link_libraries(sharded_e2e_process_test PRIVATE kvstore_core GTest::gtest_main)
target_compile_definitions(sharded_e2e_process_test PRIVATE KVSERVER_BINARY="$<TARGET_FILE:kvserver>"
                                                            KVCTL_BINARY="$<TARGET_FILE:kvctl>")
add_dependencies(sharded_e2e_process_test kvserver kvctl)
gtest_discover_tests(sharded_e2e_process_test PROPERTIES TIMEOUT 180)

add_executable(kvserver_shard_tests kvserver_shard_test.cpp)
target_link_libraries(kvserver_shard_tests PRIVATE kvstore_core GTest::gtest_main)
target_compile_definitions(kvserver_shard_tests PRIVATE KVSERVER_BINARY="$<TARGET_FILE:kvserver>")
add_dependencies(kvserver_shard_tests kvserver)
gtest_discover_tests(kvserver_shard_tests PROPERTIES TIMEOUT 120)

add_executable(kvserver_slot_tests kvserver_slot_test.cpp)
target_link_libraries(kvserver_slot_tests PRIVATE kvstore_core GTest::gtest_main)
target_compile_definitions(kvserver_slot_tests PRIVATE KVSERVER_BINARY="$<TARGET_FILE:kvserver>")
add_dependencies(kvserver_slot_tests kvserver)
gtest_discover_tests(kvserver_slot_tests PROPERTIES TIMEOUT 180)

add_executable(metrics_tests metrics_test.cpp)
target_link_libraries(metrics_tests PRIVATE kvstore_core GTest::gtest_main)
gtest_discover_tests(metrics_tests PROPERTIES TIMEOUT 300)

add_executable(metrics_ctl_tests metrics_ctl_test.cpp)
target_link_libraries(metrics_ctl_tests PRIVATE kvstore_core GTest::gtest_main)
target_compile_definitions(metrics_ctl_tests PRIVATE KVSERVER_BINARY="$<TARGET_FILE:kvserver>"
                                                     KVCTL_BINARY="$<TARGET_FILE:kvctl>")
add_dependencies(metrics_ctl_tests kvserver kvctl)
gtest_discover_tests(metrics_ctl_tests PROPERTIES TIMEOUT 180)

add_executable(resharder_cluster_tests resharder_cluster_test.cpp)
target_link_libraries(resharder_cluster_tests PRIVATE kvstore_core GTest::gtest_main)
gtest_discover_tests(resharder_cluster_tests PROPERTIES TIMEOUT 300)

add_executable(reshard_ctl_tests reshard_ctl_test.cpp)
target_link_libraries(reshard_ctl_tests PRIVATE kvstore_core GTest::gtest_main)
target_compile_definitions(reshard_ctl_tests PRIVATE KVSERVER_BINARY="$<TARGET_FILE:kvserver>"
                                                     KVCTL_BINARY="$<TARGET_FILE:kvctl>")
add_dependencies(reshard_ctl_tests kvserver kvctl)
gtest_discover_tests(reshard_ctl_tests PROPERTIES TIMEOUT 300)

add_executable(reshard_load_tests reshard_load_test.cpp)
target_link_libraries(reshard_load_tests PRIVATE kvstore_core GTest::gtest_main)
target_compile_definitions(reshard_load_tests PRIVATE KVSERVER_BINARY="$<TARGET_FILE:kvserver>"
                                                      KVCTL_BINARY="$<TARGET_FILE:kvctl>")
add_dependencies(reshard_load_tests kvserver kvctl)
gtest_discover_tests(reshard_load_tests PROPERTIES TIMEOUT 300)
