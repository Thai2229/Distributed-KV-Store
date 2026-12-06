cmake_minimum_required(VERSION 3.20)
project(kvstore LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)
set(CMAKE_EXPORT_COMPILE_COMMANDS ON)
add_compile_options(-Wall -Wextra -Wpedantic -Werror)

find_package(Threads REQUIRED)
find_package(Protobuf REQUIRED)
find_package(gRPC CONFIG REQUIRED)

# Generated sources live in the build dir; they are built without warning flags.
set(KV_GEN_DIR ${CMAKE_BINARY_DIR}/gen)
set(KV_GEN_SRCS ${KV_GEN_DIR}/kv.pb.cc ${KV_GEN_DIR}/kv.grpc.pb.cc)
file(MAKE_DIRECTORY ${KV_GEN_DIR})
add_custom_command(
    OUTPUT ${KV_GEN_SRCS} ${KV_GEN_DIR}/kv.pb.h ${KV_GEN_DIR}/kv.grpc.pb.h
    COMMAND protobuf::protoc --proto_path=${CMAKE_SOURCE_DIR}/proto --cpp_out=${KV_GEN_DIR}
            --grpc_out=${KV_GEN_DIR}
            --plugin=protoc-gen-grpc=$<TARGET_FILE:gRPC::grpc_cpp_plugin>
            ${CMAKE_SOURCE_DIR}/proto/kv.proto
    DEPENDS ${CMAKE_SOURCE_DIR}/proto/kv.proto
    VERBATIM)
set_source_files_properties(${KV_GEN_SRCS} PROPERTIES COMPILE_OPTIONS "-w")

add_library(kvstore_core STATIC src/version.cpp src/kv_store.cpp src/thread_pool.cpp src/wal.cpp src/snapshot_file.cpp src/shard_map.cpp src/slot_table.cpp src/admin_token.cpp
    src/durable_kv_store.cpp src/raft.cpp src/grpc_transport.cpp src/kv_server.cpp src/kv_client.cpp src/bench.cpp src/sharded_client.cpp src/resharder.cpp
    ${KV_GEN_SRCS})
target_include_directories(kvstore_core PUBLIC include)
target_include_directories(kvstore_core SYSTEM PUBLIC ${KV_GEN_DIR})
target_link_libraries(kvstore_core PUBLIC Threads::Threads gRPC::grpc++ protobuf::libprotobuf)

add_executable(kvserver src/main.cpp)
target_link_libraries(kvserver PRIVATE kvstore_core)

add_executable(kvctl src/kvctl.cpp)
target_link_libraries(kvctl PRIVATE kvstore_core)

find_package(GTest REQUIRED)
enable_testing()
add_subdirectory(tests)
