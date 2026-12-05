cmake_minimum_required(VERSION 3.20)
project(kvstore LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)
set(CMAKE_EXPORT_COMPILE_COMMANDS ON)
add_compile_options(-Wall -Wextra -Wpedantic -Werror)

add_library(kvstore_core STATIC src/version.cpp src/kv_store.cpp src/thread_pool.cpp src/wal.cpp
    src/durable_kv_store.cpp src/raft.cpp)
target_include_directories(kvstore_core PUBLIC include)
find_package(Threads REQUIRED)
target_link_libraries(kvstore_core PUBLIC Threads::Threads)

find_package(GTest REQUIRED)
enable_testing()
add_subdirectory(tests)
