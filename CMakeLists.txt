cmake_minimum_required(VERSION 3.20)
project(kvstore LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)
set(CMAKE_EXPORT_COMPILE_COMMANDS ON)
add_compile_options(-Wall -Wextra -Wpedantic -Werror)

add_library(kvstore_core STATIC src/version.cpp)
target_include_directories(kvstore_core PUBLIC include)

find_package(GTest REQUIRED)
enable_testing()
add_subdirectory(tests)
