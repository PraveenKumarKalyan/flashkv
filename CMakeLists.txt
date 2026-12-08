cmake_minimum_required(VERSION 3.20)
project(flashkv VERSION 0.1.0 LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)
set(CMAKE_EXPORT_COMPILE_COMMANDS ON)

find_program(CCACHE_PROGRAM ccache)
if(CCACHE_PROGRAM)
  set(CMAKE_CXX_COMPILER_LAUNCHER "${CCACHE_PROGRAM}")
endif()

set(FLASHKV_SANITIZER "NONE" CACHE STRING "Sanitizer mode: NONE, TSAN, ASAN")
set_property(CACHE FLASHKV_SANITIZER PROPERTY STRINGS NONE TSAN ASAN)

if(FLASHKV_SANITIZER STREQUAL "TSAN")
  add_compile_options(-fsanitize=thread -fno-omit-frame-pointer -g)
  add_link_options(-fsanitize=thread)
elseif(FLASHKV_SANITIZER STREQUAL "ASAN")
  add_compile_options(-fsanitize=address,undefined -fno-omit-frame-pointer -g)
  add_link_options(-fsanitize=address,undefined)
elseif(NOT FLASHKV_SANITIZER STREQUAL "NONE")
  message(FATAL_ERROR "Unsupported FLASHKV_SANITIZER=${FLASHKV_SANITIZER}")
endif()

find_package(Threads REQUIRED)
if(APPLE AND EXISTS "/opt/homebrew/opt/openssl@3")
  list(APPEND CMAKE_PREFIX_PATH "/opt/homebrew/opt/openssl@3")
elseif(APPLE AND EXISTS "/opt/homebrew/opt/openssl")
  list(APPEND CMAKE_PREFIX_PATH "/opt/homebrew/opt/openssl")
endif()
find_package(OpenSSL REQUIRED)

add_library(flashkv_core STATIC
  src/common/config.cpp
  src/resp/resp.cpp
  src/kv/sharded_store.cpp
  src/net/socket_util.cpp
  src/net/event_loop.cpp
  src/net/tcp_connection.cpp
  src/net/tcp_server.cpp
  src/net/tls_context.cpp
  src/node/resp_server.cpp
  src/node/peer_transport.cpp
  src/node/cluster_node.cpp
  src/raft/rpc_codec.cpp
  src/raft/raft_log.cpp
  src/raft/raft_node.cpp
  src/storage/wal_storage.cpp
)
target_include_directories(flashkv_core PUBLIC ${CMAKE_CURRENT_SOURCE_DIR}/src)
target_compile_options(flashkv_core PRIVATE -Wall -Wextra -Wpedantic)
target_link_libraries(flashkv_core PUBLIC Threads::Threads OpenSSL::SSL OpenSSL::Crypto)

add_executable(flashkv
  src/main.cpp
)
target_link_libraries(flashkv PRIVATE flashkv_core)
target_compile_options(flashkv PRIVATE -Wall -Wextra -Wpedantic)

add_executable(flashkv_bench
  bench/bench_main.cpp
)
target_link_libraries(flashkv_bench PRIVATE flashkv_core)
target_compile_options(flashkv_bench PRIVATE -Wall -Wextra -Wpedantic)

option(FLASHKV_BUILD_TESTS "Build FlashKV unit and simulation tests" ON)
if(FLASHKV_BUILD_TESTS)
  enable_testing()
  find_package(GTest QUIET)
  if(NOT GTest_FOUND)
    set(INSTALL_GTEST OFF CACHE BOOL "" FORCE)
    if(EXISTS "${CMAKE_CURRENT_SOURCE_DIR}/third_party/googletest-1.15.2/CMakeLists.txt")
      add_subdirectory(
        "${CMAKE_CURRENT_SOURCE_DIR}/third_party/googletest-1.15.2"
        "${CMAKE_CURRENT_BINARY_DIR}/_deps/googletest-build"
        EXCLUDE_FROM_ALL
      )
    else()
      include(FetchContent)
      FetchContent_Declare(
        googletest
        URL https://github.com/google/googletest/archive/refs/tags/v1.15.2.tar.gz
        DOWNLOAD_EXTRACT_TIMESTAMP TRUE
      )
      FetchContent_MakeAvailable(googletest)
    endif()
  endif()

  add_executable(flashkv_tests
    tests/smoke_test.cpp
    tests/resp_test.cpp
    tests/kv_test.cpp
    tests/net_test.cpp
    tests/security_test.cpp
    tests/raft_unit_test.cpp
    tests/raft_sim_test.cpp
    tests/storage_test.cpp
    tests/cluster_int_test.cpp
  )
  target_link_libraries(flashkv_tests PRIVATE flashkv_core GTest::gtest_main)
  target_compile_options(flashkv_tests PRIVATE -Wall -Wextra -Wpedantic)

  add_test(NAME flashkv_tests COMMAND flashkv_tests)
endif()
