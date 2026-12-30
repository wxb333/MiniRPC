cmake_minimum_required(VERSION 3.16)
project(MiniRPC VERSION 1.0.0 LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)
set(CMAKE_POSITION_INDEPENDENT_CODE ON)

if(NOT CMAKE_BUILD_TYPE AND NOT CMAKE_CONFIGURATION_TYPES)
  set(CMAKE_BUILD_TYPE Release CACHE STRING "Build type" FORCE)
endif()

option(MINIRPC_BUILD_TESTS "Build MiniRPC tests" ON)
option(MINIRPC_BUILD_EXAMPLES "Build MiniRPC examples" ON)
option(MINIRPC_BUILD_BENCH "Build MiniRPC benchmark client" ON)

set(MINIRPC_DEPS_PREFIX "${CMAKE_CURRENT_SOURCE_DIR}/.deps/install"
    CACHE PATH "Prefix containing private project dependencies")
set(MINIRPC_BOOST_INCLUDE_DIR "${CMAKE_CURRENT_SOURCE_DIR}/.deps/boost"
    CACHE PATH "Boost headers used by Muduo v1.0.9")

find_package(Threads REQUIRED)
find_package(Protobuf CONFIG REQUIRED
             HINTS "${MINIRPC_DEPS_PREFIX}/lib/cmake/protobuf")

find_library(MINIRPC_MUDUO_NET_LIBRARY
             NAMES muduo_net
             PATHS "${MINIRPC_DEPS_PREFIX}/lib"
             NO_DEFAULT_PATH)
find_library(MINIRPC_MUDUO_BASE_LIBRARY
             NAMES muduo_base
             PATHS "${MINIRPC_DEPS_PREFIX}/lib"
             NO_DEFAULT_PATH)
find_path(MINIRPC_MUDUO_INCLUDE_DIR
          NAMES muduo/net/EventLoop.h
          PATHS "${MINIRPC_DEPS_PREFIX}/include"
          NO_DEFAULT_PATH)

if(NOT MINIRPC_MUDUO_NET_LIBRARY OR NOT MINIRPC_MUDUO_BASE_LIBRARY OR
   NOT MINIRPC_MUDUO_INCLUDE_DIR)
  message(FATAL_ERROR
    "Muduo core was not found under ${MINIRPC_DEPS_PREFIX}. "
    "Run scripts/bootstrap_deps.sh inside WSL first (see README).")
endif()
if(NOT EXISTS "${MINIRPC_BOOST_INCLUDE_DIR}/boost/version.hpp")
  message(FATAL_ERROR
    "Boost headers were not found at ${MINIRPC_BOOST_INCLUDE_DIR}. "
    "Run scripts/fetch_boost.py and extract the boost/ directory there.")
endif()

set(MINIRPC_PROTO_DIR "${CMAKE_CURRENT_SOURCE_DIR}/proto")
set(MINIRPC_GENERATED_DIR "${CMAKE_CURRENT_BINARY_DIR}/generated")
file(MAKE_DIRECTORY "${MINIRPC_GENERATED_DIR}")
set(MINIRPC_PROTO_SOURCES
    "${MINIRPC_PROTO_DIR}/minirpc.proto"
    "${MINIRPC_PROTO_DIR}/echo.proto"
    "${MINIRPC_PROTO_DIR}/stats.proto")
set(MINIRPC_GENERATED_SOURCES
    "${MINIRPC_GENERATED_DIR}/minirpc.pb.cc"
    "${MINIRPC_GENERATED_DIR}/echo.pb.cc"
    "${MINIRPC_GENERATED_DIR}/stats.pb.cc")
set(MINIRPC_GENERATED_HEADERS
    "${MINIRPC_GENERATED_DIR}/minirpc.pb.h"
    "${MINIRPC_GENERATED_DIR}/echo.pb.h"
    "${MINIRPC_GENERATED_DIR}/stats.pb.h")

add_custom_command(
  OUTPUT ${MINIRPC_GENERATED_SOURCES} ${MINIRPC_GENERATED_HEADERS}
  COMMAND protobuf::protoc
          --cpp_out=${MINIRPC_GENERATED_DIR}
          -I ${MINIRPC_PROTO_DIR}
          ${MINIRPC_PROTO_SOURCES}
  DEPENDS ${MINIRPC_PROTO_SOURCES}
  COMMENT "Generating MiniRPC protobuf messages"
  VERBATIM)

add_library(minirpc STATIC
  src/status.cc
  src/envelope.cc
  src/frame.cc
  src/service_registry.cc
  src/service_discovery.cc
  src/thread_pool.cc
  src/rpc_channel.cc
  src/rpc_client.cc
  src/rpc_server.cc
  ${MINIRPC_GENERATED_SOURCES}
)
target_include_directories(minirpc
  PUBLIC
    $<BUILD_INTERFACE:${CMAKE_CURRENT_SOURCE_DIR}/include>
    $<BUILD_INTERFACE:${MINIRPC_GENERATED_DIR}>
    $<BUILD_INTERFACE:${MINIRPC_MUDUO_INCLUDE_DIR}>
    $<BUILD_INTERFACE:${MINIRPC_BOOST_INCLUDE_DIR}>
    $<INSTALL_INTERFACE:include>
  PRIVATE
    ${Protobuf_INCLUDE_DIRS}
)
target_link_libraries(minirpc
  PUBLIC
    protobuf::libprotobuf
    Threads::Threads
    "${MINIRPC_MUDUO_NET_LIBRARY}"
    "${MINIRPC_MUDUO_BASE_LIBRARY}"
)
# Muduo's public headers choose muduo::string based on this macro. Both the
# library and every consumer must see the same definition (std::string ABI).
target_compile_definitions(minirpc PUBLIC MUDUO_STD_STRING)
target_compile_options(minirpc PRIVATE -Wall -Wextra -Wpedantic -Wshadow)

# Business examples live outside the framework library; tests may link this
# helper target so that the exact same handlers are exercised.
add_library(minirpc_demo_services STATIC
  examples/echo_service.cc
  examples/stats_service.cc
)
target_include_directories(minirpc_demo_services PUBLIC
  ${CMAKE_CURRENT_SOURCE_DIR}/examples
)
target_link_libraries(minirpc_demo_services PUBLIC minirpc)
target_compile_options(minirpc_demo_services PRIVATE
  -Wall -Wextra -Wpedantic -Wshadow)

if(MINIRPC_BUILD_EXAMPLES)
  add_executable(minirpc_echo_server examples/echo_server_main.cpp)
  target_link_libraries(minirpc_echo_server PRIVATE minirpc_demo_services)
  add_executable(minirpc_stats_server examples/stats_server_main.cpp)
  target_link_libraries(minirpc_stats_server PRIVATE minirpc_demo_services)
  add_executable(minirpc_echo_client examples/echo_client_main.cpp)
  target_link_libraries(minirpc_echo_client PRIVATE minirpc_demo_services)
  add_executable(minirpc_stats_client examples/stats_client_main.cpp)
  target_link_libraries(minirpc_stats_client PRIVATE minirpc_demo_services)
  add_executable(minirpc_demo examples/demo_main.cpp)
  target_link_libraries(minirpc_demo PRIVATE minirpc_demo_services)
  foreach(example_target
          minirpc_echo_server minirpc_stats_server
          minirpc_echo_client minirpc_stats_client minirpc_demo)
    target_compile_options(${example_target} PRIVATE
      -Wall -Wextra -Wpedantic -Wshadow)
  endforeach()
endif()

if(MINIRPC_BUILD_TESTS)
  find_package(GTest CONFIG REQUIRED
               HINTS "${MINIRPC_DEPS_PREFIX}/lib/cmake/GTest")
  enable_testing()

  add_executable(minirpc_test_frame tests/test_frame.cc)
  target_link_libraries(minirpc_test_frame PRIVATE minirpc GTest::gtest_main)
  add_test(NAME frame COMMAND minirpc_test_frame)

  add_executable(minirpc_test_thread_pool tests/test_thread_pool.cc)
  target_link_libraries(minirpc_test_thread_pool
                        PRIVATE minirpc GTest::gtest_main)
  add_test(NAME thread_pool COMMAND minirpc_test_thread_pool)

  add_executable(minirpc_test_service_registry tests/test_service_registry.cc)
  target_link_libraries(minirpc_test_service_registry
                        PRIVATE minirpc GTest::gtest_main)
  add_test(NAME service_registry COMMAND minirpc_test_service_registry)

  add_executable(minirpc_test_load_balancer tests/test_load_balancer.cc)
  target_link_libraries(minirpc_test_load_balancer
                        PRIVATE minirpc GTest::gtest_main)
  add_test(NAME load_balancer COMMAND minirpc_test_load_balancer)

  add_executable(minirpc_test_stats_service tests/test_stats_service.cc)
  target_link_libraries(minirpc_test_stats_service
                        PRIVATE minirpc_demo_services GTest::gtest_main)
  add_test(NAME stats_service COMMAND minirpc_test_stats_service)

  add_executable(minirpc_test_rpc_integration tests/rpc_integration_test.cc)
  target_link_libraries(minirpc_test_rpc_integration
                        PRIVATE minirpc_demo_services GTest::gtest_main)
  add_test(NAME rpc_integration COMMAND minirpc_test_rpc_integration)

  if(TARGET minirpc_echo_server)
    add_executable(minirpc_test_process_reconnect
                   tests/process_reconnect_test.cc)
    target_link_libraries(minirpc_test_process_reconnect
                          PRIVATE minirpc_demo_services GTest::gtest_main)
    add_test(NAME process_reconnect COMMAND minirpc_test_process_reconnect)
    set_tests_properties(process_reconnect PROPERTIES TIMEOUT 40)
  endif()

  set_tests_properties(
    frame thread_pool service_registry load_balancer stats_service
    PROPERTIES TIMEOUT 30)
  set_tests_properties(rpc_integration PROPERTIES TIMEOUT 60)
endif()

if(MINIRPC_BUILD_BENCH)
  add_executable(minirpc_bench bench/minirpc_bench.cpp)
  target_include_directories(minirpc_bench PRIVATE
    ${CMAKE_CURRENT_SOURCE_DIR}/examples)
  target_link_libraries(minirpc_bench PRIVATE minirpc_demo_services)
  target_compile_options(minirpc_bench PRIVATE
    -Wall -Wextra -Wpedantic -Wshadow)
endif()
