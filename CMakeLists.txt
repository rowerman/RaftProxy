cmake_minimum_required(VERSION 3.20)

if(NOT DEFINED VCPKG_INSTALLED_DIR)
  if(DEFINED ENV{VCPKG_ROOT})
    set(VCPKG_INSTALLED_DIR "$ENV{VCPKG_ROOT}/installed" CACHE PATH
      "vcpkg 安装目录"
    )
  endif()
endif()

set(VCPKG_MANIFEST_INSTALL OFF CACHE BOOL
  "依赖由共享开发环境提供"
)

project(RaftProxy VERSION 0.1.0 LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)
set(CMAKE_EXPORT_COMPILE_COMMANDS ON)

option(ENABLE_ASAN "启用 AddressSanitizer 与 UndefinedBehaviorSanitizer" OFF)
option(ENABLE_TSAN "启用 ThreadSanitizer" OFF)
option(RAFTPROXY_ENABLE_FULL_CLUSTER_TEST
  "启用真实三件套故障与压测测试" ON
)

if(ENABLE_ASAN AND ENABLE_TSAN)
  message(FATAL_ERROR "ENABLE_ASAN 与 ENABLE_TSAN 不能同时启用")
endif()

if(NOT CMAKE_BUILD_TYPE AND NOT CMAKE_CONFIGURATION_TYPES)
  set(CMAKE_BUILD_TYPE Debug CACHE STRING "构建类型" FORCE)
  set_property(CACHE CMAKE_BUILD_TYPE PROPERTY STRINGS
    Debug Release RelWithDebInfo MinSizeRel
  )
endif()

include(CheckCXXSourceCompiles)
set(CMAKE_REQUIRED_QUIET TRUE)
check_cxx_source_compiles([=[
  #include <concepts>
  #include <coroutine>
  #include <span>
  #include <stop_token>

  template <typename T>
  concept SizedType = requires(T value) {
    { value.size() } -> std::convertible_to<std::size_t>;
  };

  int main() {
    std::stop_token token;
    std::coroutine_handle<> handle;
    static_cast<void>(token);
    static_cast<void>(handle);
    return 0;
  }
]=] RAFTPROXY_CXX20_RUNTIME_AVAILABLE)

if(NOT RAFTPROXY_CXX20_RUNTIME_AVAILABLE)
  message(FATAL_ERROR
    "编译器缺少 C++20 <coroutine>、<concepts>、<span> 或 <stop_token> 支持"
  )
endif()

find_package(Protobuf REQUIRED)
find_package(GTest REQUIRED)
find_package(Threads REQUIRED)

set(RAFTKV_SOURCE_DIR "${CMAKE_CURRENT_SOURCE_DIR}/../KV-store" CACHE PATH
  "RaftKV 源码目录"
)
set(RAFTPD_SOURCE_DIR "${CMAKE_CURRENT_SOURCE_DIR}/../RaftPD" CACHE PATH
  "RaftPD 源码目录"
)

get_filename_component(RAFTKV_SOURCE_DIR "${RAFTKV_SOURCE_DIR}" ABSOLUTE)
get_filename_component(RAFTPD_SOURCE_DIR "${RAFTPD_SOURCE_DIR}" ABSOLUTE)

if(NOT EXISTS "${RAFTKV_SOURCE_DIR}/CMakeLists.txt")
  message(FATAL_ERROR
    "未找到 RaftKV 源码目录：RAFTKV_SOURCE_DIR=${RAFTKV_SOURCE_DIR}"
  )
endif()
if(NOT EXISTS "${RAFTPD_SOURCE_DIR}/proto/pd.proto")
  message(FATAL_ERROR
    "未找到 RaftPD 协议文件：${RAFTPD_SOURCE_DIR}/proto/pd.proto"
  )
endif()

include(ExternalProject)

set(RAFTKV_BUILD_DIR "${CMAKE_CURRENT_BINARY_DIR}/raftkv")
set(RAFTKV_LIBRARIES
  raftkv_common
  raftkv_net
  raftkv_proto
  raftkv_rpc
)
set(RAFTKV_BUILD_BYPRODUCTS "")
foreach(raftkv_library IN LISTS RAFTKV_LIBRARIES)
  list(APPEND RAFTKV_BUILD_BYPRODUCTS
    "${RAFTKV_BUILD_DIR}/lib${raftkv_library}.a"
  )
endforeach()

set(RAFTKV_CMAKE_ARGS
  "-DCMAKE_BUILD_TYPE=${CMAKE_BUILD_TYPE}"
  "-DENABLE_ASAN=${ENABLE_ASAN}"
  "-DENABLE_TSAN=${ENABLE_TSAN}"
  "-DVCPKG_MANIFEST_INSTALL=OFF"
)
if(CMAKE_TOOLCHAIN_FILE)
  list(APPEND RAFTKV_CMAKE_ARGS
    "-DCMAKE_TOOLCHAIN_FILE=${CMAKE_TOOLCHAIN_FILE}"
  )
endif()
if(VCPKG_INSTALLED_DIR)
  list(APPEND RAFTKV_CMAKE_ARGS
    "-DVCPKG_INSTALLED_DIR=${VCPKG_INSTALLED_DIR}"
  )
endif()

ExternalProject_Add(raftkv_external
  SOURCE_DIR "${RAFTKV_SOURCE_DIR}"
  BINARY_DIR "${RAFTKV_BUILD_DIR}"
  PREFIX "${CMAKE_CURRENT_BINARY_DIR}/raftkv-external-prefix"
  CMAKE_ARGS ${RAFTKV_CMAKE_ARGS}
  BUILD_COMMAND "${CMAKE_COMMAND}" --build <BINARY_DIR>
    --parallel --target ${RAFTKV_LIBRARIES}
  BUILD_BYPRODUCTS ${RAFTKV_BUILD_BYPRODUCTS}
  INSTALL_COMMAND ""
  UPDATE_COMMAND ""
  EXCLUDE_FROM_ALL
)

foreach(raftkv_library IN LISTS RAFTKV_LIBRARIES)
  add_library(${raftkv_library} STATIC IMPORTED GLOBAL)
  set_target_properties(${raftkv_library} PROPERTIES
    IMPORTED_LOCATION "${RAFTKV_BUILD_DIR}/lib${raftkv_library}.a"
  )
endforeach()

target_include_directories(raftkv_common INTERFACE
  "${RAFTKV_SOURCE_DIR}/include"
)
target_include_directories(raftkv_proto INTERFACE
  "${RAFTKV_BUILD_DIR}"
)
target_compile_definitions(raftkv_proto INTERFACE
  PROTOBUF_MESSAGE_GLOBALS_TEMPORARY_OPTOUT
)
target_link_libraries(raftkv_net INTERFACE raftkv_common)
target_link_libraries(raftkv_proto INTERFACE
  raftkv_common
  protobuf::libprotobuf
)
target_link_libraries(raftkv_rpc INTERFACE
  raftkv_net
  raftkv_proto
)

protobuf_generate_cpp(RAFTPROXY_PD_SRCS RAFTPROXY_PD_HEADERS
  "${RAFTPD_SOURCE_DIR}/proto/pd.proto"
)

add_library(raftproxy_pd_proto STATIC ${RAFTPROXY_PD_SRCS})
target_include_directories(raftproxy_pd_proto PUBLIC
  "${CMAKE_CURRENT_BINARY_DIR}"
)
target_compile_definitions(raftproxy_pd_proto PUBLIC
  PROTOBUF_MESSAGE_GLOBALS_TEMPORARY_OPTOUT
)
target_link_libraries(raftproxy_pd_proto PUBLIC
  protobuf::libprotobuf
)

add_library(raftproxy_options INTERFACE)
target_compile_options(raftproxy_options INTERFACE
  -Wall
  -Wextra
  -Wpedantic
)

if(ENABLE_ASAN)
  target_compile_options(raftproxy_options INTERFACE
    -fsanitize=address,undefined
    -fno-omit-frame-pointer
  )
  target_link_options(raftproxy_options INTERFACE
    -fsanitize=address,undefined
  )
endif()

if(ENABLE_TSAN)
  target_compile_options(raftproxy_options INTERFACE
    -fsanitize=thread
    -fno-omit-frame-pointer
  )
  target_link_options(raftproxy_options INTERFACE
    -fsanitize=thread
  )

  find_program(RAFTPROXY_SETARCH_EXECUTABLE setarch REQUIRED)
  set(RAFTPROXY_TSAN_TEST_LAUNCHER
    "${RAFTPROXY_SETARCH_EXECUTABLE};${CMAKE_SYSTEM_PROCESSOR};-R"
  )
endif()

add_library(raftproxy_dependencies INTERFACE)
add_dependencies(raftproxy_dependencies raftkv_external)
target_include_directories(raftproxy_dependencies INTERFACE
  "${CMAKE_CURRENT_SOURCE_DIR}/include"
  "${RAFTPD_SOURCE_DIR}/include"
)
target_link_libraries(raftproxy_dependencies INTERFACE
  raftproxy_pd_proto
  raftkv_common
  raftkv_net
  raftkv_proto
  raftkv_rpc
  protobuf::libprotobuf
  Threads::Threads
)

enable_testing()

add_executable(proxy_smoke_test tests/unit/proxy_smoke_test.cc)
target_link_libraries(proxy_smoke_test PRIVATE
  raftproxy_options
  raftproxy_dependencies
  GTest::gtest_main
)

if(RAFTPROXY_TSAN_TEST_LAUNCHER)
  set_property(TARGET proxy_smoke_test PROPERTY CROSSCOMPILING_EMULATOR
    "${RAFTPROXY_TSAN_TEST_LAUNCHER}"
  )
endif()

add_test(NAME proxy_smoke_test COMMAND proxy_smoke_test)

add_executable(task_test tests/unit/task_test.cc)
target_link_libraries(task_test PRIVATE
  raftproxy_options
  raftproxy_dependencies
  GTest::gtest_main
)

if(RAFTPROXY_TSAN_TEST_LAUNCHER)
  set_property(TARGET task_test PROPERTY CROSSCOMPILING_EMULATOR
    "${RAFTPROXY_TSAN_TEST_LAUNCHER}"
  )
endif()

add_test(NAME task_test COMMAND task_test)

add_library(raftproxy_coro STATIC
  src/coro/executor.cc
)
target_include_directories(raftproxy_coro PUBLIC
  "${CMAKE_CURRENT_SOURCE_DIR}/include"
)
target_link_libraries(raftproxy_coro PUBLIC
  raftproxy_options
  raftproxy_dependencies
)

add_executable(executor_test tests/unit/executor_test.cc)
target_link_libraries(executor_test PRIVATE
  raftproxy_coro
  GTest::gtest_main
)

if(RAFTPROXY_TSAN_TEST_LAUNCHER)
  set_property(TARGET executor_test PROPERTY CROSSCOMPILING_EMULATOR
    "${RAFTPROXY_TSAN_TEST_LAUNCHER}"
  )
endif()

add_test(NAME executor_test COMMAND executor_test)
set_tests_properties(executor_test PROPERTIES TIMEOUT 15)

add_executable(when_all_test tests/unit/when_all_test.cc)
target_link_libraries(when_all_test PRIVATE
  raftproxy_coro
  GTest::gtest_main
)

if(RAFTPROXY_TSAN_TEST_LAUNCHER)
  set_property(TARGET when_all_test PROPERTY CROSSCOMPILING_EMULATOR
    "${RAFTPROXY_TSAN_TEST_LAUNCHER}"
  )
endif()

add_test(NAME when_all_test COMMAND when_all_test)
set_tests_properties(when_all_test PROPERTIES TIMEOUT 15)

add_library(raftproxy_protocol STATIC
  src/protocol/resp_value.cc
  src/protocol/resp_parser.cc
)
target_include_directories(raftproxy_protocol PUBLIC
  "${CMAKE_CURRENT_SOURCE_DIR}/include"
)
target_link_libraries(raftproxy_protocol PUBLIC
  raftproxy_options
  raftproxy_dependencies
)

add_executable(resp_value_test tests/unit/resp_value_test.cc)
target_link_libraries(resp_value_test PRIVATE
  raftproxy_protocol
  GTest::gtest_main
)

if(RAFTPROXY_TSAN_TEST_LAUNCHER)
  set_property(TARGET resp_value_test PROPERTY CROSSCOMPILING_EMULATOR
    "${RAFTPROXY_TSAN_TEST_LAUNCHER}"
  )
endif()

add_test(NAME resp_value_test COMMAND resp_value_test)
set_tests_properties(resp_value_test PROPERTIES TIMEOUT 15)

add_executable(resp_parser_test tests/unit/resp_parser_test.cc)
target_link_libraries(resp_parser_test PRIVATE
  raftproxy_protocol
  GTest::gtest_main
)

if(RAFTPROXY_TSAN_TEST_LAUNCHER)
  set_property(TARGET resp_parser_test PROPERTY CROSSCOMPILING_EMULATOR
    "${RAFTPROXY_TSAN_TEST_LAUNCHER}"
  )
endif()

add_test(NAME resp_parser_test COMMAND resp_parser_test)
set_tests_properties(resp_parser_test PROPERTIES TIMEOUT 15)

if(EXISTS "${CMAKE_CURRENT_SOURCE_DIR}/src/txn/mvcc_codec.cc")
  add_library(raftproxy_txn STATIC
    src/txn/mvcc_codec.cc
  )
  if(EXISTS "${CMAKE_CURRENT_SOURCE_DIR}/src/txn/txn_context.cc")
    target_sources(raftproxy_txn PRIVATE
      src/txn/txn_context.cc
    )
  endif()
  if(EXISTS "${CMAKE_CURRENT_SOURCE_DIR}/src/txn/txn_coordinator.cc")
    target_sources(raftproxy_txn PRIVATE
      src/txn/txn_coordinator.cc
    )
  endif()
  if(EXISTS "${CMAKE_CURRENT_SOURCE_DIR}/src/txn/lock_resolver.cc")
    target_sources(raftproxy_txn PRIVATE
      src/txn/lock_resolver.cc
    )
  endif()
  target_include_directories(raftproxy_txn PUBLIC
    "${CMAKE_CURRENT_SOURCE_DIR}/include"
  )
  target_link_libraries(raftproxy_txn PUBLIC
    raftproxy_options
    raftproxy_dependencies
    raftproxy_route
    raftproxy_region_cache
    raftproxy_storage_client
  )

  add_executable(mvcc_codec_test
    tests/unit/mvcc_codec_test.cc
  )
  target_link_libraries(mvcc_codec_test PRIVATE
    raftproxy_txn
    GTest::gtest_main
  )

  if(RAFTPROXY_TSAN_TEST_LAUNCHER)
    set_property(TARGET mvcc_codec_test PROPERTY
      CROSSCOMPILING_EMULATOR "${RAFTPROXY_TSAN_TEST_LAUNCHER}"
    )
  endif()

  add_test(NAME mvcc_codec_test COMMAND mvcc_codec_test)
  set_tests_properties(mvcc_codec_test PROPERTIES TIMEOUT 15)

  if(EXISTS "${CMAKE_CURRENT_SOURCE_DIR}/src/txn/txn_context.cc")
    add_executable(txn_context_test
      tests/unit/txn_context_test.cc
    )
    target_link_libraries(txn_context_test PRIVATE
      raftproxy_txn
      GTest::gtest_main
    )

    if(RAFTPROXY_TSAN_TEST_LAUNCHER)
      set_property(TARGET txn_context_test PROPERTY
        CROSSCOMPILING_EMULATOR "${RAFTPROXY_TSAN_TEST_LAUNCHER}"
      )
    endif()

    add_test(NAME txn_context_test COMMAND txn_context_test)
    set_tests_properties(txn_context_test PROPERTIES TIMEOUT 15)
  endif()

  if(EXISTS "${CMAKE_CURRENT_SOURCE_DIR}/src/txn/txn_coordinator.cc")
    add_executable(txn_coordinator_test
      tests/unit/txn_coordinator_test.cc
    )
    target_link_libraries(txn_coordinator_test PRIVATE
      raftproxy_txn
      GTest::gtest_main
    )

    if(RAFTPROXY_TSAN_TEST_LAUNCHER)
      set_property(TARGET txn_coordinator_test PROPERTY
        CROSSCOMPILING_EMULATOR "${RAFTPROXY_TSAN_TEST_LAUNCHER}"
      )
    endif()

    add_test(NAME txn_coordinator_test COMMAND txn_coordinator_test)
    set_tests_properties(txn_coordinator_test PROPERTIES TIMEOUT 30)
  endif()

  if(EXISTS "${CMAKE_CURRENT_SOURCE_DIR}/src/txn/lock_resolver.cc")
    add_executable(lock_resolver_test
      tests/unit/lock_resolver_test.cc
    )
    target_link_libraries(lock_resolver_test PRIVATE
      raftproxy_txn
      GTest::gtest_main
    )

    if(RAFTPROXY_TSAN_TEST_LAUNCHER)
      set_property(TARGET lock_resolver_test PROPERTY
        CROSSCOMPILING_EMULATOR "${RAFTPROXY_TSAN_TEST_LAUNCHER}"
      )
    endif()

    add_test(NAME lock_resolver_test COMMAND lock_resolver_test)
    set_tests_properties(lock_resolver_test PROPERTIES TIMEOUT 30)
  endif()
endif()

add_executable(rpc_awaiter_test tests/unit/rpc_awaiter_test.cc)
target_link_libraries(rpc_awaiter_test PRIVATE
  raftproxy_coro
  GTest::gtest_main
)

if(RAFTPROXY_TSAN_TEST_LAUNCHER)
  set_property(TARGET rpc_awaiter_test PROPERTY CROSSCOMPILING_EMULATOR
    "${RAFTPROXY_TSAN_TEST_LAUNCHER}"
  )
endif()

add_test(NAME rpc_awaiter_test COMMAND rpc_awaiter_test)
set_tests_properties(rpc_awaiter_test PROPERTIES TIMEOUT 20)

add_library(raftproxy_route STATIC
  src/route/pd_client.cc
)
target_include_directories(raftproxy_route PUBLIC
  "${CMAKE_CURRENT_SOURCE_DIR}/include"
)
target_link_libraries(raftproxy_route PUBLIC
  raftproxy_coro
)

add_executable(pd_client_test tests/unit/pd_client_test.cc)
target_link_libraries(pd_client_test PRIVATE
  raftproxy_route
  GTest::gtest_main
)

if(RAFTPROXY_TSAN_TEST_LAUNCHER)
  set_property(TARGET pd_client_test PROPERTY CROSSCOMPILING_EMULATOR
    "${RAFTPROXY_TSAN_TEST_LAUNCHER}"
  )
endif()

add_test(NAME pd_client_test COMMAND pd_client_test)
set_tests_properties(pd_client_test PROPERTIES TIMEOUT 20)

add_library(raftproxy_region_cache STATIC
  src/route/region_cache.cc
)
target_include_directories(raftproxy_region_cache PUBLIC
  "${CMAKE_CURRENT_SOURCE_DIR}/include"
)
target_link_libraries(raftproxy_region_cache PUBLIC
  raftproxy_route
)

add_executable(region_cache_test tests/unit/region_cache_test.cc)
target_link_libraries(region_cache_test PRIVATE
  raftproxy_region_cache
  GTest::gtest_main
)

if(RAFTPROXY_TSAN_TEST_LAUNCHER)
  set_property(TARGET region_cache_test PROPERTY CROSSCOMPILING_EMULATOR
    "${RAFTPROXY_TSAN_TEST_LAUNCHER}"
  )
endif()

add_test(NAME region_cache_test COMMAND region_cache_test)
set_tests_properties(region_cache_test PROPERTIES TIMEOUT 20)

if(ENABLE_TSAN)
  set(RAFTPROXY_TSAN_SUPPRESSIONS
    "${CMAKE_CURRENT_SOURCE_DIR}/tests/tsan.supp"
  )
  set_tests_properties(pd_client_test region_cache_test PROPERTIES
    ENVIRONMENT "TSAN_OPTIONS=suppressions=${RAFTPROXY_TSAN_SUPPRESSIONS}"
  )
endif()

add_library(raftproxy_circuit_breaker STATIC
  src/storage_client/circuit_breaker.cc
)
target_include_directories(raftproxy_circuit_breaker PUBLIC
  "${CMAKE_CURRENT_SOURCE_DIR}/include"
)
target_link_libraries(raftproxy_circuit_breaker PUBLIC
  raftproxy_options
)

add_executable(circuit_breaker_test
  tests/unit/circuit_breaker_test.cc
)
target_link_libraries(circuit_breaker_test PRIVATE
  raftproxy_circuit_breaker
  GTest::gtest_main
)

if(RAFTPROXY_TSAN_TEST_LAUNCHER)
  set_property(TARGET circuit_breaker_test PROPERTY
    CROSSCOMPILING_EMULATOR "${RAFTPROXY_TSAN_TEST_LAUNCHER}"
  )
endif()

add_test(NAME circuit_breaker_test COMMAND circuit_breaker_test)
set_tests_properties(circuit_breaker_test PROPERTIES TIMEOUT 15)

add_library(raftproxy_storage_client STATIC
  src/storage_client/kv_backend_client.cc
)
target_include_directories(raftproxy_storage_client PUBLIC
  "${CMAKE_CURRENT_SOURCE_DIR}/include"
)
target_link_libraries(raftproxy_storage_client PUBLIC
  raftproxy_options
  raftproxy_region_cache
  raftproxy_circuit_breaker
)

add_executable(kv_backend_client_test
  tests/unit/kv_backend_client_test.cc
)
target_link_libraries(kv_backend_client_test PRIVATE
  raftproxy_storage_client
  GTest::gtest_main
)

if(RAFTPROXY_TSAN_TEST_LAUNCHER)
  set_property(TARGET kv_backend_client_test PROPERTY
    CROSSCOMPILING_EMULATOR "${RAFTPROXY_TSAN_TEST_LAUNCHER}"
  )
endif()

add_test(NAME kv_backend_client_test COMMAND kv_backend_client_test)
set_tests_properties(kv_backend_client_test PROPERTIES TIMEOUT 30)

if(ENABLE_TSAN)
  set_tests_properties(kv_backend_client_test PROPERTIES
    ENVIRONMENT
      "TSAN_OPTIONS=suppressions=${RAFTPROXY_TSAN_SUPPRESSIONS}"
  )
endif()

add_library(raftproxy_server STATIC
  src/server/command_dispatcher.cc
  src/server/scatter_gather.cc
  src/server/rate_limiter.cc
  src/server/client_session.cc
  src/server/proxy_server.cc
)
target_include_directories(raftproxy_server PUBLIC
  "${CMAKE_CURRENT_SOURCE_DIR}/include"
)
target_link_libraries(raftproxy_server PUBLIC
  raftproxy_options
  raftproxy_protocol
  raftproxy_storage_client
  raftproxy_txn
)

add_executable(command_dispatcher_test
  tests/unit/command_dispatcher_test.cc
)
target_link_libraries(command_dispatcher_test PRIVATE
  raftproxy_server
  GTest::gtest_main
)

if(RAFTPROXY_TSAN_TEST_LAUNCHER)
  set_property(TARGET command_dispatcher_test PROPERTY
    CROSSCOMPILING_EMULATOR "${RAFTPROXY_TSAN_TEST_LAUNCHER}"
  )
endif()

add_test(NAME command_dispatcher_test COMMAND command_dispatcher_test)
set_tests_properties(command_dispatcher_test PROPERTIES TIMEOUT 30)

if(ENABLE_TSAN)
  set_tests_properties(command_dispatcher_test PROPERTIES
    ENVIRONMENT
      "TSAN_OPTIONS=suppressions=${RAFTPROXY_TSAN_SUPPRESSIONS}"
  )
endif()

add_executable(scatter_gather_test
  tests/unit/scatter_gather_test.cc
)
target_link_libraries(scatter_gather_test PRIVATE
  raftproxy_server
  GTest::gtest_main
)

if(RAFTPROXY_TSAN_TEST_LAUNCHER)
  set_property(TARGET scatter_gather_test PROPERTY
    CROSSCOMPILING_EMULATOR "${RAFTPROXY_TSAN_TEST_LAUNCHER}"
  )
endif()

add_test(NAME scatter_gather_test COMMAND scatter_gather_test)
set_tests_properties(scatter_gather_test PROPERTIES TIMEOUT 30)

if(ENABLE_TSAN)
  set_tests_properties(scatter_gather_test PROPERTIES
    ENVIRONMENT
      "TSAN_OPTIONS=suppressions=${RAFTPROXY_TSAN_SUPPRESSIONS}"
  )
endif()

add_executable(rate_limiter_test
  tests/unit/rate_limiter_test.cc
)
target_link_libraries(rate_limiter_test PRIVATE
  raftproxy_server
  GTest::gtest_main
)

if(RAFTPROXY_TSAN_TEST_LAUNCHER)
  set_property(TARGET rate_limiter_test PROPERTY
    CROSSCOMPILING_EMULATOR "${RAFTPROXY_TSAN_TEST_LAUNCHER}"
  )
endif()

add_test(NAME rate_limiter_test COMMAND rate_limiter_test)
set_tests_properties(rate_limiter_test PROPERTIES TIMEOUT 15)

add_executable(client_session_test
  tests/unit/client_session_test.cc
)
target_link_libraries(client_session_test PRIVATE
  raftproxy_server
  GTest::gtest_main
)

if(RAFTPROXY_TSAN_TEST_LAUNCHER)
  set_property(TARGET client_session_test PROPERTY
    CROSSCOMPILING_EMULATOR "${RAFTPROXY_TSAN_TEST_LAUNCHER}"
  )
endif()

add_test(NAME client_session_test COMMAND client_session_test)
set_tests_properties(client_session_test PROPERTIES TIMEOUT 30)

add_executable(proxy_server_test
  tests/unit/proxy_server_test.cc
)
target_link_libraries(proxy_server_test PRIVATE
  raftproxy_server
  GTest::gtest_main
)

if(RAFTPROXY_TSAN_TEST_LAUNCHER)
  set_property(TARGET proxy_server_test PROPERTY
    CROSSCOMPILING_EMULATOR "${RAFTPROXY_TSAN_TEST_LAUNCHER}"
  )
endif()

add_test(NAME proxy_server_test COMMAND proxy_server_test)
set_tests_properties(proxy_server_test PROPERTIES TIMEOUT 30)

add_executable(raftproxy
  src/server/main.cc
)
target_link_libraries(raftproxy PRIVATE
  raftproxy_server
)

if(RAFTPROXY_ENABLE_FULL_CLUSTER_TEST)
  add_executable(full_cluster_txn_test
    tests/integration/full_cluster_txn_test.cc
  )
  target_link_libraries(full_cluster_txn_test PRIVATE
    raftproxy_protocol
  )

  if(NOT ENABLE_ASAN AND NOT ENABLE_TSAN)
    add_test(NAME full_cluster_integration
      COMMAND bash
        "${CMAKE_CURRENT_SOURCE_DIR}/scripts/run_benchmark.sh"
        --proxy-bin "$<TARGET_FILE:raftproxy>"
        --test-bin "$<TARGET_FILE:full_cluster_txn_test>"
        --build-dir "${CMAKE_CURRENT_BINARY_DIR}"
        --kv-build-dir "${RAFTKV_SOURCE_DIR}/build"
        --pd-build-dir "${RAFTPD_SOURCE_DIR}/build"
        --no-build
    )
    set_tests_properties(full_cluster_integration PROPERTIES
      LABELS "integration"
      RUN_SERIAL TRUE
      TIMEOUT 900
    )
  endif()
endif()
