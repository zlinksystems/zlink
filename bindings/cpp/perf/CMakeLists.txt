cmake_minimum_required(VERSION 3.10)
project(zlink_cpp_perf LANGUAGES CXX)

if(NOT DEFINED ZLINK_CPP_CORE_TARGET)
  message(FATAL_ERROR "ZLINK_CPP_CORE_TARGET is not configured")
endif()

find_package(Threads REQUIRED)

set(PERF_ROOT_DIR "${CMAKE_CURRENT_LIST_DIR}")
set(PERF_CPP_INCLUDE_DIR "${CMAKE_CURRENT_LIST_DIR}/../include")
set(PERF_CORE_INCLUDE_DIR "${ZLINK_CORE_DIR}/include")

set(PERF_SINGLE_COMMON_SRCS
  "${PERF_ROOT_DIR}/single/common/perf_single_common.cpp"
  "${PERF_ROOT_DIR}/single/common/perf_single_runner.cpp"
)

function(configure_perf_target target_name out_subdir)
  target_compile_features(${target_name} PRIVATE cxx_std_20)
  target_link_libraries(${target_name} PRIVATE
    zlink_cpp
    Threads::Threads)
  target_include_directories(${target_name} PRIVATE
    "${PERF_CORE_INCLUDE_DIR}"
    "${PERF_CPP_INCLUDE_DIR}"
    "${PERF_ROOT_DIR}/single/common"
    "${PERF_ROOT_DIR}/multi/common"
  )
  if(UNIX AND NOT APPLE)
    set_target_properties(${target_name} PROPERTIES
      BUILD_RPATH "${ZLINK_CPP_RUNTIME_DIR}"
    )
  elseif(APPLE)
    set_target_properties(${target_name} PROPERTIES
      BUILD_RPATH "${ZLINK_CPP_RUNTIME_DIR}"
    )
  endif()

  if(MSVC)
    target_compile_options(${target_name} PRIVATE /O2 /W4)
  else()
    target_compile_options(${target_name} PRIVATE -O3 -Wall -Wextra -Wpedantic)
  endif()

  set_target_properties(${target_name} PROPERTIES
    RUNTIME_OUTPUT_DIRECTORY "${PERF_ROOT_DIR}/${out_subdir}/build"
  )

  # LTO/IPO must reach the final consumer too, otherwise the binding library's
  # translation-unit boundaries survive the link. ZLINK_CPP_IPO_ENABLED is set
  # by the parent bindings/cpp/CMakeLists.txt only when ENABLE_LTO=ON and
  # check_ipo_supported() succeeded; with the default OFF nothing is set here.
  if(ZLINK_CPP_IPO_ENABLED)
    set_property(TARGET ${target_name} PROPERTY INTERPROCEDURAL_OPTIMIZATION TRUE)
  endif()
endfunction()

function(add_cpp_single_bench target_name src_path)
  add_executable(${target_name}
    ${PERF_SINGLE_COMMON_SRCS}
    "${src_path}"
  )
  configure_perf_target(${target_name} "single")
endfunction()

function(add_cpp_multi_server_bench target_name src_path)
  add_executable(${target_name}
    "${src_path}"
  )
  configure_perf_target(${target_name} "multi")
endfunction()

function(add_cpp_multi_client_bench target_name src_path)
  add_executable(${target_name}
    "${src_path}"
  )
  configure_perf_target(${target_name} "multi")
endfunction()

# Single suite
add_cpp_single_bench(cpp_perf_pair
  "${PERF_ROOT_DIR}/single/src/perf_pair.cpp")
add_cpp_single_bench(cpp_perf_pubsub
  "${PERF_ROOT_DIR}/single/src/perf_pubsub.cpp")
add_cpp_single_bench(cpp_perf_dealer_dealer
  "${PERF_ROOT_DIR}/single/src/perf_dealer_dealer.cpp")
add_cpp_single_bench(cpp_perf_dealer_router
  "${PERF_ROOT_DIR}/single/src/perf_dealer_router.cpp")
add_cpp_single_bench(cpp_perf_dealer_router_reqrep
  "${PERF_ROOT_DIR}/single/src/perf_dealer_router_reqrep.cpp")
add_cpp_single_bench(cpp_perf_router_router
  "${PERF_ROOT_DIR}/single/src/perf_router_router.cpp")
add_cpp_single_bench(cpp_perf_router_router_reqrep
  "${PERF_ROOT_DIR}/single/src/perf_router_router_reqrep.cpp")
# Multi server suite
add_cpp_multi_server_bench(cpp_comp_src_dealer_dealer_server
  "${PERF_ROOT_DIR}/multi/src/perf_dealer_dealer_server.cpp")
add_cpp_multi_server_bench(cpp_comp_src_dealer_router_server
  "${PERF_ROOT_DIR}/multi/src/perf_dealer_router_server.cpp")
add_cpp_multi_server_bench(cpp_comp_src_dealer_router_reqrep_server
  "${PERF_ROOT_DIR}/multi/src/perf_dealer_router_reqrep_server.cpp")
add_cpp_multi_server_bench(cpp_comp_src_router_router_server
  "${PERF_ROOT_DIR}/multi/src/perf_router_router_server.cpp")
add_cpp_multi_server_bench(cpp_comp_src_router_router_reqrep_server
  "${PERF_ROOT_DIR}/multi/src/perf_router_router_reqrep_server.cpp")
add_cpp_multi_server_bench(cpp_comp_src_pubsub_server
  "${PERF_ROOT_DIR}/multi/src/perf_pubsub_server.cpp")
add_cpp_multi_server_bench(cpp_comp_src_stream_server
  "${PERF_ROOT_DIR}/multi/src/perf_stream_server.cpp")
configure_perf_target(cpp_comp_src_stream_server "multi")

if(UNIX AND NOT APPLE)
  find_package(Python3 REQUIRED COMPONENTS Interpreter)
  find_package(nlohmann_json 3.11.3 CONFIG QUIET)
  if(NOT nlohmann_json_FOUND)
    include(FetchContent)
    FetchContent_Declare(nlohmann_json
      URL https://github.com/nlohmann/json/releases/download/v3.11.3/json.tar.xz)
    FetchContent_MakeAvailable(nlohmann_json)
  endif()
  # The comparison runner encodes and checks its wire JSON with yyjson, the engine the
  # C++ Framework codec uses, so the binding baseline does not pay a slower JSON library.
  find_package(yyjson 0.12.0 CONFIG QUIET)
  if(NOT yyjson_FOUND)
    include(FetchContent)
    FetchContent_Declare(yyjson
      URL https://github.com/ibireme/yyjson/archive/refs/tags/0.12.0.tar.gz
      URL_HASH SHA256=b16246f617b2a136c78d73e5e2647c6f1de1313e46678062985bdcf1f40bb75d
      DOWNLOAD_EXTRACT_TIMESTAMP TRUE)
    # Compile the pinned source directly, as the C++ Framework does; do not execute
    # downloaded build scripts.
    FetchContent_GetProperties(yyjson)
    if(NOT yyjson_POPULATED)
      FetchContent_Populate(yyjson)
    endif()
    enable_language(C)
    add_library(yyjson STATIC "${yyjson_SOURCE_DIR}/src/yyjson.c")
    target_include_directories(yyjson PUBLIC "${yyjson_SOURCE_DIR}/src")
    add_library(yyjson::yyjson ALIAS yyjson)
  endif()
  add_executable(cpp_binding_raw_peer
    "${PERF_ROOT_DIR}/comparison/raw_peer.cpp")
  configure_perf_target(cpp_binding_raw_peer "comparison")
  target_link_libraries(cpp_binding_raw_peer PRIVATE nlohmann_json::nlohmann_json)
  set_target_properties(cpp_binding_raw_peer PROPERTIES
    RUNTIME_OUTPUT_DIRECTORY "${CMAKE_BINARY_DIR}/bin")
  add_custom_command(TARGET cpp_binding_raw_peer POST_BUILD
    COMMAND "${Python3_EXECUTABLE}"
      "${PERF_ROOT_DIR}/comparison/write_build_provenance.py"
      "$<TARGET_FILE:cpp_binding_raw_peer>" --peer)
  add_executable(cpp_binding_stream_comparison
    "${PERF_ROOT_DIR}/comparison/stream_comparison.cpp")
  configure_perf_target(cpp_binding_stream_comparison "comparison")
  target_link_libraries(cpp_binding_stream_comparison PRIVATE nlohmann_json::nlohmann_json yyjson::yyjson)
  set_target_properties(cpp_binding_stream_comparison PROPERTIES
    RUNTIME_OUTPUT_DIRECTORY "${CMAKE_BINARY_DIR}/bin")
  add_custom_command(TARGET cpp_binding_stream_comparison POST_BUILD
    COMMAND "${Python3_EXECUTABLE}"
      "${PERF_ROOT_DIR}/comparison/write_build_provenance.py"
      "$<TARGET_FILE:cpp_binding_stream_comparison>")
  if(ZLINK_CPP_REGISTER_CTEST)
    add_test(NAME perf_cpp_binding_comparison_wire
      COMMAND "${Python3_EXECUTABLE}" "${PERF_ROOT_DIR}/comparison/test_wire.py"
        --peer $<TARGET_FILE:cpp_binding_raw_peer>
        --runner $<TARGET_FILE:cpp_binding_stream_comparison>)
    set_tests_properties(perf_cpp_binding_comparison_wire PROPERTIES
      LABELS "perf-regression" TIMEOUT 45)
  endif()
endif()

# Multi client suite
add_cpp_multi_client_bench(cpp_comp_src_dealer_dealer_client
  "${PERF_ROOT_DIR}/multi/src/perf_dealer_dealer_client.cpp")
add_cpp_multi_client_bench(cpp_comp_src_dealer_router_client
  "${PERF_ROOT_DIR}/multi/src/perf_dealer_router_client.cpp")
add_cpp_multi_client_bench(cpp_comp_src_dealer_router_reqrep_client
  "${PERF_ROOT_DIR}/multi/src/perf_dealer_router_reqrep_client.cpp")
add_cpp_multi_client_bench(cpp_comp_src_router_router_client
  "${PERF_ROOT_DIR}/multi/src/perf_router_router_client.cpp")
add_cpp_multi_client_bench(cpp_comp_src_router_router_reqrep_client
  "${PERF_ROOT_DIR}/multi/src/perf_router_router_reqrep_client.cpp")
add_cpp_multi_client_bench(cpp_comp_src_pubsub_client
  "${PERF_ROOT_DIR}/multi/src/perf_pubsub_client.cpp")
if(ZLINK_CPP_REGISTER_CTEST AND UNIX AND NOT WIN32)
  find_package(Python3 REQUIRED COMPONENTS Interpreter)
  add_test(NAME perf_cpp_single_batch
    COMMAND "${Python3_EXECUTABLE}" "${PERF_ROOT_DIR}/single/tests/perf_batch.py"
      $<TARGET_FILE:cpp_perf_pair> $<TARGET_FILE:cpp_perf_dealer_router_reqrep>
      $<TARGET_FILE:cpp_perf_pubsub> "$<TARGET_FILE:${ZLINK_CPP_CORE_TARGET}>"
  )
  set_tests_properties(perf_cpp_single_batch PROPERTIES
    LABELS "perf-regression" TIMEOUT 25)

  add_executable(perf_cpp_single_validation
    "${PERF_ROOT_DIR}/single/tests/perf_validation.cpp"
    "${PERF_ROOT_DIR}/single/common/perf_single_common.cpp")
  configure_perf_target(perf_cpp_single_validation "single")
  add_test(NAME perf_cpp_single_validation COMMAND perf_cpp_single_validation)
  set_tests_properties(perf_cpp_single_validation PROPERTIES
    LABELS "perf-regression" TIMEOUT 15
    ENVIRONMENT "PERF_SINGLE_BATCH=1;PERF_SINGLE_DURATION_SECONDS=1;PERF_PART_COUNT=2;PERF_SINGLE_ALLOW_MANUAL_SOCKET_OVERRIDES=0")

  add_executable(perf_cpp_paced_admission
    "${PERF_ROOT_DIR}/multi/tests/perf_paced_admission.cpp")
  configure_perf_target(perf_cpp_paced_admission "multi")
  add_test(NAME perf_cpp_paced_admission COMMAND perf_cpp_paced_admission)
  set_tests_properties(perf_cpp_paced_admission PROPERTIES LABELS "perf-regression" TIMEOUT 10)

  foreach(regression IN ITEMS catch_up_tracker paced_wait dealer_dealer_receive)
    set(target_name "perf_cpp_${regression}")
    add_executable(${target_name} "${PERF_ROOT_DIR}/multi/tests/perf_${regression}.cpp")
    configure_perf_target(${target_name} "multi")
    target_compile_options(${target_name} PRIVATE -UNDEBUG)
    add_test(NAME ${target_name} COMMAND ${target_name})
    set_tests_properties(${target_name} PROPERTIES LABELS "perf-regression" TIMEOUT 10)
  endforeach()

  foreach(regression IN ITEMS server-token client-only)
    add_test(NAME perf_cpp_stream_runner_${regression}
      COMMAND "${Python3_EXECUTABLE}" "${PERF_ROOT_DIR}/multi/tests/perf_stream_contract.py"
        runner-${regression} --runner "${PERF_ROOT_DIR}/multi/run_comparison.py")
    set_tests_properties(perf_cpp_stream_runner_${regression} PROPERTIES
      LABELS "perf-regression" TIMEOUT 30)
  endforeach()

  if(CMAKE_SYSTEM_NAME STREQUAL "Linux")
    # Observe native STREAM admission while a real TCP peer keeps its echoes unread.
    add_library(perf_cpp_stream_trace SHARED "${PERF_ROOT_DIR}/multi/tests/perf_stream_trace.cpp")
    target_compile_features(perf_cpp_stream_trace PRIVATE cxx_std_20)
    target_include_directories(perf_cpp_stream_trace PRIVATE "${PERF_CORE_INCLUDE_DIR}")
    target_link_libraries(perf_cpp_stream_trace PRIVATE ${CMAKE_DL_LIBS})
    foreach(regression IN ITEMS fifo stop-short stop-default stop-eintr)
      add_test(NAME perf_cpp_stream_${regression}
        COMMAND "${Python3_EXECUTABLE}" "${PERF_ROOT_DIR}/multi/tests/perf_stream_contract.py"
          ${regression} --server $<TARGET_FILE:cpp_comp_src_stream_server>
          --trace-library $<TARGET_FILE:perf_cpp_stream_trace>
          --drain-file "${PERF_ROOT_DIR}/multi/stream_drain_timeout_ms.txt")
      set_tests_properties(perf_cpp_stream_${regression} PROPERTIES
        LABELS "perf-regression" TIMEOUT 40)
    endforeach()
  endif()

  add_test(NAME perf_cpp_multi_dealer_dealer_runtime_smoke
    COMMAND /bin/bash -lc
      "PERF_FAIL_FAST=1 PERF_TIMEOUT_SECONDS=20 ${PERF_ROOT_DIR}/run_binding_multi.sh --reuse-build --pattern DEALER_DEALER --transports tcp --msg-sizes 64 --duration 1 --runs 1 --clients 2 --connect-concurrency 2 --results-tag ctest_cpp_multi_dealer_dealer_runtime_smoke"
  )
  set_tests_properties(perf_cpp_multi_dealer_dealer_runtime_smoke PROPERTIES
    LABELS "perf-regression;perf-measurement"
    TIMEOUT 90
    WORKING_DIRECTORY "${ZLINK_REPO_ROOT_DIR}"
  )

endif()
