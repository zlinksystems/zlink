# bindings/c/perf - current zlink C binding benchmark targets

if(NOT TARGET zlink_c)
    message(FATAL_ERROR "C binding target not found. Build bindings/c first.")
endif()

find_package(Threads REQUIRED)
find_package(OpenSSL REQUIRED)

get_filename_component(ZLINK_C_BINDINGS_DIR "${CMAKE_CURRENT_LIST_DIR}/.." ABSOLUTE)
get_filename_component(ZLINK_REPO_ROOT_DIR "${ZLINK_C_BINDINGS_DIR}/../.." ABSOLUTE)

set(PERF_BINDINGS_C_INCLUDE_DIR "${ZLINK_C_BINDINGS_DIR}/include")

include(CheckCXXSourceCompiles)
include(CMakePushCheckState)
cmake_push_check_state(RESET)
set(CMAKE_REQUIRED_INCLUDES "${ZLINK_C_PUBLIC_INCLUDE_DIR}")
get_target_property(PERF_CORE_IS_IMPORTED ${ZLINK_C_CORE_TARGET} IMPORTED)
if(PERF_CORE_IS_IMPORTED)
    set(CMAKE_REQUIRED_LIBRARIES ${ZLINK_C_CORE_TARGET})
    set(CMAKE_REQUIRED_DEFINITIONS -DPERF_CHECK_COMPLETION_LINK)
endif()
unset(PERF_ZLINK_HAS_COMPLETION_RECORD_API CACHE)
check_cxx_source_compiles([=[
    #include <zlink.h>
    int main() {
        zlink_completion_t completion = {};
        completion.struct_size = sizeof(completion);
        #ifdef PERF_CHECK_COMPLETION_LINK
        zlink_completion_recv(0, &completion, ZLINK_RECV_FLAGS_DONTWAIT);
        zlink_completion_close(&completion);
        #else
        (void) sizeof(&zlink_completion_recv);
        (void) sizeof(&zlink_completion_close);
        #endif
        return 0;
    }
]=] PERF_ZLINK_HAS_COMPLETION_RECORD_API)
cmake_pop_check_state()

set(PERF_EXTERNAL_INCLUDE_DIR "${ZLINK_REPO_ROOT_DIR}/core/external")
if(NOT EXISTS "${PERF_EXTERNAL_INCLUDE_DIR}")
    set(PERF_EXTERNAL_INCLUDE_DIR "${ZLINK_REPO_ROOT_DIR}/external")
endif()
set(PERF_BENCH_MULTI_COMMON_DIR
    "${ZLINK_C_BINDINGS_DIR}/bench/with_zmq/multi/common")

if(MSVC)
    set(PERF_CXX_FLAGS "/O2")
else()
    set(PERF_CXX_FLAGS "-O3")
endif()

function(configure_current_bench_runtime target_name)
    if(WIN32)
        target_link_libraries(${target_name} PRIVATE Psapi)
    endif()
endfunction()

function(add_current_bench_single name source)
    add_executable(${name} ${source})
    target_link_libraries(${name} PRIVATE zlink_c Threads::Threads)
    if(NOT WIN32)
        target_link_libraries(${name} PRIVATE dl)
    endif()
    target_include_directories(${name} PRIVATE
        ${ZLINK_C_PUBLIC_INCLUDE_DIR}
        ${CMAKE_CURRENT_SOURCE_DIR}/single/common
        ${PERF_EXTERNAL_INCLUDE_DIR})
    target_compile_options(${name} PRIVATE ${PERF_CXX_FLAGS})
    target_compile_features(${name} PRIVATE cxx_std_11)
    if(NOT PERF_ZLINK_HAS_COMPLETION_RECORD_API)
        target_compile_definitions(${name} PRIVATE PERF_SINGLE_CORE_MISSING_COMPLETION_API=1)
    endif()
    configure_current_bench_runtime(${name})
endfunction()

function(add_current_bench_multi name source)
    add_executable(${name} ${source})
    target_link_libraries(${name} PRIVATE zlink_c Threads::Threads)
    if(NOT WIN32)
        target_link_libraries(${name} PRIVATE dl)
    endif()
    target_include_directories(${name} PRIVATE
        ${PERF_BINDINGS_C_INCLUDE_DIR}
        ${CMAKE_CURRENT_SOURCE_DIR}/multi/common
        ${PERF_BENCH_MULTI_COMMON_DIR})
    target_compile_options(${name} PRIVATE ${PERF_CXX_FLAGS})
    target_compile_features(${name} PRIVATE cxx_std_11)
    if(NOT PERF_ZLINK_HAS_COMPLETION_RECORD_API)
        target_compile_definitions(${name} PRIVATE PERF_ZLINK_LEGACY_REQUEST_CALLBACK_API=1)
    endif()
    configure_current_bench_runtime(${name})
endfunction()

    add_current_bench_single(perf_pair single/src/perf_pair.cpp)
    add_current_bench_single(perf_pubsub single/src/perf_pubsub.cpp)
    add_current_bench_single(perf_dealer_dealer single/src/perf_dealer_dealer.cpp)
    add_current_bench_single(perf_dealer_router single/src/perf_dealer_router.cpp)
    add_current_bench_single(perf_dealer_router_reqrep single/src/perf_dealer_router_reqrep.cpp)
    add_current_bench_single(perf_router_router single/src/perf_router_router.cpp)
    add_current_bench_single(perf_router_router_reqrep single/src/perf_router_router_reqrep.cpp)

    add_executable(
        perf_stream_client
        common/streamclient/perf_stream_client.cpp)
    target_link_libraries(
        perf_stream_client PRIVATE
        Threads::Threads
        OpenSSL::SSL
        OpenSSL::Crypto)
if(WIN32)
    target_link_libraries(perf_stream_client PRIVATE Crypt32)
endif()
    target_include_directories(
        perf_stream_client PRIVATE
        ${CMAKE_CURRENT_SOURCE_DIR}/common/streamclient
        ${PERF_EXTERNAL_INCLUDE_DIR}/boost)
    target_compile_options(perf_stream_client PRIVATE ${PERF_CXX_FLAGS})
    target_compile_features(perf_stream_client PRIVATE cxx_std_17)

    add_current_bench_multi(comp_src_dealer_dealer_server
                           multi/src/perf_multi_dealer_dealer_server.cpp)
    add_current_bench_multi(comp_src_dealer_router_sendsend_server
                           multi/src/perf_multi_dealer_router_server.cpp)
    add_current_bench_multi(comp_src_dealer_router_reqrep_server
                           multi/src/perf_multi_dealer_router_reqrep_server.cpp)
    add_current_bench_multi(comp_src_router_router_sendsend_server
                           multi/src/perf_multi_router_router_server.cpp)
    add_current_bench_multi(comp_src_router_router_reqrep_server
                           multi/src/perf_multi_router_router_reqrep_server.cpp)
    add_current_bench_multi(comp_src_pubsub_server
                           multi/src/perf_multi_pubsub_server.cpp)
    add_current_bench_multi(comp_src_dealer_dealer_client
                           multi/src/perf_multi_dealer_dealer_client.cpp)
    add_current_bench_multi(comp_src_dealer_router_sendsend_client
                           multi/src/perf_multi_dealer_router_client.cpp)
    add_current_bench_multi(comp_src_dealer_router_reqrep_client
                           multi/src/perf_multi_dealer_router_reqrep_client.cpp)
    add_current_bench_multi(comp_src_router_router_sendsend_client
                           multi/src/perf_multi_router_router_client.cpp)
    add_current_bench_multi(comp_src_router_router_reqrep_client
                           multi/src/perf_multi_router_router_reqrep_client.cpp)
    foreach(matched_pattern IN ITEMS router_router_reqrep router_router_sendsend)
        string(TOUPPER "${matched_pattern}" matched_pattern_upper)
        add_current_bench_multi(
            comp_src_${matched_pattern}_matched_client
            multi/src/perf_multi_router_router_matched_client.cpp)
        target_compile_definitions(
            comp_src_${matched_pattern}_matched_client
            PRIVATE PERF_MATCHED_PATTERN_NAME="${matched_pattern_upper}")
    endforeach()
    add_current_bench_multi(comp_src_pubsub_client
                           multi/src/perf_multi_pubsub_client.cpp)
    add_current_bench_multi(perf_multi_metrics_test
                           multi/tests/test_perf_multi_metrics.cpp)
    add_current_bench_multi(perf_multi_echo_pacing_test
                           multi/tests/test_perf_multi_echo_pacing.cpp)
    add_current_bench_multi(perf_relay_completion_progress_test
                           tests/test_relay_completion_progress.cpp)
    add_current_bench_multi(perf_relay_reply_send_test
                           multi/tests/test_relay_reply_send.cpp)
    add_current_bench_multi(perf_reqrep_reply_progress_test
                           tests/test_reqrep_reply_progress.cpp)
    add_current_bench_multi(perf_multi_reqrep_drain_test
                           multi/tests/test_perf_multi_reqrep_drain.cpp)
    if(ZLINK_C_REGISTER_CTEST)
        add_test(NAME perf_multi_reqrep_drain_control COMMAND perf_multi_reqrep_drain_test)
        add_test(NAME perf_multi_reqrep_drain_delayed COMMAND perf_multi_reqrep_drain_test delayed)
        add_test(NAME perf_multi_reqrep_phase_timeouts COMMAND perf_multi_reqrep_drain_test timeouts)
        set_tests_properties(perf_multi_reqrep_drain_control perf_multi_reqrep_drain_delayed
                             perf_multi_reqrep_phase_timeouts
            PROPERTIES LABELS "perf-regression" TIMEOUT 15
            ENVIRONMENT "PERF_MULTI_REQREP_TIMEOUT_MS=200")
        if(UNIX)
            find_package(Python3 REQUIRED COMPONENTS Interpreter)
            add_test(NAME perf_c_pubsub_received_latency
                COMMAND "${Python3_EXECUTABLE}"
                    "${CMAKE_CURRENT_SOURCE_DIR}/multi/tests/test_pubsub_received_latency.py"
                    "$<TARGET_FILE:${ZLINK_C_CORE_TARGET}>" "$<TARGET_FILE:comp_src_pubsub_client>")
            set_tests_properties(perf_c_pubsub_received_latency PROPERTIES
                LABELS "perf-regression" TIMEOUT 25)
        endif()
        add_current_bench_single(perf_single_batch_policy_test single/tests/test_perf_single_batch_policy.cpp)
        add_test(NAME perf_single_batch_policy_test COMMAND perf_single_batch_policy_test)
        set_tests_properties(perf_single_batch_policy_test PROPERTIES
            LABELS "perf-regression"
            TIMEOUT 30
            ENVIRONMENT "PERF_PART_COUNT=2;PERF_SINGLE_BATCH=1024;PERF_SINGLE_DURATION_SECONDS=1;PERF_SINGLE_ALLOW_MANUAL_SOCKET_OVERRIDES=0")
        add_test(NAME perf_multi_metrics_test COMMAND perf_multi_metrics_test)
        set_tests_properties(perf_multi_metrics_test PROPERTIES
            LABELS "perf-metric"
            TIMEOUT 30)
        add_test(NAME perf_multi_echo_pacing_test COMMAND perf_multi_echo_pacing_test)
        add_test(NAME perf_multi_echo_drain_test COMMAND perf_multi_echo_pacing_test drain)
        set_tests_properties(perf_multi_echo_pacing_test perf_multi_echo_drain_test PROPERTIES
            LABELS "perf-regression"
            TIMEOUT 30)
        add_test(NAME perf_relay_completion_progress_test
                 COMMAND perf_relay_completion_progress_test)
        set_tests_properties(perf_relay_completion_progress_test PROPERTIES
            LABELS "perf-regression"
            TIMEOUT 30)
        add_test(NAME perf_relay_reply_send_test COMMAND perf_relay_reply_send_test)
        set_tests_properties(perf_relay_reply_send_test PROPERTIES
            LABELS "perf-regression"
            TIMEOUT 60)
        add_test(NAME perf_reqrep_reply_progress_test
                 COMMAND perf_reqrep_reply_progress_test)
        set_tests_properties(perf_reqrep_reply_progress_test PROPERTIES
            LABELS "perf-regression"
            TIMEOUT 30)
    endif()
    add_current_bench_multi(comp_src_stream_server
                           multi/src/perf_multi_stream_server.cpp)
target_compile_features(comp_src_stream_server PRIVATE cxx_std_17)
target_compile_definitions(comp_src_stream_server PRIVATE
                           PERF_MULTI_STREAM_PATTERN_NAME="STREAM")
