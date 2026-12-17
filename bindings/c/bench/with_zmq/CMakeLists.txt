set(CMAKE_RUNTIME_OUTPUT_DIRECTORY "${CMAKE_BINARY_DIR}/bin")

if(NOT ZLINK_C_BUILD_NATIVE_BENCHES_ONLY)
    if(WIN32)
        set(STD_LIBZMQ_ROOT "${CMAKE_CURRENT_SOURCE_DIR}/libzmq/libzmq_dist/windows-x64")
        file(GLOB STD_LIBZMQ_LIBRARY "${STD_LIBZMQ_ROOT}/lib/*.lib")
        file(GLOB STD_LIBZMQ_DLL "${STD_LIBZMQ_ROOT}/bin/*.dll")
    else()
        set(STD_LIBZMQ_ROOT "${CMAKE_CURRENT_SOURCE_DIR}/libzmq/libzmq_dist/linux-x64")
        find_library(STD_LIBZMQ_LIBRARY NAMES zmq libzmq.so.5)
        if(NOT STD_LIBZMQ_LIBRARY)
            message(WARNING
                "The libzmq comparison targets require system libzmq 4.3.5. "
                "Install libzmq3-dev or libzmq5 on Debian/Ubuntu.")
        endif()
    endif()
    set(STD_LIBZMQ_INCLUDE_DIR "${STD_LIBZMQ_ROOT}/include")

    if(NOT WIN32 AND STD_LIBZMQ_LIBRARY)
        # Check the linked library itself, including installs with no pkg-config metadata.
        include(CheckCXXSourceRuns)
        include(CMakePushCheckState)
        cmake_push_check_state(RESET)
        set(CMAKE_REQUIRED_INCLUDES "${STD_LIBZMQ_INCLUDE_DIR}")
        set(CMAKE_REQUIRED_LIBRARIES "${STD_LIBZMQ_LIBRARY}")
        unset(ZLINK_STD_LIBZMQ_VERSION_MATCHES CACHE)
        check_cxx_source_runs("
            #include <zmq.h>
            int main() {
                int major, minor, patch;
                zmq_version(&major, &minor, &patch);
                return major != ZMQ_VERSION_MAJOR || minor != ZMQ_VERSION_MINOR
                    || patch != ZMQ_VERSION_PATCH;
            }" ZLINK_STD_LIBZMQ_VERSION_MATCHES)
        cmake_pop_check_state()
        if(NOT ZLINK_STD_LIBZMQ_VERSION_MATCHES)
            message(FATAL_ERROR
                "with_zmq requires a runnable libzmq matching its 4.3.5 headers. "
                "Version check failed for ${STD_LIBZMQ_LIBRARY}.")
        endif()
    endif()
endif()

set(ZLINK_INCLUDE_DIR "${ZLINK_C_BINDINGS_DIR}/include")
set(ZLINK_C_PERF_COMMON_DIR "${ZLINK_C_BINDINGS_DIR}/perf/common")
set(ZLINK_C_PERF_STREAMCLIENT_DIR
    "${ZLINK_C_BINDINGS_DIR}/perf/common/streamclient")
set(ZLINK_C_PERF_MULTI_COMMON_DIR "${ZLINK_C_BINDINGS_DIR}/perf/multi/common")

if(MSVC)
    set(BENCH_CXX_FLAGS "/O2")
else()
    set(BENCH_CXX_FLAGS "-O3")
endif()

option(ZLINK_BUILD_WITH_ZMQ_ZLINK_BENCHES
       "Build zlink-vs-zmq comparison benches that depend on synchronous recv APIs"
       OFF)

function(add_std_zmq_bench_single name source)
    add_executable(${name} ${source})
    target_link_libraries(${name} PRIVATE ${STD_LIBZMQ_LIBRARY} Threads::Threads)
    target_include_directories(${name} PRIVATE ${STD_LIBZMQ_INCLUDE_DIR} ${CMAKE_CURRENT_SOURCE_DIR}/single/common)
    target_compile_options(${name} PRIVATE ${BENCH_CXX_FLAGS})
    target_compile_features(${name} PRIVATE cxx_std_17)
    
    if(WIN32)
        # Copy all runtime DLLs to the executable directory.
        add_custom_command(TARGET ${name} POST_BUILD
            COMMAND ${CMAKE_COMMAND} -E copy_if_different
            "${STD_LIBZMQ_DLL}"
            "$<TARGET_FILE_DIR:${name}>"
        )
    endif()
endfunction()

function(add_std_zmq_bench_multi name source)
    add_executable(${name} ${source})
    target_link_libraries(${name} PRIVATE ${STD_LIBZMQ_LIBRARY} Threads::Threads)
    if(TARGET OpenSSL::SSL)
        target_link_libraries(${name} PRIVATE OpenSSL::SSL OpenSSL::Crypto)
    endif()
    target_include_directories(${name} PRIVATE
        ${ZLINK_C_PERF_COMMON_DIR}
        ${ZLINK_C_PERF_STREAMCLIENT_DIR}
        ${ZLINK_C_PERF_MULTI_COMMON_DIR}
        ${CMAKE_CURRENT_SOURCE_DIR}/std_compat
        ${STD_LIBZMQ_INCLUDE_DIR}
        ${CMAKE_CURRENT_SOURCE_DIR}/multi/zmq
        ${CMAKE_CURRENT_SOURCE_DIR}/multi/common)
    target_compile_options(${name} PRIVATE ${BENCH_CXX_FLAGS})
    target_compile_definitions(${name} PRIVATE ZLINK_PERF_STD_COMPAT=1)
    target_compile_features(${name} PRIVATE cxx_std_17)
    
    if(WIN32)
        # Copy all runtime DLLs to the executable directory.
        add_custom_command(TARGET ${name} POST_BUILD
            COMMAND ${CMAKE_COMMAND} -E copy_if_different
            "${STD_LIBZMQ_DLL}"
            "$<TARGET_FILE_DIR:${name}>"
        )
    endif()
endfunction()

function(add_zlink_bench_single name source)
    add_executable(${name} ${source})
    target_link_libraries(${name} PRIVATE ${ZLINK_C_CORE_TARGET} Threads::Threads)
    if(NOT WIN32)
        target_link_libraries(${name} PRIVATE dl)
        set_target_properties(${name} PROPERTIES
            BUILD_RPATH "${ZLINK_C_CORE_RUNTIME_DIR}"
            INSTALL_RPATH "${ZLINK_C_CORE_RUNTIME_DIR}")
    endif()
    target_include_directories(${name} PRIVATE ${ZLINK_INCLUDE_DIR} ${CMAKE_CURRENT_SOURCE_DIR}/single/common)
    target_compile_options(${name} PRIVATE ${BENCH_CXX_FLAGS})
    target_compile_features(${name} PRIVATE cxx_std_17)
    
    if(WIN32)
        # Copy the custom zlink.dll to the executable directory
        add_custom_command(TARGET ${name} POST_BUILD
            COMMAND ${CMAKE_COMMAND} -E copy_if_different
            "$<TARGET_FILE:${ZLINK_C_CORE_TARGET}>"
            "$<TARGET_FILE_DIR:${name}>/zlink.dll"
        )
    endif()
endfunction()

function(add_zlink_bench_multi name source)
    add_executable(${name} ${source})
    target_link_libraries(${name} PRIVATE ${ZLINK_C_CORE_TARGET} Threads::Threads)
    if(NOT WIN32)
        target_link_libraries(${name} PRIVATE dl)
        set_target_properties(${name} PROPERTIES
            BUILD_RPATH "${ZLINK_C_CORE_RUNTIME_DIR}"
            INSTALL_RPATH "${ZLINK_C_CORE_RUNTIME_DIR}")
    endif()
    target_include_directories(${name} PRIVATE
        ${ZLINK_C_PERF_COMMON_DIR}
        ${ZLINK_C_PERF_STREAMCLIENT_DIR}
        ${ZLINK_C_PERF_MULTI_COMMON_DIR}
        ${ZLINK_INCLUDE_DIR}
        ${CMAKE_CURRENT_SOURCE_DIR}/multi/zlink
        ${CMAKE_CURRENT_SOURCE_DIR}/multi/common)
    target_compile_options(${name} PRIVATE ${BENCH_CXX_FLAGS})
    target_compile_definitions(${name} PRIVATE ZLINK_PERF_STD_COMPAT=1)
    target_compile_features(${name} PRIVATE cxx_std_17)
    
    if(WIN32)
        # Copy the custom zlink.dll to the executable directory
        add_custom_command(TARGET ${name} POST_BUILD
            COMMAND ${CMAKE_COMMAND} -E copy_if_different
            "$<TARGET_FILE:${ZLINK_C_CORE_TARGET}>"
            "$<TARGET_FILE_DIR:${name}>/zlink.dll"
        )
    endif()
endfunction()

if(EXISTS "${ZLINK_INCLUDE_DIR}/zlink.h")
    if(ZLINK_BUILD_WITH_ZMQ_ZLINK_BENCHES OR ZLINK_C_BUILD_NATIVE_BENCHES_ONLY)
        # --- zlink (current) ---
        add_zlink_bench_single(comp_zlink_pair single/zlink/bench_zlink_pair.cpp)
        add_zlink_bench_single(comp_zlink_pubsub single/zlink/bench_zlink_pubsub.cpp)
        add_zlink_bench_single(comp_zlink_dealer_dealer single/zlink/bench_zlink_dealer_dealer.cpp)
        add_zlink_bench_single(comp_zlink_dealer_router single/zlink/bench_zlink_dealer_router.cpp)
        add_zlink_bench_single(comp_zlink_router_router single/zlink/bench_zlink_router_router.cpp)
        add_zlink_bench_multi(comp_zlink_multi_dealer_dealer_client
                        multi/zlink/bench_zlink_multi_dealer_dealer_client.cpp)
        add_zlink_bench_multi(comp_zlink_multi_dealer_dealer_server
                        multi/zlink/bench_zlink_multi_dealer_dealer_server.cpp)
        add_zlink_bench_multi(comp_zlink_multi_dealer_router_client
                        multi/zlink/bench_zlink_multi_dealer_router_client.cpp)
        add_zlink_bench_multi(comp_zlink_multi_dealer_router_server
                        multi/zlink/bench_zlink_multi_dealer_router_server.cpp)
        add_zlink_bench_multi(comp_zlink_multi_router_router_client
                        multi/zlink/bench_zlink_multi_router_router_client.cpp)
        add_zlink_bench_multi(comp_zlink_multi_router_router_server
                        multi/zlink/bench_zlink_multi_router_router_server.cpp)
        add_zlink_bench_multi(comp_zlink_multi_pubsub_client
                        multi/zlink/bench_zlink_multi_pubsub_client.cpp)
        add_zlink_bench_multi(comp_zlink_multi_pubsub_server
                        multi/zlink/bench_zlink_multi_pubsub_server.cpp)

        add_zlink_bench_multi(comp_zlink_multi_stream_server
                        multi/zlink/bench_zlink_multi_stream_server.cpp)
        add_zlink_bench_multi(comp_zlink_multi_stream
                        multi/common/bench_multi_stream_client.cpp)
        target_include_directories(comp_zlink_multi_stream PRIVATE "${ZLINK_C_BENCH_BOOST_INCLUDE_DIR}")
        target_link_libraries(comp_zlink_multi_stream PRIVATE OpenSSL::SSL OpenSSL::Crypto)
        if(WIN32)
            target_link_libraries(comp_zlink_multi_stream PRIVATE Crypt32)
        endif()
    endif()
else()
    message(WARNING "zlink headers not found at ${ZLINK_INCLUDE_DIR}")
endif()

if(NOT ZLINK_C_BUILD_NATIVE_BENCHES_ONLY
   AND EXISTS "${STD_LIBZMQ_INCLUDE_DIR}/zmq.h" AND STD_LIBZMQ_LIBRARY)
    message(STATUS "Found standard libzmq for comparison: ${STD_LIBZMQ_LIBRARY}")

    # --- standard libzmq (baseline) ---
    add_std_zmq_bench_single(comp_std_zmq_pair single/zmq/bench_zmq_pair.cpp)
    add_std_zmq_bench_single(comp_std_zmq_pubsub single/zmq/bench_zmq_pubsub.cpp)
    add_std_zmq_bench_single(comp_std_zmq_dealer_dealer single/zmq/bench_zmq_dealer_dealer.cpp)
    add_std_zmq_bench_single(comp_std_zmq_dealer_router single/zmq/bench_zmq_dealer_router.cpp)
    add_std_zmq_bench_single(comp_std_zmq_router_router single/zmq/bench_zmq_router_router.cpp)
    add_std_zmq_bench_multi(comp_std_zmq_multi_dealer_dealer_client
                      multi/zmq/bench_zmq_multi_dealer_dealer_client.cpp)
    add_std_zmq_bench_multi(comp_std_zmq_multi_dealer_dealer_server
                      multi/zmq/bench_zmq_multi_dealer_dealer_server.cpp)
    add_std_zmq_bench_multi(comp_std_zmq_multi_dealer_router_client
                      multi/zmq/bench_zmq_multi_dealer_router_client.cpp)
    add_std_zmq_bench_multi(comp_std_zmq_multi_dealer_router_server
                      multi/zmq/bench_zmq_multi_dealer_router_server.cpp)
    add_std_zmq_bench_multi(comp_std_zmq_multi_router_router_client
                      multi/zmq/bench_zmq_multi_router_router_client.cpp)
    add_std_zmq_bench_multi(comp_std_zmq_multi_router_router_server
                      multi/zmq/bench_zmq_multi_router_router_server.cpp)
    add_std_zmq_bench_multi(comp_std_zmq_multi_pubsub_client
                      multi/zmq/bench_zmq_multi_pubsub_client.cpp)
    add_std_zmq_bench_multi(comp_std_zmq_multi_pubsub_server
                      multi/zmq/bench_zmq_multi_pubsub_server.cpp)
    add_std_zmq_bench_multi(comp_std_zmq_multi_stream_server
                      multi/zmq/bench_zmq_multi_stream.cpp)
    add_std_zmq_bench_multi(comp_std_zmq_multi_stream_client
                      multi/common/bench_multi_stream_client.cpp)

    if(ZLINK_C_REGISTER_CTEST)
        add_test(
            NAME test_with_zmq_unsupported_transport_exit
            COMMAND ${CMAKE_COMMAND}
                "-DPAIR=$<TARGET_FILE:comp_std_zmq_pair>"
                "-DPUBSUB=$<TARGET_FILE:comp_std_zmq_pubsub>"
                "-DDEALER_DEALER=$<TARGET_FILE:comp_std_zmq_dealer_dealer>"
                "-DDEALER_ROUTER=$<TARGET_FILE:comp_std_zmq_dealer_router>"
                "-DROUTER_ROUTER=$<TARGET_FILE:comp_std_zmq_router_router>"
                -P "${CMAKE_CURRENT_SOURCE_DIR}/single/tests/check_unsupported_transport.cmake")
        set_tests_properties(test_with_zmq_unsupported_transport_exit PROPERTIES
            LABELS "contract"
            TIMEOUT 30)
    endif()
elseif(NOT ZLINK_C_BUILD_NATIVE_BENCHES_ONLY)
    message(STATUS "Standard libzmq not found. Comparative benchmarks will be skipped.")
endif()
