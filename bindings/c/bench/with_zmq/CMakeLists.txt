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
        include(CheckCXXSymbolExists)
        set(CMAKE_REQUIRED_DEFINITIONS -DZMQ_BUILD_DRAFT_API)
        unset(BENCH_ZMQ_DRAFT_POLLER CACHE)
        check_cxx_symbol_exists(zmq_poller_new "zmq.h" BENCH_ZMQ_DRAFT_POLLER)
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

function(record_libzmq_runtime name)
    if(CMAKE_SYSTEM_NAME STREQUAL "Linux")
        file(REAL_PATH "${STD_LIBZMQ_LIBRARY}" libzmq_path)
        target_sources(${name} PRIVATE common/bench_libzmq_runtime.cpp)
        target_compile_definitions(${name} PRIVATE BENCH_LIBZMQ_PATH="${libzmq_path}")
        target_link_libraries(${name} PRIVATE ${CMAKE_DL_LIBS})
    endif()
endfunction()

function(add_std_zmq_bench_single name source)
    add_executable(${name} ${source})
    target_link_libraries(${name} PRIVATE ${STD_LIBZMQ_LIBRARY} Threads::Threads)
    target_include_directories(${name} PRIVATE ${STD_LIBZMQ_INCLUDE_DIR} ${CMAKE_CURRENT_SOURCE_DIR}/single/common)
    target_compile_options(${name} PRIVATE ${BENCH_CXX_FLAGS})
    target_compile_features(${name} PRIVATE cxx_std_17)
    record_libzmq_runtime(${name})
    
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
    add_dependencies(${name} bench_record_layout)
    target_link_libraries(${name} PRIVATE ${STD_LIBZMQ_LIBRARY} Threads::Threads)
    if(TARGET OpenSSL::SSL)
        target_link_libraries(${name} PRIVATE OpenSSL::SSL OpenSSL::Crypto)
    endif()
    target_include_directories(${name} PRIVATE
        ${ZLINK_C_PERF_COMMON_DIR}
        ${ZLINK_C_PERF_STREAMCLIENT_DIR}
        ${ZLINK_C_PERF_MULTI_COMMON_DIR}
        ${STD_LIBZMQ_INCLUDE_DIR}
        ${CMAKE_CURRENT_SOURCE_DIR}/multi/zmq
        ${CMAKE_CURRENT_SOURCE_DIR}/multi/common)
    target_compile_options(${name} PRIVATE ${BENCH_CXX_FLAGS})
    if(BENCH_ZMQ_DRAFT_POLLER)
        target_compile_definitions(${name} PRIVATE ZMQ_BUILD_DRAFT_API BENCH_ZMQ_DRAFT_POLLER)
    endif()
    target_compile_features(${name} PRIVATE cxx_std_17)
    if(NOT name STREQUAL "comp_std_zmq_multi_stream_client")
        record_libzmq_runtime(${name})
        target_sources(${name} PRIVATE multi/zmq/bench_zmq_setup.cpp)
    endif()
    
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

if(NOT ZLINK_C_BUILD_NATIVE_BENCHES_ONLY AND STD_LIBZMQ_LIBRARY)
    set(pubsub_source "${ZLINK_C_BINDINGS_DIR}/perf/multi/src/perf_multi_pubsub_server.cpp")
    set_property(DIRECTORY APPEND PROPERTY CMAKE_CONFIGURE_DEPENDS "${pubsub_source}")
    file(STRINGS "${pubsub_source}" topic_line REGEX "k_pubsub_topic = ")
    string(REGEX MATCH "\"[^\"]+\"" topic "${topic_line}")
    if(NOT topic)
        message(FATAL_ERROR "Cannot determine the C perf PUBSUB topic")
    endif()
    add_executable(bench_record_layout multi/common/bench_record_layout.cpp)
    target_compile_features(bench_record_layout PRIVATE cxx_std_17)
    target_compile_definitions(bench_record_layout PRIVATE PERF_TOPIC=${topic})
    target_include_directories(bench_record_layout PRIVATE ${ZLINK_INCLUDE_DIR}
        ${ZLINK_C_PERF_STREAMCLIENT_DIR} ${ZLINK_C_PERF_MULTI_COMMON_DIR} ${STD_LIBZMQ_INCLUDE_DIR})
    target_link_libraries(bench_record_layout PRIVATE ${STD_LIBZMQ_LIBRARY})
endif()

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
        foreach(pattern IN ITEMS dealer_dealer dealer_router router_router pubsub)
            foreach(role IN ITEMS client server)
                add_zlink_bench_multi(comp_zlink_multi_${pattern}_${role}
                    multi/zlink/bench_zlink_${role}.cpp)
                target_compile_definitions(comp_zlink_multi_${pattern}_${role} PRIVATE
                    BENCH_ZLINK_SOURCE="${ZLINK_C_BINDINGS_DIR}/perf/multi/src/perf_multi_${pattern}_${role}.cpp"
                    BENCH_RECALCULATE=$<OR:$<STREQUAL:${pattern},dealer_router>,$<STREQUAL:${pattern},router_router>>)
            endforeach()
        endforeach()

        if(ZLINK_C_REGISTER_CTEST)
            add_zlink_bench_multi(test_with_zmq_zlink_router_backpressure
                                  multi/tests/test_zlink_router_backpressure.cpp)
            add_test(NAME test_with_zmq_zlink_router_backpressure
                     COMMAND test_with_zmq_zlink_router_backpressure)
            set_tests_properties(test_with_zmq_zlink_router_backpressure
                                 PROPERTIES LABELS "contract" TIMEOUT 10)
        endif()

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
    foreach(pattern IN ITEMS dealer_dealer dealer_router router_router)
        add_std_zmq_bench_multi(comp_std_zmq_multi_${pattern}_client
            multi/zmq/bench_zmq_multi_sender.cpp)
        target_compile_definitions(comp_std_zmq_multi_${pattern}_client PRIVATE
            BENCH_ECHO=$<NOT:$<STREQUAL:${pattern},dealer_dealer>>
            BENCH_ROUTED_CLIENT=$<STREQUAL:${pattern},router_router>)
    endforeach()
    add_std_zmq_bench_multi(comp_std_zmq_multi_dealer_dealer_server
        multi/zmq/bench_zmq_multi_dealer_receiver.cpp)
    foreach(role IN ITEMS client server)
        add_std_zmq_bench_multi(comp_std_zmq_multi_pubsub_${role}
            multi/zmq/bench_zmq_multi_pubsub.cpp)
        target_compile_definitions(comp_std_zmq_multi_pubsub_${role} PRIVATE
            BENCH_PUBLISHER=$<STREQUAL:${role},server>)
    endforeach()
    foreach(pattern IN ITEMS dealer_router router_router)
        add_std_zmq_bench_multi(comp_std_zmq_multi_${pattern}_server
            multi/zmq/bench_zmq_multi_relay.cpp)
        target_compile_definitions(comp_std_zmq_multi_${pattern}_server PRIVATE
            BENCH_ROUTED_CLIENT=$<STREQUAL:${pattern},router_router>)
    endforeach()
    add_std_zmq_bench_multi(comp_std_zmq_multi_stream_server
                      multi/zmq/bench_zmq_multi_stream.cpp)
    add_std_zmq_bench_multi(comp_std_zmq_multi_stream_client
                      multi/common/bench_multi_stream_client.cpp)

    if(ZLINK_C_REGISTER_CTEST)
        add_std_zmq_bench_multi(test_with_zmq_router_backpressure
                                multi/tests/test_router_backpressure.cpp)
        add_test(NAME test_with_zmq_router_backpressure COMMAND test_with_zmq_router_backpressure)
        set_tests_properties(test_with_zmq_router_backpressure PROPERTIES LABELS "contract" TIMEOUT 10)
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
