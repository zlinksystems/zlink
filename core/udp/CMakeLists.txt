# SPDX-License-Identifier: MPL-2.0
cmake_minimum_required(VERSION 3.20)
project(zlink_udp_prototype LANGUAGES C CXX)
set(UDP_DIR "${CMAKE_CURRENT_SOURCE_DIR}")
include(cmake/paths.cmake)

option(ZLINK_UDP_CROSS_CHILD "Disable the CTest that recursively builds both backends" OFF)
option(ZLINK_UDP_AUTH_MUTATION_INFLATE "Test-only: append one byte to each server response" OFF)
# Configure a separate build with -DZLINK_UDP_ASAN=ON -DCMAKE_BUILD_TYPE=RelWithDebInfo,
# then build it and run ctest --test-dir <build-dir> --output-on-failure.
option(ZLINK_UDP_ASAN "Instrument the UDP prototype and its tests with AddressSanitizer" OFF)
if(ZLINK_UDP_ASAN)
    if(NOT CMAKE_C_COMPILER_ID MATCHES "^(GNU|Clang|AppleClang)$"
       OR NOT CMAKE_CXX_COMPILER_ID MATCHES "^(GNU|Clang|AppleClang)$")
        message(FATAL_ERROR "ZLINK_UDP_ASAN requires GCC or Clang")
    endif()
    add_compile_options(-fsanitize=address -fno-omit-frame-pointer)
    add_link_options(-fsanitize=address)
    if(CMAKE_SYSTEM_NAME STREQUAL "Linux")
        # A randomized PIE load address can collide with ASan shadow memory on Linux.
        add_compile_options("$<$<STREQUAL:$<TARGET_PROPERTY:TYPE>,EXECUTABLE>:-fno-pie>")
        add_link_options("$<$<STREQUAL:$<TARGET_PROPERTY:TYPE>,EXECUTABLE>:-no-pie>")
    endif()
endif()

find_package(Threads REQUIRED)
find_package(OpenSSL 3 REQUIRED COMPONENTS Crypto)
set(ZLINK_UDP_CRYPTO "sodium" CACHE STRING "Crypto backend: openssl or sodium")
set_property(CACHE ZLINK_UDP_CRYPTO PROPERTY STRINGS openssl sodium)
if(NOT ZLINK_UDP_CRYPTO STREQUAL "openssl" AND NOT ZLINK_UDP_CRYPTO STREQUAL "sodium")
    message(FATAL_ERROR "ZLINK_UDP_CRYPTO must be openssl or sodium")
endif()

set(YOJIMBO_DIR "${ZLINK_UDP_EXTERNAL_DIR}/yojimbo")
include(cmake/yojimbo.cmake)
zlink_add_yojimbo(yojimbo STATIC "${YOJIMBO_DIR}")
if(WIN32)
    target_link_libraries(yojimbo PUBLIC ws2_32)
else()
    target_link_libraries(yojimbo PUBLIC m)
endif()

if(ZLINK_UDP_CRYPTO STREQUAL "openssl")
    add_library(zlink_udp_crypto STATIC crypto/openssl/crypto.c)
    target_include_directories(zlink_udp_crypto BEFORE PUBLIC
        "${CMAKE_CURRENT_SOURCE_DIR}/crypto/openssl" "${ZLINK_UDP_EXTERNAL_DIR}")
    target_link_libraries(zlink_udp_crypto PUBLIC OpenSSL::Crypto Threads::Threads)
    if(UNIX AND NOT APPLE AND NOT CYGWIN)
        # Reaches every shared library that contains the backend. See cipher_ctx_key in crypto.c.
        target_link_options(zlink_udp_crypto INTERFACE "LINKER:-z,nodelete")
    endif()
else()
    add_library(zlink_udp_crypto OBJECT "${YOJIMBO_DIR}/sodium/sodium.c")
    target_include_directories(zlink_udp_crypto PUBLIC "${YOJIMBO_DIR}/sodium")
    target_compile_options(zlink_udp_crypto PRIVATE $<$<C_COMPILER_ID:GNU,Clang>:-w> $<$<C_COMPILER_ID:MSVC>:/w>)
endif()
target_link_libraries(yojimbo PUBLIC zlink_udp_crypto)

include(CheckSymbolExists)
check_symbol_exists(explicit_bzero "string.h" ZLINK_UDP_HAVE_EXPLICIT_BZERO)
add_library(zlink_udp_issuer issuer/issuer.c)
target_include_directories(zlink_udp_issuer PUBLIC
    $<BUILD_INTERFACE:${CMAKE_CURRENT_SOURCE_DIR}/issuer/include>
    $<INSTALL_INTERFACE:include>)
target_compile_features(zlink_udp_issuer PRIVATE c_std_11)
target_link_libraries(zlink_udp_issuer PRIVATE yojimbo Threads::Threads)
target_compile_definitions(zlink_udp_issuer PRIVATE
    $<$<BOOL:${ZLINK_UDP_HAVE_EXPLICIT_BZERO}>:ZLINK_UDP_HAVE_EXPLICIT_BZERO>)
# The always-shared test reader links the crypto library, so it is PIC in every build.
set_target_properties(zlink_udp_crypto PROPERTIES POSITION_INDEPENDENT_CODE ON)
if(BUILD_SHARED_LIBS)
    set_target_properties(zlink_udp_issuer PROPERTIES C_VISIBILITY_PRESET hidden)
    set_target_properties(yojimbo PROPERTIES POSITION_INDEPENDENT_CODE ON
        C_VISIBILITY_PRESET hidden CXX_VISIBILITY_PRESET hidden)
    set_target_properties(zlink_udp_crypto PROPERTIES
        C_VISIBILITY_PRESET hidden CXX_VISIBILITY_PRESET hidden)
    target_compile_definitions(zlink_udp_issuer PUBLIC ZLINK_UDP_ISSUER_SHARED
        PRIVATE ZLINK_UDP_ISSUER_BUILD)
endif()

# A shared issuer is the only installable form: its private static dependencies
# (yojimbo, crypto) stay inside the library, so the export needs no other targets.
# Consumers use find_package(zlink_udp_issuer CONFIG) and the zlink::udp_issuer
# imported target. Core release archives ship the client from the standalone
# build under unity/native. The issuer has its own distribution.
if(BUILD_SHARED_LIBS)
    include(GNUInstallDirs)
    set_target_properties(zlink_udp_issuer PROPERTIES EXPORT_NAME udp_issuer)
    install(TARGETS zlink_udp_issuer EXPORT zlink_udp_issuerTargets
        RUNTIME DESTINATION ${CMAKE_INSTALL_BINDIR}
        LIBRARY DESTINATION ${CMAKE_INSTALL_LIBDIR}
        ARCHIVE DESTINATION ${CMAKE_INSTALL_LIBDIR})
    install(FILES issuer/include/zlink_udp_issuer.h DESTINATION ${CMAKE_INSTALL_INCLUDEDIR})
    install(EXPORT zlink_udp_issuerTargets NAMESPACE zlink:: FILE zlink_udp_issuerTargets.cmake
        DESTINATION ${CMAKE_INSTALL_LIBDIR}/cmake/zlink_udp_issuer)
    install(FILES cmake/zlink_udp_issuerConfig.cmake
        DESTINATION ${CMAKE_INSTALL_LIBDIR}/cmake/zlink_udp_issuer)
endif()

# Shared native reader used by cross-platform .NET issuer tests.
add_library(zlink_udp_test_reader SHARED tests/read_fixture.c)
target_include_directories(zlink_udp_test_reader PRIVATE
    "${YOJIMBO_DIR}/netcode")
target_compile_definitions(zlink_udp_test_reader PRIVATE NETCODE_ENABLE_TESTS=0)
target_link_libraries(zlink_udp_test_reader PRIVATE zlink_udp_crypto)
if(WIN32)
    target_link_libraries(zlink_udp_test_reader PRIVATE ws2_32)
endif()
set_target_properties(zlink_udp_test_reader PROPERTIES WINDOWS_EXPORT_ALL_SYMBOLS ON)

add_executable(zlink_udp_server server/server.cpp)
target_include_directories(zlink_udp_server PRIVATE server "${ZLINK_UDP_BOOST_DIR}")
target_link_libraries(zlink_udp_server PRIVATE yojimbo Threads::Threads)
if(ZLINK_UDP_AUTH_MUTATION_INFLATE)
    target_compile_definitions(zlink_udp_server PRIVATE ZLINK_UDP_AUTH_MUTATION_INFLATE=1)
endif()
add_library(zlink_udp_client STATIC client/client.cpp)
target_include_directories(zlink_udp_client PUBLIC client/include server "${ZLINK_UDP_BOOST_DIR}")
target_link_libraries(zlink_udp_client PUBLIC yojimbo Threads::Threads)
add_library(zlink_udp_client_test STATIC client/client.cpp)
target_include_directories(zlink_udp_client_test PUBLIC client/include server "${ZLINK_UDP_BOOST_DIR}")
target_compile_definitions(zlink_udp_client_test PRIVATE ZLINK_UDP_TEST_HOOKS=1)
target_link_libraries(zlink_udp_client_test PUBLIC yojimbo Threads::Threads)
add_executable(udp_token_issuer tools/token_issuer.c)
target_link_libraries(udp_token_issuer PRIVATE zlink_udp_issuer)
target_compile_definitions(udp_token_issuer PRIVATE
    $<$<BOOL:${ZLINK_UDP_HAVE_EXPLICIT_BZERO}>:ZLINK_UDP_HAVE_EXPLICIT_BZERO>)
if(UNIX)
    target_compile_definitions(zlink_udp_server PRIVATE ZLINK_UDP_SLOT_QUERY)
    target_compile_definitions(udp_token_issuer PRIVATE ZLINK_UDP_SLOT_QUERY)
endif()
add_executable(udp_load_client tools/load_client.cpp)
target_include_directories(udp_load_client PRIVATE server "${ZLINK_UDP_BOOST_DIR}")
target_link_libraries(udp_load_client PRIVATE yojimbo Threads::Threads)
add_executable(udp_auth_probe tools/auth_probe.cpp)
target_link_libraries(udp_auth_probe PRIVATE zlink_udp_client_test)
add_executable(udp_client_lifecycle_tests tests/client_lifecycle.cpp)
target_link_libraries(udp_client_lifecycle_tests PRIVATE zlink_udp_client_test)
add_executable(udp_client_backpressure_tests tests/client_backpressure.cpp)
target_link_libraries(udp_client_backpressure_tests PRIVATE zlink_udp_client_test)
add_executable(udp_capacity_probe tests/capacity_probe.cpp)
target_link_libraries(udp_capacity_probe PRIVATE zlink_udp_client_test)

add_executable(udp_crypto_tests tests/crypto_tests.c)
target_link_libraries(udp_crypto_tests PRIVATE zlink_udp_crypto)
if(NOT ZLINK_UDP_CRYPTO STREQUAL "openssl")
    add_library(zlink_udp_crypto_openssl STATIC crypto/openssl/crypto.c)
    target_include_directories(zlink_udp_crypto_openssl BEFORE PUBLIC "${CMAKE_CURRENT_SOURCE_DIR}/crypto/openssl" "${ZLINK_UDP_EXTERNAL_DIR}")
    target_link_libraries(zlink_udp_crypto_openssl PUBLIC OpenSSL::Crypto Threads::Threads)
    add_executable(udp_crypto_openssl_tests tests/crypto_tests.c)
    target_link_libraries(udp_crypto_openssl_tests PRIVATE zlink_udp_crypto_openssl)
else()
    add_library(zlink_udp_crypto_sodium OBJECT "${YOJIMBO_DIR}/sodium/sodium.c")
    target_include_directories(zlink_udp_crypto_sodium PUBLIC "${YOJIMBO_DIR}/sodium")
    target_compile_options(zlink_udp_crypto_sodium PRIVATE $<$<C_COMPILER_ID:GNU,Clang>:-w> $<$<C_COMPILER_ID:MSVC>:/w>)
    add_executable(udp_crypto_sodium_tests tests/crypto_tests.c)
    target_link_libraries(udp_crypto_sodium_tests PRIVATE zlink_udp_crypto_sodium)
endif()
add_executable(udp_crypto_probe tests/crypto_probe.c)
target_link_libraries(udp_crypto_probe PRIVATE zlink_udp_crypto)
add_executable(udp_issuer_open_probe tests/issuer_open_probe.c)
target_link_libraries(udp_issuer_open_probe PRIVATE zlink_udp_issuer)
add_executable(udp_channel_tests tests/channel_tests.cpp)
target_include_directories(udp_channel_tests PRIVATE server)
add_executable(udp_receive_buffer_warning_tests tests/receive_buffer_warning.cpp)
add_test(NAME udp_receive_buffer_warning COMMAND udp_receive_buffer_warning_tests)
add_executable(udp_adapter_tests tests/adapter_tests.cpp)
target_include_directories(udp_adapter_tests PRIVATE server)
target_link_libraries(udp_adapter_tests PRIVATE yojimbo)
add_executable(udp_yjmb_server tests/interop_peer.cpp)
target_compile_definitions(udp_yjmb_server PRIVATE ZLINK_UDP_PEER_SERVER=1)
target_link_libraries(udp_yjmb_server PRIVATE yojimbo)
add_executable(udp_yjmb_client tests/interop_peer.cpp)
target_compile_definitions(udp_yjmb_client PRIVATE ZLINK_UDP_PEER_CLIENT=1)
target_link_libraries(udp_yjmb_client PRIVATE zlink_udp_client)
enable_testing()
add_executable(udp_issuer_abi_tests tests/issuer_abi_tests.c issuer/issuer.c)
target_include_directories(udp_issuer_abi_tests PRIVATE issuer/include)
target_compile_features(udp_issuer_abi_tests PRIVATE c_std_11)
target_compile_definitions(udp_issuer_abi_tests PRIVATE ZLINK_UDP_TEST_HOOKS
    $<$<BOOL:${ZLINK_UDP_HAVE_EXPLICIT_BZERO}>:ZLINK_UDP_HAVE_EXPLICIT_BZERO>)
target_link_libraries(udp_issuer_abi_tests PRIVATE yojimbo Threads::Threads)
add_test(NAME udp_issuer_abi COMMAND udp_issuer_abi_tests)
add_executable(udp_issuer_layout_tests tests/issuer_layout_tests.c)
target_include_directories(udp_issuer_layout_tests PRIVATE issuer)
target_compile_features(udp_issuer_layout_tests PRIVATE c_std_11)
target_link_libraries(udp_issuer_layout_tests PRIVATE yojimbo Threads::Threads)
add_test(NAME udp_issuer_layout COMMAND udp_issuer_layout_tests)
if(BUILD_SHARED_LIBS)
    # Loads the issuer by path, so it does not link it.
    add_executable(udp_issuer_unload_tests tests/issuer_unload_tests.c)
    target_compile_features(udp_issuer_unload_tests PRIVATE c_std_11)
    target_link_libraries(udp_issuer_unload_tests PRIVATE Threads::Threads ${CMAKE_DL_LIBS})
    add_dependencies(udp_issuer_unload_tests zlink_udp_issuer)
    add_test(NAME udp_issuer_unload COMMAND udp_issuer_unload_tests $<TARGET_FILE:zlink_udp_issuer>)
    set_tests_properties(udp_issuer_unload PROPERTIES TIMEOUT 30)
endif()
add_test(NAME udp_crypto_${ZLINK_UDP_CRYPTO} COMMAND udp_crypto_tests)
if(TARGET udp_crypto_openssl_tests)
    add_test(NAME udp_crypto_openssl COMMAND udp_crypto_openssl_tests)
endif()
if(TARGET udp_crypto_sodium_tests)
    add_test(NAME udp_crypto_sodium COMMAND udp_crypto_sodium_tests)
endif()
add_executable(udp_client_unreliable_tests tests/client_unreliable.cpp)
target_compile_features(udp_client_unreliable_tests PRIVATE cxx_std_17)
target_link_libraries(udp_client_unreliable_tests PRIVATE zlink_udp_client zlink_udp_issuer)
add_test(NAME udp_client_unreliable COMMAND udp_client_unreliable_tests)
set_tests_properties(udp_client_unreliable PROPERTIES TIMEOUT 15)
add_test(NAME udp_channel_semantics COMMAND udp_channel_tests)
add_test(NAME udp_adapter_receive_drain COMMAND udp_adapter_tests)
if(NOT ZLINK_UDP_CROSS_CHILD)
    find_package(Python3 REQUIRED COMPONENTS Interpreter)
    add_test(NAME udp_server_state_age
        COMMAND "${Python3_EXECUTABLE}" "${CMAKE_CURRENT_SOURCE_DIR}/tests/test_server_state_age.py"
            "$<TARGET_FILE:zlink_udp_server>" "$<TARGET_FILE:udp_load_client>")
    set_tests_properties(udp_server_state_age PROPERTIES TIMEOUT 20)
    add_executable(udp_client_timeout_probe tests/client_timeout.cpp)
    target_link_libraries(udp_client_timeout_probe PRIVATE zlink_udp_client)
    foreach(scenario timeout public_address)
        add_test(NAME udp_client_${scenario}
            COMMAND "${Python3_EXECUTABLE}" -u "${CMAKE_CURRENT_SOURCE_DIR}/tests/test_client_connection.py"
                ${scenario} "$<TARGET_FILE:zlink_udp_server>" "$<TARGET_FILE:udp_token_issuer>"
                "$<TARGET_FILE:udp_client_timeout_probe>" "$<TARGET_FILE:udp_auth_probe>")
        set_tests_properties(udp_client_${scenario} PROPERTIES TIMEOUT 20)
    endforeach()
    add_test(NAME udp_server_adaptive_fast_tick
        COMMAND "${Python3_EXECUTABLE}" -u "${CMAKE_CURRENT_SOURCE_DIR}/tests/test_server_fast_tick.py"
            "$<TARGET_FILE:zlink_udp_server>" "$<TARGET_FILE:udp_yjmb_client>")
    set_tests_properties(udp_server_adaptive_fast_tick PROPERTIES TIMEOUT 30)
    add_test(NAME udp_server_capacity
        COMMAND "${Python3_EXECUTABLE}" -u "${CMAKE_CURRENT_SOURCE_DIR}/tests/test_server_capacity_128.py"
            "$<TARGET_FILE:zlink_udp_server>" "$<TARGET_FILE:udp_token_issuer>" "$<TARGET_FILE:udp_capacity_probe>")
    set_tests_properties(udp_server_capacity PROPERTIES TIMEOUT 90)
    if(UNIX)
        add_test(NAME udp_server_slot_selection
            COMMAND "${Python3_EXECUTABLE}" -u "${CMAKE_CURRENT_SOURCE_DIR}/tests/test_server_slot_selection.py"
                "$<TARGET_FILE:zlink_udp_server>" "$<TARGET_FILE:udp_token_issuer>" "$<TARGET_FILE:udp_capacity_probe>")
        set_tests_properties(udp_server_slot_selection PROPERTIES TIMEOUT 60)
        add_test(NAME udp_server_slot_socket_lifecycle
            COMMAND "${Python3_EXECUTABLE}" -B -u "${CMAKE_CURRENT_SOURCE_DIR}/tests/test_server_slot_socket.py"
                lifecycle "$<TARGET_FILE:zlink_udp_server>")
        set_tests_properties(udp_server_slot_socket_lifecycle PROPERTIES TIMEOUT 30)
        if(CMAKE_SYSTEM_NAME STREQUAL "Linux")
            add_test(NAME udp_server_slot_socket_accept_error
                COMMAND "${Python3_EXECUTABLE}" -B -u "${CMAKE_CURRENT_SOURCE_DIR}/tests/test_server_slot_socket.py"
                    accept-error "$<TARGET_FILE:zlink_udp_server>")
            set_tests_properties(udp_server_slot_socket_accept_error PROPERTIES TIMEOUT 20)
        endif()
    endif()
    add_test(NAME udp_crypto_cross_and_yojimbo_interop
        COMMAND "${Python3_EXECUTABLE}" "${CMAKE_CURRENT_SOURCE_DIR}/tests/run_cross.py"
            "${CMAKE_CURRENT_SOURCE_DIR}" "${CMAKE_CURRENT_BINARY_DIR}/cross"
            "-DZLINK_UDP_ASAN=${ZLINK_UDP_ASAN}"
            "$<IF:$<CONFIG:Debug>,-DCMAKE_BUILD_TYPE=Debug,-DCMAKE_BUILD_TYPE=Release>"
            "-DCMAKE_C_FLAGS_DEBUG=${CMAKE_C_FLAGS_DEBUG}"
            "-DCMAKE_CXX_FLAGS_DEBUG=${CMAKE_CXX_FLAGS_DEBUG}")
    set_tests_properties(udp_crypto_cross_and_yojimbo_interop PROPERTIES TIMEOUT 300 FIXTURES_SETUP udp_cross_binaries)
    add_test(NAME udp_low_bandwidth_liveness_window1_sequential
        COMMAND "${Python3_EXECUTABLE}" "${CMAKE_CURRENT_SOURCE_DIR}/tests/test_low_bandwidth.py"
            "${CMAKE_CURRENT_BINARY_DIR}/cross/openssl/udp_yjmb_server"
            "${CMAKE_CURRENT_BINARY_DIR}/cross/sodium/udp_yjmb_client")
    # Measured at 172.7s; 180s left only 7s of headroom.
    set_tests_properties(udp_low_bandwidth_liveness_window1_sequential PROPERTIES TIMEOUT 300 FIXTURES_REQUIRED udp_cross_binaries)
    add_test(NAME udp_send_round_fairness COMMAND udp_yjmb_server --send-fairness)
    set_tests_properties(udp_send_round_fairness PROPERTIES TIMEOUT 10)
    add_test(NAME udp_low_bandwidth_block_packetization
        COMMAND "${Python3_EXECUTABLE}" -u "${CMAKE_CURRENT_SOURCE_DIR}/tests/test_low_bandwidth.py"
            "$<TARGET_FILE:udp_yjmb_server>" "$<TARGET_FILE:udp_yjmb_client>" --block-packetization)
    set_tests_properties(udp_low_bandwidth_block_packetization PROPERTIES TIMEOUT 30)
    add_test(NAME udp_low_bandwidth_block_throughput
        COMMAND "${Python3_EXECUTABLE}" -u "${CMAKE_CURRENT_SOURCE_DIR}/tests/test_low_bandwidth.py"
            "$<TARGET_FILE:udp_yjmb_server>" "$<TARGET_FILE:udp_yjmb_client>" --throughput)
    set_tests_properties(udp_low_bandwidth_block_throughput PROPERTIES TIMEOUT 180
        FIXTURES_REQUIRED udp_cross_binaries)
    # 손실 1%·5% 측정: python3 tests/test_low_bandwidth.py <server> <client> --throughput-loss <permille> <seed>
    add_test(NAME udp_low_bandwidth_reliable_send_budget
        COMMAND "${Python3_EXECUTABLE}" "${CMAKE_CURRENT_SOURCE_DIR}/tests/test_low_bandwidth.py"
            "$<TARGET_FILE:udp_yjmb_server>" "$<TARGET_FILE:udp_yjmb_client>" --send-budget)
    set_tests_properties(udp_low_bandwidth_reliable_send_budget PROPERTIES TIMEOUT 105)
    add_test(NAME udp_auth_security
        COMMAND "${Python3_EXECUTABLE}" "${CMAKE_CURRENT_SOURCE_DIR}/tests/test_auth.py"
            "$<TARGET_FILE:zlink_udp_server>" "$<TARGET_FILE:udp_token_issuer>"
            "$<TARGET_FILE:udp_auth_probe>" "$<TARGET_FILE:udp_client_lifecycle_tests>"
            "$<TARGET_FILE:udp_client_backpressure_tests>")
    set_tests_properties(udp_auth_security PROPERTIES TIMEOUT 45 ENVIRONMENT "ZLINK_UDP_AUTH_TRAFFIC=1")
endif()

if(NOT ZLINK_UDP_CROSS_CHILD)
    find_package(OpenSSL 3 REQUIRED COMPONENTS SSL)
    add_library(zlink_udp_fallback STATIC fallback/coordinator.cpp)
    target_include_directories(zlink_udp_fallback PUBLIC fallback)
    target_compile_features(zlink_udp_fallback PUBLIC cxx_std_17)
    target_link_libraries(zlink_udp_fallback PUBLIC zlink_udp_client OpenSSL::SSL)

    add_executable(udp_fallback_tests tests/fallback_tests.cpp)
    # Resolve the client symbols with the test variant before the transitive production archive.
    target_link_libraries(udp_fallback_tests PRIVATE zlink_udp_fallback zlink_udp_client_test
        zlink_udp_issuer)
    foreach(scenario udp local_failure blocked stalled denied expired race timeout plaintext auth_denied
                     token_reuse token_auth_failure token_expiry)
        add_test(NAME udp_fallback_${scenario} COMMAND udp_fallback_tests ${scenario})
        set_tests_properties(udp_fallback_${scenario} PROPERTIES TIMEOUT 10 LABELS udp_fallback)
    endforeach()
    set_tests_properties(udp_fallback_blocked udp_fallback_stalled udp_fallback_expired
        udp_fallback_race udp_fallback_timeout PROPERTIES RUN_SERIAL TRUE)
endif()
