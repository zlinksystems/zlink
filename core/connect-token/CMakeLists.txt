# SPDX-License-Identifier: MPL-2.0
cmake_minimum_required(VERSION 3.20)
project(zlink_udp_issuer LANGUAGES C)

if(APPLE AND BUILD_SHARED_LIBS)
    set(OPENSSL_USE_STATIC_LIBS TRUE)
endif()
find_package(OpenSSL 3 REQUIRED COMPONENTS Crypto)
if(APPLE AND BUILD_SHARED_LIBS AND NOT OPENSSL_CRYPTO_LIBRARY MATCHES "[.]a$")
    message(FATAL_ERROR "The macOS issuer requires a static libcrypto archive")
endif()
find_package(Threads REQUIRED)
include(CheckSymbolExists)
check_symbol_exists(explicit_bzero "string.h" ZLINK_UDP_HAVE_EXPLICIT_BZERO)

add_library(zlink_connect_token_codec OBJECT src/netcode_token.c src/token_crypto.c)
target_compile_features(zlink_connect_token_codec PRIVATE c_std_11)
target_link_libraries(zlink_connect_token_codec PUBLIC OpenSSL::Crypto Threads::Threads)
if(WIN32)
    target_link_libraries(zlink_connect_token_codec PUBLIC ws2_32)
endif()
set_target_properties(zlink_connect_token_codec PROPERTIES
    POSITION_INDEPENDENT_CODE ON C_VISIBILITY_PRESET hidden)

add_library(zlink_udp_issuer src/issuer.c)
add_library(zlink::udp_issuer ALIAS zlink_udp_issuer)
target_include_directories(zlink_udp_issuer PUBLIC
    $<BUILD_INTERFACE:${CMAKE_CURRENT_SOURCE_DIR}/include>
    $<INSTALL_INTERFACE:include>)
target_compile_features(zlink_udp_issuer PRIVATE c_std_11)
target_compile_definitions(zlink_udp_issuer PRIVATE
    $<$<BOOL:${ZLINK_UDP_HAVE_EXPLICIT_BZERO}>:ZLINK_UDP_HAVE_EXPLICIT_BZERO>)
target_link_libraries(zlink_udp_issuer PRIVATE zlink_connect_token_codec)

if(BUILD_SHARED_LIBS)
    include(GNUInstallDirs)
    set_target_properties(zlink_udp_issuer PROPERTIES
        C_VISIBILITY_PRESET hidden EXPORT_NAME udp_issuer)
    target_compile_definitions(zlink_udp_issuer PUBLIC ZLINK_UDP_ISSUER_SHARED
        PRIVATE ZLINK_UDP_ISSUER_BUILD)
    # Keep archive symbols out of the public issuer ABI when linking static OpenSSL.
    if(APPLE)
        target_link_options(zlink_udp_issuer PRIVATE
            "LINKER:-exported_symbol,_zlink_udp_issuer_abi_version"
            "LINKER:-exported_symbol,_zlink_udp_issue_connect_token"
            "LINKER:-exported_symbol,_zlink_udp_open_connect_token")
    elseif(CMAKE_SYSTEM_NAME STREQUAL "Linux")
        target_link_options(zlink_udp_issuer PRIVATE "LINKER:--exclude-libs,ALL")
    endif()
    install(TARGETS zlink_udp_issuer EXPORT zlink_udp_issuerTargets
        RUNTIME DESTINATION ${CMAKE_INSTALL_BINDIR}
        LIBRARY DESTINATION ${CMAKE_INSTALL_LIBDIR}
        ARCHIVE DESTINATION ${CMAKE_INSTALL_LIBDIR})
    install(FILES include/zlink_udp_issuer.h DESTINATION ${CMAKE_INSTALL_INCLUDEDIR})
    install(EXPORT zlink_udp_issuerTargets NAMESPACE zlink:: FILE zlink_udp_issuerTargets.cmake
        DESTINATION ${CMAKE_INSTALL_LIBDIR}/cmake/zlink_udp_issuer)
    install(FILES cmake/zlink_udp_issuerConfig.cmake
        DESTINATION ${CMAKE_INSTALL_LIBDIR}/cmake/zlink_udp_issuer)
    install(FILES NOTICE DESTINATION ${CMAKE_INSTALL_DATADIR}/licenses/zlink_udp_issuer)
endif()

set(_test_default OFF)
if(CMAKE_SOURCE_DIR STREQUAL CMAKE_CURRENT_SOURCE_DIR)
    set(_test_default ON)
endif()
option(ZLINK_CONNECT_TOKEN_BUILD_TESTS "Build the issuer tests and native test reader" ${_test_default})
if(ZLINK_CONNECT_TOKEN_BUILD_TESTS)
    enable_testing()
    add_library(zlink_udp_test_reader SHARED tests/read_fixture.c)
    target_include_directories(zlink_udp_test_reader PRIVATE src)
    target_compile_definitions(zlink_udp_test_reader PRIVATE
        $<$<BOOL:${ZLINK_UDP_HAVE_EXPLICIT_BZERO}>:ZLINK_UDP_HAVE_EXPLICIT_BZERO>)
    set_target_properties(zlink_udp_test_reader PROPERTIES
        C_VISIBILITY_PRESET hidden WINDOWS_EXPORT_ALL_SYMBOLS OFF)
    target_link_libraries(zlink_udp_test_reader PRIVATE zlink_connect_token_codec)

    add_executable(udp_issuer_abi_tests tests/issuer_abi_tests.c src/issuer.c)
    target_include_directories(udp_issuer_abi_tests PRIVATE include src)
    target_compile_features(udp_issuer_abi_tests PRIVATE c_std_11)
    target_compile_definitions(udp_issuer_abi_tests PRIVATE ZLINK_UDP_TEST_HOOKS
        $<$<BOOL:${ZLINK_UDP_HAVE_EXPLICIT_BZERO}>:ZLINK_UDP_HAVE_EXPLICIT_BZERO>)
    target_link_libraries(udp_issuer_abi_tests PRIVATE zlink_connect_token_codec)
    add_test(NAME udp_issuer_abi COMMAND udp_issuer_abi_tests)

    add_executable(udp_token_crypto_kat_tests tests/token_crypto_kat.c)
    target_include_directories(udp_token_crypto_kat_tests PRIVATE src)
    target_compile_features(udp_token_crypto_kat_tests PRIVATE c_std_11)
    target_link_libraries(udp_token_crypto_kat_tests PRIVATE zlink_connect_token_codec)
    add_test(NAME udp_token_crypto_kat COMMAND udp_token_crypto_kat_tests)

    add_executable(udp_issuer_open_probe tests/issuer_open_probe.c)
    target_link_libraries(udp_issuer_open_probe PRIVATE zlink_udp_issuer)
    add_test(NAME udp_issuer_open COMMAND "${CMAKE_COMMAND}"
        "-DPROBE=$<TARGET_FILE:udp_issuer_open_probe>"
        -P "${CMAKE_CURRENT_SOURCE_DIR}/tests/issuer_open.cmake")
endif()
