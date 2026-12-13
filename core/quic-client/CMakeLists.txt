cmake_minimum_required(VERSION 3.20)
project(zlink_quic_client LANGUAGES C)

set(ZLINK_CLIENT_OPENSSL_ROOT "" CACHE PATH "OpenSSL 3.5.10 static PIC installation")
if(NOT ZLINK_CLIENT_OPENSSL_ROOT)
  message(FATAL_ERROR "Set ZLINK_CLIENT_OPENSSL_ROOT to the pinned OpenSSL 3.5.10 prefix")
endif()
if(NOT "${ZLINK_CLIENT_OPENSSL_ROOT}" STREQUAL "${ZLINK_CLIENT_OPENSSL_SEARCHED_ROOT}")
  unset(ZLINK_CLIENT_OPENSSL_INCLUDE CACHE)
  unset(ZLINK_CLIENT_OPENSSL_SSL CACHE)
  unset(ZLINK_CLIENT_OPENSSL_CRYPTO CACHE)
endif()
set(ZLINK_CLIENT_OPENSSL_SEARCHED_ROOT "${ZLINK_CLIENT_OPENSSL_ROOT}" CACHE INTERNAL "")
find_path(ZLINK_CLIENT_OPENSSL_INCLUDE openssl/opensslv.h
  PATHS "${ZLINK_CLIENT_OPENSSL_ROOT}" PATH_SUFFIXES include NO_DEFAULT_PATH REQUIRED)
find_file(ZLINK_CLIENT_OPENSSL_SSL libssl.a
  PATHS "${ZLINK_CLIENT_OPENSSL_ROOT}" PATH_SUFFIXES lib lib64 NO_DEFAULT_PATH REQUIRED)
find_file(ZLINK_CLIENT_OPENSSL_CRYPTO libcrypto.a
  PATHS "${ZLINK_CLIENT_OPENSSL_ROOT}" PATH_SUFFIXES lib lib64 NO_DEFAULT_PATH REQUIRED)
foreach(component SSL CRYPTO)
  add_library(ZlinkClientOpenSSL::${component} STATIC IMPORTED)
  set_target_properties(ZlinkClientOpenSSL::${component} PROPERTIES
    IMPORTED_LOCATION "${ZLINK_CLIENT_OPENSSL_${component}}"
    INTERFACE_INCLUDE_DIRECTORIES "${ZLINK_CLIENT_OPENSSL_INCLUDE}")
endforeach()
set(OPENSSL_ROOT_DIR "${ZLINK_CLIENT_OPENSSL_ROOT}")
set(OPENSSL_USE_STATIC_LIBS TRUE)
find_package(Threads REQUIRED)
find_package(OpenSSL 3.5 REQUIRED COMPONENTS SSL Crypto)
include("${CMAKE_CURRENT_SOURCE_DIR}/../builds/cmake/ngtcp2.cmake")
zlink_add_ngtcp2_client()

add_library(zlink_quic_client STATIC zlink_quic_client.c)
target_include_directories(zlink_quic_client PUBLIC "${CMAKE_CURRENT_SOURCE_DIR}")
target_compile_features(zlink_quic_client PRIVATE c_std_11)
set_target_properties(zlink_quic_client PROPERTIES POSITION_INDEPENDENT_CODE ON)
set(ZLINK_QUIC_CLIENT_LINK_DEPS
  ngtcp2_crypto_ossl_static ngtcp2_static
  ZlinkClientOpenSSL::SSL ZlinkClientOpenSSL::CRYPTO Threads::Threads ${CMAKE_DL_LIBS})
target_link_libraries(zlink_quic_client PRIVATE ${ZLINK_QUIC_CLIENT_LINK_DEPS})

# Linux standalone builds exercise the same shared-library form used by the
# UDP native client while retaining the static Core target above.
add_library(zlink_quic_client_native SHARED zlink_quic_client.c)
target_include_directories(zlink_quic_client_native PUBLIC "${CMAKE_CURRENT_SOURCE_DIR}")
target_compile_features(zlink_quic_client_native PRIVATE c_std_11)
set_target_properties(zlink_quic_client_native PROPERTIES
  OUTPUT_NAME zlink_quic_client POSITION_INDEPENDENT_CODE ON)
target_link_libraries(zlink_quic_client_native PRIVATE ${ZLINK_QUIC_CLIENT_LINK_DEPS})
# Keep the static ngtcp2 and OpenSSL symbols private to the shared module.
target_link_options(zlink_quic_client_native PRIVATE LINKER:--exclude-libs,ALL)

# Optional fixture library for deterministic replacement and blocked DATAGRAM writes.
add_library(zlink_quic_client_interop_seams SHARED EXCLUDE_FROM_ALL zlink_quic_client.c)
target_compile_features(zlink_quic_client_interop_seams PRIVATE c_std_11)
target_compile_definitions(zlink_quic_client_interop_seams PRIVATE ZLINK_QUIC_CLIENT_INTEROP_TEST)
target_link_libraries(zlink_quic_client_interop_seams PRIVATE ${ZLINK_QUIC_CLIENT_LINK_DEPS})
target_link_options(zlink_quic_client_interop_seams PRIVATE LINKER:--exclude-libs,ALL)

add_executable(zlink_quic_client_test test_zlink_quic_client.c zlink_quic_client.c)
target_compile_features(zlink_quic_client_test PRIVATE c_std_11)
target_compile_definitions(zlink_quic_client_test PRIVATE ZLINK_QUIC_CLIENT_TEST)
target_link_libraries(zlink_quic_client_test PRIVATE ${ZLINK_QUIC_CLIENT_LINK_DEPS})
enable_testing()
add_test(NAME zlink_quic_client_lifecycle COMMAND zlink_quic_client_test)
set_tests_properties(zlink_quic_client_lifecycle PROPERTIES TIMEOUT 15)

add_executable(zlink_quic_platform_test test_zlink_quic_platform.c)
target_compile_features(zlink_quic_platform_test PRIVATE c_std_11)
target_link_libraries(zlink_quic_platform_test PRIVATE Threads::Threads)
add_test(NAME zlink_quic_platform_wake COMMAND zlink_quic_platform_test)
set_tests_properties(zlink_quic_platform_wake PROPERTIES TIMEOUT 15)

add_executable(zlink_quic_client_dns_test test_zlink_quic_client_dns.c zlink_quic_client.c)
target_compile_features(zlink_quic_client_dns_test PRIVATE c_std_11)
target_link_libraries(zlink_quic_client_dns_test PRIVATE ${ZLINK_QUIC_CLIENT_LINK_DEPS})
target_compile_definitions(zlink_quic_client_dns_test PRIVATE ZLINK_QUIC_CLIENT_DNS_TEST)
target_link_options(zlink_quic_client_dns_test PRIVATE
  LINKER:--wrap=getaddrinfo LINKER:--wrap=freeaddrinfo LINKER:--wrap=pthread_create
  LINKER:--wrap=socket)
foreach(case destroy close timeout failure numeric reconnect race)
  add_test(NAME zlink_quic_client_dns_${case} COMMAND zlink_quic_client_dns_test ${case})
  set_tests_properties(zlink_quic_client_dns_${case} PROPERTIES TIMEOUT 15)
endforeach()
