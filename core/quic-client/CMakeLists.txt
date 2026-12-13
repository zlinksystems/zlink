cmake_minimum_required(VERSION 3.20)
# Enable 16 KiB LOAD alignment for the library and native tests on NDK r27.
set(ANDROID_SUPPORT_FLEXIBLE_PAGE_SIZES ON)
project(zlink_quic_client LANGUAGES C)

set(ZLINK_CLIENT_OPENSSL_ROOT "" CACHE PATH "OpenSSL 3.5.10 static installation")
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
  PATHS "${ZLINK_CLIENT_OPENSSL_ROOT}" PATH_SUFFIXES include NO_DEFAULT_PATH
  NO_CMAKE_FIND_ROOT_PATH REQUIRED)
if(WIN32)
  if(NOT CMAKE_C_COMPILER_ID STREQUAL "MSVC" OR NOT CMAKE_C_COMPILER_ARCHITECTURE_ID STREQUAL "x64")
    message(FATAL_ERROR "Windows QUIC client packages require MSVC x64")
  endif()
  set(CMAKE_MSVC_RUNTIME_LIBRARY MultiThreadedDLL)
  set(openssl_suffix .lib)
  set(platform_libraries ws2_32)
else()
  set(openssl_suffix .a)
endif()
find_file(ZLINK_CLIENT_OPENSSL_SSL libssl${openssl_suffix}
  PATHS "${ZLINK_CLIENT_OPENSSL_ROOT}" PATH_SUFFIXES lib lib64 NO_DEFAULT_PATH
  NO_CMAKE_FIND_ROOT_PATH REQUIRED)
find_file(ZLINK_CLIENT_OPENSSL_CRYPTO libcrypto${openssl_suffix}
  PATHS "${ZLINK_CLIENT_OPENSSL_ROOT}" PATH_SUFFIXES lib lib64 NO_DEFAULT_PATH
  NO_CMAKE_FIND_ROOT_PATH REQUIRED)
foreach(component SSL CRYPTO)
  add_library(ZlinkClientOpenSSL::${component} STATIC IMPORTED)
  set_target_properties(ZlinkClientOpenSSL::${component} PROPERTIES
    IMPORTED_LOCATION "${ZLINK_CLIENT_OPENSSL_${component}}"
    INTERFACE_INCLUDE_DIRECTORIES "${ZLINK_CLIENT_OPENSSL_INCLUDE}")
endforeach()
set(OPENSSL_ROOT_DIR "${ZLINK_CLIENT_OPENSSL_ROOT}")
set(OPENSSL_USE_STATIC_LIBS TRUE)
find_package(Threads REQUIRED)
if(WIN32)
  set(OPENSSL_MSVC_STATIC_RT OFF)
  find_package(OpenSSL 3.5.10 EXACT REQUIRED COMPONENTS SSL Crypto)
  target_link_libraries(ZlinkClientOpenSSL::CRYPTO INTERFACE ws2_32 crypt32 advapi32 user32)
elseif(ANDROID OR CMAKE_SYSTEM_NAME STREQUAL "iOS")
  # Use the selected staging prefix in FindOpenSSL and the vendored ngtcp2 probe.
  set(OPENSSL_INCLUDE_DIR "${ZLINK_CLIENT_OPENSSL_INCLUDE}")
  set(OPENSSL_SSL_LIBRARY "${ZLINK_CLIENT_OPENSSL_SSL}")
  set(OPENSSL_CRYPTO_LIBRARY "${ZLINK_CLIENT_OPENSSL_CRYPTO}")
  if(CMAKE_SYSTEM_NAME STREQUAL "iOS")
    if(NOT ZLINK_IOS_OPENSSL_VERSION)
      message(FATAL_ERROR "Use build-ios.sh to select the pinned iOS OpenSSL inputs")
    endif()
    find_package(OpenSSL ${ZLINK_IOS_OPENSSL_VERSION} EXACT REQUIRED COMPONENTS SSL Crypto)
  else()
    find_package(OpenSSL 3.5.10 EXACT REQUIRED COMPONENTS SSL Crypto)
  endif()
else()
  find_package(OpenSSL 3.5 REQUIRED COMPONENTS SSL Crypto)
endif()
include("${CMAKE_CURRENT_SOURCE_DIR}/../builds/cmake/ngtcp2.cmake")
zlink_add_ngtcp2_client()

add_library(zlink_quic_client STATIC zlink_quic_client.c)
target_include_directories(zlink_quic_client PUBLIC "${CMAKE_CURRENT_SOURCE_DIR}")
target_compile_features(zlink_quic_client PRIVATE c_std_11)
set_target_properties(zlink_quic_client PROPERTIES POSITION_INDEPENDENT_CODE ON)
set(ZLINK_QUIC_CLIENT_LINK_DEPS
  ngtcp2_crypto_ossl_static ngtcp2_static
  ZlinkClientOpenSSL::SSL ZlinkClientOpenSSL::CRYPTO Threads::Threads ${CMAKE_DL_LIBS}
  ${platform_libraries})
target_link_libraries(zlink_quic_client PRIVATE ${ZLINK_QUIC_CLIENT_LINK_DEPS})

if(WIN32 OR CMAKE_SYSTEM_NAME STREQUAL "iOS")
  set(client_header "${CMAKE_CURRENT_SOURCE_DIR}/zlink_quic_client.h")
  set_property(DIRECTORY APPEND PROPERTY CMAKE_CONFIGURE_DEPENDS "${client_header}")
  file(READ "${client_header}" declarations)
  string(REGEX REPLACE "/\\*([^*]|\\*+[^*/])*\\*+/" "" declarations "${declarations}")
  string(REGEX REPLACE "//[^\n]*" "" declarations "${declarations}")
  string(REGEX MATCHALL "zlink_quic_[A-Za-z0-9_]+[ \t\r\n]*\\(" declarations "${declarations}")
  if(NOT declarations)
    message(FATAL_ERROR "No QUIC client ABI declarations found in ${client_header}")
  endif()
  string(REGEX REPLACE "[ \t\r\n]*\\(" "" symbols "${declarations}")
  list(SORT symbols)
  string(JOIN "\n" entries ${symbols})
  set(abi_symbols "${CMAKE_CURRENT_BINARY_DIR}/zlink_quic_client.symbols")
  file(GENERATE OUTPUT "${abi_symbols}" CONTENT "${entries}\n")
endif()

if(CMAKE_SYSTEM_NAME STREQUAL "iOS")
  # The packager needs the actual archives, including the static link closure.
  file(GENERATE OUTPUT "${CMAKE_CURRENT_BINARY_DIR}/zlink_quic_client.inputs" CONTENT
"$<TARGET_FILE:zlink_quic_client>
$<TARGET_FILE:ngtcp2_crypto_ossl_static>
$<TARGET_FILE:ngtcp2_static>
$<TARGET_FILE:ZlinkClientOpenSSL::SSL>
$<TARGET_FILE:ZlinkClientOpenSSL::CRYPTO>
")
else()
  add_library(zlink_quic_client_native SHARED zlink_quic_client.c)
  target_include_directories(zlink_quic_client_native PUBLIC "${CMAKE_CURRENT_SOURCE_DIR}")
  target_compile_features(zlink_quic_client_native PRIVATE c_std_11)
  set_target_properties(zlink_quic_client_native PROPERTIES
    OUTPUT_NAME zlink_quic_client POSITION_INDEPENDENT_CODE ON)
  target_link_libraries(zlink_quic_client_native PRIVATE ${ZLINK_QUIC_CLIENT_LINK_DEPS})
endif()

if(WIN32)
  # The static client and the DLL import library need distinct filenames.
  set_target_properties(zlink_quic_client PROPERTIES OUTPUT_NAME zlink_quic_client_static)
  set(exports "${CMAKE_CURRENT_BINARY_DIR}/zlink_quic_client.def")
  file(GENERATE OUTPUT "${exports}" CONTENT "EXPORTS\n${entries}\n")
  target_sources(zlink_quic_client_native PRIVATE "${exports}")
  set_property(TARGET zlink_quic_client_native APPEND PROPERTY LINK_DEPENDS "${exports}")
elseif(NOT CMAKE_SYSTEM_NAME STREQUAL "iOS")
  # Keep the static ngtcp2 and OpenSSL symbols private to the shared module.
  target_link_options(zlink_quic_client_native PRIVATE LINKER:--exclude-libs,ALL)

  # Optional fixture library for deterministic replacement and blocked DATAGRAM writes.
  add_library(zlink_quic_client_interop_seams SHARED EXCLUDE_FROM_ALL zlink_quic_client.c)
  target_compile_features(zlink_quic_client_interop_seams PRIVATE c_std_11)
  target_compile_definitions(zlink_quic_client_interop_seams PRIVATE ZLINK_QUIC_CLIENT_INTEROP_TEST)
  target_link_libraries(zlink_quic_client_interop_seams PRIVATE ${ZLINK_QUIC_CLIENT_LINK_DEPS})
  target_link_options(zlink_quic_client_interop_seams PRIVATE LINKER:--exclude-libs,ALL)
endif()

add_executable(zlink_quic_client_test test_zlink_quic_client.c zlink_quic_client.c)
target_compile_features(zlink_quic_client_test PRIVATE c_std_11)
target_compile_definitions(zlink_quic_client_test PRIVATE ZLINK_QUIC_CLIENT_TEST)
target_link_libraries(zlink_quic_client_test PRIVATE ${ZLINK_QUIC_CLIENT_LINK_DEPS})
enable_testing()
if(WIN32)
  get_filename_component(msvc_bin "${CMAKE_C_COMPILER}" DIRECTORY)
  find_program(ZLINK_QUIC_DUMPBIN NAMES dumpbin HINTS "${msvc_bin}" REQUIRED)
  add_test(NAME zlink_quic_client_abi COMMAND "${CMAKE_COMMAND}"
    "-Ddumpbin=${ZLINK_QUIC_DUMPBIN}" "-Dlibrary=$<TARGET_FILE:zlink_quic_client_native>"
    "-Dsymbols=${abi_symbols}" -P "${CMAKE_CURRENT_SOURCE_DIR}/check-symbols-win.cmake")
endif()

if(WIN32 OR ANDROID)
  # The remote S1 fixture and its port are managed by the V2 runner.
  set(unity_dir "${CMAKE_CURRENT_SOURCE_DIR}/../external/unity")
  add_executable(test_zlink_quic_v2_client test_zlink_quic_v2_client.c "${unity_dir}/unity.c")
  target_include_directories(test_zlink_quic_v2_client PRIVATE "${unity_dir}")
  target_compile_features(test_zlink_quic_v2_client PRIVATE c_std_11)
  target_link_libraries(test_zlink_quic_v2_client PRIVATE zlink_quic_client_native)
endif()
add_test(NAME zlink_quic_client_lifecycle COMMAND zlink_quic_client_test)
set_tests_properties(zlink_quic_client_lifecycle PROPERTIES TIMEOUT 15)

add_executable(zlink_quic_platform_test test_zlink_quic_platform.c)
target_compile_features(zlink_quic_platform_test PRIVATE c_std_11)
target_link_libraries(zlink_quic_platform_test PRIVATE Threads::Threads ${platform_libraries})
add_test(NAME zlink_quic_platform_wake COMMAND zlink_quic_platform_test)
add_test(NAME zlink_quic_platform_wait_fault COMMAND zlink_quic_platform_test --fault)
add_test(NAME zlink_quic_client_idle_wake_fault COMMAND zlink_quic_client_test --idle-wake-fault)
add_test(NAME zlink_quic_client_connecting_wake_fault COMMAND zlink_quic_client_test --connecting-wake-fault)
set_tests_properties(zlink_quic_platform_wait_fault zlink_quic_client_idle_wake_fault
  zlink_quic_client_connecting_wake_fault PROPERTIES TIMEOUT 15)
set_tests_properties(zlink_quic_platform_wake PROPERTIES TIMEOUT 15)
add_test(NAME zlink_quic_client_close_destroy_race COMMAND zlink_quic_client_test --race)
add_test(NAME zlink_quic_platform_wake_race COMMAND zlink_quic_platform_test --race)
add_test(NAME zlink_quic_platform_wait_timeout COMMAND zlink_quic_platform_test --timeout)
set_tests_properties(zlink_quic_client_close_destroy_race zlink_quic_platform_wake_race
  zlink_quic_platform_wait_timeout PROPERTIES TIMEOUT 30)

add_executable(zlink_quic_client_dns_test test_zlink_quic_client_dns.c zlink_quic_client.c)
target_compile_features(zlink_quic_client_dns_test PRIVATE c_std_11)
target_link_libraries(zlink_quic_client_dns_test PRIVATE ${ZLINK_QUIC_CLIENT_LINK_DEPS})
target_compile_definitions(zlink_quic_client_dns_test PRIVATE ZLINK_QUIC_CLIENT_DNS_TEST)
if(WIN32 OR ANDROID OR CMAKE_SYSTEM_NAME STREQUAL "iOS")
  set(test_ca "${CMAKE_CURRENT_SOURCE_DIR}/../tests/certs/gen/ca.crt")
  set(test_ca_path "${test_ca}")
  if(ANDROID)
    set(test_ca_path ca.crt)
  endif()
  foreach(target zlink_quic_client_test zlink_quic_client_dns_test)
    target_compile_definitions(${target} PRIVATE "ZLINK_QUIC_TEST_CA_FILE=\"${test_ca_path}\"")
    if(WIN32)
      target_compile_options(${target} PRIVATE /experimental:c11atomics)
    endif()
  endforeach()
endif()
foreach(case destroy close timeout failure numeric reconnect race)
  add_test(NAME zlink_quic_client_dns_${case} COMMAND zlink_quic_client_dns_test ${case})
  set_tests_properties(zlink_quic_client_dns_${case} PROPERTIES TIMEOUT 15)
endforeach()

if(CMAKE_SYSTEM_NAME STREQUAL "iOS")
  # Each simulator case starts with `simctl spawn`, which the CTest TIMEOUT also
  # counts. On macos-15-intel the spawn-to-first-output time ranged 1.2-10.9 s
  # over 16 runs and once passed 15 s with no case output (udp-ios run
  # 49122547122, Z:/logs/mcp/s2f7/rep-49122547122.log). Add this allowance to
  # each case budget; the deadlines inside the cases stay as they are.
  set(ZLINK_QUIC_SIMULATOR_SPAWN_ALLOWANCE_SECONDS 20)
  get_property(quic_tests DIRECTORY PROPERTY TESTS)
  foreach(quic_test IN LISTS quic_tests)
    get_test_property(${quic_test} TIMEOUT case_budget)
    math(EXPR case_budget "${case_budget} + ${ZLINK_QUIC_SIMULATOR_SPAWN_ALLOWANCE_SECONDS}")
    set_tests_properties(${quic_test} PROPERTIES TIMEOUT ${case_budget})
  endforeach()
endif()

if(ANDROID)
  install(TARGETS zlink_quic_client_native LIBRARY DESTINATION "lib/${ANDROID_ABI}")
  install(FILES zlink_quic_client.h DESTINATION include)
  install(TARGETS zlink_quic_client_test zlink_quic_platform_test zlink_quic_client_dns_test
    test_zlink_quic_v2_client RUNTIME DESTINATION "tests/${ANDROID_ABI}")
  install(FILES "${test_ca}" DESTINATION "tests/${ANDROID_ABI}")
endif()
