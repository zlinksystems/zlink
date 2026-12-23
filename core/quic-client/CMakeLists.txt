cmake_minimum_required(VERSION 3.20)
# Enable 16 KiB LOAD alignment for the library and native tests on NDK r27.
set(ANDROID_SUPPORT_FLEXIBLE_PAGE_SIZES ON)
project(zlink_quic_client LANGUAGES C)

set(ZLINK_CLIENT_OPENSSL_ROOT "" CACHE PATH "OpenSSL static installation")
if(NOT ZLINK_CLIENT_OPENSSL_ROOT)
  message(FATAL_ERROR "Set ZLINK_CLIENT_OPENSSL_ROOT to the OpenSSL static installation")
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
  target_link_libraries(ZlinkClientOpenSSL::CRYPTO INTERFACE ws2_32 crypt32 advapi32 user32)
endif()
if(ANDROID OR APPLE)
  # Use the selected staging prefix in FindOpenSSL and the vendored ngtcp2 probe.
  set(OPENSSL_INCLUDE_DIR "${ZLINK_CLIENT_OPENSSL_INCLUDE}")
  set(OPENSSL_SSL_LIBRARY "${ZLINK_CLIENT_OPENSSL_SSL}")
  set(OPENSSL_CRYPTO_LIBRARY "${ZLINK_CLIENT_OPENSSL_CRYPTO}")
endif()
if(WIN32 OR ANDROID OR CMAKE_SYSTEM_NAME STREQUAL "iOS")
  if(NOT ZLINK_CLIENT_OPENSSL_VERSION)
    message(FATAL_ERROR "Set ZLINK_CLIENT_OPENSSL_VERSION from build-openssl-linux.sh --print-inputs")
  endif()
  find_package(OpenSSL ${ZLINK_CLIENT_OPENSSL_VERSION} EXACT REQUIRED COMPONENTS SSL Crypto)
else()
  find_package(OpenSSL 3.5 REQUIRED COMPONENTS SSL Crypto)
endif()
include("${CMAKE_CURRENT_SOURCE_DIR}/../builds/cmake/ngtcp2.cmake")
zlink_add_ngtcp2_client()
if(CMAKE_SYSTEM_NAME STREQUAL "Darwin")
  # macOS has no eventfd or SOCK_NONBLOCK either. Select the Darwin (pipe and fcntl) code that
  # zlink_quic_platform.h enables for iOS; like iOS, it requires an explicit CA file.
  add_compile_definitions(ZLINK_QUIC_PLATFORM_IOS=1)
endif()

add_library(zlink_quic_client STATIC zlink_quic_client.c)
target_include_directories(zlink_quic_client PUBLIC "${CMAKE_CURRENT_SOURCE_DIR}")
target_compile_features(zlink_quic_client PRIVATE c_std_11)
set_target_properties(zlink_quic_client PROPERTIES POSITION_INDEPENDENT_CODE ON)
set(ZLINK_QUIC_CLIENT_LINK_DEPS
  ngtcp2_crypto_ossl_static ngtcp2_static
  ZlinkClientOpenSSL::SSL ZlinkClientOpenSSL::CRYPTO Threads::Threads ${CMAKE_DL_LIBS}
  ${platform_libraries})
target_link_libraries(zlink_quic_client PRIVATE ${ZLINK_QUIC_CLIENT_LINK_DEPS})

option(ZLINK_QUIC_SIMULATOR_TESTS "Run the QUIC unit cases in one simulator process" OFF)
if(WIN32 OR APPLE OR ZLINK_QUIC_SIMULATOR_TESTS)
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
elseif(CMAKE_SYSTEM_NAME STREQUAL "Darwin")
  # ld64 has no --exclude-libs; list the C ABI so ngtcp2 and OpenSSL stay private.
  set(exports "${CMAKE_CURRENT_BINARY_DIR}/zlink_quic_client.exp")
  list(TRANSFORM symbols PREPEND "_" OUTPUT_VARIABLE entries)
  string(JOIN "\n" entries ${entries})
  file(GENERATE OUTPUT "${exports}" CONTENT "${entries}\n")
  target_link_options(zlink_quic_client_native PRIVATE "LINKER:-exported_symbols_list,${exports}")
  set_property(TARGET zlink_quic_client_native APPEND PROPERTY LINK_DEPENDS "${exports}")
  # Same lookup as libzlink.dylib: consumers use their rpath, siblings the library directory.
  set_target_properties(zlink_quic_client_native PROPERTIES
    MACOSX_RPATH ON INSTALL_RPATH "@loader_path")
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

enable_testing()
if(ZLINK_QUIC_SIMULATOR_TESTS)
  find_package(Python3 REQUIRED COMPONENTS Interpreter)
  set(simulator_runner "${CMAKE_CURRENT_SOURCE_DIR}/run-ios-simulator.py")
  set(simulator_log "${CMAKE_CURRENT_BINARY_DIR}/quic-simulator.log")
  set(simulator_cases "")
  set(simulator_case_budget 0)
endif()

function(add_quic_test_target target)
  if(ZLINK_QUIC_SIMULATOR_TESTS)
    add_library(${target} OBJECT ${ARGN})
    target_compile_definitions(${target} PRIVATE main=${target}_main ZLINK_QUIC_BUNDLED_TEST)
  else()
    add_executable(${target} ${ARGN})
  endif()
  target_compile_features(${target} PRIVATE c_std_11)
endfunction()

function(add_quic_case name target timeout)
  if(ZLINK_QUIC_SIMULATOR_TESTS)
    add_test(NAME ${name} COMMAND "${Python3_EXECUTABLE}" "${simulator_runner}"
      check "${simulator_log}" "${name}")
    set_tests_properties(${name} PROPERTIES FIXTURES_REQUIRED quic_simulator)
    set(simulator_cases "${simulator_cases}QUIC_CASE(${name}, ${target}_main, ${timeout}, \"${ARGN}\")\n" PARENT_SCOPE)
    math(EXPR total "${simulator_case_budget} + ${timeout}")
    set(simulator_case_budget "${total}" PARENT_SCOPE)
  else()
    add_test(NAME ${name} COMMAND ${target} ${ARGN})
    set_tests_properties(${name} PROPERTIES TIMEOUT ${timeout})
  endif()
endfunction()

add_quic_test_target(zlink_quic_client_test test_zlink_quic_client.c zlink_quic_client.c)
target_compile_definitions(zlink_quic_client_test PRIVATE ZLINK_QUIC_CLIENT_TEST)
target_link_libraries(zlink_quic_client_test PRIVATE ${ZLINK_QUIC_CLIENT_LINK_DEPS})
if(WIN32)
  get_filename_component(msvc_bin "${CMAKE_C_COMPILER}" DIRECTORY)
  find_program(ZLINK_QUIC_DUMPBIN NAMES dumpbin HINTS "${msvc_bin}" REQUIRED)
  add_test(NAME zlink_quic_client_abi COMMAND "${CMAKE_COMMAND}"
    "-Ddumpbin=${ZLINK_QUIC_DUMPBIN}" "-Dlibrary=$<TARGET_FILE:zlink_quic_client_native>"
    "-Dsymbols=${abi_symbols}" -P "${CMAKE_CURRENT_SOURCE_DIR}/check-symbols-win.cmake")
endif()

if(WIN32 OR ANDROID)
  # The remote Core fixture and its port are managed by the interop runner.
  set(unity_dir "${CMAKE_CURRENT_SOURCE_DIR}/../external/unity")
  add_executable(test_zlink_quic_interop_client test_zlink_quic_interop_client.c "${unity_dir}/unity.c")
  target_include_directories(test_zlink_quic_interop_client PRIVATE "${unity_dir}")
  target_compile_features(test_zlink_quic_interop_client PRIVATE c_std_11)
  target_link_libraries(test_zlink_quic_interop_client PRIVATE zlink_quic_client_native)
endif()
add_quic_test_target(zlink_quic_platform_test test_zlink_quic_platform.c)
target_link_libraries(zlink_quic_platform_test PRIVATE Threads::Threads ${platform_libraries})

add_quic_test_target(zlink_quic_client_dns_test test_zlink_quic_client_dns.c zlink_quic_client.c)
target_link_libraries(zlink_quic_client_dns_test PRIVATE ${ZLINK_QUIC_CLIENT_LINK_DEPS})
target_compile_definitions(zlink_quic_client_dns_test PRIVATE ZLINK_QUIC_CLIENT_DNS_TEST)
if(WIN32 OR ANDROID OR APPLE)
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
add_quic_case(zlink_quic_client_lifecycle zlink_quic_client_test 15)
add_quic_case(zlink_quic_client_event_wait zlink_quic_client_test 15 --event-wait)
add_quic_case(zlink_quic_client_unanswered_shutdown zlink_quic_client_test 15 --unanswered-shutdown)
add_quic_case(zlink_quic_platform_wake zlink_quic_platform_test 15)
add_quic_case(zlink_quic_platform_wait_fault zlink_quic_platform_test 15 --fault)
add_quic_case(zlink_quic_client_idle_wake_fault zlink_quic_client_test 15 --idle-wake-fault)
add_quic_case(zlink_quic_client_connecting_wake_fault zlink_quic_client_test 15 --connecting-wake-fault)
add_quic_case(zlink_quic_client_close_destroy_race zlink_quic_client_test 30 --race)
add_quic_case(zlink_quic_platform_wake_race zlink_quic_platform_test 30 --race)
add_quic_case(zlink_quic_platform_wait_timeout zlink_quic_platform_test 30 --timeout)
foreach(case destroy close timeout failure numeric reconnect race)
  add_quic_case(zlink_quic_client_dns_${case} zlink_quic_client_dns_test 15 ${case})
endforeach()

if(ZLINK_QUIC_SIMULATOR_TESTS)
  if(NOT CMAKE_CROSSCOMPILING_EMULATOR)
    message(FATAL_ERROR "Set CMAKE_CROSSCOMPILING_EMULATOR to the simulator spawn command")
  endif()
  # Keep the DNS seams in their own client implementation, as in separate executables.
  foreach(symbol IN LISTS symbols)
    target_compile_definitions(zlink_quic_client_dns_test PRIVATE "${symbol}=dns_test_${symbol}")
  endforeach()
  file(GENERATE OUTPUT "${CMAKE_CURRENT_BINARY_DIR}/quic_simulator_cases.inc" CONTENT "${simulator_cases}")
  add_executable(zlink_quic_simulator_test MACOSX_BUNDLE test_zlink_quic_simulator.c)
  target_compile_features(zlink_quic_simulator_test PRIVATE c_std_11)
  target_include_directories(zlink_quic_simulator_test PRIVATE "${CMAKE_CURRENT_BINARY_DIR}")
  target_link_libraries(zlink_quic_simulator_test PRIVATE
    zlink_quic_client_test zlink_quic_platform_test zlink_quic_client_dns_test ${ZLINK_QUIC_CLIENT_LINK_DEPS})

  # The 200-spawn comparison run 49137628501 entered main after up to 33.93 s
  # (static app; P95 17.16 s), and run 49160212372 exceeded 20 s once before
  # main. Allow 60 s once for the suite launch; case budgets are unchanged.
  set(ZLINK_QUIC_SIMULATOR_SPAWN_ALLOWANCE_SECONDS 60)
  add_test(NAME zlink_quic_simulator_suite COMMAND "${Python3_EXECUTABLE}" "${simulator_runner}"
    run "${simulator_log}" "${ZLINK_QUIC_SIMULATOR_SPAWN_ALLOWANCE_SECONDS}" "${simulator_case_budget}"
    ${CMAKE_CROSSCOMPILING_EMULATOR} "$<TARGET_FILE:zlink_quic_simulator_test>")
  set_tests_properties(zlink_quic_simulator_suite PROPERTIES FIXTURES_SETUP quic_simulator)
endif()

string(TOLOWER "${CMAKE_OSX_SYSROOT}" ios_sysroot)
if(CMAKE_SYSTEM_NAME STREQUAL "iOS" AND ios_sysroot MATCHES "iphonesimulator")
  add_executable(zlink_quic_spawn_empty MACOSX_BUNDLE EXCLUDE_FROM_ALL test_zlink_quic_spawn.c)
  add_executable(zlink_quic_spawn_static MACOSX_BUNDLE EXCLUDE_FROM_ALL test_zlink_quic_spawn.c)
  target_link_libraries(zlink_quic_spawn_static PRIVATE zlink_quic_client)
  target_link_options(zlink_quic_spawn_static PRIVATE LINKER:-all_load)
  file(GENERATE OUTPUT "${CMAKE_CURRENT_BINARY_DIR}/quic_spawn_probes.txt" CONTENT
"$<TARGET_FILE:zlink_quic_spawn_empty>
$<TARGET_FILE:zlink_quic_spawn_static>
")
endif()

# build-ios.sh packages the symbol-isolated iOS archive itself.
if(NOT CMAKE_SYSTEM_NAME STREQUAL "iOS")
  set(library_dir lib)
  if(ANDROID)
    set(library_dir "lib/${ANDROID_ABI}")
  endif()
  install(TARGETS zlink_quic_client_native
    RUNTIME DESTINATION bin LIBRARY DESTINATION "${library_dir}" ARCHIVE DESTINATION lib)
  install(FILES zlink_quic_client.h DESTINATION include)
  install(FILES NOTICE DESTINATION share/licenses/zlink_quic_client)
endif()
if(ANDROID)
  install(TARGETS zlink_quic_client_test zlink_quic_platform_test zlink_quic_client_dns_test
    test_zlink_quic_interop_client RUNTIME DESTINATION "tests/${ANDROID_ABI}")
  install(FILES "${test_ca}" DESTINATION "tests/${ANDROID_ABI}")
endif()
