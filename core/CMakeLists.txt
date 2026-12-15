# CMake build script for Zlink (zlink distribution)

# Set minimum CMake version before project()
cmake_minimum_required(VERSION 3.10)

# Enable VERSION in project() command
if(POLICY CMP0048)
  cmake_policy(SET CMP0048 NEW)
endif()

project(zlink VERSION 1.31.0 LANGUAGES C CXX)

# Internal repo targets still include the public header from core/include.
# Define a build-only macro so in-tree code can access private build-only
# declarations without changing the installed ABI.
add_compile_definitions(ZLINK_INTERNAL_BUILD=1)

set(ZLINK_CORE_SOURCE_DIR "${CMAKE_CURRENT_SOURCE_DIR}")
get_filename_component(ZLINK_REPO_ROOT "${ZLINK_CORE_SOURCE_DIR}" DIRECTORY)
if(NOT EXISTS "${ZLINK_REPO_ROOT}/LICENSE")
  set(ZLINK_REPO_ROOT "${ZLINK_CORE_SOURCE_DIR}")
endif()
file(STRINGS "${ZLINK_REPO_ROOT}/VERSION" ZLINK_ABI_SOVERSION_LINE REGEX "^LIBZLINK_ABI_SOVERSION=")
if(NOT ZLINK_ABI_SOVERSION_LINE MATCHES "^LIBZLINK_ABI_SOVERSION=(0|[1-9][0-9]*)$")
  message(FATAL_ERROR "VERSION must contain exactly one canonical LIBZLINK_ABI_SOVERSION")
endif()
string(REGEX REPLACE "^LIBZLINK_ABI_SOVERSION=" "" ZLINK_ABI_SOVERSION "${ZLINK_ABI_SOVERSION_LINE}")

include(CheckIncludeFiles)
include(CheckCCompilerFlag)
include(CheckCXXCompilerFlag)
include(CheckLibraryExists)
include(CheckCSourceCompiles)
include(CheckCSourceRuns)
include(CheckCXXSourceCompiles)
include(CMakeDependentOption)
include(CheckCXXSymbolExists)
include(CheckStructHasMember)
include(CheckTypeSize)
include(FindThreads)
include(GNUInstallDirs)
include(CheckTypeSize)
include(CMakePackageConfigHelpers)

macro(zlink_check_cxx_flag_prepend flag)
  string(MAKE_C_IDENTIFIER "${flag}" flag_identifier)
  set(flag_result "HAVE_FLAG_${flag_identifier}")
  check_cxx_compiler_flag("${flag}" ${flag_result})

  if(${flag_result})
    set(CMAKE_CXX_FLAGS "${CMAKE_CXX_FLAGS} ${flag}")
  endif()
endmacro()

# Use the same platform feature-test definition for product sources and CMake probes.
set(ZLINK_PLATFORM_FEATURE_DEFINITION "")
if(CMAKE_SYSTEM_NAME MATCHES "Linux"
   OR CMAKE_SYSTEM_NAME MATCHES "GNU/kFreeBSD"
   OR CMAKE_SYSTEM_NAME MATCHES "GNU/Hurd"
   OR CYGWIN)
  set(ZLINK_PLATFORM_FEATURE_DEFINITION -D_GNU_SOURCE)
elseif(CMAKE_SYSTEM_NAME MATCHES "FreeBSD")
  set(ZLINK_PLATFORM_FEATURE_DEFINITION -D__BSD_VISIBLE)
elseif(CMAKE_SYSTEM_NAME MATCHES "NetBSD")
  set(ZLINK_PLATFORM_FEATURE_DEFINITION -D_NETBSD_SOURCE)
elseif(CMAKE_SYSTEM_NAME MATCHES "OpenBSD")
  set(ZLINK_PLATFORM_FEATURE_DEFINITION -D_OPENBSD_SOURCE)
elseif(CMAKE_SYSTEM_NAME MATCHES "SunOS")
  set(ZLINK_PLATFORM_FEATURE_DEFINITION -D_PTHREADS)
elseif(CMAKE_SYSTEM_NAME MATCHES "HP-UX")
  set(ZLINK_PLATFORM_FEATURE_DEFINITION -D_POSIX_C_SOURCE=200112L)
  zlink_check_cxx_flag_prepend(-Ae)
elseif(CMAKE_SYSTEM_NAME MATCHES "Darwin")
  set(ZLINK_PLATFORM_FEATURE_DEFINITION -D_DARWIN_C_SOURCE)
endif()
if(ZLINK_PLATFORM_FEATURE_DEFINITION)
  add_definitions(${ZLINK_PLATFORM_FEATURE_DEFINITION})
  list(APPEND CMAKE_REQUIRED_DEFINITIONS ${ZLINK_PLATFORM_FEATURE_DEFINITION})
endif()

list(INSERT CMAKE_MODULE_PATH 0 "${CMAKE_CURRENT_SOURCE_DIR}")
set(ZLINK_CMAKE_MODULES_DIR ${PROJECT_SOURCE_DIR}/builds/cmake/Modules)
list(APPEND CMAKE_MODULE_PATH ${ZLINK_CMAKE_MODULES_DIR})

include(TestZLINKVersion)
include(ZLINKSourceRunChecks)
include(ZLINKSupportMacros)

find_package(PkgConfig)

# Set lists to empty beforehand as to not accidentally take values from parent
set(sources)
set(cxx-sources)
set(html-docs)
set(target_outputs)

option(ENABLE_ASAN "Build with address sanitizer" OFF)
if(ENABLE_ASAN)
  message(STATUS "Instrumenting with Address Sanitizer")
  set(CMAKE_BUILD_TYPE "RelWithDebInfo")
  set(CMAKE_C_FLAGS "${CMAKE_C_FLAGS} -fsanitize=address -fsanitize-address-use-after-scope -fno-omit-frame-pointer")
  set(CMAKE_CXX_FLAGS
      "${CMAKE_CXX_FLAGS} -fsanitize=address -fsanitize-address-use-after-scope -fno-omit-frame-pointer")
  set(CMAKE_SHARED_LINKER_FLAGS "${CMAKE_SHARED_LINKER_FLAGS} -fsanitize=address -fsanitize-address-use-after-scope")
  set(CMAKE_EXE_LINKER_FLAGS "${CMAKE_EXE_LINKER_FLAGS} -fsanitize=address -fsanitize-address-use-after-scope")
endif()

option(ENABLE_TSAN "Build with thread sanitizer" OFF)
if(ENABLE_TSAN)
  message(STATUS "Instrumenting with Thread Sanitizer")
  set(CMAKE_BUILD_TYPE "RelWithDebInfo")
  set(TSAN_FLAGS "-fno-omit-frame-pointer -fsanitize=thread")
  set(CMAKE_C_FLAGS "${CMAKE_C_FLAGS} ${TSAN_FLAGS} -fPIE")
  set(CMAKE_CXX_FLAGS "${CMAKE_CXX_FLAGS} ${TSAN_FLAGS} -fPIE")
  set(CMAKE_SHARED_LINKER_FLAGS "${CMAKE_SHARED_LINKER_FLAGS} ${TSAN_FLAGS} -pie -Qunused-arguments")
  set(CMAKE_EXE_LINKER_FLAGS "${CMAKE_EXE_LINKER_FLAGS} ${TSAN_FLAGS} -pie -Qunused-arguments")
endif()

option(ENABLE_UBSAN "Build with undefined behavior sanitizer" OFF)
if(ENABLE_UBSAN)
  message(STATUS "Instrumenting with Undefined Behavior Sanitizer")
  set(CMAKE_BUILD_TYPE "Debug")
  set(UBSAN_FLAGS "${UBSAN_FLAGS} -fno-omit-frame-pointer")
  set(UBSAN_FLAGS "${UBSAN_FLAGS} -fsanitize=undefined")
  set(UBSAN_FLAGS "${UBSAN_FLAGS} -fsanitize=implicit-conversion")
  set(UBSAN_FLAGS "${UBSAN_FLAGS} -fsanitize=implicit-integer-truncation")
  set(UBSAN_FLAGS "${UBSAN_FLAGS} -fsanitize=integer")
  set(UBSAN_FLAGS "${UBSAN_FLAGS} -fsanitize=nullability")
  set(UBSAN_FLAGS "${UBSAN_FLAGS} -fsanitize=vptr")
  set(CMAKE_C_FLAGS "${CMAKE_C_FLAGS} ${UBSAN_FLAGS}")
  set(CMAKE_CXX_FLAGS "${CMAKE_CXX_FLAGS} ${UBSAN_FLAGS}")
  set(CMAKE_SHARED_LINKER_FLAGS "${CMAKE_SHARED_LINKER_FLAGS} ${UBSAN_FLAGS}")
  set(CMAKE_EXE_LINKER_FLAGS "${CMAKE_EXE_LINKER_FLAGS} ${UBSAN_FLAGS}")
endif()

option(ENABLE_INTRINSICS "Build using compiler intrinsics for atomic ops" OFF)
if(ENABLE_INTRINSICS)
  message(STATUS "Using compiler intrinsics for atomic ops")
  add_definitions(-DZLINK_HAVE_ATOMIC_INTRINSICS)
endif()

option(ENABLE_NATIVE_OPTIMIZATIONS "Enable -march=native for release builds" OFF)
if(ENABLE_NATIVE_OPTIMIZATIONS AND NOT MSVC)
  set(CMAKE_C_FLAGS_RELEASE "${CMAKE_C_FLAGS_RELEASE} -march=native")
  set(CMAKE_CXX_FLAGS_RELEASE "${CMAKE_CXX_FLAGS_RELEASE} -march=native")
endif()

option(ENABLE_NATIVE_TUNE "Enable -mtune=native for release builds" OFF)
if(ENABLE_NATIVE_TUNE AND NOT MSVC)
  set(CMAKE_C_FLAGS_RELEASE "${CMAKE_C_FLAGS_RELEASE} -mtune=native")
  set(CMAKE_CXX_FLAGS_RELEASE "${CMAKE_CXX_FLAGS_RELEASE} -mtune=native")
endif()

# Release build optimizations for production deployment
option(ENABLE_LTO "Enable Link-Time Optimization (LTO/IPO)" ON)

if(ENABLE_LTO AND NOT CMAKE_BUILD_TYPE MATCHES "Debug")
    message(STATUS "Enabling Link-Time Optimization (LTO/IPO)")

    # Use CMake's native LTO support (CMake 3.9+)
    include(CheckIPOSupported)
    check_ipo_supported(RESULT ipo_supported OUTPUT ipo_output)

    if(ipo_supported)
        set(CMAKE_INTERPROCEDURAL_OPTIMIZATION TRUE)
    else()
        message(WARNING "LTO not supported by this compiler: ${ipo_output}")
    endif()
endif()

set(ZLINK_OUTPUT_BASENAME
    "zlink"
    CACHE STRING "Output zlink library base name")

if(${CMAKE_SYSTEM_NAME} STREQUAL Darwin)
  # Find more information: https://cmake.org/Wiki/CMake_RPATH_handling

  # Apply CMP0042: MACOSX_RPATH is enabled by default
  cmake_policy(SET CMP0042 NEW)

  # Add an install rpath if it is not a system directory
  list(FIND CMAKE_PLATFORM_IMPLICIT_LINK_DIRECTORIES "${CMAKE_INSTALL_PREFIX}/${CMAKE_INSTALL_LIBDIR}" isSystemDir)
  if("${isSystemDir}" STREQUAL "-1")
    set(CMAKE_INSTALL_RPATH "${CMAKE_INSTALL_PREFIX}/${CMAKE_INSTALL_LIBDIR}")
  endif()

  # Add linker search paths pointing to external dependencies
  set(CMAKE_INSTALL_RPATH_USE_LINK_PATH TRUE)
endif()

if (NOT MSVC)
  if(NOT CMAKE_CXX_FLAGS MATCHES "-std=" AND NOT CXX_STANDARD AND NOT CMAKE_CXX_STANDARD)
    # Allow C++ standard override via ZLINK_CXX_STANDARD option
    set(ZLINK_CXX_STANDARD "17" CACHE STRING "C++ standard to use (11, 14, 17, 20, etc.).")

    if(ZLINK_CXX_STANDARD)
      check_cxx_compiler_flag("-std=c++${ZLINK_CXX_STANDARD}" COMPILER_SUPPORTS_CXX${ZLINK_CXX_STANDARD})
      if(COMPILER_SUPPORTS_CXX${ZLINK_CXX_STANDARD})
        set(CMAKE_CXX_FLAGS "${CMAKE_CXX_FLAGS} -std=c++${ZLINK_CXX_STANDARD}")
        message(STATUS "Using C++${ZLINK_CXX_STANDARD} standard")
      else()
        message(WARNING "Compiler does not support C++${ZLINK_CXX_STANDARD}, falling back to C++11")
        set(CMAKE_CXX_FLAGS "${CMAKE_CXX_FLAGS} -std=c++11")
      endif()
    endif()
  endif()
  if(NOT CMAKE_C_FLAGS MATCHES "-std=" AND NOT C_STANDARD AND NOT CMAKE_C_STANDARD)
    check_c_compiler_flag("-std=c11" COMPILER_SUPPORTS_C11)
    if(COMPILER_SUPPORTS_C11)
      set(CMAKE_C_FLAGS "${CMAKE_C_FLAGS} -std=c11")
    else()
      set(CMAKE_C_FLAGS "${CMAKE_C_FLAGS} -std=gnu99")
    endif()
  endif()

  # clang 6 has a warning that does not make sense on multi-platform code
  check_cxx_compiler_flag("-Wno-tautological-constant-compare" CXX_HAS_TAUT_WARNING)
  if(CXX_HAS_TAUT_WARNING)
    set(CMAKE_CXX_FLAGS "${CMAKE_CXX_FLAGS} -Wno-tautological-constant-compare")
  endif()
  check_c_compiler_flag("-Wno-tautological-constant-compare" CC_HAS_TAUT_WARNING)
  if(CC_HAS_TAUT_WARNING)
    set(CMAKE_C_FLAGS "${CMAKE_C_FLAGS} -Wno-tautological-constant-compare")
  endif()

  # initial-exec avoids the 31.9 __tls_get_addr calls per STREAM message
  # measured with the default shared-library TLS model. A late dlopen needs
  # static TLS for the library and its dependencies, so large per-thread
  # WebSocket secure PRNG storage is allocated outside the ELF TLS segment.
  check_cxx_compiler_flag("-ftls-model=initial-exec" CXX_HAS_TLS_MODEL_FLAG)
  if(CXX_HAS_TLS_MODEL_FLAG)
    set(CMAKE_CXX_FLAGS "${CMAKE_CXX_FLAGS} -ftls-model=initial-exec")
  endif()
  check_c_compiler_flag("-ftls-model=initial-exec" CC_HAS_TLS_MODEL_FLAG)
  if(CC_HAS_TLS_MODEL_FLAG)
    set(CMAKE_C_FLAGS "${CMAKE_C_FLAGS} -ftls-model=initial-exec")
  endif()
endif()

# Will be used to add flags to pkg-config useful when apps want to statically link
set(pkg_config_libs_private "")
set(pkg_config_names_private "")
set(pkg_config_defines "")

# ASIO backend is mandatory in zlink - no option needed
# WebSocket is always enabled - no option needed
option(WITH_TLS "Build with TLS support (requires OpenSSL)" ON)
option(ZLINK_WITH_QUIC_SERVER "Build the vendored QUIC server library (Linux or Windows x64 MSVC)" OFF)
if(ZLINK_WITH_QUIC_SERVER)
  set(ZLINK_WITH_UDP_DEFAULT OFF)
else()
  set(ZLINK_WITH_UDP_DEFAULT ${WITH_TLS})
endif()
option(WITH_UDP "Build STREAM UDP listener support (requires OpenSSL 3 Crypto)" ${ZLINK_WITH_UDP_DEFAULT})
if(ZLINK_WITH_QUIC_SERVER AND WITH_UDP)
  message(FATAL_ERROR "ZLINK_WITH_QUIC_SERVER=ON and WITH_UDP=ON are mutually exclusive: one udp:// listener owner per build (the legacy yojimbo build is for the V3 comparison only)")
endif()
if(ZLINK_WITH_QUIC_SERVER AND NOT WITH_TLS)
  message(FATAL_ERROR "ZLINK_WITH_QUIC_SERVER=ON needs WITH_TLS=ON: a udp:// bind reads its certificate and key from the TLS options, so every bind would fail with EINVAL")
endif()
if(ZLINK_WITH_QUIC_SERVER)
  if(NOT CMAKE_SYSTEM_NAME STREQUAL "Linux"
     AND NOT (CMAKE_SYSTEM_NAME STREQUAL "Windows"
              AND CMAKE_C_COMPILER_ID STREQUAL "MSVC"
              AND CMAKE_C_COMPILER_ARCHITECTURE_ID STREQUAL "x64"))
    message(FATAL_ERROR "ZLINK_WITH_QUIC_SERVER requires Linux or Windows x64 with MSVC")
  endif()
  include(builds/cmake/msquic.cmake)
  zlink_add_msquic()
endif()
if(WITH_UDP)
  find_package(OpenSSL 3 REQUIRED COMPONENTS Crypto)
  include(udp/cmake/yojimbo.cmake)
  set(UDP_YOJIMBO_DIR "${CMAKE_CURRENT_SOURCE_DIR}/udp/external/yojimbo")
  zlink_add_yojimbo(zlink-udp-objects OBJECT "${UDP_YOJIMBO_DIR}")
  target_sources(zlink-udp-objects PRIVATE udp/crypto/openssl/crypto.c)
  target_include_directories(zlink-udp-objects BEFORE PRIVATE
    "${CMAKE_CURRENT_SOURCE_DIR}/udp/crypto/openssl"
    "${CMAKE_CURRENT_SOURCE_DIR}/udp/external")
  target_link_libraries(zlink-udp-objects PRIVATE OpenSSL::Crypto)
  set_target_properties(zlink-udp-objects PROPERTIES POSITION_INDEPENDENT_CODE ON
    C_VISIBILITY_PRESET hidden CXX_VISIBILITY_PRESET hidden)
  # These objects are archived into both libzlink and libzlink-static. Under
  # the global IPO default they become slim LTO objects (.gnu.lto_* only), which
  # the static archive must not carry (issue #397) and whose symbols the archive
  # rewrite cannot localize: libzlink.a exported 655 yojimbo symbols.
  set_target_properties(zlink-udp-objects PROPERTIES INTERPROCEDURAL_OPTIMIZATION OFF)
  get_target_property(UDP_YOJIMBO_INCLUDE_DIRS zlink-udp-objects INTERFACE_INCLUDE_DIRECTORIES)
  set(ZLINK_HAVE_UDP 1)
endif()

# ASIO backend is mandatory in zlink
set(ZLINK_BOOST_INCLUDE_DIR "" CACHE PATH "Boost include directory (override bundled Boost)")
if(ZLINK_BOOST_INCLUDE_DIR)
  set(BUNDLED_BOOST_INCLUDE_DIR "${ZLINK_BOOST_INCLUDE_DIR}")
else()
  set(BUNDLED_BOOST_INCLUDE_DIR "${PROJECT_SOURCE_DIR}/external/boost")
endif()
if(EXISTS "${BUNDLED_BOOST_INCLUDE_DIR}/boost/asio.hpp")
  message(STATUS "ASIO headers found: ${BUNDLED_BOOST_INCLUDE_DIR}")
  set(ZLINK_HAVE_ASIO 1)
  # Force ASIO as the I/O poller backend
  set(POLLER "asio" CACHE STRING "I/O thread polling system (forced to asio)" FORCE)
  message(STATUS "Using ASIO as mandatory I/O backend")
else()
  message(FATAL_ERROR "ASIO headers not found at ${BUNDLED_BOOST_INCLUDE_DIR} - ASIO is mandatory")
endif()

# TLS support using OpenSSL (enabled by default)
if(WITH_TLS)
  find_package(OpenSSL REQUIRED)
  if(OpenSSL_FOUND)
    message(STATUS "OpenSSL found: ${OPENSSL_VERSION}")
    # The generated platform header still consumes the historical ASIO SSL flag.
    set(ZLINK_HAVE_ASIO_SSL 1)
  else()
    message(FATAL_ERROR "OpenSSL not found. Install libssl-dev (required for WITH_TLS)")
  endif()
endif()

# WebSocket support using Boost.Beast (always enabled in zlink)
set(BUNDLED_BEAST_HEADER "${BUNDLED_BOOST_INCLUDE_DIR}/boost/beast.hpp")
if(EXISTS "${BUNDLED_BEAST_HEADER}")
  message(STATUS "Beast headers found - WebSocket support enabled")
  # The generated platform header still consumes the historical ASIO WS flags.
  set(ZLINK_HAVE_ASIO_WS 1)
  # WSS (WebSocket Secure) requires TLS
  if(ZLINK_HAVE_ASIO_SSL)
    set(ZLINK_HAVE_ASIO_WSS 1)
    message(STATUS "WSS (Secure WebSocket) enabled with TLS")
  endif()
else()
  message(FATAL_ERROR "Beast headers not found at ${BUNDLED_BEAST_HEADER} - WebSocket is mandatory")
endif()

if(APPLE)
  option(ZLINK_BUILD_FRAMEWORK "Build as OS X framework" OFF)
endif()

# Set feature flags for transport layer
if(ZLINK_HAVE_ASIO_SSL)
  set(ZLINK_HAVE_TLS 1)
  message(STATUS "TLS transport enabled")
endif()

# WebSocket is always enabled in zlink
if(ZLINK_HAVE_ASIO_WS)
  set(ZLINK_HAVE_WS 1)
  message(STATUS "WebSocket transport enabled")
  if(ZLINK_HAVE_ASIO_WSS)
    set(ZLINK_HAVE_WSS 1)
    message(STATUS "Secure WebSocket transport enabled")
  endif()
endif()

if(NOT MSVC)
  option(WITH_LIBBSD "Use libbsd instead of builtin strlcpy" ON)
  if(WITH_LIBBSD)
    pkg_check_modules(LIBBSD "libbsd")
    if(LIBBSD_FOUND)
      message(STATUS "Using libbsd")
      set(pkg_config_names_private "${pkg_config_names_private} libbsd")
      set(ZLINK_HAVE_LIBBSD 1)
    endif()
  endif()
  check_cxx_symbol_exists(strlcpy string.h ZLINK_HAVE_STRLCPY)
endif()

# allocator options (std::malloc only)

# zlink: CURVE security permanently disabled (libsodium removed)

set(SOURCE_DIR "${CMAKE_CURRENT_SOURCE_DIR}")


option(WITH_MILITANT "Enable militant assertions" OFF)
if(WITH_MILITANT)
  add_definitions(-DZLINK_ACT_MILITANT)
endif()

set(API_POLLER
    "poll"
    CACHE STRING "Choose polling system for zlink_poll(er)_*. valid values are
  poll or select [default=poll]")
if(API_POLLER STREQUAL "")
  set(API_POLLER "poll" CACHE STRING "Choose polling system for zlink_poll(er)_*" FORCE)
endif()

# POLLER is always 'asio' - no other options are supported

if(WIN32)
  if(CMAKE_SYSTEM_NAME STREQUAL "WindowsStore" AND CMAKE_SYSTEM_VERSION MATCHES "^10.0")
    set(ZLINK_HAVE_WINDOWS_UWP ON)
    set(ZLINK_HAVE_IPC OFF)
    # to remove compile warninging "D9002 ignoring unknown option"
    string(REPLACE "/Zi" "" CMAKE_CXX_FLAGS_DEBUG ${CMAKE_CXX_FLAGS_DEBUG})
    set(CMAKE_CXX_FLAGS_DEBUG
        ${CMAKE_CXX_FLAGS_DEBUG}
        CACHE STRING "" FORCE)
    string(REPLACE "/Zi" "" CMAKE_CXX_FLAGS_RELWITHDEBINFO ${CMAKE_CXX_FLAGS_RELWITHDEBINFO})
    set(CMAKE_CXX_FLAGS_RELWITHDEBINFO
        ${CMAKE_CXX_FLAGS_RELWITHDEBINFO}
        CACHE STRING "" FORCE)
    string(REPLACE "/Zi" "" CMAKE_CXX_FLAGS_DEBUG ${CMAKE_CXX_FLAGS_DEBUG})
  endif()
  # from https://stackoverflow.com/a/40217291/2019765
  macro(get_WIN32_WINNT version)
    if(CMAKE_SYSTEM_VERSION)
      set(ver ${CMAKE_SYSTEM_VERSION})
      string(REGEX MATCH "^([0-9]+).([0-9])" ver ${ver})
      string(REGEX MATCH "^([0-9]+)" verMajor ${ver})
      # Check for Windows 10, b/c we'll need to convert to hex 'A'.
      if("${verMajor}" MATCHES "10")
        set(verMajor "A")
        string(REGEX REPLACE "^([0-9]+)" ${verMajor} ver ${ver})
      endif("${verMajor}" MATCHES "10")
      # Remove all remaining '.' characters.
      string(REPLACE "." "" ver ${ver})
      # Prepend each digit with a zero.
      string(REGEX REPLACE "([0-9A-Z])" "0\\1" ver ${ver})
      set(${version} "0x${ver}")
    endif(CMAKE_SYSTEM_VERSION)
  endmacro(get_WIN32_WINNT)

  get_win32_winnt(ZLINK_WIN32_WINNT_DEFAULT)
  message(STATUS "Detected _WIN32_WINNT from CMAKE_SYSTEM_VERSION: ${ZLINK_WIN32_WINNT_DEFAULT}")

  # Older Visual Studio toolsets cannot target every Windows SDK version exposed
  # by CMAKE_SYSTEM_VERSION, so cap _WIN32_WINNT to the highest supported target.
  if(MSVC_VERSION STREQUAL "1500" AND CMAKE_SYSTEM_VERSION VERSION_GREATER "6.0")
    set(ZLINK_WIN32_WINNT_LIMIT "0x0600")
  elseif(MSVC_VERSION STREQUAL "1600" AND CMAKE_SYSTEM_VERSION VERSION_GREATER "6.1")
    set(ZLINK_WIN32_WINNT_LIMIT "0x0601")
  elseif(MSVC_VERSION STREQUAL "1700" AND CMAKE_SYSTEM_VERSION VERSION_GREATER "6.1")
    set(ZLINK_WIN32_WINNT_LIMIT "0x0601")
  elseif(MSVC_VERSION STREQUAL "1800" AND CMAKE_SYSTEM_VERSION VERSION_GREATER "6.2")
    set(ZLINK_WIN32_WINNT_LIMIT "0x0602")
  endif()
  if(ZLINK_WIN32_WINNT_LIMIT)
    message(
      STATUS
        "Mismatch of Visual Studio Version (${MSVC_VERSION}) and CMAKE_SYSTEM_VERSION (${CMAKE_SYSTEM_VERSION}), limiting _WIN32_WINNT to ${ZLINK_WIN32_WINNT_LIMIT}, you may override this by setting ZLINK_WIN32_WINNT"
    )
    set(ZLINK_WIN32_WINNT_DEFAULT "${ZLINK_WIN32_WINNT_LIMIT}")
  endif()

  set(ZLINK_WIN32_WINNT
      "${ZLINK_WIN32_WINNT_DEFAULT}"
      CACHE STRING "Value to set _WIN32_WINNT to for building [default=autodetect from build environment]")

  add_definitions(-D_WIN32_WINNT=${ZLINK_WIN32_WINNT})
endif(WIN32)

# POLLER is always 'asio' (set earlier in ASIO configuration)
if(NOT POLLER STREQUAL "asio")
  message(FATAL_ERROR "POLLER must be 'asio' - other pollers are not supported")
endif()

message(STATUS "Using polling method in I/O threads: ${POLLER}")
set(ZLINK_IOTHREAD_POLLER_USE_ASIO 1)

message(STATUS "Using polling method in zlink_poll(er)_* API: ${API_POLLER}")
string(TOUPPER ${API_POLLER} UPPER_API_POLLER)
set(ZLINK_POLL_BASED_ON_${UPPER_API_POLLER} 1)

check_cxx_symbol_exists(pselect sys/select.h HAVE_PSELECT)
if (NOT WIN32 AND HAVE_PSELECT)
  set(ZLINK_HAVE_PPOLL 1)
endif()

# special alignment settings
execute_process(
  COMMAND getconf LEVEL1_DCACHE_LINESIZE
  OUTPUT_VARIABLE CACHELINE_SIZE
  ERROR_QUIET OUTPUT_STRIP_TRAILING_WHITESPACE)
if(CACHELINE_SIZE STREQUAL ""
   OR CACHELINE_SIZE EQUAL 0
   OR CACHELINE_SIZE EQUAL -1
   OR CACHELINE_SIZE EQUAL "undefined")
  set(ZLINK_CACHELINE_SIZE 64)
else()
  set(ZLINK_CACHELINE_SIZE ${CACHELINE_SIZE})
endif()
message(STATUS "Using ${ZLINK_CACHELINE_SIZE} bytes alignment for lock-free data structures")
check_cxx_symbol_exists(posix_memalign stdlib.h HAVE_POSIX_MEMALIGN)

if(NOT CYGWIN)
  # Probe the header instead of deriving this from WIN32 so MinGW/Cygwin style
  # environments keep using the code path their headers actually support.
  check_include_files(windows.h ZLINK_HAVE_WINDOWS)
endif()

if(NOT WIN32)
  set(ZLINK_HAVE_IPC 1)
  set(ZLINK_HAVE_STRUCT_SOCKADDR_UN 1)
else()
  # zlink: IPC is not supported on Windows.
  set(ZLINK_HAVE_IPC OFF)
endif()

# ##################### BEGIN condition_variable_t selection
if(NOT ZLINK_CV_IMPL)
  # prefer C++11 STL std::condition_variable implementation, if available
  check_include_files(condition_variable ZLINK_HAVE_STL_CONDITION_VARIABLE LANGUAGE CXX)

  if(ZLINK_HAVE_STL_CONDITION_VARIABLE)
    set(ZLINK_CV_IMPL_DEFAULT "stl11")
  else()
    if(WIN32 AND NOT CMAKE_SYSTEM_VERSION VERSION_LESS "6.0")
      # Win32API CONDITION_VARIABLE is supported from Windows Vista only
      set(ZLINK_CV_IMPL_DEFAULT "win32api")
    elseif(CMAKE_USE_PTHREADS_INIT)
      set(ZLINK_CV_IMPL_DEFAULT "pthreads")
    else()
      set(ZLINK_CV_IMPL_DEFAULT "none")
    endif()
  endif()

  set(ZLINK_CV_IMPL
      "${ZLINK_CV_IMPL_DEFAULT}"
      CACHE STRING "Choose condition_variable_t implementation. Valid values are
       stl11, win32api, pthreads, none [default=autodetect]")
endif()

message(STATUS "Using condition_variable_t implementation: ${ZLINK_CV_IMPL}")
if(ZLINK_CV_IMPL STREQUAL "stl11")
  set(ZLINK_USE_CV_IMPL_STL11 1)
elseif(ZLINK_CV_IMPL STREQUAL "win32api")
  set(ZLINK_USE_CV_IMPL_WIN32API 1)
elseif(ZLINK_CV_IMPL STREQUAL "pthreads")
  set(ZLINK_USE_CV_IMPL_PTHREADS 1)
elseif(ZLINK_CV_IMPL STREQUAL "none")
  set(ZLINK_USE_CV_IMPL_NONE 1)
else()
  message(ERROR "Unknown value for ZLINK_CV_IMPL: ${ZLINK_CV_IMPL}")
endif()
# ##################### END condition_variable_t selection

if(NOT MSVC)
  check_include_files(ifaddrs.h ZLINK_HAVE_IFADDRS)
  check_include_files(sys/uio.h ZLINK_HAVE_UIO)
  check_include_files(sys/eventfd.h ZLINK_HAVE_EVENTFD)
  if(ZLINK_HAVE_EVENTFD AND NOT CMAKE_CROSSCOMPILING)
    zlink_check_efd_cloexec()
  endif()
endif()

if(ZLINK_HAVE_WINDOWS)
  # Prefer the canonical ws2_32 library and keep ws2 as the legacy fallback.
  set(CMAKE_REQUIRED_LIBRARIES "ws2_32.lib")
  check_cxx_symbol_exists(WSAStartup "winsock2.h" HAVE_WS2_32)

  set(CMAKE_REQUIRED_LIBRARIES "rpcrt4.lib")
  check_cxx_symbol_exists(UuidCreateSequential "rpc.h" HAVE_RPCRT4)

  set(CMAKE_REQUIRED_LIBRARIES "iphlpapi.lib")
  check_cxx_symbol_exists(GetAdaptersAddresses "winsock2.h;iphlpapi.h" HAVE_IPHLAPI)
  check_cxx_symbol_exists(if_nametoindex "iphlpapi.h" HAVE_IF_NAMETOINDEX)

  set(CMAKE_REQUIRED_LIBRARIES "")
  check_library_exists(ws2 fopen "" HAVE_WS2)
else()
  check_cxx_symbol_exists(if_nametoindex net/if.h HAVE_IF_NAMETOINDEX)
  check_cxx_symbol_exists(SO_PEERCRED sys/socket.h ZLINK_HAVE_SO_PEERCRED)
  check_cxx_symbol_exists(LOCAL_PEERCRED sys/socket.h ZLINK_HAVE_LOCAL_PEERCRED)
  check_cxx_symbol_exists(SO_BUSY_POLL sys/socket.h ZLINK_HAVE_BUSY_POLL)
endif()

if(NOT MINGW)
  find_library(RT_LIBRARY rt)
  if(RT_LIBRARY)
    set(pkg_config_libs_private "${pkg_config_libs_private} -lrt")
  endif()
endif()

find_package(Threads)

if(WIN32 AND NOT CYGWIN)
  if(NOT HAVE_WS2_32 AND NOT HAVE_WS2)
    message(FATAL_ERROR "Cannot link to ws2_32 or ws2")
  endif()

  if(NOT HAVE_RPCRT4)
    message(FATAL_ERROR "Cannot link to rpcrt4")
  endif()

  if(NOT HAVE_IPHLAPI)
    message(FATAL_ERROR "Cannot link to iphlapi")
  endif()
endif()

if(NOT MSVC)
  set(CMAKE_REQUIRED_LIBRARIES rt)
  check_cxx_symbol_exists(clock_gettime time.h HAVE_CLOCK_GETTIME)
  set(CMAKE_REQUIRED_LIBRARIES)

  check_cxx_symbol_exists(fork unistd.h HAVE_FORK)
  check_cxx_symbol_exists(gethrtime sys/time.h HAVE_GETHRTIME)
  # mkdtemp is declared in <stdlib.h> by glibc but in <unistd.h> on Darwin and
  # the BSDs, so probe both headers. Without this the macOS build silently
  # falls back to the mkstemp path, which leaves a regular file where the IPC
  # listener expects a socket and makes every "ipc://*" bind fail EADDRINUSE.
  check_cxx_symbol_exists(mkdtemp "stdlib.h;unistd.h" HAVE_MKDTEMP)
  check_cxx_symbol_exists(accept4 sys/socket.h HAVE_ACCEPT4)
  check_cxx_symbol_exists(strnlen string.h HAVE_STRNLEN)
else()
  set(HAVE_STRNLEN 1)
endif()

add_definitions(-D_REENTRANT -D_THREAD_SAFE)
add_definitions(-DZLINK_CUSTOM_PLATFORM_HPP)

option(ENABLE_EVENTFD "Enable/disable eventfd" ZLINK_HAVE_EVENTFD)

option(ENABLE_ANALYSIS "Build with static analysis(make take very long)" OFF)

if(MSVC)
  if(ENABLE_ANALYSIS)
    zlink_check_cxx_flag_prepend("/W4")

    zlink_check_cxx_flag_prepend("/analyze")

    # C++11/14/17-specific, but maybe possible via conditional defines
    zlink_check_cxx_flag_prepend("/wd26440") # Function '...' can be declared 'noexcept'
    zlink_check_cxx_flag_prepend("/wd26432") # If you define or delete any default operation in the type '...', define or
                                           # delete them all
    zlink_check_cxx_flag_prepend("/wd26439") # This kind of function may not throw. Declare it 'noexcept'
    zlink_check_cxx_flag_prepend("/wd26447") # The function is declared 'noexcept' but calls function '...' which may

                                           # throw exceptions
    zlink_check_cxx_flag_prepend("/wd26433") # Function '...' should be marked with 'override'
    zlink_check_cxx_flag_prepend("/wd26409") # Avoid calling new and delete explicitly, use std::make_unique<T> instead
    # Requires GSL
    zlink_check_cxx_flag_prepend("/wd26429") # Symbol '...' is never tested for nullness, it can be marked as not_null
    zlink_check_cxx_flag_prepend("/wd26446") # Prefer to use gsl::at()
    zlink_check_cxx_flag_prepend("/wd26481") # Don't use pointer arithmetic. Use span instead
    zlink_check_cxx_flag_prepend("/wd26472") # Don't use a static_cast for arithmetic conversions. Use brace
                                           # initialization, gsl::narrow_cast or gsl::narow
    zlink_check_cxx_flag_prepend("/wd26448") # Consider using gsl::finally if final action is intended
    zlink_check_cxx_flag_prepend("/wd26400") # Do not assign the result of an allocation or a function call with an
                                           # owner<T> return value to a raw pointer, use owner<T> instead
    zlink_check_cxx_flag_prepend("/wd26485") # Expression '...': No array to pointer decay(bounds.3)
  else()
    zlink_check_cxx_flag_prepend("/W3")
  endif()

  if(MSVC_IDE)
    set(MSVC_TOOLSET "-${CMAKE_VS_PLATFORM_TOOLSET}")
  else()
    set(MSVC_TOOLSET "")
  endif()
else()
  zlink_check_cxx_flag_prepend("-Wall")
endif()

if(CMAKE_COMPILER_IS_GNUCXX OR CMAKE_CXX_COMPILER_ID MATCHES "Clang")
  zlink_check_cxx_flag_prepend("-Wextra")
endif()

option(LIBZLINK_PEDANTIC "" ON)
option(LIBZLINK_WERROR "" OFF)

if(NOT MSVC)
  zlink_check_cxx_flag_prepend("-Wno-long-long")
  zlink_check_cxx_flag_prepend("-Wno-uninitialized")

  if(LIBZLINK_PEDANTIC)
    zlink_check_cxx_flag_prepend("-pedantic")

    if(${CMAKE_CXX_COMPILER_ID} MATCHES "Intel")
      zlink_check_cxx_flag_prepend("-strict-ansi")
    endif()

    if(${CMAKE_CXX_COMPILER_ID} MATCHES "SunPro")
      zlink_check_cxx_flag_prepend("-compat=5")
    endif()
  endif()
endif()

if(LIBZLINK_WERROR)
  if(MSVC)
    zlink_check_cxx_flag_prepend("/WX")
  else()
    zlink_check_cxx_flag_prepend("-Werror")
    if(NOT "${CMAKE_CXX_COMPILER_ID}" STREQUAL "GNU")
      zlink_check_cxx_flag_prepend("-errwarn=%all")
    endif()
  endif()
endif()

if(CMAKE_SYSTEM_PROCESSOR MATCHES "^sparc")
  zlink_check_cxx_flag_prepend("-mcpu=v9")
endif()

if(${CMAKE_CXX_COMPILER_ID} MATCHES "SunPro")
  zlink_check_cxx_flag_prepend("-features=zla")
endif()

if(CMAKE_SYSTEM_NAME MATCHES "SunOS"
   OR CMAKE_SYSTEM_NAME MATCHES "NetBSD"
   OR CMAKE_SYSTEM_NAME MATCHES "QNX")
  message(STATUS "Checking whether atomic operations can be used")
  check_c_source_compiles(
    "\
  #include <atomic.h> \
  \
  int main() \
  { \
    uint32_t value; \
    atomic_cas_32(&value, 0, 0); \
    return 0; \
  } \
  "
    HAVE_ATOMIC_H)

  if(NOT HAVE_ATOMIC_H)
    set(ZLINK_FORCE_MUTEXES 1)
  endif()
endif()

if(NOT ANDROID)
  zlink_check_noexcept()
endif()

# -----------------------------------------------------------------------------
if (NOT MSVC)
  # Compilation checks
  zlink_check_pthread_setname()
  zlink_check_pthread_setaffinity()
  # Execution checks
  if(NOT CMAKE_CROSSCOMPILING)
    zlink_check_sock_cloexec()
    zlink_check_so_bindtodevice()
    zlink_check_so_keepalive()
    zlink_check_tcp_keepcnt()
    zlink_check_tcp_keepidle()
    zlink_check_tcp_keepintvl()
    zlink_check_tcp_keepalive()
    zlink_check_getrandom()
  endif()
endif()

find_package(AsciiDoc QUIET)

if(DEFINED WITH_DOCS AND NOT DEFINED WITH_DOC)
  set(WITH_DOC
      "${WITH_DOCS}"
      CACHE BOOL "Build reference guide documentation (requires AsciiDoc)"
      FORCE)
endif()
cmake_dependent_option(WITH_DOC "Build reference guide documentation (requires AsciiDoc)" ON
                       "ASCIIDOC_FOUND;NOT WIN32" OFF)
set(WITH_DOCS
    "${WITH_DOC}"
    CACHE BOOL "Deprecated alias for WITH_DOC"
    FORCE)

# -----------------------------------------------------------------------------
# force off-tree build

if(${CMAKE_CURRENT_SOURCE_DIR} STREQUAL ${CMAKE_CURRENT_BINARY_DIR})
  message(
    FATAL_ERROR
      "CMake generation is not allowed within the source directory! \
    Remove the CMakeCache.txt file and try again from another folder, e.g.: \
    \
      rm CMakeCache.txt \
      mkdir cmake-make \
      cd cmake-make \
      cmake ..")
endif()

# -----------------------------------------------------------------------------
# default to Release build

if(NOT CMAKE_BUILD_TYPE AND NOT CMAKE_CONFIGURATION_TYPES)
  # CMAKE_BUILD_TYPE is not used for multi-configuration generators like Visual Studio/XCode which instead use
  # CMAKE_CONFIGURATION_TYPES
  set(CMAKE_BUILD_TYPE
      Release
      CACHE STRING "Choose the type of build, options are: None Debug Release RelWithDebInfo MinSizeRel." FORCE)
endif()

# -----------------------------------------------------------------------------
# output directories

zlink_set_with_default(CMAKE_RUNTIME_OUTPUT_DIRECTORY "${CMAKE_BINARY_DIR}/bin")
if(UNIX)
  set(zlink_library_directory "lib")
else()
  set(zlink_library_directory "bin")
endif()
zlink_set_with_default(CMAKE_LIBRARY_OUTPUT_DIRECTORY "${CMAKE_BINARY_DIR}/${zlink_library_directory}")
zlink_set_with_default(CMAKE_ARCHIVE_OUTPUT_DIRECTORY "${CMAKE_BINARY_DIR}/lib")

# -----------------------------------------------------------------------------
# platform specifics

if(WIN32)
  # Socket limit is 16K(can be raised arbitrarily)
  add_definitions(-DFD_SETSIZE=16384)
  add_definitions(-D_CRT_SECURE_NO_WARNINGS)
  add_definitions(-D_WINSOCK_DEPRECATED_NO_WARNINGS)
endif()

if(MSVC)
  # Allow C++ standard override via ZLINK_CXX_STANDARD option
  set(ZLINK_CXX_STANDARD "17" CACHE STRING "C++ standard to use (11, 14, 17, 20, etc.).")

  if(ZLINK_CXX_STANDARD)
    if(ZLINK_CXX_STANDARD STREQUAL "11")
      # MSVC 2015+ defaults to C++14, explicit C++11 not needed
      message(STATUS "Using C++11 standard (MSVC default)")
    elseif(ZLINK_CXX_STANDARD STREQUAL "14")
      set(CMAKE_CXX_FLAGS "${CMAKE_CXX_FLAGS} /std:c++14")
      message(STATUS "Using C++14 standard")
    elseif(ZLINK_CXX_STANDARD STREQUAL "17")
      set(CMAKE_CXX_FLAGS "${CMAKE_CXX_FLAGS} /std:c++17")
      message(STATUS "Using C++17 standard")
    elseif(ZLINK_CXX_STANDARD STREQUAL "20")
      set(CMAKE_CXX_FLAGS "${CMAKE_CXX_FLAGS} /std:c++20")
      message(STATUS "Using C++20 standard")
    elseif(ZLINK_CXX_STANDARD STREQUAL "latest")
      set(CMAKE_CXX_FLAGS "${CMAKE_CXX_FLAGS} /std:c++latest")
      message(STATUS "Using C++ latest standard")
    else()
      message(WARNING "Unsupported C++ standard ${ZLINK_CXX_STANDARD} for MSVC")
    endif()
  endif()

  # Parallel make.
  set(CMAKE_CXX_FLAGS "${CMAKE_CXX_FLAGS} /MP")
  set(CMAKE_C_FLAGS "${CMAKE_C_FLAGS} /MP")

  # Compile the static lib with debug information included note: we assume here that the default flags contain some /Z
  # flag
  string(REGEX REPLACE "/Z.[^:]" "/Z7 " CMAKE_CXX_FLAGS_DEBUG "${CMAKE_CXX_FLAGS_DEBUG}")
  string(REGEX REPLACE "/Z.[^:]" "/Z7 " CMAKE_CXX_FLAGS_RELWITHDEBINFO "${CMAKE_CXX_FLAGS_RELWITHDEBINFO}")

endif()

# -----------------------------------------------------------------------------
# source files

set(api-core-sources
    src/api/core/context_api.cpp
    src/api/core/zlink.cpp
    src/api/core/zlink_flow_state_api.cpp
    src/api/core/zlink_option.cpp
    src/api/core/zlink_option_mapping.cpp
    src/api/core/zlink_option_specialized_api.cpp
    src/api/core/zlink_option_subscription_api.cpp
    src/api/core/zlink_utils.cpp)

set(api-message-sources
    src/api/message/message_api.cpp)

set(api-monitoring-sources
    src/api/monitoring/monitor_api.cpp
    src/api/monitoring/monitor_query_api.cpp
    src/api/monitoring/monitor_socket_api.cpp
    src/api/monitoring/poller_api.cpp
    src/api/monitoring/poller_event_conversion.cpp
    src/api/monitoring/poller_poll_once.cpp
    src/api/monitoring/poller_registration.cpp
    src/api/monitoring/timer_api.cpp
    src/api/monitoring/timer_scheduler_backend.cpp)

set(api-socket-sources
    src/api/socket/part_helper_api.cpp
    src/api/socket/part_helper_state.cpp
    src/api/socket/socket_completion_queue_internal.cpp
    src/api/socket/request_timeout_scheduler_internal.cpp
    src/api/socket/socket_message_api.cpp
    src/api/socket/socket_message_recv_api.cpp
    src/api/socket/socket_message_handler_api.cpp
    src/api/socket/socket_message_send_api.cpp
    src/api/socket/socket_request_reply_dispatch.cpp
    src/api/socket/socket_request_reply_runtime_io.cpp
    src/api/socket/socket_request_reply_internal.cpp
    src/api/socket/socket_request_reply_router_control.cpp
    src/api/socket/socket_request_reply_router_api.cpp
    src/runtime/core/control_runtime.cpp
    src/api/socket/socket_request_reply_api.cpp
    src/api/socket/socket_request_reply_pending_api.cpp
    src/api/socket/socket_request_reply_submit_api.cpp
    src/api/socket/socket_api.cpp)

set(api-sources
    ${api-core-sources}
    ${api-message-sources}
    ${api-monitoring-sources}
    ${api-socket-sources})

set(core-sources
    src/runtime/core/msg.cpp
    src/runtime/core/multipart_send_txn.cpp
    src/runtime/core/recv_internal.cpp
    src/runtime/core/send_internal.cpp
    src/runtime/core/ctx.cpp
    src/runtime/core/ctx_auto_hwm_recalc.cpp
    src/runtime/core/ctx_auto_hwm_state.cpp
    src/runtime/core/ctx_physical_queue_registry.cpp
    src/runtime/core/ctx_bootstrap.cpp
    src/runtime/core/ctx_inproc_registry.cpp
    src/runtime/core/ctx_io_thread_registry.cpp
    src/runtime/core/ctx_options.cpp
    src/runtime/core/ctx_runtime_resources.cpp
    src/runtime/core/ctx_socket_registry.cpp
    src/runtime/core/ctx_termination.cpp
    src/runtime/core/ctx_thread.cpp
    src/runtime/core/auto_hwm_policy.cpp
    src/runtime/core/pipe.cpp
    src/runtime/core/pipe_receive.cpp
    src/runtime/core/pipe_write.cpp
    src/runtime/core/pipe_transport.cpp
    src/runtime/core/mailbox.cpp
    src/runtime/core/object.cpp
    src/runtime/core/own.cpp
    src/runtime/core/io_object.cpp
    src/runtime/core/io_thread.cpp
    src/runtime/core/reaper.cpp
    src/runtime/core/signaler.cpp
    src/runtime/core/thread.cpp
    src/runtime/core/options.cpp
    src/runtime/core/options_dispatch.cpp
    src/runtime/core/options_core_socket.cpp
    src/runtime/core/options_transport_network.cpp
    src/runtime/core/options_protocol_metadata.cpp
    src/runtime/core/options_owner.cpp
    src/runtime/core/poller_base.cpp
    src/runtime/core/socket_poller.cpp
    src/runtime/core/session_base.cpp
    src/runtime/core/session_base_pipe_io.cpp
    src/runtime/core/address.cpp
    src/runtime/core/endpoint.cpp)

set(protocol-sources
    src/runtime/protocol/zmp_decoder.cpp
    src/runtime/protocol/zmp_encoder.cpp
    src/runtime/protocol/raw_decoder.cpp
    src/runtime/protocol/raw_encoder.cpp
    src/runtime/protocol/metadata.cpp
    src/runtime/protocol/decoder_allocators.cpp)

set(socket-common-sources
    src/runtime/sockets/common/socket_base.cpp
    src/runtime/sockets/common/socket_base_api.cpp
    src/runtime/sockets/common/socket_base_request_reply_bridge.cpp
    src/runtime/sockets/common/socket_base_control.cpp
    src/runtime/sockets/common/socket_base_dispatch.cpp
    src/runtime/sockets/common/socket_base_flow_state.cpp
    src/runtime/sockets/common/socket_dispatch_bridge.cpp
    src/runtime/sockets/common/socket_send_complete.cpp
    src/runtime/sockets/common/socket_send_submit.cpp
    src/runtime/sockets/common/socket_command_runtime.cpp
    src/runtime/sockets/common/socket_base_endpoint.cpp
    src/runtime/sockets/common/socket_base_endpoint_factory.cpp
    src/runtime/sockets/common/socket_endpoint_runtime.cpp
    src/runtime/sockets/common/socket_base_lifecycle.cpp
    src/runtime/sockets/common/socket_lifecycle_runtime.cpp
    src/runtime/sockets/common/socket_base_msg.cpp
    src/runtime/sockets/common/socket_base_monitor.cpp
    src/runtime/sockets/common/socket_public_handle.cpp
    src/runtime/sockets/common/socket_base_routing.cpp
    src/runtime/sockets/common/socket_monitor_runtime.cpp
    src/runtime/sockets/common/socket_submit_retry_fault_injection.cpp)

set(socket-dealer-sources
    src/runtime/sockets/dealer/dealer.cpp)

set(socket-router-sources
    src/runtime/sockets/router/router_admission.cpp
    src/runtime/sockets/router/router.cpp
    src/runtime/sockets/router/router_recv_path.cpp
    src/runtime/sockets/router/router_send_path.cpp)

set(socket-stream-sources
    src/runtime/sockets/stream/stream.cpp)

set(socket-pubsub-sources
    src/runtime/sockets/pubsub/pub.cpp
    src/runtime/sockets/pubsub/sub.cpp
    src/runtime/sockets/pubsub/xpub.cpp
    src/runtime/sockets/pubsub/xsub.cpp
    )

set(socket-pair-sources
    src/runtime/sockets/pair/pair.cpp)

set(socket-internal-sources
    src/runtime/sockets/internal/lb.cpp
    src/runtime/sockets/internal/fq.cpp
    src/runtime/sockets/internal/dist.cpp)

set(socket-proxy-sources
    src/runtime/sockets/proxy/proxy.cpp)

set(socket-sources
    ${socket-common-sources}
    ${socket-dealer-sources}
    ${socket-router-sources}
    ${socket-stream-sources}
    ${socket-pubsub-sources}
    ${socket-pair-sources}
    ${socket-internal-sources}
    ${socket-proxy-sources})

set(engine-sources
    src/runtime/engine/asio/asio_engine.cpp
    src/runtime/engine/asio/asio_poller.cpp
    src/runtime/engine/asio/asio_zmp_engine.cpp
    src/runtime/engine/asio/asio_raw_engine.cpp)

set(transport-tcp-sources
    src/runtime/transports/tcp/tcp.cpp
    src/runtime/transports/tcp/tcp_address.cpp
    src/runtime/transports/tcp/asio_tcp_listener.cpp
    src/runtime/transports/tcp/asio_tcp_connecter.cpp
    src/runtime/transports/tcp/tcp_transport.cpp)

set(transport-ipc-sources
    src/runtime/transports/ipc/ipc_address.cpp
    src/runtime/transports/ipc/ipc_transport.cpp
    src/runtime/transports/ipc/asio_ipc_listener.cpp
    src/runtime/transports/ipc/asio_ipc_connecter.cpp)

set(transport-ws-sources
    src/runtime/transports/ws/ws_address.cpp
    src/runtime/transports/ws/ws_transport.cpp
    src/runtime/transports/ws/asio_ws_listener.cpp
    src/runtime/transports/ws/asio_ws_connecter.cpp)

set(transport-tls-sources
    src/runtime/transports/tls/wss_address.cpp
    src/runtime/transports/tls/wss_transport.cpp
    src/runtime/transports/tls/ssl_context_helper.cpp
    src/runtime/transports/tls/ssl_transport.cpp
    src/runtime/transports/tls/asio_tls_listener.cpp
    src/runtime/transports/tls/asio_tls_connecter.cpp)

set(transport-sources
    ${transport-tcp-sources}
    ${transport-ipc-sources}
    ${transport-ws-sources}
    ${transport-tls-sources})

set(utils-sources
    src/runtime/utils/allocator.cpp
    src/runtime/utils/clock.cpp
    src/runtime/utils/err.cpp
    src/runtime/utils/err_backtrace.cpp
    src/runtime/utils/ip.cpp
    src/runtime/utils/ip_fdpair.cpp
    src/runtime/utils/ip_resolver.cpp
    src/runtime/utils/mtrie.cpp
    src/runtime/utils/polling_util.cpp
    src/runtime/utils/precompiled.cpp
    src/runtime/utils/fork_generation.cpp
    src/runtime/utils/random.cpp
    src/runtime/utils/trie.cpp)

set(sources
    ${api-sources}
    ${core-sources}
    ${protocol-sources}
    ${socket-sources}
    ${engine-sources}
    ${transport-sources}
    ${utils-sources})

# Keep include roots explicit. Category includes use api/, core/, and sockets/
# prefixes; precompiled headers are included through utils/precompiled.hpp.
include_directories(
    src
    src/runtime
    src/runtime/core
    src/runtime/protocol
    src/runtime/engine
    src/runtime/engine/asio
    src/runtime/transports/tcp
    src/runtime/transports/ipc
    src/runtime/transports/ws
    src/runtime/transports/tls
)

if(MINGW)
  # Generate the right type when using -m32 or -m64
  macro(set_rc_arch rc_target)
    set(CMAKE_RC_COMPILER_INIT windres)
    enable_language(RC)
    set(CMAKE_RC_COMPILE_OBJECT
        "<CMAKE_RC_COMPILER> <FLAGS> -O coff --target=${rc_target} <DEFINES> -i <SOURCE> -o <OBJECT>")
  endmacro()

  if(NOT CMAKE_SYSTEM_PROCESSOR)
    set(CMAKE_SYSTEM_PROCESSOR ${CMAKE_HOST_SYSTEM_PROCESSOR})
  endif()

  # Also happens on x86_64 systems...what a worthless variable
  if(CMAKE_SYSTEM_PROCESSOR MATCHES "i386"
     OR CMAKE_SYSTEM_PROCESSOR MATCHES "i486"
     OR CMAKE_SYSTEM_PROCESSOR MATCHES "i586"
     OR CMAKE_SYSTEM_PROCESSOR MATCHES "i686"
     OR CMAKE_SYSTEM_PROCESSOR MATCHES "x86"
     OR CMAKE_SYSTEM_PROCESSOR MATCHES "x86_64"
     OR CMAKE_SYSTEM_PROCESSOR MATCHES "amd64")

    if(CMAKE_SIZEOF_VOID_P EQUAL 8)
      set_rc_arch("pe-x86-64")
    else()
      set_rc_arch("pe-i386")
    endif()
  endif()
endif()

set(public_headers include/zlink.h include/zlink_enum.h include/zlink_errno.h)
set(public_contract_subheaders
    include/zlink/common.h)
set(public_contract_group_headers
    include/zlink/core/api.h
    include/zlink/eventing/api.h
    include/zlink/message/api.h
    include/zlink/socket/api.h)

set(readme-docs
    ${ZLINK_REPO_ROOT}/LICENSE)

# -----------------------------------------------------------------------------
# optional modules

# source generators

configure_file(${CMAKE_CURRENT_SOURCE_DIR}/src/version.rc.in ${CMAKE_CURRENT_BINARY_DIR}/version.rc)

# Delete any src/platform.hpp left by configure
file(REMOVE ${CMAKE_CURRENT_SOURCE_DIR}/src/platform.hpp)

if(WITH_UDP)
  list(APPEND sources src/runtime/transports/udp/asio_udp_listener.cpp)
  include_directories(${UDP_YOJIMBO_INCLUDE_DIRS} "${CMAKE_CURRENT_SOURCE_DIR}/udp"
    "${CMAKE_CURRENT_SOURCE_DIR}/connect-token/include"
    "${CMAKE_CURRENT_SOURCE_DIR}/connect-token/src")
endif()
if(ZLINK_WITH_QUIC_SERVER)
  list(APPEND sources src/runtime/transports/udp/quic_listener.cpp)
  include_directories(SYSTEM "${CMAKE_CURRENT_SOURCE_DIR}/third_party/msquic/src/inc")
endif()

configure_file(${PROJECT_SOURCE_DIR}/builds/cmake/platform.hpp.in ${CMAKE_CURRENT_BINARY_DIR}/platform.hpp)
list(APPEND sources ${CMAKE_CURRENT_BINARY_DIR}/platform.hpp)

set(prefix ${CMAKE_INSTALL_PREFIX})
set(exec_prefix ${prefix})
set(libdir ${prefix}/${CMAKE_INSTALL_LIBDIR})

set(includedir ${prefix}/${CMAKE_INSTALL_INCLUDEDIR})
set(VERSION ${ZLINK_VERSION_MAJOR}.${ZLINK_VERSION_MINOR}.${ZLINK_VERSION_PATCH})
configure_file(${CMAKE_CURRENT_SOURCE_DIR}/src/libzlink.pc.in ${CMAKE_CURRENT_BINARY_DIR}/libzlink.pc @ONLY)
set(zlink-pkgconfig ${CMAKE_CURRENT_BINARY_DIR}/libzlink.pc)

if(NOT ZLINK_BUILD_FRAMEWORK)
  install(FILES ${CMAKE_CURRENT_BINARY_DIR}/libzlink.pc DESTINATION ${CMAKE_INSTALL_LIBDIR}/pkgconfig)
endif()

if(MSVC)
  if(CMAKE_CL_64)
    set(nsis-template ${PROJECT_SOURCE_DIR}/builds/cmake/NSIS.template64.in)
  else()
    set(nsis-template ${PROJECT_SOURCE_DIR}/builds/cmake/NSIS.template32.in)
  endif()

  add_custom_command(
    OUTPUT ${CMAKE_CURRENT_BINARY_DIR}/NSIS.template.in
    COMMAND ${CMAKE_COMMAND} ARGS -E copy ${nsis-template} ${CMAKE_CURRENT_BINARY_DIR}/NSIS.template.in
    DEPENDS ${nsis-template})
endif()

set(html-docs)
if(WITH_DOC)
  file(MAKE_DIRECTORY ${CMAKE_CURRENT_BINARY_DIR}/doc)
  file(
    GLOB docs
    RELATIVE ${CMAKE_CURRENT_BINARY_DIR}/
    "${CMAKE_CURRENT_SOURCE_DIR}/doc/*.txt")
  foreach(txt ${docs})
    string(REGEX REPLACE ".*/(.*)\\.txt" "\\1.html" html ${txt})
    set(src ${txt})
    set(dst doc/${html})
    add_custom_command(
      OUTPUT ${dst}
      COMMAND ${ASCIIDOC_EXECUTABLE} -d manpage -b xhtml11 -f ${CMAKE_CURRENT_SOURCE_DIR}/doc/asciidoc.conf
              -azlink_version=${ZLINK_VERSION} -o ${dst} ${src}
      DEPENDS ${CMAKE_CURRENT_BINARY_DIR}/${src}
      WORKING_DIRECTORY ${CMAKE_CURRENT_BINARY_DIR}
      COMMENT "Generating ${html}")
    list(APPEND html-docs ${CMAKE_CURRENT_BINARY_DIR}/${dst})
  endforeach()
endif()

if(ZLINK_BUILD_FRAMEWORK)
  add_custom_command(
    TARGET libzlink
    POST_BUILD
    COMMAND ${CMAKE_COMMAND} ARGS -E make_directory
            "${CMAKE_LIBRARY_OUTPUT_PATH}/Zlink.framework/Versions/${ZLINK_VERSION}/MacOS"
    COMMENT "Perf tools")
endif()

option(ENABLE_PRECOMPILED "Enable precompiled headers, if possible" OFF)



if(MSVC AND ENABLE_PRECOMPILED)

  # default for all sources is to use precompiled headers

  foreach(source ${sources})

    # C and C++ can not use the same precompiled header

    if(${source} MATCHES ".cpp$" AND NOT ${source} STREQUAL "${CMAKE_CURRENT_SOURCE_DIR}/src/runtime/utils/precompiled.cpp")

      set_source_files_properties(${source} PROPERTIES COMPILE_FLAGS "/Yuprecompiled.hpp" OBJECT_DEPENDS

                                                                                          precompiled.hpp)

    endif()

  endforeach()

  # create precompiled header

  set_source_files_properties(${CMAKE_CURRENT_SOURCE_DIR}/src/runtime/utils/precompiled.cpp

                              PROPERTIES COMPILE_FLAGS "/Ycprecompiled.hpp" OBJECT_OUTPUTS precompiled.hpp)

endif()

# -----------------------------------------------------------------------------
# output
option(BUILD_SHARED "Whether or not to build the shared object" ON)
option(BUILD_STATIC "Whether or not to build the static archive" ON)

if(MSVC)
  # Suppress linker warnings caused by #ifdef omission of file content.
  set(CMAKE_STATIC_LINKER_FLAGS "${CMAKE_STATIC_LINKER_FLAGS} /ignore:4221")
  set(PDB_OUTPUT_DIRECTORY "${CMAKE_CURRENT_BINARY_DIR}/bin")
  set(PDB_NAME "${ZLINK_OUTPUT_BASENAME}")
  function(enable_vs_guideline_checker target)
    set_target_properties(
      ${target} PROPERTIES VS_GLOBAL_EnableCppCoreCheck true VS_GLOBAL_CodeAnalysisRuleSet CppCoreCheckRules.ruleset
                           VS_GLOBAL_RunCodeAnalysis true)
  endfunction()
  if(BUILD_SHARED)
    # Whole Program Optimization flags. http://msdn.microsoft.com/en-us/magazine/cc301698.aspx
    #
    # "Finally, there's the subject of libraries. It's possible to create .LIB 
    # files with code in its IL form. The linker will happily work with these 
    # .LIB files. Be aware that these libraries will be tied to a specific 
    # version of the compiler and linker. If you distribute these libraries, 
    # you'll need to update them if Microsoft changes the format of IL in a
    # future release."
    #
    # Note: Manual /GL and /LTCG flags replaced with CMake's native
    # INTERPROCEDURAL_OPTIMIZATION (see line ~100 for ENABLE_LTO option).

    add_library(libzlink SHARED ${sources} ${public_headers} ${html-docs} ${readme-docs}
                              ${CMAKE_CURRENT_BINARY_DIR}/NSIS.template.in ${CMAKE_CURRENT_BINARY_DIR}/version.rc)
    if(ENABLE_ANALYSIS)
      enable_vs_guideline_checker(libzlink)
    endif()
    set_target_properties(
      libzlink
      PROPERTIES PUBLIC_HEADER "${public_headers}"
                 RUNTIME_OUTPUT_DIRECTORY "${CMAKE_RUNTIME_OUTPUT_DIRECTORY}"
                 COMPILE_DEFINITIONS "DLL_EXPORT"
                 OUTPUT_NAME "${ZLINK_OUTPUT_BASENAME}")
    if(ZLINK_HAVE_WINDOWS_UWP)
      set_target_properties(libzlink PROPERTIES LINK_FLAGS_DEBUG "/OPT:NOICF /OPT:NOREF")
    endif()
  endif()

  if(BUILD_STATIC)
    add_library(libzlink-static STATIC ${sources} ${CMAKE_CURRENT_BINARY_DIR}/version.rc)
    set_target_properties(
      libzlink-static
      PROPERTIES PUBLIC_HEADER "${public_headers}"
                 RELEASE_POSTFIX "${MSVC_TOOLSET}-mt-s-${ZLINK_VERSION_MAJOR}_${ZLINK_VERSION_MINOR}_${ZLINK_VERSION_PATCH}"
                 RELWITHDEBINFO_POSTFIX
                 "${MSVC_TOOLSET}-mt-s-${ZLINK_VERSION_MAJOR}_${ZLINK_VERSION_MINOR}_${ZLINK_VERSION_PATCH}"
                 MINSIZEREL_POSTFIX
                 "${MSVC_TOOLSET}-mt-s-${ZLINK_VERSION_MAJOR}_${ZLINK_VERSION_MINOR}_${ZLINK_VERSION_PATCH}"
                 DEBUG_POSTFIX "${MSVC_TOOLSET}-mt-sgd-${ZLINK_VERSION_MAJOR}_${ZLINK_VERSION_MINOR}_${ZLINK_VERSION_PATCH}"
                 COMPILE_FLAGS "/DZLINK_STATIC"
                 OUTPUT_NAME "lib${ZLINK_OUTPUT_BASENAME}")
  endif()
else()
  # avoid building everything twice for shared + static only on *nix, as Windows needs different preprocessor defines in
  # static builds
  if(NOT MINGW)
    add_library(objects OBJECT ${sources})
    if(ZLINK_HAVE_ASIO_SSL)
      target_link_libraries(objects PUBLIC OpenSSL::SSL OpenSSL::Crypto)
    endif()
    set_property(TARGET objects PROPERTY POSITION_INDEPENDENT_CODE ON)

    # libzlink-static below archives this target's already-compiled output
    # ($<TARGET_OBJECTS:objects>) rather than recompiling ${sources} itself,
    # so setting INTERPROCEDURAL_OPTIMIZATION on libzlink-static cannot
    # change what those objects contain -- only what happens at its own
    # (nonexistent, for a plain `ar` archive) link step. With LTO on,
    # `objects` inherits CMake's IPO default, which passes
    # -flto -fno-fat-lto-objects: a real ELF symbol table (nm/file/ar all
    # read it as an ordinary object) but the actual code living only in
    # .gnu.lto_* GIMPLE/bitcode sections, readable only by the exact
    # toolchain major version that produced it. That breaks the
    # distributed static archive (issue #397; CI run 34948757858
    # reproduced it: a libzlink.a built under GCC 11.3 failed to link
    # under GCC 13.1).
    #
    # -ffat-lto-objects (embedding real object code alongside the
    # bytecode, so `objects` could keep serving both targets from one
    # compile) was tried and does not work: GCC's LTO linker plugin reads
    # .gnu.lto_* sections whenever they are present, real code alongside
    # them or not, and still fails across toolchain versions (CI run
    # 34967905036 reproduced the exact same fatal error against a fat
    # archive that had passed a real-code-presence check). A distributed
    # static archive must have no .gnu.lto_* sections at all, so
    # libzlink-static always compiles ${sources} itself -- the same shape
    # MinGW and the Xcode generator already use below, and already
    # confirmed working (including on the AppleClang that made this
    # necessary in the first place, run 34967905036's build jobs) --
    # instead of archiving `objects`. That reintroduces the double build
    # the comment above this block was written to avoid, but a static
    # archive that only links on the exact toolchain that built it is
    # worse than one that took longer to build, and that comment predates
    # libzlink-static being a distributed artifact. There is no
    # compiler-conditional path here on purpose: GCC, clang and MSVC all
    # take the same route, so there is nothing left to detect.
    set(ZLINK_STATIC_COMPILE_OWN_SOURCES FALSE)
    if(BUILD_STATIC AND CMAKE_INTERPROCEDURAL_OPTIMIZATION)
      set(ZLINK_STATIC_COMPILE_OWN_SOURCES TRUE)
    endif()
  endif()

  if(BUILD_SHARED)
    if(MINGW)
      add_library(libzlink SHARED ${sources} ${public_headers} ${html-docs} ${readme-docs} ${zlink-pkgconfig}
                                ${CMAKE_CURRENT_BINARY_DIR}/version.rc)
    else()
        if (CMAKE_GENERATOR STREQUAL "Xcode")
           add_library(libzlink SHARED ${sources} ${public_headers} ${html-docs} ${readme-docs}
                                     ${zlink-pkgconfig} ${CMAKE_CURRENT_BINARY_DIR}/version.rc)
        else()
           add_library(libzlink SHARED $<TARGET_OBJECTS:objects> ${public_headers} ${html-docs} ${readme-docs}
                                     ${zlink-pkgconfig} ${CMAKE_CURRENT_BINARY_DIR}/version.rc)
        endif()

    endif()
    # NOTE: the SOVERSION and VERSION MUST be the same as the one generated by libtool! It is NOT the same as the
    # version of the package.
    # The ABI soversion is sourced from the repository VERSION file.
    set_target_properties(
      libzlink PROPERTIES COMPILE_DEFINITIONS "DLL_EXPORT" PUBLIC_HEADER "${public_headers}" VERSION "${ZLINK_VERSION}"
                        SOVERSION "${ZLINK_ABI_SOVERSION}" OUTPUT_NAME "${ZLINK_OUTPUT_BASENAME}" PREFIX "lib")
    # Only the public zlink_* C API may be visible from the shared library.
    # Internal C++ and bundled third-party symbols (for example boost::asio)
    # otherwise interpose a consumer's own copies at load time, which crashes
    # when the two sides were compiled with different configurations.
    if(CMAKE_SYSTEM_NAME STREQUAL "Linux")
      target_link_options(libzlink PRIVATE
        "LINKER:--version-script=${CMAKE_CURRENT_SOURCE_DIR}/src/libzlink.vers")
      set_property(TARGET libzlink APPEND PROPERTY
        LINK_DEPENDS "${CMAKE_CURRENT_SOURCE_DIR}/src/libzlink.vers")
    endif()
    if(ZLINK_BUILD_FRAMEWORK)
      set_target_properties(
        libzlink
        PROPERTIES FRAMEWORK TRUE MACOSX_FRAMEWORK_IDENTIFIER "org.zlink.libzlink" MACOSX_FRAMEWORK_SHORT_VERSION_STRING
                                                                                  ${ZLINK_VERSION}
                   MACOSX_FRAMEWORK_BUNDLE_VERSION ${ZLINK_VERSION})
      set_source_files_properties(${html-docs} PROPERTIES MACOSX_PACKAGE_LOCATION doc)
      set_source_files_properties(${readme-docs} PROPERTIES MACOSX_PACKAGE_LOCATION etc)
      set_source_files_properties(${zlink-pkgconfig} PROPERTIES MACOSX_PACKAGE_LOCATION lib/pkgconfig)
    endif()
  endif()

  if(BUILD_STATIC)
    if(MINGW)
      add_library(libzlink-static STATIC ${sources} ${public_headers} ${html-docs} ${readme-docs} ${zlink-pkgconfig}
                                       ${CMAKE_CURRENT_BINARY_DIR}/version.rc)
    else()
      # ZLINK_STATIC_COMPILE_OWN_SOURCES: see the comment where `objects`
      # is created, above -- this is the no-fat-LTO fallback, compiling
      # ${sources} itself exactly like the Xcode generator already does,
      # rather than archiving a second OBJECT library that would miss
      # every target_include_directories/target_compile_definitions call
      # a few hundred lines down.
      if(CMAKE_GENERATOR STREQUAL "Xcode" OR ZLINK_STATIC_COMPILE_OWN_SOURCES)
        add_library(libzlink-static STATIC ${sources} ${public_headers} ${html-docs} ${readme-docs}
                                         ${zlink-pkgconfig} ${CMAKE_CURRENT_BINARY_DIR}/version.rc)
      else()
        add_library(libzlink-static STATIC $<TARGET_OBJECTS:objects> ${public_headers}
                                         ${html-docs} ${readme-docs} ${zlink-pkgconfig}
                                         ${CMAKE_CURRENT_BINARY_DIR}/version.rc)
      endif()
    endif()
    if(CMAKE_SYSTEM_NAME MATCHES "QNX")
      target_link_libraries(libzlink-static m)
    endif()
    set_target_properties(
      libzlink-static PROPERTIES PUBLIC_HEADER "${public_headers}" OUTPUT_NAME "${ZLINK_OUTPUT_BASENAME}" PREFIX "lib")
  endif()
endif()

if(BUILD_STATIC)
  target_compile_definitions(libzlink-static PUBLIC ZLINK_STATIC)
  # LTO/IPO (enabled globally above via CMAKE_INTERPROCEDURAL_OPTIMIZATION)
  # would put GCC/clang LTO bytecode, or MSVC /GL IL, into libzlink.a
  # instead of real object code. That archive only links on the exact
  # toolchain major version that built it — the distributed static archive
  # must link on whatever toolchain a downstream consumer has (issue #397).
  # Same fix as test-core above: turn IPO off for this one target rather
  # than globally, so the shared library (fully linked at build time, so
  # no bytecode ever leaves it) keeps LTO.
  set_target_properties(libzlink-static PROPERTIES INTERPROCEDURAL_OPTIMIZATION OFF)
endif()

if(APPLE AND (BUILD_SHARED OR BUILD_STATIC))
  # Mach-O has no ELF version script. Compile all unannotated symbols as
  # hidden instead; the formal C API already carries ZLINK_EXPORT and
  # therefore remains default-visible. Every producer of Core object code
  # needs it, not just the shared library: the OBJECT library one of the two
  # library targets may archive, and libzlink-static itself, which compiles
  # its own sources whenever LTO is on. Hidden visibility is also what the
  # archive's post-build step below relies on -- ld64 converts private extern
  # symbols to static ones during a relocatable link, which is how the
  # archive's vendored Boost stops being visible to a consumer (issue #418).
  set(zlink_hidden_visibility_targets "")
  foreach(target IN ITEMS objects libzlink libzlink-static)
    if(TARGET ${target})
      list(APPEND zlink_hidden_visibility_targets ${target})
    endif()
  endforeach()
  set_target_properties(
    ${zlink_hidden_visibility_targets}
    PROPERTIES C_VISIBILITY_PRESET hidden
               CXX_VISIBILITY_PRESET hidden
               VISIBILITY_INLINES_HIDDEN YES)
endif()

# The shared library exports the 99 zlink_* entry points and nothing else, so
# the Boost Core vendors can never reach a consumer's link. libzlink.a had no
# equivalent filter: it carried ~2,400 Boost definitions as ordinary external
# symbols, and a consumer that compiles its own Boost from different headers
# collapses the two onto one definition. boost::asio::io_context is 16 bytes in
# Boost 1.85 and 24 in 1.92, so whichever definition survives is then used with
# the other side's layout and the first zlink_bind() segfaults inside
# service_registry::do_use_service (issue #418). Give the archive the same
# public surface the shared library has, read from the same version script.
#
# MSVC is left out deliberately: a static .lib has the same exposure (3,616
# defined Boost symbols in the published 1.2.0 libzlink-v143-mt-s-1_2_0.lib)
# but the MSVC toolchain has no way to localize a symbol -- link.exe has no
# relocatable link, lib.exe has no visibility control, and there is no
# objcopy. The vcpkg port keeps building Core from source for Windows static
# triplets.
if(BUILD_STATIC
   AND NOT MSVC
   AND NOT MINGW
   AND (CMAKE_SYSTEM_NAME STREQUAL "Linux" OR APPLE))
  # GCC gives function-local and template statics STB_GNU_UNIQUE binding, and
  # objcopy refuses to localize that binding -- it will only weaken it, which
  # then localizes on a second pass. Whether that two-step actually lands turned
  # out to depend on the binutils version: it works on 2.42 and leaves 276 Boost
  # guard variables behind on 2.38 (ubuntu-22.04, which builds the release
  # archives). Emitting ordinary weak symbols instead removes the class the
  # workaround exists for, so the rewrite no longer depends on which binutils
  # runs it. Nothing is lost: STB_GNU_UNIQUE exists to unify those statics
  # across shared objects, and the archive hides them from the consumer either
  # way.
  foreach(target IN ITEMS objects libzlink-static zlink-udp-objects)
    if(TARGET ${target})
      target_compile_options(${target} PRIVATE
        $<$<AND:$<COMPILE_LANGUAGE:CXX>,$<CXX_COMPILER_ID:GNU>>:-fno-gnu-unique>)
    endif()
  endforeach()

  find_program(ZLINK_BASH_EXECUTABLE NAMES bash)
  set(zlink_static_hide_tools ZLINK_BASH_EXECUTABLE CMAKE_AR CMAKE_RANLIB
                              CMAKE_LINKER CMAKE_NM)
  if(NOT APPLE)
    list(APPEND zlink_static_hide_tools CMAKE_OBJCOPY)
  endif()
  foreach(tool IN LISTS zlink_static_hide_tools)
    if(NOT ${tool})
      message(
        FATAL_ERROR
          "${tool} is not available, so the public surface of libzlink.a cannot be "
          "restricted to the zlink_* C ABI. A static archive that also exports "
          "Core's vendored Boost crashes consumers that link their own Boost "
          "(issue #418), so this is not something to ship without.")
    endif()
  endforeach()
  add_custom_command(
    TARGET libzlink-static
    POST_BUILD
    COMMAND
      ${CMAKE_COMMAND} -E env "AR=${CMAKE_AR}" "RANLIB=${CMAKE_RANLIB}"
      "LD=${CMAKE_LINKER}" "NM=${CMAKE_NM}" "OBJCOPY=${CMAKE_OBJCOPY}"
      "${ZLINK_BASH_EXECUTABLE}"
      "${CMAKE_CURRENT_SOURCE_DIR}/tools/hide_static_archive_internals.sh"
      "$<TARGET_FILE:libzlink-static>"
      "${CMAKE_CURRENT_SOURCE_DIR}/src/libzlink.vers"
    COMMENT "Restricting libzlink.a to the public zlink_* C ABI"
    VERBATIM)
endif()

list(APPEND target_outputs "")

if(BUILD_SHARED)
  list(APPEND target_outputs "libzlink")
endif()

if(BUILD_STATIC)
  list(APPEND target_outputs "libzlink-static")
endif()

set(build_targets ${target_outputs})
if(TARGET objects)
  list(APPEND build_targets "objects")
endif()

# Ensure ASIO configuration macros are consistent across all targets.
if(ZLINK_HAVE_ASIO)
  # In standalone mode Asio detects std::aligned_alloc from standard-library
  # feature macros that may depend on header inclusion order. If translation
  # units disagree, Asio's shared small-block recycling cache can allocate via
  # aligned_alloc in one unit and release via operator delete in another.
  # Probe once with the selected C++ standard and force one backend everywhere.
  unset(ZLINK_HAVE_STD_ALIGNED_ALLOC CACHE)
  unset(ZLINK_HAVE_STD_ALIGNED_ALLOC)
  check_cxx_source_compiles(
    "#include <cstddef>
     #include <cstdlib>
     int main() {
       const std::size_t alignment = alignof(std::max_align_t);
       void *p = std::aligned_alloc(alignment, alignment);
       std::free(p);
       return 0;
     }"
    ZLINK_HAVE_STD_ALIGNED_ALLOC)
  if(ZLINK_HAVE_STD_ALIGNED_ALLOC)
    set(ZLINK_ASIO_ALIGNED_ALLOC_DEFINITION BOOST_ASIO_HAS_STD_ALIGNED_ALLOC=1)
    message(STATUS "ASIO aligned allocation backend: std::aligned_alloc")
  else()
    set(ZLINK_ASIO_ALIGNED_ALLOC_DEFINITION BOOST_ASIO_DISABLE_STD_ALIGNED_ALLOC=1)
    message(STATUS "ASIO aligned allocation backend: platform fallback")
  endif()

  add_compile_definitions(
    BOOST_ASIO_STANDALONE=1
    BOOST_ASIO_NO_DEPRECATED=1
    ${ZLINK_ASIO_ALIGNED_ALLOC_DEFINITION})
endif()

foreach(target ${build_targets})
  target_include_directories(
    ${target} PUBLIC $<BUILD_INTERFACE:${CMAKE_CURRENT_SOURCE_DIR}/include>
                     $<BUILD_INTERFACE:${CMAKE_CURRENT_BINARY_DIR}> $<INSTALL_INTERFACE:include>)
  target_include_directories(${target} PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/src)

  # ASIO is mandatory - always include headers and definitions
  if(ZLINK_HAVE_ASIO)
    target_include_directories(${target} PRIVATE ${BUNDLED_BOOST_INCLUDE_DIR})
    # Use standalone Asio mode (no dependency on other Boost libraries)
    target_compile_definitions(${target} PRIVATE
      BOOST_ASIO_STANDALONE=1
      BOOST_ASIO_NO_DEPRECATED=1
      ${ZLINK_ASIO_ALIGNED_ALLOC_DEFINITION})
  endif()
endforeach()

if(BUILD_SHARED)
  target_link_libraries(libzlink ${CMAKE_THREAD_LIBS_INIT})

  if(QNX)
    target_link_libraries(libzlink -lsocket)
  endif()

  if(ZLINK_HAVE_ASIO_SSL)
    target_link_libraries(libzlink OpenSSL::SSL OpenSSL::Crypto)
    if(WIN32)
      target_link_libraries(libzlink crypt32)
    endif()
  endif()

  if(LIBBSD_FOUND)
    target_link_libraries(libzlink ${LIBBSD_LIBRARIES})
  endif()

  if(HAVE_WS2_32)
    target_link_libraries(libzlink ws2_32)
  elseif(HAVE_WS2)
    target_link_libraries(libzlink ws2)
  endif()

  if(HAVE_RPCRT4)
    target_link_libraries(libzlink rpcrt4)
  endif()

  if(HAVE_IPHLAPI)
    target_link_libraries(libzlink iphlpapi)
  endif()

  if(RT_LIBRARY)
    target_link_libraries(libzlink -lrt)
  endif()
endif()

if(BUILD_STATIC)
  target_link_libraries(libzlink-static ${CMAKE_THREAD_LIBS_INIT})
  if(ZLINK_HAVE_ASIO_SSL)
    target_link_libraries(libzlink-static OpenSSL::SSL OpenSSL::Crypto)

    if(WIN32)
      target_link_libraries(libzlink-static crypt32)
    endif()
  endif()

  if(LIBBSD_FOUND)
    target_link_libraries(libzlink-static ${LIBBSD_LIBRARIES})
  endif()

  if(HAVE_WS2_32)
    target_link_libraries(libzlink-static ws2_32)
  elseif(HAVE_WS2)
    target_link_libraries(libzlink-static ws2)
  endif()

  if(HAVE_RPCRT4)
    target_link_libraries(libzlink-static rpcrt4)
  endif()

  if(HAVE_IPHLAPI)
    target_link_libraries(libzlink-static iphlpapi)
  endif()

  if(RT_LIBRARY)
    target_link_libraries(libzlink-static -lrt)
  endif()

  if(CMAKE_SYSTEM_NAME MATCHES "QNX")
    add_definitions(-DUNITY_EXCLUDE_MATH_H)
  endif()
endif()

if(ZLINK_WITH_QUIC_SERVER)
  zlink_link_msquic(${target_outputs})
endif()

if(WITH_UDP)
  foreach(target libzlink libzlink-static)
    if(TARGET ${target})
      target_sources(${target} PRIVATE $<TARGET_OBJECTS:zlink-udp-objects>)
      target_link_libraries(${target} OpenSSL::Crypto)
    endif()
  endforeach()
endif()

# -----------------------------------------------------------------------------
# tests

# BUILD_TESTS is the legacy generic option, while ZLINK_BUILD_TESTS is the
# namespaced option used by package consumers. Keep both cache entries in sync
# without making either spelling ineffective on a later configure.
set(_zlink_build_tests_input_defined FALSE)
if(DEFINED ZLINK_BUILD_TESTS)
  set(_zlink_build_tests_input_defined TRUE)
endif()
set(_build_tests_input_defined FALSE)
if(DEFINED BUILD_TESTS)
  set(_build_tests_input_defined TRUE)
endif()

if(${CMAKE_VERSION} VERSION_LESS 3.12.3)
  option(BUILD_TESTS "Whether or not to build the tests" OFF)
else()
  option(BUILD_TESTS "Whether or not to build the tests" ON)
endif()

if(NOT DEFINED ZLINK_BUILD_TESTS)
  set(ZLINK_BUILD_TESTS ${BUILD_TESTS})
endif()

if(BUILD_TESTS)
  set(_build_tests_value ON)
else()
  set(_build_tests_value OFF)
endif()
if(ZLINK_BUILD_TESTS)
  set(_zlink_build_tests_value ON)
else()
  set(_zlink_build_tests_value OFF)
endif()

if(DEFINED _ZLINK_BUILD_TESTS_LAST_SYNCED)
  if(_ZLINK_BUILD_TESTS_LAST_SYNCED)
    set(_zlink_build_tests_last_value ON)
  else()
    set(_zlink_build_tests_last_value OFF)
  endif()

  set(_build_tests_changed FALSE)
  if(NOT _build_tests_value STREQUAL _zlink_build_tests_last_value)
    set(_build_tests_changed TRUE)
  endif()
  set(_zlink_build_tests_changed FALSE)
  if(NOT _zlink_build_tests_value STREQUAL _zlink_build_tests_last_value)
    set(_zlink_build_tests_changed TRUE)
  endif()

  if(_build_tests_changed AND _zlink_build_tests_changed)
    if(NOT _build_tests_value STREQUAL _zlink_build_tests_value)
      message(
        FATAL_ERROR
          "BUILD_TESTS and ZLINK_BUILD_TESTS changed to conflicting values. "
          "Set both options to the same value.")
    endif()
    set(_zlink_build_tests_effective ${_build_tests_value})
  elseif(_build_tests_changed)
    set(_zlink_build_tests_effective ${_build_tests_value})
  elseif(_zlink_build_tests_changed)
    set(_zlink_build_tests_effective ${_zlink_build_tests_value})
  else()
    set(_zlink_build_tests_effective ${_zlink_build_tests_last_value})
  endif()
else()
  if(_build_tests_input_defined AND _zlink_build_tests_input_defined
     AND NOT _build_tests_value STREQUAL _zlink_build_tests_value)
    message(
      FATAL_ERROR
        "BUILD_TESTS and ZLINK_BUILD_TESTS have conflicting initial values. "
        "Set both options to the same value.")
  elseif(_zlink_build_tests_input_defined)
    set(_zlink_build_tests_effective ${_zlink_build_tests_value})
  else()
    set(_zlink_build_tests_effective ${_build_tests_value})
  endif()
endif()

set(BUILD_TESTS
    ${_zlink_build_tests_effective}
    CACHE BOOL "Whether or not to build the tests" FORCE)
set(ZLINK_BUILD_TESTS
    ${_zlink_build_tests_effective}
    CACHE BOOL "Build the tests for Zlink" FORCE)
set(_ZLINK_BUILD_TESTS_LAST_SYNCED
    ${_zlink_build_tests_effective}
    CACHE INTERNAL "Last synchronized Core test-build option" FORCE)

# Cache writes do not replace normal variables supplied by a parent project.
set(BUILD_TESTS ${_zlink_build_tests_effective})
set(ZLINK_BUILD_TESTS ${_zlink_build_tests_effective})

if(ZLINK_BUILD_TESTS AND (NOT BUILD_SHARED OR NOT BUILD_STATIC))
  message(
    FATAL_ERROR
      "Core tests require BUILD_SHARED=ON and BUILD_STATIC=ON. Interface tests "
      "link the shared library, unit tests use non-IPO implementation objects, "
      "and the hotpath benchmark links the production shared library. "
      "Enable both library targets, or disable tests with BUILD_TESTS=OFF and "
      "ZLINK_BUILD_TESTS=OFF.")
endif()

if(ZLINK_BUILD_TESTS)
  # Unit tests inspect Core implementation objects. Compile those once without
  # IPO instead of performing a full Core LTO link for every unit executable.
  add_library(test-core STATIC ${sources})
  set_target_properties(test-core PROPERTIES INTERPROCEDURAL_OPTIMIZATION OFF)
  target_compile_definitions(test-core PUBLIC ZLINK_STATIC PRIVATE ZLINK_BUILD_TESTS=1)
  target_include_directories(test-core PRIVATE ${BUNDLED_BOOST_INCLUDE_DIR})
  target_include_directories(test-core PUBLIC
    "${CMAKE_CURRENT_SOURCE_DIR}/include" "${CMAKE_CURRENT_BINARY_DIR}")
  # Reuse the Core archive's platform dependency list without linking its LTO
  # objects. Sanitizer/compiler settings remain inherited from this directory.
  target_link_libraries(test-core PUBLIC
    $<TARGET_PROPERTY:libzlink-static,INTERFACE_LINK_LIBRARIES>)
  enable_testing() # Enable testing only works in root scope
  if(WITH_UDP)
    target_sources(test-core PRIVATE $<TARGET_OBJECTS:zlink-udp-objects>)
  endif()
  if(ZLINK_WITH_QUIC_SERVER AND ZLINK_MSQUIC_OBJECT)
    add_dependencies(test-core zlink-msquic-embedded)
    target_sources(test-core PRIVATE "${ZLINK_MSQUIC_OBJECT}")
  endif()
  add_subdirectory(tests)
endif()

# -----------------------------------------------------------------------------
# benchmarks
option(BUILD_BENCHMARKS
       "Deprecated core perf switch. Use bindings/<lang>/perf instead."
       OFF)

# -----------------------------------------------------------------------------
# installer

if(MSVC AND (BUILD_SHARED OR BUILD_STATIC))
  if(BUILD_STATIC)
    install(
      TARGETS libzlink-static
      EXPORT ${PROJECT_NAME}-targets
      ARCHIVE DESTINATION ${CMAKE_INSTALL_LIBDIR}
      LIBRARY DESTINATION ${CMAKE_INSTALL_LIBDIR}
      RUNTIME DESTINATION ${CMAKE_INSTALL_BINDIR}
      PUBLIC_HEADER DESTINATION ${CMAKE_INSTALL_INCLUDEDIR} COMPONENT SDK)
  endif()
  if(MSVC_IDE)
    install(
      FILES ${PDB_OUTPUT_DIRECTORY}/\${CMAKE_INSTALL_CONFIG_NAME}/${PDB_NAME}.pdb
      DESTINATION ${CMAKE_INSTALL_BINDIR}
      COMPONENT SDK
      OPTIONAL)
  else()
    install(
      FILES ${PDB_OUTPUT_DIRECTORY}/${PDB_NAME}.pdb
      DESTINATION ${CMAKE_INSTALL_BINDIR}
      COMPONENT SDK
      OPTIONAL)
  endif()
  if(BUILD_SHARED)
    install(
      TARGETS libzlink
      EXPORT ${PROJECT_NAME}-targets
      ARCHIVE DESTINATION ${CMAKE_INSTALL_LIBDIR}
      LIBRARY DESTINATION ${CMAKE_INSTALL_LIBDIR}
      RUNTIME DESTINATION ${CMAKE_INSTALL_BINDIR}
      PUBLIC_HEADER DESTINATION ${CMAKE_INSTALL_INCLUDEDIR} COMPONENT Runtime)
  endif()
elseif(BUILD_SHARED OR BUILD_STATIC)
  install(
    TARGETS ${target_outputs}
    EXPORT ${PROJECT_NAME}-targets
    RUNTIME DESTINATION ${CMAKE_INSTALL_BINDIR}
    ARCHIVE DESTINATION ${CMAKE_INSTALL_LIBDIR}
    LIBRARY DESTINATION ${CMAKE_INSTALL_LIBDIR}
    FRAMEWORK DESTINATION "Library/Frameworks"
    PUBLIC_HEADER DESTINATION ${CMAKE_INSTALL_INCLUDEDIR})
endif()

foreach(readme ${readme-docs})
  get_filename_component(readme_name "${readme}" NAME)
  configure_file(${readme} ${CMAKE_CURRENT_BINARY_DIR}/${readme_name}.txt)

  if(NOT ZLINK_BUILD_FRAMEWORK)
    install(FILES ${CMAKE_CURRENT_BINARY_DIR}/${readme_name}.txt DESTINATION share/zlink)
  endif()
endforeach()

install(
  FILES include/zlink/common.h
  DESTINATION ${CMAKE_INSTALL_INCLUDEDIR}/zlink)

foreach(group_header ${public_contract_group_headers})
  get_filename_component(group_header_dir "${group_header}" DIRECTORY)
  string(REPLACE "include/" "" group_install_dir "${group_header_dir}")
  install(
    FILES "${CMAKE_CURRENT_SOURCE_DIR}/${group_header}"
    DESTINATION "${CMAKE_INSTALL_INCLUDEDIR}/${group_install_dir}")
endforeach()

if(WITH_DOC)
  if(NOT ZLINK_BUILD_FRAMEWORK)
    install(
      FILES ${html-docs}
      DESTINATION doc/zlink
      COMPONENT RefGuide)
  endif()
endif()

if(WIN32)
  set(ZLINK_CMAKECONFIG_INSTALL_DIR
      "CMake"
      CACHE STRING "install path for ZlinkConfig.cmake")
else()
  # CMake search path wants either "share" (AKA GNUInstallDirs DATAROOTDIR) for arch-independent, or LIBDIR for arch-
  # dependent, plus "cmake" as prefix
  set(ZLINK_CMAKECONFIG_INSTALL_DIR
      "${CMAKE_INSTALL_LIBDIR}/cmake/${PROJECT_NAME}"
      CACHE STRING "install path for ZlinkConfig.cmake")
endif()

if((NOT CMAKE_VERSION VERSION_LESS 3.0) AND (BUILD_SHARED OR BUILD_STATIC))
  export(EXPORT ${PROJECT_NAME}-targets FILE "${CMAKE_CURRENT_BINARY_DIR}/${PROJECT_NAME}Targets.cmake")
endif()
configure_package_config_file(
  ${PROJECT_SOURCE_DIR}/builds/cmake/ZlinkConfig.cmake.in "${CMAKE_CURRENT_BINARY_DIR}/${PROJECT_NAME}Config.cmake"
  INSTALL_DESTINATION ${ZLINK_CMAKECONFIG_INSTALL_DIR})
write_basic_package_version_file(
  ${CMAKE_CURRENT_BINARY_DIR}/${PROJECT_NAME}ConfigVersion.cmake
  VERSION ${ZLINK_VERSION_MAJOR}.${ZLINK_VERSION_MINOR}.${ZLINK_VERSION_PATCH}
  COMPATIBILITY AnyNewerVersion)
if(BUILD_SHARED OR BUILD_STATIC)
  install(
    EXPORT ${PROJECT_NAME}-targets
    FILE ${PROJECT_NAME}Targets.cmake
    DESTINATION ${ZLINK_CMAKECONFIG_INSTALL_DIR})
  install(FILES ${CMAKE_CURRENT_BINARY_DIR}/${PROJECT_NAME}Config.cmake
                ${CMAKE_CURRENT_BINARY_DIR}/${PROJECT_NAME}ConfigVersion.cmake
          DESTINATION ${ZLINK_CMAKECONFIG_INSTALL_DIR})
endif()

option(ENABLE_CPACK "Enables cpack rules" ON)
if(MSVC AND ENABLE_CPACK)
  if(${CMAKE_BUILD_TYPE} MATCHES "Debug")
    set(CMAKE_INSTALL_DEBUG_LIBRARIES_ONLY TRUE)
    set(CMAKE_INSTALL_DEBUG_LIBRARIES TRUE)
    set(CMAKE_INSTALL_UCRT_LIBRARIES TRUE)
  endif()
  include(InstallRequiredSystemLibraries)

  if(CMAKE_CL_64)
    set(arch_name "x64")
  else()
    set(arch_name "x86")
  endif()

  set(CPACK_NSIS_DISPLAY_NAME "Zlink ${ZLINK_VERSION_MAJOR}.${ZLINK_VERSION_MINOR}.${ZLINK_VERSION_PATCH}(${arch_name})")
  set(CPACK_PACKAGE_FILE_NAME "Zlink-${ZLINK_VERSION_MAJOR}.${ZLINK_VERSION_MINOR}.${ZLINK_VERSION_PATCH}-${arch_name}")

  list(APPEND CMAKE_MODULE_PATH ${CMAKE_CURRENT_BINARY_DIR})
  set(CPACK_GENERATOR "NSIS")
  set(CPACK_PACKAGE_NAME "Zlink")
  set(CPACK_PACKAGE_DESCRIPTION_SUMMARY "Zlink lightweight messaging kernel")
  set(CPACK_PACKAGE_VENDOR "Miru")
  set(CPACK_NSIS_CONTACT "zlink Developers <zlink@zlink.systems>")
  set(CPACK_RESOURCE_FILE_LICENSE "${CMAKE_CURRENT_BINARY_DIR}\\\\LICENSE.txt")
  # set(CPACK_RESOURCE_FILE_README "${CMAKE_CURRENT_BINARY_DIR}\\\\README.txt") set(CPACK_RESOURCE_FILE_WELCOME
  # "${CMAKE_CURRENT_BINARY_DIR}\\\\WELCOME.txt") There is a bug in NSI that does not handle full unix paths properly.
  # Make sure there is at least one set of four(4) backslashes.
  set(CPACK_NSIS_MUI_ICON "${CMAKE_CURRENT_SOURCE_DIR}\\\\packaging\\\\installer.ico")
  set(CPACK_NSIS_MUI_UNIICON "${CMAKE_CURRENT_SOURCE_DIR}\\\\packaging\\\\installer.ico")

  set(CPACK_PACKAGE_ICON "${CMAKE_CURRENT_SOURCE_DIR}\\\\branding.bmp")
  set(CPACK_NSIS_COMPRESSOR "/SOLID lzma")
  set(CPACK_PACKAGE_VERSION ${ZLINK_VERSION})
  set(CPACK_PACKAGE_VERSION_MAJOR ${ZLINK_VERSION_MAJOR})
  set(CPACK_PACKAGE_VERSION_MINOR ${ZLINK_VERSION_MINOR})
  set(CPACK_PACKAGE_VERSION_PATCH ${ZLINK_VERSION_PATCH})
  # set(CPACK_PACKAGE_INSTALL_DIRECTORY "ZLINK Install Directory") set(CPACK_TEMPORARY_DIRECTORY "ZLINK Temporary CPack
  # Directory")

  include(CPack)

  cpack_add_component_group(Development DISPLAY_NAME "Zlink software development kit" EXPANDED)
  cpack_add_component(PerfTools DISPLAY_NAME "Zlink performance tools" INSTALL_TYPES FullInstall DevInstall)
  cpack_add_component(SourceCode DISPLAY_NAME "Zlink source code" DISABLED INSTALL_TYPES FullInstall)
  cpack_add_component(
    SDK
    DISPLAY_NAME
    "Zlink headers and libraries"
    INSTALL_TYPES
    FullInstall
    DevInstall
    GROUP
    Development)
  if(WITH_DOC)
    cpack_add_component(
      RefGuide
      DISPLAY_NAME
      "Zlink reference guide"
      INSTALL_TYPES
      FullInstall
      DevInstall
      GROUP
      Development)
  endif()
  cpack_add_component(
    Runtime
    DISPLAY_NAME
    "Zlink runtime files"
    REQUIRED
    INSTALL_TYPES
    FullInstall
    DevInstall
    MinInstall)
  cpack_add_install_type(FullInstall DISPLAY_NAME "Full install, including source code")
  cpack_add_install_type(DevInstall DISPLAY_NAME "Developer install, headers and libraries")
  cpack_add_install_type(MinInstall DISPLAY_NAME "Minimal install, runtime only")
endif()

# Export this for library to help build this as a sub-project.
set(ZLINK_LIBRARY
    libzlink
    CACHE STRING "Zlink library")

# Keep Visual Studio 2010 solution regeneration non-interactive when supported.
if(MSVC_VERSION EQUAL 1600)
  set(ZLINK_SLN_FILENAME "${CMAKE_CURRENT_BINARY_DIR}/Zlink.sln")
  if(EXISTS "${ZLINK_SLN_FILENAME}")
    file(APPEND "${ZLINK_SLN_FILENAME}" "\n# This should be regenerated!\n")
  endif()
endif()

# this cannot be moved, as it does not only contain function/macro definitions
option(ENABLE_CLANG "Include Clang" ON)
if (ENABLE_CLANG)
  include(ClangFormat)
endif()

# MSVC Core targets share precompiled-header output. Order their writers.
if(MSVC
   AND ENABLE_PRECOMPILED
   AND BUILD_SHARED
   AND BUILD_STATIC)
  add_dependencies(libzlink-static libzlink)
  if(TARGET test-core)
    add_dependencies(test-core libzlink-static)
  endif()
endif()

option(ENABLE_NO_EXPORT "Build with empty ZLINK_EXPORT macro, bypassing platform-based automated detection" OFF)
if(ENABLE_NO_EXPORT)
  message(STATUS "Building with empty ZLINK_EXPORT macro")
  add_definitions(-DZLINK_NO_EXPORT)
endif()
