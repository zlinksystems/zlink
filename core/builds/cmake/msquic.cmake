# SPDX-License-Identifier: MPL-2.0

function(zlink_add_msquic)
  # Use separate cache keys so Core TLS still performs its normal OpenSSL lookup.
  set(ZLINK_QUIC_OPENSSL_ROOT "" CACHE PATH "OpenSSL 3.5+ installation for msquic")
  if(ZLINK_QUIC_OPENSSL_ROOT)
    set(openssl_search PATHS "${ZLINK_QUIC_OPENSSL_ROOT}" NO_DEFAULT_PATH)
  endif()
  find_path(ZLINK_QUIC_OPENSSL_INCLUDE openssl/opensslv.h
    PATH_SUFFIXES include ${openssl_search})
  find_file(ZLINK_QUIC_OPENSSL_SSL libssl.a
    PATH_SUFFIXES lib lib64 "lib/${CMAKE_LIBRARY_ARCHITECTURE}" ${openssl_search})
  find_file(ZLINK_QUIC_OPENSSL_CRYPTO libcrypto.a
    PATH_SUFFIXES lib lib64 "lib/${CMAKE_LIBRARY_ARCHITECTURE}" ${openssl_search})
  if(NOT ZLINK_QUIC_OPENSSL_INCLUDE OR NOT ZLINK_QUIC_OPENSSL_SSL OR NOT ZLINK_QUIC_OPENSSL_CRYPTO)
    message(FATAL_ERROR "Set ZLINK_QUIC_OPENSSL_ROOT to an OpenSSL 3.5+ installation with PIC static archives.")
  endif()
  file(STRINGS "${ZLINK_QUIC_OPENSSL_INCLUDE}/openssl/opensslv.h" openssl_version
    REGEX "^# *define OPENSSL_VERSION_STR ")
  string(REGEX MATCH "[0-9]+[.][0-9]+[.][0-9]+" openssl_version "${openssl_version}")
  if(NOT openssl_version OR openssl_version VERSION_LESS 3.5)
    message(FATAL_ERROR "msquic needs OpenSSL 3.5+ headers and PIC static archives. Set ZLINK_QUIC_OPENSSL_ROOT.")
  endif()
  foreach(component SSL CRYPTO)
    add_library(ZlinkQuicOpenSSL::${component} STATIC IMPORTED)
    set_target_properties(ZlinkQuicOpenSSL::${component} PROPERTIES
      IMPORTED_LOCATION "${ZLINK_QUIC_OPENSSL_${component}}"
      INTERFACE_INCLUDE_DIRECTORIES "${ZLINK_QUIC_OPENSSL_INCLUDE}")
  endforeach()
  set(QUIC_BUILD_EMBEDDED ON)
  set(QUIC_BUILD_SHARED OFF)
  set(QUIC_BUILD_TEST OFF)
  set(QUIC_BUILD_TOOLS OFF)
  set(QUIC_BUILD_PERF OFF)
  set(QUIC_EMBED_GIT_HASH OFF)
  set(QUIC_ENABLE_LOGGING OFF)
  set(QUIC_LINUX_IOURING_ENABLED OFF)
  set(QUIC_USE_EXTERNAL_OPENSSL ON)
  add_subdirectory(third_party/msquic EXCLUDE_FROM_ALL)
  # Embedded msquic selects its OpenSSL interface before the external path
  # options. Point that interface at the archives used by the embedding link.
  set_property(TARGET OpenSSLQuic PROPERTY INTERFACE_LINK_LIBRARIES
    ZlinkQuicOpenSSL::SSL ZlinkQuicOpenSSL::CRYPTO)

  # The Linux platform code uses GNU C extensions such as asm.
  set_target_properties(msquic_core msquic_platform PROPERTIES
    C_STANDARD 11 C_STANDARD_REQUIRED ON C_EXTENSIONS ON
    POSITION_INDEPENDENT_CODE ON C_VISIBILITY_PRESET hidden
    INTERPROCEDURAL_OPTIMIZATION OFF)

  # Both OpenSSL versions have the same SONAME and overlapping symbols. Bind
  # the msquic references before Core links and keep the definitions local.
  # Allocate COMMON symbols before objcopy changes their binding.
  set(msquic_object "${CMAKE_CURRENT_BINARY_DIR}/msquic-embedded.o")
  add_custom_command(OUTPUT "${msquic_object}"
    COMMAND "${CMAKE_LINKER}" -r -d -o "${msquic_object}"
      $<TARGET_OBJECTS:msquic_core> $<TARGET_OBJECTS:msquic_platform>
      $<TARGET_FILE:ZlinkQuicOpenSSL::SSL> $<TARGET_FILE:ZlinkQuicOpenSSL::CRYPTO>
    COMMAND "${CMAKE_OBJCOPY}" -G MsQuicOpenVersion -G MsQuicClose "${msquic_object}"
    DEPENDS msquic_core msquic_platform
      $<TARGET_OBJECTS:msquic_core> $<TARGET_OBJECTS:msquic_platform>
      "${ZLINK_QUIC_OPENSSL_SSL}" "${ZLINK_QUIC_OPENSSL_CRYPTO}"
    COMMAND_EXPAND_LISTS VERBATIM)
  set_source_files_properties("${msquic_object}" PROPERTIES GENERATED TRUE EXTERNAL_OBJECT TRUE)
  add_custom_target(zlink-msquic-embedded DEPENDS "${msquic_object}")

  get_target_property(platform_libraries msquic::base_link INTERFACE_LINK_LIBRARIES)
  # Core already links the system thread library.
  list(REMOVE_ITEM platform_libraries Threads::Threads)
  set(ZLINK_MSQUIC_PLATFORM_LIBRARIES "${platform_libraries}" PARENT_SCOPE)
  set(ZLINK_MSQUIC_OBJECT "${msquic_object}" PARENT_SCOPE)
endfunction()
