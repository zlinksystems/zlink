# SPDX-License-Identifier: MPL-2.0

function(zlink_add_msquic)
  # Use separate cache keys so Core TLS still performs its normal OpenSSL lookup.
  set(ZLINK_QUIC_OPENSSL_ROOT "" CACHE PATH "OpenSSL 3.5+ installation for msquic")
  # Results found under another root are stale: search again when it changes.
  if(NOT "${ZLINK_QUIC_OPENSSL_ROOT}" STREQUAL "${ZLINK_QUIC_OPENSSL_SEARCHED_ROOT}")
    unset(ZLINK_QUIC_OPENSSL_INCLUDE CACHE)
    unset(ZLINK_QUIC_OPENSSL_SSL CACHE)
    unset(ZLINK_QUIC_OPENSSL_CRYPTO CACHE)
  endif()
  set(ZLINK_QUIC_OPENSSL_SEARCHED_ROOT "${ZLINK_QUIC_OPENSSL_ROOT}" CACHE INTERNAL "")
  if(WIN32)
    if(NOT ZLINK_QUIC_OPENSSL_ROOT)
      message(FATAL_ERROR "Set ZLINK_QUIC_OPENSSL_ROOT to the Windows static OpenSSL 3.5+ prefix.")
    endif()
    set(archive_suffix .lib)
    set(archive_description "MSVC static libraries built with /MD")
  else()
    set(archive_suffix .a)
    set(archive_description "PIC static archives")
  endif()
  if(ZLINK_QUIC_OPENSSL_ROOT)
    set(openssl_prefix "${ZLINK_QUIC_OPENSSL_ROOT}")
    find_path(ZLINK_QUIC_OPENSSL_INCLUDE openssl/opensslv.h
      PATHS "${openssl_prefix}" PATH_SUFFIXES include NO_DEFAULT_PATH)
  else()
    find_path(ZLINK_QUIC_OPENSSL_INCLUDE openssl/opensslv.h PATH_SUFFIXES include)
    # The archives must come from the installation that owns the header.
    get_filename_component(openssl_prefix "${ZLINK_QUIC_OPENSSL_INCLUDE}" DIRECTORY)
  endif()
  if(openssl_prefix)
    find_file(ZLINK_QUIC_OPENSSL_SSL libssl${archive_suffix} PATHS "${openssl_prefix}"
      PATH_SUFFIXES lib lib64 "lib/${CMAKE_LIBRARY_ARCHITECTURE}" NO_DEFAULT_PATH)
    find_file(ZLINK_QUIC_OPENSSL_CRYPTO libcrypto${archive_suffix} PATHS "${openssl_prefix}"
      PATH_SUFFIXES lib lib64 "lib/${CMAKE_LIBRARY_ARCHITECTURE}" NO_DEFAULT_PATH)
  endif()
  if(NOT ZLINK_QUIC_OPENSSL_INCLUDE OR NOT ZLINK_QUIC_OPENSSL_SSL OR NOT ZLINK_QUIC_OPENSSL_CRYPTO)
    message(FATAL_ERROR "Set ZLINK_QUIC_OPENSSL_ROOT to an OpenSSL 3.5+ installation with ${archive_description}.")
  endif()
  file(STRINGS "${ZLINK_QUIC_OPENSSL_INCLUDE}/openssl/opensslv.h" openssl_version
    REGEX "^# *define OPENSSL_VERSION_STR ")
  string(REGEX MATCH "[0-9]+[.][0-9]+[.][0-9]+" openssl_version "${openssl_version}")
  if(NOT openssl_version OR openssl_version VERSION_LESS 3.5)
    message(FATAL_ERROR "msquic needs OpenSSL 3.5+ headers and ${archive_description}. Set ZLINK_QUIC_OPENSSL_ROOT.")
  endif()
  set(QUIC_BUILD_TEST OFF)
  set(QUIC_BUILD_TOOLS OFF)
  set(QUIC_BUILD_PERF OFF)
  set(QUIC_EMBED_GIT_HASH OFF)
  set(QUIC_ENABLE_LOGGING OFF)
  set(QUIC_LINUX_IOURING_ENABLED OFF)
  set(QUIC_USE_EXTERNAL_OPENSSL ON)
  option(ZLINK_QUIC_DIAG_RECV_POOL
    "Enable diagnostic RecvDatagramPool live/peak counters in msquic" OFF)

  if(WIN32)
    set(QUIC_BUILD_EMBEDDED OFF)
    set(QUIC_BUILD_SHARED ON)
    # The vendor initializes these cache entries with CMake 3.20 policy
    # defaults. Seed them before it can replace the selected inputs.
    set(QUIC_TLS_LIB openssl CACHE STRING "TLS provider for vendored msquic" FORCE)
    set(QUIC_STATIC_LINK_CRT OFF)
    # Windows ships its own Schannel msquic.dll in System32. A distinct name
    # keeps the loader from substituting it, which would fail every PEM bind.
    set(QUIC_LIBRARY_NAME zlinkquic CACHE STRING "Vendored msquic library name" FORCE)
    set(QUIC_STATIC_LINK_PARTIAL_CRT OFF)
    # Feed the vendor's external OpenSSL path the exact static inputs found
    # above. Its shared build otherwise searches for import libraries too.
    get_filename_component(openssl_lib_dir "${ZLINK_QUIC_OPENSSL_SSL}" DIRECTORY)
    set(QUIC_OPENSSL_INCLUDE_DIR "${ZLINK_QUIC_OPENSSL_INCLUDE}" CACHE PATH
      "OpenSSL headers for vendored msquic" FORCE)
    set(QUIC_OPENSSL_LIB_DIR "${openssl_lib_dir}" CACHE PATH
      "OpenSSL libraries for vendored msquic" FORCE)
    set(LIB_SSL "${ZLINK_QUIC_OPENSSL_SSL}")
    set(LIB_CRYPTO "${ZLINK_QUIC_OPENSSL_CRYPTO}")
    add_subdirectory(third_party/msquic EXCLUDE_FROM_ALL)
    if(ZLINK_QUIC_DIAG_RECV_POOL)
      target_compile_definitions(inc INTERFACE ZLINK_QUIC_DIAG_RECV_POOL=1)
    endif()
    # The vendor builds its core with /analyze and /WX. MSVC 14.52 reports
    # C28020 (SAL range of the QuicVarIntSize argument) in crypto_tls.c, which
    # msquic v2.6.5 does not address; keep every other analysis warning fatal.
    target_compile_options(core PRIVATE /wd28020)
    # msquic_winuser.h's inline QuicAddr* helpers call ntdll's RtlIpv4/6
    # string functions, so every target that includes msquic.h needs ntdll.
    target_link_libraries(msquic INTERFACE ntdll)
    # Windows loads one shared msquic for the server and any in-process
    # client, so its global counters include both registrations.
    target_compile_definitions(msquic INTERFACE ZLINK_MSQUIC_SHARED_LIBRARY)
    set_property(TARGET OpenSSLQuic APPEND PROPERTY INTERFACE_LINK_LIBRARIES
      ws2_32 crypt32 advapi32 user32)
    return()
  endif()

  foreach(component SSL CRYPTO)
    add_library(ZlinkQuicOpenSSL::${component} STATIC IMPORTED)
    set_target_properties(ZlinkQuicOpenSSL::${component} PROPERTIES
      IMPORTED_LOCATION "${ZLINK_QUIC_OPENSSL_${component}}"
      INTERFACE_INCLUDE_DIRECTORIES "${ZLINK_QUIC_OPENSSL_INCLUDE}")
  endforeach()
  set(QUIC_BUILD_EMBEDDED ON)
  set(QUIC_BUILD_SHARED OFF)
  # A defined empty value skips the vendor find_library even with libnuma installed.
  set(NUMA "")
  add_subdirectory(third_party/msquic EXCLUDE_FROM_ALL)
  if(ZLINK_QUIC_DIAG_RECV_POOL)
    target_compile_definitions(inc INTERFACE ZLINK_QUIC_DIAG_RECV_POOL=1)
  endif()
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
  # An install export must resolve system libraries on the consumer's machine.
  if(ATOMIC)
    list(REMOVE_ITEM platform_libraries "${ATOMIC}")
    list(APPEND platform_libraries atomic)
  endif()
  set(ZLINK_MSQUIC_PLATFORM_LIBRARIES "${platform_libraries}" PARENT_SCOPE)
  set(ZLINK_MSQUIC_OBJECT "${msquic_object}" PARENT_SCOPE)
endfunction()

function(zlink_link_msquic)
  if(WIN32)
    if(ARGC EQUAL 0)
      return()
    endif()
    # The vendor sets per-configuration output directories; place the DLL next
    # to Core in every configuration so build-tree executables load it.
    set_target_properties(msquic PROPERTIES EXPORT_NAME zlink-msquic
      RUNTIME_OUTPUT_DIRECTORY "${CMAKE_RUNTIME_OUTPUT_DIRECTORY}")
    foreach(config IN ITEMS DEBUG RELEASE RELWITHDEBINFO MINSIZEREL)
      set_target_properties(msquic PROPERTIES
        RUNTIME_OUTPUT_DIRECTORY_${config} "${CMAKE_RUNTIME_OUTPUT_DIRECTORY}")
    endforeach()
    install(TARGETS msquic EXPORT ${PROJECT_NAME}-targets
      RUNTIME DESTINATION ${CMAKE_INSTALL_BINDIR}
      ARCHIVE DESTINATION ${CMAKE_INSTALL_LIBDIR})
    foreach(target IN LISTS ARGV)
      # A shared Core keeps MsQuic private; a static Core passes it to consumers.
      get_target_property(type ${target} TYPE)
      if(type STREQUAL "SHARED_LIBRARY")
        target_link_libraries(${target} $<BUILD_INTERFACE:msquic>)
      else()
        target_link_libraries(${target} msquic)
      endif()
    endforeach()
  else()
    foreach(target IN LISTS ARGV)
      add_dependencies(${target} zlink-msquic-embedded)
      target_sources(${target} PRIVATE "${ZLINK_MSQUIC_OBJECT}")
      target_link_libraries(${target} ${ZLINK_MSQUIC_PLATFORM_LIBRARIES})
    endforeach()
  endif()
endfunction()
