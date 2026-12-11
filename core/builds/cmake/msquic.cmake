# SPDX-License-Identifier: MPL-2.0

function(zlink_add_msquic)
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

  # The Linux platform code uses GNU C extensions such as asm.
  set_target_properties(msquic_core msquic_platform PROPERTIES
    C_STANDARD 11 C_STANDARD_REQUIRED ON C_EXTENSIONS ON
    POSITION_INDEPENDENT_CODE ON C_VISIBILITY_PRESET hidden
    INTERPROCEDURAL_OPTIMIZATION OFF)

  get_target_property(platform_libraries msquic::base_link INTERFACE_LINK_LIBRARIES)
  # Core already links the system thread library.
  list(REMOVE_ITEM platform_libraries Threads::Threads)
  set(ZLINK_MSQUIC_PLATFORM_LIBRARIES "${platform_libraries}" PARENT_SCOPE)
endfunction()
