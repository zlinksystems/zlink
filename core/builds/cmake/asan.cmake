# SPDX-License-Identifier: MPL-2.0

option(ENABLE_ASAN "Build with address sanitizer" OFF)
if(ENABLE_ASAN)
  message(STATUS "Instrumenting with Address Sanitizer")
  set(CMAKE_BUILD_TYPE "RelWithDebInfo")
  if(MSVC)
    # Set these before the vendored projects so their objects are instrumented too.
    # MSVC's linker infers the runtime libraries from the marked objects.
    add_compile_options("$<$<COMPILE_LANGUAGE:C,CXX>:/fsanitize=address;/bigobj>")
    add_link_options(/INCREMENTAL:NO)
    # MsQuic's sanitizer mode disables its allocation pools and permits the
    # runtime DLL to load from the developer environment instead of System32.
    set(QUIC_ENABLE_ASAN ON)
  else()
    set(asan_compile_flags "-fsanitize=address -fsanitize-address-use-after-scope -fno-omit-frame-pointer")
    set(asan_link_flags "-fsanitize=address -fsanitize-address-use-after-scope")
    set(CMAKE_C_FLAGS "${CMAKE_C_FLAGS} ${asan_compile_flags}")
    set(CMAKE_CXX_FLAGS "${CMAKE_CXX_FLAGS} ${asan_compile_flags}")
    set(CMAKE_SHARED_LINKER_FLAGS "${CMAKE_SHARED_LINKER_FLAGS} ${asan_link_flags}")
    set(CMAKE_EXE_LINKER_FLAGS "${CMAKE_EXE_LINKER_FLAGS} ${asan_link_flags}")
  endif()
endif()
