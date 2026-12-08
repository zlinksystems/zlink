# SPDX-License-Identifier: MPL-2.0

function(zlink_add_yojimbo target kind directory)
  file(GLOB sources CONFIGURE_DEPENDS "${directory}/source/*.cpp")
  add_library(${target} ${kind} ${sources} "${directory}/tlsf/tlsf.c"
    "${directory}/netcode/netcode.c" "${directory}/reliable/reliable.c")
  target_include_directories(${target} PUBLIC "${directory}" "${directory}/include"
    "${directory}/netcode" "${directory}/reliable" "${directory}/serialize"
    "${directory}/tlsf")
  target_compile_features(${target} PUBLIC cxx_std_11)
  target_compile_definitions(${target} PRIVATE NETCODE_ENABLE_TESTS=0 RELIABLE_ENABLE_TESTS=0)
endfunction()
