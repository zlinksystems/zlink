# SPDX-License-Identifier: MPL-2.0
execute_process(
  COMMAND git rev-parse --verify HEAD
  WORKING_DIRECTORY "${source_dir}"
  OUTPUT_VARIABLE commit
  RESULT_VARIABLE status
  OUTPUT_STRIP_TRAILING_WHITESPACE
  ERROR_QUIET)
if(NOT status STREQUAL "0")
  set(commit "unknown")
endif()
execute_process(
  COMMAND git status --porcelain
  WORKING_DIRECTORY "${source_dir}"
  OUTPUT_VARIABLE changes
  RESULT_VARIABLE status
  ERROR_QUIET)
set(dirty "unknown")
if(status STREQUAL "0")
  if(changes STREQUAL "")
    set(dirty "0")
  else()
    set(dirty "1")
  endif()
endif()
file(WRITE "${output}.tmp"
  "#define STREAM_QUIC_BUILD_SHA \"${commit}\"\n#define STREAM_QUIC_BUILD_DIRTY \"${dirty}\"\n")
configure_file("${output}.tmp" "${output}" COPYONLY)
file(REMOVE "${output}.tmp")
