cmake_minimum_required(VERSION 3.24)

# Each sample is independently downloadable; this entry point owns its targets
# in both the workspace and installed-package builds.
if(CMAKE_SOURCE_DIR STREQUAL CMAKE_CURRENT_SOURCE_DIR)
  set(_framework_root "${CMAKE_CURRENT_LIST_DIR}/../..")
  set(_package_default ON)
  if(EXISTS "${_framework_root}/CMakeLists.txt"
      AND EXISTS "${_framework_root}/framework/include/zlink/framework.hpp")
    set(_package_default OFF)
  endif()
  option(ZLINK_FRAMEWORK_CPP_SAMPLES_PACKAGE_MODE
    "Use installed framework packages instead of workspace sources" ${_package_default})
  # vcpkg runs during project(); select its manifest before loading the toolchain.
  if(NOT _package_default)
    list(APPEND VCPKG_OVERLAY_PORTS "${_framework_root}/../../../vcpkg/ports")
    if(NOT ZLINK_FRAMEWORK_CPP_SAMPLES_PACKAGE_MODE)
      set(VCPKG_MANIFEST_DIR "${_framework_root}")
    endif()
  endif()
  project(ZlinkSampleBingo LANGUAGES C CXX)
  set(CMAKE_FIND_PACKAGE_TARGETS_GLOBAL TRUE)
  if(ZLINK_FRAMEWORK_CPP_SAMPLES_PACKAGE_MODE)
    find_package(zlink CONFIG REQUIRED)
    find_package(zlink_framework CONFIG REQUIRED)
    find_package(Boost CONFIG REQUIRED)
  else()
    if(_package_default)
      message(FATAL_ERROR "Source mode requires this sample inside framework/languages/cpp/samples")
    endif()
    foreach(_option BUILD_SAMPLES BUILD_TESTS BUILD_FOUNDATION_TESTS BUILD_E2E BUILD_CROSS_LANGUAGE)
      set(ZLINK_FRAMEWORK_CPP_${_option} OFF CACHE BOOL "Standalone sample dependencies" FORCE)
    endforeach()
    add_subdirectory("${_framework_root}" "${CMAKE_CURRENT_BINARY_DIR}/framework" EXCLUDE_FROM_ALL)
  endif()
  message(STATUS "Zlink sample package mode: ${ZLINK_FRAMEWORK_CPP_SAMPLES_PACKAGE_MODE}")
endif()

if(NOT TARGET zlink_framework_bingo_proto)
  find_package(protobuf CONFIG REQUIRED)
  add_library(zlink_framework_bingo_proto STATIC Shared/Contracts/bingo_messages.proto)
  target_link_libraries(zlink_framework_bingo_proto PUBLIC protobuf::libprotobuf)
  target_include_directories(zlink_framework_bingo_proto PUBLIC
    "${CMAKE_CURRENT_BINARY_DIR}" "${CMAKE_CURRENT_BINARY_DIR}/Shared/Contracts")
  protobuf_generate(TARGET zlink_framework_bingo_proto)
endif()

add_executable(sample_cpp_framework_bingo_api Server/Api/main.cpp)
target_link_libraries(sample_cpp_framework_bingo_api PRIVATE
  zlink::framework_locations_redis zlink::framework zlink_framework_bingo_proto)

add_executable(sample_cpp_framework_bingo_matchmaking Server/Matchmaking/main.cpp)
target_link_libraries(sample_cpp_framework_bingo_matchmaking PRIVATE
  zlink::framework_locations_redis zlink::framework zlink_framework_bingo_proto)

add_executable(sample_cpp_framework_bingo_play Server/Play/main.cpp)
target_link_libraries(sample_cpp_framework_bingo_play PRIVATE
  zlink::framework_locations_redis zlink::framework zlink_framework_bingo_proto)

add_executable(sample_cpp_framework_bingo_session Server/Session/main.cpp)
target_link_libraries(sample_cpp_framework_bingo_session PRIVATE
  zlink::framework_locations_redis zlink::framework zlink_framework_bingo_proto zlink::stream_connector)

add_executable(sample_cpp_framework_bingo_client Client/main.cpp)
target_link_libraries(sample_cpp_framework_bingo_client PRIVATE
  zlink::stream_e2e_client zlink::framework_codec_protobuf zlink_framework_bingo_proto)

get_property(_sample_targets DIRECTORY PROPERTY BUILDSYSTEM_TARGETS)
set(_runtime_targets)
foreach(_target IN LISTS _sample_targets)
  target_compile_features(${_target} PRIVATE cxx_std_20)
  set_target_properties(${_target} PROPERTIES RUNTIME_OUTPUT_DIRECTORY "${CMAKE_BINARY_DIR}")
  if(COMMAND zlink_framework_cpp_add_boost_headers)
    zlink_framework_cpp_add_boost_headers(${_target})
  else()
    target_link_libraries(${_target} PRIVATE Boost::headers)
  endif()
  get_target_property(_target_type ${_target} TYPE)
  if(WIN32 AND _target_type STREQUAL "EXECUTABLE"
      AND NOT TARGET zlink_framework_cpp_stage_native_runtime) # The Framework build copies them itself.
    # Windows has no RPATH: the loader looks next to the executable. Core is a
    # DLL (zlink.dll) that no package manager deploys for us, so copy every
    # runtime DLL this target links, Core included, beside it.
    list(APPEND _runtime_targets ${_target})
  endif()
endforeach()
if(_runtime_targets)
  set(_runtime_dlls)
  foreach(_target IN LISTS _runtime_targets)
    list(APPEND _runtime_dlls "$<TARGET_RUNTIME_DLLS:${_target}>")
  endforeach()
  list(GET _runtime_targets 0 _runtime_reference_target)
  set(_runtime_copy_target "${_runtime_reference_target}_runtime_dlls")
  string(JOIN "" _runtime_dlls_expr ${_runtime_dlls})
  add_custom_target(${_runtime_copy_target}
    COMMAND "${CMAKE_COMMAND}" -E make_directory
      "$<TARGET_FILE_DIR:${_runtime_reference_target}>"
    COMMAND "${CMAKE_COMMAND}" -E
      "$<IF:$<BOOL:${_runtime_dlls_expr}>,copy_if_different,true>"
      ${_runtime_dlls} "$<TARGET_FILE_DIR:${_runtime_reference_target}>"
    COMMAND_EXPAND_LISTS VERBATIM)
  foreach(_target IN LISTS _runtime_targets)
    add_dependencies(${_target} ${_runtime_copy_target})
  endforeach()
endif()
