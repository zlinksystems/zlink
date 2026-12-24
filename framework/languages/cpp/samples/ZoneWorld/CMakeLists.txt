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
  project(ZlinkSampleZoneWorld LANGUAGES C CXX)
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

add_executable(sample_cpp_framework_zoneworld_zone_node Server/ZoneNode/main.cpp)
target_link_libraries(sample_cpp_framework_zoneworld_zone_node PRIVATE
  zlink::framework zlink::framework_locations_redis)

add_executable(sample_cpp_framework_zoneworld_gateway Server/Gateway/main.cpp)
target_link_libraries(sample_cpp_framework_zoneworld_gateway PRIVATE
  zlink::framework zlink::framework_locations_redis zlink::stream_connector)

add_executable(sample_cpp_framework_zoneworld_ops Server/Ops/main.cpp)
target_link_libraries(sample_cpp_framework_zoneworld_ops PRIVATE
  zlink::framework zlink::framework_locations_redis zlink::stream_connector)

add_executable(sample_cpp_framework_zoneworld_client Client/main.cpp)
target_link_libraries(sample_cpp_framework_zoneworld_client PRIVATE
  zlink::stream_connector zlink::stream_e2e_client)

# The ZW-B8 fault proxy: run_sample.{sh,ps1} puts it between the gateway and a
# zone node's mesh endpoint. Plain Boost.Asio on the sample's own toolchain --
# no other runtime is needed to run the sample.
find_package(Threads REQUIRED)
add_executable(sample_cpp_framework_zoneworld_session_route_proxy
  Support/session_route_block_proxy.cpp)
target_link_libraries(sample_cpp_framework_zoneworld_session_route_proxy PRIVATE
  Threads::Threads)
if(WIN32)
  target_link_libraries(sample_cpp_framework_zoneworld_session_route_proxy PRIVATE ws2_32)
  target_compile_definitions(sample_cpp_framework_zoneworld_session_route_proxy PRIVATE
    _WIN32_WINNT=0x0A00)
endif()

get_property(_sample_targets DIRECTORY PROPERTY BUILDSYSTEM_TARGETS)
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
    add_custom_command(TARGET ${_target} POST_BUILD
      COMMAND "${CMAKE_COMMAND}" -E
        "$<IF:$<BOOL:$<TARGET_RUNTIME_DLLS:${_target}>>,copy_if_different,true>"
        $<TARGET_RUNTIME_DLLS:${_target}> $<TARGET_FILE_DIR:${_target}>
      COMMAND_EXPAND_LISTS)
  endif()
endforeach()
