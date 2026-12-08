# SPDX-License-Identifier: MPL-2.0
# Workflow-only build of the UDP prototype C-ABI client as a STATIC library for iOS (issue #3816 criterion 2, iOS part).
# Mirrors core/udp/unity/native/CMakeLists.txt (which is SHARED-only).
# Pass -DZLINK_UDP_DIR=<path to core/udp>.
cmake_minimum_required(VERSION 3.20)
project(zlink_udp_client_ios LANGUAGES C CXX)
set(UDP_DIR "${ZLINK_UDP_DIR}" CACHE PATH "UDP prototype directory")
include("${UDP_DIR}/cmake/client.cmake")
zlink_udp_add_client(zlink_udp_client STATIC "${UDP_DIR}")
target_compile_options(zlink_udp_client PRIVATE -ffunction-sections -fdata-sections)
# Native stand-in probe (no Unity): the same file the Android/Windows device runs use.
add_executable(device_probe "${UDP_DIR}/unity/native/probe/device_probe.c")
set_target_properties(device_probe PROPERTIES MACOSX_BUNDLE OFF)
target_include_directories(device_probe PRIVATE "${UDP_DIR}/client/include")
if(APPLE)
    target_link_libraries(device_probe PRIVATE zlink_udp_client c++)
    target_link_options(device_probe PRIVATE -Wl,-dead_strip)
else()
    target_link_libraries(device_probe PRIVATE zlink_udp_client)
endif()
