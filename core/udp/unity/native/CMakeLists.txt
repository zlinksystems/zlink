# SPDX-License-Identifier: MPL-2.0
# Shared-library build of the C-ABI UDP client for Unity (Android arm64 / Windows x64).
# Uses the bundled libsodium backend; no OpenSSL needed.
cmake_minimum_required(VERSION 3.20)
project(zlink_udp_client_shared LANGUAGES C CXX)
set(UDP_DIR "${CMAKE_CURRENT_SOURCE_DIR}/../..")
include("${UDP_DIR}/cmake/client.cmake")
zlink_udp_add_client(zlink_udp_client SHARED "${UDP_DIR}")
set_target_properties(zlink_udp_client PROPERTIES LINKER_LANGUAGE CXX)
if(WIN32)
    target_sources(zlink_udp_client PRIVATE zlink_udp_client.def)
    target_compile_definitions(zlink_udp_client PRIVATE _CRT_SECURE_NO_WARNINGS NOMINMAX WIN32_LEAN_AND_MEAN NOUSER _WIN32_WINNT=0x0A00)
    target_link_libraries(zlink_udp_client PRIVATE ws2_32 iphlpapi)
elseif(ANDROID)
    target_compile_options(zlink_udp_client PRIVATE -ffunction-sections -fdata-sections)
    target_link_options(zlink_udp_client PRIVATE --driver-mode=g++ -Wl,-z,max-page-size=16384 -Wl,--gc-sections
        -Wl,--version-script=${CMAKE_CURRENT_SOURCE_DIR}/exports.map)
    target_link_libraries(zlink_udp_client PRIVATE log m)
endif()

# Native stand-in probe (no Unity), same behaviour as the Unity test app.
add_executable(device_probe probe/device_probe.c)
set_target_properties(device_probe PROPERTIES EXCLUDE_FROM_ALL ON)
target_include_directories(device_probe PRIVATE "${UDP_DIR}/client/include")
target_link_libraries(device_probe PRIVATE zlink_udp_client)
