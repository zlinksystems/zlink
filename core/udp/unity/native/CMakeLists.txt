# SPDX-License-Identifier: MPL-2.0
# Standalone C-ABI UDP client for desktop, Android, and iOS.
# Uses the bundled libsodium backend; no OpenSSL needed.
cmake_minimum_required(VERSION 3.20)
project(zlink_udp_client LANGUAGES C CXX)
set(UDP_DIR "${CMAKE_CURRENT_SOURCE_DIR}/../..")
include("${UDP_DIR}/cmake/client.cmake")

# Native stand-in probe (no Unity), same behaviour as the Unity test app.
add_executable(device_probe probe/device_probe.c)
set_target_properties(device_probe PROPERTIES EXCLUDE_FROM_ALL ON)
target_include_directories(device_probe PRIVATE "${UDP_DIR}/client/include")

if(CMAKE_SYSTEM_NAME STREQUAL "iOS")
    zlink_udp_add_client(zlink_udp_client STATIC "${UDP_DIR}")
    target_compile_options(zlink_udp_client PRIVATE -ffunction-sections -fdata-sections)
    set_target_properties(device_probe PROPERTIES MACOSX_BUNDLE OFF)
    target_link_options(device_probe PRIVATE "LINKER:-dead_strip")
else()
    zlink_udp_add_client(zlink_udp_client SHARED "${UDP_DIR}")
endif()
if(WIN32)
    target_compile_definitions(zlink_udp_client PRIVATE _CRT_SECURE_NO_WARNINGS NOMINMAX WIN32_LEAN_AND_MEAN NOUSER _WIN32_WINNT=0x0A00)
    target_link_libraries(zlink_udp_client PRIVATE ws2_32 iphlpapi)
elseif(ANDROID)
    target_compile_options(zlink_udp_client PRIVATE -ffunction-sections -fdata-sections)
    target_link_options(zlink_udp_client PRIVATE --driver-mode=g++ -Wl,-z,max-page-size=16384 -Wl,--gc-sections)
    target_link_libraries(zlink_udp_client PRIVATE log m)
endif()

target_link_libraries(device_probe PRIVATE zlink_udp_client)

install(TARGETS zlink_udp_client RUNTIME DESTINATION bin LIBRARY DESTINATION lib ARCHIVE DESTINATION lib)
install(FILES "${UDP_DIR}/client/include/zlink_udp_client.h" DESTINATION include)
