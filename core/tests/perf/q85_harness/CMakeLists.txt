# SPDX-License-Identifier: MPL-2.0
cmake_minimum_required(VERSION 3.20)
project(q85_harness LANGUAGES C CXX)

option(Q85_QUIC "Build the QUIC transport adapter" OFF)
set(Q85_CORE_LIBRARY "" CACHE FILEPATH "Built Core shared library for this revision")
get_filename_component(core "${CMAKE_CURRENT_SOURCE_DIR}/../../.." ABSOLUTE)

if(Q85_QUIC)
    add_subdirectory("${core}/quic-client" quic-client EXCLUDE_FROM_ALL)
    set(client_libs zlink_quic_client)
else()
    add_subdirectory("${core}/udp" udp EXCLUDE_FROM_ALL)
    set(client_libs zlink_udp_client zlink_udp_issuer)
endif()

add_executable(q85_server load.cpp server.cpp)
target_include_directories(q85_server PRIVATE "${core}/include")
target_link_libraries(q85_server PRIVATE "${Q85_CORE_LIBRARY}")
set_target_properties(q85_server PROPERTIES BUILD_WITH_INSTALL_RPATH ON INSTALL_RPATH "$ORIGIN")

add_executable(q85_client load.cpp client.cpp)
target_link_libraries(q85_client PRIVATE ${client_libs})

target_compile_definitions(q85_server PRIVATE Q85_SERVER=1)
target_compile_definitions(q85_client PRIVATE Q85_SERVER=0)
foreach(target q85_server q85_client)
    target_compile_features(${target} PRIVATE cxx_std_17)
    target_compile_definitions(${target} PRIVATE Q85_QUIC=$<BOOL:${Q85_QUIC}>)
    target_compile_options(${target} PRIVATE -Wall -Wextra -Wpedantic)
endforeach()
