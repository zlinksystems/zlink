# SPDX-License-Identifier: MPL-2.0
cmake_minimum_required(VERSION 3.20)
project(zlink_quic_server_smoke LANGUAGES CXX)

find_package(zlink CONFIG REQUIRED)
add_executable(quic-server-shared bind.cpp)
target_link_libraries(quic-server-shared PRIVATE libzlink)
add_executable(quic-server-static bind.cpp)
target_link_libraries(quic-server-static PRIVATE libzlink-static)
