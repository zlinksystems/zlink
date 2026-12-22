# SPDX-License-Identifier: MPL-2.0
cmake_minimum_required(VERSION 3.20)
project(zlink_quic_package_app LANGUAGES C CXX)

find_package(zlink CONFIG REQUIRED)
find_package(zlink_stream_connector_cpp CONFIG REQUIRED)

add_executable(quic_package_app main.cpp)
target_compile_features(quic_package_app PRIVATE cxx_std_20)
target_link_libraries(quic_package_app PRIVATE zlink::stream_connector libzlink)
