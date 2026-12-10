cmake_minimum_required(VERSION 3.24)
project(service_wire_comparison LANGUAGES CXX)

find_package(protobuf 6.33.5 EXACT CONFIG REQUIRED)
add_executable(wire-compare harness.cpp ../generated/cpp/service_commands.pb.cc)
target_compile_features(wire-compare PRIVATE cxx_std_20)
target_include_directories(wire-compare PRIVATE
  ../generated/cpp
  ../../../framework/runtime/wire/generated/cpp)
target_link_libraries(wire-compare PRIVATE protobuf::libprotobuf)
