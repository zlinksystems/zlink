cmake_minimum_required(VERSION 3.20)
project(zlink_cpp_terminator_inventory LANGUAGES C CXX)

get_filename_component(ZLINK_FRAMEWORK_CPP_DIR "${CMAKE_CURRENT_LIST_DIR}/../../.." ABSOLUTE)
get_filename_component(repo "${ZLINK_FRAMEWORK_CPP_DIR}/../../.." ABSOLUTE)
find_package(Protobuf REQUIRED)
find_path(TERMINATOR_OTEL_INCLUDE opentelemetry/metrics/meter_provider.h REQUIRED)

enable_testing()
include("${ZLINK_FRAMEWORK_CPP_DIR}/cmake/zlink-cpp-test-registration.cmake")
include(register.cmake)
# These are the public headers installed by the checkout Core and binding packages.
zlink_framework_cpp_add_terminator_inventory(
  "${repo}/bindings/cpp/include" "${repo}/core/include"
  ${Protobuf_INCLUDE_DIRS} "${TERMINATOR_OTEL_INCLUDE}")
