cmake_minimum_required(VERSION 3.20)
project(zlink_toolchain_consumer LANGUAGES CXX)

# Changed headers to use before those of the package, as system headers like them.
if(ZLINK_TOOLCHAIN_HEADERS)
  include_directories(BEFORE SYSTEM "${ZLINK_TOOLCHAIN_HEADERS}")
endif()

# Two parts of an application can each look the package up.
find_package(zlink_stream_connector_cpp CONFIG REQUIRED)
find_package(zlink_stream_connector_cpp CONFIG REQUIRED)
add_executable(connector_app connector.cpp)
target_link_libraries(connector_app PRIVATE
  zlink::stream_connector zlink::stream_connector_codecs)

add_executable(framework_app EXCLUDE_FROM_ALL framework.cpp)
if(ZLINK_TOOLCHAIN_FRAMEWORK)
  find_package(zlink_framework CONFIG REQUIRED)
  find_package(zlink_framework CONFIG REQUIRED)
  target_link_libraries(framework_app PRIVATE zlink::framework)
  add_executable(etcd_app etcd.cpp)
  target_link_libraries(etcd_app PRIVATE zlink::framework_locations_etcd)
endif()
