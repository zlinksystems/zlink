cmake_minimum_required(VERSION 3.24)
project(zlink_package_services LANGUAGES C CXX)

find_package(zlink_framework CONFIG REQUIRED)
# The application's own Protobuf, from the package manager. The Framework libraries hold
# another one inside; the order programs show that the two live in one process.
find_package(protobuf CONFIG REQUIRED)

add_library(orders_proto STATIC orders.proto)
target_link_libraries(orders_proto PUBLIC protobuf::libprotobuf)
target_include_directories(orders_proto PUBLIC "${CMAKE_CURRENT_BINARY_DIR}")
protobuf_generate(TARGET orders_proto)

add_executable(stream_server stream_server.cpp)
target_link_libraries(stream_server PRIVATE zlink::framework)
add_executable(order_server order_server.cpp)
target_link_libraries(order_server PRIVATE zlink::framework orders_proto)
add_executable(order_client order_client.cpp)
target_link_libraries(order_client PRIVATE zlink::framework orders_proto)

foreach(_target stream_server order_server order_client)
  target_compile_features(${_target} PRIVATE cxx_std_20)
  if(MSVC)
    target_compile_options(${_target} PRIVATE /bigobj /utf-8)
  endif()
  if(WIN32)
    add_custom_command(TARGET ${_target} POST_BUILD
      COMMAND "${CMAKE_COMMAND}" -E copy_if_different
        $<TARGET_RUNTIME_DLLS:${_target}> $<TARGET_FILE_DIR:${_target}>
      COMMAND_EXPAND_LISTS)
  endif()
endforeach()
