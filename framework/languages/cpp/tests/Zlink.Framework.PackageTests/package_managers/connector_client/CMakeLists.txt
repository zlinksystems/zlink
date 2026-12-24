cmake_minimum_required(VERSION 3.24)
project(zlink_package_connector_client LANGUAGES CXX)

# A client outside the mesh: only the connector package is installed when this is built.
find_package(zlink_stream_connector_cpp CONFIG REQUIRED)

add_executable(connector_client main.cpp)
target_link_libraries(connector_client PRIVATE zlink::stream_connector)
target_compile_features(connector_client PRIVATE cxx_std_20)
if(MSVC)
  target_compile_options(connector_client PRIVATE /bigobj /utf-8)
endif()
if(WIN32)
  add_custom_command(TARGET connector_client POST_BUILD
    COMMAND "${CMAKE_COMMAND}" -E copy_if_different
      $<TARGET_RUNTIME_DLLS:connector_client> $<TARGET_FILE_DIR:connector_client>
    COMMAND_EXPAND_LISTS)
endif()
