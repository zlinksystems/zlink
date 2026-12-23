find_package(OpenSSL REQUIRED)
add_library(zlink_framework_locations_postgresql ${ZLINK_FRAMEWORK_CPP_LIBRARY_TYPE}
  src/client.cpp src/location.cpp src/relocation.cpp)
add_library(zlink::framework_locations_postgresql ALIAS zlink_framework_locations_postgresql)
set_target_properties(zlink_framework_locations_postgresql PROPERTIES
  EXPORT_NAME framework_locations_postgresql)
zlink_framework_cpp_configure_shared_library(zlink_framework_locations_postgresql)
zlink_framework_cpp_configure_msvc_target(zlink_framework_locations_postgresql)
target_compile_features(zlink_framework_locations_postgresql PUBLIC cxx_std_20)
target_include_directories(zlink_framework_locations_postgresql
  PUBLIC
    $<BUILD_INTERFACE:${CMAKE_CURRENT_SOURCE_DIR}/include>
    $<INSTALL_INTERFACE:${CMAKE_INSTALL_INCLUDEDIR}>
  PRIVATE "${ZLINK_FRAMEWORK_CPP_DIR}/framework/src"
          "${ZLINK_FRAMEWORK_CPP_WIRE_DIR}/generated/cpp"
          "$<TARGET_PROPERTY:zlink_framework_service_wire_proto,INTERFACE_INCLUDE_DIRECTORIES>")
# runtime/locations/location_store_write.hpp includes the generated service wire validator (#66).
add_dependencies(zlink_framework_locations_postgresql zlink_framework_service_wire_proto)
target_link_libraries(zlink_framework_locations_postgresql
  PUBLIC zlink::framework_provider_abstractions
  PRIVATE PostgreSQL::PostgreSQL OpenSSL::Crypto Threads::Threads protobuf::libprotobuf)
if(WIN32)
  target_link_libraries(zlink_framework_locations_postgresql PRIVATE ws2_32)
endif()
