cmake_minimum_required(VERSION 3.20)
file(STRINGS "${CMAKE_CURRENT_LIST_DIR}/../VERSION" _zlink_framework_version_line)
list(LENGTH _zlink_framework_version_line _zlink_framework_version_line_count)
if(NOT _zlink_framework_version_line_count EQUAL 1
    OR NOT _zlink_framework_version_line MATCHES "^ZLINK_FRAMEWORK_VERSION=[0-9]+\\.[0-9]+\\.[0-9]+$")
  message(FATAL_ERROR "C++ Framework VERSION must contain one ZLINK_FRAMEWORK_VERSION=X.Y.Z line")
endif()

string(REPLACE "ZLINK_FRAMEWORK_VERSION=" "" _zlink_framework_version
  "${_zlink_framework_version_line}")
project(zlink_stream_connector_cpp VERSION ${_zlink_framework_version} LANGUAGES CXX)

include(GNUInstallDirs)
include(CMakePackageConfigHelpers)
find_package(Threads REQUIRED)

set(ZLINK_FRAMEWORK_CPP_DIR "${CMAKE_CURRENT_LIST_DIR}/..")
set(ZLINK_FRAMEWORK_CPP_REPO_ROOT "${ZLINK_FRAMEWORK_CPP_DIR}/../../..")
option(ZLINK_FRAMEWORK_CPP_USE_SYSTEM_BOOST "Use packaged Boost instead of the repository's vendored Boost" ON)
option(ZLINK_STREAM_CONNECTOR_BUILD_E2E_CLIENT "Build Stream Connector e2e client helpers" ON)
option(ZLINK_STREAM_CONNECTOR_BUILD_UNREAL "Build Unreal Stream Connector source adapter" ON)
option(ZLINK_STREAM_CONNECTOR_BUILD_GODOT "Build Godot Stream Connector source adapter" ON)
option(ZLINK_STREAM_CONNECTOR_BUILD_AXMOL "Build Axmol Stream Connector source adapter" ON)
option(ZLINK_STREAM_CONNECTOR_WITH_LZ4 "Enable Stream Connector LZ4 compression" ON)
option(ZLINK_STREAM_CONNECTOR_WITH_TLS "Enable Stream Connector TLS transport" ON)
option(ZLINK_STREAM_CONNECTOR_WITH_WEBSOCKET "Enable Stream Connector WebSocket transport" ON)
# The Core package ships the QUIC client, so a Framework build against that package enables QUIC.
# The connector has no macOS QUIC transport.
# A found path follows the current Core prefix; a path the user set stays.
foreach(_quic_input IN ITEMS LIBRARY RUNTIME)
  set(_quic_variable ZLINK_STREAM_CONNECTOR_QUIC_${_quic_input})
  if(NOT ${_quic_variable} OR "${${_quic_variable}}" STREQUAL "${_${_quic_variable}_FOUND}")
    unset(${_quic_variable} CACHE)
    if(ZLINK_FRAMEWORK_CPP_LOCAL_ZLINK_CORE_PREFIX AND NOT APPLE)
      if(_quic_input STREQUAL "LIBRARY")
        find_library(${_quic_variable} zlink_quic_client
          PATHS "${ZLINK_FRAMEWORK_CPP_LOCAL_ZLINK_CORE_PREFIX}/lib" NO_DEFAULT_PATH)
      elseif(WIN32)
        find_file(${_quic_variable} zlink_quic_client.dll
          PATHS "${ZLINK_FRAMEWORK_CPP_LOCAL_ZLINK_CORE_PREFIX}/bin" NO_DEFAULT_PATH)
      endif()
    endif()
    set(_${_quic_variable}_FOUND "${${_quic_variable}}" CACHE INTERNAL "Found QUIC client path")
  endif()
endforeach()
set(ZLINK_STREAM_CONNECTOR_QUIC_LIBRARY "" CACHE FILEPATH
  "Core QUIC client linker artifact (shared library or static archive)")
set(ZLINK_STREAM_CONNECTOR_QUIC_RUNTIME "" CACHE FILEPATH
  "Core QUIC client runtime (Windows DLL)")
set(_zlink_quic_default OFF)
if(ZLINK_STREAM_CONNECTOR_QUIC_LIBRARY)
  set(_zlink_quic_default ON)
endif()
option(ZLINK_STREAM_CONNECTOR_WITH_QUIC "Enable Stream Connector QUIC transport" ${_zlink_quic_default})

if(CMAKE_SOURCE_DIR STREQUAL CMAKE_CURRENT_SOURCE_DIR)
  include("${ZLINK_FRAMEWORK_CPP_DIR}/cmake/zlink-cpp-project-defaults.cmake")
  find_package(OpenSSL QUIET)
  include("${ZLINK_FRAMEWORK_CPP_DIR}/cmake/zlink-cpp-boost.cmake")
  include("${ZLINK_FRAMEWORK_CPP_DIR}/cmake/zlink-cpp-shared-library.cmake")
  function(zlink_framework_cpp_configure_msvc_target target_name)
    if(MSVC)
      target_compile_options(${target_name} PUBLIC /bigobj)
    endif()
  endfunction()
endif()

add_library(zlink_stream_connector ${ZLINK_FRAMEWORK_CPP_LIBRARY_TYPE}
  core/src/runtime/calls/zlink_stream_calls.cpp
  core/src/runtime/connector_runtime.cpp
  ${ZLINK_FRAMEWORK_CPP_DIR}/framework/src/runtime/codecs/json_profile_engine.cpp
  core/src/runtime/protocol/admission_queue_codec.cpp
  core/src/runtime/protocol/compression/lz4_compression_codec.cpp
  core/src/runtime/protocol/framing/frame_codec.cpp
  core/src/runtime/protocol/framing.cpp
  core/src/runtime/protocol/header_codec.cpp
  core/src/runtime/protocol/metadata_codec.cpp
  core/src/runtime/transport/stream_connection.cpp
  core/src/runtime/transport/stream_transport_factory.cpp
  core/src/runtime/transport/websocket_connection.cpp)
add_library(zlink::stream_connector ALIAS zlink_stream_connector)
set_target_properties(zlink_stream_connector PROPERTIES
  EXPORT_NAME stream_connector)
zlink_framework_cpp_configure_shared_library(zlink_stream_connector)
target_compile_features(zlink_stream_connector PUBLIC cxx_std_20)
zlink_framework_cpp_configure_msvc_target(zlink_stream_connector)
target_include_directories(zlink_stream_connector PUBLIC
  $<BUILD_INTERFACE:${CMAKE_CURRENT_LIST_DIR}/core/include>
  $<BUILD_INTERFACE:${ZLINK_FRAMEWORK_CPP_DIR}/common/include>
  $<INSTALL_INTERFACE:${CMAKE_INSTALL_INCLUDEDIR}>)
target_include_directories(zlink_stream_connector PRIVATE
  ${CMAKE_CURRENT_LIST_DIR}/core/src)
zlink_framework_cpp_add_boost_headers(zlink_stream_connector)
zlink_framework_cpp_add_asio_system_libraries(zlink_stream_connector)
target_link_libraries(zlink_stream_connector
  PUBLIC nlohmann_json::nlohmann_json
  PRIVATE Threads::Threads yyjson::yyjson)
if(ZLINK_STREAM_CONNECTOR_WITH_QUIC)
  if(NOT EXISTS "${ZLINK_STREAM_CONNECTOR_QUIC_LIBRARY}")
    message(FATAL_ERROR "Set ZLINK_STREAM_CONNECTOR_QUIC_LIBRARY to the Core QUIC client linker artifact")
  endif()
  # The Framework source archive has no core/, so prefer the files packaged with the library.
  get_filename_component(_quic_prefix "${ZLINK_STREAM_CONNECTOR_QUIC_LIBRARY}" DIRECTORY)
  get_filename_component(_quic_prefix "${_quic_prefix}" DIRECTORY)
  if(EXISTS "${_quic_prefix}/include/zlink_quic_client.h")
    set(_quic_client_dir "${_quic_prefix}/include")
    set(_quic_client_notice "${_quic_prefix}/share/licenses/zlink_quic_client/NOTICE")
  else()
    set(_quic_client_dir "${ZLINK_FRAMEWORK_CPP_REPO_ROOT}/core/quic-client")
    set(_quic_client_notice "${_quic_client_dir}/NOTICE")
  endif()
  target_sources(zlink_stream_connector PRIVATE core/src/runtime/transport/quic_connection.cpp)
  target_include_directories(zlink_stream_connector PRIVATE "${_quic_client_dir}")
  target_compile_definitions(zlink_stream_connector PRIVATE ZLINK_STREAM_CONNECTOR_WITH_QUIC)
  get_filename_component(_quic_library_name "${ZLINK_STREAM_CONNECTOR_QUIC_LIBRARY}" NAME)
  if(WIN32)
    target_compile_definitions(zlink_stream_connector PRIVATE ZLINK_STREAM_CONNECTOR_QUIC_DLL_IMPORT)
    set(_quic_runtime "${ZLINK_STREAM_CONNECTOR_QUIC_RUNTIME}")
    if(NOT _quic_runtime)
      get_filename_component(_quic_library_dir "${ZLINK_STREAM_CONNECTOR_QUIC_LIBRARY}" DIRECTORY)
      get_filename_component(_quic_library_stem "${ZLINK_STREAM_CONNECTOR_QUIC_LIBRARY}" NAME_WE)
      set(_quic_runtime "${_quic_library_dir}/${_quic_library_stem}.dll")
    endif()
    if(NOT EXISTS "${_quic_runtime}")
      message(FATAL_ERROR "Set ZLINK_STREAM_CONNECTOR_QUIC_RUNTIME to the Core QUIC client DLL")
    endif()
    set(ZLINK_STREAM_CONNECTOR_QUIC_RESOLVED_RUNTIME "${_quic_runtime}" CACHE INTERNAL
      "Resolved Core QUIC client DLL for packaging")
    set_property(TARGET zlink_stream_connector PROPERTY ZLINK_QUIC_RUNTIME "${_quic_runtime}")
    add_custom_command(TARGET zlink_stream_connector POST_BUILD
      COMMAND "${CMAKE_COMMAND}" -E copy_if_different "${_quic_runtime}"
        "$<TARGET_FILE_DIR:zlink_stream_connector>")
    install(FILES "${_quic_runtime}" DESTINATION "${CMAKE_INSTALL_BINDIR}" COMPONENT StreamConnector)
  elseif(ANDROID OR CMAKE_SYSTEM_NAME STREQUAL "Linux")
    # Use the shared symbol's implementation address for dladdr on ELF.
    set_target_properties(zlink_stream_connector PROPERTIES POSITION_INDEPENDENT_CODE ON)
    target_link_libraries(zlink_stream_connector PRIVATE ${CMAKE_DL_LIBS})
    if(ZLINK_FRAMEWORK_CPP_SHARED)
      # The shared connector uses the same $ORIGIN lookup in both trees.
      add_custom_command(TARGET zlink_stream_connector POST_BUILD
        COMMAND "${CMAKE_COMMAND}" -E copy_if_different "${ZLINK_STREAM_CONNECTOR_QUIC_LIBRARY}"
          "$<TARGET_FILE_DIR:zlink_stream_connector>")
    endif()
  elseif(NOT CMAKE_SYSTEM_NAME STREQUAL "iOS")
    message(FATAL_ERROR "QUIC connector packages support Windows, Linux, Android and iOS")
  endif()
  # The packaged iOS archive includes ngtcp2 and symbol-isolated OpenSSL.
  target_link_libraries(zlink_stream_connector PRIVATE
    "$<BUILD_INTERFACE:${ZLINK_STREAM_CONNECTOR_QUIC_LIBRARY}>"
    "$<INSTALL_INTERFACE:$<INSTALL_PREFIX>/${CMAKE_INSTALL_LIBDIR}/${_quic_library_name}>")
  install(FILES "${ZLINK_STREAM_CONNECTOR_QUIC_LIBRARY}"
    DESTINATION "${CMAKE_INSTALL_LIBDIR}" COMPONENT StreamConnector)
  install(FILES "${_quic_client_notice}"
    DESTINATION "${CMAKE_INSTALL_DATADIR}/licenses/zlink_quic_client" COMPONENT StreamConnector)
endif()
target_compile_definitions(zlink_stream_connector
  PRIVATE ZLINK_JSON_PROFILE_ENGINE_NS=connector_engine
  INTERFACE ZLINK_JSON_PROFILE_ENGINE_CONNECTOR)
if(ZLINK_STREAM_CONNECTOR_WITH_TLS AND OpenSSL_FOUND)
  target_compile_definitions(zlink_stream_connector PRIVATE
    ZLINK_STREAM_CONNECTOR_WITH_OPENSSL)
  target_link_libraries(zlink_stream_connector PRIVATE
    OpenSSL::SSL
    OpenSSL::Crypto)
  set(ZLINK_STREAM_CONNECTOR_EXPORT_OPENSSL_DEPENDENCY
    "find_dependency(OpenSSL)")
else()
  set(ZLINK_STREAM_CONNECTOR_EXPORT_OPENSSL_DEPENDENCY "")
endif()
if(ZLINK_STREAM_CONNECTOR_WITH_WEBSOCKET)
  target_compile_definitions(zlink_stream_connector PRIVATE
    ZLINK_STREAM_CONNECTOR_WITH_WEBSOCKET)
endif()
if(ZLINK_STREAM_CONNECTOR_WITH_LZ4)
  find_package(lz4 REQUIRED)
  target_link_libraries(zlink_stream_connector PRIVATE lz4::lz4)
  set(ZLINK_STREAM_CONNECTOR_EXPORT_LZ4_DEPENDENCY "find_dependency(lz4)")
endif()
target_compile_definitions(zlink_stream_connector PRIVATE
  $<$<BOOL:${ZLINK_STREAM_CONNECTOR_WITH_LZ4}>:ZLINK_STREAM_CONNECTOR_WITH_LZ4>)

add_library(zlink_stream_connector_codecs INTERFACE)
add_library(zlink::stream_connector_codecs ALIAS zlink_stream_connector_codecs)
set_target_properties(zlink_stream_connector_codecs PROPERTIES
  EXPORT_NAME stream_connector_codecs)
target_compile_features(zlink_stream_connector_codecs INTERFACE cxx_std_20)
target_include_directories(zlink_stream_connector_codecs INTERFACE
  $<BUILD_INTERFACE:${ZLINK_FRAMEWORK_CPP_DIR}/framework/include>
  $<BUILD_INTERFACE:${ZLINK_FRAMEWORK_CPP_DIR}/common/include>
  $<INSTALL_INTERFACE:${CMAKE_INSTALL_INCLUDEDIR}>)
target_link_libraries(zlink_stream_connector_codecs INTERFACE
  zlink::stream_connector
  nlohmann_json::nlohmann_json)

if(ZLINK_STREAM_CONNECTOR_BUILD_E2E_CLIENT)
  add_library(zlink_stream_e2e_client INTERFACE)
  add_library(zlink::stream_e2e_client ALIAS zlink_stream_e2e_client)
  set_target_properties(zlink_stream_e2e_client PROPERTIES
    EXPORT_NAME stream_e2e_client)
  target_compile_features(zlink_stream_e2e_client INTERFACE cxx_std_20)
  target_include_directories(zlink_stream_e2e_client INTERFACE
    $<BUILD_INTERFACE:${CMAKE_CURRENT_LIST_DIR}/e2e-client/include>
    $<INSTALL_INTERFACE:${CMAKE_INSTALL_INCLUDEDIR}>)
  target_link_libraries(zlink_stream_e2e_client INTERFACE
    zlink::stream_connector
    zlink::stream_connector_codecs)
endif()

add_library(zlink_stream_connector_throwing INTERFACE)
add_library(zlink::stream_connector_throwing ALIAS zlink_stream_connector_throwing)
set_target_properties(zlink_stream_connector_throwing PROPERTIES
  EXPORT_NAME stream_connector_throwing)
target_compile_features(zlink_stream_connector_throwing INTERFACE cxx_std_20)
target_include_directories(zlink_stream_connector_throwing INTERFACE
  $<BUILD_INTERFACE:${CMAKE_CURRENT_LIST_DIR}/throwing-adapter/include>
  $<INSTALL_INTERFACE:${CMAKE_INSTALL_INCLUDEDIR}>)
target_link_libraries(zlink_stream_connector_throwing INTERFACE
  zlink::stream_connector)

if(ZLINK_STREAM_CONNECTOR_BUILD_UNREAL)
  add_library(zlink_unreal_stream_connector STATIC
    engines/unreal/Source/ZLinkStreamConnector/Private/ZLinkStreamConnector.cpp)
  set_target_properties(zlink_unreal_stream_connector PROPERTIES
    EXPORT_NAME unreal_stream_connector)
  target_compile_features(zlink_unreal_stream_connector PUBLIC cxx_std_20)
  target_include_directories(zlink_unreal_stream_connector PUBLIC
    $<BUILD_INTERFACE:${CMAKE_CURRENT_LIST_DIR}/engines/unreal/Source/ZLinkStreamConnector/Public>
    $<INSTALL_INTERFACE:${CMAKE_INSTALL_INCLUDEDIR}/ZLinkStreamConnector>)
  target_link_libraries(zlink_unreal_stream_connector PRIVATE
    zlink::stream_connector
    zlink::stream_connector_codecs)
  zlink_framework_cpp_add_asio_system_libraries(zlink_unreal_stream_connector)
  if(ZLINK_STREAM_CONNECTOR_WITH_LZ4)
    target_link_libraries(zlink_unreal_stream_connector PRIVATE lz4::lz4)
  endif()
  target_compile_definitions(zlink_unreal_stream_connector PRIVATE
    $<$<BOOL:${ZLINK_STREAM_CONNECTOR_WITH_LZ4}>:ZLINK_UNREAL_STREAM_CONNECTOR_WITH_LZ4>)
endif()

if(ZLINK_STREAM_CONNECTOR_BUILD_GODOT)
  add_library(zlink_godot_stream_connector STATIC
    engines/godot/src/zlink_godot_stream_connector.cpp)
  target_compile_features(zlink_godot_stream_connector PUBLIC cxx_std_20)
  target_include_directories(zlink_godot_stream_connector PUBLIC
    $<BUILD_INTERFACE:${CMAKE_CURRENT_LIST_DIR}/engines/godot/include>)
  target_link_libraries(zlink_godot_stream_connector
    PUBLIC zlink::stream_connector
    PRIVATE zlink::stream_connector_codecs)
endif()

if(ZLINK_STREAM_CONNECTOR_BUILD_AXMOL)
  add_library(zlink_axmol_stream_connector STATIC
    engines/axmol/src/zlink_axmol_stream_connector.cpp)
  target_compile_features(zlink_axmol_stream_connector PUBLIC cxx_std_20)
  target_include_directories(zlink_axmol_stream_connector PUBLIC
    $<BUILD_INTERFACE:${CMAKE_CURRENT_LIST_DIR}/engines/axmol/include>)
  target_link_libraries(zlink_axmol_stream_connector
    PUBLIC zlink::stream_connector
    PRIVATE zlink::stream_connector_codecs)
endif()


install(TARGETS
  zlink_stream_connector
  zlink_stream_connector_codecs
  zlink_stream_connector_throwing
  EXPORT zlink_stream_connector_cppTargets
  COMPONENT StreamConnector)
zlink_framework_cpp_restrict_installed_static_archive(
  zlink_stream_connector StreamConnector)
if(TARGET zlink_unreal_stream_connector)
  install(TARGETS zlink_unreal_stream_connector
    EXPORT zlink_stream_connector_cppTargets COMPONENT StreamConnector)
endif()
if(ZLINK_STREAM_CONNECTOR_BUILD_E2E_CLIENT)
  install(TARGETS zlink_stream_e2e_client
    EXPORT zlink_stream_connector_cppTargets COMPONENT StreamConnector)
endif()
install(DIRECTORY core/include/ "${ZLINK_FRAMEWORK_CPP_DIR}/common/include/"
  DESTINATION ${CMAKE_INSTALL_INCLUDEDIR}
  COMPONENT StreamConnector FILES_MATCHING PATTERN "*.hpp")
install(FILES "${ZLINK_FRAMEWORK_CPP_DIR}/framework/include/zlink/framework/codecs/json_stream_connector.hpp"
  DESTINATION ${CMAKE_INSTALL_INCLUDEDIR}/zlink/framework/codecs
  COMPONENT StreamConnector)
if(ZLINK_STREAM_CONNECTOR_BUILD_E2E_CLIENT)
  install(FILES "${ZLINK_FRAMEWORK_CPP_DIR}/framework/include/zlink/framework/codecs/json_stream_e2e_client.hpp"
    DESTINATION ${CMAKE_INSTALL_INCLUDEDIR}/zlink/framework/codecs
    COMPONENT StreamConnector)
  install(DIRECTORY e2e-client/include/
    DESTINATION ${CMAKE_INSTALL_INCLUDEDIR}
    COMPONENT StreamConnector FILES_MATCHING PATTERN "*.hpp")
endif()
install(DIRECTORY throwing-adapter/include/
  DESTINATION ${CMAKE_INSTALL_INCLUDEDIR}
  COMPONENT StreamConnector FILES_MATCHING PATTERN "*.hpp")
if(TARGET zlink_unreal_stream_connector)
  install(DIRECTORY engines/unreal/Source/ZLinkStreamConnector/Public/
    DESTINATION ${CMAKE_INSTALL_INCLUDEDIR}/ZLinkStreamConnector
    COMPONENT StreamConnector FILES_MATCHING PATTERN "*.h" PATTERN "*.hpp")
endif()
install(EXPORT zlink_stream_connector_cppTargets
  NAMESPACE zlink::
  DESTINATION ${CMAKE_INSTALL_LIBDIR}/cmake/zlink_stream_connector_cpp
  COMPONENT StreamConnector)

set(ZLINK_STREAM_CONNECTOR_CONFIG_IMPLEMENTATION_DEPENDENCIES "")
if(NOT ZLINK_FRAMEWORK_CPP_SHARED)
  string(CONCAT ZLINK_STREAM_CONNECTOR_CONFIG_IMPLEMENTATION_DEPENDENCIES
    "find_dependency(yyjson CONFIG)\n"
    "${ZLINK_STREAM_CONNECTOR_EXPORT_OPENSSL_DEPENDENCY}\n"
    "set(_zlink_saved_module_path \"\${CMAKE_MODULE_PATH}\")\n"
    "list(APPEND CMAKE_MODULE_PATH \"\${CMAKE_CURRENT_LIST_DIR}\")\n"
    "${ZLINK_STREAM_CONNECTOR_EXPORT_LZ4_DEPENDENCY}\n"
    "set(CMAKE_MODULE_PATH \"\${_zlink_saved_module_path}\")\n"
    "unset(_zlink_saved_module_path)")
endif()
install(FILES "${ZLINK_FRAMEWORK_CPP_DIR}/cmake/Findlz4.cmake"
  DESTINATION ${CMAKE_INSTALL_LIBDIR}/cmake/zlink_stream_connector_cpp
  COMPONENT StreamConnector)
configure_package_config_file(
  "${ZLINK_FRAMEWORK_CPP_DIR}/cmake/zlink_stream_connector_cppConfig.cmake.in"
  "${CMAKE_CURRENT_BINARY_DIR}/zlink_stream_connector_cppConfig.cmake"
  INSTALL_DESTINATION ${CMAKE_INSTALL_LIBDIR}/cmake/zlink_stream_connector_cpp)
install(FILES "${CMAKE_CURRENT_BINARY_DIR}/zlink_stream_connector_cppConfig.cmake"
  DESTINATION ${CMAKE_INSTALL_LIBDIR}/cmake/zlink_stream_connector_cpp
  COMPONENT StreamConnector)
install(FILES "${ZLINK_FRAMEWORK_CPP_DIR}/http-client/LICENSE"
  DESTINATION "${CMAKE_INSTALL_DATADIR}/licenses/zlink_stream_connector_cpp"
  COMPONENT StreamConnector)

add_subdirectory(core)
add_subdirectory(e2e-client)

set(ZLINK_STREAM_CONNECTOR_QUIC_TEST_CORE_LIBRARY "" CACHE FILEPATH
  "S1 Core library for the standalone connector QUIC tests")
if(ZLINK_STREAM_CONNECTOR_WITH_QUIC AND
    ((TARGET zlink::cpp AND ZLINK_FRAMEWORK_CPP_BUILD_TESTS) OR
     ZLINK_STREAM_CONNECTOR_QUIC_TEST_CORE_LIBRARY))
  if(ZLINK_STREAM_CONNECTOR_QUIC_TEST_CORE_LIBRARY)
    enable_testing()
    set(_connector_quic_test_core "${ZLINK_STREAM_CONNECTOR_QUIC_TEST_CORE_LIBRARY}")
    set(_connector_quic_test_core_include "${ZLINK_FRAMEWORK_CPP_REPO_ROOT}/core/include")
  else()
    set(_connector_quic_test_core zlink::cpp)
  endif()
  add_executable(test_cpp_stream_connector_quic
    "${ZLINK_FRAMEWORK_CPP_DIR}/tests/Systems.Zlink.Stream.Connector.Tests/test_cpp_stream_connector_quic.cpp")
  target_include_directories(test_cpp_stream_connector_quic PRIVATE
    "${ZLINK_FRAMEWORK_CPP_DIR}/connector/core/src"
    "${ZLINK_FRAMEWORK_CPP_REPO_ROOT}/core/quic-client"
    ${_connector_quic_test_core_include})
  target_link_libraries(test_cpp_stream_connector_quic PRIVATE
    zlink::stream_connector "${_connector_quic_test_core}" Threads::Threads)
  if(WIN32)
    get_target_property(_connector_quic_runtime zlink_stream_connector ZLINK_QUIC_RUNTIME)
    add_custom_command(TARGET test_cpp_stream_connector_quic POST_BUILD
      COMMAND "${CMAKE_COMMAND}" -E copy_if_different "${_connector_quic_runtime}"
        "$<TARGET_FILE_DIR:test_cpp_stream_connector_quic>")
  endif()
  zlink_framework_cpp_add_boost_headers(test_cpp_stream_connector_quic)
  add_test(NAME test_cpp_stream_connector_quic_reason_mapping
    COMMAND test_cpp_stream_connector_quic reasons)
  add_test(NAME test_cpp_stream_connector_quic_unreliable_disconnected
    COMMAND test_cpp_stream_connector_quic unreliable-disconnected)
  set(_connector_quic_tests test_cpp_stream_connector_quic_reason_mapping
    test_cpp_stream_connector_quic_unreliable_disconnected)
  if(CMAKE_SYSTEM_NAME STREQUAL "Linux")
    add_executable(test_cpp_stream_connector_quic_busy
      "${ZLINK_FRAMEWORK_CPP_DIR}/tests/Systems.Zlink.Stream.Connector.Tests/test_cpp_stream_connector_quic_busy.cpp")
    target_include_directories(test_cpp_stream_connector_quic_busy PRIVATE
      "${ZLINK_FRAMEWORK_CPP_DIR}/connector/core/src"
      "${ZLINK_FRAMEWORK_CPP_REPO_ROOT}/core/quic-client"
      ${_connector_quic_test_core_include})
    zlink_framework_cpp_add_boost_headers(test_cpp_stream_connector_quic_busy)
    target_link_libraries(test_cpp_stream_connector_quic_busy PRIVATE
      zlink::stream_connector "${_connector_quic_test_core}" Threads::Threads)
    add_test(NAME test_cpp_stream_connector_quic_busy COMMAND test_cpp_stream_connector_quic_busy)
    list(APPEND _connector_quic_tests test_cpp_stream_connector_quic_busy)
  endif()
  if(WIN32 OR ANDROID OR CMAKE_SYSTEM_NAME STREQUAL "iOS")
    add_test(NAME test_cpp_stream_connector_quic_missing_pem
      COMMAND test_cpp_stream_connector_quic missing-pem)
    list(APPEND _connector_quic_tests test_cpp_stream_connector_quic_missing_pem)
  endif()
  include("${ZLINK_FRAMEWORK_CPP_DIR}/cmake/zlink-test-certificate.cmake")
  zlink_generate_test_certificate("${CMAKE_CURRENT_BINARY_DIR}/quic-test-certs"
    _connector_quic_test_cert _connector_quic_test_key)
  add_test(NAME test_cpp_stream_connector_quic_close_pending
    COMMAND test_cpp_stream_connector_quic close-pending "${_connector_quic_test_cert}")
  add_test(NAME test_cpp_stream_connector_quic_packet_round_trip
    COMMAND test_cpp_stream_connector_quic round-trip
      "${_connector_quic_test_cert}" "${_connector_quic_test_key}")
  set_tests_properties(test_cpp_stream_connector_quic_packet_round_trip PROPERTIES
    SKIP_RETURN_CODE 77)
  list(APPEND _connector_quic_tests test_cpp_stream_connector_quic_close_pending
    test_cpp_stream_connector_quic_packet_round_trip)
  if(ZLINK_STREAM_CONNECTOR_WITH_TLS AND OpenSSL_FOUND AND ZLINK_STREAM_CONNECTOR_WITH_WEBSOCKET)
    add_test(NAME test_cpp_stream_connector_udp_fallback_unanswered
      COMMAND test_cpp_stream_connector_quic fallback-unanswered
        "${_connector_quic_test_cert}" "${_connector_quic_test_key}")
    list(APPEND _connector_quic_tests test_cpp_stream_connector_udp_fallback_unanswered)
  endif()
  set_tests_properties(${_connector_quic_tests} PROPERTIES
    LABELS "contract;connector-contract;connector-transport" TIMEOUT 30)
endif()

if(ZLINK_FRAMEWORK_CPP_BUILD_TESTS)
  enable_testing()
  add_executable(test_connector_lifecycle tests/test_connector_lifecycle.cpp)
  target_compile_features(test_connector_lifecycle PRIVATE cxx_std_20)
  target_link_libraries(test_connector_lifecycle PRIVATE zlink::stream_connector Threads::Threads)
  zlink_framework_cpp_add_boost_headers(test_connector_lifecycle)
  set(_lifecycle_test_modes closed close_connect immediate_close_connect immediate_error_send refused timeout)
  if(ZLINK_HTTP_CLIENT_TEST_WITH_OPENSSL)
    target_compile_definitions(test_connector_lifecycle PRIVATE
      ZLINK_CONNECTOR_LIFECYCLE_TLS
      ZLINK_STREAM_CONNECTOR_TEST_CERT="${ZLINK_HTTP_CLIENT_TEST_CERT}"
      ZLINK_STREAM_CONNECTOR_TEST_KEY="${ZLINK_HTTP_CLIENT_TEST_KEY}")
    target_link_libraries(test_connector_lifecycle PRIVATE OpenSSL::SSL OpenSSL::Crypto)
    list(APPEND _lifecycle_test_modes tls)
  endif()
  foreach(_engine godot axmol unreal)
    if(TARGET zlink_${_engine}_stream_connector)
      string(TOUPPER "${_engine}" _engine_upper)
      target_compile_definitions(test_connector_lifecycle PRIVATE ZLINK_CONNECTOR_LIFECYCLE_${_engine_upper})
      target_link_libraries(test_connector_lifecycle PRIVATE zlink_${_engine}_stream_connector)
      list(APPEND _lifecycle_test_modes ${_engine})
    endif()
  endforeach()
  foreach(_mode IN LISTS _lifecycle_test_modes)
    add_test(NAME test_connector_lifecycle_${_mode}
      COMMAND test_connector_lifecycle ${_mode})
    set_tests_properties(test_connector_lifecycle_${_mode} PROPERTIES
      LABELS "contract;connector-contract;framework-contract" TIMEOUT 15)
  endforeach()
endif()

if(ZLINK_FRAMEWORK_CPP_BUILD_TESTS)
  add_executable(test_connector_protocol tests/test_connector_protocol.cpp)
  target_compile_features(test_connector_protocol PRIVATE cxx_std_20)
  target_link_libraries(test_connector_protocol PRIVATE zlink::stream_connector Threads::Threads)
  zlink_framework_cpp_add_boost_headers(test_connector_protocol)
  foreach(_mode named-response named-error valid-response valid-error)
    add_test(NAME test_connector_protocol_${_mode} COMMAND test_connector_protocol ${_mode})
    set_tests_properties(test_connector_protocol_${_mode} PROPERTIES
      LABELS "contract;connector-contract;framework-contract" TIMEOUT 15)
  endforeach()
endif()

if(ZLINK_FRAMEWORK_CPP_BUILD_TESTS)
  add_executable(test_connector_unreliable tests/test_connector_unreliable.cpp)
  target_compile_features(test_connector_unreliable PRIVATE cxx_std_20)
  target_include_directories(test_connector_unreliable PRIVATE ${CMAKE_CURRENT_LIST_DIR}/core/src)
  target_link_libraries(test_connector_unreliable PRIVATE zlink::stream_connector Threads::Threads)
  zlink_framework_cpp_add_boost_headers(test_connector_unreliable)
  if(EXISTS "${ZLINK_FRAMEWORK_CPP_REPO_ROOT}/core/src/runtime/sockets/stream/unreliable_channel_queue.hpp")
    target_include_directories(test_connector_unreliable PRIVATE "${ZLINK_FRAMEWORK_CPP_REPO_ROOT}/core/src")
    target_compile_definitions(test_connector_unreliable PRIVATE ZLINK_TEST_CORE_UNRELIABLE_LIMIT)
  endif()
  set(_unreliable_modes one-way actor tcp queue actor-wire send compression compression-first actor-send)
  if(ZLINK_STREAM_CONNECTOR_WITH_WEBSOCKET)
    target_compile_definitions(test_connector_unreliable PRIVATE ZLINK_CONNECTOR_UNRELIABLE_WS)
    list(APPEND _unreliable_modes ws)
  endif()
  if(ZLINK_STREAM_CONNECTOR_WITH_TLS AND OpenSSL_FOUND)
    include("${ZLINK_FRAMEWORK_CPP_DIR}/cmake/zlink-test-certificate.cmake")
    zlink_generate_test_certificate("${CMAKE_CURRENT_BINARY_DIR}/unreliable-test-certs"
      _unreliable_cert _unreliable_key)
    target_compile_definitions(test_connector_unreliable PRIVATE ZLINK_CONNECTOR_UNRELIABLE_TLS)
    target_link_libraries(test_connector_unreliable PRIVATE OpenSSL::SSL OpenSSL::Crypto)
    list(APPEND _unreliable_modes tls)
    if(ZLINK_STREAM_CONNECTOR_WITH_WEBSOCKET)
      list(APPEND _unreliable_modes wss)
    endif()
  endif()
  foreach(_mode IN LISTS _unreliable_modes)
    add_test(NAME test_connector_unreliable_${_mode} COMMAND test_connector_unreliable
      ${_mode} ${_unreliable_cert} ${_unreliable_key})
    set_tests_properties(test_connector_unreliable_${_mode} PROPERTIES
      LABELS "contract;connector-contract;framework-contract" TIMEOUT 15)
  endforeach()
endif()

if(ZLINK_FRAMEWORK_CPP_BUILD_TESTS)
  add_executable(test_connector_callback_failure tests/test_connector_callback_failure.cpp)
  target_compile_features(test_connector_callback_failure PRIVATE cxx_std_20)
  target_link_libraries(test_connector_callback_failure PRIVATE zlink::stream_connector Threads::Threads)
  add_test(NAME test_connector_callback_failure COMMAND test_connector_callback_failure)
  set_tests_properties(test_connector_callback_failure PROPERTIES
    LABELS "contract;connector-contract;framework-contract" TIMEOUT 15)
endif()

if(ZLINK_FRAMEWORK_CPP_BUILD_TESTS)
  add_executable(test_connector_error_surface tests/test_connector_error_surface.cpp)
  target_compile_features(test_connector_error_surface PRIVATE cxx_std_20)
  target_link_libraries(test_connector_error_surface PRIVATE
    zlink::stream_connector_throwing zlink::stream_e2e_client Threads::Threads)
  zlink_framework_cpp_add_boost_headers(test_connector_error_surface)
  foreach(_mode task-value task-void nested core-future e2e-future)
    add_test(NAME test_connector_error_surface_${_mode} COMMAND test_connector_error_surface ${_mode})
    set_tests_properties(test_connector_error_surface_${_mode} PROPERTIES
      LABELS "contract;connector-contract;framework-contract" TIMEOUT 15)
  endforeach()
endif()

if(ZLINK_FRAMEWORK_CPP_BUILD_TESTS)
  foreach(_test dispatch unreal_fifo wait_isolation wait_queue_race)
    add_executable(test_connector_${_test} tests/test_connector_${_test}.cpp)
    target_compile_features(test_connector_${_test} PRIVATE cxx_std_20)
    target_include_directories(test_connector_${_test} PRIVATE
      ${CMAKE_CURRENT_LIST_DIR}/core/src
      ${CMAKE_CURRENT_LIST_DIR}/engines/unreal/Source/ZLinkStreamConnector/Public)
    target_link_libraries(test_connector_${_test} PRIVATE zlink::stream_connector Threads::Threads)
    zlink_framework_cpp_add_boost_headers(test_connector_${_test})
  endforeach()
  target_sources(test_connector_dispatch PRIVATE
    ${ZLINK_FRAMEWORK_CPP_DIR}/tests/support/allocation_counter.cpp)
  foreach(_mode immediate manual close-handoff allocations)
    add_test(NAME test_connector_dispatch_${_mode} COMMAND test_connector_dispatch ${_mode})
    set_tests_properties(test_connector_dispatch_${_mode} PROPERTIES
      LABELS "contract;connector-contract;framework-contract" TIMEOUT 15)
  endforeach()
  foreach(_mode manual immediate)
    add_test(NAME test_connector_wait_isolation_${_mode}
      COMMAND test_connector_wait_isolation ${_mode})
    set_tests_properties(test_connector_wait_isolation_${_mode} PROPERTIES
      LABELS "contract;connector-contract;framework-contract" TIMEOUT 15)
  endforeach()
  foreach(_mode manual immediate)
    add_test(NAME test_connector_wait_queue_race_${_mode}
      COMMAND test_connector_wait_queue_race ${_mode})
    set_tests_properties(test_connector_wait_queue_race_${_mode} PROPERTIES
      LABELS "contract;connector-contract;framework-contract" TIMEOUT 15)
  endforeach()
  add_executable(test_connector_wait_close_predicate tests/test_connector_wait_close_predicate.cpp)
  target_compile_features(test_connector_wait_close_predicate PRIVATE cxx_std_20)
  target_include_directories(test_connector_wait_close_predicate PRIVATE
    ${CMAKE_CURRENT_LIST_DIR}/core/src)
  target_link_libraries(test_connector_wait_close_predicate PRIVATE
    zlink::stream_connector Threads::Threads)
  zlink_framework_cpp_add_boost_headers(test_connector_wait_close_predicate)
  foreach(_mode immediate manual)
    foreach(_order after-registration queued-before-registration)
      add_test(NAME test_connector_wait_close_predicate_${_mode}_${_order}
        COMMAND test_connector_wait_close_predicate ${_mode} ${_order})
      set_tests_properties(test_connector_wait_close_predicate_${_mode}_${_order} PROPERTIES
        LABELS "contract;connector-contract;framework-contract" TIMEOUT 15)
    endforeach()
  endforeach()
  add_test(NAME test_connector_unreal_fifo COMMAND test_connector_unreal_fifo)
  set_tests_properties(test_connector_unreal_fifo PROPERTIES
    LABELS "contract;connector-contract;framework-contract" TIMEOUT 15)
endif()

if(ZLINK_STREAM_CONNECTOR_WITH_QUIC AND ZLINK_FRAMEWORK_CPP_BUILD_TESTS)
  enable_testing()
  add_executable(test_connector_udp_fallback tests/test_connector_udp_fallback.cpp)
  target_compile_features(test_connector_udp_fallback PRIVATE cxx_std_20)
  target_include_directories(test_connector_udp_fallback PRIVATE
    "${CMAKE_CURRENT_LIST_DIR}/core/src"
    "${ZLINK_FRAMEWORK_CPP_REPO_ROOT}/core/quic-client")
  target_link_libraries(test_connector_udp_fallback PRIVATE zlink::stream_connector)
  zlink_framework_cpp_add_boost_headers(test_connector_udp_fallback)
  foreach(_scenario public_options forbidden immediate secure_race late close_failure memory authentication)
    add_test(NAME test_connector_udp_fallback_${_scenario}
      COMMAND test_connector_udp_fallback ${_scenario})
  endforeach()
endif()
