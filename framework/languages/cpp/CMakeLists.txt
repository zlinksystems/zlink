cmake_minimum_required(VERSION 3.20)
project(zlink_framework_cpp VERSION 0.36.0 LANGUAGES C CXX)
add_compile_definitions($<$<CONFIG:Debug>:ZLINK_FRAMEWORK_DEBUG_WAIT_GUARD>)
set(ZLINK_FRAMEWORK_CPP_DIR "${CMAKE_CURRENT_LIST_DIR}")
# CTest also covers provisioning. Keep the application budgets intact.
set(_container_limit_file "${CMAKE_CURRENT_LIST_DIR}/../../../scripts/container-setup-seconds")
set(_container_setup_budget 0)
if(EXISTS "${_container_limit_file}")
  file(STRINGS "${_container_limit_file}" _container_seconds LIMIT_COUNT 1)
  math(EXPR _container_setup_budget "2 * ${_container_seconds}") # create and start
endif()
# Reject an installable instrumented build before the defaults fetch any dependency.
option(ZLINK_FRAMEWORK_CPP_TEST_PROBES "Enable creation probes for C++ framework tests (not installable)" OFF)
option(ZLINK_FRAMEWORK_CPP_INSTALL_FRAMEWORK "Install C++ framework and HTTP client package artifacts" ON)
if(ZLINK_FRAMEWORK_CPP_TEST_PROBES AND ZLINK_FRAMEWORK_CPP_INSTALL_FRAMEWORK)
  message(FATAL_ERROR
    "ZLINK_FRAMEWORK_CPP_TEST_PROBES requires ZLINK_FRAMEWORK_CPP_INSTALL_FRAMEWORK=OFF")
endif()
set(ZLINK_FRAMEWORK_CPP_BATCH_KB 0 CACHE STRING
  "Compile sources of up to this many KB together (cmake/zlink-cpp-batches.cmake); 0 compiles each alone")
if(NOT ZLINK_FRAMEWORK_CPP_BATCH_KB MATCHES "^[0-9]+$")
  message(FATAL_ERROR
    "ZLINK_FRAMEWORK_CPP_BATCH_KB is a number of KB, 0 for no batches, not '${ZLINK_FRAMEWORK_CPP_BATCH_KB}'")
endif()
# Packages keep one object per source.
if(ZLINK_FRAMEWORK_CPP_BATCH_KB GREATER 0 AND ZLINK_FRAMEWORK_CPP_INSTALL_FRAMEWORK)
  message(FATAL_ERROR
    "ZLINK_FRAMEWORK_CPP_BATCH_KB requires ZLINK_FRAMEWORK_CPP_INSTALL_FRAMEWORK=OFF")
endif()
include("${ZLINK_FRAMEWORK_CPP_DIR}/cmake/zlink-cpp-project-defaults.cmake")

# IDE project trees (Visual Studio, Xcode): group targets into solution
# folders via the FOLDER target property instead of leaving them flat.
set_property(GLOBAL PROPERTY USE_FOLDERS ON)

if(CMAKE_CXX_COMPILER_ID MATCHES "GNU|Clang")
  if(UNIX AND NOT APPLE AND NOT ZLINK_FRAMEWORK_CPP_SHARED)
    add_link_options($<$<LINK_LANGUAGE:CXX>:-Wl,--exclude-libs,ALL>)
  endif()
  if(UNIX AND NOT APPLE AND NOT ZLINK_FRAMEWORK_CPP_SHARED
      AND EXISTS "${CMAKE_CURRENT_LIST_DIR}/cmake/hide-executable-symbols.map")
    add_link_options(
      $<$<LINK_LANGUAGE:CXX>:-Wl,--export-dynamic>
      $<$<LINK_LANGUAGE:CXX>:-Wl,--version-script=${CMAKE_CURRENT_LIST_DIR}/cmake/hide-executable-symbols.map>)
  endif()
endif()

include(GNUInstallDirs)
include(CMakePackageConfigHelpers)
find_package(Threads REQUIRED)

option(ZLINK_FRAMEWORK_CPP_USE_BINDINGS_SOURCE "Build bindings/cpp from the workspace (explicit opt-in)" OFF)
option(ZLINK_FRAMEWORK_CPP_BUILD_TESTS "Build C++ framework tests" ON)
set(ZLINK_FRAMEWORK_CPP_ONLY_TESTS "" CACHE STRING
  "Regular expression of the tests that the target zlink_cpp_picked_tests builds (cmake/zlink-cpp-test-programs.cmake)")
if(NOT "${ZLINK_FRAMEWORK_CPP_ONLY_TESTS}" STREQUAL "" AND NOT ZLINK_FRAMEWORK_CPP_BUILD_TESTS)
  message(FATAL_ERROR "ZLINK_FRAMEWORK_CPP_ONLY_TESTS requires ZLINK_FRAMEWORK_CPP_BUILD_TESTS=ON")
endif()
option(ZLINK_FRAMEWORK_CPP_WITH_ETCD "Build the etcd location store extension (requires gRPC)" OFF)
option(ZLINK_FRAMEWORK_CPP_WITH_POSTGRESQL "Build the PostgreSQL location store extension (requires libpq)" OFF)
option(ZLINK_FRAMEWORK_CPP_BUILD_FOUNDATION_TESTS "Build isolated C++ service foundation tests" ON)
option(ZLINK_FRAMEWORK_CPP_BUILD_SAMPLES "Build C++ framework samples (opt-in; samples/sample-build-common.sh enables it for each samples/<Sample>/run_sample.sh)" OFF)
option(ZLINK_FRAMEWORK_CPP_BUILD_CROSS_LANGUAGE "Build the C++ cross-language e2e host" ON)
if(ZLINK_FRAMEWORK_CPP_CONAN_PROTOBUF)
  set_property(DIRECTORY APPEND PROPERTY CMAKE_CONFIGURE_DEPENDS
    "${ZLINK_FRAMEWORK_CPP_CONAN_PROTOBUF}")
  file(READ "${ZLINK_FRAMEWORK_CPP_CONAN_PROTOBUF}" _zlink_conan_protobuf)
  string(JSON _zlink_protoc GET "${_zlink_conan_protobuf}" protoc)
  string(JSON _zlink_protobuf_version GET "${_zlink_conan_protobuf}" version)
  get_filename_component(protobuf_DIR "${ZLINK_FRAMEWORK_CPP_CONAN_PROTOBUF}" DIRECTORY)
  # The Conan CONFIG uses its PATH search only if protobuf::protoc is undefined.
  add_executable(protobuf::protoc IMPORTED)
  set_property(TARGET protobuf::protoc PROPERTY IMPORTED_LOCATION "${_zlink_protoc}")
  find_package(protobuf "${_zlink_protobuf_version}" EXACT CONFIG REQUIRED
    PATHS "${protobuf_DIR}" NO_DEFAULT_PATH)
else()
  find_package(protobuf CONFIG QUIET)
  if(NOT protobuf_FOUND)
    find_package(Protobuf MODULE REQUIRED)
  endif()
endif()
option(ZLINK_FRAMEWORK_CPP_STAGE_STANDALONE_DEPENDENCIES
  "Stage Core and the C++ binding in a standalone Framework install" ON)
option(ZLINK_FRAMEWORK_CPP_STREAM_WITH_LZ4 "Enable C++ framework STREAM LZ4 compression" ON)
find_package(opentelemetry-cpp CONFIG REQUIRED COMPONENTS api)
option(ZLINK_FRAMEWORK_CPP_ENABLE_COVERAGE "Enable C++ framework gcov coverage instrumentation" OFF)
option(ZLINK_FRAMEWORK_CPP_REQUIRE_HTTP_PERF_REPORT
  "Register the external HTTP performance comparison as a required CTest gate" OFF)
set(ZLINK_FRAMEWORK_CPP_COVERAGE_THRESHOLD 80 CACHE STRING
  "Minimum C++ framework runtime line coverage percentage")

# framework/include headers include <zlink/json_profile.hpp>; every target built here sees it.
include_directories(${ZLINK_FRAMEWORK_CPP_DIR}/common/include)
set(ZLINK_FRAMEWORK_CPP_REPO_ROOT "${ZLINK_FRAMEWORK_CPP_DIR}/../../.." CACHE PATH
  "Path to the zlink repository root")
set(ZLINK_FRAMEWORK_CPP_RUNTIME_DIR "" CACHE PATH
  "Shared runtime inputs: wire, conformance, protocol (empty: detect from the source layout)")
# Release staging places the shared runtime inputs next to this CMake project.
# The layout also sets the Boost default; an explicit runtime directory moves only the runtime inputs.
if(EXISTS "${ZLINK_FRAMEWORK_CPP_REPO_ROOT}/framework/wire.lock")
  set(_zlink_default_runtime_dir "${ZLINK_FRAMEWORK_CPP_REPO_ROOT}/framework/runtime")
  set(_zlink_use_system_boost OFF)
else()
  set(_zlink_default_runtime_dir "${ZLINK_FRAMEWORK_CPP_DIR}/runtime")
  set(_zlink_use_system_boost ON)
endif()
if(NOT ZLINK_FRAMEWORK_CPP_RUNTIME_DIR)
  set(ZLINK_FRAMEWORK_CPP_RUNTIME_DIR "${_zlink_default_runtime_dir}")
endif()
# zlink-wire output (bash scripts/wire/fetch-wire.sh); every wire path below derives from this.
set(ZLINK_FRAMEWORK_CPP_WIRE_DIR "${ZLINK_FRAMEWORK_CPP_RUNTIME_DIR}/wire")
set(ZLINK_FRAMEWORK_CPP_SERVICE_WIRE_VALIDATOR_DIR
  "${ZLINK_FRAMEWORK_CPP_WIRE_DIR}/generated/validators/cpp")
if(NOT EXISTS "${ZLINK_FRAMEWORK_CPP_WIRE_DIR}/schema/service-wire-v1.proto"
    OR NOT EXISTS "${ZLINK_FRAMEWORK_CPP_WIRE_DIR}/generated/validators/cpp/service_wire_validator.generated.hpp"
    OR NOT EXISTS "${ZLINK_FRAMEWORK_CPP_WIRE_DIR}/generated/validators/cpp/service_wire_validator.generated.cpp"
    OR NOT EXISTS "${ZLINK_FRAMEWORK_CPP_WIRE_DIR}/generated/cpp/service_wire_constants.hpp")
  message(FATAL_ERROR "Missing generated wire headers; run scripts/wire/fetch-wire.sh or build the C++ source archive with scripts/package-source.py")
endif()
# framework/src headers include <service_wire_constants.hpp>; every target built here sees it.
include_directories(${ZLINK_FRAMEWORK_CPP_WIRE_DIR}/generated/cpp)
option(ZLINK_FRAMEWORK_CPP_USE_SYSTEM_BOOST
  "Use packaged Boost instead of the repository's vendored Boost" ${_zlink_use_system_boost})
set(ZLINK_FRAMEWORK_CPP_LOCAL_PACKAGE_ROOT "$ENV{ZLINK_LOCAL_PACKAGE_ROOT}" CACHE PATH
  "Root directory containing local package outputs")
set(ZLINK_FRAMEWORK_CPP_ZLINK_CPP_VERSION "1.34.5" CACHE STRING
  "Exact local zlink_cpp package version consumed by the C++ framework")
set(ZLINK_FRAMEWORK_CPP_ZLINK_CORE_VERSION "1.34.5" CACHE STRING
  "Exact local zlink Core package version embedded by zlink_cpp")
# The binding and Core package prefixes have three sources, in this order: the
# two ZLINK_FRAMEWORK_CPP_LOCAL_ZLINK_*_PREFIX options, the repository's local
# package outputs under .artifacts when this tree is a checkout that has them,
# and otherwise wherever find_package() locates the packages (CMAKE_PREFIX_PATH,
# a vcpkg toolchain). A release archive built outside the repository takes the
# third route with no option at all.
if(NOT ZLINK_FRAMEWORK_CPP_LOCAL_PACKAGE_ROOT)
  if(WIN32 AND EXISTS "${ZLINK_FRAMEWORK_CPP_REPO_ROOT}/.artifacts/windows/install/zlink-cpp/${ZLINK_FRAMEWORK_CPP_ZLINK_CPP_VERSION}")
    set(ZLINK_FRAMEWORK_CPP_LOCAL_PACKAGE_ROOT
      "${ZLINK_FRAMEWORK_CPP_REPO_ROOT}/.artifacts/windows")
  elseif(EXISTS "${ZLINK_FRAMEWORK_CPP_REPO_ROOT}/.artifacts/wsl/install/zlink-cpp/${ZLINK_FRAMEWORK_CPP_ZLINK_CPP_VERSION}")
    set(ZLINK_FRAMEWORK_CPP_LOCAL_PACKAGE_ROOT
      "${ZLINK_FRAMEWORK_CPP_REPO_ROOT}/.artifacts/wsl")
  endif()
endif()
if(ZLINK_FRAMEWORK_CPP_LOCAL_PACKAGE_ROOT)
  set(_zlink_default_cpp_prefix
    "${ZLINK_FRAMEWORK_CPP_LOCAL_PACKAGE_ROOT}/install/zlink-cpp/${ZLINK_FRAMEWORK_CPP_ZLINK_CPP_VERSION}")
  set(_zlink_default_core_prefix
    "${ZLINK_FRAMEWORK_CPP_LOCAL_PACKAGE_ROOT}/install/zlink-core/${ZLINK_FRAMEWORK_CPP_ZLINK_CORE_VERSION}")
else()
  set(_zlink_default_cpp_prefix "")
  set(_zlink_default_core_prefix "")
endif()
set(ZLINK_FRAMEWORK_CPP_LOCAL_ZLINK_CPP_PREFIX "${_zlink_default_cpp_prefix}" CACHE PATH
  "Local zlink_cpp package install prefix (empty: wherever find_package locates it)")
set(ZLINK_FRAMEWORK_CPP_LOCAL_ZLINK_CORE_PREFIX "${_zlink_default_core_prefix}" CACHE PATH
  "Local zlink Core package install prefix used by zlink_cpp (empty: wherever find_package locates it)")
if(NOT TARGET zlink::cpp)
  foreach(_zlink_prefix IN ITEMS
      "${ZLINK_FRAMEWORK_CPP_LOCAL_ZLINK_CORE_PREFIX}"
      "${ZLINK_FRAMEWORK_CPP_LOCAL_ZLINK_CPP_PREFIX}")
    if(_zlink_prefix)
      list(PREPEND CMAKE_PREFIX_PATH "${_zlink_prefix}")
    endif()
  endforeach()
  if(ZLINK_FRAMEWORK_CPP_USE_BINDINGS_SOURCE)
    if(NOT EXISTS "${ZLINK_FRAMEWORK_CPP_REPO_ROOT}/bindings/cpp/CMakeLists.txt")
      message(FATAL_ERROR "Bindings source mode requires a zlink repository checkout")
    endif()
    set(ZLINK_CPP_CORE_PACKAGE_PREFIX "${ZLINK_FRAMEWORK_CPP_LOCAL_ZLINK_CORE_PREFIX}" CACHE PATH
      "Core package used by the workspace binding")
    # The binding resolves Core in its subdirectory, while framework test
    # registration references the resulting imported target from this directory.
    set(CMAKE_FIND_PACKAGE_TARGETS_GLOBAL TRUE)
    add_subdirectory("${ZLINK_FRAMEWORK_CPP_REPO_ROOT}/bindings/cpp"
      "${CMAKE_CURRENT_BINARY_DIR}/bindings-cpp")
    unset(CMAKE_FIND_PACKAGE_TARGETS_GLOBAL)
  else()
    find_package(zlink_cpp ${ZLINK_FRAMEWORK_CPP_ZLINK_CPP_VERSION} EXACT CONFIG REQUIRED)
  endif()
endif()
# A package config lives at <prefix>/lib/cmake/<name> (archive installs) or
# <prefix>/share/<name> (vcpkg); either way the prefix is what remains.
function(zlink_framework_cpp_prefix_from_config_dir out_var config_dir)
  get_filename_component(_zlink_parent "${config_dir}" DIRECTORY)
  get_filename_component(_zlink_parent_name "${_zlink_parent}" NAME)
  if(_zlink_parent_name STREQUAL "cmake")
    get_filename_component(_zlink_parent "${_zlink_parent}" DIRECTORY)
  endif()
  get_filename_component(_zlink_prefix "${_zlink_parent}" DIRECTORY)
  set(${out_var} "${_zlink_prefix}" PARENT_SCOPE)
endfunction()
if(NOT ZLINK_FRAMEWORK_CPP_LOCAL_ZLINK_CPP_PREFIX AND zlink_cpp_DIR)
  zlink_framework_cpp_prefix_from_config_dir(_zlink_found_cpp_prefix "${zlink_cpp_DIR}")
  set(ZLINK_FRAMEWORK_CPP_LOCAL_ZLINK_CPP_PREFIX "${_zlink_found_cpp_prefix}" CACHE PATH
    "Local zlink_cpp package install prefix (found by find_package)" FORCE)
endif()
if(NOT ZLINK_FRAMEWORK_CPP_LOCAL_ZLINK_CORE_PREFIX AND zlink_DIR)
  zlink_framework_cpp_prefix_from_config_dir(_zlink_found_core_prefix "${zlink_DIR}")
  set(ZLINK_FRAMEWORK_CPP_LOCAL_ZLINK_CORE_PREFIX "${_zlink_found_core_prefix}" CACHE PATH
    "Local zlink Core package install prefix used by zlink_cpp (found by find_package)" FORCE)
endif()
if(WIN32)
  set(ZLINK_FRAMEWORK_CPP_NATIVE_RUNTIME
    "${ZLINK_FRAMEWORK_CPP_LOCAL_ZLINK_CORE_PREFIX}/bin/zlink.dll")
  set(ZLINK_FRAMEWORK_CPP_NATIVE_STATIC_RUNTIME
    "${ZLINK_FRAMEWORK_CPP_LOCAL_ZLINK_CORE_PREFIX}/lib/zlink.lib")
elseif(CMAKE_SYSTEM_NAME STREQUAL "Darwin")
  set(ZLINK_FRAMEWORK_CPP_NATIVE_RUNTIME
    "${ZLINK_FRAMEWORK_CPP_LOCAL_ZLINK_CORE_PREFIX}/lib/libzlink.dylib")
  set(ZLINK_FRAMEWORK_CPP_NATIVE_STATIC_RUNTIME
    "${ZLINK_FRAMEWORK_CPP_LOCAL_ZLINK_CORE_PREFIX}/lib/libzlink.a")
else()
  set(ZLINK_FRAMEWORK_CPP_NATIVE_RUNTIME
    "${ZLINK_FRAMEWORK_CPP_LOCAL_ZLINK_CORE_PREFIX}/lib/libzlink.so")
  set(ZLINK_FRAMEWORK_CPP_NATIVE_STATIC_RUNTIME
    "${ZLINK_FRAMEWORK_CPP_LOCAL_ZLINK_CORE_PREFIX}/lib/libzlink.a")
endif()
# Linux and macOS link the Core runtime with an RPATH, so a binary this build
# produces resolves libzlink wherever it runs from. Windows has no RPATH: the
# loader looks next to the image and on PATH. vcpkg's app-local deployment
# already puts every vcpkg dependency next to each built executable, but Core's
# zlink.dll comes from the local package prefix instead, so nothing staged it.
# The only Windows path that worked was CTest, which prepends the Core prefix to
# PATH for the tests it launches; a sample started by its own run_sample.ps1 died
# with STATUS_DLL_NOT_FOUND before main, leaving an empty role log and a
# readiness timeout. Stage the runtime into the executable output directory so
# the build tree is self-contained however a binary in it is started.
if(WIN32 AND EXISTS "${ZLINK_FRAMEWORK_CPP_NATIVE_RUNTIME}")
  get_property(ZLINK_FRAMEWORK_CPP_MULTI_CONFIG GLOBAL PROPERTY GENERATOR_IS_MULTI_CONFIG)
  if(ZLINK_FRAMEWORK_CPP_MULTI_CONFIG)
    set(ZLINK_FRAMEWORK_CPP_NATIVE_RUNTIME_STAGE_DIR "${CMAKE_BINARY_DIR}/$<CONFIG>")
  else()
    set(ZLINK_FRAMEWORK_CPP_NATIVE_RUNTIME_STAGE_DIR "${CMAKE_BINARY_DIR}")
  endif()
  add_custom_target(zlink_framework_cpp_stage_native_runtime ALL
    COMMAND "${CMAKE_COMMAND}" -E make_directory
      "${ZLINK_FRAMEWORK_CPP_NATIVE_RUNTIME_STAGE_DIR}"
    COMMAND "${CMAKE_COMMAND}" -E copy_if_different
      "${ZLINK_FRAMEWORK_CPP_NATIVE_RUNTIME}"
      "${ZLINK_FRAMEWORK_CPP_NATIVE_RUNTIME_STAGE_DIR}"
    COMMENT "Staging the Core runtime next to the build tree executables"
    VERBATIM)
  # vcpkg's step after each link reads the DLLs next to the executable and fails on one that is still
  # being written. So this target is the only other writer there, and whatever links Core waits for it.
  get_target_property(_zlink_cpp_target zlink::cpp ALIASED_TARGET)
  if(NOT _zlink_cpp_target)
    set(_zlink_cpp_target zlink::cpp)
  endif()
  add_dependencies(${_zlink_cpp_target} zlink_framework_cpp_stage_native_runtime)
  unset(_zlink_cpp_target)
endif()


set(ZLINK_FRAMEWORK_CPP_M6A_RUNTIME_SOURCES
  framework/src/runtime/backend/raw_dealer_port.cpp
  framework/src/runtime/backend/raw_route_port.cpp
  framework/src/runtime/foundation/operation_registry.cpp
  framework/src/runtime/dispatch/coroutine_executor.cpp
  framework/src/runtime/dispatch/offload_executor.cpp
  framework/src/runtime/execution/actor_execution_context.cpp
  framework/src/runtime/execution/state_lane.cpp
  framework/src/runtime/messaging/call_facade_runtime.cpp
  framework/src/runtime/messaging/logical_multicast_runtime.cpp
  framework/src/runtime/diagnostics/diagnostic_event_sink.cpp
  framework/src/runtime/diagnostics/process_telemetry_delivery.cpp
  framework/src/runtime/diagnostics/runtime_observation.cpp
  framework/src/runtime/diagnostics/logging.cpp
  framework/src/runtime/diagnostics/monitoring_runtime.cpp
  framework/src/runtime/protocol/actor_join_recovery_codec.cpp
  framework/src/runtime/protocol/service_wire_codec.cpp
  framework/src/runtime/protocol/operation_id_sequence.cpp
  framework/src/runtime/mesh/mesh_metadata_codec.cpp
  framework/src/runtime/protocol/relocation_envelope_codec.cpp
  framework/src/runtime/mesh/raw_mesh_node_receive.cpp
  framework/src/runtime/mesh/raw_mesh_node_peers.cpp
  framework/src/runtime/mesh/raw_mesh_node_owner.cpp
  framework/src/runtime/mesh/raw_mesh_node_multicast.cpp
  framework/src/runtime/mesh/raw_mesh_node_replies.cpp
  framework/src/runtime/mesh/service_liveness_registry.cpp
  framework/src/runtime/mesh/service_mailbox.cpp
  framework/src/runtime/mesh/service_topology_registry.cpp
  framework/src/runtime/locations/relocation_completion_store.cpp
  framework/src/runtime/locations/location_store_format.cpp
  framework/src/runtime/locations/execution_right.cpp
  framework/src/runtime/locations/peer_owner_tracker.cpp
  framework/src/runtime/locations/store_observation.cpp
  framework/src/runtime/locations/location_runtime.cpp
  framework/src/runtime/locations/location_runtime_resolvers.cpp
  framework/src/runtime/locations/provider_location_repository.cpp
  framework/src/runtime/locations/provider_location_repository_aggregate.cpp
  framework/src/runtime/locations/service_descriptor_registry.cpp
  framework/src/runtime/fanout/raw_fanout_owner.cpp
  framework/src/runtime/fanout/fanout_subscription.cpp
  framework/src/runtime/fanout/fanout_location_runtime.cpp
  framework/src/runtime/client_server/client_server_reply_queue.cpp
  framework/src/runtime/client_server/raw_client_server_owner.cpp
  framework/src/runtime/client_server/server_owner_registry.cpp
  framework/src/runtime/client_server/client_server_location_runtime.cpp
  framework/src/runtime/client_server/client_server_location_runtime_dispatch.cpp
  framework/src/runtime/client_server/client_server_location_runtime_worker.cpp
  framework/src/runtime/channels/channel_reply_writer.cpp
  framework/src/runtime/messaging/client_call_codec.cpp
  framework/src/runtime/messaging/envelope_codec.cpp
  framework/src/runtime/messaging/request_completion_reply_status.cpp
  framework/src/runtime/messaging/request_failure_mapper.cpp
  framework/src/runtime/codecs/serializer.cpp
  framework/src/runtime/diagnostics/flow_context.cpp)

set(ZLINK_FRAMEWORK_CPP_M6B_RUNTIME_SOURCES
  framework/src/runtime/stateful/public_host_runtime.cpp
  framework/src/runtime/stateful/public_host_runtime_authority.cpp
  framework/src/runtime/stateful/public_host_runtime_authority_spot_close.cpp
  framework/src/runtime/stateful/public_host_runtime_authority_activation.cpp
  framework/src/runtime/stateful/public_host_runtime_authority_batch.cpp
  framework/src/runtime/stateful/public_host_runtime_authority_recovery.cpp
  framework/src/runtime/stateful/public_host_runtime_messaging.cpp
  framework/src/runtime/stateful/public_host_runtime_relocation.cpp
  framework/src/runtime/stateful/public_host_runtime_relocation_records.cpp
  framework/src/runtime/stateful/public_host_runtime_relocation_target_authority.cpp
  framework/src/runtime/stateful/public_host_runtime_relocation_restore.cpp
  framework/src/runtime/stateful/public_host_runtime_relocation_finish.cpp
  framework/src/runtime/stateful/public_host_runtime_relocation_finalize.cpp
  framework/src/runtime/stateful/public_host_runtime_relocation_assembly.cpp
  framework/src/runtime/stateful/raw_stateful_dispatch.cpp
  framework/src/runtime/stateful/stateful_object_runtime.cpp
  framework/src/runtime/stateful/stateful_object_runtime_relocation.cpp
  framework/src/runtime/stateful/stream_session_registry.cpp)

set(ZLINK_FRAMEWORK_CPP_M6C_RUNTIME_SOURCES
  framework/src/runtime/stateful/maintenance_runtime.cpp)

# The M6 runtime sources are compiled exactly once, into object libraries.
# Both the m6* stepping-stone archives and zlink_framework consume the same
# objects, which halves the compile count for these files without changing
# archive contents, link order, or the installed export set (zlink_framework
# stays the only exported target).
function(zlink_framework_cpp_configure_msvc_target target_name)
  if(MSVC)
    target_compile_options(${target_name} PUBLIC /bigobj)
  endif()
endfunction()

if(APPLE)
  # Xcode 16.4's libc++ keeps C++20 stop_token behind this switch. Apply it
  # before creating the object libraries and export it to consumers.
  add_compile_options(-fexperimental-library)
  add_link_options(-fexperimental-library)
endif()

include("${ZLINK_FRAMEWORK_CPP_DIR}/cmake/zlink-cpp-shared-library.cmake")
if(ZLINK_FRAMEWORK_CPP_BATCH_KB GREATER 0)
  include("${ZLINK_FRAMEWORK_CPP_DIR}/cmake/zlink-cpp-batches.cmake")
endif()

add_library(zlink_framework_provider_abstractions ${ZLINK_FRAMEWORK_CPP_LIBRARY_TYPE}
  framework/src/runtime/dispatch/provider_task_context.cpp)
add_library(zlink::framework_provider_abstractions ALIAS
  zlink_framework_provider_abstractions)
set_target_properties(zlink_framework_provider_abstractions PROPERTIES
  EXPORT_NAME framework_provider_abstractions)
zlink_framework_cpp_configure_shared_library(zlink_framework_provider_abstractions)
target_compile_features(zlink_framework_provider_abstractions PUBLIC cxx_std_20)
target_include_directories(zlink_framework_provider_abstractions PUBLIC
  $<BUILD_INTERFACE:${ZLINK_FRAMEWORK_CPP_DIR}/framework/include>
  $<INSTALL_INTERFACE:${CMAKE_INSTALL_INCLUDEDIR}>)

function(zlink_framework_cpp_configure_m6_objects target_name)
  target_compile_features(${target_name} PUBLIC cxx_std_20)
  target_include_directories(${target_name} PRIVATE
    ${ZLINK_FRAMEWORK_CPP_DIR}/framework/include
    ${ZLINK_FRAMEWORK_CPP_DIR}/framework/src
    ${ZLINK_FRAMEWORK_CPP_WIRE_DIR}/generated/cpp
    ${ZLINK_FRAMEWORK_CPP_WIRE_DIR}/generated/validators/cpp
    ${CMAKE_CURRENT_BINARY_DIR})
  add_dependencies(${target_name} zlink_framework_service_wire_proto)
  target_link_libraries(${target_name} PRIVATE
    opentelemetry-cpp::api
    protobuf::libprotobuf
    zlink::cpp
    Threads::Threads)
  zlink_framework_cpp_configure_msvc_target(${target_name})
endfunction()

add_library(zlink_framework_m6a_objects OBJECT
  ${ZLINK_FRAMEWORK_CPP_M6A_RUNTIME_SOURCES})
zlink_framework_cpp_configure_m6_objects(zlink_framework_m6a_objects)
add_dependencies(zlink_framework_m6a_objects zlink_framework_channel_header_proto)

add_library(zlink_framework_m6b_objects OBJECT
  ${ZLINK_FRAMEWORK_CPP_M6B_RUNTIME_SOURCES})
zlink_framework_cpp_configure_m6_objects(zlink_framework_m6b_objects)

add_library(zlink_framework_m6c_objects OBJECT
  ${ZLINK_FRAMEWORK_CPP_M6C_RUNTIME_SOURCES})
zlink_framework_cpp_configure_m6_objects(zlink_framework_m6c_objects)

add_library(zlink_framework_m6a_runtime STATIC
  $<TARGET_OBJECTS:zlink_framework_m6a_objects>
  $<TARGET_OBJECTS:zlink_framework_channel_header_proto>
  $<TARGET_OBJECTS:zlink_framework_service_wire_proto>)
target_compile_features(zlink_framework_m6a_runtime PUBLIC cxx_std_20)
target_include_directories(zlink_framework_m6a_runtime PUBLIC
  ${ZLINK_FRAMEWORK_CPP_DIR}/framework/include
  ${ZLINK_FRAMEWORK_CPP_SERVICE_WIRE_VALIDATOR_DIR})
target_link_libraries(zlink_framework_m6a_runtime PUBLIC
  opentelemetry-cpp::api
  zlink::cpp
  protobuf::libprotobuf
  Threads::Threads)

add_library(zlink_framework_m6b_runtime STATIC
  $<TARGET_OBJECTS:zlink_framework_m6b_objects>)
target_compile_features(zlink_framework_m6b_runtime PUBLIC cxx_std_20)
target_link_libraries(zlink_framework_m6b_runtime PUBLIC
  zlink_framework_m6a_runtime
  Threads::Threads)

add_library(zlink_framework_m6c_runtime STATIC
  $<TARGET_OBJECTS:zlink_framework_m6c_objects>)
target_compile_features(zlink_framework_m6c_runtime PUBLIC cxx_std_20)
target_link_libraries(zlink_framework_m6c_runtime PUBLIC
  zlink_framework_m6b_runtime
  Threads::Threads)

set(ZLINK_FRAMEWORK_CPP_SPOT_RUNTIME_SOURCES
  framework/src/runtime/spots/spot_runtime.cpp
  framework/src/runtime/spots/spot_runtime_close.cpp
  framework/src/runtime/spots/spot_runtime_context.cpp
  framework/src/runtime/spots/spot_runtime_handlers.cpp
  framework/src/runtime/spots/spot_runtime_create.cpp
  framework/src/runtime/spots/spot_runtime_activation.cpp
  framework/src/runtime/spots/spot_runtime_builder.cpp
  framework/src/runtime/spots/spot_runtime_actor_join_admission.cpp
  framework/src/runtime/spots/spot_runtime_actor_join_authority.cpp
  framework/src/runtime/spots/spot_runtime_actor_join_completion.cpp
  framework/src/runtime/spots/spot_runtime_actor_join_expiration.cpp
  framework/src/runtime/spots/spot_runtime_actor_join_finalize.cpp
  framework/src/runtime/spots/spot_runtime_actor_join_local_commit.cpp
  framework/src/runtime/spots/spot_runtime_actor_join_source.cpp
  framework/src/runtime/spots/spot_runtime_actor_join_source_leave.cpp
  framework/src/runtime/spots/spot_runtime_actor_join_source_completion.cpp
  framework/src/runtime/spots/spot_runtime_actor_join.cpp
  framework/src/runtime/spots/spot_runtime_mesh_dispatch.cpp
  framework/src/runtime/spots/spot_runtime_ingress.cpp
  framework/src/runtime/spots/spot_runtime_ingress_dispatch.cpp
  framework/src/runtime/spots/spot_runtime_relocation_actor_lifecycle.cpp
  framework/src/runtime/spots/spot_runtime_relocation_capture.cpp
  framework/src/runtime/spots/spot_runtime_relocation_commit.cpp
  framework/src/runtime/spots/spot_runtime_relocation_materialize.cpp
  framework/src/runtime/spots/spot_runtime_relocation_readiness.cpp
  framework/src/runtime/spots/spot_runtime_relocation_recovery.cpp
  framework/src/runtime/spots/spot_runtime_relocation.cpp)

add_library(zlink_framework ${ZLINK_FRAMEWORK_CPP_LIBRARY_TYPE}
  framework/src/runtime/codecs/json_profile_engine.cpp
  $<TARGET_OBJECTS:zlink_framework_m6a_objects>
  $<TARGET_OBJECTS:zlink_framework_channel_header_proto>
  $<TARGET_OBJECTS:zlink_framework_service_wire_proto>
  $<TARGET_OBJECTS:zlink_framework_m6b_objects>
  $<TARGET_OBJECTS:zlink_framework_m6c_objects>
  framework/src/runtime/channels/channel_packet_dispatcher.cpp
  framework/src/runtime/channels/channel_host_service.cpp
  framework/src/runtime/channels/channel_bundle_factory.cpp
  framework/src/runtime/channels/channel_pending_requests.cpp
  framework/src/runtime/channels/channel_outbound_exchange.cpp
  framework/src/runtime/channels/channel_runtime_bundle.cpp
  framework/src/runtime/channels/channel_runtime_manager.cpp
  framework/src/runtime/channels/channel_runtime.cpp
  framework/src/runtime/channels/channel_runtime_configuration.cpp
  framework/src/runtime/channels/route_channel_registration.cpp
  framework/src/runtime/channels/route_channel_runtime.cpp
  framework/src/runtime/channels/route_connection_set.cpp
  framework/src/runtime/channels/route_handler_invoker.cpp
  framework/src/runtime/channels/route_handler_registry.cpp
  framework/src/runtime/channels/route_internal_packet_dispatcher.cpp
  framework/src/runtime/channels/route_packet_dispatcher.cpp
  framework/src/runtime/actors/actor_gateway_session_manager.cpp
  framework/src/runtime/actors/actor_gateway_runtime.cpp
  framework/src/runtime/actors/actor_gateway_routes.cpp
  framework/src/runtime/actors/actor_client.cpp
  framework/src/runtime/actors/actor_client_manager.cpp
  framework/src/runtime/configuration/builders/configuration_builder.cpp
  framework/src/runtime/configuration/endpoint_connections.cpp
  framework/src/runtime/configuration/services.cpp
  framework/src/runtime/diagnostics/health.cpp
  framework/src/runtime/execution/serial_execution_queue.cpp
  framework/src/runtime/handlers/handler_registry.cpp
  framework/src/runtime/dispatch/projection.cpp
  framework/src/runtime/host/app.cpp
  framework/src/runtime/host/app_actor_gateway.cpp
  framework/src/runtime/host/app_actor_gateway_bind.cpp
  framework/src/runtime/host/app_runtime_status.cpp
  framework/src/runtime/host/app_framework_assembly.cpp
  framework/src/runtime/host/app_framework_assembly_setup.cpp
  framework/src/runtime/host/app_framework_assembly_location_services.cpp
  framework/src/runtime/host/app_framework_assembly_mesh.cpp
  framework/src/runtime/host/app_framework_assembly_mesh_callbacks.cpp
  framework/src/runtime/host/app_framework_assembly_mesh_transport.cpp
  framework/src/runtime/host/app_framework_assembly_gateway.cpp
  framework/src/runtime/host/app_framework_assembly_transports.cpp
  framework/src/runtime/host/app_framework_assembly_support.cpp
  framework/src/runtime/host/app_framework_options.cpp
  framework/src/runtime/host/app_instance_spot.cpp
  framework/src/runtime/host/app_maintenance.cpp
  framework/src/runtime/host/app_store_repositories.cpp
  framework/src/runtime/host/relocation_target_eligibility.cpp
  framework/src/runtime/http/http_listener.cpp
  framework/src/runtime/http/http_request_pipeline.cpp
  framework/src/runtime/host/framework_runtime.cpp
  framework/src/runtime/locations/in_memory_location_store.cpp
  framework/src/runtime/mesh/mesh_node_host_service.cpp
  framework/src/runtime/mesh/mesh_node_host_service_start.cpp
  framework/src/runtime/mesh/mesh_node_host_service_start_receive.cpp
  framework/src/runtime/mesh/mesh_node_host_actor_creation_completion.cpp
  framework/src/runtime/mesh/mesh_node_host_actor_creation_target.cpp
  framework/src/runtime/mesh/mesh_node_host_actor_lifecycle.cpp
  framework/src/runtime/mesh/mesh_node_host_descriptors.cpp
  framework/src/runtime/mesh/mesh_node_host_dispatch.cpp
  framework/src/runtime/mesh/mesh_node_actor_creation_codec.cpp
  framework/src/runtime/mesh/mesh_node_host_operations.cpp
  framework/src/runtime/mesh/mesh_node_host_actor_creation_local.cpp
  framework/src/runtime/mesh/mesh_node_host_placement.cpp
  framework/src/runtime/mesh/mesh_node_host_user_spot.cpp
  framework/src/runtime/mesh/mesh_node_runtime.cpp
  framework/src/runtime/mesh/mesh_node_runtime_start.cpp
  framework/src/runtime/mesh/mesh_node_runtime_actor_join_admission.cpp
  framework/src/runtime/mesh/mesh_node_runtime_actor_join.cpp
  framework/src/runtime/mesh/mesh_node_runtime_actor_sessions.cpp
  framework/src/runtime/mesh/mesh_node_runtime_configuration.cpp
  framework/src/runtime/mesh/mesh_node_runtime_peer.cpp
  framework/src/runtime/mesh/mesh_node_runtime_relocation.cpp
  framework/src/runtime/mesh/mesh_node_runtime_remote_actor_join.cpp
  framework/src/runtime/mesh/mesh_node_runtime_requests.cpp
  framework/src/runtime/mesh/route_mesh_runtime_service.cpp
  framework/src/runtime/mesh/route_mesh_runtime_options_service.cpp
  ${ZLINK_FRAMEWORK_CPP_SPOT_RUNTIME_SOURCES}
  framework/src/runtime/mesh/mesh_record_dispatcher.cpp
  framework/src/runtime/spots/actor_transfer_coordinator.cpp
  framework/src/runtime/spots/spot_ids.cpp
  framework/src/runtime/spots/spot_route_internal_dispatcher.cpp
  framework/src/runtime/spots/spot_route_packets.cpp
  framework/src/runtime/streams/stream_compression.cpp
  framework/src/runtime/streams/admission_ticket.cpp
  framework/src/runtime/streams/admission_queue_messages.cpp
  framework/src/runtime/streams/admission_queue_state.cpp
  framework/src/runtime/streams/admission_queue_setup.cpp
  framework/src/runtime/streams/admission_queue_node.cpp
  framework/src/runtime/streams/stream_runtime.cpp
  framework/src/runtime/streams/connect_token_verification.cpp
  framework/src/runtime/streams/stream_host_core.cpp
  framework/src/runtime/streams/stream_host_service.cpp
  framework/src/runtime/streams/stream_host_session.cpp
  framework/src/runtime/timers/timer_runtime.cpp
  framework/src/runtime/utils/uuid.cpp
  framework/src/runtime/transport/endpoint.cpp)
# Object libraries and standalone runtime archives compile the same inline headers.
# Keep their definitions and all target consumers consistent with zlink_framework.
if(ZLINK_FRAMEWORK_CPP_TEST_PROBES)
  target_compile_definitions(zlink_framework PUBLIC ZLINK_FRAMEWORK_TEST_CREATION_PROBE)
  foreach(_probe_target IN ITEMS
      zlink_framework_provider_abstractions
      zlink_framework_m6a_objects
      zlink_framework_m6b_objects
      zlink_framework_m6c_objects
      zlink_framework_m6a_runtime
      zlink_framework_m6b_runtime
      zlink_framework_m6c_runtime)
    target_compile_definitions(${_probe_target} PUBLIC ZLINK_FRAMEWORK_TEST_CREATION_PROBE)
  endforeach()
endif()
add_library(zlink::framework ALIAS zlink_framework)
set_target_properties(zlink_framework PROPERTIES EXPORT_NAME framework)
zlink_framework_cpp_configure_shared_library(zlink_framework)
target_compile_features(zlink_framework PUBLIC cxx_std_20)
if(APPLE)
  target_compile_options(zlink_framework_provider_abstractions INTERFACE -fexperimental-library)
  target_link_options(zlink_framework_provider_abstractions INTERFACE -fexperimental-library)
  target_compile_options(zlink_framework INTERFACE -fexperimental-library)
  target_link_options(zlink_framework INTERFACE -fexperimental-library)
endif()
zlink_framework_cpp_configure_msvc_target(zlink_framework)
# CMake never compiles a source with options of its own together with others.
if(MSVC AND NOT ZLINK_FRAMEWORK_CPP_BATCH_KB GREATER 0)
  set_property(SOURCE ${ZLINK_FRAMEWORK_CPP_SPOT_RUNTIME_SOURCES} APPEND PROPERTY
    COMPILE_OPTIONS
      "$<$<CONFIG:Release>:/O1>"
      "$<$<CONFIG:Release>:/Oi->")
endif()
target_include_directories(zlink_framework PUBLIC
  $<BUILD_INTERFACE:${ZLINK_FRAMEWORK_CPP_DIR}/framework/include>
  $<BUILD_INTERFACE:${ZLINK_FRAMEWORK_CPP_DIR}/common/include>
  $<BUILD_INTERFACE:${CMAKE_CURRENT_BINARY_DIR}>
  $<BUILD_INTERFACE:${ZLINK_FRAMEWORK_CPP_SERVICE_WIRE_VALIDATOR_DIR}>
  $<INSTALL_INTERFACE:${CMAKE_INSTALL_INCLUDEDIR}>)
target_include_directories(zlink_framework PRIVATE
  ${ZLINK_FRAMEWORK_CPP_DIR}/framework/src
  ${ZLINK_FRAMEWORK_CPP_WIRE_DIR}/generated/cpp)
add_dependencies(zlink_framework zlink_framework_service_wire_proto)
target_link_libraries(zlink_framework PUBLIC zlink::cpp zlink::framework_provider_abstractions)
target_link_libraries(zlink_framework PRIVATE yyjson::yyjson)
target_compile_definitions(zlink_framework
  PRIVATE ZLINK_JSON_PROFILE_ENGINE_NS=framework_engine
  INTERFACE ZLINK_JSON_PROFILE_ENGINE_FRAMEWORK)
# The installed package exports Protobuf too (common/spec/server/languages/cpp/interfaces/01-common-runtime).
target_link_libraries(zlink_framework PUBLIC protobuf::libprotobuf)
# Applications own the SDK, reader and exporter for the supplied Metrics API provider.
target_link_libraries(zlink_framework PUBLIC opentelemetry-cpp::api)
if(WIN32)
  target_link_libraries(zlink_framework PUBLIC bcrypt)
endif()

include("${ZLINK_FRAMEWORK_CPP_DIR}/cmake/zlink-cpp-boost.cmake")

zlink_framework_cpp_add_boost_headers(zlink_framework)
zlink_framework_cpp_add_boost_headers(zlink_framework_provider_abstractions)
target_link_libraries(zlink_framework_provider_abstractions PRIVATE Threads::Threads)
zlink_framework_cpp_add_asio_system_libraries(zlink_framework_provider_abstractions)
# The M6 objects are linked into zlink_framework, so they must see the same
# Boost headers as the rest of its translation units.
zlink_framework_cpp_add_boost_headers(zlink_framework_m6a_objects)
zlink_framework_cpp_add_boost_headers(zlink_framework_m6b_objects)
zlink_framework_cpp_add_boost_headers(zlink_framework_m6c_objects)
zlink_framework_cpp_add_asio_system_libraries(zlink_framework)

find_package(OpenSSL REQUIRED)
# These object libraries compile Framework headers before they are consumed by
# zlink_framework, so they need the JSON include usage requirement directly.
foreach(M6ObjectTarget IN ITEMS
    zlink_framework_m6a_objects
    zlink_framework_m6b_objects
    zlink_framework_m6c_objects)
  target_link_libraries(${M6ObjectTarget} PRIVATE nlohmann_json::nlohmann_json)
endforeach()
target_link_libraries(zlink_framework PUBLIC nlohmann_json::nlohmann_json)
target_compile_definitions(zlink_framework PRIVATE
  ZLINK_FRAMEWORK_HTTP_WITH_OPENSSL)
target_link_libraries(zlink_framework PRIVATE OpenSSL::SSL OpenSSL::Crypto)

# The UDP issuer (core/udp) is neither part of Core's packages nor of zlink_cpp:
# it is a separate shared library with its own package config, found as the
# zlink::udp_issuer imported target. The Core prefix is searched first, so a
# Core package that starts shipping it takes precedence.
if(ZLINK_FRAMEWORK_CPP_LOCAL_PACKAGE_ROOT)
  set(_zlink_default_udp_issuer_prefix
    "${ZLINK_FRAMEWORK_CPP_LOCAL_PACKAGE_ROOT}/install/zlink-udp-issuer")
else()
  set(_zlink_default_udp_issuer_prefix "")
endif()
set(ZLINK_FRAMEWORK_CPP_UDP_ISSUER_PREFIX "${_zlink_default_udp_issuer_prefix}" CACHE PATH
  "Install prefix holding zlink_udp_issuer (lib/cmake/zlink_udp_issuer); empty: CMAKE_PREFIX_PATH")
option(ZLINK_FRAMEWORK_CPP_REQUIRE_UDP_ISSUER
  "Fail configuration when zlink_udp_issuer is not found" OFF)
if(WIN32)
  set(_zlink_udp_issuer_file "zlink_udp_issuer.dll")
elseif(APPLE)
  set(_zlink_udp_issuer_file "libzlink_udp_issuer.dylib")
else()
  set(_zlink_udp_issuer_file "libzlink_udp_issuer.so")
endif()
if(NOT TARGET zlink::udp_issuer)
  find_package(zlink_udp_issuer CONFIG QUIET
    HINTS "${ZLINK_FRAMEWORK_CPP_UDP_ISSUER_PREFIX}")
endif()
if(TARGET zlink::udp_issuer)
  target_compile_definitions(zlink_framework PRIVATE ZLINK_FRAMEWORK_CPP_WITH_UDP_ISSUER)
  target_link_libraries(zlink_framework PRIVATE zlink::udp_issuer)
  if(TARGET zlink_framework_cpp_stage_native_runtime)
    add_custom_command(TARGET zlink_framework_cpp_stage_native_runtime POST_BUILD
      COMMAND "${CMAKE_COMMAND}" -E copy_if_different
        "$<TARGET_FILE:zlink::udp_issuer>" "${ZLINK_FRAMEWORK_CPP_NATIVE_RUNTIME_STAGE_DIR}"
      VERBATIM)
  endif()
else()
  string(CONCAT _zlink_udp_issuer_missing
    "STREAM connect token verification is unavailable: find_package(zlink_udp_issuer CONFIG) "
    "found no ${_zlink_udp_issuer_file} package (lib/cmake/zlink_udp_issuer). Build core/udp with "
    "-DBUILD_SHARED_LIBS=ON -DZLINK_UDP_CRYPTO=openssl, install it, and pass "
    "-DZLINK_FRAMEWORK_CPP_UDP_ISSUER_PREFIX=<install prefix>.")
  if(ZLINK_FRAMEWORK_CPP_REQUIRE_UDP_ISSUER)
    message(FATAL_ERROR "${_zlink_udp_issuer_missing}")
  endif()
  message(STATUS "${_zlink_udp_issuer_missing}")
  # The runtime not_configured error names the same file and platform.
  target_compile_definitions(zlink_framework PRIVATE
    ZLINK_FRAMEWORK_CPP_UDP_ISSUER_FILE="${_zlink_udp_issuer_file}"
    ZLINK_FRAMEWORK_CPP_UDP_ISSUER_PLATFORM="${CMAKE_SYSTEM_NAME}-${CMAKE_SYSTEM_PROCESSOR}")
endif()

add_library(zlink_http_client ${ZLINK_FRAMEWORK_CPP_LIBRARY_TYPE}
  http-client/src/client.cpp
  http-client/src/runtime/compression.cpp
  http-client/src/runtime/connection_opener.cpp
  http-client/src/runtime/connection_pool.cpp
  http-client/src/runtime/cookie_jar.cpp
  http-client/src/runtime/coroutine_scheduler.cpp
  http-client/src/runtime/request_performer.cpp
  http-client/src/runtime/retry_policy.cpp
  http-client/src/runtime/runtime_errors.cpp
  http-client/src/runtime/http_client_runtime.cpp
  http-client/src/runtime/text.cpp
  http-client/src/runtime/url.cpp)
add_library(zlink::http_client ALIAS zlink_http_client)
set_target_properties(zlink_http_client PROPERTIES EXPORT_NAME http_client)
zlink_framework_cpp_configure_shared_library(zlink_http_client)
target_compile_features(zlink_http_client PUBLIC cxx_std_20)
zlink_framework_cpp_configure_msvc_target(zlink_http_client)
target_include_directories(zlink_http_client PUBLIC
  $<BUILD_INTERFACE:${ZLINK_FRAMEWORK_CPP_DIR}/http-client/include>
  $<INSTALL_INTERFACE:${CMAKE_INSTALL_INCLUDEDIR}>)
target_include_directories(zlink_http_client PRIVATE
  ${ZLINK_FRAMEWORK_CPP_DIR}/http-client/src)
target_link_libraries(zlink_http_client PUBLIC
  zlink::framework
  nlohmann_json::nlohmann_json)
target_link_libraries(zlink_http_client PRIVATE Threads::Threads)
# Targets built in this tree must resolve one Boost checkout: mixing trees in a
# single translation unit (for example vendored asio with a system beast) is
# undefined behavior, so the http client uses the shared helper instead of its
# own include wiring. The installed archive keeps its Boost to itself.
zlink_framework_cpp_add_boost_headers(zlink_http_client)
zlink_framework_cpp_add_asio_system_libraries(zlink_http_client)
target_compile_definitions(zlink_http_client PRIVATE
  ZLINK_HTTP_CLIENT_WITH_OPENSSL)
target_link_libraries(zlink_http_client PRIVATE OpenSSL::SSL OpenSSL::Crypto)
set(ZLINK_HTTP_CLIENT_EXPORT_OPENSSL_DEPENDENCY
  "find_dependency(OpenSSL)")
# The HTTPS test certificate is only needed when the http-client-https contract test is
# actually going to be built (see test_cpp_http_client below, which is registered only under
# ZLINK_FRAMEWORK_CPP_BUILD_TESTS). Tying this block to the same condition means the rule reads
# as one sentence: if the HTTPS contract tests are being built, the openssl CLI and a generated
# certificate are required. A library consumer configuring with
# ZLINK_FRAMEWORK_CPP_BUILD_TESTS=OFF must not need the openssl CLI at all.
if(ZLINK_FRAMEWORK_CPP_BUILD_TESTS)
  find_program(ZLINK_OPENSSL_EXECUTABLE openssl)
  if(NOT ZLINK_OPENSSL_EXECUTABLE)
    message(FATAL_ERROR
      "OpenSSL library was found (HTTPS client support is being built), but the 'openssl' "
      "command-line executable is not on PATH. It is required to generate the test "
      "certificate used by the http-client-https contract tests. Install the OpenSSL CLI "
      "(it ships with most OpenSSL distributions, including vcpkg's openssl port) and make "
      "sure it is on PATH, then re-run configure.")
  endif()
  set(ZLINK_HTTP_CLIENT_TEST_CERT_DIR
    "${CMAKE_CURRENT_BINARY_DIR}/http-client-test-certs")
  set(ZLINK_HTTP_CLIENT_TEST_CERT
    "${ZLINK_HTTP_CLIENT_TEST_CERT_DIR}/server.crt")
  set(ZLINK_HTTP_CLIENT_TEST_KEY
    "${ZLINK_HTTP_CLIENT_TEST_CERT_DIR}/server.key")
  file(MAKE_DIRECTORY "${ZLINK_HTTP_CLIENT_TEST_CERT_DIR}")
  execute_process(
    COMMAND ${ZLINK_OPENSSL_EXECUTABLE}
      req -x509 -newkey rsa:2048 -nodes -days 7
      -subj /CN=localhost
      -addext subjectAltName=DNS:localhost
      -keyout "${ZLINK_HTTP_CLIENT_TEST_KEY}"
      -out "${ZLINK_HTTP_CLIENT_TEST_CERT}"
    RESULT_VARIABLE ZLINK_HTTP_CLIENT_CERT_RESULT
    OUTPUT_VARIABLE ZLINK_HTTP_CLIENT_CERT_OUTPUT
    ERROR_VARIABLE ZLINK_HTTP_CLIENT_CERT_ERROR)
  if(NOT ZLINK_HTTP_CLIENT_CERT_RESULT EQUAL 0
      OR NOT EXISTS "${ZLINK_HTTP_CLIENT_TEST_CERT}"
      OR NOT EXISTS "${ZLINK_HTTP_CLIENT_TEST_KEY}")
    message(FATAL_ERROR
      "Failed to generate the HTTP client HTTPS test certificate with "
      "'${ZLINK_OPENSSL_EXECUTABLE}' (exit code ${ZLINK_HTTP_CLIENT_CERT_RESULT}). "
      "The http-client-https contract tests require this certificate.\n"
      "openssl stdout:\n${ZLINK_HTTP_CLIENT_CERT_OUTPUT}\n"
      "openssl stderr:\n${ZLINK_HTTP_CLIENT_CERT_ERROR}")
  endif()
  set(ZLINK_HTTP_CLIENT_TEST_WITH_OPENSSL ON)
endif()


if(ZLINK_FRAMEWORK_CPP_STREAM_WITH_LZ4)
  find_package(lz4 REQUIRED)
  target_link_libraries(zlink_framework PRIVATE lz4::lz4)
  set(ZLINK_FRAMEWORK_EXPORT_LZ4_DEPENDENCY "find_dependency(lz4)")
endif()
target_compile_definitions(zlink_framework PRIVATE
  $<$<BOOL:${ZLINK_FRAMEWORK_CPP_STREAM_WITH_LZ4}>:ZLINK_FRAMEWORK_STREAM_WITH_LZ4>)

if(ZLINK_FRAMEWORK_CPP_BUILD_FOUNDATION_TESTS OR ZLINK_FRAMEWORK_CPP_BUILD_TESTS
    OR ZLINK_FRAMEWORK_CPP_BUILD_SAMPLES)
  include(${CMAKE_CURRENT_LIST_DIR}/tests/Zlink.Framework.ContractTests/release_test_labels.cmake)
endif()

function(zlink_framework_cpp_add_test)
  set(one_value_args NAME LABELS TIER TIMEOUT)
  set(multi_value_args COMMAND ENVIRONMENT PROPERTIES)
  cmake_parse_arguments(PARSE_ARGV 0 ZLINK_TEST "" "${one_value_args}" "${multi_value_args}")
  if(NOT ZLINK_TEST_NAME OR NOT ZLINK_TEST_COMMAND OR
      NOT ZLINK_TEST_LABELS OR NOT DEFINED ZLINK_TEST_TIMEOUT OR
      ZLINK_TEST_UNPARSED_ARGUMENTS OR ZLINK_TEST_KEYWORDS_MISSING_VALUES)
    message(FATAL_ERROR "Invalid zlink framework CTest registration: ${ARGV}")
  endif()

  list(GET ZLINK_TEST_COMMAND 0 command_target)
  if(TARGET "${command_target}")
    zlink_framework_cpp_enable_test_assertions("${command_target}")
    zlink_framework_cpp_enable_test_unused_result_errors("${command_target}")
    # A test of a shared executable stays in the command as the name to run.
    get_target_property(test_program "${command_target}" ZLINK_TEST_PROGRAM)
    if(test_program)
      list(PREPEND ZLINK_TEST_COMMAND "${test_program}")
    endif()
  endif()
  add_test(NAME "${ZLINK_TEST_NAME}" COMMAND ${ZLINK_TEST_COMMAND})
  set(test_environment ${ZLINK_TEST_ENVIRONMENT})
  # Tests locate their files through these directories (tests/support/cpp_source_root.hpp),
  # never through a compile definition (an absolute path there keeps sccache from sharing
  # objects between work trees) or __FILE__ (ccache CCACHE_BASEDIR rewrites it).
  get_filename_component(repository_root "${ZLINK_FRAMEWORK_CPP_REPO_ROOT}" ABSOLUTE)
  list(APPEND test_environment
    "ZLINK_CPP_REPOSITORY_ROOT=${repository_root}"
    "ZLINK_CPP_SOURCE_ROOT=${zlink_framework_cpp_SOURCE_DIR}"
    "ZLINK_CPP_RUNTIME_ROOT=${ZLINK_FRAMEWORK_CPP_RUNTIME_DIR}"
    "ZLINK_CPP_BUILD_ROOT=${zlink_framework_cpp_BINARY_DIR}")
  if(WIN32)
    set(test_path
      "${ZLINK_FRAMEWORK_CPP_LOCAL_ZLINK_CORE_PREFIX}/bin;${ZLINK_FRAMEWORK_CPP_LOCAL_ZLINK_CPP_PREFIX}/bin")
    # Package-only builds do not define vcpkg toolchain variables. An empty
    # prefix/triplet would put the network path //bin in the DLL search path.
    if(VCPKG_INSTALLED_DIR AND VCPKG_TARGET_TRIPLET)
      list(APPEND test_path "${VCPKG_INSTALLED_DIR}/${VCPKG_TARGET_TRIPLET}/bin")
    endif()
    if(TARGET zlink::udp_issuer)
      list(APPEND test_path "$<TARGET_FILE_DIR:zlink::udp_issuer>")
    endif()
    list(APPEND test_path "$ENV{PATH}")
    string(REPLACE ";" "\\;" test_path "${test_path}")
    list(PREPEND test_environment "PATH=${test_path}")
  endif()
  set(test_labels ${ZLINK_TEST_LABELS})
  if(ZLINK_TEST_TIER)
    list(APPEND test_labels "${ZLINK_TEST_TIER}")
  else()
    foreach(tier IN LISTS ZLINK_FRAMEWORK_CPP_TEST_TIERS)
      foreach(prefix framework connector http-client)
        list(FIND test_labels "${prefix}-${tier}" tier_index)
        if(NOT tier_index EQUAL -1)
          list(APPEND test_labels "${tier}")
          break()
        endif()
      endforeach()
    endforeach()
  endif()
  set_tests_properties("${ZLINK_TEST_NAME}" PROPERTIES
    LABELS "${test_labels}"
    TIMEOUT "${ZLINK_TEST_TIMEOUT}")
  if(test_environment)
    set_property(TEST "${ZLINK_TEST_NAME}" PROPERTY ENVIRONMENT "${test_environment}")
  endif()
  if(ZLINK_TEST_PROPERTIES)
    set_tests_properties("${ZLINK_TEST_NAME}" PROPERTIES ${ZLINK_TEST_PROPERTIES})
  endif()
  if(NOT "${ZLINK_FRAMEWORK_CPP_ONLY_TESTS}" STREQUAL "")
    set_property(GLOBAL APPEND PROPERTY ZLINK_TEST_COMMANDS "${ZLINK_TEST_NAME}|${command_target}")
  endif()
endfunction()

function(zlink_framework_cpp_enable_test_unused_result_errors target_name)
  get_target_property(unused_result_errors_enabled "${target_name}"
    ZLINK_FRAMEWORK_CPP_UNUSED_RESULT_ERRORS_ENABLED)
  if(unused_result_errors_enabled)
    return()
  endif()
  get_target_property(target_sources "${target_name}" SOURCES)
  get_target_property(target_source_dir "${target_name}" SOURCE_DIR)
  foreach(source_file IN LISTS target_sources)
    if(source_file MATCHES "^\\$<")
      continue()
    endif()
    if(IS_ABSOLUTE "${source_file}")
      set(source_path "${source_file}")
    else()
      get_filename_component(source_path "${source_file}" ABSOLUTE
        BASE_DIR "${target_source_dir}")
    endif()
    cmake_path(IS_PREFIX ZLINK_FRAMEWORK_CPP_TESTS_DIR "${source_path}" NORMALIZE
      is_framework_test_source)
    if(is_framework_test_source)
      target_compile_options("${target_name}" PRIVATE
        "$<$<CXX_COMPILER_ID:GNU,Clang,AppleClang>:-Werror=unused-result>"
        "$<$<CXX_COMPILER_ID:MSVC>:/we4834>")
      set_property(TARGET "${target_name}" PROPERTY
        ZLINK_FRAMEWORK_CPP_UNUSED_RESULT_ERRORS_ENABLED TRUE)
      return()
    endif()
  endforeach()
endfunction()

set(ZLINK_FRAMEWORK_CPP_TESTS_DIR "${ZLINK_FRAMEWORK_CPP_DIR}/tests")

function(zlink_framework_cpp_enable_test_assertions target_name)
  # Several process tests keep syscall, mailbox, and future side effects in
  # assertion expressions. Release evidence must execute those expressions;
  # disabling assertions would silently remove the operation under test.
  if(MSVC)
    target_compile_options(${target_name} PRIVATE /UNDEBUG)
  else()
    target_compile_options(${target_name} PRIVATE -UNDEBUG)
  endif()
endfunction()

add_subdirectory(connector)
function(zlink_enable_coverage target_name)
  if(ZLINK_FRAMEWORK_CPP_ENABLE_COVERAGE)
    if(CMAKE_CXX_COMPILER_ID MATCHES "GNU|Clang")
      target_compile_options(${target_name} PRIVATE -O0 -g --coverage)
      target_link_options(${target_name} PUBLIC --coverage)
    else()
      message(FATAL_ERROR
        "ZLINK_FRAMEWORK_CPP_ENABLE_COVERAGE requires GCC or Clang compatible coverage flags.")
    endif()
  endif()
endfunction()

zlink_enable_coverage(zlink_framework)
zlink_enable_coverage(zlink_http_client)
zlink_enable_coverage(zlink_stream_connector)
if(TARGET zlink_unreal_stream_connector)
  zlink_enable_coverage(zlink_unreal_stream_connector)
endif()
if(TARGET zlink_godot_stream_connector)
  zlink_enable_coverage(zlink_godot_stream_connector)
endif()
if(TARGET zlink_axmol_stream_connector)
  zlink_enable_coverage(zlink_axmol_stream_connector)
endif()

function(add_zlink_framework_codec_extension target_name alias_name include_dir)
  add_library(${target_name} INTERFACE)
  add_library(${alias_name} ALIAS ${target_name})
  string(REPLACE "zlink_framework_codec_" "framework_codec_"
    export_name "${target_name}")
  set_target_properties(${target_name} PROPERTIES EXPORT_NAME ${export_name})
  target_compile_features(${target_name} INTERFACE cxx_std_20)
  target_include_directories(${target_name} INTERFACE
    $<BUILD_INTERFACE:${ZLINK_FRAMEWORK_CPP_DIR}/${include_dir}/include>
    $<BUILD_INTERFACE:${ZLINK_FRAMEWORK_CPP_DIR}/connector/core/include>
    $<INSTALL_INTERFACE:${CMAKE_INSTALL_INCLUDEDIR}>)
  target_link_libraries(${target_name} INTERFACE zlink::framework)
endfunction()

add_zlink_framework_codec_extension(
  zlink_framework_codec_protobuf
  zlink::framework_codec_protobuf
  extensions/framework-codec-protobuf)
# The protobuf codec carries protobuf wire bytes, so it needs the runtime it
# encodes with. Payload types come from protoc; the extension only serializes them.
add_library(zlink_framework_channel_header_proto OBJECT
  ${ZLINK_FRAMEWORK_CPP_WIRE_DIR}/schema/channel-header-v1.proto)
target_link_libraries(zlink_framework_channel_header_proto PRIVATE protobuf::libprotobuf)
target_include_directories(zlink_framework_channel_header_proto PRIVATE
  ${CMAKE_CURRENT_BINARY_DIR})
# The schema lives outside this project; APPEND_PATH names the output after the
# import directory, not CMAKE_CURRENT_SOURCE_DIR, under both FindProtobuf's and
# protobuf's own protobuf_generate.
protobuf_generate(
  TARGET zlink_framework_channel_header_proto
  APPEND_PATH
  IMPORT_DIRS ${ZLINK_FRAMEWORK_CPP_WIRE_DIR}/schema
  PROTOC_OUT_DIR ${CMAKE_CURRENT_BINARY_DIR})

add_library(zlink_framework_service_wire_proto OBJECT
  ${ZLINK_FRAMEWORK_CPP_WIRE_DIR}/schema/service-wire-v1.proto
  ${ZLINK_FRAMEWORK_CPP_SERVICE_WIRE_VALIDATOR_DIR}/service_wire_validator.generated.cpp)
target_compile_features(zlink_framework_service_wire_proto PUBLIC cxx_std_20)
target_include_directories(zlink_framework_service_wire_proto PUBLIC
  ${CMAKE_CURRENT_BINARY_DIR}
  ${ZLINK_FRAMEWORK_CPP_SERVICE_WIRE_VALIDATOR_DIR})
target_link_libraries(zlink_framework_service_wire_proto PUBLIC protobuf::libprotobuf)
set_target_properties(zlink_framework_service_wire_proto PROPERTIES
  POSITION_INDEPENDENT_CODE ON)
protobuf_generate(
  TARGET zlink_framework_service_wire_proto
  APPEND_PATH
  IMPORT_DIRS ${ZLINK_FRAMEWORK_CPP_WIRE_DIR}/schema
  PROTOC_OUT_DIR ${CMAKE_CURRENT_BINARY_DIR})

target_link_libraries(zlink_framework_codec_protobuf INTERFACE protobuf::libprotobuf)

# Generates protobuf sources for a sample/e2e schema and exposes them as a target.
function(add_zlink_protobuf_schema target_name proto_file)
  get_filename_component(proto_dir "${proto_file}" DIRECTORY)
  file(RELATIVE_PATH proto_relative_dir
    "${CMAKE_CURRENT_SOURCE_DIR}" "${proto_dir}")
  add_library(${target_name} STATIC "${proto_file}")
  target_link_libraries(${target_name} PUBLIC protobuf::libprotobuf)
  target_include_directories(${target_name} PUBLIC
    "${CMAKE_CURRENT_BINARY_DIR}"
    "${CMAKE_CURRENT_BINARY_DIR}/${proto_relative_dir}")
  set_target_properties(${target_name} PROPERTIES POSITION_INDEPENDENT_CODE ON)
  protobuf_generate(
    TARGET ${target_name}
    IMPORT_DIRS "${proto_dir}"
    PROTOC_OUT_DIR "${CMAKE_CURRENT_BINARY_DIR}")
endfunction()
add_zlink_framework_codec_extension(
  zlink_framework_codec_messagepack
  zlink::framework_codec_messagepack
  extensions/framework-codec-messagepack)

find_package(redis++ CONFIG QUIET)

# The Redis client (redis-plus-plus, hiredis, libuv) is private to this
# library: its public header names no third-party type, so the shared package
# embeds the client and its consumers link zlink::framework_locations_redis
# like the other Framework libraries.
add_library(zlink_framework_locations_redis ${ZLINK_FRAMEWORK_CPP_LIBRARY_TYPE}
  extensions/framework-locations-redis/src/redis.cpp)
add_library(zlink::framework_locations_redis ALIAS zlink_framework_locations_redis)
set_target_properties(zlink_framework_locations_redis PROPERTIES
  EXPORT_NAME framework_locations_redis)
zlink_framework_cpp_configure_shared_library(zlink_framework_locations_redis)
zlink_framework_cpp_configure_msvc_target(zlink_framework_locations_redis)
target_compile_features(zlink_framework_locations_redis PUBLIC cxx_std_20)
target_include_directories(zlink_framework_locations_redis PUBLIC
  $<BUILD_INTERFACE:${ZLINK_FRAMEWORK_CPP_DIR}/extensions/framework-locations-redis/include>
  $<BUILD_INTERFACE:${ZLINK_FRAMEWORK_CPP_DIR}/connector/core/include>
  $<INSTALL_INTERFACE:${CMAKE_INSTALL_INCLUDEDIR}>
  PRIVATE "${ZLINK_FRAMEWORK_CPP_DIR}/framework/src")
target_link_libraries(zlink_framework_locations_redis PUBLIC
  zlink::framework_provider_abstractions
  zlink::framework)
# redis.cpp hashes its Lua scripts with Beast's SHA-1 for EVALSHA (#5458). The
# Framework targets keep their Boost tree to themselves in an installed archive,
# so this target resolves the same Boost checkout through the shared helper.
zlink_framework_cpp_add_boost_headers(zlink_framework_locations_redis)
set(ZLINK_FRAMEWORK_REDIS_EXPORT_DEPENDENCIES "")
set(ZLINK_FRAMEWORK_REDIS_EXPORTS_REDIS_PLUS_PLUS OFF)
set(ZLINK_FRAMEWORK_REDIS_EXPORTS_LIBUV OFF)
set(_zlink_framework_redis_target "")
if(TARGET redis++::redis++)
  set(_zlink_framework_redis_target redis++::redis++)
elseif(TARGET redis++::redis++_static)
  set(_zlink_framework_redis_target redis++::redis++_static)
endif()

if(_zlink_framework_redis_target)
  find_package(libuv CONFIG REQUIRED)
  if(TARGET libuv::uv_a)
    set(_zlink_framework_libuv_target libuv::uv_a)
  elseif(TARGET libuv::uv)
    set(_zlink_framework_libuv_target libuv::uv)
  else()
    message(FATAL_ERROR "The Redis async client requires libuv::uv_a or libuv::uv")
  endif()
  target_link_libraries(zlink_framework_locations_redis PRIVATE
    ${_zlink_framework_redis_target} ${_zlink_framework_libuv_target})
  target_compile_definitions(zlink_framework_locations_redis PRIVATE
    ZLINK_FRAMEWORK_LOCATIONS_REDIS_HAS_ASYNC_CLIENT=1)
  set(ZLINK_FRAMEWORK_REDIS_EXPORTS_REDIS_PLUS_PLUS ON)
  set(ZLINK_FRAMEWORK_REDIS_EXPORTS_LIBUV ON)
  string(APPEND ZLINK_FRAMEWORK_REDIS_EXPORT_DEPENDENCIES
    "find_dependency(redis++ CONFIG)\n"
    "find_dependency(libuv CONFIG)\n")
endif()


set(ZLINK_FRAMEWORK_OPTIONAL_LOCATION_EXPORTS "")
if(ZLINK_FRAMEWORK_CPP_WITH_ETCD)
  # The extension and its parent-directory test target share the transport targets.
  find_package(gRPC CONFIG REQUIRED)
  if(NOT gRPC_VERSION MATCHES "^1\\.84(\\.|$)")
    message(FATAL_ERROR
      "framework-locations-etcd requires gRPC 1.84.x: client.cpp calls the internal "
      "grpc_channel_ping symbol, whose compatibility is not guaranteed by other gRPC versions. "
      "Found gRPC ${gRPC_VERSION}.")
  endif()
  add_subdirectory(extensions/framework-locations-etcd)
  # Built on request by scripts/etcd/build-and-run-4x4.sh, not by the default build.
  add_executable(zlink_location_store_provider_adapter EXCLUDE_FROM_ALL
    tests/location-store-provider-adapter/main.cpp)
  target_link_libraries(zlink_location_store_provider_adapter PRIVATE
    zlink::framework_locations_etcd nlohmann_json::nlohmann_json)
  string(CONCAT ZLINK_FRAMEWORK_OPTIONAL_LOCATION_EXPORTS
    "if(EXISTS \"\${CMAKE_CURRENT_LIST_DIR}/zlink_framework_cppLocationsEtcdTargets.cmake\")\n")
  if(NOT ZLINK_FRAMEWORK_CPP_SHARED)
    string(APPEND ZLINK_FRAMEWORK_OPTIONAL_LOCATION_EXPORTS
      "  find_dependency(gRPC CONFIG)\n")
  endif()
  string(APPEND ZLINK_FRAMEWORK_OPTIONAL_LOCATION_EXPORTS
    "  include(\"\${CMAKE_CURRENT_LIST_DIR}/zlink_framework_cppLocationsEtcdTargets.cmake\")\n"
    "endif()")
endif()

if(ZLINK_FRAMEWORK_CPP_WITH_POSTGRESQL)
  find_package(PostgreSQL 17 CONFIG QUIET)
  if(NOT TARGET PostgreSQL::PostgreSQL)
    find_package(PostgreSQL 17 REQUIRED MODULE)
  endif()
  add_subdirectory(extensions/framework-locations-postgresql)
  string(APPEND ZLINK_FRAMEWORK_OPTIONAL_LOCATION_EXPORTS
    "\nif(EXISTS \"\${CMAKE_CURRENT_LIST_DIR}/zlink_framework_cppLocationsPostgresqlTargets.cmake\")\n"
    "  find_package(PostgreSQL 17 CONFIG QUIET)\n"
    "  if(NOT TARGET PostgreSQL::PostgreSQL)\n"
    "    find_dependency(PostgreSQL 17 MODULE)\n"
    "  endif()\n"
    "  find_dependency(OpenSSL)\n"
    "  include(\"\${CMAKE_CURRENT_LIST_DIR}/zlink_framework_cppLocationsPostgresqlTargets.cmake\")\n"
    "endif()")
endif()

set(ZLINK_FRAMEWORK_CPP_PACKAGE_DEPENDENCY_PREFIX_PATH
  ${CMAKE_PREFIX_PATH})
# Every dependency the installed package config resolves with
# find_dependency must be reachable from the consumer prefix path.
foreach(dependency_dir IN ITEMS
    "${redis++_DIR}" "${hiredis_DIR}" "${libuv_DIR}"
    "${opentelemetry-cpp_DIR}" "${nlohmann_json_DIR}" "${Protobuf_DIR}"
    "${protobuf_DIR}" "${gRPC_DIR}" "${zlink_udp_issuer_DIR}")
  if(dependency_dir)
    list(APPEND ZLINK_FRAMEWORK_CPP_PACKAGE_DEPENDENCY_PREFIX_PATH
      "${dependency_dir}")
  endif()
endforeach()

if(ZLINK_FRAMEWORK_CPP_INSTALL_FRAMEWORK)
  install(TARGETS
    zlink_framework
    zlink_framework_provider_abstractions
    zlink_framework_codec_messagepack
    EXPORT zlink_framework_cppTargets
    COMPONENT Framework)
  install(TARGETS
    zlink_framework_codec_protobuf
    EXPORT zlink_framework_cppCodecProtobufTargets
    COMPONENT Framework)
  install(TARGETS
    zlink_framework_locations_redis
    EXPORT zlink_framework_cppLocationsRedisTargets
    COMPONENT Framework)
  if(ZLINK_FRAMEWORK_CPP_WITH_ETCD)
    install(TARGETS
      zlink_framework_locations_etcd
      EXPORT zlink_framework_cppLocationsEtcdTargets
      COMPONENT Framework)
  endif()
  if(ZLINK_FRAMEWORK_CPP_WITH_POSTGRESQL)
    install(TARGETS
      zlink_framework_locations_postgresql
      EXPORT zlink_framework_cppLocationsPostgresqlTargets
      COMPONENT Framework)
  endif()
  install(TARGETS
    zlink_http_client
    EXPORT zlink_http_client_cppTargets
    COMPONENT HttpClient)
  zlink_framework_cpp_restrict_installed_static_archive(zlink_framework Framework)
  zlink_framework_cpp_restrict_installed_static_archive(
    zlink_framework_provider_abstractions Framework)
  zlink_framework_cpp_restrict_installed_static_archive(
    zlink_framework_locations_redis Framework)
  if(ZLINK_FRAMEWORK_CPP_WITH_ETCD)
    zlink_framework_cpp_restrict_installed_static_archive(
      zlink_framework_locations_etcd Framework)
  endif()
  if(ZLINK_FRAMEWORK_CPP_WITH_POSTGRESQL)
    zlink_framework_cpp_restrict_installed_static_archive(
      zlink_framework_locations_postgresql Framework)
  endif()
  zlink_framework_cpp_restrict_installed_static_archive(zlink_http_client HttpClient)
endif()
if(ZLINK_FRAMEWORK_CPP_INSTALL_FRAMEWORK
    AND ZLINK_FRAMEWORK_CPP_STAGE_STANDALONE_DEPENDENCIES
    AND NOT ZLINK_FRAMEWORK_CPP_USE_BINDINGS_SOURCE)
  # The server Framework targets still use zlink::cpp. Preserve each dependency
  # config's original depth so its generated imported paths resolve in the archive.
  function(zlink_framework_cpp_stage_dependency_config found_dir)
    get_filename_component(_parent "${found_dir}" DIRECTORY)
    get_filename_component(_parent_name "${_parent}" NAME)
    if(_parent_name STREQUAL "cmake")
      get_filename_component(_grandparent "${_parent}" DIRECTORY)
      get_filename_component(_grandparent_name "${_grandparent}" NAME)
      set(_destination "${_grandparent_name}/cmake")
    else()
      set(_destination "${_parent_name}")
    endif()
    install(DIRECTORY "${found_dir}"
      DESTINATION "${_destination}" COMPONENT Framework)
  endfunction()

  function(zlink_framework_cpp_stage_debug_counterparts prefix found_files)
    foreach(_file IN LISTS found_files)
      file(RELATIVE_PATH _relative "${prefix}" "${_file}")
      set(_debug_file "${prefix}/debug/${_relative}")
      if(EXISTS "${_debug_file}")
        get_filename_component(_relative_dir "${_relative}" DIRECTORY)
        install(FILES "${_debug_file}"
          DESTINATION "debug/${_relative_dir}" COMPONENT Framework)
      endif()
    endforeach()
  endfunction()

  install(DIRECTORY "${ZLINK_FRAMEWORK_CPP_LOCAL_ZLINK_CPP_PREFIX}/include/"
    "${ZLINK_FRAMEWORK_CPP_LOCAL_ZLINK_CORE_PREFIX}/include/"
    DESTINATION ${CMAKE_INSTALL_INCLUDEDIR}
    COMPONENT Framework FILES_MATCHING PATTERN "*.hpp" PATTERN "*.h")
  file(GLOB _binding_libraries
    "${ZLINK_FRAMEWORK_CPP_LOCAL_ZLINK_CPP_PREFIX}/lib/libzlink_cpp.a"
    "${ZLINK_FRAMEWORK_CPP_LOCAL_ZLINK_CPP_PREFIX}/lib/zlink_cpp.lib"
    "${ZLINK_FRAMEWORK_CPP_LOCAL_ZLINK_CPP_PREFIX}/lib/libzlink_cpp.lib"
    "${ZLINK_FRAMEWORK_CPP_LOCAL_ZLINK_CPP_PREFIX}/lib/libzlink_cpp.dll.a")
  if(WIN32)
    file(GLOB _binding_import_libraries
      "${ZLINK_FRAMEWORK_CPP_LOCAL_ZLINK_CPP_PREFIX}/lib/*.lib"
      "${ZLINK_FRAMEWORK_CPP_LOCAL_ZLINK_CPP_PREFIX}/lib/*.dll.a")
    list(APPEND _binding_libraries ${_binding_import_libraries})
    list(REMOVE_DUPLICATES _binding_libraries)
  endif()
  if(NOT _binding_libraries)
    message(FATAL_ERROR "The installed zlink_cpp package has no link library")
  endif()
  install(FILES ${_binding_libraries}
    DESTINATION ${CMAKE_INSTALL_LIBDIR} COMPONENT Framework)
  zlink_framework_cpp_stage_debug_counterparts(
    "${ZLINK_FRAMEWORK_CPP_LOCAL_ZLINK_CPP_PREFIX}" "${_binding_libraries}")
  if(NOT zlink_cpp_DIR OR NOT zlink_DIR)
    message(FATAL_ERROR "The Framework archive needs findable zlink_cpp and zlink configs")
  endif()
  zlink_framework_cpp_stage_dependency_config("${zlink_cpp_DIR}")
  zlink_framework_cpp_stage_dependency_config("${zlink_DIR}")

  if(WIN32)
    install(DIRECTORY "${ZLINK_FRAMEWORK_CPP_LOCAL_ZLINK_CORE_PREFIX}/bin/"
      DESTINATION ${CMAKE_INSTALL_BINDIR}
      COMPONENT Framework FILES_MATCHING PATTERN "*.dll")
    file(GLOB _core_libraries
      "${ZLINK_FRAMEWORK_CPP_LOCAL_ZLINK_CORE_PREFIX}/lib/*.lib"
      "${ZLINK_FRAMEWORK_CPP_LOCAL_ZLINK_CORE_PREFIX}/bin/*.lib")
  elseif(APPLE)
    file(GLOB _core_libraries
      # Core's macOS archive carries its OpenSSL dylibs next to libzlink (@loader_path).
      "${ZLINK_FRAMEWORK_CPP_LOCAL_ZLINK_CORE_PREFIX}/lib/*.dylib"
      "${ZLINK_FRAMEWORK_CPP_LOCAL_ZLINK_CORE_PREFIX}/lib/libzlink.a")
  else()
    file(GLOB _core_libraries
      "${ZLINK_FRAMEWORK_CPP_LOCAL_ZLINK_CORE_PREFIX}/lib/libzlink.so*"
      "${ZLINK_FRAMEWORK_CPP_LOCAL_ZLINK_CORE_PREFIX}/lib/libzlink.a")
  endif()
  if(NOT _core_libraries)
    message(FATAL_ERROR "The installed Core package has no link library")
  endif()
  install(FILES ${_core_libraries}
    DESTINATION ${CMAKE_INSTALL_LIBDIR} COMPONENT Framework)
  zlink_framework_cpp_stage_debug_counterparts(
    "${ZLINK_FRAMEWORK_CPP_LOCAL_ZLINK_CORE_PREFIX}" "${_core_libraries}")

  # libzlink_framework links the issuer, so the archive must carry it. Core does
  # not ship it today; if it ever does, this file lands at the same path as
  # Core's, so the archive still holds one copy.
  if(TARGET zlink::udp_issuer)
    if(WIN32)
      set(_zlink_issuer_destination "${CMAKE_INSTALL_BINDIR}")
      install(FILES "$<TARGET_LINKER_FILE:zlink::udp_issuer>"
        DESTINATION "${CMAKE_INSTALL_LIBDIR}" COMPONENT Framework)
    else()
      set(_zlink_issuer_destination "${CMAKE_INSTALL_LIBDIR}")
    endif()
    install(FILES "$<TARGET_FILE:zlink::udp_issuer>"
      DESTINATION "${_zlink_issuer_destination}" COMPONENT Framework)
    if(zlink_udp_issuer_DIR)
      zlink_framework_cpp_stage_dependency_config("${zlink_udp_issuer_DIR}")
    endif()
  endif()
endif()
if(ZLINK_FRAMEWORK_CPP_INSTALL_FRAMEWORK)
  install(DIRECTORY common/include/
    DESTINATION ${CMAKE_INSTALL_INCLUDEDIR}
    COMPONENT Framework
    FILES_MATCHING PATTERN "*.hpp")
  install(DIRECTORY framework/include/
    DESTINATION ${CMAKE_INSTALL_INCLUDEDIR}
    COMPONENT Framework
    FILES_MATCHING PATTERN "*.hpp")
  install(DIRECTORY http-client/include/
    DESTINATION ${CMAKE_INSTALL_INCLUDEDIR}
    COMPONENT HttpClient
    FILES_MATCHING PATTERN "*.hpp")
  install(DIRECTORY extensions/framework-codec-protobuf/include/
    DESTINATION ${CMAKE_INSTALL_INCLUDEDIR}
    COMPONENT Framework
    FILES_MATCHING PATTERN "*.hpp")
  install(DIRECTORY extensions/framework-codec-messagepack/include/
    DESTINATION ${CMAKE_INSTALL_INCLUDEDIR}
    COMPONENT Framework
    FILES_MATCHING PATTERN "*.hpp")
  install(DIRECTORY extensions/framework-locations-redis/include/
    DESTINATION ${CMAKE_INSTALL_INCLUDEDIR}
    COMPONENT Framework
    FILES_MATCHING PATTERN "*.hpp")
  if(ZLINK_FRAMEWORK_CPP_WITH_ETCD)
    install(DIRECTORY extensions/framework-locations-etcd/include/
      DESTINATION ${CMAKE_INSTALL_INCLUDEDIR}
      COMPONENT Framework
      FILES_MATCHING PATTERN "*.hpp")
  endif()
  if(ZLINK_FRAMEWORK_CPP_WITH_POSTGRESQL)
    install(DIRECTORY extensions/framework-locations-postgresql/include/
      DESTINATION ${CMAKE_INSTALL_INCLUDEDIR}
      COMPONENT Framework
      FILES_MATCHING PATTERN "*.hpp")
  endif()
  install(EXPORT zlink_framework_cppTargets
    NAMESPACE zlink::
    DESTINATION ${CMAKE_INSTALL_LIBDIR}/cmake/zlink_framework_cpp
    COMPONENT Framework)
  install(EXPORT zlink_framework_cppCodecProtobufTargets
    NAMESPACE zlink::
    FILE zlink_framework_cppCodecProtobufTargets.cmake
    DESTINATION ${CMAKE_INSTALL_LIBDIR}/cmake/zlink_framework_cpp
    COMPONENT Framework)
  install(EXPORT zlink_framework_cppLocationsRedisTargets
    NAMESPACE zlink::
    FILE zlink_framework_cppLocationsRedisTargets.cmake
    DESTINATION ${CMAKE_INSTALL_LIBDIR}/cmake/zlink_framework_cpp
    COMPONENT Framework)
  if(ZLINK_FRAMEWORK_CPP_WITH_ETCD)
    install(EXPORT zlink_framework_cppLocationsEtcdTargets
      NAMESPACE zlink::
      FILE zlink_framework_cppLocationsEtcdTargets.cmake
      DESTINATION ${CMAKE_INSTALL_LIBDIR}/cmake/zlink_framework_cpp
      COMPONENT Framework)
  endif()
  if(ZLINK_FRAMEWORK_CPP_WITH_POSTGRESQL)
    install(EXPORT zlink_framework_cppLocationsPostgresqlTargets
      NAMESPACE zlink::
      FILE zlink_framework_cppLocationsPostgresqlTargets.cmake
      DESTINATION ${CMAKE_INSTALL_LIBDIR}/cmake/zlink_framework_cpp
      COMPONENT Framework)
  endif()
  install(EXPORT zlink_http_client_cppTargets
    NAMESPACE zlink::
    DESTINATION ${CMAKE_INSTALL_LIBDIR}/cmake/zlink_http_client_cpp
    COMPONENT HttpClient)
endif()

set(ZLINK_FRAMEWORK_CPP_CONFIG_IMPLEMENTATION_DEPENDENCIES "find_dependency(opentelemetry-cpp CONFIG COMPONENTS api)\n")
set(ZLINK_HTTP_CLIENT_CONFIG_IMPLEMENTATION_DEPENDENCIES "")
# The exported framework target names zlink::udp_issuer in shared builds too. Windows consumers
# copy the DLLs of $<TARGET_RUNTIME_DLLS>, which leaves out a target that is not defined.
if(TARGET zlink::udp_issuer)
  string(APPEND ZLINK_FRAMEWORK_CPP_CONFIG_IMPLEMENTATION_DEPENDENCIES
    "find_dependency(zlink_udp_issuer CONFIG)\n")
endif()
if(NOT ZLINK_FRAMEWORK_CPP_SHARED)
  string(CONCAT ZLINK_FRAMEWORK_CPP_CONFIG_IMPLEMENTATION_DEPENDENCIES
    "${ZLINK_FRAMEWORK_CPP_CONFIG_IMPLEMENTATION_DEPENDENCIES}"
    "find_dependency(yyjson CONFIG)\n"
    "${ZLINK_HTTP_CLIENT_EXPORT_OPENSSL_DEPENDENCY}\n"
    "${ZLINK_FRAMEWORK_REDIS_EXPORT_DEPENDENCIES}"
    "set(_zlink_saved_module_path \"\${CMAKE_MODULE_PATH}\")\n"
    "list(APPEND CMAKE_MODULE_PATH \"\${CMAKE_CURRENT_LIST_DIR}\")\n"
    "${ZLINK_FRAMEWORK_EXPORT_LZ4_DEPENDENCY}\n"
    "set(CMAKE_MODULE_PATH \"\${_zlink_saved_module_path}\")\n"
    "unset(_zlink_saved_module_path)")
  string(CONCAT ZLINK_HTTP_CLIENT_CONFIG_IMPLEMENTATION_DEPENDENCIES
    "${ZLINK_HTTP_CLIENT_EXPORT_OPENSSL_DEPENDENCY}")
endif()
if(ZLINK_FRAMEWORK_CPP_INSTALL_FRAMEWORK)
  install(FILES "${CMAKE_CURRENT_LIST_DIR}/cmake/Findlz4.cmake"
    DESTINATION ${CMAKE_INSTALL_LIBDIR}/cmake/zlink_framework_cpp COMPONENT Framework)
endif()

configure_package_config_file(
  "${CMAKE_CURRENT_LIST_DIR}/cmake/zlink_framework_cppConfig.cmake.in"
  "${CMAKE_CURRENT_BINARY_DIR}/zlink_framework_cppConfig.cmake"
  INSTALL_DESTINATION ${CMAKE_INSTALL_LIBDIR}/cmake/zlink_framework_cpp)
configure_package_config_file(
  "${CMAKE_CURRENT_LIST_DIR}/cmake/zlink_http_client_cppConfig.cmake.in"
  "${CMAKE_CURRENT_BINARY_DIR}/zlink_http_client_cppConfig.cmake"
  INSTALL_DESTINATION ${CMAKE_INSTALL_LIBDIR}/cmake/zlink_http_client_cpp)
if(ZLINK_FRAMEWORK_CPP_INSTALL_FRAMEWORK)
  install(FILES
    "${CMAKE_CURRENT_BINARY_DIR}/zlink_framework_cppConfig.cmake"
    DESTINATION ${CMAKE_INSTALL_LIBDIR}/cmake/zlink_framework_cpp
    COMPONENT Framework)
  install(FILES
    "${CMAKE_CURRENT_BINARY_DIR}/zlink_http_client_cppConfig.cmake"
    DESTINATION ${CMAKE_INSTALL_LIBDIR}/cmake/zlink_http_client_cpp
    COMPONENT HttpClient)
endif()

if(ZLINK_FRAMEWORK_CPP_INSTALL_FRAMEWORK)
  configure_package_config_file(
    "${CMAKE_CURRENT_LIST_DIR}/cmake/zlink_frameworkConfig.cmake.in"
    "${CMAKE_CURRENT_BINARY_DIR}/zlink_frameworkConfig.cmake"
    INSTALL_DESTINATION ${CMAKE_INSTALL_LIBDIR}/cmake/zlink_framework)
  write_basic_package_version_file(
    "${CMAKE_CURRENT_BINARY_DIR}/zlink_frameworkConfigVersion.cmake"
    VERSION ${PROJECT_VERSION} COMPATIBILITY SameMinorVersion)
  install(FILES
    "${CMAKE_CURRENT_BINARY_DIR}/zlink_frameworkConfig.cmake"
    "${CMAKE_CURRENT_BINARY_DIR}/zlink_frameworkConfigVersion.cmake"
    DESTINATION ${CMAKE_INSTALL_LIBDIR}/cmake/zlink_framework COMPONENT Framework)
endif()

if(CMAKE_SOURCE_DIR STREQUAL CMAKE_CURRENT_SOURCE_DIR)
  enable_testing()
endif()

if(ZLINK_FRAMEWORK_CPP_BUILD_FOUNDATION_TESTS OR ZLINK_FRAMEWORK_CPP_BUILD_TESTS)
  find_package(opentelemetry-cpp CONFIG REQUIRED COMPONENTS sdk)

  find_package(GTest QUIET)
  if(NOT GTest_FOUND)
    set(INSTALL_GTEST OFF CACHE BOOL "" FORCE)
    set(BUILD_GMOCK ON CACHE BOOL "" FORCE)
    FetchContent_Declare(
      googletest
      URL https://github.com/google/googletest/archive/refs/tags/v1.14.0.zip
      DOWNLOAD_EXTRACT_TIMESTAMP TRUE)
    FetchContent_MakeAvailable(googletest)
  endif()
  if(TARGET gtest AND NOT TARGET GTest::gtest)
    add_library(GTest::gtest ALIAS gtest)
  endif()
  if(TARGET gmock AND NOT TARGET GTest::gmock)
    add_library(GTest::gmock ALIAS gmock)
  endif()
  include("${ZLINK_FRAMEWORK_CPP_DIR}/cmake/zlink-cpp-test-programs.cmake")

  zlink_framework_cpp_add_shared_test_sources(zlink_cpp_framework_m6c_authority_fixture
    tests/support/m6c_public_authority_fixture.cpp)
  target_link_libraries(zlink_cpp_framework_m6c_authority_fixture PRIVATE zlink::framework)
  target_include_directories(zlink_cpp_framework_m6c_authority_fixture PRIVATE
    ${ZLINK_FRAMEWORK_CPP_DIR}/framework/src
    ${ZLINK_FRAMEWORK_CPP_WIRE_DIR}/generated/cpp)
endif()

if(ZLINK_FRAMEWORK_CPP_BUILD_FOUNDATION_TESTS)
  add_executable(test_cpp_framework_allocation_counter
    tests/Zlink.Framework.UnitTests/test_cpp_framework_allocation_counter.cpp
    tests/support/allocation_counter.cpp)
  target_compile_features(test_cpp_framework_allocation_counter PRIVATE cxx_std_20)
  zlink_framework_cpp_add_test(NAME test_cpp_framework_allocation_counter
    COMMAND test_cpp_framework_allocation_counter
    LABELS "framework-unit;framework-foundation" TIMEOUT 30)

  get_target_property(_typed_json_include nlohmann_json::nlohmann_json INTERFACE_INCLUDE_DIRECTORIES)
  foreach(_case RANGE 0 18)
    add_test(NAME test_cpp_framework_typed_json_compile_fail_${_case}
      COMMAND ${CMAKE_COMMAND}
        -DCOMPILER=${CMAKE_CXX_COMPILER} -DMSVC=${MSVC} -DCASE=${_case}
        -DCOMMON_INCLUDE=${CMAKE_CURRENT_SOURCE_DIR}/common/include
        -DJSON_INCLUDE=${_typed_json_include}
        -DSOURCE=${CMAKE_CURRENT_SOURCE_DIR}/tests/Zlink.Framework.UnitTests/typed_json_compile_fail.cpp
        -DLOG=${CMAKE_CURRENT_BINARY_DIR}/typed-json-compile-fail-${_case}.log
        -P ${CMAKE_CURRENT_SOURCE_DIR}/cmake/typed-json-compile-fail.cmake)
    set_tests_properties(test_cpp_framework_typed_json_compile_fail_${_case}
      PROPERTIES LABELS "framework-unit;protocol;unit" TIMEOUT 30)
  endforeach()

  if(CMAKE_CXX_COMPILER_ID MATCHES "GNU|Clang")
    add_executable(test_cpp_framework_typed_json_noexception
      tests/Zlink.Framework.UnitTests/test_cpp_framework_typed_json_noexception.cpp)
    zlink_framework_cpp_enable_test_unused_result_errors(test_cpp_framework_typed_json_noexception)
    target_link_libraries(test_cpp_framework_typed_json_noexception PRIVATE zlink::stream_connector)
    target_include_directories(test_cpp_framework_typed_json_noexception PRIVATE framework/include)
    target_compile_options(test_cpp_framework_typed_json_noexception PRIVATE -fno-exceptions -UNDEBUG)
    add_test(NAME test_cpp_framework_typed_json_noexception COMMAND test_cpp_framework_typed_json_noexception)
    set_tests_properties(test_cpp_framework_typed_json_noexception PROPERTIES LABELS "framework-unit;protocol;unit" TIMEOUT 30)
  endif()

  foreach(_json_connector_variant core extension)
    set(_json_connector_test test_cpp_framework_typed_json_connector_${_json_connector_variant})
    add_executable(${_json_connector_test}
      tests/Zlink.Framework.UnitTests/test_cpp_framework_typed_json_connector.cpp)
    zlink_framework_cpp_enable_test_unused_result_errors(${_json_connector_test})
    target_link_libraries(${_json_connector_test} PRIVATE zlink::stream_connector)
    target_include_directories(${_json_connector_test} PRIVATE framework/include)
    if(_json_connector_variant STREQUAL "extension")
      target_compile_definitions(${_json_connector_test} PRIVATE WITH_EXTENSION)
    endif()
    add_test(NAME ${_json_connector_test} COMMAND ${_json_connector_test})
    set_tests_properties(${_json_connector_test} PROPERTIES LABELS "framework-unit;protocol;unit" TIMEOUT 30)
  endforeach()

  include(cmake/typed-json-allocations.cmake)

  add_executable(test_cpp_framework_typed_json_message_pack
    tests/Zlink.Framework.UnitTests/test_cpp_framework_typed_json_message_pack.cpp)
  zlink_framework_cpp_enable_test_unused_result_errors(test_cpp_framework_typed_json_message_pack)
  target_link_libraries(test_cpp_framework_typed_json_message_pack PRIVATE
    zlink::stream_connector zlink::framework_codec_messagepack zlink::framework_codec_protobuf)
  target_compile_definitions(test_cpp_framework_typed_json_message_pack PRIVATE
    ZLINK_FIXTURES="${CMAKE_CURRENT_SOURCE_DIR}/../../test/fixtures")
  target_include_directories(test_cpp_framework_typed_json_message_pack PRIVATE framework/include)
  if(MSVC)
    target_compile_options(test_cpp_framework_typed_json_message_pack PRIVATE /UNDEBUG)
  else()
    target_compile_options(test_cpp_framework_typed_json_message_pack PRIVATE -UNDEBUG)
  endif()
  add_test(NAME test_cpp_framework_typed_json_message_pack COMMAND test_cpp_framework_typed_json_message_pack)
  set_tests_properties(test_cpp_framework_typed_json_message_pack PROPERTIES LABELS "framework-unit;protocol;unit" TIMEOUT 30)

  zlink_framework_cpp_add_test_program(test_cpp_framework_typed_json
    tests/Zlink.Framework.UnitTests/test_cpp_framework_typed_json.cpp)
  target_link_libraries(test_cpp_framework_typed_json PRIVATE zlink_framework zlink::stream_connector)
  zlink_framework_cpp_add_test(NAME test_cpp_framework_typed_json
    COMMAND test_cpp_framework_typed_json
    LABELS "framework-unit;protocol" TIMEOUT 30)

  add_executable(test_cpp_framework_result_lifetime
    tests/Zlink.Framework.UnitTests/test_cpp_framework_result_lifetime.cpp)
  target_compile_features(test_cpp_framework_result_lifetime PRIVATE cxx_std_20)
  target_include_directories(test_cpp_framework_result_lifetime PRIVATE
    ${ZLINK_FRAMEWORK_CPP_DIR}/framework/include)
  zlink_framework_cpp_add_test(NAME test_cpp_framework_result_lifetime
    COMMAND test_cpp_framework_result_lifetime LABELS "framework-unit;framework-foundation" TIMEOUT 30)

  add_executable(test_cpp_framework_error_mapping
    tests/Zlink.Framework.UnitTests/test_cpp_framework_error_mapping.cpp
    framework/src/runtime/messaging/request_failure_mapper.cpp)
  target_compile_features(test_cpp_framework_error_mapping PRIVATE cxx_std_20)
  target_include_directories(test_cpp_framework_error_mapping PRIVATE
    ${ZLINK_FRAMEWORK_CPP_DIR}/framework/include
    ${ZLINK_FRAMEWORK_CPP_DIR}/framework/src
    ${ZLINK_FRAMEWORK_CPP_WIRE_DIR}/generated/cpp)
  target_link_libraries(test_cpp_framework_error_mapping PRIVATE
    zlink::cpp nlohmann_json::nlohmann_json opentelemetry-cpp::api
    zlink_framework_service_wire_proto)
  zlink_framework_cpp_add_test(NAME test_cpp_framework_error_mapping
    COMMAND test_cpp_framework_error_mapping LABELS "framework-unit;framework-foundation;protocol" TIMEOUT 30)

  add_executable(test_cpp_framework_submit_result_contract
    tests/Zlink.Framework.ContractTests/test_cpp_framework_submit_result_contract.cpp
    framework/src/runtime/backend/raw_dealer_port.cpp
    framework/src/runtime/messaging/request_failure_mapper.cpp)
  target_compile_features(test_cpp_framework_submit_result_contract PRIVATE cxx_std_20)
  target_include_directories(test_cpp_framework_submit_result_contract PRIVATE
    ${ZLINK_FRAMEWORK_CPP_DIR}/framework/include
    ${ZLINK_FRAMEWORK_CPP_DIR}/framework/src
    ${ZLINK_FRAMEWORK_CPP_WIRE_DIR}/generated/cpp)
  target_link_libraries(test_cpp_framework_submit_result_contract PRIVATE
    zlink_framework
    zlink::framework_provider_abstractions
    zlink::cpp
    opentelemetry-cpp::api
    Threads::Threads)
  zlink_framework_cpp_add_test(
    NAME test_cpp_framework_submit_result_contract
    COMMAND test_cpp_framework_submit_result_contract
    LABELS "framework-contract;framework-unit;framework-foundation;raw-binding"
    TIER unit
    TIMEOUT 30)

  add_executable(test_cpp_framework_raw_route_port_contract
    tests/Zlink.Framework.ContractTests/test_cpp_framework_raw_route_port_contract.cpp
    framework/src/runtime/backend/raw_route_port.cpp
    tests/support/allocation_counter.cpp)
  target_compile_features(test_cpp_framework_raw_route_port_contract PRIVATE cxx_std_20)
  target_include_directories(test_cpp_framework_raw_route_port_contract PRIVATE
    ${ZLINK_FRAMEWORK_CPP_DIR}/framework/include
    ${ZLINK_FRAMEWORK_CPP_DIR}/framework/src)
  target_link_libraries(test_cpp_framework_raw_route_port_contract PRIVATE
    zlink_framework
    zlink::cpp
    Threads::Threads)
  zlink_framework_cpp_add_test(
    NAME test_cpp_framework_raw_route_port_contract
    COMMAND test_cpp_framework_raw_route_port_contract
    LABELS "framework-contract;framework-unit;framework-foundation;raw-binding"
    TIER unit
    TIMEOUT 30)

  zlink_framework_cpp_add_test_program(test_cpp_framework_service_wire_codec
    tests/Zlink.Framework.UnitTests/test_cpp_framework_service_wire_codec.cpp)
  target_sources(test_cpp_framework_service_wire_codec PRIVATE
    tests/Zlink.Framework.UnitTests/test_cpp_framework_service_wire_codec_controls.cpp
    tests/Zlink.Framework.UnitTests/test_cpp_framework_service_wire_codec_payload.cpp)
  target_compile_features(test_cpp_framework_service_wire_codec PRIVATE cxx_std_20)
  target_include_directories(test_cpp_framework_service_wire_codec PRIVATE
    ${ZLINK_FRAMEWORK_CPP_DIR}/framework/include
    ${ZLINK_FRAMEWORK_CPP_DIR}/framework/src
    ${ZLINK_FRAMEWORK_CPP_WIRE_DIR}/generated/cpp
    ${CMAKE_CURRENT_BINARY_DIR}
    ${ZLINK_FRAMEWORK_CPP_SERVICE_WIRE_VALIDATOR_DIR})
  target_link_libraries(test_cpp_framework_service_wire_codec PRIVATE
    zlink::framework
    zlink::framework_provider_abstractions
    nlohmann_json::nlohmann_json
    opentelemetry-cpp::api
    Threads::Threads)
  add_dependencies(test_cpp_framework_service_wire_codec
    zlink_framework_channel_header_proto zlink_framework_service_wire_proto)
  zlink_framework_cpp_add_test(
    NAME test_cpp_framework_service_wire_codec
    COMMAND test_cpp_framework_service_wire_codec
    LABELS "framework-unit;framework-foundation;protocol"
    TIMEOUT 30)
  zlink_framework_cpp_add_test(
    NAME test_cpp_framework_service_wire_command40_deadline
    COMMAND test_cpp_framework_service_wire_codec --command40-deadline
    LABELS "framework-unit;framework-foundation;protocol"
    TIMEOUT 30)
  zlink_framework_cpp_add_test(
    NAME test_cpp_framework_service_wire_command42_target
    COMMAND test_cpp_framework_service_wire_codec --command42-target
    LABELS "framework-unit;framework-foundation;protocol"
    TIMEOUT 30)

  zlink_framework_cpp_add_test_program(test_cpp_framework_client_server_wire
    tests/Zlink.Framework.UnitTests/test_cpp_framework_client_server_wire.cpp)
  target_include_directories(test_cpp_framework_client_server_wire PRIVATE
    ${ZLINK_FRAMEWORK_CPP_DIR}/framework/src
    ${ZLINK_FRAMEWORK_CPP_WIRE_DIR}/generated/cpp
    ${ZLINK_FRAMEWORK_CPP_SERVICE_WIRE_VALIDATOR_DIR}
    ${CMAKE_CURRENT_BINARY_DIR})
  target_link_libraries(test_cpp_framework_client_server_wire PRIVATE
    zlink::framework protobuf::libprotobuf nlohmann_json::nlohmann_json)
  add_dependencies(test_cpp_framework_client_server_wire zlink_framework_service_wire_proto)
  zlink_framework_cpp_add_test(
    NAME test_cpp_framework_client_server_wire
    COMMAND test_cpp_framework_client_server_wire
    LABELS "framework-unit;framework-client-server;protocol"
    TIER unit
    TIMEOUT 30)

  zlink_framework_cpp_add_test_program(test_cpp_framework_instance_spot_service_record
    tests/Zlink.Framework.UnitTests/test_cpp_framework_instance_spot_service_record.cpp)
  target_include_directories(test_cpp_framework_instance_spot_service_record PRIVATE
    ${ZLINK_FRAMEWORK_CPP_DIR}/framework/src
    ${ZLINK_FRAMEWORK_CPP_WIRE_DIR}/generated/cpp
    ${CMAKE_CURRENT_BINARY_DIR})
  target_link_libraries(test_cpp_framework_instance_spot_service_record PRIVATE
    zlink::framework protobuf::libprotobuf nlohmann_json::nlohmann_json)
  add_dependencies(test_cpp_framework_instance_spot_service_record zlink_framework_service_wire_proto)
  zlink_framework_cpp_add_test(
    NAME test_cpp_framework_instance_spot_service_record
    COMMAND test_cpp_framework_instance_spot_service_record
    LABELS "framework-unit;framework-foundation;protocol"
    TIER unit
    TIMEOUT 30)

  zlink_framework_cpp_add_test_program(test_cpp_framework_service_wire_proto_roundtrip
    tests/Zlink.Framework.UnitTests/test_cpp_framework_service_wire_proto_roundtrip.cpp)
  target_compile_features(test_cpp_framework_service_wire_proto_roundtrip PRIVATE cxx_std_20)
  target_include_directories(test_cpp_framework_service_wire_proto_roundtrip PRIVATE
    ${ZLINK_FRAMEWORK_CPP_DIR}/framework/src
    ${ZLINK_FRAMEWORK_CPP_WIRE_DIR}/generated/cpp
    ${CMAKE_CURRENT_BINARY_DIR}
    ${ZLINK_FRAMEWORK_CPP_SERVICE_WIRE_VALIDATOR_DIR})
  target_link_libraries(test_cpp_framework_service_wire_proto_roundtrip PRIVATE
    zlink::framework
    protobuf::libprotobuf
    nlohmann_json::nlohmann_json)
  add_dependencies(test_cpp_framework_service_wire_proto_roundtrip zlink_framework_service_wire_proto)
  zlink_framework_cpp_add_test(
    NAME test_cpp_framework_service_wire_proto_roundtrip
    COMMAND test_cpp_framework_service_wire_proto_roundtrip
    LABELS "framework-unit;framework-foundation;protocol"
    TIMEOUT 30)

  add_executable(test_cpp_framework_endpoint_notation
    tests/Zlink.Framework.UnitTests/test_cpp_framework_endpoint_notation.cpp)
  target_compile_features(test_cpp_framework_endpoint_notation PRIVATE cxx_std_20)
  target_include_directories(test_cpp_framework_endpoint_notation PRIVATE
    ${ZLINK_FRAMEWORK_CPP_DIR}/framework/include
    ${ZLINK_FRAMEWORK_CPP_DIR}/framework/src)
  zlink_framework_cpp_add_test(
    NAME test_cpp_framework_endpoint_notation
    COMMAND test_cpp_framework_endpoint_notation
    LABELS "framework-unit;framework-foundation;protocol"
    TIMEOUT 30)

  zlink_framework_cpp_add_test_program(test_cpp_framework_authority_key_codec
    tests/Zlink.Framework.UnitTests/test_cpp_framework_authority_key_codec.cpp)
  target_compile_features(test_cpp_framework_authority_key_codec PRIVATE cxx_std_20)
  target_include_directories(test_cpp_framework_authority_key_codec PRIVATE
    ${ZLINK_FRAMEWORK_CPP_DIR}/framework/include
    ${ZLINK_FRAMEWORK_CPP_DIR}/framework/src)
  target_link_libraries(test_cpp_framework_authority_key_codec PRIVATE
    zlink::framework
    nlohmann_json::nlohmann_json)
  zlink_framework_cpp_add_test(
    NAME test_cpp_framework_authority_key_codec
    COMMAND test_cpp_framework_authority_key_codec
    LABELS "framework-unit;framework-foundation;protocol"
    TIMEOUT 30)

  zlink_framework_cpp_add_test_program(test_cpp_framework_relocation_envelope_golden
    tests/Zlink.Framework.UnitTests/test_cpp_framework_relocation_envelope_golden.cpp)
  target_compile_features(test_cpp_framework_relocation_envelope_golden PRIVATE cxx_std_20)
  target_include_directories(test_cpp_framework_relocation_envelope_golden PRIVATE
    ${ZLINK_FRAMEWORK_CPP_DIR}/framework/include
    ${ZLINK_FRAMEWORK_CPP_DIR}/framework/src
    ${ZLINK_FRAMEWORK_CPP_WIRE_DIR}/generated/cpp
    ${CMAKE_CURRENT_BINARY_DIR})
  add_dependencies(test_cpp_framework_relocation_envelope_golden zlink_framework_service_wire_proto)
  target_link_libraries(test_cpp_framework_relocation_envelope_golden PRIVATE
    nlohmann_json::nlohmann_json
    zlink::framework
    protobuf::libprotobuf
    Threads::Threads)
  zlink_framework_cpp_add_test(
    NAME test_cpp_framework_relocation_envelope_golden
    COMMAND test_cpp_framework_relocation_envelope_golden
    LABELS "framework-unit;framework-foundation;protocol"
    TIMEOUT 30)

  zlink_framework_cpp_add_test_program(test_cpp_framework_authority_record_data_lost
    tests/Zlink.Framework.UnitTests/test_cpp_framework_authority_record_data_lost.cpp)
  target_include_directories(test_cpp_framework_authority_record_data_lost PRIVATE
    ${ZLINK_FRAMEWORK_CPP_DIR}/framework/src
    ${ZLINK_FRAMEWORK_CPP_WIRE_DIR}/generated/cpp)
  target_link_libraries(test_cpp_framework_authority_record_data_lost PRIVATE
    zlink::framework nlohmann_json::nlohmann_json)
  zlink_framework_cpp_add_test(
    NAME test_cpp_framework_authority_record_data_lost
    COMMAND test_cpp_framework_authority_record_data_lost
    LABELS "framework-unit;framework-foundation;framework-location"
    TIER unit
    TIMEOUT 30)

  zlink_framework_cpp_add_test_program(test_cpp_framework_actor_authority_payload
    tests/Zlink.Framework.UnitTests/test_cpp_framework_actor_authority_payload.cpp)
  target_compile_features(test_cpp_framework_actor_authority_payload PRIVATE cxx_std_20)
  target_include_directories(test_cpp_framework_actor_authority_payload PRIVATE
    ${ZLINK_FRAMEWORK_CPP_DIR}/framework/include
    ${ZLINK_FRAMEWORK_CPP_DIR}/framework/src)
  target_link_libraries(test_cpp_framework_actor_authority_payload PRIVATE
    nlohmann_json::nlohmann_json
    zlink::framework)
  zlink_framework_cpp_add_test(
    NAME test_cpp_framework_actor_authority_payload
    COMMAND test_cpp_framework_actor_authority_payload
    LABELS "framework-unit;framework-contract;protocol"
    TIER unit
    TIMEOUT 30)

  zlink_framework_cpp_add_test_program(test_cpp_framework_store_record_golden
    tests/Zlink.Framework.UnitTests/test_cpp_framework_store_record_golden.cpp)
  target_compile_features(test_cpp_framework_store_record_golden PRIVATE cxx_std_20)
  target_include_directories(test_cpp_framework_store_record_golden PRIVATE
    ${ZLINK_FRAMEWORK_CPP_DIR}/framework/include
    ${ZLINK_FRAMEWORK_CPP_DIR}/framework/src
    ${ZLINK_FRAMEWORK_CPP_DIR}/extensions/framework-locations-redis/include
    ${ZLINK_FRAMEWORK_CPP_DIR}/connector/core/include)
  target_link_libraries(test_cpp_framework_store_record_golden PRIVATE
    nlohmann_json::nlohmann_json
    zlink::framework
    Threads::Threads)
  zlink_framework_cpp_add_test(
    NAME test_cpp_framework_store_record_golden
    COMMAND test_cpp_framework_store_record_golden
    LABELS "framework-unit;framework-foundation;protocol"
    TIMEOUT 30)

  add_executable(test_cpp_framework_offload_executor
    tests/Zlink.Framework.UnitTests/test_cpp_framework_offload_executor.cpp
    framework/src/runtime/dispatch/offload_executor.cpp
    tests/support/allocation_counter.cpp)
  target_compile_features(test_cpp_framework_offload_executor PRIVATE cxx_std_20)
  target_include_directories(test_cpp_framework_offload_executor PRIVATE
    ${ZLINK_FRAMEWORK_CPP_DIR}/framework/src
    ${ZLINK_FRAMEWORK_CPP_DIR}/tests/support)
  target_link_libraries(test_cpp_framework_offload_executor PRIVATE zlink::framework Threads::Threads)
  if(CMAKE_SYSTEM_NAME STREQUAL "Linux" AND CMAKE_CXX_COMPILER_ID STREQUAL "GNU")
    target_compile_definitions(test_cpp_framework_offload_executor PRIVATE ZLINK_TEST_WRAP_NOTIFY_ONE)
    target_link_options(test_cpp_framework_offload_executor PRIVATE
      "LINKER:--wrap=_ZNSt18condition_variable10notify_oneEv")
  endif()
  zlink_framework_cpp_add_test(
    NAME test_cpp_framework_offload_executor
    COMMAND test_cpp_framework_offload_executor
    LABELS "framework-unit;execution;resource"
    TIER unit
    TIMEOUT 30)

  add_executable(test_cpp_framework_operation_registry
    tests/Zlink.Framework.UnitTests/test_cpp_framework_operation_registry.cpp
    tests/support/allocation_counter.cpp
    framework/src/runtime/foundation/operation_registry.cpp
    framework/src/runtime/execution/state_lane.cpp
    framework/src/runtime/dispatch/offload_executor.cpp)
  target_compile_features(test_cpp_framework_operation_registry PRIVATE cxx_std_20)
  target_include_directories(test_cpp_framework_operation_registry PRIVATE
    ${ZLINK_FRAMEWORK_CPP_DIR}/framework/src
    ${ZLINK_FRAMEWORK_CPP_DIR}/tests/support)
  target_link_libraries(test_cpp_framework_operation_registry PRIVATE
    zlink_framework_service_wire_proto
    zlink::framework
    zlink::framework_provider_abstractions
    zlink::cpp
    opentelemetry-cpp::metrics
    Threads::Threads
    nlohmann_json::nlohmann_json)
  add_executable(test_cpp_framework_available_processor_count
    tests/Zlink.Framework.UnitTests/test_cpp_framework_available_processor_count.cpp)
  target_compile_features(test_cpp_framework_available_processor_count PRIVATE cxx_std_20)
  target_include_directories(test_cpp_framework_available_processor_count PRIVATE
    ${ZLINK_FRAMEWORK_CPP_DIR}/framework/src)
  target_link_libraries(test_cpp_framework_available_processor_count PRIVATE
    zlink::framework_provider_abstractions Threads::Threads)
  zlink_framework_cpp_add_test(
    NAME test_cpp_framework_available_processor_count
    COMMAND test_cpp_framework_available_processor_count
    LABELS "framework-unit;execution;resource"
    TIMEOUT 30)

  add_executable(bench_cpp_framework_registry_requests
    tests/Zlink.Framework.UnitTests/bench_cpp_framework_registry_requests.cpp
    tests/support/allocation_counter.cpp
    framework/src/runtime/foundation/operation_registry.cpp
    framework/src/runtime/execution/state_lane.cpp
    framework/src/runtime/dispatch/offload_executor.cpp)
  target_compile_features(bench_cpp_framework_registry_requests PRIVATE cxx_std_20)
  target_include_directories(bench_cpp_framework_registry_requests PRIVATE
    ${ZLINK_FRAMEWORK_CPP_DIR}/framework/src
    ${ZLINK_FRAMEWORK_CPP_DIR}/tests/support)
  target_link_libraries(bench_cpp_framework_registry_requests PRIVATE
    zlink_framework_service_wire_proto
    zlink::framework
    nlohmann_json::nlohmann_json
    zlink::framework_provider_abstractions zlink::cpp opentelemetry-cpp::metrics Threads::Threads)

  add_executable(bench_cpp_framework_dealer_requests
    tests/Zlink.Framework.UnitTests/bench_cpp_framework_dealer_requests.cpp
    tests/support/allocation_counter.cpp)
  target_compile_features(bench_cpp_framework_dealer_requests PRIVATE cxx_std_20)
  target_include_directories(bench_cpp_framework_dealer_requests PRIVATE
    ${ZLINK_FRAMEWORK_CPP_DIR}/framework/src
    ${ZLINK_FRAMEWORK_CPP_DIR}/tests/support)
  target_link_libraries(bench_cpp_framework_dealer_requests PRIVATE zlink_framework Threads::Threads)

  zlink_framework_cpp_add_test(
    NAME test_cpp_framework_operation_registry
    COMMAND test_cpp_framework_operation_registry
    LABELS "framework-unit;framework-foundation;operation;resource"
    TIMEOUT 30)
  zlink_framework_cpp_add_test(
    NAME test_cpp_framework_registry_shutdown_cleanup_owner
    COMMAND test_cpp_framework_operation_registry --shutdown-cleanup-owner
    LABELS "framework-contract;operation;resource"
    TIMEOUT 30)
  zlink_framework_cpp_add_test(
    NAME test_cpp_framework_registry_expiry_owner_result
    COMMAND test_cpp_framework_operation_registry --expiry-owner-result
    LABELS "framework-contract;operation;resource"
    TIMEOUT 30)
  zlink_framework_cpp_add_test(
    NAME test_cpp_framework_registry_no_hop
    COMMAND test_cpp_framework_operation_registry --registry-no-hop
    LABELS "framework-contract;operation;resource"
    TIMEOUT 30)
  zlink_framework_cpp_add_test(
    NAME test_cpp_framework_registry_no_global_thread
    COMMAND test_cpp_framework_operation_registry --no-global-registry-thread
    LABELS "framework-contract;operation;resource"
    TIMEOUT 30)

  zlink_framework_cpp_add_test(
    NAME test_cpp_framework_registry_publication_failure
    COMMAND test_cpp_framework_operation_registry --publication-failure
    LABELS "framework-contract;operation;resource"
    TIMEOUT 30)

  zlink_framework_cpp_add_test(
    NAME test_cpp_framework_request_deadline_index_contract
    COMMAND test_cpp_framework_operation_registry --request-deadline
    LABELS "framework-contract;operation;resource"
    TIMEOUT 30)

  zlink_framework_cpp_add_test(
    NAME test_cpp_framework_completion_dispatcher_shutdown
    COMMAND test_cpp_framework_operation_registry --dispatcher-shutdown
    LABELS "framework-unit;framework-foundation;operation;resource"
    TIMEOUT 30)

  zlink_framework_cpp_add_test(
    NAME test_cpp_framework_completion_dispatcher_lifetime
    COMMAND test_cpp_framework_operation_registry --dispatcher-lifetime
    LABELS "framework-unit;framework-regression;framework-foundation;operation;resource"
    TIMEOUT 30)

  add_executable(test_cpp_framework_m6a_runtime
    tests/Zlink.Framework.UnitTests/test_cpp_framework_m6a_request_submit_cost.cpp
    tests/Zlink.Framework.UnitTests/test_cpp_framework_m6a_send_forwarding_allocations.cpp
    tests/Zlink.Framework.UnitTests/test_cpp_framework_m6a_bound_session_bind.cpp
    tests/Zlink.Framework.UnitTests/test_cpp_framework_m6a_mesh_standby.cpp
    tests/Zlink.Framework.UnitTests/test_cpp_framework_m6a_actor_create.cpp
    tests/Zlink.Framework.UnitTests/test_cpp_framework_m6a_mesh_admission.cpp
    tests/Zlink.Framework.UnitTests/test_cpp_framework_m6a_mailbox.cpp
    tests/Zlink.Framework.UnitTests/test_cpp_framework_m6a_transport_liveness.cpp
    tests/Zlink.Framework.UnitTests/test_cpp_framework_m6a_descriptor_watch.cpp
    tests/Zlink.Framework.UnitTests/test_cpp_framework_m6a_classic_fanout.cpp
    tests/Zlink.Framework.UnitTests/test_cpp_framework_m6a_client_server.cpp
    tests/Zlink.Framework.UnitTests/test_cpp_framework_m6a_owner_rejection_observability.cpp
    tests/Zlink.Framework.UnitTests/test_cpp_framework_m6a_relocation_prepare.cpp
    tests/Zlink.Framework.UnitTests/test_cpp_framework_m6a_authority_generation.cpp
    tests/Zlink.Framework.UnitTests/test_cpp_framework_m6a_actor_join.cpp
    tests/Zlink.Framework.UnitTests/test_cpp_framework_m6a_runtime_main.cpp
    tests/support/m6a_actor_create_request.cpp
    tests/support/m6a_bound_session_fixture.cpp
    tests/support/m6a_actor_join_request.cpp
    tests/support/m6a_mesh_fixture.cpp
    tests/support/m6a_native_calls.cpp
    tests/support/m6a_relocation_prepare_request.cpp
    tests/support/allocation_counter.cpp)
  target_compile_features(test_cpp_framework_m6a_runtime PRIVATE cxx_std_20)
  target_include_directories(test_cpp_framework_m6a_runtime PRIVATE
    ${ZLINK_FRAMEWORK_CPP_DIR}/framework/src
    ${CMAKE_CURRENT_BINARY_DIR}
    ${ZLINK_FRAMEWORK_CPP_WIRE_DIR}/generated/cpp)
  add_dependencies(test_cpp_framework_m6a_runtime zlink_framework_service_wire_proto)
  target_link_libraries(test_cpp_framework_m6a_runtime PRIVATE
    opentelemetry-cpp::metrics
    zlink_framework_m6a_runtime
    zlink_framework
    Threads::Threads)
  zlink_framework_cpp_add_test(
    NAME test_cpp_framework_liveness_not_found_contract
    COMMAND test_cpp_framework_m6a_runtime --liveness-not-found-contract
    LABELS "framework-unit;framework-contract;liveness;raw-binding"
    TIER unit
    TIMEOUT 30)
  zlink_framework_cpp_add_test(
    NAME test_cpp_framework_liveness_physical_close
    COMMAND test_cpp_framework_m6a_runtime --liveness-physical-close
    LABELS "framework-unit;liveness"
    TIMEOUT 30)
  zlink_framework_cpp_add_test(
    NAME test_cpp_framework_m6a_runtime
    COMMAND test_cpp_framework_m6a_runtime
    LABELS "framework-unit;framework-m6-runtime;topology;mailbox;liveness;raw-binding"
    TIMEOUT 30)
  zlink_framework_cpp_add_test(
    NAME test_cpp_framework_standby_promotion_observed_send
    COMMAND test_cpp_framework_m6a_runtime --only native-standby-ready 1
    LABELS "framework-unit;topology;raw-binding"
    TIMEOUT 30)
  zlink_framework_cpp_add_test(
    NAME test_cpp_framework_standby_promotion_readmission
    COMMAND test_cpp_framework_m6a_runtime --only standby 1
    LABELS "framework-unit;topology;raw-binding"
    TIMEOUT 30)
  if(ZLINK_FRAMEWORK_CPP_TEST_PROBES)
    zlink_framework_cpp_add_test(
      NAME test_cpp_framework_m6a_admit_hello
      COMMAND test_cpp_framework_m6a_runtime --only admit-hello 1
      LABELS "framework-unit;topology;raw-binding"
      TIMEOUT 30)
  endif()
  zlink_framework_cpp_add_test(
    NAME test_cpp_framework_owner_rejection_observability
    COMMAND test_cpp_framework_m6a_runtime
      --owner-rejection-observability
    LABELS "framework-unit"
    TIMEOUT 0)

  zlink_framework_cpp_add_test(
    NAME test_cpp_framework_r6_join_owner_loss
    COMMAND test_cpp_framework_m6a_runtime
      --r6-join-owner-loss
    LABELS "framework-unit;framework-regression"
    TIMEOUT 30)

  zlink_framework_cpp_add_test_program(test_cpp_framework_mesh_shutdown_seal
    tests/Zlink.Framework.UnitTests/test_cpp_framework_mesh_shutdown_seal.cpp)
  if(CMAKE_SYSTEM_NAME STREQUAL "Linux")
    add_executable(test_cpp_framework_close_failure
      tests/Zlink.Framework.UnitTests/test_cpp_framework_close_failure.cpp)
    target_compile_features(test_cpp_framework_close_failure PRIVATE cxx_std_20)
    target_compile_options(test_cpp_framework_close_failure PRIVATE -UNDEBUG)
    target_include_directories(test_cpp_framework_close_failure PRIVATE
      ${ZLINK_FRAMEWORK_CPP_DIR}/framework/include
      ${ZLINK_FRAMEWORK_CPP_DIR}/framework/src
      ${ZLINK_FRAMEWORK_CPP_WIRE_DIR}/generated/cpp)
    target_link_libraries(test_cpp_framework_close_failure PRIVATE zlink_framework zlink::cpp Threads::Threads)
    target_link_options(test_cpp_framework_close_failure PRIVATE
      -Wl,--wrap=zlink_poller_destroy -Wl,--wrap=zlink_close -Wl,--wrap=zlink_poller_wait -Wl,--wrap=zlink_socket -Wl,--wrap=zlink_timer_start
      -Wl,--wrap=zlink_socket_monitor_open -Wl,--wrap=zlink_monitor_close -Wl,--wrap=zlink_poller_remove)
    foreach(owner server-registry-retained-close store-server-registry-start-retry manual-server-monitor-close manual-server-monitor-close-once manual-server-monitor-close-repeated delay-close delay-wait delay-success host-pending-delay delay-after-stop delay-stop-registration-race delay-reap-completed delay-preflight-host-teardown timer-self-close timer-concurrent-close native-channel-continue cleanup-continue cleanup-multiple server-close-lane client-close-lane server-close-retry client-close-retry route dealer timer mesh mesh-close-lane mesh-node-stop fanout-poller fanout-publisher fanout-subscriber channel-publisher channel-poller host-stop host-timer host-runtime-report timer-destructor stream-worker stream-worker-no-monitoring destructor-publisher destructor-mesh)
      zlink_framework_cpp_add_test(
        NAME test_cpp_framework_close_failure_${owner}
        COMMAND test_cpp_framework_close_failure ${owner}
        LABELS "framework-unit;raw-binding"
        TIER unit
        TIMEOUT 30)
    endforeach()
  endif()
  target_compile_features(test_cpp_framework_mesh_shutdown_seal PRIVATE cxx_std_20)
  target_include_directories(test_cpp_framework_mesh_shutdown_seal PRIVATE
    ${ZLINK_FRAMEWORK_CPP_DIR}/framework/src
    ${ZLINK_FRAMEWORK_CPP_DIR}/tests/support
    ${ZLINK_FRAMEWORK_CPP_WIRE_DIR}/generated/cpp)
  target_link_libraries(test_cpp_framework_mesh_shutdown_seal PRIVATE
    zlink_framework_m6a_runtime zlink_framework Threads::Threads)
  zlink_framework_cpp_add_test(
    NAME test_cpp_framework_mesh_shutdown_seal
    COMMAND test_cpp_framework_mesh_shutdown_seal
    LABELS "framework-unit;topology;liveness;raw-binding"
    TIMEOUT 30)

  zlink_framework_cpp_add_test_program(test_cpp_framework_draining_presubmit_cancel
    tests/Zlink.Framework.UnitTests/test_cpp_framework_draining_presubmit_cancel.cpp)
  target_compile_features(test_cpp_framework_draining_presubmit_cancel PRIVATE cxx_std_20)
  target_include_directories(test_cpp_framework_draining_presubmit_cancel PRIVATE
    ${ZLINK_FRAMEWORK_CPP_DIR}/framework/include
    ${ZLINK_FRAMEWORK_CPP_DIR}/framework/src
    ${ZLINK_FRAMEWORK_CPP_DIR}/tests/support
    ${CMAKE_CURRENT_BINARY_DIR}
    ${ZLINK_FRAMEWORK_CPP_WIRE_DIR}/generated/cpp)
  add_dependencies(test_cpp_framework_draining_presubmit_cancel zlink_framework_service_wire_proto)
  target_link_libraries(test_cpp_framework_draining_presubmit_cancel PRIVATE
    opentelemetry-cpp::metrics
    zlink_framework_m6b_runtime
    zlink_framework
    Threads::Threads)
  zlink_framework_cpp_add_test(
    NAME test_cpp_framework_draining_presubmit_cancel
    COMMAND test_cpp_framework_draining_presubmit_cancel
    LABELS "framework-unit;framework-regression;liveness;termination"
    TIMEOUT 30)

  add_executable(test_cpp_framework_m6b_runtime
    tests/Zlink.Framework.UnitTests/test_cpp_framework_m6b_accepted_ingress.cpp
    tests/Zlink.Framework.UnitTests/test_cpp_framework_m6b_actor_authority.cpp
    tests/Zlink.Framework.UnitTests/test_cpp_framework_m6b_actor_turns.cpp
    tests/Zlink.Framework.UnitTests/test_cpp_framework_m6b_bound_session_bind.cpp
    tests/Zlink.Framework.UnitTests/test_cpp_framework_m6b_bound_session_push.cpp
    tests/Zlink.Framework.UnitTests/test_cpp_framework_m6b_host_dispatch.cpp
    tests/Zlink.Framework.UnitTests/test_cpp_framework_m6b_mesh_admission.cpp
    tests/Zlink.Framework.UnitTests/test_cpp_framework_m6b_message_follow.cpp
    tests/Zlink.Framework.UnitTests/test_cpp_framework_m6b_relocation_management.cpp
    tests/Zlink.Framework.UnitTests/test_cpp_framework_m6b_reply_relay.cpp
    tests/Zlink.Framework.UnitTests/test_cpp_framework_m6b_session_relocation.cpp
    tests/Zlink.Framework.UnitTests/test_cpp_framework_m6b_spot_creation.cpp
    tests/Zlink.Framework.UnitTests/test_cpp_framework_m6b_spot_creation_terminal.cpp
    tests/Zlink.Framework.UnitTests/test_cpp_framework_m6b_spot_routing.cpp
    tests/Zlink.Framework.UnitTests/test_cpp_framework_m6b_runtime.cpp
    tests/support/m6b_host_access.cpp
    tests/support/m6b_mesh_fixture.cpp
    tests/support/m6b_stateful_fixture.cpp
    tests/support/m6b_task.cpp
    tests/support/allocation_counter.cpp)
  target_compile_features(test_cpp_framework_m6b_runtime PRIVATE cxx_std_20)
  target_include_directories(test_cpp_framework_m6b_runtime PRIVATE
    ${ZLINK_FRAMEWORK_CPP_DIR}/framework/include
    ${ZLINK_FRAMEWORK_CPP_DIR}/framework/src
    ${CMAKE_CURRENT_BINARY_DIR}
    ${ZLINK_FRAMEWORK_CPP_WIRE_DIR}/generated/cpp)
  add_dependencies(test_cpp_framework_m6b_runtime zlink_framework_service_wire_proto)
  target_link_libraries(test_cpp_framework_m6b_runtime PRIVATE
    opentelemetry-cpp::metrics
    zlink_framework_m6b_runtime
    zlink_framework
    Threads::Threads)
  zlink_framework_cpp_add_test(
    NAME test_cpp_framework_m6b_runtime
    COMMAND test_cpp_framework_m6b_runtime
    LABELS "framework-unit;framework-m6-runtime;stateful;spot;actor;stream-session"
    TIMEOUT 30)
  foreach(sample reliable unreliableChannel0 unreliableChannel255 malformed drops roundtrip frameCount compression localDrop)
    string(TOLOWER "${sample}" test_suffix)
    zlink_framework_cpp_add_test(
      NAME test_cpp_framework_bound_session_send_wire_${test_suffix}
      COMMAND test_cpp_framework_m6b_runtime --bound-session-send-wire ${sample}
      LABELS "framework-unit;framework-m6-runtime;stateful;stream-session"
      TIMEOUT 30)
  endforeach()
  zlink_framework_cpp_add_test(
    NAME test_cpp_framework_dispatch_callback_lifetime
    COMMAND test_cpp_framework_m6b_runtime --dispatch-callback-lifetime
    LABELS "framework-unit;framework-m6-runtime;stateful"
    TIMEOUT 30)
  zlink_framework_cpp_add_test(
    NAME test_cpp_framework_message_follow_capture_lifetime
    COMMAND test_cpp_framework_m6b_runtime --message-follow-capture-lifetime
    LABELS "framework-unit;framework-m6-runtime;stateful"
    TIMEOUT 30)

  zlink_framework_cpp_add_test_program(test_cpp_framework_reply_submit_claim
    tests/Zlink.Framework.UnitTests/test_cpp_framework_reply_submit_claim.cpp)
  target_compile_features(test_cpp_framework_reply_submit_claim PRIVATE cxx_std_20)
  target_include_directories(test_cpp_framework_reply_submit_claim PRIVATE
    ${ZLINK_FRAMEWORK_CPP_DIR}/framework/include
    ${ZLINK_FRAMEWORK_CPP_DIR}/framework/src
    ${ZLINK_FRAMEWORK_CPP_WIRE_DIR}/generated/cpp
    ${CMAKE_CURRENT_BINARY_DIR})
  add_dependencies(test_cpp_framework_reply_submit_claim zlink_framework_service_wire_proto)
  target_link_libraries(test_cpp_framework_reply_submit_claim PRIVATE
    zlink_framework_m6b_runtime
    zlink_framework
    protobuf::libprotobuf
    Threads::Threads)
  zlink_framework_cpp_add_test(
    NAME test_cpp_framework_reply_submit_claim
    COMMAND test_cpp_framework_reply_submit_claim
    LABELS "framework-unit;framework-m6-runtime;stateful;reply;claim"
    TIMEOUT 10)

  zlink_framework_cpp_add_test_program(test_cpp_framework_m6c_runtime
    tests/Zlink.Framework.UnitTests/test_cpp_framework_m6c_actor_leave.cpp
    tests/Zlink.Framework.UnitTests/test_cpp_framework_m6c_aggregate_relocation.cpp
    tests/Zlink.Framework.UnitTests/test_cpp_framework_m6c_application_backlog.cpp
    tests/Zlink.Framework.UnitTests/test_cpp_framework_m6c_boundary_reply.cpp
    tests/Zlink.Framework.UnitTests/test_cpp_framework_m6c_completion_lifetime.cpp
    tests/Zlink.Framework.UnitTests/test_cpp_framework_m6c_entry_relocation.cpp
    tests/Zlink.Framework.UnitTests/test_cpp_framework_m6c_execution_barriers.cpp
    tests/Zlink.Framework.UnitTests/test_cpp_framework_m6c_network_cutover.cpp
    tests/Zlink.Framework.UnitTests/test_cpp_framework_m6c_payload_dispatch.cpp
    tests/Zlink.Framework.UnitTests/test_cpp_framework_m6c_ready_boundary.cpp
    tests/Zlink.Framework.UnitTests/test_cpp_framework_m6c_recovery_codec.cpp
    tests/Zlink.Framework.UnitTests/test_cpp_framework_m6c_relocation_wire.cpp
    tests/Zlink.Framework.UnitTests/test_cpp_framework_m6c_request_registry.cpp
    tests/Zlink.Framework.UnitTests/test_cpp_framework_m6c_restore_publication.cpp
    tests/Zlink.Framework.UnitTests/test_cpp_framework_m6c_runtime.cpp
    tests/Zlink.Framework.UnitTests/test_cpp_framework_m6c_session_relocation.cpp
    tests/Zlink.Framework.UnitTests/test_cpp_framework_m6c_source_metrics.cpp
    tests/Zlink.Framework.UnitTests/test_cpp_framework_m6c_source_settlement.cpp
    tests/Zlink.Framework.UnitTests/test_cpp_framework_m6c_source_settlement_chain.cpp
    tests/Zlink.Framework.UnitTests/test_cpp_framework_m6c_spot_readiness.cpp
    tests/Zlink.Framework.UnitTests/test_cpp_framework_m6c_spot_restore.cpp
    tests/Zlink.Framework.UnitTests/test_cpp_framework_m6c_store_adapters.cpp
    tests/Zlink.Framework.UnitTests/test_cpp_framework_m6c_target_cutover.cpp
    tests/Zlink.Framework.UnitTests/test_cpp_framework_m6c_target_shutdown.cpp
    tests/support/m6c_memory_authority_fixture.cpp
    tests/support/m6c_relocation_store_fixture.cpp
    tests/support/m6c_spot_turn.cpp
    tests/support/m6c_stateful_fixture.cpp
    tests/support/m6c_task.cpp)
  target_compile_features(test_cpp_framework_m6c_runtime PRIVATE cxx_std_20)
  target_include_directories(test_cpp_framework_m6c_runtime PRIVATE
    ${ZLINK_FRAMEWORK_CPP_DIR}/framework/include
    ${ZLINK_FRAMEWORK_CPP_DIR}/framework/src
    ${ZLINK_FRAMEWORK_CPP_WIRE_DIR}/generated/cpp
    ${ZLINK_FRAMEWORK_CPP_SERVICE_WIRE_VALIDATOR_DIR}
    ${CMAKE_CURRENT_BINARY_DIR})
  add_dependencies(test_cpp_framework_m6c_runtime zlink_framework_service_wire_proto)
  target_link_libraries(test_cpp_framework_m6c_runtime PRIVATE
    zlink_framework
    protobuf::libprotobuf
    opentelemetry-cpp::metrics
    Threads::Threads)
  zlink_framework_cpp_add_test(
    NAME test_cpp_framework_m6c_runtime
    COMMAND test_cpp_framework_m6c_runtime
    LABELS "framework-unit;framework-m6-runtime;maintenance;relocation;recovery;resource"
    TIMEOUT 30)

  zlink_framework_cpp_add_test(
    NAME test_cpp_framework_m6c_source_settlement_stop_deadline
    COMMAND test_cpp_framework_m6c_runtime --source-settlement-stop-deadline
    LABELS "framework-unit;framework-m6-runtime;relocation;maintenance"
    TIMEOUT 15)

  zlink_framework_cpp_add_test(
    NAME test_cpp_framework_m6c_source_authority_wait
    COMMAND test_cpp_framework_m6c_runtime --source-authority-wait
    LABELS "framework-unit;framework-m6-runtime;relocation;maintenance"
    TIMEOUT 15)

  zlink_framework_cpp_add_test(
    NAME test_cpp_framework_m6c_source_authority_turn_wait
    COMMAND test_cpp_framework_m6c_runtime --source-authority-turn-wait
    LABELS "framework-unit;framework-m6-runtime;relocation;maintenance"
    TIMEOUT 15)

  zlink_framework_cpp_add_test(
    NAME test_cpp_framework_m6c_source_serial_queue_close
    COMMAND test_cpp_framework_m6c_runtime --source-serial-queue-close
    LABELS "framework-unit;framework-m6-runtime;relocation;maintenance"
    TIMEOUT 15)

  zlink_framework_cpp_add_test(
    NAME test_cpp_framework_m6c_session_relocation_lost_seal
    COMMAND test_cpp_framework_m6c_runtime --aggregate-lost-session-seal
    LABELS "framework-unit;framework-m6-runtime;relocation;stream-session"
    TIMEOUT 15)

  zlink_framework_cpp_add_test(
    NAME test_cpp_framework_m6c_session_relocation_actor_finalize_settlement
    COMMAND test_cpp_framework_m6c_runtime --actor-publication-failure
    LABELS "framework-unit;framework-m6-runtime;relocation;stream-session"
    TIMEOUT 15)

  zlink_framework_cpp_add_test(
    NAME test_cpp_framework_m6c_session_relocation_aggregate_finalize_settlement
    COMMAND test_cpp_framework_m6c_runtime --aggregate-publication-failure
    LABELS "framework-unit;framework-m6-runtime;relocation;stream-session"
    TIMEOUT 15)

  zlink_framework_cpp_add_test_program(test_cpp_framework_instance_spot_relocation
    tests/Zlink.Framework.UnitTests/test_cpp_framework_instance_spot_relocation.cpp)
  target_compile_features(test_cpp_framework_instance_spot_relocation PRIVATE cxx_std_20)
  target_include_directories(test_cpp_framework_instance_spot_relocation PRIVATE
    ${ZLINK_FRAMEWORK_CPP_DIR}/framework/src
    ${ZLINK_FRAMEWORK_CPP_WIRE_DIR}/generated/cpp
    ${CMAKE_CURRENT_BINARY_DIR}
    ${ZLINK_FRAMEWORK_CPP_SERVICE_WIRE_VALIDATOR_DIR})
  add_dependencies(test_cpp_framework_instance_spot_relocation zlink_framework_service_wire_proto)
  target_link_libraries(test_cpp_framework_instance_spot_relocation PRIVATE
    zlink_framework protobuf::libprotobuf Threads::Threads)
  zlink_framework_cpp_add_test(
    NAME test_cpp_framework_instance_spot_relocation
    COMMAND test_cpp_framework_instance_spot_relocation
    LABELS "framework-unit;framework-m6-runtime;relocation"
    TIMEOUT 30)

  zlink_framework_cpp_add_test_program(test_cpp_framework_relocation_publish_receive
    tests/Zlink.Framework.UnitTests/test_cpp_framework_relocation_publish_receive.cpp)
  target_use_zlink_gtest_main(test_cpp_framework_relocation_publish_receive)
  target_compile_features(test_cpp_framework_relocation_publish_receive PRIVATE cxx_std_20)
  target_include_directories(test_cpp_framework_relocation_publish_receive PRIVATE
    ${ZLINK_FRAMEWORK_CPP_DIR}/framework/src
    ${ZLINK_FRAMEWORK_CPP_WIRE_DIR}/generated/cpp
    ${CMAKE_CURRENT_BINARY_DIR}
    ${ZLINK_FRAMEWORK_CPP_SERVICE_WIRE_VALIDATOR_DIR})
  add_dependencies(test_cpp_framework_relocation_publish_receive zlink_framework_service_wire_proto)
  target_link_libraries(test_cpp_framework_relocation_publish_receive PRIVATE
    zlink_framework protobuf::libprotobuf opentelemetry-cpp::metrics Threads::Threads)
  zlink_framework_cpp_add_test(
    NAME test_cpp_framework_relocation_publish_receive
    COMMAND test_cpp_framework_relocation_publish_receive
    LABELS "framework-unit;framework-m6-runtime;spot;relocation"
    TIER unit
    TIMEOUT 60)

  zlink_framework_cpp_add_test_program(test_cpp_framework_instance_spot_request_identity
    tests/Zlink.Framework.UnitTests/test_cpp_framework_instance_spot_request_identity.cpp)
  target_compile_features(test_cpp_framework_instance_spot_request_identity PRIVATE cxx_std_20)
  target_include_directories(test_cpp_framework_instance_spot_request_identity PRIVATE
    ${ZLINK_FRAMEWORK_CPP_DIR}/framework/src
    ${ZLINK_FRAMEWORK_CPP_WIRE_DIR}/generated/cpp)
  target_link_libraries(test_cpp_framework_instance_spot_request_identity PRIVATE
    zlink_framework Threads::Threads)
  zlink_framework_cpp_add_test(
    NAME test_cpp_framework_instance_spot_request_identity
    COMMAND test_cpp_framework_instance_spot_request_identity
    LABELS "framework-unit;framework-m6-runtime;relocation"
    TIMEOUT 30)

  zlink_framework_cpp_add_test_program(test_cpp_framework_route_mesh_placement_conformance
    tests/Zlink.Framework.UnitTests/test_cpp_framework_route_mesh_placement_conformance.cpp)
  target_compile_features(test_cpp_framework_route_mesh_placement_conformance PRIVATE cxx_std_20)
  target_include_directories(test_cpp_framework_route_mesh_placement_conformance PRIVATE
    ${ZLINK_FRAMEWORK_CPP_DIR}/framework/src
    ${ZLINK_FRAMEWORK_CPP_WIRE_DIR}/generated/cpp)
  target_link_libraries(test_cpp_framework_route_mesh_placement_conformance PRIVATE
    zlink_framework
    Threads::Threads
    nlohmann_json::nlohmann_json)
  zlink_framework_cpp_add_test(
    NAME test_cpp_framework_route_mesh_placement_conformance
    COMMAND test_cpp_framework_route_mesh_placement_conformance
    LABELS "framework-unit;framework-m6-runtime"
    TIMEOUT 120)

  zlink_framework_cpp_add_test_program(test_cpp_framework_activation_admission
    tests/Zlink.Framework.UnitTests/test_cpp_framework_activation_admission.cpp)
  target_compile_features(test_cpp_framework_activation_admission PRIVATE cxx_std_20)
  target_include_directories(test_cpp_framework_activation_admission PRIVATE
    ${ZLINK_FRAMEWORK_CPP_DIR}/framework/src
    ${ZLINK_FRAMEWORK_CPP_WIRE_DIR}/generated/cpp)
  target_link_libraries(test_cpp_framework_activation_admission PRIVATE
    zlink_framework
    Threads::Threads)
  zlink_framework_cpp_add_test(
    NAME test_cpp_framework_activation_admission
    COMMAND test_cpp_framework_activation_admission
    LABELS "framework-unit;framework-m6-runtime"
    TIMEOUT 60)

  zlink_framework_cpp_add_test_program(test_cpp_framework_optional_location_store
    tests/Zlink.Framework.UnitTests/test_cpp_framework_optional_location_store.cpp)
  target_compile_features(test_cpp_framework_optional_location_store PRIVATE cxx_std_20)
  target_include_directories(test_cpp_framework_optional_location_store PRIVATE
    ${ZLINK_FRAMEWORK_CPP_DIR}/framework/src)
  target_link_libraries(test_cpp_framework_optional_location_store PRIVATE zlink_framework Threads::Threads)
  zlink_framework_cpp_add_test(
    NAME test_cpp_framework_optional_location_store
    COMMAND test_cpp_framework_optional_location_store
    LABELS "framework-unit"
    TIMEOUT 30)

  zlink_framework_cpp_add_test_program(test_cpp_framework_host_lifecycle
    tests/Zlink.Framework.UnitTests/test_cpp_framework_host_lifecycle_actor_create.cpp
    tests/Zlink.Framework.UnitTests/test_cpp_framework_host_lifecycle_descriptor_recovery.cpp
    tests/Zlink.Framework.UnitTests/test_cpp_framework_host_lifecycle_deferred_services.cpp
    tests/Zlink.Framework.UnitTests/test_cpp_framework_host_lifecycle_store_configuration.cpp
    tests/Zlink.Framework.UnitTests/test_cpp_framework_host_lifecycle_relocation_blockers.cpp
    tests/Zlink.Framework.UnitTests/test_cpp_framework_host_lifecycle_discovery_stop.cpp
    tests/Zlink.Framework.UnitTests/test_cpp_framework_host_lifecycle_relocation_completion.cpp
    tests/Zlink.Framework.UnitTests/test_cpp_framework_host_lifecycle_relocated_actor_shutdown.cpp
    tests/Zlink.Framework.UnitTests/test_cpp_framework_host_lifecycle_termination.cpp
    tests/Zlink.Framework.UnitTests/test_cpp_framework_host_lifecycle_main.cpp)
  target_compile_features(test_cpp_framework_host_lifecycle PRIVATE cxx_std_20)
  target_include_directories(test_cpp_framework_host_lifecycle PRIVATE
    ${ZLINK_FRAMEWORK_CPP_DIR}/framework/src
    ${ZLINK_FRAMEWORK_CPP_WIRE_DIR}/generated/cpp)
  target_link_libraries(test_cpp_framework_host_lifecycle PRIVATE
    zlink_framework
    Threads::Threads)
  zlink_framework_cpp_add_test(
    NAME test_cpp_framework_host_lifecycle
    COMMAND test_cpp_framework_host_lifecycle
    LABELS "framework-unit;framework-m6-runtime;maintenance;relocation;termination"
    TIMEOUT 30)

  zlink_framework_cpp_add_test(
    NAME test_cpp_framework_relocated_actor_shutdown
    COMMAND test_cpp_framework_host_lifecycle relocated-actor-shutdown
    LABELS "framework-contract;relocation;termination"
    TIMEOUT 30)
  zlink_framework_cpp_add_test(
    NAME test_cpp_framework_relocated_aggregate_shutdown
    COMMAND test_cpp_framework_host_lifecycle relocated-aggregate-shutdown
    LABELS "framework-contract;relocation;termination"
    TIMEOUT 30)

  zlink_framework_cpp_add_test(
    NAME test_cpp_framework_application_signaled_relocation
    COMMAND test_cpp_framework_host_lifecycle application-signaled-relocation
    LABELS "framework-contract;relocation"
    TIMEOUT 30)

  zlink_framework_cpp_add_test(
    NAME test_cpp_framework_relocation_missing_source
    COMMAND test_cpp_framework_host_lifecycle relocation-missing-source
    LABELS "framework-contract;relocation"
    TIMEOUT 30)

  zlink_framework_cpp_add_test_program(test_cpp_framework_host_startup_failure
    tests/Zlink.Framework.UnitTests/test_cpp_framework_host_startup_failure.cpp)
  target_compile_features(test_cpp_framework_host_startup_failure PRIVATE cxx_std_20)
  target_include_directories(test_cpp_framework_host_startup_failure PRIVATE
    ${ZLINK_FRAMEWORK_CPP_DIR}/framework/src)
  target_link_libraries(test_cpp_framework_host_startup_failure PRIVATE
    zlink_framework Threads::Threads)
  zlink_framework_cpp_add_test(
    NAME test_cpp_framework_host_startup_failure
    COMMAND test_cpp_framework_host_startup_failure
    LABELS "framework-unit;framework-contract;termination"
    TIER unit
    TIMEOUT 30)

endif()

if(ZLINK_FRAMEWORK_CPP_BUILD_TESTS)
  add_zlink_protobuf_schema(zlink_framework_bingo_proto
    ${ZLINK_FRAMEWORK_CPP_DIR}/samples/Bingo/Shared/Contracts/bingo_messages.proto)
endif()

if(ZLINK_FRAMEWORK_CPP_BUILD_TESTS)
  zlink_framework_cpp_add_test_program(test_cpp_framework_closed_raw_message
    tests/Zlink.Framework.UnitTests/test_cpp_framework_closed_raw_message.cpp)
  target_include_directories(test_cpp_framework_closed_raw_message PRIVATE
    ${ZLINK_FRAMEWORK_CPP_DIR}/framework/src)
  target_link_libraries(test_cpp_framework_closed_raw_message PRIVATE zlink::framework)
  zlink_framework_cpp_add_test(
    NAME test_cpp_framework_closed_raw_message
    COMMAND test_cpp_framework_closed_raw_message
    LABELS "framework-unit;framework-contract;messaging"
    TIER unit
    TIMEOUT 30)

  if(CMAKE_CONFIGURATION_TYPES)
    set(ZLINK_FRAMEWORK_CPP_TEST_CONFIGURATION "$<CONFIG>")
    set(ZLINK_FRAMEWORK_CPP_TEST_IS_MULTI_CONFIG ON)
  else()
    set(ZLINK_FRAMEWORK_CPP_TEST_CONFIGURATION "${CMAKE_BUILD_TYPE}")
    set(ZLINK_FRAMEWORK_CPP_TEST_IS_MULTI_CONFIG OFF)
  endif()

  add_executable(zlink_cpp_framework_mesh_node_vertical_test
    tests/Zlink.Framework.UnitTests/test_cpp_framework_mesh_node_vertical_main.cpp
    tests/Zlink.Framework.UnitTests/test_cpp_framework_mesh_node_vertical_actor_route.cpp
    tests/Zlink.Framework.UnitTests/test_cpp_framework_mesh_node_vertical_application_terminal.cpp
    tests/Zlink.Framework.UnitTests/test_cpp_framework_mesh_node_vertical_connect_intent.cpp
    tests/Zlink.Framework.UnitTests/test_cpp_framework_mesh_node_vertical_cross_process_delivery.cpp
    tests/Zlink.Framework.UnitTests/test_cpp_framework_mesh_node_vertical_descriptor_lifecycle.cpp
    tests/Zlink.Framework.UnitTests/test_cpp_framework_mesh_node_vertical_local_join.cpp
    tests/Zlink.Framework.UnitTests/test_cpp_framework_mesh_node_vertical_local_lifecycle.cpp
    tests/Zlink.Framework.UnitTests/test_cpp_framework_mesh_node_vertical_local_route.cpp
    tests/Zlink.Framework.UnitTests/test_cpp_framework_mesh_node_vertical_location_placement.cpp
    tests/Zlink.Framework.UnitTests/test_cpp_framework_mesh_node_vertical_management.cpp
    tests/Zlink.Framework.UnitTests/test_cpp_framework_mesh_node_vertical_monitoring.cpp
    tests/Zlink.Framework.UnitTests/test_cpp_framework_mesh_node_vertical_registration.cpp
    tests/Zlink.Framework.UnitTests/test_cpp_framework_mesh_node_vertical_route_owner_lease.cpp
    tests/Zlink.Framework.UnitTests/test_cpp_framework_mesh_node_vertical_shutdown_seal.cpp
    tests/Zlink.Framework.UnitTests/test_cpp_framework_mesh_node_vertical_source_id.cpp
    tests/Zlink.Framework.UnitTests/test_cpp_framework_mesh_node_vertical_startup.cpp
    tests/support/mesh_node_vertical_transport_fixture.cpp
    tests/support/allocation_counter.cpp)
  target_include_directories(zlink_cpp_framework_mesh_node_vertical_test PRIVATE
    ${ZLINK_FRAMEWORK_CPP_DIR}/framework/include
    ${ZLINK_FRAMEWORK_CPP_DIR}/framework/src
    ${ZLINK_FRAMEWORK_CPP_WIRE_DIR}/generated/cpp
    ${ZLINK_FRAMEWORK_CPP_DIR}/tests/support)
  target_link_libraries(zlink_cpp_framework_mesh_node_vertical_test PRIVATE
    zlink::framework
    zlink::stream_connector
    Threads::Threads)
  get_target_property(_zlink_connect_count_binding_type zlink::cpp TYPE)
  if(CMAKE_SYSTEM_NAME STREQUAL "Linux" AND
      _zlink_connect_count_binding_type STREQUAL "STATIC_LIBRARY")
    set_property(SOURCE
      tests/Zlink.Framework.UnitTests/test_cpp_framework_mesh_node_vertical_connect_intent.cpp
      APPEND PROPERTY COMPILE_DEFINITIONS ZLINK_TEST_CONNECT_COUNT)
    target_link_options(zlink_cpp_framework_mesh_node_vertical_test PRIVATE
      -Wl,--wrap=zlink_connect -Wl,--wrap=zlink_disconnect)
  endif()
  zlink_framework_cpp_add_boost_headers(
    zlink_cpp_framework_mesh_node_vertical_test)
  zlink_framework_cpp_add_test(
    NAME zlink_cpp_framework_mesh_node_vertical_test
    COMMAND zlink_cpp_framework_mesh_node_vertical_test
    LABELS "framework-unit;framework-zlink;framework-zlink-channel;framework-zlink-spot;framework-zlink-actor-gateway"
    TIMEOUT 30)
  zlink_framework_cpp_add_test(
    NAME test_cpp_framework_mesh_snapshot_allocations
    COMMAND zlink_cpp_framework_mesh_node_vertical_test --monitor-snapshot-allocations
    LABELS "framework-unit;framework-regression;resource"
    TIMEOUT 30)
  zlink_framework_cpp_add_test(
    NAME test_cpp_framework_mesh_snapshot_semantics
    COMMAND zlink_cpp_framework_mesh_node_vertical_test --monitor-snapshot
    LABELS "framework-unit;framework-regression"
    TIMEOUT 30)
  zlink_framework_cpp_add_test(
    NAME test_cpp_framework_application_terminal_capture_lifetime
    COMMAND zlink_cpp_framework_mesh_node_vertical_test --terminal-owner-capture-lifetime
    LABELS "framework-unit;framework-regression;resource"
    TIMEOUT 30)
  zlink_framework_cpp_add_test(
    NAME zlink_cpp_framework_mesh_management_async_test
    COMMAND zlink_cpp_framework_mesh_node_vertical_test --management-async
    LABELS "framework-unit;framework-zlink;framework-zlink-spot"
    TIMEOUT 30)
  zlink_framework_cpp_add_test(
    NAME zlink_cpp_framework_mesh_monitor_pump_async_test
    COMMAND zlink_cpp_framework_mesh_node_vertical_test --monitor-pump-async
    LABELS "framework-unit;framework-zlink;framework-zlink-spot"
    TIMEOUT 30)
  zlink_framework_cpp_add_test(
    NAME test_cpp_framework_source_id_spot_maintenance
    COMMAND zlink_cpp_framework_mesh_node_vertical_test --source-id-spot-maintenance
    LABELS "framework-unit;framework-regression;spot;maintenance"
    TIMEOUT 30)
  zlink_framework_cpp_add_test(
    NAME test_cpp_framework_actor_join_shutdown
    COMMAND zlink_cpp_framework_mesh_node_vertical_test --unclaimed-actor-join-shutdown
    LABELS "framework-unit;framework-regression;actor-join;relocation"
    TIMEOUT 30)
  zlink_framework_cpp_add_test(
    NAME zlink_cpp_framework_connect_intent_test
    COMMAND zlink_cpp_framework_mesh_node_vertical_test --connect-intent
    LABELS "framework-contract"
    TIMEOUT 10)

  # add_zlink_framework_test(<name> <source> <labels> [<tier>] [COUNT_ALLOCATIONS | STANDALONE])
  # STANDALONE keeps add_executable(); cmake/zlink-cpp-test-programs.cmake lists the reasons.
  function(add_zlink_framework_test target_name source_file labels)
    cmake_parse_arguments(PARSE_ARGV 3 test "COUNT_ALLOCATIONS;STANDALONE" "" "")
    set(tier "${test_UNPARSED_ARGUMENTS}")
    if(test_STANDALONE)
      add_executable(${target_name} ${source_file})
    elseif(test_COUNT_ALLOCATIONS)
      zlink_framework_cpp_add_test_program(${target_name} COUNT_ALLOCATIONS ${source_file})
    else()
      zlink_framework_cpp_add_test_program(${target_name} ${source_file})
    endif()
    zlink_framework_cpp_add_boost_headers(${target_name})
    target_link_libraries(${target_name} PRIVATE zlink::framework)
    target_link_zlink_test_harness(${target_name})
    target_include_directories(${target_name} PRIVATE
      ${ZLINK_FRAMEWORK_CPP_DIR}/framework/src
      ${ZLINK_FRAMEWORK_CPP_DIR}/tests/support)
    set(test_tier_args)
    if(tier)
      list(APPEND test_tier_args TIER "${tier}")
    endif()
    zlink_framework_cpp_add_test(
      NAME ${target_name}
      COMMAND ${target_name}
      LABELS "${labels}"
      ${test_tier_args}
      TIMEOUT 30)
  endfunction()

  add_zlink_framework_test(test_cpp_framework_spot_admission_rejection
    tests/Zlink.Framework.UnitTests/test_cpp_framework_spot_admission_rejection.cpp
    "framework-unit;spot" unit)
  target_use_zlink_gtest_main(test_cpp_framework_spot_admission_rejection)
  target_include_directories(test_cpp_framework_spot_admission_rejection PRIVATE
    ${ZLINK_FRAMEWORK_CPP_WIRE_DIR}/generated/cpp)

  add_zlink_framework_test(test_cpp_framework_spot_closing_workers
    tests/Zlink.Framework.UnitTests/test_cpp_framework_spot_closing_workers.cpp
    "framework-unit;framework-contract;spot" contract)
  target_use_zlink_gtest_main(test_cpp_framework_spot_closing_workers)
  target_include_directories(test_cpp_framework_spot_closing_workers PRIVATE
    ${ZLINK_FRAMEWORK_CPP_WIRE_DIR}/generated/cpp)
  set_property(TEST test_cpp_framework_spot_closing_workers APPEND PROPERTY
    ENVIRONMENT "ZLINK_TEST_CHECK_CORE_CONTEXTS=1")

  add_zlink_framework_test(test_cpp_framework_spot_host_relocation
    tests/Zlink.Framework.UnitTests/test_cpp_framework_spotwide_host_relocation.cpp
    "framework-unit;framework-contract;spot;relocation" contract)
  target_sources(test_cpp_framework_spot_host_relocation PRIVATE
    tests/Zlink.Framework.UnitTests/test_cpp_framework_instance_spot_host_relocation.cpp
    tests/Zlink.Framework.UnitTests/test_cpp_framework_instance_spot_ready_commands.cpp
    tests/Zlink.Framework.UnitTests/test_cpp_framework_relocation_replay_identity.cpp)
  target_use_zlink_gtest_main(test_cpp_framework_spot_host_relocation)
  target_include_directories(test_cpp_framework_spot_host_relocation PRIVATE
    ${ZLINK_FRAMEWORK_CPP_WIRE_DIR}/generated/cpp
    ${CMAKE_CURRENT_BINARY_DIR}
    ${ZLINK_FRAMEWORK_CPP_SERVICE_WIRE_VALIDATOR_DIR})
  add_dependencies(test_cpp_framework_spot_host_relocation zlink_framework_service_wire_proto)
  target_link_libraries(test_cpp_framework_spot_host_relocation PRIVATE opentelemetry-cpp::metrics)
  set_property(TEST test_cpp_framework_spot_host_relocation APPEND PROPERTY
    ENVIRONMENT "ZLINK_TEST_CHECK_CORE_CONTEXTS=1")
  set_tests_properties(test_cpp_framework_spot_host_relocation PROPERTIES
    RESOURCE_LOCK zlink_cpp_heavy_runtime)

  add_zlink_framework_test(test_cpp_framework_spot_relocation_single_execution
    tests/Zlink.Framework.UnitTests/test_cpp_framework_spot_relocation_single_execution.cpp
    "framework-unit;framework-contract;spot;relocation" contract)
  target_use_zlink_gtest_main(test_cpp_framework_spot_relocation_single_execution)
  target_include_directories(test_cpp_framework_spot_relocation_single_execution PRIVATE
    ${ZLINK_FRAMEWORK_CPP_WIRE_DIR}/generated/cpp
    ${CMAKE_CURRENT_BINARY_DIR}
    ${ZLINK_FRAMEWORK_CPP_SERVICE_WIRE_VALIDATOR_DIR})
  add_dependencies(test_cpp_framework_spot_relocation_single_execution
    zlink_framework_service_wire_proto)
  target_link_libraries(test_cpp_framework_spot_relocation_single_execution PRIVATE
    opentelemetry-cpp::metrics)
  # Each of the four cases starts and relocates its own two hosts.
  set_tests_properties(test_cpp_framework_spot_relocation_single_execution PROPERTIES
    RESOURCE_LOCK zlink_cpp_heavy_runtime
    TIMEOUT 120)

  add_zlink_framework_test(test_cpp_framework_spotwide_target_admission
    tests/Zlink.Framework.UnitTests/test_cpp_framework_spotwide_target_admission.cpp
    "framework-unit;relocation;admission" unit)
  target_use_zlink_gtest_main(test_cpp_framework_spotwide_target_admission)
  target_include_directories(test_cpp_framework_spotwide_target_admission PRIVATE
    ${ZLINK_FRAMEWORK_CPP_WIRE_DIR}/generated/cpp)

  zlink_framework_cpp_add_shared_test_sources(zlink_cpp_framework_actor_join_fixture
    tests/support/actor_maintenance_join_actors.cpp
    tests/support/actor_maintenance_join_host_fixture.cpp
    tests/support/actor_maintenance_join_placement.cpp
    tests/support/actor_maintenance_join_stream_fixture.cpp)
  zlink_framework_cpp_add_boost_headers(zlink_cpp_framework_actor_join_fixture)
  target_link_libraries(zlink_cpp_framework_actor_join_fixture PRIVATE
    zlink::framework
    zlink::stream_connector)
  target_link_zlink_test_harness(zlink_cpp_framework_actor_join_fixture)
  target_include_directories(zlink_cpp_framework_actor_join_fixture PRIVATE
    ${ZLINK_FRAMEWORK_CPP_DIR}/framework/src
    ${ZLINK_FRAMEWORK_CPP_DIR}/tests/support
    ${ZLINK_FRAMEWORK_CPP_WIRE_DIR}/generated/cpp)
  add_zlink_framework_test(test_cpp_framework_actor_join_relocation_policy
    tests/Zlink.Framework.UnitTests/test_cpp_framework_actor_join_relocation_policy.cpp
    "framework-unit;framework-contract;actor;relocation" contract)
  target_use_zlink_gtest_main(test_cpp_framework_actor_join_relocation_policy)
  target_include_directories(test_cpp_framework_actor_join_relocation_policy PRIVATE
    ${ZLINK_FRAMEWORK_CPP_WIRE_DIR}/generated/cpp)
  set_property(TEST test_cpp_framework_actor_join_relocation_policy APPEND PROPERTY
    ENVIRONMENT "ZLINK_CPP_MESH_TRACE=1")
  set_tests_properties(test_cpp_framework_actor_join_relocation_policy PROPERTIES
    RESOURCE_LOCK zlink_cpp_heavy_runtime)
  add_zlink_framework_test(test_cpp_framework_actor_protobuf_content_type
    tests/Zlink.Framework.UnitTests/test_cpp_framework_actor_protobuf_content_type.cpp
    "framework-unit;framework-contract;actor;serializer" contract)
  target_use_zlink_gtest_main(test_cpp_framework_actor_protobuf_content_type)
  target_link_libraries(test_cpp_framework_actor_protobuf_content_type PRIVATE
    zlink::stream_connector)
  target_include_directories(test_cpp_framework_actor_protobuf_content_type PRIVATE
    ${ZLINK_FRAMEWORK_CPP_WIRE_DIR}/generated/cpp)
  set_tests_properties(test_cpp_framework_actor_protobuf_content_type PROPERTIES
    RESOURCE_LOCK zlink_cpp_heavy_runtime)
  add_zlink_framework_test(test_cpp_framework_messagepack_host
    tests/Zlink.Framework.UnitTests/test_cpp_framework_messagepack_host.cpp
    "framework-unit;framework-contract;serializer" contract)
  target_use_zlink_gtest_main(test_cpp_framework_messagepack_host)
  target_link_libraries(test_cpp_framework_messagepack_host PRIVATE
    zlink::framework_codec_messagepack)
  target_include_directories(test_cpp_framework_messagepack_host PRIVATE
    ${ZLINK_FRAMEWORK_CPP_WIRE_DIR}/generated/cpp)
  set_tests_properties(test_cpp_framework_messagepack_host PROPERTIES
    RESOURCE_LOCK zlink_cpp_heavy_runtime)
  add_zlink_framework_test(test_cpp_framework_empty_protobuf_payload
    tests/Zlink.Framework.UnitTests/test_cpp_framework_empty_protobuf_payload.cpp
    "framework-unit;framework-contract;serializer" contract)
  target_use_zlink_gtest_main(test_cpp_framework_empty_protobuf_payload)
  target_link_libraries(test_cpp_framework_empty_protobuf_payload PRIVATE
    zlink::stream_connector)
  target_include_directories(test_cpp_framework_empty_protobuf_payload PRIVATE
    ${ZLINK_FRAMEWORK_CPP_WIRE_DIR}/generated/cpp)
  set_tests_properties(test_cpp_framework_empty_protobuf_payload PROPERTIES
    RESOURCE_LOCK zlink_cpp_heavy_runtime)
  add_zlink_framework_test(test_cpp_framework_st_e1c_session_seal_timeout
    tests/Zlink.Framework.UnitTests/test_cpp_framework_st_e1c_session_seal_timeout.cpp
    "framework-unit;framework-contract;stream;relocation" contract)
  target_use_zlink_gtest_main(test_cpp_framework_st_e1c_session_seal_timeout)
  target_link_libraries(test_cpp_framework_st_e1c_session_seal_timeout PRIVATE
    zlink::stream_connector)
  target_include_directories(test_cpp_framework_st_e1c_session_seal_timeout PRIVATE
    ${ZLINK_FRAMEWORK_CPP_WIRE_DIR}/generated/cpp)
  set_tests_properties(test_cpp_framework_st_e1c_session_seal_timeout PROPERTIES
    TIMEOUT 60
    RESOURCE_LOCK zlink_cpp_heavy_runtime)
  add_zlink_framework_test(test_cpp_framework_location_store_only_relocation
    tests/Zlink.Framework.UnitTests/test_cpp_framework_location_store_only_relocation.cpp
    "framework-unit;framework-contract;actor;spot;stream;relocation" contract)
  target_use_zlink_gtest_main(test_cpp_framework_location_store_only_relocation)
  target_link_libraries(test_cpp_framework_location_store_only_relocation PRIVATE
    zlink::stream_connector opentelemetry-cpp::metrics)
  target_include_directories(test_cpp_framework_location_store_only_relocation PRIVATE
    ${ZLINK_FRAMEWORK_CPP_WIRE_DIR}/generated/cpp)
  set_tests_properties(test_cpp_framework_location_store_only_relocation PROPERTIES
    TIMEOUT 60
    RESOURCE_LOCK zlink_cpp_heavy_runtime)

  if(ZLINK_FRAMEWORK_CPP_TEST_PROBES)
    add_zlink_framework_test(test_cpp_framework_actor_late_result
      tests/Zlink.Framework.UnitTests/test_cpp_framework_actor_late_result.cpp
      "framework-unit;actor")
    target_use_zlink_gtest_main(test_cpp_framework_actor_late_result)
    target_include_directories(test_cpp_framework_actor_late_result PRIVATE
      ${ZLINK_FRAMEWORK_CPP_WIRE_DIR}/generated/cpp)
  endif()

  function(add_zlink_connector_test target_name source_file labels)
    set(tier "${ARGV3}")
    add_executable(${target_name} ${source_file})
    target_link_libraries(${target_name} PRIVATE zlink::stream_connector)
    target_link_zlink_test_harness(${target_name})
    target_include_directories(${target_name} PRIVATE
      ${ZLINK_FRAMEWORK_CPP_DIR}/connector/core/src)
    # Test sources include Boost directly; they must resolve the same Boost
    # tree as the connector objects (see zlink_framework_cpp_add_boost_headers).
    zlink_framework_cpp_add_boost_headers(${target_name})
    set(test_tier_args)
    if(tier)
      list(APPEND test_tier_args TIER "${tier}")
    endif()
    zlink_framework_cpp_add_test(
      NAME ${target_name}
      COMMAND ${target_name}
      LABELS "${labels}"
      ${test_tier_args}
      TIMEOUT 30)
  endfunction()

  function(add_zlink_http_client_test target_name source_file labels)
    set(tier "${ARGV3}")
    add_executable(${target_name} ${source_file})
    target_link_libraries(${target_name} PRIVATE zlink::http_client)
    target_link_zlink_test_harness(${target_name})
    # The shared runtime-context hook environment (tests without a host) lives
    # with the framework unit tests and includes runtime headers.
    target_include_directories(${target_name} PRIVATE
      ${ZLINK_FRAMEWORK_CPP_DIR}/http-client/src
      ${ZLINK_FRAMEWORK_CPP_DIR}/framework/src
      ${ZLINK_FRAMEWORK_CPP_DIR}/tests/Zlink.Framework.UnitTests)
    # Test sources include Boost (beast test server); they must resolve the
    # same Boost tree as the http client objects.
    zlink_framework_cpp_add_boost_headers(${target_name})
    if(ZLINK_HTTP_CLIENT_TEST_WITH_OPENSSL)
      list(APPEND labels http-client-https)
    endif()
    set(test_tier_args)
    if(tier)
      list(APPEND test_tier_args TIER "${tier}")
    endif()
    zlink_framework_cpp_add_test(
      NAME ${target_name}
      COMMAND ${target_name}
      LABELS "${labels}"
      ${test_tier_args}
      TIMEOUT 30)
  endfunction()

  add_executable(test_cpp_framework_contract_headers
    tests/Zlink.Framework.ContractTests/test_cpp_framework_contract_headers.cpp)
  target_link_zlink_test_harness(test_cpp_framework_contract_headers)
  target_link_libraries(test_cpp_framework_contract_headers PRIVATE
    zlink::framework
    zlink::framework_codec_protobuf
    zlink::http_client
    zlink::stream_connector
    zlink::stream_connector_codecs
    zlink::stream_e2e_client
    zlink::stream_connector_throwing)
  zlink_framework_cpp_add_test(
    NAME test_cpp_framework_contract_headers
    COMMAND test_cpp_framework_contract_headers
    LABELS "framework-contract"
    TIMEOUT 30)
  zlink_framework_cpp_add_test(
    NAME test_cpp_framework_async_contract
    COMMAND test_cpp_framework_contract_headers
    LABELS "framework-contract;framework-unit;async"
    TIER unit
    TIMEOUT 30)

  add_executable(test_cpp_framework_completion_dispatcher_owner
    tests/Zlink.Framework.UnitTests/test_cpp_framework_completion_dispatcher_owner.cpp)
  target_include_directories(test_cpp_framework_completion_dispatcher_owner PRIVATE framework/src)
  target_link_libraries(test_cpp_framework_completion_dispatcher_owner PRIVATE
    zlink::framework_provider_abstractions Threads::Threads)
  zlink_framework_cpp_add_test(
    NAME test_cpp_framework_completion_dispatcher_owner
    COMMAND test_cpp_framework_completion_dispatcher_owner
    LABELS "framework-unit;framework-regression;async"
    TIMEOUT 30)

  add_executable(test_cpp_framework_provider_task
    tests/Zlink.Framework.ContractTests/test_cpp_framework_provider_task.cpp)
  target_link_libraries(test_cpp_framework_provider_task PRIVATE
    zlink::framework_provider_abstractions Threads::Threads)
  zlink_framework_cpp_add_test(
    NAME test_cpp_framework_provider_task
    COMMAND test_cpp_framework_provider_task
    LABELS "framework-contract;async"
    TIMEOUT 30)

  add_executable(test_cpp_framework_task_completion_source
    tests/Zlink.Framework.ContractTests/test_cpp_framework_task_completion_source.cpp)
  target_link_libraries(test_cpp_framework_task_completion_source PRIVATE
    zlink::framework_provider_abstractions Threads::Threads)
  zlink_framework_cpp_add_test(
    NAME test_cpp_framework_task_completion_source
    COMMAND test_cpp_framework_task_completion_source
    LABELS "framework-contract;async"
    TIMEOUT 30)

  add_executable(test_cpp_framework_sample_parity
    tests/Zlink.Framework.ContractTests/test_cpp_framework_sample_parity.cpp)
  target_link_zlink_test_harness(test_cpp_framework_sample_parity)
  target_link_libraries(test_cpp_framework_sample_parity PRIVATE
    zlink::framework
    zlink::framework_codec_protobuf
    zlink::stream_connector
    zlink_framework_bingo_proto)
  target_include_directories(test_cpp_framework_sample_parity PRIVATE
    ${ZLINK_FRAMEWORK_CPP_DIR}/framework/src
    ${ZLINK_FRAMEWORK_CPP_WIRE_DIR}/generated/cpp)
  zlink_framework_cpp_add_test(
    NAME test_cpp_framework_sample_parity
    COMMAND test_cpp_framework_sample_parity
    LABELS "framework-contract;framework-sample-parity"
    TIMEOUT 30)

  # Snapshot tracked and non-ignored new files on each layout build. Archives
  # have no Git source set and retain the recursive source-tree scan.
  find_package(Git QUIET)
  if(Git_FOUND)
    execute_process(
      COMMAND "${GIT_EXECUTABLE}" -C "${ZLINK_FRAMEWORK_CPP_DIR}" rev-parse --git-path index
      RESULT_VARIABLE _zlink_layout_git_result
      OUTPUT_QUIET ERROR_QUIET)
    if(_zlink_layout_git_result EQUAL 0)
      set(_zlink_layout_manifest "${CMAKE_CURRENT_BINARY_DIR}/layout-source-files")
      add_custom_target(zlink_cpp_layout_manifest
        COMMAND "${CMAKE_COMMAND}"
          "-DGIT_EXECUTABLE=${GIT_EXECUTABLE}"
          "-DSOURCE_DIR=${ZLINK_FRAMEWORK_CPP_DIR}"
          "-DMANIFEST=${_zlink_layout_manifest}"
          -P "${ZLINK_FRAMEWORK_CPP_DIR}/cmake/zlink-cpp-layout-manifest.cmake"
        BYPRODUCTS "${_zlink_layout_manifest}"
        VERBATIM)
    endif()
  endif()

  add_executable(test_cpp_framework_layout_contract
    tests/Zlink.Framework.ContractTests/test_cpp_framework_layout_contract.cpp)
  if(TARGET zlink_cpp_layout_manifest)
    add_dependencies(test_cpp_framework_layout_contract zlink_cpp_layout_manifest)
    target_compile_definitions(test_cpp_framework_layout_contract PRIVATE
      ZLINK_FRAMEWORK_CPP_HAS_TRACKED_SOURCE_MANIFEST)
  endif()
  target_compile_features(test_cpp_framework_layout_contract PRIVATE cxx_std_20)
  target_link_zlink_test_harness(test_cpp_framework_layout_contract)
  zlink_framework_cpp_add_test(
    NAME test_cpp_framework_layout_contract
    COMMAND test_cpp_framework_layout_contract
    LABELS "framework-contract"
    TIMEOUT 30)

  add_executable(test_cpp_framework_capturing_coroutine_scan
    tests/Zlink.Framework.ContractTests/test_cpp_framework_capturing_coroutine_scan.cpp)
  target_compile_features(test_cpp_framework_capturing_coroutine_scan PRIVATE cxx_std_20)
  zlink_framework_cpp_add_test(
    NAME test_cpp_framework_capturing_coroutine_scan
    COMMAND test_cpp_framework_capturing_coroutine_scan
    LABELS "framework-contract"
    TIMEOUT 30)

  add_executable(test_cpp_framework_capturing_coroutine_gate
    tests/Zlink.Framework.ContractTests/test_cpp_framework_capturing_coroutine_gate.cpp)
  target_compile_features(test_cpp_framework_capturing_coroutine_gate PRIVATE cxx_std_20)
  # Keep the source scanner optimized even when the runtime is built for Debug.
  # MSVC Debug adds /RTC1, which rejects /O2, and its Debug CRT expects the
  # default iterator debug level. build-windows.ps1 builds Release with /Od, so
  # the option is needed there too; a target option comes after CMAKE_CXX_FLAGS.
  if(NOT MSVC AND CMAKE_CXX_COMPILER_ID MATCHES "GNU|Clang")
    target_compile_options(test_cpp_framework_capturing_coroutine_gate PRIVATE
      -O2 -U_GLIBCXX_DEBUG -U_GLIBCXX_DEBUG_PEDANTIC -U_GLIBCXX_ASSERTIONS)
  elseif(MSVC)
    target_compile_options(test_cpp_framework_capturing_coroutine_gate PRIVATE
      $<$<CONFIG:Release>:/O2>)
  endif()
  zlink_framework_cpp_add_test(
    NAME test_cpp_framework_capturing_coroutine_gate
    COMMAND test_cpp_framework_capturing_coroutine_gate
    LABELS "framework-contract"
    TIMEOUT 60)

  add_executable(test_cpp_framework_target_contract
    tests/Zlink.Framework.ContractTests/test_cpp_framework_target_contract.cpp)
  target_compile_features(test_cpp_framework_target_contract PRIVATE cxx_std_20)
  target_link_zlink_test_harness(test_cpp_framework_target_contract)
  target_link_libraries(test_cpp_framework_target_contract PRIVATE zlink_framework_service_wire_proto)
  zlink_framework_cpp_add_test(
    NAME test_cpp_framework_target_contract
    COMMAND test_cpp_framework_target_contract
    LABELS "framework-contract"
    TIMEOUT 60)

  add_executable(test_cpp_framework_source_scan_gate
    tests/Zlink.Framework.ContractTests/test_cpp_framework_source_scan_gate.cpp)
  target_compile_features(test_cpp_framework_source_scan_gate PRIVATE cxx_std_20)
  if(NOT MSVC AND CMAKE_CXX_COMPILER_ID MATCHES "GNU|Clang")
    target_compile_options(test_cpp_framework_source_scan_gate PRIVATE
      -O2 -U_GLIBCXX_DEBUG -U_GLIBCXX_DEBUG_PEDANTIC -U_GLIBCXX_ASSERTIONS)
  elseif(MSVC)
    target_compile_options(test_cpp_framework_source_scan_gate PRIVATE
      $<$<CONFIG:Release>:/O2>)
  endif()
  zlink_framework_cpp_add_test(
    NAME test_cpp_framework_source_scan_gate
    COMMAND test_cpp_framework_source_scan_gate
    LABELS "framework-contract"
    TIMEOUT 60)
  set(ZLINK_FRAMEWORK_CPP_TOOLING_CONTRACT_ARGS
    -D ZLINK_FRAMEWORK_CPP_SOURCE_DIR=${CMAKE_CURRENT_LIST_DIR}
    -D ZLINK_FRAMEWORK_CPP_BUILD_DIR=${CMAKE_CURRENT_BINARY_DIR})
  if(WIN32)
    # The Windows smoke checks the solution of the vs2022 preset, whichever generator builds this tree.
    list(APPEND ZLINK_FRAMEWORK_CPP_TOOLING_CONTRACT_ARGS
      -D "ZLINK_FRAMEWORK_CPP_TOOLING_GENERATOR=Visual Studio 17 2022"
      -D ZLINK_FRAMEWORK_CPP_TOOLING_GENERATOR_PLATFORM=x64)
  endif()
  # Reuse this build's vcpkg packages so the configure smoke does not reinstall the manifest.
  if(VCPKG_INSTALLED_DIR)
    list(APPEND ZLINK_FRAMEWORK_CPP_TOOLING_CONTRACT_ARGS
      -D ZLINK_FRAMEWORK_CPP_TOOLING_VCPKG_INSTALLED_DIR=${VCPKG_INSTALLED_DIR}
      -D ZLINK_FRAMEWORK_CPP_TOOLING_VCPKG_TARGET_TRIPLET=${VCPKG_TARGET_TRIPLET})
  endif()
  if(CMAKE_TOOLCHAIN_FILE)
    list(APPEND ZLINK_FRAMEWORK_CPP_TOOLING_CONTRACT_ARGS
      -D ZLINK_FRAMEWORK_CPP_TOOLING_CMAKE_TOOLCHAIN_FILE=${CMAKE_TOOLCHAIN_FILE})
  endif()
  if(CMAKE_PREFIX_PATH)
    # Preserve the prefix list across CTest command argument expansion.
    string(REPLACE ";" "\;" tooling_cmake_prefix_path
      "${CMAKE_PREFIX_PATH}")
    list(APPEND ZLINK_FRAMEWORK_CPP_TOOLING_CONTRACT_ARGS
      -D
      "ZLINK_FRAMEWORK_CPP_TOOLING_CMAKE_PREFIX_PATH=${tooling_cmake_prefix_path}")
  endif()
  foreach(tooling_dependency IN ITEMS
      protobuf_DIR
      absl_DIR
      utf8_range_DIR
      ZLINK_FRAMEWORK_CPP_LOCAL_ZLINK_CPP_PREFIX
      ZLINK_FRAMEWORK_CPP_LOCAL_ZLINK_CORE_PREFIX
      ZLINK_FRAMEWORK_CPP_USE_BINDINGS_SOURCE)
    if(DEFINED ${tooling_dependency} AND NOT "${${tooling_dependency}}" STREQUAL "")
      list(APPEND ZLINK_FRAMEWORK_CPP_TOOLING_CONTRACT_ARGS
        -D ZLINK_FRAMEWORK_CPP_TOOLING_${tooling_dependency}=${${tooling_dependency}})
    endif()
  endforeach()
  zlink_framework_cpp_add_test(
    NAME test_cpp_framework_tooling_contract
    COMMAND ${CMAKE_COMMAND}
      ${ZLINK_FRAMEWORK_CPP_TOOLING_CONTRACT_ARGS}
      -P
      ${CMAKE_CURRENT_LIST_DIR}/tests/Zlink.Framework.ContractTests/verify_tooling_contract.cmake
    LABELS "framework-contract;framework-package;framework-tooling"
    TIMEOUT 120
    PROPERTIES
      RESOURCE_LOCK "zlink-cpp-vcpkg")
  zlink_framework_cpp_add_test(
    NAME test_cpp_framework_windows_test_path
    COMMAND ${CMAKE_COMMAND}
      -DZLINK_FRAMEWORK_CPP_SOURCE_DIR=${CMAKE_CURRENT_LIST_DIR}
      -DZLINK_FRAMEWORK_CPP_BUILD_DIR=${CMAKE_CURRENT_BINARY_DIR}
      -P ${CMAKE_CURRENT_LIST_DIR}/tests/Zlink.Framework.ContractTests/verify_windows_test_path.cmake
    LABELS "framework-contract;framework-regression;framework-tooling"
    TIMEOUT 30)
  zlink_framework_cpp_add_test(
    NAME test_cpp_framework_label_contract
    COMMAND ${CMAKE_COMMAND}
      -D
      ZLINK_FRAMEWORK_CPP_SOURCE_DIR=${CMAKE_CURRENT_LIST_DIR}
      -D
      ZLINK_FRAMEWORK_CPP_BUILD_DIR=${CMAKE_CURRENT_BINARY_DIR}
      -D
      ZLINK_FRAMEWORK_CPP_CONFIGURATION=${ZLINK_FRAMEWORK_CPP_TEST_CONFIGURATION}
      -D
      ZLINK_FRAMEWORK_CPP_EXPECT_COVERAGE_LABEL=${ZLINK_FRAMEWORK_CPP_ENABLE_COVERAGE}
      -P
      ${CMAKE_CURRENT_LIST_DIR}/tests/Zlink.Framework.ContractTests/verify_ctest_label_contract.cmake
    LABELS "framework-contract;framework-regression"
    TIMEOUT 30)

  add_zlink_framework_test(
    test_cpp_framework_deliverydispatch_readiness
    tests/Zlink.Framework.UnitTests/test_cpp_framework_deliverydispatch_readiness.cpp
    "framework-unit;framework-regression")
  add_zlink_framework_test(
    test_cpp_framework_runtime_status_publication
    tests/Zlink.Framework.UnitTests/test_cpp_framework_runtime_status_publication.cpp
    "framework-unit;framework-contract;framework-host;framework-observability"
    unit)
  add_zlink_framework_test(
    test_cpp_framework_app_host
    tests/Zlink.Framework.UnitTests/test_cpp_framework_app_host.cpp
    "framework-unit;framework-host;framework-config;framework-http;framework-http-e2e")
  add_zlink_framework_test(
    test_cpp_framework_host_teardown
    tests/Zlink.Framework.UnitTests/test_cpp_framework_host_teardown.cpp
    "framework-unit;framework-regression;framework-host"
    unit)
  target_use_zlink_gtest_main(test_cpp_framework_host_teardown)
  add_zlink_framework_test(
    test_cpp_framework_logging_async
    tests/Zlink.Framework.UnitTests/test_cpp_framework_logging_async.cpp
    "framework-unit;framework-regression;framework-config"
    unit)
  target_use_zlink_gtest_main(test_cpp_framework_logging_async)
  add_zlink_framework_test(
    test_cpp_framework_http_startup
    tests/Zlink.Framework.UnitTests/test_cpp_framework_http_startup.cpp
    "framework-unit;framework-contract;framework-host;framework-http;framework-regression"
    unit)
  zlink_framework_cpp_add_boost_headers(test_cpp_framework_http_startup)
  target_use_zlink_gtest_main(test_cpp_framework_http_startup)
  add_zlink_framework_test(
    test_cpp_framework_listener_identity
    tests/Zlink.Framework.UnitTests/test_cpp_framework_listener_identity.cpp
    "framework-unit;framework-contract;framework-regression;framework-zlink-channel"
    unit)
  target_use_zlink_gtest_main(test_cpp_framework_listener_identity)
  target_include_directories(test_cpp_framework_listener_identity PRIVATE
    ${ZLINK_FRAMEWORK_CPP_WIRE_DIR}/generated/cpp)
  add_zlink_framework_test(
    test_cpp_framework_metadata_boundary
    tests/Zlink.Framework.UnitTests/test_cpp_framework_metadata_boundary.cpp
    "framework-unit;framework-contract;framework-client-server" unit)
  target_include_directories(test_cpp_framework_metadata_boundary PRIVATE
    ${ZLINK_FRAMEWORK_CPP_WIRE_DIR}/generated/cpp
    ${CMAKE_CURRENT_BINARY_DIR})
  target_use_zlink_gtest_main(test_cpp_framework_metadata_boundary)
  add_dependencies(test_cpp_framework_metadata_boundary zlink_framework_channel_header_proto)
  add_zlink_framework_test(
    test_cpp_framework_client_server_runtime
    tests/Zlink.Framework.UnitTests/test_cpp_framework_client_server_runtime.cpp
    "framework-unit;framework-regression;framework-client-server;framework-monitoring")
  add_zlink_framework_test(
    test_cpp_framework_client_server_observation
    tests/Zlink.Framework.UnitTests/test_cpp_framework_client_server_observation.cpp
    "framework-unit;framework-regression;framework-client-server;framework-monitoring")
  target_include_directories(test_cpp_framework_client_server_observation PRIVATE
    ${ZLINK_FRAMEWORK_CPP_WIRE_DIR}/generated/cpp
    ${CMAKE_CURRENT_BINARY_DIR})
  add_dependencies(test_cpp_framework_client_server_observation
    zlink_framework_service_wire_proto)
  foreach(_cs_sd_target IN ITEMS
      test_cpp_framework_client_server_single_dealer_transport
      test_cpp_framework_client_server_single_dealer_server
      test_cpp_framework_client_server_single_dealer_topology)
    set(_cs_sd_options)
    if(_cs_sd_target STREQUAL "test_cpp_framework_client_server_single_dealer_transport")
      set(_cs_sd_options COUNT_ALLOCATIONS)
    endif()
    add_zlink_framework_test(
      ${_cs_sd_target}
      tests/Zlink.Framework.UnitTests/${_cs_sd_target}.cpp
      "framework-unit;framework-regression;framework-client-server;framework-monitoring"
      ${_cs_sd_options})
    target_use_zlink_gtest_main(${_cs_sd_target})
    target_include_directories(${_cs_sd_target} PRIVATE
      ${ZLINK_FRAMEWORK_CPP_WIRE_DIR}/generated/cpp
      ${CMAKE_CURRENT_BINARY_DIR})
    add_dependencies(${_cs_sd_target}
      zlink_framework_service_wire_proto
      zlink_framework_channel_header_proto)
  endforeach()
  add_zlink_framework_test(
    test_cpp_framework_client_server_reply_queue
    tests/Zlink.Framework.UnitTests/test_cpp_framework_client_server_reply_queue.cpp
    "framework-unit;framework-regression;framework-client-server;backpressure")
  target_use_zlink_gtest_main(test_cpp_framework_client_server_reply_queue)
  add_zlink_framework_test(
    test_cpp_framework_client_server_reply_wait
    tests/Zlink.Framework.UnitTests/test_cpp_framework_client_server_reply_wait.cpp
    "framework-unit;framework-regression;framework-client-server;backpressure")
  target_use_zlink_gtest_main(test_cpp_framework_client_server_reply_wait)
  target_include_directories(test_cpp_framework_client_server_reply_wait PRIVATE
    ${ZLINK_FRAMEWORK_CPP_WIRE_DIR}/generated/cpp
    ${CMAKE_CURRENT_BINARY_DIR})
  add_dependencies(test_cpp_framework_client_server_reply_wait
    zlink_framework_service_wire_proto
    zlink_framework_channel_header_proto)
  set_tests_properties(test_cpp_framework_client_server_reply_wait PROPERTIES
    RESOURCE_LOCK zlink_cpp_heavy_runtime
    TIMEOUT 600)
  zlink_framework_cpp_add_test_program(test_cpp_framework_client_server_manual_snapshot
    tests/Zlink.Framework.UnitTests/test_cpp_framework_client_server_manual_snapshot.cpp)
  zlink_framework_cpp_add_boost_headers(test_cpp_framework_client_server_manual_snapshot)
  target_link_libraries(test_cpp_framework_client_server_manual_snapshot PRIVATE zlink::framework)
  target_link_zlink_test_harness(test_cpp_framework_client_server_manual_snapshot)
  target_include_directories(test_cpp_framework_client_server_manual_snapshot PRIVATE
    ${ZLINK_FRAMEWORK_CPP_DIR}/framework/src
    ${ZLINK_FRAMEWORK_CPP_DIR}/tests/support
    ${ZLINK_FRAMEWORK_CPP_WIRE_DIR}/generated/cpp
    ${CMAKE_CURRENT_BINARY_DIR})
  zlink_framework_cpp_enable_test_assertions(test_cpp_framework_client_server_manual_snapshot)
  zlink_framework_cpp_enable_test_unused_result_errors(test_cpp_framework_client_server_manual_snapshot)
  zlink_framework_cpp_add_test(
    NAME test_cpp_framework_client_server_manual_without_store
    COMMAND test_cpp_framework_client_server_runtime --manual-client-without-store
    LABELS "framework-unit;framework-client-server"
    TIMEOUT 60)
  zlink_framework_cpp_add_test(
    NAME test_cpp_framework_client_server_manual_snapshot
    COMMAND test_cpp_framework_client_server_manual_snapshot --manual-server-snapshot
    LABELS "framework-unit;framework-client-server;framework-monitoring"
    TIMEOUT 60)
  zlink_framework_cpp_add_test(
    NAME test_cpp_framework_client_server_manual_snapshot_same_channel_client
    COMMAND test_cpp_framework_client_server_manual_snapshot --manual-server-snapshot-same-channel-client
    LABELS "framework-unit;framework-client-server;framework-monitoring"
    TIMEOUT 60)
  zlink_framework_cpp_add_test(
    NAME test_cpp_framework_client_server_manual_snapshot_other_channel_client
    COMMAND test_cpp_framework_client_server_manual_snapshot --manual-server-snapshot-other-channel-client
    LABELS "framework-unit;framework-client-server;framework-monitoring"
    TIMEOUT 60)
  zlink_framework_cpp_add_test(
    NAME test_cpp_framework_client_server_manual_drain
    COMMAND test_cpp_framework_client_server_manual_snapshot --manual-server-drain
    LABELS "framework-unit;framework-client-server"
    TIMEOUT 60)
  zlink_framework_cpp_add_test(
    NAME test_cpp_framework_client_server_store_manual_client_drain
    COMMAND test_cpp_framework_client_server_manual_snapshot --store-server-manual-client-drain
    LABELS "framework-unit;framework-client-server"
    TIMEOUT 60)
  zlink_framework_cpp_add_test(
    NAME test_cpp_framework_client_server_manual_snapshot_stop
    COMMAND test_cpp_framework_client_server_manual_snapshot --manual-server-snapshot-stop
    LABELS "framework-unit;framework-client-server;framework-monitoring"
    TIMEOUT 5)
  zlink_framework_cpp_add_test(
    NAME test_cpp_framework_client_server_manual_snapshot_concurrent
    COMMAND test_cpp_framework_client_server_manual_snapshot --manual-server-snapshot-concurrent
    LABELS "framework-unit;framework-client-server;framework-monitoring"
    TIMEOUT 5)
  zlink_framework_cpp_add_test(
    NAME test_cpp_framework_client_server_manual_snapshot_wait_cycle
    COMMAND test_cpp_framework_client_server_manual_snapshot --manual-server-snapshot-wait-cycle
    LABELS "framework-unit;framework-client-server;framework-monitoring"
    TIMEOUT 5)
  zlink_framework_cpp_add_test(
    NAME test_cpp_framework_same_owner_channel
    COMMAND test_cpp_framework_client_server_runtime --same-owner-regression
    LABELS "framework-contract;execution"
    TIMEOUT 60
    PROPERTIES SKIP_RETURN_CODE 77)
  zlink_framework_cpp_add_test(
    NAME test_cpp_framework_same_owner_actor_control
    COMMAND test_cpp_framework_client_server_runtime --same-owner-gated-control
    LABELS "framework-contract;execution"
    TIMEOUT 60)
  target_include_directories(test_cpp_framework_client_server_runtime PRIVATE
    ${ZLINK_FRAMEWORK_CPP_WIRE_DIR}/generated/cpp
    ${CMAKE_CURRENT_BINARY_DIR})
  add_dependencies(test_cpp_framework_client_server_runtime
    zlink_framework_channel_header_proto)
  set_tests_properties(test_cpp_framework_client_server_runtime PROPERTIES
    RESOURCE_LOCK "zlink_cpp_heavy_runtime")
  add_zlink_framework_test(
    test_cpp_framework_actor_gateway
    tests/Zlink.Framework.UnitTests/test_cpp_framework_actor_gateway_main.cpp
    "framework-unit;framework-regression;framework-actor;stream" COUNT_ALLOCATIONS)
  target_sources(test_cpp_framework_actor_gateway PRIVATE
    tests/Zlink.Framework.UnitTests/test_cpp_framework_actor_gateway_actor_identity.cpp
    tests/Zlink.Framework.UnitTests/test_cpp_framework_actor_gateway_actor_join_completion.cpp
    tests/Zlink.Framework.UnitTests/test_cpp_framework_actor_gateway_actor_join_resolution.cpp
    tests/Zlink.Framework.UnitTests/test_cpp_framework_actor_gateway_actor_join_store_wait.cpp
    tests/Zlink.Framework.UnitTests/test_cpp_framework_actor_gateway_binding_policy.cpp
    tests/Zlink.Framework.UnitTests/test_cpp_framework_actor_gateway_disconnect_dispatch.cpp
    tests/Zlink.Framework.UnitTests/test_cpp_framework_actor_gateway_disconnect_wire.cpp
    tests/Zlink.Framework.UnitTests/test_cpp_framework_actor_gateway_native_relay.cpp
    tests/Zlink.Framework.UnitTests/test_cpp_framework_actor_gateway_parked_requests.cpp
    tests/Zlink.Framework.UnitTests/test_cpp_framework_actor_gateway_relay_admission.cpp
    tests/Zlink.Framework.UnitTests/test_cpp_framework_actor_gateway_relay_dispatch.cpp
    tests/Zlink.Framework.UnitTests/test_cpp_framework_actor_gateway_relocation_binding.cpp
    tests/Zlink.Framework.UnitTests/test_cpp_framework_actor_gateway_relocation_fifo.cpp
    tests/Zlink.Framework.UnitTests/test_cpp_framework_actor_gateway_relocation_follow.cpp
    tests/Zlink.Framework.UnitTests/test_cpp_framework_actor_gateway_relocation_leave.cpp
    tests/Zlink.Framework.UnitTests/test_cpp_framework_actor_gateway_relocation_reconcile.cpp
    tests/Zlink.Framework.UnitTests/test_cpp_framework_actor_gateway_session_binding.cpp
    tests/Zlink.Framework.UnitTests/test_cpp_framework_actor_gateway_session_close.cpp
    tests/Zlink.Framework.UnitTests/test_cpp_framework_actor_gateway_session_protobuf.cpp
    tests/Zlink.Framework.UnitTests/test_cpp_framework_actor_gateway_session_push.cpp
    tests/Zlink.Framework.UnitTests/test_cpp_framework_actor_gateway_session_reconnect.cpp
    tests/Zlink.Framework.UnitTests/test_cpp_framework_actor_gateway_session_routes.cpp
    tests/Zlink.Framework.UnitTests/test_cpp_framework_actor_gateway_terminal_metrics.cpp
    tests/Zlink.Framework.UnitTests/test_cpp_framework_actor_gateway_terminal_sdk.cpp
    tests/Zlink.Framework.UnitTests/test_cpp_framework_actor_gateway_wire_contract.cpp
    tests/support/actor_gateway_fixture.cpp)
  zlink_framework_cpp_add_test(
    NAME test_cpp_framework_actor_handoff_races
    COMMAND test_cpp_framework_actor_gateway --handoff-races
    LABELS "framework-unit;framework-regression;framework-actor"
    TIMEOUT 30)
  zlink_framework_cpp_add_test(
    NAME test_cpp_framework_actor_handoff_alloc
    COMMAND test_cpp_framework_actor_gateway --handoff-alloc
    LABELS "framework-unit;framework-regression;framework-actor"
    TIMEOUT 30)
  zlink_framework_cpp_add_test(
    NAME test_cpp_framework_actor_handoff_bytes
    COMMAND test_cpp_framework_actor_gateway --handoff-bytes
    LABELS "framework-contract;framework-regression;framework-actor"
    TIMEOUT 30)
  zlink_framework_cpp_add_test(
    NAME test_cpp_framework_actor_gateway_reply_order
    COMMAND test_cpp_framework_actor_gateway --reply-order
    LABELS "framework-unit;framework-regression;framework-actor;stream"
    TIMEOUT 30)
  add_zlink_framework_test(
    test_cpp_framework_stream_udp
    tests/Zlink.Framework.UnitTests/test_cpp_framework_stream_udp.cpp
    "framework-unit;framework-contract;stream;stream-session"
    contract)
  target_link_libraries(test_cpp_framework_stream_udp PRIVATE zlink::stream_connector)
  zlink_framework_cpp_add_boost_headers(test_cpp_framework_stream_udp)
  zlink_framework_cpp_add_test(
    NAME test_cpp_framework_stream_unreliable_wire_contract
    COMMAND test_cpp_framework_stream_udp unreliable-contract
    LABELS "framework-unit;framework-contract;stream;stream-session"
    TIER contract
    TIMEOUT 30)
  target_include_directories(test_cpp_framework_stream_udp PRIVATE
    ${ZLINK_FRAMEWORK_CPP_WIRE_DIR}/generated/cpp)
  if(ZLINK_FRAMEWORK_CPP_TEST_PROBES)
    target_include_directories(test_cpp_framework_stream_udp PRIVATE
      ${CMAKE_CURRENT_LIST_DIR}/connector/core/src)
    zlink_framework_cpp_add_test(
      NAME test_cpp_framework_stream_unknown_route
      COMMAND test_cpp_framework_stream_udp unknown-route
      LABELS "framework-unit;framework-contract;stream;stream-session"
      TIER contract
      TIMEOUT 30)
    zlink_framework_cpp_add_test(
      NAME test_cpp_framework_stream_delayed_connection_ready
      COMMAND test_cpp_framework_stream_udp delayed-ready
      LABELS "framework-unit;framework-contract;stream;stream-session"
      TIER contract
      TIMEOUT 30)
    zlink_framework_cpp_add_test(
      NAME test_cpp_framework_stream_delayed_connection_ready_burst
      COMMAND test_cpp_framework_stream_udp delayed-ready-burst
      LABELS "framework-unit;framework-contract;stream;stream-session"
      TIER contract
      TIMEOUT 30)
    zlink_framework_cpp_add_test(
      NAME test_cpp_framework_bound_session_core_backpressure
      COMMAND test_cpp_framework_stream_udp backpressure
      LABELS "framework-unit;framework-contract;stream;stream-session"
      TIER contract
      TIMEOUT 30)
  endif()
  set(stream_reliable_transports tcp ws)
  if(ZLINK_HTTP_CLIENT_TEST_WITH_OPENSSL)
    list(APPEND stream_reliable_transports tls wss)
  endif()
  foreach(transport IN LISTS stream_reliable_transports)
    zlink_framework_cpp_add_test(
      NAME test_cpp_framework_stream_unreliable_over_${transport}
      COMMAND test_cpp_framework_stream_udp ${transport}
        "${ZLINK_HTTP_CLIENT_TEST_CERT}" "${ZLINK_HTTP_CLIENT_TEST_KEY}"
      LABELS "framework-unit;framework-contract;stream;stream-session"
      TIER contract
      TIMEOUT 30)
  endforeach()
  if(TARGET zlink::udp_issuer AND ZLINK_HTTP_CLIENT_TEST_WITH_OPENSSL)
    find_path(ZLINK_FRAMEWORK_CPP_UDP_CLIENT_INCLUDE_DIR zlink_udp_client.h
      HINTS "${ZLINK_CPP_CORE_PACKAGE_PREFIX}" "${ZLINK_FRAMEWORK_CPP_LOCAL_ZLINK_CORE_PREFIX}"
      PATH_SUFFIXES include)
    find_library(ZLINK_FRAMEWORK_CPP_UDP_CLIENT_LIBRARY zlink_udp_client
      HINTS "${ZLINK_CPP_CORE_PACKAGE_PREFIX}" "${ZLINK_FRAMEWORK_CPP_LOCAL_ZLINK_CORE_PREFIX}"
      PATH_SUFFIXES lib)
    if(ZLINK_FRAMEWORK_CPP_UDP_CLIENT_LIBRARY AND ZLINK_FRAMEWORK_CPP_UDP_CLIENT_INCLUDE_DIR)
      add_executable(test_cpp_framework_udp_token_fallback
        tests/Zlink.Framework.UnitTests/test_cpp_framework_udp_token_fallback.cpp)
      zlink_framework_cpp_add_boost_headers(test_cpp_framework_udp_token_fallback)
      target_include_directories(test_cpp_framework_udp_token_fallback PRIVATE
        framework/src tests/support "${ZLINK_FRAMEWORK_CPP_UDP_CLIENT_INCLUDE_DIR}")
      target_link_libraries(test_cpp_framework_udp_token_fallback PRIVATE
        zlink::framework zlink::stream_connector zlink::udp_issuer
        "${ZLINK_FRAMEWORK_CPP_UDP_CLIENT_LIBRARY}" opentelemetry-cpp::metrics OpenSSL::SSL OpenSSL::Crypto)
      foreach(scenario IN ITEMS udp-kind6 udp-kind6-prefix udp-compress tls-contract)
        string(REPLACE "-" "_" scenario_suffix "${scenario}")
        zlink_framework_cpp_add_test(
          NAME test_cpp_framework_udp_token_fallback_${scenario_suffix}
          COMMAND test_cpp_framework_udp_token_fallback "tls://127.0.0.1:0"
            "${ZLINK_HTTP_CLIENT_TEST_CERT}" "${ZLINK_HTTP_CLIENT_TEST_KEY}" "${scenario}"
          LABELS "framework-integration;framework-contract;stream;stream-session"
          TIER contract
          TIMEOUT 30)
      endforeach()
      foreach(transport IN ITEMS tls wss)
        foreach(scenario IN ITEMS udp-replay reliable-replay udp-after-close reliable-after-close)
          string(REPLACE "-" "_" scenario_suffix "${scenario}")
          zlink_framework_cpp_add_test(
            NAME test_cpp_framework_udp_token_fallback_${transport}_${scenario_suffix}
            COMMAND test_cpp_framework_udp_token_fallback "${transport}://127.0.0.1:0"
              "${ZLINK_HTTP_CLIENT_TEST_CERT}" "${ZLINK_HTTP_CLIENT_TEST_KEY}" "${scenario}"
            LABELS "framework-integration;framework-contract;stream;stream-session"
            TIER contract
            TIMEOUT 30)
        endforeach()
      endforeach()
    else()
      message(STATUS "UDP token fallback tests require the zlink_udp_client library and header")
    endif()
  endif()
  add_zlink_framework_test(
    test_cpp_framework_bound_session_egress
    tests/Zlink.Framework.UnitTests/test_cpp_framework_bound_session_egress.cpp
    "framework-unit;framework-regression;framework-actor;stream")
  target_include_directories(test_cpp_framework_bound_session_egress PRIVATE
    ${ZLINK_FRAMEWORK_CPP_WIRE_DIR}/generated/cpp)
  add_zlink_framework_test(
    test_cpp_framework_bound_session_close_order
    tests/Zlink.Framework.UnitTests/test_cpp_framework_bound_session_close_order.cpp
    "framework-unit;framework-regression;framework-actor;stream")
  target_include_directories(test_cpp_framework_bound_session_close_order PRIVATE
    ${ZLINK_FRAMEWORK_CPP_WIRE_DIR}/generated/cpp)
  target_link_libraries(test_cpp_framework_actor_gateway PRIVATE
    opentelemetry-cpp::metrics)
  if(CMAKE_SYSTEM_NAME STREQUAL "Linux" AND CMAKE_CXX_COMPILER_ID STREQUAL "GNU" AND NOT ZLINK_FRAMEWORK_CPP_SHARED)
    add_zlink_framework_test(
      test_cpp_framework_actor_queue_cancel_reply_conversion_failure
      tests/Zlink.Framework.UnitTests/test_cpp_framework_actor_gateway_terminal_metrics.cpp
      "framework-unit;framework-regression;framework-actor" unit STANDALONE)
    target_sources(test_cpp_framework_actor_queue_cancel_reply_conversion_failure PRIVATE
      tests/support/actor_gateway_fixture.cpp)
    target_include_directories(test_cpp_framework_actor_queue_cancel_reply_conversion_failure PRIVATE
      ${ZLINK_FRAMEWORK_CPP_WIRE_DIR}/generated/cpp)
    target_link_libraries(test_cpp_framework_actor_queue_cancel_reply_conversion_failure PRIVATE
      opentelemetry-cpp::metrics)
    target_compile_definitions(test_cpp_framework_actor_queue_cancel_reply_conversion_failure PRIVATE
      ZLINK_TEST_WRAP_APPLICATION_PAYLOAD_FROM_PARTS)
    target_link_options(test_cpp_framework_actor_queue_cancel_reply_conversion_failure PRIVATE
      "-Wl,--wrap=_ZN5zlink9framework7runtime8protocol21application_payload_t10from_partsERKSt6vectorINS_9message_tESaIS5_EE")
  endif()
  zlink_framework_cpp_add_test(
    NAME test_cpp_framework_actor_left_settlement_timing
    COMMAND test_cpp_framework_actor_gateway --actor-left-settlement-timing
    LABELS "framework-unit;framework-contract;framework-actor"
    TIER contract
    TIMEOUT 30)
  zlink_framework_cpp_add_test(
    NAME test_cpp_framework_actor_left_owner_gap
    COMMAND test_cpp_framework_actor_gateway --actor-left-owner-gap
    LABELS "framework-unit;framework-contract;framework-actor"
    TIER contract
    TIMEOUT 30)
  zlink_framework_cpp_add_test(
    NAME test_cpp_framework_actor_terminal_sdk
    COMMAND test_cpp_framework_actor_gateway --terminal-sdk
    LABELS "framework-unit;framework-contract;framework-actor;framework-monitoring"
    TIER contract
    TIMEOUT 30)
  zlink_framework_cpp_add_test(
    NAME test_cpp_framework_duplicate_bind_policy
    COMMAND test_cpp_framework_actor_gateway --duplicate-bind-policy
    LABELS "framework-unit;framework-contract;framework-actor;stream"
    TIER contract
    TIMEOUT 30)
  zlink_framework_cpp_add_test(
    NAME test_cpp_framework_session_bound_policy
    COMMAND test_cpp_framework_actor_gateway --session-bound-policy
    LABELS "framework-unit;framework-contract;framework-actor;stream"
    TIER contract
    TIMEOUT 30)
  target_include_directories(test_cpp_framework_actor_gateway PRIVATE
    ${ZLINK_FRAMEWORK_CPP_WIRE_DIR}/generated/cpp
    ${CMAKE_CURRENT_BINARY_DIR})
  add_dependencies(test_cpp_framework_actor_gateway zlink_framework_service_wire_proto)
  foreach(termination_case physical logical disconnect-then-shutdown)
    zlink_framework_cpp_add_test(
      NAME test_cpp_framework_unbound_${termination_case}
      COMMAND test_cpp_framework_actor_gateway --unbound-${termination_case}
      LABELS "framework-unit;framework-contract;framework-actor;stream;termination"
      TIER contract
      TIMEOUT 30)
  endforeach()
  add_zlink_framework_test(
    test_cpp_framework_actor_left_supersession
    tests/Zlink.Framework.UnitTests/test_cpp_framework_actor_left_supersession.cpp
    "framework-unit;framework-contract;framework-actor" contract)
  target_use_zlink_gtest_main(test_cpp_framework_actor_left_supersession)
  target_include_directories(test_cpp_framework_actor_left_supersession PRIVATE
    ${ZLINK_FRAMEWORK_CPP_WIRE_DIR}/generated/cpp)
  add_zlink_framework_test(
    test_cpp_framework_relocation_missing_authority
    tests/Zlink.Framework.UnitTests/test_cpp_framework_relocation_missing_authority.cpp
    "framework-unit;framework-contract;framework-actor;relocation" contract)
  target_use_zlink_gtest_main(test_cpp_framework_relocation_missing_authority)
  target_include_directories(test_cpp_framework_relocation_missing_authority PRIVATE
    ${ZLINK_FRAMEWORK_CPP_WIRE_DIR}/generated/cpp)
  add_zlink_framework_test(
    test_cpp_framework_maintenance_failure
    tests/Zlink.Framework.UnitTests/test_cpp_framework_maintenance_failure.cpp
    "framework-unit;framework-contract;framework-actor;relocation"
    unit COUNT_ALLOCATIONS)
  target_use_zlink_gtest_main(test_cpp_framework_maintenance_failure)
  target_include_directories(test_cpp_framework_maintenance_failure PRIVATE
    ${ZLINK_FRAMEWORK_CPP_WIRE_DIR}/generated/cpp)
  add_zlink_framework_test(
    test_cpp_framework_relocation_seal_contract
    tests/Zlink.Framework.UnitTests/test_cpp_framework_relocation_seal_bound_session_wire.cpp
    "framework-unit;framework-contract;framework-actor;stream;relocation"
    unit)
  target_sources(test_cpp_framework_relocation_seal_contract PRIVATE
    tests/Zlink.Framework.UnitTests/test_cpp_framework_relocation_seal_capacity.cpp
    tests/Zlink.Framework.UnitTests/test_cpp_framework_relocation_seal_lane_suspension.cpp
    tests/Zlink.Framework.UnitTests/test_cpp_framework_relocation_seal_mailbox_claim.cpp
    tests/Zlink.Framework.UnitTests/test_cpp_framework_relocation_seal_native_claim.cpp
    tests/Zlink.Framework.UnitTests/test_cpp_framework_relocation_seal_native_spot_seal.cpp
    tests/Zlink.Framework.UnitTests/test_cpp_framework_relocation_seal_retained_follow.cpp
    tests/Zlink.Framework.UnitTests/test_cpp_framework_relocation_seal_session_relay.cpp
    tests/Zlink.Framework.UnitTests/test_cpp_framework_relocation_seal_source_cut.cpp
    tests/Zlink.Framework.UnitTests/test_cpp_framework_relocation_seal_source_lookup.cpp)
  target_use_zlink_gtest_main(test_cpp_framework_relocation_seal_contract)
  target_include_directories(test_cpp_framework_relocation_seal_contract PRIVATE
    ${CMAKE_CURRENT_BINARY_DIR}
    ${ZLINK_FRAMEWORK_CPP_WIRE_DIR}/generated/cpp)
  target_link_libraries(test_cpp_framework_relocation_seal_contract PRIVATE protobuf::libprotobuf)
  add_dependencies(test_cpp_framework_relocation_seal_contract zlink_framework_service_wire_proto)
  add_zlink_framework_test(
    test_cpp_framework_session_seal_relay
    tests/Zlink.Framework.UnitTests/test_cpp_framework_session_seal_relay.cpp
    "framework-unit;framework-contract;framework-actor;stream;relocation"
    unit)
  target_use_zlink_gtest_main(test_cpp_framework_session_seal_relay)
  target_include_directories(test_cpp_framework_session_seal_relay PRIVATE
    ${ZLINK_FRAMEWORK_CPP_WIRE_DIR}/generated/cpp)
  zlink_framework_cpp_add_test(
    NAME test_cpp_framework_infrastructure_store_wait
    COMMAND test_cpp_framework_actor_gateway --infrastructure-store-wait
    LABELS "framework-unit;framework-regression;framework-actor"
    TIMEOUT 30)
  foreach(close_case unbound binding)
    zlink_framework_cpp_add_test(
      NAME test_cpp_framework_bound_session_close_${close_case}
      COMMAND test_cpp_framework_actor_gateway --close-${close_case}
      LABELS "framework-unit;framework-regression;framework-actor"
      TIMEOUT 30)
  endforeach()
  target_link_libraries(test_cpp_framework_app_host PRIVATE zlink::http_client)
  if(ZLINK_FRAMEWORK_CPP_ENABLE_COVERAGE)
    set(ZLINK_FRAMEWORK_HTTP_TEST_HTTP_ENDPOINT "http://127.0.0.1:18180")
    set(ZLINK_FRAMEWORK_HTTP_TEST_HTTPS_INVALID_ENDPOINT "https://127.0.0.1:18543")
    set(ZLINK_FRAMEWORK_HTTP_TEST_HTTPS_ENDPOINT "https://127.0.0.1:18544")
    set(ZLINK_FRAMEWORK_HTTP_TEST_HTTPS_CLIENT_BASE_URL "https://localhost:18544")
  else()
    set(ZLINK_FRAMEWORK_HTTP_TEST_HTTP_ENDPOINT "http://127.0.0.1:18080")
    set(ZLINK_FRAMEWORK_HTTP_TEST_HTTPS_INVALID_ENDPOINT "https://127.0.0.1:18443")
    set(ZLINK_FRAMEWORK_HTTP_TEST_HTTPS_ENDPOINT "https://127.0.0.1:18444")
    set(ZLINK_FRAMEWORK_HTTP_TEST_HTTPS_CLIENT_BASE_URL "https://localhost:18444")
  endif()
  target_compile_definitions(test_cpp_framework_app_host PRIVATE
    ZLINK_FRAMEWORK_HTTP_TEST_HTTP_ENDPOINT="${ZLINK_FRAMEWORK_HTTP_TEST_HTTP_ENDPOINT}"
    ZLINK_FRAMEWORK_HTTP_TEST_HTTPS_INVALID_ENDPOINT="${ZLINK_FRAMEWORK_HTTP_TEST_HTTPS_INVALID_ENDPOINT}"
    ZLINK_FRAMEWORK_HTTP_TEST_HTTPS_ENDPOINT="${ZLINK_FRAMEWORK_HTTP_TEST_HTTPS_ENDPOINT}"
    ZLINK_FRAMEWORK_HTTP_TEST_HTTPS_CLIENT_BASE_URL="${ZLINK_FRAMEWORK_HTTP_TEST_HTTPS_CLIENT_BASE_URL}")
  if(ZLINK_HTTP_CLIENT_TEST_WITH_OPENSSL)
    target_compile_definitions(test_cpp_framework_app_host PRIVATE
      ZLINK_FRAMEWORK_HTTP_TEST_WITH_OPENSSL)
  endif()
  zlink_framework_cpp_add_test(
    NAME test_cpp_framework_completion_dispatcher_hosts
    COMMAND test_cpp_framework_app_host --dispatcher-hosts
    LABELS "framework-unit;framework-regression;framework-host;resource"
    TIMEOUT 30)
  zlink_framework_cpp_add_test(
    NAME test_cpp_framework_no_telemetry_provider_host
    COMMAND test_cpp_framework_app_host --no-provider-host
    LABELS "framework-unit;framework-regression;framework-host;diagnostics"
    TIMEOUT 30)
  zlink_framework_cpp_add_test(
    NAME test_cpp_framework_empty_telemetry_provider_host
    COMMAND test_cpp_framework_app_host --empty-provider-owner
    LABELS "framework-unit;framework-regression;framework-host;diagnostics"
    TIMEOUT 30)
  if(WIN32)
    # Keep the process boundary even when the default test build links the framework statically.
    add_library(zlink_process_executor_fixture SHARED tests/support/process_executor.cpp)
    target_link_libraries(zlink_process_executor_fixture PRIVATE zlink::framework)
    zlink_framework_cpp_add_boost_headers(zlink_process_executor_fixture)
    target_include_directories(zlink_process_executor_fixture PRIVATE framework/src)
    add_executable(test_cpp_framework_process_executor
      tests/Zlink.Framework.UnitTests/test_cpp_framework_process_executor.cpp)
    target_compile_features(test_cpp_framework_process_executor PRIVATE cxx_std_20)
    target_link_libraries(test_cpp_framework_process_executor PRIVATE zlink_process_executor_fixture)
    foreach(_executor call observation multicast)
      foreach(_mode host standalone)
        zlink_framework_cpp_add_test(
          NAME test_cpp_framework_process_executor_${_executor}_${_mode}
          COMMAND test_cpp_framework_process_executor ${_executor} ${_mode}
          LABELS "framework-unit;framework-regression;framework-host"
          TIMEOUT 15)
      endforeach()
    endforeach()
    zlink_framework_cpp_add_test(
      NAME test_cpp_framework_process_executor_live_host
      COMMAND test_cpp_framework_process_executor live host
      LABELS "framework-unit;framework-regression;framework-host"
      TIMEOUT 15)
    zlink_framework_cpp_add_test(
      NAME test_cpp_framework_windows_break_shutdown
      COMMAND test_cpp_framework_app_host --windows-break-shutdown
      LABELS "framework-unit;framework-regression;framework-host"
      TIMEOUT 30)
  endif()
  if(ZLINK_FRAMEWORK_CPP_REQUIRE_HTTP_PERF_REPORT)
    zlink_framework_cpp_add_test(
      NAME test_cpp_framework_http_perf_gate
      COMMAND ${CMAKE_COMMAND}
        -D
        ZLINK_FRAMEWORK_CPP_SOURCE_DIR=${CMAKE_CURRENT_LIST_DIR}
        -P
        ${CMAKE_CURRENT_LIST_DIR}/tests/Zlink.Framework.PerfTests/http_perf_gate.cmake
      LABELS "framework-http-perf;framework-regression;http"
      TIMEOUT 30
      ENVIRONMENT "ZLINK_FRAMEWORK_HTTP_PERF_REQUIRED=1")
  endif()
  zlink_framework_cpp_add_test_program(test_cpp_framework_entry_spot_admission_burst
    tests/Zlink.Framework.PerfTests/entry_spot_admission_burst.cpp)
  target_include_directories(test_cpp_framework_entry_spot_admission_burst PRIVATE
    ${CMAKE_CURRENT_LIST_DIR}/framework/src
    ${ZLINK_FRAMEWORK_CPP_WIRE_DIR}/generated/cpp)
  target_link_libraries(test_cpp_framework_entry_spot_admission_burst PRIVATE
    zlink_framework Threads::Threads)
  zlink_framework_cpp_add_test(
    NAME test_cpp_framework_entry_spot_admission_burst
    COMMAND test_cpp_framework_entry_spot_admission_burst
    LABELS "framework-perf-smoke;framework-regression;spot-actor"
    TIER integration
    TIMEOUT 30)
  set_tests_properties(
    test_cpp_framework_app_host
    PROPERTIES
      RESOURCE_LOCK zlink_cpp_framework_http_ports)
  # Observe native synchronization in the real DI module independently of
  # whether the Framework package is built as a static or shared library.
  add_executable(test_cpp_framework_DI_singleton
    tests/Zlink.Framework.UnitTests/test_cpp_framework_di_singleton.cpp
    framework/src/runtime/configuration/services.cpp
    framework/src/runtime/execution/state_lane.cpp
    framework/src/runtime/dispatch/offload_executor.cpp
    framework/src/runtime/diagnostics/logging.cpp
    framework/src/runtime/diagnostics/process_telemetry_delivery.cpp)
  target_compile_features(test_cpp_framework_DI_singleton PRIVATE cxx_std_20)
  target_include_directories(test_cpp_framework_DI_singleton PRIVATE
    ${ZLINK_FRAMEWORK_CPP_DIR}/framework/src
    ${ZLINK_FRAMEWORK_CPP_DIR}/framework/include
    ${ZLINK_FRAMEWORK_CPP_WIRE_DIR}/generated/cpp)
  target_link_libraries(test_cpp_framework_DI_singleton PRIVATE
    zlink::framework_provider_abstractions zlink::cpp Threads::Threads opentelemetry-cpp::api
    zlink_framework_service_wire_proto)
  zlink_enable_coverage(test_cpp_framework_DI_singleton)
  if(CMAKE_SYSTEM_NAME STREQUAL "Linux")
    target_link_options(test_cpp_framework_DI_singleton PRIVATE
      "LINKER:--wrap=pthread_once" "LINKER:--wrap=pthread_mutex_lock")
  endif()
  zlink_framework_cpp_add_test(
    NAME test_cpp_framework_DI_singleton
    COMMAND test_cpp_framework_DI_singleton
    LABELS "framework-unit;framework-regression;DI;scope"
    TIER unit
    TIMEOUT 0)
  add_zlink_framework_test(
    test_cpp_framework_DI_scope
    tests/Zlink.Framework.UnitTests/test_cpp_framework_di.cpp
    "framework-unit;framework-regression;DI;scope")
  add_zlink_framework_test(
    test_cpp_framework_prestart_call
    tests/Zlink.Framework.UnitTests/test_cpp_framework_prestart_call.cpp
    "framework-unit;framework-host;messaging"
    unit)
  target_use_zlink_gtest_main(test_cpp_framework_prestart_call)
  add_zlink_framework_test(
    test_cpp_framework_startup_dependencies
    tests/Zlink.Framework.UnitTests/test_cpp_framework_startup_dependencies.cpp
    "framework-unit;DI;framework-host")
  add_zlink_framework_test(
    test_cpp_framework_runtime_integration
    tests/Zlink.Framework.UnitTests/test_cpp_framework_runtime_integration.cpp
    "framework-unit;framework-integration;runtime"
    unit)
  add_zlink_framework_test(
    test_cpp_framework_async_task
    tests/Zlink.Framework.UnitTests/test_cpp_framework_async_task.cpp
    "framework-unit;framework-regression;async")
  zlink_framework_cpp_add_boost_headers(test_cpp_framework_async_task)
  add_zlink_framework_test(
    test_cpp_framework_observe_until
    tests/Zlink.Framework.UnitTests/test_cpp_framework_observe_until.cpp
    "framework-unit;framework-regression;async")
  zlink_framework_cpp_add_test(
    NAME test_cpp_framework_coroutine_executor_capture_lifetime
    COMMAND test_cpp_framework_async_task --coroutine-executor-capture-lifetime
    LABELS "framework-unit;framework-regression;async;resource"
    TIMEOUT 30)
  add_zlink_framework_test(
    test_cpp_framework_completion_allocations
    tests/Zlink.Framework.UnitTests/test_cpp_framework_completion_allocations.cpp
    "framework-unit;framework-regression;async" COUNT_ALLOCATIONS)
  add_zlink_framework_test(
    test_cpp_framework_outside_runtime_resumption
    tests/Zlink.Framework.UnitTests/test_cpp_framework_outside_runtime_resumption.cpp
    "framework-unit;framework-regression;async")
  add_zlink_framework_test(
    test_cpp_framework_yield_admission
    tests/Zlink.Framework.UnitTests/test_cpp_framework_yield_admission.cpp
    "framework-unit;framework-contract;framework-regression;execution;yield"
    unit)
  add_zlink_framework_test(
    test_cpp_framework_executor_owner
    tests/Zlink.Framework.UnitTests/test_cpp_framework_executor_owner.cpp
    "framework-unit;framework-regression;framework-host;async")
  add_zlink_framework_test(
    test_cpp_framework_actor_join_handoff_id
    tests/Zlink.Framework.UnitTests/test_cpp_framework_actor_join_handoff_id.cpp
    "framework-unit;framework-regression;actor-join")
  target_include_directories(test_cpp_framework_actor_join_handoff_id PRIVATE
    ${ZLINK_FRAMEWORK_CPP_WIRE_DIR}/generated/cpp)
  add_zlink_framework_test(
    test_cpp_framework_receive_role_handoff
    tests/Zlink.Framework.UnitTests/test_cpp_framework_receive_role_handoff.cpp
    "framework-unit;framework-contract;execution;resource" unit STANDALONE)
  target_use_zlink_gtest_main(test_cpp_framework_receive_role_handoff)
  target_include_directories(test_cpp_framework_receive_role_handoff PRIVATE
    ${ZLINK_FRAMEWORK_CPP_WIRE_DIR}/generated/cpp)
  target_sources(test_cpp_framework_receive_role_handoff PRIVATE
    tests/support/allocation_counter.cpp)
  if(CMAKE_SYSTEM_NAME STREQUAL "Linux" AND CMAKE_CXX_COMPILER_ID STREQUAL "GNU")
    target_compile_definitions(test_cpp_framework_receive_role_handoff PRIVATE
      ZLINK_TEST_HANDOFF_TRYLOCK_WRAP)
    target_link_options(test_cpp_framework_receive_role_handoff PRIVATE
      "LINKER:--wrap=pthread_mutex_trylock")
  endif()

  add_zlink_framework_test(
    test_cpp_framework_receive_role_completion
    tests/Zlink.Framework.UnitTests/test_cpp_framework_receive_role_completion.cpp
    "framework-unit;execution;operation;resource"
    unit STANDALONE)
  target_include_directories(test_cpp_framework_receive_role_completion PRIVATE
    ${ZLINK_FRAMEWORK_CPP_WIRE_DIR}/generated/cpp)
  zlink_framework_cpp_add_boost_headers(test_cpp_framework_receive_role_completion)
  if(ZLINK_FRAMEWORK_CPP_TEST_PROBES AND NOT ZLINK_FRAMEWORK_CPP_SHARED)
    add_zlink_framework_test(
      test_cpp_framework_receive_management
      tests/Zlink.Framework.UnitTests/test_cpp_framework_receive_management.cpp
      "framework-unit;framework-regression;execution"
      unit)
    target_use_zlink_gtest_main(test_cpp_framework_receive_management)
    target_include_directories(test_cpp_framework_receive_management PRIVATE
      ${ZLINK_FRAMEWORK_CPP_WIRE_DIR}/generated/cpp)
  endif()
  # The wait-entry hook uses GNU's 64-bit libstdc++ chrono ABI.
  if(CMAKE_SYSTEM_NAME STREQUAL "Linux"
     AND CMAKE_CXX_COMPILER_ID STREQUAL "GNU"
     AND CMAKE_SIZEOF_VOID_P EQUAL 8)
    add_zlink_framework_test(
      test_cpp_framework_mailbox_owner_dispatch
      tests/Zlink.Framework.UnitTests/test_cpp_framework_mailbox_owner_dispatch.cpp
      "framework-unit;framework-regression;execution;resource"
      unit STANDALONE)
    target_include_directories(test_cpp_framework_mailbox_owner_dispatch PRIVATE
      ${ZLINK_FRAMEWORK_CPP_WIRE_DIR}/generated/cpp)
    zlink_framework_cpp_add_boost_headers(test_cpp_framework_mailbox_owner_dispatch)
    target_link_options(test_cpp_framework_mailbox_owner_dispatch PRIVATE
      "LINKER:--wrap=_ZN5zlink9framework7runtime18offload_executor_t10start_roleESt10shared_ptrINS2_6role_tEE"
      "LINKER:--wrap=zlink_router_recv")
    set(ZLINK_TEST_RECEIVE_WAIT_SYMBOL
      "_ZN5zlink9framework7runtime4host21public_host_runtime_t33wait_for_hosted_dispatch_activityENSt6chrono8durationIlSt5ratioILl1ELl1000EEEEbSt8optionalINS4_10time_pointINS4_3_V212steady_clockENS5_IlS6_ILl1ELl1000000000EEEEEEE")
    target_compile_definitions(test_cpp_framework_receive_role_completion PRIVATE
      ZLINK_TEST_RECEIVE_WAIT_WRAP=1
      ZLINK_TEST_RECEIVE_WAIT_SYMBOL="${ZLINK_TEST_RECEIVE_WAIT_SYMBOL}")
    target_link_options(test_cpp_framework_receive_role_completion PRIVATE
      "LINKER:--wrap=zlink_poller_add" "LINKER:--wrap=zlink_poller_wait"
      "LINKER:--wrap=${ZLINK_TEST_RECEIVE_WAIT_SYMBOL}")
  endif()
  add_zlink_framework_test(
    test_cpp_framework_execution
    tests/Zlink.Framework.UnitTests/test_cpp_framework_execution.cpp
    "framework-unit;framework-contract;framework-regression;execution;spot;yield"
    unit)
  target_sources(test_cpp_framework_execution PRIVATE
    tests/Zlink.Framework.UnitTests/test_cpp_framework_execution_actor_cutover.cpp
    tests/Zlink.Framework.UnitTests/test_cpp_framework_execution_actor_join_admission.cpp
    tests/Zlink.Framework.UnitTests/test_cpp_framework_execution_actor_join_finalize.cpp
    tests/Zlink.Framework.UnitTests/test_cpp_framework_execution_dispatch_observation.cpp
    tests/Zlink.Framework.UnitTests/test_cpp_framework_execution_lifecycle_fifo.cpp
    tests/Zlink.Framework.UnitTests/test_cpp_framework_execution_mailbox_shutdown.cpp
    tests/Zlink.Framework.UnitTests/test_cpp_framework_execution_relocation_barriers.cpp
    tests/Zlink.Framework.UnitTests/test_cpp_framework_execution_request_turns.cpp
    tests/Zlink.Framework.UnitTests/test_cpp_framework_execution_serial_scheduling.cpp
    tests/Zlink.Framework.UnitTests/test_cpp_framework_execution_spot_close.cpp
    tests/Zlink.Framework.UnitTests/test_cpp_framework_execution_spot_gate.cpp
    tests/Zlink.Framework.UnitTests/test_cpp_framework_execution_state_owner.cpp
    tests/Zlink.Framework.UnitTests/test_cpp_framework_execution_timer_lifecycle.cpp
    tests/Zlink.Framework.UnitTests/test_cpp_framework_execution_worker_dispatch.cpp
    tests/support/execution_serial_fixture.cpp
    tests/support/execution_wait.cpp)
  target_include_directories(test_cpp_framework_execution PRIVATE
    ${ZLINK_FRAMEWORK_CPP_WIRE_DIR}/generated/cpp)
  add_zlink_framework_test(
    test_cpp_framework_spot_timer_generation
    tests/Zlink.Framework.UnitTests/test_cpp_framework_spot_timer_generation.cpp
    "framework-unit;framework-contract;framework-regression;spot"
    unit)
  target_use_zlink_gtest_main(test_cpp_framework_spot_timer_generation)
  target_include_directories(test_cpp_framework_spot_timer_generation PRIVATE
    ${ZLINK_FRAMEWORK_CPP_WIRE_DIR}/generated/cpp)
  zlink_framework_cpp_add_test_program(test_cpp_framework_route_channel_request
    tests/Zlink.Framework.UnitTests/test_cpp_framework_route_channel_request.cpp)
  target_use_zlink_gtest_main(test_cpp_framework_route_channel_request)
  target_link_libraries(test_cpp_framework_route_channel_request PRIVATE zlink::framework)
  target_include_directories(test_cpp_framework_route_channel_request PRIVATE
    ${ZLINK_FRAMEWORK_CPP_DIR}/framework/src
    ${ZLINK_FRAMEWORK_CPP_WIRE_DIR}/generated/cpp)
  zlink_framework_cpp_add_test(
    NAME test_cpp_framework_route_channel_request
    COMMAND test_cpp_framework_route_channel_request
    LABELS "framework-unit;framework-contract;framework-regression;execution"
    TIER unit
    TIMEOUT 30)
  zlink_framework_cpp_add_test(
    NAME test_cpp_framework_readiness_behind_close
    COMMAND test_cpp_framework_execution --readiness-behind-close
    LABELS "framework-unit;framework-contract;execution;spot;relocation"
    TIER unit
    TIMEOUT 30)
  zlink_framework_cpp_add_test(
    NAME test_cpp_framework_readiness_retired_source
    COMMAND test_cpp_framework_execution --readiness-retired-source
    LABELS "framework-unit;framework-contract;execution;spot;relocation"
    TIER unit
    TIMEOUT 30)
  zlink_framework_cpp_add_test(
    NAME test_cpp_framework_readiness_completion_lifetime
    COMMAND test_cpp_framework_execution --readiness-completion-lifetime
    LABELS "framework-unit;framework-contract;execution;spot;relocation"
    TIER unit
    TIMEOUT 30)
  zlink_framework_cpp_add_test(
    NAME test_cpp_framework_deferred_coroutine_gate
    COMMAND test_cpp_framework_execution --deferred-coroutine-gate
    LABELS "framework-unit;framework-contract;execution;spot"
    TIER unit
    TIMEOUT 30)
  zlink_framework_cpp_add_test_program(test_cpp_framework_lane_getters COUNT_ALLOCATIONS
    tests/Zlink.Framework.UnitTests/test_cpp_framework_lane_getters.cpp)
  target_use_zlink_gtest_main(test_cpp_framework_lane_getters)
  target_link_libraries(test_cpp_framework_lane_getters PRIVATE zlink::framework)
  target_include_directories(test_cpp_framework_lane_getters PRIVATE
    ${ZLINK_FRAMEWORK_CPP_DIR}/framework/src
    ${ZLINK_FRAMEWORK_CPP_WIRE_DIR}/generated/cpp)
  zlink_framework_cpp_add_test(
    NAME test_cpp_framework_lane_getters
    COMMAND test_cpp_framework_lane_getters
    LABELS "framework-unit;framework-contract;framework-regression;execution"
    TIER unit
    TIMEOUT 30)
  zlink_framework_cpp_add_test_program(test_cpp_framework_shared_infrastructure
    tests/Zlink.Framework.UnitTests/test_cpp_framework_shared_infrastructure.cpp)
  zlink_framework_cpp_add_test_program(test_cpp_framework_suspended_handler_worker
    tests/Zlink.Framework.UnitTests/test_cpp_framework_suspended_handler_worker.cpp)
  target_use_zlink_gtest_main(test_cpp_framework_suspended_handler_worker)
  target_link_libraries(test_cpp_framework_suspended_handler_worker PRIVATE zlink::framework)
  target_include_directories(test_cpp_framework_suspended_handler_worker PRIVATE
    ${ZLINK_FRAMEWORK_CPP_DIR}/framework/src)
  zlink_framework_cpp_add_test(
    NAME test_cpp_framework_suspended_handler_worker
    COMMAND test_cpp_framework_suspended_handler_worker
    LABELS "framework-unit;framework-contract;execution"
    TIER unit
    TIMEOUT 30)
  target_use_zlink_gtest_main(test_cpp_framework_shared_infrastructure)
  target_compile_features(test_cpp_framework_shared_infrastructure PRIVATE cxx_std_20)
  target_link_libraries(test_cpp_framework_shared_infrastructure PRIVATE zlink::framework)
  target_include_directories(test_cpp_framework_shared_infrastructure PRIVATE
    ${ZLINK_FRAMEWORK_CPP_DIR}/framework/src
    ${ZLINK_FRAMEWORK_CPP_WIRE_DIR}/generated/cpp)
  zlink_framework_cpp_add_test(
    NAME test_cpp_framework_shared_infrastructure
    COMMAND test_cpp_framework_shared_infrastructure
    LABELS "framework-unit;framework-regression;execution"
    TIER unit
    TIMEOUT 30)
  zlink_framework_cpp_add_test_program(test_cpp_framework_state_lane COUNT_ALLOCATIONS
    tests/Zlink.Framework.UnitTests/test_cpp_framework_state_lane.cpp)
  target_use_zlink_gtest_main(test_cpp_framework_state_lane)
  target_link_libraries(test_cpp_framework_state_lane PRIVATE
    zlink::framework)
  target_include_directories(test_cpp_framework_state_lane PRIVATE
    ${ZLINK_FRAMEWORK_CPP_DIR}/framework/src
    ${ZLINK_FRAMEWORK_CPP_WIRE_DIR}/generated/cpp)
  zlink_enable_coverage(test_cpp_framework_state_lane)
  zlink_framework_cpp_add_test(
    NAME test_cpp_framework_state_lane
    COMMAND test_cpp_framework_state_lane
    LABELS "framework-unit;framework-regression;execution"
    TIMEOUT 30)
  zlink_framework_cpp_add_test_program(test_cpp_framework_lane_roundtrip
    tests/Zlink.Framework.UnitTests/test_cpp_framework_lane_roundtrip.cpp)
  target_use_zlink_gtest_main(test_cpp_framework_lane_roundtrip)
  target_link_libraries(test_cpp_framework_lane_roundtrip PRIVATE
    zlink::framework)
  target_include_directories(test_cpp_framework_lane_roundtrip PRIVATE
    ${ZLINK_FRAMEWORK_CPP_DIR}/framework/src)
  zlink_enable_coverage(test_cpp_framework_lane_roundtrip)
  zlink_framework_cpp_add_test(
    NAME test_cpp_framework_lane_roundtrip
    COMMAND test_cpp_framework_lane_roundtrip
    LABELS "framework-unit;framework-regression;execution"
    TIMEOUT 30)
  add_zlink_framework_test(
    test_cpp_framework_sync_submit
    tests/Zlink.Framework.UnitTests/test_cpp_framework_sync_submit.cpp
    "framework-unit;framework-regression;execution;messaging" STANDALONE)
  target_use_zlink_gtest_main(test_cpp_framework_sync_submit)
  add_zlink_framework_test(
    test_cpp_framework_host_context_hooks
    tests/Zlink.Framework.UnitTests/test_cpp_framework_host_context_hooks.cpp
    "framework-unit;framework-regression;execution")
  target_use_zlink_gtest_main(test_cpp_framework_host_context_hooks)
  add_zlink_framework_test(
    test_cpp_framework_startup_lease
    tests/Zlink.Framework.UnitTests/test_cpp_framework_startup_lease.cpp
    "framework-unit;framework-regression;framework-location;maintenance")
  target_use_zlink_gtest_main(test_cpp_framework_startup_lease)
  target_include_directories(test_cpp_framework_startup_lease PRIVATE
    ${ZLINK_FRAMEWORK_CPP_WIRE_DIR}/generated/cpp)
  target_include_directories(test_cpp_framework_sync_submit PRIVATE
    ${ZLINK_FRAMEWORK_CPP_WIRE_DIR}/generated/cpp)
  add_zlink_framework_test(
    test_cpp_framework_shared_serial_turn
    tests/Zlink.Framework.UnitTests/test_cpp_framework_shared_serial_turn.cpp
    "framework-unit;framework-contract;framework-regression;execution;actor-join" contract
    STANDALONE)
  target_use_zlink_gtest_main(test_cpp_framework_shared_serial_turn)
  target_include_directories(test_cpp_framework_shared_serial_turn PRIVATE
    ${ZLINK_FRAMEWORK_CPP_WIRE_DIR}/generated/cpp)
  add_zlink_framework_test(
    test_cpp_framework_serial_executor_layers
    tests/Zlink.Framework.UnitTests/test_cpp_framework_serial_executor_layers.cpp
    "framework-unit;framework-contract;framework-regression;execution" contract)
  target_use_zlink_gtest_main(test_cpp_framework_serial_executor_layers)
  target_include_directories(test_cpp_framework_serial_executor_layers PRIVATE
    ${ZLINK_FRAMEWORK_CPP_WIRE_DIR}/generated/cpp)
  add_zlink_framework_test(
    test_cpp_framework_preparation_terminal_order
    tests/Zlink.Framework.UnitTests/test_cpp_framework_preparation_terminal_order.cpp
    "framework-unit;framework-contract;framework-regression;execution" contract)
  target_use_zlink_gtest_main(test_cpp_framework_preparation_terminal_order)
  target_include_directories(test_cpp_framework_preparation_terminal_order PRIVATE
    ${ZLINK_FRAMEWORK_CPP_WIRE_DIR}/generated/cpp)
  add_zlink_framework_test(
    test_cpp_framework_yield_terminal
    tests/Zlink.Framework.UnitTests/test_cpp_framework_yield_terminal.cpp
    "framework-unit;framework-contract;framework-regression;execution" contract)
  target_use_zlink_gtest_main(test_cpp_framework_yield_terminal)
  add_zlink_framework_test(
    test_cpp_framework_yield_resume_admission
    tests/Zlink.Framework.UnitTests/test_cpp_framework_yield_resume_admission.cpp
    "framework-unit;framework-contract;framework-regression;execution" contract)
  target_use_zlink_gtest_main(test_cpp_framework_yield_resume_admission)
  target_include_directories(test_cpp_framework_yield_resume_admission PRIVATE
    ${ZLINK_FRAMEWORK_CPP_WIRE_DIR}/generated/cpp)
  add_zlink_framework_test(
    test_cpp_framework_serializer_registry
    tests/Zlink.Framework.UnitTests/test_cpp_framework_serializer_registry.cpp
    "framework-unit;serializer")
  zlink_framework_cpp_add_test_program(test_cpp_framework_location_key_codec
    tests/Zlink.Framework.UnitTests/test_cpp_framework_location_key_codec.cpp)
  target_compile_features(test_cpp_framework_location_key_codec PRIVATE cxx_std_20)
  target_link_zlink_test_harness(test_cpp_framework_location_key_codec)
  target_use_zlink_gtest_main(test_cpp_framework_location_key_codec)
  target_link_libraries(test_cpp_framework_location_key_codec PRIVATE
    zlink::framework)
  target_include_directories(test_cpp_framework_location_key_codec PRIVATE
    ${ZLINK_FRAMEWORK_CPP_DIR}/framework/include
    ${ZLINK_FRAMEWORK_CPP_DIR}/framework/src)
  zlink_framework_cpp_add_test(
    NAME test_cpp_framework_location_key_codec
    COMMAND test_cpp_framework_location_key_codec
    LABELS "framework-unit;framework-regression;framework-location"
    TIMEOUT 30)
  zlink_framework_cpp_add_test_program(test_cpp_framework_in_memory_location_store
    tests/Zlink.Framework.UnitTests/test_cpp_framework_in_memory_location_store.cpp
    tests/Zlink.Framework.UnitTests/test_cpp_framework_standalone_actor_inventory.cpp
    tests/Zlink.Framework.UnitTests/test_cpp_framework_singleton_spot_inventory.cpp)
  target_compile_features(test_cpp_framework_in_memory_location_store PRIVATE cxx_std_20)
  target_link_zlink_test_harness(test_cpp_framework_in_memory_location_store)
  target_use_zlink_gtest_main(test_cpp_framework_in_memory_location_store)
  target_link_libraries(test_cpp_framework_in_memory_location_store PRIVATE
    zlink::framework)
  target_include_directories(test_cpp_framework_in_memory_location_store PRIVATE
    ${ZLINK_FRAMEWORK_CPP_DIR}/framework/include
    ${ZLINK_FRAMEWORK_CPP_DIR}/framework/src
    ${ZLINK_FRAMEWORK_CPP_WIRE_DIR}/generated/cpp)
  zlink_framework_cpp_add_test(
    NAME test_cpp_framework_in_memory_location_store
    COMMAND test_cpp_framework_in_memory_location_store
    LABELS "framework-unit;framework-regression;framework-location"
    TIMEOUT 30)

  zlink_framework_cpp_add_test_program(test_cpp_framework_mesh_node_renew
    tests/Zlink.Framework.UnitTests/test_cpp_framework_mesh_node_renew.cpp)
  target_compile_features(test_cpp_framework_mesh_node_renew PRIVATE cxx_std_20)
  target_link_zlink_test_harness(test_cpp_framework_mesh_node_renew)
  target_use_zlink_gtest_main(test_cpp_framework_mesh_node_renew)
  target_link_libraries(test_cpp_framework_mesh_node_renew PRIVATE zlink::framework)
  target_include_directories(test_cpp_framework_mesh_node_renew PRIVATE
    ${ZLINK_FRAMEWORK_CPP_DIR}/framework/src)
  zlink_framework_cpp_add_test(
    NAME test_cpp_framework_mesh_node_renew
    COMMAND test_cpp_framework_mesh_node_renew
    LABELS "framework-unit;framework-contract;framework-location"
    TIER unit
    TIMEOUT 30)

  zlink_framework_cpp_add_test_program(test_cpp_framework_authority_aggregate_relocation
    tests/Zlink.Framework.UnitTests/test_cpp_framework_authority_aggregate_relocation.cpp)
  target_use_zlink_gtest_main(test_cpp_framework_authority_aggregate_relocation)
  target_link_libraries(test_cpp_framework_authority_aggregate_relocation PRIVATE zlink::framework)
  target_include_directories(test_cpp_framework_authority_aggregate_relocation PRIVATE
    ${ZLINK_FRAMEWORK_CPP_WIRE_DIR}/generated/cpp
    ${ZLINK_FRAMEWORK_CPP_DIR}/framework/src)
  zlink_framework_cpp_add_test(
    NAME test_cpp_framework_authority_aggregate_relocation
    COMMAND test_cpp_framework_authority_aggregate_relocation
    LABELS "framework-unit;framework-contract;framework-location"
    TIER unit
    TIMEOUT 30)

  zlink_framework_cpp_add_test_program(test_cpp_framework_relocation_completion
    tests/Zlink.Framework.UnitTests/test_cpp_framework_relocation_completion.cpp)
  target_use_zlink_gtest_main(test_cpp_framework_relocation_completion)
  target_link_libraries(test_cpp_framework_relocation_completion PRIVATE zlink::framework)
  target_include_directories(test_cpp_framework_relocation_completion PRIVATE
    ${ZLINK_FRAMEWORK_CPP_WIRE_DIR}/generated/cpp
    ${ZLINK_FRAMEWORK_CPP_DIR}/framework/src)
  zlink_framework_cpp_add_test(
    NAME test_cpp_framework_relocation_completion
    COMMAND test_cpp_framework_relocation_completion
    LABELS "framework-unit;framework-contract;framework-location"
    TIER unit
    TIMEOUT 30)

  zlink_framework_cpp_add_test_program(test_cpp_framework_opaque_store_providers
    tests/Zlink.Framework.UnitTests/test_cpp_framework_opaque_store_location_records.cpp
    tests/Zlink.Framework.UnitTests/test_cpp_framework_opaque_store_relocation_blobs.cpp
    tests/Zlink.Framework.UnitTests/test_cpp_framework_opaque_store_owner_lease_fences.cpp
    tests/Zlink.Framework.UnitTests/test_cpp_framework_opaque_store_ended_authority_reclaim.cpp
    tests/Zlink.Framework.UnitTests/test_cpp_framework_opaque_store_creation_terminal.cpp
    tests/Zlink.Framework.UnitTests/test_cpp_framework_opaque_store_authority_reservation.cpp
    tests/Zlink.Framework.UnitTests/test_cpp_framework_opaque_store_aggregate_relocation.cpp
    tests/Zlink.Framework.UnitTests/test_cpp_framework_opaque_store_join_membership.cpp
    tests/Zlink.Framework.UnitTests/test_cpp_framework_opaque_store_descriptor_publication.cpp
    tests/Zlink.Framework.UnitTests/test_cpp_framework_opaque_store_cleanup.cpp
    tests/Zlink.Framework.UnitTests/test_cpp_framework_opaque_store_descriptor_observation.cpp
    tests/Zlink.Framework.UnitTests/test_cpp_framework_opaque_store_startup_claim.cpp
    tests/Zlink.Framework.UnitTests/test_cpp_framework_opaque_store_host_readiness.cpp)
  target_compile_features(test_cpp_framework_opaque_store_providers PRIVATE cxx_std_20)
  target_link_zlink_test_harness(test_cpp_framework_opaque_store_providers)
  target_use_zlink_gtest_main(test_cpp_framework_opaque_store_providers)
  target_link_libraries(test_cpp_framework_opaque_store_providers PRIVATE
    zlink::framework)
  target_include_directories(test_cpp_framework_opaque_store_providers PRIVATE
    ${ZLINK_FRAMEWORK_CPP_WIRE_DIR}/generated/cpp
    ${ZLINK_FRAMEWORK_CPP_DIR}/framework/include
    ${ZLINK_FRAMEWORK_CPP_DIR}/framework/src)
  # The bounded-batch aggregate stress case commits 2050 participants through
  # the in-memory fixture store and legitimately runs for tens of seconds.
  zlink_framework_cpp_add_test(
    NAME test_cpp_framework_opaque_store_providers
    COMMAND test_cpp_framework_opaque_store_providers
    LABELS "framework-unit;framework-location;framework-regression"
    TIMEOUT 120)

  zlink_framework_cpp_add_test_program(test_cpp_framework_location_store_format
    tests/Zlink.Framework.UnitTests/test_cpp_framework_location_store_format.cpp
    tests/Zlink.Framework.UnitTests/test_cpp_framework_location_store_legacy_aggregate.cpp)
  target_compile_features(test_cpp_framework_location_store_format PRIVATE cxx_std_20)
  target_link_zlink_test_harness(test_cpp_framework_location_store_format)
  target_use_zlink_gtest_main(test_cpp_framework_location_store_format)
  target_link_libraries(test_cpp_framework_location_store_format PRIVATE zlink::framework)
  target_include_directories(test_cpp_framework_location_store_format PRIVATE
    ${ZLINK_FRAMEWORK_CPP_WIRE_DIR}/generated/cpp
    ${ZLINK_FRAMEWORK_CPP_DIR}/framework/src)
  zlink_framework_cpp_add_test(
    NAME test_cpp_framework_location_store_format
    COMMAND test_cpp_framework_location_store_format
    LABELS "framework-unit;framework-location"
    TIMEOUT 60)

  zlink_framework_cpp_add_test_program(test_cpp_framework_location_aggregate_inventory
    tests/Zlink.Framework.UnitTests/test_cpp_framework_location_aggregate_inventory.cpp)
  target_compile_features(test_cpp_framework_location_aggregate_inventory PRIVATE cxx_std_20)
  target_link_zlink_test_harness(test_cpp_framework_location_aggregate_inventory)
  target_use_zlink_gtest_main(test_cpp_framework_location_aggregate_inventory)
  target_link_libraries(test_cpp_framework_location_aggregate_inventory PRIVATE zlink::framework)
  target_include_directories(test_cpp_framework_location_aggregate_inventory PRIVATE
    ${ZLINK_FRAMEWORK_CPP_DIR}/framework/src)
  zlink_framework_cpp_add_test(
    NAME test_cpp_framework_location_aggregate_inventory
    COMMAND test_cpp_framework_location_aggregate_inventory
    LABELS "framework-unit;framework-contract;framework-location"
    TIER unit
    TIMEOUT 60)

  add_zlink_framework_test(test_cpp_framework_location_aggregate_preserved_owner
    tests/Zlink.Framework.UnitTests/test_cpp_framework_location_aggregate_preserved_owner.cpp
    "framework-unit;framework-contract;framework-location" unit)
  target_use_zlink_gtest_main(test_cpp_framework_location_aggregate_preserved_owner)

  zlink_framework_cpp_add_test_program(test_cpp_framework_location_aggregate_abort
    tests/Zlink.Framework.UnitTests/test_cpp_framework_location_aggregate_abort.cpp)
  target_compile_features(test_cpp_framework_location_aggregate_abort PRIVATE cxx_std_20)
  target_link_zlink_test_harness(test_cpp_framework_location_aggregate_abort)
  target_use_zlink_gtest_main(test_cpp_framework_location_aggregate_abort)
  target_link_libraries(test_cpp_framework_location_aggregate_abort PRIVATE zlink::framework)
  target_include_directories(test_cpp_framework_location_aggregate_abort PRIVATE
    ${ZLINK_FRAMEWORK_CPP_WIRE_DIR}/generated/cpp
    ${ZLINK_FRAMEWORK_CPP_DIR}/framework/src)
  zlink_framework_cpp_add_test(
    NAME test_cpp_framework_location_aggregate_abort
    COMMAND test_cpp_framework_location_aggregate_abort
    LABELS "framework-unit;framework-location"
    TIMEOUT 60)

  add_executable(test_cpp_framework_location_contention
    tests/Zlink.Framework.UnitTests/test_cpp_framework_location_contention.cpp)
  target_compile_features(test_cpp_framework_location_contention PRIVATE cxx_std_20)
  target_link_zlink_test_harness(test_cpp_framework_location_contention)
  target_use_zlink_gtest_main(test_cpp_framework_location_contention)
  target_link_libraries(test_cpp_framework_location_contention PRIVATE zlink::framework)
  target_include_directories(test_cpp_framework_location_contention PRIVATE
    ${ZLINK_FRAMEWORK_CPP_WIRE_DIR}/generated/cpp
    ${ZLINK_FRAMEWORK_CPP_DIR}/framework/src)
  zlink_framework_cpp_add_test(
    NAME test_cpp_framework_location_contention
    COMMAND test_cpp_framework_location_contention --gtest_filter=InMemory/*
    LABELS "framework-unit;framework-location"
    TIMEOUT 180)
  if(_zlink_framework_redis_target)
    target_link_libraries(test_cpp_framework_location_contention PRIVATE zlink::framework_locations_redis)
    target_compile_definitions(test_cpp_framework_location_contention PRIVATE
      ZLINK_FRAMEWORK_LOCATIONS_REDIS_HAS_ASYNC_CLIENT=1)
    zlink_framework_cpp_add_test(
      NAME test_cpp_framework_location_contention_redis
      COMMAND test_cpp_framework_location_contention --gtest_filter=Redis/*
      LABELS "framework-extension;framework-location;redis"
      TIER integration
      TIMEOUT 180)
  endif()

  zlink_framework_cpp_add_test_program(test_cpp_framework_discarded_authority
    tests/Zlink.Framework.UnitTests/test_cpp_framework_discarded_authority.cpp
    tests/Zlink.Framework.UnitTests/test_cpp_framework_isolated_handler.cpp
    tests/Zlink.Framework.UnitTests/test_cpp_framework_owner_token_release_wait.cpp)
  target_compile_features(test_cpp_framework_discarded_authority PRIVATE cxx_std_20)
  target_link_zlink_test_harness(test_cpp_framework_discarded_authority)
  target_use_zlink_gtest_main(test_cpp_framework_discarded_authority)
  target_link_libraries(test_cpp_framework_discarded_authority PRIVATE zlink::framework)
  target_include_directories(test_cpp_framework_discarded_authority PRIVATE
    ${ZLINK_FRAMEWORK_CPP_DIR}/framework/src
    ${ZLINK_FRAMEWORK_CPP_WIRE_DIR}/generated/cpp)
  zlink_framework_cpp_add_boost_headers(test_cpp_framework_discarded_authority)
  zlink_framework_cpp_add_test(
    NAME test_cpp_framework_discarded_authority
    COMMAND test_cpp_framework_discarded_authority
    LABELS "framework-unit;framework-contract;framework-location"
    TIER unit
    TIMEOUT 30)

  zlink_framework_cpp_add_test_program(test_cpp_framework_location_runtime COUNT_ALLOCATIONS
    tests/Zlink.Framework.UnitTests/test_cpp_framework_location_runtime_destruction.cpp
    tests/Zlink.Framework.UnitTests/test_cpp_framework_location_runtime_auto_connect_publication.cpp
    tests/Zlink.Framework.UnitTests/test_cpp_framework_location_runtime_execution_right.cpp
    tests/Zlink.Framework.UnitTests/test_cpp_framework_location_runtime_lease_heartbeat.cpp
    tests/Zlink.Framework.UnitTests/test_cpp_framework_location_runtime_lease_startup.cpp
    tests/Zlink.Framework.UnitTests/test_cpp_framework_location_runtime_auto_connect_worker.cpp
    tests/Zlink.Framework.UnitTests/test_cpp_framework_location_runtime_auto_connect_shutdown.cpp
    tests/Zlink.Framework.UnitTests/test_cpp_framework_location_runtime_outage_retention.cpp
    tests/Zlink.Framework.UnitTests/test_cpp_framework_location_runtime_outage_admission.cpp
    tests/support/outage_recovery_fixture.cpp
    tests/Zlink.Framework.UnitTests/test_cpp_framework_location_runtime_outage_recovery.cpp
    tests/Zlink.Framework.UnitTests/test_cpp_framework_location_runtime_outage_owner_loss.cpp
    tests/Zlink.Framework.UnitTests/test_cpp_framework_location_runtime_outage_publication.cpp
    tests/Zlink.Framework.UnitTests/test_cpp_framework_peer_owner_tracker.cpp
    tests/Zlink.Framework.UnitTests/test_cpp_framework_remembered_peer_owner.cpp
    tests/Zlink.Framework.UnitTests/test_cpp_framework_store_observation.cpp
    tests/Zlink.Framework.UnitTests/test_cpp_framework_location_runtime_entry_spot_selection.cpp)
  target_compile_features(test_cpp_framework_location_runtime PRIVATE cxx_std_20)
  target_link_zlink_test_harness(test_cpp_framework_location_runtime)
  target_use_zlink_gtest_main(test_cpp_framework_location_runtime)
  target_link_libraries(test_cpp_framework_location_runtime PRIVATE
    zlink::framework
    opentelemetry-cpp::metrics)
  target_include_directories(test_cpp_framework_location_runtime PRIVATE
    ${ZLINK_FRAMEWORK_CPP_DIR}/framework/include
    ${ZLINK_FRAMEWORK_CPP_DIR}/framework/src
    ${ZLINK_FRAMEWORK_CPP_WIRE_DIR}/generated/cpp)
  zlink_framework_cpp_add_test(
    NAME test_cpp_framework_location_runtime
    COMMAND test_cpp_framework_location_runtime
    LABELS "framework-unit;framework-regression;framework-location"
    TIMEOUT 30)
  zlink_framework_cpp_add_test_program(test_cpp_framework_location_lifecycle
    tests/Zlink.Framework.UnitTests/test_cpp_framework_location_lifecycle.cpp)
  target_compile_features(test_cpp_framework_location_lifecycle PRIVATE cxx_std_20)
  target_link_zlink_test_harness(test_cpp_framework_location_lifecycle)
  target_use_zlink_gtest_main(test_cpp_framework_location_lifecycle)
  target_link_libraries(test_cpp_framework_location_lifecycle PRIVATE
    zlink::framework)
  target_include_directories(test_cpp_framework_location_lifecycle PRIVATE
    ${ZLINK_FRAMEWORK_CPP_DIR}/framework/include
    ${ZLINK_FRAMEWORK_CPP_DIR}/framework/src)
  zlink_framework_cpp_add_test(
    NAME test_cpp_framework_location_lifecycle
    COMMAND test_cpp_framework_location_lifecycle
    LABELS "framework-unit;framework-regression;framework-location"
    TIMEOUT 30)
  zlink_framework_cpp_add_test_program(test_cpp_framework_store_location_resolvers
    tests/Zlink.Framework.UnitTests/test_cpp_framework_store_location_resolvers_ready_routes.cpp
    tests/Zlink.Framework.UnitTests/test_cpp_framework_store_location_resolvers_actor_routing.cpp
    tests/Zlink.Framework.UnitTests/test_cpp_framework_store_location_resolvers_runtime_queries.cpp
    tests/Zlink.Framework.UnitTests/test_cpp_framework_store_location_resolvers_peer_publication.cpp
    tests/Zlink.Framework.UnitTests/test_cpp_framework_store_location_resolvers_user_spot_lifecycle.cpp
    tests/Zlink.Framework.UnitTests/test_cpp_framework_store_location_resolvers_user_spot_reclaim.cpp
    tests/Zlink.Framework.UnitTests/test_cpp_framework_store_location_resolvers_channel_discovery.cpp
    tests/Zlink.Framework.UnitTests/test_cpp_framework_store_location_resolvers_peer_reconciliation.cpp
    tests/Zlink.Framework.UnitTests/test_cpp_framework_store_location_resolvers_stream_lifecycle.cpp
    tests/Zlink.Framework.UnitTests/test_cpp_framework_store_location_resolvers_resolver_execution.cpp
    tests/support/store_location_resolver_repository_fixture.cpp)
  target_compile_features(test_cpp_framework_store_location_resolvers PRIVATE cxx_std_20)
  target_link_zlink_test_harness(test_cpp_framework_store_location_resolvers)
  target_use_zlink_gtest_main(test_cpp_framework_store_location_resolvers)
  target_link_libraries(test_cpp_framework_store_location_resolvers PRIVATE
    zlink::framework)
  target_include_directories(test_cpp_framework_store_location_resolvers PRIVATE
    ${ZLINK_FRAMEWORK_CPP_DIR}/framework/include
    ${ZLINK_FRAMEWORK_CPP_DIR}/framework/src
    ${ZLINK_FRAMEWORK_CPP_WIRE_DIR}/generated/cpp)
  zlink_framework_cpp_add_boost_headers(test_cpp_framework_store_location_resolvers)
  zlink_framework_cpp_add_test(
    NAME test_cpp_framework_store_location_resolvers
    COMMAND test_cpp_framework_store_location_resolvers
    LABELS "framework-unit;framework-regression;framework-location"
    TIMEOUT 30
    PROPERTIES
      RESOURCE_LOCK zlink_cpp_heavy_runtime)
  if(ZLINK_FRAMEWORK_CPP_TEST_PROBES)
    zlink_framework_cpp_add_test_program(test_cpp_framework_spot_close_conformance
      tests/Zlink.Framework.UnitTests/test_cpp_framework_spot_close_conformance_preparation.cpp
      tests/Zlink.Framework.UnitTests/test_cpp_framework_spot_close_conformance.cpp
      tests/Zlink.Framework.UnitTests/test_cpp_framework_spot_close_conformance_callback_cause.cpp
      tests/Zlink.Framework.UnitTests/test_cpp_framework_spot_close_conformance_join_route.cpp
      tests/support/spot_close_scenario_fixture.cpp
      tests/Zlink.Framework.UnitTests/test_cpp_framework_actor_destroy_contract.cpp
      tests/Zlink.Framework.UnitTests/test_cpp_framework_actor_destroy_acceptance.cpp
      tests/Zlink.Framework.UnitTests/test_cpp_framework_actor_leave_membership.cpp
      # Keep the original GoogleTest registration order across translation units.
      tests/Zlink.Framework.UnitTests/test_cpp_framework_actor_maintenance_join_user_spot_creation.cpp
      tests/Zlink.Framework.UnitTests/test_cpp_framework_actor_maintenance_join_relay_admission.cpp
      tests/Zlink.Framework.UnitTests/test_cpp_framework_actor_maintenance_join_consecutive_joins.cpp
      tests/Zlink.Framework.UnitTests/test_cpp_framework_actor_maintenance_join_bound_session_sequence.cpp
      tests/Zlink.Framework.UnitTests/test_cpp_framework_actor_maintenance_join_bound_session_close.cpp
      tests/Zlink.Framework.UnitTests/test_cpp_framework_actor_maintenance_join_joined_view.cpp
      tests/Zlink.Framework.UnitTests/test_cpp_framework_actor_maintenance_join_backlog_replay.cpp
      tests/Zlink.Framework.UnitTests/test_cpp_framework_actor_maintenance_join_successor_join.cpp
      tests/Zlink.Framework.UnitTests/test_cpp_framework_actor_maintenance_join_maintenance_seal.cpp
      tests/Zlink.Framework.UnitTests/test_cpp_framework_actor_maintenance_join_accepted_records.cpp
      tests/Zlink.Framework.UnitTests/test_cpp_framework_actor_maintenance_join_authority_failure.cpp
      tests/Zlink.Framework.UnitTests/test_cpp_framework_actor_maintenance_join_native_claim.cpp
      tests/Zlink.Framework.UnitTests/test_cpp_framework_actor_maintenance_join_acceptance_store.cpp
      tests/Zlink.Framework.UnitTests/test_cpp_framework_actor_maintenance_join_entry_join.cpp
      tests/Zlink.Framework.UnitTests/test_cpp_framework_actor_maintenance_join_accepted_source_restore.cpp
      tests/Zlink.Framework.UnitTests/test_cpp_framework_actor_maintenance_join_join_settlement.cpp
      tests/Zlink.Framework.UnitTests/test_cpp_framework_actor_maintenance_join_authority_publication.cpp
      tests/Zlink.Framework.UnitTests/test_cpp_framework_actor_maintenance_join_previous_publication.cpp
      tests/Zlink.Framework.UnitTests/test_cpp_framework_actor_maintenance_join_host_relocation.cpp
      tests/Zlink.Framework.UnitTests/test_cpp_framework_location_runtime_outage_relocation.cpp
      tests/Zlink.Framework.UnitTests/test_cpp_framework_location_runtime_outage_creation.cpp
      tests/Zlink.Framework.UnitTests/test_cpp_framework_actor_maintenance_join_lifecycle_turns.cpp
      tests/Zlink.Framework.UnitTests/test_cpp_framework_actor_maintenance_join_authority_turns.cpp
      tests/Zlink.Framework.UnitTests/test_cpp_framework_actor_maintenance_join_return_join.cpp
      tests/Zlink.Framework.UnitTests/test_cpp_framework_actor_maintenance_join_join_failure.cpp
      tests/Zlink.Framework.UnitTests/test_cpp_framework_actor_maintenance_join_late_ingress.cpp
      tests/Zlink.Framework.UnitTests/test_cpp_framework_actor_maintenance_join_entry_placement.cpp
      tests/Zlink.Framework.UnitTests/test_cpp_framework_actor_maintenance_join_relocation_settlement.cpp
      tests/Zlink.Framework.UnitTests/test_cpp_framework_actor_maintenance_join_settlement_contracts.cpp
      tests/Zlink.Framework.UnitTests/test_cpp_framework_actor_maintenance_join_handler_admission.cpp
      tests/Zlink.Framework.UnitTests/test_cpp_framework_actor_maintenance_join_deferred_join_reservation.cpp
      tests/Zlink.Framework.UnitTests/test_cpp_framework_actor_maintenance_join_canonical_replay.cpp
      tests/Zlink.Framework.UnitTests/test_cpp_framework_remote_entry_join_return.cpp
      tests/Zlink.Framework.UnitTests/test_cpp_framework_actor_join_prepare_expiry.cpp
      tests/support/actor_maintenance_join_host_access.cpp
      tests/support/actor_maintenance_join_location_store_fixtures.cpp
      tests/support/actor_maintenance_join_native_fixture.cpp
      tests/support/actor_maintenance_join_suffix_fixture.cpp
      tests/Zlink.Framework.UnitTests/test_cpp_framework_spot_reincarnate_conformance.cpp
      tests/Zlink.Framework.UnitTests/test_cpp_framework_actor_maintenance_join_callback_publication.cpp
      tests/Zlink.Framework.UnitTests/test_cpp_framework_actor_maintenance_join_operation_id.cpp
      tests/Zlink.Framework.UnitTests/test_cpp_framework_spot_context_close_join.cpp)
    target_compile_features(test_cpp_framework_spot_close_conformance PRIVATE cxx_std_20)
    target_link_zlink_test_harness(test_cpp_framework_spot_close_conformance)
    target_use_zlink_gtest_main(test_cpp_framework_spot_close_conformance)
    target_link_libraries(test_cpp_framework_spot_close_conformance PRIVATE
      opentelemetry-cpp::metrics
      zlink::framework
      zlink::stream_connector
      nlohmann_json::nlohmann_json)
    target_include_directories(test_cpp_framework_spot_close_conformance PRIVATE
      ${ZLINK_FRAMEWORK_CPP_DIR}/framework/include
      ${ZLINK_FRAMEWORK_CPP_DIR}/framework/src
      ${ZLINK_FRAMEWORK_CPP_WIRE_DIR}/generated/cpp)
    # Split the cases into GoogleTest shards, so unrelated cases cannot consume
    # the next case's execution budget under CPU load.
    set(spot_close_shards 8)
    math(EXPR spot_close_last_shard "${spot_close_shards} - 1")
    foreach(shard RANGE ${spot_close_last_shard})
      zlink_framework_cpp_add_test(
        NAME test_cpp_framework_spot_close_conformance_shard_${shard}
        COMMAND test_cpp_framework_spot_close_conformance
        ENVIRONMENT
          GTEST_TOTAL_SHARDS=${spot_close_shards}
          GTEST_SHARD_INDEX=${shard}
          ZLINK_TEST_CHECK_CORE_CONTEXTS=1
        LABELS "framework-unit;framework-regression;spot"
        TIMEOUT 120
        PROPERTIES
          RESOURCE_LOCK zlink_cpp_heavy_runtime)
    endforeach()
    find_program(ZLINK_FRAMEWORK_CPP_VALGRIND_EXECUTABLE NAMES valgrind)
    string(FIND "${CMAKE_CXX_FLAGS}" "-fsanitize=" zlink_framework_cpp_sanitizer_flag)
    if(ZLINK_FRAMEWORK_CPP_VALGRIND_EXECUTABLE
        AND zlink_framework_cpp_sanitizer_flag EQUAL -1)
      zlink_framework_cpp_add_test(
        NAME test_cpp_framework_local_handoff_lifetime_memcheck
        COMMAND "${ZLINK_FRAMEWORK_CPP_VALGRIND_EXECUTABLE}"
          --tool=memcheck --leak-check=no --error-exitcode=99
          $<TARGET_FILE:zlink_cpp_framework_tests>
          test_cpp_framework_spot_close_conformance
          --gtest_filter=ActorMaintenanceJoin.LocalHandoffCancellationRetainsQueuedLaneInputs
        ENVIRONMENT ZLINK_TEST_CHECK_CORE_CONTEXTS=1
        LABELS "framework-regression;spot"
        TIER unit
        # A measured Valgrind run reached 29.7s, leaving no margin at 30s.
        TIMEOUT 60
        PROPERTIES
          RESOURCE_LOCK zlink_cpp_heavy_runtime)
    endif()
  endif()
  add_zlink_framework_test(
    test_cpp_framework_handler_registry
    tests/Zlink.Framework.UnitTests/test_cpp_framework_handler_registry.cpp
    "framework-unit;handler")
  add_zlink_framework_test(
    test_cpp_framework_channel_messaging
    tests/Zlink.Framework.UnitTests/test_cpp_framework_channel_messaging_main.cpp
    "framework-unit;framework-regression;channel")
  target_sources(test_cpp_framework_channel_messaging PRIVATE
    tests/Zlink.Framework.UnitTests/test_cpp_framework_channel_messaging_actor_dispatch.cpp
    tests/Zlink.Framework.UnitTests/test_cpp_framework_channel_messaging_channel_dispatch.cpp
    tests/Zlink.Framework.UnitTests/test_cpp_framework_channel_messaging_configuration.cpp
    tests/Zlink.Framework.UnitTests/test_cpp_framework_channel_messaging_flow_capture.cpp
    tests/Zlink.Framework.UnitTests/test_cpp_framework_channel_messaging_hosted_dispatch.cpp
    tests/Zlink.Framework.UnitTests/test_cpp_framework_channel_messaging_outbound_submission.cpp
    tests/Zlink.Framework.UnitTests/test_cpp_framework_channel_messaging_route_dispatch.cpp
    tests/Zlink.Framework.UnitTests/test_cpp_framework_channel_messaging_route_submission.cpp
    tests/Zlink.Framework.UnitTests/test_cpp_framework_channel_messaging_spot_routing.cpp)
  if(CMAKE_SYSTEM_NAME STREQUAL "Linux")
    add_zlink_framework_test(
      test_cpp_framework_manual_ingress_wait
      tests/Zlink.Framework.UnitTests/test_cpp_framework_manual_ingress_wait.cpp
      "framework-unit;framework-regression;framework-client-server;liveness" STANDALONE)
    add_zlink_framework_test(
      test_cpp_framework_manual_source_threads
      tests/Zlink.Framework.UnitTests/test_cpp_framework_manual_source_threads.cpp
      "framework-unit;framework-regression;framework-client-server;liveness")
    target_include_directories(test_cpp_framework_manual_source_threads PRIVATE
      ${ZLINK_FRAMEWORK_CPP_WIRE_DIR}/generated/cpp)
    # test_cpp_framework_client_server_control_submit deleted per 03-client-server-channel.ko.md §3.2, §4.2
    # and 06-wire-protocol.ko.md ("ClientServer 방향"): ClientServer no longer exchanges Framework control frames.
    target_use_zlink_gtest_main(test_cpp_framework_manual_ingress_wait)
    target_include_directories(test_cpp_framework_manual_ingress_wait PRIVATE
      ${CMAKE_CURRENT_BINARY_DIR}
      ${ZLINK_FRAMEWORK_CPP_WIRE_DIR}/generated/cpp)
    target_link_libraries(test_cpp_framework_manual_ingress_wait PRIVATE protobuf::libprotobuf)
    target_link_options(test_cpp_framework_manual_ingress_wait PRIVATE
      "LINKER:--wrap=zlink_poller_add" "LINKER:--wrap=zlink_poller_modify"
      "LINKER:--wrap=zlink_poller_wait" "LINKER:--wrap=zlink_set_router_option"
      "LINKER:--wrap=zlink_socket_monitor_recv")
  endif()
  add_zlink_framework_test(
    test_cpp_framework_manual_dispatch_owner
    tests/Zlink.Framework.UnitTests/test_cpp_framework_manual_dispatch_owner.cpp
    "framework-unit;framework-regression;framework-client-server")
  target_use_zlink_gtest_main(test_cpp_framework_manual_dispatch_owner)
  target_include_directories(test_cpp_framework_manual_dispatch_owner PRIVATE
    ${CMAKE_CURRENT_BINARY_DIR}
    ${ZLINK_FRAMEWORK_CPP_WIRE_DIR}/generated/cpp)
  target_link_libraries(test_cpp_framework_manual_dispatch_owner PRIVATE protobuf::libprotobuf)
  add_zlink_framework_test(
    test_cpp_framework_manual_client_connections
    tests/Zlink.Framework.UnitTests/test_cpp_framework_manual_client_connections.cpp
    "framework-unit;framework-regression;framework-client-server")
  add_zlink_framework_test(
    test_cpp_framework_client_server_native_body
    tests/Zlink.Framework.UnitTests/test_cpp_framework_client_server_native_body.cpp
    "framework-unit;framework-regression;framework-client-server")
  target_include_directories(test_cpp_framework_client_server_native_body PRIVATE
    ${ZLINK_FRAMEWORK_CPP_WIRE_DIR}/generated/cpp)
  add_zlink_framework_test(
    test_cpp_framework_submission_failure_contract
    tests/Zlink.Framework.UnitTests/test_cpp_framework_submission_failure_contract.cpp
    "framework-contract;channel;messaging")
  target_use_zlink_gtest_main(test_cpp_framework_submission_failure_contract)
  add_zlink_framework_test(
    test_cpp_framework_route_client_channel_routing
    tests/Zlink.Framework.UnitTests/test_cpp_framework_route_client_channel_routing.cpp
    "framework-contract;framework-regression;channel;messaging")
  target_use_zlink_gtest_main(test_cpp_framework_route_client_channel_routing)
  add_zlink_framework_test(
    test_cpp_framework_channel_no_eligible_member
    tests/Zlink.Framework.UnitTests/test_cpp_framework_channel_no_eligible_member.cpp
    "framework-unit;framework-regression;channel;messaging")
  target_use_zlink_gtest_main(test_cpp_framework_channel_no_eligible_member)
  target_include_directories(test_cpp_framework_channel_no_eligible_member PRIVATE
    ${ZLINK_FRAMEWORK_CPP_WIRE_DIR}/generated/cpp)
  add_zlink_framework_test(
    test_cpp_framework_fanout_subscription
    tests/Zlink.Framework.UnitTests/test_cpp_framework_fanout_subscription.cpp
    "framework-unit;framework-regression;channel;messaging")
  target_use_zlink_gtest_main(test_cpp_framework_fanout_subscription)
  target_include_directories(test_cpp_framework_fanout_subscription PRIVATE
    ${ZLINK_FRAMEWORK_CPP_WIRE_DIR}/generated/cpp)
  set_tests_properties(test_cpp_framework_fanout_subscription PROPERTIES
    RESOURCE_LOCK zlink_cpp_heavy_runtime)
  zlink_framework_cpp_add_boost_headers(test_cpp_framework_channel_messaging)
  target_link_libraries(test_cpp_framework_channel_messaging PRIVATE
    zlink::framework)
  add_zlink_framework_test(
    test_cpp_framework_fanout_admission
    tests/Zlink.Framework.UnitTests/test_cpp_framework_fanout_admission.cpp
    "framework-unit;framework-regression;channel;admission")
  target_use_zlink_gtest_main(test_cpp_framework_fanout_admission)
  add_zlink_framework_test(
    test_cpp_framework_fanout_no_drop
    tests/Zlink.Framework.UnitTests/test_cpp_framework_fanout_no_drop.cpp
    "framework-unit;framework-regression;channel;backpressure")
  target_use_zlink_gtest_main(test_cpp_framework_fanout_no_drop)
  add_zlink_framework_test(
    test_cpp_framework_channel_reply_admission
    tests/Zlink.Framework.UnitTests/test_cpp_framework_channel_reply_admission.cpp
    "framework-unit;framework-regression;channel;reply;admission")
  target_include_directories(test_cpp_framework_channel_reply_admission PRIVATE
    ${ZLINK_FRAMEWORK_CPP_WIRE_DIR}/generated/cpp)
  target_use_zlink_gtest_main(test_cpp_framework_channel_reply_admission)
  add_zlink_framework_test(
    test_cpp_framework_channel_shutdown_reply_timeout
    tests/Zlink.Framework.UnitTests/test_cpp_framework_channel_shutdown_reply_timeout.cpp
    "framework-unit;framework-regression;channel;reply;termination")
  target_include_directories(test_cpp_framework_channel_shutdown_reply_timeout PRIVATE
    ${ZLINK_FRAMEWORK_CPP_WIRE_DIR}/generated/cpp)
  target_use_zlink_gtest_main(test_cpp_framework_channel_shutdown_reply_timeout)
  # tests/support/accepted_request_hook.cpp wraps zlink_request, so a test that uses it is a
  # program of its own. Elsewhere the cases that need the hook are left out.
  set(ZLINK_FRAMEWORK_CPP_REQUEST_HOOK_PROGRAM)
  if(CMAKE_SYSTEM_NAME STREQUAL "Linux" AND NOT ZLINK_FRAMEWORK_CPP_SHARED)
    set(ZLINK_FRAMEWORK_CPP_REQUEST_HOOK_PROGRAM STANDALONE)
  endif()
  function(target_use_accepted_request_hook target_name)
    if(ZLINK_FRAMEWORK_CPP_REQUEST_HOOK_PROGRAM)
      target_sources(${target_name} PRIVATE tests/support/accepted_request_hook.cpp)
      target_compile_definitions(${target_name} PRIVATE ZLINK_TEST_ACCEPTED_REQUEST_HOOK)
      target_link_options(${target_name} PRIVATE "LINKER:--wrap=zlink_request")
    endif()
  endfunction()
  add_zlink_framework_test(
    test_cpp_framework_channel_core_admission
    tests/Zlink.Framework.UnitTests/test_cpp_framework_channel_core_admission.cpp
    "framework-unit;framework-regression;channel;admission"
    ${ZLINK_FRAMEWORK_CPP_REQUEST_HOOK_PROGRAM})
  target_use_accepted_request_hook(test_cpp_framework_channel_core_admission)
  target_include_directories(test_cpp_framework_channel_core_admission PRIVATE
    ${ZLINK_FRAMEWORK_CPP_WIRE_DIR}/generated/cpp)
  target_use_zlink_gtest_main(test_cpp_framework_channel_core_admission)
  add_zlink_framework_test(
    test_cpp_framework_route_mesh_weight_update
    tests/Zlink.Framework.UnitTests/test_cpp_framework_route_mesh_weight_update.cpp
    "framework-unit;framework-regression;channel;messaging")
  target_use_zlink_gtest_main(test_cpp_framework_route_mesh_weight_update)
  target_include_directories(test_cpp_framework_route_mesh_weight_update PRIVATE
    ${ZLINK_FRAMEWORK_CPP_WIRE_DIR}/generated/cpp)
  add_zlink_framework_test(
    test_cpp_framework_mesh_selected_route
    tests/Zlink.Framework.UnitTests/test_cpp_framework_mesh_selected_route.cpp
    "framework-unit;framework-regression;channel;topology;liveness")
  target_use_zlink_gtest_main(test_cpp_framework_mesh_selected_route)
  target_include_directories(test_cpp_framework_mesh_selected_route PRIVATE
    ${CMAKE_CURRENT_BINARY_DIR} ${ZLINK_FRAMEWORK_CPP_WIRE_DIR}/generated/cpp)
  add_dependencies(test_cpp_framework_mesh_selected_route zlink_framework_service_wire_proto)
  target_link_libraries(test_cpp_framework_mesh_selected_route PRIVATE protobuf::libprotobuf)
  add_zlink_framework_test(
    test_cpp_framework_durable_head_supply
    tests/Zlink.Framework.UnitTests/test_cpp_framework_durable_head_supply.cpp
    "framework-unit;framework-regression;execution;admission"
    unit)
  target_use_zlink_gtest_main(test_cpp_framework_durable_head_supply)
  target_include_directories(test_cpp_framework_durable_head_supply PRIVATE
    ${ZLINK_FRAMEWORK_CPP_WIRE_DIR}/generated/cpp)
  add_zlink_framework_test(
    test_cpp_framework_application_job_queue
    tests/Zlink.Framework.UnitTests/test_cpp_framework_application_job_queue.cpp
    "framework-unit;framework-regression;execution;admission")
  target_use_zlink_gtest_main(test_cpp_framework_application_job_queue)
  if(CMAKE_SYSTEM_NAME STREQUAL "Linux")
    add_zlink_framework_test(
      test_cpp_framework_client_receive_pressure
      tests/Zlink.Framework.UnitTests/test_cpp_framework_client_receive_pressure.cpp
      "framework-unit;framework-contract;framework-client-server"
      unit STANDALONE)
    target_use_zlink_gtest_main(test_cpp_framework_client_receive_pressure)
    target_include_directories(test_cpp_framework_client_receive_pressure PRIVATE
      ${ZLINK_FRAMEWORK_CPP_WIRE_DIR}/generated/cpp)
    target_link_options(test_cpp_framework_client_receive_pressure PRIVATE
      "LINKER:--wrap=zlink_socket_set_receive_flow_state"
      "LINKER:--wrap=zlink_disconnect_rid" "LINKER:--wrap=zlink_poller_modify")
  endif()
  target_include_directories(test_cpp_framework_application_job_queue PRIVATE
    ${ZLINK_FRAMEWORK_CPP_WIRE_DIR}/generated/cpp)
  add_zlink_framework_test(
    test_cpp_framework_application_job_queue_limits
    tests/Zlink.Framework.UnitTests/test_cpp_framework_application_job_queue_limits.cpp
    "framework-unit;framework-regression;execution;admission")
  target_use_zlink_gtest_main(test_cpp_framework_application_job_queue_limits)
  target_include_directories(test_cpp_framework_application_job_queue_limits PRIVATE
    ${ZLINK_FRAMEWORK_CPP_WIRE_DIR}/generated/cpp)
  add_zlink_framework_test(
    test_cpp_framework_spot_subscribe
    tests/Zlink.Framework.UnitTests/test_cpp_framework_spot_subscribe.cpp
    "framework-unit;framework-contract;spot"
    contract)
  target_include_directories(test_cpp_framework_spot_subscribe PRIVATE
    ${ZLINK_FRAMEWORK_CPP_WIRE_DIR}/generated/cpp)
  target_use_zlink_gtest_main(test_cpp_framework_spot_subscribe)
  add_zlink_framework_test(
    test_cpp_framework_spot_handler_same_name
    tests/Zlink.Framework.UnitTests/test_cpp_framework_spot_handler_same_name_first.cpp
    "framework-unit;framework-contract;spot"
    contract)
  target_sources(test_cpp_framework_spot_handler_same_name PRIVATE
    tests/Zlink.Framework.UnitTests/test_cpp_framework_spot_handler_same_name_second.cpp)
  target_use_zlink_gtest_main(test_cpp_framework_spot_handler_same_name)
  add_zlink_framework_test(
    test_cpp_framework_instance_spot_activation
    tests/Zlink.Framework.UnitTests/test_cpp_framework_instance_spot_activation_admission_join.cpp
    "framework-unit;framework-regression;spot;instance-activation" STANDALONE)
  target_sources(test_cpp_framework_instance_spot_activation PRIVATE
    tests/Zlink.Framework.UnitTests/test_cpp_framework_instance_spot_activation_authority_follow.cpp
    tests/Zlink.Framework.UnitTests/test_cpp_framework_instance_spot_activation_deadline.cpp
    tests/Zlink.Framework.UnitTests/test_cpp_framework_instance_spot_activation_failure_terminal.cpp
    tests/Zlink.Framework.UnitTests/test_cpp_framework_instance_spot_activation_owner_terminal.cpp
    tests/Zlink.Framework.UnitTests/test_cpp_framework_instance_spot_activation_recovery.cpp
    tests/Zlink.Framework.UnitTests/test_cpp_framework_instance_spot_activation_reserve_conflict.cpp
    tests/Zlink.Framework.UnitTests/test_cpp_framework_instance_spot_activation_route_admission.cpp
    tests/Zlink.Framework.UnitTests/test_cpp_framework_instance_spot_activation_store_errors.cpp
    tests/Zlink.Framework.UnitTests/test_cpp_framework_instance_spot_activation_target_policy.cpp
    tests/Zlink.Framework.UnitTests/test_cpp_framework_instance_spot_first_message_app.cpp
    tests/Zlink.Framework.UnitTests/test_cpp_framework_instance_spot_first_message_memory.cpp)
  target_include_directories(test_cpp_framework_instance_spot_activation PRIVATE
    ${ZLINK_FRAMEWORK_CPP_WIRE_DIR}/generated/cpp)
  target_use_zlink_gtest_main(test_cpp_framework_instance_spot_activation)
  target_link_libraries(test_cpp_framework_instance_spot_activation PRIVATE opentelemetry-cpp::metrics)
  # The channel messaging test reaches the service wire codec headers, which include the
  # schema-generated constants header (see test_cpp_framework_service_wire_codec above).
  target_include_directories(test_cpp_framework_channel_messaging PRIVATE
    ${ZLINK_FRAMEWORK_CPP_WIRE_DIR}/generated/cpp)
  add_zlink_framework_test(
    test_cpp_framework_backpressure_reliability
    tests/Zlink.Framework.UnitTests/test_cpp_framework_backpressure_reliability.cpp
    "framework-unit;framework-regression;backpressure;reliability")
  add_zlink_framework_test(
    test_cpp_framework_stream_typed_reply
    tests/Zlink.Framework.UnitTests/test_cpp_framework_stream_typed_reply.cpp
    "framework-unit;framework-contract;stream;reply"
    unit)
  add_zlink_framework_test(
    test_cpp_framework_stream_core_path_threads
    tests/Zlink.Framework.UnitTests/test_cpp_framework_stream_core_path_threads.cpp
    "framework-integration;framework-contract;stream;stream-session"
    contract)
  add_zlink_framework_test(
    test_cpp_framework_stream_batch_permits
    tests/Zlink.Framework.UnitTests/test_cpp_framework_stream_batch_permits.cpp
    "framework-integration;framework-contract;stream;stream-session"
    contract)
  target_link_libraries(test_cpp_framework_stream_batch_permits PRIVATE zlink::stream_connector)
  zlink_framework_cpp_add_test(
    NAME test_cpp_framework_stream_batch_permits_idle
    COMMAND test_cpp_framework_stream_batch_permits idle
    LABELS "framework-integration;framework-contract;stream;stream-session"
    TIER contract
    TIMEOUT 30)
  add_zlink_framework_test(test_cpp_framework_admission_ticket
    tests/Zlink.Framework.UnitTests/test_cpp_framework_admission_ticket.cpp
    "framework-unit;framework-contract;stream;admission" contract)
  add_zlink_framework_test(test_cpp_framework_admission_queue_messages
    tests/Zlink.Framework.UnitTests/test_cpp_framework_admission_queue_messages.cpp
    "framework-unit;framework-contract;stream;admission" contract)
  add_zlink_framework_test(test_cpp_framework_admission_queue_startup
    tests/Zlink.Framework.UnitTests/test_cpp_framework_admission_queue_startup.cpp
    "framework-unit;framework-contract;stream;admission" contract)
  add_zlink_framework_test(test_cpp_framework_admission_queue_state
    tests/Zlink.Framework.UnitTests/test_cpp_framework_admission_queue_state.cpp
    "framework-unit;framework-contract;stream;admission" contract)
  add_zlink_framework_test(test_cpp_framework_admission_queue_integration
    tests/Zlink.Framework.UnitTests/test_cpp_framework_admission_queue_integration.cpp
    "framework-unit;framework-contract;stream;admission" contract)
  add_zlink_framework_test(test_cpp_framework_admission_queue_node
    tests/Zlink.Framework.UnitTests/test_cpp_framework_admission_queue_node.cpp
    "framework-unit;framework-contract;stream;admission" contract)
  foreach(admission_test IN ITEMS queue_startup queue_node queue_integration)
    target_include_directories(test_cpp_framework_admission_${admission_test} PRIVATE
      ${ZLINK_FRAMEWORK_CPP_WIRE_DIR}/generated/cpp)
  endforeach()
  add_zlink_framework_test(
    test_cpp_framework_login_admission
    tests/Zlink.Framework.UnitTests/test_cpp_framework_login_admission.cpp
    "framework-unit;framework-contract;stream;admission"
    contract)
  target_include_directories(test_cpp_framework_login_admission PRIVATE
    ${ZLINK_FRAMEWORK_CPP_WIRE_DIR}/generated/cpp)
  target_link_libraries(test_cpp_framework_login_admission PRIVATE
    opentelemetry-cpp::metrics
    nlohmann_json::nlohmann_json)
  add_zlink_framework_test(
    test_cpp_framework_same_node_duplicate_bind
    tests/Zlink.Framework.UnitTests/test_cpp_framework_same_node_duplicate_bind.cpp
    "framework-integration;framework-contract;stream;stream-session"
    contract)
  target_link_libraries(test_cpp_framework_same_node_duplicate_bind PRIVATE zlink::stream_connector nlohmann_json::nlohmann_json)
  zlink_framework_cpp_add_test(
    NAME test_cpp_framework_remote_duplicate_bind_replacement
    COMMAND test_cpp_framework_same_node_duplicate_bind remote
    LABELS "framework-integration;framework-contract;stream;stream-session"
    TIER contract
    TIMEOUT 30)
  zlink_framework_cpp_add_test(
    NAME test_cpp_framework_bind_missing_authority
    COMMAND test_cpp_framework_same_node_duplicate_bind missing-authority
    LABELS "framework-integration;framework-contract;stream;stream-session"
    TIER contract
    TIMEOUT 30)
  zlink_framework_cpp_add_test(
    NAME test_cpp_framework_bind_generation_mismatch
    COMMAND test_cpp_framework_same_node_duplicate_bind generation-mismatch
    LABELS "framework-integration;framework-contract;stream;stream-session"
    TIER contract
    TIMEOUT 30)
  zlink_framework_cpp_add_test(
    NAME test_cpp_framework_bind_stale_location
    COMMAND test_cpp_framework_same_node_duplicate_bind stale-location
    LABELS "framework-integration;framework-contract;stream;stream-session"
    TIER contract
    TIMEOUT 30)
  zlink_framework_cpp_add_test(
    NAME test_cpp_framework_same_node_duplicate_bind_reject
    COMMAND test_cpp_framework_same_node_duplicate_bind reject
    LABELS "framework-integration;framework-contract;stream;stream-session"
    TIER contract
    TIMEOUT 30)
  foreach(bound_failure_case IN ITEMS standard nonstandard)
    zlink_framework_cpp_add_test(
      NAME test_cpp_framework_same_node_duplicate_bind_bound_${bound_failure_case}_error
      COMMAND test_cpp_framework_same_node_duplicate_bind bound-${bound_failure_case}-error
      LABELS "framework-integration;framework-contract;stream;stream-session"
      TIER contract
      TIMEOUT 30)
  endforeach()
  if(TARGET zlink::udp_issuer)
    add_executable(test_cpp_framework_stream_connect_tokens
      tests/Zlink.Framework.UnitTests/test_cpp_framework_stream_connect_token_validation.cpp
      tests/Zlink.Framework.UnitTests/test_cpp_framework_stream_connect_token_completion.cpp
      tests/Zlink.Framework.UnitTests/test_cpp_framework_stream_connect_token_configuration.cpp
      tests/support/stream_connect_token_fixture.cpp)
    zlink_framework_cpp_add_boost_headers(test_cpp_framework_stream_connect_tokens)
    target_include_directories(test_cpp_framework_stream_connect_tokens PRIVATE
      framework/src tests/support tests/Zlink.Framework.UnitTests)
    target_link_libraries(test_cpp_framework_stream_connect_tokens PRIVATE
      zlink::framework zlink::stream_connector zlink::udp_issuer
      opentelemetry-cpp::metrics ${CMAKE_DL_LIBS})
    # The fixture loads the issuer by file name from this directory; an
    # environment that already names one wins.
    set(zlink_udp_issuer_test_environment
      "ZLINK_UDP_NATIVE_DIR=$<TARGET_FILE_DIR:zlink::udp_issuer>")
    if(DEFINED ENV{ZLINK_UDP_NATIVE_DIR})
      set(zlink_udp_issuer_test_environment "ZLINK_UDP_NATIVE_DIR=$ENV{ZLINK_UDP_NATIVE_DIR}")
    endif()
    foreach(case IN ITEMS validation sealed_identity completion configuration)
      zlink_framework_cpp_add_test(
        NAME test_cpp_framework_stream_connect_tokens_${case}
        COMMAND test_cpp_framework_stream_connect_tokens ${case}
        ENVIRONMENT ${zlink_udp_issuer_test_environment}
        LABELS "framework-unit;framework-contract;stream;stream-session"
        TIER contract
        TIMEOUT 30)
    endforeach()
    foreach(transport IN ITEMS tls websocket shared_record shared_record_committed)
      zlink_framework_cpp_add_test(
        NAME test_cpp_framework_stream_connect_tokens_${transport}
        COMMAND test_cpp_framework_stream_connect_tokens ${transport}
        ENVIRONMENT ${zlink_udp_issuer_test_environment}
        LABELS "framework-integration;stream;stream-session"
        TIER contract
        TIMEOUT 30)
    endforeach()
  else()
    zlink_framework_cpp_add_test(
      NAME test_cpp_framework_stream_connect_tokens
      COMMAND "${CMAKE_COMMAND}" -E echo "SKIP: zlink::udp_issuer package not found (${_zlink_udp_issuer_file})"
      LABELS "framework-unit;framework-contract;stream;stream-session"
      TIER contract
      TIMEOUT 30
      PROPERTIES SKIP_REGULAR_EXPRESSION "SKIP:")
  endif()
  add_zlink_framework_test(
    test_cpp_framework_stream_framework
    tests/Zlink.Framework.UnitTests/test_cpp_framework_stream_framework.cpp
    "framework-integration;framework-regression;framework-zlink;framework-zlink-stream;stream")
  target_sources(test_cpp_framework_stream_framework PRIVATE
    tests/Zlink.Framework.UnitTests/test_cpp_framework_stream_framework_dispatch.cpp
    tests/Zlink.Framework.UnitTests/test_cpp_framework_stream_framework_listeners.cpp
    tests/Zlink.Framework.UnitTests/test_cpp_framework_stream_framework_core_shutdown.cpp
    tests/Zlink.Framework.UnitTests/test_cpp_framework_stream_framework_disconnect.cpp
    tests/Zlink.Framework.UnitTests/test_cpp_framework_stream_framework_session_lifecycle.cpp
    tests/Zlink.Framework.UnitTests/test_cpp_framework_stream_framework_binding.cpp
    tests/support/stream_framework_native_fixture.cpp)
  if(ZLINK_FRAMEWORK_CPP_TEST_PROBES)
    zlink_framework_cpp_add_test(
      NAME test_cpp_framework_core_session_lifecycle_boundaries
      COMMAND test_cpp_framework_stream_framework --core-session-lifecycle-boundaries
      LABELS "framework-unit;framework-contract;stream;stream-session"
      TIER contract
      TIMEOUT 30)
  endif()
  zlink_framework_cpp_add_test(
    NAME test_cpp_framework_stream_disconnect_reason
    COMMAND test_cpp_framework_stream_framework --disconnect-reason
    LABELS "framework-unit;framework-contract;stream;stream-session"
    TIER contract
    TIMEOUT 30)
  zlink_framework_cpp_add_test(
    NAME test_cpp_framework_stream_send_after_listener_stop
    COMMAND test_cpp_framework_stream_framework --stream-send-after-listener-stop
    LABELS "framework-unit;framework-contract;stream;stream-session"
    TIER contract
    TIMEOUT 30)
  zlink_framework_cpp_add_test(
    NAME test_cpp_framework_stream_close_completion
    COMMAND test_cpp_framework_stream_framework --stream-close-completion
    LABELS "framework-unit;framework-contract;stream;stream-session"
    TIER contract
    TIMEOUT 30)
  zlink_framework_cpp_add_test(
    NAME test_cpp_framework_stream_close_from_connected
    COMMAND test_cpp_framework_stream_framework --stream-close-from-connected
    LABELS "framework-unit;framework-contract;stream;stream-session"
    TIER contract
    TIMEOUT 30)
  zlink_framework_cpp_add_test(
    NAME test_cpp_framework_stream_close_from_packet
    COMMAND test_cpp_framework_stream_framework --stream-close-from-packet
    LABELS "framework-unit;framework-contract;stream;stream-session"
    TIER contract
    TIMEOUT 30)
  zlink_framework_cpp_add_test(
    NAME test_cpp_framework_binding_submission_order
    COMMAND test_cpp_framework_stream_framework --binding-submission-order
    LABELS "framework-unit;framework-contract;stream;stream-session"
    TIER contract
    TIMEOUT 30)
  zlink_framework_cpp_add_test(
    NAME test_cpp_framework_reply_after_unbound
    COMMAND test_cpp_framework_stream_framework --reply-unbound
    LABELS "framework-unit;framework-contract;stream;reply"
    TIER contract
    TIMEOUT 30)
  target_link_libraries(test_cpp_framework_stream_framework PRIVATE
    opentelemetry-cpp::metrics
    zlink::stream_connector)
  foreach(transport IN ITEMS tcp ws)
    zlink_framework_cpp_add_test(
      NAME test_cpp_framework_stream_session_creation_failure_${transport}
      COMMAND test_cpp_framework_stream_framework --session-creation-failure-${transport}
      LABELS "framework-unit;framework-contract;stream;stream-session"
      TIER contract
      TIMEOUT 30)
  endforeach()
  zlink_framework_cpp_add_test(
    NAME test_cpp_framework_stream_connection_registry_lifetime
    COMMAND test_cpp_framework_stream_framework --connection-registry-lifetime
    LABELS "framework-unit;stream;stream-session"
    TIMEOUT 30)
  zlink_framework_cpp_add_test(
    NAME test_cpp_framework_stream_reader_retirement_tracked
    COMMAND test_cpp_framework_stream_framework --reader-retirement-tracked
    LABELS "framework-unit;stream;stream-session"
    TIMEOUT 30)
  zlink_framework_cpp_add_test(
    NAME test_cpp_framework_stream_write_terminal_shutdown
    COMMAND test_cpp_framework_stream_framework --write-terminal-shutdown
    LABELS "framework-unit;stream;stream-session"
    TIMEOUT 30)
  zlink_framework_cpp_add_test_program(test_cpp_framework_ws_shutdown
    tests/Zlink.Framework.UnitTests/test_cpp_framework_ws_shutdown.cpp)
  target_link_libraries(test_cpp_framework_ws_shutdown PRIVATE zlink::framework zlink::stream_connector)
  set(ws_shutdown_cases force drain)
  if(ZLINK_FRAMEWORK_CPP_TEST_PROBES)
    list(APPEND ws_shutdown_cases order)
  endif()
  foreach(shutdown_case IN LISTS ws_shutdown_cases)
    zlink_framework_cpp_add_test(
      NAME test_cpp_framework_ws_shutdown_${shutdown_case}
      COMMAND test_cpp_framework_ws_shutdown --ws-shutdown-${shutdown_case}
      LABELS "framework-unit;framework-contract;stream;stream-session"
      TIER contract
      TIMEOUT 30)
  endforeach()
  zlink_framework_cpp_add_test_program(test_cpp_framework_stream_stop_deadline
    tests/Zlink.Framework.UnitTests/test_cpp_framework_stream_stop_deadline.cpp)
  zlink_framework_cpp_add_boost_headers(test_cpp_framework_stream_stop_deadline)
  target_include_directories(test_cpp_framework_stream_stop_deadline PRIVATE
    ${ZLINK_FRAMEWORK_CPP_DIR}/framework/src
    ${ZLINK_FRAMEWORK_CPP_WIRE_DIR}/generated/cpp)
  target_link_libraries(test_cpp_framework_stream_stop_deadline PRIVATE
    zlink::framework zlink::stream_connector)
  zlink_framework_cpp_add_test(
    NAME test_cpp_framework_stream_stop_deadline
    COMMAND test_cpp_framework_stream_stop_deadline
    LABELS "framework-unit;framework-contract;stream;stream-session"
    TIER contract
    TIMEOUT 30)
  foreach(output IN ITEMS queued read read-tls read-ws read-wss idle-clients)
    string(REPLACE "-" "_" output_name "${output}")
    zlink_framework_cpp_add_test(
      NAME test_cpp_framework_stream_stop_${output_name}
      COMMAND test_cpp_framework_stream_stop_deadline --${output}
      LABELS "framework-unit;framework-contract;stream;stream-session"
      TIER contract
      TIMEOUT 30)
  endforeach()
  zlink_framework_cpp_add_boost_headers(
    test_cpp_framework_stream_framework)
  target_include_directories(test_cpp_framework_stream_framework PRIVATE
    ${ZLINK_FRAMEWORK_CPP_WIRE_DIR}/generated/cpp)
  if(ZLINK_HTTP_CLIENT_TEST_WITH_OPENSSL)
    target_compile_definitions(test_cpp_framework_stream_framework PRIVATE
      ZLINK_FRAMEWORK_STREAM_TEST_WITH_OPENSSL)
    target_link_libraries(test_cpp_framework_stream_framework PRIVATE
      OpenSSL::SSL OpenSSL::Crypto)
  endif()
  add_zlink_framework_test(
    test_cpp_stream_control_contract
    tests/Zlink.Framework.UnitTests/test_cpp_stream_control_contract.cpp
    "framework-unit;framework-contract;stream;liveness"
    contract)
  zlink_framework_cpp_add_boost_headers(test_cpp_stream_control_contract)
  target_include_directories(test_cpp_stream_control_contract PRIVATE
    ${CMAKE_CURRENT_LIST_DIR}/connector/core/src
    ${ZLINK_FRAMEWORK_CPP_WIRE_DIR}/generated/cpp)
  target_link_libraries(test_cpp_stream_control_contract PRIVATE zlink::stream_connector)
  set(_control_cases server server-core connector debug slow-callback)
  if(CMAKE_SYSTEM_NAME STREQUAL "Linux")
    list(APPEND _control_cases slow-file)
  endif()
  foreach(_control_case IN LISTS _control_cases)
    zlink_framework_cpp_add_test(
      NAME test_cpp_stream_control_${_control_case}
      COMMAND test_cpp_stream_control_contract ${_control_case}
      LABELS "framework-unit;framework-contract;stream;liveness"
      TIER contract
      TIMEOUT 30)
  endforeach()

  foreach(_control_name "$zlink.heartbeat.ping" "$zlink.actor.bound" "$zlink.actor.unbound" "unknown.control")
    zlink_framework_cpp_add_test(
      NAME test_cpp_stream_control_closing_${_control_name}
      COMMAND test_cpp_stream_control_contract "closing:${_control_name}"
      LABELS "framework-unit;framework-contract;stream;liveness"
      TIER contract
      TIMEOUT 30)
  endforeach()

  add_zlink_framework_test(
    test_cpp_framework_stream_liveness
    tests/Zlink.Framework.UnitTests/test_cpp_framework_stream_liveness.cpp
    "framework-unit;framework-contract;stream;liveness"
    unit)
  zlink_framework_cpp_add_boost_headers(test_cpp_framework_stream_liveness)
  zlink_framework_cpp_add_test_program(test_cpp_framework_stream_liveness_under_ingress_pressure
    tests/Zlink.Framework.UnitTests/test_cpp_framework_stream_liveness_under_ingress_pressure.cpp)
  zlink_framework_cpp_add_boost_headers(test_cpp_framework_stream_liveness_under_ingress_pressure)
  target_include_directories(test_cpp_framework_stream_liveness_under_ingress_pressure PRIVATE
    ${ZLINK_FRAMEWORK_CPP_DIR}/framework/src
    ${ZLINK_FRAMEWORK_CPP_WIRE_DIR}/generated/cpp)
  target_link_libraries(test_cpp_framework_stream_liveness_under_ingress_pressure PRIVATE
    zlink::framework opentelemetry-cpp::metrics)
  foreach(_liveness_transport IN ITEMS tcp websocket core)
    set(_liveness_cases unsaturated below_timeout at_timeout above_timeout
      silent_after_release idle_after_release)
    if(_liveness_transport STREQUAL "websocket")
      list(APPEND _liveness_cases silent_after_release_complete)
    endif()
    foreach(_liveness_case IN LISTS _liveness_cases)
      # Plain TCP and the Core fixture share the same packet reader.
      if(_liveness_transport STREQUAL "tcp" AND _liveness_case STREQUAL "silent_after_release")
        continue()
      endif()
      zlink_framework_cpp_add_test(
        NAME test_cpp_framework_stream_liveness_under_ingress_pressure_${_liveness_transport}_${_liveness_case}
        COMMAND test_cpp_framework_stream_liveness_under_ingress_pressure ${_liveness_transport} ${_liveness_case}
        LABELS "framework-unit;framework-regression;stream;liveness"
        TIER contract
        TIMEOUT 30)
    endforeach()
  endforeach()
  if(ZLINK_FRAMEWORK_CPP_TEST_PROBES)
    zlink_framework_cpp_add_test_program(test_cpp_framework_stream_liveness_reader_expiry
      tests/Zlink.Framework.UnitTests/test_cpp_framework_stream_liveness_reader_expiry.cpp)
    zlink_framework_cpp_add_boost_headers(test_cpp_framework_stream_liveness_reader_expiry)
    target_include_directories(test_cpp_framework_stream_liveness_reader_expiry PRIVATE
      ${ZLINK_FRAMEWORK_CPP_DIR}/framework/src
      ${ZLINK_FRAMEWORK_CPP_WIRE_DIR}/generated/cpp)
    target_link_libraries(test_cpp_framework_stream_liveness_reader_expiry PRIVATE
      zlink::framework opentelemetry-cpp::metrics)
    foreach(_reader_transport IN ITEMS tcp websocket core)
      set(_reader_frames complete partial)
      foreach(_reader_frame IN LISTS _reader_frames)
        zlink_framework_cpp_add_test(
          NAME test_cpp_framework_stream_liveness_reader_expiry_${_reader_transport}_${_reader_frame}
          COMMAND test_cpp_framework_stream_liveness_reader_expiry ${_reader_transport} ${_reader_frame}
          LABELS "framework-unit;framework-regression;stream;liveness"
          TIER contract
          TIMEOUT 30)
      endforeach()
    endforeach()
  endif()
  add_zlink_framework_test(
    test_cpp_framework_poll_interval_wait
    tests/Zlink.Framework.UnitTests/test_cpp_framework_poll_interval_wait.cpp
    "framework-unit;framework-regression")
  add_zlink_framework_test(
    test_cpp_framework_message_flow
    tests/Zlink.Framework.UnitTests/test_cpp_framework_message_flow.cpp
    "framework-unit;framework-regression;framework-observability;diagnostics" COUNT_ALLOCATIONS)
  zlink_framework_cpp_add_test(
    NAME test_cpp_framework_telemetry_retire_preserves_pending
    COMMAND test_cpp_framework_message_flow --retire-process
    LABELS "framework-unit;framework-contract;framework-observability;diagnostics"
    TIER contract
    TIMEOUT 30)
  zlink_framework_cpp_add_test(
    NAME test_cpp_framework_telemetry_captured_snapshots
    COMMAND test_cpp_framework_message_flow --captured-snapshots
    LABELS "framework-unit;framework-contract;framework-observability;diagnostics"
    TIER contract
    TIMEOUT 30)
  zlink_framework_cpp_add_test(
    NAME test_cpp_framework_telemetry_failure_roles
    COMMAND test_cpp_framework_message_flow --failure-roles
    LABELS "framework-unit;framework-contract;framework-observability;diagnostics"
    TIER contract
    TIMEOUT 30)
  if(CMAKE_SYSTEM_NAME STREQUAL "Linux")
    # The case counts one failed stderr fallback, so stderr must reject writes.
    zlink_framework_cpp_add_test(
      NAME test_cpp_framework_telemetry_failed_fallback
      COMMAND sh -c "exec \"$0\" test_cpp_framework_message_flow --failed-fallback 2>/dev/full"
        $<TARGET_FILE:zlink_cpp_framework_allocation_tests>
      LABELS "framework-unit;framework-contract;framework-observability;diagnostics"
      TIER contract
      TIMEOUT 30)
  endif()
  add_zlink_framework_test(
    test_cpp_framework_dispatch_failure_flow
    tests/Zlink.Framework.UnitTests/test_cpp_framework_dispatch_failure_flow.cpp
    "framework-unit;framework-contract;framework-observability;diagnostics"
    contract)
  target_use_zlink_gtest_main(test_cpp_framework_dispatch_failure_flow)
  set_property(TEST test_cpp_framework_dispatch_failure_flow APPEND PROPERTY
    ENVIRONMENT "GTEST_FILTER=DispatchFailureFlow.ActorEncodeFailureIsReportedBeforeSubmission:DispatchFailureCodec.*")
  zlink_framework_cpp_add_test(
    NAME test_cpp_framework_spot_handler_failure_flow
    COMMAND test_cpp_framework_dispatch_failure_flow
      --gtest_filter=DispatchFailureFlow.AsyncSpotHandlerFailureRetainsReceivedFlow
    LABELS "framework-unit;framework-contract;framework-observability;diagnostics"
    TIER contract
    TIMEOUT 30)
  if(CMAKE_SYSTEM_NAME STREQUAL "Linux")
    add_zlink_framework_test(
      test_cpp_framework_diagnostic_stderr
      tests/Zlink.Framework.UnitTests/test_cpp_framework_diagnostic_stderr.cpp
      "framework-unit;framework-regression;framework-observability;diagnostics" unit)
    target_use_zlink_gtest_main(test_cpp_framework_diagnostic_stderr)
    target_link_libraries(test_cpp_framework_diagnostic_stderr PRIVATE opentelemetry-cpp::metrics)
    target_include_directories(test_cpp_framework_diagnostic_stderr PRIVATE
      ${ZLINK_FRAMEWORK_CPP_WIRE_DIR}/generated/cpp)
    add_zlink_framework_test(
      test_cpp_framework_run_failure_diagnostic
      tests/Zlink.Framework.UnitTests/test_cpp_framework_run_failure_diagnostic.cpp
      "framework-unit;framework-regression;framework-observability;diagnostics" unit)
    target_use_zlink_gtest_main(test_cpp_framework_run_failure_diagnostic)
  endif()
  add_zlink_framework_test(
    test_cpp_framework_telemetry_process_exit
    tests/Zlink.Framework.UnitTests/test_cpp_framework_telemetry_process_exit.cpp
    "framework-unit;framework-regression;framework-observability;diagnostics" STANDALONE)
  zlink_framework_cpp_add_test(
    NAME test_cpp_framework_telemetry_blocked_process_exit
    COMMAND test_cpp_framework_telemetry_process_exit --blocked-provider
    LABELS "framework-unit;framework-regression;framework-observability;diagnostics"
    TIMEOUT 30)
  target_link_libraries(test_cpp_framework_message_flow PRIVATE opentelemetry-cpp::metrics)
  target_include_directories(test_cpp_framework_message_flow PRIVATE
    ${ZLINK_FRAMEWORK_CPP_WIRE_DIR}/generated/cpp)
  add_zlink_framework_test(
    test_cpp_framework_route_mesh_idle_wait
    tests/Zlink.Framework.UnitTests/test_cpp_framework_route_mesh_idle_wait.cpp
    "framework-unit;framework-regression")
  target_include_directories(test_cpp_framework_route_mesh_idle_wait PRIVATE
    ${ZLINK_FRAMEWORK_CPP_WIRE_DIR}/generated/cpp)
  zlink_framework_cpp_add_boost_headers(test_cpp_framework_route_mesh_idle_wait)
  add_zlink_framework_test(
    test_cpp_framework_monitoring
    tests/Zlink.Framework.UnitTests/test_cpp_framework_monitoring.cpp
    "framework-unit;framework-regression;framework-observability;metrics")
  target_link_libraries(test_cpp_framework_monitoring PRIVATE opentelemetry-cpp::metrics)
  find_package(Python3 REQUIRED COMPONENTS Interpreter)
  zlink_framework_cpp_add_test(
    NAME test_cpp_framework_runtime_metrics_names
    TIER contract
    TIMEOUT 15
    COMMAND ${Python3_EXECUTABLE} ${CMAKE_CURRENT_SOURCE_DIR}/tests/runtime_metrics_contract.py
    LABELS "framework-unit;framework-contract;framework-observability;metrics")
  add_zlink_framework_test(
    test_cpp_framework_metric_provider
    tests/Zlink.Framework.UnitTests/test_cpp_framework_metric_provider.cpp
    "framework-unit;framework-contract;framework-observability;metrics"
    contract)
  target_link_libraries(test_cpp_framework_metric_provider PRIVATE opentelemetry-cpp::metrics)
  add_zlink_framework_test(
    test_cpp_framework_runtime_metrics
    tests/Zlink.Framework.UnitTests/test_cpp_framework_runtime_metrics.cpp
    "framework-unit;framework-contract;framework-observability;metrics"
    contract)
  target_link_libraries(test_cpp_framework_runtime_metrics PRIVATE opentelemetry-cpp::metrics)
  target_include_directories(test_cpp_framework_runtime_metrics PRIVATE
    ${ZLINK_FRAMEWORK_CPP_WIRE_DIR}/generated/cpp)
  zlink_framework_cpp_add_test(
    NAME test_cpp_framework_stopped_population_retirement
    COMMAND test_cpp_framework_runtime_metrics --stopped-population-retirement
    LABELS "framework-unit;framework-regression;framework-observability;metrics"
    TIMEOUT 30)
  add_zlink_framework_test(
    test_cpp_framework_mesh_metrics
    tests/Zlink.Framework.UnitTests/test_cpp_framework_mesh_metrics.cpp
    "framework-unit;framework-regression;framework-observability;metrics")
  target_link_libraries(test_cpp_framework_mesh_metrics PRIVATE
    opentelemetry-cpp::metrics)
  target_include_directories(test_cpp_framework_mesh_metrics PRIVATE
    ${ZLINK_FRAMEWORK_CPP_WIRE_DIR}/generated/cpp)
  add_zlink_framework_test(
    test_cpp_framework_claim_dispatch_cost
    tests/Zlink.Framework.UnitTests/test_cpp_framework_claim_dispatch_cost.cpp
    "framework-unit;framework-contract;framework-regression;messaging"
    "unit" COUNT_ALLOCATIONS)
  target_include_directories(test_cpp_framework_claim_dispatch_cost PRIVATE
    ${ZLINK_FRAMEWORK_CPP_WIRE_DIR}/generated/cpp)
  add_zlink_framework_test(
    test_cpp_framework_handler_entry_permit
    tests/Zlink.Framework.UnitTests/test_cpp_framework_handler_entry_permit.cpp
    "framework-unit;framework-contract;framework-regression;messaging"
    "unit")
  target_use_zlink_gtest_main(test_cpp_framework_handler_entry_permit)
  target_include_directories(test_cpp_framework_handler_entry_permit PRIVATE
    ${ZLINK_FRAMEWORK_CPP_WIRE_DIR}/generated/cpp)
  add_zlink_framework_test(
    test_cpp_framework_actor_header_allocations
    tests/Zlink.Framework.UnitTests/test_cpp_framework_actor_header_allocations.cpp
    "framework-unit;framework-regression;messaging;stream" COUNT_ALLOCATIONS)
  add_zlink_framework_test(
    test_cpp_framework_actor_create_abort
    tests/Zlink.Framework.UnitTests/test_cpp_framework_actor_create_abort.cpp
    "framework-unit;framework-regression;actor")
  target_use_zlink_gtest_main(test_cpp_framework_actor_create_abort)
  target_use_zlink_gtest_main(test_cpp_framework_actor_header_allocations)
  target_include_directories(test_cpp_framework_actor_header_allocations PRIVATE
    ${ZLINK_FRAMEWORK_CPP_WIRE_DIR}/generated/cpp)
  add_zlink_framework_test(
    test_cpp_framework_envelope_allocations
    tests/Zlink.Framework.UnitTests/test_cpp_framework_envelope_allocations.cpp
    "framework-unit;framework-regression;messaging" COUNT_ALLOCATIONS)
  target_use_zlink_gtest_main(test_cpp_framework_envelope_allocations)
  target_include_directories(test_cpp_framework_envelope_allocations PRIVATE
    ${ZLINK_FRAMEWORK_CPP_WIRE_DIR}/generated/cpp)
  if(CMAKE_SYSTEM_NAME STREQUAL "Linux" AND CMAKE_CXX_COMPILER_ID STREQUAL "GNU")
    add_zlink_framework_test(
      test_cpp_framework_raw_send_sync
      tests/Zlink.Framework.UnitTests/test_cpp_framework_raw_send_sync.cpp
      "framework-unit;framework-regression;messaging;resource" STANDALONE)
    target_sources(test_cpp_framework_raw_send_sync PRIVATE
      framework/src/runtime/mesh/raw_mesh_node_multicast.cpp
      framework/src/runtime/mesh/raw_mesh_node_replies.cpp
      framework/src/runtime/mesh/raw_mesh_node_receive.cpp
      framework/src/runtime/mesh/raw_mesh_node_peers.cpp
      framework/src/runtime/mesh/raw_mesh_node_owner.cpp)
    target_include_directories(test_cpp_framework_raw_send_sync PRIVATE
      ${CMAKE_CURRENT_BINARY_DIR}
      ${ZLINK_FRAMEWORK_CPP_SERVICE_WIRE_VALIDATOR_DIR}
      ${ZLINK_FRAMEWORK_CPP_WIRE_DIR}/generated/cpp)
    target_link_libraries(test_cpp_framework_raw_send_sync PRIVATE protobuf::libprotobuf)
    target_link_options(test_cpp_framework_raw_send_sync PRIVATE "LINKER:--wrap=pthread_mutex_lock")
  endif()
  # Core entry points that tests/support/native_call_counter.cpp counts on Linux.
  # The C++ binding closes multipart send views with zlink_multipart_close (06b3c3dc6a).
  set(ZLINK_FRAMEWORK_CPP_NATIVE_CALL_WRAPS
    zlink_msg_init zlink_msg_init_size zlink_msg_init_data zlink_msg_copy zlink_msg_close
    zlink_multipart_close zlink_poller_wait)
  if(CMAKE_SYSTEM_NAME STREQUAL "Linux" AND ZLINK_FRAMEWORK_CPP_TEST_PROBES
      AND NOT ZLINK_FRAMEWORK_CPP_SHARED)
    add_zlink_framework_test(
      test_cpp_framework_receive_record
      tests/Zlink.Framework.UnitTests/test_cpp_framework_receive_record.cpp
      "framework-unit;framework-contract;framework-regression;messaging"
      "unit" STANDALONE)
    target_use_zlink_gtest_main(test_cpp_framework_receive_record)
    target_sources(test_cpp_framework_receive_record PRIVATE
      tests/support/native_call_counter.cpp
      tests/support/allocation_counter.cpp)
    foreach(_native_call IN LISTS ZLINK_FRAMEWORK_CPP_NATIVE_CALL_WRAPS)
      target_link_options(test_cpp_framework_receive_record PRIVATE "-Wl,--wrap=${_native_call}")
    endforeach()
    target_include_directories(test_cpp_framework_receive_record PRIVATE
      ${CMAKE_CURRENT_BINARY_DIR}
      ${ZLINK_FRAMEWORK_CPP_SERVICE_WIRE_VALIDATOR_DIR}
      ${ZLINK_FRAMEWORK_CPP_WIRE_DIR}/generated/cpp)
    target_link_libraries(test_cpp_framework_receive_record PRIVATE protobuf::libprotobuf)
    add_dependencies(test_cpp_framework_receive_record zlink_framework_service_wire_proto)
    target_link_options(test_cpp_framework_receive_record PRIVATE
      "LINKER:--wrap=_ZNK5zlink9message_t8to_bytesEv"
      "LINKER:--wrap=_ZNK5zlink9message_t5cloneEv"
      "LINKER:--wrap=_ZN5zlink9framework7runtime4mesh21raw_mesh_node_owner_t5replyENS2_28service_mailbox_reply_view_tERKNS1_8protocol21application_payload_tE")
  endif()
  add_zlink_framework_test(
    test_cpp_framework_ended_route_claim
    tests/Zlink.Framework.UnitTests/test_cpp_framework_ended_route_claim.cpp
    "framework-unit;framework-regression;messaging")
  target_use_zlink_gtest_main(test_cpp_framework_ended_route_claim)
  target_include_directories(test_cpp_framework_ended_route_claim PRIVATE
    ${CMAKE_CURRENT_BINARY_DIR}
    ${ZLINK_FRAMEWORK_CPP_WIRE_DIR}/generated/cpp)
  target_link_libraries(test_cpp_framework_ended_route_claim PRIVATE protobuf::libprotobuf)
  add_dependencies(test_cpp_framework_ended_route_claim zlink_framework_service_wire_proto)
  add_zlink_framework_test(
    test_cpp_framework_request_withdrawal
    tests/Zlink.Framework.UnitTests/test_cpp_framework_request_withdrawal.cpp
    "framework-unit;framework-regression;messaging"
    ${ZLINK_FRAMEWORK_CPP_REQUEST_HOOK_PROGRAM})
  target_use_accepted_request_hook(test_cpp_framework_request_withdrawal)
  target_use_zlink_gtest_main(test_cpp_framework_request_withdrawal)
  target_include_directories(test_cpp_framework_request_withdrawal PRIVATE
    ${CMAKE_CURRENT_BINARY_DIR}
    ${ZLINK_FRAMEWORK_CPP_WIRE_DIR}/generated/cpp)
  target_link_libraries(test_cpp_framework_request_withdrawal PRIVATE protobuf::libprotobuf)
  add_dependencies(test_cpp_framework_request_withdrawal zlink_framework_service_wire_proto)
  add_zlink_framework_test(
    test_cpp_framework_mailbox_fifo_cost
    tests/Zlink.Framework.UnitTests/test_cpp_framework_mailbox_fifo_cost.cpp
    "framework-unit;framework-regression;messaging" COUNT_ALLOCATIONS)
  target_include_directories(test_cpp_framework_mailbox_fifo_cost PRIVATE
    ${ZLINK_FRAMEWORK_CPP_WIRE_DIR}/generated/cpp)
  add_zlink_framework_test(
    test_cpp_framework_local_enqueue_allocations
    tests/Zlink.Framework.UnitTests/test_cpp_framework_local_enqueue_allocations.cpp
    "framework-unit;framework-regression;messaging" COUNT_ALLOCATIONS)
  target_use_zlink_gtest_main(test_cpp_framework_local_enqueue_allocations)
  target_include_directories(test_cpp_framework_local_enqueue_allocations PRIVATE
    ${ZLINK_FRAMEWORK_CPP_WIRE_DIR}/generated/cpp)
  add_zlink_framework_test(
    test_cpp_framework_request_reply_cost
    tests/Zlink.Framework.UnitTests/test_cpp_framework_request_reply_cost.cpp
    "framework-unit;framework-contract;framework-regression;messaging"
    "unit" COUNT_ALLOCATIONS)
  add_zlink_framework_test(
    test_cpp_framework_reply_codec_cost
    tests/Zlink.Framework.UnitTests/test_cpp_framework_reply_codec_cost.cpp
    "framework-unit;framework-contract;framework-regression;messaging"
    "unit" COUNT_ALLOCATIONS)
  target_include_directories(test_cpp_framework_reply_codec_cost PRIVATE
    ${CMAKE_CURRENT_BINARY_DIR} ${ZLINK_FRAMEWORK_CPP_WIRE_DIR}/generated/cpp)
  add_dependencies(test_cpp_framework_reply_codec_cost zlink_framework_service_wire_proto)
  target_link_libraries(test_cpp_framework_reply_codec_cost PRIVATE protobuf::libprotobuf)
  add_zlink_framework_test(
    test_cpp_framework_management_cost
    tests/Zlink.Framework.UnitTests/test_cpp_framework_management_cost.cpp
    "framework-unit;framework-contract;framework-regression;messaging"
    "unit" COUNT_ALLOCATIONS)
  target_include_directories(test_cpp_framework_management_cost PRIVATE
    ${ZLINK_FRAMEWORK_CPP_WIRE_DIR}/generated/cpp)
  if(CMAKE_SYSTEM_NAME STREQUAL "Linux" AND CMAKE_CXX_COMPILER_ID STREQUAL "GNU" AND NOT ZLINK_FRAMEWORK_CPP_SHARED)
    add_zlink_framework_test(
      test_cpp_framework_idle_receive_cost
      tests/Zlink.Framework.UnitTests/test_cpp_framework_idle_receive_cost.cpp
      "framework-unit;framework-contract;framework-regression;messaging"
      "unit" STANDALONE)
    target_include_directories(test_cpp_framework_idle_receive_cost PRIVATE
      ${ZLINK_FRAMEWORK_CPP_WIRE_DIR}/generated/cpp)
    target_link_options(test_cpp_framework_idle_receive_cost PRIVATE
      "-Wl,--wrap=_ZN5zlink9framework6detail19mesh_node_runtime_t21dispatch_hosted_readyESt8functionIFvRKNS0_7runtime4host14ready_record_tERNS5_16receive_record_tESt6vectorINS_9message_tESaISC_EENS4_23application_job_queue_t8permit_tEEEbS3_IFbvEESt8optionalINS_17poll_event_flag_tEE"
      "-Wl,--wrap=_ZN5zlink9framework7runtime4host21public_host_runtime_t33wait_for_hosted_dispatch_activityENSt6chrono8durationIlSt5ratioILl1ELl1000EEEEbSt8optionalINS4_10time_pointINS4_3_V212steady_clockENS5_IlS6_ILl1ELl1000000000EEEEEEE"
    )
  endif()
  add_zlink_framework_test(
    test_cpp_framework_receive_dispatch_cost
    tests/Zlink.Framework.UnitTests/test_cpp_framework_receive_dispatch_cost.cpp
    "framework-unit;framework-contract;framework-regression;messaging"
    "unit" COUNT_ALLOCATIONS)
  target_include_directories(test_cpp_framework_receive_dispatch_cost PRIVATE
    ${ZLINK_FRAMEWORK_CPP_WIRE_DIR}/generated/cpp)
  target_include_directories(test_cpp_framework_request_reply_cost PRIVATE
    ${ZLINK_FRAMEWORK_CPP_WIRE_DIR}/generated/cpp)
  add_zlink_framework_test(
    test_cpp_framework_request_encoder_allocations
    tests/Zlink.Framework.UnitTests/test_cpp_framework_request_encoder_allocations.cpp
    "framework-unit;framework-contract;framework-regression;messaging"
    "unit" COUNT_ALLOCATIONS)
  target_use_zlink_gtest_main(test_cpp_framework_request_encoder_allocations)
  add_zlink_framework_test(test_cpp_framework_request_wire_identity
    tests/Zlink.Framework.UnitTests/test_cpp_framework_request_wire_identity.cpp
    "framework-unit;framework-contract;framework-regression;messaging" "unit")
  target_use_zlink_gtest_main(test_cpp_framework_request_wire_identity)
  target_include_directories(test_cpp_framework_request_wire_identity PRIVATE
    ${ZLINK_FRAMEWORK_CPP_WIRE_DIR}/generated/cpp)
  add_zlink_framework_test(
    test_cpp_framework_mesh_router_shutdown_linger
    tests/Zlink.Framework.UnitTests/test_cpp_framework_mesh_router_shutdown_linger.cpp
    "framework-unit;framework-contract;framework-regression;liveness;termination" "unit")
  target_use_zlink_gtest_main(test_cpp_framework_mesh_router_shutdown_linger)
  target_link_libraries(test_cpp_framework_mesh_router_shutdown_linger PRIVATE
    opentelemetry-cpp::metrics)
  target_include_directories(test_cpp_framework_mesh_router_shutdown_linger PRIVATE
    ${ZLINK_FRAMEWORK_CPP_WIRE_DIR}/generated/cpp)
  add_zlink_framework_test(
    test_cpp_framework_session_shutdown_live_peer
    tests/Zlink.Framework.UnitTests/test_cpp_framework_session_shutdown_live_peer.cpp
    "framework-unit;framework-regression;liveness;termination;stream-session" "unit")
  target_use_zlink_gtest_main(test_cpp_framework_session_shutdown_live_peer)
  target_link_libraries(test_cpp_framework_session_shutdown_live_peer PRIVATE
    zlink::stream_connector
    opentelemetry-cpp::metrics)
  target_include_directories(test_cpp_framework_session_shutdown_live_peer PRIVATE
    ${ZLINK_FRAMEWORK_CPP_WIRE_DIR}/generated/cpp)
  add_zlink_framework_test(
    test_cpp_framework_stream_session_mesh_selection
    tests/Zlink.Framework.UnitTests/test_cpp_framework_stream_session_mesh_selection.cpp
    "framework-unit;framework-regression;stream-session" "unit" STANDALONE)
  target_use_zlink_gtest_main(test_cpp_framework_stream_session_mesh_selection)
  target_link_libraries(test_cpp_framework_stream_session_mesh_selection PRIVATE
    zlink::stream_connector
    opentelemetry-cpp::metrics)
  target_include_directories(test_cpp_framework_stream_session_mesh_selection PRIVATE
    ${ZLINK_FRAMEWORK_CPP_WIRE_DIR}/generated/cpp)
  if(CMAKE_SYSTEM_NAME STREQUAL "Linux" AND CMAKE_CXX_COMPILER_ID MATCHES "GNU|Clang" AND NOT ZLINK_FRAMEWORK_CPP_SHARED)
    add_zlink_framework_test(test_cpp_framework_request_native_counts
      tests/Zlink.Framework.UnitTests/test_cpp_framework_request_native_counts.cpp
      "framework-unit;framework-contract;framework-regression;messaging" "unit" STANDALONE)
    target_use_zlink_gtest_main(test_cpp_framework_request_native_counts)
    target_sources(test_cpp_framework_request_native_counts PRIVATE tests/support/native_call_counter.cpp)
    target_include_directories(test_cpp_framework_request_native_counts PRIVATE
      ${CMAKE_CURRENT_BINARY_DIR} ${ZLINK_FRAMEWORK_CPP_WIRE_DIR}/generated/cpp)
    add_dependencies(test_cpp_framework_request_native_counts zlink_framework_service_wire_proto)
    target_link_libraries(test_cpp_framework_request_native_counts PRIVATE protobuf::libprotobuf)
    foreach(_native_call IN LISTS ZLINK_FRAMEWORK_CPP_NATIVE_CALL_WRAPS)
      target_link_options(test_cpp_framework_request_native_counts PRIVATE "-Wl,--wrap=${_native_call}")
    endforeach()
  endif()
  if(ZLINK_FRAMEWORK_CPP_TEST_PROBES)
    add_zlink_framework_test(
      test_cpp_framework_receive_allocations
      tests/Zlink.Framework.UnitTests/test_cpp_framework_receive_allocations.cpp
      "framework-unit;framework-regression;messaging" STANDALONE)
    target_use_zlink_gtest_main(test_cpp_framework_receive_allocations)
    target_sources(test_cpp_framework_receive_allocations PRIVATE
      tests/support/allocation_counter.cpp)
    target_include_directories(test_cpp_framework_receive_allocations PRIVATE
      ${ZLINK_FRAMEWORK_CPP_WIRE_DIR}/generated/cpp)
    add_zlink_framework_test(
      test_cpp_framework_request_call_allocations
      tests/Zlink.Framework.UnitTests/test_cpp_framework_request_call_allocations.cpp
      "framework-unit;framework-contract;framework-regression;messaging"
      "unit" STANDALONE)
    target_use_zlink_gtest_main(test_cpp_framework_request_call_allocations)
    if(UNIX AND NOT APPLE AND CMAKE_CXX_COMPILER_ID MATCHES "GNU|Clang")
      target_compile_definitions(test_cpp_framework_request_call_allocations PRIVATE
        ZLINK_TEST_COUNT_REPLY_NOTIFICATIONS)
      target_link_options(test_cpp_framework_request_call_allocations PRIVATE
        "-Wl,--wrap=_ZNSt18condition_variable10notify_allEv")
    endif()
    target_sources(test_cpp_framework_request_call_allocations PRIVATE
      tests/Zlink.Framework.UnitTests/test_cpp_framework_request_transport.cpp
      tests/Zlink.Framework.UnitTests/test_cpp_framework_request_transport_projection.cpp
      tests/support/allocation_counter.cpp)
    target_include_directories(test_cpp_framework_request_call_allocations PRIVATE
      ${ZLINK_FRAMEWORK_CPP_WIRE_DIR}/generated/cpp)
    foreach(_allocation_test IN ITEMS test_cpp_framework_receive_allocations test_cpp_framework_request_call_allocations)
      target_sources(${_allocation_test} PRIVATE tests/support/native_call_counter.cpp)
      target_compile_definitions(${_allocation_test} PRIVATE ZLINK_TEST_COUNT_NATIVE_COPIES)
      if(CMAKE_SYSTEM_NAME STREQUAL "Linux" AND CMAKE_CXX_COMPILER_ID MATCHES "GNU|Clang" AND NOT ZLINK_FRAMEWORK_CPP_SHARED)
        foreach(_native_call IN LISTS ZLINK_FRAMEWORK_CPP_NATIVE_CALL_WRAPS)
          target_link_options(${_allocation_test} PRIVATE "-Wl,--wrap=${_native_call}")
        endforeach()
      endif()
    endforeach()
  endif()
  add_zlink_framework_test(
    test_cpp_framework_request_snapshots
    tests/Zlink.Framework.UnitTests/test_cpp_framework_request_snapshots.cpp
    "framework-unit;framework-contract;framework-regression;messaging"
    "unit" COUNT_ALLOCATIONS)
  target_use_zlink_gtest_main(test_cpp_framework_request_snapshots)
  target_include_directories(test_cpp_framework_request_snapshots PRIVATE
    ${ZLINK_FRAMEWORK_CPP_WIRE_DIR}/generated/cpp)
  add_zlink_framework_test(
    test_cpp_framework_ambient_scope_cost
    tests/Zlink.Framework.UnitTests/test_cpp_framework_ambient_scope_cost.cpp
    "framework-unit;framework-contract;framework-regression;messaging"
    "unit" COUNT_ALLOCATIONS)
  add_zlink_framework_test(
    test_cpp_framework_send_allocations
    tests/Zlink.Framework.UnitTests/test_cpp_framework_send_allocations.cpp
    "framework-unit;framework-regression;messaging" STANDALONE)
  target_use_zlink_gtest_main(test_cpp_framework_send_allocations)
  target_sources(test_cpp_framework_send_allocations PRIVATE
    tests/support/allocation_counter.cpp)
  target_include_directories(test_cpp_framework_send_allocations PRIVATE
    ${ZLINK_FRAMEWORK_CPP_WIRE_DIR}/generated/cpp)
  if(CMAKE_SYSTEM_NAME STREQUAL "Linux" AND CMAKE_CXX_COMPILER_ID STREQUAL "GNU")
    target_compile_definitions(test_cpp_framework_send_allocations PRIVATE
      "$<$<CONFIG:Debug>:ZLINK_FRAMEWORK_TEST_TASK_ALLOCATION_STACKS>")
    target_link_options(test_cpp_framework_send_allocations PRIVATE
      "LINKER:--wrap=pthread_mutex_lock"
      "LINKER:--wrap=_ZNSt18condition_variable10notify_allEv"
      "LINKER:--wrap=_ZNSt18condition_variable10notify_oneEv")
  endif()
  add_zlink_framework_test(
    test_cpp_framework_request_observer_lifetime
    tests/Zlink.Framework.UnitTests/test_cpp_framework_request_observer_lifetime.cpp
    "framework-unit;framework-regression;messaging" "unit" COUNT_ALLOCATIONS)
  target_include_directories(test_cpp_framework_request_observer_lifetime PRIVATE
    ${ZLINK_FRAMEWORK_CPP_WIRE_DIR}/generated/cpp)
  zlink_framework_cpp_add_boost_headers(test_cpp_framework_request_observer_lifetime)
  set(ZLINK_FRAMEWORK_CPP_REQUEST_OBSERVER_BASELINE_ARCHIVE "" CACHE FILEPATH
    "Exact PIC Framework archive for the request observer allocation comparison")
  if(ZLINK_FRAMEWORK_CPP_REQUEST_OBSERVER_BASELINE_ARCHIVE AND UNIX AND NOT APPLE)
    get_target_property(_observer_link_dependencies zlink_framework LINK_LIBRARIES)
    foreach(_observer_version baseline current)
      set(_observer_target request_observer_${_observer_version})
      add_library(${_observer_target} MODULE EXCLUDE_FROM_ALL
        tests/Zlink.Framework.UnitTests/test_cpp_framework_request_observer_lifetime.cpp
        tests/support/allocation_counter.cpp)
      target_compile_features(${_observer_target} PRIVATE cxx_std_20)
      target_compile_definitions(${_observer_target} PRIVATE ZLINK_REQUEST_OBSERVER_DSO)
      target_compile_options(${_observer_target} PRIVATE -fvisibility=hidden)
      target_include_directories(${_observer_target} PRIVATE
        ${ZLINK_FRAMEWORK_CPP_DIR}/framework/include
        ${ZLINK_FRAMEWORK_CPP_DIR}/framework/src
        ${ZLINK_FRAMEWORK_CPP_DIR}/common/include
        ${ZLINK_FRAMEWORK_CPP_DIR}/tests/support
        ${ZLINK_FRAMEWORK_CPP_WIRE_DIR}/generated/cpp)
      zlink_framework_cpp_add_boost_headers(${_observer_target})
      if(_observer_version STREQUAL "baseline")
        set(_observer_archive "${ZLINK_FRAMEWORK_CPP_REQUEST_OBSERVER_BASELINE_ARCHIVE}")
      else()
        set(_observer_archive "$<TARGET_FILE:zlink_framework>")
        add_dependencies(${_observer_target} zlink_framework)
      endif()
      target_link_libraries(${_observer_target} PRIVATE
        -Wl,--whole-archive "${_observer_archive}" -Wl,--no-whole-archive
        ${_observer_link_dependencies})
      # The executable-only version script would also hide the fixture entry.
      set_property(TARGET ${_observer_target} PROPERTY LINK_OPTIONS
        -Wl,-Bsymbolic -Wl,--exclude-libs,ALL)
    endforeach()
  endif()
  add_zlink_framework_test(
    test_cpp_framework_owner_inventory
    tests/Zlink.Framework.UnitTests/test_cpp_framework_owner_inventory.cpp
    "framework-unit;framework-regression;messaging" COUNT_ALLOCATIONS)
  target_use_zlink_gtest_main(test_cpp_framework_owner_inventory)
  target_include_directories(test_cpp_framework_owner_inventory PRIVATE
    ${ZLINK_FRAMEWORK_CPP_WIRE_DIR}/generated/cpp)
  add_zlink_framework_test(
    test_cpp_framework_messaging
    tests/Zlink.Framework.UnitTests/test_cpp_framework_messaging.cpp
    "framework-unit;framework-regression;messaging")
  target_include_directories(test_cpp_framework_messaging PRIVATE
    ${ZLINK_FRAMEWORK_CPP_WIRE_DIR}/generated/cpp)
  zlink_framework_cpp_add_test_program(test_cpp_framework_channel_header_golden
    tests/Zlink.Framework.UnitTests/test_cpp_framework_channel_header_golden.cpp)
  target_include_directories(test_cpp_framework_channel_header_golden PRIVATE
    ${ZLINK_FRAMEWORK_CPP_DIR}/framework/include
    ${ZLINK_FRAMEWORK_CPP_DIR}/framework/src)
  target_link_libraries(test_cpp_framework_channel_header_golden PRIVATE
    zlink::framework nlohmann_json::nlohmann_json)
  zlink_framework_cpp_add_test(
    NAME test_cpp_framework_channel_header_golden
    COMMAND test_cpp_framework_channel_header_golden
    LABELS "framework-unit;protocol;messaging"
    TIMEOUT 30)
  zlink_framework_cpp_add_test_program(test_cpp_framework_gtest_harness
    tests/Zlink.Framework.UnitTests/test_cpp_framework_gtest_harness.cpp)
  zlink_framework_cpp_add_test_program(test_cpp_framework_route_payload_ownership COUNT_ALLOCATIONS
    tests/Zlink.Framework.UnitTests/test_cpp_framework_route_payload_ownership.cpp
    tests/Zlink.Framework.UnitTests/test_cpp_framework_route_payload_relay.cpp)
  target_use_zlink_gtest_main(test_cpp_framework_route_payload_ownership)
  target_link_libraries(test_cpp_framework_route_payload_ownership PRIVATE zlink::framework)
  target_include_directories(test_cpp_framework_route_payload_ownership PRIVATE
    framework/src ${ZLINK_FRAMEWORK_CPP_WIRE_DIR}/generated/cpp
    ${CMAKE_CURRENT_BINARY_DIR})
  add_dependencies(test_cpp_framework_route_payload_ownership
    zlink_framework_channel_header_proto)
  zlink_framework_cpp_add_test(
    NAME test_cpp_framework_route_payload_ownership
    COMMAND test_cpp_framework_route_payload_ownership
    LABELS "framework-unit;framework-regression;messaging"
    TIMEOUT 30)
  foreach(bound_session_case
      SpotBoundSessionRejectsUnreliablePushAtSubmission
      ReliableBoundSessionSinkRejectsUnreliablePushAtSubmission
      NativeBoundSessionWithoutRouteIsUnavailableAtSubmission
      BoundSessionUnreliablePushLosingRouteAfterAdmissionIsUnavailable)
    zlink_framework_cpp_add_test(
      NAME test_cpp_framework_${bound_session_case}
      COMMAND test_cpp_framework_route_payload_ownership
        --gtest_filter=RoutePayloadOwnership.${bound_session_case}
      LABELS "framework-unit;framework-regression;messaging"
      TIMEOUT 30)
  endforeach()
  target_use_zlink_gtest_main(test_cpp_framework_gtest_harness)
  target_link_libraries(test_cpp_framework_gtest_harness PRIVATE
    zlink::framework)
  zlink_framework_cpp_add_test(
    NAME test_cpp_framework_gtest_harness
    COMMAND test_cpp_framework_gtest_harness
    LABELS "framework-unit;framework-regression;gtest"
    TIMEOUT 30)
  zlink_framework_cpp_add_test(
    NAME test_cpp_framework_test_program_selection
    COMMAND ${CMAKE_COMMAND}
      -DZLINK_TEST_PROGRAM_FILE=$<TARGET_FILE:zlink_cpp_framework_tests>
      -P ${CMAKE_CURRENT_LIST_DIR}/tests/Zlink.Framework.ContractTests/verify_test_program_selection.cmake
    LABELS "framework-contract;framework-tooling;gtest"
    TIMEOUT 60)
  add_executable(test_cpp_framework_redis_blob_bound
    tests/Zlink.Framework.UnitTests/test_cpp_framework_redis_blob_bound.cpp
    extensions/framework-locations-redis/src/redis.cpp)
  zlink_enable_coverage(test_cpp_framework_redis_blob_bound)
  target_compile_features(test_cpp_framework_redis_blob_bound PRIVATE cxx_std_20)
  target_compile_definitions(test_cpp_framework_redis_blob_bound PRIVATE
    ZLINK_FRAMEWORK_LOCATIONS_REDIS_HAS_ASYNC_CLIENT=1)
  target_include_directories(test_cpp_framework_redis_blob_bound BEFORE PRIVATE
    ${ZLINK_FRAMEWORK_CPP_DIR}/tests/support/fake_redis
    ${ZLINK_FRAMEWORK_CPP_DIR}/framework/src
    ${ZLINK_FRAMEWORK_CPP_DIR}/extensions/framework-locations-redis/include)
  target_use_zlink_gtest_main(test_cpp_framework_redis_blob_bound)
  target_link_libraries(test_cpp_framework_redis_blob_bound PRIVATE
    zlink::framework)
  zlink_framework_cpp_add_test(
    NAME test_cpp_framework_redis_blob_bound
    COMMAND test_cpp_framework_redis_blob_bound
    LABELS "framework-unit;framework-regression;framework-location;redis"
    TIMEOUT 30)
  if(TARGET redis++::redis++ OR TARGET redis++::redis++_static)
    add_executable(test_cpp_framework_locations_redis
      tests/Zlink.Framework.UnitTests/test_cpp_framework_locations_redis.cpp
      tests/Zlink.Framework.UnitTests/test_cpp_provider_spi_redis.cpp
      tests/Zlink.Framework.UnitTests/test_cpp_framework_redis_aggregate_inventory_matrix.cpp
      tests/Zlink.Framework.UnitTests/test_cpp_framework_entry_spot_store_parity.cpp)
    zlink_enable_coverage(test_cpp_framework_locations_redis)
    target_compile_definitions(test_cpp_framework_locations_redis PRIVATE
      ZLINK_FRAMEWORK_LOCATIONS_REDIS_HAS_ASYNC_CLIENT=1)
    target_use_zlink_gtest_main(test_cpp_framework_locations_redis)
    target_link_libraries(test_cpp_framework_locations_redis PRIVATE
      zlink::framework_locations_redis)
    target_include_directories(test_cpp_framework_locations_redis PRIVATE
      ${ZLINK_FRAMEWORK_CPP_DIR}/framework/src
      ${ZLINK_FRAMEWORK_CPP_WIRE_DIR}/generated/cpp)
    zlink_framework_cpp_add_boost_headers(test_cpp_framework_locations_redis)
    zlink_framework_cpp_add_asio_system_libraries(test_cpp_framework_locations_redis)
    if(TARGET redis++::redis++)
      target_link_libraries(test_cpp_framework_locations_redis PRIVATE redis++::redis++)
    else()
      target_link_libraries(test_cpp_framework_locations_redis PRIVATE redis++::redis++_static)
    endif()
    zlink_framework_cpp_add_test(
      NAME test_cpp_framework_locations_redis
      COMMAND test_cpp_framework_locations_redis
      LABELS "framework-extension;framework-location;redis"
      TIER integration
      TIMEOUT 30)
  endif()
  if(ZLINK_FRAMEWORK_CPP_WITH_ETCD)
    add_executable(test_cpp_framework_locations_etcd
      extensions/framework-locations-etcd/tests/test_etcd.cpp
      extensions/framework-locations-etcd/tests/test_etcd_spi.cpp
      extensions/framework-locations-etcd/tests/test_etcd_counters.cpp
      ${ZLINK_ETCD_GENERATED_HEADERS})
    zlink_framework_cpp_add_boost_headers(test_cpp_framework_locations_etcd)
    zlink_framework_cpp_add_asio_system_libraries(test_cpp_framework_locations_etcd)
    zlink_enable_coverage(test_cpp_framework_locations_etcd)
    target_use_zlink_gtest_main(test_cpp_framework_locations_etcd)
    target_link_libraries(test_cpp_framework_locations_etcd PRIVATE
      zlink::framework zlink::framework_locations_etcd gRPC::grpc++ protobuf::libprotobuf nlohmann_json::nlohmann_json)
    target_include_directories(test_cpp_framework_locations_etcd PRIVATE
      "${ZLINK_ETCD_GENERATED_DIR}"
      "${ZLINK_FRAMEWORK_CPP_WIRE_DIR}/generated/cpp"
      "${ZLINK_FRAMEWORK_CPP_DIR}/extensions/framework-locations-etcd/src"
      "${ZLINK_FRAMEWORK_CPP_DIR}/framework/src")
    zlink_framework_cpp_add_test(
      NAME test_cpp_framework_locations_etcd
      COMMAND test_cpp_framework_locations_etcd --gtest_filter=-EtcdLive.*
      LABELS "framework-unit;framework-location"
      TIER unit
      TIMEOUT 300)
    zlink_framework_cpp_add_test(
      NAME test_cpp_framework_locations_etcd_live
      COMMAND test_cpp_framework_locations_etcd --gtest_filter=EtcdLive.*
      LABELS "framework-extension;framework-location"
      TIER integration
      TIMEOUT 120)
  endif()
  if(ZLINK_FRAMEWORK_CPP_WITH_POSTGRESQL)
    add_executable(test_cpp_framework_locations_postgresql
      extensions/framework-locations-postgresql/tests/test_postgresql.cpp
      extensions/framework-locations-postgresql/tests/test_postgresql_failover.cpp)
    target_include_directories(test_cpp_framework_locations_postgresql PRIVATE
      extensions/framework-locations-postgresql/src framework/src)
    zlink_framework_cpp_add_boost_headers(test_cpp_framework_locations_postgresql)
    zlink_framework_cpp_add_asio_system_libraries(test_cpp_framework_locations_postgresql)
    if(ZLINK_FRAMEWORK_CPP_TEST_PROBES)
      target_compile_definitions(zlink_framework_locations_postgresql PRIVATE ZLINK_FRAMEWORK_CPP_TEST_PROBES)
      target_compile_definitions(test_cpp_framework_locations_postgresql PRIVATE ZLINK_FRAMEWORK_CPP_TEST_PROBES)
    endif()
    zlink_enable_coverage(test_cpp_framework_locations_postgresql)
    target_use_zlink_gtest_main(test_cpp_framework_locations_postgresql)
    target_link_libraries(test_cpp_framework_locations_postgresql PRIVATE
      zlink::framework_locations_postgresql PostgreSQL::PostgreSQL)
    zlink_framework_cpp_add_test(
      NAME test_cpp_framework_locations_postgresql
      COMMAND test_cpp_framework_locations_postgresql
      LABELS "framework-extension;framework-location"
      TIER integration
      TIMEOUT 120)
  endif()
  zlink_framework_cpp_add_test_program(test_cpp_provider_spi_in_memory
    tests/Zlink.Framework.UnitTests/test_cpp_provider_spi_in_memory.cpp)
  target_use_zlink_gtest_main(test_cpp_provider_spi_in_memory)
  set_property(TARGET test_cpp_provider_spi_in_memory PROPERTY
    ZLINK_TEST_CASE_FILES provider_spi_contract.hpp)
  target_link_libraries(test_cpp_provider_spi_in_memory PRIVATE zlink::framework)
  target_include_directories(test_cpp_provider_spi_in_memory PRIVATE framework/src)
  zlink_framework_cpp_add_boost_headers(test_cpp_provider_spi_in_memory)
  zlink_framework_cpp_add_test(
    NAME test_cpp_provider_spi_in_memory
    COMMAND test_cpp_provider_spi_in_memory
    LABELS "framework-unit;framework-contract;framework-location"
    TIER unit
    TIMEOUT 30)

  add_executable(test_cpp_framework_location_store_counters
    tests/Zlink.Framework.UnitTests/test_cpp_framework_location_store_counters.cpp)
  target_use_zlink_gtest_main(test_cpp_framework_location_store_counters)
  target_link_libraries(test_cpp_framework_location_store_counters PRIVATE zlink::framework)
  target_include_directories(test_cpp_framework_location_store_counters PRIVATE framework/src
    ${ZLINK_FRAMEWORK_CPP_WIRE_DIR}/generated/cpp)
  zlink_framework_cpp_add_boost_headers(test_cpp_framework_location_store_counters)
  zlink_framework_cpp_add_test(
    NAME test_cpp_framework_location_store_counters
    COMMAND test_cpp_framework_location_store_counters --gtest_filter=InMemory/*
    LABELS "framework-unit;framework-location"
    TIMEOUT 30)
  if(ZLINK_FRAMEWORK_CPP_WITH_POSTGRESQL)
    target_link_libraries(test_cpp_framework_location_store_counters PRIVATE
      zlink::framework_locations_postgresql PostgreSQL::PostgreSQL)
    target_compile_definitions(test_cpp_framework_location_store_counters PRIVATE
      ZLINK_TEST_LOCATION_COUNTERS_POSTGRESQL)
    zlink_framework_cpp_add_test(
      NAME test_cpp_framework_location_store_counters_postgresql
      COMMAND test_cpp_framework_location_store_counters --gtest_filter=PostgreSQL/*AuthorityIsolation*
      LABELS "framework-extension;framework-location"
      TIER integration
      TIMEOUT 30)
  endif()
  if(_zlink_framework_redis_target)
    target_link_libraries(test_cpp_framework_location_store_counters PRIVATE
      zlink::framework_locations_redis ${_zlink_framework_redis_target})
    target_compile_definitions(test_cpp_framework_location_store_counters PRIVATE
      ZLINK_FRAMEWORK_LOCATIONS_REDIS_HAS_ASYNC_CLIENT=1)
    zlink_framework_cpp_add_test(
      NAME test_cpp_framework_location_store_counters_redis
      COMMAND test_cpp_framework_location_store_counters --gtest_filter=Redis/*
      LABELS "framework-extension;framework-location;redis"
      TIER integration
      TIMEOUT 30)
  endif()
  if(ZLINK_FRAMEWORK_CPP_WITH_ETCD)
    target_link_libraries(test_cpp_framework_location_store_counters PRIVATE
      zlink::framework_locations_etcd)
    target_compile_definitions(test_cpp_framework_location_store_counters PRIVATE
      ZLINK_TEST_LOCATION_COUNTERS_ETCD)
    zlink_framework_cpp_add_test(
      NAME test_cpp_framework_location_store_counters_etcd
      COMMAND test_cpp_framework_location_store_counters --gtest_filter=Etcd/*
      LABELS "framework-extension;framework-location"
      TIER integration
      TIMEOUT 60)
  endif()
  # TEST_PROBES forces INSTALL_FRAMEWORK=OFF, so that build has no package to consume.
  if(NOT ZLINK_FRAMEWORK_CPP_TEST_PROBES)
    set(_zlink_framework_static_archives
      "$<TARGET_FILE_NAME:zlink_framework>;$<TARGET_FILE_NAME:zlink_framework_provider_abstractions>;$<TARGET_FILE_NAME:zlink_http_client>;$<TARGET_FILE_NAME:zlink_framework_locations_redis>;$<TARGET_FILE_NAME:zlink_stream_connector>")
    if(ZLINK_FRAMEWORK_CPP_WITH_ETCD)
      list(APPEND _zlink_framework_static_archives "$<TARGET_FILE_NAME:zlink_framework_locations_etcd>")
    endif()
    if(ZLINK_FRAMEWORK_CPP_WITH_POSTGRESQL)
      list(APPEND _zlink_framework_static_archives "$<TARGET_FILE_NAME:zlink_framework_locations_postgresql>")
    endif()
    if(TARGET zlink::udp_issuer)
      set(_zlink_framework_exports_udp_issuer ON)
    else()
      set(_zlink_framework_exports_udp_issuer OFF)
    endif()
    zlink_framework_cpp_add_test(
      NAME test_cpp_framework_install_consumer
      COMMAND ${CMAKE_COMMAND}
        -DZLINK_FRAMEWORK_CPP_BUILD_DIR=${CMAKE_CURRENT_BINARY_DIR}
        -DZLINK_FRAMEWORK_CPP_INSTALL_PREFIX=${CMAKE_CURRENT_BINARY_DIR}/package-consumer-install
        -DZLINK_FRAMEWORK_CPP_CONFIGURATION=${ZLINK_FRAMEWORK_CPP_TEST_CONFIGURATION}
        -DZLINK_FRAMEWORK_CPP_IS_MULTI_CONFIG=${ZLINK_FRAMEWORK_CPP_TEST_IS_MULTI_CONFIG}
        "-DZLINK_FRAMEWORK_CPP_DEPENDENCY_PREFIX_PATH=${ZLINK_FRAMEWORK_CPP_PACKAGE_DEPENDENCY_PREFIX_PATH}"
        -DZLINK_FRAMEWORK_CPP_EXPECT_REDIS_PLUS_PLUS=${ZLINK_FRAMEWORK_REDIS_EXPORTS_REDIS_PLUS_PLUS}
        -DZLINK_FRAMEWORK_CPP_EXPECT_LIBUV=${ZLINK_FRAMEWORK_REDIS_EXPORTS_LIBUV}
        -DZLINK_FRAMEWORK_CPP_EXPECT_ETCD=${ZLINK_FRAMEWORK_CPP_WITH_ETCD}
        -DZLINK_FRAMEWORK_CPP_EXPECT_UDP_ISSUER=${_zlink_framework_exports_udp_issuer}
        -DZLINK_FRAMEWORK_CPP_HIDES_STATIC_ARCHIVES=${ZLINK_FRAMEWORK_CPP_HIDES_STATIC_ARCHIVES}
        "-DZLINK_FRAMEWORK_CPP_STATIC_ARCHIVES=${_zlink_framework_static_archives}"
        -DZLINK_FRAMEWORK_CPP_STATIC_ARCHIVE_TOOLS_DIR=${ZLINK_STATIC_ARCHIVE_TOOLS_DIR}
        -DZLINK_FRAMEWORK_CPP_SHARED_SYMBOLS_MAP=${CMAKE_CURRENT_LIST_DIR}/cmake/zlink-framework-shared-symbols.map
        -DZLINK_FRAMEWORK_CPP_NM=${CMAKE_NM}
        -DZLINK_FRAMEWORK_CPP_BOOST_INCLUDE_DIR=${ZLINK_FRAMEWORK_CPP_BOOST_INCLUDE_DIR}
        -P
        ${CMAKE_CURRENT_LIST_DIR}/tests/Zlink.Framework.PackageTests/install_consumer.cmake
      LABELS "framework-package;framework-regression;connector-package"
      TIER integration
      TIMEOUT 120)
  endif()
  if(TARGET zlink_unreal_stream_connector)
    set(ZLINK_FRAMEWORK_CPP_STREAM_PACKAGE_EXPECTED_PATH_ARGS
      -DZLINK_FRAMEWORK_CPP_UNREAL_LIBRARY_PATH=${CMAKE_INSTALL_LIBDIR}/$<TARGET_FILE_NAME:zlink_unreal_stream_connector>
      -DZLINK_FRAMEWORK_CPP_STREAM_LIBRARY_PATH=${CMAKE_INSTALL_LIBDIR}/$<TARGET_FILE_NAME:zlink_stream_connector>
      -DZLINK_FRAMEWORK_CPP_BINDING_LIBRARY_PATH=${CMAKE_INSTALL_LIBDIR}/$<TARGET_FILE_NAME:zlink::cpp>
      -DZLINK_FRAMEWORK_CPP_FRAMEWORK_LIBRARY_PATH=${CMAKE_INSTALL_LIBDIR}/$<TARGET_FILE_NAME:zlink_framework>
      -DZLINK_FRAMEWORK_CPP_HTTP_CLIENT_LIBRARY_PATH=${CMAKE_INSTALL_LIBDIR}/$<TARGET_FILE_NAME:zlink_http_client>)
    if(WIN32)
      list(APPEND ZLINK_FRAMEWORK_CPP_STREAM_PACKAGE_EXPECTED_PATH_ARGS
        -DZLINK_FRAMEWORK_CPP_CORE_RUNTIME_PATH=${CMAKE_INSTALL_BINDIR}/$<TARGET_FILE_NAME:libzlink>
        -DZLINK_FRAMEWORK_CPP_CORE_LINK_LIBRARY_PATH=${CMAKE_INSTALL_LIBDIR}/$<TARGET_LINKER_FILE_NAME:libzlink>)
    else()
      list(APPEND ZLINK_FRAMEWORK_CPP_STREAM_PACKAGE_EXPECTED_PATH_ARGS
        -DZLINK_FRAMEWORK_CPP_CORE_RUNTIME_PATH=${CMAKE_INSTALL_LIBDIR}/$<TARGET_FILE_NAME:libzlink>)
    endif()
    zlink_framework_cpp_add_test(
      NAME test_cpp_stream_connector_install_consumer
      COMMAND ${CMAKE_COMMAND}
        -DZLINK_FRAMEWORK_CPP_BUILD_DIR=${CMAKE_CURRENT_BINARY_DIR}
        -DZLINK_FRAMEWORK_CPP_CONFIGURATION=${ZLINK_FRAMEWORK_CPP_TEST_CONFIGURATION}
        -DZLINK_FRAMEWORK_CPP_IS_MULTI_CONFIG=${ZLINK_FRAMEWORK_CPP_TEST_IS_MULTI_CONFIG}
        ${ZLINK_FRAMEWORK_CPP_STREAM_PACKAGE_EXPECTED_PATH_ARGS}
        "-DZLINK_FRAMEWORK_CPP_DEPENDENCY_PREFIX_PATH=${ZLINK_FRAMEWORK_CPP_PACKAGE_DEPENDENCY_PREFIX_PATH}"
        -DZLINK_FRAMEWORK_CPP_LOCAL_ZLINK_CORE_PREFIX=${ZLINK_FRAMEWORK_CPP_LOCAL_ZLINK_CORE_PREFIX}
        -P
        ${CMAKE_CURRENT_LIST_DIR}/tests/Zlink.Framework.PackageTests/stream_connector_consumer.cmake
      LABELS "connector-package;connector-regression"
      TIER integration
      TIMEOUT 120
      PROPERTIES
        RESOURCE_LOCK zlink_cpp_package)
  endif()
  add_zlink_connector_test(
    test_cpp_stream_heartbeat_disabled
    tests/Systems.Zlink.Stream.Connector.Tests/test_cpp_stream_heartbeat_disabled.cpp
    "connector-unit;connector-contract;stream;liveness"
    contract)
  add_zlink_connector_test(
    test_cpp_stream_connector_websocket_endpoint
    tests/Systems.Zlink.Stream.Connector.Tests/test_cpp_stream_connector_websocket_endpoint.cpp
    "connector-unit;connector-transport"
    unit)
  add_zlink_connector_test(
    test_cpp_stream_connector
    tests/Systems.Zlink.Stream.Connector.Tests/test_cpp_stream_connector_main.cpp
    "connector-unit;connector-integration;connector-e2e;connector-contract;connector-protocol;connector-transport;connector-typed;connector-coroutine;connector-dispatch;connector-timeout"
    contract)
  target_sources(test_cpp_stream_connector PRIVATE
    tests/Systems.Zlink.Stream.Connector.Tests/test_cpp_stream_connector_actor_binding.cpp
    tests/Systems.Zlink.Stream.Connector.Tests/test_cpp_stream_connector_connection_lifecycle.cpp
    tests/Systems.Zlink.Stream.Connector.Tests/test_cpp_stream_connector_coroutine_completion.cpp
    tests/Systems.Zlink.Stream.Connector.Tests/test_cpp_stream_connector_heartbeat.cpp
    tests/Systems.Zlink.Stream.Connector.Tests/test_cpp_stream_connector_inbound_codec.cpp
    tests/Systems.Zlink.Stream.Connector.Tests/test_cpp_stream_connector_inbound_framing.cpp
    tests/Systems.Zlink.Stream.Connector.Tests/test_cpp_stream_connector_login_admission.cpp
    tests/Systems.Zlink.Stream.Connector.Tests/test_cpp_stream_connector_payload_codecs.cpp
    tests/Systems.Zlink.Stream.Connector.Tests/test_cpp_stream_connector_receive_waits.cpp
    tests/Systems.Zlink.Stream.Connector.Tests/test_cpp_stream_connector_reconnect.cpp
    tests/Systems.Zlink.Stream.Connector.Tests/test_cpp_stream_connector_request_completion.cpp
    tests/Systems.Zlink.Stream.Connector.Tests/test_cpp_stream_connector_secure_transport.cpp
    tests/Systems.Zlink.Stream.Connector.Tests/test_cpp_stream_connector_subscriptions.cpp
    tests/Systems.Zlink.Stream.Connector.Tests/test_cpp_stream_connector_typed_messaging.cpp
    tests/Systems.Zlink.Stream.Connector.Tests/test_cpp_stream_connector_wire_headers.cpp
    tests/Systems.Zlink.Stream.Connector.Tests/test_cpp_stream_connector_write_order.cpp)
  target_link_libraries(test_cpp_stream_connector PRIVATE nlohmann_json::nlohmann_json)
  zlink_framework_cpp_add_test(
    NAME test_cpp_stream_connector_login_admission
    COMMAND test_cpp_stream_connector login-admission
    LABELS "connector-unit;connector-contract;stream;admission"
    TIER contract
    TIMEOUT 30)
  add_zlink_connector_test(
    test_cpp_stream_connector_admission_queue
    tests/Systems.Zlink.Stream.Connector.Tests/test_cpp_stream_connector_admission_queue.cpp
    "connector-unit;connector-contract;stream;admission"
    contract)
  target_link_libraries(test_cpp_stream_connector_admission_queue PRIVATE zlink::cpp)
  add_zlink_connector_test(
    test_cpp_stream_connector_request_allocations
    tests/Systems.Zlink.Stream.Connector.Tests/test_cpp_stream_connector_request_allocations.cpp
    "connector-unit;connector-regression"
    unit)
  target_sources(test_cpp_stream_connector_request_allocations PRIVATE
    tests/support/allocation_counter.cpp)
  target_link_libraries(test_cpp_stream_connector_request_allocations PRIVATE zlink::cpp)
  add_zlink_connector_test(
    test_cpp_stream_revision
    tests/Systems.Zlink.Stream.Connector.Tests/test_cpp_stream_revision.cpp
    "connector-unit;connector-contract;connector-timeout;connector-protocol"
    contract)
  foreach(_codec_case reentrant order close reconnect)
    zlink_framework_cpp_add_test(
      NAME test_cpp_stream_codec_${_codec_case}
      COMMAND test_cpp_stream_connector codec-${_codec_case}
      LABELS "connector-unit;connector-contract;connector-regression"
      TIER unit
      TIMEOUT 10)
  endforeach()
  add_executable(test_cpp_stream_connector_no_exceptions
    tests/Systems.Zlink.Stream.Connector.Tests/test_cpp_stream_connector_no_exceptions.cpp)
  target_compile_features(test_cpp_stream_connector_no_exceptions PRIVATE cxx_std_20)
  target_link_libraries(test_cpp_stream_connector_no_exceptions PRIVATE
    zlink::stream_connector_codecs protobuf::libprotobuf)
  if(MSVC)
    target_compile_options(test_cpp_stream_connector_no_exceptions PRIVATE /EHs-c- /D_HAS_EXCEPTIONS=0)
  else()
    target_compile_options(test_cpp_stream_connector_no_exceptions PRIVATE -fno-exceptions)
  endif()
  zlink_framework_cpp_add_test(
    NAME test_cpp_stream_connector_no_exceptions
    COMMAND test_cpp_stream_connector_no_exceptions
    LABELS "connector-unit;connector-contract"
    TIER unit
    TIMEOUT 30)
  if(WIN32)
    add_zlink_connector_test(
      test_cpp_stream_connector_process_exit
      tests/Systems.Zlink.Stream.Connector.Tests/test_cpp_stream_connector_process_exit.cpp
      "connector-unit;connector-regression"
      contract)
    target_link_libraries(test_cpp_stream_connector_process_exit PRIVATE ws2_32)
  endif()
  # These tests each create a high-thread-count local runtime.  Serialise the
  # pair so CTest does not exercise their process-level resource usage as if it
  # were a product concurrency contract.
  set_tests_properties(test_cpp_stream_connector PROPERTIES
    RESOURCE_LOCK zlink_cpp_heavy_runtime)
  target_link_libraries(test_cpp_stream_connector PRIVATE
    zlink::cpp
    zlink::stream_connector_codecs
    zlink::stream_e2e_client)
  if(ZLINK_HTTP_CLIENT_TEST_WITH_OPENSSL)
    set_property(SOURCE
      tests/Systems.Zlink.Stream.Connector.Tests/test_cpp_stream_connector_inbound_framing.cpp
      tests/Systems.Zlink.Stream.Connector.Tests/test_cpp_stream_connector_secure_transport.cpp
      APPEND PROPERTY COMPILE_DEFINITIONS
      ZLINK_STREAM_CONNECTOR_TEST_WITH_OPENSSL)
    target_link_libraries(test_cpp_stream_connector PRIVATE
      OpenSSL::SSL
      OpenSSL::Crypto)
  endif()
  if(ZLINK_FRAMEWORK_CPP_BUILD_SAMPLES)
    add_executable(sample_stream_connector_core_client
      connector/core/samples/core_client_smoke.cpp)
    target_link_libraries(sample_stream_connector_core_client PRIVATE
      zlink::stream_connector)
    zlink_framework_cpp_add_test(
      NAME sample_stream_connector_core_client
      COMMAND sample_stream_connector_core_client
      LABELS "connector-e2e;connector-contract"
      TIER e2e
      TIMEOUT 30
      PROPERTIES
        RESOURCE_LOCK zlink_cpp_heavy_runtime)

    add_executable(sample_stream_e2e_client
      connector/e2e-client/samples/e2e_client_smoke.cpp)
    target_link_libraries(sample_stream_e2e_client PRIVATE
      zlink::stream_e2e_client)
    zlink_framework_cpp_add_test(
      NAME sample_stream_e2e_client
      COMMAND sample_stream_e2e_client
      LABELS "connector-e2e"
      TIMEOUT 30
      PROPERTIES
        RESOURCE_LOCK zlink_cpp_heavy_runtime)

  endif()

  add_executable(connector_perf_client
    connector/perf/connector_perf_client.cpp)
  target_include_directories(connector_perf_client PRIVATE
    ${ZLINK_FRAMEWORK_CPP_DIR}/connector/core/src)
  zlink_framework_cpp_add_boost_headers(connector_perf_client)
  target_link_libraries(connector_perf_client PRIVATE
    zlink::cpp
    zlink::stream_e2e_client)
  add_custom_target(connector_perf_smoke
    DEPENDS connector_perf_client)
  zlink_framework_cpp_add_test(
    NAME connector_perf_smoke
    COMMAND connector_perf_client
      --clients
      100
      --workers
      2
      --duration
      5s
      --warmup
      0s
      --request-timeout-ms
      100
      --loopback
      --report
      ${CMAKE_CURRENT_BINARY_DIR}/connector-perf-smoke.json
    LABELS "connector-perf-smoke;connector-perf-scale"
    TIER integration
    TIMEOUT 30)

  add_zlink_http_client_test(
    test_cpp_http_client
    http-client/tests/test_cpp_http_client.cpp
    "http-client-contract;http-client-unit;http-client-e2e;http-client-regression"
    integration)
  if(ZLINK_HTTP_CLIENT_TEST_WITH_OPENSSL)
    target_compile_definitions(test_cpp_http_client PRIVATE
      ZLINK_HTTP_CLIENT_TEST_WITH_OPENSSL)
    target_link_libraries(test_cpp_http_client PRIVATE
      OpenSSL::SSL
      OpenSSL::Crypto)
  endif()

  add_executable(test_unreal_stream_connector
    tests/Zlink.Unreal.Stream.Connector.Tests/test_unreal_stream_connector.cpp)
  target_link_zlink_test_harness(test_unreal_stream_connector)
  target_link_libraries(test_unreal_stream_connector PRIVATE
    zlink_unreal_stream_connector)
  zlink_framework_cpp_add_test(
    NAME test_unreal_stream_connector
    COMMAND test_unreal_stream_connector
    LABELS "connector-unreal-contract;connector-unreal-compile;connector-unreal-smoke"
    TIER integration
    TIMEOUT 30
    PROPERTIES
      RESOURCE_LOCK zlink_cpp_heavy_runtime)

  add_zlink_connector_test(
    test_unreal_adapter_push
    connector/engines/unreal/tests/test_unreal_stream_connector.cpp
    "connector-unreal-contract;connector-unreal-smoke"
    integration)
  target_link_libraries(test_unreal_adapter_push PRIVATE
    zlink_unreal_stream_connector
    zlink::cpp)

  if(ZLINK_STREAM_CONNECTOR_BUILD_GODOT)
    add_subdirectory(connector/engines/godot/tests)
  endif()
  if(ZLINK_STREAM_CONNECTOR_BUILD_AXMOL)
    add_subdirectory(connector/engines/axmol/tests)
  endif()

  set(ZLINK_UNREAL_PACKAGE_CONFIGURATION "${CMAKE_BUILD_TYPE}")
  if(NOT ZLINK_UNREAL_PACKAGE_CONFIGURATION)
    set(ZLINK_UNREAL_PACKAGE_CONFIGURATION Release)
  endif()
  zlink_framework_cpp_add_test(
    NAME test_unreal_stream_connector_package_contract
    COMMAND ${CMAKE_COMMAND}
      -DZLINK_UNREAL_BUILD_DIR=${CMAKE_CURRENT_BINARY_DIR}
      -DZLINK_UNREAL_OUTPUT_DIR=${CMAKE_CURRENT_BINARY_DIR}/unreal-package-contract
      -DZLINK_UNREAL_CONFIGURATION=${ZLINK_UNREAL_PACKAGE_CONFIGURATION}
      -P
      ${CMAKE_CURRENT_LIST_DIR}/connector/engines/unreal/Tools/package-third-party.cmake
    LABELS "connector-unreal-contract;connector-package"
    TIER integration
    TIMEOUT 120
    PROPERTIES
      RESOURCE_LOCK zlink_cpp_package)
endif()

if(ZLINK_FRAMEWORK_CPP_BUILD_CROSS_LANGUAGE)
  # Cross-language host (G6): the same role modes the peer languages' test
  # hosts expose, so every producer/consumer direction runs against the other
  # language's real package. It is part of the normal framework build; the
  # per-language scenario e2e apps above are opt-in.
  add_executable(zlink_cpp_cross_language_host
    cross-language/cross_language_host.cpp
    cross-language/actor_destroy_host.cpp)
  target_link_libraries(zlink_cpp_cross_language_host PRIVATE
    zlink::framework
    zlink::framework_locations_redis
    zlink::stream_e2e_client)
  if(ZLINK_FRAMEWORK_CPP_WITH_ETCD)
    target_link_libraries(zlink_cpp_cross_language_host PRIVATE
      zlink::framework_locations_etcd)
    target_compile_definitions(zlink_cpp_cross_language_host PRIVATE
      ZLINK_CROSS_LANG_WITH_ETCD=1)
  else()
    message(STATUS
      "zlink_cpp_cross_language_host built without etcd support; pass "
      "-DVCPKG_MANIFEST_FEATURES=etcd -DZLINK_FRAMEWORK_CPP_WITH_ETCD=ON "
      "(or --preset linux-ninja-cross-language-etcd) for etcd cross-language stages")
  endif()
  target_include_directories(zlink_cpp_cross_language_host PRIVATE
    ${ZLINK_FRAMEWORK_CPP_DIR}/framework/src
    ${ZLINK_FRAMEWORK_CPP_WIRE_DIR}/generated/cpp)
endif()

if(ZLINK_FRAMEWORK_CPP_BUILD_SAMPLES)
  set(ZLINK_FRAMEWORK_CPP_SAMPLE_NAMES
    Bingo TicTacToe DeliveryDispatch GameQuest ShoppingMall SupportChat ZoneWorld)
  foreach(sample_name IN LISTS ZLINK_FRAMEWORK_CPP_SAMPLE_NAMES)
    # Group each sample's targets under samples/<Sample> in the IDE tree
    # instead of one flat "samples" list.
    set(CMAKE_FOLDER "samples/${sample_name}")
    add_subdirectory(samples/${sample_name})
  endforeach()
  unset(CMAKE_FOLDER)

  function(add_zlink_framework_sample_runner sample_name labels timeout_seconds)
    math(EXPR timeout_seconds "${timeout_seconds} + ${_container_setup_budget}")
    if(WIN32)
      set(sample_runner_command
        powershell.exe -NoProfile -ExecutionPolicy Bypass -File
        "${ZLINK_FRAMEWORK_CPP_DIR}/samples/${sample_name}/run_sample.ps1")
    else()
      set(sample_runner_command
        bash "${ZLINK_FRAMEWORK_CPP_DIR}/samples/${sample_name}/run_sample.sh")
    endif()
    zlink_framework_cpp_add_test(
      NAME sample_smoke_sample_cpp_framework_${sample_name}
      COMMAND ${sample_runner_command}
      LABELS "${labels};framework-sample-smoke"
      TIER e2e
      TIMEOUT ${timeout_seconds}
      ENVIRONMENT "ZLINK_CPP_BUILD_DIR=${CMAKE_BINARY_DIR}"
      PROPERTIES
        RESOURCE_LOCK "zlink-cpp-sample-runtime")
  endfunction()

  add_zlink_framework_sample_runner(
    Bingo
    "framework-sample-bingo;framework-sample-api;framework-sample-play;framework-sample-session"
    180)
  add_zlink_framework_sample_runner(
    TicTacToe
    "framework-sample-tictactoe;framework-sample-api;framework-sample-play"
    180)
  add_zlink_framework_sample_runner(
    DeliveryDispatch
    "framework-sample-deliverydispatch;framework-sample-api;framework-sample-courier;framework-sample-dispatch;framework-sample-registry;framework-sample-session;framework-sample-tracking"
    420)
  add_zlink_framework_sample_runner(
    GameQuest
    "framework-sample-gamequest;framework-sample-api;framework-sample-mission"
    300)
  add_zlink_framework_sample_runner(
    ShoppingMall
    "framework-sample-shoppingmall;framework-sample-api;framework-sample-workflow"
    300)
  add_zlink_framework_sample_runner(
    SupportChat
    "framework-sample-supportchat;framework-sample-api;framework-sample-session;framework-sample-support"
    240)
  add_zlink_framework_sample_runner(
    ZoneWorld
    "framework-sample-zoneworld;framework-sample-gateway;framework-sample-zone-node;framework-sample-ops"
    420)
endif()

if(ZLINK_FRAMEWORK_CPP_BUILD_TESTS AND ZLINK_FRAMEWORK_CPP_ENABLE_COVERAGE)
  find_program(ZLINK_GCOV_EXECUTABLE gcov REQUIRED)
  get_property(ZLINK_FRAMEWORK_CPP_TESTS DIRECTORY PROPERTY TESTS)
  zlink_framework_cpp_add_test(
    NAME test_cpp_framework_coverage_threshold
    COMMAND ${CMAKE_COMMAND}
      -D
      ZLINK_FRAMEWORK_CPP_BUILD_DIR=${CMAKE_CURRENT_BINARY_DIR}
      -D
      ZLINK_FRAMEWORK_CPP_SOURCE_DIR=${CMAKE_CURRENT_LIST_DIR}
      -D
      ZLINK_FRAMEWORK_CPP_COVERAGE_THRESHOLD=${ZLINK_FRAMEWORK_CPP_COVERAGE_THRESHOLD}
      -D
      ZLINK_GCOV_EXECUTABLE=${ZLINK_GCOV_EXECUTABLE}
      -P
      ${CMAKE_CURRENT_LIST_DIR}/tests/Zlink.Framework.Coverage/coverage_threshold.cmake
    LABELS "framework-coverage;framework-regression"
    TIMEOUT 120
    PROPERTIES
      DEPENDS "${ZLINK_FRAMEWORK_CPP_TESTS}")
endif()

# Anything this build tree produces on Windows is started directly -- by a
# sample's own run_sample.ps1, by CTest, or by a debugger -- and the loader
# resolves the Core runtime next to the image or not at all. Make every target
# wait for the staged copy so a partial build (`--build --target <sample>`,
# which is exactly what a sample runner issues) stages it too, not only a full
# build of ALL.
if(TARGET zlink_framework_cpp_stage_native_runtime)
  set(ZLINK_FRAMEWORK_CPP_STAGED_DIRECTORIES "${CMAKE_CURRENT_SOURCE_DIR}")
  foreach(sample_name IN LISTS ZLINK_FRAMEWORK_CPP_SAMPLE_NAMES)
    list(APPEND ZLINK_FRAMEWORK_CPP_STAGED_DIRECTORIES
      "${CMAKE_CURRENT_SOURCE_DIR}/samples/${sample_name}")
  endforeach()
  foreach(staged_directory IN LISTS ZLINK_FRAMEWORK_CPP_STAGED_DIRECTORIES)
    get_property(staged_targets DIRECTORY "${staged_directory}"
      PROPERTY BUILDSYSTEM_TARGETS)
    foreach(staged_target IN LISTS staged_targets)
      if(NOT staged_target STREQUAL "zlink_framework_cpp_stage_native_runtime")
        add_dependencies(${staged_target} zlink_framework_cpp_stage_native_runtime)
      endif()
    endforeach()
  endforeach()
endif()

if(ZLINK_FRAMEWORK_CPP_BUILD_TESTS AND CMAKE_SYSTEM_NAME STREQUAL "Linux"
   AND CMAKE_CXX_COMPILER_ID STREQUAL "GNU")
  add_executable(test_cpp_framework_ready_task
    tests/Zlink.Framework.UnitTests/test_cpp_framework_ready_task.cpp
    tests/support/allocation_counter.cpp)
  target_compile_features(test_cpp_framework_ready_task PRIVATE cxx_std_20)
  target_compile_definitions(test_cpp_framework_ready_task PRIVATE
    "$<$<CONFIG:Debug>:ZLINK_FRAMEWORK_TEST_TASK_ALLOCATION_STACKS>")
  target_link_libraries(test_cpp_framework_ready_task PRIVATE
    zlink::framework_provider_abstractions Threads::Threads)
  target_link_options(test_cpp_framework_ready_task PRIVATE
    "LINKER:--wrap=pthread_mutex_lock"
    "LINKER:--wrap=_ZNSt18condition_variable10notify_allEv"
    "LINKER:--wrap=_ZNSt18condition_variable10notify_oneEv")
  zlink_framework_cpp_add_test(
    NAME test_cpp_framework_ready_task
    COMMAND test_cpp_framework_ready_task
    LABELS "framework-unit;framework-foundation;execution"
    TIMEOUT 30)
  foreach(mode IN ITEMS move share void mixed allocations concurrency)
    zlink_framework_cpp_add_test(
      NAME test_cpp_framework_ready_task_${mode}
      COMMAND test_cpp_framework_ready_task ${mode}
      LABELS "framework-unit;framework-foundation;execution"
      TIMEOUT 60)
  endforeach()
endif()

if(ZLINK_FRAMEWORK_CPP_BATCH_KB GREATER 0)
  zlink_framework_cpp_batch_targets()
endif()
