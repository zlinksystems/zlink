include("${CMAKE_CURRENT_LIST_DIR}/consumer_helpers.cmake")

if(NOT DEFINED ZLINK_FRAMEWORK_CPP_BUILD_DIR)
  message(FATAL_ERROR "ZLINK_FRAMEWORK_CPP_BUILD_DIR is required")
endif()
if(NOT DEFINED ZLINK_FRAMEWORK_CPP_INSTALL_PREFIX)
  message(FATAL_ERROR "ZLINK_FRAMEWORK_CPP_INSTALL_PREFIX is required")
endif()
if(NOT DEFINED ZLINK_FRAMEWORK_CPP_CONFIGURATION
    OR ZLINK_FRAMEWORK_CPP_CONFIGURATION STREQUAL "")
  message(FATAL_ERROR "ZLINK_FRAMEWORK_CPP_CONFIGURATION is required")
endif()
if(NOT DEFINED ZLINK_FRAMEWORK_CPP_IS_MULTI_CONFIG)
  message(FATAL_ERROR "ZLINK_FRAMEWORK_CPP_IS_MULTI_CONFIG is required")
endif()

string(RANDOM LENGTH 12 ALPHABET 0123456789abcdef consumer_run_id)
set(consumer_run_dir
  "${ZLINK_FRAMEWORK_CPP_BUILD_DIR}/package-consumer-runs/${consumer_run_id}")
set(consumer_install_prefix
  "${consumer_run_dir}/install")
set(consumer_source_dir
  "${consumer_run_dir}/src")
set(consumer_build_dir
  "${consumer_run_dir}/build")

file(MAKE_DIRECTORY "${consumer_run_dir}")
file(MAKE_DIRECTORY "${consumer_source_dir}")

execute_process(
  COMMAND "${CMAKE_COMMAND}" --install "${ZLINK_FRAMEWORK_CPP_BUILD_DIR}"
          --prefix "${consumer_install_prefix}"
          --config "${ZLINK_FRAMEWORK_CPP_CONFIGURATION}"
  RESULT_VARIABLE install_result)
if(NOT install_result EQUAL 0)
  message(FATAL_ERROR "C++ framework install failed")
endif()

set(framework_targets_file
  "${consumer_install_prefix}/lib/cmake/zlink_framework_cpp/zlink_framework_cppTargets.cmake")
set(connector_targets_file
  "${consumer_install_prefix}/lib/cmake/zlink_stream_connector_cpp/zlink_stream_connector_cppTargets.cmake")
set(framework_config_file
  "${consumer_install_prefix}/lib/cmake/zlink_framework_cpp/zlink_framework_cppConfig.cmake")
set(connector_config_file
  "${consumer_install_prefix}/lib/cmake/zlink_stream_connector_cpp/zlink_stream_connector_cppConfig.cmake")
foreach(path IN ITEMS
    "${framework_config_file}"
    "${connector_config_file}"
    "${framework_targets_file}"
    "${connector_targets_file}")
  if(NOT EXISTS "${path}")
    message(FATAL_ERROR "installed package file is missing: ${path}")
  endif()
endforeach()
# A static archive carries the Boost it was compiled with as ordinary external
# definitions unless the build rewrote it, and a consumer's own Boost then
# collides with them at link time (issue #2133). Core's check is the one that
# knows the allowed surface, so the installed archives go through it.
if(ZLINK_FRAMEWORK_CPP_HIDES_STATIC_ARCHIVES)
  foreach(archive_name IN LISTS ZLINK_FRAMEWORK_CPP_STATIC_ARCHIVES)
    execute_process(
      COMMAND "${CMAKE_COMMAND}" -E env "NM=${ZLINK_FRAMEWORK_CPP_NM}"
              bash "${ZLINK_FRAMEWORK_CPP_STATIC_ARCHIVE_TOOLS_DIR}/check_static_archive_exports.sh"
              "${consumer_install_prefix}/lib/${archive_name}"
              "${ZLINK_FRAMEWORK_CPP_SHARED_SYMBOLS_MAP}"
      RESULT_VARIABLE export_check_result)
    if(NOT export_check_result EQUAL 0)
      message(FATAL_ERROR "installed ${archive_name} exports more than the zlink:: surface")
    endif()
  endforeach()
endif()

file(READ "${framework_config_file}" framework_config_text)
file(READ "${connector_config_file}" connector_config_text)
file(READ "${framework_targets_file}" framework_targets_text)
file(READ "${connector_targets_file}" connector_targets_text)
foreach(required_text IN ITEMS
    "find_dependency(Threads)"
    "find_dependency(nlohmann_json CONFIG)"
    "find_package(protobuf CONFIG QUIET)"
    "find_dependency(Protobuf MODULE)"
    # zlink_cpp is found through CMake own CONFIG search, not a hardcoded
    # relative include: the staged configs are not necessarily siblings of
    # this one. See zlink_framework_cppConfig.cmake.in for why.
    "find_dependency(zlink_cpp"
    "zlink_framework_cppTargets.cmake")
  string(FIND "${framework_config_text}" "${required_text}" required_pos)
  if(required_pos EQUAL -1)
    message(FATAL_ERROR "framework package config lacks ${required_text}")
  endif()
endforeach()
if(ZLINK_FRAMEWORK_CPP_EXPECT_REDIS_PLUS_PLUS)
  string(FIND "${framework_config_text}"
    "find_dependency(redis++ CONFIG)" dependency_pos)
  if(dependency_pos EQUAL -1)
    message(FATAL_ERROR "framework package config lacks redis++ dependency")
  endif()
endif()
if(ZLINK_FRAMEWORK_CPP_EXPECT_LIBUV)
  string(FIND "${framework_config_text}"
    "find_dependency(libuv CONFIG)" dependency_pos)
  if(dependency_pos EQUAL -1)
    message(FATAL_ERROR "framework package config lacks libuv dependency")
  endif()
endif()
if(ZLINK_FRAMEWORK_CPP_EXPECT_UDP_ISSUER)
  string(FIND "${framework_config_text}"
    "find_dependency(zlink_udp_issuer CONFIG)" dependency_pos)
  if(dependency_pos EQUAL -1)
    message(FATAL_ERROR "framework package config lacks zlink_udp_issuer dependency")
  endif()
elseif(DEFINED ZLINK_FRAMEWORK_CPP_EXPECT_UDP_ISSUER)
  string(FIND "${framework_config_text}"
    "find_dependency(zlink_udp_issuer CONFIG)" dependency_pos)
  if(NOT dependency_pos EQUAL -1)
    message(FATAL_ERROR "framework package config must not require zlink_udp_issuer")
  endif()
endif()
foreach(forbidden_text IN ITEMS
    "zlink_stream_connector_cppTargets.cmake"
    "find_dependency(msgpack-cxx CONFIG)")
  string(FIND "${framework_config_text}" "${forbidden_text}" forbidden_pos)
  if(NOT forbidden_pos EQUAL -1)
    message(FATAL_ERROR "framework package config must not include ${forbidden_text}")
  endif()
endforeach()
foreach(required_text IN ITEMS
    "find_dependency(Threads)"
    "find_dependency(nlohmann_json)"
    "zlink_stream_connector_cppTargets.cmake")
  string(FIND "${connector_config_text}" "${required_text}" required_pos)
  if(required_pos EQUAL -1)
    message(FATAL_ERROR "stream connector package config lacks ${required_text}")
  endif()
endforeach()
foreach(forbidden_text IN ITEMS
    "zlink_framework_cppTargets.cmake"
    "find_dependency(zlink "
    "find_dependency(zlink)"
    "find_dependency(zlink_cpp"
    "find_dependency(Protobuf"
    "find_dependency(protobuf"
    "find_package(Protobuf"
    "find_package(protobuf")
  string(FIND "${connector_config_text}" "${forbidden_text}" forbidden_pos)
  if(NOT forbidden_pos EQUAL -1)
    message(FATAL_ERROR "stream connector package config must not include ${forbidden_text}")
  endif()
endforeach()
if(connector_targets_text MATCHES "zlink::cpp")
  message(FATAL_ERROR "stream connector package export must not link zlink::cpp")
endif()
if(connector_targets_text MATCHES "protobuf::libprotobuf")
  message(FATAL_ERROR "stream connector package export must not link protobuf::libprotobuf")
endif()
foreach(required_target IN ITEMS
    "zlink::framework")
  if(NOT framework_targets_text MATCHES "${required_target}")
    message(FATAL_ERROR "framework package export lacks ${required_target}")
  endif()
endforeach()
set(http_client_targets_file
  "${consumer_install_prefix}/lib/cmake/zlink_http_client_cpp/zlink_http_client_cppTargets.cmake")
set(http_client_config_file
  "${consumer_install_prefix}/lib/cmake/zlink_http_client_cpp/zlink_http_client_cppConfig.cmake")
foreach(path IN ITEMS "${http_client_targets_file}" "${http_client_config_file}")
  if(NOT EXISTS "${path}")
    message(FATAL_ERROR "installed http client package file is missing: ${path}")
  endif()
endforeach()
file(READ "${http_client_targets_file}" http_client_targets_text)
if(NOT http_client_targets_text MATCHES "zlink::http_client")
  message(FATAL_ERROR "http client package export lacks zlink::http_client")
endif()
if(framework_targets_text MATCHES "zlink::http_client")
  message(FATAL_ERROR "framework package export must not include zlink::http_client")
endif()
foreach(required_target IN ITEMS
    "zlink::stream_connector"
    "zlink::stream_connector_codecs"
    "zlink::stream_e2e_client"
    "zlink::stream_connector_throwing")
  if(NOT connector_targets_text MATCHES "${required_target}")
    message(FATAL_ERROR "stream connector package export lacks ${required_target}")
  endif()
endforeach()

file(WRITE "${consumer_source_dir}/CMakeLists.txt" [=[
cmake_minimum_required(VERSION 3.20)
project(zlink_framework_cpp_consumer LANGUAGES CXX)

find_package(zlink_framework_cpp CONFIG REQUIRED)
get_target_property(framework_public_links zlink::framework INTERFACE_LINK_LIBRARIES)
if(NOT "protobuf::libprotobuf" IN_LIST framework_public_links)
  message(FATAL_ERROR "framework package export lacks public protobuf linkage")
endif()
find_package(zlink_http_client_cpp CONFIG REQUIRED)
find_package(zlink_stream_connector_cpp CONFIG REQUIRED)

# The consumer compiles its own Boost, which is not the one the archives were
# built with. Without a Boost of its own the build tree's one stands in.
find_package(Boost QUIET)

add_executable(consumer main.cpp)
if(TARGET Boost::headers)
  target_link_libraries(consumer PRIVATE Boost::headers)
else()
  target_include_directories(consumer SYSTEM PRIVATE "${ZLINK_CONSUMER_BOOST_INCLUDE_DIR}")
endif()
target_link_libraries(consumer PRIVATE
  zlink::framework_provider_abstractions
  zlink::framework
  zlink::framework_locations_redis
  zlink::http_client
  zlink::stream_connector
  zlink::stream_connector_codecs
  zlink::stream_e2e_client
  zlink::stream_connector_throwing)
]=])

if(ZLINK_FRAMEWORK_CPP_EXPECT_ETCD)
  file(APPEND "${consumer_source_dir}/CMakeLists.txt" [=[
target_link_libraries(consumer PRIVATE zlink::framework_locations_etcd)
target_compile_definitions(consumer PRIVATE ZLINK_CONSUMER_WITH_ETCD=1)
]=])
else()
  if(EXISTS "${consumer_install_prefix}/include/zlink/locations/etcd.hpp"
      OR EXISTS "${consumer_install_prefix}/lib/cmake/zlink_framework_cpp/zlink_framework_cppLocationsEtcdTargets.cmake")
    message(FATAL_ERROR "etcd artifacts were installed with the extension disabled")
  endif()
  file(APPEND "${consumer_source_dir}/CMakeLists.txt" [=[
if(TARGET zlink::framework_locations_etcd)
  message(FATAL_ERROR "etcd target is available with the extension disabled")
endif()
]=])
endif()

file(WRITE "${consumer_source_dir}/main.cpp" [=[
#include <zlink/framework.hpp>
#include <google/protobuf/wrappers.pb.h>
#include <zlink/locations/redis.hpp>
#ifdef ZLINK_CONSUMER_WITH_ETCD
#include <zlink/locations/etcd.hpp>
#endif
#include <zlink/http_client.hpp>
#include <zlink/stream_connector.hpp>
#include <zlink/stream_connector/codecs/auto_codec.hpp>
#include <zlink/stream_connector_throwing.hpp>
#include <zlink/stream_e2e_client.hpp>
#include <zlink/stream_e2e_client/codecs/auto_codec.hpp>

#include <boost/asio.hpp>

#include <chrono>
#include <thread>
#include <tuple>
#include <optional>
#include <type_traits>
#include <utility>

struct login_request_t
{
  static constexpr const char *packet_name = "LoginRequest";
};

struct room_view_t
{
  static constexpr const char *packet_name = "RoomView";
  int value = 0;
};

template <> struct zlink::json::dto_traits<login_request_t>
{
  static constexpr auto fields = std::tuple{};
};

template <> struct zlink::json::dto_traits<room_view_t>
{
  static constexpr auto fields = std::tuple{
    zlink::json::field ("value", &room_view_t::value)};
};

template <typename T>
concept exposes_http_snapshot = requires (T &builder) { builder.snapshot (); };

template <typename T>
concept exposes_http_validation = requires (T &builder) { builder.validate (); };

static_assert (!exposes_http_snapshot<zlink::framework::http_options_builder_t>);
static_assert (!exposes_http_validation<zlink::framework::http_options_builder_t>);
static_assert (
  std::is_same_v<decltype (std::declval<zlink::framework::location_runtime_query_t &> ()
                             .find_actor_location (
                               std::declval<zlink::framework::actor_id_t> ())),
                 zlink::framework::task_t<std::optional<
                   zlink::framework::location_object_entry_t>>>);
static_assert (
  std::is_same_v<decltype (std::declval<zlink::framework::location_runtime_query_t &> ()
                             .find_spot_location (
                               std::declval<zlink::framework::spot_id_t> ())),
                 zlink::framework::task_t<std::optional<
                   zlink::framework::location_object_entry_t>>>);
static_assert (
  std::is_same_v<decltype (std::declval<zlink::framework::location_runtime_query_t &> ()
                             .list_object_locations (
                               std::declval<zlink::framework::location_object_filter_t> (),
                               std::declval<zlink::framework::location_page_request_t> ())),
                 zlink::framework::task_t<zlink::framework::location_page_t<
                   zlink::framework::location_object_entry_t>>>);

int
main ()
{
  zlink::framework::serializer_registry_t protobuf_serializers;
  google::protobuf::StringValue protobuf_value;
  protobuf_value.set_value ("installed-consumer-protobuf");
  const auto protobuf_serializer =
    protobuf_serializers.get<google::protobuf::StringValue>();
  const auto protobuf_encoded =
    protobuf_serializer.serialize_with_content_type(protobuf_value);
  const auto protobuf_round_trip = protobuf_serializer.deserialize(protobuf_encoded.payload);
  if (protobuf_encoded.content_type != "application/x-protobuf"
      || protobuf_round_trip.value() != "installed-consumer-protobuf")
    return 3;
  auto app = zlink::framework::app_t::create ();
  (void) app;
  auto redis_options =
    zlink::framework::redis::redis_location_options_t{
      .connection_string = "tcp://127.0.0.1:6379",
      .key_prefix = "zlink:package-test:location"};
  auto relocation_options =
    zlink::framework::redis::redis_relocation_options_t{
      .connection_string = "tcp://127.0.0.1:6379",
      .key_prefix = "zlink:package-test:relocation"};
  auto location_store =
    zlink::framework::redis::redis_location_store_t(redis_options);
  auto relocation_store =
    zlink::framework::redis::redis_relocation_store_t(relocation_options);
  (void) location_store;
  (void) relocation_store;
#ifdef ZLINK_CONSUMER_WITH_ETCD
  auto etcd_store = zlink::framework::etcd::etcd_location_store_t (
    {.endpoints = {"http://127.0.0.1:2379"}, .key_namespace = "package-test"});
  (void) etcd_store;
#endif
  auto client = zlink::http_client::client_t::create ()
                  .base_url ("http://127.0.0.1:18080")
                  .build ();
  (void) client;
  auto packet =
    zlink::stream_connector::codecs::encode_packet (login_request_t {});
  auto connector =
    zlink::stream_connector::connector_factory_t::create (
      zlink::stream_connector::connector_options_t{});
  // The consumer drives its own Boost.Asio next to the archives' copy. Handing
  // work to the connector's delivery strand and to this io_context in one
  // process must not fold the two copies together (issue #2133).
  bool posted_ran = false;
  bool stranded_ran = false;
  boost::asio::io_context io;
  boost::asio::strand<boost::asio::io_context::executor_type> strand (
    io.get_executor ());
  boost::asio::post (io, [&posted_ran] { posted_ran = true; });
  boost::asio::post (strand, [&stranded_ran] { stranded_ran = true; });
  io.run ();
  auto subscription = connector.on<room_view_t> (
    [] (const zlink::stream_connector::message_t<room_view_t> &) {});
  std::this_thread::sleep_for (std::chrono::milliseconds (50));
  (void) subscription;
  auto e2e_client = zlink::stream_e2e_client::use (connector);
  (void) e2e_client;
  auto throwing_connector =
    zlink::stream_connector_throwing::create (
      zlink::stream_connector::connector_options_t{});
  (void) throwing_connector;
  return packet.name == login_request_t::packet_name && posted_ran
             && stranded_ran
           ? 0
           : 1;
}
]=])

zlink_framework_cpp_escape_list_argument(consumer_prefix_path
  "${consumer_install_prefix};${ZLINK_FRAMEWORK_CPP_DEPENDENCY_PREFIX_PATH}")
set(consumer_configure_command
  "${CMAKE_COMMAND}" -S "${consumer_source_dir}" -B "${consumer_build_dir}"
  "-DCMAKE_PREFIX_PATH=${consumer_prefix_path}"
  "-DZLINK_CONSUMER_BOOST_INCLUDE_DIR=${ZLINK_FRAMEWORK_CPP_BOOST_INCLUDE_DIR}")
if(NOT ZLINK_FRAMEWORK_CPP_EXPECT_ETCD)
  list(APPEND consumer_configure_command "-DCMAKE_DISABLE_FIND_PACKAGE_gRPC=ON")
endif()
if(NOT ZLINK_FRAMEWORK_CPP_IS_MULTI_CONFIG)
  list(APPEND consumer_configure_command
    "-DCMAKE_BUILD_TYPE=${ZLINK_FRAMEWORK_CPP_CONFIGURATION}")
endif()
execute_process(
  COMMAND ${consumer_configure_command}
  RESULT_VARIABLE configure_result)
if(NOT configure_result EQUAL 0)
  message(FATAL_ERROR "installed C++ framework consumer configure failed")
endif()

execute_process(
  COMMAND "${CMAKE_COMMAND}" --build "${consumer_build_dir}"
          --config "${ZLINK_FRAMEWORK_CPP_CONFIGURATION}"
  RESULT_VARIABLE build_result)
if(NOT build_result EQUAL 0)
  message(FATAL_ERROR "installed C++ framework consumer build failed")
endif()

if(WIN32)
  set(runtime_path
    "PATH=${consumer_install_prefix}/bin;$ENV{PATH}")
elseif(APPLE)
  set(runtime_path
    "DYLD_LIBRARY_PATH=${consumer_install_prefix}/lib:$ENV{DYLD_LIBRARY_PATH}")
else()
  set(runtime_path
    "LD_LIBRARY_PATH=${consumer_install_prefix}/lib:$ENV{LD_LIBRARY_PATH}")
endif()

set(consumer_gcov_prefix "${consumer_run_dir}/gcov")
file(MAKE_DIRECTORY "${consumer_gcov_prefix}")

set(consumer_executable "${consumer_build_dir}/consumer")
if(ZLINK_FRAMEWORK_CPP_IS_MULTI_CONFIG)
  set(consumer_executable
    "${consumer_build_dir}/${ZLINK_FRAMEWORK_CPP_CONFIGURATION}/consumer")
endif()
if(WIN32)
  string(APPEND consumer_executable ".exe")
endif()

execute_process(
  COMMAND "${CMAKE_COMMAND}" -E env "${runtime_path}"
          "GCOV_PREFIX=${consumer_gcov_prefix}"
          "GCOV_PREFIX_STRIP=0"
          "${consumer_executable}"
  RESULT_VARIABLE run_result)
if(NOT run_result EQUAL 0)
  message(FATAL_ERROR "installed C++ framework consumer run failed")
endif()

set(ZLINK_TYPED_JSON_PREFIX_PATH
  "${consumer_install_prefix};${ZLINK_FRAMEWORK_CPP_DEPENDENCY_PREFIX_PATH}")
set(ZLINK_TYPED_JSON_BUILD_DIR "${consumer_run_dir}/typed-json")
set(ZLINK_TYPED_JSON_CONFIGURATION "${ZLINK_FRAMEWORK_CPP_CONFIGURATION}")
set(ZLINK_TYPED_JSON_ENGINE framework)
include("${CMAKE_CURRENT_LIST_DIR}/typed_json_consumer.cmake")
