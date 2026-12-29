cmake_minimum_required(VERSION 3.24)
project(MyGame LANGUAGES CXX)
# bootstrap.cmake installs the pinned framework prebuilt, which also carries
# Boost and nlohmann_json; CMakePresets.json puts its prefix on the search path.
find_package(zlink_framework CONFIG REQUIRED)
find_package(Boost CONFIG REQUIRED)
find_package(nlohmann_json CONFIG REQUIRED)
find_package(Threads REQUIRED)
find_package(OpenSSL CONFIG REQUIRED)
add_library(MyGame.Shared INTERFACE)
target_include_directories(MyGame.Shared INTERFACE "${CMAKE_CURRENT_SOURCE_DIR}")
target_compile_features(MyGame.Shared INTERFACE cxx_std_20)
target_link_libraries(MyGame.Shared INTERFACE Boost::headers nlohmann_json::nlohmann_json Threads::Threads)
if(WIN32)
  target_link_libraries(MyGame.Shared INTERFACE bcrypt)
endif()
set(node_roles session table matchmaker api)
set(node_targets)
foreach(role IN LISTS node_roles)
  list(APPEND node_targets my-game-${role})
  add_executable(my-game-${role} server/${role}/main.cpp)
  target_link_libraries(my-game-${role} PRIVATE MyGame.Shared zlink::framework zlink::framework_locations_redis)
endforeach()
target_sources(my-game-api PRIVATE server/api/redis_player_records.cpp)
target_link_libraries(my-game-api PRIVATE OpenSSL::SSL OpenSSL::Crypto)
add_executable(my-game-e2e e2e/main.cpp)
target_link_libraries(my-game-e2e PRIVATE MyGame.Shared zlink::stream_connector zlink::framework)
foreach(target IN LISTS node_targets ITEMS my-game-e2e)
  set_target_properties(${target} PROPERTIES RUNTIME_OUTPUT_DIRECTORY "${CMAKE_BINARY_DIR}/bin")
  if(MSVC)
    target_compile_options(${target} PRIVATE /utf-8 /W4 /bigobj)
  else()
    target_compile_options(${target} PRIVATE -Wall -Wextra -Wpedantic)
  endif()
endforeach()
if(WIN32)
  add_custom_target(MyGame_runtime_dlls
    COMMAND "${CMAKE_COMMAND}" -E make_directory
      "$<TARGET_FILE_DIR:my-game-session>"
    COMMAND "${CMAKE_COMMAND}" -E
      "$<IF:$<BOOL:$<TARGET_RUNTIME_DLLS:my-game-session>$<TARGET_RUNTIME_DLLS:my-game-table>$<TARGET_RUNTIME_DLLS:my-game-matchmaker>$<TARGET_RUNTIME_DLLS:my-game-api>$<TARGET_RUNTIME_DLLS:my-game-e2e>>,copy_if_different,true>"
      $<TARGET_RUNTIME_DLLS:my-game-session>
      $<TARGET_RUNTIME_DLLS:my-game-table>
      $<TARGET_RUNTIME_DLLS:my-game-matchmaker>
      $<TARGET_RUNTIME_DLLS:my-game-api>
      $<TARGET_RUNTIME_DLLS:my-game-e2e> "$<TARGET_FILE_DIR:my-game-session>"
    COMMAND_EXPAND_LISTS VERBATIM)
  add_dependencies(my-game-session MyGame_runtime_dlls)
  add_dependencies(my-game-table MyGame_runtime_dlls)
  add_dependencies(my-game-matchmaker MyGame_runtime_dlls)
  add_dependencies(my-game-api MyGame_runtime_dlls)
  add_dependencies(my-game-e2e MyGame_runtime_dlls)
endif()
