cmake_minimum_required(VERSION 3.24)

# The seven samples as one build against an installed zlink_framework package.
# This is the entry point of the downloaded samples archive: bootstrap.cmake
# installs the published framework beside this file and configures this
# project, and every samples/<Sample>/run_sample.{sh,ps1} builds its own
# targets out of the one build tree (`build/`). Inside the repository the
# framework's own CMakeLists.txt adds each sample directly instead, so this
# file is never consumed there.
project(ZlinkSamplesCpp LANGUAGES C CXX)

set(CMAKE_FIND_PACKAGE_TARGETS_GLOBAL TRUE)
find_package(zlink CONFIG REQUIRED)
find_package(zlink_framework CONFIG REQUIRED)
find_package(Boost CONFIG REQUIRED)
set(ZLINK_FRAMEWORK_CPP_SAMPLES_PACKAGE_MODE ON)
message(STATUS "Zlink sample package mode: ${ZLINK_FRAMEWORK_CPP_SAMPLES_PACKAGE_MODE}")

foreach(_sample Bingo DeliveryDispatch GameQuest ShoppingMall SupportChat TicTacToe ZoneWorld)
  set(CMAKE_FOLDER "samples/${_sample}")
  add_subdirectory(${_sample})
endforeach()
enable_testing()
    # Keep the process boundary even when the default test build links the framework statically.
    add_library(zlink_process_executor_fixture SHARED ../tests/support/process_executor.cpp)
    target_link_libraries(zlink_process_executor_fixture PRIVATE zlink::framework)
    target_include_directories(zlink_process_executor_fixture PRIVATE ../framework/src)
    add_executable(test_cpp_framework_process_executor
      ../tests/Zlink.Framework.UnitTests/test_cpp_framework_process_executor.cpp)
    target_compile_features(test_cpp_framework_process_executor PRIVATE cxx_std_20)
    target_link_libraries(test_cpp_framework_process_executor PRIVATE zlink_process_executor_fixture)
    foreach(_executor call observation multicast)
      foreach(_mode host standalone)
        add_test(
          NAME test_cpp_framework_process_executor_${_executor}_${_mode}
          COMMAND test_cpp_framework_process_executor ${_executor} ${_mode}
          )
        set_tests_properties(test_cpp_framework_process_executor_${_executor}_${_mode} PROPERTIES TIMEOUT 15)
      endforeach()
    endforeach()
add_custom_command(TARGET zlink_process_executor_fixture POST_BUILD COMMAND ${CMAKE_COMMAND} -E copy_if_different $<TARGET_RUNTIME_DLLS:zlink_process_executor_fixture> $<TARGET_FILE_DIR:zlink_process_executor_fixture> COMMAND_EXPAND_LISTS)
target_compile_definitions(zlink_process_executor_fixture PRIVATE NOMINMAX WIN32_LEAN_AND_MEAN)
add_test(NAME test_cpp_framework_process_executor_live_host COMMAND test_cpp_framework_process_executor live host)
set_tests_properties(test_cpp_framework_process_executor_live_host PROPERTIES TIMEOUT 15)
target_link_libraries(zlink_process_executor_fixture PRIVATE Boost::headers)
add_executable(plain ../tests/Zlink.Framework.UnitTests/test_cpp_framework_process_executor.cpp)
target_compile_features(plain PRIVATE cxx_std_20)
target_compile_definitions(plain PRIVATE PLAIN)
