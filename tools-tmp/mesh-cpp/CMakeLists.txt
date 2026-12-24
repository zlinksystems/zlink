cmake_minimum_required(VERSION 3.24)
project(answers LANGUAGES CXX)

find_package(zlink_framework CONFIG REQUIRED)
find_package(Threads REQUIRED)

add_executable(answers main.cpp)
target_link_libraries(answers PRIVATE zlink::framework Threads::Threads)
target_compile_features(answers PRIVATE cxx_std_20)
if(MSVC)
  target_compile_options(answers PRIVATE /bigobj /utf-8)
endif()
if(WIN32)
  add_custom_command(TARGET answers POST_BUILD
    COMMAND "${CMAKE_COMMAND}" -E copy_if_different
      $<TARGET_RUNTIME_DLLS:answers> $<TARGET_FILE_DIR:answers>
    COMMAND_EXPAND_LISTS)
endif()
