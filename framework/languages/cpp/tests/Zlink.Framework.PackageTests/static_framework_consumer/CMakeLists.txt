cmake_minimum_required(VERSION 3.20)
project(zlink_static_framework_consumer LANGUAGES C CXX)

# An application that adds the extracted Framework source archive to its own build, where
# zlink::framework is a static library by default. package-prebuilt.sh configures, builds and runs it.
find_package(Threads REQUIRED)
add_subdirectory("${ZLINK_FRAMEWORK_SOURCE_DIR}" zlink-framework EXCLUDE_FROM_ALL)

add_executable(static_framework_consumer main.cpp service.cpp)
target_link_libraries(static_framework_consumer PRIVATE zlink::framework Threads::Threads)
