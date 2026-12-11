# SPDX-License-Identifier: MPL-2.0
#
# zlink_quic_client: client-only QUIC transport (ngtcp2 + OpenSSL 3.5), Linux. Added by
# core/CMakeLists.txt when ZLINK_WITH_QUIC_CLIENT is ON. libzlink and libzlink-static get nothing
# from it. ngtcp2 is linked statically into the module; only zlink_quic_* symbols are exported.

find_package(Threads REQUIRED)
include("${ZLINK_CORE_SOURCE_DIR}/builds/cmake/ngtcp2.cmake")
zlink_quic_add_ngtcp2(zlink_quic_ngtcp2 "${ZLINK_CORE_SOURCE_DIR}/third_party/ngtcp2")

set(ZLINK_QUIC_CLIENT_HEADER "${CMAKE_CURRENT_SOURCE_DIR}/include/zlink_quic_client.h")

add_library(zlink_quic_client_objects OBJECT
    src/api.cpp
    src/client.cpp
    src/io.cpp)
set_target_properties(zlink_quic_client_objects PROPERTIES
    CXX_STANDARD 17
    CXX_STANDARD_REQUIRED ON
    CXX_EXTENSIONS OFF
    POSITION_INDEPENDENT_CODE ON
    INTERPROCEDURAL_OPTIMIZATION OFF)
target_include_directories(zlink_quic_client_objects
    PUBLIC "${CMAKE_CURRENT_SOURCE_DIR}/include"
    PRIVATE "${CMAKE_CURRENT_SOURCE_DIR}/src" "${ZLINK_CORE_SOURCE_DIR}/src")
target_compile_options(zlink_quic_client_objects PRIVATE -Wall -Wextra)
target_link_libraries(zlink_quic_client_objects PUBLIC zlink_quic_ngtcp2 Threads::Threads)

# Linker allowlist derived from the public declarations, like core/udp/cmake/client.cmake.
set_property(DIRECTORY APPEND PROPERTY CMAKE_CONFIGURE_DEPENDS "${ZLINK_QUIC_CLIENT_HEADER}")
file(READ "${ZLINK_QUIC_CLIENT_HEADER}" quic_declarations)
string(REGEX REPLACE "/\\*([^*]|\\*+[^*/])*\\*+/" "" quic_declarations "${quic_declarations}")
string(REGEX MATCHALL "zlink_quic_[A-Za-z0-9_]+[ \t\r\n]*\\(" quic_declarations "${quic_declarations}")
if(NOT quic_declarations)
    message(FATAL_ERROR "No QUIC client ABI declarations found in ${ZLINK_QUIC_CLIENT_HEADER}")
endif()
string(REGEX REPLACE "[ \t\r\n]*\\(" "" quic_symbols "${quic_declarations}")
list(SORT quic_symbols)
string(JOIN ";\n    " quic_entries ${quic_symbols})
set(quic_version_script "${CMAKE_CURRENT_BINARY_DIR}/zlink_quic_client.map")
file(GENERATE OUTPUT "${quic_version_script}"
    CONTENT "{\n  global:\n    ${quic_entries};\n  local: *;\n};\n")

add_library(zlink_quic_client SHARED $<TARGET_OBJECTS:zlink_quic_client_objects>)
target_link_libraries(zlink_quic_client PRIVATE zlink_quic_ngtcp2 Threads::Threads)
target_include_directories(zlink_quic_client PUBLIC "${CMAKE_CURRENT_SOURCE_DIR}/include")
target_link_options(zlink_quic_client PRIVATE
    "LINKER:--version-script,${quic_version_script}"
    "LINKER:--exclude-libs,ALL")
set_target_properties(zlink_quic_client PROPERTIES
    LINKER_LANGUAGE CXX
    INTERPROCEDURAL_OPTIMIZATION OFF)
set_property(TARGET zlink_quic_client APPEND PROPERTY LINK_DEPENDS "${quic_version_script}")

install(TARGETS zlink_quic_client LIBRARY DESTINATION lib RUNTIME DESTINATION bin)
install(FILES "${ZLINK_QUIC_CLIENT_HEADER}" DESTINATION include)

