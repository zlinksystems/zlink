# SPDX-License-Identifier: MPL-2.0
# Common UDP C-ABI client source and compile inputs for Unity platform builds.
function(zlink_udp_add_client target output_type udp_dir)
    include("${udp_dir}/cmake/paths.cmake")
    set(client_header "${udp_dir}/client/include/zlink_udp_client.h")
    set(YJ "${ZLINK_UDP_EXTERNAL_DIR}/yojimbo")
    file(GLOB YJ_CPP "${YJ}/source/*.cpp")
    set(ZLINK_UDP_CLIENT_SRC "${udp_dir}/client/client.cpp" CACHE FILEPATH "client.cpp to build (override to test a patched copy)")
    add_library(${target} ${output_type}
        "${ZLINK_UDP_CLIENT_SRC}" ${YJ_CPP}
        "${YJ}/tlsf/tlsf.c" "${YJ}/netcode/netcode.c" "${YJ}/reliable/reliable.c" "${YJ}/sodium/sodium.c")
    target_include_directories(${target} PRIVATE
        "${udp_dir}/client/include" "${udp_dir}/server" "${ZLINK_UDP_BOOST_DIR}"
        "${YJ}" "${YJ}/include" "${YJ}/netcode" "${YJ}/reliable" "${YJ}/serialize" "${YJ}/tlsf" "${YJ}/sodium")
    target_compile_features(${target} PRIVATE cxx_std_17)
    target_compile_definitions(${target} PRIVATE NETCODE_ENABLE_TESTS=0 RELIABLE_ENABLE_TESTS=0)
    set_source_files_properties("${YJ}/sodium/sodium.c" PROPERTIES COMPILE_OPTIONS
        "$<IF:$<C_COMPILER_ID:MSVC>,/w,-w>")

    # Use the public C declarations for the archive check and Windows exports.
    set_property(DIRECTORY APPEND PROPERTY CMAKE_CONFIGURE_DEPENDS "${client_header}")
    file(READ "${client_header}" declarations)
    string(REGEX REPLACE "/\\*([^*]|\\*+[^*/])*\\*+/" "" declarations "${declarations}")
    string(REGEX REPLACE "//[^\n]*" "" declarations "${declarations}")
    string(REGEX MATCHALL "zlink_udp_[A-Za-z0-9_]+[ \t\r\n]*\\(" declarations "${declarations}")
    if(NOT declarations)
        message(FATAL_ERROR "No UDP client ABI declarations found in ${client_header}")
    endif()
    string(REGEX REPLACE "[ \t\r\n]*\\(" "" symbols "${declarations}")
    list(SORT symbols)
    string(JOIN "\n" entries ${symbols})
    file(GENERATE OUTPUT "${CMAKE_CURRENT_BINARY_DIR}/${target}.symbols" CONTENT "${entries}\n")
    if(WIN32 AND output_type STREQUAL "SHARED")
        set(definition "${CMAKE_CURRENT_BINARY_DIR}/${target}.def")
        string(REPLACE "\n" "\n    " exports "${entries}")
        file(GENERATE OUTPUT "${definition}" CONTENT "EXPORTS\n    ${exports}\n")
        target_sources(${target} PRIVATE "${definition}")
    endif()
endfunction()
