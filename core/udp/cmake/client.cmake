# SPDX-License-Identifier: MPL-2.0
# Common source and packaging rules for standalone UDP client builds.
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

    # Derive the linker allowlist and static archive check from the public C declarations.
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

    if(output_type STREQUAL "SHARED")
        if(WIN32)
            set(exports "${CMAKE_CURRENT_BINARY_DIR}/${target}.def")
            string(JOIN "\n    " entries ${symbols})
            file(GENERATE OUTPUT "${exports}" CONTENT "EXPORTS\n    ${entries}\n")
            target_sources(${target} PRIVATE "${exports}")
        elseif(APPLE)
            set(exports "${CMAKE_CURRENT_BINARY_DIR}/${target}.exp")
            string(JOIN "\n_" entries ${symbols})
            file(GENERATE OUTPUT "${exports}" CONTENT "_${entries}\n")
            target_link_options(${target} PRIVATE "LINKER:-exported_symbols_list,${exports}")
            set_target_properties(${target} PROPERTIES
                INSTALL_NAME_DIR "@loader_path"
                BUILD_WITH_INSTALL_NAME_DIR TRUE)
        elseif(CMAKE_SYSTEM_NAME STREQUAL "Linux" OR ANDROID)
            set(exports "${CMAKE_CURRENT_BINARY_DIR}/${target}.map")
            string(JOIN ";\n    " entries ${symbols})
            file(GENERATE OUTPUT "${exports}" CONTENT "{\n  global:\n    ${entries};\n  local: *;\n};\n")
            target_link_options(${target} PRIVATE "LINKER:--version-script,${exports}")
        else()
            message(FATAL_ERROR "Unsupported UDP client shared library platform: ${CMAKE_SYSTEM_NAME}")
        endif()
        set_property(TARGET ${target} APPEND PROPERTY LINK_DEPENDS "${exports}")
    endif()

    install(TARGETS ${target} RUNTIME DESTINATION bin LIBRARY DESTINATION lib ARCHIVE DESTINATION lib)
    install(FILES "${client_header}" DESTINATION include)
endfunction()
