cmake_minimum_required(VERSION 3.20)
project(zlink_connect_token_node LANGUAGES C)

find_path(NODE_INCLUDE_DIR node_api.h PATH_SUFFIXES node REQUIRED)
# The standalone core/connect-token project supplies the issuer header and library.
find_path(ZLINK_UDP_ISSUER_INCLUDE_DIR zlink_udp_issuer.h REQUIRED)
find_library(ZLINK_UDP_ISSUER_LIBRARY zlink_udp_issuer REQUIRED)
option(ZLINK_BUILD_CONNECT_TOKEN_TEST_ISSUER "Build the Node contract test token issuer" OFF)

function(add_issuer_addon target source)
    add_library(${target} MODULE "${source}")
    target_compile_features(${target} PRIVATE c_std_11)
    target_include_directories(${target} PRIVATE
        "${NODE_INCLUDE_DIR}" "${ZLINK_UDP_ISSUER_INCLUDE_DIR}")
    target_link_libraries(${target} PRIVATE "${ZLINK_UDP_ISSUER_LIBRARY}")
    set_target_properties(${target} PROPERTIES PREFIX "" SUFFIX ".node")
    set(native_destination lib)
    if(WIN32)
        set(native_destination bin)
        find_library(NODE_IMPORT_LIBRARY node REQUIRED)
        target_compile_definitions(${target} PRIVATE ZLINK_UDP_ISSUER_SHARED)
        target_link_libraries(${target} PRIVATE "${NODE_IMPORT_LIBRARY}")
    elseif(APPLE)
        target_link_options(${target} PRIVATE "-undefined" "dynamic_lookup")
        set_target_properties(${target} PROPERTIES INSTALL_RPATH "@loader_path")
    else()
        set_target_properties(${target} PROPERTIES INSTALL_RPATH "$ORIGIN")
    endif()

    install(TARGETS ${target} LIBRARY DESTINATION "${native_destination}" RUNTIME DESTINATION "${native_destination}")
endfunction()

add_issuer_addon(zlink_connect_token connect_token.c)
if(ZLINK_BUILD_CONNECT_TOKEN_TEST_ISSUER)
    add_issuer_addon(zlink_connect_token_test_issuer
        ../../../../test/contract/helpers/stream-connect-token-issuer.c)
endif()
