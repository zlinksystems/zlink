# SPDX-License-Identifier: MPL-2.0
# Tests need no server. The C ABI tests link the shared library, so they exercise the exported
# surface; limit_test includes the formula directly.

function(zlink_quic_add_test name library)
    add_executable(${name} ${name}.cpp)
    set_target_properties(${name} PROPERTIES CXX_STANDARD 17 CXX_STANDARD_REQUIRED ON INTERPROCEDURAL_OPTIMIZATION OFF)
    target_link_libraries(${name} PRIVATE ${library} Threads::Threads)
    target_include_directories(${name} PRIVATE
        "${CMAKE_CURRENT_SOURCE_DIR}" "${CMAKE_CURRENT_SOURCE_DIR}/../include")
    add_test(NAME ${name} COMMAND ${name})
    set_tests_properties(${name} PROPERTIES TIMEOUT 240 LABELS zlink_quic_client)
endfunction()

zlink_quic_add_test(handle_test zlink_quic_client)
zlink_quic_add_test(argument_test zlink_quic_client)
target_include_directories(argument_test PRIVATE "${ZLINK_CORE_SOURCE_DIR}/src")
add_executable(limit_test limit_test.cpp)
set_target_properties(limit_test PROPERTIES CXX_STANDARD 17 CXX_STANDARD_REQUIRED ON)
target_include_directories(limit_test PRIVATE
    "${CMAKE_CURRENT_SOURCE_DIR}/../src" "${CMAKE_CURRENT_SOURCE_DIR}/../include"
    "${ZLINK_CORE_SOURCE_DIR}/src" "${ZLINK_CORE_SOURCE_DIR}/third_party/ngtcp2/lib/includes")
add_test(NAME limit_test COMMAND limit_test)
set_tests_properties(limit_test PROPERTIES TIMEOUT 240 LABELS zlink_quic_client)
zlink_quic_add_test(disconnect_test zlink_quic_client)
zlink_quic_add_test(race_test zlink_quic_client)

add_test(NAME zlink_quic_client_exports
    COMMAND ${CMAKE_COMMAND} -DNM=${CMAKE_NM} -DLIBRARY=$<TARGET_FILE:zlink_quic_client>
            -P "${CMAKE_CURRENT_SOURCE_DIR}/check_exports.cmake")
set_tests_properties(zlink_quic_client_exports PROPERTIES LABELS zlink_quic_client)
