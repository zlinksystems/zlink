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

if(ZLINK_QUIC_INTEROP_MSQUIC_DIR)
    find_program(quic_interop_openssl openssl REQUIRED)
    add_executable(msquic_echo_server interop/msquic_echo_server.cpp)
    target_compile_features(msquic_echo_server PRIVATE cxx_std_17)
    target_include_directories(msquic_echo_server SYSTEM PRIVATE "${ZLINK_QUIC_INTEROP_MSQUIC_DIR}/include")
    target_link_libraries(msquic_echo_server PRIVATE "${ZLINK_QUIC_INTEROP_MSQUIC_DIR}/lib/libmsquic.a"
        OpenSSL::SSL OpenSSL::Crypto Threads::Threads ${CMAKE_DL_LIBS})

    set(interop_cert "${CMAKE_CURRENT_BINARY_DIR}/interop-cert.pem")
    set(interop_key "${CMAKE_CURRENT_BINARY_DIR}/interop-key.pem")
    add_custom_command(OUTPUT "${interop_cert}" "${interop_key}"
        COMMAND "${quic_interop_openssl}" req -x509 -newkey ec -pkeyopt ec_paramgen_curve:P-256
            -nodes -subj /CN=127.0.0.1 -addext subjectAltName=IP:127.0.0.1
            -days 3650 -keyout "${interop_key}" -out "${interop_cert}"
        VERBATIM)
    add_custom_target(quic_interop_certificate DEPENDS "${interop_cert}" "${interop_key}")

    add_executable(interop_test interop/interop_test.cpp)
    target_compile_features(interop_test PRIVATE cxx_std_17)
    target_include_directories(interop_test PRIVATE "${CMAKE_CURRENT_SOURCE_DIR}")
    target_link_libraries(interop_test PRIVATE zlink_quic_client Threads::Threads)
    add_dependencies(interop_test msquic_echo_server quic_interop_certificate)

    foreach(scenario IN ITEMS v2 alpn no-datagram untrusted-cert refuse peer-close v5-20 v5-60)
        add_test(NAME zlink_quic_interop_${scenario}
            COMMAND interop_test "$<TARGET_FILE:msquic_echo_server>" "${interop_cert}" "${interop_key}" "${scenario}")
        set_tests_properties(zlink_quic_interop_${scenario} PROPERTIES TIMEOUT 90 LABELS "zlink_quic_client;quic_interop")
    endforeach()
    add_test(NAME zlink_quic_interop_v2-window
        COMMAND interop_test "$<TARGET_FILE:msquic_echo_server>" "${interop_cert}" "${interop_key}" v2-window)
    set_tests_properties(zlink_quic_interop_v2-window PROPERTIES TIMEOUT 90 LABELS "zlink_quic_client;quic_interop")
    add_test(NAME zlink_quic_interop_peer-close-early
        COMMAND interop_test "$<TARGET_FILE:msquic_echo_server>" "${interop_cert}" "${interop_key}" peer-close-early)
    set_tests_properties(zlink_quic_interop_peer-close-early PROPERTIES TIMEOUT 90 LABELS "zlink_quic_client;quic_interop")
endif()
