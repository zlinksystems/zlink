cmake_minimum_required(VERSION 3.16)
project(zlink_quic_abi_fixture LANGUAGES C)

add_library(zlink_quic_abi_fixture SHARED quic-abi-fixture.c)
target_include_directories(zlink_quic_abi_fixture PRIVATE ../../../../../../core/quic-client)
set_target_properties(zlink_quic_abi_fixture PROPERTIES
    C_STANDARD 11
    C_STANDARD_REQUIRED ON
    OUTPUT_NAME zlink_quic_client
    WINDOWS_EXPORT_ALL_SYMBOLS ON
)
if(MSVC)
    target_compile_options(zlink_quic_abi_fixture PRIVATE /utf-8)
endif()
