# SPDX-License-Identifier: MPL-2.0
execute_process(COMMAND "${PROBE}" issue
    OUTPUT_VARIABLE token OUTPUT_STRIP_TRAILING_WHITESPACE COMMAND_ERROR_IS_FATAL ANY)
string(LENGTH "${token}" hex_length)
if(NOT hex_length EQUAL 4096)
    message(FATAL_ERROR "Expected a 2048-byte connect token")
endif()

execute_process(COMMAND "${PROBE}" open "${token}"
    OUTPUT_VARIABLE claims OUTPUT_STRIP_TRAILING_WHITESPACE COMMAND_ERROR_IS_FATAL ANY)
if(NOT claims MATCHES "^client_id=424242 create=[0-9]+ expire=[0-9]+ spot=203[.]0[.]113[.]7:40000 user_data=01080f")
    message(FATAL_ERROR "Unexpected connect token claims (${claims})")
endif()
