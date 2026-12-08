set(benchmarks PAIR PUBSUB DEALER_DEALER DEALER_ROUTER ROUTER_ROUTER)

foreach(benchmark IN LISTS benchmarks)
    if(NOT DEFINED ${benchmark})
        message(FATAL_ERROR "Missing executable for ${benchmark}")
    endif()

    execute_process(
        COMMAND "${${benchmark}}" libzmq unsupported-transport 64
        RESULT_VARIABLE exit_code
        OUTPUT_VARIABLE stdout
        ERROR_VARIABLE stderr)

    if(NOT exit_code MATCHES "^[0-9]+$" OR exit_code EQUAL 0)
        message(FATAL_ERROR
            "${benchmark} returned '${exit_code}' for an unsupported transport; expected nonzero")
    endif()
    if(stdout MATCHES "RESULT,")
        message(FATAL_ERROR "${benchmark} emitted a RESULT row for an unsupported transport")
    endif()
endforeach()
