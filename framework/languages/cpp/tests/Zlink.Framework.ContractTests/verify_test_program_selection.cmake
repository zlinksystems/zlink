cmake_minimum_required(VERSION 3.20)

# Checks how a shared test executable picks the one test it runs
# (tests/support/test_program_main.cpp).
if(NOT DEFINED ZLINK_TEST_PROGRAM_FILE)
  message(FATAL_ERROR "ZLINK_TEST_PROGRAM_FILE is required")
endif()

# run_program(<expected exit code> [ENVIRONMENT <name=value>...] [ARGUMENTS <argument>...])
# stores the output in `output` and `error`.
function(run_program expected_result)
  cmake_parse_arguments(PARSE_ARGV 1 run "" "" "ENVIRONMENT;ARGUMENTS")
  execute_process(
    COMMAND "${CMAKE_COMMAND}" -E env
      --unset=ZLINK_TEST_PROGRAM --unset=GTEST_FILTER ${run_ENVIRONMENT}
      "${ZLINK_TEST_PROGRAM_FILE}" ${run_ARGUMENTS}
    RESULT_VARIABLE result OUTPUT_VARIABLE run_output ERROR_VARIABLE run_error)
  if(NOT result STREQUAL expected_result)
    message(FATAL_ERROR
      "[${run_ENVIRONMENT}] [${run_ARGUMENTS}] ended with ${result}, not ${expected_result}:\n"
      "${run_output}${run_error}")
  endif()
  string(REPLACE "\r" "" run_output "${run_output}")
  set(output "${run_output}" PARENT_SCOPE)
  set(error "${run_error}" PARENT_SCOPE)
endfunction()

function(require_listing description expected)
  if(NOT output STREQUAL expected)
    message(FATAL_ERROR "${description}\nexpected:\n${expected}\nactual:\n${output}")
  endif()
endfunction()

set(harness test_cpp_framework_gtest_harness)
set(suite "FrameworkGoogleTestHarness.\n")
set(first_case "  SupportsGoogleMockBoundaries\n")
set(second_case "  CapturesGoogleMockExpectationFailures\n")

# No name and an unknown name fail and print the names that exist.
foreach(arguments IN ITEMS "" test_cpp_framework_no_such_test --gtest_list_tests)
  run_program(2 ARGUMENTS ${arguments})
  if(NOT error MATCHES "${harness}")
    message(FATAL_ERROR "[${arguments}] does not print the names of the tests:\n${error}")
  endif()
endforeach()
run_program(2 ENVIRONMENT ZLINK_TEST_PROGRAM=test_cpp_framework_no_such_test)

# A GoogleTest test holds its own cases only. The argument wins over the environment.
run_program(0 ARGUMENTS ${harness} --gtest_list_tests)
require_listing("selected by argument" "${suite}${first_case}${second_case}")
run_program(0 ENVIRONMENT ZLINK_TEST_PROGRAM=${harness} ARGUMENTS --gtest_list_tests)
require_listing("selected by environment" "${suite}${first_case}${second_case}")
run_program(0 ENVIRONMENT ZLINK_TEST_PROGRAM=test_cpp_framework_yield_terminal
  ARGUMENTS ${harness} --gtest_list_tests)
require_listing("selected by both" "${suite}${first_case}${second_case}")

# The caller's filter keeps its meaning and never reaches another test's cases.
run_program(0 ENVIRONMENT GTEST_FILTER=*.Supports* ARGUMENTS ${harness} --gtest_list_tests)
require_listing("positive filter" "${suite}${first_case}")
run_program(0 ARGUMENTS ${harness} --gtest_list_tests --gtest_filter=-*.Supports*)
require_listing("negative filter" "${suite}${second_case}")
run_program(0 ARGUMENTS ${harness} --gtest_list_tests --gtest_filter=ClientServerSingleDealer.*)
require_listing("filter that names another test's cases" "")

# Two tests register cases in the suite ClientServerSingleDealer.
foreach(part IN ITEMS server topology)
  run_program(0 ARGUMENTS test_cpp_framework_client_server_single_dealer_${part}
    --gtest_list_tests)
  string(REGEX MATCHALL "\n  [A-Za-z0-9_]+" ${part}_cases "${output}")
  if(NOT ${part}_cases)
    message(FATAL_ERROR "${part} lists no case:\n${output}")
  endif()
endforeach()
foreach(case IN LISTS server_cases)
  if(case IN_LIST topology_cases)
    message(FATAL_ERROR "Two tests of the suite ClientServerSingleDealer list${case}")
  endif()
endforeach()

# A test with a main of its own gets the arguments that follow the name.
set(own_main test_cpp_framework_stream_liveness_under_ingress_pressure)
run_program(1 ARGUMENTS ${own_main} tcp)
if(NOT error MATCHES "Expected a transport and a scenario")
  message(FATAL_ERROR "The name reached the test's main as an argument:\n${error}")
endif()
run_program(1 ENVIRONMENT ZLINK_TEST_PROGRAM=${own_main} ARGUMENTS tcp)
if(NOT error MATCHES "Expected a transport and a scenario")
  message(FATAL_ERROR "The environment did not select the test's main:\n${error}")
endif()
