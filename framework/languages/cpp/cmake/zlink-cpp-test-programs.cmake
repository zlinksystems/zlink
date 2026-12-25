# Linking zlink_framework into an executable is the largest cost of a test build, so
# the tests share two executables. Each test stays a target of its own (an OBJECT
# library with its own definitions, include directories and libraries), and CTest still
# starts one process for each registered test: zlink_framework_cpp_add_test passes the
# target name as the first argument and tests/support/test_program_main.cpp runs it.
#
# zlink_framework_cpp_add_test_program(<name> [COUNT_ALLOCATIONS] <source>...)
#   replaces add_executable() for a test. This call is the only record of the executable
#   a test belongs to. COUNT_ALLOCATIONS selects the executable that replaces the global
#   operator new (tests/support/allocation_counter.cpp).
#
# Keep add_executable() for a test that
#   - compiles product sources itself,
#   - replaces symbols (--wrap, or its own definition of a library function),
#   - changes the process before main, for example by registering a GoogleTest environment,
#   - links an engine or an external store library, or
#   - does not link zlink_framework.
#
# ZLINK_FRAMEWORK_CPP_ONLY_TESTS is a regular expression on the names of tests and of their targets.
# With it the two executables hold only the tests it matches, and the target zlink_cpp_picked_tests
# builds every executable that a matched test runs. CTest still lists every test.
#
# With ZLINK_FRAMEWORK_CPP_BATCH_KB the sources of an executable compile in batches, also those of
# different tests (cmake/zlink-cpp-write-test-batch.cmake). The target of a test then is not part of the
# build and compiles its sources one by one when it is named.

function(target_link_zlink_test_harness target_name)
  # gmock.dll embeds GoogleTest on Windows; resolve registrations, mock failures
  # and the runner through that same library before the standalone gtest import.
  target_link_libraries(${target_name} PRIVATE GTest::gmock GTest::gtest)
  zlink_enable_coverage(${target_name})
endfunction()

# For targets whose TEST macros supply every case and that define no main of
# their own. See tests/support/zlink_gtest_runner.cpp for why a packaged
# gtest_main or gmock_main cannot be borrowed here.
function(target_use_zlink_gtest_main target_name)
  get_target_property(program ${target_name} ZLINK_TEST_PROGRAM)
  if(program)
    set_property(TARGET ${target_name} PROPERTY ZLINK_TEST_USES_GTEST_RUNNER TRUE)
  else()
    target_sources(${target_name} PRIVATE
      ${ZLINK_FRAMEWORK_CPP_DIR}/tests/support/zlink_gtest_runner.cpp
      ${ZLINK_FRAMEWORK_CPP_DIR}/tests/support/zlink_test_main.cpp)
  endif()
  target_link_zlink_test_harness(${target_name})
endfunction()

function(zlink_framework_cpp_create_test_program program)
  if(NOT TARGET ${program})
    add_executable(${program}
      ${ZLINK_FRAMEWORK_CPP_DIR}/tests/support/test_program_main.cpp
      ${ZLINK_FRAMEWORK_CPP_DIR}/tests/support/zlink_gtest_runner.cpp)
    # The harness comes first so that gmock keeps its place before gtest.
    target_link_zlink_test_harness(${program})
    target_link_libraries(${program} PRIVATE zlink::framework)
    # The linker keeps one copy of an inline product function that asserts. Every object
    # of the program must agree on NDEBUG, or the kept copy may be one without assertions.
    zlink_framework_cpp_enable_test_assertions(${program})
    zlink_framework_cpp_enable_test_unused_result_errors(${program})
    target_include_directories(${program} PRIVATE
      ${CMAKE_CURRENT_BINARY_DIR}/test-programs/${program})
    if(program STREQUAL "zlink_cpp_framework_allocation_tests")
      target_sources(${program} PRIVATE
        ${ZLINK_FRAMEWORK_CPP_DIR}/tests/support/allocation_counter.cpp)
    endif()
    set_property(DIRECTORY APPEND PROPERTY ZLINK_TEST_PROGRAMS ${program})
  endif()
endfunction()

function(zlink_framework_cpp_link_into_test_program program target_name)
  zlink_framework_cpp_create_test_program(${program})
  if(ZLINK_FRAMEWORK_CPP_BATCH_KB GREATER 0)
    set_target_properties(${target_name} PROPERTIES EXCLUDE_FROM_ALL ON)
    set_property(TARGET ${program} APPEND PROPERTY ZLINK_TEST_BATCHED_TARGETS ${target_name})
  else()
    target_link_libraries(${program} PRIVATE ${target_name})
  endif()
endfunction()

function(zlink_framework_cpp_add_test_program test_name)
  cmake_parse_arguments(PARSE_ARGV 1 test "COUNT_ALLOCATIONS" "" "")
  add_library(${test_name} OBJECT ${test_UNPARSED_ARGUMENTS})
  # A test's main is renamed, and only the real main may end without a return.
  target_compile_options(${test_name} PRIVATE
    $<$<CXX_COMPILER_ID:GNU,Clang,AppleClang>:-Werror=return-type>)
  if(test_COUNT_ALLOCATIONS)
    set(program zlink_cpp_framework_allocation_tests)
  else()
    set(program zlink_cpp_framework_tests)
  endif()
  set_property(TARGET ${test_name} PROPERTY ZLINK_TEST_PROGRAM ${program})
  if(NOT "${ZLINK_FRAMEWORK_CPP_ONLY_TESTS}" STREQUAL "")
    # zlink_framework_cpp_pick_tests adds it when it matches.
    set_target_properties(${test_name} PROPERTIES EXCLUDE_FROM_ALL ON)
    zlink_framework_cpp_create_test_program(${program})
    return()
  endif()
  zlink_framework_cpp_link_into_test_program(${program} ${test_name})
  set_property(TARGET ${program} APPEND PROPERTY ZLINK_TEST_NAMES ${test_name})
endfunction()

# Sources that several tests of zlink_cpp_framework_tests use. Listing them in each test
# would define every function in them more than once.
function(zlink_framework_cpp_add_shared_test_sources target_name)
  add_library(${target_name} OBJECT ${ARGN})
  zlink_framework_cpp_enable_test_assertions(${target_name})
  zlink_framework_cpp_enable_test_unused_result_errors(${target_name})
  zlink_enable_coverage(${target_name})
  zlink_framework_cpp_link_into_test_program(zlink_cpp_framework_tests ${target_name})
endfunction()

# Writes the table that test_program_main.cpp reads. One line holds a test's name, its
# main function (nullptr for a GoogleTest test) and the names of the files that hold its
# GoogleTest cases: every source outside tests/support, or the ZLINK_TEST_CASE_FILES
# property when a header holds the cases.
function(zlink_framework_cpp_write_test_program_tables)
  get_property(programs DIRECTORY PROPERTY ZLINK_TEST_PROGRAMS)
  foreach(program IN LISTS programs)
    set(table "")
    set(program_case_files "")
    get_property(test_names TARGET ${program} PROPERTY ZLINK_TEST_NAMES)
    foreach(test_name IN LISTS test_names)
      get_target_property(uses_gtest_runner ${test_name} ZLINK_TEST_USES_GTEST_RUNNER)
      if(NOT uses_gtest_runner)
        target_compile_definitions(${test_name} PRIVATE main=${test_name}_main)
        string(APPEND table "ZLINK_TEST_PROGRAM_ENTRY (${test_name}, ${test_name}_main)\n")
        continue()
      endif()
      get_target_property(case_files ${test_name} ZLINK_TEST_CASE_FILES)
      if(NOT case_files)
        get_target_property(case_files ${test_name} SOURCES)
        list(FILTER case_files EXCLUDE REGEX "tests/support/")
      endif()
      string(APPEND table "ZLINK_TEST_PROGRAM_ENTRY (${test_name}, nullptr")
      foreach(case_file IN LISTS case_files)
        get_filename_component(file_name "${case_file}" NAME)
        # The program tells the cases of two tests apart by this name alone.
        if(file_name IN_LIST program_case_files)
          message(FATAL_ERROR "Two tests of ${program} have a source named ${file_name}")
        endif()
        list(APPEND program_case_files "${file_name}")
        string(APPEND table ", \"${file_name}\"")
      endforeach()
      string(APPEND table ")\n")
    endforeach()
    file(CONFIGURE
      OUTPUT "${CMAKE_CURRENT_BINARY_DIR}/test-programs/${program}/test_programs.inc"
      CONTENT "${table}" @ONLY)
  endforeach()
endfunction()

# Appends "<test>|<executable>" to ZLINK_TEST_COMMANDS for the tests of a directory, and of the
# directories below it, that call add_test() themselves. Such a test has the name of its executable
# or that name, "_" and a suffix.
function(zlink_framework_cpp_find_own_test_commands registered directory)
  get_property(test_names DIRECTORY "${directory}" PROPERTY TESTS)
  list(REMOVE_ITEM test_names ${registered})
  get_property(targets DIRECTORY "${directory}" PROPERTY BUILDSYSTEM_TARGETS)
  foreach(target IN LISTS targets)
    get_target_property(type ${target} TYPE)
    if(type STREQUAL "EXECUTABLE")
      foreach(test_name IN LISTS test_names)
        string(FIND "${test_name}_" "${target}_" position)
        if(position EQUAL 0)
          set_property(GLOBAL APPEND PROPERTY ZLINK_TEST_COMMANDS "${test_name}|${target}")
        endif()
      endforeach()
    endif()
  endforeach()
  get_property(subdirectories DIRECTORY "${directory}" PROPERTY SUBDIRECTORIES)
  foreach(subdirectory IN LISTS subdirectories)
    zlink_framework_cpp_find_own_test_commands("${registered}" "${subdirectory}")
  endforeach()
endfunction()

function(zlink_framework_cpp_pick_tests)
  get_property(registered GLOBAL PROPERTY ZLINK_TEST_COMMANDS)
  list(TRANSFORM registered REPLACE "\\|.*$" "")
  zlink_framework_cpp_find_own_test_commands("${registered}" "${CMAKE_CURRENT_SOURCE_DIR}")
  set(picked "")
  get_property(commands GLOBAL PROPERTY ZLINK_TEST_COMMANDS)
  foreach(command IN LISTS commands)
    string(REGEX MATCH "^([^|]*)\\|(.*)$" _ "${command}")
    set(test_name "${CMAKE_MATCH_1}")
    set(target "${CMAKE_MATCH_2}")
    if(TARGET "${target}" AND (test_name MATCHES "${ZLINK_FRAMEWORK_CPP_ONLY_TESTS}" OR
        target MATCHES "${ZLINK_FRAMEWORK_CPP_ONLY_TESTS}"))
      list(APPEND picked "${target}")
    endif()
  endforeach()
  if(NOT picked)
    message(FATAL_ERROR
      "ZLINK_FRAMEWORK_CPP_ONLY_TESTS=${ZLINK_FRAMEWORK_CPP_ONLY_TESTS} matches no test that has an executable")
  endif()
  list(REMOVE_DUPLICATES picked)
  set(executables "")
  foreach(target IN LISTS picked)
    get_target_property(program ${target} ZLINK_TEST_PROGRAM)
    if(program)
      zlink_framework_cpp_link_into_test_program(${program} ${target})
      set_property(TARGET ${program} APPEND PROPERTY ZLINK_TEST_NAMES ${target})
      list(APPEND executables ${program})
    else()
      list(APPEND executables ${target})
    endif()
  endforeach()
  list(REMOVE_DUPLICATES executables)
  add_custom_target(zlink_cpp_picked_tests)
  add_dependencies(zlink_cpp_picked_tests ${executables})
  list(JOIN picked ", " picked_names)
  message(STATUS "zlink_cpp_picked_tests builds: ${picked_names}")
endfunction()

# Compiles the sources of an executable's tests in batches, in the order in which the tests were added.
function(zlink_framework_cpp_batch_test_sources program)
  get_target_property(test_targets ${program} ZLINK_TEST_BATCHED_TARGETS)
  if(NOT test_targets)
    return()
  endif()
  set(sources "")
  set(tests "")
  set(properties INCLUDE_DIRECTORIES COMPILE_DEFINITIONS COMPILE_OPTIONS LINK_LIBRARIES
    MANUALLY_ADDED_DEPENDENCIES)
  foreach(property IN LISTS properties)
    set(all_${property} "")
  endforeach()
  foreach(test_target IN LISTS test_targets)
    get_target_property(test_sources ${test_target} SOURCES)
    get_target_property(source_dir ${test_target} SOURCE_DIR)
    foreach(source IN LISTS test_sources)
      get_filename_component(source "${source}" ABSOLUTE BASE_DIR "${source_dir}")
      list(APPEND sources "${source}")
      list(APPEND tests ${test_target})
    endforeach()
    foreach(property IN LISTS properties)
      get_target_property(values ${test_target} ${property})
      if(values)
        list(APPEND all_${property} ${values})
      endif()
    endforeach()
  endforeach()
  # The batch itself renames the main of each test.
  list(FILTER all_COMPILE_DEFINITIONS EXCLUDE REGEX "^main=")
  foreach(property IN LISTS properties)
    list(REMOVE_DUPLICATES all_${property})
  endforeach()

  zlink_framework_cpp_number_batches(numbers ${sources})
  foreach(source test number IN ZIP_LISTS sources tests numbers)
    list(APPEND batch_numbers ${number})
    list(APPEND batch_${number}_sources "${source}")
    string(APPEND batch_${number}_entries "${test}|${source}\n")
  endforeach()
  list(REMOVE_DUPLICATES batch_numbers)
  # Without this the batches would wait until the libraries of the tests are built.
  set(explicit_only "")
  if(CMAKE_GENERATOR MATCHES "Ninja" AND CMAKE_VERSION VERSION_GREATER_EQUAL 3.27)
    set(explicit_only DEPENDS_EXPLICIT_ONLY)
  endif()
  set(write_batch "${ZLINK_FRAMEWORK_CPP_DIR}/cmake/zlink-cpp-write-test-batch.cmake")
  set(batches "")
  foreach(number IN LISTS batch_numbers)
    set(batch "${CMAKE_CURRENT_BINARY_DIR}/test-programs/${program}/batch_${number}.cpp")
    file(CONFIGURE OUTPUT "${batch}.txt" CONTENT "${batch_${number}_entries}" @ONLY)
    add_custom_command(OUTPUT "${batch}"
      COMMAND ${CMAKE_COMMAND} "-DOUTPUT=${batch}" "-DENTRIES=${batch}.txt" -P "${write_batch}"
      DEPENDS ${batch_${number}_sources} "${batch}.txt" "${write_batch}"
      COMMENT "Writing ${program} batch ${number}"
      VERBATIM ${explicit_only})
    list(APPEND batches "${batch}")
  endforeach()

  set(batch_target ${program}_batches)
  add_library(${batch_target} OBJECT ${batches})
  target_include_directories(${batch_target} PRIVATE ${all_INCLUDE_DIRECTORIES})
  target_compile_definitions(${batch_target} PRIVATE ${all_COMPILE_DEFINITIONS})
  target_compile_options(${batch_target} PRIVATE ${all_COMPILE_OPTIONS})
  target_link_libraries(${batch_target} PRIVATE ${all_LINK_LIBRARIES})
  if(all_MANUALLY_ADDED_DEPENDENCIES)
    add_dependencies(${batch_target} ${all_MANUALLY_ADDED_DEPENDENCIES})
  endif()
  target_link_libraries(${program} PRIVATE ${batch_target})
endfunction()

function(zlink_framework_cpp_finish_test_programs)
  if(NOT "${ZLINK_FRAMEWORK_CPP_ONLY_TESTS}" STREQUAL "")
    zlink_framework_cpp_pick_tests()
  endif()
  zlink_framework_cpp_write_test_program_tables()
  if(ZLINK_FRAMEWORK_CPP_BATCH_KB GREATER 0)
    get_property(programs DIRECTORY PROPERTY ZLINK_TEST_PROGRAMS)
    foreach(program IN LISTS programs)
      zlink_framework_cpp_batch_test_sources(${program})
    endforeach()
  endif()
endfunction()
# The directory's last command, so that it sees every test and its final sources.
cmake_language(DEFER CALL zlink_framework_cpp_finish_test_programs)
