# The ordinary Framework build and the header-only PR job register the same test.
function(zlink_framework_cpp_add_terminator_inventory)
  find_package(Python3 REQUIRED COMPONENTS Interpreter)
  find_program(terminator_clang NAMES clang-18 REQUIRED)
  find_program(terminator_llvm_config NAMES llvm-config-18 REQUIRED)
  execute_process(COMMAND "${terminator_llvm_config}" --prefix
    OUTPUT_VARIABLE llvm_prefix OUTPUT_STRIP_TRAILING_WHITESPACE COMMAND_ERROR_IS_FATAL ANY)
  # Keep the scanner on the system Clang even under the Framework vcpkg toolchain.
  find_path(terminator_clang_include clang/Tooling/Tooling.h
    PATHS "${llvm_prefix}/include" NO_DEFAULT_PATH NO_CMAKE_FIND_ROOT_PATH REQUIRED)
  find_library(terminator_clang_cpp NAMES clang-cpp
    PATHS "${llvm_prefix}/lib" NO_DEFAULT_PATH NO_CMAKE_FIND_ROOT_PATH REQUIRED)
  find_library(terminator_llvm NAMES LLVM
    PATHS "${llvm_prefix}/lib" NO_DEFAULT_PATH NO_CMAKE_FIND_ROOT_PATH REQUIRED)

  set(directory "${CMAKE_CURRENT_FUNCTION_LIST_DIR}")
  get_filename_component(cpp "${directory}/../../.." ABSOLUTE)
  add_executable(test_cpp_framework_terminator_surface "${directory}/surface.cpp")
  target_compile_features(test_cpp_framework_terminator_surface PRIVATE cxx_std_20)
  target_include_directories(test_cpp_framework_terminator_surface SYSTEM PRIVATE "${terminator_clang_include}")
  target_link_libraries(test_cpp_framework_terminator_surface PRIVATE "${terminator_clang_cpp}" "${terminator_llvm}")

  add_test(
    NAME test_cpp_framework_terminator_inventory
    COMMAND "${Python3_EXECUTABLE}" "${directory}/check.py"
      "$<TARGET_FILE:test_cpp_framework_terminator_surface>" "${terminator_clang}"
      "${cpp}/common/include" "${cpp}/connector/core/include" "${cpp}/connector/e2e-client/include"
      "$<REMOVE_DUPLICATES:${ARGN}>"
    COMMAND_EXPAND_LISTS)
  set_tests_properties(test_cpp_framework_terminator_inventory PROPERTIES
    LABELS "contract;framework-contract"
    TIMEOUT 60)
endfunction()
