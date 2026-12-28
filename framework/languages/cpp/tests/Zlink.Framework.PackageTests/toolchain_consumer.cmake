# Builds small applications against a prebuilt package with toolchains that fit it and with ones that
# do not. The first must build and run. The others must stop at the compiler with the reason, or, when
# they can work, show it and still build and run.
# package-prebuilt.sh calls this for the unpacked archive.
foreach(required IN ITEMS ZLINK_TOOLCHAIN_PREFIX_PATH ZLINK_TOOLCHAIN_BUILD_DIR)
  if(NOT DEFINED ${required})
    message(FATAL_ERROR "${required} is required")
  endif()
endforeach()
if(NOT DEFINED ZLINK_TOOLCHAIN_CXX_COMPILER)
  set(ZLINK_TOOLCHAIN_CXX_COMPILER c++)
endif()
string(REPLACE ";" "\\;" prefix_path "${ZLINK_TOOLCHAIN_PREFIX_PATH}")
list(GET ZLINK_TOOLCHAIN_PREFIX_PATH 0 installed_prefix)
set(ninja -G Ninja "-DCMAKE_CXX_COMPILER=${ZLINK_TOOLCHAIN_CXX_COMPILER}")
if(WIN32)
  set(runtime_environment "PATH=${installed_prefix}/bin;$ENV{PATH}")
elseif(APPLE)
  set(runtime_environment "DYLD_LIBRARY_PATH=${installed_prefix}/lib")
else()
  set(runtime_environment "LD_LIBRARY_PATH=${installed_prefix}/lib")
endif()
function(configure_app name)
  file(REMOVE_RECURSE "${ZLINK_TOOLCHAIN_BUILD_DIR}/${name}")
  execute_process(
    COMMAND "${CMAKE_COMMAND}" -S "${CMAKE_CURRENT_FUNCTION_LIST_DIR}/toolchain_consumer"
      -B "${ZLINK_TOOLCHAIN_BUILD_DIR}/${name}" "-DCMAKE_PREFIX_PATH=${prefix_path}" ${ARGN}
    RESULT_VARIABLE result OUTPUT_VARIABLE output ERROR_VARIABLE output)
  if(NOT result EQUAL 0)
    message(FATAL_ERROR "${name}: configure failed\n${output}")
  endif()
endfunction()

function(build_app name target configuration result_variable output_variable)
  execute_process(
    COMMAND "${CMAKE_COMMAND}" --build "${ZLINK_TOOLCHAIN_BUILD_DIR}/${name}"
      --config "${configuration}" --target "${target}"
    RESULT_VARIABLE result OUTPUT_VARIABLE output ERROR_VARIABLE output)
  set(${result_variable} "${result}" PARENT_SCOPE)
  set(${output_variable} "${output}" PARENT_SCOPE)
endfunction()

function(expect_works name target configuration)
  build_app("${name}" "${target}" "${configuration}" result output)
  if(NOT result EQUAL 0)
    message(FATAL_ERROR "${name} ${target} ${configuration}: build failed\n${output}")
  endif()
  # The single-config generator puts the program in the build folder, the other in a folder below.
  find_program(program "${target}" NO_CACHE NO_DEFAULT_PATH REQUIRED
    PATHS "${ZLINK_TOOLCHAIN_BUILD_DIR}/${name}/${configuration}" "${ZLINK_TOOLCHAIN_BUILD_DIR}/${name}")
  execute_process(COMMAND "${CMAKE_COMMAND}" -E env "${runtime_environment}" "${program}"
    RESULT_VARIABLE result TIMEOUT 30)
  if(NOT result EQUAL 0)
    message(FATAL_ERROR "${name} ${target} ${configuration}: the program ended with ${result}")
  endif()
  message(STATUS "${name} ${target} ${configuration}: works")
endfunction()

function(check_reasons case output)
  foreach(reason IN LISTS ARGN)
    string(FIND "${output}" "${reason}" position)
    if(position EQUAL -1)
      message(FATAL_ERROR "${case}: the reason lacks \"${reason}\"\n${output}")
    endif()
  endforeach()
endfunction()

function(expect_told name target configuration)
  build_app("${name}" "${target}" "${configuration}" result output)
  check_reasons("${name} ${target} ${configuration}" "${output}" ${ARGN})
  message(STATUS "${name} ${target} ${configuration}: told")
  expect_works("${name}" "${target}" "${configuration}")
endfunction()

function(expect_refused name target configuration)
  build_app("${name}" "${target}" "${configuration}" result output)
  if(result EQUAL 0)
    message(FATAL_ERROR "${name} ${target} ${configuration}: built, and must be refused")
  endif()
  check_reasons("${name} ${target} ${configuration}" "${output}" ${ARGN})
  # The reason must come before the errors that the toolchain causes in the other headers.
  string(REGEX MATCH "error( [A-Z]+[0-9]+)?:[^\n]*" first_error "${output}")
  if(NOT first_error MATCHES "The prebuilt ZLink libraries")
    message(FATAL_ERROR "${name} ${target} ${configuration}: another error comes first\n${output}")
  endif()
  message(STATUS "${name} ${target} ${configuration}: refused")
endfunction()

foreach(configuration IN ITEMS Release RelWithDebInfo)
  configure_app(${configuration} ${ninja} -DCMAKE_BUILD_TYPE=${configuration})
  expect_works(${configuration} connector_app ${configuration})
endforeach()

function(expect_framework_exit mode)
  build_app(framework-exit framework_app Release result output)
  if(NOT result EQUAL 0)
    message(FATAL_ERROR "framework-exit ${mode}: build failed\n${output}")
  endif()
  find_program(program framework_app NO_CACHE NO_DEFAULT_PATH REQUIRED
    PATHS "${ZLINK_TOOLCHAIN_BUILD_DIR}/framework-exit/Release"
          "${ZLINK_TOOLCHAIN_BUILD_DIR}/framework-exit")
  execute_process(COMMAND "${CMAKE_COMMAND}" -E env "${runtime_environment}"
                  "${program}" "${mode}"
    RESULT_VARIABLE result TIMEOUT 10)
  if(NOT result EQUAL 0)
    message(FATAL_ERROR "framework-exit ${mode}: the process ended with ${result}")
  endif()
  message(STATUS "framework-exit ${mode}: works")
endfunction()

configure_app(framework-exit ${ninja} -DCMAKE_BUILD_TYPE=Release
  -DZLINK_TOOLCHAIN_FRAMEWORK=ON)
expect_framework_exit(process-exit)
expect_framework_exit(process-exit-after-host)

if(WIN32)
  set(debug_reason "MSVC Debug runtime" "RelWithDebInfo" "CMAKE_MSVC_RUNTIME_LIBRARY")
  configure_app(debug-md ${ninja} -DCMAKE_BUILD_TYPE=Debug -DZLINK_TOOLCHAIN_FRAMEWORK=ON
    -DCMAKE_MSVC_RUNTIME_LIBRARY=MultiThreadedDLL)
  expect_works(debug-md connector_app Debug)
  expect_works(debug-md framework_app Debug)
  expect_works(debug-md etcd_app Debug)
  configure_app(debug ${ninja} -DCMAKE_BUILD_TYPE=Debug -DZLINK_TOOLCHAIN_FRAMEWORK=ON)
  expect_refused(debug connector_app Debug ${debug_reason})
  expect_refused(debug framework_app Debug ${debug_reason})
  configure_app(debug-static ${ninja} -DCMAKE_BUILD_TYPE=Debug
    -DCMAKE_MSVC_RUNTIME_LIBRARY=MultiThreadedDebug)
  expect_refused(debug-static connector_app Debug ${debug_reason})
  configure_app(debug-iterators ${ninja} -DCMAKE_BUILD_TYPE=Release
    "-DCMAKE_CXX_FLAGS=/EHsc /D_ITERATOR_DEBUG_LEVEL=1")
  expect_refused(debug-iterators connector_app Release "_ITERATOR_DEBUG_LEVEL 0" "_SECURE_SCL")
  configure_app(static ${ninja} -DCMAKE_BUILD_TYPE=Release
    -DCMAKE_MSVC_RUNTIME_LIBRARY=MultiThreaded)
  expect_told(static connector_app Release "static MSVC runtime" "CMAKE_MSVC_RUNTIME_LIBRARY")
  # Visual Studio chooses the configuration after CMake has run.
  configure_app(visual-studio -G "Visual Studio 17 2022" -A x64)
  expect_works(visual-studio connector_app Release)
  expect_works(visual-studio connector_app RelWithDebInfo)
  expect_refused(visual-studio connector_app Debug ${debug_reason})
  return()
endif()

configure_app(debug ${ninja} -DCMAKE_BUILD_TYPE=Debug -DZLINK_TOOLCHAIN_FRAMEWORK=ON)
expect_works(debug connector_app Debug)
expect_works(debug framework_app Debug)
expect_works(debug etcd_app Debug)

if(APPLE)
  # The ZLink headers compile for the first version and not for the second.
  configure_app(old-target ${ninja} -DCMAKE_BUILD_TYPE=Release -DZLINK_TOOLCHAIN_FRAMEWORK=ON
    -DCMAKE_OSX_DEPLOYMENT_TARGET=14.0)
  expect_told(old-target connector_app Release "need macOS" "CMAKE_OSX_DEPLOYMENT_TARGET")
  expect_told(old-target framework_app Release "need macOS" "CMAKE_OSX_DEPLOYMENT_TARGET")
  configure_app(too-old-target ${ninja} -DCMAKE_BUILD_TYPE=Release -DZLINK_TOOLCHAIN_FRAMEWORK=ON
    -DCMAKE_OSX_DEPLOYMENT_TARGET=11.0)
  expect_refused(too-old-target connector_app Release "need macOS" "CMAKE_OSX_DEPLOYMENT_TARGET")
  expect_refused(too-old-target framework_app Release "need macOS" "CMAKE_OSX_DEPLOYMENT_TARGET")
  return()
endif()

find_program(clang NAMES clang++ NO_CACHE)
if(clang)
  configure_app(clang -G Ninja "-DCMAKE_CXX_COMPILER=${clang}" -DCMAKE_BUILD_TYPE=Debug)
  expect_works(clang connector_app Debug)
endif()
# This machine is new enough for the package. A copy of the headers that asks for more stands for an
# older machine.
function(configure_older_machine name macro)
  set(headers "${ZLINK_TOOLCHAIN_BUILD_DIR}/${name}-headers")
  file(REMOVE_RECURSE "${headers}")
  file(COPY "${installed_prefix}/include/zlink" DESTINATION "${headers}")
  set(header "${headers}/zlink/stream_connector/detail/package_requirements.hpp")
  file(READ "${header}" text)
  string(REGEX REPLACE "(${macro}) < [0-9]+" "\\1 < 99999" text "${text}")
  file(WRITE "${header}" "${text}")
  configure_app(${name} ${ninja} -DCMAKE_BUILD_TYPE=Release -DZLINK_TOOLCHAIN_FRAMEWORK=ON
    "-DZLINK_TOOLCHAIN_HEADERS=${headers}" ${ARGN})
endfunction()

configure_older_machine(old-glibc __GLIBC_MINOR__)
expect_refused(old-glibc connector_app Release "need glibc 2.")
expect_refused(old-glibc framework_app Release "need glibc 2.")
# The headers of an older GCC do not tell which libstdc++.so the link uses, so this is a notice.
configure_older_machine(old-gcc _GLIBCXX_RELEASE)
expect_told(old-gcc connector_app Release "need the libstdc++.so of GCC")
if(clang)
  configure_older_machine(old-gcc-clang _GLIBCXX_RELEASE "-DCMAKE_CXX_COMPILER=${clang}")
  expect_told(old-gcc-clang connector_app Release "need the libstdc++.so of GCC")
endif()
