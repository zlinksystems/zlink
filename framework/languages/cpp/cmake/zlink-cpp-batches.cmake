# Reading headers and expanding their templates is most of every compile, and the sources of one target
# read mostly the same headers. With ZLINK_FRAMEWORK_CPP_BATCH_KB they compile together, in batches of up
# to that many KB: the time and the memory of a compile follow the size of its sources, not their number.
#
# File-local names of the sources in a batch must differ. A clash can fail to compile: rename one, or add
# its source to the list below. The sizes are read when CMake configures.

# These compile alone: a file-local name of theirs is also one of another source. Of the two
# spot_handler_same_name sources that is what the test is about.
set(ZLINK_FRAMEWORK_CPP_UNBATCHED_SOURCES
  connector/core/src/runtime/calls/zlink_stream_calls.cpp
  tests/Zlink.Framework.UnitTests/test_cpp_framework_channel_core_admission.cpp
  tests/Zlink.Framework.UnitTests/test_cpp_framework_channel_reply_admission.cpp
  tests/Zlink.Framework.UnitTests/test_cpp_framework_channel_shutdown_reply_timeout.cpp
  tests/Zlink.Framework.UnitTests/test_cpp_framework_dispatch_failure_flow.cpp
  tests/Zlink.Framework.UnitTests/test_cpp_framework_fanout_subscription.cpp
  tests/Zlink.Framework.UnitTests/test_cpp_framework_relocation_publish_receive.cpp
  tests/Zlink.Framework.UnitTests/test_cpp_framework_route_mesh_placement_conformance.cpp
  tests/Zlink.Framework.UnitTests/test_cpp_framework_same_node_duplicate_bind.cpp
  tests/Zlink.Framework.UnitTests/test_cpp_framework_spot_handler_same_name_first.cpp
  tests/Zlink.Framework.UnitTests/test_cpp_framework_spot_handler_same_name_second.cpp
  tests/Zlink.Framework.UnitTests/test_cpp_framework_spot_reincarnate_conformance.cpp
  tests/Zlink.Framework.UnitTests/test_cpp_framework_spot_relocation_single_execution.cpp
  tests/Zlink.Framework.UnitTests/test_cpp_framework_spot_subscribe.cpp)
list(TRANSFORM ZLINK_FRAMEWORK_CPP_UNBATCHED_SOURCES PREPEND "${ZLINK_FRAMEWORK_CPP_DIR}/")
foreach(source IN LISTS ZLINK_FRAMEWORK_CPP_UNBATCHED_SOURCES)
  if(NOT EXISTS "${source}")
    message(FATAL_ERROR "ZLINK_FRAMEWORK_CPP_UNBATCHED_SOURCES names a source that does not exist: ${source}")
  endif()
endforeach()

# Sets <out> to a list with the batch number of each source, in the order given.
function(zlink_framework_cpp_number_batches out)
  set(numbers "")
  set(number 1)
  set(last_number 1)
  set(batch_kb 0)
  foreach(source IN LISTS ARGN)
    if("${source}" IN_LIST ZLINK_FRAMEWORK_CPP_UNBATCHED_SOURCES)
      math(EXPR last_number "${last_number} + 1")
      list(APPEND numbers ${last_number})
      continue()
    endif()
    file(SIZE "${source}" source_kb)
    math(EXPR source_kb "${source_kb} / 1024 + 1")
    math(EXPR filled_kb "${batch_kb} + ${source_kb}")
    if(batch_kb AND filled_kb GREATER ZLINK_FRAMEWORK_CPP_BATCH_KB)
      math(EXPR last_number "${last_number} + 1")
      set(number ${last_number})
      set(filled_kb ${source_kb})
    endif()
    set(batch_kb ${filled_kb})
    list(APPEND numbers ${number})
  endforeach()
  set(${out} "${numbers}" PARENT_SCOPE)
endfunction()

# Sets <out> to the absolute paths of the .cpp files of a target, without generated ones.
function(zlink_framework_cpp_target_sources out target)
  get_target_property(target_sources ${target} SOURCES)
  get_target_property(source_dir ${target} SOURCE_DIR)
  set(sources "")
  foreach(source IN LISTS target_sources)
    get_filename_component(source "${source}" ABSOLUTE BASE_DIR "${source_dir}")
    cmake_path(IS_PREFIX CMAKE_BINARY_DIR "${source}" NORMALIZE generated)
    if(source MATCHES "\\.cpp$" AND EXISTS "${source}" AND NOT generated)
      list(APPEND sources "${source}")
    endif()
  endforeach()
  set(${out} "${sources}" PARENT_SCOPE)
endfunction()

# Batches every library and program of the current directory, except the tests that
# zlink-cpp-test-programs.cmake batches across targets. A source of two targets stays alone: a test that
# compiles a source of the library and links the library too would otherwise get everything else in the
# batch twice.
function(zlink_framework_cpp_batch_targets)
  get_property(targets DIRECTORY PROPERTY BUILDSYSTEM_TARGETS)
  set(seen "")
  set(shared "")
  foreach(target IN LISTS targets)
    zlink_framework_cpp_target_sources(${target}_sources ${target})
    foreach(source IN LISTS ${target}_sources)
      if("${source}" IN_LIST seen)
        list(APPEND shared "${source}")
      endif()
    endforeach()
    list(APPEND seen ${${target}_sources})
  endforeach()
  foreach(target IN LISTS targets)
    get_target_property(type ${target} TYPE)
    get_target_property(test_program ${target} ZLINK_TEST_PROGRAM)
    if(test_program OR NOT type MATCHES "^(STATIC_LIBRARY|SHARED_LIBRARY|OBJECT_LIBRARY|EXECUTABLE)$")
      continue()
    endif()
    set(sources ${${target}_sources})
    if(shared)
      list(REMOVE_ITEM sources ${shared})
    endif()
    list(LENGTH sources source_count)
    if(source_count LESS 2)
      continue()
    endif()
    zlink_framework_cpp_number_batches(numbers ${sources})
    foreach(source number IN ZIP_LISTS sources numbers)
      set_source_files_properties("${source}" PROPERTIES UNITY_GROUP "${number}")
    endforeach()
    # A source without a group stays alone.
    set_target_properties(${target} PROPERTIES UNITY_BUILD ON UNITY_BUILD_MODE GROUP)
  endforeach()
endfunction()
