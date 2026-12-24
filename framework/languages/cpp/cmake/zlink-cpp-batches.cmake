# Reading headers and expanding their templates is most of every compile, and the sources of one target
# read mostly the same headers. With ZLINK_FRAMEWORK_CPP_BATCH_KB they compile together, in batches of up
# to that many KB: the time and the memory of a compile follow the size of its sources, not their number.
#
# File-local names of the sources in a batch must differ. A clash is a compile error.

# Sets <out> to a list with the batch number of each source, in the order given.
function(zlink_framework_cpp_number_batches out)
  set(numbers "")
  set(number 1)
  set(batch_kb 0)
  foreach(source IN LISTS ARGN)
    file(SIZE "${source}" source_kb)
    math(EXPR source_kb "${source_kb} / 1024 + 1")
    math(EXPR filled_kb "${batch_kb} + ${source_kb}")
    if(batch_kb AND filled_kb GREATER ZLINK_FRAMEWORK_CPP_BATCH_KB)
      math(EXPR number "${number} + 1")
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
