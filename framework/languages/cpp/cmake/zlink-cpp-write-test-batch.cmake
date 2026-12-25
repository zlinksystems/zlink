# Writes one source that compiles several test sources together:
#   cmake -DOUTPUT=<file> -DENTRIES=<file> -P zlink-cpp-write-test-batch.cmake
# Each line of ENTRIES is <test name>|<source>.
#
# The tests were written as separate files, so two of them may use one name for different things.
# Every header comes first, in the global namespace. After that the #include lines of a source do
# nothing, and the source itself can be read inside a namespace that no other source has.
#
# A source stays outside such a namespace when it opens a named namespace or specializes a template of
# the product at the start of a line, because both mean the global namespace. The names of these
# sources must differ within a batch; a clash is a compile error. The ones with a using directive for
# the whole file come last, because it stays in force for every source after them.
#
# A source that is alone needs no namespace, and its types keep the names they have without batches.
cmake_minimum_required(VERSION 3.20)

file(STRINGS "${ENTRIES}" entries)
list(LENGTH entries entry_count)
set(headers "")
set(separate "")
set(global "")
set(global_with_using "")
foreach(entry IN LISTS entries)
  string(REGEX MATCH "^([^|]*)\\|(.*)$" _ "${entry}")
  set(test_name "${CMAKE_MATCH_1}")
  set(source "${CMAKE_MATCH_2}")
  get_filename_component(source_dir "${source}" DIRECTORY)
  get_filename_component(source_name "${source}" NAME_WE)

  file(STRINGS "${source}" directives
    REGEX "^[ \t]*#[ \t]*(include|if|ifdef|ifndef|elif|else|endif)")
  foreach(directive IN LISTS directives)
    if(directive MATCHES "^[ \t]*#[ \t]*include[ \t]*\"([^\"]+)\"")
      get_filename_component(header "${source_dir}/${CMAKE_MATCH_1}" ABSOLUTE)
      if(EXISTS "${header}")
        set(directive "#include \"${header}\"")
      endif()
    endif()
    string(APPEND headers "${directive}\n")
  endforeach()

  # A test with a main of its own has it renamed (cmake/zlink-cpp-test-programs.cmake).
  set(include_source "#define main ${test_name}_main\n#include \"${source}\"\n#undef main\n")
  file(STRINGS "${source}" global_lines
    REGEX "^(namespace [A-Za-z_][A-Za-z0-9_:]*[ \t]*({.*)?$|template[ \t]*<>)")
  file(STRINGS "${source}" using_line REGEX "^using namespace " LIMIT_COUNT 1)
  if(global_lines AND using_line)
    string(APPEND global_with_using "${include_source}")
  elseif(global_lines OR entry_count EQUAL 1)
    string(APPEND global "${include_source}")
  else()
    set(own_namespace "zlink_test_source_${source_name}")
    string(APPEND separate "namespace ${own_namespace}\n{\n${include_source}}\n")
    file(STRINGS "${source}" main_line REGEX "^int main[ \t]*\\(" LIMIT_COUNT 1)
    if(main_line)
      string(APPEND separate
        "int ${test_name}_main (int argc, char **argv)\n"
        "{\n    return ${own_namespace}::${test_name}_main (argc, argv);\n}\n")
    endif()
  endif()
endforeach()

# Keeps the time of the file when nothing changed.
file(CONFIGURE OUTPUT "${OUTPUT}" CONTENT "${headers}\n${separate}${global}${global_with_using}" @ONLY)
