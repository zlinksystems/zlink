# Temporary: one small executable per reverted rule. Never part of the change.
# A changed source is compiled again and linked before the library, which then keeps its own copy out.
set(D ${CMAKE_CURRENT_LIST_DIR})
set(T ${ZLINK_FRAMEWORK_CPP_DIR}/tests)
set(names)
function(reverto_objects name)
  add_library(${name} OBJECT EXCLUDE_FROM_ALL ${ARGN})
  zlink_framework_cpp_configure_m6_objects(${name})
  target_link_libraries(${name} PRIVATE GTest::gmock GTest::gtest zlink::framework)
  target_include_directories(${name} PRIVATE ${ZLINK_FRAMEWORK_CPP_DIR}/framework/src/runtime/stateful)
  zlink_framework_cpp_add_boost_headers(${name})
  target_compile_options(${name} PRIVATE -UNDEBUG -Wno-error)
endfunction()
reverto_objects(reverto_main ${T}/support/zlink_gtest_runner.cpp ${T}/support/zlink_test_main.cpp)
foreach(dir IN LISTS REVERTO_NAMES)
  file(GLOB source ${D}/${dir}/*.cpp)
  reverto_objects(reverto_objects_${dir} ${source})
  add_executable(reverto_${dir} EXCLUDE_FROM_ALL $<TARGET_OBJECTS:reverto_objects_${dir}>
    $<TARGET_OBJECTS:test_cpp_framework_instance_spot_arrival_order> $<TARGET_OBJECTS:reverto_main>)
  target_link_options(reverto_${dir} PRIVATE LINKER:--allow-multiple-definition)
  target_link_libraries(reverto_${dir} PRIVATE GTest::gmock GTest::gtest zlink::framework
    zlink::framework_provider_abstractions zlink::cpp protobuf::libprotobuf
    nlohmann_json::nlohmann_json opentelemetry-cpp::api opentelemetry-cpp::metrics Threads::Threads)
  target_compile_options(reverto_${dir} PRIVATE -UNDEBUG)
  list(APPEND names reverto_${dir})
endforeach()
list(LENGTH REVERTO_NAMES reverto_count)
add_custom_target(reverto_all DEPENDS ${names})
zlink_framework_cpp_add_test(NAME reverto_all
  COMMAND bash ${D}/run.sh $<TARGET_FILE_DIR:reverto_00-batch> ${reverto_count} ${D}/expected
  LABELS "framework-unit" TIER unit TIMEOUT 1700)
