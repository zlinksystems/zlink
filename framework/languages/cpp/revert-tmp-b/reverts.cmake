# Temporary: one small executable per reverted rule. Never part of the change.
# A changed source is compiled again and linked before the library, which then keeps its own copy out.
set(D ${CMAKE_CURRENT_LIST_DIR})
set(T ${ZLINK_FRAMEWORK_CPP_DIR}/tests)
set(U ${T}/Zlink.Framework.UnitTests)
set(S ${ZLINK_FRAMEWORK_CPP_DIR}/framework/src/runtime/locations)
set(names)
function(revert_objects name)
  add_library(${name} OBJECT EXCLUDE_FROM_ALL ${ARGN})
  zlink_framework_cpp_configure_m6_objects(${name})
  target_link_libraries(${name} PRIVATE GTest::gmock GTest::gtest zlink::framework)
  target_include_directories(${name} PRIVATE ${S})
  zlink_framework_cpp_add_boost_headers(${name})
  target_compile_options(${name} PRIVATE -UNDEBUG -Wno-error)
endfunction()
revert_objects(revertb_main ${T}/support/zlink_gtest_runner.cpp ${T}/support/zlink_test_main.cpp)
revert_objects(revertb_allocation ${T}/support/allocation_counter.cpp)
foreach(dir IN LISTS REVERTB_NAMES)
  if(EXISTS ${D}/${dir}/include)
    # A changed header: compile again everything whose behaviour it carries, the tests included.
    revert_objects(revertb_objects_${dir} ${S}/provider_location_repository.cpp
      ${S}/in_memory_location_store.cpp ${S}/location_runtime.cpp ${S}/location_store_format.cpp
      ${U}/test_cpp_framework_opaque_store_descriptor_observation.cpp
      ${U}/test_cpp_framework_opaque_store_startup_claim.cpp
      ${U}/test_cpp_framework_owner_token_release_wait.cpp)
    target_include_directories(revertb_objects_${dir} BEFORE PRIVATE ${D}/${dir}/include)
    set(tests)
  else()
    file(GLOB source ${D}/${dir}/*.cpp)
    revert_objects(revertb_objects_${dir} ${source})
    if(dir MATCHES "discarded-waits|runtime-tests")
      set(tests $<TARGET_OBJECTS:test_cpp_framework_location_runtime> $<TARGET_OBJECTS:revertb_allocation>)
    else()
      set(tests $<TARGET_OBJECTS:test_cpp_framework_location_store_format>
        $<TARGET_OBJECTS:test_cpp_framework_discarded_authority>
        $<TARGET_OBJECTS:test_cpp_framework_opaque_store_providers>)
    endif()
  endif()
  add_executable(revertb_${dir} EXCLUDE_FROM_ALL $<TARGET_OBJECTS:revertb_objects_${dir}> ${tests}
    $<TARGET_OBJECTS:revertb_main>)
  target_link_options(revertb_${dir} PRIVATE LINKER:--allow-multiple-definition)
  target_link_libraries(revertb_${dir} PRIVATE GTest::gmock GTest::gtest zlink::framework
    zlink::framework_provider_abstractions zlink::cpp protobuf::libprotobuf
    nlohmann_json::nlohmann_json opentelemetry-cpp::api opentelemetry-cpp::metrics Threads::Threads)
  target_compile_options(revertb_${dir} PRIVATE -UNDEBUG)
  list(APPEND names revertb_${dir})
endforeach()
list(LENGTH REVERTB_NAMES revertb_count)
add_custom_target(revertb_all DEPENDS ${names})
zlink_framework_cpp_add_test(NAME revertb_all
  COMMAND bash ${D}/run.sh $<TARGET_FILE_DIR:revertb_00-provider> ${revertb_count}
  LABELS "framework-unit" TIER unit TIMEOUT 1500)
