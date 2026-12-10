# This include runs at project(), before the Framework targets are defined.
function(zlink_add_kind6_driver)
  add_executable(zlink_kind6 "${CMAKE_CURRENT_FUNCTION_LIST_DIR}/kind6.cpp")
  target_link_libraries(zlink_kind6 PRIVATE zlink::framework zlink::stream_e2e_client)
endfunction()

cmake_language(DEFER CALL zlink_add_kind6_driver)
