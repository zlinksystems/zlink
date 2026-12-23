# SPDX-License-Identifier: MPL-2.0
add_executable(test_zlink_quic_interop_server EXCLUDE_FROM_ALL
  "${CMAKE_CURRENT_LIST_DIR}/test_zlink_quic_interop_server.cpp")
target_include_directories(test_zlink_quic_interop_server PRIVATE "${CMAKE_CURRENT_SOURCE_DIR}/integration")
target_link_libraries(test_zlink_quic_interop_server PRIVATE testutil)
