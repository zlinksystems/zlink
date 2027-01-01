# CMake build script for Zlink unit tests
cmake_minimum_required(VERSION 3.10)

include_directories(${CORE_TEST_INTERNAL_INCLUDE_DIRS})
add_compile_definitions(ZLINK_INTERNAL_BUILD=1 ZLINK_BUILD_TESTS=1)
# Internal class layouts must use the same configure probes as Core objects.
# Public helpers deliberately do not include this private configuration header.
get_target_property(CORE_TEST_BINARY_DIR test-core BINARY_DIR)
if(MSVC)
  add_compile_options("/FI${CORE_TEST_BINARY_DIR}/platform.hpp")
else()
  add_compile_options(-include "${CORE_TEST_BINARY_DIR}/platform.hpp")
endif()

set(unittests
    unittest_core_receive_wake_paths
    unittest_core_send_structure
    unittest_core_recv_ledger_structure
    unittest_recv_record_parts
    unittest_core_close_race_safety
    unittest_pipe_wake_delivery
    unittest_auto_hwm_physical_attempt
    unittest_auto_hwm_incremental_plan
    unittest_zmp_engine_controls
    unittest_pubsub_raw_hwm
    unittest_ws_transport_config
    unittest_ws_read_completion
    unittest_poller_progress_under_ready_input
    unittest_single_lane_accounting
    unittest_submit_errors
    unittest_submit_retry
    unittest_router_message_envelope
    unittest_complete_record_admission
    unittest_send_credit_wait
    unittest_router_pipe_contract
    unittest_router_probe_progress
    unittest_router_probe_real_listener
    unittest_xsub_pipe_termination
    unittest_router_peer_weight
    unittest_recv_admission
    unittest_receive_metadata
    unittest_subscribe_record
    unittest_publish_rollback
    unittest_monitor_ready_drain
    unittest_stream_disconnect_order
    unittest_stream_monitor_ready
    unittest_stream_blocking_disconnect
    unittest_proxy_metadata
    unittest_proxy_close
    unittest_monitor_queue_accounting
    unittest_monitor_close_socket
    unittest_monitor_event_wake
    unittest_zmp_pair_lifecycle
    unittest_ws_metadata
    unittest_phase3_request_reply_owners
    unittest_inproc_unbind_peer_async
    unittest_inproc_reconnect_close
    unittest_inproc_pending_owner
    unittest_flow_state_socket
    unittest_flow_state_monitor
    unittest_ctx_lifecycle
    unittest_router_receive_queue
    unittest_receive_transaction
    unittest_ypipe
    unittest_poller
    unittest_socket_poller
    unittest_poller_close_observation
    unittest_mutex
    unittest_mtrie
    unittest_ip_resolver
    unittest_ipc_address
    unittest_zmp_decoder
    unittest_zmp_contract_edges
    unittest_raw_decoder
    unittest_msg_auxiliary
    unittest_msg_view
    unittest_msg_relocation
    unittest_ctx_runtime
    unittest_connect_io_thread_choice
    unittest_socket_runtime
    unittest_close_pin_admission
    unittest_refused_submit_single_turn
    unittest_recv_monitor_close_admission
    unittest_typed_option
    unittest_public_contract_headers
    unittest_socket_completion_queue
    unittest_correlation_waiter_scan
    unittest_request_completion_notification
    unittest_request_timeout_scheduler
    unittest_result_enum_mapping
    unittest_auto_hwm_policy
    unittest_flow_state_frame
    unittest_pipe_byte_charge
    unittest_asio_connecter_connect_drain
    unittest_asio_closing_connections
    unittest_asio_listener_accept_drain
    unittest_accepted_handshake_term
    unittest_close_linger
    unittest_asio_write_turn_policy
    unittest_asio_transport_writev_lifetime
    unittest_control_runtime
    unittest_timer_api
    unittest_unreliable_channel_queue
    unittest_stream_unreliable_outbox)

if(UNIX)
  list(APPEND unittests unittest_asio_socket_cloexec)
endif()

if(CMAKE_SYSTEM_NAME STREQUAL "Linux")
  # Count the existing epoch observation without instrumenting production Core.
  list(APPEND unittests unittest_request_writable_registration)
  list(APPEND unittests unittest_connect_io_thread_placement)
  # Count msg_t moves on the receive path the same way.
  list(APPEND unittests unittest_recv_part_moves)
endif()

# This binary contains several independent socket contracts whose aggregate
# runtime exceeds the per-test CTest deadline on Windows. Keep the executable
# shared, but register each existing selector separately on Windows so other
# platforms retain their established aggregate gate.
if(WIN32)
  set(flow_state_socket_cases
    test_unsupported_socket_types_report_not_supported
    test_invalid_state_is_rejected
    test_remote_pause_blocks_sender_and_resume_releases_it
    test_local_hwm_and_remote_pause_are_independent
    test_pause_mid_multipart_preserves_atomicity
    test_duplicate_and_stale_frames_are_ignored
    test_new_and_reconnected_pairs_receive_the_latest_state
    test_flow_state_epoch_edge_cases
    test_generation_change_resets_the_epoch_sequence
    test_flow_frame_cannot_complete_a_truncated_reply
    test_epoch_zero_is_refused_by_the_pipe_command
    test_epoch_wraparound_forces_a_new_connection_generation
    test_flow_frame_before_registration_is_promoted_after_validation
    test_resume_rereads_credit_published_before_the_waiter_was_armed
    test_router_peer_state_reports_remote_pause
    test_flow_frame_before_reply_is_consumed_on_a_local_pair
    test_peer_weight_change_does_not_leak_to_public_receive
    test_inproc_peer_weight_is_owner_control_in_both_directions
    test_peer_weight_update_is_safe_for_async_readers
    test_pair_replacement_keeps_exact_peer_weight_state
    test_flow_frame_uses_count_selected_control_lane
    test_router_routing_id_part_holds_message_atomicity_across_pause
    test_resume_while_hwm_full_still_recovers_through_byte_credit
    test_stale_flow_state_command_cannot_override_a_newer_epoch
    test_no_application_recv_returns_a_flow_frame)

  # A misspelled or duplicated selector otherwise runs zero Unity cases and
  # exits successfully. Derive the authoritative sequence from the source and
  # fail configure unless the CTest registry covers it exactly once, in order.
  file(
    STRINGS "${CMAKE_CURRENT_SOURCE_DIR}/unittest_flow_state_socket.cpp"
    flow_state_socket_case_lines
    REGEX "^[ \t]*RUN_FLOW_CASE \\([A-Za-z0-9_]+\\);")
  set(flow_state_socket_source_cases)
  foreach(case_line IN LISTS flow_state_socket_case_lines)
    string(
      REGEX REPLACE
      "^[ \t]*RUN_FLOW_CASE \\(([A-Za-z0-9_]+)\\);.*$"
      "\\1"
      case_name
      "${case_line}")
    list(APPEND flow_state_socket_source_cases "${case_name}")
  endforeach()
  if(NOT "${flow_state_socket_source_cases}" STREQUAL
         "${flow_state_socket_cases}")
    message(
      FATAL_ERROR
      "unittest_flow_state_socket split case coverage mismatch.\n"
      "Registered: ${flow_state_socket_cases}\n"
      "Source: ${flow_state_socket_source_cases}")
  endif()
endif()

# The cases create hundreds of contexts, so together they can reach the time
# limit on a loaded Windows host. Register one test per case, read from the
# source so that no case is left out.
set(inproc_pending_owner_source
    "${CMAKE_CURRENT_SOURCE_DIR}/unittest_inproc_pending_owner.cpp")
set_property(DIRECTORY APPEND PROPERTY CMAKE_CONFIGURE_DEPENDS
  "${inproc_pending_owner_source}")
file(STRINGS "${inproc_pending_owner_source}" inproc_pending_owner_case_lines
     REGEX "^[ \t]*RUN_SELECTED \\([A-Za-z0-9_]+\\);")
set(inproc_pending_owner_cases)
foreach(case_line IN LISTS inproc_pending_owner_case_lines)
  string(REGEX REPLACE "^[ \t]*RUN_SELECTED \\(([A-Za-z0-9_]+)\\);.*$" "\\1"
    case_name "${case_line}")
  list(APPEND inproc_pending_owner_cases "${case_name}")
endforeach()
if(NOT inproc_pending_owner_cases)
  message(FATAL_ERROR "unittest_inproc_pending_owner has no RUN_SELECTED case")
endif()

# add location of platform.hpp for Windows builds
if(WIN32)
  add_definitions(-DZLINK_CUSTOM_PLATFORM_HPP)
  add_definitions(-D_WINSOCK_DEPRECATED_NO_WARNINGS)
  # Same name on 64bit systems
  link_libraries(ws2_32.lib)
endif()

include_directories("${ZLINK_CORE_SOURCE_DIR}/include"
                    "${ZLINK_CORE_SOURCE_DIR}/src"
                    "${CMAKE_BINARY_DIR}")
include_directories("${ZLINK_CORE_SOURCE_DIR}/external/unity")
# Add Boost headers for ASIO poller
include_directories("${BUNDLED_BOOST_INCLUDE_DIR}")

set(router_probe_progress_cases
    test_tcp_late_reconnect
    test_tcp_same_routing_id_handover
    test_tcp_peer_close
    test_ipc_late_reconnect
    test_ipc_same_routing_id_handover
    test_completion_poller_control
    test_handover_before_hello_acquire
    test_handover_after_hello_acquire
    test_handover_before_ready_release
    test_handover_after_ready_release)

set(router_probe_real_listener_cases
    test_tcp_dealer_before_ready
    test_tcp_dealer_after_ready
    test_tcp_router_before_ready
    test_tcp_router_after_ready
    test_ws_router_before_ready
    test_ws_router_after_ready)

foreach(test ${unittests})
  # target_sources not supported before CMake 3.1
  add_executable(${test} ${test}.cpp "unittest_resolver_common.hpp")

  # per-test directories not generated on OS X / Darwin
  if(NOT ${CMAKE_CXX_COMPILER_ID} MATCHES "Clang.*")
    set_property(
      TARGET ${test} APPEND PROPERTY LINK_DIRECTORIES
      "${Zlink_SOURCE_DIR}/../lib")
  endif()

  target_link_libraries(${test} testutil-common test-core)
  if(test STREQUAL "unittest_ws_read_completion" AND ZLINK_HAVE_ASIO_WSS)
    target_link_libraries(${test} OpenSSL::SSL OpenSSL::Crypto)
  endif()
  if(test STREQUAL "unittest_connect_io_thread_placement")
    foreach(symbol
        _ZN5zlink14session_base_t6createEPNS_11io_thread_tEbPNS_13socket_base_tERKNS_9options_tEPNS_9address_tE
        _ZN5zlink20asio_tcp_connecter_tC1EPNS_11io_thread_tEPNS_14session_base_tERKNS_9options_tEPNS_9address_tEb
        _ZN5zlink14session_base_t12engine_readyEv
        _ZNK5zlink8object_t26choose_io_thread_transportEm)
      set_property(TARGET ${test} APPEND_STRING PROPERTY LINK_FLAGS
        " -Wl,--wrap=${symbol}")
    endforeach()
  endif()
  if(test STREQUAL "unittest_request_writable_registration")
    set_property(TARGET ${test} APPEND_STRING PROPERTY LINK_FLAGS
      " -Wl,--wrap=_ZNK5zlink6pipe_t33request_correlation_release_epochEv")
    set_property(TARGET ${test} APPEND_STRING PROPERTY LINK_FLAGS
      " -Wl,--wrap=_ZN5zlink17socket_completion24publish_writable_waitersEPNS0_13queue_state_tEPK18zlink_routing_id_t28zlink_send_complete_result_tibm")
  endif()
  if(test STREQUAL "unittest_recv_part_moves")
    foreach(symbol _ZN5zlink5msg_t4moveERS0_ zlink_msg_adopt)
      set_property(TARGET ${test} APPEND_STRING PROPERTY LINK_FLAGS
        " -Wl,--wrap=${symbol}")
    endforeach()
  endif()
  set_property(TARGET ${test} PROPERTY INTERPROCEDURAL_OPTIMIZATION OFF)

  if(RT_LIBRARY)
    target_link_libraries(${test} ${RT_LIBRARY})
  endif()

  if(CMAKE_SYSTEM_NAME MATCHES "QNX")
    target_link_libraries(${test} socket)
    target_link_libraries(${test} m)
  endif()

  set(split_cases)
  set(test_timeout 10)
  if(WIN32 AND test STREQUAL "unittest_flow_state_socket")
    set(split_cases ${flow_state_socket_cases})
  elseif(test STREQUAL "unittest_inproc_pending_owner")
    set(split_cases ${inproc_pending_owner_cases})
  elseif(test STREQUAL "unittest_router_probe_progress")
    set(split_cases ${router_probe_progress_cases})
    set(test_timeout 40)
  elseif(test STREQUAL "unittest_router_probe_real_listener")
    set(split_cases ${router_probe_real_listener_cases})
    set(test_timeout 40)
  elseif(test STREQUAL "unittest_correlation_waiter_scan")
    set(test_timeout 40)
  elseif(test STREQUAL "unittest_monitor_close_socket")
    set(test_timeout 60)
  endif()

  if(split_cases)
    set(registered_tests)
    foreach(test_case IN LISTS split_cases)
      set(test_name "${test}.${test_case}")
      add_test(
        NAME ${test_name}
        WORKING_DIRECTORY ${LIBRARY_OUTPUT_PATH}
        COMMAND ${test})
      set_tests_properties(
        ${test_name} PROPERTIES ENVIRONMENT "ZLINK_TEST_CASE=${test_case}")
      list(APPEND registered_tests ${test_name})
    endforeach()
  else()
    set(registered_tests ${test})
    if(WIN32)
      add_test(
        NAME ${test}
        WORKING_DIRECTORY ${LIBRARY_OUTPUT_PATH}
        COMMAND ${test})
    else()
      add_test(NAME ${test} COMMAND ${test})
    endif()
  endif()

  set_tests_properties(${registered_tests} PROPERTIES TIMEOUT ${test_timeout})
  set_tests_properties(${registered_tests} PROPERTIES LABELS "unittest;parallel-safe")

endforeach()

# Exercise the Windows branch on every host with deterministic CRT/WinSock
# failures. Extract the production bodies rather than maintaining a copy.
set(fdpair_source "${ZLINK_CORE_SOURCE_DIR}/src/runtime/utils/ip_fdpair.cpp")
set(ip_source "${ZLINK_CORE_SOURCE_DIR}/src/runtime/utils/ip.cpp")
set_property(DIRECTORY APPEND PROPERTY CMAKE_CONFIGURE_DEPENDS
  "${fdpair_source}" "${ip_source}")
file(READ "${fdpair_source}" fdpair_text)
string(FIND "${fdpair_text}" "int zlink::make_fdpair (" fdpair_start)
file(READ "${ip_source}" ip_text)
string(FIND "${ip_text}" "int zlink::create_ipc_wildcard_address (" wildcard_start)
if(fdpair_start LESS 0 OR wildcard_start LESS 0)
  message(FATAL_ERROR "Windows fdpair test could not locate production functions")
endif()
string(SUBSTRING "${fdpair_text}" ${fdpair_start} -1 FDPAIR_BODY)
string(SUBSTRING "${ip_text}" ${wildcard_start} -1 wildcard_text)
string(FIND "${wildcard_text}" "#else" wildcard_end)
if(wildcard_end LESS 0)
  message(FATAL_ERROR "Windows fdpair test could not locate CRT branch boundary")
endif()
string(SUBSTRING "${wildcard_text}" 0 ${wildcard_end} WILDCARD_BODY)
string(APPEND WILDCARD_BODY "#endif\n    return 0;\n}\n")
configure_file(unittest_windows_fdpair.cpp.in unittest_windows_fdpair.cpp @ONLY)
add_executable(unittest_windows_fdpair
  "${CMAKE_CURRENT_BINARY_DIR}/unittest_windows_fdpair.cpp")
set_property(TARGET unittest_windows_fdpair PROPERTY INTERPROCEDURAL_OPTIMIZATION OFF)
add_test(NAME unittest_windows_fdpair COMMAND unittest_windows_fdpair)
set_tests_properties(unittest_windows_fdpair PROPERTIES
  TIMEOUT 10 LABELS "unittest;parallel-safe")

# Execution mode of the unit tests: parallel-safe unless listed here with the
# time bound the test asserts (see the block in the parent CMakeLists.txt).
set(SERIAL_UNIT_TESTS
    unittest_core_receive_wake_paths # wake-up < 250 ms
    unittest_core_send_structure # each refused send < 50 ms
    unittest_inproc_unbind_peer_async) # unbind < 100 ms
set_tests_properties(${SERIAL_UNIT_TESTS} PROPERTIES
  RUN_SERIAL TRUE LABELS "unittest;serial")

# UBSan's vptr check probes memory with pipe(), which fails once a test
# exhausts RLIMIT_NOFILE and turns into a false invalid-vptr report (#4149).
# CI passes -fsanitize through CXXFLAGS, so check the flags as well as ENABLE_UBSAN.
if(ENABLE_UBSAN OR CMAKE_CXX_FLAGS MATCHES "-fsanitize=[^ ]*(undefined|vptr)")
  target_compile_definitions(unittest_ctx_lifecycle PRIVATE ZLINK_TEST_UBSAN_VPTR)
endif()

zlink_warn_unregistered_tests(
  "${CMAKE_CURRENT_LIST_DIR}"
  "unittest_*.cpp"
  LIST_FILE "${CMAKE_CURRENT_LIST_FILE}")

# Applied last so that every deadline set above is scaled.
include("${CMAKE_CURRENT_LIST_DIR}/../scale_test_timeouts.cmake")
