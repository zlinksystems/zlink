/* SPDX-License-Identifier: MPL-2.0 */

#include "testutil.hpp"
#include "testutil_unity.hpp"
#include "testutil_monitoring.hpp"
#include "api/monitoring/monitor_api_internal.hpp"

SETUP_TEARDOWN_TESTCONTEXT

zlink_auto_hwm_budget_snapshot_t read_auto_hwm_budget_snapshot ()
{
    zlink_auto_hwm_budget_snapshot_t snapshot;
    memset (&snapshot, 0, sizeof (snapshot));
    snapshot.abi_version = ZLINK_AUTO_HWM_BUDGET_SNAPSHOT_ABI_V1;
    snapshot.struct_size = sizeof (snapshot);
    TEST_ASSERT_EQUAL_INT (
      ZLINK_CONFIG_OK,
      zlink_ctx_get_auto_hwm_budget_snapshot (get_test_context (), &snapshot));
    return snapshot;
}

void test_monitor_context_snapshot_tracks_one_pending_event_exactly ()
{
    void *server = test_context_socket (ZLINK_SOCKET_PAIR);
    TEST_ASSERT_NOT_NULL (server);

    const uint64_t event_charge = socket_monitor_event_accounted_bytes ();
    zlink_socket_monitor_open_options_t monitor_opts;
    memset (&monitor_opts, 0, sizeof (monitor_opts));
    monitor_opts.events = ZLINK_EVENT_LISTENING;
    monitor_opts.monitor_hwm_bytes = event_charge * 4;
    void *monitor = zlink_socket_monitor_open (server, &monitor_opts);
    TEST_ASSERT_NOT_NULL (monitor);

    socket_handle_t server_handle = as_socket_handle (server);
    TEST_ASSERT_NOT_NULL (server_handle.socket);
    server_handle.socket->event_listening (
      zlink::make_unconnected_bind_endpoint_pair ("inproc://unit-monitor"),
      zlink::retired_fd);

    // Only the local monitor worker progresses asynchronously; no transport is
    // opened. Preserve the original observation bound for queue publication.
    zlink_auto_hwm_budget_snapshot_t pending;
    TEST_ASSERT_TRUE (zlink_test_wait_until (3000, [&] {
        pending = read_auto_hwm_budget_snapshot ();
        return pending.monitor_queue_accounted_bytes == event_charge;
    }));
    TEST_ASSERT_EQUAL_UINT64 (monitor_opts.monitor_hwm_bytes * 2,
                              pending.monitor_queue_applied_hwm_bytes);
    TEST_ASSERT_EQUAL_UINT64 (
      pending.total_messaging_accounted_bytes + event_charge,
      pending.total_instance_accounted_bytes);

    zlink_monitor_event_t event;
    TEST_ASSERT_TRUE (zlink_test_wait_until (3000, [&] {
        return recv_monitor_event_from_socket (monitor, &event, ZLINK_DONTWAIT)
               == 0;
    }));
    TEST_ASSERT_EQUAL_UINT64 (ZLINK_EVENT_LISTENING, event.event);
    TEST_ASSERT_TRUE (zlink_test_wait_until (3000, [&] {
        return read_auto_hwm_budget_snapshot ().monitor_queue_accounted_bytes
               == 0;
    }));

    TEST_ASSERT_SUCCESS_ERRNO (zlink_monitor_close (&monitor));
    server_handle = socket_handle_t ();
    test_context_socket_close_zero_linger (server);
}

void test_tcp_receive_oversize_admission_is_reported_and_reset ()
{
    void *server = test_context_socket (ZLINK_SOCKET_PAIR);
    void *client = test_context_socket (ZLINK_SOCKET_PAIR);
    TEST_ASSERT_NOT_NULL (server);
    TEST_ASSERT_NOT_NULL (client);

    const uint64_t small_rcvhwm = 256;
    const uint64_t large_sndhwm = 65536;
    const int send_timeout_ms = 2000;
    const int recv_timeout_ms = 2000;
    TEST_ASSERT_SUCCESS_ERRNO (zlink_set_option (
      server, ZLINK_OPT_RCVHWM, &small_rcvhwm, sizeof (small_rcvhwm)));
    TEST_ASSERT_SUCCESS_ERRNO (zlink_set_option (
      server, ZLINK_OPT_RCVTIMEO, &recv_timeout_ms, sizeof (recv_timeout_ms)));
    TEST_ASSERT_SUCCESS_ERRNO (zlink_set_option (
      client, ZLINK_OPT_SNDHWM, &large_sndhwm, sizeof (large_sndhwm)));
    TEST_ASSERT_SUCCESS_ERRNO (zlink_set_option (
      client, ZLINK_OPT_SNDTIMEO, &send_timeout_ms, sizeof (send_timeout_ms)));

    zlink_socket_monitor_open_options_t monitor_opts;
    memset (&monitor_opts, 0, sizeof (monitor_opts));
    monitor_opts.events = ZLINK_EVENT_CONNECTION_READY;
    void *monitor = zlink_socket_monitor_open (server, &monitor_opts);
    TEST_ASSERT_NOT_NULL (monitor);

    char endpoint[MAX_SOCKET_STRING];
    bind_loopback_ipv4 (server, endpoint, sizeof (endpoint));
    TEST_ASSERT_SUCCESS_ERRNO (zlink_connect (client, endpoint));

    zlink_monitor_status_t initial_status;
    memset (&initial_status, 0, sizeof (initial_status));
    TEST_ASSERT_TRUE (zlink_test_wait_until (3000, [&] {
        return zlink_monitor_status (monitor, &initial_status)
                 == ZLINK_CONFIG_OK
               && (initial_status.state_flags & ZLINK_MONITOR_STATE_READY) != 0;
    }));
    TEST_ASSERT_EQUAL_UINT64 (0,
                              initial_status.oversize_message_admission_count);
    TEST_ASSERT_EQUAL_UINT64 (
      0, initial_status.oversize_message_admission_max_bytes);

    const size_t payload_size = 1024;
    zlink_msg_t out_part;
    TEST_ASSERT_SUCCESS_ERRNO (zlink_msg_init_size (&out_part, payload_size));
    memset (zlink_msg_data (&out_part), 'x', payload_size);
    TEST_ASSERT_EQUAL_INT (
      ZLINK_SUBMIT_OK,
      zlink_send (client, &out_part, 1, static_cast<zlink_send_flags_t> (0),
                  NULL, NULL));

    zlink_monitor_status_t after_status;
    memset (&after_status, 0, sizeof (after_status));
    TEST_ASSERT_TRUE (zlink_test_wait_until (3000, [&] {
        return zlink_monitor_status (monitor, &after_status) == ZLINK_CONFIG_OK
               && after_status.oversize_message_admission_count >= 1;
    }));
    TEST_ASSERT_GREATER_OR_EQUAL_UINT64 (
      static_cast<uint64_t> (payload_size),
      after_status.oversize_message_admission_max_bytes);

    socket_handle_t server_handle = as_socket_handle (server);
    TEST_ASSERT_NOT_NULL (server_handle.socket);
    uint64_t queue_oversize_count = 0;
    uint64_t queue_oversize_max = 0;
    server_handle.socket->auto_hwm_queue_counters (
      NULL, &queue_oversize_count, &queue_oversize_max);
    TEST_ASSERT_GREATER_OR_EQUAL_UINT64 (1, queue_oversize_count);
    TEST_ASSERT_GREATER_OR_EQUAL_UINT64 (static_cast<uint64_t> (payload_size),
                                         queue_oversize_max);

    zlink_msg_t in_part;
    size_t in_count = 0;
    TEST_ASSERT_EQUAL_INT (
      ZLINK_RECV_OK,
      zlink_recv (server, NULL, &in_part, 1, &in_count,
                  static_cast<zlink_recv_flags_t> (0)));
    TEST_ASSERT_EQUAL_UINT (1, in_count);
    TEST_ASSERT_EQUAL_UINT (payload_size, zlink_msg_size (&in_part));
    TEST_ASSERT_SUCCESS_ERRNO (zlink_msg_close (&in_part));

    server_handle.socket->reset_auto_hwm_admission_counters ();

    zlink_monitor_status_t reset_status;
    memset (&reset_status, 0, sizeof (reset_status));
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK,
                           zlink_monitor_status (monitor, &reset_status));
    TEST_ASSERT_EQUAL_UINT64 (0,
                              reset_status.oversize_message_admission_count);
    TEST_ASSERT_EQUAL_UINT64 (
      0, reset_status.oversize_message_admission_max_bytes);

    queue_oversize_count = 1;
    queue_oversize_max = 1;
    server_handle.socket->auto_hwm_queue_counters (
      NULL, &queue_oversize_count, &queue_oversize_max);
    TEST_ASSERT_EQUAL_UINT64 (0, queue_oversize_count);
    TEST_ASSERT_EQUAL_UINT64 (0, queue_oversize_max);

    server_handle = socket_handle_t ();
    TEST_ASSERT_SUCCESS_ERRNO (zlink_monitor_close (&monitor));
    test_context_socket_close_zero_linger (client);
    test_context_socket_close_zero_linger (server);
}

int main ()
{
    setup_test_environment ();
    UNITY_BEGIN ();
    RUN_TEST (test_monitor_context_snapshot_tracks_one_pending_event_exactly);
    RUN_TEST (test_tcp_receive_oversize_admission_is_reported_and_reset);
    return UNITY_END ();
}
