/* SPDX-License-Identifier: MPL-2.0 */

#include "testutil.hpp"
#include "testutil_monitoring.hpp"
#include "testutil_unity.hpp"

#include <unity.h>
#include <atomic>
#include <chrono>
#include <thread>


namespace
{
void expect_monitor_sequence (test_monitor_probe_t *probe_,
                              const uint64_t *expected_,
                              int count_,
                              int timeout_ms_)
{
    TEST_ASSERT_TRUE (test_monitor_probe_wait_count (probe_, count_, timeout_ms_));
    for (int i = 0; i < count_; ++i)
        TEST_ASSERT_EQUAL_UINT64 (expected_[i], test_monitor_probe_event_at (probe_, i));
}

// A send that ignores DONTWAIT or its 40 ms SNDTIMEO takes the default 1,000 ms.
const long send_return_limit_ms = 500;

void make_rid (const char *value_, zlink_routing_id_t *out_)
{
    memset (out_, 0, sizeof (*out_));
    out_->size = static_cast<uint8_t> (strlen (value_));
    memcpy (out_->data, value_, out_->size);
}

void wait_router_route_ready (void *router_, const zlink_routing_id_t *rid_, void *receiver_)
{
    for (int i = 0; i < 100; ++i) {
        if (test_stream_send_bytes (router_, rid_, "ready", 5, ZLINK_DONTWAIT) == 5) {
            recv_string_expect_success (receiver_, "ready", 0);
            return;
        }
        msleep (10);
    }
    TEST_FAIL_MESSAGE ("router did not become ready for dealer route");
}

void recv_router_payload_expect_success (void *router_, const char *payload_)
{
    recv_routed_string_expect_success (router_, payload_);
}

void configure_send_timeout (void *socket_, int timeout_ms_)
{
    TEST_ASSERT_SUCCESS_ERRNO (
      zlink_set_option (socket_, ZLINK_OPT_SNDTIMEO, &timeout_ms_,
                        sizeof (timeout_ms_)));
}

long elapsed_ms_since (std::chrono::steady_clock::time_point start_)
{
    return static_cast<long> (std::chrono::duration_cast<std::chrono::milliseconds> (
                                std::chrono::steady_clock::now () - start_)
                                .count ());
}


}

// test behavior with (mostly) default values
void reconnect_default ()
{
    char endpoint[MAX_SOCKET_STRING];
    void *pub = test_context_socket (ZLINK_SOCKET_PUB);
    test_bind (pub, "tcp://127.0.0.1:*", endpoint, sizeof (endpoint));

    void *sub = test_context_socket (ZLINK_SOCKET_SUB);
    test_monitor_probe_t probe;
    void *monitor = open_test_monitor_probe (sub, ZLINK_EVENT_ALL, &probe);

    int interval = 60 * 1000;
    TEST_ASSERT_SUCCESS_ERRNO (
      zlink_set_option (sub, ZLINK_OPT_RECONNECT_IVL, &interval, sizeof (interval)));
    TEST_ASSERT_SUCCESS_ERRNO (zlink_connect (sub, endpoint));

    const uint64_t initial_events[] = {ZLINK_EVENT_CONNECT_DELAYED, ZLINK_EVENT_CONNECTED,
                                       ZLINK_EVENT_CONNECTION_READY};
    expect_monitor_sequence (&probe, initial_events,
                             sizeof (initial_events) / sizeof (initial_events[0]), 3000);

    test_context_socket_close_zero_linger (pub);

    const uint64_t disconnect_events[] = {
      ZLINK_EVENT_CONNECT_DELAYED, ZLINK_EVENT_CONNECTED,        ZLINK_EVENT_CONNECTION_READY,
      ZLINK_EVENT_DISCONNECTED,    ZLINK_EVENT_CONNECTION_READY, ZLINK_EVENT_CONNECT_RETRIED};
    expect_monitor_sequence (&probe, disconnect_events,
                             sizeof (disconnect_events) / sizeof (disconnect_events[0]), 3000);
    TEST_ASSERT_TRUE (test_monitor_probe_wait_no_additional (&probe, 6, SETTLE_TIME));

    close_test_monitor_probe (&monitor, &probe);
    test_context_socket_close_zero_linger (sub);
}

// test successful reconnect
void reconnect_success ()
{
    char endpoint[MAX_SOCKET_STRING];
    void *pub = test_context_socket (ZLINK_SOCKET_PUB);
    test_bind (pub, "tcp://127.0.0.1:*", endpoint, sizeof (endpoint));

    void *sub = test_context_socket (ZLINK_SOCKET_SUB);
    test_monitor_probe_t probe;
    void *monitor = open_test_monitor_probe (sub, ZLINK_EVENT_ALL, &probe);

    int interval = 1 * 1000;
    TEST_ASSERT_SUCCESS_ERRNO (
      zlink_set_option (sub, ZLINK_OPT_RECONNECT_IVL, &interval, sizeof (interval)));
    TEST_ASSERT_SUCCESS_ERRNO (zlink_connect (sub, endpoint));

    const uint64_t initial_events[] = {ZLINK_EVENT_CONNECT_DELAYED, ZLINK_EVENT_CONNECTED,
                                       ZLINK_EVENT_CONNECTION_READY};
    expect_monitor_sequence (&probe, initial_events,
                             sizeof (initial_events) / sizeof (initial_events[0]), 3000);

    test_context_socket_close_zero_linger (pub);
    const fd_t held_port = hold_tcp_port (endpoint);

    const uint64_t reconnect_wait_events[] = {
      ZLINK_EVENT_CONNECT_DELAYED, ZLINK_EVENT_CONNECTED,        ZLINK_EVENT_CONNECTION_READY,
      ZLINK_EVENT_DISCONNECTED,    ZLINK_EVENT_CONNECTION_READY, ZLINK_EVENT_CONNECT_RETRIED};
    expect_monitor_sequence (&probe, reconnect_wait_events,
                             sizeof (reconnect_wait_events) / sizeof (reconnect_wait_events[0]),
                             3000);
    TEST_ASSERT_TRUE (test_monitor_probe_wait_no_additional (&probe, 6, SETTLE_TIME));

    pub = test_context_socket (ZLINK_SOCKET_PUB);
    close (held_port);
    test_bind (pub, endpoint, endpoint, sizeof (endpoint));

    const uint64_t reconnect_success_events[] = {
      ZLINK_EVENT_CONNECT_DELAYED, ZLINK_EVENT_CONNECTED,        ZLINK_EVENT_CONNECTION_READY,
      ZLINK_EVENT_DISCONNECTED,    ZLINK_EVENT_CONNECTION_READY, ZLINK_EVENT_CONNECT_RETRIED,
      ZLINK_EVENT_CONNECT_DELAYED, ZLINK_EVENT_CONNECTED,        ZLINK_EVENT_CONNECTION_READY};
    expect_monitor_sequence (
      &probe, reconnect_success_events,
      sizeof (reconnect_success_events) / sizeof (reconnect_success_events[0]), 3000);
    TEST_ASSERT_TRUE (test_monitor_probe_wait_no_additional (&probe, 9, SETTLE_TIME));

    close_test_monitor_probe (&monitor, &probe);
    test_context_socket_close_zero_linger (sub);
    test_context_socket_close_zero_linger (pub);
}

void blocking_directed_send_absorbs_short_active_router_disconnect ()
{
    void *server = test_context_socket (ZLINK_SOCKET_ROUTER);
    void *client = test_context_socket (ZLINK_SOCKET_ROUTER);
    void *server_rebind = test_context_socket (ZLINK_SOCKET_ROUTER);

    int zero = 0;
    TEST_ASSERT_SUCCESS_ERRNO (zlink_set_option (server, ZLINK_OPT_LINGER, &zero, sizeof (zero)));
    TEST_ASSERT_SUCCESS_ERRNO (zlink_set_option (client, ZLINK_OPT_LINGER, &zero, sizeof (zero)));
    TEST_ASSERT_SUCCESS_ERRNO (
      zlink_set_option (server_rebind, ZLINK_OPT_LINGER, &zero, sizeof (zero)));

    int reconnect_ivl = 20;
    TEST_ASSERT_SUCCESS_ERRNO (
      zlink_set_option (client, ZLINK_OPT_RECONNECT_IVL, &reconnect_ivl, sizeof (reconnect_ivl)));
    // The test exercises the reconnect scheduler, not the platform TCP SYN
    // timeout. Bound an in-flight attempt inside the existing 500 ms send
    // budget so Windows cannot keep the first pre-rebind SYN pending for its
    // OS-default interval and bypass the retry transition under test.
    int connect_timeout = 50;
    TEST_ASSERT_SUCCESS_ERRNO (
      zlink_set_option (client, ZLINK_OPT_CONNECT_TIMEOUT,
                        &connect_timeout, sizeof (connect_timeout)));
    int one = 1;
    TEST_ASSERT_SUCCESS_ERRNO (
      zlink_set_router_option (client, ZLINK_ROUTER_OPT_MANDATORY, &one, sizeof (one)));
    TEST_ASSERT_SUCCESS_ERRNO (zlink_set_routing_id (server, "S", 1));
    TEST_ASSERT_SUCCESS_ERRNO (zlink_set_routing_id (server_rebind, "S", 1));
    TEST_ASSERT_SUCCESS_ERRNO (
      zlink_set_router_option (client, ZLINK_ROUTER_OPT_CONNECT_ROUTING_ID, "S", 1));
    configure_send_timeout (client, 500);

    char endpoint[MAX_SOCKET_STRING];
    test_bind (server, "tcp://127.0.0.1:0", endpoint, sizeof (endpoint));
    TEST_ASSERT_SUCCESS_ERRNO (zlink_connect (client, endpoint));

    zlink_routing_id_t rid;
    make_rid ("S", &rid);
    for (int i = 0; i < 100; ++i) {
        if (test_stream_send_bytes (client, &rid, "ready", 5, ZLINK_DONTWAIT) == 5) {
            recv_router_payload_expect_success (server, "ready");
            break;
        }
        msleep (10);
        if (i == 99)
            TEST_FAIL_MESSAGE ("client router did not become ready");
    }

    test_context_socket_close_zero_linger (server);
    const fd_t held_port = hold_tcp_port (endpoint);
    msleep (SETTLE_TIME * 2);

    int rebind_rc = -1;
    std::thread rebind_thread ([server_rebind, &rebind_rc, &endpoint, held_port] () {
        msleep (30);
        close (held_port);
        rebind_rc = zlink_bind (server_rebind, endpoint);
    });

    const int send_rc = test_stream_send_bytes (client, &rid, "retry", 5, 0);
    rebind_thread.join ();
    TEST_ASSERT_SUCCESS_ERRNO (rebind_rc);
    TEST_ASSERT_EQUAL_INT (5, send_rc);
    recv_router_payload_expect_success (server_rebind, "retry");

    test_context_socket_close_zero_linger (client);
    test_context_socket_close_zero_linger (server_rebind);
}



void blocking_directed_send_waits_for_detached_router_rid ()
{
    void *router = test_context_socket (ZLINK_SOCKET_ROUTER);
    void *dealer = test_context_socket (ZLINK_SOCKET_DEALER);

    int zero = 0;
    TEST_ASSERT_SUCCESS_ERRNO (zlink_set_option (router, ZLINK_OPT_LINGER, &zero, sizeof (zero)));
    TEST_ASSERT_SUCCESS_ERRNO (zlink_set_option (dealer, ZLINK_OPT_LINGER, &zero, sizeof (zero)));

    int one = 1;
    TEST_ASSERT_SUCCESS_ERRNO (
      zlink_set_router_option (router, ZLINK_ROUTER_OPT_MANDATORY, &one, sizeof (one)));
    TEST_ASSERT_SUCCESS_ERRNO (zlink_set_routing_id (dealer, "D", 1));
    configure_send_timeout (router, 40);

    char endpoint[MAX_SOCKET_STRING];
    test_bind (router, "tcp://127.0.0.1:0", endpoint, sizeof (endpoint));
    TEST_ASSERT_SUCCESS_ERRNO (zlink_connect (dealer, endpoint));

    zlink_routing_id_t rid;
    make_rid ("D", &rid);
    wait_router_route_ready (router, &rid, dealer);

    test_context_socket_close_zero_linger (dealer);
    msleep (SETTLE_TIME * 2);

    const std::chrono::steady_clock::time_point start = std::chrono::steady_clock::now ();
    TEST_ASSERT_EQUAL_INT (-1, test_stream_send_bytes (router, &rid, "retry", 5, 0));
    TEST_ASSERT_EQUAL_INT (EAGAIN, errno);
    const long elapsed_ms = elapsed_ms_since (start);
    TEST_ASSERT_TRUE_MESSAGE (elapsed_ms >= 20,
                              "blocking send should wait for the same logical RID");
    TEST_ASSERT_TRUE_MESSAGE (elapsed_ms < send_return_limit_ms,
                              "blocking send should stop at its SNDTIMEO snapshot");

    test_context_socket_close_zero_linger (router);
}

void dontwait_directed_send_does_not_wait ()
{
    void *router = test_context_socket (ZLINK_SOCKET_ROUTER);

    int zero = 0;
    TEST_ASSERT_SUCCESS_ERRNO (zlink_set_option (router, ZLINK_OPT_LINGER, &zero, sizeof (zero)));

    int one = 1;
    TEST_ASSERT_SUCCESS_ERRNO (
      zlink_set_router_option (router, ZLINK_ROUTER_OPT_MANDATORY, &one, sizeof (one)));
    zlink_routing_id_t rid;
    make_rid ("missing", &rid);

    const std::chrono::steady_clock::time_point start = std::chrono::steady_clock::now ();
    TEST_ASSERT_EQUAL_INT (-1,
                           test_stream_send_bytes (router, &rid, "dontwait", 8, ZLINK_DONTWAIT));
    const long elapsed_ms = elapsed_ms_since (start);
    TEST_ASSERT_TRUE_MESSAGE (elapsed_ms < send_return_limit_ms,
                              "DONTWAIT should not consume retry budget");

    test_context_socket_close_zero_linger (router);
}

void blocking_directed_send_waits_for_unknown_rid ()
{
    void *router = test_context_socket (ZLINK_SOCKET_ROUTER);

    int zero = 0;
    TEST_ASSERT_SUCCESS_ERRNO (zlink_set_option (router, ZLINK_OPT_LINGER, &zero, sizeof (zero)));

    int one = 1;
    TEST_ASSERT_SUCCESS_ERRNO (
      zlink_set_router_option (router, ZLINK_ROUTER_OPT_MANDATORY, &one, sizeof (one)));

    configure_send_timeout (router, 40);

    zlink_routing_id_t rid;
    make_rid ("missing", &rid);

    const std::chrono::steady_clock::time_point start = std::chrono::steady_clock::now ();
    TEST_ASSERT_EQUAL_INT (-1, test_stream_send_bytes (router, &rid, "drop", 4, 0));
    TEST_ASSERT_EQUAL_INT (EAGAIN, errno);
    const long elapsed_ms = elapsed_ms_since (start);
    TEST_ASSERT_TRUE_MESSAGE (elapsed_ms >= 20,
                              "blocking send should wait for the logical RID");
    TEST_ASSERT_TRUE_MESSAGE (elapsed_ms < send_return_limit_ms,
                              "blocking send should stop at its SNDTIMEO snapshot");

    test_context_socket_close_zero_linger (router);
}


void setUp ()
{
    setup_test_context ();
}

void tearDown ()
{
    teardown_test_context ();
}

int main (void)
{
    setup_test_environment ();

    UNITY_BEGIN ();

    RUN_TEST (reconnect_default);
    RUN_TEST (reconnect_success);
    RUN_TEST (blocking_directed_send_absorbs_short_active_router_disconnect);
    RUN_TEST (blocking_directed_send_waits_for_detached_router_rid);
    RUN_TEST (dontwait_directed_send_does_not_wait);
    RUN_TEST (blocking_directed_send_waits_for_unknown_rid);
    return UNITY_END ();
}
