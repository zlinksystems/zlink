/* SPDX-License-Identifier: MPL-2.0 */

#include "testutil.hpp"
#include "testutil_monitoring.hpp"
#include "testutil_unity.hpp"

#include <cstring>

SETUP_TEARDOWN_TESTCONTEXT

namespace
{
bool should_run_router_handover_test (const char *name_)
{
    const char *selected = getenv ("ZLINK_TEST_CASE");
    return !selected || !*selected || strcmp (selected, name_) == 0;
}

void set_connect_routing_id (void *router_, const char *routing_id_)
{
    TEST_ASSERT_SUCCESS_ERRNO (zlink_set_router_option (
      router_, ZLINK_ROUTER_OPT_CONNECT_ROUTING_ID, routing_id_, strlen (routing_id_)));
}

void send_request_to_exercise_completion_path (void *client_,
                                               void *server_,
                                               const char *peer_rid_,
                                               const char *expected_source_rid_ = NULL)
{
    zlink_routing_id_t peer_rid;
    memset (&peer_rid, 0, sizeof peer_rid);
    peer_rid.size = static_cast<uint8_t> (strlen (peer_rid_));
    memcpy (peer_rid.data, peer_rid_, peer_rid.size);

    // Connection establishment and routing-id attachment are asynchronous.
    // Synchronize on the route that the request below actually needs instead
    // of assuming that a fixed settle delay made it visible.
    bool route_ready = false;
    for (int i = 0; i < 100 && !route_ready; ++i) {
        zlink_msg_t ready;
        TEST_ASSERT_SUCCESS_ERRNO (zlink_msg_init_size (&ready, 5));
        memcpy (zlink_msg_data (&ready), "ready", 5);
        const zlink_submit_result_t submit = zlink_send_rid (client_, &peer_rid, &ready, 1, ZLINK_SEND_FLAGS_NONE, NULL, NULL);
        TEST_ASSERT_SUCCESS_ERRNO (zlink_msg_close (&ready));
        if (submit != ZLINK_SUBMIT_OK) {
            msleep (10);
            continue;
        }

        zlink_msg_t received;
        TEST_ASSERT_SUCCESS_ERRNO (zlink_msg_init (&received));
        const zlink_routing_id_t *source = NULL;
        zlink_reply_token_t token = UINT64_MAX;
        size_t has_more = 0;
        const zlink_recv_result_t recv_rc = zlink_router_recv (server_, &source, &token, &received, 1, &has_more, ZLINK_RECV_FLAGS_NONE);
        if (recv_rc == ZLINK_RECV_OK) {
            TEST_ASSERT_NOT_NULL (source);
            TEST_ASSERT_EQUAL_UINT64 (0, token);
            TEST_ASSERT_EQUAL_INT (1, has_more);
            TEST_ASSERT_EQUAL_STRING_LEN (
              "ready", static_cast<const char *> (zlink_msg_data (&received)),
              5);
            route_ready = true;
        }
        TEST_ASSERT_SUCCESS_ERRNO (zlink_msg_close (&received));
    }
    TEST_ASSERT_TRUE_MESSAGE (
      route_ready, "router route did not become ready for request");

    zlink_msg_t request;
    TEST_ASSERT_SUCCESS_ERRNO (zlink_msg_init_size (&request, 4));
    memcpy (zlink_msg_data (&request), "ping", 4);
    zlink_completion_id_t completion_id = 0;
    TEST_ASSERT_EQUAL_INT (
      ZLINK_SUBMIT_OK,
      zlink_request (client_, &peer_rid, &request, 1, ZLINK_SEND_FLAGS_NONE, 30000, NULL, &completion_id));
    TEST_ASSERT_NOT_EQUAL (0, completion_id);

    const zlink_routing_id_t *source_rid = NULL;
    zlink_reply_token_t reply_token = 0;
    zlink_msg_t received;
    TEST_ASSERT_SUCCESS_ERRNO (zlink_msg_init (&received));
    size_t has_more = 0;
    TEST_ASSERT_EQUAL_INT (
      ZLINK_RECV_OK,
      zlink_router_recv (server_, &source_rid, &reply_token, &received, 1, &has_more, ZLINK_RECV_FLAGS_NONE));
    TEST_ASSERT_NOT_EQUAL (0, reply_token);
    TEST_ASSERT_EQUAL_INT (1, has_more);
    if (expected_source_rid_) {
        TEST_ASSERT_NOT_NULL (source_rid);
        TEST_ASSERT_EQUAL_UINT8 (static_cast<uint8_t> (strlen (expected_source_rid_)),
                                 source_rid->size);
        TEST_ASSERT_EQUAL_MEMORY (expected_source_rid_, source_rid->data,
                                  source_rid->size);
    }

    zlink_msg_t reply;
    TEST_ASSERT_SUCCESS_ERRNO (zlink_msg_init_size (&reply, 4));
    memcpy (zlink_msg_data (&reply), "pong", 4);
    TEST_ASSERT_EQUAL_INT (
      ZLINK_SUBMIT_OK,
      zlink_reply (server_, source_rid, reply_token, &reply, 1));
    TEST_ASSERT_SUCCESS_ERRNO (zlink_msg_close (&received));

    zlink_completion_t completion;
    memset (&completion, 0, sizeof (completion));
    completion.struct_size = sizeof (completion);
    zlink_recv_result_t completion_rc = ZLINK_RECV_NO_DATA;
    for (int i = 0; i < 1000 && completion_rc == ZLINK_RECV_NO_DATA; ++i) {
        completion_rc = zlink_completion_recv (
          client_, &completion, ZLINK_RECV_FLAGS_DONTWAIT);
        if (completion_rc == ZLINK_RECV_NO_DATA)
            msleep (1);
    }
    TEST_ASSERT_EQUAL_INT (ZLINK_RECV_OK, completion_rc);
    TEST_ASSERT_EQUAL_INT (ZLINK_COMPLETION_REQUEST, completion.kind);
    TEST_ASSERT_EQUAL_UINT64 (completion_id, completion.completion_id);
    TEST_ASSERT_EQUAL_INT (ZLINK_REQUEST_OK, completion.request_result);
    TEST_ASSERT_EQUAL_UINT64 (1, completion.reply_part_count);
    TEST_ASSERT_EQUAL_STRING_LEN (
      "pong", static_cast<const char *> (
                zlink_msg_data (&completion.reply_parts[0])), 4);
    zlink_completion_close (&completion);
}
}

void test_callback_dispatch_same_direction_reconnect_handover ()
{
    const int handover = ZLINK_RID_DUPLICATE_HANDOVER;
    const int zero = 0;
    const int probe_timeout = 100;
    char endpoint_one[MAX_SOCKET_STRING];
    char endpoint_two[MAX_SOCKET_STRING];

    void *server_one = test_context_socket (ZLINK_SOCKET_ROUTER);
    TEST_ASSERT_SUCCESS_ERRNO (zlink_set_routing_id (server_one, "S", 1));
    TEST_ASSERT_SUCCESS_ERRNO (
      zlink_set_option (server_one, ZLINK_OPT_LINGER, &zero, sizeof zero));
    bind_loopback_ipv4 (server_one, endpoint_one, sizeof endpoint_one);

    void *server_two = test_context_socket (ZLINK_SOCKET_ROUTER);
    TEST_ASSERT_SUCCESS_ERRNO (zlink_set_routing_id (server_two, "S", 1));
    TEST_ASSERT_SUCCESS_ERRNO (
      zlink_set_option (server_two, ZLINK_OPT_LINGER, &zero, sizeof zero));
    TEST_ASSERT_SUCCESS_ERRNO (
      zlink_set_option (server_two, ZLINK_OPT_RCVTIMEO, &probe_timeout,
                        sizeof probe_timeout));
    bind_loopback_ipv4 (server_two, endpoint_two, sizeof endpoint_two);

    void *client = test_context_socket (ZLINK_SOCKET_ROUTER);
    TEST_ASSERT_SUCCESS_ERRNO (zlink_set_routing_id (client, "C", 1));
    TEST_ASSERT_SUCCESS_ERRNO (zlink_set_option (client, ZLINK_OPT_LINGER, &zero, sizeof zero));
    TEST_ASSERT_SUCCESS_ERRNO (
      zlink_set_option (client, ZLINK_OPT_RCVTIMEO, &probe_timeout,
                        sizeof probe_timeout));
    TEST_ASSERT_SUCCESS_ERRNO (
      zlink_set_option (client, ZLINK_OPT_RID_DUPLICATE_POLICY, &handover, sizeof handover));
    set_connect_routing_id (client, "S");
    TEST_ASSERT_SUCCESS_ERRNO (zlink_connect (client, endpoint_one));

    // This installs callback dispatch and records traffic on the original pipe.
    send_request_to_exercise_completion_path (client, server_one, "S");

    // A freshly established same-direction pipe with the same routing ID must
    // replace the prior pipe even though the prior pipe has traffic history.
    set_connect_routing_id (client, "S");
    TEST_ASSERT_SUCCESS_ERRNO (zlink_connect (client, endpoint_two));

    //  The second pipe attaches asynchronously, so a probe sent before the
    //  handover completes is still routed to server_one. Keep probing until
    //  server_two receives one; the replacement decision is under test, not
    //  the attach timing. With the pre-fix admission condition every probe
    //  keeps landing on the old pipe and the loop exhausts its 5 second bound.
    char buffer[255];
    bool handed_over = false;
    for (int i = 0; i < 50 && !handed_over; ++i) {
        send_routed_string_expect_success (client, "S", "recovered");
        zlink_routing_id_t source = {};
        const int rc = test_recv_router (server_two, buffer, sizeof buffer, 0, &source);
        if (rc == -1) {
            TEST_ASSERT_EQUAL_INT (EAGAIN, errno);
            continue;
        }
        TEST_ASSERT_EQUAL_INT (1, source.size);
        TEST_ASSERT_EQUAL_INT ('C', source.data[0]);
        TEST_ASSERT_EQUAL_INT (9, rc);
        TEST_ASSERT_EQUAL_MEMORY ("recovered", buffer, 9);
        handed_over = true;
    }
    TEST_ASSERT_TRUE_MESSAGE (
      handed_over, "same-direction reconnect was not handed over to the new pipe");

    // The displaced pipe can remain physically attached, but its DATA is no
    // longer eligible for application receive after the selected route changes.
    send_routed_string_expect_success (server_one, "C", "standby");
    zlink_pollitem_t old_item = {client, 0, ZLINK_POLLIN, 0};
    zlink_config_result_t old_error = ZLINK_CONFIG_INTERNAL_ERROR;
    TEST_ASSERT_EQUAL_INT (0, zlink_poll (&old_item, 1, 100, &old_error));
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, old_error);

    test_context_socket_close_zero_linger (client);
    test_context_socket_close_zero_linger (server_two);
    test_context_socket_close_zero_linger (server_one);
}

void test_callback_dispatch_cross_direction_duplicate_converges ()
{
    const int handover = ZLINK_RID_DUPLICATE_HANDOVER;
    const int zero = 0;
    const int probe_timeout = 100;
    char client_endpoint[MAX_SOCKET_STRING];
    char replacement_endpoint[MAX_SOCKET_STRING];

    void *client = test_context_socket (ZLINK_SOCKET_ROUTER);
    TEST_ASSERT_SUCCESS_ERRNO (zlink_set_routing_id (client, "Z", 1));
    TEST_ASSERT_SUCCESS_ERRNO (
      zlink_set_option (client, ZLINK_OPT_LINGER, &zero, sizeof zero));
    TEST_ASSERT_SUCCESS_ERRNO (
      zlink_set_option (client, ZLINK_OPT_RID_DUPLICATE_POLICY, &handover, sizeof handover));
    bind_loopback_ipv4 (client, client_endpoint, sizeof client_endpoint);

    void *server_one = test_context_socket (ZLINK_SOCKET_ROUTER);
    TEST_ASSERT_SUCCESS_ERRNO (zlink_set_routing_id (server_one, "A", 1));
    TEST_ASSERT_SUCCESS_ERRNO (
      zlink_set_option (server_one, ZLINK_OPT_LINGER, &zero, sizeof zero));
    set_connect_routing_id (server_one, "Z");
    TEST_ASSERT_SUCCESS_ERRNO (zlink_connect (server_one, client_endpoint));

    send_request_to_exercise_completion_path (client, server_one, "A");

    void *server_two = test_context_socket (ZLINK_SOCKET_ROUTER);
    TEST_ASSERT_SUCCESS_ERRNO (zlink_set_routing_id (server_two, "A", 1));
    TEST_ASSERT_SUCCESS_ERRNO (
      zlink_set_option (server_two, ZLINK_OPT_LINGER, &zero, sizeof zero));
    TEST_ASSERT_SUCCESS_ERRNO (
      zlink_set_option (server_two, ZLINK_OPT_RCVTIMEO, &probe_timeout,
                        sizeof probe_timeout));
    bind_loopback_ipv4 (server_two, replacement_endpoint, sizeof replacement_endpoint);

    set_connect_routing_id (client, "A");
    TEST_ASSERT_SUCCESS_ERRNO (zlink_connect (client, replacement_endpoint));

    // Z sorts after A, so the A -> Z connection is the single direction both
    // peers select. A duplicate in the opposite direction must not displace it
    // and start an endless reconnect/handover loop.
    msleep (SETTLE_TIME);
    for (int i = 0; i < 10; ++i) {
        send_routed_string_expect_success (client, "A", "stable");
        recv_routed_string_expect_success (server_one, "stable", "Z");
    }

    char buffer[255];
    TEST_ASSERT_FAILURE_ERRNO (EAGAIN, test_recv_router (server_two, buffer, sizeof buffer, 0));

    //  The losing physical direction remains as an idle standby. When the
    //  selected direction closes, ROUTER promotes the existing standby
    //  without waiting for another TCP connection.
    test_context_socket_close_zero_linger (server_one);
    server_one = NULL;
    bool recovered = false;
    for (int i = 0; i < 50 && !recovered; ++i) {
        zlink_routing_id_t target = {};
        target.size = 1;
        target.data[0] = 'A';
        const int rc = test_stream_send_bytes (client, &target, "recovered", 9, 0);
        if (rc == -1) {
            TEST_ASSERT_EQUAL_INT (EHOSTUNREACH, errno);
            msleep (10);
            continue;
        }
        TEST_ASSERT_EQUAL_INT (9, rc);
        zlink_routing_id_t source = {};
        const int received = test_recv_router (server_two, buffer, sizeof buffer, 0, &source);
        if (received == -1) {
            TEST_ASSERT_EQUAL_INT (EAGAIN, errno);
            continue;
        }
        TEST_ASSERT_EQUAL_INT (1, source.size);
        TEST_ASSERT_EQUAL_INT ('Z', source.data[0]);
        TEST_ASSERT_EQUAL_INT (9, received);
        TEST_ASSERT_EQUAL_MEMORY ("recovered", buffer, 9);
        recovered = true;
    }
    TEST_ASSERT_TRUE_MESSAGE (
      recovered, "standby connector did not restore the route after selected pipe loss");

    //  The promoted reciprocal standby still carries the peer's stable node
    //  identity. The routed receive surface must not expose its internal
    //  five-byte standby routing ID to request handlers.
    send_request_to_exercise_completion_path (client, server_two, "A", "Z");

    test_context_socket_close_zero_linger (client);
    test_context_socket_close_zero_linger (server_two);
}

void test_repeated_cross_direction_reconnect_uses_current_endpoint ()
{
    const int handover = ZLINK_RID_DUPLICATE_HANDOVER;
    const int zero = 0;
    char client_endpoint[MAX_SOCKET_STRING];

    void *client = test_context_socket (ZLINK_SOCKET_ROUTER);
    TEST_ASSERT_SUCCESS_ERRNO (zlink_set_routing_id (client, "Z", 1));
    TEST_ASSERT_SUCCESS_ERRNO (
      zlink_set_option (client, ZLINK_OPT_LINGER, &zero, sizeof zero));
    TEST_ASSERT_SUCCESS_ERRNO (
      zlink_set_option (client, ZLINK_OPT_RID_DUPLICATE_POLICY,
                        &handover, sizeof handover));
    bind_loopback_ipv4 (
      client, client_endpoint, sizeof client_endpoint);

    const int event_timeout = 3000;
    const zlink_socket_monitor_event_mask_t connection_events =
      ZLINK_SOCKET_MONITOR_EVENT_CONNECTION_READY | ZLINK_SOCKET_MONITOR_EVENT_DISCONNECTED;
    //  A ROUTER reports each connection ready once it has adopted that
    //  connection as the selected route or as the standby. A disconnect also
    //  reports the remaining ready count, without the edge flag.
    const auto ready_connections = [] (test_monitor_probe_t *probe_) {
        int ready = 0;
        for (int i = 0; i < test_monitor_probe_count (probe_); ++i) {
            const zlink_monitor_event_t event = test_monitor_probe_record_at (probe_, i);
            if (event.event == ZLINK_EVENT_CONNECTION_READY
                && (event.flags & ZLINK_MONITOR_EVENT_FLAG_CONNECTION_READY_EDGE) != 0)
                ++ready;
        }
        return ready;
    };
    test_monitor_probe_t client_probe;
    void *client_monitor = open_test_monitor_probe (client, connection_events, &client_probe);
    int client_events_seen = 0;

    for (int lifecycle = 0; lifecycle < 16; ++lifecycle) {
        char server_endpoint[MAX_SOCKET_STRING];
        void *server = test_context_socket (ZLINK_SOCKET_ROUTER);
        TEST_ASSERT_SUCCESS_ERRNO (
          zlink_set_routing_id (server, "A", 1));
        TEST_ASSERT_SUCCESS_ERRNO (
          zlink_set_option (server, ZLINK_OPT_LINGER,
                            &zero, sizeof zero));
        TEST_ASSERT_SUCCESS_ERRNO (
          zlink_set_option (server, ZLINK_OPT_RID_DUPLICATE_POLICY,
                            &handover, sizeof handover));
        bind_loopback_ipv4 (
          server, server_endpoint, sizeof server_endpoint);
        test_monitor_probe_t server_probe;
        void *server_monitor = open_test_monitor_probe (server, connection_events, &server_probe);

        //  Both nodes configure a connector. A sorts before Z, so A -> Z is
        //  the selected direction and Z -> A remains the reciprocal standby.
        set_connect_routing_id (server, "Z");
        TEST_ASSERT_SUCCESS_ERRNO (
          zlink_connect (server, client_endpoint));

        //  Establish the deterministically selected A -> Z direction before
        //  creating its reciprocal standby. Otherwise a request can be
        //  admitted on the briefly sole Z -> A route and then receive its
        //  reply after both peers have converged to A -> Z. The requester
        //  correctly fences that reply to the request's exact submit pair.
        send_request_to_exercise_completion_path (
          client, server, "A");

        set_connect_routing_id (client, "A");
        TEST_ASSERT_SUCCESS_ERRNO (
          zlink_connect (client, server_endpoint));

        //  Let the reciprocal connection become the idle standby before the
        //  request that exercises the repeated cross-direction lifecycle.
        //  Each peer adopts it on its own, so wait for both of them.
        TEST_ASSERT_TRUE (zlink_test_wait_until (event_timeout, [&] {
            return ready_connections (&server_probe) == 2
                   && ready_connections (&client_probe) == 2 * (lifecycle + 1);
        }));
        close_test_monitor_probe (&server_monitor, &server_probe);
        send_request_to_exercise_completion_path (
          client, server, "A");

        //  Discovery removes the retired endpoint before the same RID is
        //  observed at the next endpoint. No physical pipe from this
        //  lifecycle may later take ownership of the stable RID.
        TEST_ASSERT_SUCCESS_ERRNO (
          zlink_disconnect (client, server_endpoint));
        test_context_socket_close_zero_linger (server);
        //  The client meets the next endpoint, so it is the peer that must
        //  have lost both connections, two transport lanes each.
        for (int lane = 0; lane < 4; ++lane) {
            int found = 0;
            TEST_ASSERT_TRUE (test_monitor_probe_wait_event_after (
              &client_probe, ZLINK_EVENT_DISCONNECTED, client_events_seen, event_timeout, &found));
            client_events_seen = found + 1;
        }
    }

    close_test_monitor_probe (&client_monitor, &client_probe);
    test_context_socket_close_zero_linger (client);
}

void test_async_handshake_preserves_outgoing_direction ()
{
    const int handover = ZLINK_RID_DUPLICATE_HANDOVER;
    const int zero = 0;
    const int probe_timeout = 500;
    char client_endpoint[MAX_SOCKET_STRING];
    char server_endpoint[MAX_SOCKET_STRING];

    void *client = test_context_socket (ZLINK_SOCKET_ROUTER);
    TEST_ASSERT_SUCCESS_ERRNO (zlink_set_routing_id (client, "C", 1));
    TEST_ASSERT_SUCCESS_ERRNO (
      zlink_set_option (client, ZLINK_OPT_LINGER, &zero, sizeof zero));
    TEST_ASSERT_SUCCESS_ERRNO (
      zlink_set_option (client, ZLINK_OPT_RID_DUPLICATE_POLICY, &handover, sizeof handover));
    bind_loopback_ipv4 (client, client_endpoint, sizeof client_endpoint);

    void *endpoint_reservation = test_context_socket (ZLINK_SOCKET_ROUTER);
    test_bind_own_port (endpoint_reservation, "tcp://127.0.0.1:*", server_endpoint,
                        sizeof server_endpoint);
    test_context_socket_close_zero_linger (endpoint_reservation);

    zlink_routing_id_t unavailable_rid;
    memset (&unavailable_rid, 0, sizeof unavailable_rid);
    unavailable_rid.size = 1;
    unavailable_rid.data[0] = 'X';
    zlink_msg_t unavailable_request;
    TEST_ASSERT_SUCCESS_ERRNO (zlink_msg_init_size (&unavailable_request, 1));
    *static_cast<unsigned char *> (zlink_msg_data (&unavailable_request)) = 0;
    zlink_completion_id_t unavailable_completion_id = 0;
    (void) zlink_request (client, &unavailable_rid, &unavailable_request, 1, ZLINK_SEND_FLAGS_DONTWAIT, 1, NULL, &unavailable_completion_id);

    // Start the connection before the peer exists so its routing id cannot be
    // available when the locally initiated pipe is first attached.
    TEST_ASSERT_SUCCESS_ERRNO (zlink_connect (client, server_endpoint));
    msleep (SETTLE_TIME);

    void *server_one = test_context_socket (ZLINK_SOCKET_ROUTER);
    TEST_ASSERT_SUCCESS_ERRNO (zlink_set_routing_id (server_one, "S", 1));
    TEST_ASSERT_SUCCESS_ERRNO (
      zlink_set_option (server_one, ZLINK_OPT_LINGER, &zero, sizeof zero));
    TEST_ASSERT_SUCCESS_ERRNO (
      zlink_set_option (server_one, ZLINK_OPT_RCVTIMEO, &probe_timeout,
                        sizeof probe_timeout));
    TEST_ASSERT_SUCCESS_ERRNO (zlink_bind (server_one, server_endpoint));

    // No connect routing id is supplied. The client therefore learns S from
    // the asynchronous handshake and must retain that it initiated this pipe.
    send_request_to_exercise_completion_path (client, server_one, "S");

    void *server_two = test_context_socket (ZLINK_SOCKET_DEALER);
    TEST_ASSERT_SUCCESS_ERRNO (zlink_set_routing_id (server_two, "S", 1));
    TEST_ASSERT_SUCCESS_ERRNO (
      zlink_set_option (server_two, ZLINK_OPT_LINGER, &zero, sizeof zero));
    TEST_ASSERT_SUCCESS_ERRNO (
      zlink_set_option (server_two, ZLINK_OPT_RCVTIMEO, &probe_timeout,
                        sizeof probe_timeout));

    // C sorts before S, so the original C -> S ROUTER direction must remain
    // selected when a new inbound peer claims S. Losing the anonymous pipe's
    // direction makes this look like a same-side reconnect and incorrectly
    // hands S over to the DEALER.
    TEST_ASSERT_SUCCESS_ERRNO (zlink_connect (server_two, client_endpoint));
    send_string_expect_success (server_two, "identify", 0);
    msleep (SETTLE_TIME);

    for (int i = 0; i < 10; ++i) {
        send_routed_string_expect_success (client, "S", "stable");
        recv_routed_string_expect_success (server_one, "stable", "C");
    }

    char buffer[255];
    TEST_ASSERT_FAILURE_ERRNO (EAGAIN, zlink_recv (server_two, buffer, sizeof buffer, 0));

    test_context_socket_close_zero_linger (server_two);
    test_context_socket_close_zero_linger (client);
    test_context_socket_close_zero_linger (server_one);
}

int main ()
{
    setup_test_environment ();

#define RUN_SELECTED(test_)                                                        \
    do {                                                                           \
        if (should_run_router_handover_test (#test_))                               \
            RUN_TEST (test_);                                                       \
    } while (false)

    UNITY_BEGIN ();
    RUN_SELECTED (test_callback_dispatch_same_direction_reconnect_handover);
    RUN_SELECTED (test_callback_dispatch_cross_direction_duplicate_converges);
    RUN_SELECTED (test_repeated_cross_direction_reconnect_uses_current_endpoint);
    RUN_SELECTED (test_async_handshake_preserves_outgoing_direction);
#undef RUN_SELECTED
    return UNITY_END ();
}
