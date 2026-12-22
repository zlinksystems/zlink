/* SPDX-License-Identifier: MPL-2.0 */

#include "testutil_unity.hpp"

namespace
{
const int event_timeout_ms = 2000;
const char payload = 'x';
void *monitor = NULL;
void *peer_monitor = NULL;
fd_t network_peer = retired_fd;

void *open_stream ()
{
    void *stream = test_context_socket (ZLINK_SOCKET_STREAM);
    const zlink_stream_recv_mode_t mode = ZLINK_STREAM_RECV_MODE_RAW;
    TEST_ASSERT_SUCCESS_ERRNO (zlink_set_stream_option (
      stream, ZLINK_STREAM_OPT_RECV_MODE, &mode, sizeof (mode)));
    TEST_ASSERT_SUCCESS_ERRNO (zlink_set_option (
      stream, ZLINK_OPT_RCVTIMEO, &event_timeout_ms, sizeof (event_timeout_ms)));

    const zlink_socket_monitor_open_options_t options = {
      ZLINK_EVENT_CONNECTION_READY | ZLINK_EVENT_DISCONNECTED, 0};
    monitor = zlink_socket_monitor_open (stream, &options);
    TEST_ASSERT_NOT_NULL (monitor);
    return stream;
}

zlink_socket_monitor_event_t next_event (void *monitor_)
{
    zlink_pollitem_t item = {monitor_, 0, ZLINK_POLLIN, 0};
    TEST_ASSERT_EQUAL_INT (1, zlink_poll (&item, 1, event_timeout_ms, NULL));
    zlink_socket_monitor_event_t event = {};
    TEST_ASSERT_EQUAL_INT (ZLINK_RECV_OK, zlink_socket_monitor_recv (
      monitor_, &event, ZLINK_RECV_FLAGS_DONTWAIT));
    return event;
}

void assert_identifies_peer (const zlink_routing_id_t &peer_rid_,
                             const zlink_socket_monitor_event_t &event_)
{
    TEST_ASSERT_EQUAL_UINT (peer_rid_.size, event_.routing_id.size);
    TEST_ASSERT_EQUAL_MEMORY (peer_rid_.data, event_.routing_id.data, peer_rid_.size);
}

zlink_socket_monitor_event_t assert_single_ready (void *stream_, void *monitor_)
{
    const zlink_routing_id_t *packet_rid = NULL;
    zlink_msg_t packet;
    TEST_ASSERT_EQUAL_INT (1, test_recv_single_msg (&packet, stream_, 0, NULL, &packet_rid));
    TEST_ASSERT_EQUAL_MEMORY (&payload, zlink_msg_data (&packet), sizeof (payload));
    TEST_ASSERT_SUCCESS_ERRNO (zlink_msg_close (&packet));

    const zlink_socket_monitor_event_t ready = next_event (monitor_);
    zlink_socket_monitor_event_t extra = {};
    TEST_ASSERT_EQUAL_INT_MESSAGE (
      ZLINK_RECV_NO_DATA,
      zlink_socket_monitor_recv (monitor_, &extra, ZLINK_RECV_FLAGS_DONTWAIT),
      "one peer must publish exactly one CONNECTION_READY before close");
    TEST_ASSERT_EQUAL_UINT64 (ZLINK_EVENT_CONNECTION_READY, ready.event);
    TEST_ASSERT_EQUAL_UINT64 (1, ready.value);
    TEST_ASSERT_EQUAL_UINT32 (ZLINK_MONITOR_EVENT_FLAG_CONNECTION_READY_EDGE, ready.flags);
    TEST_ASSERT_TRUE (ready.connection_id != 0);
    TEST_ASSERT_NOT_NULL (packet_rid);
    TEST_ASSERT_EQUAL_UINT (packet_rid->size, ready.routing_id.size);
    TEST_ASSERT_EQUAL_MEMORY (packet_rid->data, ready.routing_id.data, packet_rid->size);
    TEST_ASSERT_EQUAL_INT (1, test_stream_send_bytes (
      stream_, &ready.routing_id, &payload, sizeof (payload), ZLINK_DONTWAIT));
    return ready;
}

void assert_disconnect (void *stream_,
                        void *monitor_,
                        const zlink_socket_monitor_event_t &ready_)
{
    const zlink_socket_monitor_event_t disconnected = next_event (monitor_);
    TEST_ASSERT_EQUAL_UINT64 (ZLINK_EVENT_DISCONNECTED, disconnected.event);
    TEST_ASSERT_EQUAL_UINT64 (ready_.connection_id, disconnected.connection_id);
    assert_identifies_peer (ready_.routing_id, disconnected);
    const zlink_socket_monitor_event_t snapshot = next_event (monitor_);
    TEST_ASSERT_EQUAL_UINT64 (ZLINK_EVENT_CONNECTION_READY, snapshot.event);
    TEST_ASSERT_EQUAL_UINT64 (0, snapshot.value);
    TEST_ASSERT_EQUAL_UINT32 (0, snapshot.flags);
    zlink_pollitem_t item = {monitor_, 0, ZLINK_POLLIN, 0};
    TEST_ASSERT_EQUAL_INT_MESSAGE (
      0, zlink_poll (&item, 1, 50, NULL), "unexpected monitor event after disconnect");
    test_context_socket_close_zero_linger (stream_);
}

void run_network_stream_monitor (bool ipc_)
{
    void *stream = open_stream ();
    char endpoint[MAX_SOCKET_STRING];
    if (ipc_)
        bind_loopback_ipc (stream, endpoint, sizeof (endpoint));
    else
        bind_loopback_ipv4 (stream, endpoint, sizeof (endpoint));

    network_peer = ipc_
                     ? connect_socket (endpoint + sizeof ("ipc://") - 1, AF_UNIX, 0)
                     : connect_socket (endpoint, AF_INET, IPPROTO_TCP);
    TEST_ASSERT_EQUAL_INT (1, send (network_peer, &payload, sizeof (payload), 0));
    const zlink_socket_monitor_event_t ready = assert_single_ready (stream, monitor);
    TEST_ASSERT_SUCCESS_RAW_ERRNO (close (network_peer));
    network_peer = retired_fd;
    assert_disconnect (stream, monitor, ready);
}

void test_stream_tcp_single_ready ()
{
    run_network_stream_monitor (false);
}

void test_stream_ipc_single_ready ()
{
    if (!zlink_has ("ipc"))
        TEST_IGNORE_MESSAGE ("ipc is not available");
    run_network_stream_monitor (true);
}

void test_stream_inproc_single_ready ()
{
    void *stream = open_stream ();
    void *peer = test_context_socket (ZLINK_SOCKET_PAIR);
    const char *endpoint = "inproc://stream-monitor-ready";
    TEST_ASSERT_SUCCESS_ERRNO (zlink_bind (stream, endpoint));
    TEST_ASSERT_SUCCESS_ERRNO (zlink_connect (peer, endpoint));
    TEST_ASSERT_EQUAL_INT (1, zlink_send (peer, &payload, sizeof (payload), 0));
    const zlink_socket_monitor_event_t ready = assert_single_ready (stream, monitor);

    test_context_socket_close_zero_linger (peer);
    assert_disconnect (stream, monitor, ready);
}

//  A monitor event's routing ID identifies the peer (core spec 06-monitoring).
//  The 4-byte ID that STREAM assigns to this connection names the PAIR side, so
//  it must not replace the STREAM's identity in the PAIR's own events.
void test_stream_inproc_peer_events_identify_stream ()
{
    void *stream = open_stream ();
    zlink_routing_id_t stream_rid = {};
    TEST_ASSERT_SUCCESS_ERRNO (zlink_get_routing_id (stream, &stream_rid));
    const char *endpoint = "inproc://stream-peer-identity";
    TEST_ASSERT_SUCCESS_ERRNO (zlink_bind (stream, endpoint));

    void *peer = test_context_socket (ZLINK_SOCKET_PAIR);
    const zlink_socket_monitor_open_options_t peer_options = {
      ZLINK_EVENT_CONNECTION_READY | ZLINK_EVENT_DISCONNECTED, 0};
    peer_monitor = zlink_socket_monitor_open (peer, &peer_options);
    TEST_ASSERT_NOT_NULL (peer_monitor);
    TEST_ASSERT_SUCCESS_ERRNO (zlink_connect (peer, endpoint));

    const zlink_socket_monitor_event_t peer_ready = next_event (peer_monitor);
    TEST_ASSERT_EQUAL_UINT64 (ZLINK_EVENT_CONNECTION_READY, peer_ready.event);
    TEST_ASSERT_EQUAL_UINT64 (1, peer_ready.value);
    assert_identifies_peer (stream_rid, peer_ready);

    //  Receiving the packet proves that STREAM has assigned its ID.
    TEST_ASSERT_EQUAL_INT (1, zlink_send (peer, &payload, sizeof (payload), 0));
    assert_single_ready (stream, monitor);
    test_context_socket_close_zero_linger (stream);

    const zlink_socket_monitor_event_t peer_disconnected = next_event (peer_monitor);
    TEST_ASSERT_EQUAL_UINT64 (ZLINK_EVENT_DISCONNECTED, peer_disconnected.event);
    TEST_ASSERT_EQUAL_UINT64 (peer_ready.connection_id, peer_disconnected.connection_id);
    assert_identifies_peer (stream_rid, peer_disconnected);
    test_context_socket_close_zero_linger (peer);
}
}

void setUp ()
{
    setup_test_context ();
}

void tearDown ()
{
    if (network_peer != retired_fd) {
        close (network_peer);
        network_peer = retired_fd;
    }
    if (monitor)
        TEST_ASSERT_EQUAL_INT (ZLINK_CLOSE_OK, zlink_monitor_close (&monitor));
    if (peer_monitor)
        TEST_ASSERT_EQUAL_INT (ZLINK_CLOSE_OK, zlink_monitor_close (&peer_monitor));
    teardown_test_context ();
}

int main ()
{
    setup_test_environment ();
    UNITY_BEGIN ();
    RUN_TEST (test_stream_tcp_single_ready);
    RUN_TEST (test_stream_ipc_single_ready);
    RUN_TEST (test_stream_inproc_single_ready);
    RUN_TEST (test_stream_inproc_peer_events_identify_stream);
    return UNITY_END ();
}
