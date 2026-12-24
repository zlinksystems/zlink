/* SPDX-License-Identifier: MPL-2.0 */

#include "testutil_unity.hpp"

#include "api/socket/socket_api_internal.hpp"
#include "core/session_base.hpp"
#include "protocol/wire.hpp"
#include "sockets/common/socket_base.hpp"

#include <chrono>
#include <condition_variable>
#include <mutex>
#include <vector>

namespace
{
const int event_timeout_ms = 2000;
const char payload = 'x';

void *monitor = NULL;
fd_t network_peer = retired_fd;

// Holds the I/O thread right after it reported a disconnect, before it goes on
// to tear the connection down.
struct disconnect_gate_t
{
    std::mutex mutex;
    std::condition_variable changed;
    bool reported;
    bool released;
};

disconnect_gate_t gate;

void hold_after_disconnect_report (zlink::accepted_progress_test_stage_t stage_,
                                   zlink::socket_base_t *)
{
    if (stage_ != zlink::accepted_progress_test_disconnect_reported)
        return;
    std::unique_lock<std::mutex> lock (gate.mutex);
    gate.reported = true;
    gate.changed.notify_all ();
    gate.changed.wait_for (lock, std::chrono::milliseconds (2 * event_timeout_ms),
                           [] { return gate.released; });
}

bool wait_for_disconnect_report ()
{
    std::unique_lock<std::mutex> lock (gate.mutex);
    return gate.changed.wait_for (lock, std::chrono::milliseconds (event_timeout_ms),
                                  [] { return gate.reported; });
}

void release_gate ()
{
    std::lock_guard<std::mutex> lock (gate.mutex);
    gate.released = true;
    gate.changed.notify_all ();
}

void *open_stream (zlink_stream_recv_mode_t mode_, char (&endpoint_)[MAX_SOCKET_STRING])
{
    void *stream = test_context_socket (ZLINK_SOCKET_STREAM);
    const int linger = 0;
    TEST_ASSERT_SUCCESS_ERRNO (zlink_set_stream_option (
      stream, ZLINK_STREAM_OPT_RECV_MODE, &mode_, sizeof (mode_)));
    TEST_ASSERT_SUCCESS_ERRNO (zlink_set_option (
      stream, ZLINK_OPT_RCVTIMEO, &event_timeout_ms, sizeof (event_timeout_ms)));
    TEST_ASSERT_SUCCESS_ERRNO (
      zlink_set_option (stream, ZLINK_OPT_LINGER, &linger, sizeof (linger)));

    const zlink_socket_monitor_open_options_t options = {
      ZLINK_EVENT_CONNECTION_READY | ZLINK_EVENT_DISCONNECTED, 0};
    monitor = zlink_socket_monitor_open (stream, &options);
    TEST_ASSERT_NOT_NULL (monitor);

    bind_loopback_ipv4 (stream, endpoint_, sizeof (endpoint_));
    network_peer = connect_socket (endpoint_, AF_INET, IPPROTO_TCP);
    return stream;
}

void send_from_peer (const void *data_, size_t size_)
{
    TEST_ASSERT_EQUAL_INT (static_cast<int> (size_),
                           send (network_peer, static_cast<const char *> (data_),
                                 static_cast<int> (size_), 0));
}

void close_peer ()
{
    TEST_ASSERT_SUCCESS_RAW_ERRNO (close (network_peer));
    network_peer = retired_fd;
}

zlink_socket_monitor_event_t next_event (uint64_t expected_)
{
    zlink_pollitem_t item = {monitor, 0, ZLINK_POLLIN, 0};
    TEST_ASSERT_EQUAL_INT (1, zlink_poll (&item, 1, event_timeout_ms, NULL));
    zlink_socket_monitor_event_t event = {};
    TEST_ASSERT_EQUAL_INT (ZLINK_RECV_OK, zlink_socket_monitor_recv (
      monitor, &event, ZLINK_RECV_FLAGS_DONTWAIT));
    TEST_ASSERT_EQUAL_UINT64 (expected_, event.event);
    return event;
}

void assert_send_rejected (void *stream_, const zlink_routing_id_t &rid_)
{
    zlink_msg_t reply;
    TEST_ASSERT_SUCCESS_ERRNO (zlink_msg_init_size (&reply, 1));
    static_cast<char *> (zlink_msg_data (&reply))[0] = 'y';
    const zlink_submit_result_t result = zlink_send_rid (
      stream_, &rid_, &reply, 1, ZLINK_SEND_FLAGS_DONTWAIT, NULL, NULL);
    const int send_errno = errno;
    TEST_ASSERT_EQUAL_INT_MESSAGE (ZLINK_SUBMIT_NOT_CONNECTED, result,
                                   "a send after DISCONNECTED must be refused");
    TEST_ASSERT_EQUAL_INT (EHOSTUNREACH, send_errno);
}

// The I/O thread stays held between the event and the rest of the teardown
// while this thread receives the event and sends.
void assert_send_rejected_on_disconnected (void *stream_,
                                           const zlink_socket_monitor_event_t &ready_)
{
    TEST_ASSERT_TRUE (wait_for_disconnect_report ());
    const zlink_socket_monitor_event_t disconnected =
      next_event (ZLINK_EVENT_DISCONNECTED);
    TEST_ASSERT_EQUAL_UINT64 (ready_.connection_id, disconnected.connection_id);
    assert_send_rejected (stream_, ready_.routing_id);
    release_gate ();
}

void test_send_rejected_after_peer_close ()
{
    char endpoint[MAX_SOCKET_STRING];
    void *stream = open_stream (ZLINK_STREAM_RECV_MODE_RAW, endpoint);
    const zlink_socket_monitor_event_t ready = next_event (ZLINK_EVENT_CONNECTION_READY);

    zlink::test_set_accepted_progress_hook (&hold_after_disconnect_report);
    close_peer ();
    assert_send_rejected_on_disconnected (stream, ready);
    test_context_socket_close_zero_linger (stream);
}

void test_send_rejected_after_unbind ()
{
    char endpoint[MAX_SOCKET_STRING];
    void *stream = open_stream (ZLINK_STREAM_RECV_MODE_RAW, endpoint);
    const zlink_socket_monitor_event_t ready = next_event (ZLINK_EVENT_CONNECTION_READY);

    zlink::test_set_accepted_progress_hook (&hold_after_disconnect_report);
    TEST_ASSERT_SUCCESS_ERRNO (zlink_unbind (stream, endpoint));
    assert_send_rejected_on_disconnected (stream, ready);
    test_context_socket_close_zero_linger (stream);
}

// The socket thread ends the connection here, and the engine follows. Only the
// first of them may report it.
void test_invalid_packet_reports_one_disconnect ()
{
    char endpoint[MAX_SOCKET_STRING];
    void *stream = open_stream (ZLINK_STREAM_RECV_MODE_PACKET, endpoint);
    const int64_t limit = 1024;
    TEST_ASSERT_SUCCESS_ERRNO (
      zlink_set_option (stream, ZLINK_OPT_MAXMSGSIZE, &limit, sizeof (limit)));
    const zlink_socket_monitor_event_t ready = next_event (ZLINK_EVENT_CONNECTION_READY);
    zlink::test_set_accepted_progress_hook (&hold_after_disconnect_report);

    // A four-GiB body cannot fit the configured maximum message size.
    const unsigned char invalid[] = {0, 1, 0xff, 0xff, 0xff, 0xff};
    send_from_peer (invalid, sizeof (invalid));
    zlink_msg_t header, body;
    TEST_ASSERT_SUCCESS_ERRNO (zlink_msg_init (&header));
    TEST_ASSERT_SUCCESS_ERRNO (zlink_msg_init (&body));
    const zlink_routing_id_t *rid = NULL;
    TEST_ASSERT_NOT_EQUAL (ZLINK_RECV_OK, zlink_stream_recv_packet (
      stream, &rid, &header, &body, ZLINK_RECV_FLAGS_NONE));
    TEST_ASSERT_SUCCESS_ERRNO (zlink_msg_close (&header));
    TEST_ASSERT_SUCCESS_ERRNO (zlink_msg_close (&body));

    const zlink_socket_monitor_event_t disconnected =
      next_event (ZLINK_EVENT_DISCONNECTED);
    TEST_ASSERT_EQUAL_UINT64 (ready.connection_id, disconnected.connection_id);
    TEST_ASSERT_EQUAL_UINT64 (ZLINK_DISCONNECT_REASON_TRANSPORT_ERROR,
                              disconnected.value);
    assert_send_rejected (stream, ready.routing_id);

    TEST_ASSERT_TRUE (wait_for_disconnect_report ());
    release_gate ();
    next_event (ZLINK_EVENT_CONNECTION_READY);
    zlink_pollitem_t item = {monitor, 0, ZLINK_POLLIN, 0};
    TEST_ASSERT_EQUAL_INT_MESSAGE (0, zlink_poll (&item, 1, 100, NULL),
                                   "one connection must report one DISCONNECTED");
    test_context_socket_close_zero_linger (stream);
}

void test_data_received_before_disconnect_is_delivered ()
{
    char endpoint[MAX_SOCKET_STRING];
    void *stream = open_stream (ZLINK_STREAM_RECV_MODE_RAW, endpoint);
    next_event (ZLINK_EVENT_CONNECTION_READY);

    std::vector<unsigned char> sent (4096);
    for (size_t i = 0; i < sent.size (); i += 4)
        zlink::put_uint32 (&sent[i], static_cast<uint32_t> (i));
    send_from_peer (sent.data (), sent.size ());
    close_peer ();
    next_event (ZLINK_EVENT_DISCONNECTED);

    std::vector<unsigned char> received;
    while (received.size () < sent.size ()) {
        zlink_msg_t part;
        TEST_ASSERT_GREATER_THAN (0, test_recv_single_msg (&part, stream, 0, NULL, NULL));
        const unsigned char *data =
          static_cast<const unsigned char *> (zlink_msg_data (&part));
        received.insert (received.end (), data, data + zlink_msg_size (&part));
        TEST_ASSERT_SUCCESS_ERRNO (zlink_msg_close (&part));
    }
    TEST_ASSERT_EQUAL_UINT (sent.size (), received.size ());
    TEST_ASSERT_EQUAL_MEMORY (sent.data (), received.data (), sent.size ());
    test_context_socket_close_zero_linger (stream);
}

// Many of these connections end before the socket thread attaches them, so
// their ready entry is recorded after the engine reported the disconnect.
void test_ready_count_returns_to_zero_after_short_connections ()
{
    char endpoint[MAX_SOCKET_STRING];
    void *stream = open_stream (ZLINK_STREAM_RECV_MODE_RAW, endpoint);
    close_peer ();
    for (int i = 0; i < 300; ++i) {
        network_peer = connect_socket (endpoint, AF_INET, IPPROTO_TCP);
        close_peer ();
    }

    // The event sequence ends when every connection is gone.
    zlink_pollitem_t item = {monitor, 0, ZLINK_POLLIN, 0};
    while (zlink_poll (&item, 1, 300, NULL) == 1) {
        zlink_socket_monitor_event_t event = {};
        TEST_ASSERT_EQUAL_INT (ZLINK_RECV_OK, zlink_socket_monitor_recv (
          monitor, &event, ZLINK_RECV_FLAGS_DONTWAIT));
    }
    TEST_ASSERT_EQUAL_UINT32 (
      0, as_socket_handle (stream).socket->test_monitor_ready_count ());
    test_context_socket_close_zero_linger (stream);
}
}

void setUp ()
{
    gate.reported = false;
    gate.released = false;
    setup_test_context ();
}

void tearDown ()
{
    zlink::test_set_accepted_progress_hook (NULL);
    release_gate ();
    if (network_peer != retired_fd)
        close_peer ();
    if (monitor)
        TEST_ASSERT_EQUAL_INT (ZLINK_CLOSE_OK, zlink_monitor_close (&monitor));
    teardown_test_context ();
}

int main ()
{
    setup_test_environment ();
    UNITY_BEGIN ();
    RUN_TEST (test_send_rejected_after_peer_close);
    RUN_TEST (test_send_rejected_after_unbind);
    RUN_TEST (test_invalid_packet_reports_one_disconnect);
    RUN_TEST (test_data_received_before_disconnect_is_delivered);
    RUN_TEST (test_ready_count_returns_to_zero_after_short_connections);
    return UNITY_END ();
}
