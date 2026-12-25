/* SPDX-License-Identifier: MPL-2.0 */

#include "testutil_unity.hpp"

#include "api/socket/socket_api_internal.hpp"
#include "core/session_base.hpp"
#include "protocol/wire.hpp"
#include "sockets/common/socket_base.hpp"
#include "testutil_zmp_wire.hpp"

#include <chrono>
#include <condition_variable>
#include <mutex>
#include <vector>

namespace
{
const int event_timeout_ms = 2000;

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
    // The hold ran out before the release. What the test saw then says nothing
    // about the moment of the report.
    bool expired;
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
    if (!gate.changed.wait_for (lock, std::chrono::milliseconds (2 * event_timeout_ms),
                                [] { return gate.released; }))
        gate.expired = true;
}

bool wait_for_disconnect_report ()
{
    std::unique_lock<std::mutex> lock (gate.mutex);
    return gate.changed.wait_for (lock, std::chrono::milliseconds (event_timeout_ms),
                                  [] { return gate.reported; });
}

// Returns whether the I/O thread was held from its report until now.
bool release_gate ()
{
    std::lock_guard<std::mutex> lock (gate.mutex);
    gate.released = true;
    gate.changed.notify_all ();
    return gate.reported && !gate.expired;
}

void bind_monitored (void *socket_, char (&endpoint_)[MAX_SOCKET_STRING])
{
    const int linger = 0;
    TEST_ASSERT_SUCCESS_ERRNO (zlink_set_option (
      socket_, ZLINK_OPT_RCVTIMEO, &event_timeout_ms, sizeof (event_timeout_ms)));
    TEST_ASSERT_SUCCESS_ERRNO (
      zlink_set_option (socket_, ZLINK_OPT_LINGER, &linger, sizeof (linger)));

    const zlink_socket_monitor_open_options_t options = {
      ZLINK_EVENT_CONNECTION_READY | ZLINK_EVENT_DISCONNECTED | ZLINK_EVENT_ACCEPT_FAILED, 0};
    monitor = zlink_socket_monitor_open (socket_, &options);
    TEST_ASSERT_NOT_NULL (monitor);

    bind_loopback_ipv4 (socket_, endpoint_, sizeof (endpoint_));
    network_peer = connect_socket (endpoint_, AF_INET, IPPROTO_TCP);
}

void *open_stream (zlink_stream_recv_mode_t mode_, char (&endpoint_)[MAX_SOCKET_STRING])
{
    void *stream = test_context_socket (ZLINK_SOCKET_STREAM);
    TEST_ASSERT_SUCCESS_ERRNO (zlink_set_stream_option (
      stream, ZLINK_STREAM_OPT_RECV_MODE, &mode_, sizeof (mode_)));
    bind_monitored (stream, endpoint_);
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

// Returns false when no event came in time.
bool receive_event (zlink_socket_monitor_event_t *event_)
{
    zlink_pollitem_t item = {monitor, 0, ZLINK_POLLIN, 0};
    const int ready = zlink_poll (&item, 1, event_timeout_ms, NULL);
    TEST_ASSERT_NOT_EQUAL (-1, ready);
    if (ready == 0)
        return false;
    TEST_ASSERT_EQUAL_INT (ZLINK_RECV_OK, zlink_socket_monitor_recv (
      monitor, event_, ZLINK_RECV_FLAGS_DONTWAIT));
    return true;
}

zlink_socket_monitor_event_t next_event (uint64_t expected_)
{
    zlink_socket_monitor_event_t event = {};
    TEST_ASSERT_TRUE_MESSAGE (receive_event (&event), "no monitor event in time");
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
    TEST_ASSERT_TRUE_MESSAGE (release_gate (), "the teardown went on before the send");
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

    // The engine has reported by now, if it does. Events keep their order, so
    // its event would come before the first one of a later connection.
    TEST_ASSERT_TRUE (wait_for_disconnect_report ());
    release_gate ();
    close_peer ();
    network_peer = connect_socket (endpoint, AF_INET, IPPROTO_TCP);
    zlink_socket_monitor_event_t event = {};
    do {
        TEST_ASSERT_TRUE_MESSAGE (receive_event (&event), "no monitor event in time");
        TEST_ASSERT_EQUAL_UINT64_MESSAGE (ZLINK_EVENT_CONNECTION_READY, event.event,
                                          "one connection must report one DISCONNECTED");
    } while (event.connection_id == ready.connection_id);
    test_context_socket_close_zero_linger (stream);
}

// Receives without waiting while the I/O thread is still held after its report.
void assert_readable_on_disconnected (void *socket_, const void *data_, size_t size_)
{
    TEST_ASSERT_TRUE (wait_for_disconnect_report ());
    next_event (ZLINK_EVENT_DISCONNECTED);

    std::vector<unsigned char> received;
    while (received.size () < size_) {
        zlink_msg_t part;
        TEST_ASSERT_SUCCESS_ERRNO (zlink_msg_init (&part));
        const int part_size =
          test_recv_single_msg (&part, socket_, ZLINK_RECV_FLAGS_DONTWAIT, NULL, NULL);
        TEST_ASSERT_GREATER_THAN_MESSAGE (0, part_size,
                                          "data received before DISCONNECTED must be readable");
        const unsigned char *data =
          static_cast<const unsigned char *> (zlink_msg_data (&part));
        received.insert (received.end (), data, data + part_size);
        TEST_ASSERT_SUCCESS_ERRNO (zlink_msg_close (&part));
    }
    TEST_ASSERT_TRUE_MESSAGE (release_gate (), "the teardown went on before the receive");
    TEST_ASSERT_EQUAL_UINT (size_, received.size ());
    TEST_ASSERT_EQUAL_MEMORY (data_, received.data (), size_);
}

// STREAM hands over each read as it completes, so this held before #908 too.
// It guards the data against a teardown that reports first and hands over later.
void test_stream_data_is_readable_on_disconnected ()
{
    char endpoint[MAX_SOCKET_STRING];
    void *stream = open_stream (ZLINK_STREAM_RECV_MODE_RAW, endpoint);
    next_event (ZLINK_EVENT_CONNECTION_READY);

    std::vector<unsigned char> sent (4096);
    for (size_t i = 0; i < sent.size (); i += 4)
        zlink::put_uint32 (&sent[i], static_cast<uint32_t> (i));
    zlink::test_set_accepted_progress_hook (&hold_after_disconnect_report);
    send_from_peer (sent.data (), sent.size ());
    close_peer ();
    assert_readable_on_disconnected (stream, sent.data (), sent.size ());
    test_context_socket_close_zero_linger (stream);
}

// A malformed frame ends the read that also carried a good message. The engine
// still holds that message when it fails, so only the order in the teardown
// makes it readable on DISCONNECTED.
void test_message_before_malformed_frame_is_readable_on_disconnected ()
{
    char endpoint[MAX_SOCKET_STRING];
    void *pair = test_context_socket (ZLINK_SOCKET_PAIR);
    bind_monitored (pair, endpoint);
    std::vector<unsigned char> handshake = test_zmp_wire::pair_hello_frame ();
    test_zmp_wire::append_wire_frame (&handshake, test_zmp_wire::pair_ready_frame ());
    send_from_peer (handshake.data (), handshake.size ());
    next_event (ZLINK_EVENT_CONNECTION_READY);

    const unsigned char message[] = {'l', 'a', 's', 't'};
    std::vector<unsigned char> frames = test_zmp_wire::make_zmp_wire_frame (
      0, test_zmp_wire::zmp_kind_data, 0, message, sizeof (message));
    std::vector<unsigned char> malformed = frames;
    malformed[0] = 0;
    test_zmp_wire::append_wire_frame (&frames, malformed);
    zlink::test_set_accepted_progress_hook (&hold_after_disconnect_report);
    send_from_peer (frames.data (), frames.size ());
    assert_readable_on_disconnected (pair, message, sizeof (message));
    test_context_socket_close_zero_linger (pair);
}

// The handle must not live in an assertion: a failure skips its destructor.
uint32_t ready_count (void *socket_)
{
    return as_socket_handle (socket_).socket->test_monitor_ready_count ();
}

// Many of these connections end before the socket thread attaches them, so
// their ready entry is recorded after the engine reported the disconnect.
void test_ready_count_returns_to_zero_after_short_connections ()
{
    const int connection_count = 301;
    char endpoint[MAX_SOCKET_STRING];
    void *stream = open_stream (ZLINK_STREAM_RECV_MODE_RAW, endpoint);
    close_peer ();
    for (int i = 1; i < connection_count; ++i) {
        network_peer = connect_socket (endpoint, AF_INET, IPPROTO_TCP);
        close_peer ();
    }

    // Every connection ends in one DISCONNECTED, or in one ACCEPT_FAILED when
    // the system refuses it. Each accepted one also reports one ready edge,
    // after its ready entry is recorded.
    int recorded = 0, disconnected = 0, refused = 0;
    zlink_socket_monitor_event_t event = {};
    while (disconnected + refused < connection_count || recorded < disconnected) {
        if (!receive_event (&event)) {
            TEST_ASSERT_EQUAL_INT_MESSAGE (connection_count, disconnected + refused,
                                           "not every connection ended");
            TEST_ASSERT_EQUAL_INT_MESSAGE (disconnected, recorded,
                                           "not every connection became ready");
        }
        disconnected += event.event == ZLINK_EVENT_DISCONNECTED;
        refused += event.event == ZLINK_EVENT_ACCEPT_FAILED;
        recorded += event.event == ZLINK_EVENT_CONNECTION_READY
                    && (event.flags & ZLINK_MONITOR_EVENT_FLAG_CONNECTION_READY_EDGE) != 0;
    }

    // No entry can be added any more, and each removal is followed by an event.
    while (ready_count (stream) != 0) {
        if (!receive_event (&event)) {
            const uint32_t left = ready_count (stream);
            TEST_ASSERT_EQUAL_UINT32_MESSAGE (0, left, "ended connections still count as ready");
        }
    }
    test_context_socket_close_zero_linger (stream);
}
}

void setUp ()
{
    gate.reported = false;
    gate.released = false;
    gate.expired = false;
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
    RUN_TEST (test_stream_data_is_readable_on_disconnected);
    RUN_TEST (test_message_before_malformed_frame_is_readable_on_disconnected);
    RUN_TEST (test_ready_count_returns_to_zero_after_short_connections);
    return UNITY_END ();
}
