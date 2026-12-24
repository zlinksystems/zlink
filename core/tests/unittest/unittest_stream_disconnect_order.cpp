/* SPDX-License-Identifier: MPL-2.0 */

#include "testutil_unity.hpp"

#include "engine/asio/asio_engine.hpp"
#include "protocol/wire.hpp"

#include <chrono>
#include <condition_variable>
#include <mutex>
#include <vector>

namespace
{
const int event_timeout_ms = 2000;
const char initial_payload = 'x';
const uint32_t frame_magic = 0x5A4C494Eu;
const size_t frame_count = 64;
const size_t frame_size = 8;

void *monitor = NULL;
fd_t network_peer = retired_fd;

struct disconnect_pause_gate_t
{
    std::mutex mutex;
    std::condition_variable cv;
    bool armed = false;
    bool entered = false;
    bool release = false;
    int hit_count = 0;
};

void on_engine_disconnected_pause (void *userdata_)
{
    disconnect_pause_gate_t *const gate =
      static_cast<disconnect_pause_gate_t *> (userdata_);
    std::unique_lock<std::mutex> lock (gate->mutex);
    if (!gate->armed)
        return;
    gate->armed = false;
    gate->entered = true;
    ++gate->hit_count;
    gate->cv.notify_all ();
    gate->cv.wait_for (lock, std::chrono::milliseconds (event_timeout_ms),
                       [&] () { return gate->release; });
}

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

void assert_send_rid_after_disconnect_rejected ()
{
    void *stream = open_stream ();
    char endpoint[MAX_SOCKET_STRING];
    bind_loopback_ipv4 (stream, endpoint, sizeof (endpoint));

    network_peer = connect_socket (endpoint, AF_INET, IPPROTO_TCP);
    TEST_ASSERT_EQUAL_INT (
      1, send (network_peer, &initial_payload, sizeof (initial_payload), 0));

    const zlink_routing_id_t *packet_rid = NULL;
    zlink_msg_t packet;
    TEST_ASSERT_EQUAL_INT (
      1, test_recv_single_msg (&packet, stream, 0, NULL, &packet_rid));
    TEST_ASSERT_NOT_NULL (packet_rid);
    const zlink_routing_id_t rid = *packet_rid;
    TEST_ASSERT_SUCCESS_ERRNO (zlink_msg_close (&packet));

    const zlink_socket_monitor_event_t ready = next_event (monitor);
    TEST_ASSERT_EQUAL_UINT64 (ZLINK_EVENT_CONNECTION_READY, ready.event);
    TEST_ASSERT_EQUAL_UINT64 (1, ready.value);
    TEST_ASSERT_EQUAL_UINT (rid.size, ready.routing_id.size);
    TEST_ASSERT_EQUAL_MEMORY (rid.data, ready.routing_id.data, rid.size);

    disconnect_pause_gate_t gate;
    {
        std::lock_guard<std::mutex> lock (gate.mutex);
        gate.armed = true;
    }
    zlink::test_set_asio_engine_disconnected_hook (
      &on_engine_disconnected_pause, &gate);

    TEST_ASSERT_SUCCESS_RAW_ERRNO (close (network_peer));
    network_peer = retired_fd;

    {
        std::unique_lock<std::mutex> lock (gate.mutex);
        TEST_ASSERT_TRUE (gate.cv.wait_for (
          lock, std::chrono::milliseconds (event_timeout_ms),
          [&] () { return gate.entered; }));
    }

    // DISCONNECTED is already queued while the I/O thread is paused right
    // after emit_disconnected() and before unplug()/engine_error().
    const zlink_socket_monitor_event_t disconnected = next_event (monitor);

    zlink_msg_t reply;
    TEST_ASSERT_SUCCESS_ERRNO (zlink_msg_init_size (&reply, 1));
    static_cast<char *> (zlink_msg_data (&reply))[0] = 'y';
    errno = 0;
    const zlink_submit_result_t send_rc = zlink_send_rid (
      stream, &rid, &reply, 1, ZLINK_SEND_FLAGS_DONTWAIT, NULL, NULL);
    const int saved_errno = errno;
    if (send_rc != ZLINK_SUBMIT_OK)
        (void) zlink_msg_close (&reply);

    int hit_count = 0;
    {
        std::lock_guard<std::mutex> lock (gate.mutex);
        gate.release = true;
        hit_count = gate.hit_count;
        gate.cv.notify_all ();
    }
    zlink::test_set_asio_engine_disconnected_hook (NULL, NULL);

    TEST_ASSERT_EQUAL_INT (1, hit_count);
    TEST_ASSERT_EQUAL_UINT64 (ZLINK_EVENT_DISCONNECTED, disconnected.event);
    TEST_ASSERT_EQUAL_UINT64 (ready.connection_id, disconnected.connection_id);
    TEST_ASSERT_EQUAL_INT_MESSAGE (
      ZLINK_SUBMIT_NOT_CONNECTED, send_rc,
      "zlink_send_rid must be rejected after DISCONNECTED is observed");
    TEST_ASSERT_EQUAL_INT (EHOSTUNREACH, saved_errno);

    const zlink_socket_monitor_event_t snapshot = next_event (monitor);
    TEST_ASSERT_EQUAL_UINT64 (ZLINK_EVENT_CONNECTION_READY, snapshot.event);
    TEST_ASSERT_EQUAL_UINT64 (0, snapshot.value);
    TEST_ASSERT_EQUAL_UINT32 (0, snapshot.flags);

    test_context_socket_close_zero_linger (stream);
}

void test_stream_send_rid_rejected_after_disconnected ()
{
    assert_send_rid_after_disconnect_rejected ();
}

void test_stream_messages_before_disconnect_all_delivered ()
{
    void *stream = open_stream ();
    char endpoint[MAX_SOCKET_STRING];
    bind_loopback_ipv4 (stream, endpoint, sizeof (endpoint));

    network_peer = connect_socket (endpoint, AF_INET, IPPROTO_TCP);

    std::vector<unsigned char> wire (frame_count * frame_size);
    for (size_t i = 0; i < frame_count; ++i) {
        zlink::put_uint32 (&wire[i * frame_size], static_cast<uint32_t> (i));
        zlink::put_uint32 (&wire[i * frame_size + 4], frame_magic);
    }

    size_t sent = 0;
    while (sent < wire.size ()) {
        const int n = send (
          network_peer, reinterpret_cast<const char *> (&wire[sent]),
          static_cast<int> (wire.size () - sent), 0);
        TEST_ASSERT_TRUE (n > 0);
        sent += static_cast<size_t> (n);
    }
    TEST_ASSERT_SUCCESS_RAW_ERRNO (close (network_peer));
    network_peer = retired_fd;

    // Wait until DISCONNECTED is emitted (flush -> clear id -> emit).
    bool saw_disconnected = false;
    while (!saw_disconnected) {
        const zlink_socket_monitor_event_t ev = next_event (monitor);
        if (ev.event == ZLINK_EVENT_DISCONNECTED)
            saw_disconnected = true;
    }

    // All bytes sent before close must still be delivered in order.
    std::vector<unsigned char> received;
    received.reserve (wire.size ());
    while (received.size () < wire.size ()) {
        zlink_msg_t part;
        const int rc = test_recv_single_msg (&part, stream, 0, NULL, NULL);
        TEST_ASSERT_TRUE (rc > 0);
        const unsigned char *data =
          static_cast<const unsigned char *> (zlink_msg_data (&part));
        const size_t size = zlink_msg_size (&part);
        received.insert (received.end (), data, data + size);
        TEST_ASSERT_SUCCESS_ERRNO (zlink_msg_close (&part));
    }

    TEST_ASSERT_EQUAL_UINT (wire.size (), received.size ());
    TEST_ASSERT_EQUAL_MEMORY (wire.data (), received.data (), wire.size ());
    test_context_socket_close_zero_linger (stream);
}
}

void setUp ()
{
    setup_test_context ();
}

void tearDown ()
{
    zlink::test_set_asio_engine_disconnected_hook (NULL, NULL);
    if (network_peer != retired_fd) {
        close (network_peer);
        network_peer = retired_fd;
    }
    if (monitor)
        TEST_ASSERT_EQUAL_INT (ZLINK_CLOSE_OK, zlink_monitor_close (&monitor));
    teardown_test_context ();
}

int main ()
{
    setup_test_environment ();
    UNITY_BEGIN ();
    RUN_TEST (test_stream_send_rid_rejected_after_disconnected);
    RUN_TEST (test_stream_messages_before_disconnect_all_delivered);
    return UNITY_END ();
}
