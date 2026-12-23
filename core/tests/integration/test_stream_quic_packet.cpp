/* SPDX-License-Identifier: MPL-2.0 */

#include "stream_quic_fixture.hpp"
#include "transports/udp/quic_listener_test_hook.hpp"
#include "transports/udp/quic_send_buffers.hpp"

#include <new>

namespace
{
// The same fields as quic_listener_t::connection_t::receive_t, which the listener allocates for
// each QUIC receive. The size selects that allocation; if the record changes, no allocation is
// refused and test_receive_allocation_failure_is_connection_local fails.
struct receive_record_t
{
    std::vector<QUIC_BUFFER> buffers;
    uint64_t size;
    size_t index;
};

std::atomic<bool> refuse_receive_record{false};
thread_local bool on_test_thread = false;
}

void *operator new (size_t size_)
{
    if (size_ == sizeof (receive_record_t) && !on_test_thread
        && refuse_receive_record.exchange (false))
        throw std::bad_alloc ();
    if (void *const memory = std::malloc (size_ ? size_ : 1))
        return memory;
    throw std::bad_alloc ();
}

void operator delete (void *memory_) noexcept
{
    std::free (memory_);
}

void operator delete (void *memory_, size_t) noexcept
{
    std::free (memory_);
}

namespace
{
void test_quic_send_buffer_boundaries ()
{
    const auto base = reinterpret_cast<uint8_t *> (static_cast<uintptr_t> (0x1000));
    const uint64_t max = UINT32_MAX;
    const uint64_t sizes[] = {0, 1, max, max + 1, 2 * max + 1};
    const size_t counts[] = {1, 1, 1, 2, 3};
    for (size_t test = 0; test < sizeof sizes / sizeof sizes[0]; ++test) {
        if (sizes[test] > SIZE_MAX)
            continue;
        const auto size = static_cast<size_t> (sizes[test]);
        const size_t count = zlink::quic::send_buffer_count (size);
        TEST_ASSERT_EQUAL_UINT (counts[test], count);
        QUIC_BUFFER buffers[3];
        zlink::quic::make_send_buffers (base, size, buffers);
        size_t offset = 0;
        for (size_t i = 0; i < count; ++i) {
            const size_t expected =
              std::min (size - offset, static_cast<size_t> (UINT32_MAX));
            TEST_ASSERT_EQUAL_UINT64 (expected, buffers[i].Length);
            TEST_ASSERT_EQUAL_UINT64 (
              reinterpret_cast<uintptr_t> (base) + offset,
              reinterpret_cast<uintptr_t> (buffers[i].Buffer));
            offset += expected;
        }
        TEST_ASSERT_EQUAL_UINT64 (size, offset);
    }
}

void test_quic_send_submission_stops_after_failure ()
{
    QUIC_BUFFER buffers[3] = {};
    size_t calls = 0;
    const size_t submitted = zlink::quic::submit_send_buffers (
      buffers, 3, [&calls] (QUIC_BUFFER *) { return ++calls != 2; });
    TEST_ASSERT_EQUAL_UINT (1, submitted);
    TEST_ASSERT_EQUAL_UINT (2, calls);
}

void send_from_client (unsigned index_, size_t offset_, size_t size_)
{
    // The descriptor and bytes stay alive through SEND_COMPLETE or StreamClose.
    static QUIC_BUFFER buffers[receive_frame_count];
    buffers[index_] = {static_cast<uint32_t> (size_), outgoing.data () + offset_};
    TEST_ASSERT_TRUE (QUIC_SUCCEEDED (api->StreamSend (
      stream, &buffers[index_], 1, QUIC_SEND_FLAG_NONE, nullptr)));
}

void receive_packet (const zlink_routing_id_t &rid_, const bytes_t &wire_,
                     size_t header_size_)
{
    zlink_msg_t header, body;
    TEST_ASSERT_SUCCESS_ERRNO (zlink_msg_init (&header));
    TEST_ASSERT_SUCCESS_ERRNO (zlink_msg_init (&body));
    const zlink_routing_id_t *source = nullptr;
    const auto result =
      zlink_stream_recv_packet (server, &source, &header, &body, ZLINK_RECV_FLAGS_NONE);
    TEST_ASSERT_EQUAL_MESSAGE (ZLINK_RECV_OK, result, "Expected reliable PACKET");
    TEST_ASSERT_NOT_NULL (source);
    TEST_ASSERT_EQUAL_UINT (rid_.size, source->size);
    TEST_ASSERT_EQUAL_MEMORY (rid_.data, source->data, rid_.size);
    const size_t body_size = wire_.size () - 6 - header_size_;
    TEST_ASSERT_EQUAL_UINT64 (header_size_, zlink_msg_size (&header));
    TEST_ASSERT_EQUAL_UINT64 (body_size, zlink_msg_size (&body));
    if (header_size_)
        TEST_ASSERT_EQUAL_MEMORY (wire_.data () + 6, zlink_msg_data (&header), header_size_);
    if (body_size)
        TEST_ASSERT_EQUAL_MEMORY (wire_.data () + 6 + header_size_,
                                  zlink_msg_data (&body), body_size);
    TEST_ASSERT_SUCCESS_ERRNO (zlink_msg_close (&header));
    TEST_ASSERT_SUCCESS_ERRNO (zlink_msg_close (&body));
}

void expect_no_packet ()
{
    zlink_msg_t header, body;
    TEST_ASSERT_SUCCESS_ERRNO (zlink_msg_init (&header));
    TEST_ASSERT_SUCCESS_ERRNO (zlink_msg_init (&body));
    const zlink_routing_id_t *source = nullptr;
    TEST_ASSERT_EQUAL_INT (ZLINK_RECV_NO_DATA, zlink_stream_recv_packet (
      server, &source, &header, &body, ZLINK_RECV_FLAGS_DONTWAIT));
    TEST_ASSERT_SUCCESS_ERRNO (zlink_msg_close (&header));
    TEST_ASSERT_SUCCESS_ERRNO (zlink_msg_close (&body));
}

bytes_t snapshot_incoming ()
{
    const std::lock_guard<std::mutex> lock (incoming_mutex);
    return incoming;
}

void test_receive_window_before_listener_configuration ()
{
    QUIC_SETTINGS settings = {};
    settings.IsSet.ConnFlowControlWindow = TRUE;
    settings.ConnFlowControlWindow = 1024 * 1024;
    TEST_ASSERT_EQUAL_UINT (QUIC_STATUS_SUCCESS, api->SetParam (nullptr, QUIC_PARAM_GLOBAL_SETTINGS,
                                                                sizeof settings, &settings));

    char endpoint[MAX_SOCKET_STRING];
    test_bind (server, "udp://127.0.0.1:*", endpoint, sizeof endpoint);

    // New server connections copy this window before the listener callback.
    uint32_t size = sizeof settings;
    TEST_ASSERT_EQUAL_UINT (QUIC_STATUS_SUCCESS,
                            api->GetParam (nullptr, QUIC_PARAM_GLOBAL_SETTINGS, &size, &settings));
    TEST_ASSERT_EQUAL_UINT (128 * 1024, settings.ConnFlowControlWindow);
}

void test_bidi_packet_echo ()
{
    // Keep the echo vector within an explicit SNDHWM. The pressure cases
    // below use a one-frame HWM to exercise EAGAIN and completion.
    const auto rid = start (8 * frame_size);
    const bytes_t frames[] = {
      packet (0, 0, 0), packet (0, 1, 3),
      packet (1, frame_size - 8, 9), packet (2, frame_size - 8, 17),
      packet (65535, 1, 23), packet (1, 65536, 29)};
    const size_t headers[] = {0, 0, 1, 2, 65535, 1};
    for (const auto &wire : frames)
        outgoing.insert (outgoing.end (), wire.begin (), wire.end ());

    // ACK each prefix before sending the rest so the receiver sees a split
    // length field. Send both short frames and the start of a third together.
    send_from_client (0, 0, 3);
    wait_until ([] { return sent == 1; }, "Expected ACK for the partial prefix");
    expect_no_packet ();
    const size_t split = frames[0].size () + frames[1].size () + 32;
    send_from_client (1, 3, split - 3);
    wait_until ([] { return sent == 2; }, "Expected ACK for the partial payload");
    for (size_t i = 0; i < 2; ++i)
        receive_packet (rid, frames[i], headers[i]);
    expect_no_packet ();
    send_from_client (2, split, outgoing.size () - split);
    for (size_t i = 2; i < sizeof headers / sizeof headers[0]; ++i)
        receive_packet (rid, frames[i], headers[i]);
    for (const auto &wire : frames)
        TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_OK, send_from_server (rid, wire).result);
    wait_until ([] { return received >= outgoing.size (); }, "Expected PACKET echo bytes");
    const auto echo = snapshot_incoming ();
    TEST_ASSERT_EQUAL_UINT64 (outgoing.size (), echo.size ());
    TEST_ASSERT_EQUAL_MEMORY (outgoing.data (), echo.data (), outgoing.size ());
    expect_no_packet ();
}

std::atomic<size_t> blocked_chunk_bytes{SIZE_MAX};

void record_receive_blocked (size_t pending_chunk_bytes_)
{
    blocked_chunk_bytes.store (pending_chunk_bytes_, std::memory_order_relaxed);
}

void test_receive_pause_and_resume ()
{
    blocked_chunk_bytes = SIZE_MAX;
    zlink::set_quic_receive_blocked_test_hook (record_receive_blocked);
    constexpr size_t receive_hwm = frame_size + sizeof (zlink_msg_t);
    constexpr size_t receive_window = 128 * 1024;
    constexpr size_t ack_limit = receive_hwm + receive_window + frame_size;
    const auto rid = start (0, receive_hwm);
    for (unsigned i = 0; i < receive_frame_count; ++i) {
        const auto wire = packet (1, frame_size - 7, static_cast<uint8_t> (i));
        outgoing.insert (outgoing.end (), wire.begin (), wire.end ());
    }
    for (unsigned i = 0; i < receive_frame_count; ++i)
        send_from_client (i, i * frame_size, frame_size);

    // With MsQuic send buffering disabled, each completion acknowledges one
    // full frame. The window alone can pause a send, so require the ACK count
    // to stay within the HWM plus the window and one frame of granularity
    // while the stream accumulates additional flow-control blocked time.
    unsigned previous_ack_count = 0;
    uint64_t previous_blocked_us = 0;
    wait_until ([&] {
        std::this_thread::sleep_for (std::chrono::milliseconds (100));
        QUIC_STREAM_STATISTICS stats = {};
        uint32_t size = sizeof stats;
        TEST_ASSERT_EQUAL_UINT (QUIC_STATUS_SUCCESS, api->GetParam (
          stream, QUIC_PARAM_STREAM_STATISTICS, &size, &stats));
        const unsigned ack_count = sent.load ();
        TEST_ASSERT_LESS_OR_EQUAL_UINT64_MESSAGE (
          ack_limit, ack_count * frame_size,
          "RCVHWM must cap ACKed bytes while the server app is not reading");
        const auto blocked_us = stats.StreamBlockedByFlowControlUs;
        const bool stalled = ack_count > 0 && ack_count == previous_ack_count
                             && previous_blocked_us > 0
                             && blocked_us - previous_blocked_us >= 50000;
        previous_ack_count = ack_count;
        previous_blocked_us = blocked_us;
        return stalled;
    }, "Expected sustained RCVHWM backpressure before the server app reads");
    wait_until ([] { return blocked_chunk_bytes.load () != SIZE_MAX; },
                "Expected the QUIC listener to hit pipe admission backpressure");
    TEST_ASSERT_EQUAL_UINT64_MESSAGE (
      0, blocked_chunk_bytes.load (),
      "Blocked QUIC receive must retain no raw payload copy outside the pipe");
    for (unsigned i = 0; i < receive_frame_count; ++i)
        receive_packet (rid, packet (1, frame_size - 7, static_cast<uint8_t> (i)), 1);
    wait_until ([] { return sent == receive_frame_count; },
                "Expected all ACKs after draining the server receive queue");
    expect_no_packet ();
}

void wait_for_blocked_send (const zlink_routing_id_t &rid_, const bytes_t &wire_,
                            zlink_completion_id_t *id_)
{
    pause_receive = true;
    TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_OK, send_from_server (rid_, wire_).result);
    wait_until ([] { return pending_receive > 0; },
                "Expected server delivery to the paused QUIC receiver");
    TEST_ASSERT_TRUE (pending_receive < wire_.size ());
    // Core STREAM spec (08-stream.ko.md:150-152) includes QUIC bytes held
    // until ACK in SNDHWM. The first frame uses the entire send budget.
    const auto blocked = send_from_server (rid_, wire_, id_);
    TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_BACKPRESSURED, blocked.result);
    TEST_ASSERT_EQUAL_INT (EAGAIN, blocked.error);
    TEST_ASSERT_NOT_EQUAL (0, *id_);
}

void receive_writable (const zlink_routing_id_t &rid_, zlink_completion_id_t id_,
                       zlink_completion_t &completion_)
{
    wait_until ([&] {
        const auto result = zlink_completion_recv (
          server, &completion_, ZLINK_RECV_FLAGS_DONTWAIT);
        if (result == ZLINK_RECV_NO_DATA)
            return false;
        TEST_ASSERT_EQUAL_INT (ZLINK_RECV_OK, result);
        return true;
    }, "Expected RID-scoped WRITABLE");
    TEST_ASSERT_EQUAL_INT (ZLINK_COMPLETION_WRITABLE, completion_.kind);
    TEST_ASSERT_EQUAL_UINT64 (id_, completion_.completion_id);
    TEST_ASSERT_EQUAL_UINT (rid_.size, completion_.peer_rid.size);
    TEST_ASSERT_EQUAL_MEMORY (rid_.data, completion_.peer_rid.data, rid_.size);
}

void test_send_backpressure_and_writable ()
{
    const auto rid = start (frame_size + sizeof (zlink_msg_t));
    const auto wire = packet (0, frame_size - 6, 33);
    zlink_completion_id_t id = 0;
    wait_for_blocked_send (rid, wire, &id);
    zlink_completion_t completion = {};
    completion.struct_size = sizeof completion;
    TEST_ASSERT_EQUAL_INT (ZLINK_RECV_NO_DATA,
      zlink_completion_recv (server, &completion, ZLINK_RECV_FLAGS_DONTWAIT));

    pause_receive = false;
    api->StreamReceiveComplete (stream, pending_receive.load ());
    receive_writable (rid, id, completion);
    TEST_ASSERT_EQUAL_INT (ZLINK_SEND_ADMITTED, completion.send_result);
    zlink_completion_close (&completion);
    TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_OK, send_from_server (rid, wire).result);
    wait_until ([&] { return received >= 2 * wire.size (); }, "Expected both server packets");
    const auto echo = snapshot_incoming ();
    TEST_ASSERT_EQUAL_UINT64 (2 * wire.size (), echo.size ());
    TEST_ASSERT_EQUAL_MEMORY (wire.data (), echo.data (), wire.size ());
    TEST_ASSERT_EQUAL_MEMORY (wire.data (), echo.data () + wire.size (), wire.size ());
    completion = {};
    completion.struct_size = sizeof completion;
    TEST_ASSERT_EQUAL_INT (ZLINK_RECV_NO_DATA,
      zlink_completion_recv (server, &completion, ZLINK_RECV_FLAGS_DONTWAIT));
}

void test_peer_close_with_blocked_send ()
{
    const auto rid = start (frame_size + sizeof (zlink_msg_t));
    const auto wire = packet (0, frame_size - 6, 55);
    zlink_completion_id_t id = 0;
    wait_for_blocked_send (rid, wire, &id);
    api->ConnectionShutdown (connection, QUIC_CONNECTION_SHUTDOWN_FLAG_NONE, 0);
    const auto disconnected = read_event (ZLINK_EVENT_DISCONNECTED);
    TEST_ASSERT_EQUAL_UINT (rid.size, disconnected.routing_id.size);
    TEST_ASSERT_EQUAL_MEMORY (rid.data, disconnected.routing_id.data, rid.size);
    TEST_ASSERT_EQUAL_UINT64 (0, read_event (ZLINK_EVENT_CONNECTION_READY).value);
    const auto closed = send_from_server (rid, wire);
    TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_NOT_CONNECTED, closed.result);
    TEST_ASSERT_EQUAL_INT (EHOSTUNREACH, closed.error);
    zlink_completion_t completion = {};
    completion.struct_size = sizeof completion;
    receive_writable (rid, id, completion);
    TEST_ASSERT_EQUAL_INT (ZLINK_SEND_NOT_CONNECTED, completion.send_result);
    TEST_ASSERT_EQUAL_INT (ENOTCONN, completion.send_terminal_errno);
    zlink_completion_close (&completion);
    zlink_monitor_event_t event = {};
    TEST_ASSERT_EQUAL_INT (ZLINK_RECV_NO_DATA, zlink_socket_monitor_recv (
      monitor, &event, ZLINK_RECV_FLAGS_DONTWAIT));
}

void test_server_close_drains_pending_send ()
{
    const int linger = -1;
    TEST_ASSERT_SUCCESS_ERRNO (zlink_set_option (
      server, ZLINK_OPT_LINGER, &linger, sizeof linger));
    const auto rid = start (frame_size + sizeof (zlink_msg_t));
    const auto wire = packet (0, frame_size - 6, 71);
    zlink_completion_id_t id = 0;
    wait_for_blocked_send (rid, wire, &id);

    TEST_ASSERT_EQUAL_INT (ZLINK_CLOSE_OK, zlink_close (server));
    server = nullptr;
    pause_receive = false;
    api->StreamReceiveComplete (stream, pending_receive.load ());
    wait_until ([] { return stopped.load (); }, "Expected server CONNECTION_CLOSE after drain");
    TEST_ASSERT_FALSE (received_fin.load ());
    const auto received_wire = snapshot_incoming ();
    TEST_ASSERT_EQUAL_UINT64 (wire.size (), received_wire.size ());
    TEST_ASSERT_EQUAL_MEMORY (wire.data (), received_wire.data (), wire.size ());
}

void test_peer_stream_limits ()
{
    start ();
    open_stream (additional_stream, QUIC_STREAM_OPEN_FLAG_NONE,
                 QUIC_STATUS_STREAM_LIMIT_REACHED);
    api->StreamClose (additional_stream);
    additional_stream = nullptr;
    open_stream (additional_stream, QUIC_STREAM_OPEN_FLAG_UNIDIRECTIONAL,
                 QUIC_STATUS_STREAM_LIMIT_REACHED);
}

HQUIC healthy_connection;
HQUIC healthy_stream;
std::atomic<bool> healthy_stopped;

QUIC_STATUS QUIC_API on_healthy_connection (HQUIC, void *, QUIC_CONNECTION_EVENT *event_)
{
    if (event_->Type == QUIC_CONNECTION_EVENT_SHUTDOWN_COMPLETE)
        healthy_stopped = true;
    return QUIC_STATUS_SUCCESS;
}

QUIC_STATUS QUIC_API on_healthy_stream (HQUIC, void *, QUIC_STREAM_EVENT *)
{
    return QUIC_STATUS_SUCCESS;
}

zlink_routing_id_t start_healthy_client ()
{
    char endpoint[MAX_SOCKET_STRING];
    size_t size = sizeof endpoint;
    TEST_ASSERT_SUCCESS_ERRNO (zlink_get_option (server, ZLINK_OPT_LAST_ENDPOINT, endpoint, &size));
    const auto port = static_cast<uint16_t> (atoi (strrchr (endpoint, ':') + 1));
    healthy_stopped = false;
    TEST_ASSERT_EQUAL_UINT (QUIC_STATUS_SUCCESS, api->ConnectionOpen (
      registration, on_healthy_connection, nullptr, &healthy_connection));
    TEST_ASSERT_TRUE (QUIC_SUCCEEDED (api->ConnectionStart (
      healthy_connection, configuration, QUIC_ADDRESS_FAMILY_INET, "127.0.0.1", port)));
    read_event (ZLINK_EVENT_ACCEPTED);
    const auto rid = read_event (ZLINK_EVENT_CONNECTION_READY).routing_id;
    TEST_ASSERT_EQUAL_UINT (QUIC_STATUS_SUCCESS, api->StreamOpen (
      healthy_connection, QUIC_STREAM_OPEN_FLAG_NONE, on_healthy_stream, nullptr, &healthy_stream));
    TEST_ASSERT_TRUE (QUIC_SUCCEEDED (
      api->StreamStart (healthy_stream, QUIC_STREAM_START_FLAG_IMMEDIATE)));
    return rid;
}

void close_healthy_client ()
{
    if (healthy_stream)
        api->StreamClose (healthy_stream);
    if (healthy_connection)
        api->ConnectionClose (healthy_connection);
    healthy_stream = healthy_connection = nullptr;
}

void test_receive_allocation_failure_is_connection_local ()
{
    on_test_thread = true;
    const auto affected = start ();
    const auto healthy = start_healthy_client ();
    const auto wire = packet (1, 16, 5);
    outgoing = wire;
    // After this exchange the next listener callback for the stream is the second receive.
    send_from_client (0, 0, wire.size ());
    receive_packet (affected, wire, 1);

    refuse_receive_record = true;
    send_from_client (1, 0, wire.size ());
    wait_until ([] { return !refuse_receive_record.load (); },
                "Expected the listener to lose one receive allocation");
    const auto disconnected = read_event (ZLINK_EVENT_DISCONNECTED);
    TEST_ASSERT_EQUAL_UINT64 (ZLINK_DISCONNECT_REASON_TRANSPORT_ERROR, disconnected.value);
    TEST_ASSERT_EQUAL_UINT (affected.size, disconnected.routing_id.size);
    TEST_ASSERT_EQUAL_MEMORY (affected.data, disconnected.routing_id.data, affected.size);
    wait_until ([] { return stopped.load (); }, "Expected the affected client to be closed");

    static QUIC_BUFFER healthy_buffer;
    healthy_buffer = {static_cast<uint32_t> (outgoing.size ()), outgoing.data ()};
    TEST_ASSERT_TRUE (QUIC_SUCCEEDED (api->StreamSend (
      healthy_stream, &healthy_buffer, 1, QUIC_SEND_FLAG_NONE, nullptr)));
    receive_packet (healthy, wire, 1);
    TEST_ASSERT_FALSE (healthy_stopped.load ());
    expect_no_packet ();
}
}

void tearDown ()
{
    zlink::set_quic_receive_blocked_test_hook (nullptr);
    refuse_receive_record = false;
    close_quic_fixture (close_healthy_client);
}

int main ()
{
    setup_test_environment ();
    UNITY_BEGIN ();
    RUN_TEST (test_quic_send_buffer_boundaries);
    RUN_TEST (test_quic_send_submission_stops_after_failure);
    RUN_TEST (test_receive_window_before_listener_configuration);
    RUN_TEST (test_bidi_packet_echo);
    RUN_TEST (test_receive_pause_and_resume);
    RUN_TEST (test_send_backpressure_and_writable);
    RUN_TEST (test_peer_close_with_blocked_send);
    RUN_TEST (test_server_close_drains_pending_send);
    RUN_TEST (test_peer_stream_limits);
    RUN_TEST (test_receive_allocation_failure_is_connection_local);
    return UNITY_END ();
}
