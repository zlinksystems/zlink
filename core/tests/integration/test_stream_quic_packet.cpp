/* SPDX-License-Identifier: MPL-2.0 */

#include "testutil.hpp"
#include "testutil_unity.hpp"
#include "transports/udp/quic_send_buffers.hpp"

#include <msquic.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstdlib>
#include <cstring>
#include <mutex>
#include <thread>
#include <vector>

namespace
{
using clock_type = std::chrono::steady_clock;
constexpr int wait_ms = 3000;
constexpr size_t frame_size = 65536;
constexpr uint32_t client_window = 4096;
constexpr unsigned receive_frame_count = 8;
using bytes_t = std::vector<uint8_t>;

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

void test_quic_send_completions ()
{
    TEST_ASSERT_EQUAL_UINT (0, zlink::quic::remaining_after_send_complete (1));

    size_t remaining = 3;
    while (remaining != 0) {
        const size_t expected = remaining - 1;
        remaining = zlink::quic::remaining_after_send_complete (remaining);
        TEST_ASSERT_EQUAL_UINT (expected, remaining);
    }
}

void test_quic_send_completions_after_partial_submission ()
{
    // The third submission failed. Only the first two can complete.
    size_t remaining = zlink::quic::remaining_after_send_complete (2);
    TEST_ASSERT_EQUAL_UINT (1, remaining);
    remaining = zlink::quic::remaining_after_send_complete (remaining);
    TEST_ASSERT_EQUAL_UINT (0, remaining);
}

void *context;
void *server;
void *monitor;
const QUIC_API_TABLE *api;
HQUIC registration;
HQUIC configuration;
HQUIC connection;
HQUIC stream;
HQUIC additional_stream;
tls_test_files_t certificates;
std::atomic<unsigned> sent;
std::atomic<size_t> received;
std::atomic<uint64_t> pending_receive;
std::atomic<bool> pause_receive;
std::atomic<bool> stopped;
std::atomic<bool> received_fin;
std::atomic<QUIC_STATUS> start_status;
std::mutex incoming_mutex;
bytes_t incoming;
bytes_t outgoing;

template <typename Predicate>
void wait_until (Predicate ready_, const char *description_)
{
    const auto deadline = clock_type::now () + std::chrono::milliseconds (wait_ms);
    while (!ready_ ()) {
        if (clock_type::now () >= deadline)
            TEST_FAIL_MESSAGE (description_);
        std::this_thread::yield ();
    }
}

QUIC_STATUS QUIC_API on_connection (HQUIC, void *, QUIC_CONNECTION_EVENT *event_)
{
    if (event_->Type == QUIC_CONNECTION_EVENT_SHUTDOWN_COMPLETE)
        stopped = true;
    return QUIC_STATUS_SUCCESS;
}

QUIC_STATUS QUIC_API on_stream (HQUIC, void *, QUIC_STREAM_EVENT *event_)
{
    switch (event_->Type) {
        case QUIC_STREAM_EVENT_START_COMPLETE:
            start_status = event_->START_COMPLETE.Status;
            break;
        case QUIC_STREAM_EVENT_SEND_COMPLETE:
            if (!event_->SEND_COMPLETE.Canceled)
                ++sent;
            break;
        case QUIC_STREAM_EVENT_RECEIVE: {
            const std::lock_guard<std::mutex> lock (incoming_mutex);
            const auto &receive = event_->RECEIVE;
            for (uint32_t i = 0; i < receive.BufferCount; ++i) {
                const auto &buffer = receive.Buffers[i];
                incoming.insert (incoming.end (), buffer.Buffer,
                                 buffer.Buffer + buffer.Length);
            }
            received.store (incoming.size ());
            if (pause_receive.load ()) {
                pending_receive.store (receive.TotalBufferLength);
                return QUIC_STATUS_PENDING;
            }
            break;
        }
        case QUIC_STREAM_EVENT_PEER_SEND_SHUTDOWN:
            received_fin = true;
            break;
        default:
            break;
    }
    return QUIC_STATUS_SUCCESS;
}

void open_stream (HQUIC &stream_, QUIC_STREAM_OPEN_FLAGS open_flags_,
                  QUIC_STATUS expected_status_ = QUIC_STATUS_SUCCESS)
{
    start_status = QUIC_STATUS_PENDING;
    TEST_ASSERT_EQUAL_UINT (QUIC_STATUS_SUCCESS,
      api->StreamOpen (connection, open_flags_, on_stream, nullptr, &stream_));
    TEST_ASSERT_TRUE (QUIC_SUCCEEDED (api->StreamStart (
      stream_, QUIC_STREAM_START_FLAG_IMMEDIATE | QUIC_STREAM_START_FLAG_FAIL_BLOCKED)));
    wait_until ([] { return start_status != QUIC_STATUS_PENDING; },
                "Expected QUIC START_COMPLETE");
    TEST_ASSERT_EQUAL_UINT (expected_status_, start_status.load ());
}

zlink_monitor_event_t read_event (uint64_t event_)
{
    zlink_monitor_event_t event = {};
    wait_until ([&] {
        const auto result = zlink_socket_monitor_recv (
          monitor, &event, ZLINK_RECV_FLAGS_DONTWAIT);
        if (result == ZLINK_RECV_NO_DATA)
            return false;
        TEST_ASSERT_EQUAL_INT (ZLINK_RECV_OK, result);
        return true;
    }, "Expected STREAM monitor event");
    TEST_ASSERT_EQUAL_UINT (event_, event.event);
    return event;
}

zlink_routing_id_t start (uint64_t send_hwm_ = 0, uint64_t receive_hwm_ = 0)
{
    if (send_hwm_)
        TEST_ASSERT_SUCCESS_ERRNO (zlink_set_option (
          server, ZLINK_OPT_SNDHWM, &send_hwm_, sizeof send_hwm_));
    if (receive_hwm_)
        TEST_ASSERT_SUCCESS_ERRNO (zlink_set_option (
          server, ZLINK_OPT_RCVHWM, &receive_hwm_, sizeof receive_hwm_));
    char endpoint[MAX_SOCKET_STRING];
    test_bind (server, "udp://127.0.0.1:*", endpoint, sizeof endpoint);
    const auto port = static_cast<uint16_t> (atoi (strrchr (endpoint, ':') + 1));
    TEST_ASSERT_TRUE (QUIC_SUCCEEDED (api->ConnectionStart (
      connection, configuration, QUIC_ADDRESS_FAMILY_INET, "127.0.0.1", port)));
    read_event (ZLINK_EVENT_ACCEPTED);
    const auto rid = read_event (ZLINK_EVENT_CONNECTION_READY).routing_id;
    open_stream (stream, QUIC_STREAM_OPEN_FLAG_NONE);
    return rid;
}

bytes_t packet (uint16_t header_size_, uint32_t body_size_, uint8_t seed_)
{
    bytes_t wire (6 + static_cast<size_t> (header_size_) + body_size_);
    wire[0] = static_cast<uint8_t> (header_size_ >> 8);
    wire[1] = static_cast<uint8_t> (header_size_);
    wire[2] = static_cast<uint8_t> (body_size_ >> 24);
    wire[3] = static_cast<uint8_t> (body_size_ >> 16);
    wire[4] = static_cast<uint8_t> (body_size_ >> 8);
    wire[5] = static_cast<uint8_t> (body_size_);
    for (size_t i = 6; i < wire.size (); ++i)
        wire[i] = static_cast<uint8_t> (seed_ + i);
    return wire;
}

void send_from_client (unsigned index_, size_t offset_, size_t size_)
{
    // The descriptor and bytes stay alive through SEND_COMPLETE or StreamClose.
    static QUIC_BUFFER buffers[receive_frame_count];
    buffers[index_] = {static_cast<uint32_t> (size_), outgoing.data () + offset_};
    TEST_ASSERT_TRUE (QUIC_SUCCEEDED (api->StreamSend (
      stream, &buffers[index_], 1, QUIC_SEND_FLAG_NONE, nullptr)));
}

struct send_result_t
{
    zlink_submit_result_t result;
    int error;
};

send_result_t send_from_server (const zlink_routing_id_t &rid_,
                                const bytes_t &wire_,
                                zlink_completion_id_t *id_ = nullptr)
{
    zlink_msg_t message;
    TEST_ASSERT_SUCCESS_ERRNO (zlink_msg_init_size (&message, wire_.size ()));
    memcpy (zlink_msg_data (&message), wire_.data (), wire_.size ());
    const auto result = zlink_send_rid (
      server, &rid_, &message, 1, ZLINK_SEND_FLAGS_DONTWAIT, nullptr, id_);
    const int error = zlink_errno ();
    TEST_ASSERT_EQUAL_UINT64 (0, zlink_msg_size (&message));
    TEST_ASSERT_SUCCESS_ERRNO (zlink_msg_close (&message));
    return {result, error};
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

void test_receive_pause_and_resume ()
{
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
}

void setUp ()
{
    sent = 0;
    received = 0;
    pending_receive = 0;
    pause_receive = false;
    stopped = false;
    received_fin = false;
    context = zlink_ctx_new ();
    TEST_ASSERT_NOT_NULL (context);
    server = zlink_socket (context, ZLINK_SOCKET_STREAM);
    TEST_ASSERT_NOT_NULL (server);
    const auto mode = ZLINK_STREAM_RECV_MODE_PACKET;
    const int linger = 0;
    TEST_ASSERT_SUCCESS_ERRNO (zlink_set_stream_option (
      server, ZLINK_STREAM_OPT_RECV_MODE, &mode, sizeof mode));
    TEST_ASSERT_SUCCESS_ERRNO (zlink_set_option (
      server, ZLINK_OPT_LINGER, &linger, sizeof linger));
    TEST_ASSERT_SUCCESS_ERRNO (zlink_set_option (
      server, ZLINK_OPT_RCVTIMEO, &wait_ms, sizeof wait_ms));
    certificates = make_tls_test_files ();
    TEST_ASSERT_SUCCESS_ERRNO (zlink_set_option (
      server, ZLINK_OPT_TLS_CERT, certificates.server_cert.data (),
      certificates.server_cert.size ()));
    TEST_ASSERT_SUCCESS_ERRNO (zlink_set_option (
      server, ZLINK_OPT_TLS_KEY, certificates.server_key.data (),
      certificates.server_key.size ()));
    zlink_socket_monitor_open_options_t monitor_options = {};
    monitor_options.events =
      ZLINK_EVENT_ACCEPTED | ZLINK_EVENT_CONNECTION_READY | ZLINK_EVENT_DISCONNECTED;
    monitor = zlink_socket_monitor_open (server, &monitor_options);
    TEST_ASSERT_NOT_NULL (monitor);

    TEST_ASSERT_EQUAL_UINT (QUIC_STATUS_SUCCESS, MsQuicOpen2 (&api));
    const QUIC_REGISTRATION_CONFIG config = {
      "zlink-quic-packet-test", QUIC_EXECUTION_PROFILE_LOW_LATENCY};
    TEST_ASSERT_EQUAL_UINT (QUIC_STATUS_SUCCESS, api->RegistrationOpen (&config, &registration));
    QUIC_SETTINGS settings = {};
    settings.IsSet.DatagramReceiveEnabled = TRUE;
    settings.DatagramReceiveEnabled = TRUE;
    settings.IsSet.SendBufferingEnabled = TRUE;
    settings.SendBufferingEnabled = FALSE;
    settings.IsSet.StreamRecvWindowDefault = TRUE;
    settings.StreamRecvWindowDefault = client_window;
    uint8_t alpn[] = "zlink-stream/1";
    const QUIC_BUFFER protocol = {sizeof alpn - 1, alpn};
    TEST_ASSERT_EQUAL_UINT (QUIC_STATUS_SUCCESS, api->ConfigurationOpen (
      registration, &protocol, 1, &settings, sizeof settings, nullptr, &configuration));
    QUIC_CREDENTIAL_CONFIG credentials = {};
    credentials.Flags = QUIC_CREDENTIAL_FLAG_CLIENT | QUIC_CREDENTIAL_FLAG_NO_CERTIFICATE_VALIDATION;
    TEST_ASSERT_EQUAL_UINT (QUIC_STATUS_SUCCESS, api->ConfigurationLoadCredential (
      configuration, &credentials));
    TEST_ASSERT_EQUAL_UINT (QUIC_STATUS_SUCCESS, api->ConnectionOpen (
      registration, on_connection, nullptr, &connection));
}

void tearDown ()
{
    if (stream && !stopped) {
        api->ConnectionShutdown (connection, QUIC_CONNECTION_SHUTDOWN_FLAG_NONE, 0);
        wait_until ([] { return stopped.load (); }, "Expected client shutdown in tearDown");
    }
    if (additional_stream)
        api->StreamClose (additional_stream);
    if (stream)
        api->StreamClose (stream);
    if (connection)
        api->ConnectionClose (connection);
    if (configuration)
        api->ConfigurationClose (configuration);
    if (registration)
        api->RegistrationClose (registration);
    if (api)
        MsQuicClose (api);
    additional_stream = stream = connection = configuration = registration = nullptr;
    api = nullptr;
    incoming.clear ();
    outgoing.clear ();
    if (monitor)
        TEST_ASSERT_SUCCESS_ERRNO (zlink_monitor_close (&monitor));
    if (server)
        TEST_ASSERT_EQUAL_INT (ZLINK_CLOSE_OK, zlink_close (server));
    if (context)
        TEST_ASSERT_EQUAL_INT (ZLINK_CLOSE_OK, zlink_ctx_term (context));
    server = context = nullptr;
    cleanup_tls_test_files (certificates);
}

int main ()
{
    setup_test_environment ();
    UNITY_BEGIN ();
    RUN_TEST (test_quic_send_buffer_boundaries);
    RUN_TEST (test_quic_send_completions);
    RUN_TEST (test_quic_send_completions_after_partial_submission);
    RUN_TEST (test_bidi_packet_echo);
    RUN_TEST (test_receive_pause_and_resume);
    RUN_TEST (test_send_backpressure_and_writable);
    RUN_TEST (test_peer_close_with_blocked_send);
    RUN_TEST (test_server_close_drains_pending_send);
    RUN_TEST (test_peer_stream_limits);
    return UNITY_END ();
}
