/* SPDX-License-Identifier: MPL-2.0 */

#include "stream_quic_fixture.hpp"
#include "api/socket/socket_api_internal.hpp"
#include "sockets/stream/stream_unreliable_outbox.hpp"
#include "transports/udp/quic_datagram_limit.hpp"
#include <array>
#include <cstdio>
#include <msquicp.h>

namespace
{
constexpr uint8_t channel = 19;
constexpr uint16_t generation = 0x1234;
constexpr uint16_t header_size = 2;
const bytes_t body = {0xA1, 0xB2, 0xC3};
const bytes_t first_wire = {1, channel, 0, 0, 0, 0, 0x12, 0x34, 0, 2,
                            0xA1, 0xB2, 0xC3};

struct outbox_metrics_t : zlink::stream_unreliable_outbox_t
{
    static uint64_t discarded (zlink::stream_unreliable_outbox_t &outbox_)
    {
        const auto mutex = &outbox_metrics_t::_mutex;
        const auto queue = &outbox_metrics_t::_outgoing;
        const std::lock_guard<std::mutex> lock (outbox_.*mutex);
        return (outbox_.*queue).Metrics ().discarded;
    }
};

struct attached_pipes_t : zlink::socket_base_t
{
    static std::shared_ptr<zlink::stream_unreliable_outbox_t> only_outbox ()
    {
        const auto handle = as_socket_handle (server);
        zlink::socket_lifecycle_coordinator_t &(zlink::socket_base_t::*const coordinator) () =
          &attached_pipes_t::lifecycle_coordinator;
        const auto snapshot = &attached_pipes_t::snapshot_attached_pipes;
        zlink::socket_public_api_lock_scope_t lock ((handle.socket->*coordinator) ());
        std::vector<zlink::pipe_t *> pipes;
        (handle.socket->*snapshot) (&pipes);
        return pipes.size () == 1 ? pipes.front ()->engine_unreliable_outbox : nullptr;
    }
};

zlink_submit_result_t submit (const zlink_routing_id_t &rid_, const bytes_t &body_,
                              uint8_t channel_ = channel)
{
    return zlink_stream_send_unreliable (
      server, &rid_, channel_, generation, header_size, body_.data (), body_.size ());
}

void expect_wire (size_t index_, const bytes_t &expected_)
{
    bytes_t wire;
    wait_until ([&] {
        const std::lock_guard<std::mutex> lock (incoming_mutex);
        if (datagrams.size () <= index_)
            return false;
        wire = datagrams[index_];
        return true;
    }, "Expected QUIC DATAGRAM from server");
    TEST_ASSERT_EQUAL_UINT64 (expected_.size (), wire.size ());
    TEST_ASSERT_EQUAL_MEMORY (expected_.data (), wire.data (), wire.size ());
}

void test_datagram_wakes_idle_route ()
{
    // Start without a reliable stream. The second submission follows the
    // first delivery, with no reliable read or write to activate the route.
    const auto rid = start (0, 0, false);
    TEST_ASSERT_EQUAL_MESSAGE (ZLINK_SUBMIT_OK, submit (rid, body),
                               "Expected idle QUIC route to accept a DATAGRAM");
    expect_wire (0, first_wire);
    const bytes_t next = {0x11, 0x22, 0x33};
    TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_OK, submit (rid, next));
    const bytes_t second_wire = {1, channel, 0, 0, 0, 1, 0x12, 0x34, 0, 2,
                                 0x11, 0x22, 0x33};
    expect_wire (1, second_wire);
}

void test_datagram_during_reliable_backpressure ()
{
    const auto rid = start (frame_size + sizeof (zlink_msg_t));
    const auto reliable = packet (0, frame_size - 6, 33);
    pause_receive = true;
    TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_OK, send_from_server (rid, reliable).result);
    wait_until ([] { return pending_receive > 0; }, "Expected blocked reliable receiver");
    TEST_ASSERT_LESS_THAN_UINT64 (reliable.size (), received.load ());
    auto blocked = send_from_server (rid, reliable);
    TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_BACKPRESSURED, blocked.result);
    TEST_ASSERT_EQUAL_INT (EAGAIN, blocked.error);

    TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_OK, submit (rid, body));
    expect_wire (0, first_wire);
    blocked = send_from_server (rid, reliable);
    TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_BACKPRESSURED, blocked.result);
    TEST_ASSERT_EQUAL_INT (EAGAIN, blocked.error);

    pause_receive = false;
    api->StreamReceiveComplete (stream, pending_receive.load ());
    wait_until ([&] { return received >= reliable.size (); }, "Expected reliable tail after resume");
    const std::lock_guard<std::mutex> lock (incoming_mutex);
    TEST_ASSERT_EQUAL_UINT64 (reliable.size (), incoming.size ());
    TEST_ASSERT_EQUAL_MEMORY (reliable.data (), incoming.data (), reliable.size ());
}

void test_datagram_receive_metadata ()
{
    const auto rid = start ();
    outgoing = first_wire;
    outgoing[2] = 0x89;
    outgoing[3] = 0xAB;
    outgoing[4] = 0xCD;
    outgoing[5] = 0xEF;
    static QUIC_BUFFER buffer;
    buffer = {static_cast<uint32_t> (outgoing.size ()), outgoing.data ()};
    TEST_ASSERT_TRUE (QUIC_SUCCEEDED (api->DatagramSend (
      connection, &buffer, 1, QUIC_SEND_FLAG_NONE, nullptr)));

    zlink_msg_t header, payload;
    TEST_ASSERT_SUCCESS_ERRNO (zlink_msg_init (&header));
    TEST_ASSERT_SUCCESS_ERRNO (zlink_msg_init (&payload));
    const zlink_routing_id_t *source = nullptr;
    TEST_ASSERT_EQUAL_MESSAGE (ZLINK_RECV_OK, zlink_stream_recv_packet (
      server, &source, &header, &payload, ZLINK_RECV_FLAGS_NONE),
      "Expected client DATAGRAM as a STREAM PACKET");
    TEST_ASSERT_NOT_NULL (source);
    TEST_ASSERT_EQUAL_UINT (rid.size, source->size);
    TEST_ASSERT_EQUAL_MEMORY (rid.data, source->data, rid.size);
    TEST_ASSERT_EQUAL_UINT64 (header_size, zlink_msg_size (&header));
    TEST_ASSERT_EQUAL_UINT64 (1, zlink_msg_size (&payload));
    TEST_ASSERT_EQUAL_MEMORY (body.data (), zlink_msg_data (&header), header_size);
    TEST_ASSERT_EQUAL_MEMORY (body.data () + header_size, zlink_msg_data (&payload), 1);
    zlink_stream_udp_message_info_t info = {};
    info.size = sizeof info;
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, zlink_stream_get_udp_message_info (&header, &info));
    TEST_ASSERT_EQUAL_UINT (1, info.unreliable);
    TEST_ASSERT_EQUAL_UINT (channel, info.channel);
    TEST_ASSERT_EQUAL_HEX32 (0x89ABCDEF, info.sequence);
    TEST_ASSERT_EQUAL_HEX16 (generation, info.binding_generation);
    TEST_ASSERT_SUCCESS_ERRNO (zlink_msg_close (&header));
    TEST_ASSERT_SUCCESS_ERRNO (zlink_msg_close (&payload));
}

void test_datagram_peer_limit ()
{
    // Suppress MsQuic's default DATAGRAM transport parameter and advertise
    // 64 bytes through its connection-level transport parameter test option.
    QUIC_SETTINGS settings = {};
    settings.IsSet.DatagramReceiveEnabled = TRUE;
    settings.DatagramReceiveEnabled = FALSE;
    TEST_ASSERT_EQUAL_UINT (QUIC_STATUS_SUCCESS, api->SetParam (
      connection, QUIC_PARAM_CONN_SETTINGS, sizeof settings, &settings));
    const uint8_t limit[] = {0x40, 0x40};
    const QUIC_PRIVATE_TRANSPORT_PARAMETER parameter = {0x20, sizeof limit, limit};
    TEST_ASSERT_EQUAL_UINT (QUIC_STATUS_SUCCESS, api->SetParam (
      connection, QUIC_PARAM_CONN_TEST_TRANSPORT_PARAMETER, sizeof parameter, &parameter));

    const auto rid = start (0, 0, false);
    // Enable local receive processing after the handshake sends the test parameter.
    settings.DatagramReceiveEnabled = TRUE;
    TEST_ASSERT_EQUAL_UINT (QUIC_STATUS_SUCCESS, api->SetParam (
      connection, QUIC_PARAM_CONN_SETTINGS, sizeof settings, &settings));
    const auto outbox = attached_pipes_t::only_outbox ();
    TEST_ASSERT_NOT_NULL (outbox.get ());
    TEST_ASSERT_EQUAL_UINT64 (0, outbox_metrics_t::discarded (*outbox));
    // Spec 08-stream.ko.md:186 only requires that a frame above the peer limit is
    // discarded and one below it arrives. Stay clear of the exact boundary,
    // which depends on MsQuic's reading of max_datagram_frame_size: a 55-byte
    // body (wire 65) is certainly above the 64-byte limit, a 40-byte body (wire
    // 50) certainly below it.
    TEST_ASSERT_EQUAL_MESSAGE (ZLINK_SUBMIT_OK, submit (rid, bytes_t (55, 0xA5)),
                               "The peer advertisement must not reject submission");
    wait_until ([&] { return outbox_metrics_t::discarded (*outbox) != 0; },
                "Expected send-time discard of the oversized DATAGRAM");
    TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_OK, submit (rid, bytes_t (40, 0xB6), channel + 1));
    size_t received_size = 0;
    wait_until ([&] {
        const std::lock_guard<std::mutex> lock (incoming_mutex);
        if (datagrams.empty ())
            return false;
        received_size = datagrams.front ().size ();
        return true;
    }, "Expected the DATAGRAM below the peer limit");
    TEST_ASSERT_EQUAL_UINT64 (50, received_size);
    const auto discarded = outbox_metrics_t::discarded (*outbox);
    std::printf ("Peer DATAGRAM limit: received=%zu discarded=%llu\n",
                 received_size, static_cast<unsigned long long> (discarded));
    TEST_ASSERT_EQUAL_UINT64 (1, discarded);
}

struct path_limit_probe_t
{
    // v1 CID ceiling: msquic/src/core/quicdef.h:57. An unshared client
    // binding uses a zero-length CID (msquic/src/core/connection.c:1935-1950).
    static constexpr uint16_t max_gap = (20 - 0) + 1;
    // Use MsQuic's smallest configurable MTU (msquic/src/core/quicdef.h:274-276).
    static constexpr uint16_t mtu = 1248;
    HQUIC listener = nullptr;
    HQUIC server_configuration = nullptr;
    HQUIC server_connection = nullptr;
    std::array<uint8_t, mtu> payload = {};
    std::array<QUIC_BUFFER, max_gap + 2> buffers = {};
    std::atomic<bool> finished{false};
    uint16_t initial_limit = 0;
    uint16_t first_rejection = 0;
    QUIC_STATUS first_status = QUIC_STATUS_INVALID_STATE;
    QUIC_STATUS scan_status = QUIC_STATUS_SUCCESS;

    QUIC_STATUS send (HQUIC handle_, uint16_t offset_)
    {
        auto &buffer = buffers[offset_];
        buffer = {static_cast<uint32_t> (initial_limit + offset_), payload.data ()};
        return api->DatagramSend (handle_, &buffer, 1, QUIC_SEND_FLAG_NONE, nullptr);
    }

    static QUIC_STATUS QUIC_API on_connection (
      HQUIC handle_, void *context_, QUIC_CONNECTION_EVENT *event_)
    {
        auto &probe = *static_cast<path_limit_probe_t *> (context_);
        if (event_->Type == QUIC_CONNECTION_EVENT_CONNECTED)
            probe.initial_limit = zlink::quic::initial_datagram_limit (*api, handle_);
        // MsQuic initially publishes a pre-start limit. Probe after it applies
        // the validated path at the same MTU (datagram.c:265-279, crypto.c:1711).
        if (event_->Type != QUIC_CONNECTION_EVENT_DATAGRAM_STATE_CHANGED
            || !probe.initial_limit || probe.finished
            || !event_->DATAGRAM_STATE_CHANGED.SendEnabled)
            return QUIC_STATUS_SUCCESS;

        if (probe.initial_limit + probe.buffers.size () <= mtu) {
            probe.first_status = probe.send (handle_, 0);
            if (QUIC_SUCCEEDED (probe.first_status)) {
                for (uint16_t offset = 1; offset < probe.buffers.size (); ++offset) {
                    probe.scan_status = probe.send (handle_, offset);
                    if (QUIC_FAILED (probe.scan_status)) {
                        probe.first_rejection = probe.initial_limit + offset;
                        break;
                    }
                }
            }
        }
        probe.finished = true;
        return QUIC_STATUS_SUCCESS;
    }

    static QUIC_STATUS QUIC_API on_listener (
      HQUIC, void *context_, QUIC_LISTENER_EVENT *event_)
    {
        if (event_->Type != QUIC_LISTENER_EVENT_NEW_CONNECTION)
            return QUIC_STATUS_SUCCESS;

        auto &probe = *static_cast<path_limit_probe_t *> (context_);
        const auto handle = event_->NEW_CONNECTION.Connection;
        api->SetCallbackHandler (handle, reinterpret_cast<void *> (on_connection), &probe);
        const auto status = api->ConnectionSetConfiguration (handle, probe.server_configuration);
        if (QUIC_SUCCEEDED (status))
            probe.server_connection = handle;
        return status;
    }

    void close ()
    {
        if (listener)
            api->ListenerClose (listener);
        if (server_connection)
            api->ConnectionClose (server_connection);
        if (server_configuration)
            api->ConfigurationClose (server_configuration);
        listener = server_connection = server_configuration = nullptr;
    }
};

path_limit_probe_t path_limit_probe;

void test_datagram_initial_path_overhead ()
{
    auto &probe = path_limit_probe;
    probe.finished = false;
    probe.initial_limit = 0;
    probe.first_rejection = 0;
    probe.first_status = QUIC_STATUS_INVALID_STATE;
    probe.scan_status = QUIC_STATUS_SUCCESS;
    // Stabilize the path for the entire probe and force a zero-length client
    // CID so one extra byte of overhead pushes the gap past max_gap.
    const BOOLEAN share_binding = FALSE;
    TEST_ASSERT_EQUAL_UINT (QUIC_STATUS_SUCCESS, api->SetParam (
      connection, QUIC_PARAM_CONN_SHARE_UDP_BINDING, sizeof share_binding, &share_binding));
    QUIC_SETTINGS settings = {};
    settings.IsSet.MinimumMtu = settings.IsSet.MaximumMtu = TRUE;
    settings.MinimumMtu = settings.MaximumMtu = probe.mtu;
    uint8_t alpn[] = "zlink-stream/1";
    const QUIC_BUFFER protocol = {sizeof alpn - 1, alpn};
    TEST_ASSERT_EQUAL_UINT (QUIC_STATUS_SUCCESS, api->ConfigurationOpen (
      registration, &protocol, 1, &settings, sizeof settings, nullptr, &probe.server_configuration));
    QUIC_CERTIFICATE_FILE certificate = {
      certificates.server_key.c_str (), certificates.server_cert.c_str ()};
    QUIC_CREDENTIAL_CONFIG credentials = {};
    credentials.Type = QUIC_CREDENTIAL_TYPE_CERTIFICATE_FILE;
    credentials.CertificateFile = &certificate;
    TEST_ASSERT_EQUAL_UINT (QUIC_STATUS_SUCCESS, api->ConfigurationLoadCredential (
      probe.server_configuration, &credentials));
    TEST_ASSERT_EQUAL_UINT (QUIC_STATUS_SUCCESS, api->ListenerOpen (
      registration, path_limit_probe_t::on_listener, &probe, &probe.listener));
    QUIC_ADDR local = {};
    TEST_ASSERT_TRUE (QuicAddrFromString ("127.0.0.1", 0, &local));
    TEST_ASSERT_EQUAL_UINT (QUIC_STATUS_SUCCESS, api->ListenerStart (
      probe.listener, &protocol, 1, &local));
    uint32_t size = sizeof local;
    TEST_ASSERT_EQUAL_UINT (QUIC_STATUS_SUCCESS, api->GetParam (
      probe.listener, QUIC_PARAM_LISTENER_LOCAL_ADDRESS, &size, &local));
    start_quic_client (QuicAddrGetPort (&local));

    wait_until ([&] { return probe.finished.load (); }, "Expected server DATAGRAM limit probe");
    std::printf ("Server DATAGRAM boundary: L=%u M=%u send(L)=%u scan=%u\n",
                 static_cast<unsigned> (probe.initial_limit),
                 static_cast<unsigned> (probe.first_rejection),
                 static_cast<unsigned> (probe.first_status),
                 static_cast<unsigned> (probe.scan_status));
    TEST_ASSERT_TRUE_MESSAGE (QUIC_SUCCEEDED (probe.first_status), "DatagramSend(L) failed");
    TEST_ASSERT_EQUAL_UINT (QUIC_STATUS_INVALID_PARAMETER, probe.scan_status);
    TEST_ASSERT_TRUE_MESSAGE (probe.initial_limit < probe.first_rejection
                               && probe.first_rejection <= probe.initial_limit + probe.max_gap,
                              "Expected L < M <= L + 21");
}

void test_datagram_initial_path_limit ()
{
    const auto rid = start (0, 0, false);
    uint32_t max_body = 0;
    size_t size = sizeof max_body;
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, zlink_get_stream_option (
      server, ZLINK_STREAM_OPT_UDP_MAX_UNRELIABLE_BODY, &max_body, &size));
    TEST_ASSERT_EQUAL_UINT32 (890, max_body);
    TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_INVALID_ARGUMENT,
                           submit (rid, bytes_t (max_body + 1, 0xA5)));
    TEST_ASSERT_EQUAL_INT (EMSGSIZE, zlink_errno ());
    TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_OK, submit (rid, bytes_t (max_body, 0xA5)));
    bytes_t expected = {1, channel, 0, 0, 0, 0, 0x12, 0x34, 0, 2};
    expected.resize (10 + max_body, 0xA5);
    expect_wire (0, expected);
}

void test_datagram_rejects_send_after_close ()
{
    const auto rid = start ();
    TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_OK, submit (rid, body));
    expect_wire (0, first_wire);
    const bytes_t burst (890, 0xA5);
    for (unsigned id = 0; id <= UINT8_MAX; ++id) {
        TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_OK, zlink_stream_send_unreliable (
          server, &rid, static_cast<uint8_t> (id), generation, header_size,
          burst.data (), burst.size ()));
    }
    api->ConnectionShutdown (connection, QUIC_CONNECTION_SHUTDOWN_FLAG_NONE, 0);
    const auto disconnected = read_event (ZLINK_EVENT_DISCONNECTED);
    TEST_ASSERT_EQUAL_UINT (rid.size, disconnected.routing_id.size);
    TEST_ASSERT_EQUAL_MEMORY (rid.data, disconnected.routing_id.data, rid.size);
    TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_NOT_CONNECTED, submit (rid, body));
    TEST_ASSERT_EQUAL_INT (ENOTCONN, zlink_errno ());
}
}

void tearDown ()
{
    close_quic_fixture ([] { path_limit_probe.close (); });
}

int main ()
{
    setup_test_environment ();
    UNITY_BEGIN ();
    RUN_TEST (test_datagram_wakes_idle_route);
    RUN_TEST (test_datagram_receive_metadata);
    RUN_TEST (test_datagram_during_reliable_backpressure);
    RUN_TEST (test_datagram_peer_limit);
    RUN_TEST (test_datagram_initial_path_overhead);
    RUN_TEST (test_datagram_initial_path_limit);
    RUN_TEST (test_datagram_rejects_send_after_close);
    return UNITY_END ();
}
