/* SPDX-License-Identifier: MPL-2.0 */

#include "stream_quic_fixture.hpp"
#include <msquicp.h>

namespace
{
constexpr uint8_t channel = 19;
constexpr uint16_t generation = 0x1234;
constexpr uint16_t header_size = 2;
const bytes_t body = {0xA1, 0xB2, 0xC3};
const bytes_t first_wire = {1, channel, 0, 0, 0, 0, 0x12, 0x34, 0, 2,
                            0xA1, 0xB2, 0xC3};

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
    TEST_ASSERT_EQUAL_MESSAGE (ZLINK_SUBMIT_OK, submit (rid, bytes_t (55, 0xA5)),
                               "The peer advertisement must not reject submission");
    // Use the next channel so the smaller submission cannot replace the first.
    TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_OK, submit (rid, bytes_t (54, 0xB6), channel + 1));
    bytes_t expected = {1, channel + 1, 0, 0, 0, 0, 0x12, 0x34, 0, 2};
    expected.resize (64, 0xB6);
    expect_wire (0, expected);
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

int main ()
{
    setup_test_environment ();
    UNITY_BEGIN ();
    RUN_TEST (test_datagram_wakes_idle_route);
    RUN_TEST (test_datagram_receive_metadata);
    RUN_TEST (test_datagram_during_reliable_backpressure);
    RUN_TEST (test_datagram_peer_limit);
    RUN_TEST (test_datagram_initial_path_limit);
    RUN_TEST (test_datagram_rejects_send_after_close);
    return UNITY_END ();
}
