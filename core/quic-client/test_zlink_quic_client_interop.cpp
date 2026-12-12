/* SPDX-License-Identifier: MPL-2.0 */
#include "zlink_quic_client.h"
#include "stream_quic_listener_fixture.hpp"

#include <msquic.h>

#include <arpa/inet.h>
#include <sys/socket.h>
#include <unistd.h>

#include <algorithm>
#include <array>
#include <chrono>
#include <cstdlib>
#include <thread>
#include <vector>

#ifdef ZLINK_QUIC_CLIENT_INTEROP_TEST
extern "C" size_t zlink_quic_test_datagram_mode (zlink_quic_client *, int hold_, int reject_);
#endif

namespace
{
constexpr int wait_ms = 3000;
using clock_type = std::chrono::steady_clock;
using token_t = std::array<uint8_t, ZLINK_QUIC_CONNECT_TOKEN_BYTES>;
using bytes_t = std::vector<uint8_t>;
constexpr size_t packet_prefix = 6;
constexpr size_t mib = 1024 * 1024;

tls_test_files_t certificates;
void *context;
void *server;
void *monitor;
zlink_quic_client *client;
zlink_quic_client *other_client;
const QUIC_API_TABLE *api;
HQUIC registration;
HQUIC configuration;
HQUIC listener;

zlink_quic_event next_client_event (bool use_packet_ = false)
{
    const auto end = clock_type::now () + std::chrono::milliseconds (wait_ms);
    zlink_quic_event event = {};
    do {
        size_t count;
        if (use_packet_) {
            zlink_quic_packet_event packet;
            memset (&packet, 0xff, sizeof packet);
            count = zlink_quic_client_poll_packet (client, &packet, 1);
            if (count == 1) {
                TEST_ASSERT_EQUAL_UINT (0, packet.info.sequence);
                TEST_ASSERT_EQUAL_UINT (0, packet.info.binding_generation);
                TEST_ASSERT_EQUAL_UINT (0, packet.info.channel);
                TEST_ASSERT_EQUAL_UINT (0, packet.info.unreliable);
                event = packet.event;
            }
        } else {
            count = zlink_quic_client_poll (client, &event, 1);
        }
        TEST_ASSERT_NOT_EQUAL ((size_t) -1, count);
        if (count == 1)
            return event;
        msleep (1);
    } while (clock_type::now () < end);
    TEST_FAIL_MESSAGE ("Expected client event");
    return event;
}

void expect_client_event (zlink_quic_event_type type_, int reason_ = 0)
{
    auto event = next_client_event ();
    TEST_ASSERT_EQUAL_INT (type_, event.type);
    TEST_ASSERT_EQUAL_INT (reason_, event.reason);
    zlink_quic_event_release (&event);
}

zlink_monitor_event_t next_server_event (uint64_t expected_)
{
    const auto end = clock_type::now () + std::chrono::milliseconds (wait_ms);
    zlink_monitor_event_t event = {};
    do {
        const auto result = zlink_socket_monitor_recv (monitor, &event, ZLINK_RECV_FLAGS_DONTWAIT);
        if (result == ZLINK_RECV_OK) {
            TEST_ASSERT_EQUAL_UINT64 (expected_, event.event);
            return event;
        }
        TEST_ASSERT_EQUAL_INT (ZLINK_RECV_NO_DATA, result);
        msleep (1);
    } while (clock_type::now () < end);
    TEST_FAIL_MESSAGE ("Expected S1 STREAM monitor event");
    return event;
}

uint16_t bind_core_listener (int cap_ = 0, uint64_t rcvhwm_ = 0, uint64_t sndhwm_ = 0)
{
    open_stream_quic_test_listener (context, server, monitor, certificates, wait_ms);
    if (cap_)
        TEST_ASSERT_SUCCESS_ERRNO (zlink_set_stream_option (
          server, ZLINK_STREAM_OPT_UDP_MAX_CONNECTIONS, &cap_, sizeof cap_));
    if (rcvhwm_)
        TEST_ASSERT_SUCCESS_ERRNO (zlink_set_option (
          server, ZLINK_OPT_RCVHWM, &rcvhwm_, sizeof rcvhwm_));
    if (sndhwm_)
        TEST_ASSERT_SUCCESS_ERRNO (zlink_set_option (
          server, ZLINK_OPT_SNDHWM, &sndhwm_, sizeof sndhwm_));
    char endpoint[MAX_SOCKET_STRING];
    test_bind (server, "udp://127.0.0.1:*", endpoint, sizeof endpoint);
    return static_cast<uint16_t> (atoi (strrchr (endpoint, ':') + 1));
}

void connect_client (uint16_t port_, const char *name_, const char *ca_, const token_t &token_)
{
    const zlink_quic_client_config config = {sizeof config, "127.0.0.1", port_, name_, ca_};
    client = zlink_quic_client_create (&config);
    TEST_ASSERT_NOT_NULL (client);
    TEST_ASSERT_EQUAL_INT (0, zlink_quic_client_connect (client, token_.data (), token_.size ()));
}

bytes_t packet_for (const bytes_t &body_, const bytes_t &header_ = {});
bytes_t receive_server_packet (const zlink_routing_id_t &rid_, const bytes_t &expected_,
                            zlink_stream_udp_message_info_t *info_ = nullptr);

void test_first_packet ()
{
    const uint16_t port = bind_core_listener ();
    token_t submitted;
    for (size_t i = 0; i < submitted.size (); ++i)
        submitted[i] = static_cast<uint8_t> (i * 7 + i / 256);
    const auto expected = submitted;
    connect_client (port, nullptr, certificates.ca_cert.c_str (), submitted);
    submitted.fill (0);

    next_server_event (ZLINK_EVENT_ACCEPTED);
    const auto rid = next_server_event (ZLINK_EVENT_CONNECTION_READY).routing_id;
    receive_server_packet (rid, packet_for (bytes_t (expected.begin (), expected.end ())));
    expect_client_event (ZLINK_QUIC_CONNECTED);

    TEST_ASSERT_EQUAL_INT (0, zlink_quic_client_close (client));
    TEST_ASSERT_EQUAL_INT (0, zlink_quic_client_close (client));
    next_server_event (ZLINK_EVENT_DISCONNECTED);
    expect_client_event (ZLINK_QUIC_DISCONNECTED, ZLINK_QUIC_CLOSED_BY_APP);
    zlink_quic_event event;
    TEST_ASSERT_EQUAL_UINT (0, zlink_quic_client_poll (client, &event, 1));
}

void test_peer_close ()
{
    connect_client (bind_core_listener (), nullptr, certificates.ca_cert.c_str (), {});
    next_server_event (ZLINK_EVENT_ACCEPTED);
    const auto ready = next_server_event (ZLINK_EVENT_CONNECTION_READY);
    expect_client_event (ZLINK_QUIC_CONNECTED);
    TEST_ASSERT_EQUAL_INT (ZLINK_CONNECT_OK, zlink_disconnect_rid (server, &ready.routing_id));
    expect_client_event (ZLINK_QUIC_DISCONNECTED, ZLINK_QUIC_CLOSED_BY_PEER);
    static const uint8_t empty_packet[6] = {};
    errno = 0;
    TEST_ASSERT_EQUAL_INT (-1, zlink_quic_client_send (client, empty_packet, sizeof empty_packet));
    TEST_ASSERT_EQUAL_INT (ENOTCONN, errno);
}

bytes_t receive_server_packet (const zlink_routing_id_t &rid_, const bytes_t &expected_,
                            zlink_stream_udp_message_info_t *info_)
{
    zlink_msg_t header, body;
    TEST_ASSERT_SUCCESS_ERRNO (zlink_msg_init (&header));
    TEST_ASSERT_SUCCESS_ERRNO (zlink_msg_init (&body));
    const zlink_routing_id_t *source = nullptr;
    TEST_ASSERT_EQUAL_INT (ZLINK_RECV_OK, zlink_stream_recv_packet (
      server, &source, &header, &body, ZLINK_RECV_FLAGS_NONE));
    TEST_ASSERT_NOT_NULL (source);
    TEST_ASSERT_EQUAL_UINT (rid_.size, source->size);
    TEST_ASSERT_EQUAL_MEMORY (rid_.data, source->data, rid_.size);
    const auto *header_data = static_cast<const uint8_t *> (zlink_msg_data (&header));
    const auto *body_data = static_cast<const uint8_t *> (zlink_msg_data (&body));
    const auto header_size = zlink_msg_size (&header);
    const auto body_size = zlink_msg_size (&body);
    const auto wire = packet_for (body_size ? bytes_t (body_data, body_data + body_size) : bytes_t {},
                                  header_size ? bytes_t (header_data, header_data + header_size)
                                              : bytes_t {});
    TEST_ASSERT_EQUAL_UINT64 (expected_.size (), wire.size ());
    TEST_ASSERT_EQUAL_MEMORY (expected_.data (), wire.data (), wire.size ());
    if (info_) {
        info_->size = sizeof (*info_);
        TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, zlink_stream_get_udp_message_info (&header, info_));
    }
    TEST_ASSERT_SUCCESS_ERRNO (zlink_msg_close (&header));
    TEST_ASSERT_SUCCESS_ERRNO (zlink_msg_close (&body));
    return wire;
}

zlink_routing_id_t connect_reliable (uint16_t port_)
{
    const token_t token = {};
    connect_client (port_, nullptr, certificates.ca_cert.c_str (), token);
    next_server_event (ZLINK_EVENT_ACCEPTED);
    const auto rid = next_server_event (ZLINK_EVENT_CONNECTION_READY).routing_id;
    receive_server_packet (rid, packet_for (bytes_t (token.begin (), token.end ())));
    auto event = next_client_event (true);
    TEST_ASSERT_EQUAL_INT (ZLINK_QUIC_CONNECTED, event.type);
    zlink_quic_event_release (&event);
    return rid;
}

bytes_t payload (size_t size_, unsigned id_)
{
    bytes_t result (size_);
    for (size_t i = 0; i < result.size (); ++i)
        result[i] = static_cast<uint8_t> (i * 7 + i / 256 + id_);
    return result;
}

bytes_t packet_for (const bytes_t &body_, const bytes_t &header_)
{
    bytes_t wire (packet_prefix + header_.size () + body_.size ());
    const auto header_size = htons (static_cast<uint16_t> (header_.size ()));
    const auto body_size = htonl (static_cast<uint32_t> (body_.size ()));
    memcpy (wire.data (), &header_size, sizeof header_size);
    memcpy (wire.data () + sizeof header_size, &body_size, sizeof body_size);
    std::copy (header_.begin (), header_.end (), wire.begin () + packet_prefix);
    std::copy (body_.begin (), body_.end (), wire.begin () + packet_prefix + header_.size ());
    return wire;
}

zlink_submit_result_t send_server_wire (const zlink_routing_id_t &rid_, const bytes_t &wire_,
                                       zlink_completion_id_t *completion_id_ = nullptr)
{
    zlink_msg_t message;
    TEST_ASSERT_SUCCESS_ERRNO (zlink_msg_init_size (&message, wire_.size ()));
    memcpy (zlink_msg_data (&message), wire_.data (), wire_.size ());
    const auto result = zlink_send_rid (
      server, &rid_, &message, 1, ZLINK_SEND_FLAGS_DONTWAIT, nullptr, completion_id_);
    TEST_ASSERT_SUCCESS_ERRNO (zlink_msg_close (&message));
    return result;
}

void wait_server_writable (const zlink_routing_id_t &rid_, zlink_completion_id_t id_)
{
    TEST_ASSERT_NOT_EQUAL (0, id_);
    zlink_completion_t completion = {};
    completion.struct_size = sizeof completion;
    const auto deadline = clock_type::now () + std::chrono::milliseconds (wait_ms);
    do {
        const auto result = zlink_completion_recv (server, &completion, ZLINK_RECV_FLAGS_DONTWAIT);
        if (result == ZLINK_RECV_OK) {
            TEST_ASSERT_EQUAL_INT (ZLINK_COMPLETION_WRITABLE, completion.kind);
            TEST_ASSERT_EQUAL_UINT64 (id_, completion.completion_id);
            TEST_ASSERT_EQUAL_UINT (rid_.size, completion.peer_rid.size);
            TEST_ASSERT_EQUAL_MEMORY (rid_.data, completion.peer_rid.data, rid_.size);
            TEST_ASSERT_EQUAL_INT (ZLINK_SEND_ADMITTED, completion.send_result);
            zlink_completion_close (&completion);
            return;
        }
        TEST_ASSERT_EQUAL_INT (ZLINK_RECV_NO_DATA, result);
        msleep (1);
    } while (clock_type::now () < deadline);
    TEST_FAIL_MESSAGE ("Expected Core WRITABLE after reliable send progress");
}

void send_server_frame (const zlink_routing_id_t &rid_, const bytes_t &wire_)
{
    zlink_completion_id_t id = 0;
    const auto result = send_server_wire (rid_, wire_, &id);
    if (result == ZLINK_SUBMIT_BACKPRESSURED) {
        wait_server_writable (rid_, id);
        TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_OK, send_server_wire (rid_, wire_));
    } else {
        TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_OK, result);
    }
}

void receive_client_wire (const bytes_t &wire_, bool use_packet_)
{
    auto event = next_client_event (use_packet_);
    TEST_ASSERT_EQUAL_INT (ZLINK_QUIC_MESSAGE, event.type);
    TEST_ASSERT_EQUAL_INT (0, event.channel);
    TEST_ASSERT_EQUAL_UINT64 (wire_.size (), event.len);
    TEST_ASSERT_EQUAL_MEMORY (wire_.data (), event.data, wire_.size ());
    zlink_quic_event_release (&event);
}

void test_reliable_echo ()
{
    const auto rid = connect_reliable (bind_core_listener ());
    const size_t sizes[] = {64, 4096, 65536, mib, 0};
    std::vector<bytes_t> messages;
    for (size_t size : sizes) {
        const auto header = size ? bytes_t {0xa5, 0, 0x5a} : bytes_t {};
        messages.push_back (packet_for (payload (size, static_cast<unsigned> (messages.size ())), header));
        auto submitted = messages.back ();
        TEST_ASSERT_EQUAL_INT (0, zlink_quic_client_send (client, submitted.data (), submitted.size ()));
        std::fill (submitted.begin (), submitted.end (), 0xff);
    }
    for (const auto &message : messages)
        send_server_frame (rid, receive_server_packet (rid, message));
    for (size_t i = 0; i < messages.size (); ++i)
        receive_client_wire (messages[i], i % 2 == 0);
    zlink_quic_packet_event event;
    TEST_ASSERT_EQUAL_UINT (0, zlink_quic_client_poll_packet (client, &event, 1));
}

constexpr uint8_t datagram_channel = 253;
constexpr uint16_t datagram_generation = 0x1234;
constexpr uint16_t datagram_header_size = 5;

zlink_quic_client_stats datagram_stats ()
{
    zlink_quic_client_stats stats = {};
    stats.size = sizeof stats;
    TEST_ASSERT_EQUAL_INT (0, zlink_quic_client_get_stats (client, &stats));
    return stats;
}

void submit_datagram (const bytes_t &body_, uint8_t channel_ = datagram_channel,
                      uint16_t generation_ = datagram_generation)
{
    TEST_ASSERT_EQUAL_INT (ZLINK_QUIC_SUBMIT_OK, zlink_quic_client_send_unreliable (
      client, channel_, generation_, datagram_header_size, body_.data (), body_.size ()));
}

bytes_t datagram_packet (const bytes_t &body_)
{
    return packet_for (bytes_t (body_.begin () + datagram_header_size, body_.end ()),
                       bytes_t (body_.begin (), body_.begin () + datagram_header_size));
}

void receive_server_datagram (const zlink_routing_id_t &rid_, const bytes_t &body_, uint32_t sequence_,
                              uint8_t channel_ = datagram_channel,
                              uint16_t generation_ = datagram_generation)
{
    zlink_stream_udp_message_info_t info = {};
    receive_server_packet (rid_, datagram_packet (body_), &info);
    TEST_ASSERT_EQUAL_UINT (1, info.unreliable);
    TEST_ASSERT_EQUAL_UINT (channel_, info.channel);
    TEST_ASSERT_EQUAL_UINT (generation_, info.binding_generation);
    TEST_ASSERT_EQUAL_UINT32 (sequence_, info.sequence);
}

void receive_client_datagram (const bytes_t &body_, uint32_t sequence_)
{
    const auto end = clock_type::now () + std::chrono::milliseconds (wait_ms);
    do {
        zlink_quic_packet_event packet;
        const auto count = zlink_quic_client_poll_packet (client, &packet, 1);
        if (count == 1) {
            const auto expected = datagram_packet (body_);
            TEST_ASSERT_EQUAL_INT (ZLINK_QUIC_MESSAGE, packet.event.type);
            TEST_ASSERT_EQUAL_INT (1, packet.event.channel);
            TEST_ASSERT_EQUAL_UINT64 (expected.size (), packet.event.len);
            TEST_ASSERT_EQUAL_MEMORY (expected.data (), packet.event.data, expected.size ());
            TEST_ASSERT_EQUAL_UINT (1, packet.info.unreliable);
            TEST_ASSERT_EQUAL_UINT (datagram_channel, packet.info.channel);
            TEST_ASSERT_EQUAL_UINT (datagram_generation, packet.info.binding_generation);
            TEST_ASSERT_EQUAL_UINT32 (sequence_, packet.info.sequence);
            zlink_quic_event_release (&packet.event);
            return;
        }
        TEST_ASSERT_EQUAL_UINT (0, count);
        msleep (1);
    } while (clock_type::now () < end);
    TEST_FAIL_MESSAGE ("Expected DATAGRAM in poll_packet");
}

template <typename Pred> void wait_for_datagram_stats (Pred ready_)
{
    const auto end = clock_type::now () + std::chrono::milliseconds (wait_ms);
    do {
        if (ready_ (datagram_stats ()))
            return;
        msleep (1);
    } while (clock_type::now () < end);
    TEST_FAIL_MESSAGE ("Expected DATAGRAM counters to advance");
}

void test_datagram_echo ()
{
    const auto rid = connect_reliable (bind_core_listener ());
    uint32_t sequence = 0;
    for (const size_t size : {64, 890}) {
        const auto body = payload (size, 42);
        submit_datagram (body);
        receive_server_datagram (rid, body, sequence);
        TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_OK, zlink_stream_send_unreliable (
          server, &rid, datagram_channel, datagram_generation, datagram_header_size,
          body.data (), body.size ()));
        receive_client_datagram (body, sequence);
        ++sequence;
    }

    wait_for_datagram_stats ([] (const zlink_quic_client_stats &stats) { return stats.udp_sent == 2; });
    const auto stats = datagram_stats ();
    TEST_ASSERT_EQUAL_UINT64 (2, stats.unreliable_queued);
    TEST_ASSERT_EQUAL_UINT64 (2, stats.datagram_accepted);
    TEST_ASSERT_EQUAL_UINT64 (0, stats.unreliable_dropped);
}

#ifdef ZLINK_QUIC_CLIENT_INTEROP_TEST
void expect_no_server_packet ()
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

void test_datagram_replacement ()
{
    const auto rid = connect_reliable (bind_core_listener ());
    zlink_quic_test_datagram_mode (client, 1, 0);
    submit_datagram (payload (64, 10));
    const auto newest = payload (64, 20);
    submit_datagram (newest, datagram_channel, datagram_generation + 1);
    TEST_ASSERT_EQUAL_UINT64 (0, datagram_stats ().datagram_accepted);

    TEST_ASSERT_EQUAL_UINT64 (1, zlink_quic_test_datagram_mode (client, 0, 0));
    receive_server_datagram (rid, newest, 1, datagram_channel, datagram_generation + 1);
    wait_for_datagram_stats ([] (const zlink_quic_client_stats &stats) { return stats.udp_sent == 1; });
    expect_no_server_packet ();
    const auto stats = datagram_stats ();
    TEST_ASSERT_EQUAL_UINT64 (2, stats.unreliable_queued);
    TEST_ASSERT_EQUAL_UINT64 (1, stats.datagram_accepted);
    TEST_ASSERT_EQUAL_UINT64 (0, stats.unreliable_dropped);
}

void test_datagram_blocked ()
{
    const auto rid = connect_reliable (bind_core_listener ());
    zlink_quic_test_datagram_mode (client, 1, 1);
    submit_datagram (payload (64, 10));
    submit_datagram (payload (64, 20));
    submit_datagram (payload (64, 30), 0);
    zlink_quic_test_datagram_mode (client, 0, 1);

    wait_for_datagram_stats ([] (const zlink_quic_client_stats &stats) {
        return stats.unreliable_dropped == 2;
    });
    const auto blocked = datagram_stats ();
    TEST_ASSERT_EQUAL_UINT64 (3, blocked.unreliable_queued);
    TEST_ASSERT_EQUAL_UINT64 (0, blocked.datagram_accepted);
    TEST_ASSERT_EQUAL_UINT64 (0, blocked.udp_sent);
    expect_no_server_packet ();

    TEST_ASSERT_EQUAL_UINT64 (0, zlink_quic_test_datagram_mode (client, 0, 0));
    const auto newest = payload (64, 40);
    submit_datagram (newest);
    receive_server_datagram (rid, newest, 2);
    wait_for_datagram_stats ([] (const zlink_quic_client_stats &stats) { return stats.udp_sent == 1; });
    expect_no_server_packet ();
    const auto unblocked = datagram_stats ();
    TEST_ASSERT_EQUAL_UINT64 (1, unblocked.datagram_accepted);
    TEST_ASSERT_EQUAL_UINT64 (2, unblocked.unreliable_dropped);

    zlink_quic_test_datagram_mode (client, 1, 0);
    submit_datagram (payload (64, 50));
    TEST_ASSERT_EQUAL_INT (0, zlink_quic_client_close (client));
    expect_client_event (ZLINK_QUIC_DISCONNECTED, ZLINK_QUIC_CLOSED_BY_APP);
    const auto closed = datagram_stats ();
    TEST_ASSERT_EQUAL_UINT64 (3, closed.unreliable_dropped);
    TEST_ASSERT_EQUAL_UINT64 (1, closed.udp_sent);
}
#endif

void test_server_read_resumes_client ()
{
    const auto rid = connect_reliable (bind_core_listener (0, mib + 4096));
    unsigned accepted = 0;
    auto message = packet_for (payload (mib, accepted));
    // Confirm sustained BUSY while Core has room for only one complete
    // message plus its small QUIC receive window and the app reads nothing.
    const auto deadline = clock_type::now () + std::chrono::milliseconds (wait_ms);
    auto busy_since = clock_type::now ();
    while (clock_type::now () < deadline) {
        const int result = zlink_quic_client_send (client, message.data (), message.size ());
        if (result == 0) {
            ++accepted;
            TEST_ASSERT_LESS_THAN_UINT (6, accepted);
            message = packet_for (payload (mib, accepted));
            busy_since = clock_type::now ();
        } else {
            TEST_ASSERT_EQUAL_INT (ZLINK_QUIC_SEND_BUSY, result);
            if (clock_type::now () - busy_since >= std::chrono::milliseconds (50))
                break;
            std::this_thread::yield ();
        }
    }
    TEST_ASSERT_TRUE (clock_type::now () < deadline);
    TEST_ASSERT_GREATER_OR_EQUAL_UINT (3, accepted);
    receive_server_packet (rid, packet_for (payload (mib, 0)));
    const auto resume_deadline = clock_type::now () + std::chrono::milliseconds (wait_ms);
    int result;
    do {
        result = zlink_quic_client_send (client, message.data (), message.size ());
        if (result != ZLINK_QUIC_SEND_BUSY)
            break;
        std::this_thread::yield ();
    } while (clock_type::now () < resume_deadline);
    TEST_ASSERT_EQUAL_INT (0, result);
    for (unsigned i = 1; i <= accepted; ++i)
        receive_server_packet (rid, packet_for (payload (mib, i)));
}

void test_client_poll_resumes_server ()
{
    const auto rid = connect_reliable (bind_core_listener (0, 0, mib + 4096));
    std::vector<bytes_t> wires;
    for (unsigned i = 0; i < 9; ++i)
        wires.push_back (packet_for (payload (mib, i)));
    // Seven frames fit in the client's window. The eighth can be admitted
    // by Core, but its ACK cannot return until the client polls.
    for (unsigned i = 0; i < 8; ++i)
        send_server_frame (rid, wires[i]);
    zlink_completion_id_t id = 0;
    TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_BACKPRESSURED, send_server_wire (rid, wires[8], &id));
    zlink_completion_t completion = {};
    completion.struct_size = sizeof completion;
    TEST_ASSERT_EQUAL_INT (ZLINK_RECV_NO_DATA,
      zlink_completion_recv (server, &completion, ZLINK_RECV_FLAGS_DONTWAIT));
    for (unsigned i = 0; i < 3; ++i)
        receive_client_wire (wires[i], true);

    wait_server_writable (rid, id);
    TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_OK, send_server_wire (rid, wires[8]));
    for (unsigned i = 3; i < wires.size (); ++i)
        receive_client_wire (wires[i], false);
}

void test_large_echo ()
{
    // Repeat the received request body to exercise a 16 MiB echo response
    // with Core's default max message size and the client's regular send budget.
    const auto rid = connect_reliable (bind_core_listener (0, 0, 18 * mib));
    const auto request = packet_for (payload (mib, 0));
    TEST_ASSERT_EQUAL_INT (0, zlink_quic_client_send (client, request.data (), request.size ()));
    const auto received = receive_server_packet (rid, request);
    bytes_t sent_body;
    bytes_t received_body;
    sent_body.reserve (16 * mib);
    received_body.reserve (16 * mib);
    for (unsigned i = 0; i < 16; ++i) {
        sent_body.insert (sent_body.end (), request.begin () + packet_prefix, request.end ());
        received_body.insert (received_body.end (), received.begin () + packet_prefix, received.end ());
    }
    const auto small = packet_for ({0xab, 0xcd});
    send_server_frame (rid, small);
    send_server_frame (rid, packet_for (received_body));
    send_server_frame (rid, small);
    receive_client_wire (small, false);
    receive_client_wire (packet_for (sent_body), true);
    receive_client_wire (small, false);
}

void test_refused ()
{
    const uint16_t port = bind_core_listener (1);
    connect_client (port, nullptr, certificates.ca_cert.c_str (), {});
    expect_client_event (ZLINK_QUIC_CONNECTED);
    other_client = client;
    connect_client (port, nullptr, certificates.ca_cert.c_str (), {});
    auto event = next_client_event ();
    TEST_ASSERT_EQUAL_INT (ZLINK_QUIC_DISCONNECTED, event.type);
    TEST_ASSERT_EQUAL_INT (ZLINK_QUIC_REFUSED, event.reason);
    TEST_ASSERT_EQUAL_UINT (1, event.denied);
    zlink_quic_event_release (&event);
}

void test_system_trust ()
{
    // This case runs last. Set the default trust file before starting its workers.
    TEST_ASSERT_EQUAL_INT (0, setenv ("SSL_CERT_FILE", certificates.ca_cert.c_str (), 1));
    connect_client (bind_core_listener (), "localhost", nullptr, {});
    next_server_event (ZLINK_EVENT_ACCEPTED);
    next_server_event (ZLINK_EVENT_CONNECTION_READY);
    expect_client_event (ZLINK_QUIC_CONNECTED);
    zlink_quic_client_destroy (&client);
    TEST_ASSERT_NULL (client);
    next_server_event (ZLINK_EVENT_DISCONNECTED);
}

void test_wrong_ca ()
{
    // The fixture leaf is a valid PEM with a different trust identity from the issuer.
    connect_client (bind_core_listener (), "localhost", certificates.server_cert.c_str (), {});
    expect_client_event (ZLINK_QUIC_DISCONNECTED, ZLINK_QUIC_CERT_VERIFY_FAILED);
}

void test_wrong_name ()
{
    connect_client (bind_core_listener (), "wrong.example", certificates.ca_cert.c_str (), {});
    expect_client_event (ZLINK_QUIC_DISCONNECTED, ZLINK_QUIC_CERT_VERIFY_FAILED);
}

QUIC_STATUS QUIC_API on_truncated_stream (HQUIC stream_, void *context_, QUIC_STREAM_EVENT *event_)
{
    if (event_->Type == QUIC_STREAM_EVENT_SHUTDOWN_COMPLETE)
        api->StreamClose (stream_);
    if (event_->Type == QUIC_STREAM_EVENT_RECEIVE
        && event_->RECEIVE.AbsoluteOffset + event_->RECEIVE.TotalBufferLength
             == packet_prefix + ZLINK_QUIC_CONNECT_TOKEN_BYTES) {
        const auto reply = static_cast<const QUIC_BUFFER *> (context_);
        if (QUIC_FAILED (api->StreamSend (stream_, reply, 1, QUIC_SEND_FLAG_FIN, nullptr)))
            api->StreamShutdown (stream_, QUIC_STREAM_SHUTDOWN_FLAG_ABORT, 0);
    }
    return QUIC_STATUS_SUCCESS;
}

QUIC_STATUS QUIC_API on_connection (HQUIC handle_, void *context_, QUIC_CONNECTION_EVENT *event_)
{
    if (event_->Type == QUIC_CONNECTION_EVENT_SHUTDOWN_COMPLETE)
        api->ConnectionClose (handle_);
    if (event_->Type == QUIC_CONNECTION_EVENT_PEER_STREAM_STARTED) {
        const auto stream = event_->PEER_STREAM_STARTED.Stream;
        if (!context_)
            return QUIC_STATUS_NOT_SUPPORTED;
        api->SetCallbackHandler (stream, reinterpret_cast<void *> (on_truncated_stream), context_);
    }
    return QUIC_STATUS_SUCCESS;
}

QUIC_STATUS QUIC_API on_listener (HQUIC, void *context_, QUIC_LISTENER_EVENT *event_)
{
    if (event_->Type != QUIC_LISTENER_EVENT_NEW_CONNECTION)
        return QUIC_STATUS_SUCCESS;
    const HQUIC handle = event_->NEW_CONNECTION.Connection;
    api->SetCallbackHandler (handle, reinterpret_cast<void *> (on_connection), context_);
    return api->ConnectionSetConfiguration (handle, configuration);
}

uint16_t start_raw_listener (const char *alpn_, bool datagram_, QUIC_BUFFER *reply_ = nullptr)
{
    TEST_ASSERT_EQUAL_UINT (QUIC_STATUS_SUCCESS, MsQuicOpen2 (&api));
    const QUIC_REGISTRATION_CONFIG config = {"zlink-quic-interop", QUIC_EXECUTION_PROFILE_LOW_LATENCY};
    TEST_ASSERT_EQUAL_UINT (QUIC_STATUS_SUCCESS, api->RegistrationOpen (&config, &registration));
    QUIC_SETTINGS settings = {};
    settings.IsSet.DatagramReceiveEnabled = TRUE;
    settings.DatagramReceiveEnabled = datagram_;
    if (reply_) {
        settings.IsSet.PeerBidiStreamCount = TRUE;
        settings.PeerBidiStreamCount = 1;
    }
    const QUIC_BUFFER protocol = {static_cast<uint32_t> (strlen (alpn_)),
                                  reinterpret_cast<uint8_t *> (const_cast<char *> (alpn_))};
    TEST_ASSERT_EQUAL_UINT (QUIC_STATUS_SUCCESS, api->ConfigurationOpen (
      registration, &protocol, 1, &settings, sizeof settings, nullptr, &configuration));
    QUIC_CERTIFICATE_FILE files = {certificates.server_key.c_str (), certificates.server_cert.c_str ()};
    QUIC_CREDENTIAL_CONFIG credentials = {};
    credentials.Type = QUIC_CREDENTIAL_TYPE_CERTIFICATE_FILE;
    credentials.CertificateFile = &files;
    TEST_ASSERT_EQUAL_UINT (QUIC_STATUS_SUCCESS, api->ConfigurationLoadCredential (
      configuration, &credentials));
    TEST_ASSERT_EQUAL_UINT (QUIC_STATUS_SUCCESS, api->ListenerOpen (
      registration, on_listener, reply_, &listener));
    QUIC_ADDR address = {};
    QuicAddrSetFamily (&address, QUIC_ADDRESS_FAMILY_INET);
    QuicAddrSetToLoopback (&address);
    TEST_ASSERT_EQUAL_UINT (QUIC_STATUS_SUCCESS, api->ListenerStart (listener, &protocol, 1, &address));
    uint32_t length = sizeof address;
    TEST_ASSERT_EQUAL_UINT (QUIC_STATUS_SUCCESS, api->GetParam (
      listener, QUIC_PARAM_LISTENER_LOCAL_ADDRESS, &length, &address));
    return QuicAddrGetPort (&address);
}

void test_bad_packet_disconnects ()
{
    // One valid header-only frame followed by a body declared as 2 B but
    // terminated by FIN after 1 B.
    static uint8_t data[] = {0, 2, 0, 0, 0, 0, 0xab, 0xcd, 0, 0, 0, 0, 0, 2, 0xee};
    static QUIC_BUFFER reply = {sizeof data, data};
    connect_client (start_raw_listener ("zlink-stream/1", true, &reply), nullptr,
                    certificates.ca_cert.c_str (), {});
    expect_client_event (ZLINK_QUIC_CONNECTED);
    receive_client_wire (packet_for ({}, {0xab, 0xcd}), true);
    expect_client_event (ZLINK_QUIC_DISCONNECTED, ZLINK_QUIC_PROTOCOL_ERROR);
    zlink_quic_event event;
    TEST_ASSERT_EQUAL_UINT (0, zlink_quic_client_poll (client, &event, 1));
}

void test_wrong_alpn ()
{
    connect_client (start_raw_listener ("different-protocol", true), nullptr,
                    certificates.ca_cert.c_str (), {});
    expect_client_event (ZLINK_QUIC_DISCONNECTED, ZLINK_QUIC_ALPN_MISMATCH);
}

void test_no_datagram ()
{
    connect_client (start_raw_listener ("zlink-stream/1", false), nullptr,
                    certificates.ca_cert.c_str (), {});
    expect_client_event (ZLINK_QUIC_DISCONNECTED, ZLINK_QUIC_NO_DATAGRAM);
}

void test_closed_port ()
{
    const int fd = socket (AF_INET, SOCK_DGRAM, IPPROTO_UDP);
    TEST_ASSERT_GREATER_OR_EQUAL (0, fd);
    sockaddr_in address = {};
    address.sin_family = AF_INET;
    address.sin_addr.s_addr = htonl (INADDR_LOOPBACK);
    TEST_ASSERT_EQUAL_INT (0, bind (fd, reinterpret_cast<sockaddr *> (&address), sizeof address));
    socklen_t length = sizeof address;
    TEST_ASSERT_EQUAL_INT (0, getsockname (fd, reinterpret_cast<sockaddr *> (&address), &length));
    TEST_ASSERT_EQUAL_INT (0, close (fd));
    connect_client (ntohs (address.sin_port), nullptr, certificates.ca_cert.c_str (), {});
    // Linux delivers loopback ICMP port unreachable to the connected UDP socket.
    expect_client_event (ZLINK_QUIC_DISCONNECTED, ZLINK_QUIC_NETWORK_ERROR);
}
}

void setUp ()
{
    certificates = make_tls_test_files ();
}

void tearDown ()
{
    zlink_quic_client_destroy (&client);
    zlink_quic_client_destroy (&other_client);
    if (listener)
        api->ListenerClose (listener);
    if (configuration)
        api->ConfigurationClose (configuration);
    if (registration) {
        api->RegistrationShutdown (registration, QUIC_CONNECTION_SHUTDOWN_FLAG_SILENT, 0);
        api->RegistrationClose (registration);
    }
    if (api)
        MsQuicClose (api);
    listener = configuration = registration = nullptr;
    api = nullptr;
    if (monitor)
        TEST_ASSERT_SUCCESS_ERRNO (zlink_monitor_close (&monitor));
    if (server)
        TEST_ASSERT_EQUAL_INT (ZLINK_CLOSE_OK, zlink_close (server));
    if (context)
        TEST_ASSERT_EQUAL_INT (ZLINK_CLOSE_OK, zlink_ctx_term (context));
    monitor = server = context = nullptr;
    cleanup_tls_test_files (certificates);
}

int main ()
{
    setup_test_environment ();
    UNITY_BEGIN ();
    RUN_TEST (test_first_packet);
    RUN_TEST (test_reliable_echo);
    RUN_TEST (test_datagram_echo);
#ifdef ZLINK_QUIC_CLIENT_INTEROP_TEST
    RUN_TEST (test_datagram_replacement);
    RUN_TEST (test_datagram_blocked);
#endif
    RUN_TEST (test_large_echo);
    RUN_TEST (test_server_read_resumes_client);
    RUN_TEST (test_client_poll_resumes_server);
    RUN_TEST (test_bad_packet_disconnects);
    RUN_TEST (test_peer_close);
    RUN_TEST (test_refused);
    RUN_TEST (test_wrong_ca);
    RUN_TEST (test_wrong_name);
    RUN_TEST (test_wrong_alpn);
    RUN_TEST (test_no_datagram);
    RUN_TEST (test_closed_port);
    RUN_TEST (test_system_trust);
    return UNITY_END ();
}
