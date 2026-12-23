/* SPDX-License-Identifier: MPL-2.0 */
#include "quic_client_test_events.h"
#include "stream_quic_listener_fixture.hpp"

#include <msquic.h>

#include <arpa/inet.h>
#include <sys/socket.h>
#include <poll.h>
#include <unistd.h>

#include <algorithm>
#include <atomic>
#include <fstream>
#include <memory>
#include <array>
#include <chrono>
#include <cstdlib>
#include <deque>
#include <thread>
#include <vector>

#ifdef ZLINK_QUIC_CLIENT_INTEROP_TEST
extern "C" size_t zlink_quic_test_datagram_mode (zlink_quic_client *,
                                                 int hold_,
                                                 int reject_,
                                                 int wait_pacing_);

namespace
{
std::atomic<uint16_t> block_next_udp_to{0};
std::atomic<uint16_t> block_every_udp_to{0};
std::atomic<unsigned> udp_eagain_count{0};
}

// Interpose libc only in the seam executable. The production send_udp sees a
// real -1/EAGAIN return, after the real ngtcp2 writer has included the DATAGRAM.
extern "C" ssize_t send (int fd_, const void *buffer_, size_t size_, int flags_)
{
    const int saved_errno = errno;
    auto next_port = block_next_udp_to.load ();
    const auto every_port = block_every_udp_to.load ();
    const bool next_candidate = next_port && size_ >= 900 && size_ < 1000
                                && !(static_cast<const uint8_t *> (buffer_)[0] & 0x80);
    if (next_candidate || every_port) {
        sockaddr_in peer = {};
        socklen_t length = sizeof peer;
        if (getpeername (fd_, reinterpret_cast<sockaddr *> (&peer), &length) == 0
            && peer.sin_family == AF_INET
            && ((every_port && ntohs (peer.sin_port) == every_port)
                || (next_candidate && ntohs (peer.sin_port) == next_port
                    && block_next_udp_to.compare_exchange_strong (next_port, 0)))) {
            ++udp_eagain_count;
            errno = EAGAIN;
            return -1;
        }
    }
    errno = saved_errno;
    return sendto (fd_, buffer_, size_, flags_, nullptr, 0);
}
#endif

namespace
{
constexpr int wait_ms = 3000;
using clock_type = std::chrono::steady_clock;
constexpr size_t token_bytes = 2048;
using token_t = std::array<uint8_t, token_bytes>;
using bytes_t = std::vector<uint8_t>;
constexpr size_t packet_prefix = 6;
constexpr int silent_stream_observation_ms = 100;
constexpr size_t mib = 1024 * 1024;
constexpr size_t receive_window = 8192000;
// Expected receive cost on the Linux test ABI: 48-byte node plus a
// 42-byte allowance for allocator overhead and size-class padding.
constexpr size_t reliable_frame_overhead = 90;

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
    const auto packet = wait_for_client_event (client, wait_ms, use_packet_);
    if (use_packet_) {
        TEST_ASSERT_EQUAL_UINT (0, packet.info.sequence);
        TEST_ASSERT_EQUAL_UINT (0, packet.info.binding_generation);
        TEST_ASSERT_EQUAL_UINT (0, packet.info.channel);
        TEST_ASSERT_EQUAL_UINT (0, packet.info.unreliable);
    }
    return packet.event;
}

void expect_client_event (zlink_quic_event_type type_, int reason_ = 0)
{
    auto event = next_client_event ();
    TEST_ASSERT_EQUAL_INT (type_, event.type);
    TEST_ASSERT_EQUAL_INT (reason_, event.reason);
    zlink_quic_event_release (&event);
}

zlink_monitor_event_t next_server_event (uint64_t expected_, bool skip_other_events_ = false)
{
    return wait_for_server_event (monitor, expected_, wait_ms, skip_other_events_);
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

void connect_client (uint16_t port_, const char *name_, const char *ca_)
{
    const zlink_quic_client_config config = {sizeof config, "127.0.0.1", port_, name_, ca_};
    client = zlink_quic_client_create (&config);
    TEST_ASSERT_NOT_NULL (client);
    TEST_ASSERT_EQUAL_INT (0, zlink_quic_client_connect (client));
}

bytes_t packet_for (const bytes_t &body_, const bytes_t &header_ = {});
bytes_t receive_server_packet (const zlink_routing_id_t &rid_, const bytes_t &expected_,
                            zlink_stream_udp_message_info_t *info_ = nullptr);

bytes_t send_test_token ()
{
    const auto auth = packet_for (bytes_t (token_bytes));
    TEST_ASSERT_EQUAL_INT (0, zlink_quic_client_send (client, auth.data (), auth.size ()));
    return auth;
}

void test_first_packet ()
{
    const uint16_t port = bind_core_listener ();
    token_t submitted;
    for (size_t i = 0; i < submitted.size (); ++i)
        submitted[i] = static_cast<uint8_t> (i * 7 + i / 256);
    const auto expected = submitted;
    connect_client (port, nullptr, certificates.ca_cert.c_str ());

    next_server_event (ZLINK_EVENT_ACCEPTED);
    const auto rid = next_server_event (ZLINK_EVENT_CONNECTION_READY).routing_id;
    zlink_pollitem_t readable = {server, 0, ZLINK_POLLIN, 0};
    TEST_ASSERT_EQUAL_INT_MESSAGE (
      0, zlink_poll (&readable, 1, silent_stream_observation_ms, nullptr),
      "Server received data before the client polled CONNECTED");

    expect_client_event (ZLINK_QUIC_CONNECTED);
    auto wire = packet_for (bytes_t (submitted.begin (), submitted.end ()));
    TEST_ASSERT_EQUAL_INT (0, zlink_quic_client_send (client, wire.data (), wire.size ()));
    std::fill (wire.begin (), wire.end (), 0);
    receive_server_packet (rid, packet_for (bytes_t (expected.begin (), expected.end ())));

    TEST_ASSERT_EQUAL_INT (0, zlink_quic_client_close (client));
    TEST_ASSERT_EQUAL_INT (0, zlink_quic_client_close (client));
    next_server_event (ZLINK_EVENT_DISCONNECTED);
    expect_client_event (ZLINK_QUIC_DISCONNECTED, ZLINK_QUIC_CLOSED_BY_APP);
    zlink_quic_event event;
    TEST_ASSERT_EQUAL_UINT (0, zlink_quic_client_poll (client, &event, 1));
}

void test_peer_close ()
{
    connect_client (bind_core_listener (), nullptr, certificates.ca_cert.c_str ());
    next_server_event (ZLINK_EVENT_ACCEPTED);
    const auto ready = next_server_event (ZLINK_EVENT_CONNECTION_READY);
    expect_client_event (ZLINK_QUIC_CONNECTED);
    send_test_token ();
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
    connect_client (port_, nullptr, certificates.ca_cert.c_str ());
    next_server_event (ZLINK_EVENT_ACCEPTED);
    const auto rid = next_server_event (ZLINK_EVENT_CONNECTION_READY).routing_id;
    auto event = next_client_event (true);
    TEST_ASSERT_EQUAL_INT (ZLINK_QUIC_CONNECTED, event.type);
    zlink_quic_event_release (&event);
    receive_server_packet (rid, send_test_token ());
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
#ifdef ZLINK_QUIC_CLIENT_INTEROP_TEST
    zlink_quic_test_datagram_mode (client, 0, 0, 1);
#endif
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
    zlink_quic_test_datagram_mode (client, 1, 0, 1);
    submit_datagram (payload (64, 10));
    const auto newest = payload (64, 20);
    submit_datagram (newest, datagram_channel, datagram_generation + 1);
    TEST_ASSERT_EQUAL_UINT64 (0, datagram_stats ().datagram_accepted);

    TEST_ASSERT_EQUAL_UINT64 (1, zlink_quic_test_datagram_mode (client, 0, 0, 1));
    receive_server_datagram (rid, newest, 1, datagram_channel, datagram_generation + 1);
    wait_for_datagram_stats ([] (const zlink_quic_client_stats &stats) { return stats.udp_sent == 1; });
    expect_no_server_packet ();
    const auto stats = datagram_stats ();
    TEST_ASSERT_EQUAL_UINT64 (2, stats.unreliable_queued);
    TEST_ASSERT_EQUAL_UINT64 (1, stats.datagram_accepted);
    TEST_ASSERT_EQUAL_UINT64 (0, stats.unreliable_dropped);
}

class ack_gate_t
{
  public:
    ack_gate_t (int fd_, const sockaddr_in &server_) :
        fd (fd_), server_address (server_), relay (&ack_gate_t::run, this)
    {
    }

    ~ack_gate_t ()
    {
        stop = true;
        relay.join ();
        close (fd);
    }

    std::atomic<bool> block{false};
    std::atomic<int> return_delay_ms{0};
    std::atomic<unsigned> withheld{0}, errors{0};
    std::atomic<size_t> forwarded_client_bytes{0};

  private:
    void run ()
    {
        sockaddr_in client_address = {};
        std::array<uint8_t, 65536> datagram;
        std::deque<std::pair<clock_type::time_point, bytes_t>> delayed;
        while (!stop) {
            for (; !delayed.empty () && delayed.front ().first <= clock_type::now ();
                 delayed.pop_front ()) {
                const auto &bytes = delayed.front ().second;
                forward (client_address, bytes.data (), bytes.size ());
            }
            pollfd ready = {fd, POLLIN, 0};
            const int count = ::poll (&ready, 1, 10);
            if (count <= 0) {
                if (count < 0 && errno != EINTR)
                    ++errors;
                continue;
            }
            sockaddr_in source = {};
            socklen_t length = sizeof source;
            const auto bytes = recvfrom (fd, datagram.data (), datagram.size (), 0,
                                         reinterpret_cast<sockaddr *> (&source), &length);
            if (bytes <= 0) {
                if (bytes < 0 && errno != EINTR)
                    ++errors;
                continue;
            }
            const bool from_server = source.sin_port == server_address.sin_port;
            if (from_server && block) {
                ++withheld;
                continue;
            }
            if (from_server && return_delay_ms) {
                delayed.emplace_back (
                  clock_type::now () + std::chrono::milliseconds (return_delay_ms),
                  bytes_t (datagram.begin (), datagram.begin () + bytes));
                continue;
            }
            if (!from_server)
                client_address = source;
            if (forward (from_server ? client_address : server_address, datagram.data (), bytes)
                && !from_server)
                forwarded_client_bytes += bytes;
        }
    }

    bool forward (const sockaddr_in &target_, const uint8_t *data_, size_t size_)
    {
        const bool sent = sendto (fd, data_, size_, 0,
                                  reinterpret_cast<const sockaddr *> (&target_), sizeof target_)
                          == static_cast<ssize_t> (size_);
        if (!sent)
            ++errors;
        return sent;
    }

    int fd;
    sockaddr_in server_address;
    std::atomic<bool> stop{false};
    std::thread relay;
};

std::unique_ptr<ack_gate_t> ack_gate;

uint16_t start_ack_gate (uint16_t server_port_)
{
    sockaddr_in address = {};
    address.sin_family = AF_INET;
    address.sin_addr.s_addr = htonl (INADDR_LOOPBACK);
    const int fd = socket (AF_INET, SOCK_DGRAM | SOCK_CLOEXEC, 0);
    TEST_ASSERT_GREATER_OR_EQUAL_INT (0, fd);
    TEST_ASSERT_SUCCESS_ERRNO (bind (fd, reinterpret_cast<sockaddr *> (&address), sizeof address));
    auto server_address = address;
    server_address.sin_port = htons (server_port_);
    socklen_t length = sizeof address;
    TEST_ASSERT_SUCCESS_ERRNO (getsockname (fd, reinterpret_cast<sockaddr *> (&address), &length));
    ack_gate.reset (new ack_gate_t (fd, server_address));
    return ntohs (address.sin_port);
}

// Returns the port the client sends to.
uint16_t connect_with_long_closing_period ()
{
    const auto port = start_ack_gate (bind_core_listener ());
    // A 600 ms RTT keeps the PTO above 1 s (RTT + 4 * variance), so the closing
    // period of the completed connection lasts more than 3 s.
    ack_gate->return_delay_ms = 600;
    connect_client (port, nullptr, certificates.ca_cert.c_str ());
    // The connection is only a precondition, so wait for its outcome: the
    // module reports one within its 30 s handshake deadline.
    constexpr int connect_outcome_wait_ms = 35000;
    auto connected = wait_for_client_event (client, connect_outcome_wait_ms, false).event;
    TEST_ASSERT_EQUAL_INT (ZLINK_QUIC_CONNECTED, connected.type);
    zlink_quic_event_release (&connected);
    wait_for_server_event (monitor, ZLINK_EVENT_CONNECTION_READY, connect_outcome_wait_ms, true);
    return port;
}

void test_destroy_ends_closing_period ()
{
    connect_with_long_closing_period ();
    TEST_ASSERT_EQUAL_INT (0, zlink_quic_client_close (client));
    TEST_ASSERT_EQUAL_INT_MESSAGE (0, zlink_quic_client_wait (client, 200),
                                   "A completed connection skipped its closing period");

    const auto started = clock_type::now ();
    zlink_quic_client_destroy (&client);
    const auto elapsed = std::chrono::duration_cast<std::chrono::milliseconds> (
      clock_type::now () - started).count ();
    printf ("destroy during closing period elapsed_ms=%lld\n", static_cast<long long> (elapsed));
    // Half of the shortest period separates waiting for its end from not waiting.
    TEST_ASSERT_LESS_THAN_INT64 (1500, elapsed);
    next_server_event (ZLINK_EVENT_DISCONNECTED, true);
}

void test_destroy_sends_blocked_close_packet ()
{
    const auto port = connect_with_long_closing_period ();
    // Every send now reports a full socket buffer, so the close packet cannot leave.
    block_every_udp_to = port;
    TEST_ASSERT_EQUAL_INT (0, zlink_quic_client_close (client));
    auto *const handle = client;
    std::atomic<bool> destroyed{false};
    std::thread destroyer ([&destroyed] {
        zlink_quic_client_destroy (&client);
        destroyed = true;
    });
    const auto deadline = clock_type::now () + std::chrono::milliseconds (wait_ms);
    // A retired handle is unknown to the ABI, which shows that destroy has started.
    while ((zlink_quic_client_wait (handle, 0) != -1 || errno != EFAULT)
           && clock_type::now () < deadline)
        std::this_thread::yield ();
    // The module retries the packet while it waits. Many more attempts than one pass of its loop
    // makes show that destroy keeps waiting.
    const auto attempts = udp_eagain_count.load () + 100;
    while (!destroyed && udp_eagain_count < attempts && clock_type::now () < deadline)
        std::this_thread::yield ();
    const bool returned_while_blocked = destroyed;

    block_every_udp_to = 0;
    const auto unblocked = clock_type::now ();
    destroyer.join ();
    const auto elapsed = std::chrono::duration_cast<std::chrono::milliseconds> (
      clock_type::now () - unblocked).count ();
    TEST_ASSERT_FALSE_MESSAGE (returned_while_blocked, "destroy dropped the unsent close packet");
    // Sending the packet ends the wait; the rest of the closing period is skipped.
    TEST_ASSERT_LESS_THAN_INT64 (1500, elapsed);
    next_server_event (ZLINK_EVENT_DISCONNECTED, true);
}

void observe_real_congestion ()
{
    connect_reliable (start_ack_gate (bind_core_listener ()));
    // Stream and control packets can advance over loopback while the relay
    // withholds the entire return direction, including ACKs.
    ack_gate->block = true;
    const auto before = ack_gate->forwarded_client_bytes.load ();
    const auto reliable = packet_for (payload (512 * 1024, 6));
    TEST_ASSERT_EQUAL_INT (0, zlink_quic_client_send (client, reliable.data (), reliable.size ()));
    const auto deadline = clock_type::now () + std::chrono::milliseconds (wait_ms);
    while (ack_gate->withheld == 0 && clock_type::now () < deadline)
        msleep (1);
    TEST_ASSERT_GREATER_THAN_UINT (0, ack_gate->withheld.load ());
    const auto body = payload (890, 7);
    size_t pending_peak = 0;
    for (unsigned sweep = 0; sweep < 32; ++sweep) {
        for (unsigned channel = 0; channel < 256; ++channel)
            submit_datagram (body, static_cast<uint8_t> (channel));
        const auto pending = zlink_quic_test_datagram_mode (client, 0, 0, 0);
        pending_peak = std::max (pending_peak, pending);
        msleep (2);
    }
    // Wait for the last detached batch to publish its counters.
    msleep (10);
    const auto blocked = datagram_stats ();
    const auto pending_after = zlink_quic_test_datagram_mode (client, 0, 0, 0);
    const auto passed_bytes = ack_gate->forwarded_client_bytes.load () - before;
    ack_gate->block = false;
    printf ("congestion queued=%llu included=%llu dropped=%llu udp_sent=%llu pending_peak_sample=%zu "
            "pending_after=%zu client_udp_bytes=%zu server_packets_withheld=%u\n",
            static_cast<unsigned long long> (blocked.unreliable_queued),
            static_cast<unsigned long long> (blocked.datagram_accepted),
            static_cast<unsigned long long> (blocked.unreliable_dropped),
            static_cast<unsigned long long> (blocked.udp_sent), pending_peak, pending_after,
            passed_bytes, ack_gate->withheld.load ());
    TEST_ASSERT_EQUAL_UINT (0, ack_gate->errors.load ());
    TEST_ASSERT_EQUAL_UINT64 (8192, blocked.unreliable_queued);
    TEST_ASSERT_TRUE (pending_peak <= 256);
    TEST_ASSERT_GREATER_THAN_UINT64 (0, passed_bytes);
    msleep (30);
    const auto recovered = datagram_stats ();
    TEST_ASSERT_EQUAL_UINT64 (blocked.datagram_accepted, recovered.datagram_accepted);
    TEST_ASSERT_EQUAL_UINT64 (blocked.udp_sent, recovered.udp_sent);
}

void test_datagram_udp_eagain ()
{
    const auto port = bind_core_listener ();
    const auto rid = connect_reliable (port);
    const auto blocked_body = payload (890, 33);
    zlink_quic_test_datagram_mode (client, 1, 0, 1);
    submit_datagram (blocked_body);
    const auto initial_injections = udp_eagain_count.load ();
    block_next_udp_to = port;
    TEST_ASSERT_EQUAL_UINT64 (1, zlink_quic_test_datagram_mode (client, 0, 0, 1));

    wait_for_datagram_stats (
      [] (const zlink_quic_client_stats &stats) { return stats.unreliable_dropped == 1; });
    const auto blocked = datagram_stats ();
    TEST_ASSERT_EQUAL_UINT (initial_injections + 1, udp_eagain_count.load ());
    TEST_ASSERT_EQUAL_UINT64 (1, blocked.unreliable_queued);
    TEST_ASSERT_EQUAL_UINT64 (1, blocked.datagram_accepted);
    TEST_ASSERT_EQUAL_UINT64 (1, blocked.unreliable_dropped);
    TEST_ASSERT_EQUAL_UINT64 (0, blocked.udp_sent);
    TEST_ASSERT_EQUAL_UINT64 (0, zlink_quic_test_datagram_mode (client, 0, 0, 1));
    expect_no_server_packet ();

    const auto next = payload (64, 44);
    submit_datagram (next);
    receive_server_datagram (rid, next, 1);
    wait_for_datagram_stats (
      [] (const zlink_quic_client_stats &stats) { return stats.udp_sent == 1; });
    expect_no_server_packet ();
    const auto recovered = datagram_stats ();
    TEST_ASSERT_EQUAL_UINT64 (2, recovered.unreliable_queued);
    TEST_ASSERT_EQUAL_UINT64 (2, recovered.datagram_accepted);
    TEST_ASSERT_EQUAL_UINT64 (1, recovered.unreliable_dropped);
    TEST_ASSERT_EQUAL_UINT64 (1, recovered.udp_sent);
}

void test_datagram_blocked ()
{
    const auto rid = connect_reliable (bind_core_listener ());
    zlink_quic_test_datagram_mode (client, 1, 1, 1);
    submit_datagram (payload (64, 10));
    submit_datagram (payload (64, 20));
    submit_datagram (payload (64, 30), 0);
    zlink_quic_test_datagram_mode (client, 0, 1, 1);

    wait_for_datagram_stats ([] (const zlink_quic_client_stats &stats) {
        return stats.unreliable_dropped == 2;
    });
    const auto blocked = datagram_stats ();
    TEST_ASSERT_EQUAL_UINT64 (3, blocked.unreliable_queued);
    TEST_ASSERT_EQUAL_UINT64 (0, blocked.datagram_accepted);
    TEST_ASSERT_EQUAL_UINT64 (0, blocked.udp_sent);
    expect_no_server_packet ();

    TEST_ASSERT_EQUAL_UINT64 (0, zlink_quic_test_datagram_mode (client, 0, 0, 1));
    const auto newest = payload (64, 40);
    submit_datagram (newest);
    receive_server_datagram (rid, newest, 2);
    wait_for_datagram_stats ([] (const zlink_quic_client_stats &stats) { return stats.udp_sent == 1; });
    expect_no_server_packet ();
    const auto unblocked = datagram_stats ();
    TEST_ASSERT_EQUAL_UINT64 (1, unblocked.datagram_accepted);
    TEST_ASSERT_EQUAL_UINT64 (2, unblocked.unreliable_dropped);

    zlink_quic_test_datagram_mode (client, 1, 0, 1);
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

size_t resident_bytes ()
{
    std::ifstream smaps ("/proc/self/smaps_rollup");
    for (std::string line; std::getline (smaps, line);) {
        size_t kib = 0;
        if (sscanf (line.c_str (), "Rss: %zu kB", &kib) == 1)
            return kib * 1024;
    }
    TEST_FAIL_MESSAGE ("Rss unavailable in /proc/self/smaps_rollup");
    return 0;
}

void report_rss (const char *phase_, size_t baseline_, size_t retained_wire_)
{
    const auto rss = resident_bytes ();
    printf ("receive memory %s rss=%zu delta=%lld retained_wire=%zu\n", phase_, rss,
            static_cast<long long> (rss) - static_cast<long long> (baseline_), retained_wire_);
}

void test_receive_window_rss ()
{
    constexpr size_t reliable_frames = 8;
    constexpr size_t frame_size = receive_window / reliable_frames - reliable_frame_overhead;
    constexpr size_t reliable_wire = reliable_frames * frame_size;
    constexpr size_t slots = 4096;
    const auto wire = packet_for (payload (frame_size - packet_prefix, 31));
    const auto body = payload (890, 32);
    const auto rid = connect_reliable (bind_core_listener (0, 0, frame_size + 4096));
    const auto baseline = resident_bytes ();
    report_rss ("baseline", baseline, 0);
    // The ninth admission requires the first eight frames to have been ACKed.
    for (size_t i = 0; i < reliable_frames + 1; ++i)
        send_server_frame (rid, wire);
    zlink_completion_id_t id = 0;
    TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_BACKPRESSURED, send_server_wire (rid, wire, &id));
    report_rss ("reliable-full", baseline, reliable_wire);

    const auto deadline = clock_type::now () + std::chrono::milliseconds (2 * wait_ms);
    unsigned submissions = 0;
    while (datagram_stats ().receive_drops.receive_queue_full == 0
           && clock_type::now () < deadline) {
        for (unsigned i = 0; i < 16; ++i) {
            TEST_ASSERT_EQUAL_INT (
              ZLINK_SUBMIT_OK,
              zlink_stream_send_unreliable (server, &rid, 3, 1, 1, body.data (), body.size ()));
            ++submissions;
        }
        msleep (1);
    }
    const auto drops = datagram_stats ().receive_drops.receive_queue_full;
    TEST_ASSERT_GREATER_THAN_UINT64 (0, drops);
    printf ("datagram submissions=%u receive_queue_full=%llu\n", submissions,
            static_cast<unsigned long long> (drops));
    report_rss ("both-full", baseline, reliable_wire + slots * (packet_prefix + body.size ()));

    // One poll snapshots the existing FIFO. Release returns the reliable credit.
    std::vector<zlink_quic_packet_event> queued (slots + 16);
    const auto count = zlink_quic_client_poll_packet (client, queued.data (), queued.size ());
    TEST_ASSERT_EQUAL_UINT64 (slots + reliable_frames, count);
    size_t reliable_bytes = 0, datagrams = 0;
    for (size_t i = 0; i < count; ++i) {
        auto &entry = queued[i];
        TEST_ASSERT_EQUAL_INT (ZLINK_QUIC_MESSAGE, entry.event.type);
        if (entry.info.unreliable)
            ++datagrams;
        else
            reliable_bytes += entry.event.len;
        zlink_quic_event_release (&entry.event);
    }
    TEST_ASSERT_EQUAL_UINT64 (reliable_wire, reliable_bytes);
    TEST_ASSERT_EQUAL_UINT64 (slots, datagrams);
    wait_server_writable (rid, id);
    const auto resume_deadline = clock_type::now () + std::chrono::milliseconds (wait_ms);
    bool resumed = false;
    while (!resumed && clock_type::now () < resume_deadline) {
        zlink_quic_packet_event entry;
        const auto next = zlink_quic_client_poll_packet (client, &entry, 1);
        TEST_ASSERT_TRUE (next <= 1);
        if (!next) {
            msleep (1);
            continue;
        }
        TEST_ASSERT_EQUAL_INT (ZLINK_QUIC_MESSAGE, entry.event.type);
        if (!entry.info.unreliable) {
            TEST_ASSERT_EQUAL_UINT64 (wire.size (), entry.event.len);
            TEST_ASSERT_EQUAL_MEMORY (wire.data (), entry.event.data, wire.size ());
            resumed = true;
        }
        zlink_quic_event_release (&entry.event);
    }
    TEST_ASSERT_TRUE (resumed);
    report_rss ("drained", baseline, 0);
}

void test_empty_frame_rss ()
{
    constexpr size_t batch_size = 96000; // Concatenated six-byte empty PACKETs.
    constexpr size_t frame_count = receive_window / (packet_prefix + reliable_frame_overhead);
    constexpr size_t window_bytes = frame_count * packet_prefix;
    const bytes_t batch (batch_size, 0);
    const auto rid = connect_reliable (bind_core_listener (0, 0, batch_size + 4096));
    const auto baseline = resident_bytes ();
    report_rss ("empty-baseline", baseline, 0);
    for (size_t i = 0; i < window_bytes / batch_size; ++i)
        send_server_frame (rid, batch);
    const bytes_t tail (window_bytes % batch_size, 0);
    send_server_frame (rid, tail);
    // Core cannot admit this probe until the tail has been ACKed.
    send_server_frame (rid, batch);
    zlink_completion_id_t id = 0;
    TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_BACKPRESSURED, send_server_wire (rid, batch, &id));
    // The rejected submission alone does not prove the client blocked
    // the admitted probe. Give the probe time to advance on loopback.
    msleep (50);
    report_rss ("empty-full", baseline, window_bytes);
    // Allocate the output after sampling. The polled window stays charged
    // while the application holds the events.
    std::unique_ptr<zlink_quic_packet_event[]> events (
      new zlink_quic_packet_event[frame_count + 1]);
    const auto count = zlink_quic_client_poll_packet (client, events.get (), frame_count + 1);
    TEST_ASSERT_EQUAL_UINT64 (frame_count, count);
    // The admitted probe can arrive only if poll returned credit prematurely.
    TEST_ASSERT_EQUAL_INT (0, zlink_quic_client_wait (client, wait_ms));
    for (size_t i = 0; i < count; ++i) {
        TEST_ASSERT_EQUAL_INT (ZLINK_QUIC_MESSAGE, events[i].event.type);
        TEST_ASSERT_EQUAL_UINT64 (packet_prefix, events[i].event.len);
        zlink_quic_event_release (&events[i].event);
    }
    events.reset ();
    TEST_ASSERT_EQUAL_INT (1, zlink_quic_client_wait (client, wait_ms));
    zlink_quic_packet_event resumed;
    TEST_ASSERT_EQUAL_UINT64 (1, zlink_quic_client_poll_packet (client, &resumed, 1));
    TEST_ASSERT_EQUAL_INT (ZLINK_QUIC_MESSAGE, resumed.event.type);
    TEST_ASSERT_EQUAL_UINT64 (packet_prefix, resumed.event.len);
    zlink_quic_event_release (&resumed.event);
    printf ("empty frames at window=%zu\n", count);
    wait_server_writable (rid, id);
    report_rss ("empty-drained", baseline, 0);
}

unsigned churn_batch = 1;

void test_send_poll_churn ()
{
    const auto rid = connect_reliable (bind_core_listener ());
    const auto wire = packet_for (payload (64, 59));
    const auto baseline = resident_bytes ();
    const auto started = clock_type::now ();
    std::array<zlink_quic_packet_event, 32> events;
    for (unsigned done = 0; done < 10000;) {
        const unsigned batch = std::min (churn_batch, 10000 - done);
        for (unsigned i = 0; i < batch; ++i) {
            TEST_ASSERT_EQUAL_INT (0, zlink_quic_client_send (client, wire.data (), wire.size ()));
            receive_server_packet (rid, wire);
            send_server_frame (rid, wire);
        }
        const auto deadline = clock_type::now () + std::chrono::milliseconds (wait_ms);
        size_t remaining = batch;
        do {
            const auto count = zlink_quic_client_poll_packet (client, events.data (), remaining);
            TEST_ASSERT_TRUE (count <= remaining);
            for (size_t i = 0; i < count; ++i) {
                TEST_ASSERT_EQUAL_INT (ZLINK_QUIC_MESSAGE, events[i].event.type);
                TEST_ASSERT_EQUAL_UINT64 (wire.size (), events[i].event.len);
                TEST_ASSERT_EQUAL_MEMORY (wire.data (), events[i].event.data, wire.size ());
                zlink_quic_event_release (&events[i].event);
            }
            remaining -= count;
            if (remaining)
                msleep (1);
        } while (remaining && clock_type::now () < deadline);
        TEST_ASSERT_EQUAL_UINT64 (0, remaining);
        done += batch;
    }
    const auto millis =
      std::chrono::duration_cast<std::chrono::milliseconds> (clock_type::now () - started).count ();
    printf ("churn frames=10000 poll_batch=%u elapsed_ms=%lld\n", churn_batch,
            static_cast<long long> (millis));
    report_rss ("churn", baseline, 0);
}

void test_unpolled_status_rss ()
{
    const auto port = bind_core_listener ();
    const zlink_quic_client_config config = {sizeof config, "127.0.0.1", port, nullptr,
                                             certificates.ca_cert.c_str ()};
    client = zlink_quic_client_create (&config);
    TEST_ASSERT_NOT_NULL (client);
    const auto baseline = resident_bytes ();
    const auto wire = packet_for ({});
    constexpr unsigned attempts = 100;
    for (unsigned i = 0; i < attempts; ++i) {
        token_t token = {};
        memcpy (token.data (), &i, sizeof i);
        const auto deadline = clock_type::now () + std::chrono::milliseconds (wait_ms);
        int result;
        do {
            errno = 0;
            result = zlink_quic_client_connect (client);
            if (result != 0) {
                TEST_ASSERT_EQUAL_INT (EALREADY, errno);
                msleep (1);
            }
        } while (result && clock_type::now () < deadline);
        TEST_ASSERT_EQUAL_INT (0, result);
        next_server_event (ZLINK_EVENT_ACCEPTED, true);
        const auto rid = next_server_event (ZLINK_EVENT_CONNECTION_READY, true).routing_id;
        const auto auth = packet_for (bytes_t (token.begin (), token.end ()));
        // Leave CONNECTED queued while waiting for reliable send admission.
        const auto admission_deadline = clock_type::now () + std::chrono::milliseconds (wait_ms);
        do {
            result = zlink_quic_client_send (client, auth.data (), auth.size ());
            if (result == 0)
                break;
            TEST_ASSERT_EQUAL_INT (-1, result);
            TEST_ASSERT_EQUAL_INT (ENOTCONN, errno);
            msleep (1);
        } while (clock_type::now () < admission_deadline);
        TEST_ASSERT_EQUAL_INT (0, result);
        receive_server_packet (rid, auth);
        TEST_ASSERT_EQUAL_INT (0, zlink_quic_client_send (client, wire.data (), wire.size ()));
        receive_server_packet (rid, wire);
        TEST_ASSERT_EQUAL_INT (0, zlink_quic_client_close (client));
        next_server_event (ZLINK_EVENT_DISCONNECTED, true);
    }
    report_rss ("unpolled-status", baseline, 0);
    for (unsigned i = 0; i < attempts; ++i) {
        expect_client_event (ZLINK_QUIC_CONNECTED);
        expect_client_event (ZLINK_QUIC_DISCONNECTED, ZLINK_QUIC_CLOSED_BY_APP);
    }
    zlink_quic_event event = {};
    TEST_ASSERT_EQUAL_UINT64 (0, zlink_quic_client_poll (client, &event, 1));
    printf ("reconnect attempts=%u status events=%u without polling during attempts\n", attempts,
            2 * attempts);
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
    connect_client (port, nullptr, certificates.ca_cert.c_str ());
    expect_client_event (ZLINK_QUIC_CONNECTED);
    send_test_token ();
    other_client = client;
    connect_client (port, nullptr, certificates.ca_cert.c_str ());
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
    connect_client (bind_core_listener (), "localhost", nullptr);
    next_server_event (ZLINK_EVENT_ACCEPTED);
    next_server_event (ZLINK_EVENT_CONNECTION_READY);
    expect_client_event (ZLINK_QUIC_CONNECTED);
    send_test_token ();
    zlink_quic_client_destroy (&client);
    TEST_ASSERT_NULL (client);
    next_server_event (ZLINK_EVENT_DISCONNECTED);
}

void test_wrong_ca ()
{
    // The fixture leaf is a valid PEM with a different trust identity from the issuer.
    connect_client (bind_core_listener (), "localhost", certificates.server_cert.c_str ());
    expect_client_event (ZLINK_QUIC_DISCONNECTED, ZLINK_QUIC_CERT_VERIFY_FAILED);
}

void test_wrong_name ()
{
    connect_client (bind_core_listener (), "wrong.example", certificates.ca_cert.c_str ());
    expect_client_event (ZLINK_QUIC_DISCONNECTED, ZLINK_QUIC_CERT_VERIFY_FAILED);
}

struct raw_peer_t
{
    const QUIC_BUFFER *reply = nullptr;
    std::atomic<uint64_t> received_bytes{0};
    std::atomic<bool> closed_by_peer{false};
};

raw_peer_t raw_peer;

QUIC_STATUS QUIC_API on_raw_stream (HQUIC stream_, void *context_, QUIC_STREAM_EVENT *event_)
{
    if (event_->Type == QUIC_STREAM_EVENT_SHUTDOWN_COMPLETE)
        api->StreamClose (stream_);
    if (event_->Type == QUIC_STREAM_EVENT_RECEIVE) {
        auto &peer = *static_cast<raw_peer_t *> (context_);
        peer.received_bytes += event_->RECEIVE.TotalBufferLength;
        if (peer.reply && event_->RECEIVE.AbsoluteOffset + event_->RECEIVE.TotalBufferLength
                            == packet_prefix + token_bytes
            && QUIC_FAILED (api->StreamSend (stream_, peer.reply, 1, QUIC_SEND_FLAG_FIN, nullptr)))
            api->StreamShutdown (stream_, QUIC_STREAM_SHUTDOWN_FLAG_ABORT, 0);
    }
    return QUIC_STATUS_SUCCESS;
}

QUIC_STATUS QUIC_API on_connection (HQUIC handle_, void *context_, QUIC_CONNECTION_EVENT *event_)
{
    if (event_->Type == QUIC_CONNECTION_EVENT_SHUTDOWN_COMPLETE)
        api->ConnectionClose (handle_);
    if (context_
        && (event_->Type == QUIC_CONNECTION_EVENT_SHUTDOWN_INITIATED_BY_PEER
            || (event_->Type == QUIC_CONNECTION_EVENT_SHUTDOWN_INITIATED_BY_TRANSPORT
                && event_->SHUTDOWN_INITIATED_BY_TRANSPORT.Status == QUIC_STATUS_SUCCESS)))
        static_cast<raw_peer_t *> (context_)->closed_by_peer = true;
    if (event_->Type == QUIC_CONNECTION_EVENT_PEER_STREAM_STARTED) {
        const auto stream = event_->PEER_STREAM_STARTED.Stream;
        if (!context_)
            return QUIC_STATUS_NOT_SUPPORTED;
        api->SetCallbackHandler (stream, reinterpret_cast<void *> (on_raw_stream), context_);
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

uint16_t start_raw_listener (const char *alpn_, bool datagram_, raw_peer_t *peer_ = nullptr)
{
    TEST_ASSERT_EQUAL_UINT (QUIC_STATUS_SUCCESS, MsQuicOpen2 (&api));
    const QUIC_REGISTRATION_CONFIG config = {"zlink-quic-interop", QUIC_EXECUTION_PROFILE_LOW_LATENCY};
    TEST_ASSERT_EQUAL_UINT (QUIC_STATUS_SUCCESS, api->RegistrationOpen (&config, &registration));
    QUIC_SETTINGS settings = {};
    settings.IsSet.DatagramReceiveEnabled = TRUE;
    settings.DatagramReceiveEnabled = datagram_;
    if (peer_) {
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
      registration, on_listener, peer_, &listener));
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
    static const QUIC_BUFFER reply = {sizeof data, data};
    raw_peer.reply = &reply;
    connect_client (start_raw_listener ("zlink-stream/1", true, &raw_peer), nullptr,
                    certificates.ca_cert.c_str ());
    expect_client_event (ZLINK_QUIC_CONNECTED);
    send_test_token ();
    receive_client_wire (packet_for ({}, {0xab, 0xcd}), true);
    expect_client_event (ZLINK_QUIC_DISCONNECTED, ZLINK_QUIC_PROTOCOL_ERROR);
    zlink_quic_event event;
    TEST_ASSERT_EQUAL_UINT (0, zlink_quic_client_poll (client, &event, 1));
}

void test_close_without_sending ()
{
    connect_client (start_raw_listener ("zlink-stream/1", true, &raw_peer), nullptr,
                    certificates.ca_cert.c_str ());
    expect_client_event (ZLINK_QUIC_CONNECTED);
    // Give any unsolicited STREAM data time to arrive before shutdown can discard it.
    const auto observation_end =
      clock_type::now () + std::chrono::milliseconds (silent_stream_observation_ms);
    while (!raw_peer.received_bytes && clock_type::now () < observation_end)
        msleep (1);
    TEST_ASSERT_EQUAL_INT (0, zlink_quic_client_close (client));
    expect_client_event (ZLINK_QUIC_DISCONNECTED, ZLINK_QUIC_CLOSED_BY_APP);

    const auto deadline = clock_type::now () + std::chrono::milliseconds (wait_ms);
    while (!raw_peer.closed_by_peer && clock_type::now () < deadline)
        msleep (1);
    TEST_ASSERT_TRUE (raw_peer.closed_by_peer.load ());
    TEST_ASSERT_EQUAL_UINT64 (0, raw_peer.received_bytes.load ());
}

void test_wrong_alpn ()
{
    connect_client (start_raw_listener ("different-protocol", true), nullptr,
                    certificates.ca_cert.c_str ());
    expect_client_event (ZLINK_QUIC_DISCONNECTED, ZLINK_QUIC_ALPN_MISMATCH);
}

void test_no_datagram ()
{
    connect_client (start_raw_listener ("zlink-stream/1", false), nullptr,
                    certificates.ca_cert.c_str ());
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
    connect_client (ntohs (address.sin_port), nullptr, certificates.ca_cert.c_str ());
    // Linux delivers loopback ICMP port unreachable to the connected UDP socket.
    expect_client_event (ZLINK_QUIC_DISCONNECTED, ZLINK_QUIC_NETWORK_ERROR);
}
}

void setUp ()
{
    certificates = make_tls_test_files ();
    raw_peer.reply = nullptr;
    raw_peer.received_bytes = 0;
    raw_peer.closed_by_peer = false;
}

void tearDown ()
{
#ifdef ZLINK_QUIC_CLIENT_INTEROP_TEST
    block_next_udp_to = 0;
    block_every_udp_to = 0;
    if (ack_gate)
        ack_gate->block = false;
#endif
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
#ifdef ZLINK_QUIC_CLIENT_INTEROP_TEST
    ack_gate.reset ();
#endif
}

int main (int argc, char **argv)
{
    setup_test_environment ();
    UNITY_BEGIN ();
#ifdef ZLINK_QUIC_CLIENT_INTEROP_TEST
    if (argc == 2 && strcmp (argv[1], "--congestion") == 0) {
        RUN_TEST (observe_real_congestion);
        return UNITY_END ();
    }
    if (argc == 2 && strcmp (argv[1], "--closing-period") == 0) {
        RUN_TEST (test_destroy_ends_closing_period);
        RUN_TEST (test_destroy_sends_blocked_close_packet);
        return UNITY_END ();
    }
#endif
    if (argc == 2) {
        if (strcmp (argv[1], "--rss") == 0) {
            RUN_TEST (test_receive_window_rss);
            RUN_TEST (test_empty_frame_rss);
        } else if (strcmp (argv[1], "--empty-rss") == 0)
            RUN_TEST (test_empty_frame_rss);
        else if (strcmp (argv[1], "--status-rss") == 0)
            RUN_TEST (test_unpolled_status_rss);
        else if (strcmp (argv[1], "--churn") == 0 || strcmp (argv[1], "--churn-batch") == 0) {
            churn_batch = strcmp (argv[1], "--churn-batch") == 0 ? 32 : 1;
            RUN_TEST (test_send_poll_churn);
        } else
            return 2;
        return UNITY_END ();
    }
    if (argc != 1)
        return 2;
    RUN_TEST (test_first_packet);
    RUN_TEST (test_close_without_sending);
    RUN_TEST (test_reliable_echo);
    RUN_TEST (test_datagram_echo);
#ifdef ZLINK_QUIC_CLIENT_INTEROP_TEST
    RUN_TEST (test_datagram_replacement);
    RUN_TEST (test_datagram_blocked);
    RUN_TEST (test_datagram_udp_eagain);
    RUN_TEST (test_destroy_ends_closing_period);
    RUN_TEST (test_destroy_sends_blocked_close_packet);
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
