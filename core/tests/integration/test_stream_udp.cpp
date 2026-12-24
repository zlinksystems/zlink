/* SPDX-License-Identifier: MPL-2.0 */

#include <zlink.h>
#include <zlink_udp_client.h>
#include <zlink_udp_issuer.h>
#include <unity.h>

#include "netcode.h"

#include <boost/asio.hpp>
#include <array>
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <ctime>
#include <memory>
#include <string>
#include <thread>
#include <vector>

void setUp () {}
void tearDown () {}

namespace
{
using boost::asio::ip::udp;
using clock_type = std::chrono::steady_clock;
constexpr uint64_t protocol_id = 0x6533;
using key_t = std::array<uint8_t, ZLINK_UDP_TOKEN_KEY_BYTES>;
const key_t current_key = {1};
const key_t previous_key = {2};
const key_t wrong_key = {3};

class loss_link_t
{
  public:
    loss_link_t () : _socket (_io, udp::endpoint (
      boost::asio::ip::address_v4::loopback (), 0))
    {
        _socket.non_blocking (true);
    }

    std::string endpoint () const
    {
        return "127.0.0.1:" + std::to_string (_socket.local_endpoint ().port ());
    }

    void connect_to (const std::string &endpoint_)
    {
        _server = udp::endpoint (boost::asio::ip::address_v4::loopback (),
                                  std::stoi (endpoint_.substr (endpoint_.find_last_of (':') + 1)));
    }

    void pump ()
    {
        for (;;) {
            udp::endpoint from;
            boost::system::error_code error;
            const auto bytes = _socket.receive_from (
              boost::asio::buffer (_buffer), from, 0, error);
            if (error == boost::asio::error::would_block)
                return;
            // Windows reports the ICMP error of an earlier send here. No datagram was received.
            if (error == boost::asio::error::connection_reset)
                continue;
            TEST_ASSERT_FALSE_MESSAGE (error, error.message ().c_str ());
            const bool from_client = from != _server;
            if (from_client)
                _client = from;
            ++_packets;
            if (!from_client && drop_large_server_datagram && bytes > 800) {
                drop_large_server_datagram = false;
                ++forced_drops;
                continue;
            }
            if (_packets % 20 == 0) {
                ++dropped;
                continue;
            }
            _socket.send_to (boost::asio::buffer (_buffer.data (), bytes),
                              from_client ? _server : _client, 0, error);
            TEST_ASSERT_FALSE_MESSAGE (error, error.message ().c_str ());
        }
    }

    size_t dropped = 0;
    size_t forced_drops = 0;
    bool drop_large_server_datagram = false;

  private:
    boost::asio::io_context _io;
    udp::socket _socket;
    udp::endpoint _server;
    udp::endpoint _client;
    std::array<uint8_t, 2048> _buffer;
    size_t _packets = 0;
};

void set_failpoint (const char *name_, bool enabled_)
{
#if defined _WIN32
    TEST_ASSERT_EQUAL_INT (0, _putenv_s (name_, enabled_ ? "1" : ""));
#else
    TEST_ASSERT_EQUAL_INT (0, enabled_ ? setenv (name_, "1", 1) : unsetenv (name_));
#endif
}

struct fixture_t
{
    explicit fixture_t (loss_link_t *loss_ = nullptr,
                        const char *failpoint_ = nullptr, int linger_ = 0) :
        ctx (zlink_ctx_new ()), stream (zlink_socket (ctx, ZLINK_SOCKET_STREAM)),
        loss (loss_)
    {
        TEST_ASSERT_NOT_NULL (ctx);
        TEST_ASSERT_NOT_NULL (stream);
        TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, zlink_set_option (
          stream, ZLINK_OPT_LINGER, &linger_, sizeof linger_));
        set_mode (ZLINK_STREAM_RECV_MODE_RAW);
        TEST_ASSERT_EQUAL_INT (ZLINK_BIND_NOT_SUPPORTED,
                               zlink_bind (stream, "udp://127.0.0.1:*"));
        set_mode (ZLINK_STREAM_RECV_MODE_PACKET);
        TEST_ASSERT_EQUAL_INT (ZLINK_BIND_INVALID_ARGUMENT,
                               zlink_bind (stream, "udp://127.0.0.1:*"));

        TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_INVALID_ARGUMENT, zlink_set_stream_option (
          stream, ZLINK_STREAM_OPT_UDP_PRIVATE_KEY, current_key.data (), current_key.size () - 1));
        TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, zlink_set_stream_option (
          stream, ZLINK_STREAM_OPT_UDP_PRIVATE_KEY, current_key.data (), current_key.size ()));
        TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, zlink_set_stream_option (
          stream, ZLINK_STREAM_OPT_UDP_PREVIOUS_PRIVATE_KEY, previous_key.data (), previous_key.size ()));
        TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, zlink_set_stream_option (
          stream, ZLINK_STREAM_OPT_UDP_PROTOCOL_ID, &protocol_id, sizeof protocol_id));
        if (loss) {
            const std::string address = loss->endpoint ();
            TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, zlink_set_stream_option (
              stream, ZLINK_STREAM_OPT_UDP_PUBLIC_ADDRESS, address.data (), address.size ()));
        }

        key_t output = {};
        size_t size = output.size ();
        TEST_ASSERT_NOT_EQUAL (ZLINK_CONFIG_OK, zlink_get_stream_option (
          stream, ZLINK_STREAM_OPT_UDP_PRIVATE_KEY, output.data (), &size));
        size = sizeof max_unreliable;
        TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, zlink_get_stream_option (
          stream, ZLINK_STREAM_OPT_UDP_MAX_UNRELIABLE_BODY, &max_unreliable, &size));
        TEST_ASSERT_EQUAL_UINT32 (890, max_unreliable);

        zlink_socket_monitor_open_options_t options = {};
        options.events = ZLINK_EVENT_ACCEPTED | ZLINK_EVENT_CONNECTION_READY
                         | ZLINK_EVENT_DISCONNECTED | ZLINK_EVENT_HANDSHAKE_FAILED_AUTH;
        monitor = zlink_socket_monitor_open (stream, &options);
        TEST_ASSERT_NOT_NULL (monitor);
        if (failpoint_)
            set_failpoint (failpoint_, true);
        const auto bound = zlink_bind (stream, "udp://127.0.0.1:*");
        if (failpoint_)
            set_failpoint (failpoint_, false);
        TEST_ASSERT_EQUAL_INT (ZLINK_BIND_OK, bound);
        char actual[256] = {};
        size = sizeof actual;
        TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, zlink_get_option (
          stream, ZLINK_OPT_LAST_ENDPOINT, actual, &size));
        endpoint = actual;
        if (loss)
            loss->connect_to (endpoint);
    }

    ~fixture_t ()
    {
        TEST_ASSERT_EQUAL_INT (ZLINK_CLOSE_OK, zlink_monitor_close (&monitor));
        TEST_ASSERT_EQUAL_INT (ZLINK_CLOSE_OK, zlink_close (stream));
        TEST_ASSERT_EQUAL_INT (ZLINK_CLOSE_OK, zlink_ctx_term (ctx));
    }

    void set_mode (zlink_stream_recv_mode_t mode_)
    {
        TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, zlink_set_stream_option (
          stream, ZLINK_STREAM_OPT_RECV_MODE, &mode_, sizeof mode_));
    }

    std::array<uint8_t, ZLINK_UDP_CONNECT_TOKEN_BYTES> token (
      uint64_t id_, const key_t &key_, int issued_offset_ = 0) const
    {
        const std::string address = loss ? loss->endpoint () : endpoint.substr (6);
        const char *addresses[] = {address.c_str ()};
        std::array<uint8_t, 10> authenticated_data{};
        const uint64_t issued_at = std::time (nullptr) + issued_offset_;
        for (size_t i = 0; i < 8; ++i)
            authenticated_data[i] = static_cast<uint8_t> (issued_at >> (8 * i));
        std::array<uint8_t, ZLINK_UDP_CONNECT_TOKEN_BYTES> encoded{};
        size_t length = 0;
        TEST_ASSERT_EQUAL_INT (ZLINK_UDP_ISSUE_OK, zlink_udp_issue_connect_token (
          protocol_id, id_, addresses, 1, authenticated_data.data (),
          authenticated_data.size (), 30, key_.data (), key_.size (),
          encoded.data (), encoded.size (), &length));
        TEST_ASSERT_EQUAL_UINT (encoded.size (), length);
        return encoded;
    }

    zlink_recv_result_t receive (zlink_msg_t *header_, zlink_msg_t *body_,
                                  const zlink_routing_id_t **rid_ = nullptr)
    {
        return zlink_stream_recv_packet (stream, rid_, header_, body_, ZLINK_RECV_FLAGS_DONTWAIT);
    }

    void await_client_connected (zlink_udp_client *client_)
    {
        while_until (client_, [&] {
            zlink_udp_event event;
            while (zlink_udp_client_poll (client_, &event, 1)) {
                const auto type = event.type;
                zlink_udp_event_release (&event);
                if (type == ZLINK_UDP_CONNECTED)
                    return true;
                TEST_ASSERT_NOT_EQUAL (ZLINK_UDP_DISCONNECTED, type);
            }
            return false;
        });
    }

    zlink_monitor_event_t event (zlink_udp_client *client_, uint64_t wanted_)
    {
        zlink_monitor_event_t event = {};
        while_until (client_, [&] {
            while (zlink_socket_monitor_recv (monitor, &event, ZLINK_RECV_FLAGS_DONTWAIT)
                   == ZLINK_RECV_OK) {
                if (event.event == wanted_)
                    return true;
            }
            return false;
        });
        return event;
    }

    template<class Predicate>
    void while_until (zlink_udp_client *client_, Predicate done_)
    {
        const auto end = clock_type::now () + std::chrono::seconds (8);
        do {
            if (client_) {
                TEST_ASSERT_EQUAL_INT (0, zlink_udp_client_update_now (client_));
            }
            if (loss)
                loss->pump ();
            if (done_ ())
                return;
            std::this_thread::sleep_for (std::chrono::milliseconds (1));
        } while (clock_type::now () < end);
        TEST_FAIL_MESSAGE ("timed out waiting for UDP STREAM progress");
    }

    void *const ctx;
    void *const stream;
    void *monitor = nullptr;
    std::string endpoint;
    loss_link_t *const loss;
    uint32_t max_unreliable = 0;
};

using client_t = std::unique_ptr<zlink_udp_client, decltype (&zlink_udp_client_destroy)>;

client_t connect (uint64_t id_,
                  const std::array<uint8_t, ZLINK_UDP_CONNECT_TOKEN_BYTES> &token_)
{
    client_t client (zlink_udp_client_create (protocol_id, id_), zlink_udp_client_destroy);
    TEST_ASSERT_NOT_NULL (client.get ());
    TEST_ASSERT_EQUAL_INT (0, zlink_udp_client_connect (client.get (), token_.data (), token_.size ()));
    return client;
}

std::vector<uint8_t> make_frame (size_t size_, uint8_t value_)
{
    std::vector<uint8_t> frame (6 + 1 + size_, value_);
    frame[0] = 0;
    frame[1] = 1;
    for (int i = 0; i < 4; ++i)
        frame[2 + i] = static_cast<uint8_t> (size_ >> (24 - 8 * i));
    frame[6] = 'H';
    return frame;
}

void send_reliable (fixture_t &fixture_, const zlink_routing_id_t &rid_,
                    const std::vector<uint8_t> &bytes_)
{
    zlink_msg_t packet;
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, zlink_msg_init_size (&packet, bytes_.size ()));
    memcpy (zlink_msg_data (&packet), bytes_.data (), bytes_.size ());
    TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_OK, zlink_send_rid (
      fixture_.stream, &rid_, &packet, 1, ZLINK_SEND_FLAGS_DONTWAIT, nullptr, nullptr));
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, zlink_msg_close (&packet));
}

void test_udp_reliable (loss_link_t *loss_)
{
    fixture_t fixture (loss_);
    const auto token = fixture.token (1, previous_key);
    auto client = connect (1, token);
    const auto ready = fixture.event (client.get (), ZLINK_EVENT_CONNECTION_READY);
    fixture.await_client_connected (client.get ());
    TEST_ASSERT_EQUAL_UINT (4, ready.routing_id.size);

    zlink_msg_t oversized;
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, zlink_msg_init_size (&oversized, 65537));
    TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_INVALID_ARGUMENT, zlink_send_rid (
      fixture.stream, &ready.routing_id, &oversized, 1,
      ZLINK_SEND_FLAGS_DONTWAIT, nullptr, nullptr));
    TEST_ASSERT_EQUAL_INT (EMSGSIZE, errno);
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, zlink_msg_close (&oversized));

    const std::array<std::vector<uint8_t>, 2> frames = {
      make_frame (17, 1), make_frame (65536 - 7, 2)};
    for (const auto &frame : frames)
        TEST_ASSERT_EQUAL_INT (0, zlink_udp_client_send (
          client.get (), frame.data (), frame.size ()));

    zlink_msg_t header, body;
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, zlink_msg_init (&header));
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, zlink_msg_init (&body));
    for (const auto &frame : frames) {
        const zlink_routing_id_t *rid = nullptr;
        fixture.while_until (client.get (), [&] {
            const auto result = fixture.receive (&header, &body, &rid);
            if (result == ZLINK_RECV_NO_DATA)
                return false;
            TEST_ASSERT_EQUAL_INT (ZLINK_RECV_OK, result);
            return true;
        });

        TEST_ASSERT_EQUAL_UINT (ready.routing_id.size, rid->size);
        TEST_ASSERT_EQUAL_MEMORY (ready.routing_id.data, rid->data, rid->size);
        TEST_ASSERT_EQUAL_UINT (1, zlink_msg_size (&header));
        TEST_ASSERT_EQUAL_MEMORY (frame.data () + 6, zlink_msg_data (&header), 1);
        TEST_ASSERT_EQUAL_UINT (frame.size () - 7, zlink_msg_size (&body));
        TEST_ASSERT_EQUAL_MEMORY (frame.data () + 7, zlink_msg_data (&body), frame.size () - 7);
        zlink_stream_udp_message_info_t info = {};
        info.size = sizeof info;
        TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, zlink_stream_get_udp_message_info (&header, &info));
        TEST_ASSERT_EQUAL_UINT (0, info.unreliable);
        TEST_ASSERT_EQUAL_UINT (0, info.channel);
        TEST_ASSERT_EQUAL_UINT (0, info.binding_generation);
        TEST_ASSERT_EQUAL_UINT32 (0, info.sequence);
        TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, zlink_msg_close (&header));
        TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, zlink_msg_close (&body));
        TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, zlink_msg_init (&header));
        TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, zlink_msg_init (&body));
        send_reliable (fixture, ready.routing_id, frame);
    }
    size_t received = 0;
    fixture.while_until (client.get (), [&] {
        zlink_udp_event event;
        while (zlink_udp_client_poll (client.get (), &event, 1)) {
            if (event.type == ZLINK_UDP_MESSAGE) {
                TEST_ASSERT_LESS_THAN (frames.size (), received);
                TEST_ASSERT_EQUAL_INT (0, event.channel);
                TEST_ASSERT_EQUAL_UINT (frames[received].size (), event.len);
                TEST_ASSERT_EQUAL_MEMORY (frames[received].data (), event.data, event.len);
                ++received;
            }
            zlink_udp_event_release (&event);
        }
        return received == frames.size ();
    });
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, zlink_msg_close (&header));
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, zlink_msg_close (&body));

    client.reset ();
    const auto disconnected = fixture.event (nullptr, ZLINK_EVENT_DISCONNECTED);
    TEST_ASSERT_EQUAL_UINT (ready.routing_id.size, disconnected.routing_id.size);
    TEST_ASSERT_EQUAL_MEMORY (ready.routing_id.data, disconnected.routing_id.data,
                              ready.routing_id.size);
    const uint8_t body_byte = 1;
    TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_NOT_CONNECTED, zlink_stream_send_unreliable (
      fixture.stream, &ready.routing_id, 7, 0, 1, &body_byte, 1));
    TEST_ASSERT_EQUAL_INT (ENOTCONN, errno);
}

void test_reliable_frames_and_disconnect ()
{
    test_udp_reliable (nullptr);
}

void test_disconnect_drains_accepted_frames ()
{
    fixture_t fixture (nullptr, nullptr, 5000);
    auto client = connect (1, fixture.token (1, current_key));
    const auto ready = fixture.event (client.get (), ZLINK_EVENT_CONNECTION_READY);
    fixture.await_client_connected (client.get ());

    const auto frame = make_frame (65536 - 7, 0x55);
    send_reliable (fixture, ready.routing_id, frame);
    TEST_ASSERT_EQUAL_INT (ZLINK_CONNECT_OK,
                           zlink_disconnect_rid (fixture.stream, &ready.routing_id));

    bool received = false;
    bool disconnected = false;
    fixture.while_until (client.get (), [&] {
        zlink_udp_event event;
        while (zlink_udp_client_poll (client.get (), &event, 1)) {
            if (event.type == ZLINK_UDP_MESSAGE) {
                TEST_ASSERT_FALSE (received);
                TEST_ASSERT_EQUAL_INT (0, event.channel);
                TEST_ASSERT_EQUAL_UINT (frame.size (), event.len);
                TEST_ASSERT_EQUAL_MEMORY (frame.data (), event.data, frame.size ());
                received = true;
            } else if (event.type == ZLINK_UDP_DISCONNECTED) {
                TEST_ASSERT_TRUE (received);
                disconnected = true;
            }
            zlink_udp_event_release (&event);
        }
        return disconnected;
    });
    const auto closed = fixture.event (nullptr, ZLINK_EVENT_DISCONNECTED);
    TEST_ASSERT_EQUAL_UINT64 (ready.connection_id, closed.connection_id);
}

void test_reliable_frames_under_five_percent_loss ()
{
    loss_link_t loss;
    test_udp_reliable (&loss);
    TEST_ASSERT_GREATER_THAN (0, loss.dropped);
    std::printf ("5%% UDP loss link dropped %zu datagrams\n", loss.dropped);
}

void test_unbind_closes_peer_and_releases_port ()
{
    fixture_t fixture;
    auto client = connect (1, fixture.token (1, current_key));
    const auto ready = fixture.event (client.get (), ZLINK_EVENT_CONNECTION_READY);
    fixture.await_client_connected (client.get ());
    TEST_ASSERT_EQUAL_INT (ZLINK_CONNECT_OK,
                           zlink_unbind (fixture.stream, fixture.endpoint.c_str ()));
    TEST_ASSERT_EQUAL_INT (ZLINK_BIND_OK,
                           zlink_bind (fixture.stream, fixture.endpoint.c_str ()));

    const auto disconnected = fixture.event (client.get (), ZLINK_EVENT_DISCONNECTED);
    TEST_ASSERT_EQUAL_UINT (ready.routing_id.size, disconnected.routing_id.size);
    TEST_ASSERT_EQUAL_MEMORY (ready.routing_id.data, disconnected.routing_id.data,
                              ready.routing_id.size);
    const uint8_t body_byte = 1;
    TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_NOT_CONNECTED, zlink_stream_send_unreliable (
      fixture.stream, &ready.routing_id, 7, 0, 1, &body_byte, 1));
    TEST_ASSERT_EQUAL_INT (ENOTCONN, errno);
}

void test_token_reject_and_replay ()
{
    fixture_t fixture;
    auto client = connect (1, fixture.token (1, wrong_key));
    auto auth = fixture.event (client.get (), ZLINK_EVENT_HANDSHAKE_FAILED_AUTH);
    TEST_ASSERT_EQUAL_UINT (0, auth.routing_id.size);
    client.reset ();

    client = connect (2, fixture.token (2, current_key, -20));
    auth = fixture.event (client.get (), ZLINK_EVENT_HANDSHAKE_FAILED_AUTH);
    TEST_ASSERT_EQUAL_UINT (0, auth.routing_id.size);
    client.reset ();

    const auto token = fixture.token (3, current_key);
    client = connect (3, token);
    fixture.event (client.get (), ZLINK_EVENT_CONNECTION_READY);
    client.reset ();
    fixture.event (nullptr, ZLINK_EVENT_DISCONNECTED);
    client = connect (3, token);
    fixture.event (client.get (), ZLINK_EVENT_HANDSHAKE_FAILED_AUTH);
}

// Build a token whose observed lifetime (expiry minus the signed issue time) is exact.
std::array<uint8_t, ZLINK_UDP_CONNECT_TOKEN_BYTES> observed_lifetime_token (
  const fixture_t &fixture_, uint64_t id_, int lifetime_)
{
    std::array<uint8_t, NETCODE_USER_DATA_BYTES> claims{};
    std::array<uint8_t, ZLINK_UDP_CONNECT_TOKEN_BYTES> token{};
    const std::string address = fixture_.endpoint.substr (6);
    const char *addresses[] = {address.c_str ()};
    std::time_t issued;
    do {
        issued = std::time (nullptr);
        for (size_t i = 0; i < 8; ++i)
            claims[i] = static_cast<uint8_t> (static_cast<uint64_t> (issued) >> (8 * i));
        TEST_ASSERT_EQUAL_INT (NETCODE_OK, netcode_generate_connect_token (
          1, addresses, addresses, lifetime_, 10, id_, protocol_id,
          current_key.data (), claims.data (), token.data ()));
    } while (std::time (nullptr) != issued);
    return token;
}

void test_token_lifetime_limit ()
{
    fixture_t fixture;
    // Fixed 60 s maximum plus one second of clock difference (02-udp-transport.md:97,112).
    auto client = connect (1, observed_lifetime_token (fixture, 1, 61));
    fixture.await_client_connected (client.get ());
    fixture.event (client.get (), ZLINK_EVENT_CONNECTION_READY);
    client.reset ();
    fixture.event (nullptr, ZLINK_EVENT_DISCONNECTED);

    client = connect (2, observed_lifetime_token (fixture, 2, 62));
    const auto rejected = fixture.event (client.get (), ZLINK_EVENT_HANDSHAKE_FAILED_AUTH);
    TEST_ASSERT_EQUAL_UINT (0, rejected.routing_id.size);
}

void test_auth_rejection_events_are_bounded ()
{
    fixture_t fixture;
    std::vector<client_t> clients;
    for (uint64_t id = 1; id <= 12; ++id) {
        clients.push_back (connect (id, fixture.token (id, wrong_key)));
        TEST_ASSERT_EQUAL_INT (0, zlink_udp_client_update_now (clients.back ().get ()));
    }

    // One listener thread handles datagrams in arrival order and emits every
    // rejection before it can admit a client that asked later.
    auto accepted = connect (13, fixture.token (13, current_key));
    size_t auth_events = 0;
    fixture.while_until (accepted.get (), [&] {
        zlink_monitor_event_t event = {};
        while (zlink_socket_monitor_recv (fixture.monitor, &event, ZLINK_RECV_FLAGS_DONTWAIT)
               == ZLINK_RECV_OK) {
            if (event.event == ZLINK_EVENT_CONNECTION_READY && event.value > 0)
                return true;
            if (event.event == ZLINK_EVENT_ACCEPTED)
                continue;
            TEST_ASSERT_EQUAL_UINT (ZLINK_EVENT_HANDSHAKE_FAILED_AUTH, event.event);
            TEST_ASSERT_EQUAL_UINT (0, event.routing_id.size);
            ++auth_events;
        }
        return false;
    });
    TEST_ASSERT_EQUAL_UINT (8, auth_events);

    // A later window can emit a new rejection.
    std::this_thread::sleep_for (std::chrono::seconds (1));
    auto client = connect (14, fixture.token (14, wrong_key));
    fixture.event (client.get (), ZLINK_EVENT_HANDSHAKE_FAILED_AUTH);
}

#if defined ZLINK_UDP_FAULT_TESTS
void test_udp_inbound_allocation_failure_is_peer_local ()
{
    fixture_t fixture (nullptr, "ZLINK_TEST_UDP_FAIL_INBOUND_ALLOCATION");
    auto affected = connect (1, fixture.token (1, current_key));
    const auto affected_ready = fixture.event (affected.get (), ZLINK_EVENT_CONNECTION_READY);
    fixture.await_client_connected (affected.get ());

    auto healthy = connect (2, fixture.token (2, current_key));
    const auto healthy_ready = fixture.event (healthy.get (), ZLINK_EVENT_CONNECTION_READY);
    fixture.await_client_connected (healthy.get ());

    const uint8_t body[] = {'H', 'B'};
    TEST_ASSERT_EQUAL_INT (ZLINK_UDP_SUBMIT_OK, zlink_udp_client_send_unreliable (
      affected.get (), 1, 0, 1, body, sizeof body));
    const auto disconnected = fixture.event (affected.get (), ZLINK_EVENT_DISCONNECTED);
    TEST_ASSERT_EQUAL_UINT64 (affected_ready.connection_id, disconnected.connection_id);

    const auto frame = make_frame (17, 0x55);
    send_reliable (fixture, healthy_ready.routing_id, frame);
    fixture.while_until (healthy.get (), [&] {
        zlink_udp_event event;
        while (zlink_udp_client_poll (healthy.get (), &event, 1)) {
            const bool received = event.type == ZLINK_UDP_MESSAGE;
            if (received) {
                TEST_ASSERT_EQUAL_UINT (frame.size (), event.len);
                TEST_ASSERT_EQUAL_MEMORY (frame.data (), event.data, event.len);
            }
            zlink_udp_event_release (&event);
            if (received)
                return true;
        }
        return false;
    });
}

void test_disconnect_before_udp_engine_attach ()
{
    fixture_t fixture (nullptr, "ZLINK_TEST_UDP_DISCONNECT_BEFORE_ATTACH");
    auto interrupted = connect (1, fixture.token (1, current_key));
    const auto accepted = fixture.event (interrupted.get (), ZLINK_EVENT_ACCEPTED);
    TEST_ASSERT_NOT_EQUAL (0, accepted.connection_id);
    const auto disconnected = fixture.event (interrupted.get (), ZLINK_EVENT_DISCONNECTED);
    TEST_ASSERT_EQUAL_UINT64 (accepted.connection_id, disconnected.connection_id);
    TEST_ASSERT_EQUAL_UINT (0, disconnected.routing_id.size);

    auto next = connect (2, fixture.token (2, current_key));
    fixture.await_client_connected (next.get ());
    fixture.while_until (next.get (), [&] {
        zlink_monitor_event_t event = {};
        while (zlink_socket_monitor_recv (fixture.monitor, &event, ZLINK_RECV_FLAGS_DONTWAIT)
               == ZLINK_RECV_OK) {
            if (event.event == ZLINK_EVENT_CONNECTION_READY && event.value > 0) {
                TEST_ASSERT_NOT_EQUAL (accepted.connection_id, event.connection_id);
                TEST_ASSERT_NOT_EQUAL (0, event.routing_id.size);
                return true;
            }
        }
        return false;
    });
}

#endif

void test_unreliable_packet_overflow_is_deferred ()
{
    fixture_t fixture;
    auto client = connect (1, fixture.token (1, current_key));
    const auto ready = fixture.event (client.get (), ZLINK_EVENT_CONNECTION_READY);
    fixture.await_client_connected (client.get ());

    constexpr size_t channels = 32;
    std::vector<uint8_t> snapshot (fixture.max_unreliable, 0);
    for (size_t channel = 0; channel < channels; ++channel) {
        snapshot.front () = static_cast<uint8_t> (channel);
        TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_OK, zlink_stream_send_unreliable (
          fixture.stream, &ready.routing_id, snapshot.front (), 0, 1,
          snapshot.data (), snapshot.size ()));
    }
    const auto reliable = make_frame (12000, 0x42);
    send_reliable (fixture, ready.routing_id, reliable);

    std::array<bool, channels> received{};
    auto expected_snapshot = make_frame (snapshot.size () - 1, 0);
    const size_t header_offset = expected_snapshot.size () - snapshot.size ();
    size_t snapshots = 0;
    bool reliable_received = false;
    fixture.while_until (client.get (), [&] {
        zlink_udp_packet_event packet;
        while (zlink_udp_client_poll_packet (client.get (), &packet, 1)) {
            auto &event = packet.event;
            if (event.type == ZLINK_UDP_MESSAGE && packet.info.unreliable) {
                TEST_ASSERT_EQUAL_INT (1, event.channel);
                const uint8_t channel = packet.info.channel;
                TEST_ASSERT_LESS_THAN_UINT (channels, channel);
                TEST_ASSERT_FALSE (received[channel]);
                expected_snapshot[header_offset] = channel;
                TEST_ASSERT_EQUAL_UINT (expected_snapshot.size (), event.len);
                TEST_ASSERT_EQUAL_MEMORY (expected_snapshot.data (), event.data, event.len);
                received[channel] = true;
                ++snapshots;
            } else if (event.type == ZLINK_UDP_MESSAGE) {
                TEST_ASSERT_EQUAL_INT (0, event.channel);
                TEST_ASSERT_EQUAL_UINT (reliable.size (), event.len);
                TEST_ASSERT_EQUAL_MEMORY (reliable.data (), event.data, event.len);
                reliable_received = true;
            }
            zlink_udp_event_release (&event);
        }
        return snapshots == channels && reliable_received;
    });
}

void test_unreliable_loss_does_not_block_reliable ()
{
    loss_link_t loss;
    fixture_t fixture (&loss);
    auto client = connect (1, fixture.token (1, current_key));
    const auto ready = fixture.event (client.get (), ZLINK_EVENT_CONNECTION_READY);
    fixture.await_client_connected (client.get ());

    const std::vector<uint8_t> snapshot (fixture.max_unreliable, 0x66);
    loss.drop_large_server_datagram = true;
    TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_OK, zlink_stream_send_unreliable (
      fixture.stream, &ready.routing_id, 7, 0, 1, snapshot.data (), snapshot.size ()));
    fixture.while_until (client.get (), [&] { return loss.forced_drops != 0; });

    const auto reliable = make_frame (17, 0x77);
    send_reliable (fixture, ready.routing_id, reliable);
    bool received = false;
    const auto observe_until = clock_type::now () + std::chrono::milliseconds (350);
    fixture.while_until (client.get (), [&] {
        zlink_udp_event event;
        while (zlink_udp_client_poll (client.get (), &event, 1)) {
            if (event.type == ZLINK_UDP_MESSAGE) {
                TEST_ASSERT_EQUAL_INT (0, event.channel);
                TEST_ASSERT_EQUAL_UINT (reliable.size (), event.len);
                TEST_ASSERT_EQUAL_MEMORY (reliable.data (), event.data, event.len);
                received = true;
            }
            zlink_udp_event_release (&event);
        }
        return received && clock_type::now () >= observe_until;
    });
}

void test_unreliable_channels ()
{
    fixture_t fixture;
    auto client = connect (1, fixture.token (1, current_key));
    const auto ready = fixture.event (client.get (), ZLINK_EVENT_CONNECTION_READY);
    fixture.await_client_connected (client.get ());
    const std::vector<uint8_t> too_large (fixture.max_unreliable + 1, 1);
    TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_INVALID_ARGUMENT, zlink_stream_send_unreliable (
      fixture.stream, &ready.routing_id, 7, 0, 1, too_large.data (), too_large.size ()));
    TEST_ASSERT_EQUAL_INT (EMSGSIZE, errno);
    const uint8_t first[] = {'H', 1};
    const uint8_t latest[] = {'H', 2};
    const uint8_t independent[] = {'H', 3};
    TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_INVALID_ARGUMENT, zlink_stream_send_unreliable (
      fixture.stream, &ready.routing_id, 7, 0, 3, first, sizeof first));
    TEST_ASSERT_EQUAL_INT (EINVAL, errno);
    TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_INVALID_ARGUMENT, zlink_stream_send_unreliable (
      fixture.stream, &ready.routing_id, 7, 0, 1, nullptr, sizeof first));
    TEST_ASSERT_EQUAL_INT (EINVAL, errno);
    TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_INVALID_ARGUMENT, zlink_stream_send_unreliable (
      fixture.stream, &ready.routing_id, 7, 0, 1, first, 0));
    TEST_ASSERT_EQUAL_INT (EINVAL, errno);
    TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_INVALID_ARGUMENT, zlink_stream_send_unreliable (
      fixture.stream, &ready.routing_id, 7, 0, 0, first, sizeof first));
    TEST_ASSERT_EQUAL_INT (EINVAL, errno);
    TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_INVALID_HANDLE, zlink_stream_send_unreliable (
      nullptr, &ready.routing_id, 7, 0, 1, first, sizeof first));
    TEST_ASSERT_EQUAL_INT (EFAULT, errno);
    TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_OK, zlink_stream_send_unreliable (
      fixture.stream, &ready.routing_id, 7, 0, 1, first, sizeof first));
    TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_OK, zlink_stream_send_unreliable (
      fixture.stream, &ready.routing_id, 7, 0, 1, latest, sizeof latest));
    TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_OK, zlink_stream_send_unreliable (
      fixture.stream, &ready.routing_id, 8, 0, 1, independent, sizeof independent));

    const auto first_packet = make_frame (1, first[1]);
    const auto latest_packet = make_frame (1, latest[1]);
    const auto independent_packet = make_frame (1, independent[1]);
    bool latest_received = false;
    bool independent_received = false;
    fixture.while_until (client.get (), [&] {
        zlink_udp_packet_event packet;
        while (zlink_udp_client_poll_packet (client.get (), &packet, 1)) {
            auto &event = packet.event;
            if (event.type == ZLINK_UDP_MESSAGE) {
                TEST_ASSERT_EQUAL_INT (1, event.channel);
                TEST_ASSERT_EQUAL_UINT (1, packet.info.unreliable);
                TEST_ASSERT_EQUAL_UINT (latest_packet.size (), event.len);
                if (packet.info.channel == 8) {
                    TEST_ASSERT_EQUAL_MEMORY (independent_packet.data (), event.data, event.len);
                    independent_received = true;
                } else {
                    TEST_ASSERT_EQUAL_UINT (7, packet.info.channel);
                    if (packet.info.sequence == 0) {
                        TEST_ASSERT_FALSE (latest_received);
                        TEST_ASSERT_EQUAL_MEMORY (first_packet.data (), event.data, event.len);
                    } else {
                        TEST_ASSERT_EQUAL_UINT32 (1, packet.info.sequence);
                        TEST_ASSERT_EQUAL_MEMORY (latest_packet.data (), event.data, event.len);
                        latest_received = true;
                    }
                }
            }
            zlink_udp_event_release (&event);
        }
        return latest_received && independent_received;
    });

    TEST_ASSERT_EQUAL_INT (ZLINK_UDP_SUBMIT_OK, zlink_udp_client_send_unreliable (
      client.get (), 9, 17, 1, latest, sizeof latest));
    zlink_msg_t header, body;
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, zlink_msg_init (&header));
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, zlink_msg_init (&body));
    fixture.while_until (client.get (), [&] {
        return fixture.receive (&header, &body) == ZLINK_RECV_OK;
    });
    TEST_ASSERT_EQUAL_UINT (1, zlink_msg_size (&header));
    TEST_ASSERT_EQUAL_MEMORY (latest, zlink_msg_data (&header), 1);
    TEST_ASSERT_EQUAL_UINT (sizeof latest - 1, zlink_msg_size (&body));
    TEST_ASSERT_EQUAL_MEMORY (latest + 1, zlink_msg_data (&body), sizeof latest - 1);
    zlink_stream_udp_message_info_t info = {};
    info.size = sizeof info;
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, zlink_stream_get_udp_message_info (&header, &info));
    TEST_ASSERT_EQUAL_UINT (1, info.unreliable);
    TEST_ASSERT_EQUAL_UINT (9, info.channel);
    TEST_ASSERT_EQUAL_UINT (17, info.binding_generation);
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, zlink_msg_close (&header));
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, zlink_msg_close (&body));
}
}

#define RUN_UDP_TEST(test)                          \
    do {                                            \
        Unity.CurrentTestName = #test;              \
        if (UnityTestMatches ())                   \
            RUN_TEST (test);                        \
    } while (false)

int main (int argc, char **argv)
{
    if (UnityParseOptions (argc, argv) != 0)
        return 1;
    std::setvbuf (stdout, nullptr, _IONBF, 0);
    UNITY_BEGIN ();
    RUN_UDP_TEST (test_reliable_frames_and_disconnect);
    RUN_UDP_TEST (test_disconnect_drains_accepted_frames);
    RUN_UDP_TEST (test_token_reject_and_replay);
    RUN_UDP_TEST (test_token_lifetime_limit);
    RUN_UDP_TEST (test_auth_rejection_events_are_bounded);
    RUN_UDP_TEST (test_unbind_closes_peer_and_releases_port);
    RUN_UDP_TEST (test_unreliable_channels);
    RUN_UDP_TEST (test_unreliable_packet_overflow_is_deferred);
#if defined ZLINK_UDP_FAULT_TESTS
    RUN_UDP_TEST (test_udp_inbound_allocation_failure_is_peer_local);
    RUN_UDP_TEST (test_disconnect_before_udp_engine_attach);
#endif
    RUN_UDP_TEST (test_unreliable_loss_does_not_block_reliable);
    RUN_UDP_TEST (test_reliable_frames_under_five_percent_loss);
    return UNITY_END ();
}
