// SPDX-License-Identifier: MPL-2.0

#include "stream_packet.hpp"

#if Q85_QUIC
#include <zlink_quic_client.h>
#else
#include <zlink_udp_client.h>
#include <zlink_udp_issuer.h>

#include <chrono>
#include <ctime>
#endif

namespace q85
{
namespace
{
class client_t final : public endpoint_t
{
  public:
    ~client_t () override
    {
#if Q85_QUIC
        if (_client)
            zlink_quic_client_destroy (&_client);
#else
        if (_client)
            zlink_udp_client_destroy (_client);
#endif
    }

    void connect (uint16_t port_, const std::string &cert_)
    {
#if Q85_QUIC
        const zlink_quic_client_config config = {sizeof config, host, port_, "localhost", cert_.c_str ()};
        _client = zlink_quic_client_create (&config);
        require (_client && zlink_quic_client_connect (_client) == 0, "start QUIC client");
#else
        static_cast<void> (cert_);
        const auto address = std::string (host) + ":" + std::to_string (port_);
        const char *addresses[] = {address.c_str ()};
        std::array<uint8_t, ZLINK_UDP_CONNECT_TOKEN_BYTES> token{};
        std::array<uint8_t, 10> claims{};
        const auto issued_at = static_cast<uint64_t> (std::time (nullptr));
        for (size_t i = 0; i < 8; ++i)
            claims[i] = static_cast<uint8_t> (issued_at >> (8 * i));
        size_t size = 0;
        require (zlink_udp_issue_connect_token (protocol_id, client_id, addresses, 1, claims.data (),
                  claims.size (), 30, test_key.data (), test_key.size (), token.data (), token.size (),
                  &size) == ZLINK_UDP_ISSUE_OK && size == token.size (), "issue UDP test token");
        _client = zlink_udp_client_create (protocol_id, client_id);
        require (_client && zlink_udp_client_connect (_client, token.data (), size) == 0,
                 "start UDP client");
#endif
    }

    bool ready () const override { return _ready; }

    bool send (bool reliable_, const payload_t &payload_) override
    {
        if (reliable_) {
            const auto packet = reliable_packet (payload_);
#if Q85_QUIC
            return zlink_quic_client_send (_client, packet.data (), packet.size ()) == 0;
#else
            return zlink_udp_client_send (_client, packet.data (), packet.size ()) == 0;
#endif
        }
#if Q85_QUIC
        return zlink_quic_client_send_unreliable (_client, unreliable_channel, generation, header_size,
                                                   payload_.data (), unreliable_size) == ZLINK_QUIC_SUBMIT_OK;
#else
        return zlink_udp_client_send_unreliable (_client, unreliable_channel, generation, header_size,
                                                 payload_.data (), unreliable_size) == ZLINK_UDP_SUBMIT_OK;
#endif
    }

    bool poll (frame_t &frame_) override
    {
#if Q85_QUIC
        zlink_quic_packet_event event{};
        const auto count = zlink_quic_client_poll_packet (_client, &event, 1);
        require (count <= 1, "QUIC PACKET poll");
        constexpr auto connected = ZLINK_QUIC_CONNECTED;
        constexpr auto disconnected = ZLINK_QUIC_DISCONNECTED;
        constexpr auto message = ZLINK_QUIC_MESSAGE;
        const auto release = zlink_quic_event_release;
#else
        // Match the 0.36 connector's update cadence independently of
        // how often the load loop polls or how many events one tick yields.
        if (std::chrono::steady_clock::now () >= _next_update) {
            require (zlink_udp_client_update_now (_client) == 0, "UDP client update");
            _next_update = std::chrono::steady_clock::now () + std::chrono::milliseconds (2);
        }
        zlink_udp_packet_event event{};
        const auto count = zlink_udp_client_poll_packet (_client, &event, 1);
        constexpr auto connected = ZLINK_UDP_CONNECTED;
        constexpr auto disconnected = ZLINK_UDP_DISCONNECTED;
        constexpr auto message = ZLINK_UDP_MESSAGE;
        const auto release = zlink_udp_event_release;
#endif
        if (count == 0)
            return false;
        const std::unique_ptr<decltype (event.event), decltype (release)> guard (&event.event, release);
        if (event.event.type == connected) {
            require (!_ready, "more than one client connection");
            _ready = true;
            return false;
        }
        if (event.event.type == disconnected)
            throw std::runtime_error ("client disconnected, reason " + std::to_string (event.event.reason));
        require (event.event.type == message && _ready, "unexpected client event");
        require (!event.info.unreliable || event.info.channel == unreliable_channel, "unexpected client channel");
        frame_ = decode_packet (!event.info.unreliable, event.event.data, event.event.len);
        return true;
    }

  private:
#if Q85_QUIC
    zlink_quic_client *_client = nullptr;
#else
    zlink_udp_client *_client = nullptr;
    std::chrono::steady_clock::time_point _next_update{};
#endif
    bool _ready = false;
};
}

std::unique_ptr<endpoint_t> open_endpoint (uint16_t port_, const std::string &cert_,
                                           const std::string &)
{
    auto endpoint = std::make_unique<client_t> ();
    endpoint->connect (port_, cert_);
    return endpoint;
}
}
