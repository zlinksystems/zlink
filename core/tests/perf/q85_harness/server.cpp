// SPDX-License-Identifier: MPL-2.0

#include "stream_packet.hpp"

#include <zlink.h>

#include <cstring>

namespace q85
{
namespace
{
void check_core (bool ok_, const char *operation_)
{
    if (!ok_)
        throw std::runtime_error (std::string (operation_) + ": " + zlink_strerror (zlink_errno ()));
}

struct message_t
{
    zlink_msg_t value;

    explicit message_t (size_t size_ = 0)
    {
        check_core (zlink_msg_init_size (&value, size_) == ZLINK_CONFIG_OK, "zlink_msg_init_size");
    }

    ~message_t () { zlink_msg_close (&value); }
};

class server_t final : public endpoint_t
{
  public:
    ~server_t () override
    {
        if (_monitor)
            zlink_monitor_close (&_monitor);
        if (_socket)
            zlink_close (_socket);
        if (_context)
            zlink_ctx_term (_context);
    }

    void bind (uint16_t port_, const std::string &cert_, const std::string &key_)
    {
        _context = zlink_ctx_new ();
        check_core (_context, "zlink_ctx_new");
        _socket = zlink_socket (_context, ZLINK_SOCKET_STREAM);
        check_core (_socket, "zlink_socket");
        const auto mode = ZLINK_STREAM_RECV_MODE_PACKET;
        const int linger = 0;
        check_core (zlink_set_stream_option (_socket, ZLINK_STREAM_OPT_RECV_MODE, &mode, sizeof mode)
                      == ZLINK_CONFIG_OK, "STREAM PACKET mode");
        check_core (zlink_set_option (_socket, ZLINK_OPT_LINGER, &linger, sizeof linger)
                      == ZLINK_CONFIG_OK, "LINGER");
#if Q85_QUIC
        check_core (zlink_set_option (_socket, ZLINK_OPT_TLS_CERT, cert_.data (), cert_.size ())
                      == ZLINK_CONFIG_OK, "TLS_CERT");
        check_core (zlink_set_option (_socket, ZLINK_OPT_TLS_KEY, key_.data (), key_.size ())
                      == ZLINK_CONFIG_OK, "TLS_KEY");
#else
        static_cast<void> (cert_);
        static_cast<void> (key_);
        check_core (zlink_set_stream_option (_socket, ZLINK_STREAM_OPT_UDP_PROTOCOL_ID, &protocol_id,
                                             sizeof protocol_id) == ZLINK_CONFIG_OK, "UDP_PROTOCOL_ID");
        check_core (zlink_set_stream_option (_socket, ZLINK_STREAM_OPT_UDP_PRIVATE_KEY,
                                             test_key.data (), test_key.size ())
                      == ZLINK_CONFIG_OK, "UDP_PRIVATE_KEY");
#endif
        zlink_socket_monitor_open_options_t options{};
        options.events = ZLINK_EVENT_CONNECTION_READY | ZLINK_EVENT_DISCONNECTED;
        _monitor = zlink_socket_monitor_open (_socket, &options);
        check_core (_monitor, "zlink_socket_monitor_open");
        const auto address = std::string ("udp://") + host + ":" + std::to_string (port_);
        check_core (zlink_bind (_socket, address.c_str ()) == ZLINK_BIND_OK, "UDP bind");
    }

    bool ready () const override { return _rid.size != 0; }

    bool send (bool reliable_, const payload_t &payload_) override
    {
        if (!reliable_)
            return zlink_stream_send_unreliable (_socket, &_rid, unreliable_channel, generation,
                                                 header_size, payload_.data (), unreliable_size)
                   == ZLINK_SUBMIT_OK;
        const auto packet = reliable_packet (payload_);
        message_t msg (packet.size ());
        std::memcpy (zlink_msg_data (&msg.value), packet.data (), packet.size ());
        return zlink_send_rid (_socket, &_rid, &msg.value, 1, ZLINK_SEND_FLAGS_DONTWAIT,
                               nullptr, nullptr) == ZLINK_SUBMIT_OK;
    }

    bool poll (frame_t &frame_) override
    {
        zlink_monitor_event_t event{};
        for (;;) {
            const auto result = zlink_socket_monitor_recv (_monitor, &event, ZLINK_RECV_FLAGS_DONTWAIT);
            if (result == ZLINK_RECV_NO_DATA)
                break;
            check_core (result == ZLINK_RECV_OK, "monitor receive");
            require (event.event != ZLINK_EVENT_DISCONNECTED, "server peer disconnected");
            require (!ready () || same_route (event.routing_id), "more than one route");
            _rid = event.routing_id;
        }

        const zlink_routing_id_t *source = nullptr;
        message_t header, body;
        const auto result = zlink_stream_recv_packet (_socket, &source, &header.value, &body.value,
                                                      ZLINK_RECV_FLAGS_DONTWAIT);
        if (result == ZLINK_RECV_NO_DATA)
            return false;
        check_core (result == ZLINK_RECV_OK, "STREAM PACKET receive");
        require (source && (!ready () || same_route (*source)), "unexpected route");
        // PACKET data may be observable before the monitor queue publishes READY.
        if (!ready ())
            _rid = *source;
        zlink_stream_udp_message_info_t info{};
        info.size = sizeof info;
        check_core (zlink_stream_get_udp_message_info (&header.value, &info) == ZLINK_CONFIG_OK,
                    "STREAM PACKET metadata");
        require (!info.unreliable || info.channel == unreliable_channel, "unexpected UDP channel");
        frame_ = decode_parts (!info.unreliable,
                               static_cast<const uint8_t *> (zlink_msg_data (&header.value)),
                               zlink_msg_size (&header.value), zlink_msg_size (&body.value));
        return true;
    }

  private:
    bool same_route (const zlink_routing_id_t &other_) const
    {
        return _rid.size == other_.size
               && std::memcmp (_rid.data, other_.data, other_.size) == 0;
    }

    void *_context = nullptr;
    void *_socket = nullptr;
    void *_monitor = nullptr;
    zlink_routing_id_t _rid{};
};
}

std::unique_ptr<endpoint_t> open_endpoint (uint16_t port_, const std::string &cert_,
                                           const std::string &key_)
{
    auto endpoint = std::make_unique<server_t> ();
    endpoint->bind (port_, cert_, key_);
    return endpoint;
}
}
