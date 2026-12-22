/* SPDX-License-Identifier: MPL-2.0 */
// Exchanges one message over udp:// between the C++ Stream Connector and a Core QUIC listener,
// using only the installed packages.

#include <zlink.h>
#include <zlink/stream_connector.hpp>

#include <chrono>
#include <cstdint>
#include <cstring>
#include <iostream>
#include <memory>
#include <stdexcept>
#include <string>
#include <vector>

namespace
{
namespace sc = zlink::stream_connector;

void require (bool condition, const std::string &message)
{
    if (!condition)
        throw std::runtime_error (message);
}

struct message_t
{
    zlink_msg_t value;
    message_t () { zlink_msg_init (&value); }
    explicit message_t (std::size_t size) { zlink_msg_init_size (&value, size); }
    ~message_t () { zlink_msg_close (&value); }
    message_t (const message_t &) = delete;
    message_t &operator= (const message_t &) = delete;
};

void exchange (const char *cert, const char *key)
{
    std::unique_ptr<void, decltype (&zlink_ctx_term)> context (zlink_ctx_new (), &zlink_ctx_term);
    std::unique_ptr<void, decltype (&zlink_close)> server (
      zlink_socket (context.get (), ZLINK_SOCKET_STREAM), &zlink_close);
    require (static_cast<bool> (server), "create the STREAM listener");
    const auto mode = ZLINK_STREAM_RECV_MODE_PACKET;
    const int linger = 0;
    const int timeout_ms = 10000;
    require (
      zlink_set_stream_option (server.get (), ZLINK_STREAM_OPT_RECV_MODE, &mode, sizeof mode)
          == ZLINK_CONFIG_OK
        && zlink_set_option (server.get (), ZLINK_OPT_LINGER, &linger, sizeof linger)
             == ZLINK_CONFIG_OK
        && zlink_set_option (server.get (), ZLINK_OPT_RCVTIMEO, &timeout_ms, sizeof timeout_ms)
             == ZLINK_CONFIG_OK
        && zlink_set_option (server.get (), ZLINK_OPT_TLS_CERT, cert, std::strlen (cert))
             == ZLINK_CONFIG_OK
        && zlink_set_option (server.get (), ZLINK_OPT_TLS_KEY, key, std::strlen (key))
             == ZLINK_CONFIG_OK,
      "configure the STREAM listener");
    require (zlink_bind (server.get (), "udp://127.0.0.1:*") == ZLINK_BIND_OK,
             "bind the QUIC listener");
    char endpoint[256]{};
    std::size_t length = sizeof endpoint;
    require (zlink_get_option (server.get (), ZLINK_OPT_LAST_ENDPOINT, endpoint, &length)
               == ZLINK_CONFIG_OK,
             "read the bound endpoint");
    std::cout << "Core QUIC listener: " << endpoint << '\n';

    sc::connector_options_t options;
    options.endpoint = endpoint;
    options.ca_certificate_path = cert;
    options.server_name = "localhost";
    options.reconnect.enabled = false;
    options.heartbeat.enabled = false;
    auto client = sc::connector_factory_t::create (options);
    const auto connected = client.connect ();
    require (static_cast<bool> (connected),
             "connect: " + (connected ? std::string () : connected.error ()->message));

    const sc::packet_t sent{.name = "PackageEcho", .payload = {'q', 'u', 'i', 'c'}};
    client.send (sent).submit ();
    const zlink_routing_id_t *source = nullptr;
    message_t header, body;
    require (zlink_stream_recv_packet (server.get (), &source, &header.value, &body.value,
                                       ZLINK_RECV_FLAGS_NONE)
                 == ZLINK_RECV_OK
               && source,
             "receive the packet on the listener");

    // A STREAM reply is the framed packet: u16 header size, u32 body size, header, body.
    const std::size_t header_size = zlink_msg_size (&header.value);
    const std::size_t body_size = zlink_msg_size (&body.value);
    message_t reply (6 + header_size + body_size);
    auto *frame = static_cast<std::uint8_t *> (zlink_msg_data (&reply.value));
    frame[0] = static_cast<std::uint8_t> (header_size >> 8);
    frame[1] = static_cast<std::uint8_t> (header_size);
    for (int i = 0; i < 4; ++i)
        frame[2 + i] = static_cast<std::uint8_t> (body_size >> (24 - 8 * i));
    std::memcpy (frame + 6, zlink_msg_data (&header.value), header_size);
    std::memcpy (frame + 6 + header_size, zlink_msg_data (&body.value), body_size);
    require (zlink_send_rid (server.get (), source, &reply.value, 1, ZLINK_SEND_FLAGS_DONTWAIT,
                             nullptr, nullptr)
               == ZLINK_SUBMIT_OK,
             "send the echo");

    const auto echoed = client.wait_for (sent.name, std::chrono::seconds (10));
    require (echoed && echoed.value ().payload == sent.payload, "receive the echo");
    require (static_cast<bool> (client.close ()), "close the connector");
    std::cout << "C++ connector exchanged " << sent.payload.size () << " bytes over " << endpoint
              << '\n';
}
} // namespace

int main (int argc, char **argv)
{
    if (argc != 3) {
        std::cerr << "usage: quic_package_app <certificate> <key>\n";
        return 2;
    }
    try {
        exchange (argv[1], argv[2]);
        return 0;
    }
    catch (const std::exception &error) {
        std::cerr << "error: " << error.what () << '\n';
        return 1;
    }
}
