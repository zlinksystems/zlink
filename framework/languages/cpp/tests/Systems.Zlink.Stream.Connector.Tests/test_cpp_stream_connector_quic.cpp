/* SPDX-License-Identifier: Elastic-2.0 */

#include "runtime/connector_runtime.hpp"
#include "runtime/protocol/framing/frame_codec.hpp"
#include "runtime/protocol/header_codec.hpp"
#include "runtime/transport/quic_connection.hpp"

#include <zlink.h>
#include <zlink_quic_client.h>

#include <array>
#include <atomic>
#include <cstring>
#include <future>
#include <iostream>
#include <memory>
#include <stdexcept>
#include <string_view>
#include <thread>

namespace
{
using namespace std::chrono_literals;
namespace sc = zlink::stream_connector;
namespace detail = sc::detail;
using code = sc::error_code_t;
using reason = sc::close_reason_t;
using udp = boost::asio::ip::udp;

void require (bool condition, const char *message)
{
    if (!condition)
        throw std::runtime_error (message);
}

void quic_reason_mapping ()
{
    struct row_t
    {
        int native;
        std::optional<code> connect;
        reason before;
        std::optional<reason> after;
        bool eligible;
    };
    const std::array rows{
      row_t{ZLINK_QUIC_CERT_VERIFY_FAILED, code::tls_validation_failed, reason::transport_error,
            reason::transport_error, false},
      row_t{ZLINK_QUIC_ALPN_MISMATCH, code::disconnected, reason::transport_error,
            reason::transport_error, false},
      row_t{ZLINK_QUIC_NO_DATAGRAM, code::disconnected, reason::transport_error,
            reason::transport_error, false},
      row_t{ZLINK_QUIC_REFUSED, code::disconnected, reason::transport_error,
            reason::transport_error, false},
      row_t{ZLINK_QUIC_TIMEOUT, code::connect_timeout, reason::transport_error,
            reason::transport_error, true},
      row_t{ZLINK_QUIC_NETWORK_ERROR, code::disconnected, reason::transport_error,
            reason::transport_error, true},
      row_t{ZLINK_QUIC_CLOSED_BY_PEER, code::disconnected, reason::transport_error, std::nullopt,
            true},
      row_t{ZLINK_QUIC_CLOSED_BY_APP, std::nullopt, reason::client_close, reason::client_close,
            true},
      row_t{ZLINK_QUIC_IDLE_TIMEOUT, code::connect_timeout, reason::transport_error,
            reason::heartbeat_timeout, true},
      row_t{ZLINK_QUIC_PROTOCOL_ERROR, code::frame_decode_failed, reason::protocol_error,
            reason::protocol_error, true},
      row_t{101, code::disconnected, reason::transport_error, reason::transport_error, true},
    };
    for (const auto &row : rows) {
        const auto mapped = detail::classify_quic_failure (row.native);
        if (mapped.connect_error != row.connect || mapped.connect_close_reason != row.before
            || mapped.connected_close_reason != row.after
            || mapped.fallback_eligible != row.eligible)
            throw std::runtime_error ("Unexpected QUIC mapping for reason "
                                      + std::to_string (row.native));
    }
}

void quic_module_residency ()
{
    require (!detail::quic_module_residency_error (true),
             "a resident QUIC module permits connection");
    const auto error = detail::quic_module_residency_error (false);
    require (error && error->code == code::configuration_error,
             "a QUIC module that cannot be kept resident fails configuration");
}

void quic_unreliable_disconnected ()
{
    sc::connector_options_t options;
    options.endpoint = "udp://127.0.0.1:1";
    std::vector<code> errors;
    auto client = sc::connector_factory_t::create (options);
    auto observer =
      client.on_error ([&] (const sc::error_t &error) { errors.push_back (error.code); });
    client.send (sc::packet_t{.name = "Move", .payload = {1}}).unreliable (0).submit ();
    client.dispatch ();
    require (errors == std::vector<code>{code::disconnected},
             "unreliable send before connect reports Disconnected");
}

struct udp_probe_t
{
    boost::asio::io_context io;
    udp::socket socket{io, udp::endpoint (boost::asio::ip::address_v4::loopback (), 0)};

    udp_probe_t () { socket.non_blocking (true); }

    std::string endpoint () const
    {
        return "udp://127.0.0.1:" + std::to_string (socket.local_endpoint ().port ());
    }

    bool received_initial ()
    {
        std::array<std::uint8_t, 2048> buffer{};
        udp::endpoint sender;
        boost::system::error_code error;
        const auto count = socket.receive_from (boost::asio::buffer (buffer), sender, 0, error);
        if (error == boost::asio::error::would_block || error == boost::asio::error::try_again)
            return false;
        require (!error && count != 0, "receive QUIC Initial");
        return true;
    }
};

void quic_missing_pem ()
{
    udp_probe_t probe;
    sc::connector_options_t options;
    options.endpoint = probe.endpoint ();
    options.dispatch_mode = sc::dispatch_mode_t::immediate;
    auto client = sc::connector_factory_t::create (options);
    unsigned transitions = 0;
    auto observer = client.on_connection_state_changed ([&] (const auto &) { ++transitions; });
    const auto result = client.connect ();
    require (result.error_code () == code::configuration_error,
             "PEM omission is configuration error");
    require (client.state () == sc::connection_state_t::created && !client.close_reason (),
             "invalid options preserve the initial state");
    require (transitions == 0 && !probe.received_initial (),
             "PEM validation made a connect attempt");
}

void quic_close_pending (const char *cert)
{
    require (detail::configure_shared_runtime_worker_count (1), "use one operation worker");
    udp_probe_t probe;
    sc::connector_options_t options;
    options.endpoint = probe.endpoint ();
    options.ca_certificate_path = cert;
    options.server_name = "localhost";
    options.reconnect.enabled = false;
    auto client = sc::connector_factory_t::create (options);
    auto result = std::async (std::launch::async, [&] { return client.connect (); });
    const auto deadline = std::chrono::steady_clock::now () + 2s;
    while (!probe.received_initial ()) {
        require (std::chrono::steady_clock::now () < deadline, "native attempt emitted no Initial");
        std::this_thread::sleep_for (1ms);
    }
    require (static_cast<bool> (client.close ()), "close pending QUIC attempt");
    require (result.get ().error_code () == code::disconnected,
             "pending connect completed as closed");
    require (client.state () == sc::connection_state_t::closed
               && client.close_reason () == reason::client_close,
             "late native completion changed the terminal close state");
}

struct message_t
{
    zlink_msg_t value{};
    explicit message_t (std::size_t size = 0)
    {
        require (zlink_msg_init_size (&value, size) == ZLINK_CONFIG_OK,
                 "initialize STREAM message");
    }
    ~message_t () { (void) zlink_msg_close (&value); }

    std::vector<std::uint8_t> bytes ()
    {
        const auto size = zlink_msg_size (&value);
        if (size == 0)
            return {};
        const auto *data = static_cast<const std::uint8_t *> (zlink_msg_data (&value));
        return {data, data + size};
    }
};

// Core S1 fixture contract: PACKET receive mode, PEM TLS options and an
// ephemeral bind. A Core build without the QUIC transport cannot bind udp://.
struct stream_listener_t
{
    std::unique_ptr<void, decltype (&zlink_ctx_term)> context{zlink_ctx_new (), &zlink_ctx_term};
    std::unique_ptr<void, decltype (&zlink_close)> server{nullptr, &zlink_close};
    std::string endpoint;

    stream_listener_t (const char *cert, const char *key)
    {
        require (static_cast<bool> (context), "create Core context");
        server.reset (zlink_socket (context.get (), ZLINK_SOCKET_STREAM));
        require (static_cast<bool> (server), "create STREAM listener");
        const auto mode = ZLINK_STREAM_RECV_MODE_PACKET;
        const int linger = 0;
        const int timeout = 2000;
        require (
          zlink_set_stream_option (server.get (), ZLINK_STREAM_OPT_RECV_MODE, &mode, sizeof mode)
            == ZLINK_CONFIG_OK,
          "set PACKET receive mode");
        require (zlink_set_option (server.get (), ZLINK_OPT_LINGER, &linger, sizeof linger)
                     == ZLINK_CONFIG_OK
                   && zlink_set_option (server.get (), ZLINK_OPT_RCVTIMEO, &timeout, sizeof timeout)
                        == ZLINK_CONFIG_OK,
                 "configure STREAM listener lifetime");
        require (zlink_set_option (server.get (), ZLINK_OPT_TLS_CERT, cert, std::strlen (cert))
                     == ZLINK_CONFIG_OK
                   && zlink_set_option (server.get (), ZLINK_OPT_TLS_KEY, key, std::strlen (key))
                        == ZLINK_CONFIG_OK,
                 "configure STREAM listener certificate");
    }

    auto bind (const char *address)
    {
        const auto bound = zlink_bind (server.get (), address);
        if (bound == ZLINK_BIND_OK) {
            char buffer[256]{};
            std::size_t length = sizeof buffer;
            require (zlink_get_option (server.get (), ZLINK_OPT_LAST_ENDPOINT, buffer, &length)
                       == ZLINK_CONFIG_OK,
                     "get bound STREAM endpoint");
            endpoint = buffer;
        }
        return bound;
    }
};

std::chrono::milliseconds connect_time (const sc::connector_options_t &options)
{
    auto client = sc::connector_factory_t::create (options);
    const auto started = std::chrono::steady_clock::now ();
    const auto connected = client.connect ();
    const auto elapsed = std::chrono::duration_cast<std::chrono::milliseconds> (
      std::chrono::steady_clock::now () - started);
    if (!connected)
        throw std::runtime_error (connected.error ()->message);
    return elapsed;
}

void udp_fallback_unanswered (const char *cert, const char *key)
{
    // The UDP head start is 1.5 s. Waiting for the losing attempt's closing
    // period (3 PTO, about 3 s without a reply) takes at least 4.5 s, so 4 s
    // separates the two and leaves 2.5 s for scheduling.
    constexpr auto connect_limit = 4000ms;
    for (const bool tls : {true, false}) {
        stream_listener_t listener (cert, key);
        require (listener.bind (tls ? "tls://127.0.0.1:*" : "wss://127.0.0.1:*") == ZLINK_BIND_OK,
                 "bind secure STREAM listener");
        sc::connector_options_t options;
        options.endpoint = listener.endpoint;
        options.skip_server_certificate_validation = true;
        options.reconnect.enabled = false;
        options.connect_timeout = 10s;
        const auto direct = connect_time (options);

        udp_probe_t probe;
        options.endpoint = probe.endpoint ();
        options.ca_certificate_path = cert;
        options.server_name = "localhost";
        (tls ? options.fallback_tls_endpoint : options.fallback_wss_endpoint) = listener.endpoint;
        const auto fallback = connect_time (options);
        std::cout << (tls ? "tls" : "wss") << " direct_ms=" << direct.count ()
                  << " fallback_ms=" << fallback.count () << '\n';
        require (probe.received_initial (), "the connect attempt tried UDP first");
        require (fallback < connect_limit,
                 "an unanswered UDP attempt delayed the secure connection");
    }
}

int quic_packet_round_trip (const char *cert, const char *key)
{
    stream_listener_t listener (cert, key);
    auto &server = listener.server;
    const auto bound = listener.bind ("udp://127.0.0.1:*");
    if (bound == ZLINK_BIND_NOT_SUPPORTED) {
        std::cout << "Core STREAM QUIC transport is unavailable\n";
        return 77;
    }
    require (bound == ZLINK_BIND_OK, "bind STREAM QUIC listener");

    sc::connector_options_t options;
    options.endpoint = listener.endpoint;
    options.ca_certificate_path = cert;
    options.server_name = "localhost";
    options.reconnect.enabled = false;
    options.heartbeat.interval = 20ms;
    options.dispatch_mode = sc::dispatch_mode_t::immediate;
    std::atomic<code> send_error{code::disconnected};
    auto client = sc::connector_factory_t::create (options);
    const auto connected = client.connect ();
    if (!connected)
        throw std::runtime_error (connected.error ()->message);

    const zlink_routing_id_t *source = nullptr;
    {
        message_t header, body;
        require (zlink_stream_recv_packet (server.get (), &source, &header.value, &body.value,
                                           ZLINK_RECV_FLAGS_NONE)
                     == ZLINK_RECV_OK
                   && source,
                 "receive heartbeat before the application Request");
        const auto ping = detail::header_codec_t{}.decode (header.bytes ());
        require (ping && ping.value ().kind == sc::message_kind_t::control
                   && ping.value ().name == detail::heartbeat_ping_name && body.bytes ().empty (),
                 "the connected client sends a heartbeat ping before the application Request");
    }

    const std::vector<std::uint8_t> application_token{'{', '}'};
    auto reply = std::make_shared<std::promise<sc::result_t<std::string>>> ();
    auto reply_result = reply->get_future ();
    client
      .request (sc::packet_t{
        .name = "Authenticate", .codec = sc::codec_t::json, .payload = application_token})
      .timeout (2s)
      .submit<std::string> ([reply] (auto result) { reply->set_value (std::move (result)); });
    const auto request_deadline = std::chrono::steady_clock::now () + 2s;
    detail::stream_header_t response;
    for (;;) {
        require (std::chrono::steady_clock::now () < request_deadline,
                 "application Request did not arrive");
        message_t header, body;
        require (zlink_stream_recv_packet (server.get (), &source, &header.value, &body.value,
                                           ZLINK_RECV_FLAGS_NONE)
                     == ZLINK_RECV_OK
                   && source,
                 "receive reliable PACKET on server");
        auto request = detail::header_codec_t{}.decode (header.bytes ());
        require (static_cast<bool> (request), "decode reliable PACKET on server");
        if (request.value ().kind == sc::message_kind_t::control) {
            require (request.value ().name == detail::heartbeat_ping_name && body.bytes ().empty (),
                     "only heartbeat ping can precede the application Request");
            continue;
        }
        require (request.value ().kind == sc::message_kind_t::request
                   && request.value ().name == "Authenticate" && body.bytes () == application_token,
                 "first application PACKET is the authentication Request");
        response = std::move (request.value ());
        break;
    }
    response.kind = sc::message_kind_t::response;
    response.name.clear ();
    response.correlation_id.clear ();
    const auto encoded = detail::header_codec_t{}.encode (response);
    if (!encoded)
        throw std::runtime_error ("encode reply header: " + encoded.error ()->message);
    const auto framed = detail::frame_codec_t::encode (encoded.value (), {'"', 'o', 'k', '"'});
    require (static_cast<bool> (framed), "frame the reliable reply");
    message_t reply_message (framed.value ().size ());
    std::memcpy (zlink_msg_data (&reply_message.value), framed.value ().data (),
                 framed.value ().size ());
    require (zlink_send_rid (server.get (), source, &reply_message.value, 1,
                             ZLINK_SEND_FLAGS_DONTWAIT, nullptr, nullptr)
               == ZLINK_SUBMIT_OK,
             "queue reliable reply");
    require (reply_result.wait_for (2s) == std::future_status::ready, "receive reliable reply");
    auto reply_value = reply_result.get ();
    require (reply_value && reply_value.value () == "ok", "round trip reliable payload");

    auto observer =
      client.on_error ([&] (const sc::error_t &error) { send_error.store (error.code); });
    const sc::packet_t update{.name = "Move", .payload = {1, 2, 3}};
    const auto header_for_limit =
      detail::header_codec_t{}.encode (detail::stream_header_t{.name = update.name});
    std::uint32_t max_body = 0;
    std::size_t option_size = sizeof max_body;
    require (zlink_get_stream_option (server.get (), ZLINK_STREAM_OPT_UDP_MAX_UNRELIABLE_BODY,
                                      &max_body, &option_size)
               == ZLINK_CONFIG_OK,
             "read UDP unreliable body limit");
    const auto oversize_bytes = static_cast<std::size_t> (max_body) + 1;
    require (header_for_limit && header_for_limit.value ().size () < oversize_bytes,
             "encode DATAGRAM header");
    auto large = update;
    large.payload.resize (oversize_bytes - header_for_limit.value ().size ());
    client.send (std::move (large)).unreliable (5).submit ();
    require (send_error.exchange (code::disconnected) == code::validation_failed
               && client.is_connected (),
             "oversize DATAGRAM fails validation while preserving the connection");

    client.send (update).unreliable (5).compress ().submit ();
    require (send_error.exchange (code::disconnected) == code::validation_failed,
             "compressed DATAGRAM fails validation");
    client.send (update).compress ().unreliable (5).submit ();
    require (send_error.exchange (code::disconnected) == code::validation_failed,
             "compression is forbidden in either builder order");

    client.send (update).unreliable (5).submit ();
    const auto datagram_deadline = std::chrono::steady_clock::now () + 2s;
    for (;;) {
        require (std::chrono::steady_clock::now () < datagram_deadline, "DATAGRAM did not arrive");
        message_t datagram_header, datagram_body;
        require (zlink_stream_recv_packet (server.get (), &source, &datagram_header.value,
                                           &datagram_body.value, ZLINK_RECV_FLAGS_NONE)
                     == ZLINK_RECV_OK
                   && source,
                 "receive DATAGRAM on server");
        zlink_stream_udp_message_info_t info{};
        info.size = sizeof info;
        require (zlink_stream_get_udp_message_info (&datagram_header.value, &info)
                   == ZLINK_CONFIG_OK,
                 "read DATAGRAM metadata");
        if (!info.unreliable) {
            auto control = detail::header_codec_t{}.decode (datagram_header.bytes ());
            require (control && control.value ().kind == sc::message_kind_t::control,
                     "only heartbeat control can precede DATAGRAM");
            continue;
        }
        require (info.channel == 5 && info.binding_generation == 0 && info.sequence == 0
                   && datagram_body.bytes () == update.payload,
                 "DATAGRAM metadata and payload");
        auto datagram = datagram_header.bytes ();
        auto wire_header = detail::header_codec_t{}.decode (datagram);
        require (wire_header && wire_header.value ().kind == sc::message_kind_t::send,
                 "QUIC DATAGRAM uses Send header");
        const auto header_size = static_cast<std::uint16_t> (datagram.size ());
        datagram.insert (datagram.end (), update.payload.begin (), update.payload.end ());
        require (zlink_stream_send_unreliable (server.get (), source, 6, 1, header_size,
                                               datagram.data (), datagram.size ())
                   == ZLINK_SUBMIT_OK,
                 "queue QUIC DATAGRAM with a nonzero generation and no actor slot");
        require (zlink_stream_send_unreliable (server.get (), source, 5, 0, header_size,
                                               datagram.data (), datagram.size ())
                   == ZLINK_SUBMIT_OK,
                 "echo QUIC DATAGRAM");
        break;
    }
    auto echoed = client.wait_for ("Move", 2s);
    require (echoed && echoed.value ().payload == update.payload, "round trip DATAGRAM payload");
    require (client.wait_for ("Move", 150ms).error_code () == code::request_timeout
               && client.is_connected (),
             "discard stale DATAGRAM without closing the connection");
    {
        const auto state =
          std::static_pointer_cast<detail::connector_state_t> (connector_internal_handle (client));
        const std::lock_guard lock (state->transport_mutex);
        require (state->stale_unreliable_drops == 1, "count the stale QUIC DATAGRAM once");
    }
    require (static_cast<bool> (client.close ()), "close connected QUIC client");

    // Exercise disposal through the last external owner with a silent peer.
    // The CTest timeout also covers a waiter that fails to exit during disposal.
    {
        auto idle_client = sc::connector_factory_t::create (options);
        require (static_cast<bool> (idle_client.connect ()), "connect idle QUIC client");
        require (idle_client.wait_for ("NoMessage", 150ms).error_code () == code::request_timeout
                   && idle_client.is_connected (),
                 "idle client did not remain connected without inbound messages");
    }
    options.heartbeat.timeout = 200ms;
    auto silent_client = sc::connector_factory_t::create (options);
    require (static_cast<bool> (silent_client.connect ()), "connect QUIC client to silent peer");
    require (silent_client.wait_for ("NoMessage", 2s).error_code () == code::disconnected
               && silent_client.state () == sc::connection_state_t::disconnected,
             "heartbeat timeout disconnects without an application write");
    return 0;
}
} // namespace

int main (int argc, char **argv)
{
    try {
        if (argc == 2 && std::string_view (argv[1]) == "reasons") {
            quic_reason_mapping ();
            quic_module_residency ();
        } else if (argc == 2 && std::string_view (argv[1]) == "unreliable-disconnected")
            quic_unreliable_disconnected ();
        else if (argc == 2 && std::string_view (argv[1]) == "missing-pem")
            quic_missing_pem ();
        else if (argc == 3 && std::string_view (argv[1]) == "close-pending")
            quic_close_pending (argv[2]);
        else if (argc == 4 && std::string_view (argv[1]) == "fallback-unanswered")
            udp_fallback_unanswered (argv[2], argv[3]);
        else if (argc == 4 && std::string_view (argv[1]) == "round-trip")
            return quic_packet_round_trip (argv[2], argv[3]);
        else
            return 2;
    }
    catch (const std::exception &error) {
        std::cerr << error.what () << '\n';
        return 1;
    }
    return 0;
}
