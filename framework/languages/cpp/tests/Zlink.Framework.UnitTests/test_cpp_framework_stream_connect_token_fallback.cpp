/* SPDX-License-Identifier: Elastic-2.0 */
#include "stream_connect_token_fixture.hpp"

#include "loopback_tcp_endpoint.hpp"
#include "metric_test_reader.hpp"
#include "runtime_failure_fixture.hpp"
#include "stream_wire_peer.hpp"

#include <boost/asio/ip/udp.hpp>
#include <boost/asio/ssl.hpp>
#include <boost/asio/read.hpp>
#include <boost/asio/write.hpp>

#include <future>
#include <map>
#include <mutex>

namespace zlink::framework::test::stream_connect_tokens
{
namespace
{

namespace asio = boost::asio;
namespace ssl = asio::ssl;
using detail::stream_header_flags_t;
using detail::stream_header_t;
using detail::stream_message_kind_t;
using detail::stream_runtime_t;

constexpr char push_packet[] = "UnreliablePush";
constexpr char push_command[] = "push";
constexpr char barrier_command[] = "barrier";
constexpr std::uint8_t push_channel = 7;

task_t<void> reply (stream_t &active)
{
    return active.reply_packet (message_t::from (std::string ("ok"))).async ();
}

task_t<void>
handle (stream_t &active, const session_message_context_t &context, const message_t &message)
{
    if (context.packet_name == auth_packet) {
        co_await authenticate_and_bind (active, message.decode<std::vector<std::uint8_t>> ());
        co_return;
    }
    require (active.actors ().find (fallback_actor_id).has_value (),
             "request ran on the authenticated Actor session");
    if (message.decode<std::string> () == push_command) {
        co_await active.write_packet (message_t::from (std::string ("update")))
          .packet_name (push_packet)
          .unreliable (push_channel)
          .async ();
    }
    co_await reply (active);
}

void require_reply (const connector::result_t<std::string> &response, const char *description)
{
    if (!response)
        throw std::runtime_error (std::string (description) + ": " + response.error ()->message);
    require (response.value () == "ok", description);
}

void require_authentication_error (const connector::result_t<std::string> &result,
                                   const char *description)
{
    require (!result && result.error ()->code == connector::error_code_t::remote_error
               && result.error ()->message.find ("Authentication failed.") != std::string::npos,
             description);
}

void require_validation_counts (metric_test::provider_t &metrics,
                                const std::map<std::string, int> &expected,
                                const char *description)
{
    std::map<std::string, int> counts;
    for (const auto &point : metrics.collect_fields ("zlink.stream.connect_token.validations"))
        counts[point.at ("result")] += std::stoi (point.at ("value"));
    require (counts == expected, description);
}

void barrier (connector::connector_t &client, const char *description)
{
    require_reply (request_json (client, other_packet, nlohmann::json (barrier_command).dump ()),
                   description);
}

std::string secure_endpoint (host_fixture_t &fixture, std::string_view scheme)
{
    auto endpoint = fixture.fallback_endpoint ();
    require (endpoint.starts_with (std::string (scheme) + "://"),
             "host resolved the configured fallback listener");
    return endpoint;
}

connector::connector_t connect_quic (host_fixture_t &fixture)
{
    auto endpoint = fixture.endpoint ();
    require (endpoint.starts_with ("udp://"), "host resolved its Core QUIC listener");
    return connect (std::move (endpoint), false, ZLINK_FRAMEWORK_STREAM_TEST_CERT);
}

connector::connector_t connect_with_fallback (const std::string &endpoint, std::string_view scheme)
{
    // Hold a silent UDP port open so no other listener can answer the primary handshake.
    asio::io_context io;
    asio::ip::udp::socket silent (io, {asio::ip::address_v4::loopback (), 0});
    connector::connector_options_t options;
    options.endpoint = "udp://127.0.0.1:" + std::to_string (silent.local_endpoint ().port ());
    options.ca_certificate_path = ZLINK_FRAMEWORK_STREAM_TEST_CERT;
    options.server_name = "localhost";
    options.skip_server_certificate_validation = true;
    options.reconnect.enabled = false;
    options.heartbeat.enabled = false;
    (scheme == "tls" ? options.fallback_tls_endpoint : options.fallback_wss_endpoint) = endpoint;
    return connect (std::move (options));
}

class tls_wire_peer_t
{
  public:
    explicit tls_wire_peer_t (const std::string &endpoint)
    {
        _context.load_verify_file (ZLINK_FRAMEWORK_STREAM_TEST_CERT);
        _socket.set_verify_mode (ssl::verify_peer);
        _socket.set_verify_callback (ssl::host_name_verification ("localhost"));
        _socket.next_layer ().connect (
          {asio::ip::address_v4::loopback (), tests::endpoint_port (endpoint)});
        _socket.handshake (ssl::stream_base::client);
    }

    void send (const stream_runtime_t &runtime,
               const char *name,
               std::uint64_t sequence,
               const nlohmann::json &body)
    {
        const auto frame =
          runtime
            .encode_frame (stream_header_t (stream_message_kind_t::request, stream_codec_t::json,
                                            stream_header_flags_t::has_request_seq, sequence, name),
                           zlink::message_t::from (body.dump ()))
            .value ();
        asio::write (_socket, asio::buffer (frame));
    }

    tests::stream_wire::wire_frame_t read (const stream_runtime_t &runtime)
    {
        return tests::stream_wire::read_byte_stream_frame (runtime, [this] (std::size_t size) {
            std::vector<std::uint8_t> bytes (size);
            asio::read (_socket, asio::buffer (bytes));
            return bytes;
        });
    }

  private:
    asio::io_context _io;
    ssl::context _context{ssl::context::tls_client};
    ssl::stream<asio::ip::tcp::socket> _socket{_io, _context};
};

} // namespace

void reliable_replay (std::string_view scheme, bool quic_wins)
{
    dispatch_executor_t executor;
    metric_test::provider_t metrics;
    host_fixture_t fixture (options (), true, true, "udp://127.0.0.1:0",
                            std::string (scheme) + "://127.0.0.1:0");
    fixture.host.bind_monitoring (runtime_failure_monitoring ());
    fixture.session.handle = handle;
    fixture.start ();

    auto quic = connect_quic (fixture);
    auto reliable = connect_with_fallback (secure_endpoint (fixture, scheme), scheme);
    auto &winner = quic_wins ? quic : reliable;
    auto &loser = quic_wins ? reliable : quic;
    const auto token = issue ();
    require_reply (authenticate (winner, auth_packet, token),
                   "winner authenticated and bound the Actor");
    barrier (winner, "winner authentication completed before replay");

    const auto replay = authenticate (loser, auth_packet, token);
    require_authentication_error (replay,
                                  "other listener rejected the token committed by the winner");
    require_validation_counts (
      metrics, {{"accepted", 1}, {"spent", 1}},
      "server recorded one acceptance and one spent token across the two listeners");
}

void token_size ()
{
    dispatch_executor_t executor;
    metric_test::provider_t metrics;
    host_fixture_t fixture (options (), true, true, "udp://127.0.0.1:0", "tls://127.0.0.1:0");
    fixture.host.bind_monitoring (runtime_failure_monitoring ());
    fixture.session.handle = handle;
    fixture.start ();

    const auto token = issue ();
    for (const auto length : {token.size () - 1, token.size () + 1}) {
        std::vector<std::uint8_t> malformed (token.begin (), token.end ());
        malformed.resize (length);
        auto quic = connect_quic (fixture);
        const auto result = request_json (quic, auth_packet, nlohmann::json (malformed).dump ());
        require_authentication_error (result,
                                      "server rejected the non-2048-byte token sent over QUIC");
    }
    auto quic = connect_quic (fixture);
    require_reply (authenticate (quic, auth_packet, token),
                   "server accepted the original 2048-byte token");
    require_validation_counts (
      metrics, {{"accepted", 1}, {"invalid_or_expired", 2}},
      "server, through the authentication Request, validated all three sizes");
}

void after_close (std::string_view scheme, bool quic_wins)
{
    dispatch_executor_t executor;
    metric_test::provider_t metrics;
    std::promise<void> disconnected;
    auto closed = disconnected.get_future ();
    std::once_flag first_disconnect;
    host_fixture_t fixture (options (), true, true, "udp://127.0.0.1:0",
                            std::string (scheme) + "://127.0.0.1:0");
    fixture.host.bind_monitoring (runtime_failure_monitoring ());
    fixture.session.handle = handle;
    fixture.session.disconnected = [&] {
        std::call_once (first_disconnect, [&] { disconnected.set_value (); });
    };
    fixture.start ();

    auto quic = connect_quic (fixture);
    auto reliable = connect (secure_endpoint (fixture, scheme), true);
    auto &winner = quic_wins ? quic : reliable;
    auto &loser = quic_wins ? reliable : quic;
    const auto token = issue ();
    require_reply (authenticate (winner, auth_packet, token),
                   "winner authenticated with both paths open");
    barrier (winner, "winner authentication completed before the loser attempted replay");
    require_authentication_error (authenticate (loser, auth_packet, token),
                                  "loser rejected the token committed by the winner");
    require (static_cast<bool> (loser.close ()), "closed the rejected transport");
    require (closed.wait_for (3s) == std::future_status::ready,
             "server observed the rejected transport close");
    barrier (winner, "winner retained its authenticated Actor after the loser closed");
    require_validation_counts (
      metrics, {{"accepted", 1}, {"spent", 1}},
      "closing the rejected transport preserved one acceptance and one spent token");
}

void tls_contract ()
{
    dispatch_executor_t executor;
    host_fixture_t fixture (options (), true, true, "udp://127.0.0.1:0", "tls://127.0.0.1:0");
    fixture.session.handle = handle;
    fixture.start ();

    tls_wire_peer_t tls (secure_endpoint (fixture, "tls"));
    tls.send (fixture.runtime, auth_packet, 1, issue ());
    for (;;) {
        const auto frame = tls.read (fixture.runtime);
        if (frame.header.kind () == stream_message_kind_t::control)
            continue;
        require (frame.header.kind () == stream_message_kind_t::response
                   && frame.header.request_seq () == 1 && frame.payload == "\"ok\"",
                 "TLS fallback authenticated before requesting the push");
        break;
    }

    tls.send (fixture.runtime, other_packet, 2, push_command);
    bool saw_reply = false;
    bool saw_push = false;
    while (!saw_reply || !saw_push) {
        const auto frame = tls.read (fixture.runtime);
        if (frame.header.kind () == stream_message_kind_t::control)
            continue;
        if (frame.header.kind () == stream_message_kind_t::response) {
            require (frame.header.request_seq () == 2 && frame.payload == "\"ok\"",
                     "TLS fallback returned the push request reply");
            saw_reply = true;
            continue;
        }
        // On this reliable wire the decoder exposes unreliable fields only for kind 6.
        require (frame.header.kind () == stream_message_kind_t::send
                   && frame.header.packet_name () == push_packet && frame.header.unreliable
                   && frame.header.unreliable->channel == push_channel
                   && frame.header.unreliable->binding_generation == 0
                   && (frame.header.flags () & stream_header_flags_t::payload_compressed)
                        == stream_header_flags_t::none
                   && frame.payload == "\"update\"",
                 "TLS fallback delivered an uncompressed kind-6 push on channel 7");
        saw_push = true;
    }
}

} // namespace zlink::framework::test::stream_connect_tokens
