/* SPDX-License-Identifier: Elastic-2.0 */

#include "runtime_failure_fixture.hpp"
#include "runtime/actors/actor_gateway_runtime.hpp"
#include "runtime/streams/stream_host_service.hpp"

#include <zlink/framework.hpp>
#include <zlink/stream_connector.hpp>
#include <zlink_udp_client.h>
#include <zlink_udp_issuer.h>

#include <boost/asio/ip/tcp.hpp>
#include <boost/asio/ip/udp.hpp>

#include <array>
#include <chrono>
#include <ctime>
#include <iostream>
#include <stdexcept>
#include <thread>

namespace
{
using namespace zlink::framework;
using namespace zlink::framework::detail;
using namespace std::chrono_literals;
namespace connector = zlink::stream_connector;

constexpr std::uint64_t protocol_id = 0x6533;
constexpr std::uint64_t client_id = 99;
constexpr char auth_packet[] = "Authenticate";
using token_t = std::array<std::uint8_t, ZLINK_UDP_CONNECT_TOKEN_BYTES>;

void require (bool condition, const char *description)
{
    if (!condition)
        throw std::runtime_error (description);
}

class session_t final : public packet_stream_session_t
{
  public:
    task_t<void> on_connected (stream_t &) override { co_return; }
    task_t<void> on_disconnected (stream_t &) override { co_return; }
    task_t<void> on_error (stream_t &, const stream_error_t &) override { co_return; }

    task_t<void> on_packet (stream_t &stream, const session_message_context_t &context,
                            const message_t &message) override
    {
        if (context.packet_name == auth_packet) {
            const auto token = message.decode<std::vector<std::uint8_t>> ();
            if (!stream.connect_tokens ().try_verify (token, client_id))
                throw framework_exception_t (framework_error_kind_t::invalid_operation,
                                             "Authentication failed.");
            const auto actor = actor_ref_access_t::make (
              node_rid_t::from_string ("node"), "player", "token-actor", 1);
            co_await stream.actors ().bind (actor).async ();
        }
        co_await stream.reply_packet (message_t::from (std::string ("ok"))).async ();
    }
};

token_t issue (const connect_token_verification_options_t &options)
{
    token_t token{};
    std::array<std::uint8_t, 10> user_data{};
    const auto now = static_cast<std::uint64_t> (std::time (nullptr));
    for (std::size_t i = 0; i < 8; ++i)
        user_data[i] = static_cast<std::uint8_t> (now >> (i * 8));
    const auto *spot = options.spot_address.c_str ();
    std::size_t size = 0;
    require (zlink_udp_issue_connect_token (
               protocol_id, client_id, &spot, 1, user_data.data (), user_data.size (), 30,
               options.key.data (), options.key.size (), token.data (), token.size (), &size) == 0
               && size == token.size (),
             "issue connect token");
    return token;
}

template <typename Visit>
void receive_udp (zlink_udp_client &client, Visit visit, const char *description)
{
    const auto deadline = std::chrono::steady_clock::now () + 3s;
    while (std::chrono::steady_clock::now () < deadline) {
        require (zlink_udp_client_update_now (&client) == 0, "drive UDP transport");
        zlink_udp_event event{};
        while (zlink_udp_client_poll (&client, &event, 1)) {
            const std::unique_ptr<zlink_udp_event, decltype (&zlink_udp_event_release)> release (
              &event, &zlink_udp_event_release);
            require (event.type != ZLINK_UDP_DISCONNECTED, "UDP transport disconnected");
            if (visit (event))
                return;
        }
        std::this_thread::sleep_for (1ms);
    }
    throw std::runtime_error (description);
}

stream_message_kind_t udp_request (zlink_udp_client &client, const stream_runtime_t &runtime,
                                   const char *name, std::uint64_t seq, const std::string &json)
{
    const stream_header_t request (stream_message_kind_t::request, stream_codec_t::json,
                                   stream_header_flags_t::has_request_seq, seq, name);
    const auto frame = runtime.encode_frame (request, zlink::message_t::from (json)).value ();
    require (zlink_udp_client_send (&client, 0, frame.data (), frame.size ()) == 0,
             "submit UDP request");
    stream_message_kind_t kind{};
    receive_udp (
      client,
      [&] (const zlink_udp_event &event) {
          if (event.type != ZLINK_UDP_MESSAGE)
              return false;
          require (event.len >= 6, "received STREAM prefix");
          const auto header_size = static_cast<std::size_t> ((event.data[0] << 8) | event.data[1]);
          require (header_size <= event.len - 6, "received complete STREAM header");
          const auto header = runtime.decode_header ({event.data + 6, event.data + 6 + header_size});
          require (static_cast<bool> (header), "decode STREAM reply");
          if (header.value ().request_seq () != seq)
              return false;
          kind = header.value ().kind ();
          return true;
      },
      "receive UDP request terminal");
    return kind;
}

auto reliable_request (connector::connector_t &client, const char *name, const std::string &json)
{
    connector::packet_t packet;
    packet.name = name;
    packet.codec = connector::codec_t::json;
    packet.payload.assign (json.begin (), json.end ());
    return client.request (std::move (packet)).timeout (2s).submit<std::string> ();
}
} // namespace

int main (int argc, char **argv)
try {
    require (argc == 5, "expected fallback URI, certificate, key and scenario");
    const std::string_view scenario (argv[4]);
    const bool udp_first = scenario == "udp-replay" || scenario == "udp-after-close";
    const bool close_loser = scenario == "udp-after-close" || scenario == "reliable-after-close";
    require (udp_first || close_loser || scenario == "reliable-replay", "unknown scenario");

    const completion_owner_t completion_owner;
    boost::asio::io_context io;
    boost::asio::ip::udp::socket reservation (io, {boost::asio::ip::udp::v4 (), 0});
    const auto address = "127.0.0.1:" + std::to_string (reservation.local_endpoint ().port ());
    reservation.close ();

    service_collection_t services;
    handler_registry_t handlers;
    serializer_registry_t serializers;
    auto builder = zlink::framework::test::runtime_failure_builder ();
    zlink_framework_options_t framework (services, handlers, serializers, builder);
    connect_token_verification_options_t verification;
    verification.enabled = true;
    verification.key.resize (32, 1);
    verification.protocol_id = protocol_id;
    verification.spot_address = address;
    framework.add_stream_node ("game")
      .bind ("udp://" + address)
      .set_fallback_endpoint (argv[1])
      .set_tls_server (argv[2], argv[3], false)
      .set_authentication_packet_name (auth_packet)
      .set_connect_token_verification (verification)
      .register_session ("game");
    framework.apply ();
    bind_stream_serializers (builder, serializers);
    services.add_singleton<actor_gateway_runtime_t> ();
    services.add_factory<session_actor_manager_t> (
      [] (service_provider_t &provider) {
          return std::make_unique<session_actor_manager_t> (
            provider.get_required<actor_gateway_runtime_t> ().manager ());
      },
      service_lifetime_t::scoped);
    auto provider = services.build_provider ();
    provider.get_required<actor_gateway_runtime_t> ().bind_serializers (serializers);
    auto runtime = stream_runtime_t::from (builder);
    session_t session;
    configure_stream_dispatch_executor ();
    struct executor_guard_t
    {
        ~executor_guard_t () { shutdown_stream_dispatch_executor (); }
    } guard;
    zlink::framework::runtime::stream_host_service_t host (
      std::make_shared<zlink::framework::runtime::runtime_failure_collector_t> (),
      runtime, runtime.snapshots (),
      {{"game", [&] (service_provider_t &) -> packet_stream_session_t & { return session; }}},
      1s);
    host.start (provider).result ().value ();

    const auto token = issue (verification);
    const auto json = nlohmann::json (token).dump ();
    std::unique_ptr<zlink_udp_client, decltype (&zlink_udp_client_destroy)> udp (
      zlink_udp_client_create (protocol_id, client_id), &zlink_udp_client_destroy);
    require (udp && zlink_udp_client_connect (udp.get (), token.data (), token.size ()) == 0,
             "submit UDP connect");
    receive_udp (*udp, [] (const auto &event) { return event.type == ZLINK_UDP_CONNECTED; },
                 "establish UDP transport");

    connector::connector_options_t options;
    options.endpoint = argv[1];
    options.reconnect.enabled = false;
    options.skip_server_certificate_validation = true;
    auto reliable = connector::connector_factory_t::create (options);
    const auto connected = reliable.connect ();
    if (!connected)
        throw std::runtime_error (connected.error ()->message);
    std::cout << "PASS both transports connected before authentication\n";

    if (udp_first) {
        if (close_loser)
            reliable.close ();
        require (udp_request (*udp, runtime, auth_packet, 1, json) == stream_message_kind_t::response,
                 "UDP authentication must accept an unspent token");
        if (!close_loser) {
            require (udp_request (*udp, runtime, "Barrier", 2, "{}")
                       == stream_message_kind_t::response,
                     "UDP authentication handler completed");
            const auto replay = reliable_request (reliable, auth_packet, json);
            require (!replay && replay.error ()->code == connector::error_code_t::remote_error
                       && replay.error ()->message.find ("Authentication failed.") != std::string::npos,
                     "reliable authentication must reject the token committed by UDP");
        }
    } else {
        if (close_loser)
            udp.reset ();
        const auto accepted = reliable_request (reliable, auth_packet, json);
        require (accepted && accepted.value () == "ok",
                 "reliable authentication must accept an unspent token");
        if (!close_loser) {
            require (static_cast<bool> (reliable_request (reliable, "Barrier", "{}")),
                     "reliable authentication handler completed");
            require (udp_request (*udp, runtime, auth_packet, 1, json) == stream_message_kind_t::error,
                     "UDP authentication must reject the token committed by the reliable transport");
        }
    }
    reliable.close ();
    udp.reset ();
    host.stop ();
    std::cout << "PASS " << scenario << '\n';
}
catch (const std::exception &error) {
    std::cerr << error.what () << '\n';
    return 1;
}
