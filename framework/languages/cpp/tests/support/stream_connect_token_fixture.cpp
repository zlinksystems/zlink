/* SPDX-License-Identifier: Elastic-2.0 */
#include "stream_connect_token_fixture.hpp"

#include "runtime_failure_fixture.hpp"
#include "loopback_tcp_endpoint.hpp"
#include "runtime/diagnostics/dispatch_options_access.hpp"
#include <zlink/framework.hpp>
#include <zlink_udp_issuer.h>

#define BOOST_DLL_USE_STD_FS
#include <boost/dll/shared_library.hpp>

#include <algorithm>
#include <cstdlib>
#include <ctime>
#include <iostream>

namespace zlink::framework::test::stream_connect_tokens
{
namespace
{

detail::stream_runtime_t
make_runtime (serializer_registry_t &serializers, bool enabled, std::optional<logger_t<>> logger)
{
    service_collection_t services;
    handler_registry_t handlers;
    auto builder = runtime_failure_builder ();
    dispatch_options_t dispatch;
    detail::dispatch_options_access_t::set_logger (dispatch, std::move (logger));
    zlink_framework_options_t framework (services, handlers, serializers, builder);
    auto verification = options ();
    verification.enabled = enabled;
    framework.add_stream_node (node_name)
      .bind ("tcp://127.0.0.1:0")
      .set_authentication_packet_name (auth_packet)
      .set_connect_token_verification (std::move (verification))
      .register_session ("token-session");
    framework.apply ();
    detail::apply_dispatch_options (builder, dispatch);
    detail::bind_stream_serializers (builder, serializers);
    return detail::stream_runtime_t::from (builder);
}

const auto &native_issuer ()
{
    static const auto issuer = [] {
        const char *directory = std::getenv ("ZLINK_UDP_NATIVE_DIR");
        if (!directory || !*directory)
            throw std::runtime_error (
              "Set ZLINK_UDP_NATIVE_DIR to the native UDP issuer directory");
        return boost::dll::shared_library (std::filesystem::path (directory) / "zlink_udp_issuer",
                                           boost::dll::load_mode::append_decorations);
    }();
    return issuer.get<std::remove_pointer_t<decltype (&zlink_udp_issue_connect_token)>> (
      "zlink_udp_issue_connect_token");
}

} // namespace

void require (bool condition, std::string_view description)
{
    if (!condition)
        throw std::runtime_error (std::string (description));
    std::cout << description << '\n';
}

connect_token_verification_options_t options ()
{
    return {.enabled = true,
            .key = std::vector<std::uint8_t> (32, 1),
            .previous_key = std::vector<std::uint8_t> (32, 2),
            .protocol_id = protocol_id,
            .spot_address = spot_address};
}

token_t issue (std::uint8_t key,
               const char *address,
               std::chrono::seconds issued_offset,
               std::uint32_t lifetime)
{
    constexpr auto payload_size = 3u;
    std::array<std::uint8_t, 10 + payload_size> user_data{};
    // Use netcode's whole-second clock for the authenticated issue time.
    const auto issued_at =
      static_cast<std::uint64_t> (std::time (nullptr) + issued_offset.count ());
    for (std::size_t index = 0; index < sizeof (issued_at); ++index)
        user_data[index] = static_cast<std::uint8_t> (issued_at >> (8 * index));
    user_data[8] = payload_size;
    user_data[10] = 0x12;
    user_data[11] = 0x34;
    user_data[12] = 0x56;
    std::array<std::uint8_t, 32> key_bytes;
    key_bytes.fill (key);
    token_t token;
    std::size_t size = 0;
    const auto result = native_issuer () (protocol_id, client_id, &address, 1, user_data.data (),
                                          user_data.size (), lifetime, key_bytes.data (),
                                          key_bytes.size (), token.data (), token.size (), &size);
    key_bytes.fill (0);
    if (result != ZLINK_UDP_ISSUE_OK || size != token.size ())
        throw std::runtime_error ("Native test issuer did not produce a token");
    return token;
}

host_fixture_t::host_fixture_t (connect_token_verification_options_t verification,
                                bool authentication_name,
                                bool tls,
                                std::string bind_endpoint,
                                std::string fallback_endpoint,
                                bool websocket_peer) :
    runtime (make_runtime (std::move (verification),
                           authentication_name,
                           tls,
                           std::move (bind_endpoint),
                           std::move (fallback_endpoint),
                           websocket_peer)),
    host (
      std::make_shared<runtime::runtime_failure_collector_t> (),
      runtime,
      runtime.snapshots (),
      {{"token-session",
        [this] (service_provider_t &) -> packet_stream_session_t & { return session; }},
       {websocket_session_name,
        [this] (service_provider_t &) -> packet_stream_session_t & { return websocket_session; }}},
      1s,
      nullptr,
      {},
      listeners)
{
    _services.add_singleton<detail::actor_gateway_runtime_t> ();
    _services.add_factory<session_actor_manager_t> (
      [] (service_provider_t &provider) {
          return std::make_unique<session_actor_manager_t> (
            provider.get_required<detail::actor_gateway_runtime_t> ().manager ());
      },
      service_lifetime_t::scoped);
    _provider = _services.build_provider ();
    _provider.get_required<detail::actor_gateway_runtime_t> ().bind_serializers (_serializers);
}

detail::stream_runtime_t
host_fixture_t::make_runtime (connect_token_verification_options_t verification,
                              bool authentication_name,
                              bool tls,
                              std::string bind_endpoint,
                              std::string fallback_endpoint,
                              bool websocket_peer)
{
    auto builder = runtime_failure_builder ();
    handler_registry_t handlers;
    zlink_framework_options_t framework (_services, handlers, _serializers, builder);
    if (websocket_peer)
        framework.add_stream_node (websocket_node_name)
          .bind ("wss://127.0.0.1:0")
          .set_tls_server (ZLINK_FRAMEWORK_STREAM_TEST_CERT, ZLINK_FRAMEWORK_STREAM_TEST_KEY, false)
          .set_connect_token_verification (verification)
          .set_authentication_packet_name (auth_packet)
          .register_session (websocket_session_name);
    auto node = framework.add_stream_node (node_name);
    if (bind_endpoint.empty ())
        bind_endpoint = tls ? "tls://127.0.0.1:0" : "ws://127.0.0.1:0";
    node.bind (std::move (bind_endpoint))
      .set_fallback_endpoint (std::move (fallback_endpoint))
      .set_connect_token_verification (std::move (verification))
      .register_session ("token-session");
    if (authentication_name)
        node.set_authentication_packet_name (auth_packet);
    if (tls)
        node.set_tls_server (ZLINK_FRAMEWORK_STREAM_TEST_CERT, ZLINK_FRAMEWORK_STREAM_TEST_KEY,
                             false);
    framework.apply ();
    detail::bind_stream_serializers (builder, _serializers);
    return detail::stream_runtime_t::from (builder);
}

std::string host_fixture_t::endpoint (const char *node) const
{
    return tests::listener_endpoint (*listeners, listener_kind_t::stream, node);
}

std::string host_fixture_t::fallback_endpoint ()
{
    return runtime::stream_host_service_test_access_t::fallback_endpoint (host);
}

connector::connector_t connect (std::string endpoint, bool secure, const char *ca)
{
    connector::connector_options_t client_options;
    client_options.endpoint = std::move (endpoint);
    if (ca) {
        client_options.ca_certificate_path = ca;
        client_options.server_name = "localhost";
        client_options.heartbeat.enabled = false;
    }
    client_options.reconnect.enabled = false;
    client_options.skip_server_certificate_validation = secure;
    return connect (std::move (client_options));
}

connector::connector_t connect (connector::connector_options_t client_options)
{
    auto client = connector::connector_factory_t::create (client_options);
    const auto result = client.connect ();
    if (!result)
        throw std::runtime_error ("Connect to " + client_options.endpoint + ": "
                                  + result.error ()->message);
    return client;
}

connector::connector_t connect (host_fixture_t &fixture, const char *node, bool secure)
{
    return connect (fixture.endpoint (node), secure);
}

connector::result_t<std::string>
request_json (connector::connector_t &client, const char *name, std::string_view json)
{
    connector::packet_t packet;
    packet.name = name;
    packet.codec = connector::codec_t::json;
    packet.payload.assign (json.begin (), json.end ());
    return client.request (std::move (packet)).timeout (3s).submit<std::string> ();
}

connector::result_t<std::string>
authenticate (connector::connector_t &client, const char *name, const token_t &token)
{
    return request_json (client, name, nlohmann::json (token).dump ());
}

task_t<void>
authenticate_and_bind (stream_t &active, std::vector<std::uint8_t> token, const char *actor_id)
{
    if (!active.connect_tokens ().try_verify (token, client_id))
        throw framework_exception_t (framework_error_kind_t::invalid_operation,
                                     "Authentication failed.");
    const auto actor = detail::actor_ref_access_t::make (
      node_rid_t::from_string ("token-actor-owner"), "PlayerActor", actor_id, 1);
    co_await active.actors ().bind (actor).async ();
    co_await active.reply_packet (message_t::from (std::string ("ok"))).async ();
}

fixture_t::fixture_t (bool enabled, std::optional<logger_t<>> logger) :
    _runtime (make_runtime (_serializers, enabled, std::move (logger))),
    _verification (detail::connect_token_verification_t::start (_runtime.snapshots ().front (),
                                                                _runtime.dispatch_options_ref (),
                                                                runtime_failure_monitoring ()))
{
    detail::configure_stream_dispatch_executor ();
    gateway.weak_state ().lock ()->serializers = &_serializers;
}

fixture_t::~fixture_t ()
{
    detail::shutdown_stream_dispatch_executor ();
}

stream_t fixture_t::open (std::function<void ()> count_stale)
{
    auto stream = _runtime.open_session (node_name, {}, _verification);
    _runtime.attach_unreliable_receive (stream, std::move (count_stale));
    auto manager = std::make_unique<session_actor_manager_t> (gateway.manager ());
    detail::session_actor_manager_access_t::attach (*manager, stream);
    _managers.push_back (std::move (manager));
    return stream;
}

actor_ref_t fixture_t::actor ()
{
    return detail::actor_ref_access_t::make (node_rid_t::from_string ("token-actor-owner"),
                                             "PlayerActor", "actor-" + std::to_string (++_actor_id),
                                             1);
}

task_t<void> fixture_t::dispatch (stream_t &stream,
                                  session_t &session,
                                  bool authentication,
                                  std::shared_ptr<void> admission_lease)
{
    const detail::stream_header_t request (detail::stream_message_kind_t::request,
                                           stream_codec_t::json,
                                           detail::stream_header_flags_t::has_request_seq, 1,
                                           authentication ? auth_packet : other_packet, {});
    auto completion = std::make_shared<task_completion_source_t<void>> ();
    _runtime
      .dispatch_packet_async (
        session, stream, request, zlink::message_t::from ("{}"),
        [completion] (const result_t<void> &result) { completion->complete (result); }, {}, {},
        std::move (admission_lease), {}, {}, authentication)
      .value ();
    return completion->task ();
}

bool fixture_t::unreliable_written (stream_t &stream)
{
    const auto written = [&] {
        return std::ranges::count_if (_runtime.written_headers (stream), [] (const auto &header) {
            return header.unreliable.has_value ();
        });
    };
    const auto before = written ();
    stream.write_packet (message_t::from (std::string ("state")))
      .unreliable (0)
      .async ()
      .result ()
      .value ();
    return written () != before;
}

bool fixture_t::actor_pushes_written (stream_t &stream, const actor_ref_t &actor)
{
    const auto written = [&] {
        return std::ranges::count_if (_runtime.written_headers (stream), [] (const auto &header) {
            return header.kind () == detail::stream_message_kind_t::send && header.actor_slot ();
        });
    };
    const auto before = written ();
    for (const bool unreliable : {false, true}) {
        try {
            auto call = gateway.actor_context (actor).bound_session ().send (std::string ("push"));
            if (unreliable)
                call.unreliable (0);
            (void) call.async ().result ();
        }
        catch (const framework_exception_t &) {
            // An Actor without a bound session rejects the push.
        }
    }
    const auto pushes = written () - before;
    require (pushes == 0 || pushes == 2, "reliable and unreliable Actor pushes agree");
    return pushes == 2;
}

} // namespace zlink::framework::test::stream_connect_tokens
