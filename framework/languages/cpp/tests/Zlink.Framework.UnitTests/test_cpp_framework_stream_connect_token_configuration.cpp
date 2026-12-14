/* SPDX-License-Identifier: Elastic-2.0 */
#include "stream_connect_token_fixture.hpp"

#include "loopback_tcp_endpoint.hpp"
#include "metric_test_reader.hpp"
#include "runtime_failure_fixture.hpp"
#include "runtime/diagnostics/listener_status_registry.hpp"
#include "runtime/streams/stream_host_service.hpp"
#include <zlink/framework.hpp>
#include <zlink/stream_connector.hpp>

#include <future>
#include <iostream>
#include <map>

namespace zlink::framework::test::stream_connect_tokens
{
namespace
{

namespace connector = zlink::stream_connector;
constexpr char websocket_node_name[] = "connect-token-websocket";
constexpr char websocket_session_name[] = "token-session-websocket";

class host_fixture_t
{
  public:
    // With websocket_peer, a second node binds WSS alongside the first
    // node with the same verification settings.
    explicit host_fixture_t (connect_token_verification_options_t verification,
                             bool authentication_name = true,
                             bool tls = false,
                             std::string bind_endpoint = {},
                             std::string fallback_endpoint = {},
                             bool websocket_peer = false) :
        runtime (make_runtime (std::move (verification),
                               authentication_name,
                               tls,
                               std::move (bind_endpoint),
                               std::move (fallback_endpoint),
                               websocket_peer)),
        host (std::make_shared<runtime::runtime_failure_collector_t> (),
              runtime,
              runtime.snapshots (),
              {{"token-session",
                [this] (service_provider_t &) -> packet_stream_session_t & { return session; }},
               {websocket_session_name,
                [this] (service_provider_t &) -> packet_stream_session_t & {
                    return websocket_session;
                }}},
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

    void start () { host.start (_provider).result ().value (); }

  private:
    detail::stream_runtime_t make_runtime (connect_token_verification_options_t verification,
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
              .set_tls_server (ZLINK_FRAMEWORK_STREAM_TEST_CERT, ZLINK_FRAMEWORK_STREAM_TEST_KEY,
                               false)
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

    service_collection_t _services;
    service_provider_t _provider;
    serializer_registry_t _serializers;

  public:
    session_t session;
    session_t websocket_session;
    detail::stream_runtime_t runtime;
    std::shared_ptr<runtime::listener_status_registry_t> listeners =
      std::make_shared<runtime::listener_status_registry_t> ();
    runtime::stream_host_service_t host;
};

void reject (connect_token_verification_options_t verification,
             std::string_view description,
             bool authentication_name = true)
{
    host_fixture_t fixture (std::move (verification), authentication_name);
    try {
        fixture.start ();
    }
    catch (const framework_exception_t &error) {
        require (error.kind () == framework_error_kind_t::protocol_error, description);
        return;
    }
    require (false, description);
}

connector::connector_t connect (std::string endpoint, bool secure, const char *ca = nullptr)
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
    auto client = connector::connector_factory_t::create (client_options);
    const auto result = client.connect ();
    if (!result)
        throw std::runtime_error ("Connect to " + client_options.endpoint + ": "
                                  + result.error ()->message);
    return client;
}

connector::connector_t connect (host_fixture_t &fixture, const char *node, bool secure)
{
    return connect (tests::listener_endpoint (*fixture.listeners, listener_kind_t::stream, node),
                    secure);
}

auto request_json (connector::connector_t &client, const char *name, std::string_view json)
{
    connector::packet_t packet;
    packet.name = name;
    packet.codec = connector::codec_t::json;
    packet.payload.assign (json.begin (), json.end ());
    return client.request (std::move (packet)).timeout (3s).submit<std::string> ();
}

auto authenticate (connector::connector_t &client, const char *name, const token_t &token)
{
    return request_json (client, name, nlohmann::json (token).dump ());
}

task_t<void> verify_token (stream_t &active, const message_t &message)
{
    const auto token = message.decode<std::vector<std::uint8_t>> ();
    if (!active.connect_tokens ().try_verify (token, client_id))
        throw framework_exception_t (framework_error_kind_t::invalid_operation,
                                     "Authentication failed.");
    co_await active.reply_packet (message_t::from (std::string ("ok"))).async ();
}

struct dispatch_executor_t
{
    dispatch_executor_t () { detail::configure_stream_dispatch_executor (); }
    ~dispatch_executor_t () { detail::shutdown_stream_dispatch_executor (); }
};

} // namespace

void wire (bool tls)
{
    dispatch_executor_t executor;
    host_fixture_t fixture (options (), true, tls);
    fixture.session.handle = verify_token;
    fixture.start ();
    auto client = connect (fixture, node_name, tls);
    const auto current = issue ();
    const auto successful = authenticate (client, auth_packet, current);
    require (successful && successful.value () == "ok",
             "STREAM ingress accepted the configured authentication request");
    const auto error = authenticate (client, auth_packet, issue (3));
    const auto outside = authenticate (client, other_packet, current);
    require (!error && error.error ()->code == connector::error_code_t::remote_error && !outside
               && outside.error ()->code == connector::error_code_t::remote_error
               && error.error ()->message == outside.error ()->message
               && error.error ()->message.find ("Authentication failed.") != std::string::npos
               && error.error ()->message.find ("invalid_or_expired") == std::string::npos,
             "STREAM ingress returned the same authentication error for both failures");
    client.close ();
    fixture.host.stop ();
}

void shared_record ()
{
    // One server instance keeps one consumption record (02-udp-transport.md:87,115): a TLS node
    // and a WSS node with the same Spot address, key and protocol ID share a pending reservation.
    dispatch_executor_t executor;
    task_completion_source_t<void> reserved;
    task_completion_source_t<void> release;
    host_fixture_t fixture (options (), true, true, {}, {}, true);
    fixture.session.handle = [&] (stream_t &active, const message_t &message) -> task_t<void> {
        const auto presented = message.decode<std::vector<std::uint8_t>> ();
        if (!active.connect_tokens ().try_verify (presented, client_id))
            throw framework_exception_t (framework_error_kind_t::invalid_operation,
                                         "Authentication failed.");
        reserved.complete (result_t<void>::success ());
        co_await release.task ();
        co_await active.reply_packet (message_t::from (std::string ("ok"))).async ();
    };
    fixture.websocket_session.handle = verify_token;
    fixture.start ();
    const auto token = issue ();
    auto tls = connect (fixture, node_name, true);
    auto websocket = connect (fixture, websocket_node_name, true);
    auto first =
      std::async (std::launch::async, [&] { return authenticate (tls, auth_packet, token); });
    const auto entered = reserved.task ().result_for (3s);
    if (!entered || !*entered) {
        release.complete (result_t<void>::success ());
        require (false, "TLS node reserved the token");
    }
    const auto spent = authenticate (websocket, auth_packet, token);
    release.complete (result_t<void>::success ());
    const auto accepted = first.get ();
    require (accepted && accepted.value () == "ok", "TLS node accepted the token");
    if (spent && spent.value () == "ok")
        throw std::runtime_error ("WSS node accepted the token reserved by TLS");
    require (!spent && spent.error ()->code == connector::error_code_t::remote_error
               && spent.error ()->message.find ("Authentication failed.") != std::string::npos,
             "WSS node of the same server rejected the token the TLS node reserved");
    websocket.close ();
    tls.close ();
    fixture.host.stop ();
}

void shared_record_committed (bool quic)
{
    dispatch_executor_t executor;
    metric_test::provider_t metrics;
    host_fixture_t fixture (options (), true, true, quic ? "udp://127.0.0.1:0" : "",
                            quic ? "tls://127.0.0.1:0" : "", true);
    fixture.host.bind_monitoring (runtime_failure_monitoring ());
    const auto login = [] (const char *actor_id) {
        return [actor_id] (stream_t &active, const message_t &message) -> task_t<void> {
            const auto token = message.decode<std::vector<std::uint8_t>> ();
            if (!token.empty ()) {
                if (!active.connect_tokens ().try_verify (token, client_id))
                    throw framework_exception_t (framework_error_kind_t::invalid_operation,
                                                 "Authentication failed.");
                const auto actor = detail::actor_ref_access_t::make (
                  node_rid_t::from_string ("token-actor-owner"), "PlayerActor", actor_id, 1);
                co_await active.actors ().bind (actor).async ();
            }
            co_await active.reply_packet (message_t::from (std::string ("ok"))).async ();
        };
    };
    fixture.session.handle = login ("tls-player");
    fixture.websocket_session.handle = login ("wss-player");
    fixture.start ();

    const auto token = issue ();
    const auto endpoint =
      tests::listener_endpoint (*fixture.listeners, listener_kind_t::stream, node_name);
    if (quic)
        require (endpoint.starts_with ("udp://"), "Framework started the UDP listener");
    auto first = connect (endpoint, !quic, quic ? ZLINK_FRAMEWORK_STREAM_TEST_CERT : nullptr);
    const auto accepted = authenticate (first, auth_packet, token);
    require (accepted && accepted.value () == "ok",
             "First node verified the token and bound the Actor");
    // A reply can reach the client before authentication finishes. The next handler on
    // the same session runs after the authentication handler completes and commits.
    const auto completed = first.request (std::vector<std::uint8_t>{})
                             .packet_name (other_packet)
                             .timeout (3s)
                             .submit<std::string> ();
    require (completed && completed.value () == "ok", "First authentication handler completed");
    first.close ();

    const auto reject_replay = [&] (connector::connector_t client) {
        const auto replay = authenticate (client, auth_packet, token);
        require (!replay && replay.error ()->code == connector::error_code_t::remote_error
                   && replay.error ()->message.find ("Authentication failed.") != std::string::npos,
                 "Secure listener rejected the committed token");
        client.close ();
    };
    if (quic)
        reject_replay (connect (runtime::stream_host_service_test_access_t::fallback_endpoint (
                                  fixture.host),
                               true));
    reject_replay (connect (fixture, websocket_node_name, true));

    std::map<std::string, int> counts;
    for (const auto &point : metrics.collect_fields ("zlink.stream.connect_token.validations"))
        counts[point.at ("result")] += std::stoi (point.at ("value"));
    require (counts == std::map<std::string, int>{{"accepted", 1}, {"spent", quic ? 2 : 1}},
             "Validation metrics recorded one acceptance and every replay as spent");
    fixture.host.stop ();
}

void quic_login (const char *endpoint, const char *ca, const char *name, const char *json)
{
    if (!std::string_view (endpoint).starts_with ("udp://"))
        throw std::runtime_error ("Expected UDP endpoint");
    auto client = connect (endpoint, false, ca);
    const auto reply = request_json (client, name, json);
    if (!reply)
        throw std::runtime_error (reply.error ()->message);
    const auto completed = request_json (client, "Barrier", "{}");
    if (!completed || completed.value () != "ready")
        throw std::runtime_error ("Authentication handler did not complete");
    std::cout << reply.value () << '\n';
    client.close ();
}

void configuration ()
{
    const auto reject_udp = [] (connect_token_verification_options_t verification, std::string bind,
                                std::string fallback, std::string_view expected) {
        host_fixture_t fixture (std::move (verification), true, false, std::move (bind),
                                std::move (fallback));
        try {
            fixture.start ();
        }
        catch (const framework_exception_t &error) {
            const std::string_view message (error.what ());
            require (error.kind () == framework_error_kind_t::protocol_error
                       && message.find (expected) != std::string_view::npos
                       && message.find (std::string (31, 'K')) == std::string_view::npos,
                     "UDP configuration reports '" + std::string (expected) + "' without the key");
            return;
        }
        require (false, "invalid UDP configuration was accepted");
    };
    for (const bool quic : {false, true}) {
        host_fixture_t fixture (options (), true, false,
                                quic ? "udp://127.0.0.1:0" : "tls://127.0.0.1:0",
                                quic ? "tls://127.0.0.1:0" : "");
        try {
            fixture.start ();
        }
        catch (const framework_exception_t &error) {
            require (std::string_view (error.what ())
                         == "STREAM TLS endpoint requires certificate and private key",
                     "Secure STREAM reports the missing certificate and key");
            continue;
        }
        require (false, "Secure STREAM started without a certificate and key");
    }
    auto udp = options ();
    udp.key.assign (31, 'K');
    reject_udp (udp, "udp://127.0.0.1:0", "tls://127.0.0.1:0", "verification settings");
    udp = options ();
    udp.enabled = false;
    reject_udp (udp, "udp://127.0.0.1:0", "tls://127.0.0.1:0",
                "requires connect token verification");
    reject_udp (options (), "udp://127.0.0.1:0", "tcp://127.0.0.1:0", "TLS or WSS");
    reject_udp (options (), "udp://127.0.0.1:0", {}, "TLS or WSS");
    // Schemes are case-insensitive, so the same rules apply to the uppercase forms.
    reject_udp (options (), "UDP://127.0.0.1:0", "TCP://127.0.0.1:0", "TLS or WSS");
    reject_udp (options (), "TCP://127.0.0.1:0", "TLS://127.0.0.1:0", "requires a UDP bind");
    reject_udp (options (), "tcp://127.0.0.1:0", "tls://127.0.0.1:0", "requires a UDP bind");
    auto invalid = options ();
    invalid.key.clear ();
    reject (std::move (invalid), "startup rejected a missing current key");
    invalid = options ();
    invalid.previous_key.emplace ();
    reject (std::move (invalid), "startup rejected an explicitly empty previous key");
    invalid = options ();
    invalid.protocol_id.reset ();
    reject (std::move (invalid), "startup rejected a missing protocol ID");
    invalid = options ();
    invalid.spot_address = "localhost:4321";
    reject (std::move (invalid), "startup rejected a hostname");
    invalid = options ();
    invalid.spot_address = "[0:0:0:0:0:0:0:1]:4321";
    reject (std::move (invalid), "startup rejected a noncanonical IPv6 address");
    reject (options (), "startup rejected a missing authentication packet name", false);
    invalid = options ();
    invalid.previous_key.reset ();
    invalid.spot_address = "[::1]:4321";
    host_fixture_t valid (std::move (invalid));
    require (detail::connect_token_verification_t::start (valid.runtime.snapshots ().front (),
                                                          valid.runtime.dispatch_options_ref (), {})
               != nullptr,
             "startup validation accepted canonical IPv6 and omitted previous key");
}

} // namespace zlink::framework::test::stream_connect_tokens
