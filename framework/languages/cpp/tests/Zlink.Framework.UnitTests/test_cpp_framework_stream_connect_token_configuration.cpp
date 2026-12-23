/* SPDX-License-Identifier: Elastic-2.0 */
#include "stream_connect_token_fixture.hpp"

#include "host_lifecycle_wait.hpp"
#include "metric_test_reader.hpp"
#include "runtime_failure_fixture.hpp"
#include <zlink/framework.hpp>

#include <future>
#include <iostream>
#include <map>
#include <mutex>
#include <set>

namespace zlink::framework::test::stream_connect_tokens
{
namespace
{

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

task_t<void>
verify_token (stream_t &active, const session_message_context_t &, const message_t &message)
{
    const auto token = message.decode<std::vector<std::uint8_t>> ();
    if (!active.connect_tokens ().try_verify (token, client_id))
        throw framework_exception_t (framework_error_kind_t::invalid_operation,
                                     "Authentication failed.");
    co_await active.reply_packet (message_t::from (std::string ("ok"))).async ();
}

constexpr char push_packet[] = "UnreliablePush";
using packet_names_t = std::multiset<std::string>;

class packet_log_t
{
  public:
    void add (std::string name)
    {
        const std::lock_guard lock (_mutex);
        _names.insert (std::move (name));
    }
    packet_names_t names () const
    {
        const std::lock_guard lock (_mutex);
        return _names;
    }

  private:
    mutable std::mutex _mutex;
    packet_names_t _names;
};

struct unreliable_probe_t
{
    bool verify = false;
    packet_log_t received;
    std::uint8_t next_channel = 0;
};

// Every request first answers with an unreliable push that carries the request's packet name.
task_t<void> handle_unreliable_probe (stream_t &active,
                                      const session_message_context_t &context,
                                      const message_t &message,
                                      unreliable_probe_t &probe)
{
    const auto name = context.packet_name;
    probe.received.add (name);
    if (!context.can_reply)
        co_return;
    co_await active.write_packet (message_t::from (name))
      .packet_name (push_packet)
      .unreliable (probe.next_channel++)
      .async ();
    if (name == auth_packet && probe.verify)
        co_await authenticate_and_bind (active, message.decode<std::vector<std::uint8_t>> ());
    else
        co_await active.reply_packet (message_t::from (std::string ("ok"))).async ();
}

int unreliable_drops (metric_test::provider_t &metrics)
{
    int drops = 0;
    for (const auto &point : metrics.collect_fields ("zlink.stream.unreliable.dropped"))
        drops += std::stoi (point.at ("value"));
    return drops;
}

} // namespace

void unreliable_before_bind (bool verify)
{
    dispatch_executor_t executor;
    metric_test::provider_t metrics;
    unreliable_probe_t probe;
    probe.verify = verify;
    packet_log_t pushed;
    auto verification = options ();
    verification.enabled = verify;
    host_fixture_t fixture (std::move (verification), true, true);
    fixture.host.bind_monitoring (runtime_failure_monitoring ());
    fixture.session.handle = [&probe] (stream_t &active, const session_message_context_t &context,
                                       const message_t &message) {
        return handle_unreliable_probe (active, context, message, probe);
    };
    fixture.start ();

    connector::connector_options_t client_options;
    client_options.endpoint = fixture.endpoint ();
    client_options.skip_server_certificate_validation = true;
    client_options.reconnect.enabled = false;
    client_options.dispatch_mode = connector::dispatch_mode_t::immediate;
    auto client = connect (std::move (client_options));
    auto subscription = client.on<std::string> (
      push_packet, [&pushed] (const auto &message) { pushed.add (message.payload); });
    const auto send_unreliable = [&client] (const char *name) {
        client
          .send (connector::packet_t{
            .name = name, .codec = connector::codec_t::json, .payload = {'{', '}'}})
          .unreliable (1)
          .submit ();
    };
    const auto request = [&client] (const char *name) {
        const auto reply = request_json (client, name, "{}");
        require (reply && reply.value () == "ok", std::string ("reliable request served: ") + name);
    };

    send_unreliable ("Early");
    require (host_lifecycle::wait_until (
               [&] {
                   return verify ? unreliable_drops (metrics) == 1
                                 : probe.received.names ().contains ("Early");
               },
               3s),
             "unreliable packet sent before bind reached its end");
    request (other_packet);
    const auto login = authenticate (client, auth_packet, issue ());
    require (login && login.value () == "ok", "authentication request served");
    send_unreliable ("Late");
    require (host_lifecycle::wait_until (
               [&] { return probe.received.names ().contains ("Late"); }, 3s),
             "unreliable packet sent after bind reached the handler");
    request ("Final");

    packet_names_t expected_packets{other_packet, auth_packet, "Late", "Final"};
    packet_names_t expected_pushes{"Final"};
    if (!verify) {
        expected_packets.insert ("Early");
        expected_pushes.insert (other_packet);
        expected_pushes.insert (auth_packet);
    }
    require (host_lifecycle::wait_until ([&] { return pushed.names () == expected_pushes; }, 3s),
             "client received the expected unreliable pushes");
    require (probe.received.names () == expected_packets,
             "handler received the expected unreliable packets");
    require (unreliable_drops (metrics) == (verify ? 3 : 0),
             "metric counted one receive drop and two send drops before bind");
    client.close ();
    fixture.host.stop ();
}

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
    // One server instance keeps one consumption record: a TLS node
    // and a WSS node with the same Spot address, key and protocol ID share a pending reservation.
    dispatch_executor_t executor;
    task_completion_source_t<void> reserved;
    task_completion_source_t<void> release;
    host_fixture_t fixture (options (), true, true, {}, {}, true);
    fixture.session.handle = [&] (stream_t &active, const session_message_context_t &,
                                  const message_t &message) -> task_t<void> {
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
        return [actor_id] (stream_t &active, const session_message_context_t &,
                           const message_t &message) -> task_t<void> {
            const auto token = message.decode<std::vector<std::uint8_t>> ();
            if (!token.empty ())
                co_await authenticate_and_bind (active, token, actor_id);
            else
                co_await active.reply_packet (message_t::from (std::string ("ok"))).async ();
        };
    };
    fixture.session.handle = login ("tls-player");
    fixture.websocket_session.handle = login ("wss-player");
    fixture.start ();

    const auto token = issue ();
    const auto endpoint = fixture.endpoint ();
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
        reject_replay (connect (fixture.fallback_endpoint (), true));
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
    invalid = options ();
    invalid.spot_address = "[fe80::1%1]:7000";
    reject (std::move (invalid), "startup rejected an IPv6 address with a scope");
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
