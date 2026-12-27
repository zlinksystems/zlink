/* SPDX-License-Identifier: Elastic-2.0 */

/* C++ cross-language host (G6).
 *
 * One binary with the same role modes the .NET `Zlink.Framework.TestHost`
 * exposes, so every producer/consumer direction runs against the other
 * language's real public package: channel request/send, fanout publish and
 * subscribe, and STREAM session frames. Payload shape and packet identity
 * follow the common contract — a JSON body with the DTO's field names and the
 * packet name from `static constexpr packet_name`, which is the type name the
 * other languages resolve by default. */

#include <zlink/framework.hpp>
#ifdef ZLINK_CROSS_LANG_WITH_ETCD
#include <zlink/locations/etcd.hpp>
#endif
#include <zlink/locations/redis.hpp>
#include <zlink/stream_connector.hpp>
#include <zlink/stream_connector/codecs/auto_codec.hpp>

#include "runtime/locations/live_location_reader.hpp"
#include "runtime/locations/location_runtime.hpp"
#include "runtime/mesh/raw_mesh_node_owner.hpp"
#include "runtime/protocol/service_wire_codec.hpp"

#include <nlohmann/json.hpp>
#include <zlink/json.hpp>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <fstream>
#include <iostream>
#include <limits>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <stdexcept>
#include <string>
#include <thread>
#include <variant>
#include <vector>

namespace fw = zlink::framework;
namespace runtime = zlink::framework::runtime;

#include "actor_destroy_host.hpp"
#include "login_admission.hpp"
#include "login_admission_queue.hpp"
#include "outage_location_store.hpp"
#include "sealed_join_observation.hpp"

namespace
{

std::string host_from_tcp_endpoint (const std::string &endpoint)
{
    const auto start = endpoint.rfind ("tcp://", 0) == 0 ? 6U : 0U;
    const auto separator = endpoint.rfind (':');
    if (separator == std::string::npos || separator <= start)
        throw std::invalid_argument ("ClientServer endpoint must use tcp://host:port");
    return endpoint.substr (start, separator - start);
}

std::uint16_t port_from_tcp_endpoint (const std::string &endpoint)
{
    const auto separator = endpoint.rfind (':');
    if (separator == std::string::npos || separator + 1 >= endpoint.size ())
        throw std::invalid_argument ("ClientServer endpoint must use tcp://host:port");
    const auto value = std::stoul (endpoint.substr (separator + 1));
    if (value == 0 || value > 65535)
        throw std::invalid_argument ("ClientServer endpoint port is out of range");
    return static_cast<std::uint16_t> (value);
}

/* Cross-language DTOs. The names match the .NET TestHost records and the Node
 * classes: both languages derive the packet name from the type name. */
struct test_host_profile_request_t
{
    static constexpr const char *packet_name = "TestHostProfileRequest";
    std::string value;
};

struct test_host_profile_reply_t
{
    static constexpr const char *packet_name = "TestHostProfileReply";
    std::string value;
};

struct test_host_profile_send_t
{
    static constexpr const char *packet_name = "TestHostProfileSend";
    std::string value;
};

struct test_host_published_event_t
{
    static constexpr const char *packet_name = "TestHostPublishedEvent";
    std::string value;
};

/* Cross-language spot route wire scenario DTOs: (a) echo request/reply,
 * (b) a packet no host registers (framework NOT_FOUND), (c) a request whose
 * handler fails with a typed application error kind. */
struct test_host_spot_route_request_t
{
    static constexpr const char *packet_name = "TestHostSpotRouteRequest";
    std::string value;
};

struct test_host_spot_route_reply_t
{
    static constexpr const char *packet_name = "TestHostSpotRouteReply";
    std::string value;
};

struct test_host_spot_route_fail_request_t
{
    static constexpr const char *packet_name = "TestHostSpotRouteFailRequest";
    std::string value;
};

struct test_host_spot_route_missing_request_t
{
    static constexpr const char *packet_name = "TestHostSpotRouteMissingRequest";
    std::string value;
};

}

template <> struct zlink::json::dto_traits<test_host_profile_request_t>
{
    static constexpr auto fields =
      std::tuple{zlink::json::field ("value", &test_host_profile_request_t::value)};
};

namespace
{

/* Peer languages emit the field with their own naming policy; accept both so
 * the codec row does not depend on a case convention. */
inline std::string read_value_field (const nlohmann::json &json)
{
    if (json.contains ("value")) {
        return json.at ("value").get<std::string> ();
    }
    if (json.contains ("Value")) {
        return json.at ("Value").get<std::string> ();
    }
    throw std::runtime_error ("cross-language payload has no value field");
}

}

template <> struct zlink::json::dto_traits<test_host_profile_reply_t>
{
    static constexpr auto fields =
      std::tuple{zlink::json::field ("value", &test_host_profile_reply_t::value)};
};

template <> struct zlink::json::dto_traits<test_host_profile_send_t>
{
    static constexpr auto fields =
      std::tuple{zlink::json::field ("value", &test_host_profile_send_t::value)};
};

template <> struct zlink::json::dto_traits<test_host_published_event_t>
{
    static constexpr auto fields =
      std::tuple{zlink::json::field ("value", &test_host_published_event_t::value)};
};

template <> struct zlink::json::dto_traits<test_host_spot_route_request_t>
{
    static constexpr auto fields =
      std::tuple{zlink::json::field ("value", &test_host_spot_route_request_t::value)};
};

template <> struct zlink::json::dto_traits<test_host_spot_route_reply_t>
{
    static constexpr auto fields =
      std::tuple{zlink::json::field ("value", &test_host_spot_route_reply_t::value)};
};

template <> struct zlink::json::dto_traits<test_host_spot_route_fail_request_t>
{
    static constexpr auto fields =
      std::tuple{zlink::json::field ("value", &test_host_spot_route_fail_request_t::value)};
};

template <> struct zlink::json::dto_traits<test_host_spot_route_missing_request_t>
{
    static constexpr auto fields =
      std::tuple{zlink::json::field ("value", &test_host_spot_route_missing_request_t::value)};
};

namespace
{

/* Snake_case error-code table (mirrors channel_reply_writer.cpp
 * error_code_name) so the recorded client markers use the wire names. */
std::string error_kind_wire_name (fw::framework_error_kind_t kind)
{
    switch (kind) {
        case fw::framework_error_kind_t::not_found:
            return "not_found";
        case fw::framework_error_kind_t::already_exists:
            return "already_exists";
        case fw::framework_error_kind_t::type_mismatch:
            return "type_mismatch";
        case fw::framework_error_kind_t::not_configured:
            return "not_configured";
        case fw::framework_error_kind_t::rejected:
            return "rejected";
        case fw::framework_error_kind_t::unavailable:
            return "unavailable";
        case fw::framework_error_kind_t::deadline_exceeded:
            return "deadline_exceeded";
        case fw::framework_error_kind_t::shutting_down:
            return "shutting_down";
        case fw::framework_error_kind_t::protocol_error:
            return "protocol_error";
        case fw::framework_error_kind_t::invalid_operation:
            return "invalid_operation";
        case fw::framework_error_kind_t::data_lost:
            return "data_lost";
        case fw::framework_error_kind_t::internal_failure:
            return "internal_failure";
    }
    return "internal_failure";
}

std::string error_origin_wire_name (const fw::framework_exception_t &error)
{
    switch (fw::detail::error_origin (error)) {
        case fw::detail::error_origin_t::framework:
            return "framework";
        case fw::detail::error_origin_t::application:
            return "application";
        case fw::detail::error_origin_t::unspecified:
            break;
    }
    return "unspecified";
}

class event_sink_t
{
  public:
    explicit event_sink_t (std::string path) : _path (std::move (path)) {}

    void append (const std::string &line)
    {
        const std::lock_guard<std::mutex> lock (_mutex);
        std::cout << line << std::endl;
        if (_path.empty ()) {
            return;
        }
        std::ofstream file (_path, std::ios::app);
        file << line << "\n";
    }

  private:
    std::mutex _mutex;
    std::string _path;
};

std::map<std::string, std::string> host_args;

std::string option (const std::string &name, const std::string &fallback = {})
{
    const auto found = host_args.find (name);
    return found == host_args.end () ? fallback : found->second;
}

std::string require (const std::string &name)
{
    const auto value = option (name);
    if (value.empty ()) {
        throw std::runtime_error ("--" + name + " is required");
    }
    return value;
}

void write_ready ()
{
    const auto path = option ("ready-file");
    if (path.empty ()) {
        return;
    }
    std::ofstream file (path, std::ios::trunc);
    file << "ready\n";
}

std::vector<std::uint8_t> routing_id_bytes (const std::string &value)
{
    return {value.begin (), value.end ()};
}

std::string routing_id_string (const std::vector<std::uint8_t> &value)
{
    return {value.begin (), value.end ()};
}

runtime::protocol::message_follow_notice_t
make_message_follow_notice (const runtime::mesh::service_node_descriptor_t &source_node,
                            const runtime::mesh::service_node_descriptor_t &target_node,
                            std::uint64_t operation_low)
{
    const auto actor_route = [] (const runtime::mesh::service_node_descriptor_t &node,
                                 std::uint64_t authority_owner_generation) {
        return runtime::protocol::actor_route_fence_t{
          "cross-language-message-follow", 1, node.node_routing_id, node.lifecycle_generation,
          authority_owner_generation,      8};
    };
    return runtime::protocol::message_follow_notice_t{
      actor_route (source_node, 7),
      actor_route (target_node, 8),
      1,
      1,
      64,
      runtime::protocol::wire_operation_id_t{3, operation_low},
      11};
}

int run_message_follow_host ()
{
    using runtime::mesh::raw_mesh_node_options_t;
    using runtime::mesh::raw_mesh_node_owner_t;
    using runtime::mesh::service_mailbox_domain_t;
    using runtime::mesh::service_node_state_t;
    using runtime::protocol::decode_message_follow;

    const auto local_name = option ("node-rid", "cpp-message-follow");
    const auto peer_name = require ("peer-rid");
    const auto local_rid = routing_id_bytes (local_name);
    const auto peer_rid = routing_id_bytes (peer_name);
    if (local_rid.empty () || peer_rid.empty ())
        throw std::invalid_argument ("message-follow routing IDs must be non-empty");

    raw_mesh_node_options_t options;
    options.descriptor.mesh_name = option ("mesh-name", "message-follow");
    options.descriptor.node_routing_id = local_rid;
    options.descriptor.lifecycle_generation = 1;
    options.descriptor.descriptor_revision = 1;
    options.descriptor.advertised_endpoint = require ("bind-endpoint");
    options.descriptor.state = service_node_state_t::preparing;
    options.descriptor.security_identity = "default";
    options.runtime_failures = std::make_shared<runtime::runtime_failure_collector_t> ();

    raw_mesh_node_owner_t owner (std::move (options));
    owner.start ();
    if (!owner.connect_peer (require ("peer-endpoint")))
        throw std::runtime_error ("message-follow peer connection was not submitted");

    event_sink_t sink (option ("event-file"));
    write_ready ();
    const auto deadline = std::chrono::steady_clock::now () + std::chrono::seconds (60);
    bool sent = false;
    bool received = false;
    while (std::chrono::steady_clock::now () < deadline) {
        const auto now = runtime::mesh::service_liveness_registry_t::clock_t::now ();
        (void) owner.pump_one (now);
        (void) owner.tick_liveness (now);

        while (true) {
            auto claim = owner.mailbox ().try_claim (service_mailbox_domain_t::infrastructure, 16,
                                                     1024 * 1024);
            if (!claim)
                break;
            for (const auto &record : claim->records) {
                if (record->parts ().size () != 1)
                    continue;
                const auto notice = decode_message_follow (
                  runtime::protocol::message_bytes (record->parts ().front ()));
                const auto source = std::visit (
                  [] (const auto &route) {
                      return routing_id_string (route.target_node_routing_id);
                  },
                  notice.source);
                const auto target = std::visit (
                  [] (const auto &route) {
                      return routing_id_string (route.target_node_routing_id);
                  },
                  notice.target);
                sink.append ("message-follow-received|source-node=" + source
                             + "|target-node=" + target
                             + "|operation-low=" + std::to_string (notice.original_operation.low));
                received = true;
            }
            (void) owner.mailbox ().release (*claim);
        }

        const auto peer = owner.topology ().peer (peer_rid);
        if (!sent && received && peer) {
            sent = owner
                     .send_message_follow (
                       peer_rid, make_message_follow_notice (owner.topology ().local_descriptor (),
                                                             peer->descriptor, 101))
                     .result ()
                     .value ();
        }
        if (sent && received) {
            std::this_thread::sleep_for (std::chrono::seconds (2));
            return 0;
        }
        std::this_thread::sleep_for (std::chrono::milliseconds (1));
    }
    throw std::runtime_error ("message-follow process exchange timed out (sent="
                              + std::string (sent ? "true" : "false")
                              + ", received=" + std::string (received ? "true" : "false") + ")");
}

/* Channel server handlers: mirror TestHostProfileRequestHandler/SendHandler so
 * a peer-language client sees the same markers it sees against its own host. */
class profile_request_handler_t
{
  public:
    using request_type = test_host_profile_request_t;
    using reply_type = test_host_profile_reply_t;

    explicit profile_request_handler_t (event_sink_t &sink) : _sink (sink) {}

    test_host_profile_reply_t handle (const test_host_profile_request_t &request,
                                      const fw::message_context_t &context)
    {
        _sink.append ("channel-server-request|" + request.value);
        const auto tenant = context.metadata.find ("tenant-id");
        return test_host_profile_reply_t{request.value
                                         + (tenant ? ":metadata=" + std::string (*tenant) : "")};
    }

  private:
    event_sink_t &_sink;
};

class profile_send_handler_t
{
  public:
    using message_type = test_host_profile_send_t;

    explicit profile_send_handler_t (event_sink_t &sink) : _sink (sink) {}

    void handle (const test_host_profile_send_t &message, const fw::message_context_t &context)
    {
        _sink.append ("channel-server-send|" + message.value);
        if (const auto tenant = context.metadata.find ("tenant-id"))
            _sink.append ("channel-server-metadata|" + std::string (*tenant));
    }

  private:
    event_sink_t &_sink;
};

/* Fanout subscriber: records "<topic>:<value>", the marker the peer hosts write. */
class published_event_handler_t
{
  public:
    using event_type = test_host_published_event_t;
    static constexpr const char *topic_name = "profile.changed";

    explicit published_event_handler_t (event_sink_t &sink) : _sink (sink) {}

    void handle (const test_host_published_event_t &event,
                 const fw::publish_message_context_t &context)
    {
        _sink.append (std::string (context.topic) + ":" + event.value);
    }

  private:
    event_sink_t &_sink;
};

/* Spot route wire host handlers: (a) echo with the host language tag and
 * (c) an application failure with a typed framework kind. (b) needs no
 * handler — the missing packet is the scenario. */
class spot_route_request_handler_t
{
  public:
    using request_type = test_host_spot_route_request_t;
    using reply_type = test_host_spot_route_reply_t;

    explicit spot_route_request_handler_t (event_sink_t &sink) : _sink (sink) {}

    test_host_spot_route_reply_t handle (const test_host_spot_route_request_t &request,
                                         const fw::route_message_context_t &context)
    {
        _sink.append ("spot-route-server|" + request.value + "|"
                      + context.source_node_rid.to_string ());
        return test_host_spot_route_reply_t{request.value + "|cpp"};
    }

  private:
    event_sink_t &_sink;
};

class spot_route_fail_handler_t
{
  public:
    using request_type = test_host_spot_route_fail_request_t;
    using reply_type = test_host_spot_route_reply_t;

    test_host_spot_route_reply_t handle (const test_host_spot_route_fail_request_t &request,
                                         const fw::route_message_context_t &context)
    {
        (void) request;
        (void) context;
        /* Application-origin failure with a typed kind: the wire must
         * preserve "rejected" and must NOT carry zlink.origin=framework. */
        throw fw::framework_exception_t (fw::framework_error_kind_t::rejected,
                                         "application spot route failure");
    }
};

/* Spot route wire client: runs the common (a)/(b)/(c) scenario against a peer
 * host and records the observed wire kind/origin markers for the runner. */
class spot_route_client_service_t final : public fw::hosted_service_t
{
  public:
    spot_route_client_service_t (std::string channel, std::string peer_rid, std::string value) :
        _channel (std::move (channel)), _peer_rid (std::move (peer_rid)), _value (std::move (value))
    {
    }

    fw::task_t<void> start (fw::service_provider_t &services) override
    {
        auto &routes = services.get_required<fw::route_client_t> ();
        auto &sink = services.get_required<event_sink_t> ();
        const auto target = zlink::routing_id_t::from (_peer_rid);

        /* (a) round trip; the peer handshake is asynchronous, so transient
         * unavailability is retried until the deadline. */
        const auto deadline = std::chrono::steady_clock::now () + std::chrono::seconds (60);
        while (true) {
            auto reply =
              routes.request_to_node (_channel, target, test_host_spot_route_request_t{_value})
                .timeout (std::chrono::seconds (5))
                .async<test_host_spot_route_reply_t> ()
                .result ();
            if (reply) {
                sink.append ("spot-route-reply|" + reply.value ().value);
                break;
            }
            const auto kind = reply.error_kind ();
            /* not_found before the first success is the local "target peer is
             * not in the route table yet" state while the handshake settles;
             * (b) below observes the remote handler-missing not_found only
             * after (a) proved the link. */
            if ((kind == fw::framework_error_kind_t::unavailable
                 || kind == fw::framework_error_kind_t::deadline_exceeded
                 || kind == fw::framework_error_kind_t::not_found)
                && std::chrono::steady_clock::now () < deadline) {
                std::this_thread::sleep_for (std::chrono::milliseconds (50));
                continue;
            }
            sink.append (std::string ("spot-route-error|") + error_kind_wire_name (kind) + "|"
                         + (reply.error () ? reply.error ()->what () : "request failed"));
            co_return;
        }

        /* (b) framework error: no host registers this packet. */
        record_failure (sink, routes, target, "spot-route-missing",
                        test_host_spot_route_missing_request_t{_value});
        /* (c) application handler failure with a typed kind. */
        record_failure (sink, routes, target, "spot-route-app-error",
                        test_host_spot_route_fail_request_t{_value});
        write_ready ();
        co_return;
    }

    void stop () noexcept override {}

  private:
    template <typename TRequest>
    void record_failure (event_sink_t &sink,
                         fw::route_client_t &routes,
                         const zlink::routing_id_t &target,
                         const std::string &marker,
                         TRequest request)
    {
        auto reply = routes.request_to_node (_channel, target, std::move (request))
                       .timeout (std::chrono::seconds (5))
                       .template async<test_host_spot_route_reply_t> ()
                       .result ();
        if (reply) {
            sink.append (marker + "|unexpected-success");
            return;
        }
        sink.append (marker + "|kind=" + error_kind_wire_name (reply.error_kind ()) + "|origin="
                     + (reply.error () ? error_origin_wire_name (*reply.error ())
                                       : std::string ("unspecified")));
    }

    std::string _channel;
    std::string _peer_rid;
    std::string _value;
};

/* STREAM raw session: records the payload and replies with the request packet
 * name, as required by the request/reply wire contract. */
class raw_stream_session_t final : public fw::packet_stream_session_t
{
  public:
    explicit raw_stream_session_t (event_sink_t &sink) : _sink (sink) {}

    fw::task_t<void> on_connected (fw::stream_t &) override { co_return; }
    fw::task_t<void> on_disconnected (fw::stream_t &) override { co_return; }
    fw::task_t<void> on_error (fw::stream_t &, const fw::stream_error_t &) override { co_return; }

    fw::task_t<void> on_packet (fw::stream_t &stream,
                                const fw::session_message_context_t &dispatch,
                                const zlink::framework::message_t &payload) override
    {
        _sink.append ("raw|" + std::string (dispatch.packet_name) + "|"
                      + payload.decode<std::string> ());
        stream.reply_packet (zlink::framework::message_t::from (std::string ("pong"))).async ();
        co_return;
    }

  private:
    event_sink_t &_sink;
};

/* Client-side one-shot work: a channel request/send or a fanout publish runs
 * once the host is up, so the peer server records the marker and the runner can
 * assert on this host's own event file too. */
class channel_client_service_t final : public fw::hosted_service_t
{
  public:
    channel_client_service_t (std::string channel, std::string value, std::string metadata) :
        _channel (std::move (channel)), _value (std::move (value)), _metadata (std::move (metadata))
    {
    }

    fw::task_t<void> start (fw::service_provider_t &services) override
    {
        auto &client = services.get_required<fw::channel_client_t> ();
        auto &sink = services.get_required<event_sink_t> ();
        auto request = client.request (_channel, test_host_profile_request_t{_value});
        if (!_metadata.empty ())
            request.metadata ("tenant-id", _metadata);
        auto reply =
          request.timeout (std::chrono::seconds (5)).async<test_host_profile_reply_t> ().result ();
        if (!reply) {
            sink.append (std::string ("channel-client-error|")
                         + (reply.error () ? reply.error ()->what () : "request failed"));
            co_return;
        }
        sink.append ("channel-client-reply|" + reply.value ().value);
        auto send = client.send (_channel, test_host_profile_send_t{_value + "-send"});
        if (!_metadata.empty ())
            send.metadata ("tenant-id", _metadata);
        send.async ();
        sink.append ("channel-client-sent|" + _value + "-send");
        write_ready ();
        co_return;
    }

    void stop () noexcept override {}

  private:
    std::string _channel;
    std::string _value;
    std::string _metadata;
};

class fanout_publish_service_t final : public fw::hosted_service_t
{
  public:
    fanout_publish_service_t (std::string channel, std::string topic, std::string value) :
        _channel (std::move (channel)), _topic (std::move (topic)), _value (std::move (value))
    {
    }

    fw::task_t<void> start (fw::service_provider_t &services) override
    {
        auto &publisher = services.get_required<fw::publisher_t> ();
        auto &sink = services.get_required<event_sink_t> ();
        /* The subscriber connects asynchronously; a fanout publish before the
         * subscription lands is silently dropped by the wire, so the publisher
         * repeats until the runner sees the marker or the deadline passes. */
        const auto deadline = std::chrono::steady_clock::now () + publish_window;
        while (std::chrono::steady_clock::now () < deadline) {
            co_await publisher.publish (_channel, _topic, test_host_published_event_t{_value})
              .async ();
            std::this_thread::sleep_for (publish_interval);
        }
        sink.append ("channel-publisher-done|" + _topic + ":" + _value);
        co_return;
    }

    void stop () noexcept override {}

  private:
    static constexpr auto publish_window = std::chrono::seconds (15);
    static constexpr auto publish_interval = std::chrono::milliseconds (250);
    std::string _channel;
    std::string _topic;
    std::string _value;
};

/* ---------------------------------------------------------------------------
 * User-Spot JoinSpot scenario (spec 15-spot-actor.ko.md section 4.2 User Spot
 * admission; spec 51 section 9 canonical actorJoin command 28 as the Core
 * request leg with command 20 as its reply leg).
 *
 * Mirrors the .NET TestHost (user-spot-source / user-spot-target), the Node
 * user_spot_join_host.js and the Java Program.java modes one-for-one: an Actor
 * created through the source's local Entry Spot defers a joinSpot() into the
 * fixed User Spot owned by the foreign peer. This host never selects the
 * admission transport -- the runtime alone decides whether the leg travels as
 * canonical command 28.
 * ------------------------------------------------------------------------ */

constexpr const char *cross_lang_actor_type = "cross-lang-relocation-actor-type";
constexpr const char *cross_lang_user_spot_type = "cross-lang-relocation-user-spot-type";

/* Peer languages emit their DTO fields with their own naming policy (.NET
 * records are PascalCase, Node/Java are camelCase), so every reader accepts
 * both spellings -- the same rule read_value_field already applies to the
 * channel DTOs. Emission stays camelCase, the proven cpp -> all-peers
 * direction. */
const nlohmann::json *
find_field (const nlohmann::json &json, const char *camel, const char *pascal_case)
{
    if (json.contains (camel)) {
        return &json.at (camel);
    }
    if (json.contains (pascal_case)) {
        return &json.at (pascal_case);
    }
    return nullptr;
}

std::string read_string (const nlohmann::json &json, const char *camel, const char *pascal_case)
{
    const auto *field = find_field (json, camel, pascal_case);
    return field == nullptr || field->is_null () ? std::string () : field->get<std::string> ();
}

int read_int (const nlohmann::json &json, const char *camel, const char *pascal_case)
{
    const auto *field = find_field (json, camel, pascal_case);
    return field == nullptr || field->is_null () ? 0 : field->get<int> ();
}

bool read_bool (const nlohmann::json &json, const char *camel, const char *pascal_case)
{
    const auto *field = find_field (json, camel, pascal_case);
    return field != nullptr && !field->is_null () && field->get<bool> ();
}

struct cross_lang_actor_create_req_t
{
    static constexpr const char *packet_name = "CrossLangActorCreateReq";
    int state_version = 0;
    int application_state_bytes = 0;
};

struct user_spot_create_req_t
{
    static constexpr const char *packet_name = "UserSpotCreateReq";
    std::string marker;
};

struct begin_user_spot_join_req_t
{
    static constexpr const char *packet_name = "BeginUserSpotJoinReq";
    std::string target_spot_id;
    std::string marker;
};

/* User-Spot-local: Actor request that starts the deferred Entry Spot join. */
struct begin_entry_spot_join_req_t
{
    static constexpr const char *packet_name = "BeginEntrySpotJoinReq";
    std::string marker;
};

/* Crosses the wire inside the Entry Spot join's application payload. */
struct entry_spot_join_req_t
{
    static constexpr const char *packet_name = "EntrySpotJoinReq";
    std::string marker;
};

/* Crosses the wire inside canonical command 28's application payload. */
struct user_spot_join_req_t
{
    static constexpr const char *packet_name = "UserSpotJoinReq";
    std::string marker;
};

/* Admission reply; travels back on the command-20 reply leg. */
struct user_spot_join_res_t
{
    static constexpr const char *packet_name = "UserSpotJoinRes";
    bool accepted = false;
    std::string actor_id;
    std::string spot_id;
    std::string node_rid;
    std::string marker;
};

struct user_spot_probe_req_t
{
    static constexpr const char *packet_name = "UserSpotProbeReq";
    std::string marker;
};

struct user_spot_late_send_t
{
    static constexpr const char *packet_name = "UserSpotLateSend";
    std::string marker;
};

struct user_spot_probe_res_t
{
    static constexpr const char *packet_name = "UserSpotProbeRes";
    std::string actor_id;
    std::string spot_id;
    std::string node_rid;
    int state_version = 0;
    std::string marker;
};

/* Reciprocal-discovery probe the target sends to the source node. */
struct user_spot_discovery_probe_req_t
{
    static constexpr const char *packet_name = "UserSpotDiscoveryProbeReq";
    std::string marker;
};

struct user_spot_discovery_probe_res_t
{
    static constexpr const char *packet_name = "UserSpotDiscoveryProbeRes";
    std::string marker;
    std::string node_rid;
};

}

template <> struct zlink::json::dto_traits<cross_lang_actor_create_req_t>
{
    static constexpr auto fields =
      std::tuple{zlink::json::field ("stateVersion", &cross_lang_actor_create_req_t::state_version),
                 zlink::json::field ("applicationStateBytes",
                                     &cross_lang_actor_create_req_t::application_state_bytes)};
};

template <> struct zlink::json::dto_traits<user_spot_create_req_t>
{
    static constexpr auto fields =
      std::tuple{zlink::json::field ("marker", &user_spot_create_req_t::marker)};
};

template <> struct zlink::json::dto_traits<begin_user_spot_join_req_t>
{
    static constexpr auto fields =
      std::tuple{zlink::json::field ("targetSpotId", &begin_user_spot_join_req_t::target_spot_id),
                 zlink::json::field ("marker", &begin_user_spot_join_req_t::marker)};
};

template <> struct zlink::json::dto_traits<begin_entry_spot_join_req_t>
{
    static constexpr auto fields =
      std::tuple{zlink::json::field ("marker", &begin_entry_spot_join_req_t::marker)};
};

template <> struct zlink::json::dto_traits<entry_spot_join_req_t>
{
    static constexpr auto fields =
      std::tuple{zlink::json::field ("marker", &entry_spot_join_req_t::marker)};
};

template <> struct zlink::json::dto_traits<user_spot_join_req_t>
{
    static constexpr auto fields =
      std::tuple{zlink::json::field ("marker", &user_spot_join_req_t::marker)};
};

template <> struct zlink::json::dto_traits<user_spot_join_res_t>
{
    static constexpr auto fields =
      std::tuple{zlink::json::field ("accepted", &user_spot_join_res_t::accepted),
                 zlink::json::field ("actorId", &user_spot_join_res_t::actor_id),
                 zlink::json::field ("spotId", &user_spot_join_res_t::spot_id),
                 zlink::json::field ("nodeRid", &user_spot_join_res_t::node_rid),
                 zlink::json::field ("marker", &user_spot_join_res_t::marker)};
};

template <> struct zlink::json::dto_traits<user_spot_probe_req_t>
{
    static constexpr auto fields =
      std::tuple{zlink::json::field ("marker", &user_spot_probe_req_t::marker)};
};

template <> struct zlink::json::dto_traits<user_spot_late_send_t>
{
    static constexpr auto fields =
      std::tuple{zlink::json::field ("marker", &user_spot_late_send_t::marker)};
};

template <> struct zlink::json::dto_traits<user_spot_probe_res_t>
{
    static constexpr auto fields =
      std::tuple{zlink::json::field ("actorId", &user_spot_probe_res_t::actor_id),
                 zlink::json::field ("spotId", &user_spot_probe_res_t::spot_id),
                 zlink::json::field ("nodeRid", &user_spot_probe_res_t::node_rid),
                 zlink::json::field ("stateVersion", &user_spot_probe_res_t::state_version),
                 zlink::json::field ("marker", &user_spot_probe_res_t::marker)};
};

template <> struct zlink::json::dto_traits<user_spot_discovery_probe_req_t>
{
    static constexpr auto fields =
      std::tuple{zlink::json::field ("marker", &user_spot_discovery_probe_req_t::marker)};
};

template <> struct zlink::json::dto_traits<user_spot_discovery_probe_res_t>
{
    static constexpr auto fields =
      std::tuple{zlink::json::field ("marker", &user_spot_discovery_probe_res_t::marker),
                 zlink::json::field ("nodeRid", &user_spot_discovery_probe_res_t::node_rid)};
};

namespace
{

/* Spot/Actor instances are built by framework factories that receive only a
 * context, so the event sink and this node's own routing id travel through
 * file-scope pointers. */
event_sink_t *g_user_spot_sink = nullptr;
std::shared_ptr<sealed_join_observation_t> g_sealed_join;
std::string g_user_spot_node_rid;
std::shared_ptr<outage_location_store_t> g_outage_store;
std::atomic_uint64_t g_outage_instances{0}, g_outage_probe_calls{0};
std::atomic_uint64_t g_outage_actor_instance{0};
std::mutex g_outage_probe_marker_mutex;
std::map<std::string, std::uint64_t> g_outage_probe_markers;
std::map<std::uint64_t, std::uint64_t> g_outage_probe_instance_calls;

std::uint64_t outage_probe_marker_count (const std::string &marker)
{
    std::lock_guard lock (g_outage_probe_marker_mutex);
    const auto found = g_outage_probe_markers.find (marker);
    return found == g_outage_probe_markers.end () ? 0 : found->second;
}

void record_outage_probe_marker (const std::string &marker)
{
    std::lock_guard lock (g_outage_probe_marker_mutex);
    ++g_outage_probe_markers[marker];
}

std::uint64_t outage_probe_instance_count (std::uint64_t instance_id)
{
    std::lock_guard lock (g_outage_probe_marker_mutex);
    const auto found = g_outage_probe_instance_calls.find (instance_id);
    return found == g_outage_probe_instance_calls.end () ? 0 : found->second;
}

void record_outage_probe_instance (std::uint64_t instance_id)
{
    std::lock_guard lock (g_outage_probe_marker_mutex);
    ++g_outage_probe_instance_calls[instance_id];
}

void user_spot_event (const std::string &line)
{
    if (g_user_spot_sink != nullptr) {
        g_user_spot_sink->append (line);
    }
}

/* Signals the target-side probe loop that the foreign Actor finished joining
 * the fixed User Spot (mirrors the .NET/Java UserSpotJoinObserver). */
class user_spot_join_observer_t
{
  public:
    void complete ()
    {
        {
            const std::lock_guard<std::mutex> lock (_mutex);
            _joined = true;
        }
        _changed.notify_all ();
    }

    bool wait (std::chrono::milliseconds timeout)
    {
        std::unique_lock<std::mutex> lock (_mutex);
        return _changed.wait_for (lock, timeout, [&] { return _joined; });
    }

  private:
    std::mutex _mutex;
    std::condition_variable _changed;
    bool _joined = false;
};

user_spot_join_observer_t g_user_spot_join_observer;

class relocation_actor_t final : public fw::actor_t
{
  public:
    explicit relocation_actor_t (fw::actor_context_t context) : _context (std::move (context))
    {
        instance_id = ++g_outage_instances;
        g_outage_actor_instance.store (instance_id);
    }

    fw::actor_context_t &context () noexcept override { return _context; }
    const fw::actor_context_t &context () const noexcept override { return _context; }

    std::string actor_id;
    std::uint64_t instance_id = 0;
    int state_version = 0;
    std::vector<std::uint8_t> application_state;

    /* Terminal fate of a deferred joinSpot(): the only place a canonical
     * actorJoin failure surfaces on the source side. */
    fw::task_t<void> on_join_completed (const fw::actor_join_completion_t &completion) override
    {
        if (std::get_if<fw::actor_join_accepted_t> (&completion) != nullptr) {
            if (g_sealed_join)
                g_sealed_join->fail_completion (actor_id, g_user_spot_node_rid);
            user_spot_event ("user-spot-join-completed|status=accepted|actor=" + actor_id);
        } else if (std::get_if<fw::actor_join_rejected_t> (&completion) != nullptr) {
            user_spot_event ("user-spot-join-completed|status=rejected|actor=" + actor_id);
        } else {
            const auto &failed = std::get<fw::actor_join_failed_t> (completion);
            user_spot_event ("user-spot-join-failed|kind="
                             + error_kind_wire_name (failed.error_kind) + "|actor=" + actor_id);
        }
        co_return;
    }

  private:
    fw::actor_context_t _context;
};

class relocation_actor_factory_t final : public fw::actor_factory_t<relocation_actor_t>
{
  public:
    fw::task_t<std::shared_ptr<relocation_actor_t>> create (fw::actor_context_t context,
                                                            std::stop_token) override
    {
        auto actor = std::make_shared<relocation_actor_t> (std::move (context));
        actor->actor_id = std::string (actor->context ().actor_id ().value ());
        co_return actor;
    }
};

/* capture()/restore() so the User-Spot join preserves stateVersion and the
 * application-state payload. The cross-language fixture pins a little-endian
 * two-int header before the opaque state bytes -- byte-for-byte the shape the
 * Java RelocationActorAdapter and the Node DataView adapter already use. */
class relocation_actor_adapter_t final : public fw::actor_relocation_adapter_t<relocation_actor_t>
{
  public:
    fw::task_t<std::vector<std::byte>> capture (relocation_actor_t &actor, std::stop_token) override
    {
        const auto length = static_cast<std::int32_t> (actor.application_state.size ());
        const auto version = static_cast<std::int32_t> (actor.state_version);
        std::vector<std::byte> encoded (sizeof (std::int32_t) * 2
                                        + actor.application_state.size ());
        write_le_int32 (encoded.data (), version);
        write_le_int32 (encoded.data () + sizeof (std::int32_t), length);
        for (std::size_t index = 0; index < actor.application_state.size (); index++) {
            encoded[sizeof (std::int32_t) * 2 + index] =
              static_cast<std::byte> (actor.application_state[index]);
        }
        co_return encoded;
    }

    fw::task_t<void>
    restore (relocation_actor_t &actor, std::vector<std::byte> payload, std::stop_token) override
    {
        if (payload.size () < sizeof (std::int32_t) * 2) {
            throw std::runtime_error ("relocation binary payload header is truncated");
        }
        const auto version = read_le_int32 (payload.data ());
        const auto length = read_le_int32 (payload.data () + sizeof (std::int32_t));
        if (length < 0
            || payload.size () != sizeof (std::int32_t) * 2 + static_cast<std::size_t> (length)) {
            throw std::runtime_error ("relocation binary application state size is invalid");
        }
        actor.state_version = version;
        actor.application_state.clear ();
        actor.application_state.reserve (static_cast<std::size_t> (length));
        for (std::int32_t index = 0; index < length; index++) {
            actor.application_state.push_back (
              static_cast<std::uint8_t> (payload[sizeof (std::int32_t) * 2 + index]));
        }
        co_return;
    }

  private:
    static void write_le_int32 (std::byte *target, std::int32_t value)
    {
        const auto raw = static_cast<std::uint32_t> (value);
        target[0] = static_cast<std::byte> (raw & 0xffU);
        target[1] = static_cast<std::byte> ((raw >> 8) & 0xffU);
        target[2] = static_cast<std::byte> ((raw >> 16) & 0xffU);
        target[3] = static_cast<std::byte> ((raw >> 24) & 0xffU);
    }

    static std::int32_t read_le_int32 (const std::byte *source)
    {
        const auto raw = static_cast<std::uint32_t> (source[0])
                         | (static_cast<std::uint32_t> (source[1]) << 8)
                         | (static_cast<std::uint32_t> (source[2]) << 16)
                         | (static_cast<std::uint32_t> (source[3]) << 24);
        return static_cast<std::int32_t> (raw);
    }
};

/* Both roles accept initial Actor creation through this Entry Spot. The source
 * also starts the deferred join and answers the target's owner probe. */
class relocation_entry_spot_t final : public fw::entry_spot_t<relocation_actor_t>
{
  public:
    explicit relocation_entry_spot_t (fw::entry_spot_context_t context) :
        _context (std::move (context))
    {
    }

    fw::entry_spot_context_t &context () noexcept override { return _context; }
    const fw::entry_spot_context_t &context () const noexcept override { return _context; }

    void configure () override
    {
        _context.handlers ().add_actor_request<&relocation_entry_spot_t::begin_join> (
          begin_user_spot_join_req_t::packet_name);
        _context.handlers ().add_actor_request<&relocation_entry_spot_t::probe> (
          user_spot_probe_req_t::packet_name);
    }

    fw::task_t<fw::actor_create_response_t>
    on_create_actor (relocation_actor_t &actor, const fw::message_t &create_request) override
    {
        if (!create_request.empty ()) {
            const auto request = create_request.decode<cross_lang_actor_create_req_t> ();
            actor.state_version = request.state_version;
            const auto length =
              static_cast<std::size_t> (std::max (0, request.application_state_bytes));
            actor.application_state.assign (length, 0);
            for (std::size_t index = 0; index < length; index++) {
                actor.application_state[index] = static_cast<std::uint8_t> (index % 251);
            }
        }
        co_return fw::actor_create_response_t::accept ();
    }

    /* The runtime invokes this callback after committing Entry Spot membership.
   */
    fw::task_t<void> on_actor_joined (relocation_actor_t &actor) override
    {
        user_spot_event ("entry-spot-joined|actor=" + actor.actor_id
                         + "|nodeRid=" + std::string (_context.node_rid ().value ()));
        g_user_spot_join_observer.complete ();
        co_return;
    }
    fw::task_t<void> on_leave_actor (relocation_actor_t &) override { co_return; }

    /* The runtime alone selects the canonical actorJoin (command 28)
     * transport when the observed Spot route and the admitted peer's
     * service-wire capability allow it (spec 51 section 9). */
    user_spot_join_res_t begin_join (relocation_actor_t &actor,
                                     fw::message_context_t &,
                                     const begin_user_spot_join_req_t &request)
    {
        user_spot_event ("user-spot-join-deferred|actor=" + actor.actor_id
                         + "|spot=" + request.target_spot_id);
        actor.context ()
          .join_spot (request.target_spot_id, user_spot_join_req_t{request.marker})
          .timeout (std::chrono::seconds (30))
          .defer ();
        return user_spot_join_res_t{true, actor.actor_id, request.target_spot_id,
                                    std::string (_context.node_rid ().value ()), request.marker};
    }

    /* Explicit "still on the source" reply instead of a NOT_FOUND retry storm
     * (mirrors Node's SourceProbeHandler and Java's
     * SourceUserSpotProbeHandler). */
    void late_send (relocation_actor_t &actor,
                    fw::message_context_t &,
                    const user_spot_late_send_t &message)
    {
        user_spot_event ("late-actor-send-executed|actor=" + actor.actor_id
                         + "|marker=" + message.marker);
    }

    user_spot_probe_res_t probe (const relocation_actor_t &actor,
                                 fw::message_context_t &,
                                 const user_spot_probe_req_t &request)
    {
        ++g_outage_probe_calls;
        record_outage_probe_marker (request.marker);
        record_outage_probe_instance (actor.instance_id);
        return user_spot_probe_res_t{actor.actor_id, std::string (),
                                     std::string (_context.node_rid ().value ()),
                                     actor.state_version, request.marker};
    }

  private:
    fw::entry_spot_context_t _context;
};

/* Fixed target User Spot: a foreign Actor arrives through the canonical
 * actorJoin admission leg, on_actor_join admits it, on_actor_joined records
 * the completed membership. */
class relocation_user_spot_t final : public fw::spot_t<relocation_actor_t>
{
  public:
    explicit relocation_user_spot_t (fw::spot_context_t context) : _context (std::move (context)) {}

    fw::spot_context_t &context () noexcept override { return _context; }
    const fw::spot_context_t &context () const noexcept override { return _context; }

    void configure () override
    {
        _context.handlers ().add_actor_send<&relocation_user_spot_t::late_send> (
          user_spot_late_send_t::packet_name);
        _context.handlers ().add_actor_request<&relocation_user_spot_t::probe> (
          user_spot_probe_req_t::packet_name);
        _context.handlers ().add_actor_request<&relocation_user_spot_t::begin_entry_join> (
          begin_entry_spot_join_req_t::packet_name);
        if (const auto topic = option ("publish-topic"); !topic.empty ()) {
            _context.handlers ().add_subscribe<&relocation_user_spot_t::published> (
              require ("mesh-name"), topic);
            _context.handlers ().add_handler<&relocation_user_spot_t::publish_marker> ();
        }
    }

    void published (const fw::publish_message_context_t &context,
                    const test_host_published_event_t &event)
    {
        const auto metadata = context.metadata.find ("spot-publish-key");
        user_spot_event ("spot-publish-received|" + event.value
                         + "|metadata=" + (metadata ? std::string (*metadata) : "missing"));
    }

    void publish_marker (const test_host_profile_send_t &message)
    {
        user_spot_event ("spot-publish-marker|" + message.value);
    }

    fw::task_t<fw::spot_create_response_t> on_create (const fw::message_t &request) override
    {
        if (!request.empty ()) {
            (void) request.decode<user_spot_create_req_t> ();
        }
        co_return fw::spot_create_response_t::accept ();
    }

    fw::task_t<fw::spot_actor_join_result_t> on_actor_join (std::string_view actor_id,
                                                            const fw::message_t &request) override
    {
        std::string marker;
        if (!request.empty ()) {
            try {
                marker = request.decode<user_spot_join_req_t> ().marker;
            }
            catch (const std::exception &error) {
                /* The admission payload is the foreign peer's application
                 * packet; record a decode failure as evidence rather than
                 * swallowing it, but still admit so the lifecycle assertion
                 * can distinguish "payload shape" from "admission refused". */
                user_spot_event ("user-spot-admission-decode-failed|actor=" + std::string (actor_id)
                                 + "|error=" + error.what ());
                marker = "undecoded";
            }
        }
        user_spot_event ("user-spot-admission|accepted=true|actor=" + std::string (actor_id)
                         + "|spot=" + _context.spot_id ());
        co_return fw::spot_actor_join_result_t::accept (
          user_spot_join_res_t{true, std::string (actor_id), _context.spot_id (),
                               std::string (_context.node_rid ().value ()), marker});
    }

    fw::task_t<void> on_actor_joined (relocation_actor_t &actor) override
    {
        user_spot_event ("user-spot-joined|actor=" + actor.actor_id + "|spot=" + _context.spot_id ()
                         + "|nodeRid=" + std::string (_context.node_rid ().value ()));
        g_user_spot_join_observer.complete ();
        co_return;
    }

    fw::task_t<void> on_leave_actor (relocation_actor_t &) override { co_return; }

    void late_send (relocation_actor_t &actor,
                    fw::message_context_t &,
                    const user_spot_late_send_t &message)
    {
        user_spot_event ("late-actor-send-executed|actor=" + actor.actor_id
                         + "|marker=" + message.marker);
    }

    /* The runtime alone selects the target Entry Spot and the request
   * generation. */
    user_spot_join_res_t begin_entry_join (relocation_actor_t &actor,
                                           fw::message_context_t &,
                                           const begin_entry_spot_join_req_t &request)
    {
        actor.context ()
          .join_entry_spot (entry_spot_join_req_t{request.marker})
          .timeout (std::chrono::seconds (30))
          .defer ();
        return user_spot_join_res_t{true, actor.actor_id, _context.spot_id (),
                                    std::string (_context.node_rid ().value ()), request.marker};
    }

    user_spot_probe_res_t probe (const relocation_actor_t &actor,
                                 fw::message_context_t &,
                                 const user_spot_probe_req_t &request)
    {
        ++g_outage_probe_calls;
        record_outage_probe_marker (request.marker);
        record_outage_probe_instance (actor.instance_id);
        const auto node_rid = std::string (_context.node_rid ().value ());
        user_spot_event ("user-spot-probe-served|nodeRid=" + node_rid + "|actor=" + actor.actor_id);
        return user_spot_probe_res_t{actor.actor_id, _context.spot_id (), node_rid,
                                     actor.state_version, request.marker};
    }

  private:
    fw::spot_context_t _context;
};

/* Reciprocal-discovery probe: answering with this node's own routing id proves
 * the peer edge is admitted in both directions before the join runs. */
class user_spot_discovery_probe_handler_t
{
  public:
    using request_type = user_spot_discovery_probe_req_t;
    using reply_type = user_spot_discovery_probe_res_t;

    user_spot_discovery_probe_res_t handle (const user_spot_discovery_probe_req_t &request,
                                            const fw::route_message_context_t &context)
    {
        (void) context;
        return user_spot_discovery_probe_res_t{request.marker, g_user_spot_node_rid};
    }
};

fw::result_t<fw::actor_create_result_t> create_join_actor (fw::actor_manager_t &actor_manager,
                                                           const std::string &actor_id,
                                                           const std::string &mesh_name)
{
    return actor_manager.get_or_create (fw::actor_id_t (actor_id), cross_lang_actor_type)
      .in_mesh (mesh_name)
      .creation_request (cross_lang_actor_create_req_t{7, 4})
      .timeout (std::chrono::seconds (15))
      .async ()
      .result ();
}

class outage_control_t
{
  public:
    outage_control_t (event_sink_t &sink,
                      fw::actor_manager_t &manager,
                      fw::actor_client_t &actors,
                      runtime::location_runtime_t &location,
                      std::atomic_bool &stopping) :
        _sink (sink),
        _manager (manager),
        _actors (actors),
        _location (location),
        _stopping (stopping),
        _prefix (option ("outage-control-prefix")),
        _run (option ("outage-run-id")),
        _actor (require ("actor-id"))
    {
    }

    bool run (bool before_join)
    {
        try {
            while (!_stopping.load ()) {
                const auto [sequence, command] = next ();
                _phase = command;
                if (command.empty ())
                    return false;
                if (command == "steady") {
                    if (g_outage_store->target) {
                        _initial = g_outage_store->authority ();
                        const auto found =
                          _manager.find (fw::actor_id_t (_actor)).result ().value ();
                        check (found
                                 && found->node_rid ().value ()
                                      == _initial.allocation.target.node_rid.value ()
                                 && found->node_rid ().value () != g_user_spot_node_rid,
                               "target steady Find did not return source");
                        check (g_outage_probe_calls.load () == 0,
                               "target handled an Actor probe before relocation");
                        ack (sequence, command);
                        continue;
                    }
                    wait ([&] {
                        return _location.observation_status_task ()
                          .result ()
                          .value ()
                          .owner_lease_healthy;
                    });
                    _initial = g_outage_store->authority ();
                    const auto owner = _location.current_owner_token ();
                    check (owner && owner->owner_id == _initial.owner.owner_id
                             && owner->lease_generation == _initial.owner.lease_generation,
                           "steady authority does not use the active lease");
                    const auto reply = probe ("outage-steady");
                    check (reply && reply.value ().node_rid == g_user_spot_node_rid,
                           "steady Actor probe did not execute on source");
                    _instance = g_outage_actor_instance.load ();
                    _instances = g_outage_instances.load ();
                    _sink.append (
                      "outage-steady|instance=" + std::to_string (_instance)
                      + "|creations=" + std::to_string (_instances) + "|objectGeneration="
                      + std::to_string (_initial.object_generation) + "|authorityOwnerGeneration="
                      + std::to_string (_initial.authority_owner_generation)
                      + "|lease=" + std::to_string (_initial.owner.lease_generation));
                } else if (command == "outage") {
                    g_outage_store->unavailable.store (true);
                    wait ([&] { return g_outage_store->failure_observed.load (); });
                } else if (command == "expired") {
                    wait ([&] {
                        const auto lease =
                          g_outage_store->repository.read_owner_lease (_initial.owner.owner_id)
                            .result ()
                            .value ();
                        return std::holds_alternative<fw::owner_lease_missing_t> (lease);
                    });
                    _expired_instance_probe_calls = outage_probe_instance_count (_instance);
                    _expired_probe_baseline = true;
                } else if (command == "renew") {
                    const auto previous = _location.observation_status_task ()
                                            .result ()
                                            .value ()
                                            .owner_lease_renewed_at;
                    _recovered_lease = _initial.owner.lease_generation;
                    g_outage_store->unavailable.store (false);
                    wait ([&] {
                        const auto status = _location.observation_status_task ().result ().value ();
                        return status.owner_lease_healthy && status.owner_lease_renewed_at
                               && status.owner_lease_renewed_at != previous;
                    });
                } else if (command == "recover") {
                    g_outage_store->begin_recovery ();
                    wait ([&] {
                        const auto lease =
                          g_outage_store->repository.read_owner_lease (_initial.owner.owner_id)
                            .result ()
                            .value ();
                        const auto *found = std::get_if<fw::owner_lease_found_t> (&lease);
                        if (!found
                            || found->token.lease_generation == _initial.owner.lease_generation)
                            return false;
                        _recovered_lease = found->token.lease_generation;
                        return true;
                    });
                    _sink.append ("outage-recovered-lease|lease="
                                  + std::to_string (_recovered_lease));
                } else if (command == "release-descriptor") {
                    wait ([&] { return g_outage_store->descriptor_held.load (); });
                    outage_location_store_t::release (g_outage_store->descriptor_released,
                                                      g_outage_store->descriptor_release);
                } else if (command == "partial") {
                    wait ([&] { return g_outage_store->descriptor_held.load (); });
                    const auto calls = g_outage_probe_calls.load ();
                    const auto reply = probe ("outage-partial");
                    check (!reply
                             && reply.error_kind () == fw::framework_error_kind_t::shutting_down,
                           "partial recovery operation must return ShuttingDown");
                    check (g_outage_probe_calls.load () == calls,
                           "handler ran while descriptor was pending");
                } else if (command == "resumed") {
                    const bool expired = _recovered_lease != _initial.owner.lease_generation;
                    wait ([&] {
                        const auto status = _location.observation_status_task ().result ().value ();
                        return status.owner_lease_healthy && status.execution_open;
                    });
                    if (expired) {
                        check (g_outage_store->descriptor_delivered.load (),
                               "descriptor not confirmed");
                        wait ([&] {
                            const auto row = g_outage_store->repository
                                               .read_authority_core (g_outage_store->actor_key)
                                               .result ()
                                               .value ();
                            return std::holds_alternative<fw::authority_missing_t> (row);
                        });
                        auto created = create_join_actor (_manager, _actor, require ("mesh-name"));
                        check (created
                                 && std::holds_alternative<fw::actor_create_created_t> (
                                   created.value ()),
                               "expected a fresh Actor after lease loss");
                    }
                    const auto token = _location.current_owner_token ();
                    check (token && token->owner_id == _initial.owner.owner_id
                             && token->lease_generation == _recovered_lease,
                           "runtime and Store owner tokens differ");
                    const auto reply = probe ("outage-resumed");
                    check (reply && reply.value ().node_rid == g_user_spot_node_rid,
                           "recovered Actor probe did not execute on source");
                    const auto authority = g_outage_store->authority ();
                    check ((authority.object_generation != _initial.object_generation) == expired
                             && (expired
                                 || authority.authority_owner_generation
                                      == _initial.authority_owner_generation)
                             && authority.owner.owner_id == _initial.owner.owner_id
                             && authority.owner.lease_generation == _recovered_lease,
                           "recovery changed incarnation or did not preserve the new lease");
                    const auto descriptors =
                      g_outage_store->repository.list_mesh_nodes_core (require ("mesh-name"))
                        .result ()
                        .value ();
                    const auto descriptor = std::find_if (
                      descriptors.items.begin (), descriptors.items.end (), [&] (const auto &item) {
                          return item.rid.to_string () == g_user_spot_node_rid;
                      });
                    check (descriptor != descriptors.items.end ()
                             && descriptor->owner_id == authority.owner.owner_id
                             && descriptor->lease_generation == _recovered_lease,
                           "descriptor and authority did not confirm the recovered lease");
                    check (expired ? g_outage_actor_instance.load () != _instance
                                       && g_outage_instances.load () == _instances + 1
                                   : g_outage_actor_instance.load () == _instance
                                       && g_outage_instances.load () == _instances,
                           "unexpected Actor identity after recovery");
                    _initial = authority;
                    _sink.append ("outage-resumed|instance="
                                  + std::to_string (g_outage_actor_instance.load ())
                                  + "|creations=" + std::to_string (g_outage_instances.load ()));
                } else if (command == "relocation") {
                    check (before_join, "relocation command reached target controller");
                    ack (sequence, command);
                    return true;
                } else if (command == "staged") {
                    wait ([&] { return g_outage_store->staged.load (); });
                    auto found = _manager.find (fw::actor_id_t (_actor)).result ().value ();
                    check (found
                             && found->node_rid ().value ()
                                  == _initial.allocation.target.node_rid.value (),
                           "public Find exposed the staged target");
                    check (g_outage_probe_calls.load () == 0,
                           "staged target executed an application handler");
                    _sink.append ("outage-staged|publicOwner="
                                  + std::string (found->node_rid ().value ()) + "|handlerCalls=0");
                    _sink.append ("outage-blocker|staged-fence|"
                                  "public_host_runtime_messaging.cpp::read_route_owner_fence"
                                  "|existing fence reader is translation-unit private");
                } else if (command == "commit") {
                    check (g_outage_store->staged.load (), "target commit was not staged");
                    outage_location_store_t::release (g_outage_store->commit_released,
                                                      g_outage_store->commit_release);
                } else if (command == "completed") {
                    // Recovered source/coordinator fence is observed only on .NET; the other sources record Preparing/Captured in authority after https://github.com/zlink-systems/zlink/issues/4718.
                    const auto response_marker =
                      g_outage_store->target ? "outage-target-response" : "outage-source-response";
                    const auto followup_marker =
                      g_outage_store->target ? "outage-target-followup" : "outage-source-followup";
                    const auto reply = probe (response_marker);
                    if (!reply) {
                        if (!reply.error ())
                            std::rethrow_exception (reply.exception ());
                        throw std::runtime_error (
                          std::string ("relocation target probe failed|kind=")
                          + error_kind_wire_name (reply.error_kind ())
                          + "|error=" + reply.error ()->what ());
                    }
                    const auto owner = _manager.find (fw::actor_id_t (_actor)).result ().value ();
                    check (owner.has_value (), "relocation public Find returned no Actor");
                    check (reply.value ().spot_id == require ("spot-id"),
                           "relocation target probe returned unexpected Spot|actual="
                             + reply.value ().spot_id + "|expected=" + require ("spot-id"));
                    check (reply.value ().node_rid == owner->node_rid ().value (),
                           "relocation target probe disagreed with public Find|reply="
                             + reply.value ().node_rid
                             + "|owner=" + std::string (owner->node_rid ().value ()));
                    check (g_outage_store->target ? reply.value ().node_rid == g_user_spot_node_rid
                                                  : reply.value ().node_rid != g_user_spot_node_rid,
                           "relocation target probe executed on unexpected node|node="
                             + reply.value ().node_rid + "|local=" + g_user_spot_node_rid);
                    const auto followup = probe (followup_marker);
                    check (followup && followup.value ().node_rid == reply.value ().node_rid,
                           "followup did not execute on the committed target");
                    if (!g_outage_store->target && _expired_probe_baseline) {
                        check (outage_probe_instance_count (_instance)
                                 == _expired_instance_probe_calls,
                               "discarded Actor executed after owner lease expiry");
                    }
                    if (g_outage_store->target) {
                        wait ([&] {
                            return outage_probe_marker_count ("outage-source-response") == 1
                                   && outage_probe_marker_count ("outage-source-followup") == 1;
                        });
                        check (outage_probe_marker_count (response_marker) == 1
                                 && outage_probe_marker_count (followup_marker) == 1,
                               "post-commit probe markers did not execute exactly once");
                    }
                    ack (sequence, command);
                    return false;
                } else {
                    throw std::runtime_error ("unknown outage command: " + command);
                }
                ack (sequence, command);
            }
        }
        catch (const std::exception &error) {
            _sink.append ("outage-error|run=" + _run + "|seq=" + std::to_string (_sequence)
                          + "|phase=" + _phase + "|error=" + std::string (error.what ()));
        }
        return false;
    }

  private:
    std::uint64_t _expired_instance_probe_calls = 0;
    bool _expired_probe_baseline = false;

    template <class Predicate> void wait (Predicate observed)
    {
        const auto deadline = std::chrono::steady_clock::now () + std::chrono::seconds (60);
        while (!observed ()) {
            check (!_stopping.load (), "outage controller is stopping");
            check (std::chrono::steady_clock::now () < deadline, "outage observation timed out");
            std::this_thread::sleep_for (std::chrono::milliseconds (10));
        }
    }

    std::pair<std::uint64_t, std::string> next ()
    {
        std::uint64_t sequence = 0;
        std::string command;
        while (!_stopping.load ()) {
            std::ifstream input (_prefix + ".command");
            std::string run, encoded_sequence;
            if (std::getline (input, run, '\t') && std::getline (input, encoded_sequence, '\t')
                && std::getline (input, command) && run == _run) {
                sequence = std::stoull (encoded_sequence);
                if (sequence > _sequence) {
                    check (sequence == _sequence + 1, "outage command sequence skipped");
                    _sequence = sequence;
                    return {sequence, command};
                }
            }
            std::this_thread::sleep_for (std::chrono::milliseconds (10));
        }
        command.clear ();
        return {sequence, command};
    }

    void ack (std::uint64_t sequence, const std::string &command)
    {
        _sink.append ("outage-ack|run=" + _run + "|seq=" + std::to_string (sequence)
                      + "|phase=" + command);
    }

    fw::result_t<user_spot_probe_res_t> probe (const std::string &marker)
    {
        return _actors.request (fw::actor_id_t (_actor), user_spot_probe_req_t{marker})
          .timeout (std::chrono::seconds (5))
          .async<user_spot_probe_res_t> ()
          .result ();
    }

    static void check (bool condition, const std::string &message)
    {
        if (!condition)
            throw std::runtime_error (message);
    }

    event_sink_t &_sink;
    fw::actor_manager_t &_manager;
    fw::actor_client_t &_actors;
    runtime::location_runtime_t &_location;
    std::atomic_bool &_stopping;
    std::string _prefix, _run, _actor, _phase;
    std::uint64_t _sequence = 0, _instance = 0, _instances = 0;
    std::int64_t _recovered_lease = 0;
    fw::authority_snapshot_t _initial;
};

/* A runtime placement-weight change is recorded at once and written to the Location Store by the
 * publisher's renew schedule. A stage that relies on other nodes seeing the weight waits until this
 * node's descriptor carries it. */
bool wait_published_placement_weight (fw::service_provider_t &services,
                                      const std::string &mesh_name,
                                      int weight,
                                      const std::atomic_bool *stopping = nullptr)
{
    auto &store = services.get_required<fw::location_repository_t> ();
    const auto rid = zlink::routing_id_t::from (g_user_spot_node_rid).to_hex ();
    const auto deadline = std::chrono::steady_clock::now () + std::chrono::seconds (30);
    while (std::chrono::steady_clock::now () < deadline) {
        if (stopping && stopping->load ())
            return false;
        const auto listed = store.list_mesh_nodes (mesh_name).result ().value ();
        for (const auto &row : listed.items)
            if (row.rid.to_hex () == rid && row.placement_weight == weight)
                return true;
        std::this_thread::sleep_for (std::chrono::milliseconds (25));
    }
    return false;
}

/* Actor placement reads the requester's live discovery observation, which can lag behind the
 * Location Store publication. Wait until this host's own RID carries the requested weight there. */
bool wait_observed_placement_weight (fw::service_provider_t &services,
                                     const std::string &mesh_name,
                                     int weight,
                                     const std::atomic_bool *stopping = nullptr)
{
    auto &reader = services.get_required<runtime::live_location_reader_t> ();
    const auto rid = zlink::routing_id_t::from (g_user_spot_node_rid).to_hex ();
    const auto deadline = std::chrono::steady_clock::now () + std::chrono::seconds (30);
    while (std::chrono::steady_clock::now () < deadline) {
        if (stopping && stopping->load ())
            return false;
        const auto observation = reader.mesh_observation (mesh_name);
        if (observation
            && std::any_of (observation->sources.begin (), observation->sources.end (),
                            [&] (const auto &row) {
                                return row.available () && row.descriptor.rid.to_hex () == rid
                                       && row.descriptor.placement_weight == weight;
                            }))
            return true;
        std::this_thread::sleep_for (std::chrono::milliseconds (25));
    }
    return false;
}

/* Target role: create the fixed User Spot before this node is ready to host
 * anything else, drop the placement weight to zero so the source's Entry-Spot
 * Actor placement can never pick it, then run the reciprocal-discovery probe
 * and the post-join owner probe as background loops. */
class user_spot_target_service_t final : public fw::hosted_service_t
{
  public:
    user_spot_target_service_t (std::string mesh_name,
                                std::string spot_id,
                                std::string actor_id,
                                std::string source_node_rid,
                                int placement_weight,
                                std::string entry_join_restart_file) :
        _mesh_name (std::move (mesh_name)),
        _spot_id (std::move (spot_id)),
        _actor_id (std::move (actor_id)),
        _source_node_rid (std::move (source_node_rid)),
        _placement_weight (placement_weight),
        _entry_join_restart_file (std::move (entry_join_restart_file))
    {
    }

    fw::task_t<void> start (fw::service_provider_t &services) override
    {
        auto &spots = services.get_required<fw::spot_manager_t> ();
        auto &sink = services.get_required<event_sink_t> ();
        auto &runtime_options = services.get_required<fw::route_mesh_runtime_options_t> ();
        auto &routes = services.get_required<fw::route_client_t> ();
        auto &mesh_runtime = services.get_required<fw::route_mesh_runtime_t> ();
        auto &actors = services.get_required<fw::actor_client_t> ();

        /* Spot creation runs through the Location Store, which needs the mesh
         * node to have finished its own registration; retry rather than fail
         * the whole mode on an early attempt. */
        std::string target_node_rid;
        std::string state_name;
        const auto deadline = std::chrono::steady_clock::now () + std::chrono::seconds (60);
        while (true) {
            auto created = spots.get_or_create (_spot_id, cross_lang_user_spot_type)
                             .in_mesh (_mesh_name)
                             .creation_request (user_spot_create_req_t{"cross-language-user-spot"})
                             .timeout (std::chrono::seconds (15))
                             .async ()
                             .result ();
            if (created) {
                target_node_rid = std::string (created.value ().spot.node_rid ().value ());
                state_name = created.value ().state == fw::spot_create_state_t::created ? "created"
                             : created.value ().state == fw::spot_create_state_t::existing
                               ? "existing"
                               : "rejected";
                break;
            }
            if (std::chrono::steady_clock::now () >= deadline) {
                sink.append (
                  std::string ("user-spot-target-error|kind=")
                  + error_kind_wire_name (created.error_kind ()) + "|"
                  + (created.error () ? created.error ()->what () : "spot create failed"));
                co_return;
            }
            std::this_thread::sleep_for (std::chrono::milliseconds (250));
        }

        /* The fixed target Spot exists now. Exclude this node from the source
         * Actor's Entry-Spot placement so the join is a real cross-node
         * admission rather than a local self-join. A cell that wants the
         * opposite -- the create itself travelling to this node -- starts the
         * target with --placement-weight 100 and the source with 0. */
        runtime_options.mesh (_mesh_name).placement_weight (_placement_weight);
        if (!wait_published_placement_weight (services, _mesh_name, _placement_weight)) {
            sink.append (
              "user-spot-target-error|kind=unavailable|placement weight was not published");
            co_return;
        }
        sink.append ("user-spot-created|spot=" + _spot_id + "|nodeRid=" + target_node_rid
                     + "|state=" + state_name);
        write_ready ();

        if (!_source_node_rid.empty ()) {
            _discovery = std::thread ([this, &sink, &routes, &mesh_runtime] {
                observe_source_peer (sink, routes, mesh_runtime);
            });
        }
        if (!g_sealed_join || !g_sealed_join->enabled ())
            _probe = std::thread ([this, &sink, &actors, target_node_rid] {
                probe_joined_actor (sink, actors, target_node_rid);
            });
        if (g_outage_store) {
            auto &manager = services.get_required<fw::actor_manager_t> ();
            auto &location = services.get_required<runtime::location_runtime_t> ();
            _outage = std::thread ([this, &sink, &manager, &actors, &location] {
                outage_control_t control (sink, manager, actors, location, _stopping);
                control.run (false);
            });
        }
        co_return;
    }

    void stop () noexcept override
    {
        _stopping.store (true);
        if (_outage.joinable ()) {
            _outage.join ();
        }
        if (_discovery.joinable ()) {
            _discovery.join ();
        }
        if (_probe.joinable ()) {
            _probe.join ();
        }
    }

  private:
    void observe_source_peer (event_sink_t &sink,
                              fw::route_client_t &routes,
                              fw::route_mesh_runtime_t &mesh_runtime)
    {
        const auto deadline = std::chrono::steady_clock::now () + std::chrono::seconds (120);
        while (!_stopping.load () && std::chrono::steady_clock::now () < deadline) {
            const auto snapshot = mesh_runtime.snapshot (_mesh_name);
            if (snapshot->ready_peer_count > 0) {
                auto reply =
                  routes
                    .request_to_node (_mesh_name, zlink::routing_id_t::from (_source_node_rid),
                                      user_spot_discovery_probe_req_t{"reciprocal-discovery"})
                    .timeout (std::chrono::seconds (2))
                    .async<user_spot_discovery_probe_res_t> ()
                    .result ();
                if (reply && reply.value ().node_rid == _source_node_rid) {
                    sink.append ("user-spot-source-peer-ready|ready=true|peers="
                                 + std::to_string (snapshot->ready_peer_count));
                    return;
                }
            }
            std::this_thread::sleep_for (std::chrono::milliseconds (100));
        }
        if (!_stopping.load ()) {
            sink.append ("user-spot-source-peer-ready|ready=false|reason=probe-timeout");
        }
    }

    /* Move the first Actor out of the fixed User Spot, then let the harness
   * restart the destination before moving the second Actor. */
    void entry_join_back (event_sink_t &sink,
                          fw::actor_client_t &actors,
                          const std::string &own_node_rid)
    {
        const auto restart_actor_id = _actor_id + "-restart";
        const auto begin = [&] (const std::string &id, const std::string &phase) {
            auto reply = actors.request (fw::actor_id_t (id), begin_entry_spot_join_req_t{phase})
                           .timeout (std::chrono::seconds (45))
                           .async<user_spot_join_res_t> ()
                           .result ();
            if (!reply) {
                sink.append (std::string ("entry-join-error|kind=")
                             + error_kind_wire_name (reply.error_kind ()) + "|phase=" + phase
                             + "|actor=" + id);
                return false;
            }
            sink.append ("entry-join-request-reply|phase=" + phase
                         + "|accepted=" + (reply.value ().accepted ? "true" : "false")
                         + "|actor=" + reply.value ().actor_id);
            return reply.value ().accepted;
        };
        const auto wait_owner = [&] (const std::string &id, bool expect_local_owner) {
            const auto deadline = std::chrono::steady_clock::now () + std::chrono::seconds (90);
            std::string last = "none";
            while (!_stopping.load () && std::chrono::steady_clock::now () < deadline) {
                auto reply =
                  actors.request (fw::actor_id_t (id), user_spot_probe_req_t{"entry-join-probe"})
                    .timeout (std::chrono::seconds (5))
                    .async<user_spot_probe_res_t> ()
                    .result ();
                if (reply) {
                    last = reply.value ().node_rid;
                    if ((last == own_node_rid) == expect_local_owner) {
                        if (!expect_local_owner) {
                            sink.append ("entry-join-probe|actor=" + id + "|nodeRid=" + last
                                         + "|originRid=" + own_node_rid);
                        }
                        return true;
                    }
                } else {
                    last = error_kind_wire_name (reply.error_kind ());
                }
                std::this_thread::sleep_for (std::chrono::milliseconds (500));
            }
            if (!_stopping.load ()) {
                sink.append ("entry-join-probe-timeout|actor=" + id + "|last=" + last);
            }
            return false;
        };
        if (!begin (_actor_id, "join") || !wait_owner (_actor_id, false)
            || !wait_owner (restart_actor_id, true)) {
            return;
        }
        const auto restart_deadline =
          std::chrono::steady_clock::now () + std::chrono::seconds (180);
        while (!std::ifstream (_entry_join_restart_file).good ()) {
            if (_stopping.load ()) {
                return;
            }
            if (std::chrono::steady_clock::now () >= restart_deadline) {
                sink.append ("entry-join-restart-start-timeout|file=" + _entry_join_restart_file);
                return;
            }
            std::this_thread::sleep_for (std::chrono::milliseconds (25));
        }
        if (!_stopping.load ()) {
            begin (restart_actor_id, "restart");
        }
    }

    void probe_joined_actor (event_sink_t &sink,
                             fw::actor_client_t &actors,
                             const std::string &target_node_rid)
    {
        if (!g_user_spot_join_observer.wait (std::chrono::seconds (75))) {
            if (!_stopping.load ()) {
                sink.append ("user-spot-probe-timeout|targetRid=" + target_node_rid
                             + "|failure=join-not-observed");
            }
            return;
        }
        const auto deadline = std::chrono::steady_clock::now () + std::chrono::seconds (90);
        std::string last_failure = "none";
        while (!_stopping.load () && std::chrono::steady_clock::now () < deadline) {
            auto reply =
              actors
                .request (fw::actor_id_t (_actor_id), user_spot_probe_req_t{"target-owner-probe"})
                .timeout (std::chrono::seconds (5))
                .async<user_spot_probe_res_t> ()
                .result ();
            if (reply && reply.value ().node_rid == target_node_rid) {
                sink.append ("user-spot-probe|nodeRid=" + reply.value ().node_rid
                             + "|targetRid=" + target_node_rid + "|actor=" + reply.value ().actor_id
                             + "|stateVersion=" + std::to_string (reply.value ().state_version));
                if (!_entry_join_restart_file.empty ()) {
                    entry_join_back (sink, actors, target_node_rid);
                }
                return;
            }
            last_failure = reply ? "unexpected-owner:" + reply.value ().node_rid
                                 : error_kind_wire_name (reply.error_kind ());
            std::this_thread::sleep_for (std::chrono::milliseconds (500));
        }
        if (!_stopping.load ()) {
            sink.append ("user-spot-probe-timeout|targetRid=" + target_node_rid
                         + "|failure=" + last_failure);
        }
    }

    std::string _mesh_name;
    std::string _spot_id;
    std::string _actor_id;
    std::string _source_node_rid;
    int _placement_weight = 0;
    std::string _entry_join_restart_file;
    std::atomic<bool> _stopping{false};
    std::thread _discovery;
    std::thread _probe;
    std::thread _outage;
};

/* Source role: create the Actor through the local Entry Spot (placement weight
 * keeps it here), then ask it to defer a joinSpot() into the foreign target
 * User Spot. */
class user_spot_source_service_t final : public fw::hosted_service_t
{
  public:
    user_spot_source_service_t (std::string mesh_name,
                                std::string spot_id,
                                std::string actor_id,
                                std::string start_file,
                                int placement_weight,
                                bool entry_join) :
        _mesh_name (std::move (mesh_name)),
        _spot_id (std::move (spot_id)),
        _actor_id (std::move (actor_id)),
        _start_file (std::move (start_file)),
        _placement_weight (placement_weight),
        _entry_join (entry_join)
    {
    }

    fw::task_t<void> start (fw::service_provider_t &services) override
    {
        auto &sink = services.get_required<event_sink_t> ();
        auto &actor_manager = services.get_required<fw::actor_manager_t> ();
        auto &actors = services.get_required<fw::actor_client_t> ();
        auto &mesh_runtime = services.get_required<fw::route_mesh_runtime_t> ();
        auto &runtime_options = services.get_required<fw::route_mesh_runtime_options_t> ();
        auto *location =
          g_outage_store ? &services.get_required<runtime::location_runtime_t> () : nullptr;
        auto &publisher = services.get_required<fw::spot_publisher_client_t> ();
        auto &routes = services.get_required<fw::route_client_t> ();
        write_ready ();
        if (const auto topic = option ("publish-topic"); !topic.empty ()) {
            _worker = std::thread ([this, topic, &sink, &mesh_runtime, &publisher, &routes] {
                if (wait_for_peer (sink, mesh_runtime) && wait_for_file (sink, _start_file))
                    publish_to_spots (sink, publisher, routes, topic);
            });
            co_return;
        }
        _worker = std::thread ([this, &services, &sink, &actor_manager, &actors, &mesh_runtime,
                                &runtime_options, location] {
            run (services, sink, actor_manager, actors, mesh_runtime, runtime_options, location);
        });
        co_return;
    }

    void stop () noexcept override
    {
        _stopping.store (true);
        if (_worker.joinable ()) {
            _worker.join ();
        }
    }

  private:
    bool wait_for_peer (event_sink_t &sink, fw::route_mesh_runtime_t &mesh_runtime)
    {
        const auto discovery_deadline =
          std::chrono::steady_clock::now () + std::chrono::seconds (60);
        while (mesh_runtime.snapshot (_mesh_name)->ready_peer_count == 0) {
            if (_stopping.load ()) {
                return false;
            }
            if (std::chrono::steady_clock::now () >= discovery_deadline) {
                sink.append ("user-spot-source-peer-ready|ready=false|reason=discovery-timeout");
                return false;
            }
            std::this_thread::sleep_for (std::chrono::milliseconds (100));
        }
        sink.append ("user-spot-source-peer-ready|ready=true");
        return true;
    }

    /* Each round is one publish and one Spot send to the subscribing Spot. A
     * later marker that arrives without the publish proves the publish was lost. */
    void publish_to_spots (event_sink_t &sink,
                           const fw::spot_publisher_client_t &publisher,
                           fw::route_client_t &routes,
                           const std::string &topic)
    {
        for (int round = 1; round <= 3 && !_stopping.load (); ++round) {
            const auto value = std::to_string (round);
            const auto published =
              publisher.publish (_mesh_name, topic, test_host_published_event_t{value})
                .metadata ("spot-publish-key", "spot-publish-value")
                .async ()
                .result ();
            sink.append ("spot-publish-sent|" + value + "|"
                         + (published ? "ok" : published.error ()->what ()));
            std::this_thread::sleep_for (std::chrono::milliseconds (200));
            const auto marked =
              routes.send_to_spot (_spot_id, test_host_profile_send_t{value}).async ().result ();
            sink.append ("spot-publish-marker-sent|" + value + "|"
                         + (marked ? "ok" : marked.error ()->what ()));
        }
    }

    void run (fw::service_provider_t &services,
              event_sink_t &sink,
              fw::actor_manager_t &actor_manager,
              fw::actor_client_t &actors,
              fw::route_mesh_runtime_t &mesh_runtime,
              fw::route_mesh_runtime_options_t &runtime_options,
              runtime::location_runtime_t *location)
    {
        if (!wait_for_peer (sink, mesh_runtime))
            return;

        /* Reciprocal barrier: the harness touches this file once BOTH sides
         * have observed the peer, matching the Node and Java sources. */
        if (!_start_file.empty () && !wait_for_file (sink, _start_file))
            return;

        if (const auto *timeout = std::getenv ("ZLINK_CROSS_LATE_REQUEST_TIMEOUT_MS")) {
            probe_sealed_actor (sink, actors, timeout);
            return;
        }

        /* --placement-weight 0 removes this node from the candidate set of its
         * own Actor placement, so the create must be admitted by a node of
         * another language.  The publisher writes the descriptor update on its
         * renew schedule, so the create waits until the Store carries it. */
        if (_placement_weight != 100) {
            runtime_options.mesh (_mesh_name).placement_weight (_placement_weight);
            if (!wait_published_placement_weight (services, _mesh_name, _placement_weight,
                                                  &_stopping)) {
                sink.append ("user-spot-source-error|kind=unavailable|placement weight was not "
                             "published");
                return;
            }
            if (!wait_observed_placement_weight (services, _mesh_name, _placement_weight,
                                                 &_stopping)) {
                sink.append ("user-spot-source-error|kind=unavailable|placement weight was not "
                             "observed locally");
                return;
            }
            sink.append ("user-spot-source-placement-weight|weight="
                         + std::to_string (_placement_weight));
        }

        auto created = create_join_actor (actor_manager, _actor_id, _mesh_name);
        if (!created) {
            sink.append (std::string ("user-spot-source-error|kind=")
                         + error_kind_wire_name (created.error_kind ()) + "|"
                         + (created.error () ? created.error ()->what () : "actor create failed"));
            return;
        }
        const auto status = std::visit (
          [] (const auto &value) -> std::string {
              using value_t = std::decay_t<decltype (value)>;
              if constexpr (std::is_same_v<value_t, fw::actor_create_created_t>) {
                  return "created";
              } else if constexpr (std::is_same_v<value_t, fw::actor_create_existing_t>) {
                  return "existing";
              } else {
                  return "rejected";
              }
          },
          created.value ());
        const auto owner_node = std::visit (
          [] (const auto &value) -> std::string {
              using value_t = std::decay_t<decltype (value)>;
              if constexpr (std::is_same_v<value_t, fw::actor_create_rejected_t>) {
                  return "none";
              } else {
                  return std::string (value.actor.node_rid ().value ());
              }
          },
          created.value ());
        sink.append ("user-spot-source-actor-created|status=" + status + "|node=" + owner_node);

        std::unique_ptr<outage_control_t> outage;
        if (g_outage_store) {
            outage = std::make_unique<outage_control_t> (sink, actor_manager, actors, *location,
                                                         _stopping);
            if (!outage->run (true))
                return;
        }

        if (!request_user_spot_join (sink, actors, _actor_id))
            return;
        if (outage)
            outage->run (false);

        if (_entry_join) {
            const auto restart_actor_id = _actor_id + "-restart";
            auto second = create_join_actor (actor_manager, restart_actor_id, _mesh_name);
            sink.append (
              std::string ("entry-join-restart-actor-created|status=")
              + (second && std::holds_alternative<fw::actor_create_created_t> (second.value ())
                   ? "created"
                   : "other"));
            request_user_spot_join (sink, actors, restart_actor_id);
        }
    }


    bool request_user_spot_join (event_sink_t &sink,
                                 fw::actor_client_t &actors,
                                 const std::string &actor_id)
    {
        auto reply = actors
                       .request (fw::actor_id_t (actor_id),
                                 begin_user_spot_join_req_t{_spot_id, "canonical-28"})
                       .timeout (std::chrono::seconds (45))
                       .async<user_spot_join_res_t> ()
                       .result ();
        if (!reply) {
            sink.append (std::string ("user-spot-source-error|kind=")
                         + error_kind_wire_name (reply.error_kind ()) + "|"
                         + (reply.error () ? reply.error ()->what () : "begin join failed"));
            return false;
        }
        sink.append (std::string ("user-spot-join-request-reply|accepted=")
                     + (reply.value ().accepted ? "true" : "false")
                     + "|actor=" + reply.value ().actor_id + "|spot=" + reply.value ().spot_id);
        return true;
    }

    bool wait_for_file (event_sink_t &sink, const std::string &file)
    {
        const auto deadline = std::chrono::steady_clock::now () + std::chrono::seconds (60);
        while (!std::ifstream (file).good ()) {
            if (_stopping.load ())
                return false;
            if (std::chrono::steady_clock::now () >= deadline) {
                sink.append ("user-spot-source-start-timeout|file=" + file);
                return false;
            }
            std::this_thread::sleep_for (std::chrono::milliseconds (25));
        }
        return true;
    }

    void probe_sealed_actor (event_sink_t &sink, fw::actor_client_t &actors, const char *timeout_ms)
    {
        const auto submitted =
          actors.send (fw::actor_id_t (_actor_id), user_spot_late_send_t{"late-send"})
            .async ()
            .result ();
        sink.append (submitted ? "late-actor-send|submitted=true"
                               : "late-actor-send|submitted=false|kind="
                                   + error_kind_wire_name (submitted.error_kind ()));
        if (!wait_for_file (sink, _start_file + ".request"))
            return;
        const auto timeout = std::chrono::milliseconds (std::stoi (timeout_ms));
        const auto started = std::chrono::steady_clock::now ();
        const auto result =
          actors.request (fw::actor_id_t (_actor_id), user_spot_probe_req_t{"late-request"})
            .timeout (timeout)
            .async<user_spot_probe_res_t> ()
            .result ();
        const auto elapsed = std::chrono::duration_cast<std::chrono::milliseconds> (
          std::chrono::steady_clock::now () - started);
        sink.append (std::string ("late-actor-request|kind=")
                     + (result ? "success" : error_kind_wire_name (result.error_kind ()))
                     + "|elapsedMs=" + std::to_string (elapsed.count ())
                     + "|message=" + (result ? "" : result.error ()->what ()));
    }

    std::string _mesh_name;
    std::string _spot_id;
    std::string _actor_id;
    std::string _start_file;
    int _placement_weight = 100;
    bool _entry_join = false;
    std::atomic<bool> _stopping{false};
    std::thread _worker;
};

std::vector<std::string> parse_etcd_endpoints (std::string_view raw)
{
    std::vector<std::string> endpoints;
    std::size_t start = 0;
    while (start <= raw.size ()) {
        const auto comma = raw.find (',', start);
        auto part =
          raw.substr (start, comma == std::string_view::npos ? raw.size () - start : comma - start);
        while (!part.empty () && (part.front () == ' ' || part.front () == '\t'))
            part.remove_prefix (1);
        while (!part.empty () && (part.back () == ' ' || part.back () == '\t'))
            part.remove_suffix (1);
        if (!part.empty ())
            endpoints.emplace_back (part);
        if (comma == std::string_view::npos)
            break;
        start = comma + 1;
    }
    if (endpoints.empty ())
        throw std::invalid_argument ("--etcd-endpoints must contain at least one endpoint");
    return endpoints;
}

/* Shared Location/Relocation Store wiring: prefers --etcd-endpoints when
 * supplied; falls back to Redis otherwise. */
void configure_user_spot_stores (fw::zlink_framework_options_t &options, bool target)
{
    const auto etcd_it = host_args.find ("etcd-endpoints");
    const bool use_etcd = etcd_it != host_args.end ();
    std::shared_ptr<fw::location_store_t> location;
    std::string redis_endpoint;
    std::string redis_prefix;
    if (use_etcd) {
#ifdef ZLINK_CROSS_LANG_WITH_ETCD
        auto endpoints = parse_etcd_endpoints (etcd_it->second);
        const auto ns_it = host_args.find ("etcd-namespace");
        if (ns_it == host_args.end () || ns_it->second.empty ())
            throw std::invalid_argument (
              "--etcd-namespace is required when --etcd-endpoints is set");
        location =
          std::make_shared<fw::etcd::etcd_location_store_t> (fw::etcd::etcd_location_options_t{
            .endpoints = std::move (endpoints), .key_namespace = ns_it->second});
#else
        throw std::runtime_error (
          "--etcd-endpoints requires building zlink_cpp_cross_language_host with "
          "-DVCPKG_MANIFEST_FEATURES=etcd -DZLINK_FRAMEWORK_CPP_WITH_ETCD=ON");
#endif
    } else {
        redis_endpoint = require ("redis-endpoint");
        redis_prefix = option ("redis-key-prefix", "zlink-cross-user-spot-join");
        location =
          std::make_shared<fw::redis::redis_location_store_t> (fw::redis::redis_location_options_t{
            .connection_string = redis_endpoint, .key_prefix = redis_prefix + ":location"});
    }
    if (!option ("outage-control-prefix").empty ()) {
        require ("outage-run-id");
        const auto order = require ("outage-order");
        if (order != "before-expiry" && order != "after-expiry")
            throw std::invalid_argument ("invalid outage expiry scenario");
        g_outage_store = std::make_shared<outage_location_store_t> (
          location, require ("actor-id"), require ("mesh-name"), require ("node-rid"), target);
        options.add_location_store (g_outage_store);
        auto &locations = options.configure_locations ();
        const auto &profile = g_outage_store->profile;
        locations.owner_lease_fencing_margin = profile.duration ("fencingMarginMs");
        locations.owner_lease_renew_interval = profile.duration ("renewIntervalMs");
        locations.owner_lease_ttl = profile.duration ("ttlMs");
        locations.owner_lease_renew_timeout = profile.duration ("renewTimeoutMs");
        locations.store_failure_grace = profile.duration ("storeFailureGraceMs");
        fw::detail::validate_location_options (locations);
    } else {
        options.add_location_store (location);
    }
    if (!use_etcd) {
        options.add_relocation_store (std::make_shared<fw::redis::redis_relocation_store_t> (
          fw::redis::redis_relocation_options_t{.connection_string = redis_endpoint,
                                                .key_prefix = redis_prefix + ":relocation"}));
    }
}

int run_login_queue_server (int argc, char **argv)
{
    auto app = fw::app_t::create ();

    auto markers = std::make_unique<login_admission_queue::server_markers_t> ();
    auto &files = *markers;
    fw::object_role_t role;
    if (files.role == "object-server")
        role = fw::object_role_t::server;
    else if (files.role == "object-client")
        role = fw::object_role_t::client;
    else
        throw std::runtime_error ("Unexpected login queue role: " + files.role);

    auto &options = app.add_zlink_framework ();
    configure_user_spot_stores (options, false);
    options.add_route_mesh (require ("mesh-name"))
      .listen (require ("bind-endpoint"))
      .set_automatic_routing_id_prefix (files.role)
      .set_object_role (role);
    using login_admission::setting;
    options.add_stream_node ("login")
      .bind (require ("stream-endpoint"))
      .register_session<login_admission_queue::session_t> ()
      .set_authentication_packet_name (files.packet)
      .set_max_concurrent_authentications (std::stoi (setting ("ZLINK_LOGIN_QUEUE_LOCAL_LIMIT")))
      .set_admission_queue_enabled (true)
      .set_admission_queue_key (setting ("ZLINK_LOGIN_QUEUE_KEY"))
      .set_admission_global_limit (std::stoi (setting ("ZLINK_LOGIN_QUEUE_GLOBAL_LIMIT")));
    options.services ().add_singleton (std::move (markers));
    return login_admission_queue::run_server (app, files, argc, argv);
}

int run_stream_connector ()
{
    /* Connector against a peer-language STREAM server: proves the frame/codec
     * wire and, with --expect-close, the session-closing reason contract. */
    event_sink_t sink (option ("event-file"));
    zlink::stream_connector::connector_options_t options;
    options.endpoint = require ("stream-endpoint");
    options.connect_timeout = std::chrono::milliseconds (5000);
    options.request_timeout = std::chrono::milliseconds (5000);
    options.dispatch_mode = zlink::stream_connector::dispatch_mode_t::immediate;
    auto client = zlink::stream_connector::connector_factory_t::create (options);
    if (!client.connect ()) {
        throw std::runtime_error ("stream connect failed");
    }

    std::mutex gate;
    std::optional<zlink::stream_connector::close_reason_t> observed;
    auto state_subscription = client.on_connection_state_changed (
      [&] (const zlink::stream_connector::connection_state_changed_t &event) {
          if (!event.close_reason) {
              return;
          }
          if (event.current == zlink::stream_connector::connection_state_t::disconnected
              || event.current == zlink::stream_connector::connection_state_t::closed) {
              const std::lock_guard<std::mutex> lock (gate);
              if (!observed) {
                  observed = event.close_reason;
              }
          }
      });

    /* The peer raw-stream sessions answer a "RawPing" packet whose payload is a
     * plain JSON string and reply with a JSON string, so the STREAM row does
     * not depend on a shared DTO. */
    const auto value = option ("value", "cpp-to-peer");
    auto reply = client.request (std::string (value))
                   .packet_name ("RawPing")
                   .timeout (std::chrono::milliseconds (5000))
                   .submit<std::string> ();
    if (!reply) {
        throw std::runtime_error (
          std::string ("stream request failed: ")
          + (reply.error () ? reply.error ()->message : std::string ("unknown error")));
    }
    sink.append ("connector-reply|" + reply.value ());
    write_ready ();

    if (option ("expect-close") == "true") {
        const auto deadline = std::chrono::steady_clock::now () + std::chrono::seconds (30);
        while (std::chrono::steady_clock::now () < deadline) {
            (void) client.dispatch ();
            {
                const std::lock_guard<std::mutex> lock (gate);
                if (observed) {
                    break;
                }
            }
            std::this_thread::sleep_for (std::chrono::milliseconds (50));
        }
        const std::lock_guard<std::mutex> lock (gate);
        if (!observed) {
            throw std::runtime_error ("no close reason observed");
        }
        using reason_t = zlink::stream_connector::close_reason_t;
        const auto reason = *observed;
        sink.append (std::string ("connector-close|")
                     + (reason == reason_t::server_drain        ? "server_drain"
                        : reason == reason_t::idle_timeout      ? "idle_timeout"
                        : reason == reason_t::heartbeat_timeout ? "heartbeat_timeout"
                        : reason == reason_t::client_close      ? "client_close"
                        : reason == reason_t::protocol_error    ? "protocol_error"
                                                                : "transport_error"));
    }
    return 0;
}

} // namespace

int main (int argc, char **argv)
{
    if (argc < 2) {
        std::cerr << "usage: cross_language_host <mode> [--option value ...]" << std::endl;
        return 2;
    }
    const std::string mode = argv[1];
    for (int index = 2; index + 1 < argc; index++) {
        const std::string argument = argv[index];
        if (argument.rfind ("--", 0) == 0) {
            host_args[argument.substr (2)] = argv[index + 1];
            index++;
        }
    }

    try {
        if (mode == "actor-destroy-owner" || mode == "actor-destroy-caller") {
            return actor_destroy::run_host (argc, argv, mode == "actor-destroy-owner", host_args);
        }
        if (mode == "login-admission-queue-server")
            return run_login_queue_server (argc, argv);
        if (mode == "login-admission-queue-connector")
            return login_admission_queue::run_connector (require ("stream-endpoint"),
                                                         require ("peer-stream-endpoint"));
        if (mode == "login-admission-connector") {
            return login_admission::run_connector (require ("stream-endpoint"));
        }
        if (mode == "stream-connector") {
            return run_stream_connector ();
        }
        if (mode == "message-follow") {
            return run_message_follow_host ();
        }

        auto app = fw::app_t::create ();
        if (mode == "user-spot-target") {
            g_sealed_join = std::make_shared<sealed_join_observation_t> (
              option ("actor-id", "cross-lang-user-spot-actor"), option ("event-file") + ".flow",
              [] (const std::string &line) { user_spot_event (line); });
            if (g_sealed_join->enabled ())
                app.logging ().use_callback_sink (
                  [] (const fw::log_record_t &record) { g_sealed_join->observe (record); });
        }
        app.add_zlink_framework ([&] (fw::zlink_framework_options_t &options) {
            auto sink = std::make_unique<event_sink_t> (option ("event-file"));
            g_user_spot_sink = sink.get ();
            options.services ().add_singleton<event_sink_t> (std::move (sink));

            if (mode == "user-spot-source" || mode == "user-spot-target") {
                /* User-Spot JoinSpot (spec 15 section 4.2): an Actor created
                 * through the local Entry Spot joins a fixed User Spot owned
                 * by the foreign peer. Object-role mesh (spots are hosted
                 * here), so a Location Store is mandatory. */
                const auto target = mode == "user-spot-target";
                const auto mesh_name = require ("mesh-name");
                g_user_spot_node_rid = require ("node-rid");
                options.configure_dispatch ().message_flow (fw::message_flow_log_mode_t::normal);
                const bool late_request_client =
                  !target && std::getenv ("ZLINK_CROSS_LATE_REQUEST_TIMEOUT_MS") != nullptr;
                const bool disable_relocation =
                  option ("disable-relocation", "0") == "1" || !option ("publish-topic").empty ();
                configure_user_spot_stores (options, target);

                auto mesh = options.add_route_mesh (mesh_name);
                mesh.listen (require ("bind-endpoint"))
                  .set_routing_id (zlink::routing_id_t::from (g_user_spot_node_rid))
                  /* Both roles start eligible: this node's own framework Entry
                   * Spot is itself placed through the Location Store, and a
                   * node that is ineligible at startup cannot create it.  Each
                   * role applies its --placement-weight afterwards, once that
                   * Spot exists. */
                  .set_placement_weight (100);
                mesh.channel_name (mesh_name).server ();
                if (late_request_client) {
                    mesh.objects ().client ();
                    return;
                }
                mesh.objects ().server ();
                mesh.add_route_request_handler<user_spot_discovery_probe_handler_t,
                                               user_spot_discovery_probe_req_t,
                                               user_spot_discovery_probe_res_t> (
                  user_spot_discovery_probe_req_t::packet_name);
                mesh.add_entry_spot<relocation_entry_spot_t> (
                  [] (fw::entry_spot_context_t context) {
                      return std::make_shared<relocation_entry_spot_t> (std::move (context));
                  });
                if (target) {
                    mesh.add_spot_factory<relocation_user_spot_t> (
                      cross_lang_user_spot_type,
                      [] (fw::spot_context_t context) {
                          return std::make_shared<relocation_user_spot_t> (std::move (context));
                      },
                      [] (auto &factory) { factory.disable_relocation (); });
                }
                mesh.add_actor_factory<relocation_actor_t, relocation_actor_factory_t> (
                  cross_lang_actor_type, std::make_shared<relocation_actor_factory_t> (),
                  [disable_relocation] (auto &factory) {
                      if (disable_relocation) {
                          factory.disable_relocation ();
                      } else {
                          factory.template preserve_state_with<relocation_actor_adapter_t> ();
                      }
                  });
                return;
            }
            if (mode == "channel-server") {
                const auto endpoint = require ("server-endpoint");
                options.add_client_server_channel (require ("channel-name"))
                  .server ()
                  .set_bind_host (host_from_tcp_endpoint (endpoint))
                  .set_advertise_host (host_from_tcp_endpoint (endpoint))
                  .listen (port_from_tcp_endpoint (endpoint))
                  .add_handler_group ("cross-language");
                options.handlers ()
                  .group ("cross-language")
                  .add<profile_request_handler_t> ()
                  .add_send<profile_send_handler_t> ();
                return;
            }
            if (mode == "channel-client") {
                options.add_client_server_channel (require ("channel-name"))
                  .client ()
                  .connect (require ("server-endpoint"));
                return;
            }
            if (mode == "channel-publisher") {
                /* A manually-bound publisher without a routing identity
                 * runs on the native path and needs no Location Store. */
                options.add_fanout_channel (require ("channel-name"))
                  .enable_publisher (require ("publisher-endpoint"));
                return;
            }
            if (mode == "login-admission-server") {
                options.services ().add_singleton<login_admission::barrier_t> ();
                options.add_stream_node ("stream.login-admission")
                  .bind (require ("stream-endpoint"))
                  .register_session<login_admission::session_t> ()
                  .set_authentication_packet_name (login_admission::setting ("ZLINK_LOGIN_PACKET"))
                  .set_max_concurrent_authentications (
                    std::stoi (login_admission::setting ("ZLINK_LOGIN_LIMIT")))
                  .set_authentication_retry_delay (std::chrono::milliseconds (
                    std::stoi (login_admission::setting ("ZLINK_LOGIN_RETRY_MS"))));
                return;
            }
            if (mode == "stream-server") {
                options.add_stream_node ("stream.raw")
                  .bind (require ("stream-endpoint"))
                  .register_session<raw_stream_session_t> ();
                return;
            }
            if (mode == "spot-route-server") {
                const auto channel = require ("channel-name");
                auto mesh = options.add_route_mesh (channel);
                /* Route-only mesh: no spot hosting, so no object role and no
                 * Location Store requirement. */
                mesh.set_object_role (fw::object_role_t::none);
                mesh.listen (require ("server-endpoint"));
                mesh.set_routing_id (
                  zlink::routing_id_t::from (option ("node-rid", "cpp-spot-route")));
                mesh.channel_name (channel).server ();
                mesh.add_route_request_handler<spot_route_request_handler_t,
                                               test_host_spot_route_request_t,
                                               test_host_spot_route_reply_t> (
                  test_host_spot_route_request_t::packet_name);
                mesh.add_route_request_handler<spot_route_fail_handler_t,
                                               test_host_spot_route_fail_request_t,
                                               test_host_spot_route_reply_t> (
                  test_host_spot_route_fail_request_t::packet_name);
                return;
            }
            if (mode == "spot-route-client") {
                const auto channel = require ("channel-name");
                auto mesh = options.add_route_mesh (channel);
                mesh.set_object_role (fw::object_role_t::none);
                mesh.listen (require ("bind-endpoint"));
                mesh.set_routing_id (
                  zlink::routing_id_t::from (option ("node-rid", "cpp-spot-route-client")));
                /* RegistryMessaging e2e convention: every route mesh member
                 * exposes the channel server role, and peers connect by
                 * endpoint; the routing id is learned from admission. */
                mesh.channel_name (channel).server ();
                mesh.peer_connections ().connect (require ("server-endpoint"));
                return;
            }
            if (mode == "channel-subscriber") {
                auto channel = options.add_fanout_channel (require ("channel-name"));
                channel.connect (require ("publisher-endpoint"));
                channel.use_handler_group ("cross-language");
                options.handlers ()
                  .group ("cross-language")
                  .add_publish<published_event_handler_t> ();
                return;
            }
            throw std::runtime_error ("unsupported mode '" + mode + "'");
        });

        if (mode == "channel-client") {
            app.add_hosted_service (std::make_unique<channel_client_service_t> (
              require ("channel-name"), option ("value", "cpp-to-peer"),
              option ("metadata-value")));
        }
        if (mode == "channel-publisher") {
            app.add_hosted_service (std::make_unique<fanout_publish_service_t> (
              require ("channel-name"), require ("topic"), option ("value", "cpp-publish")));
        }
        if (mode == "spot-route-client") {
            app.add_hosted_service (std::make_unique<spot_route_client_service_t> (
              require ("channel-name"), require ("peer-rid"), option ("value", "cpp-spot-route")));
        }
        const bool entry_join = option ("entry-join", "0") == "1";
        if (mode == "user-spot-target") {
            /* Ready is written by the service itself, after the fixed User
             * Spot exists and --placement-weight has been applied. */
            app.add_hosted_service (std::make_unique<user_spot_target_service_t> (
              require ("mesh-name"), require ("spot-id"),
              option ("actor-id", "cross-lang-user-spot-actor"), option ("peer-rid"),
              std::stoi (option ("placement-weight", "0")),
              entry_join ? require ("restart-file") : std::string ()));
        }
        if (mode == "user-spot-source") {
            app.add_hosted_service (std::make_unique<user_spot_source_service_t> (
              require ("mesh-name"), require ("spot-id"),
              option ("actor-id", "cross-lang-user-spot-actor"), option ("start-file"),
              std::stoi (option ("placement-weight", "100")), entry_join));
        }
        if (mode == "channel-server" || mode == "channel-subscriber" || mode == "stream-server"
            || mode == "spot-route-server" || mode == "login-admission-server") {
            write_ready ();
        }
        return app.run (argc, argv);
    }
    catch (const std::exception &error) {
        std::cerr << "cross-language host failed: " << error.what () << std::endl;
        return 1;
    }
}
