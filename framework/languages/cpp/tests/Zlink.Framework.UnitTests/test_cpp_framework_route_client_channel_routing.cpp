/* SPDX-License-Identifier: Elastic-2.0 */
#include "../support/telemetry_observation.hpp"

#include <zlink/json.hpp>
#include "../support/runtime_failure_fixture.hpp"

#include <zlink/framework.hpp>

#include "runtime/channels/channel_runtime.hpp"
#include "runtime/channels/channel_runtime_manager.hpp"
#include "runtime/messaging/envelope_codec.hpp"

#include "runtime/diagnostics/dispatch_options_access.hpp"

#include <zlink/Contracts/Core/context.hpp>
#include <zlink/Contracts/Eventing/monitor.hpp>
#include <zlink/Contracts/Eventing/poller.hpp>
#include <zlink/Contracts/Messaging/topic_message.hpp>
#include <zlink/Contracts/Sockets/pubsub_socket_contracts.hpp>
#include <zlink/Contracts/Sockets/results.hpp>

#include <gtest/gtest.h>

#include <atomic>
#include <chrono>
#include <exception>
#include <functional>
#include <future>
#include <iostream>
#include <memory>
#include <string>
#include <thread>
#include <utility>
#include <vector>

namespace
{

struct route_request_t
{
    static constexpr const char *packet_name = "channel-route.request";
    int value{};
};
}

template <> struct zlink::json::dto_traits<route_request_t>
{
    static constexpr auto fields =
      std::tuple{zlink::json::field ("value", &route_request_t::value)};
};

namespace
{


struct route_reply_t
{
    int value{};
};
}

template <> struct zlink::json::dto_traits<route_reply_t>
{
    static constexpr auto fields = std::tuple{zlink::json::field ("value", &route_reply_t::value)};
};

namespace
{

struct route_event_t
{
    static constexpr const char *packet_name = "channel-route.event";
    int value{};
};
}

template <> struct zlink::json::dto_traits<route_event_t>
{
    static constexpr auto fields = std::tuple{zlink::json::field ("value", &route_event_t::value)};
};

namespace
{


template <typename T>
void add_route_int_serializer (zlink::framework::serializer_registry_t &serializers,
                               std::string content_type)
{
    serializers.add<T> (
      [] (const T &value) {
          return zlink::framework::encoded_payload_t::from_string (std::to_string (value.value));
      },
      [] (const zlink::framework::encoded_payload_t &payload) {
          return T{std::stoi (payload.to_string ())};
      },
      std::move (content_type));
}

template <typename T> std::string error_message (const zlink::framework::result_t<T> &result)
{
    return result.error () == nullptr ? "no error detail" : result.error ()->what ();
}

zlink::framework::result_t<void> internal_failure (std::string message)
{
    return zlink::framework::result_t<void>::failure (
      zlink::framework::framework_error_kind_t::internal_failure, std::move (message));
}

struct transport_copy_counter_t
{
    explicit transport_copy_counter_t (unsigned &copies) : copies (&copies) {}
    transport_copy_counter_t (const transport_copy_counter_t &other) : copies (other.copies)
    {
        ++*copies;
    }
    transport_copy_counter_t (transport_copy_counter_t &&) noexcept = default;
    unsigned *copies;
};

template <typename Predicate> bool wait_for_route (Predicate predicate)
{
    const auto deadline = std::chrono::steady_clock::now () + std::chrono::seconds (5);
    while (!predicate ()) {
        if (std::chrono::steady_clock::now () >= deadline)
            return false;
        std::this_thread::yield ();
    }
    return true;
}

} // namespace

TEST (CppFrameworkRouteClientChannelRouting, NodeOperationsRetainTransportWithoutCopyingCallable)
{
    using namespace zlink::framework;
    using runtime::messaging::message_parts_t;
    serializer_registry_t serializers;
    add_route_int_serializer<route_event_t> (serializers, "application/x-route-event");
    add_route_int_serializer<route_request_t> (serializers, "application/x-route-request");
    add_route_int_serializer<route_reply_t> (serializers, "application/x-route-reply");
    auto builder = test::runtime_failure_builder ();
    auto runtime = detail::channel_runtime_t::from (builder.message_bus ());
    runtime.bind_serializers (serializers);
    unsigned copies = 0, sends = 0, requests = 0;
    runtime.bind_mesh_node_transport (
      "copy-mesh",
      [counter = transport_copy_counter_t (copies),
       &sends] (const zlink::routing_id_t &, message_parts_t) -> task_t<result_t<void>> {
          ++sends;
          co_return result_t<void>::success ();
      },
      [counter = transport_copy_counter_t (copies), &requests] (
        const zlink::routing_id_t &, message_parts_t, std::chrono::milliseconds, auto receiver) {
          ++requests;
          receiver.observe (request_task_t<result_t<message_parts_t>> (
            result_t<result_t<message_parts_t>>::success (result_t<message_parts_t>::failure (
              framework_error_kind_t::not_found, "test target is absent"))));
      });
    auto client = builder.route_client (serializers);
    copies = 0;
    EXPECT_TRUE (
      client.send_to_node ("copy-mesh", zlink::routing_id_t::from ("target"), route_event_t{7})
        .async ()
        .result ());
    EXPECT_EQ (sends, 1u);
    EXPECT_EQ (copies, 0u) << "Send copied the registered transport callable";
    copies = 0;
    const auto reply =
      client.request_to_node ("copy-mesh", zlink::routing_id_t::from ("target"), route_request_t{7})
        .async<route_reply_t> ()
        .result ();
    EXPECT_EQ (reply.error_kind (), framework_error_kind_t::not_found);
    EXPECT_EQ (requests, 1u);
    EXPECT_EQ (copies, 0u) << "Request copied the registered transport callable";
}

TEST (CppFrameworkRouteClientChannelRouting, PendingNodeRequestRetainsReplacedTransport)
{
    using namespace zlink::framework;
    using runtime::messaging::message_parts_t;
    serializer_registry_t serializers;
    add_route_int_serializer<route_request_t> (serializers, "application/x-route-request");
    add_route_int_serializer<route_reply_t> (serializers, "application/x-route-reply");
    auto builder = test::runtime_failure_builder ();
    auto runtime = detail::channel_runtime_t::from (builder.message_bus ());
    runtime.bind_serializers (serializers);
    auto lifetime = std::make_shared<int> ();
    std::weak_ptr<int> retained = lifetime;
    task_completion_source_t<result_t<message_parts_t>> physical_reply;
    runtime.bind_mesh_node_transport (
      "held-mesh", {},
      [request = [lifetime, &physical_reply] (
                   const zlink::routing_id_t &target, message_parts_t,
                   std::chrono::milliseconds) -> request_task_t<result_t<message_parts_t>> {
          auto reply = co_await physical_reply.task ();
          EXPECT_EQ (target.to_string (), "target");
          co_return reply;
      }] (const zlink::routing_id_t &target, message_parts_t parts,
          std::chrono::milliseconds timeout,
          auto receiver) { receiver.observe (request (target, std::move (parts), timeout)); });
    lifetime.reset ();
    {
        auto client = builder.route_client (serializers);
        auto pending =
          client
            .request_to_node ("held-mesh", zlink::routing_id_t::from ("target"), route_request_t{7})
            .async<route_reply_t> ();
        runtime.bind_mesh_node_transport ("held-mesh", {}, {});
        EXPECT_FALSE (retained.expired ());
        physical_reply.complete (
          result_t<result_t<message_parts_t>>::success (result_t<message_parts_t>::failure (
            framework_error_kind_t::not_found, "test target is absent")));
        EXPECT_EQ (pending.result ().error_kind (), framework_error_kind_t::not_found);
    }
    // Submit and completion spec §11 permits independent completion before the
    // producer stack returns. Observing the result does not join transport cleanup.
    EXPECT_TRUE (wait_for_route ([&] { return retained.expired (); }));
}

TEST (CppFrameworkRouteClientChannelRouting, OneWaySendDoesNotCreateCorrelation)
{
    using zlink::framework::runtime::messaging::envelope_codec_t;
    using zlink::framework::runtime::messaging::message_parts_t;

    zlink::framework::serializer_registry_t serializers;
    add_route_int_serializer<route_event_t> (serializers, "application/x-route-event");
    zlink::framework::zlink_builder_t builder = zlink::framework::test::runtime_failure_builder ();
    auto runtime = zlink::framework::detail::channel_runtime_t::from (builder.message_bus ());
    runtime.bind_serializers (serializers);
    int received = 0;
    runtime.bind_mesh_channel_transport (
      "one-way-route",
      [&] (message_parts_t parts) -> zlink::framework::task_t<zlink::framework::result_t<void>> {
          const auto header = envelope_codec_t{}.decode_header (parts, false);
          EXPECT_TRUE (header);
          if (header) {
              EXPECT_TRUE (header.value ().correlation_id.empty ());
              EXPECT_EQ (header.value ().kind,
                         zlink::framework::runtime::messaging::message_kind_t::command);
              ++received;
          }
          co_return zlink::framework::result_t<void>::success ();
      },
      {});
    const auto sent = builder.route_client (serializers)
                        .send_to_channel ("one-way-route", route_event_t{17})
                        .async ()
                        .result ();
    ASSERT_TRUE (sent) << error_message (sent);
    EXPECT_EQ (received, 1);
}

TEST (CppFrameworkRouteClientChannelRouting, PendingClientServerSendOwnsCallArguments)
{
    using namespace zlink::framework;
    serializer_registry_t serializers;
    add_route_int_serializer<route_event_t> (serializers, "application/x-route-event");
    auto observations = std::make_shared<test::telemetry_observations_t<message_flow_event_t>> ();
    dispatch_options_t options;
    options.message_flow (message_flow_log_mode_t::normal);
    detail::dispatch_options_access_t::set_observer_for_tests (
      options, [observations] (const auto &event) { observations->record (event); });
    auto builder = test::runtime_failure_builder ();
    detail::apply_dispatch_options (builder, options);
    auto runtime = detail::channel_runtime_t::from (builder.message_bus ());
    runtime.bind_serializers (serializers);
    task_completion_source_t<void> release;
    bool entered = false;
    const std::string channel_name = "client-server-suspended-send-channel";
    runtime.bind_client_server_transport (
      channel_name,
      [&] (std::string packet_name, std::string content_type, zlink::message_t payload,
           std::map<std::string, std::string> metadata) -> task_t<void> {
          entered = true;
          co_await release.task ();
          EXPECT_EQ (packet_name, route_event_t::packet_name);
          EXPECT_EQ (content_type, "application/x-route-event");
          EXPECT_EQ (payload.to_string (), "31");
          EXPECT_EQ (metadata, (std::map<std::string, std::string>{{"tenant-id", "tenant-42"}}));
      },
      {});
    auto client = builder.route_client (serializers);
    // The temporary call and its submit closure are gone before release.
    auto pending = client.send_to_channel (channel_name, route_event_t{31})
                     .metadata ("tenant-id", "tenant-42")
                     .async ();
    EXPECT_TRUE (entered);
    EXPECT_FALSE (pending.await_ready ());
    test::acknowledge_delivery ();
    EXPECT_TRUE (observations->snapshot ().empty ());
    release.complete (result_t<void>::success ());
    const auto sent = pending.result ();
    ASSERT_TRUE (sent) << error_message (sent);
    test::acknowledge_delivery ();
    const auto events = observations->snapshot ();
    ASSERT_EQ (events.size (), 1u);
    EXPECT_EQ (events[0].outcome, message_flow_outcome_t::sent);
    EXPECT_EQ (events[0].message_kind, dispatch_message_kind_t::send);
    EXPECT_EQ (events[0].packet_name, route_event_t::packet_name);
    EXPECT_EQ (events[0].channel_name, channel_name);
    EXPECT_EQ (events[0].channel_route_kind, "client_server");
}

TEST (CppFrameworkRouteClientChannelRouting, PendingClientServerRequestOwnsCallArguments)
{
    using namespace zlink::framework;
    using namespace std::chrono_literals;
    serializer_registry_t serializers;
    add_route_int_serializer<route_request_t> (serializers, "application/x-route-request");
    add_route_int_serializer<route_reply_t> (serializers, "application/x-route-reply");
    auto observations = std::make_shared<test::telemetry_observations_t<message_flow_event_t>> ();
    dispatch_options_t options;
    options.message_flow (message_flow_log_mode_t::normal);
    detail::dispatch_options_access_t::set_observer_for_tests (
      options, [observations] (const auto &event) { observations->record (event); });
    auto builder = test::runtime_failure_builder ();
    detail::apply_dispatch_options (builder, options);
    auto runtime = detail::channel_runtime_t::from (builder.message_bus ());
    runtime.bind_serializers (serializers);
    task_completion_source_t<void> release;
    bool entered = false;
    const std::string channel_name = "client-server-suspended-request-channel";
    std::chrono::steady_clock::time_point before;
    runtime.bind_client_server_transport (
      channel_name, {},
      [&] (std::string packet_name, std::string content_type, zlink::message_t payload,
           std::chrono::steady_clock::time_point deadline,
           std::map<std::string, std::string> metadata) -> request_task_t<zlink::message_t> {
          entered = true;
          co_await release.task ();
          EXPECT_EQ (packet_name, route_request_t::packet_name);
          EXPECT_EQ (content_type, "application/x-route-request");
          EXPECT_EQ (payload.to_string (), "19");
          EXPECT_GE (deadline, before + 41ms);
          EXPECT_LE (deadline, std::chrono::steady_clock::now () + 41ms);
          EXPECT_EQ (metadata, (std::map<std::string, std::string>{{"tenant-id", "tenant-42"}}));
          co_await detail::request_admitted_t{};
          co_return zlink::message_t::from (std::string ("38"));
      });
    auto client = builder.route_client (serializers);
    before = std::chrono::steady_clock::now ();
    auto pending = client.request_to_channel (channel_name, route_request_t{19})
                     .metadata ("tenant-id", "tenant-42")
                     .timeout (41ms)
                     .async<route_reply_t> ();
    EXPECT_TRUE (entered);
    EXPECT_FALSE (pending.await_ready ());
    release.complete (result_t<void>::success ());
    const auto reply = pending.result ();
    ASSERT_TRUE (reply) << error_message (reply);
    EXPECT_EQ (reply.value ().value, 38);
    test::acknowledge_delivery ();
    const auto events = observations->snapshot ();
    ASSERT_EQ (events.size (), 1u);
    EXPECT_EQ (events[0].outcome, message_flow_outcome_t::sent);
    EXPECT_EQ (events[0].message_kind, dispatch_message_kind_t::request);
    EXPECT_EQ (events[0].packet_name, route_request_t::packet_name);
    EXPECT_EQ (events[0].channel_name, channel_name);
    EXPECT_EQ (events[0].channel_route_kind, "client_server");
}

TEST (CppFrameworkRouteClientChannelRouting, UnawaitedRequestDoesNotBlockFollowingSend)
{
    using namespace std::chrono_literals;
    using namespace zlink::framework;
    serializer_registry_t serializers;
    add_route_int_serializer<route_request_t> (serializers, "application/x-route-request");
    add_route_int_serializer<route_reply_t> (serializers, "application/x-route-reply");
    add_route_int_serializer<route_event_t> (serializers, "application/x-route-event");
    auto builder = test::runtime_failure_builder ();
    auto runtime = detail::channel_runtime_t::from (builder.message_bus ());
    runtime.bind_serializers (serializers);

    task_completion_source_t<void> release_request;
    int send_submissions = 0;
    bool request_submitted = false;
    const std::string channel_name = "mixed-send-request-channel";
    std::chrono::steady_clock::time_point before;
    runtime.bind_client_server_transport (
      channel_name,
      [&] (std::string packet_name, std::string content_type, zlink::message_t payload,
           std::map<std::string, std::string>) -> task_t<void> {
          EXPECT_EQ (packet_name, route_event_t::packet_name);
          EXPECT_EQ (content_type, "application/x-route-event");
          EXPECT_EQ (payload.to_string (), "31");
          ++send_submissions;
          co_return;
      },
      [&] (std::string packet_name, std::string content_type, zlink::message_t payload,
           std::chrono::steady_clock::time_point deadline,
           std::map<std::string, std::string>) -> request_task_t<zlink::message_t> {
          request_submitted = true;
          EXPECT_EQ (packet_name, route_request_t::packet_name);
          EXPECT_EQ (content_type, "application/x-route-request");
          EXPECT_EQ (payload.to_string (), "19");
          EXPECT_GE (deadline, before + 1s);
          EXPECT_LE (deadline, std::chrono::steady_clock::now () + 1s);
          co_await release_request.task ();
          co_await detail::request_admitted_t{};
          co_return zlink::message_t::from (std::string ("38"));
      });

    auto client = builder.route_client (serializers);
    before = std::chrono::steady_clock::now ();
    auto pending_request = client.request_to_channel (channel_name, route_request_t{19})
                             .timeout (1s)
                             .async<route_reply_t> ();
    EXPECT_TRUE (request_submitted);
    EXPECT_FALSE (pending_request.await_ready ());

    const auto sent = client.send_to_channel (channel_name, route_event_t{31}).async ().result ();
    EXPECT_TRUE (sent) << error_message (sent);
    EXPECT_EQ (send_submissions, 1);
    EXPECT_FALSE (pending_request.await_ready ());

    release_request.complete (result_t<void>::success ());
    const auto reply = pending_request.result ();
    ASSERT_TRUE (reply) << error_message (reply);
    EXPECT_EQ (reply.value ().value, 38);
}

TEST (CppFrameworkRouteClientChannelRouting, OneWayPublishDoesNotCreateCorrelation)
{
    using namespace std::chrono_literals;
    using zlink::framework::runtime::messaging::envelope_codec_t;
    using zlink::framework::runtime::messaging::message_parts_t;

    const std::string endpoint = "inproc://impl-1207-one-way-publish";
    const std::string topic = "one-way-event";
    auto context = std::make_shared<zlink::context_t> ();
    zlink::sub_socket_t subscriber (*context);
    subscriber.options ().linger (0ms);
    subscriber.options ().recv_timeout (5s);
    auto monitor = subscriber.monitor_open (zlink::monitor_event::connection_ready);
    subscriber.set_subscription (topic);

    zlink::framework::serializer_registry_t serializers;
    add_route_int_serializer<route_event_t> (serializers, "application/x-route-event");
    zlink::framework::zlink_builder_t builder = zlink::framework::test::runtime_failure_builder ();
    builder.channel ("one-way-publisher").enable_publisher (false).bind (endpoint);
    auto runtime = zlink::framework::detail::channel_runtime_t::from (builder.message_bus ());
    runtime.bind_core_context (context);
    runtime.bind_serializers (serializers);
    runtime.initialize_manual_channel_publishers ();
    // Inproc SUB connect flushes its cached subscription before returning; READY alone does not.
    subscriber.connect (endpoint);
    zlink::poller_t poller;
    poller.add (monitor, zlink::poll_event_flag_t::pollin, 1);
    zlink::poll_event_t ready;
    ASSERT_EQ (poller.wait (&ready, 1, 5s), 1);
    const auto connected = monitor.recv (zlink::recv_flags_t::dontwait);
    ASSERT_TRUE (connected);
    ASSERT_EQ (connected->event, zlink::monitor_event::connection_ready);
    ASSERT_TRUE (monitor.status ().is_ready ());

    const auto published = builder.publisher ()
                             .publish ("one-way-publisher", topic, route_event_t{23})
                             .async ()
                             .result ();
    ASSERT_TRUE (published) << error_message (published);
    zlink::topic_message_t received;
    ASSERT_EQ (subscriber.subscribe (received), static_cast<int> (zlink::recv_result_t::ok));
    EXPECT_EQ (received.topic (), topic);
    std::vector<zlink::message_t> parts;
    for (const auto &part : received.parts ()) {
        parts.push_back (zlink::message_t::from (part.to_string ()));
    }
    const auto header =
      envelope_codec_t{}.decode_header (message_parts_t (std::move (parts)), false);
    ASSERT_TRUE (header);
    EXPECT_TRUE (header.value ().correlation_id.empty ());
    EXPECT_EQ (header.value ().kind, zlink::framework::runtime::messaging::message_kind_t::publish);
}

TEST (CppFrameworkRouteClientChannelRouting, ResolvesRouteMeshAndClientServerChannels)
{
    using namespace std::chrono_literals;
    using zlink::framework::framework_error_kind_t;
    using zlink::framework::runtime::messaging::envelope_codec_t;
    using zlink::framework::runtime::messaging::envelope_header_t;
    using zlink::framework::runtime::messaging::message_kind_t;
    using zlink::framework::runtime::messaging::message_parts_t;

    zlink::framework::serializer_registry_t serializers;
    add_route_int_serializer<route_request_t> (serializers, "application/x-route-request");
    add_route_int_serializer<route_reply_t> (serializers, "application/x-route-reply");
    add_route_int_serializer<route_event_t> (serializers, "application/x-route-event");

    zlink::framework::zlink_builder_t builder = zlink::framework::test::runtime_failure_builder ();
    auto runtime = zlink::framework::detail::channel_runtime_t::from (builder.message_bus ());
    runtime.bind_serializers (serializers);

    envelope_codec_t envelope;
    std::string route_mesh_send_error;
    std::string route_mesh_request_error;
    std::string client_server_send_error;
    std::string client_server_request_error;
    int route_mesh_send_count = 0;
    int route_mesh_request_count = 0;
    int client_server_send_count = 0;
    int client_server_request_count = 0;
    std::chrono::steady_clock::time_point before;

    runtime.bind_mesh_channel_transport (
      "route-mesh-channel",
      [&] (message_parts_t parts) -> zlink::framework::task_t<zlink::framework::result_t<void>> {
          const auto header = envelope.decode_header (parts, false);
          const auto body = envelope.decode_body (parts);
          if (!header || !body || header.value ().kind != message_kind_t::command
              || header.value ().channel_name != "route-mesh-channel"
              || header.value ().message_name != route_event_t::packet_name
              || serializers.get<route_event_t> ()
                     .deserialize (
                       zlink::framework::detail::encoded_payload_from_raw (body.value ()))
                     .value
                   != 17) {
              route_mesh_send_error = "RouteMesh send did not receive the encoded ChannelName call";
              co_return internal_failure (route_mesh_send_error);
          }
          ++route_mesh_send_count;
          co_return zlink::framework::result_t<void>::success ();
      },
      [&] (message_parts_t parts, std::chrono::milliseconds timeout)
        -> zlink::framework::request_task_t<zlink::framework::result_t<message_parts_t>> {
          const auto header = envelope.decode_header (parts, false);
          const auto body = envelope.decode_body (parts);
          if (!header || !body || header.value ().kind != message_kind_t::request
              || header.value ().channel_name != "route-mesh-channel"
              || header.value ().message_name != route_request_t::packet_name || timeout != 37ms
              || serializers.get<route_request_t> ()
                     .deserialize (
                       zlink::framework::detail::encoded_payload_from_raw (body.value ()))
                     .value
                   != 23) {
              route_mesh_request_error =
                "RouteMesh request did not receive the encoded ChannelName call";
              co_return zlink::framework::result_t<message_parts_t>::failure (
                framework_error_kind_t::internal_failure, route_mesh_request_error);
          }
          EXPECT_FALSE (header.value ().correlation_id.empty ());
          ++route_mesh_request_count;
          auto reply_header = header.value ();
          reply_header.kind = message_kind_t::response;
          reply_header.message_name = "channel-route.reply";
          const auto serialized =
            serializers.get<route_reply_t> ().serialize_with_content_type (route_reply_t{46});
          reply_header.content_type = serialized.content_type;
          auto reply_parts = envelope.encode_raw_body_parts (
            reply_header, zlink::framework::detail::encoded_payload_to_raw (serialized.payload));
          co_await zlink::framework::detail::request_admitted_t{};
          co_return zlink::framework::result_t<message_parts_t>::success (std::move (reply_parts));
      });

    runtime.bind_client_server_transport (
      "client-server-channel",
      [&] (std::string packet_name, std::string content_type, zlink::message_t payload,
           std::map<std::string, std::string> metadata) {
          const auto decoded = serializers.get<route_event_t> ().deserialize (
            zlink::framework::detail::encoded_payload_from_raw (payload));
          if (packet_name != route_event_t::packet_name
              || content_type != "application/x-route-event" || decoded.value != 31
              || metadata != std::map<std::string, std::string>{{"tenant-id", "tenant-42"}}) {
              client_server_send_error = "ClientServer send did not receive the typed payload";
              return zlink::framework::task_t<void> (internal_failure (client_server_send_error));
          }
          ++client_server_send_count;
          return zlink::framework::task_t<void> (zlink::framework::result_t<void>::success ());
      },
      [&] (std::string packet_name, std::string content_type, zlink::message_t payload,
           std::chrono::steady_clock::time_point deadline,
           std::map<std::string, std::string> metadata) {
          const auto decoded = serializers.get<route_request_t> ().deserialize (
            zlink::framework::detail::encoded_payload_from_raw (payload));
          if (packet_name != route_request_t::packet_name
              || content_type != "application/x-route-request" || decoded.value != 19
              || deadline < before + 41ms || deadline > std::chrono::steady_clock::now () + 41ms
              || metadata != std::map<std::string, std::string>{{"tenant-id", "tenant-42"}}) {
              client_server_request_error =
                "ClientServer request did not receive the typed payload";
              return zlink::framework::request_task_t<zlink::message_t> (
                zlink::framework::result_t<zlink::message_t>::failure (
                  framework_error_kind_t::internal_failure, client_server_request_error));
          }
          ++client_server_request_count;
          const auto serialized =
            serializers.get<route_reply_t> ().serialize_with_content_type (route_reply_t{38});
          return zlink::framework::request_task_t<zlink::message_t> (
            zlink::framework::result_t<zlink::message_t>::success (
              zlink::framework::detail::encoded_payload_to_raw (serialized.payload)));
      });

    auto route_client = builder.route_client (serializers);
    const auto route_mesh_send =
      route_client.send_to_channel ("route-mesh-channel", route_event_t{17}).async ().result ();
    ASSERT_TRUE (route_mesh_send) << error_message (route_mesh_send);
    const auto route_mesh_reply =
      route_client.request_to_channel ("route-mesh-channel", route_request_t{23})
        .timeout (37ms)
        .async<route_reply_t> ()
        .result ();
    ASSERT_TRUE (route_mesh_reply) << error_message (route_mesh_reply);
    EXPECT_EQ (46, route_mesh_reply.value ().value);

    const auto client_server_send =
      route_client.send_to_channel ("client-server-channel", route_event_t{31})
        .metadata ("tenant-id", "tenant-42")
        .async ()
        .result ();
    EXPECT_TRUE (client_server_send) << error_message (client_server_send);
    before = std::chrono::steady_clock::now ();
    const auto client_server_reply =
      route_client.request_to_channel ("client-server-channel", route_request_t{19})
        .metadata ("tenant-id", "tenant-42")
        .timeout (41ms)
        .async<route_reply_t> ()
        .result ();
    EXPECT_TRUE (client_server_reply) << error_message (client_server_reply);
    if (client_server_reply) {
        EXPECT_EQ (38, client_server_reply.value ().value);
    }

    EXPECT_TRUE (route_mesh_send_error.empty ()) << route_mesh_send_error;
    EXPECT_TRUE (route_mesh_request_error.empty ()) << route_mesh_request_error;
    EXPECT_TRUE (client_server_send_error.empty ()) << client_server_send_error;
    EXPECT_TRUE (client_server_request_error.empty ()) << client_server_request_error;
    EXPECT_EQ (1, route_mesh_send_count);
    EXPECT_EQ (1, route_mesh_request_count);
    EXPECT_EQ (1, client_server_send_count);
    EXPECT_EQ (1, client_server_request_count);

    const auto missing_send =
      route_client.send_to_channel ("unregistered-channel", route_event_t{1}).async ().result ();
    EXPECT_FALSE (missing_send);
    EXPECT_EQ (framework_error_kind_t::not_found, missing_send.error_kind ());
    EXPECT_EQ ("ChannelName 'unregistered-channel' is not registered",
               error_message (missing_send));
    const auto missing_request =
      route_client.request_to_channel ("unregistered-channel", route_request_t{1})
        .async<route_reply_t> ()
        .result ();
    EXPECT_FALSE (missing_request);
    EXPECT_EQ (framework_error_kind_t::not_found, missing_request.error_kind ());
    EXPECT_EQ ("ChannelName 'unregistered-channel' is not registered",
               error_message (missing_request));
}

namespace
{
class admitted_spot_resolver_t final : public zlink::framework::runtime::spot_address_resolver_t
{
  public:
    zlink::framework::task_t<std::optional<zlink::framework::runtime::spot_address_t>>
    resolve_spot_address (std::string, std::string spot_id) override
    {
        using namespace zlink::framework;
        runtime::spot_address_t address;
        address.mesh_name = "admission-mesh";
        address.node_rid = zlink::routing_id_t::from ("target");
        address.spot_id = std::move (spot_id);
        address.spot_generation = 1;
        return task_t<std::optional<runtime::spot_address_t>> (
          result_t<std::optional<runtime::spot_address_t>>::success (std::move (address)));
    }
    void invalidate_spot_address (std::string_view) override { ++invalidations; }
    int invalidations = 0;
    void invalidate_all_routes_after_store_recovery () override {}
};

TEST (ZLinkFrameworkRouteClientChannelRouting, RuntimeOwnsSpotResolverUntilReleased)
{
    using namespace zlink::framework;
    std::weak_ptr<runtime::spot_address_resolver_t> lifetime;
    {
        auto builder = test::runtime_failure_builder ();
        auto channel = detail::channel_runtime_t::from (builder.message_bus ());
        auto resolver = std::make_shared<admitted_spot_resolver_t> ();
        lifetime = resolver;
        channel.bind_spot_address_resolver (resolver);
        resolver.reset ();
        EXPECT_FALSE (lifetime.expired ());
    }
    EXPECT_TRUE (lifetime.expired ());
}

void verify_mesh_request_admission (bool to_spot)
{
    using namespace zlink::framework;
    using runtime::messaging::envelope_codec_t;
    using runtime::messaging::message_kind_t;
    using runtime::messaging::message_parts_t;
    serializer_registry_t serializers;
    add_route_int_serializer<route_request_t> (serializers, "application/x-route-request");
    add_route_int_serializer<route_reply_t> (serializers, "application/x-route-reply");
    auto builder = test::runtime_failure_builder ();
    auto runtime = detail::channel_runtime_t::from (builder.message_bus ());
    runtime.bind_serializers (serializers);
    auto accepted = std::make_shared<task_completion_source_t<void>> ();
    task_completion_source_t<result_t<message_parts_t>> physical_reply;
    std::optional<message_parts_t> response;
    auto submit = [&] (message_parts_t parts) -> request_task_t<result_t<message_parts_t>> {
        envelope_codec_t envelope;
        auto header = envelope.decode_header (parts, false);
        EXPECT_TRUE (header);
        if (header) {
            auto reply_header = header.value ();
            reply_header.kind = message_kind_t::response;
            const auto encoded =
              serializers.get<route_reply_t> ().serialize_with_content_type (route_reply_t{14});
            reply_header.content_type = encoded.content_type;
            response.emplace (envelope.encode_raw_body_parts (
              reply_header, detail::encoded_payload_to_raw (encoded.payload)));
        }
        return request_task_t<result_t<message_parts_t>> (physical_reply.task (), accepted);
    };
    runtime.bind_mesh_node_transport (
      "admission-mesh", {},
      [&] (const zlink::routing_id_t &, message_parts_t parts, std::chrono::milliseconds,
           auto receiver) { receiver.observe (submit (std::move (parts))); });
    runtime.bind_spot_mesh_transport ("admission-mesh", {},
                                      [&] (const zlink::routing_id_t &, const std::string &spot_id,
                                           std::uint64_t generation, message_parts_t parts,
                                           std::chrono::milliseconds) {
                                          EXPECT_EQ (spot_id, "admission-spot");
                                          EXPECT_EQ (generation, 1);
                                          return submit (std::move (parts));
                                      });
    const auto resolver_owner = std::make_shared<admitted_spot_resolver_t> ();
    auto &resolver = *resolver_owner;
    runtime.bind_spot_address_resolver (resolver_owner);
    auto client = builder.route_client (serializers);
    auto pending = to_spot
                     ? client.request_to_spot (spot_id_t ("admission-spot"), route_request_t{7})
                         .async<route_reply_t> ()
                     : client
                         .request_to_node ("admission-mesh", zlink::routing_id_t::from ("target"),
                                           route_request_t{7})
                         .async<route_reply_t> ();
    auto admitted = pending.admitted ();
    EXPECT_FALSE (admitted.await_ready ());
    EXPECT_FALSE (pending.await_ready ());
    accepted->complete (result_t<void>::success ());
    EXPECT_TRUE (admitted.await_ready ()) << "Mesh request waited for reply to publish admission";
    EXPECT_FALSE (pending.await_ready ());
    ASSERT_TRUE (response.has_value ());
    physical_reply.complete (result_t<result_t<message_parts_t>>::success (
      result_t<message_parts_t>::success (std::move (*response))));
    ASSERT_TRUE (pending.result ());
    EXPECT_EQ (pending.result ().value ().value, 14);
    EXPECT_TRUE (admitted.result ());
}

} // namespace

TEST (CppFrameworkRouteClientChannelRouting, NodeRequestPublishesItsOwnAdmissionBeforeReply)
{
    verify_mesh_request_admission (false);
}

namespace
{
std::atomic_uint node_request_resumptions{0};

zlink::framework::detail::task_scheduler_t
count_node_request_resumption (zlink::framework::detail::completion_dispatcher_borrow_t *)
{
    return [] (std::function<void ()> &&resume) {
        ++node_request_resumptions;
        resume ();
    };
}
} // namespace

TEST (CppFrameworkRouteClientChannelRouting, NodeEnvelopeConversionDoesNotSuspend)
{
    using namespace zlink::framework;
    const detail::runtime_execution_hooks_t hooks{
      [] () -> detail::completion_dispatcher_borrow_t { return {}; },
      &count_node_request_resumption, [] { return detail::task_scheduler_t{}; }, [] {}};
    struct restore_hooks_t
    {
        ~restore_hooks_t () { detail::set_runtime_execution_hooks (nullptr); }
    } restore;
    node_request_resumptions = 0;
    detail::set_runtime_execution_hooks (&hooks);
    verify_mesh_request_admission (false);
    // Envelope and typed decoding both project the physical terminal where it
    // completes (hot path E5): no Framework layer above the transport resumes
    // through the runtime scheduler; only the caller's own await would.
    EXPECT_EQ (node_request_resumptions.load (), 0u);
}

TEST (CppFrameworkRouteClientChannelRouting, SpotRequestPublishesItsOwnAdmissionBeforeReply)
{
    verify_mesh_request_admission (true);
}

namespace
{
struct spot_lookup_copy_observer_t
{
    explicit spot_lookup_copy_observer_t (unsigned &lane_copies) : lane_copies (&lane_copies) {}
    spot_lookup_copy_observer_t (const spot_lookup_copy_observer_t &other) :
        lane_copies (other.lane_copies)
    {
        if (zlink::framework::runtime::state_lane_t::current ())
            ++*lane_copies;
    }
    spot_lookup_copy_observer_t (spot_lookup_copy_observer_t &&) noexcept = default;
    unsigned *lane_copies;
};
} // namespace

TEST (CppFrameworkRouteClientChannelRouting, SpotSenderLookupDoesNotEnterStateLane)
{
    using namespace zlink::framework;
    using runtime::messaging::message_parts_t;
    serializer_registry_t serializers;
    add_route_int_serializer<route_event_t> (serializers, "application/x-route-event");
    auto builder = test::runtime_failure_builder ();
    auto channel = detail::channel_runtime_t::from (builder.message_bus ());
    channel.bind_serializers (serializers);
    const auto resolver_owner = std::make_shared<admitted_spot_resolver_t> ();
    auto &resolver = *resolver_owner;
    channel.bind_spot_address_resolver (resolver_owner);
    runtime::offload_executor_t target_executor{1, "spot-target-admission"};
    runtime::state_lane_t target_lane{target_executor};
    unsigned lookup_lane_copies = 0, target_admissions = 0;
    channel.bind_spot_mesh_transport (
      "admission-mesh",
      [observer = spot_lookup_copy_observer_t (lookup_lane_copies), &target_lane,
       &target_admissions] (const zlink::routing_id_t &node, const std::string &spot,
                            std::uint64_t generation, message_parts_t) -> task_t<result_t<void>> {
          EXPECT_EQ (node.to_string (), "target");
          EXPECT_EQ (spot, "admission-spot");
          EXPECT_EQ (generation, 1u);
          co_return co_await target_lane.run_task ([&] {
              ++target_admissions;
              return result_t<void>::success ();
          });
      },
      {});
    auto client = builder.route_client (serializers);
    lookup_lane_copies = 0;
    constexpr unsigned submits = 1000;
    for (unsigned i = 0; i < submits; ++i)
        ASSERT_TRUE (client.send_to_spot ("admission-spot", route_event_t{7}).async ().result ());
    EXPECT_EQ (target_admissions, submits);
    EXPECT_EQ (lookup_lane_copies, 0u)
      << "one sender copy inside the channel lane identifies each lookup turn";
    std::cout << "spot submits=" << submits
              << " lookup_lane_copy_observations=" << lookup_lane_copies
              << " target_admission_turns=" << target_admissions << '\n';
}

TEST (CppFrameworkRouteClientChannelRouting, ChannelTransportLookupDoesNotEnterStateLane)
{
    using namespace zlink::framework;
    using namespace std::chrono_literals;
    serializer_registry_t serializers;
    add_route_int_serializer<route_event_t> (serializers, "application/x-route-event");
    add_route_int_serializer<route_request_t> (serializers, "application/x-route-request");
    add_route_int_serializer<route_reply_t> (serializers, "application/x-route-reply");
    auto builder = test::runtime_failure_builder ();
    auto channel = detail::channel_runtime_t::from (builder.message_bus ());
    channel.bind_serializers (serializers);
    unsigned send_lane_copies = 0, request_lane_copies = 0, sends = 0, requests = 0;
    channel.bind_client_server_transport (
      "lookup-channel",
      [observer = spot_lookup_copy_observer_t (send_lane_copies),
       &sends] (std::string, std::string, zlink::message_t,
                std::map<std::string, std::string>) -> task_t<void> {
          ++sends;
          co_return;
      },
      [observer = spot_lookup_copy_observer_t (request_lane_copies), &requests] (
        std::string, std::string, zlink::message_t, std::chrono::steady_clock::time_point,
        std::map<std::string, std::string>) -> request_task_t<zlink::message_t> {
          ++requests;
          co_await detail::request_admitted_t{};
          co_return zlink::message_t::from (std::string ("2"));
      });
    auto client = builder.route_client (serializers);
    send_lane_copies = request_lane_copies = 0;
    constexpr unsigned submits = 1000;
    for (unsigned i = 0; i < submits; ++i) {
        ASSERT_TRUE (
          client.send_to_channel ("lookup-channel", route_event_t{7}).async ().result ());
        ASSERT_TRUE (client.request_to_channel ("lookup-channel", route_request_t{1})
                       .timeout (1s)
                       .async<route_reply_t> ()
                       .result ());
    }
    EXPECT_EQ (sends, submits);
    EXPECT_EQ (requests, submits);
    // Concurrent submits share no lock between calls (server spec 01-submit-and-completion §2):
    // the transport is read from the published index, not copied out on the state lane.
    EXPECT_EQ (send_lane_copies, 0u);
    EXPECT_EQ (request_lane_copies, 0u);
}

TEST (CppFrameworkRouteClientChannelRouting, PendingSpotSendRetainsTransportThroughRebindAndClose)
{
    using namespace zlink::framework;
    using runtime::messaging::message_parts_t;
    serializer_registry_t serializers;
    add_route_int_serializer<route_event_t> (serializers, "application/x-route-event");
    auto builder = test::runtime_failure_builder ();
    auto channel = detail::channel_runtime_t::from (builder.message_bus ());
    channel.bind_serializers (serializers);
    const auto resolver_owner = std::make_shared<admitted_spot_resolver_t> ();
    auto &resolver = *resolver_owner;
    channel.bind_spot_address_resolver (resolver_owner);
    auto lifetime = std::make_shared<int> (7);
    std::weak_ptr<int> retained = lifetime;
    task_completion_source_t<result_t<void>> target_admission;
    bool entered = false;
    channel.bind_spot_mesh_transport ("admission-mesh",
                                      [lifetime, &target_admission, &entered] (
                                        const zlink::routing_id_t &, const std::string &,
                                        std::uint64_t, message_parts_t) -> task_t<result_t<void>> {
                                          entered = true;
                                          auto result = co_await target_admission.task ();
                                          EXPECT_EQ (*lifetime, 7);
                                          co_return result;
                                      },
                                      {});
    lifetime.reset ();
    auto client = builder.route_client (serializers);
    {
        auto pending = client.send_to_spot ("admission-spot", route_event_t{7}).async ();
        EXPECT_TRUE (entered);
        unsigned replacement_submits = 0;
        channel.bind_spot_mesh_transport (
          "admission-mesh",
          [&replacement_submits] (const zlink::routing_id_t &, const std::string &, std::uint64_t,
                                  message_parts_t) -> task_t<result_t<void>> {
              ++replacement_submits;
              co_return result_t<void>::success ();
          },
          {});
        EXPECT_FALSE (retained.expired ());
        EXPECT_TRUE (client.send_to_spot ("admission-spot", route_event_t{8}).async ().result ());
        EXPECT_EQ (replacement_submits, 1u);
        channel.close ();
        EXPECT_FALSE (retained.expired ());
        target_admission.complete (result_t<result_t<void>>::success (result_t<void>::failure (
          framework_error_kind_t::shutting_down, "target admission closed")));
        EXPECT_EQ (pending.result ().error_kind (), framework_error_kind_t::shutting_down);
    }
    // Same Submit and completion §11 rule as PendingNodeRequestRetainsReplacedTransport.
    EXPECT_TRUE (wait_for_route ([&] { return retained.expired (); }));
}

TEST (CppFrameworkRouteClientChannelRouting, MissingSpotTransportRemainsUnavailable)
{
    using namespace zlink::framework;
    serializer_registry_t serializers;
    add_route_int_serializer<route_event_t> (serializers, "application/x-route-event");
    auto builder = test::runtime_failure_builder ();
    auto channel = detail::channel_runtime_t::from (builder.message_bus ());
    channel.bind_serializers (serializers);
    const auto resolver_owner = std::make_shared<admitted_spot_resolver_t> ();
    auto &resolver = *resolver_owner;
    channel.bind_spot_address_resolver (resolver_owner);
    const auto result = builder.route_client (serializers)
                          .send_to_spot ("admission-spot", route_event_t{7})
                          .async ()
                          .result ();
    EXPECT_EQ (result.error_kind (), framework_error_kind_t::unavailable);
}
namespace
{
struct publication_copy_action_t
{
    explicit publication_copy_action_t (std::function<void ()> action) : action (std::move (action))
    {
    }
    publication_copy_action_t (const publication_copy_action_t &other) : action (other.action)
    {
        action ();
    }
    publication_copy_action_t (publication_copy_action_t &&) noexcept = default;
    std::function<void ()> action;
};
} // namespace

TEST (CppFrameworkRouteClientChannelRouting, SpotSenderPublicationRetriesWithoutLosingInputs)
{
    using namespace zlink::framework;
    using runtime::messaging::message_parts_t;
    auto state = std::make_shared<detail::channel_runtime_state_t> ();
    detail::channel_runtime_t channel (state);
    bool compete = false;
    unsigned competing_publications = 0, sender_copies = 0, sends = 0;
    std::promise<void> prepared, release;
    auto prepared_future = prepared.get_future ();
    const auto released = release.get_future ().share ();
    bool signalled = false;
    std::exception_ptr bind_error;
    channel.bind_spot_mesh_transport (
      "existing",
      [action = publication_copy_action_t ([&] {
           if (std::exchange (compete, false)) {
               ++competing_publications;
               state->publish_node_transports ([] (auto &index) {
                   index.nodes.emplace (
                     "concurrent-route",
                     detail::channel_runtime_state_t::node_transport_index_t::entry_t{
                       "concurrent-route", std::shared_ptr<detail::route_channel_runtime_t>{}});
               });
               EXPECT_TRUE (state->spot_mesh_requesters.contains ("retry"));
               signalled = true;
               prepared.set_value ();
               released.wait ();
           }
       })] (const zlink::routing_id_t &, const std::string &, std::uint64_t,
            message_parts_t) -> task_t<result_t<void>> { co_return result_t<void>::success (); },
      {});
    compete = true;
    std::jthread binder ([&] {
        try {
            channel.bind_spot_mesh_transport (
              "retry",
              [action = publication_copy_action_t ([&] {
                   ++sender_copies;
                   if (runtime::state_lane_t::current ())
                       EXPECT_TRUE (state->spot_mesh_requesters.contains ("retry"));
               }),
               &sends] (const zlink::routing_id_t &, const std::string &, std::uint64_t,
                        message_parts_t) -> task_t<result_t<void>> {
                  ++sends;
                  co_return result_t<void>::success ();
              },
              {});
        }
        catch (...) {
            bind_error = std::current_exception ();
            if (!signalled)
                prepared.set_exception (bind_error);
        }
    });
    {
        struct release_on_exit_t
        {
            std::promise<void> &release;
            ~release_on_exit_t () { release.set_value (); }
        } release_on_exit{release};
        prepared_future.get ();
        const auto before =
          std::atomic_load_explicit (&state->node_transports, std::memory_order_acquire);
        EXPECT_TRUE (before->nodes.contains ("concurrent-route"));
        EXPECT_FALSE (before->spot_mesh_senders.contains ("retry"));
    }
    binder.join ();
    if (bind_error)
        std::rethrow_exception (bind_error);
    const auto index =
      std::atomic_load_explicit (&state->node_transports, std::memory_order_acquire);
    ASSERT_TRUE (index->nodes.contains ("concurrent-route"));
    ASSERT_TRUE (index->spot_mesh_senders.contains ("existing"));
    ASSERT_TRUE (index->spot_mesh_senders.contains ("retry"));
    EXPECT_EQ (competing_publications, 1u);
    EXPECT_GE (sender_copies, 2u);
    const auto &sender = index->spot_mesh_senders.at ("retry");
    EXPECT_TRUE (static_cast<bool> (sender));
    if (sender)
        EXPECT_TRUE (sender (zlink::routing_id_t::from ("target"), "spot", 1, {}).result ());
    EXPECT_EQ (sends, 1u);
    std::cout << "competing_publications=" << competing_publications
              << " sender_copies=" << sender_copies << " published_sender_submits=" << sends
              << '\n';
}

TEST (CppFrameworkRouteClientChannelRouting, BothRouteInitializersPublishAfterPreparation)
{
    using namespace zlink::framework;
    for (const bool use_registration : {false, true}) {
        auto state = std::make_shared<detail::channel_runtime_state_t> ();
        detail::channel_runtime_t channel (state);
        detail::channel_runtime_manager_t manager (state);
        std::promise<void> prepared, release;
        auto prepared_future = prepared.get_future ();
        const auto released = release.get_future ().share ();
        bool pause = false;
        channel.bind_spot_mesh_transport (
          "existing",
          [action = publication_copy_action_t ([&] {
               if (std::exchange (pause, false)) {
                   prepared.set_value ();
                   released.wait ();
               }
           })] (const zlink::routing_id_t &, const std::string &, std::uint64_t,
                runtime::messaging::message_parts_t) -> task_t<result_t<void>> {
              co_return result_t<void>::success ();
          },
          {});
        const auto before = std::atomic_load (&state->node_transports);
        pause = true;
        std::exception_ptr initialization_error;
        std::jthread initializer ([&] {
            try {
                if (use_registration) {
                    std::map<std::string, std::shared_ptr<detail::route_channel_builder_state_t>>
                      registrations;
                    registrations.emplace (
                      "published",
                      std::make_shared<detail::route_channel_builder_state_t> ("published"));
                    manager.initialize_route_channels (registrations);
                } else {
                    manager.initialize_route_channels (std::vector<std::string>{"published"});
                }
            }
            catch (...) {
                initialization_error = std::current_exception ();
                prepared.set_exception (initialization_error);
            }
        });
        {
            struct release_on_exit_t
            {
                std::promise<void> &release;
                ~release_on_exit_t () { release.set_value (); }
            } release_on_exit{release};
            prepared_future.get ();
            EXPECT_TRUE (state->route_channels.contains ("published"));
            EXPECT_TRUE (state->route_channels.at ("published")->running ());
            EXPECT_EQ (std::atomic_load (&state->node_transports), before);
            EXPECT_FALSE (before->nodes.contains ("published"));
        }
        initializer.join ();
        if (initialization_error)
            std::rethrow_exception (initialization_error);
        const auto after = std::atomic_load (&state->node_transports);
        EXPECT_TRUE (after->nodes.contains ("published"));
        EXPECT_EQ (std::get<std::shared_ptr<detail::route_channel_runtime_t>> (
                     after->nodes.at ("published").transport),
                   state->route_channels.at ("published"));
        EXPECT_TRUE (after->spot_mesh_senders.contains ("existing"));
        EXPECT_FALSE (before->nodes.contains ("published"));
        manager.initialize_route_channels (std::vector<std::string>{"published"});
        EXPECT_EQ (std::atomic_load (&state->node_transports), after);
        channel.close ();
        EXPECT_TRUE (std::atomic_load (&state->node_transports)->nodes.contains ("published"));
    }
}

TEST (CppFrameworkRouteClientChannelRouting, RoutePresenceKeepsPriorityOverReboundSpotMesh)
{
    using namespace zlink::framework;
    using runtime::messaging::message_parts_t;
    serializer_registry_t serializers;
    add_route_int_serializer<route_event_t> (serializers, "application/x-route-event");
    add_route_int_serializer<route_request_t> (serializers, "application/x-route-request");
    add_route_int_serializer<route_reply_t> (serializers, "application/x-route-reply");
    auto builder = test::runtime_failure_builder ();
    auto channel = detail::channel_runtime_t::from (builder.message_bus ());
    channel.bind_serializers (serializers);
    const auto resolver_owner = std::make_shared<admitted_spot_resolver_t> ();
    auto &resolver = *resolver_owner;
    channel.bind_spot_address_resolver (resolver_owner);
    auto manager = detail::channel_runtime_manager_t::from (builder);
    manager.initialize_route_channels (std::vector<std::string>{"admission-mesh"});
    // A stopped route gives an immediate, identifiable rejection without waiting
    // for a peer. Its presence must still take precedence over the mesh transport.
    // Submit §3 admission table and §7 require ShuttingDown for stopped admission.
    manager.get_route_channel ("admission-mesh").stop ();
    unsigned mesh_calls = 0;
    auto client = builder.route_client (serializers);
    for (unsigned binding = 0; binding != 2; ++binding) {
        channel.bind_spot_mesh_transport (
          "admission-mesh",
          [&] (const zlink::routing_id_t &, const std::string &, std::uint64_t,
               message_parts_t) -> task_t<result_t<void>> {
              ++mesh_calls;
              co_return result_t<void>::success ();
          },
          [&] (const zlink::routing_id_t &, const std::string &, std::uint64_t, message_parts_t,
               std::chrono::milliseconds) -> request_task_t<result_t<message_parts_t>> {
              ++mesh_calls;
              co_return result_t<message_parts_t>::failure (framework_error_kind_t::not_found,
                                                            "mesh selected");
          });
        const auto sent =
          client.send_to_spot ("admission-spot", route_event_t{7}).async ().result ();
        EXPECT_EQ (sent.error_kind (), framework_error_kind_t::shutting_down);
        EXPECT_EQ (error_message (sent), "route channel runtime is not running");
        const auto reply = client.request_to_spot ("admission-spot", route_request_t{7})
                             .async<route_reply_t> ()
                             .result ();
        EXPECT_EQ (reply.error_kind (), framework_error_kind_t::shutting_down);
        EXPECT_EQ (error_message (reply), "route channel runtime is not running");
        EXPECT_EQ (mesh_calls, 0u);
    }
    channel.close ();
    EXPECT_EQ (
      client.send_to_spot ("admission-spot", route_event_t{7}).async ().result ().error_kind (),
      framework_error_kind_t::shutting_down);
    EXPECT_EQ (mesh_calls, 0u);
}

namespace
{
/* #2385: a Spot request can end publicly before its own terminal. The probe
 * counts the late terminal's invalidation through a counter that outlives it. */
class late_terminal_resolver_probe_t final
    : public zlink::framework::runtime::spot_address_resolver_t
{
  public:
    explicit late_terminal_resolver_probe_t (std::shared_ptr<std::atomic<unsigned>> invalidations) :
        _invalidations (std::move (invalidations))
    {
    }
    zlink::framework::task_t<std::optional<zlink::framework::runtime::spot_address_t>>
    resolve_spot_address (std::string, std::string spot_id) override
    {
        using namespace zlink::framework;
        runtime::spot_address_t address;
        address.mesh_name = "admission-mesh";
        address.node_rid = zlink::routing_id_t::from ("target");
        address.spot_id = std::move (spot_id);
        address.spot_generation = 1;
        return task_t<std::optional<runtime::spot_address_t>> (
          result_t<std::optional<runtime::spot_address_t>>::success (std::move (address)));
    }
    void invalidate_spot_address (std::string_view) override { ++*_invalidations; }
    void invalidate_all_routes_after_store_recovery () override {}

  private:
    std::shared_ptr<std::atomic<unsigned>> _invalidations;
};

/* The Spot mesh refuses admission first and leaves the physical reply open, so
 * the public reply ends before the operation's own terminal. */
void run_late_spot_terminal (
  std::shared_ptr<zlink::framework::runtime::spot_address_resolver_t> resolver,
  const std::function<void ()> &release_resolver)
{
    using namespace zlink::framework;
    using runtime::messaging::message_parts_t;
    serializer_registry_t serializers;
    add_route_int_serializer<route_request_t> (serializers, "application/x-route-request");
    add_route_int_serializer<route_reply_t> (serializers, "application/x-route-reply");
    auto builder = test::runtime_failure_builder ();
    auto channel = detail::channel_runtime_t::from (builder.message_bus ());
    channel.bind_serializers (serializers);
    channel.bind_spot_address_resolver (std::move (resolver));
    task_completion_source_t<result_t<message_parts_t>> physical_reply;
    channel.bind_spot_mesh_transport (
      "admission-mesh", {},
      [&physical_reply] (const zlink::routing_id_t &, const std::string &, std::uint64_t,
                         message_parts_t, std::chrono::milliseconds) {
          auto admitted = std::make_shared<task_completion_source_t<void>> ();
          admitted->complete (
            result_t<void>::failure (framework_error_kind_t::shutting_down, "admission closed"));
          return request_task_t<result_t<message_parts_t>> (physical_reply.task (), admitted);
      });
    auto pending = builder.route_client (serializers)
                     .request_to_spot ("late-spot", route_request_t{7})
                     .async<route_reply_t> ();
    EXPECT_EQ (pending.result ().error_kind (), framework_error_kind_t::shutting_down);
    // The caller observed the terminal; the resolver owner may release it now.
    channel.bind_spot_address_resolver (nullptr);
    release_resolver ();
    physical_reply.complete (
      result_t<result_t<message_parts_t>>::success (result_t<message_parts_t>::failure (
        framework_error_kind_t::unavailable, "late physical terminal")));
    // Observe physical delivery, including invalidation after the public failure.
    (void) detail::request_task_access_t::physical_reply (pending).result ();
}
} // namespace

TEST (CppFrameworkRouteClientChannelRouting, LateSpotTerminalDoesNotReachReleasedResolver)
{
    const auto invalidations = std::make_shared<std::atomic<unsigned>> (0u);
    auto resolver = std::make_shared<late_terminal_resolver_probe_t> (invalidations);
    const std::weak_ptr<late_terminal_resolver_probe_t> observed = resolver;
    bool owned_after_release = false;
    run_late_spot_terminal (resolver, [&] {
        resolver.reset ();
        owned_after_release = !observed.expired ();
    });
    EXPECT_TRUE (owned_after_release)
      << "the caller's release ended the resolver while its Spot operation still ran";
    EXPECT_EQ (invalidations->load (), 1u);
    EXPECT_TRUE (observed.expired ()) << "the terminal retained the resolver";
}

TEST (CppFrameworkRouteClientChannelRouting, LateSpotTerminalAfterResolverDestroyedAsan)
{
#if defined(__SANITIZE_ADDRESS__)
    // The test drops its own reference once the caller observed the reply.
    auto resolver = std::make_shared<admitted_spot_resolver_t> ();
    run_late_spot_terminal (resolver, [&] { resolver.reset (); });
#else
    GTEST_SKIP () << "destroys the resolver; meaningful only under AddressSanitizer";
#endif
}

TEST (CppFrameworkRouteClientChannelRouting, SpotTerminalInvalidatesOnlyStaleRoutes)
{
    using namespace zlink::framework;
    using runtime::messaging::message_parts_t;
    class cached_resolver_t final : public runtime::spot_address_resolver_t
    {
      public:
        task_t<std::optional<runtime::spot_address_t>>
        resolve_spot_address (std::string, std::string spot_id) override
        {
            if (!cached) {
                ++store_reads;
                cached = runtime::spot_address_t{
                  "admission-mesh", zlink::routing_id_t::from ("target"), std::move (spot_id), 1};
            }
            return task_t<std::optional<runtime::spot_address_t>> (
              result_t<std::optional<runtime::spot_address_t>>::success (cached));
        }
        void invalidate_spot_address (std::string_view) override
        {
            ++invalidations;
            cached.reset ();
        }
        void invalidate_all_routes_after_store_recovery () override { cached.reset (); }
        std::optional<runtime::spot_address_t> cached;
        unsigned store_reads = 0;
        unsigned invalidations = 0;
    };

    for (const auto kind :
         {framework_error_kind_t::shutting_down, framework_error_kind_t::not_found,
          framework_error_kind_t::unavailable}) {
        for (const bool request : {false, true}) {
            for (const auto origin :
                 {detail::error_origin_t::unspecified, detail::error_origin_t::framework,
                  detail::error_origin_t::application}) {
                SCOPED_TRACE (static_cast<int> (kind));
                SCOPED_TRACE (request);
                SCOPED_TRACE (static_cast<int> (origin));
                serializer_registry_t serializers;
                add_route_int_serializer<route_event_t> (serializers, "application/x-route-event");
                add_route_int_serializer<route_request_t> (serializers,
                                                           "application/x-route-request");
                add_route_int_serializer<route_reply_t> (serializers, "application/x-route-reply");
                auto builder = test::runtime_failure_builder ();
                auto channel = detail::channel_runtime_t::from (builder.message_bus ());
                channel.bind_serializers (serializers);
                const auto resolver_owner = std::make_shared<cached_resolver_t> ();
                channel.bind_spot_address_resolver (resolver_owner);
                channel.bind_spot_mesh_transport (
                  "admission-mesh",
                  [kind, origin] (const zlink::routing_id_t &, const std::string &, std::uint64_t,
                                  message_parts_t) -> task_t<result_t<void>> {
                      co_return detail::result_access_t::failure<void> (detail::with_error_origin (
                        framework_exception_t (kind, "target terminal"), origin));
                  },
                  [kind, origin] (const zlink::routing_id_t &, const std::string &, std::uint64_t,
                                  message_parts_t, std::chrono::milliseconds)
                    -> request_task_t<result_t<message_parts_t>> {
                      co_return detail::result_access_t::failure<message_parts_t> (
                        detail::with_error_origin (framework_exception_t (kind, "target terminal"),
                                                   origin));
                  });
                auto client = builder.route_client (serializers);
                for (unsigned call = 0; call != 2; ++call) {
                    if (request) {
                        auto pending = client.request_to_spot ("cached-spot", route_request_t{7})
                                         .async<route_reply_t> ();
                        EXPECT_EQ (pending.result ().error_kind (), kind);
                        (void) detail::request_task_access_t::physical_reply (pending).result ();
                    } else {
                        EXPECT_EQ (client.send_to_spot ("cached-spot", route_event_t{7})
                                     .async ()
                                     .result ()
                                     .error_kind (),
                                   kind);
                    }
                }
                const bool stale = kind != framework_error_kind_t::shutting_down
                                   && origin != detail::error_origin_t::application;
                EXPECT_EQ (resolver_owner->store_reads, stale ? 2u : 1u);
                EXPECT_EQ (resolver_owner->invalidations, stale ? 2u : 0u);
            }
        }
    }
}
