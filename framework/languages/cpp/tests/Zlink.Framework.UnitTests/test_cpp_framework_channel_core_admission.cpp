/* SPDX-License-Identifier: Elastic-2.0 */
#include "runtime/protocol/record_envelope.hpp"
#include <zlink/json.hpp>
#include "../support/cpp_source_root.hpp"
#include "../support/runtime_failure_fixture.hpp"

// ClientServer channel admission belongs to Core (#1087 FW02-FW04):
// - the client submits to Core and maps Core's typed terminal; it does not
//   reject or delay a call on its own monitor-derived readiness (FW02);
// - the binding typed result, not errno, classifies a failure (FW03);
// - weight 0 removes future selection only; a record the server already
//   received still runs (server 03-client-server-channel §4, §6) (FW04).

#include <zlink/framework.hpp>

#include "../support/accepted_request_hook.hpp"
#include "../support/read_text_file.hpp"
#include "test_completion_poller_driver.hpp"

#include "runtime/channels/channel_host_service.hpp"
#include "runtime/channels/channel_runtime.hpp"
#include "runtime/channels/channel_socket_options.hpp"
#include "runtime/dispatch/application_job_queue.hpp"
#include "runtime/messaging/envelope_codec.hpp"
#include "../support/one_job_capacity.hpp"

#include <zlink/Contracts/Core/context.hpp>
#include <zlink/Contracts/Core/routing_id.hpp>
#include <zlink/Contracts/Eventing/events.hpp>
#include <zlink/Contracts/Eventing/monitor.hpp>
#include <zlink/Contracts/Eventing/poll_event.hpp>
#include <zlink/Contracts/Eventing/poller.hpp>
#include <zlink/Contracts/Messaging/message.hpp>
#include <zlink/Contracts/Messaging/operation_contracts.hpp>
#include <zlink/Contracts/Sockets/routed_socket_contracts.hpp>
#include <zlink/Contracts/Sockets/pubsub_socket_contracts.hpp>

#include <gtest/gtest.h>

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <filesystem>
#include <future>
#include <limits>
#include <mutex>
#include <sstream>
#include <stop_token>
#include <string>
#include <thread>
#include <vector>

namespace
{
using namespace std::chrono_literals;

struct request_t
{
    static constexpr const char *packet_name = "channel.core.admission.request";
    int value = 0;
};
}

template <> struct zlink::json::dto_traits<request_t>
{
    static constexpr auto fields = std::tuple{zlink::json::field ("value", &request_t::value)};
};

namespace
{


struct reply_t
{
    int value = 0;
};
}

template <> struct zlink::json::dto_traits<reply_t>
{
    static constexpr auto fields = std::tuple{zlink::json::field ("value", &reply_t::value)};
};

namespace
{

struct gated_request_state_t
{
  public:
    // Request 1 holds its application job until released; every other
    // request answers at once.
    bool wait_until_entered (std::chrono::milliseconds timeout)
    {
        std::unique_lock lock (_mutex);
        return _changed.wait_for (lock, timeout, [this] { return _entered; });
    }

    void release ()
    {
        std::lock_guard lock (_mutex);
        _released = true;
        _changed.notify_all ();
    }

    std::vector<int> received ()
    {
        std::lock_guard lock (_mutex);
        return _received;
    }

    std::mutex _mutex;
    std::condition_variable _changed;
    std::vector<int> _received;
    bool _entered = false;
    bool _released = false;
};

class gated_request_handler_t
{
  public:
    explicit gated_request_handler_t (gated_request_state_t &state) : state (state) {}

    reply_t handle (const request_t &request)
    {
        std::unique_lock lock (state._mutex);
        state._received.push_back (request.value);
        if (request.value == 1) {
            state._entered = true;
            state._changed.notify_all ();
            state._changed.wait (lock, [this] { return state._released; });
        }
        return {request.value + 100};
    }

  private:
    gated_request_state_t &state;
};

std::string unique_inproc_endpoint ()
{
    static std::atomic<unsigned> counter{0};
    std::ostringstream value;
    value << "inproc://framework-channel-core-admission-"
          << counter.fetch_add (1, std::memory_order_relaxed);
    return value.str ();
}

bool wait_for_monitor_event (zlink::socket_monitor_t &monitor,
                             zlink::monitor_event expected,
                             std::chrono::milliseconds timeout)
{
    zlink::poller_t poller;
    poller.add (monitor, zlink::poll_event_flag_t::pollin, 1);
    const auto deadline = std::chrono::steady_clock::now () + timeout;
    while (std::chrono::steady_clock::now () < deadline) {
        const auto remaining = std::chrono::duration_cast<std::chrono::milliseconds> (
          deadline - std::chrono::steady_clock::now ());
        zlink::poll_event_t ready;
        if (poller.wait (&ready, 1, remaining) != 1)
            continue;
        const auto event = monitor.recv (zlink::recv_flags_t::dontwait);
        if (event && event->event == expected)
            return true;
    }
    return false;
}

void add_serializers (zlink::framework::serializer_registry_t &serializers)
{
    serializers.add<request_t> (
      [] (const request_t &request) {
          return zlink::framework::encoded_payload_t::from_string (std::to_string (request.value));
      },
      [] (const zlink::framework::encoded_payload_t &payload) {
          return request_t{std::stoi (payload.to_string ())};
      },
      "application/json");
    serializers.add<reply_t> (
      [] (const reply_t &reply) {
          return zlink::framework::encoded_payload_t::from_string (std::to_string (reply.value));
      },
      [] (const zlink::framework::encoded_payload_t &payload) {
          return reply_t{std::stoi (payload.to_string ())};
      },
      "application/x-zlink-test-channel-core-admission-reply");
}

zlink::framework::task_t<std::vector<zlink::message_t>>
await_reply (zlink::async_result_t<std::vector<zlink::message_t>> pending)
{
    co_return co_await std::move (pending);
}

int decode_reply (zlink::framework::serializer_registry_t &serializers,
                  const std::vector<zlink::message_t> &parts)
{
    std::vector<zlink::message_t> copied;
    const auto wire = zlink::framework::runtime::protocol::decode_record (
      parts, zlink::framework::runtime::protocol::record_kind_t::channel);
    copied.push_back (zlink::message_t::from (wire.head));
    copied.push_back (zlink::message_t::from (wire.payload));
    zlink::framework::runtime::messaging::message_parts_t message (std::move (copied));
    zlink::framework::runtime::messaging::envelope_codec_t codec;
    const auto body = codec.decode_body (message);
    if (!body)
        return -1;
    return serializers.get<reply_t> ()
      .deserialize (zlink::framework::detail::encoded_payload_from_raw (body.value ()))
      .value;
}

void set_server_weight (zlink::framework::message_bus_t bus, const std::string &channel, int weight)
{
    zlink::framework::channel_runtime_options_t options (bus);
    auto server = options.client_server_channel (channel).configure_server_socket ();
    server.peer_weight (zlink::peer_weight_t::value (static_cast<std::uint32_t> (weight)));
}

TEST (ChannelCoreAdmission, WeightZeroServerStillRunsRequestsItAlreadyReceived)
{
    auto context = std::make_shared<zlink::context_t> ();
    const std::string channel = "core-admission-weight";
    const std::string endpoint = unique_inproc_endpoint ();
    const auto server_rid = zlink::routing_id_t::from ("framework-core-admission-server");

    zlink::framework::zlink_builder_t builder = zlink::framework::test::runtime_failure_builder ();
    builder.channel (channel).enable_server ().set_routing_id (server_rid).bind (endpoint);
    auto runtime = zlink::framework::detail::channel_runtime_t::from (builder.message_bus ());
    runtime.bind_core_context (context);
    zlink::framework::serializer_registry_t serializers;
    add_serializers (serializers);
    runtime.bind_serializers (serializers);

    zlink::framework::service_collection_t services;
    services.add_singleton<gated_request_state_t> ();
    auto provider = services.build_provider ();
    auto &handler = provider.get_required<gated_request_state_t> ();
    zlink::framework::handler_registry_t handlers;
    handlers.on_request<gated_request_handler_t, request_t, reply_t> (
      channel, "request", &gated_request_handler_t::handle,
      {.packet_name = request_t::packet_name});

    // One application job at a time: while request 1 runs, the receive loop
    // cannot take the next record, so records 2 and 3 are already received
    // by the server socket when weight 0 is applied.
    auto jobs = std::make_shared<zlink::framework::runtime::application_job_queue_t> (
      zlink::framework::runtime::application_job_queue_configuration_t{
        zlink::framework::application_job_queue_profile_t::balanced, std::nullopt, 1, 1});
    zlink::framework::runtime::channel_host_service_t host (
      std::make_shared<zlink::framework::runtime::runtime_failure_collector_t> (),
      builder.message_bus (), runtime.channel_snapshots (), handlers, serializers, {}, jobs);
    host.start (provider);

    zlink::router_socket_t source (*context);
    {
        zlink::framework::test::completion_poller_driver_t completion_owner (source);
        source.set_routing_id (zlink::routing_id_t::from ("framework-core-admission-source"));
        auto monitor = source.monitor_open (zlink::monitor_event::connection_ready);
        source.connect (endpoint);
        ASSERT_TRUE (wait_for_monitor_event (monitor, zlink::monitor_event::connection_ready, 2s));

        std::vector<zlink::async_result_t<std::vector<zlink::message_t>>> pending;
        const auto submit = [&] (int value) {
            zlink::framework::runtime::messaging::envelope_header_t header;
            header.kind = zlink::framework::runtime::messaging::message_kind_t::request;
            header.channel_name = channel;
            header.message_name = request_t::packet_name;
            header.topic = "request";
            header.correlation_id = "core-admission-" + std::to_string (value);
            auto parts = zlink::framework::runtime::messaging::envelope_codec_t{}.encode_parts (
              header, request_t{value}, serializers);
            auto record = zlink::framework::runtime::protocol::encode_record_parts (
              zlink::framework::runtime::protocol::record_kind_t::channel, parts.items ());
            pending.push_back (
              source.request (server_rid).message (record).timeout (5s).async ().reply);
        };
        submit (1);
        ASSERT_TRUE (handler.wait_until_entered (2s));
        submit (2);
        submit (3);
        set_server_weight (builder.message_bus (), channel, 0);
        handler.release ();

        for (std::size_t index = 0; index < pending.size (); ++index) {
            const auto reply = await_reply (std::move (pending[index])).result ();
            EXPECT_TRUE (reply) << "request " << index + 1 << " did not complete";
            if (reply)
                EXPECT_EQ (static_cast<int> (index + 101),
                           decode_reply (serializers, reply.value ()));
        }
    }
    host.stop ();
    source.close ();
}

// Messaging hot path I1: with no application permit the server stops
// receiving, but its loop keeps its management work. A reply that a running
// handler completes is delivered while the next request waits for a permit.
TEST (ChannelCoreAdmission, ServerDeliversRepliesWhileItWaitsForAPermit)
{
    auto context = std::make_shared<zlink::context_t> ();
    const std::string channel = "core-admission-permit-wait";
    const std::string endpoint = unique_inproc_endpoint ();
    const auto server_rid = zlink::routing_id_t::from ("framework-permit-wait-server");

    zlink::framework::zlink_builder_t builder = zlink::framework::test::runtime_failure_builder ();
    builder.channel (channel).enable_server ().set_routing_id (server_rid).bind (endpoint);
    auto runtime = zlink::framework::detail::channel_runtime_t::from (builder.message_bus ());
    runtime.bind_core_context (context);
    zlink::framework::serializer_registry_t serializers;
    add_serializers (serializers);
    runtime.bind_serializers (serializers);

    zlink::framework::service_collection_t services;
    services.add_singleton<gated_request_state_t> ();
    auto provider = services.build_provider ();
    auto &handler = provider.get_required<gated_request_state_t> ();
    zlink::framework::handler_registry_t handlers;
    handlers.on_request<gated_request_handler_t, request_t, reply_t> (
      channel, "request", &gated_request_handler_t::handle,
      {.packet_name = request_t::packet_name});

    auto jobs = std::make_shared<zlink::framework::runtime::application_job_queue_t> (
      zlink::framework::test::one_job_capacity ());
    zlink::framework::runtime::channel_host_service_t host (
      std::make_shared<zlink::framework::runtime::runtime_failure_collector_t> (),
      builder.message_bus (), runtime.channel_snapshots (), handlers, serializers, {}, jobs);
    host.start (provider);

    zlink::router_socket_t source (*context);
    {
        zlink::framework::test::completion_poller_driver_t completion_owner (source);
        source.set_routing_id (zlink::routing_id_t::from ("framework-permit-wait-source"));
        auto monitor = source.monitor_open (zlink::monitor_event::connection_ready);
        source.connect (endpoint);
        ASSERT_TRUE (wait_for_monitor_event (monitor, zlink::monitor_event::connection_ready, 2s));

        const auto submit = [&] (int value) {
            zlink::framework::runtime::messaging::envelope_header_t header;
            header.kind = zlink::framework::runtime::messaging::message_kind_t::request;
            header.channel_name = channel;
            header.message_name = request_t::packet_name;
            header.topic = "request";
            header.correlation_id = "permit-wait-" + std::to_string (value);
            auto parts = zlink::framework::runtime::messaging::envelope_codec_t{}.encode_parts (
              header, request_t{value}, serializers);
            auto record = zlink::framework::runtime::protocol::encode_record_parts (
              zlink::framework::runtime::protocol::record_kind_t::channel, parts.items ());
            return source.request (server_rid).message (record).timeout (5s).async ().reply;
        };
        auto first = submit (1);
        ASSERT_TRUE (handler.wait_until_entered (2s));
        // Request 1 returned its permit at handler entry; the test now keeps one
        // job waiting at the memory limit, so request 2 waits for supply.
        auto held = jobs->try_reserve_supply (
          zlink::framework::runtime::application_job_queue_t::source_kind_t::pausable);
        ASSERT_TRUE (held.has_value ());
        held->mark_queued (0);
        auto second = submit (2);
        std::this_thread::sleep_for (100ms);
        handler.release ();

        auto first_reply = std::async (std::launch::async,
                                       [&] { return await_reply (std::move (first)).result (); });
        const bool delivered_while_waiting = first_reply.wait_for (2s) == std::future_status::ready;
        held.reset ();
        const auto reply_one = first_reply.get ();
        const auto reply_two = await_reply (std::move (second)).result ();
        EXPECT_TRUE (delivered_while_waiting) << "the reply waited for the next request's permit";
        ASSERT_TRUE (reply_one);
        EXPECT_EQ (101, decode_reply (serializers, reply_one.value ()));
        ASSERT_TRUE (reply_two);
        EXPECT_EQ (102, decode_reply (serializers, reply_two.value ()));
    }
    host.stop ();
    source.close ();
}

TEST (ChannelCoreAdmission, ClientRequestWaitsOnCoreAdmissionNotFrameworkReadiness)
{
    // The server appears only after the framework's former private readiness
    // window (5 s) but well inside the request deadline. Core admits the
    // request once the peer is ready; the framework adds no deadline of its own.
    auto context = std::make_shared<zlink::context_t> ();
    const std::string channel = "core-admission-late";

    const std::string endpoint = unique_inproc_endpoint ();

    zlink::framework::serializer_registry_t serializers;
    add_serializers (serializers);
    zlink::framework::service_collection_t services;
    services.add_singleton<gated_request_state_t> ();
    auto provider = services.build_provider ();
    zlink::framework::handler_registry_t handlers;
    handlers.on_request<gated_request_handler_t, request_t, reply_t> (
      channel, "request", &gated_request_handler_t::handle,
      {.packet_name = request_t::packet_name});

    zlink::framework::zlink_builder_t client_builder =
      zlink::framework::test::runtime_failure_builder ();
    client_builder.channel (channel).enable_client ().connect (endpoint);
    auto client_runtime =
      zlink::framework::detail::channel_runtime_t::from (client_builder.message_bus ());
    client_runtime.bind_core_context (context);
    client_runtime.bind_serializers (serializers);

    zlink::framework::zlink_builder_t server_builder =
      zlink::framework::test::runtime_failure_builder ();
    server_builder.channel (channel).enable_server ().bind (endpoint);
    auto server_runtime =
      zlink::framework::detail::channel_runtime_t::from (server_builder.message_bus ());
    server_runtime.bind_core_context (context);
    server_runtime.bind_serializers (serializers);
    zlink::framework::runtime::channel_host_service_t host (
      std::make_shared<zlink::framework::runtime::runtime_failure_collector_t> (),
      server_builder.message_bus (), server_runtime.channel_snapshots (), handlers, serializers,
      {});
    std::thread late_server ([&] {
        std::this_thread::sleep_for (5500ms);
        host.start (provider);
    });

    const auto reply = client_builder.request_client (channel)
                         .request (request_t{7})
                         .timeout (10s)
                         .async<reply_t> ()
                         .result ();
    late_server.join ();
    host.stop ();
    ASSERT_TRUE (reply) << (reply.error () != nullptr ? reply.error ()->what () : "no error");
    EXPECT_EQ (107, reply.value ().value);
}

TEST (ChannelCoreAdmissionContract, ClientClassifiesByBindingTypedResultOnly)
{
    // Core errors §Result와 errno 대응: the result is the classification and
    // errno only details the same failure. The channel client hands every
    // binding error to the submit/request result mapper; no errno test may
    // turn Rejected (ECONNREFUSED) into Unavailable, and no monitor-derived
    // ready count may decide admission before Core does.
    const std::filesystem::path root = zlink::framework::test::cpp_source_root ();
    const std::string source = zlink::framework::tests::read_text_file (
      root / "framework/src/runtime/channels/channel_outbound_exchange.cpp");
    ASSERT_FALSE (source.empty ());
    EXPECT_EQ (std::string::npos, source.find ("internal_errno ()"));
    EXPECT_EQ (std::string::npos, source.find ("ready_count"));
    EXPECT_EQ (std::string::npos, source.find ("wait_for_connection_ready"));
}

constexpr auto step_limit = 10s;

// Admission failure can end the caller's wait before the request releases its transport.
// Wait only during teardown so the public deadline and permit checks keep their timing.
void wait_for_physical_reply (const zlink::framework::request_task_t<reply_t> &pending)
{
    auto physical = zlink::framework::detail::request_task_access_t::physical_reply (pending);
    EXPECT_TRUE (physical.result_for (step_limit).has_value ());
}

TEST (ChannelCoreAdmission, RequestTimeoutIncludesCoreAdmission)
{
    constexpr auto request_budget = 50ms;
    auto context = std::make_shared<zlink::context_t> ();
    const std::string channel = "core-admission-request-budget";
    const auto endpoint = unique_inproc_endpoint ();
    zlink::framework::serializer_registry_t serializers;
    add_serializers (serializers);
    zlink::framework::service_collection_t services;
    services.add_singleton<gated_request_state_t> ();
    auto provider = services.build_provider ();
    auto &handler = provider.get_required<gated_request_state_t> ();
    zlink::framework::handler_registry_t handlers;
    handlers.on_request<gated_request_handler_t, request_t, reply_t> (
      channel, "request", &gated_request_handler_t::handle,
      {.packet_name = request_t::packet_name});
    zlink::framework::zlink_builder_t client = zlink::framework::test::runtime_failure_builder ();
    client.channel (channel).enable_client ().connect (endpoint);
    auto client_runtime = zlink::framework::detail::channel_runtime_t::from (client.message_bus ());
    client_runtime.bind_core_context (context);
    client_runtime.bind_serializers (serializers);
    zlink::framework::zlink_builder_t server = zlink::framework::test::runtime_failure_builder ();
    server.channel (channel).enable_server ().bind (endpoint);
    auto server_runtime = zlink::framework::detail::channel_runtime_t::from (server.message_bus ());
    server_runtime.bind_core_context (context);
    server_runtime.bind_serializers (serializers);
    zlink::framework::runtime::channel_host_service_t host (
      std::make_shared<zlink::framework::runtime::runtime_failure_collector_t> (),
      server.message_bus (), server_runtime.channel_snapshots (), handlers, serializers, {});
    auto pending = client.request_client (channel)
                     .request (request_t{2})
                     .timeout (request_budget)
                     .async<reply_t> ();
    // No server can admit the request yet, so only its own budget can end it. The server
    // starts after that end, however late the deadline is served.
    const auto before_admission = pending.result_for (step_limit);
    host.start (provider);
    // The expired request was withdrawn. A server that appears later answers new requests and
    // never receives the expired one. If it had stayed in line, it would have gone out before
    // the client handled the first reply, so the second new request would come after it.
    const auto request = [&] (int value) {
        return client.request_client (channel)
          .request (request_t{value})
          .timeout (10s)
          .async<reply_t> ()
          .result ();
    };
    const auto reply = request (3);
    const auto next = request (4);
    host.stop ();
    wait_for_physical_reply (pending);
    ASSERT_TRUE (before_admission.has_value ()) << "request budget did not include admission";
    EXPECT_EQ (zlink::framework::framework_error_kind_t::deadline_exceeded,
               before_admission->error_kind ());
    ASSERT_TRUE (reply) << (reply.error () != nullptr ? reply.error ()->what () : "no error");
    EXPECT_EQ (103, reply.value ().value);
    ASSERT_TRUE (next) << (next.error () != nullptr ? next.error ()->what () : "no error");
    EXPECT_EQ (104, next.value ().value);
    EXPECT_EQ ((std::vector<int>{3, 4}), handler.received ())
      << "the handler received a request that had expired";
}

#ifdef ZLINK_TEST_ACCEPTED_REQUEST_HOOK
// A request holds an outbound credit on the client while the binding has it, and an application
// job permit on the server from receive to handler entry. Three requests end without their
// caller taking a reply: withdrawn by a cancellation, withdrawn by the deadline, and cancelled
// after Core accepted the resubmission. Each returns what it held, once.
TEST (ChannelCoreAdmission, RequestsThatEndEarlyReturnTheirPermitsOnce)
{
    constexpr std::uint32_t permits = 4;
    auto context = std::make_shared<zlink::context_t> ();
    const std::string channel = "core-admission-permits";
    const auto endpoint = unique_inproc_endpoint ();
    zlink::framework::serializer_registry_t serializers;
    add_serializers (serializers);
    zlink::framework::service_collection_t services;
    services.add_singleton<gated_request_state_t> ();
    auto provider = services.build_provider ();
    auto &handler = provider.get_required<gated_request_state_t> ();
    zlink::framework::handler_registry_t handlers;
    handlers.on_request<gated_request_handler_t, request_t, reply_t> (
      channel, "request", &gated_request_handler_t::handle,
      {.packet_name = request_t::packet_name});
    zlink::framework::zlink_builder_t client = zlink::framework::test::runtime_failure_builder ();
    client.channel (channel).enable_client ().connect (endpoint);
    auto client_runtime = zlink::framework::detail::channel_runtime_t::from (client.message_bus ());
    client_runtime.bind_core_context (context);
    client_runtime.bind_serializers (serializers);
    zlink::framework::zlink_builder_t server = zlink::framework::test::runtime_failure_builder ();
    server.channel (channel).enable_server ().bind (endpoint);
    auto server_runtime = zlink::framework::detail::channel_runtime_t::from (server.message_bus ());
    server_runtime.bind_core_context (context);
    server_runtime.bind_serializers (serializers);
    auto jobs = std::make_shared<zlink::framework::runtime::application_job_queue_t> (
      zlink::framework::runtime::application_job_queue_configuration_t{
        zlink::framework::application_job_queue_profile_t::balanced, std::nullopt, 1, permits});
    zlink::framework::runtime::channel_host_service_t host (
      std::make_shared<zlink::framework::runtime::runtime_failure_collector_t> (),
      server.message_bus (), server_runtime.channel_snapshots (), handlers, serializers, {}, jobs);

    const auto request = [&] (int value, std::chrono::milliseconds timeout, std::stop_token owner) {
        const zlink::framework::detail::ambient_context_scope_t scope (nullptr, nullptr,
                                                                       std::move (owner));
        return client.request_client (channel)
          .request (request_t{value})
          .timeout (timeout)
          .async<reply_t> ();
    };
    // Stopping the owner ends the caller's wait with ShuttingDown and withdraws the request.
    const auto ended_by_owner = [] (const zlink::framework::result_t<reply_t> &result) {
        return !result
               && result.error_kind () == zlink::framework::framework_error_kind_t::shutting_down;
    };

    std::stop_source withdrawn_owner;
    auto withdrawn = request (2, 10s, withdrawn_owner.get_token ());
    EXPECT_EQ (1u, client_runtime.pending_count ());
    withdrawn_owner.request_stop ();
    EXPECT_TRUE (ended_by_owner (withdrawn.result ()));
    EXPECT_EQ (0u, client_runtime.pending_count ());
    auto expired = request (3, 50ms, {});
    EXPECT_EQ (zlink::framework::framework_error_kind_t::deadline_exceeded,
               expired.result ().error_kind ());
    EXPECT_EQ (0u, client_runtime.pending_count ());

    std::stop_source sent_owner;
    auto sent = request (1, 10s, sent_owner.get_token ());
    EXPECT_EQ (1u, client_runtime.pending_count ());
    {
        std::promise<void> stopped;
        const zlink::framework::test::accepted_request_hook_t hook ([&] {
            std::thread ([&] { sent_owner.request_stop (); }).join ();
            stopped.set_value ();
        });
        host.start (provider);
        // The caller's result comes first; the stop ends after the withdrawal.
        ASSERT_EQ (std::future_status::ready, stopped.get_future ().wait_for (10s));
        EXPECT_TRUE (ended_by_owner (sent.result ()));
    }
    EXPECT_EQ (0u, client_runtime.pending_count ());
    EXPECT_TRUE (handler.wait_until_entered (2s)) << "the accepted request did not arrive";
    // The reply goes out only now, long after its caller left. Replies keep their order, so the
    // client has dropped it when the next request ends.
    handler.release ();
    const auto next = request (4, 10s, {}).result ();
    ASSERT_TRUE (next) << (next.error () != nullptr ? next.error ()->what () : "no error");
    EXPECT_EQ (104, next.value ().value);
    EXPECT_EQ ((std::vector<int>{1, 4}), handler.received ());

    EXPECT_EQ (0u, client_runtime.pending_count ());

    // The receive loop borrows free permits while it looks for the next record, so count them
    // after it has stopped. A permit that is lost leaves the count above zero, and one that is
    // returned twice wraps it below.
    host.stop ();
    EXPECT_EQ (0u, jobs->snapshot ().permits_in_use);
    wait_for_physical_reply (withdrawn);
    wait_for_physical_reply (expired);
    wait_for_physical_reply (sent);
}
#endif

TEST (ChannelCoreAdmission, MissingServerExpiresAtRequestTimeout)
{
    auto context = std::make_shared<zlink::context_t> ();
    zlink::framework::serializer_registry_t serializers;
    add_serializers (serializers);
    zlink::framework::zlink_builder_t builder = zlink::framework::test::runtime_failure_builder ();
    const std::string channel = "core-admission-missing";
    builder.channel (channel).enable_client ().connect (unique_inproc_endpoint ());
    auto runtime = zlink::framework::detail::channel_runtime_t::from (builder.message_bus ());
    runtime.bind_core_context (context);
    runtime.bind_serializers (serializers);
    const auto started = std::chrono::steady_clock::now ();
    auto pending =
      builder.request_client (channel).request (request_t{7}).timeout (200ms).async<reply_t> ();
    const auto result = pending.result ();
    const auto elapsed = std::chrono::steady_clock::now () - started;
    EXPECT_FALSE (result);
    EXPECT_EQ (zlink::framework::framework_error_kind_t::deadline_exceeded, result.error_kind ());
    EXPECT_GE (elapsed, 150ms);
    EXPECT_LT (elapsed, 1s);
    wait_for_physical_reply (pending);
}

struct counted_send_state_t
{
    std::atomic_size_t calls{0};
};

struct counted_send_handler_t
{
    explicit counted_send_handler_t (counted_send_state_t &state) : state (state) {}
    void handle (const request_t &) { state.calls.fetch_add (1, std::memory_order_relaxed); }
    counted_send_state_t &state;
};

TEST (ChannelCoreAdmission, SendWaitsBeyondThreeSecondsAndAdmitsExactlyOnce)
{
    auto context = std::make_shared<zlink::context_t> ();
    zlink::framework::serializer_registry_t serializers;
    add_serializers (serializers);
    const auto endpoint = unique_inproc_endpoint ();
    const std::string channel = "core-send-no-deadline";
    zlink::framework::zlink_builder_t client = zlink::framework::test::runtime_failure_builder ();
    client.channel (channel).enable_client ().connect (endpoint);
    auto client_runtime = zlink::framework::detail::channel_runtime_t::from (client.message_bus ());
    client_runtime.bind_core_context (context);
    client_runtime.bind_serializers (serializers);
    zlink::framework::zlink_builder_t server = zlink::framework::test::runtime_failure_builder ();
    server.channel (channel).enable_server ().bind (endpoint);
    auto server_runtime = zlink::framework::detail::channel_runtime_t::from (server.message_bus ());
    server_runtime.bind_core_context (context);
    server_runtime.bind_serializers (serializers);
    zlink::framework::service_collection_t services;
    services.add_singleton<counted_send_state_t> ();
    auto provider = services.build_provider ();
    auto &handler = provider.get_required<counted_send_state_t> ();
    zlink::framework::handler_registry_t handlers;
    handlers.on_send<counted_send_handler_t, request_t> (
      channel, "command", &counted_send_handler_t::handle, {.packet_name = request_t::packet_name});
    zlink::framework::runtime::channel_host_service_t host (
      std::make_shared<zlink::framework::runtime::runtime_failure_collector_t> (),
      server.message_bus (), server_runtime.channel_snapshots (), handlers, serializers, {});
    auto pending = client.message_bus ().send (channel, request_t{7}).async ();
    const auto before_capacity = pending.result_for (3100ms);
    host.start (provider);
    const auto admitted = pending.result_for (2s);
    const auto received_by = std::chrono::steady_clock::now () + 2s;
    while (handler.calls.load (std::memory_order_relaxed) == 0
           && std::chrono::steady_clock::now () < received_by)
        std::this_thread::yield ();
    host.stop ();
    EXPECT_FALSE (before_capacity.has_value ());
    ASSERT_TRUE (admitted.has_value ());
    EXPECT_TRUE (*admitted);
    EXPECT_EQ (1, handler.calls.load (std::memory_order_relaxed));
}

TEST (ChannelCoreAdmission, SendShutdownEndsShuttingDown)
{
    auto context = std::make_shared<zlink::context_t> ();
    zlink::framework::serializer_registry_t serializers;
    add_serializers (serializers);
    zlink::framework::zlink_builder_t builder = zlink::framework::test::runtime_failure_builder ();
    const std::string channel = "core-send-shutdown";
    builder.channel (channel).enable_client ().connect (unique_inproc_endpoint ());
    auto runtime = zlink::framework::detail::channel_runtime_t::from (builder.message_bus ());
    runtime.bind_core_context (context);
    runtime.bind_serializers (serializers);
    auto pending = builder.message_bus ().send (channel, request_t{7}).async ();
    EXPECT_FALSE (pending.result_for (100ms).has_value ());
    runtime.shutdown ();
    const auto result = pending.result_for (2s);
    ASSERT_TRUE (result.has_value ());
    EXPECT_EQ (zlink::framework::framework_error_kind_t::shutting_down, result->error_kind ());
}

TEST (ChannelCoreAdmission, PublisherTimeoutConfigurationRoundsUpAndRejectsInvalidValues)
{
    zlink::framework::zlink_builder_t builder = zlink::framework::test::runtime_failure_builder ();
    zlink::framework::service_collection_t services;
    zlink::framework::handler_registry_t handlers;
    zlink::framework::serializer_registry_t serializers;
    zlink::framework::zlink_framework_options_t options (services, handlers, serializers, builder);
    auto publisher = options.add_fanout_channel ("publisher-timeout-values");
    const auto check_rounding = [] (auto configured, auto expected) {
        zlink::framework::zlink_builder_t configured_builder =
          zlink::framework::test::runtime_failure_builder ();
        zlink::framework::service_collection_t configured_services;
        zlink::framework::handler_registry_t configured_handlers;
        zlink::framework::serializer_registry_t configured_serializers;
        zlink::framework::zlink_framework_options_t configured_options (
          configured_services, configured_handlers, configured_serializers, configured_builder);
        configured_options.add_fanout_channel ("publisher-timeout-values")
          .enable_publisher (unique_inproc_endpoint ())
          .set_send_timeout (configured);
        configured_options.apply ();
        EXPECT_EQ (expected, zlink::framework::detail::channel_runtime_t::from (
                               configured_builder.message_bus ())
                               .channel_snapshots ()
                               .front ()
                               .publisher.send_timeout);
    };
    check_rounding (1us, 1ms);
    check_rounding (1500us, 2ms);
    const auto maximum = (std::numeric_limits<int>::max) ();
    EXPECT_NO_THROW (publisher.set_send_timeout (std::chrono::milliseconds (maximum)));
    EXPECT_THROW (publisher.set_send_timeout (0ms), std::invalid_argument);
    EXPECT_THROW (publisher.set_send_timeout (-1ms), std::invalid_argument);
    EXPECT_THROW (publisher.set_send_timeout (std::chrono::milliseconds (
                    static_cast<std::chrono::milliseconds::rep> (maximum) + 1)),
                  std::invalid_argument);
    EXPECT_THROW (publisher.set_send_timeout (std::chrono::duration<double, std::milli> (
                    (std::numeric_limits<double>::infinity) ())),
                  std::invalid_argument);
    EXPECT_THROW (publisher.set_send_timeout (std::chrono::duration<double, std::milli> (
                    (std::numeric_limits<double>::quiet_NaN) ())),
                  std::invalid_argument);
}

TEST (ChannelCoreAdmission, OnlyPublisherSnapshotCarriesSendTimeout)
{
    auto builder = zlink::framework::test::runtime_failure_builder ();
    zlink::framework::service_collection_t services;
    zlink::framework::handler_registry_t handlers;
    zlink::framework::serializer_registry_t serializers;
    zlink::framework::zlink_framework_options_t options (services, handlers, serializers, builder);
    builder.channel ("client").enable_client ().connect (unique_inproc_endpoint ());
    options.add_fanout_channel ("publisher")
      .enable_publisher (unique_inproc_endpoint ())
      .set_send_timeout (137ms);
    options.apply ();
    const auto snapshots =
      zlink::framework::detail::channel_runtime_t::from (builder.message_bus ())
        .channel_snapshots ();
    bool client_seen = false;
    bool publisher_seen = false;
    zlink::context_t context;
    zlink::pub_socket_t publisher (context);
    for (const auto &snapshot : snapshots) {
        EXPECT_FALSE (snapshot.client.send_timeout.has_value ());
        if (snapshot.name == "client")
            client_seen = snapshot.client.enabled;
        if (snapshot.name == "publisher") {
            publisher_seen = snapshot.publisher.enabled;
            EXPECT_EQ (137ms, snapshot.publisher.send_timeout);
            zlink::framework::detail::apply_channel_send_timeout (publisher,
                                                                  snapshot.publisher.send_timeout);
            EXPECT_EQ (137ms, publisher.options ().send_timeout ());
        }
    }
    EXPECT_TRUE (client_seen);
    EXPECT_TRUE (publisher_seen);
}

} // namespace
