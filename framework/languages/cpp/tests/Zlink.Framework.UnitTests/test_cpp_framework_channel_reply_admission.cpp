/* SPDX-License-Identifier: Elastic-2.0 */
#include "runtime/protocol/record_envelope.hpp"
#include "../support/telemetry_observation.hpp"
#include <zlink/json.hpp>
#include "../support/runtime_failure_fixture.hpp"

#include <zlink/framework.hpp>

#include "test_completion_poller_driver.hpp"

#include "runtime/channels/channel_host_service.hpp"
#include "runtime/channels/channel_runtime.hpp"
#include "runtime/diagnostics/dispatch_options_access.hpp"
#include "runtime/messaging/envelope_codec.hpp"

#include <zlink/Contracts/Core/context.hpp>
#include <zlink/Contracts/Core/routing_id.hpp>
#include <zlink/Contracts/Eventing/events.hpp>
#include <zlink/Contracts/Eventing/monitor.hpp>
#include <zlink/Contracts/Eventing/poll_event.hpp>
#include <zlink/Contracts/Eventing/poller.hpp>
#include <zlink/Contracts/Messaging/message.hpp>
#include <zlink/Contracts/Messaging/operation_contracts.hpp>
#include <zlink/Contracts/Sockets/routed_socket_contracts.hpp>

#include <gtest/gtest.h>

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <mutex>
#include <sstream>
#include <string>
#include <thread>

namespace
{
using namespace std::chrono_literals;

struct reply_admission_request_t
{
    static constexpr const char *packet_name = "channel.reply.admission.request";
    int value = 0;
};
}

template <> struct zlink::json::dto_traits<reply_admission_request_t>
{
    static constexpr auto fields =
      std::tuple{zlink::json::field ("value", &reply_admission_request_t::value)};
};

namespace
{


struct admission_reply_t
{
    int value = 0;
};
}

template <> struct zlink::json::dto_traits<admission_reply_t>
{
    static constexpr auto fields =
      std::tuple{zlink::json::field ("value", &admission_reply_t::value)};
};

namespace
{


struct blocking_request_state_t
{
  public:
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

    bool wait_until_returned (std::chrono::milliseconds timeout)
    {
        std::unique_lock lock (_mutex);
        return _changed.wait_for (lock, timeout, [this] { return _returned; });
    }

    std::mutex _mutex;
    std::condition_variable _changed;
    bool _entered = false;
    bool _released = false;
    bool _returned = false;
};

class blocking_request_handler_t
{
  public:
    explicit blocking_request_handler_t (blocking_request_state_t &state) : state (state) {}

    admission_reply_t handle (const reply_admission_request_t &request)
    {
        std::unique_lock lock (state._mutex);
        state._entered = true;
        state._changed.notify_all ();
        state._changed.wait (lock, [this] { return state._released; });
        state._returned = true;
        state._changed.notify_all ();
        return {request.value + 1};
    }

    void handle_send (const reply_admission_request_t &request) { (void) handle (request); }

  private:
    blocking_request_state_t &state;
};

std::string unique_admission_endpoint ()
{
    static std::atomic<unsigned> counter{0};
    std::ostringstream value;
    value << "inproc://framework-channel-reply-admission-"
          << counter.fetch_add (1, std::memory_order_relaxed);
    return value.str ();
}

bool wait_for_admission_event (zlink::socket_monitor_t &monitor,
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

template <typename Predicate>
bool wait_for_admission (Predicate predicate, std::chrono::milliseconds timeout)
{
    const auto deadline = std::chrono::steady_clock::now () + timeout;
    while (std::chrono::steady_clock::now () < deadline) {
        if (predicate ())
            return true;
        std::this_thread::sleep_for (5ms);
    }
    return predicate ();
}

class runtime_cleanup_t
{
  public:
    runtime_cleanup_t (blocking_request_state_t &handler,
                       zlink::framework::runtime::channel_host_service_t &host,
                       zlink::router_socket_t &source) :
        _handler (&handler), _host (&host), _source (&source)
    {
    }

    ~runtime_cleanup_t ()
    {
        _handler->release ();
        _host->stop ();
        try {
            if (_source->valid ())
                _source->close ();
        }
        catch (...) {
        }
    }

  private:
    blocking_request_state_t *_handler;
    zlink::framework::runtime::channel_host_service_t *_host;
    zlink::router_socket_t *_source;
};

TEST (ChannelHostReplyAdmission, MissingRouteReportsOneTerminalAndReleasesOrdinaryEnvelope)
{
    auto context = std::make_shared<zlink::context_t> ();
    context->options ().auto_hwm_enabled (false);

    const std::string endpoint = unique_admission_endpoint ();
    const auto server_rid = zlink::routing_id_t::from ("framework-channel-reply-server");
    const auto source_rid = zlink::routing_id_t::from ("framework-channel-reply-source");

    auto observations = std::make_shared<zlink::framework::test::telemetry_observations_t<
      zlink::framework::message_dispatch_error_event_t>> ();
    zlink::framework::dispatch_options_t options;
    options.message_flow (zlink::framework::message_flow_log_mode_t::normal);
    zlink::framework::detail::dispatch_options_access_t::set_dispatch_error_observer_for_tests (
      options, [observations] (const auto &event) { observations->record (event); });
    zlink::framework::zlink_builder_t builder = zlink::framework::test::runtime_failure_builder ();
    zlink::framework::detail::apply_dispatch_options (builder, options);
    builder.channel ("reply-admission")
      .enable_server ()
      .set_routing_id (server_rid)
      .bind (endpoint);
    auto runtime = zlink::framework::detail::channel_runtime_t::from (builder.message_bus ());
    runtime.bind_core_context (context);

    zlink::framework::serializer_registry_t serializers;
    serializers.add<reply_admission_request_t> (
      [] (const reply_admission_request_t &request) {
          return zlink::framework::encoded_payload_t::from_string (std::to_string (request.value));
      },
      [] (const zlink::framework::encoded_payload_t &payload) {
          return reply_admission_request_t{std::stoi (payload.to_string ())};
      },
      "application/json");
    serializers.add<admission_reply_t> (
      [] (const admission_reply_t &reply) {
          return zlink::framework::encoded_payload_t::from_string (std::to_string (reply.value));
      },
      [] (const zlink::framework::encoded_payload_t &payload) {
          return admission_reply_t{std::stoi (payload.to_string ())};
      },
      "application/x-zlink-test-channel-reply");
    runtime.bind_serializers (serializers);

    zlink::framework::service_collection_t services;
    services.add_singleton<blocking_request_state_t> ();
    auto provider = services.build_provider ();
    auto &handler = provider.get_required<blocking_request_state_t> ();
    zlink::framework::handler_registry_t handlers;
    handlers.on_request<blocking_request_handler_t, reply_admission_request_t, admission_reply_t> (
      "reply-admission", "request", &blocking_request_handler_t::handle,
      {.packet_name = reply_admission_request_t::packet_name});

    zlink::framework::runtime::channel_host_service_t host (
      std::make_shared<zlink::framework::runtime::runtime_failure_collector_t> (),
      builder.message_bus (), runtime.channel_snapshots (), handlers, serializers, {});
    host.start (provider);

    zlink::router_socket_t source (*context);
    runtime_cleanup_t cleanup (handler, host, source);
    zlink::framework::test::completion_poller_driver_t completion_owner (source);
    source.set_routing_id (source_rid);
    auto source_monitor = source.monitor_open (zlink::monitor_event::connection_ready
                                               | zlink::monitor_event::disconnected);
    source.connect (endpoint);
    ASSERT_TRUE (
      wait_for_admission_event (source_monitor, zlink::monitor_event::connection_ready, 2s));

    zlink::framework::runtime::messaging::envelope_header_t header;
    header.kind = zlink::framework::runtime::messaging::message_kind_t::request;
    header.channel_name = "reply-admission";
    header.message_name = reply_admission_request_t::packet_name;
    header.topic = "request";
    header.correlation_id = "reply-admission-correlation";
    auto request_parts = zlink::framework::runtime::messaging::envelope_codec_t{}.encode_parts (
      header, reply_admission_request_t{41}, serializers);
    auto record = zlink::framework::runtime::protocol::encode_record_parts (
      zlink::framework::runtime::protocol::record_kind_t::channel, request_parts.items ());
    auto pending_request = source.request (server_rid).message (record).timeout (5s).async ().reply;

    ASSERT_TRUE (handler.wait_until_entered (2s));
    EXPECT_EQ (0u, context->core_hwm_budget_snapshot ().outstanding_application_lease_count ());

    source.disconnect (endpoint);
    ASSERT_TRUE (wait_for_admission (
      [&] {
          return context->core_hwm_budget_snapshot ().active_completion_directional_queue_count ()
                 == 0u;
      },
      2s));
    handler.release ();
    ASSERT_TRUE (handler.wait_until_returned (2s));

    // Observe the reply terminal while the Host registration is live.
    const auto terminal_deadline = std::chrono::steady_clock::now () + 2s;
    ASSERT_TRUE (wait_for_admission ([&] { return !observations->snapshot ().empty (); }, 2s));
    ASSERT_TRUE (wait_for_admission (
      [&] {
          return context->core_hwm_budget_snapshot ().outstanding_application_lease_count () == 0u;
      },
      std::chrono::duration_cast<std::chrono::milliseconds> (terminal_deadline
                                                             - std::chrono::steady_clock::now ())));
    zlink::framework::test::acknowledge_delivery (terminal_deadline);
    {
        const auto errors = observations->snapshot ();
        ASSERT_EQ (1u, errors.size ());
        EXPECT_EQ (zlink::framework::dispatch_error_surface_t::channel, errors.front ().surface);
        EXPECT_EQ (zlink::framework::dispatch_message_kind_t::response,
                   errors.front ().message_kind);
        EXPECT_EQ (zlink::framework::dispatch_error_reason_t::unexpected_reply,
                   errors.front ().reason);
        EXPECT_EQ (zlink::framework::dispatch_error_action_t::drop, errors.front ().action);
        EXPECT_TRUE (errors.front ().exception);
        EXPECT_TRUE (errors.front ().error_type && !errors.front ().error_type->empty ());
        EXPECT_TRUE (errors.front ().error_message && !errors.front ().error_message->empty ());
    }

    EXPECT_EQ (0u, context->core_hwm_budget_snapshot ().outstanding_application_lease_count ());
    host.stop ();

    // Discard the reply waiter at scope exit; this test observes lease release.
    (void) pending_request;
}

class ChannelMessageFlow : public ::testing::TestWithParam<bool>
{
};

TEST_P (ChannelMessageFlow, ClientServerRequestAndSendRecordAllReceiverStages)
{
    const bool request = GetParam ();
    auto context = std::make_shared<zlink::context_t> ();
    context->options ().auto_hwm_enabled (false);

    const std::string endpoint = unique_admission_endpoint ();
    const auto server_rid = zlink::routing_id_t::from ("framework-channel-reply-server");
    const auto source_rid = zlink::routing_id_t::from ("framework-channel-reply-source");

    auto observations = std::make_shared<
      zlink::framework::test::telemetry_observations_t<zlink::framework::message_flow_event_t>> ();
    zlink::framework::dispatch_options_t options;
    options.message_flow (zlink::framework::message_flow_log_mode_t::normal);
    zlink::framework::detail::dispatch_options_access_t::set_observer_for_tests (
      options, [observations] (const auto &event) { observations->record (event); });
    zlink::framework::zlink_builder_t builder = zlink::framework::test::runtime_failure_builder ();
    zlink::framework::detail::apply_dispatch_options (builder, options);
    builder.channel ("reply-admission")
      .enable_server ()
      .set_routing_id (server_rid)
      .bind (endpoint);
    auto runtime = zlink::framework::detail::channel_runtime_t::from (builder.message_bus ());
    runtime.bind_core_context (context);

    zlink::framework::serializer_registry_t serializers;
    serializers.add<reply_admission_request_t> (
      [] (const reply_admission_request_t &request) {
          return zlink::framework::encoded_payload_t::from_string (std::to_string (request.value));
      },
      [] (const zlink::framework::encoded_payload_t &payload) {
          return reply_admission_request_t{std::stoi (payload.to_string ())};
      },
      "application/json");
    serializers.add<admission_reply_t> (
      [] (const admission_reply_t &reply) {
          return zlink::framework::encoded_payload_t::from_string (std::to_string (reply.value));
      },
      [] (const zlink::framework::encoded_payload_t &payload) {
          return admission_reply_t{std::stoi (payload.to_string ())};
      },
      "application/x-zlink-test-channel-reply");
    runtime.bind_serializers (serializers);

    zlink::framework::service_collection_t services;
    services.add_singleton<blocking_request_state_t> ();
    auto provider = services.build_provider ();
    auto &handler = provider.get_required<blocking_request_state_t> ();
    zlink::framework::handler_registry_t handlers;
    if (request)
        handlers
          .on_request<blocking_request_handler_t, reply_admission_request_t, admission_reply_t> (
            "reply-admission", "request", &blocking_request_handler_t::handle,
            {.packet_name = reply_admission_request_t::packet_name});

    if (!request)
        handlers.on_send<blocking_request_handler_t, reply_admission_request_t> (
          "reply-admission", "request", &blocking_request_handler_t::handle_send,
          {.packet_name = reply_admission_request_t::packet_name});

    zlink::framework::runtime::channel_host_service_t host (
      std::make_shared<zlink::framework::runtime::runtime_failure_collector_t> (),
      builder.message_bus (), runtime.channel_snapshots (), handlers, serializers, {});
    host.start (provider);

    zlink::router_socket_t source (*context);
    runtime_cleanup_t cleanup (handler, host, source);
    zlink::framework::test::completion_poller_driver_t completion_owner (source);
    source.set_routing_id (source_rid);
    auto source_monitor = source.monitor_open (zlink::monitor_event::connection_ready
                                               | zlink::monitor_event::disconnected);
    source.connect (endpoint);
    ASSERT_TRUE (
      wait_for_admission_event (source_monitor, zlink::monitor_event::connection_ready, 2s));

    zlink::framework::runtime::messaging::envelope_header_t header;
    header.kind = request ? zlink::framework::runtime::messaging::message_kind_t::request
                          : zlink::framework::runtime::messaging::message_kind_t::command;
    header.flow_id = "01890a5d-ac96-774b-bcce-b302099a8057";
    header.flow_origin = zlink::framework::flow_origin_t::application;
    header.channel_name = "reply-admission";
    header.message_name = reply_admission_request_t::packet_name;
    header.topic = "request";
    header.correlation_id = "reply-admission-correlation";
    auto request_parts = zlink::framework::runtime::messaging::envelope_codec_t{}.encode_parts (
      header, reply_admission_request_t{41}, serializers);
    auto record = zlink::framework::runtime::protocol::encode_record_parts (
      zlink::framework::runtime::protocol::record_kind_t::channel, request_parts.items ());
    if (request) {
        (void) source.request (server_rid).message (record).timeout (5s).async ();
    } else {
        std::move (source.send (server_rid).message (record)).submit ();
    }

    ASSERT_TRUE (handler.wait_until_entered (2s));
    zlink::framework::test::acknowledge_delivery (std::chrono::steady_clock::now () + 2s);
    using phase_t = zlink::framework::message_flow_outcome_t;
    {
        const auto events = observations->snapshot ();
        ASSERT_EQ (3u, events.size ());
        EXPECT_EQ (phase_t::received, events[0].outcome);
        EXPECT_EQ (phase_t::admitted, events[1].outcome);
        EXPECT_EQ (phase_t::dispatched, events[2].outcome);
    }
    handler.release ();
    ASSERT_TRUE (wait_for_admission ([&] { return observations->snapshot ().size () == 4; }, 2s));
    zlink::framework::test::acknowledge_delivery (std::chrono::steady_clock::now () + 2s);
    const auto events = observations->snapshot ();
    EXPECT_EQ (request ? phase_t::replied : phase_t::completed, events.back ().outcome);
    for (const auto &event : events) {
        EXPECT_EQ (header.flow_id, event.flow_id);
        EXPECT_EQ (header.correlation_id, event.correlation_id);
    }
}


INSTANTIATE_TEST_SUITE_P (Modes, ChannelMessageFlow, ::testing::Values (false, true));

} // namespace
