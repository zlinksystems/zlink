/* SPDX-License-Identifier: Elastic-2.0 */
#include "../support/runtime_failure_fixture.hpp"
#include <zlink/json.hpp>

#include <zlink/framework.hpp>

#include "test_completion_poller_driver.hpp"

#include "runtime/channels/channel_host_service.hpp"
#include "runtime/channels/channel_runtime.hpp"
#include "runtime/channels/channel_socket_options.hpp"
#include "runtime/messaging/envelope_codec.hpp"
#include "runtime/protocol/record_envelope.hpp"

#include <zlink/Contracts/Core/context.hpp>
#include <zlink/Contracts/Core/routing_id.hpp>
#include <zlink/Contracts/Eventing/events.hpp>
#include <zlink/Contracts/Eventing/monitor.hpp>
#include <zlink/Contracts/Eventing/poll_event.hpp>
#include <zlink/Contracts/Eventing/poller.hpp>
#include <zlink/Contracts/Messaging/message.hpp>
#include <zlink/Contracts/Messaging/operation_contracts.hpp>
#include <zlink/Contracts/Sockets/message_socket_contracts.hpp>
#include <zlink/Contracts/Sockets/routed_socket_contracts.hpp>

#include <gtest/gtest.h>

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <mutex>
#include <sstream>
#include <string>
#include <thread>
#include <vector>

namespace
{
using namespace std::chrono_literals;

struct shutdown_request_t
{
    static constexpr const char *packet_name = "channel.shutdown.reply.timeout.request";
    int value = 0;
};
} // namespace

template <> struct zlink::json::dto_traits<shutdown_request_t>
{
    static constexpr auto fields =
      std::tuple{zlink::json::field ("value", &shutdown_request_t::value)};
};

namespace
{
struct shutdown_reply_t
{
    int value = 0;
};
} // namespace

template <> struct zlink::json::dto_traits<shutdown_reply_t>
{
    static constexpr auto fields =
      std::tuple{zlink::json::field ("value", &shutdown_reply_t::value)};
};

namespace
{
struct held_request_state_t
{
    bool wait_until_entered (std::size_t count, std::chrono::milliseconds timeout)
    {
        std::unique_lock lock (mutex);
        return changed.wait_for (lock, timeout, [this, count] { return entered >= count; });
    }

    void release ()
    {
        std::lock_guard lock (mutex);
        released = true;
        changed.notify_all ();
    }

    std::mutex mutex;
    std::condition_variable changed;
    std::size_t entered = 0;
    bool released = false;
};

class held_request_handler_t
{
  public:
    explicit held_request_handler_t (held_request_state_t &state) : _state (state) {}

    shutdown_reply_t handle (const shutdown_request_t &request)
    {
        std::unique_lock lock (_state.mutex);
        ++_state.entered;
        _state.changed.notify_all ();
        _state.changed.wait (lock, [this] { return _state.released; });
        return {request.value + 1};
    }

  private:
    held_request_state_t &_state;
};

std::string unique_shutdown_endpoint ()
{
    static std::atomic<unsigned> counter{0};
    std::ostringstream value;
    value << "inproc://framework-channel-shutdown-reply-timeout-"
          << counter.fetch_add (1, std::memory_order_relaxed);
    return value.str ();
}

bool wait_for_shutdown_event (zlink::socket_monitor_t &monitor,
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
bool wait_for_shutdown (Predicate predicate, std::chrono::milliseconds timeout)
{
    const auto deadline = std::chrono::steady_clock::now () + timeout;
    while (std::chrono::steady_clock::now () < deadline) {
        if (predicate ())
            return true;
        std::this_thread::sleep_for (5ms);
    }
    return predicate ();
}

zlink::framework::task_t<std::vector<zlink::message_t>>
await_reply_parts (zlink::async_result_t<std::vector<zlink::message_t>> pending)
{
    co_return co_await std::move (pending);
}

zlink::framework::serializer_registry_t make_serializers ()
{
    zlink::framework::serializer_registry_t serializers;
    serializers.add<shutdown_request_t> (
      [] (const shutdown_request_t &request) {
          return zlink::framework::encoded_payload_t::from_string (std::to_string (request.value));
      },
      [] (const zlink::framework::encoded_payload_t &payload) {
          return shutdown_request_t{std::stoi (payload.to_string ())};
      },
      "application/json");
    serializers.add<shutdown_reply_t> (
      [] (const shutdown_reply_t &reply) {
          return zlink::framework::encoded_payload_t::from_string (std::to_string (reply.value));
      },
      [] (const zlink::framework::encoded_payload_t &payload) {
          return shutdown_reply_t{std::stoi (payload.to_string ())};
      },
      "application/x-zlink-test-channel-shutdown-reply");
    return serializers;
}

zlink::framework::runtime::messaging::message_parts_t
encode_request (const zlink::framework::serializer_registry_t &serializers,
                const std::string &channel_name,
                int value,
                const std::string &correlation_id)
{
    zlink::framework::runtime::messaging::envelope_header_t header;
    header.kind = zlink::framework::runtime::messaging::message_kind_t::request;
    header.channel_name = channel_name;
    header.message_name = shutdown_request_t::packet_name;
    header.topic = "request";
    header.correlation_id = correlation_id;
    return zlink::framework::runtime::messaging::envelope_codec_t{}.encode_parts (
      header, shutdown_request_t{value}, serializers);
}

class host_cleanup_t
{
  public:
    host_cleanup_t (held_request_state_t &state,
                    zlink::framework::runtime::channel_host_service_t &host) :
        _state (&state), _host (&host)
    {
    }

    ~host_cleanup_t ()
    {
        _state->release ();
        _host->stop ();
    }

  private:
    held_request_state_t *_state;
    zlink::framework::runtime::channel_host_service_t *_host;
};

// Contract/unit test: lower_client_server_send_timeout computes
// min(current, max(0ms, remaining)), handles infinite (-1ms), never raises,
// and clamps non-positive values to 0ms.
TEST (ChannelShutdownReplyTimeout, LowersSendTimeoutMonotonicallyAndClampsNonPositive)
{
    zlink::context_t context;
    zlink::router_socket_t router (context);

    router.options ().send_timeout (1000ms);
    zlink::framework::detail::lower_client_server_send_timeout (router, 200ms);
    EXPECT_EQ (200ms, router.options ().send_timeout ());

    // Never raises an already lower timeout.
    zlink::framework::detail::lower_client_server_send_timeout (router, 500ms);
    EXPECT_EQ (200ms, router.options ().send_timeout ());

    // Infinite (-1ms) is lowered to the remaining timeout.
    router.options ().send_timeout (-1ms);
    zlink::framework::detail::lower_client_server_send_timeout (router, 250ms);
    EXPECT_EQ (250ms, router.options ().send_timeout ());

    // Infinite (-1ms) with negative remaining clamps to 0ms.
    router.options ().send_timeout (-1ms);
    zlink::framework::detail::lower_client_server_send_timeout (router, -50ms);
    EXPECT_EQ (0ms, router.options ().send_timeout ());

    // Positive timeout with 0ms clamps to 0ms.
    router.options ().send_timeout (250ms);
    zlink::framework::detail::lower_client_server_send_timeout (router, 0ms);
    EXPECT_EQ (0ms, router.options ().send_timeout ());

    // Already 0ms is never raised.
    zlink::framework::detail::lower_client_server_send_timeout (router, 300ms);
    EXPECT_EQ (0ms, router.options ().send_timeout ());

    // Positive timeout with negative remaining clamps to 0ms.
    router.options ().send_timeout (150ms);
    zlink::framework::detail::lower_client_server_send_timeout (router, -10ms);
    EXPECT_EQ (0ms, router.options ().send_timeout ());
}

// Contract/integration test: draining with a positive deadline still delivers
// replies to a live DEALER client, and force-stop/stop transitions cleanly.
TEST (ChannelShutdownReplyTimeout, DrainWithPositiveDeadlineDeliversLiveClientReply)
{
    auto context = std::make_shared<zlink::context_t> ();
    context->options ().auto_hwm_enabled (false);

    const std::string endpoint = unique_shutdown_endpoint ();
    const std::string channel_name = "shutdown-reply-live";
    const auto server_rid = zlink::routing_id_t::from ("framework-shutdown-reply-live-server");

    auto builder = zlink::framework::test::runtime_failure_builder ();
    builder.channel (channel_name).enable_server ().set_routing_id (server_rid).bind (endpoint);
    auto runtime = zlink::framework::detail::channel_runtime_t::from (builder.message_bus ());
    runtime.bind_core_context (context);

    auto serializers = make_serializers ();
    runtime.bind_serializers (serializers);

    zlink::framework::service_collection_t services;
    services.add_singleton<held_request_state_t> ();
    auto provider = services.build_provider ();
    auto &state = provider.get_required<held_request_state_t> ();
    zlink::framework::handler_registry_t handlers;
    handlers.on_request<held_request_handler_t, shutdown_request_t, shutdown_reply_t> (
      channel_name, "request", &held_request_handler_t::handle,
      {.packet_name = shutdown_request_t::packet_name});

    zlink::framework::runtime::channel_host_service_t host (
      std::make_shared<zlink::framework::runtime::runtime_failure_collector_t> (),
      builder.message_bus (), runtime.channel_snapshots (), handlers, serializers, {});
    host.start (provider);
    host_cleanup_t cleanup (state, host);

    zlink::dealer_socket_t client (*context);
    client.options ().linger (0ms);
    zlink::framework::test::completion_poller_driver_t completions (client);
    auto monitor = client.monitor_open (zlink::monitor_event::connection_ready);
    client.connect (endpoint);
    ASSERT_TRUE (wait_for_shutdown_event (monitor, zlink::monitor_event::connection_ready, 2s));

    auto parts = encode_request (serializers, channel_name, 41, "live-drain-reply");
    auto record = zlink::framework::runtime::protocol::encode_record_parts (
      zlink::framework::runtime::protocol::record_kind_t::channel, parts.items ());
    auto pending = client.request ().message (record).timeout (5s).async ().reply;

    ASSERT_TRUE (state.wait_until_entered (1, 2s));

    const auto drain_deadline = std::chrono::steady_clock::now () + 2s;
    host.begin_drain (drain_deadline);
    host.seal_application_dispatch ();
    state.release ();

    const auto response = await_reply_parts (std::move (pending)).result ();
    ASSERT_TRUE (response && response.value ().size () == 1);
    const auto record_view = zlink::framework::runtime::protocol::decode_record (
      response.value (), zlink::framework::runtime::protocol::record_kind_t::channel);
    const auto reply_header =
      zlink::framework::runtime::messaging::envelope_codec_t{}.decode_header (record_view.head,
                                                                              false);
    ASSERT_TRUE (reply_header);
    EXPECT_EQ (zlink::framework::runtime::messaging::message_kind_t::response,
               reply_header.value ().kind);
    EXPECT_EQ ("42", std::string (reinterpret_cast<const char *> (record_view.payload.data ()),
                                  record_view.payload.size ()));

    EXPECT_TRUE (host.wait_for_accepted_callbacks_until (drain_deadline));
    host.request_stop ();
    host.stop ();
}

// Deterministic regression test for #56: when a DEALER client sends 16
// requests that are held by the handler, disconnects first, and the server
// shuts down with a short drain deadline (200ms), shutdown must finish well
// within 2200ms (before the fix, default SNDTIMEO=1000ms blocks per reply).
TEST (ChannelShutdownReplyTimeout, DisconnectedClientHeldRequestsShutdownWithinShortDeadline)
{
    constexpr std::size_t request_count = 16;

    auto context = std::make_shared<zlink::context_t> ();
    context->options ().auto_hwm_enabled (false);

    const std::string endpoint = unique_shutdown_endpoint ();
    const std::string channel_name = "shutdown-reply-disconnected";
    const auto server_rid = zlink::routing_id_t::from ("framework-shutdown-reply-disc-server");

    auto builder = zlink::framework::test::runtime_failure_builder ();
    builder.channel (channel_name).enable_server ().set_routing_id (server_rid).bind (endpoint);
    auto runtime = zlink::framework::detail::channel_runtime_t::from (builder.message_bus ());
    runtime.bind_core_context (context);

    auto serializers = make_serializers ();
    runtime.bind_serializers (serializers);

    zlink::framework::service_collection_t services;
    services.add_singleton<held_request_state_t> ();
    auto provider = services.build_provider ();
    auto &state = provider.get_required<held_request_state_t> ();
    zlink::framework::handler_registry_t handlers;
    handlers.on_request<held_request_handler_t, shutdown_request_t, shutdown_reply_t> (
      channel_name, "request", &held_request_handler_t::handle,
      {.packet_name = shutdown_request_t::packet_name});

    zlink::framework::runtime::channel_host_service_t host (
      std::make_shared<zlink::framework::runtime::runtime_failure_collector_t> (),
      builder.message_bus (), runtime.channel_snapshots (), handlers, serializers, {});
    host.start (provider);
    host_cleanup_t cleanup (state, host);

    {
        zlink::dealer_socket_t client (*context);
        client.options ().linger (0ms);
        zlink::framework::test::completion_poller_driver_t completions (client);
        auto monitor = client.monitor_open (zlink::monitor_event::connection_ready);
        client.connect (endpoint);
        ASSERT_TRUE (wait_for_shutdown_event (monitor, zlink::monitor_event::connection_ready, 2s));

        std::vector<zlink::async_result_t<std::vector<zlink::message_t>>> pending;
        pending.reserve (request_count);
        for (std::size_t index = 0; index < request_count; ++index) {
            auto parts = encode_request (serializers, channel_name, static_cast<int> (index),
                                         "disc-reply-" + std::to_string (index));
            auto record = zlink::framework::runtime::protocol::encode_record_parts (
              zlink::framework::runtime::protocol::record_kind_t::channel, parts.items ());
            pending.push_back (client.request ().message (record).timeout (5s).async ().reply);
        }

        // Ensure at least one request has entered the held handler before
        // closing the client (do not wait for all 16 because worker count may
        // be smaller than request_count on CI runners).
        ASSERT_TRUE (state.wait_until_entered (1, 2s));

        // Let pending, monitor, completions, and client tear down in reverse
        // declaration order so the poller driver stops before client closes.
        (void) pending;
    }

    ASSERT_TRUE (wait_for_shutdown (
      [&] {
          return context->core_hwm_budget_snapshot ().active_completion_directional_queue_count ()
                 == 0u;
      },
      2s));

    const auto started_at = std::chrono::steady_clock::now ();
    const auto drain_deadline = started_at + 200ms;
    host.begin_drain (drain_deadline);
    host.seal_application_dispatch ();
    state.release ();
    (void) host.wait_for_accepted_callbacks_until (drain_deadline);
    host.stop ();
    const auto elapsed = std::chrono::steady_clock::now () - started_at;

    EXPECT_LT (elapsed, 2200ms)
      << "Shutdown elapsed "
      << std::chrono::duration_cast<std::chrono::milliseconds> (elapsed).count () << "ms";
}

} // namespace
