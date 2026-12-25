/* SPDX-License-Identifier: Elastic-2.0 */

#include "runtime/protocol/record_envelope.hpp"
#include "runtime/utils/available_processor_count.hpp"
#include "../support/application_job_queue_configurations.hpp"
#include "../support/location_runtime_mesh_host_test_access.hpp"
#include "../support/runtime_failure_fixture.hpp"
#include "../support/service_control_fixture.hpp"
#include "test_completion_poller_driver.hpp"
#include "test_runtime_options_owner_pause.hpp"
#include "runtime/channels/channel_host_service.hpp"
#include "runtime/channels/channel_host_service_test_access.hpp"
#include "runtime/channels/channel_runtime.hpp"
#include "runtime/client_server/client_server_location_runtime.hpp"
#include "runtime/diagnostics/listener_status_registry.hpp"
#include "runtime/dispatch/application_job_queue.hpp"
#include "runtime/locations/in_memory_location_store.hpp"
#include "runtime/locations/location_runtime.hpp"
#include "runtime/protocol/service_wire_codec.hpp"
#include "runtime/spots/spot_runtime.hpp"
#include <zlink/framework.hpp>
#include <zlink/Contracts/Core/context.hpp>
#include <zlink/Contracts/Messaging/operation_contracts.hpp>
#include <zlink/Contracts/Sockets/routed_socket_contracts.hpp>
#include <zlink.h>
#include <gtest/gtest.h>
#include <algorithm>
#include <atomic>
#include <zlink/Contracts/Eventing/monitor.hpp>
#include <zlink/Contracts/Eventing/events.hpp>
#include <condition_variable>
#include <cstring>
#include <mutex>
#include <iostream>
#include <sstream>
#include <vector>
#include <future>

namespace
{
namespace fw = zlink::framework;
using namespace std::chrono_literals;
std::mutex observed_mutex;
std::condition_variable observed_changed;
void *source_poller = nullptr;
void *source_monitor = nullptr;
void *source_router = nullptr;
struct wait_observation_t
{
    long timeout;
    std::chrono::steady_clock::time_point started;
    std::optional<std::chrono::steady_clock::time_point> finished;
    int result = 0;
    std::vector<zlink_poller_event_t> events;
};
std::vector<wait_observation_t> observations;
std::vector<std::pair<std::chrono::steady_clock::time_point, std::uint64_t>> monitor_events;

bool is_send_progress (const zlink_poller_event_t &event, void *router)
{
    const auto progress = ZLINK_POLLOUT | ZLINK_POLLCOMPLETION;
    return event.source_kind == ZLINK_POLLER_SOURCE_SOCKET && event.socket == router
           && (event.events & progress) != 0 && (event.events & ~progress) == 0;
}

std::string describe_wait (const wait_observation_t &wait)
{
    std::ostringstream text;
    text << "timeout=" << wait.timeout << " result=" << wait.result;
    if (wait.finished)
        text << " elapsed_us="
             << std::chrono::duration_cast<std::chrono::microseconds> (*wait.finished
                                                                       - wait.started)
                  .count ();
    else
        text << " pending";
    for (const auto &event : wait.events)
        text << " [kind=" << static_cast<int> (event.source_kind) << " socket=" << event.socket
             << " monitor=" << (event.socket == source_monitor)
             << " router=" << (event.socket == source_router) << " flags=" << event.events << ']';
    return text.str ();
}
bool server_ready = false;
std::size_t server_ready_wait_count = 0;
std::vector<long> waits;
std::vector<std::uint32_t> weights;
std::size_t weight_wait_count = 0;

// Changes of the source poller's interest in the ROUTER: how many turned POLLIN off, and how many
// failed because the test asked for it.
enum class failed_change_t
{
    none,
    disable,
    enable
};
failed_change_t failed_change = failed_change_t::none;
std::size_t disabled_changes = 0;
std::size_t failed_changes = 0;
std::size_t diagnostics = 0;

void reset_observation ()
{
    std::lock_guard lock (observed_mutex);
    source_poller = nullptr;
    source_monitor = nullptr;
    source_router = nullptr;
    observations.clear ();
    monitor_events.clear ();
    server_ready = false;
    waits.clear ();
    weights.clear ();
    failed_change = failed_change_t::none;
    disabled_changes = 0;
    failed_changes = 0;
    diagnostics = 0;
}

void fail_next_change (failed_change_t change)
{
    std::lock_guard lock (observed_mutex);
    failed_change = change;
}

void count_diagnostics (const fw::detail::channel_runtime_t &runtime)
{
    runtime.runtime_failures ()->bind_runtime_reporter ([] (std::exception_ptr) {
        std::lock_guard lock (observed_mutex);
        ++diagnostics;
        observed_changed.notify_all ();
    });
}

bool observe_until (const std::function<bool ()> &ready)
{
    std::unique_lock lock (observed_mutex);
    return observed_changed.wait_for (lock, 2s, ready);
}

struct manual_source_t
{
    fw::zlink_builder_t builder = fw::test::runtime_failure_builder ();
    std::shared_ptr<zlink::context_t> context = std::make_shared<zlink::context_t> ();
    fw::serializer_registry_t serializers;
    fw::handler_registry_t handlers;
    fw::service_collection_t services;
    fw::service_provider_t provider = services.build_provider ();
    std::unique_ptr<fw::runtime::channel_host_service_t> host;
    std::string endpoint;
    explicit manual_source_t (std::shared_ptr<fw::runtime::application_job_queue_t> jobs = {},
                              std::function<void (manual_source_t &)> configure = {})
    {
        static std::atomic_uint64_t sequence{0};
        endpoint = "inproc://manual-ingress-wait-" + std::to_string (++sequence);
        reset_observation ();
        builder.channel ("manual-wait")
          .enable_server ()
          .set_routing_id (zlink::routing_id_t::from ("manual-wait-server"))
          .bind (endpoint);
        auto runtime = fw::detail::channel_runtime_t::from (builder.message_bus ());
        runtime.bind_core_context (context);
        if (configure)
            configure (*this);
        host = std::make_unique<fw::runtime::channel_host_service_t> (
          std::make_shared<fw::runtime::runtime_failure_collector_t> (), builder.message_bus (),
          runtime.channel_snapshots (), handlers, serializers, std::map<std::string, std::string>{},
          std::move (jobs));
        host->start (provider);
    }
    ~manual_source_t () { host->stop (); }
};

fw::task_t<std::vector<zlink::message_t>>
await_reply (zlink::async_result_t<std::vector<zlink::message_t>> reply)
{
    co_return co_await std::move (reply);
}
}

extern "C" zlink_config_result_t __real_zlink_poller_add (void *, void *, void *, short);
extern "C" zlink_config_result_t
__wrap_zlink_poller_add (void *poller, void *socket, void *user, short events)
{
    const auto result = __real_zlink_poller_add (poller, socket, user, events);
    if (result == ZLINK_CONFIG_OK && (events & ZLINK_POLLIN)) {
        std::lock_guard lock (observed_mutex);
        if (!source_poller) {
            source_poller = poller;
            source_monitor = socket;
        }
    }
    if (result == ZLINK_CONFIG_OK && (events & ZLINK_POLLCOMPLETION)) {
        std::lock_guard lock (observed_mutex);
        if (poller == source_poller)
            source_router = socket;
    }
    return result;
}
extern "C" zlink_config_result_t __real_zlink_poller_modify (void *, void *, short);
extern "C" zlink_config_result_t
__wrap_zlink_poller_modify (void *poller, void *socket, short events)
{
    const bool enables = (events & ZLINK_POLLIN) != 0;
    {
        std::lock_guard lock (observed_mutex);
        if (poller == source_poller
            && failed_change == (enables ? failed_change_t::enable : failed_change_t::disable)) {
            ++failed_changes;
            observed_changed.notify_all ();
            return ZLINK_CONFIG_INVALID_STATE;
        }
    }
    const auto result = __real_zlink_poller_modify (poller, socket, events);
    std::lock_guard lock (observed_mutex);
    if (result == ZLINK_CONFIG_OK && poller == source_poller && !enables) {
        ++disabled_changes;
        observed_changed.notify_all ();
    }
    return result;
}
extern "C" zlink_recv_result_t
__real_zlink_socket_monitor_recv (void *, zlink_socket_monitor_event_t *, zlink_recv_flags_t);
extern "C" zlink_recv_result_t __wrap_zlink_socket_monitor_recv (
  void *monitor, zlink_socket_monitor_event_t *event, zlink_recv_flags_t flags)
{
    const auto result = __real_zlink_socket_monitor_recv (monitor, event, flags);
    if (result == ZLINK_RECV_OK) {
        std::lock_guard lock (observed_mutex);
        if (monitor == source_monitor) {
            monitor_events.emplace_back (std::chrono::steady_clock::now (), event->event);
            if (event->event
                == static_cast<std::uint64_t> (zlink::monitor_event::connection_ready)) {
                server_ready = true;
                server_ready_wait_count = waits.size ();
                observed_changed.notify_all ();
            }
        }
    }
    return result;
}
extern "C" int
__real_zlink_poller_wait (void *, zlink_poller_event_t *, int, long, zlink_config_result_t *);
extern "C" int __wrap_zlink_poller_wait (void *poller,
                                         zlink_poller_event_t *events,
                                         int capacity,
                                         long timeout,
                                         zlink_config_result_t *error)
{
    std::optional<std::size_t> observation;
    {
        std::lock_guard lock (observed_mutex);
        if (poller == source_poller && timeout != 0) {
            waits.push_back (timeout);
            observation = observations.size ();
            observations.push_back ({timeout, std::chrono::steady_clock::now (), {}, 0, {}});
            observed_changed.notify_all ();
        }
    }
    const auto result = __real_zlink_poller_wait (poller, events, capacity, timeout, error);
    if (observation) {
        const auto finished = std::chrono::steady_clock::now ();
        std::lock_guard lock (observed_mutex);
        auto &wait = observations[*observation];
        wait.finished = finished;
        wait.result = result;
        if (result > 0)
            wait.events.assign (events, events + std::min (result, capacity));
        observed_changed.notify_all ();
    }
    return result;
}
extern "C" zlink_config_result_t
__real_zlink_set_router_option (void *, zlink_router_option_t, const void *, size_t);
extern "C" zlink_config_result_t __wrap_zlink_set_router_option (void *socket,
                                                                 zlink_router_option_t option,
                                                                 const void *value,
                                                                 size_t size)
{
    const auto result = __real_zlink_set_router_option (socket, option, value, size);
    if (result == ZLINK_CONFIG_OK && option == ZLINK_ROUTER_OPT_WEIGHT
        && size == sizeof (std::uint32_t)) {
        std::uint32_t weight;
        std::memcpy (&weight, value, sizeof (weight));
        std::lock_guard lock (observed_mutex);
        weights.push_back (weight);
        weight_wait_count = waits.size ();
        observed_changed.notify_all ();
    }
    return result;
}

TEST (ManualIngressWait, IdleSourceWaitsForNotificationAndAppliesWeightWithoutInput)
{
    manual_source_t source;
    ASSERT_TRUE (observe_until ([] { return waits.size () >= 2; }));
    auto runtime = fw::detail::channel_runtime_t::from (source.builder.message_bus ());
    runtime.set_server_weight ("manual-wait", 37);
    ASSERT_TRUE (observe_until (
      [] { return std::find (weights.begin (), weights.end (), 37u) != weights.end (); }))
      << "a weight change did not wake the source without socket input";
    ASSERT_TRUE (observe_until ([] { return waits.size () > weight_wait_count; }));
    {
        std::unique_lock lock (observed_mutex);
        EXPECT_EQ (-1, waits.back ()) << "idle ingress still has a periodic poll deadline";
        const auto before = waits.size ();
        EXPECT_FALSE (
          observed_changed.wait_for (lock, 200ms, [&] { return waits.size () > before; }))
          << "idle source woke without a deadline, input or notification";
    }
    const auto stopping = std::chrono::steady_clock::now ();
    source.host->stop ();
    EXPECT_LT (std::chrono::steady_clock::now () - stopping, 2s);
}

// Deleted AdmittedPeerArmsExistingLivenessDeadline per 05-transport-liveness.ko.md §3.1:
// ClientServer no longer runs Framework 5s/15s liveness probes or timers; idle ingress
// waits indefinitely (-1) and relies on Core TCP keepalive + maxrt.
// Updated OnlyAdmittedPeerReceivesDescriptorUpdates per 03-client-server-channel.ko.md §4.2
// and 06-wire-protocol.ko.md ("ClientServer 방향"): weight updates propagate via
// ZLINK_ROUTER_OPT_WEIGHT with zero kind=0x01 control frames on the wire.
TEST (ManualIngressWait, ServerWeightUpdatesPropagateViaCoreOptionWithoutControlFrames)
{
    manual_source_t source;
    ASSERT_TRUE (observe_until ([] { return waits.size () >= 2; }));
    zlink::dealer_socket_t client (*source.context);
    client.set_routing_id (zlink::routing_id_t::from ("manual-update-client"));
    {
        fw::test::completion_poller_driver_t completions (client);
        auto monitor = client.monitor_open (zlink::monitor_event::connection_ready
                                            | zlink::monitor_event::peer_weight_changed);
        zlink::poller_t monitor_poller;
        monitor_poller.add (monitor, zlink::poll_event_flag_t::pollin, 1);
        client.connect (source.endpoint);
        zlink::poll_event_t connected;
        ASSERT_EQ (1u, monitor_poller.wait (&connected, 1, 2s));
        const auto event = monitor.recv (zlink::recv_flags_t::dontwait);
        ASSERT_TRUE (event);
        ASSERT_EQ (zlink::monitor_event::connection_ready, event->event);
        ASSERT_TRUE (
          observe_until ([] { return server_ready && waits.size () > server_ready_wait_count; }));
        auto runtime = fw::detail::channel_runtime_t::from (source.builder.message_bus ());
        runtime.set_server_weight ("manual-wait", 37);
        ASSERT_TRUE (observe_until ([] {
            return std::find (weights.begin (), weights.end (), 37u) != weights.end ()
                   && waits.size () > weight_wait_count;
        }));
        runtime.set_server_weight ("manual-wait", 38);
        ASSERT_TRUE (observe_until ([] {
            return std::find (weights.begin (), weights.end (), 38u) != weights.end ()
                   && waits.size () > weight_wait_count;
        }));
        // Verify Core delivers peer_weight_changed(38) to the DEALER monitor.
        bool saw_weight_38 = false;
        const auto deadline = std::chrono::steady_clock::now () + 2s;
        while (!saw_weight_38 && std::chrono::steady_clock::now () < deadline) {
            zlink::poll_event_t pe;
            if (monitor_poller.wait (&pe, 1, 50ms) != 1)
                continue;
            while (const auto ev = monitor.recv (zlink::recv_flags_t::dontwait)) {
                if (ev->event == zlink::monitor_event::peer_weight_changed && ev->value == 38u)
                    saw_weight_38 = true;
            }
        }
        EXPECT_TRUE (saw_weight_38) << "DEALER did not receive Core peer_weight_changed(38)";
        // Zero Framework control frames (kind=0x01) are sent on the wire.
        client.options ().recv_timeout (200ms);
        zlink::received_t received;
        EXPECT_EQ (static_cast<int> (zlink::recv_result_t::no_data), client.recv (received))
          << "ClientServer server must not send Framework control frames on weight updates";
        received.close ();
    }
    source.host->stop ();
    client.close ();
}

TEST (ManualIngressWait, ManagementWakeDoesNotReserveApplicationSupply)
{
    fw::runtime::application_job_queue_configuration_t configuration;
    configuration.effective_max_queued_application_jobs = 1;
    auto jobs = std::make_shared<fw::runtime::application_job_queue_t> (configuration);
    auto held =
      jobs->try_reserve_supply (fw::runtime::application_job_queue_t::source_kind_t::unpausable);
    ASSERT_TRUE (held);
    ASSERT_EQ (1u, jobs->snapshot ().permits_in_use);
    manual_source_t source (jobs);
    ASSERT_TRUE (observe_until ([] { return waits.size () >= 2; }));
    EXPECT_EQ (0u, jobs->snapshot ().capacity_waiters)
      << "management readiness registered an application supply waiter";
    auto runtime = fw::detail::channel_runtime_t::from (source.builder.message_bus ());
    runtime.set_server_weight ("manual-wait", 37);
    ASSERT_TRUE (observe_until ([] {
        return std::find (weights.begin (), weights.end (), 37u) != weights.end ()
               && waits.size () > weight_wait_count;
    }));
    EXPECT_EQ (0u, jobs->snapshot ().capacity_waiters)
      << "weight notification registered an application supply waiter";
    held.reset ();
    runtime.set_server_weight ("manual-wait", 38);
    ASSERT_TRUE (observe_until ([] {
        return std::find (weights.begin (), weights.end (), 38u) != weights.end ()
               && waits.size () > weight_wait_count;
    }));
    EXPECT_EQ (0u, jobs->snapshot ().permits_in_use)
      << "management-only source retained granted application capacity";
    EXPECT_EQ (0u, jobs->snapshot ().capacity_waiters);
}

TEST (ManualIngressWaitObservation, AcceptsOnlyRouterSendProgress)
{
    int router;
    int other;
    zlink_poller_event_t event{};
    event.source_kind = ZLINK_POLLER_SOURCE_SOCKET;
    event.socket = &router;
    event.events = ZLINK_POLLCOMPLETION;
    EXPECT_TRUE (is_send_progress (event, &router));
    event.events = ZLINK_POLLOUT;
    EXPECT_TRUE (is_send_progress (event, &router));
    event.events |= ZLINK_POLLCOMPLETION;
    EXPECT_TRUE (is_send_progress (event, &router));
    for (const short flags :
         std::vector<short>{0, ZLINK_POLLIN, ZLINK_POLLERR, ZLINK_POLLIN | ZLINK_POLLCOMPLETION}) {
        event.events = flags;
        EXPECT_FALSE (is_send_progress (event, &router));
    }
    event.events = ZLINK_POLLCOMPLETION;
    event.socket = &other;
    EXPECT_FALSE (is_send_progress (event, &router));
    event.socket = &router;
    event.source_kind = ZLINK_POLLER_SOURCE_TIMER;
    EXPECT_FALSE (is_send_progress (event, &router));
    event.source_kind = ZLINK_POLLER_SOURCE_FD;
    EXPECT_FALSE (is_send_progress (event, &router));
}

namespace
{
struct suspended_handler_state_t
{
    fw::task_completion_source_t<void> release;
    std::mutex mutex;
    std::condition_variable changed;
    std::size_t entered = 0;
    std::atomic_size_t scopes_closed{0};
};
struct suspended_handler_t
{
    suspended_handler_state_t &state;
    explicit suspended_handler_t (suspended_handler_state_t &state) : state (state) {}
    ~suspended_handler_t () { ++state.scopes_closed; }
    fw::task_t<void> handle (const std::string &)
    {
        {
            std::lock_guard lock (state.mutex);
            ++state.entered;
            state.changed.notify_all ();
        }
        co_await state.release.task ();
    }
};
}

TEST (ManualIngressWait, SuspendedHandlersReturnWorkersBeforeTerminal)
{
    auto handler = std::make_shared<suspended_handler_state_t> ();
    // Complete on every exit, including fatal assertions, before host destruction.
    struct release_t
    {
        std::shared_ptr<suspended_handler_state_t> handler;
        ~release_t () { handler->release.complete (fw::result_t<void>::success ()); }
    };
    manual_source_t source ({}, [&] (manual_source_t &source) {
        source.services.add_factory<suspended_handler_state_t> (
          [handler] (fw::service_provider_t &) { return handler; },
          fw::service_lifetime_t::singleton);
        source.provider = source.services.build_provider ();
        source.handlers.on_send<suspended_handler_t, std::string> (
          "manual-wait", "", &suspended_handler_t::handle, {.packet_name = "suspend"});
        source.serializers.add<std::string> (
          [] (const std::string &value) { return fw::encoded_payload_t::from_string (value); },
          [] (const fw::encoded_payload_t &value) { return value.to_string (); },
          "application/json");
    });
    release_t release{handler};
    ASSERT_TRUE (observe_until ([] { return waits.size () >= 2; }));
    zlink::router_socket_t client (*source.context);
    fw::test::completion_poller_driver_t completions (client);
    client.set_routing_id (zlink::routing_id_t::from ("manual-worker-client"));
    client.connect (source.endpoint);
    ASSERT_TRUE (observe_until ([] { return server_ready; }));
    const auto workers =
      std::min (8u, std::max (1u, zlink::framework::runtime::available_processor_count ()));
    for (unsigned index = 0; index <= workers; ++index) {
        fw::runtime::messaging::envelope_header_t header;
        header.channel_name = "manual-wait";
        header.kind = fw::runtime::messaging::message_kind_t::command;
        header.message_name = "suspend";
        header.correlation_id = std::to_string (index);
        auto parts = fw::runtime::messaging::envelope_codec_t{}
                       .encode_parts (header, std::string ("payload"), source.serializers)
                       .take_items ();
        auto record = fw::runtime::protocol::encode_record_parts (
          fw::runtime::protocol::record_kind_t::channel, parts);
        client.send (zlink::routing_id_t::from ("manual-wait-server")).message (record).submit ();
    }
    std::unique_lock lock (handler->mutex);
    EXPECT_TRUE (handler->changed.wait_for (lock, 2s, [&] { return handler->entered > workers; }))
      << "handler terminal occupied every application worker; the next record never entered";
    EXPECT_FALSE (handler->release.task ().await_ready ());
    EXPECT_EQ (0u, handler->scopes_closed.load ());
    lock.unlock ();
    handler->release.complete (fw::result_t<void>::success ());
    source.host->stop ();
    EXPECT_EQ (workers + 1, handler->scopes_closed.load ());
}

TEST (ManualIngressWait, PendingStateTaskKeepsTransportPollProgressing)
{
    manual_source_t source;
    ASSERT_TRUE (observe_until ([] { return waits.size () >= 2; }));
    auto runtime = fw::detail::channel_runtime_t::from (source.builder.message_bus ());
    fw::test::runtime_options_owner_pause_t pause (runtime, "manual-wait", 37);
    ASSERT_TRUE (pause.wait_until_entered (2s));
    std::size_t before;
    {
        std::lock_guard lock (observed_mutex);
        before = waits.size ();
    }
    zlink::router_socket_t client (*source.context);
    client.set_routing_id (zlink::routing_id_t::from ("manual-state-blocked-client"));
    client.connect (source.endpoint);
    // A connection monitor event wakes the old poll while a real state-lane
    // turn is held on the state executor. The receive owner must return to the
    // public poller instead of awaiting a configuration or raw-state task.
    EXPECT_TRUE (observe_until ([&] { return waits.size () > before; }))
      << "a pending state-lane task blocked the receive owner before its next transport poll";
    EXPECT_TRUE (pause.still_paused ());
}

namespace
{
using jobs_t = fw::runtime::application_job_queue_t;

// Job memory that one waiting job fills.
struct full_memory_t
{
    std::shared_ptr<jobs_t> jobs = std::make_shared<jobs_t> (fw::test::memory_one_configuration ());
    std::optional<jobs_t::permit_t> held;
    void fill ()
    {
        held = jobs->try_reserve_supply (jobs_t::source_kind_t::pausable);
        ASSERT_TRUE (held);
        held->mark_queued (0);
    }
};

// A Server in the Location Store path: its worker waits on one poller for every Server.
struct store_server_t
{
    fw::zlink_builder_t builder = fw::test::runtime_failure_builder ();
    fw::runtime::in_memory_location_repository_t repository;
    fw::runtime::location_runtime_t locations{repository, {}, "interest-owner"};
    fw::serializer_registry_t serializers;
    fw::handler_registry_t handlers;
    fw::service_provider_t services;
    std::shared_ptr<fw::runtime::listener_status_registry_t> listeners =
      std::make_shared<fw::runtime::listener_status_registry_t> ();
    std::unique_ptr<fw::runtime::client_server::client_server_location_runtime_t> runtime;

    explicit store_server_t (std::shared_ptr<jobs_t> jobs)
    {
        reset_observation ();
        auto channels = fw::detail::channel_runtime_t::from (builder.message_bus ());
        channels.bind_core_context (std::make_shared<zlink::context_t> ());
        count_diagnostics (channels);
        fw::channel_snapshot_t channel;
        channel.name = "store-wait";
        channel.server.enabled = true;
        channel.server.bind_endpoints = {"tcp://127.0.0.1:0"};
        locations.start (zlink::routing_id_t::from ("interest-node"));
        runtime = std::make_unique<fw::runtime::client_server::client_server_location_runtime_t> (
          builder.message_bus (), std::vector{channel}, &locations, &repository, &repository,
          services, serializers, handlers, [] { return fw::framework_runtime_state_t::serving; },
          std::map<std::string, std::string>{}, listeners, std::move (jobs));
        runtime->start ();
    }
    ~store_server_t ()
    {
        runtime->stop ();
        locations.stop ();
    }
    auto listener () const
    {
        return listeners->find (fw::listener_kind_t::client_server, "store-wait");
    }
    bool closed () const
    {
        const auto until = std::chrono::steady_clock::now () + 5s;
        while (listener () && std::chrono::steady_clock::now () < until)
            std::this_thread::sleep_for (1ms);
        return !listener ();
    }
};

// Connects a DEALER and sends records nobody handles.
struct record_source_t
{
    zlink::dealer_socket_t socket;
    fw::test::completion_poller_driver_t completions;
    record_source_t (zlink::context_t &context, const std::string &endpoint) :
        socket (context), completions (socket)
    {
        socket.options ().linger (0ms);
        auto monitor = socket.monitor_open (zlink::monitor_event::connection_ready);
        zlink::poller_t poller;
        poller.add (monitor, zlink::poll_event_flag_t::pollin, 1);
        socket.connect (endpoint);
        zlink::poll_event_t connected;
        EXPECT_EQ (1u, poller.wait (&connected, 1, 5s));
    }
    void send (int count)
    {
        for (int index = 0; index < count; ++index)
            (void) socket.send ()
              .message (zlink::message_t::from (std::string ("record")))
              .async ();
    }
};

// The failed change was the last one, and the wait it left behind does not come back.
void expect_one_failed_change ()
{
    std::unique_lock lock (observed_mutex);
    EXPECT_EQ (1u, failed_changes);
    EXPECT_FALSE (observed_changed.wait_for (lock, 200ms, [] { return failed_changes > 1; }))
      << "the receive owner keeps a socket whose interest it cannot change";
    EXPECT_LE (1u, diagnostics);
}
}

TEST (ReceiveInterestFailure, ManualServerStopsReceivingWhenPollinStaysOn)
{
    full_memory_t memory;
    ASSERT_NO_FATAL_FAILURE (memory.fill ());
    manual_source_t source (memory.jobs);
    count_diagnostics (fw::detail::channel_runtime_t::from (source.builder.message_bus ()));
    record_source_t client (*source.context, source.endpoint);
    fail_next_change (failed_change_t::disable);
    client.send (4);
    ASSERT_TRUE (observe_until ([] { return failed_changes >= 1 && diagnostics >= 1; }));
    EXPECT_TRUE (fw::runtime::manual_channel_server_test_access_t::wait_for_receive_exit (
      *source.host, std::chrono::steady_clock::now () + 2s))
      << "manual server receive role did not exit and close its mailbox";
    expect_one_failed_change ();
}

TEST (ReceiveInterestFailure, ManualServerStopsReceivingWhenPollinStaysOff)
{
    full_memory_t memory;
    ASSERT_NO_FATAL_FAILURE (memory.fill ());
    manual_source_t source (memory.jobs);
    count_diagnostics (fw::detail::channel_runtime_t::from (source.builder.message_bus ()));
    record_source_t client (*source.context, source.endpoint);
    client.send (4);
    ASSERT_TRUE (observe_until ([] { return disabled_changes >= 1; }));
    fail_next_change (failed_change_t::enable);
    memory.held.reset ();
    ASSERT_TRUE (observe_until ([] { return failed_changes >= 1 && diagnostics >= 1; }));
    EXPECT_TRUE (fw::runtime::manual_channel_server_test_access_t::wait_for_receive_exit (
      *source.host, std::chrono::steady_clock::now () + 2s))
      << "manual server receive role did not exit and close its mailbox";
    expect_one_failed_change ();
}

TEST (ReceiveInterestFailure, StoreServerIsClosedWhenPollinStaysOn)
{
    full_memory_t memory;
    store_server_t server (memory.jobs);
    ASSERT_TRUE (server.listener ());
    zlink::context_t context;
    record_source_t client (context, server.listener ()->endpoint);
    fail_next_change (failed_change_t::disable);
    ASSERT_NO_FATAL_FAILURE (memory.fill ());
    client.send (4);
    ASSERT_TRUE (observe_until ([] { return failed_changes >= 1 && diagnostics >= 1; }));
    EXPECT_TRUE (server.closed ());
    expect_one_failed_change ();
}

TEST (ReceiveInterestFailure, StoreServerIsClosedWhenPollinStaysOff)
{
    full_memory_t memory;
    store_server_t server (memory.jobs);
    ASSERT_TRUE (server.listener ());
    zlink::context_t context;
    record_source_t client (context, server.listener ()->endpoint);
    ASSERT_NO_FATAL_FAILURE (memory.fill ());
    client.send (4);
    ASSERT_TRUE (observe_until ([] { return disabled_changes >= 1; }));
    fail_next_change (failed_change_t::enable);
    memory.held.reset ();
    ASSERT_TRUE (observe_until ([] { return failed_changes >= 1 && diagnostics >= 1; }));
    EXPECT_TRUE (server.closed ());
    expect_one_failed_change ();
}

namespace
{
struct mesh_source_t
{
    fw::completion_owner_t completion_owner;
    std::string mesh_name;
    std::shared_ptr<fw::detail::mesh_node_builder_state_t> registration;
    fw::serializer_registry_t serializers;
    fw::service_collection_t services;
    fw::service_provider_t provider = services.build_provider ();
    std::shared_ptr<fw::runtime::listener_status_registry_t> listeners =
      std::make_shared<fw::runtime::listener_status_registry_t> ();
    std::unique_ptr<fw::runtime::mesh_node_host_service_t> host;

    explicit mesh_source_t (std::shared_ptr<jobs_t> jobs,
                            failed_change_t initial_failure = failed_change_t::none)
    {
        static std::atomic_uint64_t sequence{0};
        mesh_name = "mesh-ingress-wait-" + std::to_string (++sequence);
        reset_observation ();
        fail_next_change (initial_failure);
        registration =
          fw::test::runtime_failure_fixture<fw::detail::mesh_node_builder_state_t> (mesh_name);
        registration->core_context = std::make_shared<zlink::context_t> ();
        registration->listen_endpoint = "tcp://127.0.0.1:0";
        registration->listen_port.reset ();
        registration->routing_id = zlink::routing_id_t::from (mesh_name + "-node");
        registration->spot_state->runtime_failures ()->bind_runtime_reporter (
          [] (std::exception_ptr) {
              std::lock_guard lock (observed_mutex);
              ++diagnostics;
              observed_changed.notify_all ();
          });
        host = std::make_unique<fw::runtime::mesh_node_host_service_t> (
          registration->spot_state->runtime_failures (), std::vector{registration}, serializers,
          fw::dispatch_options_t{}, listeners, std::move (jobs));
        host->start (provider).result ().value ();
    }
    ~mesh_source_t () { host->stop (); }
    auto listener () const
    {
        return listeners->find (fw::listener_kind_t::route_mesh, mesh_name);
    }
    bool closed () const
    {
        const auto until = std::chrono::steady_clock::now () + 5s;
        while (listener () && std::chrono::steady_clock::now () < until)
            std::this_thread::sleep_for (1ms);
        return !listener ();
    }
    bool mailbox_closed () const
    {
        return host->nodes ().front ()->native_node ().transport ().mailbox ().is_closed ();
    }
    bool receive_idle () const
    {
        return fw::runtime::mesh_node_host_service_test_access_t::wait_for_receive_idle (
          *host, std::chrono::steady_clock::now () + 2s);
    }
};
}

TEST (ReceiveInterestFailure, MeshNodeStopsReceivingWhenPollinStaysOn)
{
    full_memory_t memory;
    ASSERT_NO_FATAL_FAILURE (memory.fill ());
    mesh_source_t source (memory.jobs, failed_change_t::disable);
    ASSERT_TRUE (observe_until ([] { return failed_changes >= 1 && diagnostics >= 1; }));
    EXPECT_TRUE (source.receive_idle ()) << "route mesh receive role did not exit";
    EXPECT_TRUE (source.mailbox_closed ()) << "route mesh mailbox was not closed";
    EXPECT_TRUE (source.closed ()) << "route mesh listener status was not removed";
    expect_one_failed_change ();
}

TEST (ReceiveInterestFailure, MeshNodeStopsReceivingWhenPollinStaysOff)
{
    full_memory_t memory;
    ASSERT_NO_FATAL_FAILURE (memory.fill ());
    mesh_source_t source (memory.jobs);
    ASSERT_TRUE (observe_until ([] { return disabled_changes >= 1; }));
    fail_next_change (failed_change_t::enable);
    memory.held.reset ();
    ASSERT_TRUE (observe_until ([] { return failed_changes >= 1 && diagnostics >= 1; }));
    EXPECT_TRUE (source.receive_idle ()) << "route mesh receive role did not exit";
    EXPECT_TRUE (source.mailbox_closed ()) << "route mesh mailbox was not closed";
    EXPECT_TRUE (source.closed ()) << "route mesh listener status was not removed";
    expect_one_failed_change ();
}
