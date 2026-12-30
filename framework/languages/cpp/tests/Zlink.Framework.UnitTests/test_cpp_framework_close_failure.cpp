/* SPDX-License-Identifier: Elastic-2.0 */
#include "../support/owner_lease_options.hpp"
#include "../support/telemetry_observation.hpp"
#include "../support/runtime_failure_fixture.hpp"
#include "../support/relocation_unit_fixture.hpp"
#include <zlink.h>
#include "runtime/client_server/raw_client_server_owner.hpp"
#include "runtime/client_server/server_owner_registry.hpp"
#include "runtime/execution/state_lane.hpp"
#include "runtime/backend/raw_route_port.hpp"
#include "runtime/backend/raw_dealer_port.hpp"
#include "runtime/mesh/raw_mesh_node_owner.hpp"
#include "runtime/fanout/raw_fanout_owner.hpp"
#include "runtime/timers/core_timer_drain_loop.hpp"
#include "runtime/timers/async_delay.hpp"
#include "runtime/channels/channel_runtime.hpp"
#include "runtime/channels/channel_host_service_test_access.hpp"
#include "runtime/host/hosted_service_lifecycle.hpp"
#include "runtime/mesh/mesh_node_runtime.hpp"
#include "runtime/streams/stream_host_service.hpp"
#include "runtime/streams/stream_runtime.hpp"
#include "runtime/dispatch/coroutine_executor.hpp"
#include "runtime/locations/in_memory_store_providers.hpp"
#include <zlink.hpp>
#include <zlink/framework.hpp>
#include <atomic>
#include <cassert>
#include <barrier>
#include <condition_variable>
#include <cstdint>
#include <future>
#include <limits>
#include <memory>
#include <stdexcept>
#include <string_view>

namespace
{
std::atomic_bool fail_wait{false};
std::atomic_bool fail_timer_wait{false};
thread_local bool stream_worker = false;
std::atomic_bool fail_poller{false};
bool fail_socket = false;
bool check_close_lane = false;
bool closed_on_lane = false;
struct manual_server_close_observation_t
{
    void *router = nullptr;
    void *monitor = nullptr;
    void *poller = nullptr;
    int monitor_failures = 0;
    bool port_removed = false;
    bool monitor_closed = false;
    bool router_closed = false;
    bool poller_destroyed = false;
    std::promise<void> *poller_close_entered = nullptr;
    std::shared_future<void> release_poller_close;
};
manual_server_close_observation_t *manual_server_close = nullptr;
int socket_attempts = 0;
int poller_attempts = 0;
std::atomic_bool observe_delay_wait{false};
std::atomic_bool capture_delay_timer{false};
std::atomic<void *> observed_delay_timer{nullptr};
std::atomic_int delay_worker_exits{0};
std::promise<void> delay_wait_entered;
struct delay_thread_exit_t
{
    bool observed = false;
    ~delay_thread_exit_t ()
    {
        if (observed) {
            delay_worker_exits.fetch_add (1, std::memory_order_release);
            delay_worker_exits.notify_all ();
        }
    }
};
thread_local delay_thread_exit_t delay_thread_exit;
}

extern "C" void *__real_zlink_socket (void *, zlink_socket_type_t);
extern "C" void *__wrap_zlink_socket (void *context, zlink_socket_type_t type)
{
    auto *socket = __real_zlink_socket (context, type);
    if (type == ZLINK_SOCKET_STREAM)
        stream_worker = true;
    return socket;
}
extern "C" void *__real_zlink_socket_monitor_open (void *,
                                                   const zlink_socket_monitor_open_options_t *);
extern "C" void *
__wrap_zlink_socket_monitor_open (void *socket, const zlink_socket_monitor_open_options_t *options)
{
    auto *monitor = __real_zlink_socket_monitor_open (socket, options);
    if (manual_server_close) {
        manual_server_close->router = socket;
        manual_server_close->monitor = monitor;
        manual_server_close->poller = nullptr;
        manual_server_close->port_removed = false;
        manual_server_close->monitor_closed = false;
        manual_server_close->router_closed = false;
        manual_server_close->poller_destroyed = false;
    }
    return monitor;
}

extern "C" zlink_close_result_t __real_zlink_monitor_close (void **);
extern "C" zlink_close_result_t __wrap_zlink_monitor_close (void **handle)
{
    auto *observation = manual_server_close;
    if (!observation || *handle != observation->monitor)
        return __real_zlink_monitor_close (handle);
    if (observation->monitor_failures > 0) {
        --observation->monitor_failures;
        errno = EBUSY;
        return ZLINK_CLOSE_BUSY;
    }
    const auto result = __real_zlink_monitor_close (handle);
    observation->monitor_closed = result == ZLINK_CLOSE_OK;
    return result;
}

extern "C" zlink_config_result_t __real_zlink_poller_remove (void *, void *);
extern "C" zlink_config_result_t __wrap_zlink_poller_remove (void *poller, void *socket)
{
    const auto result = __real_zlink_poller_remove (poller, socket);
    if (manual_server_close && socket == manual_server_close->router) {
        manual_server_close->poller = poller;
        manual_server_close->port_removed = result == ZLINK_CONFIG_OK;
    }
    return result;
}

extern "C" zlink_close_result_t __real_zlink_poller_destroy (void **);
extern "C" zlink_config_result_t __real_zlink_timer_start (void *, uint64_t, uint64_t);
extern "C" zlink_config_result_t
__wrap_zlink_timer_start (void *timer, uint64_t interval_ns, uint64_t repeat_count)
{
    if (interval_ns
          > std::chrono::duration_cast<std::chrono::nanoseconds> (std::chrono::hours (1)).count ()
        && capture_delay_timer.exchange (false)) {
        observed_delay_timer.store (timer, std::memory_order_release);
        observed_delay_timer.notify_all ();
    }
    return __real_zlink_timer_start (timer, interval_ns, repeat_count);
}
extern "C" zlink_close_result_t __wrap_zlink_poller_destroy (void **handle)
{
    ++poller_attempts;
    if (fail_poller.exchange (false))
        return ZLINK_CLOSE_BUSY;
    auto *observation = manual_server_close;
    const bool server_poller = observation && *handle == observation->poller;
    if (server_poller) {
        assert (observation->port_removed);
        if (auto *entered = std::exchange (observation->poller_close_entered, nullptr)) {
            entered->set_value ();
            observation->release_poller_close.wait ();
        }
    }
    const auto result = __real_zlink_poller_destroy (handle);
    if (server_poller)
        observation->poller_destroyed = result == ZLINK_CLOSE_OK;
    return result;
}
extern "C" zlink_close_result_t __real_zlink_close (void *);
extern "C" zlink_close_result_t __wrap_zlink_close (void *handle)
{
    ++socket_attempts;
    if (check_close_lane && zlink::framework::runtime::state_lane_t::current ())
        closed_on_lane = true;
    if (std::exchange (fail_socket, false))
        return ZLINK_CLOSE_BUSY;
    auto *observation = manual_server_close;
    const bool server_router = observation && handle == observation->router;
    if (server_router) {
        assert (observation->port_removed);
        assert (observation->monitor_closed);
    }
    const auto result = __real_zlink_close (handle);
    if (server_router)
        observation->router_closed = result == ZLINK_CLOSE_OK;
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
    if (observe_delay_wait.exchange (false)) {
        delay_thread_exit.observed = true;
        delay_wait_entered.set_value ();
    }
    if (fail_timer_wait.exchange (false) || (stream_worker && fail_wait.exchange (false))) {
        fail_wait.notify_all ();
        if (error)
            *error = ZLINK_CONFIG_NOT_FOUND;
        errno = EIO;
        return -1;
    }
    return __real_zlink_poller_wait (poller, events, capacity, timeout, error);
}
template <typename Owner> void verify_poller_close (Owner &owner)
{
    fail_poller = true;
    const auto before = poller_attempts;
    bool failed = false;
    try {
        owner.close ();
    }
    catch (const zlink::close_error_t &) {
        failed = true;
    }
    assert (failed);
    owner.close ();
    assert (poller_attempts == before + 2);
}

class failing_stop_service_t final : public zlink::framework::hosted_service_t,
                                     public zlink::framework::runtime::hosted_service_lifecycle_t
{
  public:
    explicit failing_stop_service_t (zlink::framework::app_t &app,
                                     bool timer,
                                     bool runtime_report = false) :
        _app (app), _timer (timer), _runtime_report (runtime_report)
    {
    }
    zlink::framework::task_t<void> start (zlink::framework::service_provider_t &) override
    {
        if (_runtime_report) {
            _runtime_failures->report (
              std::make_exception_ptr (std::runtime_error ("runtime-only failure")));
            zlink::framework::test::acknowledge_delivery (std::chrono::steady_clock::now ()
                                                          + std::chrono::seconds (5));
        } else if (!_timer)
            fail_socket = true;
        _app.stop ();
        return zlink::framework::task_t<void> (zlink::framework::result_t<void>::success ());
    }
    void stop () noexcept override
    {
        if (_timer) {
            fail_poller = true;
            zlink::framework::detail::core_timer_drain_loop_t timer (_runtime_failures);
        }
    }

  private:
    zlink::framework::app_t &_app;
    bool _timer;
    bool _runtime_report;
};

class pending_delay_service_t final : public zlink::framework::hosted_service_t
{
  public:
    explicit pending_delay_service_t (zlink::framework::app_t &app) : _app (app) {}

    zlink::framework::task_t<void> start (zlink::framework::service_provider_t &services) override
    {
        observe_delay_wait = true;
        capture_delay_timer = true;
        _pending.emplace (zlink::framework::detail::delay (
          services.get_required<zlink::framework::detail::delay_owner_t> (),
          std::chrono::hours (24)));
        delay_wait_entered.get_future ().wait ();
        _app.stop ();
        return zlink::framework::task_t<void> (zlink::framework::result_t<void>::success ());
    }

    void stop () noexcept override {}

    bool stopped_with_delay () const
    {
        if (!_pending || !_pending->await_ready ())
            return false;
        const auto &result = _pending->result ();
        return !result
               && result.error_kind () == zlink::framework::framework_error_kind_t::shutting_down;
    }

    void wait_for_completion () const { _pending->result (); }

  private:
    zlink::framework::app_t &_app;
    std::optional<zlink::framework::task_t<void>> _pending;
};

void verify_manual_server_monitor_close_order (int failures)
{
    using namespace zlink::framework;
    completion_owner_t completion_owner;
    auto builder = test::runtime_failure_builder ();
    builder.channel ("manual-close").enable_server ().bind ("tcp://127.0.0.1:0");
    auto channel_runtime = detail::channel_runtime_t::from (builder.message_bus ());
    auto context = std::make_shared<zlink::context_t> ();
    channel_runtime.bind_core_context (context);
    service_collection_t services;
    auto provider = services.build_provider ();
    serializer_registry_t serializers;
    handler_registry_t handlers;
    std::atomic_bool stop{true};
    auto listeners = std::make_shared<runtime::listener_status_registry_t> ();

    manual_server_close_observation_t observation;
    manual_server_close = &observation;
    runtime::manual_channel_server_test_access_t server (
      builder.message_bus (), channel_runtime.channel_snapshots ().front (), provider, serializers,
      handlers, stop, {}, listeners, std::make_unique<runtime::offload_executor_t> ());
    assert (observation.router && observation.monitor);
    observation.monitor_failures = failures;
    for (int attempt = 0; attempt < failures; ++attempt) {
        bool failed = false;
        try {
            server.stop ();
        }
        catch (const zlink::close_error_t &) {
            failed = true;
        }
        assert (failed);
        assert (observation.port_removed);
        assert (!observation.router_closed && !observation.poller_destroyed);
    }
    server.stop ();
    assert (observation.monitor_closed && observation.router_closed
            && observation.poller_destroyed);
    manual_server_close = nullptr;
}

void verify_server_registry_retained_close ()
{
    using namespace zlink::framework;
    using namespace std::chrono_literals;
    completion_owner_t completion_owner;
    auto builder = test::runtime_failure_builder ();
    builder.channel ("retained-close").enable_server ().bind ("tcp://127.0.0.1:0");
    auto channel_runtime = detail::channel_runtime_t::from (builder.message_bus ());
    channel_runtime.bind_core_context (std::make_shared<zlink::context_t> ());
    const auto channel = channel_runtime.channel_snapshots ().front ();
    auto failures = channel_runtime.runtime_failures ();
    auto registry = std::make_shared<runtime::client_server::server_owner_registry_t> (
      builder.message_bus (), false, std::map<std::string, std::string>{}, nullptr);

    std::promise<void> close_entered;
    std::promise<void> release_close;
    auto closing = close_entered.get_future ();
    manual_server_close_observation_t observation;
    observation.poller_close_entered = &close_entered;
    observation.release_poller_close = release_close.get_future ().share ();
    manual_server_close = &observation;
    const auto first = registry->start (channel);
    observation.monitor_failures = 1;
    assert (!failures->capture ([&] { registry->finish_stop (channel.name); }));
    failures->retain ([registry, name = channel.name] { registry->finish_stop (name); });
    auto cleanup = std::async (std::launch::async, [&] { failures->close_retained (); });
    assert (closing.wait_for (5s) == std::future_status::ready);

    std::promise<void> start_entered;
    auto starting = start_entered.get_future ();
    auto restart = std::async (std::launch::async, [&] {
        start_entered.set_value ();
        return registry->start (channel);
    });
    assert (starting.wait_for (5s) == std::future_status::ready);
    const auto before_close = restart.wait_for (1s);
    release_close.set_value ();
    cleanup.get ();
    assert (before_close == std::future_status::timeout);
    const auto second = restart.get ();
    assert (second && second != first);
    registry->finish_stop (channel.name);
    assert (observation.monitor_closed && observation.router_closed
            && observation.poller_destroyed);
    manual_server_close = nullptr;
}

void verify_store_server_registry_start_retry ()
{
    using namespace zlink::framework;
    using namespace runtime::client_server;
    completion_owner_t completion_owner;
    auto builder = test::runtime_failure_builder ();
    builder.channel ("store-start-retry").enable_server ().bind ("tcp://127.0.0.1:0");
    auto channel_runtime = detail::channel_runtime_t::from (builder.message_bus ());
    channel_runtime.bind_core_context (std::make_shared<zlink::context_t> ());
    const auto channel = channel_runtime.channel_snapshots ().front ();
    zlink::poller_t poller;
    auto registry = std::make_shared<server_owner_registry_t> (
      builder.message_bus (), true, std::map<std::string, std::string>{}, nullptr);
    assert (registry->path_for (channel) == server_owner_registry_t::path_t::store);

    raw_client_server_server_options_t transport;
    transport.transport_poller = &poller;
    transport.transport_poller_slot = 1;
    transport.transport_monitor_slot = 2;
    auto failing_transport = transport;
    // Exhaustion is checked after bind and before the listener is published.
    failing_transport.descriptor.descriptor_revision = std::numeric_limits<std::uint64_t>::max ();
    const auto closes_before_failure = socket_attempts;
    try {
        registry->start (channel, std::move (failing_transport));
        assert (false && "Store Server start should fail with an exhausted descriptor revision");
    }
    catch (const std::overflow_error &error) {
        assert (std::string_view (error.what ())
                == "ClientServer descriptor revision is exhausted");
    }
    const auto closes_after_failure = socket_attempts;
    assert (!registry->published (channel.name));

    const auto server = registry->start (channel, std::move (transport));
    assert (server);
    assert (closes_after_failure == closes_before_failure + 1);
    registry->publish_started (*server);
    const auto published = registry->published (channel.name);
    assert (published && published->channel_name == channel.name);
    registry->finish_stop (channel.name);
    assert (!registry->published (channel.name));
}

int main (int argc, char **argv)
{
    assert (argc == 2);
    const std::string_view owner = argv[1];
    if (owner == "server-registry-retained-close") {
        verify_server_registry_retained_close ();
        return 0;
    }
    if (owner == "store-server-registry-start-retry") {
        verify_store_server_registry_start_retry ();
        return 0;
    }
    if (owner == "manual-server-monitor-close" || owner == "manual-server-monitor-close-once"
        || owner == "manual-server-monitor-close-repeated") {
        verify_manual_server_monitor_close_order (owner == "manual-server-monitor-close" ? 0
                                                  : owner == "manual-server-monitor-close-once"
                                                    ? 1
                                                    : 2);
        return 0;
    }
    if (owner == "host-pending-delay") {
        zlink::framework::app_t app;
        auto service = std::make_unique<pending_delay_service_t> (app);
        auto *pending = service.get ();
        app.add_hosted_service (std::move (service));
        assert (app.run (argc, argv) == 0);
        const bool stopped = pending->stopped_with_delay () && delay_worker_exits.load () == 1;
        if (!stopped) {
            auto *timer = observed_delay_timer.load (std::memory_order_acquire);
            assert (timer);
            assert (__real_zlink_timer_start (timer, 1, 1) == ZLINK_CONFIG_OK);
            pending->wait_for_completion ();
            delay_worker_exits.wait (0);
        }
        return stopped ? 0 : 1;
    }
    if (owner == "delay-after-stop") {
        std::mutex delay_mutex;
        zlink::framework::detail::delay_owner_t delays (delay_mutex);
        delays.request_stop ();
        auto pending = zlink::framework::detail::delay (delays, std::chrono::hours (24));
        return pending.await_ready () && !pending.result ()
                   && pending.result ().error_kind ()
                        == zlink::framework::framework_error_kind_t::shutting_down
                   && delays.worker_count () == 0
                 ? 0
                 : 1;
    }
    if (owner == "delay-stop-registration-race") {
        std::mutex delay_mutex;
        zlink::framework::detail::delay_owner_t delays (delay_mutex);
        std::barrier gate (2);
        std::optional<zlink::framework::task_t<void>> pending;
        std::thread registering ([&] {
            gate.arrive_and_wait ();
            pending.emplace (zlink::framework::detail::delay (delays, std::chrono::hours (24)));
        });
        gate.arrive_and_wait ();
        delays.request_stop ();
        registering.join ();
        delays.stop_and_join ();
        return pending && !pending->result ()
                   && pending->result ().error_kind ()
                        == zlink::framework::framework_error_kind_t::shutting_down
                   && delays.worker_count () == 0
                 ? 0
                 : 1;
    }
    if (owner == "delay-reap-completed") {
        std::mutex delay_mutex;
        zlink::framework::detail::delay_owner_t delays (delay_mutex);
        observe_delay_wait = true;
        capture_delay_timer = true;
        auto pending = zlink::framework::detail::delay (delays, std::chrono::hours (24));
        delay_wait_entered.get_future ().wait ();
        auto *timer = observed_delay_timer.load (std::memory_order_acquire);
        assert (timer);
        assert (__real_zlink_timer_start (timer, 1, 1) == ZLINK_CONFIG_OK);
        if (!pending.result ())
            return 1;
        delay_worker_exits.wait (0);
        auto next = zlink::framework::detail::delay (delays, std::chrono::hours (24));
        const bool reaped_on_registration = delays.worker_count () == 1;
        delays.request_stop ();
        const auto stopped = next.result ();
        delays.stop_and_join ();
        return reaped_on_registration && !stopped
                   && stopped.error_kind ()
                        == zlink::framework::framework_error_kind_t::shutting_down
                 ? 0
                 : 1;
    }
    if (owner == "delay-preflight-host-teardown") {
        auto location_store =
          std::make_shared<zlink::framework::runtime::in_memory_location_store_t> ();
        auto relocation_store =
          std::make_shared<zlink::framework::runtime::in_memory_relocation_store_t> ();
        zlink::framework::app_t keeper;
        keeper.add_zlink_framework ([] (zlink::framework::zlink_framework_options_t &options) {
            options.handler_coroutine_workers (1);
        });
        char keeper_program[] = "delay-preflight-keeper";
        char *keeper_arguments[] = {keeper_program, nullptr};
        int keeper_exit = -1;
        std::atomic_bool keeper_finished{false};
        std::thread keeper_thread ([&] {
            keeper_exit = keeper.run (1, keeper_arguments);
            keeper_finished.store (true, std::memory_order_release);
        });
        while (!keeper.is_ready () && !keeper_finished.load (std::memory_order_acquire))
            std::this_thread::yield ();
        if (!keeper.is_ready ()) {
            keeper_thread.join ();
            return 1;
        }

        zlink::framework::app_t source;
        source.add_zlink_framework ([location_store, relocation_store] (
                                      zlink::framework::zlink_framework_options_t &options) {
            options.handler_coroutine_workers (1);
            options.configure_locations ().owner_lease_renew_interval =
              std::chrono::milliseconds (10);
            options.configure_locations ().owner_lease_fencing_margin =
              zlink::framework::test::short_owner_lease_fencing_margin;
            options.add_location_store (location_store);
            options.add_relocation_store (relocation_store);
            options.configure_locations ().polling_interval = std::chrono::hours (24);
            auto mesh = options.add_route_mesh ("delay-preflight-mesh");
            mesh.channel_name ("delay-preflight-channel").server ();
            mesh.set_object_role (zlink::framework::object_role_t::server)
              .set_routing_id (zlink::routing_id_t::from ("delay-preflight-source"))
              .listen ("tcp://127.0.0.1:0")
              .add_spot_factory<zlink::framework::test::relocation_unit_spot_t> (
                "delay-preflight-unit",
                [] (zlink::framework::spot_context_t context) {
                    return std::make_shared<zlink::framework::test::relocation_unit_spot_t> (
                      std::move (context));
                },
                [] (auto &factory) { factory.recreate_on_relocation (); });
        });
        char source_program[] = "delay-preflight-source";
        char *source_arguments[] = {source_program, nullptr};
        int source_exit = -1;
        std::atomic_bool source_finished{false};
        std::thread source_thread ([&] {
            source_exit = source.run (1, source_arguments);
            source_finished.store (true, std::memory_order_release);
        });
        while (!source.is_ready () && !source_finished.load (std::memory_order_acquire))
            std::this_thread::yield ();
        if (!source.is_ready ()) {
            source_thread.join ();
            keeper.request_stop ();
            keeper_thread.join ();
            return 1;
        }

        auto services = source.advanced ().services ().build_provider ();
        const auto created = services.get_required<zlink::framework::spot_manager_t> ()
                               .get_or_create (zlink::framework::spot_id_t ("delay-preflight-unit"),
                                               "delay-preflight-unit")
                               .in_mesh ("delay-preflight-mesh")
                               .timeout (std::chrono::seconds (1))
                               .async ()
                               .result ();
        services.close ();
        if (!created) {
            source.request_stop ();
            source_thread.join ();
            keeper.request_stop ();
            keeper_thread.join ();
            return 1;
        }

        capture_delay_timer = true;
        auto pending =
          source.relocate ({.mode = zlink::framework::relocation_mode_t::planned_maintenance,
                            .deadline = std::chrono::hours (48)});
        if (pending.await_ready ()) {
            source.request_stop ();
            source_thread.join ();
            keeper.request_stop ();
            keeper_thread.join ();
            return 1;
        }
        observed_delay_timer.wait (nullptr);

        std::promise<void> executor_entered;
        std::promise<void> executor_release;
        auto release = executor_release.get_future ().share ();
        zlink::framework::runtime::handler_coroutine_executor ().post_native_continuation (
          [&, release] {
              executor_entered.set_value ();
              release.wait ();
          });
        executor_entered.get_future ().wait ();

        source.request_stop ();
        // The bound releases the executor on either implementation path so the fixture can join.
        const auto source_completed_while_blocked = [&] {
            const auto deadline = std::chrono::steady_clock::now () + std::chrono::seconds (3);
            while (!source_finished.load (std::memory_order_acquire)
                   && std::chrono::steady_clock::now () < deadline)
                std::this_thread::yield ();
            return source_finished.load (std::memory_order_acquire);
        }();
        const bool pending_completed_while_blocked = pending.await_ready ();
        executor_release.set_value ();
        source_thread.join ();
        const auto terminal = pending.result ().value ();
        keeper.request_stop ();
        keeper_thread.join ();
        return !source_completed_while_blocked && !pending_completed_while_blocked
                   && source_exit == 0 && keeper_exit == 0
                   && terminal.reason == zlink::framework::relocation_reason_t::shutdown_requested
                 ? 0
                 : 1;
    }
    if (owner == "delay-close" || owner == "delay-wait" || owner == "delay-success") {
        std::mutex delay_mutex;
        zlink::framework::detail::delay_owner_t delays (delay_mutex);
        if (owner == "delay-close")
            fail_poller = true;
        else if (owner == "delay-wait")
            fail_timer_wait = true;
        const auto result = zlink::framework::detail::delay (delays, std::chrono::milliseconds (1))
                              .result_for (std::chrono::seconds (1));
        assert (result);
        if (owner == "delay-success")
            assert (*result);
        else
            assert (!*result && result->exception ());
        return 0;
    }
    if (owner == "timer-self-close") {
        auto failures = std::make_shared<zlink::framework::runtime::runtime_failure_collector_t> ();
        zlink::framework::detail::core_timer_drain_loop_t timer (failures);
        std::promise<void> stopped;
        timer.start (std::chrono::milliseconds (1), 1, [&] (std::uint64_t) {
            timer.close ();
            stopped.set_value ();
        });
        assert (stopped.get_future ().wait_for (std::chrono::seconds (1))
                == std::future_status::ready);
        timer.close ();
        failures->rethrow_if_failed ();
        assert (!timer.valid ());
        return 0;
    }
    if (owner == "timer-concurrent-close") {
        auto failures = std::make_shared<zlink::framework::runtime::runtime_failure_collector_t> ();
        zlink::framework::detail::core_timer_drain_loop_t timer (failures);
        std::promise<void> entered, release;
        auto released = release.get_future ();
        timer.start (std::chrono::milliseconds (1), 1, [&] (std::uint64_t) {
            entered.set_value ();
            released.wait ();
            timer.close ();
        });
        entered.get_future ().wait ();
        auto first = std::async (std::launch::async, [&] { timer.close (); });
        auto second = std::async (std::launch::async, [&] { timer.close (); });
        const auto deadline = std::chrono::steady_clock::now () + std::chrono::seconds (1);
        while (first.wait_for (std::chrono::milliseconds::zero ()) != std::future_status::ready
               && second.wait_for (std::chrono::milliseconds::zero ()) != std::future_status::ready
               && std::chrono::steady_clock::now () < deadline)
            std::this_thread::yield ();
        assert (first.wait_for (std::chrono::milliseconds::zero ()) == std::future_status::ready
                || second.wait_for (std::chrono::milliseconds::zero ())
                     == std::future_status::ready);
        release.set_value ();
        first.get ();
        second.get ();
        failures->rethrow_if_failed ();
        return 0;
    }
    if (owner == "native-channel-continue") {
        zlink::framework::zlink_builder_t builder =
          zlink::framework::test::runtime_failure_builder ();
        builder.channel ("first").enable_publisher (false).bind ("tcp://127.0.0.1:0");
        builder.channel ("second").enable_publisher (false).bind ("tcp://127.0.0.1:0");
        auto runtime = zlink::framework::detail::channel_runtime_t::from (builder.message_bus ());
        runtime.bind_core_context (std::make_shared<zlink::context_t> ());
        runtime.initialize_manual_channel_publishers ();
        const auto before = socket_attempts;
        fail_socket = true;
        bool failed = false;
        try {
            runtime.close ();
        }
        catch (const zlink::close_error_t &) {
            failed = true;
        }
        assert (failed && socket_attempts == before + 2);
        runtime.close ();
        assert (socket_attempts == before + 3);
        return 0;
    }
    if (owner == "cleanup-continue" || owner == "cleanup-multiple") {
        struct resource_t
        {
            int &attempts;
            bool fail;
            void close ()
            {
                ++attempts;
                if (std::exchange (fail, false))
                    throw std::runtime_error ("injected close failure");
            }
        };
        int first_attempts = 0, second_attempts = 0;
        auto first = std::make_unique<resource_t> (resource_t{first_attempts, true});
        auto second =
          std::make_unique<resource_t> (resource_t{second_attempts, owner == "cleanup-multiple"});
        bool failed = false;
        std::string failure_message;
        try {
            zlink::framework::runtime::runtime_failure_collector_t::close_resources (first, second);
        }
        catch (const std::runtime_error &error) {
            failed = true;
            failure_message = error.what ();
        }
        if (owner == "cleanup-multiple") {
            assert (failed && first && second && first_attempts == 1 && second_attempts == 1);
            assert (failure_message.find ("; ") != std::string::npos);
            zlink::framework::runtime::runtime_failure_collector_t::close_resources (first, second);
            assert (!first && !second && first_attempts == 2 && second_attempts == 2);
            return 0;
        }
        assert (failed && first && !second && second_attempts == 1);
        zlink::framework::runtime::runtime_failure_collector_t::close_resources (first, second);
        assert (!first && first_attempts == 2 && second_attempts == 1);
        return 0;
    }
    if (owner == "server-close-lane" || owner == "client-close-lane"
        || owner == "server-close-retry" || owner == "client-close-retry") {
        // The fixture owns async lane delivery until every transport has closed.
        const zlink::framework::completion_owner_t completion_owner;
        namespace rt = zlink::framework::runtime;
        rt::protocol::client_server_server_admission_t descriptor{
          "close-lane",
          {'s'},
          1,
          1,
          100,
          rt::mesh::service_node_state_t::serving,
          "default",
          16 * 1024 * 1024,
          "tcp://127.0.0.1:0"};
        auto failures = std::make_shared<rt::runtime_failure_collector_t> ();
        rt::client_server::raw_client_server_server_options_t options{descriptor};
        options.runtime_failures = failures;
        rt::client_server::raw_client_server_server_t server (options);
        server.start ();
        check_close_lane = true;
        const auto retry_close = [] (auto &transport) {
            const auto before = socket_attempts;
            fail_socket = true;
            bool failed = false;
            try {
                transport.close ();
            }
            catch (const std::exception &) {
                failed = true;
            }
            assert (failed && socket_attempts == before + 1);
            transport.close ();
            assert (socket_attempts == before + 2);
        };
        if (owner == "server-close-lane") {
            server.close ();
        } else if (owner == "server-close-retry") {
            retry_close (server);
        } else {
            rt::client_server::raw_client_server_client_options_t client_options;
            client_options.runtime_failures = failures;
            client_options.client_routing_id = {'c'};
            client_options.channel_name = "close-lane";
            client_options.max_message_bytes = 16 * 1024 * 1024;
            rt::client_server::raw_client_server_client_t client (client_options);
            client.start ();
            client.connect_endpoint (server.descriptor ().advertised_endpoint);
            if (owner == "client-close-retry")
                retry_close (client);
            else
                client.close ();
        }
        server.close ();
        assert (!closed_on_lane);
        return 0;
    }
    if (owner == "channel-publisher" || owner == "channel-poller") {
        zlink::framework::zlink_builder_t builder =
          zlink::framework::test::runtime_failure_builder ();
        builder.channel ("close-failure").enable_publisher (false).bind ("tcp://127.0.0.1:0");
        auto runtime = zlink::framework::detail::channel_runtime_t::from (builder.message_bus ());
        runtime.bind_core_context (std::make_shared<zlink::context_t> ());
        runtime.initialize_manual_channel_publishers ();
        if (owner == "channel-poller") {
            verify_poller_close (runtime);
        } else {
            fail_socket = true;
            const auto before = socket_attempts;
            bool failed = false;
            try {
                runtime.close ();
            }
            catch (const zlink::close_error_t &) {
                failed = true;
            }
            assert (failed);
            runtime.close ();
            assert (socket_attempts == before + 2);
        }
        return 0;
    }
    if (owner == "host-stop" || owner == "host-timer" || owner == "host-runtime-report") {
        auto app = zlink::framework::app_t::create ();
        app.add_zlink_framework ();
        const bool runtime_report = owner == "host-runtime-report";
        auto observed_failure = std::make_shared<std::atomic_bool> (false);
        app.logging ().use_callback_sink ([observed_failure, runtime_report] (const auto &record) {
            const auto matches =
              runtime_report ? record.message.find ("runtime-only failure") != std::string::npos
                             : record.level == zlink::framework::log_level_t::critical;
            if (matches)
                observed_failure->store (true);
        });
        if (owner == "host-stop")
            app.advanced ()
              .zlink ()
              .channel ("close-failure")
              .enable_publisher (false)
              .bind ("tcp://127.0.0.1:0");
        app.add_hosted_service (
          std::make_unique<failing_stop_service_t> (app, owner == "host-timer", runtime_report));
        const auto exit_code = app.run (0, nullptr);
        assert ((exit_code == 0) == runtime_report);
        assert (observed_failure->load ());
        return 0;
    }
    if (owner == "stream-worker" || owner == "stream-worker-no-monitoring") {
        zlink::framework::service_collection_t services;
        zlink::framework::handler_registry_t handlers;
        zlink::framework::serializer_registry_t serializers;
        zlink::framework::zlink_builder_t builder =
          zlink::framework::test::runtime_failure_builder ();
        zlink::framework::zlink_framework_options_t options (services, handlers, serializers,
                                                             builder);
        options.add_route_mesh ("worker")
          .listen ("tcp://127.0.0.1:0")
          .set_routing_id (zlink::routing_id_t::from ("worker"));
        options.add_stream_node ("close-failure")
          .bind ("tcp://127.0.0.1:0")
          .register_session ("close-session");
        options.apply ();
        for (const auto &registration :
             zlink::framework::detail::mesh_node_runtime_t::registrations (builder))
            registration->core_context = std::make_shared<zlink::context_t> ();
        auto mesh = zlink::framework::detail::mesh_node_runtime_t::from (builder, "worker");
        mesh->bind_serializers (serializers);
        mesh->start ().result ().value ();
        auto runtime = zlink::framework::detail::stream_runtime_t::from (builder);
        auto monitoring = zlink::framework::test::runtime_failure_monitoring ();
        zlink::framework::runtime::stream_host_service_t host (
          monitoring->runtime_failures, runtime, runtime.snapshots (),
          {{"close-session",
            [] (zlink::framework::service_provider_t &)
              -> zlink::framework::packet_stream_session_t & {
                throw std::logic_error (
                  "session creation is unexpected before the injected worker failure");
            }}},
          std::chrono::seconds{30}, {mesh});
        if (owner == "stream-worker")
            host.bind_monitoring (monitoring);
        auto provider = services.build_provider ();
        fail_wait = true;
        host.start (provider).result ().value ();
        fail_wait.wait (true);
        host.stop ();
        mesh->stop ();
        assert (!fail_wait.load ());
        bool failed = false;
        try {
            monitoring->runtime_failures->rethrow_if_failed ();
        }
        catch (const zlink::config_error_t &) {
            failed = true;
        }
        assert (failed);
        return 0;
    }
    // A close failure is recorded, and the MeshNode still completes its stop.
    if (owner == "mesh-node-stop") {
        zlink::framework::service_collection_t services;
        zlink::framework::handler_registry_t handlers;
        zlink::framework::serializer_registry_t serializers;
        zlink::framework::zlink_builder_t builder;
        const auto monitoring = zlink::framework::test::runtime_failure_monitoring ();
        zlink::framework::detail::bind_zlink_monitoring (builder, monitoring);
        zlink::framework::zlink_framework_options_t options (services, handlers, serializers,
                                                             builder);
        options.add_route_mesh ("close-failure")
          .listen ("tcp://127.0.0.1:0")
          .set_routing_id (zlink::routing_id_t::from ("close-failure"));
        options.apply ();
        for (const auto &registration :
             zlink::framework::detail::mesh_node_runtime_t::registrations (builder))
            registration->core_context = std::make_shared<zlink::context_t> ();
        const auto mesh =
          zlink::framework::detail::mesh_node_runtime_t::from (builder, "close-failure");
        mesh->bind_serializers (serializers);
        mesh->start ().result ().value ();
        fail_socket = true;
        mesh->stop ();
        assert (!fail_socket);
        bool failed = false;
        try {
            monitoring->runtime_failures->rethrow_if_failed ();
        }
        catch (const zlink::close_error_t &) {
            failed = true;
        }
        assert (failed);
        return 0;
    }
    if (owner == "timer-destructor") {
        auto failures = std::make_shared<zlink::framework::runtime::runtime_failure_collector_t> ();
        const auto before = poller_attempts;
        {
            zlink::framework::detail::core_timer_drain_loop_t timer (failures);
            fail_poller = true;
        }
        bool failed = false;
        try {
            failures->rethrow_if_failed ();
        }
        catch (const zlink::close_error_t &) {
            failed = true;
        }
        assert (failed);
        assert (poller_attempts == before + 1);
        failures->close_retained ();
        assert (poller_attempts == before + 2);
        return 0;
    }
    if (owner == "destructor-publisher" || owner == "destructor-mesh") {
        auto failures = std::make_shared<zlink::framework::runtime::runtime_failure_collector_t> ();
        const auto before = socket_attempts;
        if (owner == "destructor-publisher") {
            zlink::framework::runtime::fanout::raw_fanout_publisher_t publisher (
              "tcp://127.0.0.1:0", {}, false, std::nullopt, failures);
            publisher.start ();
            fail_socket = true;
        } else {
            zlink::framework::runtime::mesh::raw_mesh_node_options_t options;
            options.descriptor = {"close-failure",     {'c'},           1, 1,
                                  "tcp://127.0.0.1:0", {{"alpha", 100}}};
            options.runtime_failures = failures;
            zlink::framework::runtime::mesh::raw_mesh_node_owner_t node (options);
            node.start ();
            fail_socket = true;
        }
        assert (socket_attempts == before + 1);
        bool failed = false;
        try {
            failures->rethrow_if_failed ();
        }
        catch (const zlink::close_error_t &) {
            failed = true;
        }
        assert (failed);
        failures->close_retained ();
        assert (socket_attempts == before + 2);
        failures->close_retained ();
        assert (socket_attempts == before + 2);
        return 0;
    }
    zlink::context_t context;
    zlink::router_socket_t router (context);
    zlink::dealer_socket_t dealer (context);
    if (owner == "route") {
        zlink::framework::detail::backend::raw_route_port_t route (router);
        verify_poller_close (route);
        return 0;
    }
    if (owner == "dealer") {
        zlink::framework::detail::backend::raw_dealer_port_t client (dealer);
        client.close ();
        return 0;
    }
    if (owner == "timer") {
        zlink::framework::detail::core_timer_drain_loop_t timer (
          std::make_shared<zlink::framework::runtime::runtime_failure_collector_t> ());
        std::promise<void> fired;
        timer.start (std::chrono::milliseconds (1), 1, [&] (std::uint64_t) { fired.set_value (); });
        assert (fired.get_future ().wait_for (std::chrono::seconds (1))
                == std::future_status::ready);
        verify_poller_close (timer);
        assert (!timer.valid ());
        return 0;
    }
    if (owner == "fanout-poller") {
        zlink::framework::runtime::fanout::raw_fanout_subscriber_t subscriber (
          nullptr, {}, std::make_shared<zlink::framework::runtime::runtime_failure_collector_t> ());
        verify_poller_close (subscriber);
        return 0;
    }
    if (owner == "fanout-publisher") {
        zlink::framework::runtime::fanout::raw_fanout_publisher_t publisher (
          "tcp://127.0.0.1:0", {}, false, std::nullopt,
          std::make_shared<zlink::framework::runtime::runtime_failure_collector_t> ());
        publisher.start ();
        fail_socket = true;
        const auto before = socket_attempts;
        bool failed = false;
        try {
            publisher.close ();
        }
        catch (const zlink::close_error_t &) {
            failed = true;
        }
        assert (failed);
        publisher.close ();
        assert (socket_attempts == before + 2);
        return 0;
    }
    if (owner == "fanout-subscriber") {
        zlink::framework::runtime::fanout::raw_fanout_subscriber_t subscriber (
          nullptr, {}, std::make_shared<zlink::framework::runtime::runtime_failure_collector_t> ());
        assert (subscriber.connect_manual ({'p'}, "tcp://127.0.0.1:1"));
        fail_socket = true;
        const auto before = socket_attempts;
        bool failed = false;
        try {
            subscriber.close ();
        }
        catch (const zlink::close_error_t &) {
            failed = true;
        }
        assert (failed);
        subscriber.close ();
        assert (socket_attempts == before + 2);
        return 0;
    }

    zlink::framework::runtime::mesh::raw_mesh_node_options_t options;
    options.runtime_failures =
      std::make_shared<zlink::framework::runtime::runtime_failure_collector_t> ();
    options.descriptor = {"close-failure", {'c'}, 1, 1, "tcp://127.0.0.1:0", {{"alpha", 100}}};
    zlink::framework::runtime::mesh::raw_mesh_node_owner_t node (options);
    node.start ();
    if (owner == "mesh-close-lane") {
        check_close_lane = true;
        node.close ();
        assert (!closed_on_lane);
        return 0;
    }
    fail_socket = true;
    const auto before = socket_attempts;
    bool failed = false;
    try {
        node.close ();
    }
    catch (const zlink::close_error_t &) {
        failed = true;
    }
    assert (failed);
    assert (!node.started ()); // The receive port detached before the router close failure.
    node.close ();
    assert (!node.started ());
    assert (socket_attempts == before + 2);
}
