/* SPDX-License-Identifier: Elastic-2.0 */
#include "../support/telemetry_observation.hpp"
#include "../support/runtime_failure_fixture.hpp"
#include "../support/runtime_metric_contract.hpp"
#include "../support/host_readiness.hpp"

#include <zlink/framework.hpp>
#include <zlink/stream_connector.hpp>

#include "runtime/actors/actor_gateway_runtime.hpp"
#include "runtime/diagnostics/dispatch_options_access.hpp"
#include "runtime/diagnostics/listener_status_registry.hpp"
#include "runtime/mesh/mesh_node_runtime.hpp"
#include "runtime/shutdown_linger.hpp"
#include "runtime/streams/stream_host_service.hpp"
#include "runtime/streams/stream_startup_test_probe.hpp"
#include "runtime/streams/stream_runtime.hpp"
#include "runtime/streams/session_liveness.hpp"
#include "runtime/stateful/public_host_runtime.hpp"
#include "runtime/dispatch/coroutine_executor.hpp"
#include "runtime/dispatch/offload_executor.hpp"
#include "runtime/execution/serial_execution_queue.hpp"
#include "runtime/channels/channel_runtime.hpp"
#include <zlink/Contracts/Sockets/routed_socket_contracts.hpp>
#include <boost/beast/websocket.hpp>
#include "../support/loopback_tcp_endpoint.hpp"


#include <boost/asio/error.hpp>
#include <boost/asio/io_context.hpp>
#include <boost/asio/ip/tcp.hpp>
#include <boost/asio/write.hpp>

#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <cstdlib>
#include <deque>
#include <exception>
#include <functional>
#include <future>
#include <iostream>
#include <limits>
#include <memory>
#include <mutex>
#include <optional>
#include <stdexcept>
#include <string>
#include <string_view>
#include <thread>
#include <utility>
#include <vector>

#ifdef ZLINK_FRAMEWORK_STREAM_TEST_WITH_OPENSSL
#include <boost/asio/connect.hpp>
#include <boost/asio/ssl.hpp>
#endif
#include "../support/stream_framework_cases.hpp"
#include "../support/stream_framework_native_fixture.hpp"
#include "../support/stream_framework_shutdown_session_fixture.hpp"

namespace zlink::framework::test::stream_framework
{
namespace
{
using zlink::framework::tests::endpoint_port;
using zlink::framework::tests::listener_endpoint;
using zlink::framework::tests::loopback_tcp_any_port;

#ifdef ZLINK_FRAMEWORK_TEST_CREATION_PROBE
using runtime::stream_startup_event_t;

struct stream_startup_probe_scope_t
{
    explicit stream_startup_probe_scope_t (
      std::function<void (stream_startup_event_t, std::weak_ptr<void>)> observe)
    {
        runtime::stream_startup_test_probe = std::move (observe);
    }

    ~stream_startup_probe_scope_t () { runtime::stream_startup_test_probe = {}; }
};
#endif

/* Core error-frame close regression support: a session that only counts its
 * lifecycle; the rejected packet never reaches on_packet. */
class core_error_close_control_t final
{
  public:
    void record_connected () { record (_connected); }
    void record_disconnected () { record (_disconnected); }

    bool wait_connected (std::size_t count) { return wait_for (_connected, count); }
    bool wait_disconnected (std::size_t count) { return wait_for (_disconnected, count); }

    std::size_t connected () const
    {
        const std::lock_guard lock (_mutex);
        return _connected;
    }

    std::size_t disconnected () const
    {
        const std::lock_guard lock (_mutex);
        return _disconnected;
    }

  private:
    void record (std::size_t &counter)
    {
        {
            const std::lock_guard lock (_mutex);
            ++counter;
        }
        _changed.notify_all ();
    }

    bool wait_for (const std::size_t &counter, std::size_t count)
    {
        std::unique_lock lock (_mutex);
        return _changed.wait_for (lock, std::chrono::seconds (5), [&] { return counter >= count; });
    }

    mutable std::mutex _mutex;
    std::condition_variable _changed;
    std::size_t _connected = 0;
    std::size_t _disconnected = 0;
};

class core_error_close_session_t final : public zlink::framework::packet_stream_session_t
{
  public:
    explicit core_error_close_session_t (std::shared_ptr<core_error_close_control_t> control) :
        _control (std::move (control))
    {
    }

    zlink::framework::task_t<void> on_connected (zlink::framework::stream_t &) override
    {
        _control->record_connected ();
        co_return;
    }

    zlink::framework::task_t<void> on_disconnected (zlink::framework::stream_t &) override
    {
        _control->record_disconnected ();
        co_return;
    }

    zlink::framework::task_t<void> on_error (zlink::framework::stream_t &,
                                             const zlink::framework::stream_error_t &) override
    {
        co_return;
    }

    zlink::framework::task_t<void> on_packet (zlink::framework::stream_t &,
                                              const zlink::framework::session_message_context_t &,
                                              const zlink::framework::message_t &) override
    {
        co_return;
    }

  private:
    std::shared_ptr<core_error_close_control_t> _control;
};

/* Parses the collected raw STREAM bytes and reports whether an error frame
 * with the given request sequence appears. Control frames (heartbeats) are
 * skipped. */
bool contains_error_frame (const zlink::framework::detail::stream_runtime_t &runtime,
                           const std::vector<std::uint8_t> &bytes,
                           std::uint64_t request_seq)
{
    std::size_t offset = 0;
    while (bytes.size () - offset >= 6) {
        const auto header_size = (static_cast<std::size_t> (bytes[offset]) << 8)
                                 | static_cast<std::size_t> (bytes[offset + 1]);
        const auto payload_size = (static_cast<std::size_t> (bytes[offset + 2]) << 24)
                                  | (static_cast<std::size_t> (bytes[offset + 3]) << 16)
                                  | (static_cast<std::size_t> (bytes[offset + 4]) << 8)
                                  | static_cast<std::size_t> (bytes[offset + 5]);
        const auto frame_size = 6 + header_size + payload_size;
        if (bytes.size () - offset < frame_size) {
            return false;
        }
        const std::vector<std::uint8_t> header_bytes (
          bytes.begin () + static_cast<std::ptrdiff_t> (offset + 6),
          bytes.begin () + static_cast<std::ptrdiff_t> (offset + 6 + header_size));
        const auto decoded = runtime.decode_header (header_bytes);
        if (decoded
            && decoded.value ().kind () == zlink::framework::detail::stream_message_kind_t::error
            && decoded.value ().request_seq () == request_seq) {
            return true;
        }
        offset += frame_size;
    }
    return false;
}
#ifdef ZLINK_FRAMEWORK_TEST_CREATION_PROBE
int shutdown_before_stream_bind_failure ()
{
    using namespace std::chrono_literals;
    namespace asio = boost::asio;
    using asio::ip::tcp;

    asio::io_context io;
    tcp::acceptor occupied (io, {asio::ip::address_v4::loopback (), 0});
    auto app = app_t::create ();
    auto control = std::make_shared<core_error_close_control_t> ();
    app.advanced ().services ().add_factory<core_error_close_session_t> (
      [control] (service_provider_t &) {
          return std::make_unique<core_error_close_session_t> (control);
      },
      service_lifetime_t::scoped);
    auto &options = app.add_zlink_framework ();
    options.configure_dispatch ().message_flow (message_flow_log_mode_t::normal);
    options.add_stream_node ("startup-rollback")
      .bind ("tcp://127.0.0.1:" + std::to_string (occupied.local_endpoint ().port ()))
      .register_session<core_error_close_session_t> ();

    std::promise<void> published;
    std::promise<void> bind_release;
    std::promise<std::weak_ptr<void>> acquired;
    std::promise<void> drain_release;
    std::promise<void> rolled_back;
    using access_t = runtime::stream_host_service_test_access_t;
    std::optional<std::chrono::milliseconds> closed_linger;
    auto bind_allowed = bind_release.get_future ();
    auto drain_allowed = drain_release.get_future ();
    const stream_startup_probe_scope_t probe (
      [&] (stream_startup_event_t event, std::weak_ptr<void> listener) {
          switch (event) {
              case stream_startup_event_t::before_bind:
                  published.set_value ();
                  bind_allowed.wait ();
                  break;
              case stream_startup_event_t::before_drain_listener:
                  acquired.set_value (listener);
                  drain_allowed.wait ();
                  // Let the drain error path return before dereferencing expired storage.
                  if (listener.expired ())
                      throw std::logic_error ("Startup rollback destroyed the worker's listener");
                  break;
              case stream_startup_event_t::before_socket_close:
                  closed_linger = access_t::core_linger (listener);
                  break;
              case stream_startup_event_t::rollback_complete:
                  rolled_back.set_value ();
                  break;
              case stream_startup_event_t::accept_started:
                  break;
          }
      });

    auto running = std::async (std::launch::async, [&] { return app.run (0, nullptr); });
    if (published.get_future ().wait_for (3s) != std::future_status::ready) {
        bind_release.set_value ();
        drain_release.set_value ();
        (void) running.get ();
        std::cerr << "Stream startup did not reach the bind barrier\n";
        return 1;
    }
    auto shutdown = app.shutdown (5s);
    auto held_listener = acquired.get_future ();
    const bool worker_reached = held_listener.wait_for (3s) == std::future_status::ready;
    bind_release.set_value ();
    const bool rollback_completed =
      rolled_back.get_future ().wait_for (3s) == std::future_status::ready;
    const auto listener = worker_reached ? held_listener.get () : std::weak_ptr<void>{};
    const bool listener_survived = !listener.expired ();
    const bool shutdown_pending = !shutdown.await_ready ();
    const bool run_pending = running.wait_for (0s) != std::future_status::ready;
    drain_release.set_value ();
    const auto exit = running.get ();
    const bool shutdown_completed =
      shutdown.await_ready ()
      && shutdown.result ().value ().outcome == termination_outcome_t::stopped;

    if (!worker_reached || !rollback_completed || !listener_survived || !shutdown_pending
        || !run_pending || exit != 1 || !shutdown_completed || !listener.expired ()) {
        std::cerr << "Stream startup rollback lifetime failed: worker_reached=" << worker_reached
                  << " rollback_completed=" << rollback_completed
                  << " listener_survived_rollback=" << listener_survived
                  << " shutdown_pending_at_rollback=" << shutdown_pending
                  << " run_pending_at_rollback=" << run_pending << " exit=" << exit
                  << " shutdown_completed=" << shutdown_completed
                  << " listener_released=" << listener.expired () << '\n';
        return 1;
    }
    // The shutdown has fixed a deadline, but the start failed.
    if (closed_linger != 0ms) {
        std::cerr << "Failed Stream startup closed its socket with linger="
                  << (closed_linger ? closed_linger->count () : -1) << " ms\n";
        return 1;
    }
    std::cout
      << "The Stream listener survived startup rollback and was released before run returned\n";
    return 0;
}

class failing_start_service_t final : public hosted_service_t
{
  public:
    failing_start_service_t (std::promise<void> &entered, std::shared_future<void> release) :
        _entered (entered), _release (std::move (release))
    {
    }

    task_t<void> start (service_provider_t &) override
    {
        _entered.set_value ();
        _release.wait ();
        throw std::runtime_error ("subsequent hosted service failed to start");
    }

    void stop () noexcept override {}

  private:
    std::promise<void> &_entered;
    std::shared_future<void> _release;
};

int shutdown_before_subsequent_service_start_failure ()
{
    using namespace std::chrono_literals;
    using access_t = runtime::stream_host_service_test_access_t;

    auto app = app_t::create ();
    auto control = std::make_shared<core_error_close_control_t> ();
    app.advanced ().services ().add_factory<core_error_close_session_t> (
      [control] (service_provider_t &) {
          return std::make_unique<core_error_close_session_t> (control);
      },
      service_lifetime_t::scoped);
    app.add_zlink_framework ()
      .add_stream_node ("subsequent-startup-failure")
      .bind (loopback_tcp_any_port)
      .register_session<core_error_close_session_t> ();

    std::promise<void> service_entered;
    std::promise<void> service_release;
    auto service_started = service_entered.get_future ();
    app.add_hosted_service (std::make_unique<failing_start_service_t> (
      service_entered, service_release.get_future ().share ()));

    std::promise<void> drain_reached;
    auto drained = drain_reached.get_future ();
    std::optional<std::chrono::milliseconds> closed_linger;
    const stream_startup_probe_scope_t probe (
      [&] (stream_startup_event_t event, std::weak_ptr<void> listener) {
          if (event == stream_startup_event_t::before_drain_listener)
              drain_reached.set_value ();
          else if (event == stream_startup_event_t::before_socket_close)
              closed_linger = access_t::core_linger (listener);
      });

    auto running = std::async (std::launch::async, [&] { return app.run (0, nullptr); });
    const bool service_reached = service_started.wait_for (3s) == std::future_status::ready;
    if (!service_reached) {
        service_release.set_value ();
        (void) running.get ();
        std::cerr << "Subsequent hosted service did not reach start\n";
        return 1;
    }
    auto shutdown = app.shutdown (5s);
    const bool drain_entered = drained.wait_for (3s) == std::future_status::ready;
    service_release.set_value ();
    const auto exit = running.get ();
    const bool shutdown_completed =
      shutdown.await_ready () && shutdown.result ()
      && shutdown.result ().value ().outcome == termination_outcome_t::stopped;
    if (!drain_entered || exit != 1 || !shutdown_completed || closed_linger != 0ms) {
        std::cerr << "Subsequent service startup failure kept shutdown deadline: drain_entered="
                  << drain_entered << " exit=" << exit
                  << " shutdown_completed=" << shutdown_completed
                  << " linger=" << (closed_linger ? closed_linger->count () : -1) << " ms\n";
        return 1;
    }
    std::cout << "Subsequent service startup failure closed Stream socket with linger=0 ms\n";
    return 0;
}

int stream_seal_before_start_prevents_accept ()
{
    auto builder = test::runtime_failure_builder ();
    builder.stream ("startup-sealed").bind (loopback_tcp_any_port).register_session ("session");
    auto stream_runtime = detail::stream_runtime_t::from (builder);
    service_collection_t services;
    auto provider = services.build_provider ();
    core_error_close_session_t session (std::make_shared<core_error_close_control_t> ());
    auto statuses = std::make_shared<runtime::listener_status_registry_t> ();
    runtime::stream_host_service_t host (
      std::make_shared<runtime::runtime_failure_collector_t> (), stream_runtime,
      stream_runtime.snapshots (),
      {{"session",
        [&session] (service_provider_t &) -> packet_stream_session_t & { return session; }}},
      std::chrono::seconds (30), nullptr, {}, statuses);
    bool accept_started = false;
    const stream_startup_probe_scope_t probe (
      [&] (stream_startup_event_t event, std::weak_ptr<void>) {
          if (event == stream_startup_event_t::accept_started)
              accept_started = true;
      });

    static_cast<runtime::hosted_service_lifecycle_t &> (host).seal_application_dispatch ();
    const auto started = host.start (provider).result ().has_value ();
    const bool status_published =
      statuses->find (listener_kind_t::stream, "startup-sealed").has_value ();
    host.stop ();
    if (!started || accept_started || status_published) {
        std::cerr << "Stream startup after seal failed: started=" << started
                  << " accept_started=" << accept_started
                  << " status_published=" << status_published << '\n';
        return 1;
    }
    std::cout << "Stream bind succeeded after seal without starting accept\n";
    return 0;
}

struct stream_lingers_t
{
    std::chrono::milliseconds running{-1};
    std::chrono::milliseconds drained{-1};
    std::chrono::milliseconds forced{-1};
    std::chrono::milliseconds closed{-1};
};

// Reads the linger of a STREAM socket at each step of a stop. The arguments are the time left when
// the sessions close and when the socket closes.
stream_lingers_t observe_stream_lingers (std::chrono::milliseconds at_drain,
                                         std::chrono::milliseconds at_close,
                                         bool force = false)
{
    using access_t = runtime::stream_host_service_test_access_t;
    auto builder = test::runtime_failure_builder ();
    builder.stream ("linger").bind (loopback_tcp_any_port).register_session ("session");
    auto stream_runtime = detail::stream_runtime_t::from (builder);
    service_collection_t services;
    auto provider = services.build_provider ();
    core_error_close_session_t session (std::make_shared<core_error_close_control_t> ());
    runtime::stream_host_service_t host (
      std::make_shared<runtime::runtime_failure_collector_t> (), stream_runtime,
      stream_runtime.snapshots (),
      {{"session",
        [&session] (service_provider_t &) -> packet_stream_session_t & { return session; }}},
      std::chrono::seconds (30));
    stream_lingers_t lingers;
    std::weak_ptr<void> listener;
    const stream_startup_probe_scope_t probe (
      [&] (stream_startup_event_t event, std::weak_ptr<void> observed) {
          if (event == stream_startup_event_t::before_drain_listener) {
              listener = observed;
              lingers.running = access_t::core_linger (observed);
          } else if (event == stream_startup_event_t::before_socket_close) {
              lingers.closed = access_t::core_linger (observed);
          }
      });

    host.start (provider).result ().value ();
    const auto deadline = std::chrono::steady_clock::now () + at_drain;
    host.begin_drain (deadline);
    (void) host.drain_sessions_until (deadline);
    lingers.drained = access_t::core_linger (listener);
    host.begin_drain (std::chrono::steady_clock::now () + at_close);
    if (force) {
        host.force_close_sessions ();
        lingers.forced = access_t::core_linger (listener);
    }
    host.stop ();
    return lingers;
}

int stream_linger_follows_the_stop ()
{
    using namespace std::chrono_literals;
    const auto report = [] (const char *stop, const stream_lingers_t &lingers) {
        std::cerr << "Unexpected STREAM linger in the " << stop
                  << " stop: running=" << lingers.running.count ()
                  << " drained=" << lingers.drained.count ()
                  << " forced=" << lingers.forced.count () << " closed=" << lingers.closed.count ()
                  << " ms\n";
        return 1;
    };
    const auto normal = observe_stream_lingers (60s, 60s);
    if (normal.running != 1s || normal.drained != 1s || normal.closed != 1s)
        return report ("normal", normal);
    // The remaining time only shrinks, so a loaded machine can't exceed these bounds.
    const auto late = observe_stream_lingers (900ms, 900ms);
    if (late.running != 1s || late.drained < 0ms || late.drained > 900ms || late.closed < 0ms
        || late.closed > 900ms)
        return report ("late", late);
    const auto expired = observe_stream_lingers (60s, 0ms);
    if (expired.drained != 1s || expired.closed != 0ms)
        return report ("expired", expired);
    const auto forced = observe_stream_lingers (60s, 60s, true);
    if (forced.drained != 1s || forced.forced != 0ms || forced.closed != 0ms)
        return report ("forced", forced);

    // The limit belongs to STREAM. Another listener keeps the whole remaining time.
    zlink::context_t context;
    zlink::router_socket_t router (context);
    runtime::apply_shutdown_linger (router, std::chrono::steady_clock::now () + 60s);
    const auto router_linger = router.options ().linger ();
    if (router_linger <= 1s || router_linger > 60s) {
        std::cerr << "Unexpected ROUTER linger=" << router_linger.count () << " ms\n";
        return 1;
    }
    std::cout << "The STREAM linger followed the normal, late, expired and forced stops\n";
    return 0;
}
#endif
} // namespace

#ifdef ZLINK_FRAMEWORK_TEST_CREATION_PROBE
int stream_startup_shutdown_cases ()
{
    const auto rollback = shutdown_before_stream_bind_failure ();
    const auto subsequent = shutdown_before_subsequent_service_start_failure ();
    const auto sealed = stream_seal_before_start_prevents_accept ();
    const auto linger = stream_linger_follows_the_stop ();
    return rollback | subsequent | sealed | linger;
}
#endif

int stream_core_shutdown_cases (metric_test::provider_t &metric_provider)
{
    using zlink::framework::framework_error_kind_t;
    using zlink::framework::stream_codec_t;
    using zlink::framework::detail::stream_header_flags_t;
    using zlink::framework::detail::stream_message_kind_t;

    /* A Core STREAM listener owns a poller that is stopped from the host
     * lifecycle thread. Closing the Core socket is not itself a portable
     * cross-thread poller wake-up, so stop must still join the listener within
     * the bounded poll interval. */
    zlink::framework::service_collection_t core_services;
    zlink::framework::handler_registry_t core_handlers;
    zlink::framework::serializer_registry_t core_serializers;
    zlink::framework::zlink_builder_t core_zlink =
      zlink::framework::test::runtime_failure_builder ();
    zlink::framework::detail::zlink_builder_access_t::bind_shared_core_context (
      core_zlink, std::make_shared<zlink::context_t> ());
    core_services.add_singleton<zlink::framework::detail::actor_gateway_runtime_t> ();
    core_services.add_factory<zlink::framework::session_actor_manager_t> (
      [] (zlink::framework::service_provider_t &provider) {
          return std::make_unique<zlink::framework::session_actor_manager_t> (
            provider.get_required<zlink::framework::detail::actor_gateway_runtime_t> ().manager ());
      },
      zlink::framework::service_lifetime_t::scoped);
    zlink::framework::zlink_framework_options_t core_options (core_services, core_handlers,
                                                              core_serializers, core_zlink);
    core_options.add_route_mesh ("core-stream-mesh")
      .set_routing_id (zlink::routing_id_t::from ("core-stream-node"))
      .listen (loopback_tcp_any_port);
    core_options.add_stream_node ("core-stream")
      .bind (loopback_tcp_any_port)
      .register_session ("core-session");
    core_options.apply ();
    for (const auto &registration :
         zlink::framework::detail::mesh_node_runtime_t::registrations (core_zlink)) {
        registration->core_context =
          zlink::framework::detail::zlink_builder_access_t::shared_core_context (core_zlink);
    }
    auto shutdown_session_control = std::make_shared<shutdown_session_control_t> ();
    core_services.add_factory<shutdown_failure_session_t> (
      [shutdown_session_control] (zlink::framework::service_provider_t &) {
          return std::make_unique<shutdown_failure_session_t> (shutdown_session_control);
      },
      zlink::framework::service_lifetime_t::scoped);
    auto core_provider = core_services.build_provider ();
    auto core_mesh =
      zlink::framework::detail::mesh_node_runtime_t::from (core_zlink, "core-stream-mesh");
    if (!core_mesh) {
        return 38;
    }
    core_mesh->bind_serializers (core_serializers);
    core_mesh->start ().result ().value ();
    auto core_stream_runtime = zlink::framework::detail::stream_runtime_t::from (core_zlink);
    auto core_listeners =
      std::make_shared<zlink::framework::runtime::listener_status_registry_t> ();
    zlink::framework::runtime::stream_host_service_t core_host (
      std::make_shared<zlink::framework::runtime::runtime_failure_collector_t> (),
      core_stream_runtime, core_stream_runtime.snapshots (),
      {{"core-session",
        [] (zlink::framework::service_provider_t &provider)
          -> zlink::framework::packet_stream_session_t & {
            return provider.get_required<shutdown_failure_session_t> ();
        }}},
      std::chrono::milliseconds{30'000}, core_mesh, {}, core_listeners);
    core_host.start (core_provider);
    const auto core_stream_endpoint =
      core_listeners->find (zlink::framework::listener_kind_t::stream, "core-stream")->endpoint;

    zlink::stream_connector::connector_options_t core_connector_options;
    core_connector_options.endpoint =
      listener_endpoint (*core_listeners, zlink::framework::listener_kind_t::stream, "core-stream");
    core_connector_options.connect_timeout = std::chrono::seconds (2);
    core_connector_options.reconnect.enabled = false;
    auto core_connector =
      zlink::stream_connector::connector_factory_t::create (core_connector_options);
    if (!core_connector.connect () || !shutdown_session_control->wait_connected ()) {
        core_host.stop ();
        core_mesh->stop ();
        return 292;
    }
    std::optional<zlink::stream_connector::result_t<std::vector<std::uint8_t>>>
      shutdown_request_result;
    std::thread shutdown_request_thread ([&] {
        shutdown_request_result =
          core_connector
            .request (zlink::stream_connector::packet_t{
              .name = "shutdown.blocked",
              .codec = zlink::stream_connector::codec_t::raw,
              .payload = zlink::message_t::from ("shutdown-payload").to_bytes ()})
            .timeout (std::chrono::seconds (3))
            .submit<std::vector<std::uint8_t>> ();
    });
    if (!shutdown_session_control->wait_packet_entered ()) {
        (void) core_connector.close ();
        shutdown_request_thread.join ();
        core_host.stop ();
        core_mesh->stop ();
        return 293;
    }

    std::promise<void> core_stop_entered_source;
    auto core_stop_entered = core_stop_entered_source.get_future ();
    std::promise<void> core_stop_completed_source;
    auto core_stop_completed = core_stop_completed_source.get_future ();
    const auto core_stop_started = std::chrono::steady_clock::now ();
    std::thread core_stop_thread ([&] {
        core_stop_entered_source.set_value ();
        core_host.stop ();
        core_stop_completed_source.set_value ();
    });
    core_stop_entered.wait ();
    const bool stop_overtook_packet =
      core_stop_completed.wait_for (std::chrono::milliseconds (100)) == std::future_status::ready;
    shutdown_session_control->release ();
    const bool core_stop_finished =
      core_stop_completed.wait_for (std::chrono::seconds (2)) == std::future_status::ready;
    core_stop_thread.join ();
    const auto core_stop_elapsed = std::chrono::duration_cast<std::chrono::milliseconds> (
      std::chrono::steady_clock::now () - core_stop_started);
    shutdown_request_thread.join ();
    (void) core_connector.close ();
    core_mesh->stop ();
    if (stop_overtook_packet || !core_stop_finished
        || core_stop_elapsed > std::chrono::seconds (2)) {
        return 294;
    }
    if (shutdown_session_control->connected () != 1) {
        return 295;
    }
    if (shutdown_session_control->packet_entered () != 1) {
        return 296;
    }
    if (shutdown_session_control->packet_terminal () != 1) {
        return 297;
    }
    if (shutdown_session_control->disconnected () != 1) {
        return 298;
    }
    if (shutdown_session_control->destroyed () != 1) {
        return 299;
    }
    if (shutdown_session_control->lifecycle ()
        != std::vector<std::string>{"connected", "packet-entered", "packet-terminal",
                                    "disconnected", "destroyed"}) {
        return 300;
    }

    /* Core error-frame close regression (stream_host_service self-deadlock
     * removal): a synchronously rejected Core request must (a) survive a
     * pre-suspension throw in the error-frame write without deadlocking on
     * the session gate, (b) flush the error frame to the peer before the
     * protocol close ends the stream, and (c) keep the session close
     * idempotent when the deferred error_reply_failed close and the
     * protocol_error close target the same peer. */
    zlink::framework::service_collection_t error_close_services;
    zlink::framework::handler_registry_t error_close_handlers;
    zlink::framework::serializer_registry_t error_close_serializers;
    zlink::framework::zlink_builder_t error_close_zlink =
      zlink::framework::test::runtime_failure_builder ();
    zlink::framework::detail::zlink_builder_access_t::bind_shared_core_context (
      error_close_zlink, std::make_shared<zlink::context_t> ());
    error_close_services.add_singleton<zlink::framework::detail::actor_gateway_runtime_t> ();
    error_close_services.add_factory<zlink::framework::session_actor_manager_t> (
      [] (zlink::framework::service_provider_t &provider) {
          return std::make_unique<zlink::framework::session_actor_manager_t> (
            provider.get_required<zlink::framework::detail::actor_gateway_runtime_t> ().manager ());
      },
      zlink::framework::service_lifetime_t::scoped);
    zlink::framework::zlink_framework_options_t error_close_options (
      error_close_services, error_close_handlers, error_close_serializers, error_close_zlink);
    error_close_options.add_route_mesh ("error-close-mesh")
      .set_routing_id (zlink::routing_id_t::from ("error-close-node"))
      .listen (loopback_tcp_any_port);
    error_close_options.add_stream_node ("error-close-stream")
      .bind (loopback_tcp_any_port)
      .register_session ("error-close-session");
    error_close_options.apply ();
    for (const auto &registration :
         zlink::framework::detail::mesh_node_runtime_t::registrations (error_close_zlink)) {
        registration->core_context =
          zlink::framework::detail::zlink_builder_access_t::shared_core_context (error_close_zlink);
    }
    auto error_close_control = std::make_shared<core_error_close_control_t> ();
    error_close_services.add_factory<core_error_close_session_t> (
      [error_close_control] (zlink::framework::service_provider_t &) {
          return std::make_unique<core_error_close_session_t> (error_close_control);
      },
      zlink::framework::service_lifetime_t::scoped);
    auto error_close_provider = error_close_services.build_provider ();
    auto error_close_mesh =
      zlink::framework::detail::mesh_node_runtime_t::from (error_close_zlink, "error-close-mesh");
    if (!error_close_mesh) {
        return 310;
    }
    error_close_mesh->bind_serializers (error_close_serializers);
    error_close_mesh->start ().result ().value ();
    auto error_close_runtime = zlink::framework::detail::stream_runtime_t::from (error_close_zlink);
    auto error_close_listeners =
      std::make_shared<zlink::framework::runtime::listener_status_registry_t> ();
    zlink::framework::runtime::stream_host_service_t error_close_host (
      std::make_shared<zlink::framework::runtime::runtime_failure_collector_t> (),
      error_close_runtime, error_close_runtime.snapshots (),
      {{"error-close-session",
        [] (zlink::framework::service_provider_t &provider)
          -> zlink::framework::packet_stream_session_t & {
            return provider.get_required<core_error_close_session_t> ();
        }}},
      std::chrono::milliseconds{30'000}, error_close_mesh, {}, error_close_listeners);
    error_close_host.start (error_close_provider);
    const auto error_close_stream_port = endpoint_port (listener_endpoint (
      *error_close_listeners, zlink::framework::listener_kind_t::stream, "error-close-stream"));

    const auto fail_error_close = [&] (int code) {
        zlink::framework::runtime::stream_host_core_test_faults ()
          .fail_core_error_frame_send.store (false, std::memory_order_release);
        error_close_host.stop ();
        error_close_mesh->stop ();
        return code;
    };

    /* A compressed request whose payload is not valid LZ4 input is rejected
     * synchronously with protocol_error while the session gate is held. */
    const auto make_bad_compressed_frame = [&] (std::uint64_t seq) {
        const zlink::framework::detail::stream_header_t bad_header (
          zlink::framework::detail::stream_message_kind_t::request, stream_codec_t::raw,
          zlink::framework::detail::stream_header_flags_t::has_request_seq
            | zlink::framework::detail::stream_header_flags_t::payload_compressed,
          seq, "error-close-probe");
        return make_native_stream_frame (error_close_runtime, bad_header,
                                         zlink::message_t::from (std::string ("this-is-not-lz4")));
    };

    /* (b) error -> close wire order: the error frame is submitted to the
     * Core socket lane before the close, so it must reach the peer before
     * the stream ends. */
    auto error_order_client = connect_loopback (error_close_stream_port);
    if (!error_order_client) {
        return fail_error_close (311);
    }
    send_native_bytes (error_order_client, make_bad_compressed_frame (7));
    const auto ordered_bytes = read_until_peer_close (error_order_client, std::chrono::seconds (5));
    close_native_client (error_order_client);
    if (!ordered_bytes) {
        return fail_error_close (312);
    }
    if (!contains_error_frame (error_close_runtime, *ordered_bytes, 7)) {
        return fail_error_close (313);
    }
    if (!error_close_control->wait_disconnected (1)) {
        return fail_error_close (314);
    }

    /* (a) pre-suspension throw in the error-frame write: the completion
     * observation runs inline in the rejecting context; the close must still
     * complete without self-deadlocking on the session gate. */
    zlink::framework::runtime::stream_host_core_test_faults ().fail_core_error_frame_send.store (
      true, std::memory_order_release);
    auto error_fault_client = connect_loopback (error_close_stream_port);
    if (!error_fault_client) {
        return fail_error_close (315);
    }
    send_native_bytes (error_fault_client, make_bad_compressed_frame (8));
    const auto faulted_bytes = read_until_peer_close (error_fault_client, std::chrono::seconds (5));
    close_native_client (error_fault_client);
    zlink::framework::runtime::stream_host_core_test_faults ().fail_core_error_frame_send.store (
      false, std::memory_order_release);
    if (!faulted_bytes) {
        /* No EOF within the deadline: the Core loop is stuck on the gate. */
        return fail_error_close (316);
    }
    if (contains_error_frame (error_close_runtime, *faulted_bytes, 8)) {
        /* The faulted write must not still deliver an error frame. */
        return fail_error_close (317);
    }
    if (!error_close_control->wait_disconnected (2)) {
        return fail_error_close (318);
    }

    /* (c) close idempotency: the deferred error_reply_failed close and the
     * protocol_error close hit the same peer; the duplicate must be a no-op,
     * so each connection observes exactly one disconnect. */
    std::this_thread::sleep_for (std::chrono::milliseconds (200));
    if (error_close_control->connected () != 2 || error_close_control->disconnected () != 2) {
        return fail_error_close (319);
    }

    /* Stop must stay bounded (no deadlocked Core loop left behind). */
    std::promise<void> error_close_stop_source;
    auto error_close_stopped = error_close_stop_source.get_future ();
    std::thread error_close_stop_thread ([&] {
        error_close_host.stop ();
        error_close_stop_source.set_value ();
    });
    const bool error_close_stop_finished =
      error_close_stopped.wait_for (std::chrono::seconds (5)) == std::future_status::ready;
    if (!error_close_stop_finished) {
        error_close_stop_thread.detach ();
        error_close_mesh->stop ();
        // The detached thread still uses error_close_host and the stop promise on this
        // stack. Leave without unwinding so nothing it touches is destroyed.
        std::cout.flush ();
        std::_Exit (320);
    }
    error_close_stop_thread.join ();
    error_close_mesh->stop ();
    const auto metric_data = metric_provider.collect ();
    try {
        metric_test::validate_metric_contract (metric_data);
        for (const auto &metric : metric_data) {
            if (metric.instrument_descriptor.name_ != "zlink.stream.connections.active")
                continue;
            for (const auto &point : metric.point_data_attr_) {
                const auto &sum =
                  opentelemetry::nostd::get<metric_test::sdk::SumPointData> (point.point_data);
                if (opentelemetry::nostd::get<double> (sum.value_) < 0)
                    throw std::runtime_error ("STREAM connection count underflow");
            }
        }
    }
    catch (const std::exception &error) {
        std::cerr << error.what () << '\n';
        return 321;
    }
    if (const auto result =
          expired_core_disconnect_not_found_does_not_report_or_stop_next_session ();
        result != 0)
        return result;
    return 0;
}
} // namespace zlink::framework::test::stream_framework
