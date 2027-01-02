/* SPDX-License-Identifier: Elastic-2.0 */
#pragma once

#ifdef ZLINK_FRAMEWORK_TEST_CREATION_PROBE
#include "runtime/fanout/publish_test_probe.hpp"
#endif
#include "runtime/channels/channel_runtime.hpp"
#include <runtime/locations/location_repository.hpp>
#include "runtime/channels/channel_runtime_manager.hpp"
#include "runtime/client_server/client_server_location_runtime.hpp"
#include "runtime/diagnostics/diagnostic_event_sink.hpp"
#include "runtime/diagnostics/diagnostic_stderr.hpp"
#include "runtime/fanout/fanout_location_runtime.hpp"
#include "runtime/handlers/handler_registry_runtime.hpp"
#include "runtime/locations/location_runtime.hpp"
#include "runtime/locations/store_location_resolvers.hpp"
#include "runtime/host/hosted_service_lifecycle.hpp"
#include "runtime/mesh/mesh_node_runtime.hpp"
#include "runtime/mesh/route_mesh_connection_policy.hpp"
#include "runtime/timers/async_delay.hpp"
#include "runtime/transport/listener_identity.hpp"
#include "runtime/dispatch/offload_executor.hpp"
#include "runtime/execution/task_result.hpp"

#include <zlink/framework/contracts/configuration/module.hpp>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstdlib>
#include <exception>
#include <functional>
#include <map>
#include <memory>
#include <mutex>
#include <set>
#include <stop_token>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

namespace zlink::framework::runtime
{

namespace location_auto_connect_detail
{

/* Location Store descriptors describe the transport identity. RouteMesh
 * service-wire admission uses its own plaintext identity, matching the
 * cross-language Store -> expected-peer projection. */
inline std::string to_service_wire_admission_identity (std::string_view descriptor_identity)
{
    return descriptor_identity == transport::plaintext_security_identity
             ? transport::default_security_identity
             : std::string (descriptor_identity);
}

} // namespace location_auto_connect_detail

/* Automatic RouteMesh discovery is a projection of the MeshNode descriptor.
 * It deliberately does not publish or consume a second peer-row model. */
class location_auto_connect_host_service_t final : public hosted_service_t,
                                                   public hosted_service_lifecycle_t
{
  public:
    location_auto_connect_host_service_t (
      std::shared_ptr<runtime_failure_collector_t> failures,
      message_bus_t bus,
      std::vector<channel_snapshot_t> channels,
      handler_registry_t &handlers,
      serializer_registry_t &serializers,
      std::function<framework_runtime_state_t ()> framework_state,
      std::map<std::string, std::string> client_server_advertise_hosts = {},
      std::map<std::string, std::string> fanout_publisher_advertise_hosts = {},
      std::set<std::string> route_mesh_client_channels = {},
      std::vector<std::shared_ptr<detail::mesh_node_runtime_t>> mesh_nodes = {},
      std::function<task_t<bool> (
        location_write_intent_t, std::stop_token, std::chrono::steady_clock::time_point)>
        republish_after_store_recovery = {},
      std::shared_ptr<client_server::client_server_location_runtime_t> client_server_runtime =
        nullptr,
      std::shared_ptr<fanout::fanout_location_runtime_t> fanout_runtime = nullptr,
      std::shared_ptr<listener_status_registry_t> listener_statuses = nullptr,
      std::shared_ptr<client_server::server_owner_registry_t> server_owners = {}) :
        hosted_service_lifecycle_t (std::move (failures)),
        _bus (std::move (bus)),
        _channels (std::move (channels)),
        _handlers (&handlers),
        _serializers (&serializers),
        _framework_state (std::move (framework_state)),
        _client_server_advertise_hosts (std::move (client_server_advertise_hosts)),
        _fanout_publisher_advertise_hosts (std::move (fanout_publisher_advertise_hosts)),
        _route_mesh_client_channels (std::move (route_mesh_client_channels)),
        _mesh_nodes (std::move (mesh_nodes)),
        _client_server (std::move (client_server_runtime)),
        _fanout (std::move (fanout_runtime)),
        _listener_statuses (std::move (listener_statuses)),
        _server_owners (std::move (server_owners)),
        _republish_after_store_recovery (std::move (republish_after_store_recovery))
    {
    }

    ~location_auto_connect_host_service_t () override
    {
        request_stop ();
        // Unlike stop(), destruction cannot return while a coroutine still
        // borrows this service, its loop iterators or its callback captures.
        if (_loop_finished) {
            const auto deadline = stop_deadline ();
            const auto remaining = std::chrono::duration_cast<std::chrono::milliseconds> (
              std::max (std::chrono::steady_clock::duration::zero (),
                        deadline - std::chrono::steady_clock::now ()));
            const auto finished =
              detail::observe_task_result_for (_loop_finished->task (), remaining, {});
            if (!finished && _runtime && _runtime->monitoring ()) {
                _runtime_failures->capture ([&] {
                    _runtime->monitoring ()->diagnostics_logger.warn (
                      "Location coordinator destructor is waiting for the loop to finish");
                });
            }
            _runtime_failures->capture ([&] { _loop_finished->task ().result ().value (); });
        }
        finish_stop (stop_deadline ());
    }

    // Teardown completes this with false if initial publication has not finished.
    task_t<bool> descriptors_published () const { return _startup_publication.task (); }

    void bind_shutdown_delays (const detail::delay_owner_t &delays) noexcept
    {
        _shutdown_delays = &delays;
    }

    bool participates_in_drain_propagation () const noexcept override { return true; }

    void begin_drain (std::chrono::steady_clock::time_point deadline) noexcept override
    {
        set_shutdown_deadline (deadline);
    }

    void force_close_sessions () noexcept override
    {
        _forced_shutdown.store (true, std::memory_order_release);
    }

    void seal_application_dispatch () noexcept override
    {
        if (_client_server && _client_server_started)
            _client_server->seal_application_dispatch ();
        if (_fanout)
            _fanout->seal_application_dispatch ();
    }

    bool wait_for_accepted_callbacks_until (
      std::chrono::steady_clock::time_point deadline) noexcept override
    {
        set_shutdown_deadline (deadline);
        const bool client_server_drained =
          !_client_server || !_client_server_started
          || _client_server->wait_for_accepted_callbacks_until (deadline);
        const bool fanout_drained =
          !_fanout || _fanout->wait_for_accepted_callbacks_until (deadline);
        return client_server_drained && fanout_drained;
    }

    void cancel_execution_waits () noexcept override
    {
        if (_client_server && _client_server_started)
            _client_server->expire_application ();
        if (_fanout)
            _fanout->expire_application ();
    }
    std::string running_application () override
    {
        std::string record;
        if (_client_server && _client_server_started)
            record += _client_server->running_application ();
        if (_fanout)
            record += _fanout->running_application ();
        return record;
    }

    void wait_for_application_return () noexcept override
    {
        set_shutdown_deadline (std::chrono::steady_clock::now ());
        if (_client_server && _client_server_started)
            while (!_client_server->wait_for_handlers_until (std::chrono::steady_clock::now ()
                                                             + std::chrono::seconds (30))) {
            }
        if (_fanout)
            _fanout->wait_for_accepted_callbacks_until (
              std::chrono::steady_clock::time_point::max ());
    }

    bool publish_descriptor_state (framework_runtime_state_t state) noexcept override
    {
        bool published = true;
        if (_client_server && _client_server_started)
            published = _client_server->publish_descriptor_state (state) && published;
        return published;
    }

    task_t<void> start (service_provider_t &services) override
    {
        detail::channel_runtime_manager_t manager = detail::channel_runtime_manager_t::from (_bus);
        manager.initialize_publisher_channels ();
        manager.initialize_client_channels ();
        manager.initialize_inbound_channels ();
        detail::channel_runtime_t::from (_bus).initialize_manual_channel_publishers ();

        const auto locations = services.get<location_runtime_t> ();
        _runtime = locations ? &locations->get () : nullptr;
        if (_runtime) {
            co_await register_descriptor_publisher (_stop_requested.get_token (),
                                                    has_channel_descriptor_publishers ());
            _store = &services.get_required<location_repository_t> ();
            _live_store = &services.get_required<live_location_reader_t> ();
            if (auto route_cache = services.get<store_location_resolvers_t> ())
                _route_cache = &route_cache->get ();
        }

        // The runtime decides from the channel configuration whether it has
        // ClientServer work; a Store is needed only for its server listeners
        // and automatic discovery.
        if (!_client_server)
            _client_server = std::make_shared<client_server::client_server_location_runtime_t> (
              _bus, _channels, _runtime, _store, _store, services, *_serializers, *_handlers,
              _framework_state, _client_server_advertise_hosts, _listener_statuses,
              std::shared_ptr<application_job_queue_t>{}, _server_owners);
        _client_server->start ();
        _client_server_started = !_client_server->empty ();

        if (!_runtime) {
            _startup_publication.complete (result_t<bool>::success (true));
            co_return;
        }

        const auto needs_fanout =
          std::any_of (_channels.begin (), _channels.end (), [] (const auto &channel) {
              return (channel.publisher.enabled && channel.publisher.discovery)
                     || (channel.subscriber.enabled && channel.subscriber.discovery);
          });
        if (needs_fanout) {
            if (!_fanout)
                _fanout = std::make_shared<fanout::fanout_location_runtime_t> (
                  _bus, _channels, *_runtime, *_store, *_store, services, *_serializers, *_handlers,
                  _framework_state, detail::handler_invocation_executor (),
                  _fanout_publisher_advertise_hosts, _listener_statuses);
            _fanout->start ();
        }
        co_await register_descriptor_publisher (_stop_requested.get_token ());

        std::set<std::string> configured_meshes;
        for (const auto &route_channel_id : manager.route_channel_ids ()) {
            auto &route = manager.get_route_channel (route_channel_id);
            configured_meshes.insert (route.router_channel_id ());
            const auto manual = route.manual_connections ();
            auto local_rid = route.routing_id ();
            std::optional<object_role_t> local_object_role;
            bool local_has_server_channel = false;
            for (const auto &mesh_node : _mesh_nodes) {
                if (mesh_node && mesh_node->mesh_name () == route.router_channel_id ()) {
                    if (!local_rid)
                        local_rid = mesh_node->routing_id ();
                    local_object_role = mesh_node->object_role ();
                    local_has_server_channel = !mesh_node->channel_weights ().empty ();
                    break;
                }
            }
            add_route_loop (route, std::move (local_rid), local_object_role,
                            local_has_server_channel, manual);
        }

        for (const auto &mesh_node : _mesh_nodes) {
            if (!mesh_node || configured_meshes.contains (mesh_node->mesh_name ()))
                continue;
            add_mesh_loop (mesh_node);
        }

        if (!_loops.empty ())
            detail::channel_runtime_t::from (_bus).mark_auto_connect_active ();
        for (auto &loop : _loops) {
            co_await _runtime->register_metric_scope ("mesh", loop.mesh_name);
            for (const auto &mesh_node : loop.mesh_nodes) {
                mesh_node->configure_peer_reconcile (_runtime->peer_reconcile_requester ());
                mesh_node->bind_channel_owners (_live_store->peer_owner_tracker ());
            }
            loop.recovering_from_store_failure = !_runtime->descriptor_publication_owner ();
        }
        const auto observed = _runtime->owner_lease_observation ();
        _loop_finished = std::make_shared<task_completion_source_t<void>> ();
        try {
            if (!infrastructure_executor ()->try_submit_internal ([this, observed] {
                    auto pending = finish_loop (run_loop (observed));
                    detail::observe_task_terminal (
                      pending, [finished = _loop_finished] (const result_t<void> &result) {
                          finished->complete (result);
                      });
                })) {
                throw framework_exception_t (framework_error_kind_t::shutting_down,
                                             "Location coordinator executor stopped");
            }
        }
        catch (...) {
            _loop_finished->complete (result_t<void>::success ());
            throw;
        }
        co_return;
    }

    void stop () noexcept override
    {
        const auto deadline = stop_deadline ();
        request_stop ();
        if (_loop_finished && !_runtime_failures->capture ([&] {
                const auto remaining = std::chrono::duration_cast<std::chrono::milliseconds> (
                  std::max (std::chrono::steady_clock::duration::zero (),
                            deadline - std::chrono::steady_clock::now ()));
                auto finished =
                  detail::observe_task_result_for (_loop_finished->task (), remaining, {});
                if (!finished) {
                    if (!current_shutdown_deadline ())
                        throw framework_exception_t (framework_error_kind_t::deadline_exceeded,
                                                     "Location coordinator stop timed out");
                    // Host relocation §14: an expired Shutdown deadline forces the stop and is
                    // not a failure of this service. The host still observes the cancelled loop
                    // before it releases the resources that the loop borrows.
                    finished.emplace (_loop_finished->task ().result ());
                }
                _runtime_failures->capture ([&] { finished->value (); });
            })) {
            // The loop still borrows its state and runtime pointers, but the
            // independent runtime producers and manual publishers can stop now.
            if (_client_server)
                _runtime_failures->capture ([&] { _client_server->stop (deadline); });
            stop_fanout (deadline);
            _runtime_failures->capture (
              [&] { detail::channel_runtime_t::from (_bus).close_manual_channel_publishers (); });
            return;
        }
        finish_stop (deadline);
    }

  private:
    friend struct location_auto_connect_test_access_t;
    struct target_t
    {
        std::string key;
        zlink::routing_id_t node_rid = zlink::routing_id_t::from (std::uint32_t{0});
        std::string endpoint;
        std::shared_ptr<const mesh_node_descriptor_t> original;
        std::uint64_t lifecycle_generation = 0;
        std::chrono::system_clock::time_point updated_at{};
        std::string security_identity;
        bool initiates_connection = true;
        bool accepting_work = true;
    };

    struct loop_t
    {
        std::string mesh_name;
        std::optional<zlink::routing_id_t> local_rid;
        std::string local_endpoint;
        std::optional<object_role_t> local_object_role;
        bool local_has_server_channel = false;
        std::map<std::string, target_t> active;
        std::map<std::string, target_t> last_desired;
        std::function<task_t<void> (target_t)> connect_target;
        std::function<task_t<void> (target_t)> disconnect_target;
        std::function<void (const target_t &)> disconnect_target_sync;
        std::optional<location_owner_token_t> published_owner;
        bool recovering_from_store_failure = false;
        std::optional<std::chrono::steady_clock::time_point> failure_started_at;
        std::optional<std::chrono::steady_clock::time_point> recovery_started_at;

        std::vector<std::shared_ptr<detail::mesh_node_runtime_t>> mesh_nodes;

        bool retains_admission (const zlink::routing_id_t &rid, std::uint64_t generation) const
        {
            return std::any_of (mesh_nodes.begin (), mesh_nodes.end (), [&] (const auto &node) {
                return node->retains_admission (rid, generation);
            });
        }

        void retire_ended_admission (const zlink::routing_id_t &rid, std::uint64_t generation) const
        {
            for (const auto &node : mesh_nodes)
                node->retire_ended_admission (rid, generation);
        }

        bool defer_missing_at (std::chrono::steady_clock::time_point scan_start,
                               std::chrono::steady_clock::duration ttl) const
        {
            return recovering_from_store_failure
                   || (recovery_started_at && scan_start - *recovery_started_at < ttl);
        }
    };

    void set_shutdown_deadline (std::chrono::steady_clock::time_point deadline) noexcept
    {
        std::lock_guard lock (_shutdown_deadline_mutex);
        _shutdown_deadline = deadline;
    }

    std::optional<std::chrono::steady_clock::time_point> current_shutdown_deadline () const noexcept
    {
        std::lock_guard lock (_shutdown_deadline_mutex);
        return _shutdown_deadline;
    }

    bool is_graceful_host_shutdown () const noexcept
    {
        if (_forced_shutdown.load (std::memory_order_acquire))
            return false;
        const auto deadline = current_shutdown_deadline ();
        return deadline && std::chrono::steady_clock::now () < *deadline;
    }

    std::chrono::steady_clock::time_point stop_deadline () const
    {
        if (const auto deadline = current_shutdown_deadline ())
            return *deadline;
        return std::chrono::steady_clock::now ()
               + (_runtime ? _runtime->options ().owner_lease_renew_timeout
                           : std::chrono::milliseconds::zero ());
    }

    void request_stop () noexcept
    {
        _runtime_failures->capture ([&] { _stop_requested.request_stop (); });
        // A coordinator publication can follow a periodic domain publication.
        // Cancel that existing owner too before waiting for the serial chain.
        if (_client_server)
            _client_server->request_stop ();
        if (_fanout)
            _fanout->request_stop ();
        _runtime_failures->capture (
          [&] { _startup_publication.complete (result_t<bool>::success (false)); });
        if (_runtime)
            _runtime->wake_owner_lease_observers ();
    }

    void stop_fanout (std::chrono::steady_clock::time_point deadline) noexcept
    {
        // Host relocation §14. The application has returned. Interrupt external
        // no-drop sends after receive loops close and before a publisher takes
        // the same mutex as its blocked send. The app owns this Core context.
        auto interrupt = [this] {
            if (!_forced_shutdown.load (std::memory_order_acquire) || _publishers_interrupted
                || !std::ranges::any_of (_channels, [] (const auto &channel) {
                       return channel.publisher.enabled && channel.publisher.no_drop;
                   }))
                return;
            if (auto context = detail::channel_runtime_t::from (_bus).core_context ()) {
#ifdef ZLINK_FRAMEWORK_TEST_CREATION_PROBE
                if (detail::before_publisher_context_shutdown)
                    detail::before_publisher_context_shutdown ();
#endif
                context->shutdown ();
                _publishers_interrupted = true;
            }
        };
        if (!_fanout)
            _runtime_failures->capture (interrupt);
        else if (_runtime_failures->capture ([&] { _fanout->stop (deadline, interrupt); }))
            _fanout.reset ();
    }

    void finish_stop (std::chrono::steady_clock::time_point deadline) noexcept
    {
        if (_client_server
            && _runtime_failures->capture ([&] { _client_server->stop (deadline); })) {
            _client_server_started = false;
            _client_server.reset ();
        }
        stop_fanout (deadline);
        disconnect_active_targets_sync ();
        std::erase_if (_loops, [] (const auto &loop) { return loop.active.empty (); });
        _runtime_failures->capture (
          [&] { detail::channel_runtime_t::from (_bus).close_manual_channel_publishers (); });
    }

    task_t<bool> disconnect_target_for_stop (loop_t &loop, target_t target) const
    {
        if (!loop.disconnect_target)
            co_return true;
        try {
            co_await loop.disconnect_target (std::move (target));
            co_return true;
        }
        catch (...) {
            _runtime_failures->report (std::current_exception ());
            co_return false;
        }
    }

    // Called only from finish_loop() on the coordinator coroutine so stop cleanup
    // stays asynchronous instead of blocking on a state lane turn.
    task_t<void> disconnect_active_targets_async ()
    {
        // Normal host Shutdown lets socket close drop peer routes instead of
        // disconnecting peers one by one (05-transport-liveness.ko.md §7).
        if (is_graceful_host_shutdown ()) {
            for (auto &loop : _loops)
                loop.active.clear ();
            co_return;
        }
        for (auto &loop : _loops) {
            for (auto it = loop.active.begin (); it != loop.active.end ();) {
                if (co_await disconnect_target_for_stop (loop, it->second))
                    it = loop.active.erase (it);
                else
                    ++it;
            }
        }
    }

    // Called only from finish_stop() on the external caller thread (stop() or
    // destructor) after the coordinator loop finishes, so synchronous stop() can
    // complete without waiting on background workers.
    void disconnect_active_targets_sync () noexcept
    {
        // Normal host Shutdown lets socket close drop peer routes instead of
        // disconnecting peers one by one (05-transport-liveness.ko.md §7).
        if (is_graceful_host_shutdown ()) {
            for (auto &loop : _loops)
                loop.active.clear ();
            return;
        }
        for (auto &loop : _loops) {
            std::erase_if (loop.active, [&] (const auto &entry) {
                return _runtime_failures->capture (
                  [&] { loop.disconnect_target_sync (entry.second); });
            });
        }
    }

    void trace_failure (std::string_view stage,
                        std::string_view mesh_name,
                        std::string_view endpoint,
                        std::string_view error) const noexcept
    {
        const auto *trace = std::getenv ("ZLINK_CPP_AUTO_CONNECT_TRACE");
        if (trace == nullptr || std::string_view (trace) == "0"
            || std::string_view (trace).empty ())
            return;
        const auto &monitoring = _runtime->monitoring ();
        const auto registration =
          monitoring
            ? detail::diagnostic_event_sink_t::log_registration (monitoring->diagnostics_logger)
            : 0;
        detail::format_diagnostic_stderr (
          [&] (std::ostream &line) {
              line << "zlink-cpp-auto-connect-trace stage=" << stage << " mesh=" << mesh_name;
              if (!endpoint.empty ())
                  line << " endpoint=" << endpoint;
              line << " error=" << error;
          },
          registration);
    }

    void add_loop (std::string mesh_name,
                   std::optional<zlink::routing_id_t> local_rid,
                   std::string local_endpoint,
                   std::optional<object_role_t> local_object_role,
                   bool local_has_server_channel,
                   std::function<task_t<void> (target_t)> connect_target,
                   std::function<task_t<void> (target_t)> disconnect_target,
                   std::function<void (const target_t &)> disconnect_target_sync)
    {
        loop_t loop;
        loop.mesh_name = std::move (mesh_name);
        // Mesh names are immutable. Match once at startup, outside the polling loop.
        for (const auto &node : _mesh_nodes)
            if (node && node->mesh_name () == loop.mesh_name)
                loop.mesh_nodes.push_back (node);
        loop.local_rid = std::move (local_rid);
        loop.local_endpoint = std::move (local_endpoint);
        loop.local_object_role = std::move (local_object_role);
        loop.local_has_server_channel = local_has_server_channel;
        loop.connect_target = std::move (connect_target);
        loop.disconnect_target = std::move (disconnect_target);
        loop.disconnect_target_sync = std::move (disconnect_target_sync);
        _loops.push_back (std::move (loop));
    }

    void add_route_loop (detail::route_channel_runtime_t &route,
                         std::optional<zlink::routing_id_t> local_rid,
                         std::optional<object_role_t> local_object_role,
                         bool local_has_server_channel,
                         const std::vector<std::string> &manual)
    {
        add_loop (
          route.router_channel_id (), std::move (local_rid), route.bind_endpoint (),
          local_object_role, local_has_server_channel,
          [this, &route, manual] (target_t target) {
              return update_route_target (this, &route, manual, std::move (target), false);
          },
          [this, &route, manual] (target_t target) {
              return update_route_target (this, &route, manual, std::move (target), true);
          },
          [this, &route, manual] (const target_t &target) {
              disconnect_route_target (this, route, manual, target);
          });
    }

    void add_mesh_loop (const std::shared_ptr<detail::mesh_node_runtime_t> &mesh_node)
    {
        add_loop (
          mesh_node->mesh_name (), mesh_node->routing_id (), mesh_node->listen_endpoint (),
          mesh_node->object_role (), !mesh_node->channel_weights ().empty (),
          [mesh_node] (target_t target) {
              return update_mesh_target (mesh_node, std::move (target), false);
          },
          [mesh_node] (target_t target) {
              return update_mesh_target (mesh_node, std::move (target), true);
          },
          [mesh_node] (const target_t &target) { disconnect_mesh_target (*mesh_node, target); });
    }

    // Stop is a synchronous compatibility boundary. These wrappers finish at
    // their owner turns and do not depend on the task completion dispatcher.
    static void disconnect_mesh_target (detail::mesh_node_runtime_t &node, const target_t &target)
    {
        if (target.initiates_connection)
            node.disconnect_peer (target.node_rid, target.endpoint, true);
        node.forget_peer (target.node_rid, target.endpoint);
    }

    static bool automatic_route_target (const std::vector<std::string> &manual,
                                        const target_t &target)
    {
        return target.initiates_connection
               && std::find (manual.begin (), manual.end (), target.endpoint) == manual.end ();
    }

    static void disconnect_route_target (location_auto_connect_host_service_t *service,
                                         detail::route_channel_runtime_t &route,
                                         const std::vector<std::string> &manual,
                                         const target_t &target)
    {
        const bool automatic = automatic_route_target (manual, target);
        for (const auto &node : service->_mesh_nodes) {
            if (!node || node->mesh_name () != route.router_channel_id ())
                continue;
            if (automatic && !service->is_graceful_host_shutdown ())
                node->disconnect_peer (target.node_rid, target.endpoint, true);
            node->forget_peer (target.node_rid, target.endpoint);
        }
        if (automatic && !service->is_graceful_host_shutdown ())
            (void) route.disconnect (target.node_rid, target.endpoint);
    }

    static task_t<void> update_mesh_target (std::shared_ptr<detail::mesh_node_runtime_t> node,
                                            target_t target,
                                            bool remove)
    {
        if (remove) {
            if (target.initiates_connection)
                co_await node->disconnect_peer_async (target.node_rid, target.endpoint, true);
            co_await node->forget_peer_async (target.node_rid, target.endpoint);
        } else {
            co_await node->expect_peer_async (target.node_rid, target.endpoint,
                                              target.lifecycle_generation,
                                              target.security_identity);
            if (target.initiates_connection)
                co_await node->connect_peer_async (target.node_rid, target.endpoint,
                                                   target.lifecycle_generation,
                                                   target.security_identity, true);
        }
    }

    static task_t<void> update_route_target (location_auto_connect_host_service_t *service,
                                             detail::route_channel_runtime_t *route,
                                             std::vector<std::string> manual,
                                             target_t target,
                                             bool remove)
    {
        const bool automatic = automatic_route_target (manual, target);
        for (const auto &node : service->_mesh_nodes) {
            if (!node)
                continue;
            const auto identity = co_await node->identity_async ();
            if (identity.first != route->router_channel_id ())
                continue;
            if (remove) {
                if (automatic && !service->is_graceful_host_shutdown ())
                    co_await node->disconnect_peer_async (target.node_rid, target.endpoint, true);
                co_await node->forget_peer_async (target.node_rid, target.endpoint);
            } else {
                // Manual routes still refresh admission, but retain their pipe.
                co_await node->expect_peer_async (target.node_rid, target.endpoint,
                                                  target.lifecycle_generation,
                                                  target.security_identity);
                if (target.initiates_connection)
                    co_await node->connect_peer_async (target.node_rid, target.endpoint,
                                                       target.lifecycle_generation,
                                                       target.security_identity, true);
            }
        }
        if (automatic) {
            if (remove) {
                if (!service->is_graceful_host_shutdown ())
                    (void) co_await route->disconnect_async (target.node_rid, target.endpoint);
            } else {
                (void) co_await route->connect_async (target.node_rid, target.endpoint);
            }
        }
    }

    task_t<void> finish_loop (task_t<void> pending)
    {
        std::exception_ptr failure;
        try {
            co_await pending;
        }
        catch (...) {
            failure = std::current_exception ();
        }
        // Completion transfers ownership to stop(). Until then only this
        // coroutine may mutate active targets, including after a stop timeout.
        if (_stop_requested.stop_requested ())
            co_await disconnect_active_targets_async ();
        if (failure)
            std::rethrow_exception (failure);
    }

    task_t<void> run_loop (std::uint64_t observed)
    {
        const auto stopped = _stop_requested.get_token ();
        const auto shutdown_deadline =
          _shutdown_delays ? _shutdown_delays->relocation_stop_token () : std::stop_token{};
        std::stop_callback stop_at_deadline (shutdown_deadline,
                                             [this] { _stop_requested.request_stop (); });
        struct scan_t
        {
            loop_t *loop;
            std::shared_ptr<const live_location_reader_t::mesh_sources_t> sources;
            bool defer_missing;
        };
        std::vector<scan_t> snapshots;
        snapshots.reserve (_loops.size ());
        while (!stopped.stop_requested ()) {
            for (auto &loop : _loops) {
                std::exception_ptr failure;
                try {
                    if (_shutdown_delays && _shutdown_delays->stop_deadline ())
                        co_return;
                    const auto deadline = std::chrono::steady_clock::now ()
                                          + _runtime->options ().owner_lease_renew_timeout;
                    const auto is_connected = [&loop] (const zlink::routing_id_t &rid,
                                                       std::uint64_t generation) {
                        return loop.retains_admission (rid, generation);
                    };
                    const bool defer_missing = loop.defer_missing_at (
                      std::chrono::steady_clock::now (), _runtime->options ().owner_lease_ttl);
                    const auto scan = co_await _live_store->observe_mesh_sources (
                      loop.mesh_name, deadline, stopped, is_connected);
                    if (stopped.stop_requested ()
                        || (_shutdown_delays && _shutdown_delays->stop_deadline ()))
                        co_return;
                    if (!defer_missing) {
                        _live_store->peer_owner_tracker ()->confirm_absence (loop.mesh_name,
                                                                             scan->read_identity);
                        for (const auto &mesh_node : loop.mesh_nodes)
                            mesh_node->retire_missing_manual_peer_admissions ();
                    }
                    std::shared_ptr<const live_location_reader_t::mesh_sources_t> descriptors{
                      scan, &scan->sources};
                    std::vector<std::string> object_hosts;
                    for (const auto &source : *descriptors)
                        if (source.descriptor.object_role == object_role_t::server)
                            object_hosts.push_back (source.descriptor.owner_id);
                    co_await _runtime->object_hosts_listed (loop.mesh_name,
                                                            std::move (object_hosts));
                    snapshots.push_back ({&loop, std::move (descriptors), defer_missing});
                    if (loop.local_rid) {
                        const auto refreshed = co_await observe_until (
                          _store->refresh_capacity_metrics (loop.mesh_name, *loop.local_rid),
                          deadline, stopped);
                        if (stopped.stop_requested ())
                            co_return;
                        refreshed.value ();
                    }
                }
                catch (...) {
                    failure = std::current_exception ();
                }
                if (stopped.stop_requested ()
                    || (_shutdown_delays && _shutdown_delays->stop_deadline ()))
                    co_return;
                if (failure)
                    co_await handle_loop_failure (&loop, failure);
            }
            // The completed scan informs isolation before publication opens the host.
            const auto [current, intent] = _runtime->descriptor_publication_observation (observed);
            observed = current;
            const auto owner = co_await republish_after_store_recovery (intent);
            const bool published = owner.has_value ();
            if (stopped.stop_requested ())
                co_return;
            for (auto &[loop, descriptors, defer_missing] : snapshots) {
                // Ordinary lease renewals also advance the observation counter.
                const auto &previous = loop->published_owner;
                if (owner
                    && (!previous || previous->owner_id != owner->owner_id
                        || previous->lease_generation != owner->lease_generation
                        || loop->recovering_from_store_failure)) {
                    if (stopped.stop_requested ()
                        || (_shutdown_delays && _shutdown_delays->stop_deadline ()))
                        co_return;
                    try {
                        auto latest = co_await _live_store->observe_mesh_sources (
                          loop->mesh_name,
                          std::chrono::steady_clock::now ()
                            + _runtime->options ().owner_lease_renew_timeout,
                          stopped, [loop] (const auto &rid, auto generation) {
                              return loop->retains_admission (rid, generation);
                          });
                        if (!defer_missing) {
                            _live_store->peer_owner_tracker ()->confirm_absence (
                              loop->mesh_name, latest->read_identity);
                            for (const auto &mesh_node : loop->mesh_nodes)
                                mesh_node->retire_missing_manual_peer_admissions ();
                        }
                        descriptors = {latest, &latest->sources};
                        loop->published_owner = owner;
                    }
                    catch (...) {
                        // Reconcile the first complete snapshot and retry the refresh next tick.
                        loop->published_owner.reset ();
                        trace_failure ("refresh", loop->mesh_name, {}, "snapshot unavailable");
                    }
                    if (stopped.stop_requested ()
                        || (_shutdown_delays && _shutdown_delays->stop_deadline ()))
                        co_return;
                }
                std::exception_ptr failure;
                try {
                    co_await reconcile (loop, std::move (descriptors), published, defer_missing);
                }
                catch (...) {
                    failure = std::current_exception ();
                }
                if (failure)
                    co_await handle_loop_failure (loop, failure);
            }
            snapshots.clear ();
            (void) co_await observe_until (
              _runtime->wait_for_owner_lease_change (observed),
              std::chrono::steady_clock::now () + _runtime->options ().polling_interval, stopped);
        }
    }

    task_t<void> handle_loop_failure (loop_t *state, std::exception_ptr failure)
    {
        auto &loop = *state;
        try {
            std::rethrow_exception (failure);
        }
        catch (const std::exception &error) {
            trace_failure ("tick", loop.mesh_name, {}, error.what ());
        }
        catch (...) {
            trace_failure ("tick", loop.mesh_name, {}, "unknown exception");
        }
        if (!loop.failure_started_at)
            loop.failure_started_at = std::chrono::steady_clock::now ();
        loop.recovering_from_store_failure = true;
        try {
            co_await retry_pending_targets (state);
        }
        catch (const std::exception &retry_error) {
            trace_failure ("recovery-failed", loop.mesh_name, {}, retry_error.what ());
        }
        catch (...) {
            trace_failure ("recovery-failed", loop.mesh_name, {}, "unknown exception");
        }
    }


    struct descriptor_publisher_state_t
    {
        std::mutex mutex;
        std::function<task_t<bool> (
          location_write_intent_t, std::stop_token, std::chrono::steady_clock::time_point)>
          mesh;
        std::weak_ptr<client_server::client_server_location_runtime_t> client_server;
        bool client_server_started = false;
        std::weak_ptr<fanout::fanout_location_runtime_t> fanout;
        bool has_fanout = false;
        bool registered = false;
    };

    bool has_channel_descriptor_publishers () const noexcept
    {
        return std::any_of (_channels.begin (), _channels.end (), [] (const auto &channel) {
            return channel.server.enabled
                   || (channel.publisher.enabled && channel.publisher.discovery);
        });
    }

    task_t<void> register_descriptor_publisher (std::stop_token owner_cancellation,
                                                bool force_register = false)
    {
        if (!_runtime)
            co_return;
        bool should_register = false;
        {
            std::lock_guard lock (_descriptor_publisher_state->mutex);
            if (_republish_after_store_recovery)
                _descriptor_publisher_state->mesh =
                  std::exchange (_republish_after_store_recovery, {});
            _descriptor_publisher_state->client_server = _client_server;
            _descriptor_publisher_state->client_server_started = _client_server_started;
            _descriptor_publisher_state->fanout = _fanout;
            _descriptor_publisher_state->has_fanout = static_cast<bool> (_fanout);
            const bool has_publishers = force_register
                                        || static_cast<bool> (_descriptor_publisher_state->mesh)
                                        || _descriptor_publisher_state->client_server_started
                                        || _descriptor_publisher_state->has_fanout;
            if (has_publishers && !_descriptor_publisher_state->registered) {
                _descriptor_publisher_state->registered = true;
                should_register = true;
            }
        }
        if (!should_register)
            co_return;
        auto state = _descriptor_publisher_state;
        try {
            co_await _runtime->set_descriptor_publisher (
              [state, owner_cancellation] (location_write_intent_t intent,
                                           std::stop_token cancellation,
                                           std::chrono::steady_clock::time_point deadline) {
                  return publish_descriptor_chain (state, owner_cancellation, intent, cancellation,
                                                   deadline);
              },
              owner_cancellation);
        }
        catch (...) {
            std::lock_guard lock (state->mutex);
            state->registered = false;
            throw;
        }
    }

    static task_t<bool>
    publish_descriptor_chain (std::shared_ptr<descriptor_publisher_state_t> state,
                              std::stop_token owner_cancellation,
                              location_write_intent_t intent,
                              std::stop_token cancellation,
                              std::chrono::steady_clock::time_point deadline)
    {
        if (owner_cancellation.stop_requested () || cancellation.stop_requested ())
            co_return false;
        std::function<task_t<bool> (location_write_intent_t, std::stop_token,
                                    std::chrono::steady_clock::time_point)>
          mesh;
        std::shared_ptr<client_server::client_server_location_runtime_t> client_server;
        bool client_server_started = false;
        std::shared_ptr<fanout::fanout_location_runtime_t> fanout;
        bool has_fanout = false;
        {
            std::lock_guard lock (state->mutex);
            mesh = state->mesh;
            client_server_started = state->client_server_started;
            if (client_server_started)
                client_server = state->client_server.lock ();
            has_fanout = state->has_fanout;
            if (has_fanout)
                fanout = state->fanout.lock ();
        }
        if (mesh) {
            const bool mesh_published = co_await mesh (intent, cancellation, deadline);
            if (!mesh_published || owner_cancellation.stop_requested ()
                || cancellation.stop_requested ())
                co_return false;
        }
        if (client_server_started) {
            if (!client_server)
                co_return false;
            const auto result = co_await observe_until (
              client_server->republish_after_store_recovery (intent), deadline, cancellation);
            if (!result || !result.value () || owner_cancellation.stop_requested ()
                || cancellation.stop_requested ())
                co_return false;
        }
        if (has_fanout) {
            if (!fanout)
                co_return false;
            // The domain stop token cancels the whole publication chain.
            // Coordinator-only cancellation would release a periodic successor
            // before request_stop() reaches the domain's stop source.
            const bool fanout_published =
              co_await fanout->republish_after_store_recovery (intent, deadline);
            if (!fanout_published || owner_cancellation.stop_requested ()
                || cancellation.stop_requested ())
                co_return false;
        }
        co_return true;
    }

    task_t<std::optional<location_owner_token_t>>
    republish_after_store_recovery (location_write_intent_t intent)
    {
        try {
            const auto stopped = _stop_requested.get_token ();
            // The host opens only after this publication, so it does not ask whether it is open.
            if (stopped.stop_requested () || !_runtime->descriptor_publication_owner ())
                co_return std::optional<location_owner_token_t>{};
            co_await register_descriptor_publisher (stopped);
            const auto deadline =
              std::chrono::steady_clock::now () + _runtime->options ().owner_lease_renew_timeout;
            const auto published =
              co_await _runtime->republish_descriptors (intent, stopped, deadline);
            if (published && !stopped.stop_requested ())
                _startup_publication.complete (result_t<bool>::success (true));
            co_return published;
        }
        catch (const std::exception &error) {
            if (const auto *failure = dynamic_cast<const framework_exception_t *> (&error);
                failure && failure->kind () == framework_error_kind_t::not_configured)
                _startup_publication.complete (
                  detail::result_access_t::failure<bool> (std::current_exception ()));
            _runtime->record_runtime_failure (error.what ());
            co_return std::optional<location_owner_token_t>{};
        }
    }


    task_t<void>
    reconcile (loop_t *state,
               std::shared_ptr<const live_location_reader_t::mesh_sources_t> descriptors,
               bool published,
               bool defer_missing = false)
    {
        auto &loop = *state;
        const bool was_recovering = loop.recovering_from_store_failure;
        if (!published) {
            loop.recovering_from_store_failure = true;
            co_await retry_pending_targets (state);
            co_return;
        }
        if (was_recovering) {
            loop.recovering_from_store_failure = false;
            loop.failure_started_at.reset ();
            loop.recovery_started_at = std::chrono::steady_clock::now ();
            if (_route_cache)
                co_await _route_cache->invalidate_all_routes_after_store_recovery_async ();
        }

        if (_stop_requested.stop_requested ())
            co_return;
        auto desired = select_endpoint_winners (compute_desired (loop, std::move (descriptors)));
        loop.last_desired.clear ();
        for (const auto &[key, target] : desired) {
            if (target.accepting_work)
                loop.last_desired.emplace (key, target);
        }
        std::set<std::string> claimed;
        for (const auto &[_, target] : desired)
            claimed.insert (target.endpoint);
        // Only registrations still held by the binding block another RID.
        std::set<std::string> reserved;
        for (auto it = loop.active.begin (); it != loop.active.end ();) {
            if (_stop_requested.stop_requested ())
                co_return;
            const auto next = desired.find (it->first);
            if (next == desired.end ()) {
                const auto &previous = it->second;
                // MeshNode §7.1: replacement takes precedence over retention, on either side.
                if (!claimed.contains (previous.endpoint)
                    && (defer_missing || was_recovering
                        || loop.retains_admission (previous.node_rid,
                                                   previous.lifecycle_generation))) {
                    if (!defer_missing && !was_recovering)
                        loop.retire_ended_admission (previous.node_rid,
                                                     previous.lifecycle_generation);
                    ++it;
                    continue;
                }
                if (co_await disconnect (state, it->second))
                    it = loop.active.erase (it);
                else {
                    reserved.insert (previous.endpoint);
                    ++it;
                }
                if (_stop_requested.stop_requested ())
                    co_return;
            } else {
                if (next->second.endpoint != it->second.endpoint)
                    reserved.insert (it->second.endpoint);
                ++it;
            }
        }
        for (const auto &[key, target] : desired) {
            if (_stop_requested.stop_requested ())
                co_return;
            const auto current = loop.active.find (key);
            if (current == loop.active.end ()) {
                /* Draining removes a descriptor from new-work selection, but
                 * an existing pipe remains the owner of requests admitted
                 * before that transition. A host that observes only the
                 * draining row must not create a new connection. */
                if (!target.accepting_work)
                    continue;
                if (reserved.contains (target.endpoint))
                    continue;
                co_await connect (state, target);
                if (_stop_requested.stop_requested ()) {
                    if (!is_graceful_host_shutdown ()) {
                        if (!co_await disconnect_target_for_stop (loop, target))
                            loop.active[key] = target;
                    }
                    co_return;
                }
                loop.active[key] = target;
            } else if (current->second.endpoint != target.endpoint
                       || current->second.original->owner_id != target.original->owner_id
                       || current->second.lifecycle_generation != target.lifecycle_generation) {
                if (co_await disconnect (state, current->second))
                    loop.active.erase (current);
                /* A descriptor replacement is a two-phase lifecycle change.
                 * The disconnect command only schedules physical pipe
                 * teardown in the binding runtime. Connecting the new
                 * generation in this same tick can therefore create two
                 * pipes with one routing ID before the old pipe has been
                 * removed. Keep the key absent and let the next tick create
                 * the replacement after the teardown has progressed. */
                if (_stop_requested.stop_requested ())
                    co_return;
            } else {
                /* A connect submission can be rejected while the previous
                 * same-endpoint RID is still closing. Keep reconciling the
                 * selected descriptor until the physical intent exists. */
                co_await connect (state, target);
            }
        }
    }


    static std::map<std::string, target_t>
    compute_desired (const loop_t &loop,
                     std::shared_ptr<const live_location_reader_t::mesh_sources_t> originals)
    {
        const auto &descriptors = *originals;
        std::map<std::string, target_t> desired;
        const auto local =
          loop.local_rid
            ? std::find_if (descriptors.begin (), descriptors.end (),
                            [&loop] (const auto &source) {
                                const auto &descriptor = source.descriptor;
                                return source.available () && descriptor.mesh_name == loop.mesh_name
                                       && descriptor.rid.to_hex () == loop.local_rid->to_hex ();
                            })
            : descriptors.end ();
        for (const auto &source : descriptors) {
            const auto &descriptor = source.descriptor;
            if (!source.available () || descriptor.mesh_name != loop.mesh_name
                || descriptor.endpoint.empty ()
                || (loop.local_rid && descriptor.rid.to_hex () == loop.local_rid->to_hex ())
                || descriptor.state == framework_runtime_state_t::stopped
                || descriptor.state == framework_runtime_state_t::error)
                continue;
            const auto remote_has_server_channel = !descriptor.channel_weights.empty ();
            if (loop.local_object_role
                && mesh::route_mesh_connection_not_required (
                  *loop.local_object_role, loop.local_has_server_channel, descriptor.object_role,
                  remote_has_server_channel))
                continue;
            if (!loop.local_object_role && local != descriptors.end ()
                && mesh::route_mesh_connection_not_required (local->descriptor, descriptor))
                continue;
            /* Both sides retain the discovery expectation so inbound
             * admission can validate endpoint and security. Only the lower
             * RID starts the physical connection. */
            const auto initiates_connection =
              loop.local_endpoint.empty () || !loop.local_rid
              || loop.local_rid->to_hex () < descriptor.rid.to_hex ();
            const auto key = descriptor.rid.to_hex ();
            desired.emplace (
              key, target_t{key, descriptor.rid, descriptor.endpoint,
                            std::shared_ptr<const mesh_node_descriptor_t> (originals, &descriptor),
                            descriptor.lifecycle_generation, descriptor.updated_at,
                            location_auto_connect_detail::to_service_wire_admission_identity (
                              descriptor.security_identity),
                            initiates_connection,
                            descriptor.state != framework_runtime_state_t::draining});
        }
        return desired;
    }

    static bool supersedes_endpoint_target (const target_t &candidate, const target_t &current)
    {
        if (candidate.accepting_work != current.accepting_work)
            return candidate.accepting_work;
        if (candidate.updated_at != current.updated_at)
            return candidate.updated_at > current.updated_at;
        if (candidate.original->lease_generation != current.original->lease_generation)
            return candidate.original->lease_generation > current.original->lease_generation;
        if (candidate.lifecycle_generation != current.lifecycle_generation)
            return candidate.lifecycle_generation > current.lifecycle_generation;
        return candidate.key > current.key;
    }

    static std::map<std::string, target_t>
    select_endpoint_winners (const std::map<std::string, target_t> &desired)
    {
        std::map<std::string, target_t> by_endpoint;
        for (const auto &[_, target] : desired) {
            const auto current = by_endpoint.find (target.endpoint);
            if (current == by_endpoint.end ()
                || supersedes_endpoint_target (target, current->second)) {
                by_endpoint.insert_or_assign (target.endpoint, target);
            }
        }

        std::map<std::string, target_t> winners;
        for (auto &[_, target] : by_endpoint)
            winners.emplace (target.key, std::move (target));
        return winners;
    }

    static std::set<std::string> active_endpoints (const loop_t &loop)
    {
        std::set<std::string> endpoints;
        for (const auto &[_, target] : loop.active)
            endpoints.insert (target.endpoint);
        return endpoints;
    }

    task_t<void> retry_pending_targets (loop_t *state)
    {
        auto &loop = *state;
        if (!loop.failure_started_at
            || std::chrono::steady_clock::now () - *loop.failure_started_at
                 > _runtime->options ().store_failure_grace)
            co_return;
        // A failed release leaves the old RID active even though the most
        // recent descriptor list names a different RID for its endpoint.
        std::optional<std::set<std::string>> reserved;
        for (const auto &[key, target] : loop.last_desired) {
            if (_stop_requested.stop_requested ())
                co_return;
            if (loop.active.contains (key))
                continue;
            if (!reserved)
                reserved = active_endpoints (loop);
            if (!reserved->contains (target.endpoint)) {
                co_await connect (state, target);
                if (_stop_requested.stop_requested ()) {
                    if (!is_graceful_host_shutdown ()) {
                        if (!co_await disconnect_target_for_stop (loop, target))
                            loop.active[key] = target;
                    }
                    co_return;
                }
                loop.active[key] = target;
            }
        }
    }

    static task_t<void> connect (loop_t *loop, target_t target)
    {
        if (loop->connect_target)
            return loop->connect_target (std::move (target));
        return task_t<void> (result_t<void>::success ());
    }

    task_t<bool> disconnect (loop_t *loop, target_t target) const
    {
        try {
            if (loop->disconnect_target && !is_graceful_host_shutdown ())
                co_await loop->disconnect_target (std::move (target));
            co_return true;
        }
        catch (...) {
            // This is a transport failure, not a Store outage. The same active
            // target participates in the next normal reconciliation.
            _runtime_failures->report_diagnostic (std::current_exception ());
            co_return false;
        }
    }

    message_bus_t _bus;
    std::vector<channel_snapshot_t> _channels;
    handler_registry_t *_handlers;
    serializer_registry_t *_serializers;
    const std::function<framework_runtime_state_t ()> _framework_state;
    std::map<std::string, std::string> _client_server_advertise_hosts;
    std::map<std::string, std::string> _fanout_publisher_advertise_hosts;
    std::set<std::string> _route_mesh_client_channels;
    std::vector<std::shared_ptr<detail::mesh_node_runtime_t>> _mesh_nodes;
    location_runtime_t *_runtime = nullptr;
    location_repository_t *_store = nullptr;
    live_location_reader_t *_live_store = nullptr;
    store_location_resolvers_t *_route_cache = nullptr;
    const detail::delay_owner_t *_shutdown_delays = nullptr;
    mutable std::mutex _shutdown_deadline_mutex;
    std::optional<std::chrono::steady_clock::time_point> _shutdown_deadline;
    std::atomic_bool _forced_shutdown{false};
    bool _publishers_interrupted = false;
    std::stop_source _stop_requested;
    std::shared_ptr<task_completion_source_t<void>> _loop_finished;
    task_completion_source_t<bool> _startup_publication;
    std::vector<loop_t> _loops;
    std::shared_ptr<client_server::client_server_location_runtime_t> _client_server;
    bool _client_server_started = false;
    std::shared_ptr<fanout::fanout_location_runtime_t> _fanout;
    std::shared_ptr<listener_status_registry_t> _listener_statuses;
    std::shared_ptr<client_server::server_owner_registry_t> _server_owners;
    std::function<task_t<bool> (
      location_write_intent_t, std::stop_token, std::chrono::steady_clock::time_point)>
      _republish_after_store_recovery;
    std::shared_ptr<descriptor_publisher_state_t> _descriptor_publisher_state =
      std::make_shared<descriptor_publisher_state_t> ();
};

} // namespace zlink::framework::runtime
