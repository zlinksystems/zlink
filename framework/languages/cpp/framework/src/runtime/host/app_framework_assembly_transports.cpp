/* SPDX-License-Identifier: Elastic-2.0 */

#include "app_framework_assembly_steps.hpp"
#include <runtime/locations/location_repository.hpp>
#include "runtime/channels/channel_host_service.hpp"
#include "runtime/client_server/server_owner_registry.hpp"
#include "runtime/diagnostics/monitoring_runtime.hpp"
#include "runtime/handlers/handler_registry_runtime.hpp"
#include "runtime/http/http_host_service.hpp"
#include "runtime/locations/location_auto_connect_host_service.hpp"
#include "runtime/locations/location_runtime.hpp"
#include "runtime/mesh/mesh_node_host_service.hpp"
#include "runtime/streams/admission_queue_node.hpp"
#include "runtime/streams/stream_host_service.hpp"
#include "runtime/streams/stream_runtime.hpp"
#include "runtime/utils/weak_runtime_owner.hpp"
#include "app_runtime_status.hpp"
#include "runtime/mesh/mesh_node_runtime.hpp"
#include "runtime/spots/spot_runtime.hpp"
#include <algorithm>
#include <cstddef>
#include <typeindex>

namespace zlink::framework::detail
{

void acquire_handler_invocation_executor_host ();
void acquire_blocking_call_executor_host ();

} // namespace zlink::framework::detail

namespace zlink::framework::observation_detail
{
void acquire_runtime_observation_executor_host ();
}

namespace zlink::framework::detail
{

namespace
{

bool has_inbound_channel (const std::vector<channel_snapshot_t> &channels)
{
    for (const auto &channel : channels) {
        if (channel.server.enabled && !channel.server.bind_endpoints.empty ()) {
            return true;
        }
        if (channel.subscriber.enabled
            && (channel.subscriber.discovery || !channel.subscriber.connect_endpoints.empty ())) {
            return true;
        }
    }
    return false;
}

} // namespace

void app_state_t::framework_assembly_t::register_transport_services (
  runtime::location_runtime_t *location_runtime,
  service_provider_t &location_provider,
  const std::vector<channel_snapshot_t> &channel_snapshot,
  const std::vector<stream_snapshot_t> &stream_snapshot,
  std::optional<runtime::admission_queue::settings_t> &queue_settings,
  const mesh_nodes_t &mesh_nodes,
  runtime::mesh_node_host_service_t *mesh_node_service,
  const http_options_snapshot_t &http_snapshot,
  const registrations_t &callback_registrations,
  std::size_t first_framework_service)
{
    auto &options = _options;
    const auto &_state = _app_state;
    if (!_state->shared_dispatch_executors_configured) {
        acquire_handler_invocation_executor_host ();
        acquire_blocking_call_executor_host ();
        observation_detail::acquire_runtime_observation_executor_host ();
        _state->shared_dispatch_executors_configured = true;
    }
    const auto read_framework_state = [state = _state.get ()] {
        return state->runtime_state.load (std::memory_order_acquire);
    };
    auto server_owners = std::make_shared<runtime::client_server::server_owner_registry_t> (
      _state->zlink.message_bus (), location_runtime != nullptr,
      (options.*_client_server_advertise_hosts) (), _state->listener_statuses);
    std::shared_ptr<runtime::client_server::client_server_location_runtime_t> client_server_runtime;
    if (!_state->services.contains (std::type_index (typeid (client_server_runtime_t)))) {
        auto provider = _state->services.build_provider ();
        const auto store = provider.get<location_repository_t> ();
        client_server_runtime =
          std::make_shared<runtime::client_server::client_server_location_runtime_t> (
            _state->zlink.message_bus (), channel_snapshot, location_runtime,
            store ? &store->get () : nullptr, store ? &store->get () : nullptr, provider,
            _state->serializers, _state->handlers, read_framework_state,
            (options.*_client_server_advertise_hosts) (), _state->listener_statuses,
            _state->application_job_queue, server_owners);
        _state->services.add_factory<client_server_runtime_t> (
          [owner = std::weak_ptr (client_server_runtime)] (service_provider_t &) {
              return std::static_pointer_cast<client_server_runtime_t> (
                detail::lock_runtime_owner (owner));
          },
          service_lifetime_t::transient);
    }
    std::shared_ptr<runtime::fanout::fanout_location_runtime_t> fanout_runtime;
    const auto needs_fanout_runtime =
      std::any_of (channel_snapshot.begin (), channel_snapshot.end (), [] (const auto &channel) {
          return (channel.publisher.enabled && channel.publisher.discovery)
                 || (channel.subscriber.enabled && channel.subscriber.discovery);
      });
    if (location_runtime && needs_fanout_runtime
        && !_state->services.contains (std::type_index (typeid (fanout_runtime_t)))) {
        auto provider = _state->services.build_provider ();
        fanout_runtime = std::make_shared<runtime::fanout::fanout_location_runtime_t> (
          _state->zlink.message_bus (), channel_snapshot,
          provider.get_required<runtime::location_runtime_t> (),
          provider.get_required<location_repository_t> (),
          provider.get_required<location_repository_t> (), provider, _state->serializers,
          _state->handlers, read_framework_state, detail::handler_invocation_executor (),
          (options.*_fanout_advertise_hosts) (), _state->listener_statuses,
          _state->application_job_queue);
        _state->services.add_factory<fanout_runtime_t> (
          [owner = std::weak_ptr (fanout_runtime)] (service_provider_t &) {
              return std::static_pointer_cast<fanout_runtime_t> (
                detail::lock_runtime_owner (owner));
          },
          service_lifetime_t::transient);
    }
    if (mesh_node_service)
        mesh_node_service->on_routing_id_lost ([access = _state->status_access] {
            std::shared_lock lock (access->mutex);
            if (auto *state = access->state) {
                state->runtime_state.store (framework_runtime_state_t::error,
                                            std::memory_order_release);
                state->logging.create_logger ("zlink.framework.host")
                  .critical ("Another process holds the routing ID of this host in the new "
                             "Location Store");
            }
        });
    auto auto_connect_service = std::make_unique<runtime::location_auto_connect_host_service_t> (
      _state->monitoring->runtime_failures, _state->zlink.message_bus (), channel_snapshot,
      _state->handlers, _state->serializers, read_framework_state,
      (options.*_client_server_advertise_hosts) (), (options.*_fanout_advertise_hosts) (),
      options.route_mesh_client_channels (), mesh_nodes,
      [mesh_node_service] (location_write_intent_t intent, std::stop_token cancellation,
                           std::chrono::steady_clock::time_point deadline) {
          return mesh_node_service ? mesh_node_service->republish_after_store_recovery (
                                       intent, cancellation, deadline)
                                   : task_t<bool> (result_t<bool>::success (true));
      },
      std::move (client_server_runtime), std::move (fanout_runtime), _state->listener_statuses,
      server_owners);
    const auto *auto_connect = auto_connect_service.get ();
    auto_connect_service->bind_shutdown_delays (_state->delays);
    _state->startup_publication = [auto_connect] { return auto_connect->descriptors_published (); };
    _app.add_hosted_service (std::move (auto_connect_service));
    if (detail::has_inbound_channel (channel_snapshot)) {
        _app.add_hosted_service (std::make_unique<runtime::channel_host_service_t> (
          _state->monitoring->runtime_failures, _state->zlink.message_bus (), channel_snapshot,
          _state->handlers, _state->serializers, (options.*_client_server_advertise_hosts) (),
          _state->application_job_queue, _state->listener_statuses, std::move (server_owners)));
    }
    if (!stream_snapshot.empty ()) {
        if (!_state->stream_dispatch_executor_configured) {
            detail::acquire_stream_dispatch_executor ();
            _state->stream_dispatch_executor_configured = true;
        }
        auto stream_runtime = detail::stream_runtime_t::from (_state->zlink);
        auto stream_service = std::make_unique<runtime::stream_host_service_t> (
          _state->monitoring->runtime_failures, stream_runtime, stream_snapshot,
          options.stream_session_factories (), options.session_replacement_callback_timeout (),
          mesh_nodes.empty () ? nullptr : mesh_nodes.front (), stream_runtime.advertise_hosts (),
          _state->listener_statuses, _state->application_job_queue, _state->host_capacity,
          detail::zlink_builder_access_t::shared_core_context (_state->zlink));
        stream_service->bind_drain_flag (_state->draining);
        stream_service->bind_shutdown_cancellation (
          _state->termination_operation.cleanup_cancellation.get_token ());
        stream_service->bind_delay_owner (_state->delays);
        stream_service->bind_monitoring (_state->monitoring);
        if (queue_settings) {
            const auto queue_mesh = std::ranges::find_if (mesh_nodes, [&] (const auto &node) {
                return node->mesh_name () == queue_settings->mesh_name;
            });
            stream_service->bind_admission_queue (
              std::make_shared<runtime::admission_queue::queue_node_t> (
                std::move (*queue_settings), location_provider.get_required<route_client_t> (),
                *queue_mesh, *location_runtime));
        }
        _app.add_hosted_service (std::move (stream_service));
    }
    if (!http_snapshot.endpoints.empty ()) {
        _app.add_hosted_service (std::make_unique<runtime::http_host_service_t> (
          http_snapshot, _state->health, options.handler_coroutine_workers (),
          _state->listener_statuses));
    }
    finalize_framework_assembly (callback_registrations, first_framework_service);
}

void app_state_t::framework_assembly_t::finalize_framework_assembly (
  const registrations_t &callback_registrations, std::size_t first_framework_service)
{
    const auto &_state = _app_state;
    // Runtime services and application services share this registry. Validate
    // the completed catalog before any hosted service starts accepting messages.
    for (const auto &registration : callback_registrations) {
        registration->lane
          .run ([&] {
              for (const auto &[name, lifecycle] : registration->spot_state->spot_lifecycles) {
                  if (lifecycle.validate_dependencies)
                      lifecycle.validate_dependencies (_state->services);
              }
          })
          .get ();
    }
    if (!_state->shared_dispatch_executors_configured) {
        detail::acquire_handler_invocation_executor_host ();
        detail::acquire_blocking_call_executor_host ();
        observation_detail::acquire_runtime_observation_executor_host ();
        _state->shared_dispatch_executors_configured = true;
    }
    if (_state->framework_hosted_service_position) {
        const auto position = *_state->framework_hosted_service_position;
        std::rotate (_state->hosted_services.begin () + static_cast<std::ptrdiff_t> (position),
                     _state->hosted_services.begin ()
                       + static_cast<std::ptrdiff_t> (first_framework_service),
                     _state->hosted_services.end ());
    }
    _state->framework_applied = true;
}

} // namespace zlink::framework::detail
