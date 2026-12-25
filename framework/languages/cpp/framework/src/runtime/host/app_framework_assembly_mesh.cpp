/* SPDX-License-Identifier: Elastic-2.0 */

#include "app_framework_assembly_steps.hpp"
#include <runtime/locations/location_repository.hpp>
#include "runtime/actors/actor_gateway_runtime.hpp"
#include "runtime/channels/channel_runtime.hpp"
#include "runtime/channels/channel_runtime_manager.hpp"
#include "runtime/configuration/endpoint_connections.hpp"
#include "runtime/configuration/service_scope.hpp"
#include "runtime/diagnostics/monitoring_runtime.hpp"
#include "runtime/locations/location_lifecycle.hpp"
#include "runtime/locations/location_runtime.hpp"
#include "runtime/locations/store_location_resolvers.hpp"
#include "runtime/mesh/mesh_node_host_service.hpp"
#include "runtime/stateful/public_store_adapters.hpp"
#include "runtime/utils/weak_runtime_owner.hpp"
#include "runtime/spots/spot_runtime.hpp"
#include "app_framework_assembly_internal.hpp"
#include "app_runtime_status.hpp"
#include <algorithm>
#include <typeindex>

namespace zlink::framework::detail
{

void app_state_t::framework_assembly_t::bind_mesh_registrations (
  registrations_t &mesh_node_registrations,
  const std::shared_ptr<zlink::context_t> &shared_core_context)
{
    const auto &_state = _app_state;
    for (const auto &registration : mesh_node_registrations) {
        registration->lane
          .run ([&] {
              registration->core_context = shared_core_context;
              registration->application_jobs = _state->application_job_queue;
          })
          .get ();
    }
}

void app_state_t::framework_assembly_t::bind_manual_service_topology (
  registrations_t &mesh_node_registrations,
  channel_runtime_t &channel_runtime,
  channel_runtime_manager_t &channel_runtime_manager)
{
    auto &options = _options;
    const auto &_state = _app_state;
    _state->has_manual_service_topology = [options, mesh_node_registrations, channel_runtime,
                                           channel_runtime_manager] () mutable {
        const auto has_manual_endpoints = [] (const auto &channel_connections) {
            return detail::endpoint_connections_runtime_t::has_connections (
              channel_connections.second);
        };
        if (std::ranges::any_of (options.client_endpoint_connections (), has_manual_endpoints)
            || std::ranges::any_of (options.subscriber_endpoint_connections (),
                                    has_manual_endpoints)
            || std::ranges::any_of (channel_runtime.channel_snapshots (), [] (const auto &channel) {
                   return channel.publisher.enabled && !channel.publisher.discovery;
               })) {
            return true;
        }
        for (const auto &registration : mesh_node_registrations) {
            if (registration->lane.run ([&] { return !registration->peer_connections.empty (); })
                  .get ())
                return true;
        }
        for (const auto &route_id : channel_runtime_manager.route_channel_ids ()) {
            if (!channel_runtime_manager.get_route_channel (route_id)
                   .manual_connections ()
                   .empty ()) {
                return true;
            }
        }
        return false;
    };
}

void app_state_t::framework_assembly_t::bind_spot_runtime (
  const mesh_assembly_t &mesh, const std::shared_ptr<monitoring_runtime_state_t> &monitoring_state)
{
    auto &options = _options;
    const auto &_state = _app_state;
    const auto location_runtime = mesh.location_runtime;
    auto &channel_runtime = mesh.channel_runtime;
    auto &mesh_node_registrations = mesh.mesh_node_registrations;
    const auto &application_mesh_name = mesh.application_mesh_name;
    {
        auto provider = _state->services.build_provider ();
        const auto spot_resolver = location_runtime
                                     ? detail::service_scope_access_t::get_required_shared<
                                         runtime::spot_address_resolver_t> (provider)
                                     : nullptr;
        if (location_runtime) {
            channel_runtime.bind_spot_address_resolver (spot_resolver);
            provider.get_required<runtime::store_location_resolvers_t> ().set_actor_mesh_name (
              application_mesh_name);
        }
        auto route_client = provider.get_required<route_client_t> ();
        for (const auto &registration : mesh_node_registrations) {
            registration->spot_state->dispatch = options.configure_dispatch ();
            registration->spot_state->worker_options = options.worker ();
            registration->spot_state->monitoring = monitoring_state;
            detail::spot_node_runtime_t spot_runtime (registration->spot_state);
            spot_runtime.set_message_follow_duration (
              options.location_options ().message_follow_duration);
            if (_state->services.contains (
                  std::type_index (typeid (runtime::stateful::relocation_store_port_t)))) {
                auto &relocations =
                  provider.get_required<runtime::stateful::relocation_store_port_t> ();
                spot_runtime.bind_relocation_store (
                  std::shared_ptr<runtime::stateful::relocation_store_port_t> (
                    &relocations, [] (auto *) noexcept {}));
            }
            if (_state->services.contains (
                  std::type_index (typeid (runtime::stateful::authority_relocation_port_t)))) {
                auto &authority =
                  provider.get_required<runtime::stateful::authority_relocation_port_t> ();
                spot_runtime.bind_relocation_authority (
                  std::shared_ptr<runtime::stateful::authority_relocation_port_t> (
                    &authority, [] (auto *) noexcept {}));
            }
            if (location_runtime)
                spot_runtime.bind_location_lifecycle (
                  provider.get_required<runtime::location_lifecycle_t> ());
            spot_runtime.bind_spot_location_resolver (spot_resolver);
            spot_runtime.bind_drain_flag (_state->draining);
            spot_runtime.bind_host_lifecycle ([access = _state->status_access] {
                std::shared_lock lock (access->mutex);
                detail::host_lifecycle_snapshot_t snapshot;
                if (!access->state) {
                    snapshot.phase = framework_runtime_state_t::stopped;
                    return snapshot;
                }
                snapshot.phase = access->state->runtime_state.load (std::memory_order_acquire);
                auto &operation = access->state->termination_operation;
                std::lock_guard operation_lock (operation.mutex);
                snapshot.shutdown_deadline = operation.deadline_at;
                if (operation.started)
                    snapshot.cleanup_cancellation = operation.cleanup_cancellation.get_token ();
                return snapshot;
            });
            spot_runtime.set_route_client (route_client);
            spot_runtime.bind_service_provider (provider);
        }
    }
}

void app_state_t::framework_assembly_t::register_spot_services (const mesh_assembly_t &mesh)
{
    const auto &_state = _app_state;
    auto &mesh_node_registrations = mesh.mesh_node_registrations;
    const auto &application_mesh_registration = mesh.application_mesh_registration;
    if (!mesh_node_registrations.empty ()
        && !_state->services.contains (std::type_index (typeid (spot_manager_t)))) {
        _state->services.add_singleton<spot_manager_t> (std::make_unique<spot_manager_t> (
          detail::spot_node_runtime_t ((*application_mesh_registration)->spot_state).manager ()));
    }
    if (!mesh_node_registrations.empty ()
        && !_state->services.contains (std::type_index (typeid (spot_publisher_client_t)))) {
        auto provider = _state->services.build_provider ();
        _state->services.add_singleton<spot_publisher_client_t> (
          std::make_unique<spot_publisher_client_t> (provider.get_required<spot_manager_t> (),
                                                     _state->serializers));
    }
}

void app_state_t::framework_assembly_t::start_mesh_assembly (
  const mesh_assembly_t &assembly,
  mesh_nodes_t &mesh_nodes,
  runtime::mesh_node_host_service_t *&mesh_node_service)
{
    auto &options = _options;
    const auto &_state = _app_state;
    auto &actor_gateway_runtime = assembly.actor_gateway_runtime;
    const auto location_runtime = assembly.location_runtime;
    auto &mesh_node_registrations = assembly.mesh_node_registrations;
    if (!mesh_node_registrations.empty ()) {
        bind_mesh_membership (assembly);
        // Copy, not move: configure_instance_spot later binds the Instance Spot
        // target selector through these registrations.
        auto mesh_service = std::make_unique<runtime::mesh_node_host_service_t> (
          _state->monitoring->runtime_failures, mesh_node_registrations, _state->serializers,
          _state->handlers, options.dispatch_options (), _state->listener_statuses,
          _state->application_job_queue);
        mesh_node_service = mesh_service.get ();
        mesh_nodes = mesh_service->nodes ();
        _state->route_mesh_nodes = mesh_nodes;
        auto provider = _state->services.build_provider ();

        std::shared_ptr<runtime::stateful::authority_relocation_port_t> relocation_authority;
        std::shared_ptr<runtime::stateful::relocation_store_port_t> relocation_store;
        std::shared_ptr<runtime::stateful::aggregate_authority_port_t>
          aggregate_relocation_authority;
        if (_state->services.contains (
              std::type_index (typeid (runtime::stateful::authority_relocation_port_t)))
            && _state->services.contains (
              std::type_index (typeid (runtime::stateful::relocation_store_port_t)))) {
            relocation_authority = std::shared_ptr<runtime::stateful::authority_relocation_port_t> (
              &provider.get_required<runtime::stateful::authority_relocation_port_t> (),
              [] (auto *) noexcept {});
            relocation_store = std::shared_ptr<runtime::stateful::relocation_store_port_t> (
              &provider.get_required<runtime::stateful::relocation_store_port_t> (),
              [] (auto *) noexcept {});
            aggregate_relocation_authority =
              std::make_shared<runtime::stateful::public_aggregate_authority_adapter_t> (
                provider.get_required<location_repository_t> ());
        }
        for (const auto &mesh_node : mesh_nodes) {
            mesh_node->bind_delay_owner (_state->delays);
            if (location_runtime)
                mesh_node->configure_session_route_owner (
                  [location_runtime] { return location_runtime->current_owner_token (); });
            if (relocation_authority && relocation_store) {
                const auto location_options = options.location_options ();
                runtime::stateful::relocation_limits_t relocation_limits;
                relocation_limits.outbound_units = location_options.max_active_outbound_relocations;
                relocation_limits.inbound_units = location_options.max_active_inbound_relocations;
                relocation_limits.capture_callbacks =
                  location_options.max_concurrent_relocation_captures;
                relocation_limits.restore_callbacks =
                  location_options.max_concurrent_relocation_restores;
                relocation_limits.payload_chunk_limit_bytes =
                  location_options.relocation_payload_chunk_limit_bytes;
                relocation_limits.in_flight_payload_budget_bytes =
                  location_options.relocation_in_flight_payload_budget_bytes;
                relocation_limits.node_in_flight_payload_budget_bytes =
                  location_options.relocation_node_in_flight_payload_budget_bytes;
                relocation_limits.cutover_wait_timeout =
                  location_options.relocation_cutover_wait_timeout;
                relocation_limits.message_follow_duration =
                  location_options.message_follow_duration;
                mesh_node->configure_relocation_runtime (relocation_authority, relocation_store,
                                                         aggregate_relocation_authority,
                                                         relocation_limits);
            }
            mesh_node->configure_bound_session_relocation_resolver (
              [weak_actor_gateway_runtime = actor_gateway_runtime.weak_state ()] (
                const runtime::stateful::object_ref_t &source)
                -> task_t<std::optional<detail::bound_session_relocation_route_t>> {
                  auto actor_gateway_runtime = detail::actor_gateway_runtime_t (
                    detail::lock_runtime_owner (weak_actor_gateway_runtime));
                  if (source.kind != runtime::stateful::object_kind_t::actor
                      || source.object_generation == 0 || source.authority_owner_generation == 0)
                      co_return std::nullopt;

                  const auto actor =
                    detail::actor_ref_access_t::make (node_rid_t::from_string (source.node_id), {},
                                                      source.key, source.object_generation);
                  const auto route =
                    co_await actor_gateway_runtime.bound_session_route_async (actor);
                  if (!route || !route->session_rid)
                      co_return std::nullopt;
                  if (route->object_generation != source.object_generation
                      || route->authority_owner_generation != source.authority_owner_generation
                      || route->node_generation == 0 || route->binding_generation == 0) {
                      throw std::runtime_error ("Bound Session relocation route is stale");
                  }

                  // Session-Actor binding §4: command 42 carries the Session owner
                  // identity stored at bind unchanged.
                  if (route->session_owner_id.empty ()
                      || route->session_owner_lease_generation == 0)
                      throw std::runtime_error (
                        "Bound Session route has no Session owner identity");
                  co_return detail::bound_session_relocation_route_t{
                    route->node_rid,
                    route->node_generation,
                    {route->session_owner_id,
                     static_cast<std::int64_t> (route->session_owner_lease_generation)},
                    *route->session_rid,
                    route->binding_generation};
              });
        }
        register_mesh_host_services (mesh_service);
    }
}

void app_state_t::framework_assembly_t::bind_mesh_membership (const mesh_assembly_t &assembly)
{
    auto &actor_gateway_runtime = assembly.actor_gateway_runtime;
    const auto &application_mesh_registration = assembly.application_mesh_registration;
    const auto node = std::weak_ptr<detail::spot_node_builder_state_t> (
      (*application_mesh_registration)->spot_state);
    actor_gateway_runtime.on_membership ([node] (const actor_ref_t &actor) {
        const auto owner = node.lock ();
        return owner ? detail::spot_node_runtime_t (owner).actor_spot (actor) : std::nullopt;
    });
    actor_gateway_runtime.bind_bound_session_cleanup_query ([node] (const actor_ref_t &actor) {
        const auto owner = node.lock ();
        return owner ? detail::spot_node_runtime_t (owner).bound_session_cleanup_failure (actor)
                     : std::nullopt;
    });
}

void app_state_t::framework_assembly_t::register_mesh_host_services (
  std::unique_ptr<runtime::mesh_node_host_service_t> &mesh_service)
{
    const auto &_state = _app_state;
    if (!_state->services.contains (std::type_index (typeid (actor_manager_t))))
        _state->services.add_singleton<actor_manager_t> (
          std::make_unique<actor_manager_t> (mesh_service->actor_manager ()));
    _app.add_hosted_service (std::move (mesh_service));
}

} // namespace zlink::framework::detail
