/* SPDX-License-Identifier: Elastic-2.0 */

#include "app_framework_assembly_steps.hpp"
#include <runtime/locations/location_repository.hpp>
#include "runtime/actors/actor_gateway_runtime.hpp"
#include "runtime/channels/channel_runtime.hpp"
#include "runtime/channels/channel_runtime_manager.hpp"
#include "runtime/diagnostics/monitoring_runtime.hpp"
#include "runtime/dispatch/application_job_queue_capacity.hpp"
#include "runtime/locations/live_location_reader.hpp"
#include "runtime/locations/location_host_service.hpp"
#include "runtime/locations/location_runtime.hpp"
#include "runtime/locations/store_location_resolvers.hpp"
#include "runtime/streams/stream_runtime.hpp"
#include "runtime/mesh/mesh_node_runtime.hpp"
#include "runtime/spots/spot_runtime.hpp"
#include "runtime/streams/admission_queue_setup.hpp"
#include "app_framework_assembly_internal.hpp"
#include <algorithm>
#include <limits>
#include <typeindex>

namespace zlink::framework::detail
{

namespace
{

zlink::routing_id_t
location_owner_node_rid (const std::vector<std::shared_ptr<mesh_node_builder_state_t>> &mesh_nodes)
{
    for (const auto &node : mesh_nodes) {
        if (node && node->routing_id) {
            return *node->routing_id;
        }
    }
    return zlink::routing_id_t::from ("framework");
}

} // namespace

} // namespace zlink::framework::detail

namespace zlink::framework
{

void app_t::_apply_zlink_framework ()
{
    if (_state->framework_applied || !_state->framework_options) {
        return;
    }
    auto &options = *_state->framework_options;
    const auto first_framework_service = _state->hosted_services.size ();
    detail::app_state_t::framework_assembly_t assembly (
      *this, _state, options, &zlink_framework_options_t::runtime_client_server_advertise_hosts,
      &zlink_framework_options_t::runtime_fanout_advertise_hosts);
    assembly.configure_dispatch ();
    const auto http_snapshot = options.http ().snapshot ();
    const auto job_queue_configuration = runtime::resolve_application_job_queue_configuration (
      options.application_job_queue_profile (), options.max_queued_application_jobs (),
      runtime::detect_application_job_queue_processor_limits (
        options.handler_coroutine_workers () == 0
          ? std::nullopt
          : std::optional<std::uint32_t> (static_cast<std::uint32_t> (std::min<std::size_t> (
              options.handler_coroutine_workers (), std::numeric_limits<std::uint32_t>::max ())))),
      options.application_job_queue_pause_threshold_percent (),
      options.application_job_queue_resume_threshold_percent ());
    auto core_context = std::make_shared<zlink::context_t> ();
    auto core_options = core_context->options ();
    assembly.bind_core_context (core_context, core_options);
    const auto monitoring = _state->monitoring;
    assembly.configure_job_queue_and_host_capacity (job_queue_configuration, monitoring);
    assembly.bind_channel_core_context ();
    assembly.register_framework_runtime ();
    options.apply ();
    const bool has_public_location_store =
      _state->services.contains (std::type_index (typeid (location_store_t)));
    const bool has_public_relocation_store =
      _state->services.contains (std::type_index (typeid (relocation_store_t)));
    detail::configure_app_store_repositories (_state.get ());
    const auto actor_location_observer = std::make_shared<runtime::actor_location_observer_t> ();
    const auto actor_mesh_name = std::make_shared<std::string> ();
    assembly.register_location_services (actor_location_observer, actor_mesh_name);
    detail::bind_zlink_monitoring (_state->zlink, _state->monitoring);
    detail::bind_stream_serializers (_state->zlink, _state->serializers);
    auto &actor_gateway_runtime =
      _state->services.build_provider ().get_required<detail::actor_gateway_runtime_t> ();
    auto location_provider = _state->services.build_provider ();
    const auto locations = location_provider.get<runtime::location_runtime_t> ();
    auto *location_runtime = locations ? &locations->get () : nullptr;
    actor_gateway_runtime.bind_serializers (_state->serializers);
    actor_gateway_runtime.set_dispatch (options.configure_dispatch ());
    auto channel_runtime = detail::channel_runtime_t::from (_state->zlink.message_bus ());
    channel_runtime.bind_listener_statuses (_state->listener_statuses);
    channel_runtime.bind_fanout_advertise_hosts (options.runtime_fanout_advertise_hosts ());
    const auto channel_snapshot = channel_runtime.channel_snapshots ();
    auto channel_runtime_manager = detail::channel_runtime_manager_t::from (_state->zlink);
    channel_runtime_manager.initialize_route_channels (_state->zlink);
    auto mesh_node_registrations = detail::mesh_node_runtime_t::registrations (_state->zlink);
    detail::validate_object_store_configuration (mesh_node_registrations, has_public_location_store,
                                                 has_public_relocation_store);
    const auto stream_snapshot = detail::stream_runtime_t::from (_state->zlink).snapshots ();
    const auto live_locations = location_provider.get<runtime::live_location_reader_t> ();
    auto queue_settings = runtime::admission_queue::configure (
      stream_snapshot, mesh_node_registrations,
      has_public_location_store && live_locations ? &live_locations->get () : nullptr);
    const auto shared_core_context =
      detail::zlink_builder_access_t::shared_core_context (_state->zlink);
    assembly.bind_mesh_registrations (mesh_node_registrations, shared_core_context);
    assembly.bind_manual_service_topology (mesh_node_registrations, channel_runtime,
                                           channel_runtime_manager);
    auto monitoring_state = _state->monitoring;
    auto application_mesh_registration =
      std::find_if (mesh_node_registrations.begin (), mesh_node_registrations.end (),
                    [] (const auto &registration) {
                        return registration->spot_state->snapshot.entry_spot_name.has_value ();
                    });
    if (application_mesh_registration == mesh_node_registrations.end ()
        && !mesh_node_registrations.empty ())
        application_mesh_registration = mesh_node_registrations.begin ();
    const auto application_mesh_name =
      application_mesh_registration != mesh_node_registrations.end ()
        ? (*application_mesh_registration)->mesh_name
        : std::string{};
    *actor_mesh_name = application_mesh_name;
    const detail::app_state_t::framework_assembly_t::mesh_assembly_t mesh{
      actor_gateway_runtime,         location_runtime,     channel_runtime, mesh_node_registrations,
      application_mesh_registration, application_mesh_name};
    assembly.bind_spot_runtime (mesh, monitoring_state);
    assembly.register_spot_services (mesh);
    const auto location_owner = detail::location_owner_node_rid (mesh_node_registrations);
    if (location_runtime) {
        location_runtime->configure_host (std::any_of (
          mesh_node_registrations.begin (), mesh_node_registrations.end (),
          [] (const auto &node) { return node->object_role == object_role_t::server; }));
        add_hosted_service (std::make_unique<runtime::location_host_service_t> (location_owner));
    }
    std::vector<std::shared_ptr<detail::mesh_node_runtime_t>> mesh_nodes;
    const auto callback_registrations = mesh_node_registrations;
    runtime::mesh_node_host_service_t *mesh_node_service = nullptr;
    assembly.start_mesh_assembly (mesh, mesh_nodes, mesh_node_service);
    std::vector<std::weak_ptr<detail::mesh_node_runtime_t>> weak_mesh_nodes (mesh_nodes.begin (),
                                                                             mesh_nodes.end ());
    assembly.bind_mesh_callbacks (mesh, mesh_nodes, callback_registrations, weak_mesh_nodes);
    assembly.register_route_mesh_services (mesh_nodes);
    assembly.configure_instance_spot (mesh, mesh_nodes, weak_mesh_nodes);
    const auto spot_router_channels = options.location_options ().spot_router_channels;
    assembly.bind_mesh_transport (channel_runtime, mesh_nodes, mesh_node_service,
                                  spot_router_channels);
    assembly.bind_actor_gateway (mesh, mesh_nodes, mesh_node_service, weak_mesh_nodes,
                                 &message_t::from_raw);
    assembly.register_actor_client (mesh_nodes, actor_location_observer);
    assembly.bind_channel_endpoint_connections ();
    assembly.register_transport_services (location_runtime, location_provider, channel_snapshot,
                                          stream_snapshot, queue_settings, mesh_nodes,
                                          mesh_node_service, http_snapshot, callback_registrations,
                                          first_framework_service);
}

} // namespace zlink::framework
