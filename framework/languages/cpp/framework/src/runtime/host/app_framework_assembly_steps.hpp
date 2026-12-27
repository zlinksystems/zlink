/* SPDX-License-Identifier: Elastic-2.0 */

#pragma once

#include "runtime/host/app_internal.hpp"
#include <zlink/Contracts/Core/context_options.hpp>

namespace zlink::framework::runtime
{
struct application_job_queue_configuration_t;
class actor_location_observer_t;
class location_runtime_t;
namespace admission_queue
{
struct settings_t;
}
} // namespace zlink::framework::runtime

namespace zlink::framework::detail
{

class channel_runtime_manager_t;

class app_state_t::framework_assembly_t
{
    friend class zlink::framework::app_t;

    using registrations_t = std::vector<std::shared_ptr<mesh_node_builder_state_t>>;
    using mesh_nodes_t = std::vector<std::shared_ptr<mesh_node_runtime_t>>;
    using weak_mesh_nodes_t = std::vector<std::weak_ptr<mesh_node_runtime_t>>;

    struct mesh_assembly_t
    {
        actor_gateway_runtime_t &actor_gateway_runtime;
        runtime::location_runtime_t *location_runtime;
        channel_runtime_t &channel_runtime;
        registrations_t &mesh_node_registrations;
        const registrations_t::iterator &application_mesh_registration;
        const std::string &application_mesh_name;
    };

    using wrap_creation_payload_t = message_t (*) (zlink::message_t,
                                                   const serializer_registry_t *,
                                                   std::string_view);
    using advertise_hosts_accessor_t =
      std::map<std::string, std::string> &(zlink_framework_options_t::*) () const noexcept;

    framework_assembly_t (app_t &app,
                          const std::unique_ptr<app_state_t> &state,
                          zlink_framework_options_t &options,
                          advertise_hosts_accessor_t client_server_advertise_hosts,
                          advertise_hosts_accessor_t fanout_advertise_hosts) :
        _app (app),
        _app_state (state),
        _options (options),
        _client_server_advertise_hosts (client_server_advertise_hosts),
        _fanout_advertise_hosts (fanout_advertise_hosts)
    {
    }

    ~framework_assembly_t ()
    {
        if (!_app_state->framework_applied)
            _app_state->release_executor_hosts ();
    }

    void configure_dispatch ();
    void bind_core_context (std::shared_ptr<zlink::context_t> &core_context,
                            zlink::context_options_t &core_options);
    void configure_job_queue_and_host_capacity (
      const runtime::application_job_queue_configuration_t &job_queue_configuration,
      const std::shared_ptr<monitoring_runtime_state_t> &monitoring);
    void bind_channel_core_context ();
    void register_framework_runtime ();
    void register_location_services (
      const std::shared_ptr<runtime::actor_location_observer_t> &actor_location_observer,
      const std::shared_ptr<std::string> &actor_mesh_name);
    void bind_mesh_registrations (registrations_t &mesh_node_registrations,
                                  const std::shared_ptr<zlink::context_t> &shared_core_context);
    void bind_manual_service_topology (registrations_t &mesh_node_registrations,
                                       channel_runtime_t &channel_runtime,
                                       channel_runtime_manager_t &channel_runtime_manager);
    void bind_spot_runtime (const mesh_assembly_t &mesh,
                            const std::shared_ptr<monitoring_runtime_state_t> &monitoring_state);
    void register_spot_services (const mesh_assembly_t &mesh);
    void start_mesh_assembly (const mesh_assembly_t &assembly,
                              mesh_nodes_t &mesh_nodes,
                              runtime::mesh_node_host_service_t *&mesh_node_service);
    void bind_mesh_membership (const mesh_assembly_t &assembly);
    void
    register_mesh_host_services (std::unique_ptr<runtime::mesh_node_host_service_t> &mesh_service);
    void bind_mesh_callbacks (const mesh_assembly_t &assembly,
                              const mesh_nodes_t &mesh_nodes,
                              const registrations_t &callback_registrations,
                              weak_mesh_nodes_t &weak_mesh_nodes);
    void register_route_mesh_services (const mesh_nodes_t &mesh_nodes);
    void configure_instance_spot (const mesh_assembly_t &assembly,
                                  const mesh_nodes_t &mesh_nodes,
                                  weak_mesh_nodes_t &weak_mesh_nodes);
    void bind_mesh_transport (channel_runtime_t &channel_runtime,
                              const mesh_nodes_t &mesh_nodes,
                              runtime::mesh_node_host_service_t *mesh_node_service,
                              const std::map<std::string, std::string> &spot_router_channels);
    void bind_actor_gateway (const mesh_assembly_t &assembly,
                             const mesh_nodes_t &mesh_nodes,
                             runtime::mesh_node_host_service_t *mesh_node_service,
                             weak_mesh_nodes_t &weak_mesh_nodes,
                             wrap_creation_payload_t wrap_creation_payload);
    void register_actor_client (
      const mesh_nodes_t &mesh_nodes,
      const std::shared_ptr<runtime::actor_location_observer_t> &actor_location_observer);
    void bind_channel_endpoint_connections ();
    void register_transport_services (
      runtime::location_runtime_t *location_runtime,
      service_provider_t &location_provider,
      const std::vector<channel_snapshot_t> &channel_snapshot,
      const std::vector<stream_snapshot_t> &stream_snapshot,
      std::optional<runtime::admission_queue::settings_t> &queue_settings,
      const mesh_nodes_t &mesh_nodes,
      runtime::mesh_node_host_service_t *mesh_node_service,
      const http_options_snapshot_t &http_snapshot,
      const registrations_t &callback_registrations,
      std::size_t first_framework_service);
    void finalize_framework_assembly (const registrations_t &callback_registrations,
                                      std::size_t first_framework_service);

    app_t &_app;
    const std::unique_ptr<app_state_t> &_app_state;
    zlink_framework_options_t &_options;
    advertise_hosts_accessor_t _client_server_advertise_hosts;
    advertise_hosts_accessor_t _fanout_advertise_hosts;
};

} // namespace zlink::framework::detail
