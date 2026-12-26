/* SPDX-License-Identifier: Elastic-2.0 */

#include "app_framework_assembly_steps.hpp"
#include "runtime/actors/actor_client.hpp"
#include "runtime/actors/actor_gateway_runtime.hpp"
#include "runtime/channels/channel_runtime.hpp"
#include "runtime/configuration/endpoint_connections.hpp"
#include "runtime/configuration/service_scope.hpp"
#include "runtime/locations/live_location_reader.hpp"
#include "app_framework_assembly_internal.hpp"
#include <typeindex>
#include <variant>

namespace zlink::framework::detail
{

void app_state_t::framework_assembly_t::bind_actor_gateway (
  const mesh_assembly_t &assembly,
  const mesh_nodes_t &mesh_nodes,
  runtime::mesh_node_host_service_t *mesh_node_service,
  weak_mesh_nodes_t &weak_mesh_nodes,
  wrap_creation_payload_t wrap_creation_payload)
{
    auto &options = _options;
    const auto &_state = _app_state;
    auto &actor_gateway_runtime = assembly.actor_gateway_runtime;
    const auto location_runtime = assembly.location_runtime;
    const auto &application_mesh_registration = assembly.application_mesh_registration;
    const auto &application_mesh_name = assembly.application_mesh_name;
    if (location_runtime && !mesh_nodes.empty ()) {
        const auto application_mesh_it =
          std::find_if (mesh_nodes.begin (), mesh_nodes.end (), [&] (const auto &mesh) {
              return mesh->mesh_name () == application_mesh_name;
          });
        const auto application_mesh =
          application_mesh_it != mesh_nodes.end () ? *application_mesh_it : mesh_nodes.front ();
        auto actor_manager = _state->services.build_provider ().get_required<actor_manager_t> ();
        auto *serializers = &_state->serializers;
        const auto request_timeout = std::chrono::seconds (30);
        actor_gateway_runtime.on_create (
          [actor_manager, serializers, wrap_creation_payload] (
            std::string actor_type, std::string actor_id,
            const std::optional<zlink::message_t> &creation_payload) mutable {
              auto call = actor_manager.get_or_create (actor_id_t (std::move (actor_id)),
                                                       std::move (actor_type));
              if (creation_payload)
                  call.creation_request (
                    wrap_creation_payload (*creation_payload, serializers, {}));
              const auto created = call.async ().result ();
              if (!created)
                  return result_t<actor_ref_t>::failure (
                    detail::failure_kind (created),
                    created.error () ? created.error ()->what () : "Actor creation failed");
              if (const auto *existing = std::get_if<actor_create_existing_t> (&created.value ()))
                  return result_t<actor_ref_t>::success (existing->actor);
              if (const auto *new_actor = std::get_if<actor_create_created_t> (&created.value ()))
                  return result_t<actor_ref_t>::success (new_actor->actor);
              return result_t<actor_ref_t>::failure (framework_error_kind_t::rejected,
                                                     "Actor creation was rejected");
          });
        detail::configure_app_actor_gateway (_state.get (), options, actor_gateway_runtime,
                                             mesh_node_service, application_mesh, weak_mesh_nodes,
                                             request_timeout, application_mesh_registration);
    }
}

void app_state_t::framework_assembly_t::register_actor_client (
  const mesh_nodes_t &mesh_nodes,
  const std::shared_ptr<runtime::actor_location_observer_t> &actor_location_observer)
{
    auto &options = _options;
    const auto &_state = _app_state;
    if (!_state->services.contains (std::type_index (typeid (actor_client_t)))) {
        _state->services.add_factory<actor_client_t> (
          [mesh_nodes, actor_location_observer,
           admission = detail::channel_runtime_t::from (_state->zlink.message_bus ()),
           location_options = options.location_options (),
           dispatch = options.configure_dispatch ()] (service_provider_t &provider) mutable {
              return runtime::make_actor_client (
                detail::service_scope_access_t::get_required_shared<
                  runtime::live_location_reader_t> (provider),
                provider.get_required<serializer_registry_t> (), mesh_nodes,
                actor_location_observer, location_options,
                [admission] { admission.admit_outbound (); }, dispatch);
          },
          service_lifetime_t::singleton);
    }
}

void app_state_t::framework_assembly_t::bind_channel_endpoint_connections ()
{
    auto &options = _options;
    const auto &_state = _app_state;
    /* endpoint_connections live attach (CONN-001): client-channel handles
     * mutate the runtime connection bundle from now on; disconnects apply to
     * the same set the requests iterate. */
    {
        auto channel_state = detail::channel_runtime_t::from (_state->zlink.message_bus ());
        for (auto &[connections_channel, connections] : options.client_endpoint_connections ()) {
            detail::endpoint_connections_runtime_t::attach (
              connections,
              [channel_state, connections_channel] (const std::string &endpoint) mutable {
                  channel_state.add_client_manual_connection (connections_channel, endpoint);
              },
              [channel_state, connections_channel] (const std::string &endpoint) mutable {
                  channel_state.remove_client_manual_connection (connections_channel, endpoint);
              });
        }
        for (auto &[connections_channel, connections] :
             options.subscriber_endpoint_connections ()) {
            detail::endpoint_connections_runtime_t::attach (
              connections,
              [channel_state, connections_channel] (const std::string &endpoint) mutable {
                  channel_state.add_subscriber_manual_connection (connections_channel, endpoint);
              },
              [channel_state, connections_channel] (const std::string &endpoint) mutable {
                  channel_state.remove_subscriber_manual_connection (connections_channel, endpoint);
              });
        }
    }
}

} // namespace zlink::framework::detail
