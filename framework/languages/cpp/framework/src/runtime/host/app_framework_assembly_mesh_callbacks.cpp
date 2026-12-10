/* SPDX-License-Identifier: Elastic-2.0 */

#include "app_framework_assembly_steps.hpp"
#include <runtime/locations/location_repository.hpp>
#include "runtime/channels/channel_runtime.hpp"
#include "runtime/diagnostics/monitoring_runtime.hpp"
#include "runtime/mesh/mesh_metadata_codec.hpp"
#include "runtime/mesh/route_mesh_runtime_options_service.hpp"
#include "runtime/mesh/route_mesh_runtime_service.hpp"
#include "runtime/utils/weak_runtime_owner.hpp"
#include "app_framework_assembly_internal.hpp"
#include "app_runtime_status.hpp"
#include <algorithm>
#include <typeindex>

namespace zlink::framework::detail
{

void app_state_t::framework_assembly_t::bind_mesh_callbacks (
  const mesh_assembly_t &assembly,
  const mesh_nodes_t &mesh_nodes,
  const registrations_t &callback_registrations,
  weak_mesh_nodes_t &weak_mesh_nodes)
{
    const auto &application_mesh_name = assembly.application_mesh_name;
    for (const auto &mesh : mesh_nodes) {
        mesh->configure_operation_owner_resolver (
          [weak_mesh_nodes] (runtime::foundation::call_id_t operation, std::uint64_t reply_route_id)
            -> std::optional<runtime::mesh::raw_mesh_node_owner_t::operation_owner_t> {
              for (const auto &weak : weak_mesh_nodes)
                  if (const auto candidate = weak.lock ())
                      if (auto owner = candidate->local_operation_owner (operation, reply_route_id))
                          return owner;
              return std::nullopt;
          });
    }
    if (!mesh_nodes.empty ()) {
        const auto application_mesh_it =
          std::find_if (mesh_nodes.begin (), mesh_nodes.end (), [&] (const auto &mesh) {
              return mesh->mesh_name () == application_mesh_name;
          });
        const auto application_mesh =
          application_mesh_it != mesh_nodes.end () ? *application_mesh_it : mesh_nodes.front ();
        for (const auto &registration : callback_registrations) {
            detail::spot_node_runtime_t spot_runtime (registration->spot_state);
            spot_runtime.on_actor_message_follow (
              [weak_application_mesh = std::weak_ptr (application_mesh)] (
                const actor_ref_t &actor, const runtime::messaging::envelope_header_t &header,
                const zlink::message_t &payload, std::chrono::milliseconds timeout,
                const zlink::routing_id_t &source_node,
                const runtime::protocol::actor_route_fence_t &stale_route, std::uint8_t hop_count,
                const runtime::protocol::wire_operation_id_t &operation,
                std::uint64_t reply_route_id) -> task_t<std::optional<zlink::message_t>> {
                  const auto application_mesh = detail::lock_runtime_owner (weak_application_mesh);
                  co_return co_await application_mesh->relay_application_actor (
                    actor, header, payload, timeout, source_node, stale_route, hop_count, operation,
                    reply_route_id);
              });
            spot_runtime.on_actor_handoff_terminal (
              [weak_application_mesh = std::weak_ptr (application_mesh)] (
                const zlink::routing_id_t &source_node,
                const zlink::routing_id_t &source_owner_node,
                const runtime::protocol::wire_operation_id_t &operation,
                std::uint64_t reply_route_id,
                const runtime::protocol::actor_route_fence_t &source_fence,
                const result_t<zlink::message_t> &terminal) -> task_t<bool> {
                  const auto application_mesh = detail::lock_runtime_owner (weak_application_mesh);
                  runtime::messaging::client_call_codec_t codec;
                  auto header = codec.create_envelope (runtime::messaging::message_kind_t::command,
                                                       "node", "__zlink.actorHandoffTerminal",
                                                       std::chrono::seconds (30));
                  header.metadata.insert_or_assign (
                    std::string (detail::actor_handoff_operation_high_key),
                    std::to_string (operation.high));
                  header.metadata.insert_or_assign (
                    std::string (detail::actor_handoff_operation_low_key),
                    std::to_string (operation.low));
                  header.metadata.insert_or_assign (
                    std::string (detail::actor_handoff_reply_route_key),
                    std::to_string (reply_route_id));
                  header.metadata.insert_or_assign (
                    std::string (detail::actor_handoff_source_node_key),
                    source_owner_node.to_hex ());
                  header.metadata.insert_or_assign (
                    std::string (detail::actor_handoff_parking_node_key), source_node.to_hex ());
                  if (!source_fence.actor_id.empty ()) {
                      header.metadata.insert_or_assign (
                        std::string (detail::actor_handoff_route_actor_id_key),
                        source_fence.actor_id);
                      header.metadata.insert_or_assign (
                        std::string (detail::actor_handoff_route_object_generation_key),
                        std::to_string (source_fence.object_generation));
                      header.metadata.insert_or_assign (
                        std::string (detail::actor_handoff_route_target_node_key),
                        zlink::routing_id_t::from (source_fence.target_node_routing_id).to_hex ());
                      header.metadata.insert_or_assign (
                        std::string (detail::actor_handoff_route_target_node_generation_key),
                        std::to_string (source_fence.target_node_generation));
                      header.metadata.insert_or_assign (
                        std::string (detail::actor_handoff_route_authority_generation_key),
                        std::to_string (source_fence.authority_owner_generation));
                      header.metadata.insert_or_assign (
                        std::string (detail::actor_handoff_route_lease_generation_key),
                        std::to_string (source_fence.owner_lease_generation));
                  }
                  header.metadata.insert_or_assign ("__zlink.actorHandoffTerminalSuccess",
                                                    terminal ? "1" : "0");
                  if (!terminal) {
                      header.metadata.insert_or_assign (
                        "__zlink.actorHandoffTerminalErrorKind",
                        std::to_string (static_cast<int> (terminal.error_kind ())));
                      header.metadata.insert_or_assign ("__zlink.actorHandoffTerminalErrorMessage",
                                                        terminal.error ()
                                                          ? terminal.error ()->what ()
                                                          : "Actor handoff request failed");
                  }
                  auto body = terminal ? terminal.value ().copy () : zlink::message_t{};
                  auto parts = runtime::messaging::envelope_codec_t{}.encode_raw_body_parts (
                    header, std::move (body));
                  co_return co_await application_mesh->native_node ().send_to_node (
                    source_node, std::move (parts).take_items ())
                    == zlink::submit_result_t::ok;
              });
            spot_runtime.on_actor_leave_notification (
              [weak_application_mesh = std::weak_ptr (application_mesh)] (
                const zlink::routing_id_t &target_node,
                std::vector<zlink::message_t> parts) -> task_t<zlink::submit_result_t> {
                  const auto application_mesh = detail::lock_runtime_owner (weak_application_mesh);
                  if (parts.size () != 1)
                      co_return zlink::submit_result_t::invalid_argument;
                  const auto submitted =
                    co_await application_mesh->native_node ().transport ().send_actor_left (
                      target_node.to_bytes (), parts.front ().to_bytes ());
                  co_return submitted ? zlink::submit_result_t::ok
                                      : zlink::submit_result_t::not_connected;
              });
        }
    }
}

void app_state_t::framework_assembly_t::register_route_mesh_services (
  const mesh_nodes_t &mesh_nodes)
{
    const auto &_state = _app_state;
    if (!mesh_nodes.empty ()
        && !_state->services.contains (std::type_index (typeid (route_mesh_runtime_t)))) {
        auto provider = _state->services.build_provider ();
        auto location_runtime = provider.get<location_runtime_query_t> ();
        auto location_store = provider.get<location_repository_t> ();
        auto mesh_runtime = std::make_shared<runtime::route_mesh_runtime_service_t> (
          mesh_nodes, location_runtime ? &location_runtime->get () : nullptr,
          location_store ? &location_store->get () : nullptr, _state->monitoring,
          [access = _state->status_access] {
              std::shared_lock lock (access->mutex);
              return access->state ? access->state->runtime_state.load (std::memory_order_acquire)
                                   : framework_runtime_state_t::stopped;
          });
        _state->services.add_factory<route_mesh_runtime_t> (
          [mesh_runtime] (service_provider_t &) {
              return std::static_pointer_cast<route_mesh_runtime_t> (mesh_runtime);
          },
          service_lifetime_t::singleton);
        _app.add_hosted_service (
          std::make_unique<runtime::route_mesh_runtime_host_service_t> (std::move (mesh_runtime)));
    }
    if (!mesh_nodes.empty ()
        && !_state->services.contains (std::type_index (typeid (route_mesh_runtime_options_t)))) {
        _state->services.add_singleton<route_mesh_runtime_options_t> (
          std::make_unique<runtime::route_mesh_runtime_options_service_t> (mesh_nodes));
    }
}

void app_state_t::framework_assembly_t::configure_instance_spot (const mesh_assembly_t &assembly,
                                                                 const mesh_nodes_t &mesh_nodes,
                                                                 weak_mesh_nodes_t &weak_mesh_nodes)
{
    auto &options = _options;
    const auto &_state = _app_state;
    const auto location_runtime = assembly.location_runtime;
    auto &channel_runtime = assembly.channel_runtime;
    auto &mesh_node_registrations = assembly.mesh_node_registrations;
    if (location_runtime && !mesh_nodes.empty ()) {
        detail::configure_app_instance_spot (_state.get (), options, channel_runtime,
                                             mesh_node_registrations, weak_mesh_nodes);
    }
}

} // namespace zlink::framework::detail
