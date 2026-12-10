/* SPDX-License-Identifier: Elastic-2.0 */

#include "app_framework_assembly_steps.hpp"
#include "runtime/channels/channel_runtime.hpp"
#include "runtime/mesh/mesh_node_host_service.hpp"
#include "runtime/utils/weak_runtime_owner.hpp"
#include "app_framework_assembly_internal.hpp"
#include <algorithm>
#include <type_traits>

namespace zlink::framework::detail
{

using detail::one_way_native_submit_result;
using detail::request_mesh_channel_from_app_task;
using detail::request_mesh_spot_from_app_task;

void app_state_t::framework_assembly_t::bind_mesh_transport (
  channel_runtime_t &channel_runtime,
  const mesh_nodes_t &mesh_nodes,
  runtime::mesh_node_host_service_t *mesh_node_service,
  const std::map<std::string, std::string> &spot_router_channels)
{
    for (const auto &mesh : mesh_nodes) {
        const auto source_spot_id = detail::new_user_spot_id ();
        auto send_to_spot = [mesh, source_spot_id] (
                              const zlink::routing_id_t &target_node,
                              const std::string &target_spot, std::uint64_t target_spot_generation,
                              runtime::messaging::message_parts_t parts) -> task_t<result_t<void>> {
            const auto submitted = co_await mesh->send_to_spot (
              source_spot_id, target_node, target_spot, target_spot_generation, parts.items ());
            co_return one_way_native_submit_result (submitted, "MeshNode Spot send");
        };
        auto request_to_spot = [mesh, source_spot_id] (const zlink::routing_id_t &target_node,
                                                       const std::string &target_spot,
                                                       std::uint64_t target_spot_generation,
                                                       runtime::messaging::message_parts_t parts,
                                                       std::chrono::milliseconds timeout)
          -> request_task_t<result_t<runtime::messaging::message_parts_t>> {
            return request_mesh_spot_from_app_task (mesh, source_spot_id, target_node, target_spot,
                                                    target_spot_generation, std::move (parts),
                                                    timeout);
        };
        const auto mesh_name = mesh->mesh_name ();
        const auto claimed_as_route_alias =
          std::any_of (spot_router_channels.begin (), spot_router_channels.end (),
                       [&mesh_name] (const auto &mapping) {
                           return mapping.first != mesh_name && mapping.second == mesh_name;
                       });
        if (!claimed_as_route_alias) {
            channel_runtime.bind_spot_mesh_transport (mesh_name, send_to_spot, request_to_spot);
        }
        if (const auto route = spot_router_channels.find (mesh_name);
            route != spot_router_channels.end () && route->second != mesh_name) {
            /* SpotHandle keeps the configured routing alias opaque. RouteMesh
             * owns the physical MeshNode, so that alias must select the same
             * node instead of a different MeshNode that happens to use the
             * alias as its MeshName. */
            channel_runtime.bind_spot_mesh_transport (route->second, std::move (send_to_spot),
                                                      std::move (request_to_spot));
        }
        struct send_mesh_node_t
        {
            static task_t<result_t<void>>
            submit (std::decay_t<decltype (mesh)> mesh,
                    std::decay_t<decltype (mesh_node_service)> mesh_node_service,
                    zlink::routing_id_t target,
                    runtime::messaging::message_parts_t parts,
                    const std::optional<zlink::routing_id_t> &local_rid)
            {
                auto submitted = local_rid && *local_rid == target
                                   ? mesh_node_service->submit_local_node_send (
                                       mesh, std::move (parts).take_items ())
                                   : mesh->send_to_node (target, std::move (parts).take_items ());
                return detail::project_task_terminal<result_t<void>> (
                  submitted,
                  [mesh = std::move (mesh), mesh_node_service = std::move (mesh_node_service)] (
                    const result_t<zlink::submit_result_t> &result) {
                      return result_t<result_t<void>>::success (
                        one_way_native_submit_result (result.value (), "MeshNode send"));
                  });
            }

            static task_t<result_t<void>>
            resume (std::decay_t<decltype (mesh)> mesh,
                    std::decay_t<decltype (mesh_node_service)> mesh_node_service,
                    zlink::routing_id_t target,
                    runtime::messaging::message_parts_t parts,
                    task_t<std::optional<zlink::routing_id_t>> identity)
            {
                const auto local_rid = co_await identity;
                co_return co_await submit (std::move (mesh), mesh_node_service, target,
                                           std::move (parts), local_rid);
            }

            static task_t<result_t<void>>
            run (std::decay_t<decltype (mesh)> mesh,
                 std::decay_t<decltype (mesh_node_service)> mesh_node_service,
                 zlink::routing_id_t target,
                 runtime::messaging::message_parts_t parts)
            {
                try {
                    auto identity = mesh->routing_id_async ();
                    if (!identity.await_ready ())
                        return resume (std::move (mesh), mesh_node_service, target,
                                       std::move (parts), std::move (identity));
                    return submit (std::move (mesh), mesh_node_service, target, std::move (parts),
                                   identity.await_resume ());
                }
                catch (...) {
                    return task_t<result_t<void>> (
                      detail::current_exception_result<result_t<void>> ());
                }
            }
        };
        channel_runtime.bind_mesh_node_transport (
          mesh_name,
          [mesh, mesh_node_service] (
            zlink::routing_id_t target,
            runtime::messaging::message_parts_t parts) -> task_t<result_t<void>> {
              return send_mesh_node_t::run (mesh, mesh_node_service, target, std::move (parts));
          },
          [mesh] (
            const zlink::routing_id_t &target, runtime::messaging::message_parts_t parts,
            std::chrono::milliseconds timeout,
            detail::request_receiver_t<result_t<runtime::messaging::message_parts_t>> receiver) {
              mesh->request_node_reply (target, std::move (parts), timeout, std::move (receiver));
          });
        for (const auto &channel_name : mesh->channel_names ()) {
            channel_runtime.bind_mesh_channel_transport (
              channel_name,
              [mesh,
               channel_name] (runtime::messaging::message_parts_t parts) -> task_t<result_t<void>> {
                  const auto submitted =
                    co_await mesh->send_to_channel (channel_name, parts.items ());
                  co_return one_way_native_submit_result (submitted, "RouteMesh channel send");
              },
              [mesh, channel_name] (runtime::messaging::message_parts_t parts,
                                    std::chrono::milliseconds timeout)
                -> request_task_t<result_t<runtime::messaging::message_parts_t>> {
                  return request_mesh_channel_from_app_task (mesh, channel_name, std::move (parts),
                                                             timeout);
              });
        }
    }
}

} // namespace zlink::framework::detail
