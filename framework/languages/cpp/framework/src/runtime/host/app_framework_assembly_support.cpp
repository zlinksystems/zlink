/* SPDX-License-Identifier: Elastic-2.0 */

#include "app_framework_assembly_internal.hpp"

#include "runtime/execution/task_result.hpp"
#include "runtime/locations/actor_authority_payload.hpp"
#include "runtime/locations/authority_key_codec.hpp"
#include "runtime/locations/live_location_reader.hpp"
#include "runtime/messaging/request_failure_mapper.hpp"
#include "runtime/messaging/submit_result_mapper.hpp"
#include "runtime/spots/spot_runtime.hpp"

#include <algorithm>

namespace zlink::framework::detail
{

store_actor_directory_t::store_actor_directory_t (
  runtime::live_location_reader_t &store,
  std::shared_ptr<runtime::actor_location_observer_t> actor_locations,
  std::shared_ptr<std::string> actor_mesh_name) :
    _store (store),
    _actor_locations (std::move (actor_locations)),
    _actor_mesh_name (std::move (actor_mesh_name))
{
}

task_t<std::optional<actor_ref_t>> store_actor_directory_t::find (std::string actor_id)
{
    auto read = co_await runtime::await_result (
      _store.read_authority (runtime::actor_authority_key (actor_id)));
    if (!read) {
        co_return detail::propagate_failure<std::optional<actor_ref_t>> (
          read, "actor authority lookup failed");
    }
    const auto *snapshot = std::get_if<authority_snapshot_t> (&read.value ());
    const auto projection =
      snapshot
        ? runtime::decode_actor_authority_payload (snapshot->payload, snapshot->object_generation)
        : std::nullopt;
    if (!snapshot || snapshot->allocation.state != placement_allocation_state_t::active
        || snapshot->allocation.object_kind != placement_object_kind_t::actor || !projection
        || projection->actor.actor_id ().value () != actor_id) {
        co_return result_t<std::optional<actor_ref_t>>::success (std::nullopt);
    }
    co_return result_t<std::optional<actor_ref_t>>::success (projection->actor);
}

void validate_object_store_configuration (
  const std::vector<std::shared_ptr<mesh_node_builder_state_t>> &registrations,
  bool has_location_store,
  bool has_relocation_store)
{
    const auto requires_location_store =
      std::any_of (registrations.begin (), registrations.end (), [] (const auto &registration) {
          return registration && registration->object_role != object_role_t::none;
      });
    if (requires_location_store && !has_location_store) {
        throw framework_exception_t (
          framework_error_kind_t::not_configured,
          "Object Client and Object Server MeshNodes require a Location Store");
    }

    bool requires_relocation_store = false;
    for (const auto &registration : registrations) {
        if (!registration || registration->object_role != object_role_t::server
            || !registration->spot_state)
            continue;

        const auto relocatable =
          registration->spot_state->lane
            .run_checked ([&] {
                if (!registration->spot_state->snapshot.instance_spot_names.empty ())
                    return true;
                const auto relocatable_actor = std::any_of (
                  registration->spot_state->actor_factories.begin (),
                  registration->spot_state->actor_factories.end (), [] (const auto &factory) {
                      const auto policy = factory.second.relocation.kind;
                      return policy == factory_relocation_kind_t::recreate
                             || policy == factory_relocation_kind_t::preserve_state;
                  });
                const auto relocatable_spot =
                  std::any_of (registration->spot_state->spot_factory_relocations.begin (),
                               registration->spot_state->spot_factory_relocations.end (),
                               [] (const auto &factory) {
                                   const auto policy = factory.second.kind;
                                   return policy == factory_relocation_kind_t::recreate
                                          || policy == factory_relocation_kind_t::preserve_state;
                               });
                return relocatable_actor || relocatable_spot;
            })
            .get ();
        if (relocatable) {
            requires_relocation_store = true;
            break;
        }
    }
    if (requires_relocation_store && !has_relocation_store) {
        throw framework_exception_t (
          framework_error_kind_t::not_configured,
          "Relocatable Object Server factories require a Relocation Store");
    }
}

// Value parameters keep request state in the coroutine frame after the caller destroys its closure.
zlink::framework::request_task_t<
  zlink::framework::result_t<zlink::framework::runtime::messaging::message_parts_t>>
request_mesh_spot_from_app_task (
  std::shared_ptr<zlink::framework::detail::mesh_node_runtime_t> mesh,
  std::string source_spot_id,
  zlink::routing_id_t target_node,
  std::string target_spot,
  std::uint64_t target_spot_generation,
  zlink::framework::runtime::messaging::message_parts_t parts,
  std::chrono::milliseconds timeout)
{
    using namespace zlink::framework;
    detail::host::pending_operation_t operation;
    auto submission =
      mesh->request_to_spot (source_spot_id, target_node, target_spot, target_spot_generation,
                             parts.items (), operation, timeout);
    auto admitted = co_await detail::request_admission_source_t{};
    mesh->observe_request_failure (operation, admitted, "MeshNode Spot request");
    const auto submitted = co_await submission;
    if (submitted != zlink::submit_result_t::ok) {
        co_return result_t<runtime::messaging::message_parts_t>::failure (
          framework_error_kind_t::unavailable, "MeshNode Spot request was not submitted");
    }
    co_await detail::request_admitted_t{};
    co_return co_await mesh->await_request_reply (operation, "MeshNode Spot request");
}

zlink::framework::request_task_t<
  zlink::framework::result_t<zlink::framework::runtime::messaging::message_parts_t>>
request_mesh_channel_from_app_task (
  std::shared_ptr<zlink::framework::detail::mesh_node_runtime_t> mesh,
  std::string channel_name,
  zlink::framework::runtime::messaging::message_parts_t parts,
  std::chrono::milliseconds timeout)
{
    using namespace zlink::framework;
    detail::host::pending_operation_t operation;
    auto submission = mesh->request_to_channel (channel_name, parts.items (), operation, timeout);
    auto admitted = co_await detail::request_admission_source_t{};
    mesh->observe_request_failure (operation, admitted, "RouteMesh channel request");
    const auto submitted = co_await submission;
    if (submitted != zlink::submit_result_t::ok) {
        if (submitted == zlink::submit_result_t::terminated) {
            co_return detail::boundary_failure<runtime::messaging::message_parts_t> (
              detail::boundary_error_t::shutdown, "RouteMesh channel request runtime is stopped");
        }
        co_return result_t<runtime::messaging::message_parts_t>::failure (
          runtime::messaging::map_submit_result_error_kind (submitted),
          "RouteMesh channel request was not submitted");
    }
    co_await detail::request_admitted_t{};
    co_return co_await mesh->await_request_reply (operation, "RouteMesh channel request");
}

} // namespace zlink::framework::detail
