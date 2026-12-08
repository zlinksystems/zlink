/* SPDX-License-Identifier: Elastic-2.0 */
#pragma once

#include "runtime/locations/actor_authority_payload.hpp"
#include "runtime/locations/location_repository.hpp"

namespace zlink::framework::runtime
{

template <class Payload>
void set_authority_owner_location (Payload &payload, const object_creation_target_t &target)
{
    payload.owner_id = target.owner.owner_id;
    payload.owner_lease_generation = static_cast<std::uint64_t> (target.owner.lease_generation);
    payload.mesh_name = target.mesh_name;
    payload.node_rid = target.node_rid;
    payload.node_generation = target.node_lifecycle_generation;
}

inline std::vector<std::byte>
project_aggregate_authority_payload (std::span<const std::byte> sealed,
                                     placement_object_kind_t kind,
                                     const object_creation_target_t &target,
                                     bool require_projection = true)
{
    if (kind == placement_object_kind_t::actor) {
        if (auto actor = decode_direct_actor_authority_payload (sealed)) {
            set_authority_owner_location (*actor, target);
            return encode_actor_authority_payload (*actor);
        }
    } else if (kind == placement_object_kind_t::user_spot) {
        if (auto spot = decode_direct_user_spot_authority_payload (sealed)) {
            set_authority_owner_location (*spot, target);
            return encode_user_spot_authority_payload (*spot);
        }
    }
    if (require_projection)
        throw framework_exception_t (
          framework_error_kind_t::data_lost,
          "Relocation participant authority payload cannot be projected");
    return {sealed.begin (), sealed.end ()};
}

} // namespace zlink::framework::runtime
