/* SPDX-License-Identifier: Elastic-2.0 */

#pragma once

#include "runtime/locations/aggregate_authority_payload.hpp"
#include "runtime/locations/location_repository.hpp"

namespace zlink::framework::runtime
{
inline std::vector<std::byte> aggregate_commit_payload (const aggregate_participant_t &participant,
                                                        placement_object_kind_t kind,
                                                        const object_creation_target_t &target,
                                                        bool relocating)
{
    if (participant.owner_transition == authority_generation_transition_t::new_owner)
        return project_aggregate_authority_payload (participant.authority_payload, kind, target,
                                                    relocating);

    const auto matches = [&] (const auto &payload) {
        return payload && payload->owner_id == target.owner.owner_id
               && payload->owner_lease_generation
                    == static_cast<std::uint64_t> (target.owner.lease_generation)
               && payload->mesh_name == target.mesh_name
               && payload->node_rid.value () == target.node_rid.value ()
               && payload->node_generation == target.node_lifecycle_generation;
    };
    const auto &bytes = participant.authority_payload;
    bool matches_target = false;
    switch (kind) {
        case placement_object_kind_t::actor:
            matches_target = matches (decode_direct_actor_authority_payload (bytes));
            break;
        case placement_object_kind_t::user_spot:
            matches_target = matches (decode_direct_user_spot_authority_payload (bytes));
            break;
        case placement_object_kind_t::instance_spot:
            matches_target = matches (decode_instance_spot_authority_payload (bytes));
            break;
    }
    if (!matches_target)
        throw framework_exception_t (framework_error_kind_t::data_lost,
                                     "Preserved authority owner differs from target fence");
    return bytes;
}
} // namespace zlink::framework::runtime
