/* SPDX-License-Identifier: Elastic-2.0 */
#pragma once

#include "runtime/locations/location_repository.hpp"

namespace zlink::framework::test
{
inline std::vector<std::byte> spot_authority_fixture (const object_creation_key_t &key,
                                                      std::string_view stable_type,
                                                      const object_creation_target_t &target,
                                                      bool creating)
{
    if (key.kind == placement_object_kind_t::instance_spot)
        return runtime::encode_instance_spot_authority_payload (
          {creating ? runtime::instance_spot_authority_state_t::cold_activating
                    : runtime::instance_spot_authority_state_t::ready,
           std::string (stable_type), key.global_id, target.owner.owner_id,
           static_cast<std::uint64_t> (target.owner.lease_generation), target.mesh_name,
           target.node_rid, target.node_lifecycle_generation});
    return runtime::encode_user_spot_authority_payload (
      {creating ? runtime::user_spot_authority_state_t::creating
                : runtime::user_spot_authority_state_t::ready,
       std::string (stable_type), key.global_id, target.owner.owner_id,
       static_cast<std::uint64_t> (target.owner.lease_generation), target.mesh_name,
       target.node_rid, target.node_lifecycle_generation});
}
inline std::vector<std::byte> spot_authority_fixture (const object_reserve_request_t &request,
                                                      bool creating)
{
    return spot_authority_fixture (request.key, request.intent.stable_type, request.target,
                                   creating);
}
} // namespace zlink::framework::test
