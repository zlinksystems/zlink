/* SPDX-License-Identifier: Elastic-2.0 */
#pragma once

#include "state_lane_test_access.hpp"
#include "runtime/locations/in_memory_location_store.hpp"
#include <future>
#include <string>

namespace zlink::framework::runtime
{
struct in_memory_location_repository_test_access_t
{
    static void set_store_time (in_memory_location_repository_t &store,
                                std::chrono::system_clock::time_point now)
    {
        store._lane.run_sync ([&] { store._store_now = [now] { return now; }; });
    }

    static void seed (in_memory_location_repository_t &store,
                      const authority_key_t &key,
                      const authority_snapshot_t &record)
    {
        store._lane.run_sync ([&] { store._authorities.insert_or_assign (key.value, record); });
    }

    static void stop_mesh_node (in_memory_location_repository_t &store,
                                const std::string &mesh,
                                const std::string &rid)
    {
        const auto key =
          in_memory_location_repository_t::mesh_node_key (mesh, zlink::routing_id_t::from (rid));
        store._mesh_nodes.at (key).state = framework_runtime_state_t::stopped;
    }

    static void corrupt_creation_reference (in_memory_location_repository_t &store,
                                            const authority_key_t &key)
    {
        store._authorities.at (key.value).pending_creation->request_content_reference =
          "unrecognized";
    }

    static void clear_actor_pending_capacity (in_memory_location_repository_t &store,
                                              const object_creation_target_t &target)
    {
        store._pending_by_placement.erase (
          in_memory_location_repository_t::actor_capacity_key (target));
    }

    static void expire (in_memory_location_repository_t &repository, const std::string &owner)
    {
        repository._lane.run ([&] { repository._leases.at (owner).lease_expires_at = {}; }).get ();
    }

    static void advance_descriptor_generation (in_memory_location_repository_t &repository)
    {
        repository._lane.run ([&] { ++repository._mesh_nodes.begin ()->second.lease_generation; })
          .get ();
    }

    static auto save_owner (in_memory_location_repository_t &repository,
                            const location_owner_token_t &owner)
    {
        const auto row = repository._leases.at (owner.owner_id);
        return [&repository, owner, row] {
            repository._leases[owner.owner_id] = row;
            repository._active_lease_generations[owner.owner_id] = owner.lease_generation;
        };
    }

    static std::promise<void> hold_lane (in_memory_location_repository_t &store)
    {
        return state_lane_test_access_t::hold_lane (store._lane);
    }
};
} // namespace zlink::framework::runtime
