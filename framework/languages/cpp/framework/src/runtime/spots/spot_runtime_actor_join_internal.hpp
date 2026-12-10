/* SPDX-License-Identifier: Elastic-2.0 */
#pragma once

#include "spot_runtime_internal.hpp"

namespace zlink::framework::detail::spot_actor_join_detail
{

struct actor_left_key_t
{
    std::string_view actor_id;
    std::uint64_t actor_generation;
    std::string_view spot_id;
    std::uint64_t spot_generation;
    std::span<const std::uint8_t> sender;
    std::uint64_t sender_generation;

    bool operator== (const actor_left_key_t &other) const
    {
        return actor_id == other.actor_id && actor_generation == other.actor_generation
               && spot_id == other.spot_id && spot_generation == other.spot_generation
               && sender_generation == other.sender_generation
               && std::ranges::equal (sender, other.sender);
    }
};

inline actor_left_key_t
actor_left_key (const spot_node_builder_state_t::pending_remote_source_cleanup_t &entry)
{
    return {
      entry.source_actor.actor_id ().value (),      entry.source_actor.object_generation (),
      std::string_view (entry.source_spot_id),      entry.source_spot_generation,
      entry.target_identity.target_node_routing_id, entry.target_identity.target_node_generation};
}

inline actor_left_key_t
actor_left_key (const spot_node_builder_state_t::pending_remote_actor_leave_t &entry)
{
    return {entry.target_fence.actor_id,
            entry.target_fence.object_generation,
            std::string_view (entry.source_spot_id),
            entry.source_spot_generation,
            entry.target_fence.target_node_routing_id,
            entry.target_fence.target_node_generation};
}

inline bool owner_generation_advanced (std::uint64_t previous, std::uint64_t current)
{
    return current > previous;
}

} // namespace zlink::framework::detail::spot_actor_join_detail
