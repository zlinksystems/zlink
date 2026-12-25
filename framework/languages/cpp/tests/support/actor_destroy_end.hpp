/* SPDX-License-Identifier: Elastic-2.0 */

#pragma once

#include "runtime/actors/actor_ref_access.hpp"
#include "runtime/spots/spot_runtime.hpp"
#include <chrono>
#include <memory>
#include <string>

namespace zlink::framework::test
{
// Waits for the steps that follow the acceptance of a destroy (spec 04-actor-model §6.8). Returns
// whether they ended without a failure, which includes a destroy that has left the node already.
inline bool destroy_completed (const std::shared_ptr<detail::spot_node_builder_state_t> &node,
                               const actor_ref_t &actor,
                               std::chrono::milliseconds limit)
{
    const auto key = std::string (detail::actor_ref_access_t::actor_type (actor)) + ":"
                     + std::string (actor.actor_id ().value ());
    const auto operation = node->lane.run_sync ([&] {
        const auto found = node->destroying_actors.find (key);
        return found != node->destroying_actors.end ()
                   && found->second->generation == actor.object_generation ()
                 ? found->second
                 : nullptr;
    });
    if (!operation)
        return true;
    const auto ended = operation->terminal.task ().result_for (limit);
    return ended && *ended;
}
} // namespace zlink::framework::test
