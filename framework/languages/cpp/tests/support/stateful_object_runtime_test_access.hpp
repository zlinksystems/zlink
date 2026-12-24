/* SPDX-License-Identifier: Elastic-2.0 */
#pragma once

#include "state_lane_test_access.hpp"
#include "runtime/stateful/stateful_object_runtime.hpp"
#include <cstddef>
#include <future>

namespace zlink::framework::runtime::stateful
{
struct stateful_object_runtime_test_access_t
{
    static state_lane_t &lane (stateful_object_runtime_t &objects) { return objects._lane; }

    static bool has_pending_work (stateful_object_runtime_t &objects)
    {
        return state_lane_test_access_t::has_pending_work (objects._lane);
    }

    static std::promise<void> hold_lane (stateful_object_runtime_t &objects)
    {
        return state_lane_test_access_t::hold_lane (objects._lane);
    }

    // Verified boundary work enters the participant FIFO before authority publication
    // opens the recovering execution gate. Read it without taking a handler claim.
    static std::optional<turn_record_t> first_application (stateful_object_runtime_t &objects,
                                                           const object_ref_t &owner)
    {
        return objects._lane.run_sync ([&] () -> std::optional<turn_record_t> {
            const auto found = objects._objects.find (objects.key_for (owner));
            if (found == objects._objects.end () || found->second.queue.application.empty ())
                return std::nullopt;
            return found->second.queue.application.front ();
        });
    }

    static std::size_t reserved_actor_count_on_lane (stateful_object_runtime_t &objects)
    {
        std::size_t count = 0;
        for (const auto &[key, object] : objects._objects) {
            if (object.reference.kind == object_kind_t::actor
                && object.reference.key.starts_with ("2610-actor-")
                && object.state == object_state_t::creating
                && objects._attempts.contains (object.attempt))
                ++count;
        }
        return count;
    }
};
} // namespace zlink::framework::runtime::stateful
