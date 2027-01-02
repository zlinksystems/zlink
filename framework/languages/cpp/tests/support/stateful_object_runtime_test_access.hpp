/* SPDX-License-Identifier: Elastic-2.0 */
#pragma once

#include "state_lane_test_access.hpp"
#include "runtime/dispatch/completion_turn.hpp"
#include "runtime/stateful/stateful_object_runtime.hpp"
#include <chrono>
#include <string_view>
#include <vector>
#include <cstddef>
#include <future>

namespace zlink::framework::runtime::stateful
{
struct stateful_object_runtime_test_access_t
{
    static state_lane_t &lane (stateful_object_runtime_t &objects) { return objects._lane; }

    static bool hold_after_source_commit (stateful_object_runtime_t &objects,
                                          std::shared_ptr<task_completion_source_t<void>> committed,
                                          std::shared_ptr<task_completion_source_t<void>> release)
    {
        return objects._lane.run_sync ([&] {
            if (objects._relocation_seals.size () != 1)
                return false;
            auto &finish = objects._relocation_seals.begin ()->second.binding->finish;
            if (!finish)
                return false;
            finish = [original = finish, committed, release] (bool restored) -> task_t<void> {
                co_await original (restored);
                if (!restored) {
                    (void) committed->complete (result_t<void>::success ());
                    co_await release->task ();
                }
            };
            return true;
        });
    }

    static bool clear_restore_identity (stateful_object_runtime_t &objects,
                                        const object_ref_t &actor)
    {
        return objects._lane.run_sync ([&] {
            const auto found = objects._objects.find ({actor.kind, actor.key});
            if (found == objects._objects.end () || found->second.reference != actor
                || !found->second.committed_restore_identity)
                return false;
            found->second.committed_restore_identity.reset ();
            return true;
        });
    }

    static bool has_actor_location_fence (stateful_object_runtime_t &objects, std::string actor_id)
    {
        return objects._lane.run_sync ([&] {
            const auto found = objects._objects.find ({object_kind_t::actor, actor_id});
            return found != objects._objects.end () && !found->second.execution_gate.expired ()
                   && found->second.location_fence.has_value ();
        });
    }

    static bool has_pending_work (stateful_object_runtime_t &objects)
    {
        return state_lane_test_access_t::has_pending_work (objects._lane);
    }

    static std::promise<void> hold_lane (stateful_object_runtime_t &objects)
    {
        return state_lane_test_access_t::hold_lane (objects._lane);
    }

    static bool wait_until_object_removed (stateful_object_runtime_t &objects,
                                           object_kind_t kind,
                                           std::string_view key,
                                           std::chrono::steady_clock::duration budget)
    {
        const auto deadline = std::chrono::steady_clock::now () + budget;
        const stateful_object_runtime_t::object_key_t target{kind, std::string (key)};
        for (;;) {
            std::shared_ptr<detail::lane_completion_waiter_t> waiter;
            const bool present = objects._lane.run_sync ([&] {
                if (!objects._objects.contains (target))
                    return false;
                waiter = std::make_shared<detail::lane_completion_waiter_t> ();
                objects._quiescence_waiters.push_back (waiter);
                return true;
            });
            if (!present)
                return true;
            const auto remaining = deadline - std::chrono::steady_clock::now ();
            if (remaining <= std::chrono::steady_clock::duration::zero ()) {
                objects._lane.run_sync ([&] { std::erase (objects._quiescence_waiters, waiter); });
                return false;
            }
            if (!waiter->task ().result_for (
                  std::chrono::ceil<std::chrono::milliseconds> (remaining))) {
                objects._lane.run_sync ([&] { std::erase (objects._quiescence_waiters, waiter); });
                return false;
            }
        }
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
