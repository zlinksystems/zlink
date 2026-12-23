/* SPDX-License-Identifier: Elastic-2.0 */
#pragma once

#include "runtime/execution/state_lane.hpp"
#include <algorithm>
#include <cstddef>
#include <future>
#include <map>
#include <mutex>
#include <stdexcept>
#include <typeindex>

namespace zlink::framework::runtime
{
struct state_lane_test_access_t
{
    static std::size_t pending_work (state_lane_t &lane)
    {
        const std::lock_guard lock (lane._mailbox_mutex);
        return lane._mailbox.size ();
    }

    static bool has_pending_work (state_lane_t &lane)
    {
        const std::lock_guard lock (lane._mailbox_mutex);
        return !lane._mailbox.empty ();
    }

    static std::size_t largest_pending_group (state_lane_t &lane)
    {
        std::lock_guard lock (lane._mailbox_mutex);
        // Each lane submission site has one erased callable type. Maintenance
        // submissions must not count toward the group of Actor operations.
        std::map<std::type_index, std::size_t> groups;
        std::size_t largest = 0;
        for (const auto &item : lane._mailbox)
            largest = std::max (largest, ++groups[std::type_index (item.work.target_type ())]);
        return largest;
    }

    static bool pending_synchronous_turn (state_lane_t &lane)
    {
        const std::lock_guard lock (lane._mailbox_mutex);
        return !lane._mailbox.empty () && !lane._mailbox.front ().work;
    }

    static bool owns_turn (state_lane_t &lane)
    {
        return lane._scheduled.load (std::memory_order_acquire);
    }

    // Returns once a turn occupies the lane; setting the promise ends that turn.
    static std::promise<void> hold_lane (state_lane_t &lane)
    {
        std::promise<void> release, entered;
        auto held = release.get_future ().share ();
        auto running = entered.get_future ();
        if (!lane.try_post ([held, &entered] {
                entered.set_value ();
                held.wait ();
            }))
            throw std::runtime_error ("state lane is closed");
        running.wait ();
        return release;
    }
};
} // namespace zlink::framework::runtime
