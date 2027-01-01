/* SPDX-License-Identifier: Elastic-2.0 */
#pragma once

#include <zlink/framework/detail/deadline_scheduler.hpp>

#include <optional>

namespace zlink::framework::detail
{
struct deadline_scheduler_test_access_t
{
    static std::size_t queue_size ()
    {
        auto &scheduler = deadline_scheduler_t::instance ();
        std::lock_guard lock (scheduler._mutex);
        return scheduler._deadlines.size ();
    }
    static std::vector<std::function<void ()>> take_due (std::chrono::steady_clock::time_point now)
    {
        auto &scheduler = deadline_scheduler_t::instance ();
        std::lock_guard lock (scheduler._mutex);
        std::vector<std::function<void ()>> callbacks;
        while (!scheduler._deadlines.empty () && scheduler._deadlines.top ().at <= now) {
            auto deadline = std::move (
              const_cast<deadline_scheduler_t::deadline_t &> (scheduler._deadlines.top ()));
            scheduler._deadlines.pop ();
            if (deadline.retired_periodic ())
                --scheduler.retired_count ();
            if (!deadline.state->cancelled.exchange (true, std::memory_order_acq_rel))
                callbacks.push_back (std::move (deadline.callback));
        }
        return callbacks;
    }

    struct pending_deadline_t
    {
        std::chrono::steady_clock::time_point at;
        std::shared_ptr<deadline_state_t> state;
    };

    static std::optional<pending_deadline_t>
    find_pending (std::chrono::steady_clock::time_point first,
                  std::chrono::steady_clock::time_point last,
                  std::uint64_t scheduled_after)
    {
        auto &scheduler = deadline_scheduler_t::instance ();
        std::lock_guard lock (scheduler._mutex);
        auto deadlines = scheduler._deadlines;
        std::optional<pending_deadline_t> found;
        while (!deadlines.empty () && deadlines.top ().at <= last) {
            const auto &candidate = deadlines.top ();
            if (candidate.sequence > scheduled_after && candidate.at >= first
                && !candidate.state->cancelled.load ()) {
                if (found)
                    return {};
                found.emplace (pending_deadline_t{candidate.at, candidate.state});
            }
            deadlines.pop ();
        }
        return found;
    }

    static void advance_to (std::chrono::steady_clock::time_point now)
    {
        auto &scheduler = deadline_scheduler_t::instance ();
        std::unique_lock lock (scheduler._mutex);
        scheduler.dispatch_due (lock, now);
    }
};
} // namespace zlink::framework::detail
