/* SPDX-License-Identifier: Elastic-2.0 */
#pragma once

#include "runtime/execution/infrastructure_wait_guard.hpp"
#include "runtime/locations/location_runtime.hpp"
#include <thread>

namespace zlink::framework::runtime
{
struct execution_right_test_access_t
{
    // Before the first event: the times of two clocks do not compare.
    static void clock (execution_right_t &right,
                       std::function<execution_right_t::clock_t::time_point ()> now)
    {
        const std::lock_guard lock (right._mutex);
        right._now = std::move (now);
    }

    // Closes the host without a discard, as between a claim and its publication.
    static void withdraw_publication (execution_right_t &right)
    {
        {
            const std::lock_guard lock (right._mutex);
            if (right._lease)
                right._lease->published = false;
        }
        // Any event judges again.
        right.lease_lost ({});
    }
};

struct location_runtime_test_access_t
{
    static task_t<void> drain_repository_operations (location_runtime_t &runtime)
    {
        auto ambient = detail::capture_ambient_context ();
        ambient.infrastructure_wait = true;
        const auto context = detail::enter_ambient_context (ambient);
        return runtime.drain_repository_operations ();
    }

    static void wait_reply_renewal (location_runtime_t &runtime)
    {
        auto pending = runtime._lane->run_sync ([&] {
            return runtime._reply_renewal ? runtime._reply_renewal->drained.task ()
                                          : task_t<void> (result_t<void>::success ());
        });
        pending.result ().value ();
    }

    static void wait_heartbeat_publish (location_runtime_t &runtime)
    {
        for (;;) {
            auto pending = runtime._lane->run_sync ([&] () -> std::optional<task_t<void>> {
                if (!runtime._heartbeat_publish)
                    return std::nullopt;
                return runtime._heartbeat_publish->drained.task ();
            });
            if (!pending)
                return;
            pending->result ().value ();
        }
    }

    static void wait_heartbeat_followups (location_runtime_t &runtime)
    {
        for (;;) {
            auto followups = runtime._lane->run_sync ([&] {
                std::vector<task_t<void>> tasks;
                for (const auto &operation : *runtime._repository_operations) {
                    if (!operation->drained.task ().await_ready ()
                        && std::dynamic_pointer_cast<location_runtime_t::heartbeat_followup_op_t> (
                             operation)
                             != nullptr)
                        tasks.push_back (operation->drained.task ());
                }
                return tasks;
            });
            if (followups.empty ())
                break;
            for (auto &task : followups)
                task.result ().value ();
        }
        auto cleanups = runtime._lane->run_sync ([&] {
            std::vector<std::shared_ptr<location_runtime_t::discarded_authority_t>> items;
            for (const auto &operation : *runtime._repository_operations) {
                if (auto cleanup =
                      std::dynamic_pointer_cast<location_runtime_t::discarded_authority_t> (
                        operation))
                    items.push_back (std::move (cleanup));
            }
            return items;
        });
        for (const auto &cleanup : cleanups) {
            std::shared_ptr<task_t<bool>> pending;
            {
                const std::lock_guard lock (cleanup->mutex);
                pending = cleanup->pending;
            }
            if (!pending)
                continue;
            const auto outcome = pending->result ();
            if (outcome && outcome.value ())
                cleanup->drained.task ().result ().value ();
        }
    }

    using time_point = std::chrono::steady_clock::time_point;

    static execution_right_t &right (location_runtime_t &runtime)
    {
        return runtime._execution->right;
    }

    // One clock for the heartbeat and for the execution right.
    static void clock (location_runtime_t &runtime, std::function<time_point ()> now)
    {
        execution_right_test_access_t::clock (right (runtime), [now] {
            return execution_right_t::clock_t::time_point (now ().time_since_epoch ());
        });
        *runtime._lease_now = std::move (now);
    }

    // Judges at the current time, as the deadline timer does, and waits until the lane applied it.
    static execution_right_t::decision_t decide (location_runtime_t &runtime)
    {
        const auto decision = right (runtime).decision ();
        runtime._lane->run_sync ([] {});
        return decision;
    }

    static void accept (location_runtime_t &runtime,
                        location_owner_token_t token,
                        std::chrono::system_clock::time_point expires_at,
                        std::chrono::system_clock::time_point store_now,
                        time_point started_at,
                        bool renewal)
    {
        auto attempt = std::make_shared<location_runtime_t::heartbeat_attempt_t> (
          &runtime, started_at, time_point::max (),
          std::weak_ptr<location_runtime_t::heartbeat_owner_t>{});
        location_runtime_t::lease_request_t request (runtime._execution);
        location_runtime_t::heartbeat_accept (attempt, request.settle (), std::move (token),
                                              expires_at, store_now, renewal)
          .result ()
          .value ();
    }

    // One renewal of the heartbeat loop.
    static void heartbeat (location_runtime_t &runtime,
                           time_point started_at,
                           std::function<void ()> submitted = {})
    {
        auto owner = std::make_shared<location_runtime_t::heartbeat_owner_t> ();
        auto attempt = std::make_shared<location_runtime_t::heartbeat_attempt_t> (
          &runtime, started_at, started_at + runtime._options.owner_lease_renew_timeout, owner);
        owner->current = attempt;
        auto pending = location_runtime_t::heartbeat_renew_once_async (attempt);
        if (submitted)
            submitted ();
        pending.result ().value ();
    }

    static task_t<void> heartbeat_async (location_runtime_t &runtime, time_point started_at)
    {
        auto owner = std::make_shared<location_runtime_t::heartbeat_owner_t> ();
        auto attempt = std::make_shared<location_runtime_t::heartbeat_attempt_t> (
          &runtime, started_at, started_at + runtime._options.owner_lease_renew_timeout, owner);
        owner->current = attempt;
        co_await location_runtime_t::heartbeat_renew_once_async (attempt);
    }

    template <class Predicate>
    static bool wait_on_lane (location_runtime_t &runtime, Predicate observed, time_point deadline)
    {
        for (;;) {
            if (runtime._lane->run_sync (observed))
                return true;
            if (std::chrono::steady_clock::now () >= deadline)
                return false;
            std::this_thread::yield ();
        }
    }

    static auto snapshot (const location_runtime_t &runtime)
    {
        return std::atomic_load_explicit (runtime._owner_lease.get (), std::memory_order_acquire);
    }

    // Runs the heartbeat on the given clock. The wait before each renewal receives the
    // remaining time and returns false to stop.
    template <typename Now, typename Wait>
    static void run_heartbeat (location_runtime_t &runtime, Now now, Wait wait)
    {
        const auto claim_started_at = now ();
        runtime.renew_owner_lease_once ();
        auto heartbeat = std::make_shared<location_runtime_t::heartbeat_owner_t> ();
        runtime.heartbeat_loop (heartbeat, claim_started_at, now,
                                [&] (auto &, auto &, auto remaining, auto, auto...) {
                                    if (!wait (remaining))
                                        heartbeat->stop.store (true, std::memory_order_release);
                                });
    }

    template <typename Now>
    static std::chrono::milliseconds first_heartbeat_delay (location_runtime_t &runtime, Now now)
    {
        auto delay = std::chrono::milliseconds::zero ();
        run_heartbeat (runtime, now, [&] (std::chrono::milliseconds remaining) {
            delay = remaining;
            return false;
        });
        return delay;
    }
    static std::size_t pending_store_operations (location_runtime_t &runtime)
    {
        return runtime._lane
          ->run_checked ([&] {
              return std::count_if (
                runtime._repository_operations->begin (), runtime._repository_operations->end (),
                [] (const auto &pending) { return !pending->drained.task ().await_ready (); });
          })
          .get ();
    }

    static std::size_t pending_discarded_cleanups (location_runtime_t &runtime)
    {
        return runtime._lane
          ->run_checked ([&] {
              return std::count_if (
                runtime._repository_operations->begin (), runtime._repository_operations->end (),
                [] (const auto &pending) {
                    return !pending->drained.task ().await_ready ()
                           && std::dynamic_pointer_cast<location_runtime_t::discarded_authority_t> (
                                pending)
                                != nullptr;
                });
          })
          .get ();
    }

    static bool cleanup_submitted (location_runtime_t &runtime,
                                   std::chrono::milliseconds timeout,
                                   std::function<void ()> advance = {})
    {
        const auto deadline = std::chrono::steady_clock::now () + timeout;
        for (;;) {
            if (advance)
                advance ();
            const bool settled = runtime._lane->run_sync ([&] {
                bool found = false;
                for (const auto &operation : *runtime._repository_operations) {
                    const auto cleanup =
                      std::dynamic_pointer_cast<location_runtime_t::discarded_authority_t> (
                        operation);
                    if (!cleanup)
                        continue;
                    found = true;
                    if (!cleanup->settled.await_ready ()
                        || (!cleanup->drained.task ().await_ready () && !cleanup->pending_ready ()))
                        return false;
                }
                return found;
            });
            if (settled)
                return true;
            if (std::chrono::steady_clock::now () >= deadline)
                return false;
            std::this_thread::yield ();
        }
    }

    // Whether the next renewal starts without waiting for its interval.
    static bool renewal_requested (location_runtime_t &runtime)
    {
        const auto heartbeat = std::atomic_load (&runtime._heartbeat_state);
        const std::lock_guard lock (heartbeat->gate);
        return heartbeat->renew_now;
    }

    static state_lane_t &lane (location_runtime_t &runtime) { return *runtime._lane; }
    static void before_discard (location_runtime_t &runtime, task_t<void> release)
    {
        auto barrier = std::make_shared<task_t<void>> (std::move (release));
        runtime._lane->run_sync ([&] {
            for (auto &observer : *runtime._execution_discard_requests) {
                observer.discard = [original = std::move (observer.discard), barrier] (
                                     serial_execution_queue_t::execution_admission_t allowed) {
                    return [] (auto original, auto barrier, auto allowed) -> task_t<void> {
                        co_await *barrier;
                        co_await original (std::move (allowed));
                    }(original, barrier, std::move (allowed));
                };
            }
        });
    }
};
} // namespace zlink::framework::runtime
