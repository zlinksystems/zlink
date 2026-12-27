/* SPDX-License-Identifier: Elastic-2.0 */
#pragma once

#include "runtime/dispatch/offload_executor.hpp"
#include <chrono>
#include <cstddef>
#include <functional>
#include <memory>
#include <mutex>
#include <optional>
#include <thread>
#include <utility>
#include <variant>

namespace zlink::framework::runtime
{
struct offload_executor_test_access_t
{
    using worker_t = offload_executor_t::worker_t;

    static std::size_t idle (offload_executor_t &executor)
    {
        std::lock_guard lock (executor.implementation ()._mutex);
        std::size_t count = 0;
        for (auto *worker = executor.implementation ()._idle_head; worker;
             worker = worker->next_idle)
            ++count;
        return count;
    }

    // A batch counts as one entry until its last item is claimed.
    static std::size_t queued (offload_executor_t &executor)
    {
        std::lock_guard lock (executor.implementation ()._mutex);
        return executor.implementation ()._queue.size ();
    }

    static bool all_idle (offload_executor_t &executor, std::size_t workers)
    {
        std::lock_guard lock (executor.implementation ()._mutex);
        return executor.implementation ().idle_workers_exceed_locked (workers - 1);
    }

    static bool receiving (offload_executor_t &executor)
    {
        std::lock_guard lock (executor.implementation ()._mutex);
        for (const auto &worker : executor.implementation ()._workers) {
            if (worker->thread.get_id () == std::this_thread::get_id ())
                return worker->assignment
                       && std::holds_alternative<std::shared_ptr<offload_executor_t::role_t>> (
                         worker->assignment->work);
        }
        return false;
    }

    static std::size_t roles (offload_executor_t &executor)
    {
        std::lock_guard lock (executor.implementation ()._mutex);
        return executor.implementation ()._role_active;
    }

    static bool stopping (offload_executor_t &executor)
    {
        std::lock_guard lock (executor.implementation ()._mutex);
        return executor.implementation ()._stopping;
    }

    static std::mutex &mutex (offload_executor_t &executor)
    {
        return executor.implementation ()._mutex;
    }

    static void wake_workers (offload_executor_t &executor)
    {
        executor.implementation ().wake_workers ();
    }

    static void wake_assigned_workers (offload_executor_t &executor)
    {
        std::lock_guard lock (executor.implementation ()._mutex);
        for (const auto &worker : executor.implementation ()._workers)
            if (worker->assignment)
                worker->ready.notify_one ();
    }

    // Exchanges the thread of the only retired worker, or returns false without one.
    static bool swap_retired_worker_thread (offload_executor_t &executor, std::thread &thread)
    {
        std::lock_guard lock (executor.implementation ()._mutex);
        if (executor.implementation ()._workers.size ()
            != executor.implementation ()._live_workers + 1)
            return false;
        executor.implementation ()._workers.back ()->thread.swap (thread);
        return true;
    }

    static std::size_t assign_and_wake (offload_executor_t &executor,
                                        offload_executor_t::turns_t work)
    {
        // Declared before the lock so that retired workers join outside the mutex.
        offload_executor_t::retired_worker_joiner_t retired;
        std::lock_guard lock (executor.implementation ()._mutex);
        executor.implementation ().push_batch_locked (work, retired.workers);
        std::size_t woken = 0;
        while (auto worker = executor.implementation ().assign_worker_locked (nullptr)) {
            worker->ready.notify_one ();
            ++woken;
        }
        return woken;
    }

    struct reserved_batch_assignments_t
    {
        bool batch_worker = false;
        bool following_worker = false;
        bool following_runs_single_work = false;
    };

    // Reserves a worker for a batch of one, then assigns one queued single work item.
    static reserved_batch_assignments_t
    assign_work_after_reserved_batch (offload_executor_t &executor)
    {
        offload_executor_t::retired_worker_joiner_t retired;
        std::lock_guard lock (executor.implementation ()._mutex);
        reserved_batch_assignments_t result;
        offload_executor_t::turns_t work;
        work.emplace_back ([] {});
        executor.implementation ().push_batch_locked (work, retired.workers);
        auto batch_worker = executor.implementation ().assign_worker_locked (nullptr);
        result.batch_worker = batch_worker != nullptr;
        executor.implementation ()._queue.push_back (
          {std::function<void ()> ([] {}), std::nullopt, true});
        auto following_worker = executor.implementation ().assign_worker_locked (nullptr);
        result.following_worker = following_worker != nullptr;
        result.following_runs_single_work =
          following_worker
          && std::holds_alternative<std::function<void ()>> (following_worker->assignment->work);
        if (batch_worker)
            batch_worker->ready.notify_one ();
        if (following_worker)
            following_worker->ready.notify_one ();
        return result;
    }

    // Slots without running threads let the test hold the successor before its
    // first instruction, and exercise reservation/stop/mutex boundaries exactly.
    struct placement_t
    {
        offload_executor_t executor{0, 1, std::chrono::milliseconds (0)};
        std::shared_ptr<worker_t> receiver = std::make_shared<worker_t> ();
        std::shared_ptr<worker_t> successor = std::make_shared<worker_t> ();
        explicit placement_t (std::shared_ptr<offload_executor_t::role_t> role)
        {
            receiver->assignment.emplace (
              offload_executor_t::work_item_t{std::move (role), std::nullopt});
            executor.implementation ()._active = executor.implementation ()._role_active = 1;
            executor.implementation ().add_idle_locked (*successor);
        }
        ~placement_t ()
        {
            executor.implementation ()._idle_head = nullptr;
            executor.implementation ()._queue.clear ();
            receiver->assignment.reset ();
            successor->assignment.reset ();
            executor.implementation ()._active = executor.implementation ()._role_active = 0;
        }
        void queue (std::function<void ()> work = [] {})
        {
            executor.implementation ()._queue.push_back ({std::move (work), std::nullopt});
        }
        bool handoff () { return !!executor.implementation ().try_handoff (*receiver); }
        void no_idle () { executor.implementation ().remove_idle_locked (*successor); }
        void stop () { executor.implementation ()._stopping = true; }
        auto lock () { return std::unique_lock (executor.implementation ()._mutex); }
        std::size_t active () const { return executor.implementation ()._active; }
        std::size_t roles () const { return executor.implementation ()._role_active; }
        std::size_t queued () const { return executor.implementation ()._queue.size (); }
        bool role_preserved () const
        {
            return receiver->assignment
                   && std::holds_alternative<std::shared_ptr<offload_executor_t::role_t>> (
                     receiver->assignment->work);
        }
    };
};
} // namespace zlink::framework::runtime
