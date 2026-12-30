/* SPDX-License-Identifier: Elastic-2.0 */
#pragma once

#include <algorithm>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <functional>
#include <memory>
#include <mutex>
#include <queue>
#include <stop_token>
#include <thread>
#include <vector>

namespace zlink::framework::detail
{

struct deadline_state_t
{
    std::atomic_bool cancelled{false};
};

// Only periodic registrations can be discarded under the scheduler lock:
// their wakeups hold neither the application owner nor its callback.
struct periodic_wakeup_t
{
    struct target_t
    {
        virtual ~target_t () = default;
        virtual void submit (std::chrono::steady_clock::time_point at) noexcept = 0;
    };
    std::weak_ptr<target_t> target;
    std::chrono::steady_clock::time_point at;

    void operator() () const noexcept
    {
        if (const auto owner = target.lock ())
            owner->submit (at);
    }
};

class deadline_scheduler_t
{
    friend struct deadline_scheduler_test_access_t;

  public:
    static deadline_scheduler_t &instance ();

    void schedule (std::chrono::steady_clock::time_point at,
                   std::shared_ptr<deadline_state_t> state,
                   std::function<void ()> callback)
    {
        {
            std::lock_guard lock (_mutex);
            _deadlines.push (
              deadline_t{at, _next_sequence++, std::move (state), std::move (callback)});
        }
        _changed.notify_one ();
    }

    std::uint64_t scheduled_count ()
    {
        std::lock_guard lock (_mutex);
        return _next_sequence - 1;
    }

    // Periodic callbacks only capture weak references. Compact cancelled registrations
    // behind earlier live deadlines without rescanning the heap on every cancellation.
    void cancel_periodic (const std::shared_ptr<deadline_state_t> &state) noexcept
    {
        {
            std::lock_guard lock (_mutex);
            if (state->cancelled.exchange (true, std::memory_order_acq_rel))
                return;
            if (++retired_count () >= 64 && retired_count () >= _deadlines.size () / 2) {
                _deadlines.compact ();
                retired_count () = 0;
            }
        }
        _changed.notify_one ();
    }

    void wake () noexcept { _changed.notify_one (); }

  private:
    struct deadline_t
    {
        std::chrono::steady_clock::time_point at;
        std::uint64_t sequence;
        std::shared_ptr<deadline_state_t> state;
        std::function<void ()> callback;

        bool retired_periodic () const noexcept
        {
            return state->cancelled.load (std::memory_order_acquire)
                   && callback.target<periodic_wakeup_t> () != nullptr;
        }
    };

    struct later_deadline_t
    {
        bool operator() (const deadline_t &left, const deadline_t &right) const noexcept
        {
            return left.at == right.at ? left.sequence > right.sequence : left.at > right.at;
        }
    };

    deadline_scheduler_t () : _worker ([this] (std::stop_token stop) { run (stop); }) {}

    ~deadline_scheduler_t ()
    {
        {
            std::lock_guard lock (_mutex);
            _worker.request_stop ();
        }
        _changed.notify_all ();
    }

    void run (std::stop_token stop)
    {
        std::unique_lock lock (_mutex);
        while (!stop.stop_requested ()) {
            while (!_deadlines.empty ()
                   && _deadlines.top ().state->cancelled.load (std::memory_order_acquire)) {
                if (_deadlines.top ().retired_periodic ())
                    --retired_count ();
                _deadlines.pop ();
            }
            if (_deadlines.empty ()) {
                _changed.wait (lock,
                               [&] { return stop.stop_requested () || !_deadlines.empty (); });
                continue;
            }
            const auto at = _deadlines.top ().at;
            if (_changed.wait_until (lock, at) == std::cv_status::no_timeout) {
                continue;
            }
            dispatch_due (lock, std::chrono::steady_clock::now ());
        }
    }

    void dispatch_due (std::unique_lock<std::mutex> &lock,
                       std::chrono::steady_clock::time_point now)
    {
        while (!_deadlines.empty () && _deadlines.top ().at <= now) {
            auto deadline = std::move (const_cast<deadline_t &> (_deadlines.top ()));
            _deadlines.pop ();
            if (deadline.retired_periodic ())
                --retired_count ();
            if (deadline.state->cancelled.exchange (true, std::memory_order_acq_rel))
                continue;
            lock.unlock ();
            deadline.callback ();
            lock.lock ();
        }
    }

    std::mutex _mutex;
    std::condition_variable _changed;
    struct deadline_queue_t
        : std::priority_queue<deadline_t, std::vector<deadline_t>, later_deadline_t>
    {
        void compact ()
        {
            std::erase_if (c, [] (const auto &item) { return item.retired_periodic (); });
            std::make_heap (c.begin (), c.end (), comp);
        }
    };
    deadline_queue_t _deadlines;
    // The process singleton owns the count under _mutex. The inline worker
    // contract keeps the layout of the scheduler and its deadline tokens.
    static std::size_t &retired_count () noexcept;
    std::uint64_t _next_sequence = 1;
    std::jthread _worker;
};


} // namespace zlink::framework::detail
