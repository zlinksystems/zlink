/* SPDX-License-Identifier: Elastic-2.0 */
#pragma once

#include <chrono>
#include <condition_variable>
#include <mutex>
#include <optional>

namespace zlink::framework::detail
{

// Records when app_t::run () ends its teardown and decides whether that end met the
// shutdown deadline. The host lends its teardown mutex and condition variable.
class host_teardown_t
{
  public:
    host_teardown_t (std::mutex &mutex, std::condition_variable &changed) :
        _mutex (mutex), _changed (changed)
    {
    }

    host_teardown_t (const host_teardown_t &) = delete;
    host_teardown_t &operator= (const host_teardown_t &) = delete;

    // Marks teardown as pending once run () owns resources. Caller holds the teardown mutex.
    void expect_locked () noexcept
    {
        _pending = true;
        _ended_at.reset ();
    }

    void end () noexcept
    {
        {
            std::lock_guard lock (_mutex);
            if (!_pending)
                return;
            _pending = false;
            // Capture under the mutex so a waiter that timed out at or after the deadline
            // always observes an end time at or after that deadline.
            _ended_at = std::chrono::steady_clock::now ();
        }
        _changed.notify_all ();
    }

    // Waits until teardown ends. Invokes on_timeout once when the deadline is missed,
    // either immediately when the deadline expires while teardown is still pending or after
    // teardown ends if the waiter wakes late. The recorded end time decides the result:
    // framework/doc/framework/common/spec/server/05-location-relocation/05-host-relocation-flow.ko.md#14-shutdown과-relocate의-경쟁
    template <typename OnTimeout>
    bool wait_ended_before (std::chrono::steady_clock::time_point deadline, OnTimeout &&on_timeout)
    {
        bool timed_out = false;
        std::unique_lock lock (_mutex);
        if (!_changed.wait_until (lock, deadline, [&] { return !_pending; })) {
            timed_out = true;
            lock.unlock ();
            on_timeout ();
            lock.lock ();
            _changed.wait (lock, [&] { return !_pending; });
        }
        const bool met_deadline = !_ended_at || *_ended_at < deadline;
        if (!met_deadline && !timed_out) {
            lock.unlock ();
            on_timeout ();
        }
        return met_deadline;
    }

  private:
    std::mutex &_mutex;
    std::condition_variable &_changed;
    bool _pending = false;
    std::optional<std::chrono::steady_clock::time_point> _ended_at;
};

} // namespace zlink::framework::detail
