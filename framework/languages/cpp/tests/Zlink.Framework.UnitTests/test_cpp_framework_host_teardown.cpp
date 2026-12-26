/* SPDX-License-Identifier: Elastic-2.0 */

#include "runtime/host/host_teardown.hpp"

#include <gtest/gtest.h>

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <mutex>
#include <thread>

namespace
{
using steady_clock_t = std::chrono::steady_clock;

struct pending_teardown_t
{
    std::mutex mutex;
    std::condition_variable changed;
    zlink::framework::detail::host_teardown_t teardown{mutex, changed};

    pending_teardown_t ()
    {
        std::lock_guard lock (mutex);
        teardown.expect_locked ();
    }
};

// Host relocation §14 step 6: the recorded teardown end time decides deadline compliance,
// even when the shutdown worker queries only after the deadline has passed.
TEST (HostTeardown, TeardownThatEndedAfterTheDeadlineMissesItForALateReader)
{
    pending_teardown_t host;
    const auto deadline = steady_clock_t::now ();
    host.teardown.end ();

    int timeout_calls = 0;
    EXPECT_FALSE (host.teardown.wait_ended_before (deadline, [&] { ++timeout_calls; }));
    EXPECT_EQ (timeout_calls, 1);
}

TEST (HostTeardown, TeardownThatEndedJustBeforeTheDeadlineMeetsItForALateReader)
{
    pending_teardown_t host;
    host.teardown.end ();
    const auto after_end = steady_clock_t::now ();
    auto deadline = steady_clock_t::now ();
    while (deadline == after_end)
        deadline = steady_clock_t::now ();
    while (steady_clock_t::now () < deadline)
        std::this_thread::yield ();

    int timeout_calls = 0;
    EXPECT_TRUE (host.teardown.wait_ended_before (deadline, [&] { ++timeout_calls; }));
    EXPECT_EQ (timeout_calls, 0);
}

TEST (HostTeardown, PendingTeardownInvokesTimeoutAtDeadlineAndWaitsForEnd)
{
    pending_teardown_t host;
    std::mutex gate_mutex;
    std::condition_variable gate_changed;
    bool timeout_fired = false;
    std::atomic_bool about_to_end{false};
    std::atomic_int timeout_calls{0};

    std::thread finisher ([&] {
        {
            std::unique_lock lock (gate_mutex);
            gate_changed.wait (lock, [&] { return timeout_fired; });
        }
        about_to_end.store (true, std::memory_order_release);
        host.teardown.end ();
    });

    const auto deadline = steady_clock_t::now () + std::chrono::milliseconds (25);
    const bool met_deadline = host.teardown.wait_ended_before (deadline, [&] {
        EXPECT_GE (steady_clock_t::now (), deadline);
        timeout_calls.fetch_add (1, std::memory_order_relaxed);
        EXPECT_FALSE (about_to_end.load (std::memory_order_acquire));
        {
            std::lock_guard lock (gate_mutex);
            timeout_fired = true;
        }
        gate_changed.notify_all ();
    });

    EXPECT_FALSE (met_deadline);
    EXPECT_EQ (timeout_calls.load (std::memory_order_relaxed), 1);
    EXPECT_TRUE (about_to_end.load (std::memory_order_acquire));
    finisher.join ();
}

TEST (HostTeardown, HostThatNeverRanHasNoTeardownToWaitFor)
{
    std::mutex mutex;
    std::condition_variable changed;
    zlink::framework::detail::host_teardown_t teardown (mutex, changed);

    int timeout_calls = 0;
    EXPECT_TRUE (teardown.wait_ended_before (steady_clock_t::now (), [&] { ++timeout_calls; }));
    EXPECT_EQ (timeout_calls, 0);
}
} // namespace
