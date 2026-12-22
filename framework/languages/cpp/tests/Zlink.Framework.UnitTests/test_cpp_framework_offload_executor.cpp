/* SPDX-License-Identifier: Elastic-2.0 */
#ifdef NDEBUG
#undef NDEBUG
#endif
#include "runtime/dispatch/offload_executor.hpp"
#include "runtime/handlers/handler_registry_runtime.hpp"
#include "runtime/streams/stream_runtime.hpp"
#include "runtime/utils/available_processor_count.hpp"
#include "allocation_counter.hpp"

#include <array>
#include <atomic>
#include <cassert>
#include <cstdio>
#include <future>
#include <mutex>
#include <source_location>
#include <stdexcept>
#include <thread>
#include <utility>
#include <vector>
#if defined(__unix__)
#include <sys/wait.h>
#include <unistd.h>
#endif

namespace rt = zlink::framework::runtime;
using namespace std::chrono_literals;

#ifdef ZLINK_TEST_WRAP_NOTIFY_ONE
std::atomic_bool suppress_notify_one{false};
std::atomic_int notify_one_calls{0};
extern "C" void __real__ZNSt18condition_variable10notify_oneEv (std::condition_variable *);
extern "C" void __wrap__ZNSt18condition_variable10notify_oneEv (std::condition_variable *condition)
{
    notify_one_calls.fetch_add (1);
    if (!suppress_notify_one.load ())
        __real__ZNSt18condition_variable10notify_oneEv (condition);
}
#endif

namespace zlink::framework::runtime
{
struct offload_executor_test_access_t
{
    static std::size_t idle (offload_executor_t &executor)
    {
        std::lock_guard lock (executor._mutex);
        return [&] {
            std::size_t n = 0;
            for (auto *w = executor._idle_head; w; w = w->next_idle)
                ++n;
            return n;
        }();
    }
    static bool stopping (offload_executor_t &executor)
    {
        std::lock_guard lock (executor._mutex);
        return executor._stopping;
    }
    static void wake_workers (offload_executor_t &executor) { executor.wake_workers (); }
    static void wake_assigned_workers (offload_executor_t &executor)
    {
        std::lock_guard lock (executor._mutex);
        for (const auto &worker : executor._workers)
            if (worker->assignment)
                worker->ready.notify_one ();
    }
    // Puts a thread that ends with `release` in place of the retired worker's own thread, so the
    // join of that worker blocks. Blocking the worker's own exit instead would need a thread_local
    // destructor, and Windows starts no other thread while one of those runs.
    static void hold_retired_worker_join (offload_executor_t &executor,
                                          std::shared_future<void> release)
    {
        std::thread finished ([release] { release.wait (); });
        {
            std::lock_guard lock (executor._mutex);
            assert (executor._workers.size () == executor._live_workers + 1);
            executor._workers.back ()->thread.swap (finished);
        }
        finished.join ();
    }
};
}

namespace
{
// Names the waiting line: every case shares these helpers and one process.
void require_in_time (bool in_time, const std::source_location &caller)
{
    if (in_time)
        return;
    std::fprintf (stderr, "await timed out at line %u in %s\n",
                  static_cast<unsigned> (caller.line ()), caller.function_name ());
    std::fflush (stderr);
    assert (in_time);
}
template <typename Predicate>
void await (Predicate predicate, std::source_location caller = std::source_location::current ())
{
    const auto deadline = std::chrono::steady_clock::now () + 5s;
    while (!predicate ()) {
        require_in_time (std::chrono::steady_clock::now () < deadline, caller);
        std::this_thread::yield ();
    }
}
template <typename T>
void await (std::future<T> &future, std::source_location caller = std::source_location::current ())
{
    require_in_time (future.wait_for (5s) == std::future_status::ready, caller);
    future.get ();
}
struct test_role_t final : rt::offload_executor_t::role_t
{
    std::function<void ()> execute;
    bool run () override
    {
        execute ();
        return false;
    }
};

#ifdef ZLINK_TEST_WRAP_NOTIFY_ONE
void queued_work_reserves_independent_workers (bool internal_first)
{
    rt::offload_executor_t executor (1, 2, 0ms);
    await ([&] { return rt::offload_executor_test_access_t::idle (executor) == 1; });
    std::promise<void> release, second_entered;
    auto released = release.get_future ();
    auto second = second_entered.get_future ();
    auto first_work = [&] { released.wait (); };
    auto second_work = [&] { second_entered.set_value (); };

    suppress_notify_one.store (true);
    if (internal_first) {
        assert (executor.try_submit_internal (first_work));
        assert (executor.try_submit (second_work));
    } else {
        assert (executor.try_submit (first_work));
        assert (executor.try_submit_internal (second_work));
    }
    const auto workers = executor.live_worker_count ();
    suppress_notify_one.store (false);
    rt::offload_executor_test_access_t::wake_workers (executor);
    const bool progressed = second.wait_for (5s) == std::future_status::ready;
    release.set_value ();
    executor.drain ();
    std::fprintf (stderr, "queued work workers=%zu independent_progress=%d\n", workers, progressed);
    assert (workers == 2 && progressed);
}
#endif

using wake_scope_t = rt::offload_executor_t::deferred_wake_scope_t;

#ifdef ZLINK_TEST_WRAP_NOTIFY_ONE
// #1644: a receive batch publishes many jobs; no worker is woken while the scope is alive and
// the wake is performed when it ends.
void deferred_wake_scope_defers_worker_wakes_until_it_ends ()
{
    rt::offload_executor_t executor (4, 4, 0ms);
    await ([&] { return rt::offload_executor_test_access_t::idle (executor) == 4; });
    std::atomic_int ran{0};
    const auto before = notify_one_calls.load ();
    {
        wake_scope_t scope (executor);
        for (int index = 0; index != 4; ++index)
            assert (executor.try_submit_internal ([&ran] { ++ran; }));
        const auto woken_inside = notify_one_calls.load () - before;
        std::this_thread::sleep_for (50ms);
        std::fprintf (stderr, "deferred scope wakes_inside=%d ran_inside=%d\n", woken_inside,
                      ran.load ());
        assert (woken_inside == 0 && ran.load () == 0);
    }
    await ([&] { return ran.load () == 4; });
    // The scope leaves no residue: a later submission wakes a worker by itself.
    std::promise<void> after;
    assert (executor.try_submit_internal ([&after] { after.set_value (); }));
    auto done = after.get_future ();
    await (done);
    executor.drain ();
}
#endif

// The wake happens at scope exit on every path, including exceptions, so queued work always runs.
void deferred_wake_scope_wakes_on_exception_unwind ()
{
    rt::offload_executor_t executor (2, 2, 0ms);
    await ([&] { return rt::offload_executor_test_access_t::idle (executor) == 2; });
    std::promise<void> ran;
    auto ran_future = ran.get_future ();
    try {
        wake_scope_t scope (executor);
        assert (executor.try_submit_internal ([&ran] { ran.set_value (); }));
        throw std::runtime_error ("batch aborted");
    }
    catch (const std::runtime_error &) {
    }
    await (ran_future);
    executor.drain ();
}

void deferred_batch_never_starts_more_than_its_parallelism_limit ()
{
    constexpr std::size_t limit = 2;
    rt::offload_executor_t executor (0, 8, 0ms, "zlink-test-batch", limit);
    std::promise<void> release;
    auto released = release.get_future ().share ();
    std::atomic_int entered{0};
    {
        wake_scope_t scope (executor);
        for (int index = 0; index != 7; ++index)
            assert (executor.try_submit_internal ([&] {
                ++entered;
                released.wait ();
            }));
        assert (executor.live_worker_count () <= limit);
    }
    await ([&] { return entered.load () == static_cast<int> (limit); });
    assert (executor.live_worker_count () <= limit);
    release.set_value ();
    executor.drain ();
}

#ifdef ZLINK_TEST_WRAP_NOTIFY_ONE
void deferred_batch_wakes_at_most_max_batch_parallelism_workers ()
{
    constexpr std::size_t limit = 2;
    rt::offload_executor_t executor (4, 4, 0ms, "zlink-test-s2-wake", limit);
    await ([&] { return rt::offload_executor_test_access_t::idle (executor) == 4; });
    std::promise<void> release;
    auto released = release.get_future ().share ();
    std::atomic_int entered{0};
    const auto before = notify_one_calls.load ();
    {
        wake_scope_t scope (executor);
        for (int index = 0; index != 6; ++index)
            assert (executor.try_submit_internal ([&] {
                ++entered;
                released.wait ();
            }));
    }
    await ([&] { return entered.load () == static_cast<int> (limit); });
    const auto woken = notify_one_calls.load () - before;
    assert (woken == static_cast<int> (limit));
    release.set_value ();
    executor.drain ();
}
#endif

void production_pools_respect_s1_s2_s3_defaults ()
{
    const auto expected_workers = rt::default_channel_handler_worker_count ();

    const auto handler_executor = zlink::framework::detail::handler_invocation_executor ();
    assert (handler_executor != nullptr);
    assert (handler_executor->max_worker_count () == expected_workers);
    assert (handler_executor->idle_timeout () == rt::default_worker_idle_timeout);
    assert (handler_executor->idle_timeout () >= 1s);
    assert (handler_executor->max_batch_parallelism () == expected_workers);
    assert (handler_executor->shared_budget () == rt::default_application_worker_budget ());

    zlink::framework::detail::configure_stream_dispatch_executor ();
    const auto stream_executor = zlink::framework::detail::stream_dispatch_executor_for_batch ();
    assert (stream_executor != nullptr);
    assert (stream_executor->max_worker_count () == expected_workers);
    assert (stream_executor->idle_timeout () == rt::default_worker_idle_timeout);
    assert (stream_executor->idle_timeout () >= 1s);
    assert (stream_executor->max_batch_parallelism () == expected_workers);
    assert (stream_executor->shared_budget () == rt::default_application_worker_budget ());
    zlink::framework::detail::shutdown_stream_dispatch_executor ();
}

void shared_budget_coordinates_multiple_pools_with_floor_two ()
{
    auto budget = std::make_shared<rt::shared_worker_budget_t> (4);
    rt::offload_executor_t pool_a (0, 6, 30s, "zlink-test-a", 6, budget);
    rt::offload_executor_t pool_b (0, 6, 30s, "zlink-test-b", 6, budget);

    std::promise<void> release_a, release_b;
    auto wait_a = release_a.get_future ().share ();
    auto wait_b = release_b.get_future ().share ();
    std::atomic_int entered_a{0}, entered_b{0};

    for (int i = 0; i < 4; ++i) {
        assert (pool_a.try_submit_internal ([&] {
            ++entered_a;
            wait_a.wait ();
        }));
    }
    await ([&] { return entered_a.load () == 4; });
    assert (pool_a.live_worker_count () == 4);
    assert (budget->claimed () == 4);

    // Budget is saturated by pool_a; pool_b still gets its S1 floor of 2 workers
    // and must not spawn workers 3..4 while pool_a holds the shared budget.
    for (int i = 0; i < 4; ++i) {
        assert (pool_b.try_submit_internal ([&] {
            ++entered_b;
            wait_b.wait ();
        }));
    }
    await ([&] { return entered_b.load () == 2; });
    assert (pool_b.live_worker_count () == 2);
    assert (budget->claimed () == 6);

    release_a.set_value ();
    pool_a.drain ();
    assert (budget->claimed () == 2);

    release_b.set_value ();
    pool_b.drain ();
    assert (budget->claimed () == 0);
}

void internal_submission_does_not_allocate_a_callable_wrapper ()
{
    rt::offload_executor_t executor (1);
    std::promise<void> entered, release;
    auto released = release.get_future ();
    assert (executor.try_submit_internal ([&] {
        entered.set_value ();
        await (released);
    }));
    auto started = entered.get_future ();
    await (started);

    std::atomic_size_t calls{0};
    constexpr std::size_t submissions = 32;
    const auto wrappers = zlink::framework::tests::count_allocations (
      [&] {
          for (std::size_t index = 0; index != submissions; ++index)
              assert (executor.try_submit_internal ([&calls] { ++calls; }));
      },
      sizeof (std::function<void ()>));
    release.set_value ();
    executor.drain ();
    std::fprintf (stderr, "internal submissions=%zu callable-wrapper allocations=%zu\n",
                  submissions, wrappers);
    assert (calls == submissions);
    assert (wrappers == 0);
}

void cancellable_work_preserves_stop_and_exception_isolation ()
{
    rt::offload_executor_t executor (1);
    std::promise<void> entered;
    std::atomic_bool continuation_ran{false};
    assert (executor.try_submit_cancellable ([&] (std::stop_token token) {
        assert (token.stop_possible ());
        entered.set_value ();
        await ([&] { return token.stop_requested (); });
        throw std::runtime_error ("cancellable application failure");
    }));
    auto started = entered.get_future ();
    await (started);
    assert (executor.try_submit ({}));
    assert (executor.try_submit_cancellable ({}));
    assert (executor.try_submit_internal ({}));
    assert (executor.try_submit_internal ([&] { continuation_ran.store (true); }));
    executor.request_stop ();
    executor.drain ();
    assert (continuation_ran.load () && executor.drained ());
    assert (!executor.try_submit ({}));
    assert (!executor.try_submit_cancellable ({}));
}

void roles_precede_application_queue ()
{
    rt::offload_executor_t executor (1);
    std::promise<void> busy, release;
    auto released = release.get_future ();
    assert (executor.try_submit ([&] {
        busy.set_value ();
        await (released);
    }));
    auto started = busy.get_future ();
    await (started);
    std::atomic_bool application_ran{false}, role_ran{false};
    assert (executor.try_submit_internal ([&] { application_ran.store (true); }));
    auto role = std::make_shared<test_role_t> ();
    role->execute = [&] {
        assert (!application_ran.load ());
        role_ran.store (true);
    };
    assert (executor.start_role (role));
    release.set_value ();
    executor.drain ();
    assert (role_ran.load () && application_ran.load ());
}

void empty_role_list_preserves_retirement_and_internal_drain ()
{
    rt::offload_executor_t executor (0, 1, 1ms);
    std::promise<void> started, release, nested;
    auto released = release.get_future ();
    assert (executor.try_submit ([&] {
        started.set_value ();
        await (released);
        assert (executor.try_submit_internal ([&] { nested.set_value (); }));
    }));
    auto running = started.get_future ();
    await (running);
    release.set_value ();
    auto continuation = nested.get_future ();
    await (continuation);
    await ([&] { return executor.live_worker_count () == 0; });
    assert (executor.drained ());
    std::atomic_bool restarted{false};
    assert (executor.try_submit_internal ([&] { restarted.store (true); }));
    executor.drain ();
    assert (restarted.load () && executor.live_worker_count () == 0);
    assert (!executor.try_submit_internal ([] {}));
}

#ifdef ZLINK_TEST_WRAP_NOTIFY_ONE
// #56: the callers resumed by one batch submit to the same socket. Publication wakes one worker
// whatever the batch size, and each arriving worker wakes at most the next one.
void a_batch_wakes_one_worker_at_a_time ()
{
    rt::offload_executor_t executor (4);
    await ([&] { return rt::offload_executor_test_access_t::idle (executor) == 4; });
    std::promise<void> release;
    const auto released = release.get_future ().share ();
    std::atomic_int started{0};
    rt::offload_executor_t::turns_t batch;
    for (int index = 0; index != 64; ++index)
        batch.emplace_back ([&, released] {
            ++started;
            assert (released.wait_for (10s) == std::future_status::ready);
        });
    suppress_notify_one.store (true);
    const auto before = notify_one_calls.load ();
    assert (executor.try_submit_native_batch (batch));
    const auto published = notify_one_calls.load () - before;
    suppress_notify_one.store (false);
    std::fprintf (stderr, "batch items=64 woken by publication=%d\n", published);
    assert (published == 1);
    rt::offload_executor_test_access_t::wake_workers (executor);
    // Every item blocks, so the chain reaches all workers without any item returning.
    await ([&] { return started.load () == 4; });
    release.set_value ();
    executor.drain ();
    assert (started.load () == 64);
}
#endif

// Publishes its continuations itself when the pool does not take the rotation, as the product
// roles do: the handoff only tries the pool's lock.
struct publishing_role_t : rt::offload_executor_t::role_t
{
    explicit publishing_role_t (rt::offload_executor_t &executor_) : executor (executor_) {}

    rt::offload_executor_t::turns_t *completions () override { return &turns; }
    void dispatch_remaining () override
    {
        if (turns.empty ())
            return;
        ++fallbacks;
        assert (executor.try_submit_native_batch (turns));
    }

    rt::offload_executor_t &executor;
    rt::offload_executor_t::turns_t turns;
    int fallbacks = 0;
};

// A role hands over its first rotation and then receives nothing more.
struct completion_role_t final : publishing_role_t
{
    using publishing_role_t::publishing_role_t;
    std::function<void ()> receive;
    bool published = false;

    bool run () override
    {
        if (!std::exchange (published, true))
            return true;
        receive ();
        return false;
    }
};

// Blocked continuations hold only their own workers. The role needs no knowledge of the batch.
void blocked_continuations_leave_the_rest_of_their_rotation_claimable ()
{
    rt::offload_executor_t executor (4);
    await ([&] { return rt::offload_executor_test_access_t::idle (executor) == 4; });
    std::promise<void> release;
    const auto released = release.get_future ().share ();
    std::atomic_int completed{0};
    auto role = std::make_shared<completion_role_t> (executor);
    // The role holds one of the four workers, and these two hold two more.
    for (int index = 0; index != 2; ++index)
        role->turns.emplace_back (
          [released] { assert (released.wait_for (10s) == std::future_status::ready); });
    for (int index = 0; index != 64; ++index)
        role->turns.emplace_back ([&] { ++completed; });
    role->receive = [released] { assert (released.wait_for (10s) == std::future_status::ready); };
    assert (executor.start_role (role));
    await ([&] { return completed.load () == 64; });
    release.set_value ();
    executor.drain ();
}

// Runs the given receive turns, then ends.
struct waiting_role_t final : publishing_role_t
{
    using publishing_role_t::publishing_role_t;
    std::vector<std::function<void ()>> rotations;
    std::size_t next = 0;

    bool run () override
    {
        rotations[next]();
        return ++next != rotations.size ();
    }
};

#ifdef ZLINK_TEST_WRAP_NOTIFY_ONE
// #56: the receiver runs the callers that its rotation resumed, as the reading thread does in
// the binding. No other worker is woken while the role goes on receiving.
void a_receiving_role_wakes_no_worker_for_its_continuations ()
{
    rt::offload_executor_t executor (4);
    await ([&] { return rt::offload_executor_test_access_t::idle (executor) == 4; });
    constexpr int count = 64;
    std::atomic_int completed{0};
    // Starting the role takes the pool's lock again after its wake.
    std::atomic_bool started{false};
    auto role = std::make_shared<waiting_role_t> (executor);
    role->rotations = {[&, raw = role.get ()] {
                           await ([&] { return started.load (); });
                           {
                               const rt::offload_executor_t::receive_pause_t pause (executor, *raw);
                           }
                           for (int index = 0; index != count; ++index)
                               raw->turns.emplace_back ([&] { ++completed; });
                       },
                       [&] { await ([&] { return completed.load () == count; }); }};
    const auto before = notify_one_calls.load ();
    assert (executor.start_role (role));
    started = true;
    await ([&] { return completed.load () == count; });
    const auto woken = notify_one_calls.load () - before;
    executor.drain ();
    std::fprintf (stderr, "receiving role continuations=%d woken=%d\n", count, woken);
    // One wake starts the role, one hands it over.
    assert (woken == 2);
}
#endif

#ifdef ZLINK_TEST_WRAP_NOTIFY_ONE
// A pause inside another one ends while the role still waits. The worker that arrives then still
// brings the next one before it runs a blocking item.
void an_inner_pause_leaves_the_outer_one_in_force ()
{
    rt::offload_executor_t executor (4);
    await ([&] { return rt::offload_executor_test_access_t::idle (executor) == 4; });
    std::promise<void> release;
    const auto released = release.get_future ().share ();
    std::atomic_int completed{0};
    std::atomic_bool first_started{false};
    auto role = std::make_shared<waiting_role_t> (executor);
    role->rotations = {[&, raw = role.get ()] {
                           {
                               const rt::offload_executor_t::receive_pause_t pause (executor, *raw);
                           }
                           raw->turns.emplace_back ([&, released] {
                               first_started = true;
                               assert (released.wait_for (10s) == std::future_status::ready);
                           });
                           raw->turns.emplace_back ([released] {
                               assert (released.wait_for (10s) == std::future_status::ready);
                           });
                           for (int index = 0; index != 64; ++index)
                               raw->turns.emplace_back ([&] { ++completed; });
                       },
                       [&, released, raw = role.get ()] {
                           await ([&] { return first_started.load (); });
                           // Hold the wake of the outer pause until the inner one has ended.
                           suppress_notify_one.store (true);
                           const rt::offload_executor_t::receive_pause_t outer (executor, *raw);
                           {
                               const rt::offload_executor_t::receive_pause_t inner (executor, *raw);
                           }
                           suppress_notify_one.store (false);
                           rt::offload_executor_test_access_t::wake_assigned_workers (executor);
                           assert (released.wait_for (10s) == std::future_status::ready);
                       }};
    assert (executor.start_role (role));
    await ([&] { return completed.load () == 64; });
    release.set_value ();
    executor.drain ();
}
#endif

// The role's next wait, or its end, releases the items behind blocked continuations.
void a_waiting_role_leaves_no_continuation_behind_a_blocked_one (bool role_ends)
{
    rt::offload_executor_t executor (4);
    await ([&] { return rt::offload_executor_test_access_t::idle (executor) == 4; });
    std::promise<void> release;
    const auto released = release.get_future ().share ();
    std::atomic_int completed{0};
    auto role = std::make_shared<waiting_role_t> (executor);
    role->rotations = {[&, raw = role.get ()] {
                           {
                               const rt::offload_executor_t::receive_pause_t pause (executor, *raw);
                           }
                           for (int index = 0; index != 2; ++index)
                               raw->turns.emplace_back ([released] {
                                   assert (released.wait_for (10s) == std::future_status::ready);
                               });
                           for (int index = 0; index != 64; ++index)
                               raw->turns.emplace_back ([&] { ++completed; });
                       },
                       [&, released, role_ends, raw = role.get ()] {
                           if (role_ends)
                               return;
                           const rt::offload_executor_t::receive_pause_t pause (executor, *raw);
                           assert (released.wait_for (10s) == std::future_status::ready);
                       }};
    assert (executor.start_role (role));
    await ([&] { return completed.load () == 64; });
    release.set_value ();
    executor.drain ();
}

// A rotation that brings no completion hands nothing over, and the role may never wait while
// readiness goes on. Each such rotation still brings one worker past a blocked continuation.
void rotations_without_a_handoff_leave_no_continuation_behind_a_blocked_one ()
{
    rt::offload_executor_t executor (4);
    await ([&] { return rt::offload_executor_test_access_t::idle (executor) == 4; });
    std::promise<void> release;
    const auto released = release.get_future ().share ();
    std::atomic_int completed{0};
    struct rotating_role_t final : publishing_role_t
    {
        using publishing_role_t::publishing_role_t;
        std::function<bool ()> receive;
        bool run () override { return receive (); }
    };
    auto role = std::make_shared<rotating_role_t> (executor);
    const auto deadline = std::chrono::steady_clock::now () + 5s;
    role->receive = [&, released, raw = role.get (), rotation = 0] () mutable {
        if (rotation++ != 0)
            return completed.load () != 64 && std::chrono::steady_clock::now () < deadline;
        {
            const rt::offload_executor_t::receive_pause_t pause (executor, *raw);
        }
        for (int index = 0; index != 2; ++index)
            raw->turns.emplace_back (
              [released] { assert (released.wait_for (10s) == std::future_status::ready); });
        for (int index = 0; index != 64; ++index)
            raw->turns.emplace_back ([&] { ++completed; });
        return true;
    };
    assert (executor.start_role (role));
    const auto progressed = [&] {
        while (completed.load () != 64 && std::chrono::steady_clock::now () < deadline)
            std::this_thread::yield ();
        return std::chrono::steady_clock::now () < deadline;
    }();
    release.set_value ();
    executor.drain ();
    assert (progressed && "empty rotations left continuations behind a blocked one");
}

// Each batch depends on the role that handed it over. Another role of the same pool that goes on
// receiving, as two hosts in one process do, does not hold the items of a role that waits.
void a_receiving_role_holds_no_continuation_of_a_waiting_role ()
{
    rt::offload_executor_t executor (4);
    await ([&] { return rt::offload_executor_test_access_t::idle (executor) == 4; });
    std::promise<void> release, receiving;
    const auto released = release.get_future ().share ();
    auto busy_started = receiving.get_future ();
    std::atomic_int completed{0};
    auto busy = std::make_shared<waiting_role_t> (executor);
    busy->rotations = {[&, released, raw = busy.get ()] {
        {
            const rt::offload_executor_t::receive_pause_t pause (executor, *raw);
        }
        receiving.set_value ();
        assert (released.wait_for (10s) == std::future_status::ready);
    }};
    assert (executor.start_role (busy));
    await (busy_started);
    auto role = std::make_shared<waiting_role_t> (executor);
    role->rotations = {[&, released, raw = role.get ()] {
                           {
                               const rt::offload_executor_t::receive_pause_t pause (executor, *raw);
                           }
                           raw->turns.emplace_back ([released] {
                               assert (released.wait_for (10s) == std::future_status::ready);
                           });
                           for (int index = 0; index != 64; ++index)
                               raw->turns.emplace_back ([&] { ++completed; });
                       },
                       [&, released, raw = role.get ()] {
                           const rt::offload_executor_t::receive_pause_t pause (executor, *raw);
                           assert (released.wait_for (10s) == std::future_status::ready);
                       }};
    assert (executor.start_role (role));
    await ([&] { return completed.load () == 64; });
    release.set_value ();
    executor.drain ();
}

// With its only application worker blocked, the role goes on receiving. The worker then finds
// the rotations queued meanwhile by itself, although the role neither waits nor ends a rotation.
void a_single_blocked_worker_resumes_the_rotations_queued_behind_it ()
{
    rt::offload_executor_t executor (1, 1, 0ms);
    await ([&] { return rt::offload_executor_test_access_t::idle (executor) == 1; });
    std::promise<void> release;
    const auto released = release.get_future ().share ();
    std::atomic_int completed{0};
    std::atomic_int rotations{0};
    auto role = std::make_shared<waiting_role_t> (executor);
    auto *raw = role.get ();
    role->rotations = {[&, raw, released] {
        {
            const rt::offload_executor_t::receive_pause_t pause (executor, *raw);
        }
        raw->turns.emplace_back ([&, released] {
            assert (released.wait_for (10s) == std::future_status::ready);
            ++completed;
        });
    }};
    for (int rotation = 0; rotation != 3; ++rotation)
        role->rotations.emplace_back ([&, raw] {
            ++rotations;
            for (int index = 0; index != 8; ++index)
                raw->turns.emplace_back ([&] { ++completed; });
        });
    role->rotations.emplace_back ([&] {
        ++rotations;
        await ([&] { return completed.load () == 25; });
    });
    executor.start_transport (role);
    await ([&] { return rotations.load () == 4; });
    assert (completed.load () == 0);
    release.set_value ();
    await ([&] { return completed.load () == 25; });
    executor.drain ();
}

// The first of each pair blocks until the second runs, so every pair needs two workers while the
// role enters a wait, leaves it or rotates without completions. A lost wake stops the test.
struct pairing_role_t final : publishing_role_t
{
    using publishing_role_t::publishing_role_t;
    static constexpr int count = 20000;

    bool run () override
    {
        const int current = rotation++;
        const bool last = current == count;
        if (!last && current % 3 == 2)
            return true;
        {
            const rt::offload_executor_t::receive_pause_t pause (executor, *this);
            if (last || current % 3 == 0)
                await ([&] { return completed.load () == 2 * pairs; });
        }
        if (last)
            return false;
        auto &second_ran = second[static_cast<std::size_t> (current)];
        turns.emplace_back ([&] {
            await ([&] { return second_ran.load (); });
            ++completed;
        });
        turns.emplace_back ([&] {
            second_ran = true;
            ++completed;
        });
        ++pairs;
        return true;
    }

    std::vector<std::atomic_bool> second = std::vector<std::atomic_bool> (count);
    std::atomic_int completed{0};
    int rotation = 0;
    int pairs = 0;
};

void concurrent_waits_and_claims_lose_no_wake ()
{
    // The role, two blocked continuations and one worker that runs the others.
    rt::offload_executor_t executor (4);
    auto role = std::make_shared<pairing_role_t> (executor);
    assert (executor.start_role (role));
    while (!executor.drained ())
        std::this_thread::yield ();
    std::fprintf (stderr, "paired continuations pairs=%d fallbacks=%d\n", role->pairs,
                  role->fallbacks);
    assert (role->completed.load () == 2 * role->pairs && role->pairs == 13334);
    executor.drain ();
}

// Draining takes over the items that a role, still between its waits, left behind blocked ones.
void a_drain_claims_the_items_behind_blocked_continuations ()
{
    rt::offload_executor_t executor (4);
    await ([&] { return rt::offload_executor_test_access_t::idle (executor) == 4; });
    std::promise<void> release, published;
    const auto released = release.get_future ().share ();
    auto handed_over = published.get_future ();
    std::atomic_int completed{0};
    auto role = std::make_shared<waiting_role_t> (executor);
    auto *raw = role.get ();
    role->rotations = {[&, raw, released] {
                           {
                               const rt::offload_executor_t::receive_pause_t pause (executor, *raw);
                           }
                           raw->turns.emplace_back ([released] {
                               assert (released.wait_for (10s) == std::future_status::ready);
                           });
                           for (int index = 0; index != 64; ++index)
                               raw->turns.emplace_back ([&] { ++completed; });
                       },
                       [&, released] {
                           published.set_value ();
                           assert (released.wait_for (10s) == std::future_status::ready);
                       }};
    assert (executor.start_role (role));
    await (handed_over);
    auto draining = std::async (std::launch::async, [&] { executor.drain (); });
    await ([&] { return completed.load () == 64; });
    release.set_value ();
    await (draining);
}

void application_drain_waits_for_work_capture_destruction ()
{
    rt::offload_executor_t executor (1);
    std::promise<void> capture_destruction_entered;
    std::promise<void> release_capture_destruction;
    auto release = release_capture_destruction.get_future ().share ();
    std::atomic_bool drain_returned{false};
    std::atomic_bool capture_destroyed_after_drain{false};
    struct capture_t
    {
        std::promise<void> &entered;
        std::shared_future<void> release;
        std::atomic_bool &drain_returned;
        std::atomic_bool &destroyed_after_drain;

        capture_t (std::promise<void> &entered_,
                   std::shared_future<void> release_,
                   std::atomic_bool &drain_returned_,
                   std::atomic_bool &destroyed_after_drain_) :
            entered (entered_),
            release (std::move (release_)),
            drain_returned (drain_returned_),
            destroyed_after_drain (destroyed_after_drain_)
        {
        }

        ~capture_t ()
        {
            entered.set_value ();
            release.wait ();
            destroyed_after_drain.store (drain_returned.load (std::memory_order_acquire),
                                         std::memory_order_release);
        }
    };

    auto capture = std::make_shared<capture_t> (capture_destruction_entered, release,
                                                drain_returned, capture_destroyed_after_drain);
    assert (executor.try_submit ([capture] {}));
    capture.reset ();
    auto draining = std::async (std::launch::async, [&] {
        executor.drain_application ();
        drain_returned.store (true, std::memory_order_release);
    });

    auto entered = capture_destruction_entered.get_future ();
    await (entered);
    const bool returned_while_capture_destruction_was_blocked =
      draining.wait_for (100ms) == std::future_status::ready;
    release_capture_destruction.set_value ();
    await (draining);
    executor.drain ();

    assert (!returned_while_capture_destruction_was_blocked);
    assert (!capture_destroyed_after_drain.load (std::memory_order_acquire));
}

void receive_role_exception_terminates ()
{
#if defined(__unix__)
    const auto child = fork ();
    assert (child >= 0);
    if (child == 0) {
        std::set_terminate ([] { _exit (73); });
        rt::offload_executor_t executor (1);
        auto role = std::make_shared<test_role_t> ();
        role->execute = [] { throw std::runtime_error ("receive role"); };
        assert (executor.start_role (role));
        executor.drain ();
        _exit (74);
    }
    int status = 0;
    assert (waitpid (child, &status, 0) == child);
    assert (WIFEXITED (status) && WEXITSTATUS (status) == 73);
#endif
}

void retired_worker_join_does_not_block_mutex ()
{
    rt::offload_executor_t executor (1, 2, 20ms);
    std::atomic_int entered_both{0};
    std::promise<void> release_both;
    auto release_both_future = release_both.get_future ().share ();
    for (int i = 0; i < 2; ++i) {
        assert (executor.try_submit ([&] {
            entered_both.fetch_add (1, std::memory_order_acq_rel);
            release_both_future.wait ();
        }));
    }
    await ([&] { return entered_both.load (std::memory_order_acquire) == 2; });
    assert (executor.live_worker_count () == 2);
    release_both.set_value ();
    await ([&] { return executor.live_worker_count () == 1; });

    std::promise<void> release_join;
    rt::offload_executor_test_access_t::hold_retired_worker_join (
      executor, release_join.get_future ().share ());

    // The remaining worker is busy, so the next submission starts a worker and joins the retired one.
    std::promise<void> blocker_entered;
    auto blocker_entered_future = blocker_entered.get_future ();
    std::promise<void> release_workers;
    auto release_workers_future = release_workers.get_future ().share ();
    assert (executor.try_submit ([&] {
        blocker_entered.set_value ();
        release_workers_future.wait ();
    }));
    await (blocker_entered_future);
    std::thread submitter (
      [&] { assert (executor.try_submit ([&] { release_workers_future.wait (); })); });

    // The new worker is counted before the join, so its count is visible only through a free mutex.
    std::promise<void> counted;
    auto counted_future = counted.get_future ();
    std::thread observer ([&] {
        while (executor.live_worker_count () != 2)
            std::this_thread::yield ();
        counted.set_value ();
    });
    const bool mutex_was_free = counted_future.wait_for (5s) == std::future_status::ready;

    release_join.set_value ();
    submitter.join ();
    observer.join ();
    release_workers.set_value ();
    executor.drain ();

    assert (mutex_was_free && "live_worker_count() blocked while retired worker join() waited");
}

void default_worker_budget_respects_s1_invariant ()
{
    constexpr std::array<std::size_t, 4> io_thread_counts{1, 2, 4, 8};
    constexpr std::array<std::size_t, 7> cpu_counts{1, 2, 4, 7, 8, 12, 32};
    for (const auto core_io_threads : io_thread_counts) {
        for (const auto cpus : cpu_counts) {
            const auto expected_cap =
              std::max<std::size_t> (2, cpus > core_io_threads ? cpus - core_io_threads : 0);
            const auto budget = rt::default_framework_worker_budget (cpus, core_io_threads);
            const auto completion = rt::default_completion_worker_count (cpus, core_io_threads);
            const auto channel = rt::default_channel_handler_worker_count (cpus, core_io_threads);
            assert (budget <= expected_cap);
            assert (completion >= 2);
            assert (channel >= 2);
            if (budget >= 4)
                assert (completion + channel == budget);
            else
                assert (completion + channel == 4);
        }
    }
}

void dispatch_pending_respects_max_batch_parallelism ()
{
    constexpr std::size_t worker_count = 8;
    constexpr std::size_t max_parallel = 2;
    constexpr std::size_t item_count = 32;

    rt::offload_executor_t executor (worker_count, worker_count, 0ms, "s2-batch-cap", max_parallel);
    std::atomic_size_t in_flight{0};
    std::atomic_size_t peak_in_flight{0};
    std::atomic_size_t executed{0};

    for (std::size_t i = 0; i < item_count; ++i) {
        assert (executor.try_submit_internal ([&] {
            const std::size_t current = in_flight.fetch_add (1, std::memory_order_acq_rel) + 1;
            std::size_t prev = peak_in_flight.load (std::memory_order_relaxed);
            while (
              current > prev
              && !peak_in_flight.compare_exchange_weak (prev, current, std::memory_order_relaxed)) {
            }
            std::this_thread::sleep_for (1ms);
            in_flight.fetch_sub (1, std::memory_order_acq_rel);
            executed.fetch_add (1, std::memory_order_relaxed);
        }));
    }
    await ([&] { return executed.load () == item_count; });
    executor.drain ();

    assert (executed.load () == item_count);
    assert (peak_in_flight.load (std::memory_order_relaxed) <= max_parallel);
}

void retained_work_does_not_starve_max_batch_parallelism ()
{
    rt::offload_executor_t executor (4, 4, 0ms, "s2-retained", 2);
    auto retained_a = executor.retain_internal_work ();
    auto retained_b = executor.retain_internal_work ();

    std::atomic_size_t completed{0};
    for (int i = 0; i < 4; ++i) {
        assert (executor.try_submit_internal (
          [&] { completed.fetch_add (1, std::memory_order_release); }));
    }
    await ([&] { return completed.load (std::memory_order_acquire) == 4; });

    retained_b.reset ();
    retained_a.reset ();
    executor.drain ();
}
} // namespace

int main ()
{
#ifdef ZLINK_TEST_WRAP_NOTIFY_ONE
    queued_work_reserves_independent_workers (true);
    queued_work_reserves_independent_workers (false);
    deferred_wake_scope_defers_worker_wakes_until_it_ends ();
    a_batch_wakes_one_worker_at_a_time ();
    a_receiving_role_wakes_no_worker_for_its_continuations ();
    an_inner_pause_leaves_the_outer_one_in_force ();
#endif
    a_waiting_role_leaves_no_continuation_behind_a_blocked_one (false);
    a_waiting_role_leaves_no_continuation_behind_a_blocked_one (true);
    blocked_continuations_leave_the_rest_of_their_rotation_claimable ();
    rotations_without_a_handoff_leave_no_continuation_behind_a_blocked_one ();
    a_receiving_role_holds_no_continuation_of_a_waiting_role ();
    a_single_blocked_worker_resumes_the_rotations_queued_behind_it ();
    concurrent_waits_and_claims_lose_no_wake ();
    a_drain_claims_the_items_behind_blocked_continuations ();
    deferred_wake_scope_wakes_on_exception_unwind ();
    deferred_batch_never_starts_more_than_its_parallelism_limit ();
#ifdef ZLINK_TEST_WRAP_NOTIFY_ONE
    deferred_batch_wakes_at_most_max_batch_parallelism_workers ();
#endif
    production_pools_respect_s1_s2_s3_defaults ();
    shared_budget_coordinates_multiple_pools_with_floor_two ();
    internal_submission_does_not_allocate_a_callable_wrapper ();
    cancellable_work_preserves_stop_and_exception_isolation ();
    application_drain_waits_for_work_capture_destruction ();
    receive_role_exception_terminates ();
    roles_precede_application_queue ();
    empty_role_list_preserves_retirement_and_internal_drain ();
    retired_worker_join_does_not_block_mutex ();
    default_worker_budget_respects_s1_invariant ();
    dispatch_pending_respects_max_batch_parallelism ();
    retained_work_does_not_starve_max_batch_parallelism ();
}
