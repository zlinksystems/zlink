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
#include <stdexcept>
#include <thread>
#include <unordered_set>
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
};
}

namespace
{
template <typename Predicate> void await (Predicate predicate)
{
    const auto deadline = std::chrono::steady_clock::now () + 5s;
    while (!predicate ()) {
        assert (std::chrono::steady_clock::now () < deadline);
        std::this_thread::yield ();
    }
}
template <typename T> void await (std::future<T> &future)
{
    assert (future.wait_for (5s) == std::future_status::ready);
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

struct retired_thread_dtor_state_t
{
    std::atomic_bool armed{false};
    std::atomic_bool entered_once{false};
    std::promise<void> dtor_entered;
    std::shared_future<void> release_dtor;
};

struct retired_thread_dtor_guard_t
{
    retired_thread_dtor_state_t *state = nullptr;
    ~retired_thread_dtor_guard_t ()
    {
        if (state && state->armed.load (std::memory_order_acquire)
            && !state->entered_once.exchange (true, std::memory_order_acq_rel)) {
            state->dtor_entered.set_value ();
            state->release_dtor.wait ();
        }
    }
};

void retired_worker_join_does_not_block_mutex ()
{
    rt::offload_executor_t executor (1, 2, 20ms);
    std::promise<void> release_dtor_promise;
    retired_thread_dtor_state_t dtor_state;
    dtor_state.release_dtor = release_dtor_promise.get_future ().share ();
    auto dtor_entered = dtor_state.dtor_entered.get_future ();
    dtor_state.armed.store (true, std::memory_order_release);

    std::atomic_int entered_both{0};
    std::promise<void> both_entered;
    auto both_entered_future = both_entered.get_future ();
    std::promise<void> release_both;
    auto release_both_future = release_both.get_future ().share ();

    for (int i = 0; i < 2; ++i) {
        assert (executor.try_submit ([&] {
            thread_local retired_thread_dtor_guard_t guard;
            guard.state = &dtor_state;
            if (entered_both.fetch_add (1, std::memory_order_acq_rel) == 1)
                both_entered.set_value ();
            release_both_future.wait ();
        }));
    }
    await (both_entered_future);
    assert (executor.live_worker_count () == 2);
    release_both.set_value ();

    await (dtor_entered);
    await ([&] { return executor.live_worker_count () == 1; });

    std::promise<void> blocker_entered;
    auto blocker_entered_future = blocker_entered.get_future ();
    std::promise<void> release_blocker;
    auto release_blocker_future = release_blocker.get_future ().share ();
    assert (executor.try_submit ([&] {
        blocker_entered.set_value ();
        release_blocker_future.wait ();
    }));
    await (blocker_entered_future);

    std::atomic_bool t1_started{false};
    std::thread t1 ([&] {
        t1_started.store (true, std::memory_order_release);
        assert (executor.try_submit ([] {}));
    });
    await ([&] { return t1_started.load (std::memory_order_acquire); });
    std::this_thread::sleep_for (20ms);

    std::promise<std::size_t> t2_done;
    auto t2_future = t2_done.get_future ();
    std::thread t2 ([&] { t2_done.set_value (executor.live_worker_count ()); });
    const bool t2_returned = t2_future.wait_for (500ms) == std::future_status::ready;

    dtor_state.armed.store (false, std::memory_order_release);
    release_dtor_promise.set_value ();
    release_blocker.set_value ();
    t2.join ();
    t1.join ();
    executor.drain ();

    assert (t2_returned && "live_worker_count() blocked while retired worker join() waited");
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
    std::mutex threads_mutex;
    std::unordered_set<std::thread::id> worker_threads;
    std::atomic_size_t executed{0};

    for (std::size_t i = 0; i < item_count; ++i) {
        assert (executor.try_submit_internal ([&] {
            {
                std::lock_guard lock (threads_mutex);
                worker_threads.insert (std::this_thread::get_id ());
            }
            std::this_thread::sleep_for (1ms);
            executed.fetch_add (1, std::memory_order_relaxed);
        }));
    }
    await ([&] { return executed.load () == item_count; });
    executor.drain ();

    assert (executed.load () == item_count);
    assert (worker_threads.size () <= max_parallel);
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
#endif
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
