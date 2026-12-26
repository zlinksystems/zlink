/* SPDX-License-Identifier: Elastic-2.0 */

#include "runtime/spots/spot_runtime.hpp"
#include "runtime/streams/session_serial_executor.hpp"

#include <gtest/gtest.h>

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <future>
#include <mutex>
#include <thread>
#include <vector>

namespace
{
using namespace zlink::framework;
using namespace zlink::framework::runtime;
using zlink::framework::detail::spot_serial_executor_t;
using namespace std::chrono_literals;

// Completion timeout detects a stuck test; it is not a performance assertion.
constexpr auto completion_timeout = 30s;

struct release_guard_t
{
    std::promise<void> &promise;
    bool released = false;
    void release ()
    {
        if (!released) {
            released = true;
            promise.set_value ();
        }
    }
    ~release_guard_t () { release (); }
};

// The turns refer to the locals of their test. Each test declares the fixture after those
// locals and the release guard after the fixture, so leaving the test releases the held turns,
// ends every turn, and only then destroys what the turns refer to.
struct fixture_t
{
    std::shared_ptr<offload_executor_t> worker = std::make_shared<offload_executor_t> (4);
    state_lane_t lane;
    std::shared_ptr<spot_serial_executor_t> spot;

    explicit fixture_t (serial_lane_policy_t policy) :
        spot (std::make_shared<spot_serial_executor_t> (worker, lane, std::move (policy)))
    {
    }
    ~fixture_t ()
    {
        spot->close ();
        worker->drain ();
    }
};

// Spec §38-109: each semantic entrypoint selects its owned Spot, Actor, timer,
// and session queue without callers supplying a queue.
TEST (ZLinkFrameworkSerialExecutorLayers, SubmissionEntrypointsSelectOwnedQueues)
{
    std::promise<void> done;
    auto done_future = done.get_future ();
    std::mutex count_mutex;
    std::condition_variable count_changed;
    int count = 0;
    auto increment = [&] {
        {
            std::lock_guard lock (count_mutex);
            ++count;
        }
        count_changed.notify_one ();
    };
    auto mark = [&] (std::shared_ptr<std::promise<void>> completion) {
        return [&, completion = std::move (completion)] (auto resume) {
            increment ();
            completion->set_value ();
            resume ([] {});
        };
    };
    fixture_t fixture (serial_lane_policy_t::per_actor_spot ());
    session_serial_executor_t session (fixture.worker);
    auto spot_done = std::make_shared<std::promise<void>> ();
    auto actor_done = std::make_shared<std::promise<void>> ();
    auto timer_done = std::make_shared<std::promise<void>> ();
    ASSERT_TRUE (fixture.spot->ensure_actor_queue ("actor"));
    ASSERT_TRUE (fixture.spot->execute_spot ("spot", mark (spot_done)));
    ASSERT_TRUE (fixture.spot->execute_actor ("actor", "actor", mark (actor_done)));
    ASSERT_TRUE (fixture.spot->execute_timer ("timer", "timer", mark (timer_done)));
    ASSERT_TRUE (session.execute_application ([&] (auto resume) {
        increment ();
        done.set_value ();
        resume ([] {});
    }));
    EXPECT_EQ (done_future.wait_for (completion_timeout), std::future_status::ready);
    std::unique_lock lock (count_mutex);
    EXPECT_TRUE (count_changed.wait_for (lock, completion_timeout, [&] { return count == 4; }));
}

// Spec §111-153: PerActor gives distinct Actor queues independent turns.
TEST (ZLinkFrameworkSerialExecutorLayers, PerActorRunsDistinctActorsConcurrently)
{
    std::promise<void> release;
    auto gate = release.get_future ().share ();
    std::atomic<int> started{0};
    std::promise<void> both;
    fixture_t fixture (serial_lane_policy_t::per_actor_spot ());
    release_guard_t release_guard{release};
    for (const auto *id : {"a", "b"}) {
        ASSERT_TRUE (fixture.spot->ensure_actor_queue (id));
        ASSERT_TRUE (fixture.spot->execute_actor (id, id, [&] (auto resume) {
            if (++started == 2)
                both.set_value ();
            gate.wait ();
            resume ([] {});
        }));
    }
    EXPECT_EQ (both.get_future ().wait_for (completion_timeout), std::future_status::ready);
}

// Spec §155-168: SpotWide queues only Actor turns at Spot level; the next Actor
// payload starts after the prior payload completes. §111-153 also requires
// FIFO within one Actor in both modes.
TEST (ZLinkFrameworkSerialExecutorLayers, SpotWideSerializesActorsAndActorQueueIsFifo)
{
    std::promise<void> release, first_started, second_started;
    auto first_future = first_started.get_future ();
    auto second_future = second_started.get_future ();
    auto gate = release.get_future ().share ();
    fixture_t fixture (serial_lane_policy_t::spot_wide ());
    release_guard_t release_guard{release};
    ASSERT_TRUE (fixture.spot->ensure_actor_queue ("a"));
    ASSERT_TRUE (fixture.spot->ensure_actor_queue ("b"));
    ASSERT_TRUE (fixture.spot->execute_actor ("a", "first", [&] (auto resume) {
        first_started.set_value ();
        gate.wait ();
        resume ([] {});
    }));
    ASSERT_EQ (first_future.wait_for (completion_timeout), std::future_status::ready);
    ASSERT_TRUE (fixture.spot->execute_actor ("b", "second", [&] (auto resume) {
        second_started.set_value ();
        resume ([] {});
    }));
    EXPECT_EQ (second_future.wait_for (50ms), std::future_status::timeout);
    release_guard.release ();
    EXPECT_EQ (second_future.wait_for (completion_timeout), std::future_status::ready);
}

// Spec §111-153: a single Actor queue preserves submission order in both modes.
TEST (ZLinkFrameworkSerialExecutorLayers, SameActorPreservesSubmissionOrderInBothModes)
{
    for (const auto policy :
         {serial_lane_policy_t::per_actor_spot (), serial_lane_policy_t::spot_wide ()}) {
        std::promise<void> release, first_started, second_started;
        auto first_future = first_started.get_future ();
        auto second_future = second_started.get_future ();
        auto gate = release.get_future ().share ();
        std::mutex mutex;
        std::vector<int> order;
        fixture_t fixture (policy);
        release_guard_t release_guard{release};
        ASSERT_TRUE (fixture.spot->ensure_actor_queue ("a"));
        ASSERT_TRUE (fixture.spot->execute_actor ("a", "first", [&] (auto resume) {
            first_started.set_value ();
            gate.wait ();
            {
                std::lock_guard lock (mutex);
                order.push_back (1);
            }
            resume ([] {});
        }));
        ASSERT_EQ (first_future.wait_for (completion_timeout), std::future_status::ready);
        ASSERT_TRUE (fixture.spot->execute_actor ("a", "second", [&] (auto resume) {
            {
                std::lock_guard lock (mutex);
                order.push_back (2);
            }
            second_started.set_value ();
            resume ([] {});
        }));
        EXPECT_EQ (second_future.wait_for (50ms), std::future_status::timeout);
        release_guard.release ();
        ASSERT_EQ (second_future.wait_for (completion_timeout), std::future_status::ready);
        EXPECT_EQ (order, (std::vector<int>{1, 2}));
    }
}

// Spec §111-153: PerActor timer names have independent queues; each name is FIFO.
TEST (ZLinkFrameworkSerialExecutorLayers, PerActorTimerNamesOverlapAndRetainFifo)
{
    std::promise<void> release, first_started, second_started, other_started;
    auto first_future = first_started.get_future ();
    auto second_future = second_started.get_future ();
    auto other_future = other_started.get_future ();
    auto gate = release.get_future ().share ();
    fixture_t fixture (serial_lane_policy_t::per_actor_spot ());
    release_guard_t release_guard{release};
    ASSERT_TRUE (fixture.spot->execute_timer ("tick", "tick-first", [&] (auto resume) {
        first_started.set_value ();
        gate.wait ();
        resume ([] {});
    }));
    ASSERT_EQ (first_future.wait_for (completion_timeout), std::future_status::ready);
    ASSERT_TRUE (fixture.spot->execute_timer ("tick", "tick-second", [&] (auto resume) {
        second_started.set_value ();
        resume ([] {});
    }));
    ASSERT_TRUE (fixture.spot->execute_timer ("beat", "beat", [&] (auto resume) {
        other_started.set_value ();
        resume ([] {});
    }));
    EXPECT_EQ (other_future.wait_for (completion_timeout), std::future_status::ready);
    EXPECT_EQ (second_future.wait_for (50ms), std::future_status::timeout);
    release_guard.release ();
    EXPECT_EQ (second_future.wait_for (completion_timeout), std::future_status::ready);
}

} // namespace
