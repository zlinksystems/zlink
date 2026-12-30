/* SPDX-License-Identifier: Elastic-2.0 */

#if defined(__linux__)
#include "../support/linux_thread_counts.hpp"
#endif
#include "manual_deadlines.hpp"
#include "manual_internal_scheduler.hpp"
#include "runtime/spots/spot_runtime.hpp"
#include "runtime/timers/timer_runtime.hpp"
#include "runtime_failure_fixture.hpp"

#include <gtest/gtest.h>

#include <future>

namespace
{

namespace fw = zlink::framework;
using namespace std::chrono_literals;

struct timer_spot_t
{
    int old_calls = 0;
    int new_calls = 0;
    std::optional<fw::timer_tick_t> new_tick;
    std::function<void ()> on_first_old_callback;
};

struct old_handler_t
{
    fw::task_t<void> handle (timer_spot_t &spot, const fw::timer_tick_t &)
    {
        if (++spot.old_calls == 1 && spot.on_first_old_callback)
            spot.on_first_old_callback ();
        co_return;
    }
};

struct new_handler_t
{
    fw::task_t<void> handle (timer_spot_t &spot, const fw::timer_tick_t &tick)
    {
        ++spot.new_calls;
        spot.new_tick = tick;
        co_return;
    }
};

class SpotTimerGeneration : public testing::Test
{
  protected:
    SpotTimerGeneration ()
    {
        state->channel_runtime =
          fw::test::runtime_failure_fixture<fw::detail::channel_runtime_state_t> ();
        state->channel_runtime->serializers = &serializers;
        state->node =
          fw::test::runtime_failure_fixture<fw::detail::spot_node_builder_state_t> ("timer");
        state->spot_instance = spot;
        state->serial_queue = std::make_shared<fw::runtime::serial_execution_queue_t> (scheduler);
    }

    ~SpotTimerGeneration () override
    {
        fw::detail::timer_runtime_t::cancel_all (*state);
        scheduler.run_all ();
    }

    void post_tick (const std::shared_ptr<fw::detail::timer_state_t> &timer,
                    std::uint64_t count = 1)
    {
        fw::detail::timer_runtime_t::post_fire_count (state, timer, {}, count);
    }

    std::size_t registered_timer_count () const
    {
        return fw::detail::spot_context_access_t::state (context)->timers.snapshot ().size ();
    }

    fw::serializer_registry_t serializers;
    fw::test::manual_internal_scheduler_t scheduler;
    std::shared_ptr<timer_spot_t> spot = std::make_shared<timer_spot_t> ();
    std::shared_ptr<fw::detail::spot_context_state_t> state =
      std::make_shared<fw::detail::spot_context_state_t> ();
    fw::spot_context_t context = fw::detail::spot_context_access_t::create (state);
};

TEST_F (SpotTimerGeneration, SameNameUsesNewCallback)
{
    auto first = context.add_timer<old_handler_t> ("pulse", 24h);
    const auto first_state = state->timers.snapshot ().front ();
    auto second = context.add_timer<new_handler_t> ("pulse", 48h);

    EXPECT_TRUE (first.is_disposed ());
    EXPECT_FALSE (second.is_disposed ());
    post_tick (first_state);
    post_tick (state->timers.snapshot ().back ());
    scheduler.run_all ();
    EXPECT_EQ (spot->old_calls, 0);
    EXPECT_EQ (spot->new_calls, 1);
    ASSERT_TRUE (spot->new_tick.has_value ());
    EXPECT_EQ (spot->new_tick->delivery_index, 1u);
    EXPECT_EQ (spot->new_tick->period, 48h);
}

TEST_F (SpotTimerGeneration, RepeatedReplacementKeepsOnlyTheLiveGeneration)
{
    auto timer = context.add_timer<old_handler_t> ("pulse", 24h);
    for (int i = 0; i < 100; ++i) {
        auto replacement = context.add_timer<old_handler_t> ("pulse", 24h);
        ASSERT_TRUE (timer.is_disposed ());
        timer = std::move (replacement);
    }

    EXPECT_EQ (registered_timer_count (), 1u);
    EXPECT_FALSE (timer.is_disposed ());
}

TEST_F (SpotTimerGeneration, RepeatedCancelAndRegistrationKeepsOnlyTheLiveGeneration)
{
    auto timer = context.add_timer<old_handler_t> ("pulse", 24h);
    for (int i = 0; i < 100; ++i) {
        ASSERT_TRUE (timer.cancel ().result ());
        timer = context.add_timer<old_handler_t> ("pulse", 24h);
    }

    EXPECT_EQ (registered_timer_count (), 1u);
    ASSERT_TRUE (timer.cancel ().result ());
    EXPECT_EQ (registered_timer_count (), 0u);
}

TEST_F (SpotTimerGeneration, DropsTickQueuedBeforeReplacement)
{
    auto first = context.add_timer<old_handler_t> ("pulse", 24h);
    post_tick (state->timers.snapshot ().front ());
    ASSERT_EQ (state->serial_queue->pending_count (), 1u);

    auto second = context.add_timer<new_handler_t> ("pulse", 24h);
    post_tick (state->timers.snapshot ().back ());
    scheduler.run_all ();

    EXPECT_EQ (spot->old_calls, 0);
    EXPECT_EQ (spot->new_calls, 1);
    EXPECT_TRUE (first.cancel ().result ());
    EXPECT_TRUE (first.cancel ().result ());
    EXPECT_FALSE (second.is_disposed ());
}

TEST_F (SpotTimerGeneration, RetainsCancelledTimerUntilItsCallbackReturns)
{
    auto timer = context.add_timer<old_handler_t> ("pulse", 24h);
    std::optional<fw::task_t<void>> cancellation;
    spot->on_first_old_callback = [&] {
        cancellation.emplace (timer.cancel ());
        EXPECT_FALSE (cancellation->await_ready ());
        EXPECT_EQ (registered_timer_count (), 1u);
    };

    post_tick (state->timers.snapshot ().front ());
    scheduler.run_all ();

    ASSERT_TRUE (cancellation.has_value ());
    ASSERT_TRUE (cancellation->await_ready ());
    EXPECT_TRUE (cancellation->result ());
    EXPECT_EQ (registered_timer_count (), 0u);
}

TEST_F (SpotTimerGeneration, ReplacesItselfWithoutWaitingForItsOwnCallback)
{
    fw::timer_options_t options;
    options.overrun_policy = fw::timer_overrun_policy_t::catch_up_bounded;
    options.max_catch_up_ticks = 2;
    auto first = context.add_timer<old_handler_t> ("pulse", 24h, options);
    std::optional<fw::timer_t> second;
    std::optional<fw::task_t<void>> first_cancel;
    std::optional<fw::task_t<void>> second_cancel;
    spot->on_first_old_callback = [&] {
        ASSERT_NO_THROW (second.emplace (context.add_timer<new_handler_t> ("pulse", 24h)));
        first_cancel.emplace (first.cancel ());
        second_cancel.emplace (first.cancel ());
        EXPECT_FALSE (first_cancel->await_ready ());
        EXPECT_FALSE (second_cancel->await_ready ());
        EXPECT_EQ (registered_timer_count (), 2u);
        post_tick (state->timers.snapshot ().back ());
    };

    post_tick (state->timers.snapshot ().front (), 2);
    scheduler.run_all ();
    spot->on_first_old_callback = {};

    ASSERT_TRUE (second.has_value ());
    EXPECT_EQ (spot->old_calls, 1);
    EXPECT_EQ (spot->new_calls, 1);
    EXPECT_EQ (registered_timer_count (), 1u);
    ASSERT_TRUE (first_cancel->await_ready ());
    ASSERT_TRUE (second_cancel->await_ready ());
    EXPECT_TRUE (first_cancel->result ());
    EXPECT_EQ (&first_cancel->result (), &second_cancel->result ());
    const auto later_cancel = first.cancel ();
    EXPECT_EQ (&first_cancel->result (), &later_cancel.result ());
}

class SpotTimerTerminal : public SpotTimerGeneration
{
  protected:
    SpotTimerTerminal ()
    {
        using namespace fw::runtime;
        state->serial_queue = std::make_shared<serial_execution_queue_t> (
          scheduler, serial_execution_queue_options_t{},
          serial_execution_queue_t::error_handler_t{}, serial_lane_policy_t::spot_wide ());
    }

    bool post_lifecycle_turn (std::function<void ()> work)
    {
        fw::runtime::serial_work_options_t options;
        options.lane = fw::runtime::serial_work_lane_t::lifecycle;
        return state->serial_queue->try_post ("inspect-timer-terminal", std::move (work),
                                              std::move (options));
    }
};

class timer_cleanup_resource_t final : public fw::detail::timer_resource_t
{
  public:
    explicit timer_cleanup_resource_t (std::function<void ()> cleanup) :
        _cleanup (std::move (cleanup))
    {
    }

    fw::result_t<void> cancel () noexcept override
    {
        _cleanup ();
        return fw::result_t<void>::success ();
    }

  private:
    std::function<void ()> _cleanup;
};

TEST_F (SpotTimerTerminal, FailedTimerIsTerminalBeforeTheNextSpotTurn)
{
    fw::timer_options_t options;
    options.stop_on_unhandled_exception = true;
    auto timer = context.add_timer<old_handler_t> ("pulse", 24h, options);
    const auto timer_state = state->timers.snapshot ().front ();
    auto inspected = std::make_shared<fw::task_completion_source_t<void>> ();
    auto next_turn = inspected->task ();

    spot->on_first_old_callback = [this, timer, inspected] {
        EXPECT_TRUE (post_lifecycle_turn ([this, timer, inspected] () mutable {
            EXPECT_TRUE (timer.is_disposed ());
            // The first cancel can synchronously clean up a stale generation.
            // Observe registry removal before calling it.
            EXPECT_EQ (registered_timer_count (), 0u) << "cleanup at next Spot turn";
            const auto terminal = timer.cancel ();
            EXPECT_TRUE (terminal.await_ready ()) << "cancel at next Spot turn";
            if (terminal.await_ready ())
                EXPECT_TRUE (terminal.result ());
            inspected->complete (fw::result_t<void>::success ());
        }));
        throw std::runtime_error ("timer handler failed");
    };

    post_tick (timer_state);
    ASSERT_TRUE (scheduler.run_until (next_turn, 2s));
    EXPECT_EQ (spot->old_calls, 1);
    const auto failures = fw::detail::timer_runtime_t::from (context).failure_events (timer);
    ASSERT_EQ (failures.size (), 1u);
    EXPECT_TRUE (failures.front ().stopped);
    EXPECT_EQ (failures.front ().message, "timer handler failed");
}

TEST_F (SpotTimerTerminal, CancelledTimerIsTerminalBeforeTheNextSpotTurn)
{
    auto timer = context.add_timer<old_handler_t> ("pulse", 24h);
    const auto timer_state = state->timers.snapshot ().front ();
    auto cleanup_entered = std::make_shared<std::promise<void>> ();
    auto entered = cleanup_entered->get_future ();
    std::promise<void> release_cleanup;
    auto released = release_cleanup.get_future ().share ();
    ASSERT_TRUE (timer_state->native_timer->cancel ());
    timer_state->native_timer =
      std::make_unique<timer_cleanup_resource_t> ([cleanup_entered, released] {
          cleanup_entered->set_value ();
          released.wait ();
      });
    auto inspected = std::make_shared<fw::task_completion_source_t<void>> ();
    auto next_turn = inspected->task ();
    std::future<fw::task_t<void>> first_cancel;
    fw::test::scope_exit_t unblock ([&] { release_cleanup.set_value (); });

    spot->on_first_old_callback = [&] {
        first_cancel =
          std::async (std::launch::async, [timer] () mutable { return timer.cancel (); });
        ASSERT_EQ (entered.wait_for (2s), std::future_status::ready);
        EXPECT_TRUE (timer.is_disposed ());
        auto pending = std::make_shared<fw::task_t<void>> (timer.cancel ());
        EXPECT_FALSE (pending->await_ready ()) << "timer callback is still active";
        EXPECT_TRUE (post_lifecycle_turn ([timer, pending, inspected] () mutable {
            EXPECT_TRUE (timer.is_disposed ());
            EXPECT_TRUE (pending->await_ready ()) << "requested cancel at next Spot turn";
            const auto terminal = timer.cancel ();
            EXPECT_TRUE (terminal.await_ready ()) << "repeat cancel at next Spot turn";
            if (terminal.await_ready ())
                EXPECT_TRUE (terminal.result ());
            inspected->complete (fw::result_t<void>::success ());
        }));
    };

    post_tick (timer_state);
    scheduler.run_all ();
    EXPECT_FALSE (next_turn.await_ready ()) << "resource cleanup is still blocked";
    unblock.run ();
    ASSERT_TRUE (scheduler.run_until (next_turn, 2s));
    ASSERT_TRUE (first_cancel.valid ());
    const auto terminal = first_cancel.get ();
    ASSERT_TRUE (terminal.await_ready ());
    EXPECT_TRUE (terminal.result ());
    EXPECT_EQ (spot->old_calls, 1);
    EXPECT_TRUE (fw::detail::timer_runtime_t::from (context).failure_events (timer).empty ());
}

} // namespace


TEST_F (SpotTimerGeneration, SharedSchedulerSection4)
{
    auto &deadlines = fw::detail::deadline_scheduler_t::instance ();
    const auto baseline = fw::detail::deadline_scheduler_test_access_t::queue_size ();
    const auto before = deadlines.scheduled_count ();
    auto first = context.add_timer<old_handler_t> ("first", 12h);
    ASSERT_EQ (deadlines.scheduled_count (), before + 1);
#if defined(__linux__)
    const auto one = fw::test::thread_counts ();
#endif
    for (int round = 0; round < 3; ++round) {
        std::vector<fw::timer_t> timers;
        for (int i = 0; i < 10000; ++i)
            timers.push_back (context.add_timer<old_handler_t> (std::to_string (i), 24h));
        ASSERT_EQ (deadlines.scheduled_count (), before + 1 + (round + 1) * 10000);
#if defined(__linux__)
        const auto registered = fw::test::thread_counts ();
        EXPECT_LE (registered.threads, one.threads);
        EXPECT_LE (registered.contexts, one.contexts);
#endif
        const auto weak = std::weak_ptr (state->timers.snapshot ().back ());
        for (auto &timer : timers)
            ASSERT_TRUE (timer.cancel ().result ());
        timers.clear ();
        EXPECT_TRUE (weak.expired ());
        EXPECT_LE (fw::detail::deadline_scheduler_test_access_t::queue_size (), baseline + 65u);
    }
    ASSERT_TRUE (first.cancel ().result ());
}

TEST_F (SpotTimerGeneration, SharedSchedulerSection4Delivery)
{
    using clock = std::chrono::steady_clock;
    using access = fw::detail::deadline_scheduler_test_access_t;
    auto &scheduler = fw::detail::deadline_scheduler_t::instance ();
    const auto before = scheduler.scheduled_count ();
    const auto origin = clock::now ();
    auto timer = context.add_timer<old_handler_t> ("pulse", 24h);
    const auto first = access::find_pending (origin + 24h, clock::now () + 24h, before);
    ASSERT_TRUE (first);
    access::advance_to (first->at);
    state->node->lane.run ([] {}).get ();
    EXPECT_EQ (spot->old_calls, 0);
    EXPECT_TRUE (access::find_pending (first->at + 24h, first->at + 24h, before + 1));
    this->scheduler.run_all ();
    EXPECT_EQ (spot->old_calls, 1);
    auto ready = access::take_due (first->at + 24h);
    ASSERT_TRUE (timer.cancel ().result ());
    for (auto &callback : ready)
        callback ();
    this->scheduler.run_all ();
    EXPECT_EQ (spot->old_calls, 1);
}

TEST_F (SpotTimerGeneration, SharedSchedulerSection4Hosts)
{
    using access = fw::detail::deadline_scheduler_test_access_t;
    using clock = std::chrono::steady_clock;
    auto other = std::make_shared<fw::detail::spot_context_state_t> ();
    other->channel_runtime = state->channel_runtime;
    other->node =
      fw::test::runtime_failure_fixture<fw::detail::spot_node_builder_state_t> ("other");
    other->spot_instance = spot;
    other->serial_queue = std::make_shared<fw::runtime::serial_execution_queue_t> (scheduler);
    auto peer = fw::detail::spot_context_access_t::create (other);
    auto blocked = context.add_timer<old_handler_t> ("first", 24h);
    auto independent = peer.add_timer<new_handler_t> ("second", 25h);
    std::promise<void> entered;
    std::promise<void> resume;
    const auto gate = resume.get_future ().share ();
    ASSERT_TRUE (state->node->lane.try_post ([&entered, gate] {
        entered.set_value ();
        gate.wait ();
    }));
    entered.get_future ().wait ();
    std::promise<void> request;
    auto delivered = request.get_future ();
    const auto at = clock::now () + 26h;
    fw::detail::deadline_scheduler_t::instance ().schedule (
      at, std::make_shared<fw::detail::deadline_state_t> (), [&request] { request.set_value (); });
    auto advance = std::async (std::launch::async, [at] { access::advance_to (at); });
    const auto ready = delivered.wait_for (5s);
    const auto posted = scheduler.wait_for_pending_work (1, 5s);
    if (posted)
        scheduler.run_all ();
    const auto other_calls = spot->new_calls;
    resume.set_value ();
    advance.get ();
    EXPECT_EQ (ready, std::future_status::ready);
    EXPECT_EQ (other_calls, 1);
    ASSERT_TRUE (blocked.cancel ().result ());
    ASSERT_TRUE (independent.cancel ().result ());
}

TEST_F (SpotTimerGeneration, SharedSchedulerSection4Order)
{
    using clock = std::chrono::steady_clock;
    using access = fw::detail::deadline_scheduler_test_access_t;
    std::vector<int> order;
    spot->on_first_old_callback = [&] { order.push_back (spot->new_calls); };
    auto later = context.add_timer<old_handler_t> ("later", 48h);
    auto earlier = context.add_timer<new_handler_t> ("earlier", 24h);
    access::advance_to (clock::now () + 49h);
    state->node->lane.run ([] {}).get ();
    scheduler.run_all ();
    EXPECT_EQ (order, std::vector<int>{1});
    ASSERT_TRUE (spot->new_tick);
    EXPECT_EQ (spot->new_tick->scheduled_index, 1u);
    ASSERT_TRUE (earlier.cancel ().result ());
    ASSERT_TRUE (later.cancel ().result ());
}

TEST_F (SpotTimerGeneration, SharedSchedulerSection4Overrun)
{
    using clock = std::chrono::steady_clock;
    using access = fw::detail::deadline_scheduler_test_access_t;
    auto &deadlines = fw::detail::deadline_scheduler_t::instance ();
    const auto before = deadlines.scheduled_count ();
    auto timer = context.add_timer<new_handler_t> ("pulse", 24h);
    for (int day = 1; day <= 3; ++day) {
        access::advance_to (clock::now () + day * 24h);
        state->node->lane.run ([] {}).get ();
    }
    EXPECT_EQ (spot->new_calls, 0);
    scheduler.run_all ();
    ASSERT_TRUE (spot->new_tick);
    EXPECT_EQ (spot->new_tick->scheduled_index, 3u);
    EXPECT_EQ (spot->new_tick->skipped_ticks, 2u);
    ASSERT_TRUE (timer.cancel ().result ());
    auto distant = context.add_timer<old_handler_t> ("distant", std::chrono::milliseconds::max ());
    EXPECT_EQ (deadlines.scheduled_count (), before + 4);
    ASSERT_TRUE (distant.cancel ().result ());
}
