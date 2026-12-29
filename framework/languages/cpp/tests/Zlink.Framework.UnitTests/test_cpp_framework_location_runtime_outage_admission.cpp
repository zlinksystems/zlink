/* SPDX-License-Identifier: Elastic-2.0 */
#include "../support/runtime_failure_fixture.hpp"
#include "../support/location_runtime_test_access.hpp"
#include "../support/location_reclaim_clock.hpp"

#include "../support/runtime_metric_contract.hpp"
#include "../support/manual_deadlines.hpp"
#include "../support/allocation_counter.hpp"
#include "../support/manual_internal_scheduler.hpp"

#include "runtime/diagnostics/monitoring_runtime.hpp"
#include "runtime/locations/in_memory_location_store.hpp"
#include "runtime/locations/in_memory_store_providers.hpp"
#include "runtime/locations/provider_location_repository.hpp"
#include "runtime/utils/available_processor_count.hpp"
#include <runtime/locations/location_repository.hpp>
#include "runtime/locations/location_runtime.hpp"
#include "runtime/locations/store_location_resolvers.hpp"
#include "runtime/execution/serial_handler_participant.hpp"
#include "runtime/stateful/public_store_adapters.hpp"
#include "runtime/locations/location_auto_connect_host_service.hpp"
#include "runtime/mesh/mesh_node_host_service.hpp"
#include "runtime/spots/spot_runtime.hpp"
#include "runtime/timers/timer_runtime.hpp"
#include "runtime/actors/actor_gateway_runtime.hpp"
#include "runtime/dispatch/coroutine_executor.hpp"
#include "runtime/dispatch/completion_turn.hpp"
#include <zlink/framework/contracts/configuration/detail/framework_options_validation.hpp>

#include <zlink/framework/contracts/configuration/app.hpp>

#include <gtest/gtest.h>

#include <algorithm>
#include <array>
#include <atomic>
#include <cstdio>
#include <future>
#include <latch>
#include <stop_token>
#include <thread>
#include "../support/location_runtime_outage_fixture.hpp"
#include "../support/serial_execution_queue_test_access.hpp"

namespace zlink::framework::runtime
{

namespace
{
TEST_P (StoreOutage, OnlyTurnsWithALocationPolicyReadTheExecutionClock)
{
    for (bool shared : {false, true}) {
        location_runtime_t runtime (store (), options, "clock-owner-" + std::to_string (shared));
        std::atomic_int reads = 0;
        lease_access::clock (runtime, [&] {
            ++reads;
            return clock_now.load ();
        });
        renew (runtime);
        lease_access::wait_reply_renewal (runtime);
        test::manual_internal_scheduler_t scheduler;
        auto spot = std::make_shared<serial_execution_queue_t> (
          scheduler, serial_execution_queue_options_t{},
          serial_execution_queue_t::error_handler_t{},
          shared ? serial_lane_policy_t::spot_wide () : serial_lane_policy_t::per_actor_spot ());
        auto actor = std::make_shared<serial_execution_queue_t> (scheduler);
        actor->attach_spot_gate (spot);
        int calls = 0;
        reads = 0;
        ASSERT_TRUE (actor->try_post ("without-location-policy", [&] { ++calls; }));
        scheduler.run_all ();
        EXPECT_EQ (0, reads.load ());
        spot->set_execution_policy (runtime.execution_policy ());
        actor->set_execution_policy (runtime.execution_policy ());
        scheduler.run_all ();
        // A stopped process cannot rely on a timer, so the turn itself measures the time.
        reads = 0;
        ASSERT_TRUE (actor->try_post ("with-location-policy", [&] { ++calls; }));
        scheduler.run_all ();
        EXPECT_GT (reads.load (), 0);
        EXPECT_EQ (2, calls);
        // No timer runs here: the decision comes from the turn.
        ASSERT_TRUE (actor->try_post ("queued-before-the-stall", [&] { ++calls; }));
        advance (options.owner_lease_renew_interval + options.owner_lease_renew_timeout + 1s);
        scheduler.run_all ();
        EXPECT_EQ (2, calls);
        actor->cancel_pending ();
        spot->cancel_pending ();
        scheduler.run_all ();
    }
}

TEST_P (StoreOutage, StalledHostHoldsTurnsAndTimersUntilTheNextRenewal)
{
    for (bool shared : {false, true}) {
        location_runtime_t runtime (store (), options, "stalled-owner-" + std::to_string (shared));
        claim (runtime);
        auto scheduler = std::make_shared<test::manual_internal_scheduler_t> ();
        auto spot = std::make_shared<serial_execution_queue_t> (
          *scheduler, serial_execution_queue_options_t{},
          serial_execution_queue_t::error_handler_t{},
          shared ? serial_lane_policy_t::spot_wide () : serial_lane_policy_t::per_actor_spot ());
        auto actor = std::make_shared<serial_execution_queue_t> (*scheduler);
        auto timer_queue = std::make_shared<serial_execution_queue_t> (*scheduler);
        actor->attach_spot_gate (spot);
        timer_queue->attach_spot_gate (spot);
        for (auto queue : {spot, actor, timer_queue})
            queue->set_execution_policy (runtime.execution_policy ());
        runtime
          .on_execution_discard (
            [] (auto) {}, {},
            [actor = std::weak_ptr (actor), timer = std::weak_ptr (timer_queue)] {
                if (auto queue = actor.lock ())
                    queue->execution_operation_changed ();
                if (auto queue = timer.lock ())
                    queue->execution_operation_changed ();
            })
          .result ()
          .value ();
        auto context = std::make_shared<detail::spot_context_state_t> ();
        context->serial_executor = scheduler;
        context->channel_runtime = std::make_shared<detail::channel_runtime_state_t> ();
        serializer_registry_t serializers;
        context->channel_runtime->serializers = &serializers;
        auto handler = std::make_shared<int> (0);
        auto timer = std::make_shared<detail::timer_state_t> ();
        timer->name = "deadline-timer";
        timer->serial_queue = timer_queue;
        timer->handler_instance = handler;
        int timer_calls = 0, actor_calls = 0;
        timer->handler_invoker = [&] (void *, void *, serializer_registry_t &,
                                      const timer_tick_t &) {
            ++timer_calls;
            return task_t<zlink::message_t> (result_t<zlink::message_t>::success ({}));
        };
        scheduler->run_all ();
        // One interval and one timeout may pass between two attempts.
        advance (options.owner_lease_renew_interval + options.owner_lease_renew_timeout);
        expire (runtime);
        ASSERT_TRUE (actor->try_post ("before-deadline", [&] { ++actor_calls; }));
        detail::timer_runtime_t::post_fire_count (context, timer, timer_queue, 1);
        scheduler->run_all ();
        EXPECT_EQ (1, actor_calls);
        EXPECT_EQ (1, timer_calls);
        // Work queued before the host noticed the stall waits for the confirmation.
        ASSERT_TRUE (actor->try_post ("queued-before-deadline", [&] { ++actor_calls; }));
        detail::timer_runtime_t::post_fire_count (context, timer, timer_queue, 1);
        advance (1ns);
        // §5.1: the first queued turn must notice the stall before the deadline timer runs.
        scheduler->run_all ();
        EXPECT_EQ (1, actor_calls);
        EXPECT_EQ (1, timer_calls);
        EXPECT_EQ (serial_execution_queue_t::execution_status_t::stopped,
                   actor->execution_status ());
        EXPECT_EQ (serial_execution_queue_t::execution_status_t::stopped,
                   timer_queue->execution_status ());
        auto refused = actor->try_post_cancellable_async (
          "new-while-stalled",
          [&] (auto complete) {
              ++actor_calls;
              complete ([] {});
          },
          [] {});
        ASSERT_FALSE (refused);
        EXPECT_EQ (framework_error_kind_t::shutting_down, refused.error_kind ());
        renew (runtime);
        scheduler->run_all ();
        EXPECT_EQ (serial_execution_queue_t::execution_status_t::allowed,
                   actor->execution_status ());
        EXPECT_EQ (serial_execution_queue_t::execution_status_t::allowed,
                   timer_queue->execution_status ());
        EXPECT_EQ (2, actor_calls);
        EXPECT_EQ (2, timer_calls);
        ASSERT_TRUE (actor->try_post ("renewed", [&] { ++actor_calls; }));
        ASSERT_TRUE (timer_queue->try_post ("renewed-timer-lane", [] {}));
        scheduler->run_all ();
        EXPECT_EQ (3, actor_calls);
        EXPECT_EQ (2, timer_calls);
        detail::timer_runtime_t::post_fire_count (context, timer, timer_queue, 1);
        scheduler->run_all ();
        EXPECT_EQ (3, timer_calls);
        actor->cancel_pending ();
        timer_queue->cancel_pending ();
        spot->cancel_pending ();
        scheduler->run_all ();
    }
}

TEST_P (StoreOutage, DiscardedObjectStaysDiscardedUnderTheNextLeases)
{
    using status_t = serial_execution_queue_t::execution_status_t;
    for (bool shared : {false, true}) {
        location_runtime_t runtime (store (), options,
                                    "next-lease-owner-" + std::to_string (shared));
        claim (runtime);
        test::manual_internal_scheduler_t scheduler;
        struct object_t
        {
            std::shared_ptr<serial_execution_queue_t> spot, actor;
        };
        std::mutex mutex;
        std::vector<std::shared_ptr<serial_execution_queue_t>> queues;
        runtime
          .on_execution_discard ([&] (auto lost) {
              const std::lock_guard lock (mutex);
              for (const auto &queue : queues)
                  if (lost (*queue) == status_t::ownership_lost)
                      queue->cancel_pending (status_t::ownership_lost);
          })
          .result ()
          .value ();
        const auto add = [&] {
            object_t object;
            object.spot = std::make_shared<serial_execution_queue_t> (
              scheduler, serial_execution_queue_options_t{},
              serial_execution_queue_t::error_handler_t{},
              shared ? serial_lane_policy_t::spot_wide ()
                     : serial_lane_policy_t::per_actor_spot ());
            object.actor = std::make_shared<serial_execution_queue_t> (scheduler);
            object.actor->attach_spot_gate (object.spot);
            const std::lock_guard lock (mutex);
            for (const auto &queue : {object.spot, object.actor}) {
                queue->set_execution_policy (runtime.execution_policy ());
                queues.push_back (queue);
            }
            return object;
        };
        const auto closed = [] (const object_t &object) {
            return object.spot->closed () && object.actor->closed ();
        };
        int calls = 0;
        std::atomic_int completions = 0;
        const auto post = [&] (const object_t &object) {
            serial_work_options_t work;
            work.completion = [&] (result_t<void> result) {
                EXPECT_FALSE (result);
                EXPECT_EQ (framework_error_kind_t::not_found, result.error_kind ());
                ++completions;
            };
            return object.actor->try_post (
                     "actor", [&] { ++calls; }, work)
                   && object.spot->try_post ("spot", [&] { ++calls; }, work);
        };

        const auto first = add ();
        scheduler.run_all ();
        ASSERT_TRUE (post (first));
        lose_lease (runtime);
        // The turn itself sees the discard, whether or not the cleanup has started.
        scheduler.run_all ();
        EXPECT_EQ (0, calls);
        ASSERT_TRUE (eventually ([&] { return closed (first); }));
        ASSERT_TRUE (eventually ([&] {
            scheduler.run_all ();
            return completions.load () == 2;
        }));
        EXPECT_EQ (2, completions.load ());

        const auto second = add ();
        scheduler.run_all ();
        ASSERT_TRUE (post (second));
        scheduler.run_all ();
        EXPECT_EQ (2, calls);
        // A confirmation opens the current objects only.
        stall (runtime);
        EXPECT_FALSE (post (second));
        renew (runtime);
        EXPECT_FALSE (post (first));
        ASSERT_TRUE (post (second));
        scheduler.run_all ();
        EXPECT_EQ (4, calls);

        lose_lease (runtime);
        EXPECT_EQ (status_t::ownership_lost, second.actor->execution_status ());
        EXPECT_EQ (status_t::ownership_lost, first.actor->execution_status ());
        ASSERT_TRUE (eventually ([&] { return closed (second); }));
        EXPECT_FALSE (post (first));
        EXPECT_FALSE (post (second));
        scheduler.run_all ();
        EXPECT_EQ (4, calls);
        EXPECT_EQ (2, completions.load ());
        runtime.stop ();
    }
}

TEST_P (StoreOutage, PausedAdmissionRejectsNewOperationAndTimerTick)
{
    for (const auto policy :
         {timer_overrun_policy_t::skip_late_ticks, timer_overrun_policy_t::catch_up_bounded,
          timer_overrun_policy_t::delay_next_tick})
        for (bool stop : {false, true}) {
            location_runtime_t runtime (store (), options,
                                        "paused-admission-" + std::to_string (int (policy))
                                          + std::to_string (stop));
            claim (runtime);
            auto scheduler = std::make_shared<test::manual_internal_scheduler_t> ();
            auto queue = std::make_shared<serial_execution_queue_t> (*scheduler);
            queue->set_execution_policy (runtime.execution_policy ());
            scheduler->run_all ();
            auto context = std::make_shared<detail::spot_context_state_t> ();
            context->serial_executor = scheduler;
            context->serial_queue = queue;
            context->channel_runtime = std::make_shared<detail::channel_runtime_state_t> ();
            serializer_registry_t serializers;
            context->channel_runtime->serializers = &serializers;
            auto timer = std::make_shared<detail::timer_state_t> ();
            timer->name = "paused-tick";
            timer->options.overrun_policy = policy;
            timer->options.stop_on_unhandled_exception = stop;
            timer->serial_queue = queue;
            auto timer_handler = std::make_shared<int> (0);
            timer->handler_instance = timer_handler;
            int calls = 0;
            timer->handler_invoker = [&] (void *, void *, serializer_registry_t &,
                                          const timer_tick_t &) {
                ++calls;
                return task_t<zlink::message_t> (result_t<zlink::message_t>::success ({}));
            };
            stall (runtime);
            auto operation = queue->try_post_cancellable_async (
              "new-paused", [] (auto complete) { complete ([] {}); }, [] {});
            EXPECT_FALSE (operation);
            if (!operation)
                EXPECT_EQ (framework_error_kind_t::shutting_down, operation.error_kind ());
            EXPECT_FALSE (queue->try_post ("new-paused-raw", [] {}));
            detail::timer_runtime_t::post_fire_count (context, timer, queue, 1);
            scheduler->run_all ();
            EXPECT_EQ (0, queue->pending_count (serial_work_lane_t::application));
            EXPECT_EQ (1, timer->pending_fire_count);
            EXPECT_FALSE (timer->pending_fire);
            EXPECT_EQ (0, timer->delivery_index);
            EXPECT_TRUE (timer->failure_events.empty ());
            EXPECT_FALSE (timer->disposed);
            renew (runtime);
            detail::timer_runtime_t::post_fire_count (context, timer, queue, 0);
            scheduler->run_all ();
            EXPECT_EQ (1, calls);
            EXPECT_EQ (1, timer->delivery_index);
            timer->handler_invoker = [] (void *, void *, serializer_registry_t &,
                                         const timer_tick_t &) -> task_t<zlink::message_t> {
                throw std::runtime_error ("actual timer handler failure");
            };
            detail::timer_runtime_t::post_fire_count (context, timer, queue, 1);
            scheduler->run_all ();
            ASSERT_EQ (1, timer->failure_events.size ());
            EXPECT_EQ (stop, timer->disposed.load ());
            EXPECT_EQ (stop, timer->failure_events.front ().stopped);
            queue->cancel_pending ();
            scheduler->run_all ();
        }
}

TEST_P (StoreOutage, SelectedApplicationReturnsToHeadWhenPaused)
{
    for (int layout : {0, 1, 2}) {
        const bool shared = layout != 0;
        location_runtime_t runtime (store (), options,
                                    "selected-paused-" + std::to_string (layout));
        claim (runtime);
        test::manual_internal_scheduler_t scheduler;
        auto queue = std::make_shared<serial_execution_queue_t> (
          scheduler, serial_execution_queue_options_t{},
          serial_execution_queue_t::error_handler_t{},
          shared ? serial_lane_policy_t::spot_wide () : serial_lane_policy_t::actor_delivery ());
        auto owner = queue;
        if (layout == 2) {
            queue = std::make_shared<serial_execution_queue_t> (scheduler);
            queue->attach_spot_gate (owner);
            owner->set_execution_policy (runtime.execution_policy ());
            runtime
              .on_execution_discard ([] (auto) {}, {},
                                     [weak = std::weak_ptr (owner)] {
                                         if (auto queue = weak.lock ())
                                             queue->execution_operation_changed ();
                                     })
              .result ()
              .value ();
        }
        queue->set_execution_policy (runtime.execution_policy ());
        runtime
          .on_execution_discard ([] (auto) {}, {},
                                 [weak = std::weak_ptr (queue)] {
                                     if (auto queue = weak.lock ())
                                         queue->execution_operation_changed ();
                                 })
          .result ()
          .value ();
        scheduler.run_all ();
        std::vector<int> calls;
        ASSERT_TRUE (queue->try_post ("selected", [&] { calls.push_back (1); }));
        ASSERT_TRUE (queue->try_post ("following", [&] { calls.push_back (2); }));
        serial_execution_queue_test_access_t::select_then (*owner, [&] { stall (runtime); });
        scheduler.run_all ();
        EXPECT_TRUE (calls.empty ());
        EXPECT_EQ (2, queue->pending_count (serial_work_lane_t::application));
        renew (runtime);
        runtime
          .on_execution_discard ([] (auto) {}, {},
                                 [weak = std::weak_ptr (queue)] {
                                     if (auto queue = weak.lock ())
                                         queue->execution_operation_changed ();
                                 })
          .result ()
          .value ();
        scheduler.run_all ();
        EXPECT_EQ ((std::vector<int>{1, 2}), calls);
        queue->cancel_pending ();
        scheduler.run_all ();
    }
}

TEST_P (StoreOutage, YieldedResumeWaitsThroughTemporaryClosure)
{
    location_runtime_t runtime (store (), options, "yield-paused");
    claim (runtime);
    test::manual_internal_scheduler_t scheduler;
    int errors = 0, resumes = 0;
    auto queue = std::make_shared<serial_execution_queue_t> (
      scheduler, serial_execution_queue_options_t{},
      [&] (const std::string &, std::exception_ptr error) {
          ++errors;
          EXPECT_THROW (std::rethrow_exception (error), std::runtime_error);
      },
      serial_lane_policy_t::spot_wide ());
    queue->set_execution_policy (runtime.execution_policy ());
    runtime
      .on_execution_discard ([] (auto) {}, {},
                             [weak = std::weak_ptr (queue)] {
                                 if (auto queue = weak.lock ())
                                     queue->execution_operation_changed ();
                             })
      .result ()
      .value ();
    scheduler.run_all ();
    std::shared_ptr<detail::serial_turn_t> handler;
    ASSERT_TRUE (queue->try_post_async (
      "yield-before-pause", [&] (auto) { handler = detail::capture_current_serial_turn (); }));
    scheduler.run_all ();
    ASSERT_TRUE (handler);
    ASSERT_TRUE (handler->release ());
    scheduler.run_all ();
    stall (runtime);
    handler->resume_scheduler () ([&] {
        ++resumes;
        handler->finish_handler ([] {}, true);
    });
    scheduler.run_all ();
    renew (runtime);
    serial_execution_queue_test_access_t::select_then (*queue, [&] { stall (runtime); });
    scheduler.run_all ();
    auto observed = queue->observe_handler_terminal ();
    ASSERT_TRUE (observed);
    scheduler.run_all ();
    auto terminal = observed.value ()->run ();
    EXPECT_FALSE (terminal.await_ready ());
    EXPECT_EQ (0, resumes);
    EXPECT_EQ (0, errors);
    renew (runtime);
    scheduler.run_all ();
    EXPECT_EQ (1, resumes);
    scheduler.run_until (terminal);
    EXPECT_TRUE (terminal.await_ready ());
    observed.value ()->cancel ();
    ASSERT_TRUE (
      queue->try_post ("actual-handler-failure", [] { throw std::runtime_error ("handler"); }));
    scheduler.run_all ();
    EXPECT_EQ (1, errors);
    queue->cancel_pending ();
    scheduler.run_all ();
}

TEST_P (StoreOutage, PausedCancellationIsTerminalBeforeReopening)
{
    for (int stage : {0, 1, 2}) {
        location_runtime_t runtime (store (), options, "cancel-paused-" + std::to_string (stage));
        claim (runtime);
        test::manual_internal_scheduler_t scheduler;
        auto queue = std::make_shared<serial_execution_queue_t> (scheduler);
        queue->set_execution_policy (runtime.execution_policy ());
        runtime
          .on_execution_discard ([] (auto) {}, {},
                                 [weak = std::weak_ptr (queue)] {
                                     if (auto queue = weak.lock ())
                                         queue->execution_operation_changed ();
                                 })
          .result ()
          .value ();
        scheduler.run_all ();
        int calls = 0, cancellations = 0;
        auto submission = queue->try_post_cancellable_async (
          "cancel-paused",
          [&] (auto complete) {
              ++calls;
              complete ([] {});
          },
          [&] { ++cancellations; });
        ASSERT_TRUE (submission);
        const auto close = [&] { stall (runtime); };
        if (stage != 0)
            serial_execution_queue_test_access_t::select_then (*queue, [&] {
                close ();
                if (stage == 2) {
                    auto active = queue->cancel_submission (submission.value ());
                    scheduler.run_until (active);
                    EXPECT_EQ (serial_cancel_submission_outcome_t::active_cancel_requested,
                               active.result ().value ());
                }
            });
        else
            close ();
        scheduler.run_all ();
        auto cancelled = queue->cancel_submission (submission.value ());
        scheduler.run_all ();
        EXPECT_EQ (stage == 2 ? serial_cancel_submission_outcome_t::already_terminal
                              : serial_cancel_submission_outcome_t::queued_cancelled,
                   cancelled.result ().value ());
        EXPECT_EQ (1, cancellations);
        renew (runtime);
        scheduler.run_all ();
        EXPECT_EQ (0, calls);
        auto again = queue->cancel_submission (submission.value ());
        scheduler.run_all ();
        EXPECT_EQ (serial_cancel_submission_outcome_t::already_terminal, again.result ().value ());
        EXPECT_EQ (1, cancellations);
        queue->cancel_pending ();
        scheduler.run_all ();
    }
}

TEST_P (StoreOutage, PausedDeadlineEndsOnceWithoutExecutingAfterRenewal)
{
    location_runtime_t runtime (store (), options, "deadline-paused");
    claim (runtime);
    test::manual_internal_scheduler_t scheduler;
    auto queue = std::make_shared<serial_execution_queue_t> (scheduler);
    queue->set_execution_policy (runtime.execution_policy ());
    runtime
      .on_execution_discard ([] (auto) {}, {},
                             [weak = std::weak_ptr (queue)] {
                                 if (auto queue = weak.lock ())
                                     queue->execution_operation_changed ();
                             })
      .result ()
      .value ();
    scheduler.run_all ();
    int calls = 0, terminals = 0;
    task_completion_source_t<void> terminal;
    auto submission = queue->try_post_cancellable_async (
      "deadline-pending",
      [&] (auto complete) {
          ++calls;
          complete ([] {});
      },
      [&] {
          ++terminals;
          terminal.complete (result_t<void>::failure (framework_error_kind_t::deadline_exceeded,
                                                      "operation deadline"));
      });
    ASSERT_TRUE (submission);
    stall (runtime);
    scheduler.run_all ();
    auto deadline = std::make_shared<detail::deadline_state_t> ();
    std::optional<task_t<serial_cancel_submission_outcome_t>> cancellation;
    detail::deadline_scheduler_t::instance ().schedule (clock_now.load () + 1ms, deadline, [&] {
        cancellation.emplace (queue->cancel_submission (submission.value ()));
    });
    advance (1ms);
    detail::deadline_scheduler_test_access_t::advance_to (clock_now.load ());
    scheduler.run_all ();
    ASSERT_TRUE (cancellation);
    EXPECT_EQ (serial_cancel_submission_outcome_t::queued_cancelled,
               cancellation->result ().value ());
    EXPECT_EQ (framework_error_kind_t::deadline_exceeded, terminal.task ().result ().error_kind ());
    renew (runtime);
    scheduler.run_all ();
    EXPECT_EQ (0, calls);
    EXPECT_EQ (1, terminals);
    queue->cancel_pending ();
    scheduler.run_all ();
}

TEST_P (StoreOutage, DelayedDeadlineCallbackDoesNotCloseTheRenewedHost)
{
    location_runtime_t runtime (store (), options, "delayed-deadline-owner");
    claim (runtime);
    test::manual_internal_scheduler_t scheduler;
    serial_execution_queue_t queue (scheduler);
    const auto policy = runtime.execution_policy ();
    advance (options.owner_lease_renew_interval + options.owner_lease_renew_timeout + 1ns);
    auto callbacks = detail::deadline_scheduler_test_access_t::take_due (clock_now.load ());
    ASSERT_FALSE (callbacks.empty ());
    renew (runtime);
    EXPECT_EQ (serial_execution_queue_t::execution_status_t::allowed, policy (queue));
    for (auto &callback : callbacks)
        callback ();
    flush (runtime);
    EXPECT_EQ (serial_execution_queue_t::execution_status_t::allowed, policy (queue));
    stall (runtime);
    EXPECT_EQ (serial_execution_queue_t::execution_status_t::stopped, policy (queue));
}

TEST (ZLinkFrameworkLocationExecutionGate, MemberUsesItsExistingSpotGatePolicyInBothExecutionModes)
{
    for (bool shared : {false, true}) {
        test::manual_internal_scheduler_t scheduler;
        auto spot = std::make_shared<serial_execution_queue_t> (
          scheduler, serial_execution_queue_options_t{},
          serial_execution_queue_t::error_handler_t{},
          shared ? serial_lane_policy_t::spot_wide () : serial_lane_policy_t::per_actor_spot ());
        auto actor = std::make_shared<serial_execution_queue_t> (scheduler);
        auto other = std::make_shared<serial_execution_queue_t> (scheduler);
        actor->attach_spot_gate (spot);
        other->attach_spot_gate (spot);
        auto parent = std::make_shared<const int> (1);
        auto member = std::make_shared<const int> (2);
        auto other_member = std::make_shared<const int> (3);
        const auto policy = [] (const auto &object) {
            return [weak = std::weak_ptr (object)] { return !weak.expired (); };
        };
        spot->set_execution_policy (policy (parent));
        actor->set_execution_policy (policy (member));
        other->set_execution_policy (policy (other_member));
        if (shared)
            spot->set_application_start_policy ([] (const auto &) { return false; });
        scheduler.run_all ();
        int actor_calls = 0, other_calls = 0, spot_calls = 0;
        ASSERT_TRUE (actor->try_post ("member", [&] { ++actor_calls; }));
        ASSERT_TRUE (other->try_post ("other-member", [&] { ++other_calls; }));
        ASSERT_TRUE (spot->try_post ("spot", [&] { ++spot_calls; }));
        if (shared) {
            scheduler.run_all ();
            EXPECT_EQ (0, actor_calls);
            EXPECT_EQ (0, other_calls);
            EXPECT_EQ (0, spot_calls);
        }
        member.reset ();
        spot->set_application_start_policy ([] (const auto &) { return true; });
        scheduler.run_all ();
        EXPECT_EQ (0, actor_calls);
        EXPECT_EQ (1, other_calls);
        EXPECT_EQ (1, spot_calls);
        ASSERT_TRUE (other->try_post ("parent-discarded", [&] { ++other_calls; }));
        parent.reset ();
        scheduler.run_all ();
        EXPECT_EQ (1, other_calls);
        EXPECT_TRUE (policy (other_member) ());
        actor->cancel_pending ();
        other->cancel_pending ();
        spot->cancel_pending ();
        scheduler.run_all ();
        EXPECT_EQ (0u, actor->pending_count ());
        EXPECT_EQ (0u, other->pending_count ());
        EXPECT_EQ (0u, spot->pending_count ());
    }
}

TEST (ZLinkFrameworkLocationExecutionGate, ExecutionPolicyPreservesApplicationStartPolicy)
{
    for (bool shared : {false, true}) {
        test::manual_internal_scheduler_t scheduler;
        auto spot = std::make_shared<serial_execution_queue_t> (
          scheduler, serial_execution_queue_options_t{},
          serial_execution_queue_t::error_handler_t{},
          shared ? serial_lane_policy_t::spot_wide () : serial_lane_policy_t::per_actor_spot ());
        auto actor = std::make_shared<serial_execution_queue_t> (scheduler);
        actor->attach_spot_gate (spot);
        auto object = std::make_shared<const int> (1);
        actor->set_application_start_policy ([] (const auto &) { return false; });
        actor->set_execution_policy ([weak = std::weak_ptr (object)] { return !weak.expired (); });
        scheduler.run_all ();
        int calls = 0;
        ASSERT_TRUE (actor->try_post ("preparation-held", [&] { ++calls; }));
        scheduler.run_all ();
        EXPECT_EQ (0, calls);
        actor->set_application_start_policy ([] (const auto &) { return true; });
        scheduler.run_all ();
        EXPECT_EQ (1, calls);
        ASSERT_TRUE (actor->try_post ("execution-discarded", [&] { ++calls; }));
        object.reset ();
        scheduler.run_all ();
        EXPECT_EQ (1, calls);
        actor->cancel_pending ();
        spot->cancel_pending ();
        scheduler.run_all ();
    }
}

TEST_P (StoreOutage, DiscardAllowsLifecycleAndLateCompletionWithoutNewHandler)
{
    for (bool shared : {false, true}) {
        location_runtime_t runtime (
          store (), options, shared ? "shared-completion-owner" : "per-actor-completion-owner");
        claim (runtime);
        test::manual_internal_scheduler_t scheduler;
        auto spot = std::make_shared<serial_execution_queue_t> (
          scheduler, serial_execution_queue_options_t{},
          serial_execution_queue_t::error_handler_t{},
          shared ? serial_lane_policy_t::spot_wide () : serial_lane_policy_t::per_actor_spot ());
        auto actor = std::make_shared<serial_execution_queue_t> (scheduler);
        actor->attach_spot_gate (spot);
        spot->set_execution_policy (runtime.execution_policy ());
        actor->set_execution_policy (runtime.execution_policy ());
        scheduler.run_all ();
        serial_execution_queue_t::async_completion_t finish;
        int started = 0, settled = 0, lifecycle = 0;
        ASSERT_TRUE (actor->try_post_async ("inflight", [&] (auto complete) {
            ++started;
            finish = std::move (complete);
        }));
        scheduler.run_all ();
        ASSERT_EQ (1, started);
        ASSERT_TRUE (finish);
        ASSERT_TRUE (actor->try_post ("unstarted", [&] { ++started; }));
        lose_lease (runtime);
        serial_work_options_t infrastructure;
        infrastructure.lane = serial_work_lane_t::lifecycle;
        ASSERT_TRUE (spot->try_post ("cleanup", [&] { ++lifecycle; }, infrastructure));
        std::exchange (finish, {}) ([&] { ++settled; });
        scheduler.run_all ();
        EXPECT_EQ (1, started);
        EXPECT_EQ (1, settled);
        EXPECT_EQ (1, lifecycle);
        actor->cancel_pending ();
        spot->cancel_pending ();
        scheduler.run_all ();
        EXPECT_EQ (0u, actor->pending_count ());
        EXPECT_EQ (0u, spot->pending_count ());
    }
}

TEST_P (StoreOutage, TermChangeDuringObserverDeliversDiscardWithoutExtraRenewal)
{
    location_runtime_t runtime (store (), options, "observer-recheck-owner");
    claim (runtime);
    const auto token = runtime.descriptor_publication_owner ();
    ASSERT_TRUE (token);
    std::atomic_bool triggered{false};
    std::atomic_bool ready{false};
    std::atomic_int discards{0};
    std::atomic_int discards_before_change{0};
    struct flush_guard_t
    {
        location_runtime_t &runtime;
        ~flush_guard_t () { flush (runtime); }
    } flush_guard{runtime};
    runtime
      .on_execution_discard (
        [&] (auto) { discards.fetch_add (1, std::memory_order_acq_rel); }, {},
        [&] {
            if (!triggered.exchange (true, std::memory_order_acq_rel)) {
                discards_before_change.store (discards.load (std::memory_order_acquire),
                                              std::memory_order_release);
                std::thread changer (
                  [&runtime, token = *token] { lease_access::right (runtime).lease_lost (token); });
                changer.join ();
                ready.store (true, std::memory_order_release);
            }
        })
      .result ()
      .value ();
    execution_right_test_access_t::withdraw_publication (lease_access::right (runtime));
    flush (runtime);
    ASSERT_NE (execution_right_t::state_t::open, lease_access::decide (runtime).state);
    lease_access::right (runtime).descriptor_published (*token);
    const auto deadline = std::chrono::steady_clock::now () + 5s;
    while (!ready.load (std::memory_order_acquire) && std::chrono::steady_clock::now () < deadline)
        std::this_thread::yield ();
    ASSERT_TRUE (ready.load (std::memory_order_acquire));
    flush (runtime);
    EXPECT_NE (execution_right_t::state_t::open, lease_access::decide (runtime).state);
    const auto expected_discards = discards_before_change.load (std::memory_order_acquire) + 1;
    while (discards.load (std::memory_order_acquire) < expected_discards
           && std::chrono::steady_clock::now () < deadline)
        std::this_thread::yield ();
    EXPECT_GE (discards.load (std::memory_order_acquire), expected_discards);
}

TEST_P (StoreOutage, QueuedUpdateSurvivesObserverExceptionAndDeliversConcurrentChange)
{
    location_runtime_t runtime (store (), options, "observer-throw-owner");
    claim (runtime);
    const auto token = runtime.descriptor_publication_owner ();
    ASSERT_TRUE (token);
    std::atomic_bool triggered{false};
    std::atomic_bool ready{false};
    std::atomic_int discards{0};
    std::atomic_int discards_before_change{0};
    struct flush_guard_t
    {
        location_runtime_t &runtime;
        ~flush_guard_t () { flush (runtime); }
    } flush_guard{runtime};
    runtime
      .on_execution_discard (
        [&] (auto) { discards.fetch_add (1, std::memory_order_acq_rel); }, {},
        [&] {
            if (!triggered.exchange (true, std::memory_order_acq_rel)) {
                discards_before_change.store (discards.load (std::memory_order_acquire),
                                              std::memory_order_release);
                std::thread changer (
                  [&runtime, token = *token] { lease_access::right (runtime).lease_lost (token); });
                changer.join ();
                ready.store (true, std::memory_order_release);
                throw std::runtime_error ("observer-resume-failed");
            }
        })
      .result ()
      .value ();
    execution_right_test_access_t::withdraw_publication (lease_access::right (runtime));
    flush (runtime);
    ASSERT_NE (execution_right_t::state_t::open, lease_access::decide (runtime).state);
    lease_access::right (runtime).descriptor_published (*token);
    const auto deadline = std::chrono::steady_clock::now () + 5s;
    while (!ready.load (std::memory_order_acquire) && std::chrono::steady_clock::now () < deadline)
        std::this_thread::yield ();
    ASSERT_TRUE (ready.load (std::memory_order_acquire));
    flush (runtime);
    EXPECT_NE (execution_right_t::state_t::open, lease_access::decide (runtime).state);
    const auto expected_discards = discards_before_change.load (std::memory_order_acquire) + 1;
    while (discards.load (std::memory_order_acquire) < expected_discards
           && std::chrono::steady_clock::now () < deadline)
        std::this_thread::yield ();
    EXPECT_GE (discards.load (std::memory_order_acquire), expected_discards);
}
} // namespace
} // namespace zlink::framework::runtime
