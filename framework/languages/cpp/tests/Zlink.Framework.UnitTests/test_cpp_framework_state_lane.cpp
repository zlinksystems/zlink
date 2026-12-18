/* SPDX-License-Identifier: Elastic-2.0 */

#include "runtime/dispatch/offload_executor.hpp"
#include "runtime/execution/state_lane.hpp"
#include "runtime/execution/task_result.hpp"
#include "runtime/execution/serial_application_record.hpp"
#include "runtime/dispatch/coroutine_executor.hpp"
#include "runtime/foundation/operation_registry.hpp"
#include "runtime/actors/actor_gateway_runtime.hpp"
#include "runtime/spots/spot_runtime.hpp"
#include "runtime/spots/spot_runtime_internal.hpp"
#include "runtime/spots/spot_route_internal_dispatcher.hpp"
#include "runtime/spots/spot_route_packets.hpp"
#include "runtime/channels/route_packet_dispatcher.hpp"
#include "runtime/stateful/stateful_object_runtime.hpp"
#include "../support/actor_transfer_coordinator_test_access.hpp"
#include "../support/runtime_failure_fixture.hpp"
#include "../support/manual_internal_scheduler.hpp"
#include "../support/scope_exit.hpp"
#include "../support/allocation_counter.hpp"
#ifdef ZLINK_FRAMEWORK_DEBUG_WAIT_GUARD
#include "runtime/execution/infrastructure_wait_guard.hpp"
#endif

#include <gtest/gtest.h>

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <mutex>
#include <array>
#include <cstdio>
#include <cstdlib>
#include <map>
#include <memory>
#include <numeric>
#include <stdexcept>
#include <string>
#include <thread>
#include <type_traits>
#include <utility>
#include <vector>
#if defined(__linux__)
#include <sched.h>
#ifdef ZLINK_FRAMEWORK_DEBUG_WAIT_GUARD
#include <sys/prctl.h>
#endif
#include <unistd.h>
#endif

namespace zlink::framework::runtime
{
struct state_lane_test_access_t
{
    static std::size_t pending_work (state_lane_t &lane)
    {
        const std::lock_guard lock (lane._mailbox_mutex);
        return lane._mailbox.size ();
    }
    static bool owns_turn (state_lane_t &lane)
    {
        return lane._scheduled.load (std::memory_order_acquire);
    }
};
} // namespace zlink::framework::runtime

namespace
{

using zlink::framework::runtime::offload_executor_t;
using zlink::framework::runtime::state_lane_t;

struct move_constructible_snapshot_t
{
    explicit move_constructible_snapshot_t (int value_) : value (value_) {}
    move_constructible_snapshot_t (move_constructible_snapshot_t &&) noexcept = default;
    move_constructible_snapshot_t &operator= (move_constructible_snapshot_t &&) = delete;
    move_constructible_snapshot_t (const move_constructible_snapshot_t &) = delete;
    move_constructible_snapshot_t &operator= (const move_constructible_snapshot_t &) = delete;

    int value;
};

struct int_work_t
{
    int operator() ();
};

struct void_work_t
{
    void operator() ();
};

struct reference_work_t
{
    int &operator() ();
};

using zlink::framework::test::scope_exit_t;

static_assert (
  std::is_same_v<decltype (std::declval<state_lane_t &> ().run (int_work_t{})), std::future<int>>);
static_assert (std::is_same_v<decltype (std::declval<state_lane_t &> ().run (void_work_t{})),
                              std::future<void>>);
static_assert (std::is_same_v<decltype (std::declval<state_lane_t &> ().run (reference_work_t{})),
                              std::future<int &>>);

TEST (ZLinkStateLane, DiscardWithoutRecoveryPreservesApproval)
{
    using namespace zlink::framework;

    const auto state = test::runtime_failure_fixture<detail::spot_node_builder_state_t> (
      "discard-uninstalled-recovery");
    const auto actor = detail::actor_ref_access_t::make (node_rid_t::from_string ("join-second"),
                                                         "member", "member", 7);
    const std::string key = "member:member";
    ASSERT_TRUE (state->actor_transfer_coordinator
                   ->try_add_admission (
                     "uninstalled",
                     detail::pending_actor_admission_t{.actor_key = key,
                                                       .source_actor = actor,
                                                       .target_spot_id = "entry",
                                                       .deadline = std::chrono::steady_clock::now ()
                                                                   + std::chrono::seconds (5)})
                   .has_value ());
    const runtime::stateful::object_ref_t target{
      runtime::stateful::object_kind_t::actor, "member", 7, 1, {}, "join-first"};
    ASSERT_TRUE (detail::spot_node_runtime_t (state)
                   .discard_actor_join_recovery_async ("member", target, "uninstalled")
                   .result ());
    EXPECT_TRUE (state->actor_transfer_coordinator->admission ("uninstalled"));
    EXPECT_FALSE (state->actor_transfer_coordinator->phase (key));
}

#if defined(__linux__)
// Fix the overlap through the existing admission callback, rather than posting
// synthetic work to the coordinator lane. The production discard turn must
// yield its worker so that an independent infrastructure publication can run.
TEST (ZLinkStateLaneDeathTest, ActorJoinRecoveryDiscardDoesNotStarveSingleWorker)
{
    ASSERT_EXIT (
      ([] {
          using namespace zlink::framework;
          using namespace std::chrono_literals;
          cpu_set_t available;
          CPU_ZERO (&available);
          if (sched_getaffinity (getpid (), sizeof (available), &available) != 0)
              std::_Exit (10);
          cpu_set_t one;
          CPU_ZERO (&one);
          for (int cpu = 0; cpu < CPU_SETSIZE; ++cpu) {
              if (CPU_ISSET (cpu, &available)) {
                  CPU_SET (cpu, &one);
                  break;
              }
          }
          if (sched_setaffinity (getpid (), sizeof (one), &one) != 0)
              std::_Exit (11);
          const auto executor = runtime::infrastructure_executor ();
          if (executor->live_worker_count () != 1)
              std::_Exit (12);
          auto node = test::runtime_failure_fixture<detail::spot_node_builder_state_t> ("w9-node");
          auto coordinator = node->actor_transfer_coordinator;
          if (&node->lane.executor () != executor.get ())
              std::_Exit (22);
          const auto actor = detail::actor_ref_access_t::make (
            node_rid_t::from_string (zlink::routing_id_t::from ("source").to_string ()), "member",
            "member", 1);
          const auto deadline = std::chrono::steady_clock::now () + 5s;
          if (!coordinator
                 ->try_add_admission (
                   "handoff",
                   detail::pending_actor_admission_t{.actor_key = "member:member",
                                                     .source_actor = actor,
                                                     .source_spot_id = spot_id_t ("source"),
                                                     .target_spot_id = spot_id_t ("target"),
                                                     .deadline = deadline})
                 .has_value ())
              std::_Exit (13);
          node->actor_join_relocation_recoveries.emplace (
            "member:member", detail::spot_node_builder_state_t::actor_join_relocation_recovery_t{
                               .handoff_id = "handoff",
                               .source_spot_id = spot_id_t ("source"),
                               .target_spot_id = spot_id_t ("target"),
                               .source_actor = actor});
          std::promise<void> coordinator_entered, progress;
          auto entered = coordinator_entered.get_future ();
          auto progressed = progress.get_future ().share ();
          std::thread admission ([&] {
              (void) coordinator->admit_dispatch_packet ("other:actor", nullptr, true, {}, [&] {
                  coordinator_entered.set_value ();
                  progressed.wait ();
                  return true;
              });
          });
          if (entered.wait_until (deadline) != std::future_status::ready)
              std::_Exit (14);
          std::promise<void> node_entered, release_node;
          auto node_running = node_entered.get_future ();
          auto node_released = release_node.get_future ().share ();
          if (!node->lane.try_post ([&] {
                  node_entered.set_value ();
                  node_released.wait ();
              }))
              std::_Exit (15);
          if (node_running.wait_until (deadline) != std::future_status::ready)
              std::_Exit (16);
          std::promise<void> finished;
          auto done = finished.get_future ();
          std::thread discard ([&] {
              detail::spot_node_runtime_t (node)
                .discard_actor_join_recovery_async (
                  "member",
                  {runtime::stateful::object_kind_t::actor, "member", 1, 1, "mesh", "node"},
                  "handoff")
                .result ()
                .value ();
              finished.set_value ();
          });
          while (runtime::state_lane_test_access_t::pending_work (node->lane) == 0) {
              if (std::chrono::steady_clock::now () >= deadline)
                  std::_Exit (17);
              std::this_thread::yield ();
          }
          bool recovery_visible_before_settlement = false;
          if (!executor->try_submit_internal ([&] {
                  recovery_visible_before_settlement =
                    node->lane
                      .run ([&] {
                          return node->actor_join_relocation_recoveries.contains ("member:member");
                      })
                      .get ();
                  progress.set_value ();
              }))
              std::_Exit (18);
          release_node.set_value ();
          if (done.wait_until (deadline) != std::future_status::ready) {
              auto &coordinator_lane =
                detail::actor_transfer_coordinator_test_access_t::lane (*coordinator);
              if (runtime::state_lane_test_access_t::pending_work (coordinator_lane) == 0
                  || !runtime::state_lane_test_access_t::owns_turn (node->lane)
                  || runtime::state_lane_test_access_t::pending_work (node->lane) != 0) {
                  std::fprintf (stderr,
                                "W9 inconclusive: owner-lane dependency was not observed\n");
                  std::_Exit (21);
              }

              std::fprintf (stderr, "W9 starvation: recovery discard queued on node; "
                                    "coordinator admission held; sole-worker progress blocked\n");
              std::_Exit (19);
          }
          discard.join ();
          admission.join ();

          if (!recovery_visible_before_settlement
              || !node->actor_join_relocation_recoveries.empty ()
              || coordinator->admission ("handoff"))
              std::_Exit (20);
          node.reset ();
          coordinator.reset ();
          executor->drain ();
          std::_Exit (0);
      }) (),
      ::testing::ExitedWithCode (0), "");
}
#endif

TEST (ZLinkStateLane, ActorLeftYieldsCallerLaneWhileCoordinatorIsContended)
{
    using namespace zlink::framework;
    using namespace zlink::framework::detail;
    using namespace std::chrono_literals;
    auto node = test::runtime_failure_fixture<spot_node_builder_state_t> ("leave-node");
    spot_node_runtime_t owner (node);
    const auto sender = zlink::routing_id_t::from ("target-node");
    node->actor_types_by_id.emplace ("member", "member");
    node->actor_spot_ids.emplace ("member:member", spot_id_t ("source"));
    ASSERT_TRUE (
      node->actor_transfer_coordinator->try_begin_source_remote ("member:member", "handoff", 1));
    const runtime::protocol::actor_left_command_t command{"member", 1, "source", 1, 2};
    offload_executor_t caller (1);
    state_lane_t caller_lane (caller);
    auto &coordinator_lane =
      actor_transfer_coordinator_test_access_t::lane (*node->actor_transfer_coordinator);
    std::promise<void> entered, release;
    auto released = release.get_future ().share ();
    std::thread coordinator_owner ([&] {
        coordinator_lane.run_sync ([&] {
            entered.set_value ();
            released.wait ();
        });
    });
    entered.get_future ().wait ();
    bool opened = false;
    scope_exit_t cleanup ([&] {
        if (!opened)
            release.set_value ();
        coordinator_owner.join ();
        caller.drain ();
    });
    std::promise<task_t<void>> submitted;
    auto started = submitted.get_future ();
    ASSERT_TRUE (caller_lane.try_post (
      [&] { submitted.set_value (owner.receive_actor_left (command, sender.to_bytes (), 1)); }));
    ASSERT_EQ (std::future_status::ready, started.wait_for (5s));
    auto pending = started.get ();
    ASSERT_FALSE (pending.await_ready ());
    std::promise<void> progressed;
    auto progress = progressed.get_future ();
    ASSERT_TRUE (caller.try_submit_internal ([&] { progressed.set_value (); }));
    EXPECT_EQ (std::future_status::ready, progress.wait_for (5s));
    EXPECT_EQ (1u, runtime::state_lane_test_access_t::pending_work (coordinator_lane));
    opened = true;
    release.set_value ();
    const auto result = pending.result ();
    ASSERT_TRUE (result);
    EXPECT_EQ (1u,
               node->lane.run ([&] { return node->pending_remote_actor_leaves.size (); }).get ());
}

TEST (ZLinkStateLane, ActorLeftDoesNotRetainAClosedMoveBetweenLaneTurns)
{
    using namespace zlink::framework;
    using namespace zlink::framework::detail;
    using namespace std::chrono_literals;
    auto node = test::runtime_failure_fixture<spot_node_builder_state_t> ("leave-node");
    const std::string key = "member:member";
    node->actor_types_by_id.emplace ("member", "member");
    node->actor_spot_ids.emplace (key, spot_id_t ("source"));
    auto &moves = *node->actor_transfer_coordinator;
    ASSERT_TRUE (moves.try_begin_source_remote (key, "handoff", 1));
    auto &coordinator_lane = actor_transfer_coordinator_test_access_t::lane (moves);
    std::promise<void> coordinator_entered, release_coordinator;
    auto coordinator_release = release_coordinator.get_future ().share ();
    std::thread coordinator_owner ([&] {
        coordinator_lane.run_sync ([&] {
            coordinator_entered.set_value ();
            coordinator_release.wait ();
        });
    });
    scope_exit_t finish_coordinator ([&] {
        release_coordinator.set_value ();
        coordinator_owner.join ();
    });
    ASSERT_EQ (std::future_status::ready, coordinator_entered.get_future ().wait_for (5s));

    const auto sender = zlink::routing_id_t::from ("target-node");
    spot_node_runtime_t owner (node);
    auto receive = owner.receive_actor_left ({"member", 1, "source", 1, 2}, sender.to_bytes (), 1);
    ASSERT_EQ (1u, runtime::state_lane_test_access_t::pending_work (coordinator_lane));

    std::promise<void> spot_entered, release_spot;
    auto spot_release = release_spot.get_future ().share ();
    std::thread spot_owner ([&] {
        node->lane.run_sync ([&] {
            spot_entered.set_value ();
            spot_release.wait ();
        });
    });
    scope_exit_t finish_spot ([&] {
        release_spot.set_value ();
        spot_owner.join ();
    });
    ASSERT_EQ (std::future_status::ready, spot_entered.get_future ().wait_for (5s));

    std::thread cancel ([&] { (void) moves.cancel_move (key); });
    scope_exit_t join_cancel ([&] {
        finish_coordinator.run ();
        cancel.join ();
    });
    const auto queued_by = std::chrono::steady_clock::now () + 5s;
    while (runtime::state_lane_test_access_t::pending_work (coordinator_lane) < 2
           && std::chrono::steady_clock::now () < queued_by)
        std::this_thread::yield ();
    ASSERT_EQ (2u, runtime::state_lane_test_access_t::pending_work (coordinator_lane));
    join_cancel.run ();
    finish_spot.run ();
    const auto delivered = receive.result_for (5s);
    ASSERT_TRUE (delivered && *delivered);
    EXPECT_EQ (0u,
               node->lane.run ([&] { return node->pending_remote_actor_leaves.size (); }).get ());
}

TEST (ZLinkStateLane, RouteErasureDoesNotWaitForTheCoordinatorLane)
{
    using namespace zlink::framework;
    using namespace zlink::framework::detail;
    using namespace std::chrono_literals;
    auto node = test::runtime_failure_fixture<spot_node_builder_state_t> ("return-node");
    const std::string key = "member:member";
    node->actor_spot_ids.emplace (key, spot_id_t ("previous-spot"));
    auto &moves = *node->actor_transfer_coordinator;
    auto &coordinator_lane = actor_transfer_coordinator_test_access_t::lane (moves);
    std::promise<void> entered, release;
    auto released = release.get_future ().share ();
    ASSERT_TRUE (coordinator_lane.try_post ([&] {
        entered.set_value ();
        released.wait ();
    }));
    scope_exit_t drain ([&] {
        release.set_value ();
        (void) moves.phase (key);
    });
    ASSERT_EQ (std::future_status::ready, entered.get_future ().wait_for (5s));

    auto erased = node->lane.run_task ([node, key] {
        erase_actor_route_unlocked (*node, key);
        return !node->actor_spot_ids.contains (key);
    });
    const auto result = erased.result_for (5s);
    ASSERT_TRUE (result && *result);
    EXPECT_TRUE (result->value ());
    EXPECT_EQ (1u, runtime::state_lane_test_access_t::pending_work (coordinator_lane));
}

TEST (ZLinkStateLane, AbortedActorMaterializationCleansStateAfterRecoveryReplacement)
{
    using namespace zlink::framework;
    using namespace std::chrono_literals;
    auto node = test::runtime_failure_fixture<detail::spot_node_builder_state_t> ("abort-node");
    const std::string key = "member:member";
    node->snapshot.routing_id = zlink::routing_id_t::from ("abort-node");
    const auto actor = detail::actor_ref_access_t::make (node_rid_t::from_string ("abort-node"),
                                                         "member", "member", 1);
    detail::spot_node_runtime_t spots (node);
    spots.track_reserved_actor (actor).result ().value ();
    ASSERT_TRUE (spots
                   .discard_local_actor_async (
                     actor, runtime::serial_execution_queue_t::execution_status_t::stopped,
                     framework_error_kind_t::not_found)
                   .result ()
                   .value ()
                   .value ());
    node->lane.run_sync ([&] {
        node->actor_types_by_id.emplace ("member", "member");
        node->actor_instances.emplace (key, std::make_shared<int> (1));
    });
    node->actor_join_relocation_recoveries.emplace (
      key, detail::spot_node_builder_state_t::actor_join_relocation_recovery_t{
             .handoff_id = "old-handoff",
             .source_actor = detail::actor_ref_access_t::make (
               node_rid_t::from_string (zlink::routing_id_t::from ("source").to_string ()),
               "member", "member", 1)});
    auto &coordinator_lane =
      detail::actor_transfer_coordinator_test_access_t::lane (*node->actor_transfer_coordinator);
    std::promise<void> entered, release;
    auto released = release.get_future ().share ();
    std::thread coordinator_owner ([&] {
        coordinator_lane.run_sync ([&] {
            entered.set_value ();
            released.wait ();
        });
    });
    entered.get_future ().wait ();
    bool opened = false;
    scope_exit_t cleanup ([&] {
        if (!opened)
            release.set_value ();
        coordinator_owner.join ();
    });
    auto aborted = detail::spot_node_runtime_t (node).abort_relocation_materialization_async (
      {{.kind = runtime::stateful::object_kind_t::actor, .key = "member"}});
    const auto deadline = std::chrono::steady_clock::now () + 5s;
    while (runtime::state_lane_test_access_t::pending_work (coordinator_lane) == 0
           && std::chrono::steady_clock::now () < deadline)
        std::this_thread::yield ();
    ASSERT_EQ (1u, runtime::state_lane_test_access_t::pending_work (coordinator_lane));
    node->lane.run_sync (
      [&] { node->actor_join_relocation_recoveries.at (key).handoff_id = "new-handoff"; });
    opened = true;
    release.set_value ();
    aborted.result ().value ();
    node->lane.run_sync ([&] {
        EXPECT_EQ ("new-handoff", node->actor_join_relocation_recoveries.at (key).handoff_id);
        EXPECT_FALSE (node->actor_types_by_id.contains ("member"));
        EXPECT_FALSE (node->actor_instances.contains (key));
        // An aborted materialization never installed authority: ingress stays retryable.
        EXPECT_FALSE (node->actor_disposed (key));
    });
}

TEST (ZLinkStateLane, MaintenanceInventoryAwaitPreservesSealAndReacquisition)
{
    using namespace zlink::framework;
    using namespace zlink::framework::runtime;
    stateful::stateful_object_runtime_t objects;
    objects.replace_placement_candidates ({{"mesh", "node", {"player"}, 100, 16, 0, 4, 0}});
    const stateful::create_request_t request{
      stateful::object_kind_t::actor, "actor", "player", std::string ("mesh"), {}, false, false};
    const auto created = objects.begin_create (request);
    ASSERT_EQ (stateful::create_status_t::reserved, created.status);
    ASSERT_EQ (stateful::stateful_error_t::none, objects.commit_create (created.attempt));

    const auto exercise = [&] () -> task_t<void> {
        const auto inventory = co_await objects.try_begin_maintenance_inventory ();
        EXPECT_TRUE (inventory);
        if (inventory) {
            EXPECT_EQ (1u, inventory->size ());
            if (!inventory->empty ())
                EXPECT_EQ (created.object, inventory->front ().owner);
        }
        EXPECT_FALSE (co_await objects.try_begin_maintenance_inventory ());
        EXPECT_EQ (stateful::stateful_error_t::moving, objects.begin_create (request).error);
        co_await objects.end_maintenance_inventory ();
        EXPECT_EQ (stateful::create_status_t::existing, objects.begin_create (request).status);
        EXPECT_TRUE (co_await objects.try_begin_maintenance_inventory ());
        co_await objects.end_maintenance_inventory ();
    };
    exercise ().result ().value ();
}

TEST (ZLinkStateLane, VoidContinuationKeepsReadyCompletionOnCallerStack)
{
    using namespace zlink::framework;
    const auto caller = std::this_thread::get_id ();
    bool called = false;
    auto next = runtime::continue_task<int> (task_t<void> (result_t<void>::success ()), [&] {
        called = true;
        EXPECT_EQ (caller, std::this_thread::get_id ());
        return task_t<int> (result_t<int>::success (42));
    });
    EXPECT_TRUE (called);
    ASSERT_TRUE (next.await_ready ());
    EXPECT_EQ (42, next.result ().value ());
}

TEST (ZLinkStateLane, VoidContinuationPreservesReadyAndPendingSourceFailure)
{
    using namespace zlink::framework;
    for (const bool ready : {false, true}) {
        for (const bool succeeds : {false, true}) {
            SCOPED_TRACE (::testing::Message () << "ready=" << ready << " succeeds=" << succeeds);
            task_completion_source_t<void> source;
            const auto terminal = succeeds
                                    ? result_t<void>::success ()
                                    : result_t<void>::failure (framework_error_kind_t::unavailable,
                                                               "void source failed");
            if (ready)
                source.complete (terminal);
            int called = 0;
            auto next = runtime::continue_task<int> (source.task (), [&] {
                ++called;
                return task_t<int> (result_t<int>::success (42));
            });
            if (!ready) {
                EXPECT_FALSE (next.await_ready ());
                EXPECT_EQ (0, called);
                source.complete (terminal);
            }
            const auto completed = next.result ();
            EXPECT_EQ (succeeds ? 1 : 0, called);
            ASSERT_EQ (succeeds, static_cast<bool> (completed));
            if (succeeds)
                EXPECT_EQ (42, completed.value ());
            else {
                EXPECT_EQ (framework_error_kind_t::unavailable, completed.error_kind ());
                ASSERT_NE (nullptr, completed.error ());
                EXPECT_STREQ ("void source failed", completed.error ()->what ());
            }
        }
    }
}

TEST (ZLinkStateLane, RunReturnsTheResultOfTheWork)
{
    offload_executor_t executor (2);
    state_lane_t lane (executor);

    EXPECT_EQ (42, lane.run ([] { return 42; }).get ());
}

TEST (ZLinkStateLane, CloseWaitsUntilAbandonedWorkCapturesAreDestroyed)
{
    using namespace std::chrono_literals;

    struct destruction_gate_t
    {
        std::promise<void> entered;
        std::promise<void> release;
        std::shared_future<void> released = release.get_future ().share ();
    };
    struct blocking_capture_t
    {
        std::shared_ptr<destruction_gate_t> gate;

        ~blocking_capture_t ()
        {
            gate->entered.set_value ();
            gate->released.wait ();
        }
    };

    offload_executor_t executor (1);
    executor.drain ();
    state_lane_t lane (executor);
    auto gate = std::make_shared<destruction_gate_t> ();
    std::future<void> entered = gate->entered.get_future ();
    auto capture = std::make_shared<blocking_capture_t> ();
    capture->gate = gate;
    std::atomic<bool> accepted{false};
    std::thread poster ([&] {
        accepted.store (lane.try_post ([capture = std::move (capture)] {}),
                        std::memory_order_release);
    });
    const bool capture_destruction_entered = entered.wait_for (2s) == std::future_status::ready;

    std::promise<void> close_started;
    auto close = std::async (std::launch::async, [&] {
        close_started.set_value ();
        lane.close ();
    });
    close_started.get_future ().wait ();
    const auto close_status = close.wait_for (50ms);

    gate->release.set_value ();
    poster.join ();
    ASSERT_EQ (std::future_status::ready, close.wait_for (2s));
    close.get ();
    EXPECT_TRUE (accepted.load (std::memory_order_acquire));
    EXPECT_TRUE (capture_destruction_entered);
    EXPECT_EQ (std::future_status::timeout, close_status);
}

TEST (ZLinkStateLane, UncontendedRunOnlyAllocatesItsReturnedFuture)
{
    using zlink::framework::tests::count_allocations;
    offload_executor_t executor (1);
    state_lane_t lane (executor);
    struct work_t
    {
        std::array<int, 128> values{};
        int operator() () const { return std::accumulate (values.begin (), values.end (), 0); }
    };
    work_t work;
    work.values.front () = 42;
    EXPECT_EQ (0u, count_allocations ([] {}));
    EXPECT_EQ (1u, count_allocations ([] {
                   auto *allocation = ::operator new (64);
                   ::operator delete (allocation);
               }));
    const auto returned_future_allocations = count_allocations ([] {
        std::promise<int> completion;
        auto result = completion.get_future ();
        completion.set_value (42);
        (void) result.get ();
    });
    int observed = 0;
    const auto submission_allocations =
      count_allocations ([&] { observed = lane.run (work).get (); });
    RecordProperty ("submission_allocations", static_cast<int> (submission_allocations));
    EXPECT_EQ (42, observed);
    EXPECT_EQ (returned_future_allocations, submission_allocations);
}

TEST (ZLinkStateLane, UncontendedSynchronousTurnDoesNotAllocate)
{
    using namespace zlink::framework::tests;
    offload_executor_t executor (1);
    state_lane_t lane (executor);
    int observed = 0;
    const auto allocations =
      count_allocations ([&] { observed = lane.run_sync ([] { return 42; }); });
    RecordProperty ("allocations", static_cast<int> (allocations));
    EXPECT_EQ (42, observed);
    EXPECT_EQ (0u, allocations);
}

TEST (ZLinkStateLane, IdleCloseDoesNotAllocate)
{
    offload_executor_t executor (1);
    state_lane_t lane (executor);
    EXPECT_EQ (0u, zlink::framework::tests::count_allocations ([&] { lane.close (); }));
    EXPECT_TRUE (lane.closed ());
    EXPECT_FALSE (lane.try_post ([] {}));
}

TEST (ZLinkStateLane, SynchronousTurnPreservesResultLifetimeAndOriginalException)
{
    offload_executor_t executor (1);
    state_lane_t lane (executor);
    bool called = false;
    lane.run_sync ([&] {
        EXPECT_TRUE (lane.is_on_lane ());
        called = true;
    });
    EXPECT_TRUE (called);
    EXPECT_EQ (nullptr, state_lane_t::current ());
    int value = 42;
    EXPECT_EQ (&value, &lane.run_sync ([&] () -> int & { return value; }));
    auto owned = lane.run_sync ([] { return std::make_unique<int> (42); });
    EXPECT_EQ (42, *owned);
    auto snapshot = lane.run_sync ([] { return move_constructible_snapshot_t (42); });
    EXPECT_EQ (42, snapshot.value);
    struct original_error_t
    {
        int *identity;
    };
    try {
        lane.run_sync ([&] () -> void { throw original_error_t{&value}; });
        FAIL () << "the original exception must reach the caller";
    }
    catch (const original_error_t &error) {
        EXPECT_EQ (&value, error.identity);
        EXPECT_EQ (nullptr, state_lane_t::current ());
    }
    EXPECT_EQ (42, lane.run_sync ([] { return 42; }));
    EXPECT_THROW (lane.run_sync ([&] { lane.run_sync ([] {}); }), std::logic_error);
}

TEST (ZLinkStateLane, SynchronousTurnNeedsNoAllocationAndSurvivesAllocationFailure)
{
    using namespace zlink::framework::tests;
    offload_executor_t executor (1);
    state_lane_t lane (executor);
    bool called = false;
    allocations_before_failure = 0;
    try {
        lane.run_sync ([&] { called = true; });
    }
    catch (...) {
        allocations_before_failure.reset ();
        throw;
    }
    allocations_before_failure.reset ();
    EXPECT_TRUE (called);
    EXPECT_EQ (42, lane.run_sync ([] { return 42; }));
}

TEST (ZLinkStateLane, SynchronousTurnQueuesAfterAcceptedPredecessors)
{
    using namespace zlink::framework;
    test::manual_internal_scheduler_t executor;
    state_lane_t lane (executor);
    std::vector<int> order;
    order.reserve (4);
    ASSERT_TRUE (lane.try_post ([&] { order.push_back (0); }));
    auto predecessor = lane.run ([&] { order.push_back (1); });
    std::thread::id caller_id;
    std::thread::id work_id;
    std::atomic_bool called{false};
    std::size_t allocations = 0;
    struct work_t
    {
        std::array<int, 128> values{};
        std::vector<int> &order;
        std::thread::id &work_id;
        std::atomic_bool &called;
        int operator() ()
        {
            work_id = std::this_thread::get_id ();
            called.store (true);
            order.push_back (2);
            return std::accumulate (values.begin (), values.end (), 0);
        }
    } work{{42}, order, work_id, called};
    int result = 0;
    std::thread caller ([&] {
        caller_id = std::this_thread::get_id ();
        allocations = tests::count_allocations ([&] { result = lane.run_sync (work); });
        EXPECT_EQ (nullptr, state_lane_t::current ());
    });
    const auto deadline = std::chrono::steady_clock::now () + std::chrono::seconds (2);
    while (runtime::state_lane_test_access_t::pending_work (lane) < 3
           && std::chrono::steady_clock::now () < deadline)
        std::this_thread::yield ();
    EXPECT_EQ (3u, runtime::state_lane_test_access_t::pending_work (lane));
    EXPECT_FALSE (called.load ());
    EXPECT_TRUE (lane.try_post ([&] {
        EXPECT_TRUE (lane.is_on_lane ());
        order.push_back (3);
    }));
    executor.run_all ();
    caller.join ();
    predecessor.get ();
    EXPECT_EQ (42, result);
    EXPECT_EQ (caller_id, work_id);
    EXPECT_EQ ((std::vector<int>{0, 1, 2, 3}), order);
    RecordProperty ("contended_sync_allocations", static_cast<int> (allocations));
    EXPECT_LE (allocations, 4u);
}

TEST (ZLinkStateLane, SynchronousResultQueuesOnTheExistingDrain)
{
    using namespace zlink::framework;
    test::manual_internal_scheduler_t executor;
    state_lane_t lane (executor);
    std::vector<int> order;
    ASSERT_TRUE (lane.try_post ([&] { order.push_back (0); }));
    auto predecessor = lane.run ([&] { order.push_back (1); });
    std::thread::id caller_id;
    std::thread::id work_id;
    int result = 0;
    std::thread caller ([&] {
        caller_id = std::this_thread::get_id ();
        result = lane.run_sync_result ([&] {
            work_id = std::this_thread::get_id ();
            order.push_back (2);
            return 42;
        });
    });
    const auto deadline = std::chrono::steady_clock::now () + std::chrono::seconds (2);
    while (runtime::state_lane_test_access_t::pending_work (lane) < 3
           && std::chrono::steady_clock::now () < deadline)
        std::this_thread::yield ();
    ASSERT_EQ (3u, runtime::state_lane_test_access_t::pending_work (lane));
    ASSERT_TRUE (lane.try_post ([&] { order.push_back (3); }));
    executor.run_all ();
    caller.join ();
    predecessor.get ();
    EXPECT_EQ (42, result);
    EXPECT_NE (caller_id, work_id);
    EXPECT_EQ (std::this_thread::get_id (), work_id);
    EXPECT_EQ ((std::vector<int>{0, 1, 2, 3}), order);
}

TEST (ZLinkStateLane, ContendedSynchronousResultsKeepFifoResultsAndAcceptedWorkDuringClose)
{
    using namespace zlink::framework;
    using namespace std::chrono_literals;
    constexpr int caller_count = 4;
    struct caller_error_t
    {
        int caller;
    };

    offload_executor_t executor (1);
    state_lane_t lane (executor);
    std::promise<void> drain_entered;
    std::promise<void> release_drain;
    auto drain_released = release_drain.get_future ();
    std::thread::id drain_thread;
    ASSERT_TRUE (lane.try_post ([&] {
        drain_thread = std::this_thread::get_id ();
        drain_entered.set_value ();
        drain_released.wait ();
    }));
    ASSERT_EQ (std::future_status::ready, drain_entered.get_future ().wait_for (2s));

    std::mutex submit_mutex;
    std::condition_variable submit_changed;
    bool start_callers = false;
    int next_to_submit = 0;
    std::array<int, caller_count> values{};
    std::array<int, caller_count> errors{};
    std::array<bool, caller_count> reentrant_rejected{};
    std::array<std::thread::id, caller_count> caller_threads{};
    std::array<std::thread::id, caller_count> work_threads{};
    std::vector<int> order;
    std::vector<std::thread> callers;
    callers.reserve (caller_count);
    for (int caller = 0; caller < caller_count; ++caller) {
        callers.emplace_back ([&, caller] {
            int ticket;
            {
                std::unique_lock lock (submit_mutex);
                submit_changed.wait (lock, [&] { return start_callers; });
                ticket = caller;
                submit_changed.wait (lock, [&] { return next_to_submit == ticket; });
            }
            caller_threads[caller] = std::this_thread::get_id ();
            try {
                values[caller] = lane.run_sync_result ([&, caller] {
                    work_threads[caller] = std::this_thread::get_id ();
                    order.push_back (caller);
                    if (caller == 0) {
                        try {
                            lane.run_sync_result ([] {});
                        }
                        catch (const std::logic_error &) {
                            reentrant_rejected[caller] = true;
                        }
                    }
                    if (caller == 2)
                        throw caller_error_t{caller};
                    return caller * 10;
                });
            }
            catch (const caller_error_t &error) {
                errors[caller] = error.caller + 1;
            }
        });
    }
    {
        std::lock_guard lock (submit_mutex);
        start_callers = true;
    }
    submit_changed.notify_all ();

    for (int accepted = 1; accepted <= caller_count; ++accepted) {
        const auto deadline = std::chrono::steady_clock::now () + 2s;
        while (runtime::state_lane_test_access_t::pending_work (lane)
                 < static_cast<std::size_t> (accepted)
               && std::chrono::steady_clock::now () < deadline)
            std::this_thread::yield ();
        ASSERT_EQ (static_cast<std::size_t> (accepted),
                   runtime::state_lane_test_access_t::pending_work (lane));
        {
            std::lock_guard lock (submit_mutex);
            next_to_submit = accepted;
        }
        submit_changed.notify_all ();
    }

    auto closed = lane.close_async ();
    EXPECT_THROW (lane.run_sync_result ([] {}), std::runtime_error);
    release_drain.set_value ();
    for (auto &caller : callers)
        caller.join ();
    closed.result ().value ();

    EXPECT_EQ ((std::vector<int>{0, 1, 2, 3}), order);
    for (int caller = 0; caller < caller_count; ++caller) {
        EXPECT_EQ (drain_thread, work_threads[caller]);
        EXPECT_NE (caller_threads[caller], work_threads[caller]);
        if (caller == 2) {
            EXPECT_EQ (3, errors[caller]);
        } else {
            EXPECT_EQ (0, errors[caller]);
            EXPECT_EQ (caller * 10, values[caller]);
        }
    }
    EXPECT_TRUE (reentrant_rejected[0]);
}

TEST (ZLinkStateLane, WaitingSynchronousCallerDrainsAcceptedWorkDuringClose)
{
    using namespace zlink::framework;
    test::manual_internal_scheduler_t executor;
    state_lane_t lane (executor);
    ASSERT_TRUE (lane.try_post ([] {}));
    std::thread::id caller_id;
    std::thread::id work_id;
    struct original_error_t
    {
        int value;
    };
    int observed = 0;
    std::thread caller ([&] {
        caller_id = std::this_thread::get_id ();
        try {
            lane.run_sync ([&] {
                work_id = std::this_thread::get_id ();
                EXPECT_TRUE (lane.is_on_lane ());
                EXPECT_THROW (lane.run_sync ([] {}), std::logic_error);
                throw original_error_t{42};
            });
            ADD_FAILURE () << "the original exception must reach the caller";
        }
        catch (const original_error_t &error) {
            observed = error.value;
            EXPECT_EQ (nullptr, state_lane_t::current ());
        }
    });
    const auto deadline = std::chrono::steady_clock::now () + std::chrono::seconds (2);
    while (runtime::state_lane_test_access_t::pending_work (lane) < 2
           && std::chrono::steady_clock::now () < deadline)
        std::this_thread::yield ();
    EXPECT_EQ (2u, runtime::state_lane_test_access_t::pending_work (lane));
    auto closed = lane.close_async ();
    EXPECT_THROW (lane.run_sync ([] {}), std::runtime_error);
    executor.run_all ();
    caller.join ();
    closed.result ().value ();
    EXPECT_EQ (42, observed);
    EXPECT_EQ (caller_id, work_id);
    EXPECT_TRUE (lane.closed ());
    EXPECT_EQ (0u, runtime::state_lane_test_access_t::pending_work (lane));
}

TEST (ZLinkStateLane, WaitingSynchronousCallerReceivesExecutorShutdown)
{
    class rejecting_executor_t final : public offload_executor_t
    {
      public:
        rejecting_executor_t () : offload_executor_t (1) {}
        bool try_submit_internal (std::function<void ()>) override
        {
            entered.set_value ();
            released.wait ();
            return false;
        }
        std::promise<void> entered;
        std::promise<void> release;
        std::future<void> released = release.get_future ();
    } executor;
    state_lane_t lane (executor);
    std::thread poster ([&] { EXPECT_TRUE (lane.try_post ([] {})); });
    executor.entered.get_future ().wait ();
    bool called = false;
    std::string error_message;
    std::thread caller ([&] {
        try {
            lane.run_sync ([&] { called = true; });
            ADD_FAILURE () << "an abandoned turn must report executor shutdown";
        }
        catch (const std::runtime_error &error) {
            error_message = error.what ();
        }
    });
    const auto deadline = std::chrono::steady_clock::now () + std::chrono::seconds (2);
    while (zlink::framework::runtime::state_lane_test_access_t::pending_work (lane) < 2
           && std::chrono::steady_clock::now () < deadline)
        std::this_thread::yield ();
    EXPECT_EQ (2u, zlink::framework::runtime::state_lane_test_access_t::pending_work (lane));
    executor.release.set_value ();
    poster.join ();
    caller.join ();
    EXPECT_FALSE (called);
    EXPECT_EQ ("state lane executor is stopping", error_message);
    EXPECT_TRUE (lane.closed ());
    EXPECT_THROW (lane.run_sync ([] {}), std::runtime_error);
}

TEST (ZLinkStateLane, SynchronousQueuedAllocationFailureLeavesTheLaneUsable)
{
    using namespace zlink::framework::tests;
    offload_executor_t executor (1);
    state_lane_t lane (executor);
    std::promise<void> entered;
    std::promise<void> release;
    auto released = release.get_future ();
    std::thread owner ([&] {
        lane.run_sync ([&] {
            entered.set_value ();
            released.wait ();
        });
    });
    entered.get_future ().wait ();
    bool called = false;
    bool allocation_failed = false;
    allocations_before_failure = 0;
    try {
        lane.run_sync ([&] { called = true; });
    }
    catch (const std::bad_alloc &) {
        allocation_failed = true;
    }
    allocations_before_failure.reset ();
    release.set_value ();
    owner.join ();
    EXPECT_TRUE (allocation_failed);
    EXPECT_FALSE (called);
    EXPECT_EQ (42, lane.run_sync ([] { return 42; }));
    executor.request_stop ();
    EXPECT_EQ (42, lane.run_sync ([] { return 42; }));
}

TEST (ZLinkStateLane, SynchronousTurnRejectsCloseDuringAcceptedWork)
{
    offload_executor_t executor (2);
    state_lane_t lane (executor);
    std::promise<void> entered;
    std::promise<void> release;
    auto released = release.get_future ();
    std::thread owner ([&] {
        lane.run_sync ([&] {
            entered.set_value ();
            released.wait ();
        });
    });
    entered.get_future ().wait ();
    std::thread closer ([&] { lane.close (); });
    while (!lane.closed ())
        std::this_thread::yield ();
    EXPECT_THROW (lane.run_sync ([] {}), std::runtime_error);
    release.set_value ();
    owner.join ();
    closer.join ();
    EXPECT_THROW (lane.run_sync ([] { return 42; }), std::runtime_error);
}

TEST (ZLinkStateLane, IdleRunPreservesVoidReferenceAndOriginalException)
{
    offload_executor_t executor (1);
    state_lane_t lane (executor);
    bool called = false;
    lane.run ([&] { called = true; }).get ();
    EXPECT_TRUE (called);
    int value = 42;
    EXPECT_EQ (&value, &lane.run ([&] () -> int & { return value; }).get ());
    struct original_error_t : std::runtime_error
    {
        original_error_t () : std::runtime_error ("original lane error") {}
    };
    auto failed = lane.run ([] () -> int { throw original_error_t{}; });
    EXPECT_THROW (failed.get (), original_error_t);
    EXPECT_EQ (42, lane.run ([] { return 42; }).get ());
}

TEST (ZLinkStateLane, FailedFutureAllocationDoesNotClaimTheLane)
{
    using namespace zlink::framework::tests;
    offload_executor_t executor (1);
    state_lane_t lane (executor);
    const auto future_allocations = count_allocations ([] {
        std::promise<int> completion;
        auto result = completion.get_future ();
        completion.set_value (42);
        (void) result.get ();
    });
    for (std::size_t admitted_allocations = 0; admitted_allocations < future_allocations;
         ++admitted_allocations) {
        bool called = false;
        bool failed = false;
        allocations_before_failure = admitted_allocations;
        try {
            (void) lane.run ([&] {
                called = true;
                return 42;
            });
        }
        catch (const std::bad_alloc &) {
            failed = true;
        }
        allocations_before_failure.reset ();
        EXPECT_TRUE (failed);
        EXPECT_FALSE (called);
        EXPECT_EQ (42, lane.run ([] { return 42; }).get ());
    }
}

TEST (ZLinkStateLaneDeathTest, CleanupContinuationReleasesWorkerForPendingLaneAndAttachment)
{
    // A failed self-wait cannot unwind the executor. Isolate it so the bounded
    // observation reports a failure without joining the blocked worker.
    ASSERT_EXIT (
      ([] {
          using namespace zlink::framework;
          using namespace zlink::framework::detail;
          constexpr auto completion_timeout = std::chrono::seconds (2);
          auto node = test::runtime_failure_fixture<spot_node_builder_state_t> ("cleanup-lane");
          auto release_workers =
            test::reserve_single_infrastructure_worker (*runtime::infrastructure_executor ());
          spot_node_runtime_t spots (node);
          node->spot_factories.emplace ("attachment", std::type_index (typeid (void)));
          node->pending_remote_actor_leaves.push_back (
            spot_node_builder_state_t::pending_remote_actor_leave_t{
              .transfer_id = "abandoned-transfer",
              .source_actor = actor_ref_access_t::make (node_rid_t::from_string ("cleanup-lane"),
                                                        "player", "actor", 1),
              .source_spot_id = spot_id_t ("source"),
              .target_spot_id = spot_id_t ("target"),
              .target_fence = {}});
          std::promise<void> snapshot_taken;
          auto snapshot = snapshot_taken.get_future ();
          std::promise<void> attachment_started;
          auto attaching = attachment_started.get_future ();
          std::promise<std::size_t> cleaned;
          auto cleanup = cleaned.get_future ();
          ::zlink::framework::runtime::infrastructure_executor ()->submit ([&] {
              auto pending = spots.cleanup_expired_actor_admissions_at_async (
                std::chrono::steady_clock::now (), [&] {
                    // The drain is queued behind this sole worker's continuation.
                    if (!node->lane.try_post ([] {}))
                        std::_Exit (2);
                    snapshot_taken.set_value ();
                    attaching.wait ();
                });
              observe_task_completion (pending, [&] (const result_t<std::size_t> &result) {
                  if (!result)
                      std::_Exit (3);
                  cleaned.set_value (result.value ());
              });
          });
          if (snapshot.wait_for (completion_timeout) != std::future_status::ready)
              std::_Exit (4);
          auto attachment = std::async (std::launch::async, [&] {
              attachment_started.set_value ();
              return spots.get_or_create_spot ("attachment", spot_id_t ("attachment"));
          });
          if (cleanup.wait_for (completion_timeout) != std::future_status::ready
              || attachment.wait_for (completion_timeout) != std::future_status::ready) {
              std::fputs ("cleanup/attachment blocked on the state lane\n", stderr);
              std::_Exit (5);
          }
          if (cleanup.get () != 1
              || !node->lane.run ([&] { return node->pending_remote_actor_leaves.empty (); })
                    .get ())
              std::_Exit (6);
          if (attachment.get ().state != spot_create_state_t::created)
              std::_Exit (7);
          node->lane.close ();
          std::_Exit (0);
      }()),
      ::testing::ExitedWithCode (0), "");
}

TEST (ZLinkStateLaneDeathTest, PreparedSpotPublicationCompletesSameLaneAdmission)
{
    ASSERT_EXIT (
      ([] {
          using namespace zlink::framework;
          using namespace zlink::framework::detail;
          namespace host = runtime::host;
          constexpr auto completion_timeout = std::chrono::seconds (2);
          runtime::configure_handler_coroutine_executor (1);
          runtime::install_host_context_hooks ();
          auto node = test::runtime_failure_fixture<spot_node_builder_state_t> ("spot-admission");
          node->worker_executor = std::make_shared<offload_executor_t> (1);
          auto context = std::make_shared<spot_context_state_t> ();
          context->node = node;
          context->lane_owner = node;
          context->spot_id = "prepared-spot";
          context->execution_mode = user_spot_execution_mode_t::spot_wide;
          context->spot_instance = std::make_shared<int> (0);
          context->serial_queue = std::make_shared<runtime::serial_execution_queue_t> (
            *node->worker_executor, runtime::serial_execution_queue_options_t{},
            runtime::serial_execution_queue_t::error_handler_t{},
            runtime::serial_lane_policy_t::spot_wide ());
          std::atomic_int handlers{0}, terminals{0}, lane_turns{0};
          const auto fail = [&] (int status, const char *stage, const char *error = "") {
              std::fprintf (stderr,
                            "Spot admission failed at %s: handlers=%d terminals=%d "
                            "lane_turns=%d error=%s\n",
                            stage, handlers.load (), terminals.load (), lane_turns.load (), error);
              std::_Exit (status);
          };
          context->handlers.push_back (spot_handler_descriptor_t{spot_handler_kind_t::packet,
                                                                 "admission",
                                                                 {},
                                                                 std::type_index (typeid (int)),
                                                                 std::type_index (typeid (void)),
                                                                 std::type_index (typeid (void)),
                                                                 std::type_index (typeid (void))});
          context->handler_invokers.push_back (
            [&] (void *, void *, service_provider_t &, serializer_registry_t &,
                 const zlink::message_t &, const spot_inbound_message_t &) {
                ++handlers;
                return task_t<zlink::message_t> (
                  result_t<zlink::message_t>::success (zlink::message_t{}));
            });
          node->spot_contexts_by_id.emplace (context->spot_id,
                                             spot_context_access_t::create (context));
          spot_node_runtime_t spots (node);
          spots.set_route_client (route_client_t{});
          service_collection_t services;
          services.add_singleton<actor_gateway_runtime_t> ();
          auto provider = services.build_provider ();
          serializer_registry_t serializers;
          runtime::messaging::envelope_header_t header;
          header.kind = runtime::messaging::message_kind_t::command;
          header.message_name = "admission";
          auto parts = runtime::messaging::envelope_codec_t{}
                         .encode_raw_body_parts (header, zlink::message_t::from ("42"))
                         .take_items ();
          const host::ready_record_t owner{.owner_kind = host::owner_kind_t::spot,
                                           .domain = host::ready_domain_t::application,
                                           .spot_id = std::string (context->spot_id)};
          host::receive_record_t record{.kind = host::record_kind_t::spot_send,
                                        .domain = host::ready_domain_t::application};
          record.application_record = std::make_shared<runtime::serial_application_record_t> ();

          std::promise<void> occupied, release;
          auto released = release.get_future ().share ();
          if (!node->lane.try_post ([&] {
                  occupied.set_value ();
                  released.wait ();
              }))
              fail (2, "preparation blocker submission");
          if (occupied.get_future ().wait_for (completion_timeout) != std::future_status::ready)
              fail (3, "preparation blocker deadline");

          std::promise<void> published;
          auto publication = published.get_future ();
          task_completion_source_t<void> terminal;
          task_completion_source_t<bool> publication_result;
          auto dispatched = publication_result.task ();
          auto preparation = spots.prepare_spot_dispatch (context->spot_id, {});
          if (preparation.await_ready ())
              fail (4, "preparation did not queue");
          bool handled = false;
          // Observe the owner's actual completion thread without adding a caller scheduler.
          detail::observe_task_terminal (preparation, [&] (const auto &prepared) {
              try {
                  const auto target = prepared.value ();
                  record.application_record->target = target;
                  auto admitted = target->queue->admit_native_application ([&] (bool sealed) {
                      if (sealed)
                          throw std::runtime_error ("fixture Spot gate was sealed");
                      // Reserve the next lane drain regardless of the completion thread.
                      // On the old path it sits behind this sole worker's publication,
                      // whose real handler admission synchronously waits for that lane.
                      if (!node->lane.try_post ([&] { ++lane_turns; }))
                          throw std::runtime_error ("fixture lane rejected the successor");
                      published.set_value ();
                      handled = spots.dispatch_mesh_record (
                        owner, record, parts, header, provider, serializers, [&] {
                            ++terminals;
                            terminal.complete (result_t<void>::success ());
                        });
                  });
                  detail::observe_task_terminal (admitted, [&] (const auto &admission) {
                      try {
                          publication_result.complete (
                            result_t<bool>::success (handled && !admission.value ()));
                      }
                      catch (...) {
                          publication_result.complete (detail::current_exception_result<bool> ());
                      }
                  });
              }
              catch (...) {
                  publication_result.complete (detail::current_exception_result<bool> ());
              }
          });
          release.set_value ();
          if (publication.wait_for (completion_timeout) != std::future_status::ready) {
              const auto observed = dispatched.result_for (std::chrono::seconds (0));
              fail (5, "publication entry deadline",
                    observed && observed->error () ? observed->error ()->what () : "pending");
          }
          const auto admitted = dispatched.result_for (completion_timeout);
          if (!admitted)
              fail (6, "publication completion deadline", "blocked on its state lane");
          if (!*admitted || !admitted->value ())
              fail (7, "publication result",
                    admitted->error () ? admitted->error ()->what () : "record was not dispatched");
          const auto completed = terminal.task ().result_for (completion_timeout);
          if (!completed)
              fail (8, "handler terminal deadline");
          if (!*completed)
              fail (8, "handler terminal result",
                    completed->error () ? completed->error ()->what () : "unsuccessful terminal");
          if (handlers != 1 || terminals != 1 || lane_turns != 1)
              fail (8, "handler/terminal/lane execution count");
          context->serial_queue->drain ();
          const auto callbacks = node->lane.run ([&] { return context->callback_depth; }).get ();
          if (callbacks != 0) {
              std::fprintf (stderr, "callback_depth=%zu\n", callbacks);
              fail (9, "callback settlement");
          }
          node->lane.run ([&] { node->spot_contexts_by_id.clear (); }).get ();
          context->spot_serial_executor->close ();
          context->serial_queue->close ();
          node->worker_executor->drain ();
          node->lane.close ();
          runtime::shutdown_handler_coroutine_executor ();
          std::printf ("Spot admission completed: handlers=%d terminals=%d lane_turns=%d "
                       "callback_depth=%zu\n",
                       handlers.load (), terminals.load (), lane_turns.load (), callbacks);
          std::fflush (stdout);
          std::_Exit (0);
      }()),
      ::testing::ExitedWithCode (0), "");
}

TEST (ZLinkStateLane, ActorMailboxLookupAndReadyReleaseTheOnlyLaneWorker)
{
    using namespace zlink::framework;
    using namespace zlink::framework::detail;
    auto node = test::runtime_failure_fixture<spot_node_builder_state_t> ("actor-ready-lane");
    auto release_workers =
      test::reserve_single_infrastructure_worker (*runtime::infrastructure_executor ());
    spot_node_runtime_t spots (node);
    std::promise<bool> lookup_completed;
    std::promise<bool> ready_completed;
    auto lookup_result = lookup_completed.get_future ();
    auto ready_result = ready_completed.get_future ();
    auto takes = std::make_shared<std::atomic<int>> (0);
    ::zlink::framework::runtime::infrastructure_executor ()->submit ([&] {
        // The only lane worker still owns this callback. Its posted predecessor
        // cannot drain until both asynchronous lookups have returned to it.
        if (!node->lane.try_post ([] {})) {
            lookup_completed.set_value (false);
            ready_completed.set_value (false);
            return;
        }
        auto lookup = std::make_shared<task_t<std::shared_ptr<runtime::serial_execution_queue_t>>> (
          spots.actor_application_queue ("missing"));
        const bool lookup_pending = !lookup->await_ready ();
        observe_task_completion (
          *lookup, [lookup, lookup_pending, &lookup_completed] (const auto &terminal) {
              lookup_completed.set_value (lookup_pending && terminal && !terminal.value ());
          });
        auto ready = std::make_shared<task_t<bool>> (spots.notify_actor_application_ready (
          "missing", [takes] () -> std::optional<runtime::serial_prefix_work_t> {
              ++*takes;
              return std::nullopt;
          }));
        const bool ready_pending = !ready->await_ready ();
        observe_task_completion (
          *ready, [ready, ready_pending, &ready_completed] (const result_t<bool> &terminal) {
              ready_completed.set_value (ready_pending && terminal && !terminal.value ());
          });
    });
    EXPECT_TRUE (lookup_result.get ());
    EXPECT_TRUE (ready_result.get ());
    node->lane.close ();
    EXPECT_EQ (0, takes->load ());
}

TEST (ZLinkStateLane, ActorMailboxTasksRetainSubmittedHandleStateAndActorId)
{
    using namespace zlink::framework;
    using namespace zlink::framework::detail;
    auto node = test::runtime_failure_fixture<spot_node_builder_state_t> ("mailbox-lifetime");
    auto replacement =
      test::runtime_failure_fixture<spot_node_builder_state_t> ("replacement-lifetime");
    auto release_workers =
      test::reserve_single_infrastructure_worker (*runtime::infrastructure_executor ());
    auto scheduler = std::make_shared<test::manual_internal_scheduler_t> ();
    scheduler->publication_fence (test::state_lane_publication_fence (
      node->lane, *::zlink::framework::runtime::infrastructure_executor ()));
    node->worker_executor = scheduler;
    auto spot = std::make_shared<spot_context_state_t> ();
    spot->lane_owner = node;
    spot->spot_id = spot_id_t ("mailbox-spot");
    node->actor_types_by_id.emplace ("actor", "player");
    node->actor_spot_ids.emplace ("player:actor", spot->spot_id);
    node->spot_contexts_by_id.emplace (spot->spot_id, spot_context_access_t::create (spot));
    auto expected_queue =
      node->lane
        .run ([&] {
            return spot->ensure_spot_serial_executor ()->actor_executor ("player:actor")->queue ();
        })
        .get ();
    scheduler->run_all ();

    spot_node_runtime_t lookup_handle (node);
    spot_node_runtime_t ready_handle (node);
    std::string actor_id = "actor";
    std::promise<bool> lookup_completed;
    std::promise<bool> ready_completed;
    auto lookup_result = lookup_completed.get_future ();
    auto ready_result = ready_completed.get_future ();
    auto takes = std::make_shared<std::atomic<int>> (0);
    ::zlink::framework::runtime::infrastructure_executor ()->submit ([&] {
        if (!node->lane.try_post ([] {})) {
            lookup_completed.set_value (false);
            ready_completed.set_value (false);
            return;
        }
        auto lookup = std::make_shared<task_t<std::shared_ptr<runtime::serial_execution_queue_t>>> (
          lookup_handle.actor_application_queue (actor_id));
        const bool lookup_pending = !lookup->await_ready ();
        observe_task_completion (*lookup, [lookup, lookup_pending, expected_queue,
                                           &lookup_completed] (const auto &terminal) {
            lookup_completed.set_value (lookup_pending && terminal
                                        && terminal.value () == expected_queue);
        });
        auto ready = std::make_shared<task_t<bool>> (ready_handle.notify_actor_application_ready (
          "actor", [takes] () -> std::optional<runtime::serial_prefix_work_t> {
              ++*takes;
              return std::nullopt;
          }));
        const bool ready_pending = !ready->await_ready ();
        observe_task_completion (
          *ready, [ready, ready_pending, &ready_completed] (const result_t<bool> &terminal) {
              ready_completed.set_value (ready_pending && terminal && terminal.value ());
          });
        // These are still-live handles. Reassignment and a same-size ID mutation
        // expose borrowed inputs without dereferencing a destroyed object.
        lookup_handle = spot_node_runtime_t (replacement);
        ready_handle = spot_node_runtime_t (replacement);
        actor_id.assign ("other");
    });
    EXPECT_TRUE (lookup_result.get ());
    ASSERT_TRUE (scheduler->wait_for_pending_work (1, std::chrono::seconds (5)));
    scheduler->run_all ();
    EXPECT_TRUE (ready_result.get ());
    EXPECT_EQ (1, takes->load ());
    expected_queue.reset ();
    node->lane.run ([&] { node->spot_contexts_by_id.clear (); }).get ();
    spot.reset ();
    scheduler->retire ();
    node->lane.close ();
}

TEST (ZLinkStateLane, ActorReadyRevalidationFailureReachesRuntimeCollector)
{
    using namespace zlink::framework;
    using namespace zlink::framework::detail;
    auto node = test::runtime_failure_fixture<spot_node_builder_state_t> ("actor-ready-failure");
    auto scheduler = std::make_shared<test::manual_internal_scheduler_t> ();
    node->worker_executor = scheduler;
    auto spot = std::make_shared<spot_context_state_t> ();
    spot->lane_owner = node;
    spot->spot_id = spot_id_t ("ready-failure-spot");
    node->actor_types_by_id.emplace ("actor", "player");
    node->actor_spot_ids.emplace ("player:actor", spot->spot_id);
    node->spot_contexts_by_id.emplace (spot->spot_id, spot_context_access_t::create (spot));
    auto serial = node->lane.run ([&] { return spot->ensure_spot_serial_executor (); }).get ();
    auto queue =
      node->lane.run ([&] { return serial->actor_executor ("player:actor")->queue (); }).get ();
    auto root = serial->spot_queue ();
    scheduler->run_all ();
    spot_node_runtime_t spots (node);
    auto takes = std::make_shared<std::atomic<unsigned>> (0);
    auto ready = spots.notify_actor_application_ready (
      "actor", [takes] () -> std::optional<runtime::serial_prefix_work_t> {
          ++*takes;
          return std::nullopt;
      });
    EXPECT_EQ (0u, takes->load ());
    ASSERT_TRUE (scheduler->wait_for_pending_work (1, std::chrono::seconds (5)));

    // Publication succeeds before the lane closes. The queued actor-ready
    // control must report its failed membership revalidation without terminating.
    node->lane.close ();
    EXPECT_TRUE (scheduler->run_one ());
    scheduler->run_all ();
    ASSERT_TRUE (ready.result ().value ());
    EXPECT_EQ (0u, takes->load ());
    try {
        node->runtime_failures ()->rethrow_if_failed ();
        ADD_FAILURE () << "actor-ready revalidation failure was not reported";
    }
    catch (const std::exception &error) {
        EXPECT_STREQ ("state lane is closed", error.what ());
    }

    // The group close needs its state lane. This fixture deliberately closed
    // that lane first, so finish the already-retained queue resources directly.
    queue->close ();
    root->close ();
    queue->cancel_pending ();
    root->cancel_pending ();
    scheduler->run_all ();
    queue->drain ();
    root->drain ();
    node->spot_contexts_by_id.clear ();
    spot.reset ();
    serial.reset ();
    scheduler->retire ();
    node->lane.close ();
}

TEST (ZLinkStateLane, CallerDrainedTaskDoesNotWaitForUnrelatedExecutorWork)
{
    offload_executor_t executor (1);
    state_lane_t lane (executor);
    std::promise<void> entered;
    std::promise<void> release;
    auto released = release.get_future ().share ();
    executor.submit ([&entered, released] {
        entered.set_value ();
        released.wait ();
    });
    entered.get_future ().wait ();
    auto task = lane.run_task ([&] {
        EXPECT_TRUE (lane.is_on_lane ());
        return 42;
    });
    const auto ready = task.result_for (std::chrono::milliseconds::zero ());
    release.set_value ();
    ASSERT_TRUE (ready.has_value ());
    EXPECT_EQ (42, ready->value ());
    EXPECT_EQ (nullptr, state_lane_t::current ());
}

zlink::framework::task_t<int> wrap_completion_task (zlink::framework::task_t<int> task)
{
    co_return co_await task;
}

class drain_only_executor_t final : public offload_executor_t
{
  public:
    bool try_submit_internal (std::function<void ()> work) override
    {
        if (_drain)
            return false;
        _drain = std::move (work);
        return true;
    }

    void finish_accepted_drain () { _drain (); }

  private:
    std::function<void ()> _drain;
};

TEST (ZLinkStateLane, TaskReturningInlineTurnReusesItsInnerTaskWithoutAllocating)
{
    using namespace zlink::framework;
    offload_executor_t executor (1);
    state_lane_t lane (executor);
    task_completion_source_t<int> source;
    std::optional<task_t<int>> pending;
    const auto measured = tests::measure_allocations (
      [&] { pending.emplace (lane.run_task ([&] { return source.task (); })); });
    EXPECT_EQ (measured.count, 0u);
    EXPECT_FALSE (pending->await_ready ());
    source.complete (result_t<int>::success (42));
    EXPECT_EQ (pending->result ().value (), 42);
    EXPECT_EQ (state_lane_t::current (), nullptr);
}

TEST (ZLinkStateLane, TaskReturningQueuedTurnReleasesLaneBeforeWaitingForInnerResult)
{
    using namespace zlink::framework;
    offload_executor_t executor (1);
    std::optional<state_lane_t> lane (std::in_place, executor);
    std::promise<void> entered, release, invoked;
    auto released = release.get_future ().share ();
    ASSERT_TRUE (lane->try_post ([&] {
        entered.set_value ();
        released.wait ();
    }));
    entered.get_future ().wait ();
    task_completion_source_t<int> source;
    auto pending = lane->run_task ([&] {
        EXPECT_TRUE (lane->is_on_lane ());
        invoked.set_value ();
        return source.task ();
    });
    release.set_value ();
    invoked.get_future ().wait ();
    EXPECT_FALSE (pending.await_ready ());
    // A completed owner turn does not retain its lane until another task ends.
    lane.reset ();
    source.complete (result_t<int>::success (42));
    EXPECT_EQ (pending.result ().value (), 42);
    EXPECT_EQ (state_lane_t::current (), nullptr);
}

TEST (ZLinkStateLane, TaskReturningTurnPreservesInnerAndInvocationFailureFacets)
{
    using namespace zlink::framework;
    for (const bool queued : {false, true}) {
        for (const bool inner_failure : {false, true}) {
            test::manual_internal_scheduler_t executor;
            state_lane_t lane (executor);
            if (queued)
                ASSERT_TRUE (lane.try_post ([] {}));
            const auto code =
              static_cast<std::uint32_t> (runtime::protocol::pb::FRAMEWORK_ERROR_CODE_SPOT_MOVING);
            auto pending = lane.run_task ([code, inner_failure] () -> task_t<int> {
                const auto error = detail::with_failure_code (
                  detail::make_framework_origin_exception (framework_error_kind_t::unavailable,
                                                           "state owner refused the operation"),
                  code);
                if (!inner_failure)
                    throw error;
                return task_t<int> (detail::result_access_t::failure<int> (error));
            });
            executor.run_all ();
            const auto &result = pending.result ();
            ASSERT_FALSE (result);
            ASSERT_NE (result.error (), nullptr);
            EXPECT_EQ (result.error_kind (), framework_error_kind_t::unavailable);
            EXPECT_EQ (detail::error_origin (*result.error ()), detail::error_origin_t::framework);
            EXPECT_EQ (detail::failure_code (*result.error ()), code);
        }
    }
}

TEST (ZLinkStateLane, TaskReturningQueuedTurnDeliversWithoutResubmittingToLaneExecutor)
{
    using namespace zlink::framework;
    using namespace zlink::framework::runtime;
    configure_handler_coroutine_executor (1);
    install_host_context_hooks ();
    drain_only_executor_t executor;
    state_lane_t lane (executor);
    ASSERT_TRUE (lane.try_post ([] {}));
    auto pending = lane.run_task ([] { return task_t<int> (result_t<int>::success (42)); });
    auto caller = wrap_completion_task (std::move (pending));
    std::promise<bool> resumed_inside_lane;
    detail::observe_task_terminal (caller, [&] (const auto &) {
        resumed_inside_lane.set_value (state_lane_t::current () != nullptr);
    });
    executor.finish_accepted_drain ();
    EXPECT_FALSE (resumed_inside_lane.get_future ().get ());
    shutdown_handler_coroutine_executor ();
    EXPECT_EQ (caller.result ().value (), 42);
}

TEST (ZLinkStateLane, QueuedTurnDeliversWithoutResubmittingToLaneExecutor)
{
    using namespace zlink::framework;
    using namespace zlink::framework::runtime;
    configure_handler_coroutine_executor (1);
    install_host_context_hooks ();
    drain_only_executor_t executor;
    state_lane_t lane (executor);
    ASSERT_TRUE (lane.try_post ([] {}));
    auto pending = lane.run_task ([] { return 42; });
    auto caller = wrap_completion_task (std::move (pending));
    std::promise<bool> resumed_inside_lane;
    detail::observe_task_terminal (caller, [&] (const auto &) {
        resumed_inside_lane.set_value (state_lane_t::current () != nullptr);
    });
    executor.finish_accepted_drain ();
    EXPECT_FALSE (resumed_inside_lane.get_future ().get ());
    shutdown_handler_coroutine_executor ();
    EXPECT_EQ (caller.result ().value (), 42);
}

TEST (ZLinkStateLane, PendingResultOutsideLaneDoesNotWaitForAnotherExecutor)
{
    using namespace zlink::framework;
    using namespace zlink::framework::runtime;
    configure_handler_coroutine_executor (1);
    install_host_context_hooks ();
    std::promise<void> host_entered;
    std::promise<void> host_release;
    auto host_released = host_release.get_future ();
    std::promise<void> lane_entered;
    std::promise<void> lane_release;
    auto lane_released = lane_release.get_future ();
    handler_coroutine_executor ()->post_native_continuation ([&] {
        host_entered.set_value ();
        host_released.wait ();
    });
    scope_exit_t host_pool ([&] {
        host_release.set_value ();
        shutdown_handler_coroutine_executor ();
    });
    host_entered.get_future ().wait ();
    offload_executor_t executor (1);
    state_lane_t lane (executor);
    ASSERT_TRUE (lane.try_post ([&] {
        lane_entered.set_value ();
        lane_released.wait ();
    }));
    lane_entered.get_future ().wait ();
    auto caller = wrap_completion_task (lane.run_task ([] { return 42; }));
    std::promise<void> completed;
    detail::observe_task_terminal (caller, [&] (const auto &) { completed.set_value (); });
    lane_release.set_value ();
    executor.drain ();
    completed.get_future ().wait ();
    const auto ready = caller.result_for (std::chrono::milliseconds::zero ());
    host_pool.run ();
    ASSERT_TRUE (ready.has_value ());
    EXPECT_EQ (42, ready->value ());
}

TEST (ZLinkStateLane, OperationDispatcherCompletesInternalWrappersWithoutAnotherTurn)
{
    using namespace zlink::framework;
    using namespace zlink::framework::runtime;
    configure_handler_coroutine_executor (1);
    install_host_context_hooks ();
    std::promise<void> entered;
    std::promise<void> release;
    auto released = release.get_future ();
    handler_coroutine_executor ()->post_native_continuation ([&] {
        entered.set_value ();
        released.wait ();
    });
    entered.get_future ().wait ();
    foundation::operation_registry_t registry;
    task_completion_source_t<int> source;
    auto task = wrap_completion_task (wrap_completion_task (source.task ()));
    std::thread::id dispatcher_thread;
    std::thread::id caller_thread;
    detail::observe_task_terminal (task, [&] (const auto &) {
        EXPECT_EQ (nullptr, state_lane_t::current ());
        caller_thread = std::this_thread::get_id ();
    });
    // Declared after every local the pool work touches, so it joins first.
    scope_exit_t host_pool ([&] {
        release.set_value ();
        shutdown_handler_coroutine_executor ();
    });
    const call_id_t id{1, 1};
    ASSERT_TRUE (registry.register_operation (
      id, foundation::operation_registry_t::clock_t::time_point::max (), [&] (auto, auto) {
          dispatcher_thread = std::this_thread::get_id ();
          source.complete (result_t<int>::success (42));
      }));
    ASSERT_TRUE (registry.complete (id, {}));
    registry.shutdown ();
    const auto ready = task.result_for (std::chrono::milliseconds::zero ());
    host_pool.run ();
    ASSERT_TRUE (ready.has_value ());
    EXPECT_EQ (42, ready->value ());
    EXPECT_EQ (dispatcher_thread, caller_thread);
}

TEST (ZLinkStateLane, CallerDrainedVoidAndFailureTasksLeaveTheLaneBeforeCompletion)
{
    using namespace zlink::framework;
    offload_executor_t executor (1);
    state_lane_t lane (executor);
    EXPECT_TRUE (lane.run_task ([] {}).result ().has_value ());
    EXPECT_EQ (nullptr, state_lane_t::current ());
    auto failed = lane.run_task ([] () -> int {
        throw framework_exception_t (framework_error_kind_t::not_configured, "not configured");
    });
    EXPECT_EQ (framework_error_kind_t::not_configured, failed.result ().error_kind ());
    EXPECT_EQ (nullptr, state_lane_t::current ());
    detail::observe_task_completion (failed, [&] (const auto &) {
        EXPECT_EQ (42, lane.run_task ([] { return 42; }).result ().value ());
    });
}

TEST (ZLinkStateLane, RunTaskPreservesFrameworkFailureFacets)
{
    using namespace zlink::framework;
    for (const bool asynchronous : {false, true}) {
        SCOPED_TRACE (asynchronous);
        offload_executor_t executor (1);
        state_lane_t lane (executor);
        std::promise<void> entered, release;
        auto held = release.get_future ().share ();
        if (asynchronous) {
            ASSERT_TRUE (lane.try_post ([&] {
                entered.set_value ();
                held.wait ();
            }));
            entered.get_future ().wait ();
        }
        const auto code =
          static_cast<std::uint32_t> (runtime::protocol::pb::FRAMEWORK_ERROR_CODE_SPOT_MOVING);
        auto failed = lane.run_task ([code] () -> int {
            throw detail::with_failure_code (
              detail::make_framework_origin_exception (framework_error_kind_t::unavailable,
                                                       "state owner refused the operation"),
              code);
        });
        release.set_value ();
        const auto result = failed.result ();
        ASSERT_FALSE (result);
        ASSERT_NE (result.error (), nullptr);
        EXPECT_EQ (result.error_kind (), framework_error_kind_t::unavailable);
        EXPECT_EQ (detail::error_origin (*result.error ()), detail::error_origin_t::framework);
        EXPECT_EQ (detail::failure_code (*result.error ()), code);
    }
}

TEST (ZLinkStateLane, StandaloneTaskCompletionAllowsLaneReentry)
{
    constexpr auto completion_timeout = std::chrono::seconds (5);
    std::promise<void> entered;
    std::promise<void> release;
    auto released = release.get_future ().share ();
    offload_executor_t executor (1);
    state_lane_t lane (executor);
    lane.try_post ([&entered, released] {
        entered.set_value ();
        released.wait ();
    });
    entered.get_future ().wait ();
    auto task = lane.run_task ([] { return 42; });
    // The observer owns the promise so a late delivery never touches a dead local.
    auto observed = std::make_shared<std::promise<int>> ();
    auto result = observed->get_future ().share ();
    bool lane_open = false;
    const auto open_lane = [&] {
        if (!lane_open) {
            lane_open = true;
            release.set_value ();
        }
    };
    // The observer calls lane.run; wait for it before lane and executor unwind.
    scope_exit_t observer_done ([&] {
        open_lane ();
        result.wait ();
    });
    zlink::framework::detail::observe_task_completion (
      task, [&lane, observed] (const zlink::framework::result_t<int> &value) {
          EXPECT_EQ (nullptr, state_lane_t::current ());
          observed->set_value (lane.run ([&] { return value.value (); }).get ());
      });
    open_lane ();
    ASSERT_EQ (std::future_status::ready, result.wait_for (completion_timeout));
    EXPECT_EQ (42, result.get ());
}

TEST (ZLinkStateLane, QueuedCompletionReleasesTheOnlyWorkerBeforeDependentLaneWait)
{
    using namespace zlink::framework;
    for (const bool asynchronous_work : {false, true}) {
        offload_executor_t executor (1);
        state_lane_t lane (executor);
        std::promise<std::thread::id> entered;
        std::promise<void> release;
        auto released = release.get_future ().share ();
        ASSERT_TRUE (lane.try_post ([&] {
            entered.set_value (std::this_thread::get_id ());
            released.wait ();
        }));
        const auto worker = entered.get_future ().get ();
        auto pending = asynchronous_work
                         ? lane.run_task ([] { return task_t<int> (result_t<int>::success (42)); })
                         : lane.run_task ([] { return 42; });
        std::promise<void> observed;
        detail::observe_task_terminal (pending, [&] (const result_t<int> &result) {
            const bool on_worker = std::this_thread::get_id () == worker;
            EXPECT_FALSE (on_worker);
            EXPECT_EQ (state_lane_t::current (), nullptr);
            // RED reports the forbidden worker placement without entering a deadlock.
            // GREEN exercises the same pending lane wait as the ZW-C2 continuation.
            if (!on_worker) {
                std::promise<void> nested_entered, nested_release;
                auto nested_released = nested_release.get_future ().share ();
                EXPECT_TRUE (lane.try_post ([&] {
                    nested_entered.set_value ();
                    nested_released.wait ();
                }));
                nested_entered.get_future ().wait ();
                auto next = lane.run ([&] { return result.value (); });
                EXPECT_EQ (next.wait_for (std::chrono::seconds::zero ()),
                           std::future_status::timeout);
                nested_release.set_value ();
                EXPECT_EQ (next.get (), 42);
            }
            observed.set_value ();
        });
        release.set_value ();
        observed.get_future ().wait ();
    }
}

#ifdef ZLINK_FRAMEWORK_DEBUG_WAIT_GUARD
void disable_core_dump_for_expected_abort ()
{
#if defined(__linux__)
    // A piped core handler can hold the child after it has emitted the diagnostic.
    if (prctl (PR_SET_DUMPABLE, 0L, 0L, 0L, 0L) != 0) {
        std::perror ("PR_SET_DUMPABLE");
        std::_Exit (EXIT_FAILURE);
    }
#endif
}

#define ASSERT_WAIT_GUARD_DEATH(statement, diagnostic)                                             \
    ASSERT_DEATH (                                                                                 \
      {                                                                                            \
          disable_core_dump_for_expected_abort ();                                                 \
          statement;                                                                               \
      },                                                                                           \
      diagnostic)

// The worker is outside every lane scope while its target drain is queued
// behind it. Only executor identity can diagnose this pending dependency.
template <typename Wait> void same_executor_pending_wait (Wait wait)
{
    offload_executor_t executor (1);
    state_lane_t lane (executor);
    std::promise<void> entered;
    std::promise<void> release;
    auto released = release.get_future ();
    std::promise<void> done;
    auto completed = done.get_future ();
    executor.submit ([&] {
        entered.set_value ();
        released.wait ();
        EXPECT_EQ (nullptr, state_lane_t::current ());
        EXPECT_EQ (nullptr, zlink::framework::detail::current_infrastructure_wait_owner);
        auto future = lane.run_checked ([] { return 7; });
        wait (future);
        done.set_value ();
    });
    entered.get_future ().wait ();
    lane.try_post ([] {});
    release.set_value ();
    completed.wait ();
    executor.drain ();
}

TEST (ZLinkStateLane, DebugWaitRejectsSameExecutorPendingGetOutsideLane)
{
    ASSERT_WAIT_GUARD_DEATH (same_executor_pending_wait ([] (auto &future) { future.get (); }),
                             "infrastructure wait guard: state-lane/get");
}

TEST (ZLinkStateLane, DebugWaitRejectsSameExecutorPendingWaitOutsideLane)
{
    ASSERT_WAIT_GUARD_DEATH (same_executor_pending_wait ([] (auto &future) { future.wait (); }),
                             "infrastructure wait guard: state-lane/wait");
}

TEST (ZLinkStateLane, DebugWaitRejectsSameExecutorPendingWaitForOutsideLane)
{
    ASSERT_WAIT_GUARD_DEATH (same_executor_pending_wait (
                               [] (auto &future) { future.wait_for (std::chrono::seconds (1)); }),
                             "infrastructure wait guard: state-lane/wait_for");
}

TEST (ZLinkStateLane, DebugWaitRejectsSameExecutorPendingWaitUntilOutsideLane)
{
    ASSERT_WAIT_GUARD_DEATH (same_executor_pending_wait ([] (auto &future) {
                                 future.wait_until (std::chrono::steady_clock::time_point::max ());
                             }),
                             "infrastructure wait guard: state-lane/wait_until");
}

TEST (ZLinkStateLane, DebugWaitAllowsSameExecutorZeroDurationPoll)
{
    same_executor_pending_wait ([] (auto &future) {
        EXPECT_EQ (std::future_status::timeout, future.wait_for (std::chrono::seconds (0)));
        EXPECT_EQ (std::future_status::timeout,
                   future.wait_until (std::chrono::steady_clock::time_point::min ()));
    });
}

TEST (ZLinkStateLane, DebugWaitAllowsIndependentExecutorPendingCompletionFromInfrastructure)
{
    offload_executor_t caller (1);
    offload_executor_t target (1);
    state_lane_t lane (target);
    std::promise<void> entered;
    std::promise<void> release;
    auto released = release.get_future ();
    lane.try_post ([&] {
        entered.set_value ();
        released.wait ();
    });
    entered.get_future ().wait ();
    std::promise<void> checked;
    auto observed = checked.get_future ();
    std::promise<void> done;
    auto completed = done.get_future ();
    caller.submit ([&] {
        zlink::framework::runtime::infrastructure_wait_guard::infrastructure_scope_t scope (
          &caller);
        auto future = lane.run_checked ([] { return 7; });
        EXPECT_EQ (std::future_status::timeout, future.wait_for (std::chrono::seconds (0)));
        EXPECT_FALSE (zlink::framework::runtime::state_lane_internal::pending_wait_is_unsafe (
          std::future_status::timeout, &target));
        checked.set_value ();
        EXPECT_EQ (7, future.get ());
        done.set_value ();
    });
    observed.wait ();
    release.set_value ();
    completed.wait ();
    caller.drain ();
    target.drain ();
}

struct release_after_pending_probe_t
{
    std::future<int> future;
    std::promise<void> &release;

    bool valid () const { return future.valid (); }
    template <typename Rep, typename Period>
    std::future_status wait_for (std::chrono::duration<Rep, Period> duration) const
    {
        const auto status = future.wait_for (duration);
        EXPECT_EQ (std::future_status::timeout, status);
        release.set_value ();
        return status;
    }
    int get () { return future.get (); }
};

TEST (ZLinkStateLane, DebugWaitAllowsIndependentExecutorAtThePendingProbe)
{
    offload_executor_t caller (1);
    offload_executor_t target (1);
    state_lane_t lane (target);
    std::promise<void> entered;
    std::promise<void> release;
    auto released = release.get_future ();
    std::thread owner ([&] {
        lane
          .run ([&] {
              entered.set_value ();
              released.wait ();
          })
          .get ();
    });
    entered.get_future ().wait ();
    auto pending = lane.run ([] { return 7; });
    std::promise<void> done;
    auto completed = done.get_future ();
    caller.submit ([&] {
        zlink::framework::runtime::infrastructure_wait_guard::infrastructure_scope_t scope (
          &caller);
        zlink::framework::runtime::state_lane_internal::checked_future_t<
          release_after_pending_probe_t>
          checked (release_after_pending_probe_t{std::move (pending), release}, &target);
        EXPECT_EQ (7, checked.get ());
        done.set_value ();
    });
    completed.wait ();
    owner.join ();
    caller.drain ();
    target.drain ();
}

TEST (ZLinkStateLane, DebugWaitBoxedFutureUsesTargetExecutorOnce)
{
    using namespace zlink::framework::runtime::state_lane_internal;
    offload_executor_t caller (1);
    offload_executor_t target (1);
    std::promise<std::unique_ptr<move_constructible_snapshot_t>> completion;
    checked_future_t<boxed_future_t<move_constructible_snapshot_t>> future (
      boxed_future_t<move_constructible_snapshot_t> (completion.get_future ()), &target);
    std::promise<void> checked;
    auto observed = checked.get_future ();
    std::promise<void> done;
    auto completed = done.get_future ();
    caller.submit ([&] {
        zlink::framework::runtime::infrastructure_wait_guard::infrastructure_scope_t scope (
          &caller);
        EXPECT_EQ (std::future_status::timeout, future.wait_for (std::chrono::seconds (0)));
        checked.set_value ();
        future.wait ();
        EXPECT_EQ (std::future_status::ready,
                   future.wait_until (std::chrono::steady_clock::time_point::min ()));
        auto moved = std::move (future);
        EXPECT_EQ (7, moved.get ().value);
        done.set_value ();
    });
    observed.wait ();
    completion.set_value (std::make_unique<move_constructible_snapshot_t> (7));
    completed.wait ();
    caller.drain ();
    target.drain ();
}

TEST (ZLinkStateLane, DebugWaitAcceptsReadyOwnerCompletion)
{
    offload_executor_t executor (1);
    state_lane_t lane (executor);
    EXPECT_EQ (7, lane.run_checked ([] { return 7; }).get ());
}

TEST (ZLinkStateLane, DebugWaitPreservesReadyVoidReferenceAndMoveResults)
{
    offload_executor_t executor (1);
    state_lane_t lane (executor);
    lane.run_checked ([] {}).get ();
    int value = 7;
    EXPECT_EQ (&value, &lane.run_checked ([&] () -> int & { return value; }).get ());
    auto future = lane.run_checked ([] { return std::make_unique<int> (7); });
    auto moved = std::move (future);
    EXPECT_FALSE (future.valid ());
    EXPECT_EQ (7, *moved.get ());
}

TEST (ZLinkStateLane, DebugWaitRejectsSameExecutorPendingBoxedGet)
{
    ASSERT_WAIT_GUARD_DEATH (
      {
          using namespace zlink::framework::runtime::state_lane_internal;
          offload_executor_t executor (1);
          std::promise<std::unique_ptr<move_constructible_snapshot_t>> completion;
          checked_future_t<boxed_future_t<move_constructible_snapshot_t>> future (
            boxed_future_t<move_constructible_snapshot_t> (completion.get_future ()), &executor);
          std::promise<void> done;
          auto completed = done.get_future ();
          executor.submit ([&] {
              future.get ();
              done.set_value ();
          });
          completed.wait ();
      },
      "infrastructure wait guard: state-lane/get");
}

TEST (ZLinkStateLane, DebugWaitRejectsPendingCompletionFromCurrentLane)
{
    ASSERT_WAIT_GUARD_DEATH (
      {
          offload_executor_t executor (1);
          state_lane_t lane (executor);
          std::promise<void> pending;
          auto future = pending.get_future ();
          lane
            .run ([&] {
                zlink::framework::runtime::state_lane_internal::wait (future,
                                                                      "state-lane/pending-test");
            })
            .get ();
      },
      "infrastructure wait guard: state-lane/pending-test");
}

TEST (ZLinkStateLane, DebugCloseRejectsPendingDrainOnItsOnlyWorker)
{
    ASSERT_WAIT_GUARD_DEATH (
      {
          offload_executor_t executor (1);
          state_lane_t lane (executor);
          std::promise<void> done;
          executor.submit ([&] {
              EXPECT_TRUE (lane.try_post ([] {}));
              lane.close ();
              done.set_value ();
          });
          done.get_future ().wait ();
      },
      "infrastructure wait guard: state-lane/close");
}

TEST (ZLinkStateLane, DebugDestructorRejectsPendingDrainOnItsOnlyWorker)
{
    ASSERT_WAIT_GUARD_DEATH (
      {
          offload_executor_t executor (1);
          std::promise<void> done;
          executor.submit ([&] {
              auto lane = std::make_unique<state_lane_t> (executor);
              EXPECT_TRUE (lane->try_post ([] {}));
              lane.reset ();
              done.set_value ();
          });
          done.get_future ().wait ();
      },
      "infrastructure wait guard: state-lane/close");
}
#endif

TEST (ZLinkStateLane, CloseAndDestructionOfDrainedLaneOnItsOnlyWorkerComplete)
{
    offload_executor_t executor (1);
    std::promise<void> done;
    executor.submit ([&] {
        {
            state_lane_t lane (executor);
            lane.run_sync ([] {});
            lane.close ();
        }
        done.set_value ();
    });
    done.get_future ().get ();
    executor.drain ();
}

TEST (ZLinkStateLane, AnAvailableLaneDoesNotWaitForUnrelatedExecutorWork)
{
    offload_executor_t executor (1);
    state_lane_t lane (executor);
    std::promise<void> entered;
    std::promise<void> release;
    auto released = release.get_future ().share ();
    executor.submit ([&entered, released] {
        entered.set_value ();
        released.wait ();
    });
    entered.get_future ().wait ();

    auto result = lane.run ([&] {
        EXPECT_TRUE (lane.is_on_lane ());
        return 42;
    });
    const auto ready = result.wait_for (std::chrono::milliseconds::zero ());
    release.set_value ();

    EXPECT_EQ (std::future_status::ready, ready);
    EXPECT_EQ (42, result.get ());
    EXPECT_EQ (nullptr, state_lane_t::current ());
}

void contended_run_sync_from_worker (bool same_executor)
{
    using namespace std::chrono_literals;
    offload_executor_t executor (1);
    offload_executor_t other_executor (1);
    auto &worker_executor = same_executor ? executor : other_executor;
    state_lane_t lane (executor);
    state_lane_t caller_lane (worker_executor);
    std::promise<void> entered, release;
    auto released = release.get_future ().share ();
    std::thread owner ([&] {
        lane.run_sync ([&] {
            entered.set_value ();
            released.wait ();
        });
    });
    entered.get_future ().wait ();
    bool opened = false;
    scope_exit_t cleanup ([&] {
        if (!opened)
            release.set_value ();
        owner.join ();
        executor.drain ();
        other_executor.drain ();
    });
    std::promise<void> checked;
    auto result = checked.get_future ();
    std::atomic<bool> ran{false};
    ASSERT_TRUE (worker_executor.try_submit_internal ([&] {
        const auto attempt = [&] { lane.run_sync ([&] { ran.store (true); }); };
        if (same_executor)
            attempt ();
        else
            caller_lane.run_sync (attempt);
        checked.set_value ();
    }));
#ifdef ZLINK_FRAMEWORK_DEBUG_WAIT_GUARD
    // A missing guard must fail the death assertion rather than hang the child.
    (void) result.wait_for (5s);
#else
    const auto deadline = std::chrono::steady_clock::now () + 5s;
    while (zlink::framework::runtime::state_lane_test_access_t::pending_work (lane) == 0
           && std::chrono::steady_clock::now () < deadline)
        std::this_thread::yield ();
    ASSERT_EQ (1u, zlink::framework::runtime::state_lane_test_access_t::pending_work (lane));
    EXPECT_FALSE (ran.load ());
    EXPECT_EQ (std::future_status::timeout, result.wait_for (0s));
    opened = true;
    release.set_value ();
    ASSERT_EQ (std::future_status::ready, result.wait_for (5s));
    EXPECT_TRUE (ran.load ());
#endif
}

#ifdef ZLINK_FRAMEWORK_DEBUG_WAIT_GUARD
TEST (ZLinkStateLaneDeathTest, ContendedRunSyncDiagnosesTargetExecutorWorker)
{
    ASSERT_WAIT_GUARD_DEATH (contended_run_sync_from_worker (true),
                             "infrastructure wait guard: state-lane/run_sync");
}

TEST (ZLinkStateLaneDeathTest, ContendedRunSyncDiagnosesDifferentExecutorLane)
{
    ASSERT_WAIT_GUARD_DEATH (contended_run_sync_from_worker (false),
                             "infrastructure wait guard: state-lane/run_sync");
}

#undef ASSERT_WAIT_GUARD_DEATH
#else
TEST (ZLinkStateLane, ContendedRunSyncKeepsReleaseWorkerWaitCompatibility)
{
    contended_run_sync_from_worker (true);
    contended_run_sync_from_worker (false);
}
#endif

TEST (ZLinkStateLane, ConcurrentSubmissionsKeepTheirPlaceBehindTheCurrentTurn)
{
    offload_executor_t executor (2);
    state_lane_t lane (executor);
    std::promise<void> entered;
    std::promise<void> release;
    auto released = release.get_future ();
    std::vector<int> order;
    std::thread owner ([&] {
        lane
          .run ([&] {
              entered.set_value ();
              released.wait ();
              order.push_back (0);
          })
          .get ();
    });
    entered.get_future ().wait ();
    auto second = lane.run ([&] { order.push_back (1); });
    auto third = lane.run ([&] { order.push_back (2); });
    release.set_value ();
    second.get ();
    third.get ();
    owner.join ();

    EXPECT_EQ ((std::vector<int>{0, 1, 2}), order);
    EXPECT_EQ (nullptr, state_lane_t::current ());
}

TEST (ZLinkStateLane, TryPostKeepsItsNoWaitExecutionContract)
{
    offload_executor_t executor (1);
    state_lane_t lane (executor);
    std::promise<void> entered;
    std::promise<void> release;
    auto released = release.get_future ().share ();
    executor.submit ([&entered, released] {
        entered.set_value ();
        released.wait ();
    });
    entered.get_future ().wait ();
    std::atomic_bool called = false;

    EXPECT_TRUE (lane.try_post ([&] { called = true; }));
    const auto called_before_release = called.load ();
    release.set_value ();
    lane.close ();

    EXPECT_FALSE (called_before_release);
    EXPECT_TRUE (called.load ());
}

TEST (ZLinkStateLane, RunTransfersAMoveConstructibleNonAssignableSnapshot)
{
    offload_executor_t executor (2);
    state_lane_t lane (executor);

    auto snapshot = lane.run ([] { return move_constructible_snapshot_t (17); }).get ();

    EXPECT_EQ (17, snapshot.value);
}

TEST (ZLinkStateLane, RunSurfacesAFailureToItsOwnCaller)
{
    offload_executor_t executor (2);
    state_lane_t lane (executor);

    auto result = lane.run ([] () -> int { throw std::invalid_argument ("boom"); });
    EXPECT_THROW (result.get (), std::invalid_argument);
}

TEST (ZLinkStateLane, RunKeepsServingAfterAWorkItemThrows)
{
    offload_executor_t executor (2);
    state_lane_t lane (executor);

    auto failed = lane.run ([] () -> int { throw std::invalid_argument ("boom"); });
    EXPECT_THROW (failed.get (), std::invalid_argument);
    EXPECT_EQ (7, lane.run ([] { return 7; }).get ());
}

TEST (ZLinkStateLane, ConcurrentCallersMutateUnsynchronizedStateWithoutLosingUpdates)
{
    offload_executor_t executor (4);
    state_lane_t lane (executor);
    std::map<int, int> state;
    constexpr int callers = 32;
    constexpr int per_caller = 50;
    std::vector<std::thread> threads;
    threads.reserve (callers);

    for (int caller = 0; caller < callers; ++caller) {
        threads.emplace_back ([&lane, &state, caller] {
            for (int index = 0; index < per_caller; ++index) {
                const auto key = (caller * per_caller) + index;
                lane.run ([&state, key] { state[key] = key; }).get ();
            }
        });
    }
    for (auto &thread : threads) {
        thread.join ();
    }

    EXPECT_EQ (callers * per_caller, lane.run ([&state] { return state.size (); }).get ());
}

TEST (ZLinkStateLane, WorkItemsNeverOverlap)
{
    offload_executor_t executor (4);
    state_lane_t lane (executor);
    std::atomic_int in_flight = 0;
    std::atomic_bool observed_overlap = false;
    std::vector<std::thread> threads;

    for (int index = 0; index < 64; ++index) {
        threads.emplace_back ([&] {
            lane
              .run ([&] {
                  if (++in_flight != 1) {
                      observed_overlap = true;
                  }
                  std::this_thread::yield ();
                  --in_flight;
              })
              .get ();
        });
    }
    for (auto &thread : threads) {
        thread.join ();
    }

    EXPECT_FALSE (observed_overlap.load ());
}

TEST (ZLinkStateLane, PostsFromOneCallerRunInPostOrder)
{
    offload_executor_t executor (2);
    state_lane_t lane (executor);
    std::vector<int> order;

    for (int value = 0; value < 100; ++value) {
        EXPECT_TRUE (lane.try_post ([&order, value] { order.push_back (value); }));
    }

    std::vector<int> expected (100);
    std::iota (expected.begin (), expected.end (), 0);
    EXPECT_EQ (expected, lane.run ([&order] { return order; }).get ());
}

TEST (ZLinkStateLane, DrainingMoreThanOneBatchStillRunsEveryItem)
{
    int count = 0;
    offload_executor_t executor (2);
    state_lane_t lane (executor);

    for (int index = 0; index < 250; ++index) {
        ASSERT_TRUE (lane.try_post ([&count] { ++count; }));
    }

    EXPECT_EQ (250, lane.run ([&count] { return count; }).get ());
}

TEST (ZLinkStateLane, ReenteringTheSameLaneFailsInsteadOfHanging)
{
    offload_executor_t executor (2);
    state_lane_t lane (executor);

    const auto message = lane
                           .run ([&lane] {
                               try {
                                   (void) lane.run ([] { return 1; });
                               }
                               catch (const std::logic_error &error) {
                                   return std::string (error.what ());
                               }
                               return std::string ();
                           })
                           .get ();

    EXPECT_NE (std::string::npos, message.find ("already runs on the state lane"));
}

TEST (ZLinkStateLane, IsOnLaneIsTrueOnlyInsideATurn)
{
    offload_executor_t executor (2);
    state_lane_t lane (executor);

    EXPECT_FALSE (lane.is_on_lane ());
    EXPECT_TRUE (lane.run ([&lane] { return lane.is_on_lane (); }).get ());
    EXPECT_FALSE (lane.is_on_lane ());
}

TEST (ZLinkStateLane, ADifferentLaneIsEnterableFromInsideATurn)
{
    offload_executor_t executor (2);
    state_lane_t outer (executor);
    state_lane_t inner (executor);

    EXPECT_EQ (5, outer.run ([&inner] { return inner.run ([] { return 5; }).get (); }).get ());
}

TEST (ZLinkStateLane, CloseWaitsForQueuedWork)
{
    int completed = 0;
    offload_executor_t executor (2);
    state_lane_t lane (executor);

    for (int index = 0; index < 200; ++index) {
        ASSERT_TRUE (lane.try_post ([&completed] { ++completed; }));
    }
    lane.close ();

    EXPECT_EQ (200, completed);
}

TEST (ZLinkStateLane, CloseRejectsNewWorkWhileDrainingAcceptedTurns)
{
    offload_executor_t executor (2);
    state_lane_t lane (executor);
    std::promise<void> entered;
    std::promise<void> release;
    auto released = release.get_future ();
    std::vector<int> order;
    std::thread owner ([&] {
        lane
          .run ([&] {
              entered.set_value ();
              released.wait ();
              order.push_back (0);
          })
          .get ();
    });
    entered.get_future ().wait ();
    EXPECT_TRUE (lane.try_post ([&] { order.push_back (1); }));
    std::thread closer ([&] { lane.close (); });
    while (!lane.closed ()) {
        std::this_thread::yield ();
    }
    EXPECT_FALSE (lane.try_post ([&] { order.push_back (2); }));
    release.set_value ();
    owner.join ();
    closer.join ();

    EXPECT_EQ ((std::vector<int>{0, 1}), order);
}

TEST (ZLinkStateLane, RunAfterCloseThrows)
{
    offload_executor_t executor (2);
    state_lane_t lane (executor);
    lane.close ();

    EXPECT_THROW ((void) lane.run ([] { return 1; }), std::runtime_error);
}

TEST (ZLinkStateLane, TryPostAfterCloseReportsRefusalInsteadOfThrowing)
{
    offload_executor_t executor (2);
    state_lane_t lane (executor);
    lane.close ();

    EXPECT_FALSE (lane.try_post ([] {}));
}

TEST (ZLinkStateLane, CloseIsIdempotent)
{
    offload_executor_t executor (2);
    state_lane_t lane (executor);

    lane.close ();
    EXPECT_NO_THROW (lane.close ());
}

} // namespace
