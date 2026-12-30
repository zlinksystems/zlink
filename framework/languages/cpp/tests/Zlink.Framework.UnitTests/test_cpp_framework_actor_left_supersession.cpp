/* SPDX-License-Identifier: Elastic-2.0 */

#include "../support/actor_gateway_task_result.hpp"
#include "../support/runtime_failure_fixture.hpp"
#include "../support/telemetry_observation.hpp"
#include "runtime/diagnostics/dispatch_options_access.hpp"
#include "runtime/dispatch/offload_executor.hpp"
#include "runtime/dispatch/completion_turn.hpp"
#include "runtime/spots/spot_runtime.hpp"
#include "runtime/stateful/public_host_runtime.hpp"
#include <gtest/gtest.h>
#include <atomic>
#include <chrono>
#include <cstdint>
#include <memory>
#include <string>
#include <utility>

namespace zlink::framework
{
namespace
{
using namespace detail;
using namespace std::chrono_literals;
using test::actor_gateway::finite_task_result;

class ActorLeftSupersession : public ::testing::Test
{
  protected:
    const spot_id_t source_spot{"source-spot"};
    const spot_id_t target_spot{"target-spot"};
    const std::string actor_key{"player:actor"};
    const std::string prior_transfer{"prior-transfer"};
    static constexpr std::uint64_t spot_generation = 7;
    static constexpr std::uint64_t new_owner_generation = 6;
    const zlink::routing_id_t target_node = zlink::routing_id_t::from ("target");
    const actor_ref_t actor =
      actor_ref_access_t::make (node_rid_t::from_string ("source"), "player", "actor", 1, {});
    const runtime::protocol::actor_route_fence_t prior_target{"actor", 1, target_node.to_bytes (),
                                                              1,       5, 1};

    std::shared_ptr<spot_node_builder_state_t> node =
      test::runtime_failure_fixture<spot_node_builder_state_t> ("source");
    spot_node_runtime_t spots{node};
    std::shared_ptr<spot_context_state_t> context = std::make_shared<spot_context_state_t> ();
    std::shared_ptr<lane_completion_waiter_t> close = std::make_shared<lane_completion_waiter_t> ();
    std::shared_ptr<int> retired_actor = std::make_shared<int> (1);
    std::shared_ptr<std::atomic_int> leave_calls = std::make_shared<std::atomic_int> (0);
    std::shared_ptr<runtime::host::spot_t> native_spot = std::make_shared<runtime::host::spot_t> (
      nullptr,
      runtime::stateful::object_ref_t{runtime::stateful::object_kind_t::user_spot, source_spot,
                                      spot_generation, 0, "mesh", "source"});

    void SetUp () override
    {
        node->worker_executor = std::make_shared<runtime::offload_executor_t> (1, "actor-left");
        context->lane_owner = node;
        context->node_rid = actor.node_rid ();
        context->spot_id = source_spot;
        context->object_generation = spot_generation;
        context->spot_instance = std::make_shared<int> (1);
        context->native_spot = native_spot;
        context->serial_executor = node->worker_executor;
        context->serial_queue = std::make_shared<runtime::serial_execution_queue_t> (
          *context->serial_executor, runtime::serial_execution_queue_options_t{},
          runtime::serial_execution_queue_t::error_handler_t{},
          runtime::serial_lane_policy_t::spot_wide ());
        spot_actor_admission_callbacks_t admission;
        admission.on_leave_actor =
          [calls = leave_calls, retired = retired_actor] (void *, void *instance) -> task_t<void> {
            EXPECT_EQ (instance, retired.get ());
            ++*calls;
            co_return;
        };
        context->actor_admissions.emplace (typeid (int), std::move (admission));
        spot_node_builder_state_t::actor_factory_registration_t factory;
        factory.actor_type = typeid (int);
        node->actor_factories.emplace ("player", std::move (factory));
        node->actor_instances.emplace (actor_key, std::make_shared<int> (2));
        node->actor_spot_ids.emplace (actor_key, source_spot);
        node->actor_types_by_id.emplace ("actor", "player");
        node->spot_contexts_by_id.emplace (source_spot, spot_context_access_t::create (context));

        // The previous Join has published its retired membership. Its callback
        // can still be pending while a newer incarnation owns the same key.
        const auto now = std::chrono::steady_clock::now ();
        node->pending_remote_source_cleanups.push_back (
          {.source_actor = actor,
           .source_fence = {"actor", 1, zlink::routing_id_t::from ("source").to_bytes (), 1, 4, 1},
           .transfer_id = prior_transfer,
           .source_spot_id = source_spot,
           .source_spot_generation = spot_generation,
           .target_spot_id = target_spot,
           .target_identity = {target_node.to_bytes (), 1, "target-owner", 1},
           .not_before = now,
           .leave_deadline = now + 30s,
           .close_completion = close,
           .source_instance = retired_actor,
           .source_context = context});
    }

    void TearDown () override { close->complete (); }

    result_t<std::string> start_next_join ()
    {
        return spots
          .transfer_actor_out (actor, "next-transfer", new_owner_generation, source_spot,
                               spot_generation, target_node, 1)
          .result ()
          .value ();
    }

    task_t<void> receive_prior_notice ()
    {
        return spots.receive_actor_left (
          {"actor", 1, source_spot, spot_generation, prior_target.authority_owner_generation},
          target_node.to_bytes (), 1);
    }

    void expect_late_notice_unmatched ()
    {
        const auto unmatched = std::make_shared<std::atomic_int> (0);
        node->dispatch.message_flow (message_flow_log_mode_t::normal);
        dispatch_options_access_t::set_observer_for_tests (
          node->dispatch, [unmatched] (const message_flow_event_t &event) {
              if (event.detail_result == "source_leave_unmatched")
                  ++*unmatched;
          });
        const auto received = finite_task_result (receive_prior_notice ());
        ASSERT_TRUE (received && *received) << "late notice matched the previous Join";
        test::acknowledge_delivery (std::chrono::steady_clock::now () + 2s);
        EXPECT_EQ (unmatched->load (), 1);
    }

    void expect_bound_leave_once ()
    {
        node->lane.run_sync ([&] {
            const auto &cleanups = node->pending_remote_source_cleanups;
            if (!cleanups.empty ()) {
                const auto &cleanup = cleanups.front ();
                EXPECT_EQ (cleanup.transfer_id, prior_transfer);
                EXPECT_EQ (cleanup.close_completion, close);
                EXPECT_EQ (cleanup.settled_leave, prior_target);
            }
        });
        EXPECT_FALSE (close->task ().await_ready ());
        close->complete ();
        const auto submit = [&] {
            return spots
              .submit_remote_actor_leave_async (prior_transfer, actor, source_spot, spot_generation,
                                                target_spot, prior_target)
              .result ()
              .value ()
              .value ();
        };
        EXPECT_TRUE (submit ()) << "previous Join lost its callback submission";
        context->serial_queue->drain ();
        EXPECT_FALSE (submit ());
        EXPECT_EQ (leave_calls->load (), 1);
    }
};

TEST_F (ActorLeftSupersession, PendingJoinPreservesBoundNotice)
{
    node->pending_remote_source_cleanups.front ().settled_leave = prior_target;
    ASSERT_TRUE (node->actor_transfer_coordinator->try_begin_source_remote (
      actor_key, "blocking-transfer", 4));

    const auto next = start_next_join ();
    ASSERT_FALSE (next);
    EXPECT_EQ (next.error_kind (), framework_error_kind_t::unavailable);
    expect_bound_leave_once ();
}

TEST_F (ActorLeftSupersession, AcceptedSealPreservesBoundNotice)
{
    node->pending_remote_source_cleanups.front ().settled_leave = prior_target;

    ASSERT_TRUE (start_next_join ());
    expect_bound_leave_once ();
    expect_late_notice_unmatched ();
    EXPECT_EQ (leave_calls->load (), 1);
}

TEST_F (ActorLeftSupersession, AcceptedSealClosesMatchDuringPriorDelivery)
{
    auto attached = receive_prior_notice ();
    ASSERT_FALSE (attached.await_ready ());

    ASSERT_TRUE (start_next_join ());
    expect_late_notice_unmatched ();
    EXPECT_EQ (leave_calls->load (), 0);

    close->complete ();
    const auto received = finite_task_result (std::move (attached));
    ASSERT_TRUE (received && *received);
    context->serial_queue->drain ();
    EXPECT_EQ (leave_calls->load (), 1);
}
} // namespace
} // namespace zlink::framework
