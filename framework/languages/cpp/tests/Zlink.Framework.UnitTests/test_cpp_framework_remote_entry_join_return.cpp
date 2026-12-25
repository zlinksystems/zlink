/* SPDX-License-Identifier: Elastic-2.0 */

#include "../support/public_host_runtime_test_access.hpp"
#include "../support/actor_maintenance_join_host_fixture.hpp"
#include "../support/actor_maintenance_join_packets.hpp"
#include "../support/scope_exit.hpp"
#include "../support/telemetry_observation.hpp"
#include "runtime/diagnostics/dispatch_options_access.hpp"
#include "runtime/host/runtime_failure_collector.hpp"
#include "runtime/locations/in_memory_store_providers.hpp"
#include "runtime/mesh/mesh_node_runtime.hpp"
#include "runtime/spots/spot_runtime.hpp"
#include "runtime/dispatch/completion_turn.hpp"
#include <zlink/framework.hpp>
#include <zlink/framework/contracts/locations/runtime_query.hpp>
#include <gtest/gtest.h>
#include <algorithm>
#include <atomic>
#include <exception>
#include <functional>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <string_view>
#include <variant>

namespace zlink::framework::test::actor_maintenance_join
{
namespace
{
enum class previous_source_t
{
    held_slot,
    unresolved_previous_spot,
    unresolved_previous_spot_without_flow,
    outbound_leave,
    close_during_restore
};

void verify_entry_return (previous_source_t previous_source)
{
    const auto hold_source_slot = previous_source != previous_source_t::outbound_leave;
    const auto close_during_restore = previous_source == previous_source_t::close_during_restore;
    const auto trace_lookup_failure =
      previous_source == previous_source_t::unresolved_previous_spot;
    const auto unresolved_previous_spot =
      trace_lookup_failure
      || previous_source == previous_source_t::unresolved_previous_spot_without_flow;
    using join_result_t = fw::runtime::protocol::actor_join_result_t;
    struct wire_observation_t
    {
        fw::task_completion_source_t<void> dispatched;
        fw::task_completion_source_t<void> replied;
        fw::task_completion_source_t<void> restoring;
        std::atomic<int> replies{0};
        std::atomic<int> approvals{0};
        std::atomic<bool> prepare_seen{false};
        fw::task_completion_source_t<bool> slot_acquired;
    };
    auto wire = std::make_shared<wire_observation_t> ();
    auto evidence = std::make_shared<observations_t> ();
    auto store = std::make_shared<fw::runtime::in_memory_location_store_t> ();
    auto relocations = std::make_shared<fw::runtime::in_memory_relocation_store_t> ();
    host_t first, second;
    release_callbacks_t release{*evidence};
    auto leave_pending = std::make_shared<fw::task_completion_source_t<void>> ();
    auto resume_leave = std::make_shared<fw::task_completion_source_t<void>> ();
    scope_exit_t release_leave ([&] { resume_leave->complete (fw::result_t<void>::success ()); });

    configure (first, evidence, first_rid, store, relocations);
    first.start ();
    ASSERT_TRUE (ready (first));
    auto first_services = first.app.advanced ().services ().build_provider ();
    std::optional<fw::spot_ref_t> closing_target;
    if (close_during_restore) {
        const auto created = first_services.get_required<fw::spot_manager_t> ()
                               .get_or_create (fw::spot_id_t (previous_spot), room_type)
                               .timeout (wait_budget)
                               .async ()
                               .result ();
        ASSERT_TRUE (created);
        ASSERT_EQ (created.value ().spot.node_rid ().value (), first_rid);
        closing_target = created.value ().spot;
    }
    const auto state =
      fw::detail::mesh_node_runtime_t::registrations (first.app.advanced ().zlink ())
        .front ()
        ->spot_state;
    fw::detail::spot_node_runtime_t first_spots (state);
    const auto native = first_spots.native_node ();
    ASSERT_TRUE (native);
    const auto coordinator = state->actor_transfer_coordinator;
    const auto key = std::string (actor_type) + ":" + actor_id;
    std::function<void ()> recovery_observed;
    if (close_during_restore) {
        recovery_observed = [wire, coordinator, key] {
            wire->slot_acquired.complete (fw::result_t<bool>::success (
              coordinator->phase (key) == fw::detail::actor_move_phase_t::target_committing));
        };
    }
    fw::runtime::host::public_host_runtime_test_access_t::observe_remote_join (
      *native, actor_id, !close_during_restore,
      [wire] { wire->dispatched.complete (fw::result_t<void>::success ()); },
      [wire] (const auto &reply) {
          if (reply.join_result == join_result_t::accepted)
              ++wire->approvals;
          ++wire->replies;
          wire->replied.complete (fw::result_t<void>::success ());
      },
      [wire] { wire->prepare_seen.store (true); },
      [wire] { wire->restoring.complete (fw::result_t<void>::success ()); },
      std::move (recovery_observed));

    ASSERT_TRUE (first_services.get_required<fw::actor_manager_t> ()
                   .get_or_create (fw::actor_id_t (actor_id), actor_type)
                   .timeout (wait_budget)
                   .async ()
                   .result ());
    configure (second, evidence, second_rid, store, relocations, default_follow_duration, 0, false,
               entry_kind_t::none);
    second.start ();
    ASSERT_TRUE (ready (second));
    auto second_services = second.app.advanced ().services ().build_provider ();
    ASSERT_TRUE (peer_ready (first_services.get_required<fw::route_mesh_runtime_t> (), second_rid));
    ASSERT_TRUE (peer_ready (second_services.get_required<fw::route_mesh_runtime_t> (), first_rid));
    ASSERT_TRUE (set_published_placement_weight (first_services, 0, &second_services));
    ASSERT_TRUE (second_services.get_required<fw::spot_manager_t> ()
                   .get_or_create (fw::spot_id_t (current_spot), room_type)
                   .timeout (wait_budget)
                   .async ()
                   .result ());
    ASSERT_TRUE (set_published_placement_weight (first_services, 1, &second_services));

    if (!hold_source_slot) {
        const auto outbound_target =
          fw::detail::mesh_node_runtime_t::registrations (second.app.advanced ().zlink ())
            .front ()
            ->spot_state;
        outbound_target->lane
          .run ([&] {
              auto sender = std::move (outbound_target->actor_leave_notification_sender);
              EXPECT_TRUE (sender);
              outbound_target->actor_leave_notification_sender =
                [sender = std::move (sender), leave_pending, resume_leave] (
                  const zlink::routing_id_t &rid, std::vector<zlink::message_t> parts) {
                    const auto submit =
                      [] (auto sender, zlink::routing_id_t rid, std::vector<zlink::message_t> parts,
                          fw::task_t<void> permit) -> fw::task_t<zlink::submit_result_t> {
                        co_await permit;
                        co_return co_await sender (rid, std::move (parts));
                    };
                    auto notification = std::make_shared<fw::task_t<zlink::submit_result_t>> (
                      submit (sender, rid, std::move (parts), resume_leave->task ()));
                    fw::detail::observe_task_completion (
                      *notification, [notification] (const auto &result) {
                          EXPECT_TRUE (result && result.value () == zlink::submit_result_t::ok);
                      });
                    leave_pending->complete (fw::result_t<void>::success ());
                    return fw::task_t<zlink::submit_result_t> (
                      fw::result_t<zlink::submit_result_t>::success (zlink::submit_result_t::ok));
                };
          })
          .get ();
    }

    auto &first_client = first_services.get_required<fw::actor_client_t> ();
    auto &second_client = second_services.get_required<fw::actor_client_t> ();
    ASSERT_TRUE (move_to (first_client, *evidence, current_spot, 1));
    {
        std::lock_guard lock (evidence->mutex);
        ASSERT_EQ (evidence->completions.size (), 1u);
        EXPECT_EQ (std::ranges::count (evidence->factory_nodes, first_rid), 1);
        const auto *outbound = std::get_if<fw::actor_join_accepted_t> (&evidence->completions[0]);
        ASSERT_NE (outbound, nullptr);
        ASSERT_EQ (outbound->actor.node_rid ().value (), second_rid);
    }
    bool source_slot_held = false;
    scope_exit_t finish_previous ([&] {
        if (source_slot_held)
            EXPECT_TRUE (coordinator->finish_move_replay (key).completed);
        release_leave.run ();
    });
    if (hold_source_slot) {
        const auto drained = coordinator->wait_for_source_completion (key).result_for (wait_budget);
        ASSERT_TRUE (drained && *drained);
        ASSERT_EQ (first_spots.resolve_actor_type (actor_id), actor_type);
        // Keep the prior source slot occupied independently of wire notification timing.
        ASSERT_TRUE (coordinator->try_begin_source_remote (key, "previous-source"));
        source_slot_held = true;
    } else {
        const auto sent = leave_pending->task ().result_for (wait_budget);
        ASSERT_TRUE (sent && *sent);
        const auto source_retired =
          coordinator
            ->wait_for_source_completion (
              key,
              [state] {
                  return state->lane.run_task ([state] {
                      const auto found = std::ranges::find_if (
                        state->pending_remote_source_cleanups, [&] (const auto &entry) {
                            return entry.source_actor.actor_id ().value () == actor_id;
                        });
                      return found == state->pending_remote_source_cleanups.end ()
                               ? std::shared_ptr<fw::detail::lane_completion_waiter_t>{}
                               : found->close_completion;
                  });
              })
            .result_for (wait_budget);
        ASSERT_TRUE (source_retired && *source_retired);
        const auto previous_membership_retained =
          state->lane
            .run ([&] {
                return !state->actor_instances.contains (key)
                       && std::ranges::any_of (
                         state->pending_remote_source_cleanups, [&] (const auto &entry) {
                             return entry.source_actor.actor_id ().value () == actor_id
                                    && !entry.leave_submitted && !entry.leave_completed;
                         });
            })
            .get ();
        ASSERT_TRUE (previous_membership_retained);
    }

    auto unresolved_diagnostics = std::make_shared<std::atomic_int> (0);
    auto unresolved_runtime_errors = std::make_shared<std::atomic_int> (0);
    auto unresolved_submissions = std::make_shared<std::atomic_int> (0);
    if (unresolved_previous_spot) {
        const auto flow_mode = trace_lookup_failure ? fw::message_flow_log_mode_t::errors
                                                    : fw::message_flow_log_mode_t::off;
        fw::detail::dispatch_options_access_t::set_live_mode (
          state->dispatch, std::make_shared<std::atomic<fw::message_flow_log_mode_t>> (flow_mode));
        fw::detail::dispatch_options_access_t::set_observer_for_tests (
          state->dispatch, [unresolved_diagnostics] (const fw::message_flow_event_t &event) {
              if (event.packet_name == "spot_actor_leave"
                  && event.detail_result == "source_spot_generation_unavailable"
                  && event.result == fw::message_flow_result_t::failed && event.exception)
                  ++*unresolved_diagnostics;
          });
        state->runtime_failures ()->bind_runtime_reporter (
          [unresolved_runtime_errors] (std::exception_ptr failure) {
              try {
                  std::rethrow_exception (failure);
              }
              catch (const fw::framework_exception_t &error) {
                  if (std::string_view (error.what ()).find ("previous Spot generation")
                      != std::string_view::npos)
                      ++*unresolved_runtime_errors;
              }
          });
        first_spots.bind_spot_location_resolver ({});
        first_spots.on_actor_leave_notification (
          [unresolved_submissions] (const zlink::routing_id_t &, std::vector<zlink::message_t>)
            -> fw::task_t<zlink::submit_result_t> {
              ++*unresolved_submissions;
              co_return zlink::submit_result_t::ok;
          });
    }
    const auto requested =
      second_client
        .send (fw::actor_id_t (actor_id), move_t{closing_target ? previous_spot : entry_target})
        .async ()
        .result ();
    ASSERT_TRUE (requested);
    const auto dispatched = wire->dispatched.task ().result_for (wait_budget);
    ASSERT_TRUE (dispatched && *dispatched);
    const auto replied = wire->replied.task ().result_for (wait_budget);
    EXPECT_TRUE (replied && *replied) << "no admission reply during previous source cleanup";
    EXPECT_GE (wire->replies.load (), 1);
    EXPECT_EQ (wire->approvals.load (), 1);
    const auto restoring = wire->restoring.task ().result_for (wait_budget);
    EXPECT_TRUE (restoring && *restoring) << "Restore boundary was not reached during cleanup";
    const auto target_id = closing_target ? std::make_optional (closing_target->spot_id ())
                                          : first_spots.resolve_entry_spot_id ();
    ASSERT_TRUE (target_id);
    const auto target = state->lane
                          .run ([&] {
                              return fw::detail::spot_context_access_t::state (
                                state->spot_contexts_by_id.at (std::string (*target_id)));
                          })
                          .get ();
    const auto probe =
      target->run_serial_task ("entry-return-probe", [] () -> fw::task_t<void> { co_return; })
        .result_for (wait_budget);
    ASSERT_TRUE (probe && *probe);
    if (restoring && *restoring) {
        if (hold_source_slot) {
            EXPECT_EQ (coordinator->phase (key), fw::detail::actor_move_phase_t::source_remote);
        }
        std::lock_guard lock (evidence->mutex);
        if (!hold_source_slot)
            EXPECT_EQ (evidence->entry_left, 0);
        if (hold_source_slot)
            EXPECT_EQ (std::ranges::count (evidence->factory_nodes, first_rid), 1)
              << "target Actor was materialized during previous source cleanup";
    }

    if (closing_target) {
        ASSERT_TRUE (restoring && *restoring);
        ASSERT_FALSE (wire->slot_acquired.task ().await_ready ());
        const auto closed = first_services.get_required<fw::spot_manager_t> ()
                              .close (*closing_target)
                              .result_for (wait_budget);
        ASSERT_TRUE (closed && *closed && closed->value ());
        EXPECT_EQ (coordinator->phase (key), fw::detail::actor_move_phase_t::source_remote);
    }
    if (hold_source_slot)
        finish_previous.run ();
    if (close_during_restore) {
        const auto slot = wire->slot_acquired.task ().result_for (wait_budget);
        ASSERT_TRUE (slot && *slot);
        EXPECT_FALSE (slot->value ()) << "Restore took the target slot after Close";
    }
    {
        std::unique_lock lock (evidence->mutex);
        ASSERT_TRUE (evidence->changed.wait_for (
          lock, wait_budget, [&] { return evidence->completions.size () >= 2; }));
        ASSERT_EQ (evidence->completions.size (), 2u);
        const auto &terminal = evidence->completions.back ();
        if (close_during_restore) {
            EXPECT_FALSE (std::holds_alternative<fw::actor_join_accepted_t> (terminal));
            const auto *failed = std::get_if<fw::actor_join_failed_t> (&terminal);
            EXPECT_NE (failed, nullptr);
            // Close has removed the target entry; membership §4.2 classifies an
            // absent or inactive target as Unavailable.
            if (failed)
                EXPECT_EQ (failed->error_kind, fw::framework_error_kind_t::unavailable);
            EXPECT_EQ (std::ranges::count (evidence->factory_nodes, first_rid), 1);
            EXPECT_EQ (evidence->entry_joined, 0);
            EXPECT_FALSE (coordinator->phase (key));
            return;
        }
        const auto *returned = std::get_if<fw::actor_join_accepted_t> (&terminal);
        const auto *failed = std::get_if<fw::actor_join_failed_t> (&terminal);
        ASSERT_NE (returned, nullptr)
          << (failed && failed->error_kind == fw::framework_error_kind_t::unavailable
                ? "remote Entry Join completed with Unavailable"
                : "remote Entry Join did not complete with Accepted");
        EXPECT_EQ (returned->actor.actor_id ().value (), actor_id);
        EXPECT_EQ (returned->actor.node_rid ().value (), first_rid);
        EXPECT_EQ (evidence->entry_joined, 1);
        EXPECT_EQ (std::ranges::count (evidence->factory_nodes, first_rid), 2);
    }
    if (!hold_source_slot) {
        std::lock_guard lock (evidence->mutex);
        EXPECT_EQ (evidence->entry_left, 0);
    }
    if (!hold_source_slot) {
        finish_previous.run ();
        std::unique_lock lock (evidence->mutex);
        ASSERT_TRUE (evidence->changed.wait_for (lock, wait_budget,
                                                 [&] { return evidence->entry_left == 1; }));
    }
    EXPECT_EQ (wire->replies.load (), 1);
    EXPECT_EQ (wire->approvals.load (), 1);
    EXPECT_TRUE (wire->prepare_seen.load ());
    if (unresolved_previous_spot) {
        acknowledge_delivery (std::chrono::steady_clock::now () + wait_budget);
        EXPECT_EQ (unresolved_diagnostics->load (), trace_lookup_failure ? 1 : 0);
        EXPECT_EQ (unresolved_runtime_errors->load (), 1);
        EXPECT_EQ (unresolved_submissions->load (), 0);
    }
    const auto location = first_services.get_required<fw::location_runtime_query_t> ()
                            .find_actor_location (fw::actor_id_t (actor_id))
                            .result ();
    ASSERT_TRUE (location && location.value ());
    EXPECT_EQ (location.value ()->node_rid.to_string (), first_rid);
}
} // namespace

TEST (RemoteEntryJoinReturn, ApprovesBeforePreviousSourceCleanupAndRestoresAfter)
{
    verify_entry_return (previous_source_t::held_slot);
}

TEST (RemoteEntryJoinReturn, RestoresBeforePriorMembershipLeaveDelivery)
{
    verify_entry_return (previous_source_t::outbound_leave);
}

TEST (RemoteEntryJoinReturn, CompletesJoinWhenPreviousSpotGenerationIsUnavailable)
{
    verify_entry_return (previous_source_t::unresolved_previous_spot);
}

TEST (RemoteEntryJoinReturn, ReportsPreviousSpotLookupFailureWithFlowTracingDisabled)
{
    verify_entry_return (previous_source_t::unresolved_previous_spot_without_flow);
}

TEST (RemoteEntryJoinReturn, RejectsWhenTargetClosesDuringRestoreWait)
{
    verify_entry_return (previous_source_t::close_during_restore);
}

} // namespace zlink::framework::test::actor_maintenance_join
