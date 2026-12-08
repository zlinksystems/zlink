/* SPDX-License-Identifier: Elastic-2.0 */

#include "../support/actor_maintenance_join_host_access.hpp"
#include "../support/actor_maintenance_join_host_fixture.hpp"
#include "../support/actor_maintenance_join_packets.hpp"
#include "../support/actor_transfer_coordinator_test_access.hpp"
#include "../support/scope_exit.hpp"
#include "runtime/locations/in_memory_store_providers.hpp"
#include "runtime/mesh/mesh_node_runtime.hpp"
#include "runtime/spots/spot_runtime.hpp"
#include <gtest/gtest.h>
#include <chrono>
#include <optional>
#include <variant>

namespace zlink::framework::test::actor_maintenance_join
{
namespace
{
using host_access_t = fw::runtime::host::public_host_runtime_test_access_t;
using join_prepare_stage_t = host_access_t::join_prepare_stage_t;

using clock_t = std::chrono::steady_clock;

enum class expiry_case_t
{
    swept_before_prepare,
    swept_after_takeover,
    swept_while_prepare_queued,
    prepare_at_expiry_before_sweep,
    source_deadline_during_assembly
};

void exercise_preparation_expiry (expiry_case_t scenario)
{
    const bool sweep_first = scenario == expiry_case_t::swept_before_prepare;
    const bool queued = scenario == expiry_case_t::swept_while_prepare_queued;
    const bool late = scenario == expiry_case_t::prepare_at_expiry_before_sweep;
    const bool source_deadline = scenario == expiry_case_t::source_deadline_during_assembly;
    auto evidence = std::make_shared<observations_t> ();
    if (!sweep_first)
        evidence->join_timeout = 60s;
    auto store = std::make_shared<fw::runtime::in_memory_location_store_t> ();
    auto relocations = std::make_shared<fw::runtime::in_memory_relocation_store_t> ();
    auto capture = evidence->actor_capture = std::make_shared<actor_relocation_gate_t> ();
    auto restore = evidence->actor_restore = std::make_shared<actor_relocation_gate_t> ();
    auto prepare_paused = std::make_shared<fw::task_completion_source_t<clock_t::time_point>> ();
    using prepare_verdict_t = std::optional<fw::result_t<void>>;
    auto prepare_verdict =
      late ? std::make_shared<fw::task_completion_source_t<prepare_verdict_t>> () : nullptr;
    auto release_prepare = std::make_shared<fw::task_completion_source_t<void>> ();
    host_t source, target;
    release_callbacks_t release{*evidence};
    configure (source, evidence, first_rid, store, relocations);
    source.start ();
    ASSERT_TRUE (ready (source));
    auto source_services = source.app.advanced ().services ().build_provider ();
    ASSERT_TRUE (source_services.get_required<fw::actor_manager_t> ()
                   .get_or_create (fw::actor_id_t (actor_id), actor_type)
                   .timeout (wait_budget)
                   .async ()
                   .result ());

    configure (target, evidence, second_rid, store, relocations);
    target.start ();
    ASSERT_TRUE (ready (target));
    auto target_services = target.app.advanced ().services ().build_provider ();
    ASSERT_TRUE (
      peer_ready (source_services.get_required<fw::route_mesh_runtime_t> (), second_rid));
    ASSERT_TRUE (set_published_placement_weight (source_services, 0, &target_services));
    ASSERT_TRUE (target_services.get_required<fw::spot_manager_t> ()
                   .get_or_create (fw::spot_id_t (current_spot), room_type)
                   .timeout (wait_budget)
                   .async ()
                   .result ());

    const auto target_state =
      fw::detail::mesh_node_runtime_t::registrations (target.app.advanced ().zlink ())
        .front ()
        ->spot_state;
    fw::detail::spot_node_runtime_t target_spots (target_state);
    scope_exit_t release_capture (
      [&] { capture->release.complete (fw::result_t<void>::success ()); });
    scope_exit_t resume_prepare (
      [&] { release_prepare->complete (fw::result_t<void>::success ()); });
    std::optional<fw::task_t<void>> assembly_terminal;
    if (!sweep_first) {
        const auto native = target_spots.native_node ();
        ASSERT_TRUE (native);
        host_access_t::observe_actor_join_prepare (
          *native, actor_id, queued || late ? join_prepare_stage_t::received
                                            : join_prepare_stage_t::accepted,
          [prepare_paused, release_prepare] (clock_t::time_point received_at) {
              // PREPARE keeps the batch claim until validation returns. Suspend
              // the callback so State stays queued while other lanes can run.
              prepare_paused->complete (fw::result_t<clock_t::time_point>::success (received_at));
              return release_prepare->task ();
          },
          prepare_verdict);
        if (source_deadline)
            assembly_terminal.emplace (
              host_access_t::expire_actor_join_source_deadline_during_assembly (*native, actor_id));
        restore->release.complete (fw::result_t<void>::success ());
    }
    auto &client = source_services.get_required<fw::actor_client_t> ();
    ASSERT_TRUE (client.send (fw::actor_id_t (actor_id), move_t{current_spot}).async ().result ());
    const auto captured = capture->entered.task ().result_for (wait_budget);
    ASSERT_TRUE (captured && *captured);
    auto &coordinator = *target_state->actor_transfer_coordinator;
    ASSERT_EQ (coordinator.pending_count (), 1u);
    const auto expiry = coordinator.next_activity ();
    ASSERT_TRUE (expiry);
    if (sweep_first) {
        EXPECT_EQ (target_spots.cleanup_expired_actor_admissions_at (*expiry), 1u);
        EXPECT_EQ (coordinator.pending_count (), 0u);
        release_capture.run ();
    } else {
        release_capture.run ();
        const auto paused = prepare_paused->task ().result_for (wait_budget);
        ASSERT_TRUE (paused && *paused);
        const auto received_at = paused->value ();
        EXPECT_LT (received_at, *expiry);
        EXPECT_EQ (restore->calls.load (), 0);

        if (!late && !source_deadline)
            EXPECT_EQ (target_spots.cleanup_expired_actor_admissions_at (*expiry), 0u);
        if (queued || late) {
            // Place expiry one tick after receipt for the queued case, and
            // exactly at receipt for the late case. Both validate after expiry.
            const auto boundary = received_at + clock_t::duration{queued ? 1 : 0};
            ASSERT_LE (boundary, clock_t::now ());
            using access_t = fw::detail::actor_transfer_coordinator_test_access_t;
            ASSERT_TRUE (access_t::set_only_preparation_deadline (coordinator, boundary));
            ASSERT_EQ (coordinator.pending_count (), 1u);
        }
        resume_prepare.run ();
    }

    if (prepare_verdict) {
        const auto verdict = prepare_verdict->task ().result_for (wait_budget);
        ASSERT_TRUE (verdict && *verdict && verdict->value ());
        ASSERT_FALSE (*verdict->value ());
        EXPECT_EQ (verdict->value ()->error_kind (), fw::framework_error_kind_t::unavailable);
    }

    if (assembly_terminal) {
        const auto terminal = assembly_terminal->result_for (wait_budget);
        ASSERT_TRUE (terminal);
        ASSERT_FALSE (*terminal);
        EXPECT_EQ (terminal->error_kind (), fw::framework_error_kind_t::deadline_exceeded);
    }

    std::unique_lock lock (evidence->mutex);
    ASSERT_TRUE (evidence->changed.wait_for (lock, wait_budget,
                                             [&] { return !evidence->completions.empty (); }));
    ASSERT_EQ (evidence->completions.size (), 1u);
    if (!sweep_first && !late && !source_deadline) {
        EXPECT_TRUE (std::holds_alternative<fw::actor_join_accepted_t> (
          evidence->completions.front ()));
        EXPECT_EQ (evidence->completion_owners.front (), second_rid);
        EXPECT_EQ (restore->calls.load (), 1);
        return;
    }
    EXPECT_EQ (restore->calls.load (), 0);
    const auto *failure = std::get_if<fw::actor_join_failed_t> (&evidence->completions.front ());
    ASSERT_NE (failure, nullptr);
    EXPECT_EQ (failure->error_kind, source_deadline ? fw::framework_error_kind_t::deadline_exceeded
                                                   : fw::framework_error_kind_t::unavailable);
    EXPECT_EQ (evidence->completion_owners.front (), first_rid);
}
} // namespace

TEST (ActorJoinPrepareExpiry, SourceJoinFailsUnavailableAfterTargetPreparationExpires)
{
    exercise_preparation_expiry (expiry_case_t::swept_before_prepare);
}

TEST (ActorJoinPrepareExpiry, RestoreReceivedBeforeExpiryRetainsPreparationThroughAssembly)
{
    exercise_preparation_expiry (expiry_case_t::swept_after_takeover);
}

TEST (ActorJoinPrepareExpiry, RestoreQueuedBeforeExpiryRetainsPreparationUntilAcceptance)
{
    exercise_preparation_expiry (expiry_case_t::swept_while_prepare_queued);
}

TEST (ActorJoinPrepareExpiry, RestoreAtPreparationExpiryFailsUnavailableBeforeSweep)
{
    exercise_preparation_expiry (expiry_case_t::prepare_at_expiry_before_sweep);
}

TEST (ActorJoinPrepareExpiry, AcceptedRestoreAssemblyFailsWhenSourceDeadlineExpires)
{
    exercise_preparation_expiry (expiry_case_t::source_deadline_during_assembly);
}
} // namespace zlink::framework::test::actor_maintenance_join
