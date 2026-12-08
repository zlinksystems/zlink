/* SPDX-License-Identifier: Elastic-2.0 */

#include "../support/actor_maintenance_join_host_access.hpp"
#include "../support/actor_maintenance_join_host_fixture.hpp"
#include "../support/actor_maintenance_join_packets.hpp"
#include "../support/scope_exit.hpp"
#include "runtime/locations/in_memory_store_providers.hpp"
#include "runtime/mesh/mesh_node_runtime.hpp"
#include "runtime/spots/spot_runtime.hpp"
#include <gtest/gtest.h>
#include <chrono>
#include <future>
#include <optional>
#include <variant>

namespace zlink::framework::test::actor_maintenance_join
{
namespace
{
using host_access_t = fw::runtime::host::public_host_runtime_test_access_t;
using join_prepare_stage_t = host_access_t::join_prepare_stage_t;

void exercise_preparation_expiry (std::optional<join_prepare_stage_t> prepare_stage)
{
    const bool restore_arrives_first = prepare_stage.has_value ();
    auto evidence = std::make_shared<observations_t> ();
    if (restore_arrives_first)
        evidence->join_timeout = 60s;
    auto store = std::make_shared<fw::runtime::in_memory_location_store_t> ();
    auto relocations = std::make_shared<fw::runtime::in_memory_relocation_store_t> ();
    auto capture = evidence->actor_capture = std::make_shared<actor_relocation_gate_t> ();
    auto restore = evidence->actor_restore = std::make_shared<actor_relocation_gate_t> ();
    auto prepare_received = std::make_shared<fw::task_completion_source_t<void>> ();
    std::promise<void> release_first_chunk;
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
    scope_exit_t release_chunk (
      [&] { release_first_chunk.set_value (); });
    if (restore_arrives_first) {
        const auto native = target_spots.native_node ();
        ASSERT_TRUE (native);
        host_access_t::observe_actor_join_prepare (
          *native, actor_id, *prepare_stage,
          [prepare_received, resume = release_first_chunk.get_future ().share ()] {
              // The target control batch cannot handle the first State chunk
              // until the PREPARE receiver returns.
              prepare_received->complete (fw::result_t<void>::success ());
              resume.wait ();
          });
        restore->release.complete (fw::result_t<void>::success ());
    }
    auto &client = source_services.get_required<fw::actor_client_t> ();
    ASSERT_TRUE (client.send (fw::actor_id_t (actor_id), move_t{current_spot}).async ().result ());
    const auto captured = capture->entered.task ().result_for (wait_budget);
    ASSERT_TRUE (captured && *captured);
    ASSERT_EQ (target_state->actor_transfer_coordinator->pending_count (), 1u);
    const auto expiry = target_state->actor_transfer_coordinator->next_activity ();
    ASSERT_TRUE (expiry);
    if (restore_arrives_first) {
        release_capture.run ();
        const auto received = prepare_received->task ().result_for (wait_budget);
        ASSERT_TRUE (received && *received);
        EXPECT_EQ (restore->calls.load (), 0);
        EXPECT_EQ (target_spots.cleanup_expired_actor_admissions_at (*expiry), 0u);
        release_chunk.run ();
    } else {
        EXPECT_EQ (target_spots.cleanup_expired_actor_admissions_at (*expiry), 1u);
        EXPECT_EQ (target_state->actor_transfer_coordinator->pending_count (), 0u);
        release_capture.run ();
    }

    std::unique_lock lock (evidence->mutex);
    ASSERT_TRUE (evidence->changed.wait_for (lock, wait_budget,
                                             [&] { return !evidence->completions.empty (); }));
    ASSERT_EQ (evidence->completions.size (), 1u);
    if (restore_arrives_first) {
        EXPECT_TRUE (std::holds_alternative<fw::actor_join_accepted_t> (
          evidence->completions.front ()));
        EXPECT_EQ (evidence->completion_owners.front (), second_rid);
        EXPECT_EQ (restore->calls.load (), 1);
        return;
    }
    EXPECT_EQ (restore->calls.load (), 0);
    const auto *failure = std::get_if<fw::actor_join_failed_t> (&evidence->completions.front ());
    ASSERT_NE (failure, nullptr);
    EXPECT_EQ (failure->error_kind, fw::framework_error_kind_t::unavailable);
    EXPECT_EQ (evidence->completion_owners.front (), first_rid);
}
} // namespace

TEST (ActorJoinPrepareExpiry, SourceJoinFailsUnavailableAfterTargetPreparationExpires)
{
    exercise_preparation_expiry (std::nullopt);
}

TEST (ActorJoinPrepareExpiry, RestoreReceivedBeforeExpiryRetainsPreparationThroughAssembly)
{
    exercise_preparation_expiry (join_prepare_stage_t::accepted);
}
TEST (ActorJoinPrepareExpiry, RestoreQueuedBeforeExpiryRetainsPreparationUntilAcceptance)
{
    exercise_preparation_expiry (join_prepare_stage_t::received);
}
} // namespace zlink::framework::test::actor_maintenance_join
