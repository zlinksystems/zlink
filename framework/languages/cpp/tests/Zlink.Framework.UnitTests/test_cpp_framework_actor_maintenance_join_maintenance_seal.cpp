/* SPDX-License-Identifier: Elastic-2.0 */

#include "../support/actor_maintenance_join_observations.hpp"
#include "../support/actor_maintenance_join_native_fixture.hpp"
#include "../support/actor_maintenance_join_suffix_fixture.hpp"
#include "../support/stateful_object_sync.hpp"
#include "../support/manual_internal_scheduler.hpp"
#include "../support/runtime_failure_fixture.hpp"
#include "../support/stateful_ingress_fixture.hpp"
#include "runtime/execution/serial_execution_queue.hpp"
#include "runtime/execution/serial_application_record.hpp"
#include "runtime/stateful/raw_stateful_dispatch.hpp"
#include "runtime/spots/spot_runtime.hpp"
#include "runtime/host/host_relocation_test_probe.hpp"
#include <gtest/gtest.h>
#include <algorithm>
#include <memory>
#include <optional>
#include <string>
#include <utility>
#include <vector>

namespace zlink::framework::test::actor_maintenance_join
{
using zlink::framework::test::begin_reserved_object;

TEST (ActorMaintenanceJoin, DestroyWaitsOnlyForMatchingInitialEntryReplay)
{
    fw::detail::actor_transfer_coordinator_t transfers;
    const std::string key = "player:created";
    ASSERT_TRUE (transfers.try_begin_local (key));
    EXPECT_TRUE (transfers.blocks_destroy_async (key, 7).result ().value ());
    transfers.mark_initial_entry_committed (key, 7).result ().value ();
    EXPECT_TRUE (transfers.blocks_destroy_async (key, 8).result ().value ());
    EXPECT_TRUE (transfers.blocks_dispatch_async (key).result ().value ());

    // Hold the replay boundary until destroy has registered its waiter.
    auto destroying = transfers.blocks_destroy_async (key, 7);
    EXPECT_FALSE (destroying.await_ready ());
    transfers.finish_move_replay (key);
    const auto released = destroying.result_for (wait_budget);
    ASSERT_TRUE (released && *released);
    EXPECT_FALSE (released->value ());

    ASSERT_TRUE (transfers.try_begin_local (key));
    EXPECT_TRUE (transfers.blocks_destroy_async (key, 7).result ().value ());
    transfers.cancel_move (key);
    ASSERT_TRUE (transfers.try_begin_local (key));
    transfers.mark_initial_entry_committed (key, 7).result ().value ();
    auto cancelled = transfers.blocks_destroy_async (key, 7);
    EXPECT_FALSE (cancelled.await_ready ());
    transfers.cancel_move (key);
    const auto unblocked = cancelled.result_for (wait_budget);
    ASSERT_TRUE (unblocked && *unblocked);
    EXPECT_FALSE (unblocked->value ());

    struct reset_t
    {
        ~reset_t () { fw::runtime::before_destroy_transfer_recheck = {}; }
    } reset;
    ASSERT_TRUE (transfers.try_begin_local (key));
    transfers.mark_initial_entry_committed (key, 7).result ().value ();
    auto superseded = transfers.blocks_destroy_async (key, 7);
    EXPECT_FALSE (superseded.await_ready ());
    fw::runtime::before_destroy_transfer_recheck = [&] {
        EXPECT_TRUE (transfers.try_begin_source_remote (key));
    };
    transfers.finish_move_replay (key);
    const auto rejected = superseded.result_for (wait_budget);
    ASSERT_TRUE (rejected && *rejected);
    EXPECT_TRUE (rejected->value ());
    EXPECT_TRUE (transfers.blocks_destroy_async (key, 7).result ().value ());
    transfers.cancel_move (key);
}

TEST (ActorMaintenanceJoin, MaintenanceSealPreservesLocalAndRemoteClaimErrorKinds)
{
    for (const bool remote : {false, true}) {
        SCOPED_TRACE (remote ? "remote" : "local");
        fw::detail::actor_transfer_coordinator_t transfers;
        const auto begin = [&] (const std::string &key) {
            return remote ? transfers.try_begin_source_remote (key)
                          : transfers.try_begin_local (key);
        };
        ASSERT_TRUE (begin ("existing"));
        const auto conflict = begin ("existing");
        EXPECT_FALSE (conflict);
        EXPECT_EQ (fw::framework_error_kind_t::unavailable, conflict.error_kind ());
        transfers.cancel_move ("existing");
        ASSERT_TRUE (transfers.try_seal_maintenance_inventory ().result ().value ());
        const auto sealed = begin ("late");
        EXPECT_FALSE (sealed);
        EXPECT_EQ (fw::framework_error_kind_t::unavailable, sealed.error_kind ());
        transfers.end_maintenance_inventory ().result ().value ();
        ASSERT_TRUE (transfers.try_reserve_source ("prior"));
        const auto reserved = transfers.try_reserve_source ("prior", "another");
        EXPECT_FALSE (reserved);
        EXPECT_EQ (fw::framework_error_kind_t::unavailable, reserved.error_kind ());
        auto waiting = transfers.try_seal_maintenance_inventory ();
        EXPECT_FALSE (waiting.await_ready ());
        EXPECT_TRUE (begin ("prior"));
        transfers.cancel_move ("prior");
        ASSERT_TRUE (waiting.result ().value ());
        transfers.end_maintenance_inventory ().result ().value ();
    }
}

TEST (NativeIntake, CoordinatorAdmissionReturnsNativeClaimWithoutLaneReentry)
{
    namespace rt = fw::runtime;
    namespace st = rt::stateful;
    native_intake_fixture_t fixture;
    auto &objects = fixture.host->objects ();
    const st::object_ref_t object{st::object_kind_t::actor,
                                  actor_id,
                                  1,
                                  1,
                                  mesh_name,
                                  zlink::routing_id_t::from (fixture.rid).to_string ()};
    const auto created = begin_reserved_object (objects, object, actor_type, {});
    ASSERT_EQ (st::stateful_error_t::none, created.error);
    ASSERT_EQ (st::stateful_error_t::none, objects.commit_create (created.attempt));
    st::raw_stateful_dispatch_t raw (objects, fixture.host->transport (), fixture.resolver);
    ASSERT_EQ (st::stateful_error_t::none,
               raw
                 .ingest_claimed (object,
                                  fw::test::publish_stateful_claim (
                                    fixture.host->transport (), object, fixture.actor_record (1)),
                                  fw::test::retained_ingress_snapshot (objects, object))
                 .result ()
                 .value ());
    auto [claim_error, delivery] = raw.try_claim (object);
    ASSERT_EQ (st::stateful_error_t::none, claim_error);
    ASSERT_TRUE (delivery);
    fw::test::manual_internal_scheduler_t worker;
    auto queue = std::make_shared<rt::serial_execution_queue_t> (worker);
    auto record = std::make_shared<rt::serial_application_record_t> ();
    record->transferred = [&] {
        EXPECT_EQ (st::stateful_error_t::none,
                   raw.transfer_application_claim (object, delivery->turn.sequence));
    };
    rt::serial_work_options_t options;
    options.application_record = record;
    EXPECT_NO_THROW ({
        const auto admitted = objects.actor_transfers ()->admit_dispatch_packet (
          "member:member", nullptr, true, {},
          [&] { return queue->try_post ("native-claim", [] {}, options); });
        EXPECT_EQ (std::optional<bool> (true), admitted.queue_submission);
    });
    // On the red input the callback threw before releasing the stateful claim.
    (void) objects.complete_claim (object, st::turn_domain_t::application);
    EXPECT_TRUE (queue->try_post ("after-native-claim", [] {}));
    worker.run_all ();
    queue->close ();
    worker.run_all ();
    queue->drain ();
    worker.retire ();
    fixture.host->close ();
}

TEST (NativeIntake, DeferredJoinUsesTheAcceptedActorTurn)
{
    namespace rt = fw::runtime;
    namespace st = rt::stateful;
    using error_t = st::stateful_error_t;
    for (const bool run_during_transfer : {false, true}) {
        SCOPED_TRACE (run_during_transfer);
        native_intake_fixture_t fixture;
        auto &objects = fixture.host->objects ();
        const auto node = zlink::routing_id_t::from (fixture.rid).to_string ();
        const st::object_ref_t object{st::object_kind_t::actor, actor_id, 1, 1, mesh_name, node};
        const st::object_ref_t target{
          st::object_kind_t::user_spot, maintenance_spot, 1, 1, mesh_name, node};
        const auto actor = begin_reserved_object (objects, object, actor_type, {});
        ASSERT_EQ (error_t::none, actor.error);
        ASSERT_EQ (error_t::none, objects.commit_create (actor.attempt));
        const auto spot = begin_reserved_object (objects, target, "framework.spot", {});
        ASSERT_EQ (error_t::none, spot.error);
        ASSERT_EQ (error_t::none, objects.commit_create (spot.attempt));
        st::raw_stateful_dispatch_t raw (objects, fixture.host->transport (), fixture.resolver);
        auto slot = fw::test::publish_stateful_claim (fixture.host->transport (), object,
                                                      fixture.actor_record (1));
        ASSERT_EQ (error_t::none,
                   raw
                     .ingest_claimed (object, std::move (slot),
                                      fw::test::retained_ingress_snapshot (objects, object))
                     .result ()
                     .value ());
        auto [error, delivery] = raw.try_claim (object);
        ASSERT_EQ (error_t::none, error);
        ASSERT_TRUE (delivery);
        const auto move = [&] {
            return objects.begin_membership_move_async (object, target).result ().value ();
        };
        ASSERT_EQ (error_t::conflict, move ().first);

        fw::test::manual_internal_scheduler_t worker;
        auto queue = std::make_shared<rt::serial_execution_queue_t> (worker);
        auto record = std::make_shared<rt::serial_application_record_t> ();
        int transfers = 0, handlers = 0, joins = 0;
        record->transferred = [&] {
            if (run_during_transfer)
                worker.run_all ();
            EXPECT_EQ (handlers, 0);
            EXPECT_EQ (error_t::none,
                       raw.transfer_application_claim (object, delivery->turn.sequence));
            ++transfers;
        };
        rt::serial_prefix_work_t item;
        item.name = "actor-native";
        item.options.application_record = record;
        item.work = [&] (auto complete) {
            ++handlers;
            EXPECT_EQ (transfers, 1);
            auto turn = fw::detail::capture_current_serial_turn ();
            EXPECT_TRUE (turn);
            if (turn)
                EXPECT_TRUE (turn->defer (
                  [&] {
                      ++joins;
                      const auto [status, token] = move ();
                      EXPECT_EQ (error_t::none, status);
                      if (status == error_t::none)
                          objects.abort_membership_move_async (token).result ().value ();
                      return fw::task_t<void> (fw::result_t<void>::success ());
                  },
                  [] {}));
            complete ([] {});
        };
        auto pending = std::make_optional (std::move (item));
        auto accepted =
          queue->accept_application_ready ([&] { return std::exchange (pending, std::nullopt); });
        EXPECT_TRUE (accepted.result ().value ());
        worker.run_all ();
        EXPECT_EQ (transfers, 1);
        EXPECT_EQ (handlers, 1);
        EXPECT_EQ (joins, 1);
        EXPECT_EQ (error_t::none, raw.complete (*delivery, std::nullopt, record));
        queue->close ();
        worker.run_all ();
        queue->drain ();
        worker.retire ();
        fixture.host->close ();
    }
}

TEST (NativeIntake, ActorTurnAdmissionAcrossExecutionGates)
{
    namespace rt = fw::runtime;
    using queue_t = rt::serial_execution_queue_t;
    for (const bool shared : {false, true}) {
        SCOPED_TRACE (shared);
        fw::test::manual_internal_scheduler_t worker;
        auto queue = std::make_shared<queue_t> (worker);
        auto spot = std::make_shared<queue_t> (worker, rt::serial_execution_queue_options_t{},
                                               queue_t::error_handler_t{},
                                               rt::serial_lane_policy_t::spot_wide ());
        if (shared)
            queue->attach_spot_gate (spot);
        std::vector<int> order;
        auto record = std::make_shared<rt::serial_application_record_t> ();
        record->transferred = [&] {
            worker.run_all ();
            order.push_back (1);
        };
        rt::serial_work_options_t options;
        options.application_record = record;
        if (shared) {
            EXPECT_TRUE (queue->try_post ("actor", [&] { order.push_back (2); }, options));
        } else {
            EXPECT_TRUE (queue->try_post ("suffix", [&] { order.push_back (3); }));
            const auto accepted = queue->adopt_application_prefix ([&] {
                rt::serial_prefix_work_t prefix;
                prefix.name = "actor";
                prefix.options = options;
                prefix.work = [&] (auto complete) {
                    order.push_back (2);
                    complete ([] {});
                };
                return std::vector<rt::serial_prefix_work_t>{std::move (prefix)};
            });
            EXPECT_TRUE (accepted.result ().value ());
        }
        worker.run_all ();
        EXPECT_EQ (order, shared ? (std::vector<int>{1, 2}) : (std::vector<int>{1, 2, 3}));
        queue->close ();
        worker.run_all ();
        queue->drain ();
        spot->close ();
        worker.run_all ();
        spot->drain ();
        worker.retire ();
    }
}

TEST (NativeIntake, ActorTurnTransferAcrossQueues)
{
    namespace rt = fw::runtime;
    using queue_t = rt::serial_execution_queue_t;
    enum class destination_t
    {
        same,
        independent,
        shared
    };
    for (const auto destination :
         {destination_t::same, destination_t::independent, destination_t::shared}) {
        SCOPED_TRACE (static_cast<int> (destination));
        fw::test::manual_internal_scheduler_t worker;
        auto source = std::make_shared<queue_t> (worker);
        auto target =
          destination == destination_t::same ? source : std::make_shared<queue_t> (worker);
        auto spot = std::make_shared<queue_t> (worker, rt::serial_execution_queue_options_t{},
                                               queue_t::error_handler_t{},
                                               rt::serial_lane_policy_t::spot_wide ());
        if (destination == destination_t::shared)
            target->attach_spot_gate (spot);
        auto record = std::make_shared<rt::serial_application_record_t> ();
        int transfers = 0, handlers = 0;
        record->transferred = [&] {
            // Exercise both a queued drain and a head that has already requested a wake.
            if (source != target)
                worker.run_all ();
            auto suffix = source->take_application_suffix ().result ().value ();
            ASSERT_EQ (suffix.size (), 1u);
            ASSERT_EQ (suffix.front (), record);
            const auto accepted = target->adopt_application_prefix ([&] {
                rt::serial_prefix_work_t item;
                item.name = "actor";
                item.options.application_record = std::move (suffix.front ());
                item.work = [&] (auto complete) {
                    EXPECT_EQ (transfers, 1);
                    ++handlers;
                    complete ([] {});
                };
                return std::vector<rt::serial_prefix_work_t>{std::move (item)};
            });
            worker.run_all ();
            EXPECT_TRUE (accepted.result ().value ());
            EXPECT_EQ (handlers, 0);
            ++transfers;
        };
        rt::serial_work_options_t options;
        options.application_record = record;
        EXPECT_TRUE (source->try_post ("actor", [] { ADD_FAILURE (); }, options));
        worker.run_all ();
        EXPECT_EQ (transfers, 1);
        EXPECT_EQ (handlers, 1);
        EXPECT_EQ (source->pending_count (), 0u);
        EXPECT_EQ (target->pending_count (), 0u);
        target->cancel_pending ();
        if (source != target)
            source->cancel_pending ();
        worker.run_all ();
        spot->close ();
        worker.retire ();
    }
}

TEST (NativeIntake, ActorTurnTransferLifetime)
{
    namespace rt = fw::runtime;
    using queue_t = rt::serial_execution_queue_t;
    fw::test::manual_internal_scheduler_t worker;
    auto spot = std::make_shared<queue_t> (worker, rt::serial_execution_queue_options_t{},
                                           queue_t::error_handler_t{},
                                           rt::serial_lane_policy_t::spot_wide ());
    auto actor = std::make_shared<queue_t> (worker);
    actor->attach_spot_gate (spot);
    const std::weak_ptr<queue_t> owner = actor;
    bool released_before_wake = false;
    int handlers = 0, transfers = 0;
    rt::serial_work_options_t options;
    options.application_record = std::make_shared<rt::serial_application_record_t> ();
    options.application_record->transferred = [&] {
        worker.run_all ();
        actor->cancel_pending ();
        // This control runs between cancellation and the producer's wake.
        spot->notify_control ("actor-owner", [&] { released_before_wake = owner.expired (); });
        ++transfers;
    };
    EXPECT_TRUE (actor->try_post ("actor", [&] { ++handlers; }, options));
    actor.reset ();
    worker.run_all ();
    EXPECT_TRUE (released_before_wake);
    EXPECT_EQ (handlers, 0);
    EXPECT_EQ (transfers, 1);
    spot->close ();
    worker.retire ();
}

TEST (ActorMaintenanceJoin, MaintenanceSealRejectsClaimAfterPriorSourceCompletion)
{
    native_intake_fixture_t fixture;
    auto state =
      fw::test::runtime_failure_fixture<fw::detail::spot_node_builder_state_t> (mesh_name);
    fw::detail::spot_node_runtime_t (state).attach_native_node (fixture.host);
    const std::string key = "member:prior";
    ASSERT_TRUE (state->actor_transfer_coordinator->try_reserve_source (key));
    auto completion = state->actor_transfer_coordinator->wait_for_source_completion (key);
    EXPECT_FALSE (completion.await_ready ());
    state->actor_transfer_coordinator->cancel_move (key);
    ASSERT_TRUE (completion.result ());
    auto inventory = fixture.host->objects ().try_begin_maintenance_inventory ();
    ASSERT_TRUE (inventory.result ().value ());
    const auto late = state->actor_transfer_coordinator->try_reserve_source ("member:late");
    EXPECT_FALSE (late);
    EXPECT_EQ (fw::framework_error_kind_t::unavailable, late.error_kind ());
    state->actor_transfer_coordinator->cancel_move ("member:late");
    fixture.host->objects ().end_maintenance_inventory ().result ().value ();
    fixture.host->close ();
}

void claimed_join_native_admission (bool remote)
{
    namespace sf = fw::runtime::stateful;
    native_intake_fixture_t fixture;
    auto state =
      fw::test::runtime_failure_fixture<fw::detail::spot_node_builder_state_t> (mesh_name);
    fw::detail::spot_node_runtime_t (state).attach_native_node (fixture.host);
    auto &objects = fixture.host->objects ();
    objects.replace_placement_candidates (
      {{mesh_name, "intake-boundary", {actor_type}, 100, 16, 0, 4, 0}});
    const auto created = objects.begin_create (
      {sf::object_kind_t::actor, actor_id, actor_type, std::string (mesh_name), {}, false, false});
    ASSERT_EQ (sf::create_status_t::reserved, created.status);
    ASSERT_EQ (sf::stateful_error_t::none, objects.commit_create (created.attempt));
    const std::string key = "member:member";
    ASSERT_TRUE (state->actor_transfer_coordinator->try_reserve_source (key));
    if (remote)
        ASSERT_TRUE (state->actor_transfer_coordinator->try_begin_source_remote (key));
    else
        ASSERT_TRUE (state->actor_transfer_coordinator->try_begin_local (key));
    const auto spot = objects.begin_create ({sf::object_kind_t::user_spot,
                                             "local-target",
                                             actor_type,
                                             std::string (mesh_name),
                                             {},
                                             false,
                                             false});
    ASSERT_EQ (sf::create_status_t::reserved, spot.status);
    ASSERT_EQ (sf::stateful_error_t::none, objects.commit_create (spot.attempt));
    auto inventory = objects.try_begin_maintenance_inventory ();
    const sf::object_ref_t target{
      sf::object_kind_t::user_spot, "target", 1, 1, mesh_name, "remote"};
    const auto [error, token] =
      remote
        ? objects.begin_remote_membership_move_async (created.object, target).result ().value ()
        : objects.begin_membership_move_async (created.object, spot.object).result ().value ();
    EXPECT_EQ (sf::stateful_error_t::none, error);
    EXPECT_FALSE (inventory.await_ready ());
    const auto late = state->actor_transfer_coordinator->try_reserve_source ("member:late");
    EXPECT_FALSE (late);
    EXPECT_EQ (fw::framework_error_kind_t::unavailable, late.error_kind ());
    if (error == sf::stateful_error_t::none)
        objects.abort_membership_move_async (token).result ().value ();
    state->actor_transfer_coordinator->cancel_move (key);
    state->actor_transfer_coordinator->cancel_move ("member:late");
    ASSERT_TRUE (inventory.result ().value ());
    objects.end_maintenance_inventory ().result ().value ();
    fixture.host->close ();
}
TEST (ActorMaintenanceJoin, ClaimedJoinKeepsNativeAdmissionWhileMaintenanceSeals)
{
    claimed_join_native_admission (true);
}

TEST (ActorMaintenanceJoin, ClaimedLocalJoinKeepsNativeAdmissionWhileMaintenanceSeals)
{
    claimed_join_native_admission (false);
}

TEST (ActorMaintenanceJoin, ObjectSealCapturesChangesAfterJoinSealAndRejectsLaterChanges)
{
    namespace st = fw::runtime::stateful;
    st::stateful_object_runtime_t objects;
    objects.replace_placement_candidates (
      {{mesh_name, first_rid, {actor_type}, 100, 16, 0, 16, 0}});
    const auto create = [&] (st::object_kind_t kind, const std::string &key) {
        return objects.begin_create (
          {kind, key, actor_type, std::string (mesh_name), {}, false, false});
    };
    const auto old = create (st::object_kind_t::actor, "old");
    ASSERT_EQ (st::create_status_t::reserved, old.status);
    ASSERT_EQ (st::stateful_error_t::none, objects.commit_create (old.attempt));
    const auto spot = create (st::object_kind_t::user_spot, "old-spot");
    ASSERT_EQ (st::create_status_t::reserved, spot.status);
    ASSERT_EQ (st::stateful_error_t::none, objects.commit_create (spot.attempt));
    auto transfers = objects.actor_transfers ();
    ASSERT_TRUE (transfers->try_reserve_source ("prior"));
    auto inventory = objects.try_begin_maintenance_inventory ();
    ASSERT_FALSE (inventory.await_ready ());
    EXPECT_FALSE (transfers->try_reserve_source ("late"));
    // Only Join claims are sealed while the preceding source finishes.
    EXPECT_EQ (st::stateful_error_t::none, objects.destroy_actor (old.object));
    EXPECT_EQ (st::stateful_error_t::none, objects.close_spot (spot.object).first);
    const auto added = create (st::object_kind_t::actor, "added");
    const auto added_commit = objects.commit_create (added.attempt);
    const st::object_ref_t reserved{
      st::object_kind_t::user_spot, "reserved", 1, 1, mesh_name, first_rid};
    const auto reserved_create = begin_reserved_object (objects, reserved, actor_type, {});
    const auto reserved_commit = objects.commit_create (reserved_create.attempt);
    transfers->cancel_move ("prior");
    const auto snapshot = inventory.result ().value ();
    ASSERT_EQ (st::create_status_t::reserved, added.status);
    ASSERT_EQ (st::stateful_error_t::none, added_commit);
    ASSERT_EQ (st::stateful_error_t::none, reserved_create.error);
    ASSERT_EQ (st::stateful_error_t::none, reserved_commit);
    ASSERT_TRUE (snapshot);
    ASSERT_EQ (2u, snapshot->size ());
    EXPECT_TRUE (std::any_of (snapshot->begin (), snapshot->end (),
                              [&] (const auto &entry) { return entry.owner == added.object; }));
    EXPECT_TRUE (std::any_of (snapshot->begin (), snapshot->end (),
                              [&] (const auto &entry) { return entry.owner == reserved; }));
    EXPECT_EQ (st::stateful_error_t::moving, create (st::object_kind_t::actor, "after").error);
    auto late_reserved = reserved;
    late_reserved.key = "after-reserved";
    EXPECT_EQ (st::stateful_error_t::moving,
               begin_reserved_object (objects, late_reserved, actor_type, {}).error);
    EXPECT_EQ (st::stateful_error_t::moving, objects.destroy_actor (added.object));
    EXPECT_EQ (st::stateful_error_t::moving, objects.close_spot (reserved).first);
    objects.end_maintenance_inventory ().result ().value ();
    EXPECT_TRUE (transfers->try_begin_local ("released"));
    transfers->cancel_move ("released");
    EXPECT_EQ (st::stateful_error_t::none, objects.destroy_actor (added.object));
    EXPECT_EQ (st::stateful_error_t::none, objects.close_spot (reserved).first);
}

TEST (ActorMaintenanceJoin, LocalNextJoinPreservesClaimedNativeSuffixBeforePrivateAdmission)
{
    next_join_suffix (false, false, false, false, true);
}
TEST (ActorMaintenanceJoin, RemoteNextJoinPreservesClaimedNativeSuffixBeforePrivateAdmission)
{
    next_join_suffix (true, false, false, false, true);
}
} // namespace zlink::framework::test::actor_maintenance_join
