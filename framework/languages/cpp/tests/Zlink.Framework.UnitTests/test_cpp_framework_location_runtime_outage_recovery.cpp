/* SPDX-License-Identifier: Elastic-2.0 */
#include "../support/runtime_failure_fixture.hpp"
#include "../support/location_runtime_test_access.hpp"
#include "../support/location_reclaim_clock.hpp"

#include "../support/runtime_metric_contract.hpp"
#include "../support/manual_deadlines.hpp"
#include "../support/allocation_counter.hpp"
#include "../support/manual_internal_scheduler.hpp"
#include "../support/spot_authority_fixture.hpp"
#include "../support/stateful_object_lane_test_access.hpp"

#include "runtime/diagnostics/monitoring_runtime.hpp"
#include "runtime/locations/authority_aggregate_relocation.hpp"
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
#include <gtest/gtest-spi.h>

namespace zlink::framework::runtime
{
namespace
{
TEST (StoreOutageObservation, AuthorityKeyLookupRejectsUnknownKey)
{
    const std::array keys{actor_authority_key ("early").value, actor_authority_key ("late").value,
                          spot_authority_key ("registered-spot").value};
    for (std::size_t i = 0; i < keys.size (); ++i)
        EXPECT_EQ (1u << i, outage_authority_bit (keys[i], keys));
    EXPECT_NONFATAL_FAILURE (outage_authority_bit ("unexpected-key", keys),
                             "CAS submission: unknown authority key \"unexpected-key\"");
}

TEST (StoreOutageObservation, OperationWaitReportsFirstPendingQueueForEachLoss)
{
    using operation_t = serial_execution_queue_t::execution_operation_t;
    using status_t = serial_execution_queue_t::execution_status_t;
    for (const auto loss : {-34, -42}) {
        test::manual_internal_scheduler_t scheduler;
        auto queue = std::make_shared<serial_execution_queue_t> (scheduler);
        queue->cancel_pending (status_t::ownership_lost);
        scheduler.run_all ();
        task_completion_source_t<operation_t> pending;
        const auto completed = result_t<operation_t>::success ({status_t::allowed, {}});
        std::vector<outage_operation_t> operations;
        operations.push_back ({"early Actor", queue, task_t<operation_t> (completed)});
        operations.push_back ({"late Actor", queue, pending.task ()});
        operations.push_back ({"Spot", queue, pending.task ()});
        const char *stage = loss == -42 ? "renew recovery operation" : "recovery operation";
        const auto result = wait_outage_operations (operations, loss, stage, 0ms);
        EXPECT_FALSE (result);
        const std::string message = result.message ();
        EXPECT_NE (std::string::npos, message.find (std::string (stage) + ": late Actor"));
        EXPECT_NE (std::string::npos, message.find ("execution_status=ownership_lost"));
        EXPECT_NE (std::string::npos, message.find ("loss=" + std::to_string (loss)));
        pending.complete (completed);
        EXPECT_TRUE (wait_outage_operations (operations, loss, stage, 0ms));
    }
}

TEST_P (StoreOutageRetention, NewClaimRecoveryPreservesAfterPublishAndCasPerActor)
{
    registered_owner (false, true, -13);
}
TEST_P (StoreOutageRetention, NewClaimRecoveryPreservesAfterPublishAndCasSpotWide)
{
    registered_owner (true, true, -13);
}

TEST_P (StoreOutageRetention, NewClaimPublicationRejectsAllPerActor)
{
    registered_owner (false, true, -31);
}

TEST_P (StoreOutageRetention, NewClaimPublicationRejectsAllSpotWide)
{
    registered_owner (true, true, -31);
}

TEST_P (StoreOutageRetention, NewClaimCasRejectsOnlyItsObjectPerActor)
{
    registered_owner (false, true, -32);
}

TEST_P (StoreOutageRetention, NewClaimCasRejectsOnlyItsObjectSpotWide)
{
    registered_owner (true, true, -32);
}

TEST_P (StoreOutageRetention, NewClaimCasDeadlineEqualsCutoffSubmitsPerActor)
{
    registered_owner (false, true, -33);
}

TEST_P (StoreOutageRetention, NewClaimCasDeadlineEqualsCutoffSubmitsSpotWide)
{
    registered_owner (true, true, -33);
}

TEST_P (StoreOutageRetention, NewClaimCasDeadlineExceedsCutoffDoesNotSubmitPerActor)
{
    registered_owner (false, true, -34);
}

TEST_P (StoreOutageRetention, NewClaimCasDeadlineExceedsCutoffDoesNotSubmitSpotWide)
{
    registered_owner (true, true, -34);
}

TEST_P (StoreOutageRetention, NewClaimConfirmationBeforeCutoffPerActor)
{
    registered_owner (false, true, -35);
}

TEST_P (StoreOutageRetention, NewClaimConfirmationBeforeCutoffSpotWide)
{
    registered_owner (true, true, -35);
}

TEST_P (StoreOutageRetention, NewClaimConfirmationAtCutoffPerActor)
{
    registered_owner (false, true, -36);
}

TEST_P (StoreOutageRetention, NewClaimConfirmationAtCutoffSpotWide)
{
    registered_owner (true, true, -36);
}

TEST_P (StoreOutageRetention, NewClaimConfirmationAfterCutoffPerActor)
{
    registered_owner (false, true, -37);
}

TEST_P (StoreOutageRetention, NewClaimConfirmationAfterCutoffSpotWide)
{
    registered_owner (true, true, -37);
}

TEST_P (StoreOutageRetention, NewClaimStopDoesNotSubmitCasPerActor)
{
    registered_owner (false, true, -38);
}

TEST_P (StoreOutageRetention, NewClaimStopDoesNotSubmitCasSpotWide)
{
    registered_owner (true, true, -38);
}

TEST_P (StoreOutageRetention, NewClaimUnconfirmedPublicationDoesNotResumePerActor)
{
    registered_owner (false, true, -39);
}

TEST_P (StoreOutageRetention, NewClaimUnconfirmedPublicationDoesNotResumeSpotWide)
{
    registered_owner (true, true, -39);
}

TEST_P (StoreOutageRetention, NewClaimCasConfirmationWaitsForPublishPerActor)
{
    registered_owner (false, true, -40);
}

TEST_P (StoreOutageRetention, NewClaimCasConfirmationWaitsForPublishSpotWide)
{
    registered_owner (true, true, -40);
}

TEST_P (StoreOutageRetention, NewClaimPublishRejectsWhileCasPendingPerActor)
{
    registered_owner (false, true, -41);
}

TEST_P (StoreOutageRetention, NewClaimPublishRejectsWhileCasPendingSpotWide)
{
    registered_owner (true, true, -41);
}

TEST_P (StoreOutageRetention, NewClaimCasFailureRetriesOnRenewPerActor)
{
    registered_owner (false, true, -42);
}

TEST_P (StoreOutageRetention, NewClaimCasFailureRetriesOnRenewSpotWide)
{
    registered_owner (true, true, -42);
}

TEST_P (StoreOutageRetention, NewClaimCasTimeoutRemainsFailedPerActor)
{
    registered_owner (false, true, -43);
}

TEST_P (StoreOutageRetention, NewClaimCasResponseBeforeTimeoutResumesPerActor)
{
    registered_owner (false, true, -40);
}

TEST_P (StoreOutageRetention, NewClaimCasTimeoutRemainsFailedSpotWide)
{
    registered_owner (true, true, -43);
}

TEST_P (StoreOutageRetention, NewClaimSuccessfulCasUpdatesPreservedFencePerActor)
{
    registered_owner (false, true, -44);
}

TEST_P (StoreOutageRetention, NewClaimSuccessfulCasUpdatesPreservedFenceSpotWide)
{
    registered_owner (true, true, -44);
}

TEST_P (StoreOutageRetention, NewClaimRenewDoesNotWaitForCasPerActor)
{
    registered_owner (false, true, -45);
}

TEST_P (StoreOutageRetention, NewClaimRenewDoesNotWaitForCasSpotWide)
{
    registered_owner (true, true, -45);
}

TEST_P (StoreOutageRetention, NewClaimConcurrentConfirmationsPerActor)
{
    registered_owner (false, true, -46);
}

TEST_P (StoreOutageRetention, NewClaimConcurrentConfirmationsSpotWide)
{
    registered_owner (true, true, -46);
}

TEST_P (StoreOutageRetention, NewClaimCombinesIndependentOwnersPerActor)
{
    registered_owner (false, true, -47);
}

TEST_P (StoreOutageRetention, NewClaimCombinesIndependentOwnersSpotWide)
{
    registered_owner (true, true, -47);
}

TEST_P (StoreOutageRetention, NewClaimHostSubmitsDescriptorsBeforeCasPerActor)
{
    registered_owner (false, true, -48);
}

TEST_P (StoreOutageRetention, NewClaimHostSubmitsDescriptorsBeforeCasSpotWide)
{
    registered_owner (true, true, -48);
}

TEST_P (StoreOutageRetention, NewClaimHostRejectionIsTerminalPerActor)
{
    registered_owner (false, true, -49);
}

TEST_P (StoreOutageRetention, NewClaimHostRejectionIsTerminalSpotWide)
{
    registered_owner (true, true, -49);
}

TEST_P (StoreOutageRetention, NewClaimSpotCasRejectionDiscardsLocalMembersPerActor)
{
    registered_owner (false, true, -50);
}

TEST_P (StoreOutageRetention, NewClaimSpotCasRejectionDiscardsLocalMembersSpotWide)
{
    registered_owner (true, true, -50);
}

TEST_P (StoreOutageRetention, NewClaimCasConfirmationBeforeCutoffPerActor)
{
    registered_owner (false, true, -52);
}

TEST_P (StoreOutageRetention, NewClaimCasConfirmationBeforeCutoffSpotWide)
{
    registered_owner (true, true, -52);
}

TEST_P (StoreOutageRetention, NewClaimCasConfirmationAtCutoffPerActor)
{
    registered_owner (false, true, -53);
}

TEST_P (StoreOutageRetention, NewClaimCasConfirmationAtCutoffSpotWide)
{
    registered_owner (true, true, -53);
}

TEST_P (StoreOutageRetention, NewClaimCasConfirmationAfterCutoffPerActor)
{
    registered_owner (false, true, -54);
}

TEST_P (StoreOutageRetention, NewClaimCasConfirmationAfterCutoffSpotWide)
{
    registered_owner (true, true, -54);
}

TEST_P (StoreOutageRetention, SameTokenExactMatchPerActor)
{
    registered_owner (false, true, -10);
}

TEST_P (StoreOutageRetention, SameTokenExactMatchSpotWide)
{
    registered_owner (true, true, -10);
}

TEST_P (StoreOutageRetention, SameTokenExactMissingIsObjectLocalPerActor)
{
    registered_owner (false, true, -11);
}

TEST_P (StoreOutageRetention, SameTokenExactMissingIsObjectLocalSpotWide)
{
    registered_owner (true, true, -11);
}

TEST_P (StoreOutageRetention, SameTokenMemberWaitsForSpotPerActor)
{
    registered_owner (false, true, -12);
}

TEST_P (StoreOutageRetention, SameTokenMemberWaitsForSpotSpotWide)
{
    registered_owner (true, true, -12);
}

TEST_P (StoreOutageRetention, RuntimeStopPreventsQueuedOwnerCleanupPerActor)
{
    registered_owner (false, true, -3);
}
TEST_P (StoreOutageRetention, RuntimeStopPreventsQueuedOwnerCleanupSpotWide)
{
    registered_owner (true, true, -3);
}

TEST_P (StoreOutageRetention, RegisteredObjectOwnerPerActorRetention)
{
    registered_owner (false, true);
}

TEST_P (StoreOutageRetention, RegisteredObjectOwnerSpotWideRetention)
{
    registered_owner (true, true);
}

TEST_P (StoreOutageRetention, RegisteredObjectOwnerPerActorDefault)
{
    registered_owner (false, false);
}

TEST_P (StoreOutageRetention, RegisteredObjectOwnerSpotWideDefault)
{
    registered_owner (true, false);
}

TEST_P (StoreOutageRetention, ReviewMembershipCasRefreshesPreservedFence)
{
    registered_owner (false, true, -24);
}
TEST_P (StoreOutageRetention, ReviewMembershipCasDoesNotAcceptSupersedingFence)
{
    registered_owner (false, true, -25);
}

using execution_status_t = serial_execution_queue_t::execution_status_t;

const char *recovery_type (placement_object_kind_t kind)
{
    return kind == placement_object_kind_t::actor       ? "player"
           : kind == placement_object_kind_t::user_spot ? "room"
                                                        : "quest";
}

// Publishes a node that can host the objects of these cases.
mesh_node_descriptor_t publish_recovery_node (location_repository_t &store,
                                              const std::string &id,
                                              const location_owner_token_t &token)
{
    mesh_node_descriptor_t descriptor;
    descriptor.mesh_name = "recovery-mesh";
    descriptor.rid = zlink::routing_id_t::from ("node-" + id);
    descriptor.lifecycle_generation = 1;
    descriptor.descriptor_revision = 1;
    descriptor.endpoint = "tcp://127.0.0.1:7001";
    descriptor.owner_id = token.owner_id;
    descriptor.lease_generation = token.lease_generation;
    descriptor.object_role = object_role_t::server;
    descriptor.security_identity = "default";
    descriptor.state = framework_runtime_state_t::serving;
    descriptor.object_capabilities = {
      {placement_object_kind_t::actor, "player", maintenance_policy_kind_t::snapshot, true, 0},
      {placement_object_kind_t::user_spot, "room", maintenance_policy_kind_t::snapshot, true, 10},
      {placement_object_kind_t::instance_spot, "quest", maintenance_policy_kind_t::snapshot, true,
       10}};
    descriptor.capacity.actors.limit = 10;
    descriptor.capacity.spots.limit = 10;
    for (const auto kind :
         {placement_object_kind_t::user_spot, placement_object_kind_t::instance_spot})
        descriptor.capacity.spot_types.push_back ({kind, recovery_type (kind), {0, 0, 10}});
    EXPECT_EQ (location_write_status_t::stored,
               store.update_mesh_node (descriptor, location_write_intent_t::new_claim)
                 .result ()
                 .value ()
                 .status);
    return descriptor;
}

object_creation_target_t recovery_target (const mesh_node_descriptor_t &descriptor,
                                          const location_owner_token_t &token)
{
    return {descriptor.mesh_name, node_rid_t::from_string (descriptor.rid.to_string ()),
            descriptor.lifecycle_generation, token};
}

// One Ready object with its Store record, object record and execution queue. It is on the node of
// the given User Spot, and an Actor is then its member. Without one it is on its own node.
struct recovery_object_t
{
    recovery_object_t (location_repository_t &store,
                       location_runtime_t &runtime,
                       std::string id,
                       monotonic_time ready_at,
                       placement_object_kind_t kind = placement_object_kind_t::actor,
                       const recovery_object_t *room = nullptr) :
        store (store),
        runtime (runtime),
        id (std::move (id)),
        key (kind == placement_object_kind_t::actor ? actor_authority_key (this->id)
                                                    : spot_authority_key (this->id))
    {
        const bool actor = kind == placement_object_kind_t::actor;
        const std::string type = recovery_type (kind);
        const auto token = *lease_access::snapshot (runtime)->token;
        descriptor = room ? room->descriptor : publish_recovery_node (store, this->id, token);
        object_reserve_request_t request;
        request.key = {kind, this->id};
        request.intent.stable_type = type;
        request.target = recovery_target (descriptor, token);
        if (actor) {
            request.creating_payload = {std::byte{0}};
            request.capacity_bundle.actor_slots = 1;
        } else {
            request.creating_payload = test::spot_authority_fixture (request, true);
            request.capacity_bundle.spot_slots = 1;
            request.capacity_bundle.spot_type = spot_type_capacity_delta_t{kind, type, 1};
        }
        const auto reservation =
          std::get<object_reserved_t> (store.reserve (request).result ().value ());
        payload = {.state = actor_authority_state_t::ready,
                   .stable_type = "player",
                   .actor_id = this->id,
                   .current_spot_id = room ? room->id : "entry",
                   .current_spot_generation = room ? room->object.object_generation : 1,
                   .current_spot_kind =
                     room ? actor_authority_spot_kind_t::user : actor_authority_spot_kind_t::entry,
                   .owner_id = token.owner_id,
                   .owner_lease_generation = static_cast<std::uint64_t> (token.lease_generation),
                   .mesh_name = descriptor.mesh_name,
                   .node_rid = request.target.node_rid,
                   .node_generation = 1};
        const auto ready = std::get<object_committed_t> (
          store
            .commit ({request.key, reservation.fence,
                      actor ? encode_actor_authority_payload (payload)
                            : test::spot_authority_fixture (request, false)})
            .result ()
            .value ());
        object = {actor ? stateful::object_kind_t::actor
                  : kind == placement_object_kind_t::user_spot
                    ? stateful::object_kind_t::user_spot
                    : stateful::object_kind_t::instance_spot,
                  this->id,
                  reservation.fence.object_generation,
                  reservation.fence.authority_owner_generation,
                  descriptor.mesh_name,
                  descriptor.rid.to_string ()};
        const auto created =
          objects->begin_reserved_object_async (object, type, {}).result ().value ();
        EXPECT_EQ (stateful::stateful_error_t::none, created.error);
        EXPECT_EQ (stateful::stateful_error_t::none, objects->commit_create (created.attempt));
        queue->set_execution_policy (runtime.execution_policy ());
        objects->configure_location_owner (runtime.execution_ended (), [] {});
        objects->bind_execution_gate (object, queue).result ().value ();
        objects->confirm_location_ready (object, ready.ready, ready_at).result ().value ();
        if (!room)
            lease_access::publisher (runtime, [this] (auto intent, auto, auto) {
                const auto owner = this->runtime.descriptor_publication_owner ().value ();
                descriptor.lease_generation = owner.lease_generation;
                ++descriptor.descriptor_revision;
                const auto written =
                  this->store.update_mesh_node (descriptor, intent).result ().value ();
                return task_t<bool> (
                  result_t<bool>::success (written.status == location_write_status_t::stored));
            });
        runtime
          .on_execution_discard (
            [queue = queue] (auto admission) {
                if (admission (*queue) == execution_status_t::ownership_lost)
                    queue->cancel_pending (execution_status_t::ownership_lost);
            },
            {},
            [objects = objects] (location_runtime_t::execution_recovery_t recover,
                                 monotonic_time observed_at) {
                return stateful::stateful_object_runtime_t::recover_location_execution (
                  objects, std::move (recover), observed_at);
            })
          .result ()
          .value ();
        scheduler.run_all ();
    }

    ~recovery_object_t ()
    {
        queue->cancel_pending ();
        scheduler.run_all ();
    }

    execution_status_t status () const { return queue->execution_status (); }

    // The outage still waits for the confirmation of this object.
    bool unconfirmed () const
    {
        const auto outage = lease_access::snapshot (runtime)->outage;
        const auto confirmed_at = queue->execution_confirmed_at ();
        return outage && confirmed_at && *confirmed_at < outage->observed_at.load ();
    }

    // One new request: its handler runs, or its admission reports why it was refused.
    std::string request ()
    {
        bool ran = false;
        const auto accepted = queue->try_post_cancellable_async (
          "request",
          [&] (auto complete) {
              ran = true;
              complete ([] {});
          },
          [] {});
        scheduler.run_all ();
        if (accepted)
            return ran ? "accepted" : "held";
        EXPECT_FALSE (ran);
        return accepted.error_kind () == framework_error_kind_t::shutting_down ? "ShuttingDown"
                                                                               : "refused";
    }

    bool confirmation_settled ()
    {
        // The recovery pass may still wait for the object lane when a renewal returns.
        objects->execution_gate (object).result ().value ();
        return lease_access::wait_on_lane (
          runtime, [&] { return !queue->pending_execution_operation (); },
          std::chrono::steady_clock::now () + auto_connect_wait);
    }

    authority_snapshot_t stored () const
    {
        return std::get<authority_snapshot_t> (store.read_authority_core (key).result ().value ());
    }

    authority_snapshot_t remembered () const
    {
        return objects->exchange_location_record (object, {}, {}).result ().value ().value ();
    }

    // The payload that the object has after it moved to the target.
    std::vector<std::byte> payload_on (const object_creation_target_t &target) const
    {
        if (object.kind != stateful::object_kind_t::actor)
            return test::spot_authority_fixture ({placement_object_kind_t::user_spot, id}, "room",
                                                 target, false);
        auto moved = payload;
        moved.owner_id = target.owner.owner_id;
        moved.owner_lease_generation = static_cast<std::uint64_t> (target.owner.lease_generation);
        moved.mesh_name = target.mesh_name;
        moved.node_rid = target.node_rid;
        moved.node_generation = target.node_lifecycle_generation;
        return encode_actor_authority_payload (moved);
    }

    // Writes the relocation phase that a coordinator keeps on the record. A target belongs to
    // the phases from Prepared on.
    authority_snapshot_t mark_relocation (const std::string &phase,
                                          const object_creation_target_t *target = nullptr)
    {
        namespace codec = authority_aggregate_codec;
        const auto before = stored ();
        const auto fence = [] (const zlink::routing_id_t &rid,
                               const location_owner_token_t &owner) {
            return codec::json_t{{"nodeRid", rid.to_hex ()},
                                 {"nodeGeneration", "1"},
                                 {"ownerId", owner.owner_id},
                                 {"ownerLeaseGeneration", std::to_string (owner.lease_generation)}};
        };
        const auto source = fence (descriptor.rid, before.owner);
        auto coordinator = source;
        coordinator["expectedStoreVersion"] = before.store_version;
        codec::json_t moving_to = nullptr;
        if (target) {
            moving_to = fence (zlink::routing_id_t::from (std::string (target->node_rid.value ())),
                               target->owner);
            moving_to["attemptGeneration"] = "1";
        }
        authority_put_t put{before.payload};
        put.replace_aggregate =
          codec::replace (before.aggregate, {{"relocationId", codec::wire_uuid (31, 7)},
                                             {"phase", phase},
                                             {"source", source},
                                             {"target", moving_to},
                                             {"coordinator", coordinator},
                                             {"sourceInventorySha256", std::string (64, 'a')},
                                             {"applicationVersion", "1"}});
        return write (std::move (put));
    }

    authority_snapshot_t write (authority_put_t put)
    {
        return std::get<authority_stored_t> (
                 store
                   .compare_exchange_authority_core (key, stored ().store_version, std::move (put))
                   .result ()
                   .value ())
          .snapshot;
    }

    location_repository_t &store;
    location_runtime_t &runtime;
    const std::string id;
    const authority_key_t key;
    mesh_node_descriptor_t descriptor;
    actor_authority_payload_t payload;
    stateful::object_ref_t object;
    test::manual_internal_scheduler_t scheduler;
    std::shared_ptr<stateful::stateful_object_runtime_t> objects =
      std::make_shared<stateful::stateful_object_runtime_t> ();
    std::shared_ptr<serial_execution_queue_t> queue =
      std::make_shared<serial_execution_queue_t> (scheduler);
};

// Holds the next read of one object's record until release ().
struct held_confirmation_t
{
    held_confirmation_t (outage_memory_t &memory,
                         outage_provider_t &provider,
                         bool use_provider,
                         const recovery_object_t &held) :
        memory (memory),
        provider (provider),
        use_provider (use_provider),
        memory_key (held.key.value),
        provider_key ((held.object.kind == stateful::object_kind_t::actor
                         ? std::string ("authority\0actor\0", 16)
                         : std::string ("authority\0spot\0", 15))
                      + held.id)
    {
        arm ();
    }
    ~held_confirmation_t () { release (); }

    bool entered ()
    {
        auto reached =
          use_provider ? provider.authority_entered.task () : memory.authority_entered.task ();
        const bool result = bool (reached.result_for (auto_connect_wait));
        memory.held_authority.clear ();
        provider.held_authority.clear ();
        return result;
    }
    void release ()
    {
        memory.held_authority.clear ();
        provider.held_authority.clear ();
        memory.authority_release.complete (result_t<void>::success ());
        provider.authority_release.complete (result_t<void>::success ());
    }
    // Lets the held read finish and holds the one after it.
    void release_until_next ()
    {
        auto from_memory = std::move (memory.authority_release);
        auto from_provider = std::move (provider.authority_release);
        arm ();
        from_memory.complete (result_t<void>::success ());
        from_provider.complete (result_t<void>::success ());
    }

  private:
    void arm ()
    {
        memory.authority_entered = {};
        memory.authority_release = {};
        provider.authority_entered = {};
        provider.authority_release = {};
        memory.held_authority = memory_key;
        provider.held_authority = provider_key;
    }

    outage_memory_t &memory;
    outage_provider_t &provider;
    const bool use_provider;
    const std::string memory_key;
    const std::string provider_key;
};

TEST_P (StoreOutageRetention, RecoveryBeforeAdmissionDeadlineAcceptsRequestsWhileConfirming)
{
    for (const bool retention : {false, true}) {
        SCOPED_TRACE (::testing::Message () << "retention=" << retention);
        options.store_outage_retention = retention;
        const auto id = "open-" + std::to_string (retention);
        location_runtime_t runtime (store (), options, id);
        lease_access::clock (runtime, [&] { return clock_now.load (); });
        claim (runtime);
        recovery_object_t actor (store (), runtime, id, clock_now.load ());
        advance (5s);
        lease_access::communication_failure (runtime);
        const auto episode = lease_access::snapshot (runtime)->outage;
        EXPECT_EQ ("accepted", actor.request ());

        // The confirmation read fails. The object stays unconfirmed until the next renewal.
        memory.failed_authority = actor.key.value;
        provider.failed_authority = std::string ("authority\0actor\0", 16) + actor.id;
        advance (1s);
        lease_access::heartbeat (runtime, clock_now.load ());
        ASSERT_TRUE (actor.confirmation_settled ());
        memory.failed_authority.clear ();
        provider.failed_authority.clear ();
        EXPECT_TRUE (actor.unconfirmed ());
        EXPECT_EQ (episode, lease_access::snapshot (runtime)->outage);
        EXPECT_EQ ("accepted", actor.request ());

        held_confirmation_t confirmation (memory, provider, GetParam (), actor);
        advance (options.owner_lease_renew_interval);
        lease_access::heartbeat (runtime, clock_now.load ());
        ASSERT_TRUE (confirmation.entered ());
        EXPECT_TRUE (actor.unconfirmed ());
        EXPECT_EQ (execution_status_t::allowed, actor.status ());
        EXPECT_EQ ("accepted", actor.request ());

        confirmation.release ();
        ASSERT_TRUE (actor.confirmation_settled ());
        EXPECT_FALSE (actor.unconfirmed ());
        ASSERT_TRUE (lease_access::recovery_terminal (runtime, episode, auto_connect_wait));
        EXPECT_FALSE (lease_access::snapshot (runtime)->outage);
        EXPECT_EQ ("accepted", actor.request ());
    }
}

TEST_P (StoreOutageRetention, RecoveryAdmissionDeadlinePassingWhileConfirmingClosesExecution)
{
    for (const bool retention : {false, true})
        for (const bool disconnected_again : {false, true}) {
            SCOPED_TRACE (::testing::Message () << "retention=" << retention
                                                << " disconnected_again=" << disconnected_again);
            options.store_outage_retention = retention;
            const auto id = "closing-" + std::to_string (retention * 2 + disconnected_again);
            location_runtime_t runtime (store (), options, id);
            lease_access::clock (runtime, [&] { return clock_now.load (); });
            claim (runtime);
            recovery_object_t actor (store (), runtime, id, clock_now.load ());
            advance (5s);
            lease_access::communication_failure (runtime);
            const auto episode = lease_access::snapshot (runtime)->outage;
            advance (1s);
            held_confirmation_t confirmation (memory, provider, GetParam (), actor);
            lease_access::heartbeat (runtime, clock_now.load ());
            ASSERT_TRUE (confirmation.entered ());
            if (disconnected_again) {
                advance (5s);
                lease_access::communication_failure (runtime);
                ASSERT_EQ (episode, lease_access::snapshot (runtime)->outage);
            }
            const auto deadline = *lease_access::snapshot (runtime)->admission_deadline;
            move_to (deadline - 1ms);
            detail::deadline_scheduler_test_access_t::advance_to (clock_now.load ());
            EXPECT_EQ ("accepted", actor.request ());

            move_to (deadline);
            detail::deadline_scheduler_test_access_t::advance_to (clock_now.load ());
            if (!retention) {
                // Without retention T is the admission deadline.
                EXPECT_TRUE (episode->discarded.load ());
                EXPECT_EQ (execution_status_t::ownership_lost, actor.status ());
                continue;
            }
            EXPECT_EQ (execution_status_t::stopped, actor.status ());
            EXPECT_EQ ("ShuttingDown", actor.request ());

            // A renewed lease opens the host, not the object that still waits for confirmation.
            lease_access::heartbeat (runtime, clock_now.load ());
            EXPECT_TRUE (runtime.owner_lease_usable ());
            EXPECT_EQ ("ShuttingDown", actor.request ());
            confirmation.release ();
            ASSERT_TRUE (actor.confirmation_settled ());
            EXPECT_EQ ("accepted", actor.request ());
            ASSERT_TRUE (lease_access::recovery_terminal (runtime, episode, auto_connect_wait));
            EXPECT_FALSE (lease_access::snapshot (runtime)->outage);
        }
}

TEST_P (StoreOutageRetention, RecoveryAfterAdmissionDeadlineWithSameTokenClosesUntilConfirmed)
{
    options.store_outage_retention = true;
    for (const bool deadline_timer_ran : {false, true}) {
        SCOPED_TRACE (::testing::Message () << "deadline_timer_ran=" << deadline_timer_ran);
        const auto id = "expired-" + std::to_string (deadline_timer_ran);
        location_runtime_t runtime (store (), options, id);
        lease_access::clock (runtime, [&] { return clock_now.load (); });
        claim (runtime);
        recovery_object_t actor (store (), runtime, id, clock_now.load ());
        advance (5s);
        lease_access::communication_failure (runtime);
        const auto episode = lease_access::snapshot (runtime)->outage;
        move_to (*lease_access::snapshot (runtime)->admission_deadline);
        if (deadline_timer_ran)
            detail::deadline_scheduler_test_access_t::advance_to (clock_now.load ());
        EXPECT_EQ ("accepted", actor.request ()) << "retained execution continues until T";

        held_confirmation_t confirmation (memory, provider, GetParam (), actor);
        lease_access::heartbeat (runtime, clock_now.load ());
        ASSERT_TRUE (confirmation.entered ());
        EXPECT_TRUE (runtime.owner_lease_usable ());
        EXPECT_EQ ("ShuttingDown", actor.request ());
        confirmation.release ();
        ASSERT_TRUE (actor.confirmation_settled ());
        EXPECT_EQ ("accepted", actor.request ());
        ASSERT_TRUE (lease_access::recovery_terminal (runtime, episode, auto_connect_wait));
        EXPECT_FALSE (lease_access::snapshot (runtime)->outage);
    }
}

TEST_P (StoreOutageRetention, RecoveryDelayedDeadlineCallbackDoesNotCloseARenewedLease)
{
    options.store_outage_retention = true;
    location_runtime_t runtime (store (), options, "delayed-expiry");
    lease_access::clock (runtime, [&] { return clock_now.load (); });
    claim (runtime);
    recovery_object_t actor (store (), runtime, "delayed-expiry", clock_now.load ());
    advance (5s);
    lease_access::communication_failure (runtime);
    const auto episode = lease_access::snapshot (runtime)->outage;
    // Its reservation must outlive the renewal for the callbacks to run at all.
    const auto previous = lease_access::snapshot (runtime);
    const auto deadline = *previous->admission_deadline;
    move_to (deadline - 1ms);
    const auto callbacks = detail::deadline_scheduler_test_access_t::take_due (deadline);
    ASSERT_FALSE (callbacks.empty ());
    held_confirmation_t confirmation (memory, provider, GetParam (), actor);
    lease_access::heartbeat (runtime, clock_now.load ());
    ASSERT_TRUE (confirmation.entered ());
    move_to (deadline);
    for (const auto &callback : callbacks)
        callback ();
    EXPECT_EQ (monotonic_time::min (), episode->closed_before.load ());
    EXPECT_EQ ("accepted", actor.request ());
}

TEST_P (StoreOutageRetention, RecoveryRetentionEndsFromTheLastSuccessfulRenewalRequest)
{
    for (const bool retention : {false, true}) {
        SCOPED_TRACE (::testing::Message () << "retention=" << retention);
        options.store_outage_retention = retention;
        const auto id = "renewed-" + std::to_string (retention);
        location_runtime_t runtime (store (), options, id);
        lease_access::clock (runtime, [&] { return clock_now.load (); });
        claim (runtime);
        const auto initial = lease_access::snapshot (runtime);
        recovery_object_t actor (store (), runtime, id, clock_now.load ());
        advance (5s);
        lease_access::communication_failure (runtime);
        const auto episode = lease_access::snapshot (runtime)->outage;
        const auto original = episode->cutoff.load ();
        const auto lifetime = retention ? 40s : 25s;
        ASSERT_EQ (initial->last_successful_lease->started_at + lifetime, original);

        // The response arrives two seconds after its request started.
        advance (1s);
        const auto started = clock_now.load ();
        advance (2s);
        held_confirmation_t confirmation (memory, provider, GetParam (), actor);
        const auto renew = [&] (monotonic_time at) {
            lease_access::accept (runtime, *initial->token, *initial->renewed_at + 30s,
                                  *initial->renewed_at, at, true, episode);
        };
        renew (started);
        ASSERT_TRUE (confirmation.entered ());
        EXPECT_EQ (started + lifetime, episode->cutoff.load ());

        move_to (original);
        detail::deadline_scheduler_test_access_t::advance_to (clock_now.load ());
        EXPECT_FALSE (episode->discarded.load ());
        EXPECT_NE (execution_status_t::ownership_lost, actor.status ());
        move_to (started + lifetime - 1ms);
        detail::deadline_scheduler_test_access_t::advance_to (clock_now.load ());
        EXPECT_FALSE (episode->discarded.load ());
        advance (1ms);
        detail::deadline_scheduler_test_access_t::advance_to (clock_now.load ());
        EXPECT_TRUE (episode->discarded.load ());
        EXPECT_EQ (execution_status_t::ownership_lost, actor.status ());

        // A renewal that succeeds after T does not bring the outage back.
        renew (clock_now.load () - 1ms);
        EXPECT_EQ (started + lifetime, episode->cutoff.load ());
        EXPECT_FALSE (lease_access::snapshot (runtime)->outage);
        EXPECT_EQ (execution_status_t::ownership_lost, actor.status ());
    }
}

TEST_P (StoreOutageRetention, RecoveryNewClaimKeepsTheOriginalRetentionLimit)
{
    for (const bool retention : {false, true}) {
        SCOPED_TRACE (::testing::Message () << "retention=" << retention);
        options.store_outage_retention = retention;
        location_runtime_t runtime (store (), options, "reclaimed-" + std::to_string (retention));
        lease_access::clock (runtime, [&] { return clock_now.load (); });
        claim (runtime);
        task_completion_source_t<void> recovery;
        runtime
          .on_execution_discard ([] (auto) {}, {},
                                 [&] (location_runtime_t::execution_recovery_t, monotonic_time) {
                                     return recovery.task ();
                                 })
          .result ()
          .value ();
        const auto initial = lease_access::snapshot (runtime);
        advance (5s);
        lease_access::communication_failure (runtime);
        const auto episode = lease_access::snapshot (runtime)->outage;
        const auto original = episode->cutoff.load ();
        ASSERT_EQ (initial->last_successful_lease->started_at + (retention ? 40s : 25s), original);
        auto token = *initial->token;
        ++token.lease_generation;
        for (const bool renewal : {false, true}) {
            advance (5s);
            lease_access::accept (runtime, token, *initial->renewed_at + 30s, *initial->renewed_at,
                                  clock_now.load (), renewal, episode);
            EXPECT_EQ (clock_now.load (),
                       lease_access::snapshot (runtime)->last_successful_lease->started_at);
            EXPECT_EQ (original, episode->cutoff.load ()) << "renewal=" << renewal;
        }
        move_to (original);
        detail::deadline_scheduler_test_access_t::advance_to (clock_now.load ());
        EXPECT_TRUE (episode->discarded.load ());
        recovery.complete (result_t<void>::success ());
        ASSERT_TRUE (lease_access::recovery_terminal (runtime, episode, auto_connect_wait));
    }
}

TEST_P (StoreOutageRetention, RecoveryKeepsUnchangedContentAndRemembersItsNewStoreVersion)
{
    options.store_outage_retention = true;
    for (const bool expired : {false, true}) {
        SCOPED_TRACE (::testing::Message () << "expired=" << expired);
        const auto id = "same-content-" + std::to_string (expired);
        location_runtime_t runtime (store (), options, id);
        lease_access::clock (runtime, [&] { return clock_now.load (); });
        claim (runtime);
        recovery_object_t actor (store (), runtime, id, clock_now.load ());
        advance (5s);
        lease_access::communication_failure (runtime);
        auto episode = lease_access::snapshot (runtime)->outage;
        const auto before = actor.remembered ();
        const auto written = actor.write (authority_put_t{before.payload});
        ASSERT_NE (before.store_version, written.store_version);
        if (expired)
            move_to (*lease_access::snapshot (runtime)->admission_deadline);
        else
            advance (1s);
        lease_access::heartbeat (runtime, clock_now.load ());
        ASSERT_TRUE (actor.confirmation_settled ());
        ASSERT_TRUE (lease_access::recovery_terminal (runtime, episode, auto_connect_wait));
        EXPECT_FALSE (lease_access::snapshot (runtime)->outage);
        EXPECT_EQ ("accepted", actor.request ());
        EXPECT_EQ (written.store_version, actor.remembered ().store_version);

        // The first write after recovery expects the remembered version: here the one that moves
        // the Actor to a new token after its lease expires.
        advance (1s);
        lease_access::communication_failure (runtime);
        episode = lease_access::snapshot (runtime)->outage;
        const auto lease = lease_access::snapshot (runtime);
        store ().release_owner_lease (*lease->token).result ().value ();
        move_to (lease->last_successful_lease->started_at + options.owner_lease_ttl
                 + options.owner_lease_fencing_margin);
        lease_access::heartbeat (runtime, clock_now.load ());
        ASSERT_TRUE (actor.confirmation_settled ());
        ASSERT_TRUE (lease_access::recovery_terminal (runtime, episode, auto_connect_wait));
        EXPECT_EQ ("accepted", actor.request ());
        const auto token = *lease_access::snapshot (runtime)->token;
        EXPECT_NE (lease->token->lease_generation, token.lease_generation);
        EXPECT_EQ (token.lease_generation, actor.stored ().owner.lease_generation);
        EXPECT_EQ (actor.stored ().store_version, actor.remembered ().store_version);
    }
}

TEST_P (StoreOutageRetention, RecoveryBeforeAdmissionDeadlineDiscardsOnlyChangedContent)
{
    for (const bool retention : {false, true}) {
        SCOPED_TRACE (::testing::Message () << "retention=" << retention);
        options.store_outage_retention = retention;
        const auto id = "changed-content-" + std::to_string (retention);
        location_runtime_t runtime (store (), options, id);
        lease_access::clock (runtime, [&] { return clock_now.load (); });
        claim (runtime);
        recovery_object_t actor (store (), runtime, id, clock_now.load ());
        advance (5s);
        lease_access::communication_failure (runtime);
        const auto episode = lease_access::snapshot (runtime)->outage;
        auto changed = actor.payload;
        ++changed.current_spot_generation;
        actor.write (authority_put_t{encode_actor_authority_payload (changed)});
        advance (1s);
        held_confirmation_t confirmation (memory, provider, GetParam (), actor);
        lease_access::heartbeat (runtime, clock_now.load ());
        ASSERT_TRUE (confirmation.entered ());
        // The first read completes on the runtime lane, which the second read enters again.
        lease_access::lane (runtime).run_sync ([&] { confirmation.release (); });
        ASSERT_TRUE (actor.confirmation_settled ());
        EXPECT_EQ (execution_status_t::ownership_lost, actor.status ());
        ASSERT_TRUE (lease_access::recovery_terminal (runtime, episode, auto_connect_wait));
        EXPECT_FALSE (lease_access::snapshot (runtime)->outage);
        EXPECT_FALSE (episode->discarded.load ());
        EXPECT_TRUE (runtime.owner_lease_usable ());
    }
}

TEST_P (StoreOutageRetention, RecoveryOwnWriteWhileConfirmingKeepsTheActor)
{
    options.store_outage_retention = true;
    for (const bool late_response : {false, true}) {
        SCOPED_TRACE (::testing::Message () << "late_response=" << late_response);
        const auto id = "own-write-" + std::to_string (late_response);
        location_runtime_t runtime (store (), options, id);
        lease_access::clock (runtime, [&] { return clock_now.load (); });
        claim (runtime);
        recovery_object_t actor (store (), runtime, id, clock_now.load ());
        advance (5s);
        lease_access::communication_failure (runtime);
        const auto episode = lease_access::snapshot (runtime)->outage;
        advance (1s);
        held_confirmation_t confirmation (memory, provider, GetParam (), actor);
        lease_access::heartbeat (runtime, clock_now.load ());
        ASSERT_TRUE (confirmation.entered ());
        auto changed = actor.payload;
        ++changed.current_spot_generation;
        const auto written =
          actor.write (authority_put_t{encode_actor_authority_payload (changed)});
        if (late_response) {
            // The first read sees the write before this host records its response.
            confirmation.release_until_next ();
            ASSERT_TRUE (confirmation.entered ());
        }
        actor.objects->confirm_location_ready (actor.object, written, clock_now.load ())
          .result ()
          .value ();
        confirmation.release ();
        ASSERT_TRUE (actor.confirmation_settled ());
        ASSERT_TRUE (lease_access::recovery_terminal (runtime, episode, auto_connect_wait));
        EXPECT_FALSE (lease_access::snapshot (runtime)->outage);
        EXPECT_EQ ("accepted", actor.request ());
        EXPECT_EQ (written.store_version, actor.remembered ().store_version);
    }
}

TEST_P (StoreOutageRetention, RecoveryLeavesARelocatingRecordToItsRelocation)
{
    options.store_outage_retention = true;
    for (const bool expired : {false, true})
        for (const std::string phase : {"preparing", "captured"}) {
            SCOPED_TRACE (::testing::Message () << "expired=" << expired << " phase=" << phase);
            const auto id = "relocating-" + phase + std::to_string (expired);
            location_runtime_t runtime (store (), options, id);
            lease_access::clock (runtime, [&] { return clock_now.load (); });
            claim (runtime);
            recovery_object_t actor (store (), runtime, id, clock_now.load ());
            advance (5s);
            lease_access::communication_failure (runtime);
            const auto episode = lease_access::snapshot (runtime)->outage;
            const auto before = actor.remembered ();
            actor.mark_relocation (phase);
            if (expired)
                move_to (*lease_access::snapshot (runtime)->admission_deadline);
            else
                advance (1s);
            lease_access::heartbeat (runtime, clock_now.load ());
            ASSERT_TRUE (actor.confirmation_settled ());
            EXPECT_TRUE (actor.unconfirmed ());
            EXPECT_EQ (episode, lease_access::snapshot (runtime)->outage);
            EXPECT_EQ (expired ? "ShuttingDown" : "accepted", actor.request ());

            // The source keeps the object, and the next renewal confirms it.
            authority_put_t preserved{before.payload};
            preserved.replace_aggregate = std::shared_ptr<const authority_aggregate_t>{};
            const auto settled = actor.write (std::move (preserved));
            advance (options.owner_lease_renew_interval);
            lease_access::heartbeat (runtime, clock_now.load ());
            ASSERT_TRUE (actor.confirmation_settled ());
            ASSERT_TRUE (lease_access::recovery_terminal (runtime, episode, auto_connect_wait));
            EXPECT_FALSE (lease_access::snapshot (runtime)->outage);
            EXPECT_EQ ("accepted", actor.request ());
            EXPECT_EQ (settled.store_version, actor.remembered ().store_version);
        }
}

// Prepares the move of a User Spot and its member Actor to another host, as a target host does.
aggregate_fence_t prepare_spot_relocation (location_repository_t &store,
                                           recovery_object_t &room,
                                           recovery_object_t &member,
                                           bool member_marked,
                                           unsigned char aggregate)
{
    const auto target_id = "target-" + room.id;
    const auto token =
      std::get<owner_lease_claimed_t> (store.claim_owner_lease (target_id, 30s).result ().value ())
        .token;
    const auto target = recovery_target (publish_recovery_node (store, target_id, token), token);
    room.mark_relocation ("prepared", &target);
    if (member_marked)
        member.mark_relocation ("prepared", &target);
    aggregate_prepare_request_t request;
    request.aggregate_id.value[15] = std::byte{aggregate};
    request.aggregate_generation = 1;
    // Participants are in the order of their keys: Actors precede Spots.
    for (const auto *object : {&member, &room})
        request.participants.push_back ({object->key,
                                         object->stored ().store_version,
                                         authority_generation_transition_t::new_owner,
                                         object->payload_on (target),
                                         {}});
    request.target_descriptor = {
      target.mesh_name, zlink::routing_id_t::from (std::string (target.node_rid.value ()))};
    request.target_descriptor_lifecycle_generation = target.node_lifecycle_generation;
    request.target_owner = token;
    request.capacity_bundle.actor_slots = 1;
    request.capacity_bundle.spot_slots = 1;
    request.capacity_bundle.spot_type =
      spot_type_capacity_delta_t{placement_object_kind_t::user_spot, "room", 1};
    return std::get<aggregate_prepared_t> (
             store.prepare_aggregate (std::move (request)).result ().value ())
      .fence;
}

TEST_P (StoreOutageRetention, RecoveryKeepsObjectsOfASpotRelocationAbortedAfterPrepared)
{
    options.store_outage_retention = true;
    // Each bit is one choice, so every combination runs once.
    for (unsigned char choice = 0; choice != 16; ++choice) {
        const bool expired = choice & 1;
        const bool aborted_before_recovery = choice & 2;
        const bool aggregate_deleted = choice & 4;
        const bool member_marked = choice & 8;
        SCOPED_TRACE (::testing::Message ()
                      << "expired=" << expired << " aborted_before_recovery="
                      << aborted_before_recovery << " aggregate_deleted=" << aggregate_deleted
                      << " member_marked=" << member_marked);
        const auto id = "aborted-" + std::to_string (choice);
        location_runtime_t runtime (store (), options, id);
        lease_access::clock (runtime, [&] { return clock_now.load (); });
        claim (runtime);
        recovery_object_t room (store (), runtime, id + "-room", clock_now.load (),
                                placement_object_kind_t::user_spot);
        recovery_object_t member (store (), runtime, id + "-member", clock_now.load (),
                                  placement_object_kind_t::actor, &room);
        const std::array objects{&room, &member};
        advance (5s);
        lease_access::communication_failure (runtime);
        const auto episode = lease_access::snapshot (runtime)->outage;
        const auto fence = prepare_spot_relocation (store (), room, member, member_marked,
                                                    static_cast<unsigned char> (choice + 1));
        const auto renew = [&] {
            lease_access::heartbeat (runtime, clock_now.load ());
            return room.confirmation_settled () && member.confirmation_settled ();
        };
        const auto abort_relocation = [&] {
            EXPECT_EQ (aggregate_abort_result_t::aborted,
                       store ().abort_aggregate (fence).result ().value ());
            if (aggregate_deleted)
                EXPECT_TRUE (store ().delete_relocation_inventory (fence).result ().value ());
            // The abort ends the aggregate, but it leaves the phase on the record.
            const auto left = room.stored ();
            EXPECT_FALSE (left.open_aggregate);
            ASSERT_TRUE (left.aggregate && left.aggregate->relocation);
            EXPECT_EQ ("prepared", left.aggregate->relocation->phase);
            EXPECT_FALSE (member.stored ().open_aggregate);
        };
        if (aborted_before_recovery)
            ASSERT_NO_FATAL_FAILURE (abort_relocation ());
        if (expired)
            move_to (*lease_access::snapshot (runtime)->admission_deadline);
        else
            advance (1s);
        ASSERT_TRUE (renew ());
        if (!aborted_before_recovery) {
            // The open aggregate decides who owns the objects: they are neither opened nor lost.
            EXPECT_EQ (episode, lease_access::snapshot (runtime)->outage);
            for (auto *object : objects) {
                EXPECT_TRUE (object->stored ().open_aggregate) << object->id;
                EXPECT_TRUE (object->unconfirmed ()) << object->id;
                EXPECT_EQ (expired ? "ShuttingDown" : "accepted", object->request ()) << object->id;
            }
            ASSERT_NO_FATAL_FAILURE (abort_relocation ());
            advance (options.owner_lease_renew_interval);
            ASSERT_TRUE (renew ());
        }
        ASSERT_TRUE (lease_access::recovery_terminal (runtime, episode, auto_connect_wait));
        EXPECT_FALSE (lease_access::snapshot (runtime)->outage);
        for (auto *object : objects) {
            EXPECT_FALSE (object->unconfirmed ()) << object->id;
            EXPECT_EQ ("accepted", object->request ()) << object->id;
            EXPECT_EQ (object->stored ().store_version, object->remembered ().store_version)
              << object->id;
        }
    }
}

// Ends the held lease as a normal expiry does. The heartbeat then claims a new token.
template <typename Clock>
location_owner_token_t
claim_after_expiry (location_repository_t &store, location_runtime_t &runtime, Clock &clock)
{
    const auto lease = lease_access::snapshot (runtime);
    store.release_owner_lease (*lease->token).result ().value ();
    clock.store (lease->last_successful_lease->started_at + runtime.options ().owner_lease_ttl
                 + runtime.options ().owner_lease_fencing_margin);
    lease_access::heartbeat (runtime, clock.load ());
    const auto token = *lease_access::snapshot (runtime)->token;
    EXPECT_NE (lease->token->lease_generation, token.lease_generation);
    return token;
}

TEST_P (StoreOutageRetention, NewOwnerTokenDiscardsObjectsThatBecameReadyDuringTheOutage)
{
    options.store_outage_retention = true;
    for (const auto kind : {placement_object_kind_t::actor, placement_object_kind_t::user_spot,
                            placement_object_kind_t::instance_spot}) {
        SCOPED_TRACE (recovery_type (kind));
        const std::string id = std::string ("late-") + recovery_type (kind);
        location_runtime_t runtime (store (), options, id);
        lease_access::clock (runtime, [&] { return clock_now.load (); });
        claim (runtime);
        recovery_object_t kept (store (), runtime, id + "-kept", clock_now.load (),
                                placement_object_kind_t::user_spot);
        advance (5s);
        lease_access::communication_failure (runtime);
        const auto episode = lease_access::snapshot (runtime)->outage;
        advance (1s);
        recovery_object_t late (store (), runtime, id, clock_now.load (), kind, &kept);
        const auto old_lease = late.stored ().owner.lease_generation;
        EXPECT_EQ ("accepted", late.request ());

        const auto token = claim_after_expiry (store (), runtime, clock_now);
        // The discard is finished before the new token opens the host.
        EXPECT_EQ (execution_status_t::ownership_lost, late.status ());
        ASSERT_TRUE (kept.confirmation_settled ());
        ASSERT_TRUE (lease_access::recovery_terminal (runtime, episode, auto_connect_wait));
        EXPECT_TRUE (runtime.owner_lease_usable ());
        EXPECT_EQ ("accepted", kept.request ());
        EXPECT_EQ (token.lease_generation, kept.stored ().owner.lease_generation);
        EXPECT_EQ (execution_status_t::ownership_lost, late.status ());
        EXPECT_EQ (old_lease, late.stored ().owner.lease_generation);
    }
}

// Starts a Join into another Spot of the same host and writes its Location record. The Join ends
// with commit_membership_move_async, after OnActorJoined.
static stateful::membership_token_t begin_join_with_own_write (recovery_object_t &actor,
                                                               monotonic_time at)
{
    const stateful::object_ref_t spot{stateful::object_kind_t::user_spot,
                                      actor.id + "-next",
                                      1,
                                      1,
                                      actor.object.mesh_name,
                                      actor.object.node_id};
    const auto created =
      actor.objects->begin_reserved_object_async (spot, "room", {}).result ().value ();
    EXPECT_EQ (stateful::stateful_error_t::none, created.error);
    EXPECT_EQ (stateful::stateful_error_t::none, actor.objects->commit_create (created.attempt));
    const auto [error, move] =
      actor.objects->begin_membership_move_async (actor.object, spot).result ().value ();
    EXPECT_EQ (stateful::stateful_error_t::none, error);
    const auto joined =
      actor.write (authority_put_t{encode_actor_authority_payload (actor.payload)});
    actor.objects->confirm_location_ready (actor.object, joined, at).result ().value ();
    return move;
}

static void join_with_own_write (recovery_object_t &actor, monotonic_time at)
{
    const auto move = begin_join_with_own_write (actor, at);
    EXPECT_EQ (stateful::stateful_error_t::none,
               actor.objects->commit_membership_move_async (move).result ().value ().first);
}

TEST_P (StoreOutageRetention, NewOwnerTokenKeepsAnActorThatJoinedDuringTheOutage)
{
    options.store_outage_retention = true;
    location_runtime_t runtime (store (), options, "joined-kept");
    lease_access::clock (runtime, [&] { return clock_now.load (); });
    claim (runtime);
    recovery_object_t room (store (), runtime, "joined-kept-room", clock_now.load (),
                            placement_object_kind_t::user_spot);
    recovery_object_t actor (store (), runtime, "joined-kept", clock_now.load (),
                             placement_object_kind_t::actor, &room);
    advance (5s);
    lease_access::communication_failure (runtime);
    const auto episode = lease_access::snapshot (runtime)->outage;
    advance (1s);
    join_with_own_write (actor, clock_now.load ());
    move_to (*lease_access::snapshot (runtime)->admission_deadline);
    detail::deadline_scheduler_test_access_t::advance_to (clock_now.load ());
    EXPECT_EQ ("accepted", actor.request ()) << "retained execution continues until T";

    const auto token = claim_after_expiry (store (), runtime, clock_now);
    ASSERT_TRUE (room.confirmation_settled ());
    ASSERT_TRUE (actor.confirmation_settled ());
    ASSERT_TRUE (lease_access::recovery_terminal (runtime, episode, auto_connect_wait));
    for (auto *object : {&room, &actor}) {
        EXPECT_EQ ("accepted", object->request ()) << object->id;
        EXPECT_EQ (token.lease_generation, object->stored ().owner.lease_generation) << object->id;
    }
}

TEST_P (StoreOutageRetention, NewOwnerTokenDiscardsAnActorCreatedAndJoinedDuringTheOutage)
{
    options.store_outage_retention = true;
    location_runtime_t runtime (store (), options, "joined-late");
    lease_access::clock (runtime, [&] { return clock_now.load (); });
    claim (runtime);
    recovery_object_t room (store (), runtime, "joined-late-room", clock_now.load (),
                            placement_object_kind_t::user_spot);
    advance (5s);
    lease_access::communication_failure (runtime);
    advance (1s);
    recovery_object_t actor (store (), runtime, "joined-late", clock_now.load (),
                             placement_object_kind_t::actor, &room);
    advance (1s);
    join_with_own_write (actor, clock_now.load ());
    EXPECT_EQ ("accepted", actor.request ());
    move_to (*lease_access::snapshot (runtime)->admission_deadline);
    detail::deadline_scheduler_test_access_t::advance_to (clock_now.load ());
    EXPECT_EQ ("ShuttingDown", actor.request ()) << "only objects from before the outage continue";
    claim_after_expiry (store (), runtime, clock_now);
    ASSERT_TRUE (room.confirmation_settled ());
    EXPECT_EQ (execution_status_t::ownership_lost, actor.status ());
    EXPECT_EQ ("accepted", room.request ());
}

TEST_P (StoreOutageRetention, NewOwnerTokenDuringTheJoinedCallbackEndsTheActor)
{
    options.store_outage_retention = true;
    for (const bool outage : {false, true}) {
        SCOPED_TRACE (::testing::Message () << "outage=" << outage);
        const auto id = "joined-callback-" + std::to_string (outage);
        location_runtime_t runtime (store (), options, id);
        lease_access::clock (runtime, [&] { return clock_now.load (); });
        claim (runtime);
        recovery_object_t actor (store (), runtime, id, clock_now.load ());
        int discards = 0;
        actor.objects->configure_location_owner (runtime.execution_ended (), [&] { ++discards; });
        advance (5s);
        if (outage)
            lease_access::communication_failure (runtime);
        const auto move = begin_join_with_own_write (actor, clock_now.load ());
        // OnActorJoined still runs when the host gets its new token.
        const auto token = claim_after_expiry (store (), runtime, clock_now);
        EXPECT_EQ (0, discards);
        EXPECT_EQ (stateful::stateful_error_t::none,
                   actor.objects->commit_membership_move_async (move).result ().value ().first);
        EXPECT_NE (token.lease_generation, actor.stored ().owner.lease_generation);
        EXPECT_EQ ("refused", actor.request ()) << "its record names the ended token";
        EXPECT_EQ (1, discards);
    }
}

TEST_P (StoreOutageRetention, ActorIsRetainedInTheQueueOfItsNextSpot)
{
    options.store_outage_retention = true;
    location_runtime_t runtime (store (), options, "moved-queue");
    lease_access::clock (runtime, [&] { return clock_now.load (); });
    claim (runtime);
    recovery_object_t actor (store (), runtime, "moved-queue", clock_now.load ());
    advance (5s);
    lease_access::communication_failure (runtime);
    const auto episode = lease_access::snapshot (runtime)->outage;
    advance (1s);
    auto next = std::make_shared<serial_execution_queue_t> (actor.scheduler);
    next->set_execution_policy (runtime.execution_policy ());
    // An earlier stay of the Actor in the Spot left this time.
    next->confirm_execution_ready (clock_now.load ());
    actor.objects->move_execution_gate (actor.object, actor.queue, next).result ().value ();

    move_to (*lease_access::snapshot (runtime)->admission_deadline);
    detail::deadline_scheduler_test_access_t::advance_to (clock_now.load ());
    int calls = 0;
    EXPECT_TRUE (next->try_post ("retained", [&] { ++calls; }));
    actor.scheduler.run_all ();
    EXPECT_EQ (1, calls);
    EXPECT_EQ ("ShuttingDown", actor.request ()) << "the queue of the earlier Spot has no object";
    const auto token = claim_after_expiry (store (), runtime, clock_now);
    ASSERT_TRUE (lease_access::recovery_terminal (runtime, episode, auto_connect_wait));
    EXPECT_FALSE (lease_access::snapshot (runtime)->outage);
    EXPECT_TRUE (next->try_post ("moved-to-new-token", [&] { ++calls; }));
    actor.scheduler.run_all ();
    EXPECT_EQ (2, calls);
    EXPECT_EQ (token.lease_generation, actor.stored ().owner.lease_generation);
    next->cancel_pending ();
    actor.scheduler.run_all ();
}

TEST_P (StoreOutageRetention, NewActorDoesNotInheritTheReadyTimeLeftInItsQueue)
{
    using lane_t = serial_execution_queue_t::execution_lane_t;
    options.store_outage_retention = true;
    for (const bool in_transition : {false, true}) {
        SCOPED_TRACE (::testing::Message () << "in_transition=" << in_transition);
        const auto id = "reused-queue-" + std::to_string (in_transition);
        location_runtime_t runtime (store (), options, id);
        lease_access::clock (runtime, [&] { return clock_now.load (); });
        claim (runtime);
        recovery_object_t earlier (store (), runtime, id, clock_now.load ());
        advance (5s);
        lease_access::communication_failure (runtime);
        advance (1s);
        if (in_transition)
            earlier.queue->begin_execution_transition (lane_t::object);
        auto object = earlier.object;
        object.key += "-new";
        const auto created =
          earlier.objects->begin_reserved_object_async (object, "player", {}).result ().value ();
        ASSERT_EQ (stateful::stateful_error_t::none, created.error);
        earlier.objects->bind_execution_gate (object, earlier.queue).result ().value ();
        ASSERT_EQ (stateful::stateful_error_t::none,
                   earlier.objects->commit_create (created.attempt));
        earlier.objects->confirm_location_ready (object, {}, clock_now.load ()).result ().value ();
        EXPECT_EQ ("accepted", earlier.request ());
        move_to (*lease_access::snapshot (runtime)->admission_deadline);
        detail::deadline_scheduler_test_access_t::advance_to (clock_now.load ());
        EXPECT_EQ ("ShuttingDown", earlier.request ()) << "the new Actor came after the failure";
    }
}

TEST_P (StoreOutageRetention, SecondFailureKeepsTheConfirmedObjectsRetained)
{
    options.store_outage_retention = true;
    for (const bool recovers : {false, true}) {
        SCOPED_TRACE (::testing::Message () << "recovers=" << recovers);
        const auto id = "second-failure-" + std::to_string (recovers);
        location_runtime_t runtime (store (), options, id);
        lease_access::clock (runtime, [&] { return clock_now.load (); });
        claim (runtime);
        recovery_object_t room (store (), runtime, id + "-room", clock_now.load (),
                                placement_object_kind_t::user_spot);
        recovery_object_t member (store (), runtime, id, clock_now.load (),
                                  placement_object_kind_t::actor, &room);
        advance (5s);
        lease_access::communication_failure (runtime);
        const auto episode = lease_access::snapshot (runtime)->outage;
        // The renewal confirms the Spot. The Actor cannot be read, so the outage continues.
        memory.failed_authority = member.key.value;
        provider.failed_authority = std::string ("authority\0actor\0", 16) + member.id;
        advance (1s);
        lease_access::heartbeat (runtime, clock_now.load ());
        ASSERT_TRUE (room.confirmation_settled ());
        ASSERT_TRUE (member.confirmation_settled ());
        memory.failed_authority.clear ();
        provider.failed_authority.clear ();
        ASSERT_EQ (episode, lease_access::snapshot (runtime)->outage);

        advance (1s);
        lease_access::communication_failure (runtime);
        move_to (*lease_access::snapshot (runtime)->admission_deadline);
        detail::deadline_scheduler_test_access_t::advance_to (clock_now.load ());
        EXPECT_EQ ("accepted", room.request ()) << "Ready before the second failure";
        EXPECT_EQ ("ShuttingDown", member.request ()) << "not confirmed since the first failure";
        if (recovers) {
            lease_access::heartbeat (runtime, clock_now.load ());
            ASSERT_TRUE (room.confirmation_settled ());
            ASSERT_TRUE (member.confirmation_settled ());
            ASSERT_TRUE (lease_access::recovery_terminal (runtime, episode, auto_connect_wait));
            EXPECT_FALSE (lease_access::snapshot (runtime)->outage);
        } else {
            move_to (lease_access::snapshot (runtime)->outage->cutoff.load ());
            detail::deadline_scheduler_test_access_t::advance_to (clock_now.load ());
        }
        for (auto *object : {&room, &member})
            EXPECT_EQ (recovers ? "accepted" : "refused", object->request ()) << object->id;
    }
}

TEST_P (StoreOutageRetention, ReadOfTheOldTokenCannotConfirmTheNewOne)
{
    options.store_outage_retention = true;
    location_runtime_t runtime (store (), options, "old-token-read");
    lease_access::clock (runtime, [&] { return clock_now.load (); });
    claim (runtime);
    recovery_object_t actor (store (), runtime, "old-token-read", clock_now.load ());
    advance (5s);
    lease_access::communication_failure (runtime);
    const auto episode = lease_access::snapshot (runtime)->outage;
    advance (1s);
    held_confirmation_t confirmation (memory, provider, GetParam (), actor);
    lease_access::heartbeat (runtime, clock_now.load ());
    ASSERT_TRUE (confirmation.entered ());
    // The read of the old token is still pending when the host gets its new one.
    const auto token = claim_after_expiry (store (), runtime, clock_now);
    confirmation.release ();
    ASSERT_TRUE (actor.confirmation_settled ());
    ASSERT_TRUE (lease_access::recovery_terminal (runtime, episode, auto_connect_wait));
    EXPECT_FALSE (lease_access::snapshot (runtime)->outage);
    EXPECT_EQ ("accepted", actor.request ());
    EXPECT_EQ (token.lease_generation, actor.stored ().owner.lease_generation);
}

TEST_P (StoreOutageRetention, NewOwnerTokenReplacesTheTokenOfAnAlreadyConfirmedObject)
{
    options.store_outage_retention = true;
    location_runtime_t runtime (store (), options, "confirmed-before");
    lease_access::clock (runtime, [&] { return clock_now.load (); });
    claim (runtime);
    recovery_object_t room (store (), runtime, "confirmed-before-room", clock_now.load (),
                            placement_object_kind_t::user_spot);
    recovery_object_t member (store (), runtime, "confirmed-before", clock_now.load (),
                              placement_object_kind_t::actor, &room);
    advance (5s);
    lease_access::communication_failure (runtime);
    const auto episode = lease_access::snapshot (runtime)->outage;
    // The same token confirms the Spot, while the unreadable Actor keeps the outage open.
    memory.failed_authority = member.key.value;
    provider.failed_authority = std::string ("authority\0actor\0", 16) + member.id;
    advance (1s);
    lease_access::heartbeat (runtime, clock_now.load ());
    ASSERT_TRUE (room.confirmation_settled ());
    ASSERT_TRUE (member.confirmation_settled ());
    memory.failed_authority.clear ();
    provider.failed_authority.clear ();
    ASSERT_FALSE (room.unconfirmed ());
    ASSERT_TRUE (member.unconfirmed ());
    ASSERT_EQ (episode, lease_access::snapshot (runtime)->outage);

    const auto token = claim_after_expiry (store (), runtime, clock_now);
    ASSERT_TRUE (room.confirmation_settled ());
    ASSERT_TRUE (member.confirmation_settled ());
    ASSERT_TRUE (lease_access::recovery_terminal (runtime, episode, auto_connect_wait));
    for (auto *object : {&room, &member}) {
        EXPECT_EQ ("accepted", object->request ()) << object->id;
        EXPECT_EQ (token.lease_generation, object->stored ().owner.lease_generation) << object->id;
    }
}

TEST_P (StoreOutageRetention, AbortedRelocationSourceStaysRetainedInTheNextOutage)
{
    options.store_outage_retention = true;
    location_runtime_t runtime (store (), options, "aborted-source");
    lease_access::clock (runtime, [&] { return clock_now.load (); });
    claim (runtime);
    recovery_object_t room (store (), runtime, "aborted-source", clock_now.load (),
                            placement_object_kind_t::user_spot);
    const auto attempt =
      room.objects->try_seal_relocation_aggregate ({room.object}).result ().value ();
    ASSERT_EQ (stateful::stateful_error_t::none, attempt.error);
    ASSERT_EQ (
      stateful::stateful_error_t::none,
      room.objects->abort_relocation_before_cutover (attempt.seal.token).result ().value ());

    advance (5s);
    lease_access::communication_failure (runtime);
    const auto episode = lease_access::snapshot (runtime)->outage;
    move_to (*lease_access::snapshot (runtime)->admission_deadline);
    detail::deadline_scheduler_test_access_t::advance_to (clock_now.load ());
    EXPECT_EQ ("accepted", room.request ()) << "retained execution continues until T";
    const auto token = claim_after_expiry (store (), runtime, clock_now);
    ASSERT_TRUE (room.confirmation_settled ());
    ASSERT_TRUE (lease_access::recovery_terminal (runtime, episode, auto_connect_wait));
    EXPECT_EQ ("accepted", room.request ());
    EXPECT_EQ (token.lease_generation, room.stored ().owner.lease_generation);
}

TEST_P (StoreOutageRetention, NewOwnerTokenDiscardsARelocatingObjectOnlyWhenItReopens)
{
    options.store_outage_retention = true;
    for (const bool outage : {false, true}) {
        SCOPED_TRACE (::testing::Message () << "outage=" << outage);
        const auto id = "reopened-" + std::to_string (outage);
        location_runtime_t runtime (store (), options, id);
        lease_access::clock (runtime, [&] { return clock_now.load (); });
        claim (runtime);
        recovery_object_t room (store (), runtime, id, clock_now.load (),
                                placement_object_kind_t::user_spot);
        int discards = 0;
        room.objects->configure_location_owner (runtime.execution_ended (), [&] { ++discards; });
        const auto attempt =
          room.objects->try_seal_relocation_aggregate ({room.object}).result ().value ();
        ASSERT_EQ (stateful::stateful_error_t::none, attempt.error);
        advance (5s);
        if (outage)
            lease_access::communication_failure (runtime);
        claim_after_expiry (store (), runtime, clock_now);
        // The relocation still decides who owns the object.
        EXPECT_FALSE (room.queue->closed ());
        EXPECT_EQ (0, discards);
        ASSERT_EQ (
          stateful::stateful_error_t::none,
          room.objects->abort_relocation_before_cutover (attempt.seal.token).result ().value ());
        EXPECT_EQ (execution_status_t::ownership_lost, room.status ());
        EXPECT_EQ (1, discards);
    }
}

TEST_P (StoreOutageRetention, DiscardDuringATransitionAppliesAfterTheOutage)
{
    options.store_outage_retention = false;
    location_runtime_t runtime (store (), options, "discarded-in-transition");
    lease_access::clock (runtime, [&] { return clock_now.load (); });
    claim (runtime);
    recovery_object_t room (store (), runtime, "discarded-in-transition", clock_now.load (),
                            placement_object_kind_t::user_spot);
    int discards = 0;
    room.objects->configure_location_owner (runtime.execution_ended (), [&] { ++discards; });
    const auto attempt =
      room.objects->try_seal_relocation_aggregate ({room.object}).result ().value ();
    ASSERT_EQ (stateful::stateful_error_t::none, attempt.error);
    advance (5s);
    lease_access::communication_failure (runtime);
    move_to (lease_access::snapshot (runtime)->outage->cutoff.load ());
    detail::deadline_scheduler_test_access_t::advance_to (clock_now.load ());
    ASSERT_TRUE (lease_access::outage_discarded (runtime));
    // The token has not expired, so its renewals end the outage before the relocation settles.
    for (int renewal = 0; renewal != 2; ++renewal) {
        advance (1ms);
        lease_access::heartbeat (runtime, clock_now.load ());
        ASSERT_TRUE (runtime.owner_lease_usable ());
        ASSERT_FALSE (lease_access::snapshot (runtime)->outage);
    }
    EXPECT_EQ (0, discards);
    ASSERT_EQ (
      stateful::stateful_error_t::none,
      room.objects->abort_relocation_before_cutover (attempt.seal.token).result ().value ());
    EXPECT_EQ ("refused", room.request ()) << "T passed while the Spot was in transition";
    EXPECT_EQ (1, discards);
}

TEST_P (StoreOutageRetention, RecoveryConfirmsAnActorAgainAfterItsMoveIsCancelled)
{
    options.store_outage_retention = true;
    for (const bool changed : {false, true}) {
        SCOPED_TRACE (::testing::Message () << "changed=" << changed);
        const auto id = "own-move-" + std::to_string (changed);
        location_runtime_t runtime (store (), options, id);
        lease_access::clock (runtime, [&] { return clock_now.load (); });
        claim (runtime);
        recovery_object_t actor (store (), runtime, id, clock_now.load ());
        advance (5s);
        lease_access::communication_failure (runtime);
        const auto episode = lease_access::snapshot (runtime)->outage;
        move_to (*lease_access::snapshot (runtime)->admission_deadline);
        held_confirmation_t confirmation (memory, provider, GetParam (), actor);
        lease_access::heartbeat (runtime, clock_now.load ());
        ASSERT_TRUE (confirmation.entered ());

        const stateful::object_ref_t elsewhere{
          stateful::object_kind_t::user_spot, "elsewhere", 1, 1, "recovery-mesh", "another-node"};
        const auto [error, move] =
          actor.objects->begin_remote_membership_move_async (actor.object, elsewhere)
            .result ()
            .value ();
        ASSERT_EQ (stateful::stateful_error_t::none, error);
        confirmation.release ();
        ASSERT_TRUE (lease_access::recovery_terminal (runtime, episode, auto_connect_wait));
        // The move dropped the result of that read, so the outage waits for the Actor.
        EXPECT_EQ (episode, lease_access::snapshot (runtime)->outage);
        if (changed) {
            auto other = actor.payload;
            ++other.current_spot_generation;
            actor.write (authority_put_t{encode_actor_authority_payload (other)});
        }
        EXPECT_EQ (stateful::stateful_error_t::none,
                   actor.objects->abort_membership_move_async (move).result ().value ());
        EXPECT_EQ ("ShuttingDown", actor.request ()) << "nothing has confirmed the Actor yet";

        advance (options.owner_lease_renew_interval);
        lease_access::heartbeat (runtime, clock_now.load ());
        ASSERT_TRUE (actor.confirmation_settled ());
        ASSERT_TRUE (lease_access::recovery_terminal (runtime, episode, auto_connect_wait));
        EXPECT_FALSE (lease_access::snapshot (runtime)->outage);
        EXPECT_EQ (changed ? "refused" : "accepted", actor.request ());
    }
}

TEST_P (StoreOutageRetention, RecoveryConfirmsAnActorAgainAfterItsRelocationIsCancelled)
{
    options.store_outage_retention = true;
    for (const bool changed : {false, true}) {
        SCOPED_TRACE (::testing::Message () << "changed=" << changed);
        const auto id = "own-relocation-" + std::to_string (changed);
        location_runtime_t runtime (store (), options, id);
        lease_access::clock (runtime, [&] { return clock_now.load (); });
        claim (runtime);
        recovery_object_t actor (store (), runtime, id, clock_now.load ());
        advance (5s);
        lease_access::communication_failure (runtime);
        const auto episode = lease_access::snapshot (runtime)->outage;
        move_to (*lease_access::snapshot (runtime)->admission_deadline);
        held_confirmation_t confirmation (memory, provider, GetParam (), actor);
        lease_access::heartbeat (runtime, clock_now.load ());
        ASSERT_TRUE (confirmation.entered ());
        const auto attempt =
          actor.objects->try_seal_relocation_aggregate ({actor.object}).result ().value ();
        ASSERT_EQ (stateful::stateful_error_t::none, attempt.error);
        confirmation.release ();
        ASSERT_TRUE (lease_access::recovery_terminal (runtime, episode, auto_connect_wait));
        EXPECT_EQ (episode, lease_access::snapshot (runtime)->outage);
        if (changed) {
            auto other = actor.payload;
            ++other.current_spot_generation;
            actor.write (authority_put_t{encode_actor_authority_payload (other)});
        }
        // The next renewal still finds the Actor in its relocation. It reads the record, but a
        // difference can be a write of the relocation itself.
        advance (options.owner_lease_renew_interval);
        lease_access::heartbeat (runtime, clock_now.load ());
        ASSERT_TRUE (actor.confirmation_settled ());
        ASSERT_TRUE (lease_access::recovery_terminal (runtime, episode, auto_connect_wait));
        EXPECT_EQ (changed ? episode : nullptr, lease_access::snapshot (runtime)->outage);
        ASSERT_EQ (
          stateful::stateful_error_t::none,
          actor.objects->abort_relocation_before_cutover (attempt.seal.token).result ().value ());
        EXPECT_EQ (changed ? "ShuttingDown" : "accepted", actor.request ());

        advance (options.owner_lease_renew_interval);
        lease_access::heartbeat (runtime, clock_now.load ());
        ASSERT_TRUE (actor.confirmation_settled ());
        ASSERT_TRUE (lease_access::recovery_terminal (runtime, episode, auto_connect_wait));
        EXPECT_FALSE (lease_access::snapshot (runtime)->outage);
        EXPECT_EQ (changed ? "refused" : "accepted", actor.request ());
    }
}

TEST_P (StoreOutageRetention, ExpiryOfAnEarlierOutageClosesOnlyTheObjectsLeftFromIt)
{
    options.store_outage_retention = true;
    for (const bool second_expires : {false, true}) {
        SCOPED_TRACE (::testing::Message () << "second_expires=" << second_expires);
        const auto id = "earlier-expiry-" + std::to_string (second_expires);
        location_runtime_t runtime (store (), options, id);
        lease_access::clock (runtime, [&] { return clock_now.load (); });
        claim (runtime);
        recovery_object_t confirmed (store (), runtime, id + "-room", clock_now.load (),
                                     placement_object_kind_t::user_spot);
        recovery_object_t left (store (), runtime, id, clock_now.load (),
                                placement_object_kind_t::actor, &confirmed);
        advance (5s);
        lease_access::communication_failure (runtime);
        const auto episode = lease_access::snapshot (runtime)->outage;
        // The admission deadline passes in the first outage. Neither renewal can read the Actor.
        move_to (*lease_access::snapshot (runtime)->admission_deadline);
        memory.failed_authority = left.key.value;
        provider.failed_authority = std::string ("authority\0actor\0", 16) + left.id;
        lease_access::heartbeat (runtime, clock_now.load ());
        ASSERT_TRUE (confirmed.confirmation_settled ());
        ASSERT_TRUE (left.confirmation_settled ());
        ASSERT_TRUE (lease_access::recovery_terminal (runtime, episode, auto_connect_wait));

        advance (1s);
        lease_access::communication_failure (runtime);
        if (second_expires) {
            move_to (*lease_access::snapshot (runtime)->admission_deadline);
            detail::deadline_scheduler_test_access_t::advance_to (clock_now.load ());
        } else
            advance (1s);
        EXPECT_EQ ("accepted", confirmed.request ());
        EXPECT_EQ ("ShuttingDown", left.request ());

        // The second renewal has to confirm both.
        held_confirmation_t confirmation (memory, provider, GetParam (), confirmed);
        lease_access::heartbeat (runtime, clock_now.load ());
        ASSERT_TRUE (confirmation.entered ());
        ASSERT_TRUE (left.confirmation_settled ());
        EXPECT_EQ (second_expires ? "ShuttingDown" : "accepted", confirmed.request ())
          << "only a deadline of the second outage closes the Spot";
        EXPECT_EQ ("ShuttingDown", left.request ());
        confirmation.release ();
        ASSERT_TRUE (confirmed.confirmation_settled ());
        EXPECT_EQ ("accepted", confirmed.request ());
        EXPECT_EQ ("ShuttingDown", left.request ());

        memory.failed_authority.clear ();
        provider.failed_authority.clear ();
        ASSERT_TRUE (lease_access::recovery_terminal (runtime, episode, auto_connect_wait));
        advance (options.owner_lease_renew_interval);
        lease_access::heartbeat (runtime, clock_now.load ());
        ASSERT_TRUE (left.confirmation_settled ());
        ASSERT_TRUE (lease_access::recovery_terminal (runtime, episode, auto_connect_wait));
        EXPECT_FALSE (lease_access::snapshot (runtime)->outage);
        EXPECT_EQ ("accepted", confirmed.request ());
        EXPECT_EQ ("accepted", left.request ());
    }
}

TEST_P (StoreOutageRetention, OutageThatWaitsForOneObjectDoesNotStopTheHost)
{
    options.store_outage_retention = true;
    location_runtime_t runtime (store (), options, "waiting-outage");
    lease_access::clock (runtime, [&] { return clock_now.load (); });
    claim (runtime);
    recovery_object_t unread (store (), runtime, "waiting-outage", clock_now.load ());
    memory.failed_authority = unread.key.value;
    provider.failed_authority = std::string ("authority\0actor\0", 16) + unread.id;
    test::manual_internal_scheduler_t scheduler;
    // Entry Spot and timer queues have no Location record, so only the lease admits their work.
    auto other = std::make_shared<serial_execution_queue_t> (scheduler);
    other->set_execution_policy (runtime.execution_policy ());
    runtime
      .on_execution_discard ([] (auto) {}, {}, {},
                             [other] { other->execution_operation_changed (); })
      .result ()
      .value ();
    int descriptor_retries = 0;
    runtime.set_descriptor_renewal ([&] { ++descriptor_retries; }).result ().value ();
    scheduler.run_all ();
    advance (5s);
    lease_access::communication_failure (runtime);
    const auto episode = lease_access::snapshot (runtime)->outage;
    int calls = 0;
    ASSERT_TRUE (other->try_post ("stopped-by-the-deadline", [&] { ++calls; }));
    move_to (*lease_access::snapshot (runtime)->admission_deadline);
    detail::deadline_scheduler_test_access_t::advance_to (clock_now.load ());
    scheduler.run_all ();
    ASSERT_EQ (0, calls);

    lease_access::heartbeat (runtime, clock_now.load ());
    ASSERT_TRUE (lease_access::recovery_terminal (runtime, episode, auto_connect_wait));
    EXPECT_EQ (episode, lease_access::snapshot (runtime)->outage) << "one object is unconfirmed";
    scheduler.run_all ();
    EXPECT_EQ (1, calls) << "the renewed lease resumes the stopped work";
    EXPECT_EQ (1, descriptor_retries);
    memory.failed_authority.clear ();
    provider.failed_authority.clear ();
    other->cancel_pending ();
    scheduler.run_all ();
}

TEST_P (StoreOutageRetention, ClosedSpotStaysClosedInATransitionUntilItIsConfirmed)
{
    options.store_outage_retention = true;
    for (const bool new_token : {false, true}) {
        SCOPED_TRACE (::testing::Message () << "new_token=" << new_token);
        const auto id = "closed-in-transition-" + std::to_string (new_token);
        location_runtime_t runtime (store (), options, id);
        lease_access::clock (runtime, [&] { return clock_now.load (); });
        claim (runtime);
        recovery_object_t room (store (), runtime, id, clock_now.load (),
                                placement_object_kind_t::user_spot);
        int discards = 0;
        room.objects->configure_location_owner (runtime.execution_ended (), [&] { ++discards; });
        // A Spot timer takes the decision of its Spot.
        auto timer = std::make_shared<serial_execution_queue_t> (room.scheduler);
        timer->set_execution_policy (
          [spot = room.queue] (const auto &) { return spot->execution_status (); });
        int ticks = 0;
        advance (5s);
        lease_access::communication_failure (runtime);
        const auto episode = lease_access::snapshot (runtime)->outage;
        std::optional<location_owner_token_t> token;
        if (new_token) {
            // The transition began before the host got its new token.
            room.queue->begin_execution_transition (
              serial_execution_queue_t::execution_lane_t::node);
            token = claim_after_expiry (store (), runtime, clock_now);
        } else {
            // The renewal cannot read the Spot, so it is closed when the transition begins.
            move_to (*lease_access::snapshot (runtime)->admission_deadline);
            memory.failed_authority = room.key.value;
            provider.failed_authority = std::string ("authority\0spot\0", 15) + room.id;
            lease_access::heartbeat (runtime, clock_now.load ());
            ASSERT_TRUE (room.confirmation_settled ());
            EXPECT_EQ ("ShuttingDown", room.request ());
            room.queue->begin_execution_transition (
              serial_execution_queue_t::execution_lane_t::node);
        }
        ASSERT_TRUE (lease_access::recovery_terminal (runtime, episode, auto_connect_wait));
        ASSERT_EQ (episode, lease_access::snapshot (runtime)->outage);
        EXPECT_EQ ("ShuttingDown", room.request ()) << "a transition does not open the Spot";
        EXPECT_FALSE (timer->try_post ("tick", [&] { ++ticks; }));

        if (new_token) {
            // T passes in the transition. The Spot stays closed until its end discards it.
            move_to (episode->cutoff.load ());
            detail::deadline_scheduler_test_access_t::advance_to (clock_now.load ());
            ASSERT_TRUE (lease_access::recovery_terminal (runtime, episode, auto_connect_wait));
            EXPECT_FALSE (lease_access::snapshot (runtime)->outage) << "T ends the outage";
            EXPECT_EQ ("ShuttingDown", room.request ());
            EXPECT_EQ (0, discards);
        } else {
            // An application needs new work to report that its Spot can move, so a renewal of the
            // same token confirms the Spot inside the transition.
            memory.failed_authority.clear ();
            provider.failed_authority.clear ();
            advance (options.owner_lease_renew_interval);
            lease_access::heartbeat (runtime, clock_now.load ());
            ASSERT_TRUE (room.confirmation_settled ());
            ASSERT_TRUE (lease_access::recovery_terminal (runtime, episode, auto_connect_wait));
            EXPECT_FALSE (lease_access::snapshot (runtime)->outage);
            EXPECT_EQ ("accepted", room.request ());
            EXPECT_TRUE (timer->try_post ("tick", [&] { ++ticks; }));
        }
        ASSERT_TRUE (room.queue->settle_execution_transition ());
        room.objects->settle_execution (room.object, room.queue).result ().value ();
        EXPECT_EQ (new_token ? "refused" : "accepted", room.request ());
        EXPECT_EQ (new_token ? 1 : 0, discards);
        if (token)
            EXPECT_NE (token->lease_generation, room.stored ().owner.lease_generation);
        timer->cancel_pending ();
        room.scheduler.run_all ();
        EXPECT_EQ (new_token ? 0 : 1, ticks);
    }
}

TEST_P (StoreOutageRetention, DiscardedObjectStaysClosedBetweenItsTransitionAndTheJudgement)
{
    options.store_outage_retention = false;
    location_runtime_t runtime (store (), options, "judged-before-open");
    lease_access::clock (runtime, [&] { return clock_now.load (); });
    claim (runtime);
    recovery_object_t actor (store (), runtime, "judged-before-open", clock_now.load ());
    int discards = 0;
    actor.objects->configure_location_owner (runtime.execution_ended (), [&] { ++discards; });
    // The node lane has the Actor in a destroy when T passes and the token is renewed.
    actor.queue->begin_execution_transition (serial_execution_queue_t::execution_lane_t::node);
    advance (5s);
    lease_access::communication_failure (runtime);
    move_to (lease_access::snapshot (runtime)->outage->cutoff.load ());
    detail::deadline_scheduler_test_access_t::advance_to (clock_now.load ());
    for (int renewal = 0; renewal != 2; ++renewal) {
        advance (1ms);
        lease_access::heartbeat (runtime, clock_now.load ());
        ASSERT_FALSE (lease_access::snapshot (runtime)->outage);
    }
    ASSERT_TRUE (runtime.owner_lease_usable ());
    EXPECT_EQ ("ShuttingDown", actor.request ()) << "the discard only waits for the destroy";
    // The destroy fails, and the object lane is busy.
    auto release = stateful::stateful_object_runtime_test_access_t::hold_lane (*actor.objects);
    ASSERT_TRUE (actor.queue->settle_execution_transition ());
    auto settled = actor.objects->settle_execution (actor.object, actor.queue);
    EXPECT_EQ ("ShuttingDown", actor.request ()) << "nothing has judged the Actor yet";
    release.set_value ();
    settled.result ().value ();
    EXPECT_EQ ("refused", actor.request ());
    EXPECT_EQ (1, discards);
}

TEST_P (StoreOutageRetention, OutageDoesNotWaitForACommittedRelocationSource)
{
    options.store_outage_retention = true;
    location_runtime_t runtime (store (), options, "committed-source");
    lease_access::clock (runtime, [&] { return clock_now.load (); });
    claim (runtime);
    recovery_object_t source (store (), runtime, "committed-source", clock_now.load ());
    const auto attempt =
      source.objects->try_seal_relocation_aggregate ({source.object}).result ().value ();
    ASSERT_EQ (stateful::stateful_error_t::none, attempt.error);
    advance (5s);
    lease_access::communication_failure (runtime);
    const auto episode = lease_access::snapshot (runtime)->outage;
    ASSERT_EQ (stateful::stateful_error_t::none,
               source.objects->begin_relocation_boundary (attempt.seal.token).first);
    ASSERT_EQ (stateful::stateful_error_t::none,
               source.objects->finalize_relocation_cutover (attempt.seal.token).result ().value ());
    // The target owns the record now. The source keeps its own only to forward messages.
    auto moved = source.payload;
    ++moved.current_spot_generation;
    source.write (authority_put_t{encode_actor_authority_payload (moved)});
    move_to (*lease_access::snapshot (runtime)->admission_deadline);
    lease_access::heartbeat (runtime, clock_now.load ());
    ASSERT_TRUE (lease_access::recovery_terminal (runtime, episode, auto_connect_wait));
    EXPECT_FALSE (lease_access::snapshot (runtime)->outage);
    EXPECT_TRUE (source.objects->finalized_relocation_source (source.object.kind, source.object.key,
                                                              source.object.object_generation));
}

TEST_P (StoreOutageRetention, LateConfirmationOfTheOldTokenDoesNotCountForTheNewOne)
{
    options.store_outage_retention = true;
    location_runtime_t runtime (store (), options, "late-old-token");
    lease_access::clock (runtime, [&] { return clock_now.load (); });
    claim (runtime);
    recovery_object_t actor (store (), runtime, "late-old-token", clock_now.load ());
    advance (5s);
    lease_access::communication_failure (runtime);
    const auto episode = lease_access::snapshot (runtime)->outage;
    advance (1s);
    // The object lane is busy until the host has its new token, so the confirmation of the old
    // token starts later than the renewal that gave the token up.
    auto release = stateful::stateful_object_runtime_test_access_t::hold_lane (*actor.objects);
    lease_access::heartbeat (runtime, clock_now.load ());
    const auto token = claim_after_expiry (store (), runtime, clock_now);
    release.set_value ();
    ASSERT_TRUE (actor.confirmation_settled ());
    ASSERT_TRUE (lease_access::recovery_terminal (runtime, episode, auto_connect_wait));
    EXPECT_FALSE (lease_access::snapshot (runtime)->outage);
    EXPECT_EQ ("accepted", actor.request ());
    EXPECT_EQ (token.lease_generation, actor.stored ().owner.lease_generation);
}

TEST_P (StoreOutageRetention, OverlappingRelocationPreparationAndCloseKeepTheSpotRetained)
{
    registered_owner (true, true, -62);
}

TEST_P (StoreOutageRetention, RelocationPreparationDoesNotOpenAClosedSpot)
{
    registered_owner (true, true, -64);
}

TEST_P (StoreOutageRetention, CancelledCloseDoesNotOpenADiscardedSpot)
{
    registered_owner (true, false, -65);
}

TEST_P (StoreOutageRetention, NewOwnerTokenReachesAMemberConfirmedBehindItsSpotBoundary)
{
    registered_owner (true, true, -63);
}

TEST_P (StoreOutageRetention, RecoveryBeforeAdmissionDeadlineKeepsAnActorThatJoinsWhileConfirming)
{
    registered_owner (false, true, -26);
}

TEST_P (StoreOutageRetention, RecoveryAfterAdmissionDeadlineKeepsAnActorThatJoinsWhileConfirming)
{
    registered_owner (false, true, -27);
}

TEST_P (StoreOutageRetention, ReviewAdoptionExactFenceMatches)
{
    registered_owner (false, true, -20);
}
TEST_P (StoreOutageRetention, ReviewAdoptionExactFenceMismatchIsObjectLocal)
{
    registered_owner (false, true, -21);
}
TEST_P (StoreOutageRetention, ReviewDuplicateTerminalExactFenceMatches)
{
    registered_owner (false, true, -22);
}
TEST_P (StoreOutageRetention, ReviewDuplicateTerminalExactFenceMismatchIsObjectLocal)
{
    registered_owner (false, true, -23);
}

TEST_P (StoreOutageRetention, ReviewHeartbeatDoesNotWaitOrRestartExactRead)
{
    registered_owner (false, true, -14);
}
TEST_P (StoreOutageRetention, RuntimeStopDrainsRecoveryPreserveCas)
{
    registered_owner (false, true, -55);
}
TEST_P (StoreOutageRetention, RuntimeStopDrainsRecoveryExactRead)
{
    registered_owner (false, true, -56);
}
TEST_P (StoreOutageRetention, RuntimeStopDrainsRecoveryReadAfterCutoff)
{
    registered_owner (false, true, -57);
}

TEST_P (StoreOutageRetention, ReviewCutoffTerminatesReadBeforeEpisodeRelease)
{
    registered_owner (false, true, -15);
}
TEST_P (StoreOutageRetention, ReviewOnlyReadErrorsRetryOnNextRenew)
{
    registered_owner (false, true, -16);
}

TEST_P (StoreOutageRetention, ContendedOwnerSnapshotCannotDelayCutoff)
{
    for (bool retained : {false, true}) {
        options.store_outage_retention = retained;
        location_runtime_t runtime (store (), options,
                                    "contended-snapshot" + std::to_string (retained));
        lease_access::clock (runtime, [&] { return clock_now.load (); });
        claim (runtime);
        auto scheduler = std::make_shared<test::manual_internal_scheduler_t> ();
        auto node = test::runtime_failure_fixture<detail::spot_node_builder_state_t> ("contended");
        node->worker_executor = scheduler;
        detail::spot_node_runtime_t owner (node);
        location_lifecycle_t lifecycle (runtime);
        owner.bind_location_lifecycle (lifecycle);
        auto context = std::make_shared<detail::spot_context_state_t> ();
        context->node = node;
        context->lane_owner = node;
        context->serial_executor = scheduler;
        context->spot_id = spot_id_t ("contended-spot");
        context->mesh_name = "contended";
        context->node_rid = node_rid_t::from_string ("contended-node");
        node->spot_contexts_by_id.emplace ("contended-spot",
                                           detail::spot_context_access_t::create (context));
        const auto confirmed_at = clock_now.load ();
        ASSERT_TRUE (owner
                       .prepare_store_ready ({stateful::object_kind_t::user_spot, "contended-spot",
                                              1, 1, "contended", "contended-node"})
                       .result ()
                       .value ());
        auto gate = context->ensure_spot_serial_executor ()->spot_queue ();
        const auto cutoff = retained ? confirmed_at + 40s : confirmed_at + 25s;
        std::latch snapshot_entered (1), snapshot_released (1);
        auto source = std::async (std::launch::async, [&] {
            node->lane.run_sync ([&] {
                snapshot_entered.count_down ();
                snapshot_released.wait ();
            });
        });
        snapshot_entered.wait ();
        gate->confirm_execution_ready (confirmed_at);
        advance (5s);
        auto opening =
          std::async (std::launch::async, [&] { lease_access::communication_failure (runtime); });
        opening.get ();
        move_to (cutoff);
        detail::deadline_scheduler_test_access_t::advance_to (clock_now.load ());
        int calls = 0;
        EXPECT_TRUE (gate->try_post ("while-snapshot-owner-is-contended", [&] { ++calls; }));
        scheduler->run_all ();
        snapshot_released.count_down ();
        source.get ();
        EXPECT_EQ (0, calls);
        const auto episode = lease_access::snapshot (runtime)->outage;
        ASSERT_TRUE (episode);
        EXPECT_TRUE (episode->discarded.load ());
        gate->cancel_pending ();
        scheduler->run_all ();
        node->spot_contexts_by_id.clear ();
        context->node.reset ();
    }
}

TEST_P (StoreOutageRetention, ReadyPolicyRetainsItsOwnedPublication)
{
    auto runtime = std::make_unique<location_runtime_t> (store (), options, "policy-lifetime");
    lease_access::clock (*runtime, [&] { return clock_now.load (); });
    claim (*runtime);
    test::manual_internal_scheduler_t scheduler;
    auto gate = std::make_shared<serial_execution_queue_t> (scheduler);
    gate->set_execution_policy (runtime->execution_policy ());
    gate->confirm_execution_ready (clock_now.load ());
    advance (5s);
    lease_access::communication_failure (*runtime);
    const auto cutoff = lease_access::snapshot (*runtime)->outage->cutoff.load ();
    int calls = 0;
    ASSERT_TRUE (gate->try_post ("queued-before-location-owner-destruction", [&] { ++calls; }));
    runtime.reset ();
    move_to (cutoff);
    detail::deadline_scheduler_test_access_t::advance_to (clock_now.load ());
    EXPECT_FALSE (gate->try_post ("after-location-owner-destruction", [&] { ++calls; }));
    const auto rejected = gate->try_post_cancellable_async (
      "after-owner-cancellable", [] (auto complete) { complete ([] {}); }, [] {});
    ASSERT_FALSE (rejected);
    EXPECT_EQ (framework_error_kind_t::shutting_down, rejected.error_kind ());
    scheduler.run_all ();
    EXPECT_EQ (0, calls);
    gate->cancel_pending ();
    scheduler.run_all ();
}

TEST_P (StoreOutageRetention, CutoffAndScheduledLatchDoNotChangeAdmission)
{
    for (bool enabled : {false, true}) {
        options.store_outage_retention = enabled;
        location_runtime_t runtime (store (), options, enabled ? "enabled-owner" : "default-owner");
        lease_access::clock (runtime, [&] { return clock_now.load (); });
        claim (runtime);
        auto initial = lease_access::snapshot (runtime);
        advance (5s);
        lease_access::communication_failure (runtime);
        auto episode = lease_access::snapshot (runtime)->outage;
        ASSERT_TRUE (episode);
        EXPECT_EQ (clock_now.load (), episode->observed_at.load ());
        EXPECT_EQ (enabled ? initial->last_successful_lease->started_at + 40s
                           : *initial->admission_deadline,
                   episode->cutoff.load ());
        EXPECT_EQ (initial->admission_deadline,
                   lease_access::snapshot (runtime)->admission_deadline);
        move_to (episode->cutoff.load () - 1ms);
        detail::deadline_scheduler_test_access_t::advance_to (clock_now.load ());
        EXPECT_FALSE (episode->discarded.load ());
        EXPECT_EQ (lease_access::usable_at (runtime, clock_now.load ()),
                   clock_now.load () < *initial->admission_deadline);
        advance (1ms);
        detail::deadline_scheduler_test_access_t::advance_to (clock_now.load ());
        EXPECT_TRUE (episode->discarded.load ());
        EXPECT_EQ (initial->admission_deadline,
                   lease_access::snapshot (runtime)->admission_deadline);
        EXPECT_TRUE (lease_access::outage_discarded (runtime));
    }
}

TEST_P (StoreOutageRetention, NewClaimAndLateRenewCannotChangeOriginalEpisode)
{
    options.store_outage_retention = true;
    location_runtime_t runtime (store (), options, "outage-owner");
    lease_access::clock (runtime, [&] { return clock_now.load (); });
    claim (runtime);
    const auto original = lease_access::snapshot (runtime);
    advance (5s);
    lease_access::communication_failure (runtime);
    auto episode = lease_access::snapshot (runtime)->outage;
    ASSERT_TRUE (episode);
    auto token = *original->token;
    const auto store_now = *original->renewed_at;
    ++token.lease_generation;
    lease_access::accept (runtime, token, store_now + 30s, store_now, clock_now.load (), false);
    advance (1s);
    lease_access::accept (runtime, *original->token, store_now + 30s, store_now,
                          original->last_successful_lease->started_at + 1s, true);
    EXPECT_EQ (episode, lease_access::snapshot (runtime)->outage);
    EXPECT_EQ (original->last_successful_lease->started_at + 40s, episode->cutoff.load ());
    move_to (episode->cutoff.load ());
    // Even a recovery response delivered before the due callback cannot erase the latch.
    lease_access::accept (runtime, *original->token, store_now + 30s, store_now,
                          clock_now.load () - 1s, true, episode);
    EXPECT_TRUE (episode->discarded.load ());
    const auto retired = lease_access::snapshot (runtime);
    EXPECT_FALSE (retired->outage);
    ASSERT_EQ (1u, retired->discarded_outages.size ());
    EXPECT_EQ (episode, retired->discarded_outages.front ().lock ());
    EXPECT_EQ (original->last_successful_lease->started_at + 40s, episode->cutoff.load ());
    detail::deadline_scheduler_test_access_t::advance_to (clock_now.load ());
    EXPECT_TRUE (episode->discarded.load ());
}

TEST_P (StoreOutageRetention, ClaimAdvancesBaselineAndLateSuccessCannotMoveItBack)
{
    options.store_outage_retention = true;
    location_runtime_t runtime (store (), options, "outage-owner");
    lease_access::clock (runtime, [&] { return clock_now.load (); });
    claim (runtime);
    const auto initial = lease_access::snapshot (runtime);
    advance (5s);
    auto new_token = *initial->token;
    ++new_token.lease_generation;
    const auto claim_started_at = clock_now.load ();
    const auto store_now = *initial->renewed_at;
    lease_access::accept (runtime, new_token, store_now + 30s, store_now, claim_started_at, false);
    EXPECT_EQ (claim_started_at,
               lease_access::snapshot (runtime)->last_successful_lease->started_at);

    lease_access::accept (runtime, new_token, store_now + 30s, store_now,
                          initial->last_successful_lease->started_at, true);
    EXPECT_EQ (claim_started_at,
               lease_access::snapshot (runtime)->last_successful_lease->started_at);
    advance (1s);
    lease_access::communication_failure (runtime);
    const auto episode = lease_access::snapshot (runtime)->outage;
    ASSERT_TRUE (episode);
    EXPECT_EQ (claim_started_at + 40s, episode->cutoff.load ());
}

TEST_P (StoreOutageRetention, TimelySameOwnerRenewClosesEpisodeAndCancelsLatch)
{
    options.store_outage_retention = true;
    location_runtime_t runtime (store (), options, "outage-owner");
    lease_access::clock (runtime, [&] { return clock_now.load (); });
    claim (runtime);
    advance (5s);
    lease_access::communication_failure (runtime);
    auto snapshot = lease_access::snapshot (runtime);
    auto episode = snapshot->outage;
    ASSERT_TRUE (episode);
    const auto original_cutoff = episode->cutoff.load ();
    advance (1s);
    lease_access::accept (runtime, *snapshot->token, *snapshot->renewed_at + 30s,
                          *snapshot->renewed_at, clock_now.load (), true, episode);
    EXPECT_FALSE (lease_access::snapshot (runtime)->outage);
    move_to (original_cutoff);
    detail::deadline_scheduler_test_access_t::advance_to (clock_now.load ());
    EXPECT_FALSE (episode->discarded.load ());
    // A second episode uses the last successful renewal request, not the initial claim.
    lease_access::communication_failure (runtime);
    EXPECT_EQ (snapshot->outage->observed_at.load () + 1s + 40s,
               lease_access::snapshot (runtime)->outage->cutoff.load ());
}

TEST_P (StoreOutageRetention, ProviderErrorsOpenEpisodeAndActualRenewClosesIt)
{
    options.store_outage_retention = true;
    location_runtime_t runtime (store (), options, "outage-owner");
    lease_access::clock (runtime, [&] { return clock_now.load (); });
    claim (runtime);
    advance (5s);
    provider.fail = memory.fail = true;
    lease_access::heartbeat (runtime, clock_now.load ());
    auto episode = lease_access::snapshot (runtime)->outage;
    ASSERT_TRUE (episode);
    EXPECT_EQ (clock_now.load (), episode->observed_at.load ());
    const auto original_cutoff = episode->cutoff.load ();
    provider.fail = memory.fail = false;
    advance (1s);
    lease_access::heartbeat (runtime, clock_now.load ());
    EXPECT_FALSE (lease_access::snapshot (runtime)->outage);
    move_to (original_cutoff);
    detail::deadline_scheduler_test_access_t::advance_to (clock_now.load ());
    EXPECT_FALSE (episode->discarded.load ());
}

TEST_P (StoreOutageRetention, ConfirmationReadDoesNotRenewRetentionBaseline)
{
    options.store_outage_retention = true;
    location_runtime_t runtime (store (), options, "outage-owner");
    lease_access::clock (runtime, [&] { return clock_now.load (); });
    claim (runtime);
    auto initial = lease_access::snapshot (runtime);
    advance (5s);
    provider.fail_next_read = memory.fail_renew = true;
    lease_access::heartbeat (runtime, clock_now.load ());
    const auto snapshot = lease_access::snapshot (runtime);
    ASSERT_TRUE (snapshot->outage);
    EXPECT_TRUE (snapshot->healthy);
    EXPECT_EQ (initial->last_successful_lease->started_at,
               snapshot->last_successful_lease->started_at);
    EXPECT_EQ (initial->last_successful_lease->started_at + 40s, snapshot->outage->cutoff.load ());
    move_to (snapshot->outage->cutoff.load ());
    detail::deadline_scheduler_test_access_t::advance_to (clock_now.load ());
    EXPECT_TRUE (snapshot->outage->discarded.load ());
}

TEST_P (StoreOutageRetention, RenewTimeoutOpensEpisode)
{
    location_runtime_t runtime (store (), options, "outage-owner");
    lease_access::clock (runtime, [&] { return clock_now.load (); });
    claim (runtime);
    advance (5s);
    provider.hold_read = memory.hold_renew = true;
    lease_access::heartbeat (runtime, clock_now.load (), [&] {
        advance (options.owner_lease_renew_timeout);
        provider.resume.complete (result_t<void>::success ());
        memory.resume.complete (result_t<void>::success ());
    });
    auto episode = lease_access::snapshot (runtime)->outage;
    ASSERT_TRUE (episode);
    EXPECT_EQ (clock_now.load (), episode->observed_at.load ());
    move_to (episode->cutoff.load ());
    detail::deadline_scheduler_test_access_t::advance_to (clock_now.load ());
    EXPECT_TRUE (episode->discarded.load ());
}

TEST_P (StoreOutageRetention, ReadErrorAndReadTimeoutOpenEpisode)
{
    for (bool timeout : {false, true}) {
        location_runtime_t runtime (store (), options, timeout ? "timeout-owner" : "error-owner");
        lease_access::clock (runtime, [&] { return clock_now.load (); });
        claim (runtime);
        advance (5s);
        if (timeout) {
            provider.hold_read = memory.hold_read = true;
        } else {
            provider.fail = memory.fail = true;
        }
        lease_access::confirm (runtime, clock_now.load (), [&] {
            if (timeout) {
                advance (options.owner_lease_renew_timeout);
                provider.resume.complete (result_t<void>::success ());
                memory.resume.complete (result_t<void>::success ());
            }
        });
        auto episode = lease_access::snapshot (runtime)->outage;
        ASSERT_TRUE (episode);
        EXPECT_EQ (clock_now.load (), episode->observed_at.load ());
        provider.hold_read = memory.hold_read = false;
        provider.fail = memory.fail = false;
        move_to (episode->cutoff.load ());
        detail::deadline_scheduler_test_access_t::advance_to (clock_now.load ());
        EXPECT_TRUE (episode->discarded.load ());
    }
}

TEST_P (StoreOutageRetention, ConflictMissingAndStaleDoNotOpenEpisode)
{
    location_runtime_t runtime (store (), options, "outage-owner");
    lease_access::clock (runtime, [&] { return clock_now.load (); });
    claim (runtime);
    location_runtime_t conflict (store (), options, runtime.owner_id ());
    lease_access::clock (conflict, [&] { return clock_now.load (); });
    lease_access::heartbeat (conflict, clock_now.load ());
    EXPECT_FALSE (lease_access::snapshot (conflict)->outage);
    const auto token = *lease_access::snapshot (runtime)->token;
    store ().release_owner_lease (token).result ().value ();
    lease_access::confirm (runtime, clock_now.load ());
    EXPECT_FALSE (lease_access::snapshot (runtime)->outage);
    lease_access::heartbeat (runtime, clock_now.load ());
    EXPECT_FALSE (lease_access::snapshot (runtime)->outage);
}
} // namespace
} // namespace zlink::framework::runtime
