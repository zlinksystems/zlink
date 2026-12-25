/* SPDX-License-Identifier: Elastic-2.0 */

#include "../support/actor_maintenance_join_host_fixture.hpp"
#include "../support/actor_maintenance_join_packets.hpp"
#include "../support/locked_value.hpp"
#include "runtime/actors/actor_gateway_runtime.hpp"
#include "runtime/locations/authority_key_codec.hpp"
#include "runtime/locations/in_memory_store_providers.hpp"
#include "runtime/locations/location_record_fields.hpp"
#include "runtime/mesh/mesh_node_runtime.hpp"
#include "runtime/spots/spot_runtime.hpp"
#include <gtest/gtest.h>
#include <nlohmann/json.hpp>
#include <algorithm>
#include <atomic>

namespace zlink::framework::test::actor_maintenance_join
{
namespace
{
struct write_gate_t
{
    fw::task_t<void> hold ()
    {
        reached.complete (fw::result_t<void>::success ());
        return released.task ();
    }

    void release () { released.complete (fw::result_t<void>::success ()); }

    fw::task_completion_source_t<void> reached;
    fw::task_completion_source_t<void> released;
};

struct release_gate_t
{
    fw::task_completion_source_t<void> &released;

    ~release_gate_t () { released.complete (fw::result_t<void>::success ()); }
};

fw::store_key_t owner_lease_key (const std::string &owner_id)
{
    return {std::string ("owner-lease") + '\0' + owner_id};
}

const auto mesh_descriptor_prefix = std::string ("mesh-node") + '\0' + mesh_name + '\0';

class actor_destroy_store_t final : public fw::location_store_t
{
  public:
    fw::task_t<fw::store_read_result_t> read (fw::store_key_t key) override
    {
        const auto authority = authority_key.load ();
        // A Create reads the authority before it chooses a target (location runtime §6.1), at most
        // once more to release an ended record, and once to reserve. The fourth read is a reread.
        const bool rereading = authority && key.value == authority->value
                               && authority_reads.load () >= 0
                               && authority_reads.fetch_add (1) == 3;
        auto read = inner->read (std::move (key));
        if (rereading) {
            fw::detail::observe_task_terminal (
              read, [observed = reread_before_create_terminal] (const auto &result) {
                  if (result)
                      observed->complete (fw::result_t<bool>::success (true));
              });
        }
        return read;
    }

    fw::task_t<fw::store_write_result_t> write (fw::store_write_request_t request) override
    {
        const auto authority = authority_key.load ();
        const bool authority_put =
          authority && std::ranges::any_of (request.mutations, [&] (const auto &mutation) {
              const auto *put = std::get_if<fw::store_put_t> (&mutation);
              return put && put->key.value == authority->value;
          });
        if (authority_put && hold_next_authority_put
            && std::ranges::any_of (request.conditions,
                                    [&] (const auto &condition) {
                                        const auto *version =
                                          std::get_if<fw::store_version_condition_t> (&condition);
                                        return version && version->key.value == authority->value;
                                    })
            && hold_next_authority_put.exchange (false))
            co_await authority_put_gate.hold ();
        if (authority_put && reject_next_authority_put.exchange (false))
            co_return fw::store_write_corrupt_t{};
        if (authority && !pass_authority_deletes
            && std::ranges::any_of (request.mutations, [&] (const auto &mutation) {
                   const auto *remove = std::get_if<fw::store_delete_t> (&mutation);
                   return remove && remove->key.value == authority->value;
               })) {
            co_await authority_delete_gate.hold ();
            if (reject_delete)
                co_return fw::store_write_corrupt_t{};
        }
        if (const auto owner = republishing_owner.load ()) {
            static const auto descriptor_key =
              mesh_descriptor_prefix + zlink::routing_id_t::from (first_rid).to_hex ();
            for (const auto &mutation : request.mutations) {
                const auto *put = std::get_if<fw::store_put_t> (&mutation);
                if (!put)
                    continue;
                if (put->key.value == descriptor_key) {
                    namespace fields = fw::runtime::location_record_fields;
                    const auto record = nlohmann::json::parse (put->bytes);
                    if (record.at (fields::ownerId) == owner->owner_id
                        && record.at (fields::leaseGeneration)
                             != std::to_string (owner->lease_generation))
                        co_await descriptor_gate.hold ();
                }
                // The next heartbeat reaches this write after the publication has settled.
                if (descriptor_gate.released.task ().await_ready ()
                    && put->key.value == owner_lease_key (owner->owner_id).value)
                    owner_renewing.complete (fw::result_t<void>::success ());
            }
        }
        co_return co_await inner->write (std::move (request));
    }

    fw::task_t<fw::store_scan_result_t> scan (fw::store_scan_request_t request) override
    {
        if (hide_mesh_descriptors && request.prefix == mesh_descriptor_prefix)
            co_return fw::store_scan_page_t{};
        co_return co_await inner->scan (std::move (request));
    }

    std::shared_ptr<fw::location_store_t> inner =
      std::make_shared<fw::runtime::in_memory_location_store_t> ();
    locked_value_t<std::shared_ptr<const fw::store_key_t>> authority_key;
    std::atomic<int> authority_reads{-1};
    const std::shared_ptr<fw::task_completion_source_t<bool>> reread_before_create_terminal =
      fw::detail::make_task_completion_source<bool> ();
    std::atomic<bool> hide_mesh_descriptors{false};
    std::atomic<bool> hold_next_authority_put{false};
    std::atomic<bool> reject_next_authority_put{false};
    std::atomic<bool> pass_authority_deletes{false};
    std::atomic<bool> reject_delete{false};
    locked_value_t<std::shared_ptr<const fw::location_owner_token_t>> republishing_owner;
    write_gate_t authority_put_gate;
    write_gate_t authority_delete_gate;
    write_gate_t descriptor_gate;
    fw::task_completion_source_t<void> owner_renewing;
};

class ActorDestroyContract : public testing::Test
{
  protected:
    void SetUp () override
    {
        configure (owner, std::make_shared<observations_t> (), first_rid, store,
                   std::make_shared<fw::runtime::in_memory_relocation_store_t> ());
        owner.start ();
        ASSERT_TRUE (ready (owner));
        services = owner.app.advanced ().services ().build_provider ();
        manager = services->get_required<fw::actor_manager_t> ();
        const auto created = manager.get_or_create (fw::actor_id_t (actor_id), actor_type)
                               .async ()
                               .result_for (wait_budget);
        ASSERT_TRUE (created && *created);
        actor_reference = std::get<fw::actor_create_created_t> (created->value ()).actor;
        // An application reply confirms that the initial Entry handoff released the move seal.
        const auto probe = services->get_required<fw::actor_client_t> ()
                             .request (fw::actor_id_t (actor_id), probe_t{17})
                             .async<probe_t> ()
                             .result_for (wait_budget);
        ASSERT_TRUE (probe && *probe);
        ASSERT_EQ (probe->value ().value, 17);
        identify_authority ();
    }

    // Host shutdown removes the remaining authority row; a held Delete would block that sweep.
    void TearDown () override
    {
        store->reject_delete = false;
        store->authority_delete_gate.release ();
    }

    void identify_authority ()
    {
        const auto authority = services->get_required<fw::location_repository_t> ()
                                 .read_authority (fw::runtime::actor_authority_key (actor_id))
                                 .result ()
                                 .value ();
        before_destroy = std::get<fw::authority_snapshot_t> (authority);
        const auto scan = store->scan ({"", std::nullopt, 100}).result ().value ();
        for (const auto &entry : std::get<fw::store_scan_page_t> (scan).items)
            if (entry.value.version.value == before_destroy.store_version)
                store->authority_key.store (std::make_shared<const fw::store_key_t> (entry.key));
        ASSERT_TRUE (store->authority_key.load ());
    }

    fw::task_t<fw::store_write_result_t> end_owner_lease ()
    {
        return store->inner->write (
          {{}, {fw::store_delete_t{owner_lease_key (before_destroy.owner.owner_id)}}});
    }

    fw::task_t<fw::actor_create_result_t> contend_for_creation ()
    {
        store->authority_reads = 0;
        auto creating = manager.create (actor ().actor_id (), actor_type).async ();
        fw::detail::observe_task_terminal (
          creating, [observed = store->reread_before_create_terminal] (const auto &) {
              observed->complete (fw::result_t<bool>::success (false));
          });
        return creating;
    }

    void expect_authority_reread_before_completion (
      const fw::task_t<fw::actor_create_result_t> &creating)
    {
        const auto first = store->reread_before_create_terminal->task ().result_for (wait_budget);
        ASSERT_TRUE (first && *first) << "Exclusive Create neither reread authority nor completed";
        ASSERT_TRUE (first->value ())
          << "Exclusive Create completed before rereading authority, error kind "
          << static_cast<int> (creating.result ().error_kind ());
        EXPECT_FALSE (creating.await_ready ());
    }

    void expect_authority_missing_in_store ()
    {
        const auto key = store->authority_key.load ();
        const auto read = store->inner->read (*key).result_for (wait_budget);
        ASSERT_TRUE (read.has_value ()) << "Authority Store read did not finish";
        ASSERT_TRUE (*read) << "Authority Store read failed (error kind "
                            << static_cast<int> (read->error_kind ()) << ") "
                            << read->error ()->what ();
        EXPECT_TRUE (std::holds_alternative<fw::store_missing_t> (read->value ()))
          << "Authority key " << testing::PrintToString (key->value) << " remains at StoreVersion "
          << std::get<fw::store_found_t> (read->value ()).value.version.value;
    }

    std::shared_ptr<actor_destroy_store_t> store = std::make_shared<actor_destroy_store_t> ();
    host_t owner;
    std::optional<fw::service_provider_t> services;
    fw::actor_manager_t manager;
    const fw::actor_ref_t &actor () const { return *actor_reference; }
    std::optional<fw::actor_ref_t> actor_reference;
    fw::authority_snapshot_t before_destroy;
};
} // namespace

TEST_F (ActorDestroyContract, ActorSpotCanBeReadOnSpotLane)
{
    const auto registration =
      fw::detail::mesh_node_runtime_t::registrations (owner.app.advanced ().zlink ()).front ();
    const auto &node = registration->spot_state;
    const fw::detail::spot_node_runtime_t spots (node);
    const auto entry = spots.resolve_entry_spot_id ();
    ASSERT_TRUE (entry.has_value ());

    const auto actual = node->lane
                          .run ([&] {
                              EXPECT_TRUE (node->lane.is_on_lane ());
                              return spots.actor_spot (actor ());
                          })
                          .get ();
    EXPECT_EQ (entry, actual);
}

TEST_F (ActorDestroyContract, BoundSessionCanReadCleanupOnSpotLane)
{
    const auto registration =
      fw::detail::mesh_node_runtime_t::registrations (owner.app.advanced ().zlink ()).front ();
    const auto &node = registration->spot_state;
    auto session = services->get_required<fw::detail::actor_gateway_runtime_t> ()
                     .actor_context (actor ())
                     .bound_session ();
    const auto read_error = [&] {
        return node->lane
          .run ([&] {
              EXPECT_TRUE (node->lane.is_on_lane ());
              return session.send (view_t{1}).async ().result ().error_kind ();
          })
          .get ();
    };
    EXPECT_EQ (read_error (), fw::framework_error_kind_t::invalid_operation);

    store->pass_authority_deletes = true;
    const auto destroyed = manager.destroy (actor ()).result_for (wait_budget);
    ASSERT_TRUE (destroyed && *destroyed && destroyed->value ());
    EXPECT_EQ (read_error (), fw::framework_error_kind_t::not_found);
}

TEST_F (ActorDestroyContract, GetOrCreateWaitsForNewIncarnation)
{
    release_gate_t release{store->authority_delete_gate.released};
    const auto destroying = manager.destroy (actor ());
    ASSERT_TRUE (store->authority_delete_gate.reached.task ().result_for (wait_budget));
    const auto creating = manager.get_or_create (fw::actor_id_t (actor_id), actor_type).async ();
    EXPECT_FALSE (creating.result_for (100ms).has_value ());
    store->authority_delete_gate.release ();
    const auto destroyed = destroying.result_for (wait_budget);
    ASSERT_TRUE (destroyed && *destroyed && destroyed->value ());
    const auto created = creating.result_for (wait_budget);
    ASSERT_TRUE (created && *created);
    const auto *new_actor = std::get_if<fw::actor_create_created_t> (&created->value ());
    ASSERT_NE (new_actor, nullptr);
    EXPECT_GT (new_actor->actor.object_generation (), actor ().object_generation ());
}

TEST_F (ActorDestroyContract, ExclusiveCreateWaitsForNewIncarnation)
{
    release_gate_t release{store->authority_delete_gate.released};
    const auto destroying = manager.destroy (actor ());
    ASSERT_TRUE (store->authority_delete_gate.reached.task ().result_for (wait_budget));
    const auto creating = contend_for_creation ();
    ASSERT_NO_FATAL_FAILURE (expect_authority_reread_before_completion (creating));

    store->authority_delete_gate.release ();
    const auto destroyed = destroying.result_for (wait_budget);
    ASSERT_TRUE (destroyed && *destroyed && destroyed->value ());
    const auto created = creating.result_for (wait_budget);
    ASSERT_TRUE (created && *created);
    const auto *replacement = std::get_if<fw::actor_create_created_t> (&created->value ());
    ASSERT_NE (replacement, nullptr);
    EXPECT_GT (replacement->actor.object_generation (), actor ().object_generation ());
    const auto found = manager.find (actor ().actor_id ()).result_for (wait_budget);
    ASSERT_TRUE (found && *found && found->value ());
    EXPECT_EQ (found->value ()->actor_id (), replacement->actor.actor_id ());
    EXPECT_EQ (found->value ()->object_generation (), replacement->actor.object_generation ());
    EXPECT_EQ (found->value ()->node_rid ().value (), replacement->actor.node_rid ().value ());
    EXPECT_EQ (found->value ()->mesh_name (), replacement->actor.mesh_name ());
}

TEST_F (ActorDestroyContract, ExclusiveCreateWaitsForCreatingActorToBecomeReady)
{
    store->pass_authority_deletes = true;
    const auto destroyed = manager.destroy (actor ()).result_for (wait_budget);
    ASSERT_TRUE (destroyed && *destroyed && destroyed->value ());

    release_gate_t release{store->authority_put_gate.released};
    // Hold the CAS that publishes Ready. The first Create's reservation is already visible.
    store->hold_next_authority_put = true;
    const auto winner = manager.create (actor ().actor_id (), actor_type).async ();
    ASSERT_TRUE (store->authority_put_gate.reached.task ().result_for (wait_budget));
    const auto contender = contend_for_creation ();
    ASSERT_NO_FATAL_FAILURE (expect_authority_reread_before_completion (contender));

    store->authority_put_gate.release ();
    const auto created = winner.result_for (wait_budget);
    ASSERT_TRUE (created && *created);
    EXPECT_TRUE (std::holds_alternative<fw::actor_create_created_t> (created->value ()));
    const auto duplicate = contender.result_for (wait_budget);
    ASSERT_TRUE (duplicate);
    ASSERT_FALSE (*duplicate);
    EXPECT_EQ (duplicate->error_kind (), fw::framework_error_kind_t::already_exists);
}

TEST_F (ActorDestroyContract, ExclusiveCreateReturnsAlreadyExistsForReadyActor)
{
    const auto duplicate =
      manager.create (actor ().actor_id (), actor_type).async ().result_for (wait_budget);
    ASSERT_TRUE (duplicate);
    ASSERT_FALSE (*duplicate);
    EXPECT_EQ (duplicate->error_kind (), fw::framework_error_kind_t::already_exists);
}

TEST_F (ActorDestroyContract, FindOmitsClosingAuthority)
{
    release_gate_t release{store->authority_delete_gate.released};
    const auto destroying = manager.destroy (actor ());
    ASSERT_TRUE (store->authority_delete_gate.reached.task ().result_for (wait_budget));
    const auto authority = services->get_required<fw::location_repository_t> ()
                             .read_authority (fw::runtime::actor_authority_key (actor_id))
                             .result ()
                             .value ();
    const auto &closing = std::get<fw::authority_snapshot_t> (authority);
    const auto payload = fw::runtime::decode_canonical_authority_payload (closing.payload);
    ASSERT_TRUE (payload && !payload->body.empty ());
    EXPECT_EQ (payload->body.front (), std::byte{3});
    EXPECT_TRUE (closing.same_incarnation (before_destroy));
    EXPECT_EQ (closing.owner.lease_generation, before_destroy.owner.lease_generation);
    EXPECT_NE (closing.store_version, before_destroy.store_version);
    const auto found = manager.find (fw::actor_id_t (actor_id)).result_for (wait_budget);
    ASSERT_TRUE (found && *found);
    EXPECT_FALSE (found->value ().has_value ());
    store->authority_delete_gate.release ();
    const auto destroyed = destroying.result_for (wait_budget);
    ASSERT_TRUE (destroyed && *destroyed && destroyed->value ());
}

TEST_F (ActorDestroyContract, ClosingCasFailureRestoresActorAndAllowsDestroy)
{
    release_gate_t release{store->authority_delete_gate.released};
    // After Entry handoff, the first Put on this authority is the Closing CAS.
    store->reject_next_authority_put = true;
    const auto failed = manager.destroy (actor ()).result_for (wait_budget);
    ASSERT_TRUE (failed && !*failed);
    ASSERT_FALSE (store->reject_next_authority_put.load ());

    const auto authority = services->get_required<fw::location_repository_t> ()
                             .read_authority (fw::runtime::actor_authority_key (actor_id))
                             .result_for (wait_budget);
    ASSERT_TRUE (authority && *authority);
    const auto *ready = std::get_if<fw::authority_snapshot_t> (&authority->value ());
    ASSERT_NE (ready, nullptr);
    const auto payload = fw::runtime::decode_canonical_authority_payload (ready->payload);
    ASSERT_TRUE (payload && !payload->body.empty ());
    EXPECT_EQ (payload->body.front (), std::byte{0});
    EXPECT_EQ (ready->store_version, before_destroy.store_version);

    const auto probe = services->get_required<fw::actor_client_t> ()
                         .request (actor ().actor_id (), probe_t{23})
                         .async<probe_t> ()
                         .result_for (wait_budget);
    EXPECT_TRUE (probe && *probe && probe->value ().value == 23);

    store->authority_delete_gate.release ();
    const auto destroyed = manager.destroy (actor ()).result_for (wait_budget);
    ASSERT_TRUE (destroyed && *destroyed && destroyed->value ());
}

TEST_F (ActorDestroyContract, RequestDuringClosingCasIsUnavailableAndServedAfterCasFailure)
{
    release_gate_t release{store->authority_delete_gate.released};
    release_gate_t release_put{store->authority_put_gate.released};
    // After Entry handoff, the first Put on this authority is the Closing CAS.
    store->hold_next_authority_put = true;
    store->reject_next_authority_put = true;
    const auto destroying = manager.destroy (actor ());
    ASSERT_TRUE (store->authority_put_gate.reached.task ().result_for (wait_budget));

    auto &client = services->get_required<fw::actor_client_t> ();
    const auto during =
      client.request (actor ().actor_id (), probe_t{29}).async<probe_t> ().result_for (wait_budget);
    ASSERT_TRUE (during);
    ASSERT_FALSE (*during);
    EXPECT_EQ (during->error_kind (), fw::framework_error_kind_t::unavailable);

    store->authority_put_gate.release ();
    const auto failed = destroying.result_for (wait_budget);
    ASSERT_TRUE (failed && !*failed);
    const auto after =
      client.request (actor ().actor_id (), probe_t{31}).async<probe_t> ().result_for (wait_budget);
    ASSERT_TRUE (after && *after);
    EXPECT_EQ (after->value ().value, 31);
}

TEST_F (ActorDestroyContract, OwnerDestroyJoinsTerminal)
{
    release_gate_t release{store->authority_delete_gate.released};
    const auto first = manager.destroy (actor ());
    ASSERT_TRUE (store->authority_delete_gate.reached.task ().result_for (wait_budget));
    const auto second = manager.destroy (actor ());
    EXPECT_FALSE (second.result_for (100ms).has_value ());
    store->authority_delete_gate.release ();
    const auto first_result = first.result_for (wait_budget);
    const auto second_result = second.result_for (wait_budget);
    ASSERT_TRUE (first_result && *first_result && first_result->value ());
    ASSERT_TRUE (second_result && *second_result && second_result->value ());
}

TEST_F (ActorDestroyContract, OwnerDestroyJoinsFailedTerminal)
{
    release_gate_t release{store->authority_delete_gate.released};
    store->reject_delete = true;
    const auto first = manager.destroy (actor ());
    ASSERT_TRUE (store->authority_delete_gate.reached.task ().result_for (wait_budget));
    const auto second = manager.destroy (actor ());
    EXPECT_FALSE (second.result_for (100ms).has_value ());
    store->authority_delete_gate.release ();
    const auto failed = first.result_for (wait_budget);
    const auto joined = second.result_for (wait_budget);
    const auto later = manager.destroy (actor ()).result_for (wait_budget);
    ASSERT_TRUE (failed && !*failed);
    ASSERT_TRUE (joined && !*joined);
    ASSERT_TRUE (later && !*later);
    EXPECT_EQ (joined->error_kind (), failed->error_kind ());
    EXPECT_EQ (later->error_kind (), failed->error_kind ());
    const auto found = manager.find (fw::actor_id_t (actor_id)).result_for (wait_budget);
    ASSERT_TRUE (found && *found);
    EXPECT_FALSE (found->value ().has_value ());
}

TEST_F (ActorDestroyContract, OwnTurnReturnsAfterClosingAndOwnerJoinsTerminal)
{
    const auto registration =
      fw::detail::mesh_node_runtime_t::registrations (owner.app.advanced ().zlink ()).front ();
    const auto returned = fw::detail::make_task_completion_source<void> ();
    const auto finish_turn = fw::detail::make_task_completion_source<void> ();
    release_gate_t release_turn{*finish_turn};
    release_gate_t release_delete{store->authority_delete_gate.released};
    const auto turn =
      fw::detail::spot_node_runtime_t (registration->spot_state)
        .run_actor_turn (
          actor (),
          [manager = manager, ref = actor (), returned,
           finish_turn] (fw::actor_t &, std::stop_token) mutable -> fw::task_t<fw::result_t<bool>> {
              const auto destroyed = co_await manager.destroy (ref);
              returned->complete (fw::result_t<void>::success ());
              co_await finish_turn->task ();
              co_return fw::result_t<bool>::success (destroyed);
          });
    ASSERT_TRUE (returned->task ().result_for (wait_budget));
    const auto found = manager.find (fw::actor_id_t (actor_id)).result_for (wait_budget);
    ASSERT_TRUE (found && *found);
    EXPECT_FALSE (found->value ().has_value ());
    EXPECT_FALSE (store->authority_delete_gate.reached.task ().await_ready ());
    const auto second = manager.destroy (actor ());
    EXPECT_FALSE (second.result_for (100ms).has_value ());
    finish_turn->complete (fw::result_t<void>::success ());
    const auto turn_result = turn.result_for (wait_budget);
    ASSERT_TRUE (turn_result && *turn_result && turn_result->value ()
                 && turn_result->value ().value ());
    ASSERT_TRUE (store->authority_delete_gate.reached.task ().result_for (wait_budget));
    store->authority_delete_gate.release ();
    const auto second_result = second.result_for (wait_budget);
    ASSERT_TRUE (second_result && *second_result && second_result->value ());
}

TEST_F (ActorDestroyContract, RemoteDestroyWaitsForOwnerAuthorityRemoval)
{
    host_t caller;
    configure (caller, std::make_shared<observations_t> (), second_rid, store,
               std::make_shared<fw::runtime::in_memory_relocation_store_t> ());
    caller.start ();
    ASSERT_TRUE (ready (caller));
    auto caller_services = caller.app.advanced ().services ().build_provider ();
    ASSERT_TRUE (peer_ready (caller_services.get_required<fw::route_mesh_runtime_t> (), first_rid));
    auto &remote = caller_services.get_required<fw::actor_manager_t> ();
    release_gate_t release{store->authority_delete_gate.released};
    const auto pending = remote.destroy (actor ());
    ASSERT_TRUE (store->authority_delete_gate.reached.task ().result_for (wait_budget));
    const auto found = manager.find (fw::actor_id_t (actor_id)).result_for (wait_budget);
    ASSERT_TRUE (found && *found);
    EXPECT_FALSE (found->value ().has_value ());
    const auto owner_destroy = manager.destroy (actor ());
    EXPECT_FALSE (owner_destroy.result_for (100ms).has_value ());
    store->authority_delete_gate.release ();
    const auto removed = pending.result_for (wait_budget);
    const auto owner_result = owner_destroy.result_for (wait_budget);
    ASSERT_TRUE (removed && *removed && removed->value ());
    ASSERT_TRUE (owner_result && *owner_result && owner_result->value ());
}

TEST_F (ActorDestroyContract, RemoteDestroyReleasesClosingAfterOwnerLeaseEnds)
{
    host_t caller;
    configure (caller, std::make_shared<observations_t> (), second_rid, store,
               std::make_shared<fw::runtime::in_memory_relocation_store_t> ());
    caller.start ();
    ASSERT_TRUE (ready (caller));
    auto caller_services = caller.app.advanced ().services ().build_provider ();
    ASSERT_TRUE (peer_ready (caller_services.get_required<fw::route_mesh_runtime_t> (), first_rid));
    auto &remote = caller_services.get_required<fw::actor_manager_t> ();
    release_gate_t release{store->authority_delete_gate.released};
    const auto pending = remote.destroy (actor ());
    // The owner published Closing and stops before removing the authority.
    ASSERT_TRUE (store->authority_delete_gate.reached.task ().result_for (wait_budget));
    store->pass_authority_deletes = true;
    // End the owner lease as if the owner process stopped.
    const auto ended = end_owner_lease ().result_for (wait_budget);
    ASSERT_TRUE (ended && *ended);

    const auto removed = pending.result_for (wait_budget);
    ASSERT_TRUE (removed && *removed && removed->value ());
    expect_authority_missing_in_store ();
}

TEST_F (ActorDestroyContract, OwnerDescriptorRepublicationDoesNotHideAuthorityRemoval)
{
    host_t caller;
    configure (caller, std::make_shared<observations_t> (), second_rid, store,
               std::make_shared<fw::runtime::in_memory_relocation_store_t> ());
    caller.start ();
    ASSERT_TRUE (ready (caller));
    auto caller_services = caller.app.advanced ().services ().build_provider ();
    ASSERT_TRUE (peer_ready (caller_services.get_required<fw::route_mesh_runtime_t> (), first_rid));
    auto &remote = caller_services.get_required<fw::actor_manager_t> ();
    release_gate_t release_delete{store->authority_delete_gate.released};
    release_gate_t release_descriptor{store->descriptor_gate.released};
    const auto pending = remote.destroy (actor ());
    ASSERT_TRUE (store->authority_delete_gate.reached.task ().result_for (wait_budget));

    store->pass_authority_deletes = true;
    store->republishing_owner.store (
      std::make_shared<const fw::location_owner_token_t> (before_destroy.owner));
    const auto ended = end_owner_lease ().result_for (wait_budget);
    ASSERT_TRUE (ended && *ended);
    ASSERT_TRUE (std::holds_alternative<fw::store_write_applied_t> (ended->value ()));
    ASSERT_TRUE (store->descriptor_gate.reached.task ().result_for (wait_budget));
    const auto removed = pending.result_for (wait_budget);
    ASSERT_TRUE (removed && *removed && removed->value ());

    auto &repository = services->get_required<fw::location_repository_t> ();
    const auto key = fw::runtime::actor_authority_key (actor_id);
    const auto closed = repository.read_authority (key).result_for (wait_budget);
    ASSERT_TRUE (closed.has_value ());
    ASSERT_FALSE (*closed);
    EXPECT_EQ (closed->error_kind (), fw::framework_error_kind_t::unavailable);
    ASSERT_NE (closed->error (), nullptr);
    expect_authority_missing_in_store ();

    store->descriptor_gate.release ();
    ASSERT_TRUE (store->owner_renewing.task ().result_for (wait_budget));
    const auto reopened = repository.read_authority (key).result_for (wait_budget);
    ASSERT_TRUE (reopened.has_value ());
    ASSERT_TRUE (*reopened) << "Authority read after republication failed (error kind "
                            << static_cast<int> (reopened->error_kind ()) << ") "
                            << reopened->error ()->what ();
    EXPECT_TRUE (std::holds_alternative<fw::authority_missing_t> (reopened->value ()));
}

TEST_F (ActorDestroyContract, RemoteDestroyWithoutAdmittedOwnerIsUnavailable)
{
    // Keep the Actor authority readable while preventing either host from discovering its peer.
    store->hide_mesh_descriptors = true;
    host_t caller;
    auto &options = caller.app.add_zlink_framework ();
    caller.app.logging ().use_file (std::string (second_rid) + ".flow");
    options.configure_dispatch ().message_flow (fw::message_flow_log_mode_t::detailed);
    options.configure_locations ().owner_lease_renew_interval = 10ms;
    options.configure_locations ().owner_lease_fencing_margin = 1ms;
    options.add_location_store (store);
    options.add_route_mesh (mesh_name)
      .set_object_role (fw::object_role_t::client)
      .set_routing_id (zlink::routing_id_t::from (second_rid))
      .listen ("tcp://127.0.0.1:0")
      .set_default_request_timeout (wait_budget);
    caller.start ();
    ASSERT_TRUE (ready (caller));
    auto caller_services = caller.app.advanced ().services ().build_provider ();
    auto &routes = caller_services.get_required<fw::route_mesh_runtime_t> ();
    ASSERT_EQ (routes.snapshot (mesh_name)->ready_peer_count, 0u);

    release_gate_t release{store->authority_delete_gate.released};
    auto &remote = caller_services.get_required<fw::actor_manager_t> ();
    const auto deadline = std::chrono::steady_clock::now () + wait_budget;
    const auto destroyed = remote.destroy (actor ()).result_for (wait_budget);
    ASSERT_TRUE (destroyed && !*destroyed);
    EXPECT_LT (std::chrono::steady_clock::now (), deadline);
    EXPECT_EQ (destroyed->error_kind (), fw::framework_error_kind_t::unavailable);
    // A disconnected binding can also produce Unavailable after a submission attempt.
    ASSERT_NE (destroyed->error (), nullptr);
    EXPECT_STREQ (destroyed->error ()->what (), "Actor owner is not RouteMesh-admitted");

    const auto authority = services->get_required<fw::location_repository_t> ()
                             .read_authority (fw::runtime::actor_authority_key (actor_id))
                             .result_for (wait_budget);
    ASSERT_TRUE (authority && *authority);
    const auto *current = std::get_if<fw::authority_snapshot_t> (&authority->value ());
    ASSERT_NE (current, nullptr);
    EXPECT_EQ (current->store_version, before_destroy.store_version);

    const auto probe = services->get_required<fw::actor_client_t> ()
                         .request (actor ().actor_id (), probe_t{23})
                         .async<probe_t> ()
                         .result_for (wait_budget);
    ASSERT_TRUE (probe && *probe);
    EXPECT_EQ (probe->value ().value, 23);
}

TEST_F (ActorDestroyContract, StaleRefCannotDestroyReplacement)
{
    store->authority_delete_gate.release ();
    const auto destroyed = manager.destroy (actor ()).result_for (wait_budget);
    ASSERT_TRUE (destroyed && *destroyed && destroyed->value ());
    const auto missing = manager.destroy (actor ()).result_for (wait_budget);
    ASSERT_TRUE (missing && *missing);
    EXPECT_FALSE (missing->value ());
    const auto created = manager.get_or_create (fw::actor_id_t (actor_id), actor_type)
                           .async ()
                           .result_for (wait_budget);
    ASSERT_TRUE (created && *created);
    const auto replacement = std::get<fw::actor_create_created_t> (created->value ()).actor;
    ASSERT_GT (replacement.object_generation (), actor ().object_generation ());
    const auto stale = manager.destroy (actor ()).result_for (wait_budget);
    ASSERT_TRUE (stale);
    ASSERT_FALSE (*stale);
    EXPECT_EQ (stale->error_kind (), fw::framework_error_kind_t::invalid_operation);
    const auto found = manager.find (fw::actor_id_t (actor_id)).result_for (wait_budget);
    ASSERT_TRUE (found && *found && found->value ());
    EXPECT_EQ (found->value ()->object_generation (), replacement.object_generation ());
}
} // namespace zlink::framework::test::actor_maintenance_join
