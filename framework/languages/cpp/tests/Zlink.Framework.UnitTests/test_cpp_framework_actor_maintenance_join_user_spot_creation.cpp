/* SPDX-License-Identifier: Elastic-2.0 */

#include "../support/owner_lease_options.hpp"
#include "../support/spot_authority_fixture.hpp"
#include "../support/actor_maintenance_join_host_fixture.hpp"
#include "../support/actor_maintenance_join_packets.hpp"
#include "runtime/locations/in_memory_store_providers.hpp"
#include "runtime/locations/live_location_reader.hpp"
#include "runtime/locations/store_location_resolvers.hpp"
#include "../support/owner_lease_time_store.hpp"
#include "../support/location_reclaim_clock.hpp"
#include "runtime/locations/authority_key_codec.hpp"
#include "runtime/locations/provider_location_repository.hpp"
#include "runtime/diagnostics/flow_context.hpp"
#include "runtime/execution/actor_execution_context.hpp"
#include <zlink/framework.hpp>
#include <gtest/gtest.h>
#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstdint>
#include <future>
#include <memory>
#include <mutex>
#include <optional>
#include <stdexcept>
#include <string>
#include <utility>
#include <variant>
#include <vector>

namespace zlink::framework::test::actor_maintenance_join
{
TEST (ActorDirectRequest, CachedIdReachesRecreatedActorOnTheSameOwner)
{
    auto evidence = std::make_shared<observations_t> ();
    auto store = std::make_shared<fw::runtime::in_memory_location_store_t> ();
    auto relocations = std::make_shared<fw::runtime::in_memory_relocation_store_t> ();
    host_t owner, caller;
    configure (owner, evidence, "recreated-owner", store, relocations);
    owner.start ();
    ASSERT_TRUE (ready (owner));
    auto owner_services = owner.app.advanced ().services ().build_provider ();
    auto &actors = owner_services.get_required<fw::actor_manager_t> ();
    ASSERT_TRUE (actors.get_or_create (fw::actor_id_t (actor_id), actor_type).async ().result ());
    const auto previous = actors.find (fw::actor_id_t (actor_id)).result ();
    ASSERT_TRUE (previous);
    ASSERT_TRUE (previous.value ());
    auto &options = caller.app.add_zlink_framework ();
    options.configure_locations ().owner_lease_renew_interval = std::chrono::milliseconds (10);
    options.configure_locations ().owner_lease_fencing_margin =
      zlink::framework::test::short_owner_lease_fencing_margin;
    options.add_location_store (store);
    options.add_relocation_store (relocations);
    caller.app.logging ().use_file ("recreated-client.flow");
    options.configure_dispatch ().message_flow (fw::message_flow_log_mode_t::detailed);
    options.add_route_mesh (mesh_name)
      .set_object_role (fw::object_role_t::client)
      .set_routing_id (zlink::routing_id_t::from ("recreated-client"))
      .listen ("tcp://127.0.0.1:0");
    caller.start ();
    ASSERT_TRUE (ready (caller));
    auto client_services = caller.app.advanced ().services ().build_provider ();
    auto &client = client_services.get_required<fw::actor_client_t> ();
    const auto first = client.request (fw::actor_id_t (actor_id), probe_t{instance_probe})
                         .timeout (wait_budget)
                         .async<probe_t> ()
                         .result ();
    ASSERT_TRUE (first);
    ASSERT_TRUE (actors.destroy (*previous.value ()).result ().value ());
    ASSERT_TRUE (actors.get_or_create (fw::actor_id_t (actor_id), actor_type).async ().result ());
    const auto current = actors.find (fw::actor_id_t (actor_id)).result ();
    ASSERT_TRUE (current);
    ASSERT_TRUE (current.value ());
    ASSERT_NE (previous.value ()->object_generation (), current.value ()->object_generation ());
    ASSERT_EQ (previous.value ()->node_rid ().value (), current.value ()->node_rid ().value ());
    ASSERT_TRUE (
      client.send (fw::actor_id_t (actor_id), record_t{instance_probe}).async ().result ());
    {
        std::unique_lock lock (evidence->mutex);
        ASSERT_TRUE (evidence->changed.wait_for (lock, wait_budget,
                                                 [&] { return !evidence->recorded.empty (); }));
        EXPECT_NE (evidence->recorded.front (), first.value ().value);
    }
    const auto second = client.request (fw::actor_id_t (actor_id), probe_t{instance_probe})
                          .timeout (wait_budget)
                          .async<probe_t> ()
                          .result ();
    ASSERT_TRUE (second);
    EXPECT_NE (first.value ().value, second.value ().value);
    {
        std::lock_guard lock (evidence->mutex);
        EXPECT_EQ (evidence->recorded.front (), second.value ().value);
    }
}

TEST (UserSpotCreation, ExistingReadyDoesNotRequireNewCapacity)
{
    auto evidence = std::make_shared<observations_t> ();
    auto store = std::make_shared<fw::runtime::in_memory_location_store_t> ();
    auto relocations = std::make_shared<fw::runtime::in_memory_relocation_store_t> ();
    host_t host;
    configure (host, evidence, first_rid, store, relocations, default_follow_duration, 1);
    host.start ();
    ASSERT_TRUE (ready (host));
    auto services = host.app.advanced ().services ().build_provider ();
    auto &spots = services.get_required<fw::spot_manager_t> ();
    const auto created = spots.get_or_create (fw::spot_id_t ("capacity-room"), room_type)
                           .timeout (wait_budget)
                           .async ()
                           .result ();
    ASSERT_TRUE (created);
    ASSERT_EQ (created.value ().state, fw::spot_create_state_t::created);
    auto &resolver = services.get_required<fw::runtime::store_location_resolvers_t> ();
    const auto descriptors = resolver.list_live_mesh_nodes (mesh_name).result ();
    ASSERT_TRUE (descriptors);
    ASSERT_EQ (descriptors.value ().size (), 1u);
    const auto &types = descriptors.value ().front ().capacity.spot_types;
    const auto full = std::find_if (types.begin (), types.end (), [] (const auto &type) {
        return type.object_kind == fw::placement_object_kind_t::user_spot
               && type.stable_type == room_type;
    });
    ASSERT_NE (full, types.end ());
    ASSERT_EQ (full->usage.limit, 1);
    ASSERT_EQ (full->usage.active, 1u);
    ASSERT_EQ (full->usage.reserved, 0u);
    const auto other = spots.get_or_create (fw::spot_id_t ("another-capacity-room"), room_type)
                         .timeout (wait_budget)
                         .async ()
                         .result ();
    ASSERT_FALSE (other);
    EXPECT_EQ (other.error_kind (), fw::framework_error_kind_t::unavailable);
    const auto existing = spots.get_or_create (fw::spot_id_t ("capacity-room"), room_type)
                            .timeout (wait_budget)
                            .async ()
                            .result ();
    ASSERT_TRUE (existing) << (existing.error () ? existing.error ()->what () : "no error");
    EXPECT_EQ (existing.value ().state, fw::spot_create_state_t::existing);
    EXPECT_EQ (existing.value ().spot.spot_id (), created.value ().spot.spot_id ());
    EXPECT_EQ (existing.value ().spot.object_generation (),
               created.value ().spot.object_generation ());
    EXPECT_EQ (existing.value ().spot.mesh_name (), created.value ().spot.mesh_name ());
    EXPECT_EQ (existing.value ().spot.node_rid ().value (),
               created.value ().spot.node_rid ().value ());
    std::lock_guard lock (evidence->mutex);
    EXPECT_EQ (evidence->room_factories, 1);
}


enum class user_spot_authority_case_t
{
    expired_ready,
    expired_retained,
    creating_target_ended
};

void user_spot_authority_qualification (user_spot_authority_case_t scenario)
{
    using namespace fw::runtime;
    const bool creating = scenario == user_spot_authority_case_t::creating_target_ended;
    const bool retained = scenario == user_spot_authority_case_t::expired_retained;
    auto inner = std::make_shared<in_memory_location_store_t> ();
    provider_location_repository_t original (*inner);
    original.configure_release_wait (std::chrono::milliseconds::zero ());
    constexpr auto owner_lease_ttl = 60s;
    const auto claimed =
      original.claim_owner_lease ("expired-ready-owner", owner_lease_ttl).result ();
    ASSERT_TRUE (claimed);
    const auto owner = std::get<fw::owner_lease_claimed_t> (claimed.value ()).token;
    fw::mesh_node_descriptor_t descriptor;
    descriptor.mesh_name = mesh_name;
    descriptor.rid = zlink::routing_id_t::from ("expired-ready-target");
    descriptor.lifecycle_generation = 1;
    descriptor.descriptor_revision = 1;
    descriptor.endpoint = "tcp://127.0.0.1:7001";
    descriptor.owner_id = owner.owner_id;
    descriptor.lease_generation = owner.lease_generation;
    descriptor.object_role = fw::object_role_t::server;
    descriptor.state = fw::framework_runtime_state_t::serving;
    descriptor.security_identity = "expired-ready-target";
    descriptor.entry_spot_id = "expired-ready-entry";
    descriptor.object_capabilities.push_back ({fw::placement_object_kind_t::user_spot, room_type,
                                               fw::maintenance_policy_kind_t::disabled, false, 1});
    descriptor.capacity.spots.limit = 1;
    descriptor.capacity.spot_types.push_back (
      {fw::placement_object_kind_t::user_spot, room_type, {0, 0, 1}});
    ASSERT_EQ (original.update_mesh_node (descriptor, fw::location_write_intent_t::new_claim)
                 .result ()
                 .value ()
                 .status,
               fw::location_write_status_t::stored);
    fw::object_reserve_request_t request;
    request.key = {fw::placement_object_kind_t::user_spot, "expired-ready-room"};
    request.intent.stable_type = room_type;
    request.target = {mesh_name, fw::node_rid_t::from_string (descriptor.rid.to_string ()), 1,
                      owner};
    request.capacity_bundle = {
      0, 1, fw::spot_type_capacity_delta_t{fw::placement_object_kind_t::user_spot, room_type, 1}};
    request.creating_payload = zlink::framework::test::spot_authority_fixture (request, true);
    const auto reservation = original.reserve (request).result ();
    ASSERT_TRUE (reservation);
    const auto *reserved = std::get_if<fw::object_reserved_t> (&reservation.value ());
    ASSERT_NE (reserved, nullptr);
    if (creating) {
        ASSERT_EQ (original.remove_mesh_node ({descriptor.mesh_name, descriptor.rid}, owner)
                     .result ()
                     .value (),
                   fw::location_write_status_t::stored);
    } else {
        const auto payload = encode_user_spot_authority_payload (user_spot_authority_payload_t{
          .state = user_spot_authority_state_t::ready,
          .stable_type = room_type,
          .spot_id = request.key.global_id,
          .owner_id = owner.owner_id,
          .owner_lease_generation = static_cast<std::uint64_t> (owner.lease_generation),
          .mesh_name = mesh_name,
          .node_rid = request.target.node_rid,
          .node_generation = 1});
        const auto committed = original.commit ({request.key, reserved->fence, payload}).result ();
        ASSERT_TRUE (committed);
        ASSERT_TRUE (std::holds_alternative<fw::object_committed_t> (committed.value ()));
    }
    std::shared_ptr<fw::location_store_t> view = inner;
    std::shared_ptr<fw::tests::owner_lease_time_store_t> clock;
    if (!creating) {
        clock = std::make_shared<fw::tests::owner_lease_time_store_t> (
          *inner, owner.owner_id,
          fw::tests::owner_lease_time_store_t::lease_view_t::clock_advanced);
        clock->advance_store_clock (owner_lease_ttl + 1s);
        const auto lease_key = std::string ("owner-lease") + '\0' + owner.owner_id;
        const auto lease_read = clock->read ({lease_key}).result ();
        ASSERT_TRUE (lease_read);
        const auto *lease = std::get_if<fw::store_found_t> (&lease_read.value ());
        ASSERT_NE (lease, nullptr);
        ASSERT_TRUE (lease->value.expires_at);
        EXPECT_LT (*lease->value.expires_at, lease->value.store_now);
        view = clock;
    }
    auto evidence = std::make_shared<observations_t> ();
    host_t host;
    // Only the state-preserving case has an eligible placement target.
    configure (host, evidence, first_rid, view, std::make_shared<in_memory_relocation_store_t> (),
               default_follow_duration, 1, retained, entry_kind_t::member, retained ? 1 : 0);
    {
        auto &locations = host.app.add_zlink_framework ().configure_locations ();
        locations.owner_lease_ttl = 180s;
        locations.owner_isolation_timeout = 210s;
        locations.owner_lease_fencing_margin =
          std::chrono::milliseconds ((210'000 + 2'000'000 + 1998) / 1999);
    }
    host.start ();
    ASSERT_TRUE (ready (host));
    auto services = host.app.advanced ().services ().build_provider ();
    auto &source_repository = services.get_required<fw::location_repository_t> ();
    live_location_reader_t source_lease_view (source_repository);
    const auto owner_live = source_lease_view.owner_available (owner).result ();
    ASSERT_TRUE (owner_live);
    ASSERT_EQ (owner_live.value (), creating);
    const auto observed =
      source_repository.read_authority (spot_authority_key (request.key.global_id)).result ();
    ASSERT_TRUE (observed);
    ASSERT_TRUE (std::holds_alternative<fw::authority_snapshot_t> (observed.value ()));
    fw::location_reclaim_test_access_t reclaim_clock;
    reclaim_clock.bind (source_repository);
    if (!creating) {
        const auto waiting = services.get_required<fw::spot_manager_t> ()
                               .get_or_create (request.key.global_id, room_type)
                               .timeout (wait_budget)
                               .async ()
                               .result ();
        ASSERT_FALSE (waiting);
        EXPECT_EQ (waiting.error_kind (), fw::framework_error_kind_t::unavailable);
        const auto unchanged =
          source_repository.read_authority (spot_authority_key (request.key.global_id)).result ();
        ASSERT_TRUE (unchanged);
        ASSERT_TRUE (std::holds_alternative<fw::authority_snapshot_t> (unchanged.value ()));
        EXPECT_EQ (std::get<fw::authority_snapshot_t> (unchanged.value ()).store_version,
                   std::get<fw::authority_snapshot_t> (observed.value ()).store_version);
        reclaim_clock.advance_monotonic (35s);
        clock->advance_store_clock (35s);
    }
    const auto result = services.get_required<fw::spot_manager_t> ()
                          .get_or_create (request.key.global_id, room_type)
                          .timeout (wait_budget)
                          .async ()
                          .result ();
    const auto current =
      original.read_authority (fw::runtime::spot_authority_key (request.key.global_id)).result ();
    ASSERT_TRUE (current);
    if (retained) {
        ASSERT_TRUE (result) << (result.error () ? result.error ()->what () : "no error");
        EXPECT_EQ (result.value ().state, fw::spot_create_state_t::created);
        EXPECT_GT (result.value ().spot.object_generation (), reserved->fence.object_generation);
        const auto *next = std::get_if<fw::authority_snapshot_t> (&current.value ());
        ASSERT_NE (next, nullptr);
        EXPECT_EQ (next->object_generation, result.value ().spot.object_generation ());
    } else {
        ASSERT_FALSE (result);
        EXPECT_EQ (result.error_kind (), fw::framework_error_kind_t::unavailable);
        EXPECT_TRUE (std::holds_alternative<fw::authority_missing_t> (current.value ()));
    }
    if (creating) {
        // The live owner's old descriptor ended; the released pending slot is
        // available to a replacement lifecycle through the normal reservation.
        descriptor.lifecycle_generation = 2;
        descriptor.entry_spot_id = "replacement-entry";
        ASSERT_EQ (original.update_mesh_node (descriptor, fw::location_write_intent_t::new_claim)
                     .result ()
                     .value ()
                     .status,
                   fw::location_write_status_t::stored);
        request.target.node_lifecycle_generation = 2;
        request.creating_payload = zlink::framework::test::spot_authority_fixture (request, true);
        const auto next = original.reserve (request).result ();
        ASSERT_TRUE (next);
        const auto *fresh = std::get_if<fw::object_reserved_t> (&next.value ());
        ASSERT_NE (fresh, nullptr);
        EXPECT_GT (fresh->fence.object_generation, reserved->fence.object_generation);
        const auto aborted = original.abort ({request.key, fresh->fence}).result ();
        ASSERT_TRUE (aborted);
        EXPECT_TRUE (std::holds_alternative<fw::object_aborted_t> (aborted.value ()));
    } else {
        const auto listed = original.list_mesh_nodes (mesh_name).result ();
        ASSERT_TRUE (listed);
        const auto old =
          std::find_if (listed.value ().items.begin (), listed.value ().items.end (),
                        [&] (const auto &item) { return item.rid == descriptor.rid; });
        ASSERT_NE (old, listed.value ().items.end ());
        EXPECT_EQ (old->capacity.spots.active, 0u);
        EXPECT_EQ (old->capacity.spots.reserved, 0u);
    }
    std::lock_guard lock (evidence->mutex);
    EXPECT_EQ (evidence->room_factories, retained ? 1 : 0);
}

// Location runtime §6.1: the release is committed before a target is chosen.
TEST (UserSpotCreation, ExpiredReadyWithoutFactoryTargetIsReleased)
{
    user_spot_authority_qualification (user_spot_authority_case_t::expired_ready);
}

TEST (UserSpotCreation, ExpiredReadyWithStatePreservationIsRecreated)
{
    user_spot_authority_qualification (user_spot_authority_case_t::expired_retained);
}

// Location runtime §6.1: Create and GetOrCreate release an ended Actor before they choose a target.
// Without a node that can take the Actor the record is already Missing.
void ended_actor_creation (bool exclusive, bool has_target)
{
    using namespace fw::runtime;
    constexpr auto id = "ended-actor";
    auto store = std::make_shared<in_memory_location_store_t> ();
    provider_location_repository_t original (*store);
    const auto owner = std::get<fw::owner_lease_claimed_t> (
                         original.claim_owner_lease ("ended-actor-owner", 60s).result ().value ())
                         .token;
    fw::mesh_node_descriptor_t descriptor;
    descriptor.mesh_name = mesh_name;
    descriptor.rid = zlink::routing_id_t::from ("ended-actor-node");
    descriptor.lifecycle_generation = 1;
    descriptor.descriptor_revision = 1;
    descriptor.endpoint = "tcp://127.0.0.1:7001";
    descriptor.owner_id = owner.owner_id;
    descriptor.lease_generation = owner.lease_generation;
    descriptor.object_role = fw::object_role_t::server;
    descriptor.state = fw::framework_runtime_state_t::serving;
    descriptor.security_identity = "ended-actor-node";
    descriptor.entry_spot_id = "ended-actor-entry";
    descriptor.object_capabilities.push_back ({fw::placement_object_kind_t::actor, actor_type,
                                               fw::maintenance_policy_kind_t::recreate, false, 0,
                                               true});
    descriptor.capacity.actors.limit = 1;
    ASSERT_EQ (original.update_mesh_node (descriptor, fw::location_write_intent_t::new_claim)
                 .result ()
                 .value ()
                 .status,
               fw::location_write_status_t::stored);
    fw::object_reserve_request_t request;
    request.key = {fw::placement_object_kind_t::actor, id};
    request.intent.stable_type = actor_type;
    request.target = {mesh_name, fw::node_rid_t::from_string (descriptor.rid.to_string ()), 1,
                      owner};
    request.capacity_bundle.actor_slots = 1;
    actor_authority_payload_t payload{.state = actor_authority_state_t::creating,
                                      .stable_type = actor_type,
                                      .actor_id = id,
                                      .current_spot_id = "ended-actor-entry",
                                      .current_spot_generation = 1,
                                      .current_spot_kind = actor_authority_spot_kind_t::entry,
                                      .owner_id = owner.owner_id,
                                      .owner_lease_generation =
                                        static_cast<std::uint64_t> (owner.lease_generation),
                                      .mesh_name = mesh_name,
                                      .node_rid = request.target.node_rid,
                                      .node_generation = 1};
    request.creating_payload = encode_actor_authority_payload (payload);
    const auto reservation = original.reserve (request).result ().value ();
    ASSERT_TRUE (std::holds_alternative<fw::object_reserved_t> (reservation));
    payload.state = actor_authority_state_t::ready;
    ASSERT_TRUE (std::holds_alternative<fw::object_committed_t> (
      original
        .commit ({request.key, std::get<fw::object_reserved_t> (reservation).fence,
                  encode_actor_authority_payload (payload)})
        .result ()
        .value ()));
    const auto key = actor_authority_key (id);
    const auto before =
      std::get<fw::authority_snapshot_t> (original.read_authority (key).result ().value ());
    ASSERT_TRUE (std::holds_alternative<fw::owner_lease_released_t> (
      original.release_owner_lease (owner).result ().value ()));

    auto evidence = std::make_shared<observations_t> ();
    host_t host;
    configure (host, evidence, first_rid, store, std::make_shared<in_memory_relocation_store_t> (),
               default_follow_duration, 0, false, entry_kind_t::member, has_target ? 1 : 0);
    {
        auto &locations = host.app.add_zlink_framework ().configure_locations ();
        locations.owner_lease_ttl = 180s;
        locations.owner_isolation_timeout = 210s;
        locations.owner_lease_fencing_margin =
          std::chrono::milliseconds ((210'000 + 2'000'000 + 1998) / 1999);
    }
    host.start ();
    ASSERT_TRUE (ready (host));
    auto services = host.app.advanced ().services ().build_provider ();
    auto &repository = services.get_required<fw::location_repository_t> ();
    fw::location_reclaim_test_access_t clock;
    clock.bind (*store);
    clock.bind (repository);
    auto &actors = services.get_required<fw::actor_manager_t> ();
    const auto create = [&] {
        return exclusive ? actors.create (fw::actor_id_t (id), actor_type)
                             .timeout (wait_budget)
                             .async ()
                             .result ()
                         : actors.get_or_create (fw::actor_id_t (id), actor_type)
                             .timeout (wait_budget)
                             .async ()
                             .result ();
    };
    const auto waiting = create ();
    ASSERT_FALSE (waiting);
    EXPECT_EQ (waiting.error_kind (), fw::framework_error_kind_t::unavailable);
    EXPECT_EQ (std::get<fw::authority_snapshot_t> (original.read_authority (key).result ().value ())
                 .store_version,
               before.store_version);
    clock.advance (fw::location_reclaim_test_access_t::default_wait);
    const auto created = create ();
    const auto after = original.read_authority (key).result ().value ();
    if (has_target) {
        ASSERT_TRUE (created) << (created.error () ? created.error ()->what () : "no error");
        EXPECT_TRUE (std::holds_alternative<fw::actor_create_created_t> (created.value ()));
        EXPECT_GT (std::get<fw::authority_snapshot_t> (after).object_generation,
                   before.object_generation);
    } else {
        ASSERT_FALSE (created);
        EXPECT_EQ (created.error_kind (), fw::framework_error_kind_t::unavailable);
        EXPECT_TRUE (std::holds_alternative<fw::authority_missing_t> (after));
    }
    const auto nodes = original.list_mesh_nodes (mesh_name).result ().value ().items;
    const auto old = std::find_if (nodes.begin (), nodes.end (),
                                   [&] (const auto &node) { return node.rid == descriptor.rid; });
    ASSERT_NE (old, nodes.end ());
    EXPECT_EQ (old->capacity.actors.active, 0u);
    EXPECT_EQ (old->capacity.actors.reserved, 0u);
    std::lock_guard lock (evidence->mutex);
    EXPECT_EQ (evidence->instances, has_target ? 1 : 0);
}

TEST (ActorCreation, EndedActorIsRecreatedByEitherOperation)
{
    ended_actor_creation (true, true);
    ended_actor_creation (false, true);
}

TEST (ActorCreation, EndedActorIsReleasedWithoutATarget)
{
    ended_actor_creation (true, false);
    ended_actor_creation (false, false);
}

TEST (UserSpotCreation, LiveOwnerCreatingReleasesEndedTargetReservation)
{
    user_spot_authority_qualification (user_spot_authority_case_t::creating_target_ended);
}

class user_spot_capacity_race_store_t final : public fw::location_store_t
{
  public:
    fw::task_t<fw::store_read_result_t> read (fw::store_key_t key) override
    {
        const auto &flow = fw::runtime::flow_context_t::current ();
        const bool watched = armed.load () && flow && flow->flow_id == loser_flow;
        if (watched && pause_after_missing && key.value == authority_key
            && armed.exchange (false)) {
            auto observed = co_await inner.read (std::move (key));
            if (!std::holds_alternative<fw::store_missing_t> (observed))
                throw std::runtime_error ("capacity race requires an initial Missing authority");
            paused.set_value ();
            co_await release.task ();
            co_return observed;
        }
        co_return co_await inner.read (std::move (key));
    }
    fw::task_t<fw::store_write_result_t> write (fw::store_write_request_t request) override
    {
        if (!pause_after_missing && armed.load ()
            && std::any_of (request.conditions.begin (), request.conditions.end (),
                            [] (const auto &condition) {
                                return std::holds_alternative<fw::store_sum_at_most_condition_t> (
                                  condition);
                            })
            && std::any_of (request.mutations.begin (), request.mutations.end (),
                            [&] (const auto &mutation) {
                                const auto *put = std::get_if<fw::store_put_t> (&mutation);
                                return put && put->key.value == authority_key;
                            })
            && armed.exchange (false)) {
            paused.set_value ();
            co_await release.task ();
        }
        co_return co_await inner.write (std::move (request));
    }
    fw::task_t<fw::store_scan_result_t> scan (fw::store_scan_request_t request) override
    {
        return inner.scan (std::move (request));
    }
    fw::runtime::in_memory_location_store_t inner;
    std::string loser_flow;
    std::string authority_key;
    bool pause_after_missing = false;
    std::atomic_bool armed{false};
    std::promise<void> paused;
    fw::task_completion_source_t<void> release;
};

void same_id_capacity_race (bool pause_after_missing)
{
    auto store = std::make_shared<user_spot_capacity_race_store_t> ();
    auto evidence = std::make_shared<observations_t> ();
    host_t host;
    configure (host, evidence, first_rid, store,
               std::make_shared<fw::runtime::in_memory_relocation_store_t> (),
               default_follow_duration, 1);
    host.start ();
    ASSERT_TRUE (ready (host));
    auto services = host.app.advanced ().services ().build_provider ();
    const auto listed = services.get_required<fw::runtime::store_location_resolvers_t> ()
                          .list_live_mesh_nodes (mesh_name)
                          .result ();
    ASSERT_TRUE (listed);
    ASSERT_EQ (listed.value ().size (), 1u);
    store->loser_flow = fw::runtime::flow_id_t::create ();
    store->pause_after_missing = pause_after_missing;
    store->authority_key = std::string ("authority") + '\0' + "spot" + '\0' + "capacity-race-room";
    auto blocked = store->paused.get_future ();
    const std::shared_ptr<void> release_on_exit (
      nullptr, [&] (void *) { store->release.complete (fw::result_t<void>::success ()); });
    store->armed.store (true);
    auto &spots = services.get_required<fw::spot_manager_t> ();
    auto pending = [&] {
        auto flow = fw::runtime::flow_context_t::enter (
          std::optional<std::string> (store->loser_flow), fw::flow_origin_t::application,
          fw::message_flow_log_mode_t::detailed, fw::flow_origin_t::application, std::nullopt);
        return spots.get_or_create ("capacity-race-room", room_type).timeout (wait_budget).async ();
    }();
    ASSERT_EQ (blocked.wait_for (wait_budget), std::future_status::ready);
    const auto winner = spots.get_or_create ("capacity-race-room", room_type)
                          .timeout (wait_budget)
                          .async ()
                          .result ();
    ASSERT_TRUE (winner);
    ASSERT_EQ (winner.value ().state, fw::spot_create_state_t::created);
    store->release.complete (fw::result_t<void>::success ());
    const auto loser = pending.result ();
    ASSERT_TRUE (loser) << (loser.error () ? loser.error ()->what () : "no error");
    EXPECT_EQ (loser.value ().state, fw::spot_create_state_t::existing);
    EXPECT_EQ (loser.value ().spot.spot_id (), winner.value ().spot.spot_id ());
    EXPECT_EQ (loser.value ().spot.object_generation (), winner.value ().spot.object_generation ());
    EXPECT_EQ (loser.value ().spot.mesh_name (), winner.value ().spot.mesh_name ());
    EXPECT_EQ (loser.value ().spot.node_rid ().value (), winner.value ().spot.node_rid ().value ());
    std::lock_guard lock (evidence->mutex);
    EXPECT_EQ (evidence->room_factories, 1);
}

TEST (UserSpotCreation, CapacityRaceObservesSameIdWinner)
{
    same_id_capacity_race (false);
}

TEST (UserSpotCreation, CandidateExhaustionRechecksSameIdWinner)
{
    same_id_capacity_race (true);
}
class BlockingObjectSubmit : public testing::Test
{
  protected:
    void SetUp () override
    {
        configure (host, evidence, first_rid,
                   std::make_shared<fw::runtime::in_memory_location_store_t> (),
                   std::make_shared<fw::runtime::in_memory_relocation_store_t> ());
        host.start ();
        ASSERT_TRUE (ready (host));
        services.emplace (host.app.advanced ().services ().build_provider ());
    }

    template <typename Submit> void expect_runtime_rejection (Submit submit)
    {
        fw::runtime::actor_execution_scope_t scope ("actor", "spot");
        try {
            submit ();
            FAIL () << "blocking submit must reject the runtime context";
        }
        catch (const fw::framework_exception_t &error) {
            EXPECT_EQ (fw::framework_error_kind_t::invalid_operation, error.kind ());
        }
    }

    std::shared_ptr<observations_t> evidence = std::make_shared<observations_t> ();
    host_t host;
    std::optional<fw::service_provider_t> services;
};

TEST_F (BlockingObjectSubmit, ActorRequestMatchesAsyncAfterRuntimeRejection)
{
    ASSERT_TRUE (services->get_required<fw::actor_manager_t> ()
                   .get_or_create (fw::actor_id_t (actor_id), actor_type)
                   .async ()
                   .result ());
    auto &client = services->get_required<fw::actor_client_t> ();
    const auto request = [&] {
        auto call = client.request (fw::actor_id_t (actor_id), probe_t{17});
        call.timeout (wait_budget);
        return call;
    };
    auto call = request ();
    expect_runtime_rejection ([&] { (void) call.submit<probe_t> (); });
    const auto submitted = call.submit<probe_t> ();
    const auto async = request ().async<probe_t> ().result ();
    ASSERT_TRUE (async);
    EXPECT_EQ (17, submitted.value);
    EXPECT_EQ (async.value ().value, submitted.value);
    std::lock_guard lock (evidence->mutex);
    EXPECT_EQ (evidence->intake_probe_values, (std::vector<int>{17, 17}));
}

TEST_F (BlockingObjectSubmit, ActorSendMatchesAsyncAfterRuntimeRejection)
{
    ASSERT_TRUE (services->get_required<fw::actor_manager_t> ()
                   .get_or_create (fw::actor_id_t (actor_id), actor_type)
                   .async ()
                   .result ());
    auto &client = services->get_required<fw::actor_client_t> ();
    const auto send = [&] { return client.send (fw::actor_id_t (actor_id), record_t{17}); };
    auto call = send ();
    expect_runtime_rejection ([&] { call.submit (); });
    EXPECT_NO_THROW (call.submit ());
    ASSERT_TRUE (send ().async ().result ());
    std::unique_lock lock (evidence->mutex);
    ASSERT_TRUE (evidence->changed.wait_for (lock, wait_budget,
                                             [&] { return evidence->recorded.size () >= 2; }));
    EXPECT_EQ (evidence->recorded, (std::vector<int>{17, 17}));
}

TEST_F (BlockingObjectSubmit, ActorCreateMatchesAsyncAfterRuntimeRejection)
{
    auto &actors = services->get_required<fw::actor_manager_t> ();
    const auto create = [&] (const fw::actor_id_t &id) {
        auto call = actors.create (id, actor_type);
        call.in_mesh (mesh_name).timeout (wait_budget);
        return call;
    };
    const fw::actor_id_t submit_id (actor_id);
    const fw::actor_id_t async_id ("async-actor");
    auto call = create (submit_id);
    expect_runtime_rejection ([&] { (void) call.submit (); });
    const auto submitted = call.submit ();
    const auto async = create (async_id).async ().result ();
    ASSERT_TRUE (async);
    const auto *submitted_created = std::get_if<fw::actor_create_created_t> (&submitted);
    const auto *async_created = std::get_if<fw::actor_create_created_t> (&async.value ());
    ASSERT_NE (nullptr, submitted_created);
    ASSERT_NE (nullptr, async_created);
    EXPECT_EQ (submit_id, submitted_created->actor.actor_id ());
    EXPECT_EQ (async_id, async_created->actor.actor_id ());
    EXPECT_EQ (async_created->actor.mesh_name (), submitted_created->actor.mesh_name ());
    EXPECT_EQ (async_created->actor.node_rid ().value (),
               submitted_created->actor.node_rid ().value ());
    EXPECT_EQ (async_created->reply.has_value (), submitted_created->reply.has_value ());
}

TEST_F (BlockingObjectSubmit, SpotCreateMatchesAsyncAfterRuntimeRejection)
{
    auto &spots = services->get_required<fw::spot_manager_t> ();
    const auto create = [&] {
        auto call = spots.create (room_type);
        call.in_mesh (mesh_name).timeout (wait_budget);
        return call;
    };
    auto call = create ();
    expect_runtime_rejection ([&] { (void) call.submit (); });
    const auto submitted = call.submit ();
    const auto async = create ().async ().result ();
    ASSERT_TRUE (async);
    EXPECT_EQ (fw::spot_create_state_t::created, submitted.state);
    EXPECT_EQ (async.value ().state, submitted.state);
    EXPECT_EQ (async.value ().spot.mesh_name (), submitted.spot.mesh_name ());
    EXPECT_EQ (async.value ().spot.node_rid ().value (), submitted.spot.node_rid ().value ());
    EXPECT_NE (std::string (async.value ().spot.spot_id ()),
               std::string (submitted.spot.spot_id ()));
    EXPECT_EQ (async.value ().reply.has_value (), submitted.reply.has_value ());
    std::lock_guard lock (evidence->mutex);
    EXPECT_EQ (2, evidence->room_factories);
}

TEST_F (BlockingObjectSubmit, SpotRequestMatchesAsyncAfterRuntimeRejection)
{
    ASSERT_TRUE (services->get_required<fw::spot_manager_t> ()
                   .get_or_create (fw::spot_id_t (local_spot), room_type)
                   .async ()
                   .result ());
    auto client = host.app.advanced ().zlink ().route_client (
      services->get_required<fw::serializer_registry_t> ());
    const auto request = [&] {
        auto call = client.request_to_spot (fw::spot_id_t (local_spot), probe_t{17});
        call.timeout (wait_budget);
        return call;
    };
    auto call = request ();
    expect_runtime_rejection ([&] { (void) call.submit<probe_t> (); });
    const auto submitted = call.submit<probe_t> ();
    const auto async = request ().async<probe_t> ().result ();
    ASSERT_TRUE (async);
    EXPECT_EQ (17, submitted.value);
    EXPECT_EQ (async.value ().value, submitted.value);
}
} // namespace zlink::framework::test::actor_maintenance_join
