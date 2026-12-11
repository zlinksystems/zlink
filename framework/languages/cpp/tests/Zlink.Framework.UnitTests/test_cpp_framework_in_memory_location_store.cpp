/* SPDX-License-Identifier: Elastic-2.0 */

#include "runtime/locations/authority_aggregate_relocation.hpp"
#include "runtime/locations/in_memory_location_store.hpp"
#include "runtime/locations/in_memory_store_providers.hpp"
#include <runtime/locations/location_repository.hpp>
#include "runtime/locations/live_location_reader.hpp"
#include "runtime/stateful/public_store_adapters.hpp"

#include <gtest/gtest.h>

#include <atomic>
#include <cstdlib>
#include <future>
#include <limits>

#if defined(__linux__)
#include <sched.h>
#include <unistd.h>
#endif

namespace zlink::framework::runtime
{
struct in_memory_location_repository_test_access_t
{
    static void stop_mesh_node (in_memory_location_repository_t &store,
                                const std::string &mesh,
                                const std::string &rid)
    {
        const auto key =
          in_memory_location_repository_t::mesh_node_key (mesh, zlink::routing_id_t::from (rid));
        store._mesh_nodes.at (key).state = framework_runtime_state_t::stopped;
    }

    static void corrupt_creation_reference (in_memory_location_repository_t &store,
                                            const authority_key_t &key)
    {
        store._authorities.at (key.value).pending_creation->request_content_reference =
          "unrecognized";
    }

    static void clear_actor_pending_capacity (in_memory_location_repository_t &store,
                                              const object_creation_target_t &target)
    {
        store._pending_by_placement.erase (
          in_memory_location_repository_t::actor_capacity_key (target));
    }
};
} // namespace zlink::framework::runtime

namespace
{

using zlink::framework::fanout_publisher_descriptor_key_t;
using zlink::framework::fanout_publisher_descriptor_t;
using zlink::framework::framework_runtime_state_t;
using zlink::framework::location_owner_token_t;
using zlink::framework::location_page_request_t;
using zlink::framework::location_write_intent_t;
using zlink::framework::location_write_status_t;
using zlink::framework::owner_lease_found_t;
using zlink::framework::runtime::actor_authority_key;
using zlink::framework::runtime::in_memory_location_repository_t;
using zlink::framework::runtime::live_location_reader_t;
using zlink::framework::runtime::spot_authority_key;

location_owner_token_t owner_token (std::string owner_id, std::int64_t generation)
{
    return location_owner_token_t{std::move (owner_id), generation};
}

location_owner_token_t claim_owner (in_memory_location_repository_t &store,
                                    std::string owner_id,
                                    std::chrono::milliseconds ttl = std::chrono::seconds (15))
{
    const auto claimed = store.claim_owner_lease (owner_id, ttl).result ().value ();
    const auto *value = std::get_if<zlink::framework::owner_lease_claimed_t> (&claimed);
    if (value == nullptr)
        throw std::runtime_error ("test owner lease claim failed");
    return value->token;
}

zlink::framework::mesh_node_descriptor_t
make_mesh_node (std::string rid, location_owner_token_t owner, std::int32_t actor_limit = 10000)
{
    using namespace zlink::framework;
    return mesh_node_descriptor_t{
      .mesh_name = "play",
      .rid = zlink::routing_id_t::from (rid),
      .lifecycle_generation = 1,
      .descriptor_revision = 1,
      .endpoint = "tcp://127.0.0.1:5001",
      .application_version = 1,
      .object_capabilities = {{.object_kind = placement_object_kind_t::actor,
                               .stable_type = "player",
                               .policy = maintenance_policy_kind_t::recreate},
                              {.object_kind = placement_object_kind_t::user_spot,
                               .stable_type = "room",
                               .policy = maintenance_policy_kind_t::recreate}},
      .object_role = object_role_t::server,
      .capacity = {.actors = {.limit = actor_limit}, .spots = {.limit = 128}},
      .activation_concurrency = {.limit = 128},
      .state = framework_runtime_state_t::serving,
      .security_identity = "test",
      .owner_id = std::move (owner.owner_id),
      .lease_generation = owner.lease_generation};
}

void publish_mesh_node (in_memory_location_repository_t &store,
                        std::string rid,
                        location_owner_token_t owner,
                        std::int32_t actor_limit = 10000)
{
    EXPECT_EQ (
      location_write_status_t::stored,
      store
        .update_mesh_node (make_mesh_node (std::move (rid), std::move (owner), actor_limit),
                           location_write_intent_t::new_claim)
        .result ()
        .value ()
        .status);
}


TEST (ZLinkFrameworkInMemoryLocationStore, ForceStop2646SweepPreservesDescriptorsAndOtherOwners)
{
    using namespace zlink::framework;
    in_memory_location_repository_t store;
    store.configure_reclaim_margin (std::chrono::milliseconds::zero ());
    const auto owner = claim_owner (store, "cleanup-owner");
    const auto other = claim_owner (store, "other-owner");
    publish_mesh_node (store, "cleanup-node", owner);
    publish_mesh_node (store, "other-node", other);
    for (const auto &token : {owner, other}) {
        object_reserve_request_t request{
          .key = {placement_object_kind_t::actor, token.owner_id},
          .intent = {.stable_type = "player"},
          .target = {.mesh_name = "play",
                     .node_rid = node_rid_t::from_string (
                       token.owner_id == owner.owner_id ? "cleanup-node" : "other-node"),
                     .node_lifecycle_generation = 1,
                     .owner = token},
          .creating_payload = {std::byte{1}},
          .capacity_bundle = {.actor_slots = 1}};
        ASSERT_TRUE (
          std::holds_alternative<object_reserved_t> (store.reserve (request).result ().value ()));
    }
    EXPECT_EQ (
      0,
      store.remove_all_by_owner ({owner.owner_id, owner.lease_generation + 1}).result ().value ());
    EXPECT_EQ (1, store.remove_all_by_owner (owner).result ().value ());
    EXPECT_EQ (2u, store.list_mesh_nodes ("play").result ().value ().items.size ());
    EXPECT_TRUE (std::holds_alternative<authority_missing_t> (
      store.read_authority (actor_authority_key (owner.owner_id)).result ().value ()));
    EXPECT_TRUE (std::holds_alternative<authority_snapshot_t> (
      store.read_authority (actor_authority_key (other.owner_id)).result ().value ()));
    EXPECT_TRUE (std::holds_alternative<owner_lease_found_t> (
      store.read_owner_lease (owner.owner_id).result ().value ()));
    ASSERT_TRUE (std::holds_alternative<owner_lease_released_t> (
      store.release_owner_lease (other).result ().value ()));
    const auto replacement = claim_owner (store, other.owner_id);
    ASSERT_NE (other.lease_generation, replacement.lease_generation);
    EXPECT_EQ (0, store.remove_all_by_owner (other).result ().value ());
    EXPECT_TRUE (std::holds_alternative<authority_snapshot_t> (
      store.read_authority (actor_authority_key (other.owner_id)).result ().value ()));
    EXPECT_TRUE (std::holds_alternative<owner_lease_stale_t> (
      store.release_owner_lease (other).result ().value ()));
    const auto live =
      std::get<owner_lease_found_t> (store.read_owner_lease (other.owner_id).result ().value ());
    EXPECT_EQ (replacement.lease_generation, live.token.lease_generation);
}

TEST (ZLinkFrameworkInMemoryLocationStore,
      AuthorityRetargetPreservesExactOwnerAndMovesActiveCapacity)
{
    using namespace zlink::framework;
    in_memory_location_repository_t store;
    store.configure_reclaim_margin (std::chrono::milliseconds::zero ());
    const auto owner_a = claim_owner (store, "owner-a");
    const auto owner_b = claim_owner (store, "owner-b");
    publish_mesh_node (store, "node-a", owner_a);
    publish_mesh_node (store, "node-b", owner_b);

    object_reserve_request_t reservation{.key = {placement_object_kind_t::actor, "actor-authority"},
                                         .intent = {.stable_type = "player"},
                                         .target = {.mesh_name = "play",
                                                    .node_rid = node_rid_t::from_string ("node-a"),
                                                    .node_lifecycle_generation = 1,
                                                    .owner = owner_a},
                                         .creating_payload = {std::byte{0x01}, std::byte{0x02}},
                                         .capacity_bundle = {.actor_slots = 1}};
    const auto reserved = store.reserve (reservation).result ().value ();
    const auto *reserved_value = std::get_if<object_reserved_t> (&reserved);
    ASSERT_NE (nullptr, reserved_value);
    EXPECT_EQ (reservation.creating_payload, reserved_value->creating.payload);
    EXPECT_EQ (owner_a.lease_generation, reserved_value->creating.owner.lease_generation);

    const std::vector<std::byte> ready_payload{std::byte{0x03}, std::byte{0x04}};
    const auto committed =
      store.commit ({reservation.key, reserved_value->fence, ready_payload}).result ().value ();
    const auto *committed_value = std::get_if<object_committed_t> (&committed);
    ASSERT_NE (nullptr, committed_value);
    EXPECT_EQ (ready_payload, committed_value->ready.payload);

    const authority_key_t authority_key = actor_authority_key ("actor-authority");
    const auto preserved =
      store
        .compare_exchange_authority (authority_key, committed_value->ready.store_version,
                                     authority_put_t{{std::byte{0x05}}})
        .result ()
        .value ();
    const auto *preserved_value = std::get_if<authority_stored_t> (&preserved);
    ASSERT_NE (nullptr, preserved_value);
    EXPECT_EQ (owner_a.lease_generation, preserved_value->snapshot.owner.lease_generation);
    EXPECT_EQ (committed_value->ready.authority_owner_generation,
               preserved_value->snapshot.authority_owner_generation);

    const object_creation_target_t target{.mesh_name = "play",
                                          .node_rid = node_rid_t::from_string ("node-b"),
                                          .node_lifecycle_generation = 1,
                                          .owner = owner_b};
    const auto moved =
      store
        .compare_exchange_authority (authority_key, preserved_value->snapshot.store_version,
                                     authority_retarget_t{{std::byte{0x06}}, target})
        .result ()
        .value ();
    const auto *moved_value = std::get_if<authority_stored_t> (&moved);
    ASSERT_NE (nullptr, moved_value);
    EXPECT_EQ (owner_b.lease_generation, moved_value->snapshot.owner.lease_generation);
    EXPECT_GT (moved_value->snapshot.authority_owner_generation,
               preserved_value->snapshot.authority_owner_generation);
    const auto nodes = store.list_mesh_nodes ("play").result ().value ();
    const auto source =
      std::find_if (nodes.items.begin (), nodes.items.end (),
                    [] (const auto &node) { return node.rid.to_string () == "node-a"; });
    const auto target_node =
      std::find_if (nodes.items.begin (), nodes.items.end (),
                    [] (const auto &node) { return node.rid.to_string () == "node-b"; });
    ASSERT_NE (source, nodes.items.end ());
    ASSERT_NE (target_node, nodes.items.end ());
    EXPECT_EQ (source->capacity.actors.active, 0u);
    EXPECT_EQ (source->capacity.actors.reserved, 0u);
    EXPECT_EQ (target_node->capacity.actors.active, 1u);
    EXPECT_EQ (target_node->capacity.actors.reserved, 0u);
}

TEST (ZLinkFrameworkInMemoryLocationStore, ActorCanJoinRelocatedSingleSpot)
{
    using namespace zlink::framework;
    using namespace zlink::framework::runtime;
    using namespace zlink::framework::runtime::stateful;
    in_memory_location_repository_t store;
    store.configure_reclaim_margin (std::chrono::milliseconds::zero ());
    const auto owner_a = claim_owner (store, "owner-a");
    const auto owner_b = claim_owner (store, "owner-b");
    publish_mesh_node (store, "node-a", owner_a);
    publish_mesh_node (store, "node-b", owner_b);
    const object_creation_target_t target_a{"play", node_rid_t::from_string ("node-a"), 1, owner_a};
    const object_creation_target_t target_b{"play", node_rid_t::from_string ("node-b"), 1, owner_b};
    const auto create = [&] (placement_object_kind_t kind, std::string id, std::string type,
                             std::vector<std::byte> payload) {
        object_reserve_request_t request{
          .key = {kind, std::move (id)},
          .intent = {.stable_type = std::move (type)},
          .target = target_a,
          .creating_payload = payload,
          .capacity_bundle = {.actor_slots = kind == placement_object_kind_t::actor ? 1u : 0u,
                              .spot_slots = kind == placement_object_kind_t::user_spot ? 1u : 0u}};
        if (kind == placement_object_kind_t::user_spot)
            request.capacity_bundle.spot_type =
              spot_type_capacity_delta_t{kind, request.intent.stable_type, 1};
        const auto reservation = store.reserve (request).result ().value ();
        const auto committed =
          store
            .commit (
              {request.key, std::get<object_reserved_t> (reservation).fence, std::move (payload)})
            .result ()
            .value ();
        return std::get<object_committed_t> (committed).ready;
    };
    const auto spot =
      create (placement_object_kind_t::user_spot, "room-1", "room",
              encode_user_spot_authority_payload (
                {.stable_type = "room",
                 .spot_id = "room-1",
                 .owner_id = owner_a.owner_id,
                 .owner_lease_generation = static_cast<std::uint64_t> (owner_a.lease_generation),
                 .mesh_name = "play",
                 .node_rid = target_a.node_rid,
                 .node_generation = 1}));
    public_authority_store_adapter_t relocation (store);
    const object_ref_t source{object_kind_t::user_spot,        "room-1", spot.object_generation,
                              spot.authority_owner_generation, "play",   "node-a"};
    const auto current_spot = relocation.read (source.kind, source.key);
    ASSERT_TRUE (current_spot);
    EXPECT_EQ (current_spot->target, source);
    EXPECT_EQ (current_spot->target_owner.owner_id, owner_a.owner_id);
    EXPECT_EQ (current_spot->target_owner.lease_generation, owner_a.lease_generation);
    EXPECT_FALSE (relocation.read (source.kind, "missing-spot"));
    auto target = source;
    target.node_id = "node-b";
    ASSERT_EQ (authority_publish_status_t::published,
               relocation
                 .publish (source, target, owner_b, target_b, "saved-room", 1, {},
                           spot.store_version, {}, owner_a)
                 .status);
    actor_authority_payload_t actor{.stable_type = "player",
                                    .actor_id = "fresh",
                                    .current_spot_id = "entry-a",
                                    .current_spot_generation = 1,
                                    .current_spot_kind = actor_authority_spot_kind_t::entry,
                                    .owner_id = owner_a.owner_id,
                                    .owner_lease_generation =
                                      static_cast<std::uint64_t> (owner_a.lease_generation),
                                    .mesh_name = "play",
                                    .node_rid = target_a.node_rid,
                                    .node_generation = 1};
    const auto fresh = create (placement_object_kind_t::actor, "fresh", "player",
                               encode_actor_authority_payload (actor));
    actor.current_spot_id = "room-1";
    actor.current_spot_generation = spot.object_generation;
    actor.current_spot_kind = actor_authority_spot_kind_t::user;
    actor.owner_id = owner_b.owner_id;
    actor.owner_lease_generation = static_cast<std::uint64_t> (owner_b.lease_generation);
    actor.node_rid = target_b.node_rid;
    auto invalid = actor;
    ++invalid.current_spot_generation;
    const auto rejected =
      store
        .compare_exchange_authority (
          actor_authority_key ("fresh"), fresh.store_version,
          authority_retarget_t{encode_actor_authority_payload (invalid), target_b})
        .result ()
        .value ();
    EXPECT_NE (nullptr, std::get_if<authority_conflict_t> (&rejected));
    const auto joined = store
                          .compare_exchange_authority (
                            actor_authority_key ("fresh"), fresh.store_version,
                            authority_retarget_t{encode_actor_authority_payload (actor), target_b})
                          .result ()
                          .value ();
    ASSERT_NE (nullptr, std::get_if<authority_stored_t> (&joined));
}

TEST (ZLinkFrameworkInMemoryLocationStore, SpotWideSourceCaptureSealsInventoryAtRelocationKey)
{
    using namespace zlink::framework;
    using namespace zlink::framework::runtime;
    using namespace zlink::framework::runtime::stateful;
    in_memory_location_repository_t store;
    const auto owner_a = claim_owner (store, "owner-a");
    const auto owner_b = claim_owner (store, "owner-b");
    publish_mesh_node (store, "node-a", owner_a);
    publish_mesh_node (store, "node-b", owner_b);
    const object_creation_target_t target_a{"play", node_rid_t::from_string ("node-a"), 1, owner_a};
    const auto create = [&] (placement_object_kind_t kind, std::string id, std::string type,
                             std::vector<std::byte> payload) {
        object_reserve_request_t request{
          .key = {kind, std::move (id)},
          .intent = {.stable_type = std::move (type)},
          .target = target_a,
          .creating_payload = payload,
          .capacity_bundle = {.actor_slots = kind == placement_object_kind_t::actor ? 1u : 0u,
                              .spot_slots = kind == placement_object_kind_t::user_spot ? 1u : 0u}};
        if (kind == placement_object_kind_t::user_spot)
            request.capacity_bundle.spot_type =
              spot_type_capacity_delta_t{kind, request.intent.stable_type, 1};
        const auto reservation = store.reserve (request).result ().value ();
        const auto committed =
          store
            .commit (
              {request.key, std::get<object_reserved_t> (reservation).fence, std::move (payload)})
            .result ()
            .value ();
        return std::get<object_committed_t> (committed).ready;
    };
    const auto spot =
      create (placement_object_kind_t::user_spot, "room-1", "room",
              encode_user_spot_authority_payload (
                {.stable_type = "room",
                 .spot_id = "room-1",
                 .owner_id = owner_a.owner_id,
                 .owner_lease_generation = static_cast<std::uint64_t> (owner_a.lease_generation),
                 .mesh_name = "play",
                 .node_rid = target_a.node_rid,
                 .node_generation = 1}));
    const auto member =
      create (placement_object_kind_t::actor, "member-1", "player",
              encode_actor_authority_payload (
                {.stable_type = "player",
                 .actor_id = "member-1",
                 .current_spot_id = "room-1",
                 .current_spot_generation = spot.object_generation,
                 .current_spot_kind = actor_authority_spot_kind_t::user,
                 .owner_id = owner_a.owner_id,
                 .owner_lease_generation = static_cast<std::uint64_t> (owner_a.lease_generation),
                 .mesh_name = "play",
                 .node_rid = target_a.node_rid,
                 .node_generation = 1}));
    const std::vector<object_ref_t> participants{
      {object_kind_t::user_spot, "room-1", spot.object_generation, spot.authority_owner_generation,
       "play", "node-a"},
      {object_kind_t::actor, "member-1", member.object_generation,
       member.authority_owner_generation, "play", "node-a"}};
    relocation_authority_fence_t fence;
    fence.kind = object_kind_t::user_spot;
    fence.key = "room-1";
    fence.expected_store_version = spot.store_version;
    fence.source_owner = owner_a;
    fence.target_owner = owner_b;
    fence.relocation = {0x4718, 0x5728};
    const auto source_rid = target_a.node_rid.value ();
    for (const auto value : source_rid)
        fence.source_node_routing_id.push_back (static_cast<std::uint8_t> (value));
    fence.source_node_generation = target_a.node_lifecycle_generation;

    // §8.3 (#5656): a SpotWide capture seals its source inventory at (relocationId, 1).
    public_authority_store_adapter_t relocation (store);
    ASSERT_TRUE (relocation.begin_source_capture (participants, fence, 1).result ().value ());
    aggregate_fence_t sealed{{}, aggregate_inventory::sealed_inventory_generation, {}};
    for (std::size_t index = 0; index != 8; ++index) {
        sealed.aggregate_id.value[index] =
          static_cast<std::byte> (fence.relocation.high >> ((7 - index) * 8));
        sealed.aggregate_id.value[index + 8] =
          static_cast<std::byte> (fence.relocation.low >> ((7 - index) * 8));
    }
    const auto record = std::get<authority_snapshot_t> (
      store.read_authority (spot_authority_key ("room-1")).result ().value ());
    ASSERT_TRUE (record.aggregate && record.aggregate->relocation);
    const auto digest =
      record.aggregate->encoded.at ("relocation").at ("sourceInventorySha256").get<std::string> ();
    const auto inventory = store.read_relocation_inventory (sealed, digest).result ().value ();
    ASSERT_TRUE (inventory);
    ASSERT_EQ (inventory->size (), 2u);
    EXPECT_EQ (inventory->at (0).expected_store_version, member.store_version);
    EXPECT_EQ (inventory->at (1).expected_store_version, spot.store_version);
    EXPECT_EQ (inventory->at (0).authority_payload, member.payload);
    EXPECT_EQ (inventory->at (1).authority_payload, spot.payload);
    EXPECT_FALSE (
      store.read_relocation_inventory (sealed, std::string (64, '0')).result ().value ());
    EXPECT_FALSE (store.seal_relocation_inventory (sealed, std::string (64, '0'), *inventory)
                    .result ()
                    .value ());

    const auto target_rid = zlink::routing_id_t::from ("node-b").to_bytes ();
    protocol::relocation_prepare_t prepare{
      .relocation = fence.relocation,
      .target_attempt_generation = 1,
      .coordinator = {owner_a.owner_id, static_cast<std::uint64_t> (owner_a.lease_generation),
                      fence.source_node_routing_id, fence.source_node_generation,
                      spot.store_version},
      .target = {target_rid, 1, owner_b.owner_id,
                 static_cast<std::uint64_t> (owner_b.lease_generation)},
      .source_node_routing_id = fence.source_node_routing_id,
      .source_node_generation = fence.source_node_generation};
    ASSERT_TRUE (
      relocation.capture_source (participants.front (), record.store_version).result ().value ());
    ASSERT_TRUE (
      relocation.record_target_prepared (participants.front (), prepare).result ().value ());
    public_aggregate_authority_adapter_t aggregate (store);
    const auto prepare_attempt = [&] {
        return aggregate.prepare (
          participants, "node-b", owner_b, {}, 0, {},
          relocation_authority_fence_t::from_prepare (participants.front (), prepare));
    };
    const auto first = prepare_attempt ();
    ASSERT_EQ (first.status, aggregate_publish_status_t::prepared);
    ++prepare.target_attempt_generation;
    ASSERT_TRUE (
      relocation.record_target_prepared (participants.front (), prepare).result ().value ());
    const auto next = prepare_attempt ();
    ASSERT_EQ (next.status, aggregate_publish_status_t::prepared);
    EXPECT_EQ (aggregate.commit (first.fence).status, aggregate_publish_status_t::conflict);
    aggregate.abort (first.fence);
    const auto committed = aggregate.commit (next.fence);
    ASSERT_EQ (committed.status, aggregate_publish_status_t::committed);
    const auto actor = std::get<authority_snapshot_t> (
      store.read_authority (actor_authority_key ("member-1")).result ().value ());
    const auto payload = decode_direct_actor_authority_payload (actor.payload);
    ASSERT_TRUE (payload);
    EXPECT_EQ (payload->owner_id, owner_b.owner_id);
    EXPECT_EQ (payload->node_rid.value (), "node-b");
    EXPECT_EQ (payload->current_spot_id, "room-1");
}

TEST (ZLinkFrameworkInMemoryLocationStore, DescriptorFencesCapabilityProfileAndPendingCapacity)
{
    using namespace zlink::framework;
    in_memory_location_repository_t store;
    store.configure_reclaim_margin (std::chrono::milliseconds::zero ());
    const auto owner =
      std::get<owner_lease_claimed_t> (
        store.claim_owner_lease ("owner-target", std::chrono::seconds (15)).result ().value ())
        .token;

    object_reserve_request_t request{.key = {placement_object_kind_t::actor, "profiled-a"},
                                     .intent = {.stable_type = "player"},
                                     .target = {.mesh_name = "play",
                                                .node_rid = node_rid_t::from_string ("node-target"),
                                                .node_lifecycle_generation = 1,
                                                .owner = owner},
                                     .capacity_bundle = {.actor_slots = 1}};
    EXPECT_NE (nullptr, std::get_if<object_reserve_conflict_t> (
                          &store.reserve (request).result ().value ()));

    publish_mesh_node (store, "node-target", owner, 1);
    EXPECT_NE (nullptr,
               std::get_if<object_reserved_t> (&store.reserve (request).result ().value ()));
    auto over_limit = request;
    over_limit.key.global_id = "profiled-b";
    EXPECT_NE (nullptr, std::get_if<object_placement_capacity_exhausted_t> (
                          &store.reserve (over_limit).result ().value ()));

    auto changed = make_mesh_node ("node-target", owner, 2);
    changed.descriptor_revision = 2;
    EXPECT_EQ (
      location_write_status_t::rejected_conflict,
      store.update_mesh_node (changed, location_write_intent_t::renew).result ().value ().status);
    const auto listed = store.list_mesh_nodes ("play").result ().value ();
    ASSERT_EQ (1u, listed.items.size ());
    EXPECT_EQ (1, listed.items.front ().capacity.actors.limit);
}

TEST (ZLinkFrameworkInMemoryLocationStore, CapacityReservationSurvivesMeshNodeLifecycle)
{
    using namespace zlink::framework;
    in_memory_location_repository_t store;
    store.configure_reclaim_margin (std::chrono::milliseconds::zero ());
    const auto owner_a = claim_owner (store, "capacity-owner-a");
    auto descriptor = make_mesh_node ("capacity-lifecycle", owner_a, 2);
    ASSERT_EQ (location_write_status_t::stored,
               store.update_mesh_node (descriptor, location_write_intent_t::new_claim)
                 .result ()
                 .value ()
                 .status);
    object_reserve_request_t request{
      .key = {placement_object_kind_t::actor, "capacity-lifecycle-reservation"},
      .intent = {.stable_type = "player"},
      .target = {.mesh_name = "play",
                 .node_rid = node_rid_t::from_string ("capacity-lifecycle"),
                 .node_lifecycle_generation = 1,
                 .owner = owner_a},
      .capacity_bundle = {.actor_slots = 1}};
    const auto reserved = store.reserve (request).result ().value ();
    const auto *reservation = std::get_if<object_reserved_t> (&reserved);
    ASSERT_NE (nullptr, reservation);

    store.release_owner_lease (owner_a).result ().value ();
    const auto owner_b = claim_owner (store, "capacity-owner-b");
    descriptor.lifecycle_generation = 2;
    descriptor.descriptor_revision = 2;
    descriptor.owner_id = owner_b.owner_id;
    descriptor.lease_generation = owner_b.lease_generation;
    ASSERT_EQ (location_write_status_t::stored,
               store.update_mesh_node (descriptor, location_write_intent_t::new_claim)
                 .result ()
                 .value ()
                 .status);
    auto listed = store.list_mesh_nodes ("play").result ().value ();
    ASSERT_EQ (1u, listed.items.size ());
    EXPECT_EQ (1u, listed.items.front ().capacity.actors.reserved);

    const auto aborted = store.abort ({request.key, reservation->fence}).result ().value ();
    ASSERT_NE (nullptr, std::get_if<object_aborted_t> (&aborted));
    listed = store.list_mesh_nodes ("play").result ().value ();
    ASSERT_EQ (1u, listed.items.size ());
    EXPECT_EQ (0u, listed.items.front ().capacity.actors.reserved);
}

TEST (ZLinkFrameworkInMemoryLocationStore, CapacityUnderflowReportsCorruptionWithoutMutation)
{
    using namespace zlink::framework;
    in_memory_location_repository_t store;
    store.configure_reclaim_margin (std::chrono::milliseconds::zero ());
    const auto owner = claim_owner (store, "capacity-corruption-owner");
    publish_mesh_node (store, "capacity-corruption-node", owner);
    object_reserve_request_t request{
      .key = {placement_object_kind_t::actor, "capacity-corruption-reservation"},
      .intent = {.stable_type = "player"},
      .target = {.mesh_name = "play",
                 .node_rid = node_rid_t::from_string ("capacity-corruption-node"),
                 .node_lifecycle_generation = 1,
                 .owner = owner},
      .capacity_bundle = {.actor_slots = 1}};
    const auto reserved = store.reserve (request).result ().value ();
    const auto *reservation = std::get_if<object_reserved_t> (&reserved);
    ASSERT_NE (nullptr, reservation);

    runtime::in_memory_location_repository_test_access_t::clear_actor_pending_capacity (
      store, request.target);
    const auto capacity_before =
      store.list_mesh_nodes ("play").result ().value ().items.front ().capacity.actors;
    EXPECT_THROW (store.abort ({request.key, reservation->fence}).result ().value (),
                  framework_exception_t);
    try {
        (void) store.abort ({request.key, reservation->fence}).result ().value ();
        FAIL () << "underflow retry unexpectedly changed the reservation";
    }
    catch (const framework_exception_t &error) {
        EXPECT_EQ (framework_error_kind_t::data_lost, error.kind ());
    }
    const auto capacity_after =
      store.list_mesh_nodes ("play").result ().value ().items.front ().capacity.actors;
    EXPECT_EQ (capacity_before.reserved, capacity_after.reserved);
    EXPECT_EQ (capacity_before.active, capacity_after.active);
    const auto authority = std::get<authority_snapshot_t> (
      store.read_authority (actor_authority_key (request.key.global_id)).result ().value ());
    EXPECT_EQ (reservation->creating.store_version, authority.store_version);
    EXPECT_EQ (placement_allocation_state_t::reserved, authority.allocation.state);
}

TEST (ZLinkFrameworkInMemoryLocationStore, CreationRejectionUnderflowPreservesAuthority)
{
    using namespace zlink::framework;
    in_memory_location_repository_t store;
    store.configure_reclaim_margin (std::chrono::milliseconds::zero ());
    const auto owner = claim_owner (store, "capacity-rejection-owner");
    publish_mesh_node (store, "capacity-rejection-node", owner);
    object_reserve_request_t request{
      .key = {placement_object_kind_t::actor, "capacity-rejection-reservation"},
      .intent = {.stable_type = "player"},
      .target = {.mesh_name = "play",
                 .node_rid = node_rid_t::from_string ("capacity-rejection-node"),
                 .node_lifecycle_generation = 1,
                 .owner = owner},
      .capacity_bundle = {.actor_slots = 1}};
    const auto reserved = std::get<object_reserved_t> (store.reserve (request).result ().value ());
    const creation_operation_identity_t operation{
      node_rid_t::from_string ("source-node"), 7, {11, 14}};
    creation_terminal_publication_t publication{
      operation, {std::byte{'n'}}, std::chrono::system_clock::now () + std::chrono::seconds (30)};
    runtime::in_memory_location_repository_test_access_t::clear_actor_pending_capacity (
      store, request.target);
    const auto capacity_before =
      store.list_mesh_nodes ("play").result ().value ().items.front ().capacity.actors;

    EXPECT_THROW (
      store
        .complete_creation ({request.key, reserved.fence, object_creation_rejected_t{publication}})
        .result ()
        .value (),
      framework_exception_t);
    try {
        (void) store
          .complete_creation (
            {request.key, reserved.fence, object_creation_rejected_t{publication}})
          .result ()
          .value ();
        FAIL () << "underflow retry unexpectedly changed the reservation";
    }
    catch (const framework_exception_t &error) {
        EXPECT_EQ (framework_error_kind_t::data_lost, error.kind ());
    }
    const auto capacity_after =
      store.list_mesh_nodes ("play").result ().value ().items.front ().capacity.actors;
    EXPECT_EQ (capacity_before.reserved, capacity_after.reserved);
    EXPECT_EQ (capacity_before.active, capacity_after.active);
    const auto authority = std::get<authority_snapshot_t> (
      store.read_authority (actor_authority_key (request.key.global_id)).result ().value ());
    EXPECT_EQ (reserved.creating.store_version, authority.store_version);
    EXPECT_EQ (placement_allocation_state_t::reserved, authority.allocation.state);
    EXPECT_FALSE (store.read_creation_terminal (operation).result ().value ());
}

TEST (ZLinkFrameworkInMemoryLocationStore, EndedReservationUnderflowPreservesAuthority)
{
    using namespace zlink::framework;
    in_memory_location_repository_t store;
    store.configure_reclaim_margin (std::chrono::milliseconds::zero ());
    const auto owner_a = claim_owner (store, "capacity-ended-owner-a");
    auto descriptor = make_mesh_node ("capacity-ended-node", owner_a, 2);
    ASSERT_EQ (location_write_status_t::stored,
               store.update_mesh_node (descriptor, location_write_intent_t::new_claim)
                 .result ()
                 .value ()
                 .status);
    object_reserve_request_t request{
      .key = {placement_object_kind_t::actor, "capacity-ended-reservation"},
      .intent = {.stable_type = "player"},
      .target = {.mesh_name = "play",
                 .node_rid = node_rid_t::from_string ("capacity-ended-node"),
                 .node_lifecycle_generation = 1,
                 .owner = owner_a},
      .capacity_bundle = {.actor_slots = 1}};
    const auto reserved = std::get<object_reserved_t> (store.reserve (request).result ().value ());
    store.release_owner_lease (owner_a).result ().value ();
    const auto owner_b = claim_owner (store, "capacity-ended-owner-b");
    descriptor.lifecycle_generation = 2;
    descriptor.descriptor_revision = 2;
    descriptor.owner_id = owner_b.owner_id;
    descriptor.lease_generation = owner_b.lease_generation;
    ASSERT_EQ (location_write_status_t::stored,
               store.update_mesh_node (descriptor, location_write_intent_t::new_claim)
                 .result ()
                 .value ()
                 .status);
    runtime::in_memory_location_repository_test_access_t::clear_actor_pending_capacity (
      store, request.target);
    const auto capacity_before =
      store.list_mesh_nodes ("play").result ().value ().items.front ().capacity.actors;

    EXPECT_THROW (store.reserve (request).result ().value (), framework_exception_t);
    try {
        (void) store.reserve (request).result ().value ();
        FAIL () << "underflow retry unexpectedly changed the reservation";
    }
    catch (const framework_exception_t &error) {
        EXPECT_EQ (framework_error_kind_t::data_lost, error.kind ());
    }
    const auto capacity_after =
      store.list_mesh_nodes ("play").result ().value ().items.front ().capacity.actors;
    EXPECT_EQ (capacity_before.reserved, capacity_after.reserved);
    EXPECT_EQ (capacity_before.active, capacity_after.active);
    const auto authority = std::get<authority_snapshot_t> (
      store.read_authority (actor_authority_key (request.key.global_id)).result ().value ());
    EXPECT_EQ (reserved.creating.store_version, authority.store_version);
    EXPECT_EQ (placement_allocation_state_t::reserved, authority.allocation.state);
}

TEST (ZLinkFrameworkInMemoryLocationStore, AuthorityRestorePreservesIdentityWithoutLiveOwnerLease)
{
    using namespace zlink::framework;
    in_memory_location_repository_t store;
    store.configure_reclaim_margin (std::chrono::milliseconds::zero ());
    const auto owner = claim_owner (store, "restore-owner");
    publish_mesh_node (store, "restore-node", owner);

    const object_reserve_request_t request{
      .key = {placement_object_kind_t::actor, "restore-actor"},
      .intent = {.stable_type = "player"},
      .target = {.mesh_name = "play",
                 .node_rid = node_rid_t::from_string ("restore-node"),
                 .node_lifecycle_generation = 1,
                 .owner = owner},
      .creating_payload = {std::byte{0x01}},
      .capacity_bundle = {.actor_slots = 1}};
    const auto reserved = store.reserve (request).result ().value ();
    const auto *reservation = std::get_if<object_reserved_t> (&reserved);
    ASSERT_NE (nullptr, reservation);
    const auto committed =
      store.commit ({request.key, reservation->fence, {std::byte{0x02}}}).result ().value ();
    const auto *ready = std::get_if<object_committed_t> (&committed);
    ASSERT_NE (nullptr, ready);

    store.release_owner_lease (owner).result ().value ();
    const auto wrong_owner = store
                               .compare_exchange_authority (
                                 actor_authority_key ("restore-actor"), ready->ready.store_version,
                                 authority_restore_t{{std::byte{0x03}}, {"other-owner", 1}})
                               .result ()
                               .value ();
    EXPECT_NE (nullptr, std::get_if<authority_conflict_t> (&wrong_owner));

    const auto restored = store
                            .compare_exchange_authority (
                              actor_authority_key ("restore-actor"), ready->ready.store_version,
                              authority_restore_t{{std::byte{0x04}}, owner})
                            .result ()
                            .value ();
    const auto *stored = std::get_if<authority_stored_t> (&restored);
    ASSERT_NE (nullptr, stored);
    EXPECT_EQ ((std::vector<std::byte>{std::byte{0x04}}), stored->snapshot.payload);
    EXPECT_EQ (ready->ready.object_generation, stored->snapshot.object_generation);
    EXPECT_EQ (ready->ready.authority_owner_generation,
               stored->snapshot.authority_owner_generation);
    EXPECT_EQ (ready->ready.owner.owner_id, stored->snapshot.owner.owner_id);
    EXPECT_EQ (ready->ready.owner.lease_generation, stored->snapshot.owner.lease_generation);
    EXPECT_EQ (ready->ready.allocation.target.node_rid.value (),
               stored->snapshot.allocation.target.node_rid.value ());

    const auto stale = store
                         .compare_exchange_authority (actor_authority_key ("restore-actor"),
                                                      ready->ready.store_version,
                                                      authority_restore_t{{std::byte{0x05}}, owner})
                         .result ()
                         .value ();
    EXPECT_NE (nullptr, std::get_if<authority_conflict_t> (&stale));
}

TEST (ZLinkFrameworkInMemoryLocationStore, ReincarnateIssuesGenerationPairWithoutReallocating)
{
    using namespace zlink::framework;
    in_memory_location_repository_t store;
    store.configure_reclaim_margin (std::chrono::milliseconds::zero ());
    const auto owner = claim_owner (store, "reincarnate-owner");
    publish_mesh_node (store, "reincarnate-node", owner, 1);
    object_reserve_request_t request{
      .key = {placement_object_kind_t::actor, "reincarnate-actor"},
      .intent = {.stable_type = "player"},
      .target = {"play", node_rid_t::from_string ("reincarnate-node"), 1, owner},
      .capacity_bundle = {.actor_slots = 1}};
    const auto reserved = std::get<object_reserved_t> (store.reserve (request).result ().value ());
    const auto key = actor_authority_key (request.key.global_id);
    EXPECT_TRUE (std::holds_alternative<authority_conflict_t> (
      store
        .compare_exchange_authority (key, reserved.creating.store_version,
                                     authority_reincarnate_t{{std::byte{0x01}}})
        .result ()
        .value ()));
    const auto ready =
      std::get<object_committed_t> (
        store.commit ({request.key, reserved.fence, {std::byte{0x02}}}).result ().value ())
        .ready;
    const auto reincarnated =
      store
        .compare_exchange_authority (key, ready.store_version,
                                     authority_reincarnate_t{{std::byte{0x03}}})
        .result ()
        .value ();
    const auto *stored = std::get_if<authority_stored_t> (&reincarnated);
    ASSERT_NE (nullptr, stored);
    EXPECT_GT (stored->snapshot.object_generation, ready.object_generation);
    EXPECT_GT (stored->snapshot.authority_owner_generation, ready.authority_owner_generation);
    EXPECT_NE (stored->snapshot.store_version, ready.store_version);
    EXPECT_EQ (stored->snapshot.owner.owner_id, owner.owner_id);
    EXPECT_EQ (stored->snapshot.owner.lease_generation, owner.lease_generation);
    EXPECT_EQ (stored->snapshot.allocation.target.node_rid.value (),
               ready.allocation.target.node_rid.value ());
    EXPECT_EQ (stored->snapshot.allocation.capacity_bundle.actor_slots, 1);
    EXPECT_EQ (stored->snapshot.allocation.state, placement_allocation_state_t::active);
    for (const auto &mutation :
         std::vector<authority_mutation_t>{authority_reincarnate_t{}, authority_delete_t{}})
        EXPECT_TRUE (std::holds_alternative<authority_conflict_t> (
          store.compare_exchange_authority (key, ready.store_version, mutation)
            .result ()
            .value ()));
    auto other = request;
    other.key.global_id = "reincarnate-over-capacity";
    EXPECT_TRUE (std::holds_alternative<object_placement_capacity_exhausted_t> (
      store.reserve (other).result ().value ()));
    store.release_owner_lease (owner).result ().value ();
    EXPECT_TRUE (std::holds_alternative<authority_conflict_t> (
      store
        .compare_exchange_authority (key, stored->snapshot.store_version,
                                     authority_reincarnate_t{{std::byte{0x04}}})
        .result ()
        .value ()));
    const auto current =
      std::get<authority_snapshot_t> (store.read_authority (key).result ().value ());
    EXPECT_EQ (current.store_version, stored->snapshot.store_version);
    EXPECT_EQ (current.payload, stored->snapshot.payload);
}

TEST (ZLinkFrameworkInMemoryLocationStore,
      StoreRevisionExhaustionDoesNotReuseVersionOrMutateAuthority)
{
    using namespace zlink::framework;
    const auto max_revision =
      static_cast<std::uint64_t> (std::numeric_limits<std::int64_t>::max ());
    in_memory_location_repository_t store{max_revision - 2};
    store.configure_reclaim_margin (std::chrono::milliseconds::zero ());
    const auto owner =
      std::get<owner_lease_claimed_t> (
        store.claim_owner_lease ("owner-max", std::chrono::seconds (15)).result ().value ())
        .token;
    publish_mesh_node (store, "node-max", owner);
    object_reserve_request_t request{.key = {placement_object_kind_t::actor, "max-revision"},
                                     .intent = {.stable_type = "player"},
                                     .target = {.mesh_name = "play",
                                                .node_rid = node_rid_t::from_string ("node-max"),
                                                .node_lifecycle_generation = 1,
                                                .owner = owner},
                                     .capacity_bundle = {.actor_slots = 1}};
    const auto reserved = std::get<object_reserved_t> (store.reserve (request).result ().value ());
    const auto committed = std::get<object_committed_t> (
      store.commit ({request.key, reserved.fence, {std::byte{0x01}}}).result ().value ());
    ASSERT_EQ (std::to_string (max_revision), committed.ready.store_version);

    for (const auto &mutation : std::vector<authority_mutation_t>{
           authority_put_t{{std::byte{0x02}}}, authority_reincarnate_t{{std::byte{0x02}}}}) {
        const auto result = store
                              .compare_exchange_authority (actor_authority_key ("max-revision"),
                                                           committed.ready.store_version, mutation)
                              .result ()
                              .value ();
        EXPECT_NE (nullptr, std::get_if<authority_generation_exhausted_t> (&result));
    }
    const auto current = std::get<authority_snapshot_t> (
      store.read_authority (actor_authority_key ("max-revision")).result ().value ());
    EXPECT_EQ (committed.ready.store_version, current.store_version);
    EXPECT_EQ (committed.ready.payload, current.payload);
}

TEST (ZLinkFrameworkInMemoryLocationStore, EncodedAuthorityLimitPreservesReservationAndReady)
{
    using namespace zlink::framework;
    in_memory_location_repository_t store;
    const auto owner = claim_owner (store, "size-owner");
    publish_mesh_node (store, "size-node", owner, 1);
    object_reserve_request_t request{
      .key = {placement_object_kind_t::actor, "size-actor"},
      .intent = {.stable_type = "player"},
      .target = {"play", node_rid_t::from_string ("size-node"), 1, owner},
      .capacity_bundle = {.actor_slots = 1},
      .creation_request = {std::byte{0x42}}};
    const auto key = actor_authority_key (request.key.global_id);
    const std::vector<std::byte> oversized (900 * 1024);
    request.creating_payload = oversized;
    EXPECT_THROW ((void) store.reserve (request).result ().value (), std::invalid_argument);
    EXPECT_TRUE (
      std::holds_alternative<authority_missing_t> (store.read_authority (key).result ().value ()));

    request.creating_payload.clear ();
    const auto reserved = std::get<object_reserved_t> (store.reserve (request).result ().value ());
    EXPECT_EQ (reserved.creating.object_generation, 1u);
    ASSERT_TRUE (reserved.creating.pending_creation);
    EXPECT_THROW ((void) store.commit ({request.key, reserved.fence, oversized}).result ().value (),
                  std::invalid_argument);

    const creation_terminal_publication_t publication{
      {node_rid_t::from_string ("size-source"), 1, {5, 9}},
      {std::byte{0x42}},
      std::chrono::system_clock::now () + std::chrono::seconds (30)};
    EXPECT_THROW ((void) store
                    .complete_creation ({request.key, reserved.fence,
                                         object_creation_completed_t{oversized, publication}})
                    .result ()
                    .value (),
                  std::invalid_argument);
    EXPECT_FALSE (store.read_creation_terminal (publication.operation).result ().value ());
    const auto creating =
      std::get<authority_snapshot_t> (store.read_authority (key).result ().value ());
    EXPECT_EQ (creating.store_version, reserved.creating.store_version);
    EXPECT_EQ (store.read_creation_request (*reserved.creating.pending_creation).result ().value (),
               std::optional{request.creation_request});

    const auto committed = std::get<object_committed_t> (
      store.commit ({request.key, reserved.fence, {std::byte{0x43}}}).result ().value ());
    EXPECT_THROW (
      (void) store
        .compare_exchange_authority (key, committed.ready.store_version, authority_put_t{oversized})
        .result ()
        .value (),
      std::invalid_argument);
    EXPECT_THROW ((void) store
                    .compare_exchange_authority (key, committed.ready.store_version,
                                                 authority_restore_t{owner, oversized})
                    .result ()
                    .value (),
                  std::invalid_argument);
    const auto ready =
      std::get<authority_snapshot_t> (store.read_authority (key).result ().value ());
    EXPECT_EQ (ready.store_version, committed.ready.store_version);
    EXPECT_EQ (ready.payload, committed.ready.payload);
}

TEST (ZLinkFrameworkInMemoryLocationStore, OwnerRemovalDeletesRequestWithCorruptReference)
{
    using namespace zlink::framework;
    in_memory_location_repository_t store;
    const auto owner = claim_owner (store, "corrupt-reference-owner");
    publish_mesh_node (store, "corrupt-reference-node", owner, 1);
    const object_reserve_request_t request{
      .key = {placement_object_kind_t::actor, "corrupt-reference-actor"},
      .intent = {.stable_type = "player"},
      .target = {"play", node_rid_t::from_string ("corrupt-reference-node"), 1, owner},
      .capacity_bundle = {.actor_slots = 1},
      .creation_request = {std::byte{0x42}}};
    const auto key = actor_authority_key (request.key.global_id);
    const auto reserved = std::get<object_reserved_t> (store.reserve (request).result ().value ());
    ASSERT_TRUE (reserved.creating.pending_creation);
    const auto &pending = *reserved.creating.pending_creation;
    ASSERT_EQ (store.read_creation_request (pending).result ().value (),
               std::optional{request.creation_request});
    runtime::in_memory_location_repository_test_access_t::corrupt_creation_reference (store, key);

    EXPECT_EQ (store.remove_all_by_owner (owner).result ().value (), 1);
    EXPECT_FALSE (store.read_creation_request (pending).result ().value ());
    EXPECT_TRUE (
      std::holds_alternative<authority_missing_t> (store.read_authority (key).result ().value ()));
    EXPECT_TRUE (
      std::holds_alternative<object_reserved_t> (store.reserve (request).result ().value ()));
}

TEST (ZLinkFrameworkInMemoryLocationStore, CreationTerminalDedupesOnlyTheSameOperation)
{
    using namespace zlink::framework;
    in_memory_location_repository_t store;
    store.configure_reclaim_margin (std::chrono::milliseconds::zero ());
    const auto owner = claim_owner (store, "creation-owner");
    publish_mesh_node (store, "creation-node", owner);

    const creation_operation_identity_t first_operation{
      node_rid_t::from_string ("source-node"), 7, {11, 13}};
    object_reserve_request_t request{
      .key = {placement_object_kind_t::actor, "actor-terminal"},
      .intent = {.stable_type = "player"},
      .target = {.mesh_name = "play",
                 .node_rid = node_rid_t::from_string ("creation-node"),
                 .node_lifecycle_generation = 1,
                 .owner = owner},
      .capacity_bundle = {.actor_slots = 1}};
    const auto reserved = std::get<object_reserved_t> (store.reserve (request).result ().value ());

    const std::vector<std::byte> envelope{std::byte{'r'}, std::byte{'e'}, std::byte{'j'}};
    creation_terminal_publication_t publication{
      first_operation, envelope, std::chrono::system_clock::now () + std::chrono::seconds (30)};
    const auto completed =
      store
        .complete_creation ({request.key, reserved.fence, object_creation_rejected_t{publication}})
        .result ()
        .value ();
    ASSERT_NE (nullptr, std::get_if<object_creation_completed_result_t> (&completed));
    const auto terminal = store.read_creation_terminal (first_operation).result ().value ();
    ASSERT_TRUE (terminal);
    EXPECT_EQ (envelope, terminal->terminal_envelope);

    auto second = request;
    EXPECT_NE (nullptr,
               std::get_if<object_reserved_t> (&store.reserve (second).result ().value ()));
}

TEST (ZLinkFrameworkInMemoryLocationStore, AggregateRequiresExactCapacityBundle)
{
    using namespace zlink::framework;
    in_memory_location_repository_t store;
    store.configure_reclaim_margin (std::chrono::milliseconds::zero ());
    const auto owner_a = claim_owner (store, "owner-a");
    const auto owner_b = claim_owner (store, "owner-b");
    publish_mesh_node (store, "node-a", owner_a);
    publish_mesh_node (store, "node-b", owner_b);

    const auto create = [&] (placement_object_kind_t kind, std::string stable_type, std::string id,
                             std::byte marker) -> authority_snapshot_t {
        object_reserve_request_t request{
          .key = {kind, id},
          .intent = {.stable_type = stable_type},
          .target = {.mesh_name = "play",
                     .node_rid = node_rid_t::from_string ("node-a"),
                     .node_lifecycle_generation = 1,
                     .owner = owner_a},
          .creating_payload = {marker},
          .capacity_bundle = kind == placement_object_kind_t::actor
                               ? placement_capacity_bundle_t{.actor_slots = 1}
                               : placement_capacity_bundle_t{
                                   .spot_slots = 1,
                                   .spot_type = spot_type_capacity_delta_t{
                                     .object_kind = kind, .stable_type = stable_type, .slots = 1}}};
        const auto reserved = store.reserve (request).result ().value ();
        const auto &fence = std::get<object_reserved_t> (reserved).fence;
        return std::get<object_committed_t> (
                 store.commit ({request.key, fence, {marker}}).result ().value ())
          .ready;
    };
    const auto spot =
      create (placement_object_kind_t::user_spot, "room", "aggregate-room", std::byte{0x11});
    const auto second =
      create (placement_object_kind_t::actor, "player", "aggregate-actor", std::byte{0x12});

    aggregate_prepare_request_t request;
    request.aggregate_id.value[15] = std::byte{0x21};
    request.aggregate_generation = 1;
    const auto spot_key = spot_authority_key ("aggregate-room");
    namespace aggregate_codec = zlink::framework::runtime::authority_aggregate_codec;
    const aggregate_codec::json_t source{
      {"nodeRid", zlink::routing_id_t::from ("node-a").to_hex ()},
      {"nodeGeneration", "1"},
      {"ownerId", owner_a.owner_id},
      {"ownerLeaseGeneration", std::to_string (owner_a.lease_generation)}};
    auto coordinator = source;
    coordinator["expectedStoreVersion"] = spot.store_version;
    aggregate_codec::json_t relocation{
      {"relocationId", zlink::framework::runtime::aggregate_inventory::uuid (request.aggregate_id)},
      {"phase", "prepared"},
      {"source", source},
      {"target",
       {{"nodeRid", zlink::routing_id_t::from ("node-b").to_hex ()},
        {"nodeGeneration", "1"},
        {"ownerId", owner_b.owner_id},
        {"ownerLeaseGeneration", std::to_string (owner_b.lease_generation)},
        {"attemptGeneration", "2"}}},
      {"coordinator", std::move (coordinator)},
      {"sourceInventorySha256", std::string (64, 'a')},
      {"applicationVersion", "42"}};
    authority_put_t put{spot.payload};
    put.replace_aggregate = aggregate_codec::read ({{"relocation", relocation}});
    const auto stored =
      store.compare_exchange_authority (spot_key, spot.store_version, std::move (put))
        .result ()
        .value ();
    ASSERT_TRUE (std::holds_alternative<authority_stored_t> (stored));
    const auto &first = std::get<authority_stored_t> (stored).snapshot;
    request.participants = {{spot_key,
                             first.store_version,
                             authority_generation_transition_t::new_owner,
                             {std::byte{0x31}},
                             {}},
                            {actor_authority_key ("aggregate-actor"),
                             second.store_version,
                             authority_generation_transition_t::new_owner,
                             {std::byte{0x32}},
                             {}}};
    std::sort (
      request.participants.begin (), request.participants.end (),
      [] (const auto &left, const auto &right) { return left.key.value < right.key.value; });
    request.target_descriptor = {.mesh_name = "play", .rid = zlink::routing_id_t::from ("node-b")};
    request.target_descriptor_lifecycle_generation = 1;
    request.target_owner = owner_b;

    request.capacity_bundle = {
      .actor_slots = 2,
      .spot_slots = 1,
      .spot_type = spot_type_capacity_delta_t{
        .object_kind = placement_object_kind_t::user_spot, .stable_type = "room", .slots = 1}};
    EXPECT_NE (nullptr, std::get_if<aggregate_prepare_conflict_t> (
                          &store.prepare_aggregate (request).result ().value ()));
    request.capacity_bundle.actor_slots = 1;
    auto unsupported_membership = request;
    unsupported_membership.aggregate_id.value[14] = std::byte{0x22};
    unsupported_membership.participants.front ().membership_mutation = {std::byte{0x01}};
    EXPECT_NE (nullptr, std::get_if<aggregate_prepare_conflict_t> (
                          &store.prepare_aggregate (unsupported_membership).result ().value ()));
    EXPECT_EQ (first.store_version,
               std::get<authority_snapshot_t> (store.read_authority (spot_key).result ().value ())
                 .store_version);
    EXPECT_EQ (second.store_version,
               std::get<authority_snapshot_t> (
                 store.read_authority (actor_authority_key ("aggregate-actor")).result ().value ())
                 .store_version);

    store.release_owner_lease (owner_a).result ().value ();
    const auto prepared = store.prepare_aggregate (request).result ().value ();
    const auto *prepared_value = std::get_if<aggregate_prepared_t> (&prepared);
    ASSERT_NE (nullptr, prepared_value);
    EXPECT_EQ (aggregate_commit_result_t::committed,
               store.commit_aggregate (prepared_value->fence).result ().value ());
    const auto after = store.read_authority (spot_key).result ().value ();
    const auto *snapshot = std::get_if<authority_snapshot_t> (&after);
    ASSERT_NE (snapshot, nullptr);
    EXPECT_EQ (owner_b.lease_generation, snapshot->owner.lease_generation);
    ASSERT_TRUE (snapshot->aggregate && snapshot->aggregate->relocation);
    EXPECT_EQ (snapshot->aggregate->relocation->phase, "committed");
    relocation["phase"] = "committed";
    EXPECT_EQ (snapshot->aggregate->encoded.at ("relocation"), relocation);
    EXPECT_EQ (owner_b.lease_generation,
               std::get<authority_snapshot_t> (
                 store.read_authority (actor_authority_key ("aggregate-actor")).result ().value ())
                 .owner.lease_generation);
}

TEST (ZLinkFrameworkInMemoryLocationStore, AggregateMovesCapacityOnce)
{
    using namespace zlink::framework;
    in_memory_location_repository_t store;
    store.configure_reclaim_margin (std::chrono::milliseconds::zero ());
    const auto owner_a = claim_owner (store, "fence-source");
    const auto owner_b = claim_owner (store, "fence-target");
    publish_mesh_node (store, "fence-source-node", owner_a);
    publish_mesh_node (store, "fence-target-node", owner_b);

    const auto create = [&] (placement_object_kind_t kind, std::string stable_type, std::string id,
                             std::byte marker) {
        object_reserve_request_t request;
        request.key = {kind, std::move (id)};
        request.intent.stable_type = stable_type;
        request.target = {.mesh_name = "play",
                          .node_rid = node_rid_t::from_string ("fence-source-node"),
                          .node_lifecycle_generation = 1,
                          .owner = owner_a};
        request.creating_payload = {marker};
        request.capacity_bundle =
          kind == placement_object_kind_t::actor
            ? placement_capacity_bundle_t{.actor_slots = 1}
            : placement_capacity_bundle_t{.spot_slots = 1,
                                          .spot_type = spot_type_capacity_delta_t{
                                            placement_object_kind_t::user_spot, stable_type, 1}};
        const auto reserved = store.reserve (request).result ().value ();
        const auto *reservation = std::get_if<object_reserved_t> (&reserved);
        EXPECT_NE (reservation, nullptr);
        const auto committed =
          store.commit ({request.key, reservation->fence, {marker}}).result ().value ();
        return std::get<object_committed_t> (committed).ready;
    };

    const auto spot =
      create (placement_object_kind_t::user_spot, "room", "fenced-room", std::byte{0x11});
    const auto actor =
      create (placement_object_kind_t::actor, "player", "fenced-actor", std::byte{0x12});

    aggregate_prepare_request_t request;
    request.aggregate_id.value[15] = std::byte{3};
    request.aggregate_generation = 1;
    request.participants = {{actor_authority_key ("fenced-actor"),
                             actor.store_version,
                             authority_generation_transition_t::new_owner,
                             {std::byte{0x21}},
                             {}},
                            {spot_authority_key ("fenced-room"),
                             spot.store_version,
                             authority_generation_transition_t::new_owner,
                             {std::byte{0x22}},
                             {}}};
    request.target_descriptor = {"play", zlink::routing_id_t::from ("fence-target-node")};
    request.target_descriptor_lifecycle_generation = 1;
    request.capacity_bundle = {
      .actor_slots = 1,
      .spot_slots = 1,
      .spot_type = spot_type_capacity_delta_t{placement_object_kind_t::user_spot, "room", 1}};
    request.target_owner = owner_b;

    const auto prepared = store.prepare_aggregate (request).result ().value ();
    const auto *fence = std::get_if<aggregate_prepared_t> (&prepared);
    ASSERT_NE (fence, nullptr);
    zlink::framework::runtime::in_memory_location_repository_test_access_t::stop_mesh_node (
      store, "play", "fence-target-node");
    const auto before_commit = store.list_mesh_nodes ("play").result ().value ();
    for (const auto &mutation : std::vector<authority_mutation_t>{
           authority_put_t{}, authority_reincarnate_t{}, authority_delete_t{}})
        EXPECT_TRUE (std::holds_alternative<authority_conflict_t> (
          store
            .compare_exchange_authority (actor_authority_key ("fenced-actor"), actor.store_version,
                                         mutation)
            .result ()
            .value ()));
    EXPECT_EQ (actor.store_version,
               std::get<authority_snapshot_t> (
                 store.read_authority (actor_authority_key ("fenced-actor")).result ().value ())
                 .store_version);
    ASSERT_EQ (before_commit.items.size (), 2u);
    const auto target_before =
      std::find_if (before_commit.items.begin (), before_commit.items.end (),
                    [] (const auto &node) { return node.rid.to_string () == "fence-target-node"; });
    ASSERT_NE (target_before, before_commit.items.end ());
    EXPECT_EQ (target_before->capacity.actors.reserved, 1u);
    EXPECT_EQ (target_before->capacity.spots.reserved, 1u);

    EXPECT_EQ (store.commit_aggregate (fence->fence).result ().value (),
               aggregate_commit_result_t::committed);
    const auto after_commit = store.list_mesh_nodes ("play").result ().value ();
    const auto target_after =
      std::find_if (after_commit.items.begin (), after_commit.items.end (),
                    [] (const auto &node) { return node.rid.to_string () == "fence-target-node"; });
    ASSERT_NE (target_after, after_commit.items.end ());
    EXPECT_EQ (target_after->capacity.actors.reserved, 0u);
    EXPECT_EQ (target_after->capacity.actors.active, 1u);
    EXPECT_EQ (target_after->capacity.spots.reserved, 0u);
    EXPECT_EQ (target_after->capacity.spots.active, 1u);
    EXPECT_EQ (store.commit_aggregate (fence->fence).result ().value (),
               aggregate_commit_result_t::already_committed);
}

TEST (ZLinkFrameworkInMemoryLocationStore,
      AggregateInventoryUsesBoundedLeafPagesWithoutTotalCountCap)
{
    using namespace zlink::framework;
    using zlink::framework::aggregate_participant_t;
    using namespace zlink::framework::runtime::aggregate_inventory;
    std::vector<aggregate_participant_t> participants;
    participants.reserve (2049);
    for (std::size_t index = 0; index < 2049; ++index) {
        aggregate_participant_t participant;
        participant.key.value = std::to_string (index) + ":inventory-actor";
        participant.expected_store_version = std::to_string (index + 1);
        participant.authority_payload = {std::byte{0x01}};
        participants.push_back (std::move (participant));
    }

    const auto tree = build_tree (participants);
    ASSERT_EQ (tree.root.at ("totalCount"), 2049u);
    ASSERT_EQ (tree.root.at ("topLevel"), 1u);
    ASSERT_EQ (tree.pages.size (), 4u);
    const auto &parent = tree.pages.back ();
    ASSERT_EQ (parent.body.at ("children").size (), 3u);
    for (std::size_t index = 0; index < 3; ++index) {
        const auto &page = tree.pages[index];
        EXPECT_EQ (page.body.at ("index"), index);
        EXPECT_EQ (page.body.at ("startIndex"), page_item_limit * index);
        EXPECT_EQ (page.body.at ("entries").size (), index == 2 ? 1u : page_item_limit);
        EXPECT_LE (page.body.dump ().size (), page_byte_limit);
        EXPECT_EQ (page.reference.at ("sha256"),
                   zlink::framework::detail::sha256_hex (page.body.dump ()));
        EXPECT_EQ (parent.body.at ("children").at (index), page.reference);
    }
    EXPECT_EQ (tree.root.at ("topPages").at (0), parent.reference);
}

TEST (ZLinkFrameworkInMemoryLocationStore, AggregateInventoryPreservesPageBytesAtByteBoundary)
{
    using zlink::framework::aggregate_participant_t;
    using namespace zlink::framework::runtime::aggregate_inventory;
    std::vector<aggregate_participant_t> participants;
    for (std::size_t index = 0; index < 400; ++index) {
        aggregate_participant_t participant;
        participant.key.value = "inventory-\"escaped\\key-" + std::to_string (1000 + index);
        participant.expected_store_version.assign (3000, 'v');
        participants.push_back (std::move (participant));
    }
    const auto split = build_tree (participants);
    ASSERT_EQ (split.pages.size (), 3u);
    const auto &first = split.pages.front ().body;
    const auto count = first.at ("entryCount").get<std::size_t> ();
    participants.resize (count);
    auto remaining = page_byte_limit - first.dump ().size ();
    for (auto &participant : participants) {
        const auto extra = std::min (remaining, 4096u - participant.expected_store_version.size ());
        participant.expected_store_version.append (extra, 'v');
        remaining -= extra;
    }
    ASSERT_EQ (remaining, 0u);

    const auto exact = build_tree (participants);
    ASSERT_EQ (exact.pages.size (), 1u);
    EXPECT_EQ (exact.pages.front ().body.dump ().size (), page_byte_limit);
    participants.back ().expected_store_version.push_back ('v');
    const auto overflow = build_tree (participants);
    ASSERT_EQ (overflow.pages.size (), 3u);
    EXPECT_EQ (overflow.pages.front ().body.at ("entryCount"), count - 1);
    EXPECT_EQ (overflow.pages[1].body.at ("entryCount"), 1u);
}

TEST (ZLinkFrameworkInMemoryLocationStore, AggregateInventoryHashesLargeRawPayloads)
{
    using zlink::framework::aggregate_participant_t;
    using namespace zlink::framework::runtime::aggregate_inventory;
    std::vector<aggregate_participant_t> participants;
    for (std::size_t index = 0; index < 4; ++index) {
        aggregate_participant_t participant;
        participant.key.value = "inventory-actor-" + std::to_string (index);
        participant.expected_store_version = std::to_string (index + 1);
        participant.authority_payload.assign (page_byte_limit, std::byte{0x01});
        participant.membership_mutation.assign (page_byte_limit, std::byte{0x02});
        participants.push_back (std::move (participant));
    }
    const auto original = build_tree (participants);
    ASSERT_EQ (original.pages.size (), 1u);
    EXPECT_EQ (original.pages.front ().body.at ("entryCount"), participants.size ());
    EXPECT_LT (original.pages.front ().body.dump ().size (), page_byte_limit);
    participants.back ().authority_payload.back () = std::byte{0x03};
    const auto changed = build_tree (participants);
    ASSERT_EQ (changed.pages.size (), 1u);
    EXPECT_EQ (original.pages.front ().body.dump ().size (),
               changed.pages.front ().body.dump ().size ());
    EXPECT_NE (original.root.at ("digestSha256"), changed.root.at ("digestSha256"));
}

TEST (ZLinkFrameworkInMemoryLocationStore, MaintainsOwnerLeasesAndUsesPollingWithoutStampHint)
{
    in_memory_location_repository_t store;
    const auto owner = claim_owner (store, "owner-a");
    const auto lease = store.read_owner_lease ("owner-a").result ().value ();
    const auto *found = std::get_if<owner_lease_found_t> (&lease);
    ASSERT_NE (nullptr, found);
    EXPECT_EQ (owner.lease_generation, found->token.lease_generation);
    EXPECT_GT (found->lease_expires_at, found->store_now);

    const auto stamp = store.get_mesh_node_change_stamp ("play").result ().value ();
    EXPECT_FALSE (stamp.has_value ());
    const auto released = store.release_owner_lease (owner).result ().value ();
    EXPECT_TRUE (std::holds_alternative<zlink::framework::owner_lease_released_t> (released));
    EXPECT_TRUE (std::holds_alternative<zlink::framework::owner_lease_missing_t> (
      store.read_owner_lease ("owner-a").result ().value ()));
}

TEST (ZLinkFrameworkInMemoryLocationStore, LiveMeshNodesExcludePreviousOwnerLeaseGeneration)
{
    in_memory_location_repository_t store;
    store.configure_reclaim_margin (std::chrono::milliseconds::zero ());
    const auto previous = claim_owner (store, "descriptor-owner");
    publish_mesh_node (store, "previous-node", previous);
    ASSERT_TRUE (std::holds_alternative<zlink::framework::owner_lease_released_t> (
      store.release_owner_lease (previous).result ().value ()));

    const auto current = claim_owner (store, previous.owner_id);
    ASSERT_NE (previous.lease_generation, current.lease_generation);
    publish_mesh_node (store, "current-node", current);

    // Raw Store enumeration retains descriptors; Framework validates their owner token.
    const auto stored = store.list_mesh_nodes ("play").result ().value ();
    ASSERT_EQ (2u, stored.items.size ());
    live_location_reader_t reader (store);
    EXPECT_FALSE (reader.owner_available (previous).result ().value ());
    EXPECT_TRUE (reader.owner_available (current).result ().value ());

    const auto live = reader.list_mesh_nodes ("play").result ().value ();
    ASSERT_EQ (1u, live.items.size ());
    EXPECT_EQ (zlink::routing_id_t::from ("current-node"), live.items.front ().rid);
    EXPECT_EQ (current.owner_id, live.items.front ().owner_id);
    EXPECT_EQ (current.lease_generation, live.items.front ().lease_generation);
}


TEST (ZLinkFrameworkInMemoryLocationStore, FanoutPublisherRowsFenceIdentityRevisionAndCleanup)
{
    in_memory_location_repository_t store;
    const auto owner_a = claim_owner (store, "fanout-owner-a");
    const auto owner_b = claim_owner (store, "fanout-owner-b");
    const auto owner_c = claim_owner (store, "fanout-owner-c");

    const fanout_publisher_descriptor_t original{.channel_name = "events",
                                                 .publisher_rid =
                                                   zlink::routing_id_t::from ("publisher-a"),
                                                 .lifecycle_generation = 7,
                                                 .descriptor_revision = 1,
                                                 .endpoint = "tcp://127.0.0.1:7500",
                                                 .state = framework_runtime_state_t::serving,
                                                 .security_identity = "cluster-a",
                                                 .owner_id = owner_a.owner_id,
                                                 .lease_generation = owner_a.lease_generation};
    EXPECT_EQ (location_write_status_t::stored,
               store.update_fanout_publisher (original, location_write_intent_t::new_claim)
                 .result ()
                 .value ()
                 .status);

    auto conflicting = original;
    conflicting.owner_id = owner_b.owner_id;
    conflicting.lease_generation = owner_b.lease_generation;
    EXPECT_EQ (location_write_status_t::rejected_conflict,
               store.update_fanout_publisher (conflicting, location_write_intent_t::new_claim)
                 .result ()
                 .value ()
                 .status);

    auto immutable_change = original;
    immutable_change.descriptor_revision = 2;
    immutable_change.endpoint = "tcp://127.0.0.1:7501";
    EXPECT_EQ (location_write_status_t::rejected_conflict,
               store.update_fanout_publisher (immutable_change, location_write_intent_t::renew)
                 .result ()
                 .value ()
                 .status);

    auto draining = original;
    draining.descriptor_revision = 2;
    draining.state = framework_runtime_state_t::draining;
    EXPECT_EQ (location_write_status_t::stored,
               store.update_fanout_publisher (draining, location_write_intent_t::renew)
                 .result ()
                 .value ()
                 .status);
    auto same_revision_conflict = draining;
    same_revision_conflict.state = framework_runtime_state_t::serving;
    EXPECT_EQ (
      location_write_status_t::rejected_conflict,
      store.update_fanout_publisher (same_revision_conflict, location_write_intent_t::renew)
        .result ()
        .value ()
        .status);
    EXPECT_EQ (location_write_status_t::ignored_stale,
               store.update_fanout_publisher (original, location_write_intent_t::renew)
                 .result ()
                 .value ()
                 .status);

    EXPECT_NE (nullptr, std::get_if<zlink::framework::owner_lease_released_t> (
                          &store.release_owner_lease (owner_a).result ().value ()));
    auto replacement = original;
    replacement.lifecycle_generation = 8;
    replacement.endpoint = "tcp://127.0.0.1:7501";
    replacement.owner_id = owner_b.owner_id;
    replacement.lease_generation = owner_b.lease_generation;
    EXPECT_EQ (location_write_status_t::stored,
               store.update_fanout_publisher (replacement, location_write_intent_t::new_claim)
                 .result ()
                 .value ()
                 .status);

    auto second = original;
    second.publisher_rid = zlink::routing_id_t::from ("publisher-b");
    second.lifecycle_generation = 1;
    second.owner_id = owner_c.owner_id;
    second.lease_generation = owner_c.lease_generation;
    EXPECT_EQ (location_write_status_t::stored,
               store.update_fanout_publisher (second, location_write_intent_t::new_claim)
                 .result ()
                 .value ()
                 .status);

    const auto first_page =
      store.list_fanout_publishers ("events", location_page_request_t{.page_size = 1})
        .result ()
        .value ();
    ASSERT_EQ (1u, first_page.items.size ());
    ASSERT_TRUE (first_page.continuation_token.has_value ());
    const auto second_page =
      store
        .list_fanout_publishers (
          "events", location_page_request_t{.page_size = 1,
                                            .continuation_token = first_page.continuation_token})
        .result ()
        .value ();
    ASSERT_EQ (1u, second_page.items.size ());
    EXPECT_FALSE (second_page.continuation_token.has_value ());

    EXPECT_EQ (location_write_status_t::ignored_stale,
               store
                 .remove_fanout_publisher (
                   fanout_publisher_descriptor_key_t{.channel_name = original.channel_name,
                                                     .publisher_rid = original.publisher_rid},
                   owner_a)
                 .result ()
                 .value ());
    EXPECT_EQ (location_write_status_t::stored,
               store
                 .remove_fanout_publisher (
                   fanout_publisher_descriptor_key_t{.channel_name = replacement.channel_name,
                                                     .publisher_rid = replacement.publisher_rid},
                   owner_b)
                 .result ()
                 .value ());
    EXPECT_EQ (0u, store.remove_all_by_owner (owner_c).result ().value ());
    EXPECT_EQ (1u, store.list_fanout_publishers ("events").result ().value ().items.size ());
}

TEST (ZLinkFrameworkInMemoryLocationStore, FanoutPublisherPageStopsAtFourMiB)
{
    in_memory_location_repository_t store;
    const std::string maximal_escaped_text (255, '\x01');
    const auto owner = claim_owner (store, maximal_escaped_text, std::chrono::seconds (60));
    for (std::size_t index = 0; index < 1000; ++index) {
        const fanout_publisher_descriptor_t descriptor{
          .channel_name = maximal_escaped_text,
          .publisher_rid = zlink::routing_id_t::from ("page-publisher-" + std::to_string (index)),
          .lifecycle_generation = 1,
          .descriptor_revision = 1,
          .endpoint = maximal_escaped_text,
          .state = framework_runtime_state_t::serving,
          .security_identity = maximal_escaped_text,
          .owner_id = owner.owner_id,
          .lease_generation = owner.lease_generation};
        ASSERT_EQ (location_write_status_t::stored,
                   store.update_fanout_publisher (descriptor, location_write_intent_t::new_claim)
                     .result ()
                     .value ()
                     .status);
    }

    const auto first =
      store
        .list_fanout_publishers (maximal_escaped_text, location_page_request_t{.page_size = 1000})
        .result ()
        .value ();
    ASSERT_FALSE (first.items.empty ());
    ASSERT_LT (first.items.size (), 1000u);
    ASSERT_TRUE (first.continuation_token.has_value ());
    std::size_t encoded_upper_bound = 0;
    for (const auto &descriptor : first.items) {
        const auto escaped_text_bytes =
          descriptor.channel_name.size () + descriptor.endpoint.size ()
          + descriptor.security_identity.size () + descriptor.owner_id.size ();
        encoded_upper_bound +=
          512u + escaped_text_bytes * 6u + descriptor.publisher_rid.size () * 2u;
    }
    EXPECT_LE (encoded_upper_bound, 4u * 1024u * 1024u);

    const auto second = store
                          .list_fanout_publishers (
                            maximal_escaped_text,
                            location_page_request_t{.page_size = 1000,
                                                    .continuation_token = first.continuation_token})
                          .result ()
                          .value ();
    EXPECT_EQ (1000u, first.items.size () + second.items.size ());
    EXPECT_FALSE (second.continuation_token.has_value ());
    EXPECT_EQ (0, store.remove_all_by_owner (owner).result ().value ());
}

TEST (ZLinkFrameworkInMemoryLocationStore, SignedWeightBoundariesAreValidatedWithoutNarrowing)
{
    in_memory_location_repository_t store;
    store.configure_reclaim_margin (std::chrono::milliseconds::zero ());
    const auto owner = claim_owner (store, "weight-owner");

    auto upper = make_mesh_node ("weight-upper", owner);
    upper.channel_weights = {{"default", 10000}};
    upper.placement_weight = 10000;
    EXPECT_EQ (
      location_write_status_t::stored,
      store.update_mesh_node (upper, location_write_intent_t::new_claim).result ().value ().status);
    const auto listed =
      store.list_mesh_nodes ("play", location_page_request_t{.page_size = 1000}).result ().value ();
    ASSERT_EQ (1u, listed.items.size ());
    EXPECT_EQ (10000, listed.items.front ().placement_weight);
    EXPECT_EQ (10000, listed.items.front ().channel_weights.at ("default"));

    auto negative = make_mesh_node ("weight-negative", owner);
    negative.channel_weights = {{"default", -1}};
    EXPECT_THROW ((void) store.update_mesh_node (negative, location_write_intent_t::new_claim),
                  std::invalid_argument);

    auto over = make_mesh_node ("weight-over", owner);
    over.placement_weight = 10001;
    EXPECT_THROW ((void) store.update_mesh_node (over, location_write_intent_t::new_claim),
                  std::invalid_argument);

    zlink::framework::client_server_server_descriptor_t server{
      .channel_name = "orders",
      .server_rid = zlink::routing_id_t::from ("weight-server"),
      .lifecycle_generation = 1,
      .descriptor_revision = 1,
      .endpoint = "tcp://127.0.0.1:5002",
      .weight = 10000,
      .state = framework_runtime_state_t::serving,
      .security_identity = "test",
      .owner_id = owner.owner_id,
      .lease_generation = owner.lease_generation};
    EXPECT_EQ (location_write_status_t::stored,
               store.update_client_server (server, location_write_intent_t::new_claim)
                 .result ()
                 .value ()
                 .status);
    server.server_rid = zlink::routing_id_t::from ("weight-server-over");
    server.weight = 10001;
    EXPECT_THROW ((void) store.update_client_server (server, location_write_intent_t::new_claim),
                  std::invalid_argument);
}

} // namespace

#if defined(__linux__)
namespace zlink::framework::runtime
{
struct in_memory_store_continuation_test_access_t
{
    static state_lane_t &lane (in_memory_location_repository_t &store) { return store._lane; }
    static state_lane_t &lane (in_memory_location_store_t &store) { return store._lane; }
};
} // namespace zlink::framework::runtime

namespace
{
using namespace zlink::framework;
using namespace zlink::framework::runtime;

// The child owns a process-wide one-CPU affinity mask before constructing any
// lane, so the production infrastructure factory creates one fixed worker.
template <typename Work> void single_worker_store_child (Work work)
{
    alarm (10); // Watchdog only: barriers below establish the dependency order.
    cpu_set_t allowed;
    CPU_ZERO (&allowed);
    if (sched_getaffinity (getpid (), sizeof (allowed), &allowed) != 0)
        std::_Exit (2);
    cpu_set_t single;
    CPU_ZERO (&single);
    for (int cpu = 0; cpu < CPU_SETSIZE; ++cpu) {
        if (CPU_ISSET (cpu, &allowed)) {
            CPU_SET (cpu, &single);
            break;
        }
    }
    if (sched_setaffinity (getpid (), sizeof (single), &single) != 0)
        std::_Exit (3);
    work ();
    std::_Exit (::testing::Test::HasFailure () ? 1 : 0);
}

template <typename Work>
void probe_store_continuation (state_lane_t &target, bool pending, Work work)
{
    EXPECT_EQ (1u, target.executor ().live_worker_count ());
    std::promise<void> entered, release, sentinel;
    auto released = release.get_future ();
    auto sent = sentinel.get_future ();
    std::promise<task_t<void>> returned;
    auto result = returned.get_future ();
    std::atomic<int> drains{0};
    target.executor ().submit ([&] {
#ifdef ZLINK_FRAMEWORK_DEBUG_WAIT_GUARD
        EXPECT_EQ (&target.executor (), offload_executor_t::current_worker_executor ());
#endif
        entered.set_value ();
        released.wait (); // External controller holds the caller before submission.
        auto task = work ();
        EXPECT_EQ (!pending, task.await_ready ());
        returned.set_value (std::move (task));
    });
    entered.get_future ().wait ();
    if (pending)
        EXPECT_TRUE (target.try_post ([&] { ++drains; }));
    target.executor ().submit ([&] { sentinel.set_value (); });
    release.set_value ();
    auto task = result.get (); // Must return before the queued target drain can run.
    task.result ().value ();
    sent.get ();
    EXPECT_EQ (pending ? 1 : 0, drains.load ());
}

class InMemoryStoreContinuationDeathTest : public ::testing::TestWithParam<bool>
{
};

TEST_P (InMemoryStoreContinuationDeathTest, ScanKeepsCursorAndVersions)
{
    const bool pending = GetParam ();
    ASSERT_EXIT (
      single_worker_store_child ([&] {
          in_memory_location_store_t store;
          store_write_request_t write;
          write.mutations.push_back (store_put_t{store_key_t{"scan/a"}, {std::byte{1}}, {}});
          write.mutations.push_back (store_put_t{store_key_t{"scan/b"}, {std::byte{2}}, {}});
          const auto written = store.write (std::move (write)).result ().value ();
          const auto version =
            std::get<store_write_applied_t> (written).put_versions.front ().version;
          auto operation = [&] () -> task_t<void> {
              const auto first = co_await store.scan ({"scan/", {}, 1});
              const auto &page = std::get<store_scan_page_t> (first);
              EXPECT_EQ (1u, page.items.size ());
              EXPECT_EQ ("scan/a", page.items.front ().key.value);
              EXPECT_EQ (version.value, page.items.front ().value.version.value);
              EXPECT_TRUE (page.next_cursor.has_value ());
              const auto second = co_await store.scan ({"scan/", page.next_cursor, 1});
              const auto &last = std::get<store_scan_page_t> (second);
              EXPECT_EQ ("scan/b", last.items.front ().key.value);
              EXPECT_FALSE (last.next_cursor.has_value ());
              EXPECT_EQ (nullptr, state_lane_t::current ());
          };
          probe_store_continuation (in_memory_store_continuation_test_access_t::lane (store),
                                    pending, operation);
      }),
      ::testing::ExitedWithCode (0), "");
}

TEST_P (InMemoryStoreContinuationDeathTest, MeshPublicationKeepsLeaseAndConflict)
{
    const bool pending = GetParam ();
    ASSERT_EXIT (
      single_worker_store_child ([&] {
          in_memory_location_repository_t store;
          store.configure_reclaim_margin (std::chrono::milliseconds::zero ());
          const auto owner = claim_owner (store, "mesh-continuation");
          auto operation = [&] () -> task_t<void> {
              const auto result = co_await store.update_mesh_node (
                make_mesh_node ("continuation", owner), location_write_intent_t::new_claim);
              EXPECT_EQ (location_write_status_t::stored, result.status);
              EXPECT_EQ (1, result.generation);
              const auto conflict = co_await store.update_mesh_node (
                make_mesh_node ("continuation", owner, 1), location_write_intent_t::new_claim);
              EXPECT_EQ (location_write_status_t::rejected_conflict, conflict.status);
              auto stale = make_mesh_node ("stale", owner);
              ++stale.lease_generation;
              const auto rejected = co_await store.update_mesh_node (
                std::move (stale), location_write_intent_t::new_claim);
              EXPECT_EQ (location_write_status_t::ignored_stale, rejected.status);
              EXPECT_EQ (nullptr, state_lane_t::current ());
          };
          probe_store_continuation (in_memory_store_continuation_test_access_t::lane (store),
                                    pending, operation);
          EXPECT_EQ (1u, store.list_mesh_nodes ("play").result ().value ().items.size ());
      }),
      ::testing::ExitedWithCode (0), "");
}

TEST_P (InMemoryStoreContinuationDeathTest, FanoutPublicationKeepsLeaseAndConflict)
{
    const bool pending = GetParam ();
    ASSERT_EXIT (
      single_worker_store_child ([&] {
          in_memory_location_repository_t store;
          const auto owner = claim_owner (store, "fanout-continuation");
          auto operation = [&] () -> task_t<void> {
              fanout_publisher_descriptor_t descriptor{.channel_name = "events",
                                                       .publisher_rid =
                                                         zlink::routing_id_t::from ("continuation"),
                                                       .lifecycle_generation = 1,
                                                       .descriptor_revision = 1,
                                                       .endpoint = "tcp://127.0.0.1:7500",
                                                       .state = framework_runtime_state_t::serving,
                                                       .security_identity = "test",
                                                       .owner_id = owner.owner_id,
                                                       .lease_generation = owner.lease_generation};
              const auto result = co_await store.update_fanout_publisher (
                descriptor, location_write_intent_t::new_claim);
              EXPECT_EQ (location_write_status_t::stored, result.status);
              EXPECT_EQ (1, result.generation);
              descriptor.endpoint = "tcp://127.0.0.1:7501";
              const auto conflict = co_await store.update_fanout_publisher (
                descriptor, location_write_intent_t::new_claim);
              EXPECT_EQ (location_write_status_t::rejected_conflict, conflict.status);
              ++descriptor.lease_generation;
              const auto rejected = co_await store.update_fanout_publisher (
                std::move (descriptor), location_write_intent_t::renew);
              EXPECT_EQ (location_write_status_t::ignored_stale, rejected.status);
              EXPECT_EQ (nullptr, state_lane_t::current ());
          };
          probe_store_continuation (in_memory_store_continuation_test_access_t::lane (store),
                                    pending, operation);
          EXPECT_EQ (1u, store.list_fanout_publishers ("events").result ().value ().items.size ());
      }),
      ::testing::ExitedWithCode (0), "");
}

TEST_P (InMemoryStoreContinuationDeathTest, SpotCreationKeepsCommitAndRollbackOffWorkerWaits)
{
    const bool pending = GetParam ();
    ASSERT_EXIT (single_worker_store_child ([&] {
                     in_memory_location_repository_t store;
                     store.configure_reclaim_margin (std::chrono::milliseconds::zero ());
                     const auto owner = claim_owner (store, "creation-continuation");
                     publish_mesh_node (store, "creation-node", owner);
                     const object_reserve_request_t request{
                       .key = {placement_object_kind_t::user_spot, "creation-spot"},
                       .intent = {.stable_type = "room"},
                       .target = {"play", node_rid_t::from_string ("creation-node"), 1, owner},
                       .creating_payload = {std::byte{1}},
                       .capacity_bundle = {.spot_slots = 1,
                                           .spot_type = spot_type_capacity_delta_t{
                                             placement_object_kind_t::user_spot, "room", 1}}};
                     auto &lane = in_memory_store_continuation_test_access_t::lane (store);
                     object_reserved_t reserved;
                     authority_snapshot_t ready;
                     auto reserve = [&] () -> task_t<void> {
                         const auto result = co_await store.reserve (request);
                         reserved = std::get<object_reserved_t> (result);
                         EXPECT_EQ (request.creating_payload, reserved.creating.payload);
                     };
                     probe_store_continuation (lane, pending, reserve);
                     auto commit = [&] () -> task_t<void> {
                         const auto result = co_await store.commit (
                           {request.key, reserved.fence, {std::byte{2}}}, {},
                           std::chrono::system_clock::now () + std::chrono::seconds (5));
                         ready = std::get<object_committed_t> (result).ready;
                         EXPECT_EQ (placement_allocation_state_t::active, ready.allocation.state);
                         EXPECT_EQ (std::vector<std::byte> ({std::byte{2}}), ready.payload);
                         EXPECT_TRUE (std::holds_alternative<object_already_committed_t> (
                           co_await store.commit ({request.key, reserved.fence, {std::byte{2}}})));
                         EXPECT_EQ (nullptr, state_lane_t::current ());
                     };
                     probe_store_continuation (lane, pending, commit);
                     const auto key = spot_authority_key (request.key.global_id);
                     auto read = [&] () -> task_t<void> {
                         const auto result = co_await store.read_authority (key);
                         EXPECT_EQ (ready.store_version,
                                    std::get<authority_snapshot_t> (result).store_version);
                     };
                     probe_store_continuation (lane, pending, read);
                     auto scan = [&] () -> task_t<void> {
                         const auto result = co_await store.list_authorities ("zla1:s:", {}, 256);
                         const auto &page = std::get<authority_page_t> (result);
                         EXPECT_EQ (1u, page.items.size ());
                         EXPECT_EQ (ready.store_version,
                                    page.items.front ().snapshot.store_version);
                     };
                     probe_store_continuation (lane, pending, scan);
                     auto erase = [&] () -> task_t<void> {
                         const auto result = co_await store.compare_exchange_authority (
                           key, ready.store_version, authority_delete_t{});
                         EXPECT_TRUE (std::holds_alternative<authority_deleted_t> (result));
                     };
                     probe_store_continuation (lane, pending, erase);
                     probe_store_continuation (lane, pending, reserve);
                     auto release = [&] () -> task_t<void> {
                         EXPECT_FALSE (co_await store.release_ended_reservation (
                           key, reserved.creating.store_version, {}, request));
                     };
                     probe_store_continuation (lane, pending, release);
                     auto abort = [&] () -> task_t<void> {
                         const auto result = co_await store.abort ({request.key, reserved.fence});
                         EXPECT_TRUE (std::holds_alternative<object_aborted_t> (result));
                         EXPECT_TRUE (std::holds_alternative<object_already_aborted_t> (
                           co_await store.abort ({request.key, reserved.fence})));
                         EXPECT_TRUE (std::holds_alternative<object_commit_stale_t> (
                           co_await store.commit ({request.key, reserved.fence, {std::byte{3}}})));
                         EXPECT_EQ (nullptr, state_lane_t::current ());
                     };
                     probe_store_continuation (lane, pending, abort);
                 }),
                 ::testing::ExitedWithCode (0), "");
}

INSTANTIATE_TEST_SUITE_P (ReadyAndPending,
                          InMemoryStoreContinuationDeathTest,
                          ::testing::Values (false, true));

#ifdef ZLINK_FRAMEWORK_DEBUG_WAIT_GUARD
TEST (InMemoryStoreContinuationDeathTest, OldDependentWaitIsDiagnosed)
{
    ASSERT_DEATH (single_worker_store_child ([] {
                      state_lane_t target;
                      probe_store_continuation (target, true, [&] () -> task_t<void> {
                          target.run_checked ([] {}).get ();
                          co_return;
                      });
                  }),
                  "infrastructure wait guard: state-lane/get");
}
#endif
} // namespace
#endif
