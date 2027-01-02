/* SPDX-License-Identifier: Elastic-2.0 */

#include "runtime/locations/authority_key_codec.hpp"
#include "runtime/locations/in_memory_location_store.hpp"
#include "runtime/locations/in_memory_store_providers.hpp"
#include "runtime/locations/location_records.hpp"
#include "runtime/locations/location_store_limits.hpp"
#include "runtime/locations/provider_location_repository.hpp"

#include "../support/opaque_store_creation_fixture.hpp"
#include "../support/opaque_store_record_fixture.hpp"

#include <gtest/gtest.h>

#include <algorithm>
#include <chrono>
#include <cstddef>
#include <functional>
#include <optional>
#include <set>
#include <string>
#include <vector>

namespace
{
using namespace std::chrono_literals;
using namespace zlink::framework;
using namespace zlink::framework::runtime;
using namespace zlink::framework::test::opaque_store;

class recording_owner_cleanup_store_t final : public location_store_t
{
  public:
    task_t<store_read_result_t> read (store_key_t key) override
    {
        reads.push_back (key);
        return inner.read (std::move (key));
    }

    task_t<store_scan_result_t> scan (store_scan_request_t request) override
    {
        return inner.scan (std::move (request));
    }

    task_t<store_write_result_t> write (store_write_request_t request) override
    {
        writes.push_back (request);
        if (on_write)
            return on_write (std::move (request));
        return inner.write (std::move (request));
    }

    in_memory_location_store_t inner;
    std::vector<store_write_request_t> writes;
    std::vector<store_key_t> reads;
    std::function<task_t<store_write_result_t> (store_write_request_t)> on_write;
};

mesh_node_descriptor_t make_cleanup_descriptor (const location_owner_token_t &owner,
                                                std::string mesh_name,
                                                std::string node_id,
                                                std::int32_t actor_limit = 1000)
{
    mesh_node_descriptor_t descriptor;
    descriptor.mesh_name = std::move (mesh_name);
    descriptor.rid = zlink::routing_id_t::from (std::move (node_id));
    descriptor.lifecycle_generation = 1;
    descriptor.descriptor_revision = 1;
    descriptor.endpoint = "tcp://127.0.0.1:7101";
    descriptor.owner_id = owner.owner_id;
    descriptor.lease_generation = owner.lease_generation;
    descriptor.object_role = object_role_t::server;
    descriptor.state = framework_runtime_state_t::serving;
    descriptor.security_identity = "cleanup-node";
    descriptor.entry_spot_id = "cleanup-entry";
    descriptor.object_capabilities = {{placement_object_kind_t::actor, "player",
                                       maintenance_policy_kind_t::disabled, false, 0, true}};
    descriptor.capacity.actors = {0, 0, actor_limit};
    descriptor.capacity.spots = {0, 0, 100};
    return descriptor;
}

object_creation_target_t make_target (const mesh_node_descriptor_t &descriptor,
                                      const location_owner_token_t &owner)
{
    return {descriptor.mesh_name, node_rid_t::from_string (descriptor.rid.to_string ()),
            descriptor.lifecycle_generation, owner};
}

authority_key_t create_active_actor (provider_location_repository_t &repository,
                                     const mesh_node_descriptor_t &descriptor,
                                     const location_owner_token_t &owner,
                                     std::string actor_id)
{
    object_reserve_request_t reserve;
    reserve.key = {placement_object_kind_t::actor, actor_id};
    reserve.intent.stable_type = "player";
    reserve.target = make_target (descriptor, owner);
    reserve.capacity_bundle.actor_slots = 1;
    auto reserved = repository.reserve (reserve).result ().value ();
    EXPECT_TRUE (std::holds_alternative<object_reserved_t> (reserved));
    const auto &fence = std::get<object_reserved_t> (reserved).fence;
    const auto payload =
      ready_actor_record (actor_id, "player", *descriptor.entry_spot_id, reserve.target);
    auto committed = repository.commit ({reserve.key, fence, payload}).result ().value ();
    EXPECT_TRUE (std::holds_alternative<object_committed_t> (committed));
    return actor_authority_key (actor_id);
}

std::size_t count_unique_batch_keys (const store_write_request_t &request)
{
    std::set<std::string> keys;
    for (const auto &condition : request.conditions) {
        std::visit (
          [&] (const auto &item) {
              using item_t = std::decay_t<decltype (item)>;
              if constexpr (std::is_same_v<item_t, store_sum_at_most_condition_t>) {
                  for (const auto &k : item.keys)
                      keys.insert (k.value);
              } else {
                  keys.insert (item.key.value);
              }
          },
          condition);
    }
    for (const auto &mutation : request.mutations) {
        std::visit ([&] (const auto &item) { keys.insert (item.key.value); }, mutation);
    }
    return keys.size ();
}

store_key_t raw_authority_key (std::string_view actor_id)
{
    return {std::string ("authority") + char (0) + "actor" + char (0) + std::string (actor_id)};
}

store_key_t raw_descriptor_key (const mesh_node_descriptor_t &descriptor)
{
    return {std::string ("mesh") + char (0) + descriptor.mesh_name + char (0)
            + descriptor.rid.to_hex ()};
}

TEST (ZLinkFrameworkOpaqueStoreProviders, RemoveAllByOwnerBatchesActiveAuthoritiesWithinBatchLimits)
{
    recording_owner_cleanup_store_t store;
    provider_location_repository_t repository (store);
    repository.configure_release_wait (std::chrono::milliseconds::zero ());
    const auto owner = std::get<owner_lease_claimed_t> (
                         repository.claim_owner_lease ("batch-owner", 60s).result ().value ())
                         .token;
    const auto descriptor = make_cleanup_descriptor (owner, "batch-mesh", "batch-node", 1000);
    ASSERT_EQ (repository.update_mesh_node (descriptor, location_write_intent_t::new_claim)
                 .result ()
                 .value ()
                 .status,
               location_write_status_t::stored);

    for (int i = 0; i < 600; ++i)
        create_active_actor (repository, descriptor, owner, "batch-actor-" + std::to_string (i));

    const auto active_counter = capacity_key (descriptor, "actors", "active");
    ASSERT_EQ (capacity_count (store.inner, active_counter), 600u);

    store.writes.clear ();
    store.reads.clear ();
    const auto removed = repository.remove_all_by_owner (owner).result ().value ();
    EXPECT_EQ (removed, 600);
    ASSERT_EQ (store.writes.size (), 2u);

    const auto descriptor_key = raw_descriptor_key (descriptor);
    std::vector<std::size_t> delete_counts;
    for (const auto &write : store.writes) {
        EXPECT_LE (count_unique_batch_keys (write), location_store_limits::write_keys);
        std::size_t deletes = 0;
        std::size_t counter_adds = 0;
        for (const auto &mutation : write.mutations) {
            if (std::holds_alternative<store_delete_t> (mutation))
                ++deletes;
            else if (const auto *add = std::get_if<store_add_t> (&mutation)) {
                if (add->key.value == active_counter.value)
                    ++counter_adds;
            }
        }
        delete_counts.push_back (deletes);
        EXPECT_EQ (counter_adds, 1u);
        for (const auto &condition : write.conditions) {
            std::visit (
              [&] (const auto &item) {
                  using item_t = std::decay_t<decltype (item)>;
                  if constexpr (!std::is_same_v<item_t, store_sum_at_most_condition_t>)
                      EXPECT_NE (item.key.value, descriptor_key.value);
              },
              condition);
        }
    }
    EXPECT_EQ (delete_counts, (std::vector<std::size_t>{512u, 88u}));
    EXPECT_EQ (capacity_count (store.inner, active_counter), 0u);
    // No O(N) per-row isolation reads during scan (only bounded isolation revision/metadata reads).
    EXPECT_LE (store.reads.size (), 4u);
}

TEST (ZLinkFrameworkOpaqueStoreProviders, RemoveAllByOwnerExcludesMigratingAggregateRecords)
{
    recording_owner_cleanup_store_t store;
    provider_location_repository_t repository (store);
    repository.configure_release_wait (std::chrono::milliseconds::zero ());
    const auto owner = std::get<owner_lease_claimed_t> (
                         repository.claim_owner_lease ("mig-owner", 60s).result ().value ())
                         .token;
    const auto descriptor = make_cleanup_descriptor (owner, "mig-mesh", "mig-node", 100);
    ASSERT_EQ (repository.update_mesh_node (descriptor, location_write_intent_t::new_claim)
                 .result ()
                 .value ()
                 .status,
               location_write_status_t::stored);

    const auto migrating = create_active_actor (repository, descriptor, owner, "mig-actor");
    const auto steady = create_active_actor (repository, descriptor, owner, "steady-actor");

    // Mark the migrating actor row as participating in an in-flight aggregate relocation.
    const auto mig_raw = raw_authority_key ("mig-actor");
    const auto current = std::get<store_found_t> (store.inner.read (mig_raw).result ().value ());
    auto json = nlohmann::json::parse (current.value.bytes.begin (), current.value.bytes.end ());
    json[location_record_fields::aggregate] = {
      {location_record_fields::aggregateId, "11111111-1111-4111-8111-111111111111"},
      {location_record_fields::aggregateGeneration, "1"}};
    const auto dumped = json.dump ();
    ASSERT_TRUE (std::holds_alternative<store_write_applied_t> (
      store.inner
        .write ({{store_version_condition_t{mig_raw, current.value.version}},
                 {store_put_t{mig_raw, bytes (dumped), std::nullopt}}})
        .result ()
        .value ()));

    const auto removed = repository.remove_all_by_owner (owner).result ().value ();
    EXPECT_EQ (removed, 1);
    EXPECT_TRUE (
      std::holds_alternative<store_found_t> (store.inner.read (mig_raw).result ().value ()));
    EXPECT_TRUE (std::holds_alternative<store_missing_t> (
      store.inner.read (raw_authority_key ("steady-actor")).result ().value ()));
    EXPECT_EQ (capacity_count (store.inner, capacity_key (descriptor, "actors", "active")), 1u);
    (void) migrating;
    (void) steady;
}

TEST (ZLinkFrameworkOpaqueStoreProviders,
      RemoveAllByOwnerBisectsAroundIsolatedAndConflictingRecords)
{
    recording_owner_cleanup_store_t store;
    provider_location_repository_t repository (store);
    repository.configure_release_wait (std::chrono::milliseconds::zero ());
    const auto owner = std::get<owner_lease_claimed_t> (
                         repository.claim_owner_lease ("bisect-owner", 60s).result ().value ())
                         .token;
    const auto descriptor = make_cleanup_descriptor (owner, "bisect-mesh", "bisect-node", 100);
    ASSERT_EQ (repository.update_mesh_node (descriptor, location_write_intent_t::new_claim)
                 .result ()
                 .value ()
                 .status,
               location_write_status_t::stored);

    std::vector<authority_key_t> keys;
    for (int i = 0; i < 8; ++i)
        keys.push_back (create_active_actor (repository, descriptor, owner,
                                             "bisect-actor-" + std::to_string (i)));

    // Isolate actor 2 directly in the store.
    const auto isolated_raw = raw_authority_key ("bisect-actor-2");
    const store_key_t isolated_marker{std::string ("authority-isolation") + char (0) + "actor"
                                      + char (0) + "bisect-actor-2"};
    ASSERT_TRUE (std::holds_alternative<store_write_applied_t> (
      store.inner
        .write ({{}, {store_put_t{isolated_marker, bytes ("{\"recordVersion\":1}"), std::nullopt}}})
        .result ()
        .value ()));

    // Mutate actor 5 on the first batch write to force a version conflict.
    bool mutated = false;
    store.on_write = [&] (store_write_request_t request) -> task_t<store_write_result_t> {
        if (!mutated) {
            mutated = true;
            const auto snap = std::get<authority_snapshot_t> (
              repository.read_authority (keys[5]).result ().value ());
            const auto target = make_target (descriptor, owner);
            authority_put_t put;
            put.payload = ready_actor_record ("bisect-actor-5", "player", "updated-entry", target);
            auto updated =
              repository.compare_exchange_authority (keys[5], snap.store_version, std::move (put))
                .result ()
                .value ();
            EXPECT_TRUE (std::holds_alternative<authority_stored_t> (updated));
        }
        co_return co_await store.inner.write (std::move (request));
    };

    const auto removed = repository.remove_all_by_owner (owner).result ().value ();
    EXPECT_EQ (removed, 6);
    EXPECT_TRUE (
      std::holds_alternative<store_found_t> (store.inner.read (isolated_raw).result ().value ()));
    EXPECT_TRUE (std::holds_alternative<authority_snapshot_t> (
      repository.read_authority (keys[5]).result ().value ()));
    EXPECT_EQ (capacity_count (store.inner, capacity_key (descriptor, "actors", "active")), 2u);
}

TEST (ZLinkFrameworkOpaqueStoreProviders,
      RemoveAllByOwnerLostResponseRetryDoesNotDoubleDecrementCounter)
{
    recording_owner_cleanup_store_t store;
    provider_location_repository_t repository (store);
    repository.configure_release_wait (std::chrono::milliseconds::zero ());
    const auto owner = std::get<owner_lease_claimed_t> (
                         repository.claim_owner_lease ("lost-owner", 60s).result ().value ())
                         .token;
    const auto descriptor = make_cleanup_descriptor (owner, "lost-mesh", "lost-node", 100);
    ASSERT_EQ (repository.update_mesh_node (descriptor, location_write_intent_t::new_claim)
                 .result ()
                 .value ()
                 .status,
               location_write_status_t::stored);

    for (int i = 0; i < 6; ++i)
        create_active_actor (repository, descriptor, owner, "lost-actor-" + std::to_string (i));

    const auto active_counter = capacity_key (descriptor, "actors", "active");
    ASSERT_EQ (capacity_count (store.inner, active_counter), 6u);

    std::optional<store_write_request_t> lost_batch;
    store.on_write = [&] (store_write_request_t request) -> task_t<store_write_result_t> {
        lost_batch = request;
        const auto applied = co_await store.inner.write (std::move (request));
        EXPECT_TRUE (std::holds_alternative<store_write_applied_t> (applied));
        throw framework_exception_t (framework_error_kind_t::unavailable,
                                     "simulated lost write response");
        co_return applied;
    };

    // apply_write_async reconciles the already-applied batch without re-running or double-decrementing.
    EXPECT_EQ (repository.remove_all_by_owner (owner).result ().value (), 6);
    ASSERT_TRUE (lost_batch.has_value ());
    EXPECT_EQ (capacity_count (store.inner, active_counter), 0u);

    // Re-submitting the exact same batch must conflict on version conditions and not decrement twice.
    const auto replay = store.inner.write (*lost_batch).result ().value ();
    EXPECT_TRUE (std::holds_alternative<store_write_conflict_t> (replay));
    EXPECT_EQ (capacity_count (store.inner, active_counter), 0u);

    // Retrying remove_all_by_owner must be idempotent.
    store.on_write = nullptr;
    EXPECT_EQ (repository.remove_all_by_owner (owner).result ().value (), 0);
    EXPECT_EQ (capacity_count (store.inner, active_counter), 0u);
}

TEST (ZLinkFrameworkOpaqueStoreProviders, RemoveAllByOwnerStopsWhenOwnerLeaseBecomesInvalid)
{
    recording_owner_cleanup_store_t store;
    provider_location_repository_t repository (store);
    repository.configure_release_wait (std::chrono::milliseconds::zero ());
    const auto owner = std::get<owner_lease_claimed_t> (
                         repository.claim_owner_lease ("expired-owner", 60s).result ().value ())
                         .token;
    const auto descriptor = make_cleanup_descriptor (owner, "expired-mesh", "expired-node", 100);
    ASSERT_EQ (repository.update_mesh_node (descriptor, location_write_intent_t::new_claim)
                 .result ()
                 .value ()
                 .status,
               location_write_status_t::stored);

    for (int i = 0; i < 4; ++i)
        create_active_actor (repository, descriptor, owner, "expired-actor-" + std::to_string (i));

    ASSERT_TRUE (std::holds_alternative<owner_lease_released_t> (
      repository.release_owner_lease (owner).result ().value ()));
    EXPECT_EQ (repository.remove_all_by_owner (owner).result ().value (), 0);
    EXPECT_EQ (capacity_count (store.inner, capacity_key (descriptor, "actors", "active")), 4u);
}

TEST (ZLinkFrameworkOpaqueStoreProviders,
      RemoveAllByOwnerRechecksCorruptedRecordAndPreservesPendingAbort)
{
    recording_owner_cleanup_store_t store;
    provider_location_repository_t repository (store);
    repository.configure_release_wait (std::chrono::milliseconds::zero ());
    const auto owner = std::get<owner_lease_claimed_t> (
                         repository.claim_owner_lease ("corrupt-owner", 60s).result ().value ())
                         .token;
    const auto descriptor = make_cleanup_descriptor (owner, "corrupt-mesh", "corrupt-node", 100);
    ASSERT_EQ (repository.update_mesh_node (descriptor, location_write_intent_t::new_claim)
                 .result ()
                 .value ()
                 .status,
               location_write_status_t::stored);

    for (int i = 0; i < 4; ++i)
        create_active_actor (repository, descriptor, owner, "good-actor-" + std::to_string (i));

    object_reserve_request_t pending;
    pending.key = {placement_object_kind_t::actor, "pending-actor"};
    pending.intent.stable_type = "player";
    pending.target = make_target (descriptor, owner);
    pending.capacity_bundle.actor_slots = 1;
    ASSERT_TRUE (
      std::holds_alternative<object_reserved_t> (repository.reserve (pending).result ().value ()));

    const auto corrupt_raw = raw_authority_key ("corrupt-actor");
    ASSERT_TRUE (std::holds_alternative<store_write_applied_t> (
      store.inner.write ({{}, {store_put_t{corrupt_raw, bytes ("{corrupt"), std::nullopt}}})
        .result ()
        .value ()));

    store.reads.clear ();
    const auto removed = repository.remove_all_by_owner (owner).result ().value ();
    EXPECT_EQ (removed, 5);
    EXPECT_TRUE (std::any_of (store.reads.begin (), store.reads.end (),
                              [&] (const store_key_t &k) { return k.value == corrupt_raw.value; }));
    EXPECT_EQ (capacity_count (store.inner, capacity_key (descriptor, "actors", "active")), 0u);
    EXPECT_EQ (capacity_count (store.inner, capacity_key (descriptor, "actors", "pending")), 0u);
}

TEST (ZLinkFrameworkOpaqueStoreProviders,
      RemoveAllByOwnerStopsBeforeStartingNewStoreCallWhenDeadlineExpired)
{
    recording_owner_cleanup_store_t store;
    provider_location_repository_t repository (store);
    repository.configure_release_wait (std::chrono::milliseconds::zero ());
    const auto owner = std::get<owner_lease_claimed_t> (
                         repository.claim_owner_lease ("deadline-owner", 60s).result ().value ())
                         .token;
    const auto descriptor = make_cleanup_descriptor (owner, "deadline-mesh", "deadline-node", 100);
    ASSERT_EQ (repository.update_mesh_node (descriptor, location_write_intent_t::new_claim)
                 .result ()
                 .value ()
                 .status,
               location_write_status_t::stored);

    for (int i = 0; i < 4; ++i)
        create_active_actor (repository, descriptor, owner, "deadline-actor-" + std::to_string (i));

    store.reads.clear ();
    store.writes.clear ();
    const auto expired = std::chrono::steady_clock::now () - 1ms;
    try {
        (void) repository.remove_all_by_owner (owner, expired).result ().value ();
        FAIL () << "Expected deadline_exceeded when deadline already expired";
    }
    catch (const framework_exception_t &error) {
        EXPECT_EQ (error.kind (), framework_error_kind_t::deadline_exceeded);
    }
    EXPECT_TRUE (store.reads.empty ());
    EXPECT_TRUE (store.writes.empty ());
    EXPECT_EQ (capacity_count (store.inner, capacity_key (descriptor, "actors", "active")), 4u);
}

} // namespace
