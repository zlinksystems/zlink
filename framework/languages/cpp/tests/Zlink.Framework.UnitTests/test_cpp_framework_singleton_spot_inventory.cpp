/* SPDX-License-Identifier: Elastic-2.0 */

#include "../support/m6c_public_authority_fixture.hpp"
#include "../support/stateful_object_sync.hpp"
#include "runtime/locations/in_memory_store_providers.hpp"
#include "runtime/locations/provider_relocation_repository.hpp"
#include "runtime/stateful/public_store_adapters.hpp"

#include <gtest/gtest.h>
#include <limits>

namespace
{
using namespace zlink::framework;
using namespace zlink::framework::runtime;
using namespace zlink::framework::runtime::stateful;

class singleton_inventory_store_t final : public m6c_test::public_memory_authority_store_t
{
  public:
    task_t<authority_compare_exchange_result_t> compare_exchange_authority_core (
      authority_key_t key,
      std::string version,
      authority_mutation_t mutation,
      zlink::framework::location_store_cancellation_t cancellation) override
    {
        const auto *put = std::get_if<authority_put_t> (&mutation);
        if (hold_progress_removal && put && put->replace_aggregate && !*put->replace_aggregate) {
            progress_removal_started.complete (result_t<void>::success ());
            co_await release_progress_removal.task ();
        }
        co_return co_await m6c_test::public_memory_authority_store_t::
          compare_exchange_authority_core (std::move (key), std::move (version),
                                           std::move (mutation), cancellation);
    }

    task_t<bool> delete_relocation_inventory (
      aggregate_fence_t fence,
      zlink::framework::location_store_cancellation_t cancellation = {}) override
    {
        if (hold_progress_removal) {
            inventory_delete_started.complete (result_t<void>::success ());
            co_return co_await inventory_deleted.task ();
        }
        co_return co_await in_memory_location_repository_t::delete_relocation_inventory (
          fence, cancellation);
    }

    bool hold_progress_removal = false;
    task_completion_source_t<void> progress_removal_started;
    task_completion_source_t<void> release_progress_removal;
    task_completion_source_t<void> inventory_delete_started;
    task_completion_source_t<bool> inventory_deleted;
};

class SingletonSpotInventory : public ::testing::Test
{
  protected:
    void SetUp () override
    {
        authority_snapshot_t snapshot;
        snapshot.store_version = "1";
        snapshot.payload = encode_instance_spot_authority_payload (
          {.state = instance_spot_authority_state_t::ready,
           .stable_type = "Room",
           .spot_id = "room",
           .owner_id = source_owner.owner_id,
           .owner_lease_generation = static_cast<std::uint64_t> (source_owner.lease_generation),
           .mesh_name = "play",
           .node_rid = node_rid_t::from_string ("source"),
           .node_generation = 1});
        snapshot.object_generation = source.object_generation;
        snapshot.authority_owner_generation = source.authority_owner_generation;
        snapshot.owner = source_owner;
        snapshot.store_now = std::chrono::system_clock::now ();
        snapshot.allocation = {
          placement_allocation_state_t::active,
          placement_object_kind_t::instance_spot,
          "Room",
          {"play", node_rid_t::from_string ("source"), 1, source_owner},
          {0, 1, spot_type_capacity_delta_t{placement_object_kind_t::instance_spot, "Room", 1}}};
        store.snapshot = std::move (snapshot);

        prepare = {relocation,
                   1,
                   {source_owner.owner_id, 1, {'s', 'o', 'u', 'r', 'c', 'e'}, 1, "1"},
                   {{'t', 'a', 'r', 'g', 'e', 't'}, 3, target_owner.owner_id, 2},
                   protocol::pb::RELOCATION_ROLE_SOURCE,
                   {protocol::relocation_object_kind_t::instance_spot, "Room", "room", 7, 8},
                   {'s', 'o', 'u', 'r', 'c', 'e'},
                   1,
                   0,
                   0,
                   0,
                   1,
                   static_cast<std::uint64_t> (std::numeric_limits<std::int64_t>::max ())};
        fence = relocation_authority_fence_t::from_prepare (source, prepare);
    }

    object_ref_t source{object_kind_t::instance_spot, "room", 7, 8, "play", "source"};
    object_ref_t target{object_kind_t::instance_spot, "room", 7, 8, "play", "target"};
    location_owner_token_t source_owner{"source-owner", 1};
    location_owner_token_t target_owner{"target-owner", 2};
    singleton_inventory_store_t store;
    std::shared_ptr<public_authority_store_adapter_t> adapter =
      std::make_shared<public_authority_store_adapter_t> (store);
    public_authority_store_adapter_t &authority = *adapter;
    protocol::relocation_id_t relocation{0x4718, 0x5728};
    protocol::relocation_prepare_t prepare{};
    relocation_authority_fence_t fence{};
    aggregate_fence_t inventory_fence = sealed_fence (relocation);

    std::string inventory_digest () const
    {
        return store.snapshot->aggregate->encoded.at ("relocation")
          .at ("sourceInventorySha256")
          .get<std::string> ();
    }

    // Relocates the Spot to a target whose readiness stays unknown, and returns what a claim of
    // the source's work then meets.
    stateful_error_t claim_after_unknown_target ()
    {
        stateful_object_runtime_t objects;
        objects.configure_relocation_state (
          [] (const object_ref_t &, const std::string &, std::stop_token)
            -> task_t<frozen_object_state_t> { co_return frozen_object_state_t{}; },
          [] (const frozen_object_state_t &, const object_ref_t &,
              std::stop_token) -> task_t<bool> { co_return true; });
        const auto created = test::begin_reserved_object (objects, source, "Room", {});
        EXPECT_EQ (objects.commit_create (created.attempt), stateful_error_t::none);
        in_memory_relocation_store_t state_store;
        maintenance_runtime_t maintenance (
          objects, adapter,
          std::make_shared<public_relocation_store_adapter_t> (
            std::make_shared<provider_relocation_repository_t> (state_store)));
        const eligible_relocation_unit_t::canonical_wire_context_t wire{
          .relocation = relocation,
          .target_attempt_generation = prepare.target_attempt_generation,
          .coordinator = prepare.coordinator,
          .target_node_routing_id = prepare.target.target_node_routing_id,
          .target_node_generation = prepare.target.target_node_generation,
          .application_version = prepare.application_version,
          .prepare_target = [] (const auto &, const auto &) -> task_t<relocation_prepare_result_t> {
              // No failure reply arrived.
              co_return relocation_prepare_result_t{stateful::relocation_reason_t::restore_failed};
          },
          .send_state_chunk = [] (const auto &) -> task_t<bool> { co_return true; },
          .send_relocation_data = [] (const auto &, const auto &) -> task_t<bool> {
              co_return true;
          },
          .send_cutover = [] (const auto &) -> task_t<bool> { co_return true; },
          .abort_target_before_cutover = [] { return true; }};
        const auto result =
          maintenance.relocate (source, target.node_id, target_owner, 4096, {}, wire)
            .result ()
            .value ();
        EXPECT_EQ (result.terminal, relocation_terminal_t::blocked);
        return objects.try_claim (source, turn_domain_t::application).first;
    }

    bool capture ()
    {
        const auto version = authority.begin_source_capture ({source}, fence, 1).result ().value ();
        return version && authority.capture_source (source, *version).result ().value ();
    }

  private:
    static aggregate_fence_t sealed_fence (const protocol::relocation_id_t &relocation)
    {
        aggregate_id_t id;
        for (std::size_t index = 0; index != 8; ++index) {
            id.value[index] = static_cast<std::byte> (relocation.high >> ((7 - index) * 8));
            id.value[index + 8] = static_cast<std::byte> (relocation.low >> ((7 - index) * 8));
        }
        return {id, aggregate_inventory::sealed_inventory_generation, {}};
    }
};

TEST_F (SingletonSpotInventory, SourceCaptureStoresTheInventoryRoot)
{
    ASSERT_TRUE (capture ());
    const auto digest = inventory_digest ();
    const auto inventory =
      store.read_relocation_inventory (inventory_fence, digest).result ().value ();
    ASSERT_TRUE (inventory);
    ASSERT_EQ (inventory->size (), 1u);
    const auto expected = aggregate_inventory::build_tree (*inventory);
    EXPECT_EQ (digest, expected.root.at (location_record_fields::digestSha256).get<std::string> ());

    ASSERT_TRUE (authority.record_target_prepared (source, prepare).result ().value ());
    const object_creation_target_t placement{"play", node_rid_t::from_string ("target"), 3,
                                             target_owner};
    const auto published = authority.publish (source, target, target_owner, placement, "ref", 0, {},
                                              "1", relocation, source_owner, &prepare);
    ASSERT_EQ (published.status, authority_publish_status_t::published);
    ASSERT_TRUE (published.current);
    ASSERT_TRUE (authority.finish_relocation (published.current->target, prepare));
    EXPECT_FALSE (store.read_relocation_inventory (inventory_fence, digest).result ().value ());
}

TEST_F (SingletonSpotInventory, AbortedSourceCaptureRemovesInventory)
{
    ASSERT_TRUE (capture ());
    const auto digest = inventory_digest ();
    ASSERT_TRUE (store.read_relocation_inventory (inventory_fence, digest).result ().value ());

    EXPECT_TRUE (authority.cancel_source_capture (source, fence).result ().value ());
    EXPECT_EQ (store.snapshot->owner.owner_id, source_owner.owner_id);
    EXPECT_FALSE (store.read_relocation_inventory (inventory_fence, digest).result ().value ());
}

TEST_F (SingletonSpotInventory, SourceThatLostItsOwnerCannotCancelTheRelocation)
{
    ASSERT_TRUE (capture ());
    ASSERT_TRUE (authority.record_target_prepared (source, prepare).result ().value ());
    const object_creation_target_t placement{"play", node_rid_t::from_string ("target"), 3,
                                             target_owner};
    const auto published = authority.publish (source, target, target_owner, placement, "ref", 0, {},
                                              "1", relocation, source_owner, &prepare);
    ASSERT_EQ (published.status, authority_publish_status_t::published);

    EXPECT_FALSE (authority.cancel_source_capture (source, fence).result ().value ());
    EXPECT_EQ (store.snapshot->owner.owner_id, target_owner.owner_id);
}

// Relocation flow §4.4, §9: while the target's readiness is unknown, only a source whose owner
// lease is live reopens.
TEST_F (SingletonSpotInventory, LiveSourceReopensAfterAnUnknownTargetResult)
{
    const auto now = std::chrono::system_clock::now ();
    store.owner_lease_read = owner_lease_found_t{source_owner, now + std::chrono::hours (1), now};
    EXPECT_EQ (claim_after_unknown_target (), stateful_error_t::none);
}

TEST_F (SingletonSpotInventory, ExpiredSourceStaysClosedAfterAnUnknownTargetResult)
{
    store.owner_lease_read = owner_lease_missing_t{};
    EXPECT_EQ (claim_after_unknown_target (), stateful_error_t::moving);
}

TEST_F (SingletonSpotInventory, CancelResumesSourceBeforeStoreCleanupAndKeepsShutdownPending)
{
    stateful_object_runtime_t objects;
    objects.configure_relocation_state (
      [] (const object_ref_t &, const std::string &,
          std::stop_token) -> task_t<frozen_object_state_t> {
          frozen_object_state_t captured;
          captured.application_state = {0x41};
          co_return captured;
      },
      [] (const frozen_object_state_t &, const object_ref_t &, std::stop_token) -> task_t<bool> {
          co_return true;
      });
    const auto created = test::begin_reserved_object (objects, source, "Room", {});
    ASSERT_EQ (objects.commit_create (created.attempt), stateful_error_t::none);
    const logical_timer_t timer{.timer_id = 1,
                                .due_after_milliseconds = 1000,
                                .period_milliseconds = 1000,
                                .next_tick_sequence = 2,
                                .name = "pulse",
                                .handler_type = "test.pulse",
                                .next_scheduled_at_unix_milliseconds = 2000000000000ULL};
    ASSERT_EQ (objects.register_timer (source, timer), stateful_error_t::none);
    in_memory_relocation_store_t state_store;
    auto state_repository = std::make_shared<provider_relocation_repository_t> (state_store);
    maintenance_runtime_t maintenance (
      objects, adapter, std::make_shared<public_relocation_store_adapter_t> (state_repository));
    bool session_abort_submitted = false;
    std::string digest;
    const eligible_relocation_unit_t::canonical_wire_context_t wire{
      .relocation = relocation,
      .target_attempt_generation = prepare.target_attempt_generation,
      .coordinator = prepare.coordinator,
      .target_node_routing_id = prepare.target.target_node_routing_id,
      .target_node_generation = prepare.target.target_node_generation,
      .application_version = prepare.application_version,
      .abort_session_routes = [&] () -> task_t<void> {
          session_abort_submitted = true;
          co_return;
      },
      .prepare_target = [&] (const auto &, const auto &) -> task_t<relocation_prepare_result_t> {
          digest = inventory_digest ();
          co_return relocation_prepare_result_t{stateful::relocation_reason_t::restore_failed,
                                                protocol::pb::FRAMEWORK_ERROR_CODE_REQUEST_FAILED};
      },
      .send_state_chunk = [] (const auto &) -> task_t<bool> { co_return true; },
      .send_relocation_data = [] (const auto &, const auto &) -> task_t<bool> { co_return true; },
      .send_cutover = [] (const auto &) -> task_t<bool> { co_return true; },
      .abort_target_before_cutover = [] { return true; }};

    store.hold_progress_removal = true;
    auto pending = maintenance.relocate (source, target.node_id, target_owner, 4096, {}, wire);
    store.progress_removal_started.task ().result ().value ();
    EXPECT_TRUE (session_abort_submitted);
    EXPECT_FALSE (pending.await_ready ());
    EXPECT_FALSE (maintenance.relocation_units_settled ());
    EXPECT_FALSE (store.inventory_delete_started.task ().await_ready ());
    EXPECT_EQ (objects.enqueue (source, turn_domain_t::application, {1, {0x41}}),
               stateful_error_t::none);
    EXPECT_EQ (objects.enqueue_timer_tick (source, 1, {0x42}), stateful_error_t::none);
    const auto [error, turn] = objects.try_claim (source, turn_domain_t::application);
    EXPECT_EQ (error, stateful_error_t::none);
    EXPECT_TRUE (turn);
    if (turn)
        EXPECT_EQ (objects.complete_claim (source, turn_domain_t::application),
                   stateful_error_t::none);

    store.release_progress_removal.complete (result_t<void>::success ());
    store.inventory_delete_started.task ().result ().value ();
    EXPECT_FALSE (store.snapshot->aggregate);
    EXPECT_FALSE (pending.await_ready ());
    EXPECT_FALSE (maintenance.relocation_units_settled ());

    store.inventory_deleted.complete (result_t<bool>::success (false));
    const auto result = pending.result ().value ();
    EXPECT_EQ (result.terminal, relocation_terminal_t::blocked);
    EXPECT_EQ (result.reason, stateful::relocation_reason_t::restore_failed);
    EXPECT_TRUE (store.read_relocation_inventory (inventory_fence, digest).result ().value ());
}

} // namespace
