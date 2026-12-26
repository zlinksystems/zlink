/* SPDX-License-Identifier: Elastic-2.0 */
#include "../support/discarded_authority_fixture.hpp"
#include "runtime/locations/aggregate_inventory.hpp"
#include "runtime/locations/authority_key_codec.hpp"
#include "runtime/locations/location_runtime.hpp"

namespace
{
class OwnerTokenReleaseWait : public DiscardedAuthority
{
  protected:
    void SetUp () override
    {
        DiscardedAuthority::SetUp ();
        disable_policy ();
    }

    void disable_policy ()
    {
        ASSERT_EQ (repository->remove_mesh_node ({descriptor.mesh_name, descriptor.rid}, owner)
                     .result ()
                     .value (),
                   location_write_status_t::stored);
        descriptor.object_capabilities.front ().policy = maintenance_policy_kind_t::disabled;
        publish ();
    }

    bool release (const char *id, const authority_snapshot_t &before)
    {
        const auto released = repository
                                ->release_ended_reservation (actor_authority_key (id),
                                                             before.store_version, {}, request (id))
                                .result ();
        if (!released)
            EXPECT_EQ (released.error_kind (), framework_error_kind_t::unavailable);
        return released && released.value ();
    }
};

TEST_P (OwnerTokenReleaseWait, SharesElapsedWaitAcrossRowsAndSeparatesGenerations)
{
    const auto first = create ("first");
    const auto second = create ("second");
    const auto next = replace_owner ();
    owner = next;
    const auto new_generation = create ("new-generation");
    (void) replace_owner ();
    ASSERT_EQ (next.lease_generation, first.owner.lease_generation + 1);

    repository->configure_release_wait (35s);
    EXPECT_FALSE (release ("first", first));
    clock.advance (34999ms);
    EXPECT_FALSE (release ("first", first));
    clock.advance (1ms);
    EXPECT_TRUE (release ("first", first));
    EXPECT_TRUE (release ("second", second));
    EXPECT_FALSE (release ("new-generation", new_generation));
    clock.advance (35s);
    EXPECT_TRUE (release ("new-generation", new_generation));
}

TEST_P (OwnerTokenReleaseWait, StartsFreshForANewRepository)
{
    const auto first = create ("first");
    auto untouched = create ("untouched");
    (void) replace_owner ();
    repository->configure_release_wait (35s);
    ASSERT_FALSE (release ("first", first));
    clock.advance (35s);

    provider_location_repository_t restarted_provider{opaque};
    in_memory_location_repository_t restarted_memory;
    if (GetParam ()) {
        repository = &restarted_provider;
    } else {
        // A new in-memory repository owns its own rows. Seed the same owner and lease history.
        repository = &restarted_memory;
        repository->configure_release_wait (0ms);
        seed_owner ();
        disable_policy ();
        untouched = create ("untouched");
        (void) replace_owner ();
    }
    clock.bind (*repository);
    repository->configure_release_wait (35s);
    EXPECT_FALSE (release ("untouched", untouched));
    clock.advance (35s);
    EXPECT_TRUE (release ("untouched", untouched));
}

// A changed Store invalidates everything observed in the old one, so the wait starts again.
TEST_P (OwnerTokenReleaseWait, ForgettingTheStoreDropsEveryObservation)
{
    const auto first = create ("first");
    (void) replace_owner ();
    repository->configure_release_wait (35s);
    ASSERT_FALSE (release ("first", first));
    clock.advance (35s);
    ASSERT_EQ (location_reclaim_test_access_t::observations (*repository), 1u);

    repository->forget_store ();
    EXPECT_EQ (location_reclaim_test_access_t::observations (*repository), 0u);
    EXPECT_FALSE (release ("first", first));
    clock.advance (35s);
    EXPECT_TRUE (release ("first", first));
}

// Location runtime §6.1: the wait is the isolation timeout plus the margin minus the lease TTL.
TEST_P (OwnerTokenReleaseWait, LocationRuntimeWaitsForItsConfiguredIsolationTimeout)
{
    const auto first = create ("first");
    (void) replace_owner ();
    location_options_t options;
    options.owner_lease_ttl = 30s;
    options.owner_lease_fencing_margin = 5s;
    options.owner_isolation_timeout = 90s;
    location_runtime_t runtime (*repository, options, "releasing-host");

    EXPECT_FALSE (release ("first", first));
    // The default isolation timeout would end the wait after 35 s.
    clock.advance (65s - 1ms);
    EXPECT_FALSE (release ("first", first));
    clock.advance (1ms);
    EXPECT_TRUE (release ("first", first));
}

INSTANTIATE_TEST_SUITE_P (Backends, OwnerTokenReleaseWait, ::testing::Bool ());

// Location runtime §6.1: a batch that creates a record without the version of a record it read
// carries the lease of the host that writes it. The target's lease stays valid in every case.
class WritingOwnerLease : public DiscardedAuthority
{
  protected:
    std::optional<location_owner_token_t> writer;

    void SetUp () override
    {
        DiscardedAuthority::SetUp ();
        ASSERT_EQ (repository->remove_mesh_node ({descriptor.mesh_name, descriptor.rid}, owner)
                     .result ()
                     .value (),
                   location_write_status_t::stored);
        auto &room = descriptor.object_capabilities.at (1);
        room.policy = maintenance_policy_kind_t::snapshot;
        room.has_snapshot_adapter = true;
        publish ();
        writer = claim_writer ();
        auto access = std::make_shared<location_repository_t::access_t> ();
        access->owner = [this] { return writer; };
        repository->configure_access (std::move (access));
    }

    location_owner_token_t claim_writer ()
    {
        return std::get<owner_lease_claimed_t> (
                 repository->claim_owner_lease ("writing-host", 1h).result ().value ())
          .token;
    }

    void end_writer ()
    {
        ASSERT_TRUE (std::holds_alternative<owner_lease_released_t> (
          repository->release_owner_lease (*writer).result ().value ()));
    }

    bool reserve (std::string id)
    {
        const auto result = repository->reserve (request (id)).result ().value ();
        const bool reserved = std::holds_alternative<object_reserved_t> (result);
        EXPECT_TRUE (reserved || std::holds_alternative<object_reserve_conflict_t> (result));
        EXPECT_EQ (std::holds_alternative<authority_snapshot_t> (
                     repository->read_authority_core (actor_authority_key (id)).result ().value ()),
                   reserved);
        return reserved;
    }

    aggregate_prepare_request_t move_room (const authority_snapshot_t &room)
    {
        aggregate_prepare_request_t move;
        move.aggregate_id.value[6] = std::byte{0x40};
        move.aggregate_id.value[8] = std::byte{0x80};
        move.aggregate_id.value[15] = std::byte{0x01};
        move.aggregate_generation = 1;
        move.participants = {
          {spot_authority_key ("room"), room.store_version,
           authority_generation_transition_t::new_owner,
           zlink::framework::test::spot_authority_fixture (request ("room", true), false)}};
        move.target_owner = owner;
        move.target_descriptor = {descriptor.mesh_name, descriptor.rid};
        move.target_descriptor_lifecycle_generation = descriptor.lifecycle_generation;
        move.capacity_bundle = request ("room", true).capacity_bundle;
        return move;
    }

    bool prepare (const aggregate_prepare_request_t &move)
    {
        const auto result = repository->prepare_aggregate (move).result ().value ();
        const bool prepared = std::holds_alternative<aggregate_prepared_t> (result);
        EXPECT_TRUE (prepared || std::holds_alternative<aggregate_prepare_conflict_t> (result));
        return prepared;
    }

    std::vector<std::string> stored_keys (std::string prefix)
    {
        const auto scanned = opaque.inner.scan ({std::move (prefix), {}, 100}).result ().value ();
        std::vector<std::string> keys;
        for (const auto &item : std::get<store_scan_page_t> (scanned).items)
            keys.push_back (item.key.value);
        return keys;
    }
};

TEST_P (WritingOwnerLease, ReservationNeedsTheRequestersLease)
{
    EXPECT_TRUE (reserve ("live"));
    end_writer ();
    EXPECT_FALSE (reserve ("ended"));
    // The same owner ID with a newer LeaseGeneration does not revive the old token.
    const auto next = claim_writer ();
    EXPECT_FALSE (reserve ("replaced"));
    writer = next;
    EXPECT_TRUE (reserve ("renewed"));
}

TEST_P (WritingOwnerLease, ReservationForItselfNeedsItsCurrentLease)
{
    writer = owner;
    EXPECT_TRUE (reserve ("own"));
    writer->lease_generation += 1;
    EXPECT_FALSE (reserve ("own-old"));
}

TEST_P (WritingOwnerLease, ReservationWithoutAnyLeaseIsUnavailable)
{
    writer.reset ();
    const auto result = repository->reserve (request ("unleased")).result ();
    ASSERT_FALSE (result);
    EXPECT_EQ (result.error_kind (), framework_error_kind_t::unavailable);
    EXPECT_TRUE (std::holds_alternative<authority_missing_t> (
      repository->read_authority_core (actor_authority_key ("unleased")).result ().value ()));
}

TEST_P (WritingOwnerLease, AggregatePreparationNeedsTheWritersLease)
{
    const auto move = move_room (create ("room", nullptr, true));
    end_writer ();
    EXPECT_FALSE (prepare (move));
    EXPECT_TRUE (stored_keys ("zlink:v11:aggregate").empty ());
    writer = claim_writer ();
    EXPECT_TRUE (prepare (move));
}

TEST_P (WritingOwnerLease, SealedInventoryNeedsTheWritersLease)
{
    const auto participants = move_room (create ("room", nullptr, true)).participants;
    const auto digest = aggregate_inventory::build_tree (participants)
                          .root.at (location_record_fields::digestSha256)
                          .get<std::string> ();
    const auto seal = [&] {
        aggregate_fence_t fence;
        fence.aggregate_id.value[6] = std::byte{0x40};
        fence.aggregate_id.value[8] = std::byte{0x80};
        fence.aggregate_generation = 1;
        return repository->seal_relocation_inventory (fence, digest, participants)
          .result ()
          .value ();
    };
    end_writer ();
    EXPECT_FALSE (seal ());
    EXPECT_TRUE (stored_keys ("zlink:v11:aggregate").empty ());
    writer = claim_writer ();
    EXPECT_TRUE (seal ());
}

TEST_P (WritingOwnerLease, LocationRuntimeSuppliesItsOwnLease)
{
    location_options_t options;
    options.owner_lease_ttl = 600s;
    options.owner_lease_renew_interval = 100s; // The host does not notice the loss during the test.
    location_runtime_t runtime (*repository, options, "runtime-host");
    runtime.start (zlink::routing_id_t::from ("runtime-node"));
    EXPECT_TRUE (reserve ("running"));

    const auto lease = repository->read_owner_lease ("runtime-host").result ().value ();
    ASSERT_TRUE (std::holds_alternative<owner_lease_released_t> (
      repository->release_owner_lease (std::get<owner_lease_found_t> (lease).token)
        .result ()
        .value ()));
    EXPECT_FALSE (reserve ("fenced"));
    runtime.stop ();
}

INSTANTIATE_TEST_SUITE_P (Backends, WritingOwnerLease, ::testing::Bool ());

class WritingOwnerLeaseProvider : public WritingOwnerLease
{
};

TEST_P (WritingOwnerLeaseProvider, PreparingClaimNeedsTheLeaseAfterTheInventory)
{
    const auto move = move_room (create ("room", nullptr, true));
    bool ended = false;
    opaque.after_write = [&] (const auto &written, const auto &) -> task_t<void> {
        const bool root = std::ranges::any_of (written.mutations, [] (const auto &mutation) {
            const auto *put = std::get_if<store_put_t> (&mutation);
            return put && put->key.value.starts_with ("zlink:v11:aggregate-inventory:")
                   && put->key.value.ends_with (":root");
        });
        if (!root || ended)
            co_return;
        ended = true;
        (void) co_await repository->release_owner_lease (*writer);
    };
    EXPECT_FALSE (prepare (move));
    EXPECT_TRUE (ended);
    EXPECT_TRUE (stored_keys ("zlink:v11:aggregate:").empty ());
}

INSTANTIATE_TEST_SUITE_P (Provider, WritingOwnerLeaseProvider, ::testing::Values (true));
} // namespace
