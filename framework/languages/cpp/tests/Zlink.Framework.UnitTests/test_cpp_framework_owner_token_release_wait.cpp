/* SPDX-License-Identifier: Elastic-2.0 */
#include "../support/discarded_authority_fixture.hpp"
#include "runtime/locations/authority_key_codec.hpp"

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
        const auto released =
          repository
            ->release_ended_reservation (actor_authority_key (id), before.store_version, {},
                                         request (id))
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

INSTANTIATE_TEST_SUITE_P (Backends, OwnerTokenReleaseWait, ::testing::Bool ());
} // namespace
