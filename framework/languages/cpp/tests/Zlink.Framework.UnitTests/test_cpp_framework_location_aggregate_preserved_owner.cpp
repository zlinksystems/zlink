/* SPDX-License-Identifier: Elastic-2.0 */

#include "../support/location_aggregate_fixture.hpp"
#include "runtime/locations/actor_authority_payload.hpp"
#include "runtime/locations/aggregate_inventory.hpp"
#include "runtime/locations/in_memory_location_store.hpp"
#include "runtime/locations/in_memory_store_providers.hpp"
#include "runtime/locations/provider_location_repository.hpp"

#include <gtest/gtest.h>

namespace
{
using namespace zlink::framework;
using namespace zlink::framework::runtime;
using namespace zlink::framework::test;
using namespace zlink::framework::test::opaque_store;

class LocationAggregatePreservedOwner : public location_aggregate_fixture_t
{
  protected:
    aggregate_prepare_request_t prepare_request (location_repository_t &repository,
                                                 std::string_view payload_case)
    {
        auto request = make_request (repository);
        auto &actor = request.participants[1];
        actor_authority_payload_t payload{
          .stable_type = "player",
          .actor_id = "actor-b",
          .current_spot_id = "entry",
          .current_spot_generation = 1,
          .current_spot_kind = actor_authority_spot_kind_t::entry,
          .owner_id = target.owner.owner_id,
          .owner_lease_generation = static_cast<std::uint64_t> (target.owner.lease_generation),
          .mesh_name = target.mesh_name,
          .node_rid = target.node_rid,
          .node_generation = target.node_lifecycle_generation};
        const auto placed =
          repository
            .compare_exchange_authority (
              actor.key, actor.expected_store_version,
              authority_retarget_t{encode_actor_authority_payload (payload), target})
            .result ()
            .value ();
        actor.expected_store_version = std::get<authority_stored_t> (placed).snapshot.store_version;
        actor.owner_transition = authority_generation_transition_t::preserve;
        --request.capacity_bundle.actor_slots;
        if (payload_case == "owner")
            payload.owner_id = "wrong-owner";
        else if (payload_case == "lease")
            ++payload.owner_lease_generation;
        else if (payload_case == "mesh")
            payload.mesh_name = "wrong-mesh";
        else if (payload_case == "rid")
            payload.node_rid = node_rid_t::from_string ("wrong-rid");
        else if (payload_case == "generation")
            ++payload.node_generation;
        actor.authority_payload =
          payload_case == "opaque" ? bytes ("opaque") : encode_actor_authority_payload (payload);
        return request;
    }

    // Lay out a Prepared aggregate as another runtime would. The regular
    // prepare reserves only the capacity of the participants that will move.
    aggregate_fence_t import_prepared (provider_location_repository_t &repository,
                                       in_memory_location_store_t &provider,
                                       aggregate_prepare_request_t request)
    {
        auto movers = request;
        movers.participants.erase (movers.participants.begin () + 1);
        const auto prepared = repository.prepare_aggregate (movers).result ().value ();
        auto fence = std::get<aggregate_prepared_t> (prepared).fence;
        fence.inventory_digest.reset ();
        const auto suffix = aggregate_inventory::key_suffix (fence);
        const auto prefix = "zlink:v11:aggregate-inventory:" + suffix + ":";
        const store_key_t root{"zlink:v11:aggregate:" + suffix};
        const auto tree = aggregate_inventory::build_tree (request.participants);
        const auto read_json = [&] (const store_key_t &key) {
            const auto read = provider.read (key).result ().value ();
            return nlohmann::json::parse (std::get<store_found_t> (read).value.bytes);
        };
        auto aggregate = read_json (root);
        aggregate["participantCount"] = request.participants.size ();
        aggregate["inventoryDigestSha256"] = tree.root.at ("digestSha256");
        store_write_request_t records;
        const auto put = [&] (store_key_t key, std::vector<std::byte> value) {
            records.mutations.push_back (store_put_t{std::move (key), std::move (value), {}});
        };
        put (root, bytes (aggregate.dump ()));
        put ({prefix + "root"}, bytes (tree.root.dump ()));
        for (const auto &page : tree.pages)
            put ({prefix + "page:" + page.body.at ("level").dump () + ":"
                  + page.body.at ("index").dump ()},
                 bytes (page.body.dump ()));
        for (std::size_t index = 0; index < request.participants.size (); ++index) {
            const auto &participant = request.participants[index];
            const auto decoded =
              authority_key_codec_detail::decode_authority_key (participant.key.value);
            const auto domain = decoded->kind == 'a' ? std::string ("authority\0actor\0", 16)
                                                     : std::string ("authority\0spot\0", 15);
            const store_key_t key{domain + decoded->object_id};
            auto authority = read_json (key);
            auto marker = aggregate_inventory::entry (participant, index);
            marker.erase ("authorityKey");
            marker["aggregateId"] = aggregate_inventory::uuid (fence.aggregate_id);
            marker["aggregateGeneration"] = std::to_string (fence.aggregate_generation);
            marker["targetAuthorityOwnerGeneration"] =
              index == 1 ? authority.at ("authorityOwnerGeneration")
                         : authority.at ("aggregate").at ("targetAuthorityOwnerGeneration");
            authority["aggregate"] = std::move (marker);
            authority["visibleStoreVersion"] = participant.expected_store_version;
            put (key, bytes (authority.dump ()));
            const auto children = prefix + "participant:" + std::to_string (index) + ":";
            put ({children + "authorityPayload"}, participant.authority_payload);
            put ({children + "membershipMutation"}, bytes ("[]"));
        }
        EXPECT_TRUE (std::holds_alternative<store_write_applied_t> (
          provider.write (std::move (records)).result ().value ()));
        return fence;
    }

    auto rows (in_memory_location_store_t &provider)
    {
        const auto scanned = provider.scan ({"", {}, 100}).result ().value ();
        const auto &page = std::get<store_scan_page_t> (scanned);
        EXPECT_FALSE (page.next_cursor);
        std::vector<std::tuple<std::string, std::string, std::vector<std::byte>>> result;
        for (const auto &item : page.items)
            result.emplace_back (item.key.value, item.value.version.value, item.value.bytes);
        return result;
    }

    void verify (std::string_view payload_case, bool provider_backed, bool imported)
    {
        SCOPED_TRACE (testing::Message ()
                      << "provider=" << provider_backed << " imported=" << imported);
        in_memory_location_store_t store;
        provider_location_repository_t provider (store);
        in_memory_location_repository_t memory;
        auto &repository = provider_backed ? static_cast<location_repository_t &> (provider)
                                           : static_cast<location_repository_t &> (memory);
        const auto request = prepare_request (repository, payload_case);
        aggregate_fence_t fence;
        if (imported) {
            fence = import_prepared (provider, store, request);
        } else {
            const auto prepared = repository.prepare_aggregate (request).result ().value ();
            ASSERT_TRUE (std::holds_alternative<aggregate_prepared_t> (prepared))
              << "Preserve prepare returned variant " << prepared.index ();
            fence = std::get<aggregate_prepared_t> (prepared).fence;
        }
        const auto &actor = request.participants[1];
        const auto old_actor = current (repository, actor.key);
        const auto &moving_actor = request.participants.front ().key;
        const auto old_moving_actor = current (repository, moving_actor);
        const auto old_spot = current (repository, request.participants.back ().key);
        const auto before = rows (store);
        const auto result = repository.commit_aggregate (fence).result ();
        if (payload_case == "match") {
            ASSERT_TRUE (result);
            EXPECT_EQ (result.value (), aggregate_commit_result_t::committed);
            const auto stored = current (repository, actor.key);
            EXPECT_EQ (stored.payload, actor.authority_payload);
            EXPECT_EQ (stored.authority_owner_generation, old_actor.authority_owner_generation);
            EXPECT_EQ (stored.owner.owner_id, old_actor.owner.owner_id);
        } else {
            if (result)
                ADD_FAILURE () << "Mismatched Preserve payload returned commit result "
                               << static_cast<unsigned> (result.value ());
            else {
                EXPECT_EQ (result.error ()->kind (), framework_error_kind_t::data_lost);
                const auto repeated = repository.commit_aggregate (fence).result ();
                ASSERT_FALSE (repeated);
                EXPECT_EQ (repeated.error ()->kind (), framework_error_kind_t::data_lost);
            }
            EXPECT_EQ (rows (store), before);
            const auto actor_after = current (repository, actor.key);
            const auto spot_after = current (repository, request.participants.back ().key);
            EXPECT_EQ (actor_after.store_version, old_actor.store_version);
            EXPECT_EQ (actor_after.payload, old_actor.payload);
            EXPECT_EQ (current (repository, moving_actor).store_version,
                       old_moving_actor.store_version);
            EXPECT_EQ (spot_after.store_version, old_spot.store_version);
            EXPECT_EQ (spot_after.owner.owner_id, old_spot.owner.owner_id);
        }
    }
};

TEST_F (LocationAggregatePreservedOwner, RequiresMatchingOwnerLocationBeforeAnyCommitWrite)
{
    for (const auto payload_case :
         {"owner", "lease", "mesh", "rid", "generation", "opaque", "match"}) {
        SCOPED_TRACE (payload_case);
        verify (payload_case, true, true);
        verify (payload_case, true, false);
        verify (payload_case, false, false);
    }
}
} // namespace
