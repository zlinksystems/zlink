/* SPDX-License-Identifier: Elastic-2.0 */

#include "../support/spot_authority_fixture.hpp"
#include "../support/authority_aggregate_relocation_case.hpp"
#include "runtime/execution/task_result.hpp"
#include "runtime/locations/base64.hpp"
#include "runtime/locations/location_store_limits.hpp"
#include "runtime/locations/in_memory_store_providers.hpp"
#include "runtime/locations/provider_location_repository.hpp"
#include "runtime/stateful/public_store_adapters.hpp"
#include "runtime/stateful/relocation_transfer.hpp"
#include "../support/opaque_store_record_fixture.hpp"
#include "../support/aggregate_page_read_fixture.hpp"
#include "../support/aggregate_inventory_golden_fixture.hpp"
#include "../support/actor_authority_fixture.hpp"
#include "../support/cpp_source_root.hpp"
#include "../support/stateful_object_sync.hpp"
#include "../support/provider_location_repository_test_access.hpp"

#include <algorithm>
#include <bit>
#include <set>
#include <filesystem>
#include <fstream>
#include <coroutine>
#include <future>
#include <mutex>
#include <utility>
#include <thread>

namespace
{
using namespace zlink::framework::test::opaque_store;
using zlink::framework::runtime::provider_location_repository_test_access_t;
using namespace zlink::framework::runtime::stateful;
using stateful_relocation_reason_t = zlink::framework::runtime::stateful::relocation_reason_t;
using stateful_relocation_prepare_result_t =
  zlink::framework::runtime::stateful::relocation_prepare_result_t;

nlohmann::ordered_json golden_records ()
{
    std::ifstream fixture (
      zlink::framework::test::wire_golden ("authority-aggregate-relocation-v2.json"));
    return nlohmann::ordered_json::parse (fixture);
}

nlohmann::json storage_golden ()
{
    const auto fixture_path = zlink::framework::test::wire_golden ("aggregate-storage-v1.json");
    std::ifstream fixture (fixture_path);
    return nlohmann::json::parse (fixture);
}

TEST (AuthorityAggregateRelocation, StandaloneActorInventoryMatchesAggregateStorageGolden)
{
    const auto fixture = storage_golden ();
    const auto &vector = fixture.at ("standaloneActorCommit");
    const auto &input = vector.at ("input");
    const auto &expected = vector.at ("expected");
    const auto key = actor_authority_key (input.at ("actorId").get<std::string> ());
    const auto source_payload = zlink::framework::tests::from_hex (
      expected.at ("sourceAuthorityPayloadHex").get<std::string> ());
    EXPECT_EQ (aggregate_inventory::standalone_actor_digest (
                 key, input.at ("expectedStoreVersion").get<std::string> (), source_payload),
               expected.at ("digestSha256").get<std::string> ());
}

TEST (AuthorityAggregateRelocation, SingletonSpotRootMatchesCanonicalWireRegression)
{
    const auto path = zlink::framework::test::wire_golden ("canonical-wire-regressions-v1.json");
    std::ifstream input (path);
    ASSERT_TRUE (input.good ()) << "fixture open failed: " << path;
    const auto vector = nlohmann::json::parse (input).at ("E");
    const auto &participant = vector.at ("input");
    std::vector<aggregate_participant_t> entries;
    entries.push_back ({{participant.at ("authorityKey").get<std::string> ()},
                        participant.at ("expectedStoreVersion").get<std::string> (),
                        authority_generation_transition_t::preserve,
                        zlink::framework::tests::from_hex (
                          participant.at ("authorityPayloadHex").get<std::string> ()),
                        zlink::framework::tests::from_hex (
                          participant.at ("membershipMutationHex").get<std::string> ())});
    const auto tree = aggregate_inventory::build_tree (entries);
    const auto &expected = vector.at ("expected");
    EXPECT_EQ (tree.root.at ("digestSha256").get<std::string> (),
               expected.at ("digestSha256").get<std::string> ());
    EXPECT_EQ (tree.root.at ("digestSha256").get<std::string> (),
               expected.at ("sourceInventorySha256").get<std::string> ());
}

TEST (AuthorityAggregateRelocation, CutoverBoundaryChecksumMatchesCanonicalWireRegression)
{
    // Golden H through the shared source/target cutover checksum traversal
    // (06-wire-protocol CRC-32C input: relayed frozen record bytes in relay order).
    const auto path = zlink::framework::test::wire_golden ("canonical-wire-regressions-v2.json");
    std::ifstream input (path);
    ASSERT_TRUE (input.good ()) << "fixture open failed: " << path;
    const auto fixture = nlohmann::json::parse (input);
    const auto &canonical = fixture.at ("canonical");
    const auto boundary = std::find_if (canonical.begin (), canonical.end (), [] (const auto &row) {
        return row.at ("name") == "H.boundaryChecksum";
    });
    ASSERT_NE (boundary, canonical.end ());
    std::vector<std::vector<std::uint8_t>> records;
    for (const auto &record : boundary->at ("frozenRecordHex")) {
        auto &frozen = records.emplace_back ();
        for (const auto byte : zlink::framework::tests::from_hex (record.get<std::string> ()))
            frozen.push_back (std::to_integer<std::uint8_t> (byte));
    }
    EXPECT_EQ (records.size (), boundary->at ("boundaryRecordCount").get<std::size_t> ());
    EXPECT_EQ (compute_relocation_boundary_checksum (records,
                                                     [] (const std::vector<std::uint8_t> &bytes) {
                                                         return std::span<const std::uint8_t> (
                                                           bytes);
                                                     }),
               boundary->at ("expectedCrc32c").get<std::uint32_t> ());
}

TEST (AuthorityAggregateRelocation, OwnerLocationProjectionMatchesAggregateStorageGolden)
{
    const auto fixture = storage_golden ();
    const auto &vector = fixture.at ("aggregateOwnerLocationCommit");
    const auto &input = vector.at ("input");
    const auto &expected = vector.at ("expected");
    const auto &route = input.at ("target");
    const auto routing_id =
      zlink::routing_id_t::from_hex (route.at ("routingIdHex").get<std::string> ());
    const object_creation_target_t target{
      route.at ("meshName").get<std::string> (),
      node_rid_t::from_string (routing_id.to_string ()),
      std::stoull (route.at ("nodeGeneration").get<std::string> ()),
      {route.at ("ownerId").get<std::string> (),
       std::stoll (route.at ("ownerLeaseGeneration").get<std::string> ())}};
    std::vector<aggregate_participant_t> inventory;
    for (std::size_t i = 0; i < expected.at ("participants").size (); ++i) {
        const auto &participant = input.at ("participants").at (i);
        const auto &entry = expected.at ("participants").at (i);
        auto payload = zlink::framework::tests::from_hex (
          entry.at ("sealAuthorityPayloadHex").get<std::string> ());
        const auto key = participant.at ("authorityKey").get<std::string> ();
        const auto kind = key.starts_with ("zla1:a:") ? placement_object_kind_t::actor
                                                      : placement_object_kind_t::user_spot;
        EXPECT_EQ (aggregate_inventory::digest_hex (payload),
                   entry.at ("authorityPayloadSha256").get<std::string> ());
        EXPECT_EQ (project_aggregate_authority_payload (payload, kind, target),
                   zlink::framework::tests::from_hex (
                     entry.at ("commitAuthorityPayloadHex").get<std::string> ()));
        inventory.push_back ({{key},
                              participant.at ("expectedStoreVersion").get<std::string> (),
                              authority_generation_transition_t::new_owner,
                              std::move (payload),
                              {}});
    }
    EXPECT_EQ (
      aggregate_inventory::build_tree (inventory).root.at ("digestSha256").get<std::string> (),
      expected.at ("digestSha256").get<std::string> ());
}

TEST (AuthorityAggregateRelocation, ProviderSealMatchesAggregateStorageGolden)
{
    const auto golden = storage_golden ();
    for (const auto &item : golden.at ("cases")) {
        SCOPED_TRACE (item.at ("name").get<std::string> ());
        in_memory_location_store_t provider;
        provider_location_repository_t repository (provider);
        ASSERT_TRUE (repository.ensure_store_format ({}).result ());
        const auto &record = item.at ("aggregate").at ("decoded");
        const auto &root = item.at ("root");
        const auto digest = root.at ("decoded").at ("digestSha256").get<std::string> ();
        auto fence = zlink::framework::test::aggregate_inventory_golden_fence (item);
        const auto participants =
          zlink::framework::test::aggregate_inventory_golden_participants (item);
        ASSERT_EQ (participants.size (), record.at ("participantCount").get<std::size_t> ());
        ASSERT_TRUE (
          repository.seal_relocation_inventory (fence, digest, participants).result ().value ());
        const auto assert_record = [&] (const nlohmann::json &expected) {
            const auto key = expected.at ("key").get<std::string> ();
            const auto row = provider.read ({"zlink:v11:" + key.substr (7)}).result ().value ();
            const auto *found = std::get_if<store_found_t> (&row);
            ASSERT_NE (found, nullptr) << key;
            EXPECT_EQ (found->value.bytes, zlink::framework::tests::from_hex (
                                             expected.at ("jcsHex").get<std::string> ()))
              << key;
        };
        assert_record (root);
        for (const auto &page : item.at ("pages"))
            assert_record (page);
        const auto read = repository.read_relocation_inventory (fence, digest).result ().value ();
        ASSERT_TRUE (read);
        EXPECT_EQ (read->size (), participants.size ());
        EXPECT_FALSE (
          repository.read_relocation_inventory (fence, std::string (64, '0')).result ().value ());
        auto other_generation = fence;
        other_generation.aggregate_generation *= 10;
        ASSERT_TRUE (repository.seal_relocation_inventory (other_generation, digest, participants)
                       .result ()
                       .value ());
        ASSERT_TRUE (repository.delete_relocation_inventory (fence).result ().value ());
        EXPECT_TRUE (
          repository.read_relocation_inventory (other_generation, digest).result ().value ());
        const auto prefix =
          "zlink:v11:aggregate-inventory:" + aggregate_inventory::key_suffix (fence) + ":";
        std::optional<store_scan_cursor_t> cursor;
        do {
            const auto page = std::get<store_scan_page_t> (
              provider.scan ({prefix, cursor, 100}).result ().value ());
            EXPECT_TRUE (page.items.empty ());
            cursor = page.next_cursor;
        } while (cursor);
    }
}

TEST (AuthorityAggregateRelocation, AuthorityReadCasesUseCommittedAggregateAuthority)
{
    const auto golden = storage_golden ();
    const auto &cases = golden.at ("authorityReadCases");
    ASSERT_FALSE (cases.empty ()) << "authorityReadCases must exercise the repository reader";

    for (const auto &item : cases) {
        SCOPED_TRACE (item.at ("name").get<std::string> ());
        in_memory_location_store_t damaged;
        provider_location_repository_t isolated (damaged);
        // The Store format is prepared before seeding runtime v12 aggregate rows.
        ASSERT_TRUE (isolated.ensure_store_format ({}).result ());

        const authority_key_t authority_key{item.at ("authorityKey").get<std::string> ()};
        const auto &participant_row = item.at ("participantRow");
        const auto original_key = participant_row.at ("originalKey").get<std::string> ();

        store_write_request_t seed;
        seed.mutations = {
          store_put_t{{original_key}, bytes (participant_row.at ("record").dump ()), {}},
          store_put_t{{item.at ("aggregateRow").at ("key").get<std::string> ()},
                      zlink::framework::tests::from_hex (
                        item.at ("aggregateRow").at ("jcsHex").get<std::string> ()),
                      {}},
          store_put_t{{item.at ("participantPayloadRow").at ("key").get<std::string> ()},
                      zlink::framework::tests::from_hex (
                        item.at ("participantPayloadRow").at ("hex").get<std::string> ()),
                      {}}};
        ASSERT_TRUE (
          std::holds_alternative<store_write_applied_t> (damaged.write (seed).result ().value ()))
          << "could not seed the authority read case";

        const auto unreadable = isolated.read_authority (authority_key).result ();
        ASSERT_FALSE (unreadable);
        EXPECT_EQ (unreadable.error_kind (), framework_error_kind_t::data_lost);

        // Java preparedSourceReadyHex from actor-authority-storage-java.json.
        const auto source_payload = zlink::framework::tests::from_hex (
          "5a4c41550100000000004d0001001d046368617407757365723a34320105656e7472790000000000000001"
          "01076f776e65722d610000000000000005046d61696e040102030400000000000000010000000000000000"
          "000077d3ba6c");
        auto source_record = participant_row.at ("record");
        source_record["payload"] = base64_encode (source_payload);
        ASSERT_TRUE (std::holds_alternative<store_write_applied_t> (
          damaged.write ({{}, {store_put_t{{original_key}, bytes (source_record.dump ()), {}}}})
            .result ()
            .value ()));
        // Replacing raw bytes cannot end isolation. Project the healthy vector independently.
        const auto replaced = isolated.read_authority (authority_key).result ();
        ASSERT_FALSE (replaced);
        EXPECT_EQ (replaced.error_kind (), framework_error_kind_t::data_lost);

        in_memory_location_store_t provider;
        provider_location_repository_t repository (provider);
        ASSERT_TRUE (repository.ensure_store_format ({}).result ());
        std::get<store_put_t> (seed.mutations.front ()).bytes = bytes (source_record.dump ());
        ASSERT_TRUE (std::holds_alternative<store_write_applied_t> (
          provider.write (std::move (seed)).result ().value ()));
        const auto read = repository.read_authority (authority_key).result ().value ();
        const auto *snapshot = std::get_if<authority_snapshot_t> (&read);
        ASSERT_NE (snapshot, nullptr) << "authority read returned a missing row";

        const auto &expected = item.at ("expected");
        EXPECT_EQ (snapshot->owner.owner_id, expected.at ("ownerId").get<std::string> ());
        EXPECT_EQ (snapshot->owner.lease_generation,
                   std::stoll (expected.at ("ownerLeaseGeneration").get<std::string> ()));
        EXPECT_EQ (snapshot->authority_owner_generation,
                   std::stoull (expected.at ("authorityOwnerGeneration").get<std::string> ()));
        EXPECT_EQ (snapshot->allocation.target.mesh_name,
                   expected.at ("descriptor").at ("meshName").get<std::string> ());
        EXPECT_EQ (
          zlink::routing_id_t::from (std::string (snapshot->allocation.target.node_rid.value ()))
            .to_hex (),
          expected.at ("descriptor").at ("routingIdHex").get<std::string> ());
        EXPECT_EQ (snapshot->allocation.target.node_lifecycle_generation,
                   std::stoull (expected.at ("descriptorLifecycleGeneration").get<std::string> ()));
        EXPECT_EQ (snapshot->object_generation,
                   std::stoull (expected.at ("objectGeneration").get<std::string> ()));
        EXPECT_EQ (snapshot->payload,
                   zlink::framework::tests::from_hex (expected.at ("payload").get<std::string> ()));

        auto expected_relocation = participant_row.at ("record").at ("aggregate").at ("relocation");
        expected_relocation["phase"] = "committed";
        const auto expect_committed_relocation = [&] (const authority_snapshot_t &authority) {
            ASSERT_TRUE (authority.aggregate && authority.aggregate->relocation);
            EXPECT_EQ (authority.aggregate->relocation->phase, "committed");
            EXPECT_EQ (nlohmann::json (authority.aggregate->encoded.at ("relocation")),
                       expected_relocation);
        };
        {
            SCOPED_TRACE ("before Store initialization");
            expect_committed_relocation (*snapshot);
        }
        {
            SCOPED_TRACE ("committed participant payload missing");
            const store_key_t authority_row{original_key};
            const auto before =
              std::get<store_found_t> (provider.read (authority_row).result ().value ()).value;
            const auto &payload_row = item.at ("participantPayloadRow");
            const store_key_t payload_key{payload_row.at ("key").get<std::string> ()};
            ASSERT_TRUE (std::holds_alternative<store_write_applied_t> (
              provider.write ({{}, {store_delete_t{payload_key}}}).result ().value ()));
            const auto missing = repository.read_authority (authority_key).result ();
            ASSERT_FALSE (missing);
            EXPECT_EQ (missing.error_kind (), framework_error_kind_t::data_lost);
            const auto deleted = repository
                                   .compare_exchange_authority (authority_key, before.version.value,
                                                                authority_delete_t{})
                                   .result ();
            ASSERT_FALSE (deleted);
            EXPECT_EQ (deleted.error_kind (), framework_error_kind_t::data_lost);
            const auto after =
              std::get<store_found_t> (provider.read (authority_row).result ().value ()).value;
            EXPECT_EQ (before.version.value, after.version.value);
            EXPECT_EQ (before.bytes, after.bytes);

            ASSERT_TRUE (std::holds_alternative<store_write_applied_t> (
              provider
                .write ({{},
                         {store_put_t{payload_key,
                                      zlink::framework::tests::from_hex (
                                        payload_row.at ("hex").get<std::string> ()),
                                      {}}}})
                .result ()
                .value ()));
        }
        {
            SCOPED_TRACE ("after Store initialization");
            repository.ensure_store_format ({}).result ().value ();
            const auto reread = repository.read_authority (authority_key).result ().value ();
            const auto *authority = std::get_if<authority_snapshot_t> (&reread);
            ASSERT_NE (authority, nullptr);
            expect_committed_relocation (*authority);
        }
    }
}

TEST (AuthorityAggregateRelocation, SharedRecordsRoundTripAndMalformedRecordsFailClosed)
{
    const auto golden = golden_records ();
    for (const auto &item : golden.at ("cases")) {
        SCOPED_TRACE (item.at ("name").get<std::string> ());
        EXPECT_NO_THROW (zlink::framework::test::check_authority_aggregate_relocation_case (item));
    }
}

TEST (AuthorityAggregateRelocation, UnknownRelocationFieldIsDataLost)
{
    const auto golden = golden_records ();
    const auto &cases = golden.at ("cases");
    const auto prepared = std::ranges::find_if (
      cases, [] (const auto &item) { return item.at ("name") == "relocation-only-prepared"; });
    ASSERT_NE (prepared, cases.end ());
    auto value = prepared->at ("aggregate");
    value["relocation"]["unknown"] = "unknown";
    try {
        (void) authority_aggregate_codec::read (std::move (value));
        ADD_FAILURE () << "Unknown relocation field was accepted";
    }
    catch (const framework_exception_t &failure) {
        EXPECT_EQ (failure.kind (), framework_error_kind_t::data_lost);
    }
}

TEST (AuthorityAggregateRelocation, ForeignPrecommitHoldsItsOriginalSourceFence)
{
    const nlohmann::json golden = golden_records ();
    const auto &cases = golden.at ("cases");
    for (const auto phase : {"preparing", "captured", "prepared"}) {
        SCOPED_TRACE (phase);
        const auto match = std::find_if (cases.begin (), cases.end (), [phase] (const auto &item) {
            return item.at ("name") == std::string ("relocation-only-") + phase;
        });
        ASSERT_NE (match, cases.end ());
        auto aggregate = match->at ("aggregate");
        const bool prepared = std::string_view (phase) == "prepared";
        if (prepared)
            aggregate["relocation"]["target"]["ownerLeaseGeneration"] = "8";

        in_memory_location_store_t provider;
        provider_location_repository_t repository (provider);
        ASSERT_TRUE (repository.ensure_store_format ({}).result ());
        public_authority_store_adapter_t adapter (repository);
        const store_key_t key{std::string{"authority\0actor\0golden-actor", 28}};
        const auto payload = encode_actor_authority_payload (
          {.stable_type = "Game.Actor",
           .actor_id = "golden-actor",
           .current_spot_id = "entry",
           .current_spot_generation = 3,
           .current_spot_kind = actor_authority_spot_kind_t::entry,
           .owner_id = "owner-src",
           .owner_lease_generation = 7,
           .mesh_name = "mesh",
           .node_rid = node_rid_t::from_string (std::string ("\x0a\x0b", 2)),
           .node_generation = 3});
        nlohmann::json row = {
          {"recordVersion", 1},
          {"payload", base64_encode (payload)},
          {"objectGeneration", "1"},
          {"authorityOwnerGeneration", "1"},
          {"ownerId", "owner-src"},
          {"ownerLeaseGeneration", "7"},
          {"allocation",
           {{"state", "active"},
            {"objectKind", "actor"},
            {"stableType", "Game.Actor"},
            {"descriptor", {{"meshName", "mesh"}, {"routingIdHex", "0a0b"}}},
            {"descriptorLifecycleGeneration", "3"},
            {"capacity", {{"actors", 1}, {"spots", 0}, {"spotType", nullptr}}}}},
          {"pendingCreation", nullptr},
          {"aggregate", aggregate}};
        ASSERT_TRUE (std::holds_alternative<store_write_applied_t> (
          provider.write ({{}, {store_put_t{key, bytes (row.dump ()), std::nullopt}}})
            .result ()
            .value ()));
        relocation_authority_fence_t fence{object_kind_t::actor,
                                           "golden-actor",
                                           "opaque-v1",
                                           {"owner-src", 7},
                                           {"owner-tgt", 8},
                                           {0x0f1e2d3c4b5a4968, 0x8778a1b2c3d4e5f6},
                                           {0x0a, 0x0b},
                                           3,
                                           2};
        EXPECT_EQ (adapter.observe_relocation (fence), relocation_authority_t::unsettled);
        const auto authority_key = actor_authority_key ("golden-actor");
        const auto read = repository.read_authority (authority_key).result ().value ();
        const auto *authority = std::get_if<authority_snapshot_t> (&read);
        ASSERT_NE (authority, nullptr);
        const auto rewritten =
          repository
            .compare_exchange_authority (authority_key, authority->store_version,
                                         authority_restore_t{payload, {"owner-src", 7}})
            .result ()
            .value ();
        EXPECT_TRUE (std::holds_alternative<authority_stored_t> (rewritten));
        const auto persisted = std::get<store_found_t> (provider.read (key).result ().value ());
        const auto &persisted_bytes = persisted.value.bytes;
        const auto *persisted_data = reinterpret_cast<const char *> (persisted_bytes.data ());
        const auto persisted_row =
          nlohmann::json::parse (persisted_data, persisted_data + persisted_bytes.size ());
        EXPECT_EQ (persisted_row.at ("aggregate"), aggregate);
        fence.source_node_generation = 4;
        EXPECT_EQ (adapter.observe_relocation (fence), relocation_authority_t::source_preserved);
        fence.source_node_generation = 3;
        EXPECT_EQ (adapter.observe_relocation (fence), relocation_authority_t::unsettled);
        if (prepared) {
            ++fence.target_attempt_generation;
            EXPECT_EQ (adapter.observe_relocation (fence),
                       relocation_authority_t::source_preserved);
            --fence.target_attempt_generation;
        }
        fence.expected_store_version = "wrong-version";
        EXPECT_EQ (adapter.observe_relocation (fence), relocation_authority_t::source_preserved);
    }
}
TEST (AuthorityAggregateRelocation, ForeignCommittedRecordFencesItsTargetAttempt)
{
    const nlohmann::json golden = golden_records ();
    const auto &cases = golden.at ("cases");
    const auto committed = std::find_if (cases.begin (), cases.end (), [] (const auto &item) {
        return item.at ("name") == "marker-and-committed";
    });
    ASSERT_NE (committed, cases.end ());

    in_memory_location_store_t provider;
    provider_location_repository_t repository (provider);
    public_authority_store_adapter_t adapter (repository);
    const store_key_t key{std::string{"authority\0actor\0golden-actor", 28}};
    auto aggregate = committed->at ("aggregate");
    aggregate["relocation"].erase ("completion");
    // The storage codec accepts a full-range record token. The repository's
    // live owner lease counter is bounded, so use a live counter value here.
    aggregate["relocation"]["target"]["ownerLeaseGeneration"] = "8";
    const auto payload = encode_actor_authority_payload (
      {.stable_type = "Game.Actor",
       .actor_id = "golden-actor",
       .current_spot_id = "entry",
       .current_spot_generation = 5,
       .current_spot_kind = actor_authority_spot_kind_t::entry,
       .owner_id = "owner-tgt",
       .owner_lease_generation = 8,
       .mesh_name = "mesh",
       .node_rid = node_rid_t::from_string (std::string ("\x0c\x0d", 2)),
       .node_generation = 5});
    aggregate["authorityPayloadSha256"] = aggregate_inventory::digest_hex (payload);
    const auto id = aggregate.at ("aggregateId").get<std::string> ();
    const auto generation = aggregate.at ("aggregateGeneration").get<std::string> ();
    const auto suffix = id + ":" + generation;
    const nlohmann::json stored_aggregate{
      {"aggregateId", id},
      {"aggregateGeneration", generation},
      {"state", "committed"},
      {"targetDescriptor", {{"meshName", "mesh"}, {"routingIdHex", "0c0d"}}},
      {"targetDescriptorLifecycleGeneration", "5"},
      {"targetOwner", {{"ownerId", "owner-tgt"}, {"ownerLeaseGeneration", "8"}}}};
    const nlohmann::json row = {
      {"recordVersion", 1},
      {"payload", base64_encode (payload)},
      {"objectGeneration", "1"},
      {"authorityOwnerGeneration", "12"},
      {"ownerId", "owner-tgt"},
      {"ownerLeaseGeneration", "8"},
      {"allocation",
       {{"state", "active"},
        {"objectKind", "actor"},
        {"stableType", "Game.Actor"},
        {"descriptor", {{"meshName", "mesh"}, {"routingIdHex", "0c0d"}}},
        {"descriptorLifecycleGeneration", "5"},
        {"capacity", {{"actors", 1}, {"spots", 0}, {"spotType", nullptr}}}}},
      {"pendingCreation", nullptr},
      {"visibleStoreVersion", aggregate.at ("expectedStoreVersion")},
      {"aggregate", aggregate}};
    const auto index = aggregate.at ("index").get<std::size_t> ();
    store_write_request_t seed;
    seed.mutations = {
      store_put_t{key, bytes (row.dump ()), {}},
      store_put_t{{"zlink:v11:aggregate:" + suffix}, bytes (stored_aggregate.dump ()), {}},
      store_put_t{{"zlink:v11:aggregate-inventory:" + suffix
                   + ":participant:" + std::to_string (index) + ":authorityPayload"},
                  payload,
                  {}}};
    ASSERT_TRUE (std::holds_alternative<store_write_applied_t> (
      provider.write (std::move (seed)).result ().value ()));
    relocation_authority_fence_t fence{
      object_kind_t::actor, "golden-actor",   "opaque-v1",
      {"owner-src", 7},     {"owner-tgt", 8}, {0x0f1e2d3c4b5a4968, 0x8778a1b2c3d4e5f6}};
    EXPECT_EQ (adapter.observe_relocation (fence), relocation_authority_t::target_committed);
    ++fence.relocation.low;
    EXPECT_EQ (adapter.observe_relocation (fence), relocation_authority_t::source_preserved);
}

template <typename Predicate>
std::size_t count_rows (location_store_t &provider, const std::string &prefix, Predicate matches)
{
    std::size_t count = 0;
    std::optional<store_scan_cursor_t> cursor;
    do {
        const auto page =
          std::get<store_scan_page_t> (provider.scan ({prefix, cursor, 100}).result ().value ());
        count += std::ranges::count_if (page.items, matches);
        cursor = page.next_cursor;
    } while (cursor);
    return count;
}

// Passes every access through to the shared store and records the write that
// commits an aggregate, so tests can see what that one batch carried.
class observed_commit_store_t final : public location_store_t
{
  public:
    explicit observed_commit_store_t (location_store_t &store) : inner (store) {}

    std::size_t commit_keys = 0;
    std::set<std::string> expected_reply_keys;
    std::vector<std::set<std::string>> commit_reply_rows;
    unsigned rejected_commits = 0;
    std::size_t rows_after_rejection = 0;
    bool conflict_next_commit = false;

    void expect_reply_rows (std::span<const store_put_t> rows)
    {
        for (const auto &row : rows)
            expected_reply_keys.insert (row.key.value);
    }

    task_t<store_read_result_t> read (store_key_t key) override
    {
        return inner.read (std::move (key));
    }

    task_t<store_scan_result_t> scan (store_scan_request_t request) override
    {
        return inner.scan (std::move (request));
    }

    task_t<store_write_result_t> write (store_write_request_t request) override
    {
        const auto aggregate_prefix =
          provider_location_repository_test_access_t::key_aggregate ("").value;
        const store_put_t *aggregate = nullptr;
        for (const auto &mutation : request.mutations) {
            const auto *put = std::get_if<store_put_t> (&mutation);
            if (put && put->key.value.starts_with (aggregate_prefix)
                && nlohmann::json::parse (put->bytes).at ("state") == "committed")
                aggregate = put;
        }
        if (aggregate) {
            std::set<std::string> keys;
            for (const auto &condition : request.conditions)
                for_each_condition_key (condition,
                                        [&] (const auto &key) { keys.insert (key.value); });
            std::set<std::string> reply_rows;
            for (const auto &mutation : request.mutations) {
                std::visit ([&] (const auto &item) { keys.insert (item.key.value); }, mutation);
                const auto *put = std::get_if<store_put_t> (&mutation);
                if (put && expected_reply_keys.contains (put->key.value))
                    reply_rows.insert (put->key.value);
            }
            commit_reply_rows.push_back (reply_rows);
            commit_keys = keys.size ();
            if (std::exchange (conflict_next_commit, false)) {
                // A concurrent writer moves the aggregate row's version first.
                const auto current = co_await inner.read (aggregate->key);
                store_write_request_t bump{
                  {},
                  {store_put_t{aggregate->key, std::get<store_found_t> (current).value.bytes,
                               std::nullopt}}};
                const auto moved = co_await inner.write (std::move (bump));
                EXPECT_TRUE (std::holds_alternative<store_write_applied_t> (moved));
            }
        }
        const auto committing = aggregate != nullptr;
        auto written = co_await inner.write (std::move (request));
        if (committing && std::holds_alternative<store_write_conflict_t> (written)) {
            ++rejected_commits;
            rows_after_rejection = 0;
            for (const auto &key : expected_reply_keys) {
                const auto row = co_await inner.read ({key});
                if (std::holds_alternative<store_found_t> (row))
                    ++rows_after_rejection;
            }
        }
        co_return written;
    }

    location_store_t &inner;
};

class fail_preparing_authority_store_t final : public location_store_t
{
  public:
    explicit fail_preparing_authority_store_t (location_store_t &store) : inner (store) {}

    task_t<store_read_result_t> read (store_key_t key) override
    {
        return inner.read (std::move (key));
    }

    task_t<store_scan_result_t> scan (store_scan_request_t request) override
    {
        return inner.scan (std::move (request));
    }

    task_t<store_write_result_t> write (store_write_request_t request) override
    {
        for (const auto &mutation : request.mutations) {
            const auto *put = std::get_if<store_put_t> (&mutation);
            if (!put || !put->key.value.starts_with ("authority"))
                continue;
            const auto record = nlohmann::json::parse (put->bytes.begin (), put->bytes.end ());
            if (!record.at ("aggregate").is_null ()
                && record.at ("aggregate").at ("relocation").at ("phase") == "preparing") {
                co_return store_write_conflict_t{};
            }
        }
        co_return co_await inner.write (std::move (request));
    }

  private:
    location_store_t &inner;
};

class hold_authority_normalization_store_t final : public location_store_t
{
  public:
    explicit hold_authority_normalization_store_t (location_store_t &store) : inner (store) {}

    task_t<store_read_result_t> read (store_key_t key) override
    {
        return inner.read (std::move (key));
    }

    task_t<store_scan_result_t> scan (store_scan_request_t request) override
    {
        return inner.scan (std::move (request));
    }

    task_t<store_write_result_t> write (store_write_request_t request) override
    {
        bool hold = false;
        if (!held.load ()) {
            for (const auto &mutation : request.mutations) {
                const auto *put = std::get_if<store_put_t> (&mutation);
                if (!put || !put->key.value.starts_with ("authority"))
                    continue;
                const auto record = nlohmann::json::parse (put->bytes.begin (), put->bytes.end ());
                if (!record.contains ("aggregate") || record.at ("aggregate").is_null ()) {
                    hold = !held.exchange (true);
                    break;
                }
            }
        }
        auto result = co_await inner.write (std::move (request));
        if (hold)
            co_await suspend_gate_t{*this};
        co_return result;
    }

    bool wait_until_held ()
    {
        return entered_future.wait_for (std::chrono::seconds (5)) == std::future_status::ready;
    }

    void release_hold ()
    {
        std::coroutine_handle<> handle;
        {
            std::lock_guard<std::mutex> lock (mutex);
            released = true;
            handle = std::exchange (suspended, {});
        }
        if (handle)
            handle.resume ();
    }

  private:
    struct suspend_gate_t
    {
        hold_authority_normalization_store_t &owner;

        bool await_ready () const noexcept { return false; }

        bool await_suspend (std::coroutine_handle<> handle)
        {
            bool should_suspend = false;
            {
                std::lock_guard<std::mutex> lock (owner.mutex);
                if (!owner.released) {
                    owner.suspended = handle;
                    should_suspend = true;
                }
            }
            owner.entered.set_value ();
            return should_suspend;
        }

        void await_resume () const noexcept {}
    };

    location_store_t &inner;
    std::atomic_bool held{false};
    std::mutex mutex;
    bool released{false};
    std::coroutine_handle<> suspended;
    std::promise<void> entered;
    std::future<void> entered_future{entered.get_future ()};
};

class ActorAuthorityRelocation : public ::testing::Test
{
  protected:
    const std::string actor_id = "relocating-actor";
    const authority_key_t key = actor_authority_key (actor_id);
    in_memory_location_store_t provider;
    provider_location_repository_t repository{provider};
    std::shared_ptr<public_authority_store_adapter_t> authority =
      std::make_shared<public_authority_store_adapter_t> (repository);
    stateful_object_runtime_t objects;
    maintenance_runtime_t runtime{objects, authority};
    object_creation_target_t source;
    object_creation_target_t target;
    authority_snapshot_t original;
    object_ref_t actor;
    unsigned captures = 0;
    unsigned prepares = 0;

    object_creation_target_t host (const std::string &rid, std::uint64_t generation)
    {
        const auto lease = std::get<owner_lease_claimed_t> (
                             repository.claim_owner_lease (rid, 30s).result ().value ())
                             .token;
        mesh_node_descriptor_t descriptor;
        descriptor.mesh_name = "mesh";
        descriptor.rid = zlink::routing_id_t::from (rid);
        descriptor.lifecycle_generation = generation;
        descriptor.descriptor_revision = 1;
        descriptor.endpoint = "tcp://127.0.0.1:7001";
        descriptor.owner_id = lease.owner_id;
        descriptor.lease_generation = lease.lease_generation;
        descriptor.object_role = object_role_t::server;
        descriptor.state = framework_runtime_state_t::serving;
        descriptor.capacity.actors.limit = 2;
        descriptor.capacity.spots.limit = 1;
        descriptor.capacity.spot_types = {
          {placement_object_kind_t::user_spot, "Game.Spot", {0, 0, 1}}};
        descriptor.object_capabilities = {{placement_object_kind_t::actor, "Game.Actor",
                                           maintenance_policy_kind_t::recreate, false, 0},
                                          {placement_object_kind_t::user_spot, "Game.Spot",
                                           maintenance_policy_kind_t::snapshot, true, 1}};
        EXPECT_EQ (repository.update_mesh_node (descriptor, location_write_intent_t::new_claim)
                     .result ()
                     .value ()
                     .status,
                   location_write_status_t::stored);
        return {descriptor.mesh_name, node_rid_t::from_string (rid), generation, lease};
    }

    void SetUp () override
    {
        ASSERT_TRUE (repository.ensure_store_format ({}).result ());
        source = host ("s", 3);
        target = host ("t", 4);
        object_reserve_request_t request;
        request.key = {placement_object_kind_t::actor, actor_id};
        request.intent.stable_type = "Game.Actor";
        request.target = source;
        request.capacity_bundle.actor_slots = 1;
        request.creating_payload = bytes ("creating");
        const auto reserved = repository.reserve (request).result ().value ();
        const auto *reservation = std::get_if<object_reserved_t> (&reserved);
        ASSERT_NE (reservation, nullptr);
        const auto committed =
          repository.commit ({request.key, reservation->fence, payload_for (source)})
            .result ()
            .value ();
        const auto *ready = std::get_if<object_committed_t> (&committed);
        ASSERT_NE (ready, nullptr);
        original = ready->ready;
        actor = {object_kind_t::actor,
                 actor_id,
                 original.object_generation,
                 original.authority_owner_generation,
                 "mesh",
                 "s"};
        const auto created =
          zlink::framework::test::begin_reserved_object (objects, actor, "Game.Actor", {});
        ASSERT_EQ (created.error, stateful_error_t::none);
        ASSERT_EQ (objects.commit_create (created.attempt), stateful_error_t::none);
    }

    std::vector<std::byte> payload_for (const object_creation_target_t &placement) const
    {
        return encode_actor_authority_payload (
          {.stable_type = "Game.Actor",
           .actor_id = actor_id,
           .current_spot_id = "entry",
           .current_spot_generation = placement.node_lifecycle_generation,
           .current_spot_kind = actor_authority_spot_kind_t::entry,
           .owner_id = placement.owner.owner_id,
           .owner_lease_generation = static_cast<std::uint64_t> (placement.owner.lease_generation),
           .mesh_name = placement.mesh_name,
           .node_rid = placement.node_rid,
           .node_generation = placement.node_lifecycle_generation});
    }

    authority_snapshot_t read ()
    {
        return std::get<authority_snapshot_t> (repository.read_authority (key).result ().value ());
    }

    eligible_relocation_unit_t::canonical_wire_context_t wire ()
    {
        return {.relocation = {1, 2},
                .target_attempt_generation = 1,
                .coordinator = {source.owner.owner_id,
                                static_cast<std::uint64_t> (source.owner.lease_generation),
                                {'s'},
                                3,
                                original.store_version},
                .target_node_routing_id = {'t'},
                .target_node_generation = 4,
                .application_version = 1,
                .prepare_target = [this] (const auto &, const auto &)
                  -> task_t<stateful_relocation_prepare_result_t> {
                    ++prepares;
                    co_return stateful_relocation_reason_t::none;
                },
                .send_state_chunk = [] (const auto &) -> task_t<bool> { co_return true; },
                .send_relocation_data = [] (const auto &, const auto &) -> task_t<bool> {
                    co_return true;
                },
                .send_cutover = [] (const auto &) -> task_t<bool> { co_return true; },
                .abort_target_before_cutover = [] { return true; }};
    }

    zlink::framework::runtime::protocol::relocation_prepare_t
    target_prepare (const eligible_relocation_unit_t::canonical_wire_context_t &context) const
    {
        return {.relocation = context.relocation,
                .target_attempt_generation = context.target_attempt_generation,
                .coordinator = context.coordinator,
                .target = {{'t'},
                           4,
                           target.owner.owner_id,
                           static_cast<std::uint64_t> (target.owner.lease_generation)},
                .source_node_routing_id = {'s'},
                .source_node_generation = 3,
                .application_version = context.application_version};
    }

    authority_publish_result_t
    publish (const zlink::framework::runtime::protocol::relocation_prepare_t &attempt,
             std::span<const store_put_t> accepted = {},
             public_authority_store_adapter_t *through = nullptr)
    {
        auto placed = actor;
        placed.node_id = "t";
        return (through ? *through : *authority)
          .publish (actor, placed, target.owner, target, "direct-test", 0, {},
                    original.store_version, attempt.relocation, source.owner, &attempt, {},
                    payload_for (target), accepted);
    }

    std::vector<store_put_t>
    accepted_rows (const zlink::framework::runtime::protocol::relocation_prepare_t &attempt,
                   std::size_t count)
    {
        std::vector<store_put_t> rows;
        for (std::size_t index = 0; index < count; ++index) {
            const auto id = static_cast<std::uint64_t> (index + 1);
            auto operation = authority_aggregate_codec::wire_uuid (0, id);
            std::erase (operation, '-');
            rows.push_back (relocation_completion::accepted (
              {authority_aggregate_codec::wire_uuid (attempt.relocation.high,
                                                     attempt.relocation.low),
               key.value,
               {source.owner.owner_id, static_cast<std::uint64_t> (source.owner.lease_generation),
                "73", 3},
               operation,
               id,
               target.owner}));
        }
        return rows;
    }

    void verify_full_commit_reply_batch (std::size_t count,
                                         bool oversized_values,
                                         authority_publish_status_t expected_status)
    {
        capture_until (false);
        auto context = wire ();
        const auto prepare = target_prepare (context);
        auto rows = accepted_rows (prepare, count);
        if (oversized_values)
            for (auto &item : rows)
                item.bytes.resize (location_store_limits::value_bytes);
        context.prepare_target =
          [&] (const auto &, const auto &) -> task_t<stateful_relocation_prepare_result_t> {
            EXPECT_TRUE (co_await authority->record_target_prepared (actor, prepare));
            co_return stateful_relocation_reason_t::none;
        };
        context.send_cutover = [&] (const auto &) -> task_t<bool> {
            EXPECT_EQ (publish (prepare, rows).status, expected_status);
            const bool published = expected_status == authority_publish_status_t::published;
            EXPECT_EQ (read ().owner.owner_id,
                       published ? target.owner.owner_id : source.owner.owner_id);
            EXPECT_EQ (stored_rows (prepare), published ? count : 0u);
            co_return true;
        };
        context.restore_deadline = {};
        const auto result =
          runtime.relocate (actor, "t", target.owner, 1024, {}, context).result ().value ();
        if (expected_status == authority_publish_status_t::published)
            EXPECT_EQ (result.terminal, relocation_terminal_t::completed);
    }

    // Leaves the durable Prepared record a foreign coordinator writes before cutover.
    void seed_prepared_relocation ()
    {
        const auto golden = golden_records ();
        const auto &cases = golden.at ("cases");
        const auto match = std::find_if (cases.begin (), cases.end (), [] (const auto &item) {
            return item.at ("name") == "relocation-only-prepared";
        });
        ASSERT_NE (match, cases.end ());
        auto aggregate = match->at ("aggregate");
        auto &record = aggregate.at ("relocation");
        record["relocationId"] = authority_aggregate_codec::wire_uuid (1, 2);
        record["source"] = {
          {"nodeRid", "73"},
          {"nodeGeneration", "3"},
          {"ownerId", source.owner.owner_id},
          {"ownerLeaseGeneration", std::to_string (source.owner.lease_generation)}};
        record["coordinator"] = record.at ("source");
        record["coordinator"]["expectedStoreVersion"] = original.store_version;
        record["sourceInventorySha256"] = aggregate_inventory::standalone_actor_digest (
          key, original.store_version, original.payload);
        record["target"] = {
          {"nodeRid", "74"},
          {"nodeGeneration", "4"},
          {"ownerId", target.owner.owner_id},
          {"ownerLeaseGeneration", std::to_string (target.owner.lease_generation)},
          {"attemptGeneration", "1"}};
        authority_put_t put{original.payload};
        put.replace_aggregate = authority_aggregate_codec::read (std::move (aggregate));
        const auto exchanged =
          repository.compare_exchange_authority (key, original.store_version, std::move (put))
            .result ()
            .value ();
        ASSERT_TRUE (std::holds_alternative<authority_stored_t> (exchanged));
    }

    std::size_t
    stored_rows (const zlink::framework::runtime::protocol::relocation_prepare_t &attempt)
    {
        const auto id =
          authority_aggregate_codec::wire_uuid (attempt.relocation.high, attempt.relocation.low);
        return count_rows (provider, relocation_completion::prefix (id),
                           [] (const auto &) { return true; });
    }

    void capture_until (bool fail)
    {
        objects.configure_relocation_state (
          [this, fail] (const auto &, const auto &,
                        std::stop_token) -> task_t<frozen_object_state_t> {
              ++captures;
              const auto snapshot = read ();
              EXPECT_NE (snapshot.store_version, original.store_version);
              EXPECT_EQ (snapshot.authority_owner_generation, original.authority_owner_generation);
              EXPECT_EQ (snapshot.owner.owner_id, source.owner.owner_id);
              if (snapshot.aggregate && snapshot.aggregate->relocation) {
                  const auto &record = snapshot.aggregate->encoded.at ("relocation");
                  EXPECT_EQ (record.at ("phase"), "preparing");
                  EXPECT_TRUE (record.at ("target").is_null ());
                  EXPECT_EQ (record.at ("coordinator").at ("expectedStoreVersion"),
                             original.store_version);
              } else {
                  ADD_FAILURE () << "Capture began without a durable Preparing record";
              }
              if (fail)
                  throw std::runtime_error ("scripted application capture failure");
              co_return frozen_object_state_t{};
          },
          [] (const auto &, const auto &, std::stop_token) -> task_t<bool> { co_return true; });
    }

    void expect_source_preserved ()
    {
        const auto snapshot = read ();
        EXPECT_EQ (snapshot.payload, original.payload);
        EXPECT_EQ (snapshot.authority_owner_generation, original.authority_owner_generation);
        EXPECT_EQ (snapshot.owner.owner_id, source.owner.owner_id);
        EXPECT_FALSE (snapshot.aggregate);
        EXPECT_EQ (objects.enqueue (actor, turn_domain_t::application, {2, {0x42}}),
                   stateful_error_t::none);
    }
};

class SpotWideAuthorityRelocation : public ActorAuthorityRelocation
{
  protected:
    const authority_key_t spot_key = spot_authority_key ("golden-spot");
    authority_snapshot_t spot_original;
    object_ref_t spot;
    zlink::framework::runtime::protocol::relocation_prepare_t prepare;

    void SetUp () override
    {
        ActorAuthorityRelocation::SetUp ();
        if (HasFatalFailure ())
            return;
        object_reserve_request_t request;
        request.key = {placement_object_kind_t::user_spot, "golden-spot"};
        request.intent.stable_type = "Game.Spot";
        request.target = source;
        request.creating_payload = zlink::framework::test::spot_authority_fixture (request, true);
        request.capacity_bundle = {
          0, 1, spot_type_capacity_delta_t{placement_object_kind_t::user_spot, "Game.Spot", 1}};
        const auto reserved = repository.reserve (request).result ().value ();
        const auto *reservation = std::get_if<object_reserved_t> (&reserved);
        ASSERT_NE (reservation, nullptr);
        const auto payload = encode_user_spot_authority_payload (
          {.state = user_spot_authority_state_t::ready,
           .stable_type = "Game.Spot",
           .spot_id = "golden-spot",
           .owner_id = source.owner.owner_id,
           .owner_lease_generation = static_cast<std::uint64_t> (source.owner.lease_generation),
           .mesh_name = source.mesh_name,
           .node_rid = source.node_rid,
           .node_generation = source.node_lifecycle_generation});
        const auto committed =
          repository.commit ({request.key, reservation->fence, payload}).result ().value ();
        const auto *ready = std::get_if<object_committed_t> (&committed);
        ASSERT_NE (ready, nullptr);
        spot_original = ready->ready;
        spot = {object_kind_t::user_spot,
                "golden-spot",
                spot_original.object_generation,
                spot_original.authority_owner_generation,
                "mesh",
                "s"};
        prepare = target_prepare (wire ());
        prepare.coordinator.expected_authority_store_version = spot_original.store_version;
        prepare.object = {zlink::framework::runtime::protocol::relocation_object_kind_t::user_spot,
                          "Game.Spot", spot.key, spot.object_generation,
                          spot.authority_owner_generation};

        const auto golden = golden_records ();
        const auto &cases = golden.at ("cases");
        const auto captured = std::find_if (cases.begin (), cases.end (), [] (const auto &item) {
            return item.at ("name") == "relocation-only-captured";
        });
        ASSERT_NE (captured, cases.end ());
        auto aggregate = captured->at ("aggregate");
        auto &record = aggregate.at ("relocation");
        record["relocationId"] = authority_aggregate_codec::wire_uuid (1, 2);
        record["source"] = {
          {"nodeRid", "73"},
          {"nodeGeneration", "3"},
          {"ownerId", source.owner.owner_id},
          {"ownerLeaseGeneration", std::to_string (source.owner.lease_generation)}};
        record["coordinator"] = record.at ("source");
        record["coordinator"]["expectedStoreVersion"] = spot_original.store_version;
        const auto target_spot_payload = encode_user_spot_authority_payload (
          {.state = user_spot_authority_state_t::ready,
           .stable_type = "Game.Spot",
           .spot_id = "golden-spot",
           .owner_id = target.owner.owner_id,
           .owner_lease_generation = static_cast<std::uint64_t> (target.owner.lease_generation),
           .mesh_name = target.mesh_name,
           .node_rid = target.node_rid,
           .node_generation = target.node_lifecycle_generation});
        const std::vector<aggregate_participant_t> participants{
          {key,
           original.store_version,
           authority_generation_transition_t::new_owner,
           payload_for (target),
           {}},
          {spot_key,
           spot_original.store_version,
           authority_generation_transition_t::new_owner,
           target_spot_payload,
           {}}};
        using json_t = nlohmann::json;
        json_t entries = json_t::array ();
        for (const auto &participant : participants)
            entries.push_back (
              {{"index", entries.size ()},
               {"authorityKey", participant.key.value},
               {"expectedStoreVersion", participant.expected_store_version},
               {"ownerTransition", "newOwner"},
               {"authorityPayloadSha256",
                zlink::framework::detail::encode_hex (sha256 (participant.authority_payload))},
               {"membershipMutationSha256", zlink::framework::detail::sha256_hex ("[]")}});
        const json_t page{{"level", 0},      {"index", 0},         {"startIndex", 0},
                          {"entryCount", 2}, {"entries", entries}, {"children", json_t::array ()}};
        const json_t reference{{"level", 0},
                               {"index", 0},
                               {"startIndex", 0},
                               {"entryCount", 2},
                               {"sha256", zlink::framework::detail::sha256_hex (page.dump ())}};
        json_t root{{"totalCount", 2}, {"topLevel", 0}, {"topPages", json_t::array ({reference})}};
        const auto digest = zlink::framework::detail::sha256_hex (root.dump ());
        root["digestSha256"] = digest;
        record["sourceInventorySha256"] = digest;
        const auto relocation_id =
          authority_aggregate_codec::wire_uuid (prepare.relocation.high, prepare.relocation.low);
        const auto prefix = "zlink:v11:aggregate-inventory:"
                            + aggregate_inventory::key_suffix (
                              relocation_id, aggregate_inventory::sealed_inventory_generation);
        store_write_request_t seal;
        seal.mutations.push_back (store_put_t{{prefix + ":root"}, bytes (root.dump ()), {}});
        seal.mutations.push_back (store_put_t{{prefix + ":page:0:0"}, bytes (page.dump ()), {}});
        for (std::size_t index = 0; index < participants.size (); ++index) {
            const auto key_prefix = prefix + ":participant:" + std::to_string (index);
            seal.mutations.push_back (store_put_t{
              {key_prefix + ":authorityPayload"}, participants[index].authority_payload, {}});
            seal.mutations.push_back (
              store_put_t{{key_prefix + ":membershipMutation"}, bytes ("[]"), {}});
        }
        ASSERT_TRUE (std::holds_alternative<store_write_applied_t> (
          provider.write (std::move (seal)).result ().value ()));
        authority_put_t put{spot_original.payload};
        put.replace_aggregate = authority_aggregate_codec::read (std::move (aggregate));
        ASSERT_TRUE (std::holds_alternative<authority_stored_t> (
          repository
            .compare_exchange_authority (spot_key, spot_original.store_version, std::move (put))
            .result ()
            .value ()));
        ASSERT_FALSE (read ().aggregate);
    }

    aggregate_publish_result_t prepare_aggregate (std::span<const store_put_t> replies = {})
    {
        public_aggregate_authority_adapter_t adapter (repository);
        return adapter.prepare ({actor, spot}, "t", target.owner, "direct:1:2:1", 0, {},
                                relocation_authority_fence_t::from_prepare (spot, prepare),
                                replies);
    }

    // Commits with `count` accepted rows while another writer moves the aggregate
    // row once, so the first commit batch is rejected and the retry applies.
    void commit_with_reply_rows (std::size_t count)
    {
        ASSERT_TRUE (authority->record_target_prepared (spot, prepare).result ().value ());
        const auto rows = accepted_rows (prepare, count);
        const auto result = prepare_aggregate (rows);
        ASSERT_EQ (result.status, aggregate_publish_status_t::prepared);
        EXPECT_EQ (stored_rows (prepare), 0u);
        observed_commit_store_t observed (provider);
        observed.expect_reply_rows (rows);
        observed.conflict_next_commit = true;
        provider_location_repository_t committing (observed);
        public_aggregate_authority_adapter_t adapter (committing);
        EXPECT_EQ (adapter.commit (result.fence).status, aggregate_publish_status_t::committed);
        EXPECT_EQ (observed.rejected_commits, 1u);
        EXPECT_EQ (observed.commit_reply_rows,
                   (std::vector<std::set<std::string>>{observed.expected_reply_keys,
                                                       observed.expected_reply_keys}));
        EXPECT_EQ (observed.rows_after_rejection, 0u);
        EXPECT_EQ (stored_rows (prepare), count);
        EXPECT_EQ (read ().owner.owner_id, target.owner.owner_id);
    }
};

TEST_F (SpotWideAuthorityRelocation, CancellationRemovesSealedProviderInventory)
{
    const auto id =
      authority_aggregate_codec::wire_uuid (prepare.relocation.high, prepare.relocation.low);
    const auto prefix =
      "zlink:v11:aggregate-inventory:"
      + aggregate_inventory::key_suffix (id, aggregate_inventory::sealed_inventory_generation)
      + ":";
    const auto matches = [] (const auto &) { return true; };
    ASSERT_EQ (count_rows (provider, prefix, matches), 6u);

    ASSERT_TRUE (
      authority->cancel_source_capture (relocation_authority_fence_t::from_prepare (spot, prepare))
        .result ()
        .value ());

    EXPECT_EQ (count_rows (provider, prefix, matches), 0u);
    const auto snapshot =
      std::get<authority_snapshot_t> (repository.read_authority (spot_key).result ().value ());
    EXPECT_FALSE (snapshot.aggregate);
    EXPECT_EQ (snapshot.owner.owner_id, spot_original.owner.owner_id);
    EXPECT_EQ (snapshot.authority_owner_generation, spot_original.authority_owner_generation);
}

TEST_F (SpotWideAuthorityRelocation, FailedPreparingWriteCancellationRemovesInventory)
{
    const auto current =
      std::get<authority_snapshot_t> (repository.read_authority (spot_key).result ().value ());
    authority_put_t clear_progress{current.payload};
    clear_progress.replace_aggregate = std::shared_ptr<const authority_aggregate_t>{};
    ASSERT_TRUE (std::holds_alternative<authority_stored_t> (
      repository
        .compare_exchange_authority (spot_key, current.store_version, std::move (clear_progress))
        .result ()
        .value ()));
    prepare.coordinator.expected_authority_store_version =
      std::get<authority_snapshot_t> (repository.read_authority (spot_key).result ().value ())
        .store_version;
    fail_preparing_authority_store_t failing_store (provider);
    provider_location_repository_t failing_repository (failing_store);
    auto failing_authority =
      std::make_shared<public_authority_store_adapter_t> (failing_repository);
    const std::vector<object_ref_t> participants{actor, spot};
    const auto fence = relocation_authority_fence_t::from_prepare (spot, prepare);
    const auto preparing =
      failing_authority->begin_source_capture (participants, fence, 1).result ().value ();
    ASSERT_FALSE (preparing);

    const auto id =
      authority_aggregate_codec::wire_uuid (prepare.relocation.high, prepare.relocation.low);
    const auto prefix =
      "zlink:v11:aggregate-inventory:"
      + aggregate_inventory::key_suffix (id, aggregate_inventory::sealed_inventory_generation)
      + ":";
    EXPECT_GT (count_rows (provider, prefix, [] (const auto &) { return true; }), 0u);

    ASSERT_TRUE (failing_authority->cancel_source_capture (fence).result ().value ());
    EXPECT_EQ (count_rows (provider, prefix, [] (const auto &) { return true; }), 0u);
}

TEST_F (SpotWideAuthorityRelocation, AcceptsForeignRepresentativeCaptureWithSteadyMember)
{
    ASSERT_TRUE (authority->record_target_prepared (spot, prepare).result ().value ());
    const auto result = prepare_aggregate ();
    ASSERT_EQ (result.status, aggregate_publish_status_t::prepared);
    public_aggregate_authority_adapter_t adapter (repository);
    EXPECT_EQ (adapter.commit (result.fence).status, aggregate_publish_status_t::committed);
    EXPECT_EQ (read ().owner.owner_id, target.owner.owner_id);
    EXPECT_NE (read ().store_version, original.store_version);
}

TEST_F (SpotWideAuthorityRelocation,
        RetriedCommitAfterNormalizedTargetCleanupAdoptsTargetWithoutRollback)
{
    std::atomic_size_t committed_cleanup_calls{0};
    public_authority_store_adapter_t cleanup_authority (
      repository, {},
      [&] (aggregate_fence_t fence, location_owner_token_t, std::string) -> task_t<void> {
          ++committed_cleanup_calls;
          (void) co_await repository.delete_relocation_inventory (fence);
      });
    ASSERT_TRUE (cleanup_authority.record_target_prepared (spot, prepare).result ().value ());
    const auto result = prepare_aggregate ();
    ASSERT_EQ (result.status, aggregate_publish_status_t::prepared);
    public_aggregate_authority_adapter_t adapter (repository);
    const auto committed = adapter.commit (result.fence);
    ASSERT_EQ (committed.status, aggregate_publish_status_t::committed);

    const auto committed_spot = std::get<authority_snapshot_t> (
      repository.read_authority (spot_authority_key (spot.key)).result ().value ());
    auto target_spot = spot;
    target_spot.node_id = "t";
    target_spot.authority_owner_generation = committed_spot.authority_owner_generation;

    // First finish_relocation clears relocation and invokes _committed_cleanup to retire inventory.
    ASSERT_TRUE (cleanup_authority.finish_relocation (target_spot, prepare));
    EXPECT_EQ (committed_cleanup_calls.load (), 1u);

    // Calling finish_relocation again on an already-normalized authority still invokes _committed_cleanup.
    ASSERT_TRUE (cleanup_authority.finish_relocation (target_spot, prepare));
    EXPECT_EQ (committed_cleanup_calls.load (), 2u);

    // Retried commit fails/conflicts because target already cleaned up inventory + aggregate.
    EXPECT_NE (adapter.commit (result.fence).status, aggregate_publish_status_t::committed);
    EXPECT_EQ (repository.commit_aggregate (result.fence.durable_fence).result ().value (),
               aggregate_commit_result_t::stale);

    // Caller reads authority for every participant and adopts normalized target without rollback.
    const auto observed_spot = cleanup_authority.read (spot.kind, spot.key);
    ASSERT_TRUE (observed_spot.has_value ());
    EXPECT_TRUE (observed_spot->committed_relocation_id.empty ());
    EXPECT_EQ (observed_spot->target_owner.owner_id, target.owner.owner_id);
    EXPECT_TRUE (authority_relocation_payload_codec_t::matches_restore_identity (
      *observed_spot, spot, target_spot, target.node_lifecycle_generation, target.owner,
      "direct:1:2:1", 0u));

    const auto committed_actor = read ();
    auto target_actor = actor;
    target_actor.node_id = "t";
    target_actor.authority_owner_generation = committed_actor.authority_owner_generation;
    const auto observed_actor = cleanup_authority.read (actor.kind, actor.key);
    ASSERT_TRUE (observed_actor.has_value ());
    EXPECT_TRUE (observed_actor->committed_relocation_id.empty ());
    EXPECT_EQ (observed_actor->target_owner.owner_id, target.owner.owner_id);
    EXPECT_TRUE (authority_relocation_payload_codec_t::matches_restore_identity (
      *observed_actor, actor, target_actor, target.node_lifecycle_generation, target.owner,
      "direct:1:2:1", 0u));
}

TEST_F (SpotWideAuthorityRelocation,
        FinishRelocationClearsActorAggregateRowAfterSuspendedNormalizationCas)
{
    hold_authority_normalization_store_t holding_store (provider);
    provider_location_repository_t holding_repository (holding_store);
    std::atomic_size_t committed_cleanup_calls{0};
    aggregate_fence_t observed_fence{};
    public_authority_store_adapter_t cleanup_authority (
      holding_repository, {},
      [&] (aggregate_fence_t fence, location_owner_token_t, std::string) -> task_t<void> {
          observed_fence = fence;
          ++committed_cleanup_calls;
          (void) co_await holding_repository.delete_relocation_inventory (fence);
      });
    ASSERT_TRUE (cleanup_authority.record_target_prepared (spot, prepare).result ().value ());
    const auto prepared = prepare_aggregate ();
    ASSERT_EQ (prepared.status, aggregate_publish_status_t::prepared);
    public_aggregate_authority_adapter_t adapter (repository);
    const auto committed = adapter.commit (prepared.fence);
    ASSERT_EQ (committed.status, aggregate_publish_status_t::committed);
    const auto read_raw_actor_row = [&] {
        static constexpr std::string_view key_prefix{"authority\0actor\0",
                                                     sizeof ("authority\0actor\0") - 1};
        const auto row =
          provider.read (store_key_t{std::string (key_prefix) + actor_id}).result ().value ();
        const auto &found = std::get<store_found_t> (row);
        return nlohmann::json::parse (found.value.bytes.begin (), found.value.bytes.end ());
    };
    const auto before_row = read_raw_actor_row ();
    ASSERT_TRUE (before_row.contains ("aggregate") && !before_row.at ("aggregate").is_null ())
      << before_row.dump ();

    const auto committed_spot = std::get<authority_snapshot_t> (
      repository.read_authority (spot_authority_key (spot.key)).result ().value ());
    auto target_spot = spot;
    target_spot.node_id = "t";
    target_spot.authority_owner_generation = committed_spot.authority_owner_generation;

    std::atomic_bool finished{false};
    std::thread worker (
      [&] { finished.store (cleanup_authority.finish_relocation (target_spot, prepare)); });
    const bool held = holding_store.wait_until_held ();
    holding_store.release_hold ();
    worker.join ();

    ASSERT_TRUE (held);
    ASSERT_TRUE (finished.load ());
    EXPECT_EQ (committed_cleanup_calls.load (), 1u);
    EXPECT_EQ (observed_fence.aggregate_id.value, prepared.fence.durable_fence.aggregate_id.value);
    const auto after_row = read_raw_actor_row ();
    EXPECT_TRUE (!after_row.contains ("aggregate") || after_row.at ("aggregate").is_null ())
      << after_row.dump ();

    const auto id =
      authority_aggregate_codec::wire_uuid (prepare.relocation.high, prepare.relocation.low);
    const auto prefix =
      "zlink:v11:aggregate-inventory:"
      + aggregate_inventory::key_suffix (id, aggregate_inventory::sealed_inventory_generation)
      + ":";
    EXPECT_EQ (count_rows (provider, prefix, [] (const auto &) { return true; }), 0u);
}

TEST_F (SpotWideAuthorityRelocation, AggregateCommitWritesNoReplyRowsForNoCapturedRequests)
{
    commit_with_reply_rows (0);
}

TEST_F (SpotWideAuthorityRelocation, AggregateCommitWritesOneReplyRowInItsBatch)
{
    commit_with_reply_rows (1);
}

TEST_F (SpotWideAuthorityRelocation, AggregateCommitWritesAllReplyRowsInItsBatch)
{
    commit_with_reply_rows (5);
}

TEST_F (SpotWideAuthorityRelocation, RejectsMemberWithOnlyStoreVersionChanged)
{
    ASSERT_TRUE (authority->record_target_prepared (spot, prepare).result ().value ());
    const auto changed =
      repository
        .compare_exchange_authority (key, original.store_version, authority_put_t{original.payload})
        .result ()
        .value ();
    const auto *updated = std::get_if<authority_stored_t> (&changed);
    ASSERT_NE (updated, nullptr);
    ASSERT_NE (updated->snapshot.store_version, original.store_version);
    ASSERT_EQ (updated->snapshot.payload, original.payload);
    ASSERT_EQ (updated->snapshot.authority_owner_generation, original.authority_owner_generation);
    EXPECT_EQ (prepare_aggregate ().status, aggregate_publish_status_t::conflict);
}

TEST_F (SpotWideAuthorityRelocation, ProviderWritesCanonicalInventoryAndAuthorityMarkers)
{
    ASSERT_TRUE (authority->record_target_prepared (spot, prepare).result ().value ());
    const auto result = prepare_aggregate ();
    ASSERT_EQ (result.status, aggregate_publish_status_t::prepared);
    const auto lock_rows = provider.scan ({"zlink:v11:aggregate-lock:", {}, 10}).result ().value ();
    EXPECT_TRUE (std::get<store_scan_page_t> (lock_rows).items.empty ());
    const auto row =
      provider.read ({std::string{"authority\0actor\0", 16} + actor_id}).result ().value ();
    const auto *found = std::get_if<store_found_t> (&row);
    ASSERT_NE (found, nullptr);
    const auto encoded = nlohmann::json::parse (found->value.bytes);
    EXPECT_TRUE (encoded.contains ("aggregate"));
    EXPECT_EQ (encoded.value ("visibleStoreVersion", ""), original.store_version);
    const auto id = zlink::framework::detail::encode_uuid (
      std::bit_cast<std::array<std::uint8_t, 16>> (result.fence.durable_fence.aggregate_id.value));
    const auto generation = std::to_string (result.fence.durable_fence.aggregate_generation);
    const auto suffix = id + ":" + generation;
    const auto root =
      provider.read ({"zlink:v11:aggregate-inventory:" + suffix + ":root"}).result ().value ();
    const auto *root_row = std::get_if<store_found_t> (&root);
    ASSERT_NE (root_row, nullptr);
    const auto digest = nlohmann::json::parse (root_row->value.bytes).at ("digestSha256");
    const auto aggregate = provider.read ({"zlink:v11:aggregate:" + suffix}).result ().value ();
    const auto *aggregate_row = std::get_if<store_found_t> (&aggregate);
    ASSERT_NE (aggregate_row, nullptr);
    const nlohmann::json expected{
      {"aggregateId", id},
      {"aggregateGeneration", generation},
      {"state", "prepared"},
      {"participantCount", 2},
      {"inventoryDigestSha256", digest},
      {"targetDescriptor", {{"meshName", target.mesh_name}, {"routingIdHex", "74"}}},
      {"targetDescriptorLifecycleGeneration", std::to_string (target.node_lifecycle_generation)},
      {"targetOwner",
       {{"ownerId", target.owner.owner_id},
        {"ownerLeaseGeneration", std::to_string (target.owner.lease_generation)}}},
      {"capacity",
       {{"actors", 1},
        {"spots", 1},
        {"spotType", {{"objectKind", "userSpot"}, {"stableType", "Game.Spot"}, {"count", 1}}}}}};
    EXPECT_EQ (aggregate_row->value.bytes, bytes (expected.dump ()));
    const auto &marker = encoded.at ("aggregate");
    EXPECT_EQ (marker.at ("aggregateId"), id);
    EXPECT_EQ (marker.at ("aggregateGeneration"), generation);
    EXPECT_EQ (marker.at ("expectedStoreVersion"), original.store_version);
}

TEST_F (ActorAuthorityRelocation, CaptureFailurePreservesPreparingOwner)
{
    ASSERT_EQ (objects.enqueue (actor, turn_domain_t::application, {1, {0x41}}),
               stateful_error_t::none);
    capture_until (true);
    const auto result =
      runtime.relocate (actor, "t", target.owner, 1024, {}, wire ()).result ().value ();
    EXPECT_EQ (result.terminal, relocation_terminal_t::blocked);
    EXPECT_EQ (captures, 1u);
    EXPECT_EQ (prepares, 0u);
    expect_source_preserved ();
    const auto [claimed, pending] = objects.try_claim (actor, turn_domain_t::application);
    ASSERT_EQ (claimed, stateful_error_t::none);
    ASSERT_TRUE (pending);
    EXPECT_EQ (pending->sequence, 1u);
    EXPECT_EQ (objects.complete_claim (actor, turn_domain_t::application), stateful_error_t::none);
}

TEST_F (ActorAuthorityRelocation, PreparingConflictStopsCapture)
{
    capture_until (true);
    auto stale = wire ();
    stale.coordinator.expected_authority_store_version = "stale-version";
    const auto result =
      runtime.relocate (actor, "t", target.owner, 1024, {}, stale).result ().value ();
    EXPECT_EQ (result.terminal, relocation_terminal_t::store_failed);
    EXPECT_EQ (captures, 0u);
    EXPECT_EQ (prepares, 0u);
    EXPECT_EQ (read ().store_version, original.store_version);
    expect_source_preserved ();
}

TEST_F (ActorAuthorityRelocation, CapturedUsesVersionReturnedByPreparing)
{
    objects.configure_relocation_state (
      [this] (const auto &, const auto &, std::stop_token) -> task_t<frozen_object_state_t> {
          ++captures;
          const auto preparing = read ();
          EXPECT_TRUE (preparing.aggregate && preparing.aggregate->relocation);
          const auto intervening = co_await repository.compare_exchange_authority (
            key, preparing.store_version, authority_put_t{preparing.payload});
          EXPECT_TRUE (std::holds_alternative<authority_stored_t> (intervening));
          co_return frozen_object_state_t{};
      },
      [] (const auto &, const auto &, std::stop_token) -> task_t<bool> { co_return true; });
    const auto result =
      runtime.relocate (actor, "t", target.owner, 1024, {}, wire ()).result ().value ();
    EXPECT_EQ (result.terminal, relocation_terminal_t::store_failed);
    EXPECT_EQ (captures, 1u);
    EXPECT_EQ (prepares, 0u);
    expect_source_preserved ();
}

TEST_F (ActorAuthorityRelocation, PreparedTargetFenceControlsCommit)
{
    capture_until (false);
    auto context = wire ();
    const auto prepare = target_prepare (context);
    context.prepare_target = [&] (const auto &,
                                  const auto &) -> task_t<stateful_relocation_prepare_result_t> {
        ++prepares;
        const auto captured = read ();
        if (!captured.aggregate || !captured.aggregate->relocation) {
            ADD_FAILURE () << "PREPARE began without a durable Captured record";
            co_return stateful_relocation_reason_t::restore_failed;
        }
        nlohmann::json expected = captured.aggregate->encoded.at ("relocation");
        EXPECT_EQ (expected.at ("phase"), "captured");
        EXPECT_TRUE (expected.at ("target").is_null ());
        if (!co_await authority->record_target_prepared (actor, prepare)) {
            ADD_FAILURE () << "Target could not write Prepared";
            co_return stateful_relocation_reason_t::restore_failed;
        }
        const auto prepared = read ();
        if (!prepared.aggregate || !prepared.aggregate->relocation) {
            ADD_FAILURE () << "Target readiness returned without a durable Prepared record";
            co_return stateful_relocation_reason_t::restore_failed;
        }
        expected["phase"] = "prepared";
        expected["target"] = {
          {"nodeRid", "74"},
          {"nodeGeneration", "4"},
          {"ownerId", target.owner.owner_id},
          {"ownerLeaseGeneration", std::to_string (target.owner.lease_generation)},
          {"attemptGeneration", "1"}};
        const nlohmann::json actual = prepared.aggregate->encoded.at ("relocation");
        EXPECT_EQ (actual, expected);
        EXPECT_EQ (prepared.owner.owner_id, source.owner.owner_id);
        EXPECT_EQ (prepared.authority_owner_generation, original.authority_owner_generation);
        EXPECT_EQ (prepared.payload, original.payload);
        EXPECT_NE (prepared.store_version, captured.store_version);
        const auto repeated = co_await authority->record_target_prepared (actor, prepare);
        EXPECT_TRUE (repeated);
        EXPECT_EQ (read ().store_version, prepared.store_version);
        co_return stateful_relocation_reason_t::none;
    };
    context.send_cutover = [&] (const auto &) -> task_t<bool> {
        auto stale_attempt = prepare;
        ++stale_attempt.target_attempt_generation;
        EXPECT_EQ (publish (stale_attempt).status, authority_publish_status_t::conflict);
        stale_attempt = prepare;
        ++stale_attempt.target.target_node_generation;
        EXPECT_EQ (publish (stale_attempt).status, authority_publish_status_t::conflict);
        EXPECT_EQ (publish (prepare).status, authority_publish_status_t::published);
        co_return true;
    };
    context.restore_deadline = std::chrono::steady_clock::time_point{};
    const auto result =
      runtime.relocate (actor, "t", target.owner, 1024, {}, context).result ().value ();
    EXPECT_EQ (result.terminal, relocation_terminal_t::completed);
    EXPECT_EQ (captures, 1u);
    EXPECT_EQ (prepares, 1u);
    const auto committed = read ();
    ASSERT_TRUE (committed.aggregate && committed.aggregate->relocation);
    EXPECT_EQ (committed.aggregate->relocation->phase, "committed");
    const auto &relocation = committed.aggregate->encoded.at ("relocation");
    EXPECT_FALSE (relocation.contains ("completion"));
    EXPECT_EQ (stored_rows (prepare), 0u);
    EXPECT_EQ (committed.owner.owner_id, target.owner.owner_id);
    EXPECT_EQ (committed.object_generation, original.object_generation);
    EXPECT_GT (committed.authority_owner_generation, original.authority_owner_generation);
}

TEST_F (ActorAuthorityRelocation, CapturedSourceRejectsReplacementWithoutPreparedAttempt)
{
    capture_until (false);
    auto context = wire ();
    const auto first = target_prepare (context);
    auto next = first;
    ++next.target_attempt_generation;
    context.prepare_target = [&] (const auto &,
                                  const auto &) -> task_t<stateful_relocation_prepare_result_t> {
        ++prepares;
        const auto captured = read ();
        EXPECT_TRUE (captured.aggregate && captured.aggregate->relocation);
        if (captured.aggregate && captured.aggregate->relocation)
            EXPECT_EQ (captured.aggregate->relocation->phase, "captured");
        const auto initial =
          co_await runtime::await_result (authority->verify_target_restore_source (actor, first));
        EXPECT_TRUE (initial);
        const auto replacement =
          co_await runtime::await_result (authority->verify_target_restore_source (actor, next));
        EXPECT_FALSE (replacement);
        if (!replacement)
            EXPECT_EQ (replacement.error ()->kind (), framework_error_kind_t::data_lost);
        const auto written = co_await authority->record_target_prepared (actor, next);
        EXPECT_FALSE (written);
        EXPECT_EQ (read ().store_version, captured.store_version);
        co_return stateful_relocation_reason_t::restore_failed;
    };
    const auto result =
      runtime.relocate (actor, "t", target.owner, 1024, {}, context).result ().value ();
    EXPECT_EQ (result.terminal, relocation_terminal_t::blocked);
    EXPECT_EQ (prepares, 1u);
    expect_source_preserved ();
}

TEST_F (ActorAuthorityRelocation, SteadySourceCannotRecordPrepared)
{
    const auto before = read ();
    ASSERT_FALSE (before.aggregate);
    const auto written =
      authority->record_target_prepared (actor, target_prepare (wire ())).result ().value ();
    EXPECT_FALSE (written);
    const auto after = read ();
    EXPECT_EQ (after.store_version, before.store_version);
    EXPECT_EQ (after.payload, before.payload);
    EXPECT_FALSE (after.aggregate);
}

TEST_F (ActorAuthorityRelocation, FailedReadyPreservesPreparedSource)
{
    capture_until (false);
    auto context = wire ();
    const auto prepare = target_prepare (context);
    context.prepare_target = [&] (const auto &,
                                  const auto &) -> task_t<stateful_relocation_prepare_result_t> {
        ++prepares;
        const auto written = co_await authority->record_target_prepared (actor, prepare);
        EXPECT_TRUE (written);
        co_return stateful_relocation_reason_t::restore_failed;
    };
    const auto result =
      runtime.relocate (actor, "t", target.owner, 1024, {}, context).result ().value ();
    EXPECT_EQ (result.terminal, relocation_terminal_t::blocked);
    EXPECT_EQ (captures, 1u);
    EXPECT_EQ (prepares, 1u);
    expect_source_preserved ();
}

TEST_F (ActorAuthorityRelocation, ForeignPreparedTargetCanCommit)
{
    seed_prepared_relocation ();
    if (HasFatalFailure ())
        return;
    auto context = wire ();
    context.application_version = 42;
    const auto prepare = target_prepare (context);
    const auto rows = accepted_rows (prepare, 1);
    EXPECT_EQ (publish (prepare, rows).status, authority_publish_status_t::published);
    const auto committed = read ();
    ASSERT_TRUE (committed.aggregate && committed.aggregate->relocation);
    EXPECT_EQ (stored_rows (prepare), 1u);
    const auto before_release =
      std::get<store_found_t> (provider.read (rows.front ().key).result ().value ());
    const auto &encoded = before_release.value.bytes;
    const auto value = nlohmann::json::parse (
      std::string_view{reinterpret_cast<const char *> (encoded.data ()), encoded.size ()});
    EXPECT_EQ (value.at ("state"), "accepted");
    EXPECT_EQ (value.at ("writer").at ("ownerId"), target.owner.owner_id);
    EXPECT_FALSE (value.contains ("reply"));
    auto placed = actor;
    placed.node_id = "t";
    placed.authority_owner_generation = committed.authority_owner_generation;
    EXPECT_TRUE (authority->finish_relocation (placed, prepare));
    EXPECT_FALSE (read ().aggregate);
    EXPECT_EQ (stored_rows (prepare), 1u);
}

TEST_F (ActorAuthorityRelocation, FullCommitBatchRejectsBeforeOwnershipMoves)
{
    verify_full_commit_reply_batch (location_store_limits::write_keys, false,
                                    authority_publish_status_t::reply_batch_rejected);
}

TEST_F (ActorAuthorityRelocation, FullCommitBatchRejectsOversizedRepliesBeforeOwnershipMoves)
{
    verify_full_commit_reply_batch (4, true, authority_publish_status_t::reply_batch_rejected);
}

TEST_F (ActorAuthorityRelocation, FullCommitBatchPublishesWithinLimits)
{
    verify_full_commit_reply_batch (3, false, authority_publish_status_t::published);
}


struct retarget_observation_t
{
    authority_publish_status_t status = authority_publish_status_t::conflict;
    unsigned commit_writes = 0;
    std::size_t commit_keys = 0;
    std::size_t reply_rows_in_commit = 0;
    std::set<std::string> expected_reply_keys;
    std::set<std::string> reply_keys_in_commit;
    std::size_t rows = 0;
    std::size_t aborted_aggregates = 0;
    std::string projected_phase;
    std::string owner_id;
    std::string seeded_owner_id;
    std::string store_version;
    std::string seeded_store_version;
};

// A fresh store per trial: a rejected attempt leaves its aborted aggregate behind.
class RetargetTrial final : public ActorAuthorityRelocation
{
  public:
    void TestBody () override {}

    void run (std::size_t count, retarget_observation_t &seen)
    {
        SetUp ();
        if (HasFatalFailure ())
            return;
        seed_prepared_relocation ();
        if (HasFatalFailure ())
            return;
        seen.seeded_owner_id = read ().owner.owner_id;
        seen.seeded_store_version = read ().store_version;
        observed_commit_store_t observed (provider);
        provider_location_repository_t through (observed);
        public_authority_store_adapter_t adapter (through);
        auto context = wire ();
        context.application_version = 42;
        const auto prepare = target_prepare (context);
        const auto rows = accepted_rows (prepare, count);
        observed.expect_reply_rows (rows);
        seen.status = publish (prepare, rows, &adapter).status;
        seen.expected_reply_keys = observed.expected_reply_keys;
        seen.commit_writes = observed.commit_reply_rows.size ();
        if (!observed.commit_reply_rows.empty ()) {
            seen.reply_keys_in_commit = observed.commit_reply_rows.back ();
            seen.reply_rows_in_commit = seen.reply_keys_in_commit.size ();
        }
        seen.commit_keys = observed.commit_keys;
        seen.rows = stored_rows (prepare);
        const auto snapshot = read ();
        seen.owner_id = snapshot.owner.owner_id;
        seen.store_version = snapshot.store_version;
        if (snapshot.aggregate && snapshot.aggregate->relocation)
            seen.projected_phase = snapshot.aggregate->relocation->phase;
        seen.aborted_aggregates = count_rows (
          provider, provider_location_repository_test_access_t::key_aggregate ("").value,
          [] (const auto &item) {
              return nlohmann::json::parse (item.value.bytes).at ("state") == "aborted";
          });
    }
};

TEST (RetargetReplyBatchLimit, OverLimitCommitAbortsBeforeOwnershipMoves)
{
    constexpr std::size_t probe_replies = 1;
    retarget_observation_t probe;
    RetargetTrial{}.run (probe_replies, probe);
    ASSERT_EQ (probe.status, authority_publish_status_t::published);
    ASSERT_EQ (probe.commit_writes, 1u);
    EXPECT_EQ (probe.reply_rows_in_commit, probe_replies);
    EXPECT_EQ (probe.reply_keys_in_commit, probe.expected_reply_keys);
    EXPECT_EQ (probe.projected_phase, "committed");
    ASSERT_GT (probe.commit_keys, probe_replies);
    const auto other_keys = probe.commit_keys - probe_replies;
    const auto largest = location_store_limits::write_keys - other_keys;

    retarget_observation_t fits;
    RetargetTrial{}.run (largest, fits);
    EXPECT_EQ (fits.status, authority_publish_status_t::published);
    EXPECT_EQ (fits.commit_writes, 1u);
    EXPECT_EQ (fits.reply_rows_in_commit, largest);
    EXPECT_EQ (fits.reply_keys_in_commit, fits.expected_reply_keys);
    EXPECT_EQ (fits.projected_phase, "committed");
    EXPECT_EQ (fits.commit_keys, location_store_limits::write_keys);
    EXPECT_EQ (fits.rows, largest);
    EXPECT_EQ (fits.aborted_aggregates, 0u);

    retarget_observation_t over;
    RetargetTrial{}.run (largest + 1, over);
    EXPECT_EQ (over.status, authority_publish_status_t::reply_batch_rejected);
    EXPECT_EQ (over.commit_writes, 0u);
    EXPECT_EQ (over.rows, 0u);
    // The aggregate was reserved before the batch size was known, then aborted.
    EXPECT_EQ (over.aborted_aggregates, 1u);
    EXPECT_EQ (over.owner_id, over.seeded_owner_id);
    EXPECT_EQ (over.store_version, over.seeded_store_version);
}

TEST (AuthorityAggregateRelocation, CommitResolvesPreparedToTheSharedCommittedRecord)
{
    const auto golden = golden_records ();
    const auto find = [&] (std::string_view name) {
        const auto &cases = golden.at ("cases");
        const auto match = std::find_if (cases.begin (), cases.end (), [&] (const auto &item) {
            return item.at ("name").template get<std::string> () == name;
        });
        EXPECT_NE (match, cases.end ()) << name;
        return match->at ("aggregate");
    };
    const auto resolved = authority_aggregate_codec::commit_aggregate_authority (
      authority_aggregate_codec::read (find ("relocation-only-prepared")));
    ASSERT_TRUE (resolved && resolved->relocation);
    EXPECT_EQ (resolved->relocation->phase, "committed");
    // The committed relocation record other languages read back from the fixture.
    EXPECT_EQ (resolved->encoded.at ("relocation").dump (),
               find ("marker-and-committed").at ("relocation").dump ());
    EXPECT_FALSE (resolved->encoded.at ("relocation").contains ("completion"));
    EXPECT_EQ (authority_aggregate_codec::commit_aggregate_authority (
                 authority_aggregate_codec::read (find ("relocation-only-captured"))),
               nullptr);
}

TEST_F (ActorAuthorityRelocation, ForeignPreparedTargetInventoryDigest)
{
    const auto golden = golden_records ();
    const auto &cases = golden.at ("cases");
    const auto match = std::find_if (cases.begin (), cases.end (), [] (const auto &item) {
        return item.at ("name") == "relocation-only-prepared";
    });
    ASSERT_NE (match, cases.end ());
    auto aggregate = match->at ("aggregate");
    auto &record = aggregate.at ("relocation");
    record["relocationId"] = authority_aggregate_codec::wire_uuid (1, 2);
    record["source"] = {{"nodeRid", "73"},
                        {"nodeGeneration", "3"},
                        {"ownerId", source.owner.owner_id},
                        {"ownerLeaseGeneration", std::to_string (source.owner.lease_generation)}};
    record["coordinator"] = record.at ("source");
    record["coordinator"]["expectedStoreVersion"] = original.store_version;
    record["target"] = {{"nodeRid", "74"},
                        {"nodeGeneration", "4"},
                        {"ownerId", target.owner.owner_id},
                        {"ownerLeaseGeneration", std::to_string (target.owner.lease_generation)},
                        {"attemptGeneration", "1"}};
    auto context = wire ();
    context.application_version = 42;
    const auto prepare = target_prepare (context);
    for (const bool use_source_payload : {false, true}) {
        SCOPED_TRACE (use_source_payload);
        record["sourceInventorySha256"] = aggregate_inventory::standalone_actor_digest (
          key, original.store_version,
          use_source_payload ? original.payload : payload_for (target));
        authority_put_t put{original.payload};
        put.replace_aggregate = authority_aggregate_codec::read (aggregate);
        const auto exchanged =
          repository.compare_exchange_authority (key, read ().store_version, std::move (put))
            .result ()
            .value ();
        ASSERT_TRUE (std::holds_alternative<authority_stored_t> (exchanged));
        EXPECT_EQ (publish (prepare).status, use_source_payload
                                               ? authority_publish_status_t::published
                                               : authority_publish_status_t::conflict);
    }
}

TEST (AuthorityAggregateRelocation, SpotWideCommitConsumesForeignCapture)
{
    const auto golden = golden_records ();
    const auto &cases = golden.at ("cases");
    const auto captured = std::find_if (cases.begin (), cases.end (), [] (const auto &item) {
        return item.at ("name") == "relocation-only-captured";
    });
    ASSERT_NE (captured, cases.end ());
    in_memory_location_store_t provider;
    zlink::framework::test::aggregate_read_keeps_source_version_until_commit (
      provider, [] (std::string_view value) { return bytes (value); }, captured->at ("aggregate"));
}

TEST (AuthorityAggregateRelocation, SpotWideCommitMarksForeignPreparedCommitted)
{
    const auto golden = golden_records ();
    const auto &cases = golden.at ("cases");
    const auto prepared = std::find_if (cases.begin (), cases.end (), [] (const auto &item) {
        return item.at ("name") == "relocation-only-prepared";
    });
    ASSERT_NE (prepared, cases.end ());
    in_memory_location_store_t provider;
    zlink::framework::test::aggregate_read_keeps_source_version_until_commit (
      provider, [] (std::string_view value) { return bytes (value); }, prepared->at ("aggregate"));
}

}
