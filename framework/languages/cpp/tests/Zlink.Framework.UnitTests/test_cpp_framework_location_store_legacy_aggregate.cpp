/* SPDX-License-Identifier: Elastic-2.0 */

#include "runtime/locations/authority_key_codec.hpp"
#include "runtime/locations/base64.hpp"
#include "runtime/locations/in_memory_store_providers.hpp"
#include "runtime/locations/location_runtime.hpp"
#include "runtime/locations/provider_location_repository.hpp"
#include "../support/actor_authority_fixture.hpp"
#include "../support/opaque_store_record_fixture.hpp"

#include <gtest/gtest.h>
#include <thread>
#include <tuple>

namespace
{
using namespace zlink::framework::test::opaque_store;
using zlink::framework::tests::from_hex;
using json_t = nlohmann::json;

const store_key_t format_key{"zlink:v12:format"};
const store_key_t floor_key{"zlink:v12:generation-floor"};
const store_key_t legacy_capacity_key{"zlink:v11:capacity:mesh:target"};
const store_key_t lease_key{std::string ("owner-lease") + '\0' + "target-owner"};

class LegacyAggregateConversion : public testing::Test
{
  protected:
    void put (store_key_t key,
              std::vector<std::byte> value,
              std::optional<std::chrono::milliseconds> retention = {})
    {
        ASSERT_TRUE (std::holds_alternative<store_write_applied_t> (
          store.write ({{}, {store_put_t{std::move (key), std::move (value), retention}}})
            .result ()
            .value ()));
    }

    void put (store_key_t key,
              std::string_view value,
              std::optional<std::chrono::milliseconds> retention = {})
    {
        put (std::move (key), bytes (value), retention);
    }

    store_read_result_t read (const store_key_t &key)
    {
        return store.read (key).result ().value ();
    }

    store_scan_page_t snapshot ()
    {
        return std::get<store_scan_page_t> (store.scan ({"", std::nullopt}).result ().value ());
    }

    void start ()
    {
        location_runtime_t runtime (repository, {}, "conversion-owner");
        runtime.start (zlink::routing_id_t::from ("startup"));
    }

    store_key_t seed_cpp (std::string id, std::string_view status, unsigned actor_slots)
    {
        const store_key_t key{"zlink:v11:aggregate:" + id};
        const json_t record{{"aggregateId", id},
                            {"aggregateGeneration", 1},
                            {"status", status},
                            {"targetMeshName", "mesh"},
                            {"targetNodeRid", "target"},
                            {"targetLifecycleGeneration", 1},
                            {"targetOwner", {{"ownerId", "target-owner"}, {"leaseGeneration", 1}}},
                            {"capacityBundle", {{"actors", actor_slots}, {"spots", 0}}}};
        put (key, record.dump ());
        return key;
    }

    in_memory_location_store_t store;
    provider_location_repository_t repository{store};
};

TEST_F (LegacyAggregateConversion, SettlesFreshStagingAndReturnsPreparedPending)
{
    using namespace std::chrono_literals;
    put (lease_key, R"({"recordVersion":1,"ownerId":"target-owner","leaseGeneration":"1"})", 1ms);
    std::this_thread::sleep_for (1ms);
    ASSERT_TRUE (std::holds_alternative<store_missing_t> (read (lease_key)));
    const auto staging = seed_cpp ("000000000000400080000000000000a1", "preparing", 1);
    const auto prepared = seed_cpp ("000000000000400080000000000000a2", "prepared", 2);
    const auto committed = seed_cpp ("000000000000400080000000000000a3", "committed", 1);
    const store_key_t inventory{"zlink:v11:aggregate-inventory:000000000000400080000000000000a3:0"};
    put (inventory, "opaque inventory");
    put (
      legacy_capacity_key,
      R"({"active":{"actors":4,"spots":0,"spotTypes":{}},"pending":{"actors":5,"spots":0,"spotTypes":{}}})");

    ASSERT_NO_THROW (start ());
    ASSERT_TRUE (std::holds_alternative<store_found_t> (read (format_key)));
    EXPECT_EQ (std::get<store_found_t> (read (format_key)).value.bytes, bytes ("single-store"));
    for (const auto &key : {staging, prepared, committed, inventory, legacy_capacity_key})
        EXPECT_TRUE (std::holds_alternative<store_missing_t> (read (key))) << key.value;

    mesh_node_descriptor_t target;
    target.mesh_name = "mesh";
    target.rid = zlink::routing_id_t::from ("target");
    const auto active = read (capacity_key (target));
    const auto pending = read (capacity_key (target, "actors", "pending"));
    ASSERT_TRUE (std::holds_alternative<store_found_t> (active));
    ASSERT_TRUE (std::holds_alternative<store_found_t> (pending));
    EXPECT_EQ (std::get<store_found_t> (active).value.bytes, bytes ("4"));
    EXPECT_EQ (std::get<store_found_t> (pending).value.bytes, bytes ("3"));
}

TEST_F (LegacyAggregateConversion, LiveTerminalTargetLeavesEntireStoreUnchanged)
{
    const auto expired = seed_cpp ("000000000000400080000000000000a1", "aborted", 0);
    seed_cpp ("000000000000400080000000000000a2", "committed", 1);
    auto record = json_t::parse (std::get<store_found_t> (read (expired)).value.bytes);
    record["targetOwner"]["ownerId"] = "expired-owner";
    put (expired, record.dump ());
    put (lease_key, R"({"recordVersion":1,"ownerId":"target-owner","leaseGeneration":"1"})",
         std::chrono::hours (1));
    put (
      legacy_capacity_key,
      R"({"active":{"actors":1,"spots":0,"spotTypes":{}},"pending":{"actors":0,"spots":0,"spotTypes":{}}})");
    put ({"zlink:v11:aggregate-inventory:000000000000400080000000000000a2:0"},
         "live root inventory");
    const auto before = snapshot ();
    ASSERT_FALSE (before.next_cursor);

    try {
        start ();
        ADD_FAILURE () << "A live v11 target owner allowed startup";
    }
    catch (const framework_exception_t &error) {
        EXPECT_EQ (error.kind (), framework_error_kind_t::protocol_error);
    }

    EXPECT_TRUE (std::holds_alternative<store_missing_t> (read (format_key)));
    EXPECT_TRUE (std::holds_alternative<store_missing_t> (read (floor_key)));
    const auto after_snapshot = snapshot ();
    ASSERT_FALSE (after_snapshot.next_cursor);
    // The process joins the Store before it prepares the format, so only the Store ID is new.
    EXPECT_TRUE (std::holds_alternative<store_found_t> (read ({"store-id"})));
    EXPECT_EQ (after_snapshot.items.size (), before.items.size () + 1);
    for (const auto &item : before.items) {
        const auto row = read (item.key);
        ASSERT_TRUE (std::holds_alternative<store_found_t> (row)) << item.key.value;
        const auto &after = std::get<store_found_t> (row).value;
        EXPECT_EQ (after.bytes, item.value.bytes);
        EXPECT_EQ (after.version.value, item.value.version.value);
        EXPECT_EQ (after.expires_at, item.value.expires_at);
    }
}

TEST_F (LegacyAggregateConversion, ReturnsCppPreparedSpotTypeCapacity)
{
    const auto prepared = seed_cpp ("000000000000400080000000000000a1", "prepared", 0);
    auto record = json_t::parse (std::get<store_found_t> (read (prepared)).value.bytes);
    record["capacityBundle"] = {
      {"actors", 0},
      {"spots", 1},
      {"spotType", {{"objectKind", "userSpot"}, {"stableType", "room"}, {"count", 1}}}};
    put (prepared, record.dump ());
    put (
      legacy_capacity_key,
      R"({"actorsActive":0,"actorsPending":0,"spotsActive":2,"spotsPending":2,"spotTypes":{"2:room":{"active":1,"pending":2}}})");

    ASSERT_NO_THROW (start ());
    EXPECT_TRUE (std::holds_alternative<store_missing_t> (read (prepared)));
    mesh_node_descriptor_t target;
    target.mesh_name = "mesh";
    target.rid = zlink::routing_id_t::from ("target");
    const auto dimension = std::string ("spot-type") + '\0' + "userSpot" + '\0' + "room";
    EXPECT_EQ (capacity_count (store, capacity_key (target, "spots", "pending")), 1u);
    EXPECT_EQ (capacity_count (store, capacity_key (target, dimension, "pending")), 1u);
}

json_t legacy_authority (const std::vector<std::byte> &source_payload)
{
    return {{"recordVersion", 1},
            {"payload", base64_encode (source_payload)},
            {"objectGeneration", "1"},
            {"authorityOwnerGeneration", "3"},
            {"ownerId", "source-owner"},
            {"ownerLeaseGeneration", "1"},
            {"allocation",
             {{"state", "active"},
              {"objectKind", "actor"},
              {"stableType", "sample"},
              {"descriptor", {{"meshName", "mesh"}, {"routingIdHex", "736f75726365"}}},
              {"descriptorLifecycleGeneration", "1"},
              {"capacity", {{"actors", 1}, {"spots", 0}}}}},
            {"pendingCreation", nullptr}};
}

TEST_F (LegacyAggregateConversion, NormalizesMainCppMarkerAndReturnsPreparedPending)
{
    // Ready Actor envelopes and participant hashes produced independently of the runtime.
    const auto moved_source = from_hex (
      "5a4c4155010000000000540001001d0673616d706c65056d6f7665640105656e747279000000000000000101"
      "0c736f757263652d6f776e65720000000000000001046d65736806736f757263650000000000000001000000"
      "00000000000000aaa03e0a");
    const auto moved_target = from_hex (
      "5a4c4155010000000000540001001d0673616d706c65056d6f7665640105656e747279000000000000000101"
      "0c7461726765742d6f776e65720000000000000001046d657368067461726765740000000000000001000000"
      "000000000000001564ebe5");
    const auto retained_source = from_hex (
      "5a4c415501000000000057000100200673616d706c650872657461696e65640105656e747279000000000000"
      "0001010c736f757263652d6f776e65720000000000000001046d65736806736f757263650000000000000001"
      "0000000000000000000055f1fffc");
    const auto retained_target = from_hex (
      "5a4c415501000000000057000100200673616d706c650872657461696e65640105656e747279000000000000"
      "0001010c7461726765742d6f776e65720000000000000001046d657368067461726765740000000000000001"
      "00000000000000000000ea352a13");
    const auto seed = [&] (std::string id, std::string_view state, std::string_view actor,
                           const std::vector<std::byte> &source_payload,
                           const std::vector<std::byte> &target_payload,
                           std::string_view target_sha256) {
        const auto suffix = id + ":1";
        const store_key_t root{"zlink:v11:aggregate:" + suffix};
        const store_key_t payload{"zlink:v11:aggregate-inventory:" + suffix
                                  + ":participant:0:authorityPayload"};
        const auto key = actor_authority_key (actor);
        const store_key_t row{std::string ("authority") + '\0' + "actor" + '\0'
                              + std::string (actor)};
        auto record = legacy_authority (source_payload);
        record["visibleStoreVersion"] = "source-version";
        record["aggregate"] = {
          {"aggregateId", id},
          {"aggregateGeneration", "1"},
          {"index", 0},
          {"expectedStoreVersion", "source-version"},
          {"ownerTransition", "newOwner"},
          {"targetAuthorityOwnerGeneration", "4"},
          {"authorityPayloadSha256", target_sha256},
          {"membershipMutationSha256",
           "4f53cda18c2baa0c0354bb5f9a3ecbe5ed12ab4d8e11ba873c2f11161202b945"}};
        put (row, record.dump ());
        put (payload, target_payload);
        put (root,
             json_t{{"aggregateId", id},
                    {"aggregateGeneration", "1"},
                    {"state", state},
                    {"targetDescriptor", {{"meshName", "mesh"}, {"routingIdHex", "746172676574"}}},
                    {"targetDescriptorLifecycleGeneration", "1"},
                    {"targetOwner", {{"ownerId", "target-owner"}, {"ownerLeaseGeneration", "1"}}},
                    {"capacity", {{"actors", 1}, {"spots", 0}}}}
               .dump ());
        return std::tuple{key, root, payload};
    };
    const auto [moved, committed, committed_payload] =
      seed ("00000000-0000-4000-8000-0000000000a1", "committed", "moved", moved_source,
            moved_target, "7575fd2ca1fccb782508a8a8e2818dc1c65faec3dd3ad19d7dc50be2081efe25");
    const auto [retained, prepared, prepared_payload] =
      seed ("00000000-0000-4000-8000-0000000000a2", "prepared", "retained", retained_source,
            retained_target, "0030a05f73b163e086d8b014b09b2b51fa0034be31777254a727c25d4a2ae01a");
    put (legacy_capacity_key,
         R"({"actorsActive":1,"actorsPending":1,"spotsActive":0,"spotsPending":0,"spotTypes":{}})");

    ASSERT_NO_THROW (start ());
    ASSERT_TRUE (std::holds_alternative<store_found_t> (read (format_key)));
    for (const auto &key : {committed, committed_payload, prepared, prepared_payload})
        EXPECT_TRUE (std::holds_alternative<store_missing_t> (read (key))) << key.value;
    const auto moved_snapshot =
      std::get<authority_snapshot_t> (repository.read_authority (moved).result ().value ());
    EXPECT_EQ (moved_snapshot.payload, moved_target);
    EXPECT_EQ (moved_snapshot.owner.owner_id, "target-owner");
    EXPECT_EQ (moved_snapshot.authority_owner_generation, 4u);
    const auto retained_snapshot =
      std::get<authority_snapshot_t> (repository.read_authority (retained).result ().value ());
    EXPECT_EQ (retained_snapshot.payload, retained_source);
    EXPECT_EQ (retained_snapshot.owner.owner_id, "source-owner");
    EXPECT_EQ (retained_snapshot.authority_owner_generation, 3u);
    mesh_node_descriptor_t target;
    target.mesh_name = "mesh";
    target.rid = zlink::routing_id_t::from ("target");
    EXPECT_EQ (capacity_count (store, capacity_key (target)), 1u);
    EXPECT_EQ (capacity_count (store, capacity_key (target, "actors", "pending")), 0u);
}

constexpr std::string_view java_aggregate_id = "00000000-0000-4000-8000-0000000000a1";
constexpr std::string_view java_source_payload_hex =
  "5a4c4155010000000000530001001c0673616d706c65046a6176610105656e7472790000000000000001010c"
  "736f757263652d6f776e65720000000000000001046d65736806736f75726365000000000000000100000000"
  "0000000000009bf8406e";

std::string java_aggregate (unsigned state, unsigned spot_slots)
{
    // Java DataOutputStream writes the state, UUID, generation and the target
    // fence before the inventory digest and capacity vector.
    std::string java;
    const auto number = [&] (std::uint64_t value, unsigned width) {
        while (width != 0)
            java += static_cast<char> (value >> (8 * --width));
    };
    const auto text = [&] (std::string_view value) {
        number (value.size (), 2);
        java += value;
    };
    number (state, 1);
    number (0x4000, 8);
    number (0x80000000000000a1ULL, 8);
    number (1, 8);
    text ("mesh");
    text ("746172676574");
    number (1, 8);
    text ("target-owner");
    number (1, 8);
    number (32, 4);
    java.append (32, 'd');
    number (0, 4);
    number (spot_slots, 4);
    number (0, 1);
    number (1, 4);
    number (32, 4);
    java.append (32, 'f');
    return java;
}

TEST_F (LegacyAggregateConversion, SettlesJavaBinaryAndNodeJsonWithSharedAuthorityEnvelope)
{
    const auto uuid = java_aggregate_id;
    const store_key_t java_root{"zlink:v11:aggregate:" + std::string (uuid) + ":1"};
    const store_key_t java_payload{"zlink:v11:aggregate-inventory:" + std::string (uuid)
                                   + ":1:participant:0:payload"};
    const store_key_t authority{std::string ("authority") + '\0' + "actor" + '\0' + "java"};
    const auto committed_payload = from_hex (
      "5a4c41550100000000005a000100230673616d706c65046a617661010c7461726765742d656e747279000000"
      "0000000001010c736f757263652d6f776e65720000000000000001046d65736806736f757263650000000000"
      "00000100000000000000000000e736c317");
    put (java_root, java_aggregate (2, 0));
    put (java_payload, committed_payload);
    auto java_authority = legacy_authority (from_hex (java_source_payload_hex));
    java_authority["aggregate"] = {
      {"aggregateId", uuid},
      {"aggregateGeneration", "1"},
      {"index", 0},
      {"expectedStoreVersion", "1"},
      {"ownerTransition", "preserve"},
      {"targetAuthorityOwnerGeneration", "3"},
      {"authorityPayloadSha256",
       "3105829b41de010296cd0ba3c660ce9164807b13da0436c6a77e0d6ecda5e331"},
      {"membershipMutationSha256",
       "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"}};
    put (authority, java_authority.dump ());

    const store_key_t node_root{"zlink:v11:aggregate:node%3Aid:5"};
    const store_key_t node_inventory{"zlink:v11:aggregate-inventory:node%3Aid:5:root"};
    put (
      node_root,
      R"({"state":"prepared","targetDescriptor":{"meshName":"mesh","rid":"target"},"targetDescriptorLifecycleGeneration":{"$bigint":"1"},"targetOwner":{"ownerId":"target-owner","leaseGeneration":{"$bigint":"1"}},"capacity":{"actors":0,"spots":1,"spotType":{"objectKind":"user_spot","stableType":"room","count":1}}})");
    put (node_inventory, "inventory");
    put (
      legacy_capacity_key,
      R"({"active":{"actors":0,"spots":2,"spotTypes":{"user_spot\u0000room":1}},"pending":{"actors":0,"spots":2,"spotTypes":{"user_spot\u0000room":2}}})");

    ASSERT_NO_THROW (start ());
    for (const auto &key : {java_root, java_payload, node_root, node_inventory})
        EXPECT_TRUE (std::holds_alternative<store_missing_t> (read (key))) << key.value;
    const auto normalized = json_t::parse (std::get<store_found_t> (read (authority)).value.bytes);
    EXPECT_FALSE (normalized.contains ("aggregate"));
    const auto current =
      repository.read_authority (actor_authority_key ("java")).result ().value ();
    ASSERT_TRUE (std::holds_alternative<authority_snapshot_t> (current));
    EXPECT_EQ (std::get<authority_snapshot_t> (current).payload, committed_payload);
    mesh_node_descriptor_t target;
    target.mesh_name = "mesh";
    target.rid = zlink::routing_id_t::from ("target");
    EXPECT_EQ (capacity_count (store, capacity_key (target, "spots", "pending")), 1u);
    EXPECT_EQ (
      capacity_count (
        store, capacity_key (target, std::string ("spot-type") + '\0' + "userSpot" + '\0' + "room",
                             "pending")),
      1u);
}

TEST_F (LegacyAggregateConversion, SettlesAbortedJavaBinaryWithoutReturningPendingCapacity)
{
    const auto suffix = std::string (java_aggregate_id) + ":1";
    const store_key_t root{"zlink:v11:aggregate:" + suffix};
    const store_key_t inventory{"zlink:v11:aggregate-inventory:" + suffix + ":root"};
    const store_key_t payload{"zlink:v11:aggregate-inventory:" + suffix + ":participant:0:payload"};
    const store_key_t authority{std::string ("authority") + '\0' + "actor" + '\0' + "java"};
    put (root, java_aggregate (3, 1));
    put (inventory, "inventory");
    put (payload, "new");
    auto record = legacy_authority (from_hex (java_source_payload_hex));
    record["aggregate"] = {{"aggregateId", java_aggregate_id}, {"aggregateGeneration", "1"}};
    put (authority, record.dump ());
    put (
      legacy_capacity_key,
      R"({"active":{"actors":0,"spots":2,"spotTypes":{}},"pending":{"actors":0,"spots":2,"spotTypes":{}}})");

    ASSERT_NO_THROW (start ());
    const auto marker = std::get<store_found_t> (read (format_key));
    EXPECT_EQ (marker.value.bytes, bytes ("single-store"));
    for (const auto &key : {root, inventory, payload})
        EXPECT_TRUE (std::holds_alternative<store_missing_t> (read (key))) << key.value;
    const auto normalized = json_t::parse (std::get<store_found_t> (read (authority)).value.bytes);
    EXPECT_FALSE (normalized.contains ("aggregate"));
    EXPECT_EQ (normalized.at ("payload"), record.at ("payload"));
    mesh_node_descriptor_t target;
    target.mesh_name = "mesh";
    target.rid = zlink::routing_id_t::from ("target");
    EXPECT_EQ (capacity_count (store, capacity_key (target, "spots", "pending")), 2u);
}

TEST_F (LegacyAggregateConversion, NormalizesCommittedDotnetParticipantBeforeDeletingChildren)
{
    constexpr std::string_view uuid = "00000000-0000-4000-8000-0000000000a1";
    constexpr std::uint64_t lifecycle = 0x8000000000000001ULL;
    const store_key_t root{"zlink:v11:aggregate:000000000000400080000000000000a1:1"};
    const store_key_t metadata{root.value + ":participant:0:meta"};
    const store_key_t payload{root.value + ":participant:0:payload"};
    const store_key_t inventory{root.value + ":inventory:0:0"};
    const store_key_t authority{std::string ("authority") + '\0' + "actor" + '\0' + "dotnet"};
    const auto source_payload = from_hex (
      "5a4c4155010000000000550001001e0673616d706c6506646f746e65740105656e7472790000000000000001"
      "010c736f757263652d6f776e65720000000000000001046d65736806736f7572636500000000000000010000"
      "0000000000000000c3ba78e2");
    const auto committed_payload = from_hex (
      "5a4c4155010000000000550001001e0673616d706c6506646f746e65740105656e7472790000000000000001"
      "010c7461726765742d6f776e65720000000000000001046d6573680674617267657480000000000000010000"
      "0000000000000000d17af85a");
    put (root,
         json_t{{"status", 2},
                {"header",
                 {{"aggregateId", uuid},
                  {"aggregateGeneration", 1},
                  {"targetDescriptor", {{"meshName", "mesh"}, {"routingIdHex", "746172676574"}}},
                  {"targetDescriptorLifecycleGeneration", lifecycle},
                  {"targetOwner", {{"ownerId", "target-owner"}, {"leaseGeneration", 1}}},
                  {"capacity", {{"actors", 1}, {"spots", 0}}}}}}
           .dump ());
    put (metadata,
         json_t{{"index", 0},
                {"key", actor_authority_key ("dotnet").value},
                {"ownerTransition", 2},
                {"targetAuthorityOwnerGeneration", 7},
                {"authorityPayloadSha256", "XVLRS4ZYQNkPKMc/t1UaXSDkRJu6v+vSy5NqEzY4eOM="}}
           .dump ());
    put (payload, committed_payload);
    put (inventory, "inventory");
    auto dotnet_authority = legacy_authority (source_payload);
    dotnet_authority["aggregateFence"] = {{"aggregateId", uuid}, {"aggregateGeneration", 1}};
    dotnet_authority["aggregateParticipantIndex"] = 0;
    dotnet_authority["aggregateExpectedStoreVersion"] = "1";
    put (authority, dotnet_authority.dump ());
    ASSERT_NO_THROW (start ());
    for (const auto &key : {root, metadata, payload, inventory})
        EXPECT_TRUE (std::holds_alternative<store_missing_t> (read (key))) << key.value;
    const auto normalized = json_t::parse (std::get<store_found_t> (read (authority)).value.bytes);
    EXPECT_FALSE (normalized.contains ("aggregateFence"));
    const auto current =
      repository.read_authority (actor_authority_key ("dotnet")).result ().value ();
    ASSERT_TRUE (std::holds_alternative<authority_snapshot_t> (current));
    const auto &moved = std::get<authority_snapshot_t> (current);
    EXPECT_EQ (moved.payload, committed_payload);
    EXPECT_EQ (moved.authority_owner_generation, 7u);
    EXPECT_EQ (moved.owner.owner_id, "target-owner");
    EXPECT_EQ (moved.owner.lease_generation, 1);
    EXPECT_EQ (moved.allocation.target.node_lifecycle_generation, lifecycle);
}
}
