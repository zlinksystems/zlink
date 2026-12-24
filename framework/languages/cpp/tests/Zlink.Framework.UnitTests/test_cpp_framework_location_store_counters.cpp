/* SPDX-License-Identifier: Elastic-2.0 */

#include "../support/provider_location_repository_test_access.hpp"
#include "runtime/locations/authority_key_codec.hpp"
#include "runtime/locations/in_memory_store_providers.hpp"
#include "runtime/locations/location_store_limits.hpp"
#include "runtime/locations/provider_location_repository.hpp"
#include "runtime/locations/sha256.hpp"

#include <gtest/gtest.h>

#if defined(ZLINK_FRAMEWORK_LOCATIONS_REDIS_HAS_ASYNC_CLIENT)
#include "../support/redis_location_options.hpp"
#endif
#if defined(ZLINK_TEST_LOCATION_COUNTERS_ETCD)
#include <zlink/locations/etcd.hpp>
#endif
#if defined(ZLINK_TEST_LOCATION_COUNTERS_POSTGRESQL)
#include "../../extensions/framework-locations-postgresql/tests/postgresql_test_database.hpp"
#endif

#include <array>
#include <barrier>
#include <cstdlib>
#include <limits>
#include <optional>
#include <string>
#include <thread>
#include <variant>
#include <vector>

#include <nlohmann/json.hpp>

namespace
{
using namespace zlink::framework;
using zlink::framework::runtime::in_memory_location_store_t;
using zlink::framework::runtime::provider_location_repository_test_access_t;
namespace fwruntime = zlink::framework::runtime;
using namespace std::chrono_literals;

enum class provider_t
{
    memory,
    redis,
    postgresql,
    etcd
};

std::vector<std::byte> bytes (std::string_view text)
{
    const auto data = std::as_bytes (std::span (text));
    return {data.begin (), data.end ()};
}

class LocationStoreCounters : public testing::TestWithParam<provider_t>
{
  protected:
    void SetUp () override
    {
        switch (GetParam ()) {
            case provider_t::memory:
                store = std::make_unique<in_memory_location_store_t> ();
                return;
            case provider_t::redis:
#if defined(ZLINK_FRAMEWORK_LOCATIONS_REDIS_HAS_ASYNC_CLIENT)
                if (const auto options = test::find_redis_options ()) {
                    store = std::make_unique<redis::redis_location_store_t> (*options);
                    return;
                }
#endif
                GTEST_SKIP () << "Set ZLINK_REDIS_TEST_ENDPOINT with Redis support enabled";
            case provider_t::postgresql:
#if defined(ZLINK_TEST_LOCATION_COUNTERS_POSTGRESQL)
                if (const auto *connection = test::postgresql_test::test_connection_string ()) {
                    database = std::make_unique<test::postgresql_test::database_t> (connection);
                    // This fixture dates an old marker at the Unix epoch. Start the database
                    // clock in the same time range as the other stores before claiming a lease.
                    database->advance (std::chrono::system_clock::now ());
                    store =
                      std::make_unique<postgresql::postgresql_location_store_t> (database->options);
                    return;
                }
#endif
                GTEST_SKIP () << "Set ZLINK_POSTGRESQL_CONNECTION_STRING";
            case provider_t::etcd:
#if defined(ZLINK_TEST_LOCATION_COUNTERS_ETCD)
                if (const auto *endpoint = std::getenv ("ZLINK_ETCD_ENDPOINTS");
                    endpoint && std::getenv ("ZLINK_ETCD_NAMESPACE")) {
                    etcd::etcd_location_options_t options;
                    options.key_namespace = std::getenv ("ZLINK_ETCD_NAMESPACE");
                    std::string_view remaining (endpoint);
                    while (!remaining.empty ()) {
                        const auto comma = remaining.find (',');
                        options.endpoints.emplace_back (remaining.substr (0, comma));
                        remaining.remove_prefix (comma == std::string_view::npos ? remaining.size ()
                                                                                 : comma + 1);
                    }
                    store = std::make_unique<etcd::etcd_location_store_t> (options);
                    return;
                }
#endif
                GTEST_SKIP () << "Set ZLINK_ETCD_ENDPOINTS and ZLINK_ETCD_NAMESPACE";
        }
    }

    store_key_t key (const std::string &name) const { return {prefix + name}; }

    store_write_result_t write (store_write_request_t request)
    {
        return store->write (std::move (request)).result ().value ();
    }

    store_read_result_t read (const store_key_t &key)
    {
        return store->read (key).result ().value ();
    }

    void put (const store_key_t &key, std::string_view value)
    {
        ASSERT_TRUE (std::holds_alternative<store_write_applied_t> (
          write ({{}, {store_put_t{key, bytes (value), std::nullopt}}})));
    }

#if defined(ZLINK_TEST_LOCATION_COUNTERS_POSTGRESQL)
    std::unique_ptr<test::postgresql_test::database_t> database;
#endif
    std::unique_ptr<location_store_t> store;
    const std::string prefix =
      "cpp-counters/"
      + std::to_string (std::chrono::steady_clock::now ().time_since_epoch ().count ()) + "/";
};

TEST_P (LocationStoreCounters, AuthorityIsolationPreservesRawVersionAndFencesRenewal)
{
    fwruntime::provider_location_repository_t repository (*store);
    // These Stores keep their own clocks, so only the isolation time decides here. The release wait
    // on both clocks is covered by IsolatedRecordRemoval.
    repository.configure_release_wait (0ms);
    const auto id = prefix + "broken";
    const auto authority = fwruntime::actor_authority_key (id);
    const auto suffix = std::string (1, '\0') + "actor" + '\0' + id;
    const store_key_t raw{"authority" + suffix};
    const store_key_t marker{"authority-isolation" + suffix};
    const auto claimed = repository.claim_owner_lease (id, 30s).result ().value ();
    const auto token = std::get<owner_lease_claimed_t> (claimed).token;
    put (raw, "{");
    const auto version = std::get<store_found_t> (read (raw)).value.version;
    const auto failed = repository.read_authority (authority).result ();
    ASSERT_FALSE (failed);
    EXPECT_EQ (failed.error_kind (), framework_error_kind_t::data_lost);
    auto record =
      nlohmann::ordered_json::parse (std::get<store_found_t> (read (marker)).value.bytes);
    ASSERT_TRUE (record.at ("isolatedAtStoreMs").is_number_integer ());
    // A lease scan older than the isolation proves nothing, so the first heartbeat keeps the marker.
    record["isolatedAtStoreMs"] = record.at ("isolatedAtStoreMs").get<std::int64_t> () + 3'600'000;
    put (marker, record.dump ());
    const auto isolated = std::get<store_found_t> (read (marker)).value;
    EXPECT_EQ (std::get<store_found_t> (read (raw)).value.version.value, version.value);
    ASSERT_TRUE (std::holds_alternative<owner_lease_renewed_t> (
      repository.renew_owner_lease (token, 30s).result ().value ()));
    provider_location_repository_test_access_t::wait_isolation_cleanup (repository);
    const auto acks =
      store->scan ({"authority-isolation-ack" + suffix + '\0', {}, 10}).result ().value ();
    ASSERT_EQ (std::get<store_scan_page_t> (acks).items.size (), 1u);
    const auto &ack = std::get<store_scan_page_t> (acks).items.front ();
    EXPECT_EQ (std::get<store_found_t> (read (marker)).value.version.value, isolated.version.value);
    EXPECT_EQ (std::get<store_found_t> (read (raw)).value.bytes, bytes ("{"));
    EXPECT_TRUE (std::holds_alternative<store_write_conflict_t> (
      write ({{store_missing_condition_t{marker}, store_version_condition_t{raw, version}},
              {store_delete_t{raw}}})));
    // Age only the fixture's isolation time. The actual heartbeat must close the marker.
    record["isolatedAtStoreMs"] = 0;
    put (marker, record.dump ());
    ASSERT_TRUE (std::holds_alternative<owner_lease_renewed_t> (
      repository.renew_owner_lease (token, 30s).result ().value ()));
    provider_location_repository_test_access_t::wait_isolation_cleanup (repository);
    EXPECT_TRUE (std::holds_alternative<store_missing_t> (read (raw)));
    EXPECT_TRUE (std::holds_alternative<store_missing_t> (read (marker)));
    EXPECT_TRUE (std::holds_alternative<store_missing_t> (read (ack.key)));
    ASSERT_TRUE (repository.release_owner_lease (token).result ());
}

TEST_P (LocationStoreCounters, SumAtMostIncludesMissingKeysAndUsesExactArithmetic)
{
    const auto active = key ("active");
    const auto pending = key ("pending");
    const auto maximum = std::numeric_limits<std::int64_t>::max ();
    put (active, "9223372036854775806");
    auto result = write (
      {{store_sum_at_most_condition_t{{active, pending}, 1, maximum}}, {store_add_t{pending, 1}}});
    const auto *applied = std::get_if<store_write_applied_t> (&result);
    ASSERT_NE (applied, nullptr);
    ASSERT_EQ (applied->put_versions.size (), 1u);
    const auto before = std::get<store_found_t> (read (pending)).value;
    EXPECT_EQ (before.bytes, bytes ("1"));
    EXPECT_EQ (before.version.value, applied->put_versions.front ().version.value);
    EXPECT_TRUE (std::holds_alternative<store_write_conflict_t> (
      write ({{store_sum_at_most_condition_t{{active, pending}, 1, maximum}},
              {store_add_t{pending, 1}}})));
    const auto after = std::get<store_found_t> (read (pending)).value;
    EXPECT_EQ (after.bytes, before.bytes);
    EXPECT_EQ (after.version.value, before.version.value);

    put (active, "9223372036854775807");
    put (pending, "9223372036854775807");
    EXPECT_TRUE (std::holds_alternative<store_write_applied_t> (
      write ({{store_sum_at_most_condition_t{{active, pending}, -maximum, maximum}}, {}})));
}

TEST_P (LocationStoreCounters, CorruptBatchLeavesEveryValueAndVersionUntouched)
{
    const auto counter = key ("counter");
    const auto opaque = key ("opaque");
    const auto created = key ("created");
    put (counter, "1");
    put (opaque, "opaque bytes");
    const auto before = std::get<store_found_t> (read (counter)).value;
    const auto opaque_before = std::get<store_found_t> (read (opaque)).value;
    EXPECT_TRUE (std::holds_alternative<store_write_corrupt_t> (
      write ({{},
              {store_put_t{created, bytes ("new"), std::nullopt}, store_delete_t{opaque},
               store_add_t{counter, -2}}})));
    const auto after = std::get<store_found_t> (read (counter)).value;
    EXPECT_EQ (after.bytes, before.bytes);
    EXPECT_EQ (after.version.value, before.version.value);
    const auto opaque_after = std::get<store_found_t> (read (opaque)).value;
    EXPECT_EQ (opaque_after.bytes, opaque_before.bytes);
    EXPECT_EQ (opaque_after.version.value, opaque_before.version.value);
    EXPECT_TRUE (std::holds_alternative<store_missing_t> (read (created)));

    auto result = write ({{}, {store_add_t{counter, -1}}});
    ASSERT_TRUE (std::holds_alternative<store_write_applied_t> (result));
    const auto zero = std::get<store_found_t> (read (counter)).value;
    EXPECT_EQ (zero.bytes, bytes ("0"));
    EXPECT_NE (zero.version.value, before.version.value);
    // Isolated namespaces give both Redis and memory consecutive write versions.
    if (GetParam () != provider_t::etcd)
        EXPECT_EQ (std::stoull (zero.version.value), std::stoull (opaque_before.version.value) + 1);
}

TEST_P (LocationStoreCounters, RejectsNonCanonicalValuesOnlyForCounterOperations)
{
    const auto counter = key ("counter");
    for (const auto invalid : {"text", "", "01", "+1", "-1", "9223372036854775808"}) {
        SCOPED_TRACE (invalid);
        put (counter, invalid);
        EXPECT_TRUE (std::holds_alternative<store_write_applied_t> (
          write ({{store_value_condition_t{counter, bytes (invalid)}}, {}})));
        EXPECT_TRUE (std::holds_alternative<store_write_corrupt_t> (
          write ({{store_sum_at_most_condition_t{{counter}, 0, 10}}, {}})));
        EXPECT_TRUE (
          std::holds_alternative<store_write_corrupt_t> (write ({{}, {store_add_t{counter, 0}}})));
    }
    put (counter, "9223372036854775807");
    EXPECT_TRUE (
      std::holds_alternative<store_write_corrupt_t> (write ({{}, {store_add_t{counter, 1}}})));
    EXPECT_TRUE (std::holds_alternative<store_write_corrupt_t> (
      write ({{}, {store_add_t{counter, std::numeric_limits<std::int64_t>::min ()}}})));
}

TEST_P (LocationStoreCounters, ConcurrentAddOnlyWritesBothApply)
{
    const auto counter = key ("counter");
    std::barrier ready (2);
    using task_result_t = result_t<store_write_result_t>;
    std::array<std::optional<task_result_t>, 2> results;
    auto add = [&] (std::size_t index) {
        ready.arrive_and_wait ();
        results[index] = store->write ({{}, {store_add_t{counter, 1}}}).result ();
    };
    std::jthread first (add, 0);
    std::jthread second (add, 1);
    first.join ();
    second.join ();
    for (const auto &result : results) {
        ASSERT_TRUE (result && result->has_value ());
        EXPECT_TRUE (std::holds_alternative<store_write_applied_t> (result->value ()));
    }
    EXPECT_EQ (std::get<store_found_t> (read (counter)).value.bytes, bytes ("2"));
}

TEST_P (LocationStoreCounters, CountsUniqueKeysAndRejectsRepeatedConditionKeys)
{
    store_sum_at_most_condition_t sum{{}, 0, 1};
    for (std::size_t index = 0; index != 2048; ++index)
        sum.keys.push_back (key (std::to_string (index)));
    EXPECT_TRUE (std::holds_alternative<store_write_applied_t> (
      write ({{sum}, {store_add_t{sum.keys.front (), 1}}})));
    EXPECT_THROW ((void) write ({{sum}, {store_add_t{key ("extra"), 1}}}), std::invalid_argument);
    EXPECT_THROW ((void) write ({{sum, store_missing_condition_t{sum.keys.back ()}}, {}}),
                  std::invalid_argument);
    sum.keys.push_back (sum.keys.front ());
    EXPECT_THROW ((void) write ({{sum}, {}}), std::invalid_argument);
    sum.keys.back () = key ("extra");
    EXPECT_THROW ((void) write ({{sum}, {}}), std::invalid_argument);
}

TEST_P (LocationStoreCounters, CountsEncodedCounterOperands)
{
    constexpr auto mebibyte = fwruntime::location_store_limits::value_bytes;
    const auto counter = key ("counter");
    store_write_request_t request{{store_sum_at_most_condition_t{{counter}, 0, 1}},
                                  {store_add_t{counter, 1}}};
    std::size_t overhead = 2 * counter.value.size () + 3;
    for (int index = 0; index < 4; ++index) {
        auto opaque = key (std::to_string (index));
        overhead += opaque.value.size ();
        request.mutations.emplace_back (
          store_put_t{std::move (opaque), std::vector<std::byte> (mebibyte), std::nullopt});
    }
    auto &last = std::get<store_put_t> (request.mutations.back ()).bytes;
    last.resize (mebibyte - overhead);
    EXPECT_TRUE (std::holds_alternative<store_write_applied_t> (write (request)));
    last.push_back (std::byte{0});
    EXPECT_THROW ((void) write (request), std::invalid_argument);
}

// #19: the maximum-sized request must fit in its own Location Store record.
TEST_P (LocationStoreCounters, ReserveStoresOneMiBCreationRequestRecord)
{
    constexpr auto request_size = fwruntime::location_store_limits::value_bytes;
    const auto unique =
      std::to_string (std::chrono::steady_clock::now ().time_since_epoch ().count ());
    const auto mesh_name = "vlm2-mesh-" + unique;
    const auto node_name = "vlm2-node-" + unique;
    const auto actor_id = "vlm2-actor-" + unique;
    std::vector<std::byte> creation_request (request_size);
    for (std::size_t index = 0; index != creation_request.size (); ++index)
        creation_request[index] = static_cast<std::byte> ((index * 131u + 7u) & 0xffu);

    fwruntime::provider_location_repository_t repository (*store);
    repository.configure_release_wait (std::chrono::milliseconds::zero ());
    const auto lease =
      repository.claim_owner_lease ("vlm2-owner-" + unique, 30s).result ().value ();
    const auto *owner = std::get_if<owner_lease_claimed_t> (&lease);
    ASSERT_NE (owner, nullptr);

    mesh_node_descriptor_t descriptor;
    descriptor.mesh_name = mesh_name;
    descriptor.rid = zlink::routing_id_t::from (std::string{node_name});
    descriptor.lifecycle_generation = 1;
    descriptor.descriptor_revision = 1;
    descriptor.endpoint = "tcp://127.0.0.1:7001";
    descriptor.owner_id = owner->token.owner_id;
    descriptor.lease_generation = owner->token.lease_generation;
    descriptor.object_role = object_role_t::server;
    descriptor.state = framework_runtime_state_t::serving;
    descriptor.object_capabilities.push_back (
      {placement_object_kind_t::actor, "player", maintenance_policy_kind_t::recreate, false, 0});
    descriptor.capacity.actors.limit = 1;
    ASSERT_EQ (repository.update_mesh_node (descriptor, location_write_intent_t::new_claim)
                 .result ()
                 .value ()
                 .status,
               location_write_status_t::stored);

    object_reserve_request_t request;
    request.key = {placement_object_kind_t::actor, actor_id};
    request.intent.stable_type = "player";
    request.creation_request = creation_request;
    request.target = {mesh_name, node_rid_t::from_string (node_name), 1, owner->token};
    request.creating_payload = bytes ("creating");
    request.capacity_bundle.actor_slots = 1;

    std::optional<object_reserve_result_t> reserved;
    try {
        reserved = repository.reserve (request).result ().value ();
    }
    catch (const std::exception &failure) {
        FAIL () << "1 MiB creation request was not stored: " << failure.what ();
    }
    const auto *reservation = std::get_if<object_reserved_t> (&*reserved);
    ASSERT_NE (reservation, nullptr);

    const auto authority =
      repository.read_authority (fwruntime::actor_authority_key (request.key.global_id))
        .result ()
        .value ();
    const auto *snapshot = std::get_if<authority_snapshot_t> (&authority);
    ASSERT_NE (snapshot, nullptr);
    EXPECT_EQ (snapshot->allocation.state, placement_allocation_state_t::reserved);
    ASSERT_TRUE (snapshot->pending_creation);
    EXPECT_EQ (snapshot->pending_creation->reservation_id, reservation->fence.reservation_id);
    EXPECT_EQ (snapshot->pending_creation->request_encoded_size, request_size);
    EXPECT_EQ (snapshot->pending_creation->request_sha256, fwruntime::sha256 (creation_request));
    EXPECT_EQ (snapshot->pending_creation->request_content_reference, "record-v1");
    const store_key_t request_key{std::string ("creation-request") + '\0'
                                  + reservation->fence.reservation_id};
    const auto stored = read (request_key);
    const auto *found = std::get_if<store_found_t> (&stored);
    ASSERT_NE (found, nullptr);
    EXPECT_EQ (found->value.bytes, creation_request);
    EXPECT_EQ (found->value.bytes.size (), snapshot->pending_creation->request_encoded_size);
    EXPECT_EQ (fwruntime::sha256 (found->value.bytes), snapshot->pending_creation->request_sha256);

    const auto committed =
      repository.commit ({request.key, reservation->fence, bytes ("ready")}).result ().value ();
    const auto *ready = std::get_if<object_committed_t> (&committed);
    ASSERT_NE (ready, nullptr);
    EXPECT_EQ (ready->ready.allocation.state, placement_allocation_state_t::active);
    EXPECT_FALSE (ready->ready.pending_creation);
    EXPECT_TRUE (std::holds_alternative<store_missing_t> (read (request_key)));
    (void) repository.release_owner_lease (owner->token).result ().value ();
}

INSTANTIATE_TEST_SUITE_P (InMemory, LocationStoreCounters, testing::Values (provider_t::memory));
#if defined(ZLINK_TEST_LOCATION_COUNTERS_POSTGRESQL)
INSTANTIATE_TEST_SUITE_P (PostgreSQL,
                          LocationStoreCounters,
                          testing::Values (provider_t::postgresql));
#endif
#if defined(ZLINK_FRAMEWORK_LOCATIONS_REDIS_HAS_ASYNC_CLIENT)
INSTANTIATE_TEST_SUITE_P (Redis, LocationStoreCounters, testing::Values (provider_t::redis));
#endif
#if defined(ZLINK_TEST_LOCATION_COUNTERS_ETCD)
INSTANTIATE_TEST_SUITE_P (Etcd, LocationStoreCounters, testing::Values (provider_t::etcd));
#endif
} // namespace
