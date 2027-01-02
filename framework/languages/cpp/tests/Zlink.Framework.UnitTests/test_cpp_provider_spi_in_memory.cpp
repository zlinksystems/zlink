/* SPDX-License-Identifier: Elastic-2.0 */
#include "../support/provider_spi_contract.hpp"
#include "../support/state_lane_test_access.hpp"
#include "runtime/locations/in_memory_store_providers.hpp"
#include "runtime/locations/provider_location_repository.hpp"

#include <zlink/framework.hpp>

#include <atomic>
#include <chrono>
#include <cstdint>
#include <future>
#include <limits>
#include <memory>
#include <stdexcept>
#include <string>
#include <string_view>
#include <type_traits>
#include <utility>
#include <vector>

namespace zlink::framework::test
{
namespace
{

static_assert (std::is_final_v<in_memory_location_store_t>);
static_assert (std::is_default_constructible_v<in_memory_location_store_t>);
static_assert (!std::is_copy_constructible_v<in_memory_location_store_t>);
static_assert (!std::is_copy_assignable_v<in_memory_location_store_t>);
static_assert (!std::is_move_constructible_v<in_memory_location_store_t>);
static_assert (!std::is_move_assignable_v<in_memory_location_store_t>);

constexpr std::string_view owner_counter_key = "zlink:v11:owner-counter";
constexpr std::string_view generation_floor_key = "zlink:v12:generation-floor";

std::vector<std::byte> to_bytes (std::string_view text)
{
    std::vector<std::byte> out (text.size ());
    for (std::size_t i = 0; i < text.size (); ++i)
        out[i] = static_cast<std::byte> (static_cast<unsigned char> (text[i]));
    return out;
}

std::string from_bytes (const std::vector<std::byte> &bytes)
{
    std::string out (bytes.size (), '\0');
    for (std::size_t i = 0; i < bytes.size (); ++i)
        out[i] = static_cast<char> (bytes[i]);
    return out;
}

location_spi_fixture_t in_memory_location ()
{
    return {[] (auto target) { std::this_thread::sleep_until (target); },
            [] { return std::make_unique<in_memory_location_store_t> (); },
            {}};
}

} // namespace

INSTANTIATE_TEST_SUITE_P (InMemory, LocationSpiContract, testing::Values (&in_memory_location));
INSTANTIATE_TEST_SUITE_P (InMemory,
                          LocationCursorPageBoundsContract,
                          testing::Values (&in_memory_location));
INSTANTIATE_TEST_SUITE_P (InMemory,
                          LocationSnapshotClockContract,
                          testing::Values (&in_memory_location));
// #28 spi.unknown-commit-reconstruction: an in-process store has no transport response.
GTEST_ALLOW_UNINSTANTIATED_PARAMETERIZED_TEST (LocationUnknownCommitContract);
// #28 relocation.*: this adapter covers the Location Store SPI only.
GTEST_ALLOW_UNINSTANTIATED_PARAMETERIZED_TEST (RelocationSpiContract);

TEST (InMemoryLocationStoreSpec, QueuedOperationsOutliveThePublicStore)
{
    auto store = std::make_shared<in_memory_location_store_t> ();
    auto release = runtime::state_lane_test_access_t::hold_lane (
      detail::in_memory_location_store_access_t::lane (*store));
    const store_key_t key{"queued/one"};
    auto write = store->write ({{}, {store_put_t{key, to_bytes ("held"), std::nullopt}}});
    auto read = store->read (key);
    auto scan = store->scan ({"queued/", std::nullopt, 1u});

    // If destruction waits for the held lane, release it even on failure.
    auto dropped =
      std::async (std::launch::async, [owner = std::move (store)] () mutable { owner.reset (); });
    const auto status = dropped.wait_for (std::chrono::seconds{5});
    release.set_value ();
    ASSERT_EQ (status, std::future_status::ready);
    dropped.get ();

    const auto written = write.result ().value ();
    const auto found = read.result ().value ();
    const auto scanned = scan.result ().value ();
    ASSERT_TRUE (std::holds_alternative<store_write_applied_t> (written));
    ASSERT_TRUE (std::holds_alternative<store_found_t> (found));
    ASSERT_TRUE (std::holds_alternative<store_scan_page_t> (scanned));
    const auto &page = std::get<store_scan_page_t> (scanned);
    ASSERT_EQ (page.items.size (), 1u);
    EXPECT_EQ (page.items.front ().key.value, key.value);
    EXPECT_EQ (page.items.front ().value.bytes, to_bytes ("held"));
    EXPECT_EQ (std::get<store_found_t> (found).value.version.value,
               std::get<store_write_applied_t> (written).put_versions.at (0).version.value);
}

TEST (InMemoryLocationStoreSpec, RegistersThroughPublicFrameworkOptions)
{
    service_collection_t services;
    handler_registry_t handlers;
    serializer_registry_t serializers;
    zlink_builder_t builder;
    zlink_framework_options_t options (services, handlers, serializers, builder);
    EXPECT_EQ (&options.add_location_store (std::make_shared<in_memory_location_store_t> ()),
               &options);
}

TEST (InMemoryLocationStoreSpec, PublicConstructorSeedsOnlyCounterKeys)
{
    in_memory_location_store_t store;
    const auto res = store.scan ({"", std::nullopt, 100u}).result ().value ();
    ASSERT_TRUE (std::holds_alternative<store_scan_page_t> (res));
    const auto &page = std::get<store_scan_page_t> (res);
    EXPECT_FALSE (page.next_cursor.has_value ());
    ASSERT_EQ (page.items.size (), 2u);
    EXPECT_EQ (page.items[0].key.value, owner_counter_key);
    EXPECT_GE (std::stoll (from_bytes (page.items[0].value.bytes)), 1);
    EXPECT_FALSE (page.items[0].value.expires_at.has_value ());
    EXPECT_EQ (page.items[1].key.value, generation_floor_key);
    EXPECT_GE (std::stoll (from_bytes (page.items[1].value.bytes)), 1);
    EXPECT_FALSE (page.items[1].value.expires_at.has_value ());
}

TEST (InMemoryLocationStoreSpec, SeparateInstancesIssueDifferentVersionsAndDoNotShareRecords)
{
    in_memory_location_store_t first;
    in_memory_location_store_t second;
    const store_key_t key{"spec.isolation/key"};

    const auto first_write =
      first.write ({{}, {store_put_t{key, to_bytes ("one"), std::nullopt}}}).result ().value ();
    const auto second_write =
      second.write ({{}, {store_put_t{key, to_bytes ("two"), std::nullopt}}}).result ().value ();
    ASSERT_TRUE (std::holds_alternative<store_write_applied_t> (first_write));
    ASSERT_TRUE (std::holds_alternative<store_write_applied_t> (second_write));
    EXPECT_NE (std::get<store_write_applied_t> (first_write).put_versions[0].version.value,
               std::get<store_write_applied_t> (second_write).put_versions[0].version.value);

    const store_key_t only_in_first{"spec.isolation/only-first"};
    ASSERT_TRUE (std::holds_alternative<store_write_applied_t> (
      first.write ({{}, {store_put_t{only_in_first, to_bytes ("v"), std::nullopt}}})
        .result ()
        .value ()));
    EXPECT_TRUE (
      std::holds_alternative<store_missing_t> (second.read (only_in_first).result ().value ()));
}

TEST (InMemoryLocationStoreSpec, StoreNowFollowsMonotonicElapsedTimeAcrossSystemClockJumps)
{
    auto wall = std::chrono::system_clock::time_point{std::chrono::milliseconds{1'700'000'000'000}};
    auto steady = std::chrono::steady_clock::time_point{std::chrono::seconds{1}};
    auto store = detail::in_memory_location_store_access_t::create ([&] { return wall; },
                                                                    [&] { return steady; }, true);
    const store_key_t key{"spec.clock/key"};

    const auto write_res =
      store->write ({{}, {store_put_t{key, to_bytes ("payload"), std::chrono::seconds{10}}}})
        .result ()
        .value ();
    ASSERT_TRUE (std::holds_alternative<store_write_applied_t> (write_res));
    const auto origin_now = std::get<store_write_applied_t> (write_res).store_now;

    wall += std::chrono::hours{2};
    const auto after_forward = store->read (key).result ().value ();
    ASSERT_TRUE (std::holds_alternative<store_found_t> (after_forward));
    EXPECT_EQ (std::get<store_found_t> (after_forward).value.store_now, origin_now);

    wall -= std::chrono::hours{5};
    const auto after_backward = store->read (key).result ().value ();
    ASSERT_TRUE (std::holds_alternative<store_found_t> (after_backward));
    EXPECT_EQ (std::get<store_found_t> (after_backward).value.store_now, origin_now);

    steady += std::chrono::seconds{4};
    const auto after_monotonic = store->read (key).result ().value ();
    ASSERT_TRUE (std::holds_alternative<store_found_t> (after_monotonic));
    EXPECT_EQ (std::get<store_found_t> (after_monotonic).value.store_now,
               origin_now + std::chrono::seconds{4});

    steady += std::chrono::seconds{6};
    const auto expired = store->read (key).result ().value ();
    ASSERT_TRUE (std::holds_alternative<store_missing_t> (expired));
    EXPECT_EQ (std::get<store_missing_t> (expired).store_now,
               origin_now + std::chrono::seconds{10});
}

TEST (InMemoryLocationStoreSpec, FreshInstanceSeedsCounterKeysAndClampsPreEpochToOne)
{
    constexpr std::int64_t origin_ms = 1'700'000'000'123;
    auto store = detail::in_memory_location_store_access_t::create (
      [origin_ms] {
          return std::chrono::system_clock::time_point{std::chrono::milliseconds{origin_ms}};
      },
      [] { return std::chrono::steady_clock::time_point{}; }, true);
    const auto res = store->scan ({"", std::nullopt, 100u}).result ().value ();
    ASSERT_TRUE (std::holds_alternative<store_scan_page_t> (res));
    const auto &page = std::get<store_scan_page_t> (res);
    ASSERT_EQ (page.items.size (), 2u);
    EXPECT_EQ (page.items[0].key.value, owner_counter_key);
    EXPECT_EQ (from_bytes (page.items[0].value.bytes), std::to_string (origin_ms));
    EXPECT_EQ (page.items[1].key.value, generation_floor_key);
    EXPECT_EQ (from_bytes (page.items[1].value.bytes), std::to_string (origin_ms));

    auto pre_epoch = detail::in_memory_location_store_access_t::create (
      [] { return std::chrono::system_clock::time_point{std::chrono::milliseconds{-1'000}}; },
      [] { return std::chrono::steady_clock::time_point{}; }, true);
    const auto pre_res = pre_epoch->scan ({"", std::nullopt, 100u}).result ().value ();
    ASSERT_TRUE (std::holds_alternative<store_scan_page_t> (pre_res));
    const auto &pre_page = std::get<store_scan_page_t> (pre_res);
    ASSERT_EQ (pre_page.items.size (), 2u);
    EXPECT_EQ (from_bytes (pre_page.items[0].value.bytes), "1");
    EXPECT_EQ (from_bytes (pre_page.items[1].value.bytes), "1");
}

TEST (InMemoryLocationStoreSpec,
      ExpiryIndexDoesNotAccumulateOnRepeatedRenewalsAndReclaimsUnreadExpiredEntries)
{
    const auto wall =
      std::chrono::system_clock::time_point{std::chrono::milliseconds{1'700'000'000'000}};
    auto steady = std::chrono::steady_clock::time_point{};
    auto store = detail::in_memory_location_store_access_t::create ([wall] { return wall; },
                                                                    [&] { return steady; }, true);
    const store_key_t renewed{"spec.expiry/renewed"};
    const store_key_t unread{"spec.expiry/unread"};
    const store_key_t probe{"spec.expiry/probe"};

    for (int i = 0; i < 100; ++i) {
        steady += std::chrono::milliseconds{100};
        ASSERT_TRUE (std::holds_alternative<store_write_applied_t> (
          store->write ({{}, {store_put_t{renewed, to_bytes ("lease"), std::chrono::seconds{5}}}})
            .result ()
            .value ()));
    }
    EXPECT_EQ (detail::in_memory_location_store_access_t::expiry_index_count (*store), 1u);

    ASSERT_TRUE (std::holds_alternative<store_write_applied_t> (
      store->write ({{}, {store_delete_t{renewed}}}).result ().value ()));
    EXPECT_EQ (detail::in_memory_location_store_access_t::expiry_index_count (*store), 0u);

    const auto baseline_entries = detail::in_memory_location_store_access_t::entry_count (*store);
    ASSERT_TRUE (std::holds_alternative<store_write_applied_t> (
      store->write ({{}, {store_put_t{unread, to_bytes ("temp"), std::chrono::seconds{2}}}})
        .result ()
        .value ()));
    EXPECT_EQ (detail::in_memory_location_store_access_t::entry_count (*store),
               baseline_entries + 1u);

    steady += std::chrono::seconds{3};
    EXPECT_TRUE (std::holds_alternative<store_missing_t> (store->read (probe).result ().value ()));
    EXPECT_EQ (detail::in_memory_location_store_access_t::entry_count (*store), baseline_entries);
    EXPECT_EQ (detail::in_memory_location_store_access_t::expiry_index_count (*store), 0u);
}

TEST (InMemoryLocationStoreSpec, ScanSnapshotsAreRetainedOnlyWhenPaginatedAndEvictedAfterOneMinute)
{
    const auto wall =
      std::chrono::system_clock::time_point{std::chrono::milliseconds{1'700'000'000'000}};
    auto steady = std::chrono::steady_clock::time_point{};
    auto page_work = std::chrono::milliseconds::zero ();
    auto store = detail::in_memory_location_store_access_t::create (
      [wall] { return wall; },
      [&] {
          const auto observed = steady;
          steady += std::exchange (page_work, std::chrono::milliseconds::zero ());
          return observed;
      });
    const std::string prefix = "spec.scan/";

    ASSERT_TRUE (std::holds_alternative<store_write_applied_t> (
      store
        ->write ({{},
                  {store_put_t{{prefix + "a"}, to_bytes ("1"), std::nullopt},
                   store_put_t{{prefix + "b"}, to_bytes ("2"), std::nullopt}}})
        .result ()
        .value ()));

    const auto single_page = store->scan ({prefix, std::nullopt, 10u}).result ().value ();
    ASSERT_TRUE (std::holds_alternative<store_scan_page_t> (single_page));
    EXPECT_FALSE (std::get<store_scan_page_t> (single_page).next_cursor.has_value ());
    EXPECT_EQ (detail::in_memory_location_store_access_t::active_snapshot_count (*store), 0u);

    // Ten seconds elapse between observing the records and returning page one.
    page_work = std::chrono::seconds{10};
    const auto first_page = store->scan ({prefix, std::nullopt, 1u}).result ().value ();
    ASSERT_TRUE (std::holds_alternative<store_scan_page_t> (first_page));
    EXPECT_EQ (std::get<store_scan_page_t> (first_page).store_now, wall);
    const auto first_cursor = std::get<store_scan_page_t> (first_page).next_cursor;
    ASSERT_TRUE (first_cursor.has_value ());
    EXPECT_EQ (detail::in_memory_location_store_access_t::active_snapshot_count (*store), 1u);

    // Opening more scans must not evict the oldest cursor before its first minute.
    for (int i = 0; i < 128; ++i) {
        const auto another = store->scan ({prefix, std::nullopt, 1u}).result ().value ();
        ASSERT_TRUE (std::get<store_scan_page_t> (another).next_cursor.has_value ());
    }

    steady += std::chrono::minutes{1};
    const auto second_page = store->scan ({prefix, first_cursor, 1u}).result ().value ();
    ASSERT_TRUE (std::holds_alternative<store_scan_page_t> (second_page));
    EXPECT_EQ (std::get<store_scan_page_t> (second_page).store_now, wall);
    ASSERT_EQ (std::get<store_scan_page_t> (second_page).items.size (), 1u);
    EXPECT_EQ (std::get<store_scan_page_t> (second_page).items.front ().value.store_now, wall);
    EXPECT_FALSE (std::get<store_scan_page_t> (second_page).next_cursor.has_value ());
    EXPECT_EQ (detail::in_memory_location_store_access_t::active_snapshot_count (*store), 128u);

    const auto abandoned = store->scan ({prefix, std::nullopt, 1u}).result ().value ();
    ASSERT_TRUE (std::holds_alternative<store_scan_page_t> (abandoned));
    const auto abandoned_cursor = std::get<store_scan_page_t> (abandoned).next_cursor;
    ASSERT_TRUE (abandoned_cursor.has_value ());
    EXPECT_EQ (detail::in_memory_location_store_access_t::active_snapshot_count (*store), 129u);

    steady += std::chrono::minutes{1} + std::chrono::milliseconds{1};
    EXPECT_TRUE (std::holds_alternative<store_missing_t> (
      store->read ({"spec.scan/probe"}).result ().value ()));
    EXPECT_EQ (detail::in_memory_location_store_access_t::active_snapshot_count (*store), 0u);
    EXPECT_TRUE (std::holds_alternative<store_scan_expired_t> (
      store->scan ({prefix, abandoned_cursor, 1u}).result ().value ()));
}

TEST (InMemoryLocationStoreSpec, FailedWriteWithOverflowingRetentionDoesNotPartiallyApply)
{
    in_memory_location_store_t store;
    const store_key_t first_key{"spec.atomic/first"};
    const store_key_t second_key{"spec.atomic/second"};

    const store_key_t existing{"spec.atomic/lease"};
    const auto seed =
      store.write ({{}, {store_put_t{existing, to_bytes ("live"), std::chrono::hours{1}}}})
        .result ()
        .value ();
    const auto version = std::get<store_write_applied_t> (seed).put_versions.at (0).version;
    EXPECT_THROW (
      (void) store
        .write (
          {{},
           {store_delete_t{existing}, store_put_t{first_key, to_bytes ("first"), std::nullopt},
            store_put_t{second_key, to_bytes ("second"),
                        std::chrono::milliseconds{std::numeric_limits<std::int64_t>::max ()}}}})
        .result ()
        .value (),
      std::overflow_error);

    const auto unchanged = std::get<store_found_t> (store.read (existing).result ().value ()).value;
    EXPECT_EQ (unchanged.version.value, version.value);
    EXPECT_EQ (unchanged.bytes, to_bytes ("live"));
    EXPECT_TRUE (unchanged.expires_at.has_value ());
    EXPECT_EQ (detail::in_memory_location_store_access_t::expiry_index_count (store), 1u);
    EXPECT_TRUE (
      std::holds_alternative<store_missing_t> (store.read (first_key).result ().value ()));
    EXPECT_TRUE (
      std::holds_alternative<store_missing_t> (store.read (second_key).result ().value ()));
}

TEST (InMemoryLocationStoreSpec, ScanRejectsUnissuableCursorOffsetsWithoutInvalidatingSnapshot)
{
    in_memory_location_store_t store;
    const std::string prefix = "spec.cursor/";
    ASSERT_TRUE (std::holds_alternative<store_write_applied_t> (
      store
        .write ({{},
                 {store_put_t{{prefix + "a"}, to_bytes ("1"), std::nullopt},
                  store_put_t{{prefix + "b"}, to_bytes ("2"), std::nullopt}}})
        .result ()
        .value ()));

    const auto first_page = store.scan ({prefix, std::nullopt, 1u}).result ().value ();
    ASSERT_TRUE (std::holds_alternative<store_scan_page_t> (first_page));
    const auto first_cursor = std::get<store_scan_page_t> (first_page).next_cursor;
    ASSERT_TRUE (first_cursor.has_value ());
    const auto sep = first_cursor->value.rfind (':');
    ASSERT_NE (sep, std::string::npos);
    const auto snapshot_id = first_cursor->value.substr (0, sep);

    EXPECT_TRUE (std::holds_alternative<store_scan_expired_t> (
      store.scan ({prefix, store_scan_cursor_t{snapshot_id + ":0"}, 1u}).result ().value ()));
    EXPECT_TRUE (std::holds_alternative<store_scan_expired_t> (
      store.scan ({prefix, store_scan_cursor_t{snapshot_id + ":2"}, 1u}).result ().value ()));

    const auto second_page = store.scan ({prefix, first_cursor, 1u}).result ().value ();
    ASSERT_TRUE (std::holds_alternative<store_scan_page_t> (second_page));
    const auto &page = std::get<store_scan_page_t> (second_page);
    EXPECT_FALSE (page.next_cursor.has_value ());
    ASSERT_EQ (page.items.size (), 1u);
    EXPECT_EQ (page.items[0].key.value, prefix + "b");
}

TEST (InMemoryLocationStoreSpec, NewInstanceAtLaterWallClockIssuesHigherOwnerLeaseGeneration)
{
    auto first_store = detail::in_memory_location_store_access_t::create (
      [] {
          return std::chrono::system_clock::time_point{
            std::chrono::milliseconds{1'700'000'000'000}};
      },
      [] { return std::chrono::steady_clock::time_point{}; }, true);
    runtime::provider_location_repository_t first_repo (*first_store);
    const auto first_claim =
      first_repo.claim_owner_lease ("owner-1", std::chrono::seconds{30}).result ().value ();
    ASSERT_TRUE (std::holds_alternative<owner_lease_claimed_t> (first_claim));
    const auto first_gen = std::get<owner_lease_claimed_t> (first_claim).token.lease_generation;

    auto second_store = detail::in_memory_location_store_access_t::create (
      [first_gen] {
          return std::chrono::system_clock::time_point{
            std::chrono::milliseconds{static_cast<std::int64_t> (first_gen + 100)}};
      },
      [] { return std::chrono::steady_clock::time_point{}; }, true);
    runtime::provider_location_repository_t second_repo (*second_store);
    const auto second_claim =
      second_repo.claim_owner_lease ("owner-1", std::chrono::seconds{30}).result ().value ();
    ASSERT_TRUE (std::holds_alternative<owner_lease_claimed_t> (second_claim));
    const auto second_gen = std::get<owner_lease_claimed_t> (second_claim).token.lease_generation;
    EXPECT_GT (second_gen, first_gen);
}

} // namespace zlink::framework::test
