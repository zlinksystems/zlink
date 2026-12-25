/* SPDX-License-Identifier: Elastic-2.0 */
#include "fake_etcd.hpp"
#include "../../../tests/support/location_reclaim_clock.hpp"
#include "../../../tests/support/provider_location_repository_test_access.hpp"
#include "runtime/locations/authority_key_codec.hpp"

#include <gtest/gtest.h>

#include <atomic>

namespace
{
using namespace zlink::framework;
using namespace zlink::framework::etcd;
using zlink::framework::runtime::provider_location_repository_test_access_t;
using namespace etcd_test;
using namespace std::chrono_literals;

TEST (EtcdCounterTransaction, AuthorityIsolationWaitsForBothClocksAndNewLeaseGeneration)
{
    fake_etcd_t backend;
    etcd_location_store_t store (backend.options ());
    zlink::framework::runtime::provider_location_repository_t repository (store);
    const location_reclaim_test_access_t release_clock;
    release_clock.bind (repository);
    const auto suffix = std::string (1, '\0') + "actor" + '\0' + "damaged";
    const store_key_t raw{"authority" + suffix};
    const store_key_t marker{"authority-isolation" + suffix};
    const auto claim = [&] (std::string owner) {
        return std::get<owner_lease_claimed_t> (
                 repository.claim_owner_lease (std::move (owner), 30s).result ().value ())
          .token;
    };
    const auto first = claim ("host");
    // This lease never acknowledges, so the removal waits after it is first seen expired.
    (void) claim ("other");
    ASSERT_TRUE (std::holds_alternative<store_write_applied_t> (
      store.write ({{}, {store_put_t{raw, {std::byte{'{'}}, {}}}}).result ().value ()));
    const auto failure =
      repository.read_authority (zlink::framework::runtime::actor_authority_key ("damaged"))
        .result ();
    ASSERT_FALSE (failure);
    ASSERT_EQ (failure.error_kind (), framework_error_kind_t::data_lost);
    ASSERT_TRUE (std::holds_alternative<owner_lease_renewed_t> (
      repository.renew_owner_lease (first, 30s).result ().value ()));
    provider_location_repository_test_access_t::wait_isolation_cleanup (repository);
    EXPECT_TRUE (std::holds_alternative<store_found_t> (store.read (marker).result ().value ()));
    EXPECT_TRUE (std::holds_alternative<store_found_t> (store.read (raw).result ().value ()));
    backend.clock (120000);
    const auto next = claim ("host");
    EXPECT_GT (next.lease_generation, first.lease_generation);
    provider_location_repository_test_access_t::wait_isolation_cleanup (repository);
    EXPECT_TRUE (std::holds_alternative<store_found_t> (store.read (raw).result ().value ()));
    release_clock.advance_monotonic (location_reclaim_test_access_t::default_wait);
    ASSERT_TRUE (std::holds_alternative<owner_lease_renewed_t> (
      repository.renew_owner_lease (next, 1min).result ().value ()));
    provider_location_repository_test_access_t::wait_isolation_cleanup (repository);
    EXPECT_TRUE (std::holds_alternative<store_found_t> (store.read (raw).result ().value ()));
    backend.clock (120000 + location_reclaim_test_access_t::default_wait.count ());
    ASSERT_TRUE (std::holds_alternative<owner_lease_renewed_t> (
      repository.renew_owner_lease (next, 1min).result ().value ()));
    provider_location_repository_test_access_t::wait_isolation_cleanup (repository);
    EXPECT_TRUE (std::holds_alternative<store_missing_t> (store.read (raw).result ().value ()));
    EXPECT_TRUE (std::holds_alternative<store_missing_t> (store.read (marker).result ().value ()));
    const auto acks =
      store.scan ({"authority-isolation-ack" + suffix + '\0', {}, 10}).result ().value ();
    EXPECT_TRUE (std::get<store_scan_page_t> (acks).items.empty ());
}

TEST (EtcdCounterTransaction, AddRereadsAfterRevisionComparisonFails)
{
    fake_etcd_t backend;
    backend.record ("capacity", "1");
    etcd_location_store_t store (backend.options ());

    std::atomic<int> applies{0};
    backend.txn_fault = [&] (auto *, const auto &request, auto *response) {
        if (applying (request) && applies++ == 0)
            backend.record ("capacity", "5");
        return backend.transact (request, response);
    };
    const auto result = store.write ({{}, {store_add_t{{"capacity"}, 1}}}).result ();
    ASSERT_TRUE (std::holds_alternative<store_write_applied_t> (result.value ()));
    EXPECT_EQ (applies.load (), 2);
    const auto payload = backend.get (key ("test", 'p', "capacity"));
    ASSERT_TRUE (payload);
    EXPECT_EQ (payload->value (), "6");
}

TEST (EtcdCounterTransaction, AddTreatsValueExpiringDuringCommitAsMissing)
{
    fake_etcd_t backend;
    backend.record ("capacity", "2", 1001);
    etcd_location_store_t store (backend.options ());

    std::atomic<int> applies{0};
    backend.txn_fault = [&] (auto *, const auto &request, auto *response) {
        if (applying (request) && applies++ == 0)
            backend.clock (1001);
        return backend.transact (request, response);
    };
    const auto result = store.write ({{}, {store_add_t{{"capacity"}, 1}}}).result ();
    const auto *applied = std::get_if<store_write_applied_t> (&result.value ());
    ASSERT_NE (applied, nullptr);
    EXPECT_EQ (applied->store_now, std::chrono::system_clock::time_point (1001ms));
    EXPECT_EQ (applies.load (), 2);
    const auto payload = backend.get (key ("test", 'p', "capacity"));
    ASSERT_TRUE (payload);
    EXPECT_EQ (payload->value (), "1");
}
} // namespace
