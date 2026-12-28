/* SPDX-License-Identifier: Elastic-2.0 */
#include "fake_etcd.hpp"
#include "../../../tests/support/location_reclaim_clock.hpp"
#include "../../../tests/support/provider_location_repository_test_access.hpp"
#include "runtime/locations/authority_key_codec.hpp"

#include <gtest/gtest.h>

#include <atomic>
#include <future>
#include <semaphore>

#if defined(ZLINK_FRAMEWORK_TEST_CREATION_PROBE)
namespace zlink::framework::etcd
{
extern std::atomic<bool> expire_before_metadata_read;
extern thread_local std::chrono::milliseconds next_write_timeout;
}
#endif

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

struct queued_writes_t
{
    std::promise<void> entered;
    std::promise<void> resume;
    std::future<void> gate = resume.get_future ();
    std::atomic<int> applies{0};
    fake_etcd_t backend;
    etcd_location_store_t store{backend.options ()};

    task_t<store_write_result_t> start (fake_etcd_t::txn_fault_t observe = {})
    {
        backend.txn_fault = [this, observe = std::move (observe)] (
                              auto *context, const auto &request, auto *response) {
            if (applying (request) && ++applies == 1) {
                entered.set_value ();
                gate.wait ();
            } else if (applies && observe)
                return observe (context, request, response);
            return backend.transact (request, response);
        };
        auto seed = store.write ({{}, {store_add_t{{"seed"}, 1}}});
        if (entered.get_future ().wait_for (3s) != std::future_status::ready) {
            resume.set_value ();
            throw std::runtime_error ("First apply did not start");
        }
        return seed;
    }
};

TEST (EtcdCounterTransaction, PayloadFailuresAreLocalToReaders)
{
    for (std::string_view damage : {"missing", "length", "revision"}) {
        SCOPED_TRACE (damage);
        std::atomic<int> reads{0};
        queued_writes_t batch;
        auto &backend = batch.backend;
        auto &store = batch.store;
        backend.record ("g", "1");
        backend.record ("x", "1");
        backend.record ("bad", "01");
        const auto version =
          std::get<store_found_t> (store.read ({"x"}).result ().value ()).value.version;
        auto seed = batch.start ([&] (auto *, const auto &request, auto *response) {
            auto status = backend.transact (request, response);
            if (!applying (request) && !historical (request))
                ++reads;
            if (historical (request)) {
                for (int i = 0; i < request.success_size (); ++i) {
                    if (request.success (i).request_range ().key () != key ("test", 'p', "x"))
                        continue;
                    auto *range = response->mutable_responses (i)->mutable_response_range ();
                    if (damage == "missing")
                        range->clear_kvs ();
                    else if (damage == "length")
                        range->mutable_kvs (0)->set_value ("12");
                    else
                        range->mutable_kvs (0)->set_mod_revision (1);
                }
            }
            return status;
        });
        auto version_only =
          store.write ({{store_version_condition_t{{"x"}, version}}, {store_add_t{{"y"}, 1}}});
        auto sum =
          store.write ({{store_sum_at_most_condition_t{{{"x"}}, 1, 3}}, {store_add_t{{"z"}, 1}}});
        auto value = store.write (
          {{store_value_condition_t{{"x"}, {std::byte{'1'}}}}, {store_add_t{{"v"}, 1}}});
        auto different_length =
          store.write ({{store_value_condition_t{{"x"}, {std::byte{'1'}, std::byte{'2'}}}},
                        {store_add_t{{"w"}, 1}}});
        auto add = store.write ({{store_missing_condition_t{{"g"}}}, {store_add_t{{"x"}, 1}}});
        auto later = store.write ({{}, {store_add_t{{"bad"}, 1}, store_add_t{{"x"}, 1}}});
        batch.resume.set_value ();
        ASSERT_TRUE (seed.result ());
        for (auto *task : {&add, &sum, &value, &later}) {
            EXPECT_THROW (task->result ().value (), framework_exception_t);
            if (!task->result ())
                EXPECT_EQ (task->result ().error_kind (), framework_error_kind_t::internal_failure);
        }
        EXPECT_TRUE (
          std::holds_alternative<store_write_applied_t> (version_only.result ().value ()));
        EXPECT_TRUE (
          std::holds_alternative<store_write_conflict_t> (different_length.result ().value ()));
        EXPECT_EQ (reads.load (), 1);
    }
}

TEST (EtcdCounterTransaction, MetadataFailuresAreLocalToReaders)
{
    queued_writes_t batch;
    batch.backend.record ("g", "1");
    batch.backend.put (key ("test", 'm', "x"), "invalid");
    auto seed = batch.start ();
    auto reader = batch.store.write ({{store_missing_condition_t{{"g"}}}, {store_add_t{{"x"}, 1}}});
    auto other = batch.store.write ({{}, {store_add_t{{"y"}, 1}}});
    batch.resume.set_value ();
    ASSERT_TRUE (seed.result ());
    EXPECT_THROW (reader.result ().value (), framework_exception_t);
    EXPECT_TRUE (std::holds_alternative<store_write_applied_t> (other.result ().value ()));
    EXPECT_EQ (batch.applies.load (), 2);
}

TEST (EtcdCounterTransaction, ExpiredValuesNeedOnlyMetadata)
{
    fake_etcd_t backend;
    backend.record ("x", "1", 1000);
    etcd_location_store_t store (backend.options ());
    auto result =
      store.write ({{store_value_condition_t{{"x"}, {std::byte{'1'}}}}, {store_add_t{{"y"}, 1}}})
        .result ();
    EXPECT_TRUE (std::holds_alternative<store_write_conflict_t> (result.value ()));
    EXPECT_EQ (backend.txn_calls.load (), 1);
}

TEST (EtcdCounterTransaction, IndependentConflictCompletesBeforeApply)
{
    for (bool lose_response : {false, true}) {
        SCOPED_TRACE (lose_response);
        std::atomic<int> applies{0};
        std::optional<task_t<store_write_result_t>> conflict;
        queued_writes_t batch;
        auto &backend = batch.backend;
        backend.record ("g", "1");
        auto seed = batch.start ([&] (auto *, const auto &request, auto *response) {
            if (applying (request) && ++applies == 1) {
                EXPECT_TRUE (conflict->await_ready ());
                if (lose_response) {
                    backend.transact (request, response);
                    return grpc::Status (grpc::StatusCode::UNAVAILABLE, "lost reply");
                }
                backend.erase (key ("test", 'm', "g"));
                backend.erase (key ("test", 'p', "g"));
                backend.record ("x", "2");
            }
            return backend.transact (request, response);
        });
        auto add = batch.store.write ({{}, {store_add_t{{"x"}, 1}}});
        conflict.emplace (batch.store.write (
          {{store_missing_condition_t{{"g"}}, store_sum_at_most_condition_t{{{"x"}}, 1, 10}},
           {store_add_t{{"y"}, 1}}}));
        batch.resume.set_value ();
        ASSERT_TRUE (seed.result ());
        if (lose_response)
            EXPECT_FALSE (add.result ());
        else
            EXPECT_TRUE (std::holds_alternative<store_write_applied_t> (add.result ().value ()));
        EXPECT_TRUE (std::holds_alternative<store_write_conflict_t> (conflict->result ().value ()));
        EXPECT_FALSE (backend.get (key ("test", 'p', "y")));
        EXPECT_EQ (applies.load (), lose_response ? 1 : 2);
    }
}

#if defined(ZLINK_FRAMEWORK_TEST_CREATION_PROBE)
TEST (EtcdCounterTransaction, MetadataReadIncludesOnlyActiveWrites)
{
    std::atomic<int> reads{0};
    queued_writes_t batch;
    auto seed = batch.start ([&] (auto *, const auto &request, auto *response) {
        if (!applying (request)) {
            ++reads;
            EXPECT_EQ (request.success_size (), 2);
            for (const auto &op : request.success ())
                EXPECT_NE (op.request_range ().key (), key ("test", 'm', "old"));
        }
        return batch.backend.transact (request, response);
    });
    auto old = batch.store.write ({{}, {store_add_t{{"old"}, 1}}});
    auto fresh = batch.store.write ({{}, {store_add_t{{"fresh"}, 1}}});
    expire_before_metadata_read = true;
    batch.resume.set_value ();
    ASSERT_TRUE (seed.result ());
    EXPECT_FALSE (old.result ());
    EXPECT_TRUE (std::holds_alternative<store_write_applied_t> (fresh.result ().value ()));
    EXPECT_EQ (reads.load (), 1);
    EXPECT_FALSE (expire_before_metadata_read.load ());
}
#endif

TEST (EtcdCounterTransaction, SharedAddsRetryOnlyUnsettledWrites)
{
    fake_etcd_t backend;
    backend.record ("bad", "01");
    backend.record ("guard", "1");
    etcd_location_store_t store (backend.options ());
    std::promise<void> entered;
    std::promise<void> resume;
    auto gate = resume.get_future ();
    std::atomic<int> applies{0};
    backend.txn_fault = [&] (auto *, const auto &request, auto *response) {
        if (applying (request)) {
            const auto attempt = ++applies;
            if (attempt == 1) {
                entered.set_value ();
                gate.wait ();
            } else if (attempt == 2) {
                EXPECT_EQ (request.success_size (), 2);
                backend.record ("capacity", "0");
                backend.record ("guard", "0");
            }
        }
        return backend.transact (request, response);
    };
    auto first = store.write ({{}, {store_add_t{{"seed"}, 1}}});
    if (entered.get_future ().wait_for (3s) != std::future_status::ready) {
        resume.set_value ();
        FAIL () << "First apply did not start";
    }
    auto add = store.write ({{}, {store_add_t{{"capacity"}, 2}}});
    auto conflict = store.write (
      {{store_sum_at_most_condition_t{{{"guard"}}, 1, 1}}, {store_add_t{{"excluded"}, 1}}});
    auto corrupt = store.write ({{}, {store_add_t{{"bad"}, 1}}});
    auto dependent = store.write (
      {{store_sum_at_most_condition_t{{{"capacity"}}, 1, 3}}, {store_add_t{{"capacity"}, 1}}});
    auto last = store.write ({{}, {store_add_t{{"capacity"}, 3}}});
    auto separate =
      store.write ({{store_missing_condition_t{{"capacity"}}}, {store_add_t{{"other"}, 1}}});
    resume.set_value ();
    for (auto *task : {&first, &add, &dependent, &last})
        EXPECT_TRUE (std::holds_alternative<store_write_applied_t> (task->result ().value ()));
    EXPECT_TRUE (std::holds_alternative<store_write_conflict_t> (conflict.result ().value ()));
    EXPECT_TRUE (std::holds_alternative<store_write_corrupt_t> (corrupt.result ().value ()));
    EXPECT_TRUE (std::holds_alternative<store_write_conflict_t> (separate.result ().value ()));
    EXPECT_EQ (applies.load (), 3);
    EXPECT_FALSE (backend.get (key ("test", 'p', "excluded")));
    const auto payload = backend.get (key ("test", 'p', "capacity"));
    ASSERT_TRUE (payload);
    EXPECT_EQ (payload->value (), "6");
}
TEST (EtcdCounterTransaction, LostApplyFailsAcceptedAndDependentResults)
{
    fake_etcd_t backend;
    etcd_location_store_t store (backend.options ());
    std::promise<void> entered;
    std::promise<void> resume;
    auto gate = resume.get_future ();
    std::atomic<int> applies{0};
    backend.txn_fault = [&] (auto *, const auto &request, auto *response) {
        if (applying (request)) {
            if (++applies == 1) {
                entered.set_value ();
                gate.wait ();
            } else {
                backend.transact (request, response);
                return grpc::Status (grpc::StatusCode::UNAVAILABLE, "lost reply");
            }
        }
        return backend.transact (request, response);
    };
    auto first = store.write ({{}, {store_add_t{{"seed"}, 1}}});
    if (entered.get_future ().wait_for (3s) != std::future_status::ready) {
        resume.set_value ();
        FAIL () << "First apply did not start";
    }
    auto add = store.write ({{}, {store_add_t{{"capacity"}, 2}}});
    auto dependent = store.write (
      {{store_sum_at_most_condition_t{{{"capacity"}}, 1, 2}}, {store_add_t{{"excluded"}, 1}}});
    auto last = store.write ({{}, {store_add_t{{"capacity"}, 3}}});
    resume.set_value ();
    ASSERT_TRUE (first.result ());
    EXPECT_FALSE (add.result ());
    EXPECT_FALSE (dependent.result ());
    EXPECT_FALSE (last.result ());
    EXPECT_EQ (applies.load (), 2);
}

TEST (EtcdCounterTransaction, PutBypassesBlockedAdd)
{
    queued_writes_t batch;
    auto first = batch.start ();
    auto put = batch.store.write ({{}, {store_put_t{{"lease"}, {std::byte{'1'}}, {}}}});
    const auto completed = put.result_for (1s);
    batch.resume.set_value ();
    ASSERT_TRUE (completed);
    EXPECT_TRUE (std::holds_alternative<store_write_applied_t> (completed->value ()));
    EXPECT_TRUE (std::holds_alternative<store_write_applied_t> (first.result ().value ()));
}

TEST (EtcdCounterTransaction, IncompatibleAddsUseSeparateTransactions)
{
    queued_writes_t batch;
    auto first = batch.start ();
    auto mixed = batch.store.write (
      {{}, {store_add_t{{"count"}, 1}, store_put_t{{"x"}, {std::byte{'1'}}, {}}}});
    auto dependent =
      batch.store.write ({{store_missing_condition_t{{"x"}}}, {store_add_t{{"count"}, 1}}});
    batch.resume.set_value ();
    EXPECT_TRUE (std::holds_alternative<store_write_applied_t> (first.result ().value ()));
    EXPECT_TRUE (std::holds_alternative<store_write_conflict_t> (dependent.result ().value ()));
    EXPECT_TRUE (std::holds_alternative<store_write_applied_t> (mixed.result ().value ()));
    EXPECT_EQ (batch.applies.load (), 2);
}

#if defined(ZLINK_FRAMEWORK_TEST_CREATION_PROBE)
TEST (EtcdCounterTransaction, QueuedAddHonorsItsDeadline)
{
    queued_writes_t batch;
    auto first = batch.start ();
    next_write_timeout = 200ms;
    const auto start = std::chrono::steady_clock::now ();
    auto early = batch.store.write ({{}, {store_add_t{{"count"}, 10}}});
    auto later = batch.store.write ({{}, {store_add_t{{"count"}, 1}}});
    const auto completed = early.result_for (300ms);
    const auto elapsed = std::chrono::steady_clock::now () - start;
    EXPECT_FALSE (first.result_for (0ms));
    EXPECT_FALSE (later.result_for (0ms));
    batch.resume.set_value ();

    EXPECT_TRUE (std::holds_alternative<store_write_applied_t> (first.result ().value ()));
    EXPECT_TRUE (std::holds_alternative<store_write_applied_t> (later.result ().value ()));
    ASSERT_TRUE (completed);
    EXPECT_GE (elapsed, 200ms);
    EXPECT_FALSE (*completed);
    EXPECT_EQ (completed->error_kind (), framework_error_kind_t::internal_failure);
    const auto payload = batch.backend.get (key ("test", 'p', "count"));
    ASSERT_TRUE (payload);
    EXPECT_EQ (payload->value (), "1");
}
#endif

TEST (EtcdCounterTransaction, SharedApplyHonorsEachDeadline)
{
    std::binary_semaphore entered (0), resume (0);
    std::atomic<int> applies{0};
    fake_etcd_t backend;
    auto options = backend.options ();
    options.operation_timeout = 800ms;
    etcd_location_store_t store (options);
    backend.txn_fault = [&] (auto *, const auto &request, auto *response) {
        if (applying (request) && ++applies <= 2) {
            entered.release ();
            resume.acquire ();
        }
        return backend.transact (request, response);
    };
    auto first = store.write ({{}, {store_add_t{{"seed"}, 1}}});
    if (!entered.try_acquire_for (5s)) {
        resume.release ();
        FAIL () << "First apply did not start";
    }
    const auto start = std::chrono::steady_clock::now ();
    auto early = store.write ({{}, {store_add_t{{"count"}, 10}}});
    EXPECT_FALSE (early.result_for (450ms));
    auto later = store.write ({{}, {store_add_t{{"count"}, 1}}});
    resume.release ();
    if (!entered.try_acquire_for (300ms)) {
        resume.release ();
        FAIL () << "Shared apply did not start";
    }
    const auto completed = early.result_for (650ms);
    const auto elapsed = std::chrono::steady_clock::now () - start;
    EXPECT_FALSE (later.result_for (0ms));
    resume.release ();

    EXPECT_TRUE (std::holds_alternative<store_write_applied_t> (first.result ().value ()));
    EXPECT_TRUE (std::holds_alternative<store_write_applied_t> (later.result ().value ()));
    ASSERT_TRUE (completed);
    EXPECT_GE (elapsed, options.operation_timeout);
    EXPECT_LT (elapsed, options.operation_timeout + 300ms);
    EXPECT_FALSE (*completed);
    EXPECT_EQ (completed->error_kind (), framework_error_kind_t::internal_failure);
    EXPECT_EQ (early.result ().exception (), completed->exception ());
    EXPECT_EQ (applies.load (), 2);
    const auto payload = backend.get (key ("test", 'p', "count"));
    ASSERT_TRUE (payload);
    EXPECT_EQ (payload->value (), "11");
}

TEST (EtcdCounterTransaction, ExpiredQueuedAddDoesNotChangeLaterSum)
{
    std::binary_semaphore first_entered (0), first_resume (0);
    std::binary_semaphore read_entered (0), read_resume (0);
    std::atomic<int> applies{0};
    std::atomic<bool> block_next_read{false};
    fake_etcd_t backend;
    auto options = backend.options ();
    options.operation_timeout = 1200ms;
    etcd_location_store_t store (options);
    backend.txn_fault = [&] (auto *, const auto &request, auto *response) {
        if (applying (request)) {
            if (++applies == 1) {
                first_entered.release ();
                first_resume.acquire ();
            }
        } else if (block_next_read.exchange (false, std::memory_order_acq_rel)) {
            read_entered.release ();
            read_resume.acquire ();
        }
        return backend.transact (request, response);
    };
    auto first = store.write ({{}, {store_add_t{{"seed"}, 1}}});
    if (!first_entered.try_acquire_for (5s)) {
        first_resume.release ();
        read_resume.release ();
        FAIL () << "First apply did not start";
    }
    auto expired = store.write ({{}, {store_add_t{{"capacity"}, 10}}});
    EXPECT_FALSE (expired.result_for (500ms));
    auto fresh = store.write (
      {{store_sum_at_most_condition_t{{{"capacity"}}, 1, 1}}, {store_add_t{{"capacity"}, 1}}});
    block_next_read.store (true, std::memory_order_release);
    first_resume.release ();
    if (!read_entered.try_acquire_for (5s)) {
        read_resume.release ();
        FAIL () << "Queued metadata read did not start";
    }
    const auto expired_result = expired.result_for (2s);
    EXPECT_FALSE (fresh.result_for (0ms));
    read_resume.release ();
    ASSERT_TRUE (expired_result);
    EXPECT_TRUE (std::holds_alternative<store_write_applied_t> (first.result ().value ()));
    EXPECT_FALSE (*expired_result);
    EXPECT_TRUE (std::holds_alternative<store_write_applied_t> (fresh.result ().value ()));
    EXPECT_EQ (applies.load (), 2);
    const auto payload = backend.get (key ("test", 'p', "capacity"));
    ASSERT_TRUE (payload);
    EXPECT_EQ (payload->value (), "1");
}
} // namespace
