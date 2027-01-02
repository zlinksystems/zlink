/* SPDX-License-Identifier: Elastic-2.0 */
#include "../support/location_runtime_test_access.hpp"
#include "runtime/locations/in_memory_location_store.hpp"
#include "runtime/locations/location_runtime.hpp"

#include <gtest/gtest.h>

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <future>
#include <latch>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <thread>
#include <vector>

namespace
{
using namespace zlink::framework;
using namespace zlink::framework::runtime;

constexpr auto kAntiHangTimeout = std::chrono::seconds (30);

struct executor_saturator_t
{
    std::shared_ptr<offload_executor_t> executor = infrastructure_executor ();
    std::promise<void> release_promise;
    std::shared_future<void> release_future = release_promise.get_future ().share ();
    std::atomic_bool released{false};
    std::vector<std::promise<void>> done_promises;
    std::vector<std::future<void>> done_futures;

    void saturate ()
    {
        const auto workers = executor->max_worker_count ();
        ASSERT_GT (workers, 0u);
        auto entered = std::make_shared<std::latch> (static_cast<std::ptrdiff_t> (workers));
        done_promises.resize (workers);
        done_futures.reserve (workers);
        for (std::size_t i = 0; i < workers; ++i) {
            done_futures.push_back (done_promises[i].get_future ());
            auto release = release_future;
            auto *done = &done_promises[i];
            ASSERT_TRUE (executor->try_submit_internal ([entered, release, done] {
                entered->count_down ();
                release.wait ();
                done->set_value ();
            }));
        }
        entered->wait ();
    }

    void release ()
    {
        if (!released.exchange (true)) {
            release_promise.set_value ();
            for (auto &f : done_futures)
                f.wait ();
        }
    }

    ~executor_saturator_t () { release (); }
};

class counting_renew_store_t : public in_memory_location_repository_t
{
  public:
    task_t<owner_lease_renew_result_t> renew_owner_lease (location_owner_token_t token,
                                                          std::chrono::milliseconds ttl) override
    {
        auto result =
          co_await in_memory_location_repository_t::renew_owner_lease (std::move (token), ttl);
        {
            std::lock_guard lock (_mutex);
            ++_renew_count;
            _cv.notify_all ();
        }
        co_return result;
    }

    int renew_count () const
    {
        std::lock_guard lock (_mutex);
        return _renew_count;
    }

    bool wait_for_renews (int target, std::chrono::steady_clock::duration timeout) const
    {
        std::unique_lock lock (_mutex);
        return _cv.wait_for (lock, timeout, [&] { return _renew_count >= target; });
    }

  private:
    mutable std::mutex _mutex;
    mutable std::condition_variable _cv;
    int _renew_count = 0;
};

class blocking_renew_store_t : public in_memory_location_repository_t
{
  public:
    task_t<owner_lease_renew_result_t> renew_owner_lease (location_owner_token_t token,
                                                          std::chrono::milliseconds ttl) override
    {
        static_cast<void> (token);
        static_cast<void> (ttl);
        auto completion = std::make_shared<task_completion_source_t<owner_lease_renew_result_t>> ();
        {
            std::lock_guard lock (_mutex);
            _blocked.push_back (completion);
            _cv.notify_all ();
        }
        return completion->task ();
    }

    bool wait_for_blocked_renew (std::chrono::steady_clock::duration timeout) const
    {
        std::unique_lock lock (_mutex);
        return _cv.wait_for (lock, timeout, [&] { return !_blocked.empty (); });
    }

    void unblock_all ()
    {
        std::vector<std::shared_ptr<task_completion_source_t<owner_lease_renew_result_t>>> pending;
        {
            std::lock_guard lock (_mutex);
            pending.swap (_blocked);
        }
        for (auto &c : pending) {
            c->complete (result_t<owner_lease_renew_result_t>::failure (
              framework_error_kind_t::unavailable, "unblocked for test teardown"));
        }
    }

  private:
    mutable std::mutex _mutex;
    mutable std::condition_variable _cv;
    std::vector<std::shared_ptr<task_completion_source_t<owner_lease_renew_result_t>>> _blocked;
};

location_options_t fast_lease_options ()
{
    location_options_t options;
    options.owner_lease_renew_interval = std::chrono::milliseconds (40);
    options.owner_lease_renew_timeout = std::chrono::milliseconds (500);
    options.owner_lease_ttl = std::chrono::seconds (5);
    return options;
}

TEST (ZLinkFrameworkLocationRuntimeLeaseIsolation,
      LeaseRenewalReachesStoreWhenSharedInfrastructureExecutorIsSaturated)
{
    counting_renew_store_t store;
    location_runtime_t runtime (store, fast_lease_options (), "owner-lease-iso-saturated");
    runtime.start (zlink::routing_id_t::from ("lease-iso-saturated"));
    ASSERT_TRUE (runtime.owner_lease_healthy ());
    const auto baseline_obs = runtime.owner_lease_observation ();
    const auto baseline_renews = store.renew_count ();

    executor_saturator_t saturator;
    saturator.saturate ();

    // A non-blocking lane post (e.g. Store observation or execution update) schedules drain on the
    // lane's executor. If the lane shares infrastructure_executor(), this stalls all lease turns.
    ASSERT_TRUE (location_runtime_test_access_t::lane (runtime).try_post ([] {}));

    // Renewal must reach the Store and settle even while every shared worker is blocked.
    const bool renewed = store.wait_for_renews (baseline_renews + 2, kAntiHangTimeout);
    bool settled = false;
    if (renewed) {
        const auto deadline = std::chrono::steady_clock::now () + kAntiHangTimeout;
        while (std::chrono::steady_clock::now () < deadline) {
            if (runtime.owner_lease_observation () > baseline_obs
                && runtime.owner_lease_healthy ()) {
                settled = true;
                break;
            }
            std::this_thread::sleep_for (std::chrono::milliseconds (10));
        }
    }

    saturator.release ();
    runtime.stop ();

    EXPECT_TRUE (renewed);
    EXPECT_TRUE (settled);
}

TEST (ZLinkFrameworkLocationRuntimeLeaseIsolation,
      BlockedDescriptorRepublishDoesNotDelaySubsequentLeaseRenewals)
{
    counting_renew_store_t store;
    location_runtime_t runtime (store, fast_lease_options (), "owner-lease-iso-repub");
    runtime.configure_host (true);

    std::atomic_int publish_calls{0};
    std::promise<void> second_publish_entered;
    auto second_publish_entered_future = second_publish_entered.get_future ();
    auto blocked_publish = std::make_shared<task_completion_source_t<bool>> ();

    runtime
      .set_descriptor_publisher ([&] (location_write_intent_t, std::stop_token,
                                      std::chrono::steady_clock::time_point) -> task_t<bool> {
          const int call = ++publish_calls;
          if (call == 1)
              return task_t<bool> (result_t<bool>::success (true));
          if (call == 2)
              second_publish_entered.set_value ();
          return blocked_publish->task ();
      })
      .result ()
      .value ();

    runtime.start (zlink::routing_id_t::from ("lease-iso-repub"));
    // Complete initial startup publication so _published_descriptors becomes true.
    ASSERT_TRUE (runtime
                   .republish_descriptors (location_write_intent_t::new_claim, {},
                                           std::chrono::steady_clock::now () + kAntiHangTimeout)
                   .result ()
                   .value ()
                   .has_value ());
    ASSERT_EQ (publish_calls.load (), 1);

    // Force a new claim generation (unpublished) so heartbeat_accept triggers heartbeat_publish.
    const auto old_token = runtime.current_owner_token ();
    ASSERT_TRUE (old_token.has_value ());
    const auto now_sys = std::chrono::system_clock::now ();
    const location_owner_token_t new_token{old_token->owner_id, old_token->lease_generation + 1};
    ASSERT_TRUE (store.claim_owner_lease (new_token.owner_id, std::chrono::seconds (5))
                   .result ()
                   .has_value ());
    location_runtime_test_access_t::accept (runtime, new_token, now_sys + std::chrono::seconds (5),
                                            now_sys, std::chrono::steady_clock::now (), false);

    // Wait for async heartbeat_publish to enter and block.
    ASSERT_EQ (second_publish_entered_future.wait_for (kAntiHangTimeout),
               std::future_status::ready);

    // While descriptor republish is blocked, subsequent lease renewals must still reach the Store.
    const int before = store.renew_count ();
    const bool renewed_while_blocked = store.wait_for_renews (before + 2, kAntiHangTimeout);

    blocked_publish->complete (result_t<bool>::success (true));
    runtime.stop ();

    EXPECT_TRUE (renewed_while_blocked);
}

TEST (ZLinkFrameworkLocationRuntimeLeaseIsolation,
      BlockedPostRenewalCallbacksDoNotDelaySubsequentLeaseRenewals)
{
    counting_renew_store_t store;
    location_runtime_t runtime (store, fast_lease_options (), "owner-lease-iso-callbacks");

    std::atomic_bool callback_signaled{false};
    std::promise<void> callback_entered;
    auto callback_entered_future = callback_entered.get_future ();
    std::promise<void> release_callback;
    auto release_future = release_callback.get_future ().share ();

    runtime
      .set_descriptor_renewal ([&] {
          if (!callback_signaled.exchange (true))
              callback_entered.set_value ();
          release_future.wait ();
      })
      .result ()
      .value ();

    runtime.start (zlink::routing_id_t::from ("lease-iso-callbacks"));
    ASSERT_EQ (callback_entered_future.wait_for (kAntiHangTimeout), std::future_status::ready);

    const int before = store.renew_count ();
    const bool renewed_while_blocked = store.wait_for_renews (before + 2, kAntiHangTimeout);

    release_callback.set_value ();
    runtime.stop ();

    EXPECT_TRUE (renewed_while_blocked);
}

TEST (ZLinkFrameworkLocationRuntimeLeaseIsolation,
      StaleAsyncRepublishDoesNotMarkNewerTokenPublishedAndWakesObservers)
{
    in_memory_location_repository_t store;
    location_runtime_t runtime (store, fast_lease_options (), "owner-lease-iso-stale");
    runtime.configure_host (true);

    std::atomic_int publish_calls{0};
    std::promise<void> stale_publish_entered;
    auto stale_publish_entered_future = stale_publish_entered.get_future ();
    auto stale_publish_gate = std::make_shared<task_completion_source_t<bool>> ();
    auto newer_publish_gate = std::make_shared<task_completion_source_t<bool>> ();

    runtime
      .set_descriptor_publisher ([&] (location_write_intent_t, std::stop_token,
                                      std::chrono::steady_clock::time_point) -> task_t<bool> {
          const int call = ++publish_calls;
          if (call == 1)
              return task_t<bool> (result_t<bool>::success (true));
          if (call == 2) {
              stale_publish_entered.set_value ();
              return stale_publish_gate->task ();
          }
          return newer_publish_gate->task ();
      })
      .result ()
      .value ();

    // Claim gen 1 and complete initial startup publication.
    runtime.renew_owner_lease_once ();
    ASSERT_TRUE (runtime
                   .republish_descriptors (location_write_intent_t::new_claim, {},
                                           std::chrono::steady_clock::now () + kAntiHangTimeout)
                   .result ()
                   .value ()
                   .has_value ());
    const auto gen1 = runtime.current_owner_token ();
    ASSERT_TRUE (gen1.has_value ());

    // Accept gen 2 (unpublished) -> starts async republish #2 for gen 2.
    const auto now_sys = std::chrono::system_clock::now ();
    const location_owner_token_t gen2{gen1->owner_id, gen1->lease_generation + 1};
    location_runtime_test_access_t::accept (runtime, gen2, now_sys + std::chrono::seconds (5),
                                            now_sys, std::chrono::steady_clock::now (), false);
    ASSERT_EQ (stale_publish_entered_future.wait_for (kAntiHangTimeout), std::future_status::ready);

    // While republish #2 (gen 2) is in flight, accept gen 3 (unpublished).
    const location_owner_token_t gen3{gen1->owner_id, gen1->lease_generation + 2};
    location_runtime_test_access_t::accept (runtime, gen3, now_sys + std::chrono::seconds (5),
                                            now_sys, std::chrono::steady_clock::now (), false);
    const auto obs_before_stale_finish = runtime.owner_lease_observation ();
    auto observer_wait = runtime.wait_for_owner_lease_change (obs_before_stale_finish);

    // Complete stale republish #2 (gen 2) with true.
    stale_publish_gate->complete (result_t<bool>::success (true));

    // Wait for follow-up republish #3 to start (proving #2 finished and coalescing fired).
    const auto deadline = std::chrono::steady_clock::now () + kAntiHangTimeout;
    while (publish_calls.load () < 3 && std::chrono::steady_clock::now () < deadline)
        std::this_thread::sleep_for (std::chrono::milliseconds (5));
    ASSERT_GE (publish_calls.load (), 3);

    // Gen 3 must NOT have been marked published by gen 2's stale completion.
    EXPECT_FALSE (location_runtime_test_access_t::snapshot (runtime)->published);

    // Complete republish #3 (gen 3) -> gen 3 becomes published and observers wake.
    newer_publish_gate->complete (result_t<bool>::success (true));
    while (!location_runtime_test_access_t::snapshot (runtime)->published
           && std::chrono::steady_clock::now () < deadline)
        std::this_thread::sleep_for (std::chrono::milliseconds (5));
    EXPECT_TRUE (location_runtime_test_access_t::snapshot (runtime)->published);
    EXPECT_TRUE (observer_wait.result_for (kAntiHangTimeout).has_value ());
    runtime.stop ();
}

TEST (ZLinkFrameworkLocationRuntimeLeaseIsolation,
      ConcurrentRepublishRequestCoalescesAndRetriesAfterFailure)
{
    in_memory_location_repository_t store;
    location_runtime_t runtime (store, fast_lease_options (), "owner-lease-iso-coalesce");
    runtime.configure_host (true);

    std::atomic_int publish_calls{0};
    std::promise<void> call2_entered;
    auto call2_entered_future = call2_entered.get_future ();
    auto call2_gate = std::make_shared<task_completion_source_t<bool>> ();
    std::promise<void> call3_entered;
    auto call3_entered_future = call3_entered.get_future ();
    std::atomic_bool allow_success{false};

    runtime
      .set_descriptor_publisher ([&] (location_write_intent_t, std::stop_token,
                                      std::chrono::steady_clock::time_point) -> task_t<bool> {
          const int call = ++publish_calls;
          if (call == 1)
              return task_t<bool> (result_t<bool>::success (true));
          if (call == 2) {
              call2_entered.set_value ();
              return call2_gate->task ();
          }
          if (call == 3) {
              call3_entered.set_value ();
              return task_t<bool> (result_t<bool>::success (false));
          }
          return task_t<bool> (result_t<bool>::success (allow_success.load ()));
      })
      .result ()
      .value ();

    runtime.renew_owner_lease_once ();
    ASSERT_TRUE (runtime
                   .republish_descriptors (location_write_intent_t::new_claim, {},
                                           std::chrono::steady_clock::now () + kAntiHangTimeout)
                   .result ()
                   .value ()
                   .has_value ());
    const auto gen1 = runtime.current_owner_token ();
    ASSERT_TRUE (gen1.has_value ());

    const auto now_sys = std::chrono::system_clock::now ();
    const location_owner_token_t gen2{gen1->owner_id, gen1->lease_generation + 1};
    // First unpublished accept starts call #2.
    location_runtime_test_access_t::accept (runtime, gen2, now_sys + std::chrono::seconds (5),
                                            now_sys, std::chrono::steady_clock::now (), false);
    ASSERT_EQ (call2_entered_future.wait_for (kAntiHangTimeout), std::future_status::ready);

    // Second unpublished renewal while call #2 is still running must coalesce into a follow-up run.
    location_runtime_test_access_t::accept (runtime, gen2, now_sys + std::chrono::seconds (5),
                                            now_sys, std::chrono::steady_clock::now (), true);

    // Fail call #2 -> coalesced call #3 must start automatically (not skipped).
    call2_gate->complete (result_t<bool>::success (false));
    ASSERT_EQ (call3_entered_future.wait_for (kAntiHangTimeout), std::future_status::ready);

    // Wait for call #3 (which also failed) to finish draining before triggering next renewal retry.
    const auto deadline = std::chrono::steady_clock::now () + kAntiHangTimeout;
    while (location_runtime_test_access_t::pending_store_operations (runtime) > 0
           && std::chrono::steady_clock::now () < deadline)
        std::this_thread::sleep_for (std::chrono::milliseconds (5));
    EXPECT_FALSE (location_runtime_test_access_t::snapshot (runtime)->published);

    // Next renewal must retry after failure and succeed.
    allow_success.store (true);
    location_runtime_test_access_t::accept (runtime, gen2, now_sys + std::chrono::seconds (5),
                                            now_sys, std::chrono::steady_clock::now (), true);
    while (!location_runtime_test_access_t::snapshot (runtime)->published
           && std::chrono::steady_clock::now () < deadline)
        std::this_thread::sleep_for (std::chrono::milliseconds (5));
    EXPECT_TRUE (location_runtime_test_access_t::snapshot (runtime)->published);
    EXPECT_GE (publish_calls.load (), 4);
    runtime.stop ();
}

TEST (ZLinkFrameworkLocationRuntimeLeaseIsolation,
      StopDoesNotWaitIndefinitelyForBlockedProviderAndJoinsDedicatedThread)
{
    blocking_renew_store_t store;
    auto runtime =
      std::make_unique<location_runtime_t> (store, fast_lease_options (), "owner-lease-iso-stop");
    runtime->start (zlink::routing_id_t::from ("lease-iso-stop"));

    ASSERT_TRUE (store.wait_for_blocked_renew (kAntiHangTimeout));

    // Closing the runtime must not wait indefinitely for the blocked renew_owner_lease provider.
    auto stopped = std::async (std::launch::async, [&] {
        runtime->stop ();
        runtime.reset ();
    });
    const auto status = stopped.wait_for (kAntiHangTimeout);
    store.unblock_all ();
    EXPECT_EQ (status, std::future_status::ready);
    if (status == std::future_status::ready)
        stopped.get ();
}


TEST (ZLinkFrameworkLocationRuntimeLeaseIsolation,
      ClearingRenewalCallbacksWaitsForInFlightCallbackAndPreventsFurtherCalls)
{
    in_memory_location_repository_t store;
    location_runtime_t runtime (store, fast_lease_options (), "owner-lease-iso-clear-cb");
    runtime.configure_host (true);
    runtime
      .set_descriptor_publisher ([] (location_write_intent_t, std::stop_token,
                                     std::chrono::steady_clock::time_point) -> task_t<bool> {
          return task_t<bool> (result_t<bool>::success (true));
      })
      .result ()
      .value ();

    runtime.renew_owner_lease_once ();
    ASSERT_TRUE (runtime
                   .republish_descriptors (location_write_intent_t::new_claim, {},
                                           std::chrono::steady_clock::now () + kAntiHangTimeout)
                   .result ()
                   .value ()
                   .has_value ());
    const auto token = runtime.current_owner_token ();
    ASSERT_TRUE (token.has_value ());

    std::atomic_int desc_calls{0};
    std::promise<void> desc_entered;
    auto desc_entered_future = desc_entered.get_future ();
    std::promise<void> desc_release;
    auto desc_release_future = desc_release.get_future ().share ();

    std::atomic_int res_calls{0};
    std::promise<void> res_entered;
    auto res_entered_future = res_entered.get_future ();
    std::promise<void> res_release;
    auto res_release_future = res_release.get_future ().share ();

    runtime
      .set_descriptor_renewal ([&] {
          if (++desc_calls == 1) {
              desc_entered.set_value ();
              desc_release_future.wait ();
          }
      })
      .result ()
      .value ();
    runtime
      .set_unconfirmed_reservation_renewal ([&] {
          if (++res_calls == 1) {
              res_entered.set_value ();
              res_release_future.wait ();
          }
      })
      .result ()
      .value ();

    const auto now_sys = std::chrono::system_clock::now ();
    location_runtime_test_access_t::accept (runtime, *token, now_sys + std::chrono::seconds (5),
                                            now_sys, std::chrono::steady_clock::now (), true);
    ASSERT_EQ (desc_entered_future.wait_for (kAntiHangTimeout), std::future_status::ready);

    auto clear_desc = runtime.set_descriptor_renewal ({});
    auto clear_res = runtime.set_unconfirmed_reservation_renewal ({});

    // Neither clear may return while the in-flight callback is still blocked.
    EXPECT_FALSE (clear_desc.result_for (std::chrono::milliseconds (50)).has_value ());
    EXPECT_FALSE (clear_res.result_for (std::chrono::milliseconds (50)).has_value ());

    desc_release.set_value ();
    ASSERT_EQ (res_entered_future.wait_for (kAntiHangTimeout), std::future_status::ready);
    EXPECT_FALSE (clear_res.result_for (std::chrono::milliseconds (50)).has_value ());

    res_release.set_value ();
    ASSERT_TRUE (clear_desc.result_for (kAntiHangTimeout).has_value ());
    clear_desc.result ().value ();
    ASSERT_TRUE (clear_res.result_for (kAntiHangTimeout).has_value ());
    clear_res.result ().value ();

    // A subsequent renewal must not invoke either cleared callback.
    location_runtime_test_access_t::accept (runtime, *token, now_sys + std::chrono::seconds (5),
                                            now_sys, std::chrono::steady_clock::now (), true);
    const auto deadline = std::chrono::steady_clock::now () + kAntiHangTimeout;
    while (location_runtime_test_access_t::pending_store_operations (runtime) > 0
           && std::chrono::steady_clock::now () < deadline)
        std::this_thread::sleep_for (std::chrono::milliseconds (5));
    EXPECT_EQ (desc_calls.load (), 1);
    EXPECT_EQ (res_calls.load (), 1);
    runtime.stop ();
}

TEST (ZLinkFrameworkLocationRuntimeLeaseIsolation, NewTokenWhileDrainingStillPublishesDescriptors)
{
    in_memory_location_repository_t store;
    location_runtime_t runtime (store, fast_lease_options (), "owner-lease-iso-drain-pub");
    runtime.configure_host (true);

    std::atomic_int publish_calls{0};
    runtime
      .set_descriptor_publisher ([&] (location_write_intent_t, std::stop_token,
                                      std::chrono::steady_clock::time_point) -> task_t<bool> {
          ++publish_calls;
          return task_t<bool> (result_t<bool>::success (true));
      })
      .result ()
      .value ();

    runtime.renew_owner_lease_once ();
    ASSERT_TRUE (runtime
                   .republish_descriptors (location_write_intent_t::new_claim, {},
                                           std::chrono::steady_clock::now () + kAntiHangTimeout)
                   .result ()
                   .value ()
                   .has_value ());
    const auto gen1 = runtime.current_owner_token ();
    ASSERT_TRUE (gen1.has_value ());
    ASSERT_EQ (publish_calls.load (), 1);

    runtime.set_draining (true);

    const auto now_sys = std::chrono::system_clock::now ();
    const location_owner_token_t gen2{gen1->owner_id, gen1->lease_generation + 1};
    location_runtime_test_access_t::accept (runtime, gen2, now_sys + std::chrono::seconds (5),
                                            now_sys, std::chrono::steady_clock::now (), false);

    const auto deadline = std::chrono::steady_clock::now () + kAntiHangTimeout;
    while (!location_runtime_test_access_t::snapshot (runtime)->published
           && std::chrono::steady_clock::now () < deadline)
        std::this_thread::sleep_for (std::chrono::milliseconds (5));
    EXPECT_TRUE (location_runtime_test_access_t::snapshot (runtime)->published);
    EXPECT_GE (publish_calls.load (), 2);
    runtime.stop ();
}

TEST (ZLinkFrameworkLocationRuntimeLeaseIsolation,
      PostRenewalCallbackExceptionIsRecordedAndDoesNotSkipSubsequentCallbacks)
{
    in_memory_location_repository_t store;
    location_runtime_t runtime (store, fast_lease_options (), "owner-lease-iso-cb-throw");
    runtime.configure_host (true);
    runtime
      .set_descriptor_publisher ([] (location_write_intent_t, std::stop_token,
                                     std::chrono::steady_clock::time_point) -> task_t<bool> {
          return task_t<bool> (result_t<bool>::success (true));
      })
      .result ()
      .value ();

    runtime.renew_owner_lease_once ();
    ASSERT_TRUE (runtime
                   .republish_descriptors (location_write_intent_t::new_claim, {},
                                           std::chrono::steady_clock::now () + kAntiHangTimeout)
                   .result ()
                   .value ()
                   .has_value ());
    const auto token = runtime.current_owner_token ();
    ASSERT_TRUE (token.has_value ());

    std::atomic_int res_calls{0};
    runtime.set_descriptor_renewal ([] { throw std::runtime_error ("descriptor-renewal-boom"); })
      .result ()
      .value ();
    runtime.set_unconfirmed_reservation_renewal ([&] { ++res_calls; }).result ().value ();

    const auto now_sys = std::chrono::system_clock::now ();
    location_runtime_test_access_t::accept (runtime, *token, now_sys + std::chrono::seconds (5),
                                            now_sys, std::chrono::steady_clock::now (), true);

    const auto deadline = std::chrono::steady_clock::now () + kAntiHangTimeout;
    while (location_runtime_test_access_t::pending_store_operations (runtime) > 0
           && std::chrono::steady_clock::now () < deadline)
        std::this_thread::sleep_for (std::chrono::milliseconds (5));

    EXPECT_EQ (res_calls.load (), 1);
    EXPECT_FALSE (runtime.owner_lease_healthy ());
    const auto err = runtime.last_error ();
    ASSERT_TRUE (err.has_value ());
    EXPECT_NE (err->find ("descriptor-renewal-boom"), std::string::npos);
    runtime.stop ();
}

} // namespace
