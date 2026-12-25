/* SPDX-License-Identifier: Elastic-2.0 */
//  The Application Job Queue has two limits: the bytes of the waiting jobs, and the number of jobs
//  from sources that cannot pause their peers. These tests check which source each limit stops and
//  that every charge comes back.

#include "../support/application_job_queue_configurations.hpp"

#include "runtime/dispatch/application_job_queue.hpp"

#include <gtest/gtest.h>

#include <atomic>
#include <barrier>
#include <chrono>
#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <latch>
#include <limits>
#include <memory>
#include <mutex>
#include <optional>
#include <stdexcept>
#include <thread>
#include <utility>
#include <vector>

namespace
{

using queue_t = zlink::framework::runtime::application_job_queue_t;
using kind_t = queue_t::source_kind_t;
using zlink::framework::test::base_job_bytes;
using zlink::framework::test::limit_one_configuration;
using zlink::framework::test::memory_one_configuration;
using zlink::framework::test::pressure_configuration;

} // namespace

TEST (ApplicationJobQueue, PausableIgnoresJobCountLimitAndMemoryLimitCalculationMatchesSpec)
{
    using zlink::framework::runtime::calculate_application_job_memory_limit_bytes;
    using zlink::framework::runtime::default_application_job_queue_memory_limit_bytes;
    EXPECT_EQ (default_application_job_queue_memory_limit_bytes,
               calculate_application_job_memory_limit_bytes (0));
    EXPECT_EQ (1u, calculate_application_job_memory_limit_bytes (1));
    EXPECT_EQ (1u, calculate_application_job_memory_limit_bytes (19));
    EXPECT_EQ (1u, calculate_application_job_memory_limit_bytes (20));
    EXPECT_EQ (9u, calculate_application_job_memory_limit_bytes (199));
    EXPECT_EQ (std::uint64_t{5} * 1024 * 1024,
               calculate_application_job_memory_limit_bytes (std::uint64_t{100} * 1024 * 1024));
    EXPECT_EQ (
      default_application_job_queue_memory_limit_bytes,
      calculate_application_job_memory_limit_bytes (std::uint64_t{20} * 1024 * 1024 * 1024));
    EXPECT_EQ (
      default_application_job_queue_memory_limit_bytes,
      calculate_application_job_memory_limit_bytes (std::numeric_limits<std::uint64_t>::max ()));

    auto invalid = limit_one_configuration ();
    invalid.memory_limit_bytes = 0;
    EXPECT_THROW ((void) queue_t (invalid), std::invalid_argument);

    auto configuration = pressure_configuration (4);
    queue_t queue (configuration);
    auto batch = queue.try_reserve_supply_batch (64, kind_t::pausable);
    EXPECT_EQ (64u, batch.size ());
    EXPECT_EQ (0u, queue.snapshot ().reserved_supply_permits);
    EXPECT_EQ (0u, queue.snapshot ().permits_in_use);
    std::vector<queue_t::permit_t> queued;
    for (int i = 0; i < 5; ++i) {
        auto permit = batch.take ();
        permit.mark_queued (0);
        queued.push_back (std::move (permit));
    }
    EXPECT_EQ (5u, queue.snapshot ().queued_application_jobs);
    EXPECT_EQ (5u, queue.snapshot ().permits_in_use);
    EXPECT_GT (queue.snapshot ().peak_permits_in_use, 4u);
    queued.clear ();
    batch.release_without_handler ();
    EXPECT_EQ (0u, queue.snapshot ().permits_in_use);
    EXPECT_EQ (0u, queue.memory_bytes_in_use ());
    EXPECT_EQ (0u, queue.unpausable_count_in_use ());
}

TEST (ApplicationJobQueue, SingleMessageLargerThanMemoryLimitUnblocksFollowingSmallMessage)
{
    auto configuration = pressure_configuration (4);
    configuration.memory_limit_bytes = 5000;
    queue_t queue (configuration);

    auto large = queue.try_reserve_supply (kind_t::pausable);
    ASSERT_TRUE (large);
    // Charge = 4096 + 2 * 4000 = 12096 > 5000.
    large->mark_queued (4000);
    EXPECT_EQ (12096u, queue.memory_bytes_in_use ());
    EXPECT_FALSE (queue.try_reserve_supply (kind_t::pausable));

    std::optional<queue_t::permit_t> small_permit;
    auto waiter = queue.wait_for_supply (
      [&] (std::optional<queue_t::permit_t> permit) { small_permit = std::move (permit); },
      queue_t::origin_t::remote, kind_t::pausable);
    EXPECT_FALSE (small_permit);

    large->release_for_handler_entry ();
    ASSERT_TRUE (small_permit);
    small_permit->mark_queued (10);
    EXPECT_EQ (base_job_bytes + 20, queue.memory_bytes_in_use ());
    small_permit->release_for_handler_entry ();

    EXPECT_EQ (0u, queue.snapshot ().permits_in_use);
    EXPECT_EQ (0u, queue.memory_bytes_in_use ());
    EXPECT_EQ (0u, queue.unpausable_count_in_use ());
}

TEST (ApplicationJobQueue, UnpausableCombinedCountNeverExceedsLimitAcrossConcurrentSources)
{
    auto configuration = pressure_configuration (4);
    queue_t queue (configuration);
    std::atomic<std::uint64_t> max_seen{0};
    std::atomic_bool stop{false};
    std::vector<std::thread> workers;
    for (int i = 0; i < 4; ++i) {
        workers.emplace_back ([&] {
            for (int iter = 0; iter < 512 && !stop.load (std::memory_order_relaxed); ++iter) {
                auto batch = queue.try_reserve_supply_batch (3, kind_t::unpausable);
                if (!batch)
                    continue;
                const auto used = queue.unpausable_count_in_use ();
                auto prev = max_seen.load (std::memory_order_relaxed);
                while (used > prev && !max_seen.compare_exchange_weak (prev, used)) {
                }
                EXPECT_LE (used, 4u);
                auto one = batch.take ();
                one.mark_queued (8);
                one.release_for_handler_entry ();
                batch.release_without_handler ();
            }
        });
    }
    for (auto &worker : workers)
        worker.join ();
    EXPECT_NE (0u, max_seen.load ());
    EXPECT_LE (max_seen.load (), 4u);
    EXPECT_EQ (0u, queue.snapshot ().permits_in_use);
    EXPECT_EQ (0u, queue.memory_bytes_in_use ());
    EXPECT_EQ (0u, queue.unpausable_count_in_use ());
}

// The limit covers all sources together: what one holds is not left for another.
TEST (ApplicationJobQueue, UnpausableSourceGetsOnlyWhatOthersLeftOfTheLimit)
{
    queue_t queue (pressure_configuration (4));
    std::latch held (1), checked (1);
    std::thread holder ([&] {
        auto batch = queue.try_reserve_supply_batch (3, kind_t::unpausable);
        EXPECT_EQ (3u, batch.size ());
        held.count_down ();
        checked.wait ();
    });
    held.wait ();
    {
        auto rest = queue.try_reserve_supply_batch (3, kind_t::unpausable);
        EXPECT_EQ (1u, rest.size ());
        EXPECT_EQ (4u, queue.unpausable_count_in_use ());
        EXPECT_FALSE (queue.try_reserve_supply (kind_t::unpausable));
    }
    checked.count_down ();
    holder.join ();
    EXPECT_EQ (0u, queue.unpausable_count_in_use ());
}

// A job that does not wait counts between the check for room and the grant of a waiting source.
TEST (ApplicationJobQueue, GrantAtRegistrationNeverCarriesAnEmptyPermit)
{
    for (const bool memory_mode : {false, true}) {
        SCOPED_TRACE (memory_mode);
        queue_t queue (memory_mode ? memory_one_configuration () : limit_one_configuration ());
        const auto waiting_kind = memory_mode ? kind_t::pausable : kind_t::unpausable;
        std::atomic_bool stop{false};
        std::thread direct ([&] {
            while (!stop.load (std::memory_order_relaxed)) {
                auto permit = queue.acquire_without_waiting (kind_t::unpausable, 0);
                permit.release_without_handler ();
            }
        });
        std::size_t granted = 0;
        std::size_t empty = 0;
        for (std::size_t round = 0; round < 200000; ++round) {
            auto registration = queue.register_supply ([] (std::optional<queue_t::permit_t>) {},
                                                       queue_t::origin_t::remote, waiting_kind);
            if (!registration.immediate)
                continue;
            ++granted;
            if (!*registration.immediate || !**registration.immediate)
                ++empty;
        }
        stop.store (true, std::memory_order_relaxed);
        direct.join ();
        EXPECT_NE (0u, granted);
        EXPECT_EQ (0u, empty);
        EXPECT_EQ (0u, queue.snapshot ().permits_in_use);
        EXPECT_EQ (0u, queue.memory_bytes_in_use ());
        EXPECT_EQ (0u, queue.unpausable_count_in_use ());
    }
}

TEST (ApplicationJobQueue, RegistrationAndReleaseRaceUnderMemoryAndUnpausableLimits)
{
    for (const bool memory_mode : {false, true}) {
        SCOPED_TRACE (memory_mode);
        constexpr std::size_t rounds = 512;
        std::barrier start (3), finished (3);
        std::unique_ptr<queue_t> queue;
        std::optional<queue_t::permit_t> held;
        std::optional<queue_t::permit_t> granted;
        queue_t::waiter_t waiter;
        std::atomic_size_t delivered{0};
        const auto kind = memory_mode ? kind_t::pausable : kind_t::unpausable;

        std::thread registration ([&] {
            for (std::size_t round = 0; round < rounds; ++round) {
                start.arrive_and_wait ();
                waiter = queue->wait_for_supply (
                  [&] (std::optional<queue_t::permit_t> permit) {
                      EXPECT_TRUE (permit);
                      granted = std::move (permit);
                      delivered.fetch_add (1);
                  },
                  queue_t::origin_t::remote, kind);
                finished.arrive_and_wait ();
            }
        });
        std::thread release ([&] {
            for (std::size_t round = 0; round < rounds; ++round) {
                start.arrive_and_wait ();
                held->release_for_handler_entry ();
                finished.arrive_and_wait ();
            }
        });

        for (std::size_t round = 0; round < rounds; ++round) {
            auto configuration =
              memory_mode ? memory_one_configuration () : limit_one_configuration ();
            queue = std::make_unique<queue_t> (configuration);
            held = queue->try_reserve_supply (kind);
            ASSERT_TRUE (held);
            if (memory_mode)
                held->mark_queued (0);
            delivered.store (0);
            start.arrive_and_wait ();
            finished.arrive_and_wait ();
            EXPECT_EQ (1u, delivered.load ());
            EXPECT_EQ (0u, queue->snapshot ().capacity_waiters);
            granted.reset ();
            held.reset ();
            (void) waiter.cancel ();
            EXPECT_EQ (0u, queue->snapshot ().permits_in_use);
            EXPECT_EQ (0u, queue->memory_bytes_in_use ());
            EXPECT_EQ (0u, queue->unpausable_count_in_use ());
        }
        registration.join ();
        release.join ();
    }
}

TEST (ApplicationJobQueue, BlockedUnpausableWaiterDoesNotBlockPausableSource)
{
    queue_t queue (limit_one_configuration ());
    auto held_unpausable = queue.try_reserve_supply (kind_t::unpausable);
    ASSERT_TRUE (held_unpausable);

    std::optional<queue_t::permit_t> unpausable_granted;
    auto unpausable_waiter = queue.wait_for_supply (
      [&] (std::optional<queue_t::permit_t> permit) { unpausable_granted = std::move (permit); },
      queue_t::origin_t::remote, kind_t::unpausable);
    EXPECT_FALSE (unpausable_granted);
    EXPECT_EQ (1u, queue.snapshot ().capacity_waiters);

    auto pausable_immediate = queue.try_reserve_supply (kind_t::pausable);
    ASSERT_TRUE (pausable_immediate);
    pausable_immediate->release_without_handler ();

    std::optional<queue_t::permit_t> pausable_granted;
    auto pausable_waiter = queue.wait_for_supply (
      [&] (std::optional<queue_t::permit_t> permit) { pausable_granted = std::move (permit); },
      queue_t::origin_t::remote, kind_t::pausable);
    ASSERT_TRUE (pausable_granted);
    EXPECT_FALSE (unpausable_granted);

    pausable_granted->release_without_handler ();
    held_unpausable->release_without_handler ();
    ASSERT_TRUE (unpausable_granted);
    unpausable_granted->release_without_handler ();

    EXPECT_EQ (0u, queue.snapshot ().permits_in_use);
    EXPECT_EQ (0u, queue.memory_bytes_in_use ());
    EXPECT_EQ (0u, queue.unpausable_count_in_use ());
}

// A call on this host knows its payload, so waiting calls exceed the limit by one job at most.
TEST (ApplicationJobQueue, WaitingLocalJobsExceedMemoryLimitByOneJob)
{
    constexpr std::uint64_t payload_bytes = std::uint64_t{1} << 20;
    constexpr auto charge = base_job_bytes + 2 * payload_bytes;
    auto configuration = memory_one_configuration ();
    configuration.memory_limit_bytes = 2 * charge + 1;
    for (const bool full_first : {false, true}) {
        queue_t queue (configuration);
        std::optional<queue_t::permit_t> held;
        if (full_first)
            held = queue.acquire_without_waiting (kind_t::pausable, 3 * payload_bytes);
        std::vector<queue_t::permit_t> running;
        std::vector<queue_t::waiter_t> waiters;
        for (int index = 0; index < 64; ++index)
            waiters.push_back (queue.wait_for_job (
              [&] (std::optional<queue_t::permit_t> permit) {
                  ASSERT_TRUE (permit);
                  running.push_back (std::move (*permit));
              },
              payload_bytes));
        if (full_first) {
            EXPECT_TRUE (running.empty ());
            held.reset ();
        }
        for (std::size_t started = 0; started < 64; ++started) {
            ASSERT_EQ (std::min<std::size_t> (started + 3, 64), running.size ());
            EXPECT_EQ ((running.size () - started) * charge, queue.memory_bytes_in_use ());
            // Another grant can grow the vector while this permit is returned.
            auto next = std::move (running[started]);
            next.release_for_handler_entry ();
        }
        EXPECT_EQ (0u, queue.memory_bytes_in_use ());
        EXPECT_EQ (0u, queue.snapshot ().permits_in_use);
    }
}

TEST (ApplicationJobQueue, OldestEligibleWaiterWinsAndCancelAdvancesToNext)
{
    queue_t queue (memory_one_configuration ());
    auto held = queue.try_reserve_supply (kind_t::pausable);
    ASSERT_TRUE (held);
    held->mark_queued (0);

    std::vector<int> order;
    std::vector<queue_t::permit_t> granted;
    auto add = [&] (int id, kind_t kind) {
        return queue.wait_for_supply (
          [&, id] (std::optional<queue_t::permit_t> permit) {
              if (!permit)
                  return; // The cancelled waiter.
              order.push_back (id);
              granted.push_back (std::move (*permit));
          },
          queue_t::origin_t::remote, kind);
    };
    auto first = add (1, kind_t::pausable);
    auto cancelled = add (99, kind_t::unpausable);
    auto second = add (2, kind_t::unpausable);
    auto third = add (3, kind_t::pausable);
    EXPECT_TRUE (cancelled.cancel ());
    EXPECT_EQ (3u, queue.snapshot ().capacity_waiters);

    held->release_for_handler_entry ();
    EXPECT_EQ ((std::vector<int>{1, 2, 3}), order);
    EXPECT_EQ (0u, queue.snapshot ().capacity_waiters);
    granted.clear ();
    EXPECT_EQ (0u, queue.snapshot ().permits_in_use);
    EXPECT_EQ (0u, queue.memory_bytes_in_use ());
    EXPECT_EQ (0u, queue.unpausable_count_in_use ());
}

TEST (ApplicationJobQueue, AcquireWithoutWaitingBypassesBothLimitsAndAccountsExactCharge)
{
    queue_t queue (memory_one_configuration ());
    auto base = queue.try_reserve_supply (kind_t::unpausable);
    ASSERT_TRUE (base);
    base->mark_queued (0);
    EXPECT_EQ (1u, queue.unpausable_count_in_use ());
    EXPECT_EQ (base_job_bytes, queue.memory_bytes_in_use ());
    EXPECT_FALSE (queue.try_reserve_supply (kind_t::pausable));
    EXPECT_FALSE (queue.try_reserve_supply (kind_t::unpausable));

    auto derived_pausable = queue.acquire_without_waiting (kind_t::pausable, 100);
    auto derived_unpausable = queue.acquire_without_waiting (kind_t::unpausable, 200);
    EXPECT_EQ (3u, queue.snapshot ().queued_application_jobs);
    EXPECT_EQ (3u, queue.snapshot ().permits_in_use);
    EXPECT_EQ (3u, queue.snapshot ().peak_permits_in_use);
    EXPECT_EQ (2u, queue.unpausable_count_in_use ());
    EXPECT_EQ (3 * base_job_bytes + 2 * (100u + 200u), queue.memory_bytes_in_use ());

    std::optional<queue_t::permit_t> parked_unpausable;
    auto waiter = queue.wait_for_supply (
      [&] (std::optional<queue_t::permit_t> permit) { parked_unpausable = std::move (permit); },
      queue_t::origin_t::remote, kind_t::unpausable);

    // Dropping unpausable from 2 -> 1 still keeps it at M = 1 (no wakeup).
    derived_unpausable.release_for_handler_entry ();
    EXPECT_FALSE (parked_unpausable);
    derived_pausable.release_for_handler_entry ();
    EXPECT_FALSE (parked_unpausable);
    base->release_for_handler_entry ();
    ASSERT_TRUE (parked_unpausable);
    parked_unpausable->release_without_handler ();

    EXPECT_EQ (0u, queue.snapshot ().permits_in_use);
    EXPECT_EQ (0u, queue.memory_bytes_in_use ());
    EXPECT_EQ (0u, queue.unpausable_count_in_use ());
}

TEST (ApplicationJobQueue, SocketRegisteredBeforeInitialApplyObservesConcurrentTransition)
{
    queue_t queue (pressure_configuration (1, 100, 0));
    std::mutex mutex;
    std::condition_variable changed;
    bool initial_entered = false;
    bool release_initial = false;
    std::vector<zlink::framework::application_job_queue_pressure_state_t> applied;
    std::optional<queue_t::receive_flow_registration_t> registration;
    std::thread register_thread ([&] {
        registration.emplace (queue.register_receive_flow_socket ([&] (auto state) {
            std::unique_lock lock (mutex);
            applied.push_back (state);
            if (applied.size () == 1) {
                initial_entered = true;
                changed.notify_all ();
                changed.wait (lock, [&] { return release_initial; });
            }
            return zlink::framework::runtime::receive_flow_state_apply_result_t::applied;
        }));
    });
    {
        std::unique_lock lock (mutex);
        changed.wait (lock, [&] { return initial_entered; });
    }
    auto permit = queue.try_reserve_supply (kind_t::pausable);
    ASSERT_TRUE (permit);
    permit->mark_queued (0);
    std::atomic_bool publish_done{false};
    std::thread publish_thread ([&] {
        queue.publish_pressure ();
        publish_done.store (true, std::memory_order_release);
    });
    std::this_thread::sleep_for (std::chrono::milliseconds (20));
    // Because registration published the socket before its initial apply,
    // publish_pressure waits on this socket's turn rather than missing it.
    EXPECT_FALSE (publish_done.load (std::memory_order_acquire));
    {
        std::lock_guard lock (mutex);
        release_initial = true;
    }
    changed.notify_all ();
    register_thread.join ();
    publish_thread.join ();

    ASSERT_EQ (2u, applied.size ());
    EXPECT_EQ (zlink::framework::application_job_queue_pressure_state_t::running, applied[0]);
    EXPECT_EQ (zlink::framework::application_job_queue_pressure_state_t::paused, applied[1]);

    permit->release_for_handler_entry ();
    ASSERT_EQ (3u, applied.size ());
    EXPECT_EQ (zlink::framework::application_job_queue_pressure_state_t::running, applied[2]);
    EXPECT_EQ (0u, queue.snapshot ().permits_in_use);
    EXPECT_EQ (0u, queue.memory_bytes_in_use ());
}

TEST (ApplicationJobQueue, EvaluatePressureReconcilesConcurrentThresholdBounce)
{
    constexpr std::size_t rounds = 2048;
    using state_t = zlink::framework::application_job_queue_pressure_state_t;
    queue_t queue (pressure_configuration (2, 100, 50));
    std::atomic_bool stop{false};
    std::latch publishing (1);
    std::thread publisher ([&] {
        queue.publish_pressure ();
        publishing.count_down ();
        while (!stop.load (std::memory_order_acquire))
            queue.publish_pressure ();
    });
    publishing.wait ();
    // Whoever publishes last sees the current count, so the state is exact after every step.
    std::size_t wrong = 0;
    const auto expect = [&] (state_t state) { wrong += queue.snapshot ().pressure_state != state; };
    for (std::size_t round = 0; round < rounds; ++round) {
        auto a = queue.try_reserve_supply (kind_t::pausable);
        auto b = queue.try_reserve_supply (kind_t::pausable);
        a->mark_queued (0);
        b->mark_queued (0);
        queue.publish_pressure ();
        expect (state_t::paused);
        a->release_for_handler_entry ();
        expect (state_t::running);
        auto c = queue.try_reserve_supply (kind_t::pausable);
        c->mark_queued (0);
        queue.publish_pressure ();
        expect (state_t::paused);
        c->release_for_handler_entry ();
        expect (state_t::running);
        b->release_for_handler_entry ();
    }
    stop.store (true, std::memory_order_release);
    publisher.join ();

    EXPECT_EQ (0u, wrong);
    const auto status = queue.snapshot ();
    EXPECT_EQ (state_t::running, status.pressure_state);
    EXPECT_EQ (0u, status.permits_in_use);
    EXPECT_EQ (0u, queue.memory_bytes_in_use ());
    EXPECT_EQ (0u, queue.unpausable_count_in_use ());
}

TEST (ApplicationJobQueue, WaiterCountsStayExactAcrossMixedKindsAndCancellation)
{
    queue_t queue (limit_one_configuration ());
    auto held = queue.try_reserve_supply (kind_t::unpausable);
    ASSERT_TRUE (held);

    std::vector<queue_t::waiter_t> waiters;
    std::vector<int> granted;
    std::optional<queue_t::permit_t> kept;
    for (int i = 0; i < 64; ++i) {
        waiters.push_back (queue.wait_for_supply (
          [&, i] (std::optional<queue_t::permit_t> permit) {
              if (!permit)
                  return;
              granted.push_back (i);
              kept = std::move (permit);
          },
          queue_t::origin_t::local, kind_t::unpausable));
    }
    EXPECT_EQ (64u, queue.snapshot ().capacity_waiters);

    auto pausable = queue.try_reserve_supply (kind_t::pausable);
    ASSERT_TRUE (pausable);
    pausable->release_without_handler ();

    EXPECT_TRUE (waiters[0].cancel ());
    EXPECT_TRUE (waiters[1].cancel ());
    EXPECT_EQ (62u, queue.snapshot ().capacity_waiters);

    held->release_without_handler ();
    ASSERT_EQ (1u, granted.size ());
    EXPECT_EQ (2, granted.front ());
    for (std::size_t i = 3; i < waiters.size (); ++i)
        EXPECT_TRUE (waiters[i].cancel ());
    kept.reset ();
    EXPECT_EQ (0u, queue.snapshot ().capacity_waiters);
    EXPECT_EQ (0u, queue.snapshot ().permits_in_use);
    EXPECT_EQ (0u, queue.memory_bytes_in_use ());
    EXPECT_EQ (0u, queue.unpausable_count_in_use ());
}

TEST (ApplicationJobQueue, UnpausableEmptyTurnReturnHandsLastSlotToNextSource)
{
    queue_t queue (pressure_configuration (1, 100, 0));
    auto first = queue.try_reserve_supply (kind_t::unpausable);
    ASSERT_TRUE (first);
    std::optional<queue_t::permit_t> second;
    auto waiter = queue.wait_for_supply (
      [&] (std::optional<queue_t::permit_t> permit) { second = std::move (permit); },
      queue_t::origin_t::remote, kind_t::unpausable);
    EXPECT_FALSE (second);
    EXPECT_EQ (zlink::framework::application_job_queue_pressure_state_t::running,
               queue.snapshot ().pressure_state);

    // Empty rotation returns its unused permit without mark_queued.
    first->release_without_handler ();
    ASSERT_TRUE (second);
    EXPECT_EQ (1u, queue.unpausable_count_in_use ());
    EXPECT_EQ (zlink::framework::application_job_queue_pressure_state_t::running,
               queue.snapshot ().pressure_state);
    second->release_without_handler ();
    EXPECT_EQ (0u, queue.snapshot ().permits_in_use);
    EXPECT_EQ (0u, queue.unpausable_count_in_use ());
    EXPECT_EQ (0u, queue.pressure_metrics_snapshot ().paused_transition_count);
}

TEST (ApplicationJobQueue, PausableContinuesPastCountLimitAndDoesNotBlockUnpausable)
{
    queue_t queue (pressure_configuration (2, 100, 50));
    std::vector<queue_t::permit_t> pausable;
    for (int i = 0; i < 5; ++i) {
        auto permit = queue.try_reserve_supply (kind_t::pausable);
        ASSERT_TRUE (permit);
        permit->mark_queued (0);
        queue.publish_pressure ();
        pausable.push_back (std::move (*permit));
    }
    EXPECT_EQ (5u, queue.snapshot ().queued_application_jobs);
    EXPECT_EQ (5u, queue.snapshot ().permits_in_use);
    EXPECT_EQ (zlink::framework::application_job_queue_pressure_state_t::paused,
               queue.snapshot ().pressure_state);
    EXPECT_EQ (0u, queue.unpausable_count_in_use ());

    // Even while pausable queued count exceeds M, unpausable can still receive.
    auto stream = queue.try_reserve_supply (kind_t::unpausable);
    ASSERT_TRUE (stream);
    stream->mark_queued (0);
    EXPECT_EQ (1u, queue.unpausable_count_in_use ());

    stream->release_for_handler_entry ();
    pausable.clear ();
    EXPECT_EQ (0u, queue.snapshot ().permits_in_use);
    EXPECT_EQ (0u, queue.memory_bytes_in_use ());
    EXPECT_EQ (0u, queue.unpausable_count_in_use ());
    EXPECT_EQ (zlink::framework::application_job_queue_pressure_state_t::running,
               queue.snapshot ().pressure_state);
}

TEST (ApplicationJobQueue, ThreeUnpausableSourcesShareLimitWithoutBlockingPausable)
{
    queue_t queue (pressure_configuration (3, 100, 50));
    auto stream = queue.try_reserve_supply (kind_t::unpausable);
    auto pubsub = queue.try_reserve_supply (kind_t::unpausable);
    auto fanout = queue.try_reserve_supply (kind_t::unpausable);
    ASSERT_TRUE (stream);
    ASSERT_TRUE (pubsub);
    ASSERT_TRUE (fanout);
    EXPECT_EQ (3u, queue.unpausable_count_in_use ());
    EXPECT_FALSE (queue.try_reserve_supply (kind_t::unpausable));

    auto route_mesh = queue.try_reserve_supply (kind_t::pausable);
    auto client_server = queue.try_reserve_supply (kind_t::pausable);
    ASSERT_TRUE (route_mesh);
    ASSERT_TRUE (client_server);

    route_mesh->release_without_handler ();
    client_server->release_without_handler ();
    stream->release_without_handler ();
    pubsub->release_without_handler ();
    fanout->release_without_handler ();
    EXPECT_EQ (0u, queue.snapshot ().permits_in_use);
    EXPECT_EQ (0u, queue.memory_bytes_in_use ());
    EXPECT_EQ (0u, queue.unpausable_count_in_use ());
}

TEST (ApplicationJobQueue, MemoryLimitStopsAllSourcesWithSmallAndLargePayloads)
{
    for (const std::uint64_t payload_bytes : {std::uint64_t{0}, std::uint64_t{8192}}) {
        SCOPED_TRACE (payload_bytes);
        auto configuration = pressure_configuration (8, 100, 50);
        configuration.memory_limit_bytes =
          zlink::framework::runtime::application_job_memory_base_bytes + payload_bytes * 2;
        queue_t queue (configuration);
        auto holder = queue.try_reserve_supply (kind_t::pausable);
        ASSERT_TRUE (holder);
        holder->mark_queued (payload_bytes);
        EXPECT_FALSE (queue.try_reserve_supply (kind_t::pausable));
        EXPECT_FALSE (queue.try_reserve_supply (kind_t::unpausable));

        holder->release_for_handler_entry ();
        auto next_pausable = queue.try_reserve_supply (kind_t::pausable);
        auto next_unpausable = queue.try_reserve_supply (kind_t::unpausable);
        ASSERT_TRUE (next_pausable);
        ASSERT_TRUE (next_unpausable);
        next_pausable->release_without_handler ();
        next_unpausable->release_without_handler ();
        EXPECT_EQ (0u, queue.snapshot ().permits_in_use);
        EXPECT_EQ (0u, queue.memory_bytes_in_use ());
        EXPECT_EQ (0u, queue.unpausable_count_in_use ());
    }
}

TEST (ApplicationJobQueue, LimitOneIdleHostRemainsRunning)
{
    queue_t queue (pressure_configuration (1, 80, 60));
    auto p = queue.try_reserve_supply (kind_t::pausable);
    ASSERT_TRUE (p);
    queue.publish_pressure ();
    EXPECT_EQ (zlink::framework::application_job_queue_pressure_state_t::running,
               queue.snapshot ().pressure_state);
    p->release_without_handler ();
    auto u = queue.try_reserve_supply (kind_t::unpausable);
    ASSERT_TRUE (u);
    queue.publish_pressure ();
    EXPECT_EQ (zlink::framework::application_job_queue_pressure_state_t::running,
               queue.snapshot ().pressure_state);
    u->release_without_handler ();
    EXPECT_EQ (0u, queue.pressure_metrics_snapshot ().paused_transition_count);
    EXPECT_EQ (0u, queue.snapshot ().permits_in_use);
}

TEST (ApplicationJobQueue, ReservedCountsOnlyUnpausablePermits)
{
    queue_t queue (pressure_configuration (4, 100, 50));

    // pausable: reserve and unused release do not touch reserved/in_use/peak.
    auto p = queue.try_reserve_supply (kind_t::pausable);
    ASSERT_TRUE (p);
    auto snap = queue.snapshot ();
    EXPECT_EQ (0u, snap.reserved_supply_permits);
    EXPECT_EQ (0u, snap.queued_application_jobs);
    EXPECT_EQ (0u, snap.permits_in_use);
    EXPECT_EQ (0u, snap.peak_permits_in_use);
    p.reset ();
    snap = queue.snapshot ();
    EXPECT_EQ (0u, snap.reserved_supply_permits);
    EXPECT_EQ (0u, snap.permits_in_use);

    // pausable: mark_queued moves straight to queued/in_use/peak.
    auto p2 = queue.try_reserve_supply (kind_t::pausable);
    ASSERT_TRUE (p2);
    p2->mark_queued (16);
    snap = queue.snapshot ();
    EXPECT_EQ (0u, snap.reserved_supply_permits);
    EXPECT_EQ (1u, snap.queued_application_jobs);
    EXPECT_EQ (1u, snap.permits_in_use);
    EXPECT_EQ (1u, snap.peak_permits_in_use);
    p2->release_for_handler_entry ();

    // unpausable: reserve counts in reserved, mark_queued moves reserved -> queued.
    auto u = queue.try_reserve_supply (kind_t::unpausable);
    ASSERT_TRUE (u);
    snap = queue.snapshot ();
    EXPECT_EQ (1u, snap.reserved_supply_permits);
    EXPECT_EQ (0u, snap.queued_application_jobs);
    EXPECT_EQ (1u, snap.permits_in_use);
    u->mark_queued (16);
    snap = queue.snapshot ();
    EXPECT_EQ (0u, snap.reserved_supply_permits);
    EXPECT_EQ (1u, snap.queued_application_jobs);
    EXPECT_EQ (1u, snap.permits_in_use);
    u->release_for_handler_entry ();

    // acquire_without_waiting accounts directly in queued for both kinds.
    auto dp = queue.acquire_without_waiting (kind_t::pausable, 8);
    auto du = queue.acquire_without_waiting (kind_t::unpausable, 8);
    snap = queue.snapshot ();
    EXPECT_EQ (0u, snap.reserved_supply_permits);
    EXPECT_EQ (2u, snap.queued_application_jobs);
    EXPECT_EQ (2u, snap.permits_in_use);
    dp.release_for_handler_entry ();
    du.release_for_handler_entry ();
    snap = queue.snapshot ();
    EXPECT_EQ (0u, snap.reserved_supply_permits);
    EXPECT_EQ (0u, snap.queued_application_jobs);
    EXPECT_EQ (0u, snap.permits_in_use);
    EXPECT_EQ (0u, queue.memory_bytes_in_use ());
    EXPECT_EQ (0u, queue.unpausable_count_in_use ());
}
