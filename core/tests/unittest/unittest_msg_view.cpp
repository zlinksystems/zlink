/* SPDX-License-Identifier: MPL-2.0 */

#include "../testutil.hpp"

#include "core/msg.hpp"
#include "utils/ip.hpp"

#include <algorithm>
#include <atomic>
#include <condition_variable>
#include <cstdlib>
#include <cstring>
#include <future>
#include <mutex>
#include <thread>
#include <vector>
#include <unity.h>

namespace zlink
{
size_t test_large_content_reuse_hits ();
size_t test_large_content_reuse_bytes ();
size_t test_large_content_remote_bytes ();
int64_t test_large_content_remote_bytes_counter ();
size_t test_large_content_reuse_max_search ();
size_t test_large_content_block_size (size_t payload_size_);
}

namespace
{
const size_t large_payload_size = 64 * 1024;
const size_t large_reuse_budget = 4 * 1024 * 1024;
const size_t large_batch_size = large_reuse_budget / large_payload_size;

struct late_message_close_t
{
    ~late_message_close_t ()
    {
        if (result)
            *result = msg.close ();
    }

    zlink::msg_t msg;
    int *result = NULL;
};
}

void setUp ()
{
}

void tearDown ()
{
}

void test_large_content_reuses_same_size_batch ()
{
    const size_t large_block_size =
      zlink::test_large_content_block_size (large_payload_size);
    const size_t expected_hits = large_reuse_budget / large_block_size;
    zlink::msg_t batch[large_batch_size];
    uintptr_t first_addresses[large_batch_size];
    for (size_t i = 0; i < large_batch_size; ++i) {
        TEST_ASSERT_EQUAL_INT (0, batch[i].init_size (large_payload_size));
        first_addresses[i] = reinterpret_cast<uintptr_t> (batch[i].data ());
    }
    for (size_t i = 0; i < large_batch_size; ++i)
        TEST_ASSERT_EQUAL_INT (0, batch[i].close ());
    const size_t cached_bytes = zlink::test_large_content_reuse_bytes ();
    const size_t hits_before = zlink::test_large_content_reuse_hits ();

    // Keep competing allocations live so libc recycling alone cannot
    // account for a second batch returning to the first batch's addresses.
    void *competing_blocks[large_batch_size];
    for (size_t i = 0; i < large_batch_size; ++i) {
        competing_blocks[i] = std::malloc (large_block_size);
        TEST_ASSERT_NOT_NULL (competing_blocks[i]);
    }

    size_t reused = 0;
    for (size_t i = 0; i < large_batch_size; ++i) {
        TEST_ASSERT_EQUAL_INT (0, batch[i].init_size (large_payload_size));
        const uintptr_t address = reinterpret_cast<uintptr_t> (batch[i].data ());
        reused += std::find (first_addresses, first_addresses + large_batch_size, address)
                  != first_addresses + large_batch_size;
    }
    const size_t acquired_bytes = zlink::test_large_content_reuse_bytes ();
    const size_t acquired_hits = zlink::test_large_content_reuse_hits () - hits_before;
    for (size_t i = 0; i < large_batch_size; ++i) {
        TEST_ASSERT_EQUAL_INT (0, batch[i].close ());
        std::free (competing_blocks[i]);
    }
    TEST_ASSERT_TRUE_MESSAGE (reused >= expected_hits,
                              "second batch did not reuse enough first-batch blocks");
    TEST_ASSERT_EQUAL_UINT64 (expected_hits, acquired_hits);
    TEST_ASSERT_EQUAL_UINT64 (expected_hits * large_block_size, cached_bytes);
    TEST_ASSERT_EQUAL_UINT64 (0, acquired_bytes);
}

void test_large_content_rejects_oversized_block ()
{
    const size_t bytes_before = zlink::test_large_content_reuse_bytes ();
    zlink::msg_t msg;
    // The payload alone fills the budget, so its full allocation exceeds it.
    TEST_ASSERT_EQUAL_INT (0, msg.init_size (large_reuse_budget));
    TEST_ASSERT_EQUAL_INT (0, msg.close ());
    TEST_ASSERT_EQUAL_UINT64 (bytes_before, zlink::test_large_content_reuse_bytes ());
}

void test_large_content_pool_is_freed_at_thread_exit ()
{
    const size_t large_block_size =
      zlink::test_large_content_block_size (large_payload_size);
    int cached_close = -1;
    int late_close = -1;
    size_t cached_bytes = 0;
    std::thread worker ([&] {
        // Register this destructor before the pool so it closes after cleanup.
        static thread_local late_message_close_t late;
        if (late.msg.init_size (large_payload_size) == 0)
            late.result = &late_close;

        zlink::msg_t cached;
        if (cached.init_size (large_payload_size) == 0)
            cached_close = cached.close ();
        cached_bytes = zlink::test_large_content_reuse_bytes ();
    });
    worker.join ();

    TEST_ASSERT_EQUAL_INT (0, cached_close);
    TEST_ASSERT_EQUAL_INT (0, late_close);
    TEST_ASSERT_EQUAL_UINT64 (large_block_size, cached_bytes);
}

void test_large_content_returns_to_owner_thread ()
{
    //  Owner-sharded contract: remote close returns the block to the owner
    //  thread's remote list; the closing thread does not keep it, and the
    //  owner reclaims and reuses it on its next acquire.
    const size_t payload_size = 4096;
    const size_t block_size =
      zlink::test_large_content_block_size (payload_size);
    zlink::msg_t message;
    TEST_ASSERT_EQUAL_INT (0, message.init_size (payload_size));
    const uintptr_t first_address = reinterpret_cast<uintptr_t> (message.data ());
    const size_t hits_before = zlink::test_large_content_reuse_hits ();

    std::promise<size_t> worker_cached_bytes;
    std::promise<void> main_allocated;
    std::future<size_t> worker_bytes = worker_cached_bytes.get_future ();
    std::future<void> main_ready = main_allocated.get_future ();
    int close_rc = -1;
    size_t worker_hits = 0;
    std::thread worker ([&] {
        close_rc = message.close ();
        worker_cached_bytes.set_value (zlink::test_large_content_reuse_bytes ());
        main_ready.wait ();

        zlink::msg_t local;
        if (local.init_size (payload_size) == 0) {
            worker_hits = zlink::test_large_content_reuse_hits ();
            local.close ();
        }
    });

    const size_t cached_on_worker = worker_bytes.get ();
    const size_t owner_remote_before = zlink::test_large_content_remote_bytes ();
    const int init_rc = message.init_size (payload_size);
    const uintptr_t second_address =
      init_rc == 0 ? reinterpret_cast<uintptr_t> (message.data ()) : 0;
    const size_t owner_hits_after = zlink::test_large_content_reuse_hits ();
    const size_t owner_remote_after = zlink::test_large_content_remote_bytes ();
    main_allocated.set_value ();
    worker.join ();

    TEST_ASSERT_EQUAL_INT (0, close_rc);
    TEST_ASSERT_EQUAL_INT (0, init_rc);
    TEST_ASSERT_EQUAL_INT (0, message.close ());
    TEST_ASSERT_EQUAL_UINT64 (0, cached_on_worker);
    TEST_ASSERT_EQUAL_UINT64 (block_size, owner_remote_before);
    TEST_ASSERT_EQUAL_UINT64 (0, owner_remote_after);
    TEST_ASSERT_EQUAL_UINT64 (hits_before + 1, owner_hits_after);
    TEST_ASSERT_EQUAL_UINT64 (first_address, second_address);
    TEST_ASSERT_EQUAL_UINT64 (0, worker_hits);
}

void test_large_content_reuses_mixed_size_batches ()
{
    const size_t sizes[] = {64, 1024, large_payload_size};
    const size_t count = sizeof (sizes) / sizeof (sizes[0]);
    zlink::msg_t batch[count];
    for (size_t i = 0; i < count; ++i)
        TEST_ASSERT_EQUAL_INT (0, batch[i].init_size (sizes[i]));
    for (size_t i = 0; i < count; ++i)
        TEST_ASSERT_EQUAL_INT (0, batch[i].close ());
    const size_t cached_bytes = zlink::test_large_content_reuse_bytes ();

    for (size_t round = 0; round < 8; ++round) {
        for (size_t i = 0; i < count; ++i) {
            const size_t hits = zlink::test_large_content_reuse_hits ();
            TEST_ASSERT_EQUAL_INT (0, batch[i].init_size (sizes[i]));
            TEST_ASSERT_EQUAL_UINT64 (hits + 1, zlink::test_large_content_reuse_hits ());
        }
        for (size_t i = 0; i < count; ++i)
            TEST_ASSERT_EQUAL_INT (0, batch[i].close ());
        TEST_ASSERT_EQUAL_UINT64 (cached_bytes, zlink::test_large_content_reuse_bytes ());
        TEST_ASSERT_TRUE (cached_bytes <= large_reuse_budget);
    }
}

void test_large_content_bounds_search_for_conflicting_sizes ()
{
    const size_t first_payload = 400;
    const size_t first_block_size =
      zlink::test_large_content_block_size (first_payload);
    const size_t seed_count = 64;
    const size_t distinct_sizes = 256;
    const size_t bytes_before = zlink::test_large_content_reuse_bytes ();
    zlink::msg_t seed[seed_count];
    for (size_t i = 0; i < seed_count; ++i)
        TEST_ASSERT_EQUAL_INT (0, seed[i].init_size (first_payload));
    for (size_t i = 0; i < seed_count; ++i)
        TEST_ASSERT_EQUAL_INT (0, seed[i].close ());
    TEST_ASSERT_EQUAL_UINT64 (bytes_before + seed_count * first_block_size,
                              zlink::test_large_content_reuse_bytes ());

    //  Payloads 401..512 share the seeded 512 B bucket and 513..656 share the
    //  768 B bucket, so only the first 513 B acquire allocates a block.
    const size_t last_block_size =
      zlink::test_large_content_block_size (first_payload + distinct_sizes);
    const size_t hits_before = zlink::test_large_content_reuse_hits ();
    size_t first_replacement_bytes = 0;
    for (size_t i = 1; i <= distinct_sizes; ++i) {
        const size_t payload_size = first_payload + i;
        zlink::msg_t msg;
        TEST_ASSERT_EQUAL_INT (0, msg.init_size (payload_size));
        TEST_ASSERT_EQUAL_INT (0, msg.close ());
        if (i == 1)
            first_replacement_bytes = zlink::test_large_content_reuse_bytes ();
        TEST_ASSERT_EQUAL_INT (0, msg.init_size (payload_size));
        TEST_ASSERT_EQUAL_INT (0, msg.close ());
    }

    const size_t max_search = zlink::test_large_content_reuse_max_search ();
    TEST_ASSERT_EQUAL_UINT64 (1, max_search);
    TEST_ASSERT_EQUAL_UINT64 (hits_before + 2 * distinct_sizes - 1,
                              zlink::test_large_content_reuse_hits ());
    TEST_ASSERT_EQUAL_UINT64 (bytes_before + seed_count * first_block_size,
                              first_replacement_bytes);
    TEST_ASSERT_EQUAL_UINT64 (bytes_before + seed_count * first_block_size + last_block_size,
                              zlink::test_large_content_reuse_bytes ());
}

void test_large_content_remote_close_after_owner_exit ()
{
    const size_t count = 32;
    const size_t payload_size = 4096;
    std::vector<zlink::msg_t> msgs (count);
    bool init_ok = true;
    std::thread producer ([&] {
        for (size_t i = 0; i < count; ++i) {
            if (msgs[i].init_size (payload_size) != 0) {
                init_ok = false;
                continue;
            }
            std::memset (msgs[i].data (), static_cast<int> (i & 0xFF),
                         payload_size);
        }
    });
    producer.join ();
    TEST_ASSERT_TRUE_MESSAGE (init_ok, "producer failed to allocate messages");

    for (size_t i = 0; i < count; ++i) {
        const unsigned char *p = static_cast<const unsigned char *> (msgs[i].data ());
        TEST_ASSERT_EQUAL_UINT8 (static_cast<unsigned char> (i & 0xFF), p[0]);
        TEST_ASSERT_EQUAL_INT (0, msgs[i].close ());
    }
}

void test_large_content_remote_list_freed_on_owner_exit ()
{
    const size_t count = 32;
    const size_t payload_size = 4096;
    const size_t block_size =
      zlink::test_large_content_block_size (payload_size);
    std::vector<zlink::msg_t> msgs (count);
    std::promise<void> produced;
    std::promise<void> consumed;
    std::future<void> produced_fut = produced.get_future ();
    std::future<void> consumed_fut = consumed.get_future ();
    size_t remote_bytes_at_exit = 0;
    bool init_ok = true;
    bool close_ok = true;

    std::thread producer ([&] {
        for (size_t i = 0; i < count; ++i)
            init_ok = msgs[i].init_size (payload_size) == 0 && init_ok;
        produced.set_value ();
        consumed_fut.wait ();
        remote_bytes_at_exit = zlink::test_large_content_remote_bytes ();
        //  Exit without allocating again; destructor must free remote_heads.
    });

    produced_fut.wait ();
    for (size_t i = 0; i < count; ++i)
        close_ok = msgs[i].close () == 0 && close_ok;
    consumed.set_value ();
    producer.join ();

    TEST_ASSERT_TRUE_MESSAGE (init_ok, "producer failed to allocate messages");
    TEST_ASSERT_TRUE_MESSAGE (close_ok, "failed to close messages");
    TEST_ASSERT_EQUAL_UINT64 (count * block_size, remote_bytes_at_exit);
}

void test_large_content_remote_return_bounded_while_owner_idle ()
{
    const size_t remote_cap = large_reuse_budget + 64 * 1024;
    const struct
    {
        size_t payload_size;
        size_t count;
    } cases[] = {
      {1536 * 1024, 10}, // 1.5 MB * 10 = 15 MB (> 4 MB)
      {4096, 2048},      // 4 KB * 2048 = 8 MB (> 4 MB)
    };

    for (size_t c = 0; c < sizeof (cases) / sizeof (cases[0]); ++c) {
        const size_t payload_size = cases[c].payload_size;
        const size_t count = cases[c].count;
        std::vector<zlink::msg_t> msgs (count);
        for (size_t i = 0; i < count; ++i)
            TEST_ASSERT_EQUAL_INT (0, msgs[i].init_size (payload_size));

        bool close_ok = true;
        std::thread worker ([&] {
            for (size_t i = 0; i < count; ++i)
                close_ok = msgs[i].close () == 0 && close_ok;
        });
        worker.join ();
        TEST_ASSERT_TRUE_MESSAGE (close_ok, "worker failed to close messages");

        const size_t remote_bytes = zlink::test_large_content_remote_bytes ();
        //  Owner reclaims/drains the bucket after measuring to leave no residue.
        zlink::msg_t reclaim;
        TEST_ASSERT_EQUAL_INT (0, reclaim.init_size (payload_size));
        TEST_ASSERT_EQUAL_INT (0, reclaim.close ());

        TEST_ASSERT_TRUE_MESSAGE (remote_bytes > 0,
                                  "worker returned no block to the idle owner");
        TEST_ASSERT_TRUE_MESSAGE (
          remote_bytes <= remote_cap,
          "remote return bytes exceeded 4 MB + 64 KB while owner stayed idle");
    }
}

void test_large_content_remote_return_bounded_per_owner_alternating ()
{
    const size_t remote_cap = large_reuse_budget + 64 * 1024;
    const size_t count_a = 128;
    const size_t payload_a = 64 * 1024;
    const size_t count_b = 2048;
    const size_t payload_b = 4096;

    std::vector<zlink::msg_t> msgs_a (count_a);
    std::vector<zlink::msg_t> msgs_b (count_b);

    std::promise<void> ready_a;
    std::promise<void> ready_b;
    std::promise<void> done;
    std::future<void> ready_a_fut = ready_a.get_future ();
    std::future<void> ready_b_fut = ready_b.get_future ();
    std::shared_future<void> done_fut = done.get_future ().share ();

    size_t remote_bytes_a = 0;
    size_t remote_bytes_b = 0;
    bool owner_a_ok = true;
    bool owner_b_ok = true;
    bool worker_ok = true;

    std::thread owner_a ([&] {
        for (size_t i = 0; i < count_a; ++i)
            owner_a_ok = msgs_a[i].init_size (payload_a) == 0 && owner_a_ok;
        ready_a.set_value ();
        done_fut.wait ();
        remote_bytes_a = zlink::test_large_content_remote_bytes ();
        zlink::msg_t reclaim;
        owner_a_ok = reclaim.init_size (payload_a) == 0 && owner_a_ok;
        owner_a_ok = reclaim.close () == 0 && owner_a_ok;
    });

    std::thread owner_b ([&] {
        for (size_t i = 0; i < count_b; ++i)
            owner_b_ok = msgs_b[i].init_size (payload_b) == 0 && owner_b_ok;
        ready_b.set_value ();
        done_fut.wait ();
        remote_bytes_b = zlink::test_large_content_remote_bytes ();
        zlink::msg_t reclaim;
        owner_b_ok = reclaim.init_size (payload_b) == 0 && owner_b_ok;
        owner_b_ok = reclaim.close () == 0 && owner_b_ok;
    });

    ready_a_fut.wait ();
    ready_b_fut.wait ();

    //  Single worker alternates closing owner A's 64 KB block and owner B's
    //  4 KB block while both owners stay idle.
    std::thread worker ([&] {
        const size_t max_count = std::max (count_a, count_b);
        for (size_t i = 0; i < max_count; ++i) {
            if (i < count_a)
                worker_ok = msgs_a[i].close () == 0 && worker_ok;
            if (i < count_b)
                worker_ok = msgs_b[i].close () == 0 && worker_ok;
        }
    });
    worker.join ();

    done.set_value ();
    owner_a.join ();
    owner_b.join ();

    TEST_ASSERT_TRUE_MESSAGE (owner_a_ok && owner_b_ok, "owner failed to use its messages");
    TEST_ASSERT_TRUE_MESSAGE (worker_ok, "worker failed to close messages");
    TEST_ASSERT_TRUE_MESSAGE (remote_bytes_a > 0, "worker returned no block to owner A");
    TEST_ASSERT_TRUE_MESSAGE (remote_bytes_b > 0, "worker returned no block to owner B");
    TEST_ASSERT_TRUE_MESSAGE (remote_bytes_a <= remote_cap,
                              "owner A remote return bytes exceeded 4 MB + 64 KB");
    TEST_ASSERT_TRUE_MESSAGE (remote_bytes_b <= remote_cap,
                              "owner B remote return bytes exceeded 4 MB + 64 KB");
}

void test_large_content_remote_counter_no_drift_on_early_reclaim ()
{
    const size_t workers = 96;
    const size_t msgs_per_worker = 12;
    const size_t payload_size = 4096;

    //  Phase 1: 96 workers each close 12 x 4 KB blocks (~48 KB < 64 KB batch)
    //  so no worker flushes before the owner reclaims all blocks.
    //  With a 0-clamped size_t counter, reclaiming ~4.6 MB while remote_bytes
    //  is still 0 loses the entire subtraction; once the workers exit and
    //  flush their pending slots, remote_bytes jumps above the 4 MB cap and
    //  silently disables remote returns.
    std::vector<zlink::msg_t> msgs (workers * msgs_per_worker);
    for (size_t i = 0; i < msgs.size (); ++i)
        TEST_ASSERT_EQUAL_INT (0, msgs[i].init_size (payload_size));

    std::mutex mu;
    std::condition_variable cv;
    size_t closed_count = 0;
    bool exit_workers = false;
    bool workers_ok = true;

    std::vector<std::thread> pool;
    pool.reserve (workers);
    for (size_t w = 0; w < workers; ++w) {
        pool.emplace_back ([&, w] {
            bool ok = true;
            const size_t base = w * msgs_per_worker;
            for (size_t i = 0; i < msgs_per_worker; ++i) {
                if (msgs[base + i].close () != 0)
                    ok = false;
            }
            {
                std::lock_guard<std::mutex> lock (mu);
                workers_ok = workers_ok && ok;
                ++closed_count;
                if (closed_count == workers)
                    cv.notify_all ();
            }
            std::unique_lock<std::mutex> lock (mu);
            cv.wait (lock, [&] { return exit_workers; });
        });
    }

    {
        std::unique_lock<std::mutex> lock (mu);
        cv.wait (lock, [&] { return closed_count == workers; });
    }

    //  Owner reclaims all blocks while every worker's slot is still unflushed.
    //  The workers are still running, so the results are asserted after the join.
    zlink::msg_t reclaim;
    const int reclaim_init_rc = reclaim.init_size (payload_size);
    const int reclaim_close_rc = reclaim.close ();

    //  Release workers so their TLS destructors flush pending slots.
    {
        std::lock_guard<std::mutex> lock (mu);
        exit_workers = true;
    }
    cv.notify_all ();
    for (size_t w = 0; w < workers; ++w)
        pool[w].join ();
    TEST_ASSERT_EQUAL_INT (0, reclaim_init_rc);
    TEST_ASSERT_EQUAL_INT (0, reclaim_close_rc);

    //  All Phase 1 blocks have been reclaimed and all workers have exited:
    //  remote_heads is empty and every slot is flushed.
    const int64_t counter_after_phase1 =
      zlink::test_large_content_remote_bytes_counter ();

    //  Probe: allocate 1 block, let a worker close it, and check owner's
    //  remote list while owner stays idle (before probe worker exits).
    zlink::msg_t probe_msg;
    TEST_ASSERT_EQUAL_INT (0, probe_msg.init_size (payload_size));
    bool probe_done = false;
    bool probe_exit = false;
    bool probe_ok = false;
    std::thread probe_worker ([&] {
        const int rc = probe_msg.close ();
        {
            std::lock_guard<std::mutex> lock (mu);
            probe_ok = (rc == 0);
            probe_done = true;
        }
        cv.notify_all ();
        std::unique_lock<std::mutex> lock (mu);
        cv.wait (lock, [&] { return probe_exit; });
    });
    {
        std::unique_lock<std::mutex> lock (mu);
        cv.wait (lock, [&] { return probe_done; });
    }
    const size_t remote_after = zlink::test_large_content_remote_bytes ();
    {
        std::lock_guard<std::mutex> lock (mu);
        probe_exit = true;
    }
    cv.notify_all ();
    probe_worker.join ();

    //  Reclaim any remaining remote block after probe worker exit.
    zlink::msg_t final_reclaim;
    TEST_ASSERT_EQUAL_INT (0, final_reclaim.init_size (payload_size));
    TEST_ASSERT_EQUAL_INT (0, final_reclaim.close ());

    //  Phase 2: 1,200 single-worker sub-batch push -> owner early reclaim
    //  rounds on a fresh owner thread (empty local_heads) to verify signed
    //  accounting stays within one unflushed batch across repeated cycles.
    int64_t counter_after_phase2 = 0;
    bool phase2_owner_ok = true;
    bool phase2_worker_ok = true;
    std::thread phase2_owner ([&] {
        const size_t rounds = 1200;
        std::vector<zlink::msg_t> round_msgs (msgs_per_worker);
        std::mutex p2_mu;
        std::condition_variable p2_cv;
        bool worker_turn = false;
        bool stop_worker = false;
        bool round_done = false;

        std::thread worker ([&] {
            for (;;) {
                {
                    std::unique_lock<std::mutex> lock (p2_mu);
                    p2_cv.wait (lock, [&] { return worker_turn || stop_worker; });
                    if (stop_worker)
                        break;
                    worker_turn = false;
                }
                bool ok = true;
                for (size_t i = 0; i < msgs_per_worker; ++i) {
                    if (round_msgs[i].close () != 0)
                        ok = false;
                }
                {
                    std::lock_guard<std::mutex> lock (p2_mu);
                    phase2_worker_ok = phase2_worker_ok && ok;
                    round_done = true;
                }
                p2_cv.notify_one ();
            }
        });

        for (size_t r = 0; r < rounds; ++r) {
            for (size_t i = 0; i < msgs_per_worker; ++i)
                phase2_owner_ok =
                  round_msgs[i].init_size (payload_size) == 0 && phase2_owner_ok;
            {
                std::lock_guard<std::mutex> lock (p2_mu);
                round_done = false;
                worker_turn = true;
            }
            p2_cv.notify_one ();
            {
                std::unique_lock<std::mutex> lock (p2_mu);
                p2_cv.wait (lock, [&] { return round_done; });
            }
        }

        //  Reclaim the final round's blocks BEFORE worker exits.
        zlink::msg_t p2_reclaim;
        phase2_owner_ok = p2_reclaim.init_size (payload_size) == 0 && phase2_owner_ok;
        phase2_owner_ok = p2_reclaim.close () == 0 && phase2_owner_ok;

        counter_after_phase2 = zlink::test_large_content_remote_bytes_counter ();

        {
            std::lock_guard<std::mutex> lock (p2_mu);
            stop_worker = true;
        }
        p2_cv.notify_one ();
        worker.join ();
    });
    phase2_owner.join ();

    TEST_ASSERT_TRUE_MESSAGE (workers_ok && probe_ok && phase2_worker_ok,
                              "worker failed to close messages");
    TEST_ASSERT_TRUE_MESSAGE (phase2_owner_ok, "phase 2 owner failed to use its messages");
    //  Every returned byte was charged at worker exit and discharged by the
    //  owner's reclaim, so the counter must balance exactly.
    TEST_ASSERT_EQUAL_INT64_MESSAGE (0, counter_after_phase1,
                                     "remote_bytes counter drifted after phase 1");
    TEST_ASSERT_TRUE_MESSAGE (
      remote_after > 0,
      "remote return must still be accepted after early reclaims");
    //  Only the live worker's slot is uncharged, and it holds less than one batch.
    TEST_ASSERT_TRUE_MESSAGE (
      counter_after_phase2 <= 0,
      "remote_bytes counter drifted upward after phase 2");
    TEST_ASSERT_TRUE_MESSAGE (
      counter_after_phase2 > -static_cast<int64_t> (64 * 1024),
      "remote_bytes counter drifted a full batch downward after phase 2");
}

void test_large_content_cross_thread_stress ()
{
    const int num_producers = 4;
    const int msgs_per_producer = 2000;
    const size_t sizes[] = {64, 1600, 6000, 64 * 1024};
    const size_t num_sizes = sizeof (sizes) / sizeof (sizes[0]);

    std::mutex mu;
    std::condition_variable cv;
    std::vector<zlink::msg_t> queue;
    int active_producers = num_producers;
    std::atomic<int> failures{0};
    std::atomic<size_t> consumed{0};

    std::thread consumer ([&] {
        for (;;) {
            std::vector<zlink::msg_t> local;
            {
                std::unique_lock<std::mutex> lock (mu);
                cv.wait (lock, [&] {
                    return !queue.empty () || active_producers == 0;
                });
                if (queue.empty () && active_producers == 0)
                    break;
                local.swap (queue);
            }
            for (size_t i = 0; i < local.size (); ++i) {
                if (local[i].close () != 0)
                    failures.fetch_add (1, std::memory_order_relaxed);
                consumed.fetch_add (1, std::memory_order_relaxed);
            }
        }
    });

    std::vector<std::thread> producers;
    producers.reserve (num_producers);
    for (int p = 0; p < num_producers; ++p) {
        producers.emplace_back ([&, p] {
            for (int i = 0; i < msgs_per_producer; ++i) {
                const size_t sz = sizes[(p + i) % num_sizes];
                zlink::msg_t msg;
                if (msg.init_size (sz) != 0) {
                    failures.fetch_add (1, std::memory_order_relaxed);
                    continue;
                }
                static_cast<unsigned char *> (msg.data ())[0] =
                  static_cast<unsigned char> ((p + i) & 0xFF);
                {
                    std::lock_guard<std::mutex> lock (mu);
                    queue.push_back (msg);
                }
                cv.notify_one ();
            }
            {
                std::lock_guard<std::mutex> lock (mu);
                --active_producers;
            }
            cv.notify_all ();
        });
    }

    for (std::thread &t : producers)
        t.join ();
    consumer.join ();

    TEST_ASSERT_EQUAL_INT (0, failures.load ());
    TEST_ASSERT_EQUAL_UINT64 (
      static_cast<size_t> (num_producers) * msgs_per_producer,
      consumed.load ());
}

void test_large_content_bucket_reuses_near_sizes ()
{
    const size_t first_size = 1600;
    const size_t second_size = 1601;
    const size_t block_size =
      zlink::test_large_content_block_size (first_size);
    TEST_ASSERT_EQUAL_UINT64 (block_size,
                              zlink::test_large_content_block_size (second_size));

    const size_t bytes_before = zlink::test_large_content_reuse_bytes ();
    zlink::msg_t first;
    TEST_ASSERT_EQUAL_INT (0, first.init_size (first_size));
    const uintptr_t first_addr = reinterpret_cast<uintptr_t> (first.data ());
    TEST_ASSERT_EQUAL_INT (0, first.close ());

    const size_t seeded_bytes = zlink::test_large_content_reuse_bytes ();
    const size_t hits_before = zlink::test_large_content_reuse_hits ();

    zlink::msg_t second;
    TEST_ASSERT_EQUAL_INT (0, second.init_size (second_size));
    const uintptr_t second_addr = reinterpret_cast<uintptr_t> (second.data ());
    const size_t after_bytes = zlink::test_large_content_reuse_bytes ();
    const size_t after_hits = zlink::test_large_content_reuse_hits ();
    TEST_ASSERT_EQUAL_INT (0, second.close ());

    TEST_ASSERT_EQUAL_UINT64 (bytes_before + block_size, seeded_bytes);
    TEST_ASSERT_EQUAL_UINT64 (bytes_before, after_bytes);
    TEST_ASSERT_EQUAL_UINT64 (hits_before + 1, after_hits);
    TEST_ASSERT_EQUAL_UINT64 (first_addr, second_addr);
}

void test_init_view_lmsg_shares_storage ()
{
    zlink::msg_t src;
    zlink::msg_t view;
    TEST_ASSERT_EQUAL_INT (0, src.init_size (128));
    TEST_ASSERT_EQUAL_INT (0, view.init ());

    unsigned char *src_data = static_cast<unsigned char *> (src.data ());
    for (size_t i = 0; i < src.size (); ++i)
        src_data[i] = static_cast<unsigned char> (i & 0xFF);

    TEST_ASSERT_EQUAL_INT (0, view.init_view (src, 8, 64));
    TEST_ASSERT_TRUE (std::memcmp (view.data (), src_data + 8, 64) == 0);

    src_data[10] = 0xAB;
    TEST_ASSERT_EQUAL_UINT8 (0xAB, static_cast<unsigned char *> (view.data ())[2]);

    const size_t cached_bytes = zlink::test_large_content_reuse_bytes ();
    TEST_ASSERT_EQUAL_INT (0, src.close ());
    TEST_ASSERT_EQUAL_UINT64 (cached_bytes, zlink::test_large_content_reuse_bytes ());
    TEST_ASSERT_EQUAL_UINT8 (0xAB, static_cast<unsigned char *> (view.data ())[2]);
    TEST_ASSERT_EQUAL_INT (0, view.close ());
    TEST_ASSERT_EQUAL_UINT64 (cached_bytes + zlink::test_large_content_block_size (128),
                              zlink::test_large_content_reuse_bytes ());
}

void test_init_view_vsm_fallback_copy ()
{
    zlink::msg_t src;
    zlink::msg_t view;
    TEST_ASSERT_EQUAL_INT (0, src.init_size (8));
    TEST_ASSERT_EQUAL_INT (0, view.init ());

    unsigned char *src_data = static_cast<unsigned char *> (src.data ());
    for (size_t i = 0; i < src.size (); ++i)
        src_data[i] = static_cast<unsigned char> (0x10 + i);

    TEST_ASSERT_EQUAL_INT (0, view.init_view (src, 2, 4));
    TEST_ASSERT_TRUE (std::memcmp (view.data (), src_data + 2, 4) == 0);

    src_data[3] = 0xEE;
    TEST_ASSERT_TRUE (static_cast<unsigned char *> (view.data ())[1] != 0xEE);

    TEST_ASSERT_EQUAL_INT (0, view.close ());
    TEST_ASSERT_EQUAL_INT (0, src.close ());
}

void test_init_view_invalid_range ()
{
    zlink::msg_t src;
    zlink::msg_t view;
    TEST_ASSERT_EQUAL_INT (0, src.init_size (16));
    TEST_ASSERT_EQUAL_INT (0, view.init ());

    errno = 0;
    TEST_ASSERT_EQUAL_INT (-1, view.init_view (src, 10, 7));
    TEST_ASSERT_EQUAL_INT (EINVAL, errno);

    TEST_ASSERT_EQUAL_INT (0, view.close ());
    TEST_ASSERT_EQUAL_INT (0, src.close ());
}

void on_msg_view_test_free (void *data_, void *hint_)
{
    if (hint_) {
        int *counter = static_cast<int *> (hint_);
        ++(*counter);
    }
    std::free (data_);
}

void test_init_view_from_zcmsg ()
{
    zlink::msg_t src;
    zlink::msg_t view;
    zlink::msg_t::content_t content;
    int free_counter = 0;

    unsigned char *payload = static_cast<unsigned char *> (std::malloc (96));
    TEST_ASSERT_TRUE (payload != NULL);
    std::memset (payload, 0x42, 96);

    TEST_ASSERT_EQUAL_INT (0, src.init ());
    TEST_ASSERT_EQUAL_INT (0,
                           src.init (payload, 96, on_msg_view_test_free, &free_counter, &content));
    TEST_ASSERT_TRUE (src.is_zcmsg ());

    TEST_ASSERT_EQUAL_INT (0, view.init ());
    TEST_ASSERT_EQUAL_INT (0, view.init_view (src, 4, 32));
    TEST_ASSERT_EQUAL_UINT (32, (unsigned int) view.size ());
    TEST_ASSERT_TRUE (std::memcmp (view.data (), payload + 4, 32) == 0);

    TEST_ASSERT_EQUAL_INT (0, src.close ());
    TEST_ASSERT_EQUAL_INT (0, free_counter);
    TEST_ASSERT_EQUAL_INT (0, view.close ());
    TEST_ASSERT_EQUAL_INT (1, free_counter);
}

void test_nested_views_preserve_extent_through_copy_and_move ()
{
    const size_t cached_bytes = zlink::test_large_content_reuse_bytes ();
    unsigned char *payload = static_cast<unsigned char *> (std::malloc (128));
    TEST_ASSERT_NOT_NULL (payload);
    for (size_t i = 0; i < 128; ++i)
        payload[i] = static_cast<unsigned char> (i);
    int free_counter = 0;
    zlink::msg_t source;
    zlink::msg_t view;
    zlink::msg_t nested;
    zlink::msg_t copied;
    zlink::msg_t moved;
    TEST_ASSERT_EQUAL_INT (0,
                           source.init_data (payload, 128, on_msg_view_test_free, &free_counter));
    TEST_ASSERT_EQUAL_INT (0, view.init ());
    TEST_ASSERT_EQUAL_INT (0, nested.init ());
    TEST_ASSERT_EQUAL_INT (0, copied.init ());
    TEST_ASSERT_EQUAL_INT (0, moved.init ());

    TEST_ASSERT_EQUAL_INT (0, view.init_view (source, 8, 64));
    TEST_ASSERT_EQUAL_INT (0, nested.init_view (view, 12, 32));
    TEST_ASSERT_EQUAL_INT (0, copied.copy (nested));
    TEST_ASSERT_EQUAL_INT (0, moved.move (nested));
    TEST_ASSERT_EQUAL_UINT64 (128, source.size ());
    TEST_ASSERT_EQUAL_UINT64 (64, view.size ());
    TEST_ASSERT_EQUAL_UINT64 (0, nested.size ());
    TEST_ASSERT_EQUAL_INT (0, source.close ());
    TEST_ASSERT_EQUAL_INT (0, view.close ());
    TEST_ASSERT_EQUAL_INT (0, nested.close ());
    TEST_ASSERT_EQUAL_INT (0, free_counter);

    TEST_ASSERT_EQUAL_UINT64 (32, moved.size ());
    TEST_ASSERT_EQUAL_UINT64 (32, copied.size ());
    TEST_ASSERT_EQUAL_PTR (payload + 20, moved.data ());
    TEST_ASSERT_EQUAL_PTR (moved.data (), copied.data ());
    TEST_ASSERT_EQUAL_INT (0, moved.close ());
    TEST_ASSERT_EQUAL_INT (0, free_counter);
    TEST_ASSERT_EQUAL_UINT8 (20, static_cast<unsigned char *> (copied.data ())[0]);
    TEST_ASSERT_EQUAL_UINT8 (51, static_cast<unsigned char *> (copied.data ())[31]);
    TEST_ASSERT_EQUAL_INT (0, copied.close ());
    TEST_ASSERT_EQUAL_INT (1, free_counter);
    TEST_ASSERT_EQUAL_UINT64 (cached_bytes, zlink::test_large_content_reuse_bytes ());
}

//  Each worker destroys its slice pool at exit, so ASan/LSan checks both
//  metadata disposal and payload disposal for the selected final-reference path.
static void run_nested_view_release (int path_)
{
    unsigned char *payload = static_cast<unsigned char *> (std::malloc (128));
    TEST_ASSERT_NOT_NULL (payload);
    int free_counter = 0;
    zlink::msg_t::content_t external_content;
    zlink::msg_t source;
    zlink::msg_t view;
    zlink::msg_t nested;
    TEST_ASSERT_EQUAL_INT (0, source.init_external_storage (&external_content, payload, 128,
                                                            on_msg_view_test_free, &free_counter));
    TEST_ASSERT_EQUAL_INT (0, view.init ());
    TEST_ASSERT_EQUAL_INT (0, nested.init ());
    TEST_ASSERT_EQUAL_INT (0, view.init_view (source, 8, 96));
    TEST_ASSERT_EQUAL_INT (0, nested.init_view (view, 8, 64));
    TEST_ASSERT_EQUAL_INT (0, source.close ());
    TEST_ASSERT_EQUAL_INT (0, free_counter);

    if (path_ == 2) {
        TEST_ASSERT_EQUAL_INT (0, view.close ());
        TEST_ASSERT_EQUAL_INT (0, free_counter);
        TEST_ASSERT_EQUAL_INT (0, nested.close ());
    } else {
        TEST_ASSERT_EQUAL_INT (0, nested.close ());
        TEST_ASSERT_EQUAL_INT (0, free_counter);
        if (path_ == 0)
            TEST_ASSERT_EQUAL_INT (0, view.close ());
        else
            TEST_ASSERT_FALSE (view.rm_refs (1));
    }
    TEST_ASSERT_EQUAL_INT (1, free_counter);
}

void test_nested_view_last_reference_close ()
{
    std::thread worker (run_nested_view_release, 0);
    worker.join ();
}

void test_nested_view_last_reference_rm_refs ()
{
    std::thread worker (run_nested_view_release, 1);
    worker.join ();
}

void test_nested_view_last_reference_callback ()
{
    std::thread worker (run_nested_view_release, 2);
    worker.join ();
}

static void init_command_msg (zlink::msg_t &msg_, const size_t size_, const unsigned char flags_)
{
    TEST_ASSERT_EQUAL_INT (0, msg_.init_size (size_));
    msg_.set_flags (flags_);
}

void test_command_body_size_for_well_formed_commands ()
{
    zlink::msg_t ping;
    zlink::msg_t pong;
    zlink::msg_t subscribe;
    zlink::msg_t cancel;

    init_command_msg (ping, 7, zlink::msg_t::command | zlink::msg_t::ping);
    init_command_msg (pong, 5, zlink::msg_t::command | zlink::msg_t::pong);
    init_command_msg (subscribe, 13, zlink::msg_t::command | zlink::msg_t::subscribe);
    init_command_msg (cancel, 9, zlink::msg_t::command | zlink::msg_t::cancel);

    TEST_ASSERT_EQUAL_UINT (2, (unsigned int) ping.command_body_size ());
    TEST_ASSERT_EQUAL_PTR (static_cast<unsigned char *> (ping.data ()) + 5, ping.command_body ());
    TEST_ASSERT_EQUAL_UINT (0, (unsigned int) pong.command_body_size ());
    TEST_ASSERT_EQUAL_PTR (static_cast<unsigned char *> (pong.data ()) + 5, pong.command_body ());
    TEST_ASSERT_EQUAL_UINT (3, (unsigned int) subscribe.command_body_size ());
    TEST_ASSERT_EQUAL_PTR (static_cast<unsigned char *> (subscribe.data ()) + 10,
                           subscribe.command_body ());
    TEST_ASSERT_EQUAL_UINT (2, (unsigned int) cancel.command_body_size ());
    TEST_ASSERT_EQUAL_PTR (static_cast<unsigned char *> (cancel.data ()) + 7,
                           cancel.command_body ());

    TEST_ASSERT_EQUAL_INT (0, cancel.close ());
    TEST_ASSERT_EQUAL_INT (0, subscribe.close ());
    TEST_ASSERT_EQUAL_INT (0, pong.close ());
    TEST_ASSERT_EQUAL_INT (0, ping.close ());
}

void test_command_body_size_clamps_malformed_commands ()
{
    zlink::msg_t ping;
    zlink::msg_t subscribe;
    zlink::msg_t cancel;
    zlink::msg_t inproc_subscribe;

    init_command_msg (ping, 4, zlink::msg_t::command | zlink::msg_t::ping);
    init_command_msg (subscribe, 9, zlink::msg_t::command | zlink::msg_t::subscribe);
    init_command_msg (cancel, 6, zlink::msg_t::command | zlink::msg_t::cancel);
    init_command_msg (inproc_subscribe, 3, zlink::msg_t::subscribe);

    TEST_ASSERT_EQUAL_UINT (0, (unsigned int) ping.command_body_size ());
    TEST_ASSERT_NULL (ping.command_body ());
    TEST_ASSERT_EQUAL_UINT (0, (unsigned int) subscribe.command_body_size ());
    TEST_ASSERT_NULL (subscribe.command_body ());
    TEST_ASSERT_EQUAL_UINT (0, (unsigned int) cancel.command_body_size ());
    TEST_ASSERT_NULL (cancel.command_body ());
    TEST_ASSERT_EQUAL_UINT (3, (unsigned int) inproc_subscribe.command_body_size ());
    TEST_ASSERT_EQUAL_PTR (inproc_subscribe.data (), inproc_subscribe.command_body ());

    TEST_ASSERT_EQUAL_INT (0, inproc_subscribe.close ());
    TEST_ASSERT_EQUAL_INT (0, cancel.close ());
    TEST_ASSERT_EQUAL_INT (0, subscribe.close ());
    TEST_ASSERT_EQUAL_INT (0, ping.close ());
}

int main (void)
{
    UNITY_BEGIN ();

    zlink::initialize_network ();
    setup_test_environment ();

    RUN_TEST (test_large_content_reuses_same_size_batch);
    RUN_TEST (test_large_content_rejects_oversized_block);
    RUN_TEST (test_large_content_pool_is_freed_at_thread_exit);
    RUN_TEST (test_large_content_returns_to_owner_thread);
    RUN_TEST (test_init_view_lmsg_shares_storage);
    RUN_TEST (test_init_view_vsm_fallback_copy);
    RUN_TEST (test_init_view_invalid_range);
    RUN_TEST (test_init_view_from_zcmsg);
    RUN_TEST (test_nested_views_preserve_extent_through_copy_and_move);
    RUN_TEST (test_nested_view_last_reference_close);
    RUN_TEST (test_nested_view_last_reference_rm_refs);
    RUN_TEST (test_nested_view_last_reference_callback);
    RUN_TEST (test_command_body_size_for_well_formed_commands);
    RUN_TEST (test_command_body_size_clamps_malformed_commands);
    //  Run each case with a fresh thread-local pool and its own Unity scope.
    std::thread ([] { RUN_TEST (test_large_content_reuses_mixed_size_batches); }).join ();
    std::thread ([] { RUN_TEST (test_large_content_bounds_search_for_conflicting_sizes); }).join ();
    std::thread ([] { RUN_TEST (test_large_content_remote_close_after_owner_exit); }).join ();
    std::thread ([] { RUN_TEST (test_large_content_remote_list_freed_on_owner_exit); }).join ();
    std::thread ([] {
        RUN_TEST (test_large_content_remote_return_bounded_while_owner_idle);
    }).join ();
    std::thread ([] {
        RUN_TEST (test_large_content_remote_return_bounded_per_owner_alternating);
    }).join ();
    std::thread ([] {
        RUN_TEST (test_large_content_remote_counter_no_drift_on_early_reclaim);
    }).join ();
    std::thread ([] { RUN_TEST (test_large_content_cross_thread_stress); }).join ();
    std::thread ([] { RUN_TEST (test_large_content_bucket_reuses_near_sizes); }).join ();

    zlink::shutdown_network ();
    return UNITY_END ();
}
