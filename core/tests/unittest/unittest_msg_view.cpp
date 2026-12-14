/* SPDX-License-Identifier: MPL-2.0 */

#include "../testutil.hpp"

#include "core/msg.hpp"
#include "utils/ip.hpp"

#include <algorithm>
#include <cstdlib>
#include <cstring>
#include <future>
#include <thread>
#include <unity.h>

namespace zlink
{
size_t test_large_content_reuse_hits ();
size_t test_large_content_reuse_bytes ();
size_t test_large_content_reuse_max_search ();
}

namespace
{
const size_t large_payload_size = 64 * 1024;
const size_t large_block_size = sizeof (zlink::msg_t::content_t) + large_payload_size;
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

void test_large_content_requires_exact_size ()
{
    const size_t payload_size = large_payload_size / 2;
    const size_t bytes_before = zlink::test_large_content_reuse_bytes ();
    zlink::msg_t exact;
    TEST_ASSERT_EQUAL_INT (0, exact.init_size (payload_size));
    TEST_ASSERT_EQUAL_INT (0, exact.close ());
    const size_t seeded_bytes = zlink::test_large_content_reuse_bytes ();
    const size_t hits_before = zlink::test_large_content_reuse_hits ();

    zlink::msg_t different;
    TEST_ASSERT_EQUAL_INT (0, different.init_size (payload_size + 1));
    const size_t different_bytes = zlink::test_large_content_reuse_bytes ();
    const size_t different_hits = zlink::test_large_content_reuse_hits ();

    TEST_ASSERT_EQUAL_INT (0, exact.init_size (payload_size));
    const size_t exact_bytes = zlink::test_large_content_reuse_bytes ();
    const size_t exact_hits = zlink::test_large_content_reuse_hits ();
    TEST_ASSERT_EQUAL_INT (0, exact.close ());
    TEST_ASSERT_EQUAL_INT (0, different.close ());

    TEST_ASSERT_EQUAL_UINT64 (bytes_before + sizeof (zlink::msg_t::content_t) + payload_size,
                               seeded_bytes);
    TEST_ASSERT_EQUAL_UINT64 (seeded_bytes, different_bytes);
    TEST_ASSERT_EQUAL_UINT64 (hits_before, different_hits);
    TEST_ASSERT_EQUAL_UINT64 (bytes_before, exact_bytes);
    TEST_ASSERT_EQUAL_UINT64 (hits_before + 1, exact_hits);
}

void test_large_content_pool_is_freed_at_thread_exit ()
{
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

void test_large_content_stays_with_closing_thread ()
{
    const size_t payload_size = 4096;
    const size_t block_size = sizeof (zlink::msg_t::content_t) + payload_size;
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
    const int init_rc = message.init_size (payload_size);
    const uintptr_t second_address =
      init_rc == 0 ? reinterpret_cast<uintptr_t> (message.data ()) : 0;
    main_allocated.set_value ();
    worker.join ();

    TEST_ASSERT_EQUAL_INT (0, close_rc);
    TEST_ASSERT_EQUAL_INT (0, init_rc);
    TEST_ASSERT_EQUAL_INT (0, message.close ());
    TEST_ASSERT_EQUAL_UINT64 (block_size, cached_on_worker);
    TEST_ASSERT_EQUAL_UINT64 (hits_before, zlink::test_large_content_reuse_hits ());
    TEST_ASSERT_TRUE (first_address != second_address);
    TEST_ASSERT_EQUAL_UINT64 (1, worker_hits);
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
    const size_t header_size = sizeof (zlink::msg_t::content_t);
    const size_t first_block_size = 512;
    const size_t seed_count = 64;
    const size_t distinct_sizes = 256;
    const size_t bytes_before = zlink::test_large_content_reuse_bytes ();
    zlink::msg_t seed[seed_count];
    for (size_t i = 0; i < seed_count; ++i)
        TEST_ASSERT_EQUAL_INT (0, seed[i].init_size (first_block_size - header_size));
    for (size_t i = 0; i < seed_count; ++i)
        TEST_ASSERT_EQUAL_INT (0, seed[i].close ());
    TEST_ASSERT_EQUAL_UINT64 (bytes_before + seed_count * first_block_size,
                              zlink::test_large_content_reuse_bytes ());

    const size_t hits_before = zlink::test_large_content_reuse_hits ();
    size_t first_replacement_bytes = 0;
    for (size_t i = 1; i <= distinct_sizes; ++i) {
        //  Every full block size stays in [512, 1024).
        const size_t payload_size = first_block_size + i - header_size;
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
    TEST_ASSERT_EQUAL_UINT64 (hits_before + distinct_sizes,
                              zlink::test_large_content_reuse_hits ());
    TEST_ASSERT_EQUAL_UINT64 (bytes_before + first_block_size + 1, first_replacement_bytes);
    TEST_ASSERT_EQUAL_UINT64 (bytes_before + first_block_size + distinct_sizes,
                              zlink::test_large_content_reuse_bytes ());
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
    TEST_ASSERT_EQUAL_UINT64 (cached_bytes + sizeof (zlink::msg_t::content_t) + 128,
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
    RUN_TEST (test_large_content_requires_exact_size);
    RUN_TEST (test_large_content_pool_is_freed_at_thread_exit);
    RUN_TEST (test_large_content_stays_with_closing_thread);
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

    zlink::shutdown_network ();
    return UNITY_END ();
}
