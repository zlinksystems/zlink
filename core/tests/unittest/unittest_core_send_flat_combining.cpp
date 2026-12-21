/* SPDX-License-Identifier: MPL-2.0 */

#include "testutil.hpp"
#include "testutil_unity.hpp"

#include "api/socket/socket_api_internal.hpp"
#include "core/msg.hpp"
#include "sockets/common/socket_base.hpp"
#include "sockets/common/socket_public_handle.hpp"

#include <atomic>
#include <chrono>
#include <cstdint>
#include <cstring>
#include <string>
#include <thread>
#include <vector>

SETUP_TEARDOWN_TESTCONTEXT

namespace
{
const int k_sender_threads = 8;
const int k_msgs_per_thread = 5000;
const int k_total_msgs = k_sender_threads * k_msgs_per_thread;
const int k_timeout_ms = 5000;

struct payload_t
{
    uint32_t tid;
    uint32_t seq;
    uint32_t checksum;
};

uint32_t compute_checksum (uint32_t tid_, uint32_t seq_)
{
    return (tid_ * UINT32_C (2654435761)) ^ (seq_ * UINT32_C (2246822519)) ^ UINT32_C (0x5a5aa5a5);
}

void init_payload_msg (zlink_msg_t *msg_, uint32_t tid_, uint32_t seq_)
{
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, zlink_msg_init_size (msg_, sizeof (payload_t)));
    payload_t p;
    p.tid = tid_;
    p.seq = seq_;
    p.checksum = compute_checksum (tid_, seq_);
    memcpy (zlink_msg_data (msg_), &p, sizeof (p));
}

void configure_socket (void *sock_, uint64_t hwm_bytes_)
{
    const int linger = 0;
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK,
                           zlink_set_option (sock_, ZLINK_OPT_LINGER, &linger, sizeof (linger)));
    TEST_ASSERT_EQUAL_INT (
      ZLINK_CONFIG_OK,
      zlink_set_option (sock_, ZLINK_OPT_SNDTIMEO, &k_timeout_ms, sizeof (k_timeout_ms)));
    TEST_ASSERT_EQUAL_INT (
      ZLINK_CONFIG_OK,
      zlink_set_option (sock_, ZLINK_OPT_RCVTIMEO, &k_timeout_ms, sizeof (k_timeout_ms)));
    if (hwm_bytes_ > 0) {
        TEST_ASSERT_EQUAL_INT (
          ZLINK_CONFIG_OK,
          zlink_set_option (sock_, ZLINK_OPT_SNDHWM, &hwm_bytes_, sizeof (hwm_bytes_)));
        TEST_ASSERT_EQUAL_INT (
          ZLINK_CONFIG_OK,
          zlink_set_option (sock_, ZLINK_OPT_RCVHWM, &hwm_bytes_, sizeof (hwm_bytes_)));
    }
}

void wait_ready_pair_dealer_router (void *dealer_,
                                    void *router_,
                                    const char *endpoint_,
                                    zlink_routing_id_t *dealer_rid_out_)
{
    TEST_ASSERT_EQUAL_INT (ZLINK_CONNECT_OK, zlink_bind (router_, endpoint_));
    TEST_ASSERT_EQUAL_INT (ZLINK_CONNECT_OK, zlink_connect (dealer_, endpoint_));

    zlink_msg_t hello;
    init_payload_msg (&hello, 0xffffffffu, 0xffffffffu);
    TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_OK,
                           zlink_send (dealer_, &hello, 1, ZLINK_SEND_FLAGS_NONE, NULL, NULL));

    const zlink_routing_id_t *rid = NULL;
    uint64_t req_seq = 0;
    zlink_msg_t parts[2];
    size_t part_count = 0;
    TEST_ASSERT_EQUAL_INT (ZLINK_RECV_OK, zlink_router_recv (router_, &rid, &req_seq, parts, 2,
                                                             &part_count, ZLINK_RECV_FLAGS_NONE));
    TEST_ASSERT_NOT_NULL (rid);
    TEST_ASSERT_EQUAL_UINT64 (1, part_count);
    TEST_ASSERT_EQUAL_UINT64 (sizeof (payload_t), zlink_msg_size (&parts[0]));
    if (dealer_rid_out_)
        *dealer_rid_out_ = *rid;
    zlink_multipart_close (parts, part_count);
}

void verify_and_record_payload (const zlink_msg_t *msg_, std::vector<uint8_t> &seen_)
{
    TEST_ASSERT_EQUAL_UINT64 (sizeof (payload_t), zlink_msg_size (msg_));
    payload_t p;
    memcpy (&p, zlink_msg_data (const_cast<zlink_msg_t *> (msg_)), sizeof (p));
    TEST_ASSERT_TRUE (p.tid < static_cast<uint32_t> (k_sender_threads));
    TEST_ASSERT_TRUE (p.seq < static_cast<uint32_t> (k_msgs_per_thread));
    TEST_ASSERT_EQUAL_UINT32 (compute_checksum (p.tid, p.seq), p.checksum);
    const size_t idx = static_cast<size_t> (p.tid) * static_cast<size_t> (k_msgs_per_thread)
                       + static_cast<size_t> (p.seq);
    TEST_ASSERT_EQUAL_UINT8_MESSAGE (0, seen_[idx], "duplicate message received");
    seen_[idx] = 1;
}

// Test 1a: DEALER -> ROUTER 8 threads x 5,000 msgs = 40,000 msgs integrity.
void test_dealer_to_router_concurrent_integrity ()
{
    void *router = test_context_socket (ZLINK_SOCKET_ROUTER);
    void *dealer = test_context_socket (ZLINK_SOCKET_DEALER);
    configure_socket (router, 64u * 1024u * 1024u);
    configure_socket (dealer, 64u * 1024u * 1024u);

    zlink_routing_id_t dealer_rid;
    wait_ready_pair_dealer_router (dealer, router, "inproc://fc-d2r", &dealer_rid);

    std::atomic<bool> go (false);
    std::atomic<int> ready_count (0);
    std::vector<std::thread> senders;
    senders.reserve (k_sender_threads);
    for (int t = 0; t < k_sender_threads; ++t) {
        senders.emplace_back ([dealer, t, &go, &ready_count] () {
            ready_count.fetch_add (1, std::memory_order_release);
            while (!go.load (std::memory_order_acquire))
                std::this_thread::yield ();
            for (int i = 0; i < k_msgs_per_thread; ++i) {
                zlink_msg_t msg;
                init_payload_msg (&msg, static_cast<uint32_t> (t), static_cast<uint32_t> (i));
                const zlink_submit_result_t rc =
                  zlink_send (dealer, &msg, 1, ZLINK_SEND_FLAGS_NONE, NULL, NULL);
                TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_OK, rc);
            }
        });
    }

    while (ready_count.load (std::memory_order_acquire) < k_sender_threads)
        std::this_thread::yield ();
    go.store (true, std::memory_order_release);

    std::vector<uint8_t> seen (k_total_msgs, 0);
    for (int i = 0; i < k_total_msgs; ++i) {
        const zlink_routing_id_t *src_rid = NULL;
        uint64_t req_seq = 0;
        zlink_msg_t parts[2];
        size_t part_count = 0;
        const zlink_recv_result_t rc = zlink_router_recv (router, &src_rid, &req_seq, parts, 2,
                                                          &part_count, ZLINK_RECV_FLAGS_NONE);
        TEST_ASSERT_EQUAL_INT (ZLINK_RECV_OK, rc);
        TEST_ASSERT_EQUAL_UINT64 (1, part_count);
        verify_and_record_payload (&parts[0], seen);
        zlink_multipart_close (parts, part_count);
    }

    for (auto &th : senders)
        th.join ();

    for (int i = 0; i < k_total_msgs; ++i)
        TEST_ASSERT_EQUAL_UINT8_MESSAGE (1, seen[i], "missing message");

    test_context_socket_close_zero_linger (dealer);
    test_context_socket_close_zero_linger (router);
}

// Test 1b: ROUTER -> DEALER routed 8 threads x 5,000 msgs = 40,000 msgs integrity.
void test_router_to_dealer_concurrent_integrity ()
{
    void *router = test_context_socket (ZLINK_SOCKET_ROUTER);
    void *dealer = test_context_socket (ZLINK_SOCKET_DEALER);
    configure_socket (router, 64u * 1024u * 1024u);
    configure_socket (dealer, 64u * 1024u * 1024u);

    zlink_routing_id_t dealer_rid;
    wait_ready_pair_dealer_router (dealer, router, "inproc://fc-r2d", &dealer_rid);

    std::atomic<bool> go (false);
    std::atomic<int> ready_count (0);
    std::vector<std::thread> senders;
    senders.reserve (k_sender_threads);
    for (int t = 0; t < k_sender_threads; ++t) {
        senders.emplace_back ([router, dealer_rid, t, &go, &ready_count] () {
            ready_count.fetch_add (1, std::memory_order_release);
            while (!go.load (std::memory_order_acquire))
                std::this_thread::yield ();
            for (int i = 0; i < k_msgs_per_thread; ++i) {
                zlink_msg_t msg;
                init_payload_msg (&msg, static_cast<uint32_t> (t), static_cast<uint32_t> (i));
                const zlink_submit_result_t rc =
                  zlink_send_rid (router, &dealer_rid, &msg, 1, ZLINK_SEND_FLAGS_NONE, NULL, NULL);
                TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_OK, rc);
            }
        });
    }

    while (ready_count.load (std::memory_order_acquire) < k_sender_threads)
        std::this_thread::yield ();
    go.store (true, std::memory_order_release);

    std::vector<uint8_t> seen (k_total_msgs, 0);
    for (int i = 0; i < k_total_msgs; ++i) {
        zlink_msg_t parts[2];
        size_t part_count = 0;
        const zlink_recv_result_t rc =
          zlink_recv (dealer, NULL, parts, 2, &part_count, ZLINK_RECV_FLAGS_NONE);
        TEST_ASSERT_EQUAL_INT (ZLINK_RECV_OK, rc);
        TEST_ASSERT_EQUAL_UINT64 (1, part_count);
        verify_and_record_payload (&parts[0], seen);
        zlink_multipart_close (parts, part_count);
    }

    for (auto &th : senders)
        th.join ();

    for (int i = 0; i < k_total_msgs; ++i)
        TEST_ASSERT_EQUAL_UINT8_MESSAGE (1, seen[i], "missing message");

    test_context_socket_close_zero_linger (dealer);
    test_context_socket_close_zero_linger (router);
}

// Test 2: Verify combiner actually batches contended senders without losing nodes.
void test_contention_batches_combined ()
{
    void *router = test_context_socket (ZLINK_SOCKET_ROUTER);
    void *dealer = test_context_socket (ZLINK_SOCKET_DEALER);
    configure_socket (router, 64u * 1024u * 1024u);
    configure_socket (dealer, 64u * 1024u * 1024u);

    zlink_routing_id_t dealer_rid;
    wait_ready_pair_dealer_router (dealer, router, "inproc://fc-batch", &dealer_rid);

    zlink::socket_base_t *const dealer_core = as_socket_handle (dealer).socket;
    TEST_ASSERT_NOT_NULL (dealer_core);

    // Hold the socket turn briefly while 8 sender threads enqueue into FC so
    // the combiner is guaranteed to observe a multi-item batch deterministically.
    const int k_batch_threads = 8;
    std::atomic<int> started (0);
    std::vector<std::thread> senders;
    senders.reserve (k_batch_threads);

    dealer_core->test_lock_public_api_sync ();
    for (int t = 0; t < k_batch_threads; ++t) {
        senders.emplace_back ([dealer_core, t, &started] () {
            started.fetch_add (1, std::memory_order_release);
            zlink::msg_t msg;
            TEST_ASSERT_EQUAL_INT (0, msg.init_size (sizeof (payload_t)));
            payload_t p;
            p.tid = static_cast<uint32_t> (t);
            p.seq = 0;
            p.checksum = compute_checksum (p.tid, p.seq);
            memcpy (msg.data (), &p, sizeof (p));
            const int rc = dealer_core->send_complete_record (&msg, ZLINK_DONTWAIT);
            TEST_ASSERT_EQUAL_INT (0, rc);
            TEST_ASSERT_EQUAL_INT (0, msg.close ());
        });
    }

    const auto deadline = std::chrono::steady_clock::now () + std::chrono::seconds (5);
    while (dealer_core->test_send_fc_enqueued_count () < static_cast<uint64_t> (k_batch_threads)) {
        TEST_ASSERT_TRUE_MESSAGE (std::chrono::steady_clock::now () < deadline,
                                  "waiters did not enqueue into FC queue");
        std::this_thread::yield ();
    }

    // Send one message as the combiner owner; its exit drains all 8 waiters.
    {
        dealer_core->test_unlock_public_api_sync ();
    }

    for (auto &th : senders)
        th.join ();

    const uint64_t enqueued = dealer_core->test_send_fc_enqueued_count ();
    const uint64_t combined = dealer_core->test_send_fc_combined_count ();
    const uint64_t max_batch = dealer_core->test_send_fc_max_batch_size ();

    TEST_ASSERT_EQUAL_UINT64 (static_cast<uint64_t> (k_batch_threads), enqueued);
    TEST_ASSERT_EQUAL_UINT64 (enqueued, combined);
    TEST_ASSERT_TRUE_MESSAGE (max_batch >= 2, "expected combiner to merge multiple requests");

    // Verify all 8 messages arrived cleanly on ROUTER.
    for (int i = 0; i < k_batch_threads; ++i) {
        const zlink_routing_id_t *src_rid = NULL;
        uint64_t req_seq = 0;
        zlink_msg_t parts[2];
        size_t part_count = 0;
        TEST_ASSERT_EQUAL_INT (ZLINK_RECV_OK,
                               zlink_router_recv (router, &src_rid, &req_seq, parts, 2, &part_count,
                                                  ZLINK_RECV_FLAGS_NONE));
        TEST_ASSERT_EQUAL_UINT64 (1, part_count);
        zlink_multipart_close (parts, part_count);
    }

    test_context_socket_close_zero_linger (dealer);
    test_context_socket_close_zero_linger (router);
}

// Test 3: Concurrent send() + zlink_close() lifetime safety (10 iterations).
void test_concurrent_send_close_lifetime_safety ()
{
    void *ctx = get_test_context ();
    for (int iter = 0; iter < 10; ++iter) {
        void *router = zlink_socket (ctx, ZLINK_SOCKET_ROUTER);
        void *dealer = zlink_socket (ctx, ZLINK_SOCKET_DEALER);
        TEST_ASSERT_NOT_NULL (router);
        TEST_ASSERT_NOT_NULL (dealer);
        configure_socket (router, 64u * 1024u);
        configure_socket (dealer, 64u * 1024u);

        char endpoint[64];
        snprintf (endpoint, sizeof (endpoint), "inproc://fc-close-%d", iter);
        zlink_routing_id_t dealer_rid;
        wait_ready_pair_dealer_router (dealer, router, endpoint, &dealer_rid);

        std::atomic<bool> stop (false);
        std::atomic<int> started (0);
        std::atomic<int> shutdown_seen (0);
        std::vector<std::thread> senders;
        senders.reserve (k_sender_threads);
        for (int t = 0; t < k_sender_threads; ++t) {
            senders.emplace_back ([dealer, &stop, &started, &shutdown_seen] () {
                started.fetch_add (1, std::memory_order_release);
                while (!stop.load (std::memory_order_acquire)) {
                    zlink_msg_t msg;
                    if (zlink_msg_init_size (&msg, 16) != ZLINK_CONFIG_OK)
                        break;
                    memset (zlink_msg_data (&msg), 0x42, 16);
                    const zlink_submit_result_t rc =
                      zlink_send (dealer, &msg, 1, ZLINK_SEND_FLAGS_DONTWAIT, NULL, NULL);
                    if (rc == ZLINK_SUBMIT_TERMINATED || rc == ZLINK_SUBMIT_INVALID_HANDLE) {
                        shutdown_seen.fetch_add (1, std::memory_order_relaxed);
                        break;
                    }
                    if (rc != ZLINK_SUBMIT_OK)
                        zlink_msg_close (&msg);
                }
            });
        }

        while (started.load (std::memory_order_acquire) < k_sender_threads)
            std::this_thread::yield ();
        std::this_thread::sleep_for (std::chrono::milliseconds (2));

        // zlink_close may return EBUSY transiently while senders hold inflight;
        // retry until close succeeds so senders observe ESHUTDOWN cleanly.
        int close_rc = -1;
        for (int retry = 0; retry < 500; ++retry) {
            close_rc = zlink_close (dealer);
            if (close_rc == ZLINK_CLOSE_OK)
                break;
            std::this_thread::sleep_for (std::chrono::milliseconds (1));
        }
        stop.store (true, std::memory_order_release);

        for (auto &th : senders)
            th.join ();

        TEST_ASSERT_EQUAL_INT (ZLINK_CLOSE_OK, close_rc);
        TEST_ASSERT_EQUAL_INT (ZLINK_CLOSE_OK, zlink_close (router));
    }
}

// Test 4: HWM backpressure returns EAGAIN for DONTWAIT and blocking send falls
// back cleanly without deadlocking other senders.
void test_hwm_backpressure_and_blocking_fallback ()
{
    void *router = test_context_socket (ZLINK_SOCKET_ROUTER);
    void *dealer = test_context_socket (ZLINK_SOCKET_DEALER);
    configure_socket (router, 128u);
    configure_socket (dealer, 128u);

    zlink_routing_id_t dealer_rid;
    wait_ready_pair_dealer_router (dealer, router, "inproc://fc-hwm", &dealer_rid);

    zlink::socket_base_t *const dealer_core = as_socket_handle (dealer).socket;
    TEST_ASSERT_NOT_NULL (dealer_core);

    // Fill pipe until DONTWAIT hits EAGAIN.
    int filled = 0;
    for (int i = 0; i < 1000; ++i) {
        zlink::msg_t msg;
        TEST_ASSERT_EQUAL_INT (0, msg.init_size (32));
        memset (msg.data (), 0x77, 32);
        const int rc = dealer_core->send_complete_record (&msg, ZLINK_DONTWAIT);
        if (rc != 0) {
            TEST_ASSERT_EQUAL_INT (EAGAIN, errno);
            TEST_ASSERT_EQUAL_INT (0, msg.close ());
            break;
        }
        TEST_ASSERT_EQUAL_INT (0, msg.close ());
        ++filled;
    }
    TEST_ASSERT_TRUE_MESSAGE (filled > 0, "pipe did not accept any message");

    // Enqueue one blocking send and one DONTWAIT send while sync is held.
    // When sync is released, combiner must NOT block on the blocking send:
    // it marks fallback=true for blocking and returns EAGAIN for DONTWAIT.
    std::atomic<int> blocking_rc (-99);
    std::atomic<int> dontwait_rc (-99);
    std::atomic<int> dontwait_err (0);

    dealer_core->test_lock_public_api_sync ();
    std::thread blocking_sender ([dealer_core, &blocking_rc] () {
        zlink::msg_t msg;
        TEST_ASSERT_EQUAL_INT (0, msg.init_size (32));
        memset (msg.data (), 0x88, 32);
        const int rc = dealer_core->send_complete_record (&msg, 0);
        blocking_rc.store (rc, std::memory_order_release);
        TEST_ASSERT_EQUAL_INT (0, msg.close ());
    });
    std::thread dontwait_sender ([dealer_core, &dontwait_rc, &dontwait_err] () {
        zlink::msg_t msg;
        TEST_ASSERT_EQUAL_INT (0, msg.init_size (32));
        memset (msg.data (), 0x99, 32);
        const int rc = dealer_core->send_complete_record (&msg, ZLINK_DONTWAIT);
        dontwait_err.store (errno, std::memory_order_release);
        dontwait_rc.store (rc, std::memory_order_release);
        TEST_ASSERT_EQUAL_INT (0, msg.close ());
    });

    const auto deadline = std::chrono::steady_clock::now () + std::chrono::seconds (5);
    while (dealer_core->test_send_fc_enqueued_count () < 2) {
        TEST_ASSERT_TRUE_MESSAGE (std::chrono::steady_clock::now () < deadline,
                                  "backpressure senders did not enqueue");
        std::this_thread::yield ();
    }

    // Drain FC via a fresh DONTWAIT send after unlocking.
    dealer_core->test_unlock_public_api_sync ();
    {
        zlink::msg_t probe;
        TEST_ASSERT_EQUAL_INT (0, probe.init_size (32));
        memset (probe.data (), 0xaa, 32);
        const int rc = dealer_core->send_complete_record (&probe, ZLINK_DONTWAIT);
        if (rc != 0)
            TEST_ASSERT_EQUAL_INT (EAGAIN, errno);
        TEST_ASSERT_EQUAL_INT (0, probe.close ());
    }

    // DONTWAIT sender must complete with EAGAIN even before receiver drains!
    dontwait_sender.join ();
    TEST_ASSERT_EQUAL_INT (-1, dontwait_rc.load (std::memory_order_acquire));
    TEST_ASSERT_EQUAL_INT (EAGAIN, dontwait_err.load (std::memory_order_acquire));

    // Now drain receiver so the blocking sender (which fell back) completes.
    int received = 0;
    while (blocking_rc.load (std::memory_order_acquire) == -99 || received < filled + 1) {
        const zlink_routing_id_t *src_rid = NULL;
        uint64_t req_seq = 0;
        zlink_msg_t parts[2];
        size_t part_count = 0;
        const zlink_recv_result_t rrc = zlink_router_recv (router, &src_rid, &req_seq, parts, 2,
                                                           &part_count, ZLINK_RECV_FLAGS_DONTWAIT);
        if (rrc == ZLINK_RECV_OK) {
            zlink_multipart_close (parts, part_count);
            ++received;
        } else {
            if (blocking_rc.load (std::memory_order_acquire) != -99 && received >= filled + 1)
                break;
            std::this_thread::sleep_for (std::chrono::milliseconds (1));
        }
    }

    blocking_sender.join ();
    TEST_ASSERT_EQUAL_INT (0, blocking_rc.load (std::memory_order_acquire));

    test_context_socket_close_zero_linger (dealer);
    test_context_socket_close_zero_linger (router);
}

// Test 5: An FC waiter holding complete-record admission must block a
// concurrent multipart start with EINVAL, and an active suspended multipart
// must reject FC/single sends with EINVAL without breaking part 2.
struct socket_lifecycle_probe_t : zlink::socket_base_t
{
    static zlink::socket_lifecycle_coordinator_t &coordinator (zlink::socket_base_t *s_)
    {
        using fn_t = zlink::socket_lifecycle_coordinator_t &(zlink::socket_base_t::*) ();
        const fn_t fn = &socket_lifecycle_probe_t::lifecycle_coordinator;
        return (s_->*fn) ();
    }
};

void test_fc_waiter_blocks_interleaved_multipart ()
{
    void *router = test_context_socket (ZLINK_SOCKET_ROUTER);
    void *dealer = test_context_socket (ZLINK_SOCKET_DEALER);
    configure_socket (router, 64u * 1024u * 1024u);
    configure_socket (dealer, 64u * 1024u * 1024u);

    zlink_routing_id_t dealer_rid;
    wait_ready_pair_dealer_router (dealer, router, "inproc://fc-mp-block", &dealer_rid);

    zlink::socket_base_t *const dealer_core = as_socket_handle (dealer).socket;
    TEST_ASSERT_NOT_NULL (dealer_core);

    std::atomic<int> waiter_rc (-99);
    std::atomic<int> waiter_err (0);

    // 1. Hold sync so thread B enters submit_via_send_fc() and parks.
    dealer_core->test_lock_public_api_sync ();
    std::thread waiter ([dealer_core, &waiter_rc, &waiter_err] () {
        zlink::msg_t msg;
        TEST_ASSERT_EQUAL_INT (0, msg.init_size (sizeof (payload_t)));
        payload_t p;
        p.tid = 1;
        p.seq = 42;
        p.checksum = compute_checksum (p.tid, p.seq);
        memcpy (msg.data (), &p, sizeof (p));
        const int rc = dealer_core->send_complete_record (&msg, ZLINK_DONTWAIT);
        waiter_err.store (rc == 0 ? 0 : errno, std::memory_order_release);
        waiter_rc.store (rc, std::memory_order_release);
        TEST_ASSERT_EQUAL_INT (0, msg.close ());
    });

    const auto deadline = std::chrono::steady_clock::now () + std::chrono::seconds (5);
    while (dealer_core->test_send_fc_enqueued_count () < 1) {
        TEST_ASSERT_TRUE_MESSAGE (std::chrono::steady_clock::now () < deadline,
                                  "waiter did not enqueue into FC queue");
        std::this_thread::yield ();
    }

    // 2. While B is parked in FC, starting a multipart sequence must fail with
    // EINVAL. Use needs_sync_=false so the RED case (buggy admission) fails the
    // assertion deterministically instead of self-deadlocking on sync_bit.
    {
        errno = 0;
        zlink::socket_public_send_scope_t blocked_mp (
          socket_lifecycle_probe_t::coordinator (dealer_core), false,
          zlink::socket_send_admission_multipart);
        const bool mp_acquired = blocked_mp.acquired ();
        const int mp_err = errno;
        if (mp_acquired) {
            dealer_core->test_unlock_public_api_sync ();
        }
        TEST_ASSERT_FALSE_MESSAGE (mp_acquired,
                                   "multipart start must be rejected while FC waiter is queued");
        TEST_ASSERT_EQUAL_INT (EINVAL, mp_err);
    }

    // 3. Releasing sync allows waiter B to complete without message loss.
    dealer_core->test_unlock_public_api_sync ();
    waiter.join ();
    TEST_ASSERT_EQUAL_INT (0, waiter_rc.load (std::memory_order_acquire));
    TEST_ASSERT_EQUAL_INT (0, waiter_err.load (std::memory_order_acquire));

    {
        const zlink_routing_id_t *src_rid = NULL;
        uint64_t req_seq = 0;
        zlink_msg_t parts[2];
        size_t part_count = 0;
        TEST_ASSERT_EQUAL_INT (ZLINK_RECV_OK,
                               zlink_router_recv (router, &src_rid, &req_seq, parts, 2, &part_count,
                                                  ZLINK_RECV_FLAGS_NONE));
        TEST_ASSERT_EQUAL_UINT64 (1, part_count);
        TEST_ASSERT_EQUAL_UINT64 (sizeof (payload_t), zlink_msg_size (&parts[0]));
        payload_t p;
        memcpy (&p, zlink_msg_data (&parts[0]), sizeof (p));
        TEST_ASSERT_EQUAL_UINT32 (1, p.tid);
        TEST_ASSERT_EQUAL_UINT32 (42, p.seq);
        TEST_ASSERT_EQUAL_UINT32 (compute_checksum (1, 42), p.checksum);
        zlink_multipart_close (parts, part_count);
    }

    // 4. Conversely, when a multipart sequence is active and suspended,
    // try_lock_public_api_sync() and send_complete_record() must be rejected
    // immediately with EINVAL without disturbing part 2.
    {
        std::optional<zlink::socket_public_send_scope_t> mp_scope;
        TEST_ASSERT_TRUE (dealer_core->begin_public_send_scope (&mp_scope));
        TEST_ASSERT_TRUE (mp_scope && mp_scope->acquired ());

        zlink::msg_t part1;
        TEST_ASSERT_EQUAL_INT (0, part1.init_size (sizeof (payload_t)));
        payload_t p1;
        p1.tid = 2;
        p1.seq = 1;
        p1.checksum = compute_checksum (p1.tid, p1.seq);
        memcpy (part1.data (), &p1, sizeof (p1));
        TEST_ASSERT_EQUAL_INT (0, dealer_core->send_scoped (&part1, ZLINK_SNDMORE, *mp_scope));
        TEST_ASSERT_EQUAL_INT (0, part1.close ());

        mp_scope->suspend_multipart_call ();

        TEST_ASSERT_FALSE_MESSAGE (
          socket_lifecycle_probe_t::coordinator (dealer_core).try_lock_public_api_sync (),
          "try_lock_public_api_sync must reject while multipart is active");

        zlink::msg_t single;
        TEST_ASSERT_EQUAL_INT (0, single.init_size (sizeof (payload_t)));
        memset (single.data (), 0x33, sizeof (payload_t));
        errno = 0;
        const int single_rc = dealer_core->send_complete_record (&single, ZLINK_DONTWAIT);
        const int single_err = errno;
        TEST_ASSERT_EQUAL_INT (-1, single_rc);
        TEST_ASSERT_EQUAL_INT (EINVAL, single_err);
        TEST_ASSERT_EQUAL_INT (0, single.close ());

        TEST_ASSERT_TRUE (mp_scope->resume_multipart_call ());

        zlink::msg_t part2;
        TEST_ASSERT_EQUAL_INT (0, part2.init_size (sizeof (payload_t)));
        payload_t p2;
        p2.tid = 2;
        p2.seq = 2;
        p2.checksum = compute_checksum (p2.tid, p2.seq);
        memcpy (part2.data (), &p2, sizeof (p2));
        TEST_ASSERT_EQUAL_INT (0, dealer_core->send_scoped (&part2, 0, *mp_scope));
        TEST_ASSERT_EQUAL_INT (0, part2.close ());
    }

    {
        const zlink_routing_id_t *src_rid = NULL;
        uint64_t req_seq = 0;
        zlink_msg_t parts[2];
        size_t part_count = 0;
        TEST_ASSERT_EQUAL_INT (ZLINK_RECV_OK,
                               zlink_router_recv (router, &src_rid, &req_seq, parts, 2, &part_count,
                                                  ZLINK_RECV_FLAGS_NONE));
        TEST_ASSERT_EQUAL_UINT64 (2, part_count);
        payload_t r1, r2;
        memcpy (&r1, zlink_msg_data (&parts[0]), sizeof (r1));
        memcpy (&r2, zlink_msg_data (&parts[1]), sizeof (r2));
        TEST_ASSERT_EQUAL_UINT32 (2, r1.tid);
        TEST_ASSERT_EQUAL_UINT32 (1, r1.seq);
        TEST_ASSERT_EQUAL_UINT32 (compute_checksum (2, 1), r1.checksum);
        TEST_ASSERT_EQUAL_UINT32 (2, r2.tid);
        TEST_ASSERT_EQUAL_UINT32 (2, r2.seq);
        TEST_ASSERT_EQUAL_UINT32 (compute_checksum (2, 2), r2.checksum);
        zlink_multipart_close (parts, part_count);
    }

    test_context_socket_close_zero_linger (dealer);
    test_context_socket_close_zero_linger (router);
}
}

int main ()
{
    setup_test_environment ();
    UNITY_BEGIN ();
    RUN_TEST (test_dealer_to_router_concurrent_integrity);
    RUN_TEST (test_router_to_dealer_concurrent_integrity);
    RUN_TEST (test_contention_batches_combined);
    RUN_TEST (test_concurrent_send_close_lifetime_safety);
    RUN_TEST (test_hwm_backpressure_and_blocking_fallback);
    RUN_TEST (test_fc_waiter_blocks_interleaved_multipart);
    return UNITY_END ();
}
