/* SPDX-License-Identifier: MPL-2.0 */

// Safety-net tests for send/recv/multipart-lease vs close concurrency (4.6b).
// These tests establish the behavioral and memory-safety baseline on the
// current handle-pin + lifecycle-word implementation before folding handle
// pinning into the lifecycle word.

#include "testutil.hpp"
#include "testutil_unity.hpp"

#include "api/socket/socket_api_internal.hpp"
#include "core/msg.hpp"
#include "sockets/common/socket_base.hpp"
#include "sockets/common/socket_public_handle.hpp"

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstring>
#include <mutex>
#include <optional>
#include <thread>
#include <vector>

void setUp () {}
void tearDown () {}

namespace
{
// Test points in socket_lifecycle_runtime.cpp (compiled under ZLINK_BUILD_TESTS).
const int point_after_send_enter = 5;  // Right after enter_public_send CAS
const int point_before_send_leave = 6; // After pipe write, before leave fetch_sub
const int point_after_send_leave = 7;  // Right after leave_public_send fetch_sub

void init_msg_str (zlink_msg_t *msg_, const char *text_)
{
    const size_t len = strlen (text_);
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, zlink_msg_init_size (msg_, len));
    if (len > 0)
        memcpy (zlink_msg_data (msg_), text_, len);
}

bool msg_equals (zlink_msg_t *msg_, const char *text_)
{
    const size_t len = strlen (text_);
    return zlink_msg_size (msg_) == len
           && (len == 0 || memcmp (zlink_msg_data (msg_), text_, len) == 0);
}

void set_zero_linger_and_timeouts (void *sock_, int snd_ms_, int rcv_ms_)
{
    const int linger = 0;
    TEST_ASSERT_EQUAL_INT (
      ZLINK_CONFIG_OK,
      zlink_set_option (sock_, ZLINK_OPT_LINGER, &linger, sizeof (linger)));
    TEST_ASSERT_EQUAL_INT (
      ZLINK_CONFIG_OK,
      zlink_set_option (sock_, ZLINK_OPT_SNDTIMEO, &snd_ms_, sizeof (snd_ms_)));
    TEST_ASSERT_EQUAL_INT (
      ZLINK_CONFIG_OK,
      zlink_set_option (sock_, ZLINK_OPT_RCVTIMEO, &rcv_ms_, sizeof (rcv_ms_)));
}

struct point_gate_t
{
    std::mutex mutex;
    std::condition_variable cv;
    std::thread::id target_thread;
    int target_point = 0;
    bool armed = false;
    bool parked = false;
    bool released = false;
};

void point_hook_cb (int id_, void *userdata_)
{
    point_gate_t *const gate = static_cast<point_gate_t *> (userdata_);
    if (!gate || id_ != gate->target_point)
        return;
    std::unique_lock<std::mutex> lock (gate->mutex);
    if (!gate->armed || std::this_thread::get_id () != gate->target_thread)
        return;
    gate->armed = false;
    gate->parked = true;
    gate->cv.notify_all ();
    gate->cv.wait (lock, [gate] () { return gate->released; });
}

void wait_until_parked (point_gate_t &gate_)
{
    std::unique_lock<std::mutex> lock (gate_.mutex);
    const bool ok = gate_.cv.wait_for (lock, std::chrono::seconds (5),
                                       [&gate_] () { return gate_.parked; });
    TEST_ASSERT_TRUE_MESSAGE (ok, "worker did not reach send test point");
}

void release_gate (point_gate_t &gate_)
{
    {
        std::lock_guard<std::mutex> lock (gate_.mutex);
        gate_.released = true;
    }
    gate_.cv.notify_all ();
}

enum send_kind_t
{
    send_kind_dealer,
    send_kind_pair,
    send_kind_router
};

void run_three_point_close_injection (send_kind_t kind_, int point_id_)
{
    void *ctx = zlink_ctx_new ();
    TEST_ASSERT_NOT_NULL (ctx);

    void *sender = NULL;
    void *peer = NULL;
    if (kind_ == send_kind_dealer) {
        sender = zlink_socket (ctx, ZLINK_SOCKET_DEALER);
        peer = zlink_socket (ctx, ZLINK_SOCKET_DEALER);
    } else if (kind_ == send_kind_pair) {
        sender = zlink_socket (ctx, ZLINK_SOCKET_PAIR);
        peer = zlink_socket (ctx, ZLINK_SOCKET_PAIR);
    } else {
        sender = zlink_socket (ctx, ZLINK_SOCKET_ROUTER);
        peer = zlink_socket (ctx, ZLINK_SOCKET_DEALER);
    }
    TEST_ASSERT_NOT_NULL (sender);
    TEST_ASSERT_NOT_NULL (peer);
    set_zero_linger_and_timeouts (sender, 2000, 2000);
    set_zero_linger_and_timeouts (peer, 2000, 2000);

    char endpoint[64];
    snprintf (endpoint, sizeof (endpoint), "inproc://close_pt_%d_%d",
              static_cast<int> (kind_), point_id_);
    TEST_ASSERT_EQUAL_INT (ZLINK_BIND_OK, zlink_bind (peer, endpoint));
    TEST_ASSERT_EQUAL_INT (ZLINK_CONNECT_OK, zlink_connect (sender, endpoint));

    zlink_routing_id_t peer_rid;
    memset (&peer_rid, 0, sizeof (peer_rid));
    if (kind_ == send_kind_router) {
        // Adopt the DEALER peer route on ROUTER before arming the hook.
        zlink_msg_t hello;
        init_msg_str (&hello, "hi");
        TEST_ASSERT_EQUAL_INT (
          ZLINK_SUBMIT_OK,
          zlink_send (peer, &hello, 1, ZLINK_SEND_FLAGS_NONE, NULL, NULL));
        const zlink_routing_id_t *src = NULL;
        zlink_reply_token_t tok = 0;
        zlink_msg_t rparts[2];
        size_t rcount = 0;
        TEST_ASSERT_EQUAL_INT (
          ZLINK_RECV_OK,
          zlink_router_recv (sender, &src, &tok, rparts, 2, &rcount,
                             ZLINK_RECV_FLAGS_NONE));
        TEST_ASSERT_NOT_NULL (src);
        peer_rid = *src;
        zlink_multipart_close (rparts, rcount);
    } else {
        // Warm up connection so pipe is ready.
        zlink_msg_t warm;
        init_msg_str (&warm, "warm");
        TEST_ASSERT_EQUAL_INT (
          ZLINK_SUBMIT_OK,
          zlink_send (sender, &warm, 1, ZLINK_SEND_FLAGS_NONE, NULL, NULL));
        zlink_msg_t rparts[2];
        size_t rcount = 0;
        TEST_ASSERT_EQUAL_INT (
          ZLINK_RECV_OK,
          zlink_recv (peer, NULL, rparts, 2, &rcount, ZLINK_RECV_FLAGS_NONE));
        zlink_multipart_close (rparts, rcount);
    }

    point_gate_t gate;
    gate.target_point = point_id_;
    zlink::socket_public_handle_t::set_test_point_hook (point_hook_cb, &gate);

    std::atomic<zlink_submit_result_t> send_result (ZLINK_SUBMIT_INTERNAL_ERROR);
    std::thread worker ([&] () {
        {
            std::lock_guard<std::mutex> lock (gate.mutex);
            gate.target_thread = std::this_thread::get_id ();
            gate.armed = true;
        }
        zlink_msg_t msg;
        init_msg_str (&msg, "payload");
        const zlink_submit_result_t rc =
          kind_ == send_kind_router
            ? zlink_send_rid (sender, &peer_rid, &msg, 1,
                              ZLINK_SEND_FLAGS_NONE, NULL, NULL)
            : zlink_send (sender, &msg, 1, ZLINK_SEND_FLAGS_NONE, NULL, NULL);
        send_result.store (rc, std::memory_order_release);
    });

    wait_until_parked (gate);

    errno = 0;
    const zlink_close_result_t close_rc = zlink_close (sender);
    const int close_err = zlink_errno ();

    if (point_id_ == point_after_send_enter
        || point_id_ == point_before_send_leave) {
        // Worker still holds an in-flight lifecycle admission: close must fail
        // with BUSY and leave the socket open.
        TEST_ASSERT_EQUAL_INT (ZLINK_CLOSE_BUSY, close_rc);
        TEST_ASSERT_EQUAL_INT (EBUSY, close_err);
    } else {
        // Point 7: send has already left lifecycle scope (inflight == 0), while
        // the worker still holds its handle pin. Close succeeds immediately and
        // subsequent sends must see TERMINATED/ESHUTDOWN.
        TEST_ASSERT_EQUAL_INT (ZLINK_CLOSE_OK, close_rc);

        zlink_msg_t late;
        init_msg_str (&late, "late");
        errno = 0;
        const zlink_submit_result_t late_rc =
          kind_ == send_kind_router
            ? zlink_send_rid (sender, &peer_rid, &late, 1,
                              ZLINK_SEND_FLAGS_DONTWAIT, NULL, NULL)
            : zlink_send (sender, &late, 1, ZLINK_SEND_FLAGS_DONTWAIT, NULL,
                          NULL);
        TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_TERMINATED, late_rc);
        TEST_ASSERT_EQUAL_INT (ESHUTDOWN, zlink_errno ());
        (void) zlink_msg_close (&late);
    }

    release_gate (gate);
    worker.join ();
    zlink::socket_public_handle_t::set_test_point_hook (NULL, NULL);

    TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_OK,
                           send_result.load (std::memory_order_acquire));

    // Peer must observe the payload written by the worker.
    zlink_msg_t rparts[2];
    size_t rcount = 0;
    TEST_ASSERT_EQUAL_INT (
      ZLINK_RECV_OK,
      zlink_recv (peer, NULL, rparts, 2, &rcount, ZLINK_RECV_FLAGS_NONE));
    TEST_ASSERT_EQUAL_UINT (1, rcount);
    TEST_ASSERT_TRUE (msg_equals (&rparts[0], "payload"));
    zlink_multipart_close (rparts, rcount);

    if (point_id_ != point_after_send_leave)
        TEST_ASSERT_EQUAL_INT (ZLINK_CLOSE_OK, zlink_close (sender));
    TEST_ASSERT_EQUAL_INT (ZLINK_CLOSE_OK, zlink_close (peer));
    TEST_ASSERT_EQUAL_INT (ZLINK_CLOSE_OK, zlink_ctx_term (ctx));
}

void test_point_hook_close_three_moments_dealer ()
{
    run_three_point_close_injection (send_kind_dealer, point_after_send_enter);
    run_three_point_close_injection (send_kind_dealer, point_before_send_leave);
    run_three_point_close_injection (send_kind_dealer, point_after_send_leave);
}

void test_point_hook_close_three_moments_pair ()
{
    run_three_point_close_injection (send_kind_pair, point_after_send_enter);
    run_three_point_close_injection (send_kind_pair, point_before_send_leave);
    run_three_point_close_injection (send_kind_pair, point_after_send_leave);
}

void test_point_hook_close_three_moments_router ()
{
    run_three_point_close_injection (send_kind_router, point_after_send_enter);
    run_three_point_close_injection (send_kind_router, point_before_send_leave);
    run_three_point_close_injection (send_kind_router, point_after_send_leave);
}

bool is_allowed_concurrent_send_result (zlink_submit_result_t rc_, int err_)
{
    if (rc_ == ZLINK_SUBMIT_OK)
        return true;
    if (rc_ == ZLINK_SUBMIT_BACKPRESSURED && err_ == EAGAIN)
        return true;
    if (rc_ == ZLINK_SUBMIT_TERMINATED
        && (err_ == ESHUTDOWN || err_ == ETERM))
        return true;
    if (rc_ == ZLINK_SUBMIT_INVALID_STATE && err_ == EBUSY)
        return true;
    return false;
}

void run_multithreaded_send_close_loop (send_kind_t kind_)
{
    const int rounds = 12;
    const int sender_threads = 3;

    for (int round = 0; round != rounds; ++round) {
        void *ctx = zlink_ctx_new ();
        TEST_ASSERT_NOT_NULL (ctx);

        void *sender = NULL;
        void *peer = NULL;
        if (kind_ == send_kind_dealer) {
            sender = zlink_socket (ctx, ZLINK_SOCKET_DEALER);
            peer = zlink_socket (ctx, ZLINK_SOCKET_DEALER);
        } else if (kind_ == send_kind_pair) {
            sender = zlink_socket (ctx, ZLINK_SOCKET_PAIR);
            peer = zlink_socket (ctx, ZLINK_SOCKET_PAIR);
        } else {
            sender = zlink_socket (ctx, ZLINK_SOCKET_ROUTER);
            peer = zlink_socket (ctx, ZLINK_SOCKET_DEALER);
        }
        TEST_ASSERT_NOT_NULL (sender);
        TEST_ASSERT_NOT_NULL (peer);
        set_zero_linger_and_timeouts (sender, 10, 50);
        set_zero_linger_and_timeouts (peer, 10, 50);

        char endpoint[64];
        snprintf (endpoint, sizeof (endpoint), "inproc://mt_close_%d_%d",
                  static_cast<int> (kind_), round);
        TEST_ASSERT_EQUAL_INT (ZLINK_BIND_OK, zlink_bind (peer, endpoint));
        TEST_ASSERT_EQUAL_INT (ZLINK_CONNECT_OK,
                               zlink_connect (sender, endpoint));

        zlink_routing_id_t peer_rid;
        memset (&peer_rid, 0, sizeof (peer_rid));
        if (kind_ == send_kind_router) {
            zlink_msg_t hello;
            init_msg_str (&hello, "hi");
            TEST_ASSERT_EQUAL_INT (
              ZLINK_SUBMIT_OK,
              zlink_send (peer, &hello, 1, ZLINK_SEND_FLAGS_NONE, NULL, NULL));
            const zlink_routing_id_t *src = NULL;
            zlink_reply_token_t tok = 0;
            zlink_msg_t rparts[2];
            size_t rcount = 0;
            TEST_ASSERT_EQUAL_INT (
              ZLINK_RECV_OK,
              zlink_router_recv (sender, &src, &tok, rparts, 2, &rcount,
                                 ZLINK_RECV_FLAGS_NONE));
            peer_rid = *src;
            zlink_multipart_close (rparts, rcount);
        }

        std::atomic<int> started (0);
        std::atomic<bool> stop_drain (false);
        std::atomic<bool> bad_result (false);

        std::thread drainer ([peer, &stop_drain] () {
            while (!stop_drain.load (std::memory_order_acquire)) {
                zlink_msg_t rparts[4];
                size_t rcount = 0;
                const zlink_recv_result_t rc = zlink_recv (
                  peer, NULL, rparts, 4, &rcount, ZLINK_RECV_FLAGS_DONTWAIT);
                if (rc == ZLINK_RECV_OK)
                    zlink_multipart_close (rparts, rcount);
                else
                    std::this_thread::yield ();
            }
        });

        std::vector<std::thread> senders;
        senders.reserve (sender_threads);
        for (int t = 0; t != sender_threads; ++t) {
            senders.emplace_back ([&, t] () {
                started.fetch_add (1, std::memory_order_acq_rel);
                for (int i = 0; i != 300; ++i) {
                    const bool two_part = ((i + t) & 1) != 0;
                    const zlink_send_flags_t flags =
                      ((i & 3) == 0) ? ZLINK_SEND_FLAGS_NONE
                                     : ZLINK_SEND_FLAGS_DONTWAIT;
                    zlink_msg_t parts[2];
                    init_msg_str (&parts[0], "a");
                    if (two_part)
                        init_msg_str (&parts[1], "b");
                    errno = 0;
                    const zlink_submit_result_t rc =
                      kind_ == send_kind_router
                        ? zlink_send_rid (sender, &peer_rid, parts,
                                          two_part ? 2 : 1, flags, NULL, NULL)
                        : zlink_send (sender, parts, two_part ? 2 : 1, flags,
                                      NULL, NULL);
                    const int err = zlink_errno ();
                    (void) zlink_msg_close (&parts[0]);
                    if (two_part)
                        (void) zlink_msg_close (&parts[1]);
                    if (!is_allowed_concurrent_send_result (rc, err)) {
                        bad_result.store (true, std::memory_order_release);
                        break;
                    }
                    if (rc == ZLINK_SUBMIT_TERMINATED)
                        break;
                    if ((i & 7) == 7)
                        std::this_thread::yield ();
                }
            });
        }

        while (started.load (std::memory_order_acquire) < sender_threads)
            std::this_thread::yield ();
        std::this_thread::sleep_for (std::chrono::milliseconds (1));

        // Close must report only OK or BUSY and eventually succeed cleanly.
        bool closed = false;
        for (int attempt = 0; attempt != 10000 && !closed; ++attempt) {
            errno = 0;
            const zlink_close_result_t rc = zlink_close (sender);
            const int err = zlink_errno ();
            if (rc == ZLINK_CLOSE_OK) {
                closed = true;
            } else {
                TEST_ASSERT_EQUAL_INT (ZLINK_CLOSE_BUSY, rc);
                TEST_ASSERT_EQUAL_INT (EBUSY, err);
                std::this_thread::yield ();
            }
        }
        TEST_ASSERT_TRUE (closed);

        for (size_t t = 0; t != senders.size (); ++t)
            senders[t].join ();
        stop_drain.store (true, std::memory_order_release);
        drainer.join ();

        TEST_ASSERT_FALSE (bad_result.load (std::memory_order_acquire));
        TEST_ASSERT_EQUAL_INT (ZLINK_CLOSE_OK, zlink_close (peer));
        TEST_ASSERT_EQUAL_INT (ZLINK_CLOSE_OK, zlink_ctx_term (ctx));
    }
}

void test_multithreaded_send_and_close_dealer ()
{
    run_multithreaded_send_close_loop (send_kind_dealer);
}

void test_multithreaded_send_and_close_pair ()
{
    run_multithreaded_send_close_loop (send_kind_pair);
}

void test_multithreaded_send_and_close_router ()
{
    run_multithreaded_send_close_loop (send_kind_router);
}

// Close while a blocking recv is parked: close succeeds without waiting for
// RCVTIMEO, the parked recv wakes promptly with INVALID_STATE/ESHUTDOWN, and
// final socket destruction waits for the recv handle pin (ASan UAF == 0).
void test_close_while_blocking_recv_parked ()
{
    for (int mode = 0; mode != 2; ++mode) {
        const bool use_router = mode == 1;
        void *ctx = zlink_ctx_new ();
        TEST_ASSERT_NOT_NULL (ctx);
        void *receiver = zlink_socket (
          ctx, use_router ? ZLINK_SOCKET_ROUTER : ZLINK_SOCKET_DEALER);
        void *peer = zlink_socket (ctx, ZLINK_SOCKET_DEALER);
        TEST_ASSERT_NOT_NULL (receiver);
        TEST_ASSERT_NOT_NULL (peer);

        set_zero_linger_and_timeouts (receiver, 2000, 5000);
        set_zero_linger_and_timeouts (peer, 2000, 2000);

        char endpoint[64];
        snprintf (endpoint, sizeof (endpoint), "inproc://parked_recv_close_%d",
                  mode);
        TEST_ASSERT_EQUAL_INT (ZLINK_BIND_OK, zlink_bind (receiver, endpoint));
        TEST_ASSERT_EQUAL_INT (ZLINK_CONNECT_OK, zlink_connect (peer, endpoint));

        std::atomic<bool> recv_started (false);
        zlink_recv_result_t recv_rc = ZLINK_RECV_OK;
        int recv_err = 0;

        const auto t0 = std::chrono::steady_clock::now ();
        std::thread recv_thread ([&] () {
            recv_started.store (true, std::memory_order_release);
            zlink_msg_t parts[2];
            size_t count = 0;
            errno = 0;
            if (use_router) {
                const zlink_routing_id_t *src = NULL;
                zlink_reply_token_t tok = 0;
                recv_rc = zlink_router_recv (receiver, &src, &tok, parts, 2,
                                             &count, ZLINK_RECV_FLAGS_NONE);
            } else {
                recv_rc = zlink_recv (receiver, NULL, parts, 2, &count,
                                      ZLINK_RECV_FLAGS_NONE);
            }
            recv_err = zlink_errno ();
            if (recv_rc == ZLINK_RECV_OK)
                zlink_multipart_close (parts, count);
        });

        while (!recv_started.load (std::memory_order_acquire))
            std::this_thread::yield ();
        // Give the receiver time to park inside blocking wait (releasing inflight).
        std::this_thread::sleep_for (std::chrono::milliseconds (25));

        zlink_close_result_t close_rc = ZLINK_CLOSE_BUSY;
        for (int i = 0; i != 500 && close_rc == ZLINK_CLOSE_BUSY; ++i) {
            close_rc = zlink_close (receiver);
            if (close_rc == ZLINK_CLOSE_BUSY)
                std::this_thread::sleep_for (std::chrono::milliseconds (1));
        }
        TEST_ASSERT_EQUAL_INT (ZLINK_CLOSE_OK, close_rc);

        recv_thread.join ();
        const auto elapsed_ms =
          std::chrono::duration_cast<std::chrono::milliseconds> (
            std::chrono::steady_clock::now () - t0)
            .count ();

        // Must wake up promptly rather than waiting out the 5000ms RCVTIMEO.
        TEST_ASSERT_TRUE (elapsed_ms < 2000);
        TEST_ASSERT_EQUAL_INT (ZLINK_RECV_INVALID_STATE, recv_rc);
        TEST_ASSERT_EQUAL_INT (ESHUTDOWN, recv_err);

        TEST_ASSERT_EQUAL_INT (ZLINK_CLOSE_OK, zlink_close (peer));
        TEST_ASSERT_EQUAL_INT (ZLINK_CLOSE_OK, zlink_ctx_term (ctx));
    }
}

// Close during a suspended incremental multipart lease (bit 61 on PUB/XPUB):
// close succeeds while the lease is suspended, the partial record is rolled
// back and never delivered to SUB, resuming the lease fails with ESHUTDOWN,
// and subsequent publishes fail with TERMINATED/ESHUTDOWN.
void run_close_during_multipart_lease (zlink_socket_type_t pub_type_)
{
    void *ctx = zlink_ctx_new ();
    TEST_ASSERT_NOT_NULL (ctx);
    void *pub = zlink_socket (ctx, pub_type_);
    void *sub = zlink_socket (ctx, ZLINK_SOCKET_SUB);
    TEST_ASSERT_NOT_NULL (pub);
    TEST_ASSERT_NOT_NULL (sub);
    set_zero_linger_and_timeouts (pub, 2000, 2000);
    set_zero_linger_and_timeouts (sub, 2000, 200);

    char endpoint[64];
    snprintf (endpoint, sizeof (endpoint), "inproc://mp_lease_close_%d",
              static_cast<int> (pub_type_));
    TEST_ASSERT_EQUAL_INT (ZLINK_BIND_OK, zlink_bind (pub, endpoint));
    TEST_ASSERT_EQUAL_INT (ZLINK_CONNECT_OK, zlink_connect (sub, endpoint));
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK,
                           zlink_set_subscription (sub, "topic"));

    // Confirm subscription is active before opening the multipart lease.
    bool sub_ready = false;
    for (int i = 0; i != 100 && !sub_ready; ++i) {
        zlink_msg_t probe;
        init_msg_str (&probe, "ready");
        TEST_ASSERT_EQUAL_INT (
          ZLINK_SUBMIT_OK,
          zlink_publish (pub, "topic", &probe, 1, ZLINK_SEND_FLAGS_DONTWAIT));
        char topic_buf[32];
        size_t topic_len = 0;
        zlink_msg_t rparts[2];
        size_t rcount = 0;
        if (zlink_subscribe (sub, NULL, topic_buf, sizeof (topic_buf),
                             &topic_len, rparts, 2, &rcount,
                             ZLINK_RECV_FLAGS_DONTWAIT)
            == ZLINK_RECV_OK) {
            zlink_multipart_close (rparts, rcount);
            sub_ready = true;
        } else {
            msleep (5);
        }
    }
    TEST_ASSERT_TRUE (sub_ready);

    // Hold a suspended incremental multipart lease across zlink_close().
    {
        socket_handle_t handle = as_socket_handle (pub);
        TEST_ASSERT_NOT_NULL (handle.socket);

        std::optional<zlink::socket_public_send_scope_t> lease;
        TEST_ASSERT_TRUE (handle.socket->begin_public_send_scope (&lease));
        TEST_ASSERT_TRUE (lease.has_value ());

        zlink::msg_t topic_frame;
        TEST_ASSERT_EQUAL_INT (0, topic_frame.init_size (5));
        memcpy (topic_frame.data (), "topic", 5);
        TEST_ASSERT_EQUAL_INT (
          0, handle.socket->send_scoped (&topic_frame,
                                         ZLINK_SNDMORE | ZLINK_DONTWAIT,
                                         *lease));
        TEST_ASSERT_EQUAL_INT (0, topic_frame.close ());

        lease->suspend_multipart_call ();

        // While the multipart lease is active, a complete-record publish must
        // be rejected with INVALID_ARGUMENT / EINVAL.
        zlink_msg_t conflicting;
        init_msg_str (&conflicting, "conflict");
        errno = 0;
        TEST_ASSERT_EQUAL_INT (
          ZLINK_SUBMIT_INVALID_ARGUMENT,
          zlink_publish (pub, "topic", &conflicting, 1,
                         ZLINK_SEND_FLAGS_DONTWAIT));
        TEST_ASSERT_EQUAL_INT (EINVAL, zlink_errno ());
        (void) zlink_msg_close (&conflicting);

        // Close succeeds while the multipart lease is suspended (inflight == 0).
        TEST_ASSERT_EQUAL_INT (ZLINK_CLOSE_OK, zlink_close (pub));

        // Resuming the lease after close must report ESHUTDOWN.
        errno = 0;
        TEST_ASSERT_FALSE (lease->resume_multipart_call ());
        TEST_ASSERT_EQUAL_INT (ESHUTDOWN, errno);

        // Close has already handed pipe teardown (including partial-record
        // rollback in pipe_t::terminate) to the reaper. Dropping the lease
        // releases the multipart marker atomically without racing the reaper.
        lease.reset ();
    }

    // Subsequent publish on the closed socket must fail with TERMINATED/ESHUTDOWN.
    zlink_msg_t after;
    init_msg_str (&after, "after");
    errno = 0;
    TEST_ASSERT_EQUAL_INT (
      ZLINK_SUBMIT_TERMINATED,
      zlink_publish (pub, "topic", &after, 1, ZLINK_SEND_FLAGS_DONTWAIT));
    TEST_ASSERT_EQUAL_INT (ESHUTDOWN, zlink_errno ());
    (void) zlink_msg_close (&after);

    // SUB must observe NO partial record.
    char topic_buf[32];
    size_t topic_len = 0;
    zlink_msg_t rparts[2];
    size_t rcount = 0;
    TEST_ASSERT_EQUAL_INT (
      ZLINK_RECV_NO_DATA,
      zlink_subscribe (sub, NULL, topic_buf, sizeof (topic_buf), &topic_len,
                       rparts, 2, &rcount, ZLINK_RECV_FLAGS_DONTWAIT));

    TEST_ASSERT_EQUAL_INT (ZLINK_CLOSE_OK, zlink_close (sub));
    TEST_ASSERT_EQUAL_INT (ZLINK_CLOSE_OK, zlink_ctx_term (ctx));
}

void test_close_during_multipart_lease_pub_and_xpub ()
{
    run_close_during_multipart_lease (ZLINK_SOCKET_PUB);
    run_close_during_multipart_lease (ZLINK_SOCKET_XPUB);
}
} // namespace

int main ()
{
    setup_test_environment ();

    UNITY_BEGIN ();
    RUN_TEST (test_point_hook_close_three_moments_dealer);
    RUN_TEST (test_point_hook_close_three_moments_pair);
    RUN_TEST (test_point_hook_close_three_moments_router);
    RUN_TEST (test_multithreaded_send_and_close_dealer);
    RUN_TEST (test_multithreaded_send_and_close_pair);
    RUN_TEST (test_multithreaded_send_and_close_router);
    RUN_TEST (test_close_while_blocking_recv_parked);
    RUN_TEST (test_close_during_multipart_lease_pub_and_xpub);
    return UNITY_END ();
}
