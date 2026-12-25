/* SPDX-License-Identifier: MPL-2.0 */

#include "testutil.hpp"
#include "testutil_unity.hpp"

#include <atomic>
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <thread>

SETUP_TEARDOWN_TESTCONTEXT

namespace
{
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

void set_timeout_ms (void *socket_, int ms_)
{
    TEST_ASSERT_EQUAL_INT (
      ZLINK_CONFIG_OK,
      zlink_set_option (socket_, ZLINK_OPT_RCVTIMEO, &ms_, sizeof (ms_)));
    TEST_ASSERT_EQUAL_INT (
      ZLINK_CONFIG_OK,
      zlink_set_option (socket_, ZLINK_OPT_SNDTIMEO, &ms_, sizeof (ms_)));
}

struct first_request_race_state_t
{
    void *dealer;
    void *router;
    std::atomic<bool> stop;
    std::atomic<bool> have_rid;
    std::atomic<int> reply_from_recv;
    std::atomic<int> data_count;
    zlink_routing_id_t rid;
};

void router_race_worker (first_request_race_state_t *state_)
{
    zlink_msg_t parts[4];
    size_t count = 0;
    const zlink_routing_id_t *src = NULL;
    zlink_reply_token_t tok = 0;
    while (!state_->stop.load (std::memory_order_acquire)) {
        if (zlink_router_recv (state_->router, &src, &tok, parts, 4, &count,
                               ZLINK_RECV_FLAGS_NONE)
            == ZLINK_RECV_OK) {
            if (!state_->have_rid.load (std::memory_order_acquire)) {
                state_->rid = *src;
                state_->have_rid.store (true, std::memory_order_release);
            }
            if (tok != 0) {
                zlink_msg_t rep;
                if (zlink_msg_init_size (&rep, 5) == ZLINK_CONFIG_OK) {
                    memcpy (zlink_msg_data (&rep), "REPLY", 5);
                    (void) zlink_reply (state_->router, src, tok, &rep, 1);
                    (void) zlink_msg_close (&rep);
                }
            }
            zlink_multipart_close (parts, count);
        }
        if (state_->have_rid.load (std::memory_order_acquire)) {
            for (int i = 0; i < 8; ++i) {
                zlink_msg_t q;
                if (zlink_msg_init_size (&q, 4) == ZLINK_CONFIG_OK) {
                    memcpy (zlink_msg_data (&q), "DATA", 4);
                    (void) zlink_send_rid (state_->router, &state_->rid, &q, 1,
                                           ZLINK_SEND_FLAGS_NONE, NULL, NULL);
                    (void) zlink_msg_close (&q);
                }
            }
        }
    }
}

void recv_race_worker (first_request_race_state_t *state_)
{
    zlink_msg_t parts[4];
    size_t count = 0;
    while (!state_->stop.load (std::memory_order_acquire)) {
        if (zlink_recv (state_->dealer, NULL, parts, 4, &count,
                        ZLINK_RECV_FLAGS_NONE)
            == ZLINK_RECV_OK) {
            if (count > 0 && msg_equals (&parts[0], "REPLY"))
                state_->reply_from_recv.fetch_add (1,
                                                   std::memory_order_relaxed);
            else
                state_->data_count.fetch_add (1, std::memory_order_relaxed);
            zlink_multipart_close (parts, count);
        }
    }
}

//  Ported from diagnostic racetest.c: one thread calls zlink_recv on an inproc
//  DEALER while another thread admits its first zlink_request and ROUTER
//  streams DATA + REPLY. REPLY must never surface via zlink_recv and must
//  arrive via zlink_completion_recv.
void test_dealer_first_request_race_against_concurrent_recv ()
{
    const int iterations = 200;
    int request_failures = 0;
    int reply_from_recv = 0;

    for (int i = 0; i < iterations; ++i) {
        first_request_race_state_t state;
        state.dealer = test_context_socket (ZLINK_SOCKET_DEALER);
        state.router = test_context_socket (ZLINK_SOCKET_ROUTER);
        state.stop.store (false, std::memory_order_relaxed);
        state.have_rid.store (false, std::memory_order_relaxed);
        state.reply_from_recv.store (0, std::memory_order_relaxed);
        state.data_count.store (0, std::memory_order_relaxed);
        memset (&state.rid, 0, sizeof (state.rid));

        const int linger = 0;
        TEST_ASSERT_EQUAL_INT (
          ZLINK_CONFIG_OK,
          zlink_set_option (state.router, ZLINK_OPT_LINGER, &linger,
                            sizeof (linger)));
        TEST_ASSERT_EQUAL_INT (
          ZLINK_CONFIG_OK,
          zlink_set_option (state.dealer, ZLINK_OPT_LINGER, &linger,
                            sizeof (linger)));
        set_timeout_ms (state.router, 20);
        set_timeout_ms (state.dealer, 20);

        char ep[64];
        snprintf (ep, sizeof (ep), "inproc://first-req-race-%d", i);
        TEST_ASSERT_EQUAL_INT (ZLINK_BIND_OK, zlink_bind (state.router, ep));
        TEST_ASSERT_EQUAL_INT (ZLINK_CONNECT_OK,
                               zlink_connect (state.dealer, ep));

        zlink_msg_t hello;
        init_msg_str (&hello, "hello");
        TEST_ASSERT_EQUAL_INT (
          ZLINK_SUBMIT_OK,
          zlink_send (state.dealer, &hello, 1, ZLINK_SEND_FLAGS_NONE, NULL,
                      NULL));
        (void) zlink_msg_close (&hello);

        std::thread router_thread (router_race_worker, &state);
        std::thread recv_thread (recv_race_worker, &state);

        while (!state.have_rid.load (std::memory_order_acquire))
            std::this_thread::sleep_for (std::chrono::microseconds (50));
        std::this_thread::sleep_for (
          std::chrono::microseconds ((i * 37) % 300));

        zlink_msg_t req;
        init_msg_str (&req, "REQ");
        zlink_completion_id_t cid = 0;
        bool ok = zlink_request (state.dealer, NULL, &req, 1,
                                 ZLINK_SEND_FLAGS_NONE, 2000, NULL, &cid)
                  == ZLINK_SUBMIT_OK;
        (void) zlink_msg_close (&req);

        if (ok) {
            zlink_completion_t completion;
            memset (&completion, 0, sizeof (completion));
            completion.struct_size = sizeof (completion);
            bool got = false;
            for (int attempt = 0; attempt < 200 && !got; ++attempt) {
                if (zlink_completion_recv (state.dealer, &completion,
                                           ZLINK_RECV_FLAGS_NONE)
                    == ZLINK_RECV_OK)
                    got = true;
            }
            ok = got && completion.kind == ZLINK_COMPLETION_REQUEST
                 && completion.completion_id == cid
                 && completion.request_result == ZLINK_REQUEST_OK
                 && completion.reply_part_count == 1
                 && msg_equals (&completion.reply_parts[0], "REPLY");
            if (got)
                zlink_completion_close (&completion);
        }

        state.stop.store (true, std::memory_order_release);
        router_thread.join ();
        recv_thread.join ();

        test_context_socket_close (state.router);
        test_context_socket_close (state.dealer);

        if (!ok)
            ++request_failures;
        reply_from_recv +=
          state.reply_from_recv.load (std::memory_order_relaxed);
    }

    TEST_ASSERT_EQUAL_INT (0, request_failures);
    TEST_ASSERT_EQUAL_INT (0, reply_from_recv);
}

//  Two-thread windowed inproc send/receive wakeup stress (window = 1024).
//  Any lost wakeup stalls either side and fails on RCVTIMEO / SNDTIMEO.
void run_two_thread_windowed_wakeup (zlink_socket_type_t type_,
                                     const char *label_)
{
    const uint64_t window = 1024;
    const uint64_t messages_per_round = 16384;
    const int rounds = 6;
    const size_t payload_size = 64;

    for (int round = 0; round < rounds; ++round) {
        void *rx = test_context_socket (type_);
        void *tx = test_context_socket (type_);

        const int linger = 0;
        const uint64_t zero_hwm = 0;
        TEST_ASSERT_EQUAL_INT (
          ZLINK_CONFIG_OK,
          zlink_set_option (rx, ZLINK_OPT_LINGER, &linger, sizeof (linger)));
        TEST_ASSERT_EQUAL_INT (
          ZLINK_CONFIG_OK,
          zlink_set_option (tx, ZLINK_OPT_LINGER, &linger, sizeof (linger)));
        TEST_ASSERT_EQUAL_INT (
          ZLINK_CONFIG_OK,
          zlink_set_option (rx, ZLINK_OPT_SNDHWM, &zero_hwm, sizeof (zero_hwm)));
        TEST_ASSERT_EQUAL_INT (
          ZLINK_CONFIG_OK,
          zlink_set_option (rx, ZLINK_OPT_RCVHWM, &zero_hwm, sizeof (zero_hwm)));
        TEST_ASSERT_EQUAL_INT (
          ZLINK_CONFIG_OK,
          zlink_set_option (tx, ZLINK_OPT_SNDHWM, &zero_hwm, sizeof (zero_hwm)));
        TEST_ASSERT_EQUAL_INT (
          ZLINK_CONFIG_OK,
          zlink_set_option (tx, ZLINK_OPT_RCVHWM, &zero_hwm, sizeof (zero_hwm)));
        set_timeout_ms (rx, 2000);
        set_timeout_ms (tx, 2000);

        char ep[64];
        snprintf (ep, sizeof (ep), "inproc://mt-wake-%s-%d", label_, round);
        TEST_ASSERT_EQUAL_INT (ZLINK_BIND_OK, zlink_bind (rx, ep));
        TEST_ASSERT_EQUAL_INT (ZLINK_CONNECT_OK, zlink_connect (tx, ep));

        std::atomic<uint64_t> received (0);
        std::atomic<bool> rx_failed (false);

        std::thread rx_thread ([&] {
            zlink_msg_t parts[2];
            size_t count = 0;
            for (uint64_t i = 0; i < messages_per_round; ++i) {
                const zlink_recv_result_t rc =
                  zlink_recv (rx, NULL, parts, 2, &count,
                              ZLINK_RECV_FLAGS_NONE);
                if (rc != ZLINK_RECV_OK || count != 1
                    || zlink_msg_size (&parts[0]) != payload_size) {
                    if (rc == ZLINK_RECV_OK)
                        zlink_multipart_close (parts, count);
                    rx_failed.store (true, std::memory_order_release);
                    received.store (messages_per_round,
                                    std::memory_order_release);
                    return;
                }
                zlink_multipart_close (parts, count);
                if (((i + 1) & 63u) == 0)
                    received.store (i + 1, std::memory_order_release);
            }
            received.store (messages_per_round, std::memory_order_release);
        });

        char payload[payload_size];
        memset (payload, 'w', sizeof (payload));
        uint64_t seen = 0;
        bool tx_failed = false;
        for (uint64_t i = 0; i < messages_per_round; ++i) {
            while (i - seen >= window) {
                seen = received.load (std::memory_order_acquire);
                if (rx_failed.load (std::memory_order_acquire))
                    break;
                if (i - seen >= window)
                    std::this_thread::yield ();
            }
            if (rx_failed.load (std::memory_order_acquire))
                break;
            zlink_msg_t msg;
            TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK,
                                   zlink_msg_init_size (&msg, payload_size));
            memcpy (zlink_msg_data (&msg), payload, payload_size);
            const zlink_submit_result_t rc =
              zlink_send (tx, &msg, 1, ZLINK_SEND_FLAGS_NONE, NULL, NULL);
            (void) zlink_msg_close (&msg);
            if (rc != ZLINK_SUBMIT_OK) {
                tx_failed = true;
                break;
            }
        }

        rx_thread.join ();
        test_context_socket_close (tx);
        test_context_socket_close (rx);

        TEST_ASSERT_FALSE (tx_failed);
        TEST_ASSERT_FALSE (rx_failed.load (std::memory_order_acquire));
    }
}

void test_two_thread_windowed_wakeup_dealer_dealer ()
{
    run_two_thread_windowed_wakeup (ZLINK_SOCKET_DEALER, "dd");
}

void test_two_thread_windowed_wakeup_pair ()
{
    run_two_thread_windowed_wakeup (ZLINK_SOCKET_PAIR, "pair");
}
} // namespace

int main ()
{
    setup_test_environment ();

    UNITY_BEGIN ();
    RUN_TEST (test_dealer_first_request_race_against_concurrent_recv);
    RUN_TEST (test_two_thread_windowed_wakeup_dealer_dealer);
    RUN_TEST (test_two_thread_windowed_wakeup_pair);
    return UNITY_END ();
}
