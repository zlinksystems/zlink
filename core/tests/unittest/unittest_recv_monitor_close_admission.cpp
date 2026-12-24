/* SPDX-License-Identifier: MPL-2.0 */

// Close admission against receive and monitor status calls (#5748).
// A worker parks right after its handle pin; close is then accepted and
// resumes the worker at a named point inside close. The worker call therefore
// runs after close was accepted, and the socket contract fixes its result:
// receive calls report INVALID_STATE/ESHUTDOWN and zlink_monitor_status
// reports NOT_SUPPORTED/ENOTSUP ("source closed").

#include "sockets/common/socket_public_handle.hpp"
#include "../testutil_unity.hpp"
#include "zlink.h"

#include <chrono>
#include <condition_variable>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <functional>
#include <mutex>
#include <thread>

void setUp () {}
void tearDown () {}

namespace
{
// Test points compiled into ZLINK_BUILD_TESTS builds only.
const int point_close_accepted = 1;     // zlink_close after close admission
const int point_part_state_cleared = 2; // part helper state cleared, not reset
const int point_status_subject_read = 3; // status read the subject, not pinned
const int point_status_subject_pinned = 4; // subject pinned, snapshot not read

struct gate_t
{
    std::mutex mutex;
    std::condition_variable cv;
    std::thread::id worker;
    bool parked = false;
    bool released = false;
    bool done = false;
};

gate_t *g_gate = NULL;
int g_worker_point = 0; // 0 parks the worker at the handle pin
std::function<void (int)> g_main_point;
std::thread::id g_main_thread;

void park_worker (gate_t &gate_)
{
    std::unique_lock<std::mutex> lock (gate_.mutex);
    gate_.parked = true;
    gate_.cv.notify_all ();
    gate_.cv.wait (lock, [&gate_] { return gate_.released; });
}

void after_pin (void *)
{
    if (g_gate && g_worker_point == 0
        && std::this_thread::get_id () == g_gate->worker)
        park_worker (*g_gate);
}

void at_point (int id_, void *)
{
    if (g_gate && g_worker_point == id_
        && std::this_thread::get_id () == g_gate->worker) {
        park_worker (*g_gate);
        return;
    }
    if (g_main_point && std::this_thread::get_id () == g_main_thread)
        g_main_point (id_);
}

void wait_parked (gate_t &gate_)
{
    std::unique_lock<std::mutex> lock (gate_.mutex);
    gate_.cv.wait (lock, [&gate_] { return gate_.parked; });
}

void release (gate_t &gate_)
{
    {
        std::lock_guard<std::mutex> lock (gate_.mutex);
        gate_.released = true;
    }
    gate_.cv.notify_all ();
}

void mark_done (gate_t &gate_)
{
    std::lock_guard<std::mutex> lock (gate_.mutex);
    gate_.done = true;
    gate_.cv.notify_all ();
}

bool wait_done (gate_t &gate_, int ms_)
{
    std::unique_lock<std::mutex> lock (gate_.mutex);
    return gate_.cv.wait_for (lock, std::chrono::milliseconds (ms_),
                              [&gate_] { return gate_.done; });
}

void install (gate_t &gate_, int worker_point_)
{
    g_gate = &gate_;
    g_worker_point = worker_point_;
    g_main_thread = std::this_thread::get_id ();
    zlink::socket_public_handle_t::set_acquire_hook (after_pin, NULL);
    zlink::socket_public_handle_t::set_test_point_hook (at_point, NULL);
}

void uninstall ()
{
    zlink::socket_public_handle_t::set_acquire_hook (NULL, NULL);
    zlink::socket_public_handle_t::set_test_point_hook (NULL, NULL);
    g_main_point = nullptr;
    g_gate = NULL;
    g_worker_point = 0;
}

void set_int (void *s_, zlink_option_t option_, int value_)
{
    TEST_ASSERT_EQUAL_INT (
      ZLINK_CONFIG_OK, zlink_set_option (s_, option_, &value_, sizeof (value_)));
}

void send_two (void *tx_)
{
    zlink_msg_t parts[2];
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, zlink_msg_init_size (&parts[0], 1));
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, zlink_msg_init_size (&parts[1], 1));
    zlink_completion_id_t completion = 0;
    TEST_ASSERT_EQUAL_INT (
      ZLINK_SUBMIT_OK,
      zlink_send (tx_, parts, 2, ZLINK_SEND_FLAGS_NONE, NULL, &completion));
}

struct outcome_t
{
    zlink_close_result_t close_result = ZLINK_CLOSE_BUSY;
    int result = -1;
    int result_errno = -1;
    bool done_inside_close = false;
};

// Parks |call_| at |worker_point_| (0 = handle pin), closes |closed_|, and
// resumes the worker at |close_point_| inside close (0 = after close returns).
outcome_t run_close_race (void *closed_, int worker_point_, int close_point_,
                          const std::function<int ()> &call_)
{
    gate_t gate;
    install (gate, worker_point_);
    outcome_t outcome;
    std::thread worker ([&] {
        gate.worker = std::this_thread::get_id ();
        errno = 0;
        outcome.result = call_ ();
        outcome.result_errno = zlink_errno ();
        mark_done (gate);
    });
    wait_parked (gate);
    g_main_point = [&] (int id_) {
        if (close_point_ == 0 || id_ != close_point_)
            return;
        release (gate);
        outcome.done_inside_close = wait_done (gate, 5000);
    };
    outcome.close_result = zlink_close (closed_);
    release (gate);
    if (close_point_ == 0)
        outcome.done_inside_close = wait_done (gate, 5000);
    worker.join ();
    uninstall ();
    return outcome;
}

void assert_receive_shutdown (const outcome_t &outcome_)
{
    TEST_ASSERT_EQUAL_INT (ZLINK_CLOSE_OK, outcome_.close_result);
    TEST_ASSERT_TRUE (outcome_.done_inside_close);
    TEST_ASSERT_EQUAL_INT (ZLINK_RECV_INVALID_STATE, outcome_.result);
    TEST_ASSERT_EQUAL_INT (ESHUTDOWN, outcome_.result_errno);
}

// --- receive: staged part-helper record and plain attempt ----------------

void run_pair_recv (int close_point_, bool staged_)
{
    void *ctx = zlink_ctx_new ();
    void *rx = zlink_socket (ctx, ZLINK_SOCKET_PAIR);
    void *tx = zlink_socket (ctx, ZLINK_SOCKET_PAIR);
    set_int (rx, ZLINK_OPT_LINGER, 0);
    set_int (tx, ZLINK_OPT_LINGER, 0);
    set_int (rx, ZLINK_OPT_RCVTIMEO, 2000);
    char endpoint[64];
    snprintf (endpoint, sizeof endpoint, "inproc://recv-close-pair-%d-%d",
              close_point_, (int) staged_);
    TEST_ASSERT_EQUAL_INT (0, zlink_bind (rx, endpoint));
    TEST_ASSERT_EQUAL_INT (0, zlink_connect (tx, endpoint));
    if (staged_) {
        send_two (tx);
        zlink_msg_t one_slot[1];
        size_t need = 0;
        TEST_ASSERT_EQUAL_INT (
          ZLINK_RECV_BUFFER_TOO_SMALL,
          zlink_recv (rx, NULL, one_slot, 1, &need, ZLINK_RECV_FLAGS_NONE));
    }

    zlink_msg_t parts[2];
    size_t count = 0;
    const outcome_t outcome = run_close_race (rx, 0, close_point_, [&] {
        return (int) zlink_recv (rx, NULL, parts, 2, &count,
                                 ZLINK_RECV_FLAGS_DONTWAIT);
    });
    if (outcome.result == ZLINK_RECV_OK)
        zlink_multipart_close (parts, count);
    zlink_close (tx);
    TEST_ASSERT_EQUAL_INT (ZLINK_CLOSE_OK, zlink_ctx_term (ctx));
    assert_receive_shutdown (outcome);
}

// 1a: staged record taken after close admission.
void test_staged_recv_after_close_admission ()
{
    run_pair_recv (point_close_accepted, true);
}

// 1c: staged record taken while close clears the part-helper state.
void test_staged_recv_during_part_state_cleanup ()
{
    run_pair_recv (point_part_state_cleared, true);
}

// 1e: plain DONTWAIT receive attempt after close admission.
void test_plain_recv_after_close_admission ()
{
    run_pair_recv (point_close_accepted, false);
}

void run_xpub_recv (int close_point_)
{
    void *ctx = zlink_ctx_new ();
    void *xpub = zlink_socket (ctx, ZLINK_SOCKET_XPUB);
    void *sub = zlink_socket (ctx, ZLINK_SOCKET_SUB);
    set_int (xpub, ZLINK_OPT_LINGER, 0);
    set_int (sub, ZLINK_OPT_LINGER, 0);
    set_int (xpub, ZLINK_OPT_RCVTIMEO, 2000);
    char endpoint[64];
    snprintf (endpoint, sizeof endpoint, "inproc://recv-close-xpub-%d",
              close_point_);
    TEST_ASSERT_EQUAL_INT (0, zlink_bind (xpub, endpoint));
    TEST_ASSERT_EQUAL_INT (0, zlink_connect (sub, endpoint));
    TEST_ASSERT_EQUAL_INT (0, zlink_set_subscription (sub, "topic-abcdef"));

    const zlink_routing_id_t *rid = NULL;
    int subscribed = -1;
    char short_buf[1];
    size_t need = 0;
    TEST_ASSERT_EQUAL_INT (
      ZLINK_RECV_BUFFER_TOO_SMALL,
      zlink_xpub_recv (xpub, &rid, &subscribed, short_buf, sizeof short_buf,
                       &need, ZLINK_RECV_FLAGS_NONE));

    char topic[64];
    size_t topic_len = 0;
    const outcome_t outcome = run_close_race (xpub, 0, close_point_, [&] {
        return (int) zlink_xpub_recv (xpub, &rid, &subscribed, topic,
                                      sizeof topic, &topic_len,
                                      ZLINK_RECV_FLAGS_DONTWAIT);
    });
    zlink_close (sub);
    TEST_ASSERT_EQUAL_INT (ZLINK_CLOSE_OK, zlink_ctx_term (ctx));
    assert_receive_shutdown (outcome);
}

// 1b: staged subscription event taken after close admission.
void test_staged_xpub_recv_after_close_admission ()
{
    run_xpub_recv (point_close_accepted);
}

// 1d: staged subscription event taken during part-helper cleanup.
void test_staged_xpub_recv_during_part_state_cleanup ()
{
    run_xpub_recv (point_part_state_cleared);
}

// router_recv: staged record taken during part-helper cleanup.
void test_staged_router_recv_during_part_state_cleanup ()
{
    void *ctx = zlink_ctx_new ();
    void *router = zlink_socket (ctx, ZLINK_SOCKET_ROUTER);
    void *dealer = zlink_socket (ctx, ZLINK_SOCKET_DEALER);
    set_int (router, ZLINK_OPT_LINGER, 0);
    set_int (dealer, ZLINK_OPT_LINGER, 0);
    set_int (router, ZLINK_OPT_RCVTIMEO, 2000);
    TEST_ASSERT_EQUAL_INT (0, zlink_bind (router, "inproc://recv-close-router"));
    TEST_ASSERT_EQUAL_INT (0, zlink_connect (dealer, "inproc://recv-close-router"));
    send_two (dealer);
    const zlink_routing_id_t *rid = NULL;
    zlink_reply_token_t token;
    zlink_msg_t one_slot[1];
    size_t need = 0;
    TEST_ASSERT_EQUAL_INT (
      ZLINK_RECV_BUFFER_TOO_SMALL,
      zlink_router_recv (router, &rid, &token, one_slot, 1, &need,
                         ZLINK_RECV_FLAGS_NONE));

    zlink_msg_t parts[2];
    size_t count = 0;
    const outcome_t outcome =
      run_close_race (router, 0, point_part_state_cleared, [&] {
          return (int) zlink_router_recv (router, &rid, &token, parts, 2,
                                          &count, ZLINK_RECV_FLAGS_DONTWAIT);
      });
    if (outcome.result == ZLINK_RECV_OK)
        zlink_multipart_close (parts, count);
    zlink_close (dealer);
    TEST_ASSERT_EQUAL_INT (ZLINK_CLOSE_OK, zlink_ctx_term (ctx));
    assert_receive_shutdown (outcome);
}

// subscribe: staged publication taken during part-helper cleanup.
void test_staged_subscribe_during_part_state_cleanup ()
{
    void *ctx = zlink_ctx_new ();
    void *pub = zlink_socket (ctx, ZLINK_SOCKET_PUB);
    void *sub = zlink_socket (ctx, ZLINK_SOCKET_SUB);
    set_int (pub, ZLINK_OPT_LINGER, 0);
    set_int (sub, ZLINK_OPT_LINGER, 0);
    set_int (sub, ZLINK_OPT_RCVTIMEO, 100);
    TEST_ASSERT_EQUAL_INT (0, zlink_bind (pub, "inproc://recv-close-sub"));
    TEST_ASSERT_EQUAL_INT (0, zlink_connect (sub, "inproc://recv-close-sub"));
    TEST_ASSERT_EQUAL_INT (0, zlink_set_subscription (sub, "topic"));

    const zlink_routing_id_t *rid = NULL;
    char topic[64];
    size_t topic_len = 0;
    zlink_msg_t one_slot[1];
    size_t need = 0;
    zlink_recv_result_t staged = ZLINK_RECV_NO_DATA;
    for (int i = 0; i != 100 && staged != ZLINK_RECV_BUFFER_TOO_SMALL; ++i) {
        zlink_msg_t parts[2];
        TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, zlink_msg_init_size (&parts[0], 1));
        TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, zlink_msg_init_size (&parts[1], 1));
        TEST_ASSERT_EQUAL_INT (
          ZLINK_SUBMIT_OK,
          zlink_publish (pub, "topic", parts, 2, ZLINK_SEND_FLAGS_DONTWAIT));
        staged = zlink_subscribe (sub, &rid, topic, sizeof topic, &topic_len,
                                  one_slot, 1, &need, ZLINK_RECV_FLAGS_NONE);
    }
    TEST_ASSERT_EQUAL_INT (ZLINK_RECV_BUFFER_TOO_SMALL, staged);

    zlink_msg_t parts[2];
    size_t count = 0;
    const outcome_t outcome =
      run_close_race (sub, 0, point_part_state_cleared, [&] {
          return (int) zlink_subscribe (sub, &rid, topic, sizeof topic,
                                        &topic_len, parts, 2, &count,
                                        ZLINK_RECV_FLAGS_DONTWAIT);
      });
    if (outcome.result == ZLINK_RECV_OK)
        zlink_multipart_close (parts, count);
    zlink_close (pub);
    TEST_ASSERT_EQUAL_INT (ZLINK_CLOSE_OK, zlink_ctx_term (ctx));
    assert_receive_shutdown (outcome);
}

// A blocking receive parked without data does not hold admission, so close
// is accepted; the woken attempt reports INVALID_STATE/ESHUTDOWN in bounded
// time.
void test_parked_blocking_recv_wakes_on_close ()
{
    void *ctx = zlink_ctx_new ();
    void *rx = zlink_socket (ctx, ZLINK_SOCKET_PAIR);
    set_int (rx, ZLINK_OPT_LINGER, 0);
    set_int (rx, ZLINK_OPT_RCVTIMEO, -1);
    TEST_ASSERT_EQUAL_INT (0, zlink_bind (rx, "inproc://recv-close-parked"));
    gate_t gate;
    zlink_recv_result_t result = ZLINK_RECV_OK;
    int result_errno = 0;
    zlink_msg_t parts[1];
    size_t count = 0;
    std::thread worker ([&] {
        result = zlink_recv (rx, NULL, parts, 1, &count, ZLINK_RECV_FLAGS_NONE);
        result_errno = zlink_errno ();
        mark_done (gate);
    });
    std::this_thread::sleep_for (std::chrono::milliseconds (200));
    zlink_close_result_t close_result = ZLINK_CLOSE_BUSY;
    while ((close_result = zlink_close (rx)) == ZLINK_CLOSE_BUSY)
        std::this_thread::sleep_for (std::chrono::milliseconds (1));
    if (!wait_done (gate, 5000)) {
        printf ("parked blocking recv did not return within 5s after close\n");
        fflush (stdout);
        std::_Exit (1);
    }
    worker.join ();
    TEST_ASSERT_EQUAL_INT (ZLINK_CLOSE_OK, close_result);
    TEST_ASSERT_EQUAL_INT (ZLINK_RECV_INVALID_STATE, result);
    TEST_ASSERT_EQUAL_INT (ESHUTDOWN, result_errno);
    TEST_ASSERT_EQUAL_INT (ZLINK_CLOSE_OK, zlink_ctx_term (ctx));
}

// --- monitor status against subject close ---------------------------------

void run_monitor_status (int worker_point_)
{
    void *ctx = zlink_ctx_new ();
    void *subject = zlink_socket (ctx, ZLINK_SOCKET_DEALER);
    set_int (subject, ZLINK_OPT_LINGER, 0);
    zlink_socket_monitor_open_options_t options = {};
    options.events = 0;
    void *monitor = zlink_socket_monitor_open (subject, &options);
    TEST_ASSERT_NOT_NULL (monitor);
    zlink_monitor_status_t status;
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, zlink_monitor_status (monitor, &status));

    const outcome_t outcome = run_close_race (subject, worker_point_, 0, [&] {
        return (int) zlink_monitor_status (monitor, &status);
    });
    zlink_monitor_status_t after;
    const zlink_config_result_t after_result = zlink_monitor_status (monitor, &after);
    const int after_errno = zlink_errno ();
    zlink_monitor_close (&monitor);
    TEST_ASSERT_EQUAL_INT (ZLINK_CLOSE_OK, zlink_ctx_term (ctx));

    TEST_ASSERT_EQUAL_INT (ZLINK_CLOSE_OK, outcome.close_result);
    TEST_ASSERT_TRUE (outcome.done_inside_close);
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_NOT_SUPPORTED, outcome.result);
    TEST_ASSERT_EQUAL_INT (ENOTSUP, outcome.result_errno);
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_NOT_SUPPORTED, after_result);
    TEST_ASSERT_EQUAL_INT (ENOTSUP, after_errno);
}

// 2a: subject closed between the subject read and its pin.
void test_status_subject_closed_before_pin ()
{
    run_monitor_status (point_status_subject_read);
}

// 2b: subject closed between its pin and the snapshot read.
void test_status_subject_closed_before_snapshot ()
{
    run_monitor_status (point_status_subject_pinned);
}
}

int main ()
{
    UNITY_BEGIN ();
    RUN_TEST (test_staged_recv_after_close_admission);
    RUN_TEST (test_staged_recv_during_part_state_cleanup);
    RUN_TEST (test_plain_recv_after_close_admission);
    RUN_TEST (test_staged_xpub_recv_after_close_admission);
    RUN_TEST (test_staged_xpub_recv_during_part_state_cleanup);
    RUN_TEST (test_staged_router_recv_during_part_state_cleanup);
    RUN_TEST (test_staged_subscribe_during_part_state_cleanup);
    RUN_TEST (test_status_subject_closed_before_pin);
    RUN_TEST (test_status_subject_closed_before_snapshot);
    RUN_TEST (test_parked_blocking_recv_wakes_on_close);
    return UNITY_END ();
}
