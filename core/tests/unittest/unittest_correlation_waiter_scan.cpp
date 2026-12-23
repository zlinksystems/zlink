/* SPDX-License-Identifier: MPL-2.0 */

#include "../testutil.hpp"
#include "../testutil_unity.hpp"
#include "contract_socket_pair_fixture.hpp"
#include "api/socket/socket_completion_queue_internal.hpp"
#include "core/pipe.hpp"

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdio>
#include <cstring>
#include <map>
#include <mutex>
#include <set>
#include <string>
#include <thread>
#include <vector>

#include <unity.h>

namespace
{
void *g_monitor = NULL;
}

void setUp ()
{
    setup_test_context ();
}

void tearDown ()
{
    if (g_monitor) {
        zlink_close (g_monitor);
        g_monitor = NULL;
    }
    teardown_test_context ();
}

namespace
{
const size_t kLargeWaiterCount = 4000;
const size_t kSaturatePayloadBytes = 65536;
const size_t kMediumPayloadBytes = 16384;
const size_t kWavePayloadBytes = 32768;
const uint32_t kRequestTimeoutMs = 10000;
const int kWaitMs = 5000;

std::shared_ptr<zlink::pipe_t> borrow_pipe (zlink::pipe_t *pipe_)
{
    return std::shared_ptr<zlink::pipe_t> (pipe_, [] (zlink::pipe_t *) {});
}

zlink::socket_completion::request_writable_wait_t
make_wait_for_pipes (const std::vector<zlink::pipe_t *> &pipes_)
{
    zlink::socket_completion::request_writable_wait_t wait;
    wait.reserve (pipes_.size ());
    for (size_t i = 0; i != pipes_.size (); ++i) {
        wait.push_back (std::make_pair (
          borrow_pipe (pipes_[i]),
          pipes_[i]->request_correlation_release_epoch ()));
    }
    return wait;
}

zlink::socket_completion::request_writable_wait_t
make_wait_for_pipe (zlink::pipe_t *pipe_)
{
    std::vector<zlink::pipe_t *> pipes (1, pipe_);
    return make_wait_for_pipes (pipes);
}

zlink::socket_completion::correlation_room_t
make_room (const zlink::pipe_t *pipe_,
           uint64_t count_ = UINT64_MAX,
           uint64_t work_ = UINT64_MAX,
           bool empty_ = true)
{
    zlink::socket_completion::correlation_room_t room;
    room.route = pipe_;
    room.count = count_;
    room.work = work_;
    room.empty = empty_;
    return room;
}

void init_completion (zlink_completion_t *completion_)
{
    memset (completion_, 0, sizeof (*completion_));
    completion_->struct_size = sizeof (*completion_);
}

void set_int_opt (void *socket_, zlink_option_t opt_, int value_)
{
    TEST_ASSERT_EQUAL_INT (
      ZLINK_CONFIG_OK,
      zlink_set_option (socket_, opt_, &value_, sizeof (value_)));
}

void set_u64_opt (void *socket_, zlink_option_t opt_, uint64_t value_)
{
    TEST_ASSERT_EQUAL_INT (
      ZLINK_CONFIG_OK,
      zlink_set_option (socket_, opt_, &value_, sizeof (value_)));
}

void set_router_weight (void *router_, int weight_)
{
    TEST_ASSERT_EQUAL_INT (
      ZLINK_CONFIG_OK,
      zlink_set_router_option (router_, ZLINK_ROUTER_OPT_WEIGHT, &weight_,
                               sizeof (weight_)));
}

zlink_submit_result_t submit_request (void *dealer_,
                                      size_t payload_bytes_,
                                      uint32_t timeout_ms_,
                                      void *user_context_,
                                      zlink_completion_id_t *id_out_)
{
    zlink_msg_t part;
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK,
                           zlink_msg_init_size (&part, payload_bytes_));
    if (payload_bytes_ > 0)
        memset (zlink_msg_data (&part), 'R', payload_bytes_);
    const zlink_submit_result_t rc = zlink_request (
      dealer_, NULL, &part, 1, ZLINK_SEND_FLAGS_DONTWAIT, timeout_ms_,
      user_context_, id_out_);
    TEST_ASSERT_EQUAL_UINT64 (0, zlink_msg_size (&part));
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, zlink_msg_close (&part));
    return rc;
}

zlink_submit_result_t submit_data (void *dealer_, size_t payload_bytes_)
{
    zlink_msg_t part;
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK,
                           zlink_msg_init_size (&part, payload_bytes_));
    if (payload_bytes_ > 0)
        memset (zlink_msg_data (&part), 'D', payload_bytes_);
    const zlink_submit_result_t rc = zlink_send (
      dealer_, &part, 1, ZLINK_SEND_FLAGS_DONTWAIT, NULL, NULL);
    TEST_ASSERT_EQUAL_UINT64 (0, zlink_msg_size (&part));
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, zlink_msg_close (&part));
    return rc;
}

struct received_request_t
{
    zlink_routing_id_t source;
    zlink_reply_token_t token;
};

received_request_t recv_router_request (void *router_)
{
    zlink_msg_t part;
    const zlink_routing_id_t *source = NULL;
    zlink_reply_token_t token = 0;
    size_t count = 0;
    TEST_ASSERT_EQUAL_INT (
      ZLINK_RECV_OK,
      zlink_router_recv (router_, &source, &token, &part, 1, &count,
                         ZLINK_RECV_FLAGS_NONE));
    TEST_ASSERT_EQUAL_UINT64 (1, count);
    TEST_ASSERT_NOT_NULL (source);
    TEST_ASSERT_NOT_EQUAL (0, token);
    received_request_t req;
    req.source = *source;
    req.token = token;
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, zlink_msg_close (&part));
    return req;
}

void recv_router_data (void *router_)
{
    zlink_msg_t part;
    const zlink_routing_id_t *source = NULL;
    zlink_reply_token_t token = 0;
    size_t count = 0;
    TEST_ASSERT_EQUAL_INT (
      ZLINK_RECV_OK,
      zlink_router_recv (router_, &source, &token, &part, 1, &count,
                         ZLINK_RECV_FLAGS_NONE));
    TEST_ASSERT_EQUAL_UINT64 (1, count);
    TEST_ASSERT_EQUAL_UINT64 (0, token);
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, zlink_msg_close (&part));
}

void send_router_reply (void *router_, const received_request_t &req_)
{
    zlink_msg_t part;
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, zlink_msg_init_size (&part, 2));
    memcpy (zlink_msg_data (&part), "OK", 2);
    TEST_ASSERT_EQUAL_INT (
      ZLINK_SUBMIT_OK,
      zlink_reply (router_, &req_.source, req_.token, &part, 1));
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, zlink_msg_close (&part));
}

void process_commands_public (void *socket_)
{
    if (!socket_)
        return;
    int events = 0;
    size_t size = sizeof (events);
    TEST_ASSERT_EQUAL_INT (
      ZLINK_CONFIG_OK,
      zlink_get_option (socket_, ZLINK_OPT_EVENTS, &events, &size));
}

void wait_monitor_events (void *monitor_,
                          uint64_t expected_event_,
                          size_t expected_count_,
                          const std::vector<void *> &pump_sockets_,
                          bool check_value_ = false,
                          uint64_t expected_value_ = 0)
{
    size_t seen = 0;
    const auto deadline =
      std::chrono::steady_clock::now () + std::chrono::milliseconds (kWaitMs);
    while (seen < expected_count_
           && std::chrono::steady_clock::now () < deadline) {
        for (size_t i = 0; i != pump_sockets_.size (); ++i)
            process_commands_public (pump_sockets_[i]);
        zlink_pollitem_t item = {monitor_, 0, ZLINK_POLLIN, 0};
        zlink_config_result_t err = ZLINK_CONFIG_OK;
        const int rc = zlink_poll (&item, 1, 20, &err);
        TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, err);
        if (rc <= 0)
            continue;
        for (;;) {
            zlink_monitor_event_t ev;
            memset (&ev, 0, sizeof (ev));
            const zlink_recv_result_t r = zlink_socket_monitor_recv (
              monitor_, &ev, ZLINK_RECV_FLAGS_DONTWAIT);
            if (r == ZLINK_RECV_NO_DATA)
                break;
            TEST_ASSERT_EQUAL_INT (ZLINK_RECV_OK, r);
            if (ev.event == expected_event_
                && (!check_value_ || ev.value == expected_value_)) {
                ++seen;
                if (seen >= expected_count_)
                    return;
            }
        }
    }
    TEST_FAIL_MESSAGE ("timed out waiting for expected monitor event");
}

void wait_monitor_event (void *monitor_,
                         uint64_t expected_event_,
                         const std::vector<void *> &pump_sockets_,
                         bool check_value_ = false,
                         uint64_t expected_value_ = 0)
{
    wait_monitor_events (monitor_, expected_event_, 1, pump_sockets_,
                         check_value_, expected_value_);
}

zlink_completion_t recv_completion_blocking (void *dealer_)
{
    zlink_completion_t completion;
    init_completion (&completion);
    TEST_ASSERT_EQUAL_INT (
      ZLINK_RECV_OK,
      zlink_completion_recv (dealer_, &completion, ZLINK_RECV_FLAGS_NONE));
    return completion;
}
}

// Test 1a: Direct queue test verifying zero waiter scans when all N waiters
// are refused by the waking pipe, plus early stop once eligible waiters wake.
void test_queue_other_pipe_scan_does_not_scale_with_waiter_count ()
{
    void *const p1a = test_context_socket (ZLINK_SOCKET_PAIR);
    void *const p1b = test_context_socket (ZLINK_SOCKET_PAIR);
    void *const p2a = test_context_socket (ZLINK_SOCKET_PAIR);
    void *const p2b = test_context_socket (ZLINK_SOCKET_PAIR);
    const contract_socket_pair_t pair_a (p1a, p1b, 0);
    const contract_socket_pair_t pair_b (p2a, p2b, 0);
    zlink::pipe_t *const pipe_a = pair_a.application[0];
    zlink::pipe_t *const pipe_b = pair_b.application[0];

    {
        zlink::socket_completion::queue_state_t state;
        for (size_t i = 0; i != kLargeWaiterCount; ++i) {
            zlink::socket_completion::request_writable_wait_t wait =
              make_wait_for_pipe (pipe_a);
            zlink::socket_completion::reservation_t *res = NULL;
            zlink_completion_id_t id = 0;
            bool published = false;
            TEST_ASSERT_SUCCESS_ERRNO (
              zlink::socket_completion::reserve_writable_wait (
                &state, NULL, NULL, &res, &id, &wait, &published, 4096));
            TEST_ASSERT_FALSE (published);
        }
        TEST_ASSERT_EQUAL_UINT64 (kLargeWaiterCount,
                                  state.correlation_waits.count.load ());
        TEST_ASSERT_EQUAL_UINT64 (kLargeWaiterCount,
                                  state.unrouted_correlation_waits);
        TEST_ASSERT_EQUAL_UINT64 (1, state.correlation_wait_pipe_counts.size ());
        TEST_ASSERT_FALSE (
          zlink::socket_completion::has_correlation_writable_wait_for_other_pipe (
            &state, pipe_a));
        TEST_ASSERT_TRUE (
          zlink::socket_completion::has_correlation_writable_wait_for_other_pipe (
            &state, pipe_b));
        TEST_ASSERT_TRUE (
          zlink::socket_completion::has_correlation_writable_wait_for_route (
            &state, pipe_a));
        TEST_ASSERT_FALSE (
          zlink::socket_completion::has_correlation_writable_wait_for_route (
            &state, pipe_b));

        zlink::socket_completion::test_reset_correlation_waiter_scan_counts ();
        for (int round = 0; round != 10; ++round) {
            TEST_ASSERT_EQUAL_INT (
              0,
              zlink::socket_completion::publish_correlation_waiters_for_other_pipe (
                &state, make_room (pipe_a), UINT64_MAX));
        }
        TEST_ASSERT_EQUAL_UINT64 (
          0, zlink::socket_completion::test_other_pipe_waiter_visit_count ());

        // publish_correlation_waiters on pipe_b (0 waiters) must also skip scanning.
        TEST_ASSERT_EQUAL_INT (
          0, zlink::socket_completion::publish_correlation_waiters (
               &state, make_room (pipe_b)));
        TEST_ASSERT_EQUAL_UINT64 (
          0, zlink::socket_completion::test_correlation_waiter_visit_count ());

        zlink::socket_completion::close (&state, ESHUTDOWN);
        TEST_ASSERT_EQUAL_UINT64 (0, state.unrouted_correlation_waits);
        TEST_ASSERT_TRUE (state.correlation_wait_pipe_counts.empty ());
    }

    // 3 eligible waiters at head followed by N waiters refused by pipe_a:
    // publish_correlation_waiters_for_other_pipe(pipe_a) stops right after 3.
    {
        zlink::socket_completion::queue_state_t state;
        for (size_t i = 0; i != 3; ++i) {
            zlink::socket_completion::request_writable_wait_t wait =
              make_wait_for_pipe (pipe_b);
            zlink::socket_completion::reservation_t *res = NULL;
            zlink_completion_id_t id = 0;
            bool published = false;
            TEST_ASSERT_SUCCESS_ERRNO (
              zlink::socket_completion::reserve_writable_wait (
                &state, NULL, NULL, &res, &id, &wait, &published, 1024));
            TEST_ASSERT_FALSE (published);
        }
        for (size_t i = 0; i != kLargeWaiterCount; ++i) {
            zlink::socket_completion::request_writable_wait_t wait =
              make_wait_for_pipe (pipe_a);
            zlink::socket_completion::reservation_t *res = NULL;
            zlink_completion_id_t id = 0;
            bool published = false;
            TEST_ASSERT_SUCCESS_ERRNO (
              zlink::socket_completion::reserve_writable_wait (
                &state, NULL, NULL, &res, &id, &wait, &published, 1024));
            TEST_ASSERT_FALSE (published);
        }

        zlink::socket_completion::test_reset_correlation_waiter_scan_counts ();
        TEST_ASSERT_EQUAL_INT (
          3,
          zlink::socket_completion::publish_correlation_waiters_for_other_pipe (
            &state, make_room (pipe_a, 100), UINT64_MAX));
        TEST_ASSERT_EQUAL_UINT64 (
          3, zlink::socket_completion::test_other_pipe_waiter_visit_count ());

        zlink::socket_completion::close (&state, ESHUTDOWN);
    }

    test_context_socket_close (p1a);
    test_context_socket_close (p1b);
    test_context_socket_close (p2a);
    test_context_socket_close (p2b);
}

// Test 1b: Public DEALER + 1 ROUTER with N=4,000 parked correlation waiters;
// repeated write activations on that same pipe visit 0 correlation waiters.
void test_dealer_single_pipe_writable_does_not_scan_refused_waiters ()
{
    void *const router = test_context_socket (ZLINK_SOCKET_ROUTER);
    void *const dealer = test_context_socket (ZLINK_SOCKET_DEALER);
    set_int_opt (router, ZLINK_OPT_RCVTIMEO, kWaitMs);
    set_int_opt (dealer, ZLINK_OPT_RCVTIMEO, kWaitMs);
    set_u64_opt (dealer, ZLINK_OPT_SNDHWM, 4096u);
    set_u64_opt (router, ZLINK_OPT_RCVHWM, 4096u);
    set_router_weight (router, 100);

    zlink_socket_monitor_open_options_t mon_opts;
    memset (&mon_opts, 0, sizeof (mon_opts));
    mon_opts.events =
      ZLINK_EVENT_CONNECTION_READY | ZLINK_EVENT_PEER_WEIGHT_CHANGED;
    g_monitor = zlink_socket_monitor_open (dealer, &mon_opts);
    void *const monitor = g_monitor;
    TEST_ASSERT_NOT_NULL (monitor);

    const char *const endpoint = "inproc://corr-wait-single-pipe-scan";
    TEST_ASSERT_EQUAL_INT (ZLINK_BIND_OK, zlink_bind (router, endpoint));
    TEST_ASSERT_EQUAL_INT (ZLINK_CONNECT_OK, zlink_connect (dealer, endpoint));
    wait_monitor_event (monitor, ZLINK_EVENT_CONNECTION_READY,
                        {dealer, router});

    // Saturate the single pipe's request correlation work window with 1 64 KiB
    // request and keep it unreplied while draining it from the physical queue.
    zlink_completion_id_t inflight_id = 0;
    TEST_ASSERT_EQUAL_INT (
      ZLINK_SUBMIT_OK,
      submit_request (dealer, kSaturatePayloadBytes, kRequestTimeoutMs, NULL,
                      &inflight_id));
    TEST_ASSERT_NOT_EQUAL (0, inflight_id);
    const received_request_t held = recv_router_request (router);

    for (size_t i = 0; i != kLargeWaiterCount; ++i) {
        zlink_completion_id_t wait_id = 0;
        TEST_ASSERT_EQUAL_INT (
          ZLINK_SUBMIT_BACKPRESSURED,
          submit_request (dealer, kSaturatePayloadBytes, kRequestTimeoutMs,
                          NULL, &wait_id));
        TEST_ASSERT_NOT_EQUAL (0, wait_id);
        TEST_ASSERT_EQUAL_INT (EAGAIN, errno);
    }

    zlink::socket_completion::test_reset_correlation_waiter_scan_counts ();

    // Trigger physical write activations on the same pipe via HWM fill + drain.
    for (int round = 0; round != 5; ++round) {
        size_t sent_data = 0;
        zlink_completion_id_t send_wait_id = 0;
        int send_wait_ctx = round;
        for (;;) {
            zlink_msg_t part;
            TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK,
                                   zlink_msg_init_size (&part, 1024));
            memset (zlink_msg_data (&part), 'D', 1024);
            const zlink_submit_result_t rc = zlink_send (
              dealer, &part, 1, ZLINK_SEND_FLAGS_DONTWAIT, &send_wait_ctx,
              &send_wait_id);
            TEST_ASSERT_EQUAL_UINT64 (0, zlink_msg_size (&part));
            TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, zlink_msg_close (&part));
            if (rc == ZLINK_SUBMIT_BACKPRESSURED) {
                TEST_ASSERT_NOT_EQUAL (0, send_wait_id);
                break;
            }
            TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_OK, rc);
            ++sent_data;
            TEST_ASSERT_LESS_THAN_UINT64 (65536, sent_data);
        }
        TEST_ASSERT_GREATER_THAN_UINT64 (0, sent_data);

        for (size_t i = 0; i != sent_data; ++i)
            recv_router_data (router);

        // Receiving the credit WRITABLE completion proves write_activated ->
        // notify_send_writable(pipe_A) ran while all 4,000 correlation waiters
        // remained parked on pipe_A.
        zlink_completion_t c = recv_completion_blocking (dealer);
        TEST_ASSERT_EQUAL_INT (ZLINK_COMPLETION_WRITABLE, c.kind);
        TEST_ASSERT_EQUAL_UINT64 (send_wait_id, c.completion_id);
        TEST_ASSERT_EQUAL_PTR (&send_wait_ctx, c.user_context);
        zlink_completion_close (&c);
        TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_OK, submit_data (dealer, 1024));
        recv_router_data (router);
    }

    // Trigger notify_send_writable via dynamic weight changes on the same pipe.
    set_router_weight (router, 200);
    wait_monitor_event (monitor, ZLINK_EVENT_PEER_WEIGHT_CHANGED,
                        {dealer, router}, true, 200);
    set_router_weight (router, 100);
    wait_monitor_event (monitor, ZLINK_EVENT_PEER_WEIGHT_CHANGED,
                        {dealer, router}, true, 100);

    TEST_ASSERT_EQUAL_UINT64 (
      0, zlink::socket_completion::test_other_pipe_waiter_visit_count ());

    send_router_reply (router, held);
    zlink_close (g_monitor);
    g_monitor = NULL;
    test_context_socket_close (dealer);
    test_context_socket_close (router);
}

// Test 2a: Queue-level two-pipe FIFO ordering and exact count/work/byte room.
void test_queue_two_pipes_fifo_and_room_budget ()
{
    void *const p1a = test_context_socket (ZLINK_SOCKET_PAIR);
    void *const p1b = test_context_socket (ZLINK_SOCKET_PAIR);
    void *const p2a = test_context_socket (ZLINK_SOCKET_PAIR);
    void *const p2b = test_context_socket (ZLINK_SOCKET_PAIR);
    const contract_socket_pair_t pair_a (p1a, p1b, 0);
    const contract_socket_pair_t pair_b (p2a, p2b, 0);
    zlink::pipe_t *const pipe_a = pair_a.application[0];
    zlink::pipe_t *const pipe_b = pair_b.application[0];

    zlink::socket_completion::queue_state_t state;
    int contexts[10];
    zlink_completion_id_t ids[10];
    for (size_t i = 0; i != 10; ++i) {
        contexts[i] = static_cast<int> (i);
        zlink::socket_completion::request_writable_wait_t wait =
          make_wait_for_pipe (pipe_a);
        zlink::socket_completion::reservation_t *res = NULL;
        bool published = false;
        TEST_ASSERT_SUCCESS_ERRNO (
          zlink::socket_completion::reserve_writable_wait (
            &state, &contexts[i], NULL, &res, &ids[i], &wait, &published,
            1024));
        TEST_ASSERT_FALSE (published);
    }

    // Count budget = 3 wakes 0, 1, 2 in FIFO order.
    TEST_ASSERT_EQUAL_INT (
      3, zlink::socket_completion::publish_correlation_waiters_for_other_pipe (
           &state, make_room (pipe_b, 3, UINT64_MAX, true), UINT64_MAX));

    // Unreceived claim already holds count=3, so re-calling wakes 0 and scans 0.
    zlink::socket_completion::test_reset_correlation_waiter_scan_counts ();
    TEST_ASSERT_EQUAL_INT (
      0, zlink::socket_completion::publish_correlation_waiters_for_other_pipe (
           &state, make_room (pipe_b, 3, UINT64_MAX, true), UINT64_MAX));
    TEST_ASSERT_EQUAL_UINT64 (
      0, zlink::socket_completion::test_other_pipe_waiter_visit_count ());

    for (size_t i = 0; i != 3; ++i) {
        zlink_completion_t c;
        init_completion (&c);
        TEST_ASSERT_SUCCESS_ERRNO (zlink::socket_completion::recv (
          &state, &c, ZLINK_RECV_FLAGS_DONTWAIT, 0));
        TEST_ASSERT_EQUAL_INT (ZLINK_COMPLETION_WRITABLE, c.kind);
        TEST_ASSERT_EQUAL_UINT64 (ids[i], c.completion_id);
        TEST_ASSERT_EQUAL_PTR (&contexts[i], c.user_context);
        zlink_completion_close (&c);
    }

    // Work budget = 2048 (non-empty) admits exactly 2 (3, 4) of 1024 work each.
    TEST_ASSERT_EQUAL_INT (
      2, zlink::socket_completion::publish_correlation_waiters_for_other_pipe (
           &state, make_room (pipe_b, 10, 2048, false), UINT64_MAX));
    for (size_t i = 3; i != 5; ++i) {
        zlink_completion_t c;
        init_completion (&c);
        TEST_ASSERT_SUCCESS_ERRNO (zlink::socket_completion::recv (
          &state, &c, ZLINK_RECV_FLAGS_DONTWAIT, 0));
        TEST_ASSERT_EQUAL_UINT64 (ids[i], c.completion_id);
        TEST_ASSERT_EQUAL_PTR (&contexts[i], c.user_context);
        zlink_completion_close (&c);
    }

    // Write byte budget = 2500 wakes 5 (0<2500), 6 (1024<2500), 7 (2048<2500),
    // stopping before 8 (3072<2500 is false).
    TEST_ASSERT_EQUAL_INT (
      3, zlink::socket_completion::publish_correlation_waiters_for_other_pipe (
           &state, make_room (pipe_b, 10, UINT64_MAX, true), 2500));
    for (size_t i = 5; i != 8; ++i) {
        zlink_completion_t c;
        init_completion (&c);
        TEST_ASSERT_SUCCESS_ERRNO (zlink::socket_completion::recv (
          &state, &c, ZLINK_RECV_FLAGS_DONTWAIT, 0));
        TEST_ASSERT_EQUAL_UINT64 (ids[i], c.completion_id);
        TEST_ASSERT_EQUAL_PTR (&contexts[i], c.user_context);
        zlink_completion_close (&c);
    }

    // Remaining 2 (8, 9) wake and clear the pipe count table completely.
    TEST_ASSERT_EQUAL_INT (
      2, zlink::socket_completion::publish_correlation_waiters_for_other_pipe (
           &state, make_room (pipe_b, 10, UINT64_MAX, true), UINT64_MAX));
    for (size_t i = 8; i != 10; ++i) {
        zlink_completion_t c;
        init_completion (&c);
        TEST_ASSERT_SUCCESS_ERRNO (zlink::socket_completion::recv (
          &state, &c, ZLINK_RECV_FLAGS_DONTWAIT, 0));
        TEST_ASSERT_EQUAL_UINT64 (ids[i], c.completion_id);
        TEST_ASSERT_EQUAL_PTR (&contexts[i], c.user_context);
        zlink_completion_close (&c);
    }

    TEST_ASSERT_EQUAL_UINT64 (0, state.unrouted_correlation_waits);
    TEST_ASSERT_TRUE (state.correlation_wait_pipe_counts.empty ());

    test_context_socket_close (p1a);
    test_context_socket_close (p1b);
    test_context_socket_close (p2a);
    test_context_socket_close (p2b);
}

// Test 2b: Public DEALER + 2 ROUTERs: initial waiters refused by A wake
// within B's room in FIFO order relative to each other when B connects; any
// re-queued token from a backpressured resubmission may wake at any point when
// its refusing resource recovers (README.ko.md:1144-1148). Every token wakes
// exactly once.
void test_dealer_two_pipes_wakes_within_pipe_b_room ()
{
    void *const router_a = test_context_socket (ZLINK_SOCKET_ROUTER);
    void *const router_b = test_context_socket (ZLINK_SOCKET_ROUTER);
    void *const dealer = test_context_socket (ZLINK_SOCKET_DEALER);
    set_int_opt (router_a, ZLINK_OPT_RCVTIMEO, kWaitMs);
    set_int_opt (router_b, ZLINK_OPT_RCVTIMEO, kWaitMs);
    set_int_opt (dealer, ZLINK_OPT_RCVTIMEO, kWaitMs);
    set_router_weight (router_a, 100);
    set_router_weight (router_b, 100);

    zlink_socket_monitor_open_options_t mon_opts;
    memset (&mon_opts, 0, sizeof (mon_opts));
    mon_opts.events = ZLINK_EVENT_CONNECTION_READY;
    g_monitor = zlink_socket_monitor_open (dealer, &mon_opts);
    void *const monitor = g_monitor;
    TEST_ASSERT_NOT_NULL (monitor);

    const char *const ep_a = "inproc://corr-wait-two-pipes-a";
    const char *const ep_b = "inproc://corr-wait-two-pipes-b";
    TEST_ASSERT_EQUAL_INT (ZLINK_BIND_OK, zlink_bind (router_a, ep_a));
    TEST_ASSERT_EQUAL_INT (ZLINK_BIND_OK, zlink_bind (router_b, ep_b));
    TEST_ASSERT_EQUAL_INT (ZLINK_CONNECT_OK, zlink_connect (dealer, ep_a));
    wait_monitor_event (monitor, ZLINK_EVENT_CONNECTION_READY,
                        {dealer, router_a});

    // Saturate A with 1 64 KiB request held unreplied.
    zlink_completion_id_t hold_id = 0;
    TEST_ASSERT_EQUAL_INT (
      ZLINK_SUBMIT_OK,
      submit_request (dealer, kSaturatePayloadBytes, kRequestTimeoutMs, NULL,
                      &hold_id));
    const received_request_t held_a = recv_router_request (router_a);

    // Park 12 medium (16 KiB) waiters on A. Each 16 KiB request charges >4 MiB
    // of the 32 MiB correlation work budget, so B's room admits <12 at once.
    const size_t total_waiters = 12;
    int contexts[total_waiters];
    zlink_completion_id_t wait_ids[total_waiters];
    for (size_t i = 0; i != total_waiters; ++i) {
        contexts[i] = static_cast<int> (i);
        TEST_ASSERT_EQUAL_INT (
          ZLINK_SUBMIT_BACKPRESSURED,
          submit_request (dealer, kMediumPayloadBytes, kRequestTimeoutMs,
                          &contexts[i], &wait_ids[i]));
        TEST_ASSERT_NOT_EQUAL (0, wait_ids[i]);
    }

    // Connect B: initial waiters wake in FIFO order bounded by B's room.
    // Resubmit each woken waiter before draining NO_DATA so B's room is
    // actually occupied when NO_DATA recheck runs.
    TEST_ASSERT_EQUAL_INT (ZLINK_CONNECT_OK, zlink_connect (dealer, ep_b));
    wait_monitor_event (monitor, ZLINK_EVENT_CONNECTION_READY,
                        {dealer, router_a, router_b});

    std::set<zlink_completion_id_t> seen_writables;
    size_t k = 0;
    size_t pending_replies = 0;
    {
        zlink_completion_t c = recv_completion_blocking (dealer);
        for (;;) {
            TEST_ASSERT_LESS_THAN_UINT64 (total_waiters, k);
            TEST_ASSERT_EQUAL_INT (ZLINK_COMPLETION_WRITABLE, c.kind);
            TEST_ASSERT_EQUAL_INT (ZLINK_SEND_ADMITTED, c.send_result);
            TEST_ASSERT_EQUAL_UINT64 (wait_ids[k], c.completion_id);
            TEST_ASSERT_EQUAL_PTR (&contexts[k], c.user_context);
            TEST_ASSERT_TRUE (seen_writables.insert (c.completion_id).second);
            zlink_completion_close (&c);
            ++k;

            zlink_completion_id_t req_id = 0;
            TEST_ASSERT_EQUAL_INT (
              ZLINK_SUBMIT_OK,
              submit_request (dealer, kMediumPayloadBytes, kRequestTimeoutMs,
                              NULL, &req_id));
            ++pending_replies;

            init_completion (&c);
            const zlink_recv_result_t r =
              zlink_completion_recv (dealer, &c, ZLINK_RECV_FLAGS_DONTWAIT);
            if (r == ZLINK_RECV_NO_DATA)
                break;
            TEST_ASSERT_EQUAL_INT (ZLINK_RECV_OK, r);
        }
    }
    TEST_ASSERT_GREATER_THAN_UINT64 (0, k);
    TEST_ASSERT_LESS_THAN_UINT64 (total_waiters, k);

    // Reply on B and drain remaining waiters. The initial 12 waiters preserve
    // FIFO order relative to each other; a re-queued token from a backpressured
    // resubmission may wake immediately on reserve recheck or in any order when
    // its refusing resource recovers (README.ko.md:1144-1148). Every token must
    // wake exactly once.
    size_t next_initial = k;
    std::map<zlink_completion_id_t, int *> requeued_waits;

    size_t completed_on_b = 0;
    while (completed_on_b < total_waiters) {
        if (pending_replies > 0) {
            const received_request_t req = recv_router_request (router_b);
            send_router_reply (router_b, req);
            --pending_replies;
        }
        zlink_completion_t c = recv_completion_blocking (dealer);
        if (c.kind == ZLINK_COMPLETION_WRITABLE) {
            TEST_ASSERT_EQUAL_INT (ZLINK_SEND_ADMITTED, c.send_result);
            TEST_ASSERT_TRUE (seen_writables.insert (c.completion_id).second);
            int *exp_ctx = NULL;
            std::map<zlink_completion_id_t, int *>::iterator rq =
              requeued_waits.find (c.completion_id);
            if (rq != requeued_waits.end ()) {
                exp_ctx = rq->second;
                TEST_ASSERT_EQUAL_PTR (exp_ctx, c.user_context);
                requeued_waits.erase (rq);
            } else {
                TEST_ASSERT_LESS_THAN_UINT64 (total_waiters, next_initial);
                TEST_ASSERT_EQUAL_UINT64 (wait_ids[next_initial],
                                          c.completion_id);
                exp_ctx = &contexts[next_initial];
                TEST_ASSERT_EQUAL_PTR (exp_ctx, c.user_context);
                ++next_initial;
            }
            zlink_completion_close (&c);

            zlink_completion_id_t req_id = 0;
            const zlink_submit_result_t rc = submit_request (
              dealer, kMediumPayloadBytes, kRequestTimeoutMs, exp_ctx, &req_id);
            if (rc == ZLINK_SUBMIT_BACKPRESSURED) {
                TEST_ASSERT_NOT_EQUAL (0, req_id);
                TEST_ASSERT_TRUE (
                  requeued_waits.insert (std::make_pair (req_id, exp_ctx))
                    .second);
            } else {
                TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_OK, rc);
                ++pending_replies;
            }
            continue;
        }
        TEST_ASSERT_EQUAL_INT (ZLINK_COMPLETION_REQUEST, c.kind);
        TEST_ASSERT_EQUAL_INT (ZLINK_REQUEST_OK, c.request_result);
        zlink_completion_close (&c);
        ++completed_on_b;
    }
    TEST_ASSERT_EQUAL_UINT64 (total_waiters, next_initial);
    TEST_ASSERT_TRUE (requeued_waits.empty ());

    send_router_reply (router_a, held_a);
    zlink_completion_t hold_done = recv_completion_blocking (dealer);
    TEST_ASSERT_EQUAL_INT (ZLINK_COMPLETION_REQUEST, hold_done.kind);
    TEST_ASSERT_EQUAL_UINT64 (hold_id, hold_done.completion_id);
    zlink_completion_close (&hold_done);

    zlink_close (g_monitor);
    g_monitor = NULL;
    test_context_socket_close (dealer);
    test_context_socket_close (router_a);
    test_context_socket_close (router_b);
}

// Test 3a: Cancel/release and close keep counts exact across mixed routed,
// unrouted, and multi-pipe refused waiters.
void test_queue_cancel_and_close_keep_counts_exact ()
{
    void *const p1a = test_context_socket (ZLINK_SOCKET_PAIR);
    void *const p1b = test_context_socket (ZLINK_SOCKET_PAIR);
    void *const p2a = test_context_socket (ZLINK_SOCKET_PAIR);
    void *const p2b = test_context_socket (ZLINK_SOCKET_PAIR);
    void *const p3a = test_context_socket (ZLINK_SOCKET_PAIR);
    void *const p3b = test_context_socket (ZLINK_SOCKET_PAIR);
    const contract_socket_pair_t pair_a (p1a, p1b, 0);
    const contract_socket_pair_t pair_b (p2a, p2b, 0);
    const contract_socket_pair_t pair_c (p3a, p3b, 0);
    zlink::pipe_t *const pipe_a = pair_a.application[0];
    zlink::pipe_t *const pipe_b = pair_b.application[0];
    zlink::pipe_t *const pipe_c = pair_c.application[0];

    zlink::socket_completion::queue_state_t state;
    zlink_routing_id_t rid_r;
    memset (&rid_r, 0, sizeof (rid_r));
    rid_r.size = 1;
    rid_r.data[0] = 'R';

    zlink::socket_completion::reservation_t *r0 = NULL;
    zlink::socket_completion::reservation_t *r1 = NULL;
    zlink::socket_completion::reservation_t *r2 = NULL;
    zlink::socket_completion::reservation_t *r_routed = NULL;
    zlink_completion_id_t id0 = 0, id1 = 0, id2 = 0, id_r = 0;

    // r0 refused by {A}, r1 refused by {A, B}, r2 refused by {B}, r_routed by {B}.
    {
        auto w0 = make_wait_for_pipe (pipe_a);
        TEST_ASSERT_SUCCESS_ERRNO (
          zlink::socket_completion::reserve_writable_wait (
            &state, NULL, NULL, &r0, &id0, &w0, NULL, 1024));

        std::vector<zlink::pipe_t *> ab;
        ab.push_back (pipe_a);
        ab.push_back (pipe_b);
        auto w1 = make_wait_for_pipes (ab);
        TEST_ASSERT_SUCCESS_ERRNO (
          zlink::socket_completion::reserve_writable_wait (
            &state, NULL, NULL, &r1, &id1, &w1, NULL, 1024));

        auto w2 = make_wait_for_pipe (pipe_b);
        TEST_ASSERT_SUCCESS_ERRNO (
          zlink::socket_completion::reserve_writable_wait (
            &state, NULL, NULL, &r2, &id2, &w2, NULL, 1024));

        auto wr = make_wait_for_pipe (pipe_b);
        TEST_ASSERT_SUCCESS_ERRNO (
          zlink::socket_completion::reserve_writable_wait (
            &state, NULL, &rid_r, &r_routed, &id_r, &wr, NULL, 1024));
    }

    TEST_ASSERT_EQUAL_UINT64 (3, state.unrouted_correlation_waits);
    TEST_ASSERT_EQUAL_UINT64 (2, state.correlation_wait_pipe_counts.size ());
    // r2 is not refused by A -> A has 1 eligible waiter.
    TEST_ASSERT_TRUE (
      zlink::socket_completion::has_correlation_writable_wait_for_other_pipe (
        &state, pipe_a));

    // Cancel r2 (the only unrouted waiter not refused by A).
    zlink::socket_completion::release (&state, r2);
    TEST_ASSERT_EQUAL_UINT64 (2, state.unrouted_correlation_waits);
    TEST_ASSERT_FALSE (
      zlink::socket_completion::has_correlation_writable_wait_for_other_pipe (
        &state, pipe_a));

    zlink::socket_completion::test_reset_correlation_waiter_scan_counts ();
    TEST_ASSERT_EQUAL_INT (
      0, zlink::socket_completion::publish_correlation_waiters_for_other_pipe (
           &state, make_room (pipe_a), UINT64_MAX));
    TEST_ASSERT_EQUAL_UINT64 (
      0, zlink::socket_completion::test_other_pipe_waiter_visit_count ());

    // Cancel r1 (removes pipe_b from unrouted, while r_routed still holds pipe_b).
    zlink::socket_completion::release (&state, r1);
    TEST_ASSERT_EQUAL_UINT64 (1, state.unrouted_correlation_waits);
    TEST_ASSERT_TRUE (
      zlink::socket_completion::has_correlation_writable_wait_for_route (
        &state, pipe_b));
    // Now r0 (refused only by A) is eligible on pipe_b!
    TEST_ASSERT_EQUAL_INT (
      1, zlink::socket_completion::publish_correlation_waiters_for_other_pipe (
           &state, make_room (pipe_b), UINT64_MAX));
    TEST_ASSERT_EQUAL_UINT64 (0, state.unrouted_correlation_waits);
    TEST_ASSERT_FALSE (
      zlink::socket_completion::has_correlation_writable_wait_for_route (
        &state, pipe_a));
    // pipe_a entry was erased; only pipe_b remains (for r_routed).
    TEST_ASSERT_EQUAL_UINT64 (1, state.correlation_wait_pipe_counts.size ());

    // Close clears remaining waiters and leaves counts zero/empty.
    zlink::socket_completion::reservation_t *r3 = NULL;
    zlink_completion_id_t id3 = 0;
    auto w3 = make_wait_for_pipe (pipe_c);
    TEST_ASSERT_SUCCESS_ERRNO (zlink::socket_completion::reserve_writable_wait (
      &state, NULL, NULL, &r3, &id3, &w3, NULL, 1024));
    zlink::socket_completion::close (&state, ESHUTDOWN);
    TEST_ASSERT_EQUAL_UINT64 (0, state.unrouted_correlation_waits);
    TEST_ASSERT_TRUE (state.correlation_wait_pipe_counts.empty ());

    test_context_socket_close (p1a);
    test_context_socket_close (p1b);
    test_context_socket_close (p2a);
    test_context_socket_close (p2b);
    test_context_socket_close (p3a);
    test_context_socket_close (p3b);
}

// Test 3b: Public API timeout, pipe disconnect+reconnect, and socket close
// keep counts accurate and deliver every expected wake.
void test_dealer_timeout_reconnect_and_close_preserve_wakes ()
{
    void *router_a = test_context_socket (ZLINK_SOCKET_ROUTER);
    void *const dealer = test_context_socket (ZLINK_SOCKET_DEALER);
    set_int_opt (router_a, ZLINK_OPT_RCVTIMEO, kWaitMs);
    set_int_opt (dealer, ZLINK_OPT_RCVTIMEO, kWaitMs);
    set_int_opt (dealer, ZLINK_OPT_RECONNECT_IVL, 10);

    zlink_socket_monitor_open_options_t mon_opts;
    memset (&mon_opts, 0, sizeof (mon_opts));
    mon_opts.events =
      ZLINK_EVENT_CONNECTION_READY | ZLINK_EVENT_DISCONNECTED;
    g_monitor = zlink_socket_monitor_open (dealer, &mon_opts);
    void *const monitor = g_monitor;
    TEST_ASSERT_NOT_NULL (monitor);

    const char *const endpoint = "inproc://corr-wait-timeout-reconnect";
    TEST_ASSERT_EQUAL_INT (ZLINK_BIND_OK, zlink_bind (router_a, endpoint));
    TEST_ASSERT_EQUAL_INT (ZLINK_CONNECT_OK, zlink_connect (dealer, endpoint));
    wait_monitor_event (monitor, ZLINK_EVENT_CONNECTION_READY,
                        {dealer, router_a});

    // Phase 1: Request timeout releases correlation and wakes parked waiter #0.
    zlink_completion_id_t timeout_req_id = 0;
    TEST_ASSERT_EQUAL_INT (
      ZLINK_SUBMIT_OK,
      submit_request (dealer, kSaturatePayloadBytes, 50, NULL,
                      &timeout_req_id));
    (void) recv_router_request (router_a); // intentionally do not reply

    const size_t parked_count = 8;
    zlink_completion_id_t wait_ids[parked_count];
    for (size_t i = 0; i != parked_count; ++i) {
        TEST_ASSERT_EQUAL_INT (
          ZLINK_SUBMIT_BACKPRESSURED,
          submit_request (dealer, kSaturatePayloadBytes, kRequestTimeoutMs,
                          NULL, &wait_ids[i]));
        TEST_ASSERT_NOT_EQUAL (0, wait_ids[i]);
    }

    //  A receive that waits on an empty queue wakes further waiters while room
    //  remains (05-polling, "waiters to wake"). Occupy the room as soon as the
    //  first waiter wakes, so that this release wakes exactly one.
    zlink_completion_id_t resubmitted_id = 0;
    bool saw_timeout = false;
    bool saw_first_wake = false;
    while (!saw_timeout || !saw_first_wake) {
        zlink_completion_t c = recv_completion_blocking (dealer);
        if (c.kind == ZLINK_COMPLETION_REQUEST
            && c.completion_id == timeout_req_id) {
            TEST_ASSERT_EQUAL_INT (ZLINK_REQUEST_TIMED_OUT, c.request_result);
            saw_timeout = true;
        } else if (c.kind == ZLINK_COMPLETION_WRITABLE) {
            TEST_ASSERT_FALSE (saw_first_wake);
            TEST_ASSERT_EQUAL_UINT64 (wait_ids[0], c.completion_id);
            TEST_ASSERT_EQUAL_INT (ZLINK_SEND_ADMITTED, c.send_result);
            saw_first_wake = true;
            TEST_ASSERT_EQUAL_INT (
              ZLINK_SUBMIT_OK,
              submit_request (dealer, kSaturatePayloadBytes, kRequestTimeoutMs,
                              NULL, &resubmitted_id));
        }
        zlink_completion_close (&c);
    }

    // Drain remaining 7 waiters by replying and submitting one by one.
    for (size_t i = 0; i != parked_count; ++i) {
        zlink_completion_id_t req_id = resubmitted_id;
        if (i != 0)
            TEST_ASSERT_EQUAL_INT (
              ZLINK_SUBMIT_OK,
              submit_request (dealer, kSaturatePayloadBytes, kRequestTimeoutMs,
                              NULL, &req_id));
        const received_request_t req = recv_router_request (router_a);
        send_router_reply (router_a, req);

        bool got_reply = false;
        bool got_next_wake = (i + 1 == parked_count);
        while (!got_reply || !got_next_wake) {
            zlink_completion_t c = recv_completion_blocking (dealer);
            if (c.kind == ZLINK_COMPLETION_REQUEST
                && c.completion_id == req_id) {
                TEST_ASSERT_EQUAL_INT (ZLINK_REQUEST_OK, c.request_result);
                got_reply = true;
            } else if (c.kind == ZLINK_COMPLETION_WRITABLE) {
                TEST_ASSERT_FALSE (got_next_wake);
                TEST_ASSERT_EQUAL_UINT64 (wait_ids[i + 1], c.completion_id);
                got_next_wake = true;
            }
            zlink_completion_close (&c);
        }
    }

    // Phase 2: Disconnect pipe A while waiters are parked, reconnect new pipe A2.
    zlink_completion_id_t held_id = 0;
    TEST_ASSERT_EQUAL_INT (
      ZLINK_SUBMIT_OK,
      submit_request (dealer, kSaturatePayloadBytes, kRequestTimeoutMs, NULL,
                      &held_id));
    (void) recv_router_request (router_a);

    zlink_completion_id_t reconnect_waits[parked_count];
    for (size_t i = 0; i != parked_count; ++i) {
        TEST_ASSERT_EQUAL_INT (
          ZLINK_SUBMIT_BACKPRESSURED,
          submit_request (dealer, kSaturatePayloadBytes, kRequestTimeoutMs,
                          NULL, &reconnect_waits[i]));
        TEST_ASSERT_NOT_EQUAL (0, reconnect_waits[i]);
    }

    TEST_ASSERT_EQUAL_INT (ZLINK_CLOSE_OK, zlink_unbind (router_a, endpoint));
    test_context_socket_close (router_a);
    router_a = NULL;
    wait_monitor_event (monitor, ZLINK_EVENT_DISCONNECTED, {dealer});

    void *const router_a2 = test_context_socket (ZLINK_SOCKET_ROUTER);
    set_int_opt (router_a2, ZLINK_OPT_RCVTIMEO, kWaitMs);
    TEST_ASSERT_EQUAL_INT (ZLINK_BIND_OK, zlink_bind (router_a2, endpoint));
    wait_monitor_event (monitor, ZLINK_EVENT_CONNECTION_READY,
                        {dealer, router_a2});

    // Every parked waiter must wake exactly once and complete on the
    // reconnected pipe. Initial waiters preserve FIFO order relative to each
    // other, while re-queued tokens may wake at any point upon resource
    // recovery (README.ko.md:1144-1148).
    size_t next_initial = 0;
    std::set<zlink_completion_id_t> requeued_waits;
    std::set<zlink_completion_id_t> seen_writables;
    size_t completed_on_a2 = 0;
    while (completed_on_a2 < parked_count) {
        zlink_completion_t c = recv_completion_blocking (dealer);
        if (c.kind == ZLINK_COMPLETION_REQUEST && c.completion_id == held_id) {
            zlink_completion_close (&c);
            continue;
        }
        if (c.kind == ZLINK_COMPLETION_WRITABLE) {
            TEST_ASSERT_EQUAL_INT (ZLINK_SEND_ADMITTED, c.send_result);
            TEST_ASSERT_TRUE (seen_writables.insert (c.completion_id).second);
            if (requeued_waits.erase (c.completion_id) == 0) {
                TEST_ASSERT_LESS_THAN_UINT64 (parked_count, next_initial);
                TEST_ASSERT_EQUAL_UINT64 (reconnect_waits[next_initial],
                                          c.completion_id);
                ++next_initial;
            }
            zlink_completion_close (&c);

            zlink_completion_id_t retry_id = 0;
            const zlink_submit_result_t rc = submit_request (
              dealer, kSaturatePayloadBytes, kRequestTimeoutMs, NULL,
              &retry_id);
            if (rc == ZLINK_SUBMIT_BACKPRESSURED) {
                TEST_ASSERT_NOT_EQUAL (0, retry_id);
                TEST_ASSERT_TRUE (requeued_waits.insert (retry_id).second);
                continue;
            }
            TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_OK, rc);
            const received_request_t req = recv_router_request (router_a2);
            send_router_reply (router_a2, req);
            continue;
        }
        TEST_ASSERT_EQUAL_INT (ZLINK_COMPLETION_REQUEST, c.kind);
        TEST_ASSERT_EQUAL_INT (ZLINK_REQUEST_OK, c.request_result);
        zlink_completion_close (&c);
        ++completed_on_a2;
    }
    TEST_ASSERT_EQUAL_UINT64 (parked_count, next_initial);
    TEST_ASSERT_TRUE (requeued_waits.empty ());

    // Phase 3: Close DEALER directly while correlation waiters are still parked.
    zlink_completion_id_t close_hold_id = 0;
    TEST_ASSERT_EQUAL_INT (
      ZLINK_SUBMIT_OK,
      submit_request (dealer, kSaturatePayloadBytes, kRequestTimeoutMs, NULL,
                      &close_hold_id));
    (void) recv_router_request (router_a2);
    for (size_t i = 0; i != parked_count; ++i) {
        zlink_completion_id_t id = 0;
        TEST_ASSERT_EQUAL_INT (
          ZLINK_SUBMIT_BACKPRESSURED,
          submit_request (dealer, kSaturatePayloadBytes, kRequestTimeoutMs,
                          NULL, &id));
    }

    zlink_close (g_monitor);
    g_monitor = NULL;
    test_context_socket_close (dealer);
    test_context_socket_close (router_a2);
}

// Test 4: Multiple sender threads submitting requests concurrently while pipes
// repeatedly block and unblock; all requests complete with condition waits.
void test_multithreaded_dealer_requests_complete_under_block_unblock ()
{
    void *const router_a = test_context_socket (ZLINK_SOCKET_ROUTER);
    void *const router_b = test_context_socket (ZLINK_SOCKET_ROUTER);
    void *const dealer = test_context_socket (ZLINK_SOCKET_DEALER);
    set_int_opt (router_a, ZLINK_OPT_RCVTIMEO, kWaitMs);
    set_int_opt (router_b, ZLINK_OPT_RCVTIMEO, kWaitMs);
    set_int_opt (dealer, ZLINK_OPT_RCVTIMEO, kWaitMs);
    set_u64_opt (dealer, ZLINK_OPT_SNDHWM, 40960u);
    set_u64_opt (router_a, ZLINK_OPT_RCVHWM, 40960u);
    set_u64_opt (router_b, ZLINK_OPT_RCVHWM, 40960u);
    set_router_weight (router_a, 100);
    set_router_weight (router_b, 100);

    zlink_socket_monitor_open_options_t mon_opts;
    memset (&mon_opts, 0, sizeof (mon_opts));
    mon_opts.events = ZLINK_EVENT_CONNECTION_READY;
    g_monitor = zlink_socket_monitor_open (dealer, &mon_opts);
    void *const monitor = g_monitor;
    TEST_ASSERT_NOT_NULL (monitor);

    const char *const ep_a = "inproc://corr-wait-mt-a";
    const char *const ep_b = "inproc://corr-wait-mt-b";
    TEST_ASSERT_EQUAL_INT (ZLINK_BIND_OK, zlink_bind (router_a, ep_a));
    TEST_ASSERT_EQUAL_INT (ZLINK_BIND_OK, zlink_bind (router_b, ep_b));
    TEST_ASSERT_EQUAL_INT (ZLINK_CONNECT_OK, zlink_connect (dealer, ep_a));
    TEST_ASSERT_EQUAL_INT (ZLINK_CONNECT_OK, zlink_connect (dealer, ep_b));
    wait_monitor_events (monitor, ZLINK_EVENT_CONNECTION_READY, 2,
                         {dealer, router_a, router_b});
    zlink_close (g_monitor);
    g_monitor = NULL;

    const size_t kSenderThreads = 4;
    const size_t kRequestsPerSender = 64;
    const size_t kTotalRequests = kSenderThreads * kRequestsPerSender;

    struct sender_slot_t
    {
        sender_slot_t () :
            completed_id (0),
            completed_kind (ZLINK_COMPLETION_REQUEST),
            request_result (ZLINK_REQUEST_INTERNAL_ERROR),
            send_result (ZLINK_SEND_NOT_CONNECTED)
        {
        }
        zlink_completion_id_t completed_id;
        zlink_completion_kind_t completed_kind;
        zlink_request_result_t request_result;
        zlink_send_complete_result_t send_result;
    };

    struct coord_t
    {
        std::mutex mu;
        std::condition_variable cv;
        size_t in_flight = 0;
        size_t waiting_tokens = 0;
        size_t active_senders = kSenderThreads;
        size_t completed = 0;
        size_t total_backpressured = 0;
        bool failed = false;
    } coord;

    sender_slot_t slots[kSenderThreads];

    // Dedicated completion-pump thread dispatches completions to sender slots.
    std::thread pump_thread ([&] () {
        size_t request_completions = 0;
        while (request_completions < kTotalRequests) {
            zlink_completion_t c;
            init_completion (&c);
            const zlink_recv_result_t r =
              zlink_completion_recv (dealer, &c, ZLINK_RECV_FLAGS_NONE);
            if (r != ZLINK_RECV_OK) {
                std::lock_guard<std::mutex> lk (coord.mu);
                coord.failed = true;
                coord.cv.notify_all ();
                return;
            }
            sender_slot_t *const slot =
              static_cast<sender_slot_t *> (c.user_context);
            {
                std::lock_guard<std::mutex> lk (coord.mu);
                slot->completed_id = c.completion_id;
                slot->completed_kind = c.kind;
                slot->request_result = c.request_result;
                slot->send_result = c.send_result;
                if (c.kind == ZLINK_COMPLETION_REQUEST)
                    ++request_completions;
                coord.cv.notify_all ();
            }
            zlink_completion_close (&c);
        }
    });

    // Responder thread polls both ROUTERs and holds waves until senders hit
    // backpressure (or all active senders are in-flight), toggling B's weight.
    std::thread responder_thread ([&] () {
        size_t replied = 0;
        size_t wave = 0;
        while (replied < kTotalRequests) {
            zlink_pollitem_t items[2] = {
              {router_a, 0, ZLINK_POLLIN, 0},
              {router_b, 0, ZLINK_POLLIN, 0}};
            zlink_config_result_t err = ZLINK_CONFIG_OK;
            const int rc = zlink_poll (items, 2, 50, &err);
            if (err != ZLINK_CONFIG_OK) {
                std::lock_guard<std::mutex> lk (coord.mu);
                coord.failed = true;
                coord.cv.notify_all ();
                return;
            }
            if (rc <= 0) {
                std::lock_guard<std::mutex> lk (coord.mu);
                if (coord.failed)
                    return;
                continue;
            }

            std::vector<std::pair<void *, received_request_t> > batch;
            for (int r = 0; r != 2; ++r) {
                if ((items[r].revents & ZLINK_POLLIN) == 0)
                    continue;
                void *const sock = r == 0 ? router_a : router_b;
                for (;;) {
                    zlink_msg_t part;
                    const zlink_routing_id_t *source = NULL;
                    zlink_reply_token_t token = 0;
                    size_t count = 0;
                    const zlink_recv_result_t rr = zlink_router_recv (
                      sock, &source, &token, &part, 1, &count,
                      ZLINK_RECV_FLAGS_DONTWAIT);
                    if (rr == ZLINK_RECV_NO_DATA)
                        break;
                    if (rr != ZLINK_RECV_OK || count != 1 || !source
                        || token == 0) {
                        std::lock_guard<std::mutex> lk (coord.mu);
                        coord.failed = true;
                        coord.cv.notify_all ();
                        return;
                    }
                    received_request_t req;
                    req.source = *source;
                    req.token = token;
                    zlink_msg_close (&part);
                    batch.push_back (std::make_pair (sock, req));
                }
            }
            if (batch.empty ())
                continue;

            // Condition wait: let concurrent senders pile into correlation_waits
            // before releasing the wave (never blocks when all active senders
            // are already in-flight).
            {
                std::unique_lock<std::mutex> lk (coord.mu);
                coord.cv.wait (lk, [&] () {
                    return coord.failed || coord.waiting_tokens > 0
                           || (coord.in_flight + coord.waiting_tokens
                               >= coord.active_senders)
                           || coord.active_senders == 0;
                });
                if (coord.failed)
                    return;
            }

            if ((++wave % 4) == 0)
                set_router_weight (router_b, (wave % 8) == 0 ? 100 : 0);

            for (size_t i = 0; i != batch.size (); ++i) {
                send_router_reply (batch[i].first, batch[i].second);
                ++replied;
            }
        }
    });

    std::vector<std::thread> senders;
    senders.reserve (kSenderThreads);
    for (size_t t = 0; t != kSenderThreads; ++t) {
        senders.emplace_back ([&, t] () {
            sender_slot_t &slot = slots[t];
            for (size_t n = 0; n != kRequestsPerSender; ++n) {
                for (;;) {
                    zlink_completion_id_t id = 0;
                    const zlink_submit_result_t rc = submit_request (
                      dealer, kWavePayloadBytes, kRequestTimeoutMs, &slot, &id);
                    if ((rc != ZLINK_SUBMIT_OK
                         && rc != ZLINK_SUBMIT_BACKPRESSURED)
                        || id == 0) {
                        std::lock_guard<std::mutex> lk (coord.mu);
                        coord.failed = true;
                        coord.cv.notify_all ();
                        return;
                    }
                    const bool is_wait = (rc == ZLINK_SUBMIT_BACKPRESSURED);
                    std::unique_lock<std::mutex> lk (coord.mu);
                    if (is_wait)
                        ++coord.total_backpressured;
                    const bool already_done = (slot.completed_id == id);
                    if (!already_done) {
                        if (is_wait)
                            ++coord.waiting_tokens;
                        else
                            ++coord.in_flight;
                        coord.cv.notify_all ();
                        coord.cv.wait (lk, [&] () {
                            return coord.failed || slot.completed_id == id;
                        });
                        if (is_wait)
                            --coord.waiting_tokens;
                        else
                            --coord.in_flight;
                    }
                    if (coord.failed)
                        return;
                    const zlink_completion_kind_t kind = slot.completed_kind;
                    const zlink_request_result_t req_res = slot.request_result;
                    const zlink_send_complete_result_t send_res =
                      slot.send_result;
                    slot.completed_id = 0;
                    if (kind == ZLINK_COMPLETION_REQUEST) {
                        ++coord.completed;
                        coord.cv.notify_all ();
                        if (req_res != ZLINK_REQUEST_OK) {
                            coord.failed = true;
                            coord.cv.notify_all ();
                            return;
                        }
                        break;
                    }
                    coord.cv.notify_all ();
                    if (send_res != ZLINK_SEND_ADMITTED) {
                        coord.failed = true;
                        coord.cv.notify_all ();
                        return;
                    }
                }
            }
            std::lock_guard<std::mutex> lk (coord.mu);
            --coord.active_senders;
            coord.cv.notify_all ();
        });
    }

    for (size_t t = 0; t != senders.size (); ++t)
        senders[t].join ();
    responder_thread.join ();
    pump_thread.join ();

    TEST_ASSERT_FALSE (coord.failed);
    TEST_ASSERT_EQUAL_UINT64 (kTotalRequests, coord.completed);
    TEST_ASSERT_GREATER_THAN_UINT64 (0, coord.total_backpressured);

    test_context_socket_close (dealer);
    test_context_socket_close (router_a);
    test_context_socket_close (router_b);
}

// Test 5: With P=64 refusing pipes per waiter, per-waiter link+unlink work
// scales linearly O(P) and per-pipe lookup stays O(1).
void test_multi_pipe_link_unlink_work_scales_linearly_with_pipes ()
{
    const size_t kPipeCount = 64;
    const size_t kWaiterBatch = 32;

    // 5a: Queue-level O(P) link/unlink + O(1) lookup with P=64 distinct pipes
    // (32 socket pairs => 64 sockets, 64 distinct pipe_t endpoints).
    {
        const size_t kPairCount = kPipeCount / 2;
        std::vector<void *> sockets;
        std::vector<contract_socket_pair_t *> pairs;
        std::vector<zlink::pipe_t *> pipes;
        sockets.reserve (kPairCount * 2);
        pairs.reserve (kPairCount);
        pipes.reserve (kPipeCount);
        for (size_t i = 0; i != kPairCount; ++i) {
            void *const s1 = test_context_socket (ZLINK_SOCKET_PAIR);
            void *const s2 = test_context_socket (ZLINK_SOCKET_PAIR);
            sockets.push_back (s1);
            sockets.push_back (s2);
            contract_socket_pair_t *const pair =
              new contract_socket_pair_t (s1, s2, 0);
            pairs.push_back (pair);
            pipes.push_back (pair->application[0]);
            pipes.push_back (pair->application[1]);
        }

        zlink::socket_completion::queue_state_t state;
        std::vector<zlink::socket_completion::reservation_t *> reservations;
        reservations.reserve (kWaiterBatch);

        zlink::socket_completion::test_reset_correlation_waiter_scan_counts ();
        for (size_t w = 0; w != kWaiterBatch; ++w) {
            zlink::socket_completion::request_writable_wait_t wait =
              make_wait_for_pipes (pipes);
            zlink::socket_completion::reservation_t *res = NULL;
            zlink_completion_id_t id = 0;
            bool published = false;
            TEST_ASSERT_SUCCESS_ERRNO (
              zlink::socket_completion::reserve_writable_wait (
                &state, NULL, NULL, &res, &id, &wait, &published, 1024));
            TEST_ASSERT_FALSE (published);
            reservations.push_back (res);
        }
        const uint64_t link_ops =
          zlink::socket_completion::test_correlation_wait_pipe_op_count ();
        TEST_ASSERT_EQUAL_UINT64 (kPipeCount,
                                  state.correlation_wait_pipe_counts.size ());

        // O(1) per-pipe lookup across 100 calls even with P=64 pipes in table.
        zlink::socket_completion::test_reset_correlation_waiter_scan_counts ();
        for (size_t i = 0; i != 100; ++i) {
            TEST_ASSERT_EQUAL_INT (
              0,
              zlink::socket_completion::publish_correlation_waiters_for_other_pipe (
                &state, make_room (pipes[i % kPipeCount]), UINT64_MAX));
        }
        const uint64_t lookup_ops =
          zlink::socket_completion::test_correlation_wait_pipe_op_count ();
        TEST_ASSERT_EQUAL_UINT64 (
          0, zlink::socket_completion::test_other_pipe_waiter_visit_count ());
        // Hash lookup does ~1 key comparison per call (O(1)), far below P=64.
        TEST_ASSERT_LESS_OR_EQUAL_UINT64 (400, lookup_ops);

        zlink::socket_completion::test_reset_correlation_waiter_scan_counts ();
        for (size_t w = 0; w != kWaiterBatch; ++w)
            zlink::socket_completion::release (&state, reservations[w]);
        const uint64_t unlink_ops =
          zlink::socket_completion::test_correlation_wait_pipe_op_count ();
        TEST_ASSERT_EQUAL_UINT64 (0, state.unrouted_correlation_waits);
        TEST_ASSERT_TRUE (state.correlation_wait_pipe_counts.empty ());

        const uint64_t ops_per_waiter =
          (link_ops + unlink_ops) / kWaiterBatch;
        printf (
          "queue_multi_pipe P=%zu waiters=%zu link_ops=%llu unlink_ops=%llu "
          "ops_per_waiter=%llu lookup_100_ops=%llu\n",
          kPipeCount, kWaiterBatch,
          static_cast<unsigned long long> (link_ops),
          static_cast<unsigned long long> (unlink_ops),
          static_cast<unsigned long long> (ops_per_waiter),
          static_cast<unsigned long long> (lookup_ops));
        // O(P): ~4*P ops per waiter (link + unlink); O(P^2) would exceed 4096.
        TEST_ASSERT_LESS_OR_EQUAL_UINT64 (8 * kPipeCount, ops_per_waiter);

        for (size_t i = 0; i != pairs.size (); ++i)
            delete pairs[i];
        for (size_t i = 0; i != sockets.size (); ++i)
            test_context_socket_close (sockets[i]);
    }

    // 5b: Public API DEALER + 64 ROUTERs all refusing every waiter.
    {
        void *const dealer = test_context_socket (ZLINK_SOCKET_DEALER);
        set_int_opt (dealer, ZLINK_OPT_RCVTIMEO, kWaitMs);

        zlink_socket_monitor_open_options_t mon_opts;
        memset (&mon_opts, 0, sizeof (mon_opts));
        mon_opts.events = ZLINK_EVENT_CONNECTION_READY;
        g_monitor = zlink_socket_monitor_open (dealer, &mon_opts);
        void *const monitor = g_monitor;
        TEST_ASSERT_NOT_NULL (monitor);

        std::vector<void *> routers;
        routers.reserve (kPipeCount);
        for (size_t i = 0; i != kPipeCount; ++i) {
            void *const r = test_context_socket (ZLINK_SOCKET_ROUTER);
            set_int_opt (r, ZLINK_OPT_RCVTIMEO, kWaitMs);
            set_router_weight (r, 100);
            char ep[64];
            snprintf (ep, sizeof (ep), "inproc://corr-wait-64r-%zu", i);
            TEST_ASSERT_EQUAL_INT (ZLINK_BIND_OK, zlink_bind (r, ep));
            TEST_ASSERT_EQUAL_INT (ZLINK_CONNECT_OK, zlink_connect (dealer, ep));
            routers.push_back (r);
        }
        std::vector<void *> pump_sockets;
        pump_sockets.reserve (kPipeCount + 1);
        pump_sockets.push_back (dealer);
        for (size_t i = 0; i != kPipeCount; ++i)
            pump_sockets.push_back (routers[i]);
        wait_monitor_events (monitor, ZLINK_EVENT_CONNECTION_READY, kPipeCount,
                             pump_sockets);

        // Saturate all 64 ROUTER pipes (equal weights => 1 request per pipe).
        for (size_t i = 0; i != kPipeCount; ++i) {
            zlink_completion_id_t id = 0;
            TEST_ASSERT_EQUAL_INT (
              ZLINK_SUBMIT_OK,
              submit_request (dealer, kSaturatePayloadBytes, kRequestTimeoutMs,
                              NULL, &id));
        }
        for (size_t i = 0; i != kPipeCount; ++i)
            (void) recv_router_request (routers[i]);

        const size_t kPublicWaiters = 16;
        zlink::socket_completion::test_reset_correlation_waiter_scan_counts ();
        for (size_t w = 0; w != kPublicWaiters; ++w) {
            zlink_completion_id_t id = 0;
            TEST_ASSERT_EQUAL_INT (
              ZLINK_SUBMIT_BACKPRESSURED,
              submit_request (dealer, kSaturatePayloadBytes, kRequestTimeoutMs,
                              NULL, &id));
            TEST_ASSERT_NOT_EQUAL (0, id);
        }
        const uint64_t link_ops =
          zlink::socket_completion::test_correlation_wait_pipe_op_count ();

        zlink_close (g_monitor);
        g_monitor = NULL;
        test_context_socket_close (dealer);
        const uint64_t total_ops =
          zlink::socket_completion::test_correlation_wait_pipe_op_count ();
        const uint64_t ops_per_waiter = total_ops / kPublicWaiters;
        printf (
          "dealer_64_routers waiters=%zu link_ops=%llu total_ops=%llu "
          "ops_per_waiter=%llu\n",
          kPublicWaiters, static_cast<unsigned long long> (link_ops),
          static_cast<unsigned long long> (total_ops),
          static_cast<unsigned long long> (ops_per_waiter));
        // Each waiter was refused by all 64 pipes: link+unlink must stay O(P).
        TEST_ASSERT_GREATER_OR_EQUAL_UINT64 (2 * kPipeCount, ops_per_waiter);
        TEST_ASSERT_LESS_OR_EQUAL_UINT64 (8 * kPipeCount, ops_per_waiter);

        for (size_t i = 0; i != routers.size (); ++i)
            test_context_socket_close (routers[i]);
    }
}

int main ()
{
    setvbuf (stdout, NULL, _IONBF, 0);
    UNITY_BEGIN ();
    RUN_TEST (test_queue_other_pipe_scan_does_not_scale_with_waiter_count);
    RUN_TEST (test_dealer_single_pipe_writable_does_not_scan_refused_waiters);
    RUN_TEST (test_queue_two_pipes_fifo_and_room_budget);
    RUN_TEST (test_dealer_two_pipes_wakes_within_pipe_b_room);
    RUN_TEST (test_queue_cancel_and_close_keep_counts_exact);
    RUN_TEST (test_dealer_timeout_reconnect_and_close_preserve_wakes);
    RUN_TEST (test_multithreaded_dealer_requests_complete_under_block_unblock);
    RUN_TEST (test_multi_pipe_link_unlink_work_scales_linearly_with_pipes);
    return UNITY_END ();
}
