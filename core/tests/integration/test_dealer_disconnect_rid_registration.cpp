/* SPDX-License-Identifier: MPL-2.0 */
// On a DEALER, zlink_disconnect_rid ends the present connection and keeps the
// connect registration: the address is dialled again, a waiting send is told
// that there is room, and a later send reaches the peer. zlink_disconnect
// removes the registration: waiting tokens and blocking sends/requests share
// the whole candidate set (connected peers plus registered connect addresses),
// do not get NOT_FOUND while another candidate remains (including one that is
// still connecting or reconnecting), move to another candidate when room opens
// there, and end with NOT_FOUND once the last candidate is removed.
#include "testutil.hpp"
#include "testutil_unity.hpp"

#ifdef ZLINK_BUILD_TESTS
#include "api/socket/socket_api_internal.hpp"
#endif

#include <atomic>
#include <chrono>
#include <errno.h>
#include <initializer_list>
#include <stdio.h>
#include <string.h>
#include <thread>

static void *monitor = NULL;

void setUp ()
{
    setup_test_context ();
}

void tearDown ()
{
    if (monitor) {
        zlink_close (monitor);
        monitor = NULL;
    }
    teardown_test_context ();
}

namespace
{
typedef std::chrono::steady_clock clock_type;
const size_t payload_size = 64 * 1024;
const uint64_t hwm_bytes = 4 * payload_size;
const int wait_ms = 5000;
const int settle_ms = 300;
const int keep_alive_ms = 250;

// Takes what the ROUTER has. Tells whether a message that starts with mark_ was in it.
bool received (void *router_, char mark_)
{
    bool found = false;
    for (;;) {
        zlink_msg_t part;
        TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, zlink_msg_init (&part));
        const zlink_routing_id_t *rid = NULL;
        zlink_reply_token_t token = 0;
        size_t count = 0;
        const bool ok = zlink_router_recv (router_, &rid, &token, &part, 1, &count,
                                           ZLINK_RECV_FLAGS_DONTWAIT)
                        == ZLINK_RECV_OK;
        if (ok && zlink_msg_size (&part) != 0
            && *static_cast<char *> (zlink_msg_data (&part)) == mark_)
            found = true;
        zlink_msg_close (&part);
        if (!ok)
            return found;
    }
}

// Waits for the DEALER's next ready edge. The ROUTER reads meanwhile when given.
void wait_ready_edge (void *reading_router_)
{
    const clock_type::time_point deadline =
      clock_type::now () + std::chrono::milliseconds (wait_ms);
    while (clock_type::now () < deadline) {
        if (reading_router_)
            (void) received (reading_router_, 0);
        zlink_pollitem_t item = {monitor, 0, ZLINK_POLLIN, 0};
        zlink_config_result_t error = ZLINK_CONFIG_OK;
        TEST_ASSERT_GREATER_OR_EQUAL_INT (0, zlink_poll (&item, 1, 10, &error));
        TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, error);
        for (;;) {
            zlink_monitor_event_t event = {};
            const zlink_recv_result_t rc =
              zlink_socket_monitor_recv (monitor, &event, ZLINK_RECV_FLAGS_DONTWAIT);
            if (rc == ZLINK_RECV_NO_DATA)
                break;
            TEST_ASSERT_EQUAL_INT (ZLINK_RECV_OK, rc);
            if (event.event == ZLINK_EVENT_CONNECTION_READY
                && (event.flags & ZLINK_MONITOR_EVENT_FLAG_CONNECTION_READY_EDGE))
                return;
        }
    }
    TEST_FAIL_MESSAGE ("the connection did not become ready");
}

void wait_ready_and_paused (int expected_ready_, int expected_paused_)
{
    int ready_count = 0;
    int paused_count = 0;
    const clock_type::time_point deadline =
      clock_type::now () + std::chrono::milliseconds (wait_ms);
    while ((ready_count < expected_ready_ || paused_count < expected_paused_)
           && clock_type::now () < deadline) {
        zlink_pollitem_t item = {monitor, 0, ZLINK_POLLIN, 0};
        zlink_config_result_t error = ZLINK_CONFIG_OK;
        TEST_ASSERT_GREATER_OR_EQUAL_INT (0, zlink_poll (&item, 1, 10, &error));
        TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, error);
        for (;;) {
            zlink_monitor_event_t event = {};
            const zlink_recv_result_t rc =
              zlink_socket_monitor_recv (monitor, &event, ZLINK_RECV_FLAGS_DONTWAIT);
            if (rc == ZLINK_RECV_NO_DATA)
                break;
            TEST_ASSERT_EQUAL_INT (ZLINK_RECV_OK, rc);
            if (event.event == ZLINK_EVENT_CONNECTION_READY
                && (event.flags & ZLINK_MONITOR_EVENT_FLAG_CONNECTION_READY_EDGE))
                ++ready_count;
            if (event.event == ZLINK_EVENT_SEND_FLOW_PAUSED)
                ++paused_count;
        }
    }
    TEST_ASSERT_GREATER_OR_EQUAL_INT (expected_ready_, ready_count);
    TEST_ASSERT_GREATER_OR_EQUAL_INT (expected_paused_, paused_count);
}

bool wait_empty_target_waiters (void *dealer_, uint32_t expected_)
{
#ifdef ZLINK_BUILD_TESTS
    zlink::socket_base_t *const socket = as_socket_handle (dealer_).socket;
    if (!socket)
        return false;
    const clock_type::time_point deadline =
      clock_type::now () + std::chrono::milliseconds (wait_ms);
    while (clock_type::now () < deadline) {
        if (socket->test_empty_target_blocking_send_waiter_count () >= expected_)
            return true;
        std::this_thread::sleep_for (std::chrono::milliseconds (1));
    }
    return false;
#else
    LIBZLINK_UNUSED (dealer_);
    LIBZLINK_UNUSED (expected_);
    return true;
#endif
}

zlink_submit_result_t send_payload (void *dealer_,
                                    char mark_,
                                    zlink_send_flags_t flags_,
                                    void *context_,
                                    zlink_completion_id_t *id_out_ = NULL)
{
    zlink_msg_t part;
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, zlink_msg_init_size (&part, payload_size));
    memset (zlink_msg_data (&part), mark_, payload_size);
    zlink_completion_id_t id = 0;
    const zlink_submit_result_t rc = zlink_send (dealer_, &part, 1, flags_, context_, &id);
    if (id_out_)
        *id_out_ = id;
    zlink_msg_close (&part);
    return rc;
}

zlink_submit_result_t request_payload (void *dealer_,
                                       char mark_,
                                       zlink_send_flags_t flags_,
                                       void *context_,
                                       zlink_completion_id_t *id_out_ = NULL)
{
    zlink_msg_t part;
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, zlink_msg_init_size (&part, 16));
    memset (zlink_msg_data (&part), mark_, 16);
    zlink_completion_id_t id = 0;
    const zlink_submit_result_t rc =
      zlink_request (dealer_, NULL, &part, 1, flags_, wait_ms, context_, &id);
    if (id_out_)
        *id_out_ = id;
    zlink_msg_close (&part);
    return rc;
}

// Waits until a message that starts with mark_ has reached the ROUTER.
void wait_received (void *router_, char mark_)
{
    const clock_type::time_point deadline =
      clock_type::now () + std::chrono::milliseconds (wait_ms);
    while (clock_type::now () < deadline) {
        if (received (router_, mark_))
            return;
        std::this_thread::sleep_for (std::chrono::milliseconds (1));
    }
    TEST_FAIL_MESSAGE ("the marked message did not arrive");
}

// Waits until both marks have reached the ROUTER in any order.
void wait_received_pair (void *router_, char mark_a_, char mark_b_)
{
    bool got_a = false;
    bool got_b = false;
    const clock_type::time_point deadline =
      clock_type::now () + std::chrono::milliseconds (wait_ms);
    while ((!got_a || !got_b) && clock_type::now () < deadline) {
        for (;;) {
            zlink_msg_t part;
            TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, zlink_msg_init (&part));
            const zlink_routing_id_t *rid = NULL;
            zlink_reply_token_t token = 0;
            size_t count = 0;
            const bool ok = zlink_router_recv (router_, &rid, &token, &part, 1, &count,
                                               ZLINK_RECV_FLAGS_DONTWAIT)
                            == ZLINK_RECV_OK;
            if (ok && zlink_msg_size (&part) != 0) {
                const char c = *static_cast<char *> (zlink_msg_data (&part));
                if (c == mark_a_)
                    got_a = true;
                if (c == mark_b_)
                    got_b = true;
            }
            zlink_msg_close (&part);
            if (!ok)
                break;
        }
        if (!got_a || !got_b)
            std::this_thread::sleep_for (std::chrono::milliseconds (1));
    }
    TEST_ASSERT_TRUE (got_a);
    TEST_ASSERT_TRUE (got_b);
}

// Sends marked messages until one reaches the ROUTER.
void send_until_received (void *dealer_, void *router_, char mark_)
{
    const clock_type::time_point deadline =
      clock_type::now () + std::chrono::milliseconds (wait_ms);
    while (clock_type::now () < deadline) {
        (void) send_payload (dealer_, mark_, ZLINK_SEND_FLAGS_DONTWAIT, NULL);
        if (received (router_, mark_))
            return;
        std::this_thread::sleep_for (std::chrono::milliseconds (1));
    }
    TEST_FAIL_MESSAGE ("the marked message did not arrive");
}

// Waits up to timeout_ms_ for one completion record. Returns false when none came.
bool take_record (void *dealer_, int timeout_ms_, zlink_completion_t *completion_)
{
    void *poller = zlink_poller_new ();
    TEST_ASSERT_NOT_NULL (poller);
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK,
                           zlink_poller_add (poller, dealer_, NULL, ZLINK_POLLCOMPLETION));
    zlink_poller_event_t event = {};
    zlink_config_result_t error = ZLINK_CONFIG_OK;
    const int ready = zlink_poller_wait (poller, &event, 1, timeout_ms_, &error);
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, error);
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, zlink_poller_remove (poller, dealer_));
    TEST_ASSERT_EQUAL_INT (ZLINK_CLOSE_OK, zlink_poller_destroy (&poller));
    if (ready != 1)
        return false;
    memset (completion_, 0, sizeof (*completion_));
    completion_->struct_size = sizeof (*completion_);
    TEST_ASSERT_EQUAL_INT (
      ZLINK_RECV_OK, zlink_completion_recv (dealer_, completion_, ZLINK_RECV_FLAGS_DONTWAIT));
    return true;
}

void configure_dealer (void *dealer_)
{
    const int reconnect_ivl = 20;
    const int linger = 0;
    const int sndtimeo = -1;
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, zlink_set_routing_id (dealer_, "source", 6));
    TEST_ASSERT_EQUAL_INT (
      ZLINK_CONFIG_OK, zlink_set_option (dealer_, ZLINK_OPT_SNDHWM, &hwm_bytes, sizeof (hwm_bytes)));
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK,
                           zlink_set_option (dealer_, ZLINK_OPT_RECONNECT_IVL, &reconnect_ivl,
                                             sizeof (reconnect_ivl)));
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK,
                           zlink_set_option (dealer_, ZLINK_OPT_LINGER, &linger, sizeof (linger)));
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, zlink_set_option (dealer_, ZLINK_OPT_RCVTIMEO,
                                                              &wait_ms, sizeof (wait_ms)));
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, zlink_set_option (dealer_, ZLINK_OPT_SNDTIMEO,
                                                              &sndtimeo, sizeof (sndtimeo)));
}

void configure_router (void *router_, const char *rid_)
{
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK,
                           zlink_set_routing_id (router_, rid_, strlen (rid_)));
    TEST_ASSERT_EQUAL_INT (
      ZLINK_CONFIG_OK, zlink_set_option (router_, ZLINK_OPT_RCVHWM, &hwm_bytes, sizeof (hwm_bytes)));
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, zlink_set_option (router_, ZLINK_OPT_RCVTIMEO,
                                                              &wait_ms, sizeof (wait_ms)));
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, zlink_set_option (router_, ZLINK_OPT_SNDTIMEO,
                                                              &wait_ms, sizeof (wait_ms)));
}

void run_single_case (bool tcp_, bool by_rid_)
{
    void *router = test_context_socket (ZLINK_SOCKET_ROUTER);
    void *dealer = test_context_socket (ZLINK_SOCKET_DEALER);
    configure_router (router, "target");
    configure_dealer (dealer);
    zlink_socket_monitor_open_options_t options = {};
    options.events = ZLINK_EVENT_CONNECTION_READY;
    monitor = zlink_socket_monitor_open (dealer, &options);
    TEST_ASSERT_NOT_NULL (monitor);
    char endpoint[256];
    if (tcp_)
        bind_loopback_ipv4 (router, endpoint, sizeof (endpoint));
    else {
        snprintf (endpoint, sizeof (endpoint), "inproc://dealer-rid-registration-%d", by_rid_);
        TEST_ASSERT_EQUAL_INT (ZLINK_BIND_OK, zlink_bind (router, endpoint));
    }
    TEST_ASSERT_EQUAL_INT (ZLINK_CONNECT_OK, zlink_connect (dealer, endpoint));
    wait_ready_edge (NULL);
    TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_OK,
                           send_payload (dealer, 'p', ZLINK_SEND_FLAGS_NONE, NULL));
    wait_received (router, 'p');

    // Fill until a send parks a wait token and stays waiting.
    int context = 0;
    zlink_completion_id_t wait_id = 0;
    for (int sent = 0;; ++sent) {
        TEST_ASSERT_LESS_THAN_INT (100000, sent);
        const zlink_submit_result_t rc =
          send_payload (dealer, 'f', ZLINK_SEND_FLAGS_DONTWAIT, &context, &wait_id);
        if (rc == ZLINK_SUBMIT_OK)
            continue;
        TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_BACKPRESSURED, rc);
        TEST_ASSERT_NOT_EQUAL (0, wait_id);
        zlink_completion_t woken;
        if (!take_record (dealer, settle_ms, &woken))
            break;
        TEST_ASSERT_EQUAL_INT (ZLINK_COMPLETION_WRITABLE, woken.kind);
        TEST_ASSERT_EQUAL_INT (ZLINK_SEND_ADMITTED, woken.send_result);
        zlink_completion_close (&woken);
    }

    zlink_routing_id_t target = {};
    target.size = 6;
    memcpy (target.data, "target", 6);
    TEST_ASSERT_EQUAL_INT (ZLINK_CONNECT_OK, by_rid_ ? zlink_disconnect_rid (dealer, &target)
                                                    : zlink_disconnect (dealer, endpoint));
    if (by_rid_)
        // A tcp connection first writes accepted output, so the peer reads from here on.
        wait_ready_edge (tcp_ ? router : NULL);

    zlink_completion_t completion;
    TEST_ASSERT_TRUE (take_record (dealer, wait_ms, &completion));
    TEST_ASSERT_EQUAL_INT (ZLINK_COMPLETION_WRITABLE, completion.kind);
    TEST_ASSERT_EQUAL_UINT64 (wait_id, completion.completion_id);
    TEST_ASSERT_EQUAL_PTR (&context, completion.user_context);
    TEST_ASSERT_EQUAL_INT (by_rid_ ? ZLINK_SEND_ADMITTED : ZLINK_SEND_NOT_FOUND,
                           completion.send_result);
    TEST_ASSERT_EQUAL_INT (by_rid_ ? 0 : ENOENT, completion.send_terminal_errno);
    TEST_ASSERT_EQUAL_UINT (0, completion.peer_rid.size);
    zlink_completion_close (&completion);

    if (by_rid_)
        send_until_received (dealer, router, 'a');

    TEST_ASSERT_EQUAL_INT (ZLINK_CLOSE_OK, zlink_close (monitor));
    monitor = NULL;
    test_context_socket_close_zero_linger (dealer);
    test_context_socket_close_zero_linger (router);
}

void run_two_active_candidates_case (bool tcp_, bool disconnect_first_)
{
    void *router1 = test_context_socket (ZLINK_SOCKET_ROUTER);
    void *router2 = test_context_socket (ZLINK_SOCKET_ROUTER);
    void *dealer = test_context_socket (ZLINK_SOCKET_DEALER);
    configure_router (router1, "peer-1");
    configure_router (router2, "peer-2");
    configure_dealer (dealer);

    zlink_socket_monitor_open_options_t options = {};
    options.events = ZLINK_EVENT_CONNECTION_READY | ZLINK_EVENT_SEND_FLOW_PAUSED;
    monitor = zlink_socket_monitor_open (dealer, &options);
    TEST_ASSERT_NOT_NULL (monitor);

    char endpoint1[256];
    char endpoint2[256];
    if (tcp_) {
        bind_loopback_ipv4 (router1, endpoint1, sizeof (endpoint1));
        bind_loopback_ipv4 (router2, endpoint2, sizeof (endpoint2));
    } else {
        snprintf (endpoint1, sizeof (endpoint1), "inproc://dealer-two-cand-%d-a",
                  disconnect_first_);
        snprintf (endpoint2, sizeof (endpoint2), "inproc://dealer-two-cand-%d-b",
                  disconnect_first_);
        TEST_ASSERT_EQUAL_INT (ZLINK_BIND_OK, zlink_bind (router1, endpoint1));
        TEST_ASSERT_EQUAL_INT (ZLINK_BIND_OK, zlink_bind (router2, endpoint2));
    }

    TEST_ASSERT_EQUAL_INT (ZLINK_CONNECT_OK, zlink_connect (dealer, endpoint1));
    TEST_ASSERT_EQUAL_INT (ZLINK_CONNECT_OK, zlink_connect (dealer, endpoint2));
    wait_ready_and_paused (2, 0);

    // Pause both peers before parking waits so attaching router2 cannot emit a wake.
    TEST_ASSERT_EQUAL_INT (
      ZLINK_CONFIG_OK, zlink_socket_set_receive_flow_state (router1, ZLINK_RECEIVE_FLOW_PAUSED));
    TEST_ASSERT_EQUAL_INT (
      ZLINK_CONFIG_OK, zlink_socket_set_receive_flow_state (router2, ZLINK_RECEIVE_FLOW_PAUSED));
    wait_ready_and_paused (0, 2);

    int token_context = 0;
    zlink_completion_id_t wait_id = 0;
    TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_BACKPRESSURED,
                           send_payload (dealer, 'w', ZLINK_SEND_FLAGS_DONTWAIT,
                                         &token_context, &wait_id));
    TEST_ASSERT_NOT_EQUAL (0, wait_id);

    std::atomic<bool> send_done (false);
    std::atomic<int> send_rc (ZLINK_SUBMIT_INTERNAL_ERROR);
    std::atomic<int> send_errno (0);
    std::thread blocking_sender ([&] () {
        errno = 0;
        const zlink_submit_result_t rc =
          send_payload (dealer, 'b', ZLINK_SEND_FLAGS_NONE, NULL);
        send_errno.store (zlink_errno (), std::memory_order_release);
        send_rc.store (rc, std::memory_order_release);
        send_done.store (true, std::memory_order_release);
    });

    std::atomic<bool> req_done (false);
    std::atomic<int> req_rc (ZLINK_SUBMIT_INTERNAL_ERROR);
    std::atomic<int> req_errno (0);
    int req_context = 0;
    std::thread blocking_requester ([&] () {
        errno = 0;
        const zlink_submit_result_t rc =
          request_payload (dealer, 'r', ZLINK_SEND_FLAGS_NONE, &req_context);
        req_errno.store (zlink_errno (), std::memory_order_release);
        req_rc.store (rc, std::memory_order_release);
        req_done.store (true, std::memory_order_release);
    });

    const bool waiters_registered = wait_empty_target_waiters (dealer, 2);

    if (disconnect_first_)
        TEST_ASSERT_EQUAL_INT (ZLINK_CONNECT_OK, zlink_disconnect (dealer, endpoint1));

    // Another candidate remains: none of the waits get NOT_FOUND.
    zlink_completion_t unexpected;
    const bool got_record_before_resume =
      take_record (dealer, keep_alive_ms, &unexpected);
    const bool send_done_before_resume = send_done.load (std::memory_order_acquire);
    const bool req_done_before_resume = req_done.load (std::memory_order_acquire);

    // Opening room on router2 admits all three waiters even while router1 is gone or paused.
    TEST_ASSERT_EQUAL_INT (
      ZLINK_CONFIG_OK, zlink_socket_set_receive_flow_state (router2, ZLINK_RECEIVE_FLOW_RUNNING));

    zlink_completion_t woken;
    const bool got_woken =
      !got_record_before_resume && take_record (dealer, wait_ms, &woken);
    if (got_record_before_resume)
        zlink_completion_close (&unexpected);

    const clock_type::time_point unblock_deadline =
      clock_type::now () + std::chrono::milliseconds (1000);
    while ((!send_done.load (std::memory_order_acquire)
            || !req_done.load (std::memory_order_acquire))
           && clock_type::now () < unblock_deadline)
        std::this_thread::sleep_for (std::chrono::milliseconds (5));
    const bool send_done_after_r2 = send_done.load (std::memory_order_acquire);
    const bool req_done_after_r2 = req_done.load (std::memory_order_acquire);

    // Avoid hanging on join if a waiter stayed pinned to router1.
    if (!send_done_after_r2 || !req_done_after_r2) {
        if (!disconnect_first_)
            (void) zlink_socket_set_receive_flow_state (router1, ZLINK_RECEIVE_FLOW_RUNNING);
        else {
            (void) zlink_close (monitor);
            monitor = NULL;
            test_context_socket_close_zero_linger (dealer);
            dealer = NULL;
        }
    }
    blocking_sender.join ();
    blocking_requester.join ();

    zlink_completion_t woken_copy = {};
    if (got_woken) {
        woken_copy = woken;
        zlink_completion_close (&woken);
    }

    if (dealer && send_done_after_r2 && req_done_after_r2)
        wait_received_pair (router2, 'b', 'r');
    if (monitor) {
        TEST_ASSERT_EQUAL_INT (ZLINK_CLOSE_OK, zlink_close (monitor));
        monitor = NULL;
    }
    if (dealer)
        test_context_socket_close_zero_linger (dealer);
    test_context_socket_close_zero_linger (router1);
    test_context_socket_close_zero_linger (router2);
    TEST_ASSERT_TRUE (waiters_registered);
    TEST_ASSERT_FALSE (got_record_before_resume);
    TEST_ASSERT_FALSE (send_done_before_resume);
    TEST_ASSERT_FALSE (req_done_before_resume);
    TEST_ASSERT_TRUE (got_woken);
    TEST_ASSERT_EQUAL_INT (ZLINK_COMPLETION_WRITABLE, woken_copy.kind);
    TEST_ASSERT_EQUAL_UINT64 (wait_id, woken_copy.completion_id);
    TEST_ASSERT_EQUAL_PTR (&token_context, woken_copy.user_context);
    TEST_ASSERT_EQUAL_INT (ZLINK_SEND_ADMITTED, woken_copy.send_result);
    TEST_ASSERT_EQUAL_INT (0, woken_copy.send_terminal_errno);
    TEST_ASSERT_TRUE (send_done_after_r2);
    TEST_ASSERT_TRUE (req_done_after_r2);
    TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_OK, send_rc.load (std::memory_order_acquire));
    TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_OK, req_rc.load (std::memory_order_acquire));
}

void run_reconnecting_second_candidate_case (bool tcp_)
{
    void *router1 = test_context_socket (ZLINK_SOCKET_ROUTER);
    void *dealer = test_context_socket (ZLINK_SOCKET_DEALER);
    configure_router (router1, "peer-1");
    configure_dealer (dealer);

    zlink_socket_monitor_open_options_t options = {};
    options.events = ZLINK_EVENT_CONNECTION_READY | ZLINK_EVENT_SEND_FLOW_PAUSED;
    monitor = zlink_socket_monitor_open (dealer, &options);
    TEST_ASSERT_NOT_NULL (monitor);

    char endpoint1[256];
    char endpoint2[256];
    if (tcp_) {
        bind_loopback_ipv4 (router1, endpoint1, sizeof (endpoint1));
        void *temp = test_context_socket (ZLINK_SOCKET_ROUTER);
        bind_loopback_ipv4 (temp, endpoint2, sizeof (endpoint2));
        test_context_socket_close_zero_linger (temp);
    } else {
        snprintf (endpoint1, sizeof (endpoint1), "inproc://dealer-reconn-a");
        snprintf (endpoint2, sizeof (endpoint2), "inproc://dealer-reconn-b");
        TEST_ASSERT_EQUAL_INT (ZLINK_BIND_OK, zlink_bind (router1, endpoint1));
    }

    TEST_ASSERT_EQUAL_INT (ZLINK_CONNECT_OK, zlink_connect (dealer, endpoint1));
    wait_ready_edge (NULL);
    TEST_ASSERT_EQUAL_INT (
      ZLINK_CONFIG_OK, zlink_socket_set_receive_flow_state (router1, ZLINK_RECEIVE_FLOW_PAUSED));
    wait_ready_and_paused (0, 1);

    // Park token, NONE send, and NONE request while only endpoint1 exists.
    int token_context = 0;
    zlink_completion_id_t wait_id = 0;
    TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_BACKPRESSURED,
                           send_payload (dealer, 'w', ZLINK_SEND_FLAGS_DONTWAIT,
                                         &token_context, &wait_id));
    TEST_ASSERT_NOT_EQUAL (0, wait_id);

    std::atomic<bool> send_done (false);
    std::atomic<int> send_rc (ZLINK_SUBMIT_INTERNAL_ERROR);
    std::atomic<int> send_errno (0);
    std::thread blocking_sender ([&] () {
        errno = 0;
        const zlink_submit_result_t rc =
          send_payload (dealer, 'b', ZLINK_SEND_FLAGS_NONE, NULL);
        send_errno.store (zlink_errno (), std::memory_order_release);
        send_rc.store (rc, std::memory_order_release);
        send_done.store (true, std::memory_order_release);
    });

    std::atomic<bool> req_done (false);
    std::atomic<int> req_rc (ZLINK_SUBMIT_INTERNAL_ERROR);
    std::atomic<int> req_errno (0);
    int req_context = 0;
    std::thread blocking_requester ([&] () {
        errno = 0;
        const zlink_submit_result_t rc =
          request_payload (dealer, 'r', ZLINK_SEND_FLAGS_NONE, &req_context);
        req_errno.store (zlink_errno (), std::memory_order_release);
        req_rc.store (rc, std::memory_order_release);
        req_done.store (true, std::memory_order_release);
    });

    const bool waiters_registered = wait_empty_target_waiters (dealer, 2);
    TEST_ASSERT_EQUAL_INT (ZLINK_CONNECT_OK, zlink_connect (dealer, endpoint2));
    TEST_ASSERT_EQUAL_INT (ZLINK_CONNECT_OK, zlink_disconnect (dealer, endpoint1));

    // Another candidate remains registered: none of the waits get NOT_FOUND.
    zlink_completion_t unexpected;
    const bool got_record_before_last =
      take_record (dealer, keep_alive_ms, &unexpected);
    const bool send_done_before_last = send_done.load (std::memory_order_acquire);
    const bool req_done_before_last = req_done.load (std::memory_order_acquire);

    // Removing the last candidate ends all three waits immediately with NOT_FOUND.
    TEST_ASSERT_EQUAL_INT (ZLINK_CONNECT_OK, zlink_disconnect (dealer, endpoint2));

    zlink_completion_t terminal;
    zlink_completion_t terminal_copy = {};
    const bool got_terminal =
      !got_record_before_last && take_record (dealer, wait_ms, &terminal);
    if (got_record_before_last)
        zlink_completion_close (&unexpected);
    if (got_terminal) {
        terminal_copy = terminal;
        zlink_completion_close (&terminal);
    }

    const clock_type::time_point end_deadline =
      clock_type::now () + std::chrono::milliseconds (1000);
    while ((!send_done.load (std::memory_order_acquire)
            || !req_done.load (std::memory_order_acquire))
           && clock_type::now () < end_deadline)
        std::this_thread::sleep_for (std::chrono::milliseconds (5));
    const bool send_done_after_last = send_done.load (std::memory_order_acquire);
    const bool req_done_after_last = req_done.load (std::memory_order_acquire);

    // Avoid hanging on join if a waiter did not wake after the last disconnect.
    if (!send_done_after_last || !req_done_after_last) {
        (void) zlink_close (monitor);
        monitor = NULL;
        test_context_socket_close_zero_linger (dealer);
        dealer = NULL;
    }
    blocking_sender.join ();
    blocking_requester.join ();

    if (monitor) {
        TEST_ASSERT_EQUAL_INT (ZLINK_CLOSE_OK, zlink_close (monitor));
        monitor = NULL;
    }
    if (dealer)
        test_context_socket_close_zero_linger (dealer);
    test_context_socket_close_zero_linger (router1);

    TEST_ASSERT_TRUE (waiters_registered);
    TEST_ASSERT_FALSE (got_record_before_last);
    TEST_ASSERT_FALSE (send_done_before_last);
    TEST_ASSERT_FALSE (req_done_before_last);
    TEST_ASSERT_TRUE (got_terminal);
    TEST_ASSERT_EQUAL_INT (ZLINK_COMPLETION_WRITABLE, terminal_copy.kind);
    TEST_ASSERT_EQUAL_UINT64 (wait_id, terminal_copy.completion_id);
    TEST_ASSERT_EQUAL_PTR (&token_context, terminal_copy.user_context);
    TEST_ASSERT_EQUAL_INT (ZLINK_SEND_NOT_FOUND, terminal_copy.send_result);
    TEST_ASSERT_EQUAL_INT (ENOENT, terminal_copy.send_terminal_errno);
    TEST_ASSERT_EQUAL_UINT (0, terminal_copy.peer_rid.size);
    TEST_ASSERT_TRUE (send_done_after_last);
    TEST_ASSERT_TRUE (req_done_after_last);
    TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_NOT_FOUND, send_rc.load (std::memory_order_acquire));
    TEST_ASSERT_EQUAL_INT (ENOENT, send_errno.load (std::memory_order_acquire));
    TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_NOT_FOUND, req_rc.load (std::memory_order_acquire));
    TEST_ASSERT_EQUAL_INT (ENOENT, req_errno.load (std::memory_order_acquire));
}

void run_accept_only_rid_disconnect_case (bool tcp_, bool two_peers_)
{
    void *dealer = test_context_socket (ZLINK_SOCKET_DEALER);
    void *router1 = test_context_socket (ZLINK_SOCKET_ROUTER);
    void *router2 = two_peers_ ? test_context_socket (ZLINK_SOCKET_ROUTER) : NULL;
    configure_dealer (dealer);
    const int no_reconnect = -1;
    configure_router (router1, "peer-1");
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK,
                           zlink_set_option (router1, ZLINK_OPT_RECONNECT_IVL,
                                             &no_reconnect, sizeof (no_reconnect)));
    if (router2) {
        configure_router (router2, "peer-2");
        TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK,
                               zlink_set_option (router2, ZLINK_OPT_RECONNECT_IVL,
                                                 &no_reconnect, sizeof (no_reconnect)));
    }

    zlink_socket_monitor_open_options_t options = {};
    options.events = ZLINK_EVENT_CONNECTION_READY | ZLINK_EVENT_SEND_FLOW_PAUSED;
    monitor = zlink_socket_monitor_open (dealer, &options);
    TEST_ASSERT_NOT_NULL (monitor);

    char endpoint[256];
    if (tcp_)
        bind_loopback_ipv4 (dealer, endpoint, sizeof (endpoint));
    else {
        snprintf (endpoint, sizeof (endpoint), "inproc://dealer-accept-only-rid-%d",
                  two_peers_ ? 2 : 1);
        TEST_ASSERT_EQUAL_INT (ZLINK_BIND_OK, zlink_bind (dealer, endpoint));
    }

    TEST_ASSERT_EQUAL_INT (ZLINK_CONNECT_OK, zlink_connect (router1, endpoint));
    if (router2)
        TEST_ASSERT_EQUAL_INT (ZLINK_CONNECT_OK, zlink_connect (router2, endpoint));
    wait_ready_and_paused (two_peers_ ? 2 : 1, 0);

    TEST_ASSERT_EQUAL_INT (
      ZLINK_CONFIG_OK, zlink_socket_set_receive_flow_state (router1, ZLINK_RECEIVE_FLOW_PAUSED));
    if (router2)
        TEST_ASSERT_EQUAL_INT (
          ZLINK_CONFIG_OK,
          zlink_socket_set_receive_flow_state (router2, ZLINK_RECEIVE_FLOW_PAUSED));
    wait_ready_and_paused (0, two_peers_ ? 2 : 1);

    int token_context = 0;
    zlink_completion_id_t wait_id = 0;
    TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_BACKPRESSURED,
                           send_payload (dealer, 'w', ZLINK_SEND_FLAGS_DONTWAIT,
                                         &token_context, &wait_id));
    TEST_ASSERT_NOT_EQUAL (0, wait_id);

    zlink_routing_id_t peer1_rid = {};
    peer1_rid.size = 6;
    memcpy (peer1_rid.data, "peer-1", 6);
    TEST_ASSERT_EQUAL_INT (ZLINK_CONNECT_OK, zlink_disconnect_rid (dealer, &peer1_rid));

    bool got_record_before_last = false;
    zlink_completion_t unexpected = {};
    if (two_peers_) {
        got_record_before_last = take_record (dealer, keep_alive_ms, &unexpected);
        if (got_record_before_last)
            zlink_completion_close (&unexpected);

        zlink_routing_id_t peer2_rid = {};
        peer2_rid.size = 6;
        memcpy (peer2_rid.data, "peer-2", 6);
        TEST_ASSERT_EQUAL_INT (ZLINK_CONNECT_OK, zlink_disconnect_rid (dealer, &peer2_rid));
    }

    zlink_completion_t terminal = {};
    const bool got_terminal =
      !got_record_before_last && take_record (dealer, wait_ms, &terminal);
    const zlink_completion_t terminal_copy = terminal;
    if (got_terminal)
        zlink_completion_close (&terminal);

    TEST_ASSERT_EQUAL_INT (ZLINK_CLOSE_OK, zlink_close (monitor));
    monitor = NULL;
    test_context_socket_close_zero_linger (dealer);
    test_context_socket_close_zero_linger (router1);
    if (router2)
        test_context_socket_close_zero_linger (router2);

    TEST_ASSERT_FALSE (got_record_before_last);
    TEST_ASSERT_TRUE (got_terminal);
    TEST_ASSERT_EQUAL_INT (ZLINK_COMPLETION_WRITABLE, terminal_copy.kind);
    TEST_ASSERT_EQUAL_UINT64 (wait_id, terminal_copy.completion_id);
    TEST_ASSERT_EQUAL_PTR (&token_context, terminal_copy.user_context);
    TEST_ASSERT_EQUAL_INT (ZLINK_SEND_NOT_FOUND, terminal_copy.send_result);
    TEST_ASSERT_EQUAL_INT (ENOENT, terminal_copy.send_terminal_errno);
    TEST_ASSERT_EQUAL_UINT (0, terminal_copy.peer_rid.size);
}

void test_tcp_rid_registration ()
{
    run_single_case (true, true);
}
void test_inproc_rid_registration ()
{
    run_single_case (false, true);
}
void test_tcp_endpoint_registration ()
{
    run_single_case (true, false);
}
void test_inproc_endpoint_registration ()
{
    run_single_case (false, false);
}
void test_tcp_multi_endpoint_wait_state ()
{
    run_two_active_candidates_case (true, true);
}
void test_inproc_multi_endpoint_wait_state ()
{
    run_two_active_candidates_case (false, true);
}
void test_tcp_pending_endpoint_wait_state ()
{
    run_reconnecting_second_candidate_case (true);
}
void test_inproc_pending_endpoint_wait_state ()
{
    run_reconnecting_second_candidate_case (false);
}
void test_tcp_multi_endpoint_wait_resume ()
{
    run_two_active_candidates_case (true, false);
}
void test_inproc_multi_endpoint_wait_resume ()
{
    run_two_active_candidates_case (false, false);
}
void test_tcp_accept_only_rid_disconnect ()
{
    run_accept_only_rid_disconnect_case (true, false);
}
void test_inproc_accept_only_rid_disconnect ()
{
    run_accept_only_rid_disconnect_case (false, false);
}
void test_tcp_accept_only_multi_peer_rid_disconnect ()
{
    run_accept_only_rid_disconnect_case (true, true);
}
void test_inproc_accept_only_multi_peer_rid_disconnect ()
{
    run_accept_only_rid_disconnect_case (false, true);
}
}

int main ()
{
    setup_test_environment ();
    UNITY_BEGIN ();
    RUN_TEST (test_tcp_rid_registration);
    RUN_TEST (test_inproc_rid_registration);
    RUN_TEST (test_tcp_endpoint_registration);
    RUN_TEST (test_inproc_endpoint_registration);
    RUN_TEST (test_tcp_multi_endpoint_wait_state);
    RUN_TEST (test_inproc_multi_endpoint_wait_state);
    RUN_TEST (test_tcp_pending_endpoint_wait_state);
    RUN_TEST (test_inproc_pending_endpoint_wait_state);
    RUN_TEST (test_tcp_multi_endpoint_wait_resume);
    RUN_TEST (test_inproc_multi_endpoint_wait_resume);
    RUN_TEST (test_tcp_accept_only_rid_disconnect);
    RUN_TEST (test_inproc_accept_only_rid_disconnect);
    RUN_TEST (test_tcp_accept_only_multi_peer_rid_disconnect);
    RUN_TEST (test_inproc_accept_only_multi_peer_rid_disconnect);
    return UNITY_END ();
}
