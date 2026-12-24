/* SPDX-License-Identifier: MPL-2.0 */

#include "testutil_unity.hpp"

#include "api/socket/socket_api_internal.hpp"
#include "sockets/common/socket_base.hpp"

#include <chrono>
#include <cstring>
#include <thread>

//  A blocking STREAM send waits for HWM credit only. Its RID names one
//  physical connection, so a send whose connection is gone must not wait.
//  PAIR and DEALER send to whichever peer connects, so they do wait. ROUTER
//  is covered by test_router_none_wait_keeps_logical_rid_across_physical_reconnect.

namespace
{
const int event_timeout_ms = 5000;
const int wait_limit_ms = 4000;
const size_t payload_size = 4096;

fd_t network_peer = retired_fd;

struct send_outcome_t
{
    zlink_submit_result_t result;
    int error;
    size_t remaining;
    long long elapsed_ms;
};

void set_send_timeout (void *stream_, int timeout_ms_)
{
    TEST_ASSERT_SUCCESS_ERRNO (
      zlink_set_option (stream_, ZLINK_OPT_SNDTIMEO, &timeout_ms_, sizeof (timeout_ms_)));
}

void *open_stream (char (&endpoint_)[MAX_SOCKET_STRING])
{
    void *stream = test_context_socket (ZLINK_SOCKET_STREAM);
    const zlink_stream_recv_mode_t mode = ZLINK_STREAM_RECV_MODE_RAW;
    const int notify = 1;
    const int small_buffer = 4096;
    const uint64_t hwm = 4 * payload_size;
    TEST_ASSERT_SUCCESS_ERRNO (
      zlink_set_stream_option (stream, ZLINK_STREAM_OPT_RECV_MODE, &mode, sizeof (mode)));
    TEST_ASSERT_SUCCESS_ERRNO (
      zlink_set_stream_option (stream, ZLINK_STREAM_OPT_NOTIFY, &notify, sizeof (notify)));
    TEST_ASSERT_SUCCESS_ERRNO (
      zlink_set_option (stream, ZLINK_OPT_SNDBUF, &small_buffer, sizeof (small_buffer)));
    TEST_ASSERT_SUCCESS_ERRNO (zlink_set_option (stream, ZLINK_OPT_SNDHWM, &hwm, sizeof (hwm)));
    TEST_ASSERT_SUCCESS_ERRNO (
      zlink_set_option (stream, ZLINK_OPT_RCVTIMEO, &event_timeout_ms, sizeof (event_timeout_ms)));
    bind_loopback_ipv4 (stream, endpoint_, sizeof (endpoint_));
    network_peer = connect_socket (endpoint_, AF_INET, IPPROTO_TCP);
    return stream;
}

void close_peer ()
{
    TEST_ASSERT_SUCCESS_RAW_ERRNO (close (network_peer));
    network_peer = retired_fd;
}

//  Connect and disconnect are both reported as an empty message from the RID.
zlink_routing_id_t receive_notification (void *stream_)
{
    zlink_msg_t notification;
    TEST_ASSERT_SUCCESS_ERRNO (zlink_msg_init (&notification));
    const zlink_routing_id_t *borrowed = NULL;
    size_t flag = 0;
    TEST_ASSERT_EQUAL_INT (ZLINK_RECV_OK, zlink_recv (stream_, &borrowed, &notification, 1, &flag,
                                                      ZLINK_RECV_FLAGS_NONE));
    TEST_ASSERT_NOT_NULL (borrowed);
    TEST_ASSERT_EQUAL_UINT64 (0, zlink_msg_size (&notification));
    const zlink_routing_id_t rid = *borrowed;
    TEST_ASSERT_SUCCESS_ERRNO (zlink_msg_close (&notification));
    return rid;
}

//  Has no assertion: it also runs on a thread of its own.
send_outcome_t send_blocking (void *stream_, const zlink_routing_id_t &rid_)
{
    send_outcome_t outcome = {ZLINK_SUBMIT_INTERNAL_ERROR, 0, 0, 0};
    zlink_msg_t part;
    if (zlink_msg_init_size (&part, payload_size) != ZLINK_CONFIG_OK)
        return outcome;
    memset (zlink_msg_data (&part), 0x5a, payload_size);
    const std::chrono::steady_clock::time_point start = std::chrono::steady_clock::now ();
    outcome.result =
      zlink_send_rid (stream_, &rid_, &part, 1, ZLINK_SEND_FLAGS_NONE, NULL, NULL);
    outcome.error = zlink_errno ();
    outcome.elapsed_ms = std::chrono::duration_cast<std::chrono::milliseconds> (
                           std::chrono::steady_clock::now () - start)
                           .count ();
    outcome.remaining = zlink_msg_size (&part);
    zlink_msg_close (&part);
    return outcome;
}

//  The peer does not read, so in the end one send finds no credit for the
//  whole timeout.
void fill_to_hwm (void *stream_, const zlink_routing_id_t &rid_)
{
    const int timeout_ms = 300;
    set_send_timeout (stream_, timeout_ms);
    send_outcome_t outcome = {ZLINK_SUBMIT_OK, 0, 0, 0};
    for (int i = 0; outcome.result == ZLINK_SUBMIT_OK && i != 100000; ++i)
        outcome = send_blocking (stream_, rid_);
    TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_BACKPRESSURED, outcome.result);
    TEST_ASSERT_EQUAL_INT (EAGAIN, outcome.error);
    TEST_ASSERT_EQUAL_UINT64 (0, outcome.remaining);
    //  The Core clock and this one may differ by a few milliseconds.
    TEST_ASSERT_TRUE (outcome.elapsed_ms >= timeout_ms - 20);
}

bool wait_for_blocked_send (void *socket_)
{
    zlink::socket_base_t *const core = as_socket_handle (socket_).socket;
    const std::chrono::steady_clock::time_point deadline =
      std::chrono::steady_clock::now () + std::chrono::milliseconds (event_timeout_ms);
    while (core->test_blocking_send_waiter_count () == 0) {
        if (std::chrono::steady_clock::now () >= deadline)
            return false;
        std::this_thread::sleep_for (std::chrono::milliseconds (1));
    }
    return true;
}

void test_send_to_disconnected_rid_does_not_wait ()
{
    char endpoint[MAX_SOCKET_STRING];
    void *stream = open_stream (endpoint);
    const zlink_routing_id_t rid = receive_notification (stream);
    close_peer ();
    const zlink_routing_id_t gone = receive_notification (stream);
    TEST_ASSERT_EQUAL_UINT (rid.size, gone.size);
    TEST_ASSERT_EQUAL_MEMORY (rid.data, gone.data, rid.size);

    //  Before, the send waited this long and ended as BACKPRESSURED.
    set_send_timeout (stream, wait_limit_ms);
    const send_outcome_t outcome = send_blocking (stream, rid);
    TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_NOT_CONNECTED, outcome.result);
    TEST_ASSERT_EQUAL_INT (EHOSTUNREACH, outcome.error);
    TEST_ASSERT_TRUE (outcome.elapsed_ms < wait_limit_ms / 2);
    TEST_ASSERT_EQUAL_UINT64 (0, outcome.remaining);
    test_context_socket_close_zero_linger (stream);
}

void test_disconnect_ends_a_waiting_send ()
{
    char endpoint[MAX_SOCKET_STRING];
    void *stream = open_stream (endpoint);
    const zlink_routing_id_t rid = receive_notification (stream);
    fill_to_hwm (stream, rid);

    //  Far longer than the time limit of the test program.
    set_send_timeout (stream, 10 * 60 * 1000);
    send_outcome_t outcome = {ZLINK_SUBMIT_OK, 0, 0, 0};
    std::thread sender ([&] {
        //  Credit may still come back after the queue was found full.
        while (outcome.result == ZLINK_SUBMIT_OK)
            outcome = send_blocking (stream, rid);
    });
    const bool blocked = wait_for_blocked_send (stream);
    const int close_rc = close (network_peer);
    network_peer = retired_fd;
    sender.join ();

    TEST_ASSERT_TRUE (blocked);
    TEST_ASSERT_EQUAL_INT (0, close_rc);
    TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_NOT_CONNECTED, outcome.result);
    TEST_ASSERT_EQUAL_INT (ENOTCONN, outcome.error);
    TEST_ASSERT_EQUAL_UINT64 (0, outcome.remaining);
    test_context_socket_close_zero_linger (stream);
}

void test_send_after_a_disconnect_request_does_not_wait ()
{
    char endpoint[MAX_SOCKET_STRING];
    void *stream = open_stream (endpoint);
    const zlink_routing_id_t rid = receive_notification (stream);
    set_send_timeout (stream, wait_limit_ms);

    //  An empty part asks for the end of the connection. The next send runs
    //  before the connection has been torn down.
    zlink_msg_t end;
    TEST_ASSERT_SUCCESS_ERRNO (zlink_msg_init (&end));
    TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_OK, zlink_send_rid (stream, &rid, &end, 1,
                                                          ZLINK_SEND_FLAGS_NONE, NULL, NULL));
    TEST_ASSERT_SUCCESS_ERRNO (zlink_msg_close (&end));
    const send_outcome_t outcome = send_blocking (stream, rid);
    TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_NOT_CONNECTED, outcome.result);
    TEST_ASSERT_EQUAL_INT (EHOSTUNREACH, outcome.error);
    TEST_ASSERT_TRUE (outcome.elapsed_ms < wait_limit_ms / 2);
    test_context_socket_close_zero_linger (stream);
}

//  Returns false while the socket still accepts messages.
bool refused_for_lack_of_a_peer (void *socket_)
{
    zlink_msg_t part;
    TEST_ASSERT_SUCCESS_ERRNO (zlink_msg_init_size (&part, 1));
    const zlink_submit_result_t result =
      zlink_send (socket_, &part, 1, ZLINK_SEND_FLAGS_DONTWAIT, NULL, NULL);
    TEST_ASSERT_SUCCESS_ERRNO (zlink_msg_close (&part));
    return result == ZLINK_SUBMIT_BACKPRESSURED;
}

void blocking_send_waits_for_the_next_peer (zlink_socket_type_t sender_type_,
                                            zlink_socket_type_t peer_type_)
{
    const int reconnect_ivl = 20;
    void *sender = test_context_socket (sender_type_);
    TEST_ASSERT_SUCCESS_ERRNO (
      zlink_set_option (sender, ZLINK_OPT_RECONNECT_IVL, &reconnect_ivl, sizeof (reconnect_ivl)));
    set_send_timeout (sender, 2 * event_timeout_ms);

    char endpoint[MAX_SOCKET_STRING];
    void *peer = test_context_socket (peer_type_);
    test_bind_own_port (peer, "tcp://127.0.0.1:*", endpoint, sizeof (endpoint));
    TEST_ASSERT_SUCCESS_ERRNO (zlink_connect (sender, endpoint));
    send_string_expect_success (sender, "first", 0);
    if (peer_type_ == ZLINK_SOCKET_ROUTER)
        recv_routed_string_expect_success (peer, "first");
    else
        recv_string_expect_success (peer, "first", 0);

    test_context_socket_close_zero_linger (peer);
    const std::chrono::steady_clock::time_point deadline =
      std::chrono::steady_clock::now () + std::chrono::milliseconds (event_timeout_ms);
    bool refused = false;
    while (!refused && std::chrono::steady_clock::now () < deadline) {
        refused = refused_for_lack_of_a_peer (sender);
        std::this_thread::sleep_for (std::chrono::milliseconds (1));
    }
    TEST_ASSERT_TRUE (refused);

    zlink_submit_result_t result = ZLINK_SUBMIT_INTERNAL_ERROR;
    std::thread waiting ([&] {
        zlink_msg_t part;
        if (zlink_msg_init_size (&part, 6) != ZLINK_CONFIG_OK)
            return;
        memcpy (zlink_msg_data (&part), "second", 6);
        result = zlink_send (sender, &part, 1, ZLINK_SEND_FLAGS_NONE, NULL, NULL);
        zlink_msg_close (&part);
    });
    //  A DEALER waits for a peer to choose before it registers a target.
    const bool blocked = sender_type_ != ZLINK_SOCKET_PAIR || wait_for_blocked_send (sender);

    void *next = test_context_socket (peer_type_);
    const zlink_bind_result_t bound = zlink_bind (next, endpoint);
    waiting.join ();
    TEST_ASSERT_TRUE (blocked);
    TEST_ASSERT_EQUAL_INT (ZLINK_BIND_OK, bound);
    TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_OK, result);
    if (peer_type_ == ZLINK_SOCKET_ROUTER)
        recv_routed_string_expect_success (next, "second");
    else
        recv_string_expect_success (next, "second", 0);
    test_context_socket_close_zero_linger (next);
    test_context_socket_close_zero_linger (sender);
}

void test_pair_send_waits_for_the_next_peer ()
{
    blocking_send_waits_for_the_next_peer (ZLINK_SOCKET_PAIR, ZLINK_SOCKET_PAIR);
}

void test_dealer_send_waits_for_the_next_peer ()
{
    blocking_send_waits_for_the_next_peer (ZLINK_SOCKET_DEALER, ZLINK_SOCKET_ROUTER);
}
}

void setUp ()
{
    setup_test_context ();
}

void tearDown ()
{
    if (network_peer != retired_fd) {
        close (network_peer);
        network_peer = retired_fd;
    }
    teardown_test_context ();
}

int main ()
{
    setup_test_environment ();
    UNITY_BEGIN ();
    RUN_TEST (test_send_to_disconnected_rid_does_not_wait);
    RUN_TEST (test_disconnect_ends_a_waiting_send);
    RUN_TEST (test_send_after_a_disconnect_request_does_not_wait);
    RUN_TEST (test_pair_send_waits_for_the_next_peer);
    RUN_TEST (test_dealer_send_waits_for_the_next_peer);
    return UNITY_END ();
}
