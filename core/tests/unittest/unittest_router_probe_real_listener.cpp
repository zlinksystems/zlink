/* SPDX-License-Identifier: MPL-2.0 */

#include "testutil.hpp"
#include "testutil_unity.hpp"
#include "api/socket/socket_api_internal.hpp"
#include "core/msg.hpp"
#include "core/session_base.hpp"
#include "sockets/dealer/dealer.hpp"

#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <mutex>
#include <thread>

namespace
{
// Match the progress and close budgets in unittest_router_probe_progress.cpp.
const int progress_timeout_ms = 3000;
const int close_timeout_ms = 5000;
const int repetitions = 30;
// Core DEALER default peer weight (lb.hpp:27, dealer.cpp:92).
const uint32_t default_peer_weight = 100;
const char dealer_rid[] = "zmp-ws-dealer";
const char router_rid[] = "zmp-ws-router";

struct endpoint_t
{
    void *ctx = NULL;
    void *socket = NULL;
    int close_rc = ZLINK_CLOSE_OK;
    int term_rc = ZLINK_CLOSE_OK;

    void finish ()
    {
        if (socket) {
            close_rc = zlink_close (socket);
            socket = NULL;
        }
        if (ctx) {
            term_rc = zlink_ctx_term (ctx);
            ctx = NULL;
        }
    }
};

struct round_t
{
    endpoint_t listener;
    endpoint_t peer;
    void *monitor = NULL;
    std::mutex mutex;
    std::condition_variable changed;
    std::thread watchdog;
    zlink::socket_base_t *target = NULL;
    bool before_ready = false;
    bool hello_seen = false;
    bool ready_released = false;
    bool release_hello = false;
    bool closing = false;
    bool finished = false;
};

// Unity can jump straight to tearDown, so the hook and cleanup data outlive
// the stack of the test case.
round_t current;

void observe_accepted_progress (zlink::accepted_progress_test_stage_t stage_,
                                zlink::socket_base_t *socket_)
{
    std::unique_lock<std::mutex> lock (current.mutex);
    if (socket_ != current.target)
        return;
    if (stage_ == zlink::accepted_progress_test_hello_after_acquire) {
        current.hello_seen = true;
        current.changed.notify_all ();
        if (current.before_ready)
            current.changed.wait (lock, [] { return current.release_hello; });
    } else if (stage_ == zlink::accepted_progress_test_ready_after_release) {
        current.ready_released = true;
        current.changed.notify_all ();
    }
}

void start_round (bool before_ready_, int iteration_)
{
    current.listener = endpoint_t ();
    current.peer = endpoint_t ();
    current.before_ready = before_ready_;
    current.hello_seen = false;
    current.ready_released = false;
    current.release_hello = false;
    current.closing = false;
    current.finished = false;
    // Like close_and_term in unittest_router_probe_progress.cpp, the close
    // budget covers socket close and ctx term only; progress waits fail
    // through their own assertions before finish_round starts closing.
    current.watchdog = std::thread ([before_ready_, iteration_] {
        std::unique_lock<std::mutex> lock (current.mutex);
        current.changed.wait (lock, [] { return current.closing; });
        const auto deadline = std::chrono::steady_clock::now ()
                              + std::chrono::milliseconds (close_timeout_ms);
        if (!current.changed.wait_until (lock, deadline, [] { return current.finished; })) {
            fprintf (stderr, "Round %d (%s READY) close and ctx term exceeded %d ms\n",
                     iteration_, before_ready_ ? "before" : "after", close_timeout_ms);
            std::abort ();
        }
    });
}

void finish_round ()
{
    if (!current.watchdog.joinable ())
        return;
    {
        std::lock_guard<std::mutex> lock (current.mutex);
        current.release_hello = true;
        current.closing = true;
    }
    current.changed.notify_all ();
    zlink::test_set_accepted_progress_hook (NULL);
    const int monitor_rc =
      current.monitor ? zlink_monitor_close (&current.monitor) : ZLINK_CLOSE_OK;
    current.peer.finish ();
    current.listener.finish ();
    {
        std::lock_guard<std::mutex> lock (current.mutex);
        current.target = NULL;
        current.finished = true;
    }
    current.changed.notify_all ();
    current.watchdog.join ();
    TEST_ASSERT_EQUAL_INT (ZLINK_CLOSE_OK, monitor_rc);
    TEST_ASSERT_EQUAL_INT (ZLINK_CLOSE_OK, current.peer.close_rc);
    TEST_ASSERT_EQUAL_INT (ZLINK_CLOSE_OK, current.peer.term_rc);
    TEST_ASSERT_EQUAL_INT (ZLINK_CLOSE_OK, current.listener.close_rc);
    TEST_ASSERT_EQUAL_INT (ZLINK_CLOSE_OK, current.listener.term_rc);
}

void set_int (void *socket_, zlink_option_t option_, int value_)
{
    TEST_ASSERT_SUCCESS_ERRNO (zlink_set_option (socket_, option_, &value_, sizeof (value_)));
}

void open_endpoint (endpoint_t &endpoint_, zlink_socket_type_t type_, const char *rid_)
{
    endpoint_.ctx = zlink_ctx_new ();
    TEST_ASSERT_NOT_NULL (endpoint_.ctx);
    endpoint_.socket = zlink_socket (endpoint_.ctx, type_);
    TEST_ASSERT_NOT_NULL (endpoint_.socket);
    TEST_ASSERT_SUCCESS_ERRNO (zlink_set_routing_id (endpoint_.socket, rid_, strlen (rid_)));
    set_int (endpoint_.socket, ZLINK_OPT_LINGER, 0);
    set_int (endpoint_.socket, ZLINK_OPT_SNDTIMEO, progress_timeout_ms);
    set_int (endpoint_.socket, ZLINK_OPT_RCVTIMEO, progress_timeout_ms);
}

bool wait_for_accepted_stage (bool before_ready_)
{
    std::unique_lock<std::mutex> lock (current.mutex);
    return current.changed.wait_for (
      lock, std::chrono::milliseconds (progress_timeout_ms), [before_ready_] {
          return current.hello_seen && (before_ready_ || current.ready_released);
      });
}

void check_no_dealer_payload (void *dealer_)
{
    char payload;
    TEST_ASSERT_EQUAL_INT (-1, zlink_recv (dealer_, &payload, sizeof (payload), ZLINK_DONTWAIT));
    TEST_ASSERT_EQUAL_INT (EAGAIN, errno);
}

void exchange_tcp (void *router_, void *dealer_)
{
    send_string_expect_success (dealer_, "ping", 0);
    char payload[4];
    zlink_routing_id_t source = {};
    TEST_ASSERT_EQUAL_INT (sizeof (payload),
                           test_recv_router (router_, payload, sizeof (payload), 0, &source));
    TEST_ASSERT_EQUAL_MEMORY ("ping", payload, sizeof (payload));
    TEST_ASSERT_EQUAL_UINT (sizeof (dealer_rid) - 1, source.size);
    TEST_ASSERT_EQUAL_MEMORY (dealer_rid, source.data, source.size);

    zlink_msg_t part;
    TEST_ASSERT_SUCCESS_ERRNO (zlink_msg_init_size (&part, 1));
    memcpy (zlink_msg_data (&part), "x", 1);
    TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_OK,
                           zlink_send_rid (router_, &source, &part, 1, ZLINK_SEND_FLAGS_NONE,
                                           NULL, NULL));
    recv_string_expect_success (dealer_, "x", 0);
    check_no_dealer_payload (dealer_);
}

#if defined ZLINK_HAVE_WS
void make_part (zlink_msg_t *part_, const char *payload_)
{
    const size_t size = strlen (payload_);
    TEST_ASSERT_SUCCESS_ERRNO (zlink_msg_init_size (part_, size));
    memcpy (zlink_msg_data (part_), payload_, size);
}

void check_ws_part (zlink_msg_t *part_, const char *payload_)
{
    TEST_ASSERT_EQUAL_UINT (strlen (payload_), zlink_msg_size (part_));
    TEST_ASSERT_EQUAL_MEMORY (payload_, zlink_msg_data (part_), zlink_msg_size (part_));
    unsigned char kind = 0;
    uint64_t sequence = 0;
    TEST_ASSERT_FALSE (reinterpret_cast<zlink::msg_t *> (part_)->get_request_reply_metadata (
      &kind, &sequence));
}

void exchange_ws (void *router_, void *dealer_)
{
    zlink_msg_t request[2];
    make_part (&request[0], "ws-request");
    make_part (&request[1], "request-tail");
    zlink_completion_id_t id = 0;
    TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_OK,
                           zlink_request (dealer_, NULL, request, 2, ZLINK_SEND_FLAGS_NONE,
                                          progress_timeout_ms, NULL, &id));
    TEST_ASSERT_NOT_EQUAL (0, id);

    zlink_msg_t received[2];
    size_t count = 0;
    zlink_reply_token_t token = 0;
    const zlink_routing_id_t *source = NULL;
    TEST_ASSERT_EQUAL_INT (ZLINK_RECV_OK,
                           zlink_router_recv (router_, &source, &token, received, 2, &count,
                                              ZLINK_RECV_FLAGS_NONE));
    TEST_ASSERT_NOT_NULL (source);
    TEST_ASSERT_EQUAL_UINT (sizeof (dealer_rid) - 1, source->size);
    TEST_ASSERT_EQUAL_MEMORY (dealer_rid, source->data, source->size);
    const zlink_routing_id_t reply_rid = *source;
    TEST_ASSERT_NOT_EQUAL (0, token);
    TEST_ASSERT_EQUAL_UINT (2, count);
    check_ws_part (&received[0], "ws-request");
    check_ws_part (&received[1], "request-tail");
    zlink_multipart_close (received, count);

    zlink_msg_t reply[2];
    make_part (&reply[0], "ws-reply");
    make_part (&reply[1], "reply-tail");
    TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_OK, zlink_reply (router_, &reply_rid, token, reply, 2));

    zlink_completion_t completion = {};
    completion.struct_size = sizeof (completion);
    TEST_ASSERT_EQUAL_INT (ZLINK_RECV_OK,
                           zlink_completion_recv (dealer_, &completion, ZLINK_RECV_FLAGS_NONE));
    TEST_ASSERT_EQUAL_INT (ZLINK_COMPLETION_REQUEST, completion.kind);
    TEST_ASSERT_EQUAL_UINT64 (id, completion.completion_id);
    TEST_ASSERT_EQUAL_INT (ZLINK_REQUEST_OK, completion.request_result);
    TEST_ASSERT_EQUAL_UINT (2, completion.reply_part_count);
    check_ws_part (&completion.reply_parts[0], "ws-reply");
    check_ws_part (&completion.reply_parts[1], "reply-tail");
    zlink_completion_close (&completion);
}
#endif

enum scenario_t
{
    tcp_dealer_controls,
    tcp_router_ready,
    ws_router_metadata
};

void run_listener (scenario_t scenario_, bool before_ready_)
{
    const bool dealer_binds = scenario_ == tcp_dealer_controls;
    const char *address =
      scenario_ == ws_router_metadata ? "ws://127.0.0.1:*" : "tcp://127.0.0.1:*";
    for (int i = 1; i <= repetitions; ++i) {
        start_round (before_ready_, i);
        open_endpoint (current.listener, dealer_binds ? ZLINK_SOCKET_DEALER : ZLINK_SOCKET_ROUTER,
                       dealer_binds ? dealer_rid : router_rid);
        open_endpoint (current.peer, dealer_binds ? ZLINK_SOCKET_ROUTER : ZLINK_SOCKET_DEALER,
                       dealer_binds ? router_rid : dealer_rid);
        void *const listener = current.listener.socket;
        void *const peer = current.peer.socket;
        set_int (peer, ZLINK_OPT_RECONNECT_IVL, 0);
        zlink::socket_base_t *const core = as_socket_handle (listener).socket;
        TEST_ASSERT_NOT_NULL (core);
        {
            std::lock_guard<std::mutex> lock (current.mutex);
            current.target = core;
        }
        zlink::test_set_accepted_progress_hook (&observe_accepted_progress);

        if (scenario_ == tcp_router_ready && !before_ready_) {
            zlink_socket_monitor_open_options_t options = {};
            options.events = ZLINK_EVENT_CONNECTION_READY;
            current.monitor = zlink_socket_monitor_open (listener, &options);
            TEST_ASSERT_NOT_NULL (current.monitor);
        }

        char endpoint[MAX_SOCKET_STRING];
        test_bind (listener, address, endpoint, sizeof (endpoint));
        TEST_ASSERT_SUCCESS_ERRNO (zlink_connect (peer, endpoint));
        TEST_ASSERT_TRUE_MESSAGE (wait_for_accepted_stage (before_ready_),
                                  "Accepted HELLO/READY hook was not reached");
        if (before_ready_) {
            TEST_ASSERT_EQUAL_UINT32 (0, core->test_monitor_ready_count ());
            // A separate peer context lets its transport close while the
            // listener is still stopped in its HELLO handler.
            current.peer.finish ();
        } else {
            TEST_ASSERT_TRUE (zlink_test_wait_until (progress_timeout_ms, [&] {
                return core->test_monitor_ready_count () == 1;
            }));
            if (current.monitor) {
                zlink_socket_monitor_event_t ready = {};
                const bool received = zlink_test_wait_until (progress_timeout_ms, [&] {
                    return zlink_socket_monitor_recv (current.monitor, &ready,
                                                      ZLINK_RECV_FLAGS_DONTWAIT) == ZLINK_RECV_OK;
                });
                TEST_ASSERT_TRUE_MESSAGE (received, "Monitor READY event was not delivered");
                TEST_ASSERT_EQUAL_UINT64 (ZLINK_EVENT_CONNECTION_READY, ready.event);
                TEST_ASSERT_EQUAL_UINT64 (1, ready.value);
                TEST_ASSERT_NOT_EQUAL (0, ready.connection_id);
                TEST_ASSERT_EQUAL_UINT (ZLINK_MONITOR_TRANSPORT_LANE_APPLICATION,
                                        ready.transport_lane);
                TEST_ASSERT_BITS_HIGH (ZLINK_MONITOR_EVENT_FLAG_CONNECTION_READY_EDGE, ready.flags);
            }
            if (dealer_binds) {
                zlink::dealer_t *const dealer = static_cast<zlink::dealer_t *> (core);
                TEST_ASSERT_EQUAL_UINT (1, dealer->test_peer_weight_count (default_peer_weight));
                const int weight = 7;
                TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, zlink_set_router_option (
                  peer, ZLINK_ROUTER_OPT_WEIGHT, &weight, sizeof (weight)));
                TEST_ASSERT_TRUE (zlink_test_wait_until (progress_timeout_ms, [&] {
                    check_no_dealer_payload (listener);
                    return dealer->test_peer_weight_count (weight) == 1;
                }));
                exchange_tcp (peer, listener);
            } else if (scenario_ == tcp_router_ready) {
                exchange_tcp (listener, peer);
#if defined ZLINK_HAVE_WS
            } else {
                exchange_ws (listener, peer);
#endif
            }
        }
        finish_round ();
    }
}

void test_tcp_dealer_before_ready () { run_listener (tcp_dealer_controls, true); }
void test_tcp_dealer_after_ready () { run_listener (tcp_dealer_controls, false); }
void test_tcp_router_before_ready () { run_listener (tcp_router_ready, true); }
void test_tcp_router_after_ready () { run_listener (tcp_router_ready, false); }

void test_ws_router_before_ready ()
{
#if defined ZLINK_HAVE_WS
    run_listener (ws_router_metadata, true);
#else
    TEST_IGNORE_MESSAGE ("WS transport is unavailable");
#endif
}

void test_ws_router_after_ready ()
{
#if defined ZLINK_HAVE_WS
    run_listener (ws_router_metadata, false);
#else
    TEST_IGNORE_MESSAGE ("WS transport is unavailable");
#endif
}
}

void setUp () {}
void tearDown () { finish_round (); }

int main ()
{
    setup_test_environment ();
    const char *const selected = getenv ("ZLINK_TEST_CASE");
    UNITY_BEGIN ();
#define RUN_SELECTED_TEST(test)                                                                    \
    if (!selected || strcmp (selected, #test) == 0)                                                \
    RUN_TEST (test)
    RUN_SELECTED_TEST (test_tcp_dealer_before_ready);
    RUN_SELECTED_TEST (test_tcp_dealer_after_ready);
    RUN_SELECTED_TEST (test_tcp_router_before_ready);
    RUN_SELECTED_TEST (test_tcp_router_after_ready);
    RUN_SELECTED_TEST (test_ws_router_before_ready);
    RUN_SELECTED_TEST (test_ws_router_after_ready);
#undef RUN_SELECTED_TEST
    if (Unity.NumberOfTests == 0) {
        fprintf (stderr, "Unknown ZLINK_TEST_CASE: %s\n", selected);
        return EXIT_FAILURE;
    }
    return UNITY_END ();
}
