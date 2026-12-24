/* SPDX-License-Identifier: MPL-2.0 */

// Unit tests for receive-path and ledger structure improvements (#56):
// - RX1: direct multipart adopt into caller slots (ROUTER and DEALER)
// - P1: unified source-pipe lifetime pin rule (only when outliving turn)
// - T1: in-turn recv tick counting
// - L1: single-writer seqlock store+fence and unified outbound byte accounting

#include "testutil.hpp"
#include "testutil_unity.hpp"
#include "pipe_credit_hook_guard.hpp"

#include "api/socket/socket_api_internal.hpp"
#include "api/socket/socket_request_reply_internal.hpp"
#include "core/mailbox.hpp"
#include "core/msg.hpp"
#include "core/pipe.hpp"
#include "core/recv_tls_view.hpp"
#include "sockets/common/socket_base.hpp"
#include "sockets/router/router.hpp"
#include "utils/config.hpp"

#include <atomic>
#include <chrono>
#include <cstdio>
#include <cstring>
#include <deque>
#include <thread>
#include <vector>

SETUP_TEARDOWN_TESTCONTEXT

namespace
{
const int test_timeout_ms = 2000;
const int test_condition_timeout_ms = 5000;

template <typename Predicate>
bool wait_until_condition (Predicate pred_, int timeout_ms_)
{
    const auto deadline = std::chrono::steady_clock::now ()
                          + std::chrono::milliseconds (timeout_ms_);
    unsigned spins = 0;
    while (!pred_ ()) {
        if (std::chrono::steady_clock::now () >= deadline)
            return false;
        if (spins < 64u) {
            ++spins;
            std::this_thread::yield ();
        } else {
            std::this_thread::sleep_for (std::chrono::microseconds (200));
        }
    }
    return true;
}

void configure_socket (void *sock_)
{
    const int linger = 0;
    TEST_ASSERT_EQUAL_INT (
      ZLINK_CONFIG_OK,
      zlink_set_option (sock_, ZLINK_OPT_LINGER, &linger, sizeof (linger)));
    TEST_ASSERT_EQUAL_INT (
      ZLINK_CONFIG_OK,
      zlink_set_option (sock_, ZLINK_OPT_SNDTIMEO, &test_timeout_ms,
                        sizeof (test_timeout_ms)));
    TEST_ASSERT_EQUAL_INT (
      ZLINK_CONFIG_OK,
      zlink_set_option (sock_, ZLINK_OPT_RCVTIMEO, &test_timeout_ms,
                        sizeof (test_timeout_ms)));
}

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

// Holds a message in this thread's receive TLS view. A receive that exports its
// parts through the view resets it first, which drops the message.
class recv_tls_view_marker_t
{
  public:
    recv_tls_view_marker_t ()
    {
        zlink_msg_t *view = NULL;
        size_t count = 0;
        zlink_msg_t marker;
        init_msg_str (&marker, "tls-marker");
        TEST_ASSERT_SUCCESS_ERRNO (
          zlink::recv_tls_view::begin (&view, &count));
        TEST_ASSERT_SUCCESS_ERRNO (zlink::recv_tls_view::push (&marker));
        TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, zlink_msg_close (&marker));
    }
    ~recv_tls_view_marker_t () { zlink::recv_tls_view::abort (); }

    void assert_untouched ()
    {
        zlink::recv_tls_view::storage_t &view =
          zlink::recv_tls_view::storage ();
        TEST_ASSERT_EQUAL_UINT (1, view.count);
        TEST_ASSERT_TRUE (msg_equals (&view.parts[0], "tls-marker"));
    }
};

void assert_nothing_staged (void *socket_)
{
    TEST_ASSERT_FALSE (
      as_socket_handle (socket_).socket->part_helper_recv_ready ());
}

// RX1: ROUTER multipart receive adopts directly into caller slots when
// capacity is exact or excess, and falls back to ENOBUFS staging when short.
void test_rx1_router_multipart_direct_adopt_exact_excess_and_short ()
{
    void *router = test_context_socket (ZLINK_SOCKET_ROUTER);
    void *dealer = test_context_socket (ZLINK_SOCKET_DEALER);
    configure_socket (router);
    configure_socket (dealer);
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK,
                           zlink_set_routing_id (dealer, "RX1-D", 5));

    TEST_ASSERT_EQUAL_INT (ZLINK_BIND_OK,
                           zlink_bind (router, "inproc://rx1_router_multi"));
    TEST_ASSERT_EQUAL_INT (ZLINK_CONNECT_OK,
                           zlink_connect (dealer, "inproc://rx1_router_multi"));

    const zlink_routing_id_t *src = NULL;
    zlink_reply_token_t tok = 0;
    zlink_msg_t rparts[5];
    size_t rcount = 0;

    // 1. 2-part with exact capacity (2) -> direct adopt.
    {
        zlink_msg_t sparts[2];
        init_msg_str (&sparts[0], "r2-exact-0");
        init_msg_str (&sparts[1], "r2-exact-1");
        TEST_ASSERT_EQUAL_INT (
          ZLINK_SUBMIT_OK,
          zlink_send (dealer, sparts, 2, ZLINK_SEND_FLAGS_NONE, NULL, NULL));

        recv_tls_view_marker_t tls_view;
        TEST_ASSERT_EQUAL_INT (
          ZLINK_RECV_OK,
          zlink_router_recv (router, &src, &tok, rparts, 2, &rcount,
                             ZLINK_RECV_FLAGS_NONE));
        tls_view.assert_untouched ();
        assert_nothing_staged (router);
        TEST_ASSERT_NOT_NULL (src);
        TEST_ASSERT_EQUAL_UINT8 (5, src->size);
        TEST_ASSERT_EQUAL_MEMORY ("RX1-D", src->data, 5);
        TEST_ASSERT_EQUAL_UINT64 (0, tok);
        TEST_ASSERT_EQUAL_UINT (2, rcount);
        TEST_ASSERT_TRUE (msg_equals (&rparts[0], "r2-exact-0"));
        TEST_ASSERT_TRUE (msg_equals (&rparts[1], "r2-exact-1"));
        TEST_ASSERT_TRUE (zlink_router_recv_route_generation (router) != 0);
        zlink_multipart_close (rparts, rcount);
    }

    // 2. 3-part with excess capacity (5) -> direct adopt.
    {
        zlink_msg_t sparts[3];
        init_msg_str (&sparts[0], "r3-ex-0");
        init_msg_str (&sparts[1], "r3-ex-1");
        init_msg_str (&sparts[2], "r3-ex-2");
        TEST_ASSERT_EQUAL_INT (
          ZLINK_SUBMIT_OK,
          zlink_send (dealer, sparts, 3, ZLINK_SEND_FLAGS_NONE, NULL, NULL));

        recv_tls_view_marker_t tls_view;
        TEST_ASSERT_EQUAL_INT (
          ZLINK_RECV_OK,
          zlink_router_recv (router, &src, &tok, rparts, 5, &rcount,
                             ZLINK_RECV_FLAGS_NONE));
        tls_view.assert_untouched ();
        assert_nothing_staged (router);
        TEST_ASSERT_EQUAL_UINT (3, rcount);
        TEST_ASSERT_TRUE (msg_equals (&rparts[0], "r3-ex-0"));
        TEST_ASSERT_TRUE (msg_equals (&rparts[1], "r3-ex-1"));
        TEST_ASSERT_TRUE (msg_equals (&rparts[2], "r3-ex-2"));
        zlink_multipart_close (rparts, rcount);
    }

    // 3. 3-part with insufficient capacity (2) -> ENOBUFS + staging retry.
    {
        zlink_msg_t sparts[3];
        init_msg_str (&sparts[0], "r3-sh-0");
        init_msg_str (&sparts[1], "r3-sh-1");
        init_msg_str (&sparts[2], "r3-sh-2");
        TEST_ASSERT_EQUAL_INT (
          ZLINK_SUBMIT_OK,
          zlink_send (dealer, sparts, 3, ZLINK_SEND_FLAGS_NONE, NULL, NULL));

        recv_tls_view_marker_t tls_view;
        errno = 0;
        TEST_ASSERT_EQUAL_INT (
          ZLINK_RECV_BUFFER_TOO_SMALL,
          zlink_router_recv (router, &src, &tok, rparts, 2, &rcount,
                             ZLINK_RECV_FLAGS_NONE));
        TEST_ASSERT_EQUAL_INT (ENOBUFS, zlink_errno ());
        TEST_ASSERT_EQUAL_UINT (3, rcount);
        tls_view.assert_untouched ();
        TEST_ASSERT_TRUE (
          as_socket_handle (router).socket->part_helper_recv_ready ());

        // Retry with exact capacity (3) takes the staged record intact.
        TEST_ASSERT_EQUAL_INT (
          ZLINK_RECV_OK,
          zlink_router_recv (router, &src, &tok, rparts, 3, &rcount,
                             ZLINK_RECV_FLAGS_NONE));
        TEST_ASSERT_EQUAL_UINT (3, rcount);
        TEST_ASSERT_TRUE (msg_equals (&rparts[0], "r3-sh-0"));
        TEST_ASSERT_TRUE (msg_equals (&rparts[1], "r3-sh-1"));
        TEST_ASSERT_TRUE (msg_equals (&rparts[2], "r3-sh-2"));
        zlink_multipart_close (rparts, rcount);
    }

    // 4. 2-part REQUEST with exact capacity -> direct adopt preserves reply token.
    {
        zlink_msg_t req[2];
        init_msg_str (&req[0], "req-0");
        init_msg_str (&req[1], "req-1");
        zlink_completion_id_t cid = 0;
        TEST_ASSERT_EQUAL_INT (
          ZLINK_SUBMIT_OK,
          zlink_request (dealer, NULL, req, 2, ZLINK_SEND_FLAGS_NONE, 2000,
                         NULL, &cid));
        TEST_ASSERT_TRUE (cid != 0);

        recv_tls_view_marker_t tls_view;
        TEST_ASSERT_EQUAL_INT (
          ZLINK_RECV_OK,
          zlink_router_recv (router, &src, &tok, rparts, 2, &rcount,
                             ZLINK_RECV_FLAGS_NONE));
        tls_view.assert_untouched ();
        assert_nothing_staged (router);
        TEST_ASSERT_NOT_NULL (src);
        TEST_ASSERT_TRUE (tok != 0);
        TEST_ASSERT_EQUAL_UINT (2, rcount);
        TEST_ASSERT_TRUE (msg_equals (&rparts[0], "req-0"));
        TEST_ASSERT_TRUE (msg_equals (&rparts[1], "req-1"));
        zlink_routing_id_t reply_rid = *src;
        zlink_multipart_close (rparts, rcount);

        zlink_msg_t rep;
        init_msg_str (&rep, "rep-ok");
        TEST_ASSERT_EQUAL_INT (
          ZLINK_SUBMIT_OK, zlink_reply (router, &reply_rid, tok, &rep, 1));
        zlink_completion_t comp;
        memset (&comp, 0, sizeof (comp));
        comp.struct_size = sizeof (comp);
        TEST_ASSERT_EQUAL_INT (
          ZLINK_RECV_OK,
          zlink_completion_recv (dealer, &comp, ZLINK_RECV_FLAGS_NONE));
        TEST_ASSERT_EQUAL_INT (ZLINK_COMPLETION_REQUEST, comp.kind);
        TEST_ASSERT_EQUAL_INT (ZLINK_REQUEST_OK, comp.request_result);
        TEST_ASSERT_EQUAL_UINT64 (cid, comp.completion_id);
        zlink_completion_close (&comp);
    }

    test_context_socket_close (dealer);
    test_context_socket_close (router);
}

// RX1: DEALER multipart receive uses the same direct-adopt rule when capacity
// suffices (2-part/3-part, exact/excess) and falls back to ENOBUFS staging
// when capacity is short.
void test_rx1_dealer_multipart_direct_adopt_exact_excess_and_short ()
{
    void *router = test_context_socket (ZLINK_SOCKET_ROUTER);
    void *dealer = test_context_socket (ZLINK_SOCKET_DEALER);
    configure_socket (router);
    configure_socket (dealer);
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK,
                           zlink_set_routing_id (dealer, "RX1-D2", 6));

    TEST_ASSERT_EQUAL_INT (ZLINK_BIND_OK,
                           zlink_bind (router, "inproc://rx1_dealer_multi"));
    TEST_ASSERT_EQUAL_INT (
      ZLINK_CONNECT_OK, zlink_connect (dealer, "inproc://rx1_dealer_multi"));

    // Handshake so ROUTER adopts dealer_rid.
    zlink_msg_t hi;
    init_msg_str (&hi, "hi");
    TEST_ASSERT_EQUAL_INT (
      ZLINK_SUBMIT_OK,
      zlink_send (dealer, &hi, 1, ZLINK_SEND_FLAGS_NONE, NULL, NULL));
    const zlink_routing_id_t *src = NULL;
    zlink_reply_token_t tok = 0;
    zlink_msg_t rparts[5];
    size_t rcount = 0;
    TEST_ASSERT_EQUAL_INT (
      ZLINK_RECV_OK,
      zlink_router_recv (router, &src, &tok, rparts, 5, &rcount,
                         ZLINK_RECV_FLAGS_NONE));
    zlink_routing_id_t dealer_rid = *src;
    zlink_multipart_close (rparts, rcount);

    // 1. 2-part with exact capacity (2) -> direct adopt.
    {
        zlink_msg_t sparts[2];
        init_msg_str (&sparts[0], "d2-exact-0");
        init_msg_str (&sparts[1], "d2-exact-1");
        TEST_ASSERT_EQUAL_INT (
          ZLINK_SUBMIT_OK,
          zlink_send_rid (router, &dealer_rid, sparts, 2, ZLINK_SEND_FLAGS_NONE,
                          NULL, NULL));

        recv_tls_view_marker_t tls_view;
        TEST_ASSERT_EQUAL_INT (
          ZLINK_RECV_OK,
          zlink_recv (dealer, NULL, rparts, 2, &rcount, ZLINK_RECV_FLAGS_NONE));
        tls_view.assert_untouched ();
        assert_nothing_staged (dealer);
        TEST_ASSERT_EQUAL_UINT (2, rcount);
        TEST_ASSERT_TRUE (msg_equals (&rparts[0], "d2-exact-0"));
        TEST_ASSERT_TRUE (msg_equals (&rparts[1], "d2-exact-1"));
        zlink_multipart_close (rparts, rcount);
    }

    // 2. 3-part with excess capacity (5) -> direct adopt.
    {
        zlink_msg_t sparts[3];
        init_msg_str (&sparts[0], "d3-ex-0");
        init_msg_str (&sparts[1], "d3-ex-1");
        init_msg_str (&sparts[2], "d3-ex-2");
        TEST_ASSERT_EQUAL_INT (
          ZLINK_SUBMIT_OK,
          zlink_send_rid (router, &dealer_rid, sparts, 3, ZLINK_SEND_FLAGS_NONE,
                          NULL, NULL));

        recv_tls_view_marker_t tls_view;
        TEST_ASSERT_EQUAL_INT (
          ZLINK_RECV_OK,
          zlink_recv (dealer, NULL, rparts, 5, &rcount, ZLINK_RECV_FLAGS_NONE));
        tls_view.assert_untouched ();
        assert_nothing_staged (dealer);
        TEST_ASSERT_EQUAL_UINT (3, rcount);
        TEST_ASSERT_TRUE (msg_equals (&rparts[0], "d3-ex-0"));
        TEST_ASSERT_TRUE (msg_equals (&rparts[1], "d3-ex-1"));
        TEST_ASSERT_TRUE (msg_equals (&rparts[2], "d3-ex-2"));
        zlink_multipart_close (rparts, rcount);
    }

    // 3. 3-part with insufficient capacity (1) -> ENOBUFS + staging retry.
    {
        zlink_msg_t sparts[3];
        init_msg_str (&sparts[0], "d3-sh-0");
        init_msg_str (&sparts[1], "d3-sh-1");
        init_msg_str (&sparts[2], "d3-sh-2");
        TEST_ASSERT_EQUAL_INT (
          ZLINK_SUBMIT_OK,
          zlink_send_rid (router, &dealer_rid, sparts, 3, ZLINK_SEND_FLAGS_NONE,
                          NULL, NULL));

        recv_tls_view_marker_t tls_view;
        errno = 0;
        TEST_ASSERT_EQUAL_INT (
          ZLINK_RECV_BUFFER_TOO_SMALL,
          zlink_recv (dealer, NULL, rparts, 1, &rcount, ZLINK_RECV_FLAGS_NONE));
        TEST_ASSERT_EQUAL_INT (ENOBUFS, zlink_errno ());
        TEST_ASSERT_EQUAL_UINT (3, rcount);
        tls_view.assert_untouched ();
        TEST_ASSERT_TRUE (
          as_socket_handle (dealer).socket->part_helper_recv_ready ());

        TEST_ASSERT_EQUAL_INT (
          ZLINK_RECV_OK,
          zlink_recv (dealer, NULL, rparts, 3, &rcount, ZLINK_RECV_FLAGS_NONE));
        TEST_ASSERT_EQUAL_UINT (3, rcount);
        TEST_ASSERT_TRUE (msg_equals (&rparts[0], "d3-sh-0"));
        TEST_ASSERT_TRUE (msg_equals (&rparts[1], "d3-sh-1"));
        TEST_ASSERT_TRUE (msg_equals (&rparts[2], "d3-sh-2"));
        zlink_multipart_close (rparts, rcount);
    }

    test_context_socket_close (dealer);
    test_context_socket_close (router);
}

// P1: Unified source-pipe lifetime pin rule ("pin only if pipe may outlive
// receive turn"): DEALER 1-frame receive and ROUTER 1-frame receive both avoid
// pinning while holding receive_record_scope; multipart and ROUTER REQUEST /
// staging paths preserve pinning.
void test_p1_unified_source_pipe_pin_rule_dealer_and_router ()
{
    void *router = test_context_socket (ZLINK_SOCKET_ROUTER);
    void *dealer = test_context_socket (ZLINK_SOCKET_DEALER);
    configure_socket (router);
    configure_socket (dealer);
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK,
                           zlink_set_routing_id (dealer, "P1-D", 4));

    TEST_ASSERT_EQUAL_INT (ZLINK_BIND_OK,
                           zlink_bind (router, "inproc://p1_pin_rule"));
    TEST_ASSERT_EQUAL_INT (ZLINK_CONNECT_OK,
                           zlink_connect (dealer, "inproc://p1_pin_rule"));

    zlink::socket_base_t *const router_core = as_socket_handle (router).socket;
    zlink::socket_base_t *const dealer_core = as_socket_handle (dealer).socket;
    TEST_ASSERT_NOT_NULL (router_core);
    TEST_ASSERT_NOT_NULL (dealer_core);

    // 1. ROUTER 1-frame DATA receive -> 0 source pipe pins.
    const zlink_routing_id_t *src = NULL;
    zlink_reply_token_t tok = 0;
    zlink_msg_t rparts[4];
    size_t rcount = 0;
    {
        zlink_msg_t msg;
        init_msg_str (&msg, "one-r");
        TEST_ASSERT_EQUAL_INT (
          ZLINK_SUBMIT_OK,
          zlink_send (dealer, &msg, 1, ZLINK_SEND_FLAGS_NONE, NULL, NULL));

        const uint64_t before =
          router_core->test_received_source_pipe_pin_count ();
        TEST_ASSERT_EQUAL_INT (
          ZLINK_RECV_OK,
          zlink_router_recv (router, &src, &tok, rparts, 4, &rcount,
                             ZLINK_RECV_FLAGS_NONE));
        TEST_ASSERT_EQUAL_UINT64 (
          before, router_core->test_received_source_pipe_pin_count ());
        TEST_ASSERT_EQUAL_UINT (1, rcount);
        TEST_ASSERT_TRUE (msg_equals (&rparts[0], "one-r"));
    }
    zlink_routing_id_t dealer_rid = *src;
    zlink_multipart_close (rparts, rcount);

    // 2. DEALER 1-frame receive -> 0 source pipe pins (reverting P1 makes this 1).
    {
        zlink_msg_t msg;
        init_msg_str (&msg, "one-d");
        TEST_ASSERT_EQUAL_INT (
          ZLINK_SUBMIT_OK,
          zlink_send_rid (router, &dealer_rid, &msg, 1, ZLINK_SEND_FLAGS_NONE,
                          NULL, NULL));

        const uint64_t before =
          dealer_core->test_received_source_pipe_pin_count ();
        TEST_ASSERT_EQUAL_INT (
          ZLINK_RECV_OK,
          zlink_recv (dealer, NULL, rparts, 4, &rcount, ZLINK_RECV_FLAGS_NONE));
        TEST_ASSERT_EQUAL_UINT64 (
          before, dealer_core->test_received_source_pipe_pin_count ());
        TEST_ASSERT_EQUAL_UINT (1, rcount);
        TEST_ASSERT_TRUE (msg_equals (&rparts[0], "one-d"));
        zlink_multipart_close (rparts, rcount);
    }

    // 3. DEALER 2-part receive -> pins source pipe via the unified rule.
    {
        zlink_msg_t sparts[2];
        init_msg_str (&sparts[0], "m-0");
        init_msg_str (&sparts[1], "m-1");
        TEST_ASSERT_EQUAL_INT (
          ZLINK_SUBMIT_OK,
          zlink_send_rid (router, &dealer_rid, sparts, 2, ZLINK_SEND_FLAGS_NONE,
                          NULL, NULL));

        const uint64_t before =
          dealer_core->test_received_source_pipe_pin_count ();
        TEST_ASSERT_EQUAL_INT (
          ZLINK_RECV_OK,
          zlink_recv (dealer, NULL, rparts, 4, &rcount, ZLINK_RECV_FLAGS_NONE));
        TEST_ASSERT_EQUAL_UINT64 (
          before + 1, dealer_core->test_received_source_pipe_pin_count ());
        TEST_ASSERT_EQUAL_UINT (2, rcount);
        zlink_multipart_close (rparts, rcount);
    }

    // 4. ROUTER 2-part staging (ENOBUFS) keeps source pipe pin intact.
    {
        zlink_msg_t sparts[2];
        init_msg_str (&sparts[0], "st-0");
        init_msg_str (&sparts[1], "st-1");
        TEST_ASSERT_EQUAL_INT (
          ZLINK_SUBMIT_OK,
          zlink_send (dealer, sparts, 2, ZLINK_SEND_FLAGS_NONE, NULL, NULL));

        const uint64_t before =
          router_core->test_received_source_pipe_pin_count ();
        TEST_ASSERT_EQUAL_INT (
          ZLINK_RECV_BUFFER_TOO_SMALL,
          zlink_router_recv (router, &src, &tok, rparts, 1, &rcount,
                             ZLINK_RECV_FLAGS_NONE));
        TEST_ASSERT_EQUAL_UINT64 (
          before + 1, router_core->test_received_source_pipe_pin_count ());
        TEST_ASSERT_EQUAL_UINT (2, rcount);

        TEST_ASSERT_EQUAL_INT (
          ZLINK_RECV_OK,
          zlink_router_recv (router, &src, &tok, rparts, 2, &rcount,
                             ZLINK_RECV_FLAGS_NONE));
        TEST_ASSERT_EQUAL_UINT (2, rcount);
        zlink_multipart_close (rparts, rcount);
    }

    test_context_socket_close (dealer);
    test_context_socket_close (router);
}

// T1: recv ticks are counted inside the receive turn, so periodic command
// polling at inbound_poll_rate runs in place without acquiring a second socket
// turn. Reverting T1 to poll before entering the turn increments sync
// acquisitions by inbound_poll_rate + 1 instead of inbound_poll_rate.
void test_t1_recv_tick_counted_inside_receive_turn ()
{
    void *sender = test_context_socket (ZLINK_SOCKET_DEALER);
    void *receiver = test_context_socket (ZLINK_SOCKET_DEALER);
    configure_socket (sender);
    configure_socket (receiver);

    const uint64_t large_hwm = 4u * 1024u * 1024u;
    TEST_ASSERT_EQUAL_INT (
      ZLINK_CONFIG_OK,
      zlink_set_option (sender, ZLINK_OPT_SNDHWM, &large_hwm,
                        sizeof (large_hwm)));
    TEST_ASSERT_EQUAL_INT (
      ZLINK_CONFIG_OK,
      zlink_set_option (receiver, ZLINK_OPT_RCVHWM, &large_hwm,
                        sizeof (large_hwm)));

    TEST_ASSERT_EQUAL_INT (ZLINK_BIND_OK,
                           zlink_bind (receiver, "inproc://t1_recv_tick"));
    TEST_ASSERT_EQUAL_INT (ZLINK_CONNECT_OK,
                           zlink_connect (sender, "inproc://t1_recv_tick"));

    // Warm up connection and reset recv ticks on a miss/receive boundary.
    zlink_msg_t warm;
    init_msg_str (&warm, "w");
    TEST_ASSERT_EQUAL_INT (
      ZLINK_SUBMIT_OK,
      zlink_send (sender, &warm, 1, ZLINK_SEND_FLAGS_NONE, NULL, NULL));
    zlink_msg_t rparts[2];
    size_t rcount = 0;
    TEST_ASSERT_EQUAL_INT (
      ZLINK_RECV_OK,
      zlink_recv (receiver, NULL, rparts, 2, &rcount, ZLINK_RECV_FLAGS_NONE));
    zlink_multipart_close (rparts, rcount);

    zlink::socket_base_t *const recv_core = as_socket_handle (receiver).socket;
    TEST_ASSERT_NOT_NULL (recv_core);
    // Wait until inproc connect's temporary async command processor detaches
    // so in-turn periodic command polling runs on the public receive turn.
    recv_core->request_unowned_async_command_processing_stop (true);

    // Queue inbound_poll_rate messages so every receive succeeds on first try.
    const int n = zlink::inbound_poll_rate;
    for (int i = 0; i != n; ++i) {
        zlink_msg_t msg;
        init_msg_str (&msg, "x");
        TEST_ASSERT_EQUAL_INT (
          ZLINK_SUBMIT_OK,
          zlink_send (sender, &msg, 1, ZLINK_SEND_FLAGS_NONE, NULL, NULL));
    }

    uint64_t drains_before = 0;
    recv_core->test_receive_owner_snapshot (NULL, &drains_before, NULL);
    const uint64_t sync_before =
      zlink::socket_lifecycle_coordinator_t::
        test_current_thread_sync_acquisitions ();

    for (int i = 0; i != n; ++i) {
        TEST_ASSERT_EQUAL_INT (
          ZLINK_RECV_OK,
          zlink_recv (receiver, NULL, rparts, 2, &rcount,
                      ZLINK_RECV_FLAGS_NONE));
        TEST_ASSERT_EQUAL_UINT (1, rcount);
        zlink_multipart_close (rparts, rcount);
    }

    const uint64_t sync_after =
      zlink::socket_lifecycle_coordinator_t::
        test_current_thread_sync_acquisitions ();
    uint64_t drains_after = 0;
    recv_core->test_receive_owner_snapshot (NULL, &drains_after, NULL);

    // Periodic command poll still ran, and took 0 extra socket turns.
    TEST_ASSERT_GREATER_THAN_UINT64 (drains_before, drains_after);
    TEST_ASSERT_EQUAL_UINT64 (static_cast<uint64_t> (n),
                              sync_after - sync_before);

    test_context_socket_close (sender);
    test_context_socket_close (receiver);
}

class ledger_test_sink_t : public zlink::i_pipe_events
{
  public:
    ledger_test_sink_t () : write_activated_count (0), terminated_count (0) {}
    void read_activated (zlink::pipe_t *) ZLINK_OVERRIDE {}
    void write_activated (zlink::pipe_t *) ZLINK_OVERRIDE
    {
        write_activated_count.fetch_add (1, std::memory_order_acq_rel);
    }
    void hiccuped (zlink::pipe_t *) ZLINK_OVERRIDE {}
    void pipe_peer_terminated (zlink::pipe_t *, bool) ZLINK_OVERRIDE {}
    void pipe_terminated (zlink::pipe_t *) ZLINK_OVERRIDE
    {
        terminated_count.fetch_add (1, std::memory_order_acq_rel);
    }
    std::atomic<int> write_activated_count;
    std::atomic<int> terminated_count;
};

// L1a: Single-writer seqlock store(relaxed) + release fence preserves
// consistent, monotonic snapshots under concurrent reads and keeps HWM credit
// wakeup (Dekker seq_cst fence pair) intact.
void test_l1a_seqlock_ledger_publish_consistent_and_credit_wake ()
{
    void *owner_sock = test_context_socket (ZLINK_SOCKET_PAIR);
    configure_socket (owner_sock);
    zlink::object_t *owner =
      static_cast<zlink::object_t *> (as_socket_handle (owner_sock).socket);
    zlink::object_t *parents[2] = {owner, owner};
    const uint64_t hwms[2] = {64u * 1024u * 1024u, 64u * 1024u * 1024u};
    const bool conflates[2] = {false, false};
    zlink::pipe_t *pipes[2] = {NULL, NULL};
    TEST_ASSERT_SUCCESS_ERRNO (
      zlink::pipepair (parents, pipes, hwms, conflates));
    ledger_test_sink_t sink_w;
    ledger_test_sink_t sink_r;
    pipes[0]->set_event_sink (&sink_w);
    pipes[1]->set_event_sink (&sink_r);

    // Measure exact accounted bytes for one 64B payload frame.
    // Note: pipe_t::write* transfers ownership of msg_t into _out_pipe without
    // reinitializing the caller's msg_t, so never call msg.close() after true.
    zlink::msg_t probe;
    TEST_ASSERT_EQUAL_INT (0, probe.init_size (64));
    memset (probe.data (), 'L', 64);
    TEST_ASSERT_TRUE (
      pipes[0]->write_single_message_and_flush_no_recursive_hwm_check (&probe));

    uint64_t snd_msgs = 0;
    uint64_t rcv_msgs = 0;
    uint64_t snd_bytes = 0;
    uint64_t rcv_bytes = 0;
    pipes[0]->get_pending_snapshot (&snd_msgs, &rcv_msgs, &snd_bytes,
                                    &rcv_bytes);
    TEST_ASSERT_EQUAL_UINT64 (1, snd_msgs);
    TEST_ASSERT_TRUE (snd_bytes >= 64);
    const uint64_t frame_bytes = snd_bytes;

    // Concurrent snapshot reader vs single-writer seqlock publisher.
    std::atomic<bool> writer_done (false);
    std::atomic<bool> torn_or_nonmonotonic (false);
    std::atomic<uint64_t> snapshots_taken (0);
    std::atomic<uint64_t> snapshots_during_writes (0);

    std::thread reader ([&] () {
        uint64_t prev_msgs = 0;
        uint64_t prev_bytes = 0;
        while (!writer_done.load (std::memory_order_acquire)) {
            uint64_t sm = 0, rm = 0, sb = 0, rb = 0;
            pipes[0]->get_pending_snapshot (&sm, &rm, &sb, &rb);
            if (sm < prev_msgs || sb < prev_bytes || sb != sm * frame_bytes) {
                torn_or_nonmonotonic.store (true, std::memory_order_release);
                break;
            }
            prev_msgs = sm;
            prev_bytes = sb;
            if (sm > 1)
                snapshots_during_writes.fetch_add (1, std::memory_order_acq_rel);
            snapshots_taken.fetch_add (1, std::memory_order_acq_rel);
        }
    });

    // Wait until the reader has taken its first snapshot before starting writes.
    TEST_ASSERT_TRUE (wait_until_condition (
      [&] () {
          return snapshots_taken.load (std::memory_order_acquire) >= 1
                 || torn_or_nonmonotonic.load (std::memory_order_acquire);
      },
      test_condition_timeout_ms));

    const uint64_t min_writes = 2000;
    const uint64_t max_writes = 65536;
    uint64_t total_writes = 1;
    uint64_t overlap_confirmed_at_write = 0;
    const auto write_deadline =
      std::chrono::steady_clock::now ()
      + std::chrono::milliseconds (test_condition_timeout_ms);
    while (total_writes < max_writes
           && !torn_or_nonmonotonic.load (std::memory_order_acquire)) {
        zlink::msg_t m;
        TEST_ASSERT_EQUAL_INT (0, m.init_size (64));
        memset (m.data (), 'M', 64);
        TEST_ASSERT_TRUE (
          pipes[0]->write_single_message_and_flush_no_recursive_hwm_check (&m));
        ++total_writes;

        if (overlap_confirmed_at_write == 0
            && snapshots_during_writes.load (std::memory_order_acquire) > 0) {
            overlap_confirmed_at_write = total_writes;
        }
        // Require at least min_writes AND at least one further write after the
        // reader observed an in-progress write (proving 1 < sm < total_writes).
        if (total_writes >= min_writes && overlap_confirmed_at_write != 0
            && total_writes > overlap_confirmed_at_write) {
            break;
        }
        if ((total_writes & 255u) == 0 && overlap_confirmed_at_write == 0) {
            if (std::chrono::steady_clock::now () >= write_deadline)
                break;
            if (total_writes >= min_writes)
                std::this_thread::sleep_for (std::chrono::microseconds (200));
            else
                std::this_thread::yield ();
        }
    }
    writer_done.store (true, std::memory_order_release);
    reader.join ();

    TEST_ASSERT_FALSE (torn_or_nonmonotonic.load (std::memory_order_acquire));
    TEST_ASSERT_GREATER_THAN_UINT64 (
      0, snapshots_taken.load (std::memory_order_acquire));
    TEST_ASSERT_GREATER_THAN_UINT64 (
      0, snapshots_during_writes.load (std::memory_order_acquire));
    TEST_ASSERT_TRUE (overlap_confirmed_at_write > 1
                      && overlap_confirmed_at_write < total_writes);

    pipes[0]->get_pending_snapshot (&snd_msgs, &rcv_msgs, &snd_bytes,
                                    &rcv_bytes);
    TEST_ASSERT_EQUAL_UINT64 (total_writes, snd_msgs);
    TEST_ASSERT_EQUAL_UINT64 (total_writes * frame_bytes, snd_bytes);

    // Drain reader end and verify inbound ledger matches.
    for (uint64_t i = 0; i != total_writes; ++i) {
        zlink::msg_t m;
        TEST_ASSERT_EQUAL_INT (0, m.init ());
        TEST_ASSERT_TRUE (pipes[1]->read (&m));
        TEST_ASSERT_EQUAL_INT (0, m.close ());
    }
    TEST_ASSERT_EQUAL_UINT64 (total_writes * frame_bytes,
                              pipes[1]->get_bytes_read ());

    pipes[0]->terminate (false);
    pipes[1]->terminate (false);
    int events = 0;
    size_t events_size = sizeof (events);
    TEST_ASSERT_SUCCESS_ERRNO (zlink_get_option (
      owner_sock, ZLINK_OPT_EVENTS, &events, &events_size));
    TEST_ASSERT_EQUAL_INT (1, sink_w.terminated_count.load ());
    TEST_ASSERT_EQUAL_INT (1, sink_r.terminated_count.load ());
    test_context_socket_close (owner_sock);

    // Also verify end-to-end HWM backpressure -> drain -> WRITABLE credit wake
    // still works across a real PAIR socket pair.
    zlink_msg_t rparts[2];
    size_t rcount = 0;
    void *pa = test_context_socket (ZLINK_SOCKET_PAIR);
    void *pb = test_context_socket (ZLINK_SOCKET_PAIR);
    configure_socket (pa);
    configure_socket (pb);
    const uint64_t small_hwm = 1024;
    TEST_ASSERT_EQUAL_INT (
      ZLINK_CONFIG_OK,
      zlink_set_option (pa, ZLINK_OPT_SNDHWM, &small_hwm, sizeof (small_hwm)));
    TEST_ASSERT_EQUAL_INT (
      ZLINK_CONFIG_OK,
      zlink_set_option (pb, ZLINK_OPT_RCVHWM, &small_hwm, sizeof (small_hwm)));
    TEST_ASSERT_EQUAL_INT (ZLINK_BIND_OK, zlink_bind (pb, "inproc://l1a_wake"));
    TEST_ASSERT_EQUAL_INT (ZLINK_CONNECT_OK,
                           zlink_connect (pa, "inproc://l1a_wake"));

    zlink_completion_id_t cid = 0;
    int sent = 0;
    for (int i = 0; i != 32; ++i) {
        zlink_msg_t m;
        TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, zlink_msg_init_size (&m, 400));
        memset (zlink_msg_data (&m), 'W', 400);
        const zlink_submit_result_t rc =
          zlink_send (pa, &m, 1, ZLINK_SEND_FLAGS_DONTWAIT, NULL, &cid);
        if (rc == ZLINK_SUBMIT_BACKPRESSURED)
            break;
        TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_OK, rc);
        ++sent;
    }
    TEST_ASSERT_TRUE (sent > 0);
    TEST_ASSERT_TRUE (cid != 0);

    for (int i = 0; i != sent; ++i) {
        TEST_ASSERT_EQUAL_INT (
          ZLINK_RECV_OK,
          zlink_recv (pb, NULL, rparts, 2, &rcount, ZLINK_RECV_FLAGS_NONE));
        zlink_multipart_close (rparts, rcount);
    }

    zlink_completion_t comp;
    memset (&comp, 0, sizeof (comp));
    comp.struct_size = sizeof (comp);
    TEST_ASSERT_EQUAL_INT (
      ZLINK_RECV_OK,
      zlink_completion_recv (pa, &comp, ZLINK_RECV_FLAGS_NONE));
    TEST_ASSERT_EQUAL_INT (ZLINK_COMPLETION_WRITABLE, comp.kind);
    TEST_ASSERT_EQUAL_UINT64 (cid, comp.completion_id);
    zlink_completion_close (&comp);

    test_context_socket_close (pa);
    test_context_socket_close (pb);
}

void count_read_ledger_publication (
  zlink::pipe_t *pipe_, zlink::pipe_decoder_credit_test_point_t point_,
  void *userdata_)
{
    LIBZLINK_UNUSED (pipe_);
    if (point_ == zlink::pipe_decoder_read_ledger_published)
        static_cast<std::atomic<int> *> (userdata_)->fetch_add (1);
}

// Writes a whole record, or rolls it back and leaves the writer waiting for
// credit when it does not fit. Returns its accounted bytes, 0 when refused.
uint64_t try_write_record (zlink::pipe_t *pipe_, size_t part_count_)
{
    uint64_t bytes = 0;
    for (size_t i = 0; i < part_count_; ++i) {
        zlink::msg_t part;
        TEST_ASSERT_EQUAL_INT (0, part.init_size (100 + i));
        if (i + 1 < part_count_)
            part.set_flags (zlink::msg_t::more);
        bytes += zlink::pipe_t::test_frame_accounted_bytes (&part);
        if (!pipe_->write (&part)) {
            TEST_ASSERT_EQUAL_INT (0, part.close ());
            pipe_->rollback ();
            return 0;
        }
    }
    pipe_->flush ();
    return bytes;
}

// Takes one record, its parts behind the first one either in one step or one
// by one. Asserts nothing: it runs with the credit hook installed.
bool take_record_parts (zlink::pipe_t *reader_, zlink::msg_t *parts_,
                        size_t part_count_, bool whole_tail_)
{
    if (!reader_->read (&parts_[0]))
        return false;
    if (whole_tail_ && part_count_ > 1) {
        size_t tail_count = 0;
        if (!reader_->inspect_record_tail (&tail_count)
            || tail_count != part_count_ - 1)
            return false;
        reader_->read_record_tail (&parts_[1], tail_count);
        return true;
    }
    for (size_t i = 1; i < part_count_; ++i)
        if (!reader_->read (&parts_[i]))
            return false;
    return true;
}

void read_record (zlink::pipe_t *reader_, size_t part_count_, bool whole_tail_,
                  std::atomic<int> *publications_)
{
    zlink::msg_t parts[4];
    for (size_t i = 0; i < part_count_; ++i)
        TEST_ASSERT_EQUAL_INT (0, parts[i].init ());
    bool taken = false;
    {
        const pipe_credit_hook_guard_t hook (&count_read_ledger_publication,
                                             publications_);
        taken = take_record_parts (reader_, parts, part_count_, whole_tail_);
    }
    TEST_ASSERT_TRUE (taken);
    for (size_t i = 0; i < part_count_; ++i) {
        TEST_ASSERT_EQUAL_UINT64 (100 + i, parts[i].size ());
        TEST_ASSERT_EQUAL_INT (0, parts[i].close ());
    }
}

size_t ledger_part_count (size_t record_)
{
    return 1 + record_ % 4;
}

struct record_tail_ledger_t
{
    record_tail_ledger_t () : publications (0), refusals (0) {}
    // Per record: the reader's byte total, the bytes a snapshot still sees
    // queued, and how often the writer was woken so far.
    std::vector<uint64_t> bytes_read;
    std::vector<uint64_t> queued;
    std::vector<int> wakes;
    std::atomic<int> publications;
    int refusals;
};

void drain_records (zlink::transport_lane_t lane_, bool whole_tail_,
                    size_t record_count_, record_tail_ledger_t *ledger_)
{
    void *owner_sock = test_context_socket (ZLINK_SOCKET_PAIR);
    configure_socket (owner_sock);
    zlink::socket_base_t *const owner = as_socket_handle (owner_sock).socket;
    zlink::object_t *parents[2] = {owner, owner};
    const uint64_t hwms[2] = {2048, 2048};
    const bool conflates[2] = {false, false};
    zlink::pipepair_options_t options;
    options.lane = lane_;
    ledger_test_sink_t sinks[2];
    zlink::pipe_t *pipes[2] = {NULL, NULL};
    TEST_ASSERT_SUCCESS_ERRNO (
      zlink::pipepair (parents, pipes, hwms, conflates, options));
    pipes[0]->set_event_sink (&sinks[0]);
    pipes[1]->set_event_sink (&sinks[1]);

    std::deque<uint64_t> queued;
    uint64_t queued_bytes = 0;
    size_t written = 0;
    for (size_t record = 0; record < record_count_; ++record) {
        // Fill the queue until it refuses, so a waiting writer watches every
        // read. A few records always stay queued behind the one read below.
        while (written < record_count_ && queued.size () < 8) {
            const uint64_t bytes =
              try_write_record (pipes[0], ledger_part_count (written));
            if (bytes == 0) {
                ++ledger_->refusals;
                break;
            }
            queued.push_back (bytes);
            queued_bytes += bytes;
            ++written;
        }
        TEST_ASSERT_FALSE (queued.empty ());
        read_record (pipes[1], ledger_part_count (record), whole_tail_,
                     &ledger_->publications);
        queued_bytes -= queued.front ();
        queued.pop_front ();

        uint64_t provisional = 77;
        uint64_t committed = 77;
        pipes[0]->test_snapshot_outbound_queue_accounting (
          pipes[1], &provisional, &committed);
        TEST_ASSERT_EQUAL_UINT64 (0, provisional);
        TEST_ASSERT_EQUAL_UINT64 (queued_bytes, committed);
        ledger_->queued.push_back (committed);
        ledger_->bytes_read.push_back (pipes[1]->get_bytes_read ());
        TEST_ASSERT_SUCCESS_ERRNO (owner->test_process_commands_only ());
        ledger_->wakes.push_back (sinks[0].write_activated_count.load ());
    }

    pipes[0]->terminate (false);
    pipes[1]->terminate (false);
    int events = 0;
    size_t events_size = sizeof (events);
    TEST_ASSERT_SUCCESS_ERRNO (zlink_get_option (owner_sock, ZLINK_OPT_EVENTS,
                                                 &events, &events_size));
    test_context_socket_close (owner_sock);
}

// L1c: Reading the parts behind the first one in one step leaves the same
// ledger, record by record, as reading them one by one: the same byte total,
// the same queued bytes in a snapshot taken while later records wait (so the
// published prefix of a finished record is gone), one publication per record,
// and the writer woken after the same records.
void run_record_tail_ledger (zlink::transport_lane_t lane_)
{
    const size_t record_count = 64;
    record_tail_ledger_t by_part;
    record_tail_ledger_t whole;
    drain_records (lane_, false, record_count, &by_part);
    drain_records (lane_, true, record_count, &whole);
    TEST_ASSERT_EQUAL_INT (by_part.refusals, whole.refusals);
    if (lane_ == zlink::transport_lane_application) {
        TEST_ASSERT_TRUE (by_part.refusals > 0);
        TEST_ASSERT_TRUE (by_part.wakes.back () > 0);
    }
    TEST_ASSERT_EQUAL_INT (record_count, by_part.publications.load ());
    TEST_ASSERT_EQUAL_INT (record_count, whole.publications.load ());
    for (size_t i = 0; i < record_count; ++i) {
        TEST_ASSERT_EQUAL_UINT64 (by_part.bytes_read[i], whole.bytes_read[i]);
        TEST_ASSERT_EQUAL_UINT64 (by_part.queued[i], whole.queued[i]);
        TEST_ASSERT_EQUAL_INT (by_part.wakes[i], whole.wakes[i]);
    }
}

void test_l1c_record_tail_ledger_matches_part_by_part_reads ()
{
    run_record_tail_ledger (zlink::transport_lane_application);
    run_record_tail_ledger (zlink::transport_lane_completion);
}

// L1b: Committed outbound bytes are published once via _bytes_written; single-
// part sends perform 0 provisional publishes, multipart provisional/commit/
// rollback snapshots are exact, and concurrent snapshots never double-count.
void test_l1b_unified_outbound_accounting_no_double_count ()
{
    void *owner_sock = test_context_socket (ZLINK_SOCKET_PAIR);
    configure_socket (owner_sock);
    zlink::object_t *owner =
      static_cast<zlink::object_t *> (as_socket_handle (owner_sock).socket);
    zlink::object_t *parents[2] = {owner, owner};
    const uint64_t hwms[2] = {64u * 1024u * 1024u, 64u * 1024u * 1024u};
    const bool conflates[2] = {false, false};
    zlink::pipe_t *pipes[2] = {NULL, NULL};
    TEST_ASSERT_SUCCESS_ERRNO (
      zlink::pipepair (parents, pipes, hwms, conflates));
    ledger_test_sink_t sink_w;
    ledger_test_sink_t sink_r;
    pipes[0]->set_event_sink (&sink_w);
    pipes[1]->set_event_sink (&sink_r);

    // 1. Single-part writes perform 0 provisional publishes and report exact
    // committed bytes through _bytes_written.
    const uint64_t prov_pub_before =
      pipes[0]->test_outbound_provisional_publish_count ();
    zlink::msg_t single;
    TEST_ASSERT_EQUAL_INT (0, single.init_size (100));
    memset (single.data (), 'A', 100);
    TEST_ASSERT_TRUE (
      pipes[0]->write_single_message_and_flush_no_recursive_hwm_check (
        &single));
    TEST_ASSERT_EQUAL_UINT64 (
      prov_pub_before, pipes[0]->test_outbound_provisional_publish_count ());

    uint64_t provisional = 999;
    uint64_t committed = 999;
    pipes[0]->test_snapshot_outbound_queue_accounting (
      pipes[1], &provisional, &committed);
    TEST_ASSERT_EQUAL_UINT64 (0, provisional);
    TEST_ASSERT_TRUE (committed >= 100);
    const uint64_t single_frame_bytes = committed;

    // 2. Multipart part 0 (more) -> provisional > 0, committed unchanged.
    zlink::msg_t p0;
    TEST_ASSERT_EQUAL_INT (0, p0.init_size (100));
    p0.set_flags (zlink::msg_t::more);
    TEST_ASSERT_TRUE (pipes[0]->write (&p0));
    TEST_ASSERT_EQUAL_UINT64 (
      prov_pub_before + 1,
      pipes[0]->test_outbound_provisional_publish_count ());
    pipes[0]->test_snapshot_outbound_queue_accounting (
      pipes[1], &provisional, &committed);
    TEST_ASSERT_EQUAL_UINT64 (single_frame_bytes, provisional);
    TEST_ASSERT_EQUAL_UINT64 (single_frame_bytes, committed);

    // 3. Multipart part 1 (final) -> provisional cleared to 0 before ledger
    // advances, committed == 3 * single_frame_bytes.
    zlink::msg_t p1;
    TEST_ASSERT_EQUAL_INT (0, p1.init_size (100));
    TEST_ASSERT_TRUE (pipes[0]->write (&p1));
    pipes[0]->flush ();
    TEST_ASSERT_EQUAL_UINT64 (
      prov_pub_before + 2,
      pipes[0]->test_outbound_provisional_publish_count ());
    pipes[0]->test_snapshot_outbound_queue_accounting (
      pipes[1], &provisional, &committed);
    TEST_ASSERT_EQUAL_UINT64 (0, provisional);
    TEST_ASSERT_EQUAL_UINT64 (3 * single_frame_bytes, committed);

    // 4. Staged part 0 followed by rollback clears provisional back to 0.
    zlink::msg_t p_rb;
    TEST_ASSERT_EQUAL_INT (0, p_rb.init_size (100));
    p_rb.set_flags (zlink::msg_t::more);
    TEST_ASSERT_TRUE (pipes[0]->write (&p_rb));
    pipes[0]->test_snapshot_outbound_queue_accounting (
      pipes[1], &provisional, &committed);
    TEST_ASSERT_EQUAL_UINT64 (single_frame_bytes, provisional);
    pipes[0]->rollback ();
    pipes[0]->test_snapshot_outbound_queue_accounting (
      pipes[1], &provisional, &committed);
    TEST_ASSERT_EQUAL_UINT64 (0, provisional);
    TEST_ASSERT_EQUAL_UINT64 (3 * single_frame_bytes, committed);

    // 5. Concurrent multipart commit vs snapshot reader: never double-counts
    // the staged prefix during commit.
    const uint64_t initial_committed = 3 * single_frame_bytes;
    std::atomic<uint64_t> max_possible_total (initial_committed);
    std::atomic<bool> writer_done (false);
    std::atomic<bool> double_counted (false);
    std::atomic<uint64_t> snapshots_taken (0);
    std::atomic<uint64_t> snapshots_during_writes (0);

    std::thread reader ([&] () {
        while (!writer_done.load (std::memory_order_acquire)) {
            uint64_t pr = 0;
            uint64_t cm = 0;
            pipes[0]->test_snapshot_outbound_queue_accounting (pipes[1], &pr,
                                                               &cm);
            const uint64_t bound =
              max_possible_total.load (std::memory_order_acquire);
            if (pr + cm > bound) {
                double_counted.store (true, std::memory_order_release);
                break;
            }
            if (pr > 0 || cm > initial_committed)
                snapshots_during_writes.fetch_add (1, std::memory_order_acq_rel);
            snapshots_taken.fetch_add (1, std::memory_order_acq_rel);
        }
    });

    TEST_ASSERT_TRUE (wait_until_condition (
      [&] () {
          return snapshots_taken.load (std::memory_order_acquire) >= 1
                 || double_counted.load (std::memory_order_acquire);
      },
      test_condition_timeout_ms));

    const uint64_t min_rounds = 500;
    const uint64_t max_rounds = 16384;
    uint64_t completed_rounds = 0;
    uint64_t overlap_confirmed_at_round = 0;
    const auto round_deadline =
      std::chrono::steady_clock::now ()
      + std::chrono::milliseconds (test_condition_timeout_ms);
    while (completed_rounds < max_rounds
           && !double_counted.load (std::memory_order_acquire)) {
        // Advance upper bound before writing the next 2-part record.
        max_possible_total.fetch_add (2 * single_frame_bytes,
                                      std::memory_order_release);
        zlink::msg_t a;
        zlink::msg_t b;
        TEST_ASSERT_EQUAL_INT (0, a.init_size (100));
        a.set_flags (zlink::msg_t::more);
        TEST_ASSERT_EQUAL_INT (0, b.init_size (100));
        TEST_ASSERT_TRUE (pipes[0]->write (&a));
        TEST_ASSERT_TRUE (pipes[0]->write (&b));
        pipes[0]->flush ();
        ++completed_rounds;

        if (overlap_confirmed_at_round == 0
            && snapshots_during_writes.load (std::memory_order_acquire) > 0) {
            overlap_confirmed_at_round = completed_rounds;
        }
        if (completed_rounds >= min_rounds && overlap_confirmed_at_round != 0
            && completed_rounds > overlap_confirmed_at_round) {
            break;
        }
        if ((completed_rounds & 127u) == 0 && overlap_confirmed_at_round == 0) {
            if (std::chrono::steady_clock::now () >= round_deadline)
                break;
            if (completed_rounds >= min_rounds)
                std::this_thread::sleep_for (std::chrono::microseconds (200));
            else
                std::this_thread::yield ();
        }
    }
    writer_done.store (true, std::memory_order_release);
    reader.join ();
    TEST_ASSERT_FALSE (double_counted.load (std::memory_order_acquire));
    TEST_ASSERT_GREATER_THAN_UINT64 (
      0, snapshots_taken.load (std::memory_order_acquire));
    TEST_ASSERT_GREATER_THAN_UINT64 (
      0, snapshots_during_writes.load (std::memory_order_acquire));
    TEST_ASSERT_TRUE (overlap_confirmed_at_round > 0
                      && overlap_confirmed_at_round < completed_rounds);

    pipes[0]->test_snapshot_outbound_queue_accounting (
      pipes[1], &provisional, &committed);
    TEST_ASSERT_EQUAL_UINT64 (0, provisional);
    TEST_ASSERT_EQUAL_UINT64 ((3 + 2 * completed_rounds) * single_frame_bytes,
                              committed);

    pipes[0]->terminate (false);
    pipes[1]->terminate (false);
    int events = 0;
    size_t events_size = sizeof (events);
    TEST_ASSERT_SUCCESS_ERRNO (zlink_get_option (
      owner_sock, ZLINK_OPT_EVENTS, &events, &events_size));
    TEST_ASSERT_EQUAL_INT (1, sink_w.terminated_count.load ());
    TEST_ASSERT_EQUAL_INT (1, sink_r.terminated_count.load ());
    test_context_socket_close (owner_sock);
}

// Regression test for T1 (#56): periodic in-turn command polling inside
// receive_once_guarded must run BEFORE prepare_receive_attempt() arms the
// public part-receive delivery hold. Otherwise an activate_read for an idle
// count-1 TCP pipe Pk drained on the inbound_poll_rate tick is suppressed by
// completion_blocked_by_public_delivery(Pk) and overwritten when
// bind_public_part_receive_delivery_hold(Pj) binds to another active pipe Pj,
// permanently stalling Pk on multi-connection DEALER TCP 4 KB workloads.
void test_t1_multiconn_dealer_tcp_4kb_no_stalled_pipe ()
{
    const size_t k_clients = 8;
    // static: MSVC wants a capture for a local constant used inside the lambdas.
    static const size_t k_payload_bytes = 4096;
    const size_t poll_rate = static_cast<size_t> (zlink::inbound_poll_rate);
    const size_t per_active_burst = (poll_rate / 2) + 1;
    // One extra message sent after per_active_burst is decoded forces the
    // session engine's post-decode flush() of the burst to complete before the
    // next async_read decodes the confirming message.
    const size_t per_active_total = per_active_burst + 1;
    const uint64_t frame_accounted_bytes =
      static_cast<uint64_t> (k_payload_bytes) + sizeof (zlink::msg_t);
    const uint64_t required_rcvhwm =
      static_cast<uint64_t> (per_active_total + 4) * frame_accounted_bytes;

    void *server = test_context_socket (ZLINK_SOCKET_DEALER);
    configure_socket (server);
    TEST_ASSERT_EQUAL_INT (
      ZLINK_CONFIG_OK,
      zlink_set_option (server, ZLINK_OPT_RCVHWM, &required_rcvhwm,
                        sizeof (required_rcvhwm)));
    const int rcvtimeo_ms = 500;
    TEST_ASSERT_EQUAL_INT (
      ZLINK_CONFIG_OK,
      zlink_set_option (server, ZLINK_OPT_RCVTIMEO, &rcvtimeo_ms,
                        sizeof (rcvtimeo_ms)));

    TEST_ASSERT_EQUAL_INT (ZLINK_BIND_OK,
                           zlink_bind (server, "tcp://127.0.0.1:*"));
    char endpoint[256];
    size_t endpoint_len = sizeof (endpoint);
    TEST_ASSERT_EQUAL_INT (
      ZLINK_CONFIG_OK,
      zlink_get_option (server, ZLINK_OPT_LAST_ENDPOINT, endpoint,
                        &endpoint_len));

    char client_rids[k_clients][16];
    void *clients[k_clients];
    for (size_t i = 0; i < k_clients; ++i) {
        snprintf (client_rids[i], sizeof (client_rids[i]), "T1-C%u",
                  static_cast<unsigned> (i));
        clients[i] = test_context_socket (ZLINK_SOCKET_DEALER);
        configure_socket (clients[i]);
        TEST_ASSERT_EQUAL_INT (
          ZLINK_CONFIG_OK,
          zlink_set_routing_id (clients[i], client_rids[i],
                                strlen (client_rids[i])));
        TEST_ASSERT_EQUAL_INT (ZLINK_CONNECT_OK,
                               zlink_connect (clients[i], endpoint));
    }

    auto send_tagged_4kb = [] (void *sock_, uint32_t client_id_, uint32_t seq_,
                               bool two_part_) {
        zlink_msg_t parts[2];
        TEST_ASSERT_EQUAL_INT (
          ZLINK_CONFIG_OK, zlink_msg_init_size (&parts[0], k_payload_bytes));
        unsigned char *buf =
          static_cast<unsigned char *> (zlink_msg_data (&parts[0]));
        memset (buf, 0x5a, k_payload_bytes);
        memcpy (buf, &client_id_, sizeof (client_id_));
        memcpy (buf + 4, &seq_, sizeof (seq_));
        if (two_part_) {
            TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, zlink_msg_init (&parts[1]));
        }
        const zlink_submit_result_t rc = zlink_send (
          sock_, parts, two_part_ ? 2u : 1u, ZLINK_SEND_FLAGS_NONE, NULL, NULL);
        TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_OK, rc);
        zlink_multipart_close (parts, two_part_ ? 2u : 1u);
    };

    auto try_recv_tagged_4kb_flags = [] (void *sock_, zlink_recv_flags_t flags_,
                                         uint32_t *client_id_out_,
                                         uint32_t *seq_out_,
                                         size_t *part_count_out_)
      -> zlink_recv_result_t {
        const zlink_routing_id_t *src = NULL;
        zlink_msg_t parts[2];
        size_t count = 0;
        const zlink_recv_result_t rc =
          zlink_recv (sock_, &src, parts, 2u, &count, flags_);
        if (rc != ZLINK_RECV_OK)
            return rc;
        TEST_ASSERT_NULL (src);
        TEST_ASSERT_TRUE (count >= 1u && count <= 2u);
        TEST_ASSERT_EQUAL_UINT64 (k_payload_bytes, zlink_msg_size (&parts[0]));
        const unsigned char *buf =
          static_cast<const unsigned char *> (zlink_msg_data (&parts[0]));
        memcpy (client_id_out_, buf, sizeof (*client_id_out_));
        memcpy (seq_out_, buf + 4, sizeof (*seq_out_));
        if (part_count_out_)
            *part_count_out_ = count;
        zlink_multipart_close (parts, count);
        return ZLINK_RECV_OK;
    };

    auto recv_tagged_4kb = [&] (void *sock_, uint32_t *client_id_out_,
                                uint32_t *seq_out_, size_t *part_count_out_) {
        TEST_ASSERT_EQUAL_INT (
          ZLINK_RECV_OK,
          try_recv_tagged_4kb_flags (sock_, ZLINK_RECV_FLAGS_NONE,
                                     client_id_out_, seq_out_,
                                     part_count_out_));
    };

    // Warmup: ensure all 8 TCP count-1 pipes are attached and ready.
    bool ready_seen[k_clients] = {};
    for (size_t i = 0; i < k_clients; ++i)
        send_tagged_4kb (clients[i], static_cast<uint32_t> (i), 0u, false);
    for (size_t i = 0; i < k_clients; ++i) {
        uint32_t cid = 0;
        uint32_t seq = 0;
        recv_tagged_4kb (server, &cid, &seq, NULL);
        TEST_ASSERT_TRUE (cid < k_clients);
        TEST_ASSERT_EQUAL_UINT32 (0u, seq);
        ready_seen[cid] = true;
    }
    for (size_t i = 0; i < k_clients; ++i)
        TEST_ASSERT_TRUE (ready_seen[i]);

    zlink::socket_base_t *const server_core = as_socket_handle (server).socket;
    TEST_ASSERT_NOT_NULL (server_core);
    zlink::mailbox_t *const server_mailbox =
      static_cast<zlink::mailbox_t *> (server_core->get_mailbox ());
    TEST_ASSERT_NOT_NULL (server_mailbox);

    zlink::pipe_t *server_pipes[k_clients] = {};
    for (size_t i = 0; i < k_clients; ++i) {
        uint64_t pair_id = 0;
        uint64_t pair_gen = 0;
        bool ready = false;
        TEST_ASSERT_TRUE (server_core->test_pair_identity_for_peer (
          reinterpret_cast<const unsigned char *> (client_rids[i]),
          strlen (client_rids[i]), &pair_id, &pair_gen, &ready));
        TEST_ASSERT_TRUE (ready);
        server_pipes[i] =
          server_core->test_retain_application_pipe (pair_id, pair_gen);
        TEST_ASSERT_NOT_NULL (server_pipes[i]);
        TEST_ASSERT_TRUE (server_pipes[i]->planned_in_hwm ()
                          >= required_rcvhwm);
    }

    auto dump_server_pipe_state = [&] (const char *stage_, size_t round_,
                                       size_t step_) {
        fprintf (stderr,
                 "[T1-DIAG] stage=%s round=%zu step=%zu mailbox_hint=%d\n",
                 stage_, round_, step_,
                 server_mailbox->has_command_pending_hint () ? 1 : 0);
        for (size_t i = 0; i < k_clients; ++i) {
            zlink::pipe_t *const p = server_pipes[i];
            fprintf (stderr,
                     "  pipe[%zu] (%s): pending_msgs=%llu pending_bytes=%llu "
                     "planned_in_hwm=%llu applied_in_hwm=%llu msgs_read=%llu "
                     "active=%d\n",
                     i, client_rids[i],
                     static_cast<unsigned long long> (
                       p->get_rcv_pending_msgs_approx ()),
                     static_cast<unsigned long long> (
                       p->get_rcv_pending_bytes_approx ()),
                     static_cast<unsigned long long> (p->planned_in_hwm ()),
                     static_cast<unsigned long long> (p->applied_in_hwm ()),
                     static_cast<unsigned long long> (p->get_msgs_read ()),
                     p->public_receive_active_cached () ? 1 : 0);
        }
        fflush (stderr);
    };

    // Phase 1: deterministic tick-collision trigger.
    // On every round:
    // 1. Drain server empty so all pipes sleep and recv_ticks == 0.
    // 2. Push per_active_burst x 4 KB on clients[0] and clients[1], wait for
    //    both server pipes to decode them, then push one confirming 4 KB
    //    message per active client and wait for per_active_total so all
    //    per_active_burst messages and both activate_read commands are flushed.
    // 3. Receive message 0 with DONTWAIT: attempt 1 sees EAGAIN, runs
    //    process_commands(0, false) to activate P0/P1, calls reset_recv_ticks()
    //    (exact recv_ticks == 0), and reads message 0 on the retry.
    // 4. Receive (poll_rate - 1) more messages with DONTWAIT (every one hits
    //    the fast path without blocking, advancing recv_ticks from 0 to
    //    poll_rate - 1 exactly) while tail messages remain buffered on P0/P1.
    // 5. Send one 4 KB message on an idle client k >= 2 and wait until its
    //    frame is queued and activate_read(Pk) is pending in the server
    //    mailbox before receive #poll_rate triggers tick_recv_in_turn.
    const size_t expected_active_tail = 2 * per_active_total - poll_rate;
    for (size_t round = 0; round < k_clients - 2; ++round) {
        const zlink_routing_id_t *src = NULL;
        zlink_msg_t dummy[2];
        size_t dummy_count = 0;
        TEST_ASSERT_EQUAL_INT (
          ZLINK_RECV_NO_DATA,
          zlink_recv (server, &src, dummy, 2u, &dummy_count,
                      ZLINK_RECV_FLAGS_DONTWAIT));

        for (size_t m = 0; m < per_active_burst; ++m) {
            send_tagged_4kb (clients[0], 0u,
                             static_cast<uint32_t> (round * 2000 + m + 1),
                             false);
            send_tagged_4kb (clients[1], 1u,
                             static_cast<uint32_t> (round * 2000 + m + 1),
                             false);
        }
        if (!wait_until_condition (
              [&] () {
                  return server_pipes[0]->get_rcv_pending_msgs_approx ()
                           >= per_active_burst
                         && server_pipes[1]->get_rcv_pending_msgs_approx ()
                              >= per_active_burst;
              },
              test_condition_timeout_ms)) {
            dump_server_pipe_state ("wait_active_burst", round, 0);
            TEST_FAIL_MESSAGE (
              "timed out waiting for active burst to arrive on P0/P1");
        }

        send_tagged_4kb (
          clients[0], 0u,
          static_cast<uint32_t> (round * 2000 + per_active_burst + 1), false);
        send_tagged_4kb (
          clients[1], 1u,
          static_cast<uint32_t> (round * 2000 + per_active_burst + 1), false);
        if (!wait_until_condition (
              [&] () {
                  return server_pipes[0]->get_rcv_pending_msgs_approx ()
                           >= per_active_total
                         && server_pipes[1]->get_rcv_pending_msgs_approx ()
                              >= per_active_total
                         && server_mailbox->has_command_pending_hint ();
              },
              test_condition_timeout_ms)) {
            dump_server_pipe_state ("wait_active_flush_confirm", round, 0);
            TEST_FAIL_MESSAGE (
              "timed out waiting for flush confirmation on P0/P1");
        }

        // Message 0 wakes P0/P1 via DONTWAIT timeout==0 drain and resets
        // recv_ticks to 0; messages 1..(poll_rate-1) advance recv_ticks to
        // (poll_rate - 1) exactly.
        for (size_t m = 0; m < poll_rate; ++m) {
            uint32_t cid = 0;
            uint32_t seq = 0;
            const zlink_recv_result_t rc = try_recv_tagged_4kb_flags (
              server, ZLINK_RECV_FLAGS_DONTWAIT, &cid, &seq, NULL);
            if (rc != ZLINK_RECV_OK) {
                dump_server_pipe_state ("phase1_dontwait_recv", round, m);
                TEST_ASSERT_EQUAL_INT (ZLINK_RECV_OK, rc);
            }
            TEST_ASSERT_TRUE (cid == 0u || cid == 1u);
        }

        if (server_mailbox->has_command_pending_hint ()) {
            dump_server_pipe_state ("unexpected_mailbox_hint_before_wake",
                                    round, poll_rate);
            TEST_FAIL_MESSAGE (
              "unexpected pending command in server mailbox before waking Pk");
        }

        const uint32_t woken_client = static_cast<uint32_t> (2 + round);
        const uint32_t woken_seq = static_cast<uint32_t> (900000 + round);
        send_tagged_4kb (clients[woken_client], woken_client, woken_seq, false);
        // Wait until the TCP I/O thread has queued the frame on Pk and
        // delivered activate_read(Pk) to the server mailbox before receive
        // #poll_rate triggers tick_recv_in_turn(poll_rate).
        if (!wait_until_condition (
              [&] () {
                  return server_pipes[woken_client]
                             ->get_rcv_pending_msgs_approx ()
                           >= 1
                         && server_mailbox->has_command_pending_hint ();
              },
              test_condition_timeout_ms)) {
            dump_server_pipe_state ("wait_woken_mailbox", round, woken_client);
            TEST_FAIL_MESSAGE (
              "timed out waiting for activate_read(Pk) in server mailbox");
        }

        // Receive remaining tail messages from P0/P1 plus the 1 woken message
        // from client k. The very first receive here hits
        // tick_recv_in_turn(poll_rate).
        size_t active_tail_seen = 0;
        bool got_woken = false;
        for (size_t m = 0; m < expected_active_tail + 1; ++m) {
            uint32_t cid = 0;
            uint32_t seq = 0;
            const zlink_recv_result_t rc = try_recv_tagged_4kb_flags (
              server, ZLINK_RECV_FLAGS_NONE, &cid, &seq, NULL);
            if (rc != ZLINK_RECV_OK) {
                dump_server_pipe_state ("phase1_tail_recv", round, m);
                TEST_ASSERT_EQUAL_INT (ZLINK_RECV_OK, rc);
            }
            if (cid == 0u || cid == 1u)
                ++active_tail_seen;
            else if (cid == woken_client && seq == woken_seq)
                got_woken = true;
        }
        TEST_ASSERT_EQUAL_UINT64 (expected_active_tail, active_tail_seen);
        TEST_ASSERT_TRUE (got_woken);
    }

    // Phase 2: concurrent 8-client 2-part 4 KB TCP traffic crossing
    // inbound_poll_rate multiple times (matching CI multi smoke shape).
    const size_t k_per_client = 256;
    std::thread sender ([&] () {
        for (size_t s = 0; s < k_per_client; ++s) {
            for (size_t i = 0; i < k_clients; ++i) {
                send_tagged_4kb (clients[i], static_cast<uint32_t> (i),
                                 static_cast<uint32_t> (s + 1), true);
            }
        }
    });

    size_t per_client_received[k_clients] = {};
    const size_t total_expected = k_clients * k_per_client;
    for (size_t n = 0; n < total_expected; ++n) {
        uint32_t cid = 0;
        uint32_t seq = 0;
        size_t part_count = 0;
        const zlink_recv_result_t rc = try_recv_tagged_4kb_flags (
          server, ZLINK_RECV_FLAGS_NONE, &cid, &seq, &part_count);
        if (rc != ZLINK_RECV_OK) {
            dump_server_pipe_state ("phase2_recv", 0, n);
            TEST_ASSERT_EQUAL_INT (ZLINK_RECV_OK, rc);
        }
        TEST_ASSERT_EQUAL_UINT64 (2u, part_count);
        TEST_ASSERT_TRUE (cid < k_clients);
        ++per_client_received[cid];
    }
    sender.join ();

    for (size_t i = 0; i < k_clients; ++i)
        TEST_ASSERT_EQUAL_UINT64 (k_per_client, per_client_received[i]);

    for (size_t i = 0; i < k_clients; ++i)
        server_core->test_release_pipe (server_pipes[i]);
    for (size_t i = 0; i < k_clients; ++i)
        test_context_socket_close (clients[i]);
    test_context_socket_close (server);
}
} // namespace

int main ()
{
    setup_test_environment ();

    UNITY_BEGIN ();
    RUN_TEST (test_rx1_router_multipart_direct_adopt_exact_excess_and_short);
    RUN_TEST (test_rx1_dealer_multipart_direct_adopt_exact_excess_and_short);
    RUN_TEST (test_p1_unified_source_pipe_pin_rule_dealer_and_router);
    RUN_TEST (test_t1_recv_tick_counted_inside_receive_turn);
    RUN_TEST (test_t1_multiconn_dealer_tcp_4kb_no_stalled_pipe);
    RUN_TEST (test_l1a_seqlock_ledger_publish_consistent_and_credit_wake);
    RUN_TEST (test_l1b_unified_outbound_accounting_no_double_count);
    RUN_TEST (test_l1c_record_tail_ledger_matches_part_by_part_reads);
    return UNITY_END ();
}
