/* SPDX-License-Identifier: MPL-2.0 */

// Unit tests for receive-path and ledger structure improvements (#56):
// - RX1: direct multipart adopt into caller slots (ROUTER and DEALER)
// - P1: unified source-pipe lifetime pin rule (only when outliving turn)
// - T1: in-turn recv tick counting
// - L1: single-writer seqlock store+fence and unified outbound byte accounting

#include "testutil.hpp"
#include "testutil_unity.hpp"

#include "api/socket/socket_api_internal.hpp"
#include "api/socket/socket_request_reply_internal.hpp"
#include "core/msg.hpp"
#include "core/pipe.hpp"
#include "sockets/common/socket_base.hpp"
#include "sockets/router/router.hpp"
#include "utils/config.hpp"

#include <atomic>
#include <cstring>
#include <thread>
#include <vector>

SETUP_TEARDOWN_TESTCONTEXT

namespace
{
const int test_timeout_ms = 2000;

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

        const uint64_t before =
          zlink::socket_reqrep_internal::test_multipart_direct_adopt_count ();
        TEST_ASSERT_EQUAL_INT (
          ZLINK_RECV_OK,
          zlink_router_recv (router, &src, &tok, rparts, 2, &rcount,
                             ZLINK_RECV_FLAGS_NONE));
        const uint64_t after =
          zlink::socket_reqrep_internal::test_multipart_direct_adopt_count ();
        TEST_ASSERT_EQUAL_UINT64 (before + 1, after);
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

        const uint64_t before =
          zlink::socket_reqrep_internal::test_multipart_direct_adopt_count ();
        TEST_ASSERT_EQUAL_INT (
          ZLINK_RECV_OK,
          zlink_router_recv (router, &src, &tok, rparts, 5, &rcount,
                             ZLINK_RECV_FLAGS_NONE));
        const uint64_t after =
          zlink::socket_reqrep_internal::test_multipart_direct_adopt_count ();
        TEST_ASSERT_EQUAL_UINT64 (before + 1, after);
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

        const uint64_t before =
          zlink::socket_reqrep_internal::test_multipart_direct_adopt_count ();
        errno = 0;
        TEST_ASSERT_EQUAL_INT (
          ZLINK_RECV_BUFFER_TOO_SMALL,
          zlink_router_recv (router, &src, &tok, rparts, 2, &rcount,
                             ZLINK_RECV_FLAGS_NONE));
        TEST_ASSERT_EQUAL_INT (ENOBUFS, zlink_errno ());
        TEST_ASSERT_EQUAL_UINT (3, rcount);
        TEST_ASSERT_EQUAL_UINT64 (
          before,
          zlink::socket_reqrep_internal::test_multipart_direct_adopt_count ());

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

        const uint64_t before =
          zlink::socket_reqrep_internal::test_multipart_direct_adopt_count ();
        TEST_ASSERT_EQUAL_INT (
          ZLINK_RECV_OK,
          zlink_router_recv (router, &src, &tok, rparts, 2, &rcount,
                             ZLINK_RECV_FLAGS_NONE));
        TEST_ASSERT_EQUAL_UINT64 (
          before + 1,
          zlink::socket_reqrep_internal::test_multipart_direct_adopt_count ());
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

        const uint64_t before =
          zlink::socket_reqrep_internal::test_multipart_direct_adopt_count ();
        TEST_ASSERT_EQUAL_INT (
          ZLINK_RECV_OK,
          zlink_recv (dealer, NULL, rparts, 2, &rcount, ZLINK_RECV_FLAGS_NONE));
        TEST_ASSERT_EQUAL_UINT64 (
          before + 1,
          zlink::socket_reqrep_internal::test_multipart_direct_adopt_count ());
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

        const uint64_t before =
          zlink::socket_reqrep_internal::test_multipart_direct_adopt_count ();
        TEST_ASSERT_EQUAL_INT (
          ZLINK_RECV_OK,
          zlink_recv (dealer, NULL, rparts, 5, &rcount, ZLINK_RECV_FLAGS_NONE));
        TEST_ASSERT_EQUAL_UINT64 (
          before + 1,
          zlink::socket_reqrep_internal::test_multipart_direct_adopt_count ());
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

        const uint64_t before =
          zlink::socket_reqrep_internal::test_multipart_direct_adopt_count ();
        errno = 0;
        TEST_ASSERT_EQUAL_INT (
          ZLINK_RECV_BUFFER_TOO_SMALL,
          zlink_recv (dealer, NULL, rparts, 1, &rcount, ZLINK_RECV_FLAGS_NONE));
        TEST_ASSERT_EQUAL_INT (ENOBUFS, zlink_errno ());
        TEST_ASSERT_EQUAL_UINT (3, rcount);
        TEST_ASSERT_EQUAL_UINT64 (
          before,
          zlink::socket_reqrep_internal::test_multipart_direct_adopt_count ());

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

    // Queue inbound_poll_rate messages so every receive succeeds on first try.
    const int n = zlink::inbound_poll_rate;
    for (int i = 0; i != n; ++i) {
        zlink_msg_t msg;
        init_msg_str (&msg, "x");
        TEST_ASSERT_EQUAL_INT (
          ZLINK_SUBMIT_OK,
          zlink_send (sender, &msg, 1, ZLINK_SEND_FLAGS_NONE, NULL, NULL));
    }

    zlink::socket_base_t *const recv_core = as_socket_handle (receiver).socket;
    TEST_ASSERT_NOT_NULL (recv_core);
    const uint64_t drains_before =
      recv_core->receive_runtime ().public_mailbox_drains.load (
        std::memory_order_acquire);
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
    const uint64_t drains_after =
      recv_core->receive_runtime ().public_mailbox_drains.load (
        std::memory_order_acquire);

    // Periodic command poll still ran, and took 0 extra socket turns.
    TEST_ASSERT_GREATER_THAN_UINT64 (drains_before, drains_after);
    TEST_ASSERT_EQUAL_UINT64 (static_cast<uint64_t> (n),
                              sync_after - sync_before);

    test_context_socket_close (sender);
    test_context_socket_close (receiver);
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
    return UNITY_END ();
}
