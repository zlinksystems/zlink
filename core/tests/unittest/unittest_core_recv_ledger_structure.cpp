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

    std::thread reader ([&] () {
        uint64_t prev_msgs = 0;
        uint64_t prev_bytes = 0;
        while (!writer_done.load (std::memory_order_acquire)) {
            uint64_t sm = 0, rm = 0, sb = 0, rb = 0;
            pipes[0]->get_pending_snapshot (&sm, &rm, &sb, &rb);
            snapshots_taken.fetch_add (1, std::memory_order_relaxed);
            if (sm < prev_msgs || sb < prev_bytes || sb != sm * frame_bytes) {
                torn_or_nonmonotonic.store (true, std::memory_order_release);
                break;
            }
            prev_msgs = sm;
            prev_bytes = sb;
        }
    });

    const uint64_t total_writes = 2000;
    for (uint64_t i = 1; i != total_writes; ++i) {
        zlink::msg_t m;
        TEST_ASSERT_EQUAL_INT (0, m.init_size (64));
        memset (m.data (), 'M', 64);
        TEST_ASSERT_TRUE (
          pipes[0]->write_single_message_and_flush_no_recursive_hwm_check (&m));
    }
    writer_done.store (true, std::memory_order_release);
    reader.join ();

    TEST_ASSERT_FALSE (torn_or_nonmonotonic.load (std::memory_order_acquire));
    TEST_ASSERT_GREATER_THAN_UINT64 (
      0, snapshots_taken.load (std::memory_order_acquire));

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
    std::atomic<uint64_t> max_possible_total (3 * single_frame_bytes);
    std::atomic<bool> writer_done (false);
    std::atomic<bool> double_counted (false);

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
        }
    });

    const uint64_t rounds = 500;
    for (uint64_t r = 0; r != rounds; ++r) {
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
    }
    writer_done.store (true, std::memory_order_release);
    reader.join ();
    TEST_ASSERT_FALSE (double_counted.load (std::memory_order_acquire));

    pipes[0]->test_snapshot_outbound_queue_accounting (
      pipes[1], &provisional, &committed);
    TEST_ASSERT_EQUAL_UINT64 (0, provisional);
    TEST_ASSERT_EQUAL_UINT64 ((3 + 2 * rounds) * single_frame_bytes, committed);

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
    const size_t k_payload_bytes = 4096;

    void *server = test_context_socket (ZLINK_SOCKET_DEALER);
    configure_socket (server);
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

    void *clients[k_clients];
    for (size_t i = 0; i < k_clients; ++i) {
        clients[i] = test_context_socket (ZLINK_SOCKET_DEALER);
        configure_socket (clients[i]);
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

    auto recv_tagged_4kb_flags = [] (void *sock_, zlink_recv_flags_t flags_,
                                     uint32_t *client_id_out_,
                                     uint32_t *seq_out_,
                                     size_t *part_count_out_) {
        const zlink_routing_id_t *src = NULL;
        zlink_msg_t parts[2];
        size_t count = 0;
        const zlink_recv_result_t rc =
          zlink_recv (sock_, &src, parts, 2u, &count, flags_);
        TEST_ASSERT_EQUAL_INT (ZLINK_RECV_OK, rc);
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
    };

    auto recv_tagged_4kb = [&] (void *sock_, uint32_t *client_id_out_,
                                uint32_t *seq_out_, size_t *part_count_out_) {
        recv_tagged_4kb_flags (sock_, ZLINK_RECV_FLAGS_NONE, client_id_out_,
                               seq_out_, part_count_out_);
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

    // Phase 1: deterministic tick-collision trigger.
    // On every round:
    // 1. Drain server empty so all pipes sleep and recv_ticks == 0.
    // 2. Push 129 x 4 KB (~516 KB, well below 1 MB HWM) on clients[0] and
    //    129 x 4 KB on clients[1] (= 258 buffered messages total) and wait
    //    until they arrive in P0/P1.
    // 3. Receive message 0 with DONTWAIT: attempt 1 sees EAGAIN, runs
    //    process_commands(0, false) to activate P0/P1, calls reset_recv_ticks()
    //    (exact recv_ticks == 0), and reads message 0 on the retry.
    // 4. Receive 255 more messages with DONTWAIT (every one hits the fast path
    //    without blocking, advancing recv_ticks from 0 to 255 exactly) while 2
    //    messages remain buffered on P0/P1.
    // 5. Send one 4 KB message on an idle client k >= 2 so activate_read(Pk)
    //    waits in the server mailbox when receive #256 triggers
    //    tick_recv_in_turn(256).
    const size_t poll_rate = static_cast<size_t> (zlink::inbound_poll_rate);
    const size_t per_active_burst = (poll_rate / 2) + 1;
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
                             static_cast<uint32_t> (round * 1000 + m + 1),
                             false);
            send_tagged_4kb (clients[1], 1u,
                             static_cast<uint32_t> (round * 1000 + m + 1),
                             false);
        }
        msleep (30);

        // Message 0 wakes P0/P1 via DONTWAIT timeout==0 drain and resets
        // recv_ticks to 0; messages 1..255 advance recv_ticks to 255 exactly.
        for (size_t m = 0; m < poll_rate; ++m) {
            uint32_t cid = 0;
            uint32_t seq = 0;
            recv_tagged_4kb_flags (server, ZLINK_RECV_FLAGS_DONTWAIT, &cid,
                                   &seq, NULL);
            TEST_ASSERT_TRUE (cid == 0u || cid == 1u);
        }

        const uint32_t woken_client = static_cast<uint32_t> (2 + round);
        const uint32_t woken_seq = static_cast<uint32_t> (900000 + round);
        send_tagged_4kb (clients[woken_client], woken_client, woken_seq, false);
        // Allow the TCP I/O thread to deliver activate_read(Pk) to the server
        // mailbox before receive #256 triggers tick_recv_in_turn(256).
        msleep (20);

        // Receive remaining 2 messages from P0/P1 plus the 1 woken message from
        // client k. The very first receive here hits tick_recv_in_turn(256).
        size_t active_tail_seen = 0;
        bool got_woken = false;
        for (size_t m = 0; m < 3; ++m) {
            uint32_t cid = 0;
            uint32_t seq = 0;
            recv_tagged_4kb (server, &cid, &seq, NULL);
            if (cid == 0u || cid == 1u)
                ++active_tail_seen;
            else if (cid == woken_client && seq == woken_seq)
                got_woken = true;
        }
        TEST_ASSERT_EQUAL_UINT64 (2u, active_tail_seen);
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
        recv_tagged_4kb (server, &cid, &seq, &part_count);
        TEST_ASSERT_EQUAL_UINT64 (2u, part_count);
        TEST_ASSERT_TRUE (cid < k_clients);
        ++per_client_received[cid];
    }
    sender.join ();

    for (size_t i = 0; i < k_clients; ++i)
        TEST_ASSERT_EQUAL_UINT64 (k_per_client, per_client_received[i]);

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
    return UNITY_END ();
}
