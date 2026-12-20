/* SPDX-License-Identifier: MPL-2.0 */

#include "testutil.hpp"
#include "testutil_unity.hpp"

#include "api/socket/socket_api_internal.hpp"
#include "core/endpoint.hpp"
#include "core/msg.hpp"
#include "core/pipe.hpp"
#include "sockets/common/socket_base.hpp"
#include "sockets/internal/lb.hpp"

#include <atomic>
#include <cstring>
#include <string>
#include <thread>
#include <vector>

SETUP_TEARDOWN_TESTCONTEXT

namespace
{
const int test_timeout_ms = 2000;
const uint64_t large_hwm = 64u * 1024u * 1024u;

void configure_basic_socket (void *socket_)
{
    const int linger = 0;
    TEST_ASSERT_EQUAL_INT (
      ZLINK_CONFIG_OK,
      zlink_set_option (socket_, ZLINK_OPT_LINGER, &linger, sizeof (linger)));
    TEST_ASSERT_EQUAL_INT (
      ZLINK_CONFIG_OK,
      zlink_set_option (socket_, ZLINK_OPT_SNDTIMEO, &test_timeout_ms,
                        sizeof (test_timeout_ms)));
    TEST_ASSERT_EQUAL_INT (
      ZLINK_CONFIG_OK,
      zlink_set_option (socket_, ZLINK_OPT_RCVTIMEO, &test_timeout_ms,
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

class lb_pipe_cleanup_sink_t : public zlink::i_pipe_events
{
  public:
    lb_pipe_cleanup_sink_t () : terminated_count (0) {}

    void read_activated (zlink::pipe_t *) ZLINK_OVERRIDE {}
    void write_activated (zlink::pipe_t *) ZLINK_OVERRIDE {}
    void hiccuped (zlink::pipe_t *) ZLINK_OVERRIDE {}
    void pipe_peer_terminated (zlink::pipe_t *, bool) ZLINK_OVERRIDE {}
    void pipe_terminated (zlink::pipe_t *) ZLINK_OVERRIDE
    {
        ++terminated_count;
    }

    int terminated_count;
};

class lb_test_harness_t
{
  public:
    lb_test_harness_t () : _owner_handle (test_context_socket (ZLINK_SOCKET_PAIR))
    {
        configure_basic_socket (_owner_handle);
    }

    zlink::pipe_t *add_peer (zlink::lb_t &lb_,
                             const char *routing_id_,
                             uint32_t weight_,
                             const char *endpoint_ = NULL,
                             uint64_t hwm_ = large_hwm,
                             zlink::pipe_t **peer_out_ = NULL)
    {
        zlink::object_t *owner =
          static_cast<zlink::object_t *> (as_socket_handle (_owner_handle).socket);
        zlink::object_t *parents[] = {owner, owner};
        const uint64_t hwms[] = {hwm_, hwm_};
        const bool conflate[] = {false, false};
        zlink::pipe_t *pair[2] = {NULL, NULL};
        TEST_ASSERT_SUCCESS_ERRNO (
          zlink::pipepair (parents, pair, hwms, conflate));
        pair[0]->set_event_sink (&_sink);
        pair[1]->set_event_sink (&_sink);
        _endpoints.push_back (pair[0]);
        _endpoints.push_back (pair[1]);

        if (routing_id_) {
            pair[0]->set_peer_routing_id (
              reinterpret_cast<const unsigned char *> (routing_id_),
              strlen (routing_id_));
        }
        if (endpoint_) {
            pair[0]->set_endpoint_pair (
              zlink::make_unconnected_bind_endpoint_pair (endpoint_));
        }
        if (peer_out_)
            *peer_out_ = pair[1];

        lb_.attach (pair[0]);
        lb_.set_weight (pair[0], weight_);
        _attached.push_back (pair[0]);
        return pair[0];
    }

    void teardown (zlink::lb_t &lb_)
    {
        for (size_t i = 0; i < _attached.size (); ++i)
            lb_.pipe_terminated (_attached[i]);
        _attached.clear ();

        for (size_t i = 0; i < _endpoints.size (); ++i)
            _endpoints[i]->terminate (false);

        int events = 0;
        size_t events_size = sizeof (events);
        TEST_ASSERT_SUCCESS_ERRNO (zlink_get_option (
          _owner_handle, ZLINK_OPT_EVENTS, &events, &events_size));
        TEST_ASSERT_EQUAL_INT (static_cast<int> (_endpoints.size ()),
                               _sink.terminated_count);
        _endpoints.clear ();
        test_context_socket_close (_owner_handle);
        _owner_handle = NULL;
    }

  private:
    void *_owner_handle;
    lb_pipe_cleanup_sink_t _sink;
    std::vector<zlink::pipe_t *> _endpoints;
    std::vector<zlink::pipe_t *> _attached;
};

char pipe_label (zlink::pipe_t *selected_, zlink::pipe_t *const *pipes_,
                 const char *labels_, size_t count_)
{
    for (size_t i = 0; i != count_; ++i) {
        if (pipes_[i] == selected_)
            return labels_[i];
    }
    return selected_ ? '?' : '-';
}

//  S4: single-part blocking sends on both PAIR and DEALER use the unified
//  selected-pipe fast path and bypass try_admit_send_parts_scoped, while
//  multipart blocking sends still enter the generic multipart path.
void test_s4_single_part_blocking_bypasses_generic_admit_loop ()
{
    //  1) PAIR single-part blocking send
    void *pair_a = test_context_socket (ZLINK_SOCKET_PAIR);
    void *pair_b = test_context_socket (ZLINK_SOCKET_PAIR);
    configure_basic_socket (pair_a);
    configure_basic_socket (pair_b);
    TEST_ASSERT_EQUAL_INT (ZLINK_BIND_OK,
                           zlink_bind (pair_b, "inproc://s4-pair-fast"));
    TEST_ASSERT_EQUAL_INT (ZLINK_CONNECT_OK,
                           zlink_connect (pair_a, "inproc://s4-pair-fast"));

    zlink::socket_base_t *const pair_a_core = as_socket_handle (pair_a).socket;
    TEST_ASSERT_NOT_NULL (pair_a_core);
    for (int i = 0; i < 4; ++i) {
        zlink_msg_t part;
        init_msg_str (&part, "pair-one");
        TEST_ASSERT_EQUAL_INT (
          ZLINK_SUBMIT_OK,
          zlink_send (pair_a, &part, 1, ZLINK_SEND_FLAGS_NONE, NULL, NULL));

        zlink_msg_t rparts[2];
        size_t rcount = 0;
        TEST_ASSERT_EQUAL_INT (
          ZLINK_RECV_OK,
          zlink_recv (pair_b, NULL, rparts, 2, &rcount, ZLINK_RECV_FLAGS_NONE));
        TEST_ASSERT_EQUAL_UINT (1, rcount);
        TEST_ASSERT_TRUE (msg_equals (&rparts[0], "pair-one"));
        zlink_multipart_close (rparts, rcount);
    }
    TEST_ASSERT_EQUAL_UINT64 (
      0, pair_a_core->test_admit_send_parts_scoped_count ());

    //  2) DEALER single-part blocking send
    void *router = test_context_socket (ZLINK_SOCKET_ROUTER);
    void *dealer = test_context_socket (ZLINK_SOCKET_DEALER);
    configure_basic_socket (router);
    configure_basic_socket (dealer);
    TEST_ASSERT_EQUAL_INT (ZLINK_BIND_OK,
                           zlink_bind (router, "inproc://s4-dealer-fast"));
    TEST_ASSERT_EQUAL_INT (ZLINK_CONNECT_OK,
                           zlink_connect (dealer, "inproc://s4-dealer-fast"));

    zlink::socket_base_t *const dealer_core = as_socket_handle (dealer).socket;
    TEST_ASSERT_NOT_NULL (dealer_core);
    for (int i = 0; i < 4; ++i) {
        zlink_msg_t part;
        init_msg_str (&part, "dealer-one");
        TEST_ASSERT_EQUAL_INT (
          ZLINK_SUBMIT_OK,
          zlink_send (dealer, &part, 1, ZLINK_SEND_FLAGS_NONE, NULL, NULL));

        const zlink_routing_id_t *src = NULL;
        zlink_reply_token_t tok = 0;
        zlink_msg_t rparts[2];
        size_t rcount = 0;
        TEST_ASSERT_EQUAL_INT (
          ZLINK_RECV_OK,
          zlink_router_recv (router, &src, &tok, rparts, 2, &rcount,
                             ZLINK_RECV_FLAGS_NONE));
        TEST_ASSERT_EQUAL_UINT (1, rcount);
        TEST_ASSERT_TRUE (msg_equals (&rparts[0], "dealer-one"));
        zlink_multipart_close (rparts, rcount);
    }
    TEST_ASSERT_EQUAL_UINT64 (
      0, dealer_core->test_admit_send_parts_scoped_count ());

    //  Multipart blocking send on DEALER still enters the generic multipart
    //  loop and delivers all parts intact.
    zlink_msg_t mparts[2];
    init_msg_str (&mparts[0], "dealer-p0");
    init_msg_str (&mparts[1], "dealer-p1");
    TEST_ASSERT_EQUAL_INT (
      ZLINK_SUBMIT_OK,
      zlink_send (dealer, mparts, 2, ZLINK_SEND_FLAGS_NONE, NULL, NULL));
    TEST_ASSERT_GREATER_THAN_UINT64 (
      0, dealer_core->test_admit_send_parts_scoped_count ());

    const zlink_routing_id_t *src = NULL;
    zlink_reply_token_t tok = 0;
    zlink_msg_t rparts[4];
    size_t rcount = 0;
    TEST_ASSERT_EQUAL_INT (
      ZLINK_RECV_OK,
      zlink_router_recv (router, &src, &tok, rparts, 4, &rcount,
                         ZLINK_RECV_FLAGS_NONE));
    TEST_ASSERT_EQUAL_UINT (2, rcount);
    TEST_ASSERT_TRUE (msg_equals (&rparts[0], "dealer-p0"));
    TEST_ASSERT_TRUE (msg_equals (&rparts[1], "dealer-p1"));
    zlink_multipart_close (rparts, rcount);

    test_context_socket_close (dealer);
    test_context_socket_close (router);
    test_context_socket_close (pair_a);
    test_context_socket_close (pair_b);
}

//  S3: DONTWAIT multipart sends skip per-part retry copies on both success and
//  refusal, whereas blocking NONE multipart sends retain retry copies so an
//  internal retry after backpressure delivers the pristine payload.
void test_s3_dontwait_multipart_skips_retry_copies_while_blocking_preserves_them ()
{
    void *router = test_context_socket (ZLINK_SOCKET_ROUTER);
    void *dealer = test_context_socket (ZLINK_SOCKET_DEALER);
    configure_basic_socket (router);
    configure_basic_socket (dealer);

    const uint64_t small_hwm = 512;
    TEST_ASSERT_EQUAL_INT (
      ZLINK_CONFIG_OK,
      zlink_set_option (dealer, ZLINK_OPT_SNDHWM, &small_hwm,
                        sizeof (small_hwm)));
    TEST_ASSERT_EQUAL_INT (
      ZLINK_CONFIG_OK,
      zlink_set_option (router, ZLINK_OPT_RCVHWM, &small_hwm,
                        sizeof (small_hwm)));

    TEST_ASSERT_EQUAL_INT (ZLINK_BIND_OK,
                           zlink_bind (router, "inproc://s3-retry-copy"));
    TEST_ASSERT_EQUAL_INT (ZLINK_CONNECT_OK,
                           zlink_connect (dealer, "inproc://s3-retry-copy"));

    zlink::socket_base_t *const dealer_core = as_socket_handle (dealer).socket;
    zlink::socket_base_t *const router_core = as_socket_handle (router).socket;
    TEST_ASSERT_NOT_NULL (dealer_core);
    TEST_ASSERT_NOT_NULL (router_core);

    //  DONTWAIT multipart on DEALER -> 0 retry copies.
    zlink_msg_t dparts[2];
    init_msg_str (&dparts[0], "dw-hdr");
    init_msg_str (&dparts[1], "dw-body");
    TEST_ASSERT_EQUAL_INT (
      ZLINK_SUBMIT_OK,
      zlink_send (dealer, dparts, 2, ZLINK_SEND_FLAGS_DONTWAIT, NULL, NULL));
    TEST_ASSERT_EQUAL_UINT64 (
      0, dealer_core->test_send_attempt_part_copy_count ());

    const zlink_routing_id_t *src = NULL;
    zlink_reply_token_t tok = 0;
    zlink_msg_t rparts[4];
    size_t rcount = 0;
    TEST_ASSERT_EQUAL_INT (
      ZLINK_RECV_OK,
      zlink_router_recv (router, &src, &tok, rparts, 4, &rcount,
                         ZLINK_RECV_FLAGS_NONE));
    TEST_ASSERT_EQUAL_UINT (2, rcount);
    TEST_ASSERT_TRUE (msg_equals (&rparts[0], "dw-hdr"));
    TEST_ASSERT_TRUE (msg_equals (&rparts[1], "dw-body"));
    zlink_routing_id_t dealer_rid = *src;
    zlink_multipart_close (rparts, rcount);

    //  DONTWAIT multipart on ROUTER -> 0 retry copies.
    zlink_msg_t rsend[2];
    init_msg_str (&rsend[0], "r-hdr");
    init_msg_str (&rsend[1], "r-body");
    TEST_ASSERT_EQUAL_INT (
      ZLINK_SUBMIT_OK,
      zlink_send_rid (router, &dealer_rid, rsend, 2, ZLINK_SEND_FLAGS_DONTWAIT,
                      NULL, NULL));
    TEST_ASSERT_EQUAL_UINT64 (
      0, router_core->test_send_attempt_part_copy_count ());

    TEST_ASSERT_EQUAL_INT (
      ZLINK_RECV_OK,
      zlink_recv (dealer, NULL, rparts, 4, &rcount, ZLINK_RECV_FLAGS_NONE));
    TEST_ASSERT_EQUAL_UINT (2, rcount);
    TEST_ASSERT_TRUE (msg_equals (&rparts[0], "r-hdr"));
    TEST_ASSERT_TRUE (msg_equals (&rparts[1], "r-body"));
    zlink_multipart_close (rparts, rcount);

    //  Fill HWM on DEALER -> ROUTER so DONTWAIT multipart hits backpressure
    //  (still 0 retry copies!).
    int queued = 0;
    bool hit_bp = false;
    for (int i = 0; i < 32; ++i) {
        zlink_msg_t fill[2];
        TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK,
                               zlink_msg_init_size (&fill[0], 128));
        TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK,
                               zlink_msg_init_size (&fill[1], 128));
        memset (zlink_msg_data (&fill[0]), 'F', 128);
        memset (zlink_msg_data (&fill[1]), 'G', 128);
        const zlink_submit_result_t s_rc = zlink_send (
          dealer, fill, 2, ZLINK_SEND_FLAGS_DONTWAIT, NULL, NULL);
        if (s_rc == ZLINK_SUBMIT_BACKPRESSURED) {
            hit_bp = true;
            break;
        }
        TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_OK, s_rc);
        ++queued;
    }
    TEST_ASSERT_TRUE (hit_bp);
    TEST_ASSERT_EQUAL_UINT64 (
      0, dealer_core->test_send_attempt_part_copy_count ());

    //  Blocking NONE multipart on the full pipe must preserve retry copies and
    //  deliver intact once the receiver drains.
    std::atomic<int> blocking_rc (-1);
    std::thread sender ([&] {
        zlink_msg_t bparts[2];
        init_msg_str (&bparts[0], "blk-p0");
        init_msg_str (&bparts[1], "blk-p1");
        blocking_rc.store (
          zlink_send (dealer, bparts, 2, ZLINK_SEND_FLAGS_NONE, NULL, NULL),
          std::memory_order_release);
    });

    msleep (20);
    for (int i = 0; i < queued; ++i) {
        TEST_ASSERT_EQUAL_INT (
          ZLINK_RECV_OK,
          zlink_router_recv (router, &src, &tok, rparts, 4, &rcount,
                             ZLINK_RECV_FLAGS_NONE));
        TEST_ASSERT_EQUAL_UINT (2, rcount);
        zlink_multipart_close (rparts, rcount);
    }

    TEST_ASSERT_EQUAL_INT (
      ZLINK_RECV_OK,
      zlink_router_recv (router, &src, &tok, rparts, 4, &rcount,
                         ZLINK_RECV_FLAGS_NONE));
    TEST_ASSERT_EQUAL_UINT (2, rcount);
    TEST_ASSERT_TRUE (msg_equals (&rparts[0], "blk-p0"));
    TEST_ASSERT_TRUE (msg_equals (&rparts[1], "blk-p1"));
    zlink_multipart_close (rparts, rcount);

    sender.join ();
    TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_OK,
                           blocking_rc.load (std::memory_order_acquire));
    TEST_ASSERT_GREATER_THAN_UINT64 (
      0, dealer_core->test_send_attempt_part_copy_count ());

    test_context_socket_close (dealer);
    test_context_socket_close (router);
}

//  S1: unified smooth weighted core produces identical 100/300 and tie-break
//  sequences across ordinary send (lb_t::sendpipe) and connected-pipe target
//  selection (lb_t::select_connected_pipe).
void test_s1_weighted_order_100_300_and_tiebreak_match_both_modes ()
{
    //  1) 100 vs 300 ratio (BABB repeating) in both modes
    {
        zlink::lb_t lb_ordinary;
        zlink::lb_t lb_connected;
        lb_test_harness_t h_ord;
        lb_test_harness_t h_conn;

        zlink::pipe_t *ord_pipes[2] = {
          h_ord.add_peer (lb_ordinary, "A", 100),
          h_ord.add_peer (lb_ordinary, "B", 300)};
        zlink::pipe_t *conn_pipes[2] = {
          h_conn.add_peer (lb_connected, "A", 100),
          h_conn.add_peer (lb_connected, "B", 300)};

        std::string seq_ord;
        std::string seq_conn;
        for (int i = 0; i < 12; ++i) {
            zlink::msg_t msg;
            TEST_ASSERT_SUCCESS_ERRNO (msg.init_size (1));
            zlink::pipe_t *p_ord = NULL;
            TEST_ASSERT_SUCCESS_ERRNO (lb_ordinary.sendpipe (&msg, &p_ord));
            TEST_ASSERT_SUCCESS_ERRNO (msg.close ());
            seq_ord.push_back (pipe_label (p_ord, ord_pipes, "AB", 2));

            zlink::pipe_t *p_conn = NULL;
            TEST_ASSERT_SUCCESS_ERRNO (
              lb_connected.select_connected_pipe (&p_conn));
            seq_conn.push_back (pipe_label (p_conn, conn_pipes, "AB", 2));
        }

        TEST_ASSERT_EQUAL_STRING ("BABBBABBBABB", seq_ord.c_str ());
        TEST_ASSERT_EQUAL_STRING (seq_ord.c_str (), seq_conn.c_str ());

        h_conn.teardown (lb_connected);
        h_ord.teardown (lb_ordinary);
    }

    //  2) Tie-breaking: reversed attach order with equal weights -> routing ID
    //     ascending, then endpoint ascending when routing IDs match.
    {
        zlink::lb_t lb_ordinary;
        zlink::lb_t lb_connected;
        lb_test_harness_t h_ord;
        lb_test_harness_t h_conn;

        zlink::pipe_t *ord_b = h_ord.add_peer (lb_ordinary, "SAME", 100, "ep-b");
        zlink::pipe_t *ord_a = h_ord.add_peer (lb_ordinary, "SAME", 100, "ep-a");
        zlink::pipe_t *ord_pipes[2] = {ord_a, ord_b};

        zlink::pipe_t *conn_b =
          h_conn.add_peer (lb_connected, "SAME", 100, "ep-b");
        zlink::pipe_t *conn_a =
          h_conn.add_peer (lb_connected, "SAME", 100, "ep-a");
        zlink::pipe_t *conn_pipes[2] = {conn_a, conn_b};

        std::string seq_ord;
        std::string seq_conn;
        for (int i = 0; i < 6; ++i) {
            zlink::msg_t msg;
            TEST_ASSERT_SUCCESS_ERRNO (msg.init_size (1));
            zlink::pipe_t *p_ord = NULL;
            TEST_ASSERT_SUCCESS_ERRNO (lb_ordinary.sendpipe (&msg, &p_ord));
            TEST_ASSERT_SUCCESS_ERRNO (msg.close ());
            seq_ord.push_back (pipe_label (p_ord, ord_pipes, "AB", 2));

            zlink::pipe_t *p_conn = NULL;
            TEST_ASSERT_SUCCESS_ERRNO (
              lb_connected.select_connected_pipe (&p_conn));
            seq_conn.push_back (pipe_label (p_conn, conn_pipes, "AB", 2));
        }

        TEST_ASSERT_EQUAL_STRING ("ABABAB", seq_ord.c_str ());
        TEST_ASSERT_EQUAL_STRING (seq_ord.c_str (), seq_conn.c_str ());

        h_conn.teardown (lb_connected);
        h_ord.teardown (lb_ordinary);
    }
}

//  S1: verify the two spec-defined candidate/commit modes under HWM:
//  - Ordinary send (DONTWAIT) falls back to the writable peer when the
//    higher-weight peer is HWM-full.
//  - NONE blocking send selects across all connected positive-weight peers
//    (including HWM-full ones) and stays pinned to that endpoint until credit
//    returns instead of switching to another peer.
void test_s1_ordinary_hwm_fallback_and_none_endpoint_pinning ()
{
    void *router_a = test_context_socket (ZLINK_SOCKET_ROUTER);
    void *router_b = test_context_socket (ZLINK_SOCKET_ROUTER);
    void *dealer = test_context_socket (ZLINK_SOCKET_DEALER);
    configure_basic_socket (router_a);
    configure_basic_socket (router_b);
    configure_basic_socket (dealer);

    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK,
                           zlink_set_routing_id (router_a, "RA", 2));
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK,
                           zlink_set_routing_id (router_b, "RB", 2));

    const uint32_t weight_a = 100;
    const uint32_t weight_b = 300;
    TEST_ASSERT_EQUAL_INT (
      ZLINK_CONFIG_OK,
      zlink_set_router_option (router_a, ZLINK_ROUTER_OPT_WEIGHT, &weight_a,
                               sizeof (weight_a)));
    TEST_ASSERT_EQUAL_INT (
      ZLINK_CONFIG_OK,
      zlink_set_router_option (router_b, ZLINK_ROUTER_OPT_WEIGHT, &weight_b,
                               sizeof (weight_b)));

    const uint64_t small_hwm = 256;
    TEST_ASSERT_EQUAL_INT (
      ZLINK_CONFIG_OK,
      zlink_set_option (dealer, ZLINK_OPT_SNDHWM, &small_hwm,
                        sizeof (small_hwm)));
    TEST_ASSERT_EQUAL_INT (
      ZLINK_CONFIG_OK,
      zlink_set_option (router_a, ZLINK_OPT_RCVHWM, &small_hwm,
                        sizeof (small_hwm)));
    TEST_ASSERT_EQUAL_INT (
      ZLINK_CONFIG_OK,
      zlink_set_option (router_b, ZLINK_OPT_RCVHWM, &small_hwm,
                        sizeof (small_hwm)));

    TEST_ASSERT_EQUAL_INT (ZLINK_BIND_OK,
                           zlink_bind (router_a, "inproc://s1-mode-ra"));
    TEST_ASSERT_EQUAL_INT (ZLINK_BIND_OK,
                           zlink_bind (router_b, "inproc://s1-mode-rb"));
    TEST_ASSERT_EQUAL_INT (ZLINK_CONNECT_OK,
                           zlink_connect (dealer, "inproc://s1-mode-ra"));
    TEST_ASSERT_EQUAL_INT (ZLINK_CONNECT_OK,
                           zlink_connect (dealer, "inproc://s1-mode-rb"));

    //  Prime both connections so peer weights (100 / 300) are applied on DEALER.
    //  Wait briefly for inproc weight control commands to arrive on DEALER.
    msleep (20);

    //  Send 4 DONTWAIT messages (200B each so RB fills after 1-2 messages
    //  while we drain RA to keep RA writable).
    int rb_queued = 0;
    int ra_received = 0;
    for (int i = 0; i < 12; ++i) {
        zlink_msg_t msg;
        TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, zlink_msg_init_size (&msg, 200));
        memset (zlink_msg_data (&msg), 'D', 200);
        const zlink_submit_result_t s_rc = zlink_send (
          dealer, &msg, 1, ZLINK_SEND_FLAGS_DONTWAIT, NULL, NULL);
        TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_OK, s_rc);

        //  Drain RA immediately so RA always has credit, while leaving RB full.
        const zlink_routing_id_t *src = NULL;
        zlink_reply_token_t tok = 0;
        zlink_msg_t rparts[2];
        size_t rcount = 0;
        if (zlink_router_recv (router_a, &src, &tok, rparts, 2, &rcount,
                               ZLINK_RECV_FLAGS_DONTWAIT)
            == ZLINK_RECV_OK) {
            ++ra_received;
            zlink_multipart_close (rparts, rcount);
        } else {
            ++rb_queued;
        }
    }
    //  Ordinary DONTWAIT send must have fallen back to RA once RB filled.
    TEST_ASSERT_GREATER_THAN_INT (0, rb_queued);
    TEST_ASSERT_GREATER_THAN_INT (0, ra_received);

    //  Now RB is HWM-full (inactive) while RA is completely empty and writable.
    //  Run enough blocking NONE sends to select RB (weight 300 > 100); the one
    //  that selects RB must block pinned to RB rather than switching to RA.
    //  Because RA's running_value was decreased during fallback, RB has the
    //  largest running_value and is selected immediately by the very next
    //  select_connected_pipe!
    std::atomic<int> pinned_rc (-1);
    std::thread pinned_sender ([&] {
        zlink_msg_t msg;
        init_msg_str (&msg, "pinned-to-rb");
        pinned_rc.store (
          zlink_send (dealer, &msg, 1, ZLINK_SEND_FLAGS_NONE, NULL, NULL),
          std::memory_order_release);
    });

    msleep (40);
    //  RA must NOT receive "pinned-to-rb" while RB is full.
    {
        const zlink_routing_id_t *src = NULL;
        zlink_reply_token_t tok = 0;
        zlink_msg_t rparts[2];
        size_t rcount = 0;
        TEST_ASSERT_EQUAL_INT (
          ZLINK_RECV_NO_DATA,
          zlink_router_recv (router_a, &src, &tok, rparts, 2, &rcount,
                             ZLINK_RECV_FLAGS_DONTWAIT));
    }

    //  Drain RB until "pinned-to-rb" arrives on RB.
    bool got_pinned_on_rb = false;
    for (int i = 0; i < rb_queued + 4; ++i) {
        const zlink_routing_id_t *src = NULL;
        zlink_reply_token_t tok = 0;
        zlink_msg_t rparts[2];
        size_t rcount = 0;
        TEST_ASSERT_EQUAL_INT (
          ZLINK_RECV_OK,
          zlink_router_recv (router_b, &src, &tok, rparts, 2, &rcount,
                             ZLINK_RECV_FLAGS_NONE));
        if (rcount == 1 && msg_equals (&rparts[0], "pinned-to-rb"))
            got_pinned_on_rb = true;
        zlink_multipart_close (rparts, rcount);
        if (got_pinned_on_rb)
            break;
    }
    pinned_sender.join ();
    TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_OK,
                           pinned_rc.load (std::memory_order_acquire));
    TEST_ASSERT_TRUE (got_pinned_on_rb);

    test_context_socket_close (dealer);
    test_context_socket_close (router_b);
    test_context_socket_close (router_a);
}

//  Item 5: consolidated validation keeps invalid msg_t (EFAULT) and zero
//  peer weight (ECONNREFUSED) semantics intact.
void test_item5_consolidated_validation_preserves_fault_and_zero_weight ()
{
    void *router = test_context_socket (ZLINK_SOCKET_ROUTER);
    void *dealer = test_context_socket (ZLINK_SOCKET_DEALER);
    configure_basic_socket (router);
    configure_basic_socket (dealer);

    TEST_ASSERT_EQUAL_INT (ZLINK_BIND_OK,
                           zlink_bind (router, "inproc://item5-validation"));
    TEST_ASSERT_EQUAL_INT (ZLINK_CONNECT_OK,
                           zlink_connect (dealer, "inproc://item5-validation"));

    //  Uninitialized/corrupt msg_t triggers lb_t::sendpipe_to's single check().
    zlink_msg_t bad_msg;
    memset (&bad_msg, 0, sizeof (bad_msg));
    errno = 0;
    const zlink_submit_result_t bad_rc =
      zlink_send (dealer, &bad_msg, 1, ZLINK_SEND_FLAGS_NONE, NULL, NULL);
    TEST_ASSERT_NOT_EQUAL (ZLINK_SUBMIT_OK, bad_rc);
    TEST_ASSERT_EQUAL_INT (EFAULT, zlink_errno ());

    //  Weight 0 peer is rejected cleanly by lb_t's single weight check
    //  (public DONTWAIT normalizes ECONNREFUSED to ZLINK_SUBMIT_BACKPRESSURED).
    const uint32_t zero_weight = 0;
    TEST_ASSERT_EQUAL_INT (
      ZLINK_CONFIG_OK,
      zlink_set_router_option (router, ZLINK_ROUTER_OPT_WEIGHT, &zero_weight,
                               sizeof (zero_weight)));
    msleep (20);

    zlink_msg_t msg;
    init_msg_str (&msg, "blocked-by-weight-0");
    errno = 0;
    const zlink_submit_result_t w0_rc =
      zlink_send (dealer, &msg, 1, ZLINK_SEND_FLAGS_DONTWAIT, NULL, NULL);
    TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_BACKPRESSURED, w0_rc);
    TEST_ASSERT_EQUAL_INT (EAGAIN, zlink_errno ());

    //  Direct lb_t::sendpipe_to enforces weight > 0 with ECONNREFUSED.
    {
        zlink::lb_t lb;
        lb_test_harness_t harness;
        zlink::pipe_t *p = harness.add_peer (lb, "Z0", 0);
        zlink::msg_t m;
        TEST_ASSERT_SUCCESS_ERRNO (m.init_size (1));
        errno = 0;
        TEST_ASSERT_EQUAL_INT (-1, lb.sendpipe_to (p, &m));
        TEST_ASSERT_EQUAL_INT (ECONNREFUSED, errno);
        TEST_ASSERT_SUCCESS_ERRNO (m.close ());
        harness.teardown (lb);
    }

    test_context_socket_close (dealer);
    test_context_socket_close (router);
}
} // namespace

int main ()
{
    setup_test_environment ();

    UNITY_BEGIN ();
    RUN_TEST (test_s4_single_part_blocking_bypasses_generic_admit_loop);
    RUN_TEST (
      test_s3_dontwait_multipart_skips_retry_copies_while_blocking_preserves_them);
    RUN_TEST (test_s1_weighted_order_100_300_and_tiebreak_match_both_modes);
    RUN_TEST (test_s1_ordinary_hwm_fallback_and_none_endpoint_pinning);
    RUN_TEST (test_item5_consolidated_validation_preserves_fault_and_zero_weight);
    return UNITY_END ();
}
