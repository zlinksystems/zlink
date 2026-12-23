/* SPDX-License-Identifier: MPL-2.0 */

#include "testutil.hpp"
#include "testutil_unity.hpp"

#include "api/socket/socket_api_internal.hpp"
#include "core/endpoint.hpp"
#include "core/msg.hpp"
#include "core/pipe.hpp"
#include "sockets/common/socket_base.hpp"
#include "sockets/dealer/dealer.hpp"
#include "sockets/internal/lb.hpp"

#include <atomic>
#include <chrono>
#include <cstring>
#include <string>
#include <thread>
#include <vector>

SETUP_TEARDOWN_TESTCONTEXT

namespace
{
const int test_timeout_ms = 2000;
const int test_condition_timeout_ms = 5000;
const uint64_t large_hwm = 64u * 1024u * 1024u;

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

struct tracked_buffer_t
{
    std::atomic<int> free_count;
    tracked_buffer_t () : free_count (0) {}
};

void tracked_buffer_free (void *data_, void *hint_)
{
    delete[] static_cast<unsigned char *> (data_);
    if (hint_)
        static_cast<tracked_buffer_t *> (hint_)->free_count.fetch_add (
          1, std::memory_order_acq_rel);
}

void init_tracked_heap_msg (zlink_msg_t *msg_, size_t size_, char fill_,
                            tracked_buffer_t *tracker_)
{
    unsigned char *const buf = new unsigned char[size_];
    memset (buf, fill_, size_);
    TEST_ASSERT_EQUAL_INT (
      ZLINK_CONFIG_OK,
      zlink_msg_init_data (msg_, buf, size_, &tracked_buffer_free, tracker_));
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
        for (size_t i = 0; i < _attached.size (); ++i) {
            if (lb_.contains (_attached[i]))
                lb_.pipe_terminated (_attached[i]);
        }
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
    const uint64_t s3_admit_before =
      dealer_core->test_admit_send_parts_scoped_count ();
    std::atomic<int> blocking_rc (-1);
    std::thread sender ([&] {
        zlink_msg_t bparts[2];
        init_msg_str (&bparts[0], "blk-p0");
        init_msg_str (&bparts[1], "blk-p1");
        blocking_rc.store (
          zlink_send (dealer, bparts, 2, ZLINK_SEND_FLAGS_NONE, NULL, NULL),
          std::memory_order_release);
    });

    TEST_ASSERT_TRUE (wait_until_condition (
      [&] () {
          return dealer_core->test_send_attempt_part_copy_count () >= 2
                 && dealer_core->test_admit_send_parts_scoped_count ()
                      >= s3_admit_before + 2;
      },
      test_condition_timeout_ms));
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

    //  Wait until both inproc transport pairs (RA and RB) are ready on both
    //  DEALER and ROUTER sides (routing-id preamble consumed on RA and RB) and
    //  peer weights (100 / 300) are applied on DEALER.
    zlink::dealer_t *const dealer_core =
      static_cast<zlink::dealer_t *> (as_socket_handle (dealer).socket);
    zlink::socket_base_t *const router_a_core =
      as_socket_handle (router_a).socket;
    zlink::socket_base_t *const router_b_core =
      as_socket_handle (router_b).socket;
    TEST_ASSERT_NOT_NULL (dealer_core);
    TEST_ASSERT_NOT_NULL (router_a_core);
    TEST_ASSERT_NOT_NULL (router_b_core);
    const uintptr_t dealer_instance = reinterpret_cast<uintptr_t> (dealer_core);
    const uintptr_t ra_instance = reinterpret_cast<uintptr_t> (router_a_core);
    const uintptr_t rb_instance = reinterpret_cast<uintptr_t> (router_b_core);
    uint64_t pa_id = 0, pa_gen = 0, pb_id = 0, pb_gen = 0;
    uint64_t ra_peer_id = 0, ra_peer_gen = 0, rb_peer_id = 0, rb_peer_gen = 0;
    TEST_ASSERT_TRUE (wait_until_condition (
      [&] () {
          (void) router_a_core->test_process_commands_only ();
          (void) router_b_core->test_process_commands_only ();
          (void) dealer_core->test_process_commands_only ();
          bool ra_ready = false, rb_ready = false;
          bool ra_peer_ready = false, rb_peer_ready = false;
          const bool found_a = dealer_core->test_pair_identity_for_peer (
            reinterpret_cast<const unsigned char *> (&ra_instance),
            sizeof (ra_instance), &pa_id, &pa_gen, &ra_ready);
          const bool found_b = dealer_core->test_pair_identity_for_peer (
            reinterpret_cast<const unsigned char *> (&rb_instance),
            sizeof (rb_instance), &pb_id, &pb_gen, &rb_ready);
          const bool found_ra_peer = router_a_core->test_pair_identity_for_peer (
            reinterpret_cast<const unsigned char *> (&dealer_instance),
            sizeof (dealer_instance), &ra_peer_id, &ra_peer_gen,
            &ra_peer_ready);
          const bool found_rb_peer = router_b_core->test_pair_identity_for_peer (
            reinterpret_cast<const unsigned char *> (&dealer_instance),
            sizeof (dealer_instance), &rb_peer_id, &rb_peer_gen,
            &rb_peer_ready);
          return found_a && ra_ready && found_b && rb_ready && found_ra_peer
                 && ra_peer_ready && found_rb_peer && rb_peer_ready
                 && dealer_core->test_peer_weight_count (weight_a) == 1
                 && dealer_core->test_peer_weight_count (weight_b) == 1;
      },
      test_condition_timeout_ms));

    zlink::pipe_t *const dealer_ra_pipe =
      dealer_core->test_retain_application_pipe (pa_id, pa_gen);
    zlink::pipe_t *const dealer_rb_pipe =
      dealer_core->test_retain_application_pipe (pb_id, pb_gen);
    zlink::pipe_t *const router_a_pipe =
      router_a_core->test_retain_application_pipe (ra_peer_id, ra_peer_gen);
    zlink::pipe_t *const router_b_pipe =
      router_b_core->test_retain_application_pipe (rb_peer_id, rb_peer_gen);
    TEST_ASSERT_NOT_NULL (dealer_ra_pipe);
    TEST_ASSERT_NOT_NULL (dealer_rb_pipe);
    TEST_ASSERT_NOT_NULL (router_a_pipe);
    TEST_ASSERT_NOT_NULL (router_b_pipe);

    //  Ensure both routers have consumed the initial routing-id preamble frame
    //  so both pipes start empty before sending oversize (264B > 256B) frames.
    TEST_ASSERT_TRUE (wait_until_condition (
      [&] () {
          (void) router_a_core->test_process_commands_only ();
          (void) router_b_core->test_process_commands_only ();
          return router_a_pipe->get_rcv_pending_bytes_approx () == 0
                 && router_b_pipe->get_rcv_pending_bytes_approx () == 0;
      },
      test_condition_timeout_ms));

    //  Send 12 DONTWAIT messages (200B payload / 264B accounted > 256B HWM so
    //  each pipe holds at most one message via empty-pipe admission). Drain
    //  every message routed to RA and wait until its credit reaches DEALER
    //  before issuing the next send, while leaving RB full.
    int rb_queued = 0;
    int ra_received = 0;
    for (int i = 0; i < 12; ++i) {
        const uint64_t ra_written_before = dealer_ra_pipe->get_msgs_written ();
        const uint64_t rb_written_before = dealer_rb_pipe->get_msgs_written ();

        zlink_msg_t msg;
        TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, zlink_msg_init_size (&msg, 200));
        memset (zlink_msg_data (&msg), 'D', 200);
        const zlink_submit_result_t s_rc = zlink_send (
          dealer, &msg, 1, ZLINK_SEND_FLAGS_DONTWAIT, NULL, NULL);
        TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_OK, s_rc);

        const uint64_t ra_written_after = dealer_ra_pipe->get_msgs_written ();
        const uint64_t rb_written_after = dealer_rb_pipe->get_msgs_written ();
        TEST_ASSERT_EQUAL_UINT64 (
          1, (ra_written_after - ra_written_before)
               + (rb_written_after - rb_written_before));

        if (ra_written_after > ra_written_before) {
            const zlink_routing_id_t *src = NULL;
            zlink_reply_token_t tok = 0;
            zlink_msg_t rparts[2];
            size_t rcount = 0;
            TEST_ASSERT_EQUAL_INT (
              ZLINK_RECV_OK,
              zlink_router_recv (router_a, &src, &tok, rparts, 2, &rcount,
                                 ZLINK_RECV_FLAGS_NONE));
            ++ra_received;
            zlink_multipart_close (rparts, rcount);

            TEST_ASSERT_TRUE (wait_until_condition (
              [&] () {
                  (void) dealer_core->test_process_commands_only ();
                  return router_a_pipe->get_rcv_pending_bytes_approx () == 0
                         && dealer_ra_pipe->check_write_room () >= small_hwm;
              },
              test_condition_timeout_ms));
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
    const uint64_t s1_admit_before =
      dealer_core->test_admit_send_parts_scoped_count ();
    std::atomic<int> pinned_rc (-1);
    std::thread pinned_sender ([&] {
        zlink_msg_t msg;
        init_msg_str (&msg, "pinned-to-rb");
        pinned_rc.store (
          zlink_send (dealer, &msg, 1, ZLINK_SEND_FLAGS_NONE, NULL, NULL),
          std::memory_order_release);
    });

    TEST_ASSERT_TRUE (wait_until_condition (
      [&] () {
          return dealer_core->test_admit_send_parts_scoped_count ()
                   > s1_admit_before
                 || pinned_rc.load (std::memory_order_acquire) != -1;
      },
      test_condition_timeout_ms));
    TEST_ASSERT_EQUAL_INT (-1, pinned_rc.load (std::memory_order_acquire));
    TEST_ASSERT_EQUAL_UINT64 (0, router_a_pipe->get_rcv_pending_msgs_approx ());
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

    dealer_core->test_release_pipe (dealer_ra_pipe);
    dealer_core->test_release_pipe (dealer_rb_pipe);
    router_a_core->test_release_pipe (router_a_pipe);
    router_b_core->test_release_pipe (router_b_pipe);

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
    zlink::dealer_t *const dealer_core =
      static_cast<zlink::dealer_t *> (as_socket_handle (dealer).socket);
    zlink::socket_base_t *const router_core = as_socket_handle (router).socket;
    TEST_ASSERT_NOT_NULL (dealer_core);
    TEST_ASSERT_NOT_NULL (router_core);
    TEST_ASSERT_TRUE (wait_until_condition (
      [&] () {
          (void) router_core->test_process_commands_only ();
          (void) dealer_core->test_process_commands_only ();
          return dealer_core->test_peer_weight_count (zero_weight) == 1;
      },
      test_condition_timeout_ms));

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

//  S3 behavioral invariance (DEALER): a 2-part DONTWAIT send whose first part
//  enters the pipe and whose second part exceeds byte HWM must atomically roll
//  back part 0, return ZLINK_SUBMIT_BACKPRESSURED / EAGAIN, free each heap
//  buffer exactly once even after caller closes parts, never surface a partial
//  record on the peer, and fire the registered SEND_WRITABLE wait token once
//  the filler drains. Must pass identically with or without S3 retry copies.
void test_s3_dealer_dontwait_multipart_mid_hwm_rollback_and_writable_token ()
{
    void *router = test_context_socket (ZLINK_SOCKET_ROUTER);
    void *dealer = test_context_socket (ZLINK_SOCKET_DEALER);
    configure_basic_socket (router);
    configure_basic_socket (dealer);

    //  inproc pipe HWM = sndhwm + rcvhwm = 1024 bytes.
    //  Filler (400B + 64B = 464B) leaves 560B; part 0 (200B + 64B = 264B)
    //  enters the pipe (728B <= 1024B); part 1 (400B + 64B = 464B) exceeds
    //  byte HWM (1192B > 1024B) and rolls part 0 back. record_bytes = 728B.
    const uint64_t half_hwm = 512;
    TEST_ASSERT_EQUAL_INT (
      ZLINK_CONFIG_OK,
      zlink_set_option (dealer, ZLINK_OPT_SNDHWM, &half_hwm,
                        sizeof (half_hwm)));
    TEST_ASSERT_EQUAL_INT (
      ZLINK_CONFIG_OK,
      zlink_set_option (router, ZLINK_OPT_RCVHWM, &half_hwm,
                        sizeof (half_hwm)));

    TEST_ASSERT_EQUAL_INT (ZLINK_BIND_OK,
                           zlink_bind (router, "inproc://s3-dealer-mid-hwm"));
    TEST_ASSERT_EQUAL_INT (
      ZLINK_CONNECT_OK, zlink_connect (dealer, "inproc://s3-dealer-mid-hwm"));

    //  Prime the inproc route so ROUTER consumes the initial routing-id
    //  preamble frame and the pipe starts empty before queuing the filler.
    {
        zlink_msg_t hi;
        init_msg_str (&hi, "hi");
        TEST_ASSERT_EQUAL_INT (
          ZLINK_SUBMIT_OK,
          zlink_send (dealer, &hi, 1, ZLINK_SEND_FLAGS_NONE, NULL, NULL));
        const zlink_routing_id_t *prime_src = NULL;
        zlink_reply_token_t prime_tok = 0;
        zlink_msg_t prime_parts[2];
        size_t prime_count = 0;
        TEST_ASSERT_EQUAL_INT (
          ZLINK_RECV_OK,
          zlink_router_recv (router, &prime_src, &prime_tok, prime_parts, 2,
                             &prime_count, ZLINK_RECV_FLAGS_NONE));
        zlink_multipart_close (prime_parts, prime_count);
    }

    zlink_msg_t filler;
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, zlink_msg_init_size (&filler, 400));
    memset (zlink_msg_data (&filler), 'L', 400);
    TEST_ASSERT_EQUAL_INT (
      ZLINK_SUBMIT_OK,
      zlink_send (dealer, &filler, 1, ZLINK_SEND_FLAGS_NONE, NULL, NULL));

    tracked_buffer_t t0;
    tracked_buffer_t t1;
    zlink_msg_t parts[2];
    init_tracked_heap_msg (&parts[0], 200, 'P', &t0);
    init_tracked_heap_msg (&parts[1], 400, 'Q', &t1);

    int user_tag = 42;
    zlink_completion_id_t cid = 0;
    errno = 0;
    TEST_ASSERT_EQUAL_INT (
      ZLINK_SUBMIT_BACKPRESSURED,
      zlink_send (dealer, parts, 2, ZLINK_SEND_FLAGS_DONTWAIT, &user_tag,
                  &cid));
    TEST_ASSERT_EQUAL_INT (EAGAIN, zlink_errno ());
    TEST_ASSERT_TRUE (cid != 0);

    //  Both heap buffers must have been freed exactly once (part 0 by rollback,
    //  part 1 by consume_send_part), and explicit caller close must be safe.
    TEST_ASSERT_EQUAL_INT (1, t0.free_count.load (std::memory_order_acquire));
    TEST_ASSERT_EQUAL_INT (1, t1.free_count.load (std::memory_order_acquire));
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, zlink_msg_close (&parts[0]));
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, zlink_msg_close (&parts[1]));
    TEST_ASSERT_EQUAL_INT (1, t0.free_count.load (std::memory_order_acquire));
    TEST_ASSERT_EQUAL_INT (1, t1.free_count.load (std::memory_order_acquire));

    //  Peer must see only the 400B filler and NO partial part 0.
    const zlink_routing_id_t *src = NULL;
    zlink_reply_token_t tok = 0;
    zlink_msg_t rparts[4];
    size_t rcount = 0;
    TEST_ASSERT_EQUAL_INT (
      ZLINK_RECV_OK,
      zlink_router_recv (router, &src, &tok, rparts, 4, &rcount,
                         ZLINK_RECV_FLAGS_NONE));
    TEST_ASSERT_EQUAL_UINT (1, rcount);
    TEST_ASSERT_EQUAL_UINT (400, zlink_msg_size (&rparts[0]));
    zlink_multipart_close (rparts, rcount);

    TEST_ASSERT_EQUAL_INT (
      ZLINK_RECV_NO_DATA,
      zlink_router_recv (router, &src, &tok, rparts, 4, &rcount,
                         ZLINK_RECV_FLAGS_DONTWAIT));

    //  Draining the filler frees 1024B >= record_bytes (728B), so the exact
    //  SEND_WRITABLE token must arrive with matching completion_id & context.
    zlink_completion_t completion;
    memset (&completion, 0, sizeof (completion));
    completion.struct_size = sizeof (completion);
    TEST_ASSERT_EQUAL_INT (
      ZLINK_RECV_OK,
      zlink_completion_recv (dealer, &completion, ZLINK_RECV_FLAGS_NONE));
    TEST_ASSERT_EQUAL_INT (ZLINK_COMPLETION_WRITABLE, completion.kind);
    TEST_ASSERT_EQUAL_UINT64 (cid, completion.completion_id);
    TEST_ASSERT_EQUAL_PTR (&user_tag, completion.user_context);
    zlink_completion_close (&completion);

    //  Subsequent 2-part DONTWAIT send of the same size succeeds cleanly.
    tracked_buffer_t t2;
    tracked_buffer_t t3;
    init_tracked_heap_msg (&parts[0], 200, 'A', &t2);
    init_tracked_heap_msg (&parts[1], 400, 'B', &t3);
    TEST_ASSERT_EQUAL_INT (
      ZLINK_SUBMIT_OK,
      zlink_send (dealer, parts, 2, ZLINK_SEND_FLAGS_DONTWAIT, NULL, NULL));
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, zlink_msg_close (&parts[0]));
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, zlink_msg_close (&parts[1]));

    TEST_ASSERT_EQUAL_INT (
      ZLINK_RECV_OK,
      zlink_router_recv (router, &src, &tok, rparts, 4, &rcount,
                         ZLINK_RECV_FLAGS_NONE));
    TEST_ASSERT_EQUAL_UINT (2, rcount);
    TEST_ASSERT_EQUAL_UINT (200, zlink_msg_size (&rparts[0]));
    TEST_ASSERT_EQUAL_UINT (400, zlink_msg_size (&rparts[1]));
    zlink_multipart_close (rparts, rcount);
    TEST_ASSERT_EQUAL_INT (1, t2.free_count.load (std::memory_order_acquire));
    TEST_ASSERT_EQUAL_INT (1, t3.free_count.load (std::memory_order_acquire));

    test_context_socket_close (dealer);
    test_context_socket_close (router);
}

//  S3 behavioral invariance (ROUTER no-route): zlink_send_rid DONTWAIT
//  multipart to an unknown RID must free every heap part exactly once with no
//  double-free or leak under both mandatory=1 (EHOSTUNREACH) and mandatory=0
//  (silent drop). Must pass identically with or without S3 retry copies.
void test_s3_router_dontwait_multipart_no_route_mandatory_and_non_mandatory ()
{
    void *router = test_context_socket (ZLINK_SOCKET_ROUTER);
    configure_basic_socket (router);
    TEST_ASSERT_EQUAL_INT (ZLINK_BIND_OK,
                           zlink_bind (router, "inproc://s3-router-no-route"));

    zlink_routing_id_t unknown_rid;
    memset (&unknown_rid, 0, sizeof (unknown_rid));
    unknown_rid.size = 12;
    memcpy (unknown_rid.data, "no-such-peer", 12);

    //  1) mandatory = 1 -> ZLINK_SUBMIT_NOT_CONNECTED / EHOSTUNREACH
    {
        const int mandatory = 1;
        TEST_ASSERT_EQUAL_INT (
          ZLINK_CONFIG_OK,
          zlink_set_router_option (router, ZLINK_ROUTER_OPT_MANDATORY,
                                   &mandatory, sizeof (mandatory)));

        tracked_buffer_t t0;
        tracked_buffer_t t1;
        zlink_msg_t parts[2];
        init_tracked_heap_msg (&parts[0], 128, 'M', &t0);
        init_tracked_heap_msg (&parts[1], 128, 'N', &t1);

        int user_tag = 7;
        zlink_completion_id_t cid = UINT64_MAX;
        errno = 0;
        TEST_ASSERT_EQUAL_INT (
          ZLINK_SUBMIT_NOT_CONNECTED,
          zlink_send_rid (router, &unknown_rid, parts, 2,
                          ZLINK_SEND_FLAGS_DONTWAIT, &user_tag, &cid));
        TEST_ASSERT_EQUAL_INT (EHOSTUNREACH, zlink_errno ());
        TEST_ASSERT_EQUAL_UINT64 (0, cid);
        TEST_ASSERT_EQUAL_INT (1, t0.free_count.load (std::memory_order_acquire));
        TEST_ASSERT_EQUAL_INT (1, t1.free_count.load (std::memory_order_acquire));
        TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, zlink_msg_close (&parts[0]));
        TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, zlink_msg_close (&parts[1]));
        TEST_ASSERT_EQUAL_INT (1, t0.free_count.load (std::memory_order_acquire));
        TEST_ASSERT_EQUAL_INT (1, t1.free_count.load (std::memory_order_acquire));
    }

    //  2) mandatory = 0 -> silent drop, ZLINK_SUBMIT_OK, parts freed once
    {
        const int mandatory = 0;
        TEST_ASSERT_EQUAL_INT (
          ZLINK_CONFIG_OK,
          zlink_set_router_option (router, ZLINK_ROUTER_OPT_MANDATORY,
                                   &mandatory, sizeof (mandatory)));

        tracked_buffer_t t0;
        tracked_buffer_t t1;
        zlink_msg_t parts[2];
        init_tracked_heap_msg (&parts[0], 128, 'X', &t0);
        init_tracked_heap_msg (&parts[1], 128, 'Y', &t1);

        zlink_completion_id_t cid = UINT64_MAX;
        TEST_ASSERT_EQUAL_INT (
          ZLINK_SUBMIT_OK,
          zlink_send_rid (router, &unknown_rid, parts, 2,
                          ZLINK_SEND_FLAGS_DONTWAIT, NULL, &cid));
        TEST_ASSERT_EQUAL_UINT64 (0, cid);
        TEST_ASSERT_EQUAL_INT (1, t0.free_count.load (std::memory_order_acquire));
        TEST_ASSERT_EQUAL_INT (1, t1.free_count.load (std::memory_order_acquire));
        TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, zlink_msg_close (&parts[0]));
        TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, zlink_msg_close (&parts[1]));
        TEST_ASSERT_EQUAL_INT (1, t0.free_count.load (std::memory_order_acquire));
        TEST_ASSERT_EQUAL_INT (1, t1.free_count.load (std::memory_order_acquire));
    }

    test_context_socket_close (router);
}

//  S3 behavioral invariance (ROUTER mid-record HWM): zlink_send_rid DONTWAIT
//  2-part send whose first part enters the pipe and whose second part exceeds
//  byte HWM must roll back part 0, free both heap buffers once, emit no
//  partial record to DEALER, and deliver SEND_WRITABLE for the exact peer RID
//  and token once the filler drains.
void test_s3_router_dontwait_multipart_mid_hwm_rollback_and_writable_token ()
{
    void *router = test_context_socket (ZLINK_SOCKET_ROUTER);
    void *dealer = test_context_socket (ZLINK_SOCKET_DEALER);
    configure_basic_socket (router);
    configure_basic_socket (dealer);

    const char *dealer_id = "dealer-r";
    TEST_ASSERT_EQUAL_INT (
      ZLINK_CONFIG_OK,
      zlink_set_routing_id (dealer, dealer_id, strlen (dealer_id)));

    const uint64_t half_hwm = 512;
    TEST_ASSERT_EQUAL_INT (
      ZLINK_CONFIG_OK,
      zlink_set_option (router, ZLINK_OPT_SNDHWM, &half_hwm,
                        sizeof (half_hwm)));
    TEST_ASSERT_EQUAL_INT (
      ZLINK_CONFIG_OK,
      zlink_set_option (dealer, ZLINK_OPT_RCVHWM, &half_hwm,
                        sizeof (half_hwm)));

    TEST_ASSERT_EQUAL_INT (ZLINK_BIND_OK,
                           zlink_bind (router, "inproc://s3-router-mid-hwm"));
    TEST_ASSERT_EQUAL_INT (
      ZLINK_CONNECT_OK, zlink_connect (dealer, "inproc://s3-router-mid-hwm"));

    //  Prime route from DEALER -> ROUTER so ROUTER learns dealer_rid.
    zlink_msg_t hello;
    init_msg_str (&hello, "hi");
    TEST_ASSERT_EQUAL_INT (
      ZLINK_SUBMIT_OK,
      zlink_send (dealer, &hello, 1, ZLINK_SEND_FLAGS_NONE, NULL, NULL));

    const zlink_routing_id_t *src = NULL;
    zlink_reply_token_t tok = 0;
    zlink_msg_t rparts[4];
    size_t rcount = 0;
    TEST_ASSERT_EQUAL_INT (
      ZLINK_RECV_OK,
      zlink_router_recv (router, &src, &tok, rparts, 4, &rcount,
                         ZLINK_RECV_FLAGS_NONE));
    TEST_ASSERT_NOT_NULL (src);
    zlink_routing_id_t dealer_rid = *src;
    zlink_multipart_close (rparts, rcount);

    //  Queue 400B filler on ROUTER -> DEALER (464B in flight, 560B remaining).
    zlink_msg_t filler;
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, zlink_msg_init_size (&filler, 400));
    memset (zlink_msg_data (&filler), 'R', 400);
    TEST_ASSERT_EQUAL_INT (
      ZLINK_SUBMIT_OK,
      zlink_send_rid (router, &dealer_rid, &filler, 1,
                      ZLINK_SEND_FLAGS_DONTWAIT, NULL, NULL));

    //  2-part DONTWAIT: part 0 (200B -> 264B) enters pipe, part 1 (400B -> 464B)
    //  exceeds 1024B byte HWM and rolls part 0 back.
    tracked_buffer_t t0;
    tracked_buffer_t t1;
    zlink_msg_t parts[2];
    init_tracked_heap_msg (&parts[0], 200, 'S', &t0);
    init_tracked_heap_msg (&parts[1], 400, 'T', &t1);

    int user_tag = 99;
    zlink_completion_id_t cid = 0;
    errno = 0;
    TEST_ASSERT_EQUAL_INT (
      ZLINK_SUBMIT_BACKPRESSURED,
      zlink_send_rid (router, &dealer_rid, parts, 2, ZLINK_SEND_FLAGS_DONTWAIT,
                      &user_tag, &cid));
    TEST_ASSERT_EQUAL_INT (EAGAIN, zlink_errno ());
    TEST_ASSERT_TRUE (cid != 0);

    TEST_ASSERT_EQUAL_INT (1, t0.free_count.load (std::memory_order_acquire));
    TEST_ASSERT_EQUAL_INT (1, t1.free_count.load (std::memory_order_acquire));
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, zlink_msg_close (&parts[0]));
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, zlink_msg_close (&parts[1]));
    TEST_ASSERT_EQUAL_INT (1, t0.free_count.load (std::memory_order_acquire));
    TEST_ASSERT_EQUAL_INT (1, t1.free_count.load (std::memory_order_acquire));

    //  DEALER must receive only the 400B filler and NO partial part 0.
    TEST_ASSERT_EQUAL_INT (
      ZLINK_RECV_OK,
      zlink_recv (dealer, NULL, rparts, 4, &rcount, ZLINK_RECV_FLAGS_NONE));
    TEST_ASSERT_EQUAL_UINT (1, rcount);
    TEST_ASSERT_EQUAL_UINT (400, zlink_msg_size (&rparts[0]));
    zlink_multipart_close (rparts, rcount);

    TEST_ASSERT_EQUAL_INT (
      ZLINK_RECV_NO_DATA,
      zlink_recv (dealer, NULL, rparts, 4, &rcount, ZLINK_RECV_FLAGS_DONTWAIT));

    //  ROUTER must receive the exact SEND_WRITABLE token for dealer_rid.
    zlink_completion_t completion;
    memset (&completion, 0, sizeof (completion));
    completion.struct_size = sizeof (completion);
    TEST_ASSERT_EQUAL_INT (
      ZLINK_RECV_OK,
      zlink_completion_recv (router, &completion, ZLINK_RECV_FLAGS_NONE));
    TEST_ASSERT_EQUAL_INT (ZLINK_COMPLETION_WRITABLE, completion.kind);
    TEST_ASSERT_EQUAL_UINT64 (cid, completion.completion_id);
    TEST_ASSERT_EQUAL_PTR (&user_tag, completion.user_context);
    TEST_ASSERT_EQUAL_UINT8 (dealer_rid.size, completion.peer_rid.size);
    TEST_ASSERT_EQUAL_MEMORY (dealer_rid.data, completion.peer_rid.data,
                              dealer_rid.size);
    zlink_completion_close (&completion);

    //  Subsequent 2-part routed send delivers cleanly.
    tracked_buffer_t t2;
    tracked_buffer_t t3;
    init_tracked_heap_msg (&parts[0], 200, 'U', &t2);
    init_tracked_heap_msg (&parts[1], 400, 'V', &t3);
    TEST_ASSERT_EQUAL_INT (
      ZLINK_SUBMIT_OK,
      zlink_send_rid (router, &dealer_rid, parts, 2, ZLINK_SEND_FLAGS_DONTWAIT,
                      NULL, NULL));
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, zlink_msg_close (&parts[0]));
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, zlink_msg_close (&parts[1]));

    TEST_ASSERT_EQUAL_INT (
      ZLINK_RECV_OK,
      zlink_recv (dealer, NULL, rparts, 4, &rcount, ZLINK_RECV_FLAGS_NONE));
    TEST_ASSERT_EQUAL_UINT (2, rcount);
    TEST_ASSERT_EQUAL_UINT (200, zlink_msg_size (&rparts[0]));
    TEST_ASSERT_EQUAL_UINT (400, zlink_msg_size (&rparts[1]));
    zlink_multipart_close (rparts, rcount);
    TEST_ASSERT_EQUAL_INT (1, t2.free_count.load (std::memory_order_acquire));
    TEST_ASSERT_EQUAL_INT (1, t3.free_count.load (std::memory_order_acquire));

    test_context_socket_close (dealer);
    test_context_socket_close (router);
}

// 4.6a: send_timeout_ms() reads atomic options.sndtimeo without taking a
// socket turn. Reverting send_timeout_ms() to take socket_receive_entry_scope_t
// causes the sync-acquisition assertions below to fail.
void test_4_6a_sndtimeo_read_takes_no_socket_turn ()
{
    void *dealer = test_context_socket (ZLINK_SOCKET_DEALER);
    void *peer = test_context_socket (ZLINK_SOCKET_DEALER);
    configure_basic_socket (dealer);
    configure_basic_socket (peer);

    const char *endpoint = "inproc://test_4_6a_sndtimeo_no_turn";
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, zlink_bind (peer, endpoint));
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, zlink_connect (dealer, endpoint));

    // Warm up the connection so pipe admission is ready.
    zlink_msg_t warm;
    init_msg_str (&warm, "warm");
    TEST_ASSERT_EQUAL_INT (
      ZLINK_SUBMIT_OK,
      zlink_send (dealer, &warm, 1, ZLINK_SEND_FLAGS_NONE, NULL, NULL));
    zlink_msg_t rparts[2];
    size_t rcount = 0;
    TEST_ASSERT_EQUAL_INT (
      ZLINK_RECV_OK,
      zlink_recv (peer, NULL, rparts, 2, &rcount, ZLINK_RECV_FLAGS_NONE));
    zlink_multipart_close (rparts, rcount);

    const int new_timeout = 345;
    TEST_ASSERT_EQUAL_INT (
      ZLINK_CONFIG_OK,
      zlink_set_option (dealer, ZLINK_OPT_SNDTIMEO, &new_timeout,
                        sizeof (new_timeout)));

    {
        socket_handle_t handle = as_socket_handle (dealer);
        TEST_ASSERT_NOT_NULL (handle.socket);
        const uint64_t before =
          zlink::socket_lifecycle_coordinator_t::
            test_current_thread_sync_acquisitions ();
        const int observed = handle.socket->send_timeout_ms ();
        const uint64_t after =
          zlink::socket_lifecycle_coordinator_t::
            test_current_thread_sync_acquisitions ();
        TEST_ASSERT_EQUAL_INT (new_timeout, observed);
        TEST_ASSERT_EQUAL_UINT64 (0, after - before);
    }

    // Blocking DEALER send fast path must acquire only the single send turn,
    // not an extra turn for send_timeout_ms().
    zlink_msg_t msg;
    init_msg_str (&msg, "fast");
    const uint64_t send_sync_before =
      zlink::socket_lifecycle_coordinator_t::
        test_current_thread_sync_acquisitions ();
    TEST_ASSERT_EQUAL_INT (
      ZLINK_SUBMIT_OK,
      zlink_send (dealer, &msg, 1, ZLINK_SEND_FLAGS_NONE, NULL, NULL));
    const uint64_t send_sync_after =
      zlink::socket_lifecycle_coordinator_t::
        test_current_thread_sync_acquisitions ();
    TEST_ASSERT_EQUAL_UINT64 (1, send_sync_after - send_sync_before);

    TEST_ASSERT_EQUAL_INT (
      ZLINK_RECV_OK,
      zlink_recv (peer, NULL, rparts, 2, &rcount, ZLINK_RECV_FLAGS_NONE));
    TEST_ASSERT_EQUAL_UINT (1, rcount);
    TEST_ASSERT_TRUE (msg_equals (&rparts[0], "fast"));
    zlink_multipart_close (rparts, rcount);

    test_context_socket_close (dealer);
    test_context_socket_close (peer);
}

// 4.6a: A send started after changing ZLINK_OPT_SNDTIMEO observes the new
// timeout (README.ko.md:1119), both on the same thread and across threads
// synchronized via happens-before, and concurrent option updates are race-free.
void test_4_6a_sndtimeo_option_change_ordering ()
{
    void *dealer = test_context_socket (ZLINK_SOCKET_DEALER);
    const int linger = 0;
    TEST_ASSERT_EQUAL_INT (
      ZLINK_CONFIG_OK,
      zlink_set_option (dealer, ZLINK_OPT_LINGER, &linger, sizeof (linger)));

    zlink::socket_base_t *const dealer_core = as_socket_handle (dealer).socket;
    TEST_ASSERT_NOT_NULL (dealer_core);

    // 1. Same-thread ordering: 0ms returns immediately; 80ms waits; 0ms again.
    int timeout = 0;
    TEST_ASSERT_EQUAL_INT (
      ZLINK_CONFIG_OK,
      zlink_set_option (dealer, ZLINK_OPT_SNDTIMEO, &timeout, sizeof (timeout)));
    TEST_ASSERT_EQUAL_INT (0, dealer_core->send_timeout_ms ());
    {
        zlink_msg_t msg;
        init_msg_str (&msg, "t0");
        const auto t0 = std::chrono::steady_clock::now ();
        TEST_ASSERT_EQUAL_INT (
          ZLINK_SUBMIT_BACKPRESSURED,
          zlink_send (dealer, &msg, 1, ZLINK_SEND_FLAGS_NONE, NULL, NULL));
        const auto elapsed_ms =
          std::chrono::duration_cast<std::chrono::milliseconds> (
            std::chrono::steady_clock::now () - t0)
            .count ();
        TEST_ASSERT_TRUE (elapsed_ms < 50);
    }

    timeout = 80;
    TEST_ASSERT_EQUAL_INT (
      ZLINK_CONFIG_OK,
      zlink_set_option (dealer, ZLINK_OPT_SNDTIMEO, &timeout, sizeof (timeout)));
    TEST_ASSERT_EQUAL_INT (80, dealer_core->send_timeout_ms ());
    {
        zlink_msg_t msg;
        init_msg_str (&msg, "t80");
        const auto t0 = std::chrono::steady_clock::now ();
        TEST_ASSERT_EQUAL_INT (
          ZLINK_SUBMIT_BACKPRESSURED,
          zlink_send (dealer, &msg, 1, ZLINK_SEND_FLAGS_NONE, NULL, NULL));
        const auto elapsed_ms =
          std::chrono::duration_cast<std::chrono::milliseconds> (
            std::chrono::steady_clock::now () - t0)
            .count ();
        TEST_ASSERT_TRUE (elapsed_ms >= 50);
    }

    timeout = 0;
    TEST_ASSERT_EQUAL_INT (
      ZLINK_CONFIG_OK,
      zlink_set_option (dealer, ZLINK_OPT_SNDTIMEO, &timeout, sizeof (timeout)));
    TEST_ASSERT_EQUAL_INT (0, dealer_core->send_timeout_ms ());
    {
        zlink_msg_t msg;
        init_msg_str (&msg, "t0_again");
        const auto t0 = std::chrono::steady_clock::now ();
        TEST_ASSERT_EQUAL_INT (
          ZLINK_SUBMIT_BACKPRESSURED,
          zlink_send (dealer, &msg, 1, ZLINK_SEND_FLAGS_NONE, NULL, NULL));
        const auto elapsed_ms =
          std::chrono::duration_cast<std::chrono::milliseconds> (
            std::chrono::steady_clock::now () - t0)
            .count ();
        TEST_ASSERT_TRUE (elapsed_ms < 50);
    }

    // 2. Cross-thread happens-before ordering: setter writes SNDTIMEO=70,
    // publishes ready flag; sender observes 70ms timeout.
    std::atomic<bool> option_published (false);
    std::thread setter ([dealer, &option_published] () {
        const int next_timeout = 70;
        const zlink_config_result_t rc = zlink_set_option (
          dealer, ZLINK_OPT_SNDTIMEO, &next_timeout, sizeof (next_timeout));
        TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, rc);
        option_published.store (true, std::memory_order_release);
    });
    TEST_ASSERT_TRUE (wait_until_condition (
      [&] () { return option_published.load (std::memory_order_acquire); },
      test_condition_timeout_ms));
    setter.join ();

    TEST_ASSERT_EQUAL_INT (70, dealer_core->send_timeout_ms ());
    {
        zlink_msg_t msg;
        init_msg_str (&msg, "t70");
        const auto t0 = std::chrono::steady_clock::now ();
        TEST_ASSERT_EQUAL_INT (
          ZLINK_SUBMIT_BACKPRESSURED,
          zlink_send (dealer, &msg, 1, ZLINK_SEND_FLAGS_NONE, NULL, NULL));
        const auto elapsed_ms =
          std::chrono::duration_cast<std::chrono::milliseconds> (
            std::chrono::steady_clock::now () - t0)
            .count ();
        TEST_ASSERT_TRUE (elapsed_ms >= 45);
    }

    // 3. Concurrent setsockopt(SNDTIMEO) + send on a connected socket must be
    // race-free under TSan.
    void *peer = test_context_socket (ZLINK_SOCKET_DEALER);
    configure_basic_socket (peer);
    const char *endpoint = "inproc://test_4_6a_sndtimeo_concurrent";
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, zlink_bind (peer, endpoint));
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, zlink_connect (dealer, endpoint));

    std::atomic<bool> stop (false);
    std::atomic<uint64_t> opt_updates (0);
    std::thread opt_writer ([dealer, &stop, &opt_updates] () {
        for (int i = 0; !stop.load (std::memory_order_acquire); ++i) {
            const int val = (i & 1) ? 500 : 1000;
            (void) zlink_set_option (dealer, ZLINK_OPT_SNDTIMEO, &val,
                                     sizeof (val));
            opt_updates.fetch_add (1, std::memory_order_release);
        }
    });
    TEST_ASSERT_TRUE (wait_until_condition (
      [&] () { return opt_updates.load (std::memory_order_acquire) >= 1; },
      test_condition_timeout_ms));
    for (int i = 0; i != 64; ++i) {
        zlink_msg_t msg;
        init_msg_str (&msg, "c");
        TEST_ASSERT_EQUAL_INT (
          ZLINK_SUBMIT_OK,
          zlink_send (dealer, &msg, 1, ZLINK_SEND_FLAGS_NONE, NULL, NULL));
        zlink_msg_t rparts[2];
        size_t rcount = 0;
        TEST_ASSERT_EQUAL_INT (
          ZLINK_RECV_OK,
          zlink_recv (peer, NULL, rparts, 2, &rcount, ZLINK_RECV_FLAGS_NONE));
        zlink_multipart_close (rparts, rcount);
    }
    stop.store (true, std::memory_order_release);
    opt_writer.join ();

    test_context_socket_close (dealer);
    test_context_socket_close (peer);
}

// 4.5: ROUTER 2-part and 3-part zlink_send_rid (both DONTWAIT and NONE, over
// inproc and TCP) uses the shared try_write_complete_record_and_flush path.
// Reverting router_t::xtry_send_complete_record causes the fast-count
// assertions below to fail.
void test_4_5_router_complete_record_two_and_three_parts ()
{
    const bool transports[2] = {false, true}; // inproc, tcp
    for (int t = 0; t != 2; ++t) {
        const bool use_tcp = transports[t];
        void *router = test_context_socket (ZLINK_SOCKET_ROUTER);
        void *dealer = test_context_socket (ZLINK_SOCKET_DEALER);
        configure_basic_socket (router);
        configure_basic_socket (dealer);
        TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK,
                               zlink_set_routing_id (dealer, "R45-D", 5));

        char endpoint[MAX_SOCKET_STRING];
        if (use_tcp) {
            bind_loopback_ipv4 (router, endpoint, sizeof (endpoint));
            TEST_ASSERT_EQUAL_INT (ZLINK_CONNECT_OK,
                                   zlink_connect (dealer, endpoint));
        } else {
            snprintf (endpoint, sizeof (endpoint), "inproc://test_4_5_multi_%d",
                      t);
            TEST_ASSERT_EQUAL_INT (ZLINK_BIND_OK, zlink_bind (router, endpoint));
            TEST_ASSERT_EQUAL_INT (ZLINK_CONNECT_OK,
                                   zlink_connect (dealer, endpoint));
        }

        // Handshake via DEALER -> ROUTER so the route is adopted and ready.
        zlink_msg_t hello;
        init_msg_str (&hello, "hi");
        TEST_ASSERT_EQUAL_INT (
          ZLINK_SUBMIT_OK,
          zlink_send (dealer, &hello, 1, ZLINK_SEND_FLAGS_NONE, NULL, NULL));

        const zlink_routing_id_t *src = NULL;
        zlink_reply_token_t tok = 0;
        zlink_msg_t rparts[4];
        size_t rcount = 0;
        TEST_ASSERT_EQUAL_INT (
          ZLINK_RECV_OK,
          zlink_router_recv (router, &src, &tok, rparts, 4, &rcount,
                             ZLINK_RECV_FLAGS_NONE));
        TEST_ASSERT_NOT_NULL (src);
        zlink_routing_id_t dealer_rid = *src;
        zlink_multipart_close (rparts, rcount);

        zlink::socket_base_t *const router_core =
          as_socket_handle (router).socket;
        TEST_ASSERT_NOT_NULL (router_core);

        // Single-part send does NOT use the multipart complete-record path.
        const uint64_t before_single =
          router_core->test_complete_record_fast_count ();
        zlink_msg_t single;
        init_msg_str (&single, "one");
        TEST_ASSERT_EQUAL_INT (
          ZLINK_SUBMIT_OK,
          zlink_send_rid (router, &dealer_rid, &single, 1,
                          ZLINK_SEND_FLAGS_DONTWAIT, NULL, NULL));
        TEST_ASSERT_EQUAL_UINT64 (
          before_single, router_core->test_complete_record_fast_count ());
        TEST_ASSERT_EQUAL_INT (
          ZLINK_RECV_OK,
          zlink_recv (dealer, NULL, rparts, 4, &rcount, ZLINK_RECV_FLAGS_NONE));
        TEST_ASSERT_EQUAL_UINT (1, rcount);
        TEST_ASSERT_TRUE (msg_equals (&rparts[0], "one"));
        zlink_multipart_close (rparts, rcount);

        // 2-part DONTWAIT -> uses complete-record fast path.
        const uint64_t before_2_dw =
          router_core->test_complete_record_fast_count ();
        zlink_msg_t parts2[2];
        init_msg_str (&parts2[0], "p2-a");
        init_msg_str (&parts2[1], "p2-b");
        TEST_ASSERT_EQUAL_INT (
          ZLINK_SUBMIT_OK,
          zlink_send_rid (router, &dealer_rid, parts2, 2,
                          ZLINK_SEND_FLAGS_DONTWAIT, NULL, NULL));
        TEST_ASSERT_EQUAL_UINT64 (
          before_2_dw + 1, router_core->test_complete_record_fast_count ());
        TEST_ASSERT_EQUAL_INT (
          ZLINK_RECV_OK,
          zlink_recv (dealer, NULL, rparts, 4, &rcount, ZLINK_RECV_FLAGS_NONE));
        TEST_ASSERT_EQUAL_UINT (2, rcount);
        TEST_ASSERT_TRUE (msg_equals (&rparts[0], "p2-a"));
        TEST_ASSERT_TRUE (msg_equals (&rparts[1], "p2-b"));
        zlink_multipart_close (rparts, rcount);

        // 3-part NONE -> uses complete-record fast path.
        const uint64_t before_3_none =
          router_core->test_complete_record_fast_count ();
        zlink_msg_t parts3[3];
        init_msg_str (&parts3[0], "p3-0");
        init_msg_str (&parts3[1], "p3-1");
        init_msg_str (&parts3[2], "p3-2");
        TEST_ASSERT_EQUAL_INT (
          ZLINK_SUBMIT_OK,
          zlink_send_rid (router, &dealer_rid, parts3, 3, ZLINK_SEND_FLAGS_NONE,
                          NULL, NULL));
        TEST_ASSERT_EQUAL_UINT64 (
          before_3_none + 1, router_core->test_complete_record_fast_count ());
        TEST_ASSERT_EQUAL_INT (
          ZLINK_RECV_OK,
          zlink_recv (dealer, NULL, rparts, 4, &rcount, ZLINK_RECV_FLAGS_NONE));
        TEST_ASSERT_EQUAL_UINT (3, rcount);
        TEST_ASSERT_TRUE (msg_equals (&rparts[0], "p3-0"));
        TEST_ASSERT_TRUE (msg_equals (&rparts[1], "p3-1"));
        TEST_ASSERT_TRUE (msg_equals (&rparts[2], "p3-2"));
        zlink_multipart_close (rparts, rcount);

        test_context_socket_close (dealer);
        test_context_socket_close (router);
    }
}

// 4.5: HWM refusal and no-route (mandatory=1 and mandatory=0) fall back cleanly
// without partial writes or fast-count increments, preserving errno and
// WRITABLE publication.
void test_4_5_router_complete_record_hwm_refusal_and_no_route ()
{
    void *router = test_context_socket (ZLINK_SOCKET_ROUTER);
    void *dealer = test_context_socket (ZLINK_SOCKET_DEALER);
    configure_basic_socket (router);
    configure_basic_socket (dealer);

    const uint64_t hwm_bytes = 1024;
    TEST_ASSERT_EQUAL_INT (
      ZLINK_CONFIG_OK,
      zlink_set_option (router, ZLINK_OPT_SNDHWM, &hwm_bytes,
                        sizeof (hwm_bytes)));
    TEST_ASSERT_EQUAL_INT (
      ZLINK_CONFIG_OK,
      zlink_set_option (dealer, ZLINK_OPT_RCVHWM, &hwm_bytes,
                        sizeof (hwm_bytes)));

    TEST_ASSERT_EQUAL_INT (ZLINK_BIND_OK,
                           zlink_bind (router, "inproc://test_4_5_hwm_noroute"));
    TEST_ASSERT_EQUAL_INT (
      ZLINK_CONNECT_OK,
      zlink_connect (dealer, "inproc://test_4_5_hwm_noroute"));

    // No-route (mandatory=1 default) on 3-part send.
    zlink::socket_base_t *const router_core = as_socket_handle (router).socket;
    TEST_ASSERT_NOT_NULL (router_core);

    zlink_routing_id_t missing_rid;
    memset (&missing_rid, 0, sizeof (missing_rid));
    missing_rid.size = 4;
    memcpy (missing_rid.data, "NONE", 4);

    const uint64_t fast_before_missing =
      router_core->test_complete_record_fast_count ();
    zlink_msg_t mparts[3];
    init_msg_str (&mparts[0], "m0");
    init_msg_str (&mparts[1], "m1");
    init_msg_str (&mparts[2], "m2");
    errno = 0;
    TEST_ASSERT_EQUAL_INT (
      ZLINK_SUBMIT_NOT_CONNECTED,
      zlink_send_rid (router, &missing_rid, mparts, 3,
                      ZLINK_SEND_FLAGS_DONTWAIT, NULL, NULL));
    TEST_ASSERT_EQUAL_INT (EHOSTUNREACH, zlink_errno ());
    TEST_ASSERT_EQUAL_UINT64 (fast_before_missing,
                              router_core->test_complete_record_fast_count ());

    // No-route (mandatory=0) silently drops without using fast path.
    const int non_mandatory = 0;
    TEST_ASSERT_EQUAL_INT (
      ZLINK_CONFIG_OK,
      zlink_set_router_option (router, ZLINK_ROUTER_OPT_MANDATORY,
                               &non_mandatory, sizeof (non_mandatory)));
    init_msg_str (&mparts[0], "d0");
    init_msg_str (&mparts[1], "d1");
    TEST_ASSERT_EQUAL_INT (
      ZLINK_SUBMIT_OK,
      zlink_send_rid (router, &missing_rid, mparts, 2,
                      ZLINK_SEND_FLAGS_DONTWAIT, NULL, NULL));
    TEST_ASSERT_EQUAL_UINT64 (fast_before_missing,
                              router_core->test_complete_record_fast_count ());

    const int mandatory = 1;
    TEST_ASSERT_EQUAL_INT (
      ZLINK_CONFIG_OK,
      zlink_set_router_option (router, ZLINK_ROUTER_OPT_MANDATORY, &mandatory,
                               sizeof (mandatory)));

    // Adopt dealer route.
    zlink_msg_t hello;
    init_msg_str (&hello, "hi");
    TEST_ASSERT_EQUAL_INT (
      ZLINK_SUBMIT_OK,
      zlink_send (dealer, &hello, 1, ZLINK_SEND_FLAGS_NONE, NULL, NULL));
    const zlink_routing_id_t *src = NULL;
    zlink_reply_token_t tok = 0;
    zlink_msg_t rparts[4];
    size_t rcount = 0;
    TEST_ASSERT_EQUAL_INT (
      ZLINK_RECV_OK,
      zlink_router_recv (router, &src, &tok, rparts, 4, &rcount,
                         ZLINK_RECV_FLAGS_NONE));
    zlink_routing_id_t dealer_rid = *src;
    zlink_multipart_close (rparts, rcount);

    // Fill 400B filler so a 3-part 700B record exceeds 1024B byte HWM.
    zlink_msg_t filler;
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, zlink_msg_init_size (&filler, 400));
    memset (zlink_msg_data (&filler), 'F', 400);
    TEST_ASSERT_EQUAL_INT (
      ZLINK_SUBMIT_OK,
      zlink_send_rid (router, &dealer_rid, &filler, 1,
                      ZLINK_SEND_FLAGS_DONTWAIT, NULL, NULL));

    const uint64_t fast_before_hwm =
      router_core->test_complete_record_fast_count ();
    zlink_msg_t hparts[3];
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK,
                           zlink_msg_init_size (&hparts[0], 200));
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK,
                           zlink_msg_init_size (&hparts[1], 250));
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK,
                           zlink_msg_init_size (&hparts[2], 250));
    int tag = 77;
    zlink_completion_id_t cid = 0;
    errno = 0;
    TEST_ASSERT_EQUAL_INT (
      ZLINK_SUBMIT_BACKPRESSURED,
      zlink_send_rid (router, &dealer_rid, hparts, 3, ZLINK_SEND_FLAGS_DONTWAIT,
                      &tag, &cid));
    TEST_ASSERT_EQUAL_INT (EAGAIN, zlink_errno ());
    TEST_ASSERT_TRUE (cid != 0);
    TEST_ASSERT_EQUAL_UINT64 (fast_before_hwm,
                              router_core->test_complete_record_fast_count ());

    // Drain filler -> no partial record, WRITABLE published.
    TEST_ASSERT_EQUAL_INT (
      ZLINK_RECV_OK,
      zlink_recv (dealer, NULL, rparts, 4, &rcount, ZLINK_RECV_FLAGS_NONE));
    TEST_ASSERT_EQUAL_UINT (1, rcount);
    TEST_ASSERT_EQUAL_UINT (400, zlink_msg_size (&rparts[0]));
    zlink_multipart_close (rparts, rcount);
    TEST_ASSERT_EQUAL_INT (
      ZLINK_RECV_NO_DATA,
      zlink_recv (dealer, NULL, rparts, 4, &rcount, ZLINK_RECV_FLAGS_DONTWAIT));

    zlink_completion_t comp;
    memset (&comp, 0, sizeof (comp));
    comp.struct_size = sizeof (comp);
    TEST_ASSERT_EQUAL_INT (
      ZLINK_RECV_OK,
      zlink_completion_recv (router, &comp, ZLINK_RECV_FLAGS_NONE));
    TEST_ASSERT_EQUAL_INT (ZLINK_COMPLETION_WRITABLE, comp.kind);
    TEST_ASSERT_EQUAL_UINT64 (cid, comp.completion_id);
    TEST_ASSERT_EQUAL_PTR (&tag, comp.user_context);
    zlink_completion_close (&comp);

    // Retry 3-part send now fits and uses fast path.
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK,
                           zlink_msg_init_size (&hparts[0], 100));
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK,
                           zlink_msg_init_size (&hparts[1], 100));
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK,
                           zlink_msg_init_size (&hparts[2], 100));
    TEST_ASSERT_EQUAL_INT (
      ZLINK_SUBMIT_OK,
      zlink_send_rid (router, &dealer_rid, hparts, 3, ZLINK_SEND_FLAGS_DONTWAIT,
                      NULL, NULL));
    TEST_ASSERT_EQUAL_UINT64 (fast_before_hwm + 1,
                              router_core->test_complete_record_fast_count ());
    TEST_ASSERT_EQUAL_INT (
      ZLINK_RECV_OK,
      zlink_recv (dealer, NULL, rparts, 4, &rcount, ZLINK_RECV_FLAGS_NONE));
    TEST_ASSERT_EQUAL_UINT (3, rcount);
    zlink_multipart_close (rparts, rcount);

    test_context_socket_close (dealer);
    test_context_socket_close (router);
}

// 4.5: Under HANDOVER, ROUTER complete-record sends follow the newly selected
// route (07-router §10.1) and never deliver to the demoted peer.
void test_4_5_router_complete_record_handover ()
{
    void *router = test_context_socket (ZLINK_SOCKET_ROUTER);
    void *dealer1 = test_context_socket (ZLINK_SOCKET_DEALER);
    void *dealer2 = test_context_socket (ZLINK_SOCKET_DEALER);
    configure_basic_socket (router);
    configure_basic_socket (dealer1);
    configure_basic_socket (dealer2);

    const int handover = ZLINK_RID_DUPLICATE_HANDOVER;
    TEST_ASSERT_EQUAL_INT (
      ZLINK_CONFIG_OK,
      zlink_set_option (router, ZLINK_OPT_RID_DUPLICATE_POLICY, &handover,
                        sizeof (handover)));
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK,
                           zlink_set_routing_id (dealer1, "HO-PEER", 7));
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK,
                           zlink_set_routing_id (dealer2, "HO-PEER", 7));

    char endpoint[MAX_SOCKET_STRING];
    bind_loopback_ipv4 (router, endpoint, sizeof (endpoint));
    TEST_ASSERT_EQUAL_INT (ZLINK_CONNECT_OK, zlink_connect (dealer1, endpoint));

    // Adopt dealer1.
    zlink_msg_t hello1;
    init_msg_str (&hello1, "d1");
    TEST_ASSERT_EQUAL_INT (
      ZLINK_SUBMIT_OK,
      zlink_send (dealer1, &hello1, 1, ZLINK_SEND_FLAGS_NONE, NULL, NULL));

    const zlink_routing_id_t *src = NULL;
    zlink_reply_token_t tok = 0;
    zlink_msg_t rparts[4];
    size_t rcount = 0;
    TEST_ASSERT_EQUAL_INT (
      ZLINK_RECV_OK,
      zlink_router_recv (router, &src, &tok, rparts, 4, &rcount,
                         ZLINK_RECV_FLAGS_NONE));
    zlink_routing_id_t peer_rid = *src;
    zlink_multipart_close (rparts, rcount);

    zlink_router_route_t routes[4];
    size_t route_count = 0;
    TEST_ASSERT_EQUAL_INT (
      ZLINK_CONFIG_OK,
      zlink_router_routes_snapshot (router, routes, 4, &route_count));
    TEST_ASSERT_EQUAL_UINT (1, route_count);
    const uint64_t gen1 = routes[0].route_generation;
    TEST_ASSERT_TRUE (gen1 != 0);

    zlink::socket_base_t *const router_core = as_socket_handle (router).socket;
    TEST_ASSERT_NOT_NULL (router_core);

    // 2-part send before handover goes to dealer1 via fast path.
    const uint64_t before_ho = router_core->test_complete_record_fast_count ();
    zlink_msg_t p1[2];
    init_msg_str (&p1[0], "before-0");
    init_msg_str (&p1[1], "before-1");
    TEST_ASSERT_EQUAL_INT (
      ZLINK_SUBMIT_OK,
      zlink_send_rid (router, &peer_rid, p1, 2, ZLINK_SEND_FLAGS_DONTWAIT, NULL,
                      NULL));
    TEST_ASSERT_EQUAL_UINT64 (before_ho + 1,
                              router_core->test_complete_record_fast_count ());
    TEST_ASSERT_EQUAL_INT (
      ZLINK_RECV_OK,
      zlink_recv (dealer1, NULL, rparts, 4, &rcount, ZLINK_RECV_FLAGS_NONE));
    TEST_ASSERT_EQUAL_UINT (2, rcount);
    TEST_ASSERT_TRUE (msg_equals (&rparts[0], "before-0"));
    TEST_ASSERT_TRUE (msg_equals (&rparts[1], "before-1"));
    zlink_multipart_close (rparts, rcount);

    // Connect dealer2 with the same RID and trigger handover.
    TEST_ASSERT_EQUAL_INT (ZLINK_CONNECT_OK, zlink_connect (dealer2, endpoint));
    zlink_msg_t hello2;
    init_msg_str (&hello2, "d2");
    TEST_ASSERT_EQUAL_INT (
      ZLINK_SUBMIT_OK,
      zlink_send (dealer2, &hello2, 1, ZLINK_SEND_FLAGS_NONE, NULL, NULL));
    TEST_ASSERT_EQUAL_INT (
      ZLINK_RECV_OK,
      zlink_router_recv (router, &src, &tok, rparts, 4, &rcount,
                         ZLINK_RECV_FLAGS_NONE));
    TEST_ASSERT_TRUE (msg_equals (&rparts[0], "d2"));
    zlink_multipart_close (rparts, rcount);

    // Verify route generation advanced to the newly selected pipe.
    uint64_t gen2 = gen1;
    TEST_ASSERT_TRUE (wait_until_condition (
      [&] () {
          route_count = 0;
          if (zlink_router_routes_snapshot (router, routes, 4, &route_count)
                == ZLINK_CONFIG_OK
              && route_count == 1)
              gen2 = routes[0].route_generation;
          return gen2 != gen1;
      },
      test_condition_timeout_ms));
    TEST_ASSERT_TRUE (gen2 != gen1);

    // 3-part send after handover hits fast path and lands exclusively on dealer2.
    const uint64_t after_ho = router_core->test_complete_record_fast_count ();
    zlink_msg_t p2[3];
    init_msg_str (&p2[0], "after-0");
    init_msg_str (&p2[1], "after-1");
    init_msg_str (&p2[2], "after-2");
    TEST_ASSERT_EQUAL_INT (
      ZLINK_SUBMIT_OK,
      zlink_send_rid (router, &peer_rid, p2, 3, ZLINK_SEND_FLAGS_DONTWAIT, NULL,
                      NULL));
    TEST_ASSERT_EQUAL_UINT64 (after_ho + 1,
                              router_core->test_complete_record_fast_count ());

    TEST_ASSERT_EQUAL_INT (
      ZLINK_RECV_OK,
      zlink_recv (dealer2, NULL, rparts, 4, &rcount, ZLINK_RECV_FLAGS_NONE));
    TEST_ASSERT_EQUAL_UINT (3, rcount);
    TEST_ASSERT_TRUE (msg_equals (&rparts[0], "after-0"));
    TEST_ASSERT_TRUE (msg_equals (&rparts[1], "after-1"));
    TEST_ASSERT_TRUE (msg_equals (&rparts[2], "after-2"));
    zlink_multipart_close (rparts, rcount);

    // Demoted dealer1 must receive nothing.
    TEST_ASSERT_EQUAL_INT (
      ZLINK_RECV_NO_DATA,
      zlink_recv (dealer1, NULL, rparts, 4, &rcount, ZLINK_RECV_FLAGS_DONTWAIT));

    test_context_socket_close (dealer2);
    test_context_socket_close (dealer1);
    test_context_socket_close (router);
}

void snapshot_socket_attached_pipes (zlink::socket_base_t *socket_,
                                     std::vector<zlink::pipe_t *> *out_)
{
    struct socket_probe_t : zlink::socket_base_t
    {
        using zlink::socket_base_t::snapshot_attached_pipes;
    };
    (socket_->*&socket_probe_t::snapshot_attached_pipes) (out_);
}

void await_monitor_event (void *monitor_, uint64_t expected_event_)
{
    const auto deadline =
      std::chrono::steady_clock::now () + std::chrono::milliseconds (2000);
    while (std::chrono::steady_clock::now () < deadline) {
        zlink_monitor_event_t ev;
        memset (&ev, 0, sizeof (ev));
        const zlink_recv_result_t rc = zlink_socket_monitor_recv (
          monitor_, &ev, ZLINK_RECV_FLAGS_NONE);
        TEST_ASSERT_EQUAL_INT (ZLINK_RECV_OK, rc);
        if (ev.event == expected_event_)
            return;
    }
    TEST_FAIL_MESSAGE ("timed out waiting for expected monitor event");
}

// DEALER 2-part and 3-part ZLINK_SEND_FLAGS_NONE sends (over inproc and TCP)
// use the shared complete-record fast path with zero retry copies and exact
// single-free ownership. Reverting dealer_t::xtry_send_complete_record causes
// the test_complete_record_fast_count assertions below to fail.
void test_dealer_complete_record_two_and_three_parts ()
{
    const bool transports[2] = {false, true}; // inproc, tcp
    for (int t = 0; t != 2; ++t) {
        const bool use_tcp = transports[t];
        void *sender = test_context_socket (ZLINK_SOCKET_DEALER);
        void *receiver = test_context_socket (ZLINK_SOCKET_DEALER);
        configure_basic_socket (sender);
        configure_basic_socket (receiver);

        char endpoint[MAX_SOCKET_STRING];
        if (use_tcp) {
            bind_loopback_ipv4 (receiver, endpoint, sizeof (endpoint));
            TEST_ASSERT_EQUAL_INT (ZLINK_CONNECT_OK,
                                   zlink_connect (sender, endpoint));
        } else {
            snprintf (endpoint, sizeof (endpoint),
                      "inproc://test_dealer_cr_%d", t);
            TEST_ASSERT_EQUAL_INT (ZLINK_BIND_OK,
                                   zlink_bind (receiver, endpoint));
            TEST_ASSERT_EQUAL_INT (ZLINK_CONNECT_OK,
                                   zlink_connect (sender, endpoint));
        }

        // Warm up pipe readiness via a 1-part send (does NOT use multipart
        // complete-record path).
        zlink::socket_base_t *const sender_core =
          as_socket_handle (sender).socket;
        TEST_ASSERT_NOT_NULL (sender_core);

        const uint64_t fast_before_1 =
          sender_core->test_complete_record_fast_count ();
        zlink_msg_t one;
        init_msg_str (&one, "warmup");
        TEST_ASSERT_EQUAL_INT (
          ZLINK_SUBMIT_OK,
          zlink_send (sender, &one, 1, ZLINK_SEND_FLAGS_NONE, NULL, NULL));
        TEST_ASSERT_EQUAL_UINT64 (
          fast_before_1, sender_core->test_complete_record_fast_count ());

        zlink_msg_t rparts[4];
        size_t rcount = 0;
        TEST_ASSERT_EQUAL_INT (
          ZLINK_RECV_OK,
          zlink_recv (receiver, NULL, rparts, 4, &rcount,
                      ZLINK_RECV_FLAGS_NONE));
        TEST_ASSERT_EQUAL_UINT (1, rcount);
        TEST_ASSERT_TRUE (msg_equals (&rparts[0], "warmup"));
        zlink_multipart_close (rparts, rcount);

        // 2-part NONE send with tracked heap buffers -> complete-record fast
        // path, 0 retry copies, exact single free.
        const uint64_t fast_before_2 =
          sender_core->test_complete_record_fast_count ();
        const uint64_t copies_before_2 =
          sender_core->test_send_attempt_part_copy_count ();
        tracked_buffer_t b2_0;
        tracked_buffer_t b2_1;
        zlink_msg_t parts2[2];
        init_tracked_heap_msg (&parts2[0], 128, 'A', &b2_0);
        init_tracked_heap_msg (&parts2[1], 192, 'B', &b2_1);
        TEST_ASSERT_EQUAL_INT (
          ZLINK_SUBMIT_OK,
          zlink_send (sender, parts2, 2, ZLINK_SEND_FLAGS_NONE, NULL, NULL));
        TEST_ASSERT_EQUAL_UINT64 (
          fast_before_2 + 1, sender_core->test_complete_record_fast_count ());
        TEST_ASSERT_EQUAL_UINT64 (
          copies_before_2, sender_core->test_send_attempt_part_copy_count ());
        TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, zlink_msg_close (&parts2[0]));
        TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, zlink_msg_close (&parts2[1]));

        TEST_ASSERT_EQUAL_INT (
          ZLINK_RECV_OK,
          zlink_recv (receiver, NULL, rparts, 4, &rcount,
                      ZLINK_RECV_FLAGS_NONE));
        TEST_ASSERT_EQUAL_UINT (2, rcount);
        TEST_ASSERT_EQUAL_UINT (128, zlink_msg_size (&rparts[0]));
        TEST_ASSERT_EQUAL_UINT (192, zlink_msg_size (&rparts[1]));
        TEST_ASSERT_EQUAL_UINT8 (
          'A', static_cast<unsigned char *> (zlink_msg_data (&rparts[0]))[0]);
        TEST_ASSERT_EQUAL_UINT8 (
          'B', static_cast<unsigned char *> (zlink_msg_data (&rparts[1]))[0]);
        zlink_multipart_close (rparts, rcount);
        TEST_ASSERT_EQUAL_INT (
          1, b2_0.free_count.load (std::memory_order_acquire));
        TEST_ASSERT_EQUAL_INT (
          1, b2_1.free_count.load (std::memory_order_acquire));

        // 3-part NONE send with tracked heap buffers -> complete-record fast
        // path, 0 retry copies, exact single free.
        const uint64_t fast_before_3 =
          sender_core->test_complete_record_fast_count ();
        const uint64_t copies_before_3 =
          sender_core->test_send_attempt_part_copy_count ();
        tracked_buffer_t b3_0;
        tracked_buffer_t b3_1;
        tracked_buffer_t b3_2;
        zlink_msg_t parts3[3];
        init_tracked_heap_msg (&parts3[0], 96, 'X', &b3_0);
        init_tracked_heap_msg (&parts3[1], 144, 'Y', &b3_1);
        init_tracked_heap_msg (&parts3[2], 208, 'Z', &b3_2);
        TEST_ASSERT_EQUAL_INT (
          ZLINK_SUBMIT_OK,
          zlink_send (sender, parts3, 3, ZLINK_SEND_FLAGS_NONE, NULL, NULL));
        TEST_ASSERT_EQUAL_UINT64 (
          fast_before_3 + 1, sender_core->test_complete_record_fast_count ());
        TEST_ASSERT_EQUAL_UINT64 (
          copies_before_3, sender_core->test_send_attempt_part_copy_count ());
        TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, zlink_msg_close (&parts3[0]));
        TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, zlink_msg_close (&parts3[1]));
        TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, zlink_msg_close (&parts3[2]));

        TEST_ASSERT_EQUAL_INT (
          ZLINK_RECV_OK,
          zlink_recv (receiver, NULL, rparts, 4, &rcount,
                      ZLINK_RECV_FLAGS_NONE));
        TEST_ASSERT_EQUAL_UINT (3, rcount);
        TEST_ASSERT_EQUAL_UINT (96, zlink_msg_size (&rparts[0]));
        TEST_ASSERT_EQUAL_UINT (144, zlink_msg_size (&rparts[1]));
        TEST_ASSERT_EQUAL_UINT (208, zlink_msg_size (&rparts[2]));
        TEST_ASSERT_EQUAL_UINT8 (
          'X', static_cast<unsigned char *> (zlink_msg_data (&rparts[0]))[0]);
        TEST_ASSERT_EQUAL_UINT8 (
          'Y', static_cast<unsigned char *> (zlink_msg_data (&rparts[1]))[0]);
        TEST_ASSERT_EQUAL_UINT8 (
          'Z', static_cast<unsigned char *> (zlink_msg_data (&rparts[2]))[0]);
        zlink_multipart_close (rparts, rcount);
        TEST_ASSERT_EQUAL_INT (
          1, b3_0.free_count.load (std::memory_order_acquire));
        TEST_ASSERT_EQUAL_INT (
          1, b3_1.free_count.load (std::memory_order_acquire));
        TEST_ASSERT_EQUAL_INT (
          1, b3_2.free_count.load (std::memory_order_acquire));

        test_context_socket_close (sender);
        test_context_socket_close (receiver);
    }
}

// DEALER 3-part NONE send hitting byte HWM refuses cleanly without exposing
// any partial record to the peer, frees heap parts exactly once, and resumes
// fast-path delivery after the peer drains.
void test_dealer_complete_record_hwm_refusal_no_partial_record ()
{
    void *sender = test_context_socket (ZLINK_SOCKET_DEALER);
    void *receiver = test_context_socket (ZLINK_SOCKET_DEALER);
    configure_basic_socket (sender);
    configure_basic_socket (receiver);

    const uint64_t half_hwm = 512;
    TEST_ASSERT_EQUAL_INT (
      ZLINK_CONFIG_OK,
      zlink_set_option (sender, ZLINK_OPT_SNDHWM, &half_hwm,
                        sizeof (half_hwm)));
    TEST_ASSERT_EQUAL_INT (
      ZLINK_CONFIG_OK,
      zlink_set_option (receiver, ZLINK_OPT_RCVHWM, &half_hwm,
                        sizeof (half_hwm)));
    const int short_sndtimeo = 60;
    TEST_ASSERT_EQUAL_INT (
      ZLINK_CONFIG_OK,
      zlink_set_option (sender, ZLINK_OPT_SNDTIMEO, &short_sndtimeo,
                        sizeof (short_sndtimeo)));

    TEST_ASSERT_EQUAL_INT (
      ZLINK_BIND_OK, zlink_bind (receiver, "inproc://test_dealer_cr_hwm"));
    TEST_ASSERT_EQUAL_INT (
      ZLINK_CONNECT_OK,
      zlink_connect (sender, "inproc://test_dealer_cr_hwm"));

    // 400B filler leaves ~560B of the 1024B inproc byte HWM.
    zlink_msg_t filler;
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, zlink_msg_init_size (&filler, 400));
    memset (zlink_msg_data (&filler), 'F', 400);
    TEST_ASSERT_EQUAL_INT (
      ZLINK_SUBMIT_OK,
      zlink_send (sender, &filler, 1, ZLINK_SEND_FLAGS_NONE, NULL, NULL));

    zlink::socket_base_t *const sender_core = as_socket_handle (sender).socket;
    TEST_ASSERT_NOT_NULL (sender_core);
    const uint64_t fast_before =
      sender_core->test_complete_record_fast_count ();

    // 3-part 700B record exceeds remaining HWM -> refuses via timeout without
    // writing any partial frame and frees all 3 heap buffers exactly once.
    tracked_buffer_t t0;
    tracked_buffer_t t1;
    tracked_buffer_t t2;
    zlink_msg_t hparts[3];
    init_tracked_heap_msg (&hparts[0], 200, 'P', &t0);
    init_tracked_heap_msg (&hparts[1], 250, 'Q', &t1);
    init_tracked_heap_msg (&hparts[2], 250, 'R', &t2);
    errno = 0;
    TEST_ASSERT_EQUAL_INT (
      ZLINK_SUBMIT_BACKPRESSURED,
      zlink_send (sender, hparts, 3, ZLINK_SEND_FLAGS_NONE, NULL, NULL));
    TEST_ASSERT_EQUAL_INT (EAGAIN, zlink_errno ());
    TEST_ASSERT_EQUAL_UINT64 (fast_before,
                              sender_core->test_complete_record_fast_count ());
    TEST_ASSERT_EQUAL_INT (1, t0.free_count.load (std::memory_order_acquire));
    TEST_ASSERT_EQUAL_INT (1, t1.free_count.load (std::memory_order_acquire));
    TEST_ASSERT_EQUAL_INT (1, t2.free_count.load (std::memory_order_acquire));
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, zlink_msg_close (&hparts[0]));
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, zlink_msg_close (&hparts[1]));
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, zlink_msg_close (&hparts[2]));
    TEST_ASSERT_EQUAL_INT (1, t0.free_count.load (std::memory_order_acquire));
    TEST_ASSERT_EQUAL_INT (1, t1.free_count.load (std::memory_order_acquire));
    TEST_ASSERT_EQUAL_INT (1, t2.free_count.load (std::memory_order_acquire));

    // Peer must see ONLY the 400B filler -- zero partial frames.
    zlink_msg_t rparts[4];
    size_t rcount = 0;
    TEST_ASSERT_EQUAL_INT (
      ZLINK_RECV_OK,
      zlink_recv (receiver, NULL, rparts, 4, &rcount, ZLINK_RECV_FLAGS_NONE));
    TEST_ASSERT_EQUAL_UINT (1, rcount);
    TEST_ASSERT_EQUAL_UINT (400, zlink_msg_size (&rparts[0]));
    zlink_multipart_close (rparts, rcount);
    TEST_ASSERT_EQUAL_INT (
      ZLINK_RECV_NO_DATA,
      zlink_recv (receiver, NULL, rparts, 4, &rcount,
                  ZLINK_RECV_FLAGS_DONTWAIT));

    // After drain, a 3-part NONE send fits and takes the fast path cleanly.
    TEST_ASSERT_EQUAL_INT (
      ZLINK_CONFIG_OK,
      zlink_set_option (sender, ZLINK_OPT_SNDTIMEO, &test_timeout_ms,
                        sizeof (test_timeout_ms)));
    tracked_buffer_t r0;
    tracked_buffer_t r1;
    tracked_buffer_t r2;
    init_tracked_heap_msg (&hparts[0], 100, '1', &r0);
    init_tracked_heap_msg (&hparts[1], 100, '2', &r1);
    init_tracked_heap_msg (&hparts[2], 100, '3', &r2);
    TEST_ASSERT_EQUAL_INT (
      ZLINK_SUBMIT_OK,
      zlink_send (sender, hparts, 3, ZLINK_SEND_FLAGS_NONE, NULL, NULL));
    TEST_ASSERT_EQUAL_UINT64 (fast_before + 1,
                              sender_core->test_complete_record_fast_count ());
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, zlink_msg_close (&hparts[0]));
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, zlink_msg_close (&hparts[1]));
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, zlink_msg_close (&hparts[2]));

    TEST_ASSERT_EQUAL_INT (
      ZLINK_RECV_OK,
      zlink_recv (receiver, NULL, rparts, 4, &rcount, ZLINK_RECV_FLAGS_NONE));
    TEST_ASSERT_EQUAL_UINT (3, rcount);
    zlink_multipart_close (rparts, rcount);
    TEST_ASSERT_EQUAL_INT (1, r0.free_count.load (std::memory_order_acquire));
    TEST_ASSERT_EQUAL_INT (1, r1.free_count.load (std::memory_order_acquire));
    TEST_ASSERT_EQUAL_INT (1, r2.free_count.load (std::memory_order_acquire));

    test_context_socket_close (sender);
    test_context_socket_close (receiver);
}

// lb_t::try_send_record_to() and end-to-end DEALER multipart complete-record
// behavior when weight changes to 0, a selected peer disconnects, or an
// in-progress multipart record is active.
void test_dealer_complete_record_weight_zero_and_disconnect_fallback ()
{
    // 1) Direct lb_t::try_send_record_to() boundary checks:
    //    - active + weight > 0 succeeds and detaches parts
    //    - weight == 0 refuses immediately with parts untouched & 0 frames sent
    //    - disconnected (pipe_terminated) refuses immediately with parts intact
    //    - in-progress multipart (_more) refuses with parts intact
    {
        zlink::lb_t lb;
        lb_test_harness_t h;
        zlink::pipe_t *peer_a = NULL;
        zlink::pipe_t *peer_b = NULL;
        zlink::pipe_t *const pipe_a =
          h.add_peer (lb, "A", 100, "ep-a", large_hwm, &peer_a);
        zlink::pipe_t *const pipe_b =
          h.add_peer (lb, "B", 100, "ep-b", large_hwm, &peer_b);

        // Weight > 0 succeeds.
        tracked_buffer_t t0;
        tracked_buffer_t t1;
        zlink::msg_t parts[2];
        init_tracked_heap_msg (reinterpret_cast<zlink_msg_t *> (&parts[0]), 64,
                               'A', &t0);
        init_tracked_heap_msg (reinterpret_cast<zlink_msg_t *> (&parts[1]), 64,
                               'B', &t1);
        parts[0].set_flags (zlink::msg_t::more);
        parts[1].reset_flags (zlink::msg_t::more);
        TEST_ASSERT_TRUE (lb.try_send_record_to (pipe_a, parts, 2));
        TEST_ASSERT_SUCCESS_ERRNO (parts[0].close ());
        TEST_ASSERT_SUCCESS_ERRNO (parts[1].close ());

        zlink::msg_t rx;
        TEST_ASSERT_SUCCESS_ERRNO (rx.init ());
        TEST_ASSERT_TRUE (peer_a->read (&rx));
        TEST_ASSERT_TRUE ((rx.flags () & zlink::msg_t::more) != 0);
        TEST_ASSERT_SUCCESS_ERRNO (rx.close ());
        TEST_ASSERT_SUCCESS_ERRNO (rx.init ());
        TEST_ASSERT_TRUE (peer_a->read (&rx));
        TEST_ASSERT_TRUE ((rx.flags () & zlink::msg_t::more) == 0);
        TEST_ASSERT_SUCCESS_ERRNO (rx.close ());
        TEST_ASSERT_EQUAL_INT (1, t0.free_count.load (std::memory_order_acquire));
        TEST_ASSERT_EQUAL_INT (1, t1.free_count.load (std::memory_order_acquire));

        // Weight transitions to 0 -> must refuse without touching parts.
        lb.set_weight (pipe_a, 0);
        tracked_buffer_t z0;
        tracked_buffer_t z1;
        init_tracked_heap_msg (reinterpret_cast<zlink_msg_t *> (&parts[0]), 80,
                               'Z', &z0);
        init_tracked_heap_msg (reinterpret_cast<zlink_msg_t *> (&parts[1]), 96,
                               '0', &z1);
        parts[0].set_flags (zlink::msg_t::more);
        parts[1].reset_flags (zlink::msg_t::more);
        TEST_ASSERT_FALSE (lb.try_send_record_to (pipe_a, parts, 2));
        TEST_ASSERT_EQUAL_UINT (80, parts[0].size ());
        TEST_ASSERT_EQUAL_UINT (96, parts[1].size ());
        TEST_ASSERT_EQUAL_INT (0, z0.free_count.load (std::memory_order_acquire));
        TEST_ASSERT_EQUAL_INT (0, z1.free_count.load (std::memory_order_acquire));
        TEST_ASSERT_SUCCESS_ERRNO (rx.init ());
        TEST_ASSERT_FALSE (peer_a->read (&rx));
        TEST_ASSERT_SUCCESS_ERRNO (rx.close ());

        // Selected peer disconnects (pipe_terminated) -> must refuse without
        // touching parts.
        lb.set_weight (pipe_a, 100);
        lb.pipe_terminated (pipe_a);
        TEST_ASSERT_FALSE (lb.try_send_record_to (pipe_a, parts, 2));
        TEST_ASSERT_EQUAL_UINT (80, parts[0].size ());
        TEST_ASSERT_EQUAL_UINT (96, parts[1].size ());
        TEST_ASSERT_EQUAL_INT (0, z0.free_count.load (std::memory_order_acquire));
        TEST_ASSERT_EQUAL_INT (0, z1.free_count.load (std::memory_order_acquire));

        // In-progress multipart (_more) -> must refuse without touching parts.
        zlink::msg_t prefix;
        TEST_ASSERT_SUCCESS_ERRNO (prefix.init_size (8));
        memset (prefix.data (), 'm', 8);
        prefix.set_flags (zlink::msg_t::more);
        TEST_ASSERT_SUCCESS_ERRNO (lb.sendpipe_to (pipe_b, &prefix));
        TEST_ASSERT_SUCCESS_ERRNO (prefix.close ());
        TEST_ASSERT_FALSE (lb.try_send_record_to (pipe_b, parts, 2));
        TEST_ASSERT_EQUAL_UINT (80, parts[0].size ());
        TEST_ASSERT_EQUAL_UINT (96, parts[1].size ());
        lb.rollback ();

        TEST_ASSERT_SUCCESS_ERRNO (parts[0].close ());
        TEST_ASSERT_SUCCESS_ERRNO (parts[1].close ());
        TEST_ASSERT_EQUAL_INT (1, z0.free_count.load (std::memory_order_acquire));
        TEST_ASSERT_EQUAL_INT (1, z1.free_count.load (std::memory_order_acquire));

        h.teardown (lb);
    }

    // 2) End-to-end TCP DEALER with two DEALER peers: weight -> 0 routes
    //    subsequent 2-part sends to the remaining peer; closing the last peer
    //    refuses cleanly with exact single-free ownership.
    {
        void *sender = test_context_socket (ZLINK_SOCKET_DEALER);
        void *peer_a = test_context_socket (ZLINK_SOCKET_DEALER);
        void *peer_b = test_context_socket (ZLINK_SOCKET_DEALER);
        configure_basic_socket (sender);
        configure_basic_socket (peer_a);
        configure_basic_socket (peer_b);

        zlink_socket_monitor_open_options_t mopts;
        memset (&mopts, 0, sizeof (mopts));
        mopts.events = ZLINK_EVENT_CONNECTION_READY
                       | ZLINK_EVENT_PEER_WEIGHT_CHANGED
                       | ZLINK_EVENT_DISCONNECTED;
        void *mon = zlink_socket_monitor_open (sender, &mopts);
        TEST_ASSERT_NOT_NULL (mon);
        TEST_ASSERT_EQUAL_INT (
          ZLINK_CONFIG_OK,
          zlink_set_option (mon, ZLINK_OPT_RCVTIMEO, &test_timeout_ms,
                            sizeof (test_timeout_ms)));

        char ep_a[MAX_SOCKET_STRING];
        char ep_b[MAX_SOCKET_STRING];
        bind_loopback_ipv4 (peer_a, ep_a, sizeof (ep_a));
        bind_loopback_ipv4 (peer_b, ep_b, sizeof (ep_b));
        TEST_ASSERT_EQUAL_INT (ZLINK_CONNECT_OK, zlink_connect (sender, ep_a));
        await_monitor_event (mon, ZLINK_EVENT_CONNECTION_READY);
        TEST_ASSERT_EQUAL_INT (ZLINK_CONNECT_OK, zlink_connect (sender, ep_b));
        await_monitor_event (mon, ZLINK_EVENT_CONNECTION_READY);

        // Set peer_a weight to 0 and wait for the sender to observe it.
        const uint32_t zero_weight = 0;
        TEST_ASSERT_EQUAL_INT (
          ZLINK_CONFIG_OK,
          zlink_set_dealer_option (peer_a, ZLINK_DEALER_OPT_WEIGHT,
                                   &zero_weight, sizeof (zero_weight)));
        await_monitor_event (mon, ZLINK_EVENT_PEER_WEIGHT_CHANGED);

        zlink::socket_base_t *const sender_core =
          as_socket_handle (sender).socket;
        TEST_ASSERT_NOT_NULL (sender_core);
        const uint64_t fast_before =
          sender_core->test_complete_record_fast_count ();

        // 4 consecutive 2-part NONE sends must all land on peer_b via fast path.
        for (int i = 0; i < 4; ++i) {
            tracked_buffer_t tb0;
            tracked_buffer_t tb1;
            zlink_msg_t parts[2];
            init_tracked_heap_msg (&parts[0], 64, 'a', &tb0);
            init_tracked_heap_msg (&parts[1], 64, 'b', &tb1);
            TEST_ASSERT_EQUAL_INT (
              ZLINK_SUBMIT_OK,
              zlink_send (sender, parts, 2, ZLINK_SEND_FLAGS_NONE, NULL, NULL));
            TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, zlink_msg_close (&parts[0]));
            TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, zlink_msg_close (&parts[1]));

            zlink_msg_t rparts[4];
            size_t rcount = 0;
            TEST_ASSERT_EQUAL_INT (
              ZLINK_RECV_OK,
              zlink_recv (peer_b, NULL, rparts, 4, &rcount,
                          ZLINK_RECV_FLAGS_NONE));
            TEST_ASSERT_EQUAL_UINT (2, rcount);
            zlink_multipart_close (rparts, rcount);
            TEST_ASSERT_EQUAL_INT (
              1, tb0.free_count.load (std::memory_order_acquire));
            TEST_ASSERT_EQUAL_INT (
              1, tb1.free_count.load (std::memory_order_acquire));
        }
        TEST_ASSERT_EQUAL_UINT64 (
          fast_before + 4, sender_core->test_complete_record_fast_count ());

        zlink_msg_t rparts[4];
        size_t rcount = 0;
        TEST_ASSERT_EQUAL_INT (
          ZLINK_RECV_NO_DATA,
          zlink_recv (peer_a, NULL, rparts, 4, &rcount,
                      ZLINK_RECV_FLAGS_DONTWAIT));

        // Disconnect peer_b; wait until sender detaches peer_b's pipe so only
        // weight-0 peer_a remains, then verify 2-part NONE send refuses with
        // ZLINK_SUBMIT_NOT_ADMITTED (ECONNREFUSED), exact single-free
        // ownership, and no partial frame.
        std::vector<zlink::pipe_t *> attached;
        snapshot_socket_attached_pipes (sender_core, &attached);
        const size_t pipes_before_close = attached.size ();
        TEST_ASSERT_TRUE (pipes_before_close >= 2);

        test_context_socket_close (peer_b);
        await_monitor_event (mon, ZLINK_EVENT_DISCONNECTED);
        TEST_ASSERT_SUCCESS_ERRNO (zlink_monitor_close (&mon));

        const auto detach_deadline =
          std::chrono::steady_clock::now () + std::chrono::milliseconds (2000);
        while (std::chrono::steady_clock::now () < detach_deadline) {
            int events = 0;
            size_t events_size = sizeof (events);
            (void) zlink_get_option (sender, ZLINK_OPT_EVENTS, &events,
                                     &events_size);
            attached.clear ();
            snapshot_socket_attached_pipes (sender_core, &attached);
            if (attached.size () <= pipes_before_close / 2)
                break;
            std::this_thread::yield ();
        }
        TEST_ASSERT_EQUAL_UINT (pipes_before_close / 2, attached.size ());

        const int short_sndtimeo = 60;
        TEST_ASSERT_EQUAL_INT (
          ZLINK_CONFIG_OK,
          zlink_set_option (sender, ZLINK_OPT_SNDTIMEO, &short_sndtimeo,
                            sizeof (short_sndtimeo)));
        tracked_buffer_t d0;
        tracked_buffer_t d1;
        zlink_msg_t dparts[2];
        init_tracked_heap_msg (&dparts[0], 80, 'D', &d0);
        init_tracked_heap_msg (&dparts[1], 80, 'E', &d1);
        errno = 0;
        const zlink_submit_result_t rc =
          zlink_send (sender, dparts, 2, ZLINK_SEND_FLAGS_NONE, NULL, NULL);
        TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_NOT_ADMITTED, rc);
        TEST_ASSERT_EQUAL_INT (ECONNREFUSED, zlink_errno ());
        TEST_ASSERT_EQUAL_INT (1, d0.free_count.load (std::memory_order_acquire));
        TEST_ASSERT_EQUAL_INT (1, d1.free_count.load (std::memory_order_acquire));
        TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, zlink_msg_close (&dparts[0]));
        TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, zlink_msg_close (&dparts[1]));
        TEST_ASSERT_EQUAL_INT (1, d0.free_count.load (std::memory_order_acquire));
        TEST_ASSERT_EQUAL_INT (1, d1.free_count.load (std::memory_order_acquire));
        TEST_ASSERT_EQUAL_INT (
          ZLINK_RECV_NO_DATA,
          zlink_recv (peer_a, NULL, rparts, 4, &rcount,
                      ZLINK_RECV_FLAGS_DONTWAIT));

        test_context_socket_close (sender);
        test_context_socket_close (peer_a);
    }
}

// Public-API DEALER multipart send larger than byte HWM into an empty pipe
// refuses the whole-record fast path and falls back to the per-frame path,
// where the empty-pipe oversize exception admits the complete record intact.
void test_dealer_multipart_empty_pipe_oversize_fallback ()
{
    void *sender = test_context_socket (ZLINK_SOCKET_DEALER);
    void *receiver = test_context_socket (ZLINK_SOCKET_DEALER);
    configure_basic_socket (sender);
    configure_basic_socket (receiver);

    const uint64_t half_hwm = 512;
    const int64_t unlimited_maxmsg = -1;
    TEST_ASSERT_EQUAL_INT (
      ZLINK_CONFIG_OK,
      zlink_set_option (sender, ZLINK_OPT_SNDHWM, &half_hwm,
                        sizeof (half_hwm)));
    TEST_ASSERT_EQUAL_INT (
      ZLINK_CONFIG_OK,
      zlink_set_option (receiver, ZLINK_OPT_RCVHWM, &half_hwm,
                        sizeof (half_hwm)));
    TEST_ASSERT_EQUAL_INT (
      ZLINK_CONFIG_OK,
      zlink_set_option (receiver, ZLINK_OPT_MAXMSGSIZE, &unlimited_maxmsg,
                        sizeof (unlimited_maxmsg)));

    TEST_ASSERT_EQUAL_INT (
      ZLINK_BIND_OK,
      zlink_bind (receiver, "inproc://test_dealer_cr_oversize"));
    TEST_ASSERT_EQUAL_INT (
      ZLINK_CONNECT_OK,
      zlink_connect (sender, "inproc://test_dealer_cr_oversize"));

    zlink::socket_base_t *const sender_core = as_socket_handle (sender).socket;
    TEST_ASSERT_NOT_NULL (sender_core);
    const uint64_t fast_before =
      sender_core->test_complete_record_fast_count ();

    // Total payload 4096B exceeds the 1024B inproc byte HWM: whole-record fast
    // path refuses, and the per-frame empty-pipe oversize exception admits it.
    tracked_buffer_t t0;
    tracked_buffer_t t1;
    tracked_buffer_t t2;
    zlink_msg_t parts[3];
    init_tracked_heap_msg (&parts[0], 1500, 'O', &t0);
    init_tracked_heap_msg (&parts[1], 1500, 'V', &t1);
    init_tracked_heap_msg (&parts[2], 1096, 'S', &t2);
    TEST_ASSERT_EQUAL_INT (
      ZLINK_SUBMIT_OK,
      zlink_send (sender, parts, 3, ZLINK_SEND_FLAGS_NONE, NULL, NULL));
    TEST_ASSERT_EQUAL_UINT64 (fast_before,
                              sender_core->test_complete_record_fast_count ());
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, zlink_msg_close (&parts[0]));
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, zlink_msg_close (&parts[1]));
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, zlink_msg_close (&parts[2]));

    zlink_msg_t rparts[4];
    size_t rcount = 0;
    TEST_ASSERT_EQUAL_INT (
      ZLINK_RECV_OK,
      zlink_recv (receiver, NULL, rparts, 4, &rcount, ZLINK_RECV_FLAGS_NONE));
    TEST_ASSERT_EQUAL_UINT (3, rcount);
    TEST_ASSERT_EQUAL_UINT (1500, zlink_msg_size (&rparts[0]));
    TEST_ASSERT_EQUAL_UINT (1500, zlink_msg_size (&rparts[1]));
    TEST_ASSERT_EQUAL_UINT (1096, zlink_msg_size (&rparts[2]));
    TEST_ASSERT_EQUAL_UINT8 (
      'O', static_cast<unsigned char *> (zlink_msg_data (&rparts[0]))[0]);
    TEST_ASSERT_EQUAL_UINT8 (
      'V', static_cast<unsigned char *> (zlink_msg_data (&rparts[1]))[0]);
    TEST_ASSERT_EQUAL_UINT8 (
      'S', static_cast<unsigned char *> (zlink_msg_data (&rparts[2]))[0]);
    zlink_multipart_close (rparts, rcount);
    TEST_ASSERT_EQUAL_INT (1, t0.free_count.load (std::memory_order_acquire));
    TEST_ASSERT_EQUAL_INT (1, t1.free_count.load (std::memory_order_acquire));
    TEST_ASSERT_EQUAL_INT (1, t2.free_count.load (std::memory_order_acquire));

    test_context_socket_close (sender);
    test_context_socket_close (receiver);
}

// When the whole-record fast path refuses due to byte HWM, fallback must
// register the HWM credit waiter so a peer read wakes the blocked DEALER
// multipart send (missing waiter registration stalls until SNDTIMEO).
void test_dealer_multipart_hwm_refusal_wakes_on_peer_read ()
{
    void *sender = test_context_socket (ZLINK_SOCKET_DEALER);
    void *receiver = test_context_socket (ZLINK_SOCKET_DEALER);
    configure_basic_socket (sender);
    configure_basic_socket (receiver);

    const uint64_t half_hwm = 512;
    const int send_timeout_ms = 1500;
    TEST_ASSERT_EQUAL_INT (
      ZLINK_CONFIG_OK,
      zlink_set_option (sender, ZLINK_OPT_SNDHWM, &half_hwm,
                        sizeof (half_hwm)));
    TEST_ASSERT_EQUAL_INT (
      ZLINK_CONFIG_OK,
      zlink_set_option (receiver, ZLINK_OPT_RCVHWM, &half_hwm,
                        sizeof (half_hwm)));
    TEST_ASSERT_EQUAL_INT (
      ZLINK_CONFIG_OK,
      zlink_set_option (sender, ZLINK_OPT_SNDTIMEO, &send_timeout_ms,
                        sizeof (send_timeout_ms)));

    TEST_ASSERT_EQUAL_INT (
      ZLINK_BIND_OK,
      zlink_bind (receiver, "inproc://test_dealer_cr_hwm_wake"));
    TEST_ASSERT_EQUAL_INT (
      ZLINK_CONNECT_OK,
      zlink_connect (sender, "inproc://test_dealer_cr_hwm_wake"));

    // Fill 400B so a 3-part 700B record exceeds the 1024B inproc byte HWM.
    zlink_msg_t filler;
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, zlink_msg_init_size (&filler, 400));
    memset (zlink_msg_data (&filler), 'F', 400);
    TEST_ASSERT_EQUAL_INT (
      ZLINK_SUBMIT_OK,
      zlink_send (sender, &filler, 1, ZLINK_SEND_FLAGS_NONE, NULL, NULL));

    zlink::socket_base_t *const sender_core = as_socket_handle (sender).socket;
    TEST_ASSERT_NOT_NULL (sender_core);
    std::vector<zlink::pipe_t *> sender_pipes;
    snapshot_socket_attached_pipes (sender_core, &sender_pipes);
    TEST_ASSERT_EQUAL_UINT (1, sender_pipes.size ());
    zlink::pipe_t *const out_pipe = sender_pipes[0];
    TEST_ASSERT_NOT_NULL (out_pipe);

    const uint64_t fast_before =
      sender_core->test_complete_record_fast_count ();
    const uint64_t admit_before =
      sender_core->test_admit_send_parts_scoped_count ();
    const uint64_t copy_before =
      sender_core->test_send_attempt_part_copy_count ();

    tracked_buffer_t t0;
    tracked_buffer_t t1;
    tracked_buffer_t t2;
    std::atomic<int> send_rc (-1);
    std::thread sender_thread ([&] {
        zlink_msg_t parts[3];
        init_tracked_heap_msg (&parts[0], 200, 'W', &t0);
        init_tracked_heap_msg (&parts[1], 250, 'K', &t1);
        init_tracked_heap_msg (&parts[2], 250, 'E', &t2);
        const int rc =
          zlink_send (sender, parts, 3, ZLINK_SEND_FLAGS_NONE, NULL, NULL);
        send_rc.store (rc, std::memory_order_release);
        (void) zlink_msg_close (&parts[0]);
        (void) zlink_msg_close (&parts[1]);
        (void) zlink_msg_close (&parts[2]);
    });

    // Wait until the sender thread has refused the whole-record fast path,
    // entered the per-frame HWM fallback, deactivated the pipe under _out_sync
    // (after arm_hwm_credit_wait_unlocked), and reached the admission wait
    // loop before letting the receiver drain. The deadline is only for failure.
    const auto wait_deadline =
      std::chrono::steady_clock::now () + std::chrono::milliseconds (2000);
    bool sender_blocked = false;
    bool saw_credit_waiter = false;
    while (std::chrono::steady_clock::now () < wait_deadline) {
        bool out_active = true;
        bool byte_credit_waiter = false;
        out_pipe->test_flow_probe (&out_active, NULL, NULL,
                                   &byte_credit_waiter, NULL);
        if (!out_active
            && sender_core->test_send_attempt_part_copy_count () > copy_before
            && sender_core->test_admit_send_parts_scoped_count ()
                 >= admit_before + 2) {
            sender_blocked = true;
            saw_credit_waiter = byte_credit_waiter;
            break;
        }
        std::this_thread::yield ();
    }
    if (!sender_blocked) {
        sender_thread.join ();
        TEST_FAIL_MESSAGE ("sender thread did not block after HWM refusal");
    }
    TEST_ASSERT_EQUAL_UINT64 (fast_before,
                              sender_core->test_complete_record_fast_count ());

    // Drain the filler: must wake the blocked sender via the pipe credit wait.
    zlink_msg_t rparts[4];
    size_t rcount = 0;
    TEST_ASSERT_EQUAL_INT (
      ZLINK_RECV_OK,
      zlink_recv (receiver, NULL, rparts, 4, &rcount, ZLINK_RECV_FLAGS_NONE));
    TEST_ASSERT_EQUAL_UINT (1, rcount);
    TEST_ASSERT_EQUAL_UINT (400, zlink_msg_size (&rparts[0]));
    zlink_multipart_close (rparts, rcount);

    // Receive the awakened 3-part record, joining sender_thread before
    // asserting so a missing wake reports a clean test failure.
    const zlink_recv_result_t recv_rc =
      zlink_recv (receiver, NULL, rparts, 4, &rcount, ZLINK_RECV_FLAGS_NONE);
    sender_thread.join ();

    TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_OK,
                           send_rc.load (std::memory_order_acquire));
    TEST_ASSERT_TRUE (saw_credit_waiter);
    TEST_ASSERT_EQUAL_INT (ZLINK_RECV_OK, recv_rc);
    TEST_ASSERT_EQUAL_UINT (3, rcount);
    TEST_ASSERT_EQUAL_UINT (200, zlink_msg_size (&rparts[0]));
    TEST_ASSERT_EQUAL_UINT (250, zlink_msg_size (&rparts[1]));
    TEST_ASSERT_EQUAL_UINT (250, zlink_msg_size (&rparts[2]));
    TEST_ASSERT_EQUAL_UINT8 (
      'W', static_cast<unsigned char *> (zlink_msg_data (&rparts[0]))[0]);
    TEST_ASSERT_EQUAL_UINT8 (
      'K', static_cast<unsigned char *> (zlink_msg_data (&rparts[1]))[0]);
    TEST_ASSERT_EQUAL_UINT8 (
      'E', static_cast<unsigned char *> (zlink_msg_data (&rparts[2]))[0]);
    zlink_multipart_close (rparts, rcount);
    TEST_ASSERT_EQUAL_INT (1, t0.free_count.load (std::memory_order_acquire));
    TEST_ASSERT_EQUAL_INT (1, t1.free_count.load (std::memory_order_acquire));
    TEST_ASSERT_EQUAL_INT (1, t2.free_count.load (std::memory_order_acquire));

    test_context_socket_close (sender);
    test_context_socket_close (receiver);
}

// Public-API DEALER multipart record exceeding ZLINK_OPT_MAXMSGSIZE refuses
// the whole-record fast path, falls back to report EMSGSIZE without leaking
// partial frames or disabling the peer, and subsequent valid records still
// take the fast path.
void test_dealer_multipart_maxmsgsize_refusal_preserves_errno ()
{
    void *sender = test_context_socket (ZLINK_SOCKET_DEALER);
    void *receiver = test_context_socket (ZLINK_SOCKET_DEALER);
    configure_basic_socket (sender);
    configure_basic_socket (receiver);

    const int64_t max_msg_size = 512;
    TEST_ASSERT_EQUAL_INT (
      ZLINK_CONFIG_OK,
      zlink_set_option (receiver, ZLINK_OPT_MAXMSGSIZE, &max_msg_size,
                        sizeof (max_msg_size)));

    TEST_ASSERT_EQUAL_INT (
      ZLINK_BIND_OK, zlink_bind (receiver, "inproc://test_dealer_cr_maxmsg"));
    TEST_ASSERT_EQUAL_INT (
      ZLINK_CONNECT_OK,
      zlink_connect (sender, "inproc://test_dealer_cr_maxmsg"));

    zlink::socket_base_t *const sender_core = as_socket_handle (sender).socket;
    TEST_ASSERT_NOT_NULL (sender_core);
    const uint64_t fast_before =
      sender_core->test_complete_record_fast_count ();

    // 3-part 600B record exceeds receiver's 512B MAXMSGSIZE.
    tracked_buffer_t t0;
    tracked_buffer_t t1;
    tracked_buffer_t t2;
    zlink_msg_t parts[3];
    init_tracked_heap_msg (&parts[0], 200, 'X', &t0);
    init_tracked_heap_msg (&parts[1], 200, 'Y', &t1);
    init_tracked_heap_msg (&parts[2], 200, 'Z', &t2);
    errno = 0;
    TEST_ASSERT_EQUAL_INT (
      ZLINK_SUBMIT_INVALID_ARGUMENT,
      zlink_send (sender, parts, 3, ZLINK_SEND_FLAGS_NONE, NULL, NULL));
    TEST_ASSERT_EQUAL_INT (EMSGSIZE, zlink_errno ());
    TEST_ASSERT_EQUAL_UINT64 (fast_before,
                              sender_core->test_complete_record_fast_count ());
    TEST_ASSERT_EQUAL_INT (1, t0.free_count.load (std::memory_order_acquire));
    TEST_ASSERT_EQUAL_INT (1, t1.free_count.load (std::memory_order_acquire));
    TEST_ASSERT_EQUAL_INT (1, t2.free_count.load (std::memory_order_acquire));
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, zlink_msg_close (&parts[0]));
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, zlink_msg_close (&parts[1]));
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, zlink_msg_close (&parts[2]));
    TEST_ASSERT_EQUAL_INT (1, t0.free_count.load (std::memory_order_acquire));
    TEST_ASSERT_EQUAL_INT (1, t1.free_count.load (std::memory_order_acquire));
    TEST_ASSERT_EQUAL_INT (1, t2.free_count.load (std::memory_order_acquire));

    // No partial frame visible on receiver.
    zlink_msg_t rparts[4];
    size_t rcount = 0;
    TEST_ASSERT_EQUAL_INT (
      ZLINK_RECV_NO_DATA,
      zlink_recv (receiver, NULL, rparts, 4, &rcount,
                  ZLINK_RECV_FLAGS_DONTWAIT));

    // Subsequent valid 2-part 200B record succeeds via the complete-record fast
    // path (peer was NOT deactivated by EMSGSIZE).
    tracked_buffer_t v0;
    tracked_buffer_t v1;
    zlink_msg_t valid[2];
    init_tracked_heap_msg (&valid[0], 100, 'A', &v0);
    init_tracked_heap_msg (&valid[1], 100, 'B', &v1);
    TEST_ASSERT_EQUAL_INT (
      ZLINK_SUBMIT_OK,
      zlink_send (sender, valid, 2, ZLINK_SEND_FLAGS_NONE, NULL, NULL));
    TEST_ASSERT_EQUAL_UINT64 (fast_before + 1,
                              sender_core->test_complete_record_fast_count ());
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, zlink_msg_close (&valid[0]));
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, zlink_msg_close (&valid[1]));

    TEST_ASSERT_EQUAL_INT (
      ZLINK_RECV_OK,
      zlink_recv (receiver, NULL, rparts, 4, &rcount, ZLINK_RECV_FLAGS_NONE));
    TEST_ASSERT_EQUAL_UINT (2, rcount);
    TEST_ASSERT_EQUAL_UINT (100, zlink_msg_size (&rparts[0]));
    TEST_ASSERT_EQUAL_UINT (100, zlink_msg_size (&rparts[1]));
    zlink_multipart_close (rparts, rcount);
    TEST_ASSERT_EQUAL_INT (1, v0.free_count.load (std::memory_order_acquire));
    TEST_ASSERT_EQUAL_INT (1, v1.free_count.load (std::memory_order_acquire));

    test_context_socket_close (sender);
    test_context_socket_close (receiver);
}

// DEALER DONTWAIT multipart zlink_request():
// 1) All ROUTERs HWM-blocked -> ZLINK_SUBMIT_BACKPRESSURED / EAGAIN, heap
//    parts freed exactly once even after caller closes them, no partial frame.
// 2) One ROUTER HWM-blocked ("RA") and one open ("RB") -> 2-part and 3-part
//    DONTWAIT requests bypass "RA" cleanly and deliver to "RB" with exact
//    single-free ownership and zero leaked/partial frames on "RA".
void test_dealer_dontwait_request_multipart_hwm_bypass_and_ownership ()
{
    void *router_a = test_context_socket (ZLINK_SOCKET_ROUTER);
    void *router_b = test_context_socket (ZLINK_SOCKET_ROUTER);
    void *dealer = test_context_socket (ZLINK_SOCKET_DEALER);
    configure_basic_socket (router_a);
    configure_basic_socket (router_b);
    configure_basic_socket (dealer);

    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK,
                           zlink_set_routing_id (dealer, "DL", 2));
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK,
                           zlink_set_routing_id (router_a, "RA", 2));
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK,
                           zlink_set_routing_id (router_b, "RB", 2));

    const uint64_t half_hwm = 512;
    TEST_ASSERT_EQUAL_INT (
      ZLINK_CONFIG_OK,
      zlink_set_option (dealer, ZLINK_OPT_SNDHWM, &half_hwm,
                        sizeof (half_hwm)));
    TEST_ASSERT_EQUAL_INT (
      ZLINK_CONFIG_OK,
      zlink_set_option (router_a, ZLINK_OPT_RCVHWM, &half_hwm,
                        sizeof (half_hwm)));
    TEST_ASSERT_EQUAL_INT (
      ZLINK_CONFIG_OK,
      zlink_set_option (router_b, ZLINK_OPT_RCVHWM, &half_hwm,
                        sizeof (half_hwm)));

    TEST_ASSERT_EQUAL_INT (
      ZLINK_BIND_OK,
      zlink_bind (router_a, "inproc://test_dealer_req_bypass_a"));
    TEST_ASSERT_EQUAL_INT (
      ZLINK_BIND_OK,
      zlink_bind (router_b, "inproc://test_dealer_req_bypass_b"));
    TEST_ASSERT_EQUAL_INT (
      ZLINK_CONNECT_OK,
      zlink_connect (dealer, "inproc://test_dealer_req_bypass_a"));
    TEST_ASSERT_EQUAL_INT (
      ZLINK_CONNECT_OK,
      zlink_connect (dealer, "inproc://test_dealer_req_bypass_b"));

    // Send one 400B filler to each ROUTER.
    for (int i = 0; i < 2; ++i) {
        zlink_msg_t filler;
        TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK,
                               zlink_msg_init_size (&filler, 400));
        memset (zlink_msg_data (&filler), i == 0 ? 'a' : 'b', 400);
        TEST_ASSERT_EQUAL_INT (
          ZLINK_SUBMIT_OK,
          zlink_send (dealer, &filler, 1, ZLINK_SEND_FLAGS_NONE, NULL, NULL));
    }

    // 1) Both ROUTERs HWM-blocked -> DONTWAIT 2-part request backpressured,
    //    heap parts freed exactly once even after caller closes them.
    tracked_buffer_t t0;
    tracked_buffer_t t1;
    zlink_msg_t parts[3];
    init_tracked_heap_msg (&parts[0], 200, 'P', &t0);
    init_tracked_heap_msg (&parts[1], 400, 'Q', &t1);

    int wait_tag = 77;
    zlink_completion_id_t wait_cid = 0;
    errno = 0;
    TEST_ASSERT_EQUAL_INT (
      ZLINK_SUBMIT_BACKPRESSURED,
      zlink_request (dealer, NULL, parts, 2, ZLINK_SEND_FLAGS_DONTWAIT, 5000,
                     &wait_tag, &wait_cid));
    TEST_ASSERT_EQUAL_INT (EAGAIN, zlink_errno ());
    TEST_ASSERT_TRUE (wait_cid != 0);
    TEST_ASSERT_EQUAL_INT (1, t0.free_count.load (std::memory_order_acquire));
    TEST_ASSERT_EQUAL_INT (1, t1.free_count.load (std::memory_order_acquire));
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, zlink_msg_close (&parts[0]));
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, zlink_msg_close (&parts[1]));
    TEST_ASSERT_EQUAL_INT (1, t0.free_count.load (std::memory_order_acquire));
    TEST_ASSERT_EQUAL_INT (1, t1.free_count.load (std::memory_order_acquire));

    // 2) Drain only router_b -> WRITABLE wakes; router_a remains blocked.
    const zlink_routing_id_t *src = NULL;
    zlink_reply_token_t tok = 0;
    zlink_msg_t rparts[4];
    size_t rcount = 0;
    TEST_ASSERT_EQUAL_INT (
      ZLINK_RECV_OK,
      zlink_router_recv (router_b, &src, &tok, rparts, 4, &rcount,
                         ZLINK_RECV_FLAGS_NONE));
    TEST_ASSERT_EQUAL_UINT (1, rcount);
    TEST_ASSERT_EQUAL_UINT (400, zlink_msg_size (&rparts[0]));
    zlink_multipart_close (rparts, rcount);
    TEST_ASSERT_EQUAL_INT (
      ZLINK_RECV_NO_DATA,
      zlink_router_recv (router_b, &src, &tok, rparts, 4, &rcount,
                         ZLINK_RECV_FLAGS_DONTWAIT));

    zlink_completion_t comp;
    memset (&comp, 0, sizeof (comp));
    comp.struct_size = sizeof (comp);
    TEST_ASSERT_EQUAL_INT (
      ZLINK_RECV_OK,
      zlink_completion_recv (dealer, &comp, ZLINK_RECV_FLAGS_NONE));
    TEST_ASSERT_EQUAL_INT (ZLINK_COMPLETION_WRITABLE, comp.kind);
    TEST_ASSERT_EQUAL_UINT64 (wait_cid, comp.completion_id);
    TEST_ASSERT_EQUAL_PTR (&wait_tag, comp.user_context);
    zlink_completion_close (&comp);

    // 3) 2-part and 3-part DONTWAIT requests bypass HWM-blocked router_a and
    //    complete cleanly on router_b with exact single-free ownership.
    const size_t part_counts[3] = {2, 3, 2};
    for (int round = 0; round < 3; ++round) {
        const size_t nparts = part_counts[round];
        tracked_buffer_t tb[3];
        zlink_msg_t bparts[3];
        for (size_t p = 0; p != nparts; ++p) {
            init_tracked_heap_msg (&bparts[p], p + 1 == nparts ? 300 : 180,
                                   static_cast<char> ('A' + round * 3 + p),
                                   &tb[p]);
        }
        zlink_completion_id_t req_cid = 0;
        TEST_ASSERT_EQUAL_INT (
          ZLINK_SUBMIT_OK,
          zlink_request (dealer, NULL, bparts, nparts,
                         ZLINK_SEND_FLAGS_DONTWAIT, 5000, NULL, &req_cid));
        TEST_ASSERT_TRUE (req_cid != 0);
        for (size_t p = 0; p != nparts; ++p)
            TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK,
                                   zlink_msg_close (&bparts[p]));

        TEST_ASSERT_EQUAL_INT (
          ZLINK_RECV_OK,
          zlink_router_recv (router_b, &src, &tok, rparts, 4, &rcount,
                             ZLINK_RECV_FLAGS_NONE));
        TEST_ASSERT_EQUAL_UINT (nparts, rcount);
        for (size_t p = 0; p != nparts; ++p) {
            TEST_ASSERT_EQUAL_UINT (p + 1 == nparts ? 300 : 180,
                                    zlink_msg_size (&rparts[p]));
            TEST_ASSERT_EQUAL_UINT8 (
              static_cast<unsigned char> ('A' + round * 3 + p),
              static_cast<unsigned char *> (zlink_msg_data (&rparts[p]))[0]);
        }
        TEST_ASSERT_TRUE (tok != 0);
        zlink_routing_id_t reply_rid = *src;
        zlink_multipart_close (rparts, rcount);
        for (size_t p = 0; p != nparts; ++p)
            TEST_ASSERT_EQUAL_INT (
              1, tb[p].free_count.load (std::memory_order_acquire));

        zlink_msg_t reply_msg;
        init_msg_str (&reply_msg, "ok");
        TEST_ASSERT_EQUAL_INT (
          ZLINK_SUBMIT_OK,
          zlink_reply (router_b, &reply_rid, tok, &reply_msg, 1));

        memset (&comp, 0, sizeof (comp));
        comp.struct_size = sizeof (comp);
        TEST_ASSERT_EQUAL_INT (
          ZLINK_RECV_OK,
          zlink_completion_recv (dealer, &comp, ZLINK_RECV_FLAGS_NONE));
        TEST_ASSERT_EQUAL_INT (ZLINK_COMPLETION_REQUEST, comp.kind);
        TEST_ASSERT_EQUAL_INT (ZLINK_REQUEST_OK, comp.request_result);
        TEST_ASSERT_EQUAL_UINT64 (req_cid, comp.completion_id);
        TEST_ASSERT_EQUAL_UINT (1, comp.reply_part_count);
        TEST_ASSERT_TRUE (msg_equals (&comp.reply_parts[0], "ok"));
        zlink_completion_close (&comp);
    }

    // router_a must still hold only its original 400B filler (no leaked parts).
    TEST_ASSERT_EQUAL_INT (
      ZLINK_RECV_OK,
      zlink_router_recv (router_a, &src, &tok, rparts, 4, &rcount,
                         ZLINK_RECV_FLAGS_NONE));
    TEST_ASSERT_EQUAL_UINT (1, rcount);
    TEST_ASSERT_EQUAL_UINT (400, zlink_msg_size (&rparts[0]));
    zlink_multipart_close (rparts, rcount);
    TEST_ASSERT_EQUAL_INT (
      ZLINK_RECV_NO_DATA,
      zlink_router_recv (router_a, &src, &tok, rparts, 4, &rcount,
                         ZLINK_RECV_FLAGS_DONTWAIT));

    test_context_socket_close (dealer);
    test_context_socket_close (router_a);
    test_context_socket_close (router_b);
}

// Two pipes driven directly under one owner thread, so a test can compare the
// complete-record write with the per-part write and read the pipe ledger.
class record_pipe_pair_t
{
  public:
    explicit record_pipe_pair_t (uint64_t hwm_) : _owner (test_context_socket (ZLINK_SOCKET_PAIR))
    {
        zlink::object_t *const parent =
          static_cast<zlink::object_t *> (as_socket_handle (_owner).socket);
        zlink::object_t *parents[] = {parent, parent};
        const uint64_t hwms[] = {hwm_, hwm_};
        const bool conflates[] = {false, false};
        TEST_ASSERT_EQUAL_INT (0, zlink::pipepair (parents, _pipes, hwms, conflates));
        _pipes[0]->set_event_sink (&_sink);
        _pipes[1]->set_event_sink (&_sink);
    }

    void close ()
    {
        _pipes[0]->terminate (false);
        _pipes[1]->terminate (false);
        int events = 0;
        size_t events_size = sizeof (events);
        TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK,
                               zlink_get_option (_owner, ZLINK_OPT_EVENTS, &events, &events_size));
        TEST_ASSERT_EQUAL_INT (2, _sink.terminated_count);
        test_context_socket_close_zero_linger (_owner);
    }

    zlink::pipe_t *writer () const { return _pipes[0]; }
    zlink::pipe_t *reader () const { return _pipes[1]; }

  private:
    void *_owner;
    zlink::pipe_t *_pipes[2];
    lb_pipe_cleanup_sink_t _sink;
};

typedef std::vector<size_t> record_shape_t;

void init_record (std::vector<zlink::msg_t> *parts_, const record_shape_t &shape_, char fill_)
{
    parts_->resize (shape_.size ());
    for (size_t i = 0; i != shape_.size (); ++i) {
        zlink::msg_t &part = (*parts_)[i];
        TEST_ASSERT_EQUAL_INT (0, part.init_size (shape_[i]));
        memset (part.data (), fill_ + static_cast<int> (i % 16), shape_[i]);
        if (i + 1 != shape_.size ())
            part.set_flags (zlink::msg_t::more);
    }
}

void close_record (std::vector<zlink::msg_t> *parts_)
{
    for (size_t i = 0; i != parts_->size (); ++i)
        TEST_ASSERT_EQUAL_INT (0, (*parts_)[i].close ());
}

// Writes with the complete-record path. Ownership moves only on success.
bool write_whole (zlink::pipe_t *pipe_, const record_shape_t &shape_, char fill_)
{
    std::vector<zlink::msg_t> parts;
    init_record (&parts, shape_, fill_);
    const bool written = pipe_->try_write_complete_record_and_flush (&parts[0], parts.size ());
    if (!written)
        close_record (&parts);
    return written;
}

// Writes the same record one part at a time, as the generic path does.
bool write_by_part (zlink::pipe_t *pipe_,
                    const record_shape_t &shape_,
                    char fill_,
                    zlink::pipe_message_admission_t *admission_out_ = NULL)
{
    std::vector<zlink::msg_t> parts;
    init_record (&parts, shape_, fill_);
    for (size_t i = 0; i != parts.size (); ++i) {
        const bool written =
          i + 1 != parts.size ()
            ? pipe_->write (&parts[i], admission_out_, zlink::pipe_write_complete_record)
            : pipe_->write_and_flush (&parts[i], admission_out_, zlink::pipe_write_complete_record);
        if (!written) {
            pipe_->rollback ();
            for (size_t j = i; j != parts.size (); ++j)
                TEST_ASSERT_EQUAL_INT (0, parts[j].close ());
            return false;
        }
        TEST_ASSERT_EQUAL_INT (0, parts[i].init ());
    }
    return true;
}

void read_record (zlink::pipe_t *pipe_, const record_shape_t &shape_, char fill_)
{
    for (size_t i = 0; i != shape_.size (); ++i) {
        zlink::msg_t part;
        TEST_ASSERT_EQUAL_INT (0, part.init ());
        TEST_ASSERT_TRUE (pipe_->read (&part));
        TEST_ASSERT_EQUAL_UINT64 (shape_[i], part.size ());
        TEST_ASSERT_EQUAL_INT (i + 1 != shape_.size (), (part.flags () & zlink::msg_t::more) != 0);
        const char expected = fill_ + static_cast<int> (i % 16);
        if (shape_[i] != 0) {
            TEST_ASSERT_EQUAL_INT (expected, *static_cast<const char *> (part.data ()));
            TEST_ASSERT_EQUAL_INT (expected,
                                   static_cast<const char *> (part.data ())[shape_[i] - 1]);
        }
        TEST_ASSERT_EQUAL_INT (0, part.close ());
    }
}

uint64_t record_charge (const record_shape_t &shape_)
{
    uint64_t bytes = 0;
    for (size_t i = 0; i != shape_.size (); ++i)
        bytes += sizeof (zlink::msg_t) + shape_[i];
    return bytes;
}

struct pipe_ledger_t
{
    explicit pipe_ledger_t (const record_pipe_pair_t &pair_)
    {
        zlink::pipe_t *const writer = pair_.writer ();
        value[0] = writer->get_msgs_written ();
        value[1] = writer->get_bytes_written ();
        // The pending snapshot uses the credit the writer last sampled.
        writer->get_pending_snapshot (&value[2], &value[3], &value[4], &value[5]);
        writer->test_snapshot_outbound_queue_accounting (pair_.reader (), &value[6], &value[7]);
        value[8] = writer->check_write_room ();
        value[9] = writer->get_oversize_message_admission_count ();
        value[10] = writer->get_oversize_message_admission_max_bytes ();
    }

    uint64_t value[11];
};

void assert_same_ledger (const record_pipe_pair_t &whole_, const record_pipe_pair_t &by_part_)
{
    const pipe_ledger_t whole (whole_);
    const pipe_ledger_t by_part (by_part_);
    TEST_ASSERT_EQUAL_UINT64_ARRAY (by_part.value, whole.value, 11);
    // No unfinished record remains visible after either write.
    TEST_ASSERT_EQUAL_UINT64 (0, whole.value[6]);
}

// A complete-record write leaves the same ledger, credit snapshot, and bytes
// on the queue as writing its parts one at a time, before and after reads.
void test_complete_record_ledger_matches_per_part_write ()
{
    std::vector<record_shape_t> shapes;
    shapes.push_back (record_shape_t{10, 20});
    shapes.push_back (record_shape_t{64, 0});
    shapes.push_back (record_shape_t{0, 0, 0});
    shapes.push_back (record_shape_t{1, 2, 3, 4, 5, 6, 7});
    shapes.push_back (record_shape_t{8, 200000, 8});
    shapes.push_back (record_shape_t{100000, 1, 70000, 0});
    shapes.push_back (record_shape_t (300, 5));

    const uint64_t hwms[] = {large_hwm, 0};
    for (size_t h = 0; h != 2; ++h) {
        record_pipe_pair_t whole (hwms[h]);
        record_pipe_pair_t by_part (hwms[h]);
        uint64_t expected_bytes = 0;
        size_t read_index = 0;
        for (size_t i = 0; i != 2 * shapes.size (); ++i) {
            const record_shape_t &shape = shapes[i % shapes.size ()];
            const char fill = static_cast<char> ('A' + i);
            TEST_ASSERT_TRUE (write_whole (whole.writer (), shape, fill));
            TEST_ASSERT_TRUE (write_by_part (by_part.writer (), shape, fill));
            expected_bytes += record_charge (shape);
            TEST_ASSERT_EQUAL_UINT64 (i + 1, whole.writer ()->get_msgs_written ());
            TEST_ASSERT_EQUAL_UINT64 (expected_bytes, whole.writer ()->get_bytes_written ());
            assert_same_ledger (whole, by_part);

            // Every second record is read, so later writes meet returned
            // credit that no command has delivered to the writer.
            if (i % 2 == 1) {
                const record_shape_t &oldest = shapes[read_index % shapes.size ()];
                const char oldest_fill = static_cast<char> ('A' + read_index);
                read_record (whole.reader (), oldest, oldest_fill);
                read_record (by_part.reader (), oldest, oldest_fill);
                ++read_index;
                assert_same_ledger (whole, by_part);
            }
        }
        for (; read_index != 2 * shapes.size (); ++read_index) {
            const record_shape_t &shape = shapes[read_index % shapes.size ()];
            const char fill = static_cast<char> ('A' + read_index);
            read_record (whole.reader (), shape, fill);
            read_record (by_part.reader (), shape, fill);
        }
        TEST_ASSERT_FALSE (whole.reader ()->check_read ());
        TEST_ASSERT_FALSE (by_part.reader ()->check_read ());
        assert_same_ledger (whole, by_part);
        whole.close ();
        by_part.close ();
    }
}

// The record that exactly fills the byte HWM is written; one more byte leaves
// the pipe untouched for the generic path, which alone arms the credit wait.
void test_complete_record_hwm_and_max_size_boundaries ()
{
    const record_shape_t queued{40, 60};
    const record_shape_t fits{100, 28, 72};
    const record_shape_t too_big{100, 28, 73};
    const uint64_t hwm = record_charge (queued) + record_charge (fits);

    record_pipe_pair_t pair (hwm);
    zlink::pipe_t *const writer = pair.writer ();
    TEST_ASSERT_TRUE (write_whole (writer, queued, 'q'));

    const uint64_t publications = writer->test_outbound_ledger_publish_count ();
    TEST_ASSERT_FALSE (write_whole (writer, too_big, 'x'));
    TEST_ASSERT_EQUAL_UINT64 (publications, writer->test_outbound_ledger_publish_count ());
    TEST_ASSERT_EQUAL_UINT64 (record_charge (queued), writer->get_bytes_written ());
    TEST_ASSERT_FALSE (writer->rollback_incomplete ());
    bool active = false;
    bool waiter = true;
    writer->test_flow_probe (&active, NULL, NULL, &waiter, NULL);
    TEST_ASSERT_TRUE (active);
    TEST_ASSERT_FALSE (waiter);

    TEST_ASSERT_TRUE (write_whole (writer, fits, 'f'));
    TEST_ASSERT_EQUAL_UINT64 (hwm, writer->get_bytes_written ());

    // The generic path makes the same decision on the now full pipe, and only
    // it arms the wait.
    TEST_ASSERT_FALSE (write_whole (writer, queued, 'x'));
    zlink::pipe_message_admission_t admission = zlink::pipe_message_admission_ready;
    TEST_ASSERT_FALSE (write_by_part (writer, queued, 'x', &admission));
    TEST_ASSERT_EQUAL_INT (zlink::pipe_message_admission_hwm_full, admission);
    writer->test_flow_probe (&active, NULL, NULL, &waiter, NULL);
    TEST_ASSERT_FALSE (active);
    TEST_ASSERT_TRUE (waiter);
    read_record (pair.reader (), queued, 'q');
    read_record (pair.reader (), fits, 'f');
    TEST_ASSERT_FALSE (pair.reader ()->check_read ());
    pair.close ();

    // An empty pipe takes a record of exactly the HWM. One byte more is the
    // empty-pipe exception, which stays with the generic path.
    record_pipe_pair_t empty (record_charge (fits));
    TEST_ASSERT_FALSE (write_whole (empty.writer (), too_big, 'x'));
    TEST_ASSERT_EQUAL_UINT64 (0, empty.writer ()->get_oversize_message_admission_count ());
    TEST_ASSERT_TRUE (write_by_part (empty.writer (), too_big, 'o'));
    TEST_ASSERT_EQUAL_UINT64 (1, empty.writer ()->get_oversize_message_admission_count ());
    read_record (empty.reader (), too_big, 'o');
    TEST_ASSERT_TRUE (write_whole (empty.writer (), fits, 'e'));
    TEST_ASSERT_EQUAL_UINT64 (1, empty.writer ()->get_oversize_message_admission_count ());
    read_record (empty.reader (), fits, 'e');
    empty.close ();

    // The maximum message size bounds the payload sum of all parts.
    record_pipe_pair_t bounded (large_hwm);
    bounded.writer ()->set_max_message_bytes (200);
    TEST_ASSERT_TRUE (write_whole (bounded.writer (), fits, 'm'));
    TEST_ASSERT_FALSE (write_whole (bounded.writer (), too_big, 'x'));
    TEST_ASSERT_FALSE (write_by_part (bounded.writer (), too_big, 'x', &admission));
    TEST_ASSERT_EQUAL_INT (zlink::pipe_message_admission_too_large, admission);
    TEST_ASSERT_EQUAL_UINT64 (1, bounded.writer ()->get_msgs_written ());
    read_record (bounded.reader (), fits, 'm');
    TEST_ASSERT_FALSE (bounded.reader ()->check_read ());
    bounded.close ();
}

struct shrink_during_record_t
{
    zlink::pipe_t *writer;
    uint64_t hwm;
    int calls;
};

void shrink_hwm_after_first_part (zlink::pipe_t *pipe_, bool more_, void *userdata_)
{
    shrink_during_record_t *const shrink = static_cast<shrink_during_record_t *> (userdata_);
    if (pipe_ != shrink->writer || !more_ || shrink->calls++ != 0)
        return;
    pipe_->set_hwms (shrink->hwm, shrink->hwm);
}

// A smaller HWM that arrives while an admitted record is being queued applies
// from the next record. The admitted record is neither cut nor refused.
void test_complete_record_commits_when_hwm_shrinks_after_admission ()
{
    const record_shape_t first{16, 16};
    const record_shape_t record{100, 200, 300};
    const uint64_t shrunk_hwm = record_charge (first);

    record_pipe_pair_t pair (large_hwm);
    TEST_ASSERT_TRUE (write_whole (pair.writer (), first, 'a'));

    shrink_during_record_t shrink = {pair.writer (), shrunk_hwm, 0};
    zlink::test_set_pipe_write_commit_hook (&shrink_hwm_after_first_part, &shrink);
    const bool written = write_whole (pair.writer (), record, 'b');
    zlink::test_set_pipe_write_commit_hook (NULL, NULL);

    TEST_ASSERT_TRUE (written);
    TEST_ASSERT_EQUAL_INT (2, shrink.calls);
    TEST_ASSERT_EQUAL_UINT64 (2, pair.writer ()->get_msgs_written ());
    TEST_ASSERT_EQUAL_UINT64 (record_charge (first) + record_charge (record),
                              pair.writer ()->get_bytes_written ());
    TEST_ASSERT_EQUAL_UINT64 (0, pair.writer ()->get_oversize_message_admission_count ());
    TEST_ASSERT_FALSE (write_whole (pair.writer (), first, 'x'));

    read_record (pair.reader (), first, 'a');
    read_record (pair.reader (), record, 'b');
    TEST_ASSERT_FALSE (pair.reader ()->check_read ());
    TEST_ASSERT_TRUE (write_whole (pair.writer (), first, 'c'));
    TEST_ASSERT_FALSE (write_whole (pair.writer (), first, 'x'));
    read_record (pair.reader (), first, 'c');
    pair.close ();
}

// An unfinished record owns the queue tail, so a complete record must not be
// appended to it. The same holds for a message start the owner already took.
void test_complete_record_refused_while_a_record_is_unfinished ()
{
    const record_shape_t record{8, 9, 10};
    record_pipe_pair_t pair (large_hwm);
    zlink::pipe_t *const writer = pair.writer ();

    zlink::msg_t prefix;
    TEST_ASSERT_EQUAL_INT (0, prefix.init_size (4));
    memset (prefix.data (), 'p', 4);
    prefix.set_flags (zlink::msg_t::more);
    TEST_ASSERT_TRUE (writer->write (&prefix));
    TEST_ASSERT_EQUAL_INT (0, prefix.init ());
    TEST_ASSERT_FALSE (write_whole (writer, record, 'x'));
    TEST_ASSERT_EQUAL_UINT64 (0, writer->get_msgs_written ());

    zlink::msg_t final_part;
    TEST_ASSERT_EQUAL_INT (0, final_part.init_size (4));
    memset (final_part.data (), 'q', 4);
    TEST_ASSERT_TRUE (writer->write_and_flush (&final_part));
    TEST_ASSERT_EQUAL_INT (0, final_part.init ());
    TEST_ASSERT_TRUE (write_whole (writer, record, 'r'));
    read_record (pair.reader (), record_shape_t{4, 4}, 'p');
    read_record (pair.reader (), record, 'r');

    TEST_ASSERT_EQUAL_INT (zlink::pipe_message_admission_ready,
                           writer->admit_owner_message_start ());
    TEST_ASSERT_FALSE (write_whole (writer, record, 'x'));
    TEST_ASSERT_TRUE (writer->rollback_incomplete ());
    TEST_ASSERT_TRUE (write_whole (writer, record, 's'));
    read_record (pair.reader (), record, 's');
    TEST_ASSERT_FALSE (pair.reader ()->check_read ());
    pair.close ();
}

// Each complete record publishes the outbound ledger once and never publishes
// provisional bytes, whatever its part count. Writing its parts through the
// generic frame writer publishes provisional bytes once per part instead.
void test_complete_record_publishes_its_ledger_once ()
{
    const size_t part_counts[] = {2, 3, 16};
    record_pipe_pair_t pair (large_hwm);
    for (size_t i = 0; i != 3; ++i) {
        const record_shape_t shape (part_counts[i], 32);
        const uint64_t ledger = pair.writer ()->test_outbound_ledger_publish_count ();
        const uint64_t provisional = pair.writer ()->test_outbound_provisional_publish_count ();
        TEST_ASSERT_TRUE (write_whole (pair.writer (), shape, 'a'));
        TEST_ASSERT_EQUAL_UINT64 (ledger + 1,
                                  pair.writer ()->test_outbound_ledger_publish_count ());
        TEST_ASSERT_EQUAL_UINT64 (provisional,
                                  pair.writer ()->test_outbound_provisional_publish_count ());
        read_record (pair.reader (), shape, 'a');
    }
    pair.close ();
}

struct record_end_observation_t
{
    zlink::pipe_t *writer;
    zlink::pipe_t *reader;
    int ends;
    uint64_t publications;
    zlink::pipe_normalized_head_kind_t head;
};

// Runs between the last part of a record entering the queue and the flush that
// shows the record to the reader. Asserts nothing: a hook must return.
void observe_record_end (zlink::pipe_t *pipe_, bool more_, void *userdata_)
{
    record_end_observation_t *const seen = static_cast<record_end_observation_t *> (userdata_);
    if (pipe_ != seen->writer || more_)
        return;
    ++seen->ends;
    seen->publications = pipe_->test_outbound_ledger_publish_count ();
    seen->head = seen->reader->probe_normalized_head_kind ();
}

// The writer publishes a record's bytes before the reader can see the record.
// In the other order a reader could publish more bytes read than were written.
void test_complete_record_ledger_precedes_its_visibility ()
{
    const record_shape_t shape{64, 200, 32};
    record_pipe_pair_t pair (large_hwm);
    for (int round = 0; round != 3; ++round) {
        const uint64_t before = pair.writer ()->test_outbound_ledger_publish_count ();
        record_end_observation_t seen = {pair.writer (), pair.reader (), 0, 0,
                                         zlink::pipe_head_invalid};
        zlink::test_set_pipe_write_commit_hook (&observe_record_end, &seen);
        const bool written = write_whole (pair.writer (), shape, 'a');
        zlink::test_set_pipe_write_commit_hook (NULL, NULL);
        TEST_ASSERT_TRUE (written);
        TEST_ASSERT_EQUAL_INT (1, seen.ends);
        TEST_ASSERT_EQUAL_UINT64 (before + 1, seen.publications);
        TEST_ASSERT_EQUAL_INT (zlink::pipe_head_empty, seen.head);
        TEST_ASSERT_EQUAL_INT (zlink::pipe_head_data,
                               pair.reader ()->probe_normalized_head_kind ());
        read_record (pair.reader (), shape, 'a');
    }
    pair.close ();
}

void send_public_record (void *socket_, const zlink_routing_id_t *target_, size_t part_count_)
{
    std::vector<zlink_msg_t> parts (part_count_);
    for (size_t i = 0; i != part_count_; ++i)
        init_msg_str (&parts[i], "part");
    TEST_ASSERT_EQUAL_INT (
      ZLINK_SUBMIT_OK,
      target_ ? zlink_send_rid (socket_, target_, &parts[0], part_count_, ZLINK_SEND_FLAGS_NONE,
                                NULL, NULL)
              : zlink_send (socket_, &parts[0], part_count_, ZLINK_SEND_FLAGS_NONE, NULL, NULL));
}

// Every public sender of a complete record reaches the pipe with one ledger
// publication: PAIR, DEALER, and ROUTER, with one or several parts.
void test_public_sends_publish_one_ledger_update_per_record ()
{
    const int types[][2] = {{ZLINK_SOCKET_PAIR, ZLINK_SOCKET_PAIR},
                            {ZLINK_SOCKET_DEALER, ZLINK_SOCKET_ROUTER},
                            {ZLINK_SOCKET_ROUTER, ZLINK_SOCKET_DEALER}};
    for (size_t t = 0; t != 3; ++t) {
        const bool routed = types[t][0] == ZLINK_SOCKET_ROUTER;
        void *const sender = test_context_socket (types[t][0]);
        void *const receiver = test_context_socket (types[t][1]);
        configure_basic_socket (sender);
        configure_basic_socket (receiver);
        zlink_routing_id_t target;
        memset (&target, 0, sizeof (target));
        target.size = 1;
        target.data[0] = 'R';
        TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, zlink_set_routing_id (receiver, "R", 1));
        TEST_ASSERT_EQUAL_INT (ZLINK_BIND_OK,
                               zlink_bind (sender, "inproc://one_ledger_per_record"));
        TEST_ASSERT_EQUAL_INT (ZLINK_CONNECT_OK,
                               zlink_connect (receiver, "inproc://one_ledger_per_record"));
        // The first record completes the connection before counting starts.
        send_public_record (sender, routed ? &target : NULL, 1);

        std::vector<zlink::pipe_t *> pipes;
        snapshot_socket_attached_pipes (as_socket_handle (sender).socket, &pipes);
        TEST_ASSERT_EQUAL_UINT (1, pipes.size ());
        const size_t part_counts[] = {1, 2, 5};
        for (size_t i = 0; i != 3; ++i) {
            const uint64_t ledger = pipes[0]->test_outbound_ledger_publish_count ();
            const uint64_t provisional = pipes[0]->test_outbound_provisional_publish_count ();
            send_public_record (sender, routed ? &target : NULL, part_counts[i]);
            TEST_ASSERT_EQUAL_UINT64 (ledger + 1, pipes[0]->test_outbound_ledger_publish_count ());
            TEST_ASSERT_EQUAL_UINT64 (provisional,
                                      pipes[0]->test_outbound_provisional_publish_count ());
        }
        test_context_socket_close (receiver);
        test_context_socket_close (sender);
    }
}

// Records keep flowing while the peer reads: a sender that fills the pipe is
// parked by the generic path, returned credit wakes it, and it goes back to
// the complete-record write without losing or reordering a record.
void test_complete_record_sender_resumes_on_credit_from_a_reading_peer ()
{
    const uint32_t record_count = 3000;
    const uint64_t half_hwm = 1024;
    const int send_timeout_ms = 30000;
    void *const sender = test_context_socket (ZLINK_SOCKET_DEALER);
    void *const receiver = test_context_socket (ZLINK_SOCKET_DEALER);
    configure_basic_socket (sender);
    configure_basic_socket (receiver);
    TEST_ASSERT_EQUAL_INT (
      ZLINK_CONFIG_OK, zlink_set_option (sender, ZLINK_OPT_SNDHWM, &half_hwm, sizeof (half_hwm)));
    TEST_ASSERT_EQUAL_INT (
      ZLINK_CONFIG_OK, zlink_set_option (receiver, ZLINK_OPT_RCVHWM, &half_hwm, sizeof (half_hwm)));
    TEST_ASSERT_EQUAL_INT (
      ZLINK_CONFIG_OK,
      zlink_set_option (sender, ZLINK_OPT_SNDTIMEO, &send_timeout_ms, sizeof (send_timeout_ms)));
    TEST_ASSERT_EQUAL_INT (
      ZLINK_CONFIG_OK,
      zlink_set_option (receiver, ZLINK_OPT_RCVTIMEO, &send_timeout_ms, sizeof (send_timeout_ms)));
    TEST_ASSERT_EQUAL_INT (ZLINK_BIND_OK, zlink_bind (receiver, "inproc://record_credit"));
    TEST_ASSERT_EQUAL_INT (ZLINK_CONNECT_OK, zlink_connect (sender, "inproc://record_credit"));
    zlink::socket_base_t *const sender_core = as_socket_handle (sender).socket;
    std::vector<zlink::pipe_t *> pipes;
    snapshot_socket_attached_pipes (sender_core, &pipes);
    TEST_ASSERT_EQUAL_UINT (1, pipes.size ());

    std::atomic<int> send_failures (0);
    std::thread sender_thread ([&] {
        for (uint32_t i = 0; i != record_count; ++i) {
            zlink_msg_t parts[3];
            const size_t sizes[] = {sizeof (i), i % 97, sizeof (i)};
            for (size_t j = 0; j != 3; ++j)
                if (zlink_msg_init_size (&parts[j], sizes[j]) != ZLINK_CONFIG_OK)
                    abort ();
            memcpy (zlink_msg_data (&parts[0]), &i, sizeof (i));
            memset (zlink_msg_data (&parts[1]), 'm', sizes[1]);
            memcpy (zlink_msg_data (&parts[2]), &i, sizeof (i));
            if (zlink_send (sender, parts, 3, ZLINK_SEND_FLAGS_NONE, NULL, NULL)
                != ZLINK_SUBMIT_OK) {
                send_failures.fetch_add (1);
                return;
            }
        }
    });

    // The peer starts reading only after the sender is parked on credit.
    const bool parked = wait_until_condition (
      [&] {
          bool active = true;
          bool waiter = false;
          pipes[0]->test_flow_probe (&active, NULL, NULL, &waiter, NULL);
          return !active && waiter;
      },
      test_condition_timeout_ms);
    const uint64_t fast_while_parked = sender_core->test_complete_record_fast_count ();

    uint32_t received = 0;
    bool intact = true;
    while (received != record_count) {
        zlink_msg_t parts[4];
        size_t count = 0;
        if (zlink_recv (receiver, NULL, parts, 4, &count, ZLINK_RECV_FLAGS_NONE) != ZLINK_RECV_OK)
            break;
        uint32_t head = 0;
        uint32_t tail = 0;
        if (count == 3 && zlink_msg_size (&parts[0]) == sizeof (head)
            && zlink_msg_size (&parts[2]) == sizeof (tail)) {
            memcpy (&head, zlink_msg_data (&parts[0]), sizeof (head));
            memcpy (&tail, zlink_msg_data (&parts[2]), sizeof (tail));
            intact = intact && head == received && tail == received
                     && zlink_msg_size (&parts[1]) == received % 97;
        } else
            intact = false;
        zlink_multipart_close (parts, count);
        ++received;
    }
    sender_thread.join ();

    TEST_ASSERT_TRUE_MESSAGE (parked, "the sender never waited for credit");
    TEST_ASSERT_EQUAL_INT (0, send_failures.load ());
    TEST_ASSERT_EQUAL_UINT32 (record_count, received);
    TEST_ASSERT_TRUE (intact);
    TEST_ASSERT_TRUE (sender_core->test_complete_record_fast_count () > fast_while_parked);
    TEST_ASSERT_EQUAL_UINT64 (record_count, pipes[0]->get_msgs_written ());
    test_context_socket_close (sender);
    test_context_socket_close (receiver);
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
    RUN_TEST (
      test_s3_dealer_dontwait_multipart_mid_hwm_rollback_and_writable_token);
    RUN_TEST (
      test_s3_router_dontwait_multipart_no_route_mandatory_and_non_mandatory);
    RUN_TEST (
      test_s3_router_dontwait_multipart_mid_hwm_rollback_and_writable_token);
    RUN_TEST (test_4_6a_sndtimeo_read_takes_no_socket_turn);
    RUN_TEST (test_4_6a_sndtimeo_option_change_ordering);
    RUN_TEST (test_4_5_router_complete_record_two_and_three_parts);
    RUN_TEST (test_4_5_router_complete_record_hwm_refusal_and_no_route);
    RUN_TEST (test_4_5_router_complete_record_handover);
    RUN_TEST (test_dealer_complete_record_two_and_three_parts);
    RUN_TEST (test_dealer_complete_record_hwm_refusal_no_partial_record);
    RUN_TEST (
      test_dealer_complete_record_weight_zero_and_disconnect_fallback);
    RUN_TEST (test_dealer_multipart_empty_pipe_oversize_fallback);
    RUN_TEST (test_dealer_multipart_hwm_refusal_wakes_on_peer_read);
    RUN_TEST (test_dealer_multipart_maxmsgsize_refusal_preserves_errno);
    RUN_TEST (
      test_dealer_dontwait_request_multipart_hwm_bypass_and_ownership);
    RUN_TEST (test_complete_record_ledger_matches_per_part_write);
    RUN_TEST (test_complete_record_hwm_and_max_size_boundaries);
    RUN_TEST (test_complete_record_commits_when_hwm_shrinks_after_admission);
    RUN_TEST (test_complete_record_refused_while_a_record_is_unfinished);
    RUN_TEST (test_complete_record_publishes_its_ledger_once);
    RUN_TEST (test_complete_record_ledger_precedes_its_visibility);
    RUN_TEST (test_public_sends_publish_one_ledger_update_per_record);
    RUN_TEST (test_complete_record_sender_resumes_on_credit_from_a_reading_peer);
    return UNITY_END ();
}
