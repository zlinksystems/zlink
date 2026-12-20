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
    return UNITY_END ();
}
