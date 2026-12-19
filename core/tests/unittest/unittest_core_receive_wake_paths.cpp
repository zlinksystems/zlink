/* SPDX-License-Identifier: MPL-2.0 */

#include "testutil.hpp"
#include "testutil_unity.hpp"

#include "api/socket/socket_api_internal.hpp"
#include "core/command.hpp"
#include "core/mailbox.hpp"
#include "core/msg.hpp"
#include "core/signaler.hpp"
#include "sockets/common/blocking_receive_test_hook.hpp"
#include "sockets/common/socket_base.hpp"
#include "sockets/pair/pair.hpp"

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstring>
#include <future>
#include <mutex>
#include <string>
#include <thread>

SETUP_TEARDOWN_TESTCONTEXT

namespace zlink
{
class session_termination_test_access_t
{
  public:
    static socket_lifecycle_coordinator_t &lifecycle (socket_base_t *socket_)
    {
        return socket_->lifecycle_coordinator ();
    }
};
}

namespace
{
const int test_timeout_ms = 2000;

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

void send_single_str (void *socket_, const char *text_)
{
    zlink_msg_t part;
    init_msg_str (&part, text_);
    const zlink_submit_result_t rc =
      zlink_send (socket_, &part, 1, ZLINK_SEND_FLAGS_NONE, NULL, NULL);
    (void) zlink_msg_close (&part);
    TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_OK, rc);
}

void send_rid_single_str (void *router_, const zlink_routing_id_t *rid_,
                          const char *text_)
{
    zlink_msg_t part;
    init_msg_str (&part, text_);
    const zlink_submit_result_t rc =
      zlink_send_rid (router_, rid_, &part, 1, ZLINK_SEND_FLAGS_NONE, NULL, NULL);
    (void) zlink_msg_close (&part);
    TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_OK, rc);
}

void recv_single_expect (void *socket_, const char *expected_)
{
    zlink_msg_t parts[4];
    size_t count = 0;
    const zlink_recv_result_t rc =
      zlink_recv (socket_, NULL, parts, 4, &count, ZLINK_RECV_FLAGS_NONE);
    TEST_ASSERT_EQUAL_INT (ZLINK_RECV_OK, rc);
    TEST_ASSERT_EQUAL_UINT (1, count);
    const bool matched = msg_equals (&parts[0], expected_);
    zlink_multipart_close (parts, count);
    TEST_ASSERT_TRUE (matched);
}

//  A2: an inproc DEALER that has never admitted a REQUEST must receive DATA
//  without beginning a public-part delivery hold; after a REQUEST is admitted,
//  the sticky flag turns on and delivery holds run as before.
void test_inproc_dealer_receives_without_delivery_hold_before_request ()
{
    void *router = test_context_socket (ZLINK_SOCKET_ROUTER);
    void *dealer = test_context_socket (ZLINK_SOCKET_DEALER);
    configure_basic_socket (router);
    configure_basic_socket (dealer);

    const char *endpoint = "inproc://core-hold-a2-inproc-no-req";
    TEST_ASSERT_EQUAL_INT (ZLINK_BIND_OK, zlink_bind (router, endpoint));
    TEST_ASSERT_EQUAL_INT (ZLINK_CONNECT_OK, zlink_connect (dealer, endpoint));

    zlink::socket_base_t *const dealer_core = as_socket_handle (dealer).socket;
    TEST_ASSERT_NOT_NULL (dealer_core);
    TEST_ASSERT_FALSE (dealer_core->private_inbound_possible ());

    send_single_str (dealer, "hello");

    const zlink_routing_id_t *src = NULL;
    zlink_reply_token_t tok = 0;
    zlink_msg_t rparts[4];
    size_t rcount = 0;
    TEST_ASSERT_EQUAL_INT (
      ZLINK_RECV_OK,
      zlink_router_recv (router, &src, &tok, rparts, 4, &rcount,
                         ZLINK_RECV_FLAGS_NONE));
    TEST_ASSERT_EQUAL_UINT64 (0, tok);
    zlink_routing_id_t dealer_rid = *src;
    zlink_multipart_close (rparts, rcount);

    for (int i = 0; i < 4; ++i) {
        send_rid_single_str (router, &dealer_rid, "DATA-BEFORE-REQ");
        recv_single_expect (dealer, "DATA-BEFORE-REQ");
    }

    TEST_ASSERT_FALSE (dealer_core->private_inbound_possible ());
    TEST_ASSERT_EQUAL_UINT64 (
      0, dealer_core->test_public_part_delivery_hold_begin_count ());

    //  Now submit a REQUEST on the same inproc DEALER.
    zlink_msg_t req;
    init_msg_str (&req, "REQ-1");
    zlink_completion_id_t cid = 0;
    const zlink_submit_result_t req_rc =
      zlink_request (dealer, NULL, &req, 1, ZLINK_SEND_FLAGS_NONE, 2000, NULL,
                     &cid);
    (void) zlink_msg_close (&req);
    TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_OK, req_rc);
    TEST_ASSERT_TRUE (dealer_core->private_inbound_possible ());

    TEST_ASSERT_EQUAL_INT (
      ZLINK_RECV_OK,
      zlink_router_recv (router, &src, &tok, rparts, 4, &rcount,
                         ZLINK_RECV_FLAGS_NONE));
    TEST_ASSERT_TRUE (tok != 0);
    zlink_msg_t rep;
    init_msg_str (&rep, "REP-1");
    const zlink_submit_result_t rep_rc =
      zlink_reply (router, src, tok, &rep, 1);
    (void) zlink_msg_close (&rep);
    zlink_multipart_close (rparts, rcount);
    TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_OK, rep_rc);

    zlink_completion_t completion;
    memset (&completion, 0, sizeof (completion));
    completion.struct_size = sizeof (completion);
    TEST_ASSERT_EQUAL_INT (
      ZLINK_RECV_OK,
      zlink_completion_recv (dealer, &completion, ZLINK_RECV_FLAGS_NONE));
    TEST_ASSERT_EQUAL_INT (ZLINK_COMPLETION_REQUEST, completion.kind);
    TEST_ASSERT_EQUAL_UINT64 (cid, completion.completion_id);
    TEST_ASSERT_EQUAL_INT (ZLINK_REQUEST_OK, completion.request_result);
    TEST_ASSERT_EQUAL_UINT (1, completion.reply_part_count);
    TEST_ASSERT_TRUE (msg_equals (&completion.reply_parts[0], "REP-1"));
    zlink_completion_close (&completion);

    send_rid_single_str (router, &dealer_rid, "DATA-AFTER-REQ");
    recv_single_expect (dealer, "DATA-AFTER-REQ");
    TEST_ASSERT_GREATER_THAN_UINT64 (
      0, dealer_core->test_public_part_delivery_hold_begin_count ());

    test_context_socket_close (dealer);
    test_context_socket_close (router);
}

//  A2: a TCP (network session-pipe) DEALER marks private_inbound_possible on
//  pipe attach so network control frames and replies always keep delivery hold
//  and head reclassification enabled.
void test_tcp_dealer_marks_private_inbound_on_attach ()
{
    void *router = test_context_socket (ZLINK_SOCKET_ROUTER);
    void *dealer = test_context_socket (ZLINK_SOCKET_DEALER);
    configure_basic_socket (router);
    configure_basic_socket (dealer);

    char endpoint[MAX_SOCKET_STRING];
    test_bind (router, "tcp://127.0.0.1:*", endpoint, sizeof (endpoint));
    TEST_ASSERT_EQUAL_INT (ZLINK_CONNECT_OK, zlink_connect (dealer, endpoint));

    zlink::socket_base_t *const dealer_core = as_socket_handle (dealer).socket;
    TEST_ASSERT_NOT_NULL (dealer_core);

    send_single_str (dealer, "tcp-hello");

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

    send_rid_single_str (router, &dealer_rid, "tcp-data");
    recv_single_expect (dealer, "tcp-data");

    TEST_ASSERT_TRUE (dealer_core->private_inbound_possible ());
    TEST_ASSERT_GREATER_THAN_UINT64 (
      0, dealer_core->test_public_part_delivery_hold_begin_count ());

    test_context_socket_close (dealer);
    test_context_socket_close (router);
}

//  A2 ordered first-REQUEST test: after receiving DATA with hold off, the
//  first REQUEST enables reclassification before DATA -> REPLY -> DATA arrive
//  back-to-back in the same inproc FIFO. REPLY must never surface via
//  zlink_recv and must arrive via zlink_completion_recv.
void test_first_request_ordered_keeps_reply_off_public_data ()
{
    void *router = test_context_socket (ZLINK_SOCKET_ROUTER);
    void *dealer = test_context_socket (ZLINK_SOCKET_DEALER);
    configure_basic_socket (router);
    configure_basic_socket (dealer);

    const char *endpoint = "inproc://core-hold-a2-ordered-first-req";
    TEST_ASSERT_EQUAL_INT (ZLINK_BIND_OK, zlink_bind (router, endpoint));
    TEST_ASSERT_EQUAL_INT (ZLINK_CONNECT_OK, zlink_connect (dealer, endpoint));

    zlink::socket_base_t *const dealer_core = as_socket_handle (dealer).socket;
    TEST_ASSERT_NOT_NULL (dealer_core);

    send_single_str (dealer, "hello");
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

    send_rid_single_str (router, &dealer_rid, "DATA-0");
    recv_single_expect (dealer, "DATA-0");
    TEST_ASSERT_FALSE (dealer_core->private_inbound_possible ());

    zlink_msg_t req;
    init_msg_str (&req, "REQ-FIRST");
    zlink_completion_id_t cid = 0;
    const zlink_submit_result_t req_rc =
      zlink_request (dealer, NULL, &req, 1, ZLINK_SEND_FLAGS_NONE, 2000, NULL,
                     &cid);
    (void) zlink_msg_close (&req);
    TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_OK, req_rc);

    TEST_ASSERT_EQUAL_INT (
      ZLINK_RECV_OK,
      zlink_router_recv (router, &src, &tok, rparts, 4, &rcount,
                         ZLINK_RECV_FLAGS_NONE));
    TEST_ASSERT_TRUE (tok != 0);
    zlink_multipart_close (rparts, rcount);

    //  Queue DATA-1, then REPLY-1, then DATA-2 into the same inproc FIFO before
    //  DEALER consumes DATA-1 so the head behind DATA-1 is a REPLY.
    send_rid_single_str (router, &dealer_rid, "DATA-1");
    zlink_msg_t rep;
    init_msg_str (&rep, "REPLY-1");
    const zlink_submit_result_t rep_rc =
      zlink_reply (router, &dealer_rid, tok, &rep, 1);
    (void) zlink_msg_close (&rep);
    TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_OK, rep_rc);
    send_rid_single_str (router, &dealer_rid, "DATA-2");

    recv_single_expect (dealer, "DATA-1");

    zlink_completion_t completion;
    memset (&completion, 0, sizeof (completion));
    completion.struct_size = sizeof (completion);
    TEST_ASSERT_EQUAL_INT (
      ZLINK_RECV_OK,
      zlink_completion_recv (dealer, &completion, ZLINK_RECV_FLAGS_NONE));
    TEST_ASSERT_EQUAL_INT (ZLINK_COMPLETION_REQUEST, completion.kind);
    TEST_ASSERT_EQUAL_UINT64 (cid, completion.completion_id);
    TEST_ASSERT_EQUAL_INT (ZLINK_REQUEST_OK, completion.request_result);
    TEST_ASSERT_EQUAL_UINT (1, completion.reply_part_count);
    TEST_ASSERT_TRUE (msg_equals (&completion.reply_parts[0], "REPLY-1"));
    zlink_completion_close (&completion);

    recv_single_expect (dealer, "DATA-2");

    test_context_socket_close (dealer);
    test_context_socket_close (router);
}

//  PF: single-part blocking PAIR send takes the selected-pipe fast path, and
//  when HWM is full it leaves the message untouched, falls back to the
//  blocking wait path, and wakes on LWM reads (or times out if unread).
void test_pair_hwm_fast_path_falls_back_to_blocking_wakeup ()
{
    const size_t msg_size = 64;
    const uint64_t pipe_hwm =
      100u * (msg_size + static_cast<uint64_t> (sizeof (zlink_msg_t)));
    const uint64_t socket_hwm = pipe_hwm / 2;
    const int lwm_messages = 50;

    void *receiver = test_context_socket (ZLINK_SOCKET_PAIR);
    void *sender = test_context_socket (ZLINK_SOCKET_PAIR);
    configure_basic_socket (receiver);
    configure_basic_socket (sender);
    TEST_ASSERT_EQUAL_INT (
      ZLINK_CONFIG_OK,
      zlink_set_option (receiver, ZLINK_OPT_SNDHWM, &socket_hwm,
                        sizeof (socket_hwm)));
    TEST_ASSERT_EQUAL_INT (
      ZLINK_CONFIG_OK,
      zlink_set_option (receiver, ZLINK_OPT_RCVHWM, &socket_hwm,
                        sizeof (socket_hwm)));
    TEST_ASSERT_EQUAL_INT (
      ZLINK_CONFIG_OK,
      zlink_set_option (sender, ZLINK_OPT_SNDHWM, &socket_hwm,
                        sizeof (socket_hwm)));
    TEST_ASSERT_EQUAL_INT (
      ZLINK_CONFIG_OK,
      zlink_set_option (sender, ZLINK_OPT_RCVHWM, &socket_hwm,
                        sizeof (socket_hwm)));

    const char *endpoint = "inproc://core-hold-pf-hwm-wakeup";
    TEST_ASSERT_EQUAL_INT (ZLINK_BIND_OK, zlink_bind (receiver, endpoint));
    TEST_ASSERT_EQUAL_INT (ZLINK_CONNECT_OK, zlink_connect (sender, endpoint));

    zlink::pair_t *const sender_pair =
      static_cast<zlink::pair_t *> (as_socket_handle (sender).socket);
    TEST_ASSERT_NOT_NULL (sender_pair);

    //  Verify single-part blocking send uses the PF selected-pipe fast path.
    send_single_str (sender, "pf-probe");
    TEST_ASSERT_EQUAL_UINT64 (1, sender_pair->test_selected_pipe_send_count ());
    recv_single_expect (receiver, "pf-probe");

    //  Fill pipe to HWM with DONTWAIT.
    char fill_buf[msg_size];
    memset (fill_buf, 'a', sizeof (fill_buf));
    int filled = 0;
    for (;;) {
        zlink_msg_t m;
        TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK,
                               zlink_msg_init_size (&m, msg_size));
        memcpy (zlink_msg_data (&m), fill_buf, msg_size);
        const zlink_submit_result_t rc =
          zlink_send (sender, &m, 1, ZLINK_SEND_FLAGS_DONTWAIT, NULL, NULL);
        (void) zlink_msg_close (&m);
        if (rc == ZLINK_SUBMIT_OK) {
            ++filled;
            continue;
        }
        TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_BACKPRESSURED, rc);
        break;
    }
    TEST_ASSERT_GREATER_THAN_INT (0, filled);

    //  Blocking 1-part send tries PF fast path, hits HWM, and parks on wait.
    char marker_buf[msg_size];
    memset (marker_buf, 'Z', sizeof (marker_buf));
    memcpy (marker_buf, "pf-fallback", 11);

    const uint64_t fast_before = sender_pair->test_selected_pipe_send_count ();
    std::future<zlink_submit_result_t> send_future =
      std::async (std::launch::async, [&] {
          zlink_msg_t m;
          if (zlink_msg_init_size (&m, msg_size) != ZLINK_CONFIG_OK)
              return ZLINK_SUBMIT_INTERNAL_ERROR;
          memcpy (zlink_msg_data (&m), marker_buf, msg_size);
          const zlink_submit_result_t rc =
            zlink_send (sender, &m, 1, ZLINK_SEND_FLAGS_NONE, NULL, NULL);
          (void) zlink_msg_close (&m);
          return rc;
      });

    const std::future_status while_full =
      send_future.wait_for (std::chrono::milliseconds (80));
    TEST_ASSERT_EQUAL_INT (static_cast<int> (std::future_status::timeout),
                           static_cast<int> (while_full));

    //  Drain until the blocked sender wakes (record credit opens room on read).
    int drained_before_wake = 0;
    std::future_status after_reads = std::future_status::timeout;
    while (drained_before_wake < filled
           && after_reads != std::future_status::ready) {
        zlink_msg_t p[2];
        size_t n = 0;
        TEST_ASSERT_EQUAL_INT (
          ZLINK_RECV_OK,
          zlink_recv (receiver, NULL, p, 2, &n, ZLINK_RECV_FLAGS_NONE));
        TEST_ASSERT_EQUAL_UINT (1, n);
        TEST_ASSERT_EQUAL_UINT (msg_size, zlink_msg_size (&p[0]));
        zlink_multipart_close (p, n);
        ++drained_before_wake;
        if (drained_before_wake == 1 || drained_before_wake == lwm_messages)
            after_reads =
              send_future.wait_for (std::chrono::milliseconds (200));
    }
    if (after_reads != std::future_status::ready)
        after_reads = send_future.wait_for (std::chrono::milliseconds (1500));
    TEST_ASSERT_EQUAL_INT (static_cast<int> (std::future_status::ready),
                           static_cast<int> (after_reads));
    TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_OK, send_future.get ());
    TEST_ASSERT_GREATER_THAN_UINT64 (
      fast_before, sender_pair->test_selected_pipe_send_count ());

    //  Drain remaining messages and verify the fallback message arrived intact.
    bool saw_marker = false;
    const int remaining = filled - drained_before_wake + 1;
    for (int i = 0; i < remaining; ++i) {
        zlink_msg_t p[2];
        size_t n = 0;
        TEST_ASSERT_EQUAL_INT (
          ZLINK_RECV_OK,
          zlink_recv (receiver, NULL, p, 2, &n, ZLINK_RECV_FLAGS_NONE));
        TEST_ASSERT_EQUAL_UINT (1, n);
        if (zlink_msg_size (&p[0]) == msg_size
            && memcmp (zlink_msg_data (&p[0]), marker_buf, msg_size) == 0)
            saw_marker = true;
        zlink_multipart_close (p, n);
    }
    TEST_ASSERT_TRUE (saw_marker);

    //  Timeout path: refill to HWM and confirm blocking send times out cleanly.
    for (;;) {
        zlink_msg_t m;
        TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK,
                               zlink_msg_init_size (&m, msg_size));
        memcpy (zlink_msg_data (&m), fill_buf, msg_size);
        const zlink_submit_result_t rc =
          zlink_send (sender, &m, 1, ZLINK_SEND_FLAGS_DONTWAIT, NULL, NULL);
        (void) zlink_msg_close (&m);
        if (rc != ZLINK_SUBMIT_OK)
            break;
    }
    const int short_timeout = 250;
    TEST_ASSERT_EQUAL_INT (
      ZLINK_CONFIG_OK,
      zlink_set_option (sender, ZLINK_OPT_SNDTIMEO, &short_timeout,
                        sizeof (short_timeout)));
    const std::chrono::steady_clock::time_point t0 =
      std::chrono::steady_clock::now ();
    zlink_msg_t tm;
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, zlink_msg_init_size (&tm, msg_size));
    memcpy (zlink_msg_data (&tm), fill_buf, msg_size);
    const zlink_submit_result_t trc =
      zlink_send (sender, &tm, 1, ZLINK_SEND_FLAGS_NONE, NULL, NULL);
    (void) zlink_msg_close (&tm);
    const auto elapsed_ms =
      std::chrono::duration_cast<std::chrono::milliseconds> (
        std::chrono::steady_clock::now () - t0)
        .count ();
    TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_BACKPRESSURED, trc);
    TEST_ASSERT_TRUE (elapsed_ms >= 150);

    test_context_socket_close (sender);
    test_context_socket_close (receiver);
}

//  PF: multipart PAIR sends bypass the single-message selected-pipe fast path,
//  and xsend_selected_pipe itself delegates msg_t::more frames to xsend.
void test_pair_multipart_bypasses_selected_pipe_fast_path ()
{
    void *receiver = test_context_socket (ZLINK_SOCKET_PAIR);
    void *sender = test_context_socket (ZLINK_SOCKET_PAIR);
    configure_basic_socket (receiver);
    configure_basic_socket (sender);

    const char *endpoint = "inproc://core-hold-pf-multipart";
    TEST_ASSERT_EQUAL_INT (ZLINK_BIND_OK, zlink_bind (receiver, endpoint));
    TEST_ASSERT_EQUAL_INT (ZLINK_CONNECT_OK, zlink_connect (sender, endpoint));

    zlink::pair_t *const sender_pair =
      static_cast<zlink::pair_t *> (as_socket_handle (sender).socket);
    TEST_ASSERT_NOT_NULL (sender_pair);

    //  Send 2-part and 3-part records via blocking zlink_send.
    {
        zlink_msg_t parts[2];
        init_msg_str (&parts[0], "mp2-a");
        init_msg_str (&parts[1], "mp2-b");
        const zlink_submit_result_t rc =
          zlink_send (sender, parts, 2, ZLINK_SEND_FLAGS_NONE, NULL, NULL);
        zlink_multipart_close (parts, 2);
        TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_OK, rc);
    }
    {
        zlink_msg_t parts[3];
        init_msg_str (&parts[0], "mp3-a");
        init_msg_str (&parts[1], "mp3-b");
        init_msg_str (&parts[2], "mp3-c");
        const zlink_submit_result_t rc =
          zlink_send (sender, parts, 3, ZLINK_SEND_FLAGS_NONE, NULL, NULL);
        zlink_multipart_close (parts, 3);
        TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_OK, rc);
    }
    TEST_ASSERT_EQUAL_UINT64 (0, sender_pair->test_selected_pipe_send_count ());

    //  Verify received multipart payloads.
    {
        zlink_msg_t out[4];
        size_t n = 0;
        TEST_ASSERT_EQUAL_INT (
          ZLINK_RECV_OK,
          zlink_recv (receiver, NULL, out, 4, &n, ZLINK_RECV_FLAGS_NONE));
        TEST_ASSERT_EQUAL_UINT (2, n);
        TEST_ASSERT_TRUE (msg_equals (&out[0], "mp2-a"));
        TEST_ASSERT_TRUE (msg_equals (&out[1], "mp2-b"));
        zlink_multipart_close (out, n);
    }
    {
        zlink_msg_t out[4];
        size_t n = 0;
        TEST_ASSERT_EQUAL_INT (
          ZLINK_RECV_OK,
          zlink_recv (receiver, NULL, out, 4, &n, ZLINK_RECV_FLAGS_NONE));
        TEST_ASSERT_EQUAL_UINT (3, n);
        TEST_ASSERT_TRUE (msg_equals (&out[0], "mp3-a"));
        TEST_ASSERT_TRUE (msg_equals (&out[1], "mp3-b"));
        TEST_ASSERT_TRUE (msg_equals (&out[2], "mp3-c"));
        zlink_multipart_close (out, n);
    }

    //  Direct check: xsend_selected_pipe with msg_t::more delegates to xsend
    //  rather than the single-message fast write.
    {
        zlink::socket_public_send_scope_t scope (
          zlink::session_termination_test_access_t::lifecycle (sender_pair), true,
          zlink::socket_send_admission_complete);
        TEST_ASSERT_TRUE (scope.acquired ());
        zlink::pipe_t *selected = NULL;
        TEST_ASSERT_EQUAL_INT (
          0, sender_pair->xselect_routed_submit_pipe (&selected, false));
        TEST_ASSERT_NOT_NULL (selected);

        zlink::msg_t first;
        TEST_ASSERT_EQUAL_INT (0, first.init_size (4));
        memcpy (first.data (), "more", 4);
        first.set_flags (zlink::msg_t::more);
        TEST_ASSERT_EQUAL_INT (
          0, sender_pair->xsend_selected_pipe (
               selected, &first, 0, false, NULL, NULL, NULL,
               zlink::pipe_write_incremental));
        TEST_ASSERT_EQUAL_INT (0, first.close ());
        TEST_ASSERT_EQUAL_UINT64 (
          0, sender_pair->test_selected_pipe_send_count ());

        zlink::msg_t last;
        TEST_ASSERT_EQUAL_INT (0, last.init_size (4));
        memcpy (last.data (), "tail", 4);
        TEST_ASSERT_EQUAL_INT (
          0, sender_pair->xsend (&last, NULL, zlink::pipe_write_incremental));
        TEST_ASSERT_EQUAL_INT (0, last.close ());
    }
    {
        zlink_msg_t out[4];
        size_t n = 0;
        TEST_ASSERT_EQUAL_INT (
          ZLINK_RECV_OK,
          zlink_recv (receiver, NULL, out, 4, &n, ZLINK_RECV_FLAGS_NONE));
        TEST_ASSERT_EQUAL_UINT (2, n);
        TEST_ASSERT_TRUE (msg_equals (&out[0], "more"));
        TEST_ASSERT_TRUE (msg_equals (&out[1], "tail"));
        zlink_multipart_close (out, n);
    }

    //  A single-part blocking send takes the fast path.
    send_single_str (sender, "single-ok");
    TEST_ASSERT_EQUAL_UINT64 (1, sender_pair->test_selected_pipe_send_count ());
    recv_single_expect (receiver, "single-ok");

    test_context_socket_close (sender);
    test_context_socket_close (receiver);
}

//  B5: begin/end_command_wait_observation do not acquire mailbox _sync, and a
//  send() after begin_command_wait_observation moves the epoch so
//  wait_for_command_signal does not park.
void test_b5_command_wait_observation_skips_mutex_and_observes_send ()
{
    zlink::mailbox_t mailbox;
    TEST_ASSERT_TRUE (mailbox.valid ());

    mailbox.test_lock_sync ();
    std::future<uint64_t> observe_future =
      std::async (std::launch::async, [&] {
          const uint64_t epoch = mailbox.begin_command_wait_observation ();
          mailbox.end_command_wait_observation ();
          return epoch;
      });
    const std::future_status status =
      observe_future.wait_for (std::chrono::milliseconds (500));
    mailbox.test_unlock_sync ();
    if (status != std::future_status::ready)
        observe_future.wait ();
    TEST_ASSERT_EQUAL_INT (static_cast<int> (std::future_status::ready),
                           static_cast<int> (status));
    (void) observe_future.get ();

    //  Ordered race check: observer registers before send(); wait returns
    //  immediately because the epoch advanced.
    const uint64_t observed_epoch = mailbox.begin_command_wait_observation ();
    zlink::command_t cmd;
    memset (&cmd, 0, sizeof (cmd));
    cmd.destination = NULL;
    cmd.type = zlink::command_t::stop;
    mailbox.send (cmd);

    const std::chrono::steady_clock::time_point t0 =
      std::chrono::steady_clock::now ();
    const int wait_rc =
      mailbox.wait_for_command_signal (500, &observed_epoch);
    const auto elapsed_ms =
      std::chrono::duration_cast<std::chrono::milliseconds> (
        std::chrono::steady_clock::now () - t0)
        .count ();
    mailbox.end_command_wait_observation ();

    TEST_ASSERT_EQUAL_INT (0, wait_rc);
    TEST_ASSERT_TRUE (elapsed_ms < 250);

    zlink::command_t drained;
    memset (&drained, 0, sizeof (drained));
    TEST_ASSERT_EQUAL_INT (0, mailbox.recv (&drained, 0));
    TEST_ASSERT_EQUAL_INT (static_cast<int> (zlink::command_t::stop),
                           static_cast<int> (drained.type));
}

//  B6: signal_pollers skips _sync when no poller is registered, notifies
//  registered secondary signalers even without _primary_signaler_required, and
//  never drops a wake when pollers register concurrently with command arrival.
void test_b6_poller_registration_and_signal_pollers_fast_path ()
{
    {
        zlink::mailbox_t mailbox;
        TEST_ASSERT_TRUE (mailbox.valid ());

        //  No signaler and no primary poller: signal_pollers skips _sync.
        mailbox.test_lock_sync ();
        std::future<void> empty_future = std::async (
          std::launch::async, [&] { mailbox.signal_pollers (false); });
        const std::future_status empty_status =
          empty_future.wait_for (std::chrono::milliseconds (500));
        mailbox.test_unlock_sync ();
        if (empty_status != std::future_status::ready)
            empty_future.wait ();
        TEST_ASSERT_EQUAL_INT (static_cast<int> (std::future_status::ready),
                               static_cast<int> (empty_status));

        //  Ordered secondary-signaler check with _primary_signaler_required
        //  still false: _signaler_count must be > 0 so signal_pollers wakes it.
        zlink::signaler_t sig;
        TEST_ASSERT_TRUE (sig.valid ());
        TEST_ASSERT_EQUAL_INT (0, mailbox.add_signaler (&sig));
        mailbox.signal_pollers (false);
        TEST_ASSERT_EQUAL_INT (0, sig.wait (200));
        TEST_ASSERT_EQUAL_INT (0, sig.recv_failable ());
        mailbox.remove_signaler (&sig);

        //  After removal, _signaler_count returns to 0 and skips _sync again.
        mailbox.test_lock_sync ();
        std::future<void> after_remove = std::async (
          std::launch::async, [&] { mailbox.signal_pollers (false); });
        const std::future_status after_status =
          after_remove.wait_for (std::chrono::milliseconds (500));
        mailbox.test_unlock_sync ();
        if (after_status != std::future_status::ready)
            after_remove.wait ();
        TEST_ASSERT_EQUAL_INT (static_cast<int> (std::future_status::ready),
                               static_cast<int> (after_status));
    }

    //  Concurrent poller registration (primary + secondary poller) while a
    //  sender delivers a message and activates the pipe.
    void *receiver = test_context_socket (ZLINK_SOCKET_PAIR);
    void *sender = test_context_socket (ZLINK_SOCKET_PAIR);
    configure_basic_socket (receiver);
    configure_basic_socket (sender);

    const char *endpoint = "inproc://core-hold-b6-poller-race";
    TEST_ASSERT_EQUAL_INT (ZLINK_BIND_OK, zlink_bind (receiver, endpoint));
    TEST_ASSERT_EQUAL_INT (ZLINK_CONNECT_OK, zlink_connect (sender, endpoint));

    for (int iter = 0; iter < 50; ++iter) {
        void *p1 = zlink_poller_new ();
        void *p2 = zlink_poller_new ();
        TEST_ASSERT_NOT_NULL (p1);
        TEST_ASSERT_NOT_NULL (p2);

        std::atomic<bool> go (false);
        std::thread tx ([&] {
            while (!go.load (std::memory_order_acquire))
                std::this_thread::yield ();
            send_single_str (sender, "b6-wake");
        });

        TEST_ASSERT_EQUAL_INT (
          ZLINK_CONFIG_OK,
          zlink_poller_add (p1, receiver, NULL, ZLINK_POLLIN));
        go.store (true, std::memory_order_release);
        TEST_ASSERT_EQUAL_INT (
          ZLINK_CONFIG_OK,
          zlink_poller_add (p2, receiver, NULL, ZLINK_POLLIN));

        zlink_poller_event_t ev1;
        zlink_poller_event_t ev2;
        memset (&ev1, 0, sizeof (ev1));
        memset (&ev2, 0, sizeof (ev2));
        zlink_config_result_t err1 = ZLINK_CONFIG_OK;
        zlink_config_result_t err2 = ZLINK_CONFIG_OK;
        const int n1 = zlink_poller_wait (p1, &ev1, 1, 2000, &err1);
        const int n2 = zlink_poller_wait (p2, &ev2, 1, 2000, &err2);

        tx.join ();
        TEST_ASSERT_EQUAL_INT (1, n1);
        TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, err1);
        TEST_ASSERT_BITS_HIGH (ZLINK_POLLIN, ev1.events);
        TEST_ASSERT_EQUAL_INT (1, n2);
        TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, err2);
        TEST_ASSERT_BITS_HIGH (ZLINK_POLLIN, ev2.events);

        recv_single_expect (receiver, "b6-wake");
        TEST_ASSERT_EQUAL_INT (ZLINK_CLOSE_OK, zlink_poller_destroy (&p2));
        TEST_ASSERT_EQUAL_INT (ZLINK_CLOSE_OK, zlink_poller_destroy (&p1));
    }

    test_context_socket_close (sender);
    test_context_socket_close (receiver);
}

struct b1_hook_state_t
{
    void *sender;
    zlink::mailbox_t *receiver_mailbox;
    std::atomic<bool> trigger_send;
    std::atomic<bool> fired;
    std::atomic<bool> done;
};

void on_b1_before_mailbox_wait (zlink::blocking_receive_test_phase_t phase_,
                                void *userdata_)
{
    if (phase_ != zlink::blocking_receive_test_phase_t::before_mailbox_wait)
        return;
    b1_hook_state_t *const state = static_cast<b1_hook_state_t *> (userdata_);
    bool expected = false;
    if (!state->fired.compare_exchange_strong (expected, true,
                                               std::memory_order_acq_rel))
        return;
    state->trigger_send.store (true, std::memory_order_release);
    const std::chrono::steady_clock::time_point deadline =
      std::chrono::steady_clock::now () + std::chrono::milliseconds (1000);
    while (!state->receiver_mailbox->has_command_pending_hint ()
           && std::chrono::steady_clock::now () < deadline) {
        std::this_thread::yield ();
    }
}

//  B1: when a command arrives right before parking in process_commands, the
//  bounded pause re-check observes mailbox_t::has_command_pending_hint() and
//  skips wait_for_command_signal completely.
void test_b1_pause_recheck_catches_pending_hint_before_park ()
{
    void *receiver = test_context_socket (ZLINK_SOCKET_PAIR);
    void *sender = test_context_socket (ZLINK_SOCKET_PAIR);
    configure_basic_socket (receiver);
    configure_basic_socket (sender);

    const char *endpoint = "inproc://core-hold-b1-pause-hint";
    TEST_ASSERT_EQUAL_INT (ZLINK_BIND_OK, zlink_bind (receiver, endpoint));
    TEST_ASSERT_EQUAL_INT (ZLINK_CONNECT_OK, zlink_connect (sender, endpoint));

    //  Prime the inproc pipe so the reader sleeps on empty pipe next.
    send_single_str (sender, "b1-prime");
    recv_single_expect (receiver, "b1-prime");

    zlink::socket_base_t *const receiver_core =
      as_socket_handle (receiver).socket;
    TEST_ASSERT_NOT_NULL (receiver_core);
    zlink::mailbox_t *const receiver_mailbox =
      static_cast<zlink::mailbox_t *> (receiver_core->get_mailbox ());
    TEST_ASSERT_NOT_NULL (receiver_mailbox);

    b1_hook_state_t state;
    state.sender = sender;
    state.receiver_mailbox = receiver_mailbox;
    state.trigger_send.store (false, std::memory_order_relaxed);
    state.fired.store (false, std::memory_order_relaxed);
    state.done.store (false, std::memory_order_relaxed);

    std::thread sender_thread ([&] {
        while (!state.trigger_send.load (std::memory_order_acquire)
               && !state.done.load (std::memory_order_acquire))
            std::this_thread::yield ();
        if (state.trigger_send.load (std::memory_order_acquire))
            send_single_str (state.sender, "b1-arrived-before-park");
    });

    const uint64_t waits_before =
      receiver_mailbox->test_wait_for_command_signal_count ();
    zlink::test_set_blocking_receive_hook (&on_b1_before_mailbox_wait, &state);
    recv_single_expect (receiver, "b1-arrived-before-park");
    zlink::test_set_blocking_receive_hook (NULL, NULL);

    state.done.store (true, std::memory_order_release);
    sender_thread.join ();

    TEST_ASSERT_TRUE (state.fired.load (std::memory_order_acquire));
    TEST_ASSERT_EQUAL_UINT64 (
      waits_before, receiver_mailbox->test_wait_for_command_signal_count ());

    test_context_socket_close (sender);
    test_context_socket_close (receiver);
}
} // namespace

int main ()
{
    setup_test_environment ();

    UNITY_BEGIN ();
    RUN_TEST (test_inproc_dealer_receives_without_delivery_hold_before_request);
    RUN_TEST (test_tcp_dealer_marks_private_inbound_on_attach);
    RUN_TEST (test_first_request_ordered_keeps_reply_off_public_data);
    RUN_TEST (test_pair_hwm_fast_path_falls_back_to_blocking_wakeup);
    RUN_TEST (test_pair_multipart_bypasses_selected_pipe_fast_path);
    RUN_TEST (test_b5_command_wait_observation_skips_mutex_and_observes_send);
    RUN_TEST (test_b6_poller_registration_and_signal_pollers_fast_path);
    RUN_TEST (test_b1_pause_recheck_catches_pending_hint_before_park);
    return UNITY_END ();
}
