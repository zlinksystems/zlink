/* SPDX-License-Identifier: MPL-2.0 */

#include "testutil.hpp"
#include "testutil_unity.hpp"

#include <chrono>
#include <cstdio>
#include <cstring>
#include <string>
#include <vector>

namespace
{
std::vector<void *> g_pollers;
std::vector<void *> g_monitors;
std::vector<void *> g_sockets;
std::vector<void *> g_contexts;

void *track_ctx (void *ctx_)
{
    TEST_ASSERT_NOT_NULL (ctx_);
    g_contexts.push_back (ctx_);
    return ctx_;
}

void *track_socket (void *sock_)
{
    TEST_ASSERT_NOT_NULL (sock_);
    g_sockets.push_back (sock_);
    return sock_;
}

void *track_monitor (void *mon_)
{
    TEST_ASSERT_NOT_NULL (mon_);
    g_monitors.push_back (mon_);
    return mon_;
}

void cleanup_tracked ()
{
    for (size_t i = 0; i < g_pollers.size (); ++i) {
        if (g_pollers[i])
            (void) zlink_poller_destroy (&g_pollers[i]);
    }
    g_pollers.clear ();
    for (size_t i = 0; i < g_monitors.size (); ++i) {
        if (g_monitors[i])
            (void) zlink_monitor_close (&g_monitors[i]);
    }
    g_monitors.clear ();
    for (size_t i = 0; i < g_sockets.size (); ++i) {
        if (g_sockets[i])
            (void) zlink_close (g_sockets[i]);
    }
    g_sockets.clear ();
    for (size_t i = 0; i < g_contexts.size (); ++i) {
        if (g_contexts[i])
            (void) zlink_ctx_term (g_contexts[i]);
    }
    g_contexts.clear ();
}
}

void setUp ()
{
}

void tearDown ()
{
    cleanup_tracked ();
    fflush (stdout);
}

namespace
{
typedef std::chrono::steady_clock clock_type;

const uint64_t kib = 1024ull;
const int long_debounce_ms = 60000;
const uint64_t exact_frame_bytes = 4ull * kib;
const size_t exact_payload_bytes = static_cast<size_t> (exact_frame_bytes - sizeof (zlink_msg_t));

void configure_auto_hwm_ctx (void *ctx_, uint64_t core_budget_bytes_)
{
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, zlink_ctx_set (ctx_, ZLINK_CTX_OPT_AUTO_HWM_ENABLE, 1));
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, zlink_ctx_set (ctx_, ZLINK_CTX_OPT_AUTO_HWM_PROFILE,
                                                           ZLINK_AUTO_HWM_PROFILE_BALANCED));
    TEST_ASSERT_EQUAL_INT (
      ZLINK_CONFIG_OK,
      zlink_ctx_set (ctx_, ZLINK_CTX_OPT_AUTO_HWM_RECALC_DEBOUNCE_MS, long_debounce_ms));
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK,
                           zlink_ctx_set_data (ctx_, ZLINK_CTX_OPT_AUTO_HWM_CORE_BUDGET_BYTES,
                                               &core_budget_bytes_, sizeof (core_budget_bytes_)));
}

void configure_small_tcp_buffers (void *socket_)
{
    const int zero = 0;
    const int buf_bytes = 64 * 1024;
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK,
                           zlink_set_option (socket_, ZLINK_OPT_LINGER, &zero, sizeof (zero)));
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, zlink_set_option (socket_, ZLINK_OPT_SNDBUF, &buf_bytes,
                                                              sizeof (buf_bytes)));
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, zlink_set_option (socket_, ZLINK_OPT_RCVBUF, &buf_bytes,
                                                              sizeof (buf_bytes)));
}

void *open_monitor (void *socket_, zlink_socket_monitor_event_mask_t events_)
{
    zlink_socket_monitor_open_options_t opts = {};
    opts.events = events_;
    return track_monitor (zlink_socket_monitor_open (socket_, &opts));
}

void *open_ready_monitor (void *socket_)
{
    return open_monitor (socket_, ZLINK_SOCKET_MONITOR_EVENT_CONNECTION_READY);
}

void wait_monitor_event (void *monitor_, uint64_t expected_event_, const char *label_)
{
    const clock_type::time_point deadline = clock_type::now () + std::chrono::seconds (5);
    while (clock_type::now () < deadline) {
        zlink_pollitem_t item = {monitor_, 0, ZLINK_POLLIN, 0};
        zlink_config_result_t err = ZLINK_CONFIG_INTERNAL_ERROR;
        const int rc = zlink_poll (&item, 1, 50, &err);
        TEST_ASSERT_TRUE (rc >= 0);
        TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, err);
        zlink_monitor_event_t ev = {};
        if (zlink_socket_monitor_recv (monitor_, &ev, ZLINK_RECV_FLAGS_DONTWAIT) == ZLINK_RECV_OK
            && ev.event == expected_event_)
            return;
    }
    TEST_FAIL_MESSAGE (label_);
}

void wait_connection_ready (void *monitor_, const char *label_)
{
    wait_monitor_event (monitor_, ZLINK_SOCKET_MONITOR_EVENT_CONNECTION_READY, label_);
}

zlink_monitor_status_t read_monitor_status (void *monitor_)
{
    zlink_monitor_status_t status = {};
    status.abi_version = ZLINK_MONITOR_STATUS_ABI_VERSION;
    status.struct_size = sizeof (status);
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, zlink_monitor_status (monitor_, &status));
    return status;
}

void wait_receiver_plan (void *receiver_ctx_,
                         void *recv_monitor_,
                         uint64_t expected_directions_,
                         uint64_t expected_planned_rcvhwm_)
{
    const clock_type::time_point deadline = clock_type::now () + std::chrono::seconds (5);
    while (clock_type::now () < deadline) {
        const zlink_auto_hwm_budget_snapshot_t snap = read_auto_hwm_budget_snapshot (receiver_ctx_);
        const zlink_monitor_status_t status = read_monitor_status (recv_monitor_);
        if (snap.active_directional_queue_count == expected_directions_
            && status.auto_hwm_planned_rcvhwm_bytes == expected_planned_rcvhwm_)
            return;
        msleep (1);
    }
    const zlink_auto_hwm_budget_snapshot_t snap = read_auto_hwm_budget_snapshot (receiver_ctx_);
    const zlink_monitor_status_t status = read_monitor_status (recv_monitor_);
    char msg[256];
    snprintf (msg, sizeof (msg),
              "receiver plan did not settle: dirs=%llu (want %llu) "
              "planned_rcvhwm=%llu (want %llu)",
              static_cast<unsigned long long> (snap.active_directional_queue_count),
              static_cast<unsigned long long> (expected_directions_),
              static_cast<unsigned long long> (status.auto_hwm_planned_rcvhwm_bytes),
              static_cast<unsigned long long> (expected_planned_rcvhwm_));
    TEST_FAIL_MESSAGE (msg);
}

zlink_submit_result_t try_send_payload (void *sender_,
                                        size_t payload_bytes_,
                                        unsigned char fill_,
                                        zlink_completion_id_t *token_out_)
{
    zlink_msg_t part;
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, zlink_msg_init_size (&part, payload_bytes_));
    memset (zlink_msg_data (&part), fill_, payload_bytes_);
    if (token_out_)
        *token_out_ = 0;
    const zlink_submit_result_t rc =
      zlink_send (sender_, &part, 1, ZLINK_SEND_FLAGS_DONTWAIT, NULL, token_out_);
    const int saved_errno = zlink_errno ();
    (void) zlink_msg_close (&part);
    errno = saved_errno;
    return rc;
}

bool wait_writable_token (void *sender_, zlink_completion_id_t expected_token_, long timeout_ms_)
{
    void *poller = zlink_poller_new ();
    TEST_ASSERT_NOT_NULL (poller);
    g_pollers.push_back (poller);
    TEST_ASSERT_EQUAL_INT (
      ZLINK_CONFIG_OK,
      zlink_poller_add (poller, sender_, NULL,
                        static_cast<short> (ZLINK_POLLOUT | ZLINK_POLLCOMPLETION)));

    bool woke = false;
    const clock_type::time_point deadline =
      clock_type::now () + std::chrono::milliseconds (timeout_ms_);
    for (;;) {
        zlink_completion_t completion;
        memset (&completion, 0, sizeof (completion));
        completion.struct_size = sizeof (completion);
        const zlink_recv_result_t recv_rc =
          zlink_completion_recv (sender_, &completion, ZLINK_RECV_FLAGS_DONTWAIT);
        if (recv_rc == ZLINK_RECV_OK) {
            TEST_ASSERT_EQUAL_INT (ZLINK_COMPLETION_WRITABLE, completion.kind);
            TEST_ASSERT_EQUAL_UINT64 (expected_token_, completion.completion_id);
            TEST_ASSERT_EQUAL_INT (ZLINK_SEND_ADMITTED, completion.send_result);
            zlink_completion_close (&completion);
            woke = true;
            break;
        }
        TEST_ASSERT_EQUAL_INT (ZLINK_RECV_NO_DATA, recv_rc);

        const clock_type::time_point now = clock_type::now ();
        if (now >= deadline)
            break;
        const long remaining = static_cast<long> (
          std::chrono::duration_cast<std::chrono::milliseconds> (deadline - now).count ());
        zlink_poller_event_t ev = {};
        zlink_config_result_t err = ZLINK_CONFIG_INTERNAL_ERROR;
        const int poll_rc = zlink_poller_wait (poller, &ev, 1, remaining > 0 ? remaining : 1, &err);
        TEST_ASSERT_TRUE (poll_rc >= 0);
        TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, err);
        if (poll_rc == 0)
            break;
    }

    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, zlink_poller_remove (poller, sender_));
    g_pollers.pop_back ();
    TEST_ASSERT_EQUAL_INT (ZLINK_CLOSE_OK, zlink_poller_destroy (&poller));
    return woke;
}

//  Sends until the sender is observably blocked (an armed WRITABLE completion
//  token does not fire across stall_poll_ms_ and an immediate DONTWAIT send
//  still returns BACKPRESSURED). Leaves that armed token in *token_out_ if
//  non-null so a subsequent HWM growth can assert that the exact token wakes.
size_t send_until_blocked (void *sender_,
                           size_t payload_bytes_,
                           size_t max_messages_,
                           long stall_poll_ms_,
                           zlink_completion_id_t *token_out_ = NULL,
                           void *receiver_ctx_ = NULL,
                           void *sender_monitor_ = NULL,
                           uint64_t expected_receiver_bytes_ = 0)
{
    size_t sent = 0;
    while (sent < max_messages_) {
        zlink_completion_id_t token = 0;
        const zlink_submit_result_t rc = try_send_payload (sender_, payload_bytes_, 'd', &token);
        if (rc == ZLINK_SUBMIT_OK) {
            ++sent;
            continue;
        }
        TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_BACKPRESSURED, rc);
        TEST_ASSERT_EQUAL_INT (EAGAIN, zlink_errno ());
        TEST_ASSERT_GREATER_THAN_UINT64 (0, token);

        bool woke = false;
        const clock_type::time_point settle_deadline = clock_type::now () + std::chrono::seconds (5);
        for (;;) {
            const uint64_t rcv_before =
              receiver_ctx_ ? read_auto_hwm_budget_snapshot (receiver_ctx_).current_accounted_bytes
                            : 0;
            const uint64_t snd_before =
              sender_monitor_ ? read_monitor_status (sender_monitor_).snd_bytes_in_flight : 0;
            if (wait_writable_token (sender_, token, stall_poll_ms_)) {
                woke = true;
                break;
            }
            const uint64_t rcv_after =
              receiver_ctx_ ? read_auto_hwm_budget_snapshot (receiver_ctx_).current_accounted_bytes
                            : 0;
            const uint64_t snd_after =
              sender_monitor_ ? read_monitor_status (sender_monitor_).snd_bytes_in_flight : 0;
            const zlink_submit_result_t confirm =
              try_send_payload (sender_, payload_bytes_, 'd', NULL);
            if (confirm == ZLINK_SUBMIT_OK) {
                ++sent;
                (void) wait_writable_token (sender_, token, 1000);
                woke = true;
                break;
            }
            TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_BACKPRESSURED, confirm);
            TEST_ASSERT_EQUAL_INT (EAGAIN, zlink_errno ());

            const bool receiver_short =
              receiver_ctx_ && expected_receiver_bytes_ > 0 && rcv_after < expected_receiver_bytes_;
            const bool pipeline_moving = (receiver_ctx_ && rcv_after != rcv_before)
                                         || (sender_monitor_ && snd_after != snd_before);
            if ((!receiver_short && !pipeline_moving) || clock_type::now () >= settle_deadline)
                break;
        }
        if (woke)
            continue;
        if (token_out_)
            *token_out_ = token;
        return sent;
    }
    TEST_FAIL_MESSAGE ("sender never became blocked within message cap");
    return sent;
}

size_t drain_router_all (void *router_)
{
    size_t drained = 0;
    for (;;) {
        const zlink_routing_id_t *rid = NULL;
        zlink_reply_token_t reply_token = 0;
        zlink_msg_t parts[4];
        size_t count = 0;
        const zlink_recv_result_t rc = zlink_router_recv (router_, &rid, &reply_token, parts, 4,
                                                          &count, ZLINK_RECV_FLAGS_DONTWAIT);
        if (rc == ZLINK_RECV_NO_DATA)
            return drained;
        TEST_ASSERT_EQUAL_INT (ZLINK_RECV_OK, rc);
        zlink_multipart_close (parts, count);
        ++drained;
    }
}

struct tcp_pair_t
{
    void *sender_ctx;
    void *receiver_ctx;
    void *sender;
    void *receiver;
    void *sender_monitor;
    void *receiver_monitor;
    char endpoint[MAX_SOCKET_STRING];
};

tcp_pair_t make_tcp_pair (uint64_t receiver_budget_bytes_)
{
    tcp_pair_t pair = {};
    pair.sender_ctx = track_ctx (zlink_ctx_new ());
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK,
                           zlink_ctx_set (pair.sender_ctx, ZLINK_CTX_OPT_AUTO_HWM_ENABLE, 0));

    pair.receiver_ctx = track_ctx (zlink_ctx_new ());
    configure_auto_hwm_ctx (pair.receiver_ctx, receiver_budget_bytes_);

    pair.receiver = track_socket (zlink_socket (pair.receiver_ctx, ZLINK_SOCKET_ROUTER));
    configure_small_tcp_buffers (pair.receiver);

    pair.sender = track_socket (zlink_socket (pair.sender_ctx, ZLINK_SOCKET_DEALER));
    configure_small_tcp_buffers (pair.sender);
    const uint64_t sender_hwm = 64ull * kib;
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, zlink_set_option (pair.sender, ZLINK_OPT_SNDHWM,
                                                              &sender_hwm, sizeof (sender_hwm)));

    pair.receiver_monitor = open_ready_monitor (pair.receiver);
    pair.sender_monitor = open_ready_monitor (pair.sender);

    bind_loopback_ipv4 (pair.receiver, pair.endpoint, sizeof (pair.endpoint));
    TEST_ASSERT_EQUAL_INT (ZLINK_CONNECT_OK, zlink_connect (pair.sender, pair.endpoint));

    wait_connection_ready (pair.receiver_monitor, "receiver TCP CONNECTION_READY timed out");
    wait_connection_ready (pair.sender_monitor, "sender TCP CONNECTION_READY timed out");
    return pair;
}

void assert_inbound_bounded (void *receiver_ctx_,
                             void *recv_monitor_,
                             uint64_t target_,
                             uint64_t frame_bytes_,
                             const char *label_)
{
    const zlink_auto_hwm_budget_snapshot_t snap = read_auto_hwm_budget_snapshot (receiver_ctx_);
    const zlink_monitor_status_t status = read_monitor_status (recv_monitor_);
    char diag[256];
    snprintf (
      diag, sizeof (diag), "%s: current_accounted=%llu rcv_in_flight=%llu target=%llu frame=%llu",
      label_, static_cast<unsigned long long> (snap.current_accounted_bytes),
      static_cast<unsigned long long> (status.rcv_bytes_in_flight),
      static_cast<unsigned long long> (target_), static_cast<unsigned long long> (frame_bytes_));
    TEST_ASSERT_TRUE_MESSAGE (snap.current_accounted_bytes >= target_ - frame_bytes_, diag);
    TEST_ASSERT_TRUE_MESSAGE (snap.current_accounted_bytes <= target_ + frame_bytes_, diag);
    TEST_ASSERT_TRUE_MESSAGE (status.rcv_bytes_in_flight <= target_ + frame_bytes_, diag);
}
}

//  (a1) TCP attach-time target (first attach) must bound the inbound writer
//  immediately without any recalculation call.
void test_tcp_inbound_attach_target_bounds_accounted_bytes ()
{
    const uint64_t target = 128ull * kib;
    tcp_pair_t pair = make_tcp_pair (2 * target);
    wait_receiver_plan (pair.receiver_ctx, pair.receiver_monitor, 2, target);

    const size_t sent = send_until_blocked (pair.sender, exact_payload_bytes, 4096, 200, NULL,
                                            pair.receiver_ctx, pair.sender_monitor, target);
    TEST_ASSERT_GREATER_THAN_UINT64 (0, sent);
    assert_inbound_bounded (pair.receiver_ctx, pair.receiver_monitor, target, exact_frame_bytes,
                            "tcp attach first");
}

//  (a2) TCP attach-time target via incremental extension (non-empty settled
//  plan extended by the attaching TCP connection) must also bound the inbound
//  writer immediately.
void test_tcp_inbound_incremental_attach_target_bounds_accounted_bytes ()
{
    const uint64_t target = 128ull * kib;
    //  Anchor connection takes 2 directions (256 KiB each), then TCP adds 2
    //  directions (4 total -> 128 KiB each).
    void *receiver_ctx = track_ctx (zlink_ctx_new ());
    configure_auto_hwm_ctx (receiver_ctx, 4 * target);

    void *anchor = track_socket (zlink_socket (receiver_ctx, ZLINK_SOCKET_DEALER));
    const int zero = 0;
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK,
                           zlink_set_option (anchor, ZLINK_OPT_LINGER, &zero, sizeof (zero)));
    TEST_ASSERT_EQUAL_INT (ZLINK_CONNECT_OK,
                           zlink_connect (anchor, "inproc://auto-hwm-inbound-ext-anchor"));

    void *receiver = track_socket (zlink_socket (receiver_ctx, ZLINK_SOCKET_ROUTER));
    configure_small_tcp_buffers (receiver);
    void *receiver_monitor = open_monitor (
      receiver, ZLINK_SOCKET_MONITOR_EVENT_LISTENING | ZLINK_SOCKET_MONITOR_EVENT_CONNECTION_READY);
    char endpoint[MAX_SOCKET_STRING];
    bind_loopback_ipv4 (receiver, endpoint, sizeof (endpoint));
    //  Wait for LISTENING so the internal monitor PAIR pipe finishes its
    //  inproc bind/attach before settling the Auto-HWM plan below.
    wait_monitor_event (receiver_monitor, ZLINK_SOCKET_MONITOR_EVENT_LISTENING,
                        "receiver ext TCP LISTENING timed out");

    //  Settle after every socket/monitor in receiver_ctx exists, so the
    //  upcoming TCP accept takes incremental extension instead of full recalc.
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, zlink_ctx_auto_hwm_recalculate (receiver_ctx));

    void *sender_ctx = track_ctx (zlink_ctx_new ());
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK,
                           zlink_ctx_set (sender_ctx, ZLINK_CTX_OPT_AUTO_HWM_ENABLE, 0));
    void *sender = track_socket (zlink_socket (sender_ctx, ZLINK_SOCKET_DEALER));
    configure_small_tcp_buffers (sender);
    const uint64_t sender_hwm = 64ull * kib;
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, zlink_set_option (sender, ZLINK_OPT_SNDHWM, &sender_hwm,
                                                              sizeof (sender_hwm)));
    void *sender_monitor = open_ready_monitor (sender);

    TEST_ASSERT_EQUAL_INT (ZLINK_CONNECT_OK, zlink_connect (sender, endpoint));
    wait_connection_ready (receiver_monitor, "receiver ext TCP CONNECTION_READY timed out");
    wait_connection_ready (sender_monitor, "sender ext TCP CONNECTION_READY timed out");
    wait_receiver_plan (receiver_ctx, receiver_monitor, 4, target);

    //  Proof that incremental extension ran: anchor directions still carry
    //  their older 256 KiB applied target until the long debounce fires.
    const zlink_auto_hwm_budget_snapshot_t attached = read_auto_hwm_budget_snapshot (receiver_ctx);
    TEST_ASSERT_GREATER_THAN_UINT64 (attached.total_planned_hwm_bytes,
                                     attached.total_applied_hwm_bytes);

    const size_t sent = send_until_blocked (sender, exact_payload_bytes, 4096, 200, NULL,
                                            receiver_ctx, sender_monitor, target);
    TEST_ASSERT_GREATER_THAN_UINT64 (0, sent);
    assert_inbound_bounded (receiver_ctx, receiver_monitor, target, exact_frame_bytes,
                            "tcp attach incremental");
}

//  (b1) Full recalculation shrinking the target after attach must immediately
//  stop admission above the shrunk target and enforce the new ceiling once
//  drained.
void test_tcp_inbound_recalc_shrink_bounds_accounted_bytes ()
{
    const uint64_t initial_target = 256ull * kib;
    const uint64_t shrunk_target = 64ull * kib;
    tcp_pair_t pair = make_tcp_pair (2 * initial_target);
    wait_receiver_plan (pair.receiver_ctx, pair.receiver_monitor, 2, initial_target);

    zlink_completion_id_t blocked_token = 0;
    const size_t first_sent =
      send_until_blocked (pair.sender, exact_payload_bytes, 4096, 200, &blocked_token,
                          pair.receiver_ctx, pair.sender_monitor, initial_target);
    TEST_ASSERT_GREATER_THAN_UINT64 (0, first_sent);
    assert_inbound_bounded (pair.receiver_ctx, pair.receiver_monitor, initial_target,
                            exact_frame_bytes, "tcp shrink before");
    const uint64_t bytes_before_shrink =
      read_auto_hwm_budget_snapshot (pair.receiver_ctx).current_accounted_bytes;
    const uint64_t sender_in_flight_before_shrink =
      read_monitor_status (pair.sender_monitor).snd_bytes_in_flight;

    const uint64_t shrunk_budget = 2 * shrunk_target;
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK,
                           zlink_ctx_set_data (pair.receiver_ctx,
                                               ZLINK_CTX_OPT_AUTO_HWM_CORE_BUDGET_BYTES,
                                               &shrunk_budget, sizeof (shrunk_budget)));
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, zlink_ctx_auto_hwm_recalculate (pair.receiver_ctx));
    wait_receiver_plan (pair.receiver_ctx, pair.receiver_monitor, 2, shrunk_target);

    //  Deferred shrink: applied HWM stays at the old ceiling while buffered
    //  bytes exceed the shrunk target.
    const zlink_monitor_status_t deferred_status = read_monitor_status (pair.receiver_monitor);
    TEST_ASSERT_EQUAL_UINT64 (shrunk_target, deferred_status.auto_hwm_planned_rcvhwm_bytes);
    TEST_ASSERT_EQUAL_UINT64 (initial_target, deferred_status.auto_hwm_applied_rcvhwm_bytes);
    const bool woke_on_shrink = wait_writable_token (pair.sender, blocked_token, 100);
    if (woke_on_shrink) {
        const uint64_t bytes_after_shrink =
          read_auto_hwm_budget_snapshot (pair.receiver_ctx).current_accounted_bytes;
        const zlink_monitor_status_t send_after_shrink = read_monitor_status (pair.sender_monitor);
        char shrink_diag[320];
        snprintf (shrink_diag, sizeof (shrink_diag),
                  "sender woke during deferred shrink: first_sent=%zu bytes_before=%llu "
                  "bytes_after=%llu sender_in_flight_before=%llu sender_in_flight_after=%llu",
                  first_sent, static_cast<unsigned long long> (bytes_before_shrink),
                  static_cast<unsigned long long> (bytes_after_shrink),
                  static_cast<unsigned long long> (sender_in_flight_before_shrink),
                  static_cast<unsigned long long> (send_after_shrink.snd_bytes_in_flight));
        TEST_FAIL_MESSAGE (shrink_diag);
    }

    //  Drain everything currently queued (including what sat in TCP and sender
    //  buffers), until sender is idle and receiver queue is empty.
    const clock_type::time_point drain_deadline = clock_type::now () + std::chrono::seconds (5);
    size_t total_drained = 0;
    while (total_drained < first_sent && clock_type::now () < drain_deadline) {
        const size_t n = drain_router_all (pair.receiver);
        if (n > 0)
            total_drained += n;
        else
            msleep (1);
    }
    TEST_ASSERT_EQUAL_UINT64 (first_sent, total_drained);
    TEST_ASSERT_TRUE (wait_writable_token (pair.sender, blocked_token, 3000));

    //  After draining to zero, applied HWM converges to the shrunk target.
    const zlink_monitor_status_t converged_status = read_monitor_status (pair.receiver_monitor);
    TEST_ASSERT_EQUAL_UINT64 (shrunk_target, converged_status.auto_hwm_applied_rcvhwm_bytes);

    //  Refill without reading: inbound queue must now stop at shrunk_target.
    const size_t refill_sent = send_until_blocked (pair.sender, exact_payload_bytes, 4096, 200,
                                                   NULL, pair.receiver_ctx, pair.sender_monitor,
                                                   shrunk_target);
    TEST_ASSERT_GREATER_THAN_UINT64 (0, refill_sent);
    assert_inbound_bounded (pair.receiver_ctx, pair.receiver_monitor, shrunk_target,
                            exact_frame_bytes, "tcp shrink after");
}

//  (b2) Full recalculation growing the target while the inbound writer is
//  blocked must wake the session writer without the receiver reading.
void test_tcp_inbound_recalc_grow_wakes_blocked_writer ()
{
    const uint64_t small_target = 64ull * kib;
    const uint64_t grown_target = 256ull * kib;
    tcp_pair_t pair = make_tcp_pair (2 * small_target);
    wait_receiver_plan (pair.receiver_ctx, pair.receiver_monitor, 2, small_target);

    zlink_completion_id_t blocked_token = 0;
    const size_t before_sent =
      send_until_blocked (pair.sender, exact_payload_bytes, 4096, 200, &blocked_token,
                          pair.receiver_ctx, pair.sender_monitor, small_target);
    TEST_ASSERT_GREATER_THAN_UINT64 (0, before_sent);
    assert_inbound_bounded (pair.receiver_ctx, pair.receiver_monitor, small_target,
                            exact_frame_bytes, "tcp grow before");
    const uint64_t bytes_before =
      read_auto_hwm_budget_snapshot (pair.receiver_ctx).current_accounted_bytes;

    const uint64_t grown_budget = 2 * grown_target;
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK,
                           zlink_ctx_set_data (pair.receiver_ctx,
                                               ZLINK_CTX_OPT_AUTO_HWM_CORE_BUDGET_BYTES,
                                               &grown_budget, sizeof (grown_budget)));
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, zlink_ctx_auto_hwm_recalculate (pair.receiver_ctx));
    wait_receiver_plan (pair.receiver_ctx, pair.receiver_monitor, 2, grown_target);

    //  Receiver still has not read a single message. The blocked session
    //  writer must wake up and pull buffered TCP data into the inbound queue.
    //  When OS loopback buffers exceed (grown_target - small_target) (e.g.
    //  macOS XNU), pulling 192 KiB fills the inbound queue straight to
    //  grown_target without freeing the sender pipe; when OS buffers are
    //  smaller, pulling them frees the sender so the armed token wakes and
    //  additional sends fill the queue to grown_target.
    void *poller = zlink_poller_new ();
    TEST_ASSERT_NOT_NULL (poller);
    g_pollers.push_back (poller);
    TEST_ASSERT_EQUAL_INT (
      ZLINK_CONFIG_OK,
      zlink_poller_add (poller, pair.sender, NULL,
                        static_cast<short> (ZLINK_POLLOUT | ZLINK_POLLCOMPLETION)));

    bool sender_woke = false;
    uint64_t bytes_after_wake = bytes_before;
    uint64_t rcv_in_flight_after_wake = 0;
    const clock_type::time_point wake_deadline = clock_type::now () + std::chrono::seconds (3);
    while (clock_type::now () < wake_deadline) {
        if (!sender_woke) {
            zlink_completion_t completion;
            memset (&completion, 0, sizeof (completion));
            completion.struct_size = sizeof (completion);
            const zlink_recv_result_t recv_rc =
              zlink_completion_recv (pair.sender, &completion, ZLINK_RECV_FLAGS_DONTWAIT);
            if (recv_rc == ZLINK_RECV_OK) {
                TEST_ASSERT_EQUAL_INT (ZLINK_COMPLETION_WRITABLE, completion.kind);
                TEST_ASSERT_EQUAL_UINT64 (blocked_token, completion.completion_id);
                TEST_ASSERT_EQUAL_INT (ZLINK_SEND_ADMITTED, completion.send_result);
                zlink_completion_close (&completion);
                sender_woke = true;
            } else {
                TEST_ASSERT_EQUAL_INT (ZLINK_RECV_NO_DATA, recv_rc);
            }
        }
        bytes_after_wake =
          read_auto_hwm_budget_snapshot (pair.receiver_ctx).current_accounted_bytes;
        rcv_in_flight_after_wake = read_monitor_status (pair.receiver_monitor).rcv_bytes_in_flight;
        if (bytes_after_wake >= grown_target - exact_frame_bytes
            && rcv_in_flight_after_wake >= grown_target - exact_frame_bytes)
            break;
        if (sender_woke && bytes_after_wake > bytes_before
            && rcv_in_flight_after_wake > bytes_before)
            break;
        zlink_poller_event_t ev = {};
        zlink_config_result_t err = ZLINK_CONFIG_INTERNAL_ERROR;
        const int poll_rc = zlink_poller_wait (poller, &ev, 1, 10, &err);
        TEST_ASSERT_TRUE (poll_rc >= 0);
        TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, err);
    }

    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, zlink_poller_remove (poller, pair.sender));
    g_pollers.pop_back ();
    TEST_ASSERT_EQUAL_INT (ZLINK_CLOSE_OK, zlink_poller_destroy (&poller));

    const zlink_monitor_status_t recv_wake_status = read_monitor_status (pair.receiver_monitor);
    const zlink_monitor_status_t send_wake_status = read_monitor_status (pair.sender_monitor);
    char wake_diag[384];
    snprintf (wake_diag, sizeof (wake_diag),
              "blocked session writer did not wake after inbound target grew: "
              "before_sent=%zu bytes_before=%llu bytes_after_wake=%llu "
              "rcv_in_flight=%llu planned_rcvhwm=%llu applied_rcvhwm=%llu "
              "sender_in_flight=%llu sender_woke=%d sndbuf=%d rcvbuf=%d",
              before_sent, static_cast<unsigned long long> (bytes_before),
              static_cast<unsigned long long> (bytes_after_wake),
              static_cast<unsigned long long> (recv_wake_status.rcv_bytes_in_flight),
              static_cast<unsigned long long> (recv_wake_status.auto_hwm_planned_rcvhwm_bytes),
              static_cast<unsigned long long> (recv_wake_status.auto_hwm_applied_rcvhwm_bytes),
              static_cast<unsigned long long> (send_wake_status.snd_bytes_in_flight),
              sender_woke ? 1 : 0, recv_wake_status.auto_hwm_effective_sndbuf,
              recv_wake_status.auto_hwm_effective_rcvbuf);
    TEST_ASSERT_TRUE_MESSAGE (bytes_after_wake > bytes_before, wake_diag);
    TEST_ASSERT_TRUE_MESSAGE (recv_wake_status.rcv_bytes_in_flight > bytes_before, wake_diag);

    if (bytes_after_wake < grown_target - exact_frame_bytes) {
        if (!sender_woke)
            sender_woke = wait_writable_token (pair.sender, blocked_token, 3000);
        TEST_ASSERT_TRUE_MESSAGE (sender_woke, wake_diag);
        const size_t extra_sent = send_until_blocked (pair.sender, exact_payload_bytes, 4096, 200,
                                                      NULL, pair.receiver_ctx, pair.sender_monitor,
                                                      grown_target);
        TEST_ASSERT_GREATER_THAN_UINT64 (0, extra_sent);
    }

    const uint64_t bytes_after =
      read_auto_hwm_budget_snapshot (pair.receiver_ctx).current_accounted_bytes;
    TEST_ASSERT_GREATER_THAN_UINT64 (bytes_before, bytes_after);
    assert_inbound_bounded (pair.receiver_ctx, pair.receiver_monitor, grown_target,
                            exact_frame_bytes, "tcp grow after");
}

//  Empty-queue oversize exception: one message larger than the planned target
//  is admitted into an empty inbound queue, and no second message is admitted
//  until it is drained.
void test_tcp_inbound_empty_queue_oversize_then_blocks ()
{
    const uint64_t target = 64ull * kib;
    const size_t oversize_payload = static_cast<size_t> (96ull * kib);
    const uint64_t oversize_accounted =
      static_cast<uint64_t> (oversize_payload) + sizeof (zlink_msg_t);
    tcp_pair_t pair = make_tcp_pair (2 * target);
    wait_receiver_plan (pair.receiver_ctx, pair.receiver_monitor, 2, target);

    TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_OK,
                           try_send_payload (pair.sender, oversize_payload, 'o', NULL));
    (void) send_until_blocked (pair.sender, exact_payload_bytes, 4096, 200, NULL,
                               pair.receiver_ctx, pair.sender_monitor, oversize_accounted);

    const zlink_auto_hwm_budget_snapshot_t snap = read_auto_hwm_budget_snapshot (pair.receiver_ctx);
    const zlink_monitor_status_t status = read_monitor_status (pair.receiver_monitor);
    char diag[256];
    snprintf (diag, sizeof (diag),
              "oversize: current_accounted=%llu rcv_in_flight=%llu expected=%llu",
              static_cast<unsigned long long> (snap.current_accounted_bytes),
              static_cast<unsigned long long> (status.rcv_bytes_in_flight),
              static_cast<unsigned long long> (oversize_accounted));
    TEST_ASSERT_EQUAL_UINT64_MESSAGE (oversize_accounted, snap.current_accounted_bytes, diag);
    TEST_ASSERT_EQUAL_UINT64_MESSAGE (oversize_accounted, status.rcv_bytes_in_flight, diag);
}

void test_tcp_inbound_multipart_after_drained_message_oversize ()
{
    const uint64_t target = 64ull * kib;
    const size_t oversize_payload = static_cast<size_t> (96ull * kib);
    tcp_pair_t pair = make_tcp_pair (2 * target);
    wait_receiver_plan (pair.receiver_ctx, pair.receiver_monitor, 2, target);

    TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_OK,
                           try_send_payload (pair.sender, exact_payload_bytes, 's', NULL));
    zlink_msg_t received[2];
    const zlink_routing_id_t *source_rid = NULL;
    zlink_reply_token_t reply_token = 0;
    size_t received_count = 0;
    TEST_ASSERT_EQUAL_INT (
      ZLINK_RECV_OK,
      zlink_router_recv (pair.receiver, &source_rid, &reply_token, received, 2,
                         &received_count, ZLINK_RECV_FLAGS_NONE));
    zlink_multipart_close (received, received_count);

    zlink_msg_t multipart[2];
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK,
                           zlink_msg_init_size (&multipart[0], 1));
    *static_cast<unsigned char *> (zlink_msg_data (&multipart[0])) = 'm';
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK,
                           zlink_msg_init_size (&multipart[1], oversize_payload));
    memset (zlink_msg_data (&multipart[1]), 'o', oversize_payload);
    TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_OK,
                           zlink_send (pair.sender, multipart, 2,
                                       ZLINK_SEND_FLAGS_NONE, NULL, NULL));

    const clock_type::time_point deadline = clock_type::now () + std::chrono::seconds (5);
    zlink_recv_result_t recv_rc = ZLINK_RECV_NO_DATA;
    while (clock_type::now () < deadline && recv_rc == ZLINK_RECV_NO_DATA) {
        recv_rc = zlink_router_recv (pair.receiver, &source_rid, &reply_token, received, 2,
                                     &received_count, ZLINK_RECV_FLAGS_DONTWAIT);
        if (recv_rc == ZLINK_RECV_NO_DATA)
            msleep (1);
    }
    TEST_ASSERT_EQUAL_INT (ZLINK_RECV_OK, recv_rc);
    TEST_ASSERT_EQUAL_UINT64 (2, received_count);
    zlink_multipart_close (received, received_count);
}

namespace
{
enum record_kind_t
{
    data_record,
    request_record,
    reply_record
};

typedef std::vector<size_t> part_sizes_t;

const uint64_t limited_rcvhwm = 64ull * kib;
const size_t large_tail_bytes = static_cast<size_t> (96ull * kib);
const size_t small_bytes = 100;

struct limited_pair_t
{
    void *router;
    void *dealer;
    void *limited_ctx;
};

//  A ROUTER and a DEALER over tcp. Only the inbound queue of one side has a
//  small HWM, set by RCVHWM or by the Auto-HWM budget.
limited_pair_t make_limited_pair (bool limit_dealer_, bool manual_)
{
    limited_pair_t pair = {};
    pair.limited_ctx = track_ctx (zlink_ctx_new ());
    void *const open_ctx = track_ctx (zlink_ctx_new ());
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK,
                           zlink_ctx_set (open_ctx, ZLINK_CTX_OPT_AUTO_HWM_ENABLE, 0));
    if (manual_)
        TEST_ASSERT_EQUAL_INT (
          ZLINK_CONFIG_OK, zlink_ctx_set (pair.limited_ctx, ZLINK_CTX_OPT_AUTO_HWM_ENABLE, 0));
    else
        configure_auto_hwm_ctx (pair.limited_ctx, 2 * limited_rcvhwm);

    pair.router = track_socket (
      zlink_socket (limit_dealer_ ? open_ctx : pair.limited_ctx, ZLINK_SOCKET_ROUTER));
    pair.dealer = track_socket (
      zlink_socket (limit_dealer_ ? pair.limited_ctx : open_ctx, ZLINK_SOCKET_DEALER));
    void *const limited = limit_dealer_ ? pair.dealer : pair.router;
    void *const open = limit_dealer_ ? pair.router : pair.dealer;
    const int receive_timeout_ms = 5000;
    void *const sockets[] = {pair.router, pair.dealer};
    for (size_t i = 0; i != 2; ++i) {
        configure_small_tcp_buffers (sockets[i]);
        TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK,
                               zlink_set_option (sockets[i], ZLINK_OPT_RCVTIMEO, &receive_timeout_ms,
                                                 sizeof (receive_timeout_ms)));
    }
    if (manual_)
        TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK,
                               zlink_set_option (limited, ZLINK_OPT_RCVHWM, &limited_rcvhwm,
                                                 sizeof (limited_rcvhwm)));
    const uint64_t open_sndhwm = 64ull * kib * kib;
    TEST_ASSERT_EQUAL_INT (
      ZLINK_CONFIG_OK, zlink_set_option (open, ZLINK_OPT_SNDHWM, &open_sndhwm, sizeof (open_sndhwm)));

    void *const limited_monitor = open_ready_monitor (limited);
    void *const open_side_monitor = open_ready_monitor (open);
    char endpoint[MAX_SOCKET_STRING];
    bind_loopback_ipv4 (pair.router, endpoint, sizeof (endpoint));
    TEST_ASSERT_EQUAL_INT (ZLINK_CONNECT_OK, zlink_connect (pair.dealer, endpoint));
    wait_connection_ready (limited_monitor, "limited side CONNECTION_READY timed out");
    wait_connection_ready (open_side_monitor, "open side CONNECTION_READY timed out");
    if (!manual_)
        wait_receiver_plan (pair.limited_ctx, limited_monitor, 2, limited_rcvhwm);
    return pair;
}

std::vector<zlink_msg_t> make_parts (const part_sizes_t &sizes_, int fill_)
{
    std::vector<zlink_msg_t> parts (sizes_.size ());
    for (size_t i = 0; i != sizes_.size (); ++i) {
        TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, zlink_msg_init_size (&parts[i], sizes_[i]));
        memset (zlink_msg_data (&parts[i]), fill_, sizes_[i]);
    }
    return parts;
}

void assert_parts (zlink_msg_t *parts_, size_t count_, const part_sizes_t &sizes_, int fill_)
{
    TEST_ASSERT_EQUAL_UINT64 (sizes_.size (), count_);
    for (size_t i = 0; i != count_; ++i) {
        TEST_ASSERT_EQUAL_UINT64 (sizes_[i], zlink_msg_size (&parts_[i]));
        TEST_ASSERT_EACH_EQUAL_UINT8 (fill_, zlink_msg_data (&parts_[i]), sizes_[i]);
    }
}

uint64_t accounted_bytes (const part_sizes_t &sizes_)
{
    uint64_t bytes = 0;
    for (size_t i = 0; i != sizes_.size (); ++i)
        bytes += sizes_[i] + sizeof (zlink_msg_t);
    return bytes;
}

void send_from_dealer (void *dealer_, record_kind_t kind_, const part_sizes_t &sizes_, int fill_,
                       zlink_completion_id_t *request_id_out_ = NULL)
{
    std::vector<zlink_msg_t> parts = make_parts (sizes_, fill_);
    zlink_completion_id_t request_id = 0;
    TEST_ASSERT_EQUAL_INT (
      ZLINK_SUBMIT_OK,
      kind_ == request_record
        ? zlink_request (dealer_, NULL, &parts[0], parts.size (), ZLINK_SEND_FLAGS_NONE, 10000, NULL,
                         &request_id)
        : zlink_send (dealer_, &parts[0], parts.size (), ZLINK_SEND_FLAGS_NONE, NULL, NULL));
    if (request_id_out_)
        *request_id_out_ = request_id;
}

zlink_reply_token_t receive_at_router (void *router_, const part_sizes_t &sizes_, int fill_,
                                       zlink_routing_id_t *source_out_ = NULL)
{
    zlink_msg_t parts[4];
    const zlink_routing_id_t *source = NULL;
    zlink_reply_token_t token = 0;
    size_t count = 0;
    TEST_ASSERT_EQUAL_INT (ZLINK_RECV_OK, zlink_router_recv (router_, &source, &token, parts, 4,
                                                             &count, ZLINK_RECV_FLAGS_NONE));
    assert_parts (parts, count, sizes_, fill_);
    if (source_out_)
        *source_out_ = *source;
    zlink_multipart_close (parts, count);
    return token;
}

void receive_at_dealer (void *dealer_, const part_sizes_t &sizes_, int fill_)
{
    zlink_msg_t parts[4];
    size_t count = 0;
    TEST_ASSERT_EQUAL_INT (ZLINK_RECV_OK,
                           zlink_recv (dealer_, NULL, parts, 4, &count, ZLINK_RECV_FLAGS_NONE));
    assert_parts (parts, count, sizes_, fill_);
    zlink_multipart_close (parts, count);
}

void receive_reply (void *dealer_, zlink_completion_id_t request_id_, const part_sizes_t &sizes_,
                    int fill_)
{
    zlink_completion_t completion;
    memset (&completion, 0, sizeof (completion));
    completion.struct_size = sizeof (completion);
    TEST_ASSERT_EQUAL_INT (ZLINK_RECV_OK,
                           zlink_completion_recv (dealer_, &completion, ZLINK_RECV_FLAGS_NONE));
    TEST_ASSERT_EQUAL_INT (ZLINK_COMPLETION_REQUEST, completion.kind);
    TEST_ASSERT_EQUAL_UINT64 (request_id_, completion.completion_id);
    TEST_ASSERT_EQUAL_INT (ZLINK_REQUEST_OK, completion.request_result);
    assert_parts (completion.reply_parts, completion.reply_part_count, sizes_, fill_);
    zlink_completion_close (&completion);
}

void wait_accounted_bytes (void *ctx_, uint64_t expected_)
{
    const clock_type::time_point deadline = clock_type::now () + std::chrono::seconds (5);
    uint64_t bytes = 0;
    do {
        bytes = read_auto_hwm_budget_snapshot (ctx_).current_accounted_bytes;
        if (bytes == expected_)
            return;
        msleep (1);
    } while (clock_type::now () < deadline);
    TEST_ASSERT_EQUAL_UINT64 (expected_, bytes);
}

//  A record whose last part crosses the HWM starts while an earlier message is
//  unread. Reading that message must let the record and its successor through.
void check_large_tail_behind_unread_message (record_kind_t kind_, bool manual_,
                                             const part_sizes_t &heads, size_t tail_bytes_)
{
    const part_sizes_t small_parts (1, small_bytes);
    part_sizes_t record (heads);
    record.push_back (tail_bytes_);
    const uint64_t bytes_before_tail = accounted_bytes (small_parts) + accounted_bytes (heads);
    const limited_pair_t pair = make_limited_pair (kind_ == reply_record, manual_);

    if (kind_ != reply_record) {
        zlink_completion_id_t request_id = 0;
        //  The neighbours are data: a large REQUEST is not admitted while
        //  another REQUEST waits for its reply.
        send_from_dealer (pair.dealer, data_record, small_parts, 'a');
        send_from_dealer (pair.dealer, kind_, record, 'b', &request_id);
        send_from_dealer (pair.dealer, data_record, small_parts, 'c');
        //  The first parts are in the queue, so the record started behind 'a'.
        wait_accounted_bytes (pair.limited_ctx, bytes_before_tail);
        receive_at_router (pair.router, small_parts, 'a');
        zlink_routing_id_t source;
        const zlink_reply_token_t token = receive_at_router (pair.router, record, 'b', &source);
        receive_at_router (pair.router, small_parts, 'c');
        if (kind_ == request_record) {
            std::vector<zlink_msg_t> reply = make_parts (small_parts, 'r');
            TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_OK,
                                   zlink_reply (pair.router, &source, token, &reply[0], 1));
            receive_reply (pair.dealer, request_id, small_parts, 'r');
        }
    } else {
        zlink_completion_id_t request_id = 0;
        send_from_dealer (pair.dealer, request_record, small_parts, 'q', &request_id);
        zlink_routing_id_t source;
        const zlink_reply_token_t token = receive_at_router (pair.router, small_parts, 'q', &source);
        std::vector<zlink_msg_t> first = make_parts (small_parts, 'a');
        std::vector<zlink_msg_t> reply = make_parts (record, 'b');
        std::vector<zlink_msg_t> next = make_parts (small_parts, 'c');
        TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_OK, zlink_send_rid (pair.router, &source, &first[0], 1,
                                                                ZLINK_SEND_FLAGS_NONE, NULL, NULL));
        TEST_ASSERT_EQUAL_INT (
          ZLINK_SUBMIT_OK, zlink_reply (pair.router, &source, token, &reply[0], reply.size ()));
        TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_OK, zlink_send_rid (pair.router, &source, &next[0], 1,
                                                                ZLINK_SEND_FLAGS_NONE, NULL, NULL));
        wait_accounted_bytes (pair.limited_ctx, bytes_before_tail);
        receive_at_dealer (pair.dealer, small_parts, 'a');
        receive_reply (pair.dealer, request_id, record, 'b');
        receive_at_dealer (pair.dealer, small_parts, 'c');
    }
    cleanup_tracked ();
}

void check_large_tail_behind_unread_message (record_kind_t kind_)
{
    for (int manual = 0; manual != 2; ++manual) {
        check_large_tail_behind_unread_message (kind_, manual != 0, part_sizes_t (1, 1),
                                                large_tail_bytes);
        check_large_tail_behind_unread_message (kind_, manual != 0, part_sizes_t (3, 1),
                                                large_tail_bytes);
        //  The first part nearly fills the HWM.
        check_large_tail_behind_unread_message (
          kind_, manual != 0, part_sizes_t (1, static_cast<size_t> (60ull * kib)),
          static_cast<size_t> (8ull * kib));
    }
}
}

void test_tcp_inbound_data_large_tail_behind_unread_message ()
{
    check_large_tail_behind_unread_message (data_record);
}

void test_tcp_inbound_request_large_tail_behind_unread_message ()
{
    check_large_tail_behind_unread_message (request_record);
}

void test_tcp_inbound_reply_large_tail_behind_unread_message ()
{
    check_large_tail_behind_unread_message (reply_record);
}

namespace
{
void publish_event (void *publisher_, const part_sizes_t &sizes_, int fill_)
{
    std::vector<zlink_msg_t> parts = make_parts (sizes_, fill_);
    TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_OK, zlink_publish (publisher_, "topic", &parts[0],
                                                           parts.size (), ZLINK_SEND_FLAGS_NONE));
}

void receive_event (void *subscriber_, const part_sizes_t &sizes_, int fill_)
{
    char topic[16];
    size_t topic_length = 0;
    zlink_msg_t parts[4];
    size_t count = 0;
    TEST_ASSERT_EQUAL_INT (ZLINK_RECV_OK,
                           zlink_subscribe (subscriber_, NULL, topic, sizeof (topic), &topic_length,
                                            parts, 4, &count, ZLINK_RECV_FLAGS_NONE));
    TEST_ASSERT_EQUAL_UINT64 (5, topic_length);
    TEST_ASSERT_EQUAL_MEMORY ("topic", topic, 5);
    assert_parts (parts, count, sizes_, fill_);
    zlink_multipart_close (parts, count);
}

//  The topic is a part of its own, so an event with one body part is already a
//  record of two parts.
void check_large_event_behind_unread_event (const part_sizes_t &event_)
{
    const part_sizes_t small_parts (1, small_bytes);
    void *const publisher_ctx = track_ctx (zlink_ctx_new ());
    void *const subscriber_ctx = track_ctx (zlink_ctx_new ());
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK,
                           zlink_ctx_set (publisher_ctx, ZLINK_CTX_OPT_AUTO_HWM_ENABLE, 0));
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK,
                           zlink_ctx_set (subscriber_ctx, ZLINK_CTX_OPT_AUTO_HWM_ENABLE, 0));
    void *const publisher = track_socket (zlink_socket (publisher_ctx, ZLINK_SOCKET_XPUB));
    void *const subscriber = track_socket (zlink_socket (subscriber_ctx, ZLINK_SOCKET_SUB));
    const int receive_timeout_ms = 5000;
    void *const sockets[] = {publisher, subscriber};
    for (size_t i = 0; i != 2; ++i) {
        configure_small_tcp_buffers (sockets[i]);
        TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK,
                               zlink_set_option (sockets[i], ZLINK_OPT_RCVTIMEO, &receive_timeout_ms,
                                                 sizeof (receive_timeout_ms)));
    }
    const uint64_t publisher_sndhwm = 64ull * kib * kib;
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK,
                           zlink_set_option (publisher, ZLINK_OPT_SNDHWM, &publisher_sndhwm,
                                             sizeof (publisher_sndhwm)));
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, zlink_set_option (subscriber, ZLINK_OPT_RCVHWM,
                                                              &limited_rcvhwm, sizeof (limited_rcvhwm)));
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, zlink_set_subscription (subscriber, "topic"));
    char endpoint[MAX_SOCKET_STRING];
    bind_loopback_ipv4 (publisher, endpoint, sizeof (endpoint));
    TEST_ASSERT_EQUAL_INT (ZLINK_CONNECT_OK, zlink_connect (subscriber, endpoint));
    int subscribed = 0;
    char topic[16];
    size_t topic_length = 0;
    TEST_ASSERT_EQUAL_INT (ZLINK_RECV_OK,
                           zlink_xpub_recv (publisher, NULL, &subscribed, topic, sizeof (topic),
                                            &topic_length, ZLINK_RECV_FLAGS_NONE));
    TEST_ASSERT_EQUAL_INT (1, subscribed);

    publish_event (publisher, small_parts, 'a');
    publish_event (publisher, event_, 'b');
    publish_event (publisher, small_parts, 'c');
    //  The large event has started: its topic waits behind the unread event.
    const clock_type::time_point deadline = clock_type::now () + std::chrono::seconds (5);
    while (read_auto_hwm_budget_snapshot (subscriber_ctx).provisional_accounted_bytes == 0) {
        TEST_ASSERT_TRUE (clock_type::now () < deadline);
        msleep (1);
    }
    receive_event (subscriber, small_parts, 'a');
    receive_event (subscriber, event_, 'b');
    receive_event (subscriber, small_parts, 'c');
    cleanup_tracked ();
}
}

void test_tcp_inbound_large_event_behind_unread_event ()
{
    part_sizes_t event (1, large_tail_bytes);
    check_large_event_behind_unread_event (event);
    event.insert (event.begin (), small_bytes);
    check_large_event_behind_unread_event (event);
}

//  While the earlier message is unread the last part stays out of the queue:
//  the decoder stops, and the stop reaches the sender through tcp.
void test_tcp_inbound_large_tail_waits_while_earlier_message_is_unread ()
{
    const uint64_t target = 64ull * kib;
    const part_sizes_t small_parts (1, small_bytes);
    const part_sizes_t head (1, 1);
    part_sizes_t record (head);
    record.push_back (large_tail_bytes);
    tcp_pair_t pair = make_tcp_pair (2 * target);
    wait_receiver_plan (pair.receiver_ctx, pair.receiver_monitor, 2, target);

    send_from_dealer (pair.sender, data_record, small_parts, 'a');
    wait_accounted_bytes (pair.receiver_ctx, accounted_bytes (small_parts));
    send_from_dealer (pair.sender, data_record, record, 'b');
    const uint64_t bytes_before_tail = accounted_bytes (small_parts) + accounted_bytes (head);
    const size_t followers =
      send_until_blocked (pair.sender, exact_payload_bytes, 4096, 200, NULL, pair.receiver_ctx,
                          pair.sender_monitor, bytes_before_tail);
    TEST_ASSERT_EQUAL_UINT64 (
      bytes_before_tail, read_auto_hwm_budget_snapshot (pair.receiver_ctx).current_accounted_bytes);
    TEST_ASSERT_EQUAL_UINT64 (
      0, read_monitor_status (pair.receiver_monitor).oversize_message_admission_count);

    receive_at_router (pair.receiver, small_parts, 'a');
    receive_at_router (pair.receiver, record, 'b');
    for (size_t i = 0; i != followers; ++i)
        receive_at_router (pair.receiver, part_sizes_t (1, exact_payload_bytes), 'd');
    TEST_ASSERT_EQUAL_UINT64 (
      1, read_monitor_status (pair.receiver_monitor).oversize_message_admission_count);
}

//  inproc check: verify attach target, grow-while-blocked (exact fill ->
//  record credit wait), and shrink on inproc:// in one context.
void test_inproc_attach_grow_and_shrink ()
{
    const uint64_t small_target = 64ull * kib;
    const uint64_t grown_target = 256ull * kib;
    void *ctx = track_ctx (zlink_ctx_new ());
    configure_auto_hwm_ctx (ctx, 2 * small_target);

    void *receiver = track_socket (zlink_socket (ctx, ZLINK_SOCKET_ROUTER));
    void *sender = track_socket (zlink_socket (ctx, ZLINK_SOCKET_DEALER));
    const int zero = 0;
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK,
                           zlink_set_option (receiver, ZLINK_OPT_LINGER, &zero, sizeof (zero)));
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK,
                           zlink_set_option (sender, ZLINK_OPT_LINGER, &zero, sizeof (zero)));

    void *receiver_monitor = open_ready_monitor (receiver);
    void *sender_monitor = open_ready_monitor (sender);
    const char *endpoint = "inproc://auto-hwm-inbound-writer-inproc";
    TEST_ASSERT_EQUAL_INT (ZLINK_BIND_OK, zlink_bind (receiver, endpoint));
    TEST_ASSERT_EQUAL_INT (ZLINK_CONNECT_OK, zlink_connect (sender, endpoint));
    wait_connection_ready (receiver_monitor, "receiver inproc CONNECTION_READY timed out");
    wait_connection_ready (sender_monitor, "sender inproc CONNECTION_READY timed out");
    wait_receiver_plan (ctx, receiver_monitor, 2, small_target);

    //  (a) Attach-time target on inproc.
    zlink_completion_id_t blocked_token = 0;
    const size_t initial_sent =
      send_until_blocked (sender, exact_payload_bytes, 4096, 50, &blocked_token);
    TEST_ASSERT_EQUAL_UINT64 (small_target / exact_frame_bytes, initial_sent);
    assert_inbound_bounded (ctx, receiver_monitor, small_target, exact_frame_bytes,
                            "inproc attach");

    //  (b2) Grow while blocked without receiver reading.
    const uint64_t grown_budget = 2 * grown_target;
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK,
                           zlink_ctx_set_data (ctx, ZLINK_CTX_OPT_AUTO_HWM_CORE_BUDGET_BYTES,
                                               &grown_budget, sizeof (grown_budget)));
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, zlink_ctx_auto_hwm_recalculate (ctx));
    wait_receiver_plan (ctx, receiver_monitor, 2, grown_target);

    TEST_ASSERT_TRUE_MESSAGE (wait_writable_token (sender, blocked_token, 3000),
                              "inproc sender did not wake after HWM grew while blocked");
    zlink_completion_id_t grown_token = 0;
    const size_t extra_sent =
      send_until_blocked (sender, exact_payload_bytes, 4096, 50, &grown_token);
    TEST_ASSERT_EQUAL_UINT64 ((grown_target - small_target) / exact_frame_bytes, extra_sent);
    assert_inbound_bounded (ctx, receiver_monitor, grown_target, exact_frame_bytes, "inproc grow");

    //  (b1) Shrink back to small_target, drain, and refill.
    const uint64_t shrunk_budget = 2 * small_target;
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK,
                           zlink_ctx_set_data (ctx, ZLINK_CTX_OPT_AUTO_HWM_CORE_BUDGET_BYTES,
                                               &shrunk_budget, sizeof (shrunk_budget)));
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, zlink_ctx_auto_hwm_recalculate (ctx));
    wait_receiver_plan (ctx, receiver_monitor, 2, small_target);
    TEST_ASSERT_FALSE (wait_writable_token (sender, grown_token, 50));

    const size_t expected_drained = initial_sent + extra_sent;
    const clock_type::time_point drain_deadline =
      clock_type::now () + std::chrono::seconds (5);
    size_t drained = 0;
    while (drained < expected_drained && clock_type::now () < drain_deadline) {
        const size_t n = drain_router_all (receiver);
        if (n > 0)
            drained += n;
        else
            msleep (1);
    }
    TEST_ASSERT_EQUAL_UINT64 (expected_drained, drained);
    TEST_ASSERT_TRUE (wait_writable_token (sender, grown_token, 3000));
    const size_t refilled = send_until_blocked (sender, exact_payload_bytes, 4096, 50);
    TEST_ASSERT_EQUAL_UINT64 (small_target / exact_frame_bytes, refilled);
    assert_inbound_bounded (ctx, receiver_monitor, small_target, exact_frame_bytes,
                            "inproc shrink");
}

int main ()
{
    setup_test_environment ();
    UNITY_BEGIN ();
    RUN_TEST (test_tcp_inbound_attach_target_bounds_accounted_bytes);
    RUN_TEST (test_tcp_inbound_incremental_attach_target_bounds_accounted_bytes);
    RUN_TEST (test_tcp_inbound_recalc_shrink_bounds_accounted_bytes);
    RUN_TEST (test_tcp_inbound_recalc_grow_wakes_blocked_writer);
    RUN_TEST (test_tcp_inbound_empty_queue_oversize_then_blocks);
    RUN_TEST (test_tcp_inbound_multipart_after_drained_message_oversize);
    RUN_TEST (test_tcp_inbound_data_large_tail_behind_unread_message);
    RUN_TEST (test_tcp_inbound_request_large_tail_behind_unread_message);
    RUN_TEST (test_tcp_inbound_reply_large_tail_behind_unread_message);
    RUN_TEST (test_tcp_inbound_large_event_behind_unread_event);
    RUN_TEST (test_tcp_inbound_large_tail_waits_while_earlier_message_is_unread);
    RUN_TEST (test_inproc_attach_grow_and_shrink);
    return UNITY_END ();
}
