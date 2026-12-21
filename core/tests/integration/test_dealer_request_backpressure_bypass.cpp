/* SPDX-License-Identifier: MPL-2.0 */

// Confirmation and contract tests for DEALER DONTWAIT zlink_request()
// backpressure bypass (PAUSED, HWM-full, request_full), weight=0 draining,
// per-endpoint disconnect isolation, new-connection wake, and multi-thread
// concurrent submission across multiple TCP ROUTER peers.

#include "testutil.hpp"
#include "testutil_unity.hpp"

#include <atomic>
#include <chrono>
#include <cstdio>
#include <cstring>
#include <map>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

namespace
{
void *g_monitor = NULL;
void *g_monitor_b = NULL;
void *g_poller = NULL;
}

void setUp ()
{
    setup_test_context ();
}

void tearDown ()
{
    if (g_poller) {
        zlink_poller_destroy (&g_poller);
        g_poller = NULL;
    }
    if (g_monitor) {
        zlink_close (g_monitor);
        g_monitor = NULL;
    }
    if (g_monitor_b) {
        zlink_close (g_monitor_b);
        g_monitor_b = NULL;
    }
    teardown_test_context ();
}

namespace
{
typedef std::chrono::steady_clock clock_type;
const int kWaitMs = 5000;
const uint32_t kRequestTimeoutMs = 10000;
const int kWeightA = 100;
const int kWeightB = 300;
const size_t kCorrelationSaturateBytes = 65536;

void init_part (zlink_msg_t *part_, const std::string &payload_)
{
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, zlink_msg_init_size (part_, payload_.size ()));
    if (!payload_.empty ())
        memcpy (zlink_msg_data (part_), payload_.data (), payload_.size ());
}

void assert_part_consumed (zlink_msg_t *part_)
{
    TEST_ASSERT_EQUAL_UINT64 (0, zlink_msg_size (part_));
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, zlink_msg_close (part_));
}

void init_completion (zlink_completion_t *completion_)
{
    memset (completion_, 0, sizeof (*completion_));
    completion_->struct_size = sizeof (*completion_);
}

void process_commands_public (void *socket_)
{
    if (!socket_)
        return;
    int events = 0;
    size_t size = sizeof (events);
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK,
                           zlink_get_option (socket_, ZLINK_OPT_EVENTS, &events, &size));
}

void set_int_opt (void *socket_, zlink_option_t opt_, int value_)
{
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK,
                           zlink_set_option (socket_, opt_, &value_, sizeof (value_)));
}

void set_u64_opt (void *socket_, zlink_option_t opt_, uint64_t value_)
{
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK,
                           zlink_set_option (socket_, opt_, &value_, sizeof (value_)));
}

void set_router_weight (void *router_, int weight_)
{
    TEST_ASSERT_EQUAL_INT (
      ZLINK_CONFIG_OK,
      zlink_set_router_option (router_, ZLINK_ROUTER_OPT_WEIGHT, &weight_, sizeof (weight_)));
}

bool rid_equals (const zlink_routing_id_t &rid_, const char *expected_)
{
    const size_t len = strlen (expected_);
    return rid_.size == len && memcmp (rid_.data, expected_, len) == 0;
}

struct received_req_t
{
    zlink_routing_id_t source;
    zlink_reply_token_t token;
    size_t part_count;
    std::string payload;
};

bool try_recv_router_request (void *router_, received_req_t *out_)
{
    const zlink_routing_id_t *source = NULL;
    zlink_reply_token_t token = 0;
    zlink_msg_t parts[2];
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, zlink_msg_init (&parts[0]));
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, zlink_msg_init (&parts[1]));
    size_t count = 0;
    const zlink_recv_result_t rc =
      zlink_router_recv (router_, &source, &token, parts, 2, &count, ZLINK_RECV_FLAGS_DONTWAIT);
    if (rc == ZLINK_RECV_NO_DATA) {
        TEST_ASSERT_EQUAL_INT (EAGAIN, zlink_errno ());
        zlink_multipart_close (parts, 2);
        return false;
    }
    TEST_ASSERT_EQUAL_INT (ZLINK_RECV_OK, rc);
    TEST_ASSERT_NOT_NULL (source);
    TEST_ASSERT_TRUE (count == 1 || count == 2);
    if (out_) {
        out_->source = *source;
        out_->token = token;
        out_->part_count = count;
        out_->payload.assign (static_cast<const char *> (zlink_msg_data (&parts[0])),
                              zlink_msg_size (&parts[0]));
    }
    zlink_multipart_close (parts, 2);
    return true;
}

received_req_t recv_router_request (void *router_)
{
    const zlink_routing_id_t *source = NULL;
    zlink_reply_token_t token = 0;
    zlink_msg_t parts[2];
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, zlink_msg_init (&parts[0]));
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, zlink_msg_init (&parts[1]));
    size_t count = 0;
    TEST_ASSERT_EQUAL_INT (ZLINK_RECV_OK, zlink_router_recv (router_, &source, &token, parts, 2,
                                                             &count, ZLINK_RECV_FLAGS_NONE));
    TEST_ASSERT_NOT_NULL (source);
    TEST_ASSERT_NOT_EQUAL (0, token);
    TEST_ASSERT_TRUE (count == 1 || count == 2);
    received_req_t out;
    out.source = *source;
    out.token = token;
    out.part_count = count;
    out.payload.assign (static_cast<const char *> (zlink_msg_data (&parts[0])),
                        zlink_msg_size (&parts[0]));
    zlink_multipart_close (parts, 2);
    return out;
}

void send_router_reply (void *router_,
                        const received_req_t &req_,
                        const std::string &reply_payload_)
{
    zlink_msg_t part;
    init_part (&part, reply_payload_);
    TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_OK,
                           zlink_reply (router_, &req_.source, req_.token, &part, 1));
    assert_part_consumed (&part);
}

void assert_no_completion (void *dealer_)
{
    zlink_completion_t completion;
    init_completion (&completion);
    errno = 0;
    TEST_ASSERT_EQUAL_INT (ZLINK_RECV_NO_DATA,
                           zlink_completion_recv (dealer_, &completion, ZLINK_RECV_FLAGS_DONTWAIT));
    TEST_ASSERT_EQUAL_INT (EAGAIN, zlink_errno ());
    zlink_completion_close (&completion);
}

zlink_completion_t recv_completion_blocking (void *dealer_)
{
    zlink_completion_t completion;
    init_completion (&completion);
    TEST_ASSERT_EQUAL_INT (ZLINK_RECV_OK,
                           zlink_completion_recv (dealer_, &completion, ZLINK_RECV_FLAGS_NONE));
    return completion;
}

zlink_submit_result_t submit_large_request (
  void *dealer_, size_t bytes_, size_t part_count_, void *ctx_, zlink_completion_id_t *id_out_)
{
    TEST_ASSERT_TRUE (part_count_ == 1 || part_count_ == 2);
    zlink_msg_t parts[2];
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, zlink_msg_init_size (&parts[0], bytes_));
    memset (zlink_msg_data (&parts[0]), 0x5a, bytes_);
    if (part_count_ == 2)
        TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, zlink_msg_init (&parts[1]));
    const zlink_submit_result_t rc =
      zlink_request (dealer_, NULL, parts, part_count_, ZLINK_SEND_FLAGS_DONTWAIT,
                     kRequestTimeoutMs, ctx_, id_out_);
    for (size_t i = 0; i != part_count_; ++i)
        assert_part_consumed (&parts[i]);
    return rc;
}

struct two_router_fixture_t
{
    void *dealer;
    void *router_a;
    void *router_b;
    char endpoint_a[256];
    char endpoint_b[256];

    two_router_fixture_t () : dealer (NULL), router_a (NULL), router_b (NULL)
    {
        endpoint_a[0] = '\0';
        endpoint_b[0] = '\0';
    }

    void setup (bool small_hwm_b_ = false)
    {
        dealer = test_context_socket (ZLINK_SOCKET_DEALER);
        router_a = test_context_socket (ZLINK_SOCKET_ROUTER);
        router_b = test_context_socket (ZLINK_SOCKET_ROUTER);
        TEST_ASSERT_NOT_NULL (dealer);
        TEST_ASSERT_NOT_NULL (router_a);
        TEST_ASSERT_NOT_NULL (router_b);

        set_int_opt (dealer, ZLINK_OPT_LINGER, 0);
        set_int_opt (router_a, ZLINK_OPT_LINGER, 0);
        set_int_opt (router_b, ZLINK_OPT_LINGER, 0);
        set_int_opt (dealer, ZLINK_OPT_RCVTIMEO, kWaitMs);
        set_int_opt (router_a, ZLINK_OPT_RCVTIMEO, kWaitMs);
        set_int_opt (router_b, ZLINK_OPT_RCVTIMEO, kWaitMs);

        TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, zlink_set_routing_id (dealer, "D", 1));
        TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, zlink_set_routing_id (router_a, "A", 1));
        TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, zlink_set_routing_id (router_b, "B", 1));

        if (small_hwm_b_) {
            set_u64_opt (dealer, ZLINK_OPT_SNDHWM, 40960u);
            set_int_opt (dealer, ZLINK_OPT_SNDBUF, 4096);
            set_u64_opt (router_b, ZLINK_OPT_RCVHWM, 4096u);
            set_int_opt (router_b, ZLINK_OPT_RCVBUF, 4096);
        }

        set_router_weight (router_a, kWeightA);
        set_router_weight (router_b, kWeightB);

        zlink_socket_monitor_open_options_t mon_opts;
        memset (&mon_opts, 0, sizeof (mon_opts));
        mon_opts.events = ZLINK_EVENT_CONNECTION_READY | ZLINK_EVENT_DISCONNECTED
                          | ZLINK_EVENT_PEER_WEIGHT_CHANGED | ZLINK_EVENT_SEND_FLOW_PAUSED
                          | ZLINK_EVENT_SEND_FLOW_RESUMED;
        g_monitor = zlink_socket_monitor_open (dealer, &mon_opts);
        TEST_ASSERT_NOT_NULL (g_monitor);

        bind_loopback_ipv4 (router_a, endpoint_a, sizeof (endpoint_a));
        bind_loopback_ipv4 (router_b, endpoint_b, sizeof (endpoint_b));
        TEST_ASSERT_EQUAL_INT (ZLINK_CONNECT_OK, zlink_connect (dealer, endpoint_a));
        TEST_ASSERT_EQUAL_INT (ZLINK_CONNECT_OK, zlink_connect (dealer, endpoint_b));

        // Initial weights (A=100, B=300) are carried in ZMP READY metadata
        // (Zlink-Weight) and applied at Application pipe attach without
        // emitting ZLINK_EVENT_PEER_WEIGHT_CHANGED.
        bool ready_a = false;
        bool ready_b = false;
        const clock_type::time_point deadline =
          clock_type::now () + std::chrono::milliseconds (kWaitMs);
        while (!(ready_a && ready_b) && clock_type::now () < deadline) {
            process_commands_public (dealer);
            process_commands_public (router_a);
            process_commands_public (router_b);
            zlink_pollitem_t item = {g_monitor, 0, ZLINK_POLLIN, 0};
            zlink_config_result_t err = ZLINK_CONFIG_OK;
            const int rc = zlink_poll (&item, 1, 20, &err);
            TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, err);
            if (rc <= 0)
                continue;
            for (;;) {
                zlink_monitor_event_t ev;
                memset (&ev, 0, sizeof (ev));
                const zlink_recv_result_t r =
                  zlink_socket_monitor_recv (g_monitor, &ev, ZLINK_RECV_FLAGS_DONTWAIT);
                if (r == ZLINK_RECV_NO_DATA)
                    break;
                TEST_ASSERT_EQUAL_INT (ZLINK_RECV_OK, r);
                if (ev.event == ZLINK_EVENT_CONNECTION_READY) {
                    if (rid_equals (ev.routing_id, "A"))
                        ready_a = true;
                    else if (rid_equals (ev.routing_id, "B"))
                        ready_b = true;
                } else if (ev.event == ZLINK_EVENT_PEER_WEIGHT_CHANGED) {
                    TEST_FAIL_MESSAGE (
                      "unexpected PEER_WEIGHT_CHANGED during initial READY attach");
                }
            }
        }
        TEST_ASSERT_TRUE_MESSAGE (ready_a, "router A did not become ready");
        TEST_ASSERT_TRUE_MESSAGE (ready_b, "router B did not become ready");
    }

    void wait_monitor_event (uint64_t expected_event_,
                             const char *peer_rid_,
                             bool check_value_ = false,
                             uint64_t expected_value_ = 0)
    {
        const clock_type::time_point deadline =
          clock_type::now () + std::chrono::milliseconds (kWaitMs);
        while (clock_type::now () < deadline) {
            process_commands_public (dealer);
            process_commands_public (router_a);
            process_commands_public (router_b);
            zlink_pollitem_t item = {g_monitor, 0, ZLINK_POLLIN, 0};
            zlink_config_result_t err = ZLINK_CONFIG_OK;
            const int rc = zlink_poll (&item, 1, 20, &err);
            TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, err);
            if (rc <= 0)
                continue;
            for (;;) {
                zlink_monitor_event_t ev;
                memset (&ev, 0, sizeof (ev));
                const zlink_recv_result_t r =
                  zlink_socket_monitor_recv (g_monitor, &ev, ZLINK_RECV_FLAGS_DONTWAIT);
                if (r == ZLINK_RECV_NO_DATA)
                    break;
                TEST_ASSERT_EQUAL_INT (ZLINK_RECV_OK, r);
                if (ev.event == expected_event_ && rid_equals (ev.routing_id, peer_rid_)
                    && (!check_value_ || ev.value == expected_value_))
                    return;
            }
        }
        TEST_FAIL_MESSAGE ("timed out waiting for expected monitor event");
    }

    void wait_flow_paused_connections (uint64_t expected_paused_)
    {
        const clock_type::time_point deadline =
          clock_type::now () + std::chrono::milliseconds (kWaitMs);
        while (clock_type::now () < deadline) {
            process_commands_public (dealer);
            process_commands_public (router_a);
            process_commands_public (router_b);
            zlink_monitor_status_t status;
            memset (&status, 0, sizeof (status));
            TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, zlink_monitor_status (g_monitor, &status));
            if (status.flow_paused_connections == expected_paused_)
                return;
            zlink_pollitem_t item = {g_monitor, 0, ZLINK_POLLIN, 0};
            zlink_config_result_t err = ZLINK_CONFIG_OK;
            (void) zlink_poll (&item, 1, 10, &err);
        }
        TEST_FAIL_MESSAGE ("timed out waiting for flow_paused_connections");
    }

    int recv_from_either (received_req_t *out_)
    {
        zlink_pollitem_t items[2] = {{router_a, 0, ZLINK_POLLIN, 0},
                                     {router_b, 0, ZLINK_POLLIN, 0}};
        const clock_type::time_point deadline =
          clock_type::now () + std::chrono::milliseconds (kWaitMs);
        while (clock_type::now () < deadline) {
            if (try_recv_router_request (router_a, out_))
                return 0;
            if (try_recv_router_request (router_b, out_))
                return 1;
            zlink_config_result_t err = ZLINK_CONFIG_OK;
            const int rc = zlink_poll (items, 2, 20, &err);
            TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, err);
            LIBZLINK_UNUSED (rc);
        }
        TEST_FAIL_MESSAGE ("timed out waiting for request on either router");
        return -1;
    }

    void assert_ratio_100_300 (int rounds_ = 40)
    {
        int count_a = 0;
        int count_b = 0;
        for (int i = 0; i != rounds_; ++i) {
            zlink_msg_t part;
            init_part (&part, "ratio");
            zlink_completion_id_t id = 0;
            int ctx = i;
            TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_OK,
                                   zlink_request (dealer, NULL, &part, 1, ZLINK_SEND_FLAGS_DONTWAIT,
                                                  kRequestTimeoutMs, &ctx, &id));
            TEST_ASSERT_NOT_EQUAL (0, id);
            assert_part_consumed (&part);

            received_req_t req;
            const int which = recv_from_either (&req);
            if (which == 0) {
                ++count_a;
                send_router_reply (router_a, req, "ok-a");
            } else {
                ++count_b;
                send_router_reply (router_b, req, "ok-b");
            }
            zlink_completion_t comp = recv_completion_blocking (dealer);
            TEST_ASSERT_EQUAL_INT (ZLINK_COMPLETION_REQUEST, comp.kind);
            TEST_ASSERT_EQUAL_UINT64 (id, comp.completion_id);
            TEST_ASSERT_EQUAL_INT (ZLINK_REQUEST_OK, comp.request_result);
            zlink_completion_close (&comp);
        }
        printf ("ratio_check rounds=%d count_a=%d count_b=%d\n", rounds_, count_a, count_b);
        fflush (stdout);
        TEST_ASSERT_EQUAL_INT (rounds_ / 4, count_a);
        TEST_ASSERT_EQUAL_INT ((rounds_ * 3) / 4, count_b);
    }

    void close ()
    {
        if (g_poller) {
            TEST_ASSERT_EQUAL_INT (ZLINK_CLOSE_OK, zlink_poller_destroy (&g_poller));
            g_poller = NULL;
        }
        if (g_monitor) {
            TEST_ASSERT_EQUAL_INT (ZLINK_CLOSE_OK, zlink_close (g_monitor));
            g_monitor = NULL;
        }
        if (dealer) {
            test_context_socket_close_zero_linger (dealer);
            dealer = NULL;
        }
        if (router_a) {
            test_context_socket_close_zero_linger (router_a);
            router_a = NULL;
        }
        if (router_b) {
            test_context_socket_close_zero_linger (router_b);
            router_b = NULL;
        }
    }
};

// While B is PAUSED, 100 zlink_request (DONTWAIT) calls are all admitted by A at once and no
// WRITABLE is emitted. After B resumes, the share returns to 100:300.
void test_dealer_request_dontwait_bypasses_paused_router ()
{
    two_router_fixture_t f;
    f.setup ();

    TEST_ASSERT_EQUAL_INT (
      ZLINK_CONFIG_OK, zlink_socket_set_receive_flow_state (f.router_b, ZLINK_RECEIVE_FLOW_PAUSED));
    f.wait_monitor_event (ZLINK_EVENT_SEND_FLOW_PAUSED, "B");
    f.wait_flow_paused_connections (1);

    const int kBatch = 100;
    std::vector<zlink_completion_id_t> ids (kBatch, 0);
    std::vector<int> contexts (kBatch, 0);
    int backpressured = 0;
    int spurious_writable = 0;

    for (int i = 0; i != kBatch; ++i) {
        contexts[i] = i + 1;
        zlink_msg_t part;
        init_part (&part, "paused-bypass");
        errno = 0;
        const zlink_submit_result_t rc =
          zlink_request (f.dealer, NULL, &part, 1, ZLINK_SEND_FLAGS_DONTWAIT, kRequestTimeoutMs,
                         &contexts[i], &ids[i]);
        assert_part_consumed (&part);
        if (rc == ZLINK_SUBMIT_BACKPRESSURED) {
            ++backpressured;
            zlink_completion_t comp;
            init_completion (&comp);
            if (zlink_completion_recv (f.dealer, &comp, ZLINK_RECV_FLAGS_DONTWAIT)
                == ZLINK_RECV_OK) {
                if (comp.kind == ZLINK_COMPLETION_WRITABLE)
                    ++spurious_writable;
                zlink_completion_close (&comp);
            }
            continue;
        }
        TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_OK, rc);
        TEST_ASSERT_NOT_EQUAL (0, ids[i]);
    }
    printf ("paused_b_batch: batch=%d backpressured=%d spurious_writable=%d\n", kBatch,
            backpressured, spurious_writable);
    fflush (stdout);
    TEST_ASSERT_EQUAL_INT_MESSAGE (
      0, backpressured, "DONTWAIT request failed with backpressure while router A was writable");
    TEST_ASSERT_EQUAL_INT_MESSAGE (
      0, spurious_writable, "spurious WRITABLE completion emitted while router A was writable");

    // All 100 must arrive at A, 0 at B.
    for (int i = 0; i != kBatch; ++i) {
        received_req_t req = recv_router_request (f.router_a);
        send_router_reply (f.router_a, req, "from-a");
    }
    received_req_t unexpected_b;
    TEST_ASSERT_FALSE (try_recv_router_request (f.router_b, &unexpected_b));

    for (int i = 0; i != kBatch; ++i) {
        zlink_completion_t comp = recv_completion_blocking (f.dealer);
        TEST_ASSERT_EQUAL_INT (ZLINK_COMPLETION_REQUEST, comp.kind);
        TEST_ASSERT_EQUAL_INT (ZLINK_REQUEST_OK, comp.request_result);
        zlink_completion_close (&comp);
    }
    assert_no_completion (f.dealer);

    // Resume B and confirm 100:300 ratio returns.
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, zlink_socket_set_receive_flow_state (
                                              f.router_b, ZLINK_RECEIVE_FLOW_RUNNING));
    f.wait_monitor_event (ZLINK_EVENT_SEND_FLOW_RESUMED, "B");
    f.wait_flow_paused_connections (0);

    f.assert_ratio_100_300 (40);
    f.close ();
}

// While B's send path (SNDHWM + TCP buffers + B RCVHWM) is full, 100 zlink_request (DONTWAIT)
// calls are all admitted by A at once and no WRITABLE is emitted. After B drains, the share
// returns to 100:300.
void test_dealer_request_dontwait_bypasses_hwm_full_router ()
{
    two_router_fixture_t f;
    f.setup (true);

    // Temporarily set A weight=0 to saturate ONLY B's outbound pipe, TCP
    // loopback buffers, and router B's RCVHWM so B stays HWM-blocked.
    set_router_weight (f.router_a, 0);
    f.wait_monitor_event (ZLINK_EVENT_PEER_WEIGHT_CHANGED, "A", true, 0);

    zlink_socket_monitor_open_options_t mon_b_opts;
    memset (&mon_b_opts, 0, sizeof (mon_b_opts));
    mon_b_opts.events = ZLINK_EVENT_CONNECTION_READY;
    g_monitor_b = zlink_socket_monitor_open (f.router_b, &mon_b_opts);
    TEST_ASSERT_NOT_NULL (g_monitor_b);

    g_poller = zlink_poller_new ();
    TEST_ASSERT_NOT_NULL (g_poller);
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK,
                           zlink_poller_add (g_poller, f.dealer, NULL, ZLINK_POLLCOMPLETION));

    // Fill B's RCVHWM, TCP buffers, and dealer's SNDHWM using the exact same
    // 256-byte frame size as the 100 requests below so B has < 1 frame of HWM
    // slack left when saturated (100 * (256 + 64) = 32000 < 40960 SNDHWM for A).
    const std::string filler (256, 'q');
    const std::string req_payload (256, 'r');
    size_t filled = 0;
    const size_t kMaxFill = 8192;
    int fill_wait_ctx = 505;
    zlink_completion_id_t fill_wait_id = 0;
    bool saturated = false;
    while (filled != kMaxFill) {
        zlink_msg_t part;
        init_part (&part, filler);
        fill_wait_id = 0;
        const zlink_submit_result_t rc =
          zlink_send (f.dealer, &part, 1, ZLINK_SEND_FLAGS_DONTWAIT, &fill_wait_ctx, &fill_wait_id);
        assert_part_consumed (&part);
        if (rc == ZLINK_SUBMIT_OK) {
            ++filled;
            continue;
        }
        TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_BACKPRESSURED, rc);
        TEST_ASSERT_NOT_EQUAL (0, fill_wait_id);

        // Wait on this single fill_wait_id until either TCP drains a frame
        // (WRITABLE wakes -> keep filling) or B's RCVHWM and dealer's SNDHWM
        // both remain saturated with no further credit wake.
        for (int wait_step = 0; wait_step != 30; ++wait_step) {
            zlink_poller_event_t ev;
            memset (&ev, 0, sizeof (ev));
            zlink_config_result_t err = ZLINK_CONFIG_OK;
            const int ready = zlink_poller_wait (g_poller, &ev, 1, 100, &err);
            TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, err);
            if (ready == 1) {
                zlink_completion_t comp = recv_completion_blocking (f.dealer);
                TEST_ASSERT_EQUAL_INT (ZLINK_COMPLETION_WRITABLE, comp.kind);
                TEST_ASSERT_EQUAL_UINT64 (fill_wait_id, comp.completion_id);
                zlink_completion_close (&comp);
                break;
            }
            process_commands_public (f.router_b);
            zlink_monitor_status_t st_d;
            zlink_monitor_status_t st_b;
            memset (&st_d, 0, sizeof (st_d));
            memset (&st_b, 0, sizeof (st_b));
            TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, zlink_monitor_status (g_monitor, &st_d));
            TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, zlink_monitor_status (g_monitor_b, &st_b));
            if (st_b.rcv_bytes_in_flight >= 3072u && st_d.snd_bytes_in_flight >= 39000u) {
                saturated = true;
                break;
            }
            if (wait_step == 29) {
                printf ("hwm_b_batch_unsat: filled=%zu st_d.snd=%llu st_b.rcv=%llu\n", filled,
                        static_cast<unsigned long long> (st_d.snd_bytes_in_flight),
                        static_cast<unsigned long long> (st_b.rcv_bytes_in_flight));
                fflush (stdout);
                TEST_FAIL_MESSAGE ("timed out saturating B RCVHWM + dealer SNDHWM");
            }
        }
        if (saturated)
            break;
    }
    TEST_ASSERT_EQUAL_INT (ZLINK_CLOSE_OK, zlink_close (g_monitor_b));
    g_monitor_b = NULL;
    TEST_ASSERT_EQUAL_INT (ZLINK_CLOSE_OK, zlink_poller_destroy (&g_poller));
    g_poller = NULL;
    TEST_ASSERT_TRUE_MESSAGE (saturated, "failed to saturate router B TCP + HWM queue");

    // Restore A weight=100 while B remains HWM-full; consume the single fill
    // wait token woken by A's weight becoming positive.
    set_router_weight (f.router_a, kWeightA);
    f.wait_monitor_event (ZLINK_EVENT_PEER_WEIGHT_CHANGED, "A", true, kWeightA);
    {
        zlink_completion_t comp = recv_completion_blocking (f.dealer);
        TEST_ASSERT_EQUAL_INT (ZLINK_COMPLETION_WRITABLE, comp.kind);
        TEST_ASSERT_EQUAL_UINT64 (fill_wait_id, comp.completion_id);
        zlink_completion_close (&comp);
    }
    assert_no_completion (f.dealer);

    const int kBatch = 100;
    std::vector<zlink_completion_id_t> ids (kBatch, 0);
    std::vector<int> contexts (kBatch, 0);
    int backpressured = 0;
    int spurious_writable = 0;

    for (int i = 0; i != kBatch; ++i) {
        contexts[i] = i + 1;
        zlink_msg_t part;
        init_part (&part, req_payload);
        errno = 0;
        const zlink_submit_result_t rc =
          zlink_request (f.dealer, NULL, &part, 1, ZLINK_SEND_FLAGS_DONTWAIT, kRequestTimeoutMs,
                         &contexts[i], &ids[i]);
        assert_part_consumed (&part);
        if (rc == ZLINK_SUBMIT_BACKPRESSURED) {
            ++backpressured;
            zlink_completion_t comp;
            init_completion (&comp);
            if (zlink_completion_recv (f.dealer, &comp, ZLINK_RECV_FLAGS_DONTWAIT)
                == ZLINK_RECV_OK) {
                if (comp.kind == ZLINK_COMPLETION_WRITABLE)
                    ++spurious_writable;
                zlink_completion_close (&comp);
            }
            continue;
        }
        TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_OK, rc);
        TEST_ASSERT_NOT_EQUAL (0, ids[i]);
    }
    printf ("hwm_b_batch: filled=%zu batch=%d backpressured=%d "
            "spurious_writable=%d\n",
            filled, kBatch, backpressured, spurious_writable);
    fflush (stdout);
    TEST_ASSERT_EQUAL_INT_MESSAGE (0, backpressured,
                                   "DONTWAIT request hit backpressure while router A had HWM room");
    TEST_ASSERT_EQUAL_INT_MESSAGE (0, spurious_writable,
                                   "spurious WRITABLE emitted while router A had HWM room");

    for (int i = 0; i != kBatch; ++i) {
        received_req_t req = recv_router_request (f.router_a);
        send_router_reply (f.router_a, req, "from-a");
    }
    for (int i = 0; i != kBatch; ++i) {
        zlink_completion_t comp = recv_completion_blocking (f.dealer);
        TEST_ASSERT_EQUAL_INT (ZLINK_COMPLETION_REQUEST, comp.kind);
        TEST_ASSERT_EQUAL_INT (ZLINK_REQUEST_OK, comp.request_result);
        zlink_completion_close (&comp);
    }
    assert_no_completion (f.dealer);

    // Drain all filler DATA frames from B.
    for (size_t i = 0; i != filled; ++i) {
        const zlink_routing_id_t *source = NULL;
        zlink_reply_token_t token = 0;
        zlink_msg_t part;
        TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, zlink_msg_init (&part));
        size_t count = 0;
        TEST_ASSERT_EQUAL_INT (ZLINK_RECV_OK, zlink_router_recv (f.router_b, &source, &token, &part,
                                                                 1, &count, ZLINK_RECV_FLAGS_NONE));
        TEST_ASSERT_EQUAL_UINT64 (0, token);
        TEST_ASSERT_EQUAL_UINT64 (filler.size (), zlink_msg_size (&part));
        TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, zlink_msg_close (&part));
    }

    // Observe B's write credit restoration without sleeping: temporarily set
    // A weight=0 and wait until B accepts one probe DATA frame.
    set_router_weight (f.router_a, 0);
    f.wait_monitor_event (ZLINK_EVENT_PEER_WEIGHT_CHANGED, "A", true, 0);
    {
        int probe_ctx = 777;
        zlink_completion_id_t wait_id = 0;
        zlink_msg_t probe;
        init_part (&probe, "probe-b");
        const zlink_submit_result_t rc =
          zlink_send (f.dealer, &probe, 1, ZLINK_SEND_FLAGS_DONTWAIT, &probe_ctx, &wait_id);
        assert_part_consumed (&probe);
        if (rc == ZLINK_SUBMIT_BACKPRESSURED) {
            TEST_ASSERT_NOT_EQUAL (0, wait_id);
            zlink_completion_t comp = recv_completion_blocking (f.dealer);
            TEST_ASSERT_EQUAL_INT (ZLINK_COMPLETION_WRITABLE, comp.kind);
            TEST_ASSERT_EQUAL_UINT64 (wait_id, comp.completion_id);
            TEST_ASSERT_EQUAL_INT (ZLINK_SEND_ADMITTED, comp.send_result);
            zlink_completion_close (&comp);

            init_part (&probe, "probe-b");
            TEST_ASSERT_EQUAL_INT (
              ZLINK_SUBMIT_OK,
              zlink_send (f.dealer, &probe, 1, ZLINK_SEND_FLAGS_DONTWAIT, NULL, NULL));
            assert_part_consumed (&probe);
        } else {
            TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_OK, rc);
        }
        const zlink_routing_id_t *source = NULL;
        zlink_reply_token_t token = 0;
        zlink_msg_t recv_probe;
        TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, zlink_msg_init (&recv_probe));
        size_t count = 0;
        TEST_ASSERT_EQUAL_INT (ZLINK_RECV_OK,
                               zlink_router_recv (f.router_b, &source, &token, &recv_probe, 1,
                                                  &count, ZLINK_RECV_FLAGS_NONE));
        TEST_ASSERT_EQUAL_UINT64 (0, token);
        TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, zlink_msg_close (&recv_probe));
    }
    set_router_weight (f.router_a, kWeightA);
    f.wait_monitor_event (ZLINK_EVENT_PEER_WEIGHT_CHANGED, "A", true, kWeightA);

    f.assert_ratio_100_300 (40);
    f.close ();
}

// With unanswered requests on B, setting its weight to 0 sends every new request to A, and all
// earlier requests on B still get their replies.
void test_dealer_request_weight_zero_drains_inflight_replies ()
{
    two_router_fixture_t f;
    f.setup ();

    const int kInitial = 8;
    std::map<std::string, zlink_completion_id_t> expected_ids;
    std::vector<received_req_t> held_a;
    std::vector<received_req_t> held_b;

    for (int i = 0; i != kInitial; ++i) {
        char buf[32];
        snprintf (buf, sizeof (buf), "init-%d", i);
        zlink_msg_t part;
        init_part (&part, buf);
        zlink_completion_id_t id = 0;
        TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_OK,
                               zlink_request (f.dealer, NULL, &part, 1, ZLINK_SEND_FLAGS_DONTWAIT,
                                              kRequestTimeoutMs, NULL, &id));
        TEST_ASSERT_NOT_EQUAL (0, id);
        assert_part_consumed (&part);
        expected_ids[buf] = id;

        received_req_t req;
        const int which = f.recv_from_either (&req);
        if (which == 0)
            held_a.push_back (req);
        else
            held_b.push_back (req);
    }
    TEST_ASSERT_EQUAL_UINT64 (2, held_a.size ());
    TEST_ASSERT_EQUAL_UINT64 (6, held_b.size ());

    for (size_t i = 0; i != held_a.size (); ++i) {
        send_router_reply (f.router_a, held_a[i], "reply-" + held_a[i].payload);
        zlink_completion_t comp = recv_completion_blocking (f.dealer);
        TEST_ASSERT_EQUAL_INT (ZLINK_COMPLETION_REQUEST, comp.kind);
        TEST_ASSERT_EQUAL_UINT64 (expected_ids[held_a[i].payload], comp.completion_id);
        TEST_ASSERT_EQUAL_INT (ZLINK_REQUEST_OK, comp.request_result);
        zlink_completion_close (&comp);
    }

    // Set B weight = 0 while B still has 6 unanswered requests.
    set_router_weight (f.router_b, 0);
    f.wait_monitor_event (ZLINK_EVENT_PEER_WEIGHT_CHANGED, "B", true, 0);

    // 20 new requests must all go to A, 0 to B.
    const int kAfterDrain = 20;
    for (int i = 0; i != kAfterDrain; ++i) {
        zlink_msg_t part;
        init_part (&part, "after-w0");
        zlink_completion_id_t id = 0;
        TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_OK,
                               zlink_request (f.dealer, NULL, &part, 1, ZLINK_SEND_FLAGS_DONTWAIT,
                                              kRequestTimeoutMs, NULL, &id));
        TEST_ASSERT_NOT_EQUAL (0, id);
        assert_part_consumed (&part);

        received_req_t req = recv_router_request (f.router_a);
        TEST_ASSERT_EQUAL_STRING ("after-w0", req.payload.c_str ());
        send_router_reply (f.router_a, req, "ok-a");

        zlink_completion_t comp = recv_completion_blocking (f.dealer);
        TEST_ASSERT_EQUAL_INT (ZLINK_COMPLETION_REQUEST, comp.kind);
        TEST_ASSERT_EQUAL_UINT64 (id, comp.completion_id);
        TEST_ASSERT_EQUAL_INT (ZLINK_REQUEST_OK, comp.request_result);
        zlink_completion_close (&comp);
    }
    received_req_t unexpected_b;
    TEST_ASSERT_FALSE (try_recv_router_request (f.router_b, &unexpected_b));

    // Now B replies to all 6 earlier requests; all 6 must arrive with OK.
    std::map<zlink_completion_id_t, std::string> expected_b_replies;
    for (size_t i = 0; i != held_b.size (); ++i) {
        const std::string reply_body = "reply-b-" + held_b[i].payload;
        expected_b_replies[expected_ids[held_b[i].payload]] = reply_body;
        send_router_reply (f.router_b, held_b[i], reply_body);
    }
    for (size_t i = 0; i != held_b.size (); ++i) {
        zlink_completion_t comp = recv_completion_blocking (f.dealer);
        TEST_ASSERT_EQUAL_INT (ZLINK_COMPLETION_REQUEST, comp.kind);
        TEST_ASSERT_EQUAL_INT (ZLINK_REQUEST_OK, comp.request_result);
        TEST_ASSERT_EQUAL_UINT64 (1, comp.reply_part_count);
        std::map<zlink_completion_id_t, std::string>::iterator it =
          expected_b_replies.find (comp.completion_id);
        TEST_ASSERT_TRUE (it != expected_b_replies.end ());
        const std::string got (static_cast<const char *> (zlink_msg_data (&comp.reply_parts[0])),
                               zlink_msg_size (&comp.reply_parts[0]));
        TEST_ASSERT_EQUAL_STRING (it->second.c_str (), got.c_str ());
        expected_b_replies.erase (it);
        zlink_completion_close (&comp);
    }
    TEST_ASSERT_TRUE (expected_b_replies.empty ());
    assert_no_completion (f.dealer);
    f.close ();
}

// With requests pending on A and B and a parked wait token, zlink_disconnect (B) ends only the
// requests on B; the requests on A and the wait token are unaffected.
void test_dealer_disconnect_b_preserves_a_requests_and_wait_token ()
{
    two_router_fixture_t f;
    f.setup ();

    const int kInitial = 8;
    std::map<zlink_completion_id_t, std::string> ids_a;
    std::map<zlink_completion_id_t, std::string> ids_b;
    std::vector<received_req_t> held_a;
    std::vector<received_req_t> held_b;

    for (int i = 0; i != kInitial; ++i) {
        char buf[32];
        snprintf (buf, sizeof (buf), "inflight-%d", i);
        zlink_msg_t part;
        init_part (&part, buf);
        zlink_completion_id_t id = 0;
        TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_OK,
                               zlink_request (f.dealer, NULL, &part, 1, ZLINK_SEND_FLAGS_DONTWAIT,
                                              kRequestTimeoutMs, NULL, &id));
        TEST_ASSERT_NOT_EQUAL (0, id);
        assert_part_consumed (&part);

        received_req_t req;
        const int which = f.recv_from_either (&req);
        if (which == 0) {
            ids_a[id] = buf;
            held_a.push_back (req);
        } else {
            ids_b[id] = buf;
            held_b.push_back (req);
        }
    }
    TEST_ASSERT_EQUAL_UINT64 (2, held_a.size ());
    TEST_ASSERT_EQUAL_UINT64 (6, held_b.size ());

    // Pause both A and B so DEALER parks a WRITABLE wait token.
    TEST_ASSERT_EQUAL_INT (
      ZLINK_CONFIG_OK, zlink_socket_set_receive_flow_state (f.router_a, ZLINK_RECEIVE_FLOW_PAUSED));
    TEST_ASSERT_EQUAL_INT (
      ZLINK_CONFIG_OK, zlink_socket_set_receive_flow_state (f.router_b, ZLINK_RECEIVE_FLOW_PAUSED));
    f.wait_flow_paused_connections (2);

    int wait_ctx = 999;
    zlink_completion_id_t wait_id = 0;
    {
        zlink_msg_t part;
        init_part (&part, "parked-wait");
        errno = 0;
        TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_BACKPRESSURED,
                               zlink_request (f.dealer, NULL, &part, 1, ZLINK_SEND_FLAGS_DONTWAIT,
                                              kRequestTimeoutMs, &wait_ctx, &wait_id));
        TEST_ASSERT_EQUAL_INT (EAGAIN, zlink_errno ());
        TEST_ASSERT_NOT_EQUAL (0, wait_id);
        assert_part_consumed (&part);
    }
    assert_no_completion (f.dealer);

    // Disconnect B explicitly: only B's 6 requests must terminate with
    // ZLINK_REQUEST_NOT_FOUND; A's 2 requests and wait_id must remain intact.
    TEST_ASSERT_EQUAL_INT (ZLINK_CONNECT_OK, zlink_disconnect (f.dealer, f.endpoint_b));

    for (size_t i = 0; i != held_b.size (); ++i) {
        zlink_completion_t comp = recv_completion_blocking (f.dealer);
        TEST_ASSERT_EQUAL_INT (ZLINK_COMPLETION_REQUEST, comp.kind);
        TEST_ASSERT_EQUAL_INT (ZLINK_REQUEST_NOT_FOUND, comp.request_result);
        std::map<zlink_completion_id_t, std::string>::iterator it = ids_b.find (comp.completion_id);
        TEST_ASSERT_TRUE_MESSAGE (it != ids_b.end (),
                                  "disconnect(B) completed a non-B request or wait token");
        ids_b.erase (it);
        zlink_completion_close (&comp);
    }
    TEST_ASSERT_TRUE (ids_b.empty ());
    f.wait_monitor_event (ZLINK_EVENT_DISCONNECTED, "B");
    assert_no_completion (f.dealer);

    // Resume A: the preserved wait_id wakes with WRITABLE ADMITTED.
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, zlink_socket_set_receive_flow_state (
                                              f.router_a, ZLINK_RECEIVE_FLOW_RUNNING));
    f.wait_monitor_event (ZLINK_EVENT_SEND_FLOW_RESUMED, "A");
    {
        zlink_completion_t comp = recv_completion_blocking (f.dealer);
        TEST_ASSERT_EQUAL_INT (ZLINK_COMPLETION_WRITABLE, comp.kind);
        TEST_ASSERT_EQUAL_UINT64 (wait_id, comp.completion_id);
        TEST_ASSERT_EQUAL_PTR (&wait_ctx, comp.user_context);
        TEST_ASSERT_EQUAL_INT (ZLINK_SEND_ADMITTED, comp.send_result);
        TEST_ASSERT_EQUAL_INT (0, comp.send_terminal_errno);
        zlink_completion_close (&comp);
    }

    // A replies to its 2 earlier requests; both must succeed.
    for (size_t i = 0; i != held_a.size (); ++i)
        send_router_reply (f.router_a, held_a[i], "reply-a-" + held_a[i].payload);
    for (size_t i = 0; i != held_a.size (); ++i) {
        zlink_completion_t comp = recv_completion_blocking (f.dealer);
        TEST_ASSERT_EQUAL_INT (ZLINK_COMPLETION_REQUEST, comp.kind);
        TEST_ASSERT_EQUAL_INT (ZLINK_REQUEST_OK, comp.request_result);
        std::map<zlink_completion_id_t, std::string>::iterator it = ids_a.find (comp.completion_id);
        TEST_ASSERT_TRUE (it != ids_a.end ());
        ids_a.erase (it);
        zlink_completion_close (&comp);
    }
    TEST_ASSERT_TRUE (ids_a.empty ());
    assert_no_completion (f.dealer);
    f.close ();
}

// Single and multipart requests both skip a pipe at its request limit (B) and go to A. A token
// parked while both are blocked wakes when A opens, and the share returns to 100:300 after B
// replies.
void test_dealer_request_dontwait_bypasses_request_full_router ()
{
    two_router_fixture_t f;
    f.setup ();

    // Temporarily disable A to saturate ONLY B's request correlation budget.
    set_router_weight (f.router_a, 0);
    f.wait_monitor_event (ZLINK_EVENT_PEER_WEIGHT_CHANGED, "A", true, 0);

    int held_b_ctx = 10;
    zlink_completion_id_t held_b_id = 0;
    TEST_ASSERT_EQUAL_INT (
      ZLINK_SUBMIT_OK,
      submit_large_request (f.dealer, kCorrelationSaturateBytes, 2, &held_b_ctx, &held_b_id));
    TEST_ASSERT_NOT_EQUAL (0, held_b_id);
    received_req_t held_b_req = recv_router_request (f.router_b);
    TEST_ASSERT_EQUAL_UINT64 (2, held_b_req.part_count);

    // Confirm B is request_full: a second 64KB request parks in
    // correlation_waits with no spurious WRITABLE.
    int wait_ctx = 20;
    zlink_completion_id_t wait_id = 0;
    TEST_ASSERT_EQUAL_INT (
      ZLINK_SUBMIT_BACKPRESSURED,
      submit_large_request (f.dealer, kCorrelationSaturateBytes, 2, &wait_ctx, &wait_id));
    TEST_ASSERT_EQUAL_INT (EAGAIN, zlink_errno ());
    TEST_ASSERT_NOT_EQUAL (0, wait_id);
    assert_no_completion (f.dealer);

    // Restore A weight=100 while B remains request_full: the parked
    // correlation wait token must wake because A is outside its refused set.
    set_router_weight (f.router_a, kWeightA);
    f.wait_monitor_event (ZLINK_EVENT_PEER_WEIGHT_CHANGED, "A", true, kWeightA);
    {
        zlink_completion_t comp = recv_completion_blocking (f.dealer);
        TEST_ASSERT_EQUAL_INT (ZLINK_COMPLETION_WRITABLE, comp.kind);
        TEST_ASSERT_EQUAL_UINT64 (wait_id, comp.completion_id);
        TEST_ASSERT_EQUAL_PTR (&wait_ctx, comp.user_context);
        TEST_ASSERT_EQUAL_INT (ZLINK_SEND_ADMITTED, comp.send_result);
        zlink_completion_close (&comp);
    }
    assert_no_completion (f.dealer);

    // Now submit 20 requests (alternating 1-part and 2-part 64KB) while B is
    // still request_full. Every one must skip B and go straight to A.
    const int kRounds = 20;
    for (int i = 0; i != kRounds; ++i) {
        const size_t parts = (i % 2 == 0) ? 1u : 2u;
        int ctx = 100 + i;
        zlink_completion_id_t id = 0;
        TEST_ASSERT_EQUAL_INT (
          ZLINK_SUBMIT_OK,
          submit_large_request (f.dealer, kCorrelationSaturateBytes, parts, &ctx, &id));
        TEST_ASSERT_NOT_EQUAL (0, id);

        received_req_t req = recv_router_request (f.router_a);
        TEST_ASSERT_EQUAL_UINT64 (parts, req.part_count);
        send_router_reply (f.router_a, req, "ok-a");

        zlink_completion_t comp = recv_completion_blocking (f.dealer);
        TEST_ASSERT_EQUAL_INT (ZLINK_COMPLETION_REQUEST, comp.kind);
        TEST_ASSERT_EQUAL_UINT64 (id, comp.completion_id);
        TEST_ASSERT_EQUAL_PTR (&ctx, comp.user_context);
        TEST_ASSERT_EQUAL_INT (ZLINK_REQUEST_OK, comp.request_result);
        zlink_completion_close (&comp);
    }
    received_req_t unexpected_b;
    TEST_ASSERT_FALSE (try_recv_router_request (f.router_b, &unexpected_b));

    // Release B's held request and verify 100:300 ratio returns.
    send_router_reply (f.router_b, held_b_req, "ok-b");
    {
        zlink_completion_t comp = recv_completion_blocking (f.dealer);
        TEST_ASSERT_EQUAL_INT (ZLINK_COMPLETION_REQUEST, comp.kind);
        TEST_ASSERT_EQUAL_UINT64 (held_b_id, comp.completion_id);
        TEST_ASSERT_EQUAL_PTR (&held_b_ctx, comp.user_context);
        TEST_ASSERT_EQUAL_INT (ZLINK_REQUEST_OK, comp.request_result);
        zlink_completion_close (&comp);
    }
    assert_no_completion (f.dealer);
    f.assert_ratio_100_300 (40);
    f.close ();
}

// A ROUTER that connects while requests are parked wakes tokens blocked by HWM or PAUSE and
// tokens blocked by the request limit; the retry is admitted by the new ROUTER.
void test_dealer_request_dontwait_wait_wakes_on_new_router_connect ()
{
    // Subcase A: credit wait (all current routers PAUSED) -> new router C.
    {
        void *dealer = test_context_socket (ZLINK_SOCKET_DEALER);
        void *router_b = test_context_socket (ZLINK_SOCKET_ROUTER);
        void *router_c = test_context_socket (ZLINK_SOCKET_ROUTER);
        set_int_opt (dealer, ZLINK_OPT_LINGER, 0);
        set_int_opt (router_b, ZLINK_OPT_LINGER, 0);
        set_int_opt (router_c, ZLINK_OPT_LINGER, 0);
        set_int_opt (dealer, ZLINK_OPT_RCVTIMEO, kWaitMs);
        set_int_opt (router_b, ZLINK_OPT_RCVTIMEO, kWaitMs);
        set_int_opt (router_c, ZLINK_OPT_RCVTIMEO, kWaitMs);
        TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, zlink_set_routing_id (dealer, "D1", 2));
        TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, zlink_set_routing_id (router_b, "B1", 2));
        TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, zlink_set_routing_id (router_c, "C1", 2));
        set_router_weight (router_b, kWeightB);
        set_router_weight (router_c, kWeightA);

        zlink_socket_monitor_open_options_t mon_opts;
        memset (&mon_opts, 0, sizeof (mon_opts));
        mon_opts.events = ZLINK_EVENT_CONNECTION_READY | ZLINK_EVENT_SEND_FLOW_PAUSED;
        g_monitor = zlink_socket_monitor_open (dealer, &mon_opts);
        TEST_ASSERT_NOT_NULL (g_monitor);

        char ep_b[256], ep_c[256];
        bind_loopback_ipv4 (router_b, ep_b, sizeof (ep_b));
        TEST_ASSERT_EQUAL_INT (ZLINK_CONNECT_OK, zlink_connect (dealer, ep_b));

        // Wait for B1 ready, then pause B1 and wait for PAUSED.
        bool b_ready = false;
        const clock_type::time_point dl1 = clock_type::now () + std::chrono::milliseconds (kWaitMs);
        while (!b_ready && clock_type::now () < dl1) {
            process_commands_public (dealer);
            process_commands_public (router_b);
            zlink_monitor_event_t ev;
            memset (&ev, 0, sizeof (ev));
            if (zlink_socket_monitor_recv (g_monitor, &ev, ZLINK_RECV_FLAGS_DONTWAIT)
                == ZLINK_RECV_OK) {
                if (ev.event == ZLINK_EVENT_CONNECTION_READY && rid_equals (ev.routing_id, "B1"))
                    b_ready = true;
            } else {
                zlink_pollitem_t item = {g_monitor, 0, ZLINK_POLLIN, 0};
                zlink_config_result_t err = ZLINK_CONFIG_OK;
                (void) zlink_poll (&item, 1, 20, &err);
            }
        }
        TEST_ASSERT_TRUE (b_ready);

        TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, zlink_socket_set_receive_flow_state (
                                                  router_b, ZLINK_RECEIVE_FLOW_PAUSED));
        bool b_paused = false;
        const clock_type::time_point dl2 = clock_type::now () + std::chrono::milliseconds (kWaitMs);
        while (!b_paused && clock_type::now () < dl2) {
            process_commands_public (dealer);
            process_commands_public (router_b);
            zlink_monitor_status_t st;
            memset (&st, 0, sizeof (st));
            TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, zlink_monitor_status (g_monitor, &st));
            if (st.flow_paused_connections == 1)
                b_paused = true;
            else {
                zlink_pollitem_t item = {g_monitor, 0, ZLINK_POLLIN, 0};
                zlink_config_result_t err = ZLINK_CONFIG_OK;
                (void) zlink_poll (&item, 1, 10, &err);
            }
        }
        TEST_ASSERT_TRUE (b_paused);

        // Park a DONTWAIT request wait token.
        int wait_ctx = 301;
        zlink_completion_id_t wait_id = 0;
        {
            zlink_msg_t part;
            init_part (&part, "wait-for-c1");
            TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_BACKPRESSURED,
                                   zlink_request (dealer, NULL, &part, 1, ZLINK_SEND_FLAGS_DONTWAIT,
                                                  kRequestTimeoutMs, &wait_ctx, &wait_id));
            TEST_ASSERT_NOT_EQUAL (0, wait_id);
            assert_part_consumed (&part);
        }
        assert_no_completion (dealer);

        // Connect new router C1 while waiting: wait_id must wake.
        bind_loopback_ipv4 (router_c, ep_c, sizeof (ep_c));
        TEST_ASSERT_EQUAL_INT (ZLINK_CONNECT_OK, zlink_connect (dealer, ep_c));
        {
            zlink_completion_t comp = recv_completion_blocking (dealer);
            TEST_ASSERT_EQUAL_INT (ZLINK_COMPLETION_WRITABLE, comp.kind);
            TEST_ASSERT_EQUAL_UINT64 (wait_id, comp.completion_id);
            TEST_ASSERT_EQUAL_PTR (&wait_ctx, comp.user_context);
            TEST_ASSERT_EQUAL_INT (ZLINK_SEND_ADMITTED, comp.send_result);
            zlink_completion_close (&comp);
        }

        // Resubmit: must immediately succeed to C1 (B1 stays paused).
        int req_ctx = 302;
        zlink_completion_id_t req_id = 0;
        {
            zlink_msg_t part;
            init_part (&part, "to-c1");
            TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_OK,
                                   zlink_request (dealer, NULL, &part, 1, ZLINK_SEND_FLAGS_DONTWAIT,
                                                  kRequestTimeoutMs, &req_ctx, &req_id));
            TEST_ASSERT_NOT_EQUAL (0, req_id);
            assert_part_consumed (&part);
        }
        received_req_t req = recv_router_request (router_c);
        TEST_ASSERT_EQUAL_STRING ("to-c1", req.payload.c_str ());
        send_router_reply (router_c, req, "from-c1");
        {
            zlink_completion_t comp = recv_completion_blocking (dealer);
            TEST_ASSERT_EQUAL_INT (ZLINK_COMPLETION_REQUEST, comp.kind);
            TEST_ASSERT_EQUAL_UINT64 (req_id, comp.completion_id);
            TEST_ASSERT_EQUAL_INT (ZLINK_REQUEST_OK, comp.request_result);
            zlink_completion_close (&comp);
        }
        received_req_t unexpected_b;
        TEST_ASSERT_FALSE (try_recv_router_request (router_b, &unexpected_b));

        TEST_ASSERT_EQUAL_INT (ZLINK_CLOSE_OK, zlink_close (g_monitor));
        g_monitor = NULL;
        test_context_socket_close_zero_linger (dealer);
        test_context_socket_close_zero_linger (router_b);
        test_context_socket_close_zero_linger (router_c);
    }

    // Subcase B: correlation wait (B is request_full) -> new router C connects.
    {
        void *dealer = test_context_socket (ZLINK_SOCKET_DEALER);
        void *router_b = test_context_socket (ZLINK_SOCKET_ROUTER);
        void *router_c = test_context_socket (ZLINK_SOCKET_ROUTER);
        set_int_opt (dealer, ZLINK_OPT_LINGER, 0);
        set_int_opt (router_b, ZLINK_OPT_LINGER, 0);
        set_int_opt (router_c, ZLINK_OPT_LINGER, 0);
        set_int_opt (dealer, ZLINK_OPT_RCVTIMEO, kWaitMs);
        set_int_opt (router_b, ZLINK_OPT_RCVTIMEO, kWaitMs);
        set_int_opt (router_c, ZLINK_OPT_RCVTIMEO, kWaitMs);
        TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, zlink_set_routing_id (dealer, "D2", 2));
        TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, zlink_set_routing_id (router_b, "B2", 2));
        TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, zlink_set_routing_id (router_c, "C2", 2));
        set_router_weight (router_b, kWeightB);
        set_router_weight (router_c, kWeightA);

        zlink_socket_monitor_open_options_t mon_opts;
        memset (&mon_opts, 0, sizeof (mon_opts));
        mon_opts.events = ZLINK_EVENT_CONNECTION_READY;
        g_monitor = zlink_socket_monitor_open (dealer, &mon_opts);
        TEST_ASSERT_NOT_NULL (g_monitor);

        char ep_b[256], ep_c[256];
        bind_loopback_ipv4 (router_b, ep_b, sizeof (ep_b));
        TEST_ASSERT_EQUAL_INT (ZLINK_CONNECT_OK, zlink_connect (dealer, ep_b));

        bool b_ready = false;
        const clock_type::time_point dl1 = clock_type::now () + std::chrono::milliseconds (kWaitMs);
        while (!b_ready && clock_type::now () < dl1) {
            process_commands_public (dealer);
            process_commands_public (router_b);
            zlink_monitor_event_t ev;
            memset (&ev, 0, sizeof (ev));
            if (zlink_socket_monitor_recv (g_monitor, &ev, ZLINK_RECV_FLAGS_DONTWAIT)
                == ZLINK_RECV_OK) {
                if (ev.event == ZLINK_EVENT_CONNECTION_READY && rid_equals (ev.routing_id, "B2"))
                    b_ready = true;
            } else {
                zlink_pollitem_t item = {g_monitor, 0, ZLINK_POLLIN, 0};
                zlink_config_result_t err = ZLINK_CONFIG_OK;
                (void) zlink_poll (&item, 1, 20, &err);
            }
        }
        TEST_ASSERT_TRUE (b_ready);

        // Saturate B2's request correlation budget.
        int held_ctx = 401;
        zlink_completion_id_t held_id = 0;
        TEST_ASSERT_EQUAL_INT (
          ZLINK_SUBMIT_OK,
          submit_large_request (dealer, kCorrelationSaturateBytes, 2, &held_ctx, &held_id));
        received_req_t held_req = recv_router_request (router_b);

        // Park a 2nd 64KB request in correlation_waits.
        int wait_ctx = 402;
        zlink_completion_id_t wait_id = 0;
        TEST_ASSERT_EQUAL_INT (
          ZLINK_SUBMIT_BACKPRESSURED,
          submit_large_request (dealer, kCorrelationSaturateBytes, 2, &wait_ctx, &wait_id));
        TEST_ASSERT_NOT_EQUAL (0, wait_id);
        assert_no_completion (dealer);

        // Connect new router C2 while B2 stays request_full: wait_id must wake.
        bind_loopback_ipv4 (router_c, ep_c, sizeof (ep_c));
        TEST_ASSERT_EQUAL_INT (ZLINK_CONNECT_OK, zlink_connect (dealer, ep_c));
        {
            zlink_completion_t comp = recv_completion_blocking (dealer);
            TEST_ASSERT_EQUAL_INT (ZLINK_COMPLETION_WRITABLE, comp.kind);
            TEST_ASSERT_EQUAL_UINT64 (wait_id, comp.completion_id);
            TEST_ASSERT_EQUAL_PTR (&wait_ctx, comp.user_context);
            TEST_ASSERT_EQUAL_INT (ZLINK_SEND_ADMITTED, comp.send_result);
            zlink_completion_close (&comp);
        }

        // Resubmit: must skip request_full B2 and go straight to C2.
        int req_ctx = 403;
        zlink_completion_id_t req_id = 0;
        TEST_ASSERT_EQUAL_INT (
          ZLINK_SUBMIT_OK,
          submit_large_request (dealer, kCorrelationSaturateBytes, 2, &req_ctx, &req_id));
        received_req_t c_req = recv_router_request (router_c);
        send_router_reply (router_c, c_req, "from-c2");
        {
            zlink_completion_t comp = recv_completion_blocking (dealer);
            TEST_ASSERT_EQUAL_INT (ZLINK_COMPLETION_REQUEST, comp.kind);
            TEST_ASSERT_EQUAL_UINT64 (req_id, comp.completion_id);
            TEST_ASSERT_EQUAL_INT (ZLINK_REQUEST_OK, comp.request_result);
            zlink_completion_close (&comp);
        }

        send_router_reply (router_b, held_req, "from-b2");
        {
            zlink_completion_t comp = recv_completion_blocking (dealer);
            TEST_ASSERT_EQUAL_INT (ZLINK_COMPLETION_REQUEST, comp.kind);
            TEST_ASSERT_EQUAL_UINT64 (held_id, comp.completion_id);
            TEST_ASSERT_EQUAL_INT (ZLINK_REQUEST_OK, comp.request_result);
            zlink_completion_close (&comp);
        }

        TEST_ASSERT_EQUAL_INT (ZLINK_CLOSE_OK, zlink_close (g_monitor));
        g_monitor = NULL;
        test_context_socket_close_zero_linger (dealer);
        test_context_socket_close_zero_linger (router_b);
        test_context_socket_close_zero_linger (router_c);
    }
}

// Several threads call zlink_request (DONTWAIT) at once.
// (1) While B is PAUSED all are admitted by A; after B returns, four threads submitting together
//     keep the exact 100:300 share.
// (2) Tokens registered concurrently all get WRITABLE, in registration order.
void test_dealer_request_dontwait_multithread_ratio_and_writable_order ()
{
    two_router_fixture_t f;
    f.setup ();

    const int kThreads = 4;
    const int kPausedPerThread = 25;   // 100 total
    const int kRunningPerThread = 100; // 400 total (100 A : 300 B)
    const int kWaitPerThread = 4;      // 16 total

    // Phase 1a: B PAUSED, 4 threads submit 100 total concurrently.
    TEST_ASSERT_EQUAL_INT (
      ZLINK_CONFIG_OK, zlink_socket_set_receive_flow_state (f.router_b, ZLINK_RECEIVE_FLOW_PAUSED));
    f.wait_monitor_event (ZLINK_EVENT_SEND_FLOW_PAUSED, "B");
    f.wait_flow_paused_connections (1);

    {
        std::atomic<int> ready_threads (0);
        std::atomic<bool> go (false);
        std::atomic<int> ok_count (0);
        std::atomic<int> bp_count (0);
        std::atomic<int> other_err (0);
        std::atomic<int> a_recv (0);
        std::atomic<int> b_recv (0);
        std::atomic<bool> stop_responders (false);

        std::thread responder_a ([&] {
            while (!stop_responders.load (std::memory_order_acquire)) {
                const zlink_routing_id_t *source = NULL;
                zlink_reply_token_t token = 0;
                zlink_msg_t part;
                if (zlink_msg_init (&part) != ZLINK_CONFIG_OK)
                    break;
                size_t count = 0;
                const zlink_recv_result_t rc = zlink_router_recv (
                  f.router_a, &source, &token, &part, 1, &count, ZLINK_RECV_FLAGS_DONTWAIT);
                zlink_msg_close (&part);
                if (rc == ZLINK_RECV_OK && source && token != 0) {
                    zlink_msg_t rep;
                    if (zlink_msg_init_size (&rep, 1) == ZLINK_CONFIG_OK) {
                        memcpy (zlink_msg_data (&rep), "a", 1);
                        (void) zlink_reply (f.router_a, source, token, &rep, 1);
                        zlink_msg_close (&rep);
                    }
                    a_recv.fetch_add (1, std::memory_order_release);
                    continue;
                }
                zlink_pollitem_t item = {f.router_a, 0, ZLINK_POLLIN, 0};
                zlink_config_result_t err = ZLINK_CONFIG_OK;
                (void) zlink_poll (&item, 1, 5, &err);
            }
        });

        std::vector<std::thread> submitters;
        for (int t = 0; t != kThreads; ++t) {
            submitters.emplace_back ([&, t] {
                ready_threads.fetch_add (1, std::memory_order_acq_rel);
                while (!go.load (std::memory_order_acquire))
                    std::this_thread::yield ();
                for (int i = 0; i != kPausedPerThread; ++i) {
                    zlink_msg_t part;
                    if (zlink_msg_init_size (&part, 9) != ZLINK_CONFIG_OK) {
                        other_err.fetch_add (1, std::memory_order_relaxed);
                        continue;
                    }
                    memcpy (zlink_msg_data (&part), "mt-paused", 9);
                    zlink_completion_id_t id = 0;
                    const zlink_submit_result_t rc = zlink_request (
                      f.dealer, NULL, &part, 1, ZLINK_SEND_FLAGS_DONTWAIT, kRequestTimeoutMs,
                      reinterpret_cast<void *> (static_cast<uintptr_t> (t * 1000 + i + 1)), &id);
                    zlink_msg_close (&part);
                    if (rc == ZLINK_SUBMIT_OK && id != 0)
                        ok_count.fetch_add (1, std::memory_order_relaxed);
                    else if (rc == ZLINK_SUBMIT_BACKPRESSURED)
                        bp_count.fetch_add (1, std::memory_order_relaxed);
                    else
                        other_err.fetch_add (1, std::memory_order_relaxed);
                }
            });
        }
        while (ready_threads.load (std::memory_order_acquire) != kThreads)
            std::this_thread::yield ();
        go.store (true, std::memory_order_release);
        for (size_t i = 0; i != submitters.size (); ++i)
            submitters[i].join ();

        const int submitted_ok = ok_count.load (std::memory_order_acquire);
        int completed = 0;
        int spurious_writable = 0;
        bool recv_ok = true;
        while (completed < submitted_ok) {
            zlink_completion_t comp;
            init_completion (&comp);
            if (zlink_completion_recv (f.dealer, &comp, ZLINK_RECV_FLAGS_NONE) != ZLINK_RECV_OK) {
                zlink_completion_close (&comp);
                recv_ok = false;
                break;
            }
            if (comp.kind == ZLINK_COMPLETION_WRITABLE)
                ++spurious_writable;
            else if (comp.kind == ZLINK_COMPLETION_REQUEST
                     && comp.request_result == ZLINK_REQUEST_OK)
                ++completed;
            else
                recv_ok = false;
            zlink_completion_close (&comp);
        }
        stop_responders.store (true, std::memory_order_release);
        responder_a.join ();

        received_req_t unexpected_b;
        if (try_recv_router_request (f.router_b, &unexpected_b))
            b_recv.fetch_add (1, std::memory_order_relaxed);

        TEST_ASSERT_TRUE (recv_ok);
        TEST_ASSERT_EQUAL_INT (0, other_err.load ());
        TEST_ASSERT_EQUAL_INT (kThreads * kPausedPerThread, submitted_ok);
        TEST_ASSERT_EQUAL_INT (0, bp_count.load ());
        TEST_ASSERT_EQUAL_INT (0, spurious_writable);
        TEST_ASSERT_EQUAL_INT (kThreads * kPausedPerThread, a_recv.load ());
        TEST_ASSERT_EQUAL_INT (0, b_recv.load ());
        assert_no_completion (f.dealer);
    }

    // Phase 1b: Resume B, 4 threads concurrently submit 400 requests -> exact
    // 100:300 ratio (no lost running_value updates).
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, zlink_socket_set_receive_flow_state (
                                              f.router_b, ZLINK_RECEIVE_FLOW_RUNNING));
    f.wait_monitor_event (ZLINK_EVENT_SEND_FLOW_RESUMED, "B");
    f.wait_flow_paused_connections (0);

    {
        const int kTotal = kThreads * kRunningPerThread;
        std::atomic<int> ready_threads (0);
        std::atomic<bool> go (false);
        std::atomic<int> ok_count (0);
        std::atomic<int> a_recv (0);
        std::atomic<int> b_recv (0);
        std::atomic<bool> stop_responder (false);

        std::thread responder ([&] {
            zlink_pollitem_t items[2] = {{f.router_a, 0, ZLINK_POLLIN, 0},
                                         {f.router_b, 0, ZLINK_POLLIN, 0}};
            while (!stop_responder.load (std::memory_order_acquire)) {
                bool progressed = false;
                for (int r = 0; r != 2; ++r) {
                    void *const sock = r == 0 ? f.router_a : f.router_b;
                    for (;;) {
                        const zlink_routing_id_t *source = NULL;
                        zlink_reply_token_t token = 0;
                        zlink_msg_t part;
                        if (zlink_msg_init (&part) != ZLINK_CONFIG_OK)
                            break;
                        size_t count = 0;
                        const zlink_recv_result_t rc = zlink_router_recv (
                          sock, &source, &token, &part, 1, &count, ZLINK_RECV_FLAGS_DONTWAIT);
                        zlink_msg_close (&part);
                        if (rc != ZLINK_RECV_OK)
                            break;
                        if (source && token != 0) {
                            zlink_msg_t rep;
                            if (zlink_msg_init_size (&rep, 1) == ZLINK_CONFIG_OK) {
                                memcpy (zlink_msg_data (&rep), r == 0 ? "a" : "b", 1);
                                (void) zlink_reply (sock, source, token, &rep, 1);
                                zlink_msg_close (&rep);
                            }
                            if (r == 0)
                                a_recv.fetch_add (1, std::memory_order_relaxed);
                            else
                                b_recv.fetch_add (1, std::memory_order_relaxed);
                        }
                        progressed = true;
                    }
                }
                if (!progressed) {
                    zlink_config_result_t err = ZLINK_CONFIG_OK;
                    (void) zlink_poll (items, 2, 5, &err);
                }
            }
        });

        std::vector<std::thread> submitters;
        for (int t = 0; t != kThreads; ++t) {
            submitters.emplace_back ([&] {
                ready_threads.fetch_add (1, std::memory_order_acq_rel);
                while (!go.load (std::memory_order_acquire))
                    std::this_thread::yield ();
                for (int i = 0; i != kRunningPerThread; ++i) {
                    zlink_msg_t part;
                    if (zlink_msg_init_size (&part, 10) != ZLINK_CONFIG_OK)
                        continue;
                    memcpy (zlink_msg_data (&part), "mt-running", 10);
                    zlink_completion_id_t id = 0;
                    const zlink_submit_result_t rc =
                      zlink_request (f.dealer, NULL, &part, 1, ZLINK_SEND_FLAGS_DONTWAIT,
                                     kRequestTimeoutMs, NULL, &id);
                    zlink_msg_close (&part);
                    if (rc == ZLINK_SUBMIT_OK && id != 0)
                        ok_count.fetch_add (1, std::memory_order_relaxed);
                }
            });
        }
        while (ready_threads.load (std::memory_order_acquire) != kThreads)
            std::this_thread::yield ();
        go.store (true, std::memory_order_release);
        for (size_t i = 0; i != submitters.size (); ++i)
            submitters[i].join ();

        const int submitted_ok = ok_count.load (std::memory_order_acquire);
        bool recv_ok = true;
        for (int i = 0; i != submitted_ok; ++i) {
            zlink_completion_t comp;
            init_completion (&comp);
            if (zlink_completion_recv (f.dealer, &comp, ZLINK_RECV_FLAGS_NONE) != ZLINK_RECV_OK
                || comp.kind != ZLINK_COMPLETION_REQUEST || comp.request_result != ZLINK_REQUEST_OK)
                recv_ok = false;
            zlink_completion_close (&comp);
        }
        stop_responder.store (true, std::memory_order_release);
        responder.join ();

        printf ("mt_ratio total=%d ok=%d a_recv=%d b_recv=%d\n", kTotal, submitted_ok,
                a_recv.load (), b_recv.load ());
        fflush (stdout);
        TEST_ASSERT_TRUE (recv_ok);
        TEST_ASSERT_EQUAL_INT (kTotal, submitted_ok);
        TEST_ASSERT_EQUAL_INT (kTotal / 4, a_recv.load ());
        TEST_ASSERT_EQUAL_INT ((kTotal * 3) / 4, b_recv.load ());
        assert_no_completion (f.dealer);
    }

    // Phase 2: Pause both A & B, 4 threads concurrently park 16 wait tokens ->
    // resume A -> all 16 wake with WRITABLE in strict FIFO completion_id order.
    TEST_ASSERT_EQUAL_INT (
      ZLINK_CONFIG_OK, zlink_socket_set_receive_flow_state (f.router_a, ZLINK_RECEIVE_FLOW_PAUSED));
    TEST_ASSERT_EQUAL_INT (
      ZLINK_CONFIG_OK, zlink_socket_set_receive_flow_state (f.router_b, ZLINK_RECEIVE_FLOW_PAUSED));
    f.wait_flow_paused_connections (2);

    {
        const int kTotalWaits = kThreads * kWaitPerThread;
        std::atomic<int> ready_threads (0);
        std::atomic<bool> go (false);
        std::atomic<int> bad_submits (0);
        std::mutex map_sync;
        std::map<zlink_completion_id_t, void *> registered;

        std::vector<std::thread> submitters;
        for (int t = 0; t != kThreads; ++t) {
            submitters.emplace_back ([&, t] {
                ready_threads.fetch_add (1, std::memory_order_acq_rel);
                while (!go.load (std::memory_order_acquire))
                    std::this_thread::yield ();
                for (int i = 0; i != kWaitPerThread; ++i) {
                    void *const ctx =
                      reinterpret_cast<void *> (static_cast<uintptr_t> (0x1000 + t * 100 + i));
                    zlink_msg_t part;
                    if (zlink_msg_init_size (&part, 7) != ZLINK_CONFIG_OK) {
                        bad_submits.fetch_add (1, std::memory_order_relaxed);
                        continue;
                    }
                    memcpy (zlink_msg_data (&part), "mt-wait", 7);
                    zlink_completion_id_t id = 0;
                    const zlink_submit_result_t rc =
                      zlink_request (f.dealer, NULL, &part, 1, ZLINK_SEND_FLAGS_DONTWAIT,
                                     kRequestTimeoutMs, ctx, &id);
                    zlink_msg_close (&part);
                    if (rc != ZLINK_SUBMIT_BACKPRESSURED || id == 0) {
                        bad_submits.fetch_add (1, std::memory_order_relaxed);
                        continue;
                    }
                    std::lock_guard<std::mutex> lock (map_sync);
                    registered[id] = ctx;
                }
            });
        }
        while (ready_threads.load (std::memory_order_acquire) != kThreads)
            std::this_thread::yield ();
        go.store (true, std::memory_order_release);
        for (size_t i = 0; i != submitters.size (); ++i)
            submitters[i].join ();

        TEST_ASSERT_EQUAL_INT (0, bad_submits.load ());
        TEST_ASSERT_EQUAL_UINT64 (static_cast<size_t> (kTotalWaits), registered.size ());
        assert_no_completion (f.dealer);

        TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, zlink_socket_set_receive_flow_state (
                                                  f.router_a, ZLINK_RECEIVE_FLOW_RUNNING));
        f.wait_monitor_event (ZLINK_EVENT_SEND_FLOW_RESUMED, "A");

        zlink_completion_id_t prev_id = 0;
        for (int i = 0; i != kTotalWaits; ++i) {
            zlink_completion_t comp = recv_completion_blocking (f.dealer);
            TEST_ASSERT_EQUAL_INT (ZLINK_COMPLETION_WRITABLE, comp.kind);
            TEST_ASSERT_EQUAL_INT (ZLINK_SEND_ADMITTED, comp.send_result);
            TEST_ASSERT_EQUAL_INT (0, comp.send_terminal_errno);
            TEST_ASSERT_TRUE_MESSAGE (
              comp.completion_id > prev_id,
              "WRITABLE completions did not wake in FIFO registration order");
            prev_id = comp.completion_id;
            std::map<zlink_completion_id_t, void *>::iterator it =
              registered.find (comp.completion_id);
            TEST_ASSERT_TRUE (it != registered.end ());
            TEST_ASSERT_EQUAL_PTR (it->second, comp.user_context);
            registered.erase (it);
            zlink_completion_close (&comp);
        }
        TEST_ASSERT_TRUE (registered.empty ());
        assert_no_completion (f.dealer);
    }

    f.close ();
}

// Helper: saturate the sole active ROUTER peer's TCP + HWM path on dealer_
// (all other peers must currently have weight 0 or not be connected yet).
// Returns number of 256-byte DATA filler frames sent and leaves the final
// parked send WRITABLE wait id in wait_id_out_ (or 0 if wait_id_out_ is NULL).
size_t saturate_sole_router_hwm (void *dealer_,
                                 void *router_,
                                 void *mon_dealer_,
                                 int *wait_ctx_storage_,
                                 zlink_completion_id_t *wait_id_out_)
{
    zlink_socket_monitor_open_options_t mon_r_opts;
    memset (&mon_r_opts, 0, sizeof (mon_r_opts));
    mon_r_opts.events = ZLINK_EVENT_CONNECTION_READY;
    g_monitor_b = zlink_socket_monitor_open (router_, &mon_r_opts);
    TEST_ASSERT_NOT_NULL (g_monitor_b);

    g_poller = zlink_poller_new ();
    TEST_ASSERT_NOT_NULL (g_poller);
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK,
                           zlink_poller_add (g_poller, dealer_, NULL, ZLINK_POLLCOMPLETION));

    const std::string filler (256, 'q');
    size_t filled = 0;
    const size_t kMaxFill = 8192;
    int local_ctx = 515;
    int *const ctx_ptr = wait_ctx_storage_ ? wait_ctx_storage_ : &local_ctx;
    zlink_completion_id_t fill_wait_id = 0;
    // mon_dealer_ reports the sum of snd_bytes_in_flight across all attached
    // application pipes (socket_base_monitor.cpp:64-80). Measure the new pipe's
    // in-flight bytes above any already-saturated weight-0 peer.
    zlink_monitor_status_t st_d_init;
    memset (&st_d_init, 0, sizeof (st_d_init));
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, zlink_monitor_status (mon_dealer_, &st_d_init));
    const uint64_t baseline_snd_bytes = st_d_init.snd_bytes_in_flight;
    bool saturated = false;
    while (filled != kMaxFill) {
        zlink_msg_t part;
        init_part (&part, filler);
        fill_wait_id = 0;
        const zlink_submit_result_t rc =
          zlink_send (dealer_, &part, 1, ZLINK_SEND_FLAGS_DONTWAIT, ctx_ptr, &fill_wait_id);
        assert_part_consumed (&part);
        if (rc == ZLINK_SUBMIT_OK) {
            ++filled;
            continue;
        }
        TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_BACKPRESSURED, rc);
        TEST_ASSERT_NOT_EQUAL (0, fill_wait_id);

        int stable_ticks = 0;
        uint64_t prev_snd_bytes = 0;
        uint64_t prev_rcv_bytes = 0;
        for (int wait_step = 0; wait_step != 50; ++wait_step) {
            zlink_poller_event_t ev;
            memset (&ev, 0, sizeof (ev));
            zlink_config_result_t err = ZLINK_CONFIG_OK;
            const int ready = zlink_poller_wait (g_poller, &ev, 1, 100, &err);
            TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, err);
            if (ready == 1) {
                zlink_completion_t comp = recv_completion_blocking (dealer_);
                TEST_ASSERT_EQUAL_INT (ZLINK_COMPLETION_WRITABLE, comp.kind);
                TEST_ASSERT_EQUAL_UINT64 (fill_wait_id, comp.completion_id);
                zlink_completion_close (&comp);
                break;
            }
            process_commands_public (router_);
            zlink_monitor_status_t st_d;
            zlink_monitor_status_t st_r;
            memset (&st_d, 0, sizeof (st_d));
            memset (&st_r, 0, sizeof (st_r));
            TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, zlink_monitor_status (mon_dealer_, &st_d));
            TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, zlink_monitor_status (g_monitor_b, &st_r));
            if (st_r.rcv_bytes_in_flight >= 3072u
                && st_d.snd_bytes_in_flight >= baseline_snd_bytes + 39000u) {
                if (stable_ticks != 0 && st_d.snd_bytes_in_flight == prev_snd_bytes
                    && st_r.rcv_bytes_in_flight == prev_rcv_bytes) {
                    ++stable_ticks;
                } else {
                    stable_ticks = 1;
                    prev_snd_bytes = st_d.snd_bytes_in_flight;
                    prev_rcv_bytes = st_r.rcv_bytes_in_flight;
                }
                if (stable_ticks >= 3) {
                    saturated = true;
                    break;
                }
            } else {
                stable_ticks = 0;
            }
            TEST_ASSERT_NOT_EQUAL_MESSAGE (49, wait_step,
                                           "timed out saturating router RCVHWM + dealer SNDHWM");
        }
        if (saturated)
            break;
    }
    TEST_ASSERT_EQUAL_INT (ZLINK_CLOSE_OK, zlink_close (g_monitor_b));
    g_monitor_b = NULL;
    TEST_ASSERT_EQUAL_INT (ZLINK_CLOSE_OK, zlink_poller_destroy (&g_poller));
    g_poller = NULL;
    TEST_ASSERT_TRUE (saturated);
    if (wait_id_out_)
        *wait_id_out_ = fill_wait_id;
    return filled;
}

// Helper: deterministically saturate the sole active inproc ROUTER peer's
// direct pipe HWM (SNDHWM + RCVHWM) with zero OS TCP kernel buffer ambiguity.
size_t saturate_sole_inproc_router_hwm (void *dealer_,
                                        int *wait_ctx_storage_,
                                        zlink_completion_id_t *wait_id_out_)
{
    const std::string filler (256, 'q');
    int local_ctx = 515;
    int *const ctx_ptr = wait_ctx_storage_ ? wait_ctx_storage_ : &local_ctx;
    for (size_t filled = 0; filled != 1024; ++filled) {
        zlink_msg_t part;
        init_part (&part, filler);
        zlink_completion_id_t wait_id = 0;
        const zlink_submit_result_t rc =
          zlink_send (dealer_, &part, 1, ZLINK_SEND_FLAGS_DONTWAIT, ctx_ptr, &wait_id);
        assert_part_consumed (&part);
        if (rc == ZLINK_SUBMIT_OK)
            continue;
        TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_BACKPRESSURED, rc);
        TEST_ASSERT_NOT_EQUAL (0, wait_id);
        if (wait_id_out_)
            *wait_id_out_ = wait_id;
        return filled;
    }
    TEST_FAIL_MESSAGE ("failed to saturate inproc router HWM");
    return 0;
}

void drain_router_data_frames (void *router_, size_t count_, size_t expected_size_)
{
    for (size_t i = 0; i != count_; ++i) {
        const zlink_routing_id_t *source = NULL;
        zlink_reply_token_t token = 0;
        zlink_msg_t part;
        TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, zlink_msg_init (&part));
        size_t part_count = 0;
        TEST_ASSERT_EQUAL_INT (ZLINK_RECV_OK,
                               zlink_router_recv (router_, &source, &token, &part, 1, &part_count,
                                                  ZLINK_RECV_FLAGS_NONE));
        TEST_ASSERT_EQUAL_UINT64 (0, token);
        TEST_ASSERT_EQUAL_UINT64 (1, part_count);
        TEST_ASSERT_EQUAL_UINT64 (expected_size_, zlink_msg_size (&part));
        TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, zlink_msg_close (&part));
    }
}

int count_spurious_writable_within_ms (void *dealer_, int window_ms_)
{
    void *poller = zlink_poller_new ();
    TEST_ASSERT_NOT_NULL (poller);
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK,
                           zlink_poller_add (poller, dealer_, NULL, ZLINK_POLLCOMPLETION));
    int spurious = 0;
    const clock_type::time_point deadline =
      clock_type::now () + std::chrono::milliseconds (window_ms_);
    while (clock_type::now () < deadline) {
        process_commands_public (dealer_);
        zlink_poller_event_t ev;
        memset (&ev, 0, sizeof (ev));
        zlink_config_result_t err = ZLINK_CONFIG_OK;
        const int ready = zlink_poller_wait (poller, &ev, 1, 20, &err);
        TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, err);
        if (ready == 0)
            continue;
        for (;;) {
            zlink_completion_t comp;
            init_completion (&comp);
            const zlink_recv_result_t r =
              zlink_completion_recv (dealer_, &comp, ZLINK_RECV_FLAGS_DONTWAIT);
            if (r == ZLINK_RECV_NO_DATA)
                break;
            TEST_ASSERT_EQUAL_INT (ZLINK_RECV_OK, r);
            if (comp.kind == ZLINK_COMPLETION_WRITABLE)
                ++spurious;
            zlink_completion_close (&comp);
        }
        if (spurious != 0)
            break;
    }
    TEST_ASSERT_EQUAL_INT (ZLINK_CLOSE_OK, zlink_poller_destroy (&poller));
    return spurious;
}

void wait_peer_ready (void *mon_, void *dealer_, void *peer_, const char *rid_)
{
    const clock_type::time_point deadline =
      clock_type::now () + std::chrono::milliseconds (kWaitMs);
    while (clock_type::now () < deadline) {
        process_commands_public (dealer_);
        process_commands_public (peer_);
        zlink_pollitem_t item = {mon_, 0, ZLINK_POLLIN, 0};
        zlink_config_result_t err = ZLINK_CONFIG_OK;
        const int rc = zlink_poll (&item, 1, 20, &err);
        TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, err);
        if (rc <= 0)
            continue;
        for (;;) {
            zlink_monitor_event_t ev;
            memset (&ev, 0, sizeof (ev));
            const zlink_recv_result_t r =
              zlink_socket_monitor_recv (mon_, &ev, ZLINK_RECV_FLAGS_DONTWAIT);
            if (r == ZLINK_RECV_NO_DATA)
                break;
            TEST_ASSERT_EQUAL_INT (ZLINK_RECV_OK, r);
            if (ev.event == ZLINK_EVENT_CONNECTION_READY && rid_equals (ev.routing_id, rid_))
                return;
        }
    }
    TEST_FAIL_MESSAGE ("timed out waiting for peer CONNECTION_READY");
}

void wait_peer_ready_without_initial_weight_event (
  void *mon_, void *dealer_, void *peer_, const char *rid_)
{
    bool ready = false;
    const clock_type::time_point deadline =
      clock_type::now () + std::chrono::milliseconds (kWaitMs);
    while (!ready && clock_type::now () < deadline) {
        process_commands_public (dealer_);
        process_commands_public (peer_);
        zlink_pollitem_t item = {mon_, 0, ZLINK_POLLIN, 0};
        zlink_config_result_t err = ZLINK_CONFIG_OK;
        const int rc = zlink_poll (&item, 1, 20, &err);
        TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, err);
        if (rc <= 0)
            continue;
        for (;;) {
            zlink_monitor_event_t ev;
            memset (&ev, 0, sizeof (ev));
            const zlink_recv_result_t r =
              zlink_socket_monitor_recv (mon_, &ev, ZLINK_RECV_FLAGS_DONTWAIT);
            if (r == ZLINK_RECV_NO_DATA)
                break;
            TEST_ASSERT_EQUAL_INT (ZLINK_RECV_OK, r);
            if (ev.event == ZLINK_EVENT_CONNECTION_READY && rid_equals (ev.routing_id, rid_))
                ready = true;
            else if (ev.event == ZLINK_EVENT_PEER_WEIGHT_CHANGED
                     && rid_equals (ev.routing_id, rid_))
                TEST_FAIL_MESSAGE ("unexpected PEER_WEIGHT_CHANGED on READY-based attach");
        }
    }
    TEST_ASSERT_TRUE_MESSAGE (ready, "timed out waiting for peer CONNECTION_READY");
}

void wait_peer_ready_with_weight (
  void *mon_, void *dealer_, void *peer_, const char *rid_, int expected_weight_)
{
    bool ready = false;
    bool weight_seen = false;
    const clock_type::time_point deadline =
      clock_type::now () + std::chrono::milliseconds (kWaitMs);
    while (!(ready && weight_seen) && clock_type::now () < deadline) {
        process_commands_public (dealer_);
        process_commands_public (peer_);
        zlink_pollitem_t item = {mon_, 0, ZLINK_POLLIN, 0};
        zlink_config_result_t err = ZLINK_CONFIG_OK;
        const int rc = zlink_poll (&item, 1, 20, &err);
        TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, err);
        if (rc <= 0)
            continue;
        for (;;) {
            zlink_monitor_event_t ev;
            memset (&ev, 0, sizeof (ev));
            const zlink_recv_result_t r =
              zlink_socket_monitor_recv (mon_, &ev, ZLINK_RECV_FLAGS_DONTWAIT);
            if (r == ZLINK_RECV_NO_DATA)
                break;
            TEST_ASSERT_EQUAL_INT (ZLINK_RECV_OK, r);
            if (ev.event == ZLINK_EVENT_CONNECTION_READY && rid_equals (ev.routing_id, rid_))
                ready = true;
            else if (ev.event == ZLINK_EVENT_PEER_WEIGHT_CHANGED && rid_equals (ev.routing_id, rid_)
                     && ev.value == static_cast<uint64_t> (expected_weight_))
                weight_seen = true;
        }
    }
    TEST_ASSERT_TRUE_MESSAGE (ready, "timed out waiting for peer CONNECTION_READY");
    TEST_ASSERT_TRUE_MESSAGE (weight_seen, "timed out waiting for peer initial weight event");
}

void wait_peer_weight_event (void *mon_, void *dealer_, void *peer_, const char *rid_, int weight_)
{
    // Do not call process_commands_public(peer_) here: ZLINK_OPT_EVENTS on a
    // ROUTER invokes router_t::xhas_in(), which prefetches 1 frame from its
    // inbound pipe and returns credit to an intentionally HWM-full sender.
    // set_router_weight() already publishes the weight control synchronously.
    (void) peer_;
    const clock_type::time_point deadline =
      clock_type::now () + std::chrono::milliseconds (kWaitMs);
    while (clock_type::now () < deadline) {
        process_commands_public (dealer_);
        zlink_pollitem_t item = {mon_, 0, ZLINK_POLLIN, 0};
        zlink_config_result_t err = ZLINK_CONFIG_OK;
        const int rc = zlink_poll (&item, 1, 20, &err);
        TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, err);
        if (rc <= 0)
            continue;
        for (;;) {
            zlink_monitor_event_t ev;
            memset (&ev, 0, sizeof (ev));
            const zlink_recv_result_t r =
              zlink_socket_monitor_recv (mon_, &ev, ZLINK_RECV_FLAGS_DONTWAIT);
            if (r == ZLINK_RECV_NO_DATA)
                break;
            TEST_ASSERT_EQUAL_INT (ZLINK_RECV_OK, r);
            if (ev.event == ZLINK_EVENT_PEER_WEIGHT_CHANGED && rid_equals (ev.routing_id, rid_)
                && ev.value == static_cast<uint64_t> (weight_))
                return;
        }
    }
    TEST_FAIL_MESSAGE ("timed out waiting for peer weight change event");
}

// Every ROUTER is HWM-full while a connected DEALER peer has write room. An ordinary zlink_send
// wakes and goes to the DEALER peer, but a parked zlink_request (DONTWAIT) must not wake until a
// ROUTER regains write room.
void test_dealer_request_no_spurious_writable_from_dealer_peer ()
{
    void *dealer = test_context_socket (ZLINK_SOCKET_DEALER);
    void *router_b = test_context_socket (ZLINK_SOCKET_ROUTER);
    void *peer_dealer = test_context_socket (ZLINK_SOCKET_DEALER);
    set_int_opt (dealer, ZLINK_OPT_LINGER, 0);
    set_int_opt (router_b, ZLINK_OPT_LINGER, 0);
    set_int_opt (peer_dealer, ZLINK_OPT_LINGER, 0);
    set_int_opt (dealer, ZLINK_OPT_RCVTIMEO, kWaitMs);
    set_int_opt (router_b, ZLINK_OPT_RCVTIMEO, kWaitMs);
    set_int_opt (peer_dealer, ZLINK_OPT_RCVTIMEO, kWaitMs);
    set_u64_opt (dealer, ZLINK_OPT_SNDHWM, 4096u);
    set_u64_opt (router_b, ZLINK_OPT_RCVHWM, 4096u);
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, zlink_set_routing_id (dealer, "D", 1));
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, zlink_set_routing_id (router_b, "B", 1));
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, zlink_set_routing_id (peer_dealer, "P", 1));

    zlink_socket_monitor_open_options_t mon_opts;
    memset (&mon_opts, 0, sizeof (mon_opts));
    mon_opts.events = ZLINK_EVENT_CONNECTION_READY;
    g_monitor = zlink_socket_monitor_open (dealer, &mon_opts);
    TEST_ASSERT_NOT_NULL (g_monitor);

    const char *const ep_b = "inproc://dealer-req-no-spurious-router-b";
    const char *const ep_p = "inproc://dealer-req-no-spurious-peer-dealer";
    TEST_ASSERT_EQUAL_INT (ZLINK_BIND_OK, zlink_bind (router_b, ep_b));
    TEST_ASSERT_EQUAL_INT (ZLINK_CONNECT_OK, zlink_connect (dealer, ep_b));
    wait_peer_ready (g_monitor, dealer, router_b, "B");

    int fill_ctx = 601;
    zlink_completion_id_t fill_wait_id = 0;
    const size_t filled_b =
      saturate_sole_inproc_router_hwm (dealer, &fill_ctx, &fill_wait_id);

    // Attach a writable non-ROUTER DEALER peer while router_b stays HWM-full.
    TEST_ASSERT_EQUAL_INT (ZLINK_BIND_OK, zlink_bind (peer_dealer, ep_p));
    TEST_ASSERT_EQUAL_INT (ZLINK_CONNECT_OK, zlink_connect (dealer, ep_p));
    wait_peer_ready (g_monitor, dealer, peer_dealer, "P");

    // Ordinary send wait wakes via DEALER peer's credit (unchanged behavior).
    {
        zlink_completion_t comp = recv_completion_blocking (dealer);
        TEST_ASSERT_EQUAL_INT (ZLINK_COMPLETION_WRITABLE, comp.kind);
        TEST_ASSERT_EQUAL_UINT64 (fill_wait_id, comp.completion_id);
        TEST_ASSERT_EQUAL_INT (ZLINK_SEND_ADMITTED, comp.send_result);
        zlink_completion_close (&comp);
    }

    // Ordinary zlink_send(DONTWAIT) still succeeds immediately to peer_dealer.
    {
        zlink_msg_t part;
        init_part (&part, "to-dealer-peer");
        TEST_ASSERT_EQUAL_INT (
          ZLINK_SUBMIT_OK, zlink_send (dealer, &part, 1, ZLINK_SEND_FLAGS_DONTWAIT, NULL, NULL));
        assert_part_consumed (&part);

        zlink_msg_t rpart;
        TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, zlink_msg_init (&rpart));
        size_t rcount = 0;
        TEST_ASSERT_EQUAL_INT (
          ZLINK_RECV_OK, zlink_recv (peer_dealer, NULL, &rpart, 1, &rcount, ZLINK_RECV_FLAGS_NONE));
        TEST_ASSERT_EQUAL_UINT64 (1, rcount);
        TEST_ASSERT_EQUAL_UINT64 (14, zlink_msg_size (&rpart));
        TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, zlink_msg_close (&rpart));
    }
    assert_no_completion (dealer);

    // zlink_request(DONTWAIT) must park and emit 0 spurious WRITABLE despite
    // peer_dealer having full write room.
    int req_wait_ctx = 602;
    zlink_completion_id_t req_wait_id = 0;
    {
        zlink_msg_t part;
        init_part (&part, std::string (256, 'r'));
        TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_BACKPRESSURED,
                               zlink_request (dealer, NULL, &part, 1, ZLINK_SEND_FLAGS_DONTWAIT,
                                              kRequestTimeoutMs, &req_wait_ctx, &req_wait_id));
        TEST_ASSERT_EQUAL_INT (EAGAIN, zlink_errno ());
        TEST_ASSERT_NOT_EQUAL (0, req_wait_id);
        assert_part_consumed (&part);
    }
    const int spurious = count_spurious_writable_within_ms (dealer, 150);
    printf ("hwm_with_dealer_peer: filled_b=%zu spurious_writable=%d\n", filled_b, spurious);
    fflush (stdout);
    TEST_ASSERT_EQUAL_INT_MESSAGE (
      0, spurious, "DEALER peer write room spuriously woke a parked zlink_request wait token");

    // Drain router_b: req_wait_id wakes and resubmitted request reaches router_b.
    drain_router_data_frames (router_b, filled_b, 256);
    {
        zlink_completion_t comp = recv_completion_blocking (dealer);
        TEST_ASSERT_EQUAL_INT (ZLINK_COMPLETION_WRITABLE, comp.kind);
        TEST_ASSERT_EQUAL_UINT64 (req_wait_id, comp.completion_id);
        TEST_ASSERT_EQUAL_PTR (&req_wait_ctx, comp.user_context);
        TEST_ASSERT_EQUAL_INT (ZLINK_SEND_ADMITTED, comp.send_result);
        zlink_completion_close (&comp);
    }
    {
        zlink_msg_t part;
        init_part (&part, std::string (256, 'r'));
        zlink_completion_id_t req_id = 0;
        TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_OK,
                               zlink_request (dealer, NULL, &part, 1, ZLINK_SEND_FLAGS_DONTWAIT,
                                              kRequestTimeoutMs, NULL, &req_id));
        assert_part_consumed (&part);
        received_req_t req = recv_router_request (router_b);
        send_router_reply (router_b, req, "ok-b");
        zlink_completion_t comp = recv_completion_blocking (dealer);
        TEST_ASSERT_EQUAL_INT (ZLINK_COMPLETION_REQUEST, comp.kind);
        TEST_ASSERT_EQUAL_UINT64 (req_id, comp.completion_id);
        TEST_ASSERT_EQUAL_INT (ZLINK_REQUEST_OK, comp.request_result);
        zlink_completion_close (&comp);
    }

    TEST_ASSERT_EQUAL_INT (ZLINK_CLOSE_OK, zlink_close (g_monitor));
    g_monitor = NULL;
    test_context_socket_close_zero_linger (dealer);
    test_context_socket_close_zero_linger (router_b);
    test_context_socket_close_zero_linger (peer_dealer);
}

// ROUTER A is at its request limit but has byte room; ROUTER B is HWM-full. Neither a token
// refused by A directly, nor one parked while A had weight 0 and then seeing A go 0 -> 100, may
// wake on A's byte room. Both wake when A's request limit clears.
void test_dealer_request_no_spurious_writable_from_request_full_router ()
{
    two_router_fixture_t f;
    f.setup (true);

    set_router_weight (f.router_a, 0);
    f.wait_monitor_event (ZLINK_EVENT_PEER_WEIGHT_CHANGED, "A", true, 0);
    int fill_ctx = 610;
    zlink_completion_id_t fill_wait_id = 0;
    const size_t filled_b =
      saturate_sole_router_hwm (f.dealer, f.router_b, g_monitor, &fill_ctx, &fill_wait_id);

    set_router_weight (f.router_a, kWeightA);
    f.wait_monitor_event (ZLINK_EVENT_PEER_WEIGHT_CHANGED, "A", true, kWeightA);
    {
        zlink_completion_t comp = recv_completion_blocking (f.dealer);
        TEST_ASSERT_EQUAL_INT (ZLINK_COMPLETION_WRITABLE, comp.kind);
        TEST_ASSERT_EQUAL_UINT64 (fill_wait_id, comp.completion_id);
        zlink_completion_close (&comp);
    }

    // Saturate A's request correlation budget (1 x 64 KiB inflight); A retains
    // full byte HWM room while B remains HWM-full.
    int held_a_ctx = 611;
    zlink_completion_id_t held_a_id = 0;
    TEST_ASSERT_EQUAL_INT (
      ZLINK_SUBMIT_OK,
      submit_large_request (f.dealer, kCorrelationSaturateBytes, 1, &held_a_ctx, &held_a_id));
    received_req_t held_a_req = recv_router_request (f.router_a);

    // Subcase (i): direct request while A is request_full and B is HWM-full.
    int wait1_ctx = 612;
    zlink_completion_id_t wait1_id = 0;
    {
        zlink_msg_t part;
        init_part (&part, std::string (256, 'x'));
        TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_BACKPRESSURED,
                               zlink_request (f.dealer, NULL, &part, 1, ZLINK_SEND_FLAGS_DONTWAIT,
                                              kRequestTimeoutMs, &wait1_ctx, &wait1_id));
        TEST_ASSERT_EQUAL_INT (EAGAIN, zlink_errno ());
        TEST_ASSERT_NOT_EQUAL (0, wait1_id);
        assert_part_consumed (&part);
    }
    const int spurious_direct = count_spurious_writable_within_ms (f.dealer, 120);

    // Ordinary zlink_send still works on A (byte room exists) without waking wait1_id.
    {
        zlink_msg_t part;
        init_part (&part, "data-to-a");
        TEST_ASSERT_EQUAL_INT (
          ZLINK_SUBMIT_OK, zlink_send (f.dealer, &part, 1, ZLINK_SEND_FLAGS_DONTWAIT, NULL, NULL));
        assert_part_consumed (&part);
        drain_router_data_frames (f.router_a, 1, 9);
    }

    // Subcase (ii): park a request while A has weight=0 (still request_full) and
    // B is HWM-full so its request_wait is empty, then restore A weight 0->100.
    // A's byte room must NOT spuriously wake wait2_id while A stays request_full.
    set_router_weight (f.router_a, 0);
    f.wait_monitor_event (ZLINK_EVENT_PEER_WEIGHT_CHANGED, "A", true, 0);
    int wait2_ctx = 613;
    zlink_completion_id_t wait2_id = 0;
    {
        zlink_msg_t part;
        init_part (&part, std::string (256, 'y'));
        TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_BACKPRESSURED,
                               zlink_request (f.dealer, NULL, &part, 1, ZLINK_SEND_FLAGS_DONTWAIT,
                                              kRequestTimeoutMs, &wait2_ctx, &wait2_id));
        TEST_ASSERT_EQUAL_INT (EAGAIN, zlink_errno ());
        TEST_ASSERT_NOT_EQUAL (0, wait2_id);
        assert_part_consumed (&part);
    }
    set_router_weight (f.router_a, kWeightA);
    f.wait_monitor_event (ZLINK_EVENT_PEER_WEIGHT_CHANGED, "A", true, kWeightA);
    const int spurious_after_weight = count_spurious_writable_within_ms (f.dealer, 150);

    printf ("request_full_and_hwm: spurious_direct=%d spurious_after_weight=%d\n", spurious_direct,
            spurious_after_weight);
    fflush (stdout);
    TEST_ASSERT_EQUAL_INT_MESSAGE (0, spurious_direct,
                                   "spurious WRITABLE emitted while A=request_full and B=HWM-full");
    TEST_ASSERT_EQUAL_INT_MESSAGE (
      0, spurious_after_weight,
      "request_full router A byte room spuriously woke an HWM-parked request wait token");

    // Reply to A's held 64 KiB request: both wait1_id and wait2_id must wake!
    send_router_reply (f.router_a, held_a_req, "ok-a");
    bool got_held_reply = false;
    bool got_wait1 = false;
    bool got_wait2 = false;
    while (!(got_held_reply && got_wait1 && got_wait2)) {
        zlink_completion_t comp = recv_completion_blocking (f.dealer);
        if (comp.kind == ZLINK_COMPLETION_REQUEST && comp.completion_id == held_a_id) {
            TEST_ASSERT_EQUAL_INT (ZLINK_REQUEST_OK, comp.request_result);
            got_held_reply = true;
        } else if (comp.kind == ZLINK_COMPLETION_WRITABLE && comp.completion_id == wait1_id) {
            TEST_ASSERT_EQUAL_INT (ZLINK_SEND_ADMITTED, comp.send_result);
            got_wait1 = true;
        } else if (comp.kind == ZLINK_COMPLETION_WRITABLE && comp.completion_id == wait2_id) {
            TEST_ASSERT_EQUAL_INT (ZLINK_SEND_ADMITTED, comp.send_result);
            got_wait2 = true;
        } else {
            zlink_completion_close (&comp);
            TEST_FAIL_MESSAGE ("unexpected completion while waking wait1_id and wait2_id");
        }
        zlink_completion_close (&comp);
    }

    // Resubmitted request now succeeds immediately on A while B stays HWM-full.
    {
        zlink_msg_t part;
        init_part (&part, std::string (256, 'z'));
        zlink_completion_id_t req_id = 0;
        TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_OK,
                               zlink_request (f.dealer, NULL, &part, 1, ZLINK_SEND_FLAGS_DONTWAIT,
                                              kRequestTimeoutMs, NULL, &req_id));
        assert_part_consumed (&part);
        received_req_t req = recv_router_request (f.router_a);
        send_router_reply (f.router_a, req, "ok-a2");
        zlink_completion_t comp = recv_completion_blocking (f.dealer);
        TEST_ASSERT_EQUAL_INT (ZLINK_COMPLETION_REQUEST, comp.kind);
        TEST_ASSERT_EQUAL_UINT64 (req_id, comp.completion_id);
        TEST_ASSERT_EQUAL_INT (ZLINK_REQUEST_OK, comp.request_result);
        zlink_completion_close (&comp);
    }
    drain_router_data_frames (f.router_b, filled_b, 256);
    f.close ();
}

// All candidates HWM-full: each of (1) a weight change from 0 (C), (2) a new ROUTER connection (D)
// and (3) one ROUTER regaining write room (A) wakes the parked request, and its retry is admitted.
void test_dealer_request_wake_matrix_all_hwm ()
{
    void *dealer = test_context_socket (ZLINK_SOCKET_DEALER);
    void *router_a = test_context_socket (ZLINK_SOCKET_ROUTER);
    void *router_b = test_context_socket (ZLINK_SOCKET_ROUTER);
    void *router_c = test_context_socket (ZLINK_SOCKET_ROUTER);
    void *router_d = test_context_socket (ZLINK_SOCKET_ROUTER);
    set_int_opt (dealer, ZLINK_OPT_LINGER, 0);
    set_int_opt (router_a, ZLINK_OPT_LINGER, 0);
    set_int_opt (router_b, ZLINK_OPT_LINGER, 0);
    set_int_opt (router_c, ZLINK_OPT_LINGER, 0);
    set_int_opt (router_d, ZLINK_OPT_LINGER, 0);
    set_int_opt (dealer, ZLINK_OPT_RCVTIMEO, kWaitMs);
    set_int_opt (router_a, ZLINK_OPT_RCVTIMEO, kWaitMs);
    set_int_opt (router_b, ZLINK_OPT_RCVTIMEO, kWaitMs);
    set_int_opt (router_c, ZLINK_OPT_RCVTIMEO, kWaitMs);
    set_int_opt (router_d, ZLINK_OPT_RCVTIMEO, kWaitMs);
    set_u64_opt (dealer, ZLINK_OPT_SNDHWM, 4096u);
    set_u64_opt (router_a, ZLINK_OPT_RCVHWM, 4096u);
    set_u64_opt (router_b, ZLINK_OPT_RCVHWM, 4096u);
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, zlink_set_routing_id (dealer, "D", 1));
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, zlink_set_routing_id (router_a, "A", 1));
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, zlink_set_routing_id (router_b, "B", 1));
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, zlink_set_routing_id (router_c, "C", 1));
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, zlink_set_routing_id (router_d, "E", 1));
    set_router_weight (router_a, 0);
    set_router_weight (router_b, kWeightB);
    set_router_weight (router_c, 0);
    set_router_weight (router_d, kWeightA);

    zlink_socket_monitor_open_options_t mon_opts;
    memset (&mon_opts, 0, sizeof (mon_opts));
    mon_opts.events =
      ZLINK_EVENT_CONNECTION_READY | ZLINK_EVENT_PEER_WEIGHT_CHANGED | ZLINK_EVENT_DISCONNECTED;
    g_monitor = zlink_socket_monitor_open (dealer, &mon_opts);
    TEST_ASSERT_NOT_NULL (g_monitor);

    const char *const ep_a = "inproc://dealer-req-wake-all-hwm-a";
    const char *const ep_b = "inproc://dealer-req-wake-all-hwm-b";
    const char *const ep_c = "inproc://dealer-req-wake-all-hwm-c";
    const char *const ep_d = "inproc://dealer-req-wake-all-hwm-d";
    TEST_ASSERT_EQUAL_INT (ZLINK_BIND_OK, zlink_bind (router_a, ep_a));
    TEST_ASSERT_EQUAL_INT (ZLINK_BIND_OK, zlink_bind (router_b, ep_b));
    TEST_ASSERT_EQUAL_INT (ZLINK_BIND_OK, zlink_bind (router_c, ep_c));
    TEST_ASSERT_EQUAL_INT (ZLINK_BIND_OK, zlink_bind (router_d, ep_d));

    // Connect C (weight=0) first so its initial weight=0 control frame is
    // already applied before saturating B and A.
    TEST_ASSERT_EQUAL_INT (ZLINK_CONNECT_OK, zlink_connect (dealer, ep_c));
    wait_peer_ready_with_weight (g_monitor, dealer, router_c, "C", 0);

    // Connect and saturate B first, then connect and saturate A.
    TEST_ASSERT_EQUAL_INT (ZLINK_CONNECT_OK, zlink_connect (dealer, ep_b));
    wait_peer_ready_with_weight (g_monitor, dealer, router_b, "B", kWeightB);
    int fill_b_ctx = 620;
    zlink_completion_id_t fill_b_id = 0;
    const size_t filled_b =
      saturate_sole_inproc_router_hwm (dealer, &fill_b_ctx, &fill_b_id);

    set_router_weight (router_b, 0);
    wait_peer_weight_event (g_monitor, dealer, router_b, "B", 0);
    TEST_ASSERT_EQUAL_INT (ZLINK_CONNECT_OK, zlink_connect (dealer, ep_a));
    wait_peer_ready_with_weight (g_monitor, dealer, router_a, "A", 0);
    set_router_weight (router_a, kWeightA);
    wait_peer_weight_event (g_monitor, dealer, router_a, "A", kWeightA);
    {
        zlink_completion_t comp = recv_completion_blocking (dealer);
        TEST_ASSERT_EQUAL_INT (ZLINK_COMPLETION_WRITABLE, comp.kind);
        TEST_ASSERT_EQUAL_UINT64 (fill_b_id, comp.completion_id);
        zlink_completion_close (&comp);
    }
    int fill_a_ctx = 621;
    zlink_completion_id_t fill_a_id = 0;
    const size_t filled_a =
      saturate_sole_inproc_router_hwm (dealer, &fill_a_ctx, &fill_a_id);

    // Restore B weight=300 (B is still HWM-full).
    set_router_weight (router_b, kWeightB);
    wait_peer_weight_event (g_monitor, dealer, router_b, "B", kWeightB);
    assert_no_completion (dealer);

    // (1) All HWM -> C weight 0 -> 100.
    int wait_w0_ctx = 622;
    zlink_completion_id_t wait_w0_id = 0;
    {
        zlink_msg_t part;
        init_part (&part, std::string (256, '1'));
        TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_BACKPRESSURED,
                               zlink_request (dealer, NULL, &part, 1, ZLINK_SEND_FLAGS_DONTWAIT,
                                              kRequestTimeoutMs, &wait_w0_ctx, &wait_w0_id));
        assert_part_consumed (&part);
    }
    TEST_ASSERT_EQUAL_INT (0, count_spurious_writable_within_ms (dealer, 80));
    set_router_weight (router_c, kWeightA);
    wait_peer_weight_event (g_monitor, dealer, router_c, "C", kWeightA);
    // Both fill_a_id (credit_waits) and wait_w0_id (correlation_waits) wake on C.
    bool got_fill_a = false;
    bool got_w0 = false;
    while (!(got_fill_a && got_w0)) {
        zlink_completion_t comp = recv_completion_blocking (dealer);
        TEST_ASSERT_EQUAL_INT (ZLINK_COMPLETION_WRITABLE, comp.kind);
        TEST_ASSERT_EQUAL_INT (ZLINK_SEND_ADMITTED, comp.send_result);
        if (comp.completion_id == fill_a_id)
            got_fill_a = true;
        else if (comp.completion_id == wait_w0_id)
            got_w0 = true;
        else {
            zlink_completion_close (&comp);
            TEST_FAIL_MESSAGE ("unexpected WRITABLE completion in all-HWM weight 0->positive");
        }
        zlink_completion_close (&comp);
    }
    {
        zlink_msg_t part;
        init_part (&part, std::string (256, '1'));
        zlink_completion_id_t req_id = 0;
        TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_OK,
                               zlink_request (dealer, NULL, &part, 1, ZLINK_SEND_FLAGS_DONTWAIT,
                                              kRequestTimeoutMs, NULL, &req_id));
        assert_part_consumed (&part);
        received_req_t req = recv_router_request (router_c);
        send_router_reply (router_c, req, "ok-c");
        zlink_completion_t comp = recv_completion_blocking (dealer);
        TEST_ASSERT_EQUAL_INT (ZLINK_COMPLETION_REQUEST, comp.kind);
        TEST_ASSERT_EQUAL_UINT64 (req_id, comp.completion_id);
        TEST_ASSERT_EQUAL_INT (ZLINK_REQUEST_OK, comp.request_result);
        zlink_completion_close (&comp);
    }
    set_router_weight (router_c, 0);
    wait_peer_weight_event (g_monitor, dealer, router_c, "C", 0);

    // (2) All HWM -> new ROUTER D connects.
    int wait_new_ctx = 623;
    zlink_completion_id_t wait_new_id = 0;
    {
        zlink_msg_t part;
        init_part (&part, std::string (256, '2'));
        TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_BACKPRESSURED,
                               zlink_request (dealer, NULL, &part, 1, ZLINK_SEND_FLAGS_DONTWAIT,
                                              kRequestTimeoutMs, &wait_new_ctx, &wait_new_id));
        assert_part_consumed (&part);
    }
    TEST_ASSERT_EQUAL_INT (0, count_spurious_writable_within_ms (dealer, 80));
    TEST_ASSERT_EQUAL_INT (ZLINK_CONNECT_OK, zlink_connect (dealer, ep_d));
    {
        zlink_completion_t comp = recv_completion_blocking (dealer);
        TEST_ASSERT_EQUAL_INT (ZLINK_COMPLETION_WRITABLE, comp.kind);
        TEST_ASSERT_EQUAL_UINT64 (wait_new_id, comp.completion_id);
        TEST_ASSERT_EQUAL_INT (ZLINK_SEND_ADMITTED, comp.send_result);
        zlink_completion_close (&comp);
    }
    {
        zlink_msg_t part;
        init_part (&part, std::string (256, '2'));
        zlink_completion_id_t req_id = 0;
        TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_OK,
                               zlink_request (dealer, NULL, &part, 1, ZLINK_SEND_FLAGS_DONTWAIT,
                                              kRequestTimeoutMs, NULL, &req_id));
        assert_part_consumed (&part);
        received_req_t req = recv_router_request (router_d);
        send_router_reply (router_d, req, "ok-d");
        zlink_completion_t comp = recv_completion_blocking (dealer);
        TEST_ASSERT_EQUAL_INT (ZLINK_COMPLETION_REQUEST, comp.kind);
        TEST_ASSERT_EQUAL_UINT64 (req_id, comp.completion_id);
        TEST_ASSERT_EQUAL_INT (ZLINK_REQUEST_OK, comp.request_result);
        zlink_completion_close (&comp);
    }
    TEST_ASSERT_EQUAL_INT (ZLINK_CONNECT_OK, zlink_disconnect (dealer, ep_d));
    // Wait until disconnect event for E is observed so D is gone before (3).
    {
        const clock_type::time_point dl = clock_type::now () + std::chrono::milliseconds (kWaitMs);
        bool disconnected = false;
        while (!disconnected && clock_type::now () < dl) {
            process_commands_public (dealer);
            zlink_monitor_event_t ev;
            memset (&ev, 0, sizeof (ev));
            if (zlink_socket_monitor_recv (g_monitor, &ev, ZLINK_RECV_FLAGS_DONTWAIT)
                == ZLINK_RECV_OK) {
                if (ev.event == ZLINK_EVENT_DISCONNECTED && rid_equals (ev.routing_id, "E"))
                    disconnected = true;
            } else {
                zlink_pollitem_t item = {g_monitor, 0, ZLINK_POLLIN, 0};
                zlink_config_result_t err = ZLINK_CONFIG_OK;
                (void) zlink_poll (&item, 1, 20, &err);
            }
        }
        TEST_ASSERT_TRUE (disconnected);
    }

    // (3) All HWM (2 routers A & B) -> router A HWM recovers while B stays full.
    int wait_rec_ctx = 624;
    zlink_completion_id_t wait_rec_id = 0;
    {
        zlink_msg_t part;
        init_part (&part, std::string (256, '3'));
        TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_BACKPRESSURED,
                               zlink_request (dealer, NULL, &part, 1, ZLINK_SEND_FLAGS_DONTWAIT,
                                              kRequestTimeoutMs, &wait_rec_ctx, &wait_rec_id));
        assert_part_consumed (&part);
    }
    TEST_ASSERT_EQUAL_INT (0, count_spurious_writable_within_ms (dealer, 80));
    drain_router_data_frames (router_a, filled_a, 256);
    {
        zlink_completion_t comp = recv_completion_blocking (dealer);
        TEST_ASSERT_EQUAL_INT (ZLINK_COMPLETION_WRITABLE, comp.kind);
        TEST_ASSERT_EQUAL_UINT64 (wait_rec_id, comp.completion_id);
        TEST_ASSERT_EQUAL_INT (ZLINK_SEND_ADMITTED, comp.send_result);
        zlink_completion_close (&comp);
    }
    {
        zlink_msg_t part;
        init_part (&part, std::string (256, '3'));
        zlink_completion_id_t req_id = 0;
        TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_OK,
                               zlink_request (dealer, NULL, &part, 1, ZLINK_SEND_FLAGS_DONTWAIT,
                                              kRequestTimeoutMs, NULL, &req_id));
        assert_part_consumed (&part);
        received_req_t req = recv_router_request (router_a);
        send_router_reply (router_a, req, "ok-a");
        zlink_completion_t comp = recv_completion_blocking (dealer);
        TEST_ASSERT_EQUAL_INT (ZLINK_COMPLETION_REQUEST, comp.kind);
        TEST_ASSERT_EQUAL_UINT64 (req_id, comp.completion_id);
        TEST_ASSERT_EQUAL_INT (ZLINK_REQUEST_OK, comp.request_result);
        zlink_completion_close (&comp);
    }
    drain_router_data_frames (router_b, filled_b, 256);

    TEST_ASSERT_EQUAL_INT (ZLINK_CLOSE_OK, zlink_close (g_monitor));
    g_monitor = NULL;
    test_context_socket_close_zero_linger (dealer);
    test_context_socket_close_zero_linger (router_a);
    test_context_socket_close_zero_linger (router_b);
    test_context_socket_close_zero_linger (router_c);
    test_context_socket_close_zero_linger (router_d);
}

// ROUTER A at its request limit and ROUTER B HWM-full: each of (1) a weight change from 0 (C),
// (2) a new ROUTER connection (D), (3-i) A's request limit clearing and (3-ii) B regaining write
// room wakes the parked request, and its retry is admitted.
void test_dealer_request_wake_matrix_mixed_reqfull_and_hwm ()
{
    two_router_fixture_t f;
    f.setup (true);

    void *router_c = test_context_socket (ZLINK_SOCKET_ROUTER);
    void *router_d = test_context_socket (ZLINK_SOCKET_ROUTER);
    set_int_opt (router_c, ZLINK_OPT_LINGER, 0);
    set_int_opt (router_d, ZLINK_OPT_LINGER, 0);
    set_int_opt (router_c, ZLINK_OPT_RCVTIMEO, kWaitMs);
    set_int_opt (router_d, ZLINK_OPT_RCVTIMEO, kWaitMs);
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, zlink_set_routing_id (router_c, "C", 1));
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, zlink_set_routing_id (router_d, "E", 1));
    set_router_weight (router_c, 0);
    set_router_weight (router_d, kWeightA);

    char ep_c[256], ep_d[256];
    bind_loopback_ipv4 (router_c, ep_c, sizeof (ep_c));
    bind_loopback_ipv4 (router_d, ep_d, sizeof (ep_d));
    TEST_ASSERT_EQUAL_INT (ZLINK_CONNECT_OK, zlink_connect (f.dealer, ep_c));
    wait_peer_ready_without_initial_weight_event (g_monitor, f.dealer, router_c, "C");

    // Saturate B HWM, restore A weight=100, saturate A correlation.
    set_router_weight (f.router_a, 0);
    f.wait_monitor_event (ZLINK_EVENT_PEER_WEIGHT_CHANGED, "A", true, 0);
    int fill_ctx = 630;
    zlink_completion_id_t fill_wait_id = 0;
    const size_t filled_b =
      saturate_sole_router_hwm (f.dealer, f.router_b, g_monitor, &fill_ctx, &fill_wait_id);

    set_router_weight (f.router_a, kWeightA);
    f.wait_monitor_event (ZLINK_EVENT_PEER_WEIGHT_CHANGED, "A", true, kWeightA);
    {
        zlink_completion_t comp = recv_completion_blocking (f.dealer);
        TEST_ASSERT_EQUAL_INT (ZLINK_COMPLETION_WRITABLE, comp.kind);
        TEST_ASSERT_EQUAL_UINT64 (fill_wait_id, comp.completion_id);
        zlink_completion_close (&comp);
    }

    int held_a_ctx = 631;
    zlink_completion_id_t held_a_id = 0;
    TEST_ASSERT_EQUAL_INT (
      ZLINK_SUBMIT_OK,
      submit_large_request (f.dealer, kCorrelationSaturateBytes, 1, &held_a_ctx, &held_a_id));
    received_req_t held_a_req = recv_router_request (f.router_a);

    // (1) Mixed -> C weight 0 -> 100.
    int wait_w0_ctx = 632;
    zlink_completion_id_t wait_w0_id = 0;
    {
        zlink_msg_t part;
        init_part (&part, std::string (256, 'm'));
        TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_BACKPRESSURED,
                               zlink_request (f.dealer, NULL, &part, 1, ZLINK_SEND_FLAGS_DONTWAIT,
                                              kRequestTimeoutMs, &wait_w0_ctx, &wait_w0_id));
        assert_part_consumed (&part);
    }
    TEST_ASSERT_EQUAL_INT (0, count_spurious_writable_within_ms (f.dealer, 80));
    set_router_weight (router_c, kWeightA);
    wait_peer_weight_event (g_monitor, f.dealer, router_c, "C", kWeightA);
    {
        zlink_completion_t comp = recv_completion_blocking (f.dealer);
        TEST_ASSERT_EQUAL_INT (ZLINK_COMPLETION_WRITABLE, comp.kind);
        TEST_ASSERT_EQUAL_UINT64 (wait_w0_id, comp.completion_id);
        TEST_ASSERT_EQUAL_INT (ZLINK_SEND_ADMITTED, comp.send_result);
        zlink_completion_close (&comp);
    }
    {
        zlink_msg_t part;
        init_part (&part, std::string (256, 'm'));
        zlink_completion_id_t req_id = 0;
        TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_OK,
                               zlink_request (f.dealer, NULL, &part, 1, ZLINK_SEND_FLAGS_DONTWAIT,
                                              kRequestTimeoutMs, NULL, &req_id));
        assert_part_consumed (&part);
        received_req_t req = recv_router_request (router_c);
        send_router_reply (router_c, req, "ok-c");
        zlink_completion_t comp = recv_completion_blocking (f.dealer);
        TEST_ASSERT_EQUAL_INT (ZLINK_COMPLETION_REQUEST, comp.kind);
        TEST_ASSERT_EQUAL_UINT64 (req_id, comp.completion_id);
        TEST_ASSERT_EQUAL_INT (ZLINK_REQUEST_OK, comp.request_result);
        zlink_completion_close (&comp);
    }
    set_router_weight (router_c, 0);
    wait_peer_weight_event (g_monitor, f.dealer, router_c, "C", 0);

    // (2) Mixed -> new ROUTER D connects.
    int wait_new_ctx = 633;
    zlink_completion_id_t wait_new_id = 0;
    {
        zlink_msg_t part;
        init_part (&part, std::string (256, 'n'));
        TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_BACKPRESSURED,
                               zlink_request (f.dealer, NULL, &part, 1, ZLINK_SEND_FLAGS_DONTWAIT,
                                              kRequestTimeoutMs, &wait_new_ctx, &wait_new_id));
        assert_part_consumed (&part);
    }
    TEST_ASSERT_EQUAL_INT (0, count_spurious_writable_within_ms (f.dealer, 80));
    TEST_ASSERT_EQUAL_INT (ZLINK_CONNECT_OK, zlink_connect (f.dealer, ep_d));
    {
        zlink_completion_t comp = recv_completion_blocking (f.dealer);
        TEST_ASSERT_EQUAL_INT (ZLINK_COMPLETION_WRITABLE, comp.kind);
        TEST_ASSERT_EQUAL_UINT64 (wait_new_id, comp.completion_id);
        TEST_ASSERT_EQUAL_INT (ZLINK_SEND_ADMITTED, comp.send_result);
        zlink_completion_close (&comp);
    }
    {
        zlink_msg_t part;
        init_part (&part, std::string (256, 'n'));
        zlink_completion_id_t req_id = 0;
        TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_OK,
                               zlink_request (f.dealer, NULL, &part, 1, ZLINK_SEND_FLAGS_DONTWAIT,
                                              kRequestTimeoutMs, NULL, &req_id));
        assert_part_consumed (&part);
        received_req_t req = recv_router_request (router_d);
        send_router_reply (router_d, req, "ok-d");
        zlink_completion_t comp = recv_completion_blocking (f.dealer);
        TEST_ASSERT_EQUAL_INT (ZLINK_COMPLETION_REQUEST, comp.kind);
        TEST_ASSERT_EQUAL_UINT64 (req_id, comp.completion_id);
        TEST_ASSERT_EQUAL_INT (ZLINK_REQUEST_OK, comp.request_result);
        zlink_completion_close (&comp);
    }
    TEST_ASSERT_EQUAL_INT (ZLINK_CONNECT_OK, zlink_disconnect (f.dealer, ep_d));
    f.wait_monitor_event (ZLINK_EVENT_DISCONNECTED, "E");

    // (3-i) Mixed -> A correlation recovers while B stays HWM-full.
    int wait_corr_ctx = 634;
    zlink_completion_id_t wait_corr_id = 0;
    {
        zlink_msg_t part;
        init_part (&part, std::string (256, 'p'));
        TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_BACKPRESSURED,
                               zlink_request (f.dealer, NULL, &part, 1, ZLINK_SEND_FLAGS_DONTWAIT,
                                              kRequestTimeoutMs, &wait_corr_ctx, &wait_corr_id));
        assert_part_consumed (&part);
    }
    TEST_ASSERT_EQUAL_INT (0, count_spurious_writable_within_ms (f.dealer, 80));
    send_router_reply (f.router_a, held_a_req, "ok-a");
    bool got_held_reply = false;
    bool got_corr_wake = false;
    while (!(got_held_reply && got_corr_wake)) {
        zlink_completion_t comp = recv_completion_blocking (f.dealer);
        if (comp.kind == ZLINK_COMPLETION_REQUEST && comp.completion_id == held_a_id) {
            TEST_ASSERT_EQUAL_INT (ZLINK_REQUEST_OK, comp.request_result);
            got_held_reply = true;
        } else if (comp.kind == ZLINK_COMPLETION_WRITABLE && comp.completion_id == wait_corr_id) {
            TEST_ASSERT_EQUAL_INT (ZLINK_SEND_ADMITTED, comp.send_result);
            got_corr_wake = true;
        } else {
            zlink_completion_close (&comp);
            TEST_FAIL_MESSAGE ("unexpected completion in mixed correlation recovery");
        }
        zlink_completion_close (&comp);
    }

    // (3-ii) Re-saturate A correlation, then B HWM recovers while A stays request_full.
    int held_a2_ctx = 635;
    zlink_completion_id_t held_a2_id = 0;
    TEST_ASSERT_EQUAL_INT (
      ZLINK_SUBMIT_OK,
      submit_large_request (f.dealer, kCorrelationSaturateBytes, 1, &held_a2_ctx, &held_a2_id));
    received_req_t held_a2_req = recv_router_request (f.router_a);

    int wait_hwm_ctx = 636;
    zlink_completion_id_t wait_hwm_id = 0;
    {
        zlink_msg_t part;
        init_part (&part, std::string (256, 'q'));
        TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_BACKPRESSURED,
                               zlink_request (f.dealer, NULL, &part, 1, ZLINK_SEND_FLAGS_DONTWAIT,
                                              kRequestTimeoutMs, &wait_hwm_ctx, &wait_hwm_id));
        assert_part_consumed (&part);
    }
    TEST_ASSERT_EQUAL_INT (0, count_spurious_writable_within_ms (f.dealer, 80));
    drain_router_data_frames (f.router_b, filled_b, 256);
    {
        zlink_completion_t comp = recv_completion_blocking (f.dealer);
        TEST_ASSERT_EQUAL_INT (ZLINK_COMPLETION_WRITABLE, comp.kind);
        TEST_ASSERT_EQUAL_UINT64 (wait_hwm_id, comp.completion_id);
        TEST_ASSERT_EQUAL_INT (ZLINK_SEND_ADMITTED, comp.send_result);
        zlink_completion_close (&comp);
    }
    {
        zlink_msg_t part;
        init_part (&part, std::string (256, 'q'));
        zlink_completion_id_t req_id = 0;
        TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_OK,
                               zlink_request (f.dealer, NULL, &part, 1, ZLINK_SEND_FLAGS_DONTWAIT,
                                              kRequestTimeoutMs, NULL, &req_id));
        assert_part_consumed (&part);
        received_req_t req = recv_router_request (f.router_b);
        send_router_reply (f.router_b, req, "ok-b");
        zlink_completion_t comp = recv_completion_blocking (f.dealer);
        TEST_ASSERT_EQUAL_INT (ZLINK_COMPLETION_REQUEST, comp.kind);
        TEST_ASSERT_EQUAL_UINT64 (req_id, comp.completion_id);
        TEST_ASSERT_EQUAL_INT (ZLINK_REQUEST_OK, comp.request_result);
        zlink_completion_close (&comp);
    }

    send_router_reply (f.router_a, held_a2_req, "ok-a2");
    {
        zlink_completion_t comp = recv_completion_blocking (f.dealer);
        TEST_ASSERT_EQUAL_INT (ZLINK_COMPLETION_REQUEST, comp.kind);
        TEST_ASSERT_EQUAL_UINT64 (held_a2_id, comp.completion_id);
        TEST_ASSERT_EQUAL_INT (ZLINK_REQUEST_OK, comp.request_result);
        zlink_completion_close (&comp);
    }
    test_context_socket_close_zero_linger (router_c);
    test_context_socket_close_zero_linger (router_d);
    f.close ();
}

// A two-part request is accepted by B (weight 300) for part 0, hits HWM on part 1, rolls back and
// moves to A (weight 100). No bytes and no request correlation (count or work) stay on B.
void test_dealer_request_dontwait_multipart_hwm_mid_record_rollback ()
{
    two_router_fixture_t f;
    f.setup (true);

    // Saturate ONLY B (weight 300) while A has weight 0.
    set_router_weight (f.router_a, 0);
    f.wait_monitor_event (ZLINK_EVENT_PEER_WEIGHT_CHANGED, "A", true, 0);
    int fill_ctx = 640;
    zlink_completion_id_t fill_wait_id = 0;
    const size_t filled_b =
      saturate_sole_router_hwm (f.dealer, f.router_b, g_monitor, &fill_ctx, &fill_wait_id);

    // Raise dealer SNDHWM by 4 KiB while router B stays unread and TCP remains
    // saturated. Pipe B regains write credit immediately without draining the
    // kernel buffer, so its in-flight byte count stays near 40 KiB regardless
    // of OS socket buffer size or write batch cap: part 0 (256 B, 320 B
    // accounted) fits in the added 4 KiB headroom, and part 1 (36 KiB, 36928 B
    // accounted) exceeds the raised HWM mid-record.
    const size_t kPart0Bytes = 256;
    const size_t kPart1Bytes = 36 * 1024;
    const uint64_t kStepUpSndHwm = 40960u + 4096u;
    set_u64_opt (f.dealer, ZLINK_OPT_SNDHWM, kStepUpSndHwm);
    {
        zlink_completion_t comp = recv_completion_blocking (f.dealer);
        TEST_ASSERT_EQUAL_INT (ZLINK_COMPLETION_WRITABLE, comp.kind);
        TEST_ASSERT_EQUAL_UINT64 (fill_wait_id, comp.completion_id);
        TEST_ASSERT_EQUAL_INT (ZLINK_SEND_ADMITTED, comp.send_result);
        zlink_completion_close (&comp);
    }

    zlink_monitor_status_t st_before;
    memset (&st_before, 0, sizeof (st_before));
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, zlink_monitor_status (g_monitor, &st_before));
    printf ("multipart_rollback_setup: filled_b=%zu in_flight_before=%llu step_up_hwm=%llu\n",
            filled_b, static_cast<unsigned long long> (st_before.snd_bytes_in_flight),
            static_cast<unsigned long long> (kStepUpSndHwm));
    fflush (stdout);
    const uint64_t part0_accounted = kPart0Bytes + sizeof (zlink_msg_t);
    const uint64_t part1_accounted = kPart1Bytes + sizeof (zlink_msg_t);
    TEST_ASSERT_GREATER_OR_EQUAL_UINT64_MESSAGE (
      39000u, st_before.snd_bytes_in_flight,
      "pipe B should remain saturated near 40 KiB in flight");
    TEST_ASSERT_LESS_OR_EQUAL_UINT64_MESSAGE (
      kStepUpSndHwm, st_before.snd_bytes_in_flight + part0_accounted,
      "pipe B should have headroom for part 0 after SNDHWM step-up");
    TEST_ASSERT_GREATER_THAN_UINT64_MESSAGE (
      kStepUpSndHwm, st_before.snd_bytes_in_flight + part0_accounted + part1_accounted,
      "pipe B should exceed raised SNDHWM on part 1 mid-record");

    // Restore A weight=100; B (weight 300) is selected FIRST, accepts part 0,
    // hits HWM on part 1, rolls back part 0 + correlation on B, and bypasses to A.
    set_router_weight (f.router_a, kWeightA);
    f.wait_monitor_event (ZLINK_EVENT_PEER_WEIGHT_CHANGED, "A", true, kWeightA);

    zlink_msg_t parts[2];
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, zlink_msg_init_size (&parts[0], kPart0Bytes));
    memset (zlink_msg_data (&parts[0]), 'm', kPart0Bytes);
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, zlink_msg_init_size (&parts[1], kPart1Bytes));
    memset (zlink_msg_data (&parts[1]), 'n', kPart1Bytes);

    int mp_ctx = 641;
    zlink_completion_id_t mp_id = 0;
    TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_OK,
                           zlink_request (f.dealer, NULL, parts, 2, ZLINK_SEND_FLAGS_DONTWAIT,
                                          kRequestTimeoutMs, &mp_ctx, &mp_id));
    TEST_ASSERT_NOT_EQUAL (0, mp_id);
    assert_part_consumed (&parts[0]);
    assert_part_consumed (&parts[1]);

    // Router A must receive the intact 2-part request.
    {
        const zlink_routing_id_t *source = NULL;
        zlink_reply_token_t token = 0;
        zlink_msg_t rparts[2];
        TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, zlink_msg_init (&rparts[0]));
        TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, zlink_msg_init (&rparts[1]));
        size_t rcount = 0;
        TEST_ASSERT_EQUAL_INT (ZLINK_RECV_OK,
                               zlink_router_recv (f.router_a, &source, &token, rparts, 2, &rcount,
                                                  ZLINK_RECV_FLAGS_NONE));
        TEST_ASSERT_NOT_NULL (source);
        TEST_ASSERT_NOT_EQUAL (0, token);
        TEST_ASSERT_EQUAL_UINT64 (2, rcount);
        TEST_ASSERT_EQUAL_UINT64 (kPart0Bytes, zlink_msg_size (&rparts[0]));
        TEST_ASSERT_EQUAL_UINT64 (kPart1Bytes, zlink_msg_size (&rparts[1]));
        received_req_t req;
        req.source = *source;
        req.token = token;
        zlink_multipart_close (rparts, 2);
        send_router_reply (f.router_a, req, "ok-a-mp");
    }
    {
        zlink_completion_t comp = recv_completion_blocking (f.dealer);
        TEST_ASSERT_EQUAL_INT (ZLINK_COMPLETION_REQUEST, comp.kind);
        TEST_ASSERT_EQUAL_UINT64 (mp_id, comp.completion_id);
        TEST_ASSERT_EQUAL_INT (ZLINK_REQUEST_OK, comp.request_result);
        zlink_completion_close (&comp);
    }

    // Drain all filler frames from B: zero leaked partial frames.
    drain_router_data_frames (f.router_b, filled_b, 256);
    received_req_t unexpected_b;
    TEST_ASSERT_FALSE_MESSAGE (try_recv_router_request (f.router_b, &unexpected_b),
                               "rolled-back pipe B leaked a frame to router B");

    // Prove zero residual byte accounting AND zero residual correlation
    // count/work on rolled-back pipe B:
    // 1. Set A weight=0 so ONLY pipe B is eligible, confirm pipe B is
    //    write-active via a 1-byte DATA probe drained by router B (so session
    //    I/O has published all reads through that probe).
    // 2. Submit a 64 KiB request (65600B accounted > 45056B SNDHWM, and
    //    request_correlation_work_charge > 32 MiB work budget).
    //    Pipe B admits it ONLY if BOTH:
    //    - in_flight == 0 && _out_incomplete_bytes == 0 (empty-pipe HWM
    //      oversize rule, observable via oversize_message_admission_count), AND
    //    - _request_correlation_count == 0 && _request_correlation_work == 0
    //      (empty-pair correlation rule).
    set_router_weight (f.router_a, 0);
    f.wait_monitor_event (ZLINK_EVENT_PEER_WEIGHT_CHANGED, "A", true, 0);
    {
        int active_ctx = 643;
        zlink_completion_id_t active_wait_id = 0;
        zlink_msg_t probe;
        init_part (&probe, "p");
        const zlink_submit_result_t prc =
          zlink_send (f.dealer, &probe, 1, ZLINK_SEND_FLAGS_DONTWAIT, &active_ctx, &active_wait_id);
        assert_part_consumed (&probe);
        if (prc == ZLINK_SUBMIT_BACKPRESSURED) {
            TEST_ASSERT_NOT_EQUAL (0, active_wait_id);
            zlink_completion_t comp = recv_completion_blocking (f.dealer);
            TEST_ASSERT_EQUAL_INT (ZLINK_COMPLETION_WRITABLE, comp.kind);
            TEST_ASSERT_EQUAL_UINT64 (active_wait_id, comp.completion_id);
            zlink_completion_close (&comp);
            init_part (&probe, "p");
            TEST_ASSERT_EQUAL_INT (
              ZLINK_SUBMIT_OK,
              zlink_send (f.dealer, &probe, 1, ZLINK_SEND_FLAGS_DONTWAIT, NULL, NULL));
            assert_part_consumed (&probe);
        } else {
            TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_OK, prc);
        }
        drain_router_data_frames (f.router_b, 1, 1);
    }

    zlink_monitor_status_t st_pre_probe;
    memset (&st_pre_probe, 0, sizeof (st_pre_probe));
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, zlink_monitor_status (g_monitor, &st_pre_probe));
    TEST_ASSERT_EQUAL_UINT64 (0, st_pre_probe.oversize_message_admission_count);

    int probe_ctx = 642;
    zlink_completion_id_t probe_id = 0;
    TEST_ASSERT_EQUAL_INT_MESSAGE (
      ZLINK_SUBMIT_OK,
      submit_large_request (f.dealer, kCorrelationSaturateBytes, 1, &probe_ctx, &probe_id),
      "pipe B rejected 64 KiB request: residual bytes or correlation count/work leaked after HWM "
      "rollback");

    zlink_monitor_status_t st_post_probe;
    memset (&st_post_probe, 0, sizeof (st_post_probe));
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, zlink_monitor_status (g_monitor, &st_post_probe));
    printf ("multipart_rollback: filled_b=%zu oversize_count=%llu\n", filled_b,
            static_cast<unsigned long long> (st_post_probe.oversize_message_admission_count));
    fflush (stdout);
    TEST_ASSERT_EQUAL_UINT64_MESSAGE (
      1, st_post_probe.oversize_message_admission_count,
      "pipe B did not admit 64 KiB probe via empty-pipe (in_flight == 0) path");

    received_req_t b_req = recv_router_request (f.router_b);
    send_router_reply (f.router_b, b_req, "ok-b-64k");
    {
        zlink_completion_t comp = recv_completion_blocking (f.dealer);
        TEST_ASSERT_EQUAL_INT (ZLINK_COMPLETION_REQUEST, comp.kind);
        TEST_ASSERT_EQUAL_UINT64 (probe_id, comp.completion_id);
        TEST_ASSERT_EQUAL_INT (ZLINK_REQUEST_OK, comp.request_result);
        zlink_completion_close (&comp);
    }
    assert_no_completion (f.dealer);
    f.close ();
}
}

int main ()
{
    setup_test_environment ();

    UNITY_BEGIN ();
    RUN_TEST (test_dealer_request_dontwait_bypasses_paused_router);
    RUN_TEST (test_dealer_request_dontwait_bypasses_hwm_full_router);
    RUN_TEST (test_dealer_request_weight_zero_drains_inflight_replies);
    RUN_TEST (test_dealer_disconnect_b_preserves_a_requests_and_wait_token);
    RUN_TEST (test_dealer_request_dontwait_bypasses_request_full_router);
    RUN_TEST (test_dealer_request_dontwait_wait_wakes_on_new_router_connect);
    RUN_TEST (test_dealer_request_dontwait_multithread_ratio_and_writable_order);
    RUN_TEST (test_dealer_request_no_spurious_writable_from_dealer_peer);
    RUN_TEST (test_dealer_request_no_spurious_writable_from_request_full_router);
    RUN_TEST (test_dealer_request_wake_matrix_all_hwm);
    RUN_TEST (test_dealer_request_wake_matrix_mixed_reqfull_and_hwm);
    RUN_TEST (test_dealer_request_dontwait_multipart_hwm_mid_record_rollback);
    return UNITY_END ();
}
