/* SPDX-License-Identifier: MPL-2.0 */

#include "testutil.hpp"
#include "contract_socket_pair_fixture.hpp"
#include "testutil_monitoring.hpp"
#include "testutil_unity.hpp"
#include "testutil_zmp_wire.hpp"
#include "api/socket/socket_api_internal.hpp"
#include "core/pipe.hpp"
#include "sockets/dealer/dealer.hpp"

#include <unity.h>
#include <atomic>
#include <chrono>
#include <cstring>
#include <cstdio>
#include <string>
#include <thread>
#include <vector>

#ifndef ZLINK_HAVE_WINDOWS
#include <arpa/inet.h>
#include <netinet/in.h>
#include <sys/socket.h>
#include <sys/time.h>
#include <unistd.h>
#endif

void setUp ()
{
    setup_test_context ();
}

void tearDown ()
{
    teardown_test_context ();
}

namespace
{
void *create_sync_socket (int type_)
{
    void *socket = zlink_socket (get_test_context (), static_cast<zlink_socket_type_t> (type_));
    TEST_ASSERT_NOT_NULL (socket);
    return socket;
}

void close_sync_socket (void *socket_)
{
    TEST_ASSERT_SUCCESS_ERRNO (zlink_close (socket_));
}

void close_raw_fd (fd_t fd_)
{
#ifdef ZLINK_HAVE_WINDOWS
    closesocket (fd_);
#else
    close (fd_);
#endif
}

void set_raw_recv_timeout (fd_t fd_, int timeout_ms_)
{
#ifdef ZLINK_HAVE_WINDOWS
    DWORD timeout = static_cast<DWORD> (timeout_ms_);
    setsockopt (fd_, SOL_SOCKET, SO_RCVTIMEO,
                reinterpret_cast<const char *> (&timeout), sizeof (timeout));
#else
    struct timeval tv;
    tv.tv_sec = timeout_ms_ / 1000;
    tv.tv_usec = (timeout_ms_ % 1000) * 1000;
    setsockopt (fd_, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof (tv));
#endif
}

bool raw_send_all (fd_t fd_, const unsigned char *buf_, size_t size_)
{
    size_t offset = 0;
    while (offset < size_) {
#ifdef ZLINK_HAVE_WINDOWS
        const int rc = send (fd_, reinterpret_cast<const char *> (buf_ + offset),
                             static_cast<int> (size_ - offset), 0);
#else
        const ssize_t rc =
          send (fd_, buf_ + offset, size_ - offset, MSG_NOSIGNAL);
#endif
        if (rc <= 0)
            return false;
        offset += static_cast<size_t> (rc);
    }
    return true;
}

bool raw_recv_all (fd_t fd_, unsigned char *buf_, size_t size_)
{
    size_t offset = 0;
    while (offset < size_) {
#ifdef ZLINK_HAVE_WINDOWS
        const int rc = recv (fd_, reinterpret_cast<char *> (buf_ + offset),
                             static_cast<int> (size_ - offset), 0);
#else
        const ssize_t rc = recv (fd_, buf_ + offset, size_ - offset, 0);
#endif
        if (rc <= 0)
            return false;
        offset += static_cast<size_t> (rc);
    }
    return true;
}

bool raw_recv_zmp_frame (fd_t fd_,
                         unsigned char *flags_out_,
                         unsigned char *kind_out_,
                         std::vector<unsigned char> *body_out_)
{
    unsigned char header[8];
    if (!raw_recv_all (fd_, header, sizeof (header)))
        return false;
    if (header[0] != test_zmp_wire::zmp_magic
        || header[1] != test_zmp_wire::zmp_version)
        return false;
    const unsigned char flags = header[2];
    const unsigned char kind = header[3];
    const uint32_t body_len = test_zmp_wire::get_uint32 (&header[4]);
    const bool extended = test_zmp_wire::zmp_is_request_reply_kind (kind);
    if (extended) {
        unsigned char seq[8];
        if (!raw_recv_all (fd_, seq, sizeof (seq)))
            return false;
    }
    body_out_->resize (body_len);
    if (body_len > 0 && !raw_recv_all (fd_, &(*body_out_)[0], body_len))
        return false;
    if (flags_out_)
        *flags_out_ = flags;
    if (kind_out_)
        *kind_out_ = kind;
    return true;
}

fd_t open_loopback_listener (std::string *endpoint_out_)
{
    fd_t fd = socket (AF_INET, SOCK_STREAM, 0);
    TEST_ASSERT_TRUE (fd != retired_fd);
    int yes = 1;
    setsockopt (fd, SOL_SOCKET, SO_REUSEADDR,
                reinterpret_cast<const char *> (&yes), sizeof (yes));
    struct sockaddr_in addr;
    memset (&addr, 0, sizeof (addr));
    addr.sin_family = AF_INET;
    addr.sin_addr.s_addr = htonl (INADDR_LOOPBACK);
    addr.sin_port = 0;
    TEST_ASSERT_EQUAL_INT (
      0, bind (fd, reinterpret_cast<struct sockaddr *> (&addr), sizeof (addr)));
    TEST_ASSERT_EQUAL_INT (0, listen (fd, 4));
    socklen_t len = sizeof (addr);
    TEST_ASSERT_EQUAL_INT (
      0, getsockname (fd, reinterpret_cast<struct sockaddr *> (&addr), &len));
    char ep[64];
    snprintf (ep, sizeof (ep), "tcp://127.0.0.1:%u",
              static_cast<unsigned int> (ntohs (addr.sin_port)));
    *endpoint_out_ = ep;
    return fd;
}

std::vector<unsigned char> build_router_hello_frame (const char *rid_)
{
    const size_t rid_len = strlen (rid_);
    std::vector<unsigned char> body;
    body.push_back (test_zmp_wire::zmp_control_hello);
    body.push_back (test_zmp_wire::socket_router);
    body.push_back (static_cast<unsigned char> (rid_len));
    body.insert (body.end (), rid_, rid_ + rid_len);
    return test_zmp_wire::control_frame (body);
}

std::vector<unsigned char> build_router_ready_frame (
  const char *rid_,
  bool include_weight_,
  const unsigned char *weight_bytes_,
  size_t weight_len_)
{
    std::vector<unsigned char> body (1, test_zmp_wire::zmp_control_ready);
    test_zmp_wire::zmp_metadata::append_property (body, "Socket-Type", "ROUTER", 6);
    test_zmp_wire::zmp_metadata::append_property (body, "Routing-Id", rid_,
                                                  strlen (rid_));
    const unsigned char max_msg[8] = {};
    test_zmp_wire::zmp_metadata::append_property (
      body, "Zlink-Max-Message-Size", max_msg, sizeof (max_msg));
    const unsigned char lane_count = 1;
    test_zmp_wire::zmp_metadata::append_property (
      body, "Zlink-Lane-Count", &lane_count, sizeof (lane_count));
    const unsigned char lane = 0;
    test_zmp_wire::zmp_metadata::append_property (
      body, "Zlink-Lane", &lane, sizeof (lane));
    if (include_weight_) {
        test_zmp_wire::zmp_metadata::append_property (
          body, "Zlink-Weight", weight_bytes_, weight_len_);
    }
    return test_zmp_wire::control_frame (body);
}

std::vector<unsigned char> build_weight_control_frame (uint32_t weight_)
{
    std::vector<unsigned char> body;
    const char name[] = "WEIGHT";
    body.insert (body.end (), name, name + 6);
    unsigned char w[4];
    test_zmp_wire::put_uint32 (w, weight_);
    body.insert (body.end (), w, w + 4);
    return test_zmp_wire::control_frame (body);
}

bool wait_monitor_event (void *monitor_,
                         uint64_t expected_event_,
                         zlink_monitor_event_t *event_out_,
                         int *weight_changed_count_,
                         int timeout_ms_)
{
    const int step_ms = 20;
    int waited = 0;
    while (waited < timeout_ms_) {
        zlink_monitor_event_t ev;
        memset (&ev, 0, sizeof (ev));
        if (recv_monitor_event_from_socket (monitor_, &ev, ZLINK_DONTWAIT) == 0) {
            if (weight_changed_count_
                && ev.event == ZLINK_EVENT_PEER_WEIGHT_CHANGED)
                ++(*weight_changed_count_);
            if (ev.event == expected_event_) {
                if (event_out_)
                    *event_out_ = ev;
                return true;
            }
            continue;
        }
        msleep (step_ms);
        waited += step_ms;
    }
    return false;
}

int count_weight_changed_events (void *monitor_, int window_ms_)
{
    int count = 0;
    const int step_ms = 20;
    int waited = 0;
    while (waited < window_ms_) {
        zlink_monitor_event_t ev;
        memset (&ev, 0, sizeof (ev));
        if (recv_monitor_event_from_socket (monitor_, &ev, ZLINK_DONTWAIT) == 0) {
            if (ev.event == ZLINK_EVENT_PEER_WEIGHT_CHANGED)
                ++count;
            continue;
        }
        msleep (step_ms);
        waited += step_ms;
    }
    return count;
}

}

int recv_one_weighted_router_index (void *router1_, void *router2_)
{
    void *routers[] = {router1_, router2_};
    for (size_t i = 0; i != 2; ++i) {
        char buffer[32];
        zlink_routing_id_t source = {};
        const int size = test_recv_router (
          routers[i], buffer, sizeof (buffer), ZLINK_DONTWAIT, &source);
        if (size < 0) {
            TEST_ASSERT_EQUAL_INT (EAGAIN, errno);
            continue;
        }
        TEST_ASSERT_GREATER_THAN_INT (0, source.size);
        TEST_ASSERT_EQUAL_INT (1, size);
        TEST_ASSERT_EQUAL_MEMORY ("x", buffer, 1);
        return static_cast<int> (i);
    }
    return -1;
}

void test_unpaired_inproc_peer_weight_is_not_application_data ()
{
    void *dealer = create_sync_socket (ZLINK_SOCKET_DEALER);
    void *router1 = create_sync_socket (ZLINK_SOCKET_ROUTER);
    void *router2 = create_sync_socket (ZLINK_SOCKET_ROUTER);
    const int weight1 = 1;
    const int weight2 = 3;
    TEST_ASSERT_EQUAL_INT (
      ZLINK_CONFIG_OK,
      zlink_set_router_option (router1, ZLINK_ROUTER_OPT_WEIGHT, &weight1,
                               sizeof (weight1)));
    TEST_ASSERT_EQUAL_INT (
      ZLINK_CONFIG_OK,
      zlink_set_router_option (router2, ZLINK_ROUTER_OPT_WEIGHT, &weight2,
                               sizeof (weight2)));
    contract_socket_pair_t first_pair (dealer, router1, 0);
    contract_socket_pair_t second_pair (dealer, router2, 0);
    first_pair.pump ();
    second_pair.pump ();
    zlink::dealer_t *const dealer_core = static_cast<zlink::dealer_t *> (
      as_socket_handle (dealer).socket);
    TEST_ASSERT_EQUAL_UINT32 (1, dealer_core->test_peer_weight_count (1));
    TEST_ASSERT_EQUAL_UINT32 (1, dealer_core->test_peer_weight_count (3));
    char raw[32];
    TEST_ASSERT_EQUAL_INT (
      -1, zlink_recv (dealer, raw, sizeof (raw), ZLINK_DONTWAIT));
    TEST_ASSERT_EQUAL_INT (EAGAIN, zlink_errno ());

    int counts[2] = {0, 0};
    for (int i = 0; i < 40; ++i) {
        zlink::msg_t message;
        TEST_ASSERT_SUCCESS_ERRNO (message.init_size (1));
        memcpy (message.data (), "x", 1);
        TEST_ASSERT_SUCCESS_ERRNO (dealer_core->send (&message, 0));
        TEST_ASSERT_SUCCESS_ERRNO (message.close ());
        first_pair.pump ();
        second_pair.pump ();
        const int selected = recv_one_weighted_router_index (router1, router2);
        TEST_ASSERT_TRUE (selected == 0 || selected == 1);
        ++counts[selected];
    }
    TEST_ASSERT_EQUAL_INT (10, counts[0]);
    TEST_ASSERT_EQUAL_INT (30, counts[1]);

    //  Zero removes one peer from selection immediately. The update still
    //  travels only as an owner command, so a raw receive remains empty.
    const int zero = 0;
    const int one = 1;
    TEST_ASSERT_EQUAL_INT (
      ZLINK_CONFIG_OK,
      zlink_set_router_option (router1, ZLINK_ROUTER_OPT_WEIGHT, &zero,
                               sizeof (zero)));
    TEST_ASSERT_EQUAL_INT (
      ZLINK_CONFIG_OK,
      zlink_set_router_option (router2, ZLINK_ROUTER_OPT_WEIGHT, &one,
                               sizeof (one)));
    first_pair.pump ();
    second_pair.pump ();
    TEST_ASSERT_EQUAL_UINT32 (1, dealer_core->test_peer_weight_count (0));
    TEST_ASSERT_EQUAL_UINT32 (1, dealer_core->test_peer_weight_count (1));
    for (int i = 0; i < 12; ++i) {
        zlink::msg_t message;
        TEST_ASSERT_SUCCESS_ERRNO (message.init_size (1));
        memcpy (message.data (), "x", 1);
        TEST_ASSERT_SUCCESS_ERRNO (dealer_core->send (&message, 0));
        TEST_ASSERT_SUCCESS_ERRNO (message.close ());
        first_pair.pump ();
        second_pair.pump ();
        TEST_ASSERT_EQUAL_INT (
          1, recv_one_weighted_router_index (router1, router2));
    }
    TEST_ASSERT_EQUAL_INT (
      -1, zlink_recv (dealer, raw, sizeof (raw), ZLINK_DONTWAIT));
    TEST_ASSERT_EQUAL_INT (EAGAIN, zlink_errno ());

    close_sync_socket (router2);
    close_sync_socket (router1);
    close_sync_socket (dealer);
}

void test_zmp_initial_weight_zero_from_ready_metadata ()
{
    std::string endpoint;
    fd_t listener = open_loopback_listener (&endpoint);
    std::atomic<bool> peer_ok (false);

    std::thread mock_peer ([listener, &peer_ok] () {
        fd_t client = accept (listener, NULL, NULL);
        if (client == retired_fd)
            return;
        set_raw_recv_timeout (client, 2000);
        unsigned char flags = 0;
        unsigned char kind = 0;
        std::vector<unsigned char> body;
        if (!raw_recv_zmp_frame (client, &flags, &kind, &body)) {
            close_raw_fd (client);
            return;
        }
        const std::vector<unsigned char> hello = build_router_hello_frame ("R0");
        if (!raw_send_all (client, &hello[0], hello.size ())) {
            close_raw_fd (client);
            return;
        }
        if (!raw_recv_zmp_frame (client, &flags, &kind, &body)) {
            close_raw_fd (client);
            return;
        }
        const unsigned char zero_weight[4] = {0, 0, 0, 0};
        const std::vector<unsigned char> ready =
          build_router_ready_frame ("R0", true, zero_weight, sizeof (zero_weight));
        peer_ok.store (raw_send_all (client, &ready[0], ready.size ()));
        msleep (300);
        close_raw_fd (client);
    });

    void *dealer = create_sync_socket (ZLINK_SOCKET_DEALER);
    zlink_socket_monitor_open_options_t mon_opts = {};
    mon_opts.events =
      ZLINK_EVENT_CONNECTION_READY | ZLINK_EVENT_PEER_WEIGHT_CHANGED;
    void *monitor = zlink_socket_monitor_open (dealer, &mon_opts);
    TEST_ASSERT_NOT_NULL (monitor);

    TEST_ASSERT_SUCCESS_ERRNO (zlink_connect (dealer, endpoint.c_str ()));

    int weight_changed = 0;
    zlink_monitor_event_t ev = {};
    const bool ready_seen = wait_monitor_event (
      monitor, ZLINK_EVENT_CONNECTION_READY, &ev, &weight_changed, 3000);

    zlink::dealer_t *const dealer_core =
      static_cast<zlink::dealer_t *> (as_socket_handle (dealer).socket);
    const uint32_t w0_count =
      ready_seen ? dealer_core->test_peer_weight_count (0) : 0;
    const uint32_t w100_count =
      ready_seen ? dealer_core->test_peer_weight_count (100) : 0;

    int send_rc = -2;
    int send_err = 0;
    if (ready_seen) {
        send_rc = zlink_send (dealer, "x", 1, ZLINK_DONTWAIT);
        send_err = send_rc < 0 ? zlink_errno () : 0;
        weight_changed += count_weight_changed_events (monitor, 100);
    }

    mock_peer.join ();
    close_raw_fd (listener);
    close_sync_socket (monitor);
    close_sync_socket (dealer);

    TEST_ASSERT_TRUE (peer_ok.load ());
    TEST_ASSERT_TRUE (ready_seen);
    TEST_ASSERT_EQUAL_UINT32 (1, w0_count);
    TEST_ASSERT_EQUAL_UINT32 (0, w100_count);
    TEST_ASSERT_EQUAL_INT (-1, send_rc);
    TEST_ASSERT_EQUAL_INT (EAGAIN, send_err);
    TEST_ASSERT_EQUAL_INT (1, weight_changed);
}

void test_zmp_router_weight_zero_end_to_end ()
{
    void *router = create_sync_socket (ZLINK_SOCKET_ROUTER);
    const int zero = 0;
    TEST_ASSERT_EQUAL_INT (
      ZLINK_CONFIG_OK,
      zlink_set_router_option (router, ZLINK_ROUTER_OPT_WEIGHT, &zero,
                               sizeof (zero)));
    char endpoint[256];
    test_bind (router, "tcp://127.0.0.1:*", endpoint, sizeof (endpoint));

    void *dealer = create_sync_socket (ZLINK_SOCKET_DEALER);
    zlink_socket_monitor_open_options_t mon_opts = {};
    mon_opts.events =
      ZLINK_EVENT_CONNECTION_READY | ZLINK_EVENT_PEER_WEIGHT_CHANGED;
    void *monitor = zlink_socket_monitor_open (dealer, &mon_opts);
    TEST_ASSERT_NOT_NULL (monitor);

    TEST_ASSERT_SUCCESS_ERRNO (zlink_connect (dealer, endpoint));

    int weight_changed = 0;
    zlink_monitor_event_t ev = {};
    const bool ready_seen = wait_monitor_event (
      monitor, ZLINK_EVENT_CONNECTION_READY, &ev, &weight_changed, 3000);

    int send_rc = -2;
    int send_err = 0;
    int recv_rc = -2;
    int recv_err = 0;
    if (ready_seen) {
        send_rc = zlink_send (dealer, "x", 1, ZLINK_DONTWAIT);
        send_err = send_rc < 0 ? zlink_errno () : 0;

        char buf[16];
        zlink_routing_id_t source = {};
        recv_rc =
          test_recv_router (router, buf, sizeof (buf), ZLINK_DONTWAIT, &source);
        recv_err = recv_rc < 0 ? zlink_errno () : 0;

        weight_changed += count_weight_changed_events (monitor, 100);
    }

    close_sync_socket (monitor);
    close_sync_socket (dealer);
    close_sync_socket (router);

    TEST_ASSERT_TRUE (ready_seen);
    TEST_ASSERT_EQUAL_INT (-1, send_rc);
    TEST_ASSERT_EQUAL_INT (EAGAIN, send_err);
    TEST_ASSERT_EQUAL_INT (-1, recv_rc);
    TEST_ASSERT_EQUAL_INT (EAGAIN, recv_err);
    TEST_ASSERT_EQUAL_INT (1, weight_changed);
}

void test_zmp_legacy_ready_without_weight_defaults_to_100_and_updates ()
{
    std::string endpoint;
    fd_t listener = open_loopback_listener (&endpoint);
    std::atomic<bool> got_app_msg (false);
    std::atomic<bool> sent_weight_update (false);

    std::thread mock_peer ([listener, &got_app_msg, &sent_weight_update] () {
        fd_t client = accept (listener, NULL, NULL);
        if (client == retired_fd)
            return;
        set_raw_recv_timeout (client, 3000);
        unsigned char flags = 0;
        unsigned char kind = 0;
        std::vector<unsigned char> body;
        if (!raw_recv_zmp_frame (client, &flags, &kind, &body)) {
            close_raw_fd (client);
            return;
        }
        const std::vector<unsigned char> hello = build_router_hello_frame ("RL");
        if (!raw_send_all (client, &hello[0], hello.size ())) {
            close_raw_fd (client);
            return;
        }
        if (!raw_recv_zmp_frame (client, &flags, &kind, &body)) {
            close_raw_fd (client);
            return;
        }
        const std::vector<unsigned char> ready =
          build_router_ready_frame ("RL", false, NULL, 0);
        if (!raw_send_all (client, &ready[0], ready.size ())) {
            close_raw_fd (client);
            return;
        }
        while (raw_recv_zmp_frame (client, &flags, &kind, &body)) {
            if (!(flags & test_zmp_wire::zmp_flag_control)) {
                if (body.size () == 2 && memcmp (&body[0], "hi", 2) == 0) {
                    got_app_msg.store (true);
                    break;
                }
            }
        }
        const std::vector<unsigned char> weight_cmd =
          build_weight_control_frame (0);
        sent_weight_update.store (
          raw_send_all (client, &weight_cmd[0], weight_cmd.size ()));
        msleep (300);
        close_raw_fd (client);
    });

    void *dealer = create_sync_socket (ZLINK_SOCKET_DEALER);
    zlink_socket_monitor_open_options_t mon_opts = {};
    mon_opts.events =
      ZLINK_EVENT_CONNECTION_READY | ZLINK_EVENT_PEER_WEIGHT_CHANGED;
    void *monitor = zlink_socket_monitor_open (dealer, &mon_opts);
    TEST_ASSERT_NOT_NULL (monitor);

    TEST_ASSERT_SUCCESS_ERRNO (zlink_connect (dealer, endpoint.c_str ()));

    int weight_changed = 0;
    zlink_monitor_event_t ev = {};
    const bool ready_seen = wait_monitor_event (
      monitor, ZLINK_EVENT_CONNECTION_READY, &ev, &weight_changed, 3000);

    zlink::dealer_t *const dealer_core =
      static_cast<zlink::dealer_t *> (as_socket_handle (dealer).socket);
    const uint32_t initial_w100 =
      ready_seen ? dealer_core->test_peer_weight_count (100) : 0;
    const int send_rc =
      ready_seen ? zlink_send (dealer, "hi", 2, ZLINK_DONTWAIT) : -2;
    const bool weight_event_seen =
      ready_seen && wait_monitor_event (
        monitor, ZLINK_EVENT_PEER_WEIGHT_CHANGED, &ev, NULL, 3000);
    const uint32_t updated_w0 =
      weight_event_seen ? dealer_core->test_peer_weight_count (0) : 0;

    mock_peer.join ();
    close_raw_fd (listener);
    close_sync_socket (monitor);
    close_sync_socket (dealer);

    TEST_ASSERT_TRUE (ready_seen);
    TEST_ASSERT_EQUAL_UINT32 (1, initial_w100);
    TEST_ASSERT_EQUAL_INT (2, send_rc);
    TEST_ASSERT_TRUE (weight_event_seen);
    TEST_ASSERT_EQUAL_UINT32 (1, updated_w0);
    TEST_ASSERT_TRUE (got_app_msg.load ());
    TEST_ASSERT_TRUE (sent_weight_update.load ());
}

static void run_malformed_weight_case (const unsigned char *weight_bytes_,
                                       size_t weight_len_)
{
    std::string endpoint;
    fd_t listener = open_loopback_listener (&endpoint);
    std::vector<unsigned char> wcopy (weight_bytes_, weight_bytes_ + weight_len_);

    std::thread mock_peer ([listener, wcopy] () {
        fd_t client = accept (listener, NULL, NULL);
        if (client == retired_fd)
            return;
        set_raw_recv_timeout (client, 2000);
        unsigned char flags = 0;
        unsigned char kind = 0;
        std::vector<unsigned char> body;
        if (!raw_recv_zmp_frame (client, &flags, &kind, &body)) {
            close_raw_fd (client);
            return;
        }
        const std::vector<unsigned char> hello = build_router_hello_frame ("RM");
        if (!raw_send_all (client, &hello[0], hello.size ())) {
            close_raw_fd (client);
            return;
        }
        if (!raw_recv_zmp_frame (client, &flags, &kind, &body)) {
            close_raw_fd (client);
            return;
        }
        const std::vector<unsigned char> ready =
          build_router_ready_frame ("RM", true, &wcopy[0], wcopy.size ());
        (void) raw_send_all (client, &ready[0], ready.size ());
        msleep (200);
        close_raw_fd (client);
    });

    void *dealer = create_sync_socket (ZLINK_SOCKET_DEALER);
    zlink_socket_monitor_open_options_t mon_opts = {};
    mon_opts.events = ZLINK_EVENT_CONNECTION_READY
                      | ZLINK_EVENT_HANDSHAKE_FAILED_PROTOCOL;
    void *monitor = zlink_socket_monitor_open (dealer, &mon_opts);
    TEST_ASSERT_NOT_NULL (monitor);

    TEST_ASSERT_SUCCESS_ERRNO (zlink_connect (dealer, endpoint.c_str ()));

    zlink_monitor_event_t ev = {};
    const bool proto_fail_seen = wait_monitor_event (
      monitor, ZLINK_EVENT_HANDSHAKE_FAILED_PROTOCOL, &ev, NULL, 3000);
    const uint64_t ev_value = ev.value;

    mock_peer.join ();
    close_raw_fd (listener);
    close_sync_socket (monitor);
    close_sync_socket (dealer);

    TEST_ASSERT_TRUE (proto_fail_seen);
    TEST_ASSERT_EQUAL_UINT64 (
      static_cast<uint64_t> (ZLINK_PROTOCOL_ERROR_ZMP_MALFORMED_COMMAND_READY),
      ev_value);
}

void test_zmp_malformed_ready_weight_fails_eproto ()
{
    const unsigned char short_weight[2] = {0x00, 0x64};
    run_malformed_weight_case (short_weight, sizeof (short_weight));

    const unsigned char over_max_weight[4] = {0x00, 0x00, 0x27, 0x11}; // 10001
    run_malformed_weight_case (over_max_weight, sizeof (over_max_weight));
}

const long route_wait_ms = 10000;

//  Waits until rid_ selects a route other than old_generation_. Returns the new
//  generation, or 0 when the wait limit expires.
uint64_t wait_selected_route (void *router_,
                              const zlink_routing_id_t &rid_,
                              uint64_t old_generation_)
{
    typedef std::chrono::steady_clock clock_type;
    const clock_type::time_point deadline =
      clock_type::now () + std::chrono::milliseconds (route_wait_ms);
    while (clock_type::now () < deadline) {
        zlink_router_route_t route = {};
        size_t count = 0;
        if (zlink_router_routes_snapshot (router_, &route, 1, &count)
              == ZLINK_CONFIG_OK
            && count == 1 && route.rid.size == rid_.size
            && memcmp (route.rid.data, rid_.data, rid_.size) == 0
            && route.route_generation != old_generation_)
            return route.route_generation;
        zlink_pollitem_t item = {router_, 0, ZLINK_POLLROUTE, 0};
        (void) zlink_poll (&item, 1, 100, NULL);
    }
    return 0;
}

void *connect_named_dealer (const zlink_routing_id_t &rid_, const char *endpoint_)
{
    void *dealer = create_sync_socket (ZLINK_SOCKET_DEALER);
    const int timeout_ms = static_cast<int> (route_wait_ms);
    TEST_ASSERT_SUCCESS_ERRNO (
      zlink_set_option (dealer, ZLINK_OPT_RCVTIMEO, &timeout_ms, sizeof (timeout_ms)));
    TEST_ASSERT_SUCCESS_ERRNO (zlink_set_routing_id (dealer, rid_.data, rid_.size));
    TEST_ASSERT_SUCCESS_ERRNO (zlink_connect (dealer, endpoint_));
    return dealer;
}

//  The ROUTER renames the superseded peer's pipe on every handover, and renames
//  it back when that pipe is promoted again. The superseded DEALER looks up its
//  peers by routing ID meanwhile, which reads the ROUTER-owned pipe's ID from
//  outside the ROUTER's turn.
void test_router_rid_replacement_concurrent_cold_reads ()
{
    const int replacement_count = 50;
    const char *endpoint = "inproc://router-rid-replacement-race";
    void *router = create_sync_socket (ZLINK_SOCKET_ROUTER);
    const int handover = ZLINK_RID_DUPLICATE_HANDOVER;
    TEST_ASSERT_SUCCESS_ERRNO (zlink_set_option (
      router, ZLINK_OPT_RID_DUPLICATE_POLICY, &handover, sizeof (handover)));
    TEST_ASSERT_SUCCESS_ERRNO (zlink_bind (router, endpoint));

    zlink_routing_id_t target_rid = {};
    memcpy (target_rid.data, "DUP-PEER", 8);
    target_rid.size = 8;
    zlink_routing_id_t absent_rid = {};
    memcpy (absent_rid.data, "NO-PEER", 7);
    absent_rid.size = 7;

    void *superseded = connect_named_dealer (target_rid, endpoint);
    uint64_t generation = wait_selected_route (router, target_rid, 0);
    TEST_ASSERT_NOT_EQUAL (0, generation);

    std::atomic<bool> stop (false);
    int unexpected_lookups = 0;
    std::thread lookup ([superseded, &absent_rid, &stop, &unexpected_lookups] () {
        do {
            if (zlink_disconnect_rid (superseded, &absent_rid)
                != ZLINK_CONNECT_NOT_FOUND)
                ++unexpected_lookups;
        } while (!stop.load (std::memory_order_relaxed));
    });

    int replaced = 0;
    int promoted = 0;
    for (int i = 0; i < replacement_count; ++i) {
        void *replacement = connect_named_dealer (target_rid, endpoint);
        const uint64_t replacement_generation =
          wait_selected_route (router, target_rid, generation);
        char received = 0;
        if (replacement_generation != 0
            && test_stream_send_bytes (router, &target_rid, "r", 1, 0) == 1
            && zlink_recv (replacement, &received, 1, 0) == 1 && received == 'r')
            ++replaced;
        close_sync_socket (replacement);
        generation =
          wait_selected_route (router, target_rid, replacement_generation);
        if (generation != 0)
            ++promoted;
        if (replaced != i + 1 || promoted != i + 1)
            break;
    }

    stop.store (true, std::memory_order_relaxed);
    lookup.join ();
    close_sync_socket (superseded);
    close_sync_socket (router);

    TEST_ASSERT_EQUAL_INT (replacement_count, replaced);
    TEST_ASSERT_EQUAL_INT (replacement_count, promoted);
    TEST_ASSERT_EQUAL_INT (0, unexpected_lookups);
}

//  Disconnecting right after connecting reads the ROUTER pipe's event sink while
//  the ROUTER may still be attaching that pipe on another thread.
void test_dealer_inproc_disconnect_during_router_attach ()
{
    const int disconnect_count = 1000;
    const char *endpoint = "inproc://dealer-disconnect-router-attach-race";
    void *router = create_sync_socket (ZLINK_SOCKET_ROUTER);
    TEST_ASSERT_SUCCESS_ERRNO (zlink_bind (router, endpoint));

    zlink_routing_id_t peer_rid = {};
    memcpy (peer_rid.data, "PEER", 4);
    peer_rid.size = 4;
    void *dealer = connect_named_dealer (peer_rid, endpoint);
    for (int i = 0; i < disconnect_count; ++i) {
        TEST_ASSERT_SUCCESS_ERRNO (zlink_disconnect (dealer, endpoint));
        TEST_ASSERT_SUCCESS_ERRNO (zlink_connect (dealer, endpoint));
    }
    TEST_ASSERT_EQUAL_INT (1, zlink_send (dealer, "x", 1, 0));

    close_sync_socket (dealer);
    close_sync_socket (router);
}

int main ()
{
    setup_test_environment ();
    UNITY_BEGIN ();
    RUN_TEST (test_unpaired_inproc_peer_weight_is_not_application_data);
    RUN_TEST (test_zmp_initial_weight_zero_from_ready_metadata);
    RUN_TEST (test_zmp_router_weight_zero_end_to_end);
    RUN_TEST (test_zmp_legacy_ready_without_weight_defaults_to_100_and_updates);
    RUN_TEST (test_zmp_malformed_ready_weight_fails_eproto);
    RUN_TEST (test_router_rid_replacement_concurrent_cold_reads);
    RUN_TEST (test_dealer_inproc_disconnect_during_router_attach);
    return UNITY_END ();
}
