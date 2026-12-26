/* SPDX-License-Identifier: MPL-2.0 */

#include "testutil.hpp"
#include "contract_socket_pair_fixture.hpp"
#include "testutil_monitoring.hpp"
#include "testutil_unity.hpp"
#include "testutil_zmp_wire.hpp"
#include "api/socket/socket_api_internal.hpp"
#include "core/pipe.hpp"
#include "engine/asio/asio_zmp_engine.hpp"
#include "sockets/dealer/dealer.hpp"

#include <unity.h>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstring>
#include <cstdio>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

#ifndef ZLINK_HAVE_WINDOWS
#include <arpa/inet.h>
#include <errno.h>
#include <fcntl.h>
#include <netinet/in.h>
#include <poll.h>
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

bool set_raw_recv_timeout (fd_t fd_, int timeout_ms_)
{
#ifdef ZLINK_HAVE_WINDOWS
    DWORD timeout = static_cast<DWORD> (timeout_ms_);
    return setsockopt (fd_, SOL_SOCKET, SO_RCVTIMEO,
                       reinterpret_cast<const char *> (&timeout),
                       sizeof (timeout))
           == 0;
#else
    struct timeval tv;
    tv.tv_sec = timeout_ms_ / 1000;
    tv.tv_usec = (timeout_ms_ % 1000) * 1000;
    return setsockopt (fd_, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof (tv)) == 0;
#endif
}

bool set_fd_nonblocking (fd_t fd_, bool nonblocking_)
{
#ifdef ZLINK_HAVE_WINDOWS
    u_long mode = nonblocking_ ? 1UL : 0UL;
    return ioctlsocket (fd_, FIONBIO, &mode) == 0;
#else
    const int flags = fcntl (fd_, F_GETFL, 0);
    if (flags < 0)
        return false;
    const int target =
      nonblocking_ ? (flags | O_NONBLOCK) : (flags & ~O_NONBLOCK);
    return fcntl (fd_, F_SETFL, target) == 0;
#endif
}

bool wait_fd_writable (fd_t fd_, int timeout_ms_)
{
    const auto deadline =
      std::chrono::steady_clock::now ()
      + std::chrono::milliseconds (timeout_ms_);
    while (true) {
        const auto now = std::chrono::steady_clock::now ();
        if (now >= deadline)
            return false;
        const auto remaining_ms =
          std::chrono::duration_cast<std::chrono::milliseconds> (deadline - now)
            .count ();
        const int slice_ms =
          remaining_ms < 50
            ? (remaining_ms > 0 ? static_cast<int> (remaining_ms) : 1)
            : 50;
#ifdef ZLINK_HAVE_WINDOWS
        WSAPOLLFD pfd;
        pfd.fd = fd_;
        pfd.events = POLLOUT;
        pfd.revents = 0;
        const int rc = WSAPoll (&pfd, 1, slice_ms);
        if (rc > 0 && (pfd.revents & (POLLOUT | POLLERR | POLLHUP)) != 0)
            return true;
        if (rc < 0)
            return false;
#else
        struct pollfd pfd;
        pfd.fd = fd_;
        pfd.events = POLLOUT;
        pfd.revents = 0;
        const int rc = poll (&pfd, 1, slice_ms);
        if (rc > 0 && (pfd.revents & (POLLOUT | POLLERR | POLLHUP)) != 0)
            return true;
        if (rc < 0) {
            if (errno == EINTR)
                continue;
            return false;
        }
#endif
    }
}

bool raw_send_all (fd_t fd_, const unsigned char *buf_, size_t size_)
{
    const auto deadline =
      std::chrono::steady_clock::now () + std::chrono::milliseconds (5000);
    size_t offset = 0;
    while (offset < size_) {
        const auto now = std::chrono::steady_clock::now ();
        if (now >= deadline)
            return false;
        const int remaining_ms = static_cast<int> (
          std::chrono::duration_cast<std::chrono::milliseconds> (deadline - now)
            .count ());
        if (!wait_fd_writable (fd_, remaining_ms > 0 ? remaining_ms : 1))
            return false;
#ifdef ZLINK_HAVE_WINDOWS
        const int rc = send (fd_, reinterpret_cast<const char *> (buf_ + offset),
                             static_cast<int> (size_ - offset), 0);
        if (rc == SOCKET_ERROR && WSAGetLastError () == WSAEWOULDBLOCK)
            continue;
#else
        const ssize_t rc =
          send (fd_, buf_ + offset, size_ - offset, MSG_NOSIGNAL);
        if (rc < 0
            && (errno == EINTR || errno == EAGAIN || errno == EWOULDBLOCK))
            continue;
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

namespace
{
struct ready_weight_hook_state_t
{
    ready_weight_hook_state_t (zlink::socket_base_t *target_,
                               bool initiator_,
                               uint64_t min_generation_) :
        target (target_),
        initiator (initiator_),
        min_generation (min_generation_),
        gen1_seen (false),
        gen1_pair_id (0),
        gen1_generation (0),
        gen2_pair_id (0),
        gen2_generation (0),
        hit (false),
        proceed (false)
    {
    }

    zlink::socket_base_t *target;
    bool initiator;
    uint64_t min_generation;
    std::mutex mutex;
    std::condition_variable cv;
    bool gen1_seen;
    uint64_t gen1_pair_id;
    uint64_t gen1_generation;
    uint64_t gen2_pair_id;
    uint64_t gen2_generation;
    bool hit;
    bool proceed;
};

void on_ready_built_pause (zlink::socket_base_t *socket_,
                           bool initiator_,
                           zlink::transport_lane_t lane_,
                           uint64_t pair_id_,
                           uint64_t generation_,
                           void *userdata_)
{
    ready_weight_hook_state_t *const state =
      static_cast<ready_weight_hook_state_t *> (userdata_);
    if (!state || socket_ != state->target || initiator_ != state->initiator
        || lane_ != zlink::transport_lane_application)
        return;

    std::unique_lock<std::mutex> lock (state->mutex);
    if (generation_ < state->min_generation) {
        if (!state->gen1_seen) {
            state->gen1_seen = true;
            state->gen1_pair_id = pair_id_;
            state->gen1_generation = generation_;
        }
        return;
    }
    if (state->hit)
        return;
    state->gen2_pair_id = pair_id_;
    state->gen2_generation = generation_;
    state->hit = true;
    state->cv.notify_all ();
    state->cv.wait (lock, [state] () { return state->proceed; });
}

void release_ready_built_hook (ready_weight_hook_state_t *state_)
{
    zlink::test_set_zmp_ready_built_hook (NULL, NULL);
    {
        std::lock_guard<std::mutex> lock (state_->mutex);
        state_->proceed = true;
        state_->cv.notify_all ();
    }
    zlink::test_wait_zmp_ready_built_hook_idle ();
}

bool wait_fd_readable (fd_t fd_,
                       int timeout_ms_,
                       const std::atomic<bool> *stop_flag_)
{
    const auto deadline =
      std::chrono::steady_clock::now ()
      + std::chrono::milliseconds (timeout_ms_);
    while (!stop_flag_ || !stop_flag_->load ()) {
        const auto now = std::chrono::steady_clock::now ();
        if (now >= deadline)
            return false;
        const auto remaining_ms =
          std::chrono::duration_cast<std::chrono::milliseconds> (deadline - now)
            .count ();
        const int slice_ms =
          remaining_ms < 50 ? static_cast<int> (remaining_ms) : 50;
#ifdef ZLINK_HAVE_WINDOWS
        WSAPOLLFD pfd;
        pfd.fd = fd_;
        pfd.events = POLLIN;
        pfd.revents = 0;
        const int rc = WSAPoll (&pfd, 1, slice_ms);
        if (rc > 0 && (pfd.revents & (POLLIN | POLLERR | POLLHUP)) != 0)
            return true;
        if (rc < 0)
            return false;
#else
        struct pollfd pfd;
        pfd.fd = fd_;
        pfd.events = POLLIN;
        pfd.revents = 0;
        const int rc = poll (&pfd, 1, slice_ms);
        if (rc > 0 && (pfd.revents & (POLLIN | POLLERR | POLLHUP)) != 0)
            return true;
        if (rc < 0) {
            if (errno == EINTR)
                continue;
            return false;
        }
#endif
    }
    return false;
}

bool raw_recv_all_deadline (fd_t fd_,
                            unsigned char *buf_,
                            size_t size_,
                            std::chrono::steady_clock::time_point deadline_,
                            const std::atomic<bool> *stop_flag_)
{
    size_t offset = 0;
    while (offset < size_) {
        const auto now = std::chrono::steady_clock::now ();
        if (now >= deadline_)
            return false;
        const int remaining_ms = static_cast<int> (
          std::chrono::duration_cast<std::chrono::milliseconds> (deadline_
                                                                 - now)
            .count ());
        if (!wait_fd_readable (fd_, remaining_ms > 0 ? remaining_ms : 1,
                               stop_flag_))
            return false;
#ifdef ZLINK_HAVE_WINDOWS
        const int rc = recv (fd_, reinterpret_cast<char *> (buf_ + offset),
                             static_cast<int> (size_ - offset), 0);
        if (rc == SOCKET_ERROR && WSAGetLastError () == WSAEWOULDBLOCK)
            continue;
#else
        const ssize_t rc = recv (fd_, buf_ + offset, size_ - offset, 0);
        if (rc < 0 && (errno == EINTR || errno == EAGAIN || errno == EWOULDBLOCK))
            continue;
#endif
        if (rc <= 0)
            return false;
        offset += static_cast<size_t> (rc);
    }
    return true;
}

bool raw_recv_zmp_frame_deadline (fd_t fd_,
                                  unsigned char *flags_out_,
                                  unsigned char *kind_out_,
                                  std::vector<unsigned char> *body_out_,
                                  int timeout_ms_,
                                  const std::atomic<bool> *stop_flag_)
{
    const auto deadline =
      std::chrono::steady_clock::now ()
      + std::chrono::milliseconds (timeout_ms_);
    unsigned char header[8];
    if (!raw_recv_all_deadline (fd_, header, sizeof (header), deadline,
                                stop_flag_))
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
        if (!raw_recv_all_deadline (fd_, seq, sizeof (seq), deadline,
                                    stop_flag_))
            return false;
    }
    body_out_->resize (body_len);
    if (body_len > 0
        && !raw_recv_all_deadline (fd_, &(*body_out_)[0], body_len, deadline,
                                   stop_flag_))
        return false;
    if (flags_out_)
        *flags_out_ = flags;
    if (kind_out_)
        *kind_out_ = kind;
    return true;
}

fd_t accept_with_timeout (fd_t listener_,
                          int timeout_ms_,
                          const std::atomic<bool> *stop_flag_)
{
    if (!set_fd_nonblocking (listener_, true))
        return retired_fd;
    const auto deadline =
      std::chrono::steady_clock::now ()
      + std::chrono::milliseconds (timeout_ms_);
    while (!stop_flag_ || !stop_flag_->load ()) {
        const auto now = std::chrono::steady_clock::now ();
        if (now >= deadline)
            return retired_fd;
        const int remaining_ms = static_cast<int> (
          std::chrono::duration_cast<std::chrono::milliseconds> (deadline - now)
            .count ());
        if (!wait_fd_readable (listener_, remaining_ms > 0 ? remaining_ms : 1,
                               stop_flag_))
            return retired_fd;
        fd_t client = accept (listener_, NULL, NULL);
        if (client != retired_fd) {
            if (!set_fd_nonblocking (client, true)) {
                close_raw_fd (client);
                return retired_fd;
            }
            return client;
        }
#ifdef ZLINK_HAVE_WINDOWS
        const int err = WSAGetLastError ();
        if (err == WSAEWOULDBLOCK || err == WSAECONNRESET)
            continue;
#else
        if (errno == EINTR || errno == EAGAIN || errno == EWOULDBLOCK
            || errno == ECONNABORTED)
            continue;
#endif
        return retired_fd;
    }
    return retired_fd;
}

bool try_set_socket_weight (void *socket_, bool is_router_, int weight_)
{
    if (is_router_) {
        return zlink_set_router_option (socket_, ZLINK_ROUTER_OPT_WEIGHT,
                                        &weight_, sizeof (weight_))
               == ZLINK_CONFIG_OK;
    }
    return zlink_set_dealer_option (socket_, ZLINK_DEALER_OPT_WEIGHT,
                                    &weight_, sizeof (weight_))
           == ZLINK_CONFIG_OK;
}

void set_socket_weight (void *socket_, bool is_router_, int weight_)
{
    TEST_ASSERT_TRUE (try_set_socket_weight (socket_, is_router_, weight_));
}

bool wait_for_weight_event_value (void *monitor_,
                                  uint64_t expected_weight_,
                                  int timeout_ms_)
{
    const auto deadline =
      std::chrono::steady_clock::now ()
      + std::chrono::milliseconds (timeout_ms_);
    while (std::chrono::steady_clock::now () < deadline) {
        zlink_monitor_event_t ev;
        memset (&ev, 0, sizeof (ev));
        if (recv_monitor_event_from_socket (monitor_, &ev, ZLINK_DONTWAIT)
            == 0) {
            if (ev.event == ZLINK_EVENT_PEER_WEIGHT_CHANGED
                && ev.value == expected_weight_)
                return true;
            continue;
        }
        msleep (10);
    }
    return false;
}

std::vector<unsigned char> build_dealer_hello_frame (const char *rid_)
{
    const size_t rid_len = strlen (rid_);
    std::vector<unsigned char> body;
    body.push_back (test_zmp_wire::zmp_control_hello);
    body.push_back (test_zmp_wire::socket_dealer);
    body.push_back (static_cast<unsigned char> (rid_len));
    body.insert (body.end (), rid_, rid_ + rid_len);
    return test_zmp_wire::control_frame (body);
}

std::vector<unsigned char> build_dealer_ready_frame (
  const char *rid_, uint32_t weight_, bool include_weight_ = true)
{
    std::vector<unsigned char> body (1, test_zmp_wire::zmp_control_ready);
    test_zmp_wire::zmp_metadata::append_property (body, "Socket-Type",
                                                  "DEALER", 6);
    test_zmp_wire::zmp_metadata::append_property (body, "Routing-Id", rid_,
                                                  strlen (rid_));
    const unsigned char max_msg[8] = {};
    test_zmp_wire::zmp_metadata::append_property (
      body, "Zlink-Max-Message-Size", max_msg, sizeof (max_msg));
    const unsigned char lane_count = 1;
    test_zmp_wire::zmp_metadata::append_property (
      body, "Zlink-Lane-Count", &lane_count, sizeof (lane_count));
    const unsigned char lane = 0;
    test_zmp_wire::zmp_metadata::append_property (body, "Zlink-Lane", &lane,
                                                  sizeof (lane));
    if (include_weight_) {
        unsigned char w[4];
        test_zmp_wire::put_uint32 (w, weight_);
        test_zmp_wire::zmp_metadata::append_property (body, "Zlink-Weight", w,
                                                      sizeof (w));
    }
    return test_zmp_wire::control_frame (body);
}

bool is_weight_control_frame (unsigned char flags_,
                              const std::vector<unsigned char> &body_,
                              uint32_t *weight_out_)
{
    if (!(flags_ & test_zmp_wire::zmp_flag_control) || body_.size () != 10
        || memcmp (&body_[0], "WEIGHT", 6) != 0)
        return false;
    if (weight_out_)
        *weight_out_ = test_zmp_wire::get_uint32 (&body_[6]);
    return true;
}

bool parse_ready_weight_property (const std::vector<unsigned char> &body_,
                                  uint32_t *weight_out_)
{
    if (body_.empty () || body_[0] != test_zmp_wire::zmp_control_ready)
        return false;
    size_t pos = 1;
    while (pos < body_.size ()) {
        const size_t name_len = body_[pos++];
        if (pos + name_len + 4 > body_.size ())
            return false;
        const std::string name (reinterpret_cast<const char *> (&body_[pos]),
                                name_len);
        pos += name_len;
        const uint32_t val_len = test_zmp_wire::get_uint32 (&body_[pos]);
        pos += 4;
        if (pos + val_len > body_.size ())
            return false;
        if (name == "Zlink-Weight" && val_len == 4) {
            if (weight_out_)
                *weight_out_ = test_zmp_wire::get_uint32 (&body_[pos]);
            return true;
        }
        pos += val_len;
    }
    return false;
}

void run_ready_weight_transition_case (bool subject_is_initiator_,
                                       bool subject_is_router_,
                                       int initial_weight_,
                                       int updated_weight_)
{
    const int subject_type =
      subject_is_router_ ? ZLINK_SOCKET_ROUTER : ZLINK_SOCKET_DEALER;
    const int peer_type =
      subject_is_router_ ? ZLINK_SOCKET_DEALER : ZLINK_SOCKET_ROUTER;

    void *subject = create_sync_socket (subject_type);
    void *peer = create_sync_socket (peer_type);

    zlink_routing_id_t subject_rid = {};
    memcpy (subject_rid.data, "SUBJ", 4);
    subject_rid.size = 4;
    zlink_routing_id_t peer_rid = {};
    memcpy (peer_rid.data, "PEER", 4);
    peer_rid.size = 4;
    TEST_ASSERT_SUCCESS_ERRNO (
      zlink_set_routing_id (subject, subject_rid.data, subject_rid.size));
    TEST_ASSERT_SUCCESS_ERRNO (
      zlink_set_routing_id (peer, peer_rid.data, peer_rid.size));
    set_socket_weight (subject, subject_is_router_, initial_weight_);

    zlink_socket_monitor_open_options_t mon_opts = {};
    mon_opts.events =
      ZLINK_EVENT_CONNECTION_READY | ZLINK_EVENT_PEER_WEIGHT_CHANGED;
    void *peer_monitor = zlink_socket_monitor_open (peer, &mon_opts);
    TEST_ASSERT_NOT_NULL (peer_monitor);

    char endpoint[256];
    if (subject_is_initiator_)
        test_bind (peer, "tcp://127.0.0.1:*", endpoint, sizeof (endpoint));
    else
        test_bind (subject, "tcp://127.0.0.1:*", endpoint, sizeof (endpoint));

    ready_weight_hook_state_t hook_state (
      as_socket_handle (subject).socket, subject_is_initiator_, 0);
    zlink::test_set_zmp_ready_built_hook (&on_ready_built_pause, &hook_state);

    const int connect_rc = subject_is_initiator_
                             ? zlink_connect (subject, endpoint)
                             : zlink_connect (peer, endpoint);

    bool hook_hit = false;
    bool weight_update_ok = true;
    if (connect_rc == 0) {
        std::unique_lock<std::mutex> lock (hook_state.mutex);
        hook_hit = hook_state.cv.wait_for (
          lock, std::chrono::milliseconds (3000),
          [&hook_state] () { return hook_state.hit; });
    }
    if (hook_hit)
        weight_update_ok =
          try_set_socket_weight (subject, subject_is_router_, updated_weight_);
    release_ready_built_hook (&hook_state);

    const bool got_weight =
      connect_rc == 0 && hook_hit && weight_update_ok
      && wait_for_weight_event_value (
        peer_monitor, static_cast<uint64_t> (updated_weight_), 2000);

    bool dealer_check_ok = true;
    int send_rc = 0;
    int send_err = 0;
    if (got_weight && subject_is_router_) {
        // peer is DEALER
        zlink::dealer_t *const dealer_core =
          static_cast<zlink::dealer_t *> (as_socket_handle (peer).socket);
        dealer_check_ok =
          dealer_core->test_peer_weight_count (
            static_cast<uint32_t> (updated_weight_))
          == 1;
        send_rc = zlink_send (peer, "ok", 2, ZLINK_DONTWAIT);
        send_err = send_rc < 0 ? zlink_errno () : 0;
    } else if (got_weight) {
        // peer is ROUTER, subject is DEALER
        if (updated_weight_ == 0) {
            send_rc = zlink_send (subject, "ok", 2, ZLINK_DONTWAIT);
            send_err = send_rc < 0 ? zlink_errno () : 0;
        }
    }

    const int mon_close_rc = zlink_close (peer_monitor);
    const int subject_close_rc = zlink_close (subject);
    const int peer_close_rc = zlink_close (peer);
    zlink::test_wait_zmp_ready_built_hook_idle ();

    TEST_ASSERT_EQUAL_INT (0, mon_close_rc);
    TEST_ASSERT_EQUAL_INT (0, subject_close_rc);
    TEST_ASSERT_EQUAL_INT (0, peer_close_rc);
    TEST_ASSERT_EQUAL_INT (0, connect_rc);
    TEST_ASSERT_TRUE (hook_hit);
    TEST_ASSERT_TRUE (weight_update_ok);
    TEST_ASSERT_TRUE (got_weight);
    TEST_ASSERT_TRUE (dealer_check_ok);
    if (subject_is_router_) {
        if (updated_weight_ == 0) {
            TEST_ASSERT_EQUAL_INT (-1, send_rc);
            TEST_ASSERT_EQUAL_INT (EAGAIN, send_err);
        } else {
            TEST_ASSERT_EQUAL_INT (2, send_rc);
        }
    }
}

bool wait_for_monitor_event_id (void *monitor_,
                                uint64_t expected_event_,
                                zlink_monitor_event_t *event_out_,
                                int timeout_ms_,
                                bool require_positive_value_ = false,
                                uint64_t skip_connection_id_ = 0)
{
    const auto deadline =
      std::chrono::steady_clock::now ()
      + std::chrono::milliseconds (timeout_ms_);
    while (std::chrono::steady_clock::now () < deadline) {
        zlink_monitor_event_t ev;
        memset (&ev, 0, sizeof (ev));
        if (recv_monitor_event_from_socket (monitor_, &ev, ZLINK_DONTWAIT)
            == 0) {
            if (ev.event == expected_event_
                && (!require_positive_value_ || ev.value > 0)
                && (skip_connection_id_ == 0
                    || ev.connection_id != skip_connection_id_)) {
                if (event_out_)
                    *event_out_ = ev;
                return true;
            }
            continue;
        }
        msleep (10);
    }
    return false;
}

void run_ready_weight_wire_case (bool subject_is_initiator_,
                                 bool subject_is_router_,
                                 int weight_,
                                 bool peer_includes_weight_,
                                 int expected_weight_ctrl_count_,
                                 int post_ready_weight_ = -1)
{
    std::string endpoint;
    fd_t listener = retired_fd;
    if (subject_is_initiator_)
        listener = open_loopback_listener (&endpoint);

    std::atomic<int> weight_ctrl_count (0);
    std::atomic<uint32_t> last_weight_ctrl_value (99999);
    std::atomic<bool> saw_app (false);
    std::atomic<bool> peer_ready (false);
    std::atomic<bool> stop_peer (false);

    const char *peer_rid_str = "WIRE";
    auto run_mock = [&] (fd_t fd_) {
        if (!set_fd_nonblocking (fd_, true))
            return;
        unsigned char flags = 0;
        unsigned char kind = 0;
        std::vector<unsigned char> body;
        const std::vector<unsigned char> hello =
          subject_is_router_ ? build_dealer_hello_frame (peer_rid_str)
                             : build_router_hello_frame (peer_rid_str);
        const unsigned char wbytes[4] = {0, 0, 0, 100};
        const std::vector<unsigned char> ready =
          subject_is_router_
            ? build_dealer_ready_frame (peer_rid_str, 100,
                                        peer_includes_weight_)
            : build_router_ready_frame (peer_rid_str, peer_includes_weight_,
                                        wbytes, sizeof (wbytes));

        if (subject_is_initiator_) {
            if (!raw_recv_zmp_frame_deadline (fd_, &flags, &kind, &body, 3000,
                                              &stop_peer))
                return;
            if (!raw_send_all (fd_, &hello[0], hello.size ()))
                return;
            if (!raw_recv_zmp_frame_deadline (fd_, &flags, &kind, &body, 3000,
                                              &stop_peer))
                return;
            uint32_t ready_w = 99999;
            if (!parse_ready_weight_property (body, &ready_w)
                || ready_w != static_cast<uint32_t> (weight_))
                return;
            if (!raw_send_all (fd_, &ready[0], ready.size ()))
                return;
        } else {
            if (!raw_send_all (fd_, &hello[0], hello.size ()))
                return;
            if (!raw_recv_zmp_frame_deadline (fd_, &flags, &kind, &body, 3000,
                                              &stop_peer))
                return;
            if (!raw_send_all (fd_, &ready[0], ready.size ()))
                return;
            if (!raw_recv_zmp_frame_deadline (fd_, &flags, &kind, &body, 3000,
                                              &stop_peer))
                return;
            uint32_t ready_w = 99999;
            if (!parse_ready_weight_property (body, &ready_w)
                || ready_w != static_cast<uint32_t> (weight_))
                return;
        }

        peer_ready.store (true);
        const auto deadline =
          std::chrono::steady_clock::now () + std::chrono::milliseconds (5000);
        while (!stop_peer.load ()) {
            const auto now = std::chrono::steady_clock::now ();
            if (now >= deadline)
                break;
            const int rem_ms = static_cast<int> (
              std::chrono::duration_cast<std::chrono::milliseconds> (deadline
                                                                     - now)
                .count ());
            if (!raw_recv_zmp_frame_deadline (fd_, &flags, &kind, &body,
                                              rem_ms > 0 ? rem_ms : 1,
                                              &stop_peer))
                break;
            uint32_t w = 99999;
            if (is_weight_control_frame (flags, body, &w)) {
                weight_ctrl_count.fetch_add (1);
                last_weight_ctrl_value.store (w);
                continue;
            }
            if (!(flags & test_zmp_wire::zmp_flag_control)) {
                saw_app.store (true);
                break;
            }
        }
    };

    const int subject_type =
      subject_is_router_ ? ZLINK_SOCKET_ROUTER : ZLINK_SOCKET_DEALER;
    void *subject = create_sync_socket (subject_type);
    set_socket_weight (subject, subject_is_router_, weight_);

    zlink_socket_monitor_open_options_t mon_opts = {};
    mon_opts.events = ZLINK_EVENT_CONNECTION_READY;
    void *subject_monitor = zlink_socket_monitor_open (subject, &mon_opts);
    TEST_ASSERT_NOT_NULL (subject_monitor);

    char ep_buf[256] = {};
    int connect_rc = 0;
    std::thread mock_thread;
    if (subject_is_initiator_) {
        mock_thread = std::thread ([listener, &stop_peer, &run_mock] () {
            fd_t client = accept_with_timeout (listener, 5000, &stop_peer);
            if (client != retired_fd) {
                run_mock (client);
                close_raw_fd (client);
            }
        });
        connect_rc = zlink_connect (subject, endpoint.c_str ());
    } else {
        test_bind (subject, "tcp://127.0.0.1:*", ep_buf, sizeof (ep_buf));
        endpoint = ep_buf;
        mock_thread = std::thread ([&endpoint, &run_mock] () {
            const size_t colon = endpoint.rfind (':');
            const int port = atoi (endpoint.c_str () + colon + 1);
            fd_t fd = socket (AF_INET, SOCK_STREAM, 0);
            if (fd == retired_fd)
                return;
            struct sockaddr_in addr = {};
            addr.sin_family = AF_INET;
            addr.sin_addr.s_addr = htonl (INADDR_LOOPBACK);
            addr.sin_port = htons (static_cast<uint16_t> (port));
            if (connect (fd, reinterpret_cast<struct sockaddr *> (&addr),
                         sizeof (addr))
                == 0)
                run_mock (fd);
            close_raw_fd (fd);
        });
    }

    zlink_monitor_event_t ev = {};
    const bool ready_seen =
      connect_rc == 0
      && wait_monitor_event (subject_monitor, ZLINK_EVENT_CONNECTION_READY,
                             &ev, NULL, 3000);
    bool post_ready_weight_ok = true;
    if (ready_seen && post_ready_weight_ >= 0) {
        post_ready_weight_ok =
          try_set_socket_weight (subject, subject_is_router_,
                                 post_ready_weight_);
    }
    bool send_ok = false;
    if (ready_seen && post_ready_weight_ok) {
        if (subject_is_router_) {
            zlink_routing_id_t dst = {};
            memcpy (dst.data, peer_rid_str, strlen (peer_rid_str));
            dst.size = static_cast<uint8_t> (strlen (peer_rid_str));
            zlink_msg_t part;
            if (zlink_msg_init_size (&part, 2) == 0) {
                memcpy (zlink_msg_data (&part), "ok", 2);
                send_ok =
                  zlink_send_rid (subject, &dst, &part, 1,
                                  ZLINK_SEND_FLAGS_NONE, NULL, NULL)
                  == ZLINK_SUBMIT_OK;
            }
        } else {
            send_ok = zlink_send (subject, "ok", 2, 0) == 2;
        }
    }
    if (connect_rc != 0 || !ready_seen || !post_ready_weight_ok || !send_ok)
        stop_peer.store (true);
    mock_thread.join ();
    if (listener != retired_fd)
        close_raw_fd (listener);
    close_sync_socket (subject_monitor);
    close_sync_socket (subject);

    TEST_ASSERT_EQUAL_INT (0, connect_rc);
    TEST_ASSERT_TRUE (ready_seen);
    TEST_ASSERT_TRUE (post_ready_weight_ok);
    TEST_ASSERT_TRUE (send_ok);
    TEST_ASSERT_TRUE (peer_ready.load ());
    TEST_ASSERT_TRUE (saw_app.load ());
    TEST_ASSERT_EQUAL_INT (expected_weight_ctrl_count_,
                           weight_ctrl_count.load ());
    if (expected_weight_ctrl_count_ > 0) {
        const uint32_t expected_value =
          post_ready_weight_ >= 0
            ? static_cast<uint32_t> (post_ready_weight_)
            : static_cast<uint32_t> (weight_);
        TEST_ASSERT_EQUAL_UINT32 (expected_value,
                                  last_weight_ctrl_value.load ());
    }
}

void run_ready_weight_steady_wire_case (bool subject_is_initiator_,
                                        bool subject_is_router_,
                                        int weight_)
{
    run_ready_weight_wire_case (subject_is_initiator_, subject_is_router_,
                                weight_, true, 0);
}

void run_ready_weight_reconnect_case (bool subject_is_router_,
                                      int gen2_ready_weight_,
                                      int gen2_updated_weight_)
{
    std::string endpoint;
    fd_t listener = open_loopback_listener (&endpoint);
    const char *peer_rid_str = "RCON";

    const int subject_type =
      subject_is_router_ ? ZLINK_SOCKET_ROUTER : ZLINK_SOCKET_DEALER;
    void *subject = create_sync_socket (subject_type);
    const int reconnect_ivl = 50;
    TEST_ASSERT_EQUAL_INT (
      ZLINK_CONFIG_OK,
      zlink_set_option (subject, ZLINK_OPT_RECONNECT_IVL, &reconnect_ivl,
                        sizeof (reconnect_ivl)));
    // Generation 1 always starts at 100 so generation 2 must initialize its
    // own advertised weight from generation 2's READY frame rather than
    // reusing generation 1's state.
    set_socket_weight (subject, subject_is_router_, 100);

    zlink_socket_monitor_open_options_t mon_opts = {};
    mon_opts.events =
      ZLINK_EVENT_CONNECTION_READY | ZLINK_EVENT_DISCONNECTED;
    void *subject_monitor = zlink_socket_monitor_open (subject, &mon_opts);
    TEST_ASSERT_NOT_NULL (subject_monitor);

    ready_weight_hook_state_t hook_state (
      as_socket_handle (subject).socket, true, 2);
    zlink::test_set_zmp_ready_built_hook (&on_ready_built_pause, &hook_state);

    std::atomic<bool> stop_peer (false);
    std::atomic<bool> close_gen1 (false);
    std::atomic<bool> gen2_allowed (false);
    std::atomic<bool> gen1_ready_matched (false);
    std::atomic<bool> gen2_ready_matched (false);
    std::atomic<bool> gen2_weight_seen (false);
    std::atomic<uint32_t> gen2_weight_value (99999);

    std::thread mock_thread ([&] () {
        const std::vector<unsigned char> hello =
          subject_is_router_ ? build_dealer_hello_frame (peer_rid_str)
                             : build_router_hello_frame (peer_rid_str);
        const unsigned char wbytes[4] = {0, 0, 0, 100};
        const std::vector<unsigned char> ready =
          subject_is_router_
            ? build_dealer_ready_frame (peer_rid_str, 100)
            : build_router_ready_frame (peer_rid_str, true, wbytes,
                                        sizeof (wbytes));

        for (int gen = 1; gen <= 2; ++gen) {
            if (gen == 2) {
                const auto allow_deadline =
                  std::chrono::steady_clock::now ()
                  + std::chrono::milliseconds (5000);
                while (!stop_peer.load () && !gen2_allowed.load ()
                       && std::chrono::steady_clock::now () < allow_deadline)
                    msleep (10);
                if (stop_peer.load () || !gen2_allowed.load ())
                    return;
            }
            fd_t client = accept_with_timeout (listener, 5000, &stop_peer);
            if (client == retired_fd)
                return;
            if (!set_fd_nonblocking (client, true)) {
                close_raw_fd (client);
                return;
            }
            unsigned char flags = 0;
            unsigned char kind = 0;
            std::vector<unsigned char> body;
            if (!raw_recv_zmp_frame_deadline (client, &flags, &kind, &body,
                                              3000, &stop_peer)
                || !raw_send_all (client, &hello[0], hello.size ())
                || !raw_recv_zmp_frame_deadline (client, &flags, &kind, &body,
                                                 3000, &stop_peer)) {
                close_raw_fd (client);
                return;
            }
            uint32_t ready_w = 99999;
            if (gen == 1) {
                if (!parse_ready_weight_property (body, &ready_w)
                    || ready_w != 100u) {
                    close_raw_fd (client);
                    return;
                }
                gen1_ready_matched.store (true);
                if (!raw_send_all (client, &ready[0], ready.size ())) {
                    close_raw_fd (client);
                    return;
                }
                const auto close_deadline =
                  std::chrono::steady_clock::now ()
                  + std::chrono::milliseconds (5000);
                while (!stop_peer.load () && !close_gen1.load ()
                       && std::chrono::steady_clock::now () < close_deadline)
                    msleep (10);
                close_raw_fd (client);
                continue;
            }
            if (!parse_ready_weight_property (body, &ready_w)
                || ready_w != static_cast<uint32_t> (gen2_ready_weight_)) {
                close_raw_fd (client);
                return;
            }
            gen2_ready_matched.store (true);
            if (!raw_send_all (client, &ready[0], ready.size ())) {
                close_raw_fd (client);
                return;
            }
            if (raw_recv_zmp_frame_deadline (client, &flags, &kind, &body,
                                             2000, &stop_peer)) {
                uint32_t w = 99999;
                if (is_weight_control_frame (flags, body, &w)) {
                    gen2_weight_seen.store (true);
                    gen2_weight_value.store (w);
                }
            }
            close_raw_fd (client);
        }
    });

    const int connect_rc = zlink_connect (subject, endpoint.c_str ());

    zlink_monitor_event_t gen1_ready_ev = {};
    const bool gen1_connected =
      connect_rc == 0
      && wait_for_monitor_event_id (
        subject_monitor, ZLINK_EVENT_CONNECTION_READY, &gen1_ready_ev, 5000,
        true);
    close_gen1.store (true);

    zlink_monitor_event_t gen1_disc_ev = {};
    const bool gen1_disconnected =
      gen1_connected
      && wait_for_monitor_event_id (subject_monitor, ZLINK_EVENT_DISCONNECTED,
                                    &gen1_disc_ev, 5000);

    bool gen2_weight_set_ok = false;
    bool gen2_weight_update_ok = false;
    bool hook_hit = false;
    bool gen2_connected = false;
    zlink_monitor_event_t gen2_ready_ev = {};
    if (gen1_disconnected) {
        gen2_weight_set_ok =
          try_set_socket_weight (subject, subject_is_router_,
                                 gen2_ready_weight_);
        if (gen2_weight_set_ok) {
            gen2_allowed.store (true);
            {
                std::unique_lock<std::mutex> lock (hook_state.mutex);
                hook_hit = hook_state.cv.wait_for (
                  lock, std::chrono::milliseconds (5000),
                  [&hook_state] () { return hook_state.hit; });
            }
            if (hook_hit)
                gen2_weight_update_ok =
                  try_set_socket_weight (subject, subject_is_router_,
                                         gen2_updated_weight_);
        }
    }
    release_ready_built_hook (&hook_state);
    if (gen1_disconnected && gen2_weight_set_ok && hook_hit
        && gen2_weight_update_ok) {
        gen2_connected = wait_for_monitor_event_id (
          subject_monitor, ZLINK_EVENT_CONNECTION_READY, &gen2_ready_ev, 5000,
          true, gen1_ready_ev.connection_id);
        if (gen2_connected) {
            const auto weight_deadline =
              std::chrono::steady_clock::now ()
              + std::chrono::milliseconds (2500);
            while (!gen2_weight_seen.load ()
                   && std::chrono::steady_clock::now () < weight_deadline)
                msleep (10);
        }
    }
    stop_peer.store (true);
    mock_thread.join ();
    close_raw_fd (listener);
    const int mon_close_rc = zlink_close (subject_monitor);
    const int subject_close_rc = zlink_close (subject);
    zlink::test_wait_zmp_ready_built_hook_idle ();

    TEST_ASSERT_EQUAL_INT (0, mon_close_rc);
    TEST_ASSERT_EQUAL_INT (0, subject_close_rc);
    TEST_ASSERT_EQUAL_INT (0, connect_rc);
    TEST_ASSERT_TRUE (gen1_ready_matched.load ());
    TEST_ASSERT_TRUE (gen1_connected);
    TEST_ASSERT_TRUE (gen1_disconnected);
    TEST_ASSERT_TRUE (gen2_weight_set_ok);
    TEST_ASSERT_TRUE (hook_hit);
    TEST_ASSERT_TRUE (gen2_weight_update_ok);
    TEST_ASSERT_TRUE (hook_state.gen1_seen);
    TEST_ASSERT_TRUE (hook_state.gen1_pair_id != 0);
    TEST_ASSERT_EQUAL_UINT64 (1, hook_state.gen1_generation);
    TEST_ASSERT_EQUAL_UINT64 (hook_state.gen1_pair_id,
                              hook_state.gen2_pair_id);
    TEST_ASSERT_GREATER_THAN_UINT64 (hook_state.gen1_generation,
                                     hook_state.gen2_generation);
    TEST_ASSERT_TRUE (gen2_ready_matched.load ());
    TEST_ASSERT_TRUE (gen2_connected);
    TEST_ASSERT_TRUE (gen1_ready_ev.connection_id
                      != gen2_ready_ev.connection_id);
    TEST_ASSERT_TRUE (gen2_weight_seen.load ());
    TEST_ASSERT_EQUAL_UINT32 (static_cast<uint32_t> (gen2_updated_weight_),
                              gen2_weight_value.load ());
}
}

void test_zmp_ready_weight_responder_dealer_0_to_100 ()
{
    run_ready_weight_transition_case (false, false, 0, 100);
}

void test_zmp_ready_weight_responder_dealer_50_to_100 ()
{
    run_ready_weight_transition_case (false, false, 50, 100);
}

void test_zmp_ready_weight_responder_dealer_100_to_0 ()
{
    run_ready_weight_transition_case (false, false, 100, 0);
}

void test_zmp_ready_weight_responder_router_0_to_100 ()
{
    run_ready_weight_transition_case (false, true, 0, 100);
}

void test_zmp_ready_weight_responder_router_50_to_100 ()
{
    run_ready_weight_transition_case (false, true, 50, 100);
}

void test_zmp_ready_weight_responder_router_100_to_0 ()
{
    run_ready_weight_transition_case (false, true, 100, 0);
}

void test_zmp_ready_weight_initiator_dealer_0_to_100 ()
{
    run_ready_weight_transition_case (true, false, 0, 100);
}

void test_zmp_ready_weight_initiator_dealer_50_to_100 ()
{
    run_ready_weight_transition_case (true, false, 50, 100);
}

void test_zmp_ready_weight_initiator_dealer_100_to_0 ()
{
    run_ready_weight_transition_case (true, false, 100, 0);
}

void test_zmp_ready_weight_initiator_router_0_to_100 ()
{
    run_ready_weight_transition_case (true, true, 0, 100);
}

void test_zmp_ready_weight_initiator_router_50_to_100 ()
{
    run_ready_weight_transition_case (true, true, 50, 100);
}

void test_zmp_ready_weight_initiator_router_100_to_0 ()
{
    run_ready_weight_transition_case (true, true, 100, 0);
}

void test_zmp_ready_weight_steady_no_extra_control ()
{
    run_ready_weight_steady_wire_case (false, false, 100);
    run_ready_weight_steady_wire_case (false, false, 50);
    run_ready_weight_steady_wire_case (false, true, 100);
    run_ready_weight_steady_wire_case (false, true, 50);
    run_ready_weight_steady_wire_case (true, false, 100);
    run_ready_weight_steady_wire_case (true, false, 50);
    run_ready_weight_steady_wire_case (true, true, 100);
    run_ready_weight_steady_wire_case (true, true, 50);
}

void test_zmp_ready_weight_legacy_peer_sends_weight_control ()
{
    run_ready_weight_wire_case (false, false, 50, false, 1);
    run_ready_weight_wire_case (false, false, 0, false, 1);
    run_ready_weight_wire_case (false, true, 50, false, 1);
    run_ready_weight_wire_case (false, true, 0, false, 1);
    run_ready_weight_wire_case (true, false, 50, false, 1);
    run_ready_weight_wire_case (true, false, 0, false, 1);
    run_ready_weight_wire_case (true, true, 50, false, 1);
    run_ready_weight_wire_case (true, true, 0, false, 1);
}

void test_zmp_ready_weight_post_ready_change_sends_control ()
{
    run_ready_weight_wire_case (false, false, 50, true, 1, 75);
    run_ready_weight_wire_case (true, true, 50, true, 1, 75);
}

void test_zmp_ready_weight_reconnect_dealer_0_to_100 ()
{
    run_ready_weight_reconnect_case (false, 0, 100);
}

void test_zmp_ready_weight_reconnect_router_50_to_100 ()
{
    run_ready_weight_reconnect_case (true, 50, 100);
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
    RUN_TEST (test_zmp_ready_weight_responder_dealer_0_to_100);
    RUN_TEST (test_zmp_ready_weight_responder_dealer_50_to_100);
    RUN_TEST (test_zmp_ready_weight_responder_dealer_100_to_0);
    RUN_TEST (test_zmp_ready_weight_responder_router_0_to_100);
    RUN_TEST (test_zmp_ready_weight_responder_router_50_to_100);
    RUN_TEST (test_zmp_ready_weight_responder_router_100_to_0);
    RUN_TEST (test_zmp_ready_weight_initiator_dealer_0_to_100);
    RUN_TEST (test_zmp_ready_weight_initiator_dealer_50_to_100);
    RUN_TEST (test_zmp_ready_weight_initiator_dealer_100_to_0);
    RUN_TEST (test_zmp_ready_weight_initiator_router_0_to_100);
    RUN_TEST (test_zmp_ready_weight_initiator_router_50_to_100);
    RUN_TEST (test_zmp_ready_weight_initiator_router_100_to_0);
    RUN_TEST (test_zmp_ready_weight_steady_no_extra_control);
    RUN_TEST (test_zmp_ready_weight_legacy_peer_sends_weight_control);
    RUN_TEST (test_zmp_ready_weight_post_ready_change_sends_control);
    RUN_TEST (test_zmp_ready_weight_reconnect_dealer_0_to_100);
    RUN_TEST (test_zmp_ready_weight_reconnect_router_50_to_100);
    return UNITY_END ();
}
