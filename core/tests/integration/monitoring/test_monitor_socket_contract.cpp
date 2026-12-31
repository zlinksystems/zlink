/* SPDX-License-Identifier: MPL-2.0 */

#include "testutil.hpp"
#include "testutil_monitoring.hpp"
#include "testutil_unity.hpp"

#include <chrono>
#include <memory>
#include <condition_variable>
#include <mutex>
#include <string>
#include <string.h>
#include <vector>

#if defined(ZLINK_HAVE_WINDOWS)
#include <winsock2.h>
#else
#include <arpa/inet.h>
#include <fcntl.h>
#include <sys/resource.h>
#include <sys/socket.h>
#include <sys/time.h>
#include <unistd.h>
#endif

namespace
{
bool restore_subscriber_fd_budget ();
}

void setUp ()
{
    setup_test_context ();
}

void tearDown ()
{
    const bool restored = restore_subscriber_fd_budget ();
    teardown_test_context ();
    TEST_ASSERT_TRUE_MESSAGE (restored, "failed to restore RLIMIT_NOFILE");
}

namespace
{
#if !defined(ZLINK_HAVE_WINDOWS)
struct subscriber_fd_budget_t
{
    subscriber_fd_budget_t () : changed (false) { memset (&original, 0, sizeof (original)); }

    bool restore ()
    {
        if (!changed)
            return true;
        if (setrlimit (RLIMIT_NOFILE, &original) != 0)
            return false;
        changed = false;
        return true;
    }

    int raise_for_pubsub_subscribers (size_t subscriber_count_, rlim_t *required_out_)
    {
        if (getrlimit (RLIMIT_NOFILE, &original) != 0)
            return -1;

        // Each SUB uses one mailbox eventfd and one TCP client fd. The PUB
        // owns one accepted TCP fd per subscriber; 64 more slots cover the
        // context, PUB, monitor, listener, and test process.
        const rlim_t fixed_reserve = 64;
        const rlim_t subscriber_fds = static_cast<rlim_t> (subscriber_count_) * 3;
        const rlim_t required_fds = subscriber_fds + fixed_reserve;
        rlim_t required_soft = required_fds;
        for (;;) {
            rlim_t open_fds = 0;
            for (rlim_t fd = 0; fd < required_soft; ++fd) {
                errno = 0;
                if (fcntl (static_cast<int> (fd), F_GETFD) != -1)
                    ++open_fds;
                else if (errno != EBADF)
                    return -1;
            }
            const rlim_t next_required_soft = required_fds + open_fds;
            if (next_required_soft == required_soft)
                break;
            required_soft = next_required_soft;
        }

        *required_out_ = required_soft;
        if (required_soft > original.rlim_max)
            return 1;
        if (required_soft <= original.rlim_cur)
            return 0;

        struct rlimit raised = original;
        raised.rlim_cur = required_soft;
        if (setrlimit (RLIMIT_NOFILE, &raised) != 0)
            return -1;
        changed = true;
        return 0;
    }

    struct rlimit original;
    bool changed;
};
subscriber_fd_budget_t subscriber_fd_budget;

bool restore_subscriber_fd_budget ()
{
    return subscriber_fd_budget.restore ();
}
#else
bool restore_subscriber_fd_budget ()
{
    return true;
}
#endif

static const size_t stream_routing_id_size = 4;


enum monitor_mode_t
{
    monitor_recv_mode = 0
};

enum socket_mode_t
{
    socket_recv_mode = 0
};

struct delivery_ready_value_probe_t
{
    delivery_ready_value_probe_t () : error_seen (false), event_count (0), last_value (0) {}

    std::mutex mutex;
    std::condition_variable cv;
    bool error_seen;
    size_t event_count;
    uint64_t last_value;
};

void delivery_ready_value_handler (const zlink_monitor_event_t *event_, void *userdata_)
{
    delivery_ready_value_probe_t *probe = static_cast<delivery_ready_value_probe_t *> (userdata_);
    if (!probe || !event_)
        return;

    std::lock_guard<std::mutex> lock (probe->mutex);
    if (event_->event == ZLINK_EVENT_CONNECTION_READY) {
        probe->last_value = probe->event_count + 1;
        ++probe->event_count;
    } else if (event_->event == ZLINK_EVENT_MONITOR_STOPPED
               || event_->event == ZLINK_EVENT_HANDSHAKE_FAILED_NO_DETAIL) {
        probe->error_seen = true;
    }
    probe->cv.notify_all ();
}


bool wait_for_pub_delivery_ready_value_at_least (delivery_ready_value_probe_t *probe_,
                                                 uint64_t expected_min_value_,
                                                 int timeout_ms_)
{
    if (!probe_)
        return false;

    std::unique_lock<std::mutex> lock (probe_->mutex);
    const bool signaled = probe_->cv.wait_for (
      lock, std::chrono::milliseconds (timeout_ms_), [probe_, expected_min_value_] () {
          return probe_->error_seen
                 || (probe_->event_count > 0 && probe_->last_value >= expected_min_value_);
      });
    return signaled && !probe_->error_seen && probe_->event_count > 0
           && probe_->last_value >= expected_min_value_;
}

bool wait_for_monitor_ready_recv (void *monitor_,
                                  int timeout_ms_,
                                  zlink_monitor_event_t *event_out_ = NULL)
{
    const auto deadline =
      std::chrono::steady_clock::now () + std::chrono::milliseconds (timeout_ms_);
    while (std::chrono::steady_clock::now () < deadline) {
        zlink_pollitem_t item = {monitor_, 0, ZLINK_POLLIN, 0};
        if (zlink_poll (&item, 1, 100, NULL) <= 0 || (item.revents & ZLINK_POLLIN) == 0)
            continue;

        for (;;) {
            zlink_monitor_event_t event;
            if (recv_monitor_event_from_socket (monitor_, &event, ZLINK_DONTWAIT) != 0) {
                break;
            }
            if (event.event == ZLINK_EVENT_CONNECTION_READY) {
                if (event_out_)
                    *event_out_ = event;
                return true;
            }
        }
    }
    return false;
}


bool wait_for_monitor_ready_recv_with_activity (void *monitor_,
                                                void *activity_socket_,
                                                int timeout_ms_,
                                                unsigned char routing_id_[255],
                                                size_t *routing_id_size_,
                                                zlink_monitor_event_t *event_out_ = NULL)
{
    const int slice_ms = 200;
    return zlink_test_wait_until_step (timeout_ms_, slice_ms, [=] {
        zlink_pollitem_t items[] = {{monitor_, 0, ZLINK_POLLIN, 0},
                                    {activity_socket_, 0, ZLINK_POLLIN, 0}};
        const int rc = zlink_poll (items, 2, slice_ms, NULL);
        if (rc <= 0 || (items[0].revents & ZLINK_POLLIN) == 0)
            return false;

        for (;;) {
            zlink_monitor_event_t event;
            if (recv_monitor_event_from_socket (monitor_, &event, ZLINK_DONTWAIT) != 0) {
                break;
            }
            if (event.event != ZLINK_EVENT_CONNECTION_READY)
                continue;
            if (routing_id_ && routing_id_size_) {
                *routing_id_size_ = event.routing_id.size;
                if (event.routing_id.size > 0)
                    memcpy (routing_id_, event.routing_id.data, event.routing_id.size);
            }
            if (event_out_)
                *event_out_ = event;
            return true;
        }
        return false;
    });
}

bool wait_for_pubsub_connection_ready_recv (void *pub_monitor_, void *sub_monitor_, int timeout_ms_)
{
    bool ready[2] = {};
    const auto deadline =
      std::chrono::steady_clock::now () + std::chrono::milliseconds (timeout_ms_);

    while (std::chrono::steady_clock::now () < deadline) {
        zlink_pollitem_t items[] = {{pub_monitor_, 0, ZLINK_POLLIN, 0},
                                    {sub_monitor_, 0, ZLINK_POLLIN, 0}};
        if (zlink_poll (items, 2, 100, NULL) <= 0)
            continue;

        for (int i = 0; i < 2; ++i) {
            if ((items[i].revents & ZLINK_POLLIN) == 0)
                continue;
            for (;;) {
                zlink_monitor_event_t event;
                if (recv_monitor_event_from_socket (i == 0 ? pub_monitor_ : sub_monitor_, &event,
                                                    ZLINK_DONTWAIT)
                    != 0) {
                    break;
                }
                if (event.event == ZLINK_EVENT_CONNECTION_READY)
                    ready[i] = true;
            }
        }

        if (ready[0] && ready[1])
            return true;
    }

    return false;
}


void configure_pair_socket (void *socket_)
{
    const int zero = 0;
    const int timeout_ms = 3000;
    TEST_ASSERT_SUCCESS_ERRNO (zlink_set_option (socket_, ZLINK_OPT_LINGER, &zero, sizeof (zero)));
    TEST_ASSERT_SUCCESS_ERRNO (
      zlink_set_option (socket_, ZLINK_OPT_SNDTIMEO, &timeout_ms, sizeof (timeout_ms)));
    TEST_ASSERT_SUCCESS_ERRNO (
      zlink_set_option (socket_, ZLINK_OPT_RCVTIMEO, &timeout_ms, sizeof (timeout_ms)));
}

#if defined(ZLINK_HAVE_WINDOWS)
int connect_raw_tcp (const char *)
{
    errno = EOPNOTSUPP;
    return -1;
}

int set_raw_fd_timeout (int, int)
{
    errno = EOPNOTSUPP;
    return -1;
}

int send_stream_packet (int, const void *, size_t)
{
    errno = EOPNOTSUPP;
    return -1;
}

int recv_stream_packet (int, void *, size_t)
{
    errno = EOPNOTSUPP;
    return -1;
}

int recv_exact (int, void *, size_t)
{
    errno = EOPNOTSUPP;
    return -1;
}

void close_raw_fd (int)
{
}
#else
bool parse_tcp_endpoint (const char *endpoint_, char host_[64], int *port_)
{
    char proto[8] = {0};
    if (sscanf (endpoint_, "%7[^:]://%63[^:]:%d", proto, host_, port_) != 3)
        return false;
    return strcmp (proto, "tcp") == 0;
}

int connect_raw_tcp (const char *endpoint_)
{
    char host[64];
    int port = 0;
    if (!parse_tcp_endpoint (endpoint_, host, &port)) {
        errno = EINVAL;
        return -1;
    }

    const int fd = socket (AF_INET, SOCK_STREAM, IPPROTO_TCP);
    if (fd < 0)
        return -1;

    struct sockaddr_in addr;
    memset (&addr, 0, sizeof (addr));
    addr.sin_family = AF_INET;
    addr.sin_port = htons (static_cast<uint16_t> (port));
    if (inet_pton (AF_INET, host, &addr.sin_addr) != 1) {
        close (fd);
        errno = EINVAL;
        return -1;
    }
    if (connect (fd, reinterpret_cast<const struct sockaddr *> (&addr), sizeof (addr)) != 0) {
        const int err = errno;
        close (fd);
        errno = err;
        return -1;
    }
    return fd;
}

int send_stream_packet (int fd_, const void *data_, size_t size_)
{
    size_t off = 0;
    const unsigned char *buf = static_cast<const unsigned char *> (data_);
    while (off < size_) {
        const ssize_t rc = send (fd_, buf + off, size_ - off, 0);
        if (rc > 0) {
            off += static_cast<size_t> (rc);
            continue;
        }
        if (rc < 0 && errno == EINTR)
            continue;
        return -1;
    }
    return 0;
}


int recv_exact (int fd_, void *buf_, size_t size_)
{
    size_t off = 0;
    unsigned char *dst = static_cast<unsigned char *> (buf_);
    while (off < size_) {
        const ssize_t rc = recv (fd_, dst + off, size_ - off, 0);
        if (rc > 0) {
            off += static_cast<size_t> (rc);
            continue;
        }
        if (rc < 0 && errno == EINTR)
            continue;
        return -1;
    }
    return 0;
}

int set_raw_fd_timeout (int fd_, int timeout_ms_)
{
    struct timeval tv;
    tv.tv_sec = timeout_ms_ / 1000;
    tv.tv_usec = (timeout_ms_ % 1000) * 1000;
    if (setsockopt (fd_, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof (tv)) != 0)
        return -1;
    if (setsockopt (fd_, SOL_SOCKET, SO_SNDTIMEO, &tv, sizeof (tv)) != 0)
        return -1;
    return 0;
}

void close_raw_fd (int fd_)
{
    if (fd_ >= 0)
        close (fd_);
}
#endif


bool recv_stream_routing_id_and_payload (void *socket_,
                                         zlink_routing_id_t *rid_out_,
                                         zlink_msg_t *payload_out_)
{
    const zlink_routing_id_t *source_rid = NULL;
    size_t has_more = 0;
    const zlink_recv_result_t recv_rc =
      zlink_recv (socket_, &source_rid, payload_out_, 1, &has_more, ZLINK_RECV_FLAGS_NONE);
    if (recv_rc != ZLINK_RECV_OK)
        return false;

    if (!source_rid || source_rid->size != stream_routing_id_size) {
        const int close_rc = zlink_msg_close (payload_out_);
        TEST_ASSERT_SUCCESS_ERRNO (close_rc);
        TEST_ASSERT_SUCCESS_ERRNO (zlink_msg_init (payload_out_));
        errno = EPROTO;
        return false;
    }

    *rid_out_ = *source_rid;
    if (has_more != 1) {
        const int close_rc = zlink_msg_close (payload_out_);
        TEST_ASSERT_SUCCESS_ERRNO (close_rc);
        TEST_ASSERT_SUCCESS_ERRNO (zlink_msg_init (payload_out_));
        errno = EPROTO;
        return false;
    }
    return true;
}


void run_pair_ready_matrix (monitor_mode_t monitor_mode_, socket_mode_t socket_mode_)
{
    void *server = test_context_socket (ZLINK_SOCKET_PAIR);
    void *client = test_context_socket (ZLINK_SOCKET_PAIR);
    TEST_ASSERT_NOT_NULL (server);
    TEST_ASSERT_NOT_NULL (client);
    configure_pair_socket (server);
    configure_pair_socket (client);

    (void) socket_mode_;

    zlink_socket_monitor_open_options_t monitor_opts;
    memset (&monitor_opts, 0, sizeof (monitor_opts));
    monitor_opts.events = ZLINK_EVENT_CONNECTION_READY;
    void *monitor = zlink_socket_monitor_open (server, &monitor_opts);
    TEST_ASSERT_NOT_NULL (monitor);
    configure_pair_socket (monitor);

    (void) monitor_mode_;

    char endpoint[MAX_SOCKET_STRING];
    bind_loopback_ipv4 (server, endpoint, sizeof (endpoint));
    TEST_ASSERT_SUCCESS_ERRNO (zlink_connect (client, endpoint));

    const bool ready = wait_for_monitor_ready_recv (monitor, 3000);
    TEST_ASSERT_TRUE (ready);

    TEST_ASSERT_SUCCESS_ERRNO (zlink_send (client, "ping", 4, 0));

    char request_buf[16] = {0};
    TEST_ASSERT_EQUAL_INT (4, zlink_recv (server, request_buf, sizeof (request_buf), 0));
    TEST_ASSERT_EQUAL_STRING ("ping", request_buf);
    TEST_ASSERT_SUCCESS_ERRNO (zlink_send (server, "pong", 4, 0));

    char reply_buf[16] = {0};
    TEST_ASSERT_EQUAL_INT (4, zlink_recv (client, reply_buf, sizeof (reply_buf), 0));
    TEST_ASSERT_EQUAL_STRING ("pong", reply_buf);

    TEST_ASSERT_SUCCESS_ERRNO (zlink_monitor_close (&monitor));
    test_context_socket_close_zero_linger (client);
    test_context_socket_close_zero_linger (server);
}

void run_dealer_router_ready_matrix (monitor_mode_t monitor_mode_)
{
    void *server = test_context_socket (ZLINK_SOCKET_ROUTER);
    void *client = test_context_socket (ZLINK_SOCKET_DEALER);
    TEST_ASSERT_NOT_NULL (server);
    TEST_ASSERT_NOT_NULL (client);
    configure_pair_socket (server);
    configure_pair_socket (client);

    const char dealer_id[] = "MRX01";
    TEST_ASSERT_SUCCESS_ERRNO (zlink_set_routing_id (client, dealer_id, sizeof (dealer_id) - 1));

    zlink_socket_monitor_open_options_t monitor_opts;
    memset (&monitor_opts, 0, sizeof (monitor_opts));
    monitor_opts.events = ZLINK_EVENT_CONNECTION_READY;
    void *monitor = zlink_socket_monitor_open (server, &monitor_opts);
    TEST_ASSERT_NOT_NULL (monitor);
    configure_pair_socket (monitor);

    (void) monitor_mode_;

    char endpoint[MAX_SOCKET_STRING];
    bind_loopback_ipv4 (server, endpoint, sizeof (endpoint));
    TEST_ASSERT_SUCCESS_ERRNO (zlink_connect (client, endpoint));

    unsigned char routing_id[255];
    size_t routing_id_size = 0;
    zlink_monitor_event_t server_ready;
    memset (&server_ready, 0, sizeof (server_ready));
    const bool ready = wait_for_monitor_ready_recv_with_activity (monitor, server, 3000, routing_id,
                                                                  &routing_id_size, &server_ready);
    TEST_ASSERT_TRUE (ready);
    TEST_ASSERT_TRUE (routing_id_size > 0);
    TEST_ASSERT_EQUAL_UINT64 (1, server_ready.value);
    TEST_ASSERT_EQUAL_UINT (ZLINK_MONITOR_TRANSPORT_LANE_APPLICATION, server_ready.transport_lane);
    TEST_ASSERT_TRUE ((server_ready.flags & ZLINK_MONITOR_EVENT_FLAG_CONNECTION_READY_EDGE) != 0);

    TEST_ASSERT_SUCCESS_ERRNO (zlink_send (client, "ping", 4, 0));

    const zlink_routing_id_t *source_node_rid = NULL;
    uint64_t request_seq = 0;
    zlink_msg_t *parts = NULL;
    size_t part_count = 0;
    TEST_ASSERT_SUCCESS_ERRNO (
      zlink_router_recv (server, &source_node_rid, &request_seq, &parts, &part_count, 0));
    TEST_ASSERT_EQUAL_UINT64 (0, request_seq);
    TEST_ASSERT_EQUAL_UINT64 (static_cast<uint64_t> (routing_id_size), source_node_rid->size);
    TEST_ASSERT_EQUAL_MEMORY (routing_id, source_node_rid->data, routing_id_size);
    TEST_ASSERT_EQUAL_UINT64 (1, part_count);
    TEST_ASSERT_EQUAL_UINT64 (4, zlink_msg_size (&parts[0]));
    TEST_ASSERT_EQUAL_MEMORY ("ping", zlink_msg_data (&parts[0]), 4);
    zlink_multipart_close (parts, part_count);

    TEST_ASSERT_EQUAL_INT (4, test_stream_send_bytes (server, source_node_rid, "pong", 4, 0));

    char reply_buf[16] = {0};
    TEST_ASSERT_EQUAL_INT (4, zlink_recv (client, reply_buf, sizeof (reply_buf), 0));
    TEST_ASSERT_EQUAL_STRING ("pong", reply_buf);

    TEST_ASSERT_SUCCESS_ERRNO (zlink_monitor_close (&monitor));
    test_context_socket_close_zero_linger (client);
    test_context_socket_close_zero_linger (server);
}

void run_router_router_ready_matrix (monitor_mode_t monitor_mode_)
{
    void *server = test_context_socket (ZLINK_SOCKET_ROUTER);
    void *client = test_context_socket (ZLINK_SOCKET_ROUTER);
    TEST_ASSERT_NOT_NULL (server);
    TEST_ASSERT_NOT_NULL (client);
    configure_pair_socket (server);
    configure_pair_socket (client);

    const char server_id[] = "SRV01";
    const char client_id[] = "CLT01";
    TEST_ASSERT_SUCCESS_ERRNO (zlink_set_routing_id (server, server_id, sizeof (server_id) - 1));
    TEST_ASSERT_SUCCESS_ERRNO (zlink_set_routing_id (client, client_id, sizeof (client_id) - 1));
    TEST_ASSERT_SUCCESS_ERRNO (zlink_set_router_option (client, ZLINK_ROUTER_OPT_CONNECT_ROUTING_ID,
                                                        server_id, sizeof (server_id) - 1));

    zlink_socket_monitor_open_options_t monitor_opts;
    memset (&monitor_opts, 0, sizeof (monitor_opts));
    monitor_opts.events = ZLINK_EVENT_CONNECTION_READY;
    void *monitor = zlink_socket_monitor_open (server, &monitor_opts);
    TEST_ASSERT_NOT_NULL (monitor);
    configure_pair_socket (monitor);

    (void) monitor_mode_;

    char endpoint[MAX_SOCKET_STRING];
    bind_loopback_ipv4 (server, endpoint, sizeof (endpoint));
    TEST_ASSERT_SUCCESS_ERRNO (zlink_connect (client, endpoint));

    unsigned char routing_id[255];
    size_t routing_id_size = 0;
    zlink_monitor_event_t server_ready;
    memset (&server_ready, 0, sizeof (server_ready));
    const bool ready = wait_for_monitor_ready_recv_with_activity (monitor, server, 3000, routing_id,
                                                                  &routing_id_size, &server_ready);
    TEST_ASSERT_TRUE (ready);
    TEST_ASSERT_TRUE (routing_id_size > 0);
    TEST_ASSERT_EQUAL_INT (sizeof (client_id) - 1, static_cast<int> (routing_id_size));
    TEST_ASSERT_EQUAL_MEMORY (client_id, routing_id, routing_id_size);
    TEST_ASSERT_EQUAL_UINT64 (1, server_ready.value);
    TEST_ASSERT_EQUAL_UINT (ZLINK_MONITOR_TRANSPORT_LANE_APPLICATION, server_ready.transport_lane);

    zlink_routing_id_t server_rid = {};
    server_rid.size = static_cast<uint8_t> (sizeof (server_id) - 1);
    memcpy (server_rid.data, server_id, server_rid.size);
    TEST_ASSERT_EQUAL_INT (4, test_stream_send_bytes (client, &server_rid, "ping", 4, 0));

    const zlink_routing_id_t *source_node_rid = NULL;
    uint64_t request_seq = 0;
    zlink_msg_t *parts = NULL;
    size_t part_count = 0;
    TEST_ASSERT_SUCCESS_ERRNO (
      zlink_router_recv (server, &source_node_rid, &request_seq, &parts, &part_count, 0));
    TEST_ASSERT_EQUAL_UINT64 (0, request_seq);
    TEST_ASSERT_EQUAL_UINT64 (sizeof (client_id) - 1, source_node_rid->size);
    TEST_ASSERT_EQUAL_MEMORY (client_id, source_node_rid->data, source_node_rid->size);
    TEST_ASSERT_EQUAL_UINT64 (1, part_count);
    TEST_ASSERT_EQUAL_UINT64 (4, zlink_msg_size (&parts[0]));
    TEST_ASSERT_EQUAL_MEMORY ("ping", zlink_msg_data (&parts[0]), 4);
    zlink_multipart_close (parts, part_count);

    TEST_ASSERT_EQUAL_INT (4, test_stream_send_bytes (server, source_node_rid, "pong", 4, 0));

    const zlink_routing_id_t *reply_source_node_rid = NULL;
    uint64_t reply_request_seq = 0;
    zlink_msg_t *reply_parts = NULL;
    size_t reply_part_count = 0;
    TEST_ASSERT_SUCCESS_ERRNO (zlink_router_recv (
      client, &reply_source_node_rid, &reply_request_seq, &reply_parts, &reply_part_count, 0));
    TEST_ASSERT_EQUAL_UINT64 (0, reply_request_seq);
    TEST_ASSERT_EQUAL_UINT64 (sizeof (server_id) - 1, reply_source_node_rid->size);
    TEST_ASSERT_EQUAL_MEMORY (server_id, reply_source_node_rid->data, reply_source_node_rid->size);
    TEST_ASSERT_EQUAL_UINT64 (1, reply_part_count);
    TEST_ASSERT_EQUAL_UINT64 (4, zlink_msg_size (&reply_parts[0]));
    TEST_ASSERT_EQUAL_MEMORY ("pong", zlink_msg_data (&reply_parts[0]), 4);
    zlink_multipart_close (reply_parts, reply_part_count);

    TEST_ASSERT_SUCCESS_ERRNO (zlink_monitor_close (&monitor));
    test_context_socket_close_zero_linger (client);
    test_context_socket_close_zero_linger (server);
}

void run_pubsub_ready_matrix (monitor_mode_t monitor_mode_)
{
    void *pub = test_context_socket (ZLINK_SOCKET_XPUB);
    void *sub = test_context_socket (ZLINK_SOCKET_SUB);
    TEST_ASSERT_NOT_NULL (pub);
    TEST_ASSERT_NOT_NULL (sub);
    configure_pair_socket (pub);
    configure_pair_socket (sub);
    TEST_ASSERT_SUCCESS_ERRNO (zlink_set_subscription (sub, "topic"));

    zlink_socket_monitor_open_options_t sub_monitor_opts;
    memset (&sub_monitor_opts, 0, sizeof (sub_monitor_opts));
    sub_monitor_opts.events = ZLINK_EVENT_CONNECTION_READY;
    void *sub_monitor = zlink_socket_monitor_open (sub, &sub_monitor_opts);
    TEST_ASSERT_NOT_NULL (sub_monitor);
    configure_pair_socket (sub_monitor);

    zlink_socket_monitor_open_options_t pub_monitor_opts;
    memset (&pub_monitor_opts, 0, sizeof (pub_monitor_opts));
    pub_monitor_opts.events = ZLINK_EVENT_CONNECTION_READY;
    void *pub_monitor = zlink_socket_monitor_open (pub, &pub_monitor_opts);
    TEST_ASSERT_NOT_NULL (pub_monitor);
    configure_pair_socket (pub_monitor);

    (void) monitor_mode_;

    char endpoint[MAX_SOCKET_STRING];
    bind_loopback_ipv4 (pub, endpoint, sizeof (endpoint));
    TEST_ASSERT_SUCCESS_ERRNO (zlink_connect (sub, endpoint));

    const bool ready = wait_for_pubsub_connection_ready_recv (pub_monitor, sub_monitor, 3000);
    TEST_ASSERT_SUCCESS_ERRNO (zlink_monitor_close (&pub_monitor));
    TEST_ASSERT_SUCCESS_ERRNO (zlink_monitor_close (&sub_monitor));
    TEST_ASSERT_TRUE (ready);

    // Logical connection readiness does not guarantee subscription propagation.
    char subscription_topic[32] = {};
    size_t subscription_topic_len = 0;
    int subscribed = 0;
    TEST_ASSERT_EQUAL_INT (ZLINK_RECV_OK,
                           zlink_xpub_recv (pub, NULL, &subscribed, subscription_topic,
                                            sizeof (subscription_topic), &subscription_topic_len,
                                            ZLINK_RECV_FLAGS_NONE));
    TEST_ASSERT_EQUAL_INT (1, subscribed);
    TEST_ASSERT_EQUAL_UINT64 (5, subscription_topic_len);
    TEST_ASSERT_EQUAL_MEMORY ("topic", subscription_topic, subscription_topic_len);

    send_published_string_expect_success (pub, "topic", "payload-1");
    send_published_string_expect_success (pub, "topic", "payload-2");
    send_published_string_expect_success (pub, "topic", "payload-3");

    for (int i = 0; i < 3; ++i) {
        zlink_msg_t *parts = NULL;
        size_t part_count = 0;
        char topic[32] = {0};
        size_t topic_len = sizeof (topic);
        TEST_ASSERT_SUCCESS_ERRNO (
          zlink_subscribe (sub, NULL, &parts, &part_count, topic, &topic_len, 0));
        TEST_ASSERT_EQUAL_UINT64 (1, part_count);
        TEST_ASSERT_EQUAL_STRING ("topic", topic);
        if (i == 0)
            TEST_ASSERT_EQUAL_MEMORY ("payload-1", zlink_msg_data (&parts[0]), 9);
        else if (i == 1)
            TEST_ASSERT_EQUAL_MEMORY ("payload-2", zlink_msg_data (&parts[0]), 9);
        else
            TEST_ASSERT_EQUAL_MEMORY ("payload-3", zlink_msg_data (&parts[0]), 9);
        zlink_multipart_close (parts, part_count);
    }

    test_context_socket_close_zero_linger (sub);
    test_context_socket_close_zero_linger (pub);
}

void run_stream_ready_matrix (monitor_mode_t monitor_mode_, socket_mode_t socket_mode_)
{
#if defined(ZLINK_HAVE_WINDOWS)
    TEST_IGNORE_MESSAGE ("STREAM raw TCP regression skipped on Windows");
#else
    void *server = test_context_socket (ZLINK_SOCKET_STREAM);
    TEST_ASSERT_NOT_NULL (server);
    configure_pair_socket (server);
    zlink_stream_recv_mode_t recv_mode = ZLINK_STREAM_RECV_MODE_RAW;
    TEST_ASSERT_SUCCESS_ERRNO (
      zlink_set_stream_option (server, ZLINK_STREAM_OPT_RECV_MODE, &recv_mode, sizeof (recv_mode)));

    zlink_socket_monitor_open_options_t monitor_opts;
    memset (&monitor_opts, 0, sizeof (monitor_opts));
    monitor_opts.events = ZLINK_EVENT_CONNECTION_READY;
    void *monitor = zlink_socket_monitor_open (server, &monitor_opts);
    TEST_ASSERT_NOT_NULL (monitor);
    configure_pair_socket (monitor);

    (void) monitor_mode_;

    (void) socket_mode_;

    char endpoint[MAX_SOCKET_STRING];
    bind_loopback_ipv4 (server, endpoint, sizeof (endpoint));

    const int client_fd = connect_raw_tcp (endpoint);
    TEST_ASSERT_TRUE (client_fd >= 0);
    TEST_ASSERT_EQUAL_INT (0, set_raw_fd_timeout (client_fd, 3000));

    TEST_ASSERT_EQUAL_INT (0, send_stream_packet (client_fd, "cli", 3));

    unsigned char routing_id[stream_routing_id_size];
    size_t routing_id_size = 0;
    zlink_routing_id_t rid;
    zlink_msg_t payload;
    TEST_ASSERT_SUCCESS_ERRNO (zlink_msg_init (&payload));
    TEST_ASSERT_TRUE (recv_stream_routing_id_and_payload (server, &rid, &payload));
    const bool ready = wait_for_monitor_ready_recv_with_activity (monitor, server, 3000, routing_id,
                                                                  &routing_id_size);
    TEST_ASSERT_TRUE (ready);
    TEST_ASSERT_EQUAL_UINT64 (stream_routing_id_size, routing_id_size);
    TEST_ASSERT_EQUAL_UINT64 (stream_routing_id_size, rid.size);
    TEST_ASSERT_EQUAL_MEMORY (routing_id, rid.data, stream_routing_id_size);
    TEST_ASSERT_EQUAL_MEMORY ("cli", zlink_msg_data (&payload), 3);
    TEST_ASSERT_EQUAL_INT (
      3, TEST_ASSERT_SUCCESS_ERRNO (test_stream_send_single_msg (server, &rid, &payload, 0)));
    TEST_ASSERT_SUCCESS_ERRNO (zlink_msg_close (&payload));

    unsigned char echo_buf[4];
    TEST_ASSERT_EQUAL_INT (0, recv_exact (client_fd, echo_buf, 3));
    TEST_ASSERT_EQUAL_UINT8_ARRAY (reinterpret_cast<const unsigned char *> ("cli"), echo_buf, 3);

    close_raw_fd (client_fd);
    TEST_ASSERT_SUCCESS_ERRNO (zlink_monitor_close (&monitor));
    test_context_socket_close_zero_linger (server);
#endif
}

size_t count_extra_ready_events (void *monitor_)
{
    //  Readiness has already been observed, so any further ready event is a
    //  second report of the same connection.
    msleep (200);
    size_t extra = 0;
    for (;;) {
        zlink_monitor_event_t event;
        if (recv_monitor_event_from_socket (monitor_, &event, ZLINK_DONTWAIT) != 0)
            break;
        if (event.event == ZLINK_EVENT_CONNECTION_READY)
            ++extra;
    }
    return extra;
}


// Inproc has no engine handshake. A DEALER-ROUTER pair becomes ready from its
// one Application pipe, and both sockets must observe exactly one logical
// ready event whichever of bind and connect happens first.
void run_inproc_dealer_router_ready (bool connect_before_bind_, const char *endpoint_)
{
    void *server = test_context_socket (ZLINK_SOCKET_ROUTER);
    void *client = test_context_socket (ZLINK_SOCKET_DEALER);
    TEST_ASSERT_NOT_NULL (server);
    TEST_ASSERT_NOT_NULL (client);
    configure_pair_socket (server);
    configure_pair_socket (client);

    const char dealer_id[] = "MRXIN";
    TEST_ASSERT_SUCCESS_ERRNO (zlink_set_routing_id (client, dealer_id, sizeof (dealer_id) - 1));

    zlink_socket_monitor_open_options_t monitor_opts;
    memset (&monitor_opts, 0, sizeof (monitor_opts));
    monitor_opts.events = ZLINK_EVENT_CONNECTION_READY;
    void *server_monitor = zlink_socket_monitor_open (server, &monitor_opts);
    void *client_monitor = zlink_socket_monitor_open (client, &monitor_opts);
    TEST_ASSERT_NOT_NULL (server_monitor);
    TEST_ASSERT_NOT_NULL (client_monitor);
    configure_pair_socket (server_monitor);
    configure_pair_socket (client_monitor);

    if (connect_before_bind_) {
        TEST_ASSERT_SUCCESS_ERRNO (zlink_connect (client, endpoint_));
        TEST_ASSERT_SUCCESS_ERRNO (zlink_bind (server, endpoint_));
    } else {
        TEST_ASSERT_SUCCESS_ERRNO (zlink_bind (server, endpoint_));
        TEST_ASSERT_SUCCESS_ERRNO (zlink_connect (client, endpoint_));
    }

    unsigned char routing_id[255];
    size_t routing_id_size = 0;
    zlink_monitor_event_t server_ready;
    zlink_monitor_event_t client_ready;
    memset (&server_ready, 0, sizeof (server_ready));
    memset (&client_ready, 0, sizeof (client_ready));
    TEST_ASSERT_TRUE (wait_for_monitor_ready_recv_with_activity (
      server_monitor, server, 3000, routing_id, &routing_id_size, &server_ready));
    TEST_ASSERT_TRUE (wait_for_monitor_ready_recv (client_monitor, 3000, &client_ready));

    TEST_ASSERT_EQUAL_UINT64 (1, server_ready.value);
    TEST_ASSERT_EQUAL_UINT64 (1, client_ready.value);
    TEST_ASSERT_EQUAL_UINT (ZLINK_MONITOR_TRANSPORT_LANE_APPLICATION, server_ready.transport_lane);
    TEST_ASSERT_EQUAL_UINT (ZLINK_MONITOR_TRANSPORT_LANE_APPLICATION, client_ready.transport_lane);

    TEST_ASSERT_EQUAL_UINT64 (0, count_extra_ready_events (server_monitor));
    TEST_ASSERT_EQUAL_UINT64 (0, count_extra_ready_events (client_monitor));

    TEST_ASSERT_SUCCESS_ERRNO (zlink_send (client, "ping", 4, 0));

    const zlink_routing_id_t *source_node_rid = NULL;
    uint64_t request_seq = 0;
    zlink_msg_t *parts = NULL;
    size_t part_count = 0;
    TEST_ASSERT_SUCCESS_ERRNO (
      zlink_router_recv (server, &source_node_rid, &request_seq, &parts, &part_count, 0));
    TEST_ASSERT_EQUAL_UINT64 (1, part_count);
    TEST_ASSERT_EQUAL_UINT64 (4, zlink_msg_size (&parts[0]));
    TEST_ASSERT_EQUAL_MEMORY ("ping", zlink_msg_data (&parts[0]), 4);
    TEST_ASSERT_EQUAL_UINT64 (sizeof (dealer_id) - 1, source_node_rid->size);
    TEST_ASSERT_EQUAL_MEMORY (dealer_id, source_node_rid->data, sizeof (dealer_id) - 1);
    zlink_multipart_close (parts, part_count);

    TEST_ASSERT_SUCCESS_ERRNO (zlink_monitor_close (&client_monitor));
    TEST_ASSERT_SUCCESS_ERRNO (zlink_monitor_close (&server_monitor));
    test_context_socket_close_zero_linger (client);
    test_context_socket_close_zero_linger (server);
}

//  Two paired peers on one inproc endpoint must be reported as two separate
//  ready connections. A pair readiness key that mixed up the two peers would
//  either merge their lanes into one event or leave one peer unreported.
void run_inproc_two_dealers_ready ()
{
    const char *endpoint = "inproc://monitor_inproc_ready_two_dealers";
    void *server = test_context_socket (ZLINK_SOCKET_ROUTER);
    TEST_ASSERT_NOT_NULL (server);
    configure_pair_socket (server);

    zlink_socket_monitor_open_options_t monitor_opts;
    memset (&monitor_opts, 0, sizeof (monitor_opts));
    monitor_opts.events = ZLINK_EVENT_CONNECTION_READY;
    void *server_monitor = zlink_socket_monitor_open (server, &monitor_opts);
    TEST_ASSERT_NOT_NULL (server_monitor);
    configure_pair_socket (server_monitor);

    TEST_ASSERT_SUCCESS_ERRNO (zlink_bind (server, endpoint));

    void *clients[2] = {NULL, NULL};
    const char *client_ids[2] = {"MRXI1", "MRXI2"};
    for (size_t i = 0; i != 2; ++i) {
        clients[i] = test_context_socket (ZLINK_SOCKET_DEALER);
        TEST_ASSERT_NOT_NULL (clients[i]);
        configure_pair_socket (clients[i]);
        TEST_ASSERT_SUCCESS_ERRNO (zlink_set_routing_id (clients[i], client_ids[i], 5));
        TEST_ASSERT_SUCCESS_ERRNO (zlink_connect (clients[i], endpoint));
        TEST_ASSERT_TRUE (wait_for_monitor_ready_recv (server_monitor, 3000));
    }

    TEST_ASSERT_EQUAL_UINT64 (0, count_extra_ready_events (server_monitor));

    for (size_t i = 0; i != 2; ++i) {
        TEST_ASSERT_SUCCESS_ERRNO (zlink_send (clients[i], "ping", 4, 0));

        const zlink_routing_id_t *source_node_rid = NULL;
        uint64_t request_seq = 0;
        zlink_msg_t *parts = NULL;
        size_t part_count = 0;
        TEST_ASSERT_SUCCESS_ERRNO (
          zlink_router_recv (server, &source_node_rid, &request_seq, &parts, &part_count, 0));
        TEST_ASSERT_EQUAL_UINT64 (1, part_count);
        TEST_ASSERT_EQUAL_UINT64 (5, source_node_rid->size);
        TEST_ASSERT_EQUAL_MEMORY (client_ids[i], source_node_rid->data, 5);
        zlink_multipart_close (parts, part_count);
    }

    TEST_ASSERT_SUCCESS_ERRNO (zlink_monitor_close (&server_monitor));
    for (size_t i = 0; i != 2; ++i)
        test_context_socket_close_zero_linger (clients[i]);
    test_context_socket_close_zero_linger (server);
}

#if defined ZLINK_HAVE_WS
void run_ws_dealer_router_ready (bool secure_)
{
    void *server = test_context_socket (ZLINK_SOCKET_ROUTER);
    void *client = test_context_socket (ZLINK_SOCKET_DEALER);
    TEST_ASSERT_NOT_NULL (server);
    TEST_ASSERT_NOT_NULL (client);
    configure_pair_socket (server);
    configure_pair_socket (client);

    const char dealer_id[] = "MRXWS";
    TEST_ASSERT_SUCCESS_ERRNO (zlink_set_routing_id (client, dealer_id, sizeof (dealer_id) - 1));

#if defined ZLINK_HAVE_WSS
    tls_test_files_t files;
    if (secure_) {
        files = make_tls_test_files ();
        const int trust_system = 0;
        TEST_ASSERT_SUCCESS_ERRNO (zlink_set_option (client, ZLINK_OPT_TLS_TRUST_SYSTEM,
                                                     &trust_system, sizeof (trust_system)));
        TEST_ASSERT_SUCCESS_ERRNO (zlink_set_option (
          server, ZLINK_OPT_TLS_CERT, files.server_cert.c_str (), files.server_cert.size ()));
        TEST_ASSERT_SUCCESS_ERRNO (zlink_set_option (
          server, ZLINK_OPT_TLS_KEY, files.server_key.c_str (), files.server_key.size ()));
        TEST_ASSERT_SUCCESS_ERRNO (zlink_set_option (
          client, ZLINK_OPT_TLS_CA, files.ca_cert.c_str (), files.ca_cert.size ()));
        const char hostname[] = "localhost";
        TEST_ASSERT_SUCCESS_ERRNO (
          zlink_set_option (client, ZLINK_OPT_TLS_HOSTNAME, hostname, strlen (hostname)));
    }
#else
    TEST_ASSERT_FALSE (secure_);
#endif

    zlink_socket_monitor_open_options_t monitor_opts;
    memset (&monitor_opts, 0, sizeof (monitor_opts));
    monitor_opts.events = ZLINK_EVENT_CONNECTION_READY;
    void *server_monitor = zlink_socket_monitor_open (server, &monitor_opts);
    void *client_monitor = zlink_socket_monitor_open (client, &monitor_opts);
    TEST_ASSERT_NOT_NULL (server_monitor);
    TEST_ASSERT_NOT_NULL (client_monitor);
    configure_pair_socket (server_monitor);
    configure_pair_socket (client_monitor);

    TEST_ASSERT_SUCCESS_ERRNO (
      zlink_bind (server, secure_ ? "wss://127.0.0.1:*" : "ws://127.0.0.1:*"));
    char endpoint[256];
    size_t endpoint_size = sizeof (endpoint);
    TEST_ASSERT_SUCCESS_ERRNO (
      zlink_get_option (server, ZLINK_OPT_LAST_ENDPOINT, endpoint, &endpoint_size));
    TEST_ASSERT_SUCCESS_ERRNO (zlink_connect (client, endpoint));

    unsigned char routing_id[255];
    size_t routing_id_size = 0;
    zlink_monitor_event_t server_ready;
    zlink_monitor_event_t client_ready;
    memset (&server_ready, 0, sizeof (server_ready));
    memset (&client_ready, 0, sizeof (client_ready));
    TEST_ASSERT_TRUE (wait_for_monitor_ready_recv_with_activity (
      server_monitor, server, 5000, routing_id, &routing_id_size, &server_ready));
    TEST_ASSERT_TRUE (wait_for_monitor_ready_recv (client_monitor, 5000, &client_ready));
    TEST_ASSERT_EQUAL_UINT64 (sizeof (dealer_id) - 1, routing_id_size);
    TEST_ASSERT_EQUAL_MEMORY (dealer_id, routing_id, routing_id_size);
    TEST_ASSERT_EQUAL_UINT (ZLINK_MONITOR_TRANSPORT_LANE_APPLICATION, server_ready.transport_lane);
    TEST_ASSERT_EQUAL_UINT (ZLINK_MONITOR_TRANSPORT_LANE_APPLICATION, client_ready.transport_lane);
    TEST_ASSERT_EQUAL_UINT64 (0, count_extra_ready_events (server_monitor));
    TEST_ASSERT_EQUAL_UINT64 (0, count_extra_ready_events (client_monitor));

    TEST_ASSERT_SUCCESS_ERRNO (zlink_send (client, "ping", 4, 0));
    const zlink_routing_id_t *source_node_rid = NULL;
    uint64_t request_seq = 0;
    zlink_msg_t *parts = NULL;
    size_t part_count = 0;
    TEST_ASSERT_SUCCESS_ERRNO (
      zlink_router_recv (server, &source_node_rid, &request_seq, &parts, &part_count, 0));
    TEST_ASSERT_EQUAL_UINT64 (1, part_count);
    TEST_ASSERT_EQUAL_MEMORY ("ping", zlink_msg_data (&parts[0]), 4);
    zlink_multipart_close (parts, part_count);

    TEST_ASSERT_SUCCESS_ERRNO (zlink_monitor_close (&client_monitor));
    TEST_ASSERT_SUCCESS_ERRNO (zlink_monitor_close (&server_monitor));
    test_context_socket_close_zero_linger (client);
    test_context_socket_close_zero_linger (server);
#if defined ZLINK_HAVE_WSS
    if (secure_)
        cleanup_tls_test_files (files);
#endif
}
#endif
} // namespace

void test_pair_ready_with_monitor_recv_and_socket_recv ()
{
    run_pair_ready_matrix (monitor_recv_mode, socket_recv_mode);
}

void test_dealer_router_ready_with_monitor_recv_and_socket_recv ()
{
    run_dealer_router_ready_matrix (monitor_recv_mode);
}

void test_inproc_dealer_router_ready_after_bind ()
{
    run_inproc_dealer_router_ready (false, "inproc://monitor_inproc_ready_after_bind");
}

void test_inproc_dealer_router_ready_after_pending_connect ()
{
    run_inproc_dealer_router_ready (true, "inproc://monitor_inproc_ready_pending_connect");
}

void test_inproc_two_dealers_ready_once_each ()
{
    run_inproc_two_dealers_ready ();
}

#if defined ZLINK_HAVE_WS
void test_ws_dealer_router_ready_once_on_application_lane ()
{
    run_ws_dealer_router_ready (false);
}
#if defined ZLINK_HAVE_WSS
void test_wss_dealer_router_ready_once_on_application_lane ()
{
    run_ws_dealer_router_ready (true);
}
#endif
#endif

void test_router_router_ready_with_monitor_recv_and_socket_recv ()
{
    run_router_router_ready_matrix (monitor_recv_mode);
}

void test_pubsub_ready_with_monitor_recv_and_socket_recv ()
{
    run_pubsub_ready_matrix (monitor_recv_mode);
}

void test_sub_bind_ready_edge_snapshot_is_ready ()
{
    for (int mode = 0; mode != 4; ++mode) {
        for (int iteration = 0; iteration != 300; ++iteration) {
            void *sub = test_context_socket (ZLINK_SOCKET_SUB);
            void *pub = test_context_socket (ZLINK_SOCKET_XPUB);
            configure_pair_socket (sub);
            configure_pair_socket (pub);
            TEST_ASSERT_SUCCESS_ERRNO (zlink_set_subscription (sub, ""));

            zlink_socket_monitor_open_options_t options = {};
            options.events = ZLINK_EVENT_CONNECTION_READY;
            void *monitors[] = {zlink_socket_monitor_open (sub, &options),
                                zlink_socket_monitor_open (pub, &options)};
            for (size_t i = 0; i != 2; ++i) {
                TEST_ASSERT_NOT_NULL (monitors[i]);
                configure_pair_socket (monitors[i]);
            }

            const bool sub_binds = mode < 2;
            const bool tcp = (mode % 2) != 0;
            void *binder = sub_binds ? sub : pub;
            void *connector = sub_binds ? pub : sub;
            char endpoint[MAX_SOCKET_STRING];
            if (tcp)
                bind_loopback_ipv4 (binder, endpoint, sizeof (endpoint));
            else {
                strcpy (endpoint, "inproc://monitor_sub_bind_ready_snapshot");
                TEST_ASSERT_SUCCESS_ERRNO (zlink_bind (binder, endpoint));
            }
            TEST_ASSERT_SUCCESS_ERRNO (zlink_connect (connector, endpoint));

            bool ready[2] = {};
            for (size_t i = 0; i != 2; ++i) {
                zlink_socket_monitor_event_t event = {};
                TEST_ASSERT_EQUAL_INT (
                  ZLINK_RECV_OK,
                  zlink_socket_monitor_recv (monitors[i], &event, ZLINK_RECV_FLAGS_NONE));
                TEST_ASSERT_EQUAL_UINT64 (ZLINK_EVENT_CONNECTION_READY, event.event);
                TEST_ASSERT_TRUE ((event.flags & ZLINK_MONITOR_EVENT_FLAG_CONNECTION_READY_EDGE)
                                  != 0);
                TEST_ASSERT_EQUAL_UINT64 (1, event.value);
                zlink_monitor_status_t status = {};
                TEST_ASSERT_SUCCESS_ERRNO (zlink_monitor_status (monitors[i], &status));
                ready[i] = (status.state_flags & ZLINK_MONITOR_STATE_READY) != 0;
            }

            for (size_t i = 0; i != 2; ++i)
                TEST_ASSERT_SUCCESS_ERRNO (zlink_monitor_close (&monitors[i]));
            test_context_socket_close_zero_linger (pub);
            test_context_socket_close_zero_linger (sub);
            TEST_ASSERT_TRUE_MESSAGE (ready[0], "SUB first snapshot after ready edge");
            TEST_ASSERT_TRUE_MESSAGE (ready[1], "XPUB first snapshot after ready edge");
        }
    }
}

void test_pubsub_delivery_ready_snapshot_and_reopen_after_ready ()
{
    void *pub = test_context_socket (ZLINK_SOCKET_PUB);
    void *sub = test_context_socket (ZLINK_SOCKET_SUB);
    TEST_ASSERT_NOT_NULL (pub);
    TEST_ASSERT_NOT_NULL (sub);
    configure_pair_socket (pub);
    configure_pair_socket (sub);
    TEST_ASSERT_SUCCESS_ERRNO (zlink_set_subscription (sub, "topic"));

    zlink_socket_monitor_open_options_t sub_ready_opts;
    memset (&sub_ready_opts, 0, sizeof (sub_ready_opts));
    sub_ready_opts.events = ZLINK_EVENT_CONNECTION_READY;
    void *sub_ready_monitor = zlink_socket_monitor_open (sub, &sub_ready_opts);
    TEST_ASSERT_NOT_NULL (sub_ready_monitor);
    configure_pair_socket (sub_ready_monitor);

    zlink_socket_monitor_open_options_t pub_ready_opts;
    memset (&pub_ready_opts, 0, sizeof (pub_ready_opts));
    pub_ready_opts.events = ZLINK_EVENT_CONNECTION_READY;
    void *pub_ready_monitor = zlink_socket_monitor_open (pub, &pub_ready_opts);
    TEST_ASSERT_NOT_NULL (pub_ready_monitor);
    configure_pair_socket (pub_ready_monitor);

    TEST_ASSERT_SUCCESS_ERRNO (zlink_bind (pub, "inproc://monitor_pubsub_ready_reopen"));
    TEST_ASSERT_SUCCESS_ERRNO (zlink_connect (sub, "inproc://monitor_pubsub_ready_reopen"));
    TEST_ASSERT_TRUE (
      wait_for_pubsub_connection_ready_recv (pub_ready_monitor, sub_ready_monitor, 3000));

    TEST_ASSERT_SUCCESS_ERRNO (zlink_monitor_close (&pub_ready_monitor));
    TEST_ASSERT_SUCCESS_ERRNO (zlink_monitor_close (&sub_ready_monitor));

    zlink_socket_monitor_open_options_t snapshot_opts;
    memset (&snapshot_opts, 0, sizeof (snapshot_opts));
    snapshot_opts.events = 0;
    void *snapshot_monitor = zlink_socket_monitor_open (pub, &snapshot_opts);
    TEST_ASSERT_NOT_NULL (snapshot_monitor);
    configure_pair_socket (snapshot_monitor);

    zlink_monitor_status_t status;
    memset (&status, 0, sizeof (status));
    TEST_ASSERT_SUCCESS_ERRNO (zlink_monitor_status (snapshot_monitor, &status));
    TEST_ASSERT_TRUE ((status.state_flags & ZLINK_MONITOR_STATE_READY) != 0);
    TEST_ASSERT_EQUAL_UINT (1u, status.auto_hwm_enabled);
    TEST_ASSERT_TRUE ((status.detail_flags & ZLINK_MONITOR_STATUS_DETAIL_AUTO_HWM_BUDGET) != 0);
    TEST_ASSERT_TRUE ((status.detail_flags & ZLINK_MONITOR_STATUS_DETAIL_AUTO_HWM_BUFFERS) != 0);
    TEST_ASSERT_EQUAL_INT (-1, status.auto_hwm_effective_sndbuf);
    TEST_ASSERT_EQUAL_INT (-1, status.auto_hwm_effective_rcvbuf);

    TEST_ASSERT_SUCCESS_ERRNO (zlink_monitor_close (&snapshot_monitor));

    zlink_socket_monitor_open_options_t late_pub_opts;
    memset (&late_pub_opts, 0, sizeof (late_pub_opts));
    late_pub_opts.events = ZLINK_EVENT_CONNECTION_READY;
    void *late_pub_monitor = zlink_socket_monitor_open (pub, &late_pub_opts);
    TEST_ASSERT_NOT_NULL (late_pub_monitor);
    configure_pair_socket (late_pub_monitor);

    memset (&status, 0, sizeof (status));
    TEST_ASSERT_SUCCESS_ERRNO (zlink_monitor_status (late_pub_monitor, &status));
    TEST_ASSERT_TRUE ((status.state_flags & ZLINK_MONITOR_STATE_READY) != 0);

    TEST_ASSERT_SUCCESS_ERRNO (zlink_monitor_close (&late_pub_monitor));
    test_context_socket_close_zero_linger (sub);
    test_context_socket_close_zero_linger (pub);
}

void test_pubsub_delivery_ready_reaches_1000_subscribers ()
{
    const size_t expected_subscribers = 1000;
    const int timeout_ms = 60000;
#if !defined(ZLINK_HAVE_WINDOWS)
    rlim_t required_soft = 0;
    const int limit_result =
      subscriber_fd_budget.raise_for_pubsub_subscribers (expected_subscribers, &required_soft);
    if (limit_result == 1) {
        const std::string skip_reason = "requires RLIMIT_NOFILE soft limit "
                                        + std::to_string (required_soft) + ", hard limit is "
                                        + std::to_string (subscriber_fd_budget.original.rlim_max);
        TEST_IGNORE_MESSAGE (skip_reason.c_str ());
    }
    TEST_ASSERT_EQUAL_INT_MESSAGE (0, limit_result, "failed to raise RLIMIT_NOFILE");
#else
    TEST_IGNORE_MESSAGE ("1000-subscriber test requires POSIX RLIMIT_NOFILE");
#endif
    void *ctx = zlink_ctx_new ();
    TEST_ASSERT_NOT_NULL (ctx);
    TEST_ASSERT_SUCCESS_ERRNO (
      zlink_ctx_set (ctx, ZLINK_MAX_SOCKETS, static_cast<int> (expected_subscribers + 32)));

    std::vector<void *> subs;
    subs.reserve (expected_subscribers);
    void *pub = zlink_socket (ctx, ZLINK_SOCKET_PUB);
    TEST_ASSERT_NOT_NULL (pub);
    configure_pair_socket (pub);

    zlink_socket_monitor_open_options_t pub_ready_opts;
    memset (&pub_ready_opts, 0, sizeof (pub_ready_opts));
    pub_ready_opts.events = ZLINK_EVENT_CONNECTION_READY;
    void *pub_ready_monitor = zlink_socket_monitor_open (pub, &pub_ready_opts);
    TEST_ASSERT_NOT_NULL (pub_ready_monitor);
    configure_pair_socket (pub_ready_monitor);

    std::unique_ptr<delivery_ready_value_probe_t> pub_probe (
      new delivery_ready_value_probe_t ());
    test_monitor_pull_dispatch_t pub_dispatch;
    TEST_ASSERT_TRUE (pub_dispatch.start (
      pub_ready_monitor, &delivery_ready_value_handler, pub_probe.get (),
      [] (void *ptr_) {
          delete static_cast<delivery_ready_value_probe_t *> (ptr_);
      }));

    TEST_ASSERT_SUCCESS_ERRNO (zlink_bind (pub, "tcp://127.0.0.1:*"));
    char endpoint[MAX_SOCKET_STRING];
    size_t endpoint_size = sizeof (endpoint);
    TEST_ASSERT_SUCCESS_ERRNO (
      zlink_get_option (pub, ZLINK_OPT_LAST_ENDPOINT, endpoint, &endpoint_size));

    for (size_t i = 0; i < expected_subscribers; ++i) {
        void *sub = zlink_socket (ctx, ZLINK_SOCKET_SUB);
        TEST_ASSERT_NOT_NULL (sub);
        configure_pair_socket (sub);
        TEST_ASSERT_SUCCESS_ERRNO (zlink_set_subscription (sub, "topic.bulk"));
        TEST_ASSERT_SUCCESS_ERRNO (zlink_connect (sub, endpoint));
        subs.push_back (sub);
    }

    TEST_ASSERT_TRUE (wait_for_pub_delivery_ready_value_at_least (
      pub_probe.get (), expected_subscribers, timeout_ms));
    TEST_ASSERT_EQUAL_UINT64 (expected_subscribers, pub_probe->last_value);

    zlink_monitor_status_t status;
    memset (&status, 0, sizeof (status));
    TEST_ASSERT_SUCCESS_ERRNO (zlink_monitor_status (pub_ready_monitor, &status));
    TEST_ASSERT_TRUE ((status.state_flags & ZLINK_MONITOR_STATE_READY) != 0);

    pub_dispatch.stop ();
    TEST_ASSERT_SUCCESS_ERRNO (zlink_monitor_close (&pub_ready_monitor));
    for (size_t i = 0; i < subs.size (); ++i)
        close_zero_linger (subs[i]);
    close_zero_linger (pub);
    TEST_ASSERT_SUCCESS_ERRNO (zlink_ctx_term (ctx));
    TEST_ASSERT_TRUE_MESSAGE (restore_subscriber_fd_budget (), "failed to restore RLIMIT_NOFILE");
}

void test_stream_ready_with_monitor_recv_and_socket_recv ()
{
    run_stream_ready_matrix (monitor_recv_mode, socket_recv_mode);
}

void test_second_monitor_open_preserves_first_monitor ()
{
    void *socket = test_context_socket (ZLINK_SOCKET_PAIR);
    zlink_socket_monitor_open_options_t options = {};
    options.events = ZLINK_SOCKET_MONITOR_EVENT_LISTENING;
    void *first = zlink_socket_monitor_open (socket, &options);
    TEST_ASSERT_NOT_NULL (first);
    void *second = zlink_socket_monitor_open (socket, &options);
    TEST_ASSERT_NULL (second);
    TEST_ASSERT_EQUAL_INT (EBUSY, errno);
    char endpoint[MAX_SOCKET_STRING];
    bind_loopback_ipv4 (socket, endpoint, sizeof (endpoint));
    const int timeout = 1000;
    TEST_ASSERT_SUCCESS_ERRNO (
      zlink_set_option (first, ZLINK_OPT_RCVTIMEO, &timeout, sizeof (timeout)));
    zlink_socket_monitor_event_t event = {};
    TEST_ASSERT_EQUAL_INT (ZLINK_RECV_OK,
                           zlink_socket_monitor_recv (first, &event, ZLINK_RECV_FLAGS_NONE));
    TEST_ASSERT_EQUAL_UINT64 (ZLINK_SOCKET_MONITOR_EVENT_LISTENING, event.event);
    TEST_ASSERT_SUCCESS_ERRNO (zlink_monitor_close (&first));
    second = zlink_socket_monitor_open (socket, &options);
    TEST_ASSERT_NOT_NULL (second);
    TEST_ASSERT_SUCCESS_ERRNO (zlink_monitor_close (&second));
    test_context_socket_close (socket);
}

int main ()
{
    setup_test_environment (120);

    UNITY_BEGIN ();
    RUN_TEST (test_sub_bind_ready_edge_snapshot_is_ready);
    RUN_TEST (test_second_monitor_open_preserves_first_monitor);
    RUN_TEST (test_pair_ready_with_monitor_recv_and_socket_recv);
    RUN_TEST (test_dealer_router_ready_with_monitor_recv_and_socket_recv);
    RUN_TEST (test_inproc_dealer_router_ready_after_bind);
    RUN_TEST (test_inproc_dealer_router_ready_after_pending_connect);
    RUN_TEST (test_inproc_two_dealers_ready_once_each);
#if defined ZLINK_HAVE_WS
    RUN_TEST (test_ws_dealer_router_ready_once_on_application_lane);
#if defined ZLINK_HAVE_WSS
    RUN_TEST (test_wss_dealer_router_ready_once_on_application_lane);
#endif
#endif
    RUN_TEST (test_router_router_ready_with_monitor_recv_and_socket_recv);
    RUN_TEST (test_pubsub_ready_with_monitor_recv_and_socket_recv);
    RUN_TEST (test_pubsub_delivery_ready_snapshot_and_reopen_after_ready);
    RUN_TEST (test_pubsub_delivery_ready_reaches_1000_subscribers);
    RUN_TEST (test_stream_ready_with_monitor_recv_and_socket_recv);
    return UNITY_END ();
}
