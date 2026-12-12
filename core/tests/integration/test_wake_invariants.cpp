/* SPDX-License-Identifier: MPL-2.0 */

#include "testutil.hpp"
#include "testutil_unity.hpp"

#ifdef ZLINK_WAKE_TRACE_PROBE
#include "wake_state_dump.hpp"

#include <cstdlib>
#endif


#include <chrono>
#include <condition_variable>
#include <cstring>
#include <limits>
#include <mutex>
#include <sstream>
#include <string>
#include <thread>
#include <vector>

SETUP_TEARDOWN_TESTCONTEXT

namespace
{
const int wake_timeout_ms = 2000;
const size_t stress_iterations = 200;

enum pattern_t
{
    pair_pair,
    dealer_dealer,
    dealer_router,
    router_router,
    pub_sub
};

const char *pattern_name (pattern_t pattern_)
{
    switch (pattern_) {
        case pair_pair:
            return "PAIR";
        case dealer_dealer:
            return "DEALER";
        case dealer_router:
            return "ROUTER";
        case router_router:
            return "ROUTER_ROUTER";
        case pub_sub:
            return "SUB";
    }
    return "unknown";
}

void configure_socket (void *socket_)
{
    const int linger = 0;
    const int timeout = wake_timeout_ms;
    TEST_ASSERT_EQUAL_INT (
      ZLINK_CONFIG_OK,
      zlink_set_option (socket_, ZLINK_OPT_LINGER, &linger, sizeof (linger)));
    TEST_ASSERT_EQUAL_INT (
      ZLINK_CONFIG_OK,
      zlink_set_option (socket_, ZLINK_OPT_SNDTIMEO, &timeout,
                        sizeof (timeout)));
    TEST_ASSERT_EQUAL_INT (
      ZLINK_CONFIG_OK,
      zlink_set_option (socket_, ZLINK_OPT_RCVTIMEO, &timeout,
                        sizeof (timeout)));
}

zlink_routing_id_t make_routing_id (const char *value_)
{
    zlink_routing_id_t rid;
    memset (&rid, 0, sizeof (rid));
    const size_t size = strlen (value_);
    TEST_ASSERT_TRUE (size <= sizeof (rid.data));
    rid.size = static_cast<uint8_t> (size);
    memcpy (rid.data, value_, size);
    return rid;
}

struct fixture_t
{
    fixture_t (pattern_t pattern_, const char *transport_, size_t serial_) :
        pattern (pattern_),
        transport (transport_),
        receiver (NULL),
        sender (NULL),
        monitor (NULL),
        receiver_rid (make_routing_id ("wake-receiver"))
    {
        int receiver_type = ZLINK_SOCKET_PAIR;
        int sender_type = ZLINK_SOCKET_PAIR;
        switch (pattern) {
            case pair_pair:
                break;
            case dealer_dealer:
                receiver_type = ZLINK_SOCKET_DEALER;
                sender_type = ZLINK_SOCKET_DEALER;
                break;
            case dealer_router:
                receiver_type = ZLINK_SOCKET_ROUTER;
                sender_type = ZLINK_SOCKET_DEALER;
                break;
            case router_router:
                receiver_type = ZLINK_SOCKET_ROUTER;
                sender_type = ZLINK_SOCKET_ROUTER;
                break;
            case pub_sub:
                receiver_type = ZLINK_SOCKET_SUB;
                sender_type = ZLINK_SOCKET_PUB;
                break;
        }

        receiver = test_context_socket (
          static_cast<zlink_socket_type_t> (receiver_type));
        sender = test_context_socket (
          static_cast<zlink_socket_type_t> (sender_type));
        TEST_ASSERT_NOT_NULL (receiver);
        TEST_ASSERT_NOT_NULL (sender);
        configure_socket (receiver);
        configure_socket (sender);

        if (pattern == dealer_router || pattern == router_router) {
            TEST_ASSERT_EQUAL_INT (
              ZLINK_CONFIG_OK,
              zlink_set_routing_id (receiver, receiver_rid.data,
                                    receiver_rid.size));
            TEST_ASSERT_EQUAL_INT (
              ZLINK_CONFIG_OK,
              zlink_set_routing_id (sender, "wake-sender",
                                    strlen ("wake-sender")));
        }
        if (pattern == router_router) {
            TEST_ASSERT_EQUAL_INT (
              ZLINK_CONFIG_OK,
              zlink_set_router_option (
                sender, ZLINK_ROUTER_OPT_CONNECT_ROUTING_ID,
                receiver_rid.data, receiver_rid.size));
        }
        if (pattern == pub_sub) {
            TEST_ASSERT_EQUAL_INT (
              ZLINK_CONFIG_OK, zlink_set_subscription (receiver, "wake"));
        }

        zlink_socket_monitor_open_options_t options;
        memset (&options, 0, sizeof (options));
        options.events = ZLINK_EVENT_CONNECTION_READY
                         | ZLINK_EVENT_BIND_FAILED
                         | ZLINK_EVENT_ACCEPT_FAILED
                         | ZLINK_EVENT_HANDSHAKE_FAILED_NO_DETAIL
                         | ZLINK_EVENT_HANDSHAKE_FAILED_PROTOCOL
                         | ZLINK_EVENT_HANDSHAKE_FAILED_AUTH;
        monitor = zlink_socket_monitor_open (receiver, &options);
        TEST_ASSERT_NOT_NULL (monitor);

        void *const bound = pattern == pub_sub ? sender : receiver;
        void *const connected = pattern == pub_sub ? receiver : sender;
        char resolved[MAX_SOCKET_STRING];
        memset (resolved, 0, sizeof (resolved));
        if (strcmp (transport, "inproc") == 0) {
            snprintf (resolved, sizeof (resolved),
                      "inproc://wake-invariant-%u-%u",
                      static_cast<unsigned> (pattern),
                      static_cast<unsigned> (serial_));
            TEST_ASSERT_EQUAL_INT (ZLINK_BIND_OK,
                                   zlink_bind (bound, resolved));
        } else if (strcmp (transport, "tcp") == 0) {
            test_bind (bound, "tcp://127.0.0.1:*", resolved,
                       sizeof (resolved));
        } else {
            TEST_ASSERT_EQUAL_STRING ("ipc", transport);
            test_bind (bound, "ipc://*", resolved, sizeof (resolved));
        }
        endpoint = resolved;
        TEST_ASSERT_EQUAL_INT (ZLINK_CONNECT_OK,
                               zlink_connect (connected, endpoint.c_str ()));
        TEST_ASSERT_TRUE_MESSAGE (wait_connection_ready (),
                                  "CONNECTION_READY was not observed");
    }

    bool wait_connection_ready ()
    {
        const std::chrono::steady_clock::time_point deadline =
          std::chrono::steady_clock::now ()
          + std::chrono::milliseconds (wake_timeout_ms);
        while (std::chrono::steady_clock::now () < deadline) {
            const int64_t remaining =
              std::chrono::duration_cast<std::chrono::milliseconds> (
                deadline - std::chrono::steady_clock::now ())
                .count ();
            zlink_pollitem_t item = {monitor, 0, ZLINK_POLLIN, 0};
            if (zlink_poll (&item, 1,
                            static_cast<long> (remaining > 0 ? remaining : 1),
                            NULL)
                != 1)
                return false;
            if ((item.revents & ZLINK_POLLIN) == 0)
                return false;

            for (;;) {
                zlink_socket_monitor_event_t event;
                memset (&event, 0, sizeof (event));
                const zlink_recv_result_t result = zlink_socket_monitor_recv (
                  monitor, &event, ZLINK_RECV_FLAGS_DONTWAIT);
                if (result == ZLINK_RECV_NO_DATA)
                    break;
                if (result != ZLINK_RECV_OK)
                    return false;
                if (event.event == ZLINK_EVENT_CONNECTION_READY)
                    return true;
                if (event.event == ZLINK_EVENT_BIND_FAILED
                    || event.event == ZLINK_EVENT_ACCEPT_FAILED
                    || event.event
                         == ZLINK_EVENT_HANDSHAKE_FAILED_NO_DETAIL
                    || event.event
                         == ZLINK_EVENT_HANDSHAKE_FAILED_PROTOCOL
                    || event.event == ZLINK_EVENT_HANDSHAKE_FAILED_AUTH)
                    return false;
            }
        }
        return false;
    }

    void close_monitor ()
    {
        if (monitor) {
            TEST_ASSERT_EQUAL_INT (ZLINK_CLOSE_OK,
                                   zlink_monitor_close (&monitor));
            TEST_ASSERT_NULL (monitor);
        }
    }

    bool send_one (const char *payload_, bool dontwait_)
    {
        zlink_msg_t part;
        if (zlink_msg_init_size (&part, strlen (payload_)) != ZLINK_CONFIG_OK)
            return false;
        memcpy (zlink_msg_data (&part), payload_, strlen (payload_));

        const zlink_send_flags_t flags =
          dontwait_ ? ZLINK_SEND_FLAGS_DONTWAIT : ZLINK_SEND_FLAGS_NONE;
        zlink_submit_result_t result;
        if (pattern == router_router) {
            result = zlink_send_rid (sender, &receiver_rid, &part, 1, flags, NULL, NULL);
        } else if (pattern == pub_sub) {
            result = zlink_publish (sender, "wake", &part, 1, flags);
        } else {
            result = zlink_send (sender, &part, 1, flags, NULL, NULL);
        }
        const int saved_errno = zlink_errno ();
        zlink_msg_close (&part);
        errno = saved_errno;
        return result == ZLINK_SUBMIT_OK;
    }

    bool receive_one ()
    {
        zlink_msg_t part;
        if (zlink_msg_init (&part) != ZLINK_CONFIG_OK)
            return false;
        size_t more = 0;
        zlink_recv_result_t result = ZLINK_RECV_INTERNAL_ERROR;
        if (pattern == dealer_router || pattern == router_router) {
            const zlink_routing_id_t *source = NULL;
            zlink_reply_token_t token = UINT64_MAX;
            result = zlink_router_recv (receiver, &source, &token, &part, 1, &more, ZLINK_RECV_FLAGS_DONTWAIT);
        } else if (pattern == pub_sub) {
            const zlink_routing_id_t *source = NULL;
            char topic[32];
            size_t topic_size = 0;
            result = zlink_subscribe (receiver, &source, topic, sizeof (topic), &topic_size, &part, 1, &more, ZLINK_RECV_FLAGS_DONTWAIT);
        } else {
            const zlink_routing_id_t *source = NULL;
            result = zlink_recv (receiver, &source, &part, 1, &more, ZLINK_RECV_FLAGS_DONTWAIT);
        }
        const bool ok = result == ZLINK_RECV_OK
                        && more == 1;
        zlink_msg_close (&part);
        return ok;
    }

    void prime_subscription ()
    {
        if (pattern != pub_sub)
            return;

        const std::chrono::steady_clock::time_point deadline =
          std::chrono::steady_clock::now ()
          + std::chrono::milliseconds (wake_timeout_ms);
        while (std::chrono::steady_clock::now () < deadline) {
            TEST_ASSERT_TRUE (send_one ("subscription-prime", false));
            zlink_pollitem_t item = {receiver, 0, ZLINK_POLLIN, 0};
            const int result = zlink_poll (&item, 1, 20, NULL);
            if (result == 1 && (item.revents & ZLINK_POLLIN) != 0
                && receive_one ())
                return;
        }
        TEST_FAIL_MESSAGE ("SUB subscription was not propagated");
    }

    void close ()
    {
        close_monitor ();
        sender = test_context_socket_close_zero_linger (sender);
        receiver = test_context_socket_close_zero_linger (receiver);
    }

    pattern_t pattern;
    const char *transport;
    void *receiver;
    void *sender;
    void *monitor;
    zlink_routing_id_t receiver_rid;
    std::string endpoint;
};

struct wait_result_t
{
    wait_result_t () : armed (false), count (-1), error (ZLINK_CONFIG_OK),
                      events (0), elapsed_ms (-1)
    {
    }

    std::mutex mutex;
    std::condition_variable cv;
    bool armed;
    int count;
    zlink_config_result_t error;
    short events;
    int64_t elapsed_ms;
};

void wait_for_registered_poller_event (void *poller_, wait_result_t *out_)
{
    {
        std::lock_guard<std::mutex> lock (out_->mutex);
        out_->armed = true;
        out_->cv.notify_all ();
    }

    const std::chrono::steady_clock::time_point started =
      std::chrono::steady_clock::now ();
    zlink_poller_event_t event;
    memset (&event, 0, sizeof (event));
    out_->count = zlink_poller_wait (poller_, &event, 1,
                                     wake_timeout_ms, &out_->error);
    out_->events = event.events;
    out_->elapsed_ms =
      std::chrono::duration_cast<std::chrono::milliseconds> (
        std::chrono::steady_clock::now () - started)
        .count ();
}

void assert_wait_armed (wait_result_t *result_)
{
    std::unique_lock<std::mutex> lock (result_->mutex);
    TEST_ASSERT_TRUE_MESSAGE (
      result_->cv.wait_for (lock, std::chrono::milliseconds (wake_timeout_ms),
                            [result_] { return result_->armed; }),
      "waiter did not arm");
}

bool wait_until_poller_wait_is_active (void *poller_)
{
    const std::chrono::steady_clock::time_point deadline =
      std::chrono::steady_clock::now ()
      + std::chrono::milliseconds (wake_timeout_ms);
    while (std::chrono::steady_clock::now () < deadline) {
        zlink_config_result_t error = ZLINK_CONFIG_INTERNAL_ERROR;
        const int size = zlink_poller_size (poller_, &error);
        if (size == -1 && error == ZLINK_CONFIG_BUSY)
            return true;
        if (size < 0)
            return false;
        //  Yielding here spins one core per probe while 100 waiter threads
        //  are trying to reach their blocking wait. On a small host that
        //  starves the very thread this probe is waiting for, so give the
        //  scheduler a real gap instead.
        msleep (1);
    }
    return false;
}

void assert_wake_result (const wait_result_t &result_, short event_,
                         const char *label_)
{
    std::ostringstream message;
    message << label_ << ": count=" << result_.count
            << " events=" << result_.events
            << " error=" << static_cast<int> (result_.error)
            << " elapsed_ms=" << result_.elapsed_ms;
    TEST_ASSERT_TRUE_MESSAGE (
      result_.count == 1 && result_.error == ZLINK_CONFIG_OK
        && (result_.events & event_) != 0
        && result_.elapsed_ms >= 0
        && result_.elapsed_ms < wake_timeout_ms,
      message.str ().c_str ());
}

void run_monitor_close_first_message (pattern_t pattern_,
                                      const char *transport_,
                                      bool use_poller_, size_t serial_)
{
    fixture_t fixture (pattern_, transport_, serial_);
    void *poller = NULL;
    if (use_poller_) {
        poller = zlink_poller_new ();
        TEST_ASSERT_NOT_NULL (poller);
        TEST_ASSERT_EQUAL_INT (
          ZLINK_CONFIG_OK,
          zlink_poller_add (poller, fixture.receiver, fixture.receiver,
                            ZLINK_POLLIN));
    }

    // The monitor command owner has observed CONNECTION_READY. Closing it
    // immediately before the first DATA record reproduces the detach/re-arm
    // boundary fixed by 1344022a3e.
    fixture.close_monitor ();
    TEST_ASSERT_TRUE (fixture.send_one ("first-after-monitor-close", false));

    const std::chrono::steady_clock::time_point started =
      std::chrono::steady_clock::now ();
    int count = -1;
    short events = 0;
    zlink_config_result_t error = ZLINK_CONFIG_INTERNAL_ERROR;
    if (poller) {
        zlink_poller_event_t event;
        memset (&event, 0, sizeof (event));
        count = zlink_poller_wait (poller, &event, 1, wake_timeout_ms,
                                   &error);
        events = event.events;
    } else {
        zlink_pollitem_t item = {fixture.receiver, 0, ZLINK_POLLIN, 0};
        count = zlink_poll (&item, 1, wake_timeout_ms, &error);
        events = item.revents;
    }
    const int64_t elapsed =
      std::chrono::duration_cast<std::chrono::milliseconds> (
        std::chrono::steady_clock::now () - started)
        .count ();
    std::ostringstream message;
    message << pattern_name (pattern_) << '/' << transport_
            << " monitor-close first message: count=" << count
            << " events=" << events << " error=" << error
            << " elapsed_ms=" << elapsed;
    TEST_ASSERT_TRUE_MESSAGE (
      count == 1 && error == ZLINK_CONFIG_OK
        && (events & ZLINK_POLLIN) != 0 && elapsed >= 0
        && elapsed < wake_timeout_ms,
      message.str ().c_str ());
    TEST_ASSERT_TRUE (fixture.receive_one ());

    if (poller) {
        TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK,
                               zlink_poller_remove (poller,
                                                    fixture.receiver));
        TEST_ASSERT_EQUAL_INT (ZLINK_CLOSE_OK,
                               zlink_poller_destroy (&poller));
    }
    fixture.close ();
}

void test_monitor_close_first_message_wakes_public_waiters ()
{
    run_monitor_close_first_message (dealer_router, "inproc", false, 1);
    run_monitor_close_first_message (dealer_router, "tcp", true, 2);
    run_monitor_close_first_message (router_router, "inproc", true, 3);
}

void configure_hwm (void *socket_)
{
    const uint64_t hwm = 512;
    TEST_ASSERT_EQUAL_INT (
      ZLINK_CONFIG_OK,
      zlink_set_option (socket_, ZLINK_OPT_SNDHWM, &hwm, sizeof (hwm)));
    TEST_ASSERT_EQUAL_INT (
      ZLINK_CONFIG_OK,
      zlink_set_option (socket_, ZLINK_OPT_RCVHWM, &hwm, sizeof (hwm)));
}

zlink_submit_result_t submit_dontwait_part_copy (
  void *socket_, const void *payload_, size_t payload_size_,
  void *user_context_, zlink_completion_id_t *completion_id_)
{
    zlink_msg_t part;
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK,
                           zlink_msg_init_size (&part, payload_size_));
    if (payload_size_ != 0)
        memcpy (zlink_msg_data (&part), payload_, payload_size_);

    errno = 0;
    const zlink_submit_result_t result =
      zlink_send (socket_, &part, 1, ZLINK_SEND_FLAGS_DONTWAIT, user_context_, completion_id_);
    const int submit_errno = zlink_errno ();
    // The public part object is consumed on every result. The logical record
    // remains in the application buffer passed to this copy helper.
    TEST_ASSERT_EQUAL_UINT64 (0, zlink_msg_size (&part));
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, zlink_msg_close (&part));
    errno = submit_errno;
    return result;
}

bool receive_writable_completion (void *socket_,
                                  zlink_completion_id_t expected_token_,
                                  void *expected_context_, int *error_)
{
    zlink_completion_t completion;
    memset (&completion, 0, sizeof (completion));
    completion.struct_size = sizeof (completion);
    errno = 0;
    const zlink_recv_result_t result = zlink_completion_recv (
      socket_, &completion, ZLINK_RECV_FLAGS_DONTWAIT);
    const int recv_errno = zlink_errno ();
    if (result != ZLINK_RECV_OK) {
        if (error_)
            *error_ = recv_errno != 0 ? recv_errno : EPROTO;
        return false;
    }

    const bool matches = completion.kind == ZLINK_COMPLETION_WRITABLE
                         && completion.completion_id == expected_token_
                         && completion.user_context == expected_context_
                         && completion.peer_rid.size == 0
                         && completion.send_result == ZLINK_SEND_ADMITTED
                         && completion.send_terminal_errno == 0
                         && completion.reply_parts == NULL
                         && completion.reply_part_count == 0;
    zlink_completion_close (&completion);
    if (!matches) {
        if (error_)
            *error_ = EPROTO;
        return false;
    }
    if (error_)
        *error_ = 0;
    return true;
}

bool completion_queue_is_empty (void *socket_, int *error_)
{
    zlink_completion_t completion;
    memset (&completion, 0, sizeof (completion));
    completion.struct_size = sizeof (completion);
    errno = 0;
    const zlink_recv_result_t result = zlink_completion_recv (
      socket_, &completion, ZLINK_RECV_FLAGS_DONTWAIT);
    if (result == ZLINK_RECV_OK) {
        zlink_completion_close (&completion);
        if (error_)
            *error_ = EEXIST;
        return false;
    }
    const bool empty = result == ZLINK_RECV_NO_DATA && zlink_errno () == EAGAIN
                       && completion.kind == 0
                       && completion.completion_id == 0;
    if (error_)
        *error_ = empty ? 0 : (zlink_errno () != 0 ? zlink_errno () : EPROTO);
    return empty;
}

void assert_no_ready_completion (void *socket_)
{
    int completion_error = 0;
    TEST_ASSERT_TRUE_MESSAGE (
      completion_queue_is_empty (socket_, &completion_error),
      "socket published an unexpected extra completion");
    TEST_ASSERT_EQUAL_INT (0, completion_error);
}

void test_dealer_size_credit_wakes_writable_token_below_lwm ()
{
    void *sender = test_context_socket (ZLINK_SOCKET_DEALER);
    void *receiver = test_context_socket (ZLINK_SOCKET_DEALER);
    TEST_ASSERT_NOT_NULL (sender);
    TEST_ASSERT_NOT_NULL (receiver);
    configure_socket (sender);
    configure_socket (receiver);

    const uint64_t hwm = 1048576;
    const uint64_t unlimited = 0;
    TEST_ASSERT_EQUAL_INT (
      ZLINK_CONFIG_OK,
      zlink_set_option (sender, ZLINK_OPT_SNDHWM, &hwm, sizeof (hwm)));
    TEST_ASSERT_EQUAL_INT (
      ZLINK_CONFIG_OK,
      zlink_set_option (receiver, ZLINK_OPT_RCVHWM, &unlimited,
                        sizeof (unlimited)));
    const char *endpoint = "inproc://dealer-size-credit";
    TEST_ASSERT_EQUAL_INT (ZLINK_BIND_OK, zlink_bind (receiver, endpoint));
    TEST_ASSERT_EQUAL_INT (ZLINK_CONNECT_OK, zlink_connect (sender, endpoint));

    std::string payload (65536, 'h');
    int context = 0;
    zlink_completion_id_t token = UINT64_MAX;
    // The reader has no background consumer. Complete the failed submission,
    // including token registration, before allowing one receive.
    for (size_t i = 0; i != 15; ++i) {
        token = UINT64_MAX;
        TEST_ASSERT_EQUAL_INT (
          ZLINK_SUBMIT_OK,
          submit_dontwait_part_copy (sender, payload.data (), payload.size (),
                                     &context, &token));
        TEST_ASSERT_EQUAL_UINT64 (0, token);
    }
    payload[0] = 'r';
    TEST_ASSERT_EQUAL_INT (
      ZLINK_SUBMIT_BACKPRESSURED,
      submit_dontwait_part_copy (sender, payload.data (), payload.size (),
                                 &context, &token));
    TEST_ASSERT_EQUAL_INT (EAGAIN, zlink_errno ());
    TEST_ASSERT_NOT_EQUAL (0, token);
    assert_no_ready_completion (sender);

    void *poller = zlink_poller_new ();
    TEST_ASSERT_NOT_NULL (poller);
    const short interests = ZLINK_POLLOUT | ZLINK_POLLCOMPLETION;
    TEST_ASSERT_EQUAL_INT (
      ZLINK_CONFIG_OK, zlink_poller_add (poller, sender, &context, interests));
    zlink_poller_event_t event = {};
    zlink_config_result_t poll_error = ZLINK_CONFIG_INTERNAL_ERROR;
    TEST_ASSERT_EQUAL_INT (0, zlink_poller_wait (poller, &event, 1, 0,
                                              &poll_error));

    std::string received (payload.size (), '\0');
    // A DONTWAIT receive may return before the receiver processes the pending
    // inproc attach command (macOS run 48923064098 runner 4). Wait within the
    // socket's RCVTIMEO (configure_socket) for the first queued record.
    TEST_ASSERT_EQUAL_INT (payload.size (),
                           zlink_recv (receiver, &received[0], received.size (),
                                       ZLINK_RECV_FLAGS_NONE));
    TEST_ASSERT_EQUAL_INT ('h', received[0]);

    const int ready = zlink_poller_wait (poller, &event, 1, 0, &poll_error);
    int completion_error = 0;
    const bool completed = receive_writable_completion (
      sender, token, &context, &completion_error);
    assert_no_ready_completion (sender);
    zlink_completion_id_t resubmit_token = UINT64_MAX;
    zlink_submit_result_t resubmit = ZLINK_SUBMIT_INTERNAL_ERROR;
    if (completed) {
        resubmit = submit_dontwait_part_copy (sender, payload.data (),
                                            payload.size (), &context,
                                            &resubmit_token);
        assert_no_ready_completion (sender);
    }

    TEST_ASSERT_EQUAL_INT (ZLINK_CLOSE_OK, zlink_poller_destroy (&poller));
    // Opening a monitor installs an async mailbox owner. Read the effective
    // HWM after the synchronous poll and completion observations.
    zlink_socket_monitor_open_options_t options = {};
    options.events = ZLINK_EVENT_CONNECTION_READY;
    void *monitor = zlink_socket_monitor_open (sender, &options);
    TEST_ASSERT_NOT_NULL (monitor);
    zlink_monitor_status_t status = {};
    status.struct_size = sizeof (status);
    status.abi_version = ZLINK_MONITOR_STATUS_ABI_VERSION;
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK,
                           zlink_monitor_status (monitor, &status));
    TEST_ASSERT_EQUAL_UINT64 (hwm, status.auto_hwm_applied_sndhwm_bytes);
    TEST_ASSERT_EQUAL_INT (ZLINK_CLOSE_OK, zlink_monitor_close (&monitor));
    test_context_socket_close_zero_linger (sender);
    test_context_socket_close_zero_linger (receiver);

    TEST_ASSERT_EQUAL_INT_MESSAGE (1, ready,
                                   "one dequeue must restore readiness");
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, poll_error);
    TEST_ASSERT_EQUAL_PTR (&context, event.user_data);
    TEST_ASSERT_EQUAL_INT (interests, event.events & interests);
    TEST_ASSERT_TRUE (completed);
    TEST_ASSERT_EQUAL_INT (0, completion_error);
    TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_OK, resubmit);
    TEST_ASSERT_EQUAL_UINT64 (0, resubmit_token);
}

void run_hwm_pollout_recovery (bool keep_monitor_owner_, size_t serial_)
{
    fixture_t fixture (dealer_router, "inproc", serial_);

    // Runtime HWM changes are applied to the established pipe before fill.
    configure_hwm (fixture.sender);
    configure_hwm (fixture.receiver);
    if (!keep_monitor_owner_)
        fixture.close_monitor ();

    std::string logical_payload (64, 'h');
    int send_context = 0x79;
    size_t accepted = 0;
    zlink_submit_result_t send_result = ZLINK_SUBMIT_INTERNAL_ERROR;
    zlink_completion_id_t completion_id = UINT64_MAX;
    for (; accepted != 4096; ++accepted) {
        const uint64_t sequence = accepted;
        memcpy (&logical_payload[0], &sequence, sizeof (sequence));
        completion_id = UINT64_MAX;
        send_result = submit_dontwait_part_copy (
          fixture.sender, logical_payload.data (), logical_payload.size (),
          &send_context, &completion_id);
        if (send_result != ZLINK_SUBMIT_OK)
            break;
        TEST_ASSERT_EQUAL_UINT64 (0, completion_id);
    }
    TEST_ASSERT_TRUE_MESSAGE (accepted != 0 && accepted != 4096,
                              "DONTWAIT send did not reach HWM");
    const int backpressure_errno = zlink_errno ();
    TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_BACKPRESSURED, send_result);
    TEST_ASSERT_EQUAL_INT (EAGAIN, zlink_errno ());
    TEST_ASSERT_EQUAL_INT (EAGAIN, backpressure_errno);
    TEST_ASSERT_NOT_EQUAL (0, completion_id);
    const zlink_completion_id_t writable_token = completion_id;
    assert_no_ready_completion (fixture.sender);

    zlink_pollitem_t not_writable = {fixture.sender, 0, ZLINK_POLLOUT, 0};
    TEST_ASSERT_EQUAL_INT (0, zlink_poll (&not_writable, 1, 0, NULL));
    TEST_ASSERT_EQUAL_INT (0, not_writable.revents);

    void *poller = zlink_poller_new ();
    TEST_ASSERT_NOT_NULL (poller);
    TEST_ASSERT_EQUAL_INT (
      ZLINK_CONFIG_OK,
      zlink_poller_add (poller, fixture.sender, fixture.sender,
                        ZLINK_POLLOUT));
    wait_result_t wake;
    std::thread waiter (wait_for_registered_poller_event, poller, &wake);
    assert_wait_armed (&wake);
    TEST_ASSERT_TRUE_MESSAGE (wait_until_poller_wait_is_active (poller),
                              "POLLOUT poller did not enter wait");

    for (size_t i = 0; i != accepted; ++i) {
        zlink_msg_t *parts = NULL;
        size_t part_count = 0;
        const zlink_routing_id_t *source = NULL;
        zlink_reply_token_t token = UINT64_MAX;
        TEST_ASSERT_EQUAL_INT (
          ZLINK_RECV_OK,
          zlink_router_recv (fixture.receiver, &source, &token, &parts,
                             &part_count, 0));
        TEST_ASSERT_EQUAL_UINT64 (1, part_count);
        TEST_ASSERT_EQUAL_UINT64 (logical_payload.size (),
                                  zlink_msg_size (&parts[0]));
        uint64_t sequence = UINT64_MAX;
        memcpy (&sequence, zlink_msg_data (&parts[0]), sizeof (sequence));
        TEST_ASSERT_EQUAL_UINT64 (i, sequence);
        zlink_multipart_close (parts, part_count);
    }
    waiter.join ();

    const char *const label = keep_monitor_owner_
                                ? "HWM recovery with monitor owner"
                                : "HWM recovery without monitor owner";
    assert_wake_result (wake, ZLINK_POLLOUT, label);

    // The registration remains level-ready after the wake event is consumed.
    zlink_poller_event_t level_event;
    memset (&level_event, 0, sizeof (level_event));
    zlink_config_result_t level_error = ZLINK_CONFIG_INTERNAL_ERROR;
    TEST_ASSERT_EQUAL_INT (
      1, zlink_poller_wait (poller, &level_event, 1, 0, &level_error));
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, level_error);
    TEST_ASSERT_EQUAL_PTR (fixture.sender, level_event.socket);
    TEST_ASSERT_TRUE ((level_event.events & ZLINK_POLLOUT) != 0);

    int writable_completion_error = 0;
    TEST_ASSERT_TRUE_MESSAGE (
      receive_writable_completion (fixture.sender, writable_token,
                                   &send_context,
                                   &writable_completion_error),
      "HWM recovery did not publish the matching WRITABLE completion");
    TEST_ASSERT_EQUAL_INT (0, writable_completion_error);
    assert_no_ready_completion (fixture.sender);

    // Recreate a public message from the unchanged application buffer and
    // retry the exact logical record rejected at HWM.
    completion_id = UINT64_MAX;
    send_result = submit_dontwait_part_copy (
      fixture.sender, logical_payload.data (), logical_payload.size (),
      &send_context, &completion_id);
    TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_OK, send_result);
    TEST_ASSERT_EQUAL_UINT64 (0, completion_id);
    assert_no_ready_completion (fixture.sender);

    zlink_msg_t *retry_parts = NULL;
    size_t retry_part_count = 0;
    const zlink_routing_id_t *retry_source = NULL;
    zlink_reply_token_t retry_token = UINT64_MAX;
    TEST_ASSERT_EQUAL_INT (
      ZLINK_RECV_OK,
      zlink_router_recv (fixture.receiver, &retry_source, &retry_token,
                         &retry_parts, &retry_part_count, 0));
    TEST_ASSERT_EQUAL_UINT64 (1, retry_part_count);
    TEST_ASSERT_EQUAL_UINT64 (logical_payload.size (),
                              zlink_msg_size (&retry_parts[0]));
    TEST_ASSERT_EQUAL_MEMORY (logical_payload.data (),
                              zlink_msg_data (&retry_parts[0]),
                              logical_payload.size ());
    zlink_multipart_close (retry_parts, retry_part_count);

    // No second copy may appear from Core after the caller's one retry.
    zlink_pollitem_t no_extra = {fixture.receiver, 0, ZLINK_POLLIN, 0};
    TEST_ASSERT_EQUAL_INT (0, zlink_poll (&no_extra, 1, 20, NULL));
    TEST_ASSERT_EQUAL_INT (0, no_extra.revents);

    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK,
                           zlink_poller_remove (poller, fixture.sender));
    TEST_ASSERT_EQUAL_INT (ZLINK_CLOSE_OK, zlink_poller_destroy (&poller));
    fixture.close ();
}

void test_hwm_eagain_drain_wakes_pollout_with_and_without_async_owner ()
{
    run_hwm_pollout_recovery (false, 4);
    run_hwm_pollout_recovery (true, 5);
}

const size_t multi_dealer_count = 100;
const size_t large_payload_size = 64 * 1024;
const uint64_t large_hwm_bytes = 1024 * 1024;
const size_t lwm_drain_records = 8;
const int multi_dealer_fill_timeout_ms = 30000;
const int multi_dealer_wait_safety_timeout_ms = 60000;
const int multi_dealer_arm_timeout_ms = 10000;
//  How long every client must stay without credit before the fill is
//  called saturated. Long enough for the slowest io thread to finish
//  pushing whatever room is left in the transport and the peer queue.
const int multi_dealer_settle_quiet_ms = 1000;
//  The reader end is deliberately shallow. Everything the server buffers
//  ahead of the drain is a reservoir that the drain serves from memory,
//  which decouples the drain from the credit it is supposed to cause: the
//  reader finishes in milliseconds while the senders still wait for the
//  same bytes to cross the transport. Keeping the inbound queue at a couple
//  of records makes the drain pull over the wire, so the wake follows the
//  drain that caused it on every platform.
const uint64_t server_recv_hwm_bytes = 2 * large_payload_size;

void configure_shallow_receive (void *socket_)
{
    TEST_ASSERT_EQUAL_INT (
      ZLINK_CONFIG_OK,
      zlink_set_option (socket_, ZLINK_OPT_RCVHWM, &server_recv_hwm_bytes,
                        sizeof (server_recv_hwm_bytes)));
}

void configure_large_hwm (void *socket_)
{
    const int socket_buffer = 4096;
    const int tcp_nodelay = 1;
    TEST_ASSERT_EQUAL_INT (
      ZLINK_CONFIG_OK,
      zlink_set_option (socket_, ZLINK_OPT_SNDHWM, &large_hwm_bytes,
                        sizeof (large_hwm_bytes)));
    TEST_ASSERT_EQUAL_INT (
      ZLINK_CONFIG_OK,
      zlink_set_option (socket_, ZLINK_OPT_RCVHWM, &large_hwm_bytes,
                        sizeof (large_hwm_bytes)));
    TEST_ASSERT_EQUAL_INT (
      ZLINK_CONFIG_OK,
      zlink_set_option (socket_, ZLINK_OPT_SNDBUF, &socket_buffer,
                        sizeof (socket_buffer)));
    TEST_ASSERT_EQUAL_INT (
      ZLINK_CONFIG_OK,
      zlink_set_option (socket_, ZLINK_OPT_RCVBUF, &socket_buffer,
                        sizeof (socket_buffer)));
    TEST_ASSERT_EQUAL_INT (
      ZLINK_CONFIG_OK,
      zlink_set_option (socket_, ZLINK_OPT_TCP_NODELAY, &tcp_nodelay,
                        sizeof (tcp_nodelay)));
}

struct multi_pollout_wait_state_t
{
    multi_pollout_wait_state_t () :
        armed_count (0),
        recovered_count (0),
        poll_error (ZLINK_CONFIG_OK),
        errno_value (0),
        max_wait_ms (0)
    {
    }

    std::mutex mutex;
    std::condition_variable cv;
    size_t armed_count;
    size_t recovered_count;
    zlink_config_result_t poll_error;
    int errno_value;
    int64_t max_wait_ms;
    std::chrono::steady_clock::time_point latest_recovered_at;
};

#ifdef ZLINK_WAKE_TRACE_PROBE
bool wake_env_enabled (const char *name_)
{
    const char *value = std::getenv (name_);
    return value && std::strcmp (value, "1") == 0;
}

struct wake_probe_scope_t
{
    const bool enabled = wake_env_enabled ("ZLINK_WAKE_DUMP");
    // Use the same receive adapter as the measured drain when observing it.
    const wake_probe::recv_fn_t observe =
      enabled && wake_env_enabled ("ZLINK_WAKE_OBSERVE")
        ? static_cast<wake_probe::recv_fn_t> (&zlink_recv)
        : nullptr;
    const bool force = observe && wake_env_enabled ("ZLINK_WAKE_FORCE_DUMP");

    wake_probe_scope_t ()
    {
        if (enabled)
            zlink_probe_wake_set_active (1);
    }

    ~wake_probe_scope_t ()
    {
        if (enabled)
            zlink_probe_wake_set_active (0);
    }
};

uint64_t wake_now_ns ()
{
    const int saved_errno = errno;
    const uint64_t ns = std::chrono::duration_cast<std::chrono::nanoseconds> (
                          std::chrono::steady_clock::now ().time_since_epoch ())
                          .count ();
    errno = saved_errno;
    return ns;
}
#endif

void wait_for_dealer_pollout (void *poller_, void *client_,
                              multi_pollout_wait_state_t *state_)
{
    const std::chrono::steady_clock::time_point started =
      std::chrono::steady_clock::now ();
    {
        std::lock_guard<std::mutex> lock (state_->mutex);
        ++state_->armed_count;
        state_->cv.notify_all ();
    }

    zlink_poller_event_t event;
    memset (&event, 0, sizeof (event));
    zlink_config_result_t poll_error = ZLINK_CONFIG_OK;
#ifdef ZLINK_WAKE_TRACE_PROBE
    zlink_probe_wake_pollout (client_, poller_, multi_dealer_wait_safety_timeout_ms,
                             0, ZLINK_CONFIG_OK, NULL);
#endif
    const int poll_rc =
      zlink_poller_wait (poller_, &event, 1,
                         multi_dealer_wait_safety_timeout_ms, &poll_error);
    const std::chrono::steady_clock::time_point completed =
      std::chrono::steady_clock::now ();
#ifdef ZLINK_WAKE_TRACE_PROBE
    zlink_probe_wake_pollout (client_, poller_, 0, poll_rc, poll_error, &event);
#endif
    const int64_t elapsed_ms =
      std::chrono::duration_cast<std::chrono::milliseconds> (
        completed - started)
        .count ();

    {
        std::lock_guard<std::mutex> lock (state_->mutex);
        if (elapsed_ms > state_->max_wait_ms)
            state_->max_wait_ms = elapsed_ms;
        if (poll_rc == 1 && event.socket == client_
            && (event.events & ZLINK_POLLOUT) != 0) {
            ++state_->recovered_count;
            if (state_->recovered_count == 1
                || completed > state_->latest_recovered_at)
                state_->latest_recovered_at = completed;
        } else if (state_->errno_value == 0) {
            state_->poll_error = poll_error;
            state_->errno_value =
              poll_rc == 0 ? ETIMEDOUT
                           : (poll_rc < 0 && zlink_errno () != 0
                                ? zlink_errno ()
                                : EIO);
        }
    }
}

void test_multi_dealer_dealer_tcp_large_hwm_drain_wakes_all_pollout ()
{
#ifdef ZLINK_WAKE_TRACE_PROBE
    wake_probe_scope_t probe;
    wake_probe::receive_t last_recv;
    wake_probe::receive_t current_recv;
    bool dumped = false;
#endif
    void *server = test_context_socket (ZLINK_SOCKET_DEALER);
    TEST_ASSERT_NOT_NULL (server);
    configure_socket (server);
    configure_large_hwm (server);
    configure_shallow_receive (server);

    char endpoint[MAX_SOCKET_STRING];
    test_bind (server, "tcp://127.0.0.1:*", endpoint, sizeof (endpoint));

    std::vector<void *> clients (multi_dealer_count, NULL);
    for (size_t i = 0; i < multi_dealer_count; ++i) {
        clients[i] = test_context_socket (ZLINK_SOCKET_DEALER);
        TEST_ASSERT_NOT_NULL (clients[i]);
        configure_socket (clients[i]);
        configure_large_hwm (clients[i]);
        const int no_wait_token_deadline = -1;
        TEST_ASSERT_EQUAL_INT (
          ZLINK_CONFIG_OK,
          zlink_set_option (clients[i], ZLINK_OPT_SNDTIMEO,
                            &no_wait_token_deadline,
                            sizeof (no_wait_token_deadline)));

        char routing_id[32];
        snprintf (routing_id, sizeof (routing_id), "large-dealer-%03u",
                  static_cast<unsigned> (i));
        TEST_ASSERT_EQUAL_INT (
          ZLINK_CONFIG_OK,
          zlink_set_routing_id (clients[i], routing_id, strlen (routing_id)));
        TEST_ASSERT_EQUAL_INT (ZLINK_CONNECT_OK,
                               zlink_connect (clients[i], endpoint));
    }

    std::vector<unsigned char> payload (large_payload_size, 'p');
    for (size_t i = 0; i < multi_dealer_count; ++i) {
        const uint32_t client_index = static_cast<uint32_t> (i);
        memcpy (&payload[0], &client_index, sizeof (client_index));
        TEST_ASSERT_EQUAL_INT (
          static_cast<int> (payload.size ()),
          zlink_send (clients[i], &payload[0], payload.size (), 0));
    }

    std::vector<unsigned char> primed (multi_dealer_count, 0);
    for (size_t i = 0; i < multi_dealer_count; ++i) {
        TEST_ASSERT_EQUAL_INT (
          static_cast<int> (payload.size ()),
          zlink_recv (server, &payload[0], payload.size (), 0));
        uint32_t client_index = 0;
        memcpy (&client_index, &payload[0], sizeof (client_index));
        TEST_ASSERT_TRUE (client_index < multi_dealer_count);
        TEST_ASSERT_EQUAL_UINT8 (0, primed[client_index]);
        primed[client_index] = 1;
    }

    // Match the benchmark's per-size refresh and apply byte limits to every
    // already-established pipe before filling it.
    configure_large_hwm (server);
    configure_shallow_receive (server);
    for (size_t i = 0; i < multi_dealer_count; ++i)
        configure_large_hwm (clients[i]);

    const size_t max_records_per_client = 64;
    std::vector<size_t> accepted (multi_dealer_count, 0);
    std::vector<unsigned char> backpressured (multi_dealer_count, 0);
    std::vector<size_t> backpressure_attempts (multi_dealer_count, 0);
    std::vector<zlink_completion_id_t> writable_tokens (multi_dealer_count, 0);
    std::vector<int> send_contexts (multi_dealer_count, 0);
    std::vector<std::vector<unsigned char> > logical_payloads (
      multi_dealer_count,
      std::vector<unsigned char> (large_payload_size, 'p'));
    std::vector<zlink_pollitem_t> fill_items (multi_dealer_count);
    for (size_t i = 0; i < multi_dealer_count; ++i) {
        send_contexts[i] = static_cast<int> (i);
        fill_items[i].socket = clients[i];
        fill_items[i].fd = 0;
        fill_items[i].events = ZLINK_POLLOUT;
        fill_items[i].revents = 0;
    }

    bool saturated = false;
    int fill_error = 0;
    size_t backpressured_clients = 0;
    const std::chrono::steady_clock::time_point fill_deadline =
      std::chrono::steady_clock::now ()
      + std::chrono::milliseconds (multi_dealer_fill_timeout_ms);
    while (std::chrono::steady_clock::now () < fill_deadline) {
        for (size_t i = 0; i < multi_dealer_count; ++i) {
            // One rejected logical send owns one writable wait token. Do not
            // probe this client again until that token has become WRITABLE.
            if (backpressured[i])
                continue;
            const uint32_t client_index = static_cast<uint32_t> (i);
            while (accepted[i] < max_records_per_client) {
                const uint32_t sequence =
                  static_cast<uint32_t> (accepted[i]);
                memcpy (&logical_payloads[i][0], &client_index,
                        sizeof (client_index));
                memcpy (&logical_payloads[i][sizeof (client_index)],
                        &sequence, sizeof (sequence));
                zlink_completion_id_t completion_id = UINT64_MAX;
                const zlink_submit_result_t send_result =
                  submit_dontwait_part_copy (
                    clients[i], &logical_payloads[i][0],
                    logical_payloads[i].size (), &send_contexts[i],
                    &completion_id);
                const int send_errno = zlink_errno ();
                if (send_result == ZLINK_SUBMIT_OK) {
                    if (completion_id != 0) {
                        fill_error = EPROTO;
                        break;
                    }
                    ++accepted[i];
                    continue;
                }
                if (send_result == ZLINK_SUBMIT_BACKPRESSURED
                    && send_errno == EAGAIN && completion_id != 0) {
                    backpressured[i] = 1;
                    ++backpressure_attempts[i];
                    writable_tokens[i] = completion_id;
                    ++backpressured_clients;
                    break;
                }
                fill_error = send_errno != 0 ? send_errno : EIO;
                break;
            }
            if (fill_error != 0)
                break;
            if (accepted[i] == max_records_per_client) {
                fill_error = EOVERFLOW;
                break;
            }
        }
        if (fill_error != 0)
            break;
        if (backpressured_clients == multi_dealer_count) {
            // A first EAGAIN only proves that this sender's own queue is at
            // its byte limit. The transport below it may still have room, and
            // draining into that room returns credit without any reader
            // credit, which publishes the wait token as WRITABLE before the
            // drain under test even starts. Only a client that stays
            // backpressured owns the token this test waits on, so consume any
            // early WRITABLE and keep filling that client until the whole
            // chain - queue, transport and peer queue - is saturated.
            //
            // Sampling every completion queue once cannot decide that: the io
            // threads are still moving bytes downstream, so a client probed a
            // millisecond too early looks quiet and regains credit right
            // afterwards. Wait on the event instead. A POLLOUT poll over every
            // client returns as soon as one of them regains credit, and only
            // returns 0 when nobody did for the whole quiet window - which is
            // what "the chain has stopped moving" means.
            for (size_t i = 0; i < fill_items.size (); ++i)
                fill_items[i].revents = 0;
            zlink_config_result_t settle_error = ZLINK_CONFIG_OK;
            const int settle_rc = zlink_poll (
              &fill_items[0], static_cast<int> (fill_items.size ()),
              multi_dealer_settle_quiet_ms, &settle_error);
            if (settle_rc < 0) {
                fill_error = settle_error == ZLINK_CONFIG_OK
                               ? zlink_errno ()
                               : settle_error;
                break;
            }
            if (settle_rc == 0) {
                saturated = true;
                break;
            }
            size_t recredited = 0;
            for (size_t i = 0; i < multi_dealer_count; ++i) {
                if ((fill_items[i].revents & ZLINK_POLLOUT) == 0)
                    continue;
                zlink_completion_t early;
                memset (&early, 0, sizeof (early));
                early.struct_size = sizeof (early);
                if (zlink_completion_recv (clients[i], &early,
                                           ZLINK_RECV_FLAGS_DONTWAIT)
                    != ZLINK_RECV_OK)
                    continue;
                const bool is_writable_token =
                  early.kind == ZLINK_COMPLETION_WRITABLE
                  && early.completion_id == writable_tokens[i];
                zlink_completion_close (&early);
                if (!is_writable_token) {
                    fill_error = EPROTO;
                    break;
                }
                backpressured[i] = 0;
                writable_tokens[i] = 0;
                --backpressure_attempts[i];
                --backpressured_clients;
                ++recredited;
            }
            if (fill_error != 0)
                break;
            //  POLLOUT was reported but the matching completion has not been
            //  published yet. Do not spin on it.
            if (recredited == 0)
                msleep (1);
            continue;
        }

        for (size_t i = 0; i < fill_items.size (); ++i)
            fill_items[i].revents = 0;
        zlink_config_result_t poll_error = ZLINK_CONFIG_OK;
        const int poll_rc =
          zlink_poll (&fill_items[0], static_cast<int> (fill_items.size ()),
                      50, &poll_error);
        if (poll_rc == 0) {
            saturated = true;
            break;
        }
        if (poll_rc < 0) {
            fill_error = poll_error == ZLINK_CONFIG_OK ? zlink_errno ()
                                                       : poll_error;
            break;
        }
    }

    size_t accepted_total = 0;
    size_t min_accepted = max_records_per_client;
    size_t max_accepted = 0;
    bool all_backpressured = true;
    bool one_wait_token_per_client = true;
    for (size_t i = 0; i < accepted.size (); ++i) {
        accepted_total += accepted[i];
        if (accepted[i] < min_accepted)
            min_accepted = accepted[i];
        if (accepted[i] > max_accepted)
            max_accepted = accepted[i];
        all_backpressured = all_backpressured && backpressured[i] != 0;
        one_wait_token_per_client =
          one_wait_token_per_client && backpressure_attempts[i] == 1
          && writable_tokens[i] != 0;
    }
    const bool fill_ready =
      saturated && fill_error == 0 && all_backpressured
      && one_wait_token_per_client
      && min_accepted >= lwm_drain_records;

    if (fill_ready) {
        size_t extra_completion_clients = 0;
        size_t first_extra_client = multi_dealer_count;
        for (size_t i = 0; i < multi_dealer_count; ++i) {
            int probe_error = 0;
            if (!completion_queue_is_empty (clients[i], &probe_error)) {
                if (first_extra_client == multi_dealer_count)
                    first_extra_client = i;
                ++extra_completion_clients;
            }
        }
        std::ostringstream extra_details;
        extra_details << "socket published an unexpected extra completion: "
                      << "clients=" << extra_completion_clients
                      << " first=" << first_extra_client
                      << " accepted_min=" << min_accepted
                      << " accepted_max=" << max_accepted;
        TEST_ASSERT_TRUE_MESSAGE (extra_completion_clients == 0,
                                  extra_details.str ().c_str ());
    }

    multi_pollout_wait_state_t wait_state;
    bool waiter_armed = false;
    bool waiters_blocked = false;
    std::vector<void *> pollers (multi_dealer_count, NULL);
    std::vector<std::thread> waiters;
    size_t drained_total = 0;
    size_t lwm_ready_clients = 0;
    int drain_error = 0;
    std::vector<size_t> drained (multi_dealer_count, 0);
    std::chrono::steady_clock::time_point drain_completed_at;
    const std::chrono::steady_clock::time_point drain_started =
      std::chrono::steady_clock::now ();

    if (fill_ready) {
        for (size_t i = 0; i < multi_dealer_count; ++i) {
            pollers[i] = zlink_poller_new ();
            TEST_ASSERT_NOT_NULL (pollers[i]);
            TEST_ASSERT_EQUAL_INT (
              ZLINK_CONFIG_OK,
              zlink_poller_add (pollers[i], clients[i], clients[i],
                                ZLINK_POLLOUT));
        }

        waiters.reserve (multi_dealer_count);
        for (size_t i = 0; i < multi_dealer_count; ++i)
            waiters.push_back (std::thread (wait_for_dealer_pollout,
                                            pollers[i], clients[i],
                                            &wait_state));
        {
            std::unique_lock<std::mutex> lock (wait_state.mutex);
            waiter_armed = wait_state.cv.wait_for (
              lock, std::chrono::milliseconds (multi_dealer_arm_timeout_ms),
              [&wait_state] {
                  return wait_state.armed_count == multi_dealer_count;
              });
        }
        // BUSY proves that every persistent registration is inside its sole
        // blocking wait before any reader credit is issued.
        waiters_blocked = waiter_armed;
        for (size_t i = 0; waiters_blocked && i < multi_dealer_count; ++i)
            waiters_blocked = wait_until_poller_wait_is_active (pollers[i]);

        while (lwm_ready_clients < multi_dealer_count) {
#ifdef ZLINK_WAKE_TRACE_PROBE
            if (probe.enabled) {
                current_recv = wake_probe::receive_t ();
                current_recv.enter_ns = wake_now_ns ();
            }
#endif
            const int recv_rc =
              zlink_recv (server, &payload[0], payload.size (), 0);
#ifdef ZLINK_WAKE_TRACE_PROBE
            if (probe.enabled) {
                current_recv.return_ns = wake_now_ns ();
                current_recv.rc = recv_rc;
            }
#endif
            if (recv_rc != static_cast<int> (payload.size ())) {
                drain_error = recv_rc == -1 && zlink_errno () != 0
                                ? zlink_errno ()
                                : EPROTO;
                break;
            }

            uint32_t client_index = 0;
            memcpy (&client_index, &payload[0], sizeof (client_index));
            if (client_index >= multi_dealer_count) {
                drain_error = EPROTO;
                break;
            }
            uint32_t sequence = UINT32_MAX;
            memcpy (&sequence, &payload[sizeof (client_index)],
                    sizeof (sequence));
            if (sequence != drained[client_index]) {
                drain_error = EPROTO;
                break;
            }
            ++drained[client_index];
#ifdef ZLINK_WAKE_TRACE_PROBE
            if (probe.enabled) {
                current_recv.client = client_index;
                current_recv.sequence = sequence;
                last_recv = current_recv;
            }
#endif
            if (drained[client_index] == lwm_drain_records)
                ++lwm_ready_clients;
            ++drained_total;
        }
        drain_completed_at = std::chrono::steady_clock::now ();
    }

    const int64_t drain_elapsed_ms =
      std::chrono::duration_cast<std::chrono::milliseconds> (
        std::chrono::steady_clock::now () - drain_started)
        .count ();

#ifdef ZLINK_WAKE_TRACE_PROBE
    if (probe.enabled && drain_error == EAGAIN) {
        current_recv.error = drain_error;
        const wake_probe::dump_request_t request = {
          "drain_eagain", server, clients.data (), accepted.data (), drained.data (),
          writable_tokens.data (), clients.size (), false,
          last_recv, current_recv, probe.observe, payload.data (), payload.size (),
          wake_timeout_ms};
        zlink_probe_wake_dump (&request);
        dumped = true;
    }
#endif

    for (size_t i = 0; i < waiters.size (); ++i)
        waiters[i].join ();

    int64_t recovery_after_drain_ms = -1;
    if (wait_state.recovered_count == multi_dealer_count) {
        recovery_after_drain_ms =
          wait_state.latest_recovered_at > drain_completed_at
            ? std::chrono::duration_cast<std::chrono::milliseconds> (
                wait_state.latest_recovered_at - drain_completed_at)
                .count ()
            : 0;
    }

    bool drained_to_lwm = lwm_ready_clients == multi_dealer_count;
    for (size_t i = 0; i < multi_dealer_count; ++i)
        drained_to_lwm =
          drained_to_lwm && drained[i] >= lwm_drain_records;

    size_t level_ready_clients = 0;
    int level_error = 0;
    size_t writable_completion_clients = 0;
    int writable_completion_error = 0;
    size_t retried_clients = 0;
    int retry_error = 0;
    const bool all_waiters_recovered =
      wait_state.recovered_count == multi_dealer_count
      && wait_state.poll_error == ZLINK_CONFIG_OK
      && wait_state.errno_value == 0;
    if (fill_ready && drained_to_lwm && drain_error == 0
        && all_waiters_recovered) {
        // Consuming the wake does not consume writable state: every persistent
        // registration must immediately report level-triggered POLLOUT again.
        for (size_t i = 0; i < multi_dealer_count; ++i) {
            zlink_poller_event_t event;
            memset (&event, 0, sizeof (event));
            zlink_config_result_t poll_error = ZLINK_CONFIG_INTERNAL_ERROR;
            const int poll_rc =
              zlink_poller_wait (pollers[i], &event, 1, 0, &poll_error);
            if (poll_rc != 1 || poll_error != ZLINK_CONFIG_OK
                || event.socket != clients[i]
                || (event.events & ZLINK_POLLOUT) == 0) {
                level_error = poll_error != ZLINK_CONFIG_OK
                                ? poll_error
                                : (poll_rc == 0 ? EAGAIN : EIO);
                break;
            }
            ++level_ready_clients;
        }

        if (level_ready_clients == multi_dealer_count) {
            // POLLOUT and WRITABLE describe the same credit transition. Each
            // completion must carry the one token/context captured on EAGAIN.
            for (size_t i = 0; i < multi_dealer_count; ++i) {
                if (!receive_writable_completion (
                      clients[i], writable_tokens[i], &send_contexts[i],
                      &writable_completion_error))
                    break;
                int extra_completion_error = 0;
                if (!completion_queue_is_empty (clients[i],
                                                &extra_completion_error)) {
                    writable_completion_error =
                      extra_completion_error != 0 ? extra_completion_error
                                                  : EPROTO;
                    break;
                }
                ++writable_completion_clients;
            }
        }

        if (writable_completion_clients == multi_dealer_count) {
            // Each per-client application buffer still contains the logical
            // record that received EAGAIN. Rebuild a fresh public message and
            // submit that exact sequence once after POLLOUT and WRITABLE.
            for (size_t i = 0; i < multi_dealer_count; ++i) {
                uint32_t retained_client = UINT32_MAX;
                uint32_t retained_sequence = UINT32_MAX;
                memcpy (&retained_client, &logical_payloads[i][0],
                        sizeof (retained_client));
                memcpy (&retained_sequence,
                        &logical_payloads[i][sizeof (retained_client)],
                        sizeof (retained_sequence));
                if (retained_client != i
                    || retained_sequence != accepted[i]) {
                    retry_error = EPROTO;
                    break;
                }

                zlink_completion_id_t completion_id = UINT64_MAX;
                const zlink_submit_result_t send_result =
                  submit_dontwait_part_copy (
                    clients[i], &logical_payloads[i][0],
                    logical_payloads[i].size (), &send_contexts[i],
                    &completion_id);
                const int send_errno = zlink_errno ();
                if (send_result != ZLINK_SUBMIT_OK || completion_id != 0) {
                    retry_error = send_result == ZLINK_SUBMIT_BACKPRESSURED
                                      && send_errno == EAGAIN
                                    ? EAGAIN
                                    : (send_errno != 0 ? send_errno : EPROTO);
                    break;
                }
                ++retried_clients;
                int extra_completion_error = 0;
                if (!completion_queue_is_empty (clients[i],
                                                &extra_completion_error)) {
                    retry_error = extra_completion_error != 0
                                    ? extra_completion_error
                                    : EPROTO;
                    break;
                }
            }
        }
    }

    int delivery_error = drain_error;
    const size_t expected_delivery_total = accepted_total + retried_clients;
    if (delivery_error == 0 && retried_clients == multi_dealer_count) {
        while (drained_total < expected_delivery_total) {
#ifdef ZLINK_WAKE_TRACE_PROBE
            if (probe.enabled) {
                current_recv = wake_probe::receive_t ();
                current_recv.enter_ns = wake_now_ns ();
            }
#endif
            const int recv_rc =
              zlink_recv (server, &payload[0], payload.size (), 0);
#ifdef ZLINK_WAKE_TRACE_PROBE
            if (probe.enabled) {
                current_recv.return_ns = wake_now_ns ();
                current_recv.rc = recv_rc;
            }
#endif
            if (recv_rc != static_cast<int> (payload.size ())) {
                delivery_error = recv_rc == -1 && zlink_errno () != 0
                                   ? zlink_errno ()
                                   : EPROTO;
                break;
            }

            uint32_t client_index = UINT32_MAX;
            uint32_t sequence = UINT32_MAX;
            memcpy (&client_index, &payload[0], sizeof (client_index));
            memcpy (&sequence, &payload[sizeof (client_index)],
                    sizeof (sequence));
#ifdef ZLINK_WAKE_TRACE_PROBE
            if (probe.enabled) {
                current_recv.client = client_index;
                current_recv.sequence = sequence;
            }
#endif
            if (client_index >= multi_dealer_count
                || sequence != drained[client_index]) {
                delivery_error = EPROTO;
                break;
            }
            ++drained[client_index];
            ++drained_total;
#ifdef ZLINK_WAKE_TRACE_PROBE
            if (probe.enabled)
                last_recv = current_recv;
#endif
        }
#ifdef ZLINK_WAKE_TRACE_PROBE
        if (probe.enabled && delivery_error != 0) {
            current_recv.error = delivery_error;
            const wake_probe::dump_request_t request = {
              "delivery_error", server, clients.data (), accepted.data (), drained.data (),
              writable_tokens.data (), clients.size (), true,
              last_recv, current_recv, probe.observe, payload.data (), payload.size (),
              wake_timeout_ms};
            zlink_probe_wake_dump (&request);
            dumped = true;
        }
#endif
    }

    bool delivered_all = delivery_error == 0
                         && retried_clients == multi_dealer_count
                         && drained_total == expected_delivery_total;
    for (size_t i = 0; i < multi_dealer_count; ++i)
        delivered_all = delivered_all && drained[i] == accepted[i] + 1;

    bool no_extra_delivery = false;
    int extra_poll_error = 0;
    if (delivered_all) {
        zlink_pollitem_t extra = {server, 0, ZLINK_POLLIN, 0};
        zlink_config_result_t poll_error = ZLINK_CONFIG_INTERNAL_ERROR;
        const int poll_rc = zlink_poll (&extra, 1, 20, &poll_error);
        no_extra_delivery = poll_rc == 0 && poll_error == ZLINK_CONFIG_OK
                            && extra.revents == 0;
        if (!no_extra_delivery)
            extra_poll_error = poll_error != ZLINK_CONFIG_OK
                                 ? poll_error
                                 : (poll_rc < 0 ? zlink_errno () : EPROTO);
    }

#ifdef ZLINK_WAKE_TRACE_PROBE
    if (probe.force && !dumped) {
        wake_probe::receive_t forced;
        forced.enter_ns = forced.return_ns = wake_now_ns ();
        const wake_probe::dump_request_t request = {
          "forced", server, clients.data (), accepted.data (), drained.data (),
          writable_tokens.data (), clients.size (), retried_clients == multi_dealer_count,
          last_recv, forced, nullptr, payload.data (), payload.size (),
          wake_timeout_ms};
        zlink_probe_wake_dump (&request);
    }
#endif

    bool pollers_closed = true;
    for (size_t i = 0; i < pollers.size (); ++i) {
        if (!pollers[i])
            continue;
        const zlink_config_result_t remove_rc =
          zlink_poller_remove (pollers[i], clients[i]);
        const zlink_close_result_t destroy_rc =
          zlink_poller_destroy (&pollers[i]);
        pollers_closed = pollers_closed && remove_rc == ZLINK_CONFIG_OK
                         && destroy_rc == ZLINK_CLOSE_OK;
    }

    for (size_t i = 0; i < multi_dealer_count; ++i)
        test_context_socket_close_zero_linger (clients[i]);
    test_context_socket_close_zero_linger (server);

    std::ostringstream details;
    details << "saturated=" << saturated << " fill_errno=" << fill_error
            << " all_backpressured=" << all_backpressured
            << " backpressured_clients=" << backpressured_clients
            << " one_wait_token_per_client=" << one_wait_token_per_client
            << " accepted_total=" << accepted_total
            << " accepted_min=" << min_accepted
            << " accepted_max=" << max_accepted
            << " waiter_armed=" << waiter_armed
            << " waiters_blocked=" << waiters_blocked
            << " drained=" << drained_total
            << " lwm_ready_clients=" << lwm_ready_clients
            << " drain_errno=" << drain_error
            << " drain_elapsed_ms=" << drain_elapsed_ms
            << " recovered=" << wait_state.recovered_count
            << " poll_error=" << wait_state.poll_error
            << " poll_errno=" << wait_state.errno_value
            << " max_wait_ms=" << wait_state.max_wait_ms
            << " recovery_after_drain_ms=" << recovery_after_drain_ms
            << " level_ready_clients=" << level_ready_clients
            << " level_errno=" << level_error
            << " writable_completions=" << writable_completion_clients
            << " writable_completion_errno=" << writable_completion_error
            << " retried_clients=" << retried_clients
            << " retry_errno=" << retry_error
            << " delivered_total=" << drained_total
            << " expected_delivery_total=" << expected_delivery_total
            << " delivery_errno=" << delivery_error
            << " no_extra_delivery=" << no_extra_delivery
            << " extra_poll_errno=" << extra_poll_error
            << " pollers_closed=" << pollers_closed;
    TEST_ASSERT_TRUE_MESSAGE (fill_ready, details.str ().c_str ());
    TEST_ASSERT_TRUE_MESSAGE (waiter_armed && waiters_blocked,
                              details.str ().c_str ());
    TEST_ASSERT_TRUE_MESSAGE (drained_to_lwm && drain_error == 0,
                              details.str ().c_str ());
    TEST_ASSERT_TRUE_MESSAGE (
      level_ready_clients == multi_dealer_count && level_error == 0,
      details.str ().c_str ());
    TEST_ASSERT_TRUE_MESSAGE (
      writable_completion_clients == multi_dealer_count
        && writable_completion_error == 0,
      details.str ().c_str ());
    TEST_ASSERT_TRUE_MESSAGE (
      retried_clients == multi_dealer_count && retry_error == 0,
      details.str ().c_str ());
    TEST_ASSERT_TRUE_MESSAGE (delivered_all && no_extra_delivery,
                              details.str ().c_str ());
    TEST_ASSERT_TRUE_MESSAGE (pollers_closed, details.str ().c_str ());
    TEST_ASSERT_TRUE_MESSAGE (
      wait_state.recovered_count == multi_dealer_count
        && wait_state.poll_error == ZLINK_CONFIG_OK
        && wait_state.errno_value == 0 && wait_state.max_wait_ms >= 0
        && recovery_after_drain_ms >= 0
        && recovery_after_drain_ms < wake_timeout_ms,
      details.str ().c_str ());
}

struct stress_state_t
{
    stress_state_t () : armed_iteration (no_iteration),
                       completed_iteration (no_iteration), failed (false),
                       failure_iteration (no_iteration), wait_count (0),
                       wait_error (ZLINK_CONFIG_OK), wait_events (0),
                       elapsed_ms (-1), max_elapsed_ms (0)
    {
    }

    static const size_t no_iteration = std::numeric_limits<size_t>::max ();
    std::mutex mutex;
    std::condition_variable cv;
    size_t armed_iteration;
    size_t completed_iteration;
    bool failed;
    size_t failure_iteration;
    int wait_count;
    zlink_config_result_t wait_error;
    short wait_events;
    int64_t elapsed_ms;
    int64_t max_elapsed_ms;
};

void run_stress_waiter (fixture_t *fixture_, void *poller_,
                        stress_state_t *state_)
{
    for (size_t iteration = 0; iteration != stress_iterations; ++iteration) {
        {
            std::lock_guard<std::mutex> lock (state_->mutex);
            state_->armed_iteration = iteration;
            state_->cv.notify_all ();
        }

        zlink_poller_event_t event;
        memset (&event, 0, sizeof (event));
        zlink_config_result_t error = ZLINK_CONFIG_INTERNAL_ERROR;
        const std::chrono::steady_clock::time_point started =
          std::chrono::steady_clock::now ();
        const int count = zlink_poller_wait (
          poller_, &event, 1, wake_timeout_ms, &error);
        const int64_t elapsed =
          std::chrono::duration_cast<std::chrono::milliseconds> (
            std::chrono::steady_clock::now () - started)
            .count ();
        const bool received = count == 1 && error == ZLINK_CONFIG_OK
                              && (event.events & ZLINK_POLLIN) != 0
                              && fixture_->receive_one ();

        std::lock_guard<std::mutex> lock (state_->mutex);
        if (!received || elapsed >= wake_timeout_ms) {
            state_->failed = true;
            state_->failure_iteration = iteration;
            state_->wait_count = count;
            state_->wait_error = error;
            state_->wait_events = event.events;
            state_->elapsed_ms = elapsed;
            state_->cv.notify_all ();
            return;
        }
        if (elapsed > state_->max_elapsed_ms)
            state_->max_elapsed_ms = elapsed;
        state_->completed_iteration = iteration;
        state_->cv.notify_all ();
    }
}

void run_level_wake_stress (pattern_t pattern_, const char *transport_,
                            size_t serial_)
{
    fixture_t fixture (pattern_, transport_, serial_);
    fixture.prime_subscription ();
    fixture.close_monitor ();

    zlink_pollitem_t empty = {fixture.receiver, 0, ZLINK_POLLIN, 0};
    TEST_ASSERT_EQUAL_INT (0, zlink_poll (&empty, 1, 0, NULL));
    TEST_ASSERT_EQUAL_INT (0, empty.revents);

    void *poller = zlink_poller_new ();
    TEST_ASSERT_NOT_NULL (poller);
    TEST_ASSERT_EQUAL_INT (
      ZLINK_CONFIG_OK,
      zlink_poller_add (poller, fixture.receiver, fixture.receiver,
                        ZLINK_POLLIN));

    stress_state_t state;
    std::thread waiter (run_stress_waiter, &fixture, poller, &state);
    bool main_failed = false;
    size_t main_failure_iteration = stress_state_t::no_iteration;
    int main_failure_errno = 0;
    for (size_t iteration = 0; iteration != stress_iterations; ++iteration) {
        {
            std::unique_lock<std::mutex> lock (state.mutex);
            if (!state.cv.wait_for (
                  lock, std::chrono::milliseconds (wake_timeout_ms),
                  [&] {
                      return state.failed
                             || state.armed_iteration == iteration;
                  })
                || state.failed) {
                main_failed = true;
                main_failure_iteration = iteration;
                break;
            }
        }
        if (!wait_until_poller_wait_is_active (poller)) {
            main_failed = true;
            main_failure_iteration = iteration;
            break;
        }

        if (!fixture.send_one ("level-transition", false)) {
            main_failed = true;
            main_failure_iteration = iteration;
            main_failure_errno = zlink_errno ();
            break;
        }

        std::unique_lock<std::mutex> lock (state.mutex);
        if (!state.cv.wait_for (
              lock, std::chrono::milliseconds (wake_timeout_ms + 250),
              [&] {
                  return state.failed
                         || state.completed_iteration == iteration;
              })
            || state.failed) {
            main_failed = true;
            main_failure_iteration = iteration;
            break;
        }
    }
    waiter.join ();

    std::ostringstream message;
    message << pattern_name (pattern_) << '/' << transport_
            << " false->true wake failed at iteration="
            << (state.failed ? state.failure_iteration
                             : main_failure_iteration)
            << " elapsed_ms=" << state.elapsed_ms
            << " count=" << state.wait_count
            << " events=" << state.wait_events
            << " wait_error=" << state.wait_error
            << " send_errno=" << main_failure_errno;
    TEST_ASSERT_FALSE_MESSAGE (main_failed || state.failed,
                               message.str ().c_str ());

    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK,
                           zlink_poller_remove (poller, fixture.receiver));
    TEST_ASSERT_EQUAL_INT (ZLINK_CLOSE_OK, zlink_poller_destroy (&poller));
    fixture.close ();
}

void test_level_triggered_wake_stress_across_socket_transport_matrix ()
{
    const pattern_t patterns[] = {pair_pair, dealer_dealer, dealer_router,
                                  pub_sub};
    const char *const transports[] = {"inproc", "tcp", "ipc"};
    size_t serial = 100;
    for (size_t pattern_index = 0;
         pattern_index != sizeof (patterns) / sizeof (patterns[0]);
         ++pattern_index) {
        for (size_t transport_index = 0;
             transport_index != sizeof (transports) / sizeof (transports[0]);
             ++transport_index) {
#if !defined(ZLINK_HAVE_IPC)
            if (strcmp (transports[transport_index], "ipc") == 0)
                continue;
#endif
            run_level_wake_stress (patterns[pattern_index],
                                   transports[transport_index], serial++);
        }
    }
}
}

int main ()
{
    setup_test_environment (180);
    UNITY_BEGIN ();
    RUN_TEST (test_monitor_close_first_message_wakes_public_waiters);
    RUN_TEST (test_dealer_size_credit_wakes_writable_token_below_lwm);
    RUN_TEST (
      test_hwm_eagain_drain_wakes_pollout_with_and_without_async_owner);
    RUN_TEST (
      test_multi_dealer_dealer_tcp_large_hwm_drain_wakes_all_pollout);
    RUN_TEST (
      test_level_triggered_wake_stress_across_socket_transport_matrix);
    return UNITY_END ();
}
