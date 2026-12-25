/* SPDX-License-Identifier: MPL-2.0 */

// A message that waits for room in proportion to its size holds back the later
// messages to the same peer, and only for as long as it waits.

#include "../testutil.hpp"
#include "../testutil_unity.hpp"
#include "api/socket/socket_api_internal.hpp"

#include <atomic>
#include <chrono>
#include <thread>

SETUP_TEARDOWN_TESTCONTEXT

namespace
{
// Every socket sets it for both directions, so it is the HWM of the pipe too.
const uint64_t hwm = 8 * 1024;
const size_t small_size = 1024;
const size_t over_hwm_size = 2 * hwm;
const int long_timeout_ms = 3000;
const int short_timeout_ms = 100;

enum link_kind_t
{
    link_pair,
    link_dealer,
    link_router
};
const link_kind_t all_links[] = {link_pair, link_dealer, link_router};

void set_int_option (void *socket_, zlink_option_t option_, int value_)
{
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK,
                           zlink_set_option (socket_, option_, &value_, sizeof (value_)));
}

void *make_socket (zlink_socket_type_t type_)
{
    void *const socket = test_context_socket (type_);
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, zlink_set_option (socket, ZLINK_OPT_SNDHWM, &hwm,
                                                              sizeof (hwm)));
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, zlink_set_option (socket, ZLINK_OPT_RCVHWM, &hwm,
                                                              sizeof (hwm)));
    set_int_option (socket, ZLINK_OPT_SNDTIMEO, long_timeout_ms);
    set_int_option (socket, ZLINK_OPT_RCVTIMEO, long_timeout_ms);
    return socket;
}

zlink_submit_result_t submit (void *socket_, const zlink_routing_id_t *rid_, size_t size_,
                              zlink_send_flags_t flags_)
{
    zlink_msg_t part;
    zlink_msg_init_size (&part, size_);
    memset (zlink_msg_data (&part), 'm', size_);
    const zlink_submit_result_t rc =
      rid_ ? zlink_send_rid (socket_, rid_, &part, 1, flags_, NULL, NULL)
           : zlink_send (socket_, &part, 1, flags_, NULL, NULL);
    zlink_msg_close (&part);
    return rc;
}

// Returns the size of the next message, or 0.
size_t receive (void *socket_)
{
    zlink_msg_t part;
    zlink_msg_init (&part);
    const zlink_routing_id_t *rid = NULL;
    size_t count = 0;
    const zlink_recv_result_t rc =
      zlink_recv (socket_, &rid, &part, 1, &count, ZLINK_RECV_FLAGS_NONE);
    const size_t size = rc == ZLINK_RECV_OK && count == 1 ? zlink_msg_size (&part) : 0;
    zlink_msg_close (&part);
    return size;
}

// Takes one message that is not a request.
void receive_hello (void *router_)
{
    zlink_msg_t part;
    const zlink_routing_id_t *rid = NULL;
    zlink_reply_token_t token = 0;
    size_t count = 0;
    TEST_ASSERT_EQUAL_INT (
      ZLINK_RECV_OK,
      zlink_router_recv (router_, &rid, &token, &part, 1, &count, ZLINK_RECV_FLAGS_NONE));
    zlink_msg_close (&part);
}

// One sender and one receiver over inproc.
struct link_t
{
    explicit link_t (link_kind_t kind_) : target (NULL)
    {
        const zlink_socket_type_t type = kind_ == link_pair     ? ZLINK_SOCKET_PAIR
                                         : kind_ == link_dealer ? ZLINK_SOCKET_DEALER
                                                                : ZLINK_SOCKET_ROUTER;
        sender = make_socket (type);
        char endpoint[64];
        snprintf (endpoint, sizeof (endpoint), "inproc://send-credit-wait-%d",
                  static_cast<int> (kind_));
        TEST_ASSERT_EQUAL_INT (ZLINK_BIND_OK, zlink_bind (sender, endpoint));
        receiver = add_peer (endpoint, "PEER-A",
                             kind_ == link_pair ? ZLINK_SOCKET_PAIR : ZLINK_SOCKET_DEALER);
        if (kind_ == link_router) {
            other_receiver = add_peer (endpoint, "PEER-B", ZLINK_SOCKET_DEALER);
            greet (receiver);
            greet (other_receiver);
            set_rid (&rid, "PEER-A");
            set_rid (&other_rid, "PEER-B");
            target = &rid;
        } else {
            other_receiver = NULL;
            // Leaves nothing of the connection setup in the queue.
            TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_OK, send (1, ZLINK_SEND_FLAGS_NONE));
            TEST_ASSERT_EQUAL_UINT64 (1, receive (receiver));
        }
    }

    ~link_t ()
    {
        test_context_socket_close_zero_linger (sender);
        test_context_socket_close_zero_linger (receiver);
        if (other_receiver)
            test_context_socket_close_zero_linger (other_receiver);
    }

    zlink_submit_result_t send (size_t size_, zlink_send_flags_t flags_)
    {
        return submit (sender, target, size_, flags_);
    }

    void *sender;
    void *receiver;
    void *other_receiver;
    zlink_routing_id_t rid;
    zlink_routing_id_t other_rid;
    const zlink_routing_id_t *target;

  private:
    static void *add_peer (const char *endpoint_, const char *name_, zlink_socket_type_t type_)
    {
        void *const peer = make_socket (type_);
        if (type_ == ZLINK_SOCKET_DEALER)
            TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK,
                                   zlink_set_routing_id (peer, name_, strlen (name_)));
        TEST_ASSERT_EQUAL_INT (ZLINK_CONNECT_OK, zlink_connect (peer, endpoint_));
        return peer;
    }

    void greet (void *dealer_)
    {
        TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_OK, submit (dealer_, NULL, 1, ZLINK_SEND_FLAGS_NONE));
        receive_hello (sender);
    }

    static void set_rid (zlink_routing_id_t *rid_, const char *name_)
    {
        memset (rid_, 0, sizeof (*rid_));
        rid_->size = static_cast<uint8_t> (strlen (name_));
        memcpy (rid_->data, name_, rid_->size);
    }
};

struct fail_waits_guard_t
{
    explicit fail_waits_guard_t (zlink::socket_base_t *socket_) :
        socket (socket_)
    {
    }
    ~fail_waits_guard_t ()
    {
        if (socket)
            socket->test_fail_all_blocking_send_waits (ENOENT);
    }
    void release () { socket = NULL; }
    zlink::socket_base_t *socket;
};

bool wait_for_waiter_count (zlink::socket_base_t *socket_, size_t expected_)
{
    for (int i = 0; i != long_timeout_ms; ++i) {
        if (socket_->test_record_credit_waiter_count () == expected_)
            return true;
        std::this_thread::sleep_for (std::chrono::milliseconds (1));
    }
    return socket_->test_record_credit_waiter_count () == expected_;
}

struct cancel_flag_scope_t
{
    explicit cancel_flag_scope_t (std::atomic<bool> *flag_)
    {
        zlink::socket_base_t::test_set_blocking_send_wait_cancel_flag (flag_);
    }
    ~cancel_flag_scope_t ()
    {
        zlink::socket_base_t::test_set_blocking_send_wait_cancel_flag (NULL);
    }
};

// Sends one message from its own thread. The constructor returns once the wait
// loop tries the message, with its timeout already read. That attempt holds the
// socket turn until it is refused, so a send that starts now comes after it.
struct waiting_send_t
{
    waiting_send_t (link_t &link_, size_t size_, size_t part_count_ = 1) :
        refused (false), done (false), cancel (false),
        result (ZLINK_SUBMIT_INTERNAL_ERROR)
    {
        zlink::socket_base_t *const socket = as_socket_handle (link_.sender).socket;
        const uint64_t attempts = socket->test_admit_send_parts_scoped_count ();
        thread = std::thread ([this, &link_, size_, part_count_] {
            cancel_flag_scope_t cancel_scope (&cancel);
            if (part_count_ == 1) {
                result = link_.send (size_, ZLINK_SEND_FLAGS_NONE);
            } else {
                zlink_msg_t parts[2];
                const size_t first_size = size_ / 3;
                const size_t second_size = size_ - first_size;
                zlink_msg_init_size (&parts[0], first_size);
                zlink_msg_init_size (&parts[1], second_size);
                memset (zlink_msg_data (&parts[0]), 'a', first_size);
                memset (zlink_msg_data (&parts[1]), 'b', second_size);
                result = link_.target
                           ? zlink_send_rid (link_.sender, link_.target, parts, 2,
                                             ZLINK_SEND_FLAGS_NONE, NULL, NULL)
                           : zlink_send (link_.sender, parts, 2,
                                         ZLINK_SEND_FLAGS_NONE, NULL, NULL);
                zlink_msg_close (&parts[0]);
                zlink_msg_close (&parts[1]);
            }
            done.store (true, std::memory_order_release);
        });
        for (int i = 0; i != long_timeout_ms && !refused; ++i) {
            refused = socket->test_admit_send_parts_scoped_count () != attempts;
            if (!refused)
                std::this_thread::sleep_for (std::chrono::milliseconds (1));
        }
    }

    ~waiting_send_t ()
    {
        if (thread.joinable ())
            thread.join ();
    }

    void cancel_and_wake (zlink::socket_base_t *socket_)
    {
        cancel.store (true, std::memory_order_release);
        socket_->test_notify_submit_progress ();
    }

    std::thread thread;
    bool refused;
    std::atomic<bool> done;
    std::atomic<bool> cancel;
    zlink_submit_result_t result;
};

// The queue has room for small messages all the time, but the large one has to
// wait for both of the queued ones.
void run_later_messages_wait (link_kind_t kind_, size_t large_size_)
{
    link_t link (kind_);
    TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_OK, link.send (small_size, ZLINK_SEND_FLAGS_DONTWAIT));
    TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_OK, link.send (small_size, ZLINK_SEND_FLAGS_DONTWAIT));

    waiting_send_t large (link, large_size_);
    const zlink_submit_result_t behind_two = link.send (1, ZLINK_SEND_FLAGS_DONTWAIT);
    const zlink_submit_result_t to_other_peer =
      link.other_receiver
        ? submit (link.sender, &link.other_rid, 1, ZLINK_SEND_FLAGS_DONTWAIT)
        : ZLINK_SUBMIT_OK;
    const size_t first = receive (link.receiver);
    const zlink_submit_result_t behind_one = link.send (1, ZLINK_SEND_FLAGS_DONTWAIT);
    const size_t second = receive (link.receiver);
    large.thread.join ();
    const size_t third = receive (link.receiver);
    const zlink_submit_result_t afterwards = link.send (1, ZLINK_SEND_FLAGS_NONE);
    const size_t fourth = receive (link.receiver);

    TEST_ASSERT_TRUE (large.refused);
    TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_BACKPRESSURED, behind_two);
    TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_OK, to_other_peer);
    TEST_ASSERT_EQUAL_UINT64 (small_size, first);
    TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_BACKPRESSURED, behind_one);
    TEST_ASSERT_EQUAL_UINT64 (small_size, second);
    TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_OK, large.result);
    TEST_ASSERT_EQUAL_UINT64 (large_size_, third);
    TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_OK, afterwards);
    TEST_ASSERT_EQUAL_UINT64 (1, fourth);
}
}

// Larger than the HWM: every earlier message has to be read first.
void test_messages_behind_one_over_the_hwm_wait ()
{
    for (size_t i = 0; i != 3; ++i)
        run_later_messages_wait (all_links[i], over_hwm_size);
}

// A message as large as the HWM waits in the same way.
void test_messages_behind_one_as_large_as_the_hwm_wait ()
{
    for (size_t i = 0; i != 3; ++i)
        run_later_messages_wait (all_links[i], hwm - sizeof (zlink_msg_t));
}

// A refused DONTWAIT or zero-timeout send keeps the peer blocked even when
// a later blocking send gives up on timeout.
void test_failed_wait_after_refused_dontwait_keeps_wait ()
{
    for (size_t i = 0; i != 3; ++i) {
        link_t link (all_links[i]);
        TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_OK, link.send (small_size, ZLINK_SEND_FLAGS_DONTWAIT));
        TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_BACKPRESSURED,
                               link.send (over_hwm_size, ZLINK_SEND_FLAGS_DONTWAIT));
        set_int_option (link.sender, ZLINK_OPT_SNDTIMEO, short_timeout_ms);
        TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_BACKPRESSURED,
                               link.send (over_hwm_size, ZLINK_SEND_FLAGS_NONE));
        TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_BACKPRESSURED,
                               link.send (1, ZLINK_SEND_FLAGS_DONTWAIT));
        TEST_ASSERT_EQUAL_UINT64 (small_size, receive (link.receiver));
        TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_OK, link.send (1, ZLINK_SEND_FLAGS_NONE));
        TEST_ASSERT_EQUAL_UINT64 (1, receive (link.receiver));
    }
    for (size_t i = 0; i != 3; ++i) {
        link_t link (all_links[i]);
        TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_OK, link.send (small_size, ZLINK_SEND_FLAGS_DONTWAIT));
        set_int_option (link.sender, ZLINK_OPT_SNDTIMEO, 0);
        TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_BACKPRESSURED,
                               link.send (over_hwm_size, ZLINK_SEND_FLAGS_NONE));
        set_int_option (link.sender, ZLINK_OPT_SNDTIMEO, short_timeout_ms);
        TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_BACKPRESSURED,
                               link.send (over_hwm_size, ZLINK_SEND_FLAGS_NONE));
        TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_BACKPRESSURED,
                               link.send (1, ZLINK_SEND_FLAGS_DONTWAIT));
        TEST_ASSERT_EQUAL_UINT64 (small_size, receive (link.receiver));
        TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_OK, link.send (1, ZLINK_SEND_FLAGS_NONE));
        TEST_ASSERT_EQUAL_UINT64 (1, receive (link.receiver));
    }
}

// A non-blocking refusal while another send waits preserves its own wait.
void test_dontwait_after_waiting_none_keeps_wait ()
{
    for (int mode = 0; mode != 2; ++mode) {
        for (size_t i = 0; i != 3; ++i) {
            link_t link (all_links[i]);
            zlink::socket_base_t *const socket =
              as_socket_handle (link.sender).socket;
            TEST_ASSERT_EQUAL_INT (
              ZLINK_SUBMIT_OK,
              link.send (small_size, ZLINK_SEND_FLAGS_DONTWAIT));

            set_int_option (link.sender, ZLINK_OPT_SNDTIMEO, -1);
            waiting_send_t waiting (link, over_hwm_size);
            fail_waits_guard_t guard (socket);
            TEST_ASSERT_TRUE (waiting.refused);
            TEST_ASSERT_TRUE (wait_for_waiter_count (socket, 1));
            TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_BACKPRESSURED,
                                   link.send (1, ZLINK_SEND_FLAGS_DONTWAIT));

            if (mode == 0) {
                TEST_ASSERT_EQUAL_INT (
                  ZLINK_SUBMIT_BACKPRESSURED,
                  link.send (over_hwm_size, ZLINK_SEND_FLAGS_DONTWAIT));
            } else {
                set_int_option (link.sender, ZLINK_OPT_SNDTIMEO, 0);
                TEST_ASSERT_EQUAL_INT (
                  ZLINK_SUBMIT_BACKPRESSURED,
                  link.send (over_hwm_size, ZLINK_SEND_FLAGS_NONE));
                set_int_option (link.sender, ZLINK_OPT_SNDTIMEO, long_timeout_ms);
            }

            socket->test_fail_all_blocking_send_waits (ENOENT);
            guard.release ();
            waiting.thread.join ();
            TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_NOT_FOUND, waiting.result);
            TEST_ASSERT_EQUAL_UINT64 (0, socket->test_record_credit_waiter_count ());
            char msg[96];
            snprintf (msg, sizeof (msg), "mode=%d link=%zu", mode, i);
            TEST_ASSERT_EQUAL_INT_MESSAGE (
              ZLINK_SUBMIT_BACKPRESSURED,
              link.send (1, ZLINK_SEND_FLAGS_DONTWAIT), msg);
            TEST_ASSERT_EQUAL_UINT64 (small_size, receive (link.receiver));
            set_int_option (link.sender, ZLINK_OPT_SNDTIMEO, long_timeout_ms);
            TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_OK,
                                   link.send (1, ZLINK_SEND_FLAGS_NONE));
            TEST_ASSERT_EQUAL_UINT64 (1, receive (link.receiver));
        }
    }
}

// When two large blocking sends wait on the same peer, the peer stays blocked
// after the first ends and opens once the second ends too.
void test_two_large_waiting_sends_keep_wait_until_both_end ()
{
    for (size_t i = 0; i != 3; ++i) {
        link_t link (all_links[i]);
        zlink::socket_base_t *const socket = as_socket_handle (link.sender).socket;
        TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_OK, link.send (small_size, ZLINK_SEND_FLAGS_DONTWAIT));

        set_int_option (link.sender, ZLINK_OPT_SNDTIMEO, -1);
        waiting_send_t first (link, over_hwm_size);
        fail_waits_guard_t guard (socket);
        TEST_ASSERT_TRUE (first.refused);
        TEST_ASSERT_TRUE (wait_for_waiter_count (socket, 1));
        TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_BACKPRESSURED,
                               link.send (1, ZLINK_SEND_FLAGS_DONTWAIT));

        waiting_send_t second (link, hwm + hwm / 2);
        TEST_ASSERT_TRUE (second.refused);
        TEST_ASSERT_TRUE (wait_for_waiter_count (socket, 2));
        TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_BACKPRESSURED,
                               link.send (1, ZLINK_SEND_FLAGS_DONTWAIT));

        const uint64_t progress_before_wake = socket->observe_submit_progress ();
        first.cancel_and_wake (socket);
        first.thread.join ();
        TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_BACKPRESSURED, first.result);
        TEST_ASSERT_FALSE (second.done.load (std::memory_order_acquire));
        TEST_ASSERT_EQUAL_UINT64 (1, socket->test_record_credit_waiter_count ());
        TEST_ASSERT_EQUAL_UINT64 (progress_before_wake + 1, socket->observe_submit_progress ());
        TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_BACKPRESSURED,
                               link.send (1, ZLINK_SEND_FLAGS_DONTWAIT));

        socket->test_fail_all_blocking_send_waits (ENOENT);
        guard.release ();
        second.thread.join ();
        TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_NOT_FOUND, second.result);
        TEST_ASSERT_EQUAL_UINT64 (0, socket->test_record_credit_waiter_count ());
        TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_OK,
                               link.send (1, ZLINK_SEND_FLAGS_DONTWAIT));
        TEST_ASSERT_EQUAL_UINT64 (small_size, receive (link.receiver));
        TEST_ASSERT_EQUAL_UINT64 (1, receive (link.receiver));
    }
}

// When a smaller blocking send waits behind a larger one and ends first,
// the larger send's wait remains until it ends as well.
void test_smaller_waiting_send_timeout_keeps_larger_wait ()
{
    for (size_t i = 0; i != 3; ++i) {
        link_t link (all_links[i]);
        zlink::socket_base_t *const socket = as_socket_handle (link.sender).socket;
        TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_OK, link.send (small_size, ZLINK_SEND_FLAGS_DONTWAIT));

        set_int_option (link.sender, ZLINK_OPT_SNDTIMEO, -1);
        waiting_send_t large (link, over_hwm_size);
        fail_waits_guard_t guard (socket);
        TEST_ASSERT_TRUE (large.refused);
        TEST_ASSERT_TRUE (wait_for_waiter_count (socket, 1));
        TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_BACKPRESSURED,
                               link.send (1, ZLINK_SEND_FLAGS_DONTWAIT));

        waiting_send_t small_wait (link, 1);
        TEST_ASSERT_TRUE (small_wait.refused);
        TEST_ASSERT_TRUE (wait_for_waiter_count (socket, 2));
        TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_BACKPRESSURED,
                               link.send (1, ZLINK_SEND_FLAGS_DONTWAIT));

        const uint64_t progress_before_wake = socket->observe_submit_progress ();
        small_wait.cancel_and_wake (socket);
        small_wait.thread.join ();
        TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_BACKPRESSURED, small_wait.result);
        TEST_ASSERT_FALSE (large.done.load (std::memory_order_acquire));
        TEST_ASSERT_EQUAL_UINT64 (1, socket->test_record_credit_waiter_count ());
        TEST_ASSERT_EQUAL_UINT64 (progress_before_wake + 1, socket->observe_submit_progress ());
        TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_BACKPRESSURED,
                               link.send (1, ZLINK_SEND_FLAGS_DONTWAIT));

        socket->test_fail_all_blocking_send_waits (ENOENT);
        guard.release ();
        large.thread.join ();
        TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_NOT_FOUND, large.result);
        TEST_ASSERT_EQUAL_UINT64 (0, socket->test_record_credit_waiter_count ());
        TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_OK,
                               link.send (1, ZLINK_SEND_FLAGS_DONTWAIT));
        TEST_ASSERT_EQUAL_UINT64 (small_size, receive (link.receiver));
        TEST_ASSERT_EQUAL_UINT64 (1, receive (link.receiver));
    }
}

// Multipart sends preserve a wait sized for the complete record.
void test_multipart_wait_keeps_full_record_size ()
{
    link_t link (link_pair);
    zlink::socket_base_t *const socket = as_socket_handle (link.sender).socket;
    const size_t queued_size = 3 * 1024;
    TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_OK,
                           link.send (queued_size, ZLINK_SEND_FLAGS_DONTWAIT));
    TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_OK,
                           link.send (queued_size, ZLINK_SEND_FLAGS_DONTWAIT));

    set_int_option (link.sender, ZLINK_OPT_SNDTIMEO, -1);
    waiting_send_t multipart (link, hwm + hwm / 2, 2);
    fail_waits_guard_t guard (socket);
    TEST_ASSERT_TRUE (multipart.refused);
    TEST_ASSERT_TRUE (wait_for_waiter_count (socket, 1));

    waiting_send_t small_wait (link, 1);
    TEST_ASSERT_TRUE (small_wait.refused);
    TEST_ASSERT_TRUE (wait_for_waiter_count (socket, 2));
    small_wait.cancel_and_wake (socket);
    small_wait.thread.join ();
    TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_BACKPRESSURED, small_wait.result);
    TEST_ASSERT_EQUAL_UINT64 (1, socket->test_record_credit_waiter_count ());

    // Partial room must not lift the wait for the complete record.
    const uint64_t progress_before_partial = socket->observe_submit_progress ();
    TEST_ASSERT_EQUAL_UINT64 (queued_size, receive (link.receiver));
    TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_BACKPRESSURED,
                           link.send (1, ZLINK_SEND_FLAGS_DONTWAIT));
    TEST_ASSERT_EQUAL_UINT64 (progress_before_partial,
                              socket->observe_submit_progress ());

    // Once sufficient room is available, the waiting record completes.
    TEST_ASSERT_EQUAL_UINT64 (queued_size, receive (link.receiver));
    bool multipart_finished = false;
    for (int i = 0; i != long_timeout_ms && !multipart_finished; ++i) {
        multipart_finished = multipart.done.load (std::memory_order_acquire);
        if (!multipart_finished)
            std::this_thread::sleep_for (std::chrono::milliseconds (1));
    }
    if (multipart_finished)
        guard.release ();
    else
        socket->test_fail_all_blocking_send_waits (ENOENT);
    multipart.thread.join ();
    TEST_ASSERT_TRUE (multipart_finished);
    TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_OK, multipart.result);

    zlink_msg_t parts[2];
    zlink_msg_init (&parts[0]);
    zlink_msg_init (&parts[1]);
    const zlink_routing_id_t *rid = NULL;
    size_t count = 0;
    TEST_ASSERT_EQUAL_INT (
      ZLINK_RECV_OK,
      zlink_recv (link.receiver, &rid, parts, 2, &count, ZLINK_RECV_FLAGS_NONE));
    TEST_ASSERT_EQUAL_UINT64 (2, count);
    TEST_ASSERT_EQUAL_UINT64 ((hwm + hwm / 2) / 3, zlink_msg_size (&parts[0]));
    TEST_ASSERT_EQUAL_UINT64 ((hwm + hwm / 2) - (hwm + hwm / 2) / 3,
                              zlink_msg_size (&parts[1]));
    zlink_msg_close (&parts[0]);
    zlink_msg_close (&parts[1]);
}

// A waiting send that ends with a target removal rather than a timeout still
// releases its own wait so smaller messages can proceed.
void test_non_timeout_failure_releases_wait ()
{
    link_t link (link_router);
    TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_OK, link.send (small_size, ZLINK_SEND_FLAGS_DONTWAIT));

    set_int_option (link.sender, ZLINK_OPT_SNDTIMEO, long_timeout_ms);
    waiting_send_t large (link, over_hwm_size);
    TEST_ASSERT_TRUE (large.refused);
    TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_BACKPRESSURED,
                           link.send (1, ZLINK_SEND_FLAGS_DONTWAIT));

    zlink::socket_base_t *const socket = as_socket_handle (link.sender).socket;
    socket->test_fail_blocking_send_waits_for_logical_target (
      &link.rid, ZLINK_SEND_NOT_FOUND);
    large.thread.join ();

    TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_NOT_FOUND, large.result);
    TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_OK,
                           link.send (1, ZLINK_SEND_FLAGS_DONTWAIT));
    TEST_ASSERT_EQUAL_UINT64 (small_size, receive (link.receiver));
    TEST_ASSERT_EQUAL_UINT64 (1, receive (link.receiver));
}

// A refused DONTWAIT message holds the later ones back until its own room is
// there, because its sender is to send it again then.
void test_messages_behind_a_refused_dontwait_message_wait ()
{
    for (size_t i = 0; i != 3; ++i) {
        link_t link (all_links[i]);
        TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_OK, link.send (small_size, ZLINK_SEND_FLAGS_DONTWAIT));
        TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_BACKPRESSURED,
                               link.send (over_hwm_size, ZLINK_SEND_FLAGS_DONTWAIT));
        TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_BACKPRESSURED,
                               link.send (1, ZLINK_SEND_FLAGS_DONTWAIT));
        TEST_ASSERT_EQUAL_UINT64 (small_size, receive (link.receiver));
        TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_OK, link.send (1, ZLINK_SEND_FLAGS_NONE));
        TEST_ASSERT_EQUAL_UINT64 (1, receive (link.receiver));
    }
}

// After a waiting send ends without succeeding, a later message is admitted
// by its own size.
void test_send_after_failed_wait_uses_own_size ()
{
    for (size_t i = 0; i != 3; ++i) {
        link_t link (all_links[i]);
        TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_OK, link.send (small_size, ZLINK_SEND_FLAGS_DONTWAIT));
        set_int_option (link.sender, ZLINK_OPT_SNDTIMEO, short_timeout_ms);
        TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_BACKPRESSURED,
                               link.send (over_hwm_size, ZLINK_SEND_FLAGS_NONE));
        TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_OK, link.send (1, ZLINK_SEND_FLAGS_DONTWAIT));
        TEST_ASSERT_EQUAL_UINT64 (small_size, receive (link.receiver));
        TEST_ASSERT_EQUAL_UINT64 (1, receive (link.receiver));
    }
}

// A send that waits behind an earlier one proceeds once the earlier wait ends
// and room permits.
void test_waiting_send_proceeds_after_earlier_wait_ends ()
{
    for (size_t i = 0; i != 3; ++i) {
        link_t link (all_links[i]);
        TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_OK, link.send (small_size, ZLINK_SEND_FLAGS_DONTWAIT));
        set_int_option (link.sender, ZLINK_OPT_SNDTIMEO, 350);
        waiting_send_t large (link, over_hwm_size);
        set_int_option (link.sender, ZLINK_OPT_SNDTIMEO, long_timeout_ms);
        const zlink_submit_result_t waiting = link.send (1, ZLINK_SEND_FLAGS_NONE);
        large.thread.join ();
        TEST_ASSERT_TRUE (large.refused);
        TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_BACKPRESSURED, large.result);
        TEST_ASSERT_EQUAL_INT_MESSAGE (ZLINK_SUBMIT_OK, waiting,
                                       "the room was there and the send was not woken");
    }
}

// A request and a reply give their wait back in the same way.
void test_request_and_reply_that_timed_out_leave_the_room ()
{
    void *const router = make_socket (ZLINK_SOCKET_ROUTER);
    void *const dealer = make_socket (ZLINK_SOCKET_DEALER);
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, zlink_set_routing_id (dealer, "PEER-A", 6));
    TEST_ASSERT_EQUAL_INT (ZLINK_BIND_OK, zlink_bind (router, "inproc://send-credit-wait-request"));
    TEST_ASSERT_EQUAL_INT (ZLINK_CONNECT_OK,
                           zlink_connect (dealer, "inproc://send-credit-wait-request"));

    TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_OK, submit (dealer, NULL, 1, ZLINK_SEND_FLAGS_NONE));
    receive_hello (router);
    set_int_option (dealer, ZLINK_OPT_SNDTIMEO, short_timeout_ms);
    set_int_option (router, ZLINK_OPT_SNDTIMEO, short_timeout_ms);

    // No other request is open: an open one can refuse a large request before
    // it reaches the queue.
    TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_OK,
                           submit (dealer, NULL, small_size, ZLINK_SEND_FLAGS_DONTWAIT));
    zlink_msg_t part;
    zlink_completion_id_t id = 0;
    zlink_msg_init_size (&part, over_hwm_size);
    const zlink_submit_result_t request =
      zlink_request (dealer, NULL, &part, 1, ZLINK_SEND_FLAGS_NONE, 60000, NULL, &id);
    zlink_msg_close (&part);
    const zlink_submit_result_t after_request =
      submit (dealer, NULL, 1, ZLINK_SEND_FLAGS_DONTWAIT);
    receive_hello (router);
    if (after_request == ZLINK_SUBMIT_OK)
        receive_hello (router);

    zlink_msg_init_size (&part, 1);
    TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_OK, zlink_request (dealer, NULL, &part, 1,
                                                           ZLINK_SEND_FLAGS_NONE, 60000, NULL, &id));
    zlink_msg_close (&part);
    const zlink_routing_id_t *source = NULL;
    zlink_reply_token_t token = 0;
    size_t count = 0;
    TEST_ASSERT_EQUAL_INT (ZLINK_RECV_OK, zlink_router_recv (router, &source, &token, &part, 1,
                                                             &count, ZLINK_RECV_FLAGS_NONE));
    zlink_msg_close (&part);
    const zlink_routing_id_t rid = *source;

    TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_OK,
                           submit (router, &rid, small_size, ZLINK_SEND_FLAGS_DONTWAIT));
    zlink_msg_init_size (&part, over_hwm_size);
    const zlink_submit_result_t reply = zlink_reply (router, &rid, token, &part, 1);
    zlink_msg_close (&part);
    const zlink_submit_result_t after_reply = submit (router, &rid, 1, ZLINK_SEND_FLAGS_DONTWAIT);

    test_context_socket_close_zero_linger (dealer);
    test_context_socket_close_zero_linger (router);
    TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_BACKPRESSURED, request);
    TEST_ASSERT_EQUAL_INT_MESSAGE (ZLINK_SUBMIT_OK, after_request, "after the request");
    TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_BACKPRESSURED, reply);
    TEST_ASSERT_EQUAL_INT_MESSAGE (ZLINK_SUBMIT_OK, after_reply, "after the reply");
}

int main ()
{
    setup_test_environment ();
    UNITY_BEGIN ();
    RUN_TEST (test_messages_behind_one_over_the_hwm_wait);
    RUN_TEST (test_messages_behind_one_as_large_as_the_hwm_wait);
    RUN_TEST (test_messages_behind_a_refused_dontwait_message_wait);
    RUN_TEST (test_send_after_failed_wait_uses_own_size);
    RUN_TEST (test_waiting_send_proceeds_after_earlier_wait_ends);
    RUN_TEST (test_request_and_reply_that_timed_out_leave_the_room);
    RUN_TEST (test_failed_wait_after_refused_dontwait_keeps_wait);
    RUN_TEST (test_dontwait_after_waiting_none_keeps_wait);
    RUN_TEST (test_two_large_waiting_sends_keep_wait_until_both_end);
    RUN_TEST (test_smaller_waiting_send_timeout_keeps_larger_wait);
    RUN_TEST (test_multipart_wait_keeps_full_record_size);
    RUN_TEST (test_non_timeout_failure_releases_wait);
    return UNITY_END ();
}
