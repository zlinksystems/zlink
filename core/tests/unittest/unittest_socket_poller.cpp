/* SPDX-License-Identifier: MPL-2.0 */

#include "sockets/common/routed_submit_target.hpp"
#include "../testutil.hpp"
#include "../testutil_unity.hpp"

#include "core/socket_poller.hpp"
#include "core/mailbox.hpp"
#include "utils/ip.hpp"

#include <unity.h>

#include <chrono>

#if defined ZLINK_HAVE_EVENTFD
#include <poll.h>
#include <stdio.h>
#endif

#if defined ZLINK_HAVE_WINDOWS && defined ZLINK_BUILD_TESTS
#include <condition_variable>
#include <mutex>
#include <thread>
#endif

void setUp ()
{
}

void tearDown ()
{
}

namespace
{
#if defined ZLINK_HAVE_EVENTFD
const size_t idle_socket_count = 100;
zlink::fd_t idle_fds[idle_socket_count];
unsigned idle_reads[idle_socket_count];

void count_primary_read (zlink::fd_t fd_)
{
    zlink::fd_t *const end = idle_fds + idle_socket_count;
    const zlink::fd_t *const fd = std::find (idle_fds, end, fd_);
    if (fd != end)
        ++idle_reads[fd - idle_fds];
}

void test_idle_socket_wait_only_reads_readable_primary ()
{
    void *ctx = zlink_ctx_new ();
    TEST_ASSERT_NOT_NULL (ctx);
    void *poller = zlink_poller_new ();
    TEST_ASSERT_NOT_NULL (poller);
    void *sockets[idle_socket_count];
    for (size_t i = 0; i < idle_socket_count; ++i) {
        sockets[i] = zlink_socket (ctx, ZLINK_SOCKET_DEALER);
        TEST_ASSERT_NOT_NULL (sockets[i]);
        size_t size = sizeof (idle_fds[i]);
        TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, zlink_get_option (
          sockets[i], ZLINK_OPT_FD, &idle_fds[i], &size));
        TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, zlink_poller_add (
          poller, sockets[i], NULL, ZLINK_POLLIN));
    }

    zlink_poller_event_t event;
    TEST_ASSERT_EQUAL_INT (0, zlink_poller_wait (poller, &event, 1, 0, NULL));
    unsigned nonempty_waits = 0;
    zlink::signaler_t::test_set_eventfd_read_hook (&count_primary_read);
    for (int i = 0; i < 20; ++i) {
        if (zlink_poller_wait (poller, &event, 1, 0, NULL) != 0)
            ++nonempty_waits;
    }
    zlink::signaler_t::test_set_eventfd_read_hook (NULL);
    unsigned total_reads = 0;
    for (size_t i = 0; i < idle_socket_count; ++i)
        total_reads += idle_reads[i];

    TEST_ASSERT_EQUAL_INT (ZLINK_CLOSE_OK, zlink_poller_destroy (&poller));
    for (size_t i = 0; i < idle_socket_count; ++i)
        TEST_ASSERT_EQUAL_INT (ZLINK_CLOSE_OK, zlink_close (sockets[i]));
    TEST_ASSERT_EQUAL_INT (ZLINK_CLOSE_OK, zlink_ctx_term (ctx));
    TEST_ASSERT_EQUAL_UINT (0, nonempty_waits);
    TEST_ASSERT_EQUAL_UINT (0, total_reads);
}
#endif

void test_single_fd_registration_reports_input ()
{
    zlink::signaler_t signaler;
    TEST_ASSERT_TRUE (signaler.valid ());

    zlink::socket_poller_t poller;
    int user_data = 7;
    TEST_ASSERT_SUCCESS_ERRNO (
      poller.add_fd (signaler.get_fd (), &user_data, ZLINK_POLLIN));

    signaler.send ();

    zlink::socket_poller_t::event_t event;
    TEST_ASSERT_EQUAL_INT (1, poller.wait (&event, 1, 1000));
    TEST_ASSERT_EQUAL_UINT64 (static_cast<uint64_t> (signaler.get_fd ()),
                              static_cast<uint64_t> (event.fd));
    TEST_ASSERT_EQUAL_PTR (&user_data, event.user_data);
    TEST_ASSERT_EQUAL_INT (ZLINK_POLLIN, event.events);

    signaler.recv ();
    TEST_ASSERT_SUCCESS_ERRNO (poller.remove_fd (signaler.get_fd ()));
}

bool recv_expected_notifications (zlink::signaler_t &signaler_,
                                  int expected_,
                                  int timeout_ms_,
                                  int *received_out_,
                                  int *last_errno_out_)
{
    const std::chrono::steady_clock::time_point deadline =
      std::chrono::steady_clock::now ()
      + std::chrono::milliseconds (timeout_ms_);
    int received = 0;
    int last_errno = 0;
    while (received < expected_) {
        const std::chrono::steady_clock::time_point now =
          std::chrono::steady_clock::now ();
        if (now >= deadline) {
            last_errno = EAGAIN;
            break;
        }
        int remaining_ms = static_cast<int> (
          std::chrono::duration_cast<std::chrono::milliseconds> (deadline - now)
            .count ());
        if (remaining_ms == 0)
            remaining_ms = 1;
        if (signaler_.wait (remaining_ms) != 0) {
            last_errno = errno;
            break;
        }
        if (signaler_.recv_failable () != 0) {
            last_errno = errno;
            break;
        }
        ++received;
    }
    if (received_out_)
        *received_out_ = received;
    if (last_errno_out_)
        *last_errno_out_ = last_errno;
    return received == expected_;
}

void test_signaler_drains_queued_notifications ()
{
    zlink::signaler_t signaler (false);
    TEST_ASSERT_TRUE (signaler.valid ());

    for (int i = 0; i < 4; ++i)
        signaler.send ();

    int drained = 0;
    int last_errno = 0;
    TEST_ASSERT_TRUE (
      recv_expected_notifications (signaler, 4, 1000, &drained, &last_errno));
    TEST_ASSERT_EQUAL_INT (4, drained);
    TEST_ASSERT_EQUAL_INT (-1, signaler.recv_failable ());
    TEST_ASSERT_EQUAL_INT (EAGAIN, errno);
    TEST_ASSERT_EQUAL_INT (-1, signaler.wait (0));
    TEST_ASSERT_EQUAL_INT (EAGAIN, errno);

    signaler.send ();
    drained = 0;
    last_errno = 0;
    TEST_ASSERT_TRUE (
      recv_expected_notifications (signaler, 1, 1000, &drained, &last_errno));
    TEST_ASSERT_EQUAL_INT (1, drained);
    TEST_ASSERT_EQUAL_INT (-1, signaler.recv_failable ());
    TEST_ASSERT_EQUAL_INT (EAGAIN, errno);
    TEST_ASSERT_EQUAL_INT (-1, signaler.wait (0));
    TEST_ASSERT_EQUAL_INT (EAGAIN, errno);
}

void test_many_fd_registrations_survive_remove_and_rebuild ()
{
    const size_t registration_count = ZLINK_POLLITEMS_DFLT + 1;
    zlink::signaler_t signalers[registration_count];
    int user_data[registration_count];

    zlink::socket_poller_t poller;
    poller.reserve (registration_count);
    for (size_t i = 0; i < registration_count; ++i) {
        TEST_ASSERT_TRUE (signalers[i].valid ());
        user_data[i] = static_cast<int> (i);
        TEST_ASSERT_SUCCESS_ERRNO (
          poller.add_fd (signalers[i].get_fd (), &user_data[i], ZLINK_POLLIN));
    }

    const size_t removed = registration_count / 2;
    TEST_ASSERT_SUCCESS_ERRNO (
      poller.remove_fd (signalers[removed].get_fd ()));

    const size_t ready = registration_count - 1;
    signalers[ready].send ();

    zlink::socket_poller_t::event_t event;
    TEST_ASSERT_EQUAL_INT (1, poller.wait (&event, 1, 1000));
    TEST_ASSERT_EQUAL_UINT64 (static_cast<uint64_t> (signalers[ready].get_fd ()),
                              static_cast<uint64_t> (event.fd));
    TEST_ASSERT_EQUAL_PTR (&user_data[ready], event.user_data);
    TEST_ASSERT_EQUAL_INT (ZLINK_POLLIN, event.events);
    signalers[ready].recv ();

    for (size_t i = 0; i < registration_count; ++i) {
        if (i != removed)
            TEST_ASSERT_SUCCESS_ERRNO (
              poller.remove_fd (signalers[i].get_fd ()));
    }
}

#if defined ZLINK_HAVE_EVENTFD
zlink::fd_t watched_primary_fd = zlink::retired_fd;
unsigned watched_primary_reads = 0;

void count_watched_primary_read (zlink::fd_t fd_)
{
    if (fd_ == watched_primary_fd)
        ++watched_primary_reads;
}

bool fd_is_readable (zlink::fd_t fd_)
{
    struct pollfd pfd;
    pfd.fd = fd_;
    pfd.events = POLLIN;
    pfd.revents = 0;
    return poll (&pfd, 1, 0) == 1 && (pfd.revents & POLLIN) != 0;
}

void drain_primary_via_events (void *socket_)
{
    int events = 0;
    size_t size = sizeof (events);
    TEST_ASSERT_EQUAL_INT (
      ZLINK_CONFIG_OK,
      zlink_get_option (socket_, ZLINK_OPT_EVENTS, &events, &size));
}

void test_coalescing_signaler_drains_multi_send_without_writeback ()
{
    zlink::signaler_t signaler (true);
    TEST_ASSERT_TRUE (signaler.valid ());
    for (int i = 0; i < 16; ++i)
        signaler.send ();
    TEST_ASSERT_SUCCESS_ERRNO (signaler.wait (0));
    TEST_ASSERT_SUCCESS_ERRNO (signaler.recv_failable ());
    TEST_ASSERT_EQUAL_INT (-1, signaler.wait (0));
    TEST_ASSERT_EQUAL_INT (EAGAIN, errno);
    TEST_ASSERT_EQUAL_INT (-1, signaler.recv_failable ());
    TEST_ASSERT_EQUAL_INT (EAGAIN, errno);
}

zlink::signaler_t *reentrant_send_signaler = NULL;
bool reentrant_send_fired = false;

void inject_concurrent_send_before_eventfd_read (zlink::fd_t fd_)
{
    if (reentrant_send_signaler && !reentrant_send_fired
        && fd_ == reentrant_send_signaler->get_fd ()) {
        reentrant_send_fired = true;
        reentrant_send_signaler->send ();
    }
}

void test_coalescing_signaler_concurrent_send_during_recv_preserves_wakeup ()
{
    zlink::signaler_t signaler (true);
    TEST_ASSERT_TRUE (signaler.valid ());

    // 1. Signal 1 is pending (_signaled=true, eventfd=1).
    signaler.send ();

    // 2-3. Inject sender 2 right between _signaled.exchange(false) and read():
    //      sender 2 sets _signaled=true and increments eventfd to 2, then
    //      recv_failable() reads dummy=2.
    reentrant_send_signaler = &signaler;
    reentrant_send_fired = false;
    zlink::signaler_t::test_set_eventfd_read_hook (
      &inject_concurrent_send_before_eventfd_read);
    TEST_ASSERT_SUCCESS_ERRNO (signaler.recv_failable ());
    zlink::signaler_t::test_set_eventfd_read_hook (NULL);
    reentrant_send_signaler = NULL;
    TEST_ASSERT_TRUE (reentrant_send_fired);

    // 4-6. Sender 3 arrives next: without dummy > 1 write-back (or clearing
    //      _signaled), _signaled would remain true while eventfd is 0, so
    //      sender 3 would skip write() and wait(0) would fail with EAGAIN.
    signaler.send ();
    TEST_ASSERT_SUCCESS_ERRNO (signaler.wait (0));
    TEST_ASSERT_SUCCESS_ERRNO (signaler.recv_failable ());
    TEST_ASSERT_EQUAL_INT (-1, signaler.wait (0));
    TEST_ASSERT_EQUAL_INT (EAGAIN, errno);
}

void test_socket_notification_registration_transitions_and_shared_owner ()
{
    void *ctx = zlink_ctx_new ();
    TEST_ASSERT_NOT_NULL (ctx);
    void *sockets[4];
    for (size_t i = 0; i < 4; ++i) {
        sockets[i] = zlink_socket (ctx, ZLINK_SOCKET_DEALER);
        TEST_ASSERT_NOT_NULL (sockets[i]);
    }

    void *first = zlink_poller_new ();
    void *second = zlink_poller_new ();
    TEST_ASSERT_NOT_NULL (first);
    TEST_ASSERT_NOT_NULL (second);

    zlink_poller_event_t event;
    zlink_config_result_t error = ZLINK_CONFIG_OK;

    // 0 -> 3 on first and second (shared signaler owner)
    TEST_ASSERT_SUCCESS_ERRNO (zlink_poller_add (first, sockets[0], NULL, ZLINK_POLLIN));
    TEST_ASSERT_SUCCESS_ERRNO (zlink_poller_add (first, sockets[1], NULL, ZLINK_POLLIN));
    TEST_ASSERT_SUCCESS_ERRNO (zlink_poller_add (first, sockets[2], NULL, ZLINK_POLLIN));
    TEST_ASSERT_EQUAL_INT (0, zlink_poller_wait (first, &event, 1, 0, &error));
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, error);

    TEST_ASSERT_SUCCESS_ERRNO (zlink_poller_add (second, sockets[0], NULL, ZLINK_POLLIN));
    TEST_ASSERT_SUCCESS_ERRNO (zlink_poller_add (second, sockets[2], NULL, ZLINK_POLLIN));
    TEST_ASSERT_SUCCESS_ERRNO (zlink_poller_add (second, sockets[3], NULL, ZLINK_POLLIN));
    TEST_ASSERT_EQUAL_INT (0, zlink_poller_wait (second, &event, 1, 0, &error));
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, error);

    // 3 -> 2 -> 1 -> 3 on first
    TEST_ASSERT_SUCCESS_ERRNO (zlink_poller_remove (first, sockets[2]));
    TEST_ASSERT_EQUAL_INT (0, zlink_poller_wait (first, &event, 1, 0, &error));
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, error);

    TEST_ASSERT_SUCCESS_ERRNO (zlink_poller_remove (first, sockets[1]));
    TEST_ASSERT_EQUAL_INT (0, zlink_poller_wait (first, &event, 1, 0, &error));
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, error);

    TEST_ASSERT_SUCCESS_ERRNO (zlink_poller_add (first, sockets[1], NULL, ZLINK_POLLIN));
    TEST_ASSERT_SUCCESS_ERRNO (zlink_poller_add (first, sockets[3], NULL, ZLINK_POLLIN));
    TEST_ASSERT_EQUAL_INT (0, zlink_poller_wait (first, &event, 1, 0, &error));
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, error);

    // 3 -> 2 -> 3 on first (dropping shared socket[0], then adding socket[2])
    TEST_ASSERT_SUCCESS_ERRNO (zlink_poller_remove (first, sockets[0]));
    TEST_ASSERT_EQUAL_INT (0, zlink_poller_wait (first, &event, 1, 0, &error));
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, error);

    TEST_ASSERT_SUCCESS_ERRNO (zlink_poller_add (first, sockets[2], NULL, ZLINK_POLLIN));
    TEST_ASSERT_EQUAL_INT (0, zlink_poller_wait (first, &event, 1, 0, &error));
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, error);

    TEST_ASSERT_SUCCESS_ERRNO (zlink_close (sockets[0]));
    sockets[0] = NULL;
    TEST_ASSERT_SUCCESS_ERRNO (zlink_poller_destroy (&second));
    TEST_ASSERT_SUCCESS_ERRNO (zlink_poller_destroy (&first));

    for (size_t i = 1; i < 4; ++i)
        TEST_ASSERT_SUCCESS_ERRNO (zlink_close (sockets[i]));
    TEST_ASSERT_SUCCESS_ERRNO (zlink_ctx_term (ctx));
}

void test_shared_poller_burst_drains_all_sockets_with_single_event_wait ()
{
    const size_t socket_count = 20;
    void *ctx = zlink_ctx_new ();
    TEST_ASSERT_NOT_NULL (ctx);
    void *poller = zlink_poller_new ();
    TEST_ASSERT_NOT_NULL (poller);

    void *receivers[socket_count];
    void *senders[socket_count];
    bool seen[socket_count];
    for (size_t i = 0; i < socket_count; ++i) {
        char endpoint[64];
        snprintf (endpoint, sizeof (endpoint), "inproc://poller-burst-%zu", i);
        receivers[i] = zlink_socket (ctx, ZLINK_SOCKET_PAIR);
        senders[i] = zlink_socket (ctx, ZLINK_SOCKET_PAIR);
        TEST_ASSERT_NOT_NULL (receivers[i]);
        TEST_ASSERT_NOT_NULL (senders[i]);
        TEST_ASSERT_EQUAL_INT (ZLINK_BIND_OK, zlink_bind (receivers[i], endpoint));
        TEST_ASSERT_EQUAL_INT (ZLINK_CONNECT_OK, zlink_connect (senders[i], endpoint));
        TEST_ASSERT_EQUAL_INT (
          ZLINK_CONFIG_OK,
          zlink_poller_add (poller, receivers[i],
                            reinterpret_cast<void *> (i + 1), ZLINK_POLLIN));
        seen[i] = false;
    }

    zlink_poller_event_t event;
    zlink_config_result_t error = ZLINK_CONFIG_OK;
    TEST_ASSERT_EQUAL_INT (0, zlink_poller_wait (poller, &event, 1, 0, &error));
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, error);

    for (size_t i = 0; i < socket_count; ++i) {
        const unsigned char payload = static_cast<unsigned char> (i);
        TEST_ASSERT_EQUAL_INT (1, zlink_send (senders[i], &payload, 1, 0));
    }

    for (size_t collected = 0; collected < socket_count; ++collected) {
        const long timeout_ms = collected == 0 ? 1000 : 0;
        TEST_ASSERT_EQUAL_INT (
          1, zlink_poller_wait (poller, &event, 1, timeout_ms, &error));
        TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, error);
        TEST_ASSERT_EQUAL_INT (ZLINK_POLLIN, event.events);

        const size_t idx = reinterpret_cast<size_t> (event.user_data) - 1;
        TEST_ASSERT_TRUE (idx < socket_count);
        TEST_ASSERT_FALSE (seen[idx]);
        TEST_ASSERT_EQUAL_PTR (receivers[idx], event.socket);
        seen[idx] = true;

        zlink_msg_t msg;
        TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, zlink_msg_init (&msg));
        TEST_ASSERT_EQUAL_INT (
          1, test_recv_single_msg (&msg, receivers[idx], ZLINK_DONTWAIT));
        TEST_ASSERT_EQUAL_UINT8 (
          static_cast<unsigned char> (idx),
          *static_cast<const unsigned char *> (zlink_msg_data (&msg)));
        TEST_ASSERT_EQUAL_INT (ZLINK_CLOSE_OK, zlink_msg_close (&msg));
    }

    for (size_t i = 0; i < socket_count; ++i)
        TEST_ASSERT_TRUE (seen[i]);

    TEST_ASSERT_EQUAL_INT (0, zlink_poller_wait (poller, &event, 1, 0, &error));
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, error);

    TEST_ASSERT_EQUAL_INT (ZLINK_CLOSE_OK, zlink_poller_destroy (&poller));
    for (size_t i = 0; i < socket_count; ++i) {
        TEST_ASSERT_EQUAL_INT (ZLINK_CLOSE_OK, zlink_close (receivers[i]));
        TEST_ASSERT_EQUAL_INT (ZLINK_CLOSE_OK, zlink_close (senders[i]));
    }
    TEST_ASSERT_EQUAL_INT (ZLINK_CLOSE_OK, zlink_ctx_term (ctx));
}

void test_shared_only_poller_preserves_primary_edge_and_transitions ()
{
    void *ctx = zlink_ctx_new ();
    TEST_ASSERT_NOT_NULL (ctx);
    void *poller = zlink_poller_new ();
    TEST_ASSERT_NOT_NULL (poller);

    void *receivers[3];
    void *senders[3];
    for (size_t i = 0; i < 3; ++i) {
        char endpoint[64];
        snprintf (endpoint, sizeof (endpoint), "inproc://poller-primary-%zu", i);
        receivers[i] = zlink_socket (ctx, ZLINK_SOCKET_PAIR);
        senders[i] = zlink_socket (ctx, ZLINK_SOCKET_PAIR);
        TEST_ASSERT_NOT_NULL (receivers[i]);
        TEST_ASSERT_NOT_NULL (senders[i]);
        TEST_ASSERT_EQUAL_INT (ZLINK_BIND_OK, zlink_bind (receivers[i], endpoint));
        TEST_ASSERT_EQUAL_INT (ZLINK_CONNECT_OK, zlink_connect (senders[i], endpoint));
        TEST_ASSERT_EQUAL_INT (
          ZLINK_CONFIG_OK,
          zlink_poller_add (poller, receivers[i], NULL, ZLINK_POLLIN));
    }

    zlink_poller_event_t event;
    zlink_config_result_t error = ZLINK_CONFIG_OK;
    TEST_ASSERT_EQUAL_INT (0, zlink_poller_wait (poller, &event, 1, 0, &error));
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, error);

    zlink::fd_t primary_fd = zlink::retired_fd;
    size_t fd_size = sizeof (primary_fd);
    TEST_ASSERT_EQUAL_INT (
      ZLINK_CONFIG_OK,
      zlink_get_option (receivers[0], ZLINK_OPT_FD, &primary_fd, &fd_size));
    drain_primary_via_events (receivers[0]);
    TEST_ASSERT_FALSE (fd_is_readable (primary_fd));

    const unsigned char byte = 0x5A;
    zlink_msg_t msg;

    // Prime the inproc pipe and hit EAGAIN so the reader parks on empty pipe;
    // subsequent sends then emit a real activate_read command to receivers[0]'s
    // mailbox (raising both primary and shared signalers).
    TEST_ASSERT_EQUAL_INT (1, zlink_send (senders[0], &byte, 1, 0));
    TEST_ASSERT_EQUAL_INT (1, zlink_poller_wait (poller, &event, 1, 1000, &error));
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, error);
    TEST_ASSERT_EQUAL_PTR (receivers[0], event.socket);
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, zlink_msg_init (&msg));
    TEST_ASSERT_EQUAL_INT (
      1, test_recv_single_msg (&msg, receivers[0], ZLINK_DONTWAIT));
    TEST_ASSERT_EQUAL_INT (ZLINK_CLOSE_OK, zlink_msg_close (&msg));
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, zlink_msg_init (&msg));
    TEST_ASSERT_EQUAL_INT (
      -1, test_recv_single_msg (&msg, receivers[0], ZLINK_DONTWAIT));
    TEST_ASSERT_EQUAL_INT (ZLINK_CLOSE_OK, zlink_msg_close (&msg));
    drain_primary_via_events (receivers[0]);
    TEST_ASSERT_FALSE (fd_is_readable (primary_fd));

    // N = 2 (shared-only): poller wait must not consume the primary edge.
    watched_primary_fd = primary_fd;
    watched_primary_reads = 0;
    TEST_ASSERT_EQUAL_INT (1, zlink_send (senders[0], &byte, 1, 0));
    TEST_ASSERT_TRUE (fd_is_readable (primary_fd));
    zlink::signaler_t::test_set_eventfd_read_hook (&count_watched_primary_read);
    TEST_ASSERT_EQUAL_INT (1, zlink_poller_wait (poller, &event, 1, 1000, &error));
    zlink::signaler_t::test_set_eventfd_read_hook (NULL);
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, error);
    TEST_ASSERT_EQUAL_PTR (receivers[0], event.socket);
    TEST_ASSERT_EQUAL_INT (ZLINK_POLLIN, event.events);
    TEST_ASSERT_EQUAL_UINT (0, watched_primary_reads);
    TEST_ASSERT_TRUE (fd_is_readable (primary_fd));

    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, zlink_msg_init (&msg));
    TEST_ASSERT_EQUAL_INT (
      1, test_recv_single_msg (&msg, receivers[0], ZLINK_DONTWAIT));
    TEST_ASSERT_EQUAL_INT (ZLINK_CLOSE_OK, zlink_msg_close (&msg));
    drain_primary_via_events (receivers[0]);

    // 2 -> 1 transition: rebuild executes and single socket remains functional.
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK,
                           zlink_poller_remove (poller, receivers[1]));
    TEST_ASSERT_EQUAL_INT (0, zlink_poller_wait (poller, &event, 1, 0, &error));
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, error);
    TEST_ASSERT_EQUAL_INT (1, zlink_send (senders[0], &byte, 1, 0));
    TEST_ASSERT_EQUAL_INT (1, zlink_poller_wait (poller, &event, 1, 1000, &error));
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, error);
    TEST_ASSERT_EQUAL_PTR (receivers[0], event.socket);
    TEST_ASSERT_EQUAL_INT (ZLINK_POLLIN, event.events);

    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, zlink_msg_init (&msg));
    TEST_ASSERT_EQUAL_INT (
      1, test_recv_single_msg (&msg, receivers[0], ZLINK_DONTWAIT));
    TEST_ASSERT_EQUAL_INT (ZLINK_CLOSE_OK, zlink_msg_close (&msg));
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, zlink_msg_init (&msg));
    TEST_ASSERT_EQUAL_INT (
      -1, test_recv_single_msg (&msg, receivers[0], ZLINK_DONTWAIT));
    TEST_ASSERT_EQUAL_INT (ZLINK_CLOSE_OK, zlink_msg_close (&msg));
    // Re-switch to 1 -> 2 first so ZLINK_OPT_EVENTS owns and drains primary_fd.
    TEST_ASSERT_EQUAL_INT (
      ZLINK_CONFIG_OK,
      zlink_poller_add (poller, receivers[1], NULL, ZLINK_POLLIN));
    TEST_ASSERT_EQUAL_INT (0, zlink_poller_wait (poller, &event, 1, 0, &error));
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, error);
    drain_primary_via_events (receivers[0]);
    TEST_ASSERT_FALSE (fd_is_readable (primary_fd));

    // 1 -> 2 transition: rebuild switches back to shared-only and preserves primary edge.

    watched_primary_reads = 0;
    TEST_ASSERT_EQUAL_INT (1, zlink_send (senders[0], &byte, 1, 0));
    TEST_ASSERT_TRUE (fd_is_readable (primary_fd));
    zlink::signaler_t::test_set_eventfd_read_hook (&count_watched_primary_read);
    TEST_ASSERT_EQUAL_INT (1, zlink_poller_wait (poller, &event, 1, 1000, &error));
    zlink::signaler_t::test_set_eventfd_read_hook (NULL);
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, error);
    TEST_ASSERT_EQUAL_PTR (receivers[0], event.socket);
    TEST_ASSERT_EQUAL_INT (ZLINK_POLLIN, event.events);
    TEST_ASSERT_EQUAL_UINT (0, watched_primary_reads);
    TEST_ASSERT_TRUE (fd_is_readable (primary_fd));

    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, zlink_msg_init (&msg));
    TEST_ASSERT_EQUAL_INT (
      1, test_recv_single_msg (&msg, receivers[0], ZLINK_DONTWAIT));
    TEST_ASSERT_EQUAL_INT (ZLINK_CLOSE_OK, zlink_msg_close (&msg));

    // Confirm second socket also wakes via shared signaler after 1 -> 2 transition.
    TEST_ASSERT_EQUAL_INT (1, zlink_send (senders[1], &byte, 1, 0));
    TEST_ASSERT_EQUAL_INT (1, zlink_poller_wait (poller, &event, 1, 1000, &error));
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, error);
    TEST_ASSERT_EQUAL_PTR (receivers[1], event.socket);
    TEST_ASSERT_EQUAL_INT (ZLINK_POLLIN, event.events);
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, zlink_msg_init (&msg));
    TEST_ASSERT_EQUAL_INT (
      1, test_recv_single_msg (&msg, receivers[1], ZLINK_DONTWAIT));
    TEST_ASSERT_EQUAL_INT (ZLINK_CLOSE_OK, zlink_msg_close (&msg));

    watched_primary_fd = zlink::retired_fd;
    TEST_ASSERT_EQUAL_INT (ZLINK_CLOSE_OK, zlink_poller_destroy (&poller));
    for (size_t i = 0; i < 3; ++i) {
        TEST_ASSERT_EQUAL_INT (ZLINK_CLOSE_OK, zlink_close (receivers[i]));
        TEST_ASSERT_EQUAL_INT (ZLINK_CLOSE_OK, zlink_close (senders[i]));
    }
    TEST_ASSERT_EQUAL_INT (ZLINK_CLOSE_OK, zlink_ctx_term (ctx));
}
#endif

#if defined ZLINK_HAVE_WINDOWS
void test_two_mailbox_burst_leaves_no_stale_fd_notification ()
{
    zlink::mailbox_t first;
    zlink::mailbox_t second;
    zlink::signaler_t poller_signaler (false, true);
    TEST_ASSERT_TRUE (poller_signaler.valid ());
    TEST_ASSERT_SUCCESS_ERRNO (first.add_signaler (&poller_signaler));
    TEST_ASSERT_SUCCESS_ERRNO (second.add_signaler (&poller_signaler));

    // A mixed poller registers the same private fd-backed signaler with each
    // mailbox. Both owners may publish before the poller drains that edge.
    first.signal_pollers (false);
    second.signal_pollers (false);
    TEST_ASSERT_SUCCESS_ERRNO (poller_signaler.wait (1000));
    TEST_ASSERT_SUCCESS_ERRNO (poller_signaler.recv_failable ());
    TEST_ASSERT_EQUAL_INT (-1, poller_signaler.recv_failable ());
    TEST_ASSERT_EQUAL_INT (EAGAIN, errno);
    TEST_ASSERT_EQUAL_INT (-1, poller_signaler.wait (0));
    TEST_ASSERT_EQUAL_INT (EAGAIN, errno);

    // Draining the coalesced burst must also leave the signaler reusable.
    second.signal_pollers (false);
    TEST_ASSERT_SUCCESS_ERRNO (poller_signaler.wait (1000));
    TEST_ASSERT_SUCCESS_ERRNO (poller_signaler.recv_failable ());

    first.remove_signaler (&poller_signaler);
    second.remove_signaler (&poller_signaler);
}

#if defined ZLINK_BUILD_TESTS
struct winsock_drain_gate_t
{
    std::mutex mutex;
    std::condition_variable cv;
    zlink::fd_t target_fd = zlink::retired_fd;
    bool pause_fired = false;
    bool sender_paused = false;
    bool resume_sender = false;
    bool wouldblock_fired = false;
    bool sender_done = false;
    bool wait_timed_out = false;
};

winsock_drain_gate_t *active_winsock_gate = NULL;

void pause_before_first_winsock_send (zlink::fd_t fd_)
{
    winsock_drain_gate_t *const gate = active_winsock_gate;
    if (!gate || fd_ != gate->target_fd)
        return;
    std::unique_lock<std::mutex> lock (gate->mutex);
    if (gate->pause_fired)
        return;
    gate->pause_fired = true;
    gate->sender_paused = true;
    gate->cv.notify_all ();
    if (!gate->cv.wait_for (lock, std::chrono::seconds (5),
                            [gate] () { return gate->resume_sender; }))
        gate->wait_timed_out = true;
}

void release_sender_after_winsock_wouldblock (zlink::fd_t fd_)
{
    winsock_drain_gate_t *const gate = active_winsock_gate;
    if (!gate || fd_ != gate->target_fd)
        return;
    std::unique_lock<std::mutex> lock (gate->mutex);
    if (gate->wouldblock_fired)
        return;
    gate->wouldblock_fired = true;
    gate->resume_sender = true;
    gate->cv.notify_all ();
    if (!gate->cv.wait_for (lock, std::chrono::seconds (5),
                            [gate] () { return gate->sender_done; }))
        gate->wait_timed_out = true;
}

void test_coalescing_socket_signaler_drains_after_concurrent_send ()
{
    zlink::signaler_t signaler (false, true);
    TEST_ASSERT_TRUE (signaler.valid ());

    winsock_drain_gate_t gate;
    gate.target_fd = signaler.get_fd ();
    active_winsock_gate = &gate;
    zlink::signaler_t::test_set_winsock_hooks (
      &pause_before_first_winsock_send,
      &release_sender_after_winsock_wouldblock);

    std::thread sender ([&signaler, &gate] () {
        signaler.send ();
        signaler.send ();
        std::lock_guard<std::mutex> lock (gate.mutex);
        gate.sender_done = true;
        gate.cv.notify_all ();
    });

    bool paused = false;
    {
        std::unique_lock<std::mutex> lock (gate.mutex);
        paused = gate.cv.wait_for (lock, std::chrono::seconds (5),
                                   [&gate] () { return gate.sender_paused; });
    }

    int wait_before_send_rc = 0;
    int wait_before_send_errno = 0;
    int recv_rc = 0;
    int recv_errno = 0;
    if (paused) {
        wait_before_send_rc = signaler.wait (0);
        wait_before_send_errno = errno;
        recv_rc = signaler.recv_failable ();
        recv_errno = errno;
    } else {
        std::lock_guard<std::mutex> lock (gate.mutex);
        gate.resume_sender = true;
        gate.cv.notify_all ();
    }

    sender.join ();
    zlink::signaler_t::test_set_winsock_hooks (NULL, NULL);
    active_winsock_gate = NULL;

    int drained = 0;
    int drain_err = 0;
    const bool drained_ok =
      recv_expected_notifications (signaler, 2, 1000, &drained, &drain_err);
    const int extra_recv_rc = signaler.recv_failable ();
    const int extra_recv_errno = errno;
    const int wait_after_drain_rc = signaler.wait (0);
    const int wait_after_drain_errno = errno;

    TEST_ASSERT_TRUE (paused);
    TEST_ASSERT_FALSE (gate.wait_timed_out);
    TEST_ASSERT_TRUE (gate.wouldblock_fired);
    TEST_ASSERT_TRUE (gate.sender_done);
    TEST_ASSERT_EQUAL_INT (-1, wait_before_send_rc);
    TEST_ASSERT_EQUAL_INT (EAGAIN, wait_before_send_errno);
    TEST_ASSERT_EQUAL_INT (-1, recv_rc);
    TEST_ASSERT_EQUAL_INT (EAGAIN, recv_errno);
    TEST_ASSERT_TRUE (drained_ok);
    TEST_ASSERT_EQUAL_INT (2, drained);
    TEST_ASSERT_EQUAL_INT (-1, extra_recv_rc);
    TEST_ASSERT_EQUAL_INT (EAGAIN, extra_recv_errno);
    TEST_ASSERT_EQUAL_INT (-1, wait_after_drain_rc);
    TEST_ASSERT_EQUAL_INT (EAGAIN, wait_after_drain_errno);

    signaler.send ();
    int reused = 0;
    int reuse_err = 0;
    TEST_ASSERT_TRUE (
      recv_expected_notifications (signaler, 1, 1000, &reused, &reuse_err));
    TEST_ASSERT_EQUAL_INT (1, reused);
    TEST_ASSERT_EQUAL_INT (-1, signaler.recv_failable ());
    TEST_ASSERT_EQUAL_INT (EAGAIN, errno);
    TEST_ASSERT_EQUAL_INT (-1, signaler.wait (0));
    TEST_ASSERT_EQUAL_INT (EAGAIN, errno);
}
#endif
#endif
} // namespace

int main ()
{
    UNITY_BEGIN ();
    zlink::initialize_network ();
    setup_test_environment (10);

    RUN_TEST (test_single_fd_registration_reports_input);
    RUN_TEST (test_signaler_drains_queued_notifications);
    RUN_TEST (test_many_fd_registrations_survive_remove_and_rebuild);
#if defined ZLINK_HAVE_EVENTFD
    RUN_TEST (test_coalescing_signaler_drains_multi_send_without_writeback);
    RUN_TEST (
      test_coalescing_signaler_concurrent_send_during_recv_preserves_wakeup);
    RUN_TEST (test_socket_notification_registration_transitions_and_shared_owner);
    RUN_TEST (test_shared_poller_burst_drains_all_sockets_with_single_event_wait);
    RUN_TEST (test_shared_only_poller_preserves_primary_edge_and_transitions);
    RUN_TEST (test_idle_socket_wait_only_reads_readable_primary);
#endif
#if defined ZLINK_HAVE_WINDOWS
    RUN_TEST (test_two_mailbox_burst_leaves_no_stale_fd_notification);
#if defined ZLINK_BUILD_TESTS
    RUN_TEST (test_coalescing_socket_signaler_drains_after_concurrent_send);
#endif
#endif

    zlink::shutdown_network ();
    return UNITY_END ();
}
