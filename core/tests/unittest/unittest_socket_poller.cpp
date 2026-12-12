/* SPDX-License-Identifier: MPL-2.0 */

#include "sockets/common/routed_submit_target.hpp"
#include "../testutil.hpp"
#include "../testutil_unity.hpp"

#include "core/socket_poller.hpp"
#include "core/mailbox.hpp"
#include "utils/ip.hpp"

#include <unity.h>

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
    TEST_ASSERT_SUCCESS_ERRNO (poller_signaler.wait (0));
    TEST_ASSERT_SUCCESS_ERRNO (poller_signaler.recv_failable ());
    TEST_ASSERT_EQUAL_INT (-1, poller_signaler.recv_failable ());
    TEST_ASSERT_EQUAL_INT (EAGAIN, errno);
    TEST_ASSERT_EQUAL_INT (-1, poller_signaler.wait (0));
    TEST_ASSERT_EQUAL_INT (EAGAIN, errno);

    // Draining the coalesced burst must also leave the signaler reusable.
    second.signal_pollers (false);
    TEST_ASSERT_SUCCESS_ERRNO (poller_signaler.wait (0));
    TEST_ASSERT_SUCCESS_ERRNO (poller_signaler.recv_failable ());

    first.remove_signaler (&poller_signaler);
    second.remove_signaler (&poller_signaler);
}
#endif
} // namespace

int main ()
{
    UNITY_BEGIN ();
    zlink::initialize_network ();
    setup_test_environment (10);

    RUN_TEST (test_single_fd_registration_reports_input);
    RUN_TEST (test_many_fd_registrations_survive_remove_and_rebuild);
#if defined ZLINK_HAVE_EVENTFD
    RUN_TEST (test_idle_socket_wait_only_reads_readable_primary);
#endif
#if defined ZLINK_HAVE_WINDOWS
    RUN_TEST (test_two_mailbox_burst_leaves_no_stale_fd_notification);
#endif

    zlink::shutdown_network ();
    return UNITY_END ();
}
