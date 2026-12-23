/* SPDX-License-Identifier: MPL-2.0 */

//  Reads the TCP keepalive settings back from the sockets of a real connection.

#include "testutil.hpp"
#include "testutil_unity.hpp"

#include <stdlib.h>
#include <string.h>

#if !defined ZLINK_HAVE_WINDOWS
#include <netinet/tcp.h>
#endif

SETUP_TEARDOWN_TESTCONTEXT

static void set_keepalive_options (void *socket_, int idle_, int cnt_, int intvl_)
{
    const int on = 1;
    TEST_ASSERT_SUCCESS_ERRNO (
      zlink_set_option (socket_, ZLINK_OPT_TCP_KEEPALIVE, &on, sizeof (int)));
    TEST_ASSERT_SUCCESS_ERRNO (
      zlink_set_option (socket_, ZLINK_OPT_TCP_KEEPALIVE_IDLE, &idle_, sizeof (int)));
    TEST_ASSERT_SUCCESS_ERRNO (
      zlink_set_option (socket_, ZLINK_OPT_TCP_KEEPALIVE_CNT, &cnt_, sizeof (int)));
    TEST_ASSERT_SUCCESS_ERRNO (
      zlink_set_option (socket_, ZLINK_OPT_TCP_KEEPALIVE_INTVL, &intvl_, sizeof (int)));
}

#if !defined ZLINK_HAVE_WINDOWS
//  Both ends of the connection live in this process, so each one is found by
//  its port: the accepted socket has the endpoint port locally, the connecting
//  socket has it as the peer port. The listening socket has no peer.
static int find_connected_fd (int port_, bool accepted_)
{
    for (int fd = 0; fd < 1024; ++fd) {
        struct sockaddr_in local, peer;
        socklen_t local_len = sizeof local;
        socklen_t peer_len = sizeof peer;
        if (getsockname (fd, reinterpret_cast<sockaddr *> (&local), &local_len) != 0
            || getpeername (fd, reinterpret_cast<sockaddr *> (&peer), &peer_len) != 0
            || local.sin_family != AF_INET || peer.sin_family != AF_INET)
            continue;
        if (ntohs (accepted_ ? local.sin_port : peer.sin_port) == port_)
            return fd;
    }
    return -1;
}

static int read_int_option (int fd_, int level_, int name_)
{
    int value = -1;
    socklen_t length = sizeof value;
    TEST_ASSERT_SUCCESS_ERRNO (getsockopt (fd_, level_, name_, &value, &length));
    return value;
}

//  These use the system's own constants, not the ZLINK_HAVE_* results, so a
//  build that wrongly concludes "not available" fails here.
#if defined TCP_KEEPIDLE
static const int keepalive_idle_name = TCP_KEEPIDLE;
#elif defined TCP_KEEPALIVE
static const int keepalive_idle_name = TCP_KEEPALIVE;
#endif

static void assert_keepalive (int fd_, int idle_, int cnt_, int intvl_)
{
    TEST_ASSERT_TRUE (fd_ >= 0);
    //  BSD-derived systems report "on" as a nonzero flag, not as 1.
    TEST_ASSERT_TRUE (read_int_option (fd_, SOL_SOCKET, SO_KEEPALIVE) != 0);
#if defined TCP_KEEPIDLE || defined TCP_KEEPALIVE
    TEST_ASSERT_EQUAL_INT (idle_, read_int_option (fd_, IPPROTO_TCP, keepalive_idle_name));
#endif
#if defined TCP_KEEPCNT
    TEST_ASSERT_EQUAL_INT (cnt_, read_int_option (fd_, IPPROTO_TCP, TCP_KEEPCNT));
#endif
#if defined TCP_KEEPINTVL
    TEST_ASSERT_EQUAL_INT (intvl_, read_int_option (fd_, IPPROTO_TCP, TCP_KEEPINTVL));
#endif
}

static void assert_keepalive_untouched (int fd_)
{
    TEST_ASSERT_TRUE (fd_ >= 0);
    const int fresh = socket (AF_INET, SOCK_STREAM, 0);
    TEST_ASSERT_TRUE (fresh >= 0);
    TEST_ASSERT_EQUAL_INT (read_int_option (fresh, SOL_SOCKET, SO_KEEPALIVE),
                           read_int_option (fd_, SOL_SOCKET, SO_KEEPALIVE));
#if defined TCP_KEEPIDLE || defined TCP_KEEPALIVE
    TEST_ASSERT_EQUAL_INT (read_int_option (fresh, IPPROTO_TCP, keepalive_idle_name),
                           read_int_option (fd_, IPPROTO_TCP, keepalive_idle_name));
#endif
#if defined TCP_KEEPCNT
    TEST_ASSERT_EQUAL_INT (read_int_option (fresh, IPPROTO_TCP, TCP_KEEPCNT),
                           read_int_option (fd_, IPPROTO_TCP, TCP_KEEPCNT));
#endif
#if defined TCP_KEEPINTVL
    TEST_ASSERT_EQUAL_INT (read_int_option (fresh, IPPROTO_TCP, TCP_KEEPINTVL),
                           read_int_option (fd_, IPPROTO_TCP, TCP_KEEPINTVL));
#endif
    close (fresh);
}
#endif

//  The options reach both the accepted and the connecting socket. Windows cannot read the values
//  back, so there this only checks that a connection with the options set still works.
void test_keepalive_options_on_both_ends ()
{
    void *server = test_context_socket (ZLINK_SOCKET_PAIR);
    void *client = test_context_socket (ZLINK_SOCKET_PAIR);

    set_keepalive_options (server, 200, 6, 20);
    set_keepalive_options (client, 100, 5, 10);

    char endpoint[MAX_SOCKET_STRING];
    bind_loopback_ipv4 (server, endpoint, sizeof (endpoint));
    TEST_ASSERT_SUCCESS_ERRNO (zlink_connect (client, endpoint));
    bounce (server, client);

#if !defined ZLINK_HAVE_WINDOWS
    const int port = atoi (strrchr (endpoint, ':') + 1);
    assert_keepalive (find_connected_fd (port, true), 200, 6, 20);
    assert_keepalive (find_connected_fd (port, false), 100, 5, 10);
#endif

    test_context_socket_close (client);
    test_context_socket_close (server);
}

#if !defined ZLINK_HAVE_WINDOWS
//  Without the options, the sockets keep the system's keepalive settings
void test_keepalive_untouched_by_default ()
{
    void *server = test_context_socket (ZLINK_SOCKET_PAIR);
    void *client = test_context_socket (ZLINK_SOCKET_PAIR);

    char endpoint[MAX_SOCKET_STRING];
    bind_loopback_ipv4 (server, endpoint, sizeof (endpoint));
    TEST_ASSERT_SUCCESS_ERRNO (zlink_connect (client, endpoint));
    bounce (server, client);

    const int port = atoi (strrchr (endpoint, ':') + 1);
    assert_keepalive_untouched (find_connected_fd (port, true));
    assert_keepalive_untouched (find_connected_fd (port, false));

    test_context_socket_close (client);
    test_context_socket_close (server);
}
#endif

int main ()
{
    setup_test_environment ();
    UNITY_BEGIN ();
    RUN_TEST (test_keepalive_options_on_both_ends);
#if !defined ZLINK_HAVE_WINDOWS
    RUN_TEST (test_keepalive_untouched_by_default);
#endif
    return UNITY_END ();
}
