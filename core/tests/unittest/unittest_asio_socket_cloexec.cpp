/* SPDX-License-Identifier: MPL-2.0 */

#include "../testutil_unity.hpp"

#if !defined(ZLINK_HAVE_WINDOWS)
#include "transports/asio/asio_socket_lifecycle.hpp"
#include <boost/asio.hpp>

#include <cstdlib>
#include <fcntl.h>
#include <sys/socket.h>
#include <sys/wait.h>
#include <unistd.h>

void setUp () {}
void tearDown () {}

namespace
{
typedef boost::asio::ip::tcp tcp;

void check_cloexec (int fd_)
{
    const int flags = fcntl (fd_, F_GETFD);
    TEST_ASSERT_NOT_EQUAL (-1, flags);
    TEST_ASSERT_BITS_HIGH (FD_CLOEXEC, flags);
}

template <typename protocol_t>
void check_connection (const typename protocol_t::endpoint &endpoint_)
{
    typedef typename protocol_t::socket socket_t;
    boost::asio::io_context io;
    typename protocol_t::acceptor listener (io);
    boost::system::error_code ec;
    zlink::open_asio_socket (listener, endpoint_.protocol (), ec);
    TEST_ASSERT_FALSE (ec);
    listener.bind (endpoint_);
    listener.listen ();
    check_cloexec (listener.native_handle ());

    const auto peer = std::make_shared<socket_t> (io);
    zlink::async_accept_asio_socket (
      io, listener, peer,
      [&ec] (const std::shared_ptr<socket_t> &, const boost::system::error_code &result_) {
          ec = result_;
      });
    socket_t client (io);
    zlink::open_asio_socket (client, endpoint_.protocol (), ec);
    TEST_ASSERT_FALSE (ec);
    client.connect (listener.local_endpoint ());
    check_cloexec (client.native_handle ());
    io.run ();
    TEST_ASSERT_FALSE (ec);
    check_cloexec (peer->native_handle ());
}

void test_tcp_socket_flags ()
{
    check_connection<tcp> (tcp::endpoint (boost::asio::ip::address_v4::loopback (), 0));
}

#ifdef BOOST_ASIO_HAS_LOCAL_SOCKETS
void test_ipc_socket_flags ()
{
    typedef boost::asio::local::stream_protocol ipc;
    char directory[] = "/tmp/zlink-cloexec-XXXXXX";
    TEST_ASSERT_NOT_NULL (mkdtemp (directory));
    const std::string path = std::string (directory) + "/socket";
    check_connection<ipc> (ipc::endpoint (path));
    TEST_ASSERT_EQUAL_INT (0, unlink (path.c_str ()));
    TEST_ASSERT_EQUAL_INT (0, rmdir (directory));
}
#endif

void test_rebind_while_exec_child_is_alive ()
{
    boost::asio::io_context io;
    tcp::acceptor listener (io);
    boost::system::error_code ec;
    zlink::open_asio_socket (listener, tcp::v4 (), ec);
    TEST_ASSERT_FALSE (ec);
    listener.bind (tcp::endpoint (boost::asio::ip::address_v4::loopback (), 0));
    listener.listen ();
    const tcp::endpoint endpoint = listener.local_endpoint ();

    //  cat echoes a byte only after exec and waits for EOF during the bind.
    int channel[2];
    TEST_ASSERT_EQUAL_INT (0, socketpair (AF_UNIX, SOCK_STREAM, 0, channel));
    const pid_t child = fork ();
    TEST_ASSERT_NOT_EQUAL (-1, child);
    if (child == 0) {
        close (channel[0]);
        if (dup2 (channel[1], STDIN_FILENO) < 0 || dup2 (channel[1], STDOUT_FILENO) < 0)
            _exit (126);
        close (channel[1]);
        execl ("/bin/cat", "cat", static_cast<char *> (NULL));
        _exit (127);
    }

    close (channel[1]);
    char reply = 0;
    const bool ready = write (channel[0], "x", 1) == 1 && read (channel[0], &reply, 1) == 1;
    listener.close (ec);
    tcp::acceptor replacement (io);
    if (!ec)
        zlink::open_asio_socket (replacement, tcp::v4 (), ec);
    if (!ec)
        replacement.bind (endpoint, ec);
    close (channel[0]);
    int status = 0;
    TEST_ASSERT_EQUAL_INT (child, waitpid (child, &status, 0));
    TEST_ASSERT_TRUE (WIFEXITED (status) && WEXITSTATUS (status) == 0);
    TEST_ASSERT_TRUE (ready && reply == 'x');
    TEST_ASSERT_EQUAL_INT (0, ec.value ());
}
}

int main ()
{
    UNITY_BEGIN ();
    RUN_TEST (test_tcp_socket_flags);
#ifdef BOOST_ASIO_HAS_LOCAL_SOCKETS
    RUN_TEST (test_ipc_socket_flags);
#endif
    RUN_TEST (test_rebind_while_exec_child_is_alive);
    return UNITY_END ();
}
#endif
