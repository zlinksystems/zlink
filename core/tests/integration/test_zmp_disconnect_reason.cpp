/* SPDX-License-Identifier: MPL-2.0 */

#include "testutil.hpp"
#include "testutil_monitoring.hpp"
#include "testutil_unity.hpp"
#include "testutil_zmp_wire.hpp"

#if defined ZLINK_IOTHREAD_POLLER_USE_ASIO
#include <boost/asio.hpp>
#endif

#include <string>
#include <vector>

SETUP_TEARDOWN_TESTCONTEXT

#if defined ZLINK_IOTHREAD_POLLER_USE_ASIO
namespace
{
namespace net = boost::asio;
typedef net::ip::tcp tcp_t;

void read_zmp_frame (tcp_t::socket &socket_)
{
    unsigned char header[test_zmp_wire::zmp_header_size];
    net::read (socket_, net::buffer (header));
    const size_t body_size = test_zmp_wire::get_uint32 (&header[4]);
    std::vector<unsigned char> body (body_size);
    if (!body.empty ())
        net::read (socket_, net::buffer (body));
}

void complete_pair_handshake (tcp_t::socket &socket_)
{
    const std::vector<unsigned char> hello = test_zmp_wire::pair_hello_frame ();
    net::write (socket_, net::buffer (hello));
    read_zmp_frame (socket_);
    const std::vector<unsigned char> ready = test_zmp_wire::pair_ready_frame ();
    net::write (socket_, net::buffer (ready));
    read_zmp_frame (socket_);
}

zlink_monitor_event_t wait_disconnect (test_monitor_probe_t *probe_, int start_)
{
    int index = -1;
    TEST_ASSERT_TRUE (test_monitor_probe_wait_event_after (
      probe_, ZLINK_EVENT_DISCONNECTED, start_, 5000, &index));
    return test_monitor_probe_record_at (probe_, index);
}

zlink_monitor_event_t disconnect_after_partial_frame (bool reset_)
{
    void *server = test_context_socket (ZLINK_SOCKET_PAIR);
    TEST_ASSERT_NOT_NULL (server);
    test_monitor_probe_t probe;
    void *monitor = open_test_monitor_probe (server, ZLINK_EVENT_CONNECTION_READY
                                                           | ZLINK_EVENT_DISCONNECTED
                                                           | ZLINK_EVENT_HANDSHAKE_FAILED_PROTOCOL,
                                             &probe);
    TEST_ASSERT_NOT_NULL (monitor);
    TEST_ASSERT_SUCCESS_ERRNO (zlink_bind (server, "tcp://127.0.0.1:*"));
    char endpoint[MAX_SOCKET_STRING];
    size_t endpoint_size = sizeof (endpoint);
    TEST_ASSERT_SUCCESS_ERRNO (
      zlink_get_option (server, ZLINK_OPT_LAST_ENDPOINT, endpoint, &endpoint_size));
    unsigned int port = 0;
    TEST_ASSERT_EQUAL_INT (1, sscanf (endpoint, "tcp://127.0.0.1:%u", &port));

    net::io_context io;
    tcp_t::socket peer (io);
    peer.connect (tcp_t::endpoint (net::ip::address_v4::loopback (), port));
    complete_pair_handshake (peer);
    int ready_index = -1;
    TEST_ASSERT_TRUE (test_monitor_probe_wait_event_after (
      &probe, ZLINK_EVENT_CONNECTION_READY, 0, 5000, &ready_index));

    const unsigned char payload[] = {0x41, 0x42, 0x43, 0x44};
    const std::vector<unsigned char> frame = test_zmp_wire::make_zmp_wire_frame (
      0, test_zmp_wire::zmp_kind_data, 0, payload, sizeof (payload));
    net::write (peer, net::buffer (frame.data (), 5));
    if (reset_) {
        boost::system::error_code ignored;
        peer.set_option (net::socket_base::linger (true, 0), ignored);
        peer.close (ignored);
    } else {
        boost::system::error_code ignored;
        peer.shutdown (tcp_t::socket::shutdown_send, ignored);
    }

    const zlink_monitor_event_t disconnected = wait_disconnect (&probe, ready_index + 1);
    close_test_monitor_probe (&monitor, &probe);
    test_context_socket_close (server);
    return disconnected;
}

void test_ready_connection_rst_during_partial_frame_is_transport_error ()
{
    const zlink_monitor_event_t event = disconnect_after_partial_frame (true);
    TEST_ASSERT_EQUAL_UINT64 (ZLINK_DISCONNECT_TRANSPORT_ERROR, event.value);
}

void test_ready_connection_fin_during_partial_frame_is_transport_error ()
{
    const zlink_monitor_event_t event = disconnect_after_partial_frame (false);
    TEST_ASSERT_EQUAL_UINT64 (ZLINK_DISCONNECT_TRANSPORT_ERROR, event.value);
}

void test_bad_handshake_header_is_handshake_failed ()
{
    void *server = test_context_socket (ZLINK_SOCKET_PAIR);
    TEST_ASSERT_NOT_NULL (server);
    test_monitor_probe_t probe;
    void *monitor = open_test_monitor_probe (
      server, ZLINK_EVENT_DISCONNECTED | ZLINK_EVENT_HANDSHAKE_FAILED_PROTOCOL, &probe);
    TEST_ASSERT_NOT_NULL (monitor);
    TEST_ASSERT_SUCCESS_ERRNO (zlink_bind (server, "tcp://127.0.0.1:*"));
    char endpoint[MAX_SOCKET_STRING];
    size_t endpoint_size = sizeof (endpoint);
    TEST_ASSERT_SUCCESS_ERRNO (
      zlink_get_option (server, ZLINK_OPT_LAST_ENDPOINT, endpoint, &endpoint_size));
    unsigned int port = 0;
    TEST_ASSERT_EQUAL_INT (1, sscanf (endpoint, "tcp://127.0.0.1:%u", &port));

    net::io_context io;
    tcp_t::socket peer (io);
    peer.connect (tcp_t::endpoint (net::ip::address_v4::loopback (), port));
    const unsigned char bad_header[] = {0, 1, 0, 0, 0, 0, 0, 0};
    net::write (peer, net::buffer (bad_header));
    const zlink_monitor_event_t disconnected = wait_disconnect (&probe, 0);
    TEST_ASSERT_EQUAL_UINT64 (ZLINK_DISCONNECT_HANDSHAKE_FAILED, disconnected.value);
    boost::system::error_code ignored;
    peer.close (ignored);
    close_test_monitor_probe (&monitor, &probe);
    test_context_socket_close (server);
}
}
#endif

int main (int argc, char **argv)
{
    (void) argc;
    (void) argv;
    setup_test_environment ();
    UNITY_BEGIN ();
#if defined ZLINK_IOTHREAD_POLLER_USE_ASIO
    RUN_TEST (test_ready_connection_rst_during_partial_frame_is_transport_error);
    RUN_TEST (test_ready_connection_fin_during_partial_frame_is_transport_error);
    RUN_TEST (test_bad_handshake_header_is_handshake_failed);
#endif
    return UNITY_END ();
}
