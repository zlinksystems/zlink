/* SPDX-License-Identifier: MPL-2.0 */

#include "testutil.hpp"
#include "testutil_monitoring.hpp"
#include "testutil_unity.hpp"
#include "testutil_zmp_wire.hpp"

#if defined ZLINK_IOTHREAD_POLLER_USE_ASIO
#include <boost/asio.hpp>
#endif

#include <chrono>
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

void complete_pair_handshake_as_server (tcp_t::socket &socket_)
{
    read_zmp_frame (socket_);
    const std::vector<unsigned char> hello = test_zmp_wire::pair_hello_frame ();
    net::write (socket_, net::buffer (hello));
    const std::vector<unsigned char> ready = test_zmp_wire::pair_ready_frame ();
    net::write (socket_, net::buffer (ready));
    read_zmp_frame (socket_);
}

void run_single_connection_fin_reconnect_case (bool incomplete_frame_)
{
    void *client = test_context_socket (ZLINK_SOCKET_PAIR);
    TEST_ASSERT_NOT_NULL (client);
    const int reconnect_interval_ms = 25;
    TEST_ASSERT_SUCCESS_ERRNO (zlink_set_option (
      client, ZLINK_OPT_RECONNECT_IVL, &reconnect_interval_ms,
      sizeof (reconnect_interval_ms)));

    test_monitor_probe_t probe;
    void *monitor = open_test_monitor_probe (
      client, ZLINK_EVENT_CONNECTED | ZLINK_EVENT_CONNECTION_READY
                | ZLINK_EVENT_DISCONNECTED | ZLINK_EVENT_CONNECT_RETRIED,
      &probe);
    TEST_ASSERT_NOT_NULL (monitor);

    net::io_context io;
    tcp_t::acceptor acceptor (
      io, tcp_t::endpoint (net::ip::address_v4::loopback (), 0));
    const unsigned short port = acceptor.local_endpoint ().port ();
    const std::string endpoint = "tcp://127.0.0.1:" + std::to_string (port);
    TEST_ASSERT_EQUAL_INT (ZLINK_CONNECT_OK, zlink_connect (client, endpoint.c_str ()));

    tcp_t::socket first_peer (io);
    acceptor.accept (first_peer);
    complete_pair_handshake_as_server (first_peer);
    int ready_index = -1;
    TEST_ASSERT_TRUE (test_monitor_probe_wait_event_after (
      &probe, ZLINK_EVENT_CONNECTION_READY, 0, 5000, &ready_index));

    const unsigned char payload[] = {0x41};
    const std::vector<unsigned char> frame = test_zmp_wire::make_zmp_wire_frame (
      0, test_zmp_wire::zmp_kind_data, 0, payload, sizeof (payload));
    boost::system::error_code ignored;
    net::write (first_peer,
                net::buffer (frame.data (), incomplete_frame_ ? 5 : frame.size ()), ignored);
    TEST_ASSERT_FALSE (ignored);
    first_peer.shutdown (tcp_t::socket::shutdown_send, ignored);
    TEST_ASSERT_FALSE (ignored);

    int disconnected_index = -1;
    TEST_ASSERT_TRUE (test_monitor_probe_wait_event_after (
      &probe, ZLINK_EVENT_DISCONNECTED, ready_index + 1, 5000, &disconnected_index));
    TEST_ASSERT_EQUAL_UINT64 (
      ZLINK_DISCONNECT_TRANSPORT_ERROR,
      test_monitor_probe_record_at (&probe, disconnected_index).value);

    if (incomplete_frame_) {
        acceptor.non_blocking (true);
        const int event_count = test_monitor_probe_count (&probe);
        const auto deadline = std::chrono::steady_clock::now ()
                             + std::chrono::milliseconds (reconnect_interval_ms * 10);
        while (std::chrono::steady_clock::now () < deadline) {
            tcp_t::socket second_peer (io);
            boost::system::error_code accept_error;
            acceptor.accept (second_peer, accept_error);
            TEST_ASSERT_TRUE (accept_error == net::error::would_block
                              || accept_error == net::error::try_again);
            TEST_ASSERT_EQUAL_INT (event_count, test_monitor_probe_count (&probe));
            msleep (10);
        }
    } else {
        int retried_index = -1;
        TEST_ASSERT_TRUE (test_monitor_probe_wait_event_after (
          &probe, ZLINK_EVENT_CONNECT_RETRIED, disconnected_index + 1, 5000,
          &retried_index));
        tcp_t::socket second_peer (io);
        acceptor.accept (second_peer);
        boost::system::error_code ignored_second;
        second_peer.close (ignored_second);
    }

    boost::system::error_code ignored_first;
    first_peer.close (ignored_first);
    close_test_monitor_probe (&monitor, &probe);
    test_context_socket_close (client);
}

int wait_event_index (test_monitor_probe_t *probe_, uint64_t event_, int start_)
{
    int index = -1;
    TEST_ASSERT_TRUE (test_monitor_probe_wait_event_after (probe_, event_, start_, 5000, &index));
    return index;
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
    boost::system::error_code ignored;
    net::write (peer, net::buffer (frame.data (), 5), ignored);
    if (reset_) {
        peer.set_option (net::socket_base::linger (true, 0), ignored);
        peer.close (ignored);
    } else {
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

void test_ready_invalid_header_is_transport_error ()
{
    void *server = test_context_socket (ZLINK_SOCKET_PAIR);
    TEST_ASSERT_NOT_NULL (server);
    test_monitor_probe_t probe;
    void *monitor = open_test_monitor_probe (
      server, ZLINK_EVENT_CONNECTION_READY | ZLINK_EVENT_DISCONNECTED, &probe);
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
    const int ready = wait_event_index (&probe, ZLINK_EVENT_CONNECTION_READY, 0);
    const unsigned char bad_header[] = {0, 1, 0, 0, 0, 0, 0, 0};
    net::write (peer, net::buffer (bad_header));
    const int disconnected = wait_event_index (&probe, ZLINK_EVENT_DISCONNECTED, ready + 1);
    TEST_ASSERT_EQUAL_UINT64 (
      ZLINK_DISCONNECT_TRANSPORT_ERROR,
      test_monitor_probe_record_at (&probe, disconnected).value);
    boost::system::error_code ignored;
    peer.close (ignored);
    close_test_monitor_probe (&monitor, &probe);
    test_context_socket_close (server);
}

void test_incomplete_handshake_emits_no_detail_and_reason_3 ()
{
    void *server = test_context_socket (ZLINK_SOCKET_PAIR);
    TEST_ASSERT_NOT_NULL (server);
    test_monitor_probe_t probe;
    void *monitor = open_test_monitor_probe (
      server, ZLINK_EVENT_DISCONNECTED | ZLINK_EVENT_HANDSHAKE_FAILED_NO_DETAIL, &probe);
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
    const std::vector<unsigned char> hello = test_zmp_wire::pair_hello_frame ();
    net::write (peer, net::buffer (hello.data (), 3));
    boost::system::error_code ignored;
    peer.shutdown (tcp_t::socket::shutdown_send, ignored);

    const int handshake_failed = wait_event_index (&probe, ZLINK_EVENT_HANDSHAKE_FAILED_NO_DETAIL, 0);
    const int disconnected = wait_event_index (&probe, ZLINK_EVENT_DISCONNECTED, handshake_failed + 1);
    TEST_ASSERT_EQUAL_UINT64 (
      ZLINK_DISCONNECT_HANDSHAKE_FAILED, test_monitor_probe_record_at (&probe, disconnected).value);
    peer.close (ignored);
    close_test_monitor_probe (&monitor, &probe);
    test_context_socket_close (server);
}

void test_incomplete_frame_after_ready_reconnects_active_intent ()
{
    void *client = test_context_socket (ZLINK_SOCKET_PAIR);
    TEST_ASSERT_NOT_NULL (client);
    test_monitor_probe_t probe;
    void *monitor = open_test_monitor_probe (
      client, ZLINK_EVENT_CONNECTED | ZLINK_EVENT_CONNECTION_READY | ZLINK_EVENT_DISCONNECTED
                | ZLINK_EVENT_CONNECT_RETRIED,
      &probe);
    TEST_ASSERT_NOT_NULL (monitor);

    net::io_context io;
    tcp_t::acceptor acceptor (
      io, tcp_t::endpoint (net::ip::address_v4::loopback (), 0));
    const unsigned short port = acceptor.local_endpoint ().port ();
    const std::string endpoint = "tcp://127.0.0.1:" + std::to_string (port);
    TEST_ASSERT_EQUAL_INT (ZLINK_CONNECT_OK, zlink_connect (client, endpoint.c_str ()));

    tcp_t::socket first_peer (io);
    acceptor.accept (first_peer);
    complete_pair_handshake_as_server (first_peer);
    const int first_ready = wait_event_index (&probe, ZLINK_EVENT_CONNECTION_READY, 0);

    const unsigned char payload[] = {0x41, 0x42, 0x43, 0x44};
    const std::vector<unsigned char> frame = test_zmp_wire::make_zmp_wire_frame (
      0, test_zmp_wire::zmp_kind_data, 0, payload, sizeof (payload));
    net::write (first_peer, net::buffer (frame.data (), 5));
    boost::system::error_code ignored;
    first_peer.shutdown (tcp_t::socket::shutdown_send, ignored);
    const int first_disconnected = wait_event_index (&probe, ZLINK_EVENT_DISCONNECTED, first_ready + 1);
    TEST_ASSERT_EQUAL_UINT64 (
      ZLINK_DISCONNECT_TRANSPORT_ERROR,
      test_monitor_probe_record_at (&probe, first_disconnected).value);

    wait_event_index (&probe, ZLINK_EVENT_CONNECTED, first_disconnected + 1);
    tcp_t::socket second_peer (io);
    acceptor.accept (second_peer);
    complete_pair_handshake_as_server (second_peer);
    const int second_ready = wait_event_index (&probe, ZLINK_EVENT_CONNECTION_READY, first_ready + 1);
    TEST_ASSERT_TRUE (second_ready > first_ready);

    boost::system::error_code ignored_second;
    second_peer.close (ignored_second);
    first_peer.close (ignored_second);
    close_test_monitor_probe (&monitor, &probe);
    test_context_socket_close (client);
}

void test_single_connection_incomplete_frame_does_not_reconnect ()
{
    run_single_connection_fin_reconnect_case (true);
}

void test_single_connection_frame_boundary_fin_reconnects ()
{
    run_single_connection_fin_reconnect_case (false);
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
    RUN_TEST (test_ready_invalid_header_is_transport_error);
    RUN_TEST (test_incomplete_handshake_emits_no_detail_and_reason_3);
    RUN_TEST (test_incomplete_frame_after_ready_reconnects_active_intent);
    RUN_TEST (test_single_connection_incomplete_frame_does_not_reconnect);
    RUN_TEST (test_single_connection_frame_boundary_fin_reconnects);
#endif
    return UNITY_END ();
}
