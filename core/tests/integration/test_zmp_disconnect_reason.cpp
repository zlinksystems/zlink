/* SPDX-License-Identifier: MPL-2.0 */

#include "testutil.hpp"
#include "testutil_monitoring.hpp"
#include "testutil_unity.hpp"
#include "testutil_zmp_wire.hpp"

#if defined ZLINK_IOTHREAD_POLLER_USE_ASIO
#include <boost/asio.hpp>
#endif

#include <chrono>
#include <cstdlib>
#include <cstring>
#include <string>
#include <thread>
#include <vector>

SETUP_TEARDOWN_TESTCONTEXT

#if defined ZLINK_IOTHREAD_POLLER_USE_ASIO
namespace
{
namespace net = boost::asio;
typedef net::ip::tcp tcp_t;

void read_zmp_frame (tcp_t::socket &socket_, std::vector<unsigned char> *body_out_ = NULL)
{
    unsigned char header[test_zmp_wire::zmp_header_size];
    net::read (socket_, net::buffer (header));
    const size_t body_size = test_zmp_wire::get_uint32 (&header[4]);
    std::vector<unsigned char> ignored_body;
    std::vector<unsigned char> &body = body_out_ ? *body_out_ : ignored_body;
    body.resize (body_size);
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

void run_single_connection_fin_case (bool incomplete_frame_, int reconnect_interval_ms_)
{
    void *client = test_context_socket (ZLINK_SOCKET_PAIR);
    TEST_ASSERT_NOT_NULL (client);
    TEST_ASSERT_SUCCESS_ERRNO (zlink_set_option (
      client, ZLINK_OPT_RECONNECT_IVL, &reconnect_interval_ms_,
      sizeof (reconnect_interval_ms_)));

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

    if (reconnect_interval_ms_ < 0) {
        acceptor.non_blocking (true);
        const int event_count = test_monitor_probe_count (&probe);
        const auto deadline = std::chrono::steady_clock::now ()
                             + std::chrono::milliseconds (250);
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
        complete_pair_handshake_as_server (second_peer);
        int second_connected = -1;
        TEST_ASSERT_TRUE (test_monitor_probe_wait_event_after (
          &probe, ZLINK_EVENT_CONNECTED, retried_index + 1, 5000, &second_connected));
        int second_ready = -1;
        TEST_ASSERT_TRUE (test_monitor_probe_wait_event_after (
          &probe, ZLINK_EVENT_CONNECTION_READY, second_connected + 1, 5000,
          &second_ready));
        TEST_ASSERT_TRUE (second_ready > second_connected);
        boost::system::error_code ignored_second;
        second_peer.close (ignored_second);
    }

    boost::system::error_code ignored_first;
    first_peer.close (ignored_first);
    close_test_monitor_probe (&monitor, &probe);
    test_context_socket_close (client);
}

void test_connection_state_case_1 ()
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
                | ZLINK_EVENT_DISCONNECTED | ZLINK_EVENT_CONNECT_RETRIED
                | ZLINK_EVENT_HANDSHAKE_FAILED_PROTOCOL,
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
    read_zmp_frame (first_peer);
    // Keep the declared body length valid so the ZMP HELLO parser reports the
    // malformed magic and emits HANDSHAKE_FAILED_PROTOCOL.
    const unsigned char invalid_hello[] = {0, 1, 2, 0, 0, 0, 0, 3, 0, 0, 0};
    boost::system::error_code ignored;
    net::write (first_peer, net::buffer (invalid_hello), ignored);
    const bool wrote_invalid_hello = !ignored;

    int protocol_failed = -1;
    const bool got_protocol_failure =
      wrote_invalid_hello
      && test_monitor_probe_wait_event_after (
        &probe, ZLINK_EVENT_HANDSHAKE_FAILED_PROTOCOL, 0, 5000, &protocol_failed);
    int retried = -1;
    const bool got_retry =
      got_protocol_failure
      && test_monitor_probe_wait_event_after (
        &probe, ZLINK_EVENT_CONNECT_RETRIED, protocol_failed + 1, 5000, &retried);

    tcp_t::socket second_peer (io);
    bool accepted_second_peer = false;
    bool completed_second_handshake = false;
    int connected = -1;
    int ready = -1;
    bool got_connected = false;
    bool got_ready = false;
    if (got_retry) {
        acceptor.accept (second_peer);
        accepted_second_peer = true;
        complete_pair_handshake_as_server (second_peer);
        completed_second_handshake = true;
        got_connected = test_monitor_probe_wait_event_after (
          &probe, ZLINK_EVENT_CONNECTED, retried + 1, 5000, &connected);
        got_ready = got_connected
                    && test_monitor_probe_wait_event_after (
                      &probe, ZLINK_EVENT_CONNECTION_READY, connected + 1, 5000, &ready);
    }

    first_peer.close (ignored);
    if (accepted_second_peer)
        second_peer.close (ignored);
    close_test_monitor_probe (&monitor, &probe);
    test_context_socket_close_zero_linger (client);

    TEST_ASSERT_TRUE (wrote_invalid_hello);
    TEST_ASSERT_TRUE (got_protocol_failure);
    TEST_ASSERT_TRUE (got_retry);
    TEST_ASSERT_TRUE (completed_second_handshake);
    TEST_ASSERT_TRUE (got_connected);
    TEST_ASSERT_TRUE (got_ready);
    TEST_ASSERT_TRUE (ready > connected);
}

void test_context_termination_with_pending_output_finishes_after_protocol_error ()
{
    void *ctx = zlink_ctx_new ();
    TEST_ASSERT_NOT_NULL (ctx);
    void *client = zlink_socket (ctx, ZLINK_SOCKET_PAIR);
    TEST_ASSERT_NOT_NULL (client);
    const int infinite_linger = -1;
    const uint64_t send_hwm = 1;
    TEST_ASSERT_SUCCESS_ERRNO (zlink_set_option (
      client, ZLINK_OPT_LINGER, &infinite_linger, sizeof (infinite_linger)));
    TEST_ASSERT_SUCCESS_ERRNO (zlink_set_option (
      client, ZLINK_OPT_SNDHWM, &send_hwm, sizeof (send_hwm)));

    net::io_context io;
    tcp_t::acceptor acceptor (
      io, tcp_t::endpoint (net::ip::address_v4::loopback (), 0));
    const unsigned short port = acceptor.local_endpoint ().port ();
    const std::string endpoint = "tcp://127.0.0.1:" + std::to_string (port);
    TEST_ASSERT_EQUAL_INT (ZLINK_CONNECT_OK, zlink_connect (client, endpoint.c_str ()));

    tcp_t::socket peer (io);
    acceptor.accept (peer);
    boost::system::error_code option_error;
    peer.set_option (net::socket_base::receive_buffer_size (1024), option_error);
    TEST_ASSERT_FALSE (option_error);
    complete_pair_handshake_as_server (peer);

    zlink_msg_t pending;
    const size_t pending_size = 8u * 1024u * 1024u;
    TEST_ASSERT_SUCCESS_ERRNO (zlink_msg_init_size (&pending, pending_size));
    memset (zlink_msg_data (&pending), 'p', pending_size);
    TEST_ASSERT_EQUAL_INT (
      ZLINK_SUBMIT_OK,
      zlink_send (client, &pending, 1, ZLINK_SEND_FLAGS_NONE, NULL, NULL));
    TEST_ASSERT_SUCCESS_ERRNO (zlink_msg_close (&pending));

    const zlink_close_result_t close_result = zlink_close (client);
    const unsigned char invalid_header[] = {0, 1, 0, 0, 0, 0, 0, 0};
    boost::system::error_code write_error;
    net::write (peer, net::buffer (invalid_header), write_error);
    const bool protocol_error_sent = !write_error;

    boost::system::error_code ignored;
    peer.close (ignored);
    const zlink_close_result_t term_result = zlink_ctx_term (ctx);
    TEST_ASSERT_EQUAL_INT (ZLINK_CLOSE_OK, close_result);
    TEST_ASSERT_TRUE (protocol_error_sent);
    TEST_ASSERT_EQUAL_INT (ZLINK_CLOSE_OK, term_result);
}

void test_context_termination_with_pending_output_finishes_after_reset ()
{
    void *ctx = zlink_ctx_new ();
    TEST_ASSERT_NOT_NULL (ctx);
    void *client = zlink_socket (ctx, ZLINK_SOCKET_PAIR);
    TEST_ASSERT_NOT_NULL (client);
    const int infinite_linger = -1;
    const int reconnect_interval_ms = 25;
    const uint64_t send_hwm = 1;
    TEST_ASSERT_SUCCESS_ERRNO (zlink_set_option (
      client, ZLINK_OPT_LINGER, &infinite_linger, sizeof (infinite_linger)));
    TEST_ASSERT_SUCCESS_ERRNO (zlink_set_option (
      client, ZLINK_OPT_RECONNECT_IVL, &reconnect_interval_ms,
      sizeof (reconnect_interval_ms)));
    TEST_ASSERT_SUCCESS_ERRNO (zlink_set_option (
      client, ZLINK_OPT_SNDHWM, &send_hwm, sizeof (send_hwm)));

    net::io_context io;
    tcp_t::acceptor acceptor (
      io, tcp_t::endpoint (net::ip::address_v4::loopback (), 0));
    const unsigned short port = acceptor.local_endpoint ().port ();
    const std::string endpoint = "tcp://127.0.0.1:" + std::to_string (port);
    TEST_ASSERT_EQUAL_INT (ZLINK_CONNECT_OK, zlink_connect (client, endpoint.c_str ()));

    tcp_t::socket first_peer (io);
    acceptor.accept (first_peer);
    boost::system::error_code ignored;
    first_peer.set_option (net::socket_base::receive_buffer_size (1024), ignored);
    TEST_ASSERT_FALSE (ignored);
    complete_pair_handshake_as_server (first_peer);

    zlink_msg_t pending;
    const size_t pending_size = 8u * 1024u * 1024u;
    TEST_ASSERT_SUCCESS_ERRNO (zlink_msg_init_size (&pending, pending_size));
    memset (zlink_msg_data (&pending), 'r', pending_size);
    TEST_ASSERT_EQUAL_INT (
      ZLINK_SUBMIT_OK,
      zlink_send (client, &pending, 1, ZLINK_SEND_FLAGS_NONE, NULL, NULL));
    TEST_ASSERT_SUCCESS_ERRNO (zlink_msg_close (&pending));

    const zlink_close_result_t close_result = zlink_close (client);
    boost::system::error_code reset_error;
    first_peer.set_option (tcp_t::socket::linger (true, 0), reset_error);
    boost::system::error_code reset_close_error;
    first_peer.close (reset_close_error);
    const zlink_close_result_t term_result = zlink_ctx_term (ctx);
    TEST_ASSERT_EQUAL_INT (ZLINK_CLOSE_OK, close_result);
    TEST_ASSERT_FALSE (reset_error);
    TEST_ASSERT_FALSE (reset_close_error);
    TEST_ASSERT_EQUAL_INT (ZLINK_CLOSE_OK, term_result);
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

void test_ready_oversize_application_header_is_message_too_large ()
{
    void *server = test_context_socket (ZLINK_SOCKET_PAIR);
    TEST_ASSERT_NOT_NULL (server);
    const int64_t max_message_size = 10;
    TEST_ASSERT_EQUAL_INT (
      ZLINK_CONFIG_OK,
      zlink_set_option (server, ZLINK_OPT_MAXMSGSIZE, &max_message_size,
                        sizeof (max_message_size)));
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
    int ready = -1;
    TEST_ASSERT_TRUE (test_monitor_probe_wait_event_after (
      &probe, ZLINK_EVENT_CONNECTION_READY, 0, 5000, &ready));

    const unsigned char queued_payload[] = {0x41};
    const std::vector<unsigned char> queued = test_zmp_wire::make_zmp_wire_frame (
      0, test_zmp_wire::zmp_kind_data, 0, queued_payload, sizeof (queued_payload));
    net::write (peer, net::buffer (queued));
    const unsigned char payload[11] = {};
    const std::vector<unsigned char> frame = test_zmp_wire::make_zmp_wire_frame (
      0, test_zmp_wire::zmp_kind_data, 0, payload, sizeof (payload));
    net::write (peer, net::buffer (frame.data (), test_zmp_wire::zmp_header_size));
    const zlink_monitor_event_t disconnected = wait_disconnect (&probe, ready + 1);
    TEST_ASSERT_EQUAL_UINT64 (ZLINK_DISCONNECT_MESSAGE_TOO_LARGE,
                              disconnected.value);
    boost::system::error_code ignored;
    peer.close (ignored);
    close_test_monitor_probe (&monitor, &probe);
    test_context_socket_close (server);
}

void test_ready_oversize_control_header_is_transport_error ()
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
    int ready = -1;
    TEST_ASSERT_TRUE (test_monitor_probe_wait_event_after (
      &probe, ZLINK_EVENT_CONNECTION_READY, 0, 5000, &ready));

    const unsigned char payload[4097] = {};
    const std::vector<unsigned char> frame = test_zmp_wire::make_zmp_wire_frame (
      test_zmp_wire::zmp_flag_control, test_zmp_wire::zmp_kind_data, 0,
      payload, sizeof (payload));
    net::write (peer, net::buffer (frame.data (), test_zmp_wire::zmp_header_size));
    const zlink_monitor_event_t disconnected = wait_disconnect (&probe, ready + 1);
    TEST_ASSERT_EQUAL_UINT64 (ZLINK_DISCONNECT_TRANSPORT_ERROR,
                              disconnected.value);
    boost::system::error_code ignored;
    peer.close (ignored);
    close_test_monitor_probe (&monitor, &probe);
    test_context_socket_close (server);
}

void test_wire_record_charge_boundary_then_one_byte_over ()
{
    void *server = test_context_socket (ZLINK_SOCKET_PAIR);
    TEST_ASSERT_NOT_NULL (server);
    const int64_t max_message_size = 4096;
    TEST_ASSERT_EQUAL_INT (
      ZLINK_CONFIG_OK,
      zlink_set_option (server, ZLINK_OPT_MAXMSGSIZE, &max_message_size,
                        sizeof (max_message_size)));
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
    int ready = -1;
    TEST_ASSERT_TRUE (test_monitor_probe_wait_event_after (
      &probe, ZLINK_EVENT_CONNECTION_READY, 0, 5000, &ready));

    zlink_monitor_status_t status = {};
    status.abi_version = ZLINK_MONITOR_STATUS_ABI_VERSION;
    status.struct_size = sizeof (status);
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, zlink_monitor_status (monitor, &status));
    const uint64_t frame_charge = status.minimum_core_message_charge_bytes;
    TEST_ASSERT_TRUE (frame_charge > 0);
    const uint64_t record_charge_limit =
      static_cast<uint64_t> (max_message_size) + 1048576;
    const size_t frame_count = static_cast<size_t> (record_charge_limit / frame_charge);
    const size_t payload_size = static_cast<size_t> (record_charge_limit % frame_charge);
    TEST_ASSERT_TRUE (frame_count > 0);
    TEST_ASSERT_TRUE (payload_size + 1 <= static_cast<size_t> (max_message_size));

    const auto make_boundary_record = [&] (size_t final_payload_size_) {
        std::vector<unsigned char> wire;
        const std::vector<unsigned char> final_payload (final_payload_size_, 0x5a);
        for (size_t i = 0; i < frame_count; ++i) {
            const bool final = i + 1 == frame_count;
            std::vector<unsigned char> frame = test_zmp_wire::make_zmp_wire_frame (
              final ? 0 : test_zmp_wire::zmp_flag_more,
              test_zmp_wire::zmp_kind_data, 0,
              final && !final_payload.empty () ? final_payload.data () : NULL,
              final ? final_payload_size_ : 0);
            test_zmp_wire::append_wire_frame (&wire, frame);
        }
        return wire;
    };
    const std::vector<unsigned char> exact = make_boundary_record (payload_size);
    net::write (peer, net::buffer (exact));
    std::vector<zlink_msg_t> parts (frame_count);
    size_t received_count = 0;
    TEST_ASSERT_EQUAL_INT (ZLINK_RECV_OK,
                           zlink_recv (server, NULL, parts.data (), parts.size (),
                                       &received_count, ZLINK_RECV_FLAGS_NONE));
    TEST_ASSERT_EQUAL_UINT64 (frame_count, received_count);
    TEST_ASSERT_EQUAL_UINT64 (payload_size,
                              zlink_msg_size (&parts[received_count - 1]));
    zlink_multipart_close (parts.data (), received_count);

    const std::vector<unsigned char> oversized =
      make_boundary_record (payload_size + 1);
    net::write (peer, net::buffer (oversized));
    const zlink_monitor_event_t disconnected = wait_disconnect (&probe, ready + 1);
    TEST_ASSERT_EQUAL_UINT64 (ZLINK_DISCONNECT_MESSAGE_TOO_LARGE,
                              disconnected.value);
    boost::system::error_code ignored;
    peer.close (ignored);
    close_test_monitor_probe (&monitor, &probe);
    test_context_socket_close (server);
}

void test_receive_hwm_shrink_preserves_open_multipart_after_previous_recv ()
{
    void *server = test_context_socket (ZLINK_SOCKET_PAIR);
    TEST_ASSERT_NOT_NULL (server);
    const uint64_t initial_hwm = 2 * 1024 * 1024;
    const uint64_t reduced_hwm = 128;
    const int64_t max_message_size = 2 * 1024 * 1024;
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK,
                           zlink_set_option (server, ZLINK_OPT_RCVHWM,
                                             &initial_hwm, sizeof (initial_hwm)));
    TEST_ASSERT_EQUAL_INT (
      ZLINK_CONFIG_OK,
      zlink_set_option (server, ZLINK_OPT_MAXMSGSIZE, &max_message_size,
                        sizeof (max_message_size)));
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
    int ready = -1;
    TEST_ASSERT_TRUE (test_monitor_probe_wait_event_after (
      &probe, ZLINK_EVENT_CONNECTION_READY, 0, 5000, &ready));

    const unsigned char prior_payload[] = {0x50};
    std::vector<unsigned char> prior = test_zmp_wire::make_zmp_wire_frame (
      0, test_zmp_wire::zmp_kind_data, 0, prior_payload, sizeof (prior_payload));
    const std::vector<unsigned char> middle_payload (256 * 1024, 0x4d);
    const std::vector<unsigned char> middle = test_zmp_wire::make_zmp_wire_frame (
      test_zmp_wire::zmp_flag_more, test_zmp_wire::zmp_kind_data, 0,
      middle_payload.data (), middle_payload.size ());
    std::vector<unsigned char> prefix = prior;
    test_zmp_wire::append_wire_frame (&prefix, middle);
    net::write (peer, net::buffer (prefix));

    zlink_monitor_status_t status = {};
    status.abi_version = ZLINK_MONITOR_STATUS_ABI_VERSION;
    status.struct_size = sizeof (status);
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, zlink_monitor_status (monitor, &status));
    const std::chrono::steady_clock::time_point partial_frame_deadline =
      std::chrono::steady_clock::now () + std::chrono::seconds (5);
    while (read_auto_hwm_budget_snapshot (get_test_context ()).provisional_accounted_bytes
             < middle_payload.size () + status.minimum_core_message_charge_bytes) {
        TEST_ASSERT_TRUE (std::chrono::steady_clock::now () < partial_frame_deadline);
        std::this_thread::yield ();
    }
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK,
                           zlink_set_option (server, ZLINK_OPT_RCVHWM,
                                             &reduced_hwm, sizeof (reduced_hwm)));

    const std::vector<unsigned char> second_middle_payload (256 * 1024, 0x53);
    const std::vector<unsigned char> second_middle = test_zmp_wire::make_zmp_wire_frame (
      test_zmp_wire::zmp_flag_more, test_zmp_wire::zmp_kind_data, 0,
      second_middle_payload.data (), second_middle_payload.size ());
    const std::vector<unsigned char> final_payload (256 * 1024, 0x46);
    const std::vector<unsigned char> final = test_zmp_wire::make_zmp_wire_frame (
      0, test_zmp_wire::zmp_kind_data, 0,
      final_payload.data (), final_payload.size ());
    std::vector<unsigned char> tail = second_middle;
    test_zmp_wire::append_wire_frame (&tail, final);
    boost::system::error_code write_error;
    net::write (peer, net::buffer (tail), write_error);

    zlink_msg_t prior_out[1];
    size_t prior_count = 0;
    TEST_ASSERT_EQUAL_INT (ZLINK_RECV_OK,
                           zlink_recv (server, NULL, prior_out, 1, &prior_count,
                                       ZLINK_RECV_FLAGS_NONE));
    TEST_ASSERT_EQUAL_UINT64 (1, prior_count);
    TEST_ASSERT_EQUAL_UINT64 (sizeof (prior_payload), zlink_msg_size (&prior_out[0]));
    zlink_multipart_close (prior_out, prior_count);

    zlink_msg_t multipart_out[3];
    size_t multipart_count = 0;
    zlink_recv_result_t multipart_result = ZLINK_RECV_NO_DATA;
    for (size_t attempt = 0; attempt < 100000
         && multipart_result == ZLINK_RECV_NO_DATA; ++attempt) {
        multipart_result = zlink_recv (server, NULL, multipart_out, 3,
                                       &multipart_count,
                                       ZLINK_RECV_FLAGS_DONTWAIT);
        if (multipart_result == ZLINK_RECV_NO_DATA)
            std::this_thread::yield ();
    }
    TEST_ASSERT_EQUAL_INT (ZLINK_RECV_OK, multipart_result);
    TEST_ASSERT_EQUAL_UINT64 (3, multipart_count);
    TEST_ASSERT_EQUAL_UINT64 (middle_payload.size (),
                              zlink_msg_size (&multipart_out[0]));
    TEST_ASSERT_EQUAL_UINT64 (second_middle_payload.size (),
                              zlink_msg_size (&multipart_out[1]));
    TEST_ASSERT_EQUAL_UINT64 (final_payload.size (),
                              zlink_msg_size (&multipart_out[2]));
    zlink_multipart_close (multipart_out, multipart_count);
    close_test_monitor_probe (&monitor, &probe);
    test_context_socket_close (server);
}

void test_record_charge_limit_rejects_empty_frames_after_queued_message ()
{
    void *server = test_context_socket (ZLINK_SOCKET_PAIR);
    TEST_ASSERT_NOT_NULL (server);
    // Keep the preceding record queued without stopping at the receive HWM
    // before the decoder reaches the first excessive header.
    const uint64_t initial_hwm = 2 * 1024 * 1024;
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK,
                           zlink_set_option (server, ZLINK_OPT_RCVHWM,
                                             &initial_hwm, sizeof (initial_hwm)));
    const int64_t max_message_size = 1;
    TEST_ASSERT_EQUAL_INT (
      ZLINK_CONFIG_OK,
      zlink_set_option (server, ZLINK_OPT_MAXMSGSIZE, &max_message_size,
                        sizeof (max_message_size)));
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
    int ready = -1;
    TEST_ASSERT_TRUE (test_monitor_probe_wait_event_after (
      &probe, ZLINK_EVENT_CONNECTION_READY, 0, 5000, &ready));

    const unsigned char payload[] = {0x41};
    const std::vector<unsigned char> first = test_zmp_wire::make_zmp_wire_frame (
      0, test_zmp_wire::zmp_kind_data, 0, payload, sizeof (payload));
    net::write (peer, net::buffer (first));
    std::vector<unsigned char> empty_more;
    const std::vector<unsigned char> empty_frame = test_zmp_wire::make_zmp_wire_frame (
      test_zmp_wire::zmp_flag_more, test_zmp_wire::zmp_kind_data, 0, NULL, 0);
    for (size_t i = 0; i < 50000; ++i)
        empty_more.insert (empty_more.end (), empty_frame.begin (), empty_frame.end ());
    boost::system::error_code write_error;
    net::write (peer, net::buffer (empty_more), write_error);

    const zlink_monitor_event_t disconnected = wait_disconnect (&probe, ready + 1);
    TEST_ASSERT_EQUAL_UINT64 (ZLINK_DISCONNECT_MESSAGE_TOO_LARGE,
                              disconnected.value);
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

void test_connection_state_case_2 ()
{
    run_single_connection_fin_case (true, 25);
}

void test_connection_state_case_3 ()
{
    run_single_connection_fin_case (false, 25);
}

void test_connection_state_case_4 ()
{
    run_single_connection_fin_case (true, -1);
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
    RUN_TEST (test_ready_oversize_application_header_is_message_too_large);
    RUN_TEST (test_ready_oversize_control_header_is_transport_error);
    RUN_TEST (test_wire_record_charge_boundary_then_one_byte_over);
    RUN_TEST (test_receive_hwm_shrink_preserves_open_multipart_after_previous_recv);
    RUN_TEST (test_record_charge_limit_rejects_empty_frames_after_queued_message);
    RUN_TEST (test_incomplete_handshake_emits_no_detail_and_reason_3);
    RUN_TEST (test_incomplete_frame_after_ready_reconnects_active_intent);
    RUN_TEST (test_connection_state_case_2);
    RUN_TEST (test_connection_state_case_3);
    RUN_TEST (test_connection_state_case_4);
    RUN_TEST (test_connection_state_case_1);
    RUN_TEST (test_context_termination_with_pending_output_finishes_after_protocol_error);
    RUN_TEST (test_context_termination_with_pending_output_finishes_after_reset);
#endif
    return UNITY_END ();
}
