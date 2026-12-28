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
#include <future>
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

void test_single_connection_bad_hello_retries_to_ready ()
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
    const unsigned char invalid_hello[] = {0, 1, 2, 0, 0, 0, 3, 0, 0, 0};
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

void test_close_with_pending_output_finishes_after_protocol_error ()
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

    std::promise<zlink_close_result_t> close_result;
    std::future<zlink_close_result_t> close_future = close_result.get_future ();
    std::thread close_thread ([client, &close_result] () {
        close_result.set_value (zlink_close (client));
    });
    const bool close_waited_for_pending_output =
      close_future.wait_for (std::chrono::milliseconds (100))
      == std::future_status::timeout;
    const unsigned char invalid_header[] = {0, 1, 0, 0, 0, 0, 0, 0};
    boost::system::error_code write_error;
    net::write (peer, net::buffer (invalid_header), write_error);
    const bool protocol_error_sent = !write_error;

    if (close_future.wait_for (std::chrono::seconds (2))
        != std::future_status::ready) {
        fprintf (stderr, "close did not finish after a closing connection protocol error\n");
        std::abort ();
    }
    close_thread.join ();
    TEST_ASSERT_TRUE (close_waited_for_pending_output);
    TEST_ASSERT_TRUE (protocol_error_sent);
    TEST_ASSERT_EQUAL_INT (ZLINK_CLOSE_OK, close_future.get ());
    boost::system::error_code ignored;
    peer.close (ignored);
    TEST_ASSERT_EQUAL_INT (ZLINK_CLOSE_OK, zlink_ctx_term (ctx));
}

void test_close_with_pending_output_reconnects_after_reset ()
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

    std::promise<zlink_close_result_t> close_result;
    std::future<zlink_close_result_t> close_future = close_result.get_future ();
    std::thread close_thread ([client, &close_result] () {
        close_result.set_value (zlink_close (client));
    });
    const bool close_waited_for_pending_output =
      close_future.wait_for (std::chrono::milliseconds (100))
      == std::future_status::timeout;
    first_peer.set_option (tcp_t::socket::linger (true, 0), ignored);
    first_peer.close (ignored);

    acceptor.non_blocking (true);
    tcp_t::socket second_peer (io);
    bool accepted_second = false;
    const auto accept_deadline = std::chrono::steady_clock::now ()
                                 + std::chrono::seconds (5);
    while (!accepted_second && std::chrono::steady_clock::now () < accept_deadline) {
        boost::system::error_code accept_error;
        acceptor.accept (second_peer, accept_error);
        if (!accept_error)
            accepted_second = true;
        else if (accept_error != net::error::would_block
                 && accept_error != net::error::try_again) {
            fprintf (stderr, "reconnect accept failed: %s\n", accept_error.message ().c_str ());
            std::abort ();
        }
        if (!accepted_second)
            msleep (10);
    }
    if (!accepted_second) {
        fprintf (stderr, "closing connection did not reconnect after reset\n");
        std::abort ();
    }

    acceptor.non_blocking (false);
    complete_pair_handshake_as_server (second_peer);
    std::vector<unsigned char> delivered;
    read_zmp_frame (second_peer, &delivered);
    TEST_ASSERT_EQUAL_UINT64 (pending_size, delivered.size ());
    if (!delivered.empty ()) {
        TEST_ASSERT_EQUAL_UINT8 ('r', delivered.front ());
        TEST_ASSERT_EQUAL_UINT8 ('r', delivered.back ());
    }

    if (close_future.wait_for (std::chrono::seconds (2))
        != std::future_status::ready) {
        fprintf (stderr, "close did not finish after pending output was delivered\n");
        std::abort ();
    }
    close_thread.join ();
    TEST_ASSERT_TRUE (close_waited_for_pending_output);
    TEST_ASSERT_EQUAL_INT (ZLINK_CLOSE_OK, close_future.get ());
    second_peer.close (ignored);
    TEST_ASSERT_EQUAL_INT (ZLINK_CLOSE_OK, zlink_ctx_term (ctx));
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

void test_single_connection_incomplete_frame_reconnects ()
{
    run_single_connection_fin_case (true, 25);
}

void test_single_connection_frame_boundary_fin_reconnects ()
{
    run_single_connection_fin_case (false, 25);
}

void test_single_connection_reconnect_ivl_disabled_does_not_retry ()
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
    RUN_TEST (test_incomplete_handshake_emits_no_detail_and_reason_3);
    RUN_TEST (test_incomplete_frame_after_ready_reconnects_active_intent);
    RUN_TEST (test_single_connection_incomplete_frame_reconnects);
    RUN_TEST (test_single_connection_frame_boundary_fin_reconnects);
    RUN_TEST (test_single_connection_reconnect_ivl_disabled_does_not_retry);
    RUN_TEST (test_single_connection_bad_hello_retries_to_ready);
    RUN_TEST (test_close_with_pending_output_finishes_after_protocol_error);
    RUN_TEST (test_close_with_pending_output_reconnects_after_reset);
#endif
    return UNITY_END ();
}
