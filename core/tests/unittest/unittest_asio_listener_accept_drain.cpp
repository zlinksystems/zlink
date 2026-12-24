/* SPDX-License-Identifier: MPL-2.0 */

#include "../testutil_unity.hpp"
#include "transports/asio/asio_listener_accept_policy.hpp"
#include <boost/asio.hpp>
#include <unity.h>

#include <functional>

void setUp () {}
void tearDown () {}

namespace
{
// Exercise the production helper without a new runtime hook. Holding back
// completions models IOCP cancellation not yet being ready after close.
struct listener_t
{
    zlink::asio_listener_state_t state = zlink::asio_listener_state_t::accepting;
    size_t pending = 0;
    int linger = 0;
    int term_calls = 0;
    int observed_linger = 0;
    bool released = false;

    void release ()
    {
        released = true;
        if (state == zlink::asio_listener_state_t::accepting)
            state = zlink::asio_listener_state_t::endpoint_released;
    }

    void term (int linger_)
    {
        zlink::prepare_asio_listener_termination (
          linger_, &linger, &state, &pending, [this] () { release (); },
          [this] (int value_) { own_term (value_); });
    }

    void own_term (int linger_)
    {
        TEST_ASSERT_EQUAL_UINT (0, pending);
        ++term_calls;
        observed_linger = linger_;
    }

    bool complete (const std::shared_ptr<boost::asio::ip::tcp::socket> &socket_,
                   const boost::system::error_code &ec_)
    {
        return zlink::complete_asio_listener_accept (
          state, &pending, linger, socket_, ec_,
          [this] (int value_) { own_term (value_); });
    }
};

void test_delayed_completion_defers_termination ()
{
    listener_t listener;
    listener.pending = 2;
    listener.term (17);
    TEST_ASSERT_TRUE (listener.released);
    TEST_ASSERT_EQUAL_INT (17, listener.linger);
    TEST_ASSERT_EQUAL_UINT (2, listener.pending);
    TEST_ASSERT_EQUAL_INT_MESSAGE (0, listener.term_calls,
      "own termination entered with 2 accept completions outstanding");
    const std::shared_ptr<boost::asio::ip::tcp::socket> no_socket;
    TEST_ASSERT_TRUE (listener.complete (no_socket, boost::asio::error::operation_aborted));
    TEST_ASSERT_EQUAL_INT (0, listener.term_calls);
    TEST_ASSERT_TRUE (listener.complete (no_socket, boost::asio::error::operation_aborted));
    TEST_ASSERT_EQUAL_INT (1, listener.term_calls);
    TEST_ASSERT_EQUAL_INT (17, listener.observed_linger);
}

void test_zero_pending_terminates_immediately ()
{
    listener_t listener;
    listener.term (-1);
    TEST_ASSERT_EQUAL_INT (1, listener.term_calls);
    TEST_ASSERT_EQUAL_INT (-1, listener.observed_linger);
}

void test_release_before_term_cannot_destroy_listener ()
{
    listener_t listener;
    listener.pending = 1;
    listener.release ();
    const std::shared_ptr<boost::asio::ip::tcp::socket> no_socket;
    TEST_ASSERT_TRUE (listener.complete (no_socket, boost::asio::error::operation_aborted));
    TEST_ASSERT_EQUAL_INT (0, listener.term_calls);
    listener.term (23);
    TEST_ASSERT_EQUAL_INT (1, listener.term_calls);
    TEST_ASSERT_EQUAL_INT (23, listener.observed_linger);
}

void test_queued_success_closes_socket_before_termination ()
{
    boost::asio::io_context io;
    const auto socket = std::make_shared<boost::asio::ip::tcp::socket> (io);
    socket->open (boost::asio::ip::tcp::v4 ());
    listener_t listener;
    listener.pending = 1;
    listener.term (0);
    int term_calls = 0;
    TEST_ASSERT_TRUE (zlink::complete_asio_listener_accept (
      listener.state, &listener.pending, listener.linger, socket,
      boost::system::error_code (), [&] (int) {
          TEST_ASSERT_FALSE (socket->is_open ());
          ++term_calls;
      }));
    TEST_ASSERT_EQUAL_INT (1, term_calls);
}

void test_active_completion_keeps_socket_open ()
{
    boost::asio::io_context io;
    const auto socket = std::make_shared<boost::asio::ip::tcp::socket> (io);
    socket->open (boost::asio::ip::tcp::v4 ());
    listener_t listener;
    listener.pending = 1;
    TEST_ASSERT_FALSE (listener.complete (socket, boost::system::error_code ()));
    TEST_ASSERT_TRUE (socket->is_open ());
    TEST_ASSERT_EQUAL_UINT (0, listener.pending);
    TEST_ASSERT_EQUAL_INT (0, listener.term_calls);
}

void test_termination_does_not_dispatch_unrelated_handlers ()
{
    boost::asio::io_context io;
    bool dispatched = false;
    boost::asio::post (io, [&] () { dispatched = true; });
    listener_t listener;
    listener.pending = 1;
    listener.term (0);
    TEST_ASSERT_FALSE (dispatched);
    const std::shared_ptr<boost::asio::ip::tcp::socket> no_socket;
    listener.complete (no_socket, boost::asio::error::operation_aborted);
    TEST_ASSERT_EQUAL_UINT (1, io.poll ());
    TEST_ASSERT_TRUE (dispatched);
}

void test_real_accept_cancellation_drains_on_event_loop ()
{
    boost::asio::io_context io;
    boost::asio::ip::tcp::acceptor acceptor (
      io, {boost::asio::ip::address_v4::loopback (), 0});
    listener_t listener;
    for (int i = 0; i != 4; ++i) {
        const auto socket = std::make_shared<boost::asio::ip::tcp::socket> (io);
        ++listener.pending;
        acceptor.async_accept (*socket, [&, socket] (const boost::system::error_code &ec_) {
            TEST_ASSERT_TRUE (ec_ == boost::asio::error::operation_aborted);
            TEST_ASSERT_TRUE (listener.complete (socket, ec_));
        });
    }
    zlink::prepare_asio_listener_termination (
      31, &listener.linger, &listener.state, &listener.pending,
      [&] () { listener.release (); acceptor.close (); },
      [&] (int linger_) { listener.own_term (linger_); });
    TEST_ASSERT_EQUAL_INT (0, listener.term_calls);
    TEST_ASSERT_EQUAL_UINT (4, listener.pending);
#ifdef ZLINK_HAVE_WINDOWS
    // IOCP may queue cancellation later; run the existing event loop normally.
    TEST_ASSERT_EQUAL_UINT (4, io.run ());
#else
    // epoll cancellation is ready in this turn; one non-blocking poll suffices.
    TEST_ASSERT_EQUAL_UINT (4, io.poll ());
#endif
    TEST_ASSERT_EQUAL_UINT (0, listener.pending);
    TEST_ASSERT_EQUAL_INT (1, listener.term_calls);
    TEST_ASSERT_EQUAL_INT (31, listener.observed_linger);
}

//  Accepts through the functions the listeners use: one connection arrives
//  with its addresses, and closing the acceptor cancels the next accept.
void accept_one_then_cancel (const boost::asio::ip::address &address_)
{
    typedef boost::asio::ip::tcp tcp;
    boost::asio::io_context io;
    tcp::acceptor acceptor (io);
    boost::system::error_code ec;
    const tcp::endpoint any_port (address_, 0);
    zlink::open_asio_socket (acceptor, any_port.protocol (), ec);
    if (!ec)
        acceptor.bind (any_port, ec);
    if (ec && address_.is_v6 ())
        TEST_IGNORE_MESSAGE ("ipv6 is not available");
    TEST_ASSERT_FALSE (ec);
    acceptor.listen ();

    size_t pending = 0;
    std::shared_ptr<tcp::socket> accepted;
    boost::system::error_code result;
    zlink::options_t options;
    const auto start = [&] () {
        zlink::start_asio_listener_accepts<tcp::socket> (
          io, acceptor, &pending, options, [] (size_t, size_t) {},
          [&] (const std::shared_ptr<tcp::socket> &socket_, const boost::system::error_code &ec_) {
              --pending;
              accepted = socket_;
              result = ec_;
          });
    };

    start ();
    TEST_ASSERT_EQUAL_UINT (1, pending);
    tcp::socket client (io);
    zlink::open_asio_socket (client, any_port.protocol (), ec);
    TEST_ASSERT_FALSE (ec);
    client.connect (acceptor.local_endpoint ());
    TEST_ASSERT_EQUAL_UINT (1, io.run ());
    TEST_ASSERT_FALSE (result);
    TEST_ASSERT_TRUE (accepted->is_open ());
    TEST_ASSERT_TRUE (accepted->remote_endpoint () == client.local_endpoint ());
    TEST_ASSERT_TRUE (accepted->local_endpoint () == client.remote_endpoint ());

    char byte = 'z';
    boost::asio::write (client, boost::asio::buffer (&byte, 1));
    byte = 0;
    boost::asio::read (*accepted, boost::asio::buffer (&byte, 1));
    TEST_ASSERT_EQUAL_INT ('z', byte);

    start ();
    acceptor.close ();
    io.restart ();
    TEST_ASSERT_EQUAL_UINT (1, io.run ());
    TEST_ASSERT_TRUE (result == boost::asio::error::operation_aborted);
    TEST_ASSERT_FALSE (accepted->is_open ());
    TEST_ASSERT_EQUAL_UINT (0, pending);
}

void test_accept_and_cancel_ipv4 ()
{
    accept_one_then_cancel (boost::asio::ip::address_v4::loopback ());
}

void test_accept_and_cancel_ipv6 ()
{
    accept_one_then_cancel (boost::asio::ip::address_v6::loopback ());
}

#ifdef BOOST_ASIO_HAS_WINDOWS_OVERLAPPED_PTR
//  Peers that reset their connection, before or after the accept is posted, are
//  not a failure of the listener: it goes on and gets the peer that stays.
//  Elsewhere Asio accepts and decides this itself; on macOS it reports EINVAL.
void test_reset_peers_do_not_fail_accept ()
{
    typedef boost::asio::ip::tcp tcp;
    boost::asio::io_context io;
    tcp::acceptor acceptor (io);
    boost::system::error_code ec;
    zlink::open_asio_socket (acceptor, tcp::v4 (), ec);
    TEST_ASSERT_FALSE (ec);
    acceptor.bind (tcp::endpoint (boost::asio::ip::address_v4::loopback (), 0));
    acceptor.listen ();
    const tcp::endpoint server = acceptor.local_endpoint ();

    const auto connect_and_reset = [&] () {
        tcp::socket peer (io);
        peer.connect (server);
        peer.set_option (boost::asio::socket_base::linger (true, 0));
        peer.close ();
    };

    size_t pending = 0;
    zlink::options_t options;
    tcp::socket client (io);
    bool client_accepted = false;
    boost::system::error_code failure;
    std::function<void ()> start = [&] () {
        zlink::start_asio_listener_accepts<tcp::socket> (
          io, acceptor, &pending, options, [] (size_t, size_t) {},
          [&] (const std::shared_ptr<tcp::socket> &socket_, const boost::system::error_code &ec_) {
              --pending;
              failure = ec_;
              if (failure)
                  return;
              boost::system::error_code peer_ec;
              if (socket_->remote_endpoint (peer_ec) == client.local_endpoint () && !peer_ec)
                  client_accepted = true;
              else
                  start ();
          });
    };

    for (int i = 0; i != 20; ++i)
        connect_and_reset ();
    start ();
    for (int i = 0; i != 20; ++i)
        connect_and_reset ();
    client.connect (server);
    io.run ();
    TEST_ASSERT_EQUAL_INT (0, failure.value ());
    TEST_ASSERT_TRUE (client_accepted);
    TEST_ASSERT_EQUAL_UINT (0, pending);
}

//  An acceptor that is closed between the arrival of a connection and its
//  completion. Closing a real one could also cancel the accept instead.
struct closed_later_acceptor_t
{
    typedef boost::asio::ip::tcp protocol_type;

    boost::asio::ip::tcp::endpoint local_endpoint (boost::system::error_code &ec_) const
    {
        return acceptor.local_endpoint (ec_);
    }
    SOCKET native_handle ()
    {
        if (closed)
            return INVALID_SOCKET;
        return acceptor.native_handle ();
    }
    bool is_open () const { return !closed; }

    boost::asio::ip::tcp::acceptor &acceptor;
    bool closed;
};

void test_completion_after_close_ends_once_with_error ()
{
    typedef boost::asio::ip::tcp tcp;
    boost::asio::io_context io;
    tcp::acceptor acceptor (io, tcp::endpoint (boost::asio::ip::address_v4::loopback (), 0));
    closed_later_acceptor_t closing = {acceptor, false};
    const std::shared_ptr<tcp::socket> socket = std::make_shared<tcp::socket> (io);
    int calls = 0;
    boost::system::error_code result;
    zlink::async_accept_asio_socket (
      io, closing, socket,
      [&] (const std::shared_ptr<tcp::socket> &, const boost::system::error_code &ec_) {
          ++calls;
          result = ec_;
      });

    tcp::socket client (io);
    client.connect (acceptor.local_endpoint ());
    closing.closed = true;
    io.run ();
    TEST_ASSERT_EQUAL_INT (1, calls);
    TEST_ASSERT_TRUE (result);
    TEST_ASSERT_FALSE (socket->is_open ());
}
#endif

void test_final_completion_can_delete_listener ()
{
    boost::asio::io_context io;
    const auto socket = std::make_shared<boost::asio::ip::tcp::socket> (io);
    socket->open (boost::asio::ip::tcp::v4 ());
    listener_t *listener = new listener_t;
    listener->pending = 1;
    listener->term (0);
    bool destroyed = false;
    TEST_ASSERT_TRUE (zlink::complete_asio_listener_accept (
      listener->state, &listener->pending, listener->linger, socket,
      boost::system::error_code (), [listener, &destroyed] (int) {
          TEST_ASSERT_EQUAL_UINT (0, listener->pending);
          delete listener;
          destroyed = true;
      }));
    TEST_ASSERT_TRUE (destroyed);
    TEST_ASSERT_FALSE (socket->is_open ());
}
}

int main (int argc, char **argv)
{
    setup_test_environment ();
    UNITY_BEGIN ();
    RUN_TEST (test_delayed_completion_defers_termination);
    RUN_TEST (test_zero_pending_terminates_immediately);
    RUN_TEST (test_release_before_term_cannot_destroy_listener);
    RUN_TEST (test_queued_success_closes_socket_before_termination);
    RUN_TEST (test_active_completion_keeps_socket_open);
    RUN_TEST (test_termination_does_not_dispatch_unrelated_handlers);
    RUN_TEST (test_real_accept_cancellation_drains_on_event_loop);
    RUN_TEST (test_accept_and_cancel_ipv4);
    RUN_TEST (test_accept_and_cancel_ipv6);
#ifdef BOOST_ASIO_HAS_WINDOWS_OVERLAPPED_PTR
    RUN_TEST (test_reset_peers_do_not_fail_accept);
    RUN_TEST (test_completion_after_close_ends_once_with_error);
#endif
    RUN_TEST (test_final_completion_can_delete_listener);
    return UNITY_END ();
}
