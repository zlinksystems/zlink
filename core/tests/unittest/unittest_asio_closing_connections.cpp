/* SPDX-License-Identifier: MPL-2.0 */

//  How the closing of a connection goes on after its transport has let go of
//  it. The tests run the I/O contexts themselves, so every step has a fixed
//  place in the order and no result depends on a clock.

#include "../testutil_unity.hpp"
#include "transports/asio/asio_closing_connections.hpp"

#include <boost/asio.hpp>
#include <unity.h>

#include <algorithm>
#include <chrono>
#include <climits>
#include <memory>
#include <thread>
#include <vector>

void setUp () {}
void tearDown () {}

namespace
{
namespace net = boost::asio;
typedef net::ip::tcp tcp;
typedef zlink::asio_closing_connections_t closing_t;

const int long_linger = 30000;

//  One connection of Core and the socket of its peer.
struct connection_t
{
    explicit connection_t (net::io_context &core_io_) : core (core_io_), peer (_peer_io)
    {
        tcp::acceptor acceptor (_peer_io, tcp::endpoint (net::ip::address_v4::loopback (), 0));
        core.connect (acceptor.local_endpoint ());
        acceptor.accept (peer);
    }

    void close (const zlink::connection_close_t &how_)
    {
        closing_t::close (closing_t::socket_t (std::move (core)), how_);
    }

    //  Whether the peer still sees an open connection. Nothing was sent on it.
    bool peer_sees_it_open ()
    {
        boost::system::error_code ec;
        char byte;
        peer.non_blocking (true);
        peer.read_some (net::buffer (&byte, 1), ec);
        peer.non_blocking (false);
        return ec == net::error::would_block || ec == net::error::try_again;
    }

    void expect_normal_end ()
    {
        boost::system::error_code ec;
        char byte;
        peer.read_some (net::buffer (&byte, 1), ec);
        TEST_ASSERT_TRUE_MESSAGE (ec == net::error::eof, ec.message ().c_str ());
    }

    tcp::socket core;

  private:
    net::io_context _peer_io;

  public:
    tcp::socket peer;
};

bool all_ended (net::io_context &io_)
{
    return net::use_service<closing_t> (io_).empty ();
}

//  Runs what is ready now.
void run_ready (net::io_context &io_)
{
    io_.restart ();
    io_.poll ();
}

void run_until_all_ended (net::io_context &io_)
{
    io_.restart ();
    while (!all_ended (io_))
        io_.run_one ();
}

//  The two connections of a lane set. Each has the I/O context of its own.
struct lane_set_t
{
    lane_set_t () :
        application (application_io),
        completion (completion_io),
        end (std::make_shared<zlink::lane_set_end_t> ()),
        completion_open (zlink::lane_set_end_t::open_completion (end))
    {
    }

    void close_application (int linger_)
    {
        zlink::connection_close_t how;
        how.linger = linger_;
        how.after_completion = end;
        application.close (how);
    }

    void close_completion (int linger_)
    {
        zlink::connection_close_t how;
        how.linger = linger_;
        how.completion = std::move (completion_open);
        completion_open.reset ();
        completion.close (how);
    }

    net::io_context application_io;
    net::io_context completion_io;
    connection_t application;
    connection_t completion;
    std::shared_ptr<zlink::lane_set_end_t> end;
    std::shared_ptr<void> completion_open;
};

zlink::connection_close_t close_with (int linger_)
{
    zlink::connection_close_t how;
    how.linger = linger_;
    return how;
}
}

void test_application_ends_after_the_completion_has_delivered_its_output ()
{
    lane_set_t lanes;
    lanes.completion.core.set_option (tcp::socket::send_buffer_size (64 * 1024));
    lanes.completion.peer.set_option (tcp::socket::receive_buffer_size (64 * 1024));

    //  The Completion connection has more to write than the operating system
    //  takes, so its output is pending until the peer reads.
    const size_t total = 32 * 1024 * 1024;
    const std::vector<char> output (64 * 1024, 'r');
    size_t written = 0;
    boost::system::error_code write_error;
    const auto write_rest = [&] () {
        while (!write_error && written < total)
            written += lanes.completion.core.write_some (
              net::buffer (output, std::min (output.size (), total - written)), write_error);
    };
    lanes.completion.core.non_blocking (true);
    write_rest ();
    TEST_ASSERT_TRUE_MESSAGE (write_error == net::error::would_block
                                || write_error == net::error::try_again,
                              write_error.message ().c_str ());

    //  The peer ends only its sending side of the Application connection, and
    //  the closing side has seen that when poll () returns.
    lanes.application.peer.shutdown (tcp::socket::shutdown_send);
    lanes.application.core.wait (tcp::socket::wait_read);
    lanes.close_application (long_linger);
    run_ready (lanes.application_io);
    TEST_ASSERT_FALSE (all_ended (lanes.application_io));
    TEST_ASSERT_TRUE (lanes.application.peer_sees_it_open ());

    //  A read of the peer does not tell when there is room to write again, so
    //  the rest is written by a thread that waits for it.
    write_error.clear ();
    lanes.completion.core.non_blocking (false);
    std::thread writer (write_rest);
    boost::system::error_code read_error;
    size_t received = 0;
    std::vector<char> input (64 * 1024);
    while (!read_error && received < total)
        received += lanes.completion.peer.read_some (net::buffer (input), read_error);
    if (read_error)
        lanes.completion.peer.close ();
    writer.join ();
    TEST_ASSERT_TRUE_MESSAGE (!read_error, read_error.message ().c_str ());
    TEST_ASSERT_TRUE_MESSAGE (!write_error, write_error.message ().c_str ());
    TEST_ASSERT_TRUE (received == total && written == total);
    lanes.close_completion (long_linger);
    lanes.completion.expect_normal_end ();
    run_ready (lanes.application_io);
    TEST_ASSERT_FALSE (all_ended (lanes.application_io));
    TEST_ASSERT_TRUE (lanes.application.peer_sees_it_open ());

    lanes.completion.peer.close ();
    run_until_all_ended (lanes.completion_io);
    run_until_all_ended (lanes.application_io);
    lanes.application.expect_normal_end ();

    //  A connection leaves once: nothing that was still queued counts again.
    run_ready (lanes.application_io);
    run_ready (lanes.completion_io);
    TEST_ASSERT_TRUE (all_ended (lanes.application_io));
    TEST_ASSERT_TRUE (all_ended (lanes.completion_io));
}

void test_application_waits_for_the_completion_after_its_own_limit ()
{
    lane_set_t lanes;
    lanes.close_application (1);
    //  The limit is the only event of this connection.
    lanes.application_io.run_one ();
    TEST_ASSERT_FALSE (all_ended (lanes.application_io));
    TEST_ASSERT_TRUE (lanes.application.peer_sees_it_open ());

    lanes.completion_open.reset ();
    run_until_all_ended (lanes.application_io);
    lanes.application.expect_normal_end ();
}

void test_application_that_fails_does_not_wait_for_the_completion ()
{
    lane_set_t lanes;
    lanes.application.peer.set_option (tcp::socket::linger (true, 0));
    lanes.application.peer.close ();
    lanes.application.core.wait (tcp::socket::wait_read);
    lanes.close_application (long_linger);
    run_ready (lanes.application_io);
    TEST_ASSERT_TRUE (all_ended (lanes.application_io));

    lanes.completion_open.reset ();
    run_ready (lanes.application_io);
    TEST_ASSERT_TRUE (all_ended (lanes.application_io));
}

void test_connection_ends_as_soon_as_its_peer_has_closed ()
{
    net::io_context io;
    connection_t connection (io);
    connection.peer.close ();
    connection.core.wait (tcp::socket::wait_read);
    connection.close (close_with (long_linger));
    TEST_ASSERT_FALSE (all_ended (io));
    run_ready (io);
    TEST_ASSERT_TRUE (all_ended (io));
}

void test_linger_zero_does_not_keep_the_connection ()
{
    net::io_context io;
    connection_t connection (io);
    connection.close (close_with (0));
    TEST_ASSERT_TRUE (all_ended (io));
    connection.expect_normal_end ();
}

void test_wait_for_the_peer_follows_linger ()
{
    TEST_ASSERT_EQUAL_INT (0, closing_t::peer_close_limit (0).count ());
    TEST_ASSERT_EQUAL_INT (1, closing_t::peer_close_limit (1).count ());
    TEST_ASSERT_EQUAL_INT (200, closing_t::peer_close_limit (200).count ());
    TEST_ASSERT_EQUAL_INT (1000, closing_t::peer_close_limit (1000).count ());
    TEST_ASSERT_EQUAL_INT (1000, closing_t::peer_close_limit (1001).count ());
    TEST_ASSERT_EQUAL_INT (1000, closing_t::peer_close_limit (INT_MAX).count ());
    TEST_ASSERT_EQUAL_INT (1000, closing_t::peer_close_limit (-1).count ());
}

void test_linger_left_counts_down_to_zero ()
{
    const std::chrono::steady_clock::time_point start;
    const auto at = [start] (int milliseconds_) {
        return start + std::chrono::milliseconds (milliseconds_);
    };
    TEST_ASSERT_EQUAL_INT (200, zlink::linger_left (200, at (200), at (0)));
    TEST_ASSERT_EQUAL_INT (50, zlink::linger_left (200, at (200), at (150)));
    TEST_ASSERT_EQUAL_INT (0, zlink::linger_left (200, at (200), at (200)));
    TEST_ASSERT_EQUAL_INT (0, zlink::linger_left (200, at (200), at (5000)));
    TEST_ASSERT_EQUAL_INT (0, zlink::linger_left (0, at (0), at (5000)));
    TEST_ASSERT_EQUAL_INT (-1, zlink::linger_left (-1, at (-1), at (5000)));
}

int main ()
{
    setup_test_environment ();
    UNITY_BEGIN ();
    RUN_TEST (test_application_ends_after_the_completion_has_delivered_its_output);
    RUN_TEST (test_application_waits_for_the_completion_after_its_own_limit);
    RUN_TEST (test_application_that_fails_does_not_wait_for_the_completion);
    RUN_TEST (test_connection_ends_as_soon_as_its_peer_has_closed);
    RUN_TEST (test_linger_zero_does_not_keep_the_connection);
    RUN_TEST (test_wait_for_the_peer_follows_linger);
    RUN_TEST (test_linger_left_counts_down_to_zero);
    return UNITY_END ();
}
