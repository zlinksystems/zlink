/* SPDX-License-Identifier: MPL-2.0 */

//  zlink_close follows the ZLINK_OPT_LINGER value that the socket has at
//  the close, on a bound socket as on a connected one.

#include "testutil.hpp"
#include "testutil_unity.hpp"
#include "testutil_zmp_wire.hpp"

#include "api/socket/socket_api_internal.hpp"
#include "core/command.hpp"
#include "core/ctx.hpp"
#include "core/io_thread.hpp"
#include "core/pipe.hpp"
#include "core/session_base.hpp"
#include "sockets/common/socket_base.hpp"

#include <boost/asio/post.hpp>

#include <atomic>
#include <chrono>
#include <cstring>
#include <future>
#include <memory>
#include <thread>
#include <vector>

namespace zlink
{
class session_termination_test_access_t
{
  public:
    //  The listener of a bound socket, the session of a connected one.
    static own_t *endpoint_owner (socket_base_t *socket_)
    {
        const auto &endpoints = socket_->endpoint_runtime ().endpoints;
        return endpoints.empty () ? NULL : endpoints.begin ()->second.endpoint;
    }
    //  As a socket does with a peer that it no longer serves.
    static void end_pipes (socket_base_t *socket_)
    {
        socket_public_api_lock_scope_t turn (socket_->lifecycle_coordinator ());
        std::vector<pipe_t *> pipes;
        socket_->snapshot_attached_pipes (&pipes);
        for (pipe_t *const pipe : pipes)
            pipe->terminate (false);
    }
    //  Call on the I/O thread of listener_, which has one session at most here.
    static session_base_t *accepted_session (own_t *listener_)
    {
        return listener_->_owned.empty ()
                 ? NULL
                 : static_cast<session_base_t *> (*listener_->_owned.begin ());
    }
    //  Call on the I/O thread of session_.
    static bool has_pipe (const session_base_t *session_) { return session_->_pipe != NULL; }
};
}

namespace
{
typedef zlink::session_termination_test_access_t access_t;
typedef std::chrono::steady_clock steady;

const size_t message_size = 4 * 1024 * 1024;
const int transport_buffer = 64 * 1024;
const int step_deadline_ms = 5000;
//  The peer starts to read this long after the close.
const int peer_pause_ms = 200;
const int short_linger_ms = 300;
const int long_linger_ms = 30000;
//  Room for a loaded machine. Without a limit the calls would never return.
const int bounded_ms = 2000;
//  The timers of Core and the clock of the test can round differently.
const int timer_rounding_ms = 20;
//  Many times the reconnect interval of 10 ms.
const int no_connect_ms = 500;

enum side_t
{
    accepting,
    connecting
};

int elapsed_ms (steady::time_point since_)
{
    return static_cast<int> (
      std::chrono::duration_cast<std::chrono::milliseconds> (steady::now () - since_).count ());
}

//  Runs fn_ on an I/O thread and returns its result.
template <typename fn_t> auto run_on (zlink::io_thread_t *io_, fn_t fn_) -> decltype (fn_ ())
{
    std::packaged_task<decltype (fn_ ()) ()> task (fn_);
    auto result = task.get_future ();
    boost::asio::post (io_->get_io_context (), [&task] () { task (); });
    return result.get ();
}

//  Keeps an I/O thread from handling anything until release ().
class held_io_thread_t
{
  public:
    explicit held_io_thread_t (zlink::io_thread_t *io_) : _released (false)
    {
        std::promise<void> entered;
        std::shared_future<void> released (_release.get_future ());
        boost::asio::post (io_->get_io_context (), [&entered, released] () {
            entered.set_value ();
            released.wait ();
        });
        entered.get_future ().wait ();
    }
    ~held_io_thread_t () { release (); }
    void release ()
    {
        if (!_released)
            _release.set_value ();
        _released = true;
    }

  private:
    std::promise<void> _release;
    bool _released;
};

//  Keeps an I/O thread in one turn of its mailbox until release (). It handles
//  commands up to park () and none after it. Asynchronous operations of the
//  thread complete only after the turn.
class mailbox_turn_t : public zlink::object_t
{
  public:
    explicit mailbox_turn_t (zlink::io_thread_t *io_) :
        zlink::object_t (io_), _io (io_), _park (false), _released (false), _left (new event_t)
    {
        repeat ();
    }
    ~mailbox_turn_t ()
    {
        release ();
        _left->get_future ().wait ();
    }
    void park ()
    {
        _park = true;
        _parked.get_future ().wait ();
    }
    void release ()
    {
        _park = true;
        if (!_released)
            _release.set_value ();
        _released = true;
    }

  private:
    typedef std::promise<void> event_t;

    void repeat ()
    {
        zlink::command_t command = {};
        command.destination = this;
        command.type = zlink::command_t::stop;
        _io->get_mailbox ()->send (command);
    }
    void process_stop () ZLINK_OVERRIDE
    {
        if (!_park) {
            repeat ();
            return;
        }
        const std::shared_ptr<event_t> left = _left;
        _parked.set_value ();
        _release.get_future ().wait ();
        left->set_value ();
    }

    zlink::io_thread_t *const _io;
    std::atomic<bool> _park;
    bool _released;
    event_t _parked;
    event_t _release;
    const std::shared_ptr<event_t> _left;
};

zlink::io_thread_t *io_thread_of (void *ctx_, const zlink::object_t *object_)
{
    for (int i = 0; i != 2; ++i) {
        zlink::io_thread_t *const io =
          static_cast<zlink::ctx_t *> (ctx_)->choose_io_thread (uint64_t (1) << i);
        if (io->get_tid () == object_->get_tid ())
            return io;
    }
    return NULL;
}

void set_int (void *socket_, zlink_option_t option_, int value_)
{
    TEST_ASSERT_SUCCESS_ERRNO (zlink_set_option (socket_, option_, &value_, sizeof (value_)));
}

bool readable (fd_t fd_, int timeout_ms_)
{
    fd_set set;
    FD_ZERO (&set);
    FD_SET (fd_, &set);
    struct timeval timeout = {timeout_ms_ / 1000, (timeout_ms_ % 1000) * 1000};
    return select (static_cast<int> (fd_) + 1, &set, NULL, NULL, &timeout) == 1;
}

//  Returns the bytes read, fewer than size_ at the end of the connection.
size_t read_up_to (fd_t fd_, unsigned char *data_, size_t size_)
{
    size_t done = 0;
    while (done != size_ && readable (fd_, step_deadline_ms)) {
        const int rc = static_cast<int> (
          recv (fd_, reinterpret_cast<char *> (data_ + done), static_cast<int> (size_ - done), 0));
        if (rc <= 0)
            break;
        done += static_cast<size_t> (rc);
    }
    return done;
}

void set_receive_buffer (fd_t peer_)
{
    TEST_ASSERT_SUCCESS_RAW_ERRNO (setsockopt (peer_, SOL_SOCKET, SO_RCVBUF,
                                               as_setsockopt_opt_t (&transport_buffer),
                                               sizeof (transport_buffer)));
}

void send_bytes (fd_t peer_, const std::vector<unsigned char> &bytes_)
{
    TEST_ASSERT_EQUAL_INT (static_cast<int> (bytes_.size ()),
                           send (peer_, reinterpret_cast<const char *> (&bytes_[0]),
                                 static_cast<int> (bytes_.size ()), MSG_NOSIGNAL));
}

//  Reads frames until one is a control frame of this type, or a message of
//  message_size when type_ is 0. The body of that message stays unread.
void read_until (fd_t peer_, unsigned char type_)
{
    for (;;) {
        unsigned char header[test_zmp_wire::zmp_header_size];
        TEST_ASSERT_EQUAL_UINT (sizeof (header), read_up_to (peer_, header, sizeof (header)));
        const size_t size = test_zmp_wire::get_uint32 (header + 4);
        if (type_ == 0 && size == message_size)
            return;
        std::vector<unsigned char> body (size + 1);
        TEST_ASSERT_EQUAL_UINT (size, read_up_to (peer_, &body[0], size));
        if (type_ != 0 && (header[2] & test_zmp_wire::zmp_flag_control) != 0 && body[0] == type_)
            return;
    }
}

//  Core has the side_ of the connection; the peer answers a connecting Core and
//  speaks first to an accepting one.
void handshake (
  side_t side_, fd_t peer_, unsigned char type_, const char *type_name_, const char *rid_)
{
    const size_t rid_size = strlen (rid_);
    std::vector<unsigned char> hello;
    hello.push_back (test_zmp_wire::zmp_control_hello);
    hello.push_back (type_);
    hello.push_back (static_cast<unsigned char> (rid_size));
    hello.insert (hello.end (), rid_, rid_ + rid_size);
    if (side_ == connecting)
        read_until (peer_, test_zmp_wire::zmp_control_hello);
    send_bytes (peer_, test_zmp_wire::control_frame (hello));
    if (side_ == connecting)
        read_until (peer_, test_zmp_wire::zmp_control_ready);

    const unsigned char lanes = 1;
    const unsigned char lane = 0;
    using namespace test_zmp_wire::zmp_metadata;
    std::vector<unsigned char> ready (1, test_zmp_wire::zmp_control_ready);
    append_property (ready, "Socket-Type", type_name_, strlen (type_name_));
    append_property (ready, "Routing-Id", rid_, rid_size);
    append_property (ready, "Zlink-Lane-Count", &lanes, 1);
    append_property (ready, "Zlink-Lane", &lane, 1);
    send_bytes (peer_, test_zmp_wire::control_frame (ready));
    if (side_ == accepting)
        read_until (peer_, test_zmp_wire::zmp_control_ready);
}

void make_message (zlink_msg_t *message_)
{
    TEST_ASSERT_SUCCESS_ERRNO (zlink_msg_init_size (message_, message_size));
    memset (zlink_msg_data (message_), 'm', message_size);
}

template <typename submit_t> void submit_when_ready (submit_t submit_)
{
    TEST_ASSERT_TRUE (zlink_test_wait_until (step_deadline_ms, [&submit_] () {
        zlink_msg_t message;
        make_message (&message);
        return submit_ (&message) == ZLINK_SUBMIT_OK;
    }));
}

struct connection_t
{
    void *ctx;
    void *socket;
    fd_t peer;
    //  Of the accepting side only. They run on different I/O threads.
    zlink::io_thread_t *listener_io;
    zlink::io_thread_t *session_io;
    zlink::session_base_t *session;
};

void *open_socket (void *ctx_, zlink_socket_type_t type_, int linger_)
{
    void *const socket = zlink_socket (ctx_, type_);
    TEST_ASSERT_NOT_NULL (socket);
    set_int (socket, ZLINK_OPT_LINGER, linger_);
    set_int (socket, ZLINK_OPT_SNDBUF, transport_buffer);
    const uint64_t sndhwm = 4 * message_size;
    TEST_ASSERT_SUCCESS_ERRNO (
      zlink_set_option (socket, ZLINK_OPT_SNDHWM, &sndhwm, sizeof (sndhwm)));
    return socket;
}

void *open_context ()
{
    void *const ctx = zlink_ctx_new ();
    TEST_ASSERT_NOT_NULL (ctx);
    TEST_ASSERT_SUCCESS_ERRNO (zlink_ctx_set (ctx, ZLINK_IO_THREADS, 2));
    return ctx;
}

connection_t open_accepting (int linger_)
{
    connection_t c = {};
    c.ctx = open_context ();
    c.socket = open_socket (c.ctx, ZLINK_SOCKET_ROUTER, linger_);
    char endpoint[MAX_SOCKET_STRING];
    bind_loopback_ipv4 (c.socket, endpoint, sizeof (endpoint));
    zlink::own_t *const listener = access_t::endpoint_owner (as_socket_handle (c.socket).socket);
    TEST_ASSERT_NOT_NULL (listener);
    c.listener_io = io_thread_of (c.ctx, listener);
    TEST_ASSERT_NOT_NULL (c.listener_io);

    //  Sessions take the I/O threads in turn, so the first or the second one is
    //  on another thread than the listener.
    const char *const rids[2] = {"first", "second"};
    for (int i = 0; i != 2; ++i) {
        c.peer = connect_socket (endpoint);
        set_receive_buffer (c.peer);
        handshake (accepting, c.peer, test_zmp_wire::socket_dealer, "DEALER", rids[i]);
        const auto accepted = [&c, listener] () {
            return run_on (c.listener_io,
                           [listener] () { return access_t::accepted_session (listener); });
        };
        c.session = accepted ();
        TEST_ASSERT_NOT_NULL (c.session);
        c.session_io = io_thread_of (c.ctx, c.session);
        if (c.session_io != c.listener_io) {
            zlink_routing_id_t rid = {};
            rid.size = static_cast<uint8_t> (strlen (rids[i]));
            memcpy (rid.data, rids[i], rid.size);
            submit_when_ready ([&c, &rid] (zlink_msg_t *message_) {
                return zlink_send_rid (c.socket, &rid, message_, 1, ZLINK_SEND_FLAGS_DONTWAIT, NULL,
                                       NULL);
            });
            read_until (c.peer, 0);
            return c;
        }
        close (c.peer);
        TEST_ASSERT_TRUE (
          zlink_test_wait_until (step_deadline_ms, [&accepted] () { return accepted () == NULL; }));
    }
    TEST_FAIL_MESSAGE ("no session on another I/O thread than the listener");
    return c;
}

connection_t open_connecting (int linger_)
{
    connection_t c = {};
    c.ctx = open_context ();
    c.socket = open_socket (c.ctx, ZLINK_SOCKET_DEALER, linger_);
    char endpoint[MAX_SOCKET_STRING];
    const fd_t listener = bind_socket_resolve_port ("127.0.0.1", "0", endpoint);
    TEST_ASSERT_EQUAL_INT (ZLINK_CONNECT_OK, zlink_connect (c.socket, endpoint));
    TEST_ASSERT_TRUE (readable (listener, step_deadline_ms));
    c.peer = accept (listener, NULL, NULL);
    close (listener);
    set_receive_buffer (c.peer);
    handshake (connecting, c.peer, test_zmp_wire::socket_router, "ROUTER", "router");
    submit_when_ready ([&c] (zlink_msg_t *message_) {
        return zlink_send (c.socket, message_, 1, ZLINK_SEND_FLAGS_DONTWAIT, NULL, NULL);
    });
    read_until (c.peer, 0);
    return c;
}

struct outcome_t
{
    //  How long the close and the context termination took.
    int ended_ms;
    bool ended_in_time;
    size_t received;
};

outcome_t close_connection (side_t side_, int first_linger_, int linger_at_close_, bool peer_reads_)
{
    connection_t c =
      side_ == accepting ? open_accepting (first_linger_) : open_connecting (first_linger_);
    set_int (c.socket, ZLINK_OPT_LINGER, linger_at_close_);

    //  Verify that the socket linger value at close governs any remaining
    //  output on the session.
    std::unique_ptr<mailbox_turn_t> listener_turn;
    std::unique_ptr<held_io_thread_t> held_session;
    if (side_ == accepting) {
        held_session.reset (new held_io_thread_t (c.session_io));
        listener_turn.reset (new mailbox_turn_t (c.listener_io));
    }
    const steady::time_point start = steady::now ();
    const int close_rc = zlink_close (c.socket);
    bool pipe_ended = true;
    if (side_ == accepting) {
        listener_turn->park ();
        held_session->release ();
        pipe_ended = zlink_test_wait_until (step_deadline_ms, [&c] () {
            return run_on (c.session_io, [&c] () { return !access_t::has_pipe (c.session); });
        });
        listener_turn.reset ();
    }

    outcome_t out = {};
    std::future<int> term = std::async (std::launch::async, [&c, &out, start] () {
        const int rc = zlink_ctx_term (c.ctx);
        out.ended_ms = elapsed_ms (start);
        return rc;
    });
    std::vector<unsigned char> body (message_size);
    if (peer_reads_) {
        msleep (peer_pause_ms);
        out.received = read_up_to (c.peer, &body[0], body.size ());
        close (c.peer);
    }
    out.ended_in_time =
      term.wait_for (std::chrono::milliseconds (bounded_ms)) == std::future_status::ready;
    if (!peer_reads_) {
        if (out.ended_in_time)
            out.received = read_up_to (c.peer, &body[0], body.size ());
        close (c.peer);
    }
    //  The end of the peer ends a connection that still waits.
    const int term_rc = term.get ();

    TEST_ASSERT_EQUAL_INT (ZLINK_CLOSE_OK, close_rc);
    TEST_ASSERT_EQUAL_INT (ZLINK_CLOSE_OK, term_rc);
    TEST_ASSERT_TRUE_MESSAGE (pipe_ended, "the pipe of the session did not end");
    for (size_t i = 0; i != out.received; ++i)
        if (body[i] != 'm')
            TEST_FAIL_MESSAGE ("the message was damaged");
    return out;
}

void check_infinite_linger (side_t side_)
{
    const outcome_t out = close_connection (side_, 0, -1, true);
    TEST_ASSERT_EQUAL_UINT (message_size, out.received);
    TEST_ASSERT_TRUE (out.ended_in_time);
}

void check_output_within_linger (side_t side_)
{
    const outcome_t out = close_connection (side_, 0, long_linger_ms, true);
    TEST_ASSERT_EQUAL_UINT (message_size, out.received);
    TEST_ASSERT_TRUE (out.ended_in_time);
}

void check_linger_expiry (side_t side_, int first_linger_)
{
    const outcome_t out = close_connection (side_, first_linger_, short_linger_ms, false);
    TEST_ASSERT_TRUE_MESSAGE (out.ended_in_time, "the close outlived its linger period");
    TEST_ASSERT_GREATER_OR_EQUAL_INT (short_linger_ms - timer_rounding_ms, out.ended_ms);
    TEST_ASSERT_LESS_THAN_UINT (message_size, out.received);
}

void check_zero_linger (side_t side_)
{
    const outcome_t out = close_connection (side_, -1, 0, false);
    TEST_ASSERT_TRUE_MESSAGE (out.ended_in_time, "the close waited with a zero linger");
    TEST_ASSERT_LESS_THAN_UINT (message_size, out.received);
}
}

void setUp ()
{
}

void tearDown ()
{
}

void test_accepting_infinite_linger_sends_all_output ()
{
    check_infinite_linger (accepting);
}

void test_accepting_linger_sends_output_within_the_period ()
{
    check_output_within_linger (accepting);
}

void test_accepting_linger_ends_with_the_period ()
{
    check_linger_expiry (accepting, 0);
    check_linger_expiry (accepting, -1);
}

void test_accepting_zero_linger_does_not_wait ()
{
    check_zero_linger (accepting);
}

void test_connecting_infinite_linger_sends_all_output ()
{
    check_infinite_linger (connecting);
}

void test_connecting_linger_sends_output_within_the_period ()
{
    check_output_within_linger (connecting);
}

void test_connecting_linger_ends_with_the_period ()
{
    check_linger_expiry (connecting, 0);
    check_linger_expiry (connecting, -1);
}

void test_connecting_zero_linger_does_not_wait ()
{
    check_zero_linger (connecting);
}

//  A socket can end the pipe of a peer and stay open. Only output is then left on
//  that connection. Its end ends the session, which must not connect again.
void test_connecting_session_ends_with_the_output_of_its_ended_pipe ()
{
    void *const ctx = open_context ();
    void *const socket = open_socket (ctx, ZLINK_SOCKET_PAIR, -1);
    set_int (socket, ZLINK_OPT_RECONNECT_IVL, 10);
    char endpoint[MAX_SOCKET_STRING];
    const fd_t listener = bind_socket_resolve_port ("127.0.0.1", "0", endpoint);
    TEST_ASSERT_EQUAL_INT (ZLINK_CONNECT_OK, zlink_connect (socket, endpoint));
    TEST_ASSERT_TRUE (readable (listener, step_deadline_ms));
    const fd_t peer = accept (listener, NULL, NULL);
    set_receive_buffer (peer);
    send_bytes (peer, test_zmp_wire::pair_hello_frame ());
    send_bytes (peer, test_zmp_wire::pair_ready_frame ());

    submit_when_ready ([socket] (zlink_msg_t *message_) {
        return zlink_send (socket, message_, 1, ZLINK_SEND_FLAGS_DONTWAIT, NULL, NULL);
    });
    read_until (peer, 0);
    zlink::session_base_t *const session = static_cast<zlink::session_base_t *> (
      access_t::endpoint_owner (as_socket_handle (socket).socket));
    TEST_ASSERT_NOT_NULL (session);
    zlink::io_thread_t *const io = io_thread_of (ctx, session);

    access_t::end_pipes (as_socket_handle (socket).socket);
    //  The socket takes part in the end of its pipe during its own calls.
    TEST_ASSERT_TRUE (zlink_test_wait_until (step_deadline_ms, [socket, io, session] () {
        zlink_msg_t part;
        (void) zlink_msg_init (&part);
        size_t count = 0;
        (void) zlink_recv (socket, NULL, &part, 1, &count, ZLINK_RECV_FLAGS_DONTWAIT);
        (void) zlink_msg_close (&part);
        return run_on (io, [session] () { return !access_t::has_pipe (session); });
    }));

    close (peer);
    const bool connected_again = readable (listener, no_connect_ms);
    close (listener);
    TEST_ASSERT_EQUAL_INT (ZLINK_CLOSE_OK, zlink_close (socket));
    TEST_ASSERT_EQUAL_INT (ZLINK_CLOSE_OK, zlink_ctx_term (ctx));
    TEST_ASSERT_FALSE (connected_again);
}

int main ()
{
    setup_test_environment ();
    UNITY_BEGIN ();
    RUN_TEST (test_accepting_infinite_linger_sends_all_output);
    RUN_TEST (test_accepting_linger_sends_output_within_the_period);
    RUN_TEST (test_accepting_linger_ends_with_the_period);
    RUN_TEST (test_accepting_zero_linger_does_not_wait);
    RUN_TEST (test_connecting_infinite_linger_sends_all_output);
    RUN_TEST (test_connecting_linger_sends_output_within_the_period);
    RUN_TEST (test_connecting_linger_ends_with_the_period);
    RUN_TEST (test_connecting_zero_linger_does_not_wait);
    RUN_TEST (test_connecting_session_ends_with_the_output_of_its_ended_pipe);
    return UNITY_END ();
}
