/* SPDX-License-Identifier: MPL-2.0 */

//  What a peer gets of a connection that Core closes, and how long Core waits
//  for that peer.
//
//  An ordinary client must read the last message and then the normal end of the
//  connection, and its own sends must not fail. A ZLink peer must get every
//  reply that a ROUTER accepted before it was closed with a linger period.
//
//  A reset is a failure on every OS, though each shows it differently. Linux can
//  report a normal end to the read; the reset is then left in SO_ERROR or fails
//  the send.

#include "testutil.hpp"
#include "testutil_unity.hpp"

#include <boost/asio.hpp>
#include <boost/beast/core.hpp>
#include <boost/beast/websocket.hpp>
#ifdef ZLINK_HAVE_TLS
#include <boost/asio/ssl.hpp>
#include <boost/beast/ssl.hpp>
#include <boost/beast/websocket/ssl.hpp>
#endif

#include <atomic>
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <functional>
#include <future>
#include <memory>
#include <string>
#include <thread>
#include <utility>
#include <vector>

void setUp ()
{
}
void tearDown ()
{
}

namespace
{
namespace net = boost::asio;
namespace beast = boost::beast;
typedef net::ip::tcp tcp;
typedef std::chrono::steady_clock steady;

const char last_message[] = "session-closing";
//  How long Core waits at most for a peer to close, whatever the linger.
const int close_limit_ms = 1000;
//  Room for a loaded machine. Without a limit the calls would never return.
const int bounded_ms = 3 * close_limit_ms;
const int client_pause_ms = 200;
const int step_deadline_ms = 10000;
const uint64_t rcvhwm_bytes = 64 * 1024;

enum end_t
{
    end_disconnect_rid,
    end_close,
    end_ctx_term
};

enum client_sends_t
{
    //  The server application does not receive, so bytes are unread at the close.
    client_fills_server,
    //  Nothing is unread at the close. The client sends right after it.
    client_sends_after_close
};

int elapsed_ms (steady::time_point since_)
{
    return static_cast<int> (
      std::chrono::duration_cast<std::chrono::milliseconds> (steady::now () - since_).count ());
}

struct server_t
{
    void *ctx;
    void *socket;
    unsigned short port;
    zlink_routing_id_t rid;
    tls_test_files_t files;
};

void start_server (server_t *server_, const std::string &transport_)
{
    server_->ctx = zlink_ctx_new ();
    TEST_ASSERT_NOT_NULL (server_->ctx);
    server_->socket = zlink_socket (server_->ctx, ZLINK_SOCKET_STREAM);
    TEST_ASSERT_NOT_NULL (server_->socket);
    const zlink_stream_recv_mode_t mode = ZLINK_STREAM_RECV_MODE_RAW;
    TEST_ASSERT_SUCCESS_ERRNO (zlink_set_stream_option (
      server_->socket, ZLINK_STREAM_OPT_RECV_MODE, &mode, sizeof (mode)));
    TEST_ASSERT_SUCCESS_ERRNO (zlink_set_option (server_->socket, ZLINK_OPT_RCVHWM,
                                                 &rcvhwm_bytes, sizeof (rcvhwm_bytes)));
    TEST_ASSERT_SUCCESS_ERRNO (zlink_set_option (server_->socket, ZLINK_OPT_RCVTIMEO,
                                                 &step_deadline_ms, sizeof (step_deadline_ms)));
#ifdef ZLINK_HAVE_TLS
    if (transport_ == "tls" || transport_ == "wss") {
        server_->files = make_tls_test_files ();
        TEST_ASSERT_SUCCESS_ERRNO (zlink_set_option (server_->socket, ZLINK_OPT_TLS_CERT,
                                                     server_->files.server_cert.data (),
                                                     server_->files.server_cert.size ()));
        TEST_ASSERT_SUCCESS_ERRNO (zlink_set_option (server_->socket, ZLINK_OPT_TLS_KEY,
                                                     server_->files.server_key.data (),
                                                     server_->files.server_key.size ()));
    }
#endif
    const std::string address = transport_ + "://127.0.0.1:*";
    TEST_ASSERT_SUCCESS_ERRNO (zlink_bind (server_->socket, address.c_str ()));
    char endpoint[256];
    size_t size = sizeof (endpoint);
    TEST_ASSERT_SUCCESS_ERRNO (
      zlink_get_option (server_->socket, ZLINK_OPT_LAST_ENDPOINT, endpoint, &size));
    unsigned int port = 0;
    TEST_ASSERT_EQUAL_INT (1, sscanf (strrchr (endpoint, ':') + 1, "%u", &port));
    server_->port = static_cast<unsigned short> (port);
}

void remove_server_files (const server_t &server_)
{
    if (!server_.files.dir.empty ())
        cleanup_tls_test_files (server_.files);
}

//  Receives the first bytes of a connection and remembers which one it is.
void receive_first (server_t *server_)
{
    size_t size = 0;
    while (size == 0) {
        zlink_msg_t part;
        TEST_ASSERT_SUCCESS_ERRNO (zlink_msg_init (&part));
        const zlink_routing_id_t *rid = NULL;
        size_t count = 0;
        TEST_ASSERT_EQUAL_INT (ZLINK_RECV_OK, zlink_recv (server_->socket, &rid, &part, 1, &count,
                                                          ZLINK_RECV_FLAGS_NONE));
        server_->rid = *rid;
        size = zlink_msg_size (&part);
        TEST_ASSERT_SUCCESS_ERRNO (zlink_msg_close (&part));
    }
}

void send_last_message (const server_t &server_)
{
    zlink_msg_t message;
    TEST_ASSERT_SUCCESS_ERRNO (zlink_msg_init_size (&message, strlen (last_message)));
    memcpy (zlink_msg_data (&message), last_message, strlen (last_message));
    TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_OK,
                           zlink_send_rid (server_.socket, &server_.rid, &message, 1,
                                           ZLINK_SEND_FLAGS_DONTWAIT, NULL, NULL));
}

tcp::endpoint server_address (const server_t &server_)
{
    return tcp::endpoint (net::ip::address_v4::loopback (), server_.port);
}

//  An ordinary client: one stream that sends and receives independently.
class client_t
{
  public:
    typedef std::function<void (const boost::system::error_code &, size_t)> handler_t;

    client_t (const std::string &transport_, const server_t &server_) :
        completed (0), read_ended (false), was_reset (false), _writing (false), _write_failed (false)
    {
        tcp::socket socket (_io);
        socket.connect (server_address (server_));
        if (transport_ == "tcp") {
            _tcp = std::make_shared<tcp::socket> (std::move (socket));
            use_stream (_tcp);
        } else if (transport_ == "ws") {
            const auto stream =
              std::make_shared<beast::websocket::stream<tcp::socket> > (std::move (socket));
            use_websocket (stream);
        }
#ifdef ZLINK_HAVE_TLS
        else {
            _tls = std::make_shared<net::ssl::context> (net::ssl::context::tls_client);
            _tls->set_verify_mode (net::ssl::verify_none);
            net::ssl::stream<tcp::socket> tls (std::move (socket), *_tls);
            tls.handshake (net::ssl::stream_base::client);
            if (transport_ == "tls")
                use_stream (std::make_shared<net::ssl::stream<tcp::socket> > (std::move (tls)));
            else
                use_websocket (
                  std::make_shared<beast::websocket::stream<net::ssl::stream<tcp::socket> > > (
                    std::move (tls)));
        }
#endif
        boost::system::error_code ec;
        _raw->set_option (tcp::no_delay (true), ec);
    }

    ~client_t () { close (); }

    void close ()
    {
        boost::system::error_code ec;
        _raw->close (ec);
        _io.restart ();
        _io.poll ();
    }

    void send_one (size_t size_)
    {
        _chunk.assign (size_, 'c');
        const size_t target = completed + size_;
        write_chunk (false);
        const steady::time_point start = steady::now ();
        while (completed < target && !_write_failed && elapsed_ms (start) < step_deadline_ms)
            run_for (1);
        TEST_ASSERT_TRUE_MESSAGE (completed == target, "the client could not send");
    }

    //  Sends until nothing more is taken: the server has stopped reading.
    void send_until_blocked ()
    {
        _chunk.assign (16 * 1024, 'c');
        write_chunk (true);
        const steady::time_point start = steady::now ();
        size_t before;
        do {
            before = completed;
            run_for (client_pause_ms);
            TEST_ASSERT_FALSE_MESSAGE (_write_failed, "the client could not send");
            TEST_ASSERT_LESS_THAN_INT (step_deadline_ms, elapsed_ms (start));
        } while (completed != before);
    }

    //  Sends small messages without reading. A failure shows in the read.
    void send_for (int milliseconds_)
    {
        _chunk.assign (16, 'c');
        const steady::time_point start = steady::now ();
        while (elapsed_ms (start) < milliseconds_) {
            if (!_writing && !_write_failed)
                write_chunk (false);
            run_for (5);
        }
    }

    //  Reads everything up to the end of the connection and notes how it ended.
    //  Later the server gives up on this client, and that may reset it.
    void read_to_end ()
    {
        read_next ();
        const steady::time_point start = steady::now ();
        while (!read_ended && elapsed_ms (start) < step_deadline_ms)
            run_for (5);

        //  TLS and WebSocket report the end in their own way, so ask the socket.
        char byte;
        _raw->non_blocking (true);
        _raw->read_some (net::buffer (&byte, 1), raw_end);
        net::detail::socket_option::integer<SOL_SOCKET, SO_ERROR> pending;
        _raw->get_option (pending);
        was_reset = pending.value () != 0 || is_reset (write_error) || is_reset (read_error);
    }

    static bool is_reset (const boost::system::error_code &ec_)
    {
        return ec_ == net::error::connection_reset || ec_ == net::error::connection_aborted
               || ec_ == net::error::broken_pipe;
    }

    size_t completed;
    std::string received;
    bool read_ended;
    boost::system::error_code read_error;
    boost::system::error_code write_error;
    boost::system::error_code raw_end;
    //  A reset arrived. It can show in a read, in a send or only on the socket.
    bool was_reset;

  private:
    template <typename stream_t> void use_stream (const std::shared_ptr<stream_t> &stream_)
    {
        _raw = &beast::get_lowest_layer (*stream_);
        _write = [stream_] (net::const_buffer data_, handler_t handler_) {
            net::async_write (*stream_, data_, handler_);
        };
        _read = [stream_] (net::mutable_buffer data_, handler_t handler_) {
            stream_->async_read_some (data_, handler_);
        };
    }

    template <typename stream_t> void use_websocket (const std::shared_ptr<stream_t> &stream_)
    {
        _raw = &beast::get_lowest_layer (*stream_);
        stream_->binary (true);
        stream_->handshake ("127.0.0.1", "/");
        _write = [stream_] (net::const_buffer data_, handler_t handler_) {
            stream_->async_write (data_, handler_);
        };
        _read = [stream_] (net::mutable_buffer data_, handler_t handler_) {
            stream_->async_read_some (data_, handler_);
        };
    }

    void write_chunk (bool repeat_)
    {
        _writing = true;
        _write (net::buffer (_chunk),
                [this, repeat_] (const boost::system::error_code &ec_, size_t size_) {
                    _writing = false;
                    if (ec_) {
                        _write_failed = true;
                        write_error = ec_;
                        return;
                    }
                    completed += size_;
                    if (repeat_)
                        write_chunk (true);
                });
    }

    void read_next ()
    {
        _read (net::buffer (_input), [this] (const boost::system::error_code &ec_, size_t size_) {
            received.append (_input, size_);
            if (ec_) {
                read_ended = true;
                read_error = ec_;
                return;
            }
            read_next ();
        });
    }

    void run_for (int milliseconds_)
    {
        _io.restart ();
        _io.run_for (std::chrono::milliseconds (milliseconds_));
    }

    net::io_context _io;
#ifdef ZLINK_HAVE_TLS
    std::shared_ptr<net::ssl::context> _tls;
#endif
    std::shared_ptr<tcp::socket> _tcp;
    tcp::socket *_raw;
    std::function<void (net::const_buffer, handler_t)> _write;
    std::function<void (net::mutable_buffer, handler_t)> _read;
    std::vector<char> _chunk;
    char _input[4096];
    bool _writing;
    bool _write_failed;
};

void check_last_message_and_end (const client_t &client_)
{
    TEST_ASSERT_TRUE_MESSAGE (client_.read_ended, "the connection did not end");
    TEST_ASSERT_EQUAL_STRING (last_message, client_.received.c_str ());
    const std::string detail = "read: " + client_.read_error.message ()
                               + ", send: " + client_.write_error.message ()
                               + ", socket: " + client_.raw_end.message ();
    TEST_ASSERT_FALSE_MESSAGE (client_.was_reset, ("reset, " + detail).c_str ());
    TEST_ASSERT_TRUE_MESSAGE (client_.raw_end == net::error::eof, detail.c_str ());
}

//  The case that test_client_reads_the_last_message_and_the_end runs.
std::string case_name;
std::string case_transport;
end_t case_end;
client_sends_t case_client_sends;
}

void test_client_reads_the_last_message_and_the_end ()
{
    if (!zlink_has (case_transport.c_str ()))
        TEST_IGNORE_MESSAGE ("transport unavailable");
    server_t server = {};
    start_server (&server, case_transport);
    client_t client (case_transport, server);
    client.send_one (1);
    receive_first (&server);
    if (case_client_sends == client_fills_server)
        client.send_until_blocked ();

    send_last_message (server);
    int term_ms = 0;
    std::thread term;
    if (case_end == end_disconnect_rid)
        TEST_ASSERT_SUCCESS_ERRNO (zlink_disconnect_rid (server.socket, &server.rid));
    else
        TEST_ASSERT_SUCCESS_ERRNO (zlink_close (server.socket));
    if (case_end == end_ctx_term)
        term = std::thread ([&server, &term_ms] () {
            const steady::time_point start = steady::now ();
            zlink_ctx_term (server.ctx);
            term_ms = elapsed_ms (start);
        });

    const size_t before_post_close = client.completed;
    if (case_client_sends == client_sends_after_close)
        client.send_for (client_pause_ms);
    else
        msleep (client_pause_ms);

    client.read_to_end ();
    client.close ();
    //  A failed check leaves this function, so join first.
    if (term.joinable ())
        term.join ();
    if (case_client_sends == client_sends_after_close) {
        const std::string detail = "send: " + client.write_error.message ();
        TEST_ASSERT_FALSE_MESSAGE (static_cast<bool> (client.write_error), detail.c_str ());
        TEST_ASSERT_GREATER_THAN_UINT64 (before_post_close, client.completed);
    }
    check_last_message_and_end (client);
    TEST_ASSERT_LESS_THAN_INT (bounded_ms, term_ms);

    if (case_end == end_disconnect_rid)
        TEST_ASSERT_SUCCESS_ERRNO (zlink_close (server.socket));
    if (case_end != end_ctx_term)
        TEST_ASSERT_SUCCESS_ERRNO (zlink_ctx_term (server.ctx));
    remove_server_files (server);
}

namespace
{
void run_every_case ()
{
    const char *const transports[] = {"tcp", "tls", "ws", "wss"};
    const char *const ends[] = {"disconnect_rid", "close", "ctx_term"};
    const char *const inputs[] = {"unread input", "late input"};
    for (int transport = 0; transport != 4; ++transport)
        for (int end = 0; end != 3; ++end)
            for (int input = 0; input != 2; ++input) {
                case_transport = transports[transport];
                case_end = static_cast<end_t> (end);
                case_client_sends = static_cast<client_sends_t> (input);
                case_name =
                  case_transport + " " + ends[end] + ", " + inputs[input];
                UnityDefaultTestRun (test_client_reads_the_last_message_and_the_end,
                                     case_name.c_str (), __LINE__);
            }
}

//  Plain connections that the server knows about.
void connect_peers (server_t *server_,
                    net::io_context *io_,
                    size_t count_,
                    std::vector<tcp::socket> *peers_)
{
    for (size_t i = 0; i != count_; ++i) {
        peers_->emplace_back (*io_);
        peers_->back ().connect (server_address (*server_));
        net::write (peers_->back (), net::buffer ("x", 1));
        receive_first (server_);
    }
}

int close_and_term (const server_t &server_)
{
    const steady::time_point start = steady::now ();
    TEST_ASSERT_SUCCESS_ERRNO (zlink_close (server_.socket));
    TEST_ASSERT_SUCCESS_ERRNO (zlink_ctx_term (server_.ctx));
    return elapsed_ms (start);
}

//  Peers that never close, each with input that the server has not read. The
//  waits of the connections run side by side, so their number does not add up.
int term_with_peers_that_never_close (int linger_)
{
    server_t server = {};
    start_server (&server, "tcp");
    net::io_context io;
    std::vector<tcp::socket> peers;
    connect_peers (&server, &io, 100, &peers);
    const std::vector<char> unread (32 * 1024, 'c');
    for (size_t i = 0; i != peers.size (); ++i)
        net::write (peers[i], net::buffer (unread));
    TEST_ASSERT_SUCCESS_ERRNO (
      zlink_set_option (server.socket, ZLINK_OPT_LINGER, &linger_, sizeof (linger_)));
    return close_and_term (server);
}
}

//  A wait never ends early, but a loaded machine can add any time to it. So the
//  lower bounds are exact and the upper one only shows that there is an end.
//  unittest_asio_closing_connections checks the length of the wait itself.
void test_linger_zero_ends_when_peers_never_close ()
{
    TEST_ASSERT_LESS_THAN_INT (bounded_ms, term_with_peers_that_never_close (0));
}

void test_short_linger_bounds_the_wait_for_peers ()
{
    const int linger = 200;
    const int took = term_with_peers_that_never_close (linger);
    TEST_ASSERT_GREATER_OR_EQUAL_INT (linger - 1, took);
    TEST_ASSERT_LESS_THAN_INT (bounded_ms, took);
}

void test_long_linger_waits_for_peers_no_longer_than_the_limit ()
{
    const int took = term_with_peers_that_never_close (30000);
    TEST_ASSERT_GREATER_OR_EQUAL_INT (close_limit_ms - 1, took);
    TEST_ASSERT_LESS_THAN_INT (bounded_ms, took);
}

void test_infinite_linger_waits_for_peers_no_longer_than_the_limit ()
{
    const int took = term_with_peers_that_never_close (-1);
    TEST_ASSERT_GREATER_OR_EQUAL_INT (close_limit_ms - 1, took);
    TEST_ASSERT_LESS_THAN_INT (bounded_ms, took);
}

void test_ctx_term_ends_every_connection_normally_when_peers_close ()
{
    server_t server = {};
    start_server (&server, "tcp");
    net::io_context io;
    std::vector<tcp::socket> peers;
    connect_peers (&server, &io, 100, &peers);
    char byte;
    size_t normal_ends = 0;
    for (size_t i = 0; i != peers.size (); ++i)
        peers[i].async_read_some (
          net::buffer (&byte, 1),
          [&peers, &normal_ends, i] (const boost::system::error_code &ec_, size_t) {
              if (ec_ == net::error::eof)
                  ++normal_ends;
              boost::system::error_code ignored;
              peers[i].close (ignored);
          });
    std::thread reader ([&io] () { io.run (); });
    const int took = close_and_term (server);
    reader.join ();
    TEST_ASSERT_EQUAL_UINT (peers.size (), normal_ends);
    TEST_ASSERT_LESS_THAN_INT (bounded_ms, took);
}

//  A peer that never stops sending must not keep the connection.
void test_peer_that_keeps_sending_is_cut_off ()
{
    server_t server = {};
    start_server (&server, "tcp");
    net::io_context io;
    std::vector<tcp::socket> peers;
    connect_peers (&server, &io, 1, &peers);
    TEST_ASSERT_SUCCESS_ERRNO (zlink_disconnect_rid (server.socket, &server.rid));

    const steady::time_point start = steady::now ();
    const std::vector<char> data (16 * 1024, 'c');
    boost::system::error_code ec;
    size_t sent = 0;
    while (!ec && elapsed_ms (start) < step_deadline_ms)
        sent += net::write (peers[0], net::buffer (data), ec);
    const int took = elapsed_ms (start);
    peers.clear ();
    close_and_term (server);
    TEST_ASSERT_TRUE_MESSAGE (static_cast<bool> (ec), "the peer was not cut off");
    TEST_ASSERT_TRUE_MESSAGE (client_t::is_reset (ec),
                              ("unexpected write error: " + ec.message ()).c_str ());
    TEST_ASSERT_GREATER_THAN_UINT64 (0, sent);
    TEST_ASSERT_LESS_THAN_INT (bounded_ms, took);
}

namespace
{
const size_t reply_count = 16;
const size_t reply_size = 1400 * 1024;
//  Enough to tell the Application connection from the Completion connection.
const size_t request_size = 4096;
//  The sockets between the ROUTER and the relay hold much less than 4 MiB. So
//  until this much has passed, the ROUTER still has replies to write.
const size_t reply_margin_bytes = 4 * 1024 * 1024;
const size_t checked_reply_bytes = reply_count * reply_size - reply_margin_bytes;
const int small_buffer = 64 * 1024;
const int peer_type_of_case[] = {ZLINK_SOCKET_DEALER, ZLINK_SOCKET_ROUTER};
int case_peer_type;
//  The peer ends its side of the Application connection right after the close.
bool case_peer_ends_application;

void set_int (void *socket_, zlink_option_t option_, int value_)
{
    TEST_ASSERT_SUCCESS_ERRNO (zlink_set_option (socket_, option_, &value_, sizeof (value_)));
}

void set_bytes (void *socket_, zlink_option_t option_, uint64_t value_)
{
    TEST_ASSERT_SUCCESS_ERRNO (zlink_set_option (socket_, option_, &value_, sizeof (value_)));
}

void set_text (void *socket_, zlink_option_t option_, const std::string &value_)
{
    TEST_ASSERT_SUCCESS_ERRNO (
      zlink_set_option (socket_, option_, value_.data (), value_.size ()));
}

zlink_submit_result_t send_small (void *peer_, const zlink_routing_id_t &router_)
{
    zlink_msg_t message;
    TEST_ASSERT_SUCCESS_ERRNO (zlink_msg_init_size (&message, 8));
    memset (zlink_msg_data (&message), 'd', 8);
    return case_peer_type == ZLINK_SOCKET_DEALER
             ? zlink_send (peer_, &message, 1, ZLINK_SEND_FLAGS_DONTWAIT, NULL, NULL)
             : zlink_send_rid (peer_, &router_, &message, 1, ZLINK_SEND_FLAGS_DONTWAIT, NULL,
                               NULL);
}

//  Stands between a ROUTER and its ZLink peer and passes on the bytes of every
//  connection. It can hold back what the ROUTER sends, so a test decides what
//  happens while replies are still being written.
class relay_t
{
  public:
    explicit relay_t (const std::string &router_endpoint_) :
        _work (net::make_work_guard (_io)),
        _held (false),
        _replies (NULL),
        _application (NULL),
        _reply_bytes (0),
        _router_rcvbuf_bytes (0),
        _application_ended_first (false)
    {
        const std::string scheme = router_endpoint_.substr (0, router_endpoint_.find (':'));
#ifdef BOOST_ASIO_HAS_LOCAL_SOCKETS
        if (scheme == "ipc") {
            const std::string path = router_endpoint_.substr (strlen ("ipc://"));
            _path = path + "-relay";
            _router = net::local::stream_protocol::endpoint (path);
            _local.reset (new net::local::stream_protocol::acceptor (
              _io, net::local::stream_protocol::endpoint (_path)));
            _endpoint = "ipc://" + _path;
            accept_next (*_local);
        } else
#endif
        {
            const std::string host = "127.0.0.1:";
            const size_t port = router_endpoint_.find (host) + host.size ();
            const size_t end = router_endpoint_.find_first_not_of ("0123456789", port);
            _router = tcp::endpoint (
              net::ip::address_v4::loopback (),
              static_cast<unsigned short> (atoi (router_endpoint_.c_str () + port)));
            _tcp.reset (new tcp::acceptor (
              _io, tcp::endpoint (net::ip::address_v4::loopback (), 0)));
            _endpoint = router_endpoint_.substr (0, port)
                        + std::to_string (_tcp->local_endpoint ().port ())
                        + (end == std::string::npos ? "" : router_endpoint_.substr (end));
            accept_next (*_tcp);
        }
        _thread = std::thread ([this] () { _io.run (); });
    }

    ~relay_t ()
    {
        _io.stop ();
        _thread.join ();
        if (!_path.empty ())
            std::remove (_path.c_str ());
    }

    const std::string &endpoint () const { return _endpoint; }

    //  From now on what the ROUTER sends stays here. All requests have passed.
    //  Returns the number of connections.
    size_t hold_replies ()
    {
        size_t count = 0;
        run ([this, &count] () {
            _held = true;
            count = _links.size ();
            _replies = _links[0].get ();
            if (count == 1)
                return;
            _application = _links[1].get ();
            if (_application->from_peer < _replies->from_peer)
                std::swap (_application, _replies);
        });
        return count;
    }

    void end_application_of_peer ()
    {
        run ([this] () { end_sending (&_application->router); });
    }

    void release_replies ()
    {
        run ([this] () {
            _held = false;
            for (size_t i = 0; i != _links.size (); ++i)
                if (_links[i]->held != 0)
                    pass_to_peer (_links[i].get ());
        });
    }

    //  What the ROUTER got from its peer.
    size_t bytes_from_peer ()
    {
        size_t bytes = 0;
        run ([this, &bytes] () {
            for (size_t i = 0; i != _links.size (); ++i)
                bytes += _links[i]->from_peer;
        });
        return bytes;
    }

    size_t reply_bytes ()
    {
        size_t bytes = 0;
        run ([this, &bytes] () { bytes = _reply_bytes; });
        return bytes;
    }

    std::string setup_error ()
    {
        std::string error;
        run ([this, &error] () { error = _setup_error; });
        return error;
    }

    std::string peek_error ()
    {
        std::string error;
        run ([this, &error] () { error = _peek_error; });
        return error;
    }

    int router_rcvbuf_bytes ()
    {
        int bytes = 0;
        run ([this, &bytes] () { bytes = _router_rcvbuf_bytes; });
        return bytes;
    }

    //  The ROUTER ended the Application connection with replies still to write.
    bool application_ended_first ()
    {
        bool ended = false;
        run ([this, &ended] () { ended = _application_ended_first; });
        return ended;
    }

  private:
    typedef net::generic::stream_protocol::socket socket_t;

    struct link_t
    {
        explicit link_t (net::io_context &io_) :
            peer (io_), router (io_), from_peer (0), held (0), passing (false), router_ended (false)
        {
        }
        socket_t peer;
        socket_t router;
        size_t from_peer;
        //  Bytes in to_peer that are held back or still being written to peer.
        size_t held;
        bool passing;
        bool router_ended;
        char to_router[16 * 1024];
        char to_peer[small_buffer];
    };

    template <typename function_t> void run (function_t function_)
    {
        const std::shared_ptr<std::promise<void> > done = std::make_shared<std::promise<void> > ();
        net::post (_io, [&function_, done] () {
            function_ ();
            done->set_value ();
        });
        done->get_future ().wait ();
    }

    static void end_sending (socket_t *socket_)
    {
        boost::system::error_code ignored;
        socket_->shutdown (socket_t::shutdown_send, ignored);
    }

    void record_setup_error (const char *step_, const boost::system::error_code &ec_)
    {
        if (_setup_error.empty ())
            _setup_error = std::string (step_) + ": " + ec_.message ();
    }

    template <typename acceptor_t> void accept_next (acceptor_t &acceptor_)
    {
        const std::shared_ptr<link_t> link = std::make_shared<link_t> (_io);
        acceptor_.async_accept (
          link->peer, [this, &acceptor_, link] (const boost::system::error_code &ec_) {
              if (ec_)
                  return;
              accept_next (acceptor_);
              boost::system::error_code ec;
              link->router.open (_router.protocol (), ec);
              if (ec) {
                  record_setup_error ("open", ec);
                  return;
              }
              link->router.set_option (net::socket_base::receive_buffer_size (small_buffer), ec);
              if (ec) {
                  record_setup_error ("set receive buffer", ec);
                  return;
              }
              net::socket_base::receive_buffer_size actual_rcvbuf;
              link->router.get_option (actual_rcvbuf, ec);
              if (ec) {
                  record_setup_error ("get receive buffer", ec);
                  return;
              }
              if (actual_rcvbuf.value () > _router_rcvbuf_bytes)
                  _router_rcvbuf_bytes = actual_rcvbuf.value ();
              link->router.connect (_router, ec);
              if (ec) {
                  record_setup_error ("connect", ec);
                  return;
              }
              boost::system::error_code ignored;
              link->router.set_option (tcp::no_delay (true), ignored);
              link->peer.set_option (tcp::no_delay (true), ignored);
              _links.push_back (link);
              read_peer (link.get ());
              read_router (link.get ());
          });
    }

    void read_peer (link_t *link_)
    {
        link_->peer.async_read_some (
          net::buffer (link_->to_router),
          [this, link_] (const boost::system::error_code &ec_, size_t size_) {
              if (ec_) {
                  end_sending (&link_->router);
                  return;
              }
              net::async_write (link_->router, net::buffer (link_->to_router, size_),
                                [this, link_] (const boost::system::error_code &ec_, size_t size_) {
                                    if (ec_)
                                        return;
                                    link_->from_peer += size_;
                                    read_peer (link_);
                                });
          });
    }

    void read_router (link_t *link_)
    {
        link_->router.async_read_some (
          net::buffer (link_->to_peer),
          [this, link_] (const boost::system::error_code &ec_, size_t size_) {
              if (ec_) {
                  on_router_end (link_);
                  return;
              }
              link_->held = size_;
              if (!_held)
                  pass_to_peer (link_);
          });
    }

    void pass_to_peer (link_t *link_)
    {
        if (link_->passing)
            return;
        link_->passing = true;
        const size_t size = link_->held;
        net::async_write (link_->peer, net::buffer (link_->to_peer, size),
                          [this, link_] (const boost::system::error_code &ec_, size_t size_) {
                              link_->passing = false;
                              link_->held = 0;
                              if (ec_) {
                                  //  Without its peer the ROUTER has to end, too.
                                  boost::system::error_code ignored;
                                  link_->router.close (ignored);
                                  return;
                              }
                              if (link_ == _replies)
                                  count_replies (size_);
                              read_router (link_);
                          });
    }

    void count_replies (size_t size_)
    {
        const bool was_checked = checked ();
        _reply_bytes += size_;
        if (!was_checked && checked () && _application && !_application->router_ended
            && is_at_end (&_application->router))
            _application_ended_first = true;
    }

    bool checked () const { return _reply_bytes >= checked_reply_bytes; }

    bool is_at_end (socket_t *socket_)
    {
        boost::system::error_code ec;
        socket_->non_blocking (true, ec);
        if (ec) {
            record_setup_error ("non_blocking", ec);
            return false;
        }
        char byte;
        socket_->receive (net::buffer (&byte, 1), net::socket_base::message_peek, ec);
        if (!ec || ec == net::error::would_block || ec == net::error::try_again)
            return false;
        if (ec == net::error::eof || client_t::is_reset (ec))
            return true;
        if (_peek_error.empty ())
            _peek_error = "peek: " + ec.message ();
        return false;
    }

    //  Forwards each end in the order it is observed. If Application ends while
    //  Completion still has held bytes, unread data, or no EOF yet, the order is wrong.
    void on_router_end (link_t *link_)
    {
        link_->router_ended = true;
        if (link_ == _application && _replies && !_replies->router_ended
            && (_replies->held != 0 || !is_at_end (&_replies->router)))
            _application_ended_first = true;
        end_sending (&link_->peer);
    }

    net::io_context _io;
    net::executor_work_guard<net::io_context::executor_type> _work;
    std::unique_ptr<tcp::acceptor> _tcp;
#ifdef BOOST_ASIO_HAS_LOCAL_SOCKETS
    std::unique_ptr<net::local::stream_protocol::acceptor> _local;
#endif
    std::string _path;
    std::string _endpoint;
    net::generic::stream_protocol::endpoint _router;
    std::vector<std::shared_ptr<link_t> > _links;
    bool _held;
    link_t *_replies;
    link_t *_application;
    size_t _reply_bytes;
    int _router_rcvbuf_bytes;
    std::string _setup_error;
    std::string _peek_error;
    bool _application_ended_first;
    std::thread _thread;
};
}

void test_zlink_peer_receives_every_accepted_reply ()
{
    if (!zlink_has (case_transport.c_str ()))
        TEST_IGNORE_MESSAGE ("transport unavailable");
    const bool secure = case_transport == "tls" || case_transport == "wss";
    void *const router_ctx = zlink_ctx_new ();
    //  One I/O thread handles the events of all connections in turn.
    TEST_ASSERT_SUCCESS_ERRNO (zlink_ctx_set (router_ctx, ZLINK_IO_THREADS, 1));
    void *const peer_ctx = zlink_ctx_new ();
    void *const router = zlink_socket (router_ctx, ZLINK_SOCKET_ROUTER);
    void *const peer = zlink_socket (peer_ctx, static_cast<zlink_socket_type_t> (case_peer_type));
    TEST_ASSERT_NOT_NULL (router);
    TEST_ASSERT_NOT_NULL (peer);
    zlink_routing_id_t router_rid = {};
    router_rid.size = 6;
    memcpy (router_rid.data, "router", 6);
    TEST_ASSERT_SUCCESS_ERRNO (zlink_set_routing_id (router, "router", 6));
    TEST_ASSERT_SUCCESS_ERRNO (zlink_set_routing_id (peer, "peer", 4));

    set_int (router, ZLINK_OPT_LINGER, 30000);
    set_int (router, ZLINK_OPT_RCVTIMEO, step_deadline_ms);
    set_int (router, ZLINK_OPT_SNDBUF, small_buffer);
    set_bytes (router, ZLINK_OPT_SNDHWM, 4 * reply_count * reply_size);
    set_int (peer, ZLINK_OPT_LINGER, 0);
    set_int (peer, ZLINK_OPT_SNDTIMEO, step_deadline_ms);
    set_int (peer, ZLINK_OPT_RCVTIMEO, step_deadline_ms);
    set_bytes (peer, ZLINK_OPT_RCVHWM, reply_size);
    tls_test_files_t files;
    if (secure) {
        files = make_tls_test_files ();
        set_text (router, ZLINK_OPT_TLS_CERT, files.server_cert);
        set_text (router, ZLINK_OPT_TLS_KEY, files.server_key);
        set_text (peer, ZLINK_OPT_TLS_CA, files.ca_cert);
        set_text (peer, ZLINK_OPT_TLS_HOSTNAME, "localhost");
        set_int (peer, ZLINK_OPT_TLS_TRUST_SYSTEM, 0);
    }
    const std::string address =
      case_transport == "ipc" ? std::string ("ipc://*") : case_transport + "://127.0.0.1:*";
    TEST_ASSERT_SUCCESS_ERRNO (zlink_bind (router, address.c_str ()));
    char endpoint[256];
    size_t size = sizeof (endpoint);
    TEST_ASSERT_SUCCESS_ERRNO (
      zlink_get_option (router, ZLINK_OPT_LAST_ENDPOINT, endpoint, &size));
    relay_t relay (endpoint);
    TEST_ASSERT_SUCCESS_ERRNO (zlink_connect (peer, relay.endpoint ().c_str ()));

    for (size_t i = 0; i != reply_count; ++i) {
        const steady::time_point start = steady::now ();
        zlink_submit_result_t result;
        do {
            zlink_msg_t request;
            TEST_ASSERT_SUCCESS_ERRNO (zlink_msg_init_size (&request, request_size));
            zlink_completion_id_t id = 0;
            result = zlink_request (peer, case_peer_type == ZLINK_SOCKET_DEALER ? NULL : &router_rid,
                                    &request, 1, ZLINK_SEND_FLAGS_NONE, 60000, NULL, &id);
            //  A ROUTER does not know the route before the connection is ready.
            if (result != ZLINK_SUBMIT_OK)
                msleep (1);
        } while (result != ZLINK_SUBMIT_OK && elapsed_ms (start) < step_deadline_ms);
        TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_OK, result);
    }

    std::vector<std::pair<zlink_routing_id_t, zlink_reply_token_t> > requests;
    for (size_t i = 0; i != reply_count; ++i) {
        zlink_msg_t request;
        TEST_ASSERT_SUCCESS_ERRNO (zlink_msg_init (&request));
        const zlink_routing_id_t *source = NULL;
        zlink_reply_token_t token = 0;
        size_t count = 0;
        TEST_ASSERT_EQUAL_INT (ZLINK_RECV_OK, zlink_router_recv (router, &source, &token, &request,
                                                                1, &count, ZLINK_RECV_FLAGS_NONE));
        TEST_ASSERT_SUCCESS_ERRNO (zlink_msg_close (&request));
        requests.push_back (std::make_pair (*source, token));
    }

    const size_t connections = case_peer_type == ZLINK_SOCKET_DEALER ? 1 : 2;
    const size_t accepted = relay.hold_replies ();
    const std::string relay_error = relay.setup_error ();
    TEST_ASSERT_TRUE_MESSAGE (relay_error.empty (), relay_error.c_str ());
    TEST_ASSERT_EQUAL_UINT (connections, accepted);
    const int rcvbuf = relay.router_rcvbuf_bytes ();
    TEST_ASSERT_GREATER_THAN_INT (0, rcvbuf);
    TEST_ASSERT_LESS_THAN_INT (static_cast<int> (reply_margin_bytes / 2), rcvbuf);
    for (size_t i = 0; i != reply_count; ++i) {
        zlink_msg_t reply;
        TEST_ASSERT_SUCCESS_ERRNO (zlink_msg_init_size (&reply, reply_size));
        memset (zlink_msg_data (&reply), 'r', reply_size);
        TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_OK, zlink_reply (router, &requests[i].first,
                                                             requests[i].second, &reply, 1));
    }

    TEST_ASSERT_SUCCESS_ERRNO (zlink_close (router));
    std::thread term ([router_ctx] () { zlink_ctx_term (router_ctx); });

    //  The replies are held back, so the ROUTER is still writing them when this
    //  arrives.
    if (case_peer_ends_application)
        relay.end_application_of_peer ();
    else {
        const size_t before = relay.bytes_from_peer ();
        const steady::time_point start = steady::now ();
        send_small (peer, router_rid);
        while (relay.bytes_from_peer () == before && !relay.application_ended_first ()
               && elapsed_ms (start) < step_deadline_ms)
            msleep (1);
    }
    relay.release_replies ();

    size_t received = 0;
    for (size_t ended = 0; ended != reply_count;) {
        if (!case_peer_ends_application)
            send_small (peer, router_rid);
        zlink_completion_t completion = {};
        completion.struct_size = sizeof (completion);
        if (zlink_completion_recv (peer, &completion, ZLINK_RECV_FLAGS_NONE) != ZLINK_RECV_OK)
            break;
        if (completion.kind == ZLINK_COMPLETION_REQUEST)
            ++ended;
        if (completion.reply_part_count == 1 && completion.request_result == ZLINK_REQUEST_OK
            && zlink_msg_size (&completion.reply_parts[0]) == reply_size)
            ++received;
        zlink_completion_close (&completion);
    }
    TEST_ASSERT_SUCCESS_ERRNO (zlink_close (peer));
    TEST_ASSERT_SUCCESS_ERRNO (zlink_ctx_term (peer_ctx));
    term.join ();
    if (secure)
        cleanup_tls_test_files (files);
    const std::string setup_error = relay.setup_error ();
    TEST_ASSERT_TRUE_MESSAGE (setup_error.empty (), setup_error.c_str ());
    const std::string peek_error = relay.peek_error ();
    TEST_ASSERT_TRUE_MESSAGE (peek_error.empty (), peek_error.c_str ());
    TEST_ASSERT_FALSE (relay.application_ended_first ());
    TEST_ASSERT_EQUAL_UINT (reply_count, received);
}

namespace
{
void run_every_zlink_peer ()
{
    const char *const transports[] = {"tcp", "tls", "ws", "wss", "ipc"};
    const char *const peers[] = {"DEALER", "ROUTER"};
    for (int transport = 0; transport != 5; ++transport) {
        case_transport = transports[transport];
        case_peer_ends_application = false;
        for (int peer = 0; peer != 2; ++peer) {
            case_peer_type = peer_type_of_case[peer];
            case_name = case_transport + " " + peers[peer] + " receives every reply";
            UnityDefaultTestRun (test_zlink_peer_receives_every_accepted_reply, case_name.c_str (),
                                 __LINE__);
        }
        //  case_peer_type is ROUTER, which has an Application connection.
        case_peer_ends_application = true;
        case_name = case_transport + " Application connection ends last";
        UnityDefaultTestRun (test_zlink_peer_receives_every_accepted_reply, case_name.c_str (),
                             __LINE__);
    }
}
}

namespace
{
void accept_with_deadline (net::io_context *io_,
                           tcp::acceptor *acceptor_,
                           tcp::socket *socket_,
                           relay_t *relay_)
{
    bool accepted = false;
    boost::system::error_code accept_ec;
    std::string setup_error;
    acceptor_->async_accept (
      *socket_, [&accepted, &accept_ec] (const boost::system::error_code &ec_) {
          accept_ec = ec_;
          accepted = true;
      });
    const steady::time_point start = steady::now ();
    while (!accepted && elapsed_ms (start) < step_deadline_ms) {
        io_->restart ();
        io_->run_for (std::chrono::milliseconds (10));
        setup_error = relay_->setup_error ();
        if (!setup_error.empty ())
            break;
    }
    const bool accepted_before_deadline = accepted;
    if (!accepted_before_deadline) {
        boost::system::error_code ignored;
        acceptor_->cancel (ignored);
        io_->restart ();
        io_->run_for (std::chrono::milliseconds (100));
    }
    TEST_ASSERT_TRUE_MESSAGE (setup_error.empty (), setup_error.c_str ());
    TEST_ASSERT_TRUE_MESSAGE (accepted_before_deadline,
                              "relay did not connect to test router");
    TEST_ASSERT_FALSE_MESSAGE (static_cast<bool> (accept_ec), accept_ec.message ().c_str ());
}
}

void test_relay_reports_application_ending_first ()
{
    net::io_context io;
    tcp::acceptor router (io, tcp::endpoint (net::ip::address_v4::loopback (), 0));
    relay_t relay ("tcp://127.0.0.1:" + std::to_string (router.local_endpoint ().port ()));
    const char *const colon = strrchr (relay.endpoint ().c_str (), ':');
    TEST_ASSERT_NOT_NULL (colon);
    const tcp::endpoint relay_addr (net::ip::address_v4::loopback (),
                                    static_cast<unsigned short> (atoi (colon + 1)));

    tcp::socket peer_replies (io);
    tcp::socket router_replies (io);
    peer_replies.connect (relay_addr);
    accept_with_deadline (&io, &router, &router_replies, &relay);

    tcp::socket peer_application (io);
    tcp::socket router_application (io);
    peer_application.connect (relay_addr);
    accept_with_deadline (&io, &router, &router_application, &relay);

    const std::vector<char> request (request_size, 'q');
    std::vector<char> request_in (request_size);
    net::write (peer_application, net::buffer (request));
    net::read (router_application, net::buffer (request_in));
    const steady::time_point id_start = steady::now ();
    while (relay.bytes_from_peer () < request_size && elapsed_ms (id_start) < step_deadline_ms)
        msleep (1);
    TEST_ASSERT_EQUAL_UINT (request_size, relay.bytes_from_peer ());

    const std::string relay_error = relay.setup_error ();
    TEST_ASSERT_TRUE_MESSAGE (relay_error.empty (), relay_error.c_str ());
    TEST_ASSERT_EQUAL_UINT (2, relay.hold_replies ());
    const int rcvbuf = relay.router_rcvbuf_bytes ();
    TEST_ASSERT_GREATER_THAN_INT (0, rcvbuf);
    TEST_ASSERT_LESS_THAN_INT (static_cast<int> (reply_margin_bytes / 2), rcvbuf);
    relay.release_replies ();

    //  Push past the checked byte mark first, then hold further reply bytes and
    //  end Application before Completion.
    const size_t initial_bytes = checked_reply_bytes + 64 * 1024;
    std::thread writer ([&router_replies, initial_bytes] () {
        const std::vector<char> chunk (64 * 1024, 'r');
        boost::system::error_code ec;
        for (size_t sent = 0; sent < initial_bytes && !ec;) {
            const size_t take = std::min (chunk.size (), initial_bytes - sent);
            sent += net::write (router_replies, net::buffer (chunk.data (), take), ec);
        }
    });
    std::vector<char> sink (64 * 1024);
    for (size_t got = 0; got < initial_bytes;) {
        const size_t take = std::min (sink.size (), initial_bytes - got);
        got += net::read (peer_replies, net::buffer (sink.data (), take));
    }
    writer.join ();
    const steady::time_point count_start = steady::now ();
    while (relay.reply_bytes () < initial_bytes && elapsed_ms (count_start) < step_deadline_ms)
        msleep (1);
    TEST_ASSERT_GREATER_OR_EQUAL_UINT64 (initial_bytes, relay.reply_bytes ());
    TEST_ASSERT_FALSE (relay.application_ended_first ());

    TEST_ASSERT_EQUAL_UINT (2, relay.hold_replies ());
    boost::system::error_code ec;
    net::write (router_replies, net::buffer (sink), ec);
    TEST_ASSERT_FALSE_MESSAGE (static_cast<bool> (ec), ec.message ().c_str ());
    router_application.shutdown (tcp::socket::shutdown_send, ec);
    TEST_ASSERT_FALSE_MESSAGE (static_cast<bool> (ec), ec.message ().c_str ());

    char byte;
    boost::system::error_code end_ec;
    bool ended = false;
    peer_application.async_read_some (
      net::buffer (&byte, 1), [&end_ec, &ended] (const boost::system::error_code &ec_, size_t) {
          end_ec = ec_;
          ended = true;
      });
    const steady::time_point wait_start = steady::now ();
    while (!ended && elapsed_ms (wait_start) < step_deadline_ms) {
        io.restart ();
        io.run_for (std::chrono::milliseconds (10));
    }
    boost::system::error_code ignored;
    router_replies.close (ignored);
    router_application.close (ignored);
    peer_replies.close (ignored);
    peer_application.close (ignored);
    TEST_ASSERT_TRUE_MESSAGE (ended, "application EOF was not forwarded");
    TEST_ASSERT_TRUE_MESSAGE (end_ec == net::error::eof, end_ec.message ().c_str ());
    const std::string setup_error = relay.setup_error ();
    TEST_ASSERT_TRUE_MESSAGE (setup_error.empty (), setup_error.c_str ());
    const std::string peek_error = relay.peek_error ();
    TEST_ASSERT_TRUE_MESSAGE (peek_error.empty (), peek_error.c_str ());
    TEST_ASSERT_TRUE_MESSAGE (relay.application_ended_first (),
                              "relay did not report application ending first");
}

int main ()
{
    setup_test_environment ();
    UNITY_BEGIN ();
    run_every_case ();
    run_every_zlink_peer ();
    RUN_TEST (test_relay_reports_application_ending_first);
    RUN_TEST (test_linger_zero_ends_when_peers_never_close);
    RUN_TEST (test_short_linger_bounds_the_wait_for_peers);
    RUN_TEST (test_long_linger_waits_for_peers_no_longer_than_the_limit);
    RUN_TEST (test_infinite_linger_waits_for_peers_no_longer_than_the_limit);
    RUN_TEST (test_ctx_term_ends_every_connection_normally_when_peers_close);
    RUN_TEST (test_peer_that_keeps_sending_is_cut_off);
    return UNITY_END ();
}
