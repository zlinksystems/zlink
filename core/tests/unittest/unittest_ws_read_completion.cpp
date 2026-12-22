/* SPDX-License-Identifier: MPL-2.0 */

#include "../testutil_unity.hpp"

#include "transports/tcp/tcp_transport.hpp"
#include "transports/ws/ws_transport.hpp"
#include "transports/ws/ws_transport_common_internal.hpp"

#include <unity.h>
#include <cstdlib>
#include <cstring>

#if defined ZLINK_IOTHREAD_POLLER_USE_ASIO && defined ZLINK_HAVE_ASIO_WS

#if defined ZLINK_HAVE_ASIO_WSS
#include <boost/asio/ssl.hpp>
#include <boost/beast/websocket/ssl.hpp>
#include "../certs/test_certs.hpp"
#include "transports/tls/ssl_transport.hpp"
#include "transports/tls/wss_transport.hpp"
#endif

#include <cerrno>
#include <functional>
#include <memory>
#include <new>
#include <string>
#include <vector>

//  The tests run on one thread.
static size_t heap_allocations = 0;

void *operator new (size_t size_)
{
    ++heap_allocations;
    void *const result = std::malloc (size_ ? size_ : 1);
    if (!result)
        throw std::bad_alloc ();
    return result;
}

void operator delete (void *value_) noexcept { std::free (value_); }
void operator delete (void *value_, size_t) noexcept { std::free (value_); }

namespace
{
namespace net = boost::asio;
namespace beast = boost::beast;
namespace ws = beast::websocket;
namespace common = zlink::ws_transport_common_internal;
typedef boost::system::error_code error_t;

class scripted_stream_t
{
  public:
    typedef net::io_context::executor_type executor_type;

    explicit scripted_stream_t (net::io_context &io_) :
        reads (0), read_calls (0), cancelled (false), immediate_read (0),
        _executor (io_.get_executor ())
    {
    }

    executor_type get_executor () noexcept { return _executor; }

    template <typename Buffers>
    size_t read_some (const Buffers &buffers_, error_t &ec_)
    {
        if (cancelled) {
            ec_ = net::error::operation_aborted;
            return 0;
        }
        if (reads == input.size ()) {
            ec_ = net::error::eof;
            return 0;
        }
        ec_.clear ();
        const auto &chunk = input[reads++];
        return net::buffer_copy (buffers_, net::buffer (chunk));
    }

    template <typename Buffers>
    size_t read_some (const Buffers &buffers_)
    {
        error_t ec;
        const size_t n = read_some (buffers_, ec);
        if (ec)
            throw boost::system::system_error (ec);
        return n;
    }

    template <typename Buffers, typename Handler>
    void async_read_some (const Buffers &buffers_, Handler &&handler_)
    {
        if (++read_calls == immediate_read) {
            error_t ec;
            const size_t n = read_some (buffers_, ec);
            const auto ex = net::get_associated_immediate_executor (handler_, _executor);
            net::dispatch (ex, net::prepend (std::forward<Handler> (handler_), ec, n));
            return;
        }
        net::post (_executor,
                   [this, buffers = buffers_,
                    handler = std::forward<Handler> (handler_)] () mutable {
                       error_t ec;
                       const size_t n = read_some (buffers, ec);
                       handler (ec, n);
                       if (after_read)
                           after_read ();
                   });
    }

    template <typename Buffers>
    size_t write_some (const Buffers &buffers_, error_t &ec_)
    {
        ec_.clear ();
        for (auto it = net::buffer_sequence_begin (buffers_);
             it != net::buffer_sequence_end (buffers_); ++it) {
            const net::const_buffer bytes (*it);
            output.append (static_cast<const char *> (bytes.data ()), bytes.size ());
        }
        return net::buffer_size (buffers_);
    }

    template <typename Buffers>
    size_t write_some (const Buffers &buffers_)
    {
        error_t ignored;
        return write_some (buffers_, ignored);
    }

    template <typename Buffers, typename Handler>
    void async_write_some (const Buffers &buffers_, Handler &&handler_)
    {
        error_t ec;
        const auto n = write_some (buffers_, ec);
        net::post (_executor, net::prepend (std::forward<Handler> (handler_), ec, n));
    }

    friend void teardown (beast::role_type, scripted_stream_t &, error_t &ec_)
    {
        ec_.clear ();
    }

    friend void beast_close_socket (scripted_stream_t &stream_)
    {
        stream_.cancelled = true;
    }

    template <typename Handler>
    friend void async_teardown (beast::role_type, scripted_stream_t &stream_,
                                Handler &&handler_)
    {
        net::post (stream_._executor,
                   net::prepend (std::forward<Handler> (handler_), error_t ()));
    }

    std::vector<std::string> input;
    std::string output;
    size_t reads;
    size_t read_calls;
    bool cancelled;
    size_t immediate_read;
    std::function<void ()> after_read;

  private:
    executor_type _executor;
};

template <typename NextLayer>
struct connection_t
{
    template <typename... Args>
    explicit connection_t (Args &&...args_) : stream (std::forward<Args> (args_)...)
    {
    }

    void accept ()
    {
        beast::http::request<beast::http::empty_body> request (
          beast::http::verb::get, "/", 11);
        request.set (beast::http::field::host, "localhost");
        request.set (beast::http::field::upgrade, "websocket");
        request.set (beast::http::field::connection, "Upgrade");
        request.set (beast::http::field::sec_websocket_version, "13");
        request.set (beast::http::field::sec_websocket_key, "dGhlIHNhbXBsZSBub25jZQ==");
        stream.accept (request);
    }

    ws::stream<NextLayer> stream;
    zlink::asio_transport_read_opcode_state_t read_message_state;
};

typedef connection_t<scripted_stream_t> scripted_connection_t;

std::string frame (unsigned char opcode_, unsigned char payload_)
{
    // FIN, opcode, mask bit, one payload byte, four-byte mask, masked payload.
    const unsigned char raw[] = {
      static_cast<unsigned char> (0x80 | opcode_), 0x81, 0x5a, 0, 0, 0,
      static_cast<unsigned char> (0x5a ^ payload_)};
    return std::string (reinterpret_cast<const char *> (raw), sizeof (raw));
}

std::string binary_frames (size_t count_)
{
    std::string wire;
    for (size_t i = 0; i < count_; ++i)
        wire += frame (2, static_cast<unsigned char> (i));
    return wire;
}

template <typename Connection>
struct reader_t
{
    explicit reader_t (const std::shared_ptr<Connection> &connection_) :
        connection (connection_), count (0), target (0), pending (false),
        binary_and_ordered (true), submitting (false), reentered (false),
        bytes (0), value (0)
    {
    }

    static void on_read (void *ctx_, const error_t &ec_, size_t bytes_)
    {
        reader_t *const self = static_cast<reader_t *> (ctx_);
        self->pending = false;
        self->reentered = self->reentered || self->submitting;
        self->error = ec_;
        self->bytes = bytes_;
        if (!ec_) {
            self->binary_and_ordered =
              self->binary_and_ordered && bytes_ == 1
              && self->value == static_cast<unsigned char> (self->count)
              && common::read_message_binary (self->connection.get ());
            ++self->count;
        }
        if (self->on_completion)
            self->on_completion ();
        if (!ec_ && self->count < self->target)
            self->read ();
    }

    void read ()
    {
        pending = true;
        submitting = true;
        common::async_read_some (
          connection.get (), true, &value, 1,
          zlink::i_asio_transport::completion_callback_t (&reader_t::on_read, this),
          "WS test");
        submitting = false;
    }

    std::shared_ptr<Connection> connection;
    size_t count;
    size_t target;
    bool pending;
    bool binary_and_ordered;
    bool submitting;
    bool reentered;
    size_t bytes;
    error_t error;
    unsigned char value;
    std::function<void ()> on_completion;
};

void test_buffered_reads_yield_at_quantum ()
{
    net::io_context io;
    auto connection = std::make_shared<scripted_connection_t> (io);
    connection->accept ();
    auto &lower = connection->stream.next_layer ();
    const size_t q = common::read_completion_quantum;
    lower.input.push_back (binary_frames (q + 1));

    reader_t<scripted_connection_t> reader (connection);
    reader.target = q + 1;
    size_t at_lower_return = 0;
    lower.after_read = [&] { at_lower_return = reader.count; };

    reader.read ();
    TEST_ASSERT_EQUAL_UINT64 (0, reader.count);
    io.run ();

    TEST_ASSERT_EQUAL_UINT64 (1, lower.read_calls);
    TEST_ASSERT_EQUAL_UINT64 (q, at_lower_return);
    TEST_ASSERT_EQUAL_UINT64 (q + 1, reader.count);
    TEST_ASSERT_TRUE (reader.binary_and_ordered);
    TEST_ASSERT_FALSE (reader.reentered);
}

void test_short_header_lower_completion_keeps_its_async_boundary ()
{
    net::io_context io;
    auto connection = std::make_shared<scripted_connection_t> (io);
    connection->accept ();
    auto &lower = connection->stream.next_layer ();
    const auto second = frame (2, 1);
    lower.input = {frame (2, 0) + second.substr (0, 3), second.substr (3)};
    lower.immediate_read = 2;

    reader_t<scripted_connection_t> reader (connection);
    reader.target = 2;
    size_t at_lower_return = 0;
    lower.after_read = [&] { at_lower_return = reader.count; };
    reader.read ();
    io.run ();

    TEST_ASSERT_EQUAL_UINT64 (2, lower.read_calls);
    TEST_ASSERT_EQUAL_UINT64 (1, at_lower_return);
    TEST_ASSERT_EQUAL_UINT64 (2, reader.count);
    TEST_ASSERT_TRUE (reader.binary_and_ordered);
}

void test_ping_and_close_preserve_beast_control_path ()
{
    net::io_context io;
    auto connection = std::make_shared<scripted_connection_t> (io);
    connection->accept ();
    auto &lower = connection->stream.next_layer ();
    lower.output.clear ();
    const char close_frame[] = {char (0x88), char (0x80), 0, 0, 0, 0};
    lower.input = {frame (2, 0) + frame (9, 'P') + frame (2, 1)
                   + std::string (close_frame, sizeof (close_frame))};

    std::vector<ws::frame_type> controls;
    connection->stream.control_callback (
      [&] (ws::frame_type kind_, beast::string_view) { controls.push_back (kind_); });
    reader_t<scripted_connection_t> reader (connection);
    reader.target = 3;
    size_t at_lower_return = 0;
    lower.after_read = [&] { at_lower_return = reader.count; };
    reader.read ();
    io.run ();

    TEST_ASSERT_EQUAL_UINT64 (1, lower.read_calls);
    TEST_ASSERT_EQUAL_UINT64 (1, at_lower_return);
    TEST_ASSERT_EQUAL_UINT64 (2, reader.count);
    TEST_ASSERT_TRUE (reader.binary_and_ordered);
    TEST_ASSERT_TRUE (reader.error == ws::error::closed);
    TEST_ASSERT_TRUE ((controls == std::vector<ws::frame_type>{ws::frame_type::ping,
                                                              ws::frame_type::close}));
    TEST_ASSERT_TRUE (lower.output.compare (0, 3, "\x8a\x01P", 3) == 0);
    TEST_ASSERT_TRUE (lower.output.size () >= 5);
    TEST_ASSERT_EQUAL_HEX8 (0x88, static_cast<unsigned char> (lower.output[3]));
}

void test_pending_lower_read_cancels_after_turn_returns ()
{
    net::io_context io;
    auto connection = std::make_shared<scripted_connection_t> (io);
    connection->accept ();
    auto &lower = connection->stream.next_layer ();
    lower.input = {binary_frames (2)};
    reader_t<scripted_connection_t> reader (connection);
    reader.target = 3;
    size_t cancellations = 0;
    reader.on_completion = [&] {
        if (reader.error == net::error::operation_aborted)
            ++cancellations;
    };

    reader.read ();
    io.poll_one ();
    TEST_ASSERT_EQUAL_UINT64 (2, reader.count);
    TEST_ASSERT_TRUE (reader.pending);
    lower.cancelled = true;
    io.run ();

    TEST_ASSERT_EQUAL_UINT64 (2, lower.read_calls);
    TEST_ASSERT_EQUAL_UINT64 (1, cancellations);
    TEST_ASSERT_EQUAL_UINT64 (0, reader.bytes);
    TEST_ASSERT_FALSE (reader.pending);
}

void test_buffered_reads_stop_until_resubmitted ()
{
    net::io_context io;
    auto connection = std::make_shared<scripted_connection_t> (io);
    connection->accept ();
    auto &lower = connection->stream.next_layer ();
    lower.input = {binary_frames (3)};
    reader_t<scripted_connection_t> reader (connection);
    // Model the engine withholding the next submission at input stop.
    reader.target = 2;
    reader.read ();
    io.run ();
    TEST_ASSERT_EQUAL_UINT64 (2, reader.count);
    TEST_ASSERT_FALSE (reader.pending);

    io.restart ();
    reader.target = 3;
    reader.read ();
    TEST_ASSERT_EQUAL_UINT64 (2, reader.count);
    io.run ();
    TEST_ASSERT_EQUAL_UINT64 (3, reader.count);
    TEST_ASSERT_EQUAL_UINT64 (1, lower.read_calls);
    TEST_ASSERT_TRUE (reader.binary_and_ordered);
}

void connect_pair (common::socket_t &receiver_, common::socket_t &sender_,
                   net::io_context &io_)
{
    using net::ip::tcp;
    tcp::acceptor acceptor (io_, tcp::endpoint (net::ip::address_v4::loopback (), 0));
    sender_.connect (acceptor.local_endpoint ());
    acceptor.accept (receiver_);
}

struct completion_t
{
    completion_t () : count (0) {}
    static void on_complete (void *ctx_, const error_t &ec_, size_t)
    {
        completion_t *const self = static_cast<completion_t *> (ctx_);
        ++self->count;
        self->error = ec_;
    }
    zlink::i_asio_transport::completion_callback_t callback ()
    {
        return zlink::i_asio_transport::completion_callback_t (&on_complete, this);
    }
    size_t count;
    error_t error;
};

//  Every operation on a closed transport completes before the call returns.
void assert_closed_transport_is_not_connected (zlink::i_asio_transport &transport_)
{
    unsigned char byte = 0;
    const net::const_buffer buffers[] = {net::buffer (&byte, 1), net::buffer (&byte, 1)};
    completion_t read, empty_read, write, writev, handshake;
    transport_.async_read_some (&byte, 1, read.callback ());
    transport_.async_read_some (&byte, 0, empty_read.callback ());
    transport_.async_write_some (&byte, 1, write.callback ());
    transport_.async_handshake (1, handshake.callback ());
    std::vector<completion_t *> all = {&read, &empty_read, &write, &handshake};
    if (transport_.supports_gather_write ()) {
        transport_.async_writev (buffers, 2, writev.callback ());
        all.push_back (&writev);
    }
    for (size_t i = 0; i != all.size (); ++i) {
        TEST_ASSERT_EQUAL_UINT64 (1, all[i]->count);
        TEST_ASSERT_TRUE (all[i]->error == net::error::not_connected);
    }
    TEST_ASSERT_EQUAL_UINT64 (0, transport_.read_some (&byte, 1));
    TEST_ASSERT_EQUAL_INT (ENOTCONN, errno);
    TEST_ASSERT_EQUAL_UINT64 (0, transport_.write_some (&byte, 1));
    TEST_ASSERT_EQUAL_INT (ENOTCONN, errno);
}

struct close_result_t
{
    bool handshake_finished;
    uint32_t stage_at_close;
    error_t error;
};

//  Run steps_ handlers of the server's handshake, then close the server. The
//  server has its own io_context, so its handlers are one chain and the step
//  number names the same point of the handshake in every run.
template <typename MakeTransport>
close_result_t close_server_after_steps (MakeTransport make_transport_, size_t steps_)
{
    net::io_context server_io, client_io;
    const auto server = make_transport_ (true);
    const auto client = make_transport_ (false);
    {
        net::io_context connect_io;
        common::socket_t server_socket (connect_io), client_socket (connect_io);
        connect_pair (server_socket, client_socket, connect_io);
        TEST_ASSERT_TRUE (server->open (server_io, server_socket.release ()));
        TEST_ASSERT_TRUE (client->open (client_io, client_socket.release ()));
    }
    completion_t server_done, client_done;
    client->async_handshake (0, client_done.callback ());
    server->async_handshake (1, server_done.callback ());
    for (size_t i = 0; i != steps_ && server_done.count == 0; ++i)
        TEST_ASSERT_TRUE (zlink_test_wait_until (10000, [&] {
            client_io.poll ();
            return server_io.poll_one () != 0;
        }));

    close_result_t result;
    result.handshake_finished = server_done.count != 0;
    result.stage_at_close = server->connection_attempt_handshake_stage ();
    server->close ();
    assert_closed_transport_is_not_connected (*server);

    //  The handshake that was still pending completes once and does not make
    //  the closed transport usable again.
    server_io.restart ();
    server_io.run ();
    TEST_ASSERT_EQUAL_UINT64 (1, server_done.count);
    assert_closed_transport_is_not_connected (*server);
    if (result.stage_at_close == ZLINK_CONNECTION_STAGE_TLS)
        TEST_ASSERT_EQUAL_UINT32 (ZLINK_CONNECTION_STAGE_TLS,
                                  server->connection_attempt_handshake_stage ());
    result.error = server_done.error;

    client->close ();
    client_io.restart ();
    client_io.run ();
    TEST_ASSERT_EQUAL_UINT64 (1, client_done.count);
    return result;
}

//  One direction of a connection: writes a message and reads all of it, with
//  the operation memory an engine gives each direction.
struct one_way_t
{
    one_way_t (zlink::i_asio_transport &from_, zlink::i_asio_transport &to_) :
        from (from_), to (to_), received (0), written (false)
    {
    }

    static void on_write (void *ctx_, const error_t &ec_, size_t)
    {
        one_way_t *const self = static_cast<one_way_t *> (ctx_);
        self->error = self->error ? self->error : ec_;
        self->written = true;
    }

    static void on_read (void *ctx_, const error_t &ec_, size_t bytes_)
    {
        one_way_t *const self = static_cast<one_way_t *> (ctx_);
        self->error = self->error ? self->error : ec_;
        self->received += bytes_;
        if (!ec_ && self->received < sizeof (self->output))
            self->read ();
    }

    void read ()
    {
        to.async_read_some (
          input, sizeof (input),
          zlink::i_asio_transport::completion_callback_t (&on_read, this, &read_memory));
    }

    void start ()
    {
        received = 0;
        written = false;
        read ();
        from.async_write_some (
          output, sizeof (output),
          zlink::i_asio_transport::completion_callback_t (&on_write, this, &write_memory));
    }

    bool finished () const { return error || (written && received == sizeof (output)); }

    zlink::i_asio_transport &from, &to;
    zlink::handler_allocator read_memory, write_memory;
    unsigned char output[64] = {}, input[256];
    size_t received;
    bool written;
    error_t error;
};

template <typename MakeTransport>
void assert_settled_io_does_not_allocate (MakeTransport make_transport_, bool handshake_)
{
    net::io_context io;
    const auto server = make_transport_ (true);
    const auto client = make_transport_ (false);
    {
        net::io_context connect_io;
        common::socket_t server_socket (connect_io), client_socket (connect_io);
        connect_pair (server_socket, client_socket, connect_io);
        TEST_ASSERT_TRUE (server->open (io, server_socket.release ()));
        TEST_ASSERT_TRUE (client->open (io, client_socket.release ()));
    }
    if (handshake_) {
        completion_t server_done, client_done;
        client->async_handshake (0, client_done.callback ());
        server->async_handshake (1, server_done.callback ());
        while ((!server_done.count || !client_done.count) && io.run_one ()) {
        }
        TEST_ASSERT_FALSE (server_done.error);
        TEST_ASSERT_FALSE (client_done.error);
    }

    //  A WebSocket client masks its payload, so the two directions run
    //  different operations.
    one_way_t request (*client, *server), reply (*server, *client);
    const auto run_rounds = [&] (size_t rounds_) {
        for (size_t i = 0; i != rounds_; ++i) {
            io.restart ();
            request.start ();
            reply.start ();
            while (!(request.finished () && reply.finished ()) && io.run_one ()) {
            }
            TEST_ASSERT_TRUE (request.finished () && reply.finished ());
            TEST_ASSERT_FALSE (request.error);
            TEST_ASSERT_FALSE (reply.error);
        }
    };
    run_rounds (16);
    heap_allocations = 0;
    run_rounds (256);
    TEST_ASSERT_EQUAL_UINT64 (0, heap_allocations);

    server->close ();
    client->close ();
    io.restart ();
    io.run ();
}

void test_settled_tcp_and_ws_io_does_not_allocate ()
{
    assert_settled_io_does_not_allocate (
      [] (bool) { return std::make_unique<zlink::tcp_transport_t> (); }, false);
    assert_settled_io_does_not_allocate (
      [] (bool) { return std::make_unique<zlink::ws_transport_t> (); }, true);
}

void test_ws_close_rejects_io_at_every_handshake_step ()
{
    size_t steps = 0;
    while (!close_server_after_steps (
              [] (bool) { return std::make_unique<zlink::ws_transport_t> (); }, steps)
              .handshake_finished)
        ++steps;
    TEST_ASSERT_GREATER_THAN_UINT64 (0, steps);
}

#if defined ZLINK_HAVE_ASIO_WSS
//  With TLS 1.2 the server's last TLS step is a write. Closing right after that
//  write leaves its successful completion queued.
struct tls12_contexts_t
{
    tls12_contexts_t () :
        server (net::ssl::context::tlsv12_server), client (net::ssl::context::tlsv12_client)
    {
        const auto cert = zlink::test_certs::server_cert_pem;
        const auto key = zlink::test_certs::server_key_pem;
        server.use_certificate_chain (net::buffer (cert, std::strlen (cert)));
        server.use_private_key (net::buffer (key, std::strlen (key)), net::ssl::context::pem);
    }
    net::ssl::context server, client;
};

void test_ssl_close_rejects_io_at_every_handshake_step ()
{
    tls12_contexts_t contexts;
    bool success_after_close = false;
    for (size_t steps = 0;; ++steps) {
        const close_result_t result = close_server_after_steps (
          [&] (bool server_) {
              return std::make_unique<zlink::ssl_transport_t> (server_ ? contexts.server
                                                                       : contexts.client);
          },
          steps);
        if (result.handshake_finished)
            break;
        success_after_close = success_after_close || !result.error;
    }
    //  The run that closes right before the last step gets the queued success.
    TEST_ASSERT_TRUE (success_after_close);
}

void test_wss_close_rejects_io_at_every_handshake_step ()
{
    tls12_contexts_t contexts;
    bool websocket_stage_seen = false;
    error_t previous_error;
    for (size_t steps = 0;; ++steps) {
        const close_result_t result = close_server_after_steps (
          [&] (bool server_) {
              return std::make_unique<zlink::wss_transport_t> (server_ ? contexts.server
                                                                       : contexts.client);
          },
          steps);
        if (!websocket_stage_seen && result.stage_at_close == ZLINK_CONNECTION_STAGE_WEBSOCKET) {
            //  The previous run closed with the TLS success queued. It must
            //  report the close and not start the WebSocket stage.
            websocket_stage_seen = true;
            TEST_ASSERT_TRUE (previous_error == net::error::operation_aborted);
        }
        if (result.handshake_finished)
            break;
        previous_error = result.error;
    }
    TEST_ASSERT_TRUE (websocket_stage_seen);
}

void test_settled_tls_and_wss_io_does_not_allocate ()
{
    tls12_contexts_t contexts;
    assert_settled_io_does_not_allocate (
      [&] (bool server_) {
          return std::make_unique<zlink::ssl_transport_t> (server_ ? contexts.server
                                                                   : contexts.client);
      },
      true);
    assert_settled_io_does_not_allocate (
      [&] (bool server_) {
          return std::make_unique<zlink::wss_transport_t> (server_ ? contexts.server
                                                                   : contexts.client);
      },
      true);
}

void test_wss_buffered_reads_yield_at_quantum ()
{
    net::io_context io;
    namespace ssl = net::ssl;
    ssl::context server_context (ssl::context::tlsv12_server);
    ssl::context client_context (ssl::context::tlsv12_client);
    const auto cert = zlink::test_certs::server_cert_pem;
    const auto key = zlink::test_certs::server_key_pem;
    server_context.use_certificate_chain (net::buffer (cert, std::strlen (cert)));
    server_context.use_private_key (net::buffer (key, std::strlen (key)), ssl::context::pem);

    typedef ssl::stream<common::socket_t> tls_stream_t;
    auto connection = std::make_shared<connection_t<tls_stream_t>> (io, server_context);
    tls_stream_t peer (io, client_context);
    auto &tls = connection->stream.next_layer ();
    connect_pair (tls.next_layer (), peer.next_layer (), io);
    error_t server_error, peer_error;
    tls.async_handshake (ssl::stream_base::server,
                         [&] (const error_t &ec_) { server_error = ec_; });
    peer.async_handshake (ssl::stream_base::client,
                          [&] (const error_t &ec_) { peer_error = ec_; });
    io.run ();
    TEST_ASSERT_FALSE (server_error);
    TEST_ASSERT_FALSE (peer_error);

    connection->accept ();
    beast::flat_buffer response_buffer;
    beast::http::response<beast::http::empty_body> response;
    beast::http::read (peer, response_buffer, response);
    TEST_ASSERT_TRUE (response.result () == beast::http::status::switching_protocols);

    const size_t q = common::read_completion_quantum;
    const auto frames = binary_frames (q + 1);
    net::write (peer, net::buffer (frames));
    reader_t<connection_t<tls_stream_t>> reader (connection);
    reader.target = q + 1;
    io.restart ();
    reader.read ();
    // Step through TLS read handlers to the first turn that delivers WS data.
    while (reader.count == 0 && io.run_one () != 0) {
    }
    const size_t at_first_delivery_turn_return = reader.count;
    io.run ();

    TEST_ASSERT_EQUAL_UINT64 (q, at_first_delivery_turn_return);
    TEST_ASSERT_EQUAL_UINT64 (q + 1, reader.count);
    TEST_ASSERT_TRUE (reader.binary_and_ordered);
    TEST_ASSERT_FALSE (reader.reentered);
}
#endif
}
#endif

void setUp () {}
void tearDown () {}

#if !(defined ZLINK_IOTHREAD_POLLER_USE_ASIO && defined ZLINK_HAVE_ASIO_WS)
void test_ws_read_completion_unavailable ()
{
    TEST_IGNORE_MESSAGE ("Asio WebSocket support is disabled");
}
#endif

int main ()
{
    UNITY_BEGIN ();
#if defined ZLINK_IOTHREAD_POLLER_USE_ASIO && defined ZLINK_HAVE_ASIO_WS
    const char *selected = std::getenv ("ZLINK_TEST_CASE");
#define RUN_SELECTED(name) if (!selected || std::strcmp (selected, #name) == 0) RUN_TEST (name)
    RUN_SELECTED (test_buffered_reads_yield_at_quantum);
    RUN_SELECTED (test_short_header_lower_completion_keeps_its_async_boundary);
    RUN_SELECTED (test_ping_and_close_preserve_beast_control_path);
    RUN_SELECTED (test_pending_lower_read_cancels_after_turn_returns);
    RUN_SELECTED (test_buffered_reads_stop_until_resubmitted);
    RUN_SELECTED (test_ws_close_rejects_io_at_every_handshake_step);
    RUN_SELECTED (test_settled_tcp_and_ws_io_does_not_allocate);
#if defined ZLINK_HAVE_ASIO_WSS
    RUN_SELECTED (test_wss_buffered_reads_yield_at_quantum);
    RUN_SELECTED (test_settled_tls_and_wss_io_does_not_allocate);
    RUN_SELECTED (test_ssl_close_rejects_io_at_every_handshake_step);
    RUN_SELECTED (test_wss_close_rejects_io_at_every_handshake_step);
#endif
#undef RUN_SELECTED
    const bool matched = !selected || Unity.NumberOfTests == 1;
#else
    RUN_TEST (test_ws_read_completion_unavailable);
    const bool matched = true;
#endif
    const int result = UNITY_END ();
    return matched ? result : 1;
}
