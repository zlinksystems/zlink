/* SPDX-License-Identifier: MPL-2.0 */

#include "../testutil_unity.hpp"

#include "transports/ws/ws_transport_common_internal.hpp"

#include <unity.h>
#include <cstdlib>
#include <cstring>

#if defined ZLINK_IOTHREAD_POLLER_USE_ASIO && defined ZLINK_HAVE_ASIO_WS

#include "core/i_poll_events.hpp"
#include "engine/asio/asio_poller.hpp"
#include "engine/asio/i_asio_transport.hpp"

#if defined ZLINK_HAVE_ASIO_WSS
#include <boost/asio/ssl.hpp>
#include <boost/beast/websocket/ssl.hpp>
#include "../certs/test_certs.hpp"
#endif

#include <cstdio>
#include <functional>
#include <future>
#include <string>
#include <vector>

namespace
{
namespace net = boost::asio;
namespace beast = boost::beast;
namespace ws = beast::websocket;
namespace common = zlink::ws_transport_common_internal;
typedef boost::system::error_code error_t;
typedef net::ip::tcp tcp;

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

std::string binary_frames (size_t count_, size_t offset_ = 0)
{
    std::string wire;
    for (size_t i = 0; i < count_; ++i)
        wire += frame (2, static_cast<unsigned char> (offset_ + i));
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

    void read ()
    {
        pending = true;
        submitting = true;
        common::async_read_some (
          connection, true, &value, 1,
          [this] (const error_t &ec_, size_t bytes_) {
              pending = false;
              reentered = reentered || submitting;
              error = ec_;
              bytes = bytes_;
              if (!ec_) {
                  binary_and_ordered =
                    binary_and_ordered && bytes_ == 1
                    && value == static_cast<unsigned char> (count)
                    && common::read_message_binary (connection);
                  ++count;
              }
              if (on_completion)
                  on_completion ();
              if (!ec_ && count < target)
                  read ();
          },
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

void test_buffered_reads_yield_to_mailbox ()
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
    size_t at_mailbox = 0;
    lower.after_read = [&] { at_lower_return = reader.count; };
    reader.on_completion = [&] {
        if (reader.count == 1)
            net::post (io, [&] { at_mailbox = reader.count; });
    };

    reader.read ();
    TEST_ASSERT_EQUAL_UINT64 (0, reader.count);
    io.run ();

    TEST_ASSERT_EQUAL_UINT64 (1, lower.read_calls);
    TEST_ASSERT_EQUAL_UINT64 (q, at_lower_return);
    TEST_ASSERT_EQUAL_UINT64 (q, at_mailbox);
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
    tcp::acceptor acceptor (io_, tcp::endpoint (net::ip::address_v4::loopback (), 0));
    sender_.connect (acceptor.local_endpoint ());
    acceptor.accept (receiver_);
}

struct timer_event_t : zlink::i_poll_events
{
    explicit timer_event_t (std::function<void ()> fire_) : fire (std::move (fire_)) {}
    void in_event () override {}
    void out_event () override {}
    void timer_event (int) override { fire (); }
    std::function<void ()> fire;
};

void test_peer_read_and_core_timer_delay ()
{
    zlink::thread_ctx_t thread_ctx;
    zlink::asio_poller_t poller (thread_ctx);
    auto &io = poller.get_io_context ();
    auto connection = std::make_shared<scripted_connection_t> (io);
    connection->accept ();
    auto &lower = connection->stream.next_layer ();
    // More than three turns at every candidate q, with finite ready input.
    const size_t total = 512;
    const size_t frames_per_read = 128;
    for (size_t offset = 0; offset < total; offset += frames_per_read)
        lower.input.push_back (binary_frames (frames_per_read, offset));

    common::socket_t peer (io), sender (io);
    connect_pair (peer, sender, io);
    reader_t<scripted_connection_t> reader (connection);
    reader.target = total;
    unsigned char sent = 0x5a, received = 0;
    size_t at_peer = 0, at_timer = 0;
    bool peer_done = false, timer_done = false, peer_ok = false;
    auto done = std::make_shared<std::promise<void>> ();
    auto finished = done->get_future ();
    auto finish = [&] {
        if (peer_done && timer_done && !reader.pending
            && (reader.count == total || reader.error)) {
            // Complete the observation after the last callback has unwound.
            net::post (io, [&poller, done] {
                poller.stop ();
                done->set_value ();
            });
        }
    };
    timer_event_t timer ([&] {
        at_timer = reader.count;
        timer_done = true;
        finish ();
    });

    reader.on_completion = [&] {
        if (reader.count == 1 && !reader.error) {
            poller.add_timer (0, &timer, 1);
            peer.async_read_some (net::buffer (&received, 1),
                                  [&] (const error_t &ec_, size_t n_) {
                                      at_peer = reader.count;
                                      peer_ok = !ec_ && n_ == 1 && received == sent;
                                      peer_done = true;
                                      finish ();
                                  });
            error_t send_error;
            sender.write_some (net::buffer (&sent, 1), send_error);
            if (send_error) {
                error_t ignored;
                peer.cancel (ignored);
            }
        }
        finish ();
    };

    reader.read ();
    poller.start ();
    finished.wait ();

    const size_t q = common::read_completion_quantum;
    std::printf ("WS read delay: q=%zu peer_after=%zu core_timer_after=%zu total=%zu\n",
                 q, at_peer - 1, at_timer - 1, reader.count);
    TEST_ASSERT_TRUE (peer_ok);
    TEST_ASSERT_TRUE (reader.binary_and_ordered);
    TEST_ASSERT_EQUAL_UINT64 (total, reader.count);
    TEST_ASSERT_GREATER_OR_EQUAL_UINT64 (1, at_peer);
    TEST_ASSERT_LESS_OR_EQUAL_UINT64 (2 * q + 1, at_peer);
    TEST_ASSERT_GREATER_OR_EQUAL_UINT64 (1, at_timer);
    TEST_ASSERT_LESS_OR_EQUAL_UINT64 (total, at_timer);
}

#if defined ZLINK_HAVE_ASIO_WSS
void test_wss_buffered_reads_yield_to_mailbox ()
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
    size_t at_mailbox = 0;
    reader.on_completion = [&] {
        if (reader.count == 1)
            net::post (io, [&] { at_mailbox = reader.count; });
    };
    io.restart ();
    reader.read ();
    io.run ();

    TEST_ASSERT_EQUAL_UINT64 (q, at_mailbox);
    TEST_ASSERT_EQUAL_UINT64 (q + 1, reader.count);
    TEST_ASSERT_TRUE (reader.binary_and_ordered);
    TEST_ASSERT_FALSE (reader.reentered);
}
#endif
}
#endif

void setUp () {}
void tearDown () {}

int main ()
{
    UNITY_BEGIN ();
#if defined ZLINK_IOTHREAD_POLLER_USE_ASIO && defined ZLINK_HAVE_ASIO_WS
    const char *selected = std::getenv ("ZLINK_TEST_CASE");
#define RUN_SELECTED(name) if (!selected || std::strcmp (selected, #name) == 0) RUN_TEST (name)
    RUN_SELECTED (test_buffered_reads_yield_to_mailbox);
    RUN_SELECTED (test_short_header_lower_completion_keeps_its_async_boundary);
    RUN_SELECTED (test_ping_and_close_preserve_beast_control_path);
    RUN_SELECTED (test_pending_lower_read_cancels_after_turn_returns);
    RUN_SELECTED (test_buffered_reads_stop_until_resubmitted);
    RUN_SELECTED (test_peer_read_and_core_timer_delay);
#if defined ZLINK_HAVE_ASIO_WSS
    RUN_SELECTED (test_wss_buffered_reads_yield_to_mailbox);
#endif
#undef RUN_SELECTED
    if (selected && Unity.NumberOfTests == 0)
        TEST_FAIL_MESSAGE ("Unknown WS read completion test selector");
#else
    TEST_IGNORE_MESSAGE ("Asio WebSocket support is disabled");
#endif
    return UNITY_END ();
}
