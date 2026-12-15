/* SPDX-License-Identifier: MPL-2.0 */

//  zlink_stream_send_unreliable on byte-stream STREAM routes (#6860): tcp,
//  ipc, tls, ws and wss connections queue one latest message per channel and
//  send it as an ordinary STREAM PACKET (u16 header_size | u32 body_size |
//  header | body), without the 10-byte unreliable prefix. Builds without
//  ZLINK_WITH_QUIC_SERVER.

#include "testutil.hpp"
#include "testutil_unity.hpp"

#include <boost/asio.hpp>
#include <boost/asio/ssl.hpp>
#include <boost/beast/core.hpp>
#include <boost/beast/websocket.hpp>
#include <boost/beast/websocket/ssl.hpp>

#include <array>
#include <atomic>
#include <chrono>
#include <functional>
#include <memory>
#include <string>
#include <thread>
#include <vector>

SETUP_TEARDOWN_TESTCONTEXT

namespace
{
namespace net = boost::asio;
namespace beast = boost::beast;
namespace ws = beast::websocket;
typedef net::ip::tcp tcp;
typedef std::vector<uint8_t> bytes_t;

const int read_timeout_ms = 10000;
const size_t filler_body_bytes = 4u * 1024u * 1024u;

struct rx_packet_t
{
    bytes_t header;
    bytes_t body;
};

bytes_t make_packet (const bytes_t &header_, const bytes_t &body_)
{
    bytes_t out (6);
    out[0] = uint8_t (header_.size () >> 8);
    out[1] = uint8_t (header_.size ());
    out[2] = uint8_t (body_.size () >> 24);
    out[3] = uint8_t (body_.size () >> 16);
    out[4] = uint8_t (body_.size () >> 8);
    out[5] = uint8_t (body_.size ());
    out.insert (out.end (), header_.begin (), header_.end ());
    out.insert (out.end (), body_.begin (), body_.end ());
    return out;
}

bytes_t be32 (uint32_t value_)
{
    bytes_t out (4);
    out[0] = uint8_t (value_ >> 24);
    out[1] = uint8_t (value_ >> 16);
    out[2] = uint8_t (value_ >> 8);
    out[3] = uint8_t (value_);
    return out;
}

uint32_t get_be32 (const uint8_t *p_)
{
    return uint32_t (p_[0]) << 24 | uint32_t (p_[1]) << 16 | uint32_t (p_[2]) << 8 | p_[3];
}

//  ---------------------------------------------------------------- clients

class client_t
{
  public:
    typedef std::function<void (const boost::system::error_code &, size_t)> handler_t;

    virtual ~client_t () {}

    //  Reads the next STREAM PACKET. A message-framed client (ws, wss) also
    //  checks that one WebSocket message carries exactly one packet.
    bool read_packet (rx_packet_t *out_, int timeout_ms_)
    {
        const std::chrono::steady_clock::time_point deadline =
          std::chrono::steady_clock::now () + std::chrono::milliseconds (timeout_ms_);
        if (message_framed ()) {
            _message.clear ();
            if (!run ([this] (handler_t h_) { start_read_message (_message, h_); },
                      remaining (deadline), NULL))
                return false;
            const std::string bytes = beast::buffers_to_string (_message.data ());
            _rx.assign (bytes.begin (), bytes.end ());
            if (!parse (out_))
                return false;
            return _rx.empty ();
        }
        while (!parse (out_)) {
            size_t n = 0;
            if (!run ([this] (handler_t h_) {
                    start_read_some (net::buffer (_chunk), h_);
                },
                      remaining (deadline), &n))
                return false;
            _rx.insert (_rx.end (), _chunk.begin (), _chunk.begin () + n);
        }
        return true;
    }

  protected:
    virtual bool message_framed () const { return false; }
    virtual void start_read_some (net::mutable_buffer, handler_t) {}
    virtual void start_read_message (beast::flat_buffer &, handler_t) {}
    virtual void cancel () = 0;

    net::io_context _io;

  private:
    static int remaining (std::chrono::steady_clock::time_point deadline_)
    {
        const long long left = std::chrono::duration_cast<std::chrono::milliseconds> (
                                 deadline_ - std::chrono::steady_clock::now ())
                                 .count ();
        return left > 0 ? int (left) : 1;
    }

    bool run (const std::function<void (handler_t)> &start_, int timeout_ms_, size_t *n_)
    {
        bool done = false;
        boost::system::error_code error;
        size_t transferred = 0;
        start_ ([&] (const boost::system::error_code &ec_, size_t n_done_) {
            error = ec_;
            transferred = n_done_;
            done = true;
        });
        _io.restart ();
        _io.run_for (std::chrono::milliseconds (timeout_ms_));
        if (!done) {
            cancel ();
            _io.restart ();
            _io.run ();
            return false;
        }
        if (n_)
            *n_ = transferred;
        return !error;
    }

    //  Consumes one complete packet from _rx.
    bool parse (rx_packet_t *out_)
    {
        if (_rx.size () < 6)
            return false;
        const size_t header_size = size_t (_rx[0]) << 8 | _rx[1];
        const size_t body_size = get_be32 (&_rx[2]);
        if (_rx.size () < 6 + header_size + body_size)
            return false;
        out_->header.assign (_rx.begin () + 6, _rx.begin () + 6 + header_size);
        out_->body.assign (_rx.begin () + 6 + header_size,
                           _rx.begin () + 6 + header_size + body_size);
        _rx.erase (_rx.begin (), _rx.begin () + 6 + header_size + body_size);
        return true;
    }

    bytes_t _rx;
    std::array<uint8_t, 65536> _chunk;
    beast::flat_buffer _message;
};

void open_small (tcp::socket &socket_, bool small_rcvbuf_)
{
    socket_.open (tcp::v4 ());
    if (small_rcvbuf_)
        socket_.set_option (net::socket_base::receive_buffer_size (4096));
}

tcp::endpoint loopback (unsigned short port_)
{
    return tcp::endpoint (net::ip::make_address ("127.0.0.1"), port_);
}

class tcp_client_t : public client_t
{
  public:
    tcp_client_t (unsigned short port_, bool small_rcvbuf_) : _socket (_io)
    {
        open_small (_socket, small_rcvbuf_);
        _socket.connect (loopback (port_));
    }

  protected:
    void start_read_some (net::mutable_buffer buf_, handler_t h_) override
    {
        _socket.async_read_some (buf_, h_);
    }
    void cancel () override
    {
        boost::system::error_code ignored;
        _socket.cancel (ignored);
    }

  private:
    tcp::socket _socket;
};

#if defined ZLINK_HAVE_IPC && defined BOOST_ASIO_HAS_LOCAL_SOCKETS
class ipc_client_t : public client_t
{
  public:
    ipc_client_t (const std::string &path_, bool small_rcvbuf_) : _socket (_io)
    {
        _socket.open ();
        if (small_rcvbuf_)
            _socket.set_option (net::socket_base::receive_buffer_size (4096));
        _socket.connect (net::local::stream_protocol::endpoint (path_));
    }

  protected:
    void start_read_some (net::mutable_buffer buf_, handler_t h_) override
    {
        _socket.async_read_some (buf_, h_);
    }
    void cancel () override
    {
        boost::system::error_code ignored;
        _socket.cancel (ignored);
    }

  private:
    net::local::stream_protocol::socket _socket;
};
#endif

#ifdef ZLINK_HAVE_TLS
class tls_client_t : public client_t
{
  public:
    tls_client_t (unsigned short port_, bool small_rcvbuf_) :
        _context (net::ssl::context::tls_client), _stream (_io, _context)
    {
        _stream.set_verify_mode (net::ssl::verify_none);
        open_small (_stream.next_layer (), small_rcvbuf_);
        _stream.next_layer ().connect (loopback (port_));
        _stream.handshake (net::ssl::stream_base::client);
    }

  protected:
    void start_read_some (net::mutable_buffer buf_, handler_t h_) override
    {
        _stream.async_read_some (buf_, h_);
    }
    void cancel () override
    {
        boost::system::error_code ignored;
        _stream.next_layer ().cancel (ignored);
    }

  private:
    net::ssl::context _context;
    net::ssl::stream<tcp::socket> _stream;
};
#endif

template <typename Next> class ws_client_base_t : public client_t
{
  protected:
    bool message_framed () const override { return true; }
    void start_read_message (beast::flat_buffer &buf_, handler_t h_) override
    {
        _stream->async_read (buf_, h_);
    }
    void cancel () override
    {
        boost::system::error_code ignored;
        beast::get_lowest_layer (*_stream).cancel (ignored);
    }
    void handshake (unsigned short port_)
    {
        _stream->binary (true);
        _stream->read_message_max (64u * 1024u * 1024u);
        _stream->handshake ("127.0.0.1:" + std::to_string (port_), "/");
    }

    std::unique_ptr<ws::stream<Next> > _stream;
};

class ws_client_t : public ws_client_base_t<tcp::socket>
{
  public:
    ws_client_t (unsigned short port_, bool small_rcvbuf_)
    {
        _stream.reset (new ws::stream<tcp::socket> (_io));
        open_small (_stream->next_layer (), small_rcvbuf_);
        _stream->next_layer ().connect (loopback (port_));
        handshake (port_);
    }
};

#ifdef ZLINK_HAVE_TLS
class wss_client_t : public ws_client_base_t<net::ssl::stream<tcp::socket> >
{
  public:
    wss_client_t (unsigned short port_, bool small_rcvbuf_) :
        _context (net::ssl::context::tls_client)
    {
        _stream.reset (new ws::stream<net::ssl::stream<tcp::socket> > (_io, _context));
        _stream->next_layer ().set_verify_mode (net::ssl::verify_none);
        open_small (_stream->next_layer ().next_layer (), small_rcvbuf_);
        _stream->next_layer ().next_layer ().connect (loopback (port_));
        _stream->next_layer ().handshake (net::ssl::stream_base::client);
        handshake (port_);
    }

    ~wss_client_t () override { _stream.reset (); }

  private:
    net::ssl::context _context;
};
#endif

//  ---------------------------------------------------------------- server

struct server_t
{
    std::string transport;
    void *socket;
    void *monitor;
    char endpoint[256];
#ifdef ZLINK_HAVE_TLS
    bool tls_files;
    tls_test_files_t files;
#endif
};

bool transport_available (const char *transport_)
{
    const bool needs_tls = strcmp (transport_, "tls") == 0 || strcmp (transport_, "wss") == 0;
#ifndef ZLINK_HAVE_TLS
    if (needs_tls)
        return false;
#endif
#if !(defined ZLINK_HAVE_IPC && defined BOOST_ASIO_HAS_LOCAL_SOCKETS)
    if (strcmp (transport_, "ipc") == 0)
        return false;
#endif
    LIBZLINK_UNUSED (needs_tls);
    return zlink_has (transport_) != 0;
}

void open_server (const char *transport_, server_t *server_)
{
    server_->transport = transport_;
    server_->socket = test_context_socket (ZLINK_SOCKET_STREAM);
    TEST_ASSERT_NOT_NULL (server_->socket);
    const int zero = 0;
    const uint64_t hwm = 64u * 1024u * 1024u;
    const int sndbuf = 4096;
    const zlink_stream_recv_mode_t mode = ZLINK_STREAM_RECV_MODE_PACKET;
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK,
                           zlink_set_stream_option (server_->socket, ZLINK_STREAM_OPT_RECV_MODE,
                                                    &mode, sizeof mode));
    TEST_ASSERT_SUCCESS_ERRNO (
      zlink_set_option (server_->socket, ZLINK_OPT_LINGER, &zero, sizeof zero));
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, zlink_set_option (server_->socket, ZLINK_OPT_SNDHWM,
                                                              &hwm, sizeof hwm));
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, zlink_set_option (server_->socket, ZLINK_OPT_SNDBUF,
                                                              &sndbuf, sizeof sndbuf));
#ifdef ZLINK_HAVE_TLS
    server_->tls_files = server_->transport == "tls" || server_->transport == "wss";
    if (server_->tls_files) {
        server_->files = make_tls_test_files ();
        TEST_ASSERT_EQUAL_INT (
          ZLINK_CONFIG_OK,
          zlink_set_option (server_->socket, ZLINK_OPT_TLS_CERT, server_->files.server_cert.data (),
                            server_->files.server_cert.size ()));
        TEST_ASSERT_EQUAL_INT (
          ZLINK_CONFIG_OK,
          zlink_set_option (server_->socket, ZLINK_OPT_TLS_KEY, server_->files.server_key.data (),
                            server_->files.server_key.size ()));
    }
#endif
    zlink_socket_monitor_open_options_t options = {};
    options.events = ZLINK_EVENT_CONNECTION_READY | ZLINK_EVENT_DISCONNECTED;
    server_->monitor = zlink_socket_monitor_open (server_->socket, &options);
    TEST_ASSERT_NOT_NULL (server_->monitor);
    const std::string bind_address = server_->transport == "ipc"
                                       ? std::string ("ipc://*")
                                       : server_->transport + "://127.0.0.1:*";
    const zlink_bind_result_t bound = zlink_bind (server_->socket, bind_address.c_str ());
    if (bound != ZLINK_BIND_OK)
        printf ("bind %s failed: result=%d errno=%d\n", bind_address.c_str (), int (bound),
                zlink_errno ());
    TEST_ASSERT_EQUAL_INT (ZLINK_BIND_OK, bound);
    size_t size = sizeof server_->endpoint;
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, zlink_get_option (server_->socket,
                                                              ZLINK_OPT_LAST_ENDPOINT,
                                                              server_->endpoint, &size));
}

void close_server (server_t *server_)
{
    TEST_ASSERT_EQUAL_INT (ZLINK_CLOSE_OK, zlink_monitor_close (&server_->monitor));
    test_context_socket_close_zero_linger (server_->socket);
#ifdef ZLINK_HAVE_TLS
    if (server_->tls_files)
        cleanup_tls_test_files (server_->files);
#endif
}

std::unique_ptr<client_t> connect_client (const server_t &server_, bool small_rcvbuf_)
{
    const std::string &t = server_.transport;
#if defined ZLINK_HAVE_IPC && defined BOOST_ASIO_HAS_LOCAL_SOCKETS
    if (t == "ipc")
        return std::unique_ptr<client_t> (
          new ipc_client_t (std::string (server_.endpoint + 6), small_rcvbuf_));
#endif
    unsigned int port = 0;
    TEST_ASSERT_EQUAL_INT (1, sscanf (strrchr (server_.endpoint, ':') + 1, "%u", &port));
    const unsigned short p = static_cast<unsigned short> (port);
    if (t == "tcp")
        return std::unique_ptr<client_t> (new tcp_client_t (p, small_rcvbuf_));
    if (t == "ws")
        return std::unique_ptr<client_t> (new ws_client_t (p, small_rcvbuf_));
#ifdef ZLINK_HAVE_TLS
    if (t == "tls")
        return std::unique_ptr<client_t> (new tls_client_t (p, small_rcvbuf_));
    if (t == "wss")
        return std::unique_ptr<client_t> (new wss_client_t (p, small_rcvbuf_));
#endif
    TEST_FAIL_MESSAGE ("unknown transport");
    return std::unique_ptr<client_t> ();
}

//  Waits for a monitor event. For CONNECTION_READY it returns the new route's
//  RID (edge events only); for other events it matches rid_.
bool wait_event (void *monitor_, uint64_t event_, zlink_routing_id_t *rid_, int timeout_ms_)
{
    const std::chrono::steady_clock::time_point deadline =
      std::chrono::steady_clock::now () + std::chrono::milliseconds (timeout_ms_);
    while (std::chrono::steady_clock::now () < deadline) {
        zlink_monitor_event_t event = {};
        const zlink_recv_result_t rc =
          zlink_socket_monitor_recv (monitor_, &event, ZLINK_RECV_FLAGS_DONTWAIT);
        if (rc == ZLINK_RECV_NO_DATA) {
            msleep (1);
            continue;
        }
        TEST_ASSERT_EQUAL_INT (ZLINK_RECV_OK, rc);
        if (event.event != event_ || event.routing_id.size != 4)
            continue;
        if (event_ == ZLINK_EVENT_CONNECTION_READY) {
            if ((event.flags & ZLINK_MONITOR_EVENT_FLAG_CONNECTION_READY_EDGE) == 0)
                continue;
            *rid_ = event.routing_id;
            return true;
        }
        if (memcmp (event.routing_id.data, rid_->data, 4) == 0)
            return true;
    }
    return false;
}

zlink_routing_id_t wait_ready (const server_t &server_)
{
    zlink_routing_id_t rid = {};
    TEST_ASSERT_TRUE_MESSAGE (
      wait_event (server_.monitor, ZLINK_EVENT_CONNECTION_READY, &rid, 5000),
      "STREAM connection did not become ready");
    return rid;
}

void send_reliable (void *socket_, const zlink_routing_id_t &rid_, const bytes_t &bytes_)
{
    zlink_msg_t msg;
    TEST_ASSERT_EQUAL_INT (0, zlink_msg_init_size (&msg, bytes_.size ()));
    memcpy (zlink_msg_data (&msg), bytes_.data (), bytes_.size ());
    TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_OK, zlink_send_rid (socket_, &rid_, &msg, 1,
                                                           ZLINK_SEND_FLAGS_NONE, NULL, NULL));
}

//  Unreliable body: header [kind], then [channel, value:u32].
zlink_submit_result_t submit_unreliable (void *socket_, const zlink_routing_id_t &rid_,
                                         uint8_t channel_, uint8_t kind_, uint32_t value_)
{
    const uint8_t body[] = {kind_,
                            channel_,
                            uint8_t (value_ >> 24),
                            uint8_t (value_ >> 16),
                            uint8_t (value_ >> 8),
                            uint8_t (value_)};
    return zlink_stream_send_unreliable (socket_, &rid_, channel_, 0, 1, body, sizeof body);
}

void assert_unreliable (const rx_packet_t &packet_, uint8_t kind_, uint8_t channel_,
                        uint32_t value_)
{
    TEST_ASSERT_EQUAL_UINT (1, packet_.header.size ());
    TEST_ASSERT_EQUAL_UINT8 (kind_, packet_.header[0]);
    TEST_ASSERT_EQUAL_UINT (5, packet_.body.size ());
    TEST_ASSERT_EQUAL_UINT8 (channel_, packet_.body[0]);
    TEST_ASSERT_EQUAL_UINT32 (value_, get_be32 (&packet_.body[1]));
}

bytes_t filler_packet ()
{
    bytes_t body (filler_body_bytes);
    for (size_t i = 0; i < body.size (); ++i)
        body[i] = uint8_t (i * 31u + 7u);
    return make_packet (bytes_t (1, 'F'), body);
}

void expect_filler (client_t &client_)
{
    rx_packet_t packet;
    TEST_ASSERT_TRUE_MESSAGE (client_.read_packet (&packet, read_timeout_ms),
                              "filler packet not received");
    TEST_ASSERT_EQUAL_UINT (1, packet.header.size ());
    TEST_ASSERT_EQUAL_UINT8 ('F', packet.header[0]);
    TEST_ASSERT_EQUAL_UINT (filler_body_bytes, packet.body.size ());
}

#define SKIP_UNAVAILABLE(transport_)                                                               \
    if (!transport_available (transport_))                                                       \
    TEST_IGNORE_MESSAGE ("transport unavailable")

//  ---------------------------------------------------------------- cases

//  PM acceptance 1. The connection carries no reliable message at all: the
//  engine parks after its plug-time pull and after every write, so each submit
//  must wake it through wake_peer_reader (activate_read -> restart_output).
void run_wake (const char *transport_)
{
    SKIP_UNAVAILABLE (transport_);
    server_t server;
    open_server (transport_, &server);
    {
        std::unique_ptr<client_t> client = connect_client (server, false);
        const zlink_routing_id_t rid = wait_ready (server);
        for (uint32_t round = 0; round < 10; ++round) {
            //  Not asserted on: only gives the engine time to park again.
            if (round != 0)
                msleep (20);
            const uint8_t channel = uint8_t (round % 3);
            TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_OK,
                                   submit_unreliable (server.socket, rid, channel, 'W', round));
            rx_packet_t packet;
            TEST_ASSERT_TRUE_MESSAGE (client->read_packet (&packet, 5000),
                                      "unreliable-only submit was not delivered");
            assert_unreliable (packet, 'W', channel, round);
        }
    }
    close_server (&server);
}

//  PM acceptance 2. A 2.4 MiB reliable backlog waits behind a blocked reader
//  while a thread keeps every unreliable channel refilled. Between the first
//  and the last reliable message the reader must see reliable:unreliable of
//  at least 1:1, never two unreliable messages in a row, and at least one
//  unreliable message (unreliable does not wait behind the whole backlog).
void run_fairness (const char *transport_)
{
    SKIP_UNAVAILABLE (transport_);
    server_t server;
    open_server (transport_, &server);
    {
        std::unique_ptr<client_t> client = connect_client (server, true);
        const zlink_routing_id_t rid = wait_ready (server);
        const uint32_t reliable_count = 600;
        for (uint32_t seq = 0; seq < reliable_count; ++seq) {
            bytes_t body = be32 (seq);
            body.resize (4096, uint8_t (seq));
            send_reliable (server.socket, rid, make_packet (bytes_t (1, 'R'), body));
        }

        std::atomic<bool> stop (false);
        std::atomic<uint64_t> submitted (0);
        std::atomic<uint64_t> failures (0);
        std::thread refill ([&] {
            uint32_t value = 0;
            while (!stop.load (std::memory_order_acquire)) {
                for (uint8_t channel = 0; channel < 4; ++channel) {
                    if (submit_unreliable (server.socket, rid, channel, 'U', value)
                        == ZLINK_SUBMIT_OK)
                        submitted.fetch_add (1, std::memory_order_release);
                    else
                        failures.fetch_add (1, std::memory_order_release);
                }
                ++value;
                std::this_thread::yield ();
            }
        });
        //  Every channel holds a slot before the reader starts draining.
        const std::chrono::steady_clock::time_point deadline =
          std::chrono::steady_clock::now () + std::chrono::seconds (10);
        while (submitted.load (std::memory_order_acquire) < 64
               && std::chrono::steady_clock::now () < deadline)
            std::this_thread::yield ();

        std::vector<char> order;
        uint32_t next_seq = 0;
        bool in_order = true;
        bool unknown = false;
        while (next_seq < reliable_count) {
            rx_packet_t packet;
            if (!client->read_packet (&packet, read_timeout_ms))
                break;
            if (packet.header.size () == 1 && packet.header[0] == 'R'
                && packet.body.size () == 4096) {
                in_order = in_order && get_be32 (&packet.body[0]) == next_seq;
                ++next_seq;
                order.push_back ('R');
            } else if (packet.header.size () == 1 && packet.header[0] == 'U'
                       && packet.body.size () == 5)
                order.push_back ('U');
            else
                unknown = true;
        }
        stop.store (true, std::memory_order_release);
        refill.join ();

        TEST_ASSERT_EQUAL_UINT64 (0, failures.load ());
        TEST_ASSERT_FALSE (unknown);
        TEST_ASSERT_EQUAL_UINT32 (reliable_count, next_seq);
        TEST_ASSERT_TRUE (in_order);

        uint32_t unreliable = 0;
        uint32_t run = 0;
        uint32_t max_run = 0;
        for (size_t i = 0; i < order.size (); ++i) {
            if (order[i] == 'U') {
                ++unreliable;
                ++run;
                if (run > max_run)
                    max_run = run;
            } else
                run = 0;
        }
        printf ("fairness %s: reliable=%u unreliable=%u max_unreliable_run=%u "
                "submitted=%llu\n",
                transport_, reliable_count, unreliable, max_run,
                static_cast<unsigned long long> (submitted.load ()));
        TEST_ASSERT_TRUE_MESSAGE (unreliable >= 1,
                                  "unreliable waited behind the whole reliable backlog");
        TEST_ASSERT_TRUE_MESSAGE (unreliable <= reliable_count,
                                  "reliable fell below 1:1 against unreliable");
        TEST_ASSERT_TRUE_MESSAGE (max_run <= 1, "two unreliable messages left in a row "
                                                "while reliable messages were pending");
    }
    close_server (&server);
}

//  While a 4 MiB reliable write is blocked on a reader that does not read,
//  100 submits per channel leave only the latest one per channel.
void run_latest_only (const char *transport_)
{
    SKIP_UNAVAILABLE (transport_);
    server_t server;
    open_server (transport_, &server);
    {
        std::unique_ptr<client_t> client = connect_client (server, true);
        const zlink_routing_id_t rid = wait_ready (server);
        send_reliable (server.socket, rid, filler_packet ());
        for (uint32_t value = 0; value < 100; ++value) {
            TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_OK,
                                   submit_unreliable (server.socket, rid, 5, 'U', value));
            TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_OK,
                                   submit_unreliable (server.socket, rid, 6, 'U', value));
        }

        expect_filler (*client);
        rx_packet_t first, second;
        TEST_ASSERT_TRUE (client->read_packet (&first, read_timeout_ms));
        TEST_ASSERT_TRUE (client->read_packet (&second, read_timeout_ms));
        assert_unreliable (first, 'U', 5, 99);
        assert_unreliable (second, 'U', 6, 99);

        //  Nothing else was queued: the next packet is a later reliable one.
        send_reliable (server.socket, rid, make_packet (bytes_t (1, 'E'), bytes_t ()));
        rx_packet_t end;
        TEST_ASSERT_TRUE (client->read_packet (&end, read_timeout_ms));
        TEST_ASSERT_EQUAL_UINT (1, end.header.size ());
        TEST_ASSERT_EQUAL_UINT8 ('E', end.header[0]);
    }
    close_server (&server);
}

//  A slot queued on a connection that dies is dropped with it: the route
//  reports NOT_CONNECTED and the next connection never receives it.
void run_no_replay_after_reconnect (const char *transport_)
{
    SKIP_UNAVAILABLE (transport_);
    server_t server;
    open_server (transport_, &server);
    {
        std::unique_ptr<client_t> first = connect_client (server, true);
        zlink_routing_id_t first_rid = wait_ready (server);
        send_reliable (server.socket, first_rid, filler_packet ());
        TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_OK,
                               submit_unreliable (server.socket, first_rid, 1, 'O', 1));
        first.reset ();
        TEST_ASSERT_TRUE_MESSAGE (
          wait_event (server.monitor, ZLINK_EVENT_DISCONNECTED, &first_rid, 5000),
          "first connection did not disconnect");

        zlink_submit_result_t after = ZLINK_SUBMIT_OK;
        for (int i = 0; i < 5000 && after == ZLINK_SUBMIT_OK; ++i) {
            after = submit_unreliable (server.socket, first_rid, 1, 'O', 2);
            if (after == ZLINK_SUBMIT_OK)
                msleep (1);
        }
        TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_NOT_CONNECTED, after);
        TEST_ASSERT_EQUAL_INT (ENOTCONN, zlink_errno ());

        std::unique_ptr<client_t> second = connect_client (server, false);
        const zlink_routing_id_t second_rid = wait_ready (server);
        TEST_ASSERT_TRUE (memcmp (first_rid.data, second_rid.data, 4) != 0);
        TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_OK,
                               submit_unreliable (server.socket, second_rid, 1, 'N', 3));
        send_reliable (server.socket, second_rid, make_packet (bytes_t (1, 'E'), bytes_t ()));

        bool saw_new = false;
        bool saw_end = false;
        for (int i = 0; i < 2; ++i) {
            rx_packet_t packet;
            TEST_ASSERT_TRUE (second->read_packet (&packet, read_timeout_ms));
            TEST_ASSERT_EQUAL_UINT (1, packet.header.size ());
            if (packet.header[0] == 'N') {
                assert_unreliable (packet, 'N', 1, 3);
                saw_new = true;
            } else {
                TEST_ASSERT_EQUAL_UINT8 ('E', packet.header[0]);
                saw_end = true;
            }
        }
        TEST_ASSERT_TRUE (saw_new && saw_end);
        send_reliable (server.socket, second_rid, make_packet (bytes_t (1, 'Z'), bytes_t ()));
        rx_packet_t last;
        TEST_ASSERT_TRUE (second->read_packet (&last, read_timeout_ms));
        TEST_ASSERT_EQUAL_UINT8 ('Z', last.header[0]);
    }
    close_server (&server);
}

//  Same limits and order as a UDP route: ENOTCONN, then EMSGSIZE above 890
//  bytes, then EINVAL. A body of exactly 890 bytes arrives intact.
void run_oversize_and_invalid (const char *transport_)
{
    SKIP_UNAVAILABLE (transport_);
    server_t server;
    open_server (transport_, &server);
    {
        std::unique_ptr<client_t> client = connect_client (server, false);
        const zlink_routing_id_t rid = wait_ready (server);
        bytes_t body (891);
        for (size_t i = 0; i < body.size (); ++i)
            body[i] = uint8_t (i);

        TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_INVALID_ARGUMENT,
                               zlink_stream_send_unreliable (server.socket, &rid, 0, 0, 1,
                                                             body.data (), 891));
        TEST_ASSERT_EQUAL_INT (EMSGSIZE, zlink_errno ());
        TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_INVALID_ARGUMENT,
                               zlink_stream_send_unreliable (server.socket, &rid, 0, 0, 0,
                                                             body.data (), 4));
        TEST_ASSERT_EQUAL_INT (EINVAL, zlink_errno ());
        TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_INVALID_ARGUMENT,
                               zlink_stream_send_unreliable (server.socket, &rid, 0, 0, 5,
                                                             body.data (), 4));
        TEST_ASSERT_EQUAL_INT (EINVAL, zlink_errno ());
        TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_INVALID_ARGUMENT,
                               zlink_stream_send_unreliable (server.socket, &rid, 0, 0, 1,
                                                             NULL, 4));
        TEST_ASSERT_EQUAL_INT (EINVAL, zlink_errno ());
        TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_INVALID_ARGUMENT,
                               zlink_stream_send_unreliable (server.socket, &rid, 0, 0, 1,
                                                             body.data (), 0));
        TEST_ASSERT_EQUAL_INT (EINVAL, zlink_errno ());
        const zlink_routing_id_t absent = {4, {0xff, 0xff, 0xff, 0xfe}};
        TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_NOT_CONNECTED,
                               zlink_stream_send_unreliable (server.socket, &absent, 0, 0, 1,
                                                             body.data (), 891));
        TEST_ASSERT_EQUAL_INT (ENOTCONN, zlink_errno ());

        TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_OK,
                               zlink_stream_send_unreliable (server.socket, &rid, 9, 0, 3,
                                                             body.data (), 890));
        rx_packet_t packet;
        TEST_ASSERT_TRUE (client->read_packet (&packet, read_timeout_ms));
        TEST_ASSERT_EQUAL_UINT (3, packet.header.size ());
        TEST_ASSERT_EQUAL_UINT (887, packet.body.size ());
        TEST_ASSERT_EQUAL_MEMORY (body.data (), packet.header.data (), 3);
        TEST_ASSERT_EQUAL_MEMORY (body.data () + 3, packet.body.data (), 887);
    }
    close_server (&server);
}
} // namespace

//  ZLINK_TEST_CASE selects one case or a comma-separated list of cases.
static bool case_selected (const char *selected_, const char *name_)
{
    if (!selected_)
        return true;
    const std::string list = std::string (",") + selected_ + ",";
    return list.find (std::string (",") + name_ + ",") != std::string::npos;
}

#define TRANSPORT_CASES(name)                                                                     \
    void test_##name##_tcp () { run_##name ("tcp"); }                                              \
    void test_##name##_ipc () { run_##name ("ipc"); }                                              \
    void test_##name##_tls () { run_##name ("tls"); }                                              \
    void test_##name##_ws () { run_##name ("ws"); }                                                \
    void test_##name##_wss () { run_##name ("wss"); }

TRANSPORT_CASES (wake)
TRANSPORT_CASES (fairness)
TRANSPORT_CASES (latest_only)
TRANSPORT_CASES (no_replay_after_reconnect)
TRANSPORT_CASES (oversize_and_invalid)

int main ()
{
    setup_test_environment ();
    UNITY_BEGIN ();
    const char *selected = getenv ("ZLINK_TEST_CASE");
#define RUN_SELECTED(name)                                                                         \
    if (case_selected (selected, #name))                                                           \
    RUN_TEST (name)
#define RUN_TRANSPORTS(name)                                                                       \
    RUN_SELECTED (test_##name##_tcp);                                                              \
    RUN_SELECTED (test_##name##_ipc);                                                              \
    RUN_SELECTED (test_##name##_tls);                                                              \
    RUN_SELECTED (test_##name##_ws);                                                               \
    RUN_SELECTED (test_##name##_wss)
    RUN_TRANSPORTS (wake);
    RUN_TRANSPORTS (fairness);
    RUN_TRANSPORTS (latest_only);
    RUN_TRANSPORTS (no_replay_after_reconnect);
    RUN_TRANSPORTS (oversize_and_invalid);
#undef RUN_TRANSPORTS
#undef RUN_SELECTED
    return UNITY_END ();
}
