/* SPDX-License-Identifier: MPL-2.0 */

//  A byte-stream STREAM server whose application does not read must stop
//  reading the socket once the receive pipe refuses writes
//  (core/doc/spec/core/socket/08-stream.ko.md:287, 540: a full RCVHWM stops the
//  pipe read and propagates backpressure, no data is dropped). The peer then
//  sees a full TCP window: its writes stop completing.
//
//  Per transport (tcp, tls, ws) the test checks, in order:
//   1. stall:   with the server application idle, the client's writes stop
//               completing. The verdict is the byte count the client got
//               accepted before it made no progress for stall_window_ms. If the
//               server engine kept reading, the client would keep completing
//               writes until it passed stall_ceiling_bytes (and, in the old
//               engine, until the 10 MiB engine buffer overflow killed the
//               connection).
//   2. holding: the server holds at most RCVHWM in the pipe (public
//               zlink_ctx_get_auto_hwm_budget_snapshot core_queue_accounted_bytes)
//               and, because the client could only get stall_ceiling_bytes
//               accepted in total, at most that much in the engine, kernel and
//               TLS buffers together. The bound is a byte count, not RSS, so it
//               does not depend on the allocator or on sanitizer quarantine.
//   3. resume:  when the application starts to read, every byte arrives once,
//               in order (position-dependent pattern).
//   4. no loss: the total sent is above 10 MiB and every byte arrives once.
//               The reader runs concurrently here, so this phase does not
//               reproduce the old 10 MiB disconnect; phase 2 catches that engine.

#include "testutil.hpp"
#include "testutil_unity.hpp"

#include <boost/asio.hpp>
#ifdef ZLINK_HAVE_TLS
#include <boost/asio/ssl.hpp>
#endif
#include <boost/beast/core.hpp>
#include <boost/beast/websocket.hpp>
#include <atomic>
#include <chrono>
#include <cstdint>
#include <cstring>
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

const uint64_t rcvhwm_bytes = 64u * 1024u;
const int kernel_buffer_bytes = 16 * 1024;
const size_t chunk_bytes = 16 * 1024;
//  Larger than the old engine buffer (10 MiB) so a drop at that size shows.
const size_t total_bytes = 12u * 1024u * 1024u;
//  Kernel buffers (client send + server receive), the pipe and TLS records stay
//  far below this. An engine that keeps reading passes it within milliseconds.
const size_t stall_ceiling_bytes = 2u * 1024u * 1024u;
//  No completed write for this long, after the peer had room, means the
//  window is closed.
const int stall_window_ms = 1000;
const int recv_timeout_ms = 100;
const int drain_deadline_ms = 20000;

unsigned char pattern_byte (uint64_t position_)
{
    return static_cast<unsigned char> ((position_ ^ (position_ >> 8) ^ (position_ >> 17)) * 31u
                                       + 7u);
}

typedef std::function<void (const boost::system::error_code &, size_t)> write_handler_t;
typedef std::function<void (const net::const_buffer &, write_handler_t)> write_fn_t;

struct pump_t
{
    pump_t (net::io_context &io_, write_fn_t write_) :
        io (io_), write (write_), submitted (0), completed (0), inflight (false), failed (false),
        last_progress (std::chrono::steady_clock::now ())
    {
    }

    void submit ()
    {
        if (inflight || failed || submitted >= total_bytes)
            return;
        const size_t size = std::min (chunk_bytes, total_bytes - static_cast<size_t> (submitted));
        chunk.resize (size);
        for (size_t i = 0; i != size; ++i)
            chunk[i] = pattern_byte (submitted + i);
        submitted += size;
        inflight = true;
        write (net::buffer (chunk), [this, size] (const boost::system::error_code &ec_, size_t n_) {
            inflight = false;
            if (ec_ || n_ != size) {
                failed = true;
                error = ec_.message ();
                return;
            }
            completed += size;
            last_progress = std::chrono::steady_clock::now ();
            submit ();
        });
    }

    net::io_context &io;
    write_fn_t write;
    std::vector<unsigned char> chunk;
    uint64_t submitted;
    uint64_t completed;
    bool inflight;
    bool failed;
    std::string error;
    std::chrono::steady_clock::time_point last_progress;
};

struct drain_t
{
    drain_t () : received (0), mismatch (false), failed (false), stop (false) {}

    void run (void *server_)
    {
        const auto deadline =
          std::chrono::steady_clock::now () + std::chrono::milliseconds (drain_deadline_ms);
        while (received < total_bytes && !stop.load () && std::chrono::steady_clock::now () < deadline) {
            zlink_msg_t part;
            zlink_msg_init (&part);
            const zlink_routing_id_t *rid = NULL;
            size_t has_more = 0;
            const zlink_recv_result_t rc =
              zlink_recv (server_, &rid, &part, 1, &has_more, ZLINK_RECV_FLAGS_NONE);
            if (rc != ZLINK_RECV_OK) {
                zlink_msg_close (&part);
                if (zlink_errno () == EAGAIN)
                    continue;
                failed = true;
                return;
            }
            const unsigned char *data = static_cast<const unsigned char *> (zlink_msg_data (&part));
            const size_t size = zlink_msg_size (&part);
            //  A zero-size message is a connection notification, not payload.
            for (size_t i = 0; i != size; ++i) {
                if (data[i] != pattern_byte (received + i)) {
                    mismatch = true;
                    break;
                }
            }
            received += size;
            zlink_msg_close (&part);
            if (mismatch)
                return;
        }
    }

    std::atomic<uint64_t> received;
    std::atomic<bool> mismatch;
    std::atomic<bool> failed;
    std::atomic<bool> stop;
};

uint64_t core_queue_accounted_bytes ()
{
    zlink_auto_hwm_budget_snapshot_t snapshot;
    memset (&snapshot, 0, sizeof (snapshot));
    snapshot.abi_version = ZLINK_AUTO_HWM_BUDGET_SNAPSHOT_ABI_V1;
    snapshot.struct_size = sizeof (snapshot);
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK,
                           zlink_ctx_get_auto_hwm_budget_snapshot (get_test_context (), &snapshot));
    return snapshot.core_queue_accounted_bytes;
}

//  Phase 1 and 2: run the pump until it stalls or passes the ceiling.
void run_until_stalled (pump_t &pump_, net::io_context &io_)
{
    pump_.submit ();
    for (;;) {
        io_.run_for (std::chrono::milliseconds (10));
        if (pump_.failed)
            return;
        if (pump_.completed > stall_ceiling_bytes)
            return;
        const auto idle = std::chrono::steady_clock::now () - pump_.last_progress;
        if (pump_.completed > 0
            && idle > std::chrono::milliseconds (stall_window_ms))
            return;
    }
}

void run_transport (const char *transport_)
{
    if (!zlink_has (transport_))
        TEST_IGNORE_MESSAGE ("transport unavailable");
    const bool tls = strcmp (transport_, "tls") == 0;
    const bool websocket = strcmp (transport_, "ws") == 0;

    void *server = test_context_socket (ZLINK_SOCKET_STREAM);
    const zlink_stream_recv_mode_t mode = ZLINK_STREAM_RECV_MODE_RAW;
    const int linger = 0;
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK,
                           zlink_set_stream_option (server, ZLINK_STREAM_OPT_RECV_MODE, &mode,
                                                    sizeof (mode)));
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK,
                           zlink_set_option (server, ZLINK_OPT_RCVHWM, &rcvhwm_bytes,
                                             sizeof (rcvhwm_bytes)));
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK,
                           zlink_set_option (server, ZLINK_OPT_RCVBUF, &kernel_buffer_bytes,
                                             sizeof (kernel_buffer_bytes)));
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK,
                           zlink_set_option (server, ZLINK_OPT_RCVTIMEO, &recv_timeout_ms,
                                             sizeof (recv_timeout_ms)));
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK,
                           zlink_set_option (server, ZLINK_OPT_LINGER, &linger, sizeof (linger)));
#ifdef ZLINK_HAVE_TLS
    tls_test_files_t files;
    if (tls) {
        files = make_tls_test_files ();
        TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK,
                               zlink_set_option (server, ZLINK_OPT_TLS_CERT,
                                                 files.server_cert.data (),
                                                 files.server_cert.size ()));
        TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK,
                               zlink_set_option (server, ZLINK_OPT_TLS_KEY,
                                                 files.server_key.data (),
                                                 files.server_key.size ()));
    }
#endif
    const std::string bind_address = std::string (transport_) + "://127.0.0.1:*";
    TEST_ASSERT_EQUAL_INT (ZLINK_BIND_OK, zlink_bind (server, bind_address.c_str ()));
    char endpoint[256];
    size_t size = sizeof (endpoint);
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK,
                           zlink_get_option (server, ZLINK_OPT_LAST_ENDPOINT, endpoint, &size));
    unsigned int port = 0;
    TEST_ASSERT_EQUAL_INT (1, sscanf (strrchr (endpoint, ':') + 1, "%u", &port));

    net::io_context io;
    tcp::socket socket (io);
    socket.open (tcp::v4 ());
    socket.set_option (net::socket_base::send_buffer_size (kernel_buffer_bytes));
    socket.connect (tcp::endpoint (net::ip::make_address ("127.0.0.1"), port));

    //  The stream objects live until the end of the function.
    std::unique_ptr<ws::stream<tcp::socket> > ws_client;
#ifdef ZLINK_HAVE_TLS
    std::unique_ptr<net::ssl::context> tls_context;
    std::unique_ptr<net::ssl::stream<tcp::socket> > tls_client;
#endif
    std::unique_ptr<tcp::socket> tcp_client;
    write_fn_t write;
    if (websocket) {
        ws_client.reset (new ws::stream<tcp::socket> (std::move (socket)));
        ws_client->binary (true);
        ws_client->handshake ("127.0.0.1", "/");
        write = [&] (const net::const_buffer &buffer_, write_handler_t handler_) {
            ws_client->async_write (buffer_, handler_);
        };
    }
#ifdef ZLINK_HAVE_TLS
    else if (tls) {
        tls_context.reset (new net::ssl::context (net::ssl::context::tls_client));
        tls_context->load_verify_file (files.ca_cert);
        tls_client.reset (new net::ssl::stream<tcp::socket> (std::move (socket), *tls_context));
        tls_client->set_verify_mode (net::ssl::verify_peer);
        tls_client->handshake (net::ssl::stream_base::client);
        write = [&] (const net::const_buffer &buffer_, write_handler_t handler_) {
            net::async_write (*tls_client, buffer_, handler_);
        };
    }
#endif
    else {
        tcp_client.reset (new tcp::socket (std::move (socket)));
        write = [&] (const net::const_buffer &buffer_, write_handler_t handler_) {
            net::async_write (*tcp_client, buffer_, handler_);
        };
    }

    pump_t pump (io, write);
    run_until_stalled (pump, io);
    const uint64_t accepted_at_stall = pump.completed;
    const uint64_t pipe_bytes = core_queue_accounted_bytes ();
    char verdict[256];
    snprintf (verdict, sizeof (verdict),
              "%s: server application idle, client write error=%d accepted=%llu bytes "
              "(ceiling %zu, window %d ms) pipe=%llu bytes (RCVHWM %llu)",
              transport_, pump.failed ? 1 : 0, static_cast<unsigned long long> (accepted_at_stall),
              stall_ceiling_bytes, stall_window_ms, static_cast<unsigned long long> (pipe_bytes),
              static_cast<unsigned long long> (rcvhwm_bytes));
    printf ("%s\n", verdict);
    TEST_ASSERT_FALSE_MESSAGE (pump.failed, verdict);
    TEST_ASSERT_TRUE_MESSAGE (accepted_at_stall <= stall_ceiling_bytes, verdict);
    TEST_ASSERT_TRUE_MESSAGE (accepted_at_stall > 0, verdict);
    //  The pipe is full once in_flight >= RCVHWM (pipe.hpp check_hwm), so the
    //  write that crossed it may exceed RCVHWM by one engine read. One read is
    //  bounded by the server's SO_RCVBUF, which the kernel doubles (socket(7)).
    TEST_ASSERT_TRUE_MESSAGE (pipe_bytes <= rcvhwm_bytes + 2u * kernel_buffer_bytes, verdict);

    //  Phase 3 and 4: the application starts to read; the rest of total_bytes
    //  (above the old 10 MiB engine buffer) must arrive without loss.
    drain_t drain;
    std::thread reader ([&] () { drain.run (server); });
    const auto deadline =
      std::chrono::steady_clock::now () + std::chrono::milliseconds (drain_deadline_ms);
    while (!pump.failed && pump.completed < total_bytes
           && drain.received.load () < total_bytes && !drain.mismatch && !drain.failed
           && std::chrono::steady_clock::now () < deadline)
        io.run_for (std::chrono::milliseconds (10));
    //  Writes complete before the reader has seen the last byte.
    while (!drain.mismatch && !drain.failed && drain.received.load () < total_bytes
           && std::chrono::steady_clock::now () < deadline)
        io.run_for (std::chrono::milliseconds (1));
    drain.stop.store (true);
    reader.join ();
    snprintf (verdict, sizeof (verdict),
              "%s: after resume client completed=%llu server received=%llu of %zu bytes",
              transport_, static_cast<unsigned long long> (pump.completed),
              static_cast<unsigned long long> (drain.received.load ()), total_bytes);
    printf ("%s\n", verdict);

    TEST_ASSERT_FALSE_MESSAGE (pump.failed, pump.error.c_str ());
    TEST_ASSERT_FALSE_MESSAGE (drain.failed, "server recv failed");
    TEST_ASSERT_FALSE_MESSAGE (drain.mismatch, "bytes out of order or corrupted");
    TEST_ASSERT_TRUE_MESSAGE (pump.completed == total_bytes, verdict);
    TEST_ASSERT_TRUE_MESSAGE (drain.received.load () == total_bytes, verdict);

    boost::system::error_code ignored;
    if (websocket)
        beast::get_lowest_layer (*ws_client).close (ignored);
#ifdef ZLINK_HAVE_TLS
    else if (tls)
        beast::get_lowest_layer (*tls_client).close (ignored);
#endif
    else
        tcp_client->close (ignored);
    io.restart ();
    io.poll ();
#ifdef ZLINK_HAVE_TLS
    if (tls)
        cleanup_tls_test_files (files);
#endif
    test_context_socket_close_zero_linger (server);
}
}

void test_stream_tcp_rx_backpressure () { run_transport ("tcp"); }
void test_stream_tls_rx_backpressure () { run_transport ("tls"); }
void test_stream_ws_rx_backpressure () { run_transport ("ws"); }

int main ()
{
    setup_test_environment ();
    UNITY_BEGIN ();
    const char *selected = getenv ("ZLINK_TEST_CASE");
#define RUN_SELECTED(name) \
    if (!selected || strcmp (selected, #name) == 0) RUN_TEST (name)
    RUN_SELECTED (test_stream_tcp_rx_backpressure);
    RUN_SELECTED (test_stream_tls_rx_backpressure);
    RUN_SELECTED (test_stream_ws_rx_backpressure);
#undef RUN_SELECTED
    return UNITY_END ();
}
