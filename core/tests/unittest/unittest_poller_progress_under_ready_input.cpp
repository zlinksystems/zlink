/* SPDX-License-Identifier: MPL-2.0 */

#include "../testutil_unity.hpp"

#include "transports/ws/ws_transport_common_internal.hpp"

#include <unity.h>
#include <cstdlib>

#if defined ZLINK_IOTHREAD_POLLER_USE_ASIO && defined ZLINK_HAVE_ASIO_WS

#include "core/ctx.hpp"
#include "core/i_poll_events.hpp"
#include "core/io_thread.hpp"
#include "core/object.hpp"
#include "engine/asio/asio_poller.hpp"
#include "engine/asio/i_asio_transport.hpp"

#include <chrono>
#include <cstdio>
#include <functional>
#include <future>
#include <string>
#include <thread>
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
        reads (0), cancelled (false),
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
        net::post (_executor,
                   [this, buffers = buffers_,
                    handler = std::forward<Handler> (handler_)] () mutable {
                       error_t ec;
                       const size_t n = read_some (buffers, ec);
                       handler (ec, n);
                   });
    }

    template <typename Buffers>
    size_t write_some (const Buffers &buffers_, error_t &ec_)
    {
        ec_.clear ();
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
    size_t reads;
    bool cancelled;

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

std::string binary_frame (unsigned char payload_)
{
    // FIN, opcode, mask bit, one payload byte, four-byte mask, masked payload.
    const unsigned char raw[] = {
      0x82, 0x81, 0x5a, 0, 0, 0,
      static_cast<unsigned char> (0x5a ^ payload_)};
    return std::string (reinterpret_cast<const char *> (raw), sizeof (raw));
}

std::string binary_frames (size_t count_, size_t offset_ = 0)
{
    std::string wire;
    for (size_t i = 0; i < count_; ++i)
        wire += binary_frame (static_cast<unsigned char> (offset_ + i));
    return wire;
}

template <typename Connection>
struct reader_t
{
    explicit reader_t (const std::shared_ptr<Connection> &connection_) :
        connection (connection_), count (0), target (0), pending (false),
        binary_and_ordered (true), value (0)
    {
    }

    static void on_read (void *ctx_, const error_t &ec_, size_t bytes_)
    {
        reader_t *const self = static_cast<reader_t *> (ctx_);
        self->pending = false;
        self->error = ec_;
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
        common::async_read_some (
          connection.get (), true, &value, 1,
          zlink::i_asio_transport::completion_callback_t (&reader_t::on_read, this),
          "WS test");
    }

    std::shared_ptr<Connection> connection;
    size_t count;
    size_t target;
    bool pending;
    bool binary_and_ordered;
    error_t error;
    unsigned char value;
    std::function<void ()> on_completion;
};

void connect_pair (common::socket_t &receiver_, common::socket_t &sender_,
                   net::io_context &io_)
{
    tcp::acceptor acceptor (io_, tcp::endpoint (net::ip::address_v4::loopback (), 0));
    sender_.connect (acceptor.local_endpoint ());
    acceptor.accept (receiver_);
}

struct timer_event_t : zlink::i_poll_events
{
    void in_event () override {}
    void out_event () override {}
    void timer_event (int id_) override { fire (id_); }
    std::function<void (int)> fire;
};

struct mailbox_probe_t : zlink::object_t
{
    mailbox_probe_t (zlink::ctx_t *ctx_, uint32_t tid_) : object_t (ctx_, tid_) {}

    void process_term (int linger_) override { observe (linger_); }

    std::function<void (int)> observe;
};

void await_poller_observation (std::future<void> &observation_, const char *stage_)
{
    if (observation_.wait_for (std::chrono::seconds (5)) != std::future_status::ready) {
        std::fprintf (stderr, "Poller watchdog waiting for %s\n", stage_);
        std::abort ();
    }
}

void check_ready_ws_progress (bool check_timer_)
{
    void *ctx_handle = zlink_ctx_new ();
    TEST_ASSERT_NOT_NULL (ctx_handle);
    TEST_ASSERT_SUCCESS_ERRNO (zlink_ctx_set (ctx_handle, ZLINK_IO_THREADS, 1));
    void *socket = zlink_socket (ctx_handle, ZLINK_SOCKET_PAIR);
    TEST_ASSERT_NOT_NULL (socket);
    auto *ctx = static_cast<zlink::ctx_t *> (ctx_handle);
    auto *io_thread = ctx->choose_io_thread (0);
    TEST_ASSERT_NOT_NULL (io_thread);
    auto &poller = *io_thread->get_poller ();
    auto &io = io_thread->get_io_context ();
    mailbox_probe_t destination (ctx, io_thread->get_tid ());
    mailbox_probe_t timer_destination (ctx, io_thread->get_tid ());

    // Each scripted lower read is already available when Beast requests it.
    const size_t total = 512;
    const size_t frames_per_read = 128;
    const int token = 0x29;
    const auto send_command = [ctx, token] (mailbox_probe_t &target_) {
        zlink::command_t command = {};
        command.destination = &target_;
        command.type = zlink::command_t::term;
        command.args.term.linger = token;
        ctx->send_command (target_.get_tid (), command);
    };
    size_t at_peer = 0, at_timer = 0, at_mailbox = 0, read_count = 0;
    size_t at_timer_mailbox = 0;
    unsigned timer_mailbox_calls = 0;
    bool timer_mailbox_ok = false;
    unsigned timer_calls = 0, mailbox_calls = 0;
    bool peer_ok = false, binary_and_ordered = false, mailbox_ok = false;
    {
        auto connection = std::make_shared<scripted_connection_t> (io);
        connection->accept ();
        auto &lower = connection->stream.next_layer ();
        for (size_t offset = 0; offset < total; offset += frames_per_read)
            lower.input.push_back (binary_frames (frames_per_read, offset));

        common::socket_t peer (io), sender (io);
        connect_pair (peer, sender, io);
        reader_t<scripted_connection_t> reader (connection);
        reader.target = total;
        unsigned char sent = 0x5a, received = 0;
        std::thread::id ws_thread;
        std::promise<void> first_read, command_sent;
        auto first = first_read.get_future ();
        auto submitted = command_sent.get_future ();
        auto done = std::make_shared<std::promise<void>> ();
        auto finished = done->get_future ();
        bool peer_done = false;
        auto finish = [&] {
            if (peer_done && timer_calls && mailbox_calls && timer_mailbox_calls
                && !reader.pending
                && (reader.count == total || reader.error)) {
                // Observe the result after the final completion returns.
                net::post (io, [done] { done->set_value (); });
            }
        };
        timer_event_t timer;
        timer.fire = [&] (int) {
            if (++timer_calls == 1) {
                at_timer = reader.count;
                // Exercise a real mailbox command originating in a due Core timer.
                send_command (timer_destination);
                finish ();
            }
        };
        destination.observe = [&] (int linger_) {
            if (++mailbox_calls == 1) {
                at_mailbox = reader.count;
                mailbox_ok = linger_ == token && std::this_thread::get_id () == ws_thread;
                finish ();
            }
        };

        timer_destination.observe = [&] (int linger_) {
            if (++timer_mailbox_calls == 1) {
                at_timer_mailbox = reader.count;
                timer_mailbox_ok = linger_ == token && std::this_thread::get_id () == ws_thread;
                finish ();
            }
        };

        reader.on_completion = [&] {
            if (reader.count == 1 && !reader.error) {
                ws_thread = std::this_thread::get_id ();
                poller.add_timer (0, &timer, 1);
                first_read.set_value ();
                submitted.wait ();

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

        net::post (io, [&] { reader.read (); });
        await_poller_observation (first, "the first WS frame");
        send_command (destination);
        command_sent.set_value ();
        await_poller_observation (finished, "WS, peer, timer and mailbox completion");
        read_count = reader.count;
        binary_and_ordered = reader.binary_and_ordered;
    }
    TEST_ASSERT_SUCCESS_ERRNO (zlink_close (socket));
    TEST_ASSERT_SUCCESS_ERRNO (zlink_ctx_term (ctx_handle));

    std::printf (
      "WS read progress: peer_at=%zu core_timer_at=%zu mailbox_at=%zu "
      "timer_mailbox_at=%zu total=%zu\n",
      at_peer, at_timer, at_mailbox, at_timer_mailbox, read_count);
    TEST_ASSERT_TRUE (peer_ok);
    TEST_ASSERT_TRUE (binary_and_ordered);
    TEST_ASSERT_EQUAL_UINT64 (total, read_count);
    TEST_ASSERT_GREATER_OR_EQUAL_UINT64 (1, at_peer);
    // Regression guard: a command submitted before the WS backlog is FIFO
    // behind at most one read even on the old loop (main: mailbox_at=1).
    // The failing path on the old loop is the timer-issued command below.
    TEST_ASSERT_TRUE (mailbox_ok);
    TEST_ASSERT_EQUAL_UINT (1, mailbox_calls);
    TEST_ASSERT_GREATER_OR_EQUAL_UINT64 (1, at_mailbox);
    TEST_ASSERT_LESS_THAN_UINT64_MESSAGE (
      read_count, at_mailbox, "Mailbox command must run before the last WS read completes");
    if (check_timer_) {
        TEST_ASSERT_EQUAL_UINT (1, timer_calls);
        TEST_ASSERT_GREATER_OR_EQUAL_UINT64 (1, at_timer);
        TEST_ASSERT_LESS_THAN_UINT64_MESSAGE (
          read_count, at_timer, "Core timer must run before the last WS read completes");
    } else {
        TEST_ASSERT_TRUE (timer_mailbox_ok);
        TEST_ASSERT_EQUAL_UINT (1, timer_mailbox_calls);
        TEST_ASSERT_GREATER_OR_EQUAL_UINT64 (1, at_timer_mailbox);
        TEST_ASSERT_LESS_THAN_UINT64_MESSAGE (
          read_count, at_timer_mailbox,
          "Timer-issued mailbox command must run before the last WS read completes");
    }
}

void test_core_timer_starts_under_ready_ws_input ()
{
    check_ready_ws_progress (true);
}

void test_timer_issued_mailbox_command_starts_under_ready_ws_input ()
{
    check_ready_ws_progress (false);
}

void test_core_timer_turns_and_stop ()
{
    enum event_t
    {
        rearm,
        other_due,
        cancelled,
        asio_turn,
        future_timer,
        after_stop,
        shutdown_drain
    };
    constexpr int delay_ms = 25;
    uint64_t earliest = 0, fired_at = 0;
    bool woke = false;
    int rearm_calls = 0;
    std::vector<int> events;
    zlink::clock_t clock;
    zlink::thread_ctx_t thread_ctx;
    timer_event_t timer;
    {
        zlink::asio_poller_t poller (thread_ctx);
        auto &io = poller.get_io_context ();
        auto done = std::make_shared<std::promise<void>> ();
        auto finished = done->get_future ();
        timer.fire = [&] (int id_) {
            events.push_back (id_);
            if (id_ == rearm && ++rearm_calls == 1) {
                poller.cancel_timer (&timer, cancelled);
                poller.add_timer (0, &timer, rearm);
                net::post (io, [&] { events.push_back (asio_turn); });
            } else if (id_ == future_timer) {
                fired_at = clock.now_ms ();
                poller.add_timer (0, &timer, after_stop);
                net::post (io, [&, done] {
                    events.push_back (shutdown_drain);
                    done->set_value ();
                });
                poller.stop ();
            }
        };
        net::steady_timer wake (io, std::chrono::milliseconds (10));
        wake.async_wait ([&] (const error_t &ec_) {
            woke = !ec_;
            earliest = clock.now_ms () + delay_ms;
            poller.add_timer (delay_ms, &timer, future_timer);
            poller.add_timer (0, &timer, rearm);
            poller.add_timer (0, &timer, cancelled);
            poller.add_timer (0, &timer, other_due);
        });
        poller.start ();
        await_poller_observation (finished, "the Core timer stop and shutdown drain");
    }

    const int expected[] = {rearm, asio_turn, other_due, rearm, future_timer, shutdown_drain};
    TEST_ASSERT_TRUE (woke);
    TEST_ASSERT_GREATER_OR_EQUAL_UINT64 (earliest, fired_at);
    TEST_ASSERT_EQUAL_UINT64 (sizeof (expected) / sizeof (expected[0]), events.size ());
    TEST_ASSERT_EQUAL_INT_ARRAY (expected, events.data (), events.size ());
}
}

#endif

void setUp () {}
void tearDown () {}

int main ()
{
    UNITY_BEGIN ();
#if defined ZLINK_IOTHREAD_POLLER_USE_ASIO && defined ZLINK_HAVE_ASIO_WS
    RUN_TEST (test_core_timer_starts_under_ready_ws_input);
    RUN_TEST (test_timer_issued_mailbox_command_starts_under_ready_ws_input);
    RUN_TEST (test_core_timer_turns_and_stop);
#else
    TEST_IGNORE_MESSAGE ("Asio WebSocket support is disabled");
#endif
    return UNITY_END ();
}
