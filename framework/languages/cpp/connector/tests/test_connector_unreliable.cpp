/* SPDX-License-Identifier: Elastic-2.0 */
#include <zlink/stream_connector.hpp>
#include "runtime/connector_runtime.hpp"

#include <unreliable_channel_queue.hpp>
#include <zlink/detail/stream_unreliable_header.hpp>

#include <boost/asio.hpp>
#ifdef ZLINK_CONNECTOR_UNRELIABLE_TLS
#include <boost/asio/ssl.hpp>
#endif
#ifdef ZLINK_CONNECTOR_UNRELIABLE_WS
#include <boost/beast/websocket.hpp>
#ifdef ZLINK_CONNECTOR_UNRELIABLE_TLS
#include <boost/beast/websocket/ssl.hpp>
#endif
#endif

#include <array>
#include <chrono>
#include <set>
#include <future>
#include <iostream>
#include <string_view>
#include <thread>
#include <vector>

namespace sc = zlink::stream_connector;
using tcp = boost::asio::ip::tcp;
using namespace std::chrono_literals;

namespace
{
static_assert (zlink::detail::stream_wire::max_unreliable_body_bytes
                 == zlink::unreliable::MaxUnreliableBodyBytes,
               "The STREAM wire body limit must match Core");

void write_frame (auto &stream,
                  std::uint8_t kind,
                  std::string_view name,
                  std::vector<std::uint8_t> payload,
                  std::uint16_t slot = 0,
                  std::uint16_t generation = 0)
{
    std::vector<std::uint8_t> header{0xf2, kind, 0, std::uint8_t (slot ? 0x20 : 0)};
    if (kind == 6)
        header.insert (header.end (),
                       {7, std::uint8_t (generation >> 8), std::uint8_t (generation)});
    header.push_back (std::uint8_t (name.size ()));
    header.insert (header.end (), name.begin (), name.end ());
    if (slot)
        header.insert (header.end (), {std::uint8_t (slot >> 8), std::uint8_t (slot)});
    std::vector<std::uint8_t> frame{0, std::uint8_t (header.size ()), 0, 0,
                                    0, std::uint8_t (payload.size ())};
    frame.insert (frame.end (), header.begin (), header.end ());
    frame.insert (frame.end (), payload.begin (), payload.end ());
    boost::system::error_code error;
    if constexpr (requires { stream.write (boost::asio::buffer (frame), error); })
        stream.write (boost::asio::buffer (frame), error);
    else
        boost::asio::write (stream, boost::asio::buffer (frame), error);
}
using bytes_t = std::vector<std::uint8_t>;

bytes_t read_frame (auto &stream, boost::system::error_code &error)
{
    if constexpr (requires (boost::asio::streambuf &buffer) { stream.read (buffer, error); }) {
        boost::asio::streambuf buffer;
        stream.read (buffer, error);
        return {boost::asio::buffers_begin (buffer.data ()),
                boost::asio::buffers_end (buffer.data ())};
    } else {
        std::array<std::uint8_t, 6> prefix;
        boost::asio::read (stream, boost::asio::buffer (prefix), error);
        if (error)
            return {};
        std::size_t header = (prefix[0] << 8) | prefix[1];
        std::size_t payload = 0;
        for (std::size_t i = 2; i < prefix.size (); ++i)
            payload = (payload << 8) | prefix[i];
        bytes_t frame (prefix.size () + header + payload);
        std::copy (prefix.begin (), prefix.end (), frame.begin ());
        boost::asio::read (
          stream, boost::asio::buffer (frame.data () + prefix.size (), header + payload), error);
        return frame;
    }
}

bytes_t expected_frame (std::uint8_t channel, const bytes_t &payload)
{
    bytes_t frame{0,
                  9,
                  0,
                  0,
                  static_cast<std::uint8_t> (payload.size () >> 8),
                  static_cast<std::uint8_t> (payload.size ()),
                  0xf2,
                  6,
                  0,
                  0,
                  channel,
                  0,
                  0,
                  1,
                  'u'};
    frame.insert (frame.end (), payload.begin (), payload.end ());
    return frame;
}

template <typename Stream> void accept_peer (tcp::acceptor &acceptor, Stream &stream)
{
    if constexpr (requires { stream.accept (); }) {
        accept_peer (acceptor, stream.next_layer ());
        stream.accept ();
        stream.binary (true);
#ifdef ZLINK_CONNECTOR_UNRELIABLE_TLS
    } else if constexpr (requires { stream.handshake (boost::asio::ssl::stream_base::server); }) {
        acceptor.accept (stream.next_layer ());
        stream.handshake (boost::asio::ssl::stream_base::server);
#endif
    } else {
        acceptor.accept (stream);
    }
}

bool test_wire (std::string_view scheme, tcp::acceptor &acceptor, auto &stream, bool actor_bound)
{
    std::mutex mutex;
    std::condition_variable ready;
    std::vector<bytes_t> frames;
    bool peer_finished = false;
    std::vector<sc::error_code_t> errors;
    sc::connector_options_t options;
    options.endpoint =
      std::string (scheme) + "://127.0.0.1:" + std::to_string (acceptor.local_endpoint ().port ());
    options.skip_server_certificate_validation = true;
    options.dispatch_mode = sc::dispatch_mode_t::immediate;
    options.heartbeat.enabled = false;
    options.reconnect.enabled = false;
    auto connector = sc::connector_factory_t::create (options);
    auto barrier = connector.on<sc::packet_t> ("barrier", [&] (const auto &) {
        if (const auto actor = connector.actor ("a"))
            actor->send (sc::packet_t{.name = "u", .payload = {'p'}}).unreliable (7).submit ();
    });
    auto failure = connector.on_error ([&] (const auto &error) {
        const std::lock_guard lock (mutex);
        errors.push_back (error.code);
        if (error.code == sc::error_code_t::send_failed)
            std::cerr << scheme << ": public unreliable send => send_failed: " << error.message
                      << '\n';
        ready.notify_all ();
    });
    std::jthread peer ([&] {
        try {
            accept_peer (acceptor, stream);
            if (actor_bound) {
                write_frame (stream, 5, "$zlink.actor.bound", {1, 0x01, 0x02, 1, 'a'});
                write_frame (stream, 5, "$zlink.actor.generation", {1, 0x01, 0x02, 0, 1});
                write_frame (stream, 1, "barrier", {});
            }
            for (;;) {
                boost::system::error_code error;
                auto frame = read_frame (stream, error);
                if (error)
                    break;
                const std::lock_guard lock (mutex);
                frames.push_back (std::move (frame));
                ready.notify_all ();
            }
        }
        catch (const std::exception &error) {
            std::cerr << "peer: " << error.what () << '\n';
        }
        const std::lock_guard lock (mutex);
        peer_finished = true;
        ready.notify_all ();
    });

    const auto connected = connector.connect ();
    const bytes_t payload (881, 'p'); // 9-byte kind 6 header + 881-byte payload.
    if (connected && !actor_bound) {
        connector.send (sc::packet_t{.name = "u", .payload = {'c'}})
          .unreliable (7)
          .compress ()
          .submit ();
        connector.send (sc::packet_t{.name = "u", .payload = bytes_t (882, 'x')})
          .unreliable (7)
          .submit ();
        connector.send (sc::packet_t{.name = "u", .payload = payload}).unreliable (7).submit ();
    }
    if (connected) {
        std::unique_lock lock (mutex);
        ready.wait_for (lock, 2s, [&] {
            return !frames.empty () || peer_finished
                   || std::find (errors.begin (), errors.end (), sc::error_code_t::send_failed)
                        != errors.end ();
        });
    }
    connector.close ();
    peer.join ();
    if (actor_bound) {
        // Prefix, kind 6 with actor flag and generation 1, name, slot 0x0102, payload.
        const bytes_t expected{0,    11, 0, 0, 0, 1,   0xf2, 6,    0,
                               0x20, 7,  0, 1, 1, 'u', 0x01, 0x02, 'p'};
        const bool passed =
          connected && errors.empty () && frames == std::vector<bytes_t>{expected};
        std::cout << scheme << ": kind 6, actor flag 0x20, slot 0x0102, generation 1: "
                  << (passed ? "PASS" : "FAIL") << " (errors=" << errors.size ()
                  << ", frames=" << frames.size () << ")\n";
        return passed;
    }
    const auto validations =
      std::count (errors.begin (), errors.end (), sc::error_code_t::validation_failed);
    const bool passed =
      connected && validations == 2 && frames == std::vector<bytes_t>{expected_frame (7, payload)};
    std::cout << scheme << ": kind 6, channel 7, generation 0, uncompressed payload, "
              << "890-byte boundary and rejected frames absent: " << (passed ? "PASS" : "FAIL")
              << " (validation_failed=" << validations << ", frames=" << frames.size () << ")\n";
    return passed;
}

class gated_peer_t final : public sc::detail::stream_connection_t
{
  public:
    void async_read_packet (std::size_t, packet_read_completion_t) override {}

    void async_write (bytes_t frame, std::function<void (boost::system::error_code)> done) override
    {
        {
            const std::lock_guard lock (mutex);
            frames.push_back (std::move (frame));
            if (!released) {
                first_completion = std::move (done);
                ready.notify_all ();
                return;
            }
            ready.notify_all ();
        }
        done ({});
    }

    boost::system::error_code shutdown_and_close () override { return {}; }

    bool wait_for_frames (std::size_t count)
    {
        std::unique_lock lock (mutex);
        return ready.wait_for (lock, 2s, [&] { return frames.size () >= count; });
    }

    bool release ()
    {
        std::function<void (boost::system::error_code)> done;
        {
            const std::lock_guard lock (mutex);
            released = true;
            done = std::move (first_completion);
            if (frames.size () != 1 || !done)
                return false;
        }
        done ({});
        return true;
    }

    std::mutex mutex;
    std::vector<bytes_t> frames;

  private:
    std::condition_variable ready;
    bool released = false;
    std::function<void (boost::system::error_code)> first_completion;
};

bool test_replacement ()
{
    sc::connector_options_t options;
    options.endpoint = "tcp://127.0.0.1:1";
    options.dispatch_mode = sc::dispatch_mode_t::immediate;
    auto connector = sc::connector_factory_t::create (options);
    auto state = std::static_pointer_cast<sc::detail::connector_state_t> (
      connector_internal_handle (connector));
    auto peer = std::make_shared<gated_peer_t> ();
    {
        const std::lock_guard lock (state->transport_mutex);
        state->connection = peer;
    }
    auto failure = connector.on_error ([] (const auto &error) {
        std::cerr << "queue: public send error " << static_cast<int> (error.code) << ": "
                  << error.message << '\n';
    });
    connector.send (sc::packet_t{.name = "gate"}).submit ();
    bool passed = peer->wait_for_frames (1);
    if (passed) {
        connector.send (sc::packet_t{.name = "u", .payload = {'o'}}).unreliable (0).submit ();
        connector.send (sc::packet_t{.name = "u", .payload = {'n'}}).unreliable (0).submit ();
        connector.send (sc::packet_t{.name = "u", .payload = {'x'}}).unreliable (255).submit ();
        passed = peer->release () && peer->wait_for_frames (3);
    }
    connector.close ();
    const std::lock_guard lock (peer->mutex);
    const bytes_t gate{0, 9, 0, 0, 0, 0, 0xf2, 1, 0, 0, 4, 'g', 'a', 't', 'e'};
    passed = passed && peer->frames.front () == gate
             && std::multiset<bytes_t> (peer->frames.begin () + 1, peer->frames.end ())
                  == std::multiset<bytes_t>{expected_frame (0, {'n'}), expected_frame (255, {'x'})};
    std::cout << "held write: Old replaced, New and channel 255 retained: "
              << (passed ? "PASS" : "FAIL") << '\n';
    return passed;
}

bool test_wire_transport (std::string_view scheme, bool actor_bound, int argc, char **argv)
{
    boost::asio::io_context io;
    tcp::acceptor acceptor (io, {boost::asio::ip::address_v4::loopback (), 0});
    if (scheme == "tcp") {
        tcp::socket stream (io);
        return test_wire (scheme, acceptor, stream, actor_bound);
    }
#ifdef ZLINK_CONNECTOR_UNRELIABLE_WS
    if (scheme == "ws") {
        boost::beast::websocket::stream<tcp::socket> stream (io);
        return test_wire (scheme, acceptor, stream, actor_bound);
    }
#endif
#ifdef ZLINK_CONNECTOR_UNRELIABLE_TLS
    if ((scheme == "tls" || scheme == "wss") && argc == 4) {
        namespace ssl = boost::asio::ssl;
        ssl::context context (ssl::context::tls_server);
        context.use_certificate_chain_file (argv[2]);
        context.use_private_key_file (argv[3], ssl::context::pem);
        if (scheme == "tls") {
            ssl::stream<tcp::socket> stream (io, context);
            return test_wire (scheme, acceptor, stream, actor_bound);
        }
#ifdef ZLINK_CONNECTOR_UNRELIABLE_WS
        boost::beast::websocket::stream<ssl::stream<tcp::socket>> stream (io, context);
        return test_wire (scheme, acceptor, stream, actor_bound);
#endif
    }
#endif
    return false;
}

} // namespace

int main (int argc, char **argv)
{
    const std::string_view mode = argc > 1 ? argv[1] : "one-way";
    if (mode == "queue")
        return test_replacement () ? 0 : 1;
    if (mode == "actor-wire") {
        bool passed = test_wire_transport ("tcp", true, argc, argv);
#ifdef ZLINK_CONNECTOR_UNRELIABLE_WS
        passed = test_wire_transport ("ws", true, argc, argv) && passed;
#endif
#ifdef ZLINK_CONNECTOR_UNRELIABLE_TLS
        passed = test_wire_transport ("tls", true, argc, argv) && passed;
#ifdef ZLINK_CONNECTOR_UNRELIABLE_WS
        passed = test_wire_transport ("wss", true, argc, argv) && passed;
#endif
#endif
        return passed ? 0 : 1;
    }
    const bool actor = mode == "actor";
    if (!actor && mode != "one-way")
        return test_wire_transport (mode, false, argc, argv) ? 0 : 1;
    boost::asio::io_context io;
    tcp::acceptor acceptor (io, {boost::asio::ip::address_v4::loopback (), 0});
    std::jthread peer ([&] {
        tcp::socket socket (io);
        acceptor.accept (socket);
        if (actor) {
            write_frame (socket, 5, "$zlink.actor.bound", {1, 0, 1, 1, 'a'});
            write_frame (socket, 6, "push", {'p'}, 1, 1);
            write_frame (socket, 5, "$zlink.actor.generation", {1, 0, 1, 0, 1});
            write_frame (socket, 6, "push", {'s'}, 1, 2);
            write_frame (socket, 6, "push", {'m'}, 1, 1);
            write_frame (socket, 5, "$zlink.actor.unbound", {1, 0, 1});
            write_frame (socket, 6, "push", {'u'}, 1, 1);
        } else {
            write_frame (socket, 6, "push", {'m'});
        }
        write_frame (socket, 1, "barrier", {});
        std::uint8_t byte = 0;
        boost::system::error_code error;
        socket.read_some (boost::asio::buffer (&byte, 1), error);
    });

    sc::connector_options_t options;
    options.endpoint = "tcp://127.0.0.1:" + std::to_string (acceptor.local_endpoint ().port ());
    options.dispatch_mode = sc::dispatch_mode_t::immediate;
    options.heartbeat.enabled = false;
    options.reconnect.enabled = false;
    auto connector = sc::connector_factory_t::create (options);
    std::vector<std::uint8_t> delivered;
    bool correct_actor = true;
    std::promise<bool> complete;
    auto result = complete.get_future ();
    auto push = connector.on<sc::packet_t> ("push", [&] (const auto &message) {
        const auto &payload = message.payload.payload;
        delivered.insert (delivered.end (), payload.begin (), payload.end ());
        correct_actor = correct_actor && (actor ? message.actor_id == "a" : !message.actor_id);
    });
    auto barrier = connector.on<sc::packet_t> ("barrier", [&] (const auto &) {
        const auto state = std::static_pointer_cast<sc::detail::connector_state_t> (
          connector_internal_handle (connector));
        const std::lock_guard lock (state->transport_mutex);
        complete.set_value (correct_actor && delivered == std::vector<std::uint8_t>{'m'}
                            && state->stale_unreliable_drops == (actor ? 3u : 0u));
    });
    auto failure = connector.on_error ([&] (const auto &error) {
        std::cerr << "connector error " << static_cast<int> (error.code) << '\n';
    });
    const auto connected = connector.connect ();
    const bool passed =
      connected && result.wait_for (2s) == std::future_status::ready && result.get ();
    connector.close ();
    std::cout << (actor ? "actor generation" : "one-way kind 6") << ": "
              << (passed ? "PASS" : "FAIL") << '\n';
    return passed ? 0 : 1;
}
