/* SPDX-License-Identifier: Elastic-2.0 */
#include <zlink/stream_connector.hpp>
#include "runtime/connector_runtime.hpp"
#include "runtime/protocol/header_codec.hpp"

#ifdef ZLINK_TEST_CORE_UNRELIABLE_LIMIT
#include "runtime/sockets/stream/unreliable_channel_queue.hpp"
static_assert (zlink::stream_connector::detail::max_unreliable_body_size
               == zlink::unreliable::MaxUnreliableBodyBytes);
#endif

#include <boost/asio.hpp>

#include <array>
#include <chrono>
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
void write_frame (tcp::socket &socket,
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
    boost::asio::write (socket, boost::asio::buffer (frame), error);
}

std::vector<std::uint8_t> read_header (tcp::socket &socket)
{
    std::array<std::uint8_t, 6> prefix{};
    boost::asio::read (socket, boost::asio::buffer (prefix));
    std::vector<std::uint8_t> header ((std::size_t (prefix[0]) << 8) | prefix[1]);
    boost::asio::read (socket, boost::asio::buffer (header));
    const auto payload_size = (std::size_t (prefix[2]) << 24) | (std::size_t (prefix[3]) << 16)
                              | (std::size_t (prefix[4]) << 8) | prefix[5];
    std::vector<std::uint8_t> payload (payload_size);
    boost::asio::read (socket, boost::asio::buffer (payload));
    return header;
}

int test_send (std::string_view mode)
{
    const bool compression = mode.starts_with ("compression");
    const bool actor_send = mode == "actor-send";
    boost::asio::io_context io;
    tcp::acceptor acceptor (io, {boost::asio::ip::address_v4::loopback (), 0});
    sc::connector_options_t options;
    options.endpoint = "tcp://127.0.0.1:" + std::to_string (acceptor.local_endpoint ().port ());
    options.dispatch_mode = sc::dispatch_mode_t::immediate;
    options.heartbeat.enabled = false;
    options.reconnect.enabled = false;
    if (compression) {
        options.compression = sc::compression_t::none;
        options.compression_codec.reset ();
    }
    auto connector = sc::connector_factory_t::create (options);
    std::promise<sc::error_code_t> error;
    auto result = error.get_future ();
    auto subscription = connector.on_error ([&] (const auto &problem) {
        if (problem.code == sc::error_code_t::validation_failed)
            error.set_value (problem.code);
    });
    std::promise<void> actor_ready;
    auto ready =
      connector.on<sc::packet_t> ("actor-ready", [&] (const auto &) { actor_ready.set_value (); });
    if (!connector.connect ())
        return 1;
    auto peer = std::async (std::launch::async, [&] {
        tcp::socket socket (io);
        acceptor.accept (socket);
        if (actor_send) {
            write_frame (socket, 5, "$zlink.actor.bound", {1, 0, 1, 1, 'a'});
            write_frame (socket, 5, "$zlink.actor.generation", {1, 0, 1, 0, 42});
            write_frame (socket, 1, "actor-ready", {});
        }
        return read_header (socket);
    });

    if (actor_send && actor_ready.get_future ().wait_for (2s) != std::future_status::ready) {
        (void) connector.close ();
        return 1;
    }
    auto actor = actor_send ? connector.actor ("a") : nullptr;
    if (actor_send && !actor) {
        (void) connector.close ();
        return 1;
    }
    sc::packet_t packet{.name = "probe", .payload = std::vector<std::uint8_t> (64, 'p')};
    auto call = actor ? actor->send (std::move (packet)) : connector.send (std::move (packet));
    if (mode == "compression-first")
        call.compress ();
    const bool same_call = &call.unreliable (255) == &call;
    if (mode == "compression")
        call.compress ();
    call.submit ();
    if (compression)
        connector.send (sc::packet_t{.name = "barrier"}).submit ();

    auto header = peer.get ();
    const auto closed = connector.close ();
    const auto kind = header.size () > 1 ? int (header[1]) : -1;
    if (!compression) {
        const auto channel = kind == 6 && header.size () > 4 ? int (header[4]) : -1;
        std::cout << "peer kind=" << kind << " channel=" << channel
                  << " (expected kind=6 channel=255)\n";
        const auto decoded = sc::detail::header_codec_t{}.decode (header);
        const auto slot = actor_send ? std::optional<std::uint16_t> (1) : std::nullopt;
        return closed && same_call && kind == 6 && channel == 255 && decoded
                   && decoded.value ().actor_slot == slot
                   && decoded.value ().unreliable->binding_generation == (actor_send ? 42 : 0)
                 ? 0
                 : 1;
    }

    const bool validation = result.wait_for (0s) == std::future_status::ready
                            && result.get () == sc::error_code_t::validation_failed;
    const bool barrier =
      header.size () == 12 && header[4] == 7
      && std::string_view (reinterpret_cast<const char *> (header.data () + 5), 7) == "barrier";
    std::cout << "ValidationFailed=" << validation << " writes before barrier=" << !barrier
              << " (expected 1 and 0)\n";
    return closed && same_call && validation && barrier ? 0 : 1;
}

int test_queue ()
{
    boost::asio::io_context io;
    tcp::acceptor acceptor (io, {boost::asio::ip::address_v4::loopback (), 0});
    sc::connector_options_t options;
    options.endpoint = "tcp://127.0.0.1:" + std::to_string (acceptor.local_endpoint ().port ());
    options.dispatch_mode = sc::dispatch_mode_t::immediate;
    options.heartbeat.enabled = false;
    options.reconnect.enabled = false;
    auto connector = sc::connector_factory_t::create (options);
    int rejected = 0;
    auto error = connector.on_error ([&] (const auto &problem) {
        if (problem.code == sc::error_code_t::validation_failed)
            ++rejected;
    });
    if (!connector.connect ())
        return 1;
    tcp::socket socket (io);
    acceptor.accept (socket);

    const auto state = std::static_pointer_cast<sc::detail::connector_state_t> (
      connector_internal_handle (connector));
    std::promise<void> release;
    boost::asio::post (state->write_strand, [ready = release.get_future ()] { ready.wait (); });
    connector.send (sc::packet_t{.name = "r1"}).submit ();
    connector.send (sc::packet_t{.name = "r2"}).submit ();
    connector.send (sc::packet_t{.name = "other"}).unreliable (255).submit ();
    connector.send (sc::packet_t{.name = "old"}).unreliable (0).submit ();
    // The "new" header is 11 bytes. Check the last accepted and first rejected sizes.
    const auto payload_limit = sc::detail::max_unreliable_body_size - 11;
    connector
      .send (sc::packet_t{.name = "new", .payload = std::vector<std::uint8_t> (payload_limit)})
      .unreliable (0)
      .submit ();
    connector
      .send (sc::packet_t{.name = "new", .payload = std::vector<std::uint8_t> (payload_limit + 1)})
      .unreliable (0)
      .submit ();
    release.set_value ();

    sc::detail::header_codec_t codec;
    for (const auto &[name, channel] : std::array<std::pair<std::string_view, int>, 4>{
           {{"r1", -1}, {"new", 0}, {"r2", -1}, {"other", 255}}}) {
        const auto header = codec.decode (read_header (socket));
        if (!header || header.value ().name != name
            || (header.value ().unreliable ? int (header.value ().unreliable->channel) : -1)
                 != channel)
            return 1;
    }
    const auto closed = connector.close ();
    std::cout << "R/U alternation and latest channel frames; oversized rejected=" << rejected
              << '\n';
    return closed && rejected == 1 ? 0 : 1;
}
} // namespace

int main (int argc, char **argv)
{
    const auto mode = argc > 1 ? std::string_view (argv[1]) : "one-way";
    if (mode == "send" || mode == "actor-send" || mode.starts_with ("compression"))
        return test_send (mode);
    if (mode == "queue")
        return test_queue ();
    const bool actor = mode == "actor";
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
