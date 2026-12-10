/* SPDX-License-Identifier: Elastic-2.0 */
#include <zlink/stream_connector.hpp>
#include "runtime/connector_runtime.hpp"

#include <boost/asio.hpp>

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
} // namespace

int main (int argc, char **argv)
{
    const bool actor = argc > 1 && std::string_view (argv[1]) == "actor";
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