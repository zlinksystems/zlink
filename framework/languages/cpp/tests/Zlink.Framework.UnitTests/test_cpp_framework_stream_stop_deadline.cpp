/* SPDX-License-Identifier: Elastic-2.0 */
#include "../support/loopback_tcp_endpoint.hpp"

#include <zlink/framework.hpp>

#include <boost/asio/buffer.hpp>
#include <boost/asio/io_context.hpp>
#include <boost/asio/ip/tcp.hpp>

#include <array>
#include <chrono>
#include <cstddef>
#include <exception>
#include <future>
#include <iostream>
#include <memory>
#include <stdexcept>
#include <string>
#include <thread>
#include <utility>

namespace
{

namespace fw = zlink::framework;
namespace asio = boost::asio;
using asio::ip::tcp;
using steady_clock = std::chrono::steady_clock;
using namespace std::chrono_literals;

constexpr auto stop_deadline = 1000ms;
// Far above the deadline, so that a loaded machine does not reach it.
constexpr auto stop_limit = 10s;
constexpr auto setup_limit = 5s;
constexpr std::size_t payload_size = 32 * 1024;

class stop_deadline_session_t final : public fw::packet_stream_session_t
{
  public:
    explicit stop_deadline_session_t (std::shared_ptr<std::promise<fw::stream_t>> connected) :
        _connected (std::move (connected))
    {
    }

    fw::task_t<void> on_connected (fw::stream_t &stream) override
    {
        _connected->set_value (stream);
        co_return;
    }

    fw::task_t<void> on_disconnected (fw::stream_t &) override { co_return; }

    fw::task_t<void> on_error (fw::stream_t &, const fw::stream_error_t &) override { co_return; }

    fw::task_t<void> on_packet (fw::stream_t &,
                                const fw::session_message_context_t &,
                                const fw::message_t &) override
    {
        co_return;
    }

  private:
    std::shared_ptr<std::promise<fw::stream_t>> _connected;
};

// Writes until the connection admits no more output, and returns the admitted payload bytes.
std::size_t fill_output (fw::stream_t &stream)
{
    std::size_t admitted = 0;
    const auto limit = steady_clock::now () + setup_limit;
    while (steady_clock::now () < limit) {
        const auto write =
          stream.write_packet (fw::message_t::from (std::string (payload_size, 'x'))).async ();
        // A write is ready on return unless its admission waits for output to drain.
        if (!write.await_ready () && !write.result_for (1000ms))
            return admitted;
        write.result ().value ();
        admitted += payload_size;
    }
    throw std::runtime_error ("the connection kept admitting output");
}

[[maybe_unused]] std::size_t read_to_end (tcp::socket &client)
{
    std::array<char, 64 * 1024> buffer;
    std::size_t received = 0;
    for (;;) {
        boost::system::error_code error;
        received += client.read_some (asio::buffer (buffer), error);
        if (error)
            return received;
    }
}

// A stop ends by its deadline while the connection still holds output.
int stop_ends_by_its_deadline ()
{
    const auto connected = std::make_shared<std::promise<fw::stream_t>> ();
    auto accepted = connected->get_future ();
    auto app = std::make_unique<fw::app_t> (fw::app_t::create ());
    app->advanced ().services ().add_factory<stop_deadline_session_t> (
      [connected] (fw::service_provider_t &) {
          return std::make_unique<stop_deadline_session_t> (connected);
      },
      fw::service_lifetime_t::scoped);
    app->add_zlink_framework ()
      .add_stream_node ("stop-deadline")
      .bind ("tcp://127.0.0.1:0")
      .set_heartbeat (60s, 120s)
      .register_session<stop_deadline_session_t> ();

    asio::io_context io;
    tcp::socket client (io);
    auto running = std::async (std::launch::async, [&] { return app->run (0, nullptr); });
    std::size_t admitted = 0;
    try {
        const auto ready_limit = steady_clock::now () + setup_limit;
        while (!app->is_ready () && steady_clock::now () < ready_limit)
            std::this_thread::yield ();
        if (!app->is_ready ())
            throw std::runtime_error ("the application did not become ready");
        std::string endpoint;
        {
            auto services = app->advanced ().services ().build_provider ();
            endpoint = services.get_required<fw::framework_runtime_t> ()
                         .listener_status (fw::listener_kind_t::stream, "stop-deadline")
                         .endpoint;
        }
        client.connect ({asio::ip::address_v4::loopback (), fw::tests::endpoint_port (endpoint)});
        if (accepted.wait_for (setup_limit) != std::future_status::ready)
            throw std::runtime_error ("the session did not connect");
        auto stream = accepted.get ();
        admitted = fill_output (stream);
    }
    catch (const std::exception &error) {
        std::cerr << "STREAM stop fixture failed: " << error.what () << '\n';
        boost::system::error_code ignored;
        client.close (ignored);
        app->stop ();
        running.wait ();
        return 1;
    }

    const auto started = steady_clock::now ();
    auto shutdown = app->shutdown (stop_deadline);
    // The stop includes the release of the application object.
    auto stopping = std::async (std::launch::async, [&] {
        const int exit_code = running.get ();
        app.reset ();
        return exit_code;
    });
    if (stopping.wait_until (started + stop_limit) != std::future_status::ready) {
        std::cerr << "The stop did not end by its deadline (deadline=" << stop_deadline.count ()
                  << " ms, waited=" << std::chrono::milliseconds (stop_limit).count () << " ms)\n";
        // Release the fixture, so that this process reports the failure and ends.
        boost::system::error_code ignored;
        client.close (ignored);
        stopping.wait ();
        return 2;
    }
    if (const int exit_code = stopping.get ()) {
        std::cerr << "The application ended with exit code " << exit_code << '\n';
        return 5;
    }
    if (!shutdown.await_ready () || !shutdown.result ()) {
        std::cerr << "The stop ended without a shutdown result\n";
        return 3;
    }
#ifndef _WIN32
    // Output that is still unsent at the deadline is discarded. On Windows the client receives all
    // of it after the stop, so this can't be seen there. On every platform the stop began while the
    // connection admitted no more output.
    const auto received = read_to_end (client);
    if (received >= admitted) {
        std::cerr << "No output was left at the deadline: admitted=" << admitted
                  << " received=" << received << '\n';
        return 4;
    }
#endif
    return 0;
}

} // namespace

int main (int, char **)
{
    fw::completion_owner_t completion_owner;
    return stop_ends_by_its_deadline ();
}
