/* SPDX-License-Identifier: Elastic-2.0 */
#include "../support/cpp_source_root.hpp"
#include "../support/loopback_tcp_endpoint.hpp"

#include <zlink/framework.hpp>
#include <zlink/stream_connector.hpp>

#include <boost/asio/buffer.hpp>
#include <boost/asio/io_context.hpp>
#include <boost/asio/ip/tcp.hpp>

#include <array>
#include <chrono>
#include <condition_variable>
#include <cstddef>
#include <exception>
#include <future>
#include <iostream>
#include <memory>
#include <mutex>
#include <optional>
#include <stdexcept>
#include <string>
#include <string_view>
#include <thread>
#include <utility>
#include <vector>

namespace
{

namespace fw = zlink::framework;
namespace sc = zlink::stream_connector;
namespace asio = boost::asio;
using asio::ip::tcp;
using steady_clock = std::chrono::steady_clock;
using namespace std::chrono_literals;

// Far above the time a stop needs, so that a loaded machine does not reach it.
constexpr auto stop_limit = 10s;
constexpr auto setup_limit = 5s;
constexpr auto idle_client_count = std::size_t{100};
constexpr auto idle_stop_diff_limit = 2s;
constexpr std::size_t payload_size = 32 * 1024;
constexpr std::string_view last_packet_name = "last-message";
constexpr std::string_view last_message = "the last message";

enum class output_t
{
    // The connection admits no more output; shutdown must not wait past linger for session-closing.
    full,
    // Output waits behind a client that does not read, but the session can still be closed.
    queued
};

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

struct idle_tracker_t
{
    std::mutex mutex;
    std::condition_variable cv;
    std::size_t connected = 0;

    void mark_connected ()
    {
        {
            std::lock_guard lock (mutex);
            ++connected;
        }
        cv.notify_all ();
    }

    bool wait_connected (std::size_t expected)
    {
        std::unique_lock lock (mutex);
        return cv.wait_for (lock, setup_limit, [&] { return connected >= expected; });
    }
};

class idle_session_t final : public fw::packet_stream_session_t
{
  public:
    explicit idle_session_t (std::shared_ptr<idle_tracker_t> tracker) :
        _tracker (std::move (tracker))
    {
    }

    fw::task_t<void> on_connected (fw::stream_t &) override
    {
        _tracker->mark_connected ();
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
    std::shared_ptr<idle_tracker_t> _tracker;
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

std::size_t
write_admitted (fw::stream_t &stream, std::string payload, std::string_view packet_name = {})
{
    const auto size = payload.size ();
    auto call = stream.write_packet (fw::message_t::from (std::move (payload)));
    if (!packet_name.empty ())
        call.packet_name (std::string (packet_name));
    const auto write = call.async ();
    const auto admitted = write.result_for (setup_limit);
    if (!admitted)
        throw std::runtime_error ("the connection did not admit the output");
    admitted->value ();
    return size;
}

std::size_t write_output (fw::stream_t &stream, output_t output)
{
    switch (output) {
        case output_t::full:
            return fill_output (stream);
        case output_t::queued: {
            // Together more than the transport buffers hold. The second one alone stays below the
            // send HWM, so that session-closing is still admitted behind it.
            constexpr std::size_t size = 3 * 1024 * 1024;
            const auto first = write_admitted (stream, std::string (size, 'x'));
            return first + write_admitted (stream, std::string (size, 'x'));
        }
    }
    throw std::logic_error ("unknown output");
}

#ifndef _WIN32
std::string read_to_end (tcp::socket &client)
{
    std::array<char, 64 * 1024> buffer;
    std::string received;
    for (;;) {
        boost::system::error_code error;
        received.append (buffer.data (), client.read_some (asio::buffer (buffer), error));
        if (error)
            return received;
    }
}
#endif

void wait_until_ready (fw::app_t &app)
{
    const auto ready_limit = steady_clock::now () + setup_limit;
    while (!app.is_ready () && steady_clock::now () < ready_limit)
        std::this_thread::yield ();
    if (!app.is_ready ())
        throw std::runtime_error ("the application did not become ready");
}

std::string stream_endpoint (fw::app_t &app, std::string_view name)
{
    auto services = app.advanced ().services ().build_provider ();
    return services.get_required<fw::framework_runtime_t> ()
      .listener_status (fw::listener_kind_t::stream, std::string (name))
      .endpoint;
}

// A stop ends in time while the client keeps the connection open.
int stop_ends_in_time (output_t output)
{
    const std::chrono::milliseconds stop_deadline = 30s;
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
        wait_until_ready (*app);
        const auto endpoint = stream_endpoint (*app, "stop-deadline");
        client.connect ({asio::ip::address_v4::loopback (), fw::tests::endpoint_port (endpoint)});
        if (accepted.wait_for (setup_limit) != std::future_status::ready)
            throw std::runtime_error ("the session did not connect");
        auto stream = accepted.get ();
        admitted = write_output (stream, output);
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
        std::cerr << "The stop did not end in time (deadline=" << stop_deadline.count ()
                  << " ms, waited=" << std::chrono::milliseconds (stop_limit).count () << " ms)\n";
        // Release the fixture, so that this process reports the failure and ends.
        boost::system::error_code ignored;
        client.shutdown (tcp::socket::shutdown_both, ignored);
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
    const auto terminal = shutdown.result ().value ();
    if (terminal.outcome != fw::termination_outcome_t::stopped
        || terminal.reason != fw::termination_reason_t::none) {
        std::cerr << "Unexpected shutdown terminal: outcome=" << static_cast<int> (terminal.outcome)
                  << " reason=" << static_cast<int> (terminal.reason) << '\n';
        return 6;
    }
#ifndef _WIN32
    // Output that is still unsent when the stop ends is discarded. On Windows the client receives
    // all of it after the stop, so this can't be seen there.
    const auto received = read_to_end (client).size ();
    if (received >= admitted) {
        std::cerr << "No output was left at the end of the stop: admitted=" << admitted
                  << " received=" << received << '\n';
        return 4;
    }
#else
    (void) admitted;
#endif
    return 0;
}

// §10: with default linger and >= 1s remaining on a normal Shutdown, a reading client observes
// the last application message and then session-closing with public close reason ServerDrain.
int read_receives_last_message_and_server_drain (std::string_view bind_endpoint, bool secure)
{
    constexpr auto stop_deadline = 30s;
    const auto connected = std::make_shared<std::promise<fw::stream_t>> ();
    auto accepted = connected->get_future ();
    auto app = std::make_unique<fw::app_t> (fw::app_t::create ());
    app->advanced ().services ().add_factory<stop_deadline_session_t> (
      [connected] (fw::service_provider_t &) {
          return std::make_unique<stop_deadline_session_t> (connected);
      },
      fw::service_lifetime_t::scoped);
    auto node = app->add_zlink_framework ().add_stream_node ("stop-read");
    node.bind (std::string (bind_endpoint))
      .set_heartbeat (60s, 120s)
      .register_session<stop_deadline_session_t> ();
    if (secure)
        node.set_tls_server (fw::test::tls_certificate_file (), fw::test::tls_private_key_file (),
                             false);

    struct observation_t
    {
        std::mutex mutex;
        std::condition_variable cv;
        std::vector<std::string> events;
        std::string payload;
        bool disconnected = false;
        std::optional<sc::close_reason_t> reason;
    };
    auto obs = std::make_shared<observation_t> ();
    sc::connector_t client;
    sc::subscription_t packet_sub;
    sc::subscription_t disconnect_sub;

    auto running = std::async (std::launch::async, [&] { return app->run (0, nullptr); });
    try {
        wait_until_ready (*app);
        sc::connector_options_t options;
        options.endpoint = stream_endpoint (*app, "stop-read");
        options.dispatch_mode = sc::dispatch_mode_t::immediate;
        options.heartbeat.enabled = false;
        options.reconnect.enabled = false;
        options.connect_timeout = setup_limit;
        options.skip_server_certificate_validation = secure;
        client = sc::connector_factory_t::create (options);
        packet_sub = client.on<std::string> (std::string (last_packet_name),
                                             [obs] (const sc::message_t<std::string> &message) {
                                                 std::lock_guard lock (obs->mutex);
                                                 obs->events.emplace_back ("message");
                                                 obs->payload = message.payload;
                                             });
        disconnect_sub = client.on_disconnected ([obs] (std::optional<sc::close_reason_t> reason) {
            {
                std::lock_guard lock (obs->mutex);
                obs->events.emplace_back ("disconnected");
                obs->disconnected = true;
                obs->reason = reason;
            }
            obs->cv.notify_all ();
        });
        if (!client.connect ())
            throw std::runtime_error ("connector failed to connect to " + options.endpoint);
        if (accepted.wait_for (setup_limit) != std::future_status::ready)
            throw std::runtime_error ("the session did not connect");
        auto stream = accepted.get ();
        (void) write_admitted (stream, std::string (last_message), last_packet_name);
    }
    catch (const std::exception &error) {
        std::cerr << "STREAM stop read fixture failed (" << bind_endpoint << "): " << error.what ()
                  << '\n';
        (void) client.close ();
        app->stop ();
        running.wait ();
        return 1;
    }

    const auto started = steady_clock::now ();
    auto shutdown = app->shutdown (stop_deadline);
    auto stopping = std::async (std::launch::async, [&] {
        const int exit_code = running.get ();
        app.reset ();
        return exit_code;
    });
    if (stopping.wait_until (started + stop_limit) != std::future_status::ready) {
        std::cerr << "The stop did not end in time (" << bind_endpoint << ")\n";
        (void) client.close ();
        stopping.wait ();
        return 2;
    }
    if (const int exit_code = stopping.get ()) {
        std::cerr << "The application ended with exit code " << exit_code << " (" << bind_endpoint
                  << ")\n";
        return 5;
    }
    if (!shutdown.await_ready () || !shutdown.result ()) {
        std::cerr << "The stop ended without a shutdown result (" << bind_endpoint << ")\n";
        return 3;
    }
    const auto terminal = shutdown.result ().value ();
    if (terminal.outcome != fw::termination_outcome_t::stopped
        || terminal.reason != fw::termination_reason_t::none) {
        std::cerr << "Unexpected shutdown terminal (" << bind_endpoint
                  << "): outcome=" << static_cast<int> (terminal.outcome)
                  << " reason=" << static_cast<int> (terminal.reason) << '\n';
        return 6;
    }

    std::unique_lock lock (obs->mutex);
    const bool closed = obs->cv.wait_for (lock, setup_limit, [&] { return obs->disconnected; });
    const auto events = obs->events;
    const auto payload = obs->payload;
    const auto callback_reason = obs->reason;
    lock.unlock ();
    const auto retained_reason = client.close_reason ();
    (void) client.close ();

    if (!closed || events != std::vector<std::string>{"message", "disconnected"}
        || payload != last_message || callback_reason != sc::close_reason_t::server_drain
        || retained_reason != sc::close_reason_t::server_drain) {
        std::cerr << "Client did not observe last message then ServerDrain (" << bind_endpoint
                  << "): closed=" << closed << " events=" << events.size ()
                  << " payload_match=" << (payload == last_message) << " callback_reason="
                  << (callback_reason ? static_cast<int> (*callback_reason) : -1)
                  << " retained_reason="
                  << (retained_reason ? static_cast<int> (*retained_reason) : -1) << '\n';
        return 7;
    }
    return 0;
}

// §10: measures normal Shutdown duration with `client_count` idle connections that neither read
// nor close.
std::optional<steady_clock::duration> measure_idle_shutdown (std::size_t client_count)
{
    constexpr auto stop_deadline = 30s;
    auto tracker = std::make_shared<idle_tracker_t> ();
    auto app = std::make_unique<fw::app_t> (fw::app_t::create ());
    app->advanced ().services ().add_factory<idle_session_t> (
      [tracker] (fw::service_provider_t &) { return std::make_unique<idle_session_t> (tracker); },
      fw::service_lifetime_t::scoped);
    app->add_zlink_framework ()
      .add_stream_node ("stop-idle")
      .bind ("tcp://127.0.0.1:0")
      .set_heartbeat (60s, 120s)
      .register_session<idle_session_t> ();

    asio::io_context io;
    std::vector<tcp::socket> clients;
    clients.reserve (client_count);
    auto running = std::async (std::launch::async, [&] { return app->run (0, nullptr); });
    try {
        wait_until_ready (*app);
        const auto port = fw::tests::endpoint_port (stream_endpoint (*app, "stop-idle"));
        const tcp::endpoint target{asio::ip::address_v4::loopback (), port};
        for (std::size_t i = 0; i < client_count; ++i) {
            clients.emplace_back (io);
            clients.back ().connect (target);
        }
        if (client_count > 0 && !tracker->wait_connected (client_count))
            throw std::runtime_error ("not all idle clients connected");
    }
    catch (const std::exception &error) {
        std::cerr << "STREAM idle shutdown fixture failed (clients=" << client_count
                  << "): " << error.what () << '\n';
        for (auto &client : clients) {
            boost::system::error_code ignored;
            client.close (ignored);
        }
        app->stop ();
        running.wait ();
        return std::nullopt;
    }

    const auto started = steady_clock::now ();
    const auto terminal = app->shutdown (stop_deadline).result_for (stop_limit);
    const auto elapsed = steady_clock::now () - started;
    if (!terminal) {
        std::cerr << "Idle shutdown did not end in time (clients=" << client_count << ")\n";
        for (auto &client : clients) {
            boost::system::error_code ignored;
            client.shutdown (tcp::socket::shutdown_both, ignored);
            client.close (ignored);
        }
        running.wait ();
        app.reset ();
        return std::nullopt;
    }
    for (auto &client : clients) {
        boost::system::error_code ignored;
        client.close (ignored);
    }
    if (running.wait_for (stop_limit) != std::future_status::ready) {
        std::cerr << "Idle shutdown app::run did not exit in time (clients=" << client_count
                  << ")\n";
        running.wait ();
        app.reset ();
        return std::nullopt;
    }
    const int exit_code = running.get ();
    app.reset ();
    if (exit_code != 0) {
        std::cerr << "Idle shutdown exited with code " << exit_code << " (clients=" << client_count
                  << ")\n";
        return std::nullopt;
    }
    if (!*terminal) {
        std::cerr << "Idle shutdown ended with failure (clients=" << client_count << ")\n";
        return std::nullopt;
    }
    const auto result = terminal->value ();
    if (result.outcome != fw::termination_outcome_t::stopped
        || result.reason != fw::termination_reason_t::none) {
        std::cerr << "Idle shutdown returned unexpected terminal (clients=" << client_count
                  << "): outcome=" << static_cast<int> (result.outcome)
                  << " reason=" << static_cast<int> (result.reason) << '\n';
        return std::nullopt;
    }
    return elapsed;
}

int idle_clients_shutdown_bounded ()
{
    const auto empty_elapsed = measure_idle_shutdown (0);
    if (!empty_elapsed)
        return 1;
    const auto busy_elapsed = measure_idle_shutdown (idle_client_count);
    if (!busy_elapsed)
        return 2;
    const auto diff = *busy_elapsed > *empty_elapsed ? *busy_elapsed - *empty_elapsed
                                                     : *empty_elapsed - *busy_elapsed;
    const auto to_ms = [] (steady_clock::duration d) {
        return std::chrono::duration_cast<std::chrono::milliseconds> (d).count ();
    };
    std::cout << "idle shutdown: clients_0=" << to_ms (*empty_elapsed) << "ms clients_"
              << idle_client_count << "=" << to_ms (*busy_elapsed) << "ms diff=" << to_ms (diff)
              << "ms\n";
    if (diff > idle_stop_diff_limit) {
        std::cerr << "Shutdown duration difference exceeded 2s: diff=" << to_ms (diff) << " ms\n";
        return 3;
    }
    return 0;
}

} // namespace

int main (int argc, char **argv)
{
    fw::completion_owner_t completion_owner;
    const std::string_view mode = argc == 2 ? argv[1] : "";
    if (mode == "--queued")
        return stop_ends_in_time (output_t::queued);
    if (mode == "--read")
        return read_receives_last_message_and_server_drain ("tcp://127.0.0.1:0", false);
    if (mode == "--read-tls")
        return read_receives_last_message_and_server_drain ("tls://127.0.0.1:0", true);
    if (mode == "--read-ws")
        return read_receives_last_message_and_server_drain ("ws://127.0.0.1:0", false);
    if (mode == "--read-wss")
        return read_receives_last_message_and_server_drain ("wss://127.0.0.1:0", true);
    if (mode == "--idle-clients")
        return idle_clients_shutdown_bounded ();
    return stop_ends_in_time (output_t::full);
}
