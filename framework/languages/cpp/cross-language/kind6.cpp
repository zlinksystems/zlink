#include <zlink/framework.hpp>
#include <zlink/json.hpp>
#include <zlink/stream_connector.hpp>

#include <chrono>
#include <cstdint>
#include <future>
#include <iostream>
#include <memory>
#include <mutex>
#include <optional>
#include <sstream>
#include <stdexcept>
#include <string>
#include <string_view>
#include <syncstream>
#include <thread>
#include <tuple>

namespace fw = zlink::framework;
namespace sc = zlink::stream_connector;

struct probe_payload_t
{
    static constexpr const char *packet_name = "Kind6Probe";
    std::string value;
};

template <> struct zlink::json::dto_traits<probe_payload_t>
{
    static constexpr auto fields =
      std::tuple{zlink::json::field ("value", &probe_payload_t::value)};
};

namespace
{
void line (std::string_view event, std::string_view payload = {})
{
    std::osyncstream (std::cout) << event << '\t' << payload << '\n' << std::flush;
}

class probe_session_t final : public fw::packet_stream_session_t
{
  public:
    explicit probe_session_t (std::promise<fw::stream_t> &session) : _session (session) {}

    fw::task_t<void> on_connected (fw::stream_t &) override { co_return; }
    fw::task_t<void> on_disconnected (fw::stream_t &) override { co_return; }
    fw::task_t<void> on_error (fw::stream_t &, const fw::stream_error_t &) override
    {
        line ("ERROR", "STREAM session error");
        co_return;
    }
    fw::task_t<void> on_packet (fw::stream_t &stream,
                                const fw::session_message_context_t &context,
                                const fw::message_t &payload) override
    {
        std::call_once (_connected, [&] { _session.set_value (stream); });
        if (context.packet_name == "Kind6ClientProbe") {
            line ("CLIENT_PUSH", payload.decode<probe_payload_t> ().value);
            co_return;
        }
        co_await stream.reply_packet (fw::message_t::from (payload.decode<probe_payload_t> ()))
          .async ();
    }

  private:
    std::promise<fw::stream_t> &_session;
    std::once_flag _connected;
};

int server (char **argv)
{
    auto app = fw::app_t::create ();
    auto session = std::make_unique<std::promise<fw::stream_t>> ();
    auto connected = session->get_future ();
    auto &options = app.add_zlink_framework ();
    options.services ().add_singleton (std::move (session));
    options.add_stream_node ("kind6.probe").bind (argv[2]).register_session<probe_session_t> ();

    std::exception_ptr failure;
    std::jthread commands ([&] (std::stop_token stop) {
        try {
            while (!app.is_ready ()) {
                if (stop.stop_requested ())
                    return;
                std::this_thread::sleep_for (std::chrono::milliseconds (10));
            }
            line ("READY");
            std::optional<fw::stream_t> stream;
            for (std::string input; std::getline (std::cin, input);) {
                std::istringstream fields (input);
                std::string command;
                fields >> command;
                if (command == "CLOSE")
                    break;
                std::string channel, value;
                std::size_t padding;
                if (!(fields >> channel >> value >> padding))
                    throw std::runtime_error ("invalid server command");
                if (!stream)
                    stream = connected.get ();
                auto send = stream->write_packet (
                  fw::message_t::from (probe_payload_t{value + std::string (padding, 'x')}));
                if (channel != "-")
                    send.unreliable (static_cast<std::uint8_t> (std::stoi (channel)));
                send.async ().result ().value ();
                line ("ACCEPT", value);
            }
        }
        catch (...) {
            failure = std::current_exception ();
        }
        app.request_stop ();
    });
    const int status = app.run (1, argv);
    commands.request_stop ();
    commands.join ();
    if (failure)
        std::rethrow_exception (failure);
    return status;
}

int client (const char *endpoint)
{
    sc::connector_options_t options;
    options.endpoint = endpoint;
    options.heartbeat.enabled = false;
    options.reconnect.enabled = false;
    options.dispatch_mode = sc::dispatch_mode_t::immediate;
    auto connector = sc::connector_factory_t::create (options);
    auto push =
      connector.on<probe_payload_t> (probe_payload_t::packet_name, [] (const auto &message) {
          line ("PUSH", message.payload.value);
      });
    auto error = connector.on_error ([] (const auto &problem) { line ("ERROR", problem.message); });
    auto close = connector.on_disconnected ([] (const auto &reason) {
        line ("CLOSED", reason == sc::close_reason_t::client_close ? "client_close" : "unexpected");
    });
    if (!connector.connect ())
        throw std::runtime_error ("STREAM connect failed");
    line ("READY");
    for (std::string input; std::getline (std::cin, input);) {
        std::istringstream fields (input);
        std::string command, value;
        fields >> command >> value;
        if (command == "CLOSE")
            break;
        if (command == "SEND_UNRELIABLE") {
            auto send = connector.send (probe_payload_t{value});
            send.packet_name ("Kind6ClientProbe");
            send.unreliable (255);
            send.submit ();
            continue;
        }
        auto reply = connector.request (probe_payload_t{value})
                       .packet_name ("Kind6Control")
                       .submit<probe_payload_t> ();
        if (!reply)
            throw std::runtime_error ("STREAM request failed");
        line ("ECHO", reply.value ().value);
    }
    if (!connector.close ())
        throw std::runtime_error ("STREAM close failed");
    return 0;
}
}

int main (int argc, char **argv)
try {
    if (argc != 3)
        throw std::invalid_argument ("expected role and endpoint");
    return std::string_view (argv[1]) == "server" ? server (argv) : client (argv[2]);
}
catch (const std::exception &error) {
    std::cerr << error.what () << '\n';
    return 1;
}
