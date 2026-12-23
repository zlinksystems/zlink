/* SPDX-License-Identifier: Elastic-2.0 */
// A STREAM node without a RouteMesh node takes the Core path (01-stream-session §2): one Core
// STREAM socket pulls packets for every connection, so the server thread count stays independent
// of the connection count.
#include <zlink/framework.hpp>
#include "../support/host_readiness.hpp"

#include <boost/asio/connect.hpp>
#include <boost/asio/io_context.hpp>
#include <boost/asio/ip/tcp.hpp>

#include <atomic>
#include <chrono>
#include <filesystem>
#include <fstream>
#include <map>
#include <future>
#include <iostream>
#include <memory>
#include <stdexcept>
#include <string>
#include <thread>
#include <vector>

namespace fw = zlink::framework;
using namespace std::chrono_literals;

namespace
{
constexpr int connection_count = 100;
// Threads one more connection may add: none. The fixed server pool (Core IO, infra, offload)
// scales with the host cores, so the limit applies to the growth, not to the total.
constexpr int growth_limit = connection_count / 5;
std::atomic<int> connected_sessions{0};

void print_thread_names ()
{
    std::map<std::string, int> names;
    for (const auto &entry : std::filesystem::directory_iterator ("/proc/self/task")) {
        std::ifstream comm (entry.path () / "comm");
        std::string name;
        std::getline (comm, name);
        ++names[name];
    }
    for (const auto &[name, count] : names)
        std::cout << "  thread " << name << " x" << count << std::endl;
}

int process_thread_count ()
{
    std::ifstream status ("/proc/self/status");
    std::string line;
    while (std::getline (status, line))
        if (line.rfind ("Threads:", 0) == 0)
            return std::stoi (line.substr (8));
    throw std::runtime_error ("Threads line not found in /proc/self/status");
}

class session_t final : public fw::packet_stream_session_t
{
  public:
    fw::task_t<void> on_connected (fw::stream_t &) override
    {
        ++connected_sessions;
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
};

class observer_t final : public fw::hosted_service_t
{
  public:
    std::promise<void> started;
    fw::service_provider_t *services = nullptr;
    fw::framework_runtime_t *runtime = nullptr;
    fw::task_t<void> start (fw::service_provider_t &provider) override
    {
        services = &provider;
        runtime = &provider.get_required<fw::framework_runtime_t> ();
        started.set_value ();
        co_return;
    }
    void stop () noexcept override {}
};
} // namespace

int main (int, char **)
{
#if !defined(__linux__)
    return 0;
#else
    try {
        auto app = fw::app_t::create ();
        auto &options = app.add_zlink_framework ();
        options.add_stream_node ("clients")
          .bind ("tcp://127.0.0.1:0")
          .register_session<session_t> ();
        auto service = std::make_unique<observer_t> ();
        auto *observer = service.get ();
        auto started = observer->started.get_future ();
        app.add_hosted_service (std::move (service));
        std::thread host ([&] {
            char name[] = "stream-core-thread-count";
            char *args[] = {name, nullptr};
            app.run (1, args);
        });
        struct stop_t
        {
            fw::app_t &app;
            std::thread &host;
            ~stop_t ()
            {
                app.stop ();
                if (host.joinable ())
                    host.join ();
            }
        } stop{app, host};
        if (started.wait_for (10s) != std::future_status::ready)
            throw std::runtime_error ("host startup deadline");
        fw::test::wait_for_serving (*observer->services);
        const auto endpoint =
          observer->runtime->listener_status (fw::listener_kind_t::stream, "clients").endpoint;
        const auto port =
          static_cast<unsigned short> (std::stoul (endpoint.substr (endpoint.rfind (':') + 1)));

        const int idle_threads = process_thread_count ();
        boost::asio::io_context io;
        std::vector<std::unique_ptr<boost::asio::ip::tcp::socket>> clients;
        for (int i = 0; i < connection_count; ++i) {
            auto socket = std::make_unique<boost::asio::ip::tcp::socket> (io);
            socket->connect ({boost::asio::ip::make_address ("127.0.0.1"), port});
            clients.push_back (std::move (socket));
        }
        const auto deadline = std::chrono::steady_clock::now () + 20s;
        while (connected_sessions.load () < connection_count) {
            if (std::chrono::steady_clock::now () > deadline)
                throw std::runtime_error ("sessions connected: "
                                          + std::to_string (connected_sessions.load ()));
            std::this_thread::sleep_for (10ms);
        }
        std::this_thread::sleep_for (500ms);
        const int threads = process_thread_count ();
        std::cout << "connections=" << connection_count << " process_threads=" << threads
                  << " idle_threads=" << idle_threads << " growth_limit=" << growth_limit
                  << std::endl;
        print_thread_names ();
        if (threads - idle_threads >= growth_limit) {
            std::cerr << "FAIL: thread count grows with connections\n";
            return 1;
        }
        std::cout << "PASS\n";
        return 0;
    }
    catch (const std::exception &error) {
        std::cerr << "FAIL: " << error.what () << "\n";
        return 2;
    }
#endif
}
