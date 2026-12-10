/* SPDX-License-Identifier: Elastic-2.0 */
// #1644: the Core-path receive loop pulls a batch of packets per readiness, but every pulled
// packet must hold one Application Job Queue permit that was taken before recv_packet. With a
// small queue and a blocked handler the loop must stop pulling when the permits are used up
// (the rest stays in Core), and every permit must come back when the backlog drains.
#include <zlink/framework.hpp>
#include <zlink/stream_connector.hpp>
#include "../support/host_readiness.hpp"

#include <atomic>
#include <chrono>
#include <cstdint>
#include <future>
#include <iostream>
#include <memory>
#include <stdexcept>
#include <string>
#include <string_view>
#include <thread>

namespace fw = zlink::framework;
using namespace std::chrono_literals;

namespace
{
std::atomic<int> entered{0};
std::promise<void> gate_source;
std::shared_future<void> gate = gate_source.get_future ().share ();
std::atomic_flag gate_open;

void open_gate ()
{
    if (!gate_open.test_and_set ())
        gate_source.set_value ();
}

template <typename Predicate>
void require_within (std::chrono::seconds limit, const char *what, Predicate predicate)
{
    const auto deadline = std::chrono::steady_clock::now () + limit;
    while (!predicate ()) {
        if (std::chrono::steady_clock::now () > deadline)
            throw std::runtime_error (std::string ("deadline: ") + what);
        std::this_thread::sleep_for (5ms);
    }
}

class session_t final : public fw::packet_stream_session_t
{
  public:
    fw::task_t<void> on_connected (fw::stream_t &) override { co_return; }
    fw::task_t<void> on_disconnected (fw::stream_t &) override { co_return; }
    fw::task_t<void> on_error (fw::stream_t &, const fw::stream_error_t &) override { co_return; }
    fw::task_t<void> on_packet (fw::stream_t &,
                                const fw::session_message_context_t &,
                                const fw::message_t &) override
    {
        ++entered;
        gate.wait (); // the first packet blocks its worker; later packets queue behind it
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

int main (int argc, char **argv)
{
#if !defined(__linux__)
    (void) argc;
    (void) argv;
    return 0;
#else
    try {
        const bool check_idle_return = argc == 2 && std::string_view (argv[1]) == "idle";
        const std::uint32_t queue_capacity = check_idle_return ? 1 : 4;
        const int packet_count = check_idle_return ? 2 : 40;
        auto app = fw::app_t::create ();
        auto &options = app.add_zlink_framework ();
        options.configure_inbound_dispatch ().set_max_queued_application_jobs (queue_capacity);
        options.add_stream_node ("clients")
          .bind ("tcp://127.0.0.1:0")
          .register_session<session_t> ();
        auto service = std::make_unique<observer_t> ();
        auto *observer = service.get ();
        auto started = observer->started.get_future ();
        app.add_hosted_service (std::move (service));
        std::thread host ([&] {
            char name[] = "stream-batch-permits";
            char *args[] = {name, nullptr};
            app.run (1, args);
        });
        struct stop_t
        {
            fw::app_t &app;
            std::thread &host;
            ~stop_t ()
            {
                open_gate (); // never leave a worker blocked on an early exit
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
        const auto queue = [&] {
            return observer->runtime->status ().capacity.application_job_queue;
        };

        zlink::stream_connector::connector_options_t connector_options;
        connector_options.endpoint = endpoint;
        connector_options.connect_timeout = 5s;
        connector_options.reconnect.enabled = false;
        auto connector = zlink::stream_connector::connector_factory_t::create (connector_options);
        if (!connector.connect ())
            throw std::runtime_error ("connect failed");
        observer->runtime->reset_capacity_metrics ();
        for (int index = 0; index < packet_count; ++index) {
            connector
              .send (zlink::stream_connector::packet_t{
                .name = "batch.permit",
                .codec = zlink::stream_connector::codec_t::raw,
                .payload = zlink::message_t::from ("payload").to_bytes ()})
              .submit ();
            if (check_idle_return && index == 0)
                require_within (10s, "first handler entered", [&] { return entered.load () == 1; });
        }

        if (check_idle_return) {
            // The last packet uses the sole permit while the first handler is blocked.
            require_within (10s, "last packet queued",
                            [&] { return queue ().queued_application_jobs == 1; });
        } else {
            // The queue fills to capacity while there are still packets to pull.
            require_within (10s, "permits saturated", [&] {
                const auto status = queue ();
                return status.peak_permits_in_use == queue_capacity
                       && status.capacity_wait_count > 0;
            });
        }
        std::this_thread::sleep_for (200ms);
        const auto saturated = queue ();
        if (saturated.permits_in_use > queue_capacity || entered.load () != 1) {
            std::cerr << "FAIL: pulled beyond permits permits_in_use=" << saturated.permits_in_use
                      << " entered=" << entered.load () << "\n";
            return 1;
        }

        open_gate ();
        require_within (20s, "all packets handled",
                        [&] { return entered.load () == packet_count; });
        require_within (10s, "permits returned", [&] {
            const auto status = queue ();
            return status.permits_in_use == 0 && status.reserved_supply_permits == 0;
        });
        const auto drained = queue ();
        std::cout << "packets=" << entered.load ()
                  << " peak_permits=" << drained.peak_permits_in_use
                  << " waits=" << drained.capacity_wait_count
                  << " permits_in_use=" << drained.permits_in_use
                  << " reserved_supply=" << drained.reserved_supply_permits << std::endl;
        (void) connector.close ();
        std::cout << "PASS\n";
        return 0;
    }
    catch (const std::exception &error) {
        std::cerr << "FAIL: " << error.what () << "\n";
        return 2;
    }
#endif
}
