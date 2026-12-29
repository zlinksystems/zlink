/* SPDX-License-Identifier: Elastic-2.0 */
#include <zlink/framework.hpp>
#include <zlink/stream_connector.hpp>
#include "../../framework/src/runtime/host/app_test_access.hpp"

#include <algorithm>
#include <atomic>
#include <chrono>
#include <future>
#include <iostream>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <thread>
#include <utility>
#include <vector>

namespace
{

struct ws_shutdown_probe_t
{
    zlink::framework::task_completion_source_t<void> release;
    std::promise<zlink::framework::stream_t> entered;
    std::vector<std::string> callbacks;
    std::optional<zlink::framework::framework_error_kind_t> await_error;
    std::promise<void> cancelling;
    std::shared_future<void> resume;
    std::atomic_bool returned{false};
    std::atomic_bool retired_early{false};
    std::atomic_bool destroyed{false};
};

struct shutdown_log_t
{
    std::string state;
    std::chrono::system_clock::time_point created;
    std::chrono::system_clock::time_point arrived;
};

struct shutdown_log_probe_t
{
    std::vector<shutdown_log_t> records;
    std::promise<std::vector<shutdown_log_t>> delivered;
};

class ws_shutdown_session_t final : public zlink::framework::packet_stream_session_t
{
  public:
    explicit ws_shutdown_session_t (std::shared_ptr<ws_shutdown_probe_t> probe) :
        _probe (std::move (probe))
    {
    }

    ~ws_shutdown_session_t () override
    {
        _probe->retired_early = !_probe->returned.load ();
        _probe->destroyed = true;
    }

    zlink::framework::task_t<void> on_connected (zlink::framework::stream_t &stream) override
    {
        const auto probe = _probe;
        probe->entered.set_value (stream);
        try {
            co_await probe->release.task ();
            probe->callbacks.emplace_back ("connected");
        }
        catch (const zlink::framework::framework_exception_t &error) {
            if (probe->resume.valid ()) {
                probe->cancelling.set_value ();
                probe->resume.wait ();
            }
            probe->await_error = error.kind ();
        }
        probe->returned = true;
    }

    zlink::framework::task_t<void> on_disconnected (zlink::framework::stream_t &) override
    {
        _probe->callbacks.emplace_back ("disconnected");
        co_return;
    }

    zlink::framework::task_t<void> on_error (zlink::framework::stream_t &,
                                             const zlink::framework::stream_error_t &) override
    {
        _probe->callbacks.emplace_back ("error");
        co_return;
    }

    zlink::framework::task_t<void> on_packet (zlink::framework::stream_t &,
                                              const zlink::framework::session_message_context_t &,
                                              const zlink::framework::message_t &) override
    {
        _probe->callbacks.emplace_back ("packet");
        co_return;
    }

  private:
    std::shared_ptr<ws_shutdown_probe_t> _probe;
};

int ws_session_shutdown (bool force, bool check_order = false)
{
    using namespace zlink::framework;
    using namespace std::chrono_literals;
    // Only the forced case runs to its deadline.
    const std::chrono::milliseconds deadline = force ? 300ms : 2000ms;
    auto probe = std::make_shared<ws_shutdown_probe_t> ();
    std::promise<void> resume;
    if (check_order)
        probe->resume = resume.get_future ().share ();
    auto entered = probe->entered.get_future ();
    auto app = std::make_unique<app_t> (app_t::create ());
    app->advanced ().services ().add_factory<ws_shutdown_session_t> (
      [probe] (service_provider_t &) { return std::make_unique<ws_shutdown_session_t> (probe); },
      service_lifetime_t::scoped);
    {
        auto &options = app->add_zlink_framework ();
        options.configure_dispatch ().message_flow (message_flow_log_mode_t::normal);
        options.add_stream_node ("ws-shutdown")
          .bind ("ws://127.0.0.1:0")
          .register_session<ws_shutdown_session_t> ();
    }
    auto probe_received = std::make_shared<std::promise<void>> ();
    auto received = probe_received->get_future ();
    std::promise<void> resume_delivery;
    auto delivery_gate = resume_delivery.get_future ().share ();
    auto shutdown_log = std::make_shared<shutdown_log_probe_t> ();
    auto shutdown_log_delivered = shutdown_log->delivered.get_future ();
    app->logging ()
      .use_file (force ? "ws-shutdown-force.flow" : "ws-shutdown-drain.flow")
      .set_min_level (log_level_t::debug)
      .use_callback_sink (
        [probe_received, shutdown_log, delivery_gate, force] (const log_record_t &record) {
            const auto has = [&record] (std::string_view key, std::string_view value) {
                return std::any_of (record.fields.begin (), record.fields.end (),
                                    [key, value] (const auto &field) {
                                        return field.key == key && field.value == value;
                                    });
            };
            if (has ("event_id", "zlink.message_flow") && has ("phase", "received")
                && has ("packet", "Probe")) {
                probe_received->set_value ();
                if (force)
                    delivery_gate.wait ();
            }
            if (!force || record.message != "zlink.runtime.host.termination_changed")
                return;
            for (const auto &field : record.fields) {
                if (field.key != "state")
                    continue;
                shutdown_log->records.push_back (
                  {field.value, record.timestamp, std::chrono::system_clock::now ()});
                if (field.value == "force_stopping") {
                    std::this_thread::sleep_for (900ms);
                    shutdown_log->delivered.set_value (shutdown_log->records);
                }
            }
        });

    auto running = std::async (std::launch::async, [&] { return app->run (0, nullptr); });
    const auto ready_deadline = std::chrono::steady_clock::now () + 5s;
    while (!app->is_ready () && std::chrono::steady_clock::now () < ready_deadline)
        std::this_thread::yield ();
    auto fail_setup = [&] {
        resume_delivery.set_value ();
        probe->release.complete (result_t<void>::success ());
        app->stop ();
        std::cerr << "WS shutdown fixture failed to connect or send\n";
        return 1;
    };
    if (!app->is_ready ())
        return fail_setup ();
    zlink::stream_connector::connector_options_t options;
    {
        auto services = app->advanced ().services ().build_provider ();
        options.endpoint = services.get_required<framework_runtime_t> ()
                             .listener_status (listener_kind_t::stream, "ws-shutdown")
                             .endpoint;
    }
    options.dispatch_mode = zlink::stream_connector::dispatch_mode_t::immediate;
    options.heartbeat.enabled = false;
    options.reconnect.enabled = false;
    options.connect_timeout = 2s;
    auto client = zlink::stream_connector::connector_factory_t::create (options);
    auto transport_disconnected = std::make_shared<std::promise<void>> ();
    auto transport_closed = transport_disconnected->get_future ();
    auto subscription = client.on_disconnected (
      [transport_disconnected] (auto) { transport_disconnected->set_value (); });
    if (!client.connect () || entered.wait_for (5s) != std::future_status::ready)
        return fail_setup ();
    auto stream = entered.get ();
    client.send (zlink::stream_connector::packet_t{.name = "Probe", .payload = {'{', '}'}})
      .submit ();
    if (received.wait_for (5s) != std::future_status::ready
        || (force && !detail::app_test_access_t::telemetry_registered (*app)))
        return fail_setup ();

    std::promise<void> retired;
#if defined(ZLINK_FRAMEWORK_TEST_CREATION_PROBE)
    if (check_order)
        detail::app_test_access_t::stream_retirement.store (&retired);
#endif
    auto shutdown = app->shutdown (deadline);
    bool order_ok = true;
    if (check_order) {
        order_ok = probe->cancelling.get_future ().wait_for (5s) == std::future_status::ready;
        (void) client.close ();
        order_ok = order_ok && retired.get_future ().wait_for (5s) == std::future_status::ready
                   && !probe->destroyed && !shutdown.await_ready ();
        resume.set_value ();
    }
    if (!force)
        probe->release.complete (result_t<void>::success ());
    auto result = shutdown.result_for (deadline + 5s);
    const bool lease_released = force && !detail::app_test_access_t::telemetry_registered (*app);
    const auto retirement_observed = std::chrono::system_clock::now ();
    const bool sink_waiting = shutdown_log_delivered.wait_for (0ms) == std::future_status::timeout;
    resume_delivery.set_value ();
#if defined(ZLINK_FRAMEWORK_TEST_CREATION_PROBE)
    detail::app_test_access_t::stream_retirement.store (nullptr);
#endif
    if (!result) {
        std::cerr << "WS shutdown still pending after watchdog (deadline=" << deadline.count ()
                  << " ms)\n";
        probe->release.complete (result_t<void>::success ());
        return 2;
    }
    if (force && (!lease_released || !sink_waiting)) {
        std::cerr << "WS shutdown terminal did not precede sink delivery with the lease retired\n";
        return 4;
    }
    const auto expected_outcome =
      force ? termination_outcome_t::force_stopped : termination_outcome_t::stopped;
    const auto expected_reason =
      force ? termination_reason_t::deadline_exceeded : termination_reason_t::none;
    const auto exit = running.get ();
    app.reset ();
    const bool source_completed = !force || probe->release.complete (result_t<void>::success ());
    const auto connected =
      std::count (probe->callbacks.begin (), probe->callbacks.end (), "connected");
    const auto disconnected =
      std::count (probe->callbacks.begin (), probe->callbacks.end (), "disconnected");
    const bool callbacks_ok =
      force
        ? probe->callbacks.empty () && probe->await_error == framework_error_kind_t::shutting_down
        : !probe->await_error && connected == 1 && disconnected == 1
            && probe->callbacks.front () == "connected"
            && probe->callbacks.back () == "disconnected";
    const auto late_send =
      force ? stream.write_packet (message_t::from (std::string ("late"))).async ().result_for (2s)
            : std::nullopt;
    const bool send_ok = !force
                         || (late_send && !*late_send
                             && late_send->error_kind () == framework_error_kind_t::shutting_down);
    const bool transport_ok =
      check_order || transport_closed.wait_for (2s) == std::future_status::ready;
    if (!*result || result->value ().outcome != expected_outcome
        || result->value ().reason != expected_reason || exit != 0 || !callbacks_ok || !send_ok
        || !transport_ok || !probe->destroyed || probe->retired_early || !order_ok
        || !source_completed) {
        std::cerr << "WS shutdown contract failed: force=" << force << " result=" << bool (*result)
                  << " exit=" << exit << " callbacks=" << probe->callbacks.size ()
                  << " await_cancelled=" << probe->await_error.has_value ()
                  << " late_send=" << send_ok << " transport_closed=" << transport_ok
                  << " order=" << order_ok << " returned_before_close=" << !probe->retired_early
                  << " session_destroyed=" << probe->destroyed
                  << " source_completed=" << source_completed << '\n';
        return 3;
    }
    if (force) {
        if (shutdown_log_delivered.wait_for (3s) != std::future_status::ready) {
            std::cerr << "WS shutdown sink did not receive force_stopping after lease retirement\n";
            return 5;
        }
        const auto records = shutdown_log_delivered.get ();
        if (records.size () != 2 || records[0].state != "draining"
            || records[1].state != "force_stopping"
            || !(records[0].created <= records[1].created
                 && records[1].created <= retirement_observed
                 && retirement_observed <= records[0].arrived
                 && records[0].arrived <= records[1].arrived)) {
            std::cerr << "WS shutdown expected draining and force_stopping records created "
                         "before lease retirement and delivered in order afterward\n";
            return 5;
        }
        for (const auto &record : records) {
            const auto created = std::chrono::duration_cast<std::chrono::microseconds> (
              record.created - retirement_observed);
            const auto arrived = std::chrono::duration_cast<std::chrono::microseconds> (
              record.arrived - retirement_observed);
            std::cout << record.state << " created_us=" << created.count ()
                      << " sink_us=" << arrived.count () << " relative to observed lease release\n";
        }
    }
    std::cout << (force ? "ForceStopped/DeadlineExceeded" : "Stopped/None")
              << " with callback and transport assertions satisfied\n";
    return 0;
}

} // namespace

int main (int argc, char **argv)
{
    zlink::framework::completion_owner_t completion_owner;
    if (argc == 2 && std::string_view (argv[1]) == "--ws-shutdown-force")
        return ws_session_shutdown (true);
#if defined(ZLINK_FRAMEWORK_TEST_CREATION_PROBE)
    if (argc == 2 && std::string_view (argv[1]) == "--ws-shutdown-order")
        return ws_session_shutdown (true, true);
#endif
    if (argc == 2 && std::string_view (argv[1]) == "--ws-shutdown-drain")
        return ws_session_shutdown (false);
    return 1;
}
