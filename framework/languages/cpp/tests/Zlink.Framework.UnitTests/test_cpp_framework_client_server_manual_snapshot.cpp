/* SPDX-License-Identifier: Elastic-2.0 */
#include "../support/channel_messaging_messages.hpp"
#include "../support/network_probe_fixture.hpp"
#include "runtime/dispatch/coroutine_executor.hpp"
#include "runtime/diagnostics/listener_status_registry.hpp"
#include "runtime/locations/location_repository.hpp"
#include "runtime/locations/in_memory_store_providers.hpp"
#include "runtime/protocol/service_wire_codec.hpp"
#include <zlink/framework.hpp>

#include <algorithm>
#include <atomic>
#include <cassert>
#include <chrono>
#include <cstdio>
#include <future>
#include <string>
#include <string_view>
#include <thread>
#include <vector>

using namespace std::chrono_literals;
using namespace zlink::framework::test;
namespace protocol = zlink::framework::runtime::protocol;

namespace
{

class running_manual_client_server_app_t
{
  public:
    explicit running_manual_client_server_app_t (zlink::framework::app_t &app) :
        _app (app), _thread ([this] { _exit_code = _app.run (0, nullptr); })
    {
        const auto deadline = std::chrono::steady_clock::now () + 5s;
        while (!_app.is_ready () && std::chrono::steady_clock::now () < deadline)
            std::this_thread::sleep_for (1ms);
        assert (_app.runtime_state () == zlink::framework::framework_runtime_state_t::serving);
    }

    ~running_manual_client_server_app_t ()
    {
        _app.request_stop ();
        join ();
    }

    void join ()
    {
        if (_thread.joinable ())
            _thread.join ();
        assert (_exit_code == 0);
    }

  private:
    zlink::framework::app_t &_app;
    int _exit_code = -1;
    std::thread _thread;
};

using framework_channel_messaging_fixture::reply_t;
using framework_channel_messaging_fixture::request_t;

constexpr char server_channel[] = "manual-snapshot-server";
constexpr char other_client_channel[] = "manual-snapshot-client";

struct manual_listener_request_handler_t
{
    using request_type = request_t;
    using reply_type = reply_t;

    reply_t handle (const request_t &request) { return {request.value + 1}; }
};

bool verify_manual_client_server_listener_with_client (const char *client_channel)
{
    using namespace zlink::framework;

    auto peer = app_t::create ();
    peer.add_zlink_framework ([client_channel] (zlink_framework_options_t &options) {
        options.handlers ().group ("peer").add_send<network_probe_handler_t> ();
        options.add_client_server_channel (client_channel)
          .server ()
          .listen ()
          .add_handler_group ("peer");
    });
    auto peer_services = peer.advanced ().services ().build_provider ();
    assert (!peer_services.get<zlink::framework::location_repository_t> ());
    running_manual_client_server_app_t running_peer (peer);
    const auto peer_endpoint = peer_services.get_required<framework_runtime_t> ()
                                 .listener_status (listener_kind_t::client_server, client_channel)
                                 .endpoint;

    auto mixed = app_t::create ();
    mixed.add_zlink_framework (
      [client_channel, peer_endpoint] (zlink_framework_options_t &options) {
          options.handlers ().group ("mixed").add<manual_listener_request_handler_t> ();
          options.add_client_server_channel (server_channel)
            .server ()
            .listen ()
            .add_handler_group ("mixed");
          options.add_client_server_channel (client_channel).client ().connect (peer_endpoint);
      });
    auto mixed_services = mixed.advanced ().services ().build_provider ();
    assert (!mixed_services.get<zlink::framework::location_repository_t> ());
    running_manual_client_server_app_t running_mixed (mixed);

    std::string local_endpoint;
    try {
        local_endpoint = mixed_services.get_required<framework_runtime_t> ()
                           .listener_status (listener_kind_t::client_server, server_channel)
                           .endpoint;
    }
    catch (const framework_exception_t &error) {
        if (error.kind () != framework_error_kind_t::not_configured)
            throw;
        std::fprintf (
          stderr,
          "Manual Server '%s' has no local listener (not_configured) after the app entered "
          "serving with manual Client '%s' and no Location Store. Check whether "
          "auto_connect_active caused the manual host to skip Server startup.\n",
          server_channel, client_channel);
        return false;
    }
    assert (!local_endpoint.empty () && local_endpoint != peer_endpoint);

    auto external = app_t::create ();
    external.add_zlink_framework ([local_endpoint] (zlink_framework_options_t &options) {
        options.add_client_server_channel (server_channel).client ().connect (local_endpoint);
    });
    auto external_services = external.advanced ().services ().build_provider ();
    assert (!external_services.get<zlink::framework::location_repository_t> ());
    running_manual_client_server_app_t running_external (external);
    const auto &external_runtime = external_services.get_required<client_server_runtime_t> ();
    const auto deadline = std::chrono::steady_clock::now () + 5s;
    while (!external_runtime.is_ready (server_channel)
           && std::chrono::steady_clock::now () < deadline)
        std::this_thread::sleep_for (1ms);
    assert (external_runtime.is_ready (server_channel));

    auto &channels = external_services.get_required<channel_client_t> ();
    auto reply = channels.request_to_channel (server_channel, request_t{41}).async<reply_t> ();
    const auto result = reply.result_for (5s);
    assert (result && result->value ().value == 42);

    const auto external_snapshot = external_runtime.snapshot (server_channel);
    assert (external_snapshot.targets.size () == 1);
    assert (external_snapshot.targets.front ().state == peer_state_t::ready);
    const auto external_rid = external_snapshot.targets.front ().node_rid;
    const bool same_channel = std::string_view (client_channel) == server_channel;
    const auto &mixed_runtime = mixed_services.get_required<client_server_runtime_t> ();
    auto mixed_snapshot = mixed_runtime.snapshot (server_channel);
    if (same_channel) {
        while (mixed_snapshot.ready_target_count < 2
               && std::chrono::steady_clock::now () < deadline) {
            std::this_thread::sleep_for (1ms);
            mixed_snapshot = mixed_runtime.snapshot (server_channel);
        }
        assert (mixed_snapshot.ready_target_count == 2);
        const auto peer_snapshot =
          peer_services.get_required<client_server_runtime_t> ().snapshot (client_channel);
        assert (peer_snapshot.targets.size () == 1);
        const auto peer_rid = peer_snapshot.targets.front ().node_rid;
        assert (external_rid != peer_rid);
        assert (std::count_if (mixed_snapshot.targets.begin (), mixed_snapshot.targets.end (),
                               [&] (const auto &target) { return target.node_rid == peer_rid; })
                == 1);
    }
    assert (mixed_snapshot.targets.size () == (same_channel ? 2u : 1u));
    assert (std::count_if (mixed_snapshot.targets.begin (), mixed_snapshot.targets.end (),
                           [&] (const auto &target) { return target.node_rid == external_rid; })
            == 1);
    return true;
}

struct drain_request_handler_t
{
    using request_type = request_t;
    using reply_type = reply_t;

    inline static std::promise<void> entered;
    inline static zlink::framework::task_completion_source_t<reply_t> release;

    zlink::framework::task_t<reply_t> handle (const request_t &)
    {
        entered.set_value ();
        co_return co_await release.task ();
    }
};

void verify_manual_client_server_drain (bool server_has_store)
{
    using namespace zlink::framework;

    auto server = app_t::create ();
    server.add_zlink_framework ([server_has_store] (zlink_framework_options_t &options) {
        if (server_has_store)
            options.add_location_store (std::make_shared<runtime::in_memory_location_store_t> ());
        options.handlers ().group ("drain").add<drain_request_handler_t> ();
        options.add_client_server_channel (server_channel)
          .server ()
          .listen ()
          .add_handler_group ("drain");
    });
    auto server_services = server.advanced ().services ().build_provider ();
    running_manual_client_server_app_t running_server (server);
    const auto &framework = server_services.get_required<framework_runtime_t> ();
    const auto endpoint =
      framework.listener_status (listener_kind_t::client_server, server_channel).endpoint;
    auto client = app_t::create ();
    client.add_zlink_framework ([endpoint] (zlink_framework_options_t &options) {
        options.add_client_server_channel (server_channel).client ().connect (endpoint);
    });
    auto client_services = client.advanced ().services ().build_provider ();
    running_manual_client_server_app_t running_client (client);
    const auto &client_runtime = client_services.get_required<client_server_runtime_t> ();
    const auto ready_deadline = std::chrono::steady_clock::now () + 5s;
    while (!client_runtime.is_ready (server_channel)
           && std::chrono::steady_clock::now () < ready_deadline)
        std::this_thread::sleep_for (1ms);
    const auto ready = client_runtime.snapshot (server_channel);
    assert (ready.is_ready && ready.targets.size () == 1);
    const auto server_rid = ready.targets.front ().node_rid;
    auto &channels = client_services.get_required<channel_client_t> ();
    auto entered = drain_request_handler_t::entered.get_future ();
    auto reply = channels.request_to_channel (server_channel, request_t{41}).async<reply_t> ();
    assert (entered.wait_for (5s) == std::future_status::ready);

    // Spec 03-client-server-channel.ko.md §4.2, §6 and 06-observability/01-runtime-monitoring.ko.md:
    // Manual client has no Store descriptor; server drain publishes ZLINK_ROUTER_OPT_WEIGHT = 0
    // through Core. Client observes target weight == 0 and !is_ready; new requests wait (do not
    // hit the draining server) while the in-flight request completes cleanly.
    auto shutdown = server.shutdown ();
    const auto drain_deadline = std::chrono::steady_clock::now () + 5s;
    bool observed_draining = false;
    do {
        const auto snapshot = client_runtime.snapshot (server_channel);
        observed_draining = snapshot.targets.size () == 1
                            && snapshot.targets.front ().node_rid == server_rid
                            && snapshot.targets.front ().weight == 0 && !snapshot.is_ready;
        if (!observed_draining)
            std::this_thread::sleep_for (1ms);
    } while (!observed_draining && std::chrono::steady_clock::now () < drain_deadline);
    assert (observed_draining);
    auto late_request =
      channels.request_to_channel (server_channel, request_t{99}).timeout (200ms).async<reply_t> ();
    const auto late_result = late_request.result_for (2s);
    assert (late_result && !*late_result
            && late_result->error_kind () == framework_error_kind_t::deadline_exceeded);
    assert (!shutdown.await_ready ());

    drain_request_handler_t::release.complete (result_t<reply_t>::success (reply_t{42}));
    const auto result = reply.result_for (5s);
    assert (result && result->value ().value == 42);
    const auto stopped = shutdown.result_for (5s);
    assert (stopped && stopped->value ().outcome == termination_outcome_t::stopped);
    running_server.join ();
    bool listener_removed = false;
    try {
        (void) framework.listener_status (listener_kind_t::client_server, server_channel);
    }
    catch (const framework_exception_t &error) {
        listener_removed = error.kind () == framework_error_kind_t::not_configured;
    }
    assert (listener_removed);
}

void verify_manual_client_server_listener_snapshot ()
{
    auto app = zlink::framework::app_t::create ();
    app.add_zlink_framework ([] (zlink::framework::zlink_framework_options_t &options) {
        options.handlers ().group ("manual-snapshot").add_send<network_probe_handler_t> ();
        options.add_client_server_channel ("manual-snapshot")
          .server ()
          .listen ()
          .add_handler_group ("manual-snapshot");
    });
    auto provider = app.advanced ().services ().build_provider ();
    const auto &runtime = provider.get_required<zlink::framework::client_server_runtime_t> ();
    assert (runtime.snapshot ("manual-snapshot").targets.empty ());

    char program[] = "manual-client-server-snapshot";
    char *arguments[] = {program, nullptr};
    std::atomic_int exit_code{-1};
    std::thread app_thread (
      [&] { exit_code.store (app.run (1, arguments), std::memory_order_release); });
    const auto deadline = std::chrono::steady_clock::now () + 5s;
    while (!app.is_ready () && std::chrono::steady_clock::now () < deadline)
        std::this_thread::sleep_for (1ms);
    assert (app.runtime_state () == zlink::framework::framework_runtime_state_t::serving);
    const auto snapshot = runtime.snapshot ("manual-snapshot");
    assert (snapshot.local_role == zlink::framework::client_server_role_t::server);
    assert (snapshot.targets.size () == 1);
    assert (snapshot.ready_target_count == 1);
    assert (snapshot.is_ready);
    assert (runtime.is_ready ("manual-snapshot"));

    app.request_stop ();
    app_thread.join ();
    assert (exit_code.load (std::memory_order_acquire) == 0);
}

void verify_manual_client_server_snapshot_during_stop ()
{
    for (int repetition = 0; repetition < 8; ++repetition) {
        auto app = zlink::framework::app_t::create ();
        app.add_zlink_framework ([] (zlink::framework::zlink_framework_options_t &options) {
            options.handlers ().group ("manual-snapshot-stop").add_send<network_probe_handler_t> ();
            options.add_client_server_channel ("manual-snapshot-stop")
              .server ()
              .listen ()
              .add_handler_group ("manual-snapshot-stop");
        });
        auto provider = app.advanced ().services ().build_provider ();
        const auto &runtime = provider.get_required<zlink::framework::client_server_runtime_t> ();
        char program[] = "manual-client-server-snapshot-stop";
        char *arguments[] = {program, nullptr};
        std::atomic_int exit_code{-1};
        std::thread app_thread (
          [&] { exit_code.store (app.run (1, arguments), std::memory_order_release); });
        const auto deadline = std::chrono::steady_clock::now () + 5s;
        while (!app.is_ready () && std::chrono::steady_clock::now () < deadline)
            std::this_thread::sleep_for (1ms);
        assert (app.is_ready ());
        std::atomic_bool finished{false};
        std::atomic_int snapshots{0};
        std::thread snapshot_thread ([&] {
            while (!finished.load (std::memory_order_acquire)) {
                (void) runtime.snapshot ("manual-snapshot-stop");
                snapshots.fetch_add (1, std::memory_order_release);
            }
        });
        while (snapshots.load (std::memory_order_acquire) == 0
               && std::chrono::steady_clock::now () < deadline)
            std::this_thread::yield ();
        assert (snapshots.load (std::memory_order_acquire) > 0);
        app.request_stop ();
        app_thread.join ();
        finished.store (true, std::memory_order_release);
        snapshot_thread.join ();
        assert (std::chrono::steady_clock::now () < deadline);
        assert (exit_code.load (std::memory_order_acquire) == 0);
        std::printf ("snapshot-stop repetition=%d snapshots=%d\n", repetition + 1,
                     snapshots.load (std::memory_order_acquire));
    }
}

void verify_manual_client_server_concurrent_snapshots ()
{
    auto app = zlink::framework::app_t::create ();
    app.add_zlink_framework ([] (zlink::framework::zlink_framework_options_t &options) {
        options.handlers ()
          .group ("manual-snapshot-concurrent")
          .add_send<network_probe_handler_t> ();
        options.add_client_server_channel ("manual-snapshot-concurrent")
          .server ()
          .listen ()
          .add_handler_group ("manual-snapshot-concurrent");
    });
    auto provider = app.advanced ().services ().build_provider ();
    const auto &runtime = provider.get_required<zlink::framework::client_server_runtime_t> ();
    char program[] = "manual-client-server-snapshot-concurrent";
    char *arguments[] = {program, nullptr};
    std::atomic_int exit_code{-1};
    std::thread app_thread (
      [&] { exit_code.store (app.run (1, arguments), std::memory_order_release); });
    const auto deadline = std::chrono::steady_clock::now () + 5s;
    while (!app.is_ready () && std::chrono::steady_clock::now () < deadline)
        std::this_thread::sleep_for (1ms);
    assert (app.is_ready ());

    constexpr int callers = 2;
    std::atomic_int ready{0};
    std::atomic_bool go{false};
    std::vector<std::thread> threads;
    for (int i = 0; i < callers; ++i) {
        threads.emplace_back ([&] {
            ready.fetch_add (1, std::memory_order_release);
            while (!go.load (std::memory_order_acquire))
                std::this_thread::yield ();
            for (int n = 0; n < 32; ++n) {
                const auto snapshot = runtime.snapshot ("manual-snapshot-concurrent");
                assert (snapshot.targets.size () == 1 && snapshot.is_ready);
            }
        });
    }
    while (ready.load (std::memory_order_acquire) != callers)
        std::this_thread::yield ();
    go.store (true, std::memory_order_release);
    for (auto &thread : threads)
        thread.join ();
    app.request_stop ();
    app_thread.join ();
    assert (exit_code.load (std::memory_order_acquire) == 0);
    assert (std::chrono::steady_clock::now () < deadline);
}

void verify_manual_snapshot_registry_raw_wait_cycle ()
{
    using namespace zlink::framework::runtime;
    offload_executor_t executor (1, "manual-snapshot-wait-cycle");
    protocol::client_server_server_admission_t descriptor{"manual-wait-cycle",
                                                          bytes ("manual-wait-cycle-server"),
                                                          1,
                                                          1,
                                                          100,
                                                          mesh::service_node_state_t::serving,
                                                          "default",
                                                          16 * 1024 * 1024,
                                                          "tcp://127.0.0.1:12345"};
    state_lane_t raw_lane (executor);
    listener_status_registry_t registry;
    registry.update (
      zlink::framework::listener_kind_t::client_server, descriptor.channel_name,
      descriptor.advertised_endpoint,
      std::make_shared<const protocol::client_server_server_admission_t> (descriptor));

    std::atomic_bool entered{false};
    std::atomic_bool release{false};
    std::promise<void> done;
    auto completed = done.get_future ();
    executor.submit ([&] {
        entered.store (true, std::memory_order_release);
        while (!release.load (std::memory_order_acquire))
            std::this_thread::yield ();
        auto observed = registry.client_server_descriptor (descriptor.channel_name);
        assert (observed && *observed == descriptor);
        done.set_value ();
    });
    while (!entered.load (std::memory_order_acquire))
        std::this_thread::yield ();
    // The raw lane has a queued turn while the only infrastructure worker
    // enters the registry lookup. The published value must not wait on it.
    std::atomic_bool raw_turn_finished{false};
    assert (raw_lane.try_post ([&] { raw_turn_finished.store (true, std::memory_order_release); }));
    release.store (true, std::memory_order_release);
    completed.get ();
    raw_lane.close ();
    assert (raw_turn_finished.load (std::memory_order_acquire));
    auto revised = descriptor;
    ++revised.descriptor_revision;
    revised.weight = 17;
    registry.update_client_server_descriptor (
      descriptor.channel_name,
      std::make_shared<const protocol::client_server_server_admission_t> (revised));
    const auto republished = registry.client_server_descriptor (descriptor.channel_name);
    assert (republished && *republished == revised);
    registry.remove (zlink::framework::listener_kind_t::client_server, descriptor.channel_name);
}

} // namespace

int main (int argc, char **argv)
{
    zlink::framework::completion_owner_t completion_owner;
    if (argc == 1) {
        verify_manual_client_server_listener_snapshot ();
        verify_manual_client_server_snapshot_during_stop ();
        verify_manual_client_server_concurrent_snapshots ();
        verify_manual_snapshot_registry_raw_wait_cycle ();
        const bool same_channel_ok =
          verify_manual_client_server_listener_with_client (server_channel);
        const bool other_channel_ok =
          verify_manual_client_server_listener_with_client (other_client_channel);
        return same_channel_ok && other_channel_ok ? 0 : 1;
    }
    if (argc == 2 && std::string (argv[1]) == "--manual-server-snapshot") {
        verify_manual_client_server_listener_snapshot ();
        return 0;
    }
    if (argc == 2 && std::string (argv[1]) == "--manual-server-snapshot-same-channel-client")
        return verify_manual_client_server_listener_with_client (server_channel) ? 0 : 1;
    if (argc == 2 && std::string (argv[1]) == "--manual-server-snapshot-other-channel-client")
        return verify_manual_client_server_listener_with_client (other_client_channel) ? 0 : 1;
    if (argc == 2 && std::string (argv[1]) == "--manual-server-snapshot-stop") {
        verify_manual_client_server_snapshot_during_stop ();
        return 0;
    }
    if (argc == 2 && std::string (argv[1]) == "--manual-server-snapshot-concurrent") {
        verify_manual_client_server_concurrent_snapshots ();
        return 0;
    }
    if (argc == 2 && std::string (argv[1]) == "--manual-server-snapshot-wait-cycle") {
        verify_manual_snapshot_registry_raw_wait_cycle ();
        return 0;
    }
    if (argc == 2 && std::string_view (argv[1]) == "--manual-server-drain") {
        verify_manual_client_server_drain (false);
        return 0;
    }
    if (argc == 2 && std::string_view (argv[1]) == "--store-server-manual-client-drain") {
        verify_manual_client_server_drain (true);
        return 0;
    }
    return 2;
}
