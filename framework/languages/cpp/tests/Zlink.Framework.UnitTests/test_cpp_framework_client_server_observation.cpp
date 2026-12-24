/* SPDX-License-Identifier: Elastic-2.0 */
#include "../support/network_probe_fixture.hpp"

#include "runtime/diagnostics/topology_projection.hpp"
#include "runtime/host/hosted_service_lifecycle.hpp"
#include "runtime/locations/in_memory_store_providers.hpp"
#include "runtime/mesh/service_topology_registry.hpp"

#include <zlink/framework.hpp>

#include <atomic>
#include <cassert>
#include <chrono>
#include <condition_variable>
#include <future>
#include <memory>
#include <mutex>
#include <optional>
#include <thread>
#include <utility>

using namespace std::chrono_literals;
using namespace zlink::framework::test;

namespace
{

class observation_1295_drain_probe_t final
    : public zlink::framework::hosted_service_t,
      public zlink::framework::runtime::hosted_service_lifecycle_t
{
  public:
    explicit observation_1295_drain_probe_t (std::shared_ptr<std::atomic_bool> called) :
        _called (std::move (called))
    {
    }

    zlink::framework::task_t<void> start (zlink::framework::service_provider_t &services) override
    {
        _runtime = &services.get_required<zlink::framework::client_server_runtime_t> ();
        co_return;
    }
    void stop () noexcept override {}
    bool drain_sessions_until (std::chrono::steady_clock::time_point) noexcept override
    {
        _called->store (true, std::memory_order_release);
        const auto status = _runtime->snapshot ("1295-zero-weight");
        assert (status.state == zlink::framework::topology_state_t::stopping);
        assert (!status.is_ready);
        assert (status.targets.size () == 1);
        assert (status.targets.front ().state == zlink::framework::peer_state_t::draining);
        assert (status.targets.front ().unavailable_reason
                == zlink::framework::topology_reason_t::draining);
        return true;
    }

  private:
    std::shared_ptr<std::atomic_bool> _called;
    zlink::framework::client_server_runtime_t *_runtime = nullptr;
};

template <typename TAction>
void with_observation_runtime (TAction action,
                               std::unique_ptr<zlink::framework::hosted_service_t> probe = {})
{
    using namespace zlink::framework;
    auto app = app_t::create ();
    app.add_zlink_framework ([] (zlink_framework_options_t &options) {
        options.add_location_store (
          std::make_shared<zlink::framework::runtime::in_memory_location_store_t> ());
        options.handlers ().group ("1295-observation").add_send<network_probe_handler_t> ();
        options.add_client_server_channel ("1295-zero-weight")
          .server ()
          .listen ()
          .set_weight (0)
          .add_handler_group ("1295-observation");
        options.add_client_server_channel ("1295-disconnected")
          .client ()
          .connect ("tcp://127.0.0.1:1");
    });
    if (probe)
        app.add_hosted_service (std::move (probe));
    auto provider = app.advanced ().services ().build_provider ();
    auto &host = provider.get_required<framework_runtime_t> ();
    auto &runtime = provider.get_required<client_server_runtime_t> ();
    const auto before = runtime.snapshot ("1295-zero-weight");
    std::mutex mutex;
    std::condition_variable changed;
    bool serving = false;
    auto host_observation = host.observe (8, [&] (const auto &item) {
        std::lock_guard lock (mutex);
        serving = item.status.state == framework_runtime_state_t::serving;
        changed.notify_all ();
    });
    char program[] = "1295-observation";
    char *arguments[] = {program, nullptr};
    std::thread worker ([&] { assert (app.run (1, arguments) == 0); });
    {
        std::unique_lock lock (mutex);
        assert (changed.wait_for (lock, 5s, [&] { return serving; }));
    }
    action (runtime, app, before);
    host_observation->close ();
    app.request_stop ();
    worker.join ();
}

void verify_zero_weight_target_stays_ready ()
{
    with_observation_runtime ([] (auto &runtime, auto &, const auto &) {
        const auto status = runtime.snapshot ("1295-zero-weight");
        assert (status.targets.size () == 1);
        assert (status.targets.front ().weight == 0);
        assert (status.targets.front ().state == zlink::framework::peer_state_t::ready);
        assert (!status.targets.front ().unavailable_reason);
        assert (status.ready_target_count == 1);
        assert (!status.is_ready);
        assert (status.state == zlink::framework::topology_state_t::degraded);
    });
}

void verify_first_observation_contains_current_status ()
{
    with_observation_runtime ([] (auto &runtime, auto &, const auto &) {
        std::mutex mutex;
        std::condition_variable changed;
        std::optional<zlink::framework::client_server_channel_snapshot_t> first;
        auto observation =
          runtime.observe ("1295-zero-weight", 8,
                           [&] (const zlink::framework::observed_status_t<
                                zlink::framework::client_server_channel_snapshot_t> &item) {
                               std::lock_guard lock (mutex);
                               if (!first)
                                   first = item.status;
                               changed.notify_all ();
                           });
        {
            std::unique_lock lock (mutex);
            assert (changed.wait_for (lock, 5s, [&] { return first.has_value (); }));
            assert (first->targets.size () == 1);
            assert (first->targets.front ().weight == 0);
            assert (first->targets.front ().state == zlink::framework::peer_state_t::ready);
            assert (!first->targets.front ().unavailable_reason);
            assert (first->ready_target_count == 1);
            assert (!first->is_ready);
        }
        observation->close ();
    });
}

void verify_reconnecting_target_status ()
{
    // Spec 06-observability/01-runtime-monitoring.ko.md:278-279 (1ec69db828):
    // A manual target that has never connected (RID unknown) must be omitted from
    // snapshot.targets instead of fabricating a node_rid from the endpoint string.
    with_observation_runtime ([] (auto &runtime, auto &, const auto &) {
        const auto status = runtime.snapshot ("1295-disconnected");
        assert (status.targets.empty ());
        assert (status.ready_target_count == 0);
        assert (!status.is_ready);
    });
}

void verify_draining_host_target_status ()
{
    auto called = std::make_shared<std::atomic_bool> (false);
    with_observation_runtime ([] (auto &, auto &, const auto &) {},
                              std::make_unique<observation_1295_drain_probe_t> (called));
    assert (called->load (std::memory_order_acquire));
}

void verify_status_sequence_tracks_current_readiness ()
{
    with_observation_runtime ([] (auto &runtime, auto &, const auto &before) {
        const auto current = runtime.snapshot ("1295-zero-weight");
        assert (before.targets.empty ());
        assert (current.targets.size () == 1);
        assert (current.sequence > before.sequence);
        const auto unchanged = runtime.snapshot ("1295-zero-weight");
        assert (unchanged.sequence == current.sequence);
        assert (unchanged.ready_target_count == current.ready_target_count);
        assert (unchanged.targets.front ().state == current.targets.front ().state);
    });
}

void verify_terminal_observation_matches_current_status ()
{
    with_observation_runtime ([] (auto &runtime, auto &app, const auto &) {
        std::mutex mutex;
        std::condition_variable changed;
        std::optional<zlink::framework::client_server_channel_snapshot_t> terminal;
        auto observation = runtime.observe ("1295-zero-weight", 8, [&] (const auto &item) {
            std::lock_guard lock (mutex);
            if (item.status.state == zlink::framework::topology_state_t::stopped)
                terminal = item.status;
            changed.notify_all ();
        });
        app.request_stop ();
        zlink::framework::client_server_channel_snapshot_t terminal_status;
        {
            std::unique_lock lock (mutex);
            assert (changed.wait_for (lock, 5s, [&] { return terminal.has_value (); }));
            assert (!terminal->is_ready);
            assert (terminal->ready_target_count == 0);
            assert (terminal->targets.empty ());
            terminal_status = *terminal;
        }
        observation->close ();
        const auto current = runtime.snapshot ("1295-zero-weight");
        assert (current.state == zlink::framework::topology_state_t::stopped);
        assert (current.sequence == terminal_status.sequence);
        assert (current.ready_target_count == terminal_status.ready_target_count);
        assert (current.targets.empty ());
    });
}

void verify_unregistered_and_other_topology_channels_are_rejected ()
{
    using namespace zlink::framework;
    auto app = app_t::create ();
    app.add_zlink_framework ([] (zlink_framework_options_t &options) {
        options.add_location_store (
          std::make_shared<zlink::framework::runtime::in_memory_location_store_t> ());
        options.add_client_server_channel ("1295-known").client ().connect ("tcp://127.0.0.1:1");
        options.add_fanout_channel ("1295-fanout").enable_publisher ();
    });
    auto provider = app.advanced ().services ().build_provider ();
    auto &runtime = provider.get_required<client_server_runtime_t> ();
    for (const auto *channel : {"1295-unregistered", "1295-fanout"}) {
        bool snapshot_rejected = false;
        try {
            (void) runtime.snapshot (channel);
        }
        catch (const framework_exception_t &error) {
            snapshot_rejected = error.kind () == framework_error_kind_t::not_configured;
        }
        assert (snapshot_rejected);
        bool observation_rejected = false;
        try {
            (void) runtime.observe (channel, 8, [] (const auto &) {});
        }
        catch (const framework_exception_t &error) {
            observation_rejected = error.kind () == framework_error_kind_t::not_configured;
        }
        assert (observation_rejected);
    }
}

void verify_unready_peer_projection_reason ()
{
    using namespace zlink::framework;
    const auto target = detail::project_topology_peer (zlink::routing_id_t::from ("1295-target"),
                                                       framework_runtime_state_t::stopped, false,
                                                       false, topology_reason_t::no_ready_target);
    assert (target.state == peer_state_t::not_connected);
    assert (target.unavailable_reason == topology_reason_t::no_ready_target);
    const auto publisher = detail::project_topology_peer (
      zlink::routing_id_t::from ("1295-publisher"), runtime::mesh::service_node_state_t::stopped,
      false, false, topology_reason_t::no_ready_peer);
    assert (publisher.state == peer_state_t::not_connected);
    assert (publisher.unavailable_reason == topology_reason_t::no_ready_peer);
}

class observation_1295_publish_handler_t
{
  public:
    using event_type = network_probe_message_t;
    void handle (const event_type &) {}
};

void verify_fanout_first_observation_is_complete ()
{
    using namespace zlink::framework;
    auto app = app_t::create ();
    app.add_zlink_framework ([] (zlink_framework_options_t &options) {
        options.add_location_store (std::make_shared<runtime::in_memory_location_store_t> ());
        options.handlers ()
          .group ("1295-observation-publish")
          .add_publish<observation_1295_publish_handler_t> ();
        options.add_fanout_channel ("1295-automatic-fanout")
          .enable_subscriber ()
          .use_handler_group ("1295-observation-publish");
    });
    auto provider = app.advanced ().services ().build_provider ();
    auto &runtime = provider.get_required<fanout_runtime_t> ();
    std::promise<fanout_channel_snapshot_t> first;
    std::once_flag first_only;
    auto observation = runtime.observe (
      "1295-automatic-fanout", 8, [&] (const observed_status_t<fanout_channel_snapshot_t> &item) {
          std::call_once (first_only, [&] { first.set_value (item.status); });
      });
    auto future = first.get_future ();
    assert (future.wait_for (5s) == std::future_status::ready);
    const auto status = future.get ();
    assert (status.channel_name == "1295-automatic-fanout");
    assert (status.state == topology_state_t::starting);
    assert (!status.is_ready);
    assert (status.ready_publisher_count == 0);
    assert (status.publishers.empty ());
    assert (status.sequence == runtime.snapshot ("1295-automatic-fanout").sequence);
    observation->close ();
}

} // namespace

int main (int, char **)
{
    zlink::framework::completion_owner_t completion_owner;
    verify_zero_weight_target_stays_ready ();
    verify_first_observation_contains_current_status ();
    verify_reconnecting_target_status ();
    verify_draining_host_target_status ();
    verify_status_sequence_tracks_current_readiness ();
    verify_terminal_observation_matches_current_status ();
    verify_unregistered_and_other_topology_channels_are_rejected ();
    verify_unready_peer_projection_reason ();
    verify_fanout_first_observation_is_complete ();
    return 0;
}
