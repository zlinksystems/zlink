/* SPDX-License-Identifier: Elastic-2.0 */
#include "../support/runtime_failure_fixture.hpp"
#include "../support/raw_mesh_node_owner_test_access.hpp"
#include "../support/location_runtime_test_access.hpp"
#include "../support/location_reclaim_clock.hpp"

#include "../support/runtime_metric_contract.hpp"
#include "../support/manual_deadlines.hpp"
#include "../support/allocation_counter.hpp"
#include "../support/manual_internal_scheduler.hpp"

#include "runtime/diagnostics/monitoring_runtime.hpp"
#include "runtime/locations/in_memory_location_store.hpp"
#include "runtime/locations/in_memory_store_providers.hpp"
#include "runtime/locations/provider_location_repository.hpp"
#include "runtime/utils/available_processor_count.hpp"
#include <runtime/locations/location_repository.hpp>
#include "runtime/locations/location_runtime.hpp"
#include "runtime/locations/store_location_resolvers.hpp"
#include "runtime/execution/serial_handler_participant.hpp"
#include "runtime/execution/task_result.hpp"
#include "runtime/stateful/public_store_adapters.hpp"
#include "runtime/locations/location_auto_connect_host_service.hpp"
#include "runtime/mesh/mesh_node_host_service.hpp"
#include "runtime/spots/spot_runtime.hpp"
#include "runtime/timers/timer_runtime.hpp"
#include "runtime/actors/actor_gateway_runtime.hpp"
#include "runtime/dispatch/coroutine_executor.hpp"
#include "runtime/dispatch/completion_turn.hpp"
#include "runtime/host/hosted_service_lifecycle.hpp"
#include <zlink/framework/contracts/configuration/detail/framework_options_validation.hpp>

#include <zlink/framework/contracts/configuration/app.hpp>

#include <gtest/gtest.h>

#include <algorithm>
#include <array>
#include <atomic>
#include <cstdio>
#include <functional>
#include <future>
#include <latch>
#include <stop_token>
#include <thread>
#include "../support/location_runtime_auto_connect_fixture.hpp"

namespace
{
using namespace zlink::framework;
using namespace zlink::framework::runtime;

// A contended synchronous wrapper must return after its owner turn even while
// every completion-dispatcher worker is occupied. Queue admission orders release.
void check_sync_owner_wait (const char *name, state_lane_t &lane, std::function<void ()> work)
{
    std::promise<void> entered, release;
    auto released = release.get_future ().share ();
    auto held = std::async (std::launch::async, [&] {
        lane.run_sync ([&] {
            entered.set_value ();
            released.wait ();
        });
    });
    entered.get_future ().get ();

    completion_owner_t completion_owner;
    auto dispatcher = detail::borrow_completion_dispatcher ();
    const auto workers = detail::completion_dispatcher_worker_count ();
    std::latch occupied (workers), release_dispatcher (1), dispatched (workers);
    for (std::size_t index = 0; index < workers; ++index)
        detail::dispatch_completion ([&, dispatcher] {
            occupied.count_down ();
            release_dispatcher.wait ();
            dispatched.count_down ();
        });
    occupied.wait ();

    auto invocation = std::async (std::launch::async, std::move (work));
    const auto deadline = std::chrono::steady_clock::now () + auto_connect_wait;
    while (state_lane_test_access_t::pending_work (lane) == 0
           && std::chrono::steady_clock::now () < deadline)
        std::this_thread::yield ();
    const bool queued = state_lane_test_access_t::pending_work (lane) != 0;
    release.set_value ();
    held.get ();
    const auto returned = invocation.wait_for (auto_connect_wait);
    release_dispatcher.count_down ();
    dispatched.wait ();
    invocation.get ();
    if (!queued || returned != std::future_status::ready)
        std::fprintf (stderr, "%s: queued=%d returned_without_dispatcher=%d\n", name,
                      static_cast<int> (queued),
                      static_cast<int> (returned == std::future_status::ready));
    EXPECT_TRUE (queued);
    EXPECT_EQ (std::future_status::ready, returned);
}

void check_synchronous_stop (bool mesh, bool raw_owner)
{
    auto state = test::runtime_failure_fixture<detail::mesh_node_builder_state_t> ("l4-mesh");
    state->routing_id = zlink::routing_id_t::from ("local");
    state->core_context = std::make_shared<zlink::context_t> ();
    auto node = std::make_shared<detail::mesh_node_runtime_t> (state);
    node->start ().result ().value ();
    production_auto_fixture_t fixture ({node});
    detail::route_channel_runtime_t route ("l4-mesh");
    const auto rid = zlink::routing_id_t::from ("remote");
    route.connect (rid, "inproc://l4-peer");
    auto &raw = node->native_node ().transport ();
    node->connect_peer (rid, "inproc://l4-peer", 1, "default", true);
    auto peer = raw.topology ().local_descriptor ();
    peer.node_routing_id = rid.to_bytes ();
    peer.advertised_endpoint = "inproc://l4-peer";
    peer.state = mesh::service_node_state_t::serving;
    ASSERT_EQ (mesh::peer_admission_result_t::admitted,
               raw.admit_peer (peer, {1}, mesh::service_liveness_registry_t::clock_t::now ()));
    ASSERT_NE (nullptr, raw.topology ().peer (rid.to_bytes ()));
    location_auto_connect_test_access_t::register_stop_probe (fixture.service, route, node, mesh);
    auto &lane = raw_owner ? auto_connect_owner_lane (node->native_node ().transport ())
                           : (mesh ? state->lane : auto_connect_owner_lane (route));
    check_sync_owner_wait ("auto-connect.stop", lane, [&] { fixture.service.stop (); });
    if (!mesh)
        EXPECT_TRUE (route.list_connections ().empty ());
    else {
        EXPECT_NE (nullptr, raw.topology ().peer (rid.to_bytes ()));
#ifdef ZLINK_FRAMEWORK_TEST_CREATION_PROBE
        EXPECT_EQ (1u, mesh::raw_mesh_node_owner_test_access_t::peer_disconnect_calls (raw));
#endif
    }
    fixture.failures->rethrow_if_failed ();
    node->stop ();
}

// Keep every infrastructure worker occupied until the synchronous caller
// returns. A contended lane must grant that caller its turn rather than run
// the disconnect on the thread releasing the predecessor's turn.
void check_mesh_stop_without_infrastructure (int operation)
{
    auto executor = infrastructure_executor ();
    auto reserved = test::reserve_single_infrastructure_worker (*executor);
    auto state = test::runtime_failure_fixture<detail::mesh_node_builder_state_t> ("l4-mesh");
    state->routing_id = zlink::routing_id_t::from ("local");
    state->core_context = std::make_shared<zlink::context_t> ();
    auto node = std::make_shared<detail::mesh_node_runtime_t> (state);
    node->start ().result ().value ();
    auto &raw = node->native_node ().transport ();
    const auto rid = zlink::routing_id_t::from ("remote");
    const std::string endpoint = "inproc://l4-peer";
    node->expect_peer (rid, endpoint, 1, "default");
    node->connect_peer (rid, endpoint, 1, "default", true);
    auto peer = raw.topology ().local_descriptor ();
    peer.node_routing_id = rid.to_bytes ();
    peer.advertised_endpoint = endpoint;
    peer.state = mesh::service_node_state_t::serving;
    ASSERT_EQ (mesh::peer_admission_result_t::admitted,
               raw.admit_peer (peer, {1}, mesh::service_liveness_registry_t::clock_t::now ()));
    production_auto_fixture_t fixture ({node});
    detail::route_channel_runtime_t route ("l4-mesh");
    location_auto_connect_test_access_t::register_stop_probe (fixture.service, route, node, true);
    auto &lane = operation == 0 ? state->lane : auto_connect_owner_lane (raw);
    std::promise<void> entered, release;
    auto released = release.get_future ().share ();
    auto held = std::async (std::launch::async, [&] {
        lane.run_sync ([&] {
            entered.set_value ();
            released.wait ();
        });
    });
    entered.get_future ().get ();
    std::latch occupied (1), release_executor (1), returned_executor (1);
    executor->submit ([&] {
        occupied.count_down ();
        release_executor.wait ();
        returned_executor.count_down ();
    });
    occupied.wait ();
    auto invocation = std::async (std::launch::async, [&] {
        if (operation < 2)
            fixture.service.stop ();
        else if (operation == 2)
            raw.disconnect_peer_intent (endpoint);
        else if (operation == 3)
            raw.disconnect_peer_intent (rid, endpoint, true);
        else
            raw.forget_peer (rid.to_bytes (), endpoint);
    });
    const auto deadline = std::chrono::steady_clock::now () + auto_connect_wait;
    while (state_lane_test_access_t::pending_work (lane) == 0
           && std::chrono::steady_clock::now () < deadline)
        std::this_thread::yield ();
    EXPECT_GT (state_lane_test_access_t::pending_work (lane), 0u);
    const bool caller_turn = state_lane_test_access_t::pending_synchronous_turn (lane);
    if (!caller_turn)
        std::fprintf (stderr, "mesh stop operation=%d did not grant the synchronous caller\n",
                      operation);
    EXPECT_TRUE (caller_turn);
    release.set_value ();
    const auto returned = invocation.wait_for (auto_connect_wait);
    // Always release resources before reporting a failed return bound.
    release_executor.count_down ();
    returned_executor.wait ();
    held.get ();
    invocation.get ();
    EXPECT_EQ (std::future_status::ready, returned);
    EXPECT_NE (nullptr, raw.topology ().peer (rid.to_bytes ()));
#ifdef ZLINK_FRAMEWORK_TEST_CREATION_PROBE
    EXPECT_EQ (operation < 4 ? 1u : 0u,
               mesh::raw_mesh_node_owner_test_access_t::peer_disconnect_calls (raw));
#endif
    fixture.failures->rethrow_if_failed ();
    fixture.service.stop ();
    node->stop ();
}

void check_synchronous_auto_wrappers ()
{
    detail::route_channel_runtime_t route ("l4-mesh");
    const auto rid = zlink::routing_id_t::from ("remote");
    const std::string endpoint = "inproc://l4-sync-peer";
    {
        SCOPED_TRACE ("route.connect");
        check_sync_owner_wait ("route.connect", auto_connect_owner_lane (route),
                               [&] { EXPECT_TRUE (route.connect (rid, endpoint)); });
    }
    {
        SCOPED_TRACE ("route.disconnect_endpoint");
        check_sync_owner_wait ("route.disconnect_endpoint", auto_connect_owner_lane (route),
                               [&] { EXPECT_TRUE (route.disconnect (rid, endpoint)); });
    }
    in_memory_location_repository_t store;
    store_location_resolvers_t cache (store);
    {
        SCOPED_TRACE ("cache.invalidate_all_routes_after_store_recovery");
        check_sync_owner_wait ("cache.invalidate_all_routes_after_store_recovery",
                               auto_connect_cache_test_access_t::lane (cache),
                               [&] { cache.invalidate_all_routes_after_store_recovery (); });
    }
    auto state = test::runtime_failure_fixture<detail::mesh_node_builder_state_t> ("l4-mesh");
    state->routing_id = zlink::routing_id_t::from ("local");
    state->core_context = std::make_shared<zlink::context_t> ();
    detail::mesh_node_runtime_t node (state);
    node.start ().result ().value ();
    auto &host = node.native_node ();
    auto &raw = host.transport ();
    auto &raw_lane = auto_connect_owner_lane (raw);
    mesh::service_node_descriptor_t descriptor = raw.topology ().local_descriptor ();
    descriptor.node_routing_id = rid.to_bytes ();
    descriptor.advertised_endpoint = endpoint;
    const std::pair<const char *, std::function<void ()>> raw_wrappers[] = {
      {"raw.connect_peer_intent",
       [&] { raw.connect_peer_intent (endpoint, rid, 1, "default", true); }},
      {"raw.disconnect_peer_intent", [&] { raw.disconnect_peer_intent (rid, endpoint, true); }},
      {"raw.expect_peer", [&] { raw.expect_peer (descriptor); }},
      {"raw.forget_peer", [&] { raw.forget_peer (rid.to_bytes (), endpoint); }},
      {"mesh.connect_peer", [&] { node.connect_peer (rid, endpoint, 1, "default", true); }},
      {"mesh.expect_peer", [&] { node.expect_peer (rid, endpoint, 1, "default"); }},
      {"mesh.forget_peer", [&] { node.forget_peer (rid, endpoint); }},
      {"host.expect_peer", [&] { host.expect_peer (endpoint, rid, 1, "default"); }},
      {"host.forget_peer", [&] { host.forget_peer (endpoint, rid); }}};
    for (const auto &[name, work] : raw_wrappers) {
        SCOPED_TRACE (name);
        check_sync_owner_wait (name, raw_lane, work);
    }
    {
        SCOPED_TRACE ("mesh.disconnect_peer");
        check_sync_owner_wait ("mesh.disconnect_peer", state->lane,
                               [&] { node.disconnect_peer (rid, endpoint, true); });
    }
    node.stop ();
}
} // namespace

TEST (AutoConnectSyncTest, ReconcileStopsBeforeTouchingActiveAfterTargetCompletion)
{
    for (int operation : {0, 1, 2}) {
        production_auto_fixture_t fixture;
        check_stop_between_targets (fixture.service, operation);
    }
}

TEST (AutoConnectSyncTest, StopDisconnectsConnectCompletedWhileStopIsPending)
{
    in_memory_location_repository_t store;
    location_runtime_t runtime (store, {}, "auto-connect-stop");
    production_auto_fixture_t fixture;
    detail::route_channel_runtime_t route ("l4-mesh");
    check_stop_after_pending_connect (fixture.service, runtime, route);
}

TEST (AutoConnectSyncTest, StopTimeoutLeavesPendingLoopToDisconnectTargets)
{
    for (int operation : {0, 1, 2}) {
        SCOPED_TRACE (operation);
        in_memory_location_repository_t store;
        location_options_t options;
        options.owner_lease_renew_timeout = std::chrono::milliseconds::zero ();
        location_runtime_t runtime (store, options, "timeout-owner");
        production_auto_fixture_t fixture;
        detail::route_channel_runtime_t route ("l4-mesh");
        auto release = std::make_shared<task_completion_source_t<void>> ();
        auto disconnects = std::make_shared<std::map<std::string, unsigned>> ();
        auto finished =
          start_timeout_probe (fixture.service, runtime, route, release, operation, disconnects);
        fixture.service.stop ();
        try {
            fixture.failures->rethrow_if_failed ();
            ADD_FAILURE () << "stop did not report its timeout";
        }
        catch (const framework_exception_t &error) {
            EXPECT_EQ (framework_error_kind_t::deadline_exceeded, error.kind ());
        }
        EXPECT_EQ (1u, location_auto_connect_test_access_t::loop_count (fixture.service));
        release->complete (result_t<void>::success ());
        const auto result = finished.result_for (auto_connect_wait);
        ASSERT_TRUE (result);
        EXPECT_TRUE (*result);
        EXPECT_TRUE (route.list_connections ().empty ());
        ASSERT_EQ (1u, disconnects->size ());
        EXPECT_EQ (1u, disconnects->at ("inproc://l4-timeout"));
    }
}

TEST (AutoConnectSyncTest, StopTimeoutStopsIndependentLocationRuntimesAndDrainsLoop)
{
    in_memory_location_repository_t repository;
    location_options_t options;
    options.owner_lease_renew_timeout = std::chrono::milliseconds::zero ();
    location_runtime_t locations (repository, options, "timeout-owner");
    auto builder = test::runtime_failure_builder ();
    handler_registry_t handlers;
    serializer_registry_t serializers;
    service_provider_t services;
    auto bus = builder.message_bus ();
    auto channel_runtime = detail::channel_runtime_t::from (bus);
    channel_runtime.bind_core_context (std::make_shared<zlink::context_t> ());
    channel_snapshot_t server_channel;
    server_channel.name = "timeout-server";
    server_channel.server.enabled = true;
    server_channel.server.bind_endpoints = {"tcp://127.0.0.1:0"};
    channel_snapshot_t publisher_channel;
    publisher_channel.name = "timeout-fanout";
    publisher_channel.publisher.enabled = true;
    publisher_channel.publisher.discovery = true;
    publisher_channel.publisher.routing_id = zlink::routing_id_t::from ("timeout-publisher");
    publisher_channel.publisher.bind_endpoints = {"inproc://timeout-fanout"};
    const std::vector<channel_snapshot_t> channels{server_channel, publisher_channel};
    auto listener_statuses = std::make_shared<listener_status_registry_t> ();
    auto client_server_runtime = std::make_shared<client_server::client_server_location_runtime_t> (
      bus, channels, &locations, &repository, &repository, services, serializers, handlers,
      [] { return framework_runtime_state_t::serving; }, std::map<std::string, std::string>{},
      listener_statuses);
    auto fanout_runtime = std::make_shared<fanout::fanout_location_runtime_t> (
      bus, channels, locations, repository, repository, services, serializers, handlers,
      [] { return framework_runtime_state_t::serving; }, detail::handler_invocation_executor ());
    client_server_runtime->start ();
    fanout_runtime->start ();
    ASSERT_TRUE (listener_statuses->find (listener_kind_t::client_server, "timeout-server"));
    auto failures = std::make_shared<runtime_failure_collector_t> ();
    location_auto_connect_host_service_t service (
      failures, bus, channels, handlers, serializers,
      [] { return framework_runtime_state_t::serving; }, {}, {}, {}, {}, {}, client_server_runtime,
      fanout_runtime, listener_statuses);
    detail::route_channel_runtime_t route ("l4-mesh");
    auto release = std::make_shared<task_completion_source_t<void>> ();
    auto finished = start_timeout_probe (service, locations, route, release, 0);

    service.stop ();

    EXPECT_TRUE (client_server::client_server_location_runtime_test_access_t::stop_requested (
      *client_server_runtime));
    EXPECT_TRUE (fanout::fanout_location_runtime_test_access_t::stop_requested (*fanout_runtime));
    EXPECT_FALSE (listener_statuses->find (listener_kind_t::client_server, "timeout-server"));
    EXPECT_EQ (1u, location_auto_connect_test_access_t::loop_count (service));
    EXPECT_TRUE (client_server_runtime->republish_after_store_recovery ().result ().value ());
    EXPECT_FALSE (fanout_runtime->republish_after_store_recovery ().result ().value ());

    auto replacement_publisher = std::make_shared<fanout::fanout_location_runtime_t> (
      bus, channels, locations, repository, repository, services, serializers, handlers,
      [] { return framework_runtime_state_t::serving; }, detail::handler_invocation_executor ());
    EXPECT_NO_THROW (replacement_publisher->start ());
    replacement_publisher->stop ();

    release->complete (result_t<void>::success ());
    const auto result = finished.result_for (auto_connect_wait);
    ASSERT_TRUE (result);
    EXPECT_TRUE (*result);
    EXPECT_TRUE (route.list_connections ().empty ());
}

TEST (AutoConnectSyncTest, DestructorDrainsPendingLoopAfterStopTimeout)
{
    auto executor = infrastructure_executor ();
    auto workers = test::reserve_single_infrastructure_worker (*executor);
    in_memory_location_repository_t store;
    location_options_t options;
    options.owner_lease_renew_timeout = std::chrono::milliseconds::zero ();
    location_runtime_t runtime (store, options, "timeout-owner");
    std::promise<void> destructor_wait_logged;
    logging_builder_t logging;
    logging.use_callback_sink ([&] (const log_record_t &record) {
        if (record.message == "Location coordinator destructor is waiting for the loop to finish")
            destructor_wait_logged.set_value ();
    });
    auto monitoring = std::make_shared<detail::monitoring_runtime_state_t> ();
    monitoring->diagnostics_logger = logging.create_logger ("zlink.framework.runtime");
    runtime.bind_monitoring (monitoring);
    auto builder = test::runtime_failure_builder ();
    handler_registry_t handlers;
    serializer_registry_t serializers;
    detail::route_channel_runtime_t route ("l4-mesh");
    auto failures = std::make_shared<runtime_failure_collector_t> ();
    auto service = std::make_unique<location_auto_connect_host_service_t> (
      failures, builder.message_bus (), std::vector<channel_snapshot_t>{}, handlers, serializers,
      [] { return framework_runtime_state_t::serving; });
    auto release = std::make_shared<task_completion_source_t<void>> ();
    auto finished = start_timeout_probe (*service, runtime, route, release, 0);
    service->stop ();
    std::promise<void> destructor_stopping;
    auto destroying = std::async (std::launch::async, [&] {
        destructor_stopping.set_value ();
        service.reset ();
    });
    destructor_stopping.get_future ().wait ();
    EXPECT_EQ (std::future_status::ready,
               destructor_wait_logged.get_future ().wait_for (auto_connect_wait));
    EXPECT_EQ (std::future_status::timeout,
               destroying.wait_for (std::chrono::milliseconds::zero ()));
    // Host destruction runs on its owning caller. The pending loop must still
    // be able to use the sole available infrastructure worker while it waits.
    executor->submit ([release] { release->complete (result_t<void>::success ()); });
    EXPECT_EQ (std::future_status::ready, destroying.wait_for (auto_connect_wait));
    destroying.get ();
    EXPECT_TRUE (finished.result ());
    EXPECT_TRUE (route.list_connections ().empty ());
}

namespace
{
// Records the Shutdown deadline and runs a step when the host stops this service.
class stop_step_service_t final : public hosted_service_t, public hosted_service_lifecycle_t
{
  public:
    explicit stop_step_service_t (
      std::function<void (std::chrono::steady_clock::time_point)> on_stop) :
        _on_stop (std::move (on_stop))
    {
    }

    task_t<void> start (service_provider_t &) override
    {
        return task_t<void> (result_t<void>::success ());
    }

    bool wait_for_accepted_callbacks_until (
      std::chrono::steady_clock::time_point deadline) noexcept override
    {
        _deadline = deadline;
        return true;
    }

    void stop () noexcept override { _on_stop (_deadline); }

  private:
    std::function<void (std::chrono::steady_clock::time_point)> _on_stop;
    std::chrono::steady_clock::time_point _deadline{};
};

// Stops a running host whose coordinator loop is still pending when the Shutdown deadline has
// passed. The loop ends only when this function completes it with `loop_result`.
void check_forced_shutdown_with_pending_loop (result_t<void> loop_result, int expected_exit)
{
    in_memory_location_repository_t store;
    location_runtime_t runtime (store, {}, "forced-stop-owner");
    detail::route_channel_runtime_t route ("l4-mesh");
    handler_registry_t handlers;
    serializer_registry_t serializers;
    auto release = std::make_shared<task_completion_source_t<void>> ();
    std::promise<void> deadline_passed;
    std::promise<void> later_service_stopped;
    auto passed = deadline_passed.get_future ();
    auto later_stopped = later_service_stopped.get_future ();
    int exit_code = -1;

    auto app = app_t::create ();
    // The host stops services in reverse order: the deadline step, the coordinator, the later step.
    app.add_hosted_service (
      std::make_unique<stop_step_service_t> ([&] (auto) { later_service_stopped.set_value (); }));
    auto owned = std::make_unique<location_auto_connect_host_service_t> (
      std::make_shared<runtime_failure_collector_t> (), app.advanced ().zlink ().message_bus (),
      std::vector<channel_snapshot_t>{}, handlers, serializers,
      [] { return framework_runtime_state_t::serving; });
    auto &coordinator = *owned;
    app.add_hosted_service (std::move (owned));
    app.add_hosted_service (std::make_unique<stop_step_service_t> ([&] (auto deadline) {
        std::this_thread::sleep_until (deadline);
        deadline_passed.set_value ();
    }));

    std::thread host ([&] { exit_code = app.run (0, nullptr); });
    const auto ready_deadline = std::chrono::steady_clock::now () + auto_connect_wait;
    while (!app.is_ready () && std::chrono::steady_clock::now () < ready_deadline)
        std::this_thread::yield ();
    EXPECT_TRUE (app.is_ready ());
    auto finished = start_timeout_probe (coordinator, runtime, route, release, 0);

    auto shutdown = app.shutdown (std::chrono::milliseconds (100));
    passed.wait ();
    // The coordinator is the next service to stop, with no time left. The host may not go on to
    // the later service, or return, while the loop can still use what they release.
    EXPECT_EQ (std::future_status::timeout,
               later_stopped.wait_for (std::chrono::milliseconds (200)));
    EXPECT_FALSE (shutdown.result_for (std::chrono::milliseconds::zero ()));
    EXPECT_FALSE (finished.result_for (std::chrono::milliseconds::zero ()));

    release->complete (std::move (loop_result));
    const auto terminal = shutdown.result_for (auto_connect_wait);
    host.join ();
    ASSERT_TRUE (terminal && *terminal);
    EXPECT_EQ (termination_outcome_t::force_stopped, terminal->value ().outcome);
    EXPECT_EQ (termination_reason_t::deadline_exceeded, terminal->value ().reason);
    EXPECT_EQ (expected_exit, exit_code);
    EXPECT_TRUE (finished.await_ready ());
    EXPECT_TRUE (route.list_connections ().empty ());
}
} // namespace

// #719: a Shutdown deadline that expired before the coordinator stopped is the forced result of
// the host, not a failure that run() reports.
TEST (AutoConnectSyncTest, ForcedShutdownWaitsForPendingLoopWithoutFailingRun)
{
    check_forced_shutdown_with_pending_loop (result_t<void>::success (), 0);
}

TEST (AutoConnectSyncTest, ForcedShutdownStillReportsLoopFailure)
{
    check_forced_shutdown_with_pending_loop (
      result_t<void>::failure (framework_error_kind_t::internal_failure, "injected loop failure"),
      1);
}

TEST (AutoConnectSyncDeathTest, MeshStopCompletesWithoutInfrastructureExecutor)
{
    ASSERT_EXIT (
      {
          for (int operation : {0, 1, 2, 3, 4}) {
              SCOPED_TRACE (operation);
              check_mesh_stop_without_infrastructure (operation);
          }
          std::_Exit (::testing::Test::HasFailure () ? 1 : 0);
      },
      ::testing::ExitedWithCode (0), "");
}

TEST (AutoConnectSyncDeathTest, StopCompletesWithoutCompletionDispatcher)
{
    ASSERT_EXIT (
      {
          for (bool mesh : {false, true})
              for (bool raw_owner : {false, true})
                  check_synchronous_stop (mesh, raw_owner);
          std::_Exit (::testing::Test::HasFailure () ? 1 : 0);
      },
      ::testing::ExitedWithCode (0), "");
}

TEST (AutoConnectSyncDeathTest, ContendedWrappersCompleteWithoutCompletionDispatcher)
{
    ASSERT_EXIT (
      {
          check_synchronous_auto_wrappers ();
          std::_Exit (::testing::Test::HasFailure () ? 1 : 0);
      },
      ::testing::ExitedWithCode (0), "");
}

TEST (ZLinkFrameworkLocationRuntime, DrainingPublicationDoesNotHoldRecoveryMutex)
{
    using namespace zlink::framework;
    using namespace zlink::framework::runtime;
    auto state =
      test::runtime_failure_fixture<detail::mesh_node_builder_state_t> ("publication-mesh");
    state->routing_id = zlink::routing_id_t::from ("local");
    state->core_context = std::make_shared<zlink::context_t> ();
    auto store = std::make_shared<in_memory_location_repository_t> ();
    location_runtime_t runtime (*store);
    runtime.renew_owner_lease_once ();
    serializer_registry_t serializers;
    mesh_node_host_service_t service (std::make_shared<runtime_failure_collector_t> (), {state},
                                      serializers);
    mesh_node_host_service_test_access_t::configure (service, store, runtime, true);
    auto node = service.nodes ().front ();
    node->start ().result ().value ();
    std::promise<void> entered, release;
    auto released = release.get_future ().share ();
    auto &topology = node->native_node ().transport ().topology ();
    topology.set_change_handler ([&] {
        entered.set_value ();
        released.wait ();
    });
    auto draining = std::async (std::launch::async, [&] {
        return service.publish_descriptor_state (framework_runtime_state_t::draining);
    });
    const auto pending = entered.get_future ().wait_for (std::chrono::seconds (5));
    const bool available =
      mesh_node_host_service_test_access_t::publication_mutex_available (service);
    auto recovery = std::async (std::launch::async, [&] {
        return service
          .republish_after_store_recovery (location_write_intent_t::new_claim, {},
                                           std::chrono::steady_clock::time_point::max ())
          .result ()
          .value ();
    });
    const bool recovered_while_pending =
      recovery.wait_for (std::chrono::seconds (2)) == std::future_status::ready;
    release.set_value ();
    const bool recovered = recovery.get ();
    const bool drained = draining.get ();
    topology.set_change_handler ({});
    const auto descriptors = store->list_mesh_nodes ("publication-mesh").result ().value ();
    EXPECT_EQ (std::future_status::ready, pending);
    EXPECT_TRUE (available);
    EXPECT_TRUE (recovered_while_pending);
    EXPECT_TRUE (recovered);
    EXPECT_TRUE (drained);
    ASSERT_EQ (1u, descriptors.items.size ());
    EXPECT_EQ (framework_runtime_state_t::draining, descriptors.items.front ().state);
    service.stop ();
    runtime.stop ();
}

namespace
{
// Holds the next MeshNode descriptor write until the test releases it.
class held_state_publication_store_t final
    : public zlink::framework::runtime::in_memory_location_repository_t
{
  public:
    std::atomic_bool hold{false};
    std::promise<void> entered;
    zlink::framework::task_completion_source_t<void> release;

    zlink::framework::task_t<zlink::framework::location_write_result_t>
    update_mesh_node (zlink::framework::mesh_node_descriptor_t descriptor,
                      zlink::framework::location_write_intent_t intent) override
    {
        if (!hold.exchange (false))
            return in_memory_location_repository_t::update_mesh_node (std::move (descriptor),
                                                                      intent);
        entered.set_value ();
        return zlink::framework::runtime::continue_task<zlink::framework::location_write_result_t> (
          release.task (), [this, descriptor = std::move (descriptor), intent] () mutable {
              return this->in_memory_location_repository_t::update_mesh_node (
                std::move (descriptor), intent);
          });
    }
};
} // namespace

// #4308: the renew completion takes the descriptor publication mutex. When the
// worker that completes a state publication's Store write runs that renew
// continuation first, the write completes only after the continuation does.
TEST (ZLinkFrameworkLocationRuntime, StatePublicationDoesNotHoldDescriptorMutexAcrossStoreWrite)
{
    using namespace zlink::framework;
    using namespace zlink::framework::runtime;
    auto store = std::make_shared<held_state_publication_store_t> ();
    location_runtime_t runtime (*store);
    runtime.renew_owner_lease_once ();
    serializer_registry_t serializers;
    mesh_node_host_service_t service (std::make_shared<runtime_failure_collector_t> (), {},
                                      serializers);
    mesh_node_host_service_test_access_t::configure (service, store, runtime, true);
    store->hold = true;
    auto entered = store->entered.get_future ();
    auto relocating = std::async (std::launch::async, [&] {
        return service.publish_descriptor_state (framework_runtime_state_t::relocating);
    });
    const auto pending = entered.wait_for (std::chrono::seconds (5));
    const bool available =
      mesh_node_host_service_test_access_t::publication_mutex_available (service);
    auto renewal = std::async (std::launch::async, [&] {
        return service
          .republish_after_store_recovery (location_write_intent_t::renew, {},
                                           std::chrono::steady_clock::time_point::max ())
          .result ()
          .value ();
    });
    const bool renewed_while_pending =
      renewal.wait_for (std::chrono::seconds (2)) == std::future_status::ready;
    // Released after RED is recorded too, so the old implementation also unwinds.
    store->release.complete (result_t<void>::success ());
    const bool renewed = renewal.get ();
    const bool published = relocating.get ();
    const auto descriptors = store->list_mesh_nodes ("publication-mesh").result ().value ();
    EXPECT_EQ (std::future_status::ready, pending);
    EXPECT_TRUE (available);
    EXPECT_TRUE (renewed_while_pending);
    EXPECT_TRUE (renewed);
    EXPECT_TRUE (published);
    ASSERT_EQ (1u, descriptors.items.size ());
    EXPECT_EQ (framework_runtime_state_t::relocating, descriptors.items.front ().state);
    service.stop ();
    runtime.stop ();
}

namespace
{
class stop_gate_location_store_t final : public zlink::framework::location_store_t
{
  public:
    zlink::framework::runtime::in_memory_location_store_t inner;
    std::mutex mutex;
    std::map<std::string, int> scan_counts;
    int meshes_refreshed{0};
    std::promise<void> second_mesh_refresh_entered;
    std::promise<void> second_mesh_refresh_release;
    std::shared_future<void> second_mesh_refresh_released =
      second_mesh_refresh_release.get_future ().share ();

    zlink::framework::task_t<zlink::framework::store_read_result_t>
    read (zlink::framework::store_key_t key) override
    {
        return inner.read (std::move (key));
    }

    zlink::framework::task_t<zlink::framework::store_write_result_t>
    write (zlink::framework::store_write_request_t request) override
    {
        return inner.write (std::move (request));
    }

    zlink::framework::task_t<zlink::framework::store_scan_result_t>
    scan (zlink::framework::store_scan_request_t request) override
    {
        bool should_gate = false;
        if (request.prefix.find ("stop-mesh-") != std::string::npos) {
            std::lock_guard lock (mutex);
            const int count = ++scan_counts[request.prefix];
            if (count == 3 && ++meshes_refreshed == 2)
                should_gate = true;
        }
        if (should_gate) {
            second_mesh_refresh_entered.set_value ();
            second_mesh_refresh_released.wait ();
        }
        return inner.scan (std::move (request));
    }
};
} // namespace

TEST (AutoConnectSyncTest, ForcedShutdownDisconnectsActiveTargetAsync)
{
    using namespace zlink::framework;
    using namespace zlink::framework::runtime;

    auto store = std::make_shared<stop_gate_location_store_t> ();
    provider_location_repository_t repo (*store);

    const auto lease_result = repo.claim_owner_lease ("remote-owner", std::chrono::minutes (5))
                                .result_for (auto_connect_wait);
    ASSERT_TRUE (lease_result && *lease_result
                 && std::holds_alternative<owner_lease_claimed_t> (lease_result->value ()));
    const auto remote_gen =
      std::get<owner_lease_claimed_t> (lease_result->value ()).token.lease_generation;

    for (const char *mesh_name : {"stop-mesh-1", "stop-mesh-2"}) {
        mesh_node_descriptor_t remote;
        remote.mesh_name = mesh_name;
        remote.rid = zlink::routing_id_t::from ("z-remote");
        remote.endpoint = std::string ("tcp://127.0.0.1:")
                          + (std::string_view (mesh_name) == "stop-mesh-1" ? "65432" : "65433");
        remote.owner_id = "remote-owner";
        remote.lease_generation = remote_gen;
        remote.lifecycle_generation = 1;
        remote.state = framework_runtime_state_t::serving;
        remote.updated_at = std::chrono::system_clock::now ();
        const auto put_result = repo.update_mesh_node (remote, location_write_intent_t::new_claim)
                                  .result_for (auto_connect_wait);
        ASSERT_TRUE (put_result && *put_result);
    }

    app_t app;
    app.add_zlink_framework ([&] (zlink_framework_options_t &options) {
        options.add_location_store (store);
        options.add_route_mesh ("stop-mesh-1")
          .listen ("tcp://127.0.0.1:0")
          .set_object_role (object_role_t::none)
          .set_routing_id (zlink::routing_id_t::from ("a-local-1"))
          .set_advertise_host ("127.0.0.1");
        options.add_route_mesh ("stop-mesh-2")
          .listen ("tcp://127.0.0.1:0")
          .set_object_role (object_role_t::none)
          .set_routing_id (zlink::routing_id_t::from ("a-local-2"))
          .set_advertise_host ("127.0.0.1");
    });

    std::atomic_int exit_code{-1};
    std::thread host ([&] { exit_code.store (app.run (0, nullptr), std::memory_order_release); });
    bool gate_released = false;
    auto release_gate = [&] {
        if (!gate_released) {
            gate_released = true;
            store->second_mesh_refresh_release.set_value ();
        }
    };
    struct cleanup_guard_t
    {
        std::function<void ()> fn;
        ~cleanup_guard_t () { fn (); }
    } host_guard{[&] {
        release_gate ();
        app.stop ();
        if (host.joinable ())
            host.join ();
    }};

    ASSERT_EQ (std::future_status::ready,
               store->second_mesh_refresh_entered.get_future ().wait_for (auto_connect_wait));

    auto &zlink = app.advanced ().zlink ();
    const auto registrations = detail::mesh_node_runtime_t::registrations (zlink);
    ASSERT_EQ (2u, registrations.size ());

    const auto shutdown_deadline =
      std::chrono::steady_clock::now () + std::chrono::milliseconds (2);
    auto shutdown = app.shutdown (std::chrono::milliseconds (1));
    const auto drain_deadline = std::chrono::steady_clock::now () + auto_connect_wait;
    while (app.runtime_state () != framework_runtime_state_t::draining
           && std::chrono::steady_clock::now () < drain_deadline)
        std::this_thread::yield ();
    ASSERT_EQ (framework_runtime_state_t::draining, app.runtime_state ());
    while (std::chrono::steady_clock::now () < shutdown_deadline)
        std::this_thread::yield ();

    std::promise<void> release_nodes;
    auto nodes_released = release_nodes.get_future ().share ();
    bool nodes_released_set = false;
    auto do_release_nodes = [&] {
        if (!nodes_released_set) {
            nodes_released_set = true;
            release_nodes.set_value ();
        }
    };
    std::vector<std::future<void>> node_holds;
    cleanup_guard_t nodes_guard{do_release_nodes};
    for (const auto &reg : registrations) {
        auto entered = std::make_shared<std::promise<void>> ();
        auto entered_future = entered->get_future ();
        node_holds.push_back (std::async (std::launch::async, [reg, entered, nodes_released] {
            reg->lane.run_sync ([&] {
                entered->set_value ();
                nodes_released.wait ();
            });
        }));
        ASSERT_EQ (std::future_status::ready, entered_future.wait_for (auto_connect_wait));
    }

    release_gate ();

    const auto disconnect_deadline = std::chrono::steady_clock::now () + auto_connect_wait;
    bool queued = false;
    while (std::chrono::steady_clock::now () < disconnect_deadline) {
        for (const auto &reg : registrations) {
            if (state_lane_test_access_t::pending_work (reg->lane) > 0u)
                queued = true;
        }
        if (queued)
            break;
        std::this_thread::yield ();
    }
    EXPECT_TRUE (queued);

    do_release_nodes ();
    for (auto &hold : node_holds)
        hold.get ();

    const auto terminal = shutdown.result_for (auto_connect_wait);
    ASSERT_TRUE (terminal && *terminal);
    host.join ();
    EXPECT_EQ (0, exit_code.load (std::memory_order_acquire));
}

TEST (AutoConnectSyncTest, StopAfterClosedLaneCompletesLoop)
{
    using namespace zlink::framework;
    using namespace zlink::framework::runtime;

    state_lane_t closed_lane (*infrastructure_executor ());
    production_auto_fixture_t fixture;
    auto target = auto_connect_access_t::peer_target ();
    unsigned sync_disconnects = 0;
    auto_connect_access_t::add_loop (
      fixture.service, [] (auto) { return task_t<void> (result_t<void>::success ()); },
      [&closed_lane] (auto) -> task_t<void> { co_await closed_lane.run_task ([] {}); },
      [&sync_disconnects] (const auto &) { ++sync_disconnects; });
    auto &loop = auto_connect_access_t::first_loop (fixture.service);
    loop.active[target.key] = target;

    closed_lane.close ();
    auto_connect_access_t::stop_source (fixture.service).request_stop ();

    auto pending = auto_connect_access_t::finish_loop (fixture.service,
                                                       task_t<void> (result_t<void>::success ()));
    const auto finished = pending.result_for (auto_connect_wait);
    ASSERT_TRUE (finished);
    EXPECT_TRUE (*finished);
    EXPECT_EQ (0u, sync_disconnects);
    EXPECT_EQ (1u, loop.active.size ());
    EXPECT_THROW (fixture.failures->rethrow_if_failed (), std::exception);
}

TEST (AutoConnectSyncTest, ReconcileStopAfterConnectDisconnectsAsync)
{
    using namespace zlink::framework;
    using namespace zlink::framework::runtime;

    production_auto_fixture_t fixture;
    auto disconnect_completion = std::make_shared<task_completion_source_t<void>> ();
    unsigned async_disconnects = 0;
    unsigned sync_disconnects = 0;
    auto_connect_access_t::add_loop (
      fixture.service,
      [&] (auto) {
          auto_connect_access_t::stop_source (fixture.service).request_stop ();
          return task_t<void> (result_t<void>::success ());
      },
      [&] (auto) {
          ++async_disconnects;
          return disconnect_completion->task ();
      },
      [&] (const auto &) { ++sync_disconnects; });

    auto &loop = auto_connect_access_t::first_loop (fixture.service);
    auto sources = std::make_shared<live_location_reader_t::mesh_sources_t> ();
    auto target = auto_connect_access_t::peer_target ();
    auto descriptor = std::make_shared<mesh_node_descriptor_t> ();
    descriptor->mesh_name = "l4-mesh";
    descriptor->rid = target.node_rid;
    descriptor->endpoint = target.endpoint;
    descriptor->owner_id = "remote-owner";
    descriptor->lease_generation = 1;
    descriptor->lifecycle_generation = 1;
    descriptor->state = framework_runtime_state_t::serving;
    sources->push_back ({*descriptor, std::chrono::steady_clock::now () + std::chrono::hours (1)});

    auto pending = auto_connect_access_t::reconcile (fixture.service, loop, sources);
    ASSERT_FALSE (pending.await_ready ());
    EXPECT_EQ (1u, async_disconnects);
    EXPECT_EQ (0u, sync_disconnects);

    disconnect_completion->complete (result_t<void>::success ());
    const auto finished = pending.result_for (auto_connect_wait);
    ASSERT_TRUE (finished);
    EXPECT_TRUE (*finished);
    EXPECT_TRUE (loop.active.empty ());
    EXPECT_EQ (0u, sync_disconnects);
}

TEST (AutoConnectSyncTest, StopAfterLaneClosesWhileDisconnectQueuedCompletesLoop)
{
    using namespace zlink::framework;
    using namespace zlink::framework::runtime;

    state_lane_t lane (*infrastructure_executor ());
    production_auto_fixture_t fixture;
    auto target = auto_connect_access_t::peer_target ();
    unsigned sync_disconnects = 0;
    auto_connect_access_t::add_loop (
      fixture.service, [] (auto) { return task_t<void> (result_t<void>::success ()); },
      [&lane] (auto) -> task_t<void> { co_await lane.run_task ([] {}); },
      [&sync_disconnects] (const auto &) { ++sync_disconnects; });
    auto &loop = auto_connect_access_t::first_loop (fixture.service);
    loop.active[target.key] = target;

    std::promise<void> entered, release;
    auto released = release.get_future ().share ();
    bool released_set = false;
    auto do_release = [&] {
        if (!released_set) {
            released_set = true;
            release.set_value ();
        }
    };
    std::future<void> hold;
    struct guard_t
    {
        std::function<void ()> fn;
        ~guard_t () { fn (); }
    } release_guard{do_release};

    hold = std::async (std::launch::async, [&] {
        lane.run_sync ([&] {
            entered.set_value ();
            released.wait ();
        });
    });
    ASSERT_EQ (std::future_status::ready, entered.get_future ().wait_for (auto_connect_wait));

    auto_connect_access_t::stop_source (fixture.service).request_stop ();
    auto pending = auto_connect_access_t::finish_loop (fixture.service,
                                                       task_t<void> (result_t<void>::success ()));
    const auto queue_deadline = std::chrono::steady_clock::now () + auto_connect_wait;
    while (state_lane_test_access_t::pending_work (lane) == 0u
           && std::chrono::steady_clock::now () < queue_deadline)
        std::this_thread::yield ();
    ASSERT_GT (state_lane_test_access_t::pending_work (lane), 0u);

    auto closing = lane.close_async ();
    ASSERT_TRUE (lane.closed ());
    do_release ();
    hold.get ();
    const auto closed = closing.result_for (auto_connect_wait);
    ASSERT_TRUE (closed && *closed);

    const auto finished = pending.result_for (auto_connect_wait);
    ASSERT_TRUE (finished);
    EXPECT_TRUE (*finished);
    EXPECT_EQ (0u, sync_disconnects);
    EXPECT_TRUE (loop.active.empty ());
}

TEST (AutoConnectSyncTest, ReconcileStopAfterConnectRetainsActiveOnDisconnectFailure)
{
    using namespace zlink::framework;
    using namespace zlink::framework::runtime;

    production_auto_fixture_t fixture;
    unsigned sync_disconnects = 0;
    auto_connect_access_t::add_loop (
      fixture.service,
      [&] (auto) {
          auto_connect_access_t::stop_source (fixture.service).request_stop ();
          return task_t<void> (result_t<void>::success ());
      },
      [] (auto) -> task_t<void> { throw std::runtime_error ("injected disconnect failure"); },
      [&] (const auto &) { ++sync_disconnects; });

    auto &loop = auto_connect_access_t::first_loop (fixture.service);
    auto sources = std::make_shared<live_location_reader_t::mesh_sources_t> ();
    auto target = auto_connect_access_t::peer_target ();
    auto descriptor = std::make_shared<mesh_node_descriptor_t> ();
    descriptor->mesh_name = "l4-mesh";
    descriptor->rid = target.node_rid;
    descriptor->endpoint = target.endpoint;
    descriptor->owner_id = "remote-owner";
    descriptor->lease_generation = 1;
    descriptor->lifecycle_generation = 1;
    descriptor->state = framework_runtime_state_t::serving;
    sources->push_back ({*descriptor, std::chrono::steady_clock::now () + std::chrono::hours (1)});

    auto pending = auto_connect_access_t::reconcile (fixture.service, loop, sources);
    const auto finished = pending.result_for (auto_connect_wait);
    ASSERT_TRUE (finished);
    EXPECT_TRUE (*finished);
    EXPECT_EQ (0u, sync_disconnects);
    EXPECT_EQ (1u, loop.active.size ());
    EXPECT_THROW (fixture.failures->rethrow_if_failed (), std::exception);
}
