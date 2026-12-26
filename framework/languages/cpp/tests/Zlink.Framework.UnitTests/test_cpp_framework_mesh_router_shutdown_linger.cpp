/* SPDX-License-Identifier: Elastic-2.0 */

#include "../support/location_auto_connect_test_access.hpp"
#include "../support/raw_mesh_node_owner_test_access.hpp"
#include "../support/runtime_failure_fixture.hpp"
#include "runtime/host/hosted_service_lifecycle.hpp"
#include "runtime/locations/location_auto_connect_host_service.hpp"
#include "runtime/mesh/mesh_node_host_service.hpp"
#include "runtime/mesh/mesh_node_runtime.hpp"
#include "runtime/mesh/raw_mesh_node_owner.hpp"
#include "runtime/shutdown_linger.hpp"

#include <zlink/Contracts/Core/byte_count.hpp>
#include <zlink/Contracts/Core/context.hpp>
#include <zlink/Contracts/Core/routing_id.hpp>
#include <zlink/Contracts/Sockets/routed_socket_contracts.hpp>
#include <zlink/framework/contracts/configuration/app.hpp>

#include <gtest/gtest.h>

#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <optional>
#include <stdexcept>
#include <string>
#include <thread>
#include <utility>
#include <vector>

namespace
{
namespace fw = zlink::framework;
namespace rt = zlink::framework::runtime;
using namespace std::chrono_literals;

class force_stop_service_t final : public fw::hosted_service_t,
                                   public rt::hosted_service_lifecycle_t
{
  public:
    fw::task_t<void> start (fw::service_provider_t &) override
    {
        return fw::task_t<void> (fw::result_t<void>::success ());
    }

    bool wait_for_accepted_callbacks_until (std::chrono::steady_clock::time_point) noexcept override
    {
        // First call forces teardown_failed while time still remains until the deadline;
        // subsequent calls return true so the forced-stop cleanup pass exits immediately.
        return _calls.fetch_add (1, std::memory_order_acq_rel) > 0;
    }

  private:
    std::atomic_int _calls{0};
};

rt::mesh::raw_mesh_node_options_t make_owner_options (const std::string &mesh_name,
                                                      const std::string &rid,
                                                      const std::string &endpoint)
{
    rt::mesh::raw_mesh_node_options_t options;
    options.descriptor.mesh_name = mesh_name;
    options.descriptor.node_routing_id = zlink::routing_id_t::from (rid).to_bytes ();
    options.descriptor.lifecycle_generation = 1;
    options.descriptor.advertised_endpoint = endpoint;
    options.runtime_failures = std::make_shared<rt::runtime_failure_collector_t> ();
    return options;
}

std::size_t run_auto_connect_stop (std::optional<std::chrono::steady_clock::time_point> deadline,
                                   bool force)
{
    auto builder = fw::test::runtime_failure_builder ();
    fw::handler_registry_t handlers;
    fw::serializer_registry_t serializers;
    auto failures = std::make_shared<rt::runtime_failure_collector_t> ();
    rt::location_auto_connect_host_service_t service (
      failures, builder.message_bus (), std::vector<fw::channel_snapshot_t>{}, handlers,
      serializers, [] { return fw::framework_runtime_state_t::serving; });
    std::size_t disconnects = 0;
    rt::location_auto_connect_test_access_t::add_test_loop (
      service, [] (std::string) {}, [&disconnects] { ++disconnects; });
    rt::location_auto_connect_test_access_t::first_loop (service).active.emplace (
      "remote", rt::location_auto_connect_test_access_t::peer_target ());
    if (deadline)
        service.begin_drain (*deadline);
    if (force)
        service.force_close_sessions ();
    service.stop ();
    return disconnects;
}

void wait_until_ready (fw::app_t &app, std::chrono::milliseconds timeout)
{
    const auto deadline = std::chrono::steady_clock::now () + timeout;
    while (!app.is_ready () && std::chrono::steady_clock::now () < deadline)
        std::this_thread::yield ();
    ASSERT_TRUE (app.is_ready ());
}

TEST (MeshRouterShutdownLinger, ApplyShutdownLingerFloorsSubMillisecondAndCapsAtLimit)
{
    zlink::context_t context;
    zlink::router_socket_t router (context);

    rt::apply_shutdown_linger (router, std::chrono::steady_clock::now () + 500us, 1s);
    EXPECT_EQ (0ms, router.options ().linger ());

    rt::apply_shutdown_linger (router, std::chrono::steady_clock::now () + 60s, 1s);
    EXPECT_EQ (1000ms, router.options ().linger ());

    rt::apply_shutdown_linger (router, std::chrono::steady_clock::now () + 400ms, 1s);
    const auto late = router.options ().linger ();
    EXPECT_GT (late, 0ms);
    EXPECT_LE (late, 400ms);

    rt::apply_shutdown_linger (router, std::chrono::steady_clock::now () - 1ms, 1s);
    EXPECT_EQ (0ms, router.options ().linger ());

    rt::apply_shutdown_linger (router, std::nullopt, 1s);
    EXPECT_EQ (0ms, router.options ().linger ());
}

TEST (MeshRouterShutdownLinger, GracefulAutoConnectStopSkipsPerPeerDisconnect)
{
    const auto now = std::chrono::steady_clock::now ();
    EXPECT_EQ (0u, run_auto_connect_stop (now + 60s, false));
    EXPECT_EQ (1u, run_auto_connect_stop (now + 60s, true));
    EXPECT_EQ (1u, run_auto_connect_stop (now - 1ms, false));
    EXPECT_EQ (1u, run_auto_connect_stop (std::nullopt, false));
}

#ifdef ZLINK_FRAMEWORK_TEST_CREATION_PROBE
TEST (MeshRouterShutdownLinger, OwnerCloseSetsLingerPerSpecTable)
{
    using access_t = rt::mesh::raw_mesh_node_owner_test_access_t;
    const auto observe_close = [] (std::optional<std::chrono::steady_clock::time_point> deadline,
                                   bool force) {
        rt::mesh::raw_mesh_node_owner_t owner (
          make_owner_options ("linger-mesh", "node-a", "tcp://127.0.0.1:0"));
        owner.start ();
        EXPECT_EQ (0ms, access_t::router_linger (owner));
        std::chrono::milliseconds at_close{-1};
        access_t::set_before_router_close (owner,
                                           [&at_close] (const zlink::router_socket_t &router) {
                                               at_close = router.options ().linger ();
                                           });
        if (force) {
            owner.disable_shutdown_linger ();
            EXPECT_EQ (0ms, access_t::router_linger (owner));
        }
        owner.close (deadline);
        EXPECT_EQ (0u, access_t::peer_disconnect_calls (owner));
        return at_close;
    };

    const auto now = std::chrono::steady_clock::now ();
    EXPECT_EQ (1000ms, observe_close (now + 60s, false));
    const auto late = observe_close (now + 400ms, false);
    EXPECT_GT (late, 0ms);
    EXPECT_LE (late, 400ms);
    EXPECT_EQ (0ms, observe_close (now + 500us, false));
    EXPECT_EQ (0ms, observe_close (now - 1ms, false));
    EXPECT_EQ (0ms, observe_close (now + 60s, true));
    EXPECT_EQ (0ms, observe_close (std::nullopt, false));

    rt::mesh::raw_mesh_node_owner_t failed (
      make_owner_options ("linger-fail", "fail-node", "tcp://invalid-endpoint"));
    EXPECT_THROW (failed.start (), std::exception);
    EXPECT_FALSE (failed.started ());
    failed.close (now + 60s);
    EXPECT_EQ (0u, access_t::peer_disconnect_calls (failed));
}

TEST (MeshRouterShutdownLinger, HostServicePropagatesDrainDeadlineAndForceStop)
{
    using access_t = rt::mesh::raw_mesh_node_owner_test_access_t;
    const auto run_service = [] (bool force) {
        auto state =
          fw::test::runtime_failure_fixture<fw::detail::mesh_node_builder_state_t> ("linger-mesh");
        state->routing_id = zlink::routing_id_t::from ("local");
        state->core_context = std::make_shared<zlink::context_t> ();
        fw::serializer_registry_t serializers;
        auto failures = std::make_shared<rt::runtime_failure_collector_t> ();
        rt::mesh_node_host_service_t service (failures, {state}, serializers);
        auto node = service.nodes ().front ();
        node->start ().result ().value ();
        auto &owner = node->native_node ().transport ();
        EXPECT_EQ (0ms, access_t::router_linger (owner));
        std::chrono::milliseconds at_close{-1};
        access_t::set_before_router_close (owner,
                                           [&at_close] (const zlink::router_socket_t &router) {
                                               at_close = router.options ().linger ();
                                           });
        service.begin_drain (std::chrono::steady_clock::now () + 60s);
        if (force) {
            service.force_close_sessions ();
            EXPECT_EQ (0ms, access_t::router_linger (owner));
        }
        service.stop ();
        EXPECT_EQ (0u, access_t::peer_disconnect_calls (owner));
        return at_close;
    };

    EXPECT_EQ (1000ms, run_service (false));
    EXPECT_EQ (0ms, run_service (true));
}
#endif

TEST (MeshRouterShutdownLinger, TwoHostUnresponsivePeerStopsWithinDeadline)
{
    zlink::context_t peer_context;
    zlink::router_socket_t peer_router (peer_context);
    peer_router.set_routing_id (zlink::routing_id_t::from ("silent-peer"));
    peer_router.options ().linger (0ms);
    peer_router.options ().recv_hwm (zlink::byte_count_t::bytes (64));
    peer_router.bind ("tcp://127.0.0.1:0");
    const auto peer_endpoint = peer_router.options ().last_endpoint ();

    auto state =
      fw::test::runtime_failure_fixture<fw::detail::mesh_node_builder_state_t> ("linger-mesh");
    state->routing_id = zlink::routing_id_t::from ("sender");
    state->core_context = std::make_shared<zlink::context_t> ();
    fw::serializer_registry_t serializers;
    auto app = fw::app_t::create ();
    auto mesh = std::make_unique<rt::mesh_node_host_service_t> (
      std::make_shared<rt::runtime_failure_collector_t> (),
      std::vector<std::shared_ptr<fw::detail::mesh_node_builder_state_t>>{state}, serializers);
    auto node = mesh->nodes ().front ();
    app.add_hosted_service (std::move (mesh));

    int exit_code = -1;
    std::thread host ([&] { exit_code = app.run (0, nullptr); });
    wait_until_ready (app, 5s);
    node->native_node ().transport ().connect_peer (peer_endpoint);

    const auto started = std::chrono::steady_clock::now ();
    auto shutdown = app.shutdown (2500ms);
    const auto terminal = shutdown.result_for (5s);
    const auto elapsed = std::chrono::steady_clock::now () - started;
    host.join ();

    ASSERT_TRUE (terminal && *terminal);
    EXPECT_EQ (fw::termination_outcome_t::stopped, terminal->value ().outcome);
    EXPECT_EQ (fw::termination_reason_t::none, terminal->value ().reason);
    EXPECT_LT (elapsed, 2500ms);
    EXPECT_EQ (0, exit_code);
}

TEST (MeshRouterShutdownLinger, TwoHostForcedStopDoesNotWaitForLinger)
{
    zlink::context_t peer_context;
    zlink::router_socket_t peer_router (peer_context);
    peer_router.set_routing_id (zlink::routing_id_t::from ("silent-peer"));
    peer_router.options ().linger (0ms);
    peer_router.options ().recv_hwm (zlink::byte_count_t::bytes (64));
    peer_router.bind ("tcp://127.0.0.1:0");
    const auto peer_endpoint = peer_router.options ().last_endpoint ();

    auto state =
      fw::test::runtime_failure_fixture<fw::detail::mesh_node_builder_state_t> ("linger-mesh");
    state->routing_id = zlink::routing_id_t::from ("sender");
    state->core_context = std::make_shared<zlink::context_t> ();
    fw::serializer_registry_t serializers;
    auto app = fw::app_t::create ();
    auto mesh = std::make_unique<rt::mesh_node_host_service_t> (
      std::make_shared<rt::runtime_failure_collector_t> (),
      std::vector<std::shared_ptr<fw::detail::mesh_node_builder_state_t>>{state}, serializers);
    auto node = mesh->nodes ().front ();
#ifdef ZLINK_FRAMEWORK_TEST_CREATION_PROBE
    std::chrono::milliseconds at_close{-1};
#endif
    app.add_hosted_service (std::move (mesh));
    app.add_hosted_service (std::make_unique<force_stop_service_t> ());

    int exit_code = -1;
    std::thread host ([&] { exit_code = app.run (0, nullptr); });
    wait_until_ready (app, 5s);
    auto &owner = node->native_node ().transport ();
#ifdef ZLINK_FRAMEWORK_TEST_CREATION_PROBE
    rt::mesh::raw_mesh_node_owner_test_access_t::set_before_router_close (
      owner, [&at_close] (const zlink::router_socket_t &router) {
          at_close = router.options ().linger ();
      });
#endif
    owner.connect_peer (peer_endpoint);

    const auto started = std::chrono::steady_clock::now ();
    auto shutdown = app.shutdown (10s);
    const auto terminal = shutdown.result_for (5s);
    const auto elapsed = std::chrono::steady_clock::now () - started;
    host.join ();

    ASSERT_TRUE (terminal && *terminal);
    EXPECT_EQ (fw::termination_outcome_t::force_stopped, terminal->value ().outcome);
    EXPECT_LT (elapsed, 950ms);
#ifdef ZLINK_FRAMEWORK_TEST_CREATION_PROBE
    EXPECT_EQ (0ms, at_close);
#endif
    (void) exit_code;
}
} // namespace
