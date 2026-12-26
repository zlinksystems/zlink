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
#include <zlink/Contracts/Eventing/events.hpp>
#include <zlink/Contracts/Eventing/monitor.hpp>
#include <zlink/Contracts/Eventing/poll_event.hpp>
#include <zlink/Contracts/Eventing/poller.hpp>
#include <zlink/Contracts/Messaging/received.hpp>
#include <zlink/Contracts/Sockets/results.hpp>
#include <zlink/Contracts/Sockets/routed_socket_contracts.hpp>
#include <zlink/framework/contracts/configuration/app.hpp>

#include <gtest/gtest.h>

#include <algorithm>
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

bool wait_for_mesh_linger_monitor_event (zlink::socket_monitor_t &monitor,
                                         zlink::monitor_event expected,
                                         std::chrono::milliseconds timeout)
{
    zlink::poller_t poller;
    poller.add (monitor, zlink::poll_event_flag_t::pollin, 1);
    const auto deadline = std::chrono::steady_clock::now () + timeout;
    while (std::chrono::steady_clock::now () < deadline) {
        const auto remaining = std::chrono::duration_cast<std::chrono::milliseconds> (
          std::max (std::chrono::steady_clock::duration::zero (),
                    deadline - std::chrono::steady_clock::now ()));
        zlink::poll_event_t ready;
        if (poller.wait (&ready, 1, remaining) != 1)
            continue;
        const auto event = monitor.recv (zlink::recv_flags_t::dontwait);
        if (event && event->event == expected)
            return true;
    }
    return false;
}

bool finish_mesh_linger_host (std::thread &host,
                              fw::app_t &app,
                              const std::atomic_bool &exited,
                              std::chrono::milliseconds timeout)
{
    const auto wait_exit = [&exited] (std::chrono::milliseconds limit) {
        const auto deadline = std::chrono::steady_clock::now () + limit;
        while (!exited.load (std::memory_order_acquire)
               && std::chrono::steady_clock::now () < deadline)
            std::this_thread::sleep_for (1ms);
        return exited.load (std::memory_order_acquire);
    };
    if (wait_exit (timeout)) {
        host.join ();
        return true;
    }
    (void) app.shutdown (0ms).result_for (timeout);
    if (wait_exit (timeout)) {
        host.join ();
        return true;
    }
    return false;
}

struct reconcile_probe_result_t
{
    std::size_t disconnects = 0;
    std::size_t active_count = 0;
};

fw::mesh_node_descriptor_t make_auto_connect_descriptor (const std::string &rid,
                                                         std::uint64_t generation)
{
    fw::mesh_node_descriptor_t descriptor;
    descriptor.mesh_name = "ordered-mesh";
    descriptor.rid = zlink::routing_id_t::from (rid);
    descriptor.endpoint = "inproc://l4-peer";
    descriptor.owner_id = "remote-owner";
    descriptor.lease_generation = 1;
    descriptor.lifecycle_generation = generation;
    descriptor.state = fw::framework_runtime_state_t::serving;
    return descriptor;
}

rt::location_auto_connect_test_access_t::target_t
make_auto_connect_target (const fw::mesh_node_descriptor_t &descriptor)
{
    rt::location_auto_connect_test_access_t::target_t target;
    target.key = descriptor.rid.to_hex ();
    target.node_rid = descriptor.rid;
    target.endpoint = descriptor.endpoint;
    target.original = std::make_shared<const fw::mesh_node_descriptor_t> (descriptor);
    target.lifecycle_generation = descriptor.lifecycle_generation;
    target.security_identity = "default";
    return target;
}

reconcile_probe_result_t run_auto_connect_reconcile (
  std::optional<std::chrono::steady_clock::time_point> deadline, bool force, bool replace)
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
    auto &loop = rt::location_auto_connect_test_access_t::first_loop (service);
    const auto initial = make_auto_connect_descriptor ("remote", 1);
    loop.active.emplace (initial.rid.to_hex (), make_auto_connect_target (initial));
    if (deadline)
        service.begin_drain (*deadline);
    if (force)
        service.force_close_sessions ();
    auto sources = std::make_shared<rt::live_location_reader_t::mesh_sources_t> ();
    if (replace)
        sources->push_back (
          {make_auto_connect_descriptor ("remote", 2), std::chrono::steady_clock::now () + 60s});
    rt::location_auto_connect_test_access_t::reconcile (service, loop, sources).result ().value ();
    return {disconnects, loop.active.size ()};
}

std::size_t
prime_unresponsive_peer_queue (rt::mesh::raw_mesh_node_owner_t &owner,
                               zlink::router_socket_t &peer_router,
                               const std::string &peer_endpoint,
                               std::vector<fw::task_t<zlink::submit_result_t>> &pending_sends)
{
    const auto peer_rid = zlink::routing_id_t::from ("silent-peer");
    const auto peer_rid_bytes = peer_rid.to_bytes ();
    auto peer_descriptor = owner.topology ().local_descriptor ();
    peer_descriptor.node_routing_id = peer_rid_bytes;
    peer_descriptor.advertised_endpoint = peer_endpoint;
    peer_descriptor.state = rt::mesh::service_node_state_t::serving;

    {
        auto sender_monitor = rt::mesh::raw_mesh_node_owner_test_access_t::monitor (owner);
        auto peer_monitor = peer_router.monitor_open (zlink::monitor_event::connection_ready);
        if (!owner.connect_peer (peer_endpoint, peer_descriptor)) {
            ADD_FAILURE () << "connect_peer returned false";
            return 0;
        }
        if (!wait_for_mesh_linger_monitor_event (sender_monitor,
                                                 zlink::monitor_event::connection_ready, 5s)) {
            ADD_FAILURE () << "sender did not observe connection_ready";
            return 0;
        }
        if (!wait_for_mesh_linger_monitor_event (peer_monitor,
                                                 zlink::monitor_event::connection_ready, 5s)) {
            ADD_FAILURE () << "peer did not observe connection_ready";
            return 0;
        }
    }

    if (owner.admit_peer (peer_descriptor, {1},
                          rt::mesh::service_liveness_registry_t::clock_t::now ())
        != rt::mesh::peer_admission_result_t::admitted) {
        ADD_FAILURE () << "admit_peer did not admit silent peer";
        return 0;
    }

    const rt::mesh::protocol::application_payload_t hello{
      "LingerHello", "application/json", {'h', 'e', 'l', 'l', 'o'}};
    const auto hello_result = owner.send_to_node_result (peer_rid_bytes, hello).result_for (2s);
    if (!hello_result || !*hello_result || hello_result->value () != zlink::submit_result_t::ok) {
        ADD_FAILURE () << "hello send was not accepted by Core";
        return 0;
    }
    peer_router.options ().recv_timeout (2s);
    zlink::received_t received;
    if (peer_router.recv (received) != 0) {
        ADD_FAILURE () << "peer did not receive initial hello";
        return 0;
    }
    if (!received.routing_id ()
        || received.routing_id ()->to_bytes ()
             != zlink::routing_id_t::from ("sender").to_bytes ()) {
        ADD_FAILURE () << "hello arrived from unexpected routing id";
        received.close ();
        return 0;
    }
    received.close ();

    // Stop reading on the peer so subsequent accepted sends remain queued in Core.
    peer_router.set_receive_flow_state (zlink::receive_flow_state_t::paused);

    const auto pending_before = owner.pending_operation_count ();
    const rt::mesh::protocol::application_payload_t payload{
      "LingerPressure", "application/json", std::vector<std::uint8_t> (64u * 1024u, 0x5a)};
    std::size_t accepted = 0;
    for (std::size_t index = 0; index < 8; ++index) {
        auto send = owner.send_to_node_result (peer_rid_bytes, payload);
        if (owner.pending_operation_count () > pending_before) {
            pending_sends.push_back (std::move (send));
            break;
        }
        const auto settled = send.result_for (200ms);
        if (!settled || !*settled) {
            pending_sends.push_back (std::move (send));
            break;
        }
        if (settled->value () != zlink::submit_result_t::ok)
            break;
        ++accepted;
    }
    return accepted;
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

    for (const bool replace : {false, true}) {
        SCOPED_TRACE (replace ? "replace" : "remove");
        const auto running = run_auto_connect_reconcile (std::nullopt, false, replace);
        EXPECT_EQ (1u, running.disconnects);
        EXPECT_EQ (0u, running.active_count);

        const auto draining =
          run_auto_connect_reconcile (std::chrono::steady_clock::now () + 60s, false, replace);
        EXPECT_EQ (0u, draining.disconnects);
        EXPECT_EQ (0u, draining.active_count);

        const auto forced =
          run_auto_connect_reconcile (std::chrono::steady_clock::now () + 60s, true, replace);
        EXPECT_EQ (1u, forced.disconnects);
        EXPECT_EQ (0u, forced.active_count);

        const auto expired =
          run_auto_connect_reconcile (std::chrono::steady_clock::now () - 1ms, false, replace);
        EXPECT_EQ (1u, expired.disconnects);
        EXPECT_EQ (0u, expired.active_count);
    }

    // Drain beginning while connect() is pending must also suppress a subsequent
    // replacement disconnect before stop() is requested.
    auto builder = fw::test::runtime_failure_builder ();
    fw::handler_registry_t handlers;
    fw::serializer_registry_t serializers;
    auto failures = std::make_shared<rt::runtime_failure_collector_t> ();
    rt::location_auto_connect_host_service_t service (
      failures, builder.message_bus (), std::vector<fw::channel_snapshot_t>{}, handlers,
      serializers, [] { return fw::framework_runtime_state_t::serving; });
    std::size_t disconnects = 0;
    rt::location_auto_connect_test_access_t::add_test_loop (
      service,
      [&service] (std::string rid) {
          if (rid == "remote-a")
              service.begin_drain (std::chrono::steady_clock::now () + 60s);
      },
      [&disconnects] { ++disconnects; });
    auto &loop = rt::location_auto_connect_test_access_t::first_loop (service);
    const auto old_b = make_auto_connect_descriptor ("remote-b", 1);
    loop.active.emplace (old_b.rid.to_hex (), make_auto_connect_target (old_b));
    auto sources = std::make_shared<rt::live_location_reader_t::mesh_sources_t> ();
    sources->push_back (
      {make_auto_connect_descriptor ("remote-a", 1), std::chrono::steady_clock::now () + 60s});
    sources->push_back (
      {make_auto_connect_descriptor ("remote-b", 2), std::chrono::steady_clock::now () + 60s});
    rt::location_auto_connect_test_access_t::reconcile (service, loop, sources).result ().value ();
    EXPECT_EQ (0u, disconnects);
    EXPECT_FALSE (loop.active.contains (old_b.rid.to_hex ()));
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

    EXPECT_EQ (1000ms, observe_close (std::chrono::steady_clock::now () + 60s, false));
    const auto late = observe_close (std::chrono::steady_clock::now () + 400ms, false);
    EXPECT_GT (late, 0ms);
    EXPECT_LE (late, 400ms);
    EXPECT_EQ (0ms, observe_close (std::chrono::steady_clock::now () + 500us, false));
    EXPECT_EQ (0ms, observe_close (std::chrono::steady_clock::now () - 1ms, false));
    EXPECT_EQ (0ms, observe_close (std::chrono::steady_clock::now () + 60s, true));
    EXPECT_EQ (0ms, observe_close (std::nullopt, false));

    rt::mesh::raw_mesh_node_owner_t failed (
      make_owner_options ("linger-fail", "fail-node", "tcp://invalid-endpoint"));
    EXPECT_THROW (failed.start (), std::exception);
    EXPECT_FALSE (failed.started ());
    failed.close (std::chrono::steady_clock::now () + 60s);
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
    peer_context.options ().auto_hwm_enabled (false);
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
    state->core_context->options ().auto_hwm_enabled (false);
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

    std::atomic_bool host_exited{false};
    int exit_code = -1;
    std::thread host ([&] {
        exit_code = app.run (0, nullptr);
        host_exited.store (true, std::memory_order_release);
    });
    wait_until_ready (app, 5s);
    auto &owner = node->native_node ().transport ();
#ifdef ZLINK_FRAMEWORK_TEST_CREATION_PROBE
    rt::mesh::raw_mesh_node_owner_test_access_t::set_before_router_close (
      owner, [&at_close] (const zlink::router_socket_t &router) {
          at_close = router.options ().linger ();
      });
#endif
    std::vector<fw::task_t<zlink::submit_result_t>> pending_sends;
    const auto accepted =
      prime_unresponsive_peer_queue (owner, peer_router, peer_endpoint, pending_sends);
    const auto started = std::chrono::steady_clock::now ();
    auto shutdown = app.shutdown (2500ms);
    const auto terminal = shutdown.result_for (5s);
    const auto elapsed = std::chrono::steady_clock::now () - started;
    const bool joined = finish_mesh_linger_host (host, app, host_exited, 5s);

    ASSERT_TRUE (joined);
    ASSERT_GT (accepted, 0u);
    ASSERT_TRUE (pending_sends.empty ());
    ASSERT_TRUE (terminal && *terminal);
    EXPECT_EQ (fw::termination_outcome_t::stopped, terminal->value ().outcome);
    EXPECT_EQ (fw::termination_reason_t::none, terminal->value ().reason);
    EXPECT_LT (elapsed, 2500ms);
#ifdef ZLINK_FRAMEWORK_TEST_CREATION_PROBE
    EXPECT_GT (at_close, 0ms);
    EXPECT_LE (at_close, 1000ms);
    EXPECT_EQ (0u, rt::mesh::raw_mesh_node_owner_test_access_t::peer_disconnect_calls (owner));
#endif
    EXPECT_EQ (0, exit_code);
}

TEST (MeshRouterShutdownLinger, TwoHostForcedStopDoesNotWaitForLinger)
{
    zlink::context_t peer_context;
    peer_context.options ().auto_hwm_enabled (false);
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
    state->core_context->options ().auto_hwm_enabled (false);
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

    std::atomic_bool host_exited{false};
    int exit_code = -1;
    std::thread host ([&] {
        exit_code = app.run (0, nullptr);
        host_exited.store (true, std::memory_order_release);
    });
    wait_until_ready (app, 5s);
    auto &owner = node->native_node ().transport ();
#ifdef ZLINK_FRAMEWORK_TEST_CREATION_PROBE
    rt::mesh::raw_mesh_node_owner_test_access_t::set_before_router_close (
      owner, [&at_close] (const zlink::router_socket_t &router) {
          at_close = router.options ().linger ();
      });
#endif
    std::vector<fw::task_t<zlink::submit_result_t>> pending_sends;
    const auto accepted =
      prime_unresponsive_peer_queue (owner, peer_router, peer_endpoint, pending_sends);
    const auto started = std::chrono::steady_clock::now ();
    auto shutdown = app.shutdown (10s);
    const auto terminal = shutdown.result_for (5s);
    const auto elapsed = std::chrono::steady_clock::now () - started;
    const bool joined = finish_mesh_linger_host (host, app, host_exited, 5s);

    ASSERT_TRUE (joined);
    ASSERT_GT (accepted, 0u);
    ASSERT_TRUE (pending_sends.empty ());
    ASSERT_TRUE (terminal && *terminal);
    EXPECT_EQ (fw::termination_outcome_t::force_stopped, terminal->value ().outcome);
    EXPECT_LT (elapsed, 950ms);
#ifdef ZLINK_FRAMEWORK_TEST_CREATION_PROBE
    EXPECT_EQ (0ms, at_close);
#endif
    (void) exit_code;
}
} // namespace
