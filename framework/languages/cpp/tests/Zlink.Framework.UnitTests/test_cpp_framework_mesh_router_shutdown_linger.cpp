/* SPDX-License-Identifier: Elastic-2.0 */

#include "../support/location_auto_connect_test_access.hpp"
#include "../support/raw_mesh_node_owner_test_access.hpp"
#include "../support/runtime_failure_fixture.hpp"
#include "runtime/host/hosted_service_lifecycle.hpp"
#include "runtime/locations/in_memory_location_store.hpp"
#include "runtime/locations/location_auto_connect_host_service.hpp"
#include "runtime/mesh/mesh_node_host_service.hpp"
#include "runtime/mesh/mesh_node_runtime.hpp"
#include "runtime/mesh/raw_mesh_node_owner.hpp"
#include "runtime/protocol/record_envelope.hpp"
#include "runtime/protocol/service_record_codec.hpp"
#include "runtime/shutdown_linger.hpp"
#include "runtime/spots/spot_runtime.hpp"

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
#include <string_view>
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

    void stop () noexcept override {}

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
    options.descriptor.descriptor_revision = 1;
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

struct mesh_linger_host_state_t
{
    std::shared_ptr<fw::detail::mesh_node_builder_state_t> node_state;
    std::shared_ptr<rt::runtime_failure_collector_t> failures;
    fw::serializer_registry_t serializers;
    fw::app_t app;
    std::shared_ptr<fw::detail::mesh_node_runtime_t> node;
    std::atomic_bool exited{false};
    std::atomic_int exit_code{-1};

    explicit mesh_linger_host_state_t (bool add_force_stop_service) :
        node_state (
          fw::test::runtime_failure_fixture<fw::detail::mesh_node_builder_state_t> ("linger-mesh")),
        failures (std::make_shared<rt::runtime_failure_collector_t> ()),
        app (fw::app_t::create ())
    {
        node_state->routing_id = zlink::routing_id_t::from ("sender");
        node_state->core_context = std::make_shared<zlink::context_t> ();
        node_state->core_context->options ().auto_hwm_enabled (false);
        auto mesh = std::make_unique<rt::mesh_node_host_service_t> (
          failures, std::vector<std::shared_ptr<fw::detail::mesh_node_builder_state_t>>{node_state},
          serializers);
        node = mesh->nodes ().front ();
        app.add_hosted_service (std::move (mesh));
        if (add_force_stop_service)
            app.add_hosted_service (std::make_unique<force_stop_service_t> ());
    }
};

struct scoped_mesh_linger_host_t;

bool finish_mesh_linger_host (scoped_mesh_linger_host_t &host, std::chrono::milliseconds timeout);

struct scoped_mesh_linger_host_t
{
    std::shared_ptr<mesh_linger_host_state_t> state;
    std::thread thread;

    explicit scoped_mesh_linger_host_t (bool add_force_stop_service) :
        state (std::make_shared<mesh_linger_host_state_t> (add_force_stop_service)),
        thread ([state = state] {
            const int code = state->app.run (0, nullptr);
            state->exit_code.store (code, std::memory_order_release);
            state->exited.store (true, std::memory_order_release);
        })
    {
    }

    ~scoped_mesh_linger_host_t ()
    {
        if (thread.joinable ())
            (void) finish_mesh_linger_host (*this, 1s);
    }

    scoped_mesh_linger_host_t (const scoped_mesh_linger_host_t &) = delete;
    scoped_mesh_linger_host_t &operator= (const scoped_mesh_linger_host_t &) = delete;
};

bool wait_for_host_exit (const mesh_linger_host_state_t &state, std::chrono::milliseconds timeout)
{
    const auto deadline = std::chrono::steady_clock::now () + timeout;
    while (!state.exited.load (std::memory_order_acquire)
           && std::chrono::steady_clock::now () < deadline)
        std::this_thread::sleep_for (1ms);
    return state.exited.load (std::memory_order_acquire);
}

bool finish_mesh_linger_host (scoped_mesh_linger_host_t &host, std::chrono::milliseconds timeout)
{
    if (!host.thread.joinable ())
        return host.state->exited.load (std::memory_order_acquire);
    const bool exited =
      wait_for_host_exit (*host.state, timeout)
      || ((void) host.state->app.shutdown (std::max (1ms, timeout)).result_for (timeout),
          wait_for_host_exit (*host.state, timeout));
    if (exited) {
        host.thread.join ();
        return true;
    }
    // state is owned by shared_ptr with no stack references, so detaching on
    // shutdown timeout avoids std::terminate without creating dangling access.
    host.thread.detach ();
    return false;
}

struct reconcile_probe_result_t
{
    std::size_t disconnects = 0;
    std::size_t active_count = 0;
};

fw::mesh_node_descriptor_t
make_auto_connect_descriptor (const std::string &rid,
                              std::uint64_t generation,
                              const std::string &endpoint = "inproc://l4-peer",
                              const std::string &mesh_name = "ordered-mesh")
{
    fw::mesh_node_descriptor_t descriptor;
    descriptor.mesh_name = mesh_name;
    descriptor.rid = zlink::routing_id_t::from (rid);
    descriptor.endpoint = endpoint;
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

reconcile_probe_result_t
run_auto_connect_reconcile (std::optional<std::chrono::steady_clock::time_point> deadline,
                            bool force,
                            bool replace,
                            bool retry = false)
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
      service, [] (std::string) {},
      [&disconnects, retry] {
          if (++disconnects == 1 && retry)
              throw std::runtime_error ("disconnect");
      });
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
    if (retry) {
        rt::location_auto_connect_test_access_t::reconcile (service, loop, sources)
          .result ()
          .value ();
        EXPECT_EQ (1u, loop.active.size ());
        EXPECT_FALSE (loop.recovering_from_store_failure);
    }
    rt::location_auto_connect_test_access_t::reconcile (service, loop, sources).result ().value ();
    return {disconnects, loop.active.size ()};
}

bool is_linger_hello_record (const zlink::received_t &received)
{
    if (!received.routing_id ()
        || received.routing_id ()->to_bytes () != zlink::routing_id_t::from ("sender").to_bytes ())
        return false;
    if (received.parts ().size () != 1)
        return false;
    try {
        const auto view = rt::protocol::decode_record (received.parts ());
        if (view.kind != rt::protocol::record_kind_t::service)
            return false;
        fw::service::v1::ServiceRecord record;
        if (!rt::protocol::parse_service_record_head (rt::protocol::record_octets (view.head),
                                                      record)
            || !record.has_node_send () || !record.node_send ().has_payload_descriptor ())
            return false;
        constexpr std::string_view expected_name = "LingerHello";
        constexpr std::string_view expected_body = "hello";
        const auto &descriptor = record.node_send ().payload_descriptor ();
        if (descriptor.packet_name () != expected_name
            || view.payload.size () != expected_body.size ())
            return false;
        const auto *body_begin = reinterpret_cast<const std::byte *> (expected_body.data ());
        return std::equal (body_begin, body_begin + expected_body.size (), view.payload.begin ());
    }
    catch (...) {
        return false;
    }
}

bool wait_for_linger_hello (zlink::router_socket_t &peer_router, std::chrono::milliseconds timeout)
{
    const auto deadline = std::chrono::steady_clock::now () + timeout;
    while (std::chrono::steady_clock::now () < deadline) {
        const auto remaining = std::chrono::duration_cast<std::chrono::milliseconds> (
          std::max (std::chrono::steady_clock::duration::zero (),
                    deadline - std::chrono::steady_clock::now ()));
        if (remaining <= 0ms)
            break;
        peer_router.options ().recv_timeout (remaining);
        zlink::received_t received;
        if (peer_router.recv (received) != 0)
            return false;
        const bool matched = is_linger_hello_record (received);
        received.close ();
        if (matched)
            return true;
    }
    return false;
}

struct queue_pressure_result_t
{
    std::size_t send_hwm_bytes = 0;
    std::size_t accepted = 0;
    std::size_t accepted_bytes = 0;
    bool congested = false;
};

queue_pressure_result_t
prime_unresponsive_peer_queue (rt::mesh::raw_mesh_node_owner_t &owner,
                               zlink::router_socket_t &peer_router,
                               const std::string &peer_endpoint,
                               std::vector<fw::task_t<zlink::submit_result_t>> &pending_sends)
{
    constexpr std::size_t sender_send_hwm_bytes = 64u * 1024u;
    constexpr std::size_t pressure_payload_bytes = 64u * 1024u;
    queue_pressure_result_t result;
    rt::mesh::raw_mesh_node_owner_test_access_t::set_router_send_hwm (
      owner, zlink::byte_count_t::bytes (sender_send_hwm_bytes));
    result.send_hwm_bytes =
      rt::mesh::raw_mesh_node_owner_test_access_t::router_send_hwm_bytes (owner);
    if (result.send_hwm_bytes != sender_send_hwm_bytes) {
        ADD_FAILURE () << "sender send_hwm did not apply as requested: " << result.send_hwm_bytes;
        return result;
    }

    const auto peer_rid = zlink::routing_id_t::from ("silent-peer");
    const auto peer_rid_bytes = peer_rid.to_bytes ();
    auto peer_descriptor = owner.topology ().local_descriptor ();
    peer_descriptor.node_routing_id = peer_rid_bytes;
    peer_descriptor.advertised_endpoint = peer_endpoint;
    peer_descriptor.state = rt::mesh::service_node_state_t::serving;

    auto sender_monitor = rt::mesh::raw_mesh_node_owner_test_access_t::monitor (owner);
    {
        auto peer_monitor = peer_router.monitor_open (zlink::monitor_event::connection_ready);
        if (!owner.connect_peer (peer_endpoint, peer_descriptor)) {
            ADD_FAILURE () << "connect_peer returned false";
            return result;
        }
        if (!wait_for_mesh_linger_monitor_event (sender_monitor,
                                                 zlink::monitor_event::connection_ready, 5s)) {
            ADD_FAILURE () << "sender did not observe connection_ready";
            return result;
        }
        if (!wait_for_mesh_linger_monitor_event (peer_monitor,
                                                 zlink::monitor_event::connection_ready, 5s)) {
            ADD_FAILURE () << "peer did not observe connection_ready";
            return result;
        }
    }

    if (owner.admit_peer (peer_descriptor, {1},
                          rt::mesh::service_liveness_registry_t::clock_t::now ())
        != rt::mesh::peer_admission_result_t::admitted) {
        ADD_FAILURE () << "admit_peer did not admit silent peer";
        return result;
    }

    const rt::protocol::application_payload_t hello{
      "LingerHello", "application/json", {'h', 'e', 'l', 'l', 'o'}};
    const auto hello_result = owner.send_to_node_result (peer_rid_bytes, hello).result_for (2s);
    if (!hello_result || !*hello_result || hello_result->value () != zlink::submit_result_t::ok) {
        ADD_FAILURE () << "hello send was not accepted by Core";
        return result;
    }
    if (!wait_for_linger_hello (peer_router, 2s)) {
        ADD_FAILURE () << "peer did not receive LingerHello record from sender";
        return result;
    }

    // Stop reading on peer first so pressure sends genuinely fill the sender
    // send_hwm queue before remote flow pause pins the parked send in place.
    const rt::protocol::application_payload_t payload{
      "LingerPressure", "application/json",
      std::vector<std::uint8_t> (pressure_payload_bytes, 0x5a)};
    constexpr std::size_t max_pressure_sends = 1024u;
    for (std::size_t index = 0; index < max_pressure_sends; ++index) {
        auto send = owner.send_to_node_result (peer_rid_bytes, payload);
        // A lane handoff can suspend the first submit without filling the queue.
        // Observe one HWM-sized admission before interpreting a pending send as pressure.
        if (result.accepted && !send.await_ready ()) {
            result.congested = true;
            pending_sends.push_back (std::move (send));
            break;
        }
        const auto settled = send.result_for (2s);
        if (!settled) {
            ADD_FAILURE () << "pressure submit did not reach its admission boundary";
            break;
        }
        if (!*settled) {
            ADD_FAILURE () << "pressure send failed unexpectedly";
            break;
        }
        if (settled->value () == zlink::submit_result_t::backpressured) {
            result.congested = true;
            break;
        }
        if (settled->value () != zlink::submit_result_t::ok) {
            ADD_FAILURE () << "pressure send returned unexpected submit result: "
                           << static_cast<int> (settled->value ());
            break;
        }
        ++result.accepted;
        result.accepted_bytes += pressure_payload_bytes;
    }

    if (result.congested && !pending_sends.empty ()) {
        peer_router.set_receive_flow_state (zlink::receive_flow_state_t::paused);
        const auto pause_deadline = std::chrono::steady_clock::now () + 5s;
        while (sender_monitor.status ().flow_paused_connections == 0
               && std::chrono::steady_clock::now () < pause_deadline)
            std::this_thread::sleep_for (1ms);
        if (sender_monitor.status ().flow_paused_connections == 0) {
            ADD_FAILURE () << "sender did not observe peer flow pause";
            return result;
        }
        if (pending_sends.back ().await_ready ()) {
            const auto settled = pending_sends.back ().result ();
            if (settled && settled.value () == zlink::submit_result_t::ok) {
                ++result.accepted;
                result.accepted_bytes += pressure_payload_bytes;
                pending_sends.pop_back ();
                auto parked = owner.send_to_node_result (peer_rid_bytes, payload);
                if (!parked.await_ready ())
                    pending_sends.push_back (std::move (parked));
                else
                    ADD_FAILURE () << "follow-up send after peer flow pause did not remain pending";
            }
        }
    }
    return result;
}

void run_two_host_linger_case (bool force_stop, std::chrono::milliseconds shutdown_timeout)
{
    zlink::context_t peer_context;
    peer_context.options ().auto_hwm_enabled (false);
    zlink::router_socket_t peer_router (peer_context);
    peer_router.set_routing_id (zlink::routing_id_t::from ("silent-peer"));
    peer_router.options ().linger (0ms);
    peer_router.options ().recv_hwm (zlink::byte_count_t::bytes (64));
    peer_router.bind ("tcp://127.0.0.1:0");
    const auto peer_endpoint = peer_router.options ().last_endpoint ();

    scoped_mesh_linger_host_t host (force_stop);
    wait_until_ready (host.state->app, 5s);
    const auto native = host.state->node->native_node ().shared_from_this ();
    auto &owner = native->transport ();
#ifdef ZLINK_FRAMEWORK_TEST_CREATION_PROBE
    auto linger_at_close_ms = std::make_shared<std::atomic<std::int64_t>> (-1);
    rt::mesh::raw_mesh_node_owner_test_access_t::set_before_router_close (
      owner, [linger_at_close_ms] (zlink::router_socket_t &router) {
          linger_at_close_ms->store (router.options ().linger ().count (),
                                     std::memory_order_release);
      });
#endif
    std::vector<fw::task_t<zlink::submit_result_t>> pending_sends;
    const auto pressure =
      prime_unresponsive_peer_queue (owner, peer_router, peer_endpoint, pending_sends);
    ASSERT_GT (pressure.send_hwm_bytes, 0u);
    ASSERT_GT (pressure.accepted, 0u);
    ASSERT_GE (pressure.accepted_bytes, pressure.send_hwm_bytes);
    ASSERT_TRUE (pressure.congested);
    ASSERT_FALSE (pending_sends.empty ());
    ASSERT_FALSE (pending_sends.back ().await_ready ());
    const auto started = std::chrono::steady_clock::now ();
    auto shutdown = host.state->app.shutdown (shutdown_timeout);
    const auto terminal = shutdown.result_for (5s);
    const auto elapsed = std::chrono::steady_clock::now () - started;
    const bool joined = finish_mesh_linger_host (host, 5s);

    ASSERT_TRUE (joined);
    for (auto &send : pending_sends) {
        const auto settled = send.result_for (2s);
        ASSERT_TRUE (settled && *settled);
        // An incomplete task can still win source-local admission before the seal
        // (Submit §2, Host relocation §14). Shutdown must settle it either way.
        EXPECT_TRUE (settled->value () == zlink::submit_result_t::ok
                     || settled->value () == zlink::submit_result_t::terminated
                     || settled->value () == zlink::submit_result_t::backpressured)
          << "unexpected pending send result after shutdown: "
          << static_cast<int> (settled->value ());
    }
    ASSERT_TRUE (terminal && *terminal);
    if (force_stop) {
        EXPECT_EQ (fw::termination_outcome_t::force_stopped, terminal->value ().outcome);
        EXPECT_LT (elapsed, 950ms);
#ifdef ZLINK_FRAMEWORK_TEST_CREATION_PROBE
        EXPECT_EQ (
          0ms, std::chrono::milliseconds (linger_at_close_ms->load (std::memory_order_acquire)));
#endif
    } else {
        EXPECT_EQ (fw::termination_outcome_t::stopped, terminal->value ().outcome);
        EXPECT_EQ (fw::termination_reason_t::none, terminal->value ().reason);
        EXPECT_LT (elapsed, shutdown_timeout);
#ifdef ZLINK_FRAMEWORK_TEST_CREATION_PROBE
        const auto at_close =
          std::chrono::milliseconds (linger_at_close_ms->load (std::memory_order_acquire));
        EXPECT_GT (at_close, 0ms);
        EXPECT_LE (at_close, 1000ms);
        EXPECT_EQ (0u, rt::mesh::raw_mesh_node_owner_test_access_t::peer_disconnect_calls (owner));
#endif
        EXPECT_EQ (0, host.state->exit_code.load (std::memory_order_acquire));
    }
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

TEST (MeshRouterShutdownLinger, AutomaticEndpointOwnershipAcrossReconciliation)
{
    using access = rt::location_auto_connect_test_access_t;
    auto builder = fw::test::runtime_failure_builder ();
    fw::handler_registry_t handlers;
    fw::serializer_registry_t serializers;
    rt::in_memory_location_repository_t store;
    rt::location_runtime_t runtime (store, {}, "local");
    auto failures = std::make_shared<rt::runtime_failure_collector_t> ();
    rt::location_auto_connect_host_service_t service (
      failures, builder.message_bus (), {}, handlers, serializers,
      [] { return fw::framework_runtime_state_t::serving; });
    access::bind_runtime (service, runtime);
    int connects = 0;
    int disconnects = 0;
    access::add_test_loop (
      service, [&] (std::string) { ++connects; },
      [&] {
          if (++disconnects == 1)
              throw std::runtime_error ("disconnect");
      });
    auto &loop = access::first_loop (service);
    const auto first = make_auto_connect_descriptor ("first", 1);
    const auto next = make_auto_connect_descriptor ("next", 2);
    loop.active.emplace (first.rid.to_hex (), make_auto_connect_target (first));
    auto rows = std::make_shared<access::mesh_sources_t> ();
    rows->push_back ({next, std::chrono::steady_clock::now () + 60s});
    access::reconcile (service, loop, rows).result ().value ();
    ASSERT_EQ (1, disconnects);
    ASSERT_TRUE (loop.active.contains (first.rid.to_hex ()));
    loop.failure_started_at = std::chrono::steady_clock::now ();
    access::reconcile (service, loop, rows, false).result ().value ();
    EXPECT_EQ (0, connects);
    EXPECT_EQ (1u, loop.active.size ());
    access::reconcile (service, loop, rows).result ().value ();
    EXPECT_EQ (2, disconnects);
    EXPECT_FALSE (loop.active.contains (first.rid.to_hex ()));
    EXPECT_EQ (1, connects);
    EXPECT_TRUE (loop.active.contains (next.rid.to_hex ()));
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

        const auto retried = run_auto_connect_reconcile (std::nullopt, false, replace, true);
        EXPECT_EQ (2u, retried.disconnects);
        EXPECT_EQ (0u, retried.active_count);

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
    auto pending_connect = std::make_shared<fw::task_completion_source_t<void>> ();
    bool drain_triggered = false;
    std::size_t disconnects = 0;
    rt::location_auto_connect_test_access_t::add_loop (
      service,
      [&drain_triggered,
       pending_connect] (rt::location_auto_connect_test_access_t::target_t target) {
          if (target.node_rid.to_string () == "remote-a") {
              drain_triggered = true;
              return pending_connect->task ();
          }
          return fw::task_t<void> (fw::result_t<void>::success ());
      },
      [&disconnects] (rt::location_auto_connect_test_access_t::target_t) {
          ++disconnects;
          return fw::task_t<void> (fw::result_t<void>::success ());
      },
      [&disconnects] (const rt::location_auto_connect_test_access_t::target_t &) {
          ++disconnects;
      });
    auto &loop = rt::location_auto_connect_test_access_t::first_loop (service);
    const auto old_b =
      make_auto_connect_descriptor ("remote-b", 1, "inproc://l4-peer-b", "l4-mesh");
    loop.active.emplace (old_b.rid.to_hex (), make_auto_connect_target (old_b));
    auto sources = std::make_shared<rt::live_location_reader_t::mesh_sources_t> ();
    sources->push_back (
      {make_auto_connect_descriptor ("remote-a", 1, "inproc://l4-peer-a", "l4-mesh"),
       std::chrono::steady_clock::now () + 60s});
    sources->push_back (
      {make_auto_connect_descriptor ("remote-b", 2, "inproc://l4-peer-b", "l4-mesh"),
       std::chrono::steady_clock::now () + 60s});
    auto reconcile_task =
      rt::location_auto_connect_test_access_t::reconcile (service, loop, sources);
    EXPECT_TRUE (drain_triggered);
    EXPECT_FALSE (reconcile_task.await_ready ());
    EXPECT_TRUE (loop.active.contains (old_b.rid.to_hex ()));
    service.begin_drain (std::chrono::steady_clock::now () + 60s);
    pending_connect->complete (fw::result_t<void>::success ());
    reconcile_task.result ().value ();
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
        access_t::set_before_router_close (owner, [&at_close] (zlink::router_socket_t &router) {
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
        const auto native = node->native_node ().shared_from_this ();
        auto &owner = native->transport ();
        EXPECT_EQ (0ms, access_t::router_linger (owner));
        std::chrono::milliseconds at_close{-1};
        access_t::set_before_router_close (owner, [&at_close] (zlink::router_socket_t &router) {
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
    run_two_host_linger_case (false, 2500ms);
}

TEST (MeshRouterShutdownLinger, TwoHostForcedStopDoesNotWaitForLinger)
{
    run_two_host_linger_case (true, 10s);
}
} // namespace
