/* SPDX-License-Identifier: Elastic-2.0 */

#include "../support/actor_destroy_end.hpp"
#include "../support/actor_maintenance_join_host_fixture.hpp"
#include "../support/actor_maintenance_join_packets.hpp"
#include "../support/actor_maintenance_join_stream_fixture.hpp"
#include "../support/host_lifecycle_wait.hpp"
#include "../support/public_host_runtime_test_access.hpp"
#include "../support/state_lane_test_access.hpp"
#include "runtime/locations/in_memory_store_providers.hpp"
#include "runtime/stateful/stream_session_registry.hpp"
#include "runtime/dispatch/coroutine_executor.hpp"
#include "runtime/mesh/mesh_node_runtime.hpp"
#include "runtime/actors/actor_gateway_runtime.hpp"
#include "runtime/diagnostics/dispatch_options_access.hpp"
#include "runtime/spots/spot_runtime_internal.hpp"
#include <zlink/framework.hpp>
#include <gtest/gtest.h>
#include <algorithm>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <future>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <thread>
#include <variant>
#include <vector>

namespace zlink::framework::runtime::stateful
{
struct stream_session_registry_test_access_t
{
    struct pending_reservation_t
    {
        stream_connection_t connection;
        std::string actor_id;
        std::uint64_t object_generation = 0;
        std::uint64_t binding_generation = 0;
    };

    static bool wait_for_held_drain (stream_session_registry_t &registry,
                                     const std::string &actor_id,
                                     std::chrono::steady_clock::time_point deadline)
    {
        for (;;) {
            const auto observed = registry._changed_generation.load (std::memory_order_acquire);
            if (!registry.remote_route_sealed (actor_id))
                return true;
            std::unique_lock lock (registry._changed_mutex);
            if (!registry._changed.wait_until (lock, deadline, [&] {
                    return registry._changed_generation.load (std::memory_order_acquire)
                           != observed;
                }))
                return false;
        }
    }

    static bool wait_for_pending_submissions (stream_session_registry_t &registry,
                                              std::size_t expected,
                                              std::chrono::steady_clock::time_point deadline)
    {
        for (;;) {
            const auto observed = registry._changed_generation.load (std::memory_order_acquire);
            const auto count = registry._lane.run_sync ([&registry] {
                std::size_t count = 0;
                for (const auto &[_, pending] : registry._pending_bindings)
                    count += pending.operations.size ();
                return count;
            });
            if (count == expected)
                return true;
            std::unique_lock lock (registry._changed_mutex);
            if (!registry._changed.wait_until (lock, deadline, [&] {
                    return registry._changed_generation.load (std::memory_order_acquire)
                           != observed;
                }))
                return false;
        }
    }

    static bool wait_for_lane_work (stream_session_registry_t &registry,
                                    std::size_t expected,
                                    std::chrono::steady_clock::time_point deadline)
    {
        while (runtime::state_lane_test_access_t::pending_work (registry._lane) < expected) {
            if (std::chrono::steady_clock::now () >= deadline)
                return false;
            std::this_thread::yield ();
        }
        return true;
    }

    static bool wait_for_pending_bindings (stream_session_registry_t &registry,
                                           std::size_t expected,
                                           std::chrono::steady_clock::time_point deadline)
    {
        for (;;) {
            const auto observed = registry._changed_generation.load (std::memory_order_acquire);
            const auto count =
              registry._lane.run_sync ([&registry] { return registry._pending_bindings.size (); });
            if (count == expected)
                return true;
            std::unique_lock lock (registry._changed_mutex);
            if (!registry._changed.wait_until (lock, deadline, [&] {
                    return registry._changed_generation.load (std::memory_order_acquire)
                           != observed;
                }))
                return false;
        }
    }

    static std::vector<pending_reservation_t>
    pending_reservations (stream_session_registry_t &registry)
    {
        return registry._lane.run_sync ([&registry] {
            std::vector<pending_reservation_t> result;
            result.reserve (registry._pending_bindings.size ());
            for (const auto &[key, pending] : registry._pending_bindings)
                result.push_back (
                  {pending.connection, key.first, pending.object_generation, key.second});
            return result;
        });
    }
};
} // namespace zlink::framework::runtime::stateful

namespace zlink::framework::test::actor_maintenance_join
{
struct sealed_gap_binding_t
{
    std::mutex mutex;
    std::condition_variable changed;
    std::optional<fw::actor_ref_t> actor;
    std::optional<fw::session_actor_t> bound;
    int bind_failures = 0;
    std::vector<fw::message_flow_event_t> flows;
};

class sealed_gap_session_t final : public fw::packet_stream_session_t
{
  public:
    static inline std::shared_ptr<sealed_gap_binding_t> binding;
    sealed_gap_session_t () : _binding (binding) {}
    fw::task_t<void> on_connected (fw::stream_t &stream) override
    {
        const auto actor = [&] {
            std::lock_guard lock (_binding->mutex);
            return *_binding->actor;
        }();
        try {
            co_await stream.actors ().bind_or_get (actor).async ();
        }
        catch (...) {
            {
                std::lock_guard lock (_binding->mutex);
                ++_binding->bind_failures;
            }
            _binding->changed.notify_all ();
            co_return;
        }
        {
            std::lock_guard lock (_binding->mutex);
            _binding->bound = stream.actors ().bound ().front ();
        }
        _binding->changed.notify_all ();
    }
    fw::task_t<void> on_disconnected (fw::stream_t &) override { co_return; }
    fw::task_t<void> on_error (fw::stream_t &, const fw::stream_error_t &) override { co_return; }
    fw::task_t<void> on_packet (fw::stream_t &,
                                const fw::session_message_context_t &,
                                const zlink::framework::message_t &) override
    {
        co_return;
    }

  private:
    std::shared_ptr<sealed_gap_binding_t> _binding;
};

TEST (BoundSessionPush, DistinguishesUnboundActorFromCompletedDestroy)
{
    auto evidence = std::make_shared<observations_t> ();
    auto binding = std::make_shared<sealed_gap_binding_t> ();
    sealed_gap_session_t::binding = binding;
    struct binding_reset_t
    {
        ~binding_reset_t () { sealed_gap_session_t::binding.reset (); }
    } binding_reset;
    auto store = std::make_shared<fw::runtime::in_memory_location_store_t> ();
    auto relocations = std::make_shared<fw::runtime::in_memory_relocation_store_t> ();
    host_t owner;
    configure (owner, evidence, first_rid, store, relocations);
    owner.app.add_zlink_framework ()
      .add_stream_node (stream_name)
      .bind ("tcp://127.0.0.1:0")
      .register_session<sealed_gap_session_t> ();
    owner.start ();
    ASSERT_TRUE (ready (owner));
    auto services = owner.app.advanced ().services ().build_provider ();
    auto &actors = services.get_required<fw::actor_manager_t> ();
    const auto created =
      actors.get_or_create (fw::actor_id_t (actor_id), actor_type).async ().result ();
    ASSERT_TRUE (created);
    ASSERT_TRUE (std::holds_alternative<fw::actor_create_created_t> (created.value ()));
    const auto actor = std::get<fw::actor_create_created_t> (created.value ()).actor;
    auto &gateway = services.get_required<fw::detail::actor_gateway_runtime_t> ();
    auto unbound_session = gateway.actor_context (actor).bound_session ();
    const auto unbound = unbound_session.send (view_t{1}).async ().result ();
    ASSERT_FALSE (unbound);
    EXPECT_EQ (unbound.error_kind (), fw::framework_error_kind_t::invalid_operation);
    EXPECT_EQ (unbound_session.disconnect ().result ().error_kind (),
               fw::framework_error_kind_t::invalid_operation);

    {
        std::lock_guard lock (binding->mutex);
        binding->actor = actor;
    }
    view_client_t connection (services.get_required<fw::framework_runtime_t> ()
                                .listener_status (fw::listener_kind_t::stream, stream_name)
                                .endpoint);
    ASSERT_TRUE (connection.connect ());
    {
        std::unique_lock lock (binding->mutex);
        ASSERT_TRUE (binding->changed.wait_for (lock, wait_budget,
                                                [&] { return binding->bound.has_value (); }));
        binding->bound.reset ();
    }
    auto session = gateway.actor_context (actor).bound_session ();
    ASSERT_TRUE (session.send (view_t{2}).async ().result ());
    ASSERT_EQ (connection.wait_view (0), std::optional<int>{2});

    const auto destroyed = actors.destroy (actor).result ();
    ASSERT_TRUE (destroyed);
    ASSERT_TRUE (destroyed.value ());
    ASSERT_TRUE (destroy_completed (
      fw::detail::mesh_node_runtime_t::registrations (owner.app.advanced ().zlink ())
        .front ()
        ->spot_state,
      actor, wait_budget));
    const auto after_destroy = session.send (view_t{3}).async ().result ();
    ASSERT_FALSE (after_destroy);
    EXPECT_EQ (after_destroy.error_kind (), fw::framework_error_kind_t::not_found);
    EXPECT_EQ (session.disconnect ().result ().error_kind (),
               fw::framework_error_kind_t::not_found);
}

namespace
{
fw::task_t<void> wait_for_infrastructure_release (std::shared_ptr<void> reservation,
                                                  fw::task_t<void> release)
{
    co_await release;
    (void) reservation;
}

struct cleanup_push_host_t
{
    fw::runtime::stateful::object_ref_t object () const
    {
        return {fw::runtime::stateful::object_kind_t::actor, actor_id, 1, 1, mesh_name, first_rid};
    }

    void start ()
    {
        configure (owner, std::make_shared<observations_t> (), first_rid,
                   std::make_shared<fw::runtime::in_memory_location_store_t> (),
                   std::make_shared<fw::runtime::in_memory_relocation_store_t> ());
        owner.start ();
    }

    std::shared_ptr<fw::detail::mesh_node_builder_state_t> registration ()
    {
        return fw::detail::mesh_node_runtime_t::registrations (owner.app.advanced ().zlink ())
          .front ();
    }

    fw::detail::actor_gateway_runtime_t &gateway ()
    {
        return services->get_required<fw::detail::actor_gateway_runtime_t> ();
    }

    fw::bound_session_t session () { return gateway ().actor_context (actor).bound_session (); }

    fw::result_t<void> bind_route ()
    {
        return gateway ().record_bound_session_route (actor, zlink::routing_id_t::from (first_rid),
                                                      zlink::routing_id_t::from ("session"), 1, 1,
                                                      1, 1);
    }

    bool has_route ()
    {
        return gateway ().bound_session_route_async (actor).result ().value ().has_value ();
    }

    void prepare_actor ()
    {
        services = owner.app.advanced ().services ().build_provider ();
        const auto state = registration ()->spot_state;
        fw::detail::spot_node_runtime_t (state).track_reserved_actor (actor).result ().value ();
        state->lane.run_sync ([&] { state->actor_types_by_id.emplace (actor_id, actor_type); });
    }

    bool wait_for_cleanup ()
    {
        const auto state = registration ()->spot_state;
        const auto key = std::string (actor_type) + ":" + actor_id;
        return host_lifecycle::wait_until (
          [&] {
              return state->lane.run_sync (
                [&] { return !state->actor_generations.contains (key); });
          },
          wait_budget);
    }

    host_t owner;
    std::optional<fw::service_provider_t> services;
    const fw::actor_ref_t actor = fw::detail::actor_ref_access_t::make (
      fw::node_rid_t::from_string (first_rid), actor_type, actor_id, 1);
};
} // namespace

TEST (SessionActorBinding, OwnedInfrastructureTaskReservationDrainsOnClose)
{
    using namespace zlink::framework;
    namespace host = runtime::host;
    auto host_runtime = std::make_shared<host::public_host_runtime_t> (
      host::host_options_t{runtime::mesh::raw_mesh_node_options_t{
        .descriptor = {"owned-infrastructure-drain", {'a'}, 1, 1, "tcp://127.0.0.1:0", {}},
        .runtime_failures = std::make_shared<runtime::runtime_failure_collector_t> ()}});
    host_runtime->start ();
    auto reservation = host::public_host_runtime_test_access_t::reserve_owned_infrastructure_task (
      *host_runtime);
    ASSERT_TRUE (reservation);
    auto release = std::make_shared<task_completion_source_t<void>> ();
    host::public_host_runtime_test_access_t::observe_owned_infrastructure_task (
      *host_runtime,
      wait_for_infrastructure_release (std::move (reservation), release->task ()));

    std::atomic_bool drained = false;
    std::thread closer ([&] {
        host::public_host_runtime_test_access_t::drain_owned_infrastructure_tasks (*host_runtime);
        drained.store (true, std::memory_order_release);
    });
    host::public_host_runtime_test_access_t::wait_for_infrastructure_closing (*host_runtime);
    EXPECT_FALSE (host::public_host_runtime_test_access_t::reserve_owned_infrastructure_task (
      *host_runtime));
    EXPECT_FALSE (drained.load (std::memory_order_acquire));
    release->complete (result_t<void>::success ());
    closer.join ();
    EXPECT_TRUE (drained.load (std::memory_order_acquire));
}

TEST (BoundSessionPush, CreationRejectReturnsNotFound)
{
    cleanup_push_host_t host;
    host.start ();
    ASSERT_TRUE (ready (host.owner));
    host.prepare_actor ();
    auto session = host.session ();

    fw::detail::mesh_node_runtime_t (host.registration ())
      .settle_application_actor_creation (host.actor, false);
    ASSERT_TRUE (host.wait_for_cleanup ());

    EXPECT_EQ (session.send (view_t{1}).async ().result ().error_kind (),
               fw::framework_error_kind_t::not_found);
    EXPECT_EQ (session.disconnect ().result ().error_kind (),
               fw::framework_error_kind_t::not_found);
}

TEST (BoundSessionPush, TransferredActorRollbackReturnsNotFound)
{
    cleanup_push_host_t host;
    host.start ();
    ASSERT_TRUE (ready (host.owner));
    host.prepare_actor ();
    auto session = host.session ();

    ASSERT_TRUE (fw::detail::spot_node_runtime_t (host.registration ()->spot_state)
                   .abort_relocation_materialization_async ({host.object ()})
                   .result ());

    EXPECT_EQ (session.send (view_t{1}).async ().result ().error_kind (),
               fw::framework_error_kind_t::not_found);
    EXPECT_EQ (session.disconnect ().result ().error_kind (),
               fw::framework_error_kind_t::not_found);
}

TEST (BoundSessionPush, OwnershipLossReturnsUnavailable)
{
    cleanup_push_host_t host;
    host.start ();
    ASSERT_TRUE (ready (host.owner));
    host.prepare_actor ();
    ASSERT_TRUE (host.bind_route ());
    ASSERT_TRUE (host.has_route ());
    auto session = host.session ();

    fw::detail::deactivate_actor_location (host.registration ()->spot_state,
                                           fw::actor_location_t{.actor_ref = host.actor});
    ASSERT_TRUE (host_lifecycle::wait_until ([&] { return !host.has_route (); }, wait_budget));

    EXPECT_EQ (session.send (view_t{1}).async ().result ().error_kind (),
               fw::framework_error_kind_t::unavailable);
    EXPECT_EQ (session.disconnect ().result ().error_kind (),
               fw::framework_error_kind_t::unavailable);
}

TEST (BoundSessionPush, RelocationSourceDisposeReturnsUnavailable)
{
    cleanup_push_host_t host;
    host.start ();
    ASSERT_TRUE (ready (host.owner));
    host.prepare_actor ();
    ASSERT_TRUE (host.bind_route ());
    ASSERT_TRUE (host.has_route ());
    auto session = host.session ();

    ASSERT_TRUE (fw::detail::spot_node_runtime_t (host.registration ()->spot_state)
                   .retire_relocation_source ({host.object ()})
                   .result ());
    ASSERT_FALSE (host.has_route ());

    EXPECT_EQ (session.send (view_t{1}).async ().result ().error_kind (),
               fw::framework_error_kind_t::unavailable);
    EXPECT_EQ (session.send (view_t{1}).unreliable (7).async ().result ().error_kind (),
               fw::framework_error_kind_t::unavailable);
    EXPECT_EQ (session.disconnect ().result ().error_kind (),
               fw::framework_error_kind_t::unavailable);
}

void expired_sealed_request_preserves_next_live_actor_relay (bool remote)
{
    namespace st = fw::runtime::stateful;
    auto evidence_owner = std::make_shared<observations_t> ();
    auto &evidence = *evidence_owner;
    auto binding = std::make_shared<sealed_gap_binding_t> ();
    sealed_gap_session_t::binding = binding;
    struct binding_reset_t
    {
        ~binding_reset_t ()
        {
            sealed_gap_session_t::binding->bound.reset ();
            sealed_gap_session_t::binding.reset ();
        }
    } binding_reset;
    auto store = std::make_shared<fw::runtime::in_memory_location_store_t> ();
    auto relocations = std::make_shared<fw::runtime::in_memory_relocation_store_t> ();
    host_t owner, session;
    configure (owner, evidence_owner, first_rid, store, relocations);
    const auto observe = [binding] (const fw::message_flow_event_t &event) {
        std::lock_guard lock (binding->mutex);
        binding->flows.push_back (event);
        binding->changed.notify_all ();
    };
    fw::detail::dispatch_options_access_t::set_observer_for_tests (
      owner.app.add_zlink_framework ().configure_dispatch (), observe);
    if (!remote)
        owner.app.add_zlink_framework ()
          .add_stream_node (stream_name)
          .bind ("tcp://127.0.0.1:0")
          .register_session<sealed_gap_session_t> ();
    owner.start ();
    ASSERT_TRUE (ready (owner));
    auto services = owner.app.advanced ().services ().build_provider ();
    const auto created = services.get_required<fw::actor_manager_t> ()
                           .get_or_create (fw::actor_id_t (actor_id), actor_type)
                           .async ()
                           .result ();
    ASSERT_TRUE (created);
    ASSERT_TRUE (std::holds_alternative<fw::actor_create_created_t> (created.value ()));
    const auto actor = std::get<fw::actor_create_created_t> (created.value ()).actor;
    {
        std::lock_guard lock (binding->mutex);
        binding->actor = actor;
    }
    host_t *source = &owner;
    if (remote) {
        configure_session<sealed_gap_session_t> (session, evidence_owner, store, relocations);
        fw::detail::dispatch_options_access_t::set_observer_for_tests (
          session.app.add_zlink_framework ().configure_dispatch (), observe);
        session.start ();
        ASSERT_TRUE (ready (session));
        source = &session;
    }
    auto source_services = source->app.advanced ().services ().build_provider ();
    if (remote) {
        ASSERT_TRUE (peer_ready (services.get_required<fw::route_mesh_runtime_t> ()));
        ASSERT_TRUE (peer_ready (source_services.get_required<fw::route_mesh_runtime_t> ()));
    }
    view_client_t connection (source_services.get_required<fw::framework_runtime_t> ()
                                .listener_status (fw::listener_kind_t::stream, stream_name)
                                .endpoint);
    ASSERT_TRUE (connection.connect ());
    std::optional<fw::session_actor_t> bound;
    {
        std::unique_lock lock (binding->mutex);
        ASSERT_TRUE (
          binding->changed.wait_for (lock, 2s, [&] { return binding->bound.has_value (); }));
        bound = binding->bound;
    }
    const auto registration =
      fw::detail::mesh_node_runtime_t::registrations (source->app.advanced ().zlink ()).front ();
    const auto native = fw::detail::spot_node_runtime_t (registration->spot_state).native_node ();
    ASSERT_TRUE (native);
    auto &sessions = native->sessions ();
    const auto current = sessions.current_binding (actor_id);
    ASSERT_TRUE (current);
    const auto sealed = sessions.seal_remote_route (
      current->connection.connection_id, current->binding_generation, current->actor.key,
      current->actor.object_generation, current->owner_lease_generation);
    ASSERT_EQ (sealed.error, st::stateful_error_t::none);
    EXPECT_EQ (sealed.last_accepted_sequence, 0u);
    struct seal_release_t
    {
        st::stream_session_registry_t &sessions;
        std::optional<st::stream_barrier_t> barrier;
        ~seal_release_t ()
        {
            if (barrier)
                (void) sessions.abort_barrier (*barrier);
        }
    } release{sessions, sealed.barrier};
    fw::detail::stream_header_t request_header (
      fw::detail::stream_message_kind_t::request, fw::stream_codec_t::json,
      fw::detail::stream_header_flags_t::none, 17, probe_t::packet_name);
    request_header.with_correlation_id ("sealed-expired-request");
    request_header.with_flow ("0199a500-0000-7000-8000-000000000011", fw::flow_origin_t::inbound);
    {
        const fw::detail::stream_relay_dispatch_scope_t dispatch (request_header);
        auto request = bound->relay_request (zlink::framework::message_t::from (probe_t{1}))
                         .timeout (50ms)
                         .async ();
        const auto expired = request.result_for (2s);
        ASSERT_TRUE (expired);
        EXPECT_FALSE (*expired);
        EXPECT_EQ (expired->error_kind (), fw::framework_error_kind_t::deadline_exceeded);
    }
    EXPECT_EQ (native->pending_operation_count (), 0u);
    fw::detail::stream_header_t send_header (
      fw::detail::stream_message_kind_t::send, fw::stream_codec_t::json,
      fw::detail::stream_header_flags_t::none, std::nullopt, record_t::packet_name);
    send_header.with_correlation_id ("sealed-next-record");
    send_header.with_flow ("0199a500-0000-7000-8000-000000000012", fw::flow_origin_t::inbound);
    {
        const fw::detail::stream_relay_dispatch_scope_t dispatch (send_header);
        auto sent = bound->relay (zlink::framework::message_t::from (record_t{2}));
        const auto accepted = sent.result_for (2s);
        ASSERT_TRUE (accepted);
        ASSERT_TRUE (*accepted) << "one-way must complete while the matching seal is retained";
    }
    EXPECT_TRUE (sessions.remote_route_sealed (actor_id));
    ASSERT_EQ (sessions.abort_barrier (sealed.barrier), st::stateful_error_t::none);
    release.barrier.reset ();
    {
        std::unique_lock lock (evidence.mutex);
        ASSERT_TRUE (
          evidence.changed.wait_for (lock, 2s, [&] { return !evidence.recorded.empty (); }));
        EXPECT_EQ (evidence.recorded, (std::vector<int>{2}));
        EXPECT_TRUE (evidence.intake_probe_values.empty ());
    }
    const auto receiver_route = services.get_required<fw::detail::actor_gateway_runtime_t> ()
                                  .bound_session_route_async (actor)
                                  .result ()
                                  .value ();
    ASSERT_TRUE (receiver_route);
    EXPECT_EQ (receiver_route->session_sequence, 2u);
    EXPECT_EQ (receiver_route->binding_generation, current->binding_generation);
    ASSERT_TRUE (receiver_route->session_rid);
    EXPECT_EQ (receiver_route->session_rid->to_hex (), current->connection.connection_id);
    EXPECT_EQ (receiver_route->node_rid.to_hex (), native->status ().routing_id ().to_hex ());
    const auto drain_deadline = std::chrono::steady_clock::now () + 2s;
    {
        std::unique_lock lock (binding->mutex);
        ASSERT_TRUE (binding->changed.wait_until (lock, drain_deadline, [&] {
            return std::any_of (
              binding->flows.begin (), binding->flows.end (), [] (const auto &event) {
                  return event.packet_name == record_t::packet_name
                         && event.detail_stage == "invoke_erased.application_handler"
                         && event.detail_result == "result=finished success=true";
              });
        }));
        std::size_t admitted = 0;
        for (const auto &event : binding->flows) {
            if (event.detail_stage != "canonical_application.commit_accepted_ingress")
                continue;
            EXPECT_NE (event.packet_name, probe_t::packet_name);
            if (event.packet_name != record_t::packet_name)
                continue;
            ++admitted;
            EXPECT_EQ (event.actor_id, actor_id);
            EXPECT_EQ (event.correlation_id, "sealed-next-record");
            EXPECT_EQ (event.flow_id, "0199a500-0000-7000-8000-000000000012");
            ASSERT_TRUE (event.detail_result);
            EXPECT_NE (event.detail_result->find ("operation_high="), std::string::npos);
            EXPECT_NE (event.detail_result->find (" operation_low="), std::string::npos);
            EXPECT_EQ (event.detail_result->find ("operation_high=0 operation_low=0"),
                       std::string::npos);
        }
        EXPECT_EQ (admitted, 1u);
    }
    EXPECT_EQ (native->pending_operation_count (), 0u);
    ASSERT_TRUE (st::stream_session_registry_test_access_t::wait_for_held_drain (sessions, actor_id,
                                                                                 drain_deadline));
    const auto drained = sessions.seal_remote_route (
      current->connection.connection_id, current->binding_generation, current->actor.key,
      current->actor.object_generation, current->owner_lease_generation);
    ASSERT_EQ (drained.error, st::stateful_error_t::none)
      << " binding_generation=" << current->binding_generation
      << " expected_owner_lease=" << current->owner_lease_generation
      << " current_binding_generation="
      << (drained.binding ? drained.binding->binding_generation : 0)
      << " current_owner_lease=" << (drained.binding ? drained.binding->owner_lease_generation : 0)
      << " current_actor=" << (drained.binding ? drained.binding->actor.key : "<absent>")
      << " expected_actor_generation=" << current->actor.object_generation
      << " current_actor_generation="
      << (drained.binding ? drained.binding->actor.object_generation : 0);
    release.barrier = drained.barrier;
    EXPECT_EQ (drained.last_accepted_sequence, 2u);
    EXPECT_TRUE (sessions.remote_route_seal_ready (drained.barrier));
    ASSERT_EQ (sessions.abort_barrier (drained.barrier), st::stateful_error_t::none);
    release.barrier.reset ();
}

TEST (BoundSessionSequenceGap, LocalExpiredHeldRequestDoesNotBlockNextLiveActor)
{
    expired_sealed_request_preserves_next_live_actor_relay (false);
}
TEST (BoundSessionSequenceGap, RemoteExpiredHeldRequestDoesNotBlockNextLiveActor)
{
    expired_sealed_request_preserves_next_live_actor_relay (true);
}

TEST (SessionActorBinding, HostReplacementLoserCancelsOriginalReservation)
{
    namespace st = fw::runtime::stateful;
    auto evidence = std::make_shared<observations_t> ();
    auto binding = std::make_shared<sealed_gap_binding_t> ();
    auto duplicate_gate = std::make_shared<duplicate_bind_gate_t> ();
    evidence->duplicate_bind_gate = duplicate_gate;
    sealed_gap_session_t::binding = binding;
    struct cleanup_t
    {
        std::shared_ptr<sealed_gap_binding_t> binding;
        std::shared_ptr<duplicate_bind_gate_t> gate;
        ~cleanup_t ()
        {
            gate->release.complete (fw::result_t<void>::success ());
            binding->bound.reset ();
            sealed_gap_session_t::binding.reset ();
        }
    } cleanup{binding, duplicate_gate};

    auto store = std::make_shared<fw::runtime::in_memory_location_store_t> ();
    auto relocations = std::make_shared<fw::runtime::in_memory_relocation_store_t> ();
    host_t owner, session;
    configure (owner, evidence, first_rid, store, relocations);
    configure_session<sealed_gap_session_t> (session, evidence, store, relocations);
    const auto observe = [binding] (const fw::message_flow_event_t &event) {
        std::lock_guard lock (binding->mutex);
        binding->flows.push_back (event);
        binding->changed.notify_all ();
    };
    fw::detail::dispatch_options_access_t::set_observer_for_tests (
      owner.app.add_zlink_framework ().configure_dispatch (), observe);
    fw::detail::dispatch_options_access_t::set_observer_for_tests (
      session.app.add_zlink_framework ().configure_dispatch (), observe);
    owner.start ();
    ASSERT_TRUE (ready (owner));
    auto owner_services = owner.app.advanced ().services ().build_provider ();
    const auto created = owner_services.get_required<fw::actor_manager_t> ()
                           .get_or_create (fw::actor_id_t (actor_id), actor_type)
                           .async ()
                           .result ();
    ASSERT_TRUE (created);
    ASSERT_TRUE (std::holds_alternative<fw::actor_create_created_t> (created.value ()));
    const auto actor = std::get<fw::actor_create_created_t> (created.value ()).actor;
    {
        std::lock_guard lock (binding->mutex);
        binding->actor = actor;
    }
    session.start ();
    ASSERT_TRUE (ready (session));
    ASSERT_TRUE (peer_ready (owner_services.get_required<fw::route_mesh_runtime_t> ()));
    auto session_services = session.app.advanced ().services ().build_provider ();
    ASSERT_TRUE (peer_ready (session_services.get_required<fw::route_mesh_runtime_t> ()));

    const auto endpoint = session_services.get_required<fw::framework_runtime_t> ()
                            .listener_status (fw::listener_kind_t::stream, stream_name)
                            .endpoint;
    view_client_t first_connection (endpoint);
    ASSERT_TRUE (first_connection.connect ());
    {
        std::unique_lock lock (binding->mutex);
        ASSERT_TRUE (
          binding->changed.wait_for (lock, 2s, [&] { return binding->bound.has_value (); }));
    }
    const auto registration =
      fw::detail::mesh_node_runtime_t::registrations (session.app.advanced ().zlink ()).front ();
    const auto native = fw::detail::spot_node_runtime_t (registration->spot_state).native_node ();
    ASSERT_TRUE (native);
    auto &sessions = native->sessions ();
    const auto current = sessions.current_binding (actor_id);
    ASSERT_TRUE (current);

    view_client_t losing_connection (endpoint);
    ASSERT_TRUE (losing_connection.connect ());
    const auto bind_entered = duplicate_gate->entered.task ().result_for (2s);
    ASSERT_TRUE (bind_entered && *bind_entered);
    const auto deadline = std::chrono::steady_clock::now () + 2s;
    ASSERT_TRUE (
      st::stream_session_registry_test_access_t::wait_for_pending_bindings (sessions, 1, deadline));
    const auto reservations =
      st::stream_session_registry_test_access_t::pending_reservations (sessions);
    ASSERT_EQ (reservations.size (), 1u);
    const auto reservation = reservations.front ();
    ASSERT_EQ (reservation.actor_id, actor_id);

    dispatch_options_t dispatch;
    dispatch.message_flow (message_flow_log_mode_t::detailed);
    fw::detail::dispatch_options_access_t::set_observer_for_tests (dispatch, observe);
    std::mutex submit_mutex;
    unsigned submitted = 0;
    const auto record_push = [&] (const st::stream_binding_t &,
                                  st::stream_push_diagnostics_t *) -> task_t<void> {
        std::lock_guard lock (submit_mutex);
        ++submitted;
        co_return;
    };
    auto pending_push =
      sessions.submit_outbound (reservation.actor_id, reservation.object_generation,
                                reservation.binding_generation, dispatch, record_push);

    std::vector<std::uint8_t> connection_bytes;
    const auto &connection_hex = reservation.connection.connection_id;
    ASSERT_EQ (connection_hex.size () % 2, 0u);
    for (std::size_t i = 0; i < connection_hex.size (); i += 2)
        connection_bytes.push_back (
          static_cast<std::uint8_t> (std::stoul (connection_hex.substr (i, 2), nullptr, 16)));
    const auto connection_rid =
      zlink::routing_id_t::from (connection_bytes.data (), connection_bytes.size ());
    const auto owner_route = owner_services.get_required<fw::detail::actor_gateway_runtime_t> ()
                               .bound_session_route_async (actor)
                               .result ()
                               .value ();
    ASSERT_TRUE (owner_route);
    const fw::runtime::protocol::retired_bound_session_route_fence_t fence{
      owner_route->node_rid.to_bytes (), owner_route->node_generation,
      owner_route->session_owner_id,     owner_route->session_owner_lease_generation,
      connection_rid.to_bytes (),        reservation.binding_generation};
    const fw::runtime::protocol::bound_session_close_t close_request{
      0, reservation.actor_id, reservation.object_generation, fence};
    auto pending_close = sessions.close_current (close_request, fence);
    ASSERT_TRUE (st::stream_session_registry_test_access_t::wait_for_pending_submissions (
      sessions, 2, deadline));

    const auto replacement_generation = reservation.binding_generation + 1000;
    const auto [replacement_error, replacement] =
      sessions.bind_remote (reservation.connection, current->actor, current->target_node_generation,
                            current->owner_lease_generation, {}, replacement_generation);
    ASSERT_EQ (replacement_error, st::stateful_error_t::none);
    ASSERT_EQ (replacement.binding_generation, replacement_generation);
    duplicate_gate->release.complete (fw::result_t<void>::success ());

    const auto bind_deadline = std::chrono::steady_clock::now () + 2s;
    ASSERT_TRUE (host_lifecycle::wait_until (
      [&] {
          const auto now = sessions.current_binding (actor_id);
          return now && now->binding_generation == replacement_generation;
      },
      2s));
    {
        std::unique_lock lock (binding->mutex);
        ASSERT_TRUE (
          binding->changed.wait_for (lock, 2s, [&] { return binding->bind_failures == 1; }));
    }
    ASSERT_TRUE (st::stream_session_registry_test_access_t::wait_for_pending_bindings (
      sessions, 0, bind_deadline));
    const auto push_result = pending_push.result_for (2s);
    ASSERT_TRUE (push_result);
    ASSERT_TRUE (*push_result);
    EXPECT_FALSE (push_result->value ());
    const auto close_result = pending_close.result_for (2s);
    ASSERT_TRUE (close_result);
    EXPECT_FALSE (*close_result);
    EXPECT_EQ (close_result->error_kind (), fw::framework_error_kind_t::unavailable);
    {
        std::lock_guard lock (submit_mutex);
        EXPECT_EQ (submitted, 0u);
    }
    {
        std::unique_lock lock (binding->mutex);
        ASSERT_TRUE (binding->changed.wait_for (lock, 2s, [&] {
            return std::any_of (binding->flows.begin (), binding->flows.end (),
                                [] (const auto &event) {
                                    return event.outcome == fw::message_flow_outcome_t::dropped
                                           && event.detail_stage == "session_owner_push";
                                });
        }));
        const auto dropped =
          std::count_if (binding->flows.begin (), binding->flows.end (), [] (const auto &event) {
              return event.outcome == fw::message_flow_outcome_t::dropped
                     && event.detail_stage == "session_owner_push";
          });
        EXPECT_EQ (dropped, 1);
    }
    EXPECT_FALSE (losing_connection.closed ());
    EXPECT_EQ (sessions.current_binding (actor_id)->connection, reservation.connection);
}

TEST (SessionActorBinding, PendingSubmissionsPreserveOrder)
{
    using namespace zlink::framework;
    namespace st = runtime::stateful;
    const auto owner_rid = zlink::routing_id_t::from ("pending-bind-owner");
    const auto client_rid = zlink::routing_id_t::from ("pending-bind-client");
    const st::object_ref_t actor{st::object_kind_t::actor, "pending-bind-actor", 7, 13,
                                 "pending-bind",           "actor-owner"};
    st::stream_session_registry_t sessions (
      [actor] (const std::string &key) -> std::optional<st::object_ref_t> {
          return key == actor.key ? std::optional (actor) : std::nullopt;
      });
    unsigned closes = 0;
    std::mutex order_mutex;
    std::vector<std::string> order;
    const auto connection =
      sessions.open (client_rid.to_hex (), {}, owner_rid, 11, [&] () -> task_t<void> {
          std::lock_guard lock (order_mutex);
          ++closes;
          order.push_back ("close");
          co_return;
      });
    const auto record_push = [&] (const st::stream_binding_t &binding,
                                  st::stream_push_diagnostics_t *) -> task_t<void> {
        std::lock_guard lock (order_mutex);
        order.push_back (std::to_string (binding.binding_generation));
        co_return;
    };
    struct ordered_unreliable_submit_t
    {
        std::mutex &mutex;
        std::vector<std::string> &order;
        std::string marker;

        task_t<void> operator() (const st::stream_binding_t &,
                                 st::stream_push_diagnostics_t *) const
        {
            std::lock_guard lock (mutex);
            order.push_back (marker);
            co_return;
        }
    };
    dispatch_options_t dispatch;
    const auto deadline = std::chrono::steady_clock::now () + 2s;
    auto early_push =
      sessions.submit_outbound (actor.key, actor.object_generation, 31, dispatch, record_push);
    const auto early_push_result = std::move (early_push).result ();
    ASSERT_TRUE (early_push_result);
    EXPECT_FALSE (early_push_result.value ());
    const runtime::protocol::retired_bound_session_route_fence_t early_fence{
      owner_rid.to_bytes (), 11, "session-owner", 23, client_rid.to_bytes (), 31};
    const runtime::protocol::bound_session_close_t early_close{
      0, actor.key, actor.object_generation, early_fence};
    const auto early_close_result = sessions.close_current (early_close, early_fence).result ();
    EXPECT_FALSE (early_close_result);
    EXPECT_EQ (early_close_result.error_kind (), framework_error_kind_t::unavailable);
    {
        std::lock_guard lock (order_mutex);
        EXPECT_TRUE (order.empty ());
    }
    ASSERT_EQ (sessions.begin_bind (connection, actor.key, actor.object_generation, 31),
               st::stateful_error_t::none);
    auto first =
      sessions.submit_outbound (actor.key, actor.object_generation, 31, dispatch, record_push);
    auto first_done = std::async (
      std::launch::async, [first = std::move (first)] () mutable { return first.result (); });
    ASSERT_TRUE (st::stream_session_registry_test_access_t::wait_for_pending_submissions (
      sessions, 1, deadline));
    {
        std::lock_guard lock (order_mutex);
        EXPECT_TRUE (order.empty ());
    }
    const auto [first_error, first_binding] =
      sessions.bind_remote (connection, actor, 17, 19, {}, 31);
    ASSERT_EQ (first_error, st::stateful_error_t::none);
    ASSERT_EQ (first_binding.binding_generation, 31u);
    const auto first_terminal = first_done.get ();
    ASSERT_TRUE (first_terminal);
    ASSERT_TRUE (first_terminal.value ());

    ASSERT_EQ (sessions.begin_bind (connection, actor.key, actor.object_generation, 32),
               st::stateful_error_t::none);
    ASSERT_TRUE (
      sessions.submit_outbound (actor.key, actor.object_generation, 31, dispatch, record_push)
        .result ());
    auto second =
      sessions.submit_outbound (actor.key, actor.object_generation, 32, dispatch, record_push);
    auto second_done = std::async (
      std::launch::async, [second = std::move (second)] () mutable { return second.result (); });
    ASSERT_TRUE (st::stream_session_registry_test_access_t::wait_for_pending_submissions (
      sessions, 1, deadline));
    ordered_unreliable_submit_t unreliable_first{order_mutex, order, "unreliable-first"};
    ordered_unreliable_submit_t unreliable_second{order_mutex, order, "unreliable-second"};
    auto first_unreliable =
      sessions.submit_outbound (actor.key, actor.object_generation, 32, dispatch, unreliable_first);
    auto first_unreliable_done =
      std::async (std::launch::async, [submission = std::move (first_unreliable)] () mutable {
          return submission.result ();
      });
    auto second_unreliable = sessions.submit_outbound (actor.key, actor.object_generation, 32,
                                                       dispatch, unreliable_second);
    auto second_unreliable_done =
      std::async (std::launch::async, [submission = std::move (second_unreliable)] () mutable {
          return submission.result ();
      });
    ASSERT_TRUE (st::stream_session_registry_test_access_t::wait_for_pending_submissions (
      sessions, 3, deadline));
    const runtime::protocol::retired_bound_session_route_fence_t fence{
      owner_rid.to_bytes (), 11, "session-owner", 23, client_rid.to_bytes (), 32};
    const runtime::protocol::bound_session_close_t close{0, actor.key, actor.object_generation,
                                                         fence};
    auto pending_close = sessions.close_current (close, fence);
    ASSERT_TRUE (st::stream_session_registry_test_access_t::wait_for_pending_submissions (
      sessions, 4, deadline));
    const auto [second_error, second_binding] =
      sessions.bind_remote (connection, actor, 17, 19, {}, 32);
    ASSERT_EQ (second_error, st::stateful_error_t::none);
    ASSERT_EQ (second_binding.binding_generation, 32u);
    const auto second_terminal = second_done.get ();
    ASSERT_TRUE (second_terminal);
    ASSERT_TRUE (second_terminal.value ());
    const auto first_unreliable_terminal = first_unreliable_done.get ();
    ASSERT_TRUE (first_unreliable_terminal);
    ASSERT_TRUE (first_unreliable_terminal.value ());
    const auto second_unreliable_terminal = second_unreliable_done.get ();
    ASSERT_TRUE (second_unreliable_terminal);
    ASSERT_TRUE (second_unreliable_terminal.value ());
    ASSERT_TRUE (pending_close.result ());
    EXPECT_EQ (closes, 1u);
    {
        std::lock_guard lock (order_mutex);
        EXPECT_EQ (order, (std::vector<std::string>{"31", "31", "32", "unreliable-first",
                                                    "unreliable-second", "close"}));
    }

    ASSERT_EQ (sessions.begin_bind (connection, actor.key, actor.object_generation, 33),
               st::stateful_error_t::none);
    auto rejected_push =
      sessions.submit_outbound (actor.key, actor.object_generation, 33, dispatch, record_push);
    auto rejected_push_done = std::async (
      std::launch::async, [push = std::move (rejected_push)] () mutable { return push.result (); });
    const runtime::protocol::retired_bound_session_route_fence_t rejected_fence{
      owner_rid.to_bytes (), 11, "session-owner", 23, client_rid.to_bytes (), 33};
    const runtime::protocol::bound_session_close_t rejected_close{
      0, actor.key, actor.object_generation, rejected_fence};
    auto failed_close = sessions.close_current (rejected_close, rejected_fence);
    ASSERT_TRUE (st::stream_session_registry_test_access_t::wait_for_pending_submissions (
      sessions, 2, deadline));
    sessions.cancel_bind (connection, actor.key, 33);
    const auto rejected_push_result = rejected_push_done.get ();
    ASSERT_TRUE (rejected_push_result);
    EXPECT_FALSE (rejected_push_result.value ());
    const auto failed_close_result = failed_close.result ();
    EXPECT_FALSE (failed_close_result);
    EXPECT_EQ (failed_close_result.error_kind (), framework_error_kind_t::unavailable);
    EXPECT_TRUE (st::stream_session_registry_test_access_t::wait_for_pending_submissions (
      sessions, 0, deadline));
    EXPECT_TRUE (
      st::stream_session_registry_test_access_t::wait_for_pending_bindings (sessions, 0, deadline));
    EXPECT_EQ (closes, 1u);

    const auto expect_cancelled_binding = [&] (std::uint64_t generation) {
        const auto case_deadline = std::chrono::steady_clock::now () + 2s;
        ASSERT_EQ (sessions.begin_bind (connection, actor.key, actor.object_generation, generation),
                   st::stateful_error_t::none);
        auto held_push = sessions.submit_outbound (actor.key, actor.object_generation, generation,
                                                   dispatch, record_push);
        auto held_push_done = std::async (
          std::launch::async, [push = std::move (held_push)] () mutable { return push.result (); });
        const runtime::protocol::retired_bound_session_route_fence_t held_fence{
          owner_rid.to_bytes (), 11, "session-owner", 23, client_rid.to_bytes (), generation};
        const runtime::protocol::bound_session_close_t held_close{
          0, actor.key, actor.object_generation, held_fence};
        auto held_close_result = sessions.close_current (held_close, held_fence);
        ASSERT_TRUE (st::stream_session_registry_test_access_t::wait_for_pending_submissions (
          sessions, 2, case_deadline));
        sessions.cancel_bind (connection, actor.key, generation);
        const auto push_result = held_push_done.get ();
        ASSERT_TRUE (push_result);
        EXPECT_FALSE (push_result.value ());
        const auto close_result = held_close_result.result ();
        EXPECT_FALSE (close_result);
        EXPECT_EQ (close_result.error_kind (), framework_error_kind_t::unavailable);
        EXPECT_TRUE (st::stream_session_registry_test_access_t::wait_for_pending_submissions (
          sessions, 0, case_deadline));
        EXPECT_TRUE (st::stream_session_registry_test_access_t::wait_for_pending_bindings (
          sessions, 0, case_deadline));
    };

    expect_cancelled_binding (34);
    expect_cancelled_binding (35);
    expect_cancelled_binding (36);

    const auto disconnected_deadline = std::chrono::steady_clock::now () + 2s;
    ASSERT_EQ (sessions.begin_bind (connection, actor.key, actor.object_generation, 37),
               st::stateful_error_t::none);
    auto disconnected_push =
      sessions.submit_outbound (actor.key, actor.object_generation, 37, dispatch, record_push);
    auto disconnected_push_done =
      std::async (std::launch::async,
                  [push = std::move (disconnected_push)] () mutable { return push.result (); });
    const runtime::protocol::retired_bound_session_route_fence_t disconnected_fence{
      owner_rid.to_bytes (), 11, "session-owner", 23, client_rid.to_bytes (), 37};
    const runtime::protocol::bound_session_close_t disconnected_close{
      0, actor.key, actor.object_generation, disconnected_fence};
    auto disconnected_close_result =
      sessions.close_current (disconnected_close, disconnected_fence);
    ASSERT_TRUE (st::stream_session_registry_test_access_t::wait_for_pending_submissions (
      sessions, 2, disconnected_deadline));
    EXPECT_TRUE (sessions.close (connection));
    const auto disconnected_push_result = disconnected_push_done.get ();
    ASSERT_TRUE (disconnected_push_result);
    EXPECT_FALSE (disconnected_push_result.value ());
    const auto disconnected_close_terminal = disconnected_close_result.result ();
    EXPECT_FALSE (disconnected_close_terminal);
    EXPECT_EQ (disconnected_close_terminal.error_kind (), framework_error_kind_t::unavailable);
    EXPECT_TRUE (st::stream_session_registry_test_access_t::wait_for_pending_submissions (
      sessions, 0, disconnected_deadline));
    EXPECT_TRUE (st::stream_session_registry_test_access_t::wait_for_pending_bindings (
      sessions, 0, disconnected_deadline));

    st::stream_session_registry_t shutdown_sessions (
      [actor] (const std::string &key) -> std::optional<st::object_ref_t> {
          return key == actor.key ? std::optional (actor) : std::nullopt;
      });
    const auto shutdown_connection = shutdown_sessions.open (
      client_rid.to_hex (), {}, owner_rid, 11, [] () -> task_t<void> { co_return; });
    const auto shutdown_deadline = std::chrono::steady_clock::now () + 2s;
    ASSERT_EQ (
      shutdown_sessions.begin_bind (shutdown_connection, actor.key, actor.object_generation, 38),
      st::stateful_error_t::none);
    auto shutdown_push = shutdown_sessions.submit_outbound (actor.key, actor.object_generation, 38,
                                                            dispatch, record_push);
    auto shutdown_push_done = std::async (
      std::launch::async, [push = std::move (shutdown_push)] () mutable { return push.result (); });
    const runtime::protocol::retired_bound_session_route_fence_t shutdown_fence{
      owner_rid.to_bytes (), 11, "session-owner", 23, client_rid.to_bytes (), 38};
    const runtime::protocol::bound_session_close_t shutdown_close{
      0, actor.key, actor.object_generation, shutdown_fence};
    auto shutdown_close_result = shutdown_sessions.close_current (shutdown_close, shutdown_fence);
    ASSERT_TRUE (st::stream_session_registry_test_access_t::wait_for_pending_submissions (
      shutdown_sessions, 2, shutdown_deadline));
    shutdown_sessions.force_close_all ();
    const auto shutdown_push_result = shutdown_push_done.get ();
    ASSERT_TRUE (shutdown_push_result);
    EXPECT_FALSE (shutdown_push_result.value ());
    const auto shutdown_close_terminal = shutdown_close_result.result ();
    EXPECT_FALSE (shutdown_close_terminal);
    EXPECT_EQ (shutdown_close_terminal.error_kind (), framework_error_kind_t::unavailable);
    EXPECT_TRUE (st::stream_session_registry_test_access_t::wait_for_pending_submissions (
      shutdown_sessions, 0, shutdown_deadline));
    EXPECT_TRUE (st::stream_session_registry_test_access_t::wait_for_pending_bindings (
      shutdown_sessions, 0, shutdown_deadline));
}

TEST (SessionActorBinding, BindingLaneSubmitsPendingBeforeConcurrentPush)
{
    using namespace zlink::framework;
    namespace st = runtime::stateful;
    const auto owner_rid = zlink::routing_id_t::from ("pending-bind-race-owner");
    const auto client_rid = zlink::routing_id_t::from ("pending-bind-race-client");
    const st::object_ref_t actor{st::object_kind_t::actor,
                                 "pending-bind-race-actor",
                                 7,
                                 13,
                                 "pending-bind-race",
                                 "actor-owner"};
    st::stream_session_registry_t sessions (
      [actor] (const std::string &key) -> std::optional<st::object_ref_t> {
          return key == actor.key ? std::optional (actor) : std::nullopt;
      });
    std::mutex order_mutex;
    std::vector<std::string> order;
    const auto connection = sessions.open (client_rid.to_hex (), {}, owner_rid, 11);
    const auto record = [&] (std::string marker) {
        return [&order_mutex, &order, marker = std::move (marker)] (
                 const st::stream_binding_t &, st::stream_push_diagnostics_t *) -> task_t<void> {
            std::lock_guard lock (order_mutex);
            order.push_back (marker);
            co_return;
        };
    };
    const auto late_submit = [&order_mutex, &order] (
                               const st::stream_binding_t &,
                               st::stream_push_diagnostics_t *) -> task_t<void> {
        std::lock_guard lock (order_mutex);
        order.push_back ("new-push");
        co_return;
    };
    std::promise<void> late_submission_started;
    const auto started = late_submission_started.get_future ().share ();
    std::thread late_thread;
    std::atomic_bool late_push_succeeded = false;
    std::atomic_bool late_submission_reached_lane = false;
    const auto first_submit = [&] (const st::stream_binding_t &,
                                   st::stream_push_diagnostics_t *) -> task_t<void> {
        {
            std::lock_guard lock (order_mutex);
            order.push_back ("pending-1");
        }
        late_thread = std::thread ([&] {
            late_submission_started.set_value ();
            auto late = sessions.submit_outbound (actor.key, actor.object_generation, 41,
                                                  dispatch_options_t{}, late_submit);
            const auto outcome = std::move (late).result ();
            late_push_succeeded.store (outcome && outcome.value (), std::memory_order_release);
        });
        started.wait ();
        late_submission_reached_lane.store (
          st::stream_session_registry_test_access_t::wait_for_lane_work (
            sessions, 1, std::chrono::steady_clock::now () + 2s),
          std::memory_order_release);
        co_return;
    };
    const auto second_submit = record ("pending-2");
    const auto deadline = std::chrono::steady_clock::now () + 2s;
    ASSERT_EQ (sessions.begin_bind (connection, actor.key, actor.object_generation, 41),
               st::stateful_error_t::none);
    auto first = sessions.submit_outbound (actor.key, actor.object_generation, 41,
                                           dispatch_options_t{}, first_submit);
    auto first_done = std::async (std::launch::async, [submission = std::move (first)] () mutable {
        return submission.result ();
    });
    ASSERT_TRUE (st::stream_session_registry_test_access_t::wait_for_pending_submissions (
      sessions, 1, deadline));
    auto second = sessions.submit_outbound (actor.key, actor.object_generation, 41,
                                            dispatch_options_t{}, second_submit);
    auto second_done =
      std::async (std::launch::async,
                  [submission = std::move (second)] () mutable { return submission.result (); });
    ASSERT_TRUE (st::stream_session_registry_test_access_t::wait_for_pending_submissions (
      sessions, 2, deadline));
    const auto [bind_error, binding] = sessions.bind_remote (connection, actor, 17, 19, {}, 41);
    ASSERT_EQ (bind_error, st::stateful_error_t::none);
    const auto first_result = first_done.get ();
    ASSERT_TRUE (first_result);
    ASSERT_TRUE (first_result.value ());
    const auto second_result = second_done.get ();
    ASSERT_TRUE (second_result);
    ASSERT_TRUE (second_result.value ());
    ASSERT_TRUE (late_thread.joinable ());
    late_thread.join ();
    EXPECT_TRUE (late_submission_reached_lane.load (std::memory_order_acquire));
    EXPECT_TRUE (late_push_succeeded.load (std::memory_order_acquire));
    std::lock_guard lock (order_mutex);
    EXPECT_EQ (order, (std::vector<std::string>{"pending-1", "pending-2", "new-push"}));
}

TEST (SessionActorBinding, PendingPushClosePushPreservesOrder)
{
    using namespace zlink::framework;
    namespace st = runtime::stateful;
    const auto owner_rid = zlink::routing_id_t::from ("pending-close-order-owner");
    const auto client_rid = zlink::routing_id_t::from ("pending-close-order-client");
    const st::object_ref_t actor{st::object_kind_t::actor,
                                 "pending-close-order-actor",
                                 7,
                                 13,
                                 "pending-close-order",
                                 "actor-owner"};
    st::stream_session_registry_t sessions (
      [actor] (const std::string &key) -> std::optional<st::object_ref_t> {
          return key == actor.key ? std::optional (actor) : std::nullopt;
      });
    std::mutex order_mutex;
    std::vector<std::string> order;
    const auto connection = sessions.open (client_rid.to_hex (), {}, owner_rid, 11, [&] {
        {
            std::lock_guard lock (order_mutex);
            order.push_back ("close");
        }
        return task_t<void> (result_t<void>::success ());
    });
    const auto push = [&] (std::string marker) {
        return [&order_mutex, &order, marker = std::move (marker)] (
                 const st::stream_binding_t &, st::stream_push_diagnostics_t *) -> task_t<void> {
            std::lock_guard lock (order_mutex);
            order.push_back (marker);
            co_return;
        };
    };
    const auto deadline = std::chrono::steady_clock::now () + 2s;
    ASSERT_EQ (sessions.begin_bind (connection, actor.key, actor.object_generation, 42),
               st::stateful_error_t::none);
    const auto first_submit = push ("push-1");
    auto first = sessions.submit_outbound (actor.key, actor.object_generation, 42,
                                           dispatch_options_t{}, first_submit);
    auto first_done = std::async (std::launch::async, [submission = std::move (first)] () mutable {
        return submission.result ();
    });
    ASSERT_TRUE (st::stream_session_registry_test_access_t::wait_for_pending_submissions (
      sessions, 1, deadline));
    const runtime::protocol::retired_bound_session_route_fence_t fence{
      owner_rid.to_bytes (), 11, "session-owner", 23, client_rid.to_bytes (), 42};
    const runtime::protocol::bound_session_close_t close{0, actor.key, actor.object_generation,
                                                         fence};
    auto close_admission = sessions.admit_close_current (close, fence);
    auto close_handle = std::move (close_admission).result ();
    ASSERT_TRUE (close_handle);
    auto pending_close = std::move (*close_handle.value ());
    auto close_done = std::async (std::launch::async,
                                  [close = std::move (pending_close)] () mutable {
                                      return close.result ();
                                  });
    ASSERT_TRUE (st::stream_session_registry_test_access_t::wait_for_pending_submissions (
      sessions, 2, deadline));
    const auto second_submit = push ("push-2");
    auto second = sessions.submit_outbound (actor.key, actor.object_generation, 42,
                                            dispatch_options_t{}, second_submit);
    auto second_done =
      std::async (std::launch::async,
                  [submission = std::move (second)] () mutable { return submission.result (); });
    ASSERT_TRUE (st::stream_session_registry_test_access_t::wait_for_pending_submissions (
      sessions, 3, deadline));
    const auto [bind_error, binding] = sessions.bind_remote (connection, actor, 17, 19, {}, 42);
    ASSERT_EQ (bind_error, st::stateful_error_t::none);
    const auto first_result = first_done.get ();
    ASSERT_TRUE (first_result);
    ASSERT_TRUE (first_result.value ());
    const auto second_result = second_done.get ();
    ASSERT_TRUE (second_result);
    ASSERT_TRUE (second_result.value ());
    ASSERT_TRUE (close_done.get ());
    std::lock_guard lock (order_mutex);
    EXPECT_EQ (order, (std::vector<std::string>{"push-1", "close", "push-2"}));
}

TEST (SessionActorBinding, PendingCloseThatExpiresBeforeBindDoesNotCloseSession)
{
    using namespace zlink::framework;
    namespace st = runtime::stateful;
    const auto owner_rid = zlink::routing_id_t::from ("expired-close-owner");
    const auto client_rid = zlink::routing_id_t::from ("expired-close-client");
    const st::object_ref_t actor{st::object_kind_t::actor,
                                 "expired-close-actor",
                                 7,
                                 13,
                                 "expired-close",
                                 "actor-owner"};
    st::stream_session_registry_t sessions (
      [actor] (const std::string &key) -> std::optional<st::object_ref_t> {
          return key == actor.key ? std::optional (actor) : std::nullopt;
      });
    std::atomic_bool request_pending = true;
    std::atomic_uint32_t physical_close_count = 0;
    std::atomic_uint32_t push_count = 0;
    std::atomic_uint32_t completion_count = 0;
    const auto connection = sessions.open (
      client_rid.to_hex (), {}, owner_rid, 11, [&] {
          physical_close_count.fetch_add (1, std::memory_order_relaxed);
          return task_t<void> (result_t<void>::success ());
      });
    ASSERT_EQ (sessions.begin_bind (connection, actor.key, actor.object_generation, 62),
               st::stateful_error_t::none);
    const runtime::protocol::retired_bound_session_route_fence_t fence{
      owner_rid.to_bytes (), 11, "session-owner", 23, client_rid.to_bytes (), 62};
    auto close = sessions.close_current (
      runtime::protocol::bound_session_close_t{0, actor.key, actor.object_generation, fence}, fence,
      [&request_pending] { return request_pending.load (std::memory_order_acquire); });
    auto close_done = std::async (std::launch::async,
                                  [close = std::move (close), &completion_count] () mutable {
                                      auto result = close.result ();
                                      completion_count.fetch_add (1, std::memory_order_relaxed);
                                      return result;
                                  });
    const auto deadline = std::chrono::steady_clock::now () + 2s;
    ASSERT_TRUE (st::stream_session_registry_test_access_t::wait_for_pending_submissions (
      sessions, 1, deadline));
    request_pending.store (false, std::memory_order_release);
    const auto [bind_error, binding] = sessions.bind_remote (connection, actor, 17, 19, {}, 62);
    ASSERT_EQ (bind_error, st::stateful_error_t::none);
    EXPECT_FALSE (close_done.get ());
    EXPECT_EQ (completion_count.load (std::memory_order_relaxed), 1);
    EXPECT_EQ (physical_close_count.load (std::memory_order_relaxed), 0);

    const auto push = [&push_count] (const st::stream_binding_t &,
                                     st::stream_push_diagnostics_t *) -> task_t<void> {
        push_count.fetch_add (1, std::memory_order_relaxed);
        co_return;
    };
    auto submitted = sessions.submit_outbound (actor.key, actor.object_generation, 62,
                                               dispatch_options_t{}, push);
    const auto pushed = std::move (submitted).result ();
    ASSERT_TRUE (pushed);
    EXPECT_TRUE (pushed.value ());
    EXPECT_EQ (push_count.load (std::memory_order_relaxed), 1);
}

TEST (SessionActorBinding, PendingCloseThatIsCancelledBeforeBindDoesNotCloseSession)
{
    using namespace zlink::framework;
    namespace st = runtime::stateful;
    const auto owner_rid = zlink::routing_id_t::from ("cancelled-close-owner");
    const auto client_rid = zlink::routing_id_t::from ("cancelled-close-client");
    const st::object_ref_t actor{st::object_kind_t::actor,
                                 "cancelled-close-actor",
                                 7,
                                 13,
                                 "cancelled-close",
                                 "actor-owner"};
    st::stream_session_registry_t sessions (
      [actor] (const std::string &key) -> std::optional<st::object_ref_t> {
          return key == actor.key ? std::optional (actor) : std::nullopt;
      });
    std::atomic_bool request_pending = true;
    std::atomic_uint32_t physical_close_count = 0;
    std::atomic_uint32_t push_count = 0;
    std::atomic_uint32_t completion_count = 0;
    const auto connection = sessions.open (
      client_rid.to_hex (), {}, owner_rid, 11, [&] {
          physical_close_count.fetch_add (1, std::memory_order_relaxed);
          return task_t<void> (result_t<void>::success ());
      });
    ASSERT_EQ (sessions.begin_bind (connection, actor.key, actor.object_generation, 66),
               st::stateful_error_t::none);
    const runtime::protocol::retired_bound_session_route_fence_t fence{
      owner_rid.to_bytes (), 11, "session-owner", 23, client_rid.to_bytes (), 66};
    auto close = sessions.close_current (
      runtime::protocol::bound_session_close_t{0, actor.key, actor.object_generation, fence}, fence,
      [&request_pending] { return request_pending.load (std::memory_order_acquire); });
    auto close_done = std::async (std::launch::async,
                                  [close = std::move (close), &completion_count] () mutable {
                                      auto result = close.result ();
                                      completion_count.fetch_add (1, std::memory_order_relaxed);
                                      return result;
                                  });
    const auto deadline = std::chrono::steady_clock::now () + 2s;
    ASSERT_TRUE (st::stream_session_registry_test_access_t::wait_for_pending_submissions (
      sessions, 1, deadline));
    request_pending.store (false, std::memory_order_release);
    const auto [bind_error, binding] = sessions.bind_remote (connection, actor, 17, 19, {}, 66);
    ASSERT_EQ (bind_error, st::stateful_error_t::none);
    EXPECT_FALSE (close_done.get ());
    EXPECT_EQ (completion_count.load (std::memory_order_relaxed), 1);
    EXPECT_EQ (physical_close_count.load (std::memory_order_relaxed), 0);

    const auto push = [&push_count] (const st::stream_binding_t &,
                                     st::stream_push_diagnostics_t *) -> task_t<void> {
        push_count.fetch_add (1, std::memory_order_relaxed);
        co_return;
    };
    auto submitted = sessions.submit_outbound (actor.key, actor.object_generation, 66,
                                               dispatch_options_t{}, push);
    const auto pushed = std::move (submitted).result ();
    ASSERT_TRUE (pushed);
    EXPECT_TRUE (pushed.value ());
    EXPECT_EQ (push_count.load (std::memory_order_relaxed), 1);
}

TEST (SessionActorBinding, PendingPushCloseSealPreservesOrder)
{
    using namespace zlink::framework;
    namespace st = runtime::stateful;
    const auto owner_rid = zlink::routing_id_t::from ("pending-seal-order-owner");
    const auto client_rid = zlink::routing_id_t::from ("pending-seal-order-client");
    const st::object_ref_t actor{st::object_kind_t::actor,
                                 "pending-seal-order-actor",
                                 7,
                                 13,
                                 "pending-seal-order",
                                 "actor-owner"};
    st::stream_session_registry_t sessions (
      [actor] (const std::string &key) -> std::optional<st::object_ref_t> {
          return key == actor.key ? std::optional (actor) : std::nullopt;
      });
    std::mutex order_mutex;
    std::vector<std::string> order;
    const auto connection = sessions.open (client_rid.to_hex (), {}, owner_rid, 11, [&] {
        std::lock_guard lock (order_mutex);
        order.push_back ("close");
        return task_t<void> (result_t<void>::success ());
    });
    ASSERT_EQ (sessions.begin_bind (connection, actor.key, actor.object_generation, 63),
               st::stateful_error_t::none);
    const auto deadline = std::chrono::steady_clock::now () + 2s;
    const auto push = [&order_mutex, &order] (const st::stream_binding_t &,
                                              st::stream_push_diagnostics_t *) -> task_t<void> {
        std::lock_guard lock (order_mutex);
        order.push_back ("push");
        co_return;
    };
    auto pending_push = sessions.submit_outbound (actor.key, actor.object_generation, 63,
                                                  dispatch_options_t{}, push);
    auto push_done = std::async (std::launch::async,
                                 [pending = std::move (pending_push)] () mutable {
                                     return std::move (pending).result ();
                                 });
    ASSERT_TRUE (st::stream_session_registry_test_access_t::wait_for_pending_submissions (
      sessions, 1, deadline));
    const runtime::protocol::retired_bound_session_route_fence_t fence{
      owner_rid.to_bytes (), 11, "session-owner", 23, client_rid.to_bytes (), 63};
    auto pending_close = sessions.close_current (
      runtime::protocol::bound_session_close_t{0, actor.key, actor.object_generation, fence}, fence);
    auto close_done = std::async (std::launch::async,
                                  [close = std::move (pending_close)] () mutable {
                                      return close.result ();
                                  });
    ASSERT_TRUE (st::stream_session_registry_test_access_t::wait_for_pending_submissions (
      sessions, 2, deadline));
    auto pending_seal = sessions.seal_remote_route (
      connection.connection_id, 63, actor.key, actor.object_generation, 23,
      runtime::protocol::relocation_id_t{17, 29});
    auto seal_done = std::async (std::launch::async,
                                 [seal = std::move (pending_seal)] () mutable {
                                     return seal.result ();
                                 });
    ASSERT_TRUE (st::stream_session_registry_test_access_t::wait_for_pending_submissions (
      sessions, 3, deadline));

    const auto [bind_error, binding] = sessions.bind_remote (connection, actor, 17, 19, {}, 63);
    ASSERT_EQ (bind_error, st::stateful_error_t::none);
    ASSERT_TRUE (push_done.get ());
    ASSERT_TRUE (close_done.get ());
    const auto sealed = seal_done.get ();
    ASSERT_TRUE (sealed);
    EXPECT_EQ (sealed.value ().last_accepted_sequence, 0);
    EXPECT_TRUE (sessions.remote_route_sealed (actor.key));
    std::lock_guard lock (order_mutex);
    EXPECT_EQ (order, (std::vector<std::string>{"push", "close"}));
}

TEST (SessionActorBinding, AbortDropsPendingSealBeforeBind)
{
    using namespace zlink::framework;
    namespace st = runtime::stateful;
    const auto owner_rid = zlink::routing_id_t::from ("aborted-seal-owner");
    const auto client_rid = zlink::routing_id_t::from ("aborted-seal-client");
    const st::object_ref_t actor{st::object_kind_t::actor,
                                 "aborted-seal-actor",
                                 7,
                                 13,
                                 "aborted-seal",
                                 "actor-owner"};
    st::stream_session_registry_t sessions (
      [actor] (const std::string &key) -> std::optional<st::object_ref_t> {
          return key == actor.key ? std::optional (actor) : std::nullopt;
      });
    const auto connection = sessions.open (client_rid.to_hex (), {}, owner_rid, 11);
    ASSERT_EQ (sessions.begin_bind (connection, actor.key, actor.object_generation, 64),
               st::stateful_error_t::none);
    auto pending_seal = sessions.seal_remote_route (
      connection.connection_id, 64, actor.key, actor.object_generation, 23,
      runtime::protocol::relocation_id_t{31, 37});
    auto seal_done = std::async (std::launch::async,
                                 [seal = std::move (pending_seal)] () mutable {
                                     return seal.result ();
                                 });
    const auto deadline = std::chrono::steady_clock::now () + 2s;
    ASSERT_TRUE (st::stream_session_registry_test_access_t::wait_for_pending_submissions (
      sessions, 1, deadline));
    sessions.abort_remote_route_seal (connection.connection_id, 64, actor.key,
                                      actor.object_generation,
                                      runtime::protocol::relocation_id_t{31, 37});
    const auto [bind_error, binding] = sessions.bind_remote (connection, actor, 17, 19, {}, 64);
    ASSERT_EQ (bind_error, st::stateful_error_t::none);
    const auto sealed = seal_done.get ();
    ASSERT_TRUE (sealed);
    EXPECT_EQ (sealed.value ().seal_result,
               runtime::protocol::pb::SESSION_SEAL_RESULT_BINDING_ABSENT);
    EXPECT_FALSE (sessions.remote_route_sealed (actor.key));
}

TEST (SessionActorBinding, PendingCloseAdmissionDoesNotBlockAnotherSession)
{
    using namespace zlink::framework;
    namespace st = runtime::stateful;
    const auto owner_rid = zlink::routing_id_t::from ("parallel-close-owner");
    const auto first_rid = zlink::routing_id_t::from ("parallel-close-first");
    const auto second_rid = zlink::routing_id_t::from ("parallel-close-second");
    const st::object_ref_t first_actor{st::object_kind_t::actor,
                                       "parallel-close-first-actor",
                                       7,
                                       13,
                                       "parallel-close-first",
                                       "actor-owner"};
    const st::object_ref_t second_actor{st::object_kind_t::actor,
                                        "parallel-close-second-actor",
                                        8,
                                        14,
                                        "parallel-close-second",
                                        "actor-owner"};
    std::atomic_uint32_t first_close_count = 0;
    std::atomic_uint32_t second_close_count = 0;
    st::stream_session_registry_t sessions (
      [first_actor, second_actor] (const std::string &key) -> std::optional<st::object_ref_t> {
          if (key == first_actor.key)
              return first_actor;
          return key == second_actor.key ? std::optional (second_actor) : std::nullopt;
      });
    const auto first_connection = sessions.open (first_rid.to_hex (), {}, owner_rid, 11, [&] {
        first_close_count.fetch_add (1, std::memory_order_relaxed);
        return task_t<void> (result_t<void>::success ());
    });
    const auto second_connection = sessions.open (second_rid.to_hex (), {}, owner_rid, 11, [&] {
        second_close_count.fetch_add (1, std::memory_order_relaxed);
        return task_t<void> (result_t<void>::success ());
    });
    ASSERT_EQ (sessions.begin_bind (first_connection, first_actor.key,
                                    first_actor.object_generation, 65),
               st::stateful_error_t::none);
    const auto [second_error, second_binding] = sessions.bind (
      second_connection, second_actor, 17, 19);
    ASSERT_EQ (second_error, st::stateful_error_t::none);
    const runtime::protocol::retired_bound_session_route_fence_t first_fence{
      owner_rid.to_bytes (), 11, "session-owner", 23, first_rid.to_bytes (), 65};
    auto first_admission = sessions.admit_close_current (
      runtime::protocol::bound_session_close_t{0, first_actor.key,
                                               first_actor.object_generation, first_fence},
      first_fence);
    auto first_handle = std::move (first_admission).result ();
    ASSERT_TRUE (first_handle);
    auto first_close = std::move (*first_handle.value ());
    EXPECT_EQ (first_close_count.load (std::memory_order_relaxed), 0);

    const runtime::protocol::retired_bound_session_route_fence_t second_fence{
      owner_rid.to_bytes (), 11, "session-owner", 23, second_rid.to_bytes (),
      second_binding.binding_generation};
    auto second_close = sessions.close_current (
      runtime::protocol::bound_session_close_t{0, second_actor.key,
                                               second_actor.object_generation, second_fence},
      second_fence);
    ASSERT_TRUE (second_close.result ());
    EXPECT_EQ (second_close_count.load (std::memory_order_relaxed), 1);

    const auto [first_error, first_binding] = sessions.bind_remote (
      first_connection, first_actor, 17, 19, {}, 65);
    ASSERT_EQ (first_error, st::stateful_error_t::none);
    EXPECT_TRUE (first_close.result ());
    EXPECT_EQ (first_close_count.load (std::memory_order_relaxed), 1);
}

TEST (SessionActorBinding, PendingCloseDoesNotNeedHandlerExecutor)
{
    using namespace zlink::framework;
    namespace st = runtime::stateful;
    struct handler_executor_guard_t
    {
        handler_executor_guard_t ()
        {
            runtime::configure_handler_coroutine_executor (1);
            runtime::shutdown_handler_coroutine_executor ();
        }
        ~handler_executor_guard_t ()
        {
            runtime::configure_handler_coroutine_executor (1);
            runtime::shutdown_handler_coroutine_executor ();
        }
    } handler_executor_guard;
    const auto owner_rid = zlink::routing_id_t::from ("pending-close-shutdown-owner");
    const auto client_rid = zlink::routing_id_t::from ("pending-close-shutdown-client");
    const st::object_ref_t actor{st::object_kind_t::actor,
                                 "pending-close-shutdown-actor",
                                 7,
                                 13,
                                 "pending-close-shutdown",
                                 "actor-owner"};
    st::stream_session_registry_t sessions (
      [actor] (const std::string &key) -> std::optional<st::object_ref_t> {
          return key == actor.key ? std::optional (actor) : std::nullopt;
      });
    const auto connection =
      sessions.open (client_rid.to_hex (), {}, owner_rid, 11, [] () -> task_t<void> { co_return; });
    const auto deadline = std::chrono::steady_clock::now () + 2s;
    ASSERT_EQ (sessions.begin_bind (connection, actor.key, actor.object_generation, 51),
               st::stateful_error_t::none);
    const runtime::protocol::retired_bound_session_route_fence_t fence{
      owner_rid.to_bytes (), 11, "session-owner", 23, client_rid.to_bytes (), 51};
    const runtime::protocol::bound_session_close_t close{0, actor.key, actor.object_generation,
                                                         fence};
    auto pending_close = sessions.close_current (close, fence);
    auto close_done =
      std::async (std::launch::async,
                  [close = std::move (pending_close)] () mutable { return close.result (); });
    ASSERT_TRUE (st::stream_session_registry_test_access_t::wait_for_pending_submissions (
      sessions, 1, deadline));
    const auto [bind_error, binding] = sessions.bind_remote (connection, actor, 17, 19, {}, 51);
    ASSERT_EQ (bind_error, st::stateful_error_t::none);
    ASSERT_TRUE (close_done.get ());

    ASSERT_EQ (sessions.begin_bind (connection, actor.key, actor.object_generation, 52),
               st::stateful_error_t::none);
    auto cancelled_close = sessions.close_current (
      runtime::protocol::bound_session_close_t{
        0, actor.key, actor.object_generation,
        runtime::protocol::retired_bound_session_route_fence_t{
          owner_rid.to_bytes (), 11, "session-owner", 23, client_rid.to_bytes (), 52}},
      runtime::protocol::retired_bound_session_route_fence_t{
        owner_rid.to_bytes (), 11, "session-owner", 23, client_rid.to_bytes (), 52});
    auto cancelled_done =
      std::async (std::launch::async,
                  [close = std::move (cancelled_close)] () mutable { return close.result (); });
    ASSERT_TRUE (st::stream_session_registry_test_access_t::wait_for_pending_submissions (
      sessions, 1, deadline));
    sessions.cancel_bind (connection, actor.key, 52);
    EXPECT_EQ (cancelled_done.get ().error_kind (), framework_error_kind_t::unavailable);

    ASSERT_EQ (sessions.begin_bind (connection, actor.key, actor.object_generation, 53),
               st::stateful_error_t::none);
    auto forced_close = sessions.close_current (
      runtime::protocol::bound_session_close_t{
        0, actor.key, actor.object_generation,
        runtime::protocol::retired_bound_session_route_fence_t{
          owner_rid.to_bytes (), 11, "session-owner", 23, client_rid.to_bytes (), 53}},
      runtime::protocol::retired_bound_session_route_fence_t{
        owner_rid.to_bytes (), 11, "session-owner", 23, client_rid.to_bytes (), 53});
    auto forced_done =
      std::async (std::launch::async,
                  [close = std::move (forced_close)] () mutable { return close.result (); });
    ASSERT_TRUE (st::stream_session_registry_test_access_t::wait_for_pending_submissions (
      sessions, 1, deadline));
    sessions.force_close_all ();
    EXPECT_EQ (forced_done.get ().error_kind (), framework_error_kind_t::unavailable);
}
} // namespace zlink::framework::test::actor_maintenance_join
